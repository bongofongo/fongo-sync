//! The application's tables: reading a row by its key, the triggers that notice its writes, and
//! what its definitions say about NULL.

use std::collections::BTreeSet;

use fongo_sync_core::Value;
use fongo_sync_core::model::Row;
use fongo_sync_core::plan::Columns;

use crate::db::{Db, as_int, as_text, main_table, quoted};
use crate::error::{Error, Result};
use crate::registry::{Collection, Key, LocalDefault, Registry};

/// `fongo_dirty.gone` for a key whose row moved to another key, and for one whose row was
/// removed or another row arrived at; a removal outranks a move. A negative value is not one of
/// these: it is what a row that moved here carries (see [`triggers`]), and reads as none.
pub(crate) const MOVED: i64 = 1;
pub(crate) const REMOVED: i64 = 2;

/// The wall clock in milliseconds, as the triggers stamp writes.
pub(crate) const NOW: &str = "CAST(unixepoch('subsec') * 1000 AS INTEGER)";

const QUIET: &str = "WHEN COALESCE((SELECT value FROM fongo_meta WHERE key = 'applying'), 0) <> 1";

/// The end of [`QUIET`] with a further condition joined to it, as an update trigger named
/// `fongo_<collection>_au` has it only where it runs for rows that keep their key: by it a
/// reader of the schema knows that trigger for one that leaves a row whose key changed to the
/// trigger laid for those.
pub(crate) const LEAVES: &str = "<> 1 AND ";

/// Counts one write in [`crate::store::WRITTEN`], the first making the count.
const COUNT_WRITE: &str = "INSERT INTO fongo_meta (key, value) VALUES ('written', 1)
     ON CONFLICT (key) DO UPDATE SET value = value + 1";

/// Counts one update as two writes, the first leaving the row's key and the second arriving at
/// it, which is the same key unless the row moved.
const COUNT_UPDATE: &str = "INSERT INTO fongo_meta (key, value) VALUES ('written', 2)
     ON CONFLICT (key) DO UPDATE SET value = value + 2";

/// The number of the write last counted.
const THIS_WRITE: &str = "(SELECT value FROM fongo_meta WHERE key = 'written')";

/// Counts one write and answers its number, for marks the kernel makes itself.
pub(crate) fn next_write(db: &Db) -> Result<i64> {
    let rows = db.query(&format!("{COUNT_WRITE} RETURNING value"), &[])?;
    match rows.first() {
        Some(r) => as_int(&r[0]),
        None => Err(Error::Corrupt("counting a write returned nothing".into())),
    }
}

/// A row's key as the triggers write it: the JSON array of its key columns.
pub(crate) fn key_json(c: &Collection, row: &str) -> String {
    let parts: Vec<String> = c
        .key_columns()
        .iter()
        .map(|k| format!("{row}{}", quoted(k)))
        .collect();
    format!("json_array({})", parts.join(", "))
}

/// What a write of a blob to a natural key column fails with: SQLite's words for the blobs
/// that JSON refuses.
pub(crate) const BLOB_IN_KEY: &str = "JSON cannot hold BLOB values";

/// Refuses a table whose natural key holds a blob, which a key recorded as JSON does not carry.
pub(crate) fn no_blob_in_key(db: &Db, c: &Collection) -> Result<()> {
    let Key::Natural { fields } = &c.key else {
        return Ok(());
    };
    for f in fields {
        let found = db.query(
            &format!(
                "SELECT 1 FROM {} WHERE typeof({}) = 'blob' LIMIT 1",
                main_table(&c.table),
                quoted(f)
            ),
            &[],
        )?;
        if !found.is_empty() {
            return Err(Error::Registry(format!(
                "a row of `{}` holds a blob in key column `{f}` of a natural collection; the key the kernel records holds no blob",
                c.table
            )));
        }
    }
    Ok(())
}

/// Whether the capture triggers on `c`'s table are those this build lays for it.
pub(crate) fn laid(db: &Db, c: &Collection) -> Result<bool> {
    for sql in triggers(c) {
        let name = sql.split_whitespace().nth(2).unwrap_or_default();
        let found = db.query(
            "SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?1",
            &[Value::Text(name.to_string())],
        )?;
        if found.first().map(|r| &r[0]) != Some(&Value::Text(sql)) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The condition that picks a row by its key, bound as `?1`.
pub(crate) fn where_key(c: &Collection) -> String {
    match &c.key {
        Key::Minted { column } => format!("{} = ?1", quoted(column)),
        Key::Natural { fields } => fields
            .iter()
            .enumerate()
            .map(|(i, f)| format!("{} = json_extract(?1, '$[{i}]')", quoted(f)))
            .collect::<Vec<_>>()
            .join(" AND "),
    }
}

/// A minted row's local id, from its key.
pub(crate) fn local_of(key: &str) -> Option<i64> {
    key.strip_prefix('[')?
        .strip_suffix(']')?
        .trim()
        .parse()
        .ok()
}

pub(crate) fn minted_key(local: i64) -> String {
    format!("[{local}]")
}

/// What binds `?1` of [`where_key`] for this key.
pub(crate) fn key_param(c: &Collection, key: &str) -> Result<Value> {
    match &c.key {
        Key::Minted { .. } => local_of(key)
            .map(Value::Int)
            .ok_or_else(|| Error::Corrupt(format!("`{key}` is not a minted key"))),
        Key::Natural { .. } => Ok(Value::Text(key.to_string())),
    }
}

/// The synced fields of the row at `key`, as it holds them.
pub(crate) fn read_row(db: &Db, c: &Collection, key: &str) -> Result<Option<Row>> {
    let columns: Vec<String> = c.fields.iter().map(|f| quoted(&f.name)).collect();
    let select = if columns.is_empty() {
        "1".to_string()
    } else {
        columns.join(", ")
    };
    let sql = format!(
        "SELECT {select} FROM {} WHERE {}",
        main_table(&c.table),
        where_key(c)
    );
    let rows = db.query(&sql, &[key_param(c, key)?])?;
    Ok(rows.into_iter().next().map(|values| {
        c.fields
            .iter()
            .zip(values)
            .map(|(f, v)| (f.name.clone(), v))
            .collect()
    }))
}

/// The rows of a table, apart from those that cannot be sent as they are written.
pub(crate) struct Rows {
    /// Each row's key and its synced fields.
    pub rows: Vec<(String, Row)>,
    /// The keys, as the bytes a mark holds, of the rows that cannot be sent as written; see
    /// [`crate::Unsendable`].
    pub unsendable: Vec<Vec<u8>>,
}

/// Every row of a table.
pub(crate) fn every_row(db: &Db, c: &Collection) -> Result<Rows> {
    let key = key_json(c, "");
    let mut columns = vec![format!("CAST({key} AS BLOB)"), inexact_sql(c)];
    columns.extend(c.fields.iter().map(|f| quoted(&f.name)));
    let sql = format!(
        "SELECT {} FROM {}",
        columns.join(", "),
        main_table(&c.table)
    );
    let mut out = Rows {
        rows: Vec::new(),
        unsendable: Vec::new(),
    };
    for (values, altered) in db.query_noting(&sql, &[])? {
        let Value::Blob(raw) = &values[0] else {
            return Err(Error::Corrupt("a key is not text".into()));
        };
        match std::str::from_utf8(raw) {
            Ok(key) if !altered && values[1] == Value::Int(0) => {
                let row = c
                    .fields
                    .iter()
                    .zip(&values[2..])
                    .map(|(f, v)| (f.name.clone(), v.clone()))
                    .collect();
                out.rows.push((key.to_string(), row));
            }
            _ => out.unsendable.push(raw.clone()),
        }
    }
    Ok(out)
}

/// A condition over a row of `c`'s table, for `key` an expression that is a key recorded for
/// it: the key holds a real and does not find the row, the real having more digits than the
/// key holds, or could not be made again where the row is received, the real not being finite.
/// Such a row cannot be sent as written.
fn unfound(c: &Collection, key: &str) -> String {
    let Key::Natural { fields } = &c.key else {
        return "0".into();
    };
    let real: Vec<String> = fields
        .iter()
        .map(|f| format!("typeof({}) = 'real'", quoted(f)))
        .collect();
    let found: Vec<String> = fields
        .iter()
        .enumerate()
        .map(|(i, f)| format!("{} = json_extract({key}, '$[{i}]')", quoted(f)))
        .collect();
    let endless: Vec<String> = fields
        .iter()
        .map(|f| {
            format!(
                "(typeof({0}) = 'real' AND {0} IN (9e999, -9e999))",
                quoted(f)
            )
        })
        .collect();
    format!(
        "(({}) AND (NOT ({}) OR {}))",
        real.join(" OR "),
        found.join(" AND "),
        endless.join(" OR ")
    )
}

/// An expression over a row of `c`'s table: 1 where the row cannot be sent for its key.
fn inexact_sql(c: &Collection) -> String {
    format!("COALESCE({}, 0)", unfound(c, &key_json(c, "")))
}

/// Whether `key` reads as a real that is not finite and finds a row whose key is written
/// otherwise: 15 digits of a real near the largest, which read as infinity, written for that real
/// and not for the row at infinity they find.
pub(crate) fn overread(db: &Db, c: &Collection, key: &str) -> Result<bool> {
    if !matches!(c.key, Key::Natural { .. }) || !holds_real(key) {
        return Ok(false);
    }
    let found = db.query(
        &format!(
            "SELECT 1 FROM {} WHERE {} AND {} <> ?1
               AND EXISTS (SELECT 1 FROM json_each(?1)
                            WHERE type = 'real' AND atom IN (9e999, -9e999))",
            main_table(&c.table),
            where_key(c),
            key_json(c, "")
        ),
        &[key_param(c, key)?],
    )?;
    Ok(!found.is_empty())
}

/// Whether `key` holds a real that is not finite.
pub(crate) fn endless(db: &Db, key: &str) -> Result<bool> {
    let found = db.query(
        "SELECT 1 FROM json_each(?1) WHERE type = 'real' AND atom IN (9e999, -9e999) LIMIT 1",
        &[Value::Text(key.into())],
    )?;
    Ok(!found.is_empty())
}

/// Whether the table holds a row that `key` is recorded for and that cannot be sent for its
/// key.
pub(crate) fn inexact(db: &Db, c: &Collection, key: &str) -> Result<bool> {
    let Key::Natural { fields } = &c.key else {
        return Ok(false);
    };
    if !holds_real(key) {
        return Ok(false);
    }
    let text = Value::Text(key.into());
    let parts = db.query(
        "SELECT type = 'real', atom FROM json_each(?1) ORDER BY key",
        std::slice::from_ref(&text),
    )?;
    let real = |part: &Vec<Value>| part[0] == Value::Int(1);
    if parts.len() != fields.len() || !parts.iter().any(real) {
        return Ok(false);
    }
    // The row is looked for through the key's index: each real of it lies within far more
    // than the digits a recorded key drops of what the key reads as, and one the key reads as
    // endless is past every real of 15 digits. Which of those rows it is, the condition says.
    let mut params = vec![text];
    let mut near = Vec::new();
    for (i, (f, part)) in fields.iter().zip(&parts).enumerate() {
        let (Value::Int(1), Value::Real(v)) = (&part[0], &part[1]) else {
            near.push(format!("{} = json_extract(?1, '$[{i}]')", quoted(f)));
            continue;
        };
        let (low, high) = if v.is_infinite() {
            let edge = 1e308_f64.copysign(*v);
            (edge.min(*v), edge.max(*v))
        } else {
            let span = (v.abs() * 1e-9).max(1e-300);
            (v - span, v + span)
        };
        params.extend([Value::Real(low), Value::Real(high)]);
        near.push(format!(
            "{} BETWEEN ?{} AND ?{}",
            quoted(f),
            params.len() - 1,
            params.len()
        ));
    }
    let held = db.query(
        &format!(
            "SELECT 1 FROM {} WHERE {} AND {} = ?1 AND {} LIMIT 1",
            main_table(&c.table),
            near.join(" AND "),
            key_json(c, ""),
            unfound(c, "?1")
        ),
        &params,
    )?;
    Ok(!held.is_empty())
}

/// Whether a key, as JSON, holds a number written as a real.
fn holds_real(key: &str) -> bool {
    let (mut text, mut escaped) = (false, false);
    for b in key.bytes() {
        match b {
            _ if escaped => escaped = false,
            b'\\' if text => escaped = true,
            b'"' => text = !text,
            b'.' | b'e' | b'E' if !text => return true,
            _ => {}
        }
    }
    false
}

/// Whether the table holds a row whose key, as a mark holds it, is `raw`, which is not UTF-8.
pub(crate) fn holds_raw(db: &Db, c: &Collection, raw: &[u8]) -> Result<bool> {
    let held = db.query(
        &format!(
            "SELECT 1 FROM {} WHERE {} AND {} = CAST(?1 AS TEXT) LIMIT 1",
            main_table(&c.table),
            where_key(c).replace("?1", "CAST(?1 AS TEXT)"),
            key_json(c, "")
        ),
        &[Value::Blob(raw.to_vec())],
    )?;
    Ok(!held.is_empty())
}

/// The keys of the rows of `c` whose `column` holds `local`.
pub(crate) fn rows_naming(
    db: &Db,
    c: &Collection,
    column: &str,
    local: i64,
) -> Result<Vec<String>> {
    let sql = format!(
        "SELECT {} FROM {} WHERE {} = ?1",
        key_json(c, ""),
        main_table(&c.table),
        quoted(column)
    );
    db.query(&sql, &[Value::Int(local)])?
        .iter()
        .map(|r| as_text(&r[0]).map(str::to_string))
        .collect()
}

/// The key the triggers would record for a natural row holding these key values, or `None` if
/// they could not record one: SQLite's JSON holds no blob, and a non-finite real would not read
/// back as itself.
pub(crate) fn natural_key(db: &Db, values: &[Value]) -> Result<Option<String>> {
    let storable = |v: &Value| match v {
        Value::Null | Value::Int(_) | Value::Text(_) => true,
        Value::Real(r) => r.is_finite(),
        Value::Blob(_) | Value::Ref(_) => false,
    };
    if !values.iter().all(storable) {
        return Ok(None);
    }
    let marks = vec!["?"; values.len()].join(", ");
    match db.query(&format!("SELECT json_array({marks})"), values) {
        Ok(rows) => match rows.first().map(|r| &r[0]) {
            Some(Value::Text(key)) => Ok(Some(key.clone())),
            _ => Ok(None),
        },
        Err(e) if crate::db::refused(&e) => Ok(None),
        Err(e) => Err(e),
    }
}

pub(crate) fn triggers(c: &Collection) -> Vec<String> {
    let name = &c.name;
    let table = quoted(&c.table);
    let old = key_json(c, "OLD.");
    // JSON reads some blobs as the JSON they encode, so a blob is refused before it is written.
    let new = match &c.key {
        Key::Minted { .. } => key_json(c, "NEW."),
        Key::Natural { fields } => {
            let parts: Vec<String> = fields
                .iter()
                .map(|f| {
                    let column = format!("NEW.{}", quoted(f));
                    format!(
                        "iif(typeof({column}) = 'blob', RAISE(ABORT, '{BLOB_IN_KEY}'), {column})"
                    )
                })
                .collect();
            format!("json_array({})", parts.join(", "))
        }
    };
    let mut watched: Vec<String> = c.key_columns().iter().map(|k| k.to_string()).collect();
    for f in &c.fields {
        if !watched.contains(&f.name) {
            watched.push(f.name.clone());
        }
    }
    // An update that sets the rowid by one of its own names moves a row whose key is its alias
    // without naming the key column, and fires only a trigger that lists the name it used.
    for alias in ["rowid", "oid", "_rowid_"] {
        if !watched.iter().any(|w| w.eq_ignore_ascii_case(alias)) {
            watched.push(alias.into());
        }
    }
    let watched: Vec<String> = watched.iter().map(|w| quoted(w)).collect();
    let mut moving: Vec<String> = c.key_columns().iter().map(|k| k.to_string()).collect();
    for alias in ["rowid", "oid", "_rowid_"] {
        if !moving.iter().any(|w| w.eq_ignore_ascii_case(alias)) {
            moving.push(alias.into());
        }
    }
    let moving: Vec<String> = moving.iter().map(|w| quoted(w)).collect();
    // Exactly one of the two update triggers runs for an update: the plain one where the row
    // keeps its key, as the recorded key spells it, and the other where it does not.
    let stays = match &c.key {
        Key::Minted { column } => format!("OLD.{0} = NEW.{0}", quoted(column)),
        Key::Natural { .. } => format!("{old} = {new}"),
    };
    // Each write is counted, and the row it marks takes its number. A row moved to another key
    // leaves the old key before it arrives at the new one: the old key takes the number before
    // the new key's.
    let stamp = format!(
        "INSERT INTO fongo_dirty (collection, key, at, seq) VALUES ('{name}', {new}, {NOW}, {THIS_WRITE})
         ON CONFLICT (collection, key) DO UPDATE SET at = excluded.at, seq = excluded.seq;"
    );
    // A minted row at another id is another entity however it came there, and the mark of the id
    // it reaches is only stamped. A natural row that comes back to the key it was collected at
    // is the entity it was, and one that reaches a key another row was collected at is a new
    // row there, as if inserted. To tell them apart, a row that leaves its key carries the
    // number that key's mark was left with, as a negative `gone` in the mark of the key it is
    // at, which every reader takes for none. It keeps the number through further keys, and is
    // home where the mark it reaches holds that number and says only that a row moved from
    // there. At any other key a row has left, it is a new row if the kernel holds an entity for
    // that key; if it holds none the row is new there whatever the mark says, so the mark
    // keeps what the row carries. This runs before the key left is marked, which overwrites
    // what its mark carried.
    let reach = match &c.key {
        Key::Minted { .. } => stamp.clone(),
        Key::Natural { .. } => format!(
            "INSERT INTO fongo_dirty (collection, key, at, seq, gone)
             VALUES ('{name}', {new}, {NOW}, {THIS_WRITE},
                     COALESCE((SELECT gone FROM fongo_dirty
                                WHERE collection = '{name}' AND key = {old} AND gone < 0),
                              1 - {THIS_WRITE}))
             ON CONFLICT (collection, key) DO UPDATE SET at = excluded.at, seq = excluded.seq,
                gone = CASE WHEN gone <= 0 THEN excluded.gone
                            WHEN gone = 1 AND excluded.gone = -seq THEN 1
                            WHEN EXISTS (SELECT 1 FROM fongo_ids
                                          WHERE collection = '{name}' AND key = {new}) THEN 2
                            ELSE excluded.gone END;"
        ),
    };
    vec![
        // A row inserted at a key another row left is a new row there.
        format!(
            "CREATE TRIGGER fongo_{name}_ai AFTER INSERT ON {table} {QUIET} BEGIN {COUNT_WRITE};
             INSERT INTO fongo_dirty (collection, key, at, seq) VALUES ('{name}', {new}, {NOW}, {THIS_WRITE})
             ON CONFLICT (collection, key) DO UPDATE SET at = excluded.at, seq = excluded.seq,
                gone = CASE WHEN gone > 0 THEN 2 ELSE 0 END; END"
        ),
        format!(
            "CREATE TRIGGER fongo_{name}_au AFTER UPDATE OF {} ON {table} {QUIET} AND {stays}
             BEGIN {COUNT_UPDATE}; {stamp} END",
            watched.join(", ")
        ),
        format!(
            "CREATE TRIGGER {} AFTER UPDATE OF {} ON {table} {QUIET} AND NOT ({stays})
             BEGIN {COUNT_UPDATE};
             {reach}
             INSERT INTO fongo_dirty (collection, key, at, gone, seq)
             VALUES ('{name}', {old}, {NOW}, 1, {THIS_WRITE} - 1)
             ON CONFLICT (collection, key) DO UPDATE SET at = excluded.at, seq = excluded.seq,
                gone = max(gone, 1); END",
            quoted(&format!("fongo_{name}$moved_au")),
            moving.join(", ")
        ),
        format!(
            "CREATE TRIGGER fongo_{name}_ad AFTER DELETE ON {table} {QUIET} BEGIN {COUNT_WRITE};
             INSERT INTO fongo_dirty (collection, key, at, gone, seq)
             VALUES ('{name}', {old}, {NOW}, 2, {THIS_WRITE})
             ON CONFLICT (collection, key) DO UPDATE SET at = excluded.at, seq = excluded.seq,
                gone = 2; END"
        ),
    ]
}

/// Refuses a registry the tables cannot carry, before anything is laid down. Every table is one
/// of the main database that no temporary table hides, and no two collections share one. A
/// minted key is the table's `INTEGER PRIMARY KEY`. A natural key is held unique by the rowid,
/// which is then one of its columns, or by a unique index over some of them, and none of its
/// columns is declared `BLOB`, which the recorded key does not carry. Key and identity columns
/// compare as `BINARY`, as the model compares them. A local dependent names a column that
/// exists, and a local default given as SQL prepares. The connection binds to a statement as many
/// variables as the kernel's own statements and a write of a row of each collection bind.
pub(crate) fn check(db: &Db, registry: &Registry) -> Result<()> {
    let bad = |message: String| Err(Error::Registry(message));
    let allowed = db.variable_limit();
    if allowed < KERNEL_VARIABLES {
        return bad(format!(
            "the kernel's own statements bind up to {KERNEL_VARIABLES} variables, and this \
             connection binds at most {allowed} to a statement (SQLITE_LIMIT_VARIABLE_NUMBER)"
        ));
    }
    let mut tables = BTreeSet::new();
    for c in registry.collections() {
        let table = &c.table;
        if !in_main(db, table)? {
            return bad(format!(
                "table `{table}` does not exist in the main database"
            ));
        }
        // A trigger is laid on the table its name finds, which is the temporary one.
        if hidden(db, table)? {
            return bad(format!(
                "a temporary table or view named `{table}` hides the table"
            ));
        }
        if !tables.insert(table.to_lowercase()) {
            return bad(format!(
                "table `{table}` is named by more than one collection"
            ));
        }
        let info = table_info(db, table)?;
        let declared = |column: &str| info.iter().find(|i| i.name == column);
        let primary: Vec<&ColumnInfo> = info.iter().filter(|i| i.primary).collect();
        let indexed = db.query(
            "SELECT 1 FROM pragma_index_list(?1, 'main') WHERE origin = 'pk'",
            &[Value::Text(table.clone())],
        )?;
        let rowid = match primary[..] {
            [only] if only.declared.eq_ignore_ascii_case("INTEGER") && indexed.is_empty() => {
                Some(only.name.as_str())
            }
            _ => None,
        };
        for column in c.key_columns() {
            if declared(column).is_none() {
                return bad(format!("`{table}` has no column `{column}`"));
            }
        }
        match &c.key {
            Key::Minted { column } => {
                if rowid != Some(column.as_str()) {
                    return bad(format!(
                        "key column `{table}.{column}` of a minted collection must be the table's INTEGER PRIMARY KEY"
                    ));
                }
            }
            Key::Natural { fields } => {
                for f in fields {
                    let kind = declared(f).map(|i| i.declared.to_uppercase());
                    let kind = kind.as_deref().unwrap_or_default();
                    let other = ["INT", "CHAR", "CLOB", "TEXT"];
                    if kind.contains("BLOB") && !other.iter().any(|t| kind.contains(t)) {
                        return bad(format!(
                            "key column `{table}.{f}` of a natural collection is declared `{kind}`; the key the kernel records holds no blob"
                        ));
                    }
                }
                let by_rowid = rowid.is_some_and(|r| fields.iter().any(|f| f == r));
                if !by_rowid && !held_unique(db, table, fields)? {
                    return bad(format!(
                        "key `{table}.{}` of a natural collection must be held unique by the table's primary key or a unique index that is not partial",
                        fields.join(", ")
                    ));
                }
            }
        }
        // A column of no affinity keeps 1 and 1.0 as they were written, which the model tells
        // apart and a unique index does not: the second of two such rows could never be written.
        let strict = !c.identity.is_empty()
            && !db
                .query(
                    "SELECT 1 FROM pragma_table_list WHERE schema = 'main' AND name = ?1 AND strict",
                    &[Value::Text(table.clone())],
                )?
                .is_empty();
        for column in c.identity.iter().flatten() {
            let kind = declared(column).map(|i| i.declared.to_uppercase());
            let kind = kind.as_deref().unwrap_or_default();
            let typed = ["INT", "CHAR", "CLOB", "TEXT"];
            let bare = if strict {
                kind == "ANY"
            } else {
                kind.is_empty() || kind.contains("BLOB")
            };
            if bare && !typed.iter().any(|t| kind.contains(t)) {
                return bad(format!(
                    "identity column `{table}.{column}` is declared with no type, as a blob or as ANY in a STRICT table; it holds numbers equal in value as different values, which an identity cannot tell from one"
                ));
            }
        }
        let identities = c.identity.iter().flatten().map(String::as_str);
        let compared: BTreeSet<&str> = match &c.key {
            Key::Minted { .. } => identities.collect(),
            Key::Natural { fields } => identities
                .chain(fields.iter().map(String::as_str))
                .collect(),
        };
        for column in compared {
            if let Some(collation) = db.collation(table, column)?
                && !collation.eq_ignore_ascii_case("BINARY")
            {
                return bad(format!(
                    "key or identity column `{table}.{column}` has the collation `{collation}`; it must compare as BINARY"
                ));
            }
        }
        for (dependent, column) in &c.local_dependents {
            if !in_main(db, dependent)? {
                return bad(format!(
                    "table `{dependent}`, a local dependent of `{}`, does not exist in the main database",
                    c.name
                ));
            }
            if !table_info(db, dependent)?.iter().any(|i| &i.name == column) {
                return bad(format!("`{dependent}` has no column `{column}`"));
            }
        }
        for (column, default) in &c.local_defaults {
            if let LocalDefault::Sql(sql) = default
                && let Err(e) = db.prepares(&format!("SELECT ({sql})"))
            {
                return bad(format!(
                    "the local default of `{table}.{column}` does not prepare: {e}"
                ));
            }
        }
        let needed = row_variables(c);
        if needed > allowed {
            return bad(format!(
                "writing a row of `{table}` binds {needed} variables, and this connection binds \
                 at most {allowed} to a statement (SQLITE_LIMIT_VARIABLE_NUMBER)"
            ));
        }
    }
    Ok(())
}

/// The most variables a statement of the kernel's own binds, whatever the registry: recording the
/// base of a local edit to a field that reports conflicts binds this many.
pub(crate) const KERNEL_VARIABLES: usize = 11;

/// The most variables a write of one row of `c` binds: an insert binds every field, each local
/// default given as a value and a minted key; an update binds the fields it sets and the key.
pub(crate) fn row_variables(c: &Collection) -> usize {
    let values = c
        .local_defaults
        .iter()
        .filter(|(_, d)| matches!(d, LocalDefault::Value(_)))
        .count();
    c.fields.len()
        + match c.key {
            Key::Minted { .. } => 1 + values,
            Key::Natural { .. } => values.max(1),
        }
}

struct ColumnInfo {
    name: String,
    declared: String,
    primary: bool,
}

fn in_main(db: &Db, table: &str) -> Result<bool> {
    let found = db.query(
        "SELECT 1 FROM main.sqlite_master WHERE type = 'table' AND name = ?1 COLLATE NOCASE",
        &[Value::Text(table.into())],
    )?;
    Ok(!found.is_empty())
}

fn hidden(db: &Db, table: &str) -> Result<bool> {
    let found = db.query(
        "SELECT 1 FROM temp.sqlite_master
          WHERE type IN ('table', 'view') AND name = ?1 COLLATE NOCASE",
        &[Value::Text(table.into())],
    )?;
    Ok(!found.is_empty())
}

fn table_info(db: &Db, table: &str) -> Result<Vec<ColumnInfo>> {
    db.query(
        "SELECT name, type, pk FROM pragma_table_info(?1, 'main')",
        &[Value::Text(table.into())],
    )?
    .iter()
    .map(|row| {
        Ok(ColumnInfo {
            name: as_text(&row[0])?.to_string(),
            declared: as_text(&row[1])?.to_string(),
            primary: as_int(&row[2])? > 0,
        })
    })
    .collect()
}

/// Whether a unique index of the table that is not partial covers only columns among `fields`,
/// so that no two rows hold the same values in all of them.
fn held_unique(db: &Db, table: &str, fields: &[String]) -> Result<bool> {
    let indexes = db.query(
        "SELECT name FROM pragma_index_list(?1, 'main') WHERE \"unique\" = 1 AND partial = 0",
        &[Value::Text(table.into())],
    )?;
    for index in indexes {
        let columns = db.query(
            "SELECT name FROM pragma_index_info(?1, 'main')",
            &[index[0].clone()],
        )?;
        let within = |row: &Vec<Value>| matches!(&row[0], Value::Text(n) if fields.contains(n));
        if !columns.is_empty() && columns.iter().all(within) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Which synced columns never hold NULL, read from the tables' definitions: those declared
/// `NOT NULL` and a rowid alias. Refuses a registry whose tables lack a column it names, or whose
/// natural keys accept NULL: two rows with NULL in the key would be one entity, which no unique
/// constraint enforces.
pub(crate) fn columns(db: &Db, registry: &Registry) -> Result<Columns> {
    let mut columns = Columns::new();
    for c in registry.collections() {
        let table = sql_text(&c.table);
        let info = db.query(
            &format!("SELECT name, \"notnull\", pk, type FROM pragma_table_info({table}, 'main')"),
            &[],
        )?;
        if info.is_empty() {
            return Err(Error::Registry(format!(
                "table `{}` does not exist",
                c.table
            )));
        }
        let mut not_null = BTreeSet::new();
        let mut present = BTreeSet::new();
        let mut primary = Vec::new();
        for row in &info {
            let name = as_text(&row[0])?.to_string();
            if as_int(&row[1])? == 1 {
                not_null.insert(name.clone());
            }
            if as_int(&row[2])? > 0 {
                primary.push((name.clone(), as_text(&row[3])?.to_string()));
            }
            present.insert(name);
        }
        if let [(name, declared)] = primary.as_slice()
            && declared.eq_ignore_ascii_case("INTEGER")
            && !has_primary_key_index(db, &table)?
        {
            not_null.insert(name.clone());
        }
        let mut needed: Vec<&str> = c.key_columns();
        needed.extend(c.fields.iter().map(|f| f.name.as_str()));
        needed.extend(c.local_defaults.iter().map(|(col, _)| col.as_str()));
        if let Some(missing) = needed.iter().find(|n| !present.contains(**n)) {
            return Err(Error::Registry(format!(
                "`{}` has no column `{missing}`",
                c.table
            )));
        }
        if let Key::Natural { fields } = &c.key
            && let Some(open) = fields.iter().find(|f| !not_null.contains(*f))
        {
            return Err(Error::Registry(format!(
                "key column `{}.{open}` of a natural collection must be NOT NULL or the table's INTEGER PRIMARY KEY",
                c.table
            )));
        }
        for f in &c.fields {
            if not_null.contains(&f.name) {
                columns = columns.not_null(&c.name, &f.name);
            }
        }
    }
    Ok(columns)
}

/// Whether SQLite keeps an index for the table's primary key. Of rowid tables, only one whose key
/// is the rowid itself has none; that covers `INTEGER PRIMARY KEY DESC` (an index, not an alias)
/// and WITHOUT ROWID tables (always an index).
fn has_primary_key_index(db: &Db, table: &str) -> Result<bool> {
    let rows = db.query(
        &format!("SELECT count(*) FROM pragma_index_list({table}, 'main') WHERE origin = 'pk'"),
        &[],
    )?;
    Ok(rows.first().map(|r| as_int(&r[0])).transpose()? != Some(0))
}

/// A string literal for SQL; names are plain identifiers, as the registry requires.
fn sql_text(name: &str) -> String {
    format!("'{name}'")
}
