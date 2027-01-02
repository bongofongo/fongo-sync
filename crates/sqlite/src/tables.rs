//! The application's tables: reading a row by its key, the triggers that notice its writes, and
//! what its definitions say about NULL.

use std::collections::{BTreeMap, BTreeSet};

use fongo_sync_core::Value;
use fongo_sync_core::model::Row;
use fongo_sync_core::plan::Columns;

use crate::db::{Db, as_blob, as_int, as_text, main_table, quoted};
use crate::error::{Error, Result};
use crate::key_text;
use crate::registry::{Collection, Field, Key, Kind, LocalDefault, Registry};
use crate::store::TABLE_LIST;

/// `fongo_dirty.gone` for a key whose row moved to another key, and for one whose row was
/// removed or another row arrived at; a removal outranks a move. A negative value is not one of
/// these: it is what a row that moved here carries, or how many removals were not done when that
/// of this row began (see [`triggers`]), and reads as none.
pub(crate) const MOVED: i64 = 1;
pub(crate) const REMOVED: i64 = 2;

/// The wall clock in milliseconds, as the triggers stamp writes.
pub(crate) const NOW: &str = "CAST(unixepoch('subsec') * 1000 AS INTEGER)";

const QUIET: &str = "WHEN COALESCE((SELECT value FROM fongo_meta WHERE key = 'applying'), 0) <> 1";

/// An extra condition after [`QUIET`] on a base trigger signals that it
/// relies on companion triggers. An update delegates key moves and an
/// insert has a pair of triggers to capture replacements.
pub(crate) const LEAVES: &str = "<> 1 AND ";

/// Counts `$n` writes in [`crate::store::WRITTEN`]. A count that is missing or not an integer
/// starts again past every number a mark holds and past [`crate::store::EXAMINED`], as an install
/// puts it back: started again from 1, it would number writes as ones a collect looked at.
macro_rules! count {
    ($n:literal) => {
        count!("", $n)
    };
    ($schema:literal, $n:literal) => {
        concat!(
            "INSERT INTO ",
            $schema,
            "fongo_meta (key, value) VALUES ('written', ",
            $n,
            " + max(0,
                COALESCE((SELECT value FROM ",
            $schema,
            "fongo_meta
                          WHERE key = 'marks_examined' AND typeof(value) = 'integer'), 0),
                COALESCE((SELECT max(seq) FROM ",
            $schema,
            "fongo_dirty), 0)))
             ON CONFLICT (key) DO UPDATE SET value = CASE
                WHEN typeof(value) = 'integer' THEN value + ",
            $n,
            " ELSE excluded.value END"
        )
    };
}

/// Counts one write.
const COUNT_WRITE: &str = count!(1);

/// Counts one update as two writes, the first leaving the row's key and the second arriving at
/// it, which is the same key unless the row moved.
const COUNT_UPDATE: &str = count!(2);

/// The number of the write last counted.
const THIS_WRITE: &str = "(SELECT value FROM fongo_meta WHERE key = 'written')";

/// Counts one more removal begun and not done, in the `fongo_meta` key `removing`, which only the
/// capture triggers read. One that a trigger of the application's skips is never done, so the
/// count says something only beside an earlier one.
const COUNT_REMOVING: &str = "INSERT INTO fongo_meta (key, value) VALUES ('removing', 1)
             ON CONFLICT (key) DO UPDATE SET value = COALESCE(value, 0) + 1";

/// [`COUNT_WRITE`] outside a trigger, where a temporary table may hide the kernel's: a trigger
/// of the main database reads only its own tables, and SQLite refuses a schema name in one.
const COUNT_OWN_WRITE: &str = count!("main.", 1);

/// Counts one write and answers its number, for marks the kernel makes itself.
pub(crate) fn next_write(db: &Db) -> Result<i64> {
    let rows = db.query(&format!("{COUNT_OWN_WRITE} RETURNING value"), &[])?;
    match rows.first() {
        Some(r) => as_int(&r[0]),
        None => Err(Error::Corrupt("counting a write returned nothing".into())),
    }
}

/// The time and number a write made now is marked with.
pub(crate) fn now(db: &Db) -> Result<(i64, i64)> {
    let at = match db.query(&format!("SELECT {NOW}"), &[])?.first() {
        Some(r) => as_int(&r[0])?,
        None => 0,
    };
    Ok((at, next_write(db)?))
}

/// Marks the row at `key`, as a write would, unless it is marked: with `None`, as written now;
/// else with the time, number and `gone` given.
pub(crate) fn mark(
    db: &Db,
    c: &Collection,
    key: &str,
    from: Option<(i64, i64, i64)>,
) -> Result<()> {
    let (at, seq, gone) = match from {
        Some(m) => m,
        None => {
            let (at, seq) = now(db)?;
            (at, seq, 0)
        }
    };
    let (at, seq, gone) = (Value::Int(at), Value::Int(seq), Value::Int(gone));
    db.exec(
        "INSERT INTO main.fongo_dirty (collection, key, at, seq, gone) VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT (collection, key) DO NOTHING",
        &[
            Value::Text(c.name.clone()),
            Value::Text(key.into()),
            at,
            seq,
            gone,
        ],
    )?;
    Ok(())
}

/// A row's key as the triggers write it: the JSON array of its key columns, in SQL, which is the
/// text [`natural_key`] writes where the SQLite linked writes reals as the kernel does.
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

/// The condition that picks a row by its key, bound from `?1` on by [`key_params`].
pub(crate) fn where_key(c: &Collection) -> String {
    match &c.key {
        Key::Minted { column } => format!("{} = ?1", quoted(column)),
        Key::Natural { fields } => fields
            .iter()
            .enumerate()
            .map(|(i, f)| format!("{} = ?{}", quoted(f), i + 1))
            .collect::<Vec<_>>()
            .join(" AND "),
    }
}

/// Whether `key` is the text of a key of `c`, as a mark of a row the kernel can find holds it: a
/// natural key's text holds a value for each of its columns, and none that JSON nests. A mark the
/// triggers of an earlier build wrote for a blob that reads as JSON is not.
pub(crate) fn is_key(c: &Collection, key: &str) -> bool {
    match &c.key {
        Key::Minted { .. } => local_of(key).is_some(),
        Key::Natural { fields } => key_text::read(key).is_some_and(|v| v.len() == fields.len()),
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

/// What binds [`where_key`] for this key: a minted row's id, or a natural key's values as
/// [`key_text::read`] reads them. A natural key holding a real is refused where the SQLite linked
/// writes reals otherwise ([`key_text::alike`]): its text may be a mark the triggers wrote, which
/// would name another row.
pub(crate) fn key_params(db: &Db, c: &Collection, key: &str) -> Result<Vec<Value>> {
    match &c.key {
        Key::Minted { .. } => local_of(key)
            .map(|local| vec![Value::Int(local)])
            .ok_or_else(|| Error::Corrupt(format!("a key of `{}` is not a minted key", c.name))),
        Key::Natural { fields } => {
            let values = key_text::read(key)
                .filter(|v| v.len() == fields.len())
                .ok_or_else(|| Error::Corrupt(format!("a key is not one of `{}`", c.name)))?;
            if values.iter().any(|v| matches!(v, Value::Real(_))) && !key_text::alike(db)? {
                return Err(key_text::refused(&c.name));
            }
            Ok(values)
        }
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
    let rows = db.query(&sql, &key_params(db, c, key)?)?;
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

/// Refuses a natural key of `c` holding a real where the SQLite linked writes reals otherwise
/// ([`key_text::alike`]), as [`key_params`] does: the text that SQLite writes for it may stand for
/// another row too.
pub(crate) fn refuse_real(db: &Db, c: &Collection, key: &str) -> Result<()> {
    if matches!(c.key, Key::Natural { .. })
        && !key_text::alike(db)?
        && key_text::read(key).is_some_and(|v| v.iter().any(|v| matches!(v, Value::Real(_))))
    {
        return Err(key_text::refused(&c.name));
    }
    Ok(())
}

/// Every row of a table. A real in a natural key is refused as [`refuse_real`] refuses it.
pub(crate) fn every_row(db: &Db, c: &Collection) -> Result<Rows> {
    let key = key_json(c, "");
    let mut columns = vec![format!("CAST({key} AS BLOB)")];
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
        refuse_real(db, c, &String::from_utf8_lossy(raw))?;
        match std::str::from_utf8(raw) {
            Ok(key) if !altered => {
                let row = c
                    .fields
                    .iter()
                    .zip(&values[1..])
                    .map(|(f, v)| (f.name.clone(), v.clone()))
                    .collect();
                out.rows.push((key.to_string(), row));
            }
            _ => out.unsendable.push(raw.clone()),
        }
    }
    Ok(out)
}

/// Whether `key` reads as a real that is not finite and finds a row whose key is written
/// otherwise: 15 digits of a real near the largest, which read as infinity, written for that real
/// and not for the row at infinity they find.
pub(crate) fn overread(db: &Db, c: &Collection, key: &str) -> Result<bool> {
    if !matches!(c.key, Key::Natural { .. }) || !holds_real(key) {
        return Ok(false);
    }
    let mut params = key_params(db, c, key)?;
    if !params
        .iter()
        .any(|v| matches!(v, Value::Real(r) if r.is_infinite()))
    {
        return Ok(false);
    }
    params.push(Value::Text(key.into()));
    let found = db.query(
        &format!(
            "SELECT 1 FROM {} WHERE {} AND {} <> ?{}",
            main_table(&c.table),
            where_key(c),
            key_json(c, ""),
            params.len()
        ),
        &params,
    )?;
    Ok(!found.is_empty())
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

/// Whether the table holds a row whose key, as a mark holds it, is `raw`, which is not UTF-8: the
/// row whose key's text is `raw`, looked for through the key's index by its values, a real read
/// here and the rest read by SQLite, which reads text and integers as it wrote them. A real in it
/// is refused as [`refuse_real`] refuses it.
pub(crate) fn holds_raw(db: &Db, c: &Collection, raw: &[u8]) -> Result<bool> {
    let Key::Natural { fields } = &c.key else {
        return Ok(false);
    };
    let lossy = String::from_utf8_lossy(raw);
    refuse_real(db, c, &lossy)?;
    let read = key_text::read(&lossy).filter(|v| v.len() == fields.len());
    let mut params = vec![Value::Blob(raw.to_vec())];
    let mut found = Vec::new();
    for (i, f) in fields.iter().enumerate() {
        match read.as_ref().map(|v| &v[i]) {
            Some(Value::Real(r)) => {
                params.push(Value::Real(*r));
                found.push(format!("{} = ?{}", quoted(f), params.len()));
            }
            _ => found.push(format!(
                "{} = json_extract(CAST(?1 AS TEXT), '$[{i}]')",
                quoted(f)
            )),
        }
    }
    let held = db.query(
        &format!(
            "SELECT 1 FROM {} WHERE {} AND {} = CAST(?1 AS TEXT) LIMIT 1",
            main_table(&c.table),
            found.join(" AND "),
            key_json(c, "")
        ),
        &params,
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

/// Whether the row at `key` holds in `field` what its column has by default. Says no of a default
/// that cannot be read here. At most three statements.
pub(crate) fn holds_default(db: &Db, c: &Collection, key: &str, field: &str) -> Result<bool> {
    let found = db.query(
        "SELECT dflt_value FROM main.pragma_table_info(?1, 'main') WHERE name = ?2",
        &[Value::Text(c.table.clone()), Value::Text(field.into())],
    )?;
    let Some([Value::Text(default)]) = found.first().map(Vec::as_slice) else {
        return Ok(false);
    };
    // SQLite takes a name alone for the text it spells, where a query would look for a column.
    let mut rest = default.as_str();
    let name = sql_token(&mut rest).filter(|_| rest.trim().is_empty());
    let default = match name {
        Some(name) if spells_text(name) => format!("'{}'", unquoted(name).replace('\'', "''")),
        _ => default.clone(),
    };
    let sql = format!(
        "SELECT {} IS ({default}\n) COLLATE BINARY FROM {} WHERE {}",
        quoted(field),
        main_table(&c.table),
        where_key(c)
    );
    if db.prepares(&sql).is_err() {
        return Ok(false);
    }
    let held = db.query(&sql, &key_params(db, c, key)?)?;
    Ok(held.first().is_some_and(|r| r[0] == Value::Int(1)))
}

/// Whether `token`, alone as a column's default, is a name, which SQLite takes for a text.
fn spells_text(token: &str) -> bool {
    let word = token.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_' || !c.is_ascii());
    let known = [
        "null",
        "true",
        "false",
        "current_time",
        "current_date",
        "current_timestamp",
    ];
    token.starts_with(['"', '`', '['])
        || word && !known.iter().any(|k| token.eq_ignore_ascii_case(k))
}

/// The key the kernel records for a row of `c` holding these key values, [`key_text::write`], or
/// `None` if it records none: JSON holds no blob and no real that is not a number, and SQLite
/// stores no text longer than its limit. A real is refused where the SQLite
/// linked writes reals otherwise, as [`key_params`] refuses it.
pub(crate) fn natural_key(db: &Db, c: &Collection, values: &[Value]) -> Result<Option<String>> {
    let Some(key) = key_text::write(values) else {
        return Ok(None);
    };
    if values.iter().any(|v| matches!(v, Value::Real(_))) && !key_text::alike(db)? {
        return Err(key_text::refused(&c.name));
    }
    Ok((key.len() <= db.length_limit()).then_some(key))
}

/// Whether a mark says that its row is being removed: the trigger that runs before a removal
/// gives `cleared` a number past the mark's own, negated. Any write to the row takes a later
/// number, and ends it where a trigger of the application's skipped the removal.
const LEAVING: &str = "cleared + seq < 0";

/// The collection a field of `c` refers to, where the reference is one that goes NULL with its
/// target.
fn let_go_by<'a>(registry: &'a Registry, c: &Collection, f: &Field) -> Option<&'a Collection> {
    let Kind::Ref {
        collection,
        owned: false,
    } = &f.kind
    else {
        return None;
    };
    if c.key_columns().contains(&f.name.as_str()) {
        return None;
    }
    let target = &registry.collections()[registry.index(collection)?];
    matches!(target.key, Key::Minted { .. }).then_some(target)
}

/// What `cleared` becomes for an update that keeps its row's key, in SQL; `None` for a collection
/// with no reference to clear. The number of the write if it did nothing but clear references
/// whose targets the marks say are gone; where some are only being removed, the number of the
/// first of those removals to begin, negated; and NULL for any other update. SQLite runs
/// `ON DELETE SET NULL` once the target has left its table and before the triggers that run after
/// its removal, while an application that clears a reference and then deletes its target clears it
/// first. The target's marks say which of the two it was, and not its table: SQLite resolves every
/// trigger as it renames a table, so one naming another table than its own would have that table
/// be rebuilt only under a suspend. The test an ordinary update fails comes first.
fn only_cleared(registry: &Registry, c: &Collection) -> Option<String> {
    let mut any = Vec::new();
    let mut all = Vec::new();
    let mut leaving = Vec::new();
    for f in &c.fields {
        let column = quoted(&f.name);
        if c.key_columns().contains(&f.name.as_str()) {
            continue;
        }
        let Some(target) = let_go_by(registry, c, f) else {
            all.push(format!("NEW.{column} IS OLD.{column}"));
            continue;
        };
        let marked = format!(
            "FROM fongo_dirty WHERE collection = '{}'
                      AND key = '[' || OLD.{column} || ']'",
            target.name
        );
        all.push(format!(
            "(NEW.{column} IS OLD.{column} OR (NEW.{column} IS NULL
                      AND EXISTS (SELECT 1 {marked} AND ({LEAVING} OR gone = {REMOVED} AND cleared = seq))))"
        ));
        leaving.push(format!(
            "SELECT cleared {marked} AND NEW.{column} IS NULL AND {LEAVING}"
        ));
        any.push(format!(
            "(NEW.{column} IS NULL AND OLD.{column} IS NOT NULL)"
        ));
    }
    (!any.is_empty()).then(|| {
        format!(
            "CASE WHEN ({}) AND {} THEN
                COALESCE((SELECT max(cleared) FROM ({})), {THIS_WRITE}) END",
            any.join(" OR "),
            all.join(" AND "),
            leaving.join(" UNION ALL ")
        )
    })
}

pub(crate) fn triggers(
    registry: &Registry,
    c: &Collection,
    conflicts: Option<&str>,
) -> Vec<String> {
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
    // A row marked by any other write since the last collect stays one, whatever clears its
    // references after. One whose target is still being removed keeps the number of that removal,
    // negated, until it is done: of several, that of the first to begin, which is done last, as
    // where `ON DELETE CASCADE` takes along another row this one refers to.
    let kept = match only_cleared(registry, c) {
        None => stamp.clone(),
        Some(cleared) => format!(
            "INSERT INTO fongo_dirty (collection, key, at, seq, cleared)
             VALUES ('{name}', {new}, {NOW}, {THIS_WRITE}, {cleared})
             ON CONFLICT (collection, key) DO UPDATE SET at = excluded.at, seq = excluded.seq,
                cleared = CASE WHEN cleared = seq THEN excluded.cleared
                               WHEN cleared < 0 AND cleared + seq >= 0
                               THEN iif(excluded.cleared > 0, cleared,
                                        max(cleared, excluded.cleared)) END;"
        ),
    };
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
    // LEAVES in the insert trigger tells a later open to expect the two
    // BEFORE triggers too, even if one of them has been dropped.
    let insert = if conflicts.is_some() { " AND 1" } else { "" };
    let mut capture = vec![
        // A row inserted at a key another row left is a new row there.
        format!(
            "CREATE TRIGGER fongo_{name}_ai AFTER INSERT ON {table} {QUIET}{insert} BEGIN {COUNT_WRITE};
             INSERT INTO fongo_dirty (collection, key, at, seq) VALUES ('{name}', {new}, {NOW}, {THIS_WRITE})
             ON CONFLICT (collection, key) DO UPDATE SET at = excluded.at, seq = excluded.seq,
                gone = CASE WHEN gone > 0 THEN 2 ELSE 0 END; END"
        ),
        format!(
            "CREATE TRIGGER fongo_{name}_au AFTER UPDATE OF {} ON {table} {QUIET} AND {stays}
             BEGIN {COUNT_UPDATE}; {kept} END",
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
    ];
    let referred = registry.collections().iter().any(|r| {
        r.fields
            .iter()
            .any(|f| let_go_by(registry, r, f).is_some_and(|t| t.name == *name))
    });
    if referred {
        // A removal is marked as it begins, with a number no write has, which `only_cleared` gives
        // the rows whose references to it are cleared. A trigger of the application's may still
        // skip it, so nothing here says that the row goes, and an earlier mark keeps the rest of
        // what it says. Once the row is gone, the clearings that hold its number are the removal's.
        // One the application made after a removal that was skipped holds the number of that one,
        // which is never done, and stays its edit, whatever else is removed.
        //
        // A row that lost references to this removal and to others begun within it holds only this
        // one's number, so it followed them all only if none of those was skipped: if as many
        // removals are not done now as when this one began, which its mark tells by `gone`. A mark
        // that has something else to say there counts as if some were: with foreign keys on, what
        // refers to such a row was written since the last collect, and is sent in any case.
        //
        // Until a row is written there again, the mark says by `cleared` that there is none. A
        // trigger of the application's that runs before the last of these may have written one
        // there already, which its mark says by a later number than the removal's.
        let removing = "(SELECT value FROM fongo_meta WHERE key = 'removing')";
        let began = format!(
            "(SELECT -cleared FROM fongo_dirty WHERE collection = '{name}' AND key = {old}
                      AND {LEAVING} AND gone = -{removing})"
        );
        capture.push(format!(
            "CREATE TRIGGER {} BEFORE DELETE ON {table} {QUIET} BEGIN {COUNT_UPDATE};
             {COUNT_REMOVING};
             INSERT INTO fongo_dirty (collection, key, at, gone, seq, cleared)
             VALUES ('{name}', {old}, {NOW}, -{removing}, {THIS_WRITE} - 1, -{THIS_WRITE})
             ON CONFLICT (collection, key) DO UPDATE SET cleared = excluded.cleared,
                gone = iif(gone > 0, gone, excluded.gone); END",
            quoted(&format!("fongo_{name}$leaving_ad"))
        ));
        capture.push(format!(
            "CREATE TRIGGER fongo_{name}_ad AFTER DELETE ON {table} {QUIET} BEGIN {COUNT_WRITE};
             UPDATE fongo_dirty SET cleared = seq
              WHERE seq > {began} AND cleared + seq >= 0 AND cleared = -{began};
             UPDATE fongo_meta SET value = value - 1 WHERE key = 'removing';
             INSERT INTO fongo_dirty (collection, key, at, gone, seq, cleared)
             VALUES ('{name}', {old}, {NOW}, {REMOVED}, {THIS_WRITE}, {THIS_WRITE})
             ON CONFLICT (collection, key) DO UPDATE SET at = excluded.at, seq = excluded.seq,
                gone = {REMOVED}, cleared = CASE WHEN {LEAVING} THEN excluded.cleared END; END"
        ));
    } else {
        capture.push(format!(
            "CREATE TRIGGER fongo_{name}_ad AFTER DELETE ON {table} {QUIET} BEGIN {COUNT_WRITE};
             INSERT INTO fongo_dirty (collection, key, at, gone, seq)
             VALUES ('{name}', {old}, {NOW}, 2, {THIS_WRITE})
             ON CONFLICT (collection, key) DO UPDATE SET at = excluded.at, seq = excluded.seq,
                gone = 2; END"
        ));
    }
    if let Some(conflicts) = conflicts {
        // REPLACE can remove several rows without firing any delete triggers.
        // Mark candidates while the indexes still point to them. Do not say
        // they are gone: IGNORE and upserts can leave them in place, and the
        // same key may be written back. Keep any earlier mark intact.
        for (event, suffix, filter) in [
            ("INSERT", "ai", "1".to_string()),
            ("UPDATE", "au", format!("displaced <> {old}")),
        ] {
            let from = format!("FROM ({conflicts}) WHERE {filter}");
            capture.push(format!(
                "CREATE TRIGGER {trigger} BEFORE {event} ON {table}
                 {QUIET} AND EXISTS (SELECT 1 {from})
                 BEGIN {COUNT_WRITE};
                 INSERT INTO fongo_dirty (collection, key, at, seq)
                 SELECT '{name}', displaced, {NOW}, {THIS_WRITE} {from}
                 ON CONFLICT (collection, key) DO NOTHING; END",
                trigger = quoted(&format!("fongo_{name}$replace_{suffix}")),
            ));
        }
    }
    capture
}

/// A natural key can live on a rowid table with no INTEGER PRIMARY KEY.
/// Any unshadowed spelling names the same storage id. Include generated
/// columns when checking which spellings the application has taken.
fn unnamed_rowid(db: &Db, table: &str, columns: &[ColumnInfo]) -> Result<Option<&'static str>> {
    let rows = db.query(
        "SELECT 1 FROM main.pragma_table_list(?1) WHERE schema = 'main' AND wr = 0",
        &[Value::Text(table.into())],
    )?;
    if rows.is_empty() {
        return Ok(None);
    }
    let mut aliases = ["rowid", "oid", "_rowid_"].into_iter();
    Ok(aliases.find(|alias| {
        !columns
            .iter()
            .any(|col| col.name.eq_ignore_ascii_case(alias))
    }))
}

/// The nth key term in a CREATE INDEX. Commas inside calls and quoted
/// names do not separate terms. SQLite reports their positions in seqno.
fn index_term(mut sql: &str, mut position: i64) -> Option<Vec<&str>> {
    while sql_token(&mut sql)? != "(" {}
    let mut depth = 0;
    let mut term = Vec::new();
    while let Some(token) = sql_token(&mut sql) {
        match token {
            "(" => depth += 1,
            ")" if depth == 0 => return (position == 0).then_some(term),
            ")" => depth -= 1,
            "," if depth == 0 => {
                if position == 0 {
                    return Some(term);
                }
                position -= 1;
                continue;
            }
            _ => {}
        }
        if position == 0 {
            term.push(token);
        }
    }
    None
}

/// Rebuild only unary functions that can be applied to the supplied value
/// before SQLite checks the row. Arbitrary expressions can fail for rows
/// outside a partial index or depend on column affinity that NEW lacks.
/// The enclosing index supplies the collation independently through xinfo.
fn unary_term<'a>(tokens: &[&str], info: &'a [ColumnInfo]) -> Option<(&'a str, String, String)> {
    let (name, calls, count) = unary_call(tokens)?;
    let column = info
        .iter()
        .find(|col| col.name.eq_ignore_ascii_case(name))?;
    Some((&column.name, calls, ")".repeat(count)))
}

/// What [`unary_term`] reads of a term alone: the name in it, the functions called and their count.
fn unary_call<'t>(mut tokens: &[&'t str]) -> Option<(&'t str, String, usize)> {
    let mut calls = String::new();
    let mut count = 0;
    while let [function, "(", rest @ ..] = tokens {
        let function = function.to_ascii_lowercase();
        if !matches!(
            function.as_str(),
            "lower" | "upper" | "trim" | "ltrim" | "rtrim" | "length"
        ) {
            return None;
        }
        calls.push_str(&function);
        calls.push('(');
        count += 1;
        tokens = rest;
    }
    let (column, mut rest) = tokens.split_first()?;
    if count == 0 || !rest.get(..count)?.iter().all(|token| *token == ")") {
        return None;
    }
    rest = &rest[count..];
    if let [keyword, _, tail @ ..] = rest
        && keyword.eq_ignore_ascii_case("collate")
    {
        rest = tail;
    }
    if !rest.is_empty()
        && !matches!(rest, [s] if s.eq_ignore_ascii_case("asc") || s.eq_ignore_ascii_case("desc"))
    {
        return None;
    }
    Some((column_name(column)?, calls, count))
}

/// The name a token of an index's definition is, unless it is a string.
fn column_name(token: &str) -> Option<&str> {
    match token.as_bytes().first()? {
        b'"' | b'`' | b'[' => Some(&token[1..token.len() - 1]),
        b'\'' => None,
        _ => Some(token),
    }
}

/// Whether [`conflicts`] cannot look for a row in a unique index, by its text and its table's: a
/// term is neither a column nor what [`unary_term`] reads. It may say so of one that can be looked
/// in, never the reverse.
pub(crate) fn unseen_index(sql: &str, table_sql: &str) -> bool {
    let table_sql = table_sql.to_ascii_lowercase();
    let column = |name: &str| {
        !name.starts_with(|c: char| c.is_ascii_digit())
            && table_sql.contains(&name.to_ascii_lowercase())
    };
    let word = |token: &str, word: &str| token.eq_ignore_ascii_case(word);
    for position in 0.. {
        let Some(term) = index_term(sql, position) else {
            return position == 0;
        };
        let alone = match term.as_slice() {
            [name, rest @ ..] => {
                let rest = match rest {
                    [collate, _, rest @ ..] if word(collate, "collate") => rest,
                    rest => rest,
                };
                let ordered = matches!(rest, [s] if word(s, "asc") || word(s, "desc"));
                (rest.is_empty() || ordered)
                    .then(|| column_name(name))
                    .flatten()
            }
            [] => None,
        };
        let name = alone.or_else(|| unary_call(&term).map(|(name, ..)| name));
        if !name.is_some_and(column) {
            return true;
        }
    }
    false
}

/// The rows of `c` with a value kept as this replica's own, or with a mark, that are not in its
/// table, by key. The marks are those put `aside` under the collection's name after a `$`, or those
/// under its name. One statement.
pub(crate) fn absent(db: &Db, c: &Collection, aside: bool) -> Result<BTreeSet<String>> {
    let of = "SELECT key FROM main.fongo_pins WHERE collection = ?1
              UNION SELECT key FROM main.fongo_dirty WHERE collection = ?2";
    let marks = format!("{}{}", if aside { "$" } else { "" }, c.name);
    not_there(db, c, of, &marks)
}

/// The rows of `c` that the kernel knows, as standing for an entity or as made by a trigger, and
/// that are neither in its table nor marked, by key. One statement, which looks for each row.
pub(crate) fn vanished(db: &Db, c: &Collection) -> Result<BTreeSet<String>> {
    let of = "SELECT key FROM (SELECT key FROM main.fongo_ids WHERE collection = ?1
                               UNION ALL
                               SELECT key FROM main.fongo_found
                                WHERE collection = ?1 AND batch = -2) AS known
               WHERE NOT EXISTS (SELECT 1 FROM main.fongo_dirty AS d
                                  WHERE d.collection = ?2 AND d.key = known.key)";
    not_there(db, c, of, &c.name)
}

/// The keys that the query `of` gives, of `c` and the marks named `marks`, whose rows are not in
/// the table of `c`.
fn not_there(db: &Db, c: &Collection, of: &str, marks: &str) -> Result<BTreeSet<String>> {
    let at = |(i, column): (usize, &&str)| {
        let part = format!("json_extract(k.key, '$[{i}]')");
        format!(
            "t.{} = CASE WHEN json_valid(k.key) THEN {part} END",
            quoted(column)
        )
    };
    let at: Vec<String> = c.key_columns().iter().enumerate().map(at).collect();
    let mut absent = BTreeSet::new();
    for r in db.query(
        &format!(
            "SELECT CAST(k.key AS BLOB) FROM ({of}) AS k
              WHERE NOT EXISTS (SELECT 1 FROM {} AS t WHERE {} AND {} = k.key)",
            main_table(&c.table),
            at.join(" AND "),
            key_json(c, "t.")
        ),
        &[Value::Text(c.name.clone()), Value::Text(marks.into())],
    )? {
        // A key that is not one of `c` names no row, and SQLite may read a real in one otherwise
        // than it was written.
        if let Ok(key) = std::str::from_utf8(as_blob(&r[0])?)
            && !(is_key(c, key) && read_row(db, c, key)?.is_some())
        {
            absent.insert(key.to_string());
        }
    }
    Ok(absent)
}

/// Collect possible dependencies from each column definition. Include
/// every name inside parentheses, even in constraints or function calls.
/// An extra match only widens capture. If a name is ambiguous, keep the
/// fallback for all inputs instead of dropping a possible dependency.
fn column_dependencies(mut sql: &str) -> Option<BTreeMap<String, BTreeSet<String>>> {
    while sql_token(&mut sql)? != "(" {}
    let mut columns = BTreeMap::new();
    let mut depth = 0;
    let mut column: Option<&mut BTreeSet<String>> = None;
    while let Some(token) = sql_token(&mut sql) {
        match token {
            ")" if depth == 0 => return Some(columns),
            "," if depth == 0 => column = None,
            "(" => depth += 1,
            ")" => depth -= 1,
            _ => {
                let name = if token.starts_with(['"', '`', '[', '\'']) {
                    // sql_token splits escaped quotes into adjacent spans.
                    if sql.starts_with(['"', '`', '\'']) {
                        return None;
                    }
                    &token[1..token.len() - 1]
                } else {
                    token
                };
                if let Some(inputs) = &mut column {
                    if depth > 0 {
                        inputs.insert(name.to_ascii_lowercase());
                    }
                } else {
                    column = Some(columns.entry(name.to_ascii_lowercase()).or_default());
                }
            }
        }
    }
    None
}

/// Follow generated columns through other generated columns, including
/// forward references. Constraints can introduce cycles in this graph.
fn generated_inputs(
    columns: &BTreeMap<String, BTreeSet<String>>,
    generated: &[&str],
) -> Option<BTreeSet<String>> {
    let mut pending = Vec::new();
    for name in generated {
        pending.extend(columns.get(&name.to_ascii_lowercase())?);
    }
    let mut inputs = BTreeSet::new();
    while let Some(name) = pending.pop() {
        if inputs.insert(name.clone())
            && let Some(more) = columns.get(name)
        {
            pending.extend(more);
        }
    }
    Some(inputs)
}

/// Look up other keys a write can displace, using each unique column
/// index's own collations and predicate. NULL never conflicts.
fn conflicts(
    db: &Db,
    c: &Collection,
    info: &[ColumnInfo],
    indexes: &[Vec<Value>],
    rowid: Option<&str>,
    table_sql: &str,
    unsupported: &mut BTreeSet<String>,
) -> Result<String> {
    // Indexes can name columns and collations outside the registry.
    let quote = |s: &str| quoted(&s.replace('"', "\"\""));
    let keys = c.key_columns();
    let mut probes = Vec::new();
    let mut lookups = Vec::new();
    let select = |source: &str, predicate: &str| {
        format!(
            "SELECT {} AS displaced FROM {source} AS candidate WHERE {predicate}",
            key_json(c, "candidate.")
        )
    };
    let table = quoted(&c.table);
    let mut dependencies = None;
    if let Some(alias) = rowid
        && !keys.contains(&alias)
    {
        probes.push(format!("candidate.{0} = NEW.{0}", quote(alias)));
    }
    'indexes: for index in indexes {
        let parts = db.query(
            "SELECT name, coll, seqno FROM main.pragma_index_xinfo(?1, 'main') WHERE key",
            &index[..1],
        )?;
        if parts.is_empty() {
            continue;
        }
        let partial = as_int(&index[2])? != 0;
        let definition = if partial || parts.iter().any(|p| p[0] == Value::Null) {
            let rows = db.query(
                "SELECT sql FROM main.sqlite_master WHERE type = 'index' AND name = ?1",
                &index[..1],
            )?;
            let row = rows
                .first()
                .ok_or_else(|| Error::Corrupt("missing index definition".into()))?;
            as_text(&row[0])?.to_string()
        } else {
            String::new()
        };
        let mut binary = BTreeSet::new();
        let mut terms = Vec::new();
        let mut missing = Vec::new();
        let mut possible = Vec::new();
        let mut generated = Vec::new();
        let mut needs_id = false;
        for part in &parts {
            let coll = as_text(&part[1])?;
            let (name, calls, close) = if part[0] == Value::Null {
                let Some(expression) = index_term(&definition, as_int(&part[2])?)
                    .and_then(|tokens| unary_term(&tokens, info))
                else {
                    unsupported.insert(as_text(&index[0])?.to_owned());
                    continue 'indexes;
                };
                expression
            } else {
                let name = as_text(&part[0])?;
                if coll.eq_ignore_ascii_case("BINARY") {
                    binary.insert(name);
                }
                (name, String::new(), String::new())
            };
            let term = format!(
                "{calls}candidate.{0}{close} COLLATE {1} = {calls}NEW.{0}{close}",
                quote(name),
                quote(coll)
            );
            match writable_column(info, name) {
                Some(_) if !calls.is_empty() && rowid == Some(name) => needs_id = true,
                Some(col) if col.required_default => {
                    let null = format!("NEW.{} IS NULL", quote(name));
                    possible.push(format!("({null} OR {term})"));
                    missing.push(null);
                }
                Some(_) => possible.push(term.clone()),
                // Even a non-NULL generated value can change after default substitution.
                None => generated.push(name),
            }
            terms.push(term);
        }
        if keys.iter().all(|k| binary.contains(k)) {
            continue;
        }
        let terms = terms.join(" AND ");
        let source = if partial {
            let predicate = index_predicate(&definition)
                .ok_or_else(|| Error::Corrupt("missing partial index predicate".into()))?;
            // Keep the table's own name in scope for qualified columns.
            // Check the existing row only. An incoming row outside the index
            // can mark a candidate, but collection sees it is still there.
            let subset = format!("(SELECT * FROM {table} WHERE {predicate})");
            lookups.push(select(&subset, &terms));
            subset
        } else {
            probes.push(terms);
            table.clone()
        };
        // BEFORE sees an explicit NULL before REPLACE evaluates a required
        // column's default. The default can be volatile. Look at all rows
        // matching the other terms, without executing it ourselves. Keep the
        // fallback separate so ordinary writes still use the unique indexes.
        if !generated.is_empty() {
            let inputs = dependencies
                .get_or_insert_with(|| column_dependencies(table_sql))
                .as_ref()
                .and_then(|columns| generated_inputs(columns, &generated));
            for col in info.iter().filter(|col| !col.generated) {
                if inputs
                    .as_ref()
                    .is_some_and(|names| !names.contains(&col.name.to_ascii_lowercase()))
                {
                    continue;
                }
                if col.required_default {
                    missing.push(format!("NEW.{} IS NULL", quote(&col.name)));
                }
                needs_id |= rowid == Some(col.name.as_str());
            }
        }
        if needs_id && let Some(id) = rowid {
            // SQLite presents an unallocated rowid as -1 in BEFORE INSERT.
            // An explicit -1 merely widens the lookup. Do not predict the
            // next id from max(id), especially with AUTOINCREMENT.
            missing.push(format!("NEW.{} IS -1", quote(id)));
        }
        if !missing.is_empty() {
            possible.insert(0, format!("({})", missing.join(" OR ")));
            let fallback = possible.join(" AND ");
            lookups.push(select(&source, &fallback));
        }
    }
    if !probes.is_empty() {
        lookups.insert(0, select(&table, &probes.join(" OR ")));
    }
    Ok(lookups.join(" UNION ALL "))
}

/// Installation and diagnostics use the same index and trigger decisions.
#[derive(Default)]
pub(crate) struct CapturePlan {
    probes: BTreeMap<String, String>,
    pub(crate) unsupported: BTreeSet<String>,
}

impl CapturePlan {
    pub(crate) fn triggers(&self, registry: &Registry, c: &Collection) -> Vec<String> {
        triggers(registry, c, self.probes.get(&c.name).map(String::as_str))
    }
}

/// Returns the conflict lookup for each collection that needs one.
/// Refuses a registry the tables cannot carry, before anything is laid down. Every table is one
/// of the main database that no temporary table hides, and no two collections share one. A
/// minted key is the table's `INTEGER PRIMARY KEY`. A natural key is held unique by the rowid,
/// which is then one of its columns, or by a unique index over some of them, and none of its
/// columns is declared `BLOB`, which the recorded key does not carry. Key and identity columns
/// compare as `BINARY`, as the model compares them. A stamp is a column declared with integer
/// affinity. A local dependent names a column that exists, and a local default given as SQL
/// prepares. The database stores text as UTF-8. The connection binds to a statement as many
/// variables as the kernel's own statements and a write of a row of each collection bind.
///
/// `definitions` are the tables of the main database as [`crate::store::read`] found them, so that
/// no table's costs a pass over the schema of its own.
pub(crate) fn check(
    db: &Db,
    registry: &Registry,
    definitions: &BTreeMap<String, String>,
) -> Result<CapturePlan> {
    let bad = |message: String| Err(Error::Registry(message));
    let allowed = db.variable_limit();
    if allowed < KERNEL_VARIABLES {
        return bad(format!(
            "the kernel's own statements bind up to {KERNEL_VARIABLES} variables, and this \
             connection binds at most {allowed} to a statement (SQLITE_LIMIT_VARIABLE_NUMBER)"
        ));
    }
    // The kernel reads the keys it records as the bytes of their text, which are UTF-8 only there.
    let encoding = db.query("PRAGMA encoding", &[])?;
    let encoding = encoding.first().map(|r| as_text(&r[0])).transpose()?;
    if encoding != Some("UTF-8") {
        return bad(format!(
            "the database stores text as {}; the kernel needs one whose encoding is UTF-8, which \
             is set before its first table is made",
            encoding.unwrap_or("an unknown encoding")
        ));
    }
    let mut tables = BTreeSet::new();
    let mut plan = CapturePlan::default();
    for c in registry.collections() {
        let table = &c.table;
        let Some(table_sql) = definitions.get(&table.to_ascii_lowercase()) else {
            return bad(format!(
                "table `{table}` does not exist in the main database"
            ));
        };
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
        let declared = |column: &str| writable_column(&info, column);
        let primary: Vec<&ColumnInfo> = info.iter().filter(|i| i.primary).collect();
        let indexed = db.query(
            r#"SELECT name, origin, partial FROM main.pragma_index_list(?1, 'main') WHERE "unique""#,
            &[Value::Text(table.clone())],
        )?;
        let rowid = match primary[..] {
            [only]
                if only.declared.eq_ignore_ascii_case("INTEGER")
                    && !indexed
                        .iter()
                        .any(|i| matches!(&i[1], Value::Text(origin) if origin == "pk")) =>
            {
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
                    let real = ["REAL", "FLOA", "DOUB"];
                    if real.iter().any(|t| kind.contains(t))
                        && !other.iter().any(|t| kind.contains(t))
                        && !kind.contains("BLOB")
                        && !key_text::alike(db)?
                    {
                        return Err(key_text::refused(&c.name));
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
                    &format!(
                        "SELECT 1 FROM {TABLE_LIST} WHERE schema = 'main' AND name = ?1 AND strict"
                    ),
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
        for f in &c.fields {
            let Some(stamp) = &f.stamp else {
                continue;
            };
            let kind = declared(stamp).map_or(String::new(), |i| i.declared.to_uppercase());
            if !kind.contains("INT") {
                return bad(format!(
                    "stamp column `{table}.{stamp}` of `{}.{}` is declared `{kind}`; a stamp is a column of integer affinity holding milliseconds",
                    c.name, f.name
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
            if !definitions.contains_key(&dependent.to_ascii_lowercase()) {
                return bad(format!(
                    "table `{dependent}`, a local dependent of `{}`, does not exist in the main database",
                    c.name
                ));
            }
            if writable_column(&table_info(db, dependent)?, column).is_none() {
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
        // Only a declared alias can establish the registry key's uniqueness.
        // An unnamed rowid can still displace a row during REPLACE.
        let storage_id = match rowid {
            Some(alias) => Some(alias),
            None => unnamed_rowid(db, table, &info)?,
        };
        let probe = conflicts(
            db,
            c,
            &info,
            &indexed,
            storage_id,
            table_sql,
            &mut plan.unsupported,
        )?;
        if !probe.is_empty() {
            plan.probes.insert(c.name.clone(), probe);
        }
    }
    Ok(plan)
}

/// The most variables a statement of the kernel's own binds, whatever the registry: recording the
/// base of a local edit to a field that reports conflicts binds this many.
pub(crate) const KERNEL_VARIABLES: usize = 11;

/// The most variables a write of one row of `c` binds: an insert binds every field, each local
/// default given as a value and a minted key; an update binds the fields it sets and the key, a
/// natural key's values one each.
pub(crate) fn row_variables(c: &Collection) -> usize {
    let values = c
        .local_defaults
        .iter()
        .filter(|(_, d)| matches!(d, LocalDefault::Value(_)))
        .count();
    c.fields.len()
        + match &c.key {
            Key::Minted { .. } => 1 + values,
            Key::Natural { fields } => values.max(fields.len()),
        }
}

/// Whether a key column of natural collection `c` may hold a real: one not of text affinity, which
/// holds a number as text, in a table that is not strict; or one declared `REAL` or `ANY` in a
/// strict table.
pub(crate) fn may_hold_real(db: &Db, c: &Collection) -> Result<bool> {
    let Key::Natural { fields } = &c.key else {
        return Ok(false);
    };
    let info = table_info(db, &c.table)?;
    let strict = !db
        .query(
            &format!("SELECT 1 FROM {TABLE_LIST} WHERE schema = 'main' AND name = ?1 AND strict"),
            &[Value::Text(c.table.clone())],
        )?
        .is_empty();
    Ok(fields.iter().any(|f| {
        let kind = writable_column(&info, f)
            .map(|i| i.declared.to_uppercase())
            .unwrap_or_default();
        if strict {
            kind == "REAL" || kind == "ANY"
        } else {
            kind.contains("INT") || !["CHAR", "CLOB", "TEXT"].iter().any(|t| kind.contains(t))
        }
    }))
}

struct ColumnInfo {
    name: String,
    declared: String,
    primary: bool,
    required_default: bool,
    generated: bool,
}

// Index expressions can read generated columns. The registry can only
// write ordinary columns, as listed by SQLite’s PRAGMA table_info.
fn writable_column<'a>(info: &'a [ColumnInfo], name: &str) -> Option<&'a ColumnInfo> {
    info.iter().find(|col| !col.generated && col.name == name)
}

/// Whether any field of any row is pinned.
pub(crate) fn any_pinned(db: &Db) -> Result<bool> {
    Ok(!db
        .query("SELECT 1 FROM main.fongo_pins LIMIT 1", &[])?
        .is_empty())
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
        r#"SELECT name, type, pk, "notnull" AND dflt_value IS NOT NULL, hidden
           FROM main.pragma_table_xinfo(?1, 'main') WHERE hidden IN (0, 2, 3)"#,
        &[Value::Text(table.into())],
    )?
    .iter()
    .map(|row| {
        Ok(ColumnInfo {
            name: as_text(&row[0])?.to_string(),
            declared: as_text(&row[1])?.to_string(),
            primary: as_int(&row[2])? > 0,
            required_default: as_int(&row[3])? != 0,
            generated: as_int(&row[4])? != 0,
        })
    })
    .collect()
}

/// Whether a unique index of the table that is not partial covers only columns among `fields`,
/// so that no two rows hold the same values in all of them.
fn held_unique(db: &Db, table: &str, fields: &[String]) -> Result<bool> {
    let indexes = db.query(
        "SELECT name FROM main.pragma_index_list(?1, 'main') WHERE \"unique\" = 1 AND partial = 0",
        &[Value::Text(table.into())],
    )?;
    for index in indexes {
        let columns = db.query(
            "SELECT name FROM main.pragma_index_info(?1, 'main')",
            &[index[0].clone()],
        )?;
        let within = |row: &Vec<Value>| matches!(&row[0], Value::Text(n) if fields.contains(n));
        if !columns.is_empty() && columns.iter().all(within) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// A foreign key between registered tables that no field declares.
pub(crate) struct Cascade {
    /// The collection whose rows hold the key, and the one whose rows it names.
    pub from: usize,
    pub to: usize,
    /// Each column of the key, with the column it names.
    pub columns: Vec<(String, String)>,
}

/// The foreign keys between registered tables that no field declares and through which SQLite,
/// deleting a row of one, would remove a row of another or change a field of it, unseen by the
/// kernel. A row synced by its natural key can be named only by such a key. None where SQLite
/// enforces no foreign keys, as it then does neither.
pub(crate) fn cascades(db: &Db, registry: &Registry) -> Result<Vec<Cascade>> {
    // The registered tables are named, rather than found by a pass over the schema, most of which
    // is the kernel's own.
    let tables = registry.collections().iter();
    let tables: Vec<String> = tables
        .map(|c| format!("({})", sql_text(&c.table)))
        .collect();
    let rows = db.query(
        &format!(
            r#"WITH m(name) AS (VALUES {})
               SELECT m.name, k.id, k."table", k.on_delete, k."from",
                      COALESCE(k."to", (SELECT p.name
                                          FROM main.pragma_table_info(k."table", 'main') AS p
                                         WHERE p.pk = k.seq + 1))
                 FROM m CROSS JOIN main.pragma_foreign_key_list(m.name, 'main') AS k
                WHERE k.on_delete IN ('CASCADE', 'SET NULL', 'SET DEFAULT')
                ORDER BY m.name, k.id, k.seq"#,
            tables.join(", ")
        ),
        &[],
    )?;
    let on = |table: &Value| -> Result<Option<usize>> {
        let table = as_text(table)?;
        let mut all = registry.collections().iter();
        Ok(all.position(|c| c.table.eq_ignore_ascii_case(table)))
    };
    let mut found = Vec::new();
    for key in rows.chunk_by(|a, b| a[..2] == b[..2]) {
        let (Some(from), Some(to)) = (on(&key[0][0])?, on(&key[0][2])?) else {
            continue;
        };
        // A key naming no column of a table without a primary key is one SQLite cannot use.
        if key.iter().any(|r| r[5] == Value::Null) {
            continue;
        }
        let columns = key
            .iter()
            .map(|r| Ok((as_text(&r[4])?.to_string(), as_text(&r[5])?.to_string())))
            .collect::<Result<Vec<_>>>()?;
        let (c, named) = (&registry.collections()[from], &registry.collections()[to]);
        let field = |column: &str| {
            let mut fields = c.fields.iter();
            fields.find(|f| f.name.eq_ignore_ascii_case(column))
        };
        let declared = columns.iter().any(|(column, _)| {
            field(column).is_some_and(
                |f| matches!(&f.kind, Kind::Ref { collection, .. } if *collection == named.name),
            )
        });
        let changes = as_text(&key[0][3])? == "CASCADE"
            || columns.iter().any(|(column, _)| field(column).is_some());
        if changes && !declared {
            found.push(Cascade { from, to, columns });
        }
    }
    if !found.is_empty() && db.query("PRAGMA foreign_keys", &[])? != [[Value::Int(1)]] {
        found.clear();
    }
    Ok(found)
}

/// The collections, each with another, a delete of whose row may have SQLite remove or change one
/// of the other's through tables outside the registry alone, by the foreign keys that lead there.
/// It may name a pair where no row is reached, never leave one out. None where SQLite enforces no
/// foreign keys. Two statements.
pub(crate) fn cascades_beyond(db: &Db, registry: &Registry) -> Result<BTreeSet<(usize, usize)>> {
    let mut found = BTreeSet::new();
    if db.query("PRAGMA foreign_keys", &[])? != [[Value::Int(1)]] {
        return Ok(found);
    }
    let mut keys = Vec::new();
    for r in db.query(
        r#"SELECT DISTINCT lower(m.name), lower(k."table"),
                  k.on_delete IN ('CASCADE', 'SET NULL', 'SET DEFAULT')
             FROM main.sqlite_master AS m
             CROSS JOIN main.pragma_foreign_key_list(m.name, 'main') AS k
            WHERE m.type = 'table' AND instr(lower(m.sql), 'references')
              AND (k.on_update IN ('CASCADE', 'SET NULL', 'SET DEFAULT')
                   OR k.on_delete IN ('CASCADE', 'SET NULL', 'SET DEFAULT'))"#,
        &[],
    )? {
        let table = |i: usize| Ok::<_, Error>(as_text(&r[i])?.to_string());
        keys.push((table(0)?, table(1)?, as_int(&r[2])? == 1));
    }
    let on = |table: &str| {
        let mut all = registry.collections().iter();
        all.position(|c| c.table.eq_ignore_ascii_case(table))
    };
    for (idx, c) in registry.collections().iter().enumerate() {
        let mut reached = BTreeSet::new();
        let mut next: Vec<&str> = keys
            .iter()
            .filter(|(from, to, deletes)| {
                *deletes && to.eq_ignore_ascii_case(&c.table) && on(from).is_none()
            })
            .map(|(from, ..)| from.as_str())
            .collect();
        // Each table is looked at once.
        while let Some(table) = next.pop() {
            if !reached.insert(table) {
                continue;
            }
            for (from, ..) in keys.iter().filter(|(_, to, _)| to == table) {
                match on(from) {
                    Some(other) => {
                        found.insert((idx, other));
                    }
                    None => next.push(from),
                }
            }
        }
    }
    Ok(found)
}

/// A foreign key through whose action a write to a table of `registry` reaches one of `beyond`,
/// tables in lower case that it does not name, directly or through other tables: which of those
/// it reaches, and the column that names what is written. None where SQLite enforces no foreign
/// keys. Two statements.
pub(crate) fn reaches_beyond(
    db: &Db,
    registry: &Registry,
    beyond: &BTreeSet<String>,
) -> Result<Option<(String, String)>> {
    let mut keys = Vec::new();
    for r in db.query(
        r#"SELECT m.name, k."from", k."table"
             FROM main.sqlite_master AS m
             CROSS JOIN main.pragma_foreign_key_list(m.name, 'main') AS k
            WHERE m.type = 'table' AND instr(lower(m.sql), 'references')
              AND (k.on_update IN ('CASCADE', 'SET NULL', 'SET DEFAULT')
                   OR k.on_delete IN ('CASCADE', 'SET NULL', 'SET DEFAULT'))"#,
        &[],
    )? {
        let text = |i: usize| as_text(&r[i]).map(str::to_ascii_lowercase);
        keys.push((text(0)?, as_text(&r[1])?.to_string(), text(2)?));
    }
    if keys.is_empty() || db.query("PRAGMA foreign_keys", &[])? != [[Value::Int(1)]] {
        return Ok(None);
    }
    let mut written: BTreeSet<String> = registry
        .collections()
        .iter()
        .map(|c| c.table.to_ascii_lowercase())
        .collect();
    loop {
        let known = written.len();
        for (from, column, to) in &keys {
            if written.contains(to) {
                if beyond.contains(from) {
                    return Ok(Some((from.clone(), column.clone())));
                }
                written.insert(from.clone());
            }
        }
        if written.len() == known {
            return Ok(None);
        }
    }
}

/// A foreign key with an `ON UPDATE` action that has a synced column of a registered table among
/// its own, so that SQLite writes that column as the value it names is written.
pub(crate) struct Follow {
    pub from: usize,
    /// The table named, and its collection where it is registered.
    pub parent: String,
    pub to: Option<usize>,
    pub columns: Vec<Column>,
    /// Whether a column of the collection's key is among them.
    pub keyed: bool,
}

/// A column of a [`Follow`].
pub(crate) struct Column {
    /// The synced field it is.
    pub field: Option<String>,
    /// The column it names, and the synced field that is.
    pub to: String,
    pub names: Option<String>,
}

/// The foreign keys synced columns follow by. None where SQLite enforces no foreign keys, as it
/// then runs no action. One statement.
pub(crate) fn follows(db: &Db, registry: &Registry) -> Result<Vec<Follow>> {
    let named: BTreeSet<String> = registry
        .collections()
        .iter()
        .map(|c| format!("({})", sql_text(&c.table)))
        .collect();
    let rows = db.query(
        &format!(
            r#"WITH m(name) AS (VALUES {})
               SELECT m.name, k.id, k."table", k."from",
                      COALESCE(k."to", (SELECT p.name
                                          FROM main.pragma_table_info(k."table", 'main') AS p
                                         WHERE p.pk = k.seq + 1))
                 FROM m CROSS JOIN main.pragma_foreign_key_list(m.name, 'main') AS k
                WHERE k.on_update IN ('CASCADE', 'SET NULL', 'SET DEFAULT')
                  AND (SELECT foreign_keys FROM main.pragma_foreign_keys)
                ORDER BY m.name, k.id, k.seq"#,
            Vec::from_iter(named).join(", ")
        ),
        &[],
    )?;
    let field = |c: &Collection, column: &str| {
        let mut fields = c.fields.iter();
        let f = fields.find(|f| f.name.eq_ignore_ascii_case(column));
        f.map(|f| f.name.clone())
    };
    let mut found = Vec::new();
    for key in rows.chunk_by(|a, b| a[..2] == b[..2]) {
        // A key naming no column of a table without a primary key is one SQLite cannot use.
        if key.iter().any(|r| r[4] == Value::Null) {
            continue;
        }
        let (child, parent) = (as_text(&key[0][0])?, as_text(&key[0][2])?);
        let of = |table: &str| {
            let all = registry.collections().iter().enumerate();
            let is = |c: &Collection| c.table.eq_ignore_ascii_case(table);
            all.filter(move |(_, c)| is(c)).collect::<Vec<_>>()
        };
        let to = of(parent).first().copied();
        for (from, c) in of(child) {
            let mut keyed = false;
            let mut columns = Vec::new();
            for r in key {
                let (column, names) = (as_text(&r[3])?, as_text(&r[4])?);
                let mut at = c.key_columns().into_iter();
                keyed |= at.any(|k| k.eq_ignore_ascii_case(column));
                columns.push(Column {
                    field: field(c, column),
                    to: names.to_string(),
                    names: to.and_then(|(_, c)| field(c, names)),
                });
            }
            if keyed || columns.iter().any(|c| c.field.is_some()) {
                found.push(Follow {
                    from,
                    parent: parent.to_string(),
                    to: to.map(|(idx, _)| idx),
                    columns,
                    keyed,
                });
            }
        }
    }
    Ok(found)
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
            &format!(
                "SELECT name, \"notnull\", pk, type FROM main.pragma_table_info({table}, 'main')"
            ),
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

/// The columns of collection `c`'s table declared `NOT NULL`. One statement.
pub(crate) fn never_null(db: &Db, c: &Collection) -> Result<BTreeSet<String>> {
    let rows = db.query(
        "SELECT name FROM main.pragma_table_info(?1, 'main') WHERE \"notnull\"",
        &[Value::Text(c.table.clone())],
    )?;
    let mut names = BTreeSet::new();
    for r in &rows {
        names.insert(as_text(&r[0])?.to_string());
    }
    Ok(names)
}

/// Whether collection `c`'s table has a column the application writes that is not synced. One
/// statement.
pub(crate) fn keeps_unsynced(db: &Db, c: &Collection) -> Result<bool> {
    let columns = db.query(
        "SELECT name FROM main.pragma_table_info(?1, 'main')",
        &[Value::Text(c.table.clone())],
    )?;
    for row in &columns {
        let name = as_text(&row[0])?;
        let mut synced = c.fields.iter().map(|f| f.name.as_str());
        if !synced.any(|f| f.eq_ignore_ascii_case(name))
            && !c.key_columns().iter().any(|k| k.eq_ignore_ascii_case(name))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The columns of table ?1 that a foreign key of any table names with an ON UPDATE action, by
/// which SQLite changes the rows that name a value along with it, each with the table and column
/// that name it. None while foreign keys are off.
const FOLLOWED: &str = r#"WITH followed (name, by_table, by_column) AS (
     SELECT COALESCE(k."to", (SELECT p.name FROM main.pragma_table_info(?1, 'main') AS p
                               WHERE p.pk = k.seq + 1)), m.name, k."from"
       FROM main.sqlite_master AS m
       CROSS JOIN main.pragma_foreign_key_list(m.name, 'main') AS k
      WHERE m.type = 'table' AND k."table" = ?1 COLLATE NOCASE
        AND k.on_update IN ('CASCADE', 'SET NULL', 'SET DEFAULT')
        AND (SELECT foreign_keys FROM main.pragma_foreign_keys)),
 computed (name) AS (SELECT name FROM main.pragma_table_xinfo(?1, 'main') WHERE hidden > 1)"#;

/// The fields of collection `c` whose values rows of some table follow by an ON UPDATE action, all
/// of them where a computed column is followed, as SQLite does not say which it is computed from,
/// each with whether what follows it is a synced column of `registry`'s, whose rows the kernel
/// brings to values of their own. One statement.
pub(crate) fn followed(
    db: &Db,
    registry: &Registry,
    c: &Collection,
) -> Result<BTreeMap<String, bool>> {
    let names = db.query(
        &format!(
            "{FOLLOWED} SELECT DISTINCT name, by_table, by_column,
                                EXISTS (SELECT 1 FROM computed AS c
                                         WHERE c.name = followed.name COLLATE NOCASE)
                           FROM followed WHERE name IS NOT NULL"
        ),
        &[Value::Text(c.table.clone())],
    )?;
    let mut fields = BTreeMap::new();
    for row in &names {
        let (name, table, column) = (as_text(&row[0])?, as_text(&row[1])?, as_text(&row[2])?);
        let synced = registry.collections().iter().any(|c| {
            c.table.eq_ignore_ascii_case(table)
                && (c.fields.iter().any(|f| f.name.eq_ignore_ascii_case(column))
                    || c.key_columns()
                        .iter()
                        .any(|k| k.eq_ignore_ascii_case(column)))
        });
        for f in &c.fields {
            if f.name.eq_ignore_ascii_case(name) || row[3] == Value::Int(1) {
                *fields.entry(f.name.clone()).or_insert(false) |= synced;
            }
        }
    }
    Ok(fields)
}

/// `columns`, with the sets of fields that collection `c`'s table holds unique besides its
/// identities and natural key, and the fields of those that take a stand-in: plain ones outside
/// the key. A partial index counts as if it held every row; an index on a
/// column that is not synced, or on an expression, is left out, as the plan knows no values for
/// it.
///
/// A column that a foreign key of any table names with an ON UPDATE action counts as refusing
/// NULL, and takes no stand-in: SQLite would carry what the column holds for a while into the
/// rows that name it, and a NULL there names nothing that would bring them back. Rows that move
/// such values are still written in turn, and wait where only that would let them be written. So
/// does every column of a table that has a computed one so named. One statement.
pub(crate) fn uniques(db: &Db, c: &Collection, mut columns: Columns) -> Result<Columns> {
    let parts = db.query(
        &format!(
            r#"{FOLLOWED}
           SELECT i.name, l.name,
                  EXISTS (SELECT 1 FROM followed AS f
                           WHERE f.name = i.name COLLATE NOCASE
                              OR f.name COLLATE NOCASE IN (SELECT name FROM computed))
             FROM main.pragma_index_list(?1, 'main') AS l
             CROSS JOIN main.pragma_index_info(l.name, 'main') AS i
            WHERE l."unique" ORDER BY l.seq, i.seqno"#
        ),
        &[Value::Text(c.table.clone())],
    )?;
    let key: &[String] = match &c.key {
        Key::Natural { fields } => fields,
        Key::Minted { .. } => &[],
    };
    let known = |set: &[&Field]| {
        let same = |k: &[String]| k.len() == set.len() && set.iter().all(|f| k.contains(&f.name));
        same(key) || c.identity.iter().any(|k| same(k))
    };
    for index in parts.chunk_by(|a, b| a[1] == b[1]) {
        let field = |part: &Vec<Value>| match &part[0] {
            Value::Text(name) => c.fields.iter().find(|f| f.name == *name),
            _ => None,
        };
        let Some(set) = index.iter().map(field).collect::<Option<Vec<_>>>() else {
            continue;
        };
        if known(&set) {
            continue;
        }
        for (f, part) in set.iter().zip(index) {
            if part[2] == Value::Int(1) {
                columns = columns.not_null(&c.name, &f.name);
            } else if matches!(f.kind, Kind::Plain) && !key.contains(&f.name) {
                columns = columns.stand_in(&c.name, &f.name);
            }
        }
        columns = columns.unique(&c.name, set.iter().map(|f| f.name.clone()).collect());
    }
    Ok(columns)
}

/// Whether SQLite keeps an index for the table's primary key. Of rowid tables, only one whose key
/// is the rowid itself has none; that covers `INTEGER PRIMARY KEY DESC` (an index, not an alias)
/// and WITHOUT ROWID tables (always an index).
fn has_primary_key_index(db: &Db, table: &str) -> Result<bool> {
    let rows = db.query(
        &format!(
            "SELECT count(*) FROM main.pragma_index_list({table}, 'main') WHERE origin = 'pk'"
        ),
        &[],
    )?;
    Ok(rows.first().map(|r| as_int(&r[0])).transpose()? != Some(0))
}

/// A string literal for SQL; names are plain identifiers, as the registry requires.
fn sql_text(name: &str) -> String {
    format!("'{name}'")
}

/// Whether a write the kernel makes to a synced table may have the database write a synced row
/// besides: a trigger of the application's may, or a foreign key's action that the kernel does not
/// see to itself. It may say so of a schema where none does, never the reverse. Triggers that write
/// only other tables, as those that keep an FTS5 index do, or only columns that are not synced, do
/// not count, but for an UPDATE of such columns that may replace a row: it removes the one in its
/// way, synced columns and all. `replacing` are the tables whose own constraints replace, in lower
/// case. It also has `db` know which collections may lose a row untold ([`Db::untold`]), and
/// whether anything may be replaced. Two statements, a third where there is an index that
/// [`unseen_index`] says it of, and one for each UPDATE that only replacing would have count, up to
/// the first that does.
pub(crate) fn others_write(
    db: &Db,
    registry: &Registry,
    replacing: &BTreeSet<String>,
) -> Result<bool> {
    let synced = |table: &str| {
        let mut all = registry.collections().iter();
        all.find(|c| c.table.eq_ignore_ascii_case(table))
    };
    let mut keys = Vec::new();
    let mut untold = BTreeSet::new();
    for r in db.query(
        r#"SELECT m.name, k."table",
                  COALESCE(k."to", (SELECT p.name FROM main.pragma_table_info(k."table", 'main') AS p
                                     WHERE p.pk = k.seq + 1), ''),
                  k.on_update IN ('CASCADE', 'SET NULL', 'SET DEFAULT'),
                  k.on_delete IN ('CASCADE', 'SET NULL', 'SET DEFAULT'),
                  EXISTS (SELECT 1 FROM main.pragma_table_xinfo(k."table", 'main') AS x
                           WHERE x.name = k."to" COLLATE NOCASE AND x.hidden > 1)
             FROM main.sqlite_master AS m
             CROSS JOIN main.pragma_foreign_key_list(m.name, 'main') AS k
            WHERE m.type = 'table' AND instr(lower(m.sql), 'references')
           UNION ALL
           SELECT i.tbl_name, i.sql, t.sql, NULL, NULL, NULL
             FROM main.sqlite_master AS i
             JOIN main.sqlite_master AS t ON t.type = 'table' AND t.name = i.tbl_name COLLATE NOCASE
            WHERE i.type = 'index' AND i.sql LIKE 'CREATE UNIQUE INDEX %'"#,
        &[],
    )? {
        if r[3] == Value::Null {
            let table = as_text(&r[0])?;
            let of = |c: &Collection| c.table.eq_ignore_ascii_case(table);
            if let Some(idx) = registry.collections().iter().position(of)
                && unseen_index(as_text(&r[1])?, as_text(&r[2])?)
            {
                untold.insert(idx);
            }
            continue;
        }
        let text = |i: usize| as_text(&r[i]).map(str::to_ascii_lowercase);
        let (updates, deletes) = (as_int(&r[3])? == 1, as_int(&r[4])? == 1);
        if updates || deletes {
            // What is computed from synced columns moves with them.
            let computed = as_int(&r[5])? == 1;
            keys.push((text(0)?, text(1)?, text(2)?, updates, deletes, computed));
        }
    }
    if !untold.is_empty() {
        let set = db.query("PRAGMA recursive_triggers", &[])?;
        if set.first().is_some_and(|r| r[0] == Value::Int(1)) {
            untold.clear();
        }
    }
    db.untold.replace(untold.into_iter().collect());
    db.replaces.set(true);
    // The synced tables, and those a write to which may reach one through foreign keys.
    let mut reach: BTreeSet<String> = registry
        .collections()
        .iter()
        .map(|c| c.table.to_ascii_lowercase())
        .collect();
    loop {
        let known = reach.len();
        for (from, to, ..) in &keys {
            if reach.contains(from) {
                reach.insert(to.clone());
            }
        }
        if reach.len() == known {
            break;
        }
    }
    // A synced row that names the one a delete removes keeps it from being made.
    if keys
        .iter()
        .any(|(from, to, column, updates, deletes, computed)| {
            reach.contains(from)
                && synced(to).is_some_and(|c| {
                    *updates && (*computed || is_synced(c, column))
                        || *deletes && synced(from).is_none()
                })
        })
    {
        return Ok(true);
    }
    let written = |table: &str, set: Option<&[String]>| {
        reach.contains(table)
            && match (synced(table), set) {
                (Some(c), Some(set)) => set.iter().any(|column| {
                    is_synced(c, column)
                        || keys.iter().any(|(from, to, named, updates, _, computed)| {
                            *updates
                                && to == table
                                && (*computed || named == column)
                                && reach.contains(from)
                        })
                }),
                _ => true,
            }
    };
    let triggers = db.query(
        "SELECT sql FROM main.sqlite_master
          WHERE type = 'trigger' AND instr(sql, 'fongo_dirty') = 0
         UNION ALL SELECT sql FROM temp.sqlite_master WHERE type = 'trigger'",
        &[],
    )?;
    let mut replaces = false;
    for r in &triggers {
        replaces |= orders_replace(as_text(&r[0])?);
    }
    db.replaces.set(replaces || !replacing.is_empty());
    if !db.replaces.get() {
        // Nothing takes a row's place, so none goes untold.
        db.untold.take();
    }
    for r in &triggers {
        if trigger_writes(as_text(&r[0])?, written) {
            return Ok(true);
        }
    }
    if !db.replaces.get() {
        return Ok(false);
    }
    // A statement that replaces has those of the triggers it fires replace too, whatever they say,
    // so one in any trigger counts for all.
    let mut unsynced = BTreeSet::new();
    for r in &triggers {
        trigger_writes(as_text(&r[0])?, |table, set| {
            if let Some(set) = set
                && synced(table).is_some()
                && (replaces || replacing.contains(table))
            {
                unsynced.insert((table.to_string(), set.to_vec()));
            }
            false
        });
    }
    for (table, set) in &unsynced {
        if uniquely_read(db, table, set)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether setting the columns `set` of a table may bring a row in the way of another: whether a
/// unique index reads one of them, each in lower case. What an index on an expression, one on a
/// computed column or a partial one reads is not asked, so any such index counts. One statement.
fn uniquely_read(db: &Db, table: &str, set: &[String]) -> Result<bool> {
    let parts = db.query(
        r#"SELECT CASE WHEN NOT l.partial AND x.hidden = 0 THEN lower(i.name) END
             FROM main.pragma_index_list(?1, 'main') AS l
             CROSS JOIN main.pragma_index_info(l.name, 'main') AS i
             LEFT JOIN main.pragma_table_xinfo(?1, 'main') AS x ON x.name = i.name
            WHERE l."unique""#,
        &[Value::Text(table.to_string())],
    )?;
    Ok(parts.iter().any(|part| match &part[0] {
        Value::Text(name) => set.contains(name),
        _ => true,
    }))
}

/// Whether a statement in the text of a trigger says that it replaces the rows in its way.
fn orders_replace(mut sql: &str) -> bool {
    let mut last = "";
    while let Some(token) = sql_token(&mut sql) {
        let is = |was: &str, now: &str| {
            last.eq_ignore_ascii_case(was) && token.eq_ignore_ascii_case(now)
        };
        if is("OR", "REPLACE") || is("REPLACE", "INTO") {
            return true;
        }
        last = token;
    }
    false
}

/// Whether a write to `column`, in lower case, may change what the kernel reads of a row.
fn is_synced(c: &Collection, column: &str) -> bool {
    ["rowid", "oid", "_rowid_"].contains(&column)
        || c.key_columns()
            .iter()
            .any(|k| k.eq_ignore_ascii_case(column))
        || c.fields.iter().any(|f| f.name.eq_ignore_ascii_case(column))
}

/// Whether `written` holds for the target of any statement in the text of a trigger: a table's
/// name in lower case and, for an update, the columns it sets.
fn trigger_writes(mut sql: &str, mut written: impl FnMut(&str, Option<&[String]>) -> bool) -> bool {
    let mut tokens = Vec::new();
    while let Some(token) = sql_token(&mut sql) {
        tokens.push(token);
    }
    let is = |i: usize, word: &str| tokens.get(i).is_some_and(|t| t.eq_ignore_ascii_case(word));
    for i in 0..tokens.len() {
        let updates = is(i, "UPDATE");
        let mut at = i + 1;
        if updates && is(at, "OR") {
            at += 2;
        } else if is(i, "DELETE") && is(at, "FROM") {
            at += 1;
        } else if !updates && !is(i, "INTO") {
            continue;
        }
        if is(at + 1, ".") {
            at += 2;
        }
        let Some(table) = tokens.get(at).map(|t| plain_name(t)) else {
            continue;
        };
        let set = updates.then(|| {
            let mut set = Vec::new();
            // Each name that begins the statement's assignments, or is in the list that does.
            let (mut depth, mut naming, mut listing) = (0, false, false);
            for (j, token) in tokens.iter().enumerate().skip(at + 1) {
                match *token {
                    ";" => break,
                    "(" => {
                        depth += 1;
                        listing = naming && depth == 1;
                    }
                    ")" => {
                        depth -= 1;
                        listing = false;
                        naming = false;
                    }
                    "," if depth == 0 => naming = true,
                    _ if depth == 0 && is(j, "WHERE") => break,
                    _ if depth == 0 && !naming && set.is_empty() && is(j, "SET") => naming = true,
                    "," => {}
                    name if listing || naming && depth == 0 => {
                        set.push(plain_name(name));
                        naming = listing;
                    }
                    _ => {}
                }
            }
            set
        });
        if written(&table, set.as_deref()) {
            return true;
        }
    }
    false
}

/// The name a token spells, without its quotes, in lower case.
fn plain_name(token: &str) -> String {
    unquoted(token).to_ascii_lowercase()
}

/// The name a token spells, without its quotes.
fn unquoted(token: &str) -> String {
    let inner = |close: char| {
        let inner = token[1..].strip_suffix(close).unwrap_or(&token[1..]);
        inner.replace(&format!("{close}{close}"), &close.to_string())
    };
    match token.as_bytes().first() {
        Some(b'[') => inner(']'),
        Some(&quote @ (b'"' | b'`' | b'\'')) => inner(char::from(quote)),
        _ => token.to_string(),
    }
}

/// Read one SQL token, skipping comments and whitespace and leaving quoted
/// names and literals intact. Only keywords outside quotes matter here.
fn sql_token<'a>(rest: &mut &'a str) -> Option<&'a str> {
    loop {
        let sql = *rest;
        let bytes = sql.as_bytes();
        let first = *bytes.first()?;
        if first.is_ascii_whitespace() {
            *rest = &sql[1..];
        } else if let Some(after) = sql.strip_prefix('\u{feff}') {
            *rest = after;
        } else if let Some(comment) = sql.strip_prefix("--") {
            *rest = comment.split_once('\n')?.1;
        } else if let Some(comment) = sql.strip_prefix("/*") {
            *rest = comment.split_once("*/")?.1;
        } else {
            let identifier = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$' | 128..);
            let len = match first {
                b'\'' | b'"' | b'`' | b'[' => {
                    // A doubled quote ends one span and starts the next.
                    let close = if first == b'[' { b']' } else { first };
                    bytes[1..].iter().position(|&b| b == close)? + 2
                }
                b if identifier(b) => bytes.iter().take_while(|&&b| identifier(b)).count(),
                _ => 1,
            };
            let (token, after) = sql.split_at(len);
            *rest = after;
            return Some(token);
        }
    }
}

/// SQLite exposes a constraint's conflict policy in the CREATE TABLE text.
pub(crate) fn replaces_on_conflict(mut sql: &str) -> bool {
    let mut words = 0;
    while let Some(token) = sql_token(&mut sql) {
        words = match words {
            2 if token.eq_ignore_ascii_case("REPLACE") => return true,
            1 if token.eq_ignore_ascii_case("CONFLICT") => 2,
            _ if token.eq_ignore_ascii_case("ON") => 1,
            _ => 0,
        };
    }
    false
}

/// Keep the predicate verbatim so SQLite can use the partial index. Leave
/// trailing comments out so they cannot consume the surrounding trigger SQL.
fn index_predicate(mut sql: &str) -> Option<&str> {
    while let Some(token) = sql_token(&mut sql) {
        if token.eq_ignore_ascii_case("WHERE") {
            let predicate = sql;
            let mut end = None;
            while sql_token(&mut sql).is_some() {
                end = Some(predicate.len() - sql.len());
            }
            return Some(predicate[..end?].trim_ascii());
        }
    }
    None
}

#[test]
fn only_the_index_predicate_is_copied_into_the_lookup() {
    for sql in [
        "CREATE UNIQUE INDEX idx$where ON t (x) WHERE y = 'where' -- comment",
        "CREATE UNIQUE INDEX [where] ON t (x) /* WHERE */ WHERE y = 'where' /* end */",
        "CREATE UNIQUE INDEX \"where\" ON t (x) -- WHERE\n wHeRe y = 'where'",
    ] {
        assert_eq!(index_predicate(sql), Some("y = 'where'"));
    }
    assert_eq!(
        index_predicate("CREATE UNIQUE INDEX i ON t ([where])"),
        None
    );
}

#[test]
fn only_unquoted_conflict_clauses_select_replace() {
    for sql in [
        "UNIQUE ON CONFLICT REPLACE",
        "UNIQUE oN/**/coNflict -- choose\n REPLACE",
        "UNIQUE ON \u{feff}CONFLICT /* comment */ REPLACE",
    ] {
        assert!(replaces_on_conflict(sql), "{sql}");
    }
    for sql in [
        "UNIQUE ON CONFLICT IGNORE /* ON CONFLICT REPLACE */",
        "DEFAULT 'it''s ON CONFLICT REPLACE'",
        "DEFAULT (replace('on conflict', 'a', 'b'))",
        "CONSTRAINT [on conflict replace] UNIQUE",
        "CONSTRAINT `on conflict replace` UNIQUE",
        "CONSTRAINT \"on conflict replace\" UNIQUE",
        "-- ON CONFLICT REPLACE\n UNIQUE ON CONFLICT ROLLBACK",
    ] {
        assert!(!replaces_on_conflict(sql), "{sql}");
    }
}

#[test]
fn a_trigger_is_known_by_the_tables_and_columns_it_writes() {
    let writes = |body: &str| {
        let sql = format!("CREATE TRIGGER t AFTER UPDATE OF status ON books BEGIN {body}; END");
        trigger_writes(&sql, |table, set| {
            table == "books" && set.is_none_or(|set| set.iter().any(|c| c == "status"))
        })
    };
    for body in [
        "UPDATE books SET status = 1",
        "SELECT 1; update or ignore [Books] SET a = 1, \"STATUS\" = 2 WHERE id = 1",
        "UPDATE books SET a = CASE WHEN x IS DISTINCT FROM y THEN 1 END, status = 2",
        "UPDATE books SET a = max(1, 2), status = 2",
        "UPDATE books SET (a, status) = (SELECT 1, 2)",
        "UPDATE books SET (status, a) = (1, 2)",
        "INSERT INTO books VALUES (1)",
        "INSERT OR REPLACE INTO main.books VALUES (1)",
        "REPLACE INTO 'books' VALUES (1)",
        "DELETE /* all */ FROM `books`",
    ] {
        assert!(writes(body), "{body}");
    }
    for body in [
        "UPDATE books SET stamped = 1 WHERE status = 2",
        "UPDATE books SET stamped = (SELECT max(status, 1) FROM books), b = f(1, status)",
        "UPDATE books SET (a, b) = (SELECT status, 1 FROM books)",
        "UPDATE notes SET status = 1",
        "INSERT INTO titles (rowid, title) SELECT id, title FROM books",
        "INSERT INTO log VALUES ('DELETE FROM books')",
        "DELETE FROM log WHERE id IN (SELECT id FROM books) -- UPDATE books SET status = 1",
    ] {
        assert!(!writes(body), "{body}");
    }
}

#[cfg(test)]
mod tests {
    use super::{orders_replace, unseen_index};

    #[test]
    fn a_trigger_orders_a_replace_by_or_replace_or_replace_into() {
        for body in [
            "UPDATE OR REPLACE t SET a = 1",
            "update or -- why\n replace t SET a = 1",
            "INSERT OR/**/REPLACE INTO t VALUES (1)",
            "SELECT 1; REPLACE INTO t VALUES (1)",
        ] {
            assert!(orders_replace(body), "{body}");
        }
        for body in [
            "UPDATE t SET a = replace(a, 'x', 'y')",
            "UPDATE OR IGNORE t SET a = 'OR REPLACE' -- OR REPLACE",
            "INSERT INTO \"replace\" VALUES ('REPLACE INTO')",
            "SELECT 1 WHERE a OR \"replace\"",
        ] {
            assert!(!orders_replace(body), "{body}");
        }
    }

    #[test]
    fn a_unique_index_is_unseen_where_a_term_is_neither_a_column_nor_a_call_capture_reads() {
        let table = r#"CREATE TABLE t (code TEXT, "odd name" TEXT, kind TEXT, n INTEGER)"#;
        for (terms, unseen) in [
            ("code", false),
            ("code, kind", false),
            (r#""code" COLLATE NOCASE DESC, [odd name], `n` ASC"#, false),
            ("code) WHERE (n > 1 AND code || kind <> ''", false),
            ("lower(trim(code)), kind", false),
            ("code -- why || not\n, kind /* a || b */", false),
            ("code || '/' || kind", true),
            ("kind, code || n", true),
            ("substr(code, 1, 2)", true),
            ("lower(code) || kind", true),
            ("lower(code || kind)", true),
            ("lower('code')", true),
            ("code ISNULL", true),
            ("NOT n", true),
            ("(code)", true),
            ("code, 1", true),
            ("code, 'kind'", true),
            ("code, TRUE", true),
            ("-n", true),
        ] {
            let index = format!(r#"CREATE UNIQUE INDEX "x (y" ON t ({terms})"#);
            assert_eq!(unseen_index(&index, table), unseen, "{terms}");
        }
    }
}
