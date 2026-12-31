//! Keys holding a real that another SQLite wrote, as a release that writes fifteen digits of a
//! real does: moved once for each collection, under a SQLite that writes reals as the kernel does,
//! after the kernel's tables of an earlier layout are upgraded, to the text the kernel writes for
//! the rows they stand for; and marks, by every install, collect and apply.
//!
//! Such text names a row only by rounding: every real within half a unit of its fifteenth digit
//! is written the same, and a SQLite rounding without a wider float may write one a unit off, so
//! one text may stand for several rows, and reads as a real that is none of them. The rows a text
//! may stand for are those whose reals lie within a unit of its fifteenth digit ([`near`]).

use std::collections::BTreeSet;

use fongo_sync_core::Value;

use crate::FileRef;
use crate::db::{Db, as_gid, as_int, as_text, main_table, quoted};
use crate::error::Result;
use crate::image;
use crate::key_text;
use crate::registry::{Collection, Key, Registry};
use crate::replica::Replica;
use crate::replica::{meta_get, meta_set, meta_under};
use crate::store::WRITTEN;
use crate::tables::{REMOVED, mark, may_hold_real, now, where_key};

/// The `fongo_meta` key holding the number of the last write whose mark [`remark`] has read.
const MARKS_READ: &str = "keys_marks_read";

/// The most key values [`gone_near`] looks up before it reads every record keyed by a real.
const SPANNED: usize = 4096;

/// The prefix of the `fongo_meta` key recording, for the collection named after it, that the
/// kernel's tables were upgraded from an earlier layout and the keys a build of that layout kept
/// are still to be moved ([`remark`]).
const UNMOVED: &str = "keys_unmoved:";

/// Records, with the upgrade of the kernel's tables from an earlier layout, that the keys a build
/// of that layout kept are still to be moved, for each collection the tables hold anything of:
/// whatever call upgrades the tables, under whatever SQLite, and whatever collections its registry
/// holds.
pub(crate) fn upgraded(db: &Db) -> Result<()> {
    // Each table's collections are read from its primary key, one lookup each, not row by row.
    let each = |table: &str| {
        format!(
            "{table}_c(c) AS (SELECT min(collection) FROM main.{table} UNION ALL
                 SELECT (SELECT min(collection) FROM main.{table} WHERE collection > c)
                   FROM {table}_c WHERE c IS NOT NULL)"
        )
    };
    db.exec(
        &format!(
            "WITH RECURSIVE {}, {}, {}
             INSERT INTO main.fongo_meta (key, value)
             SELECT ?1 || c, 1 FROM (
                 SELECT c FROM fongo_ids_c
                 UNION SELECT c FROM fongo_dirty_c
                 UNION SELECT c FROM fongo_found_c
                 UNION SELECT substr(key, 9) FROM main.fongo_meta WHERE key GLOB 'adopted:*')
             WHERE c IS NOT NULL
             ON CONFLICT (key) DO UPDATE SET value = excluded.value",
            each("fongo_ids"),
            each("fongo_dirty"),
            each("fongo_found")
        ),
        &[Value::Text(UNMOVED.into())],
    )?;
    Ok(())
}

/// Under a SQLite that writes reals as the kernel does, at every install and resume and at every
/// step of a collect or an apply, for each collection of `replica`'s registry: once after the kernel's
/// tables were upgraded from an earlier layout ([`upgraded`]), moves the keys a build of that
/// layout kept ([`moved`]); else marks under the kernel's text each row a mark made since the last
/// reading may stand for. Another program, linking a SQLite that writes reals otherwise, may have
/// written the tables meanwhile, and its triggers marked rows under that SQLite's text. A
/// collection the registry leaves out keeps its keys to be moved by the first call whose registry
/// holds it, and its marks to be read by one too.
///
/// Returns the files that fields kept as this replica's own under a record this dropped showed,
/// for [`Replica::saw_dropped_pins`].
pub(crate) fn remark(db: &Db, replica: &Replica) -> Result<Vec<FileRef>> {
    let registry = &replica.registry;
    let mut unpinned = Vec::new();
    if !key_text::alike(db)? {
        return Ok(unpinned);
    }
    let (read, written) = (marks_read(db)?, written(db)?);
    let mut unmoved = BTreeSet::new();
    for (collection, _) in meta_under(db, UNMOVED)? {
        unmoved.insert(collection);
    }
    if written == read
        && !registry
            .collections()
            .iter()
            .any(|c| unmoved.contains(&c.name))
    {
        return Ok(unpinned);
    }
    // A count below the last read was lost and begun again, so any mark may be unread.
    let since = if written < read { i64::MIN } else { read };
    for c in registry.collections() {
        if unmoved.contains(&c.name) {
            moved(db, replica, c, &mut unpinned)?;
            db.exec(
                "DELETE FROM main.fongo_meta WHERE key = ?1",
                &[Value::Text(format!("{UNMOVED}{}", c.name))],
            )?;
        } else if written != read && may_hold_real(db, c)? {
            marks(db, c, since)?;
        }
    }
    // Read again: what is marked here may have been counted.
    let through = match unread(db, registry, since)? {
        Some(seq) => seq - 1,
        None => self::written(db)?,
    };
    meta_set(db, MARKS_READ, Value::Int(through))?;
    Ok(unpinned)
}

/// The least number past `since` of a mark of a collection `registry` leaves out. Asked of the
/// marks only where a registry this database was installed under had such a collection.
fn unread(db: &Db, registry: &Registry, since: i64) -> Result<Option<i64>> {
    if meta_under(db, "adopted:")?
        .iter()
        .all(|(c, _)| registry.index(c).is_some())
    {
        return Ok(None);
    }
    let rows = db.query(
        &format!(
            "SELECT min(seq) FROM main.fongo_dirty WHERE seq > ?1 AND NOT {}",
            registry.among()
        ),
        &[Value::Int(since)],
    )?;
    Ok(rows.first().and_then(|r| match r[0] {
        Value::Int(seq) => Some(seq),
        _ => None,
    }))
}

/// For a natural collection whose key may hold a real ([`may_hold_real`]): moves each record and
/// found row held under other text to the kernel's text for its row; marks under the kernel's
/// text each row a mark holding a real may stand for, since the triggers of a SQLite that writes
/// reals otherwise may have marked it; marks as removed each record keyed by a real whose row is
/// gone unmarked; and marks each adopted row keyed by a real that nothing stands for. A build of
/// an earlier layout may have kept the store under such a SQLite; none keeps it after, as each
/// refuses every call on this layout.
fn moved(db: &Db, replica: &Replica, c: &Collection, unpinned: &mut Vec<FileRef>) -> Result<()> {
    let Key::Natural { fields } = &c.key else {
        return Ok(());
    };
    if !may_hold_real(db, c)? {
        return Ok(());
    }
    records(db, replica, c, fields, unpinned)?;
    found(db, c, fields)?;
    marks(db, c, i64::MIN)?;
    lost(db, c, fields)?;
    if meta_get(db, &format!("adopted:{}", c.name))?.is_some() {
        unrecorded(db, c, fields)?;
    }
    Ok(())
}

/// The number of the last write whose mark was read.
fn marks_read(db: &Db) -> Result<i64> {
    Ok(match meta_get(db, MARKS_READ)? {
        Some(Value::Int(n)) => n,
        _ => i64::MIN,
    })
}

/// The number of the last write counted.
fn written(db: &Db) -> Result<i64> {
    Ok(match meta_get(db, WRITTEN)? {
        Some(Value::Int(n)) => n,
        _ => 0,
    })
}

/// Each record held under other text than the kernel's for the row it stands for moves to that
/// row: of the rows the text may stand for, the row whose key values its gid derives from as a
/// collect derives it ([`Replica::key_gid`]), else the row holding its image's values. A build
/// under fifteen digits may have collected another row of the text into the image, so the gid
/// decides before the image does. A record standing for
/// neither stays, its row gone, to be sent as removed: another row its text may stand for may be
/// one whose own record has not moved yet. Where its text names a row exactly, it first moves to
/// a text naming none ([`vacant`]): removing it at its text would remove that row. A record whose
/// text is marked as a row's removal goes by its gid alone: that build may have recorded one row's
/// gid over another's image, and the removal be its own row's.
fn records(
    db: &Db,
    replica: &Replica,
    c: &Collection,
    fields: &[String],
    unpinned: &mut Vec<FileRef>,
) -> Result<()> {
    let held = db.query(
        &format!(
            "SELECT key, image, gid FROM main.fongo_ids WHERE collection = ?1 AND {}",
            holds_real("fongo_ids")
        ),
        &[Value::Text(c.name.clone())],
    )?;
    for row in held {
        let text = as_text(&row[0])?.to_string();
        let Some(parts) = key_text::read(&text) else {
            continue;
        };
        if !fifteen(&parts) {
            continue;
        }
        let Value::Blob(bytes) = &row[1] else {
            continue;
        };
        let image = image::decode(bytes)?;
        let Some(values) = fields
            .iter()
            .map(|f| image.get(f).cloned())
            .collect::<Option<Vec<Value>>>()
        else {
            continue;
        };
        let Some(own) = key_text::write(&values) else {
            continue;
        };
        let gid = as_gid(&row[2])?;
        if own == text && replica.key_gid(db, c, fields, &values)? == gid {
            continue;
        }
        let mut derived = None;
        for v in near(db, c, &parts)? {
            if replica.key_gid(db, c, fields, &v)? == gid {
                derived = Some(v);
                break;
            }
        }
        let to = match derived {
            Some(v) => key_text::write(&v),
            None if !removed_at(db, c, &text)? && exists(db, c, &values)? => Some(own),
            None if exists(db, c, &parts)? => vacant(db, c, &values, &row[2])?,
            None => None,
        };
        let Some(to) = to else {
            continue;
        };
        if to != text {
            match recorded_gid(db, c, &to)? {
                None => {
                    move_record(db, c, &text, &to)?;
                    mark(db, c, &to, None)?;
                }
                // A record of the same entity under the kernel's text already: the other is
                // left over.
                Some(other) if other == row[2] => {
                    unpinned.extend(drop_record(db, replica, c, &text)?)
                }
                Some(_) => {}
            }
        }
    }
    Ok(())
}

/// Marks as removed, now, each record keyed by a real that a merge has not given up nor holds back,
/// whose row is gone and whose key is unmarked: a build before this one, under a SQLite writing
/// fifteen digits, took the mark of its removal for the mark of another row.
fn lost(db: &Db, c: &Collection, fields: &[String]) -> Result<()> {
    let held = db.query(
        &format!(
            "SELECT key, image FROM main.fongo_ids WHERE collection = ?1 AND doomed = 0 AND {}
             AND gid NOT IN (SELECT gid FROM main.fongo_held WHERE collection = ?1)
             AND key NOT IN (SELECT key FROM main.fongo_dirty WHERE collection = ?1)",
            holds_real("fongo_ids")
        ),
        &[Value::Text(c.name.clone())],
    )?;
    for row in held {
        let text = as_text(&row[0])?.to_string();
        let Value::Blob(bytes) = &row[1] else {
            continue;
        };
        let image = image::decode(bytes)?;
        let Some(values) = fields
            .iter()
            .map(|f| image.get(f).cloned())
            .collect::<Option<Vec<Value>>>()
        else {
            continue;
        };
        if !exists(db, c, &values)? {
            let (at, seq) = now(db)?;
            mark(db, c, &text, Some((at, seq, REMOVED)))?;
        }
    }
    Ok(())
}

/// Marks each row whose key holds a real and that no record, mark or found row stands for under
/// the kernel's text, to be collected as a new row, as an install adopts a row: a row another
/// SQLite wrote alike with a row recorded before it, or whose text named no row, was never
/// collected. The SQLite linked writes the kernel's text for a key, as it writes reals alike, and
/// holds no blob in JSON.
fn unrecorded(db: &Db, c: &Collection, fields: &[String]) -> Result<()> {
    let columns: Vec<String> = fields.iter().map(|f| quoted(f)).collect();
    let real: Vec<String> = columns
        .iter()
        .map(|f| format!("typeof({f}) = 'real'"))
        .collect();
    let blob: Vec<String> = columns
        .iter()
        .map(|f| format!("typeof({f}) = 'blob'"))
        .collect();
    let unheld = db.query(
        &format!(
            "SELECT k FROM (SELECT json_array({}) AS k FROM {} WHERE ({}) AND NOT ({}))
              WHERE NOT EXISTS (SELECT 1 FROM main.fongo_dirty WHERE collection = ?1 AND key = k)
                AND NOT EXISTS (SELECT 1 FROM main.fongo_ids WHERE collection = ?1 AND key = k)
                AND NOT EXISTS (SELECT 1 FROM main.fongo_found WHERE collection = ?1 AND key = k)",
            columns.join(", "),
            main_table(&c.table),
            real.join(" OR "),
            blob.join(" OR ")
        ),
        &[Value::Text(c.name.clone())],
    )?;
    for row in unheld {
        mark(db, c, as_text(&row[0])?, Some((0, 0, 0)))?;
    }
    Ok(())
}

/// Each row a first install in steps found, recorded under other text than the kernel's for the
/// values it found, moves to the kernel's text where the row still holds them.
fn found(db: &Db, c: &Collection, fields: &[String]) -> Result<()> {
    let held = db.query(
        &format!(
            "SELECT key, image FROM main.fongo_found WHERE collection = ?1 AND {}",
            holds_real("fongo_found")
        ),
        &[Value::Text(c.name.clone())],
    )?;
    for row in held {
        let text = as_text(&row[0])?.to_string();
        if !key_text::read(&text).is_some_and(|parts| fifteen(&parts)) {
            continue;
        }
        let Value::Blob(bytes) = &row[1] else {
            continue;
        };
        let image = image::decode(bytes)?;
        let Some(values) = fields
            .iter()
            .map(|f| image.get(f).cloned())
            .collect::<Option<Vec<Value>>>()
        else {
            continue;
        };
        let Some(own) = key_text::write(&values) else {
            continue;
        };
        if own == text || !exists(db, c, &values)? {
            continue;
        }
        db.exec(
            "UPDATE OR IGNORE fongo_found SET key = ?3 WHERE collection = ?1 AND key = ?2",
            &[
                Value::Text(c.name.clone()),
                Value::Text(text),
                Value::Text(own),
            ],
        )?;
    }
    Ok(())
}

/// For each mark numbered past `since` holding a real that another SQLite may have written:
/// marks every row it may stand for under the kernel's text, as written; where a row left it,
/// marks as left each record it may stand for whose row is gone; and drops it where it is not the
/// kernel's text for the real it reads as and no record is held under it.
fn marks(db: &Db, c: &Collection, since: i64) -> Result<()> {
    let held = db.query(
        &format!(
            "SELECT key, at, gone, seq FROM main.fongo_dirty WHERE collection = ?1 AND seq > ?2 AND {}",
            holds_real("fongo_dirty")
        ),
        &[Value::Text(c.name.clone()), Value::Int(since)],
    )?;
    for row in held {
        let text = as_text(&row[0])?.to_string();
        let Some(parts) = key_text::read(&text) else {
            continue;
        };
        if !fifteen(&parts) {
            continue;
        }
        let (at, gone, seq) = (as_int(&row[1])?, as_int(&row[2])?, as_int(&row[3])?);
        for values in near(db, c, &parts)? {
            if let Some(t) = key_text::write(&values)
                && t != text
            {
                mark(db, c, &t, Some((at, seq, 0)))?;
            }
        }
        if gone > 0 {
            for key in gone_near(db, c, &parts)? {
                if key != text {
                    mark(db, c, &key, Some((at, seq, gone)))?;
                }
            }
        }
        if key_text::write(&parts).is_some_and(|t| t != text) && !recorded(db, c, &text)? {
            db.exec(
                "DELETE FROM main.fongo_dirty WHERE collection = ?1 AND key = ?2",
                &[Value::Text(c.name.clone()), Value::Text(text)],
            )?;
        }
    }
    Ok(())
}

/// Whether a release writing fifteen significant digits may have written a key reading as
/// `parts`: each real in it is one that fifteen digits write exactly. Seventeen digits name one
/// real, so a mark holding more than fifteen was written by a SQLite writing reals as the kernel.
fn fifteen(parts: &[Value]) -> bool {
    parts.iter().all(|p| match p {
        Value::Real(r) => !r.is_finite() || format!("{r:.14e}").parse::<f64>() == Ok(*r),
        _ => true,
    })
}

/// The condition that a key of `table`, as JSON, holds a number written as a real, which has a
/// point or an exponent.
fn holds_real(table: &str) -> String {
    format!(
        "({table}.key GLOB '*[.eE]*'
          AND EXISTS (
              WITH RECURSIVE parts(i) AS (
                  SELECT 0 UNION ALL SELECT i + 1 FROM parts
                   WHERE i + 1 < json_array_length({table}.key)
              )
              SELECT 1 FROM parts WHERE json_type({table}.key, '$[' || i || ']') = 'real'))"
    )
}

/// The key values of the rows of `c` a key reading as `parts` may stand for: its other values
/// equal, and each real within its [`span`].
fn near(db: &Db, c: &Collection, parts: &[Value]) -> Result<Vec<Vec<Value>>> {
    let Key::Natural { fields } = &c.key else {
        return Ok(Vec::new());
    };
    if parts.len() != fields.len() {
        return Ok(Vec::new());
    }
    let mut conditions = Vec::new();
    let mut params = Vec::new();
    for (f, part) in fields.iter().zip(parts) {
        match part {
            Value::Real(r) => {
                let (low, high) = span(*r);
                params.extend([Value::Real(low), Value::Real(high)]);
                conditions.push(format!(
                    "{} BETWEEN ?{} AND ?{}",
                    quoted(f),
                    params.len() - 1,
                    params.len()
                ));
            }
            other => {
                params.push(other.clone());
                conditions.push(format!("{} = ?{}", quoted(f), params.len()));
            }
        }
    }
    let columns: Vec<String> = fields.iter().map(|f| quoted(f)).collect();
    db.query(
        &format!(
            "SELECT {} FROM {} WHERE {}",
            columns.join(", "),
            main_table(&c.table),
            conditions.join(" AND ")
        ),
        &params,
    )
}

/// Whether a record's key values lie where a key reading as `parts` may stand for them.
fn within(parts: &[Value], values: &[Value]) -> bool {
    parts.len() == values.len()
        && parts.iter().zip(values).all(|(p, v)| match (p, v) {
            (Value::Real(p), Value::Real(v)) => {
                let (low, high) = span(*p);
                low <= *v && *v <= high
            }
            (Value::Real(p), Value::Int(v)) => {
                let (low, high) = span(*p);
                low <= *v as f64 && *v as f64 <= high
            }
            (p, v) => p == v,
        })
}

/// The lowest and highest reals a key reading as `r` may stand for: those within a unit of its
/// fifteenth significant digit, worked out in decimal, so that a unit below the smallest normal
/// real is not lost. A key reading as an endless real stands for the reals past the largest real
/// fifteen digits write.
fn span(r: f64) -> (f64, f64) {
    if r.is_infinite() {
        let edge = 1e308_f64.copysign(r);
        return (edge.min(r), edge.max(r));
    }
    if r == 0.0 {
        return (0.0, 0.0);
    }
    let written = format!("{:.14e}", r.abs());
    let Some((digits, exponent)) = written.split_once('e') else {
        return (r, r);
    };
    let (Ok(digits), Ok(exponent)) = (
        digits.replace('.', "").parse::<i64>(),
        exponent.parse::<i32>(),
    ) else {
        return (r, r);
    };
    let at = |d: i64| {
        format!("{d}e{}", exponent - 14)
            .parse::<f64>()
            .unwrap_or(r.abs())
    };
    let (low, high) = (at(digits - 1), at(digits + 1));
    if r < 0.0 { (-high, -low) } else { (low, high) }
}

/// The keys of the records of `c`, not given up, that a key reading as `parts` may stand for and
/// whose rows are gone: looked up at the kernel's text for each value its spans hold, a whole
/// number also as an integer, or, where they hold more than [`SPANNED`], read from every record
/// keyed by a real.
fn gone_near(db: &Db, c: &Collection, parts: &[Value]) -> Result<Vec<String>> {
    let candidates = match spanned(parts) {
        Some(keys) => {
            let mut out = Vec::new();
            for values in keys {
                if let Some(key) = key_text::write(&values)
                    && held(db, c, &key)?
                {
                    out.push((key, values));
                }
            }
            out
        }
        None => held_records(db, c)?
            .into_iter()
            .filter(|(_, values)| within(parts, values))
            .collect(),
    };
    let mut out = Vec::new();
    for (key, values) in candidates {
        if !exists(db, c, &values)? {
            out.push(key);
        }
    }
    Ok(out)
}

/// The values of every key a key reading as `parts` may stand for, or `None` where they come to
/// more than [`SPANNED`].
fn spanned(parts: &[Value]) -> Option<Vec<Vec<Value>>> {
    let mut keys: Vec<Vec<Value>> = vec![Vec::new()];
    for part in parts {
        let mut values = Vec::new();
        match part {
            Value::Real(r) => {
                let (low, high) = span(*r);
                let mut v = low;
                while v <= high {
                    values.push(Value::Real(v));
                    if v == 0.0 {
                        values.push(Value::Real(-v));
                    }
                    if v.fract() == 0.0 && v.abs() < 9.0e18 {
                        values.push(Value::Int(v as i64));
                    }
                    if values.len() > SPANNED {
                        return None;
                    }
                    v = v.next_up();
                }
            }
            other => values.push(other.clone()),
        }
        let mut next = Vec::new();
        for key in &keys {
            for v in &values {
                let mut key = key.clone();
                key.push(v.clone());
                next.push(key);
            }
        }
        if next.len() > SPANNED {
            return None;
        }
        keys = next;
    }
    Some(keys)
}

/// Whether a record of `c` that a merge has not given up is held at `key`.
fn held(db: &Db, c: &Collection, key: &str) -> Result<bool> {
    Ok(!db
        .query(
            "SELECT 1 FROM main.fongo_ids WHERE collection = ?1 AND key = ?2 AND doomed = 0",
            &[Value::Text(c.name.clone()), Value::Text(key.into())],
        )?
        .is_empty())
}

/// The records of `c` whose keys hold a real and that a merge has not given up, with their keys'
/// values.
fn held_records(db: &Db, c: &Collection) -> Result<Vec<(String, Vec<Value>)>> {
    let rows = db.query(
        &format!(
            "SELECT key FROM main.fongo_ids WHERE collection = ?1 AND doomed = 0 AND {}",
            holds_real("fongo_ids")
        ),
        &[Value::Text(c.name.clone())],
    )?;
    let mut out = Vec::new();
    for row in rows {
        let key = as_text(&row[0])?.to_string();
        if let Some(values) = key_text::read(&key) {
            out.push((key, values));
        }
    }
    Ok(out)
}

/// Whether a row of `c` holds exactly these key values.
fn exists(db: &Db, c: &Collection, values: &[Value]) -> Result<bool> {
    Ok(!db
        .query(
            &format!(
                "SELECT 1 FROM {} WHERE {} LIMIT 1",
                main_table(&c.table),
                where_key(c)
            ),
            values,
        )?
        .is_empty())
}

/// The text of `values`, or of those values with their first real a unit in the last place
/// higher, and so on, that names no row and holds no record but the entity `gid`'s: a text a
/// record whose row is gone can be removed at, removing nothing.
fn vacant(db: &Db, c: &Collection, values: &[Value], gid: &Value) -> Result<Option<String>> {
    let mut values = values.to_vec();
    for _ in 0..64 {
        if let Some(text) = key_text::write(&values) {
            let free = match recorded_gid(db, c, &text)? {
                None => true,
                Some(other) => &other == gid,
            };
            if free && !exists(db, c, &values)? {
                return Ok(Some(text));
            }
        }
        let Some(r) = values.iter_mut().find_map(|v| match v {
            Value::Real(r) if r.is_finite() => Some(r),
            _ => None,
        }) else {
            return Ok(None);
        };
        *r = r.next_up();
    }
    Ok(None)
}

/// Whether the mark at `key` records a row's removal there.
fn removed_at(db: &Db, c: &Collection, key: &str) -> Result<bool> {
    Ok(!db
        .query(
            "SELECT 1 FROM main.fongo_dirty WHERE collection = ?1 AND key = ?2 AND gone = ?3",
            &[
                Value::Text(c.name.clone()),
                Value::Text(key.into()),
                Value::Int(REMOVED),
            ],
        )?
        .is_empty())
}

fn recorded(db: &Db, c: &Collection, key: &str) -> Result<bool> {
    Ok(recorded_gid(db, c, key)?.is_some())
}

fn recorded_gid(db: &Db, c: &Collection, key: &str) -> Result<Option<Value>> {
    Ok(db
        .query(
            "SELECT gid FROM main.fongo_ids WHERE collection = ?1 AND key = ?2",
            &[Value::Text(c.name.clone()), Value::Text(key.into())],
        )?
        .into_iter()
        .next()
        .map(|mut r| r.remove(0)))
}

fn move_record(db: &Db, c: &Collection, from: &str, to: &str) -> Result<()> {
    let at = [
        Value::Text(c.name.clone()),
        Value::Text(from.into()),
        Value::Text(to.into()),
    ];
    for table in ["fongo_ids", "fongo_pins", "fongo_bases"] {
        db.exec(
            &format!("UPDATE main.{table} SET key = ?3 WHERE collection = ?1 AND key = ?2"),
            &at,
        )?;
    }
    Ok(())
}

/// Drops the record at `key`, and returns the files the fields kept as this replica's own under it
/// showed.
fn drop_record(db: &Db, replica: &Replica, c: &Collection, key: &str) -> Result<Vec<FileRef>> {
    let unpinned = replica.pinned_at(db, &c.name, key)?;
    let at = [Value::Text(c.name.clone()), Value::Text(key.into())];
    for table in ["fongo_ids", "fongo_pins"] {
        db.exec(
            &format!("DELETE FROM main.{table} WHERE collection = ?1 AND key = ?2"),
            &at,
        )?;
    }
    Ok(unpinned)
}
