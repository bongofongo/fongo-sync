//! Received values longer than this connection stores (`SQLITE_LIMIT_LENGTH`, which an application
//! may lower). One passed over would not come again: whoever applied it asks only for later
//! changes. So each is kept in pieces that fit, and every apply reports its entity as held, until
//! one on a connection that stores it takes it in as if it had come then: the merge does not mind
//! the order.

use fongo_sync_core::source::well_formed;
use fongo_sync_core::{Change, Gid, Value};

use crate::db::{Db, as_blob, as_gid, as_text};
use crate::error::{Error, Result};
use crate::replica::{meta_get, meta_set, storable};
use crate::store::as_clock;

/// The `fongo_meta` key that is there while any value is kept in pieces, so that an apply where
/// none is asks nothing.
const LONG: &str = "long_values";

/// The batch in `fongo_found`, which no found row has, of a piece of such a value. Its key is no
/// row's either, being a JSON object: it holds the clock and the field of the change and the number
/// of the piece, and `image` a byte for the kind of value, then the piece.
const PIECES: i64 = -3;

/// What the record of a piece takes besides the piece and the names in it, at most.
const BESIDE: usize = 400;

/// The longest piece. A connection that stores less than the one a piece was kept on must still
/// read it, or every apply on it would fail: only one that stores less than this does.
const PIECE: usize = 8 << 10;

/// Whether any value is kept in pieces. No statement where the settings are held, as at the start
/// of an operation.
pub(crate) fn any(db: &Db) -> Result<bool> {
    Ok(meta_get(db, LONG)?.is_some())
}

/// Keeps in pieces each value of `changes` that is too long to store at `limit`, and says whether
/// there was one. A statement to ask whether it is kept already, as one delivered again is, and
/// one for each piece.
pub(crate) fn keep(db: &Db, changes: &[Change], limit: usize) -> Result<bool> {
    let mut any = false;
    for change in changes.iter().filter(|c| !storable(c, limit)) {
        let (kind, bytes) = match &change.value {
            Value::Text(t) => (0, t.as_bytes()),
            Value::Blob(b) => (1, &b[..]),
            _ => continue,
        };
        // One the merge would not take, or of names too long themselves, says nothing of a row.
        if !well_formed(change) || bytes.len() < limit {
            continue;
        }
        any = true;
        let kept = db.query(
            "SELECT 1 FROM main.fongo_found
              WHERE collection = ?1 AND key = json_object('long', json_array(?2, ?3, ?4, 0))",
            &[
                Value::Text(change.collection.clone()),
                Value::Text(change.gid.to_hex()),
                Value::Text(change.clock.encode()),
                Value::Text(change.field.clone()),
            ],
        )?;
        if !kept.is_empty() {
            continue;
        }
        meta_set(db, LONG, Value::Int(1))?;
        // Where not even a byte fits beside the rest, SQLite says so, and the apply fails whole.
        let names = 2 * (change.collection.len() + 6 * change.field.len());
        let room = limit.saturating_sub(names + BESIDE).clamp(1, PIECE);
        for (n, piece) in bytes.chunks(room).enumerate() {
            let n = i64::try_from(n).unwrap_or(i64::MAX);
            db.exec(
                "INSERT INTO main.fongo_found (collection, key, batch, gid, seq, image)
                 VALUES (?1, json_object('long', json_array(?2, ?3, ?4, ?5)), ?6, ?7, ?5, ?8)",
                &[
                    Value::Text(change.collection.clone()),
                    Value::Text(change.gid.to_hex()),
                    Value::Text(change.clock.encode()),
                    Value::Text(change.field.clone()),
                    Value::Int(n),
                    Value::Int(PIECES),
                    Value::Ref(change.gid),
                    Value::Blob([&[kind], piece].concat()),
                ],
            )?;
        }
    }
    Ok(any)
}

/// The entities a value of which is kept in pieces, by collection. One statement.
pub(crate) fn waiting(db: &Db) -> Result<Vec<(String, Gid)>> {
    db.query(
        "SELECT DISTINCT collection, gid FROM main.fongo_found WHERE batch = ?1",
        &[Value::Int(PIECES)],
    )?
    .iter()
    .map(|r| Ok((as_text(&r[0])?.to_string(), as_gid(&r[1])?)))
    .collect()
}

/// Takes the changes kept in pieces that can be stored at `limit`, for the apply that is to take
/// them in, and says whether any is left. Two statements for each, and one or two besides, or none
/// where no value is kept and the settings are held.
pub(crate) fn take(db: &Db, limit: usize) -> Result<(Vec<Change>, bool)> {
    let mut taken = Vec::new();
    if !any(db)? {
        return Ok((taken, false));
    }
    let kept = db.query(
        "SELECT collection, gid, json_extract(key, '$.long[1]') AS clock,
                json_extract(key, '$.long[2]') AS field, sum(length(image) - 1)
           FROM main.fongo_found WHERE batch = ?1
          GROUP BY collection, gid, clock, field ORDER BY clock, collection, gid, field",
        &[Value::Int(PIECES)],
    )?;
    let mut left = false;
    for r in &kept {
        if !matches!(r[4], Value::Int(n) if usize::try_from(n).is_ok_and(|n| n < limit)) {
            left = true;
            continue;
        }
        let of = "WHERE batch = ?1 AND collection = ?2 AND gid = ?3
                    AND json_extract(key, '$.long[1]') = ?4
                    AND json_extract(key, '$.long[2]') = ?5";
        let at = [
            Value::Int(PIECES),
            r[0].clone(),
            r[1].clone(),
            r[2].clone(),
            r[3].clone(),
        ];
        let (mut kind, mut bytes) = (0, Vec::new());
        for piece in db.query(
            &format!("SELECT image FROM main.fongo_found {of} ORDER BY seq"),
            &at,
        )? {
            let (first, rest) = as_blob(&piece[0])?
                .split_first()
                .ok_or_else(|| Error::Corrupt("a piece of a value is empty".into()))?;
            kind = *first;
            bytes.extend_from_slice(rest);
        }
        let value = if kind == 0 {
            let text = String::from_utf8(bytes);
            Value::Text(text.map_err(|_| Error::Corrupt("a value kept is not UTF-8".into()))?)
        } else {
            Value::Blob(bytes)
        };
        db.exec(&format!("DELETE FROM main.fongo_found {of}"), &at)?;
        taken.push(Change {
            collection: as_text(&r[0])?.to_string(),
            gid: as_gid(&r[1])?,
            field: as_text(&r[3])?.to_string(),
            value,
            clock: as_clock(&r[2])?,
        });
    }
    if !left {
        db.exec(
            "DELETE FROM main.fongo_meta WHERE key = ?1",
            &[Value::Text(LONG.into())],
        )?;
    }
    Ok((taken, left))
}
