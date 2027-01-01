//! Received values longer than this connection stores (`SQLITE_LIMIT_LENGTH`). A connection an
//! application lowered it on is refused ([`Error::LengthLimit`]), so none comes but where SQLite is
//! compiled to store less than another device's; earlier builds kept those that came on one so, and
//! what they kept is still taken in here. One passed over would not come again: whoever applied it asks only for later
//! changes. So each is kept in pieces that fit, and every apply reports its entity as held, until
//! one on a connection that stores it takes it in as if it had come then: the merge does not mind
//! the order.

use std::collections::BTreeSet;

use fongo_sync_core::source::well_formed;
use fongo_sync_core::{Change, Gid, Hlc, Value};

use crate::collect::marked_at;
use crate::db::{Db, as_blob, as_gid, as_int, as_text};
use crate::error::{Error, Result};
use crate::replica::{Replica, meta_get, meta_set, rows_of};
use crate::store::{Facts, as_clock};

/// The `fongo_meta` key that is there while any value is kept in pieces, so that an apply where
/// none is asks nothing.
const LONG: &str = "long_values";

/// The batch in `fongo_found`, which no found row has, of a piece of such a value. Its key is no
/// row's either, being a JSON object: it holds the clock and the field of the change and the number
/// of the piece, and `image` a byte for the kind of value, then the piece.
pub(crate) const PIECES: i64 = -3;

/// What the record of a value, or of a piece of one, takes besides it and the names in it, at
/// most: an id, a clock, and what SQLite puts before the columns of a row.
const BESIDE: usize = 400;

/// The longest piece. A connection that stores less than the one a piece was kept on must still
/// read it, or every apply on it would fail: only one that stores less than this does.
const PIECE: usize = 8 << 10;

/// Whether SQLite can store a change: its text or blob is no longer than its limit with the names
/// the kernel records beside it. The merge passes over one that is not; an apply keeps its value
/// for a connection that can.
pub(crate) fn storable(change: &Change, limit: usize) -> bool {
    let long = match &change.value {
        Value::Text(t) => t.len(),
        Value::Blob(b) => b.len(),
        _ => 0,
    };
    fits(&change.collection, &change.field, long, limit)
}

fn fits(collection: &str, field: &str, bytes: usize, limit: usize) -> bool {
    let names = collection.len() + field.len();
    names < limit && (bytes == 0 || bytes + names + BESIDE < limit)
}

/// A change kept in pieces.
pub(crate) struct Pieced {
    pub collection: String,
    pub gid: Gid,
    pub field: String,
    pub clock: Hlc,
    pub bytes: usize,
    /// Where this connection stores it. It may wait all the same, for another of its set.
    pub value: Option<Value>,
    /// The apply under way merges it.
    pub taken: bool,
}

/// One write to a set of fields that change together, or to a field of none.
type Write<'a> = (&'a str, Gid, Hlc, std::result::Result<usize, &'a str>);

impl Replica {
    fn write_of<'a>(&self, collection: &'a str, gid: Gid, field: &'a str, clock: Hlc) -> Write<'a> {
        let set = self.registry.index(collection);
        let set = set.and_then(|i| self.collection(i).together_of(field));
        (collection, gid, clock, set.ok_or(field))
    }

    /// Takes from the pieces the changes that can be stored, for the apply that is to take them in.
    /// One of a set stays while another of the write to it cannot be, and any while its row has left
    /// its key, or was removed, and that is not collected: the record made of the row, if one is, is
    /// to take it along. A few statements for each, and one more where none is left.
    pub(crate) fn take_long(&self, db: &Db, kept: &mut [Pieced]) -> Result<Vec<Change>> {
        let mut taken = Vec::new();
        fn write<'a>(replica: &Replica, k: &'a Pieced) -> Write<'a> {
            replica.write_of(&k.collection, k.gid, &k.field, k.clock)
        }
        let stays: Vec<bool> = {
            let long = kept.iter().filter(|k| k.value.is_none());
            let long: BTreeSet<_> = long.map(|k| write(self, k)).collect();
            let mut stays = Vec::new();
            for k in kept.iter() {
                stays.push(long.contains(&write(self, k)) || self.row_gone(db, k)?);
            }
            stays
        };
        for (k, _) in kept.iter_mut().zip(&stays).filter(|(_, stays)| !**stays) {
            let Some(value) = k.value.clone() else {
                continue;
            };
            k.taken = true;
            db.exec(&format!("DELETE FROM main.fongo_found {OF}"), &of(k))?;
            taken.push(Change {
                collection: k.collection.clone(),
                gid: k.gid,
                field: k.field.clone(),
                value,
                clock: k.clock,
            });
        }
        if !kept.is_empty() && !stays.contains(&true) {
            db.exec(
                "DELETE FROM main.fongo_meta WHERE key = ?1",
                &[Value::Text(LONG.into())],
            )?;
        }
        Ok(taken)
    }

    /// Whether a row of the entity of `kept` is marked as gone from its key.
    fn row_gone(&self, db: &Db, kept: &Pieced) -> Result<bool> {
        let facts = Facts { db };
        let ev = self.evaluator();
        let target = ev.target(&facts, &kept.collection, kept.gid);
        for gid in target.map_or(vec![kept.gid], |t| t.members) {
            for (key, _) in rows_of(db, &kept.collection, gid)? {
                if marked_at(db, &kept.collection, &key)?.is_some_and(|(_, gone)| gone) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Keeps in pieces each value of `changes` that is too long to store at `limit`, and with it,
    /// or with one that `kept` says waits, every other value of the same write to a set, so that
    /// the row shows the set as it was, not part of the write: returns the changes not kept, if any
    /// is, and adds to `kept` those that are. For each of these, a statement or two to ask whether
    /// it is here already, as one delivered again is, and one for each piece.
    pub(crate) fn keep_long(
        &self,
        db: &Db,
        changes: &[Change],
        limit: usize,
        kept: &mut Vec<Pieced>,
    ) -> Result<Option<(Vec<Change>, Vec<Change>)>> {
        fn write<'a>(replica: &Replica, c: &'a Change) -> Write<'a> {
            replica.write_of(&c.collection, c.gid, &c.field, c.clock)
        }
        let mut long = BTreeSet::new();
        for change in changes.iter().filter(|c| !storable(c, limit)) {
            // One the merge would not take, or of names too long themselves, says nothing of a row.
            if well_formed(change)
                && change.collection.len() + change.field.len() < limit
                && !here(db, change)?
            {
                long.insert(write(self, change));
            }
        }
        let waits: Vec<(String, Gid, Hlc, usize)> = kept
            .iter()
            .filter(|k| !k.taken)
            .filter_map(|k| {
                let (_, _, _, set) = self.write_of(&k.collection, k.gid, &k.field, k.clock);
                Some((k.collection.clone(), k.gid, k.clock, set.ok()?))
            })
            .collect();
        for (collection, gid, clock, set) in &waits {
            long.insert((collection, *gid, *clock, Ok(*set)));
        }
        if long.is_empty() {
            return Ok(None);
        }
        let (aside, rest): (Vec<_>, Vec<_>) = changes
            .iter()
            .cloned()
            .partition(|c| long.contains(&write(self, c)) && well_formed(c));
        for change in &aside {
            let same = |k: &&Pieced| {
                (&k.collection, k.gid, &k.field, k.clock)
                    == (&change.collection, change.gid, &change.field, change.clock)
            };
            if kept.iter().filter(|k| !k.taken).any(|k| same(&k)) {
                continue;
            }
            let (kind, bytes) = split(&change.value);
            let kept_now = Pieced {
                collection: change.collection.clone(),
                gid: change.gid,
                field: change.field.clone(),
                clock: change.clock,
                bytes: bytes.len(),
                value: storable(change, limit).then(|| change.value.clone()),
                taken: false,
            };
            meta_set(db, LONG, Value::Int(1))?;
            // Where not even a byte fits beside the rest, SQLite says so, and the apply fails whole.
            let names = 2 * (change.collection.len() + 6 * change.field.len());
            let room = limit.saturating_sub(names + BESIDE).clamp(1, PIECE);
            for n in 0..bytes.len().div_ceil(room).max(1) {
                let piece = &bytes[n * room..bytes.len().min((n + 1) * room)];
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
            kept.push(kept_now);
        }
        Ok(Some((rest, aside)))
    }
}

/// Whether the merge holds `change` itself, taken in on a connection that stores more.
fn here(db: &Db, change: &Change) -> Result<bool> {
    let held = db.query(
        "SELECT 1 FROM main.fongo_shadow
          WHERE collection = ?1 AND gid = ?2 AND field = ?3 AND clock = ?4",
        &[
            Value::Text(change.collection.clone()),
            Value::Ref(change.gid),
            Value::Text(change.field.clone()),
            Value::Text(change.clock.encode()),
        ],
    )?;
    Ok(!held.is_empty())
}

/// The kind of a value, as a piece names it, and its bytes.
fn split(value: &Value) -> (u8, Vec<u8>) {
    match value {
        Value::Text(t) => (0, t.as_bytes().to_vec()),
        Value::Blob(b) => (1, b.clone()),
        Value::Null => (2, Vec::new()),
        Value::Int(v) => (3, v.to_be_bytes().to_vec()),
        Value::Real(v) => (4, v.to_bits().to_be_bytes().to_vec()),
        Value::Ref(g) => (5, g.0.to_vec()),
    }
}

/// The value [`split`] split.
fn joined(kind: u8, bytes: Vec<u8>) -> Result<Value> {
    let bad = || Error::Corrupt("a value kept in pieces is not one".into());
    let eight = |bytes: &[u8]| <[u8; 8]>::try_from(bytes).map_err(|_| bad());
    Ok(match kind {
        0 => Value::Text(String::from_utf8(bytes).map_err(|_| bad())?),
        1 => Value::Blob(bytes),
        2 => Value::Null,
        3 => Value::Int(i64::from_be_bytes(eight(&bytes)?)),
        4 => Value::Real(f64::from_bits(u64::from_be_bytes(eight(&bytes)?))),
        5 => Value::Ref(Gid::from_slice(&bytes).ok_or_else(bad)?),
        _ => return Err(bad()),
    })
}

/// The pieces of one change, given what [`of`] binds.
const OF: &str = "WHERE batch = ?1 AND collection = ?2 AND gid = ?3
                    AND json_extract(key, '$.long[1]') = ?4
                    AND json_extract(key, '$.long[2]') = ?5";

fn of(k: &Pieced) -> [Value; 5] {
    [
        Value::Int(PIECES),
        Value::Text(k.collection.clone()),
        Value::Ref(k.gid),
        Value::Text(k.clock.encode()),
        Value::Text(k.field.clone()),
    ]
}

/// Whether any value is kept in pieces. No statement where the settings are held, as at the start
/// of an operation.
pub(crate) fn any(db: &Db) -> Result<bool> {
    Ok(meta_get(db, LONG)?.is_some())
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

/// Every change kept in pieces, with its value where it can be stored at `limit`. One statement for
/// each such, and one or two besides, or none where nothing is kept and the settings are held.
pub(crate) fn kept(db: &Db, limit: usize) -> Result<Vec<Pieced>> {
    if !any(db)? {
        return Ok(Vec::new());
    }
    let rows = db.query(
        "SELECT collection, gid, json_extract(key, '$.long[1]') AS clock,
                json_extract(key, '$.long[2]') AS field, sum(length(image) - 1)
           FROM main.fongo_found WHERE batch = ?1
          GROUP BY collection, gid, clock, field ORDER BY clock, collection, gid, field",
        &[Value::Int(PIECES)],
    )?;
    let mut all = Vec::new();
    for r in &rows {
        let mut k = Pieced {
            collection: as_text(&r[0])?.to_string(),
            gid: as_gid(&r[1])?,
            field: as_text(&r[3])?.to_string(),
            clock: as_clock(&r[2])?,
            bytes: usize::try_from(as_int(&r[4])?).unwrap_or(usize::MAX),
            value: None,
            taken: false,
        };
        if fits(&k.collection, &k.field, k.bytes, limit) {
            let (mut kind, mut bytes) = (0, Vec::new());
            for piece in db.query(
                &format!("SELECT image FROM main.fongo_found {OF} ORDER BY seq"),
                &of(&k),
            )? {
                let (first, rest) = as_blob(&piece[0])?
                    .split_first()
                    .ok_or_else(|| Error::Corrupt("a piece of a value is empty".into()))?;
                kind = *first;
                bytes.extend_from_slice(rest);
            }
            k.value = Some(joined(kind, bytes)?);
        }
        all.push(k);
    }
    Ok(all)
}
