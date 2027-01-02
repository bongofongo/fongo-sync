//! Local edits into changes: each row the triggers marked is compared with its image, never with
//! merged state, and `plan::edits` and `plan::record` say what that means.
//!
//! The image is read in gid terms through the row-to-gid mapping as it was before this collect,
//! the row through the mapping as it will be after it. A minted row whose local id was freed and
//! taken again stands for a new entity, so rows that name that id now name the new one and are
//! compared too; a natural row whose key, so read, changed stands for a new entity as well.
//!
//! A row a merge gave up still stands for the entity it stood for, a member of the group it
//! joined: its edits are that entity's, and a row that names it names that entity. A row that names
//! a row the kernel has not yet given an entity is not collected: it stays marked until it has one.
//! One that nothing would give an entity, as a trigger of the application's made it while the kernel
//! applied, gets one with the first row collected that names it, or that is made anew at the id of
//! one it names, as the oldest write.
//!
//! Marked rows are collected in the order the application last wrote them, by the number the
//! capture triggers gave that write, then by collection and key (rows the kernel marks together
//! share a number), and dated in that order, whatever the wall clock read for each. A bounded
//! step takes a prefix of that order, and only one whose collecting reads no marked row past it:
//! a row it names that collecting could give another entity, or one naming a row it gives a new
//! entity, is collected with it, or the prefix grows to reach it.
//!
//! A reference that only `ON DELETE SET NULL` cleared is no edit where the row it named is deleted
//! in the same collect: the deletion hides it on every replica, and a NULL sent at the deletion's
//! clock would undo a move made elsewhere shortly before. The capture triggers mark such a row so,
//! and a step that takes it takes the deletion too.

use std::collections::{BTreeMap, BTreeSet};

use fongo_sync_core::eval::Target;
use fongo_sync_core::model::{FieldKind, Identity, Row};
use fongo_sync_core::plan::{self, FieldEdit, NewEntity};
use fongo_sync_core::source::{Overlay, Source};
use fongo_sync_core::{ALIAS, Change, DELETED, Gid, Hlc, Strategy, Value, wins};

use crate::db::{Db, as_blob, as_gid, as_int, as_text};
use crate::error::Result;
use crate::image;
use crate::key_text;
use crate::long::{self, Pieced};
use crate::lost::{last_sent, not_work};
use crate::marks;
use crate::overwritten::{Overwritten, no_ones};
use crate::reconcile::pinned;
use crate::registry::{Collection, Field, Key, Kind};
use crate::replica::{
    Base, Ctx, Mapped, Replica, TooLarge, Unsendable, Unsent, key_fields, mapping, rows_of, same,
};
use crate::store::Remembered;
use crate::tables::{self, local_of, minted_key, read_row};

/// Where a marked row stands in the order rows are collected in: the number of its last write,
/// then its collection and key.
pub(crate) type Place = (i64, String, String);

/// Entities minted for rows by an earlier try of the same step, so that trying again mints the
/// same ones.
pub(crate) type Minted = BTreeMap<(usize, String), Gid>;

/// What [`Replica::collect_edits`] found.
pub(crate) enum Edits {
    /// The edits are recorded and merged; what they affect, and how many marked rows were
    /// collected.
    Recorded(BTreeSet<(String, Gid)>, usize),
    /// A row of the prefix depends on a marked row past it, the latest at this place.
    Beyond(Place),
}

/// Answers to what local ids name, and the latest marked row past the prefix one of them read.
struct Names {
    cache: BTreeMap<(usize, i64), Option<Mapped>>,
    bounded: bool,
    beyond: Option<Place>,
    /// Adopting: a found row names the entity it was recorded with, as when the install began.
    adopting: bool,
}

impl Names {
    fn past(&mut self, place: Place) {
        if self.beyond.as_ref().is_none_or(|b| *b < place) {
            self.beyond = Some(place);
        }
    }
}

/// The number of the write that last marked the row at `key`, if it is marked, and whether a row
/// left the key since.
pub(crate) fn marked_at(db: &Db, collection: &str, key: &str) -> Result<Option<(i64, bool)>> {
    let rows = db.query(
        "SELECT seq, gone FROM main.fongo_dirty WHERE collection = ?1 AND key = ?2",
        &[Value::Text(collection.into()), Value::Text(key.into())],
    )?;
    rows.first()
        .map(|r| Ok((as_int(&r[0])?, as_int(&r[1])? > 0)))
        .transpose()
}

/// When the clock read at the last write of the row marked at `place`, if it is marked.
pub(crate) fn written_at(db: &Db, place: &Place) -> Result<Option<i64>> {
    let rows = db.query(
        "SELECT at FROM main.fongo_dirty WHERE collection = ?1 AND key = ?2",
        &[Value::Text(place.1.clone()), Value::Text(place.2.clone())],
    )?;
    rows.first().map(|r| as_int(&r[0])).transpose()
}

/// How many rows are marked up to `place`, or in all with `None`.
pub(crate) fn marked_through(db: &Db, place: &Option<Place>) -> Result<i64> {
    let rows = match place {
        None => db.query("SELECT count(*) FROM main.fongo_dirty", &[])?,
        Some((seq, collection, key)) => db.query(
            "SELECT count(*) FROM main.fongo_dirty WHERE (seq, collection, key) <= (?1, ?2, ?3)",
            &[
                Value::Int(*seq),
                Value::Text(collection.clone()),
                Value::Text(key.clone()),
            ],
        )?,
    };
    rows.first().map_or(Ok(0), |r| as_int(&r[0]))
}

/// The place of the last row of `collection` marked.
fn last_of(db: &Db, collection: &str) -> Result<Option<Place>> {
    let rows = db.query(
        "SELECT seq, collection, key FROM main.fongo_dirty WHERE collection = ?1
          ORDER BY seq DESC, key DESC LIMIT 1",
        &[Value::Text(collection.into())],
    )?;
    let Some(r) = rows.first() else {
        return Ok(None);
    };
    Ok(Some((
        as_int(&r[0])?,
        as_text(&r[1])?.to_string(),
        as_text(&r[2])?.to_string(),
    )))
}

/// The place of the last row marked as found when its collection was first installed: those
/// take no number of a write, and come first.
pub(crate) fn last_adopted(db: &Db) -> Result<Option<Place>> {
    let rows = db.query(
        "SELECT seq, collection, key FROM main.fongo_dirty WHERE seq <= 0
          ORDER BY seq DESC, collection DESC, key DESC LIMIT 1",
        &[],
    )?;
    let Some(r) = rows.first() else {
        return Ok(None);
    };
    Ok(Some((
        as_int(&r[0])?,
        as_text(&r[1])?.to_string(),
        as_text(&r[2])?.to_string(),
    )))
}

/// Whether any row is marked past `place`.
pub(crate) fn marked_past(db: &Db, place: &Place) -> Result<bool> {
    let (seq, collection, key) = place;
    Ok(!db
        .query(
            "SELECT 1 FROM main.fongo_dirty WHERE (seq, collection, key) > (?1, ?2, ?3) LIMIT 1",
            &[
                Value::Int(*seq),
                Value::Text(collection.clone()),
                Value::Text(key.clone()),
            ],
        )?
        .is_empty())
}

/// The marks, each with what [`keep_made`] kept of its row, `?1` being [`WAITING`].
const MARKED: &str = "SELECT collection, CAST(key AS BLOB), at, gone, seq, cleared IS seq,
        (SELECT image FROM main.fongo_found AS f
          WHERE f.collection = d.collection AND f.key = d.key AND f.batch = ?1)
   FROM main.fongo_dirty AS d";

struct Item {
    idx: usize,
    key: String,
    /// When the clock read at the row's last write, which dates it no earlier.
    at: i64,
    /// The number of the row's last write, which orders it.
    seq: i64,
    gone: bool,
    /// The key's row was removed, not only moved to another key: a row there again is new.
    removed: bool,
    /// The number of the mark of the key the row was collected at and has left for this one, a
    /// natural row's, as the mark carries it.
    from: Option<i64>,
    /// Every write since the last collect only cleared references whose targets were gone.
    cleared: bool,
    /// Not marked by a trigger: found through a row whose local id was taken again.
    found: bool,
    /// A found row adopted from its record, with the counter of the adoption clock it takes.
    recorded: Option<u32>,
    /// A trigger of the application's made the row while the kernel applied, and nothing has
    /// changed what it put there since: what it holds is no one's, and may win over nothing.
    made: bool,
    /// What the trigger put in such a row, kept while it waits; see [`keep_made`].
    was: Option<Row>,
    /// The fields the user changed of such a row, and those that change with them: only they are
    /// the user's, written when the row last was.
    chosen: Option<BTreeSet<String>>,
    row: Option<Row>,
    mapped: Option<Mapped>,
    /// Why the row cannot be sent as it is written, where it cannot.
    unsendable: Option<Unsent>,
    waits: bool,
    /// The row still stands for this entity.
    keeps: Option<Gid>,
    /// The row stood for this entity and no longer does.
    old: Option<Gid>,
    /// The row stands for this entity from now on.
    new: Option<Gid>,
}

impl Item {
    fn usable(&self) -> Option<&Mapped> {
        self.mapped.as_ref().filter(|m| !m.doomed)
    }
}

/// A found row's record, read for adoption.
pub(crate) struct Found {
    pub idx: usize,
    pub key: String,
    pub gid: Option<Gid>,
    pub seq: u32,
    pub row: Row,
    /// A trigger of the application's made the row while the kernel applied.
    pub made: bool,
}

/// What a mark holds for the time of a write, numbered 0, where a row [`Found::made`] waits.
const MADE: i64 = -1;

/// The batch, which no found row has, of a record in `fongo_found` that holds what a trigger put
/// in a row [`Found::made`] that waits, or that no record is made of until the user edits it. Only
/// the row's own collect forgets it, or the kernel's write whose triggers change the row while
/// nothing marks it, after which it is kept anew, or that removes the row. The kernel makes no such
/// write while it is marked, and changes it itself only to follow a row it names
/// (`Replica::repoint`), of which this is told: so what else differs is the user's.
const WAITING: i64 = -2;

/// Keeps `row`, as a trigger made it at `key` of `collection` or as the kernel changed it since,
/// so that a later collect tells what the user changed in it. One too long to keep is left as it
/// was kept before, if it was: the row is reported for as long as it cannot be sent, and failing
/// here would stop every other with it, each time. One statement.
pub(crate) fn keep_made(db: &Db, collection: &str, key: &str, row: &Row) -> Result<()> {
    if image::too_long(collection, key, row, db.length_limit()).is_some() {
        return Ok(());
    }
    db.exec(
        "INSERT OR REPLACE INTO main.fongo_found (collection, key, batch, gid, seq, image)
         VALUES (?1, ?2, ?3, NULL, 0, ?4)",
        &[
            Value::Text(collection.into()),
            Value::Text(key.into()),
            Value::Int(WAITING),
            Value::Blob(image::encode(row)),
        ],
    )?;
    Ok(())
}

/// Each row a trigger made that waits, by collection and key, as [`keep_made`] kept it: of every
/// collection, or of one. One statement.
pub(crate) fn kept_made(db: &Db, only: Option<&str>) -> Result<BTreeMap<(String, String), Row>> {
    let rows = db.query(
        "SELECT collection, key, image FROM main.fongo_found
          WHERE batch = ?1 AND (?2 IS NULL OR collection = ?2)",
        &[
            Value::Int(WAITING),
            only.map_or(Value::Null, |c| Value::Text(c.into())),
        ],
    )?;
    let mut kept = BTreeMap::new();
    for r in &rows {
        let at = (as_text(&r[0])?.to_string(), as_text(&r[1])?.to_string());
        kept.insert(at, image::decode(as_blob(&r[2])?)?);
    }
    Ok(kept)
}

/// Whether [`keep_made`] kept anything of any row. One statement.
pub(crate) fn any_made(db: &Db) -> Result<bool> {
    let kept = db.query(
        "SELECT 1 FROM main.fongo_found WHERE batch = ?1 LIMIT 1",
        &[Value::Int(WAITING)],
    )?;
    Ok(!kept.is_empty())
}

/// Forgets what [`keep_made`] kept of a row, and says whether it kept any. One statement.
pub(crate) fn forget_made(db: &Db, collection: &str, key: &str) -> Result<bool> {
    let forgotten = db.exec(
        "DELETE FROM main.fongo_found WHERE collection = ?1 AND key = ?2 AND batch = ?3",
        &[
            Value::Text(collection.into()),
            Value::Text(key.into()),
            Value::Int(WAITING),
        ],
    )?;
    Ok(forgotten > 0)
}

/// Has `was`, kept of the row at `key` that now holds `row`, hold what the row does of each field
/// declared since that the row holds the default of its column in: no one chose that. What it holds
/// otherwise the user may have written, and it differs from the nothing that was kept. A few
/// statements for each such field.
pub(crate) fn fill_made(
    db: &Db,
    c: &Collection,
    key: &str,
    was: &mut Row,
    row: &Row,
) -> Result<()> {
    for f in &c.fields {
        if let (None, Some(now)) = (was.get(&f.name), row.get(&f.name))
            && *now != Value::Null
            && tables::holds_default(db, c, key, &f.name)?
        {
            was.insert(f.name.clone(), now.clone());
        }
    }
    Ok(())
}

/// Marks a row [`Found::made`] as one that waits, unless it is marked already. Its mark says, as
/// `cleared` does, that nothing but the clearing of references whose targets went has written it
/// since, which holds until something else does. One statement.
pub(crate) fn mark_made(db: &Db, collection: &str, key: &str) -> Result<()> {
    db.exec(
        "INSERT OR IGNORE INTO main.fongo_dirty (collection, key, at, seq, cleared)
         VALUES (?1, ?2, ?3, 0, 0)",
        &[
            Value::Text(collection.into()),
            Value::Text(key.into()),
            Value::Int(MADE),
        ],
    )?;
    Ok(())
}

/// Leaves of `changes`, which record a row [`Found::made`], what loses to all that any replica
/// wrote for its record. Of one `known` here that is nothing: it holds what it holds. Clocks do not
/// decide between greatest values, so of those only a stamp goes, as 0, the least there is, and
/// what the row cannot be without: its key, and a value in a column that takes no NULL, for which
/// every replica would otherwise hold the row back. A row not `shared`, of a record that no other
/// replica can have written, keeps its greatest values: none is there to win over, and left out
/// they would be nowhere. Where the user's edit made it `shared`, they stay in the row; see
/// [`keep_own`].
fn unclaimed(
    db: &Db,
    c: &Collection,
    (known, shared): (bool, bool),
    changes: &mut Vec<Change>,
) -> Result<()> {
    if known {
        changes.clear();
    }
    let merged = |ch: &Change| {
        let is = |f: &&Field| f.name == ch.field && f.strategy == Strategy::Max;
        c.fields.iter().any(|f| is(&f)) && !key_fields(c).contains(&ch.field)
    };
    let stamps = |ch: &Change| c.fields.iter().any(|f| f.stamp.as_ref() == Some(&ch.field));
    for ch in changes.iter_mut().filter(|ch| merged(ch) && stamps(ch)) {
        if ch.value != Value::Null {
            ch.value = Value::Int(0);
        }
    }
    if shared && changes.iter().any(|ch| merged(ch) && !stamps(ch)) {
        let needed = tables::never_null(db, c)?;
        changes.retain(|ch| !merged(ch) || stamps(ch) || needed.contains(&ch.field));
    }
    changes.retain(|ch| !(merged(ch) && stamps(ch) && ch.value == Value::Null));
    Ok(())
}

/// Keeps `value`, which the row at `key` shows in `field` and which is not sent, as this replica's
/// own, as [`Resume::Baseline`](crate::Resume::Baseline) does what it finds: the row goes on
/// showing it while its record has none. Where a trigger put it there, the row's image is to note
/// so ([`image::mark_stray`]), which tells it from what the user kept. One statement.
fn keep_own(db: &Db, collection: &str, key: &str, field: &str, value: &Value) -> Result<()> {
    db.exec(
        "INSERT OR REPLACE INTO main.fongo_pins (collection, key, field, against, is_ref, shown)
         VALUES (?1, ?2, ?3, NULL, 0, ?4)",
        &[
            Value::Text(collection.into()),
            Value::Text(key.into()),
            Value::Text(field.into()),
            value.clone(),
        ],
    )?;
    Ok(())
}

/// How the row at `key` is reported while an edit in it waits for `kept` to be stored.
fn waits_for(kept: &Pieced, key: &str, limit: usize) -> TooLarge {
    TooLarge {
        collection: kept.collection.clone(),
        key: key.into(),
        field: kept.field.clone(),
        bytes: kept.bytes,
        max: limit as u64,
    }
}

/// The stamp a field holds, if it holds one.
fn stamp_of(value: Option<&Value>) -> Option<i64> {
    match value {
        Some(Value::Int(ms)) => Some(*ms),
        _ => None,
    }
}

/// What a local id names, as the mapping will be.
enum Named {
    Gid(Gid),
    Nothing,
    Waits,
}

impl Replica {
    /// Records every edit the application made since the last collect, or with `through` those
    /// of the rows marked up to that place, and merges the changes.
    pub(crate) fn collect_edits(
        &self,
        cx: &mut Ctx,
        through: Option<&Place>,
        minted: &mut Minted,
    ) -> Result<Edits> {
        self.edits(cx, through, &[], minted)
    }

    /// Adopts found rows from their records (see [`crate::store::TABLES`]), reading no marked row.
    pub(crate) fn adopt_edits(&self, cx: &mut Ctx, records: &[Found]) -> Result<Edits> {
        let mut minted = Minted::new();
        self.edits(cx, None, records, &mut minted)
    }

    fn edits(
        &self,
        cx: &mut Ctx,
        through: Option<&Place>,
        records: &[Found],
        minted: &mut Minted,
    ) -> Result<Edits> {
        let db = cx.db;
        if records.is_empty() {
            marks::examining(db, through)?;
        }
        let marked = match through {
            _ if !records.is_empty() => Vec::new(),
            None => db.query(
                &format!("{MARKED} ORDER BY seq, collection, key"),
                &[Value::Int(WAITING)],
            )?,
            Some((seq, collection, key)) => db.query(
                &format!(
                    "{MARKED} WHERE (seq, collection, key) <= (?2, ?3, ?4)
                      ORDER BY seq, collection, key"
                ),
                &[
                    Value::Int(WAITING),
                    Value::Int(*seq),
                    Value::Text(collection.clone()),
                    Value::Text(key.clone()),
                ],
            )?,
        };
        if marked.is_empty() && records.is_empty() && cx.recorded.is_empty() {
            return Ok(Edits::Recorded(BTreeSet::new(), 0));
        }
        if cx.long.is_none() {
            cx.long = Some(long::kept(db, db.length_limit())?);
        }
        let mut names = Names {
            cache: BTreeMap::new(),
            bounded: through.is_some(),
            beyond: None,
            adopting: !records.is_empty(),
        };
        let mut items: Vec<Item> = Vec::new();
        let mut index: BTreeMap<(usize, String), usize> = BTreeMap::new();
        for r in marked {
            let name = as_text(&r[0])?;
            let raw = as_blob(&r[1])?;
            let unmark = || {
                db.exec(
                    "DELETE FROM main.fongo_dirty WHERE collection = ?1 AND key = CAST(?2 AS TEXT)",
                    &[r[0].clone(), r[1].clone()],
                )
            };
            // A program of a later version, sharing the database, installed this collection: the
            // edit is kept for a registry that has the collection to collect.
            let Some(idx) = self.registry.index(name) else {
                continue;
            };
            // A key that is not UTF-8 names no row to anything that reads it as text: its row
            // is held while the table holds it, and the mark of one that is gone is dropped.
            let Ok(key) = std::str::from_utf8(raw).map(str::to_string) else {
                if tables::holds_raw(db, self.collection(idx), raw)? {
                    cx.unsendable.push(Unsendable {
                        collection: name.to_string(),
                        key: String::from_utf8_lossy(raw).into_owned(),
                        key_bytes: raw.to_vec(),
                        why: Unsent::KeyNotUtf8,
                    });
                } else {
                    unmark()?;
                }
                continue;
            };
            let mut item = self.item(
                db,
                idx,
                key,
                (as_int(&r[2])?, as_int(&r[4])?),
                as_int(&r[3])?,
                false,
            )?;
            item.cleared = as_int(&r[5])? != 0;
            item.made = (item.at, item.seq) == (MADE, 0) && item.mapped.is_none();
            if let Value::Blob(bytes) = &r[6] {
                self.chosen_of(db, &mut item, image::decode(bytes)?)?;
            }
            index.insert((idx, item.key.clone()), items.len());
            items.push(item);
        }
        self.follow_made(db, &mut items, &mut names)?;
        for f in records {
            if let Some(gid) = f.gid {
                minted.insert((f.idx, f.key.clone()), gid);
            }
            let item = Item {
                idx: f.idx,
                row: Some(f.row.clone()),
                // Nothing maps a recorded key before it is adopted: a collect or an apply adopts
                // every record first, and settle gives no new row a recorded key.
                mapped: None,
                key: f.key.clone(),
                at: 0,
                seq: 0,
                gone: false,
                removed: false,
                from: None,
                cleared: false,
                found: false,
                recorded: Some(f.seq),
                made: f.made,
                was: None,
                chosen: None,
                unsendable: None,
                waits: false,
                keeps: None,
                old: None,
                new: None,
            };
            index.insert((f.idx, item.key.clone()), items.len());
            items.push(item);
        }

        // Minted rows: a fresh gid for each row new to its local id.
        let mut decided = 0;
        while decided < items.len() {
            let start = decided;
            decided = items.len();
            for i in start..decided {
                self.take_named(db, &mut items, &mut index, &mut names, through, i)?;
                if !matches!(self.collection(items[i].idx).key, Key::Minted { .. }) {
                    continue;
                }
                self.decide_minted(db, &mut items[i], minted)?;
                let item = &items[i];
                let (true, true, Some(local)) =
                    (item.old.is_some(), item.new.is_some(), local_of(&item.key))
                else {
                    continue;
                };
                let written = (item.at, item.seq);
                for (referrer, field) in self.referring(item.idx) {
                    let c = self.collection(referrer);
                    for key in tables::rows_naming(db, c, &field, local)? {
                        if index.contains_key(&(referrer, key.clone())) {
                            continue;
                        }
                        if names.bounded
                            && let Some((seq, _)) = marked_at(db, &c.name, &key)?
                        {
                            names.past((seq, c.name.clone(), key));
                            continue;
                        }
                        let mut found = self.item(db, referrer, key.clone(), written, 0, true)?;
                        // One that stands for nothing and is not marked is no one's yet.
                        if found.mapped.is_none()
                            && let Some(made) =
                                self.made_at(db, &mut names, through, referrer, key)?
                        {
                            found = made;
                        }
                        index.insert((referrer, found.key.clone()), items.len());
                        items.push(found);
                    }
                }
            }
        }
        // A row that cannot be sent as written, or with a change too large to send, waits
        // whole, as a new row's referrers learn before they record a reference to it.
        let max = self.envelope_limit(db)?;
        let limit = db.length_limit();
        for i in 0..items.len() {
            let item = &items[i];
            if let Some(why) = item.unsendable {
                cx.unsendable.push(Unsendable {
                    collection: self.collection(item.idx).name.clone(),
                    key: item.key.clone(),
                    key_bytes: item.key.clone().into_bytes(),
                    why,
                });
                items[i].waits = true;
                continue;
            }
            let name = &self.collection(item.idx).name;
            if !item.waits
                && let Some(row) = &item.row
                && let Some((field, bytes)) = image::too_long(name, &item.key, row, limit)
            {
                cx.too_large.push(TooLarge {
                    collection: name.clone(),
                    key: item.key.clone(),
                    field,
                    bytes,
                    max: limit as u64,
                });
                items[i].waits = true;
                continue;
            }
            if !item.waits
                && let Some(max) = max
                && let Some(too) = self.too_large(item, max, |t, k| {
                    self.will(db, &items, &index, &mut names, t, k)
                })?
            {
                cx.too_large.push(too);
                items[i].waits = true;
            }
        }
        // An entity whose target cannot be determined waits, and so does every row naming a row
        // made for it, before anything records a reference to that row's fresh gid.
        let ev = self.evaluator();
        let facts = Remembered::new(db);
        let mut session = ev.session(&facts);
        for item in items.iter_mut() {
            if !item.waits
                && let Some(g) = item.keeps.or(item.old)
                && session.target(&self.collection(item.idx).name, g).is_err()
            {
                item.waits = true;
            }
        }
        // What each such row goes with is its removal at the key it left: by the row, that one.
        let mut moved = self.moved_beside_long(cx, &facts, &mut session, &mut items, &mut names)?;
        loop {
            let mut changed = false;
            for i in 0..items.len() {
                let c = self.collection(items[i].idx);
                if !matches!(c.key, Key::Minted { .. }) || items[i].waits {
                    continue;
                }
                let Some(row) = &items[i].row else { continue };
                let mut waits = false;
                for f in &c.fields {
                    if let (Some(t), Some(Value::Int(k))) =
                        (self.target_of(c, &f.name), row.get(&f.name))
                        && matches!(
                            self.will(db, &items, &index, &mut names, t, *k)?,
                            Named::Waits
                        )
                    {
                        waits = true;
                    }
                }
                if waits {
                    items[i].waits = true;
                    changed = true;
                }
            }
            if !changed {
                break;
            }
        }

        // Natural rows: the gid their key derives, read through the mapping as it will be.
        let mut checked_last = BTreeSet::new();
        for i in 0..items.len() {
            let c = self.collection(items[i].idx);
            let Key::Natural { fields } = &c.key else {
                continue;
            };
            self.decide_common(&mut items[i]);
            if items[i].row.is_none() && items[i].mapped.is_none() {
                items[i].old = self.held_at(db, c, fields, &items[i].key)?;
            }
            if items[i].waits {
                continue;
            }
            let Some(row) = items[i].row.clone() else {
                continue;
            };
            let mut waits = false;
            let mut now = Row::new();
            for f in &c.fields {
                let value = row.get(&f.name).cloned().unwrap_or(Value::Null);
                let value = match (self.target_of(c, &f.name), &value) {
                    (Some(t), Value::Int(k)) => {
                        match self.will(db, &items, &index, &mut names, t, *k)? {
                            Named::Gid(g) => Value::Ref(g),
                            Named::Nothing => Value::Null,
                            Named::Waits => {
                                waits = true;
                                Value::Null
                            }
                        }
                    }
                    _ => value,
                };
                now.insert(f.name.clone(), value);
            }
            if waits {
                items[i].waits = true;
                continue;
            }
            let values: Vec<Value> = fields
                .iter()
                .map(|f| now.get(f).cloned().unwrap_or(Value::Null))
                .collect();
            // A key naming a row that is gone derives what other rows' keys may derive too, so
            // whether its entity is known depends on which of them is collected first. The
            // marks do not change in this pass. Find the last one just once per collection.
            if let Some(edge) = through
                && fields.iter().any(|f| {
                    self.target_of(c, f).is_some()
                        && matches!(row.get(f), Some(Value::Int(_)))
                        && now.get(f) == Some(&Value::Null)
                })
                && checked_last.insert(items[i].idx)
                && let Some(last) = last_of(db, &c.name)?
                && last > *edge
            {
                names.past(last);
            }
            let item = &mut items[i];
            let mapped = if item.gone {
                item.usable()
            } else {
                item.mapped.as_ref()
            };
            // A key whose row moved away and back is compared with the key's image; one whose
            // row was removed and made again is a new entity.
            match mapped.map(|m| (m.gid, m.image.clone())) {
                Some((gid, image)) if !item.removed => {
                    let then = self.image_gids(db, c, &image)?;
                    let kept = fields.iter().all(|f| {
                        same(
                            then.get(f).unwrap_or(&Value::Null),
                            now.get(f).unwrap_or(&Value::Null),
                        )
                    });
                    if kept {
                        item.keeps = Some(gid);
                    } else {
                        item.old = Some(gid);
                        item.new = Some(Gid::derive(&c.name, &values));
                    }
                }
                Some((gid, _)) => {
                    item.old = Some(gid);
                    item.new = Some(Gid::derive(&c.name, &values));
                }
                None => item.new = Some(Gid::derive(&c.name, &values)),
            }
        }

        moved.retain(|&to, from| {
            if items[to].waits && !items[*from].waits {
                items[*from].waits = true;
                let (from, long) = (&items[*from], cx.long.as_deref().unwrap_or_default());
                let gid = from.mapped.as_ref().map(|m| m.gid);
                if let Some(k) = long.iter().find(|k| Some(k.gid) == gid) {
                    cx.too_large.push(waits_for(k, &from.key, limit));
                }
            }
            !items[to].waits
        });

        if names.bounded {
            for item in items.iter().filter(|i| i.cleared) {
                let (Some(row), Some(m)) = (&item.row, &item.mapped) else {
                    continue;
                };
                for (t, key) in self.let_go(self.collection(item.idx), &m.image, row) {
                    if !index.contains_key(&(t, key.clone()))
                        && let Some(past) = self.deletion_of(db, t, key)?
                    {
                        names.past(past);
                    }
                }
            }
        }
        if let Some(place) = names.beyond.take() {
            return Ok(Edits::Beyond(place));
        }

        // Record, in the order the application wrote.
        let mut order: Vec<usize> = (0..items.len()).collect();
        order.sort_by_key(|&i| (items[i].seq, i));
        let mut changes: Vec<Change> = Vec::new();
        let mut touched = BTreeSet::new();
        let mut done = Vec::new();
        // The values found in rows, each to give way to one from elsewhere, sent in its place.
        let mut sent: BTreeSet<(usize, String)> = BTreeSet::new();
        // The greatest values a trigger put in rows that the user then gave an identity.
        let mut own: BTreeMap<usize, Vec<(String, Value)>> = BTreeMap::new();
        // The writes each went to the member of a group of several chosen before this step.
        let mut written: Vec<(std::ops::Range<usize>, String, Gid)> = Vec::new();
        let bases = cx.bases.len();
        let earlier = records.is_empty() && !cx.recorded.is_empty();
        if earlier {
            written.extend(grouped(&mut session, &cx.recorded, changes.len()));
            changes.extend(cx.recorded.iter().cloned());
            self.remember_recorded(cx, &facts)?;
        }
        'rows: for i in order {
            let item = &items[i];
            let placed = if cx.installing
                && item.seq == 0
                && item.recorded.is_none()
                && item.unsendable.is_none()
                && !item.found
            {
                Some(cx.adoption_clock()?)
            } else {
                None
            };
            if item.waits {
                continue;
            }
            let c = self.collection(item.idx);
            let name = c.name.clone();
            let (mut after, dangling) = match &item.row {
                Some(row) => {
                    let (row, dangling) =
                        self.row_gids(db, &items, &index, &mut names, item.idx, row)?;
                    (Some(row), dangling)
                }
                None => (None, Vec::new()),
            };
            let mut hidden = !dangling.is_empty();
            // What the row showed before the write, where it keeps its entity.
            let mut stood = None;
            let found = match (item.keeps, item.mapped.as_ref()) {
                (Some(gid), Some(m)) => {
                    let mut before = self.image_gids(db, c, &m.image)?;
                    // An unchanged local id can read as NULL solely because the target
                    // disappeared. Its deletion already hides the reference. Sending a
                    // write here would compete with a remote edit the application never
                    // made locally. A change to a different missing id still clears it.
                    if let Some(row) = &item.row {
                        for &field in &dangling {
                            if row.get(field) == m.image.get(field) {
                                before.remove(field);
                            }
                        }
                        if item.cleared {
                            for f in &c.fields {
                                if self.clears(c, f, &m.image, row).is_some_and(|at| {
                                    index.get(&at).is_some_and(|&i| {
                                        let target = &items[i];
                                        !target.waits
                                            && target.old.is_some_and(|gone| {
                                                before.get(&f.name) == Some(&Value::Ref(gone))
                                            })
                                    })
                                }) {
                                    before.remove(&f.name);
                                    hidden = true;
                                }
                            }
                        }
                    }
                    // What a trigger put in a field while the kernel applied is no edit. A write
                    // to a set sends it whole, and of such a field sends what was received. A
                    // stamp left as a trigger put it dates no choice of the user's: one made since
                    // was made then, no earlier than the stamp, and takes both with it.
                    if let (Some(row), Some(after)) = (&item.row, &mut after) {
                        let strays: Vec<&str> = image::strays(&m.image, row)
                            .filter(|f| !key_fields(c).iter().any(|k| k == f))
                            .collect();
                        // A row a trigger made is stamped 0 by the kernel, not by the application,
                        // which dates none of what the user chooses for it since either.
                        let unclaimed: Vec<&str> = c
                            .fields
                            .iter()
                            .filter_map(|f| f.stamp.as_deref())
                            .filter(|s| !strays.contains(s))
                            .filter(|s| {
                                let zero = Some(&Value::Int(0));
                                item.at > 0 && before.get(*s) == zero && after.get(*s) == zero
                            })
                            .collect();
                        if !strays.is_empty() || !unclaimed.is_empty() {
                            let Ok(t) = session.target(&name, gid) else {
                                items[i].waits = true;
                                continue;
                            };
                            let members = if t.live.is_empty() {
                                &t.members
                            } else {
                                &t.live
                            };
                            let held = |f: &str| {
                                let facts = &facts.facts;
                                facts.register(&self.schema, &name, members, f)
                            };
                            for f in &strays {
                                let held = held(f)?.map_or(Value::Null, |(v, _)| v);
                                before.insert(f.to_string(), held.clone());
                                after.insert(f.to_string(), held);
                            }
                            let choosing = |stamp: &str| {
                                let by = |f: &&Field| f.stamp.as_deref() == Some(stamp);
                                let of =
                                    |r: &Row, f: &str| r.get(f).cloned().unwrap_or(Value::Null);
                                let differ = |f: &str| !same(&of(&before, f), &of(after, f));
                                let moved = key_fields(c).iter().any(|k| differ(k));
                                let mut dated = c.fields.iter().filter(by);
                                dated.any(|f| moved || differ(&f.name))
                            };
                            let mut chosen: Vec<&str> =
                                strays.into_iter().filter(|f| choosing(f)).collect();
                            for f in unclaimed.into_iter().filter(|f| choosing(f)) {
                                // The clock no write has but that of a row a trigger made.
                                if held(f)?.is_some_and(|(_, k)| (k.wall_ms, k.counter) == (0, 0)) {
                                    chosen.push(f);
                                }
                            }
                            for f in chosen {
                                let stamp = stamp_of(row.get(f)).max(stamp_of(after.get(f)));
                                let at = stamp.max(Some(item.at));
                                after.insert(f.to_string(), at.map_or(Value::Null, Value::Int));
                            }
                        }
                    }
                    if let Some(after) = &mut after
                        && cx.long.as_ref().is_some_and(|long| !long.is_empty())
                    {
                        let Ok(t) = session.target(&name, gid) else {
                            items[i].waits = true;
                            continue;
                        };
                        let long = cx.long.as_deref().unwrap_or_default();
                        if let Some(k) =
                            self.beside_long(&facts, long, c, &t, Some(&mut before), after, false)?
                        {
                            cx.too_large.push(waits_for(k, &item.key, limit));
                            items[i].waits = true;
                            continue;
                        }
                    }
                    let found = plan::edits(&self.schema, &name, Some(&before), after.as_ref());
                    stood = Some(before);
                    found
                }
                _ => {
                    let mut found = Vec::new();
                    if item.old.is_some() {
                        found.push(FieldEdit::Deleted);
                    }
                    if let (Some(&from), Some(after)) = (moved.get(&i), &mut after)
                        && let Some(m) = &items[from].mapped
                    {
                        let mut before = self.image_gids(db, c, &m.image)?;
                        let Ok(t) = session.target(&name, m.gid) else {
                            items[i].waits = true;
                            continue;
                        };
                        let long = cx.long.as_deref().unwrap_or_default();
                        self.beside_long(&facts, long, c, &t, Some(&mut before), after, true)?;
                    }
                    if let (Some(gid), Some(after)) = (item.new, &mut after)
                        && !item.made
                        && item.chosen.is_none()
                        && cx.long.as_ref().is_some_and(|long| !long.is_empty())
                    {
                        // A row made anew for a record that is shown clears what it leaves out,
                        // which here it may never have shown.
                        let Ok(t) = session.target(&name, gid) else {
                            items[i].waits = true;
                            continue;
                        };
                        let long = cx.long.as_deref().unwrap_or_default();
                        if !t.live.is_empty()
                            && let Some(k) =
                                self.beside_long(&facts, long, c, &t, None, after, true)?
                        {
                            cx.too_large.push(waits_for(k, &item.key, limit));
                            items[i].waits = true;
                            continue;
                        }
                    }
                    if item.new.is_some() {
                        found.extend(plan::edits(&self.schema, &name, None, after.as_ref()));
                    }
                    found
                }
            };
            if let Some(too) = self.too_large_of(&name, &item.key, &found, max) {
                cx.too_large.push(too);
                items[i].waits = true;
                continue;
            }
            // An upgrade may have found these values before the application
            // edited the row. Keep the original clocks for untouched fields.
            // The planner expands an edit to a set to all its fields, so one
            // edit replaces that set's pending write whole.
            if let (Some(gid), Some(m)) = (item.keeps, &item.mapped)
                && image::deferred(&m.image).next().is_some()
            {
                let mut pending: BTreeMap<Hlc, Vec<FieldEdit>> = BTreeMap::new();
                for f in &c.fields {
                    if !found
                        .iter()
                        .any(|e| matches!(e, FieldEdit::Set(field, _) if *field == f.name))
                        && let Some((value, clock)) = image::pending(&m.image, &f.name)?
                    {
                        pending
                            .entry(clock)
                            .or_default()
                            .push(FieldEdit::Set(f.name.clone(), value));
                    }
                }
                for edits in pending.values() {
                    if let Some(too) = self.too_large_of(&name, &item.key, edits, max) {
                        cx.too_large.push(too);
                        items[i].waits = true;
                        continue 'rows;
                    }
                }
                let Ok(target) = session.target(&name, gid) else {
                    items[i].waits = true;
                    continue;
                };
                for (clock, edits) in pending {
                    let recorded =
                        plan::record(&self.schema, &name, &edits, Some(&target), None, clock);
                    written.extend(grouped(&mut session, &recorded, changes.len()));
                    // What came of a register is no one's here, though another may since have
                    // taken its place there.
                    for ch in recorded
                        .iter()
                        .filter(|ch| !image::held(&m.image, &ch.field))
                    {
                        self.remember_found(cx, &facts, &mut session, &item.key, ch)?;
                    }
                    changes.extend(recorded);
                }
                touched.insert((name.clone(), gid));
            }
            if let (Some(_), Some(m), Some(row)) = (item.keeps, &item.mapped, &item.row) {
                for f in image::gave(&m.image) {
                    let value = self.shared(db, c, f, row.get(f).unwrap_or(&Value::Null))?;
                    let sends = |e: &FieldEdit| matches!(e, FieldEdit::Set(g, v) if g == f && same(v, &value));
                    if found.iter().any(sends) {
                        sent.insert((i, f.to_string()));
                    }
                }
            }
            if !found.is_empty() {
                let entity = item.keeps.or(item.old);
                let old = match entity {
                    Some(g) => match session.target(&name, g) {
                        Ok(mut t) => {
                            if t.members.len() > 1 && found.contains(&FieldEdit::Deleted) {
                                self.spare_waiting(db, item.idx, &item.key, &mut t)?;
                            }
                            Some(t)
                        }
                        Err(_) => {
                            items[i].waits = true;
                            continue;
                        }
                    },
                    None => None,
                };
                let new = match item.new {
                    Some(gid) => Some(NewEntity {
                        gid,
                        known: facts.claims_of(gid)?.iter().any(|k| k.collection == name),
                    }),
                    None => None,
                };
                // Recreating a known entity also clears fields omitted from the
                // edits. A whole set of these NULLs may be too large on its own.
                // Ask the planner for them before advancing the clock.
                if max.is_some()
                    && !item.made
                    && item.chosen.is_none()
                    && new.is_some_and(|n| n.known)
                {
                    let resets: Vec<_> =
                        plan::record(&self.schema, &name, &found, None, new, Hlc::zero(cx.node))
                            .into_iter()
                            .filter(|ch| ch.value == Value::Null)
                            .map(|ch| FieldEdit::Set(ch.field, Value::Null))
                            .collect();
                    if let Some(too) = self.too_large_of(&name, &item.key, &resets, max) {
                        cx.too_large.push(too);
                        items[i].waits = true;
                        continue;
                    }
                }
                let clock = if item.made {
                    // Older than any a row found takes.
                    Hlc::zero(cx.node)
                } else if let Some(seq) = item.recorded {
                    Hlc {
                        wall_ms: 0,
                        counter: seq,
                        node: cx.node,
                    }
                } else if let Some(clock) = placed {
                    clock
                } else if item.seq == 0 {
                    cx.adoption_clock()?
                } else {
                    cx.clock.tick(u64::try_from(item.at).unwrap_or(0))
                };
                let shared = |row: &Row| self.shared_record(item.idx, row);
                let shared = item.row.as_ref().is_some_and(shared);
                // Of a row a trigger made, what the user changed goes as an edit of a record shown
                // here, and brings back one that is not; the rest is no one's.
                let mut shown = None;
                let mut recorded = Vec::new();
                if let (Some(chosen), Some(new), Some(row)) = (&item.chosen, new, &mut after) {
                    if new.known {
                        let Ok(t) = session.target(&name, new.gid) else {
                            items[i].waits = true;
                            continue;
                        };
                        shown = Some(t).filter(|t| !t.live.is_empty());
                    }
                    // A stamp the user left alone is the trigger's, and dates no choice.
                    let mut chosen = chosen.clone();
                    for f in &c.fields {
                        if let Some(stamp) = &f.stamp
                            && chosen.contains(&f.name)
                            && !chosen.contains(stamp)
                        {
                            row.insert(stamp.clone(), Value::Int(item.at));
                            chosen.insert(stamp.clone());
                        }
                    }
                    let theirs = |e: &FieldEdit| match e {
                        FieldEdit::Set(f, _) => chosen.contains(f),
                        FieldEdit::Created | FieldEdit::Deleted => false,
                    };
                    let rest: Vec<_> = found.iter().filter(|e| !theirs(e)).cloned().collect();
                    let least = Hlc::zero(cx.node);
                    let mut rest = plan::record(&self.schema, &name, &rest, None, Some(new), least);
                    let held = rest.clone();
                    unclaimed(db, c, (new.known, shared), &mut rest)?;
                    if shared && !new.known {
                        own.insert(i, self.only_here(item, held, &rest));
                    }
                    let whole = shown.is_none();
                    let mut edits: Vec<_> =
                        whole.then_some(FieldEdit::Created).into_iter().collect();
                    let sent = |f: &&Field| {
                        chosen.contains(&f.name) || whole && key_fields(c).contains(&f.name)
                    };
                    edits.extend(c.fields.iter().filter(sent).map(|f| {
                        let value = row.get(&f.name).cloned().unwrap_or(Value::Null);
                        FieldEdit::Set(f.name.clone(), value)
                    }));
                    // Not known, so that no field the user left alone is cleared.
                    let entity = whole.then_some(NewEntity {
                        gid: new.gid,
                        known: false,
                    });
                    let mut edits =
                        plan::record(&self.schema, &name, &edits, shown.as_ref(), entity, clock);
                    let written = u64::try_from(item.at).unwrap_or(0);
                    self.date_by_stamps(cx, c, row, written, &mut edits)?;
                    rest.retain(|ch| edits.iter().all(|e| e.field != ch.field));
                    recorded.extend(rest);
                    recorded.extend(edits);
                } else {
                    recorded = plan::record(&self.schema, &name, &found, old.as_ref(), new, clock);
                }
                if item.chosen.is_some() {
                    // Dated above, each part as it is.
                } else if item.made {
                    let known = new.is_some_and(|n| n.known);
                    let held = recorded.clone();
                    unclaimed(db, c, (known, shared), &mut recorded)?;
                    if shared && !known {
                        own.insert(i, self.only_here(item, held, &recorded));
                    }
                } else if let Some(row) = &after {
                    let written = u64::try_from(item.at).unwrap_or(0);
                    self.date_by_stamps(cx, c, row, written, &mut recorded)?;
                }
                if let Some(t) = shown.as_ref().or(old.as_ref())
                    && t.members.len() > 1
                    && (shown.is_some() || !found.contains(&FieldEdit::Created))
                {
                    let writer = t.live.first().copied().unwrap_or(t.canonical);
                    let at = changes.len();
                    written.push((at..at + recorded.len(), name.clone(), writer));
                }
                self.saw_collected(cx, &item.key, &recorded);
                // Another replica may have made the record too, whose text and this one's then
                // meet with neither told of the other, so a new row's values are remembered as an
                // edit's are: they replaced nothing, or what the record held before it was
                // removed. So are a found row's, which any other's take the place of. What a
                // trigger put in a row is no one's.
                let made = item.new.filter(|_| item.keeps.is_none() && shown.is_none());
                let replaced = match (made, &old) {
                    _ if shown.is_some() => shown,
                    (None, Some(t)) if item.keeps.is_some() => Some(t.clone()),
                    (Some(gid), _) if new.is_some_and(|n| n.known) => {
                        session.target(&name, gid).ok()
                    }
                    _ => None,
                };
                for ch in &recorded {
                    if made.is_none() && replaced.is_none()
                        || !c.remembers_edits(&ch.field)
                        || made.is_some_and(|gid| ch.gid != gid || no_ones(&ch.clock))
                    {
                        continue;
                    }
                    let (gid, base, beside) = match &replaced {
                        Some(t) => {
                            let members = if t.live.is_empty() {
                                &t.members
                            } else {
                                &t.live
                            };
                            let (gid, beside) = base_holder(db, &name, &ch.field, t)?;
                            let base =
                                facts
                                    .facts
                                    .register(&self.schema, &name, members, &ch.field)?;
                            // A value from elsewhere the row never showed came while the row or
                            // its write waited. One it showed until this replica's own took its
                            // place there is kept as a pin.
                            if !t.live.is_empty()
                                && let Some(shown) =
                                    self.shown_before(db, item, &stood, &ch.field)?
                                // Found there, and sent as it was, it replaced nothing.
                                && let shown = shown.filter(|v| {
                                    !sent.contains(&(i, ch.field.clone())) || !same(v, &ch.value)
                                })
                                && let Some(gave_way) = self.met_unseen(cx, ch, gid, &base, shown)
                                && !pinned(db, &name, &item.key, &ch.field)?
                            {
                                let remote_won = gave_way.remote_won;
                                cx.overwritten.push(gave_way);
                                if remote_won {
                                    continue;
                                }
                            }
                            (gid, base, beside)
                        }
                        None => (ch.gid, None, Vec::new()),
                    };
                    cx.bases.push(Base {
                        collection: name.clone(),
                        gid,
                        beside,
                        key: item.key.clone(),
                        base,
                        change: ch.clone(),
                    });
                }
                changes.extend(recorded);
                if let Some(g) = entity {
                    touched.insert((name.clone(), g));
                }
                if let Some(g) = item.new {
                    touched.insert((name.clone(), g));
                }
            } else if hidden && let Some(g) = item.keeps {
                // A reference cleared with its target's deletion shows what the merge holds, which
                // may be a move this row was yet to show.
                //
                // A local id naming no row reads as NULL, so there may be no edit to send.
                // Reconcile it anyway: leaving that id in the row and its image would make
                // both name a new entity if the id were taken again.
                touched.insert((name, g));
            }
            done.push(i);
        }
        db.check()?;
        drop(session);
        let mut decided = self.write_to_the_living(
            cx,
            &facts,
            &mut changes,
            written,
            bases,
            through.is_some(),
            earlier,
        );
        let (moved, read) = self.rehomed(&facts, &changes, false);
        if through.is_some() && !moved.is_empty() {
            decided.extend(read);
        }
        changes.extend(moved);
        if let Some(place) = through
            && let Some(past) = self.parting_beyond(db, &decided, place)?
        {
            return Ok(Edits::Beyond(past));
        }
        self.wait_behind(cx, &items, &index);

        // Whether any row is pinned, asked before the first row whose pins would go.
        let mut pinned = None;
        let mut any_pinned = || -> Result<bool> {
            match pinned {
                Some(any) => Ok(any),
                None => Ok(*pinned.insert(tables::any_pinned(db)?)),
            }
        };
        for i in done {
            let item = &items[i];
            let c = self.collection(item.idx);
            let at = [Value::Text(c.name.clone()), Value::Text(item.key.clone())];
            match (&item.row, item.keeps.or(item.new)) {
                (Some(row), Some(gid)) => {
                    if let (Some(_), Some(m)) = (item.keeps, item.mapped.as_ref()) {
                        for f in &c.fields {
                            let held = m.image.get(&f.name).unwrap_or(&Value::Null);
                            if !same(held, row.get(&f.name).unwrap_or(&Value::Null))
                                && any_pinned()?
                            {
                                self.unpin(cx, &c.name, &item.key, Some(&f.name))?;
                            }
                        }
                    } else if any_pinned()? {
                        self.unpin(cx, &c.name, &item.key, None)?;
                    }
                    let local = match c.key {
                        Key::Minted { .. } => local_of(&item.key).map_or(Value::Null, Value::Int),
                        Key::Natural { .. } => Value::Null,
                    };
                    let mut image = row.clone();
                    if let (Some(_), Some(m)) = (item.keeps, item.mapped.as_ref()) {
                        for f in image::strays(&m.image, row) {
                            image::mark_stray(&mut image, f);
                        }
                    }
                    if let (Some(_), Some(m)) = (item.keeps, item.mapped.as_ref()) {
                        for f in image::gave(&m.image) {
                            let of = |r: &Row| r.get(f).cloned().unwrap_or(Value::Null);
                            if same(&of(&m.image), &of(row)) && !sent.contains(&(i, f.to_string()))
                            {
                                image::keep_gave(&mut image, &m.image, f);
                            }
                        }
                    }
                    for (f, _) in own.get(&i).into_iter().flatten() {
                        if !item.was.as_ref().is_some_and(|was| image::kept(was, f)) {
                            image::mark_stray(&mut image, f);
                        }
                    }
                    // A row a merge gave up stays given up.
                    let doomed =
                        item.keeps.is_some() && item.mapped.as_ref().is_some_and(|m| m.doomed);
                    db.exec(
                        "INSERT OR REPLACE INTO main.fongo_ids (collection, key, gid, local, image, doomed)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                        &[
                            at[0].clone(),
                            at[1].clone(),
                            Value::Ref(gid),
                            local,
                            Value::Blob(image::encode(&image)),
                            Value::Int(i64::from(doomed)),
                        ],
                    )?;
                }
                _ => {
                    db.exec(
                        "DELETE FROM main.fongo_ids WHERE collection = ?1 AND key = ?2",
                        &at,
                    )?;
                    if any_pinned()? {
                        self.unpin(cx, &c.name, &item.key, None)?;
                    }
                }
            }
            if item.recorded.is_some() {
                // Pieced, adopted, while others are still to adopt: rows they name name it so.
                db.exec(
                    "UPDATE main.fongo_found SET batch = -1 WHERE collection = ?1 AND key = ?2",
                    &at,
                )?;
            } else if !item.found {
                db.exec(
                    "DELETE FROM main.fongo_dirty WHERE collection = ?1 AND key = ?2",
                    &at,
                )?;
            }
            if item.was.is_some() {
                forget_made(db, &c.name, &item.key)?;
            }
            for (field, value) in own.get(&i).into_iter().flatten() {
                keep_own(db, &c.name, &item.key, field, value)?;
            }
        }
        // A found row that cannot be adopted yet is left marked, as a whole install leaves it.
        for item in items.iter().filter(|i| i.waits && i.recorded.is_some()) {
            let at = [
                Value::Text(self.collection(item.idx).name.clone()),
                Value::Text(item.key.clone()),
            ];
            db.exec(
                "DELETE FROM main.fongo_found WHERE collection = ?1 AND key = ?2",
                &at,
            )?;
            if item.made {
                let name = &self.collection(item.idx).name;
                mark_made(db, name, &item.key)?;
                if let Some(row) = &item.row {
                    keep_made(db, name, &item.key, row)?;
                }
                continue;
            }
            db.exec(
                "INSERT OR IGNORE INTO main.fongo_dirty (collection, key, at, seq) VALUES (?1, ?2, 0, 0)",
                &at,
            )?;
        }
        for item in items.iter().filter(|i| i.waits && i.found) {
            if item.made {
                // What is kept of it stays, or is kept from now on.
                let name = &self.collection(item.idx).name;
                mark_made(db, name, &item.key)?;
                if let (None, Some(row)) = (&item.was, &item.row) {
                    keep_made(db, name, &item.key, row)?;
                }
                continue;
            }
            db.exec(
                "INSERT OR IGNORE INTO main.fongo_dirty (collection, key, at, seq) VALUES (?1, ?2, ?3, ?4)",
                &[
                    Value::Text(self.collection(item.idx).name.clone()),
                    Value::Text(item.key.clone()),
                    Value::Int(item.at),
                    Value::Int(item.seq),
                ],
            )?;
        }

        let collected = items
            .iter()
            .filter(|i| !i.waits && !i.found && i.recorded.is_none())
            .count();
        let before = if earlier { last_sent(db)? } else { 0 };
        let mut set = match self.merge_unless(cx, &changes, true, through, facts)? {
            Ok(set) => set,
            Err(past) => return Ok(Edits::Beyond(past)),
        };
        if earlier {
            // They come first in `changes`.
            not_work(db, before, cx.recorded.len())?;
            cx.recorded.clear();
        }
        set.extend(touched);
        self.remember_bases(cx)?;
        Ok(Edits::Recorded(set, collected))
    }

    /// What the row of `item`, which a trigger made, is left the only one to hold: what [`unclaimed`]
    /// took of `held` to leave `sent`, where the user gave the row the identity it has. Whether
    /// another replica has a record of that identity is not known here. If one has, a greatest value
    /// sent could win over its own; if none has, nothing else holds it. So too of any such row what
    /// the user wrote and kept on resuming, which goes as no one's, as the identity may.
    fn only_here(&self, item: &Item, held: Vec<Change>, sent: &[Change]) -> Vec<(String, Value)> {
        let Some(was) = &item.was else {
            return Vec::new();
        };
        let mut found = was.clone();
        found.retain(|f, _| !image::kept(was, f));
        let given = !self.shared_record(item.idx, &found);
        held.into_iter()
            .filter(|ch| ch.value != Value::Null && sent.iter().all(|s| s.field != ch.field))
            .filter(|ch| given || image::kept(was, &ch.field))
            .map(|ch| (ch.field, ch.value))
            .collect()
    }

    /// [`Replica::remember_found`] of each change an install recorded.
    fn remember_recorded(&self, cx: &mut Ctx, facts: &Remembered<'_>) -> Result<()> {
        let ev = self.evaluator();
        let mut session = ev.session(facts);
        let recorded = std::mem::take(&mut cx.recorded);
        for ch in &recorded {
            self.remember_found(cx, facts, &mut session, "", ch)?;
        }
        cx.recorded = recorded;
        Ok(())
    }

    /// Notes the value `ch` records that an install found in a field declared since its row was
    /// collected, as a found row's is, or where another's value already takes its place, that it
    /// gave way. A few statements where the field reports conflicts, and none otherwise.
    fn remember_found<S: Source>(
        &self,
        cx: &mut Ctx,
        facts: &Remembered<'_>,
        session: &mut fongo_sync_core::eval::Session<'_, S>,
        key: &str,
        ch: &Change,
    ) -> Result<()> {
        let remembers = |i| self.collection(i).remembers_edits(&ch.field);
        if no_ones(&ch.clock)
            || ch.value == Value::Null
            || !self.registry.index(&ch.collection).is_some_and(remembers)
        {
            return Ok(());
        }
        let Ok(t) = session.target(&ch.collection, ch.gid) else {
            return Ok(());
        };
        let members = if t.live.is_empty() {
            &t.members
        } else {
            &t.live
        };
        let held = facts
            .facts
            .register(&self.schema, &ch.collection, members, &ch.field)?;
        // A set drawn anew is recorded again, past its latest write, with what is held already,
        // which is no edit; what is not held was found.
        if ch.clock.wall_ms != 0 && held.as_ref().is_some_and(|(v, _)| same(v, &ch.value)) {
            return Ok(());
        }
        let mut base = None;
        if let Some(gave_way) = self.met_unseen(cx, ch, t.canonical, &held, None)
            && !t.live.is_empty()
        {
            let remote_won = gave_way.remote_won;
            cx.overwritten.push(gave_way);
            if remote_won {
                return Ok(());
            }
            // Reported here, and not again when it is brought again.
            base = held;
        }
        cx.bases.push(Base {
            collection: ch.collection.clone(),
            gid: t.canonical,
            beside: Vec::new(),
            key: key.into(),
            base,
            change: ch.clone(),
        });
        Ok(())
    }

    /// The two values where `ch`, a write to a field that reports conflicts, meets another from
    /// elsewhere, `held`, that its row never showed: nobody chose between them. The row showed
    /// `shown` before the write.
    pub(crate) fn met_unseen(
        &self,
        cx: &Ctx,
        ch: &Change,
        gid: Gid,
        held: &Option<(Value, Hlc)>,
        shown: Option<Value>,
    ) -> Option<Overwritten> {
        let (theirs, at) = held.as_ref()?;
        let c = self.collection(self.registry.index(&ch.collection)?);
        let reports = |f: &Field| f.name == ch.field && f.reports_conflicts;
        if !c.fields.iter().any(reports)
            || at.node == cx.node
            || no_ones(at)
            || same(theirs, &ch.value)
            || shown.as_ref().is_some_and(|v| same(v, theirs))
        {
            return None;
        }
        // Such a field merges by clock.
        let remote_won = wins(Strategy::Lww, Some((&ch.value, &ch.clock)), theirs, at);
        // Of a field cleared elsewhere no text gives way here.
        if *theirs == Value::Null && !remote_won {
            return None;
        }
        Some(Overwritten {
            collection: ch.collection.clone(),
            gid,
            field: ch.field.clone(),
            base: shown,
            local: ch.value.clone(),
            remote: theirs.clone(),
            remote_won,
            clock: *at,
            members: Vec::new(),
        })
    }

    /// What `field` of the row of `item` showed before its write: `Some(None)` where it stood for
    /// no entity, and `None` where it is not known. `stood` is what a row that keeps its entity
    /// showed.
    fn shown_before(
        &self,
        db: &Db,
        item: &Item,
        stood: &Option<Row>,
        field: &str,
    ) -> Result<Option<Option<Value>>> {
        if let Some(stood) = stood {
            return Ok(image::shown(stood, field).map(|v| Some(v.clone())));
        }
        match &item.mapped {
            // Removed and made again.
            Some(m) if item.old.is_some() && item.old == item.new => {
                let shown = self.image_gids(db, self.collection(item.idx), &m.image)?;
                Ok(image::shown(&shown, field).map(|v| Some(v.clone())))
            }
            _ => Ok(Some(None)),
        }
    }

    /// How far a prefix of the marked rows that takes at least the first `rows` of them, and
    /// reaches `to` if given, must reach so that collecting it reads no marked row past it: the
    /// rows `collect_edits` would find it needs, found without collecting anything. Each marked
    /// row is looked at once. `None` when that is every row.
    pub(crate) fn closed(&self, db: &Db, to: Option<Place>, rows: usize) -> Result<Option<Place>> {
        let mut to = to;
        let mut taken = 0usize;
        let mut after: Option<Place> = None;
        // Read in order, in chunks that double, so a prefix that grows far is read in few scans.
        let mut chunk = 256i64;
        loop {
            let marked = match &after {
                None => db.query(
                    "SELECT collection, CAST(key AS BLOB), seq, gone, cleared IS seq FROM main.fongo_dirty
                      ORDER BY seq, collection, key LIMIT ?1",
                    &[Value::Int(chunk)],
                )?,
                Some(after) => db.query(
                    "SELECT collection, CAST(key AS BLOB), seq, gone, cleared IS seq FROM main.fongo_dirty
                      WHERE (seq, collection, key) > (?1, ?2, ?3)
                      ORDER BY seq, collection, key LIMIT ?4",
                    &[
                        Value::Int(after.0),
                        Value::Text(after.1.clone()),
                        Value::Text(after.2.clone()),
                        Value::Int(chunk),
                    ],
                )?,
            };
            // A mark whose key is not UTF-8 is no place to read on from: it is passed over,
            // and read again with the next chunk, which is longer.
            let whole = i64::try_from(marked.len()).unwrap_or(i64::MAX) == chunk;
            let mut placed = false;
            chunk = chunk.saturating_mul(2);
            for r in &marked {
                let name = as_text(&r[0])?.to_string();
                let Ok(key) = std::str::from_utf8(as_blob(&r[1])?).map(str::to_string) else {
                    continue;
                };
                placed = true;
                let (seq, gone) = (as_int(&r[2])?, as_int(&r[3])? > 0);
                let place = (seq, name.clone(), key.clone());
                taken += 1;
                if taken <= rows && to.as_ref().is_none_or(|to| *to < place) {
                    to = Some(place.clone());
                }
                let Some(edge) = to.clone() else {
                    continue;
                };
                // A prefix ends between two numbers of writes: rows that share one are in no
                // order of writing, so a step there could take a row without one written before it.
                if place.0 > edge.0 {
                    return Ok(Some(edge));
                }
                let mut to_now = edge.max(place.clone());
                after = Some(place);
                'row: {
                    let Some(idx) = self.registry.index(&name) else {
                        break 'row;
                    };
                    let c = self.collection(idx);
                    let Some(row) = read_row(db, c, &key)? else {
                        break 'row;
                    };
                    self.named_past(db, idx, &row, &mut to_now)?;
                    if as_int(&r[4])? != 0
                        && let Some(m) = mapping(db, &c.name, &key)?
                    {
                        for (t, key) in self.let_go(c, &m.image, &row) {
                            if let Some(place) = self.deletion_of(db, t, key)? {
                                to_now = to_now.max(place);
                            }
                        }
                    }
                    let remade = gone
                        && matches!(c.key, Key::Minted { .. })
                        && mapping(db, &c.name, &key)?.is_some_and(|m| !m.doomed);
                    let Some(local) = local_of(&key).filter(|_| remade) else {
                        break 'row;
                    };
                    for (referrer, field) in self.referring(idx) {
                        let rc = self.collection(referrer);
                        for k in tables::rows_naming(db, rc, &field, local)? {
                            match marked_at(db, &rc.name, &k)? {
                                Some((seq, _)) => to_now = to_now.max((seq, rc.name.clone(), k)),
                                None => {
                                    if let Some(found) = read_row(db, rc, &k)? {
                                        self.named_past(db, referrer, &found, &mut to_now)?;
                                    }
                                }
                            }
                        }
                    }
                }
                to = Some(to_now);
            }
            if !placed && !whole {
                return Ok(None);
            }
        }
    }

    /// The row, by collection and key, that field `f` named in `image` and that `row` holds NULL
    /// for instead, where `f` is a reference that goes NULL with its target.
    fn clears(&self, c: &Collection, f: &Field, image: &Row, row: &Row) -> Option<(usize, String)> {
        let Kind::Ref {
            collection,
            owned: false,
        } = &f.kind
        else {
            return None;
        };
        match (image.get(&f.name), row.get(&f.name)) {
            (Some(Value::Int(local)), None | Some(Value::Null)) => {
                debug_assert!(!key_fields(c).contains(&f.name));
                Some((self.registry.index(collection)?, minted_key(*local)))
            }
            _ => None,
        }
    }

    /// Every row [`Replica::clears`] finds for a field of `c`.
    fn let_go(&self, c: &Collection, image: &Row, row: &Row) -> Vec<(usize, String)> {
        c.fields
            .iter()
            .filter_map(|f| self.clears(c, f, image, row))
            .collect()
    }

    /// Where the row of collection `t` at `key` is marked, if it is marked as gone from there.
    fn deletion_of(&self, db: &Db, t: usize, key: String) -> Result<Option<Place>> {
        let name = &self.collection(t).name;
        Ok(marked_at(db, name, &key)?
            .filter(|(_, gone)| *gone)
            .map(|(seq, _)| (seq, name.clone(), key)))
    }

    /// Raises `to` to each marked row past it that `row`, of collection `idx`, names and that
    /// collecting could give another entity: one new, made again, or removed.
    fn named_past(&self, db: &Db, idx: usize, row: &Row, to: &mut Place) -> Result<()> {
        let c = self.collection(idx);
        for f in &c.fields {
            let (Some(t), Some(Value::Int(local))) = (self.target_of(c, &f.name), row.get(&f.name))
            else {
                continue;
            };
            let tc = self.collection(t);
            let key = minted_key(*local);
            let Some((seq, gone)) = marked_at(db, &tc.name, &key)? else {
                continue;
            };
            let place = (seq, tc.name.clone(), key);
            if place <= *to {
                continue;
            }
            if gone
                || mapping(db, &tc.name, &place.2)?.is_none()
                || read_row(db, tc, &place.2)?.is_none()
            {
                *to = place;
            }
        }
        Ok(())
    }

    /// Merges the writes an install recorded for rows it adopted fields or sets of that no
    /// collect took, each moved to a member live as the facts stand now.
    pub(crate) fn merge_recorded(&self, cx: &mut Ctx) -> Result<BTreeSet<(String, Gid)>> {
        let mut changes = std::mem::take(&mut cx.recorded);
        if changes.is_empty() {
            return Ok(BTreeSet::new());
        }
        let facts = Remembered::new(cx.db);
        let ev = self.evaluator();
        let written = grouped(&mut ev.session(&facts), &changes, 0);
        let bases = cx.bases.len();
        cx.recorded = changes;
        self.remember_recorded(cx, &facts)?;
        changes = std::mem::take(&mut cx.recorded);
        self.write_to_the_living(cx, &facts, &mut changes, written, bases, false, true);
        drop(facts);
        let before = last_sent(cx.db)?;
        let set = self.merge(cx, &changes, true)?;
        self.remember_bases(cx)?;
        not_work(cx.db, before, changes.len())?;
        Ok(set)
    }

    /// Whether a change can leave members dead: a deletion, or a write to an owner field.
    pub(crate) fn kills(&self, change: &Change) -> bool {
        change.field == DELETED && change.value == Value::Int(1) || self.owns(change)
    }

    /// Whether a change writes an owner field.
    fn owns(&self, change: &Change) -> bool {
        self.schema.collection(&change.collection).is_some_and(|c| {
            c.fields
                .iter()
                .any(|f| f.name == change.field && matches!(f.kind, FieldKind::Owner(_)))
        })
    }

    /// Whether a change writes a field of an identity or a natural key.
    fn keyed(&self, change: &Change) -> bool {
        self.schema.collection(&change.collection).is_some_and(|c| {
            c.identity_keys
                .iter()
                .any(|set| set.contains(&change.field))
                || matches!(&c.identity, Identity::Natural(key) if key.contains(&change.field))
        })
    }

    /// Whether a change can make a member live or move one into another group: a write of
    /// `$deleted`, which every new row carries, or of `$alias`, or of a field of an identity or a
    /// natural key. A write to an owner field is one that [`Replica::kills`] answers.
    fn revives(&self, change: &Change) -> bool {
        change.field == DELETED || change.field == ALIAS || self.keyed(change)
    }

    /// Whether move-on-death looks at a batch for `change`: one that can kill a member, make one
    /// live or move one into another group, unless it writes `$deleted` or an owner field, of no
    /// identity or natural key, of an entity the facts hold nothing of. Such an entity held no
    /// write to move, is in no group but its own, and owns nothing whose life it could change.
    /// `unheard` keeps, by gid, whether the facts hold nothing of an entity.
    fn may_move(
        &self,
        facts: &impl Source,
        change: &Change,
        unheard: &mut BTreeMap<Gid, bool>,
    ) -> bool {
        if !(self.kills(change) || self.revives(change)) {
            return false;
        }
        if !(change.field == DELETED || self.owns(change)) || self.keyed(change) {
            return true;
        }
        !*unheard
            .entry(change.gid)
            .or_insert_with(|| self.unheard_of(facts, change.gid))
    }

    /// Whether the facts hold nothing of `gid`: no claim, no alias, and no entry of an owner
    /// field naming it.
    fn unheard_of(&self, facts: &impl Source, gid: Gid) -> bool {
        let named = Value::Ref(gid);
        facts.claims(gid).is_empty()
            && facts.aliases(gid).is_empty()
            && self.schema.collections.iter().all(|c| {
                c.fields
                    .iter()
                    .filter(|f| matches!(f.kind, FieldKind::Owner(_)))
                    .all(|f| {
                        facts
                            .holding(&c.name, &[(f.name.as_str(), &named)])
                            .is_empty()
                    })
            })
    }

    /// A plain incoming edit may reach a member after its owner died.
    /// A minted member needs an alias touching its gid to have a surviving
    /// twin. Probe both indexes once for the range of candidate gids. For
    /// natural keys the alias can be on a parent anywhere in the database.
    /// New aliases in this batch already trigger `may_move`.
    pub(crate) fn may_lend_late(&self, db: &Db, changes: &[Change]) -> Result<bool> {
        let (mut first, mut last) = (Gid([u8::MAX; 16]), Gid([0; 16]));
        for change in changes {
            let Some(c) = self.schema.collection(&change.collection) else {
                continue;
            };
            if c.stays(&change.field)
                || !c
                    .fields
                    .iter()
                    .any(|f| matches!(f.kind, FieldKind::Owner(_)))
            {
                continue;
            }
            if matches!(c.identity, Identity::Natural(_)) {
                first = Gid([0; 16]);
                last = Gid([u8::MAX; 16]);
                break;
            }
            first = first.min(change.gid);
            last = last.max(change.gid);
        }
        if first > last {
            return Ok(false);
        }
        let aliases = db.query(
            "SELECT 1 FROM main.fongo_alias WHERE a BETWEEN ?1 AND ?2
             UNION ALL SELECT 1 FROM main.fongo_alias WHERE b BETWEEN ?1 AND ?2 LIMIT 1",
            &[Value::Ref(first), Value::Ref(last)],
        )?;
        Ok(!aliases.is_empty())
    }

    /// The writes that keep each group showing what its members killed by their owners held,
    /// each sent with its clock to every member live after `changes`, and the entities whose facts
    /// decided where. Incoming edits may reach a member after it lost its owner
    /// (`late`). Otherwise only changes to membership or liveness need checking
    /// ([`Replica::may_move`]).
    pub(crate) fn rehomed(
        &self,
        facts: &impl Source,
        changes: &[Change],
        late: bool,
    ) -> (Vec<Change>, Vec<(String, Gid)>) {
        let mut unheard = BTreeMap::new();
        if !late
            && !changes
                .iter()
                .any(|ch| self.may_move(facts, ch, &mut unheard))
        {
            return (Vec::new(), Vec::new());
        }
        let rehomed = self.evaluator().rehomed(facts, changes);
        (rehomed.moved, rehomed.read)
    }

    /// Moves the writes of `written` that went to the members of a group, where this step's own
    /// changes leave every one of those members dead, to the smallest member they leave live, so
    /// that the group shows them: a deletion or a move the step records, before or after the
    /// writes, can kill the members live as things stood before it, and with `earlier`, so can
    /// anything merged since some of the writes chose theirs. A write to an owner field goes to
    /// every member and stays. In a bounded step, returns the entities whose facts decided where
    /// the writes went: a row past the step standing for one may leave the member a write went
    /// to dead once it is collected.
    ///
    /// One member takes them, where [`fongo_sync_core::Evaluator::rehomed`] sends a write to every
    /// member live after, because without `earlier` no two members are live after that took none
    /// of the writes. Each write went to every member live before the step, and what a step does
    /// to a group's members either reaches the writer too (an owner write goes to every member),
    /// leaves the writer live (a new row, a change of identity), or deletes the row and its writes
    /// with it (a cascade). With `earlier` there may be several: [`Replica::merge_recorded`], or
    /// the first step of an install, takes writes the install recorded before it merged the
    /// changes brought to the database (`fongo_foreign`), and those may make any number of members
    /// live. There the smallest takes the writes alone; should it die elsewhere before they
    /// arrive, they arrive at a member already dead, as a late write may.
    #[allow(clippy::too_many_arguments)]
    fn write_to_the_living(
        &self,
        cx: &mut Ctx,
        facts: &Remembered<'_>,
        changes: &mut [Change],
        written: Vec<(std::ops::Range<usize>, String, Gid)>,
        bases: usize,
        bounded: bool,
        earlier: bool,
    ) -> BTreeSet<(String, Gid)> {
        let owner = |collection: &str, field: &str| {
            self.schema.collection(collection).is_some_and(|c| {
                c.fields
                    .iter()
                    .any(|f| f.name == field && matches!(f.kind, FieldKind::Owner(_)))
            })
        };
        if written.is_empty() || !bounded && !earlier && !changes.iter().any(|ch| self.kills(ch)) {
            return BTreeSet::new();
        }
        let ev = self.evaluator();
        let overlay = Overlay::new(&self.schema, facts, changes);
        let mut after = ev.session(&overlay);
        let mut moved = Vec::new();
        for (range, collection, writer) in written {
            let Ok(t) = after.target(&collection, writer) else {
                continue;
            };
            let Some(&live) = t.live.first() else {
                continue;
            };
            let went = changes[range.clone()]
                .iter()
                .filter(|ch| ch.field != DELETED && !owner(&ch.collection, &ch.field))
                .any(|ch| t.live.contains(&ch.gid));
            if went || t.live.contains(&writer) {
                continue;
            }
            for k in range {
                let ch = &changes[k];
                if ch.gid == writer && ch.field != DELETED && !owner(&ch.collection, &ch.field) {
                    moved.push((k, live));
                }
            }
        }
        let decided = if bounded {
            after.consulted().into_iter().collect()
        } else {
            BTreeSet::new()
        };
        drop(after);
        for (k, live) in moved {
            for base in cx.bases[bases..].iter_mut() {
                if base.change == changes[k] {
                    base.change.gid = live;
                }
            }
            changes[k].gid = live;
        }
        decided
    }

    /// The latest place past `place` of a marked row standing for one of `entities` that, once
    /// collected, may leave a member of a group dead or move it into or out of a group: a row
    /// removed, moved or gone, or one whose owner fields, or fields of an identity, differ from
    /// its image. Other writes to such a row change no member's life.
    fn parting_beyond(
        &self,
        db: &Db,
        entities: &BTreeSet<(String, Gid)>,
        place: &Place,
    ) -> Result<Option<Place>> {
        let mut beyond: Option<Place> = None;
        for (collection, gid) in entities {
            let Some(idx) = self.registry.index(collection) else {
                continue;
            };
            let c = self.collection(idx);
            for r in db.query(
                "SELECT d.seq, d.key, d.gone FROM main.fongo_ids AS i INDEXED BY fongo_ids_gid
                   JOIN main.fongo_dirty AS d ON d.collection = i.collection AND d.key = i.key
                  WHERE i.collection = ?1 AND i.gid = ?2",
                &[Value::Text(collection.clone()), Value::Ref(*gid)],
            )? {
                let found = (
                    as_int(&r[0])?,
                    collection.clone(),
                    as_text(&r[1])?.to_string(),
                );
                if found <= *place || beyond.as_ref().is_some_and(|b| *b >= found) {
                    continue;
                }
                let parts = as_int(&r[2])? != 0
                    || match (
                        read_row(db, c, &found.2)?,
                        mapping(db, collection, &found.2)?,
                    ) {
                        (Some(row), Some(m)) => c
                            .fields
                            .iter()
                            .filter(|f| {
                                matches!(f.kind, Kind::Ref { owned: true, .. })
                                    || c.identity.iter().any(|set| set.contains(&f.name))
                            })
                            .any(|f| {
                                !same(
                                    m.image.get(&f.name).unwrap_or(&Value::Null),
                                    row.get(&f.name).unwrap_or(&Value::Null),
                                )
                            }),
                        _ => true,
                    };
                if parts {
                    beyond = Some(found);
                }
            }
        }
        Ok(beyond)
    }

    /// Has `after`, a row of `c` that stands for `t` as the user left it, hold what `long` keeps of
    /// each set the user edited, in the fields the user did not: a write to a set records it whole,
    /// and the row holds there what stood before a write to the set that it does not show for want
    /// of one of its values. `before`, the row before the edit, then holds it too. Returns a value
    /// this connection cannot store, for which the edit must wait. A `new` row records every field,
    /// not the sets edited alone; with no `before` it clears each it leaves NULL, so every field is
    /// taken for edited in it.
    ///
    /// What the merge holds of a set by a later clock takes the place of what is kept.
    #[allow(clippy::too_many_arguments)]
    fn beside_long<'k>(
        &self,
        facts: &Remembered<'_>,
        long: &'k [Pieced],
        c: &Collection,
        t: &Target,
        before: Option<&mut Row>,
        after: &mut Row,
        new: bool,
    ) -> Result<Option<&'k Pieced>> {
        let members = if t.live.is_empty() {
            &t.members
        } else {
            &t.live
        };
        let ours: Vec<&Pieced> = long
            .iter()
            .filter(|k| k.collection == c.name && members.contains(&k.gid))
            .collect();
        if ours.is_empty() {
            return Ok(None);
        }
        let mut none = Row::new();
        let before = before.unwrap_or(&mut none);
        let mut writes: Vec<Vec<&String>> =
            c.together.iter().map(|set| set.iter().collect()).collect();
        if new {
            let alone = c.fields.iter().map(|f| &f.name);
            writes.extend(
                alone
                    .filter(|f| c.together_of(f).is_none())
                    .map(|f| vec![f]),
            );
        }
        for write in writes {
            let edited: Vec<&String> = write
                .iter()
                .copied()
                .filter(|f| {
                    let of = |r: &Row| r.get(*f).cloned().unwrap_or(Value::Null);
                    !same(&of(before), &of(after))
                })
                .collect();
            if edited.is_empty() && !new {
                continue;
            }
            let kept = || ours.iter().filter(|k| write.contains(&&k.field));
            let Some(latest) = kept().map(|k| k.clock).max() else {
                continue;
            };
            let mut merged = None;
            for f in &write {
                let held = facts.facts.register(&self.schema, &c.name, members, f)?;
                merged = merged.max(held.map(|(_, clock)| clock));
            }
            if merged > Some(latest) {
                continue;
            }
            for k in kept().filter(|k| k.clock == latest && !edited.contains(&&k.field)) {
                let Some(value) = &k.value else {
                    return Ok(Some(k));
                };
                before.insert(k.field.clone(), value.clone());
                after.insert(k.field.clone(), value.clone());
            }
        }
        Ok(None)
    }

    /// Finds each row of `items` given another key, or made again at its id, since it was
    /// collected, for which `cx` keeps a value the row does not show: a record removed and another
    /// made, which without the value would leave it nowhere. SQLite gives a removed row's id to the
    /// next row made, so one there that shares nothing with it is another, and what is kept goes
    /// with the row removed. Returns where in `items` the removal is by where the row is, one place
    /// for a row made again. Both wait, reported, while this connection cannot store the value, or
    /// the new one waits for another reason or could not be sent with it. A statement for each such
    /// removal whose row `items` lack, and none where nothing is kept.
    fn moved_beside_long<S: Source>(
        &self,
        cx: &mut Ctx,
        facts: &Remembered<'_>,
        session: &mut fongo_sync_core::eval::Session<'_, S>,
        items: &mut [Item],
        names: &mut Names,
    ) -> Result<BTreeMap<usize, usize>> {
        let mut moved = BTreeMap::new();
        let long = cx.long.as_deref().unwrap_or_default();
        if long.is_empty() {
            return Ok(moved);
        }
        let db = cx.db;
        let limit = db.length_limit();
        let max = self.envelope_limit(db)?;
        let arrived = |(i, item): (usize, &Item)| Some(((item.idx, item.from?), i));
        let arrived: BTreeMap<(usize, i64), usize> =
            items.iter().enumerate().filter_map(arrived).collect();
        for from in 0..items.len() {
            let item = &items[from];
            let c = self.collection(item.idx);
            let Some(m) = item.usable().filter(|_| item.gone) else {
                continue;
            };
            let to = match c.key {
                Key::Minted { .. } => from,
                Key::Natural { .. } if item.removed || item.row.is_some() => continue,
                Key::Natural { .. } => match arrived.get(&(item.idx, item.seq)) {
                    Some(&to) => to,
                    None => {
                        for r in db.query(
                            "SELECT seq, key FROM main.fongo_dirty WHERE collection = ?1 AND gone = ?2",
                            &[Value::Text(c.name.clone()), Value::Int(-item.seq)],
                        )? {
                            if names.bounded {
                                let key = as_text(&r[1])?.to_string();
                                names.past((as_int(&r[0])?, c.name.clone(), key));
                            }
                        }
                        continue;
                    }
                },
            };
            let Some(row) = &items[to].row else { continue };
            if to == from && !shares(c, &m.image, row) {
                continue;
            }
            let Ok(t) = session.target(&c.name, m.gid) else {
                items[from].waits = true;
                items[to].waits = true;
                continue;
            };
            // One removed elsewhere took the value with it.
            if t.live.is_empty() {
                continue;
            }
            let (mut before, mut after) = (m.image.clone(), row.clone());
            let lacks =
                self.beside_long(facts, long, c, &t, Some(&mut before), &mut after, true)?;
            let mut holds = lacks.map(|k| waits_for(k, &items[to].key, limit));
            if holds.is_none() {
                if after == *row {
                    continue;
                }
                // A reference takes as much in a change as any entity's id.
                for (f, value) in &mut after {
                    if self.target_of(c, f).is_some() && matches!(value, Value::Int(_)) {
                        *value = Value::Ref(m.gid);
                    }
                }
                let edits = plan::edits(&self.schema, &c.name, None, Some(&after));
                holds = self.too_large_of(&c.name, &items[to].key, &edits, max);
            }
            if let Some(held) = holds {
                let removal = TooLarge {
                    key: items[from].key.clone(),
                    ..held.clone()
                };
                cx.too_large.push(held);
                cx.too_large.push(removal);
                items[from].waits = true;
                items[to].waits = true;
            }
            moved.insert(to, from);
        }
        Ok(moved)
    }

    /// Notes in `cx` each row left waiting because it names, itself or through other waiting
    /// rows, a row held back whole, so that an apply keeps its write as it keeps the held
    /// row's.
    fn wait_behind(&self, cx: &mut Ctx, items: &[Item], index: &BTreeMap<(usize, String), usize>) {
        let mut behind: BTreeSet<usize> = (0..items.len())
            .filter(|&i| {
                items[i].waits && cx.held_whole(&self.collection(items[i].idx).name, &items[i].key)
            })
            .collect();
        if behind.is_empty() {
            return;
        }
        loop {
            let mut changed = false;
            for (i, item) in items.iter().enumerate() {
                if !item.waits || behind.contains(&i) {
                    continue;
                }
                let Some(row) = &item.row else { continue };
                let c = self.collection(item.idx);
                let names_one = c.fields.iter().any(|f| {
                    matches!(
                        (self.target_of(c, &f.name), row.get(&f.name)),
                        (Some(t), Some(Value::Int(k)))
                            if index.get(&(t, minted_key(*k))).is_some_and(|j| behind.contains(j))
                    )
                });
                if names_one {
                    behind.insert(i);
                    cx.waits_behind(&c.name, &item.key);
                    changed = true;
                }
            }
            if !changed {
                break;
            }
        }
    }

    /// Check the pending write before another row can take this row's new gid.
    /// A reference takes sixteen bytes on the wire, even if the local id fits in
    /// eight. Resolve it now only if the limit could distinguish the two.
    fn too_large(
        &self,
        item: &Item,
        max: u64,
        mut will: impl FnMut(usize, i64) -> Result<Named>,
    ) -> Result<Option<TooLarge>> {
        let c = self.collection(item.idx);
        let Some(row) = item.row.as_ref() else {
            return Ok(item.old.and_then(|_| {
                self.too_large_of(&c.name, &item.key, &[FieldEdit::Deleted], Some(max))
            }));
        };
        let image = match &item.mapped {
            Some(m) if item.recorded.is_none() && item.new.is_none() && !item.removed => {
                Some(&m.image)
            }
            _ => None,
        };
        let mut found = plan::edits(&self.schema, &c.name, image, Some(row));
        for i in (0..found.len()).rev() {
            if let FieldEdit::Set(field, value) = &mut found[i]
                && let Value::Int(k) = *value
                && (c.name.len() + field.len() + 300) as u64 > max
                && let Some(t) = self.target_of(c, field)
            {
                match will(t, k)? {
                    Named::Gid(gid) => *value = Value::Ref(gid),
                    // A missing target can mean no edit at all. Check the actual
                    // edits once all the rows have decided what they name.
                    Named::Nothing | Named::Waits => {
                        found.remove(i);
                    }
                }
            }
        }
        Ok(self.too_large_of(&c.name, &item.key, &found, Some(max)))
    }

    /// The first of `found` that seals, alone, to an envelope longer than `max`, or failing
    /// that the first set write in it that does.
    pub(crate) fn too_large_of(
        &self,
        collection: &str,
        key: &str,
        found: &[FieldEdit],
        max: Option<u64>,
    ) -> Option<TooLarge> {
        let max = max?;
        let alone = found.iter().find_map(|edit| {
            let (field, value) = match edit {
                FieldEdit::Set(field, value) => (field.as_str(), value),
                FieldEdit::Created | FieldEdit::Deleted => (DELETED, &Value::Int(0)),
            };
            let long = match value {
                Value::Text(t) => t.len(),
                Value::Blob(b) => b.len(),
                _ => 0,
            };
            // The envelope, lengths and any fixed-width value take less than 300 bytes.
            if (long + collection.len() + field.len() + 300) as u64 <= max {
                return None;
            }
            let change = Change {
                collection: collection.into(),
                gid: Gid([0; 16]),
                field: field.into(),
                value: value.clone(),
                clock: Hlc::zero(Gid([0; 16])),
            };
            let bytes = fongo_sync_protocol::sealed_len(
                fongo_sync_protocol::encode_batch(std::slice::from_ref(&change)).len(),
            );
            (bytes as u64 > max).then(|| TooLarge {
                collection: collection.into(),
                key: key.into(),
                field: field.into(),
                bytes,
                max,
            })
        });
        alone.or_else(|| self.set_too_large(collection, key, found, max))
    }

    /// The first set of fields that change together, in the registry's order, that `found`
    /// writes to an envelope longer than `max`, though each of its changes fits alone: the row
    /// is held back whole as for a change too large, so that each set write is sent whole in
    /// one envelope. It names the field of the set with the longest value, the first such in
    /// the registry's order, and the length the set's write seals to.
    fn set_too_large(
        &self,
        collection: &str,
        key: &str,
        found: &[FieldEdit],
        max: u64,
    ) -> Option<TooLarge> {
        let c = self.collection(self.registry.index(collection)?);
        let long = |value: &Value| match value {
            Value::Text(t) => t.len(),
            Value::Blob(b) => b.len(),
            _ => 0,
        };
        c.together.iter().find_map(|set| {
            let edits: Vec<(&String, &Value)> = found
                .iter()
                .filter_map(|edit| match edit {
                    FieldEdit::Set(field, value) if set.contains(field) => Some((field, value)),
                    _ => None,
                })
                .collect();
            // Each change takes less than 80 bytes besides its names and value, and the rest of
            // an envelope less than 300.
            let bound: usize = edits
                .iter()
                .map(|(field, value)| long(value) + collection.len() + field.len() + 80)
                .sum();
            if (bound + 300) as u64 <= max {
                return None;
            }
            let written: Vec<Change> = edits
                .iter()
                .map(|&(field, value)| Change {
                    collection: collection.into(),
                    gid: Gid([0; 16]),
                    field: field.clone(),
                    value: value.clone(),
                    clock: Hlc::zero(Gid([0; 16])),
                })
                .collect();
            let longest = written.iter().rev().max_by_key(|ch| long(&ch.value))?;
            let bytes =
                fongo_sync_protocol::sealed_len(fongo_sync_protocol::encode_batch(&written).len());
            (bytes as u64 > max).then(|| TooLarge {
                collection: collection.into(),
                key: key.into(),
                field: longest.field.clone(),
                bytes,
                max,
            })
        })
    }

    fn item(
        &self,
        db: &Db,
        idx: usize,
        key: String,
        (at, seq): (i64, i64),
        gone: i64,
        found: bool,
    ) -> Result<Item> {
        let c = self.collection(idx);
        let altered = db.altered();
        let row = if !tables::is_key(c, &key) || tables::overread(db, c, &key)? {
            None
        } else {
            read_row(db, c, &key)?
        };
        let unsendable = (db.altered() != altered).then_some(Unsent::NotUtf8);
        Ok(Item {
            idx,
            row,
            unsendable,
            mapped: mapping(db, &c.name, &key)?,
            key,
            at,
            seq,
            gone: gone >= tables::MOVED,
            removed: gone == tables::REMOVED,
            from: (gone < 0).then_some(-gone),
            cleared: false,
            found,
            recorded: None,
            made: false,
            was: None,
            chosen: None,
            waits: false,
            keeps: None,
            old: None,
            new: None,
        })
    }

    /// Tells what the user changed in the row of `item`, which waited since a trigger made it as
    /// `was`, from what the trigger put there. A row removed and made again is the user's whole. A
    /// reference that went with its target, where nothing else was written, is no one's choice.
    fn chosen_of(&self, db: &Db, item: &mut Item, mut was: Row) -> Result<()> {
        let c = self.collection(item.idx);
        let again = item.removed || item.gone && matches!(c.key, Key::Minted { .. });
        if let (Some(row), None, false) = (&item.row, &item.mapped, again) {
            fill_made(db, c, &item.key, &mut was, row)?;
            // In local terms, as a row it names may be given an entity only now.
            let changed = plan::edits(&self.schema, &c.name, Some(&was), Some(row));
            if !changed.contains(&FieldEdit::Created) {
                let chosen: BTreeSet<String> = changed
                    .into_iter()
                    .filter(|_| !item.cleared || item.seq == 0)
                    .filter_map(|e| match e {
                        FieldEdit::Set(f, _) => Some(f),
                        FieldEdit::Created | FieldEdit::Deleted => None,
                    })
                    .collect();
                item.made |= chosen.is_empty();
                item.chosen = (!item.made).then_some(chosen);
            }
        }
        item.was = Some(was);
        Ok(())
    }

    /// Has what is kept of each row a trigger made follow the row to another id, where the user's
    /// last write of it took it there, so that what the user left alone is still no one's. The
    /// write numbers the id left just before the one reached ([`tables::triggers`]); one written
    /// since, or left in turn, no longer tells where its row came from, and is the user's whole.
    /// Nothing is asked where no such row moved, and two statements are made for each that did, or
    /// one where a step does not reach it.
    fn follow_made(&self, db: &Db, items: &mut [Item], names: &mut Names) -> Result<()> {
        let left = |item: &Item| {
            let minted = matches!(self.collection(item.idx).key, Key::Minted { .. });
            minted && item.was.is_some() && item.gone && !item.removed && item.row.is_none()
        };
        if !items.iter().any(left) {
            return Ok(());
        }
        let places = items.iter().enumerate();
        let places: BTreeMap<(usize, i64), usize> =
            places.map(|(i, item)| ((item.idx, item.seq), i)).collect();
        for from in 0..items.len() {
            if !left(&items[from]) {
                continue;
            }
            let (idx, reached) = (items[from].idx, items[from].seq.saturating_add(1));
            let name = &self.collection(idx).name;
            let Some(&to) = places.get(&(idx, reached)) else {
                if names.bounded {
                    for r in db.query(
                        "SELECT key FROM main.fongo_dirty WHERE seq = ?1 AND collection = ?2",
                        &[Value::Int(reached), Value::Text(name.clone())],
                    )? {
                        names.past((reached, name.clone(), as_text(&r[0])?.to_string()));
                    }
                }
                continue;
            };
            let item = &items[to];
            if item.gone || item.row.is_none() || item.mapped.is_some() || item.was.is_some() {
                continue;
            }
            let Some(was) = items[from].was.take() else {
                continue;
            };
            forget_made(db, name, &items[from].key)?;
            keep_made(db, name, &items[to].key, &was)?;
            self.chosen_of(db, &mut items[to], was)?;
        }
        Ok(())
    }

    /// Adds to `items` the rows that the row of `items[i]` names, that stand for no entity and that
    /// nothing marks, so that no collect would give them one: rows a trigger made, of which nothing
    /// is recorded or only what it put there ([`keep_made`]). Without them the row would wait for
    /// as long as the user leaves them alone, and nothing say so. They go as the oldest writes, and
    /// one held back is reported as any row is. A found row that waits to be adopted is not such a
    /// row. A statement for each reference, whose answer [`Replica::will`] uses, and a few more for
    /// one to a row that stands for no entity.
    fn take_named(
        &self,
        db: &Db,
        items: &mut Vec<Item>,
        index: &mut BTreeMap<(usize, String), usize>,
        names: &mut Names,
        through: Option<&Place>,
        i: usize,
    ) -> Result<()> {
        let item = &items[i];
        let Some(row) = &item.row else { return Ok(()) };
        // Found rows are recorded with those they name.
        if item.unsendable.is_some() || names.adopting && !item.made {
            return Ok(());
        }
        let c = self.collection(item.idx);
        let named: Vec<(usize, i64)> = c
            .fields
            .iter()
            .filter_map(|f| match (self.target_of(c, &f.name), row.get(&f.name)) {
                (Some(t), Some(Value::Int(local))) => Some((t, *local)),
                _ => None,
            })
            .collect();
        for (t, local) in named {
            let (tc, key) = (self.collection(t), minted_key(local));
            if index.contains_key(&(t, key.clone())) {
                continue;
            }
            if let std::collections::btree_map::Entry::Vacant(e) = names.cache.entry((t, local)) {
                e.insert(mapping(db, &tc.name, &key)?);
            }
            if names.cache[&(t, local)].is_some()
                || read_row(db, tc, &key)?.is_none()
                || marked_at(db, &tc.name, &key)?.is_some()
            {
                continue;
            }
            let Some(made) = self.made_at(db, names, through, t, key)? else {
                continue;
            };
            index.insert((t, made.key.clone()), items.len());
            items.push(made);
        }
        Ok(())
    }

    /// The row at `key` of collection `idx`, which stands for no entity and which nothing marks, as
    /// a trigger made it, with what is kept of it. `None` for a found row that waits to be adopted.
    fn made_at(
        &self,
        db: &Db,
        names: &mut Names,
        through: Option<&Place>,
        idx: usize,
        key: String,
    ) -> Result<Option<Item>> {
        let kept = db.query(
            "SELECT batch, image FROM main.fongo_found WHERE collection = ?1 AND key = ?2",
            &[
                Value::Text(self.collection(idx).name.clone()),
                Value::Text(key.clone()),
            ],
        )?;
        let was = match kept.first() {
            Some(r) if as_int(&r[0])? != WAITING => return Ok(None),
            Some(r) => Some(image::decode(as_blob(&r[1])?)?),
            None => None,
        };
        let mut made = self.item(db, idx, key, (MADE, 0), 0, true)?;
        made.made = true;
        if let Some(was) = was {
            self.chosen_of(db, &mut made, was)?;
        }
        // `closed` does not know of this row, so what it names may be marked past the prefix.
        if let (Some(edge), Some(row)) = (through, &made.row) {
            let mut to = edge.clone();
            self.named_past(db, idx, row, &mut to)?;
            if to > *edge {
                names.past(to);
            }
        }
        Ok(Some(made))
    }

    /// Leaves out of `t`, the target of the row of collection `idx` the application deleted at
    /// `key`, the members that other rows here stand for. A merge gave those rows up and they wait
    /// to be removed, as one holding a value nothing else does, so the user saw them beside the one
    /// deleted: they stay, as the record. One statement a member, and one for each such row.
    fn spare_waiting(&self, db: &Db, idx: usize, key: &str, t: &mut Target) -> Result<()> {
        let c = self.collection(idx);
        let mut spared = BTreeSet::new();
        for &member in &t.members {
            for (other, doomed) in rows_of(db, &c.name, member)? {
                if doomed && other != key && tables::read_row(db, c, &other)?.is_some() {
                    spared.insert(member);
                }
            }
        }
        t.members.retain(|m| !spared.contains(m));
        Ok(())
    }

    /// What every row decides alone: a row a merge gave up is forgotten once the application
    /// removes or replaces it; a removed row's entity loses its row.
    fn decide_common(&self, item: &mut Item) {
        if item.row.is_none()
            && let Some(m) = item.usable()
        {
            item.old = Some(m.gid);
        }
    }

    fn decide_minted(&self, db: &Db, item: &mut Item, minted: &mut Minted) -> Result<()> {
        self.decide_common(item);
        if item.waits || item.row.is_none() {
            return Ok(());
        }
        match item.mapped.as_ref().map(|m| m.gid) {
            Some(gid) if !item.gone => item.keeps = Some(gid),
            _ => {
                // A given-up row whose id was taken again has no old entity, so no rows naming it
                // are looked for: with foreign keys enforced, its removal changed or refused them.
                item.old = item.usable().map(|m| m.gid);
                // A row held whole records nothing, so it takes no gid, as recording found rows
                // gives it none.
                if item.unsendable.is_some() {
                    return Ok(());
                }
                let gid = match minted.get(&(item.idx, item.key.clone())) {
                    Some(gid) => *gid,
                    None => {
                        let fresh = db.query("SELECT randomblob(16)", &[])?;
                        let gid = as_gid(&fresh[0][0])?;
                        minted.insert((item.idx, item.key.clone()), gid);
                        gid
                    }
                };
                item.new = Some(gid);
            }
        }
        Ok(())
    }

    /// What the local id `local` of minted collection `t` names once this collect is done.
    fn will(
        &self,
        db: &Db,
        items: &[Item],
        index: &BTreeMap<(usize, String), usize>,
        names: &mut Names,
        t: usize,
        local: i64,
    ) -> Result<Named> {
        let key = minted_key(local);
        if let Some(&i) = index.get(&(t, key.clone())) {
            let item = &items[i];
            if item.waits {
                return Ok(match &item.mapped {
                    Some(m) if !item.gone => Named::Gid(m.gid),
                    _ => Named::Waits,
                });
            }
            return Ok(match item.new.or(item.keeps) {
                Some(g) => Named::Gid(g),
                None => Named::Nothing,
            });
        }
        let c = self.collection(t);
        if names.adopting
            && let Some(r) = db
                .query(
                    "SELECT gid FROM main.fongo_found WHERE collection = ?1 AND key = ?2 AND gid IS NOT NULL",
                    &[Value::Text(c.name.clone()), Value::Text(key.clone())],
                )?
                .first()
        {
            return Ok(Named::Gid(as_gid(&r[0])?));
        }
        // `closed` has already grown the prefix past any marked row named here that collecting
        // could give another entity.
        if let std::collections::btree_map::Entry::Vacant(e) = names.cache.entry((t, local)) {
            e.insert(mapping(db, &c.name, &key)?);
        }
        Ok(match &names.cache[&(t, local)] {
            Some(m) => Named::Gid(m.gid),
            None if read_row(db, c, &key)?.is_some() => Named::Waits,
            None => Named::Nothing,
        })
    }

    /// An image in gid terms, through the mapping as it was.
    pub(crate) fn image_gids(
        &self,
        db: &Db,
        c: &crate::registry::Collection,
        image: &Row,
    ) -> Result<Row> {
        let mut out = image.clone();
        for f in &c.fields {
            if let (Some(t), Some(Value::Int(k))) = (self.target_of(c, &f.name), image.get(&f.name))
            {
                let named = mapping(db, &self.collection(t).name, &minted_key(*k))?;
                out.insert(
                    f.name.clone(),
                    named.map_or(Value::Null, |m| Value::Ref(m.gid)),
                );
            }
        }
        Ok(out)
    }

    /// The entity the key of natural collection `c` derives, if it waits on a row held at the
    /// key: a row the application made there and that a collect held stood for the entity once
    /// an apply brought it, whether or not the row was ever recorded.
    fn held_at(
        &self,
        db: &Db,
        c: &crate::registry::Collection,
        fields: &[String],
        key: &str,
    ) -> Result<Option<Gid>> {
        let Some(values) = key_text::read(key).filter(|v| v.len() == fields.len()) else {
            return Ok(None);
        };
        let gid = self.key_gid(db, c, fields, &values)?;
        let held = db.query(
            "SELECT 1 FROM main.fongo_held WHERE collection = ?1 AND gid = ?2",
            &[Value::Text(c.name.clone()), Value::Ref(gid)],
        )?;
        Ok((!held.is_empty()).then_some(gid))
    }

    /// The gid a collect derives for a row of natural collection `c` at key `values`, of `fields`,
    /// where the rows its references name are collected already: references in gid terms, through
    /// the mapping as it is.
    pub(crate) fn key_gid(
        &self,
        db: &Db,
        c: &crate::registry::Collection,
        fields: &[String],
        values: &[Value],
    ) -> Result<Gid> {
        let key: Row = fields.iter().cloned().zip(values.iter().cloned()).collect();
        let key = self.image_gids(db, c, &key)?;
        let values: Vec<Value> = fields
            .iter()
            .map(|f| key.get(f).cloned().unwrap_or(Value::Null))
            .collect();
        Ok(Gid::derive(&c.name, &values))
    }

    /// A row in gid terms, through the mapping as it will be, and the references
    /// that read as NULL because their targets were missing.
    fn row_gids<'a>(
        &'a self,
        db: &Db,
        items: &[Item],
        index: &BTreeMap<(usize, String), usize>,
        names: &mut Names,
        idx: usize,
        row: &Row,
    ) -> Result<(Row, Vec<&'a str>)> {
        let c = self.collection(idx);
        let mut out = row.clone();
        let mut dangling = Vec::new();
        for f in &c.fields {
            if let (Some(t), Some(Value::Int(k))) = (self.target_of(c, &f.name), row.get(&f.name)) {
                let value = match self.will(db, items, index, names, t, *k)? {
                    Named::Gid(g) => Value::Ref(g),
                    Named::Nothing => {
                        dangling.push(f.name.as_str());
                        Value::Null
                    }
                    Named::Waits => Value::Null,
                };
                out.insert(f.name.clone(), value);
            }
        }
        let _ = key_fields(c);
        Ok((out, dangling))
    }
}

/// Whether `row`, made at the id of the row `before` was read from, may be that row made again: a
/// field of both holds the same value, or no field of either holds any.
fn shares(c: &Collection, before: &Row, row: &Row) -> bool {
    fn held<'a>(r: &'a Row, f: &Field) -> Option<&'a Value> {
        r.get(&f.name).filter(|v| **v != Value::Null)
    }
    let mut empty = true;
    for f in &c.fields {
        match (held(before, f), held(row, f)) {
            (Some(a), Some(b)) if same(a, b) => return true,
            (None, None) => {}
            _ => empty = false,
        }
    }
    empty
}

/// The gid the base of an edit of `field` of the group `t` is kept under: the member one is kept
/// under already, which a member with a smaller gid joining since left behind, or else the
/// group's canonical gid. With it, any other members one is kept under, as where two rows made
/// here were found to be one since: the edit is of the one row that both now are.
fn base_holder(db: &Db, collection: &str, field: &str, t: &Target) -> Result<(Gid, Vec<Gid>)> {
    let mut holding = Vec::new();
    for &m in &t.members {
        if !db
            .query(
                "SELECT 1 FROM main.fongo_bases WHERE collection = ?1 AND gid = ?2 AND field = ?3",
                &[
                    Value::Text(collection.to_string()),
                    Value::Ref(m),
                    Value::Text(field.to_string()),
                ],
            )?
            .is_empty()
        {
            holding.push(m);
        }
    }
    if holding.is_empty() {
        return Ok((t.canonical, holding));
    }
    Ok((holding.remove(0), holding))
}

/// The writes of `recorded`, placed from `at` among a step's changes, each to a member of a group
/// of several as the facts `session` reads stand.
fn grouped<S: fongo_sync_core::source::Source>(
    session: &mut fongo_sync_core::eval::Session<'_, S>,
    recorded: &[Change],
    at: usize,
) -> Vec<(std::ops::Range<usize>, String, Gid)> {
    recorded
        .iter()
        .enumerate()
        .filter(|(_, c)| {
            session
                .target(&c.collection, c.gid)
                .is_ok_and(|t| t.members.len() > 1)
        })
        .map(|(i, c)| (at + i..at + i + 1, c.collection.clone(), c.gid))
        .collect()
}
