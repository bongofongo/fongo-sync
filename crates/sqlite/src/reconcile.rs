//! Bringing rows to their targets: the entities the core names are evaluated, identity clashes
//! aliased, each live canonical entity given one row, and the writes made in the order
//! `plan::order` gives. A row the plan reports stuck, and a write the database refuses, is held:
//! its row and image stay as they were and it is tried again by every later operation.

use std::cmp::Ordering;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::rc::Rc;

use fongo_sync_core::model::Row;
use fongo_sync_core::plan::{self, Columns, Planned, RowAction, Step};
use fongo_sync_core::{ALIAS, Change, Gid, Strategy, Value};

use crate::collect::{Edits, Found, any_made, forget_made, keep_made, kept_made, marked_at};
use crate::db::{
    ApplicationWrite, Db, as_blob, as_gid, as_text, loaded, main_table, quoted, stored,
};
use crate::error::{Error, Result};
use crate::follow::{Moved, Standing, Writer, alike};
use crate::image;
use crate::registry::{Field, Key, LocalDefault};
use crate::replica::{
    Ctx, HeldReason, RETRY_ROUNDS, Replica, key_fields, mapping, meta_get, meta_set, rows_of, same,
};
use crate::store::{APPLYING, Facts, WRITTEN};
use crate::tables::{self, local_of, minted_key, where_key};

/// SQLite's error with what was being done added to its message.
fn ending(error: Error, doing: &str) -> Error {
    match error {
        Error::Sqlite { code, message } => Error::Sqlite {
            code,
            message: format!("{message}, {doing}"),
        },
        e => e,
    }
}

/// A row in a plan: one the table holds, or one to insert for an entity.
struct Slot {
    idx: usize,
    /// The row's key while it is in the table.
    key: Option<String>,
    image: Option<Row>,
    /// The entity the row is held under if its write is refused.
    owner: Option<Gid>,
    /// The entity reported with the row.
    report: Gid,
    /// A row to be removed while its entity, if shown, keeps another.
    doomed: bool,
}

impl Slot {
    fn note_hold(&self, cx: &mut Ctx, reason: HeldReason) {
        if let Some(owner) = self.owner {
            cx.hold_reasons.insert((self.idx, owner), reason);
        }
    }

    /// The row of `table`, as an error names it.
    fn named(&self, table: &str) -> String {
        let gid = self.owner.unwrap_or(self.report);
        format!("the row of `{table}` with sync ID {}", gid.to_hex())
    }

    fn written(&self, cx: &mut Ctx, result: ApplicationWrite) -> bool {
        let reason = match result {
            ApplicationWrite::Changed(0) => HeldReason::NoRowsChanged,
            ApplicationWrite::Changed(_) => return true,
            ApplicationWrite::Refused(code) => HeldReason::Sqlite { code },
            ApplicationWrite::Followed => HeldReason::StillReferenced,
        };
        self.note_hold(cx, reason);
        false
    }
}

/// Why a row waits whose image this connection does not store, though the table may take the row.
const TOO_LONG: HeldReason = HeldReason::Sqlite {
    code: libsqlite3_sys::SQLITE_TOOBIG,
};

/// The rows a write is meant to change, which leaves what else it changes to be found.
enum Meant<'a> {
    /// One row, which it inserts, so that it `stays`, or removes.
    Row {
        idx: usize,
        key: &'a str,
        stays: bool,
    },
    /// These fields of one row, which may take it from the key `from` to the key `to`.
    Fields {
        idx: usize,
        from: &'a str,
        to: &'a str,
        fields: &'a Row,
    },
    /// This field, a reference taken to the row `to`, of rows that stand for no entity, of a
    /// collection or of a table outside the registry.
    Unmapped {
        idx: Option<usize>,
        field: &'a str,
        to: i64,
    },
}

/// What is said of a write not made because a trigger of the application's, or a foreign key's
/// action, would answer it with a loss.
const ANSWERED: ApplicationWrite =
    ApplicationWrite::Refused(libsqlite3_sys::SQLITE_CONSTRAINT_TRIGGER);

/// A row that a trigger of the application's or a foreign key changed in answer to a write of the
/// kernel's: where it was, what it held, and where it is.
struct Stray {
    idx: usize,
    key: String,
    was: Row,
    /// The fields the kernel's own write set, and to what.
    meant: Option<Row>,
    to: String,
}

impl Stray {
    /// The fields changed to what `now` holds, but those the kernel set.
    fn changed(&self, now: &Row) -> Vec<String> {
        let meant = |f: &String| self.meant.as_ref().is_some_and(|m| m.contains_key(f));
        let changed = |f: &String| {
            let now = now.get(f).unwrap_or(&Value::Null);
            !same(&self.was[f], now) && !meant(f)
        };
        self.was.keys().filter(|f| changed(f)).cloned().collect()
    }
}

#[derive(Default)]
struct Rows {
    slots: Vec<Slot>,
    existing: HashMap<(usize, String), usize>,
    fresh: HashMap<(usize, Gid), usize>,
    /// Whether any row is pinned: nothing pins one while rows are brought to their targets.
    pinning: bool,
    /// Whether a row was given a kept value of one that a merge gave up ([`Replica::hand_over`]).
    handed: bool,
    /// The rows [`Rows::lose`] took from their keys, in order, since the last [`Around`] began.
    lost: Vec<(usize, String)>,
}

/// Writes made around a row that let go of a unique value for a while, for NULL or, in a column
/// that refuses NULL, for a value of the kernel's own, a stand-in. No row may be left so, so
/// unless every such row also gets its final values, all of it is undone.
struct Around {
    /// The step that ends it: the last to a row that let go.
    until: usize,
    /// The rows that let go.
    given: BTreeSet<usize>,
    /// The rows written, each with its key and image before, in order.
    before: Vec<(usize, Option<String>, Option<Row>)>,
    wrote: usize,
    /// The rows carried off what they are due before it began.
    standing: Standing,
}

impl Around {
    /// Begins it in a savepoint. It takes no lock and need not say that it writes: rows are only
    /// brought to their targets by an operation in [`Db::atomically_writing`], which holds the
    /// write lock already. What it does ends at a later step of the plan, so no closure holds it;
    /// an error between ends the operation, whose own savepoint undoes this one with it.
    fn begin(cx: &mut Ctx, until: usize, wrote: usize) -> Result<Around> {
        // Undone, the pause would be too, while the kernel takes it to stand.
        cx.db.pause_capture()?;
        cx.db.exec("SAVEPOINT fongo_around", &[])?;
        cx.db.undoable();
        cx.untouch = Some(Vec::new());
        Ok(Around {
            until,
            given: BTreeSet::new(),
            before: Vec::new(),
            wrote,
            standing: cx.followers.standing(),
        })
    }

    /// Ends it, keeping the writes, or undoing them and returning the rows they were made to.
    fn end(self, cx: &mut Ctx, rows: &mut Rows, keep: bool) -> Result<BTreeSet<usize>> {
        let mut undone = BTreeSet::new();
        if !keep {
            cx.db.exec("ROLLBACK TO fongo_around", &[])?;
            undone_beside(cx, rows, self.standing, 0);
            for (i, key, image) in self.before.into_iter().rev() {
                let s = &mut rows.slots[i];
                if s.key != key
                    && let Some(now) = &s.key
                {
                    rows.existing.remove(&(s.idx, now.clone()));
                }
                s.key = key;
                s.image = image;
                undone.insert(i);
            }
        }
        cx.untouch = None;
        cx.db.exec("RELEASE fongo_around", &[])?;
        Ok(undone)
    }
}

/// Returns what is known of rows beside the database to what it was, once writes are undone: `lost`
/// as many rows had lost their keys, the followers were `standing`, and what [`Ctx::touch`]
/// replaced since is in `cx`.
fn undone_beside(cx: &mut Ctx, rows: &mut Rows, standing: Standing, lost: usize) {
    // What was forgotten of a row since is kept again.
    cx.kept = None;
    cx.vanished = None;
    cx.followers.put_back(standing);
    for (row, was) in cx.untouch.take().unwrap_or_default().into_iter().rev() {
        match was {
            Some(was) => cx.touched.insert(row, was),
            None => cx.touched.remove(&row),
        };
    }
    for (i, key) in rows.lost.split_off(lost).into_iter().rev() {
        let s = &mut rows.slots[i];
        rows.existing.insert((s.idx, key.clone()), i);
        s.key = Some(key);
        s.image = None;
    }
}

/// A value for row `i` to hold for a while, of the type of `like`, that no other row is given.
/// One the application wrote is refused by the unique index. Numbers are positive, which most
/// checks ask, and small enough for a real to hold each exactly.
fn stand_in(i: usize, like: &Value) -> Value {
    let number = (1i64 << 52) + i as i64;
    let text = || format!("fongo:{i}");
    match like {
        Value::Text(_) => Value::Text(text()),
        Value::Blob(_) => Value::Blob(text().into_bytes()),
        Value::Real(_) => Value::Real(number as f64),
        _ => Value::Int(number),
    }
}

/// Whether row `i` is to hold NULL in field `f` in the end. A row to be deleted has no target.
fn ends_null(targets: &HashMap<usize, Row>, i: usize, f: &str) -> bool {
    targets.get(&i).and_then(|t| t.get(f)) == Some(&Value::Null)
}

/// Whether a write was refused for a value another row holds, as far as `reason` says.
fn taken(reason: Option<&HeldReason>) -> bool {
    use libsqlite3_sys as ffi;
    match reason {
        Some(HeldReason::Sqlite { code }) => [
            ffi::SQLITE_CONSTRAINT_UNIQUE,
            ffi::SQLITE_CONSTRAINT_PRIMARYKEY,
            ffi::SQLITE_CONSTRAINT_ROWID,
        ]
        .contains(code),
        // ON CONFLICT IGNORE on a unique constraint skips the write.
        Some(HeldReason::NoRowsChanged) => true,
        _ => false,
    }
}

const MARK: [u8; 8] = [0xA5; 8];
/// A reference to an entity that has no row here.
const MISSING: Gid = Gid([0xA6; 16]);

fn rid(i: usize) -> Gid {
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&MARK);
    bytes[8..].copy_from_slice(&(i as u64).to_be_bytes());
    Gid(bytes)
}

fn slot_of(g: Gid) -> Option<usize> {
    (g.0[..8] == MARK)
        .then(|| u64::from_be_bytes(g.0[8..].try_into().expect("eight bytes")) as usize)
}

fn root(parent: &HashMap<(String, Gid), (String, Gid)>, n: (String, Gid)) -> (String, Gid) {
    let mut at = n;
    while let Some(up) = parent.get(&at) {
        at = up.clone();
    }
    at
}

impl Rows {
    /// Notes that a trigger of the application's deleted the row at `key`: no later step may write
    /// its id, or write to it.
    fn lose(&mut self, idx: usize, key: &str) {
        if let Some(i) = self.existing.remove(&(idx, key.to_string())) {
            self.slots[i].image = None;
            if self.slots[i].key.take_if(|k| k == key).is_some() {
                self.lost.push((i, key.to_string()));
            }
        }
    }

    fn existing(&mut self, idx: usize, key: &str) -> usize {
        if let Some(&i) = self.existing.get(&(idx, key.to_string())) {
            return i;
        }
        let i = self.slots.len();
        self.slots.push(Slot {
            idx,
            key: Some(key.to_string()),
            image: None,
            owner: None,
            report: MISSING,
            doomed: false,
        });
        self.existing.insert((idx, key.to_string()), i);
        i
    }

    fn fresh(&mut self, idx: usize, gid: Gid) -> usize {
        if let Some(&i) = self.fresh.get(&(idx, gid)) {
            return i;
        }
        let i = self.slots.len();
        self.slots.push(Slot {
            idx,
            key: None,
            image: None,
            owner: Some(gid),
            report: gid,
            doomed: false,
        });
        self.fresh.insert((idx, gid), i);
        i
    }

    /// The write a parked `step` makes to row `i`, bound for `target`, where the plan sets to
    /// NULL a column that refuses it: with a stand-in there. None for any other step.
    fn standing(
        &self,
        columns: &Columns,
        step: &Step,
        i: usize,
        target: Option<&Row>,
    ) -> Option<RowAction> {
        let (RowAction::Insert(row) | RowAction::Update(row)) = &step.action else {
            return None;
        };
        let given: Vec<(&String, Value)> = row
            .iter()
            .filter(|(f, v)| {
                step.parked
                    && **v == Value::Null
                    && !columns.row_accepts_null(&step.collection, step.gid, f)
            })
            .filter_map(|(f, _)| {
                // A NULL the row is to hold is not the plan's, and the table may refuse it.
                let image = self.slots[i].image.as_ref();
                let own = target.and_then(|t| t.get(f));
                let own = own.or_else(|| image.and_then(|image| image.get(f)))?;
                (*own != Value::Null).then(|| (f, stand_in(i, own)))
            })
            .collect();
        if given.is_empty() {
            return None;
        }
        let mut action = step.action.clone();
        if let RowAction::Insert(row) | RowAction::Update(row) = &mut action {
            row.extend(given.into_iter().map(|(f, v)| (f.clone(), v)));
        }
        Some(action)
    }
}

/// The values the row at `key` keeps as this replica's own, by field, as it shows them. One
/// statement.
fn kept_own(db: &Db, collection: &str, key: &str) -> Result<Row> {
    let pins = db.query(
        "SELECT field, shown FROM main.fongo_pins WHERE collection = ?1 AND key = ?2",
        &[Value::Text(collection.into()), Value::Text(key.into())],
    )?;
    let kept = |r: &Vec<Value>| Ok((as_text(&r[0])?.to_string(), r[1].clone()));
    pins.iter().map(kept).collect()
}

/// Whether the row at `key` keeps field `f` as this replica's own value.
pub(crate) fn pinned(db: &Db, collection: &str, key: &str, f: &str) -> Result<bool> {
    let pins = db.query(
        "SELECT 1 FROM main.fongo_pins WHERE collection = ?1 AND key = ?2 AND field = ?3",
        &[
            Value::Text(collection.into()),
            Value::Text(key.into()),
            Value::Text(f.into()),
        ],
    )?;
    Ok(!pins.is_empty())
}

impl Replica {
    /// Brings every row of `set`'s entities, and of the entities held before, to its target.
    /// Returns how many writes succeeded. An entity held of a collection this registry lacks,
    /// which a program of a later version sharing the database holds, stays held for that one.
    pub(crate) fn reconcile(
        &self,
        cx: &mut Ctx,
        mut set: BTreeSet<(String, Gid)>,
    ) -> Result<usize> {
        let db = cx.db;
        let ev = self.evaluator();
        let facts = Facts { db };
        let mut waiting = false;
        for r in db.query("SELECT collection, gid FROM main.fongo_held", &[])? {
            let name = as_text(&r[0])?;
            if self.registry.index(name).is_some() {
                waiting = true;
                set.insert((name.to_string(), as_gid(&r[1])?));
            }
        }
        // Emptying a table writes its page, even one that is empty.
        if waiting {
            db.exec(
                &format!(
                    "DELETE FROM main.fongo_held WHERE {}",
                    self.registry.among()
                ),
                &[],
            )?;
        }
        set.retain(|(c, _)| self.registry.index(c).is_some());
        let mut held: BTreeSet<(String, Gid)> = BTreeSet::new();
        // Entities left as they are because a question about them has no answer within limits.
        let mut blocked: BTreeSet<(String, Gid)> = BTreeSet::new();

        // A session's answers stand until facts change, so a new one follows each merge.
        let mut session = ev.session(&facts);
        loop {
            let mut pairs = BTreeSet::new();
            let mut seen = BTreeSet::new();
            for (c, g) in &set {
                let Ok(t) = session.target(c, *g) else {
                    continue;
                };
                if t.row.is_none() || !seen.insert((c.clone(), t.canonical)) {
                    continue;
                }
                match plan::clashes(&mut session, &t) {
                    Ok(found) => {
                        for o in found {
                            pairs.insert((c.clone(), t.canonical.min(o), t.canonical.max(o)));
                        }
                    }
                    Err(_) => {
                        blocked.insert((c.clone(), t.canonical));
                    }
                }
            }
            db.check()?;
            if pairs.is_empty() {
                break;
            }
            // A group is the connected component of its aliases, so one edge joining each two
            // parts is enough: k entities that clash at once take k - 1 aliases, not k² / 2.
            let mut parent: HashMap<(String, Gid), (String, Gid)> = HashMap::new();
            pairs.retain(|(c, a, b)| {
                let (ra, rb) = (
                    root(&parent, (c.clone(), *a)),
                    root(&parent, (c.clone(), *b)),
                );
                if ra == rb {
                    return false;
                }
                parent.insert(rb, ra);
                true
            });
            let aliases: Vec<Change> = pairs
                .into_iter()
                .map(|(c, a, b)| Change {
                    collection: c,
                    gid: b,
                    field: ALIAS.into(),
                    value: Value::Ref(a),
                    clock: cx.clock.tick(cx.wall),
                })
                .collect();
            set.extend(self.merge(cx, &aliases, true)?);
            session = ev.session(&facts);
        }

        type Wanted = BTreeMap<(usize, Gid), (Option<Row>, BTreeMap<String, Gid>)>;
        let (wanted, doomed, keeps, given_up) = loop {
            let mut wanted: Wanted = BTreeMap::new();
            // Rows to remove: the entity held if that fails, and the entity reported.
            let mut doomed: BTreeMap<(usize, String), (Gid, Gid)> = BTreeMap::new();
            // Rows a merge gave up before, which the row kept may share its entity with.
            let mut given_up: BTreeSet<(usize, String)> = BTreeSet::new();
            for (c, g) in &set {
                let idx = self.registry.index(c).expect("only registered collections");
                let mine = rows_of(db, c, *g)?;
                for (key, was_doomed) in &mine {
                    cx.looked_at(c, key);
                    if *was_doomed {
                        given_up.insert((idx, key.clone()));
                    }
                }
                let t = match session.target(c, *g) {
                    Ok(t) => t,
                    Err(_) => {
                        held.insert((c.clone(), *g));
                        continue;
                    }
                };
                if blocked.contains(&(c.clone(), t.canonical)) {
                    held.insert((c.clone(), t.canonical));
                    continue;
                }
                if t.members.is_empty() {
                    for (key, _) in mine {
                        doomed.insert((idx, key), (*g, *g));
                    }
                    continue;
                }
                let entry = wanted.entry((idx, t.canonical)).or_default();
                entry.0 = t.row.clone();
                for (key, _) in mine {
                    entry.1.insert(key, *g);
                }
                if t.canonical == *g {
                    continue;
                }
                for (key, was_doomed) in rows_of(db, c, t.canonical)? {
                    cx.looked_at(c, &key);
                    if was_doomed {
                        given_up.insert((idx, key.clone()));
                    }
                    entry.1.insert(key, t.canonical);
                }
            }
            // The row each entity keeps, and whether it is recorded as the entity's already.
            let mut keeps: BTreeMap<(usize, Gid), Option<(String, bool)>> = BTreeMap::new();
            for ((idx, canon), (row, keys)) in &wanted {
                if row.is_none() {
                    for (key, was) in keys {
                        doomed.insert((*idx, key.clone()), (*was, *canon));
                    }
                    continue;
                }
                let asked = |k: &String| cx.keep.as_ref() == Some(&(*idx, k.clone()));
                let kept_before = |k: &String| !given_up.contains(&(*idx, k.clone()));
                let keep = keys
                    .iter()
                    .find(|(k, _)| asked(k))
                    .or_else(|| keys.iter().find(|(k, was)| *was == canon && kept_before(k)))
                    .or_else(|| keys.iter().find(|(k, _)| kept_before(k)))
                    .or_else(|| keys.iter().find(|(_, was)| *was == canon))
                    .or_else(|| keys.iter().next())
                    .map(|(k, was)| (k.clone(), was == canon && kept_before(k)));
                for (key, was) in keys {
                    if Some(key) != keep.as_ref().map(|(k, _)| k) {
                        doomed.insert((*idx, key.clone()), (*was, *canon));
                    }
                }
                keeps.insert((*idx, *canon), keep);
            }
            // A row about to be removed may still be named by rows whose targets did not change;
            // they must be rewritten to name the row that now stands for the entity.
            let mut more = Vec::new();
            for (idx, key) in doomed.keys() {
                let Some(local) = local_of(key)
                    .filter(|_| matches!(self.collection(*idx).key, Key::Minted { .. }))
                else {
                    continue;
                };
                for (referrer, field) in self.referring(*idx) {
                    let c = self.collection(referrer);
                    for k in tables::rows_naming(db, c, &field, local)? {
                        cx.looked_at(&c.name, &k);
                        if let Some(m) = mapping(db, &c.name, &k)?
                            && !set.contains(&(c.name.clone(), m.gid))
                        {
                            more.push((c.name.clone(), m.gid));
                        }
                    }
                }
            }
            if more.is_empty() {
                break (wanted, doomed, keeps, given_up);
            }
            set.extend(more);
        };
        db.check()?;

        let mut rows = Rows::default();
        let mut row_for: BTreeMap<(usize, Gid), usize> = BTreeMap::new();
        for ((idx, canon), keep) in &keeps {
            let i = match keep {
                Some((key, recorded)) => {
                    if !recorded {
                        db.exec(
                            "UPDATE main.fongo_ids SET gid = ?3, doomed = 0 WHERE collection = ?1 AND key = ?2",
                            &[
                                Value::Text(self.collection(*idx).name.clone()),
                                Value::Text(key.clone()),
                                Value::Ref(*canon),
                            ],
                        )?;
                    }
                    let i = rows.existing(*idx, key);
                    rows.slots[i].owner = Some(*canon);
                    i
                }
                None => rows.fresh(*idx, *canon),
            };
            rows.slots[i].report = *canon;
            row_for.insert((*idx, *canon), i);
        }
        for ((idx, key), (owner, report)) in &doomed {
            let i = rows.existing(*idx, key);
            let s = &mut rows.slots[i];
            s.owner = Some(*owner);
            s.report = *report;
            s.doomed = true;
        }

        let mut columns = tables::columns(db, &self.registry)?;
        rows.pinning = tables::any_pinned(db)?;
        let mut planned = Vec::new();
        // The target of each planned slot; a row to be removed has none.
        let mut targets: HashMap<usize, Row> = HashMap::new();
        // What rows are to name that has no row.
        let mut missing: Vec<(usize, Gid)> = Vec::new();
        for ((idx, canon), (row, _)) in &wanted {
            let Some(row) = row else { continue };
            let i = row_for[&(*idx, *canon)];
            let c = self.collection(*idx);
            let image = self.load_image(db, &mut rows, i)?;
            let image_rids = image
                .as_ref()
                .map(|im| self.image_rids(&mut rows, *idx, im));
            let mut target = Row::new();
            for (f, value) in row {
                let value = match (self.target_of(c, f), value) {
                    (Some(t), Value::Ref(g)) => {
                        let named = self.row_for(db, &mut rows, &mut row_for, &doomed, t, *g)?;
                        if named == MISSING {
                            missing.push((t, *g));
                        }
                        Value::Ref(named)
                    }
                    _ => value.clone(),
                };
                target.insert(f.clone(), value);
            }
            if rows.pinning
                && let Some(key) = rows.slots[i].key.clone()
            {
                let waited = given_up.contains(&(*idx, key.clone()));
                for r in db.query(
                    "SELECT field, against, is_ref FROM main.fongo_pins WHERE collection = ?1 AND key = ?2",
                    &[Value::Text(c.name.clone()), Value::Text(key.clone())],
                )? {
                    let field = as_text(&r[0])?.to_string();
                    // The write a baseline is pinned against may still be
                    // waiting for release. Compare once it has been merged.
                    if image.as_ref().is_some_and(|im| image::deferred(im).any(|f| f == field)) {
                        continue;
                    }
                    let mut against = loaded(&r[1], &r[2])?;
                    // What the user kept in a row a merge gave up, which waited to be removed and
                    // stays after all, as the user deleted the other, gives way to what is written
                    // next, as in any row, not to what the record got while it waited.
                    let triggers = |im: &Row| self.greatest(*idx, &field) && image::is_stray(im, &field);
                    if waited && !image.as_ref().is_some_and(triggers) {
                        against = row.get(&field).cloned().unwrap_or(Value::Null);
                        let (value, kind) = stored(&against);
                        db.exec(
                            "UPDATE main.fongo_pins SET against = ?4, is_ref = ?5
                              WHERE collection = ?1 AND key = ?2 AND field = ?3",
                            &[
                                Value::Text(c.name.clone()),
                                Value::Text(key.clone()),
                                Value::Text(field.clone()),
                                value,
                                kind,
                            ],
                        )?;
                    }
                    let stands = row.get(&field).is_some_and(|now| same(now, &against));
                    match image_rids.as_ref().and_then(|im| im.get(&field)) {
                        Some(kept) if stands => {
                            target.insert(field, kept.clone());
                        }
                        _ => {
                            self.unpin(cx, &c.name, &key, Some(&field))?;
                        }
                    }
                }
            }
            // The image of a deferred upgrade already holds its found
            // values. Keep them until collecting can merge them by clock.
            if let Some(im) = &image {
                for field in image::deferred(im) {
                    target.remove(field);
                }
            }
            planned.push(Planned {
                collection: c.name.clone(),
                gid: rid(i),
                action: plan::write(Some(&target), image_rids.as_ref()),
                image: image_rids,
            });
            targets.insert(i, target);
        }
        // One that shows elsewhere lost its row to a trigger of the application's, and nothing has
        // changed its record since: it is brought back with what names it, which would otherwise
        // wait for that. Each start over adds an entity to the set, and takes with it all that the
        // rows it brings back name in turn, so there is seldom more than one.
        let mut found = false;
        while let Some((t, g)) = missing.pop() {
            let c = self.collection(t);
            if !set.insert((c.name.clone(), g)) {
                continue;
            }
            let Some(row) = session.target(&c.name, g).ok().and_then(|t| t.row) else {
                continue;
            };
            found = true;
            for (f, value) in &row {
                if let (Some(t), Value::Ref(g)) = (self.target_of(c, f), value)
                    && rows_of(db, &self.collection(t).name, *g)?.is_empty()
                {
                    missing.push((t, *g));
                }
            }
        }
        if found {
            drop(session);
            return self.reconcile(cx, set);
        }
        for (idx, key) in doomed.keys() {
            let i = rows.existing(*idx, key);
            let image = self.load_image(db, &mut rows, i)?;
            planned.push(Planned {
                collection: self.collection(*idx).name.clone(),
                gid: rid(i),
                image: image
                    .as_ref()
                    .map(|im| self.image_rids(&mut rows, *idx, im)),
                action: RowAction::Delete,
            });
        }

        let targets = Rc::new(targets);
        if db.watching() || rows.pinning {
            let slots = rows.slots.iter().map(|s| s.idx).collect();
            cx.followers.plan(&targets, slots);
        }

        // Each retry replans all held rows. Only the last plan explains what still waits.
        cx.hold_reasons.clear();
        let mut said = BTreeMap::new();
        let mut wrote = 0;
        // The collections whose tables' unique indexes the plan has been told of.
        let mut told: BTreeSet<usize> = BTreeSet::new();
        // Of each collection a plan was to clear a value in, the fields other rows follow, and
        // whether synced ones do.
        let mut followed: BTreeMap<usize, BTreeMap<String, bool>> = BTreeMap::new();
        let mut round = 1;
        let failed = loop {
            let plan = loop {
                let plan = plan::order(&self.schema, &columns, &planned);
                let clears =
                    self.clears_followed(db, &rows, &targets, &plan.steps, &mut followed)?;
                if clears.is_empty() {
                    break plan;
                }
                // A new row's values are not named yet, so it may still go in with NULL there.
                for p in &planned {
                    let Some(i) = slot_of(p.gid) else { continue };
                    let Some(image) = &p.image else { continue };
                    if !clears.contains(&rows.slots[i].idx) {
                        continue;
                    }
                    for (f, synced) in &followed[&rows.slots[i].idx] {
                        if image.get(f).is_some_and(|v| *v != Value::Null)
                            && (*synced || !ends_null(&targets, i, f))
                        {
                            columns = columns.row_not_null(&p.collection, p.gid, f);
                        }
                    }
                }
            };
            let mut failed: BTreeSet<usize> = BTreeSet::new();
            said.append(&mut cx.hold_reasons);
            // What SQLite said of the row in an earlier round says more than the cycle does.
            let cycle = |cx: &mut Ctx, s: &Slot| {
                let reason = s.owner.and_then(|owner| said.get(&(s.idx, owner)));
                s.note_hold(cx, reason.copied().unwrap_or(HeldReason::ConstraintCycle));
            };
            for (_, g) in &plan.stuck {
                let Some(i) = slot_of(*g) else { continue };
                cycle(cx, &rows.slots[i]);
                failed.insert(i);
            }
            // Fields of rows found to refuse NULL. The plan being carried out does not know of
            // them. With each, the collection whose indexes may explain the refusal instead.
            let mut refusing: Vec<(&String, Gid, &String, Option<usize>)> = Vec::new();
            let mut ask: BTreeSet<usize> = BTreeSet::new();
            let mut around: Option<Around> = None;
            let mut last: HashMap<Gid, usize> = HashMap::new();
            for (n, step) in plan.steps.iter().enumerate() {
                let Some(i) = slot_of(step.gid) else { continue };
                let standing = rows.standing(&columns, step, i, targets.get(&i));
                if step.lets_go {
                    if last.is_empty() {
                        last.extend(plan.steps.iter().enumerate().map(|(n, s)| (s.gid, n)));
                    }
                    let until = last[&step.gid];
                    let mut now = match around.take() {
                        Some(now) => now,
                        None => Around::begin(cx, until, wrote)?,
                    };
                    if now.given.is_empty() {
                        // What was lost before it stays so if it is undone.
                        rows.lost.clear();
                    }
                    now.until = now.until.max(until);
                    now.given.insert(i);
                    around = Some(now);
                }
                let action = standing.as_ref().unwrap_or(&step.action);
                if !failed.contains(&i) {
                    if let Some(around) = &mut around {
                        let s = &rows.slots[i];
                        let lost = rows.lost.iter().find(|(lost, _)| *lost == i);
                        let key = s.key.as_ref().or(lost.map(|(_, key)| key));
                        around.before.push((i, key.cloned(), s.image.clone()));
                    }
                    let ok = match action {
                        RowAction::Nothing => true,
                        RowAction::Insert(row) => self.insert(cx, &mut rows, i, row)?,
                        RowAction::Update(fields) => self.update(cx, &mut rows, i, fields)?,
                        RowAction::Delete => self.delete(cx, &mut rows, &row_for, i)?,
                    };
                    if ok {
                        wrote += usize::from(*action != RowAction::Nothing);
                    } else {
                        failed.insert(i);
                        let s = &rows.slots[i];
                        let reason = s.owner.and_then(|o| cx.hold_reasons.get(&(s.idx, o)));
                        let unasked = taken(reason) && !told.contains(&s.idx);
                        let unasked = unasked.then_some(s.idx);
                        ask.extend(unasked);
                        // The plan knows the columns that refuse NULL by themselves, not a CHECK
                        // or a trigger that refuses it for some rows. A row refused with NULLs
                        // the plan put in it may go in whole after the rows it waited on, one of
                        // them parked instead.
                        if step.parked
                            && let RowAction::Insert(row) | RowAction::Update(row) = &step.action
                            && let Some(target) = targets.get(&i)
                        {
                            for (f, v) in row {
                                let whole = target.get(f).unwrap_or(&Value::Null);
                                if *v == Value::Null
                                    && *whole != Value::Null
                                    && columns.row_accepts_null(&step.collection, step.gid, f)
                                {
                                    refusing.push((&step.collection, step.gid, f, unasked));
                                }
                            }
                        }
                    }
                }
                if let Some(now) = around.take_if(|a| a.until == n) {
                    let keep = !db.spoiled() && now.given.is_disjoint(&failed);
                    if !keep {
                        wrote = now.wrote;
                    }
                    for i in now.end(cx, &mut rows, keep)? {
                        if failed.insert(i) {
                            cycle(cx, &rows.slots[i]);
                        }
                    }
                }
            }
            // A delete that waited for rows that went after it is made in another round.
            let mut closed = std::mem::take(&mut cx.follows_on) && round < RETRY_ROUNDS;
            // The indexes are read only once a write was refused for a value another row holds:
            // most tables have none the plan does not know, and an apply where nothing is refused
            // asks nothing.
            let mut explained: BTreeSet<usize> = BTreeSet::new();
            for idx in ask {
                told.insert(idx);
                let more = tables::uniques(db, self.collection(idx), columns.clone())?;
                if more != columns {
                    explained.insert(idx);
                    closed = true;
                }
                columns = more;
            }
            for (collection, gid, field, unasked) in refusing {
                // Refused for a value the next plan makes room for, the row may take the NULL.
                if unasked.is_some_and(|idx| explained.contains(&idx)) {
                    continue;
                }
                closed = true;
                columns = if round < RETRY_ROUNDS {
                    columns.row_not_null(collection, gid, field)
                } else {
                    columns.not_null(collection, field)
                };
            }
            round += 1;
            // Past RETRY_ROUNDS, each round but the last closes a column or reads a table's
            // indexes, each once, so the columns and tables bound the rounds, however many rows
            // wait.
            if !closed {
                break failed;
            }
            planned.retain(|p| slot_of(p.gid).is_some_and(|i| failed.contains(&i)));
            for p in &mut planned {
                let Some(i) = slot_of(p.gid) else { continue };
                let idx = rows.slots[i].idx;
                p.image = self
                    .load_image(db, &mut rows, i)?
                    .map(|image| self.image_rids(&mut rows, idx, &image));
                if let Some(target) = targets.get(&i) {
                    p.action = plan::write(Some(target), p.image.as_ref());
                }
            }
        };
        for &i in &failed {
            self.refused(db, &rows, i, &mut held)?;
        }
        for (c, g) in &held {
            db.exec(
                "INSERT OR IGNORE INTO main.fongo_held (collection, gid) VALUES (?1, ?2)",
                &[Value::Text(c.clone()), Value::Ref(*g)],
            )?;
        }
        self.note_unshown(cx, &mut session, &held, rows.pinning)?;
        db.check()?;
        Ok(wrote)
    }

    /// Notes in the images of the rows of `held`, which stay as they were, the fields of sets that
    /// change together whose merged value the row does not show. A write to such a set records it
    /// whole, so an edit of one field beside them would send what the row still holds of the
    /// others as written then, over what was received. As noted they are sent as received, unless
    /// the user edits them too. The write that brings a field to its target forgets the note.
    ///
    /// A field nothing was received for, or a value kept as this replica's own, is sent as the row
    /// has it, and one of a write not merged yet as that write does. A row whose target cannot be
    /// told is not collected.
    fn note_unshown<S: fongo_sync_core::source::Source>(
        &self,
        cx: &mut Ctx,
        session: &mut fongo_sync_core::eval::Session<'_, S>,
        held: &BTreeSet<(String, Gid)>,
        pinning: bool,
    ) -> Result<()> {
        let db = cx.db;
        let facts = Facts { db };
        let mut seen = BTreeSet::new();
        for (name, g) in held {
            let Some(idx) = self.registry.index(name) else {
                continue;
            };
            let c = self.collection(idx);
            let key_fields = key_fields(c);
            let sets = c.together.iter().flatten();
            let sets: Vec<&String> = sets.filter(|f| !key_fields.contains(f)).collect();
            if sets.is_empty() {
                continue;
            }
            let Ok(t) = session.target(name, *g) else {
                continue;
            };
            if !seen.insert((idx, t.canonical)) {
                continue;
            }
            let members = if t.live.is_empty() {
                &t.members
            } else {
                &t.live
            };
            let mut merged = Vec::new();
            for f in sets {
                if let Some((v, _)) = facts.register(&self.schema, name, members, f)? {
                    merged.push((f, v));
                }
            }
            for m in &t.members {
                for (key, _) in rows_of(db, name, *m)? {
                    let Some(mapped) = mapping(db, name, &key)? else {
                        continue;
                    };
                    let shown = self.image_gids(db, c, &mapped.image)?;
                    let mut image = mapped.image;
                    let mut noted = false;
                    for (f, v) in &merged {
                        if same(shown.get(*f).unwrap_or(&Value::Null), v)
                            || image::deferred(&image).any(|d| d == *f)
                            || image::strays(&image, &image).any(|s| s == *f)
                            || pinning && pinned(db, name, &key, f)?
                        {
                            continue;
                        }
                        image::mark_stray(&mut image, f);
                        noted = true;
                    }
                    if noted {
                        cx.looked_at(name, &key);
                        self.write_image(db, name, &key, &image)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// The collections in which `steps` set to NULL for a while a value that a row in the table
    /// holds and rows of any table follow by an ON UPDATE action. SQLite would carry the NULL
    /// into those, and a NULL there names nothing that would bring them back. A NULL the row is to
    /// end with is not for a while: the rows that follow it end with it too, unless they are
    /// synced. Those have values of their own to end with, which may be the one given up, and one
    /// that holds its own already is not written again. What is followed is read into `followed`,
    /// with one statement for each collection, only where a plan clears a value of it: most
    /// applies clear none.
    fn clears_followed(
        &self,
        db: &Db,
        rows: &Rows,
        targets: &HashMap<usize, Row>,
        steps: &[Step],
        followed: &mut BTreeMap<usize, BTreeMap<String, bool>>,
    ) -> Result<BTreeSet<usize>> {
        let mut clears = BTreeSet::new();
        for step in steps.iter().filter(|s| s.parked) {
            let RowAction::Update(fields) = &step.action else {
                continue;
            };
            let Some(i) = slot_of(step.gid) else { continue };
            let idx = rows.slots[i].idx;
            if fields.is_empty() || clears.contains(&idx) {
                continue;
            }
            let names = match followed.entry(idx) {
                Entry::Occupied(known) => known.into_mut(),
                Entry::Vacant(new) => {
                    new.insert(tables::followed(db, &self.registry, self.collection(idx))?)
                }
            };
            let cleared = |(f, synced): (&String, &bool)| {
                fields.contains_key(f) && (*synced || !ends_null(targets, i, f))
            };
            if names.iter().any(cleared) {
                clears.insert(idx);
            }
        }
        Ok(clears)
    }

    /// Notes, for a bounded step, the rows named before and after a write. A later mark may
    /// give a local id to a different entity. In particular, a merge can restore a reference
    /// the application just cleared, making that reference point at the new entity.
    fn named_by(&self, cx: &mut Ctx, rows: &Rows, i: usize) {
        let s = &rows.slots[i];
        let (Some(image), true) = (&s.image, cx.watch.is_some()) else {
            return;
        };
        let c = self.collection(s.idx);
        for f in &c.fields {
            if let (Some(t), Some(Value::Int(local))) =
                (self.target_of(c, &f.name), image.get(&f.name))
            {
                cx.looked_at(&self.collection(t).name, &minted_key(*local));
            }
        }
    }

    fn refused(
        &self,
        db: &Db,
        rows: &Rows,
        i: usize,
        held: &mut BTreeSet<(String, Gid)>,
    ) -> Result<()> {
        let s = &rows.slots[i];
        let name = &self.collection(s.idx).name;
        if let Some(owner) = s.owner {
            held.insert((name.clone(), owner));
        }
        if s.doomed
            && let Some(key) = &s.key
        {
            db.exec(
                "UPDATE main.fongo_ids SET doomed = 1 WHERE collection = ?1 AND key = ?2",
                &[Value::Text(name.clone()), Value::Text(key.clone())],
            )?;
        }
        Ok(())
    }

    fn load_image(&self, db: &Db, rows: &mut Rows, i: usize) -> Result<Option<Row>> {
        let s = &rows.slots[i];
        if s.image.is_none()
            && let Some(key) = &s.key
        {
            let image = mapping(db, &self.collection(s.idx).name, key)?.map(|m| m.image);
            rows.slots[i].image = image;
        }
        Ok(rows.slots[i].image.clone())
    }

    /// An image with each reference as the plan's name for the row it names.
    fn image_rids(&self, rows: &mut Rows, idx: usize, image: &Row) -> Row {
        let c = self.collection(idx);
        let mut out = image.clone();
        for (f, value) in image {
            if let (Some(t), Value::Int(k)) = (self.target_of(c, f), value) {
                out.insert(
                    f.clone(),
                    Value::Ref(rid(rows.existing(t, &minted_key(*k)))),
                );
            }
        }
        out
    }

    /// The plan's name for the row that stands for entity `g` of collection `t`.
    fn row_for(
        &self,
        db: &Db,
        rows: &mut Rows,
        row_for: &mut BTreeMap<(usize, Gid), usize>,
        doomed: &BTreeMap<(usize, String), (Gid, Gid)>,
        t: usize,
        g: Gid,
    ) -> Result<Gid> {
        if let Some(&i) = row_for.get(&(t, g)) {
            return Ok(rid(i));
        }
        let name = &self.collection(t).name;
        let Some((key, _)) = rows_of(db, name, g)?
            .into_iter()
            .find(|(key, was_doomed)| !was_doomed && !doomed.contains_key(&(t, key.clone())))
        else {
            return Ok(MISSING);
        };
        let i = rows.existing(t, &key);
        row_for.insert((t, g), i);
        Ok(rid(i))
    }

    /// A planned row's values as the table takes them: each reference as the local id of the
    /// row it names. A minted row may name itself in the insert that gives it `new_id`.
    /// Only that insert may use the id until the write succeeds. Return `None` for any
    /// missing target or a NaN, which SQLite would store as NULL.
    fn to_local(&self, rows: &Rows, i: usize, row: &Row, new_id: Option<i64>) -> Option<Row> {
        let c = self.collection(rows.slots[i].idx);
        let mut out = row.clone();
        for (f, value) in row {
            if matches!(value, Value::Real(r) if r.is_nan()) {
                return None;
            }
            if let (Some(_), Value::Ref(g)) = (self.target_of(c, f), value) {
                let target = slot_of(*g)?;
                let local = match new_id {
                    Some(id) if target == i => id,
                    _ => local_of(rows.slots[target].key.as_ref()?)?,
                };
                out.insert(f.clone(), Value::Int(local));
            }
        }
        Some(out)
    }

    /// The local key and image after SQLite applied the columns' affinities. An edit
    /// must find the mapping under the key the capture triggers will record, even if
    /// another replica stores a key field as a different type.
    fn stored_row(
        &self,
        db: &Db,
        idx: usize,
        mut key: String,
        mut image: Row,
        wrote: &Row,
    ) -> Result<(String, Row)> {
        let c = self.collection(idx);
        let Some(row) = tables::read_row(db, c, &key)? else {
            return Ok((key, image));
        };
        if let Key::Natural { fields } = &c.key
            && fields.iter().any(|f| {
                wrote
                    .get(f)
                    .zip(row.get(f))
                    .is_some_and(|(v, stored)| !same(v, stored))
            })
        {
            let parts: Vec<_> = fields.iter().map(|f| row[f].clone()).collect();
            key = tables::natural_key(db, c, &parts)?.ok_or_else(|| {
                Error::Registry(format!("the stored key of `{}` cannot be recorded", c.name))
            })?;
        }
        for (f, wrote) in wrote {
            if let Some(v) = row.get(f) {
                image.insert(f.clone(), v.clone());
                if db.watching() && !same(v, wrote) {
                    image::mark_stray(&mut image, f);
                }
            }
        }
        Ok((key, image))
    }

    /// A local id for a row of minted collection `c` that no row holds and no mapping names:
    /// one past the highest of those, and past the highest id an `AUTOINCREMENT` table has
    /// given, which it never gives again. Where the highest is the largest integer, the
    /// greatest id below it that is free; none where the table's own sequence is spent, as
    /// SQLite then refuses the application's inserts too.
    fn free_id(
        &self,
        db: &Db,
        sequence: &mut Option<bool>,
        c: &crate::registry::Collection,
        column: &str,
    ) -> Result<Option<i64>> {
        let (col, table) = (quoted(column), main_table(&c.table));
        let name = [Value::Text(c.name.clone())];
        let sequence = match *sequence {
            Some(there) => there,
            None => *sequence.insert(
                !db.query(
                    "SELECT 1 FROM main.sqlite_master WHERE name = 'sqlite_sequence'",
                    &[],
                )?
                .is_empty(),
            ),
        };
        let given = if !sequence {
            None
        } else {
            let seq = db.query(
                "SELECT seq FROM main.sqlite_sequence WHERE name = ?1 COLLATE NOCASE",
                &[Value::Text(c.table.clone())],
            )?;
            match seq.first().map(|r| &r[0]) {
                Some(Value::Int(n)) => Some(*n),
                _ => None,
            }
        };
        let highest = db.query(
            &format!(
                "SELECT max(COALESCE((SELECT max({col}) FROM {table}), 0),
                            COALESCE((SELECT max(local) FROM main.fongo_ids WHERE collection = ?1), 0))"
            ),
            &name,
        )?;
        let highest = match highest.first().map(|r| &r[0]) {
            Some(Value::Int(n)) => (*n).max(given.unwrap_or(0)),
            _ => given.unwrap_or(0),
        };
        if let Some(next) = highest.checked_add(1) {
            return Ok(Some(next));
        }
        if given == Some(i64::MAX) {
            return Ok(None);
        }
        // Down from the top, one id at a time, to the first that is free: the ids in use up
        // there are the few given this way, so this reads those and not the table.
        let free = db.query(
            &format!(
                "WITH RECURSIVE down (id, used) AS (
                    SELECT {top}, 1
                    UNION ALL
                    SELECT id - 1,
                           EXISTS (SELECT 1 FROM {table} WHERE {col} = down.id - 1)
                           OR EXISTS (SELECT 1 FROM main.fongo_ids
                                       WHERE collection = ?1 AND local = down.id - 1)
                      FROM down WHERE used AND id > 1)
                 SELECT id FROM down WHERE NOT used",
                top = i64::MAX
            ),
            &name,
        )?;
        Ok(match free.first().map(|r| &r[0]) {
            Some(Value::Int(n)) => Some(*n),
            _ => None,
        })
    }

    /// Makes row `i`'s write, `meant` to change that row alone. An error that ends the operation
    /// says which row it was at: the failure may be of something a trigger of the application's
    /// keeps, and its own message then names neither.
    fn write(
        &self,
        cx: &mut Ctx,
        rows: &mut Rows,
        i: usize,
        (sql, params): (&str, &[Value]),
        meant: Meant,
    ) -> Result<ApplicationWrite> {
        let s = &rows.slots[i];
        let at = s.named(&self.collection(s.idx).table);
        let by = (s.idx, s.owner.unwrap_or(s.report));
        let written = self
            .write_apart(cx, rows, Some(by), (sql, params), meant)
            .map_err(|e| ending(e, &format!("writing {at}")))?;
        Ok(written.unwrap_or(ANSWERED))
    }

    /// Makes a write to an application's table, and keeps what the database changes in answer to
    /// it, by a trigger of the application's or a foreign key, from passing for the user's edits.
    ///
    /// Nothing marks such a change, as capture is paused, so the row would differ from its image,
    /// and the next collect of the row for any other reason would send it as an edit made then,
    /// which wins over what this replica received. So the image takes it: a later edit sends what
    /// the user changed and no more, while what was merged stands in the facts, and shows again
    /// once the row is next brought to its target. A row so removed gives up its mapping, or
    /// a row made later at the id it frees would be taken for its entity. A row so made is left
    /// to [`Replica::record_made`].
    ///
    /// A write that would leave its own row otherwise than it means to, one whose row is deleted at
    /// once or a delete whose row is put back, is not made, as one that is skipped.
    ///
    /// Where the change would overwrite or remove a local edit not collected yet, or a value kept
    /// as this replica's own ([`Resume::Baseline`](crate::Resume::Baseline)), which are nowhere
    /// else, the write is not made, and `None` returned: its row waits until that edit is
    /// collected, or the value given up. A trigger may raise a greatest value it put there itself
    /// ([`Replica::raises`]).
    ///
    /// Which rows changed is found by rehearsing the write with the capture triggers marking. Only
    /// an operation in which a write was seen to change more rows than its own does so, and only
    /// where [`tables::others_write`] finds that they may be synced ones: it is undone and started
    /// again. In any other, this costs no statement.
    fn write_apart(
        &self,
        cx: &mut Ctx,
        rows: &mut Rows,
        by: Option<Writer>,
        (sql, params): (&str, &[Value]),
        meant: Meant,
    ) -> Result<Option<ApplicationWrite>> {
        let db = cx.db;
        if !db.watching() {
            let written = db.write_application(sql, params)?;
            if db.strayed() {
                let others = match cx.others {
                    Some(others) => others,
                    None => {
                        *cx.others
                            .insert(tables::others_write(db, &self.registry, cx.replacing)?)
                    }
                };
                if others {
                    return Err(db.watch());
                }
            }
            return Ok(Some(written));
        }
        let written = self.write_rehearsed(cx, rows, by, (sql, params), meant)?;
        db.exec("RELEASE fongo_rehearsal", &[])?;
        Ok(written)
    }

    /// [`Replica::write_apart`] in an operation that rehearses its writes. It leaves the savepoint
    /// of [`Db::rehearse`] open.
    fn write_rehearsed(
        &self,
        cx: &mut Ctx,
        rows: &mut Rows,
        by: Option<Writer>,
        (sql, params): (&str, &[Value]),
        meant: Meant,
    ) -> Result<Option<ApplicationWrite>> {
        let db = cx.db;
        let rehearsed = db.rehearse(sql, params, |db, before| {
            let mut found = BTreeMap::new();
            // The rows found whose text no change can carry as it is written.
            let mut unsendable = BTreeSet::new();
            let mut known = true;
            for r in db.query(
                "SELECT collection, CAST(key AS BLOB) FROM main.fongo_dirty WHERE seq > ?1",
                &[Value::Int(before)],
            )? {
                let Some(idx) = self.registry.index(as_text(&r[0])?) else {
                    continue;
                };
                // A key that is not UTF-8 names no row the kernel maps, and no edit of it can be
                // sent: one held back would go with the row, and one made would stand for nothing.
                let Ok(key) = std::str::from_utf8(as_blob(&r[1])?) else {
                    known = false;
                    continue;
                };
                let altered = db.altered();
                let row = tables::read_row(db, self.collection(idx), key)?;
                if db.altered() != altered {
                    unsendable.insert((idx, key.to_string()));
                }
                found.insert((idx, key.to_string()), row);
            }
            let there = |idx: usize, key: &str| -> Result<bool> {
                Ok(tables::read_row(db, self.collection(idx), key)?.is_some())
            };
            let done = match &meant {
                Meant::Row { idx, key, stays } => there(*idx, key)? == *stays,
                // One a trigger moved to another key is still a row, of the record of that key.
                Meant::Fields { idx, to, .. } => {
                    let left = || {
                        db.query(
                            "SELECT 1 FROM main.fongo_dirty
                              WHERE collection = ?1 AND key = ?2 AND gone = ?3",
                            &[
                                Value::Text(self.collection(*idx).name.clone()),
                                Value::Text(to.to_string()),
                                Value::Int(tables::MOVED),
                            ],
                        )
                    };
                    there(*idx, to)? || !left()?.is_empty()
                }
                Meant::Unmapped { .. } => true,
            };
            Ok((found, unsendable, known, done))
        })?;
        let Some((rehearsed, unsendable, known, done)) = rehearsed else {
            // The database refuses the write, or the capture triggers do for a row it sets off
            // that they cannot name, as at a key that is a blob: with capture paused it would be
            // made, and what else it changed go unseen.
            db.exec("SAVEPOINT fongo_unseen", &[])?;
            let written = db.write_application(sql, params)?;
            let unseen = !matches!(written, ApplicationWrite::Refused(_)) && db.strayed();
            if unseen {
                db.exec("ROLLBACK TO fongo_unseen", &[])?;
            }
            db.exec("RELEASE fongo_unseen", &[])?;
            return Ok((!unseen).then_some(written));
        };
        if !done {
            return Ok(Some(ApplicationWrite::Changed(0)));
        }
        if !known {
            return Ok(None);
        }
        let mut strays = Vec::new();
        let mut made = Vec::new();
        for ((idx, key), now) in &rehearsed {
            let (mut to, mut fields) = (key, None);
            let moved;
            match &meant {
                Meant::Row { idx: i, key: k, .. } if i == idx && k == key => continue,
                Meant::Fields {
                    idx: i,
                    from,
                    to: at,
                    fields: set,
                } if i == idx && (from == key || at == key) => {
                    if from != key {
                        continue;
                    }
                    moved = at.to_string();
                    to = &moved;
                    fields = Some((*set).clone());
                }
                Meant::Unmapped {
                    idx: Some(i),
                    field,
                    to: local,
                } if i == idx && mapping(db, &self.collection(*idx).name, key)?.is_none() => {
                    fields = Some(Row::from([(field.to_string(), Value::Int(*local))]));
                    let c = self.collection(*idx);
                    if let Key::Natural { fields: parts } = &c.key
                        && parts.iter().any(|p| p == field)
                        && let Some(was) = tables::read_row(db, c, key)?
                    {
                        let part = |p: &String| match p == field {
                            true => Value::Int(*local),
                            false => was[p].clone(),
                        };
                        let parts: Vec<Value> = parts.iter().map(part).collect();
                        if let Some(key) = tables::natural_key(db, c, &parts)? {
                            moved = key;
                            to = &moved;
                        }
                    }
                }
                _ => {}
            }
            let Some(was) = tables::read_row(db, self.collection(*idx), key)? else {
                if now.is_some() {
                    cx.looked_at(&self.collection(*idx).name, key);
                    made.push((*idx, key.clone()));
                }
                continue;
            };
            strays.push(Stray {
                idx: *idx,
                key: key.clone(),
                was,
                meant: fields,
                to: to.clone(),
            });
        }
        // A row the write itself took to another key is no trigger's.
        made.retain(|(idx, key)| {
            let itself = |s: &Stray| s.meant.is_some() && s.idx == *idx && s.to == *key;
            !strays.iter().any(itself)
        });
        // One that cannot be recorded, or what the trigger put in it kept, could never be told from
        // the user's. Nor could one there before that this write changes, whose image is to take it
        // or which is then kept, or recorded, anew.
        let row_now = |at: &(usize, String)| rehearsed.get(at).and_then(Option::as_ref);
        let too_long = |at: &(usize, String), row: &Row| {
            image::too_long(&self.collection(at.0).name, &at.1, row, db.length_limit()).is_some()
        };
        let unsent = |at: &(usize, String), row: &Row| {
            unsendable.contains(at) && self.shared_record(at.0, row)
        };
        for at in &made {
            if row_now(at).is_some_and(|row| too_long(at, row) || unsent(at, row)) {
                return Ok(None);
            }
        }
        for stray in &strays {
            let at = (stray.idx, stray.to.clone());
            if let Some(now) = row_now(&at).filter(|now| !stray.changed(now).is_empty())
                && (too_long(&at, now)
                    || unsent(&at, now)
                        && mapping(db, &self.collection(stray.idx).name, &stray.key)?.is_none())
            {
                return Ok(None);
            }
        }
        for stray in &strays {
            cx.looked_at(&self.collection(stray.idx).name, &stray.key);
        }
        if let Meant::Row {
            idx, stays: false, ..
        } = &meant
            && self.takes_along(cx, rows, *idx, &strays, &rehearsed)?
        {
            return Ok(Some(ApplicationWrite::Followed));
        }
        let own = match &meant {
            Meant::Fields {
                idx,
                from,
                to,
                fields,
            } => Some((*idx, *from, *to, *fields)),
            _ => None,
        };
        let moved: Vec<Moved> = strays
            .iter()
            .map(|s| Moved {
                idx: s.idx,
                key: &s.key,
                was: &s.was,
                wrote: own
                    .filter(|(idx, from, ..)| *idx == s.idx && *from == s.key)
                    .map(|(.., fields)| fields),
                to: &s.to,
                now: rehearsed
                    .get(&(s.idx, s.to.clone()))
                    .and_then(|r| r.as_ref()),
            })
            .collect();
        let row_at = |at: &(usize, String)| rehearsed.get(at).cloned().flatten();
        let takes = self.carries(cx, by, &moved, &mut made, rows.pinning, row_at)?;
        let Some(takes) = takes else {
            return Ok(Some(ApplicationWrite::Followed));
        };
        for stray in &strays {
            let now = rehearsed.get(&(stray.idx, stray.to.clone()));
            if self.overwrites(db, stray, now, rows.pinning)? {
                return Ok(None);
            }
        }
        if cx.vanished.is_none() {
            cx.vanished = Some(self.vanished(db)?);
        }
        // The write runs the triggers again, and one that goes by chance, by the time or by the
        // connection's count of changes may do otherwise than it did: to a row it changed then, or
        // to one it did not reach. Where it did nothing then, and does nothing now, which costs
        // nothing to tell, there is no more to ask.
        let mut written = None;
        if strays.is_empty() {
            let made = db.write_application(sql, params)?;
            let alone = matches!(made, ApplicationWrite::Refused(_)) || !db.strayed();
            if alone || !self.holds_own(cx, rows.pinning)? {
                written = Some(made);
            } else {
                db.exec("ROLLBACK TO fongo_rehearsal", &[])?;
            }
        } else if !self.holds_own(cx, rows.pinning)? {
            written = Some(db.write_application(sql, params)?);
        }
        let written = match written {
            Some(written) => written,
            None => {
                let reached = |at: &(usize, String)| {
                    let to = |s: &Stray| s.idx == at.0 && s.to == at.1;
                    rehearsed.contains_key(at) || strays.iter().any(to)
                };
                let goes = |at: &(usize, String)| matches!(rehearsed.get(at), Some(None));
                db.exec("SAVEPOINT fongo_again", &[])?;
                let written = if rows.pinning || cx.watch.is_none() {
                    self.write_marking(cx, (sql, params), reached, goes)?
                } else {
                    let to = strays.iter().map(|s| (s.idx, s.to.clone()));
                    let seen = rehearsed.keys().cloned().chain(to).collect();
                    self.write_counting(cx, (sql, params), &seen)?
                };
                let mut taken = written.is_none();
                if matches!(written, Some(ApplicationWrite::Changed(_))) {
                    for stray in &strays {
                        let now = tables::read_row(db, self.collection(stray.idx), &stray.to)?;
                        taken |= self.overwrites(db, stray, Some(&now), rows.pinning)?;
                    }
                }
                if taken {
                    db.exec("ROLLBACK TO fongo_again", &[])?;
                }
                db.exec("RELEASE fongo_again", &[])?;
                match written {
                    Some(written) if !taken => written,
                    _ => return Ok(None),
                }
            }
        };
        if !matches!(written, ApplicationWrite::Refused(_)) {
            for stray in &strays {
                self.take_stray(cx, rows, stray)?;
            }
            if db.strayed() {
                self.take_untold(cx, rows, &meant, &strays)?;
            }
            cx.made.extend(made);
            self.note_carried(cx, by, own, takes)?;
        }
        Ok(Some(written))
    }

    /// Whether any row holds what nothing else does: a value kept as this replica's own, where any
    /// row is `pinning` one, or a local edit not collected yet. An apply collects first, so few
    /// edits are left then: those held back. A bounded step leaves any number, and where there is a
    /// kept value puts them all aside around each write ([`Replica::write_marking`]), and else only
    /// reads them ([`Replica::write_counting`]).
    fn holds_own(&self, cx: &Ctx, pinning: bool) -> Result<bool> {
        Ok(pinning
            || !cx
                .db
                .query("SELECT 1 FROM main.fongo_dirty LIMIT 1", &[])?
                .is_empty())
    }

    /// Makes a write to an application's table with the capture triggers marking, so that the
    /// write itself says which rows it reached, whatever its triggers did when it was rehearsed,
    /// and then takes its marks away. `None`, for the caller to undo it all, where it reached a row
    /// that holds a value kept as this replica's own or an edit not collected yet, but for those
    /// `reached` tells of: nothing was read of what such a row held. The statements are as many
    /// however many such rows there are.
    ///
    /// No mark tells of a row a REPLACE removes through an index capture cannot look in
    /// ([`Db::untold`]). So of a collection with one, `None` too where such a row was there
    /// before the write and is not after, but for those that `goes` says it was seen to remove.
    ///
    /// The marks there were are put aside meanwhile, under names no collection has: a REPLACE runs
    /// no delete trigger, and tells of no row it removes that has a mark ([`Db::rehearse`]).
    fn write_marking(
        &self,
        cx: &mut Ctx,
        (sql, params): (&str, &[Value]),
        reached: impl Fn(&(usize, String)) -> bool,
        goes: impl Fn(&(usize, String)) -> bool,
    ) -> Result<Option<ApplicationWrite>> {
        let db = cx.db;
        let count = meta_get(db, WRITTEN)?;
        db.exec(
            "UPDATE main.fongo_dirty SET collection = '$' || collection",
            &[],
        )?;
        let untold = db.untold.borrow().clone();
        let absent = self.absent(db, untold.iter().copied(), true)?;
        meta_set(db, APPLYING, Value::Int(0))?;
        let written = db.write_application(sql, params)?;
        meta_set(db, APPLYING, Value::Int(1))?;
        // A bounded step has looked at each such row: where its edit was left to a later step, this
        // one is made again with it, and its edit is sent before it goes.
        let mut went = self.absent(db, untold, true)?;
        went.retain(|at| !absent.contains(at) && !goes(at));
        if !went.is_empty() {
            for (idx, key) in went {
                cx.looked_at(&self.collection(idx).name, &key);
            }
            return Ok(None);
        }
        for r in db.query(
            "SELECT d.collection, CAST(d.key AS BLOB) FROM main.fongo_dirty AS d
              WHERE substr(d.collection, 1, 1) <> '$'
                AND (EXISTS (SELECT 1 FROM main.fongo_pins AS p
                              WHERE p.collection = d.collection AND p.key = d.key)
                     OR EXISTS (SELECT 1 FROM main.fongo_dirty AS w
                                 WHERE w.collection = '$' || d.collection AND w.key = d.key))",
            &[],
        )? {
            let idx = self.registry.index(as_text(&r[0])?);
            let key = std::str::from_utf8(as_blob(&r[1])?).ok();
            let at = idx.zip(key.map(str::to_string));
            if !at.is_some_and(|at| reached(&at)) {
                return Ok(None);
            }
        }
        db.exec(
            "DELETE FROM main.fongo_dirty WHERE substr(collection, 1, 1) <> '$'",
            &[],
        )?;
        db.exec(
            "UPDATE main.fongo_dirty SET collection = substr(collection, 2)",
            &[],
        )?;
        // No mark is left of the writes counted, and an application is told of the count.
        if let Some(count @ Value::Int(_)) = count {
            meta_set(db, WRITTEN, count)?;
        }
        Ok(Some(written))
    }

    /// [`Replica::write_marking`] in a bounded step where no value is kept: the edits left to later
    /// steps, however many, stay where they are, but for the marks of the rows `seen` as the write
    /// was tried. A write the capture triggers mark takes a later number, so the sums of the marks
    /// numbered before are others once it reached a row with one. Only of a row a REPLACE removes is
    /// that not so, and where one may be made the marks are read for rows that went, twice. `None`
    /// has the step made again with the edits of the rows reached, where later steps were to take
    /// them: they are sent before the write is made.
    fn write_counting(
        &self,
        cx: &mut Ctx,
        (sql, params): (&str, &[Value]),
        seen: &BTreeSet<(usize, String)>,
    ) -> Result<Option<ApplicationWrite>> {
        let db = cx.db;
        let count = meta_get(db, WRITTEN)?;
        // Past every mark there is, also where the count was lost.
        let before = Value::Int(tables::next_write(db)?);
        let mut aside = Vec::new();
        for (idx, key) in seen {
            let at = [
                Value::Text(self.collection(*idx).name.clone()),
                Value::Text(key.clone()),
            ];
            for mark in db.query(
                "SELECT collection, key, at, gone, seq, cleared FROM main.fongo_dirty
                  WHERE collection = ?1 AND key = ?2",
                &at,
            )? {
                db.exec(
                    "DELETE FROM main.fongo_dirty WHERE collection = ?1 AND key = ?2",
                    &at,
                )?;
                aside.push(mark);
            }
        }
        let sums = || {
            db.query(
                "SELECT count(*), sum(gone), sum(cleared) FROM main.fongo_dirty WHERE seq <= ?1",
                std::slice::from_ref(&before),
            )
        };
        let replaced = || match db.replaces.get() {
            true => self.absent(db, 0..self.registry.collections().len(), false),
            false => Ok(BTreeSet::new()),
        };
        let (stood, absent) = (sums()?, replaced()?);
        meta_set(db, APPLYING, Value::Int(0))?;
        let written = db.write_application(sql, params)?;
        meta_set(db, APPLYING, Value::Int(1))?;
        let mut went = replaced()?;
        went.retain(|at| !absent.contains(at));
        if !went.is_empty() || sums()? != stood {
            for (idx, key) in went {
                cx.looked_at(&self.collection(idx).name, &key);
            }
            for r in db.query(
                "SELECT collection, CAST(key AS BLOB) FROM main.fongo_dirty WHERE seq > ?1",
                std::slice::from_ref(&before),
            )? {
                if let Ok(key) = std::str::from_utf8(as_blob(&r[1])?) {
                    cx.looked_at(as_text(&r[0])?, key);
                }
            }
            return Ok(None);
        }
        db.exec(
            "DELETE FROM main.fongo_dirty WHERE seq > ?1",
            std::slice::from_ref(&before),
        )?;
        for mark in aside {
            db.exec(
                "INSERT INTO main.fongo_dirty (collection, key, at, gone, seq, cleared)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                &mark,
            )?;
        }
        if let Some(count @ Value::Int(_)) = count {
            meta_set(db, WRITTEN, count)?;
        }
        Ok(Some(written))
    }

    /// What [`tables::absent`] finds of each of `collections`.
    fn absent(
        &self,
        db: &Db,
        collections: impl IntoIterator<Item = usize>,
        aside: bool,
    ) -> Result<BTreeSet<(usize, String)>> {
        let mut absent = BTreeSet::new();
        for idx in collections {
            let keys = tables::absent(db, self.collection(idx), aside)?;
            absent.extend(keys.into_iter().map(|key| (idx, key)));
        }
        Ok(absent)
    }

    /// What [`tables::vanished`] finds of each collection that may lose a row untold.
    fn vanished(&self, db: &Db) -> Result<BTreeSet<(usize, String)>> {
        let mut vanished = BTreeSet::new();
        for idx in db.untold.borrow().iter().copied() {
            let keys = tables::vanished(db, self.collection(idx))?;
            vanished.extend(keys.into_iter().map(|key| (idx, key)));
        }
        Ok(vanished)
    }

    /// Lets go of the rows that a write, `meant` to change others, has just removed untold
    /// ([`Db::untold`]), as [`Replica::take_stray`] does of the `strays` it was seen to. Each holds
    /// nothing of its own, or the write would have been undone. Known still, the row would be taken
    /// for one the user deleted once it is looked for, and a row made later at the key for its
    /// record. One that was not there before this operation is left: the user may have deleted it
    /// so, and a resume then finds that. A statement for each collection that may lose one.
    fn take_untold(
        &self,
        cx: &mut Ctx,
        rows: &mut Rows,
        meant: &Meant,
        strays: &[Stray],
    ) -> Result<()> {
        let db = cx.db;
        let now = self.vanished(db)?;
        let before = cx.vanished.take().unwrap_or_default();
        for (idx, key) in now.difference(&before) {
            let itself = match meant {
                Meant::Row { idx: i, key: k, .. } => i == idx && k == key,
                Meant::Fields { idx: i, from, .. } => i == idx && from == key,
                Meant::Unmapped { .. } => false,
            };
            if itself || strays.iter().any(|s| s.idx == *idx && s.key == *key) {
                continue;
            }
            let c = self.collection(*idx);
            cx.looked_at(&c.name, key);
            match mapping(db, &c.name, key)? {
                Some(m) => self.let_go_of(cx, rows, (*idx, key), m.gid)?,
                None => {
                    forget_made(db, &c.name, key)?;
                }
            }
        }
        cx.vanished = Some(before.intersection(&now).cloned().collect());
        Ok(())
    }

    /// Has a row that a trigger of the application's removed stand for entity `gid` no more.
    fn let_go_of(
        &self,
        cx: &mut Ctx,
        rows: &mut Rows,
        (idx, key): (usize, &str),
        gid: Gid,
    ) -> Result<()> {
        let c = self.collection(idx);
        cx.db.exec(
            "DELETE FROM main.fongo_ids WHERE collection = ?1 AND key = ?2",
            &[Value::Text(c.name.clone()), Value::Text(key.into())],
        )?;
        // An earlier build may have left it, and it would be taken for that of the next row made at
        // the key.
        forget_made(cx.db, &c.name, key)?;
        cx.touch(idx, key, gid, true);
        rows.lose(idx, key);
        Ok(())
    }

    /// Whether a delete of a row of collection `idx`, found to change `strays` as `rehearsed` has
    /// them, has a foreign key remove or change a synced row through tables outside the registry.
    /// Nothing says so of the row, which every other replica keeps, so the delete waits as it does
    /// where the row names the one deleted itself. One that is to go too goes first, in this round
    /// or the next; a field given what the row is to hold is no change.
    fn takes_along(
        &self,
        cx: &mut Ctx,
        rows: &Rows,
        idx: usize,
        strays: &[Stray],
        rehearsed: &BTreeMap<(usize, String), Option<Row>>,
    ) -> Result<bool> {
        let mut taken = false;
        for stray in strays {
            let slot = rows.existing.get(&(stray.idx, stray.key.clone())).copied();
            let goes = slot.is_some_and(|i| rows.slots[i].doomed);
            let changed = match rehearsed.get(&(stray.idx, stray.to.clone())) {
                Some(Some(now)) => {
                    let target = slot.and_then(|i| cx.followers.target(i));
                    let due = |f: &String| target.is_some_and(|t| t.get(f) == now.get(f));
                    !goes && stray.changed(now).iter().any(|f| !due(f))
                }
                _ => true,
            };
            if !changed {
                continue;
            }
            if cx.beyond.is_none() {
                cx.beyond = Some(tables::cascades_beyond(cx.db, &self.registry)?);
            }
            let reached = |beyond: &BTreeSet<_>| beyond.contains(&(idx, stray.idx));
            if cx.beyond.as_ref().is_some_and(reached) {
                taken = true;
                cx.follows_on |= goes;
            }
        }
        Ok(taken)
    }

    /// Whether `row` of collection `idx` is of a record another replica may have written: one known
    /// by a natural key, or by an identity the row has.
    pub(crate) fn shared_record(&self, idx: usize, row: &Row) -> bool {
        let c = self.collection(idx);
        let holds = |f: &String| row.get(f).is_some_and(|v| *v != Value::Null);
        matches!(c.key, Key::Natural { .. }) || c.identity.iter().any(|set| set.iter().all(holds))
    }

    /// Records the rows a trigger of the application's made as rows found at a first install are,
    /// but as writes older than those, and with nothing that could win whatever its clock: a stamp
    /// dates nothing of it, and a greatest value is left out. Nothing stands for such a row, so the user's first edit of it would
    /// send it whole as made then, and what the trigger put in it would replace what another
    /// replica wrote for the same record; the record could not show here either, its key being
    /// taken. That can be of a record known by a natural key, or by an identity the row has: any
    /// other row is no other replica's, and stays unsent until the user edits it or a row that is
    /// sent names it ([`Replica::take_named`]). The user's edit may give it an identity, so what the
    /// trigger put in it is kept, for the collect to send as the user's only what the user changed.
    /// Returns the entities recorded.
    pub(crate) fn record_made(&self, cx: &mut Ctx) -> Result<BTreeSet<(String, Gid)>> {
        let db = cx.db;
        let mut records = Vec::new();
        for (idx, key) in std::mem::take(&mut cx.made) {
            let c = self.collection(idx);
            // The write that made it may have been undone, or its row mapped or removed since.
            let Some(row) = tables::read_row(db, c, &key)? else {
                continue;
            };
            if mapping(db, &c.name, &key)?.is_some() || marked_at(db, &c.name, &key)?.is_some() {
                continue;
            }
            if !self.shared_record(idx, &row) {
                keep_made(db, &c.name, &key, &row)?;
                continue;
            }
            records.push(Found {
                idx,
                key,
                gid: None,
                seq: 0,
                row,
                made: true,
            });
        }
        if records.is_empty() {
            return Ok(BTreeSet::new());
        }
        let Edits::Recorded(set, _) = self.adopt_edits(cx, &records)? else {
            return Ok(BTreeSet::new());
        };
        for r in &records {
            if let Some(m) = mapping(db, &self.collection(r.idx).name, &r.key)? {
                cx.touch(r.idx, &r.key, m.gid, false);
            }
        }
        Ok(set)
    }

    /// Whether a change to a row, which then holds `now`, takes away a local edit that is not
    /// collected, or where any row is `pinning` one, a value kept as this replica's own, but for a
    /// greatest value a trigger put there that is only raised ([`Replica::raises`]).
    fn overwrites(
        &self,
        db: &Db,
        stray: &Stray,
        now: Option<&Option<Row>>,
        pinning: bool,
    ) -> Result<bool> {
        let name = &self.collection(stray.idx).name;
        let changed = match now {
            Some(Some(now)) => stray.changed(now),
            // The row is gone, or not where the kernel would have it.
            _ => stray.was.keys().cloned().collect(),
        };
        if pinning {
            let pins = kept_own(db, name, &stray.key)?;
            let taken = match now {
                Some(Some(now)) => {
                    let put = self.put(stray, now, &pins);
                    !put.is_empty() && !self.raises(db, stray, now, &pins, &put)?
                }
                _ => !pins.is_empty(),
            };
            if taken {
                return Ok(true);
            }
        }
        if changed.is_empty() && matches!(now, Some(Some(_))) {
            return Ok(false);
        }
        let Some((_, gone)) = marked_at(db, name, &stray.key)? else {
            return Ok(false);
        };
        let Some(m) = mapping(db, name, &stray.key)?.filter(|_| !gone) else {
            return Ok(true);
        };
        let edited = |f: &String| !same(&stray.was[f], m.image.get(f).unwrap_or(&Value::Null));
        Ok(!matches!(now, Some(Some(_))) || changed.iter().any(edited))
    }

    /// Whether field `f` of collection `idx` is merged by greatest value.
    fn greatest(&self, idx: usize, f: &str) -> bool {
        let is = |k: &Field| k.name == *f && k.strategy == Strategy::Max;
        self.collection(idx).fields.iter().any(is)
    }

    /// What a change to a row, which then holds `now`, put in place of `pins`, the values it keeps
    /// as this replica's own. The kernel's own write may set one too, for it to give way for a
    /// while or to put it back, and a trigger answer that. What one puts there while the value
    /// gives way counts only where it is greater: the value is put back over any other.
    fn put(&self, stray: &Stray, now: &Row, pins: &Row) -> Row {
        let put = |(f, kept): (&String, &Value)| {
            let is = now.get(f).unwrap_or(&Value::Null);
            let counts = match stray.meant.as_ref().and_then(|m| m.get(f)) {
                Some(wrote) if same(is, wrote) => false,
                Some(wrote) => {
                    same(wrote, kept)
                        || self.greatest(stray.idx, f) && is.total_cmp(kept) == Ordering::Greater
                }
                None => !same(is, stray.was.get(f).unwrap_or(&Value::Null)),
            };
            counts.then(|| (f.clone(), is.clone()))
        };
        pins.iter().filter_map(put).collect()
    }

    /// Whether what a change to a row, which then holds `now`, `put` in place of `pins`, the values
    /// kept as this replica's own, does no more than raise greatest values that a trigger of the
    /// application's put there: that is the trigger's to do again, and what it puts there is
    /// kept in its turn. Nothing else holds such a value, so it is not to go or to fall, nor to
    /// be taken for that of a row the trigger puts in its place, which another identity tells. What
    /// the user kept ([`Resume::Baseline`](crate::Resume::Baseline)), the image does not note as a
    /// trigger's.
    fn raises(&self, db: &Db, stray: &Stray, now: &Row, pins: &Row, put: &Row) -> Result<bool> {
        let c = self.collection(stray.idx);
        let set = |f: &String| stray.meant.as_ref().and_then(|m| m.get(f));
        let stands = |f: &String| {
            let is = now.get(f).unwrap_or(&Value::Null);
            match set(f) {
                Some(wrote) => alike(is, wrote),
                None => same(is, stray.was.get(f).unwrap_or(&Value::Null)),
            }
        };
        if !c.identity.iter().flatten().all(stands) {
            return Ok(false);
        }
        let Some(m) = mapping(db, &c.name, &stray.key)? else {
            return Ok(false);
        };
        Ok(put.iter().all(|(f, now)| {
            self.greatest(stray.idx, f)
                && image::strays(&m.image, &stray.was).any(|s| s == f)
                && (set(f).is_some() || same(&stray.was[f], &pins[f]))
                && now.total_cmp(&pins[f]) == Ordering::Greater
        }))
    }

    /// Has the image of a row take what a write changed in it besides, or its mapping go with it.
    /// The fields a row's own write set are left to that write. A row a trigger made of which no
    /// record is made yet, and that nothing marks, is then as a trigger made it anew, or gone: what
    /// was kept of it would have a row made later at its key taken for it.
    fn take_stray(&self, cx: &mut Ctx, rows: &mut Rows, stray: &Stray) -> Result<()> {
        let db = cx.db;
        let c = self.collection(stray.idx);
        let Some(m) = mapping(db, &c.name, &stray.key)? else {
            let now = tables::read_row(db, c, &stray.to)?;
            if now.is_none_or(|now| !stray.changed(&now).is_empty())
                && marked_at(db, &c.name, &stray.key)?.is_none()
                && forget_made(db, &c.name, &stray.key)?
            {
                cx.made.insert((stray.idx, stray.to.clone()));
            }
            return Ok(());
        };
        let marked = marked_at(db, &c.name, &stray.key)?;
        let slot = rows.existing.get(&(stray.idx, stray.key.clone())).copied();
        let Some(now) = tables::read_row(db, c, &stray.to)? else {
            // The collect of its mark deals with a marked one.
            if marked.is_none() {
                self.let_go_of(cx, rows, (stray.idx, &stray.key), m.gid)?;
            }
            return Ok(());
        };
        let mut image = m.image;
        let mut took = false;
        for f in stray.changed(&now) {
            // Of a marked row, what differed from the image before is the user's.
            let edited = !same(&stray.was[&f], image.get(&f).unwrap_or(&Value::Null));
            if marked.is_some_and(|(_, gone)| gone || edited) {
                continue;
            }
            image::baseline(&mut image, &f, now[&f].clone())?;
            image::mark_stray(&mut image, &f);
            took = true;
        }
        // What a trigger put there before, kept as this replica's own, is now what it put there.
        if rows.pinning {
            let pins = kept_own(db, &c.name, &stray.key)?;
            for (f, value) in self.put(stray, &now, &pins) {
                self.saw_unpinned(cx, &c.name, &stray.key, Some(&f))?;
                db.exec(
                    "UPDATE main.fongo_pins SET shown = ?4
                      WHERE collection = ?1 AND key = ?2 AND field = ?3",
                    &[
                        Value::Text(c.name.clone()),
                        Value::Text(stray.key.clone()),
                        Value::Text(f),
                        value,
                    ],
                )?;
            }
        }
        if took {
            self.write_image(db, &c.name, &stray.key, &image)?;
            cx.touch(stray.idx, &stray.key, m.gid, false);
            // Read again where it is next asked for: what is done here may yet be undone.
            if let Some(i) = slot {
                rows.slots[i].image = None;
            }
        }
        Ok(())
    }

    fn insert(&self, cx: &mut Ctx, rows: &mut Rows, i: usize, row: &Row) -> Result<bool> {
        let db = cx.db;
        let idx = rows.slots[i].idx;
        let c = self.collection(idx);
        let mut names = Vec::new();
        let mut marks = Vec::new();
        let mut params = Vec::new();
        let (key, local, values) = match &c.key {
            Key::Minted { column } => {
                // The id depends on the highest mapped one, which collecting a removal lowers:
                // a step takes every removal above the table's highest id with it.
                if cx.watch.is_some() {
                    for r in db.query(
                        &format!(
                            "SELECT d.key FROM main.fongo_dirty AS d
                               JOIN main.fongo_ids AS i ON i.collection = d.collection AND i.key = d.key
                              WHERE d.collection = ?1 AND d.gone > 0
                                AND i.local > COALESCE((SELECT max({col}) FROM {table}), 0)",
                            col = quoted(column),
                            table = main_table(&c.table)
                        ),
                        &[Value::Text(c.name.clone())],
                    )? {
                        cx.looked_at(&c.name, as_text(&r[0])?);
                    }
                }
                let Some(local) = self.free_id(db, &mut cx.sequence, c, column)? else {
                    return Ok(false);
                };
                let Some(values) = self.to_local(rows, i, row, Some(local)) else {
                    return Ok(false);
                };
                names.push(quoted(column));
                marks.push(format!("?{}", params.len() + 1));
                params.push(Value::Int(local));
                (minted_key(local), Value::Int(local), values)
            }
            Key::Natural { fields } => {
                let Some(values) = self.to_local(rows, i, row, None) else {
                    return Ok(false);
                };
                let key: Vec<Value> = fields
                    .iter()
                    .map(|f| values.get(f).cloned().unwrap_or(Value::Null))
                    .collect();
                match tables::natural_key(db, c, &key)? {
                    Some(key) => (key, Value::Null, values),
                    None => return Ok(false),
                }
            }
        };
        cx.looked_at(&c.name, &key);
        for (f, v) in &values {
            names.push(quoted(f));
            marks.push(format!("?{}", params.len() + 1));
            params.push(v.clone());
        }
        for (column, default) in &c.local_defaults {
            names.push(quoted(column));
            match default {
                LocalDefault::Value(v) => {
                    marks.push(format!("?{}", params.len() + 1));
                    params.push(v.clone());
                }
                LocalDefault::Sql(sql) => marks.push(format!("({sql})")),
            }
        }
        if image::too_long(&c.name, &key, &values, db.length_limit()).is_some() {
            rows.slots[i].note_hold(cx, TOO_LONG);
            return Ok(false);
        }
        let conflict = cx.conflict_clause(&c.table);
        let sql = if names.is_empty() {
            format!(
                "INSERT{conflict} INTO {} DEFAULT VALUES",
                main_table(&c.table)
            )
        } else {
            format!(
                "INSERT{conflict} INTO {} ({}) VALUES ({})",
                main_table(&c.table),
                names.join(", "),
                marks.join(", ")
            )
        };
        let meant = Meant::Row {
            idx,
            key: &key,
            stays: true,
        };
        let result = self.write(cx, rows, i, (&sql, &params), meant)?;
        if !rows.slots[i].written(cx, result) {
            return Ok(false);
        }
        let report = rows.slots[i].report;
        let (key, values) = self.stored_row(db, idx, key, values.clone(), &values)?;
        cx.looked_at(&c.name, &key);
        db.exec(
            "INSERT OR REPLACE INTO main.fongo_ids (collection, key, gid, local, image, doomed)
             VALUES (?1, ?2, ?3, ?4, ?5, 0)",
            &[
                Value::Text(c.name.clone()),
                Value::Text(key.clone()),
                Value::Ref(report),
                local,
                Value::Blob(image::encode(&values)),
            ],
        )?;
        if rows.pinning {
            self.unpin(cx, &c.name, &key, None)?;
        }
        let s = &mut rows.slots[i];
        s.key = Some(key.clone());
        s.image = Some(values);
        rows.existing.insert((idx, key.clone()), i);
        cx.touch(idx, &key, report, false);
        self.named_by(cx, rows, i);
        Ok(true)
    }

    fn update(&self, cx: &mut Ctx, rows: &mut Rows, i: usize, fields: &Row) -> Result<bool> {
        self.named_by(cx, rows, i);
        let db = cx.db;
        let idx = rows.slots[i].idx;
        let c = self.collection(idx);
        let (Some(values), Some(key)) = (
            self.to_local(rows, i, fields, None),
            rows.slots[i].key.clone(),
        ) else {
            if rows.slots[i].key.is_none() {
                rows.slots[i].note_hold(cx, HeldReason::NoRowsChanged);
            }
            return Ok(false);
        };
        let mut image = self.load_image(db, rows, i)?.unwrap_or_default();
        let mut values = values;
        // The plan has the row hold what it kept as this replica's own when the plan was made. A
        // trigger may have raised that since, or the row been handed another's, and what it is now
        // stays. A value the row is only to
        // hold for a while is not the one the plan has for it.
        let noted = |f: &String| image::is_stray(&image, f);
        let mut own = Row::new();
        let kept_since = db.watching() || rows.handed;
        if rows.pinning && (kept_since || values.keys().any(noted)) {
            own = kept_own(db, &c.name, &key)?;
        }
        for (f, kept) in own.iter().filter(|_| kept_since) {
            let due = cx.followers.target(i).and_then(|t| t.get(f));
            if *kept == Value::Null || due.is_none() || values.get(f) != due {
                continue;
            }
            if image.get(f).is_some_and(|shown| same(shown, kept)) {
                values.remove(f);
            } else {
                values.insert(f.clone(), kept.clone());
            }
        }
        // One that gives way for a while and is put back is whose it was: a trigger's, or the
        // user's.
        own.retain(|f, _| values.contains_key(f));
        let triggers: BTreeSet<String> = own.keys().filter(|f| noted(f)).cloned().collect();
        let mut gave = Vec::new();
        for f in values.keys() {
            if !triggers.contains(f) {
                image::clear_stray(&mut image, f);
            }
            if let Some(clock) = image::gave_way_to(&image, f)? {
                let found = image.get(f).cloned().unwrap_or(Value::Null);
                gave.push((f.clone(), found, clock));
                image::clear_gave(&mut image, f);
            }
        }
        // Adopting, a field the application wrote since is left as it wrote it: the image takes
        // the target, so the collect after finds the application's value as its edit.
        // So is a field of a row collecting held back whole, for its size or as unsendable, or
        // left waiting behind one: the write it holds back is the application's, collected once
        // it can be sent.
        let holding = cx.keeps_write(&c.name, &key);
        let keeping = cx.adopting || holding;
        // The image goes on to a value the row does not show.
        let pass_over = |image: &mut Row, f: String, v: Value| {
            if c.fields.iter().any(|k| k.name == f && k.reports_conflicts) {
                image::pass_over(image, &f, v);
            } else {
                image.insert(f, v);
            }
        };
        // A row removed or made again since stands for no recorded entity: it is left to the
        // collect of its mark.
        let remade = keeping && marked_at(db, &c.name, &key)?.is_some_and(|(_, gone)| gone);
        if remade {
            for (f, v) in std::mem::take(&mut values) {
                pass_over(&mut image, f, v);
            }
        } else if keeping && let Some(row) = tables::read_row(db, c, &key)? {
            let was = image.clone();
            let key_field = |f: &str| matches!(&c.key, Key::Natural { fields } if fields.iter().any(|k| k == f));
            let kept: Vec<String> = values
                .keys()
                .filter(|f| !key_field(f))
                .filter(|f| {
                    !same(
                        row.get(*f).unwrap_or(&Value::Null),
                        was.get(*f).unwrap_or(&Value::Null),
                    )
                })
                .cloned()
                .collect();
            for f in kept {
                // A target equal to a write held would make the image the row's, and the write lost.
                if let Some(v) = values.remove(&f)
                    && !(holding && same(row.get(&f).unwrap_or(&Value::Null), &v))
                {
                    pass_over(&mut image, f, v);
                }
            }
            for (f, v) in &values {
                image::clear_shown(&mut image, f);
                image.insert(f.clone(), v.clone());
            }
        } else {
            for (f, v) in &values {
                image::clear_shown(&mut image, f);
                image.insert(f.clone(), v.clone());
            }
        }
        let mut now = key.clone();
        if let Key::Natural { fields: key_fields } = &c.key
            && key_fields.iter().any(|f| values.contains_key(f))
        {
            let parts: Vec<Value> = key_fields
                .iter()
                .map(|f| image.get(f).cloned().unwrap_or(Value::Null))
                .collect();
            match tables::natural_key(db, c, &parts)? {
                Some(key) => now = key,
                None => return Ok(false),
            }
        }
        if image::too_long(&c.name, &now, &image, db.length_limit()).is_some() {
            rows.slots[i].note_hold(cx, TOO_LONG);
            return Ok(false);
        }
        let mut params = tables::key_params(db, c, &key)?;
        let mut sets = Vec::new();
        for (f, v) in &values {
            params.push(v.clone());
            sets.push(format!("{} = ?{}", quoted(f), params.len()));
        }
        let sql = format!(
            "UPDATE{} {} SET {} WHERE {}",
            cx.conflict_clause(&c.table),
            main_table(&c.table),
            sets.join(", "),
            where_key(c)
        );
        if !sets.is_empty() {
            let meant = Meant::Fields {
                idx,
                from: &key,
                to: &now,
                fields: &values,
            };
            let stored = |rows: &mut Rows| match db.watching() {
                true => self.load_image(db, rows, i),
                false => Ok(None),
            };
            let before = stored(rows)?;
            let result = self.write(cx, rows, i, (&sql, &params), meant)?;
            if !rows.slots[i].written(cx, result) {
                return Ok(false);
            }
            // What the write set off in the row itself went into the image as stored, which the
            // one made here replaces.
            if let Some(before) = before {
                let after = stored(rows)?;
                if rows.slots[i].key.is_none() {
                    // It moved the row, which is no longer the record's, and nothing is to be
                    // written at the id it left.
                    return Ok(true);
                }
                let after = after.unwrap_or_default();
                image.extend(
                    after
                        .into_iter()
                        .filter(|(f, v)| before.get(f).is_none_or(|was| !same(was, v))),
                );
            }
        }
        let (now, mut image) = self.stored_row(db, idx, now, image, &values)?;
        for f in own.keys() {
            match triggers.contains(f) {
                true => image::mark_stray(&mut image, f),
                false => image::clear_stray(&mut image, f),
            }
        }
        if now != key {
            cx.looked_at(&c.name, &now);
            for table in ["fongo_ids", "fongo_pins"] {
                db.exec(
                    &format!("UPDATE main.{table} SET key = ?3 WHERE collection = ?1 AND key = ?2"),
                    &[
                        Value::Text(c.name.clone()),
                        Value::Text(key.clone()),
                        Value::Text(now.clone()),
                    ],
                )?;
            }
            rows.existing.insert((idx, now.clone()), i);
        }
        self.write_image(db, &c.name, &now, &image)?;
        // One the application wrote over since is its user's to have replaced.
        gave.retain(|(f, ..)| values.contains_key(f));
        self.saw_given_up(cx, idx, rows.slots[i].report, gave)?;
        let s = &mut rows.slots[i];
        s.key = Some(now.clone());
        s.image = Some(image);
        let report = s.report;
        if now != key {
            cx.touch(idx, &key, report, true);
        }
        cx.touch(idx, &now, report, false);
        self.named_by(cx, rows, i);
        Ok(true)
    }

    fn delete(
        &self,
        cx: &mut Ctx,
        rows: &mut Rows,
        row_for: &BTreeMap<(usize, Gid), usize>,
        i: usize,
    ) -> Result<bool> {
        self.named_by(cx, rows, i);
        let db = cx.db;
        let idx = rows.slots[i].idx;
        let c = self.collection(idx);
        let Some(key) = rows.slots[i].key.clone() else {
            return Ok(true);
        };
        // A row a merge or a delete gives up that holds a write back whole, or waits behind one
        // that does, waits, as one another table holds does, until the write can be sent and is
        // collected onto its entity.
        if rows.slots[i].doomed
            && (cx.keeps_write(&c.name, &key)
                || self
                    .load_image(db, rows, i)?
                    .is_some_and(|im| image::deferred(&im).next().is_some()))
        {
            return Ok(false);
        }
        let kept = row_for
            .get(&(idx, rows.slots[i].report))
            .and_then(|&k| rows.slots[k].key.clone())
            .filter(|_| rows.slots[i].doomed);
        if let (Some(kept), Some(gone), Key::Minted { .. }) =
            (kept.as_deref().and_then(local_of), local_of(&key), &c.key)
        {
            let named = rows.slots[i].named(&c.table);
            let by = rows.slots[i].owner.map(|owner| (idx, owner));
            if !self.repoint(cx, rows, (idx, by), gone, kept, &named)? {
                rows.slots[i].written(cx, ANSWERED);
                return Ok(false);
            }
        }
        // A row still named by another waits with it: a table's ON DELETE action would otherwise
        // remove or change, behind the kernel, a row whose own write was refused. A reference
        // from the row being deleted goes away with it.
        if let (Some(local), Key::Minted { column }) = (local_of(&key), &c.key) {
            for (referrer, field) in self.referring(idx) {
                // One other row is enough to block the delete. Exclude a
                // self-reference before limiting the lookup.
                let other = if referrer == idx {
                    format!(" AND {} <> ?1", quoted(column))
                } else {
                    String::new()
                };
                let sql = format!(
                    "SELECT 1 FROM {} WHERE {} = ?1{other} LIMIT 1",
                    main_table(&self.collection(referrer).table),
                    quoted(&field),
                );
                if !db.query(&sql, &[Value::Int(local)])?.is_empty() {
                    rows.slots[i].note_hold(cx, HeldReason::StillReferenced);
                    return Ok(false);
                }
            }
        }
        if self.cascades(cx, idx, &key)? {
            rows.slots[i].note_hold(cx, HeldReason::StillReferenced);
            return Ok(false);
        }
        if rows.pinning && !self.hand_over(cx, rows, row_for, i)? {
            return Ok(false);
        }
        let sql = format!(
            "DELETE FROM {} WHERE {}",
            main_table(&c.table),
            where_key(c)
        );
        let remade = cx.adopting && marked_at(db, &c.name, &key)?.is_some_and(|(_, gone)| gone);
        if !remade {
            let params = tables::key_params(db, c, &key)?;
            let meant = Meant::Row {
                idx,
                key: &key,
                stays: false,
            };
            let result = self.write(cx, rows, i, (&sql, &params), meant)?;
            // A trigger can skip the delete, or put the row back. Release the mapping if the row
            // was already gone, for example through a cascade.
            let gone = matches!(result, ApplicationWrite::Changed(0))
                && tables::read_row(db, c, &key)?.is_none();
            if !gone && !rows.slots[i].written(cx, result) {
                return Ok(false);
            }
        }
        let at = [Value::Text(c.name.clone()), Value::Text(key.clone())];
        db.exec(
            "DELETE FROM main.fongo_ids WHERE collection = ?1 AND key = ?2",
            &at,
        )?;
        // As in `take_stray`. This operation keeps nothing of a row that is mapped, so what there
        // was at its first delete is all there can be.
        let any = match cx.kept {
            Some(any) => any,
            None => *cx.kept.insert(any_made(db)?),
        };
        if any {
            forget_made(db, &c.name, &key)?;
        }
        if rows.pinning {
            self.unpin(cx, &c.name, &key, None)?;
        }
        let mut gave = Vec::new();
        if let Some(im) = &rows.slots[i].image {
            for f in image::gave(im) {
                if let (Some(found), Some(clock)) = (im.get(f), image::gave_way_to(im, f)?) {
                    gave.push((f.to_string(), found.clone(), clock));
                }
            }
        }
        self.saw_given_up(cx, idx, rows.slots[i].report, gave)?;
        let s = &mut rows.slots[i];
        s.key = None;
        let report = s.report;
        cx.touch(idx, &key, report, true);
        // Rows outside the registry that named the row removed now name the row kept: reported
        // with it, under one entity, the two say which moved where.
        if let Some(kept) = kept {
            cx.touch(idx, &kept, report, false);
        }
        Ok(true)
    }

    /// Before row `i`, which a merge gave up, is removed, has the row kept take the values it keeps
    /// as this replica's own, which are nowhere else. A greatest value a trigger put there goes to
    /// the row kept, as this replica's own there, unless what that one is to show is as great. It
    /// goes from one row to the other, so that what later takes its place there is not replaced
    /// again. What the user kept ([`Resume::Baseline`](crate::Resume::Baseline)) was kept of this
    /// row, and is no other's to show: where the row kept is to show anything else, a greater value
    /// too, the row given up waits, until the user has written another value or the other. So it does
    /// where the row kept cannot take a value. Returns whether nothing would be lost.
    fn hand_over(
        &self,
        cx: &mut Ctx,
        rows: &mut Rows,
        row_for: &BTreeMap<(usize, Gid), usize>,
        i: usize,
    ) -> Result<bool> {
        let db = cx.db;
        let (idx, report) = (rows.slots[i].idx, rows.slots[i].report);
        let c = self.collection(idx);
        // A record that is not to show takes what is kept of it with it.
        let Some(&k) = row_for.get(&(idx, report)).filter(|k| **k != i) else {
            return Ok(true);
        };
        let Some(key) = rows.slots[i].key.clone() else {
            return Ok(true);
        };
        let pins = kept_own(db, &c.name, &key)?;
        if pins.is_empty() {
            return Ok(true);
        }
        let image = self.load_image(db, rows, i)?.unwrap_or_default();
        let to = rows.slots[k].key.clone();
        // What the row kept is to take, each with what it is due there.
        let mut takes = BTreeMap::new();
        for (f, value) in &pins {
            let due = cx.followers.target(k).and_then(|t| t.get(f));
            let due = due.cloned().unwrap_or(Value::Null);
            // A row it names may itself have been given up for the one the row kept is to name.
            if let (Some(t), Value::Int(local), Value::Ref(g)) = (self.target_of(c, f), value, &due)
                && let Some(named) = rows.existing.get(&(t, minted_key(*local)))
                && let Some(to) = slot_of(*g)
                && (*named == to
                    || rows.slots[to].report != MISSING
                        && rows.slots[*named].report == rows.slots[to].report)
            {
                continue;
            }
            let theirs = match &to {
                Some(to) => kept_own(db, &c.name, to)?.remove(f),
                None => None,
            };
            let shows = theirs.as_ref().unwrap_or(&due);
            let named = self.target_of(c, f).is_some();
            let triggers = self.greatest(idx, f) && !named && image::is_stray(&image, f);
            if same(shows, value) || triggers && shows.total_cmp(value) != Ordering::Less {
                continue;
            }
            if !triggers {
                rows.slots[i].written(cx, ANSWERED);
                return Ok(false);
            }
            takes.insert(f.clone(), (value.clone(), due));
        }
        if takes.is_empty() {
            return Ok(true);
        }
        let took = match &to {
            Some(to) => self.take_over(cx, rows, (k, to), &takes)?,
            None => false,
        };
        if !took {
            rows.slots[i].written(cx, ANSWERED);
            return Ok(false);
        }
        for f in takes.keys() {
            self.unpin(cx, &c.name, &key, Some(f))?;
        }
        Ok(true)
    }

    /// Has row `k`, at `to`, show the values of `takes`, which are greater than what it is due there,
    /// given with each, and keep them as this replica's own, as a trigger's. Not where a local edit
    /// of the row waits, or it keeps what the user kept there, nor where the write is refused.
    /// Returns whether it does.
    fn take_over(
        &self,
        cx: &mut Ctx,
        rows: &mut Rows,
        (k, to): (usize, &str),
        takes: &BTreeMap<String, (Value, Value)>,
    ) -> Result<bool> {
        let db = cx.db;
        let c = self.collection(rows.slots[k].idx);
        let mut image = self.load_image(db, rows, k)?.unwrap_or_default();
        if marked_at(db, &c.name, to)?.is_some()
            || cx.keeps_write(&c.name, to)
            || image::deferred(&image).any(|f| takes.contains_key(f))
        {
            return Ok(false);
        }
        let theirs = kept_own(db, &c.name, to)?;
        let users = |f: &String| theirs.contains_key(f) && !image::is_stray(&image, f);
        if takes.keys().any(users) {
            return Ok(false);
        }
        // Undone, the pause would be too, while the kernel takes it to stand.
        db.pause_capture()?;
        db.exec("SAVEPOINT fongo_handed", &[])?;
        let (standing, lost) = (cx.followers.standing(), rows.lost.len());
        let mut around = cx.untouch.replace(Vec::new());
        // Kept before they are written, one a trigger would take at once has the write wait.
        for (f, (value, due)) in takes {
            self.saw_unpinned(cx, &c.name, to, Some(f))?;
            db.exec(
                "INSERT OR REPLACE INTO main.fongo_pins (collection, key, field, against, is_ref, shown)
                 VALUES (?1, ?2, ?3, ?4, 0, ?5)",
                &[
                    Value::Text(c.name.clone()),
                    Value::Text(to.into()),
                    Value::Text(f.clone()),
                    due.clone(),
                    value.clone(),
                ],
            )?;
            image.entry(f.clone()).or_insert(Value::Null);
            image::mark_stray(&mut image, f);
        }
        self.write_image(db, &c.name, to, &image)?;
        rows.slots[k].image = None;
        rows.handed = true;
        // Why the row kept waits, where it does, is not why this write is not made.
        let at = rows.slots[k].owner.map(|owner| (rows.slots[k].idx, owner));
        let reason = at.and_then(|at| cx.hold_reasons.get(&at).copied());
        let values = takes
            .iter()
            .map(|(f, (value, _))| (f.clone(), value.clone()));
        let took = self.update(cx, rows, k, &values.collect())?;
        if let Some(at) = at {
            match reason {
                Some(reason) => cx.hold_reasons.insert(at, reason),
                None => cx.hold_reasons.remove(&at),
            };
        }
        if !took {
            db.exec("ROLLBACK TO fongo_handed", &[])?;
            undone_beside(cx, rows, standing, lost);
        } else if let Some(around) = &mut around {
            around.extend(cx.untouch.take().unwrap_or_default());
        }
        cx.untouch = around;
        db.exec("RELEASE fongo_handed", &[])?;
        // Read again where it is next asked for: what is done here may yet be undone.
        rows.slots[k].image = None;
        Ok(took)
    }

    /// Whether deleting the row at `key` would have a foreign key that no field declares remove
    /// or change another registered row, as [`tables::cascades`] finds them.
    fn cascades(&self, cx: &mut Ctx, idx: usize, key: &str) -> Result<bool> {
        let db = cx.db;
        if cx.cascades.is_none() {
            cx.cascades = Some(tables::cascades(db, &self.registry)?);
        }
        let c = self.collection(idx);
        for cascade in cx.cascades.iter().flatten().filter(|k| k.to == idx) {
            // The column named comes first, as its collation is the one a foreign key compares by.
            let mut on: Vec<String> = cascade
                .columns
                .iter()
                .map(|(from, to)| format!("gone.{} = other.{}", quoted(to), quoted(from)))
                .collect();
            if cascade.from == idx {
                let itself: Vec<String> = c
                    .key_columns()
                    .iter()
                    .map(|k| format!("gone.{k} IS other.{k}", k = quoted(k)))
                    .collect();
                on.push(format!("NOT ({})", itself.join(" AND ")));
            }
            let sql = format!(
                "SELECT 1 FROM (SELECT * FROM {} WHERE {}) AS gone CROSS JOIN {} AS other
                  WHERE {} LIMIT 1",
                main_table(&c.table),
                where_key(c),
                main_table(&self.collection(cascade.from).table),
                on.join(" AND "),
            );
            if !db.query(&sql, &tables::key_params(db, c, key)?)?.is_empty() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Before a row a merge gave up is removed, moves to the row kept the rows that name it and
    /// that the kernel does not map (written here and not yet collected), and the rows of tables
    /// outside the registry that the application declared, where their constraints allow. An
    /// error that ends the operation says which table it was at and that `given_up` is the row
    /// they named: those moved have no sync ID, or none yet. Returns whether each move was one the
    /// kernel could make without a trigger taking a local edit, which the row given up waits for.
    fn repoint(
        &self,
        cx: &mut Ctx,
        rows: &mut Rows,
        (idx, by): (usize, Option<Writer>),
        gone: i64,
        kept: i64,
        given_up: &str,
    ) -> Result<bool> {
        let db = cx.db;
        let made = |moved| !matches!(moved, None | Some(ApplicationWrite::Followed));
        let moving = |table: &str| format!("moving rows of `{table}` that name {given_up}");
        for (referrer, field) in self.referring(idx) {
            let c = self.collection(referrer);
            let marked = self.marked_naming(db, c, &field, gone, kept)?;
            let moved = self.write_apart(
                cx,
                rows,
                by,
                (
                    &format!(
                        "UPDATE OR IGNORE {table} SET {col} = ?1 WHERE {col} = ?2 AND NOT EXISTS (
                        SELECT 1 FROM main.fongo_ids WHERE collection = ?3 AND key = {key})",
                        table = main_table(&c.table),
                        col = quoted(&field),
                        key = tables::key_json(c, &format!("{}.", quoted(&c.table)))
                    ),
                    &[
                        Value::Int(kept),
                        Value::Int(gone),
                        Value::Text(c.name.clone()),
                    ],
                ),
                Meant::Unmapped {
                    idx: Some(referrer),
                    field: &field,
                    to: kept,
                },
            );
            let moved = moved.map_err(|e| ending(e, &moving(&c.table)))?;
            let some = matches!(moved, Some(ApplicationWrite::Changed(n)) if n > 0);
            if !made(moved) {
                return Ok(false);
            }
            if some {
                self.repoint_made(db, c, &field, gone, kept)?;
            }
            for (from, to) in marked {
                // Where the table has a row at the new key already, the row stayed.
                if tables::holds_raw(db, c, &from)? || !tables::holds_raw(db, c, &to)? {
                    continue;
                }
                let at = [
                    Value::Text(c.name.clone()),
                    Value::Blob(from),
                    Value::Blob(to),
                ];
                db.exec(
                    "INSERT INTO main.fongo_dirty (collection, key, at, seq)
                     SELECT collection, CAST(?3 AS TEXT), at, seq FROM main.fongo_dirty
                      WHERE collection = ?1 AND key = CAST(?2 AS TEXT)
                     ON CONFLICT (collection, key) DO UPDATE
                        SET at = max(at, excluded.at), seq = max(seq, excluded.seq)",
                    &at,
                )?;
                db.exec(
                    "DELETE FROM main.fongo_dirty WHERE collection = ?1 AND key = CAST(?2 AS TEXT)",
                    &at[..2],
                )?;
            }
        }
        for (table, column) in &self.collection(idx).local_dependents {
            let moved = self.write_apart(
                cx,
                rows,
                by,
                (
                    &format!(
                        "UPDATE OR IGNORE {} SET {col} = ?1 WHERE {col} = ?2",
                        main_table(table),
                        col = quoted(column)
                    ),
                    &[Value::Int(kept), Value::Int(gone)],
                ),
                Meant::Unmapped {
                    idx: None,
                    field: column,
                    to: kept,
                },
            );
            if !made(moved.map_err(|e| ending(e, &moving(table)))?) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Has what is kept of each row of `c` that a trigger made and that waits follow the row
    /// from naming row `gone` by `field` to naming `kept`, which is no change of the user's.
    fn repoint_made(
        &self,
        db: &Db,
        c: &crate::registry::Collection,
        field: &str,
        gone: i64,
        kept: i64,
    ) -> Result<()> {
        for ((_, key), mut was) in kept_made(db, Some(&c.name))? {
            if was.get(field) != Some(&Value::Int(gone)) {
                continue;
            }
            was.insert(field.into(), Value::Int(kept));
            let to = match &c.key {
                Key::Natural { fields } if fields.iter().any(|f| f == field) => {
                    let parts: Vec<Value> = fields.iter().map(|f| was[f].clone()).collect();
                    tables::natural_key(db, c, &parts)?
                }
                _ => Some(key.clone()),
            };
            // Where the table has a row at the new key already, the row stayed.
            if let Some(to) = to
                && tables::read_row(db, c, &to)?.is_some_and(|r| r.get(field) == was.get(field))
                && (to == key || tables::read_row(db, c, &key)?.is_none())
            {
                forget_made(db, &c.name, &key)?;
                keep_made(db, &c.name, &to, &was)?;
            }
        }
        Ok(())
    }

    /// The keys, as the bytes their marks hold, of the marked rows of natural collection `c` that
    /// stand for no entity and whose key names row `gone` by `field`, each with the key it has
    /// once it names `kept`: a mark follows its row there, or the edit it stands for would never
    /// be collected, nor reported as held back.
    fn marked_naming(
        &self,
        db: &Db,
        c: &crate::registry::Collection,
        field: &str,
        gone: i64,
        kept: i64,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let Key::Natural { fields } = &c.key else {
            return Ok(Vec::new());
        };
        let Some(at) = fields.iter().position(|f| f == field) else {
            return Ok(Vec::new());
        };
        db.query(
            &format!(
                "SELECT CAST(key AS BLOB), CAST(json_replace(key, '$[{at}]', ?3) AS BLOB)
                   FROM main.fongo_dirty AS d
                  WHERE collection = ?1
                    AND CASE WHEN json_valid(key) THEN json_extract(key, '$[{at}]') END = ?2
                    AND NOT EXISTS (SELECT 1 FROM main.fongo_ids AS i
                                     WHERE i.collection = d.collection AND i.key = d.key)"
            ),
            &[
                Value::Text(c.name.clone()),
                Value::Int(gone),
                Value::Int(kept),
            ],
        )?
        .iter()
        .map(|r| Ok((as_blob(&r[0])?.to_vec(), as_blob(&r[1])?.to_vec())))
        .collect()
    }
}
