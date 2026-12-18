//! Bringing rows to their targets: the entities the core names are evaluated, identity clashes
//! aliased, each live canonical entity given one row, and the writes made in the order
//! `plan::order` gives. A row the plan reports stuck, and a write the database refuses, is held:
//! its row and image stay as they were and it is tried again by every later operation.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use fongo_sync_core::eval::Session;
use fongo_sync_core::model::Row;
use fongo_sync_core::plan::{self, Planned, RowAction};
use fongo_sync_core::unseen::note;
use fongo_sync_core::{ALIAS, Change, Gid, Value};

use crate::collect::marked_at;
use crate::db::{Db, as_gid, as_text, loaded, main_table, quoted, refused};
use crate::error::Result;
use crate::image;
use crate::registry::{Key, LocalDefault};
use crate::replica::{Ctx, Replica, mapping, rows_of, same};
use crate::store::Facts;
use crate::tables::{self, local_of, minted_key, where_key};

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

#[derive(Default)]
struct Rows {
    slots: Vec<Slot>,
    existing: HashMap<(usize, String), usize>,
    fresh: HashMap<(usize, Gid), usize>,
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
}

impl Replica {
    /// Brings every row of `set`'s entities, and of the entities held before, to its target.
    /// Returns how many writes succeeded.
    pub(crate) fn reconcile(
        &self,
        cx: &mut Ctx,
        mut set: BTreeSet<(String, Gid)>,
    ) -> Result<usize> {
        let db = cx.db;
        let ev = self.evaluator();
        let facts = Facts { db };
        for r in db.query("SELECT collection, gid FROM main.fongo_held", &[])? {
            set.insert((as_text(&r[0])?.to_string(), as_gid(&r[1])?));
        }
        db.exec("DELETE FROM main.fongo_held", &[])?;
        set.retain(|(c, _)| self.registry.index(c).is_some());
        let mut held: BTreeSet<(String, Gid)> = BTreeSet::new();
        // Entities left as they are because a question about them has no answer within limits.
        let mut blocked: BTreeSet<(String, Gid)> = BTreeSet::new();

        // A session's answers stand until facts change, so a new one follows each merge.
        let mut session = ev.session(&facts);
        loop {
            let refilled = self.refilled(cx, &mut session, &set)?;
            if !refilled.is_empty() {
                set.extend(self.merge(cx, &refilled, true)?);
                session = ev.session(&facts);
                continue;
            }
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
        let (wanted, doomed, keeps) = loop {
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
                for (key, was_doomed) in rows_of(db, c, t.canonical)? {
                    cx.looked_at(c, &key);
                    if was_doomed {
                        given_up.insert((idx, key.clone()));
                    }
                    entry.1.insert(key, t.canonical);
                }
            }
            let mut keeps: BTreeMap<(usize, Gid), Option<String>> = BTreeMap::new();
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
                    .map(|(k, _)| k.clone());
                for (key, was) in keys {
                    if Some(key) != keep.as_ref() {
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
                break (wanted, doomed, keeps);
            }
            set.extend(more);
        };
        db.check()?;

        let mut rows = Rows::default();
        let mut row_for: BTreeMap<(usize, Gid), usize> = BTreeMap::new();
        for ((idx, canon), keep) in &keeps {
            let i = match keep {
                Some(key) => {
                    db.exec(
                        "UPDATE main.fongo_ids SET gid = ?3, doomed = 0 WHERE collection = ?1 AND key = ?2",
                        &[
                            Value::Text(self.collection(*idx).name.clone()),
                            Value::Text(key.clone()),
                            Value::Ref(*canon),
                        ],
                    )?;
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

        let columns = tables::columns(db, &self.registry)?;
        let pinning = !db
            .query("SELECT 1 FROM main.fongo_pins LIMIT 1", &[])?
            .is_empty();
        let mut planned = Vec::new();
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
                        Value::Ref(self.row_for(db, &mut rows, &mut row_for, &doomed, t, *g)?)
                    }
                    _ => value.clone(),
                };
                target.insert(f.clone(), value);
            }
            if pinning && let Some(key) = rows.slots[i].key.clone() {
                for r in db.query(
                    "SELECT field, against, is_ref FROM main.fongo_pins WHERE collection = ?1 AND key = ?2",
                    &[Value::Text(c.name.clone()), Value::Text(key.clone())],
                )? {
                    let field = as_text(&r[0])?.to_string();
                    let against = loaded(&r[1], &r[2])?;
                    let stands = row.get(&field).is_some_and(|now| same(now, &against));
                    match image_rids.as_ref().and_then(|im| im.get(&field)) {
                        Some(kept) if stands => {
                            target.insert(field, kept.clone());
                        }
                        _ => {
                            db.exec(
                                "DELETE FROM main.fongo_pins WHERE collection = ?1 AND key = ?2 AND field = ?3",
                                &[Value::Text(c.name.clone()), Value::Text(key.clone()), Value::Text(field)],
                            )?;
                        }
                    }
                }
            }
            planned.push(Planned {
                collection: c.name.clone(),
                gid: rid(i),
                action: plan::write(Some(&target), image_rids.as_ref()),
                image: image_rids,
            });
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

        let plan = plan::order(&self.schema, &columns, &planned);
        let mut failed: BTreeSet<usize> = BTreeSet::new();
        let mut wrote = 0;
        for (_, g) in &plan.stuck {
            let Some(i) = slot_of(*g) else { continue };
            failed.insert(i);
            self.refused(db, &rows, i, &mut held)?;
        }
        for step in &plan.steps {
            let Some(i) = slot_of(step.gid) else { continue };
            if failed.contains(&i) {
                continue;
            }
            let ok = match &step.action {
                RowAction::Nothing => true,
                RowAction::Insert(row) => self.insert(cx, &mut rows, i, row)?,
                RowAction::Update(fields) => self.update(cx, &mut rows, i, fields)?,
                RowAction::Delete => self.delete(cx, &mut rows, &row_for, i)?,
            };
            if ok {
                wrote += usize::from(step.action != RowAction::Nothing);
            } else {
                failed.insert(i);
                self.refused(db, &rows, i, &mut held)?;
            }
        }
        for (c, g) in &held {
            db.exec(
                "INSERT OR IGNORE INTO main.fongo_held (collection, gid) VALUES (?1, ?2)",
                &[Value::Text(c.clone()), Value::Ref(*g)],
            )?;
        }
        db.check()?;
        Ok(wrote)
    }

    /// The changes that record again, just past its latest write, each set of `set`'s entities
    /// whose latest write is noted not to have seen a value now held
    /// ([`fongo_sync_core::unseen::Refill`]). A set too long to send with the value in it is left
    /// as it is: the value stays kept and not shown.
    fn refilled(
        &self,
        cx: &mut Ctx,
        session: &mut Session<'_, Facts<'_>>,
        set: &BTreeSet<(String, Gid)>,
    ) -> Result<Vec<Change>> {
        let mut out = Vec::new();
        let mut seen = BTreeSet::new();
        let mut max = None;
        for (c, g) in set {
            let idx = self.registry.index(c).expect("only registered collections");
            if self.collection(idx).together.is_empty() {
                continue;
            }
            let Ok(t) = session.target(c, *g) else {
                continue;
            };
            if t.live.is_empty() || !seen.insert((c.clone(), t.canonical)) {
                continue;
            }
            let Ok(due) = session.refills(&t) else {
                continue;
            };
            for refill in due {
                let max = match max {
                    Some(max) => max,
                    None => *max.insert(self.envelope_limit(cx.db)?),
                };
                if self.too_large_of(c, "", &refill.edits, max).is_some() {
                    continue;
                }
                let Some(clock) = cx.successor(refill.at) else {
                    continue;
                };
                for f in &refill.unseen {
                    out.extend(t.live.iter().map(|&m| note(c, m, f, clock, clock)));
                }
                out.extend(plan::record(
                    &self.schema,
                    c,
                    &refill.edits,
                    Some(&t),
                    None,
                    clock,
                ));
            }
        }
        cx.db.check()?;
        Ok(out)
    }

    /// Notes, for a bounded step, the rows a row it writes or removes named: one collected later
    /// may make one of them again and find the row naming it.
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
    /// row it names, except one to row `own`, which is left as it is. `None` if one names a row
    /// that is not there, or is a NaN, which SQLite would store as NULL.
    fn to_local(
        &self,
        cx: &mut Ctx,
        rows: &Rows,
        idx: usize,
        row: &Row,
        own: Option<usize>,
    ) -> Option<Row> {
        let c = self.collection(idx);
        let mut out = row.clone();
        for (f, value) in row {
            if matches!(value, Value::Real(r) if r.is_nan()) {
                return None;
            }
            if let (Some(_), Value::Ref(g)) = (self.target_of(c, f), value) {
                let at = slot_of(*g)?;
                if Some(at) == own {
                    continue;
                }
                let s = &rows.slots[at];
                let key = s.key.as_ref()?;
                let local = local_of(key)?;
                // A later mark may give this id to another entity. Watch the reference
                // being written even when the previous image held NULL.
                if let Some(watch) = &mut cx.watch {
                    watch.reference(s.idx, &self.collection(s.idx).name, key);
                }
                out.insert(f.clone(), Value::Int(local));
            }
        }
        Some(out)
    }

    /// What a row holds after a write, as the table stores it: a value of another kind than its
    /// column's may have been converted. The image records that, so a collect never takes the
    /// conversion for an edit.
    fn stored_row(&self, db: &Db, idx: usize, key: &str, image: Row, wrote: &Row) -> Result<Row> {
        let c = self.collection(idx);
        let Some(row) = tables::read_row(db, c, key)? else {
            return Ok(image);
        };
        let mut image = image;
        for f in wrote.keys() {
            if let Some(v) = row.get(f) {
                image.insert(f.clone(), v.clone());
            }
        }
        Ok(image)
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

    fn insert(&self, cx: &mut Ctx, rows: &mut Rows, i: usize, row: &Row) -> Result<bool> {
        let db = cx.db;
        let idx = rows.slots[i].idx;
        let c = self.collection(idx);
        // A reference to the row itself takes the id chosen below.
        let own = matches!(c.key, Key::Minted { .. }).then_some(i);
        let Some(mut values) = self.to_local(cx, rows, idx, row, own) else {
            return Ok(false);
        };
        let mut names = Vec::new();
        let mut marks = Vec::new();
        let mut params = Vec::new();
        let (key, local) = match &c.key {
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
                for v in values.values_mut() {
                    if matches!(v, Value::Ref(g) if slot_of(*g) == Some(i)) {
                        *v = Value::Int(local);
                    }
                }
                names.push(quoted(column));
                marks.push(format!("?{}", params.len() + 1));
                params.push(Value::Int(local));
                (minted_key(local), Value::Int(local))
            }
            Key::Natural { fields } => {
                let key: Vec<Value> = fields
                    .iter()
                    .map(|f| values.get(f).cloned().unwrap_or(Value::Null))
                    .collect();
                match tables::natural_key(db, c, &key)? {
                    Some(key) => (key, Value::Null),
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
        let sql = if names.is_empty() {
            format!("INSERT INTO {} DEFAULT VALUES", main_table(&c.table))
        } else {
            format!(
                "INSERT INTO {} ({}) VALUES ({})",
                main_table(&c.table),
                names.join(", "),
                marks.join(", ")
            )
        };
        match db.exec(&sql, &params) {
            Ok(_) => {}
            Err(e) if refused(&e) => return Ok(false),
            Err(e) => return Err(e),
        }
        let report = rows.slots[i].report;
        let values = self.stored_row(db, idx, &key, values.clone(), &values)?;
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
        db.exec(
            "DELETE FROM main.fongo_pins WHERE collection = ?1 AND key = ?2",
            &[Value::Text(c.name.clone()), Value::Text(key.clone())],
        )?;
        let s = &mut rows.slots[i];
        s.key = Some(key.clone());
        s.image = Some(values);
        rows.existing.insert((idx, key.clone()), i);
        cx.touch(idx, &key, report, false);
        Ok(true)
    }

    fn update(&self, cx: &mut Ctx, rows: &mut Rows, i: usize, fields: &Row) -> Result<bool> {
        self.named_by(cx, rows, i);
        let db = cx.db;
        let idx = rows.slots[i].idx;
        let c = self.collection(idx);
        let (Some(values), Some(key)) = (
            self.to_local(cx, rows, idx, fields, None),
            rows.slots[i].key.clone(),
        ) else {
            return Ok(false);
        };
        let mut image = rows.slots[i].image.clone().unwrap_or_default();
        // Adopting, a field the application wrote since is left as it wrote it: the image takes
        // the target, so the collect after finds the application's value as its edit.
        let mut values = values;
        // So is a field of a row collecting held back whole, for its size or as unsendable, or
        // left waiting behind one: the write it holds back is the application's, collected once
        // it can be sent.
        let holding = cx.keeps_write(&c.name, &key);
        let keeping = cx.adopting || holding;
        // A row removed or made again since stands for no recorded entity: it is left to the
        // collect of its mark.
        let remade = keeping && marked_at(db, &c.name, &key)?.is_some_and(|(_, gone)| gone);
        if remade {
            image.extend(values.clone());
            values.clear();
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
            image.extend(values.clone());
            for f in kept {
                // A target equal to a write held would make the image the row's, and the write lost.
                if let Some(v) = values.remove(&f)
                    && holding
                    && same(row.get(&f).unwrap_or(&Value::Null), &v)
                {
                    match was.get(&f) {
                        Some(held) => image.insert(f, held.clone()),
                        None => image.remove(&f),
                    };
                }
            }
        } else {
            image.extend(values.clone());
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
        let mut params = tables::key_params(db, c, &key)?;
        let mut sets = Vec::new();
        for (f, v) in &values {
            params.push(v.clone());
            sets.push(format!("{} = ?{}", quoted(f), params.len()));
        }
        let sql = format!(
            "UPDATE {} SET {} WHERE {}",
            main_table(&c.table),
            sets.join(", "),
            where_key(c)
        );
        match if sets.is_empty() {
            Ok(1)
        } else {
            db.exec(&sql, &params)
        } {
            Ok(0) => return Ok(false),
            Ok(_) => {}
            Err(e) if refused(&e) => return Ok(false),
            Err(e) => return Err(e),
        }
        if now != key {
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
        let image = self.stored_row(db, idx, &now, image, &values)?;
        self.write_image(db, &c.name, &now, &image)?;
        let s = &mut rows.slots[i];
        s.key = Some(now.clone());
        s.image = Some(image);
        let report = s.report;
        if now != key {
            cx.touch(idx, &key, report, true);
        }
        cx.touch(idx, &now, report, false);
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
        if rows.slots[i].doomed && cx.keeps_write(&c.name, &key) {
            return Ok(false);
        }
        let kept = row_for
            .get(&(idx, rows.slots[i].report))
            .and_then(|&k| rows.slots[k].key.clone())
            .filter(|_| rows.slots[i].doomed);
        if let (Some(kept), Some(gone), Key::Minted { .. }) =
            (kept.as_deref().and_then(local_of), local_of(&key), &c.key)
        {
            self.repoint(db, idx, gone, kept)?;
        }
        // A row still named by another waits with it: a table's ON DELETE action would otherwise
        // remove or change, behind the kernel, a row whose own write was refused.
        if let (Some(local), Key::Minted { .. }) = (local_of(&key), &c.key) {
            for (referrer, field) in self.referring(idx) {
                let naming = tables::rows_naming(db, self.collection(referrer), &field, local)?;
                if naming.iter().any(|k| referrer != idx || *k != key) {
                    return Ok(false);
                }
            }
        }
        let sql = format!(
            "DELETE FROM {} WHERE {}",
            main_table(&c.table),
            where_key(c)
        );
        let remade = cx.adopting && marked_at(db, &c.name, &key)?.is_some_and(|(_, gone)| gone);
        if !remade {
            match db.exec(&sql, &tables::key_params(db, c, &key)?) {
                Ok(_) => {}
                Err(e) if refused(&e) => return Ok(false),
                Err(e) => return Err(e),
            }
        }
        let at = [Value::Text(c.name.clone()), Value::Text(key.clone())];
        db.exec(
            "DELETE FROM main.fongo_ids WHERE collection = ?1 AND key = ?2",
            &at,
        )?;
        db.exec(
            "DELETE FROM main.fongo_pins WHERE collection = ?1 AND key = ?2",
            &at,
        )?;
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

    /// Before a row a merge gave up is removed, moves to the row kept the rows that name it and
    /// that the kernel does not map (written here and not yet collected), and the rows of tables
    /// outside the registry that the application declared, where their constraints allow.
    fn repoint(&self, db: &Db, idx: usize, gone: i64, kept: i64) -> Result<()> {
        for (referrer, field) in self.referring(idx) {
            let c = self.collection(referrer);
            db.exec(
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
            )
            .or_else(|e| if refused(&e) { Ok(0) } else { Err(e) })?;
        }
        for (table, column) in &self.collection(idx).local_dependents {
            db.exec(
                &format!(
                    "UPDATE OR IGNORE {} SET {col} = ?1 WHERE {col} = ?2",
                    main_table(table),
                    col = quoted(column)
                ),
                &[Value::Int(kept), Value::Int(gone)],
            )
            .or_else(|e| if refused(&e) { Ok(0) } else { Err(e) })?;
        }
        Ok(())
    }
}
