//! Values of fields that report conflicts that gave way with no incoming change to pair them
//! with: where two records each holding one are found to be one, and where a row's write, having
//! waited or been found at a first install, meets a value from elsewhere the row never showed.
//!
//! An apply reports them as [`Conflict`]s. What another operation finds is kept, in its
//! transaction, for the next apply to report: in `fongo_bases`, under a name no collection has, and
//! past every sequence of the outbox, so that no release forgets it. An earlier build sharing the
//! database reads nothing of it.

use std::collections::{BTreeMap, BTreeSet};

use fongo_sync_core::model::Row;
use fongo_sync_core::{ALIAS, Change, Gid, Hlc, Value};

use crate::db::{Db, as_blob, as_int, as_text};
use crate::error::{Error, Result};
use crate::image;
use crate::registry::Collection;
use crate::replica::{Conflict, Ctx, Replica, SetConflict, meta_get, meta_set, same};
use crate::store::{Facts, Remembered};

/// The collection the reports kept are filed under. No collection has the name, as each is a
/// plain identifier, and every one sorts after it.
pub(crate) const OVERWRITTEN: &str = "$overwritten";

/// The `fongo_meta` key that is there while any report is kept, so that an apply that brings
/// nothing to compare asks nothing.
const KEPT: &str = "overwritten_kept";

/// Whether any report is kept for an apply. No statement where the settings are held, as at the
/// start of an operation.
pub(crate) fn any_kept(db: &Db) -> Result<bool> {
    Ok(meta_get(db, KEPT)?.is_some())
}

/// This replica's value of a field and one from elsewhere, one of which gave way to the other.
#[derive(Clone, PartialEq)]
pub(crate) struct Overwritten {
    pub collection: String,
    pub gid: Gid,
    pub field: String,
    pub base: Option<Value>,
    pub local: Value,
    pub remote: Value,
    pub remote_won: bool,
    /// The clock of the remote value, and the entities an edit that made the local one may be
    /// remembered under: the same value brought again is not reported again.
    pub clock: Hlc,
    pub members: Vec<Gid>,
}

/// Whether a clock is that of a row a trigger made, whose values are no one's.
pub(crate) fn no_ones(clock: &Hlc) -> bool {
    (clock.wall_ms, clock.counter) == (0, 0)
}

/// Which group each entity was in: its canonical gid, by collection and gid.
pub(crate) type Groups = BTreeMap<(String, Gid), Gid>;

impl Replica {
    /// Whether any field reports conflicts.
    pub(crate) fn reports(&self) -> bool {
        self.registry.collections().iter().any(reports)
    }

    /// The groups of the entities `changes` may join, where one of them joins any whose values
    /// are reported: those `affected`, asked of the facts before the merge.
    pub(crate) fn groups_joining(
        &self,
        before: &Remembered<'_>,
        changes: &[Change],
        affected: Option<&BTreeSet<(String, Gid)>>,
    ) -> Option<Groups> {
        if !changes.iter().any(|ch| ch.field == ALIAS) || !self.reports() {
            return None;
        }
        let ev = self.evaluator();
        let everything = affected.is_none().then(|| ev.everything(before));
        let named = changes.iter().flat_map(|ch| {
            let other = match &ch.value {
                Value::Ref(other) if ch.field == ALIAS => Some(*other),
                _ => None,
            };
            let gids = std::iter::once(ch.gid).chain(other);
            gids.map(|gid| (ch.collection.clone(), gid))
        });
        let affected = affected.or(everything.as_ref()).into_iter().flatten();
        let mut session = ev.session(before);
        let mut groups = Groups::new();
        for (name, gid) in affected.cloned().chain(named) {
            let idx = self.registry.index(&name);
            if !idx.is_some_and(|i| reports(self.collection(i)))
                || groups.contains_key(&(name.clone(), gid))
            {
                continue;
            }
            if let Ok(t) = session.target(&name, gid) {
                for m in t.members {
                    groups.insert((name.clone(), m), t.canonical);
                }
            }
            groups.entry((name, gid)).or_insert(gid);
        }
        Some(groups)
    }

    /// Notes each value of a field that reports conflicts that a group of `groups` showed and the
    /// one it is now joined with does not, where this replica wrote it or the one shown instead.
    /// Every replica finds the two one, and so each that wrote either value is told, but not of a
    /// value found at another's first install, which that one is told of.
    pub(crate) fn saw_joined(&self, cx: &mut Ctx, groups: &Groups) -> Result<()> {
        let facts = Facts { db: cx.db };
        let ev = self.evaluator();
        let mut session = ev.session(&facts);
        let mut seen = BTreeSet::new();
        for (name, gid) in groups.keys() {
            let (Some(idx), Ok(t)) = (self.registry.index(name), session.target(name, *gid)) else {
                continue;
            };
            if !seen.insert((name, t.canonical)) {
                continue;
            }
            let mut parts: BTreeMap<Gid, Vec<Gid>> = BTreeMap::new();
            for &m in &t.live {
                let was = groups.get(&(name.clone(), m)).copied().unwrap_or(m);
                parts.entry(was).or_default().push(m);
            }
            if parts.len() < 2 {
                continue;
            }
            for f in self.collection(idx).fields.iter() {
                if !f.reports_conflicts {
                    continue;
                }
                let held = |members: &[Gid]| facts.register(&self.schema, name, members, &f.name);
                let Some((shown, at)) = held(&t.live)? else {
                    continue;
                };
                for members in parts.values() {
                    let Some((lost, was)) = held(members)? else {
                        continue;
                    };
                    if lost == Value::Null || same(&lost, &shown) || no_ones(&was) {
                        continue;
                    }
                    let remote_won = was.node == cx.node;
                    if !remote_won && (at.node != cx.node || was.wall_ms == 0) {
                        continue;
                    }
                    let shown = shown.clone();
                    let (local, remote, clock) = match remote_won {
                        true => (lost, shown, at),
                        false => (shown, lost, was),
                    };
                    cx.overwritten.push(Overwritten {
                        collection: name.clone(),
                        gid: t.canonical,
                        field: f.name.clone(),
                        base: None,
                        local,
                        remote,
                        remote_won,
                        clock,
                        members: t.members.clone(),
                    });
                }
            }
        }
        Ok(())
    }

    /// Notes that a write took the place of each value of `gave`, found in a row of `gid` when the
    /// registry gained its field, with the clock of the one from elsewhere it was to give way to.
    /// That one may since have been recorded again by this replica, with the rest of its set.
    pub(crate) fn saw_given_up(
        &self,
        cx: &mut Ctx,
        idx: usize,
        gid: Gid,
        gave: Vec<(String, Value, Hlc)>,
    ) -> Result<()> {
        if gave.is_empty() {
            return Ok(());
        }
        let c = self.collection(idx);
        let facts = Facts { db: cx.db };
        let ev = self.evaluator();
        let Ok(t) = ev.target(&facts, &c.name, gid) else {
            return Ok(());
        };
        let members = match t.live.is_empty() {
            true => &t.members,
            false => &t.live,
        };
        for (field, found, to) in gave {
            let found = Change {
                collection: c.name.clone(),
                gid: t.canonical,
                value: self.shared(cx.db, c, &field, &found)?,
                field,
                clock: Hlc::zero(cx.node),
            };
            let held = facts.register(&self.schema, &c.name, members, &found.field)?;
            let held = held.map(|(v, at)| (v, if at.node == cx.node { to } else { at }));
            let gave_way = self.met_unseen(cx, &found, t.canonical, &held, None);
            cx.overwritten.extend(gave_way);
        }
        Ok(())
    }

    /// Adds to what an apply reports what gave way in it, and what operations since the last apply
    /// kept, `kept` saying whether they may have, but for what it reports already. Of two of one
    /// pair of values the later says which now stands.
    pub(crate) fn report_overwritten(
        &self,
        cx: &mut Ctx,
        kept: bool,
        conflicts: &mut Vec<Conflict>,
        set_conflicts: &[SetConflict],
    ) -> Result<()> {
        let mut found = Vec::new();
        if kept {
            found = self.take_kept(cx.db)?;
        }
        for o in std::mem::take(&mut cx.overwritten) {
            reported(cx.db, &o)?;
            found.push(o);
        }
        if found.is_empty() {
            return Ok(());
        }
        // The two values of each report, by what it is of: an install may find as many as it has
        // rows, and each is looked for once among those of its own field.
        let mut told: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for s in set_conflicts {
            for f in &s.fields {
                let of = (s.collection.clone(), s.gid, f.field.clone());
                told.entry(of).or_default().push((&f.local, &f.remote));
            }
        }
        let mut at: BTreeMap<_, Vec<usize>> = BTreeMap::new();
        for (i, c) in conflicts.iter().enumerate() {
            let of = (c.collection.clone(), c.gid, c.field.clone());
            at.entry(of).or_default().push(i);
        }
        let brought = conflicts.len();
        let ev = self.evaluator();
        let facts = Facts { db: cx.db };
        let mut session = ev.session(&facts);
        for o in found {
            let (gid, key) = self.reported_as(cx.db, &mut session, &o.collection, o.gid)?;
            let of = (o.collection.clone(), gid, o.field.clone());
            let two = (&o.local, &o.remote);
            let at = at.entry(of.clone()).or_default();
            let earlier = at
                .iter()
                .find(|&&i| (&conflicts[i].local, &conflicts[i].remote) == two);
            if let Some(&i) = earlier {
                if i >= brought {
                    conflicts[i].remote_won = o.remote_won;
                }
            } else if !told.get(&of).is_some_and(|told| told.contains(&two)) {
                at.push(conflicts.len());
                conflicts.push(Conflict {
                    collection: o.collection,
                    gid,
                    key,
                    field: o.field,
                    base: o.base,
                    local: o.local,
                    remote: o.remote,
                    remote_won: o.remote_won,
                });
            }
        }
        Ok(())
    }

    /// What [`keep`] kept, forgotten, but for what is of a collection this registry lacks, which
    /// is a later program's to report.
    fn take_kept(&self, db: &Db) -> Result<Vec<Overwritten>> {
        let mut kept = Vec::new();
        let mut left = false;
        for r in db.query(
            "SELECT gid, field, local, local_clock FROM main.fongo_bases WHERE collection = ?1
              ORDER BY rowid",
            &[Value::Text(OVERWRITTEN.into())],
        )? {
            let mut row = image::decode(as_blob(&r[2])?)?;
            let mut take = |name: &str| row.remove(name);
            let missing = || Error::Corrupt("a kept conflict lacks a value".into());
            let collection = as_text(&take("collection").ok_or_else(missing)?)?.to_string();
            if self.registry.index(&collection).is_none() {
                left = true;
                continue;
            }
            let Some(Value::Ref(gid)) = take("gid") else {
                return Err(missing());
            };
            kept.push(Overwritten {
                collection,
                gid,
                field: as_text(&r[1])?.to_string(),
                base: take("base"),
                local: take("local").ok_or_else(missing)?,
                remote: take("remote").ok_or_else(missing)?,
                remote_won: as_int(&take("won").ok_or_else(missing)?)? != 0,
                clock: crate::store::as_clock(&r[3])?,
                members: Vec::new(),
            });
            db.exec(
                "DELETE FROM main.fongo_bases WHERE collection = ?1 AND gid = ?2 AND field = ?3",
                &[Value::Text(OVERWRITTEN.into()), r[0].clone(), r[1].clone()],
            )?;
        }
        if !left {
            db.exec(
                "DELETE FROM main.fongo_meta WHERE key = ?1",
                &[Value::Text(KEPT.into())],
            )?;
        }
        Ok(kept)
    }
}

fn reports(c: &Collection) -> bool {
    c.fields.iter().any(|f| f.reports_conflicts)
}

/// Notes on what is remembered of the edits `o` is of that the remote value is reported.
fn reported(db: &Db, o: &Overwritten) -> Result<()> {
    for &m in &o.members {
        db.exec(
            "UPDATE main.fongo_bases SET reported = ?4
              WHERE collection = ?1 AND gid = ?2 AND field = ?3
                AND (reported IS NULL OR reported < ?4)",
            &[
                Value::Text(o.collection.clone()),
                Value::Ref(m),
                Value::Text(o.field.clone()),
                Value::Text(o.clock.encode()),
            ],
        )?;
    }
    Ok(())
}

/// Keeps what an operation that reports no conflicts found, for the next apply to report.
pub(crate) fn keep(db: &Db, found: &[Overwritten]) -> Result<()> {
    if !found.is_empty() {
        meta_set(db, KEPT, Value::Int(1))?;
    }
    for o in found {
        reported(db, o)?;
        let mut row = Row::from([
            ("collection".into(), Value::Text(o.collection.clone())),
            ("gid".into(), Value::Ref(o.gid)),
            ("local".into(), o.local.clone()),
            ("remote".into(), o.remote.clone()),
            ("won".into(), Value::Int(i64::from(o.remote_won))),
        ]);
        if let Some(base) = &o.base {
            row.insert("base".into(), base.clone());
        }
        let kept = Value::Blob(image::encode(&row));
        // One for each two values, however often they are found.
        let at = Gid::derive(OVERWRITTEN, std::slice::from_ref(&kept));
        db.exec(
            "INSERT OR REPLACE INTO main.fongo_bases (collection, gid, field, local, local_clock, seq)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            &[
                Value::Text(OVERWRITTEN.into()),
                Value::Ref(at),
                Value::Text(o.field.clone()),
                kept,
                Value::Text(o.clock.encode()),
                Value::Int(i64::MAX),
            ],
        )?;
    }
    Ok(())
}
