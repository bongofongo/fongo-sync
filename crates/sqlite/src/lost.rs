//! Work lost to a deletion. A deletion beats every edit of its row, and takes the rows the row
//! owns, so work one replica does while another deletes shows nowhere. The apply on which the two
//! meet reports it, as a [`Conflict`] over the row's `$deleted`: the one that brings the deletion
//! to the replica that did the work, and the one that brings the work to the replica that deleted.
//!
//! No replica records what another had seen, so each reports what it can tell from the facts it
//! holds. An edit this replica has not sent, or whose envelope it has not read back, was not seen
//! by whoever deleted the row, and neither was one dated after the deletion, as every clock is
//! later than those its replica had seen. A sent edit dated before the deletion may have been
//! seen, and is not reported here. The other way there is no doubt: a change new to a replica
//! that has already deleted the row was not known to it. An edit that one from elsewhere replaced
//! in an earlier apply was lost to that one, not to the deletion, unless its field reports
//! conflicts or the row holds other writes of this replica.
//!
//! Only collections that ask are told of ([`Collection::field_reporting_conflicts`]). Where none
//! does, nothing here is read or kept.
//!
//! [`Collection::field_reporting_conflicts`]: crate::Collection::field_reporting_conflicts
//!
//! Only what someone did is work, not what the kernel recorded for them: the values rows held when
//! an install or an upgrade found them, or a set it drew anew ([`Replica::works`]). Where the two
//! cannot be told apart nothing is reported, since one upgrade writes every row.

use std::collections::{BTreeMap, BTreeSet};

use fongo_sync_core::eval::Session;
use fongo_sync_core::model::FieldKind;
use fongo_sync_core::source::{Entry, Source, keep, slot, well_formed};
use fongo_sync_core::{ALIAS, Change, DELETED, Gid, Hlc, Value};

use crate::db::{Db, as_int, as_text};
use crate::error::Result;
use crate::replica::{Conflict, Ctx, Replica, just_past, meta_get, meta_set, same, storable};
use crate::store::{Facts, NOT_WORK, Remembered};

/// The wall time of a clock at which a row was found, as its text begins.
const FOUND: &str = "000000000000";

/// An entity, by collection and id.
type Entity = (String, Gid);

/// What an entity's writes not sent hold.
#[derive(Clone, Copy, Default)]
struct Unsent {
    /// Work, as [`Replica::works`] tells it.
    work: bool,
    /// The row's creation, as an install found it.
    found: bool,
    /// The latest of them that made or deleted the row deleted it.
    deleted: bool,
}

/// What an apply brings that may cost someone their work, read before it is merged.
#[derive(Default)]
pub(crate) struct Met {
    /// Deletions made elsewhere, new to the facts, with their clocks.
    deletions: BTreeMap<Entity, Hlc>,
    /// Entities a deletion made here removed, themselves or by an owner, that the apply brings
    /// work on from elsewhere, with the nodes that did it and the clock of the latest of each.
    late: BTreeMap<Entity, BTreeMap<Gid, Hlc>>,
    /// The latest deletion of an entity by each node elsewhere, new to the facts or not: one
    /// earlier than the deletion they hold is not kept, and says all the same that its author gave
    /// the row up.
    given_up: BTreeMap<(Entity, Gid), Hlc>,
    /// Entities of which a change from elsewhere may replace a write of this replica, which the
    /// facts then no longer show.
    replaced: BTreeSet<Entity>,
}

impl Replica {
    /// Reads `incoming` against the facts before it is merged. It asks nothing of them that
    /// merging does not, so it costs no statement.
    pub(crate) fn met(&self, cx: &Ctx, before: &Remembered<'_>, incoming: &[Change]) -> Met {
        let mut met = Met::default();
        if !self.registry.reports_lost(None) {
            return met;
        }
        let limit = cx.db.length_limit();
        // The entities with an owner that `incoming` brings work on, and the owners it gives them.
        let mut owned: BTreeMap<Entity, BTreeMap<Gid, Hlc>> = BTreeMap::new();
        let mut owners: BTreeMap<(Gid, &str), &Value> = BTreeMap::new();
        // The changes to one entity mostly come together, so its entries are read once for them.
        let mut read: Option<(&str, Gid, Vec<Entry>)> = None;
        for change in incoming {
            let Some(c) = self.schema.collection(&change.collection) else {
                continue;
            };
            if change.clock.node == cx.node
                || change.field == ALIAS
                || !well_formed(change)
                || !storable(change, limit)
            {
                continue;
            }
            if read
                .as_ref()
                .is_none_or(|(c, gid, _)| (*c, *gid) != (&change.collection, change.gid))
            {
                let entries = before.entries(&change.collection, change.gid);
                read = Some((&change.collection, change.gid, entries));
            }
            let entries = read.as_ref().map_or(&[][..], |(_, _, entries)| entries);
            if entries
                .iter()
                .any(|e| e.field == change.field && e.clock.node == cx.node)
            {
                met.replaced.insert((change.collection.clone(), change.gid));
            }
            // Clearing the file of a row long deleted, as `Replica::purge_step` does, is no work,
            // though it may replace some.
            if change.value == Value::Null
                && self.registry.is_file(&change.collection, &change.field)
            {
                continue;
            }
            let deletes = change.field == DELETED && change.value == Value::Int(1);
            let deleted_here = deletion(entries).is_some_and(|clock| clock.node == cx.node);
            let has_owner = c
                .fields
                .iter()
                .any(|f| matches!(f.kind, FieldKind::Owner(_)));
            if !(deletes || deleted_here || has_owner) {
                continue;
            }
            let entity = (change.collection.clone(), change.gid);
            let node = change.clock.node;
            if deletes {
                latest(&mut met.given_up, (entity.clone(), node), change.clock);
            }
            let mut kept: Vec<(Value, Hlc)> = entries
                .iter()
                .filter(|e| e.field == change.field)
                .map(|e| (e.value.clone(), e.clock))
                .collect();
            let slot = slot(&self.schema, &change.collection, &change.field);
            if !keep(slot, &mut kept, &change.value, change.clock).0 {
                continue;
            }
            if deletes {
                met.deletions.insert(entity, change.clock);
                continue;
            }
            owners.insert((change.gid, &change.field), &change.value);
            if !self.registry.reports_lost(Some(&change.collection)) || !self.works(change, entries)
            {
                continue;
            }
            let works = if deleted_here {
                met.late.entry(entity)
            } else {
                owned.entry(entity)
            };
            latest(works.or_default(), node, change.clock);
        }
        for ((collection, gid), works) in owned {
            let mut seen = BTreeSet::new();
            if self.deleted_by(before, &owners, &collection, gid, &mut seen) == Some(cx.node) {
                met.late.insert((collection, gid), works);
            }
        }
        met
    }

    /// Whether a change from elsewhere, other than a deletion, is something someone did, as far as
    /// it and `entries`, what the facts hold of its entity, tell. It is not:
    ///
    /// - at wall 0, the value of a row an install or an upgrade found. Only the row's creation
    ///   counts, where nothing here made or deleted the row: a row the application puts in every
    ///   database is found in each, and one of them may have been deleted long ago;
    /// - a set an upgrade drew anew, dated just past a write the entity holds, that alters no value
    ///   held. An edit at that reading, by a device whose clock is behind, passes for one;
    /// - a write dated by a stamp, which a value found takes as an edit does. The stamp an edit
    ///   writes beside it counts;
    /// - a field the registry does not declare, which the application could not show.
    fn works(&self, change: &Change, entries: &[Entry]) -> bool {
        let held = entries.iter().find(|e| e.field == change.field);
        if change.field == DELETED {
            return change.clock.wall_ms != 0 || held.is_none();
        }
        let declared = self
            .schema
            .collection(&change.collection)
            .is_some_and(|c| c.fields.iter().any(|f| f.name == change.field));
        let redrawn = held.is_none_or(|e| e.value == Value::Null || same(&e.value, &change.value))
            && entries.iter().any(|e| {
                // Two devices that drew the set anew dated it alike.
                let at = (change.clock.wall_ms, change.clock.counter);
                at == just_past(e.clock) || at == (e.clock.wall_ms, e.clock.counter)
            });
        declared && change.clock.wall_ms != 0 && !redrawn && !self.stamped(change)
    }

    /// The node whose deletion removed the entity, itself or by an owner, as its own facts and
    /// its owners' tell without the groups they are in. Looks at the owners in the order the
    /// evaluator does, and at none past the first removed.
    fn deleted_by(
        &self,
        before: &Remembered<'_>,
        owners: &BTreeMap<(Gid, &str), &Value>,
        collection: &str,
        gid: Gid,
        seen: &mut BTreeSet<Gid>,
    ) -> Option<Gid> {
        if !seen.insert(gid) {
            return None;
        }
        let entries = before.entries(collection, gid);
        if let Some(clock) = deletion(&entries) {
            return Some(clock.node);
        }
        for f in &self.schema.collection(collection)?.fields {
            let FieldKind::Owner(target) = &f.kind else {
                continue;
            };
            let brought = owners.get(&(gid, f.name.as_str())).copied();
            let held = || entries.iter().find(|e| e.field == f.name);
            if let Some(Value::Ref(owner)) = brought.or_else(|| held().map(|e| &e.value))
                && let Some(node) = self.deleted_by(before, owners, target, *owner, seen)
            {
                return Some(node);
            }
        }
        None
    }

    /// The conflicts between deletions and concurrent work that `met` holds, once it is merged and
    /// the rows are up to date. An apply that brings neither a deletion nor work on a row deleted
    /// here asks nothing.
    pub(crate) fn lost_work(&self, cx: &Ctx, met: &Met) -> Result<Vec<Conflict>> {
        if !self.registry.reports_lost(None) {
            return Ok(Vec::new());
        }
        let ev = self.evaluator();
        let facts = Facts { db: cx.db };
        let mut session = ev.session(&facts);
        let mut lost: BTreeSet<(Entity, bool)> = BTreeSet::new();
        for ((collection, gid), works) in &met.late {
            let deaths = self.deaths(&facts, &mut session, collection, *gid);
            // Whoever did the work may have deleted the row too, before this replica or after.
            let gave_up = |(node, work): (&Gid, &Hlc)| {
                deaths.keys().any(|e| {
                    let deleted = met.given_up.get(&(e.clone(), *node));
                    deleted.is_some_and(|clock| clock > work)
                })
            };
            if deaths.values().any(|clock| clock.node == cx.node)
                && !deaths.keys().any(|e| met.deletions.contains_key(e))
                && !works.iter().all(gave_up)
                && let Ok(target) = session.target(collection, *gid)
            {
                lost.insert(((collection.clone(), target.canonical), false));
            }
        }
        // The rows this apply removed, and those it would have but for another that needs them.
        let removed: BTreeSet<(usize, Gid)> = cx
            .touched
            .iter()
            .filter(|(_, (_, deleted))| *deleted)
            .map(|((idx, _, gid), _)| (*idx, *gid))
            .chain(cx.hold_reasons.keys().copied())
            .filter(|(idx, _)| {
                self.registry
                    .reports_lost(Some(&self.collection(*idx).name))
            })
            .collect();
        if let Some(earliest) = met.deletions.values().min()
            && !removed.is_empty()
        {
            let edits = edits_kept(cx.db)?;
            let waits = last_sent(cx.db)? > 0;
            // Nothing this replica wrote is later than its clock when the apply began, but what
            // the apply collected, which is not sent.
            if edits || waits || cx.issued > *earliest {
                // The outbox is asked only about a row that holds a write of this replica or an
                // edit kept: any other lost no work of its own.
                let mut unsent = Outboxed::of(cx, waits)?;
                for (idx, gid) in removed {
                    let collection = &self.collection(idx).name;
                    let Ok(target) = session.target(collection, gid) else {
                        continue;
                    };
                    let mut members = Vec::new();
                    for &m in &target.members {
                        let member = (collection.clone(), m);
                        let entries = facts.entries(collection, m);
                        let kept = edits && self.edit_kept(cx.db, &member)?;
                        if kept
                            || met.replaced.contains(&member)
                            || entries.iter().any(|e| e.clock.node == cx.node)
                        {
                            members.push((member, entries, kept));
                        }
                    }
                    if members.is_empty() {
                        continue;
                    }
                    let deaths = self.deaths(&facts, &mut session, collection, gid);
                    let since = deaths
                        .keys()
                        .filter_map(|e| met.deletions.get(e))
                        .min()
                        .copied();
                    let Some(since) = since else {
                        continue;
                    };
                    let mut deleted_here = false;
                    for (e, clock) in &deaths {
                        if clock.node == cx.node || unsent.read(self, e)?.deleted {
                            deleted_here = true;
                            break;
                        }
                    }
                    if deleted_here {
                        continue;
                    }
                    let mut worked = false;
                    for (m, entries, kept) in &members {
                        let later = entries.iter().any(|e| {
                            e.clock.node == cx.node
                                && e.clock > since
                                && !self.dated_by_stamp(collection, &e.field)
                        });
                        // A row found that another replica made or deleted too was known to it.
                        let own = || {
                            entries
                                .iter()
                                .any(|e| e.field == DELETED && e.clock.node == cx.node)
                        };
                        if *kept || later || {
                            let unsent = unsent.read(self, m)?;
                            unsent.work || unsent.found && own()
                        } {
                            worked = true;
                            break;
                        }
                    }
                    if worked {
                        lost.insert(((collection.clone(), target.canonical), true));
                    }
                }
            }
        }
        cx.db.check()?;
        Ok(lost
            .into_iter()
            .map(|((collection, gid), remote_won)| Conflict {
                collection,
                gid,
                key: None,
                field: DELETED.into(),
                base: Some(Value::Int(0)),
                local: Value::Int(i64::from(!remote_won)),
                remote: Value::Int(i64::from(remote_won)),
                remote_won,
            })
            .collect())
    }

    /// The deletions that leave the entity's group without a live member: its members' own, and
    /// those of the rows that own them. Empty while a member lives.
    fn deaths<S: Source>(
        &self,
        facts: &Facts<'_>,
        session: &mut Session<'_, S>,
        collection: &str,
        gid: Gid,
    ) -> BTreeMap<Entity, Hlc> {
        let mut deaths = BTreeMap::new();
        let mut seen = BTreeSet::new();
        let mut queue = vec![(collection.to_string(), gid)];
        while let Some((collection, gid)) = queue.pop() {
            let Ok(target) = session.target(&collection, gid) else {
                continue;
            };
            if !target.live.is_empty() {
                continue;
            }
            for m in target.members {
                if !seen.insert((collection.clone(), m)) {
                    continue;
                }
                let entries = facts.entries(&collection, m);
                if let Some(clock) = deletion(&entries) {
                    deaths.insert((collection.clone(), m), clock);
                    continue;
                }
                for f in self
                    .schema
                    .collection(&collection)
                    .into_iter()
                    .flat_map(|c| &c.fields)
                {
                    if let FieldKind::Owner(owner) = &f.kind
                        && let Some(Value::Ref(named)) =
                            entries.iter().find(|e| e.field == f.name).map(|e| &e.value)
                    {
                        queue.push((owner.clone(), *named));
                    }
                }
            }
        }
        deaths
    }

    /// Whether an edit of the entity is kept until it is read back: no other replica can have seen
    /// it before it deleted something.
    fn edit_kept(&self, db: &Db, (collection, gid): &Entity) -> Result<bool> {
        let rows = db.query(
            &format!(
                "SELECT field FROM main.fongo_bases
                  WHERE collection = ?1 AND gid = ?2
                    AND local IS NOT base AND substr(local_clock, 1, 12) <> '{FOUND}'"
            ),
            &[Value::Text(collection.clone()), Value::Ref(*gid)],
        )?;
        for r in &rows {
            if !self.dated_by_stamp(collection, as_text(&r[0])?) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// What the outbox holds of the entities asked about, each read once.
struct Outboxed<'a> {
    db: &'a Db,
    node: Value,
    /// The question, or none while the outbox is empty.
    sql: Option<String>,
    read: BTreeMap<Entity, Unsent>,
}

impl<'a> Outboxed<'a> {
    /// `waits` says whether the outbox holds anything.
    fn of(cx: &Ctx<'a>, waits: bool) -> Result<Outboxed<'a>> {
        let mut sql = None;
        if waits {
            // Never empty, as a list of values must not be.
            let mut not_work = String::from("(0, 0)");
            // With nothing noted, nothing says what waits is work.
            for (first, last) in ranges(cx.db)?.unwrap_or_else(|| vec![(0, i64::MAX)]) {
                not_work.push_str(&format!(", ({first}, {last})"));
            }
            // A clock's text is 12 digits of wall time, 8 of counter and its node's id. The value
            // and clock of a group are those of its last change. The index is by `gid` alone.
            sql = Some(format!(
                "WITH not_work(first, last) AS (VALUES {not_work})
                 SELECT field, substr(clock, 1, 12) = '{FOUND}', value, max(seq)
                   FROM main.fongo_outbox
                  WHERE gid = ?1 AND collection = ?2 AND field <> '$alias'
                    AND substr(clock, 21) = ?3
                    AND (field = '$deleted' OR substr(clock, 1, 12) <> '{FOUND}')
                    AND NOT EXISTS (SELECT 1 FROM not_work WHERE seq BETWEEN first AND last)
                  GROUP BY field"
            ));
        }
        Ok(Outboxed {
            db: cx.db,
            node: Value::Text(cx.node.to_hex()),
            sql,
            read: BTreeMap::new(),
        })
    }

    /// What the entity's writes of this replica not sent hold, but for those [`NOT_WORK`] notes.
    fn read(&mut self, replica: &Replica, entity: &Entity) -> Result<Unsent> {
        let Some(sql) = &self.sql else {
            return Ok(Unsent::default());
        };
        if let Some(read) = self.read.get(entity) {
            return Ok(*read);
        }
        let (collection, gid) = entity;
        let rows = self.db.query(
            sql,
            &[
                Value::Ref(*gid),
                Value::Text(collection.clone()),
                self.node.clone(),
            ],
        )?;
        let mut unsent = Unsent::default();
        for r in rows {
            let field = as_text(&r[0])?;
            if field != DELETED {
                unsent.work |= !replica.dated_by_stamp(collection, field);
            } else if as_int(&r[1])? == 1 {
                unsent.found = true;
            } else {
                unsent.work = true;
                unsent.deleted = r[2] == Value::Int(1);
            }
        }
        self.read.insert(entity.clone(), unsent);
        Ok(unsent)
    }
}

/// Keeps under `key` the later of `clock` and the one there.
fn latest<K: Ord>(of: &mut BTreeMap<K, Hlc>, key: K, clock: Hlc) {
    let held = of.entry(key).or_insert(clock);
    *held = clock.max(*held);
}

/// Whether any edit is kept until it is read back.
fn edits_kept(db: &Db) -> Result<bool> {
    let rows = db.query("SELECT min(collection) FROM main.fongo_bases", &[])?;
    Ok(rows.first().is_some_and(|r| r[0] != Value::Null))
}

/// The sequence of the last change in the outbox, or 0.
fn last_sent(db: &Db) -> Result<i64> {
    let rows = db.query("SELECT coalesce(max(seq), 0) FROM main.fongo_outbox", &[])?;
    rows.first().map_or(Ok(0), |r| as_int(&r[0]))
}

/// Where the outbox ended before changes that are not new work are put there, for
/// [`Replica::not_work`]. `None` where no collection asks for lost work, so that nothing is noted.
pub(crate) struct Before(Option<i64>);

impl Replica {
    /// Begins to tell work from what is not in the outbox, where a collection asks for lost work
    /// and none did at the last install, or ends it where none asks any more. What waits when it
    /// begins counts as not work: no record says what of it was only sent again.
    pub(crate) fn tell_work(&self, db: &Db) -> Result<()> {
        let noted = meta_get(db, NOT_WORK)?.is_some();
        match (self.registry.reports_lost(None), noted) {
            (true, false) => {
                let waits = match last_sent(db)? {
                    0 => String::new(),
                    last => format!("0-{last}"),
                };
                meta_set(db, NOT_WORK, Value::Text(waits))
            }
            (false, true) => {
                db.exec(
                    "DELETE FROM main.fongo_meta WHERE key = ?1",
                    &[Value::Text(NOT_WORK.into())],
                )?;
                db.hold_settings()
            }
            _ => Ok(()),
        }
    }

    pub(crate) fn before_not_work(&self, db: &Db) -> Result<Before> {
        let asks = self.registry.reports_lost(None);
        Ok(Before(asks.then(|| last_sent(db)).transpose()?))
    }

    /// Notes that the first `count` changes put in the outbox past `before` are not new work; see
    /// [`NOT_WORK`].
    pub(crate) fn not_work(&self, db: &Db, before: Before, count: usize) -> Result<()> {
        let least = |after| -> Result<Option<i64>> {
            let rows = db.query(
                "SELECT seq FROM main.fongo_outbox WHERE seq > ?1 ORDER BY seq LIMIT 1",
                &[Value::Int(after)],
            )?;
            rows.first().map(|r| as_int(&r[0])).transpose()
        };
        let Before(Some(after)) = before else {
            return Ok(());
        };
        let Some(mut noted) = ranges(db)? else {
            return Ok(());
        };
        let (Some(oldest), Some(first), true) = (least(0)?, least(after)?, count > 0) else {
            return Ok(());
        };
        let last = first.saturating_add(i64::try_from(count).unwrap_or(i64::MAX) - 1);
        noted.retain(|(_, last)| *last >= oldest);
        match noted.last_mut() {
            Some(before) if before.1 >= first - 1 => before.1 = last,
            _ => noted.push((first, last)),
        }
        let noted: Vec<String> = noted.iter().map(|(a, b)| format!("{a}-{b}")).collect();
        meta_set(db, NOT_WORK, Value::Text(noted.join(",")))
    }
}

/// The ranges [`NOT_WORK`] holds, or `None` where no install under a registry that asks for lost
/// work made it. One that does not parse is none.
fn ranges(db: &Db) -> Result<Option<Vec<(i64, i64)>>> {
    let Some(Value::Text(noted)) = meta_get(db, NOT_WORK)? else {
        return Ok(None);
    };
    Ok(Some(
        noted
            .split(',')
            .filter_map(|range| {
                let (first, last) = range.split_once('-')?;
                Some((first.parse().ok()?, last.parse().ok()?))
            })
            .collect(),
    ))
}

/// The clock of the deletion that wins among an entity's entries, if one does.
fn deletion(entries: &[Entry]) -> Option<Hlc> {
    entries
        .iter()
        .find(|e| e.field == DELETED && e.value == Value::Int(1))
        .map(|e| e.clock)
}
