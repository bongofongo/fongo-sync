use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use crate::change::{Change, DELETED, wins};
use crate::clock::Hlc;
use crate::eval::{Evaluator, Session, Shown, Target, Undetermined};
use crate::model::{Collection, FieldKind, Identity};
use crate::source::{Overlay, Source};
use crate::value::{Gid, Value};

/// What [`Evaluator::rehomed`] answers.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Rehomed {
    /// The writes moved, each to the member it goes to.
    pub moved: Vec<Change>,
    /// The entities, with their collections, whose facts the answer read as they will be.
    pub read: Vec<(String, Gid)>,
}

impl Evaluator<'_> {
    /// The writes that keep each group showing, once `batch` is merged into `before`, what its
    /// members killed by their owners held, as an edit of the group goes to every live member.
    ///
    /// - For each member live before and dead after, not deleted itself, in a group that keeps a
    ///   live member: each write the row showed that the dying member held. The member may have
    ///   joined the group in the batch that leaves it dead.
    /// - For each group live after whose members dead after, not deleted themselves, include some
    ///   that were in no live group before (a group revived, or a member that arrives dead or
    ///   joins dead): each write those members would show were they live, from what they hold
    ///   after the batch.
    ///
    /// Each such write that no write of a member live after passes goes with its value and clock
    /// to every member live after that holds nothing passing it. A `together` set's fields go
    /// together. Owner fields and a natural key's fields stay, and a member deleted lends nothing.
    ///
    /// A group shows only its live members' writes, so without these a write held only by
    /// members whose owners die is lost to the group, though it is the latest. A revival moves at
    /// most one write a field to each member live after, so at most the fields times those
    /// members, however many members died; the members dead are read once each.
    ///
    /// `Undetermined` if [`Evaluator::affected`] is, or a target it needs.
    pub fn rehomed<S: Source>(
        &self,
        before: &S,
        batch: &[Change],
    ) -> Result<Rehomed, Undetermined> {
        let schema = self.schema();
        let groups = self.affected(before, batch)?;
        let after = Overlay::new(schema, before, batch);
        let mut was = self.session(before);
        let mut will = self.session(&after);
        let mut moved: Vec<Change> = Vec::new();
        let mut sent = BTreeSet::new();
        let mut looked = BTreeSet::new();
        let mut revived = BTreeSet::new();
        for (collection, gid) in &groups {
            let Some(home) = schema
                .collections
                .iter()
                .position(|c| &c.name == collection)
            else {
                continue;
            };
            let coll = &schema.collections[home];
            let old = was.shared(collection, *gid)?;
            if !old.live.is_empty() && looked.insert((collection.clone(), old.canonical)) {
                // The dying members, by the group each is in after the batch.
                let mut dying: BTreeMap<Gid, (Rc<Target>, Vec<Gid>)> = BTreeMap::new();
                for &m in &old.live {
                    if will.member_live(m)? || deleted(&mut will, m)? {
                        continue;
                    }
                    let new = will.shared(collection, m)?;
                    if new.live.is_empty() {
                        continue;
                    }
                    dying
                        .entry(new.canonical)
                        .or_insert_with(|| (new.clone(), Vec::new()))
                        .1
                        .push(m);
                }
                let shown = if dying.is_empty() {
                    Vec::new()
                } else {
                    was.shown(home, &old.live)?
                };
                for (new, dead) in dying.values() {
                    let now = will.shown(home, &new.live)?;
                    let out = lent(coll, &shown, &now, dead, &mut was)?;
                    send(coll, out, new, &mut will, &mut sent, &mut moved)?;
                }
            }
            let new = will.shared(collection, *gid)?;
            if new.live.is_empty() || !revived.insert((collection.clone(), new.canonical)) {
                continue;
            }
            let mut lending = Vec::new();
            for &m in &new.members {
                if will.member_live(m)?
                    || deleted(&mut will, m)?
                    || !was.shared(collection, m)?.live.is_empty()
                {
                    continue;
                }
                lending.push(m);
            }
            if lending.is_empty() {
                continue;
            }
            let shown = will.shown(home, &lending)?;
            let now = will.shown(home, &new.live)?;
            let out = lent(coll, &shown, &now, &lending, &mut will)?;
            send(coll, out, &new, &mut will, &mut sent, &mut moved)?;
        }
        Ok(Rehomed {
            moved,
            read: will.consulted(),
        })
    }
}

/// Whether `m` holds `$deleted` = 1.
fn deleted<S: Source>(s: &mut Session<'_, S>, m: Gid) -> Result<bool, Undetermined> {
    Ok(matches!(s.register(m, DELETED)?, Some((Value::Int(1), _))))
}

/// Whether a field of `coll` stays with its member: an owner field, or a natural key's.
fn stays(coll: &Collection, name: &str) -> bool {
    coll.fields
        .iter()
        .any(|f| f.name == name && matches!(f.kind, FieldKind::Owner(_)))
        || matches!(&coll.identity, Identity::Natural(key) if key.iter().any(|k| k == name))
}

/// The writes of `shown` that `now` does not pass, each as one of `holders` holds it in `held`:
/// for a field, the write `shown` names; for a `together` set, the set's fields written at the
/// set's latest clock in `shown`, by the holder whose latest write to the set that is.
fn lent<S: Source>(
    coll: &Collection,
    shown: &[Shown<'_>],
    now: &[Shown<'_>],
    holders: &[Gid],
    held: &mut Session<'_, S>,
) -> Result<Vec<(String, Value, Hlc)>, Undetermined> {
    let mut out = Vec::new();
    for ((f, value, clock), (_, now_value, now_clock)) in shown.iter().zip(now) {
        if coll.together.iter().any(|s| s.contains(&f.name)) || stays(coll, &f.name) {
            continue;
        }
        let (Some(value), Some(clock)) = (value, clock) else {
            continue;
        };
        let passed = match (now_value, now_clock) {
            (Some(v), Some(k)) => !wins(f.strategy, Some((v, k)), value, clock),
            _ => false,
        };
        if passed {
            continue;
        }
        for &d in holders {
            if let Some((v, k)) = held.register(d, &f.name)?
                && k == *clock
                && v.total_cmp(value).is_eq()
            {
                out.push((f.name.clone(), v, k));
                break;
            }
        }
    }
    for set in &coll.together {
        let at = |rows: &[Shown<'_>]| {
            rows.iter()
                .find(|(f, _, _)| set.contains(&f.name))
                .and_then(|(_, _, k)| *k)
        };
        let Some(at_was) = at(shown) else {
            continue;
        };
        if at(now).is_some_and(|k| k >= at_was) {
            continue;
        }
        for &d in holders {
            let mut writes = Vec::new();
            for name in set {
                if let Some((v, k)) = held.register(d, name)? {
                    writes.push((name.clone(), v, k));
                }
            }
            if writes.iter().map(|(_, _, k)| *k).max() == Some(at_was) {
                out.extend(
                    writes
                        .into_iter()
                        .filter(|(name, _, k)| *k == at_was && !stays(coll, name)),
                );
                break;
            }
        }
    }
    Ok(out)
}

/// Sends each write of `out` to every live member of `new` that holds nothing passing it.
fn send<S: Source>(
    coll: &Collection,
    out: Vec<(String, Value, Hlc)>,
    new: &Target,
    will: &mut Session<'_, S>,
    sent: &mut BTreeSet<(Gid, String, Hlc)>,
    moved: &mut Vec<Change>,
) -> Result<(), Undetermined> {
    for (field, value, clock) in out {
        let set = coll.together.iter().find(|s| s.contains(&field));
        let strategy = coll
            .fields
            .iter()
            .find(|f| f.name == field)
            .map(|f| f.strategy);
        for &to in &new.live {
            let passed = match set {
                Some(set) => {
                    let mut latest = None;
                    for name in set {
                        if let Some((_, k)) = will.register(to, name)? {
                            latest = latest.max(Some(k));
                        }
                    }
                    latest.is_some_and(|k| k >= clock)
                }
                None => match (strategy, will.register(to, &field)?) {
                    (Some(st), Some((v, k))) => !wins(st, Some((&v, &k)), &value, &clock),
                    _ => false,
                },
            };
            if !passed && sent.insert((to, field.clone(), clock)) {
                moved.push(Change {
                    collection: new.collection.clone(),
                    gid: to,
                    field: field.clone(),
                    value: value.clone(),
                    clock,
                });
            }
        }
    }
    Ok(())
}
