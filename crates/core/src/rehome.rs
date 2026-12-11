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
    /// members whose owners die is lost to the group, though it is the latest.
    ///
    /// Cost: at most one write a field goes to each member live after, however many members died,
    /// and those dead are read once each. Every replica holding the write sends it, unless a copy
    /// already reached it with the death, so a group of `n` live members held by `h` replicas that
    /// take the death apart may take `h × n` copies. The `h` include the replica that killed the
    /// member without holding it: the member reaches it dead, from no live group, so it lends
    /// as a revived member does, and it may be the last replica holding the write. None can be
    /// left out: a member live here may be dead elsewhere, where a copy reaching it moves no
    /// further, and no replica can count on another's copy, which may never come. With a handful
    /// of twins that is a few changes; with hundreds of members, and every copy read against the
    /// whole group, it is minutes of work.
    ///
    /// A member whose answer needs more work than the evaluator's limits allow lends nothing, and
    /// a group whose answer does takes nothing; the other groups' moves stand. Where
    /// [`Evaluator::affected`] needs more, every entity is looked at.
    pub fn rehomed<S: Source>(&self, before: &S, batch: &[Change]) -> Rehomed {
        let schema = self.schema();
        let after = Overlay::new(schema, before, batch);
        let groups = self
            .affected(before, batch)
            .unwrap_or_else(|Undetermined| self.everything(&after));
        let mut was = self.session(before);
        let mut will = self.session(&after);
        let mut moves = Moves::default();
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
            if let Ok(old) = was.shared(collection, *gid)
                && !old.live.is_empty()
                && looked.insert((collection.clone(), old.canonical))
            {
                // The dying members, by the group each is in after the batch.
                let mut dying: BTreeMap<Gid, (Rc<Target>, Vec<Gid>)> = BTreeMap::new();
                for &m in &old.live {
                    if let Ok(Some(new)) = dies_into(&mut will, collection, m) {
                        dying
                            .entry(new.canonical)
                            .or_insert_with(|| (new.clone(), Vec::new()))
                            .1
                            .push(m);
                    }
                }
                if !dying.is_empty()
                    && let Ok(shown) = was.shown(home, &old.live)
                {
                    for (new, dead) in dying.values() {
                        if let Ok(due) = will.shown(home, &new.live).and_then(|now| {
                            let out = lent(coll, &shown, &now, dead, &mut was)?;
                            due(coll, out, new, &mut will)
                        }) {
                            moves.add(&new.collection, due);
                        }
                    }
                }
            }
            let Ok(new) = will.shared(collection, *gid) else {
                continue;
            };
            if new.live.is_empty() || !revived.insert((collection.clone(), new.canonical)) {
                continue;
            }
            let mut lending = Vec::new();
            for &m in &new.members {
                if matches!(lends(&mut was, &mut will, collection, m), Ok(true)) {
                    lending.push(m);
                }
            }
            if lending.is_empty() {
                continue;
            }
            if let Ok(due) = will.shown(home, &lending).and_then(|shown| {
                let now = will.shown(home, &new.live)?;
                let out = lent(coll, &shown, &now, &lending, &mut will)?;
                due(coll, out, &new, &mut will)
            }) {
                moves.add(&new.collection, due);
            }
        }
        Rehomed {
            moved: moves.moved,
            read: will.consulted(),
        }
    }
}

/// The writes moved, each to a member once.
#[derive(Default)]
struct Moves {
    sent: BTreeSet<(Gid, String, Hlc)>,
    moved: Vec<Change>,
}

impl Moves {
    /// Adds each of `due`, a write and the member it goes to, not added before.
    fn add(&mut self, collection: &str, due: Vec<(Gid, String, Value, Hlc)>) {
        for (gid, field, value, clock) in due {
            if self.sent.insert((gid, field.clone(), clock)) {
                self.moved.push(Change {
                    collection: collection.to_owned(),
                    gid,
                    field,
                    value,
                    clock,
                });
            }
        }
    }
}

/// The group `m`, live before the batch, is in after it, where `m` dies in it with its owner,
/// not deleted itself, and the group keeps a live member.
fn dies_into<S: Source>(
    will: &mut Session<'_, S>,
    collection: &str,
    m: Gid,
) -> Result<Option<Rc<Target>>, Undetermined> {
    if will.member_live(m)? || deleted(will, m)? {
        return Ok(None);
    }
    let new = will.shared(collection, m)?;
    Ok((!new.live.is_empty()).then_some(new))
}

/// Whether `m`, of a group live after the batch, lends to it: dead after, not deleted itself,
/// and in no live group before.
fn lends<S: Source, T: Source>(
    was: &mut Session<'_, S>,
    will: &mut Session<'_, T>,
    collection: &str,
    m: Gid,
) -> Result<bool, Undetermined> {
    Ok(!will.member_live(m)? && !deleted(will, m)? && was.shared(collection, m)?.live.is_empty())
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

/// Each write of `out` with each live member of `new` that holds nothing passing it, all read
/// before any is answered, so a group whose reads are undetermined sends nothing of a `together`
/// set.
fn due<S: Source>(
    coll: &Collection,
    out: Vec<(String, Value, Hlc)>,
    new: &Target,
    will: &mut Session<'_, S>,
) -> Result<Vec<(Gid, String, Value, Hlc)>, Undetermined> {
    let mut due = Vec::new();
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
            if !passed {
                due.push((to, field.clone(), value.clone(), clock));
            }
        }
    }
    Ok(due)
}
