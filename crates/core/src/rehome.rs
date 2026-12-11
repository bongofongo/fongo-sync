use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use crate::change::{Change, DELETED, wins};
use crate::eval::{Evaluator, Target, Undetermined};
use crate::model::{FieldKind, Identity};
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
    /// The writes that keep each group showing, once `batch` is merged into `before`, what its row
    /// showed before, where members of it die with their owners. For each member live before and
    /// dead after, not deleted itself, in a group that keeps a live member: each write the row
    /// showed that the dying member held, and that no write of a member live after passes, goes
    /// with its value and clock to every member live after that holds nothing passing it, as an
    /// edit of the group goes to every live member. A `together` set's fields go together, as the
    /// row showed them. Owner fields and a natural key's fields stay, and a member deleted lends
    /// nothing. The member may have joined the group in the batch that leaves it dead.
    ///
    /// A group shows only its live members' writes, so without these a write held only by
    /// members whose owners die is lost to the group, though it is the latest.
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
            if old.live.is_empty() || !looked.insert((collection.clone(), old.canonical)) {
                continue;
            }
            // The dying members, by the group each is in after the batch.
            let mut dying: BTreeMap<Gid, (Rc<Target>, Vec<Gid>)> = BTreeMap::new();
            for &m in &old.live {
                if will.member_live(m)?
                    || matches!(will.register(m, DELETED)?, Some((Value::Int(1), _)))
                {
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
            if dying.is_empty() {
                continue;
            }
            let stays = |name: &str| {
                coll.fields
                    .iter()
                    .any(|f| f.name == name && matches!(f.kind, FieldKind::Owner(_)))
                    || matches!(&coll.identity, Identity::Natural(key) if key.iter().any(|k| k == name))
            };
            let shown = was.shown(home, &old.live)?;
            for (new, dead) in dying.values() {
                let now = will.shown(home, &new.live)?;
                let mut out = Vec::new();
                for ((f, value, clock), (_, now_value, now_clock)) in shown.iter().zip(&now) {
                    if coll.together.iter().any(|s| s.contains(&f.name)) || stays(&f.name) {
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
                    for &d in dead {
                        if let Some((v, k)) = was.register(d, &f.name)?
                            && k == *clock
                            && v.total_cmp(value).is_eq()
                        {
                            out.push((f.name.clone(), v, k));
                            break;
                        }
                    }
                }
                for set in &coll.together {
                    let at = |rows: &[crate::eval::Shown<'_>]| {
                        rows.iter()
                            .find(|(f, _, _)| set.contains(&f.name))
                            .and_then(|(_, _, k)| *k)
                    };
                    let Some(at_was) = at(&shown) else {
                        continue;
                    };
                    if at(&now).is_some_and(|k| k >= at_was) {
                        continue;
                    }
                    for &d in dead {
                        let mut held = Vec::new();
                        for name in set {
                            if let Some((v, k)) = was.register(d, name)? {
                                held.push((name.clone(), v, k));
                            }
                        }
                        if held.iter().map(|(_, _, k)| *k).max() == Some(at_was) {
                            out.extend(
                                held.into_iter()
                                    .filter(|(name, _, k)| *k == at_was && !stays(name)),
                            );
                            break;
                        }
                    }
                }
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
                                (Some(st), Some((v, k))) => {
                                    !wins(st, Some((&v, &k)), &value, &clock)
                                }
                                _ => false,
                            },
                        };
                        if !passed && sent.insert((to, field.clone(), clock)) {
                            moved.push(Change {
                                collection: collection.clone(),
                                gid: to,
                                field: field.clone(),
                                value: value.clone(),
                                clock,
                            });
                        }
                    }
                }
            }
        }
        Ok(Rehomed {
            moved,
            read: will.consulted(),
        })
    }
}
