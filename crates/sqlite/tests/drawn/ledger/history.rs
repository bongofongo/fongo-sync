//! An owner loss can leave a write on another member even after the original is deleted.
//! Record the opportunity when it happens. Resolve it once all replicas have named their
//! acts, so a peer's write can be picked even if it has since disappeared from every row.

use super::{
    Act, BTreeMap, BTreeSet, Book, Change, DELETED, Entry, Gid, Hlc, Merge, Schema, Value, winners,
};

/// Which fields of which acts had reached this replica. A pull can cut a bundle in two.
type Arrivals = BTreeMap<(Gid, Hlc), BTreeSet<String>>;

struct Opportunity {
    hub_len: usize,
    collection: String,
    /// The group as it stood before the loss (or the members arriving dead).
    from: Arrivals,
    lending: BTreeSet<Gid>,
    survivors: BTreeSet<Gid>,
    /// Competing writes at the end of the batch.
    present: Arrivals,
}

#[derive(Default)]
pub(super) struct History {
    previous: Merge,
    opportunities: Vec<Opportunity>,
}

impl History {
    /// All members at this key before the step, including any no longer live.
    pub(super) fn group(&self, canonical: Gid) -> impl Iterator<Item = Gid> + '_ {
        self.previous
            .entities
            .iter()
            .filter_map(move |(&g, e)| (e.canonical == canonical).then_some(g))
    }

    /// Did both members belong to this edit's live group before collection?
    pub(super) fn were_live_together(&self, a: Gid, b: Gid) -> bool {
        let live_group = |g| {
            self.previous
                .entities
                .get(&g)
                .filter(|e| e.live)
                .map(|e| e.canonical)
        };
        matches!((live_group(a), live_group(b)), (Some(x), Some(y)) if x == y)
    }

    pub(super) fn step(&mut self, hub_len: usize, prior: &[Change], after: Merge, seen: &[Change]) {
        let before = std::mem::replace(&mut self.previous, after);
        let after = &self.previous;
        let mut live = BTreeMap::<Gid, BTreeSet<Gid>>::new();
        let mut was = BTreeMap::<Gid, BTreeSet<Gid>>::new();
        for (state, groups) in [(&before, &mut was), (after, &mut live)] {
            for (&g, e) in &state.entities {
                if e.live {
                    groups.entry(e.canonical).or_default().insert(g);
                }
            }
        }
        // Separate groups may join in this batch. Each can lose its own shown write.
        let mut losses = BTreeMap::<(Gid, Option<Gid>), BTreeSet<Gid>>::new();
        for (&g, e) in &after.entities {
            if e.live
                || !live.contains_key(&e.canonical)
                || matches!(e.registers.get(DELETED), Some((Value::Int(1), _)))
            {
                continue;
            }
            let old = before
                .entities
                .get(&g)
                .filter(|m| was.contains_key(&m.canonical));
            if old.is_none_or(|m| m.live) {
                losses
                    .entry((e.canonical, old.map(|m| m.canonical)))
                    .or_default()
                    .insert(g);
            }
        }
        let arrivals = |changes: &[Change], members: &BTreeSet<Gid>| {
            let mut seen = Arrivals::new();
            for ch in changes.iter().filter(|ch| members.contains(&ch.gid)) {
                seen.entry((ch.gid, ch.clock))
                    .or_default()
                    .insert(ch.field.clone());
            }
            seen
        };
        for ((group, old), lending) in losses {
            let survivors = &live[&group];
            let from = match old {
                Some(g) => arrivals(prior, &was[&g]),
                None => arrivals(seen, &lending),
            };
            self.opportunities.push(Opportunity {
                hub_len,
                collection: after.entities[&group].collection.clone(),
                from,
                lending,
                survivors: survivors.clone(),
                present: arrivals(seen, survivors),
            });
        }
    }
}

/// Replay in log order across replicas. A copy can only reach a peer after a push
/// has grown the log. Stable sorting keeps each replica's local steps in order
/// between pushes. The arrival sets prevent crediting a peer before delivery.
///
/// Attribute only a winning field to its new holders. The value comes from the
/// application's row. No copy in this step's outbox is required or taken as evidence.
pub fn transfers<'a>(
    schema: &Schema,
    acts: &[Entry],
    books: impl IntoIterator<Item = &'a Book>,
) -> Vec<Entry> {
    let mut events: Vec<_> = books
        .into_iter()
        .flat_map(|b| &b.history.opportunities)
        .collect();
    events.sort_by_key(|o| o.hub_len);
    let mut copies = Vec::new();
    for o in events {
        let c = schema.collection(&o.collection).unwrap();
        let candidates: Vec<_> = acts
            .iter()
            .chain(&copies)
            .filter(|e| e.collection == o.collection)
            .collect();
        let arrived = |set: &Arrivals, e: &Entry, f: &str| {
            set.get(&(e.gid, e.clock))
                .is_some_and(|fields| fields.contains(f))
        };
        let chosen = winners(c, &candidates, |e, f| {
            arrived(&o.from, e, f) || arrived(&o.present, e, f)
        });
        // Keep a set together, with only the fields of it that actually arrived.
        let mut next = BTreeMap::new();
        for (field, e) in chosen {
            if !o.lending.contains(&e.gid) || c.stays(&field) || !arrived(&o.from, e, &field) {
                continue;
            }
            for &gid in &o.survivors {
                let copy = next.entry((gid, e.order())).or_insert_with(|| Entry {
                    gid,
                    row: BTreeMap::new(),
                    ..e.clone()
                });
                if let Some(value) = e.row.get(&field) {
                    copy.row.insert(field.clone(), value.clone());
                }
            }
        }
        for mut copy in next.into_values() {
            copy.act = Act::Set(copy.row.keys().cloned().collect());
            copies.push(copy);
        }
    }
    copies
}
