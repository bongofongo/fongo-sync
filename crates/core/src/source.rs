//! The facts a replica keeps about the changes it has merged, and the questions the evaluator asks
//! of them. Storing a change is mechanical: [`admit`] says which slot it competes for and the slot
//! keeps the winner. Nothing here decides which collection a gid belongs to, whether a natural key
//! holds, or which aliases count; [`crate::eval`] decides that from these facts.

use std::collections::{BTreeMap, BTreeSet};

use crate::change::{Change, DELETED, Strategy, wins};
use crate::clock::Hlc;
use crate::model::{ALIAS, Identity, KEY_ENTRIES, Schema};
use crate::total::{Total, same};
use crate::value::{Gid, Value};

/// A collection has received a valid change to a gid; `first` is the smallest clock among them.
#[derive(Debug, Clone, PartialEq)]
pub struct Claim {
    pub collection: String,
    pub first: Hlc,
}

/// One kept entry of a field.
#[derive(Debug, Clone, PartialEq)]
pub struct Entry {
    pub field: String,
    pub value: Value,
    pub clock: Hlc,
}

/// A valid alias change: `from` and `to` are one entity of `collection`, if both belong to it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Alias {
    pub collection: String,
    pub from: Gid,
    pub to: Gid,
}

/// How the entries of one field are kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Slot {
    /// One entry: the winner by this strategy (`crate::wins`).
    One(Strategy),
    /// The [`KEY_ENTRIES`] entries with the smallest clocks, ties to
    /// the smaller value under `Value::total_cmp`. Used for the key fields of a natural
    /// collection: those entries decide whether the entity's key holds.
    Earliest,
}

/// What storing a change means.
#[derive(Debug, Clone, PartialEq)]
pub struct Fact {
    pub collection: String,
    pub gid: Gid,
    pub clock: Hlc,
    pub body: Body,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Body {
    /// Keep `value` at `clock` in the field's slot, as `slot` says.
    Field {
        field: String,
        value: Value,
        slot: Slot,
    },
    /// Keep the alias from `gid` to `target`.
    Alias { target: Gid },
}

/// The fact a change contributes, or `None` if `model::view` ignores it outright: an unknown
/// collection, a clock `Hlc::encode` cannot hold, an alias that does not name another gid, or a
/// `$deleted` that is neither `Int(0)` nor `Int(1)`.
///
/// A store keeps, for each (collection, gid) any fact names, the smallest clock among those facts
/// (a [`Claim`]); for each (collection, gid, field), entries as the fact's [`Slot`] says; and the
/// set of aliases. Undeclared fields are kept like declared ones. Merging facts this way is
/// order-independent and idempotent, also where two changes to one field share a clock: every
/// slot orders its entries totally.
pub fn admit(schema: &Schema, change: &Change) -> Option<Fact> {
    let collection = schema.collection(&change.collection)?;
    if !well_formed(change) {
        return None;
    }
    let body = if let (ALIAS, Value::Ref(target)) = (&change.field[..], &change.value) {
        Body::Alias { target: *target }
    } else {
        Body::Field {
            field: change.field.clone(),
            value: change.value.clone(),
            slot: slot(schema, &collection.name, &change.field),
        }
    };
    Some(Fact {
        collection: change.collection.clone(),
        gid: change.gid,
        clock: change.clock,
        body,
    })
}

/// Whether [`admit`] keeps `change` in a schema that declares its collection: its clock is one
/// `Hlc::encode` holds, a `$deleted` is `Int(0)` or `Int(1)`, and an alias names another gid.
pub fn well_formed(change: &Change) -> bool {
    change.clock.encodable()
        && match &change.field[..] {
            DELETED => matches!(change.value, Value::Int(0 | 1)),
            ALIAS => matches!(change.value, Value::Ref(target) if target != change.gid),
            _ => true,
        }
}

/// How a field of a declared collection is kept.
pub fn slot(schema: &Schema, collection: &str, field: &str) -> Slot {
    let Some(c) = schema.collection(collection) else {
        return Slot::One(Strategy::Lww);
    };
    if let Identity::Natural(key) = &c.identity
        && key.iter().any(|k| k == field)
    {
        return Slot::Earliest;
    }
    match c.fields.iter().find(|f| f.name == field) {
        Some(f) if field != DELETED => Slot::One(f.strategy),
        _ => Slot::One(Strategy::Lww),
    }
}

/// Keeps `value` at `clock` in `entries` as `slot` says. Returns whether anything changed, and a
/// value no entry holds any more, if one went. A store that keeps facts elsewhere than in
/// [`Store`] keeps each field's entries with this.
pub fn keep(
    slot: Slot,
    entries: &mut Vec<(Value, Hlc)>,
    value: &Value,
    clock: Hlc,
) -> (bool, Option<Value>) {
    match slot {
        Slot::One(strategy) => match entries.first() {
            Some((v, k)) if !wins(strategy, Some((v, k)), value, &clock) => (false, None),
            _ => {
                let old = entries.pop().map(|(v, _)| v);
                entries.clear();
                entries.push((value.clone(), clock));
                (true, old)
            }
        },
        Slot::Earliest => {
            if entries.iter().any(|(v, k)| *k == clock && same(v, value)) {
                return (false, None);
            }
            entries.push((value.clone(), clock));
            entries.sort_by(|a, b| a.1.cmp(&b.1).then(a.0.total_cmp(&b.0)));
            if entries.len() <= KEY_ENTRIES {
                return (true, None);
            }
            let (evicted, at) = entries.pop().expect("more than KEY_ENTRIES");
            if at == clock && same(&evicted, value) {
                return (false, None);
            }
            let still_held = entries.iter().any(|(v, _)| same(v, &evicted));
            (true, (!still_held).then_some(evicted))
        }
    }
}

/// Whether keeping `fact` would change anything `base` keeps.
pub(crate) fn alters<S: Source>(base: &S, fact: &Fact) -> bool {
    let claimed = base
        .claims(fact.gid)
        .into_iter()
        .any(|c| c.collection == fact.collection && c.first <= fact.clock);
    if !claimed {
        return true;
    }
    match &fact.body {
        Body::Alias { target } => !base.aliases(fact.gid).contains(&Alias {
            collection: fact.collection.clone(),
            from: fact.gid,
            to: *target,
        }),
        Body::Field { field, value, slot } => {
            let mut kept: Vec<(Value, Hlc)> = base
                .entries(&fact.collection, fact.gid)
                .into_iter()
                .filter(|e| &e.field == field)
                .map(|e| (e.value, e.clock))
                .collect();
            keep(*slot, &mut kept, value, fact.clock).0
        }
    }
}

/// The questions the evaluator asks. A database adapter answers them with indexed queries over
/// the facts [`admit`] describes; [`Store`] answers them in memory.
pub trait Source {
    /// Every collection with a fact about `gid`, each with the smallest clock among its facts.
    fn claims(&self, gid: Gid) -> Vec<Claim>;
    /// Every entry kept for `gid` in `collection`.
    fn entries(&self, collection: &str, gid: Gid) -> Vec<Entry>;
    /// Every alias kept with `gid` at either end.
    fn aliases(&self, gid: Gid) -> Vec<Alias>;
    /// The gids that, in `collection`, keep for each pair an entry of that field equal to that
    /// value under `Value::total_cmp`. Must not omit one; may include gids that do not qualify.
    fn holding(&self, collection: &str, fields: &[(&str, &Value)]) -> Vec<Gid>;
    /// The holders of one of `fields`, which must not be empty: its index, chosen by the source,
    /// and the gids that answer for it.
    ///
    /// A gid qualifies for the field at index `i` if all three hold:
    /// - it is kept in `collection`: of the claims [`Source::claims`] returns for it in
    ///   collections `schema` declares, the one in `collection` has the smallest `first`, ties
    ///   going to the smaller collection name;
    /// - its entry of [`DELETED`] in `collection`, if it has one, is not `Int(1)`;
    /// - it has an entry of `fields[i].0` in `collection` whose value equals one of `fields[i].1`
    ///   under `Value::total_cmp`.
    ///
    /// The answer must contain every gid that qualifies for the chosen field, and may contain
    /// any other gid. The choice must depend only on the facts kept and the arguments, and should
    /// be the field with the fewest qualifying gids, as far as the source can tell cheaply;
    /// [`Store`] chooses exactly that, ties to the smaller index. A caller's answer must not
    /// depend on the choice.
    fn holders(
        &self,
        schema: &Schema,
        collection: &str,
        fields: &[(&str, &[Value])],
    ) -> (usize, Vec<Gid>);
    /// Every gid with a claim.
    fn gids(&self) -> Vec<Gid>;
}

type Entries = BTreeMap<String, Vec<(Value, Hlc)>>;

/// Facts held in memory, indexed as [`Source`] needs.
#[derive(Debug, Clone, Default)]
pub struct Store {
    claims: BTreeMap<Gid, BTreeMap<String, Hlc>>,
    fields: BTreeMap<(String, Gid), Entries>,
    aliases: BTreeMap<Gid, BTreeSet<Alias>>,
    index: BTreeMap<(String, String, Total), BTreeSet<Gid>>,
}

impl Store {
    /// Stores what `change` contributes. Returns whether any kept fact changed.
    pub fn merge(&mut self, schema: &Schema, change: &Change) -> bool {
        admit(schema, change).is_some_and(|fact| self.keep(&fact))
    }

    /// Stores a fact. Returns whether any kept fact changed.
    pub fn keep(&mut self, fact: &Fact) -> bool {
        let claims = self.claims.entry(fact.gid).or_default();
        let mut changed = match claims.get(&fact.collection) {
            Some(first) if *first <= fact.clock => false,
            _ => {
                claims.insert(fact.collection.clone(), fact.clock);
                true
            }
        };
        match &fact.body {
            Body::Alias { target } => {
                let alias = Alias {
                    collection: fact.collection.clone(),
                    from: fact.gid,
                    to: *target,
                };
                self.aliases
                    .entry(*target)
                    .or_default()
                    .insert(alias.clone());
                changed |= self.aliases.entry(fact.gid).or_default().insert(alias);
            }
            Body::Field { field, value, slot } => {
                let entries = self
                    .fields
                    .entry((fact.collection.clone(), fact.gid))
                    .or_default()
                    .entry(field.clone())
                    .or_default();
                let (kept, displaced) = keep(*slot, entries, value, fact.clock);
                if kept {
                    changed = true;
                    if let Some(old) = displaced {
                        let key = (fact.collection.clone(), field.clone(), Total(old));
                        if let Some(set) = self.index.get_mut(&key) {
                            set.remove(&fact.gid);
                            if set.is_empty() {
                                self.index.remove(&key);
                            }
                        }
                    }
                    self.index
                        .entry((fact.collection.clone(), field.clone(), Total(value.clone())))
                        .or_default()
                        .insert(fact.gid);
                }
            }
        }
        changed
    }

    /// Whether `gid` qualifies for [`Source::holders`] in `collection`, but for holding a value.
    fn kept_live(&self, schema: &Schema, collection: &str, gid: Gid) -> bool {
        let kept = self.claims.get(&gid).and_then(|claims| {
            claims
                .iter()
                .filter(|(c, _)| schema.collection(c).is_some())
                .min_by(|a, b| a.1.cmp(b.1).then(a.0.cmp(b.0)))
                .map(|(c, _)| c.as_str())
        }) == Some(collection);
        kept && !self
            .fields
            .get(&(collection.to_string(), gid))
            .and_then(|fields| fields.get(DELETED))
            .is_some_and(|e| e.iter().any(|(v, _)| matches!(v, Value::Int(1))))
    }

    fn touched(&self, collection: &str) -> Vec<Gid> {
        self.claims
            .iter()
            .filter(|(_, c)| c.contains_key(collection))
            .map(|(g, _)| *g)
            .collect()
    }
}

impl Source for Store {
    fn claims(&self, gid: Gid) -> Vec<Claim> {
        self.claims
            .get(&gid)
            .into_iter()
            .flatten()
            .map(|(collection, first)| Claim {
                collection: collection.clone(),
                first: *first,
            })
            .collect()
    }

    fn entries(&self, collection: &str, gid: Gid) -> Vec<Entry> {
        let Some(fields) = self.fields.get(&(collection.to_string(), gid)) else {
            return Vec::new();
        };
        fields
            .iter()
            .flat_map(|(field, entries)| {
                entries.iter().map(|(value, clock)| Entry {
                    field: field.clone(),
                    value: value.clone(),
                    clock: *clock,
                })
            })
            .collect()
    }

    fn aliases(&self, gid: Gid) -> Vec<Alias> {
        self.aliases
            .get(&gid)
            .into_iter()
            .flatten()
            .cloned()
            .collect()
    }

    fn holding(&self, collection: &str, fields: &[(&str, &Value)]) -> Vec<Gid> {
        let mut sets: Vec<&BTreeSet<Gid>> = Vec::new();
        for (field, value) in fields {
            let key = (
                collection.to_string(),
                field.to_string(),
                Total((*value).clone()),
            );
            match self.index.get(&key) {
                Some(set) => sets.push(set),
                None => return Vec::new(),
            }
        }
        sets.sort_by_key(|s| s.len());
        let Some((first, rest)) = sets.split_first() else {
            return self.touched(collection);
        };
        first
            .iter()
            .filter(|g| rest.iter().all(|s| s.contains(g)))
            .copied()
            .collect()
    }

    fn holders(
        &self,
        schema: &Schema,
        collection: &str,
        fields: &[(&str, &[Value])],
    ) -> (usize, Vec<Gid>) {
        let qualifying: Vec<BTreeSet<Gid>> = fields
            .iter()
            .map(|(field, values)| {
                values
                    .iter()
                    .filter_map(|v| {
                        self.index.get(&(
                            collection.to_string(),
                            field.to_string(),
                            Total(v.clone()),
                        ))
                    })
                    .flatten()
                    .copied()
                    .filter(|g| self.kept_live(schema, collection, *g))
                    .collect()
            })
            .collect();
        let Some(i) = (0..qualifying.len()).min_by_key(|&i| (qualifying[i].len(), i)) else {
            return (0, Vec::new());
        };
        (i, qualifying[i].iter().copied().collect())
    }

    fn gids(&self) -> Vec<Gid> {
        self.claims.keys().copied().collect()
    }
}

/// A source as it will be once `batch` is merged into `base`, without merging it.
pub(crate) struct Overlay<'a, S> {
    schema: &'a Schema,
    base: &'a S,
    batch: Store,
    /// The gids the batch touches, by collection, and the entries they keep after the merge,
    /// indexed by (collection, field, value): the base is never asked about them by value.
    touched: BTreeMap<String, BTreeSet<Gid>>,
    after: BTreeMap<(String, String, Total), BTreeSet<Gid>>,
}

impl<'a, S: Source> Overlay<'a, S> {
    pub(crate) fn new(schema: &'a Schema, base: &'a S, batch: &[Change]) -> Overlay<'a, S> {
        let mut store = Store::default();
        for change in batch {
            store.merge(schema, change);
        }
        let mut overlay = Overlay {
            schema,
            base,
            batch: store,
            touched: BTreeMap::new(),
            after: BTreeMap::new(),
        };
        for (gid, claims) in &overlay.batch.claims {
            for collection in claims.keys() {
                overlay
                    .touched
                    .entry(collection.clone())
                    .or_default()
                    .insert(*gid);
            }
        }
        let mut after = BTreeMap::new();
        for (collection, gids) in &overlay.touched {
            for &gid in gids {
                for e in overlay.entries(collection, gid) {
                    after
                        .entry((collection.clone(), e.field, Total(e.value)))
                        .or_insert_with(BTreeSet::new)
                        .insert(gid);
                }
            }
        }
        overlay.after = after;
        overlay
    }
}

impl<S: Source> Source for Overlay<'_, S> {
    fn claims(&self, gid: Gid) -> Vec<Claim> {
        let mut firsts: BTreeMap<String, Hlc> = BTreeMap::new();
        for claim in self
            .base
            .claims(gid)
            .into_iter()
            .chain(self.batch.claims(gid))
        {
            let first = firsts.entry(claim.collection).or_insert(claim.first);
            *first = (*first).min(claim.first);
        }
        firsts
            .into_iter()
            .map(|(collection, first)| Claim { collection, first })
            .collect()
    }

    fn entries(&self, collection: &str, gid: Gid) -> Vec<Entry> {
        let mut fields: Entries = BTreeMap::new();
        for entry in self
            .base
            .entries(collection, gid)
            .into_iter()
            .chain(self.batch.entries(collection, gid))
        {
            let slot = slot(self.schema, collection, &entry.field);
            let kept = fields.entry(entry.field).or_default();
            keep(slot, kept, &entry.value, entry.clock);
        }
        fields
            .into_iter()
            .flat_map(|(field, entries)| {
                entries.into_iter().map(move |(value, clock)| Entry {
                    field: field.clone(),
                    value,
                    clock,
                })
            })
            .collect()
    }

    fn aliases(&self, gid: Gid) -> Vec<Alias> {
        let mut all: BTreeSet<Alias> = self.base.aliases(gid).into_iter().collect();
        all.extend(self.batch.aliases(gid));
        all.into_iter().collect()
    }

    fn holding(&self, collection: &str, fields: &[(&str, &Value)]) -> Vec<Gid> {
        let empty = BTreeSet::new();
        let touched = self.touched.get(collection).unwrap_or(&empty);
        let mut found: BTreeSet<Gid> = self
            .base
            .holding(collection, fields)
            .into_iter()
            .filter(|g| !touched.contains(g))
            .collect();
        let sets: Vec<&BTreeSet<Gid>> = fields
            .iter()
            .map(|(field, value)| {
                let key = (
                    collection.to_string(),
                    field.to_string(),
                    Total((*value).clone()),
                );
                self.after.get(&key).unwrap_or(&empty)
            })
            .collect();
        crate::work::add(sets.iter().map(|s| s.len()).min().unwrap_or(touched.len()));
        match sets.iter().min_by_key(|s| s.len()) {
            None => found.extend(touched),
            Some(fewest) => found.extend(
                fewest
                    .iter()
                    .filter(|g| sets.iter().all(|s| s.contains(g)))
                    .copied(),
            ),
        }
        found.into_iter().collect()
    }

    fn holders(
        &self,
        schema: &Schema,
        collection: &str,
        fields: &[(&str, &[Value])],
    ) -> (usize, Vec<Gid>) {
        // A gid the batch does not touch in `collection` qualifies after the merge as it did
        // before: no other fact can make it kept here, or delete it here.
        let (i, base) = self.base.holders(schema, collection, fields);
        let empty = BTreeSet::new();
        let touched = self.touched.get(collection).unwrap_or(&empty);
        let mut found: BTreeSet<Gid> = base.into_iter().filter(|g| !touched.contains(g)).collect();
        let Some((field, values)) = fields.get(i) else {
            return (i, found.into_iter().collect());
        };
        let mut read = 0;
        for v in *values {
            let key = (collection.to_string(), field.to_string(), Total(v.clone()));
            for &g in self.after.get(&key).unwrap_or(&empty) {
                read += 1;
                let kept = self
                    .claims(g)
                    .into_iter()
                    .filter(|c| schema.collection(&c.collection).is_some())
                    .min_by(|a, b| a.first.cmp(&b.first).then(a.collection.cmp(&b.collection)))
                    .is_some_and(|c| c.collection == collection);
                let deleted = self
                    .entries(collection, g)
                    .iter()
                    .any(|e| e.field == DELETED && matches!(e.value, Value::Int(1)));
                if kept && !deleted {
                    found.insert(g);
                }
            }
        }
        crate::work::add(values.len() + read);
        (i, found.into_iter().collect())
    }

    fn gids(&self) -> Vec<Gid> {
        let mut all: BTreeSet<Gid> = self.base.gids().into_iter().collect();
        all.extend(self.batch.gids());
        all.into_iter().collect()
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::change::{ALIAS, Strategy as Merge};
    use crate::model::Collection;

    fn schema() -> Schema {
        Schema::new(vec![
            Collection::minted("a")
                .plain("p", Merge::Lww)
                .reference("r", "a"),
            Collection::minted("b").plain("p", Merge::Lww),
        ])
    }

    fn value(n: u8) -> Value {
        match n % 5 {
            0 => Value::Int(0),
            1 => Value::Int(1),
            2 => Value::Real(1.0),
            3 => Value::Null,
            _ => Value::Ref(Gid([10 + n / 5 % 4; 16])),
        }
    }

    fn change((c, g, f, v, wall): (u8, u8, u8, u8, u8)) -> Change {
        let field = ["p", "r", "p", DELETED, ALIAS][usize::from(f % 5)];
        let value = match field {
            DELETED => Value::Int(i64::from(v % 3 == 0)),
            ALIAS => Value::Ref(Gid([10 + v % 4; 16])),
            _ => value(v),
        };
        Change {
            collection: ["a", "a", "b"][usize::from(c % 3)].into(),
            gid: Gid([10 + g % 4; 16]),
            field: field.into(),
            value,
            clock: Hlc {
                wall_ms: u64::from(wall % 4),
                counter: 0,
                node: Gid([0; 16]),
            },
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 1_000, ..crate::proptest_config() })]

        /// A source as it will be after a batch names, for the field it chooses, every gid that
        /// qualifies once the batch is merged, and among those it names no other.
        #[test]
        fn an_overlay_names_the_holders_the_merged_store_names(
            base in proptest::collection::vec(any::<(u8, u8, u8, u8, u8)>(), 0..40),
            batch in proptest::collection::vec(any::<(u8, u8, u8, u8, u8)>(), 0..20),
            asked in proptest::collection::vec((0..2usize, any::<u8>(), 1..3u8), 1..3),
            collection in 0..2usize,
        ) {
            let schema = schema();
            let (base, batch): (Vec<Change>, Vec<Change>) = (
                base.into_iter().map(change).collect(),
                batch.into_iter().map(change).collect(),
            );
            let mut before = Store::default();
            for c in &base {
                before.merge(&schema, c);
            }
            let mut after = before.clone();
            for c in &batch {
                after.merge(&schema, c);
            }
            let overlay = Overlay::new(&schema, &before, &batch);
            let collection = ["a", "b"][collection];
            let fields: Vec<(&str, Vec<Value>)> = asked
                .iter()
                .map(|&(f, v, n)| {
                    (["p", "r"][f], (0..n).map(|k| value(v.wrapping_add(k))).collect())
                })
                .collect();
            let fields: Vec<(&str, &[Value])> =
                fields.iter().map(|(f, v)| (*f, v.as_slice())).collect();
            let (i, found) = overlay.holders(&schema, collection, &fields);
            let found: BTreeSet<Gid> = found.into_iter().collect();
            let expected: BTreeSet<Gid> =
                after.holders(&schema, collection, &fields[i..=i]).1.into_iter().collect();
            prop_assert!(expected.is_subset(&found), "{:?} of {:?}", expected, found);
            let qualifying: BTreeSet<Gid> = found
                .iter()
                .copied()
                .filter(|&g| {
                    after.kept_live(&schema, collection, g)
                        && after.entries(collection, g).iter().any(|e| {
                            e.field == fields[i].0 && fields[i].1.iter().any(|v| same(v, &e.value))
                        })
                })
                .collect();
            prop_assert_eq!(qualifying, expected);
        }
    }
}
