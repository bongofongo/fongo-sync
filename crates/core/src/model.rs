//! What replicas must converge to, stated as one plain function: [`view`] takes a schema and a set
//! of changes and returns the data an application sees. It favours being obviously right over
//! being fast, and is meant as the oracle that storage adapters are tested against.
//!
//! The answer depends only on the set of changes: their order and any duplicates do not matter.
//! That holds also where two changes to one field share a clock with different values, as they do
//! when two databases write as one node: of such a pair the greater value under
//! [`Value::total_cmp`] counts.
//!
//! # What a member device can do
//!
//! Every device that holds a library's key is trusted to write any change. The rules converge
//! whatever it writes, but a device that writes against the application's intent can:
//!
//! - delete a gid for good, by writing `$deleted = 1` at the largest clock the text form holds:
//!   no later clock exists to restore it. Its group still shows while another member is live,
//!   and then under this gid if it is the group's smallest;
//! - move a gid to another collection, by writing to it under that collection at a clock older
//!   than any it has, so that its own collection's changes to it are ignored;
//! - grow every replica's store without limit, by writing undeclared fields, which are kept;
//! - merge unrelated entities of one collection, by aliasing them: an alias cannot be undone;
//! - hide a natural entity, by writing [`KEY_ENTRIES`] values to one of its key fields at clocks
//!   older than its creation;
//! - set a `Max` field to a value no later write can lower;
//! - make entities undecidable for an evaluator, which then answers `Undetermined` for them
//!   (`eval::Limits`): by building alias chains, or groups that natural keys join, larger than
//!   its region limit; or by merging the groups a natural key's references fall in until looking
//!   it up takes more keys than its lookup limit, the product of those groups' sizes. Key
//!   candidates cannot exceed the default limit of 1,024: each key field counts at most
//!   [`KEY_ENTRIES`] values, and 4^5 is 1,024, so only a key of six or more fields could;
//! - make an evaluator's work grow faster than the data it touches, within those limits:
//!   - a natural key whose references fall in groups of g1, g2, … gids is looked up g1 · g2 · …
//!     times: n items merged into one group, each with a tag keyed by the item and its own
//!     label, the tags merged too, cost n² lookups (0.2 s at 500 items) and are undetermined
//!     beyond 512 items under the default limits;
//!   - joining two copies of paths through natural keys d collections deep costs about d^1.8 per
//!     path (each entity's group is found from the keys above it), d being fixed by the schema.
//!
//!   Ordering row writes stays O((n + e) log n) for n rows and e requirements among them. Rows
//!   whose targets keep a unique constraint give at most n requirements per unique set; e grows
//!   as n² only when many rows hold a tuple and many targets take that same tuple.
//!
//! None of these is prevented here.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use crate::change::{Change, DELETED, Strategy, wins};
use crate::clock::Hlc;
use crate::value::{Gid, Value};

/// The field whose value, a `Value::Ref` to another entity of the same collection, says that the
/// two are one entity. Every such change ever made counts, not only the latest.
pub const ALIAS: &str = "$alias";

/// How many changes to each key field of a natural entity count: those with the smallest
/// clocks, ties going to the smaller value. An honest creation writes the key first, so later
/// rewrites, however many, neither count nor need keeping.
pub const KEY_ENTRIES: usize = 4;

/// How a collection's entities get their gids.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Identity {
    /// Entities carry arbitrary gids.
    Minted,
    /// An entity's gid is `Gid::derive(collection, key)`, the key being these fields' values in
    /// order. Two entities whose keys are equal, once every reference in them is read as its
    /// group's canonical gid, are one entity. Key fields declared references may not lead, from
    /// natural collection to natural collection, back round to where they started: then whether
    /// two entities are one depends on whether their parents are, down a path as long as the data
    /// makes it, and joining two copies of a deep path costs work in proportion to its depth for
    /// every entity on it.
    Natural(Vec<String>),
}

/// What a field's value means.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FieldKind {
    Plain,
    /// Names an entity of the target collection. Reads as its group's canonical gid while that
    /// group is live, and as NULL otherwise.
    Reference(String),
    /// Names the entity of the target collection this one belongs to: this one is live only
    /// while that one's group is. NULL means it belongs to nothing.
    Owner(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Field {
    pub name: String,
    pub kind: FieldKind,
    pub strategy: Strategy,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Collection {
    pub name: String,
    pub identity: Identity,
    pub fields: Vec<Field>,
    /// Sets of fields. Two live groups whose values agree, non-null, on every field of one set
    /// are one entity, and a replica that sees them must alias them.
    pub identity_keys: Vec<Vec<String>>,
    /// Sets of plain fields whose values are taken as a unit from the latest clock written to
    /// any of them; a field of the set not written at that clock reads as NULL. A replica writes
    /// a set whole as it reads it, and a reference can read as NULL only because its target is not
    /// live there yet, so a set may hold no reference.
    pub together: Vec<Vec<String>>,
}

impl Collection {
    pub fn minted(name: &str) -> Collection {
        Collection {
            name: name.into(),
            identity: Identity::Minted,
            fields: Vec::new(),
            identity_keys: Vec::new(),
            together: Vec::new(),
        }
    }

    /// A natural collection keyed by `key`; each key field must also be declared.
    pub fn natural(name: &str, key: &[&str]) -> Collection {
        Collection {
            identity: Identity::Natural(key.iter().map(|k| k.to_string()).collect()),
            ..Collection::minted(name)
        }
    }

    pub fn field(mut self, name: &str, kind: FieldKind, strategy: Strategy) -> Collection {
        self.fields.push(Field {
            name: name.into(),
            kind,
            strategy,
        });
        self
    }

    pub fn plain(self, name: &str, strategy: Strategy) -> Collection {
        self.field(name, FieldKind::Plain, strategy)
    }

    pub fn reference(self, name: &str, target: &str) -> Collection {
        self.field(name, FieldKind::Reference(target.into()), Strategy::Lww)
    }

    pub fn owner(self, name: &str, target: &str) -> Collection {
        self.field(name, FieldKind::Owner(target.into()), Strategy::Lww)
    }

    pub fn identity_key(mut self, fields: &[&str]) -> Collection {
        self.identity_keys
            .push(fields.iter().map(|f| f.to_string()).collect());
        self
    }

    pub fn together(mut self, fields: &[&str]) -> Collection {
        self.together
            .push(fields.iter().map(|f| f.to_string()).collect());
        self
    }

    /// Whether a write to `field` stays on the entity it was written to: `$deleted`, an alias, an
    /// owner field or a natural key's field. A write to any other field, one this collection does
    /// not declare among them, may go to another member of its group as the members holding it
    /// die with their owners ([`crate::eval::Evaluator::rehomed`]).
    pub fn stays(&self, field: &str) -> bool {
        field == DELETED
            || field == ALIAS
            || self
                .declared(field)
                .is_some_and(|f| matches!(f.kind, FieldKind::Owner(_)))
            || matches!(&self.identity, Identity::Natural(key) if key.iter().any(|k| k == field))
    }

    fn declared(&self, field: &str) -> Option<&Field> {
        self.fields.iter().find(|f| f.name == field)
    }

    fn strategy(&self, field: &str) -> Strategy {
        match self.declared(field) {
            Some(f) if field != DELETED => f.strategy,
            _ => Strategy::Lww,
        }
    }

    fn in_together(&self, field: &str) -> bool {
        self.together
            .iter()
            .any(|set| set.iter().any(|f| f == field))
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Schema {
    pub collections: Vec<Collection>,
}

impl Schema {
    pub fn new(collections: Vec<Collection>) -> Schema {
        Schema { collections }
    }

    pub fn collection(&self, name: &str) -> Option<&Collection> {
        self.collections.iter().find(|c| c.name == name)
    }

    /// Whether [`view`] can be asked about this schema. It refuses: duplicate names; field names
    /// starting with `$`; references to undeclared collections; undeclared fields in a key, an
    /// identity key or a `together` set; natural key fields declared references that lead round
    /// to the collection they start from; identity keys on natural collections; a `together`
    /// field that does not merge `Lww`, is a reference of either kind, or is in two sets; a collection
    /// owning its own rows; and owner references that form a cycle across collections.
    pub fn check(&self) -> Result<(), String> {
        let mut names = BTreeSet::new();
        for c in &self.collections {
            if !names.insert(c.name.as_str()) {
                return Err(format!("collection {} is declared twice", c.name));
            }
            let mut fields = BTreeSet::new();
            for f in &c.fields {
                if f.name.starts_with('$') {
                    return Err(format!("{}.{} uses a reserved name", c.name, f.name));
                }
                if !fields.insert(f.name.as_str()) {
                    return Err(format!("{}.{} is declared twice", c.name, f.name));
                }
                if let FieldKind::Reference(t) | FieldKind::Owner(t) = &f.kind
                    && self.collection(t).is_none()
                {
                    return Err(format!("{}.{} refers to unknown {t}", c.name, f.name));
                }
                if f.kind == FieldKind::Owner(c.name.clone()) {
                    return Err(format!(
                        "{}.{} owns rows of its own collection",
                        c.name, f.name
                    ));
                }
            }
            let undeclared = |set: &[String]| set.iter().find(|f| c.declared(f).is_none()).cloned();
            if let Identity::Natural(key) = &c.identity {
                if key.is_empty() {
                    return Err(format!("{} has an empty key", c.name));
                }
                if let Some(f) = undeclared(key) {
                    return Err(format!("{} keys on undeclared {f}", c.name));
                }
                if !c.identity_keys.is_empty() {
                    return Err(format!("{} is natural and has identity keys", c.name));
                }
            }
            for key in &c.identity_keys {
                if key.is_empty() {
                    return Err(format!("{} has an empty identity key", c.name));
                }
                if let Some(f) = undeclared(key) {
                    return Err(format!("{} has an identity key on undeclared {f}", c.name));
                }
            }
            let mut seen = BTreeSet::new();
            for set in &c.together {
                if set.is_empty() {
                    return Err(format!("{} has an empty together set", c.name));
                }
                if let Some(f) = undeclared(set) {
                    return Err(format!("{} groups undeclared {f}", c.name));
                }
                for f in set {
                    if !seen.insert(f.as_str()) {
                        return Err(format!("{}.{f} is in two together sets", c.name));
                    }
                    if c.strategy(f) != Strategy::Lww {
                        return Err(format!("{}.{f} is in a together set but not Lww", c.name));
                    }
                    if !matches!(c.declared(f).map(|d| &d.kind), Some(FieldKind::Plain)) {
                        return Err(format!("{}.{f} is a reference in a together set", c.name));
                    }
                }
            }
        }
        let owners = |c: &'_ Collection| -> Vec<String> {
            c.fields
                .iter()
                .filter_map(|f| match &f.kind {
                    FieldKind::Owner(t) => Some(t.clone()),
                    _ => None,
                })
                .collect()
        };
        let keyed_on = |c: &'_ Collection| -> Vec<String> {
            let Identity::Natural(key) = &c.identity else {
                return Vec::new();
            };
            key.iter()
                .filter_map(|f| match c.declared(f).map(|d| &d.kind) {
                    Some(FieldKind::Reference(t) | FieldKind::Owner(t)) => Some(t.clone()),
                    _ => None,
                })
                .collect()
        };
        if let Some(c) = self.cycle(owners) {
            return Err(format!("ownership cycles through {c}"));
        }
        if let Some(c) = self.cycle(keyed_on) {
            return Err(format!("natural keys refer round through {c}"));
        }
        Ok(())
    }

    /// A collection from which `edges` lead back to itself, if any.
    fn cycle(&self, edges: impl Fn(&Collection) -> Vec<String>) -> Option<&str> {
        for start in &self.collections {
            let mut at = vec![start.name.clone()];
            let mut visited = BTreeSet::new();
            while let Some(name) = at.pop() {
                let Some(c) = self.collection(&name) else {
                    continue;
                };
                for t in edges(c) {
                    if t == start.name {
                        return Some(&start.name);
                    }
                    if visited.insert(t.clone()) {
                        at.push(t);
                    }
                }
            }
        }
        None
    }
}

/// One entity as the application sees it: every declared field, NULL where nothing is known.
pub type Row = BTreeMap<String, Value>;

/// What an application sees: for each collection, its live entities by canonical gid. A
/// collection with no live entity is absent. Values compare by `Value::total_cmp`, so a NaN
/// equals itself.
#[derive(Debug, Clone, Default)]
pub struct View {
    pub collections: BTreeMap<String, BTreeMap<Gid, Row>>,
}

impl View {
    pub fn insert(&mut self, collection: &str, gid: Gid, row: Row) {
        self.collections
            .entry(collection.to_string())
            .or_default()
            .insert(gid, row);
    }

    pub fn row(&self, collection: &str, gid: Gid) -> Option<&Row> {
        self.collections.get(collection)?.get(&gid)
    }

    pub fn rows(&self, collection: &str) -> impl Iterator<Item = (&Gid, &Row)> {
        self.collections.get(collection).into_iter().flatten()
    }
}

impl PartialEq for View {
    fn eq(&self, other: &View) -> bool {
        let same_row = |a: &Row, b: &Row| {
            a.len() == b.len()
                && a.iter()
                    .zip(b)
                    .all(|((fa, va), (fb, vb))| fa == fb && va.total_cmp(vb) == Ordering::Equal)
        };
        let same_rows = |a: &BTreeMap<Gid, Row>, b: &BTreeMap<Gid, Row>| {
            a.len() == b.len()
                && a.iter()
                    .zip(b)
                    .all(|((ga, ra), (gb, rb))| ga == gb && same_row(ra, rb))
        };
        self.collections.len() == other.collections.len()
            && self
                .collections
                .iter()
                .zip(&other.collections)
                .all(|((ca, a), (cb, b))| ca == cb && same_rows(a, b))
    }
}

/// The data replicas that have seen exactly `changes` must present. `schema` must pass
/// [`Schema::check`].
///
/// 1. A change is ignored if its collection is unknown, its clock does not survive
///    `Hlc::encode`, it is an [`ALIAS`] whose value is not a reference to another gid, it is a
///    `$deleted` whose value is neither `Int(0)` nor `Int(1)`, or its gid belongs to another
///    collection. A gid belongs to the collection of its change with the
///    smallest clock, ties going to the smaller collection name. Changes to undeclared fields
///    are kept: they claim the gid, but are not shown. In a natural collection, of the changes to
///    each key field of an entity only the [`KEY_ENTRIES`] with the smallest clocks count (ties
///    to the smaller value; a change counted once however often it arrives), and a change to a
///    key field is ignored unless it counts and its value is part of a key that derives the
///    entity's gid: one value per key field, each written to that field by a change that counts,
///    such that `Gid::derive` of them is the gid. Short of a hash collision only one key derives a
///    gid, so a rewrite of a key field is always ignored.
/// 2. Each (gid, field) holds the winner among its changes by the field's strategy (see
///    [`crate::Strategy`]; of two `Lww` changes at one clock, the greater value); `$deleted` and
///    undeclared fields merge `Lww`, so of a deletion and a restoring at one clock, the deletion.
/// 3. An alias whose target belongs to the same collection joins the two gids. Groups are the
///    connected components, closed under natural keys becoming equal, and a group's canonical
///    gid is its smallest member. A natural entity whose key has not yet been seen to derive its
///    gid joins no group and is not live.
/// 4. A member is live if its `$deleted` is not `Int(1)` and every owner field it holds is NULL
///    or names a gid of the owner collection whose group is live. A group is live if a member is.
///    This is well-founded because the schema forbids ownership cycles, including a collection
///    owning its own rows: two replicas moving A under B and B under A at once would form a
///    cycle, and no answer to whether such rows are live is obviously right, so self-ownership is
///    not supported yet.
/// 5. A live group shows, for each field, the strategy winner among its live members; for a
///    `together` set, the set of the live member holding the latest clock across the set, the
///    smallest such member on a tie. A field of the set shows only if that member holds it at
///    that clock, so the set comes whole from one write, unless two writes to it share the clock:
///    then each field shows its greater value, which can mix the two writes.
///    References read as described on [`FieldKind`].
pub fn view(schema: &Schema, changes: &[Change]) -> View {
    Merged::new(schema, changes).present()
}

/// What [`view`] is computed from, for comparison with a store's own bookkeeping: every gid that
/// survived step 1 of [`view`], with the collection it belongs to, the entry each of its fields
/// holds after step 2, and the canonical gid of its group after step 3.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Merge {
    pub entities: BTreeMap<Gid, Entity>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Entity {
    pub collection: String,
    /// Every field written, `$deleted` and undeclared fields included; never [`ALIAS`].
    pub registers: BTreeMap<String, (Value, Hlc)>,
    pub canonical: Gid,
    /// For a natural collection, whether a key deriving the gid has been seen; else true.
    pub keyed: bool,
    /// Whether this member is live, by step 4.
    pub live: bool,
}

/// The registers and groups behind [`view`] of the same arguments.
pub fn merge(schema: &Schema, changes: &[Change]) -> Merge {
    let merged = Merged::new(schema, changes);
    let entities = merged
        .home
        .iter()
        .map(|(&gid, coll)| {
            let registers = merged
                .registers
                .get(&gid)
                .map(|fields| {
                    fields
                        .iter()
                        .map(|(f, entry)| (f.to_string(), entry.clone()))
                        .collect()
                })
                .unwrap_or_default();
            let entity = Entity {
                collection: coll.name.clone(),
                registers,
                canonical: merged.find(gid),
                keyed: !merged.unverified.contains(&gid),
                live: merged.live.contains(&gid),
            };
            (gid, entity)
        })
        .collect();
    Merge { entities }
}

/// Pairs of rows in `view` that an identity key says are one entity, as (collection, smaller
/// gid, larger gid). Replicas alias such pairs, so after they converge this is empty.
pub fn unmerged_identities(schema: &Schema, view: &View) -> Vec<(String, Gid, Gid)> {
    let mut found = Vec::new();
    for c in &schema.collections {
        let rows: Vec<(&Gid, &Row)> = view.rows(&c.name).collect();
        for (i, (a, ra)) in rows.iter().enumerate() {
            for (b, rb) in &rows[i + 1..] {
                let agree = |key: &Vec<String>| {
                    key.iter().all(|f| match (ra.get(f), rb.get(f)) {
                        (Some(x), Some(y)) => {
                            *x != Value::Null && x.total_cmp(y) == Ordering::Equal
                        }
                        _ => false,
                    })
                };
                if c.identity_keys.iter().any(agree) {
                    found.push((c.name.clone(), **a, **b));
                }
            }
        }
    }
    found
}

fn encodable(clock: &Hlc) -> bool {
    Hlc::decode(&clock.encode()) == Some(*clock)
}

/// The key, one value from each of `options` in order, whose derived gid is `gid`.
fn deriving(
    collection: &str,
    gid: Gid,
    options: &[Vec<&Value>],
    chosen: &mut Vec<Value>,
) -> Option<Vec<Value>> {
    let Some((first, rest)) = options.split_first() else {
        return (Gid::derive(collection, chosen) == gid).then(|| chosen.clone());
    };
    for value in first {
        chosen.push((*value).clone());
        if let Some(key) = deriving(collection, gid, rest, chosen) {
            return Some(key);
        }
        chosen.pop();
    }
    None
}

struct Merged<'a> {
    schema: &'a Schema,
    home: BTreeMap<Gid, &'a Collection>,
    unverified: BTreeSet<Gid>,
    registers: BTreeMap<Gid, BTreeMap<&'a str, (Value, Hlc)>>,
    root: BTreeMap<Gid, Gid>,
    live: BTreeSet<Gid>,
}

impl<'a> Merged<'a> {
    fn new(schema: &'a Schema, changes: &'a [Change]) -> Merged<'a> {
        let candidates: Vec<(&Change, &Collection)> = changes
            .iter()
            .filter(|c| encodable(&c.clock))
            .filter(|c| c.field != ALIAS || matches!(c.value, Value::Ref(t) if t != c.gid))
            .filter(|c| c.field != DELETED || matches!(c.value, Value::Int(0 | 1)))
            .filter_map(|c| Some((c, schema.collection(&c.collection)?)))
            .collect();

        let mut first: BTreeMap<Gid, (Hlc, &Collection)> = BTreeMap::new();
        for &(c, coll) in &candidates {
            let claim = (c.clock, coll);
            first
                .entry(c.gid)
                .and_modify(|held| {
                    if (claim.0, &claim.1.name) < (held.0, &held.1.name) {
                        *held = claim;
                    }
                })
                .or_insert(claim);
        }
        let home: BTreeMap<Gid, &Collection> =
            first.into_iter().map(|(gid, (_, c))| (gid, c)).collect();
        let claimed: Vec<(&Change, &Collection)> = candidates
            .into_iter()
            .filter(|(c, coll)| home[&c.gid].name == coll.name)
            .collect();

        let mut earliest: BTreeMap<(Gid, &str), Vec<(Hlc, &Value)>> = BTreeMap::new();
        for (c, coll) in &claimed {
            let Identity::Natural(key) = &coll.identity else {
                continue;
            };
            if !key.contains(&c.field) {
                continue;
            }
            let list = earliest.entry((c.gid, c.field.as_str())).or_default();
            if !list
                .iter()
                .any(|(k, v)| *k == c.clock && v.total_cmp(&c.value) == Ordering::Equal)
            {
                list.push((c.clock, &c.value));
            }
        }
        for list in earliest.values_mut() {
            list.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.total_cmp(b.1)));
            list.truncate(KEY_ENTRIES);
        }
        let counts = |c: &Change| {
            earliest
                .get(&(c.gid, c.field.as_str()))
                .is_some_and(|list| {
                    list.iter()
                        .any(|(k, v)| *k == c.clock && v.total_cmp(&c.value) == Ordering::Equal)
                })
        };

        let mut keys: BTreeMap<Gid, Vec<Value>> = BTreeMap::new();
        let mut unverified = BTreeSet::new();
        for (&gid, coll) in &home {
            let Identity::Natural(key) = &coll.identity else {
                continue;
            };
            let options: Vec<Vec<&Value>> = key
                .iter()
                .map(|f| {
                    let mut seen: Vec<&Value> = Vec::new();
                    for (_, value) in earliest.get(&(gid, f.as_str())).into_iter().flatten() {
                        if !seen.iter().any(|v| v.total_cmp(value) == Ordering::Equal) {
                            seen.push(value);
                        }
                    }
                    seen.sort_by(|a, b| a.total_cmp(b));
                    seen
                })
                .collect();
            match deriving(&coll.name, gid, &options, &mut Vec::new()) {
                Some(values) => {
                    keys.insert(gid, values);
                }
                None => {
                    unverified.insert(gid);
                }
            }
        }
        let accepted: Vec<(&Change, &Collection)> = claimed
            .into_iter()
            .filter(|(c, coll)| {
                let Identity::Natural(key) = &coll.identity else {
                    return true;
                };
                match key.iter().position(|f| *f == c.field) {
                    None => true,
                    Some(i) => {
                        counts(c)
                            && keys
                                .get(&c.gid)
                                .is_some_and(|k| k[i].total_cmp(&c.value) == Ordering::Equal)
                    }
                }
            })
            .collect();

        let mut registers: BTreeMap<Gid, BTreeMap<&str, (Value, Hlc)>> = BTreeMap::new();
        let mut edges = BTreeSet::new();
        for &(c, coll) in &accepted {
            if c.field == ALIAS {
                if let Value::Ref(target) = c.value
                    && home.get(&target).is_some_and(|t| t.name == coll.name)
                    && !unverified.contains(&c.gid)
                    && !unverified.contains(&target)
                {
                    edges.insert((c.gid, target));
                }
                continue;
            }
            let fields = registers.entry(c.gid).or_default();
            let stored = fields.get(c.field.as_str()).map(|(v, k)| (v, k));
            if wins(coll.strategy(&c.field), stored, &c.value, &c.clock) {
                fields.insert(c.field.as_str(), (c.value.clone(), c.clock));
            }
        }

        let mut merged = Merged {
            schema,
            home,
            unverified,
            registers,
            root: BTreeMap::new(),
            live: BTreeSet::new(),
        };
        merged.group(&edges);
        merged.enliven();
        merged
    }

    fn find(&self, gid: Gid) -> Gid {
        let mut at = gid;
        while let Some(&up) = self.root.get(&at) {
            if up == at {
                break;
            }
            at = up;
        }
        at
    }

    fn union(&mut self, a: Gid, b: Gid) -> bool {
        let (ra, rb) = (self.find(a), self.find(b));
        if ra == rb {
            return false;
        }
        let (small, large) = if ra < rb { (ra, rb) } else { (rb, ra) };
        self.root.insert(large, small);
        true
    }

    fn group(&mut self, edges: &BTreeSet<(Gid, Gid)>) {
        self.root = self.home.keys().map(|&gid| (gid, gid)).collect();
        for &(a, b) in edges {
            self.union(a, b);
        }
        loop {
            let mut merged_any = false;
            let schema = self.schema;
            for c in &schema.collections {
                let Identity::Natural(key) = &c.identity else {
                    continue;
                };
                let mut keyed: Vec<(Vec<Value>, Gid)> = Vec::new();
                for (&gid, coll) in &self.home {
                    if coll.name != c.name || self.unverified.contains(&gid) {
                        continue;
                    }
                    let Some(values) = key
                        .iter()
                        .map(|f| self.register(gid, f).map(|(v, _)| self.canonical(v)))
                        .collect::<Option<Vec<Value>>>()
                    else {
                        continue;
                    };
                    keyed.push((values, gid));
                }
                for (i, (ka, a)) in keyed.iter().enumerate() {
                    for (kb, b) in &keyed[i + 1..] {
                        let equal = ka
                            .iter()
                            .zip(kb)
                            .all(|(x, y)| x.total_cmp(y) == Ordering::Equal);
                        if equal && self.union(*a, *b) {
                            merged_any = true;
                        }
                    }
                }
            }
            if !merged_any {
                break;
            }
        }
    }

    fn canonical(&self, value: &Value) -> Value {
        match value {
            Value::Ref(g) => Value::Ref(self.find(*g)),
            other => other.clone(),
        }
    }

    fn register(&self, gid: Gid, field: &str) -> Option<&(Value, Hlc)> {
        self.registers.get(&gid)?.get(field)
    }

    fn live_roots(&self) -> BTreeSet<Gid> {
        self.live.iter().map(|&m| self.find(m)).collect()
    }

    fn names_live(&self, value: &Value, target: &str, live_roots: &BTreeSet<Gid>) -> Option<Gid> {
        match value {
            Value::Ref(g) if self.home.get(g).is_some_and(|c| c.name == target) => {
                let root = self.find(*g);
                live_roots.contains(&root).then_some(root)
            }
            _ => None,
        }
    }

    fn enliven(&mut self) {
        loop {
            let live_roots = self.live_roots();
            let newly: Vec<Gid> = self
                .home
                .iter()
                .filter(|(gid, _)| !self.live.contains(gid) && !self.unverified.contains(gid))
                .filter(|(gid, _)| {
                    !matches!(self.register(**gid, DELETED), Some((Value::Int(1), _)))
                })
                .filter(|(gid, coll)| {
                    coll.fields
                        .iter()
                        .all(|f| match (&f.kind, self.register(**gid, &f.name)) {
                            (FieldKind::Owner(_), None | Some((Value::Null, _))) => true,
                            (FieldKind::Owner(t), Some((v, _))) => {
                                self.names_live(v, t, &live_roots).is_some()
                            }
                            _ => true,
                        })
                })
                .map(|(gid, _)| *gid)
                .collect();
            if newly.is_empty() {
                break;
            }
            self.live.extend(newly);
        }
    }

    fn present(&self) -> View {
        let live_roots = self.live_roots();
        let mut members: BTreeMap<Gid, Vec<Gid>> = BTreeMap::new();
        for &m in &self.live {
            members.entry(self.find(m)).or_default().push(m);
        }
        let mut view = View::default();
        for (root, live_members) in members {
            let coll = self.home[&root];
            let read = |f: &Field, v: &Value| match &f.kind {
                FieldKind::Plain => v.clone(),
                FieldKind::Reference(t) | FieldKind::Owner(t) => self
                    .names_live(v, t, &live_roots)
                    .map_or(Value::Null, Value::Ref),
            };
            let mut row = Row::new();
            for f in coll.fields.iter().filter(|f| !coll.in_together(&f.name)) {
                let mut best: Option<&(Value, Hlc)> = None;
                for &m in &live_members {
                    if let Some(entry) = self.register(m, &f.name)
                        && wins(f.strategy, best.map(|(v, k)| (v, k)), &entry.0, &entry.1)
                    {
                        best = Some(entry);
                    }
                }
                let value = best.map_or(Value::Null, |(v, _)| read(f, v));
                row.insert(f.name.clone(), value);
            }
            for set in &coll.together {
                let mut best: Option<(Hlc, Gid)> = None;
                for &m in &live_members {
                    let latest = set
                        .iter()
                        .filter_map(|f| self.register(m, f).map(|(_, k)| *k))
                        .max();
                    if let Some(at) = latest
                        && best.is_none_or(|(held, _)| at > held)
                    {
                        best = Some((at, m));
                    }
                }
                for name in set {
                    let f = coll.declared(name).expect("checked schema");
                    let value = match best {
                        Some((at, m)) => match self.register(m, name) {
                            Some((v, k)) if *k == at => read(f, v),
                            _ => Value::Null,
                        },
                        None => Value::Null,
                    };
                    row.insert(name.clone(), value);
                }
            }
            view.insert(&coll.name, root, row);
        }
        view
    }
}
