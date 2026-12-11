//! A schema and registry as one structured value. Fields, collections and features are named by
//! position, so a failing case shrinks by dropping any of them; positions out of range stand for
//! names nothing declares. [`arb_raw`] draws specs with every kind of mistake a registry or schema
//! can hold, [`arb_spec`] repairs them into specs the kernel takes, and [`arb_refused`] breaks a
//! valid spec in exactly one way. [`refusal`] says what the kernel refuses, independently of it.

use std::collections::BTreeSet;

use proptest::prelude::*;
use proptest::sample::select;

pub const KEYWORDS: &[&str] = &["order", "group", "key", "value", "index"];
const BAD_NAMES: &[&str] = &["bad name", "9lives", "$deleted", "a-b", ""];

/// Foreign keys off with references loses references (an ignored test in `steps.rs`); drawn only
/// once the kernel refuses such a connection or handles it.
pub const FOREIGN_KEYS_OFF_WITH_REFERENCES: bool = false;

/// Where every column of a unique index refuses NULL, rows swapping values cannot be written one
/// at a time and wait for the application
/// (`rows_swapping_values_of_a_unique_column_refusing_null_arrive`).
pub const UNIQUE_COLUMNS_REFUSING_NULL: bool = false;

/// A reference that does not own its row and refuses NULL cannot follow its target away: the
/// model shows NULL once the target is gone, so the row waits for ever
/// (`a_reference_refusing_null_to_a_row_deleted_elsewhere_arrives`).
pub const NOT_NULL_REFERENCES_THAT_DO_NOT_OWN: bool = false;

/// Natural keys go through JSON text: a blob cannot (`blob_natural_keys_arrive_on_another_replica`),
/// and a key holding a real is refused under a SQLite that writes reals otherwise than the kernel
/// keys rows by, as the bundled one does (`real_keys.rs`).
pub const NATURAL_KEYS_REAL_OR_BLOB: bool = false;

/// A local id stored as text or a real is not the integer the kernel and the harness look up.
pub fn reference_affinity_allowed(a: Affinity, strict: bool) -> bool {
    if strict {
        a == Affinity::Integer
    } else {
        matches!(a, Affinity::Integer | Affinity::Numeric | Affinity::Untyped)
    }
}

/// An identity column keeps numbers as its declared type stores them: one of no affinity is
/// refused at install.
pub fn identity_affinity_allowed(a: Affinity, strict: bool) -> bool {
    match a {
        Affinity::Untyped | Affinity::Blob => strict,
        Affinity::Any => !strict,
        _ => true,
    }
}

/// A limit of the harness, not of the kernel: `support::bookkeeping` takes an identity value
/// sent below zero for a kernel stand-in, so identity fields are drawn only zero or above, and
/// negative identity values go untested.
pub const NEGATIVE_IDENTITY_VALUES: bool = false;

/// A limit of the harness, not of the kernel. `support::writes::Writes` owes no NULL cell of a
/// new row, so it cannot account for the NULL
/// members of a set written together that a new row, merged away into an existing row of its
/// identity, sends. Where a collection has sets, its identities are enforced by an index, so the
/// application cannot make such a row. Untested: one replica's collect merging rows of a
/// collection that has both an identity no index enforces and a set written together.
pub const UNINDEXED_IDENTITY_WITH_SETS: bool = false;

/// A row whose reference names its own group, as one does once an identity merges it with the
/// row it refers to, never arrives on another replica: a collection that refers to itself has no
/// identity (`a_row_whose_reference_comes_to_name_its_own_group_arrives_on_another_replica`).
pub const SELF_REFERENCES_WITH_IDENTITIES: bool = false;

/// A limit of the harness, not of the kernel. `support::writes::Writes` takes a reference to a
/// row remade at its id as naming only the
/// entities earlier rows at that id held, so when a collect merges the remade row away by an
/// identity no index enforces, the correct send, naming the entity minted for it, is refused: a
/// collection something refers to has its identities enforced by an index. Untested: one
/// replica's collect merging rows that other rows name.
pub const UNINDEXED_IDENTITY_ON_REFERENCED: bool = false;

/// SQLite compares an integer and a real as numbers, the model by `Value::total_cmp`: `0` and
/// `-0.0` under one unique index clash in the table and are two entities in the model, and the
/// second waits for ever. Install refuses an identity over a column that can hold both; a
/// column under any other unique index never draws both an integer and a real equal to it.
pub const NUMERICALLY_EQUAL_UNIQUE_VALUES: bool = false;

/// Unique constraints outside an identity and partial unique indexes clash across replicas, and
/// only an application that settles clashes (the resolver, a later stage) lets them converge.
/// Cases of one replica draw them; cases of several do not.
pub fn unique_outside_identity_allowed(replicas: usize) -> bool {
    replicas == 1
}

/// A `Max` column under a unique constraint, or deciding whether a row is in a partial unique
/// index: NULL is the least value, so moving a clashing row aside by writing NULL is undone by
/// the merge, which can also bring a row back into the index, and the row then waits for ever
/// (`a_row_moving_aside_under_a_unique_greatest_value_column_stays_aside`).
pub const UNIQUE_ON_MAX: bool = false;

/// A unique index over several fields, or a partial unique index, beside an identity: a merge of
/// the identity's rows takes each field from the member that wrote it last, so the index can
/// receive a combination no row held, which only an application's resolver settles, and the row
/// then waits for ever (`a_merge_beside_a_unique_index_over_several_fields_waits`).
pub const COMPOSITE_UNIQUE_BESIDE_IDENTITY: bool = false;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Affinity {
    Integer,
    Real,
    Text,
    Blob,
    Numeric,
    Untyped,
    Varchar,
    Boolean,
    Any,
}

const AFFINITIES: [Affinity; 9] = [
    Affinity::Integer,
    Affinity::Real,
    Affinity::Text,
    Affinity::Blob,
    Affinity::Numeric,
    Affinity::Untyped,
    Affinity::Varchar,
    Affinity::Boolean,
    Affinity::Any,
];

impl Affinity {
    pub fn sql(self) -> &'static str {
        match self {
            Affinity::Integer => "INTEGER",
            Affinity::Real => "REAL",
            Affinity::Text => "TEXT",
            Affinity::Blob => "BLOB",
            Affinity::Numeric => "NUMERIC",
            Affinity::Untyped => "",
            Affinity::Varchar => "VARCHAR(8)",
            Affinity::Boolean => "BOOLEAN",
            Affinity::Any => "ANY",
        }
    }

    /// What a STRICT table may declare, or a table that is not STRICT, in place of this.
    fn fit(self, strict: bool) -> Affinity {
        match (strict, self) {
            (true, Affinity::Numeric | Affinity::Boolean) => Affinity::Integer,
            (true, Affinity::Varchar) => Affinity::Text,
            (true, Affinity::Untyped) => Affinity::Any,
            (false, Affinity::Any) => Affinity::Untyped,
            (_, a) => a,
        }
    }

    fn numeric(self) -> bool {
        matches!(
            self,
            Affinity::Integer | Affinity::Real | Affinity::Numeric | Affinity::Boolean
        )
    }
}

/// A value an application writes, as SQL and as the kernel reads it back.
#[derive(Debug, Clone, PartialEq)]
pub enum Val {
    Int(i64),
    Real(f64),
    Text(&'static str),
    /// 4,096 times `x`.
    Long,
    Blob(&'static [u8]),
    /// `zeroblob(65536)`.
    Zeros,
}

impl Val {
    pub fn sql(&self) -> String {
        match self {
            Val::Int(i) => i.to_string(),
            Val::Real(r) if r.is_infinite() && *r > 0.0 => "9e999".into(),
            Val::Real(r) if r.is_infinite() => "-9e999".into(),
            Val::Real(r) => format!("{r:?}"),
            Val::Text(t) => format!("'{}'", t.replace('\'', "''")),
            Val::Long => format!("'{}'", "x".repeat(4096)),
            Val::Blob(b) => format!(
                "x'{}'",
                b.iter().map(|x| format!("{x:02x}")).collect::<String>()
            ),
            Val::Zeros => "zeroblob(65536)".into(),
        }
    }

    fn is_real(&self) -> bool {
        matches!(self, Val::Real(_))
    }

    fn is_blob(&self) -> bool {
        matches!(self, Val::Blob(_) | Val::Zeros)
    }
}

const INTS: [Val; 7] = [
    Val::Int(0),
    Val::Int(1),
    Val::Int(-1),
    Val::Int(1 << 53),
    Val::Int((1 << 53) + 1),
    Val::Int(i64::MAX),
    Val::Int(i64::MIN),
];
const REALS: [Val; 7] = [
    Val::Real(0.5),
    Val::Real(1.0),
    Val::Real(-0.0),
    Val::Real(9_007_199_254_740_992.0),
    Val::Real(1e308),
    Val::Real(f64::INFINITY),
    Val::Real(f64::NEG_INFINITY),
];
const TEXTS: [Val; 6] = [
    Val::Text(""),
    Val::Text("a"),
    Val::Text("b"),
    Val::Text("é"),
    Val::Text("\"\\"),
    Val::Long,
];
const BLOBS: [Val; 4] = [
    Val::Blob(b""),
    Val::Blob(b"\0"),
    Val::Blob(b"\xff"),
    Val::Zeros,
];

/// The values a column of this affinity is drawn from.
pub fn pool(a: Affinity) -> Vec<Val> {
    match a {
        Affinity::Integer | Affinity::Numeric | Affinity::Boolean => INTS.to_vec(),
        Affinity::Real => REALS.to_vec(),
        Affinity::Text | Affinity::Varchar => TEXTS.to_vec(),
        Affinity::Blob => BLOBS.to_vec(),
        Affinity::Untyped | Affinity::Any => INTS
            .iter()
            .chain(&REALS)
            .chain(&TEXTS)
            .chain(&BLOBS)
            .cloned()
            .collect(),
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Spec {
    pub collections: Vec<CollSpec>,
    pub foreign_keys: bool,
    /// The focused shape: the old write check is off for it, so that an identity no index
    /// enforces may be on a collection other rows refer to (see `UNINDEXED_IDENTITY_ON_REFERENCED`).
    pub focused: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum KeySpec {
    Minted {
        column: String,
    },
    /// Fields by position.
    Natural(Vec<usize>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct CollSpec {
    pub name: String,
    pub table: String,
    pub key: KeySpec,
    pub without_rowid: bool,
    pub strict: bool,
    pub fields: Vec<FieldSpec>,
    pub identities: Vec<IdSpec>,
    pub together: Vec<Vec<usize>>,
    pub checks: Vec<CheckSpec>,
    pub uniques: Vec<Vec<usize>>,
    pub partial: Vec<PartialSpec>,
    pub local_defaults: Vec<LocalSpec>,
    pub dependents: Vec<DepSpec>,
    /// Whether the DDL creates the table.
    pub in_table: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FieldSpec {
    pub name: String,
    pub affinity: Affinity,
    /// The collection it refers to, by position, and whether it owns its row.
    pub reference: Option<(usize, bool)>,
    pub max: bool,
    pub not_null: bool,
    pub reports_conflicts: bool,
    pub domain: Vec<Val>,
    /// Whether the DDL declares the column.
    pub in_table: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct IdSpec {
    pub fields: Vec<usize>,
    pub unique_index: bool,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum CheckKind {
    NotNegative,
    Short,
    InDomain,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CheckSpec {
    pub field: usize,
    pub kind: CheckKind,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Condition {
    Equals(Val),
    NotNull,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PartialSpec {
    pub field: usize,
    pub when: usize,
    pub condition: Condition,
}

#[derive(Debug, Clone, PartialEq)]
pub enum LocalKind {
    Value(i64),
    /// One more than the column's largest value.
    Next,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LocalSpec {
    pub column: String,
    pub default: LocalKind,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DepSpec {
    pub table: String,
    pub column: String,
    pub cascade: bool,
}

/// The name a position out of range renders as: declared nowhere.
pub fn undeclared(i: usize) -> String {
    format!("nothing{i}")
}

impl CollSpec {
    pub fn minted(&self) -> bool {
        matches!(self.key, KeySpec::Minted { .. })
    }

    pub fn field_name(&self, i: usize) -> String {
        self.fields
            .get(i)
            .map_or_else(|| undeclared(i), |f| f.name.clone())
    }

    pub fn key_columns(&self) -> Vec<String> {
        match &self.key {
            KeySpec::Minted { column } => vec![column.clone()],
            KeySpec::Natural(fields) => fields.iter().map(|&i| self.field_name(i)).collect(),
        }
    }

    pub fn key_fields(&self) -> Vec<usize> {
        match &self.key {
            KeySpec::Minted { .. } => Vec::new(),
            KeySpec::Natural(fields) => fields.clone(),
        }
    }

    pub fn in_key(&self, i: usize) -> bool {
        self.key_fields().contains(&i)
    }

    /// Whether the row goes when what field `i` refers to goes.
    pub fn owns_through(&self, i: usize) -> bool {
        match self.fields[i].reference {
            Some((_, owned)) => owned || self.in_key(i),
            None => false,
        }
    }
}

impl Spec {
    pub fn has_references(&self) -> bool {
        self.collections
            .iter()
            .any(|c| c.fields.iter().any(|f| f.reference.is_some()) || !c.dependents.is_empty())
    }
}

// ---------------------------------------------------------------------------------------------
// Drawing.

fn arb_name(prefix: &'static str, n: usize, bad: u32) -> BoxedStrategy<String> {
    let good = prop_oneof![
        7 => (0..n).prop_map(move |i| format!("{prefix}{i}")),
        1 => select(KEYWORDS).prop_map(str::to_string),
    ];
    if bad == 0 {
        good.boxed()
    } else {
        prop_oneof![56 => good, bad => select(BAD_NAMES).prop_map(str::to_string)].boxed()
    }
}

fn arb_field(bad: u32) -> impl Strategy<Value = FieldSpec> {
    (
        arb_name("f", 10, bad),
        0..AFFINITIES.len(),
        prop_oneof![3 => Just(None), 1 => (0..5usize, any::<bool>()).prop_map(Some)],
        prop::bool::weighted(0.3),
        prop::bool::weighted(0.25),
        prop::bool::weighted(0.15),
        prop::collection::vec(0..24usize, 2..=4),
    )
        .prop_map(
            |(name, affinity, reference, max, not_null, reports_conflicts, picks)| FieldSpec {
                name,
                affinity: AFFINITIES[affinity],
                reference,
                max,
                not_null,
                reports_conflicts,
                // Positions in the pool, kept as integers until repair knows the affinity.
                domain: picks.into_iter().map(|p| Val::Int(p as i64)).collect(),
                in_table: true,
            },
        )
}

fn arb_collection(bad: u32) -> impl Strategy<Value = CollSpec> {
    let head = (
        arb_name("c", 4, bad),
        prop::bool::weighted(0.25),
        prop::bool::weighted(0.35),
        prop::collection::vec(0..6usize, 0..=3),
        any::<bool>(),
        prop::bool::weighted(1.0 / 6.0),
        prop::collection::vec(arb_field(bad), 1..=5),
    );
    let features = (
        prop::collection::vec(
            (
                prop::collection::vec(0..6usize, 0..=2),
                prop::bool::weighted(1.0 / 3.0),
            ),
            0..=2,
        ),
        prop::collection::vec(prop::collection::vec(0..6usize, 0..=3), 0..=2),
        prop::collection::vec((0..6usize, 0..3u8), 0..=2),
        prop::collection::vec(prop::collection::vec(0..6usize, 1..=2), 0..=1),
        prop::collection::vec((0..6usize, 0..6usize, 0..5usize), 0..=1),
        prop::collection::vec((any::<bool>(), -2..3i64), 0..=1),
        prop::collection::vec(any::<bool>(), 0..=1),
    );
    (head, features).prop_map(
        |(
            (name, prefixed, natural, key, without_rowid, strict, fields),
            (identities, together, checks, uniques, partial, locals, dependents),
        )| {
            let table = if prefixed {
                format!("t_{name}")
            } else {
                name.clone()
            };
            CollSpec {
                key: if natural {
                    KeySpec::Natural(key)
                } else {
                    KeySpec::Minted {
                        column: "id".into(),
                    }
                },
                without_rowid: natural && without_rowid,
                strict,
                fields,
                identities: identities
                    .into_iter()
                    .map(|(fields, unique_index)| IdSpec {
                        fields,
                        unique_index,
                    })
                    .collect(),
                together,
                checks: checks
                    .into_iter()
                    .map(|(field, k)| CheckSpec {
                        field,
                        kind: [
                            CheckKind::NotNegative,
                            CheckKind::Short,
                            CheckKind::InDomain,
                        ][k as usize],
                    })
                    .collect(),
                uniques,
                partial: partial
                    .into_iter()
                    .map(|(field, when, c)| PartialSpec {
                        field,
                        when,
                        condition: if c == 0 {
                            Condition::NotNull
                        } else {
                            Condition::Equals(Val::Int(c as i64))
                        },
                    })
                    .collect(),
                local_defaults: locals
                    .into_iter()
                    .map(|(next, v)| LocalSpec {
                        column: "l0".into(),
                        default: if next {
                            LocalKind::Next
                        } else {
                            LocalKind::Value(v)
                        },
                    })
                    .collect(),
                dependents: dependents
                    .into_iter()
                    .map(|cascade| DepSpec {
                        table: format!("d_{table}"),
                        column: "r".into(),
                        cascade,
                    })
                    .collect(),
                table,
                name,
                in_table: true,
            }
        },
    )
}

/// A spec as drawn, before repair: it may hold any mistake [`refusal`] knows. Domains hold pool
/// positions, not values, until repaired.
pub fn arb_raw() -> impl Strategy<Value = Spec> {
    (
        prop::collection::vec(arb_collection(2), 1..=4),
        prop::bool::weighted(0.85),
    )
        .prop_map(|(collections, foreign_keys)| Spec {
            collections,
            foreign_keys,
            focused: false,
        })
}

/// What the generator may draw.
#[derive(Debug, Clone, Copy)]
pub struct Profile {
    pub replicas: usize,
}

/// A spec the kernel takes, and that stays clear of every excluded configuration.
pub fn arb_spec(profile: Profile) -> impl Strategy<Value = Spec> {
    (
        prop::collection::vec(arb_collection(0), 1..=4),
        prop::bool::weighted(0.85),
        prop::bool::weighted(1.0 / 3.0),
    )
        .prop_map(move |(collections, foreign_keys, focused)| {
            let collections = if focused { focus(profile) } else { collections };
            repair(
                Spec {
                    collections,
                    foreign_keys,
                    focused,
                },
                profile,
            )
        })
}

/// A shape drawn in a third of cases, for the paths a spread of schemas reaches seldom: rows of
/// one collection found to be one by an identity no index enforces, each with its own greatest
/// value and greatest-value reference; rows of another whose set written together refuses NULL,
/// naming rows of the first while they merge; and natural rows on two keys. Domains are given
/// as pool positions, as drawn.
fn focus(profile: Profile) -> Vec<CollSpec> {
    let field = |name: &str, affinity, picks: &[i64], max, reference| FieldSpec {
        name: name.into(),
        affinity,
        reference,
        max,
        not_null: false,
        reports_conflicts: false,
        domain: picks.iter().map(|p| Val::Int(*p)).collect(),
        in_table: true,
    };
    let mut held = minted_collection("c0");
    held.fields = vec![
        field("f0", Affinity::Integer, &[0, 1], false, None),
        field("f1", Affinity::Integer, &[0, 1, 3], true, None),
        field("f2", Affinity::Text, &[1, 2], false, None),
    ];
    // A greatest-value reference, with several replicas only: a replica holding one collects
    // whole, and one replica's stepped collects need the shape too. A first pick of 0 keeps it
    // one (see `repair`).
    if profile.replicas > 1 {
        held.fields
            .push(field("f3", Affinity::Integer, &[0], true, Some((1, false))));
    }
    held.identities = vec![IdSpec {
        fields: vec![0],
        unique_index: false,
    }];
    // A set written together whose fields refuse NULL, so that a write of part of it shows.
    let set = |name: &str| FieldSpec {
        not_null: true,
        ..field(name, Affinity::Text, &[1, 2], false, None)
    };
    let mut naming = minted_collection("c1");
    naming.fields = vec![
        set("f1"),
        set("f2"),
        field("f0", Affinity::Integer, &[0], false, Some((0, false))),
    ];
    naming.together = vec![vec![0, 1]];
    // A natural collection of two keys, whose rows are deleted and made again at one key.
    let mut keyed = natural_collection("c2");
    keyed.fields = vec![
        FieldSpec {
            not_null: true,
            ..field("f0", Affinity::Text, &[1, 2], false, None)
        },
        field("f1", Affinity::Integer, &[0, 1], false, None),
    ];
    vec![held, naming, keyed]
}

fn dedup(list: Vec<usize>) -> Vec<usize> {
    let mut seen = BTreeSet::new();
    list.into_iter().filter(|i| seen.insert(*i)).collect()
}

/// A name for position `i` that `taken` lacks; drawn names never use `spare`.
fn fresh(taken: &BTreeSet<String>, prefix: &str, spare: &str, i: usize) -> String {
    let name = format!("{prefix}{i}");
    if taken.contains(&name) {
        format!("{spare}{i}")
    } else {
        name
    }
}

/// Makes a drawn spec valid by dropping or changing what is wrong, never by rejecting it.
pub fn repair(mut spec: Spec, profile: Profile) -> Spec {
    let n = spec.collections.len();
    let mut names = BTreeSet::new();
    for (i, c) in spec.collections.iter_mut().enumerate() {
        if names.contains(&c.name) || !is_identifier(&c.name) {
            c.name = fresh(&names, "c", "n", i);
        }
        names.insert(c.name.clone());
        c.table = if c.table.starts_with("t_") {
            format!("t_{}", c.name)
        } else {
            c.name.clone()
        };
        for d in &mut c.dependents {
            d.table = format!("d_{}", c.table);
        }
        let mut fields = BTreeSet::new();
        for (j, f) in c.fields.iter_mut().enumerate() {
            if fields.contains(&f.name) || !is_identifier(&f.name) {
                f.name = fresh(&fields, "f", "g", j);
            }
            fields.insert(f.name.clone());
        }
    }
    let minted: Vec<bool> = spec.collections.iter().map(CollSpec::minted).collect();
    for (i, c) in spec.collections.iter_mut().enumerate() {
        let len = c.fields.len();
        if let KeySpec::Natural(key) = &mut c.key {
            let mut k = dedup(key.iter().map(|x| x % len).collect());
            if k.is_empty() {
                k.push(0);
            }
            *key = k;
        }
        if !c.minted() {
            c.identities.clear();
            c.dependents.clear();
        } else {
            c.without_rowid = false;
        }
        let key = c.key_fields();
        let identifying: BTreeSet<usize> = c
            .identities
            .iter()
            .flat_map(|id| id.fields.iter().map(|x| x % len))
            .collect();
        for (j, f) in c.fields.iter_mut().enumerate() {
            f.affinity = f.affinity.fit(c.strict);
            if identifying.contains(&j) {
                f.max = false;
                if !identity_affinity_allowed(f.affinity, c.strict) {
                    f.affinity = if f.reference.is_some() {
                        Affinity::Integer
                    } else {
                        Affinity::Text
                    };
                }
            }
            let in_key = key.contains(&j);
            // An owning edge points to an earlier collection, so ownership never goes round.
            if let Some((t, owned)) = f.reference {
                let t = t % n;
                let owning = owned || in_key;
                let target = if owning {
                    (0..i)
                        .rev()
                        .find(|&x| minted[x] && x <= t)
                        .or_else(|| (0..i).find(|&x| minted[x]))
                } else {
                    Some(t)
                        .filter(|&x| minted[x])
                        .or_else(|| (0..n).find(|&x| minted[x]))
                };
                f.reference = target.map(|t| (t, owned));
            }
            if f.reference.is_some() && !reference_affinity_allowed(f.affinity, c.strict) {
                f.affinity = Affinity::Integer;
            }
            if in_key {
                f.not_null = true;
                if f.reference.is_none() && !NATURAL_KEYS_REAL_OR_BLOB {
                    f.affinity = match f.affinity {
                        Affinity::Integer | Affinity::Numeric | Affinity::Boolean => f.affinity,
                        Affinity::Text | Affinity::Varchar => f.affinity,
                        _ => Affinity::Text,
                    };
                }
            }
            if let Some((_, owned)) = f.reference
                && f.not_null
                && !owned
                && !in_key
                && !NOT_NULL_REFERENCES_THAT_DO_NOT_OWN
            {
                f.not_null = false;
            }
            // A greatest-value reference has no builder: one reference in ten, as an application
            // reaching for a `Field` literal is rarer than a greatest-value plain field.
            if f.reference.is_some()
                && f.max
                && !matches!(f.domain.first(), Some(Val::Int(p)) if p % 3 == 0)
            {
                f.max = false;
            }
            let pool = pool(f.affinity);
            let picks: Vec<usize> = f
                .domain
                .iter()
                .map(|v| match v {
                    Val::Int(p) => *p as usize,
                    _ => 0,
                })
                .collect();
            let mut domain: Vec<Val> = Vec::new();
            for p in picks {
                let v = pool[p % pool.len()].clone();
                let keyable = !in_key || NATURAL_KEYS_REAL_OR_BLOB || !(v.is_real() || v.is_blob());
                if keyable && !domain.contains(&v) {
                    domain.push(v);
                }
            }
            if domain.is_empty() {
                domain.push(pool[0].clone());
            }
            f.domain = domain;
            if f.reference.is_some() {
                f.domain.clear();
            }
        }
        let fields = &c.fields;
        let lww_plain =
            |j: usize| fields[j].reference.is_none() && !fields[j].max && !key.contains(&j);
        let mut grouped = BTreeSet::new();
        c.together = c
            .together
            .iter()
            .map(|set| {
                dedup(set.iter().map(|x| x % len).collect())
                    .into_iter()
                    .filter(|&j| lww_plain(j) && grouped.insert(j))
                    .collect::<Vec<_>>()
            })
            .filter(|set| !set.is_empty())
            .collect();
        for id in &mut c.identities {
            id.fields = dedup(id.fields.iter().map(|x| x % len).collect());
        }
        c.identities.retain(|id| !id.fields.is_empty());
        let mut uniques = Vec::new();
        if unique_outside_identity_allowed(profile.replicas) {
            for u in &c.uniques {
                let u: Vec<usize> = dedup(u.iter().map(|x| x % len).collect())
                    .into_iter()
                    .filter(|&j| {
                        fields[j].reference.is_none()
                            && !key.contains(&j)
                            && !c.identities.iter().any(|id| id.fields.contains(&j))
                            && (UNIQUE_ON_MAX || !fields[j].max)
                    })
                    .collect();
                if !u.is_empty() {
                    uniques.push(u);
                }
            }
        }
        c.uniques = uniques;
        let mut partial = Vec::new();
        if unique_outside_identity_allowed(profile.replicas) {
            for p in &c.partial {
                let (field, when) = (p.field % len, p.when % len);
                let ok = fields[field].reference.is_none()
                    && fields[when].reference.is_none()
                    && !key.contains(&field)
                    && !c.identities.iter().any(|id| id.fields.contains(&field))
                    && (UNIQUE_ON_MAX || !fields[field].max && !fields[when].max);
                if !ok {
                    continue;
                }
                let condition = match &p.condition {
                    Condition::NotNull => Condition::NotNull,
                    Condition::Equals(Val::Int(k)) => {
                        let d = &fields[when].domain;
                        Condition::Equals(d[*k as usize % d.len()].clone())
                    }
                    Condition::Equals(v) => Condition::Equals(v.clone()),
                };
                partial.push(PartialSpec {
                    field,
                    when,
                    condition,
                });
            }
        }
        c.partial = partial;
        if !COMPOSITE_UNIQUE_BESIDE_IDENTITY && !c.identities.is_empty() {
            c.uniques.retain(|u| u.len() == 1);
            c.partial.clear();
        }
        c.checks = c
            .checks
            .iter()
            .map(|ch| CheckSpec {
                field: ch.field % len,
                kind: ch.kind,
            })
            .filter(|ch| fields[ch.field].reference.is_none() && !key.contains(&ch.field))
            .map(|ch| {
                let a = fields[ch.field].affinity;
                let kind = match ch.kind {
                    CheckKind::NotNegative if !a.numeric() => CheckKind::InDomain,
                    CheckKind::Short if a.numeric() => CheckKind::InDomain,
                    k => k,
                };
                CheckSpec { kind, ..ch }
            })
            .collect();
        for id in &mut c.identities {
            if !UNINDEXED_IDENTITY_WITH_SETS && !c.together.is_empty() {
                id.unique_index = true;
            }
            for &j in &id.fields {
                let f = &mut c.fields[j];
                if !NEGATIVE_IDENTITY_VALUES && f.reference.is_none() {
                    f.domain.retain(|v| match v {
                        Val::Int(i) => *i >= 0,
                        Val::Real(r) => *r >= 0.0,
                        _ => true,
                    });
                    if f.domain.is_empty() {
                        f.domain.push(Val::Int(0));
                    }
                }
            }
        }
        if !NUMERICALLY_EQUAL_UNIQUE_VALUES {
            let unique: BTreeSet<usize> = c
                .identities
                .iter()
                .flat_map(|id| id.fields.iter().copied())
                .chain(c.uniques.iter().flatten().copied())
                .chain(c.partial.iter().map(|p| p.field))
                .collect();
            for j in unique {
                let d = &mut c.fields[j].domain;
                let ints: Vec<i64> = d
                    .iter()
                    .filter_map(|v| match v {
                        Val::Int(i) => Some(*i),
                        _ => None,
                    })
                    .collect();
                d.retain(|v| !matches!(v, Val::Real(r) if ints.iter().any(|i| *i as f64 == *r)));
            }
        }
        // Every unique index keeps a column that accepts NULL, so a row can give its value up.
        if !UNIQUE_COLUMNS_REFUSING_NULL {
            let mut sets: Vec<Vec<usize>> = c
                .identities
                .iter()
                .filter(|id| id.unique_index)
                .map(|id| id.fields.clone())
                .collect();
            sets.extend(c.uniques.iter().cloned());
            sets.extend(c.partial.iter().map(|p| vec![p.field]));
            for set in sets {
                if set.iter().all(|&j| c.fields[j].not_null) {
                    let j = set
                        .iter()
                        .copied()
                        .find(|&j| c.fields[j].reference.is_none())
                        .unwrap_or(set[0]);
                    c.fields[j].not_null = false;
                }
            }
        }
        let minted_here = c.minted();
        if !minted_here {
            c.dependents.clear();
        }
        for (j, f) in c.fields.iter_mut().enumerate() {
            if let Some((t, owned)) = f.reference
                && t == i
                && owned
            {
                f.reference = Some((t, false));
                if f.not_null && !NOT_NULL_REFERENCES_THAT_DO_NOT_OWN && !key.contains(&j) {
                    f.not_null = false;
                }
            }
        }
        let refers_to_itself = c
            .fields
            .iter()
            .any(|f| f.reference.is_some_and(|(t, _)| t == i));
        if refers_to_itself && !SELF_REFERENCES_WITH_IDENTITIES {
            c.identities.clear();
        }
    }
    if !UNINDEXED_IDENTITY_ON_REFERENCED && !spec.focused {
        let referenced: BTreeSet<usize> = spec
            .collections
            .iter()
            .flat_map(|c| c.fields.iter().filter_map(|f| f.reference.map(|(t, _)| t)))
            .collect();
        for &t in &referenced {
            let c = &mut spec.collections[t];
            for id in &mut c.identities {
                id.unique_index = true;
                if !UNIQUE_COLUMNS_REFUSING_NULL && id.fields.iter().all(|&j| c.fields[j].not_null)
                {
                    let j = id
                        .fields
                        .iter()
                        .copied()
                        .find(|&j| c.fields[j].reference.is_none())
                        .unwrap_or(id.fields[0]);
                    c.fields[j].not_null = false;
                }
            }
        }
    }
    // Rows found to be one entity by an identity are where a greatest-value field is read
    // across members: such a collection keeps one where it can.
    for c in &mut spec.collections {
        if c.identities.is_empty() || c.fields.iter().any(|f| f.max) {
            continue;
        }
        let busy: BTreeSet<usize> = c
            .identities
            .iter()
            .flat_map(|id| id.fields.iter().copied())
            .chain(c.together.iter().flatten().copied())
            .chain(c.uniques.iter().flatten().copied())
            .chain(c.partial.iter().map(|p| p.field))
            .chain(c.partial.iter().map(|p| p.when))
            .chain(c.key_fields())
            .collect();
        match (0..c.fields.len()).find(|j| !busy.contains(j) && c.fields[*j].reference.is_none()) {
            Some(j) => c.fields[j].max = true,
            None => c.fields.push(FieldSpec {
                name: "gm".into(),
                affinity: if c.strict {
                    Affinity::Integer
                } else {
                    Affinity::Numeric
                },
                reference: None,
                max: true,
                not_null: false,
                reports_conflicts: false,
                domain: vec![Val::Int(0), Val::Int(1), Val::Int(1 << 53)],
                in_table: true,
            }),
        }
    }
    if spec.has_references() && !FOREIGN_KEYS_OFF_WITH_REFERENCES {
        spec.foreign_keys = true;
    }
    spec
}

// ---------------------------------------------------------------------------------------------
// One mistake at a time.

/// The mistakes [`arb_refused`] makes, each one row of what `Registry::new`, `Schema::check` and
/// `install` refuse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mistake {
    BadName,
    CollectionTwice,
    FieldTwice,
    Deleted,
    LocalOnSynced,
    LocalOnKey,
    MintedKeyAsField,
    EmptyNaturalKey,
    UndeclaredKey,
    EmptySet,
    UndeclaredInSet,
    MaxInSet,
    KeyInSet,
    OwnerInSet,
    ReferenceInSet,
    FieldInTwoSets,
    IdentityOnNatural,
    EmptyIdentity,
    UndeclaredIdentity,
    ReferenceToNatural,
    ReferenceToNothing,
    OwnsItsKind,
    OwnershipCycle,
    MissingTable,
    MissingColumn,
    NullableKey,
}

pub const MISTAKES: [Mistake; 26] = [
    Mistake::BadName,
    Mistake::CollectionTwice,
    Mistake::FieldTwice,
    Mistake::Deleted,
    Mistake::LocalOnSynced,
    Mistake::LocalOnKey,
    Mistake::MintedKeyAsField,
    Mistake::EmptyNaturalKey,
    Mistake::UndeclaredKey,
    Mistake::EmptySet,
    Mistake::UndeclaredInSet,
    Mistake::MaxInSet,
    Mistake::KeyInSet,
    Mistake::OwnerInSet,
    Mistake::ReferenceInSet,
    Mistake::FieldInTwoSets,
    Mistake::IdentityOnNatural,
    Mistake::EmptyIdentity,
    Mistake::UndeclaredIdentity,
    Mistake::ReferenceToNatural,
    Mistake::ReferenceToNothing,
    Mistake::OwnsItsKind,
    Mistake::OwnershipCycle,
    Mistake::MissingTable,
    Mistake::MissingColumn,
    Mistake::NullableKey,
];

impl Mistake {
    /// Whether `install` refuses it, rather than `Registry::new`.
    pub fn at_install(self) -> bool {
        matches!(
            self,
            Mistake::MissingTable | Mistake::MissingColumn | Mistake::NullableKey
        )
    }
}

fn plain_field(name: &str, max: bool) -> FieldSpec {
    FieldSpec {
        name: name.into(),
        affinity: Affinity::Text,
        reference: None,
        max,
        not_null: false,
        reports_conflicts: false,
        domain: vec![Val::Text("a"), Val::Text("b")],
        in_table: true,
    }
}

fn ref_field(name: &str, target: usize, owned: bool) -> FieldSpec {
    FieldSpec {
        name: name.into(),
        affinity: Affinity::Integer,
        reference: Some((target, owned)),
        max: false,
        not_null: false,
        reports_conflicts: false,
        domain: Vec::new(),
        in_table: true,
    }
}

fn natural_collection(name: &str) -> CollSpec {
    CollSpec {
        name: name.into(),
        table: name.into(),
        key: KeySpec::Natural(vec![0]),
        without_rowid: false,
        strict: false,
        fields: vec![FieldSpec {
            not_null: true,
            ..plain_field("k", false)
        }],
        identities: Vec::new(),
        together: Vec::new(),
        checks: Vec::new(),
        uniques: Vec::new(),
        partial: Vec::new(),
        local_defaults: Vec::new(),
        dependents: Vec::new(),
        in_table: true,
    }
}

fn minted_collection(name: &str) -> CollSpec {
    CollSpec {
        key: KeySpec::Minted {
            column: "id".into(),
        },
        fields: vec![plain_field("p", false)],
        ..natural_collection(name)
    }
}

/// Puts a collection of the kind wanted at the end, unless one exists; returns its position.
fn ensure(spec: &mut Spec, minted: bool) -> usize {
    if let Some(i) = spec.collections.iter().position(|c| c.minted() == minted) {
        return i;
    }
    let name = format!("m{}", spec.collections.len());
    spec.collections.push(if minted {
        minted_collection(&name)
    } else {
        natural_collection(&name)
    });
    spec.collections.len() - 1
}

/// Makes `mistake` in a valid spec, at a place `at` picks.
pub fn make(mut spec: Spec, mistake: Mistake, at: usize) -> Spec {
    let n = spec.collections.len();
    let ci = at % n;
    let pick = |c: &CollSpec| (at / 7) % c.fields.len();
    match mistake {
        Mistake::BadName => {
            let bad = BAD_NAMES[at % 2].to_string();
            let c = &mut spec.collections[ci];
            match (at / 3) % 4 {
                0 => c.name = bad,
                1 => c.table = bad,
                2 => {
                    let j = pick(c);
                    c.fields[j].name = bad;
                }
                _ => {
                    c.local_defaults = vec![LocalSpec {
                        column: bad,
                        default: LocalKind::Value(0),
                    }]
                }
            }
        }
        Mistake::CollectionTwice => {
            let mut twin = minted_collection(&spec.collections[ci].name);
            twin.table = format!("twin_{}", spec.collections[ci].table);
            spec.collections.push(twin);
        }
        Mistake::FieldTwice => {
            let c = &mut spec.collections[ci];
            let j = pick(c);
            let mut twin = plain_field(&c.fields[j].name, false);
            twin.in_table = false;
            c.fields.push(twin);
        }
        Mistake::Deleted => {
            let c = &mut spec.collections[ci];
            c.fields.push(plain_field("$deleted", false));
        }
        Mistake::LocalOnSynced => {
            let c = &mut spec.collections[ci];
            let j = pick(c);
            let column = c.fields[j].name.clone();
            c.local_defaults = vec![LocalSpec {
                column,
                default: LocalKind::Value(0),
            }];
        }
        Mistake::LocalOnKey => {
            let c = &mut spec.collections[ci];
            let column = c.key_columns()[0].clone();
            c.local_defaults = vec![LocalSpec {
                column,
                default: LocalKind::Value(0),
            }];
        }
        Mistake::MintedKeyAsField => {
            let i = ensure(&mut spec, true);
            let c = &mut spec.collections[i];
            c.fields.push(FieldSpec {
                in_table: false,
                ..plain_field("id", false)
            });
        }
        Mistake::EmptyNaturalKey | Mistake::UndeclaredKey => {
            let i = ensure(&mut spec, false);
            let c = &mut spec.collections[i];
            let len = c.fields.len();
            c.key = KeySpec::Natural(if mistake == Mistake::EmptyNaturalKey {
                Vec::new()
            } else {
                let mut k = c.key_fields();
                k.push(len + 1);
                k
            });
        }
        Mistake::EmptySet => spec.collections[ci].together.push(Vec::new()),
        Mistake::UndeclaredInSet => {
            let c = &mut spec.collections[ci];
            let len = c.fields.len();
            c.together.push(vec![len + 2]);
        }
        Mistake::MaxInSet => {
            let c = &mut spec.collections[ci];
            c.fields.push(FieldSpec {
                in_table: false,
                ..plain_field("mx", true)
            });
            let j = c.fields.len() - 1;
            c.together.push(vec![j]);
        }
        Mistake::KeyInSet => {
            let i = ensure(&mut spec, false);
            let c = &mut spec.collections[i];
            let k = c.key_fields()[0];
            c.together.push(vec![k]);
        }
        Mistake::OwnerInSet | Mistake::ReferenceInSet => {
            let t = ensure(&mut spec, true);
            let i = if mistake == Mistake::OwnerInSet {
                // A collection that may own rows of `t`: any other.
                (0..spec.collections.len())
                    .find(|&x| x != t)
                    .unwrap_or_else(|| {
                        spec.collections.push(minted_collection("owning"));
                        spec.collections.len() - 1
                    })
            } else {
                ci
            };
            let owned = mistake == Mistake::OwnerInSet;
            let c = &mut spec.collections[i];
            c.fields.push(FieldSpec {
                in_table: false,
                ..ref_field("rr", t, owned)
            });
            let j = c.fields.len() - 1;
            c.together.push(vec![j]);
        }
        Mistake::FieldInTwoSets => {
            let c = &mut spec.collections[ci];
            c.fields.push(FieldSpec {
                in_table: false,
                ..plain_field("tw", false)
            });
            let j = c.fields.len() - 1;
            c.together.push(vec![j]);
            c.together.push(vec![j]);
        }
        Mistake::IdentityOnNatural => {
            let i = ensure(&mut spec, false);
            spec.collections[i].identities.push(IdSpec {
                fields: vec![0],
                unique_index: false,
            });
        }
        Mistake::EmptyIdentity | Mistake::UndeclaredIdentity => {
            let i = ensure(&mut spec, true);
            let c = &mut spec.collections[i];
            let len = c.fields.len();
            c.identities.push(IdSpec {
                fields: if mistake == Mistake::EmptyIdentity {
                    Vec::new()
                } else {
                    vec![len + 3]
                },
                unique_index: false,
            });
        }
        Mistake::ReferenceToNatural | Mistake::ReferenceToNothing => {
            let t = if mistake == Mistake::ReferenceToNatural {
                ensure(&mut spec, false)
            } else {
                spec.collections.len() + 2
            };
            let c = &mut spec.collections[ci];
            c.fields.push(FieldSpec {
                in_table: false,
                ..ref_field("rn", t, false)
            });
        }
        Mistake::OwnsItsKind => {
            let i = ensure(&mut spec, true);
            spec.collections[i].fields.push(FieldSpec {
                in_table: false,
                ..ref_field("own", i, true)
            });
        }
        Mistake::OwnershipCycle => {
            let a = ensure(&mut spec, true);
            let b = (0..spec.collections.len())
                .find(|&x| x != a && spec.collections[x].minted())
                .unwrap_or_else(|| {
                    spec.collections.push(minted_collection("cyc"));
                    spec.collections.len() - 1
                });
            spec.collections[a].fields.push(FieldSpec {
                in_table: false,
                ..ref_field("oa", b, true)
            });
            spec.collections[b].fields.push(FieldSpec {
                in_table: false,
                ..ref_field("ob", a, true)
            });
        }
        Mistake::MissingTable => spec.collections[ci].in_table = false,
        Mistake::MissingColumn => {
            let c = &mut spec.collections[ci];
            let j = pick(c);
            if c.in_key(j) {
                c.fields.push(FieldSpec {
                    in_table: false,
                    ..plain_field("gone", false)
                });
            } else {
                c.fields[j].in_table = false;
            }
        }
        Mistake::NullableKey => {
            let i = ensure(&mut spec, false);
            let c = &mut spec.collections[i];
            c.without_rowid = false;
            let k = c.key_fields()[0];
            let f = &mut c.fields[k];
            f.not_null = false;
            if c.strict {
                c.strict = false;
                for g in &mut c.fields {
                    g.affinity = g.affinity.fit(false);
                }
            }
            // A lone INTEGER key would be the rowid, which never holds NULL.
            if c.fields[k].affinity == Affinity::Integer {
                c.fields[k].affinity = Affinity::Numeric;
            }
        }
    }
    spec
}

/// A valid spec with one mistake.
pub fn arb_refused() -> impl Strategy<Value = (Spec, Mistake)> {
    (
        arb_spec(Profile { replicas: 1 }),
        select(MISTAKES.to_vec()),
        any::<usize>(),
    )
        .prop_map(|(spec, mistake, at)| (make(spec, mistake, at), mistake))
}

// ---------------------------------------------------------------------------------------------
// What is refused, restated.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    Registry,
    Install,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    pub stage: Stage,
    pub why: String,
}

pub fn is_identifier(text: &str) -> bool {
    let mut chars = text.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// What `Registry::new`, `Schema::check` and `install` refuse of this spec, if anything. Of
/// `Schema::check`'s refusals, `$`-names, natural keys referring round through natural
/// collections and identities on natural collections cannot get past `Registry::new`, which
/// refuses each first (or, for the second, refuses every reference to a natural collection).
pub fn refusal(spec: &Spec) -> Option<Refusal> {
    let registry = |why: String| {
        Some(Refusal {
            stage: Stage::Registry,
            why,
        })
    };
    let cs = &spec.collections;
    let mut names = BTreeSet::new();
    for c in cs {
        let mut all = vec![c.name.clone(), c.table.clone()];
        all.extend(c.key_columns());
        all.extend(c.fields.iter().map(|f| f.name.clone()));
        for d in &c.dependents {
            all.push(d.table.clone());
            all.push(d.column.clone());
        }
        all.extend(c.local_defaults.iter().map(|l| l.column.clone()));
        if let Some(bad) = all.iter().find(|n| !is_identifier(n)) {
            return registry(format!("{bad:?} is not an identifier"));
        }
        if !names.insert(c.name.to_ascii_lowercase()) {
            return registry(format!("{} twice", c.name));
        }
        let fields: Vec<&str> = c.fields.iter().map(|f| f.name.as_str()).collect();
        let declared: BTreeSet<&str> = fields.iter().copied().collect();
        if declared.len() != fields.len() {
            return registry(format!("a field of {} twice", c.name));
        }
        let keys = c.key_columns();
        if c.local_defaults
            .iter()
            .any(|l| declared.contains(l.column.as_str()) || keys.contains(&l.column))
        {
            return registry(format!("a local default of {} is synced", c.name));
        }
        match &c.key {
            KeySpec::Minted { column } if declared.contains(column.as_str()) => {
                return registry(format!("{}'s key is a field", c.name));
            }
            KeySpec::Minted { .. } => {}
            KeySpec::Natural(key) if key.is_empty() => {
                return registry(format!("{} has an empty key", c.name));
            }
            KeySpec::Natural(key) if key.iter().any(|&k| k >= c.fields.len()) => {
                return registry(format!("{}'s key names nothing", c.name));
            }
            KeySpec::Natural(_) => {}
        }
        let mut grouped = BTreeSet::new();
        for set in &c.together {
            if set.is_empty() {
                return registry(format!("{} has an empty set", c.name));
            }
            for &j in set {
                let Some(f) = c.fields.get(j) else {
                    return registry(format!("a set of {} names nothing", c.name));
                };
                if f.max || c.in_key(j) || c.owns_through(j) {
                    return registry(format!("{}.{} cannot be in a set", c.name, f.name));
                }
                if !grouped.insert(j) {
                    return registry(format!("{}.{} is in two sets", c.name, f.name));
                }
            }
        }
        for id in &c.identities {
            if !c.minted() {
                return registry(format!("{} is natural with an identity", c.name));
            }
            if id.fields.is_empty() {
                return registry(format!("{} has an empty identity", c.name));
            }
            if id.fields.iter().any(|&j| j >= c.fields.len()) {
                return registry(format!("an identity of {} names nothing", c.name));
            }
            if id.fields.iter().any(|&j| c.fields[j].max) {
                return registry(format!("an identity of {} merges by greatest", c.name));
            }
        }
    }
    let target = |t: usize| cs.get(t);
    for c in cs {
        for f in &c.fields {
            if let Some((t, owned)) = f.reference {
                match target(t) {
                    Some(tc) if tc.minted() => {
                        if owned && tc.name == c.name {
                            return registry(format!("{}.{} owns its kind", c.name, f.name));
                        }
                    }
                    _ => return registry(format!("{}.{} refers to no minted", c.name, f.name)),
                }
            }
        }
    }
    let owners: Vec<BTreeSet<usize>> = cs
        .iter()
        .map(|c| {
            (0..c.fields.len())
                .filter(|&j| c.owns_through(j))
                .filter_map(|j| c.fields[j].reference.map(|(t, _)| t))
                .collect()
        })
        .collect();
    let mut placed = vec![false; cs.len()];
    for _ in 0..cs.len() {
        match (0..cs.len()).find(|&i| !placed[i] && owners[i].iter().all(|&o| placed[o])) {
            Some(i) => placed[i] = true,
            None => return registry("ownership goes round".into()),
        }
    }
    for c in cs {
        for set in &c.together {
            if set.iter().any(|&j| c.fields[j].reference.is_some()) {
                return registry(format!("{} has a reference in a set", c.name));
            }
        }
    }
    let install = |why: String| {
        Some(Refusal {
            stage: Stage::Install,
            why,
        })
    };
    for c in cs {
        if !c.in_table {
            return install(format!("no table {}", c.table));
        }
        if c.fields.iter().any(|f| !f.in_table) {
            return install(format!("a column of {} is missing", c.table));
        }
        if let Some(f) = c
            .identities
            .iter()
            .flat_map(|id| id.fields.iter().map(|&j| &c.fields[j]))
            .find(|f| !identity_affinity_allowed(f.affinity, c.strict))
        {
            return install(format!("identity {}.{} has no affinity", c.table, f.name));
        }
        if let KeySpec::Natural(key) = &c.key {
            let rowid = key.len() == 1
                && !c.without_rowid
                && c.fields[key[0]].affinity == Affinity::Integer;
            for &k in key {
                // WITHOUT ROWID and STRICT tables hold their primary key NOT NULL.
                if !c.fields[k].not_null && !c.without_rowid && !c.strict && !rowid {
                    return install(format!("key {}.{} accepts NULL", c.table, c.fields[k].name));
                }
            }
        }
    }
    None
}
