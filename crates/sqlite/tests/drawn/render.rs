//! A spec as SQL DDL, as a kernel registry, and as the model schema the registry should give.

use fongo_sync_sqlite::core::Strategy;
use fongo_sync_sqlite::core::model;
use fongo_sync_sqlite::{Collection, Field, Kind, LocalDefault, Registry};

use super::spec::{CheckKind, CollSpec, Condition, KeySpec, LocalKind, Spec};

pub fn q(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn target_table(spec: &Spec, t: usize) -> String {
    spec.collections
        .get(t)
        .map_or_else(|| "nowhere".into(), |c| c.table.clone())
}

fn target_name(spec: &Spec, t: usize) -> String {
    spec.collections
        .get(t)
        .map_or_else(|| format!("nowhere{t}"), |c| c.name.clone())
}

/// The statements that make the application's tables, the first setting foreign keys.
pub fn ddl(spec: &Spec) -> Vec<String> {
    let mut out = vec![format!(
        "PRAGMA foreign_keys = {}",
        if spec.foreign_keys { "ON" } else { "OFF" }
    )];
    for c in &spec.collections {
        if c.in_table {
            out.extend(table(spec, c));
        }
    }
    out
}

fn table(spec: &Spec, c: &CollSpec) -> Vec<String> {
    let present = |j: usize| c.fields.get(j).is_some_and(|f| f.in_table);
    let mut columns = Vec::new();
    if let KeySpec::Minted { column } = &c.key {
        columns.push(format!("{} INTEGER PRIMARY KEY", q(column)));
    }
    for (j, f) in c.fields.iter().enumerate() {
        if !f.in_table {
            continue;
        }
        let mut col = q(&f.name);
        if !f.affinity.sql().is_empty() {
            col.push(' ');
            col.push_str(f.affinity.sql());
        }
        if f.not_null {
            col.push_str(" NOT NULL");
        }
        if let Some((t, owned)) = f.reference {
            let cascade = owned || c.in_key(j);
            col.push_str(&format!(
                " REFERENCES {}(\"id\") ON DELETE {}",
                q(&target_table(spec, t)),
                if cascade { "CASCADE" } else { "SET NULL" }
            ));
        }
        for check in c.checks.iter().filter(|ch| ch.field == j) {
            let name = q(&f.name);
            col.push_str(&match check.kind {
                CheckKind::NotNegative => format!(" CHECK ({name} >= 0)"),
                CheckKind::Short => format!(" CHECK (length({name}) < 100)"),
                CheckKind::InDomain => {
                    let list: Vec<String> = f.domain.iter().map(|v| v.sql()).collect();
                    format!(" CHECK ({name} IN ({}))", list.join(", "))
                }
            });
        }
        columns.push(col);
    }
    for l in &c.local_defaults {
        columns.push(format!("{} INTEGER NOT NULL", q(&l.column)));
    }
    if let KeySpec::Natural(key) = &c.key {
        let names: Vec<String> = key.iter().map(|&k| q(&c.field_name(k))).collect();
        columns.push(format!("PRIMARY KEY ({})", names.join(", ")));
    }
    let mut options = Vec::new();
    if c.strict {
        options.push("STRICT");
    }
    if c.without_rowid {
        options.push("WITHOUT ROWID");
    }
    let mut out = vec![format!(
        "CREATE TABLE {} ({}) {}",
        q(&c.table),
        columns.join(", "),
        options.join(", ")
    )];
    let index = |kind: &str, i: usize, fields: &[usize], when: Option<String>| {
        let names: Vec<String> = fields.iter().map(|&j| q(&c.field_name(j))).collect();
        format!(
            "CREATE UNIQUE INDEX {} ON {} ({}){}",
            q(&format!("{kind}{i}_{}", c.table)),
            q(&c.table),
            names.join(", "),
            when.map_or_else(String::new, |w| format!(" WHERE {w}"))
        )
    };
    for (i, id) in c.identities.iter().enumerate() {
        if id.unique_index && id.fields.iter().all(|&j| present(j)) {
            out.push(index("identity", i, &id.fields, None));
        }
    }
    for (i, u) in c.uniques.iter().enumerate() {
        if u.iter().all(|&j| present(j)) {
            out.push(index("unique", i, u, None));
        }
    }
    for (i, p) in c.partial.iter().enumerate() {
        if present(p.field) && present(p.when) {
            let when = q(&c.field_name(p.when));
            let condition = match &p.condition {
                Condition::NotNull => format!("{when} IS NOT NULL"),
                Condition::Equals(v) => format!("{when} = {}", v.sql()),
            };
            out.push(index("partial", i, &[p.field], Some(condition)));
        }
    }
    for d in &c.dependents {
        out.push(format!(
            "CREATE TABLE {} (\"id\" INTEGER PRIMARY KEY, {} INTEGER REFERENCES {}(\"id\") ON DELETE {})",
            q(&d.table),
            q(&d.column),
            q(&c.table),
            if d.cascade { "CASCADE" } else { "SET NULL" }
        ));
    }
    out
}

/// The collections, built as an application builds them: with the builders where one exists,
/// and as a `Field` literal for a `Max` reference or a `Max` field that reports conflicts.
pub fn collections(spec: &Spec) -> Vec<Collection> {
    spec.collections
        .iter()
        .map(|c| {
            let mut out = match &c.key {
                KeySpec::Minted { column } => Collection::minted(&c.name, &c.table, column),
                KeySpec::Natural(key) => {
                    let names: Vec<String> = key.iter().map(|&k| c.field_name(k)).collect();
                    let names: Vec<&str> = names.iter().map(String::as_str).collect();
                    Collection::natural(&c.name, &c.table, &names)
                }
            };
            for f in &c.fields {
                let strategy = if f.max { Strategy::Max } else { Strategy::Lww };
                out = match (f.reference, f.max, f.reports_conflicts) {
                    (None, false, true) => out.field_reporting_conflicts(&f.name),
                    (None, _, false) => out.field_with(&f.name, strategy),
                    (Some((t, true)), false, false) => out.owner(&f.name, &target_name(spec, t)),
                    (Some((t, false)), false, false) => {
                        out.reference(&f.name, &target_name(spec, t))
                    }
                    (reference, _, reports_conflicts) => {
                        out.fields.push(Field {
                            name: f.name.clone(),
                            kind: match reference {
                                None => Kind::Plain,
                                Some((t, owned)) => Kind::Ref {
                                    collection: target_name(spec, t),
                                    owned,
                                },
                            },
                            strategy,
                            reports_conflicts,
                            fetch: Default::default(),
                        });
                        out
                    }
                };
            }
            for id in &c.identities {
                let names: Vec<String> = id.fields.iter().map(|&j| c.field_name(j)).collect();
                out = out.identity(&names.iter().map(String::as_str).collect::<Vec<_>>());
            }
            for set in &c.together {
                let names: Vec<String> = set.iter().map(|&j| c.field_name(j)).collect();
                out = out.together(&names.iter().map(String::as_str).collect::<Vec<_>>());
            }
            for l in &c.local_defaults {
                let default = match l.default {
                    LocalKind::Value(v) => {
                        LocalDefault::Value(fongo_sync_sqlite::core::Value::Int(v))
                    }
                    LocalKind::Next => LocalDefault::Sql(format!(
                        "SELECT COALESCE(max({}), 0) + 1 FROM {}",
                        q(&l.column),
                        q(&c.table)
                    )),
                };
                out = out.local_default(&l.column, default);
            }
            for d in &c.dependents {
                out = out.local_dependent(&d.table, &d.column);
            }
            out
        })
        .collect()
}

pub fn registry(spec: &Spec) -> fongo_sync_sqlite::Result<Registry> {
    Registry::new(collections(spec))
}

/// The model schema the registry should give, worked out from the spec alone: a reference owns
/// its row when declared so or when it is part of a natural key.
pub fn expected_schema(spec: &Spec) -> model::Schema {
    model::Schema::new(
        spec.collections
            .iter()
            .map(|c| {
                let names = |set: &[usize]| set.iter().map(|&j| c.field_name(j)).collect();
                model::Collection {
                    name: c.name.clone(),
                    identity: match &c.key {
                        KeySpec::Minted { .. } => model::Identity::Minted,
                        KeySpec::Natural(key) => model::Identity::Natural(names(key)),
                    },
                    fields: c
                        .fields
                        .iter()
                        .enumerate()
                        .map(|(j, f)| model::Field {
                            name: f.name.clone(),
                            kind: match f.reference {
                                None => model::FieldKind::Plain,
                                Some((t, owned)) if owned || c.in_key(j) => {
                                    model::FieldKind::Owner(target_name(spec, t))
                                }
                                Some((t, _)) => model::FieldKind::Reference(target_name(spec, t)),
                            },
                            strategy: if f.max { Strategy::Max } else { Strategy::Lww },
                        })
                        .collect(),
                    identity_keys: c.identities.iter().map(|id| names(&id.fields)).collect(),
                    together: c.together.iter().map(|s| names(s)).collect(),
                }
            })
            .collect(),
    )
}
