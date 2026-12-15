//! The application's writes, derived from a spec. A write names its collection, rows, fields and
//! values by numbers taken modulo what the spec and the tables hold when it runs, so it stays
//! meaningful while the spec and the script shrink. Rows are picked by position in key order,
//! which also works for WITHOUT ROWID tables.

use fongo_sync_sqlite::COLLECT_ROWS;
use fongo_sync_sqlite::core::Value;
use proptest::prelude::*;
use proptest::sample::select;
use sqlx::SqliteConnection;
use std::collections::BTreeSet;

use super::render::q;
use super::spec::{CollSpec, KeySpec, Spec};

/// `INSERT OR REPLACE` removes conflicting rows without firing delete triggers, so the kernel never
/// learns of the removal (`a_row_insert_or_replace_removes_is_collected_as_removed`).
pub const INSERT_OR_REPLACE: bool = false;

/// A row whose reference names the row itself never arrives on another replica
/// (`a_row_referring_to_itself_arrives_on_another_replica`): a write never points a row at itself.
pub const ROWS_REFERRING_TO_THEMSELVES: bool = false;

/// A natural row moved by an update into a key another row left since the last collect is
/// collected as an edit of the entity there, not as that entity made again, so a concurrent
/// removal elsewhere wins over it (`a_natural_row_moved_into_a_key_another_left_is_made_again`).
pub const NATURAL_MOVES_INTO_KEYS_LEFT: bool = false;

/// Natural keys, as SQL literals by collection, that a row moved away from since the last collect.
pub type Left = std::collections::BTreeSet<(usize, Vec<String>)>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum WriteKind {
    Insert,
    InsertMany,
    InsertSelect,
    Update,
    UpdateMany,
    KeyMove,
    Replace,
    Upsert,
    Remake,
    Swap,
    Delete,
    DeleteMany,
    SelfRef,
    Dependent,
    /// A row made with another row's identity values, and an edit of that other row, one after
    /// the other in either order: writes whose order decides what their entity shows.
    Join,
}

pub const KINDS: [WriteKind; 15] = [
    WriteKind::Insert,
    WriteKind::InsertMany,
    WriteKind::InsertSelect,
    WriteKind::Update,
    WriteKind::UpdateMany,
    WriteKind::KeyMove,
    WriteKind::Replace,
    WriteKind::Upsert,
    WriteKind::Remake,
    WriteKind::Swap,
    WriteKind::Delete,
    WriteKind::DeleteMany,
    WriteKind::SelfRef,
    WriteKind::Dependent,
    WriteKind::Join,
];

#[derive(Debug, Clone)]
pub struct Write {
    pub kind: WriteKind,
    pub c: usize,
    pub a: usize,
    pub b: usize,
    pub v: [usize; 6],
    pub flag: bool,
}

#[derive(Debug, Clone)]
pub enum Op {
    Write(Write),
    /// Writes in one transaction.
    Txn(Vec<Write>),
    /// Collects and sends: whole, or in steps of so many rows.
    Push(Option<usize>),
    /// Takes what was sent past this replica's cursor: all of it, or this many changes.
    Pull(Option<usize>),
}

pub fn arb_write() -> impl Strategy<Value = Write> {
    (
        // A join is drawn three times as often as another kind: only collections with an
        // identity allow it.
        select(
            KINDS
                .iter()
                .copied()
                .chain([WriteKind::Join; 2])
                .collect::<Vec<_>>(),
        ),
        0..4usize,
        0..64usize,
        0..64usize,
        prop::array::uniform6(0..64usize),
        prop::bool::weighted(0.3),
    )
        .prop_map(|(kind, c, a, b, v, flag)| Write {
            kind,
            c,
            a,
            b,
            v,
            flag,
        })
}

fn arb_step(replicas: usize) -> impl Strategy<Value = Option<usize>> {
    // Several replicas collect in steps on half their pushes, one replica on a quarter.
    let (whole, sizes) = if replicas > 1 {
        (1, vec![1usize, 2, 3, COLLECT_ROWS])
    } else {
        (3, vec![1usize, 2, 3, COLLECT_ROWS])
    };
    prop_oneof![
        whole => Just(None),
        1 => select(sizes).prop_map(Some),
    ]
}

pub fn arb_op(replicas: usize) -> impl Strategy<Value = Op> {
    let pulls = if replicas > 1 { 3 } else { 0 };
    prop_oneof![
        14 => arb_write().prop_map(Op::Write),
        1 => prop::collection::vec(arb_write(), 2..=4).prop_map(Op::Txn),
        3 => arb_step(replicas).prop_map(Op::Push),
        pulls => prop_oneof![Just(None), (1..20usize).prop_map(Some)].prop_map(Op::Pull),
    ]
}

/// How a replica installs: whole, or in steps of so many rows.
pub fn arb_install() -> impl Strategy<Value = Option<usize>> {
    prop_oneof![1 => Just(None), 2 => select(vec![1usize, 2, 3]).prop_map(Some)]
}

/// What running a write comes to.
pub enum Plan {
    /// No collection of the spec allows it.
    Inapplicable,
    /// It found no row to write to.
    Skipped,
    Statements(Vec<String>),
}

fn self_refs(spec: &Spec, ci: usize) -> Vec<usize> {
    let c = &spec.collections[ci];
    (0..c.fields.len())
        .filter(|&j| c.fields[j].reference.is_some_and(|(t, _)| t == ci))
        .collect()
}

fn non_key(c: &CollSpec) -> Vec<usize> {
    (0..c.fields.len()).filter(|&j| !c.in_key(j)).collect()
}

/// Fields under a unique constraint whose values can be swapped between rows.
fn unique_fields(c: &CollSpec) -> Vec<usize> {
    let mut out: Vec<usize> = c
        .identities
        .iter()
        .flat_map(|id| id.fields.iter().copied())
        .chain(c.uniques.iter().flatten().copied())
        .chain(c.partial.iter().map(|p| p.field))
        .filter(|&j| !c.fields[j].not_null)
        .collect();
    out.sort_unstable();
    out.dedup();
    out
}

/// Whether collection `ci` allows a write of this kind.
pub fn allows(spec: &Spec, ci: usize, kind: WriteKind) -> bool {
    let c = &spec.collections[ci];
    match kind {
        WriteKind::InsertSelect | WriteKind::Remake => c.minted(),
        WriteKind::Update => !non_key(c).is_empty(),
        WriteKind::Swap => !unique_fields(c).is_empty(),
        WriteKind::SelfRef => !self_refs(spec, ci).is_empty(),
        WriteKind::Dependent => !c.dependents.is_empty(),
        WriteKind::Replace => INSERT_OR_REPLACE,
        // Beside a unique constraint outside the identity, the values a join merges can clash
        // with another row's, which only an application's resolver settles.
        WriteKind::Join => {
            c.minted()
                && !c.identities.is_empty()
                && c.uniques.is_empty()
                && c.partial.is_empty()
                && !joined(c).is_empty()
        }
        _ => true,
    }
}

/// Fields outside every identity a row made by a join and the edit beside it can both write.
fn joined(c: &CollSpec) -> Vec<usize> {
    non_key(c)
        .into_iter()
        .filter(|j| !c.identities.iter().any(|id| id.fields.contains(j)))
        .filter(|&j| !c.fields[j].max && c.fields[j].reference.is_none())
        .collect()
}

/// The kinds of write some collection of the spec allows.
pub fn possible(spec: &Spec) -> Vec<WriteKind> {
    KINDS
        .iter()
        .copied()
        .filter(|&k| (0..spec.collections.len()).any(|ci| allows(spec, ci, k)))
        .collect()
}

/// Reads rows, failing on any error.
pub async fn read(conn: &mut SqliteConnection, sql: &str) -> Result<Vec<Vec<Value>>, String> {
    use sqlx::{Row as _, ValueRef};
    let found = sqlx::query(sqlx::AssertSqlSafe(sql))
        .fetch_all(&mut *conn)
        .await
        .map_err(|e| format!("{sql}: {e}"))?;
    let mut out = Vec::new();
    for row in &found {
        let mut values = Vec::new();
        for i in 0..row.len() {
            let raw = row.try_get_raw(i).map_err(|e| e.to_string())?;
            values.push(if raw.is_null() {
                Value::Null
            } else if let Ok(v) = row.try_get::<i64, _>(i) {
                Value::Int(v)
            } else if let Ok(v) = row.try_get::<f64, _>(i) {
                Value::Real(v)
            } else if let Ok(v) = row.try_get::<String, _>(i) {
                Value::Text(v)
            } else {
                Value::Blob(row.try_get::<Vec<u8>, _>(i).map_err(|e| e.to_string())?)
            });
        }
        out.push(values);
    }
    Ok(out)
}

/// A value read back as an SQL literal.
pub fn lit(v: &Value) -> String {
    match v {
        Value::Null => "NULL".into(),
        Value::Int(i) => i.to_string(),
        Value::Real(r) if r.is_infinite() && *r > 0.0 => "9e999".into(),
        Value::Real(r) if r.is_infinite() => "-9e999".into(),
        Value::Real(r) => format!("{r:?}"),
        Value::Text(t) => format!("'{}'", t.replace('\'', "''")),
        Value::Blob(b) => format!(
            "x'{}'",
            b.iter().map(|x| format!("{x:02x}")).collect::<String>()
        ),
        Value::Ref(g) => panic!("a table holds no gid: {g:?}"),
    }
}

fn key_names(c: &CollSpec) -> Vec<String> {
    c.key_columns().iter().map(|k| q(k)).collect()
}

/// The key of the row at position `n` in key order, if the table has a row.
async fn pick(
    conn: &mut SqliteConnection,
    c: &CollSpec,
    n: usize,
) -> Result<Option<Vec<Value>>, String> {
    let keys = key_names(c).join(", ");
    let table = q(&c.table);
    let sql = format!(
        "SELECT {keys} FROM {table} ORDER BY {keys} LIMIT 1
          OFFSET {n} % max(1, (SELECT count(*) FROM {table}))"
    );
    Ok(read(conn, &sql).await?.into_iter().next())
}

fn where_key(c: &CollSpec, key: &[Value]) -> String {
    key_names(c)
        .iter()
        .zip(key)
        .map(|(k, v)| format!("{k} = {}", lit(v)))
        .collect::<Vec<_>>()
        .join(" AND ")
}

/// The id of the row at position `n` of minted collection `t`, or NULL.
async fn pick_id(
    conn: &mut SqliteConnection,
    spec: &Spec,
    t: usize,
    n: usize,
) -> Result<String, String> {
    let target = &spec.collections[t];
    Ok(match pick(conn, target, n).await? {
        Some(key) => lit(&key[0]),
        None => "NULL".into(),
    })
}

/// NULL in place of a reference to the row being written, unless such rows are drawn.
fn not_itself(same_collection: bool, id: String, own: Option<&str>) -> String {
    if !ROWS_REFERRING_TO_THEMSELVES && same_collection && own == Some(id.as_str()) {
        "NULL".into()
    } else {
        id
    }
}

/// A value for field `j` of collection `ci`, chosen by `p`; `own` is the id of the row written.
async fn value(
    conn: &mut SqliteConnection,
    spec: &Spec,
    ci: usize,
    j: usize,
    p: usize,
    null: bool,
    own: Option<&str>,
) -> Result<String, String> {
    let f = &spec.collections[ci].fields[j];
    let nullable = null && !f.not_null;
    if let Some((t, _)) = f.reference {
        if nullable && p % 4 == 3 {
            return Ok("NULL".into());
        }
        let id = pick_id(conn, spec, t, p / 4).await?;
        return Ok(not_itself(t == ci, id, own));
    }
    let len = f.domain.len();
    let i = p % (len + usize::from(nullable));
    Ok(if i == len {
        "NULL".into()
    } else {
        f.domain[i].sql()
    })
}

/// The columns an insert names and its values, chosen from `v` rotated by `turn`.
async fn row_values(
    conn: &mut SqliteConnection,
    spec: &Spec,
    ci: usize,
    v: &[usize; 6],
    turn: usize,
    own: Option<&str>,
) -> Result<(Vec<String>, Vec<String>), String> {
    let c = &spec.collections[ci];
    let mut columns = Vec::new();
    let mut values = Vec::new();
    for j in 0..c.fields.len() {
        columns.push(q(&c.fields[j].name));
        let p = v[(j + turn) % 6].wrapping_add(turn * 7);
        values.push(value(conn, spec, ci, j, p, true, own).await?);
    }
    for l in &c.local_defaults {
        columns.push(q(&l.column));
        values.push(((v[turn % 6] % 5) as i64 - 2).to_string());
    }
    Ok((columns, values))
}

/// The statements a write runs, its picks read from the tables as they stand.
pub async fn plan(
    conn: &mut SqliteConnection,
    spec: &Spec,
    w: &Write,
    left: &mut Left,
) -> Result<Plan, String> {
    let able: Vec<usize> = (0..spec.collections.len())
        .filter(|&ci| allows(spec, ci, w.kind))
        .collect();
    if able.is_empty() {
        return Ok(Plan::Inapplicable);
    }
    let ci = able[w.c % able.len()];
    let c = &spec.collections[ci];
    let table = q(&c.table);
    let or = if w.flag { " OR IGNORE" } else { "" };
    let one = |s: String| Ok(Plan::Statements(vec![s]));
    match w.kind {
        WriteKind::Insert => {
            let (columns, values) = row_values(conn, spec, ci, &w.v, 0, None).await?;
            one(format!(
                "INSERT{or} INTO {table} ({}) VALUES ({})",
                columns.join(", "),
                values.join(", ")
            ))
        }
        WriteKind::InsertMany => {
            let mut rows = Vec::new();
            let mut names = Vec::new();
            for turn in 0..3 {
                let (columns, values) = row_values(conn, spec, ci, &w.v, turn, None).await?;
                names = columns;
                rows.push(format!("({})", values.join(", ")));
            }
            one(format!(
                "INSERT{or} INTO {table} ({}) VALUES {}",
                names.join(", "),
                rows.join(", ")
            ))
        }
        WriteKind::InsertSelect => {
            let mut columns: Vec<String> = c.fields.iter().map(|f| q(&f.name)).collect();
            columns.extend(c.local_defaults.iter().map(|l| q(&l.column)));
            let columns = columns.join(", ");
            let keys = key_names(c).join(", ");
            if pick(conn, c, 0).await?.is_none() {
                return Ok(Plan::Skipped);
            }
            one(format!(
                "INSERT{or} INTO {table} ({columns}) SELECT {columns} FROM {table}
                  ORDER BY {keys} LIMIT 3 OFFSET {} % max(1, (SELECT count(*) FROM {table}))",
                w.a
            ))
        }
        WriteKind::Join => {
            let Some(key) = pick(conn, c, w.a).await? else {
                return Ok(Plan::Skipped);
            };
            let identity: BTreeSet<usize> = c.identities[w.b % c.identities.len()]
                .fields
                .iter()
                .copied()
                .collect();
            let (columns, mut values) = row_values(conn, spec, ci, &w.v, 0, None).await?;
            for &j in &identity {
                values[j] = format!(
                    "(SELECT {} FROM {table} WHERE {})",
                    q(&c.fields[j].name),
                    where_key(c, &key)
                );
            }
            // The two write one field with neighbouring values of its domain, which differ.
            let fields = joined(c);
            let f = fields[w.v[4] % fields.len()];
            values[f] = value(conn, spec, ci, f, w.v[5], false, None).await?;
            let made = format!(
                "INSERT{or} INTO {table} ({}) VALUES ({})",
                columns.join(", "),
                values.join(", ")
            );
            let own = lit(&key[0]);
            let edit = format!(
                "UPDATE{or} {table} SET {} = {} WHERE {}",
                q(&c.fields[f].name),
                value(conn, spec, ci, f, w.v[5] + 1, false, Some(&own)).await?,
                where_key(c, &key)
            );
            Ok(Plan::Statements(if w.v[3].is_multiple_of(4) {
                vec![edit, made]
            } else {
                vec![made, edit]
            }))
        }
        WriteKind::Update => {
            let Some(key) = pick(conn, c, w.a).await? else {
                return Ok(Plan::Skipped);
            };
            let own = c.minted().then(|| lit(&key[0]));
            let own = own.as_deref();
            let fields = non_key(c);
            let f = fields[w.v[0] % fields.len()];
            let mut sets = vec![format!(
                "{} = {}",
                q(&c.fields[f].name),
                value(conn, spec, ci, f, w.v[1], true, own).await?
            )];
            let g = fields[w.v[2] % fields.len()];
            if w.b % 2 == 1 && g != f {
                sets.push(format!(
                    "{} = {}",
                    q(&c.fields[g].name),
                    value(conn, spec, ci, g, w.v[3], true, own).await?
                ));
            }
            one(format!(
                "UPDATE{or} {table} SET {} WHERE {}",
                sets.join(", "),
                where_key(c, &key)
            ))
        }
        WriteKind::UpdateMany => {
            let fields = non_key(c);
            let (f, g) = (w.v[0] % c.fields.len(), w.v[2] % c.fields.len());
            let f = if c.in_key(f) && !fields.is_empty() {
                fields[w.v[0] % fields.len()]
            } else {
                f
            };
            if c.in_key(f) && !NATURAL_MOVES_INTO_KEYS_LEFT {
                return Ok(Plan::Skipped);
            }
            let set = value(conn, spec, ci, f, w.v[1], !c.in_key(f), None).await?;
            let mut filter = format!(
                "{} = {}",
                q(&c.fields[g].name),
                value(conn, spec, ci, g, w.v[3], false, None).await?
            );
            let to_self = c.fields[f].reference.is_some_and(|(t, _)| t == ci);
            if !ROWS_REFERRING_TO_THEMSELVES && to_self {
                filter.push_str(&format!(" AND {} IS NOT {set}", key_names(c)[0]));
            }
            one(format!(
                "UPDATE{or} {table} SET {} = {set} WHERE {filter}",
                q(&c.fields[f].name),
            ))
        }
        WriteKind::KeyMove => {
            let Some(key) = pick(conn, c, w.a).await? else {
                return Ok(Plan::Skipped);
            };
            match &c.key {
                KeySpec::Minted { column } => {
                    let column = q(column);
                    one(format!(
                        "UPDATE{or} {table} SET {column} = (SELECT max({column}) FROM {table}) + 1 + {}
                          WHERE {}",
                        w.b % 3,
                        where_key(c, &key)
                    ))
                }
                KeySpec::Natural(fields) => {
                    let k = fields[w.v[0] % fields.len()];
                    let to = value(conn, spec, ci, k, w.v[1], false, None).await?;
                    let from: Vec<String> = key.iter().map(lit).collect();
                    let mut moved = from.clone();
                    moved[w.v[0] % fields.len()] = to.clone();
                    if !NATURAL_MOVES_INTO_KEYS_LEFT && left.contains(&(ci, moved)) {
                        return Ok(Plan::Skipped);
                    }
                    left.insert((ci, from));
                    one(format!(
                        "UPDATE{or} {table} SET {} = {to} WHERE {}",
                        q(&c.fields[k].name),
                        where_key(c, &key)
                    ))
                }
            }
        }
        WriteKind::Replace | WriteKind::Upsert => {
            let id = match (&c.key, pick(conn, c, w.a).await?) {
                (KeySpec::Minted { .. }, Some(key)) => lit(&key[0]),
                _ => "NULL".into(),
            };
            let (mut columns, mut values) =
                row_values(conn, spec, ci, &w.v, 0, Some(id.as_str())).await?;
            if let KeySpec::Minted { column } = &c.key {
                columns.insert(0, q(column));
                values.insert(0, id);
            }
            if w.kind == WriteKind::Replace {
                return one(format!(
                    "INSERT OR REPLACE INTO {table} ({}) VALUES ({})",
                    columns.join(", "),
                    values.join(", ")
                ));
            }
            let fields = non_key(c);
            let action = if fields.is_empty() {
                "NOTHING".to_string()
            } else {
                let f = q(&c.fields[fields[w.v[5] % fields.len()]].name);
                format!("UPDATE SET {f} = excluded.{f}")
            };
            one(format!(
                "INSERT INTO {table} ({}) VALUES ({}) ON CONFLICT ({}) DO {action}",
                columns.join(", "),
                values.join(", "),
                key_names(c).join(", ")
            ))
        }
        WriteKind::Remake => {
            let Some(key) = pick(conn, c, w.a).await? else {
                return Ok(Plan::Skipped);
            };
            let own = lit(&key[0]);
            let (mut columns, mut values) =
                row_values(conn, spec, ci, &w.v, 1, Some(own.as_str())).await?;
            columns.insert(0, key_names(c)[0].clone());
            values.insert(0, lit(&key[0]));
            Ok(Plan::Statements(vec![
                format!("DELETE FROM {table} WHERE {}", where_key(c, &key)),
                format!(
                    "INSERT{or} INTO {table} ({}) VALUES ({})",
                    columns.join(", "),
                    values.join(", ")
                ),
            ]))
        }
        WriteKind::Swap => {
            let fields = unique_fields(c);
            let f = fields[w.v[0] % fields.len()];
            let (Some(x), Some(y)) = (pick(conn, c, w.a).await?, pick(conn, c, w.b).await?) else {
                return Ok(Plan::Skipped);
            };
            let name = q(&c.fields[f].name);
            let of =
                |key: &[Value]| format!("SELECT {name} FROM {table} WHERE {}", where_key(c, key));
            let vx = read(conn, &of(&x)).await?.remove(0).remove(0);
            let vy = read(conn, &of(&y)).await?.remove(0).remove(0);
            let to_self = c.fields[f].reference.is_some_and(|(t, _)| t == ci);
            let (vx, vy) = (
                not_itself(to_self, lit(&vx), Some(&lit(&y[0]))),
                not_itself(to_self, lit(&vy), Some(&lit(&x[0]))),
            );
            Ok(Plan::Statements(vec![
                format!(
                    "UPDATE {table} SET {name} = NULL WHERE {}",
                    where_key(c, &x)
                ),
                format!(
                    "UPDATE {table} SET {name} = {vx} WHERE {}",
                    where_key(c, &y)
                ),
                format!(
                    "UPDATE {table} SET {name} = {vy} WHERE {}",
                    where_key(c, &x)
                ),
            ]))
        }
        WriteKind::Delete => {
            let Some(key) = pick(conn, c, w.a).await? else {
                return Ok(Plan::Skipped);
            };
            one(format!("DELETE FROM {table} WHERE {}", where_key(c, &key)))
        }
        WriteKind::DeleteMany => {
            let f = w.v[0] % c.fields.len();
            one(format!(
                "DELETE FROM {table} WHERE {} = {}",
                q(&c.fields[f].name),
                value(conn, spec, ci, f, w.v[1], false, None).await?
            ))
        }
        WriteKind::SelfRef => {
            let Some(key) = pick(conn, c, w.a).await? else {
                return Ok(Plan::Skipped);
            };
            let refs = self_refs(spec, ci);
            let r = refs[w.v[0] % refs.len()];
            let id = pick_id(conn, spec, ci, w.b).await?;
            one(format!(
                "UPDATE{or} {table} SET {} = {} WHERE {}",
                q(&c.fields[r].name),
                not_itself(true, id, Some(&lit(&key[0]))),
                where_key(c, &key)
            ))
        }
        WriteKind::Dependent => {
            let d = &c.dependents[w.v[0] % c.dependents.len()];
            let dt = q(&d.table);
            if w.flag {
                one(format!(
                    "DELETE FROM {dt} WHERE \"id\" = (SELECT \"id\" FROM {dt} ORDER BY \"id\" LIMIT 1
                      OFFSET {} % max(1, (SELECT count(*) FROM {dt})))",
                    w.a
                ))
            } else {
                one(format!(
                    "INSERT INTO {dt} ({}) VALUES ({})",
                    q(&d.column),
                    pick_id(conn, spec, ci, w.a).await?
                ))
            }
        }
    }
}
