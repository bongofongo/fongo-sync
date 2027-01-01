//! Compares a replica with the reference model, `fongo_sync_core::model`, of the changes it has
//! taken in: those applied to it and those it put in its outbox.
//!
//! Two strengths. Once nothing is waiting anywhere, [`settled`] requires the rows to be exactly
//! the model's view. After any apply or collect, [`midway`] requires what must hold even while
//! the kernel holds rows back: its registers and alias groups are the model's, every row it maps
//! exists, and every row it is not holding back is the model's row.
//!
//! What the kernel holds is read only through `Replica::inspect` and the public lookups, never
//! from its tables, so these checks hold any implementation to the same account. A row is held
//! back when its entity waits, when it is a row a merge gave up and another table holds, or when
//! it holds local writes not yet collected, which holds back its entity too. The model has no
//! notion of waiting, so those rows are compared only once they are settled. A field the
//! application pinned as its own baseline on resuming is never compared: it is outside what the
//! model describes.

#![allow(dead_code)]

pub mod files;
pub mod library;
pub mod peer;
pub mod settings;
pub mod statements;
pub mod visits;
pub mod world;
pub mod writes;

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};

use fongo_sync_sqlite::core::model::{self, Merge, Row, View};
use fongo_sync_sqlite::core::{Change, DELETED, Gid, Hlc, Value, wins};
use fongo_sync_sqlite::{Collected, Collection, Error, Key, Kind, Made, Registry, Replica};
use sqlx::sqlite::LockedSqliteHandle;
use sqlx::{AssertSqlSafe, Connection, SqliteConnection};

/// How long proptest shrinks a failure before reporting it: two minutes unless
/// `PROPTEST_MAX_SHRINK_TIME` asks otherwise, so a failure reports inside the test runner's limit
/// however long one run of the test takes.
pub fn shrink_time() -> u32 {
    match proptest::test_runner::Config::default().max_shrink_time {
        0 => 120_000,
        set => set,
    }
}

/// The connection's SQLite handle, taken as the adapter takes it: after a ping, without which a
/// run of these can leave sqlx unlock commands to answer later and in time deadlock the connection.
pub async fn lock(conn: &mut SqliteConnection) -> LockedSqliteHandle<'_> {
    conn.ping().await.unwrap();
    conn.lock_handle().await.unwrap()
}

/// Takes the kernel's tables back to how layout 8 laid them down: no index of the outbox.
pub async fn unindexed_outbox(conn: &mut SqliteConnection) {
    for sql in [
        "DROP INDEX fongo_outbox_gid",
        "UPDATE fongo_meta SET value = 8 WHERE key = 'layout'",
    ] {
        sqlx::query(sql).execute(&mut *conn).await.unwrap();
    }
}

/// Takes the kernel's tables back to how layout 7 laid them down: marks that do not say whether
/// a row's writes only cleared references, and triggers that do not, with none that runs as a row
/// others refer to is removed.
pub async fn uncleared_marks(conn: &mut SqliteConnection) {
    unindexed_outbox(conn).await;
    for t in rows(
        conn,
        "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND name GLOB 'fongo_*_ad'
            AND sql LIKE '%cleared%'",
        &[],
    )
    .await
    {
        let (Value::Text(name), Value::Text(sql)) = (&t[0], &t[1]) else {
            panic!("a trigger without a name or text");
        };
        assert!(an_earlier_build_drops(name, sql), "{name}");
        sqlx::query(AssertSqlSafe(format!("DROP TRIGGER \"{name}\"")))
            .execute(&mut *conn)
            .await
            .unwrap();
        if name.ends_with("$leaving_ad") {
            continue;
        }
        let closing = sql.find("UPDATE fongo_dirty").unwrap();
        let marking = closing + sql[closing..].find("INSERT INTO").unwrap();
        let written = "(SELECT value FROM fongo_meta WHERE key = 'written')";
        let old = format!("{}{}", &sql[..closing], &sql[marking..])
            .replace(", cleared)", ")")
            .replace(&format!("{written}, {written})"), &format!("{written})"))
            .replace(
                ", cleared = CASE WHEN cleared + seq < 0 THEN excluded.cleared END",
                "",
            );
        assert!(!old.contains("cleared"), "{old}");
        sqlx::query(AssertSqlSafe(old.as_str()))
            .execute(&mut *conn)
            .await
            .unwrap();
    }
    for t in rows(
        conn,
        "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND sql LIKE '%, cleared)%'",
        &[],
    )
    .await
    {
        let (Value::Text(name), Value::Text(sql)) = (&t[0], &t[1]) else {
            panic!("a trigger without a name or text");
        };
        let case = sql.find(", CASE WHEN ").unwrap();
        let end = " END)";
        let after = case + sql[case..].find(end).unwrap() + end.len() - 1;
        let old = format!("{}{}", &sql[..case], &sql[after..]).replace(", cleared)", ")");
        let set = old.find("cleared = CASE").unwrap();
        let set = old[..set].rfind(',').unwrap();
        let old = format!("{}; END", &old[..set]);
        assert!(!old.contains("cleared"), "{old}");
        for sql in [format!("DROP TRIGGER \"{name}\""), old] {
            sqlx::query(AssertSqlSafe(sql.as_str()))
                .execute(&mut *conn)
                .await
                .unwrap();
        }
    }
    for sql in [
        "ALTER TABLE fongo_dirty DROP COLUMN cleared",
        "UPDATE fongo_meta SET value = 7 WHERE key = 'layout'",
    ] {
        sqlx::query(sql).execute(&mut *conn).await.unwrap();
    }
}

/// Takes the kernel's tables back to how layout 5 laid them down, which an older layout's
/// downgrade starts from: marks without the number of their write, indexed by time, and capture
/// triggers that number none. The layout recorded is left for the caller to set.
pub async fn unnumbered_marks(conn: &mut SqliteConnection) {
    uncleared_marks(conn).await;
    one_update_trigger(conn).await;
    let triggers = rows(
        conn,
        "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND sql LIKE '%INTO fongo_dirty%'",
        &[],
    )
    .await;
    for t in triggers {
        let (Value::Text(name), Value::Text(sql)) = (&t[0], &t[1]) else {
            panic!("a trigger without a name or text");
        };
        let mut old = sql.clone();
        while let Some(count) = old.find("INSERT INTO fongo_meta") {
            let end = count + old[count..].find(';').unwrap() + 1;
            old = format!("{}{}", &old[..count], &old[end..]);
        }
        let old = old
            .replace(
                ", (SELECT value FROM fongo_meta WHERE key = 'written') - 1",
                "",
            )
            .replace(", (SELECT value FROM fongo_meta WHERE key = 'written')", "")
            .replace(", seq = excluded.seq", "")
            .replace(", seq)", ")");
        assert!(!old.contains("seq") && !old.contains("written"), "{old}");
        for sql in [format!("DROP TRIGGER \"{name}\""), old] {
            sqlx::query(AssertSqlSafe(sql.as_str()))
                .execute(&mut *conn)
                .await
                .unwrap();
        }
    }
    for sql in [
        "DROP INDEX fongo_dirty_order",
        "ALTER TABLE fongo_dirty DROP COLUMN seq",
        "CREATE INDEX fongo_dirty_order ON fongo_dirty (at, collection, key)",
        "DELETE FROM fongo_meta WHERE key = 'written'",
        "UPDATE fongo_meta SET value = 5 WHERE key = 'layout'",
    ] {
        sqlx::query(sql).execute(&mut *conn).await.unwrap();
    }
}

/// Whether a trigger is one a build from before this one takes for a capture trigger of its
/// own, which its install drops before laying its three.
pub fn an_earlier_build_drops(name: &str, sql: &str) -> bool {
    name.starts_with("fongo_")
        && ["_ai", "_au", "_ad"].iter().any(|s| name.ends_with(s))
        && sql.contains("INTO fongo_dirty")
}

/// Replaces each collection's two update triggers by the one that builds laid before a row
/// that moved had a trigger of its own, and before a natural row's mark carried the key the
/// row left: it stamps the key reached, and marks the key left where the two differ.
async fn one_update_trigger(conn: &mut SqliteConnection) {
    // Earlier installs also drop the replacement triggers and lay an
    // insert trigger without the marker that says to expect them.
    for t in rows(
        conn,
        "SELECT name, sql FROM sqlite_master WHERE type = 'trigger'
           AND (name GLOB 'fongo_*$replace_a[ui]' OR name GLOB 'fongo_*_ai')",
        &[],
    )
    .await
    {
        let (Value::Text(name), Value::Text(sql)) = (&t[0], &t[1]) else {
            panic!("a trigger without a name or text");
        };
        let old = sql.replace("<> 1 AND 1 BEGIN", "<> 1 BEGIN");
        let companion = name.contains("$replace_");
        if companion || old != *sql {
            assert!(an_earlier_build_drops(name, sql), "{name}");
            sqlx::query(AssertSqlSafe(format!("DROP TRIGGER \"{name}\"")))
                .execute(&mut *conn)
                .await
                .unwrap();
            if !companion {
                sqlx::query(AssertSqlSafe(old.as_str()))
                    .execute(&mut *conn)
                    .await
                    .unwrap();
            }
        }
    }
    let moved = rows(
        conn,
        "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND name LIKE '%$moved!_au' ESCAPE '!'",
        &[],
    )
    .await;
    for t in moved {
        let (Value::Text(name), Value::Text(moved)) = (&t[0], &t[1]) else {
            panic!("a trigger without a name or text");
        };
        assert!(an_earlier_build_drops(name, moved), "{name}");
        let plain = name.replace("$moved_au", "_au");
        let found = rows(
            conn,
            "SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?1",
            &[Value::Text(plain.clone())],
        )
        .await;
        let Value::Text(update) = &found[0][0] else {
            panic!("a trigger without text");
        };
        let quiet = update.find("<> 1 AND ").unwrap() + "<> 1".len();
        let begin = update.find("BEGIN").unwrap();
        let stays = update[quiet + " AND ".len()..begin].trim();
        let leave = &moved[moved.rfind("INSERT INTO fongo_dirty").unwrap()..];
        let values = leave.find("VALUES (").unwrap();
        let conflict = leave.find("ON CONFLICT").unwrap();
        let tuple = leave[values + "VALUES (".len()..conflict].trim_end();
        let leave = format!(
            "{}SELECT {} WHERE NOT ({stays}) {}",
            &leave[..values],
            tuple.strip_suffix(')').unwrap(),
            &leave[conflict..]
        );
        let body = update[begin..].trim_end().strip_suffix("END").unwrap();
        let old = format!("{} {body} {leave}", &update[..quiet]);
        for sql in [
            format!("DROP TRIGGER \"{name}\""),
            format!("DROP TRIGGER \"{plain}\""),
            old,
        ] {
            sqlx::query(AssertSqlSafe(sql.as_str()))
                .execute(&mut *conn)
                .await
                .unwrap();
        }
    }
}

/// Lays the capture triggers as the build before a mark carried anything laid them, which is
/// what that build's install over this database does. Everything else it does with marks this
/// build does alike.
pub async fn earlier_triggers(conn: &mut SqliteConnection) {
    one_update_trigger(conn).await;
    let triggers = rows(
        conn,
        "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND sql LIKE '%INTO fongo_dirty%'",
        &[],
    )
    .await;
    for t in triggers {
        let (Value::Text(name), Value::Text(sql)) = (&t[0], &t[1]) else {
            panic!("a trigger without a name or text");
        };
        assert!(an_earlier_build_drops(name, sql), "{name}");
        assert!(!sql.contains("gone <"), "{sql}");
    }
}

pub(crate) async fn rows(
    conn: &mut SqliteConnection,
    sql: &str,
    params: &[Value],
) -> Vec<Vec<Value>> {
    use sqlx::{Row as _, ValueRef};
    let mut query = sqlx::query(AssertSqlSafe(sql));
    for p in params {
        query = match p {
            Value::Null => query.bind(None::<i64>),
            Value::Int(v) => query.bind(*v),
            Value::Real(v) => query.bind(*v),
            Value::Text(v) => query.bind(v.clone()),
            Value::Blob(v) => query.bind(v.clone()),
            Value::Ref(g) => query.bind(g.0.to_vec()),
        };
    }
    let found = query.fetch_all(&mut *conn).await.unwrap();
    found
        .iter()
        .map(|row| {
            (0..row.len())
                .map(|i| {
                    if row.try_get_raw(i).unwrap().is_null() {
                        Value::Null
                    } else if let Ok(v) = row.try_get::<i64, _>(i) {
                        Value::Int(v)
                    } else if let Ok(v) = row.try_get::<f64, _>(i) {
                        Value::Real(v)
                    } else if let Ok(v) = row.try_get::<String, _>(i) {
                        Value::Text(v)
                    } else {
                        Value::Blob(row.try_get::<Vec<u8>, _>(i).unwrap())
                    }
                })
                .collect()
        })
        .collect()
}

fn gid_of(value: &Value) -> Gid {
    match value {
        Value::Blob(bytes) => Gid::from_slice(bytes).expect("a gid is 16 bytes"),
        other => panic!("not a gid: {other:?}"),
    }
}

/// A text; one that is not UTF-8, which is read as a blob, with a replacement character for
/// each byte that is not.
pub(crate) fn text(value: &Value) -> String {
    match value {
        Value::Text(t) => t.clone(),
        Value::Blob(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        other => panic!("not text: {other:?}"),
    }
}

pub(crate) fn quoted(name: &str) -> String {
    format!("\"{name}\"")
}

pub(crate) fn key_columns(c: &Collection) -> Vec<String> {
    match &c.key {
        Key::Minted { column } => vec![column.clone()],
        Key::Natural { fields } => fields.clone(),
    }
}

/// What a replica holds: what `Replica::inspect` reports, and its rows read as the model reads
/// them. Nothing here reads the kernel's own tables.
#[derive(Debug, Default)]
pub struct Kernel {
    /// The replica's own id.
    pub node: Option<Gid>,
    /// The registers of each registered collection: (collection, gid) to field to entry.
    pub registers: BTreeMap<(String, Gid), BTreeMap<String, (Value, Hlc)>>,
    /// Each aliased gid's canonical gid, by collection.
    pub canon: BTreeMap<(String, Gid), Gid>,
    /// The entity each minted row holds, by collection and key.
    pub ids: Vec<(String, String, Gid)>,
    /// The rows the application can read, by canonical gid.
    pub view: View,
    /// The local key of each row in `view`.
    pub keys: BTreeMap<(String, Gid), String>,
    /// Entities waiting, by canonical gid.
    pub pending: BTreeSet<(String, Gid)>,
    /// Rows by key that are not entities of their own yet or any more.
    pub leftover: BTreeSet<(String, String)>,
    pub dirty: BTreeSet<(String, String)>,
    /// Entities a row not yet collected belongs to, by canonical gid.
    pub uncollected: BTreeSet<(String, Gid)>,
    /// Fields the application kept as its own, by collection, key and field.
    pub pinned: BTreeSet<(String, String, String)>,
    /// Problems found while reading: rows with no id, two rows for one entity.
    pub broken: Vec<String>,
}

impl Kernel {
    pub fn canonical(&self, collection: &str, gid: Gid) -> Gid {
        *self
            .canon
            .get(&(collection.to_string(), gid))
            .unwrap_or(&gid)
    }
}

pub async fn read(conn: &mut SqliteConnection, replica: &Replica) -> Kernel {
    let registry = replica.registry();
    let known: BTreeSet<&str> = registry
        .collections()
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    let inspection = replica.inspect(conn).await.unwrap();
    let mut kernel = Kernel {
        node: inspection.node,
        ..Kernel::default()
    };
    for (collection, gid, field, value, clock) in inspection.registers {
        if known.contains(collection.as_str()) {
            kernel
                .registers
                .entry((collection, gid))
                .or_default()
                .insert(field, (value, clock));
        }
    }
    for (collection, gid, canon) in inspection.aliases {
        if known.contains(collection.as_str()) {
            kernel.canon.insert((collection, gid), canon);
        }
    }
    kernel.pending = inspection.held.into_iter().collect();
    kernel.leftover = inspection.leftover.into_iter().collect();
    kernel.pinned = inspection.pinned.into_iter().collect();
    for (collection, key) in inspection.uncollected {
        if let Some(gid) = replica.gid_for_key(conn, &collection, &key).await.unwrap() {
            kernel.uncollected.insert((collection.clone(), gid));
        }
        kernel.dirty.insert((collection, key));
    }
    // Minted ids by local id, read once: a lookup per row is slow for large tables.
    let mut minted: BTreeMap<(String, i64), Gid> = BTreeMap::new();
    for (collection, key, gid) in &inspection.ids {
        let local: Option<i64> = key.trim_matches(|ch| ch == '[' || ch == ']').parse().ok();
        if let Some(local) = local {
            minted.insert(
                (collection.clone(), local),
                kernel.canonical(collection, *gid),
            );
        }
    }
    kernel.ids = inspection.ids;
    for c in registry.collections() {
        let keys: Vec<String> = key_columns(c).iter().map(|k| quoted(k)).collect();
        let mut columns = vec![format!("json_array({})", keys.join(", "))];
        columns.extend(c.fields.iter().map(|f| quoted(&f.name)));
        let sql = format!("SELECT {} FROM {}", columns.join(", "), quoted(&c.table));
        for row in rows(conn, &sql, &[]).await {
            let key = text(&row[0]);
            let at = (c.name.clone(), key.clone());
            if kernel.leftover.contains(&at) || kernel.dirty.contains(&at) {
                continue;
            }
            let gid = match &c.key {
                Key::Minted { .. } => {
                    let local: Option<i64> =
                        key.trim_matches(|ch| ch == '[' || ch == ']').parse().ok();
                    local.and_then(|l| minted.get(&(c.name.clone(), l)).copied())
                }
                Key::Natural { .. } => replica.gid_for_key(conn, &c.name, &key).await.unwrap(),
            };
            let Some(gid) = gid else {
                kernel
                    .broken
                    .push(format!("{} row {key} has no id", c.name));
                continue;
            };
            let mut fields = Row::new();
            for (f, value) in c.fields.iter().zip(&row[1..]) {
                let value = match (&f.kind, value) {
                    (Kind::Ref { collection, .. }, Value::Int(local)) => {
                        match minted.get(&(collection.clone(), *local)) {
                            Some(g) => Value::Ref(*g),
                            None => Value::Text(format!("no id for {collection} row {local}")),
                        }
                    }
                    (_, value) => value.clone(),
                };
                fields.insert(f.name.clone(), value);
            }
            if let Some(other) = kernel.keys.insert((c.name.clone(), gid), key.clone()) {
                kernel.broken.push(format!(
                    "{} rows {other} and {key} both hold {gid:?}",
                    c.name
                ));
            }
            kernel.view.insert(&c.name, gid, fields);
        }
    }
    kernel
}

/// More steps in a row that each leave more to collect than any test takes: a stepped collect
/// that takes this many does not end.
pub const MOST_STEPS: usize = 100_000;

thread_local! {
    static STEPS: Cell<usize> = const { Cell::new(0) };
}

/// Counts the steps of stepped collects on this thread that leave more, back to none at one that
/// does not, and fails at [`MOST_STEPS`] in a row.
pub trait Counted {
    fn counted(self) -> Self;
}

impl Counted for Result<Collected, Error> {
    fn counted(self) -> Self {
        let more = self.as_ref().is_ok_and(|step| step.more);
        let steps = STEPS.with(|n| {
            n.set(if more { n.get() + 1 } else { 0 });
            n.get()
        });
        assert!(
            steps < MOST_STEPS,
            "stepped collects do not end: {steps} steps in a row"
        );
        self
    }
}

/// The most steps a stepped collect of what `conn` holds now may take, where nothing is written
/// between them: each step that leaves more takes at least one marked or found row for good.
pub async fn most_steps(conn: &mut SqliteConnection) -> usize {
    let mut rows = 0;
    for table in ["fongo_dirty", "fongo_found"] {
        let there: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
        )
        .bind(table)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        if there == 1 {
            let n: i64 = sqlx::query_scalar(AssertSqlSafe(format!("SELECT count(*) FROM {table}")))
                .fetch_one(&mut *conn)
                .await
                .unwrap();
            rows += usize::try_from(n).unwrap();
        }
    }
    rows + 1
}

/// Collects in steps of `rows` until none is left, and asserts that the steps end within
/// [`most_steps`]; how many it took.
pub async fn collect_in_steps(
    replica: &Replica,
    conn: &mut SqliteConnection,
    rows: usize,
) -> usize {
    let most = most_steps(conn).await;
    let mut steps = 1;
    while replica.collect_step(conn, rows).await.unwrap().more {
        steps += 1;
        assert!(
            steps <= most,
            "steps of {rows} rows do not end: {steps} steps"
        );
    }
    steps
}

/// The changes a replica has taken in: `taken`, which the caller keeps as it applies and sends,
/// and whatever its outbox holds now.
pub async fn seen(conn: &mut SqliteConnection, replica: &Replica, taken: &[Change]) -> Vec<Change> {
    let outbox = replica.outbox(conn, u32::MAX).await.unwrap();
    let mut all = taken.to_vec();
    all.extend(outbox.changes);
    all
}

/// Registers, alias groups and the kernel's own tables, which hold at every step.
fn bookkeeping(
    registry: &Registry,
    merge: &Merge,
    kernel: &Kernel,
    seen: &[Change],
) -> Vec<String> {
    let mut wrong = kernel.broken.clone();
    let empty = BTreeMap::new();
    for ((collection, gid), registers) in &kernel.registers {
        match merge.entities.get(gid) {
            Some(e) if e.collection == *collection => {
                // Until a key deriving its gid arrives, the model sets a natural entity's key
                // fields aside while the kernel keeps them; neither shows the entity.
                let mut registers = registers.clone();
                if !e.keyed
                    && let Some(Key::Natural { fields }) = registry
                        .collections()
                        .iter()
                        .find(|c| c.name == *collection)
                        .map(|c| &c.key)
                {
                    registers.retain(|f, _| !fields.contains(f));
                }
                let same = e.registers.len() == registers.len()
                    && e.registers.iter().zip(&registers).all(
                        |((fa, (va, ka)), (fb, (vb, kb)))| {
                            fa == fb && ka == kb && va.total_cmp(vb) == std::cmp::Ordering::Equal
                        },
                    );
                if !same {
                    wrong.push(format!(
                        "{collection} {gid:?} registers differ:\n kernel {registers:?}\n model  {:?}",
                        e.registers
                    ));
                }
            }
            Some(e) => wrong.push(format!(
                "{collection} {gid:?} is in the kernel, the model puts it in {}",
                e.collection
            )),
            None => wrong.push(format!(
                "{collection} {gid:?} has registers the model does not know: {registers:?}"
            )),
        }
    }
    for (gid, e) in &merge.entities {
        if registry
            .collections()
            .iter()
            .all(|c| c.name != e.collection)
        {
            continue;
        }
        let held = kernel
            .registers
            .get(&(e.collection.clone(), *gid))
            .unwrap_or(&empty);
        if held.is_empty() && !e.registers.is_empty() {
            wrong.push(format!(
                "{} {gid:?} has no registers in the kernel, the model has {:?}",
                e.collection, e.registers
            ));
        }
        let canon = kernel.canonical(&e.collection, *gid);
        if canon != e.canonical {
            wrong.push(format!(
                "{} {gid:?} is in the group of {canon:?}, the model says {:?}",
                e.collection, e.canonical
            ));
        }
    }
    for ((collection, gid), canon) in &kernel.canon {
        if !merge
            .entities
            .get(gid)
            .is_some_and(|e| e.collection == *collection)
        {
            wrong.push(format!(
                "{collection} {gid:?} is aliased to {canon:?} but the model does not know it"
            ));
        }
        if kernel.canonical(collection, *canon) != *canon {
            wrong.push(format!(
                "{collection} {gid:?} names {canon:?}, itself aliased"
            ));
        }
        let smallest = kernel
            .canon
            .iter()
            .filter(|((c, _), k)| c == collection && *k == canon)
            .map(|((_, g), _)| *g)
            .min();
        if smallest != Some(*canon) {
            wrong.push(format!(
                "{collection} group {canon:?} is not named by its smallest member"
            ));
        }
    }
    for change in seen {
        if let Value::Text(t) = &change.value
            && t.starts_with("fongo:")
        {
            wrong.push(format!("a stand-in was sent: {change:?}"));
        }
        let identity = registry
            .collections()
            .iter()
            .find(|c| c.name == change.collection)
            .is_some_and(|c| c.identity.iter().flatten().any(|f| *f == change.field));
        let negative = match change.value {
            Value::Int(v) => v < 0,
            Value::Real(v) => v < 0.0,
            _ => false,
        };
        if identity && negative {
            wrong.push(format!("a stand-in was sent: {change:?}"));
        }
    }
    wrong
}

/// Every minted row the kernel names exists, under the canonical gid of its group.
async fn tables(conn: &mut SqliteConnection, replica: &Replica, kernel: &Kernel) -> Vec<String> {
    let mut wrong = Vec::new();
    for (collection, key, gid) in &kernel.ids {
        let Some(c) = replica
            .registry()
            .collections()
            .iter()
            .find(|c| c.name == *collection)
        else {
            continue;
        };
        let Key::Minted { column } = &c.key else {
            continue;
        };
        let sql = format!(
            "SELECT 1 FROM {} WHERE {} = json_extract(?1, '$[0]')",
            quoted(&c.table),
            quoted(column)
        );
        let uncollected = kernel.dirty.contains(&(collection.clone(), key.clone()));
        if !uncollected
            && rows(conn, &sql, &[Value::Text(key.clone())])
                .await
                .is_empty()
        {
            wrong.push(format!("{collection} id {key} names no row"));
        }
        // A row a merge gave up stands for the member it held until it goes.
        let leftover = kernel.leftover.contains(&(collection.clone(), key.clone()));
        if !leftover && kernel.canonical(collection, *gid) != *gid {
            wrong.push(format!("{collection} id {key} maps to a non-canonical gid"));
        }
    }
    wrong
}

/// The fields the application kept as its own, by collection, canonical gid and field.
pub fn pinned(kernel: &Kernel) -> BTreeSet<(String, Gid, String)> {
    let mut out = BTreeSet::new();
    for (collection, key, field) in &kernel.pinned {
        if let Some(((_, gid), _)) = kernel
            .keys
            .iter()
            .find(|((c, _), k)| c == collection && *k == key)
        {
            out.insert((collection.clone(), *gid, field.clone()));
        }
    }
    out
}

/// Compares rows, leaving out the entities and fields `skip` names.
fn rows_differ(
    expected: &View,
    actual: &View,
    skip_entity: impl Fn(&str, Gid) -> bool,
    skip_field: impl Fn(&str, Gid, &str) -> bool,
) -> Vec<String> {
    let mut wrong = Vec::new();
    let names: BTreeSet<&String> = expected
        .collections
        .keys()
        .chain(actual.collections.keys())
        .collect();
    let same = |a: &Value, b: &Value| a.total_cmp(b) == std::cmp::Ordering::Equal;
    for name in names {
        let gids: BTreeSet<&Gid> = expected
            .rows(name)
            .chain(actual.rows(name))
            .map(|(g, _)| g)
            .collect();
        for gid in gids {
            if skip_entity(name, *gid) {
                continue;
            }
            match (expected.row(name, *gid), actual.row(name, *gid)) {
                (Some(m), Some(k)) => {
                    for (field, value) in m {
                        if skip_field(name, *gid, field) {
                            continue;
                        }
                        let held = k.get(field).unwrap_or(&Value::Null);
                        if !same(value, held) {
                            wrong.push(format!(
                                "{name} {gid:?}.{field}: kernel {held:?}, model {value:?}"
                            ));
                        }
                    }
                }
                (Some(m), None) => {
                    wrong.push(format!("{name} {gid:?} has no row, the model shows {m:?}"))
                }
                (None, Some(k)) => wrong.push(format!(
                    "{name} {gid:?} has a row the model does not: {k:?}"
                )),
                (None, None) => {}
            }
        }
    }
    wrong
}

fn verdict(wrong: Vec<String>, what: &str) -> Result<(), String> {
    if wrong.is_empty() {
        Ok(())
    } else {
        Err(format!("{what}:\n{}", wrong.join("\n")))
    }
}

/// What must hold after any apply or collect.
pub async fn midway(
    conn: &mut SqliteConnection,
    replica: &Replica,
    taken: &[Change],
) -> Result<(), String> {
    midway_answering(conn, replica, taken).await.map(|_| ())
}

/// [`midway`], returning the changes the replica has taken in and what it answers of who made
/// each live group and wrote each field.
pub async fn midway_answering(
    conn: &mut SqliteConnection,
    replica: &Replica,
    taken: &[Change],
) -> Result<(Vec<Change>, Origins), String> {
    let seen = seen(conn, replica, taken).await;
    let registry = replica.registry();
    let schema = registry.model_schema();
    let merge = model::merge(&schema, &seen);
    let expected = model::view(&schema, &seen);
    let kernel = read(conn, replica).await;
    let mut wrong = bookkeeping(registry, &merge, &kernel, &seen);
    wrong.extend(tables(conn, replica, &kernel).await);
    wrong.extend(gids_differ(conn, replica).await);
    let pinned = pinned(&kernel);
    wrong.extend(rows_differ(
        &expected,
        &kernel.view,
        |c, g| {
            let at = (c.to_string(), g);
            kernel.pending.contains(&at) || kernel.uncollected.contains(&at)
        },
        |c, g, f| pinned.contains(&(c.to_string(), g, f.to_string())),
    ));
    let (differ, answered) = origins_differ(conn, replica, &merge, &kernel).await;
    wrong.extend(differ);
    wrong.extend(merged_differ(conn, replica, &merge, &expected).await);
    if !wrong.is_empty() {
        wrong.push(context(&merge, &kernel));
    }
    verdict(wrong, "the replica departs from the model").map(|()| (seen, answered))
}

/// Where [`Replica::merged`] of a live group, asked by each member, differs from the model's
/// row, which shows a reference as the canonical gid of its group and as `Null` while that
/// group has no row. A natural key's fields are left out: the row shows the key its entity
/// derives from, `merged` the field's latest value.
async fn merged_differ(
    conn: &mut SqliteConnection,
    replica: &Replica,
    merge: &Merge,
    expected: &View,
) -> Vec<String> {
    let mut wrong = Vec::new();
    for (gid, entity) in &merge.entities {
        let Some(row) = expected.row(&entity.collection, entity.canonical) else {
            continue;
        };
        let merged = replica
            .merged(conn, &entity.collection, *gid)
            .await
            .unwrap();
        let keyed: Vec<&String> = match replica
            .registry()
            .collections()
            .iter()
            .find(|c| c.name == entity.collection)
            .map(|c| &c.key)
        {
            Some(Key::Natural { fields }) => fields.iter().collect(),
            _ => Vec::new(),
        };
        for (field, value) in row.iter().filter(|(f, _)| !keyed.contains(f)) {
            let shown = match merged.get(field).unwrap_or(&Value::Null) {
                Value::Ref(r) => match merge.entities.get(r) {
                    Some(e) if expected.row(&e.collection, e.canonical).is_some() => {
                        Value::Ref(e.canonical)
                    }
                    _ => Value::Null,
                },
                v => v.clone(),
            };
            if shown.total_cmp(value) != std::cmp::Ordering::Equal {
                wrong.push(format!(
                    "{} {gid:?} (group {:?}) {field}: merged shows {shown:?}, the model's row {value:?}",
                    entity.collection, entity.canonical
                ));
            }
        }
    }
    wrong
}

/// `view` without the values of `fields`, by collection, canonical gid and field.
pub fn without(view: &mut View, fields: &BTreeSet<(String, Gid, String)>) {
    for (collection, gid, field) in fields {
        if let Some(row) = view
            .collections
            .get_mut(collection)
            .and_then(|rows| rows.get_mut(gid))
        {
            row.remove(field);
        }
    }
}

/// Where [`Replica::gids_of`] of every row of a minted collection, last first, an id no row
/// holds and one id again, differs from [`Replica::gid_of`] of each; and where
/// [`Replica::gids_in`] of a collection lists other keys than the kernel maps, or answers for one
/// otherwise than [`Replica::gid_for_key`].
async fn gids_differ(conn: &mut SqliteConnection, replica: &Replica) -> Vec<String> {
    let mut wrong = Vec::new();
    for c in replica.registry().collections() {
        let listed = replica.gids_in(conn, &c.name).await.unwrap();
        let mapped: Vec<String> =
            sqlx::query_scalar("SELECT key FROM fongo_ids WHERE collection = ?1 ORDER BY key")
                .bind(&c.name)
                .fetch_all(&mut *conn)
                .await
                .unwrap();
        let keys: Vec<&String> = listed.iter().map(|(k, _)| k).collect();
        if keys != mapped.iter().collect::<Vec<_>>() {
            wrong.push(format!(
                "{}: gids_in lists {keys:?}, the kernel maps {mapped:?}",
                c.name
            ));
        }
        for (key, gid) in &listed {
            let one = replica.gid_for_key(conn, &c.name, key).await.unwrap();
            if one != Some(*gid) {
                wrong.push(format!(
                    "{} key {key}: gids_in answers {gid:?}, gid_for_key {one:?}",
                    c.name
                ));
            }
        }
        let Key::Minted { column } = &c.key else {
            continue;
        };
        let mut ids: Vec<i64> = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT {} FROM {} ORDER BY 1 DESC",
            quoted(column),
            quoted(&c.table)
        )))
        .fetch_all(&mut *conn)
        .await
        .unwrap();
        ids.push(ids.first().map_or(1, |top| top.wrapping_add(1)));
        ids.push(ids[0]);
        let batch = replica.gids_of(conn, &c.name, &ids).await.unwrap();
        for (id, gid) in ids.iter().zip(batch) {
            let one = replica.gid_of(conn, &c.name, *id).await.unwrap();
            if gid != one {
                wrong.push(format!(
                    "{} row {id}: gids_of answers {gid:?}, gid_of {one:?}",
                    c.name
                ));
            }
        }
    }
    wrong
}

/// The groups and what waits, to read a failure by.
fn context(merge: &Merge, kernel: &Kernel) -> String {
    let mut out =
        vec!["-- model entities (gid collection canonical keyed live registers):".to_string()];
    for (gid, e) in &merge.entities {
        out.push(format!(
            "{gid:?} {} {:?} {} {} {:?}",
            e.collection, e.canonical, e.keyed, e.live, e.registers
        ));
    }
    out.push(format!("-- kernel pending: {:?}", kernel.pending));
    out.push(format!("-- kernel keys: {:?}", kernel.keys));
    out.push(format!("-- kernel pinned: {:?}", kernel.pinned));
    out.join("\n")
}

/// What must hold once nothing waits: the rows are the model's view, and no two rows share an
/// identity.
pub async fn settled(
    conn: &mut SqliteConnection,
    replica: &Replica,
    taken: &[Change],
) -> Result<(), String> {
    settling(conn, replica, taken, false).await
}

/// [`settled`], but for each row that waits with what was kept in it, as [`waiting_with_kept`] finds
/// it: it may be left over, and its entity waiting. The row that stays is still the model's.
pub async fn settled_but_for_kept(
    conn: &mut SqliteConnection,
    replica: &Replica,
    taken: &[Change],
) -> Result<(), String> {
    settling(conn, replica, taken, true).await
}

/// The rows a merge gave up that wait, reported, as one of their fields was kept as this replica's
/// own with a value the row that stays does not show: by collection and key, with the canonical gid.
async fn waiting_with_kept(
    conn: &mut SqliteConnection,
    replica: &Replica,
    kernel: &Kernel,
) -> BTreeMap<(String, String), Gid> {
    let mut out = BTreeMap::new();
    for (collection, key, field) in &kernel.pinned {
        let at = (collection.clone(), key.clone());
        let Some((_, _, gid)) = kernel
            .ids
            .iter()
            .find(|(c, k, _)| c == collection && k == key)
        else {
            continue;
        };
        let entity = (collection.clone(), kernel.canonical(collection, *gid));
        let Some(stays) = kernel.keys.get(&entity) else {
            continue;
        };
        if !kernel.leftover.contains(&at) || !kernel.pending.contains(&entity) {
            continue;
        }
        let c = replica
            .registry()
            .collections()
            .iter()
            .find(|c| c.name == *collection)
            .expect("a registered collection");
        let keys: Vec<String> = key_columns(c).iter().map(|k| quoted(k)).collect();
        let sql = format!(
            "SELECT {} FROM {} WHERE json_array({}) = ?1",
            quoted(field),
            quoted(&c.table),
            keys.join(", ")
        );
        let kept = rows(conn, &sql, &[Value::Text(key.clone())]).await;
        let shown = rows(conn, &sql, &[Value::Text(stays.clone())]).await;
        if let ([kept], [shown]) = (&kept[..], &shown[..])
            && kept[0].total_cmp(&shown[0]) != std::cmp::Ordering::Equal
        {
            out.insert(at, entity.1);
        }
    }
    out
}

async fn settling(
    conn: &mut SqliteConnection,
    replica: &Replica,
    taken: &[Change],
    but_for_kept: bool,
) -> Result<(), String> {
    let seen = seen(conn, replica, taken).await;
    let registry = replica.registry();
    let schema = registry.model_schema();
    let merge = model::merge(&schema, &seen);
    let expected = model::view(&schema, &seen);
    let kernel = read(conn, replica).await;
    let mut wrong = bookkeeping(registry, &merge, &kernel, &seen);
    wrong.extend(tables(conn, replica, &kernel).await);
    let kept = if but_for_kept {
        waiting_with_kept(conn, replica, &kernel).await
    } else {
        BTreeMap::new()
    };
    let (mut waiting, mut leftover) = (kernel.pending.clone(), kernel.leftover.clone());
    for (at, gid) in &kept {
        waiting.remove(&(at.0.clone(), *gid));
        leftover.remove(at);
    }
    for (what, left) in [
        ("waiting", format!("{waiting:?}")),
        ("left over", format!("{leftover:?}")),
        ("not collected", format!("{:?}", kernel.dirty)),
    ] {
        if left != "{}" {
            wrong.push(format!("{what}: {left}"));
        }
    }
    let pinned = pinned(&kernel);
    wrong.extend(rows_differ(
        &expected,
        &kernel.view,
        |_, _| false,
        |c, g, f| pinned.contains(&(c.to_string(), g, f.to_string())),
    ));
    for (collection, a, b) in model::unmerged_identities(&schema, &expected) {
        wrong.push(format!("{collection} {a:?} and {b:?} share an identity"));
    }
    wrong.extend(origins_differ(conn, replica, &merge, &kernel).await.0);
    if !wrong.is_empty() {
        wrong.push(context(&merge, &kernel));
    }
    verdict(wrong, "the settled replica is not the model's view")
}

/// Which replica made each live group of `merge` and wrote each field its row shows, by the
/// definitions `Replica::made` and `Replica::written_here` document, read off the model.
pub fn origins(registry: &Registry, merge: &Merge, node: Option<Gid>) -> Origins {
    let schema = registry.model_schema();
    let mut live: BTreeMap<(String, Gid), Vec<Gid>> = BTreeMap::new();
    for (gid, e) in &merge.entities {
        if e.live && schema.collection(&e.collection).is_some() {
            live.entry((e.collection.clone(), e.canonical))
                .or_default()
                .push(*gid);
        }
    }
    let mine = |clock: &Hlc| Some(clock.node) == node;
    let mut out = Origins::new();
    for ((collection, canonical), members) in live {
        let c = schema
            .collection(&collection)
            .expect("a registered collection");
        let register = |m: &Gid, f: &str| merge.entities[m].registers.get(f).cloned();
        let mut made: Option<Hlc> = None;
        let mut whole = true;
        for m in &members {
            match register(m, DELETED) {
                Some((Value::Int(0), k)) => made = Some(made.map_or(k, |f| f.min(k))),
                _ => whole = false,
            }
        }
        let made = match made.filter(|_| whole) {
            Some(k) if k.wall_ms == 0 => Made::Adopted,
            Some(k) if mine(&k) => Made::Here,
            _ => Made::Elsewhere,
        };
        let mut clocks: BTreeMap<&str, Option<Hlc>> = BTreeMap::new();
        for f in &c.fields {
            let set = c.together.iter().find(|s| s.contains(&f.name));
            let clock = match set {
                Some(set) => members
                    .iter()
                    .flat_map(|m| set.iter().filter_map(move |g| register(m, g)))
                    .map(|(_, k)| k)
                    .max(),
                None => {
                    let mut best: Option<(Value, Hlc)> = None;
                    for m in &members {
                        if let Some((v, k)) = register(m, &f.name)
                            && wins(f.strategy, best.as_ref().map(|(v, k)| (v, k)), &v, &k)
                        {
                            best = Some((v, k));
                        }
                    }
                    best.map(|(_, k)| k)
                }
            };
            clocks.insert(&f.name, clock);
        }
        let mut fields = BTreeMap::new();
        for list in lists(c.fields.iter().map(|f| f.name.as_str()).collect()) {
            let latest = list.iter().filter_map(|f| clocks[f]).max();
            fields.insert(list.join("+"), latest.map(|k| mine(&k)));
        }
        let largest = *members.iter().max().expect("a live group has a member");
        out.insert((collection, canonical), (made, fields, largest));
    }
    out
}

/// The lists of fields `written_here` is asked about: each field alone, every two neighbours, and
/// all of them in order and reversed, written joined by `+`.
fn lists(fields: Vec<&str>) -> Vec<Vec<&str>> {
    let mut out: Vec<Vec<&str>> = fields.iter().map(|f| vec![*f]).collect();
    out.extend(fields.windows(2).map(<[&str]>::to_vec));
    let mut reversed = fields.clone();
    reversed.reverse();
    out.extend([fields, reversed]);
    out.dedup();
    out
}

/// For each live group by collection and canonical gid: who made it, whether this replica made
/// the latest write among each list of fields `lists` names, keyed by the list joined with `+`,
/// and its largest live member, which must answer for the group too.
pub type Origins = BTreeMap<(String, Gid), (Made, BTreeMap<String, Option<bool>>, Gid)>;

/// What `Replica::made` and `Replica::written_here` answer of every live group, by canonical gid
/// and by its largest live member, asked once where they are one.
pub async fn answers(
    conn: &mut SqliteConnection,
    replica: &Replica,
    expected: &Origins,
) -> Origins {
    let mut out = Origins::new();
    for ((collection, canonical), (_, fields, largest)) in expected {
        let mut gids = vec![*canonical];
        if largest != canonical {
            gids.push(*largest);
        }
        for gid in gids {
            let made = replica.made(conn, collection, gid).await.unwrap();
            let mut written = BTreeMap::new();
            for list in fields.keys() {
                let names: Vec<&str> = list.split('+').collect();
                let here = replica
                    .written_here(conn, collection, gid, &names)
                    .await
                    .unwrap();
                written.insert(list.clone(), here);
            }
            let Some(made) = made else {
                continue;
            };
            let at = (collection.clone(), gid);
            out.insert(at, (made, written, *largest));
        }
    }
    out
}

async fn origins_differ(
    conn: &mut SqliteConnection,
    replica: &Replica,
    merge: &Merge,
    kernel: &Kernel,
) -> (Vec<String>, Origins) {
    let expected = origins(replica.registry(), merge, kernel.node);
    let actual = answers(conn, replica, &expected).await;
    let mut wrong = Vec::new();
    for ((collection, canonical), (made, fields, largest)) in &expected {
        for gid in [*canonical, *largest] {
            match actual.get(&(collection.clone(), gid)) {
                Some((m, f, _)) if m == made && f == fields => {}
                Some((m, f, _)) => wrong.push(format!(
                    "{collection} {gid:?} (group {canonical:?}): made {m:?}, written here {f:?}; \
                     the model says {made:?}, {fields:?}"
                )),
                None => wrong.push(format!(
                    "{collection} {gid:?} (group {canonical:?}) has no maker; the model says {made:?}"
                )),
            }
        }
    }
    (wrong, actual)
}
