//! Reals in natural keys. The kernel keys a row by the text SQLite 3.54.1 writes for its key's
//! values, made and read without the SQLite linked; the capture triggers write it with the SQLite
//! linked. The SQLite this workspace bundles, 3.54.1, writes that text, and these tests run whole
//! under it. Where the SQLite linked writes a real otherwise, as SQLite 3.46 does (15 significant
//! digits), a store keyed by reals is refused: `the_refusals_hold_under_fifteen_digits` checks
//! that with connections made to write reals so, and `make test-sqlite` with such a release, under
//! which every test here checks only the refusal.

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use fongo_sync_sqlite::core::{Change, Gid, Value};
use fongo_sync_sqlite::{Collection, Error, Registry, Replica, Resume, Unsent};
use sqlx::{AssertSqlSafe, SqliteConnection};
use support::settings;
use support::world::{World, pass_under_fifteen_digits};

const POINTS: &str = "CREATE TABLE p (x REAL NOT NULL PRIMARY KEY, label TEXT)";

/// What a build before this one leaves besides what it holds: the kernel's tables at its layout,
/// 6, which the next install of this one upgrades.
const EARLIER_LAYOUT: &str = "UPDATE fongo_meta SET value = 6 WHERE key = 'layout';";

fn points() -> Registry {
    Registry::new(vec![
        Collection::natural("p", "p", &["x"])
            .field("x")
            .field("label"),
    ])
    .unwrap()
}

/// Whether the SQLite linked writes a real in JSON as SQLite 3.54.1 does.
async fn alike(conn: &mut SqliteConnection) -> bool {
    let text: String = sqlx::query_scalar("SELECT json_array(0.1 + 0.2)")
        .fetch_one(conn)
        .await
        .unwrap();
    text == "[0.30000000000000004]"
}

async fn run(conn: &mut SqliteConnection, sql: &str) {
    sqlx::query(AssertSqlSafe(sql))
        .execute(conn)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn lines(conn: &mut SqliteConnection, sql: &str) -> Vec<String> {
    sqlx::query_scalar(AssertSqlSafe(sql))
        .fetch_all(conn)
        .await
        .unwrap()
}

async fn kernel_objects(conn: &mut SqliteConnection) -> Vec<String> {
    lines(
        conn,
        "SELECT name FROM sqlite_master WHERE name LIKE 'fongo!_%' ESCAPE '!'",
    )
    .await
}

fn refused_for(result: Result<impl std::fmt::Debug, Error>, collection: &str) {
    match result {
        Err(e @ Error::RealKeys { .. }) => {
            let Error::RealKeys {
                collection: c,
                release,
            } = &e
            else {
                unreachable!()
            };
            assert_eq!(c, collection);
            assert!(release.starts_with("3."), "{release}");
            assert!(
                e.to_string().ends_with("link SQLite 3.54.1 or later"),
                "{e}"
            );
        }
        other => panic!("expected the refusal of reals in keys, got {other:?}"),
    }
}

/// A device: its connection and replica.
struct Device {
    conn: SqliteConnection,
    replica: Replica,
}

impl Device {
    async fn new(world: &World, n: u64) -> Device {
        let mut conn = world.connect(n).await;
        run(&mut conn, POINTS).await;
        let replica = Replica::new(points());
        replica.install(&mut conn).await.unwrap();
        Device { conn, replica }
    }

    /// Collects and returns what it sends.
    async fn push(&mut self) -> Vec<Change> {
        self.replica.collect(&mut self.conn).await.unwrap();
        let outbox = self.replica.outbox(&mut self.conn, u32::MAX).await.unwrap();
        self.replica
            .acknowledge(&mut self.conn, outbox.through, &outbox.changes)
            .await
            .unwrap();
        outbox.changes
    }

    async fn take(&mut self, changes: &[Change]) {
        self.replica.apply(&mut self.conn, changes).await.unwrap();
    }

    /// Each row, as its label and its key.
    async fn rows(&mut self) -> Vec<String> {
        lines(
            &mut self.conn,
            "SELECT label || json_array(x) FROM p ORDER BY x, label",
        )
        .await
    }

    /// The labels of the rows, in the order of their keys.
    async fn labels(&mut self) -> Vec<String> {
        lines(&mut self.conn, "SELECT label FROM p ORDER BY x").await
    }

    /// Whether the kernel holds a record for each row, under the row's key, and for no other.
    async fn recorded_as_rows(&mut self) -> bool {
        let keys = lines(
            &mut self.conn,
            "SELECT key FROM fongo_ids WHERE collection = 'p' ORDER BY key",
        )
        .await;
        keys == lines(&mut self.conn, "SELECT json_array(x) FROM p ORDER BY 1").await
    }
}

/// Two devices that exchange everything until neither sends more.
async fn settle(a: &mut Device, b: &mut Device) {
    for _ in 0..10 {
        let from_a = a.push().await;
        b.take(&from_a).await;
        let from_b = b.push().await;
        a.take(&from_b).await;
        if from_a.is_empty() && from_b.is_empty() {
            return;
        }
    }
    panic!("the devices never stopped sending");
}

#[tokio::test]
async fn a_key_column_of_real_affinity_installs_only_under_a_sqlite_writing_reals_as_the_kernel() {
    for (declared, after) in [
        ("REAL", ""),
        ("DOUBLE PRECISION", ""),
        ("FLOAT", ""),
        ("REAL", " STRICT"),
    ] {
        let mut conn = World::new(1).connect(0).await;
        run(
            &mut conn,
            &format!("CREATE TABLE p (x {declared} NOT NULL PRIMARY KEY, label TEXT){after}"),
        )
        .await;
        let result = Replica::new(points()).install(&mut conn).await;
        if alike(&mut conn).await {
            result.unwrap();
        } else {
            refused_for(result, "p");
            assert_eq!(kernel_objects(&mut conn).await, Vec::<String>::new());
        }
    }
}

/// Under a SQLite that writes a real with fifteen digits, an install, a collect, an apply and
/// their steps refuse where they meet one in a key, and change nothing.
#[test]
fn the_refusals_hold_under_fifteen_digits() {
    pass_under_fifteen_digits(&[
        "connections_made_to_write_fifteen_digits_do",
        "a_key_column_of_real_affinity_installs_only_under_a_sqlite_writing_reals_as_the_kernel",
        "a_real_met_in_a_key_of_another_affinity_is_refused_under_a_sqlite_writing_reals_otherwise",
        "a_change_keyed_by_a_real_is_applied_only_under_a_sqlite_writing_reals_as_the_kernel",
        "steps_meeting_a_real_in_a_key_are_refused_under_a_sqlite_writing_reals_otherwise",
    ]);
}

/// The tests above take the way of a refusal only where a connection writes fifteen digits.
#[tokio::test]
async fn connections_made_to_write_fifteen_digits_do() {
    let mut conn = World::new(3).connect(0).await;
    let asked = std::env::var_os("FONGO_FIFTEEN_DIGITS").is_some();
    let written = lines(
        &mut conn,
        "SELECT json_array(0.1 + 0.2, 1, 'a\"', NULL, 2.0)",
    )
    .await;
    if asked {
        assert_eq!(written, [r#"[0.3,1,"a\"",null,2.0]"#]);
    } else {
        let whole = if alike(&mut conn).await {
            "0.30000000000000004"
        } else {
            "0.3"
        };
        assert_eq!(written, [format!(r#"[{whole},1,"a\"",null,2.0]"#)]);
    }
}

/// A key column of another affinity may come to hold a real: a call that meets one refuses,
/// changing nothing, under a SQLite that writes reals otherwise.
#[tokio::test]
async fn a_real_met_in_a_key_of_another_affinity_is_refused_under_a_sqlite_writing_reals_otherwise()
{
    let mut conn = World::new(2).connect(0).await;
    run(
        &mut conn,
        "CREATE TABLE q (x NUMERIC NOT NULL PRIMARY KEY, label TEXT)",
    )
    .await;
    let registry = Registry::new(vec![
        Collection::natural("q", "q", &["x"])
            .field("x")
            .field("label"),
    ])
    .unwrap();
    let replica = Replica::new(registry);
    replica.install(&mut conn).await.unwrap();
    run(
        &mut conn,
        "INSERT INTO q VALUES (1, 'one'), (0.1 + 0.2, 'b')",
    )
    .await;
    let collected = replica.collect(&mut conn).await;
    if alike(&mut conn).await {
        collected.unwrap();
        let outbox = replica.outbox(&mut conn, u32::MAX).await.unwrap();
        assert!(!outbox.changes.is_empty());
    } else {
        refused_for(collected, "q");
        assert_eq!(
            lines(&mut conn, "SELECT key FROM fongo_dirty ORDER BY key").await,
            ["[0.3]", "[1]"]
        );
        let outbox = replica.outbox(&mut conn, u32::MAX).await.unwrap();
        assert!(outbox.changes.is_empty());
    }
}

/// A change from elsewhere that makes a row keyed by a real is refused, changing nothing, under a
/// SQLite writing reals otherwise; under one writing them as the kernel, the row is made at its
/// own key.
#[tokio::test]
async fn a_change_keyed_by_a_real_is_applied_only_under_a_sqlite_writing_reals_as_the_kernel() {
    arriving_real_key(Value::Real(0.1 + 0.2), "[0.30000000000000004]").await;
    // NUMERIC affinity converts this text only when SQLite stores the row. The
    // real-key check must cover that conversion before committing the apply.
    arriving_real_key(Value::Text("0.5".into()), "[0.5]").await;
}

async fn arriving_real_key(x: Value, key: &str) {
    use fongo_sync_sqlite::core::{DELETED, Hlc};
    let mut conn = World::new(5).connect(0).await;
    run(
        &mut conn,
        "CREATE TABLE q (x NUMERIC NOT NULL PRIMARY KEY, label TEXT)",
    )
    .await;
    let replica = Replica::new(
        Registry::new(vec![
            Collection::natural("q", "q", &["x"])
                .field("x")
                .field("label"),
        ])
        .unwrap(),
    );
    replica.install(&mut conn).await.unwrap();
    let gid = Gid::derive("q", std::slice::from_ref(&x));
    let clock = Hlc {
        wall_ms: 1_700_000_000_000,
        counter: 0,
        node: Gid::derive("node", &[]),
    };
    let changes: Vec<Change> = [
        (DELETED, Value::Int(0)),
        ("x", x),
        ("label", Value::Text("b".into())),
    ]
    .into_iter()
    .map(|(field, value)| Change {
        collection: "q".into(),
        gid,
        field: field.into(),
        value,
        clock,
    })
    .collect();
    let applied = replica.apply(&mut conn, &changes).await;
    if alike(&mut conn).await {
        applied.unwrap();
        assert_eq!(
            lines(&mut conn, "SELECT label || json_array(x) FROM q").await,
            [format!("b{key}")]
        );
        assert_eq!(
            replica
                .key_for_gid(&mut conn, "q", gid)
                .await
                .unwrap()
                .as_deref(),
            Some(key)
        );
    } else {
        refused_for(applied, "q");
        assert_eq!(
            lines(&mut conn, "SELECT label FROM q").await,
            Vec::<String>::new()
        );
        assert_eq!(
            lines(&mut conn, "SELECT key FROM fongo_ids").await,
            Vec::<String>::new()
        );
    }
}

/// A first install in steps, and a step adopting rows a first install found, refuse where they
/// meet a real in a natural key, changing nothing, under a SQLite writing reals otherwise, as a
/// whole install and a collect do; two rows that SQLite writes alike are refused as one.
#[tokio::test]
async fn steps_meeting_a_real_in_a_key_are_refused_under_a_sqlite_writing_reals_otherwise() {
    let registry = || {
        Registry::new(vec![
            Collection::natural("q", "q", &["x"])
                .field("x")
                .field("label"),
        ])
        .unwrap()
    };
    let table = "CREATE TABLE q (x NUMERIC NOT NULL PRIMARY KEY, label TEXT)";
    for (n, rows) in [
        "(-1, 'neg'), (0.1 + 0.2, 'pt')",
        "(-1, 'neg'), (0.1 + 0.2, 'pt'), (0.3, 'three')",
    ]
    .into_iter()
    .enumerate()
    {
        let mut conn = World::new(16).connect(n as u64).await;
        run(&mut conn, table).await;
        run(&mut conn, &format!("INSERT INTO q VALUES {rows}")).await;
        let replica = Replica::new(registry());
        let stepped = replica.install_step(&mut conn, 1).await;
        if alike(&mut conn).await {
            stepped.unwrap();
            while replica.collect_step(&mut conn, 1).await.unwrap().more {}
        } else {
            refused_for(stepped, "q");
            assert_eq!(kernel_objects(&mut conn).await, Vec::<String>::new());
        }
    }
    let mut conn = World::new(16).connect(2).await;
    if alike(&mut conn).await {
        return;
    }
    run(&mut conn, table).await;
    run(
        &mut conn,
        "INSERT INTO q VALUES (-1, 'neg'), (2, 'two'), (3, 'three')",
    )
    .await;
    let replica = Replica::new(registry());
    replica.install_step(&mut conn, 1).await.unwrap();
    // What a build before this one, under that SQLite, would have recorded for a row it found
    // holding a real.
    run(
        &mut conn,
        "UPDATE fongo_found SET key = '[2.5]' WHERE key = '[2]'",
    )
    .await;
    let found = lines(&mut conn, "SELECT key FROM fongo_found ORDER BY key").await;
    refused_for(replica.collect_step(&mut conn, 1).await, "q");
    refused_for(replica.collect(&mut conn).await, "q");
    assert_eq!(
        lines(&mut conn, "SELECT key FROM fongo_found ORDER BY key").await,
        found
    );
}

/// Reals that fifteen digits do not hold, and two that fifteen digits write alike, each keep a
/// row of their own: sent, found by their own keys and edited there.
#[tokio::test]
async fn rows_keyed_by_reals_are_sent_found_and_edited_as_themselves() {
    let world = World::new(3);
    let mut probe = world.connect(9).await;
    if !alike(&mut probe).await {
        run(&mut probe, POINTS).await;
        refused_for(Replica::new(points()).install(&mut probe).await, "p");
        return;
    }
    let (mut u, mut v) = (Device::new(&world, 0).await, Device::new(&world, 1).await);
    run(&mut u.conn, "CREATE TABLE json_each (value TEXT)").await;
    run(&mut u.conn, "CREATE TEMP TABLE json_each (value TEXT)").await;
    run(
        &mut u.conn,
        "INSERT INTO p VALUES (0.1 + 0.2, 'a'), (0.3, 'b'), (1.0 / 3, 'c'), (1e15 + 0.5, 'd'),
             (1e15, 'e'), (999999999999999.9, 'f'), (1.7976931348623157e308, 'g'),
             (4.9406564584124654e-324, 'h'), (-0.0, 'i'), (1e22, 'j')",
    )
    .await;
    settle(&mut u, &mut v).await;
    assert_eq!(u.rows().await, v.rows().await);
    run(&mut v.conn, "UPDATE p SET label = label || '!'").await;
    run(&mut v.conn, "DELETE FROM p WHERE label IN ('b!', 'e!')").await;
    settle(&mut u, &mut v).await;
    assert_eq!(u.rows().await, v.rows().await);
    assert_eq!(
        u.labels().await,
        ["i!", "h!", "a!", "c!", "f!", "d!", "j!", "g!"]
    );
    assert!(u.recorded_as_rows().await && v.recorded_as_rows().await);
}

/// A store a SQLite writing 15 digits of a real kept, as SQLite 3.46 does: what the kernel holds
/// for each row and what the triggers marked is held under the 15 digits, so two rows those write
/// alike share one record and one mark. The next install under a SQLite writing reals as the
/// kernel moves each record to the row it stands for, makes the other row of the pair a row of its
/// own, and marks every row a mark may stand for: no row is lost, and no edit goes to another.
#[tokio::test]
async fn records_and_marks_held_under_fifteen_digits_move_to_the_rows_they_stand_for() {
    let world = World::new(4);
    let mut probe = world.connect(9).await;
    if !alike(&mut probe).await {
        return;
    }
    let (mut u, mut v) = (Device::new(&world, 0).await, Device::new(&world, 1).await);
    run(
        &mut u.conn,
        "INSERT INTO p VALUES (0.1 + 0.2, 'a'), (0.3, 'b'), (1.0 / 3, 'c'), (1e15 + 0.5, 'd'),
             (1e15, 'e'), (2.0 / 3, 'f'), (0.5, 'g')",
    )
    .await;
    settle(&mut u, &mut v).await;
    run(&mut u.conn, "UPDATE p SET label = 'a2' WHERE label = 'a'").await;
    run(&mut u.conn, "UPDATE p SET label = 'e2' WHERE label = 'e'").await;
    run(&mut u.conn, "DELETE FROM p WHERE label = 'c'").await;
    run(&mut u.conn, "UPDATE p SET x = 7.5 WHERE label = 'f'").await;
    run(&mut u.conn, "INSERT INTO p VALUES (0.1 + 0.7, 'h')").await;
    // What a SQLite writing 15 digits would hold: one record and one mark for two rows whose
    // keys those digits write alike, the one first in order kept.
    let fifteen = fifteen("key");
    run(
        &mut u.conn,
        &format!(
            "UPDATE OR IGNORE fongo_ids SET key = {fifteen} WHERE collection = 'p';
             DELETE FROM fongo_ids WHERE collection = 'p' AND key <> {fifteen};
             CREATE TEMP TABLE m AS SELECT collection, {fifteen} AS key, max(at) AS at,
                 max(gone) AS gone, max(seq) AS seq
               FROM fongo_dirty WHERE collection = 'p' GROUP BY 1, 2;
             DELETE FROM fongo_dirty WHERE collection = 'p';
             INSERT INTO fongo_dirty (collection, key, at, gone, seq)
               SELECT collection, key, at, gone, seq FROM m;
             DROP TABLE m;
             {EARLIER_LAYOUT}"
        ),
    )
    .await;
    assert!(
        lines(&mut u.conn, "SELECT key FROM fongo_ids")
            .await
            .contains(&"[0.3]".to_string())
    );
    u.replica.install(&mut u.conn).await.unwrap();
    settle(&mut u, &mut v).await;
    assert_eq!(u.rows().await, v.rows().await);
    assert_eq!(u.labels().await, ["b", "a2", "g", "h", "f", "e2", "d"]);
    assert!(u.recorded_as_rows().await && v.recorded_as_rows().await);
}

/// A mark another SQLite wrote under fifteen digits stays unread while a program whose registry
/// lacks its collection collects, for the program that has it.
#[tokio::test]
async fn a_mark_held_under_fifteen_digits_outlives_a_collect_by_a_registry_lacking_its_collection()
{
    let world = World::new(5);
    let mut u = Device::new(&world, 0).await;
    if !alike(&mut u.conn).await {
        return;
    }
    let other = Replica::new(
        Registry::new(vec![Collection::minted("o", "o", "id").field("name")]).unwrap(),
    );
    let both = Registry::new(vec![
        points().collections()[0].clone(),
        other.registry().collections()[0].clone(),
    ])
    .unwrap();
    u.replica = Replica::new(both);
    run(
        &mut u.conn,
        "CREATE TABLE o (id INTEGER PRIMARY KEY, name TEXT)",
    )
    .await;
    u.replica.install(&mut u.conn).await.unwrap();
    run(&mut u.conn, "INSERT INTO p VALUES (0.1 + 0.2, 'a')").await;
    u.push().await;
    run(&mut u.conn, "UPDATE p SET label = 'a2'").await;
    run(
        &mut u.conn,
        &format!("UPDATE fongo_dirty SET key = {}", fifteen("key")),
    )
    .await;
    assert_eq!(
        lines(&mut u.conn, "SELECT key FROM fongo_dirty").await,
        ["[0.3]"]
    );
    run(&mut u.conn, "INSERT INTO o (name) VALUES ('n')").await;
    other.collect(&mut u.conn).await.unwrap();
    other.collect(&mut u.conn).await.unwrap();
    let sent = u.push().await;
    assert!(
        sent.iter().any(|c| c.value == Value::Text("a2".into())),
        "{sent:?}"
    );
    assert_eq!(
        lines(&mut u.conn, "SELECT key FROM fongo_dirty").await,
        Vec::<String>::new()
    );
}

/// A build before this one, under a SQLite writing fifteen digits, collected the mark of a row's
/// removal as the mark of another row those digits write alike, and the removal went unsent. The
/// next install under a SQLite writing reals as the kernel sends it.
#[tokio::test]
async fn a_removal_an_earlier_build_took_for_another_row_is_sent() {
    let world = World::new(6);
    let mut probe = world.connect(9).await;
    if !alike(&mut probe).await {
        return;
    }
    let (mut u, mut v) = (Device::new(&world, 0).await, Device::new(&world, 1).await);
    run(
        &mut u.conn,
        "INSERT INTO p VALUES (1e16, 'even'), (1e16 + 2, 'odd'), (0.5, 'half')",
    )
    .await;
    settle(&mut u, &mut v).await;
    run(
        &mut u.conn,
        &format!(
            "DELETE FROM p WHERE label = 'odd';
             DELETE FROM fongo_dirty;
             {EARLIER_LAYOUT}"
        ),
    )
    .await;
    u.replica.install(&mut u.conn).await.unwrap();
    settle(&mut u, &mut v).await;
    assert_eq!(u.rows().await, v.rows().await);
    assert_eq!(v.labels().await, ["half", "even"]);
    assert!(u.recorded_as_rows().await && v.recorded_as_rows().await);
}

/// A build before this one, under a SQLite writing fifteen digits, collected the mark of a new
/// row as the mark of the row those digits write alike, recorded already, and the new row went
/// unsent. The next install under a SQLite writing reals as the kernel sends it as a new row.
#[tokio::test]
async fn a_row_an_earlier_build_never_collected_is_sent_as_a_new_row() {
    let world = World::new(7);
    let mut probe = world.connect(9).await;
    if !alike(&mut probe).await {
        return;
    }
    let (mut u, mut v) = (Device::new(&world, 0).await, Device::new(&world, 1).await);
    run(&mut u.conn, "INSERT INTO p VALUES (0.3, 'three')").await;
    settle(&mut u, &mut v).await;
    run(
        &mut u.conn,
        &format!(
            "INSERT INTO p VALUES (0.1 + 0.2, 'sum');
             DELETE FROM fongo_dirty;
             {EARLIER_LAYOUT}"
        ),
    )
    .await;
    u.replica.install(&mut u.conn).await.unwrap();
    settle(&mut u, &mut v).await;
    assert_eq!(u.rows().await, v.rows().await);
    assert_eq!(v.labels().await, ["three", "sum"]);
    assert!(u.recorded_as_rows().await && v.recorded_as_rows().await);
}

/// A build before this one, under a SQLite writing fifteen digits, took in two rows those digits
/// write alike under one record, with the gid of one and, from a later collect, the image of the
/// other. The next install under a SQLite writing reals as the kernel moves the record to the row
/// its gid stands for and collects the other as a new row: neither row is removed, and no edit
/// goes to another row.
#[tokio::test]
async fn a_record_an_earlier_build_gave_another_rows_image_moves_to_its_own_row() {
    let world = World::new(8);
    let mut probe = world.connect(9).await;
    if !alike(&mut probe).await {
        return;
    }
    let (mut u, mut v) = (Device::new(&world, 0).await, Device::new(&world, 1).await);
    run(
        &mut u.conn,
        "INSERT INTO p VALUES (1e15, 'p14'), (1e15 + 0.5, 'p15')",
    )
    .await;
    settle(&mut u, &mut v).await;
    run(
        &mut u.conn,
        &format!(
            "UPDATE fongo_ids SET image = (SELECT image FROM fongo_ids WHERE key = '[1000000000000000.0]')
                 WHERE key = '[1000000000000000.5]';
             DELETE FROM fongo_ids WHERE key = '[1000000000000000.0]';
             UPDATE fongo_ids SET key = '[1.0e+15]' WHERE key = '[1000000000000000.5]';
             {EARLIER_LAYOUT}"
        ),
    )
    .await;
    u.replica.install(&mut u.conn).await.unwrap();
    settle(&mut u, &mut v).await;
    assert_eq!(u.rows().await, v.rows().await);
    assert_eq!(u.labels().await, ["p14", "p15"]);
    assert!(u.recorded_as_rows().await && v.recorded_as_rows().await);
}

/// A store this build has installed, or upgraded from layout 6, is of layout 9, which every call
/// of a build of layout 6, 7 or 8 refuses, changing nothing, as every call of this one refuses a layout
/// after its own: no build before this one keeps a store under fifteen digits once this one has
/// moved its keys off them.
#[tokio::test]
async fn a_build_before_this_one_refuses_every_call_on_a_store_this_one_installed() {
    let world = World::new(10);
    let mut probe = world.connect(9).await;
    if !alike(&mut probe).await {
        return;
    }
    let (mut u, mut v) = (Device::new(&world, 0).await, Device::new(&world, 1).await);
    let layout = "SELECT CAST(value AS TEXT) FROM fongo_meta WHERE key = 'layout'";
    assert_eq!(lines(&mut u.conn, layout).await, ["9"]);
    run(&mut v.conn, "INSERT INTO p VALUES (0.1 + 0.2, 'pt')").await;
    let sent = v.push().await;
    u.take(&sent).await;
    run(&mut u.conn, &records_under_fifteen()).await;
    assert_eq!(
        lines(&mut u.conn, "SELECT key FROM fongo_ids").await,
        ["[0.3]"]
    );
    u.replica.install(&mut u.conn).await.unwrap();
    assert_eq!(lines(&mut u.conn, layout).await, ["9"]);
    run(
        &mut u.conn,
        "INSERT INTO p VALUES (0.3, 'three');
         UPDATE fongo_meta SET value = 10 WHERE key = 'layout'",
    )
    .await;
    let held = "SELECT 'id ' || key FROM fongo_ids UNION ALL SELECT 'mark ' || key FROM fongo_dirty
        UNION ALL SELECT 'meta ' || key || ' ' || quote(value) FROM fongo_meta ORDER BY 1";
    let before = lines(&mut u.conn, held).await;
    let (r, c) = (&u.replica, &mut u.conn);
    let answers = [
        format!("{:?}", r.install(c).await),
        format!("{:?}", r.install_step(c, 1).await),
        format!("{:?}", r.collect(c).await),
        format!("{:?}", r.collect_step(c, 1).await),
        format!("{:?}", r.apply(c, &sent).await),
        format!("{:?}", r.outbox(c, 10).await),
        format!("{:?}", r.inspect(c).await),
    ];
    for answer in answers {
        assert_eq!(answer, "Err(NewerLayout { found: 10, known: 9 })");
    }
    assert_eq!(lines(&mut u.conn, held).await, before);
    run(
        &mut u.conn,
        "UPDATE fongo_meta SET value = 9 WHERE key = 'layout'",
    )
    .await;
    settle(&mut u, &mut v).await;
    assert_eq!(u.rows().await, v.rows().await);
    assert_eq!(v.labels().await, ["three", "pt"]);
    assert!(u.recorded_as_rows().await && v.recorded_as_rows().await);
}

/// Another program, linking a SQLite writing fifteen digits, writes the tables between two
/// collects, and its triggers mark the rows under those digits: two rows they write alike under
/// one mark, and a removed row under a text that names none. The next collect, whole or in steps,
/// sends every write.
#[tokio::test]
async fn writes_another_program_marked_under_fifteen_digits_are_collected_as_written() {
    for steps in [false, true] {
        let world = World::new(11);
        let mut probe = world.connect(9).await;
        if !alike(&mut probe).await {
            return;
        }
        let (mut u, mut v) = (Device::new(&world, 0).await, Device::new(&world, 1).await);
        run(
            &mut u.conn,
            "INSERT INTO p VALUES (0.1 + 0.2, 'pt'), (0.3, 'three'), (1e15 / 3, 'a')",
        )
        .await;
        settle(&mut u, &mut v).await;
        run(
            &mut u.conn,
            "UPDATE p SET label = label || '~'; DELETE FROM p WHERE label = 'a~'",
        )
        .await;
        run(&mut u.conn, &marks_under_fifteen()).await;
        if steps {
            while u.replica.collect_step(&mut u.conn, 1).await.unwrap().more {}
        }
        settle(&mut u, &mut v).await;
        assert_eq!(u.rows().await, v.rows().await, "steps {steps}");
        assert_eq!(v.labels().await, ["three~", "pt~"], "steps {steps}");
        assert!(u.recorded_as_rows().await && v.recorded_as_rows().await);
    }
}

/// The count of writes put back to the start in the kernel's records, the capture triggers count
/// again from there, below the last write whose mark was read. Another program, linking a SQLite
/// writing fifteen digits, then writes the tables, and its triggers mark the rows under those
/// digits. The next collect reads those marks and sends every write.
#[tokio::test]
async fn writes_marked_under_fifteen_digits_after_the_count_of_writes_was_lost_are_collected() {
    let world = World::new(31);
    let mut probe = world.connect(9).await;
    if !alike(&mut probe).await {
        return;
    }
    let (mut u, mut v) = (Device::new(&world, 0).await, Device::new(&world, 1).await);
    run(
        &mut u.conn,
        "INSERT INTO p VALUES (0.1 + 0.2, 'pt'), (0.3, 'three'), (1e15 / 3, 'a');
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 40)
         INSERT INTO p SELECT 100 + i, 'more' FROM n;
         DELETE FROM p WHERE label = 'more'",
    )
    .await;
    settle(&mut u, &mut v).await;
    run(
        &mut u.conn,
        "UPDATE fongo_meta SET value = 0 WHERE key = 'written';
         UPDATE p SET label = label || '~'; DELETE FROM p WHERE label = 'a~'",
    )
    .await;
    run(&mut u.conn, &marks_under_fifteen()).await;
    assert_eq!(
        lines(
            &mut u.conn,
            "SELECT CAST(value < (SELECT value FROM fongo_meta WHERE key = 'keys_marks_read')
                 AS TEXT) FROM fongo_meta WHERE key = 'written'"
        )
        .await,
        ["1"]
    );
    settle(&mut u, &mut v).await;
    assert_eq!(u.rows().await, v.rows().await);
    assert_eq!(v.labels().await, ["three~", "pt~"]);
    assert!(u.recorded_as_rows().await && v.recorded_as_rows().await);
}

/// Marks a SQLite writing fifteen digits left for rows keyed by reals so small that a unit of
/// their fifteenth digit is below the smallest normal real, and beside them, stand for their rows
/// at the next install.
#[tokio::test]
async fn marks_under_fifteen_digits_of_the_smallest_reals_stand_for_their_rows() {
    let world = World::new(12);
    let mut probe = world.connect(9).await;
    if !alike(&mut probe).await {
        return;
    }
    let (mut u, mut v) = (Device::new(&world, 0).await, Device::new(&world, 1).await);
    run(
        &mut u.conn,
        "INSERT INTO p VALUES (2.7733463786329744e-303, 'tiny'), (0.1 + 0.2, 'pt'),
             (4.2167187048205253e-283, 'small'), (5e-324 * 7, 'sub')",
    )
    .await;
    settle(&mut u, &mut v).await;
    run(&mut u.conn, "UPDATE p SET label = label || '~'").await;
    run(&mut u.conn, &marks_under_fifteen()).await;
    u.replica.install(&mut u.conn).await.unwrap();
    settle(&mut u, &mut v).await;
    assert_eq!(u.rows().await, v.rows().await);
    assert_eq!(v.labels().await, ["sub~", "tiny~", "small~", "pt~"]);
    assert!(u.recorded_as_rows().await && v.recorded_as_rows().await);
}

/// A SQLite writing fifteen digits with no wider float to round them by may write the fifteenth
/// one unit off: 7.55339899418917e+204 for the real 7.553398994189165e+204, whose fifteen digits
/// end in 6. Its mark stands for its row at the next install.
#[tokio::test]
async fn a_mark_whose_fifteenth_digit_is_one_unit_off_stands_for_its_row() {
    let world = World::new(13);
    let mut probe = world.connect(9).await;
    if !alike(&mut probe).await {
        return;
    }
    let (mut u, mut v) = (Device::new(&world, 0).await, Device::new(&world, 1).await);
    run(
        &mut u.conn,
        "INSERT INTO p VALUES (7.553398994189165e+204, 'big'), (0.1 + 0.2, 'pt')",
    )
    .await;
    settle(&mut u, &mut v).await;
    run(&mut u.conn, "UPDATE p SET label = label || '~'").await;
    run(&mut u.conn, &marks_under_fifteen()).await;
    run(
        &mut u.conn,
        "UPDATE fongo_dirty SET key = '[7.55339899418917e+204]'
             WHERE key = '[7.55339899418916e+204]'",
    )
    .await;
    u.replica.install(&mut u.conn).await.unwrap();
    settle(&mut u, &mut v).await;
    assert_eq!(u.rows().await, v.rows().await);
    assert_eq!(v.labels().await, ["pt~", "big~"]);
    assert!(u.recorded_as_rows().await && v.recorded_as_rows().await);
}

/// Of the rows a record's text may stand for, the record goes to the row its gid derives from
/// before the row the text names exactly: a build under fifteen digits one unit off held the row
/// 7.553398994189165e+204 at the text of 7.55339899418917e+204, with the image of that row,
/// collected into it.
#[tokio::test]
async fn a_record_one_unit_off_goes_to_the_row_its_gid_derives_from_before_the_row_its_text_names()
{
    let world = World::new(14);
    let mut probe = world.connect(9).await;
    if !alike(&mut probe).await {
        return;
    }
    let (mut u, mut v) = (Device::new(&world, 0).await, Device::new(&world, 1).await);
    run(
        &mut u.conn,
        "INSERT INTO p VALUES (7.553398994189165e+204, 'big'), (7.55339899418917e+204, 'exact')",
    )
    .await;
    settle(&mut u, &mut v).await;
    run(
        &mut u.conn,
        &format!(
            "UPDATE fongo_ids SET image = (SELECT image FROM fongo_ids WHERE key = (SELECT json_array(x) FROM p WHERE label = 'exact'))
                 WHERE key = (SELECT json_array(x) FROM p WHERE label = 'big');
             DELETE FROM fongo_ids WHERE key = (SELECT json_array(x) FROM p WHERE label = 'exact');
             UPDATE fongo_ids SET key = '[7.55339899418917e+204]'
                 WHERE key = (SELECT json_array(x) FROM p WHERE label = 'big');
             {EARLIER_LAYOUT}"
        ),
    )
    .await;
    u.replica.install(&mut u.conn).await.unwrap();
    settle(&mut u, &mut v).await;
    assert_eq!(u.rows().await, v.rows().await);
    assert_eq!(u.labels().await, ["big", "exact"]);
    assert!(u.recorded_as_rows().await && v.recorded_as_rows().await);
}

/// A build under fifteen digits took in two rows those digits write apart, and removed one, whose
/// text may stand for the other; another device edited the other. The install of this build
/// leaves the removed row's record to be sent as removed, and the edit stands everywhere.
#[tokio::test]
async fn a_record_whose_row_is_gone_takes_no_row_another_record_stands_for() {
    let world = World::new(19);
    let mut probe = world.connect(9).await;
    if !alike(&mut probe).await {
        return;
    }
    let mut u = Device::new(&world, 0).await;
    let mut v = Device::new(&world, 1).await;
    let mut r = Device::new(&world, 2).await;
    run(
        &mut u.conn,
        "INSERT INTO p VALUES (0.29999999999999893, 'g'), (0.29999999999999993, 'h')",
    )
    .await;
    let from_u = u.push().await;
    v.take(&from_u).await;
    run(&mut v.conn, "UPDATE p SET label = 'h-v' WHERE label = 'h'").await;
    let from_v = v.push().await;
    r.take(&from_u).await;
    run(&mut r.conn, "DELETE FROM p WHERE label = 'g'").await;
    run(&mut r.conn, &under_fifteen()).await;
    assert_eq!(
        lines(&mut r.conn, "SELECT key FROM fongo_ids ORDER BY key").await,
        ["[0.299999999999999]", "[0.3]"]
    );
    r.replica.install(&mut r.conn).await.unwrap();
    let from_r = r.push().await;
    r.take(&from_v).await;
    for d in [&mut u, &mut v] {
        d.take(&from_r).await;
    }
    u.take(&from_v).await;
    for d in [&mut u, &mut v, &mut r] {
        assert_eq!(d.rows().await, ["h-v[0.29999999999999993]"]);
        assert!(d.recorded_as_rows().await);
    }
}

/// A build under fifteen digits held two rows those digits write alike, 1e16 + 2 and 1e16, under
/// one record, that of 1e16 + 2, at the text [1.0e+16]; the application removed 1e16 + 2, which
/// that build marked at the same text. The record's row is gone, and its text reads back as
/// exactly the other row's key. The install sends the removal and keeps the other row, which
/// reaches every device.
#[tokio::test]
async fn a_record_whose_row_is_gone_at_a_text_naming_another_row_removes_only_its_own() {
    let world = World::new(30);
    let mut probe = world.connect(9).await;
    if !alike(&mut probe).await {
        return;
    }
    let (mut u, mut v) = (Device::new(&world, 0).await, Device::new(&world, 1).await);
    run(
        &mut u.conn,
        "INSERT INTO p VALUES (1e16 + 2, 'mc'), (1e16, 'md')",
    )
    .await;
    settle(&mut u, &mut v).await;
    run(
        &mut u.conn,
        &format!(
            "DELETE FROM p WHERE label = 'mc';
             DELETE FROM fongo_ids WHERE key = '[10000000000000000.0]';
             UPDATE fongo_ids SET key = '[1.0e+16]' WHERE key = '[10000000000000002.0]';
             UPDATE fongo_dirty SET key = '[1.0e+16]' WHERE key = '[10000000000000002.0]';
             {EARLIER_LAYOUT}"
        ),
    )
    .await;
    assert_eq!(
        lines(&mut u.conn, "SELECT key FROM fongo_ids").await,
        ["[1.0e+16]"]
    );
    u.replica.install(&mut u.conn).await.unwrap();
    settle(&mut u, &mut v).await;
    assert_eq!(u.rows().await, v.rows().await);
    assert_eq!(v.labels().await, ["md"]);
    assert!(u.recorded_as_rows().await && v.recorded_as_rows().await);
}

/// A build under fifteen digits took in 1e16 and then 1e16 + 2 from elsewhere, which those digits
/// write alike, under one record at [1.0e+16], with the gid of 1e16 + 2 and the image of 1e16; the
/// application removed 1e16 + 2, and that build marked the removal at the same text. With `held`,
/// that build had also held the entity of 1e16 + 2 back from its row. The upgrade sends the
/// removal of 1e16 + 2 and keeps 1e16 as the entity it is everywhere, and an edit of it reaches
/// every device as an edit of it.
async fn a_removal_marked_where_a_record_holds_another_rows_image(seed: u64, held: bool) {
    let world = World::new(seed);
    let mut probe = world.connect(9).await;
    if !alike(&mut probe).await {
        return;
    }
    let (mut u, mut r) = (Device::new(&world, 0).await, Device::new(&world, 1).await);
    for row in ["(1e16, 'md')", "(1e16 + 2, 'mc')"] {
        run(&mut u.conn, &format!("INSERT INTO p VALUES {row}")).await;
        let sent = u.push().await;
        r.take(&sent).await;
    }
    run(&mut r.conn, "DELETE FROM p WHERE label = 'mc'").await;
    run(
        &mut r.conn,
        &format!(
            "UPDATE fongo_ids SET image = (SELECT image FROM fongo_ids WHERE key = '[10000000000000000.0]')
                 WHERE key = '[10000000000000002.0]';
             DELETE FROM fongo_ids WHERE key = '[10000000000000000.0]';
             UPDATE fongo_ids SET key = '[1.0e+16]' WHERE key = '[10000000000000002.0]';
             UPDATE fongo_dirty SET key = '[1.0e+16]' WHERE key = '[10000000000000002.0]';
             {}
             {EARLIER_LAYOUT}",
            if held {
                "INSERT INTO fongo_held SELECT collection, gid FROM fongo_ids WHERE key = '[1.0e+16]';"
            } else {
                ""
            }
        ),
    )
    .await;
    assert_eq!(
        lines(&mut r.conn, "SELECT key || ' ' || gone FROM fongo_dirty").await,
        ["[1.0e+16] 2"]
    );
    r.replica.install(&mut r.conn).await.unwrap();
    settle(&mut r, &mut u).await;
    assert_eq!(r.rows().await, ["md[10000000000000000.0]"], "held {held}");
    assert_eq!(u.rows().await, r.rows().await, "held {held}");
    run(&mut r.conn, "UPDATE p SET label = 'md2'").await;
    settle(&mut r, &mut u).await;
    assert_eq!(u.rows().await, ["md2[10000000000000000.0]"], "held {held}");
    assert_eq!(u.rows().await, r.rows().await, "held {held}");
    assert!(u.recorded_as_rows().await && r.recorded_as_rows().await);
}

#[tokio::test]
async fn a_removal_marked_where_a_record_holds_another_rows_image_is_sent() {
    a_removal_marked_where_a_record_holds_another_rows_image(32, false).await;
}

#[tokio::test]
async fn a_removal_marked_where_a_held_record_holds_another_rows_image_is_sent() {
    a_removal_marked_where_a_record_holds_another_rows_image(33, true).await;
}

/// A store an earlier build kept under fifteen digits holds two collections keyed by reals. An
/// install whose registry holds only one of them upgrades the store and moves that one's keys;
/// the other's move at the first install or resume whose registry holds it, and none of its rows
/// is lost.
#[tokio::test]
async fn keys_of_a_collection_an_upgrading_registry_leaves_out_move_when_it_comes_back() {
    let world = World::new(34);
    let mut probe = world.connect(9).await;
    if !alike(&mut probe).await {
        return;
    }
    let both = || {
        Registry::new(vec![
            Collection::natural("p", "p", &["x"])
                .field("x")
                .field("label"),
            Collection::natural("q", "q", &["x"])
                .field("x")
                .field("label"),
        ])
        .unwrap()
    };
    let mut devices = Vec::new();
    for n in 0..2 {
        let mut conn = world.connect(n).await;
        run(
            &mut conn,
            &format!("{POINTS}; CREATE TABLE q (x REAL NOT NULL PRIMARY KEY, label TEXT)"),
        )
        .await;
        let replica = Replica::new(both());
        replica.install(&mut conn).await.unwrap();
        devices.push(Device { conn, replica });
    }
    let [mut u, mut v] = <[Device; 2]>::try_from(devices).ok().unwrap();
    run(
        &mut u.conn,
        "INSERT INTO p VALUES (0.1 + 0.2, 'pt'); INSERT INTO q VALUES (0.5, 'q')",
    )
    .await;
    settle(&mut u, &mut v).await;
    run(&mut u.conn, &records_under_fifteen()).await;
    assert_eq!(
        lines(
            &mut u.conn,
            "SELECT key FROM fongo_ids WHERE collection = 'p'"
        )
        .await,
        ["[0.3]"]
    );
    let only_q = Registry::new(vec![
        Collection::natural("q", "q", &["x"])
            .field("x")
            .field("label"),
    ])
    .unwrap();
    Replica::new(only_q).install(&mut u.conn).await.unwrap();
    let installed = u.replica.install(&mut u.conn).await;
    assert!(matches!(installed, Err(Error::Suspended)), "{installed:?}");
    u.replica.resume(&mut u.conn, Resume::Send).await.unwrap();
    settle(&mut u, &mut v).await;
    assert_eq!(u.rows().await, v.rows().await);
    assert_eq!(v.labels().await, ["pt"]);
    assert!(u.recorded_as_rows().await && v.recorded_as_rows().await);
}

/// Books, and the places in them, keyed by the book they are in and a real.
const PLACES: &str = "CREATE TABLE b (id INTEGER PRIMARY KEY, title TEXT);
     CREATE TABLE h (book INTEGER NOT NULL REFERENCES b(id) ON DELETE CASCADE,
                     pos REAL NOT NULL, label TEXT, PRIMARY KEY (book, pos))";

fn places() -> Registry {
    Registry::new(vec![
        Collection::minted("b", "b", "id").field("title"),
        Collection::natural("h", "h", &["book", "pos"])
            .owner("book", "b")
            .field("pos")
            .field("label"),
    ])
    .unwrap()
}

impl Device {
    async fn with_places(world: &World, n: u64) -> Device {
        let mut conn = world.connect(n).await;
        run(&mut conn, PLACES).await;
        let replica = Replica::new(places());
        replica.install(&mut conn).await.unwrap();
        Device { conn, replica }
    }

    /// Each place, as its label and its key.
    async fn places(&mut self) -> Vec<String> {
        lines(
            &mut self.conn,
            "SELECT label || json_array(book, pos) FROM h ORDER BY book, pos, label",
        )
        .await
    }

    /// Whether the kernel holds a record for each place, under the place's key, and for no other.
    async fn places_recorded(&mut self) -> bool {
        let keys = lines(
            &mut self.conn,
            "SELECT key FROM fongo_ids WHERE collection = 'h' ORDER BY key",
        )
        .await;
        keys == lines(
            &mut self.conn,
            "SELECT json_array(book, pos) FROM h ORDER BY 1",
        )
        .await
    }
}

/// The text a SQLite writing fifteen digits writes for the key of a place, `key` as the kernel
/// writes it.
fn place_under_fifteen(key: &str) -> String {
    format!(
        "'[' || json_extract({key}, '$[0]') || ',' || printf('%!.15g', json_extract({key}, '$[1]')) || ']'"
    )
}

/// What the marks and records of places would be had an earlier build made them under a SQLite
/// writing fifteen digits, as [`under_fifteen`] makes those of points.
fn places_under_fifteen() -> String {
    let mut sql = format!(
        "DROP TABLE IF EXISTS temp.marks;
         CREATE TEMP TABLE marks AS SELECT collection, {} AS key, max(at) AS at,
             max(seq) AS seq, max(gone) AS gone
         FROM fongo_dirty WHERE collection = 'h' GROUP BY 2;
         DELETE FROM fongo_dirty WHERE collection = 'h';
         INSERT INTO fongo_dirty (collection, key, at, seq, gone)
             SELECT collection, key, at, seq, gone FROM temp.marks;
         DROP TABLE IF EXISTS temp.alone;
         CREATE TEMP TABLE alone AS SELECT key, {} AS written FROM fongo_ids
             WHERE collection = 'h' GROUP BY 2 HAVING count(*) = 1;",
        place_under_fifteen("key"),
        place_under_fifteen("key")
    );
    for table in ["fongo_ids", "fongo_pins", "fongo_bases"] {
        sql.push_str(&format!(
            "UPDATE {table} SET key = (SELECT written FROM temp.alone a WHERE a.key = {table}.key)
             WHERE collection = 'h' AND key IN (SELECT key FROM temp.alone);"
        ));
    }
    sql.push_str(EARLIER_LAYOUT);
    sql
}

/// A place keyed by a book and a real that fifteen digits write otherwise came from another
/// device to one an earlier build kept under fifteen digits, whose application then wrote
/// `write`. After the upgrade, that device and a third agree on the place, labelled `kept`, and
/// an edit made after reaches the third.
async fn a_place_keyed_by_a_book_and_a_real(seed: u64, write: &str, kept: &str) {
    let world = World::new(seed);
    let mut probe = world.connect(9).await;
    if !alike(&mut probe).await {
        return;
    }
    let mut u = Device::with_places(&world, 0).await;
    let mut r = Device::with_places(&world, 1).await;
    let mut w = Device::with_places(&world, 2).await;
    run(
        &mut u.conn,
        "INSERT INTO b VALUES (1, 'mm'); INSERT INTO h VALUES (1, 0.1 + 0.2, 'pt')",
    )
    .await;
    let from_u = u.push().await;
    r.take(&from_u).await;
    w.take(&from_u).await;
    if !write.is_empty() {
        run(&mut r.conn, write).await;
    }
    run(&mut r.conn, &places_under_fifteen()).await;
    assert_eq!(
        lines(
            &mut r.conn,
            "SELECT key FROM fongo_ids WHERE collection = 'h'"
        )
        .await,
        ["[1,0.3]"]
    );
    r.replica.install(&mut r.conn).await.unwrap();
    settle(&mut r, &mut w).await;
    let at = "[1,0.30000000000000004]";
    assert_eq!(r.places().await, [format!("{kept}{at}")], "{write}");
    assert_eq!(w.places().await, r.places().await, "{write}");
    run(&mut r.conn, "UPDATE h SET label = label || '-r'").await;
    settle(&mut r, &mut w).await;
    assert_eq!(w.places().await, [format!("{kept}-r{at}")], "{write}");
    assert_eq!(w.places().await, r.places().await, "{write}");
    assert!(
        r.places_recorded().await && w.places_recorded().await,
        "{write}"
    );
}

#[tokio::test]
async fn a_place_keyed_by_a_book_and_a_real_moves_as_it_stands() {
    a_place_keyed_by_a_book_and_a_real(35, "", "pt").await;
}

#[tokio::test]
async fn a_place_keyed_by_a_book_and_a_real_moves_with_its_edit() {
    a_place_keyed_by_a_book_and_a_real(36, "UPDATE h SET label = 'pt-e'", "pt-e").await;
}

#[tokio::test]
async fn a_place_beside_which_a_place_of_its_text_was_made_and_removed_is_kept() {
    let write = "INSERT INTO h VALUES (1, 0.3, 'three'); DELETE FROM h WHERE label = 'three'";
    a_place_keyed_by_a_book_and_a_real(37, write, "pt").await;
}

#[tokio::test]
async fn a_place_removed_and_made_again_is_kept() {
    let write = "DELETE FROM h WHERE label = 'pt'; INSERT INTO h VALUES (1, 0.1 + 0.2, 'pt-again')";
    a_place_keyed_by_a_book_and_a_real(38, write, "pt-again").await;
}

/// A build under fifteen digits took in two places in one book at 1e16 and 1e16 + 2, which those
/// digits write alike, under one record, with the gid of the second and the image of the first.
/// After the upgrade both places stand on that device and another, and edits of each reach the
/// other.
#[tokio::test]
async fn two_places_an_earlier_build_took_in_under_one_record_both_stand() {
    let world = World::new(39);
    let mut probe = world.connect(9).await;
    if !alike(&mut probe).await {
        return;
    }
    let mut u = Device::with_places(&world, 0).await;
    let mut r = Device::with_places(&world, 1).await;
    let mut w = Device::with_places(&world, 2).await;
    for write in [
        "INSERT INTO b VALUES (1, 'mm'); INSERT INTO h VALUES (1, 1e16, 'md')",
        "INSERT INTO h VALUES (1, 1e16 + 2, 'mc')",
    ] {
        run(&mut u.conn, write).await;
        let sent = u.push().await;
        r.take(&sent).await;
        w.take(&sent).await;
    }
    run(
        &mut r.conn,
        &format!(
            "UPDATE fongo_ids SET image = (SELECT image FROM fongo_ids WHERE key = '[1,10000000000000000.0]')
                 WHERE key = '[1,10000000000000002.0]';
             DELETE FROM fongo_ids WHERE key = '[1,10000000000000000.0]';
             UPDATE fongo_ids SET key = '[1,1.0e+16]' WHERE key = '[1,10000000000000002.0]';
             {EARLIER_LAYOUT}"
        ),
    )
    .await;
    r.replica.install(&mut r.conn).await.unwrap();
    run(&mut r.conn, "UPDATE h SET label = label || '-e'").await;
    settle(&mut r, &mut w).await;
    assert_eq!(
        r.places().await,
        ["md-e[1,10000000000000000.0]", "mc-e[1,10000000000000002.0]"]
    );
    assert_eq!(w.places().await, r.places().await);
    assert!(r.places_recorded().await && w.places_recorded().await);
}

/// Where the row a record stands for is gone and a row its text may stand for is new, the install
/// sends the removal of the record's row and the new row as made, as it would were the text none.
#[tokio::test]
async fn a_record_whose_row_is_gone_beside_a_new_row_sends_the_removal_and_the_row() {
    let world = World::new(20);
    let mut probe = world.connect(9).await;
    if !alike(&mut probe).await {
        return;
    }
    let (mut u, mut r) = (Device::new(&world, 0).await, Device::new(&world, 1).await);
    run(&mut u.conn, "INSERT INTO p VALUES (0.1 + 0.2, 'pt')").await;
    let from_u = u.push().await;
    r.take(&from_u).await;
    run(
        &mut r.conn,
        "DELETE FROM p WHERE label = 'pt'; INSERT INTO p VALUES (0.3000000000000001, 'near')",
    )
    .await;
    run(&mut r.conn, &under_fifteen()).await;
    r.replica.install(&mut r.conn).await.unwrap();
    let from_r = r.push().await;
    let (pt, near) = (
        Gid::derive("p", &[Value::Real(0.1 + 0.2)]),
        Gid::derive("p", &[Value::Real(0.3000000000000001)]),
    );
    let mut made = vec![
        says(pt, "$deleted", &Value::Int(1)),
        says(near, "$deleted", &Value::Int(0)),
        says(near, "x", &Value::Real(0.3000000000000001)),
        says(near, "label", &Value::Text("near".into())),
    ];
    made.sort();
    assert_eq!(sent(&from_r), made);
    u.take(&from_r).await;
    settle(&mut u, &mut r).await;
    assert_eq!(u.rows().await, ["near[0.3000000000000001]"]);
    assert!(u.recorded_as_rows().await && r.recorded_as_rows().await);
}

/// What changes say, each as [`says`] writes it, in order of that text.
fn sent(changes: &[Change]) -> Vec<String> {
    let mut said: Vec<String> = changes
        .iter()
        .map(|c| says(c.gid, &c.field, &c.value))
        .collect();
    said.sort();
    said
}

/// A change by its entity, field and value.
fn says(gid: Gid, field: &str, value: &Value) -> String {
    format!("{gid:?}:{field}={value:?}")
}

/// An install in steps under a SQLite writing reals as the kernel, paused with rows found and not
/// yet adopted, one of them removed by a build under fifteen digits, whose mark names no found
/// row: finished, it sends what it sends where the mark names the row, the removal.
#[tokio::test]
async fn a_found_row_removed_under_fifteen_digits_in_an_install_is_sent_removed() {
    found_row_written_in_an_install(21, "DELETE FROM p WHERE label = 'e15p'").await;
}

/// The same, the found row moved to another key: one row arrives, at its new key.
#[tokio::test]
async fn a_found_row_moved_under_fifteen_digits_in_an_install_is_sent_moved() {
    found_row_written_in_an_install(23, "UPDATE p SET x = 7.5 WHERE label = 'e15p'").await;
}

/// Runs `write` on a found row while an install in steps is paused, its mark as written under the
/// kernel's text and under fifteen digits, finishes the install, and checks that both send the
/// same and that another device then shows the rows as they stand.
async fn found_row_written_in_an_install(seed: u64, write: &str) {
    let mut said = Vec::new();
    for (n, digits) in [(0, false), (1, true)] {
        let world = World::new(seed + n);
        let mut conn = world.connect(0).await;
        if !alike(&mut conn).await {
            return;
        }
        run(&mut conn, POINTS).await;
        run(
            &mut conn,
            "INSERT INTO p VALUES (-1, 'neg'), (1e15, 'e15'), (1e15 + 0.5, 'e15p')",
        )
        .await;
        let replica = Replica::new(points());
        assert!(replica.install_step(&mut conn, 1).await.unwrap().more);
        run(&mut conn, write).await;
        if digits {
            run(&mut conn, &marks_under_fifteen()).await;
            assert!(
                lines(&mut conn, "SELECT key FROM fongo_dirty")
                    .await
                    .contains(&"[1.0e+15]".to_string())
            );
        }
        replica.install(&mut conn).await.unwrap();
        let mut u = Device { conn, replica };
        let mut z = Device::new(&world, 1).await;
        let from_u = u.push().await;
        said.push(sent(&from_u));
        z.take(&from_u).await;
        assert_eq!(z.rows().await, u.rows().await, "fifteen digits {digits}");
        assert!(u.recorded_as_rows().await, "fifteen digits {digits}");
    }
    assert_eq!(said[0], said[1]);
}

/// Rows keyed by endless reals, which SQLite writes in JSON as 9.0e+999 and -9.0e+999, are sent,
/// taken and edited as any other.
#[tokio::test]
async fn rows_keyed_by_endless_reals_are_sent_and_edited_as_any_other() {
    let world = World::new(25);
    let mut probe = world.connect(9).await;
    if !alike(&mut probe).await {
        return;
    }
    let (mut u, mut v) = (Device::new(&world, 0).await, Device::new(&world, 1).await);
    run(
        &mut u.conn,
        "INSERT INTO p VALUES (9e999, 'inf'), (-9e999, 'minf'), (0.5, 'half')",
    )
    .await;
    let from_u = u.push().await;
    assert_eq!(from_u.len(), 9, "{from_u:?}");
    v.take(&from_u).await;
    assert_eq!(
        v.rows().await,
        ["minf[-9.0e+999]", "half[0.5]", "inf[9.0e+999]"]
    );
    run(
        &mut v.conn,
        "UPDATE p SET label = label || '-v' WHERE x > 1",
    )
    .await;
    settle(&mut u, &mut v).await;
    assert_eq!(u.labels().await, ["minf", "half", "inf-v"]);
    run(&mut u.conn, "DELETE FROM p WHERE x < 0").await;
    settle(&mut u, &mut v).await;
    assert_eq!(v.rows().await, ["half[0.5]", "inf-v[9.0e+999]"]);
    assert_eq!(u.rows().await, v.rows().await);
    assert!(u.recorded_as_rows().await && v.recorded_as_rows().await);
}

/// Rows keyed by endless reals, each removed and made again at its key within one collect, are
/// sent as made again and held under their keys on both devices.
#[tokio::test]
async fn rows_keyed_by_endless_reals_removed_and_made_again_in_one_collect_are_sent() {
    let world = World::new(40);
    let mut probe = world.connect(9).await;
    if !alike(&mut probe).await {
        return;
    }
    let (mut u, mut v) = (Device::new(&world, 0).await, Device::new(&world, 1).await);
    run(
        &mut u.conn,
        "INSERT INTO p VALUES (9e999, 'inf'), (-9e999, 'minf'), (0.5, 'half')",
    )
    .await;
    settle(&mut u, &mut v).await;
    run(
        &mut u.conn,
        "DELETE FROM p WHERE x > 1; INSERT INTO p VALUES (9e999, 'inf-again');
         DELETE FROM p WHERE x < 0; INSERT INTO p VALUES (-9e999, 'minf-again')",
    )
    .await;
    settle(&mut u, &mut v).await;
    assert_eq!(
        v.rows().await,
        ["minf-again[-9.0e+999]", "half[0.5]", "inf-again[9.0e+999]"]
    );
    assert_eq!(u.rows().await, v.rows().await);
    assert!(u.recorded_as_rows().await && v.recorded_as_rows().await);
}

/// Rows keyed by a real beside text that is not UTF-8 are held and reported, whatever the real:
/// a short decimal, a sum, the largest real and an endless one.
#[tokio::test]
async fn rows_keyed_by_a_real_beside_text_not_utf8_are_held_and_reported() {
    let world = World::new(41);
    let mut probe = world.connect(9).await;
    if !alike(&mut probe).await {
        return;
    }
    let mut conn = world.connect(0).await;
    run(
        &mut conn,
        "CREATE TABLE z (x REAL NOT NULL, label TEXT NOT NULL, v TEXT, PRIMARY KEY (x, label))",
    )
    .await;
    let replica = Replica::new(
        Registry::new(vec![
            Collection::natural("z", "z", &["x", "label"])
                .field("x")
                .field("label")
                .field("v"),
        ])
        .unwrap(),
    );
    replica.install(&mut conn).await.unwrap();
    let reals = [
        "4.763874366e-50",
        "0.1 + 0.2",
        "1.7976931348623157e308",
        "9e999",
    ];
    for (i, x) in reals.iter().enumerate() {
        run(
            &mut conn,
            &format!("INSERT INTO z VALUES ({x}, CAST(x'ff6{i}' AS TEXT), 'v{i}')"),
        )
        .await;
    }
    for _ in 0..2 {
        let collected = replica.collect_reported(&mut conn).await.unwrap();
        let held: Vec<(&str, Unsent)> = collected
            .unsendable
            .iter()
            .map(|u| (u.collection.as_str(), u.why))
            .collect();
        assert_eq!(held, [("z", Unsent::KeyNotUtf8); 4]);
    }
    let outbox = replica.outbox(&mut conn, u32::MAX).await.unwrap();
    assert!(outbox.changes.is_empty(), "{:?}", outbox.changes);
}

/// SQLite's work on a connection, in units of 64 virtual machine instructions.
async fn count_work(conn: &mut SqliteConnection) -> Arc<AtomicU64> {
    let work = Arc::new(AtomicU64::new(0));
    let counter = work.clone();
    let mut handle = support::lock(conn).await;
    handle.set_progress_handler(64, move || {
        counter.fetch_add(1, Ordering::Relaxed);
        true
    });
    work
}

/// In SQLite's work, a store keyed by reals costs each step of a first install, and an install
/// after a write, at most a tenth more than a twin keyed by the same values as text: neither reads
/// the store whole. The install that upgrades it from layout 6 reads it whole, once, and costs
/// many times the twin's.
#[tokio::test]
async fn an_install_reads_a_store_keyed_by_reals_whole_only_when_it_upgrades_it() {
    let world = World::new(27);
    let mut probe = world.connect(9).await;
    if !alike(&mut probe).await {
        return;
    }
    let mut costs = Vec::new();
    for (n, key) in [(0, "REAL"), (1, "TEXT")] {
        let mut conn = world.connect(n).await;
        run(
            &mut conn,
            &format!(
                "CREATE TABLE p (x {key} NOT NULL PRIMARY KEY, label TEXT);
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2000)
                 INSERT INTO p SELECT CAST(i / 4.0 AS {key}), 'row ' || i FROM n"
            ),
        )
        .await;
        let replica = Replica::new(points());
        let work = count_work(&mut conn).await;
        let mut steps = Vec::new();
        loop {
            let before = work.load(Ordering::Relaxed);
            let more = replica.install_step(&mut conn, 500).await.unwrap().more;
            steps.push(work.load(Ordering::Relaxed) - before);
            if !more {
                break;
            }
        }
        replica.collect(&mut conn).await.unwrap();
        let mut install = async |sql: &str| {
            run(&mut conn, sql).await;
            let before = work.load(Ordering::Relaxed);
            replica.install(&mut conn).await.unwrap();
            work.load(Ordering::Relaxed) - before
        };
        let after = install("UPDATE p SET label = 'written' WHERE label = 'row 1'").await;
        let upgrade = install(EARLIER_LAYOUT).await;
        eprintln!("{key}: steps {steps:?}, install after a write {after}, upgrade {upgrade}");
        costs.push((steps, after, upgrade));
    }
    let [
        (real_steps, real_after, real_upgrade),
        (text_steps, text_after, text_upgrade),
    ] = &costs[..]
    else {
        unreachable!()
    };
    assert_eq!(real_steps.len(), text_steps.len());
    for (real, text) in real_steps.iter().zip(text_steps) {
        assert!(real * 10 <= text * 11, "a step: {real} against {text}");
    }
    assert!(
        real_after * 10 <= text_after * 11,
        "an install after a write: {real_after} against {text_after}"
    );
    assert!(
        *real_upgrade > 10 * text_upgrade,
        "the upgrade: {real_upgrade} against {text_upgrade}"
    );
}

/// A change keyed by a real that is not a number, which no key text holds, is held back as
/// waiting, not dropped.
#[tokio::test]
async fn a_change_keyed_by_a_real_that_is_not_a_number_waits() {
    let world = World::new(26);
    let mut probe = world.connect(9).await;
    if !alike(&mut probe).await {
        return;
    }
    let (mut u, mut v) = (Device::new(&world, 0).await, Device::new(&world, 1).await);
    run(&mut u.conn, "INSERT INTO p VALUES (0.5, 'half')").await;
    let mut from_u = u.push().await;
    for c in &mut from_u {
        c.gid = Gid::derive("p", &[Value::Real(f64::NAN)]);
        if c.field == "x" {
            c.value = Value::Real(f64::NAN);
        }
    }
    let applied = v.replica.apply(&mut v.conn, &from_u).await.unwrap();
    assert_eq!(applied.waiting, 1);
    assert!(v.rows().await.is_empty());
}

/// A first install in steps by a build before this one, under a SQLite writing fifteen digits,
/// recorded the rows it found under those digits, and adopted one. The install of this build, in
/// steps too, upgrades the tables at its first step and adopts each as the row it stands for,
/// under a SQLite writing reals as the kernel: no row is removed, and each is sent once.
#[tokio::test]
async fn rows_an_earlier_build_found_under_fifteen_digits_are_adopted_as_themselves() {
    let world = World::new(17);
    let mut conn = world.connect(0).await;
    if !alike(&mut conn).await {
        return;
    }
    run(&mut conn, POINTS).await;
    run(
        &mut conn,
        "INSERT INTO p VALUES (-1, 'neg'), (0.1 + 0.2, 'pt'), (1e15 / 3, 'a'),
             (2.7733463786329744e-303, 'tiny')",
    )
    .await;
    let replica = Replica::new(points());
    assert!(replica.install_step(&mut conn, 1).await.unwrap().more);
    run(
        &mut conn,
        &format!(
            "UPDATE fongo_found SET key = {} WHERE collection = 'p'; {EARLIER_LAYOUT}",
            fifteen("key")
        ),
    )
    .await;
    assert!(
        lines(&mut conn, "SELECT key FROM fongo_found")
            .await
            .contains(&"[0.3]".to_string())
    );
    let mut more = replica.install_step(&mut conn, 1).await.unwrap().more;
    assert_eq!(
        lines(
            &mut conn,
            "SELECT CAST(value AS TEXT) FROM fongo_meta WHERE key = 'layout'"
        )
        .await,
        ["9"]
    );
    while more {
        more = replica.install_step(&mut conn, 1).await.unwrap().more;
    }
    let mut u = Device { conn, replica };
    let mut v = Device::new(&world, 1).await;
    let sent = u.push().await;
    assert_eq!(sent.len(), 12, "{sent:?}");
    v.take(&sent).await;
    settle(&mut u, &mut v).await;
    assert_eq!(u.rows().await, v.rows().await);
    assert_eq!(v.labels().await, ["neg", "tiny", "pt", "a"]);
    assert!(u.recorded_as_rows().await && v.recorded_as_rows().await);
}

/// Rows held back for their size, one recorded and edited and one new, the two written alike by
/// fifteen digits, keep their writes through a move from those digits and an edit from elsewhere,
/// and arrive as last written once they fit.
#[tokio::test]
async fn rows_held_back_for_their_size_keep_their_writes_through_a_move_from_fifteen_digits() {
    let world = World::new(18);
    let mut probe = world.connect(9).await;
    if !alike(&mut probe).await {
        return;
    }
    let (mut u, mut v) = (Device::new(&world, 0).await, Device::new(&world, 1).await);
    for d in [&mut u, &mut v] {
        d.replica
            .record_max_envelope(&mut d.conn, Some(400))
            .await
            .unwrap();
    }
    run(
        &mut u.conn,
        "INSERT INTO p VALUES (0.1 + 0.2, 'pt'), (0.5, 'half')",
    )
    .await;
    settle(&mut u, &mut v).await;
    let long = "x".repeat(500);
    run(
        &mut u.conn,
        &format!(
            "UPDATE p SET label = '{long}' WHERE label = 'pt';
             INSERT INTO p VALUES (0.3, '{long}')"
        ),
    )
    .await;
    run(
        &mut v.conn,
        "UPDATE p SET label = 'pt-v' WHERE label = 'pt'",
    )
    .await;
    settle(&mut u, &mut v).await;
    run(&mut u.conn, &under_fifteen()).await;
    u.replica.install(&mut u.conn).await.unwrap();
    settle(&mut u, &mut v).await;
    assert_eq!(v.labels().await, ["pt-v", "half"]);
    assert_eq!(u.labels().await, [long.as_str(), long.as_str(), "half"]);
    run(
        &mut u.conn,
        "UPDATE p SET label = 'three' WHERE x = 0.3;
         UPDATE p SET label = 'pt-u' WHERE x = 0.1 + 0.2",
    )
    .await;
    settle(&mut u, &mut v).await;
    assert_eq!(u.rows().await, v.rows().await);
    assert_eq!(v.labels().await, ["three", "pt-u", "half"]);
    assert!(u.recorded_as_rows().await && v.recorded_as_rows().await);
}

/// Reals that fifteen digits write alike, and reals beside them, as keys.
const NEAR: &[&str] = &[
    "0.3",
    "0.1 + 0.2",
    "1e15",
    "1e15 + 0.5",
    "1e15 / 3",
    "2.0 / 3",
    "0.5",
    "1e16",
    "1e16 + 2",
    "1.7976931348623157e308",
    "5e-324",
];

fn draw(state: &mut u64, below: usize) -> usize {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    ((z ^ (z >> 31)) % below as u64) as usize
}

/// The text a SQLite writing fifteen digits writes for a key of `p` that the SQL `key` holds.
fn fifteen(key: &str) -> String {
    format!("'[' || printf('%!.15g', json_extract({key}, '$[0]')) || ']'")
}

/// What the marks of a device would be had a SQLite writing fifteen digits run its triggers: under
/// the text that SQLite writes, two at one text made one as its triggers make them (a removal
/// kept, the later time).
fn marks_under_fifteen() -> String {
    format!(
        "DROP TABLE IF EXISTS temp.marks;
         CREATE TEMP TABLE marks AS SELECT collection, {} AS key, max(at) AS at,
             max(seq) AS seq, max(gone) AS gone
         FROM fongo_dirty WHERE collection = 'p' GROUP BY 2;
         DELETE FROM fongo_dirty WHERE collection = 'p';
         INSERT INTO fongo_dirty (collection, key, at, seq, gone)
             SELECT collection, key, at, seq, gone FROM temp.marks;",
        fifteen("key")
    )
}

/// What the records of a device would be had an earlier build made them under a SQLite writing
/// fifteen digits, and installed since: each under that text where no other record would share
/// it.
fn records_under_fifteen() -> String {
    let mut sql = format!(
        "DROP TABLE IF EXISTS temp.alone;
         CREATE TEMP TABLE alone AS SELECT key, {} AS written FROM fongo_ids
             WHERE collection = 'p' GROUP BY 2 HAVING count(*) = 1;",
        fifteen("key")
    );
    for table in ["fongo_ids", "fongo_pins", "fongo_bases"] {
        sql.push_str(&format!(
            "UPDATE {table} SET key = (SELECT written FROM temp.alone a WHERE a.key = {table}.key)
             WHERE collection = 'p' AND key IN (SELECT key FROM temp.alone);"
        ));
    }
    sql.push_str(EARLIER_LAYOUT);
    sql
}

/// What a device would hold had an earlier build run it under a SQLite writing fifteen digits:
/// its marks and records as [`marks_under_fifteen`] and [`records_under_fifteen`] make them.
fn under_fifteen() -> String {
    format!("{}{}", marks_under_fifteen(), records_under_fifteen())
}

/// Three devices write rows keyed by reals fifteen digits write alike, edit, remove and move them,
/// now and then have what they hold put under fifteen digits as an earlier build under such a
/// SQLite would have, and take what the others send in any order, some of it again. Once
/// everything is exchanged they show the same rows, each with a record under its own key, and
/// every row's label is one written at its key: each write labels a row with the key it writes
/// it at. Under a SQLite writing reals otherwise, the
/// install refuses. `FONGO_REAL_SEED` and `FONGO_REAL_CASES` set the seed and the cases, and
/// `FONGO_REAL_CASE` runs only that case.
#[tokio::test]
async fn devices_writing_rows_keyed_by_near_reals_agree_and_edit_only_those_rows() {
    let seed = settings::number("FONGO_REAL_SEED").unwrap_or(20_261_210);
    let (first, count) = match settings::number("FONGO_REAL_CASE") {
        Some(case) => (case, 1),
        None => (0, settings::count("FONGO_REAL_CASES", 24)),
    };
    let world = World::new(seed);
    let mut probe = world.connect(99).await;
    if !alike(&mut probe).await {
        run(&mut probe, POINTS).await;
        refused_for(Replica::new(points()).install(&mut probe).await, "p");
        return;
    }
    for case in settings::seeds(first, count) {
        let mut state = seed ^ case.wrapping_mul(0x2545_f491_4f6c_dd1d);
        let world = World::new(state);
        let mut devices = Vec::new();
        for n in 0..3 {
            devices.push(Device::new(&world, n).await);
        }
        let mut sent: Vec<Vec<Vec<Change>>> = vec![Vec::new(); 3];
        let mut script = Vec::new();
        for step in 0..60 {
            let d = draw(&mut state, 3);
            let x = NEAR[draw(&mut state, NEAR.len())];
            let y = NEAR[draw(&mut state, NEAR.len())];
            let act = match draw(&mut state, 12) {
                0..=2 => format!(
                    "INSERT OR IGNORE INTO p VALUES ({x}, '@' || json_array({x}) || ' n{step}')"
                ),
                3..=4 => {
                    format!("UPDATE p SET label = '@' || json_array(x) || ' e{step}' WHERE x = {x}")
                }
                5 => format!("DELETE FROM p WHERE x = {x}"),
                6 => format!(
                    "UPDATE OR IGNORE p SET x = {y}, label = '@' || json_array({y}) || ' m{step}'
                     WHERE x = {x}"
                ),
                7..=8 => "collect".to_string(),
                9..=10 => "take".to_string(),
                _ => "fifteen".to_string(),
            };
            script.push(format!("{d}: {act}"));
            let device = &mut devices[d];
            match act.as_str() {
                "collect" => {
                    let changes = device.push().await;
                    sent[d].push(changes);
                }
                "take" => {
                    let from = (d + 1 + draw(&mut state, 2)) % 3;
                    if !sent[from].is_empty() {
                        let batch = draw(&mut state, sent[from].len());
                        let changes = sent[from][batch].clone();
                        device.take(&changes).await;
                    }
                }
                "fifteen" => {
                    run(&mut device.conn, &under_fifteen()).await;
                    device.replica.install(&mut device.conn).await.unwrap();
                }
                sql => run(&mut device.conn, sql).await,
            }
        }
        for _ in 0..6 {
            for (device, batches) in devices.iter_mut().zip(sent.iter_mut()) {
                batches.push(device.push().await);
            }
            for (d, device) in devices.iter_mut().enumerate() {
                for (from, batches) in sent.iter().enumerate() {
                    if from == d {
                        continue;
                    }
                    let mut order: Vec<usize> = (0..batches.len()).collect();
                    for i in (1..order.len()).rev() {
                        order.swap(i, draw(&mut state, i + 1));
                    }
                    for batch in order {
                        device.take(&batches[batch]).await;
                    }
                }
            }
        }
        let rows = devices[0].rows().await;
        for device in &mut devices {
            assert_eq!(device.rows().await, rows, "case {case}: {script:#?}");
            assert!(device.recorded_as_rows().await, "case {case}: {script:#?}");
            let wrong = lines(
                &mut device.conn,
                "SELECT label || ' at ' || json_array(x) FROM p
                 WHERE label NOT LIKE '@' || json_array(x) || ' %'",
            )
            .await;
            assert!(wrong.is_empty(), "case {case}: {wrong:?} {script:#?}");
        }
    }
}
