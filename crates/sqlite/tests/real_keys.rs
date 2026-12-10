//! Reals in natural keys. The kernel keys a row by the text SQLite 3.54.1 writes for its key's
//! values, made and read without the SQLite linked; the capture triggers write it with the SQLite
//! linked. Where that writes a real otherwise, as the SQLite this workspace bundles does (15
//! significant digits), a store keyed by reals is refused, and these tests check the refusal;
//! under a SQLite that writes reals as 3.54.1 does (`make test-sqlite`), they check the rest.

mod support;

use fongo_sync_sqlite::core::Change;
use fongo_sync_sqlite::{Collection, Error, Registry, Replica};
use sqlx::SqliteConnection;
use support::world::World;

const POINTS: &str = "CREATE TABLE p (x REAL NOT NULL PRIMARY KEY, label TEXT)";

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
    sqlx::query(sql)
        .execute(conn)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn lines(conn: &mut SqliteConnection, sql: &str) -> Vec<String> {
    sqlx::query_scalar(sql).fetch_all(conn).await.unwrap()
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
        Err(Error::RealKeys {
            collection: c,
            release,
        }) => {
            assert_eq!(c, collection);
            assert!(release.starts_with("3."), "{release}");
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
            .acknowledge(&mut self.conn, outbox.through)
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
    use fongo_sync_sqlite::core::{DELETED, Gid, Hlc, Value};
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
    let x = 0.1 + 0.2;
    let gid = Gid::derive("q", &[Value::Real(x)]);
    let clock = Hlc {
        wall_ms: 1_700_000_000_000,
        counter: 0,
        node: Gid::derive("node", &[]),
    };
    let changes: Vec<Change> = [
        (DELETED, Value::Int(0)),
        ("x", Value::Real(x)),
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
            ["b[0.30000000000000004]"]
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
