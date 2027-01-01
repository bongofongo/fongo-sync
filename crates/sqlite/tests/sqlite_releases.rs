//! One set of database files, keyed by reals, passed between a SQLite that writes reals as
//! SQLite 3.54.1 does and one that writes fifteen digits, as SQLite 3.46 does. One of them is the
//! release this workspace bundles, and `make test-sqlite-pair` is given the other: it asks each
//! which way it writes ([`way`]), refuses two that write alike, and runs the stages in turn, the
//! odd ones under the first and the even ones under the second. `FONGO_RELEASES_DIR` holds the
//! files and `FONGO_RELEASES_STAGE` names the stage.
//!
//! 1. Two devices make rows keyed by reals, among them pairs fifteen digits write alike, and
//!    exchange them.
//! 2. Under fifteen digits each device's install, collect and apply refuse, changing nothing. The
//!    application writes its rows meanwhile, so the triggers mark them under fifteen digits; and
//!    what the first device holds for its rows is put under fifteen digits too, as an earlier
//!    build under that SQLite kept it, at that build's layout, 6.
//! 3. Back under 3.54.1's way, the first device installs, upgrading its tables, collects and
//!    sends; the second takes it and edits rows of the pairs. Both show the same rows, the ones
//!    the application kept, with its edits on the rows it made them to, and hold one record for
//!    each row under its key.
//! 4. Under fifteen digits each device edits two rows that share a single dirty mark.
//!    Both refuse sync and preserve those marks.
//! 5. Back under 3.54.1, collect and apply recover both pairs without another install.

mod support;

use std::str::FromStr;

use fongo_sync_sqlite::core::{Change, DELETED, Gid, Hlc, Value};
use fongo_sync_sqlite::{Collection, Error, Registry, Replica};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{AssertSqlSafe, ConnectOptions, SqliteConnection};

const SCHEMA: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS p (x REAL NOT NULL PRIMARY KEY, label TEXT)",
    "CREATE TABLE IF NOT EXISTS m (k TEXT NOT NULL, x REAL NOT NULL, n INTEGER NOT NULL,
        label TEXT, PRIMARY KEY (k, x, n))",
];

fn registry() -> Registry {
    Registry::new(vec![
        Collection::natural("p", "p", &["x"])
            .field("x")
            .field("label"),
        Collection::natural("m", "m", &["k", "x", "n"])
            .field("k")
            .field("x")
            .field("n")
            .field("label"),
    ])
    .unwrap()
}

struct Device {
    conn: SqliteConnection,
    replica: Replica,
}

impl Device {
    async fn open(name: &str) -> Device {
        let dir = std::env::var("FONGO_RELEASES_DIR").expect("FONGO_RELEASES_DIR");
        let mut conn = SqliteConnectOptions::from_str(&format!("sqlite://{dir}/{name}.db"))
            .unwrap()
            .create_if_missing(true)
            .foreign_keys(true)
            .connect()
            .await
            .unwrap();
        for sql in SCHEMA {
            sqlx::query(*sql).execute(&mut conn).await.unwrap();
        }
        Device {
            conn,
            replica: Replica::new(registry()),
        }
    }

    async fn run(&mut self, sql: &str) {
        sqlx::query(AssertSqlSafe(sql))
            .execute(&mut self.conn)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    async fn lines(&mut self, sql: &str) -> Vec<String> {
        sqlx::query_scalar(AssertSqlSafe(sql))
            .fetch_all(&mut self.conn)
            .await
            .unwrap()
    }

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

    /// Each row, as its table, its label and its key.
    async fn rows(&mut self) -> Vec<String> {
        self.lines(
            "SELECT 'p ' || label || ' ' || json_array(x) FROM p
             UNION ALL
             SELECT 'm ' || label || ' ' || json_array(k, x, n) FROM m
             ORDER BY 1",
        )
        .await
    }

    /// The labels of the rows, in the order of their tables and keys.
    async fn labels(&mut self) -> Vec<String> {
        self.lines(
            "SELECT label FROM (SELECT 'm' AS t, k, x, n, label FROM m
                                UNION ALL SELECT 'p', '', x, 0, label FROM p)
             ORDER BY t, k, x, n",
        )
        .await
    }

    /// Snapshot the schema and every application and kernel row. Keep the
    /// storage types and exact values, including blobs and adjacent reals.
    async fn held(&mut self) -> Vec<String> {
        let mut tables = self
            .lines("SELECT name FROM main.sqlite_schema WHERE type = 'table' ORDER BY name")
            .await;
        tables.push("sqlite_schema".into());
        let mut out = Vec::new();
        for table in tables {
            let sql = format!("SELECT * FROM main.{}", support::quoted(&table));
            for row in support::rows(&mut self.conn, &sql, &[]).await {
                out.push(format!("{table} {row:?}"));
            }
        }
        out.sort_unstable();
        out
    }

    /// Whether the kernel holds one record for each row, under the row's key.
    async fn recorded_as_rows(&mut self) -> bool {
        let keys = self
            .lines("SELECT collection || key FROM fongo_ids ORDER BY 1")
            .await;
        let rows = self
            .lines(
                "SELECT 'p' || json_array(x) FROM p UNION ALL
                 SELECT 'm' || json_array(k, x, n) FROM m ORDER BY 1",
            )
            .await;
        keys == rows
    }

    /// Refusing install, collection of marked rows or an incoming change
    /// must leave the database untouched after each call.
    async fn refuses(&mut self) {
        let before = self.held().await;
        let installed = self.replica.install(&mut self.conn).await;
        assert!(
            matches!(&installed, Err(Error::RealKeys { .. })),
            "install answered {installed:?}"
        );
        assert_eq!(self.held().await, before, "install changed the database");
        let marked = !self.lines("SELECT key FROM fongo_dirty").await.is_empty();
        let collected = self.replica.collect(&mut self.conn).await;
        assert!(
            if marked {
                matches!(&collected, Err(Error::RealKeys { .. }))
            } else {
                collected.is_ok()
            },
            "collect answered {collected:?}"
        );
        assert_eq!(self.held().await, before, "collect changed the database");

        let x = Value::Real(42.25);
        let gid = Gid::derive("p", std::slice::from_ref(&x));
        let changes = [
            (DELETED, Value::Int(0)),
            ("x", x),
            ("label", Value::Text("remote".into())),
        ]
        .map(|(field, value)| Change {
            collection: "p".into(),
            gid,
            field: field.into(),
            value,
            clock: Hlc {
                wall_ms: 1_700_000_000_000,
                counter: 0,
                node: Gid::derive("remote", &[]),
            },
        });
        let applied = self.replica.apply(&mut self.conn, &changes).await;
        assert!(
            matches!(applied, Err(Error::RealKeys { .. })),
            "apply answered {applied:?}"
        );
        assert_eq!(self.held().await, before, "apply changed the database");
    }
}

async fn alike(d: &mut Device) -> bool {
    d.lines("SELECT json_array(0.1 + 0.2)").await == ["[0.30000000000000004]"]
}

#[tokio::test]
async fn snapshot_detects_changes_even_when_row_counts_stay_the_same() {
    let mut device = Device {
        conn: SqliteConnectOptions::new()
            .in_memory(true)
            .connect()
            .await
            .unwrap(),
        replica: Replica::new(registry()),
    };
    device
        .run("CREATE TABLE fongo_meta (value); INSERT INTO fongo_meta VALUES (x'00')")
        .await;
    let before = device.held().await;
    device.run("UPDATE fongo_meta SET value = x'01'").await;
    assert_ne!(device.held().await, before);
    device
        .run("CREATE TABLE p (x REAL); INSERT INTO p VALUES (0.3)")
        .await;
    let before = device.held().await;
    device.run("UPDATE p SET x = 0.1 + 0.2").await;
    assert_ne!(device.held().await, before);
}

/// Two releases can print reals alike. Check the actual connection against
/// the requested amalgamation even on a host with its own SQLite installed.
async fn check_source(conn: &mut SqliteConnection) {
    let Some(header) = std::env::var_os("FONGO_SQLITE_HEADER") else {
        return;
    };
    let text = std::fs::read_to_string(header).expect("read the requested sqlite3.h");
    let expected = text
        .lines()
        .find_map(|line| {
            let definition = line.strip_prefix("#define SQLITE_SOURCE_ID ")?;
            definition.split('"').nth(1)
        })
        .expect("SQLITE_SOURCE_ID in sqlite3.h");
    let linked: String = sqlx::query_scalar("SELECT sqlite_source_id()")
        .fetch_one(conn)
        .await
        .unwrap();
    assert_eq!(linked, expected, "linked SQLite differs from SQLITE_SRC");
}

#[tokio::test]
async fn the_linked_sqlite_matches_the_requested_source() {
    let mut conn = SqliteConnectOptions::new()
        .in_memory(true)
        .connect()
        .await
        .unwrap();
    check_source(&mut conn).await;
}

/// Two devices exchanging everything until neither sends more.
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

const MADE: &str = "INSERT INTO p VALUES (0.1 + 0.2, 'a'), (0.3, 'b'), (1.0 / 3, 'c'),
        (1e15 + 0.5, 'd'), (1e15, 'e'), (2.0 / 3, 'f'), (0.5, 'g'), (1.7976931348623157e308, 'top');
    INSERT INTO m VALUES ('a', 0.1 + 0.2, 1, 'ma'), ('a', 0.3, 1, 'mb'), ('b', 1e16 + 2, 9007199254740993, 'mc'),
        ('b', 1e16, 9007199254740993, 'md')";

const WRITTEN: &str = "UPDATE p SET label = 'a2' WHERE label = 'a';
    UPDATE p SET label = 'e2' WHERE label = 'e';
    DELETE FROM p WHERE label = 'c';
    UPDATE p SET x = 7.5 WHERE label = 'f';
    INSERT INTO p VALUES (0.1 + 0.7, 'h');
    DELETE FROM p WHERE label = 'top';
    UPDATE m SET label = 'mb2' WHERE label = 'mb';
    DELETE FROM m WHERE label = 'mc'";

/// What an earlier build under fifteen digits would hold: each record under the text this SQLite
/// writes for it, one for two rows it writes alike, the one first in order kept; and its layout.
const FIFTEEN: &str = "CREATE TEMP TABLE fifteen AS SELECT collection, key,
        CASE collection WHEN 'p' THEN json_array(json_extract(key, '$[0]'))
        ELSE json_array(json_extract(key, '$[0]'), json_extract(key, '$[1]'),
            json_extract(key, '$[2]')) END AS written FROM fongo_ids;
    UPDATE OR IGNORE fongo_ids SET key = (SELECT written FROM temp.fifteen f
        WHERE f.collection = fongo_ids.collection AND f.key = fongo_ids.key);
    DELETE FROM fongo_ids WHERE key NOT IN (SELECT written FROM temp.fifteen f
        WHERE f.collection = fongo_ids.collection);
    UPDATE fongo_meta SET value = 6 WHERE key = 'layout'";

/// Writes to the file `FONGO_RELEASES_WAY` names how the SQLite linked writes a real: with
/// `seventeen` digits where they are needed, as SQLite 3.54.1, or with `fifteen`.
#[tokio::test]
#[ignore = "asked by make test-sqlite-pair"]
async fn way() {
    let mut device = Device {
        conn: SqliteConnectOptions::new()
            .in_memory(true)
            .connect()
            .await
            .unwrap(),
        replica: Replica::new(registry()),
    };
    check_source(&mut device.conn).await;
    let way = if alike(&mut device).await {
        "seventeen"
    } else {
        "fifteen"
    };
    let file = std::env::var_os("FONGO_RELEASES_WAY").expect("FONGO_RELEASES_WAY");
    std::fs::write(file, way).unwrap();
}

#[tokio::test]
#[ignore = "a stage of make test-sqlite-pair"]
async fn stage() {
    let stage: u32 = std::env::var("FONGO_RELEASES_STAGE")
        .expect("FONGO_RELEASES_STAGE")
        .parse()
        .unwrap();
    let (mut u, mut v) = (Device::open("u").await, Device::open("v").await);
    check_source(&mut u.conn).await;
    assert_eq!(
        alike(&mut u).await,
        stage % 2 == 1,
        "stage {stage} runs under the wrong SQLite"
    );
    match stage {
        1 => {
            for d in [&mut u, &mut v] {
                d.replica.install(&mut d.conn).await.unwrap();
            }
            u.run(MADE).await;
            settle(&mut u, &mut v).await;
            assert_eq!(u.rows().await, v.rows().await);
            assert!(u.recorded_as_rows().await && v.recorded_as_rows().await);
        }
        2 => {
            u.refuses().await;
            v.refuses().await;
            u.run(WRITTEN).await;
            v.run("UPDATE p SET label = 'b2' WHERE label = 'b'").await;
            u.refuses().await;
            v.refuses().await;
            u.run(FIFTEEN).await;
        }
        3 => {
            for d in [&mut u, &mut v] {
                d.replica.install(&mut d.conn).await.unwrap();
            }
            settle(&mut u, &mut v).await;
            v.run("UPDATE p SET label = label || '!' WHERE label IN ('a2', 'b2', 'd', 'e2')")
                .await;
            v.run("UPDATE m SET label = label || '!'").await;
            settle(&mut u, &mut v).await;
            assert_eq!(u.rows().await, v.rows().await);
            assert_eq!(
                u.labels().await,
                [
                    "mb2!", "ma!", "md!", "b2!", "a2!", "g", "h", "f", "e2!", "d!"
                ]
            );
            assert!(u.recorded_as_rows().await && v.recorded_as_rows().await);
        }
        4 => {
            u.refuses().await;
            v.refuses().await;
            u.run(
                "UPDATE p SET label = 'a3' WHERE label = 'a2!';
                   UPDATE p SET label = 'b3' WHERE label = 'b2!'",
            )
            .await;
            v.run(
                "DELETE FROM m WHERE label = 'ma!';
                   UPDATE m SET label = 'mb3' WHERE label = 'mb2!'",
            )
            .await;
            let marks = "SELECT collection || key FROM fongo_dirty";
            assert_eq!(u.lines(marks).await, ["p[0.3]"]);
            assert_eq!(v.lines(marks).await, [r#"m["a",0.3,1]"#]);
            u.refuses().await;
            v.refuses().await;
        }
        5 => {
            assert_ne!(u.rows().await, v.rows().await);
            settle(&mut u, &mut v).await;
            assert_eq!(u.rows().await, v.rows().await);
            assert_eq!(
                u.labels().await,
                ["mb3", "md!", "b3", "a3", "g", "h", "f", "e2!", "d!"]
            );
            assert!(u.recorded_as_rows().await && v.recorded_as_rows().await);
        }
        _ => panic!("no stage {stage}"),
    }
}
