//! A connection that stores less in a value than SQLite does by default (`SQLITE_LIMIT_LENGTH`,
//! which an application may lower) could not keep every value another device writes. Every call
//! that writes refuses it before it changes anything, whenever the limit was lowered, and what a
//! build before that refusal kept aside on such a connection comes out whole once it is raised.

use std::ffi::c_int;
use std::path::{Path, PathBuf};

use fongo_sync_sqlite::{Collection, Error, Registry, Replica, Resume};
use libsqlite3_sys as ffi;
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{AssertSqlSafe, ConnectOptions, Connection, SqliteConnection};

mod support;

use support::statements::Statements;

const LOW: c_int = 50_000;
const FULL: c_int = 1_000_000_000;

const NOTES: &str = "CREATE TABLE notes (id INTEGER PRIMARY KEY, title TEXT, body TEXT)";

fn replica() -> Replica {
    let notes = Collection::minted("notes", "notes", "id");
    Replica::new(Registry::new(vec![notes.field("title").field("body")]).unwrap())
}

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("fongo-limit-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("a.db")
}

async fn connect(path: &Path) -> SqliteConnection {
    let options = SqliteConnectOptions::new().filename(path);
    options.create_if_missing(true).connect().await.unwrap()
}

async fn run(conn: &mut SqliteConnection, sql: &str) {
    sqlx::query(AssertSqlSafe(sql)).execute(conn).await.unwrap();
}

/// Sets the longest text or blob `conn` stores, and returns what it was.
async fn limit_length(conn: &mut SqliteConnection, bytes: c_int) -> c_int {
    let mut handle = support::lock(conn).await;
    // SAFETY: the handle is open and locked.
    unsafe {
        ffi::sqlite3_limit(
            handle.as_raw_handle().as_ptr(),
            ffi::SQLITE_LIMIT_LENGTH,
            bytes,
        )
    }
}

/// The schema and every row of the database.
async fn contents(conn: &mut SqliteConnection) -> Vec<String> {
    let mut out = Vec::new();
    let tables = "SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name";
    let mut tables: Vec<String> = sqlx::query_scalar(tables)
        .fetch_all(&mut *conn)
        .await
        .unwrap();
    tables.push("sqlite_schema".into());
    for table in tables {
        for row in support::rows(conn, &format!("SELECT * FROM \"{table}\""), &[]).await {
            out.push(format!("{table} {row:?}"));
        }
    }
    out
}

/// Every call that writes, by name.
const CALLS: &[&str] = &[
    "install",
    "install_step",
    "rescan",
    "suspend",
    "resume",
    "uninstall",
    "collect",
    "collect_step",
    "resend",
    "acknowledge",
    "acknowledge_recorded",
    "give_way",
    "apply",
    "declare_same",
    "release_bases",
    "record_max_envelope",
    "purge_step",
];

async fn call(name: &str, r: &Replica, c: &mut SqliteConnection) -> Result<(), Error> {
    match name {
        "install" => r.install(c).await.map(drop),
        "install_step" => r.install_step(c, 1).await.map(drop),
        "rescan" => r.rescan(c).await.map(drop),
        "suspend" => r.suspend(c).await.map(drop),
        "resume" => r.resume(c, Resume::Send).await.map(drop),
        "uninstall" => r.uninstall(c).await,
        "collect" => r.collect(c).await.map(drop),
        "collect_step" => r.collect_step(c, 1).await.map(drop),
        "resend" => r.resend(c).await.map(drop),
        "acknowledge" => r.acknowledge(c, i64::MAX, &[]).await,
        "acknowledge_recorded" => r.acknowledge_recorded(c, i64::MAX).await,
        "give_way" => r.give_way(c).await.map(drop),
        "apply" => r.apply(c, &[]).await.map(drop),
        "declare_same" => (r.declare_same(c, "notes", "[1]", "[2]").await).map(drop),
        "release_bases" => r.release_bases(c, i64::MAX).await,
        "record_max_envelope" => r.record_max_envelope(c, Some(1 << 20)).await.map(drop),
        "purge_step" => r.purge_step(c, u64::MAX, None, 1).await.map(drop),
        other => panic!("{other}"),
    }
}

fn refused(outcome: Result<(), Error>, context: &str) {
    assert!(
        matches!(
            outcome,
            Err(Error::LengthLimit { needed, allowed })
                if needed == i64::from(FULL) && allowed == i64::from(LOW)
        ),
        "{context}: {outcome:?}"
    );
}

/// Alone or in the application's transaction, on a database never installed, one with edits
/// collected and not, and one suspended.
#[tokio::test]
async fn every_call_that_writes_refuses_a_lowered_limit_and_changes_nothing() {
    let r = replica();
    for state in ["absent", "running", "suspended"] {
        let path = scratch(state);
        let mut c = connect(&path).await;
        run(&mut c, NOTES).await;
        run(&mut c, "INSERT INTO notes VALUES (1, 'a', 'one')").await;
        if state != "absent" {
            r.install(&mut c).await.unwrap();
            run(&mut c, "INSERT INTO notes VALUES (2, 'b', 'two')").await;
            r.collect(&mut c).await.unwrap();
            run(&mut c, "INSERT INTO notes VALUES (3, 'c', 'three')").await;
        }
        if state == "suspended" {
            r.suspend(&mut c).await.unwrap();
            run(&mut c, "UPDATE notes SET body = 'mine' WHERE id = 1").await;
        }
        for name in CALLS {
            // One that reads first, and says that there is nothing to record it in.
            if (state, *name) == ("absent", "record_max_envelope") {
                continue;
            }
            let context = format!("{state}, {name}");
            assert_eq!(limit_length(&mut c, LOW).await, FULL, "{context}");
            let (file, rows) = (std::fs::read(&path).unwrap(), contents(&mut c).await);
            refused(call(name, &r, &mut c).await, &context);
            assert_eq!(contents(&mut c).await, rows, "{context}");
            assert!(std::fs::read(&path).unwrap() == file, "{context}");
            // Asking left the limit as the application set it.
            assert_eq!(limit_length(&mut c, -1).await, LOW, "{context}");

            let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
            run(&mut tx, "INSERT INTO notes VALUES (9, 'z', 'nine')").await;
            let rows = contents(&mut tx).await;
            refused(call(name, &r, &mut tx).await, &context);
            assert_eq!(contents(&mut tx).await, rows, "{context}");
            run(&mut tx, "DELETE FROM notes WHERE id = 9").await;
            tx.commit().await.unwrap();
            limit_length(&mut c, FULL).await;
        }
        // Raised, the same connection goes on, and what was written meanwhile is there to send.
        if state == "suspended" {
            r.resume(&mut c, Resume::Send).await.unwrap();
        } else {
            r.install(&mut c).await.unwrap();
        }
        r.collect(&mut c).await.unwrap();
        let sent = r.outbox(&mut c, u32::MAX).await.unwrap().changes;
        let bodies = sent.iter().filter(|c| c.field == "body").count();
        let expected = ["absent", "running", "suspended"]
            .iter()
            .position(|s| *s == state);
        assert_eq!(bodies, [1, 3, 4][expected.unwrap()], "{state}");
        c.close().await.unwrap();
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }
}

/// The limit is each connection's own, and is asked at each call: lowered between two it is seen,
/// and it stops no other connection. Calls that only read go on, at no statement more.
#[tokio::test]
async fn a_limit_lowered_between_calls_is_seen_on_that_connection_alone() {
    let r = replica();
    let path = scratch("two");
    let mut one = connect(&path).await;
    let mut two = connect(&path).await;
    run(&mut one, NOTES).await;
    r.install(&mut one).await.unwrap();
    run(&mut one, "INSERT INTO notes VALUES (1, 'a', 'one')").await;
    r.collect(&mut one).await.unwrap();

    limit_length(&mut one, LOW).await;
    let statements = Statements::watch(&mut one).await;
    refused(call("collect", &r, &mut one).await, "between");
    assert_eq!(statements.count(), 0);
    assert!(r.outbox(&mut one, u32::MAX).await.unwrap().changes.len() > 1);
    assert_eq!(r.pending_rows(&mut one).await.unwrap(), 1);
    assert_eq!(r.long_rows(&mut one).await.unwrap(), 0);
    r.inspect(&mut one).await.unwrap();

    run(
        &mut two,
        "INSERT INTO notes VALUES (2, 'b', printf('%.*c', 200000, 'x'))",
    )
    .await;
    r.collect(&mut two).await.unwrap();
    refused(call("apply", &r, &mut one).await, "still");
    limit_length(&mut one, FULL - 1).await;
    let near = r.collect(&mut one).await;
    assert!(matches!(near, Err(Error::LengthLimit { .. })), "{near:?}");
    limit_length(&mut one, c_int::MAX).await;
    r.apply(&mut one, &[]).await.unwrap();
    std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
}

/// What the kernel cannot see: on a connection of the application's own with the limit lowered,
/// SQLite refuses to read or change a row longer than it, and deletes or replaces it all the same.
#[tokio::test]
async fn sqlite_itself_deletes_or_replaces_a_row_it_will_not_read_at_a_lowered_limit() {
    let r = replica();
    for (write, left) in [
        ("DELETE FROM notes", vec![]),
        ("REPLACE INTO notes VALUES (1, 'b', 'short')", vec![5]),
    ] {
        let mut c = connect(Path::new(":memory:")).await;
        run(&mut c, NOTES).await;
        r.install(&mut c).await.unwrap();
        let long = "INSERT INTO notes VALUES (1, 'a', printf('%.*c', 200000, 'x'))";
        run(&mut c, long).await;
        limit_length(&mut c, LOW).await;
        for sql in ["SELECT body FROM notes", "UPDATE notes SET title = 'b'"] {
            let refused = sqlx::query(sql).fetch_all(&mut c).await.unwrap_err();
            let code = refused.as_database_error().unwrap().code().unwrap();
            assert_eq!(code, ffi::SQLITE_TOOBIG.to_string(), "{sql}");
        }
        run(&mut c, write).await;
        let lengths: Vec<i64> = sqlx::query_scalar("SELECT length(body) FROM notes")
            .fetch_all(&mut c)
            .await
            .unwrap();
        assert_eq!(lengths, left);
    }
}

/// A database a build before the refusal wrote on such a connection: a value of a row shown kept
/// in pieces beside an edit that waits for it, and a row that waits whole for one. Refused as it
/// is, once the limit is raised it gives the value the edit waits for to the first apply or collect,
/// and every other to the first apply.
#[cfg(feature = "testing")]
#[tokio::test]
async fn what_was_kept_aside_at_a_lowered_limit_comes_out_whole_once_it_is_raised() {
    const SCHEMA: [&str; 2] = [
        NOTES,
        "CREATE TABLE scans (id INTEGER PRIMARY KEY, name TEXT, page TEXT NOT NULL)",
    ];
    const ROWS: &str = "SELECT title || ' ' || length(body) FROM notes
                        UNION ALL SELECT name || ' ' || length(page) FROM scans";
    let r = Replica::new(
        Registry::new(vec![
            Collection::minted("notes", "notes", "id")
                .field("title")
                .field("body")
                .together(&["title", "body"]),
            Collection::minted("scans", "scans", "id")
                .field("name")
                .field("page"),
        ])
        .unwrap(),
    );
    let before = r.clone().testing_a_lowered_length_limit();
    for applying in [true, false] {
        let mut one = connect(Path::new(":memory:")).await;
        let mut other = connect(Path::new(":memory:")).await;
        for c in [&mut one, &mut other] {
            for sql in SCHEMA {
                run(c, sql).await;
            }
            r.install(c).await.unwrap();
        }
        run(&mut one, "INSERT INTO notes VALUES (1, 'a', 'short')").await;
        r.collect(&mut one).await.unwrap();
        let first = r.outbox(&mut one, u32::MAX).await.unwrap();
        r.apply(&mut other, &first.changes).await.unwrap();
        for sql in [
            "UPDATE notes SET body = printf('%.*c', 200000, 'x')",
            "INSERT INTO scans VALUES (1, 's', printf('%.*c', 300000, 'y'))",
        ] {
            run(&mut one, sql).await;
        }
        r.collect(&mut one).await.unwrap();
        let sent = r.outbox(&mut one, u32::MAX).await.unwrap().changes;

        limit_length(&mut other, LOW).await;
        let applied = before.apply(&mut other, &sent).await.unwrap();
        assert_eq!(applied.waiting, 2);
        run(&mut other, "UPDATE notes SET title = 'mine'").await;
        assert_eq!(before.collect(&mut other).await.unwrap(), 0);
        let pieces = "SELECT count(*) FROM fongo_found WHERE batch = -3";
        let kept: i64 = sqlx::query_scalar(pieces)
            .fetch_one(&mut other)
            .await
            .unwrap();
        assert!(kept > 2, "{kept}");
        let rows = contents(&mut other).await;
        for name in CALLS {
            refused(call(name, &r, &mut other).await, name);
        }
        assert_eq!(contents(&mut other).await, rows);
        assert_eq!(r.long_rows(&mut other).await.unwrap(), 2);

        limit_length(&mut other, FULL).await;
        if applying {
            let applied = r.apply(&mut other, &[]).await.unwrap();
            assert!(applied.held.is_empty(), "{:?}", applied.held);
        }
        // That apply collected the edit already.
        let collected = r.collect(&mut other).await.unwrap();
        assert_eq!(collected > 0, !applying);
        let mine = r.outbox(&mut other, u32::MAX).await.unwrap().changes;
        r.apply(&mut one, &mine).await.unwrap();
        r.apply(&mut other, &[]).await.unwrap();
        for c in [&mut one, &mut other] {
            let shown: Vec<String> = sqlx::query_scalar(ROWS).fetch_all(&mut *c).await.unwrap();
            assert_eq!(shown, ["mine 200000", "s 300000"], "{applying}");
        }
        let left: i64 = sqlx::query_scalar(pieces)
            .fetch_one(&mut other)
            .await
            .unwrap();
        assert_eq!(left, 0);
    }
}
