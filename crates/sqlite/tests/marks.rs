//! Where local writes stand: a mark in the count of writes, and the writes after it that no
//! collect has taken or held back.

use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fongo_sync_sqlite::{Collection, Mark, Registry, Replica};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, Connection, SqliteConnection};

const SCHEMA: &str = "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, year INTEGER)";

fn replica() -> Replica {
    let registry = Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("year"),
    ])
    .unwrap();
    Replica::new(registry).with_max_envelope(Some(400))
}

fn wall() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

async fn run(conn: &mut SqliteConnection, sql: &str) {
    sqlx::query(sql).execute(conn).await.unwrap();
}

async fn memory() -> SqliteConnection {
    let mut conn = SqliteConnectOptions::from_str("sqlite::memory:")
        .unwrap()
        .connect()
        .await
        .unwrap();
    run(&mut conn, SCHEMA).await;
    conn
}

fn scratch(name: &str) -> PathBuf {
    let dir =
        Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("marks-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn too_long() -> String {
    format!("INSERT INTO books (title) VALUES ('{}')", "x".repeat(500))
}

const NOT_UTF8: &str = "INSERT INTO books (title) VALUES (CAST(x'ff41' AS TEXT))";

/// Collects everything, whole or in steps of one row.
async fn collect(replica: &Replica, conn: &mut SqliteConnection, steps: bool) {
    if steps {
        while replica.collect_step(conn, 1).await.unwrap().more {}
    } else {
        replica.collect(conn).await.unwrap();
    }
}

#[tokio::test]
async fn the_writes_after_a_mark_count_until_a_collect_takes_them() {
    let mut c = memory().await;
    let r = replica();
    r.install(&mut c).await.unwrap();
    let first = r.mark(&mut c).await.unwrap();
    assert_eq!(r.unsent_since(&mut c, &first).await.unwrap(), None);

    let before = wall();
    run(&mut c, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
    let after = wall();
    let (a, b) = r.unsent_since(&mut c, &first).await.unwrap().unwrap();
    assert!(
        before <= a && a == b && b <= after,
        "{before} {a} {b} {after}"
    );

    let second = r.mark(&mut c).await.unwrap();
    assert!(first < second);
    assert_eq!(r.unsent_since(&mut c, &second).await.unwrap(), None);
    run(&mut c, "UPDATE books SET year = 1871").await;
    let (from_first, to) = r.unsent_since(&mut c, &first).await.unwrap().unwrap();
    let (from_second, _) = r.unsent_since(&mut c, &second).await.unwrap().unwrap();
    // The update marks the row again: it now waits from its last write.
    assert!(from_first >= b && from_first == from_second && from_second == to);

    r.collect(&mut c).await.unwrap();
    assert_eq!(r.unsent_since(&mut c, &first).await.unwrap(), None);
}

#[tokio::test]
async fn a_row_held_back_is_left_out_until_it_is_written_again() {
    for steps in [false, true] {
        let mut c = memory().await;
        let r = replica();
        r.install(&mut c).await.unwrap();
        let mark = r.mark(&mut c).await.unwrap();
        run(&mut c, &too_long()).await;
        run(&mut c, NOT_UTF8).await;
        // No collect has looked at them: a sync is due to try.
        assert!(r.unsent_since(&mut c, &mark).await.unwrap().is_some());
        collect(&r, &mut c, steps).await;
        assert_eq!(r.uncollected_rows(&mut c, 10).await.unwrap(), 2);
        assert_eq!(
            r.unsent_since(&mut c, &mark).await.unwrap(),
            None,
            "{steps}"
        );
        r.apply(&mut c, &[]).await.unwrap();
        assert_eq!(
            r.unsent_since(&mut c, &mark).await.unwrap(),
            None,
            "{steps}"
        );

        let before = wall();
        run(&mut c, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
        let (first, _) = r.unsent_since(&mut c, &mark).await.unwrap().unwrap();
        assert!(first >= before, "{steps}: {first} {before}");
        collect(&r, &mut c, steps).await;
        assert_eq!(
            r.unsent_since(&mut c, &mark).await.unwrap(),
            None,
            "{steps}"
        );

        run(&mut c, "UPDATE books SET title = 'Romola' WHERE id = 1").await;
        assert!(r.unsent_since(&mut c, &mark).await.unwrap().is_some());
        collect(&r, &mut c, steps).await;
        assert_eq!(r.uncollected_rows(&mut c, 10).await.unwrap(), 1);
        assert_eq!(
            r.unsent_since(&mut c, &mark).await.unwrap(),
            None,
            "{steps}"
        );
    }
}

/// A step takes rows an upgrade numbered alike together, and one it holds back among them is
/// left out after it, while a row written later still counts.
#[tokio::test]
async fn a_row_held_among_rows_of_one_number_is_left_out_after_a_step() {
    let mut c = memory().await;
    let r = replica();
    r.install(&mut c).await.unwrap();
    let mark = r.mark(&mut c).await.unwrap();
    run(&mut c, NOT_UTF8).await;
    run(&mut c, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
    run(
        &mut c,
        "UPDATE fongo_dirty SET seq = (SELECT max(seq) FROM fongo_dirty)",
    )
    .await;
    std::thread::sleep(Duration::from_millis(5));
    run(&mut c, "INSERT INTO books (title) VALUES ('Romola')").await;
    assert!(r.collect_step(&mut c, 1).await.unwrap().more);
    assert_eq!(r.uncollected_rows(&mut c, 10).await.unwrap(), 2);
    let (first, last) = r.unsent_since(&mut c, &mark).await.unwrap().unwrap();
    assert_eq!(first, last);
}

#[tokio::test]
async fn rows_a_first_install_found_are_not_writes() {
    let mut c = memory().await;
    for title in ["Middlemarch", "Romola", "Felix Holt"] {
        run(
            &mut c,
            &format!("INSERT INTO books (title) VALUES ('{title}')"),
        )
        .await;
    }
    let r = replica();
    assert!(r.install_step(&mut c, 1).await.unwrap().more);
    let any = Mark {
        node: [0; 16],
        written: 0,
    };
    assert_eq!(r.unsent_since(&mut c, &any).await.unwrap(), None);
    run(
        &mut c,
        "INSERT INTO books (title) VALUES ('Daniel Deronda')",
    )
    .await;
    assert!(r.unsent_since(&mut c, &any).await.unwrap().is_some());
}

#[tokio::test]
async fn a_mark_kept_across_a_restart_answers_the_same_and_an_uninstall_starts_again() {
    let path = scratch("restart").join("a.db");
    let r = replica();
    let mut c = SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(true)
        .connect()
        .await
        .unwrap();
    run(&mut c, SCHEMA).await;
    r.install(&mut c).await.unwrap();
    let mark = r.mark(&mut c).await.unwrap();
    run(&mut c, &too_long()).await;
    run(&mut c, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
    r.collect(&mut c).await.unwrap();
    run(&mut c, "INSERT INTO books (title) VALUES ('Romola')").await;
    let answer = r.unsent_since(&mut c, &mark).await.unwrap();
    assert!(answer.is_some());
    let kept = (mark.node, mark.written);
    c.close().await.unwrap();

    let mut c = SqliteConnectOptions::new()
        .filename(&path)
        .connect()
        .await
        .unwrap();
    let mark = Mark {
        node: kept.0,
        written: kept.1,
    };
    assert_eq!(r.unsent_since(&mut c, &mark).await.unwrap(), answer);
    assert_eq!(r.mark(&mut c).await.unwrap().node, mark.node);

    r.uninstall(&mut c).await.unwrap();
    r.install(&mut c).await.unwrap();
    let fresh = r.mark(&mut c).await.unwrap();
    assert_ne!(fresh.node, mark.node);
    assert_eq!(mark.partial_cmp(&fresh), None);
    assert_eq!(r.unsent_since(&mut c, &mark).await.unwrap(), None);
    run(&mut c, "INSERT INTO books (title) VALUES ('Felix Holt')").await;
    assert!(r.unsent_since(&mut c, &mark).await.unwrap().is_some());
}

/// An install that finds the count of writes lost puts it past every mark, and no write counted
/// after that reads as one a collect looked at.
#[tokio::test]
async fn writes_after_an_install_that_mends_the_count_are_counted() {
    let mut c = memory().await;
    let r = replica();
    r.install(&mut c).await.unwrap();
    let mark = r.mark(&mut c).await.unwrap();
    run(&mut c, &too_long()).await;
    for title in ["Middlemarch", "Romola", "Felix Holt"] {
        run(
            &mut c,
            &format!("INSERT INTO books (title) VALUES ('{title}')"),
        )
        .await;
    }
    r.collect(&mut c).await.unwrap();
    run(&mut c, "DELETE FROM fongo_meta WHERE key = 'written'").await;
    r.install(&mut c).await.unwrap();
    assert_eq!(r.unsent_since(&mut c, &mark).await.unwrap(), None);
    run(
        &mut c,
        "INSERT INTO books (title) VALUES ('Daniel Deronda')",
    )
    .await;
    let since_install = Mark {
        node: mark.node,
        written: 0,
    };
    assert!(
        r.unsent_since(&mut c, &since_install)
            .await
            .unwrap()
            .is_some()
    );
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn a_test_places_the_writes_after_a_mark_in_time() {
    let mut c = memory().await;
    let r = replica();
    r.install(&mut c).await.unwrap();
    let mark = r.mark(&mut c).await.unwrap();
    run(
        &mut c,
        "INSERT INTO books (title) VALUES ('Middlemarch'), ('Romola')",
    )
    .await;
    assert_eq!(r.date_writes(&mut c, &mark, 1_000).await.unwrap(), 2);
    assert_eq!(
        r.unsent_since(&mut c, &mark).await.unwrap(),
        Some((1_000, 1_000))
    );
    let later = r.mark(&mut c).await.unwrap();
    run(&mut c, "INSERT INTO books (title) VALUES ('Felix Holt')").await;
    assert_eq!(r.date_writes(&mut c, &later, 5_000).await.unwrap(), 1);
    assert_eq!(
        r.unsent_since(&mut c, &mark).await.unwrap(),
        Some((1_000, 5_000))
    );
}
