//! Where local writes stand: a mark in the count of writes, and what is yet to be delivered: the
//! writes after it that no collect has taken or held back, and the changes not acknowledged.

use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fongo_sync_sqlite::{Collection, Mark, Registry, Replica};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{AssertSqlSafe, ConnectOptions, Connection, SqliteConnection};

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
    sqlx::query(AssertSqlSafe(sql)).execute(conn).await.unwrap();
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

/// Collects everything, whole or in steps of one row, and acknowledges it, as a sync whose send
/// succeeded does.
async fn sync(replica: &Replica, conn: &mut SqliteConnection, steps: bool) {
    if steps {
        while replica.collect_step(conn, 1).await.unwrap().more {}
    } else {
        replica.collect(conn).await.unwrap();
    }
    delivered(replica, conn).await;
}

/// Acknowledges every change in the outbox.
async fn delivered(replica: &Replica, conn: &mut SqliteConnection) {
    let outbox = replica.outbox(conn, 1_000).await.unwrap();
    replica
        .acknowledge(conn, outbox.through, &outbox.changes)
        .await
        .unwrap();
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
    assert!(r.examined_mark(&mut c).await.unwrap() < second);
    assert_eq!(r.unsent_since(&mut c, &second).await.unwrap(), None);
    run(&mut c, "UPDATE books SET year = 1871").await;
    let (from_first, to) = r.unsent_since(&mut c, &first).await.unwrap().unwrap();
    let (from_second, _) = r.unsent_since(&mut c, &second).await.unwrap().unwrap();
    // The update marks the row again: it now waits from its last write.
    assert!(from_first >= b && from_first == from_second && from_second == to);

    sync(&r, &mut c, false).await;
    assert!(r.examined_mark(&mut c).await.unwrap() >= second);
    assert_eq!(r.unsent_since(&mut c, &first).await.unwrap(), None);
}

/// Changes a collect took that were never acknowledged, as after a send that failed, are
/// undelivered, as their clocks read, until they are, and are not writes after any mark.
#[tokio::test]
async fn changes_not_acknowledged_are_undelivered_until_they_are() {
    let mut c = memory().await;
    let r = replica();
    r.install(&mut c).await.unwrap();
    let before = wall();
    run(&mut c, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
    r.collect(&mut c).await.unwrap();
    let collected = wall();
    let any = Mark {
        node: [0; 16],
        written: 0,
    };
    assert_eq!(r.unsent_since(&mut c, &any).await.unwrap(), None);
    let (first, last) = r.undelivered(&mut c).await.unwrap().unwrap();
    assert!(
        before <= first && first <= last && last <= collected,
        "{before} {first} {last} {collected}"
    );

    std::thread::sleep(Duration::from_millis(2));
    run(&mut c, "INSERT INTO books (title) VALUES ('Romola')").await;
    let (written, _) = r.unsent_since(&mut c, &any).await.unwrap().unwrap();
    assert!(written > collected, "{written} {collected}");
    assert_eq!(r.undelivered(&mut c).await.unwrap(), Some((first, last)));

    delivered(&r, &mut c).await;
    assert_eq!(r.undelivered(&mut c).await.unwrap(), None);
    assert_eq!(
        r.unsent_since(&mut c, &any).await.unwrap(),
        Some((written, written))
    );
    sync(&r, &mut c, false).await;
    assert_eq!(r.unsent_since(&mut c, &any).await.unwrap(), None);
    assert_eq!(r.undelivered(&mut c).await.unwrap(), None);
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
        sync(&r, &mut c, steps).await;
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
        sync(&r, &mut c, steps).await;
        assert_eq!(
            r.unsent_since(&mut c, &mark).await.unwrap(),
            None,
            "{steps}"
        );

        run(&mut c, "UPDATE books SET title = 'Romola' WHERE id = 1").await;
        assert!(r.unsent_since(&mut c, &mark).await.unwrap().is_some());
        sync(&r, &mut c, steps).await;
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
    delivered(&r, &mut c).await;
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
    // The step adopted a found row: its change waits to be delivered, with the oldest clock.
    assert_eq!(r.undelivered(&mut c).await.unwrap(), Some((0, 0)));
    delivered(&r, &mut c).await;
    assert_eq!(r.undelivered(&mut c).await.unwrap(), None);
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
    // The install adopted the rows it found, with the oldest clock.
    assert_eq!(r.undelivered(&mut c).await.unwrap(), Some((0, 0)));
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
    sync(&r, &mut c, false).await;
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

/// A count of writes lost with no install since counts on past the writes collects looked at and
/// past the rows still marked, whatever mark it is asked of: counted again from 1, the writes once
/// it reached them would read as looked at, and come before writes made before them.
#[tokio::test]
async fn a_lost_count_counts_on_past_what_collects_looked_at() {
    for damage in [
        "DELETE FROM fongo_meta WHERE key = 'written'",
        "UPDATE fongo_meta SET value = 'many' WHERE key = 'written'",
    ] {
        for (before, steps) in [(1, false), (3, false), (3, true)] {
            let mut c = memory().await;
            let r = replica();
            r.install(&mut c).await.unwrap();
            for _ in 0..before {
                run(&mut c, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
            }
            sync(&r, &mut c, steps).await;
            let start = wall();
            run(&mut c, "INSERT INTO books (title) VALUES ('Felix Holt')").await;
            run(&mut c, damage).await;
            let fresh = r.mark(&mut c).await.unwrap();
            for n in 1..=before + 1 {
                run(&mut c, "INSERT INTO books (title) VALUES ('Romola')").await;
                let (first, last) = r
                    .unsent_since(&mut c, &fresh)
                    .await
                    .unwrap()
                    .unwrap_or_else(|| {
                        panic!("{damage}, {before}, {steps}: write {n} not counted")
                    });
                assert!(
                    start <= first && first <= last,
                    "{damage}, {before}, {steps}"
                );
            }
            let felix_holt = format!("[{}]", before + 1);
            let not_after: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM fongo_dirty
                  WHERE seq <= (SELECT seq FROM fongo_dirty WHERE key = ?1)",
            )
            .bind(&felix_holt)
            .fetch_one(&mut c)
            .await
            .unwrap();
            assert_eq!(not_after, 1, "{damage}, {before}, {steps}");
            sync(&r, &mut c, steps).await;
            assert_eq!(r.unsent_since(&mut c, &fresh).await.unwrap(), None);
        }
    }
}

/// A count of writes lost, mended by an install or not, counts on past a mark the application
/// kept: the writes since count.
#[tokio::test]
async fn a_lost_count_counts_on_past_a_kept_mark() {
    for mended in [false, true] {
        let mut c = memory().await;
        let r = replica();
        r.install(&mut c).await.unwrap();
        for title in ["Middlemarch", "Romola", "Felix Holt"] {
            run(
                &mut c,
                &format!("INSERT INTO books (title) VALUES ('{title}')"),
            )
            .await;
        }
        sync(&r, &mut c, false).await;
        let kept = r.mark(&mut c).await.unwrap();
        run(&mut c, "DELETE FROM fongo_meta WHERE key = 'written'").await;
        if mended {
            r.install(&mut c).await.unwrap();
        }
        assert_eq!(r.unsent_since(&mut c, &kept).await.unwrap(), None);
        let before = wall();
        run(
            &mut c,
            "INSERT INTO books (title) VALUES ('Daniel Deronda')",
        )
        .await;
        let now = r.mark(&mut c).await.unwrap();
        assert!(now.written > kept.written, "{mended}: {now:?} {kept:?}");
        let (first, last) = r
            .unsent_since(&mut c, &kept)
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("{mended}: the write since is not counted"));
        assert!(before <= first && first == last, "{mended}");
    }
}

/// A database put back from a copy older than a mark the application kept counts the writes
/// made after it was put back.
#[tokio::test]
async fn a_kept_mark_past_a_database_put_back_from_an_older_copy_counts_the_writes_since() {
    let dir = scratch("put-back");
    let (path, copy) = (dir.join("a.db"), dir.join("copy.db"));
    let options = SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(true);
    let r = replica();
    let mut c = options.connect().await.unwrap();
    run(&mut c, SCHEMA).await;
    r.install(&mut c).await.unwrap();
    run(&mut c, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
    sync(&r, &mut c, false).await;
    run(&mut c, &format!("VACUUM INTO '{}'", copy.display())).await;
    for title in ["Romola", "Felix Holt", "Adam Bede"] {
        run(
            &mut c,
            &format!("INSERT INTO books (title) VALUES ('{title}')"),
        )
        .await;
    }
    sync(&r, &mut c, false).await;
    let kept = r.mark(&mut c).await.unwrap();
    c.close().await.unwrap();

    std::fs::copy(&copy, &path).unwrap();
    let mut c = options.connect().await.unwrap();
    let (restored, times) = r.unsent_since_with_mark(&mut c, &kept).await.unwrap();
    assert!(restored < kept);
    assert_eq!(restored, r.mark(&mut c).await.unwrap());
    assert_eq!(times, None);
    assert_eq!(r.unsent_since(&mut c, &kept).await.unwrap(), None);
    let before = wall();
    run(&mut c, "INSERT INTO books (title) VALUES ('Silas Marner')").await;
    let (first, last) = r.unsent_since(&mut c, &kept).await.unwrap().unwrap();
    assert!(before <= first && first == last);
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

#[cfg(feature = "testing")]
#[tokio::test]
async fn observed_writes_use_one_snapshot_even_when_dates_run_backwards() {
    let dir = scratch("observed");
    let options = SqliteConnectOptions::new()
        .filename(dir.join("a.db"))
        .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
        .create_if_missing(true);
    let mut writer = options.connect().await.unwrap();
    run(&mut writer, SCHEMA).await;
    let r = replica();
    r.install(&mut writer).await.unwrap();
    let start = r.mark(&mut writer).await.unwrap();
    run(&mut writer, "INSERT INTO books (title) VALUES ('Romola')").await;
    r.date_writes(&mut writer, &start, 9000).await.unwrap();
    let observed = r.mark(&mut writer).await.unwrap();
    let mut reader = options.connect().await.unwrap();
    let mut tx = reader.begin().await.unwrap();
    assert_eq!(r.mark(&mut tx).await.unwrap(), observed);

    run(
        &mut writer,
        "INSERT INTO books (title) VALUES ('Middlemarch')",
    )
    .await;
    r.date_writes(&mut writer, &observed, 2000).await.unwrap();
    let current = r.mark(&mut writer).await.unwrap();
    let (mark, times) = r
        .unsent_since_observed(&mut tx, &start, &observed)
        .await
        .unwrap();
    let times = times.unwrap();
    assert_eq!(mark, observed);
    assert_eq!(
        (times.first, times.last, times.latest_new),
        (9000, 9000, None)
    );
    tx.rollback().await.unwrap();

    let mut foreign = observed;
    foreign.node[0] ^= 1;
    let ahead = Mark {
        written: current.written + 1,
        ..current
    };
    for (cut, expected) in [
        (observed, Some(2000)),
        (current, None),
        (start, Some(9000)),
        (foreign, Some(9000)),
        (ahead, Some(9000)),
    ] {
        let (mark, times) = r
            .unsent_since_observed(&mut reader, &start, &cut)
            .await
            .unwrap();
        let times = times.unwrap();
        assert_eq!(mark, current);
        assert_eq!(
            (times.first, times.last, times.latest_new),
            (2000, 9000, expected)
        );
    }
    let (_, times) = r
        .unsent_since_observed(&mut reader, &observed, &start)
        .await
        .unwrap();
    let times = times.unwrap();
    assert_eq!(
        (times.first, times.last, times.latest_new),
        (2000, 2000, Some(2000))
    );
    sync(&r, &mut writer, false).await;
    assert_eq!(
        r.unsent_since_observed(&mut reader, &start, &observed)
            .await
            .unwrap()
            .1,
        None
    );
}
