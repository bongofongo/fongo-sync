//! What every entry point does before it works: it reads whether the kernel's tables are there,
//! of which layout, and whether capture is suspended, and refuses what it cannot do soundly in
//! that state, changing nothing. And every call that writes takes SQLite's write lock before it
//! reads, so another connection's write makes it wait rather than fail partway.

mod support;

use std::ffi::{CStr, CString, c_int, c_uint, c_void};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use fongo_sync_sqlite::core::{Change, Gid, Value};
use fongo_sync_sqlite::{Collection, Error, Registry, Replica, Resume};
use libsqlite3_sys as ffi;
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{AssertSqlSafe, ConnectOptions, SqliteConnection};
use support::Counted;
use support::statements::Statements;
use support::visits::Visits;
use support::world::World;

const SCHEMA: &[&str] = &[
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT NOT NULL, isbn TEXT UNIQUE)",
    "CREATE TABLE notes (
        id INTEGER PRIMARY KEY,
        book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
        body TEXT)",
];

fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("isbn")
            .identity(&["isbn"]),
        Collection::minted("notes", "notes", "id")
            .owner("book_id", "books")
            .field("body"),
    ])
    .unwrap()
}

async fn run(conn: &mut SqliteConnection, sql: &str) {
    sqlx::query(AssertSqlSafe(sql)).execute(conn).await.unwrap();
}

async fn database(world: &World, n: u64) -> SqliteConnection {
    let mut conn = world.connect(n).await;
    for sql in SCHEMA {
        run(&mut conn, sql).await;
    }
    conn
}

async fn titles(conn: &mut SqliteConnection) -> Vec<String> {
    sqlx::query_scalar("SELECT title FROM books ORDER BY id")
        .fetch_all(conn)
        .await
        .unwrap()
}

async fn sent(replica: &Replica, conn: &mut SqliteConnection) -> Vec<Change> {
    let outbox = replica.outbox(conn, u32::MAX).await.unwrap();
    replica
        .acknowledge(conn, outbox.through, &outbox.changes)
        .await
        .unwrap();
    outbox.changes
}

fn sends(changes: &[Change], title: &str) -> bool {
    changes
        .iter()
        .any(|c| c.field == "title" && c.value == Value::Text(title.into()))
}

/// Every object in the schema and every row of every table, the kernel's included.
async fn dump(conn: &mut SqliteConnection) -> Vec<String> {
    let mut out: Vec<String> = support::rows(conn, "SELECT * FROM sqlite_master", &[])
        .await
        .into_iter()
        .map(|row| format!("sqlite_master {row:?}"))
        .collect();
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY 1",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    for t in tables {
        for row in support::rows(conn, &format!("SELECT * FROM \"{t}\""), &[]).await {
            out.push(format!("{t} {row:?}"));
        }
    }
    out.sort();
    out
}

/// The application writes while suspended, as a migration would, and the process ends before it
/// resumes. The next open installs: that install is refused, and the resume it asks for sends
/// the write.
#[tokio::test]
async fn writes_made_while_suspended_are_not_lost_to_an_install() {
    let world = World::new(1);
    let mut c = database(&world, 0).await;
    let replica = Replica::new(registry());
    replica.install(&mut c).await.unwrap();
    run(&mut c, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
    replica.collect(&mut c).await.unwrap();
    sent(&replica, &mut c).await;
    replica.suspend(&mut c).await.unwrap();
    run(&mut c, "UPDATE books SET title = 'Middlemarch, a study'").await;
    let before = dump(&mut c).await;
    let installed = replica.install(&mut c).await;
    assert!(matches!(installed, Err(Error::Suspended)), "{installed:?}");
    let stepped = replica.install_step(&mut c, 10).await;
    assert!(matches!(stepped, Err(Error::Suspended)), "{stepped:?}");
    assert_eq!(dump(&mut c).await, before);
    assert!(replica.suspended(&mut c).await.unwrap());
    replica.resume(&mut c, Resume::Send).await.unwrap();
    assert!(!replica.suspended(&mut c).await.unwrap());
    replica.install(&mut c).await.unwrap();
    replica.collect(&mut c).await.unwrap();
    assert!(
        sends(&sent(&replica, &mut c).await, "Middlemarch, a study"),
        "the write made while suspended is sent"
    );
}

/// A transport's answer that comes once the database was rebuilt, or an older copy of it was put
/// back, names positions other changes wait at since: those stay to be sent, with an edit made
/// beside them, whichever statement of the acknowledgment is the last to run.
#[tokio::test]
async fn an_acknowledgment_of_what_a_database_held_before_drops_nothing_made_since() {
    for restored in [false, true] {
        for in_transaction in [false, true] {
            for stop in 1.. {
                let case = format!("restored: {restored}, {in_transaction}, stopped at {stop}");
                let world = World::new(41);
                let mut c = database(&world, 0).await;
                let replica = Replica::new(registry());
                replica.install(&mut c).await.unwrap();
                // What waits in the copy too was sent, and is dropped.
                run(&mut c, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
                replica.collect(&mut c).await.unwrap();
                let mut copy = world.copy(&mut c, 0).await;
                run(
                    &mut c,
                    "INSERT INTO books (title) VALUES ('Romola'), ('Felix Holt')",
                )
                .await;
                replica.collect(&mut c).await.unwrap();
                let old = replica.outbox(&mut c, u32::MAX).await.unwrap();
                if restored {
                    world.restore(&mut copy, &mut c).await;
                } else {
                    replica.uninstall(&mut c).await.unwrap();
                    run(&mut c, "DELETE FROM books").await;
                    replica.install(&mut c).await.unwrap();
                }
                run(
                    &mut c,
                    "INSERT INTO books (title) VALUES ('Emma'), ('Persuasion')",
                )
                .await;
                replica.collect(&mut c).await.unwrap();
                run(&mut c, "INSERT INTO books (title) VALUES ('Shirley')").await;
                let new = replica.outbox(&mut c, u32::MAX).await.unwrap();
                assert!(
                    !new.changes.is_empty() && new.through <= old.through,
                    "{case}"
                );

                if in_transaction {
                    run(&mut c, "BEGIN IMMEDIATE").await;
                }
                let statements = Statements::watch(&mut c).await;
                statements.stop_at(stop);
                let acknowledged = replica.acknowledge(&mut c, old.through, &old.changes).await;
                let ended = statements.count() < stop;
                statements.stop_at(0);
                // Some statements, such as a commit, run to their end though interrupted.
                assert!(acknowledged.is_ok() || !ended, "{case}: {acknowledged:?}");
                if in_transaction && acknowledged.is_ok() {
                    run(&mut c, "COMMIT").await;
                } else if in_transaction {
                    // SQLite may have ended it already, as it does for a write interrupted.
                    let _ = sqlx::query("ROLLBACK").execute(&mut c).await;
                }
                let waiting = replica.outbox(&mut c, u32::MAX).await.unwrap();
                let mut left = new.changes.clone();
                if acknowledged.is_ok() {
                    left.retain(|change| !old.changes.contains(change));
                    assert_eq!(left.len() < new.changes.len(), restored, "{case}");
                }
                assert_eq!(waiting.changes, left, "{case}");
                assert_eq!(waiting.through, new.through, "{case}");
                // Again, as after a lost answer, and then with what was sent since.
                replica
                    .acknowledge(&mut c, old.through, &old.changes)
                    .await
                    .unwrap();
                replica.collect(&mut c).await.unwrap();
                let taken = sent(&replica, &mut c).await;
                for title in ["Emma", "Persuasion", "Shirley"] {
                    assert!(sends(&taken, title), "{case}: {title}");
                }
                let left = replica.outbox(&mut c, u32::MAX).await.unwrap();
                assert!(left.changes.is_empty(), "{case}");
                if ended {
                    assert!(stop > 2, "{case}");
                    break;
                }
            }
        }
    }
}

/// The base of an edit still waiting to be sent is kept, though a transport releases bases through a
/// position it read before the database was rebuilt or an older copy of it put back: a change made
/// elsewhere without knowing the edit is still reported as a conflict with it.
#[tokio::test]
async fn releasing_the_bases_of_what_a_database_held_before_keeps_those_of_edits_not_yet_sent() {
    let registry = || {
        let books = Collection::minted("books", "books", "id")
            .field_reporting_conflicts("title")
            .field("isbn");
        Registry::new(vec![books]).unwrap()
    };
    for restored in [false, true] {
        let world = World::new(47);
        let (mut a, mut b) = (database(&world, 0).await, database(&world, 1).await);
        let replica = Replica::new(registry());
        replica.install(&mut a).await.unwrap();
        replica.install(&mut b).await.unwrap();
        run(&mut b, "INSERT INTO books (title) VALUES ('Emma')").await;
        replica.collect(&mut b).await.unwrap();
        let emma = sent(&replica, &mut b).await;
        replica.apply(&mut a, &emma).await.unwrap();
        let mut copy = world.copy(&mut a, 0).await;
        for title in ["Romola", "Felix Holt", "Shirley"] {
            run(
                &mut a,
                &format!("INSERT INTO books (title) VALUES ('{title}')"),
            )
            .await;
        }
        replica.collect(&mut a).await.unwrap();
        let old = replica.outbox(&mut a, u32::MAX).await.unwrap();
        if restored {
            world.restore(&mut copy, &mut a).await;
        } else {
            replica.uninstall(&mut a).await.unwrap();
            run(&mut a, "DELETE FROM books").await;
            replica.install(&mut a).await.unwrap();
            replica.apply(&mut a, &emma).await.unwrap();
        }
        run(&mut a, "UPDATE books SET title = 'Mine'").await;
        replica.collect(&mut a).await.unwrap();
        let new = replica.outbox(&mut a, u32::MAX).await.unwrap();
        assert!(!new.changes.is_empty() && new.through <= old.through);

        replica
            .acknowledge(&mut a, old.through, &old.changes)
            .await
            .unwrap();
        replica.release_bases(&mut a, old.through).await.unwrap();
        run(&mut b, "UPDATE books SET title = 'Theirs'").await;
        replica.collect(&mut b).await.unwrap();
        let theirs = sent(&replica, &mut b).await;
        let applied = replica.apply(&mut a, &theirs).await.unwrap();
        assert_eq!(applied.conflicts.len(), 1, "restored: {restored}");

        // Once it is sent, and the log read past it, its base goes.
        let new = sent(&replica, &mut a).await;
        assert!(sends(&new, "Mine"));
        replica.release_bases(&mut a, old.through).await.unwrap();
        run(&mut b, "UPDATE books SET title = 'Theirs again'").await;
        replica.collect(&mut b).await.unwrap();
        let theirs = sent(&replica, &mut b).await;
        let applied = replica.apply(&mut a, &theirs).await.unwrap();
        assert!(applied.conflicts.is_empty(), "restored: {restored}");
    }
}

/// Rows found as their collection is first installed are dated from no wall clock, in their order,
/// so an older copy of the database put back dates them again as the database it replaced did: a
/// value written there before that install waits at the position and the clock of the one sent, and
/// is told from it by the value alone. It stays to be sent.
#[tokio::test]
async fn an_acknowledgment_leaves_another_value_at_the_position_and_clock_of_one_sent() {
    let world = World::new(43);
    let mut c = world.connect(0).await;
    run(
        &mut c,
        "CREATE TABLE tags (tag TEXT NOT NULL PRIMARY KEY, colour TEXT)",
    )
    .await;
    run(&mut c, "INSERT INTO tags VALUES ('sea', 'blue')").await;
    let nothing = Replica::new(Registry::new(vec![]).unwrap());
    nothing.install(&mut c).await.unwrap();
    let mut copy = world.copy(&mut c, 0).await;
    let tags = Collection::natural("tags", "tags", &["tag"])
        .field("tag")
        .field("colour");
    let replica = Replica::new(Registry::new(vec![tags]).unwrap());
    replica.install(&mut c).await.unwrap();
    replica.collect(&mut c).await.unwrap();
    let old = replica.outbox(&mut c, u32::MAX).await.unwrap();

    world.restore(&mut copy, &mut c).await;
    run(&mut c, "UPDATE tags SET colour = 'green'").await;
    replica.install(&mut c).await.unwrap();
    replica.collect(&mut c).await.unwrap();
    let new = replica.outbox(&mut c, u32::MAX).await.unwrap();
    let colour = |changes: &[Change]| {
        let at = changes.iter().position(|c| c.field == "colour").unwrap();
        (at, changes[at].clone())
    };
    let ((sent_at, sent), (at, waits)) = (colour(&old.changes), colour(&new.changes));
    assert_eq!((at, new.through), (sent_at, old.through));
    assert_eq!((waits.gid, waits.clock), (sent.gid, sent.clock));
    assert_ne!(waits.value, sent.value);

    replica
        .acknowledge(&mut c, old.through, &old.changes)
        .await
        .unwrap();
    let left = replica.outbox(&mut c, u32::MAX).await.unwrap();
    assert_eq!(left.changes, [waits]);
}

/// An apply made while suspended would write a field the application wrote meanwhile without
/// recording that write anywhere; it is refused, and once resumed the write is sent.
#[tokio::test]
async fn an_apply_while_suspended_does_not_lose_a_write_to_the_same_field() {
    let world = World::new(2);
    let replica = Replica::new(registry());
    let mut a = database(&world, 0).await;
    let mut b = database(&world, 1).await;
    replica.install(&mut a).await.unwrap();
    replica.install(&mut b).await.unwrap();
    run(&mut a, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
    replica.collect(&mut a).await.unwrap();
    let first = sent(&replica, &mut a).await;
    replica.apply(&mut b, &first).await.unwrap();
    replica.suspend(&mut b).await.unwrap();
    run(&mut b, "UPDATE books SET title = 'quiet'").await;
    run(&mut a, "UPDATE books SET title = 'loud'").await;
    replica.collect(&mut a).await.unwrap();
    let second = sent(&replica, &mut a).await;
    let before = dump(&mut b).await;
    let applied = replica.apply(&mut b, &second).await;
    assert!(matches!(applied, Err(Error::Suspended)), "{applied:?}");
    assert_eq!(dump(&mut b).await, before);
    replica.resume(&mut b, Resume::Send).await.unwrap();
    replica.apply(&mut b, &second).await.unwrap();
    assert!(
        sends(&sent(&replica, &mut b).await, "quiet"),
        "the write made while suspended is sent: {:?}",
        titles(&mut b).await
    );
}

/// Suspending twice is suspending once; one resume ends it, and what was written meanwhile is
/// sent.
#[tokio::test]
async fn suspending_again_changes_nothing_and_one_resume_ends_it() {
    let world = World::new(3);
    let mut c = database(&world, 0).await;
    let replica = Replica::new(registry());
    replica.install(&mut c).await.unwrap();
    assert!(!replica.suspended(&mut c).await.unwrap());
    run(&mut c, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
    replica.collect(&mut c).await.unwrap();
    replica.suspend(&mut c).await.unwrap();
    run(&mut c, "UPDATE books SET title = 'Romola'").await;
    let before = dump(&mut c).await;
    replica.suspend(&mut c).await.unwrap();
    assert_eq!(dump(&mut c).await, before);
    assert!(replica.suspended(&mut c).await.unwrap());
    replica.resume(&mut c, Resume::Send).await.unwrap();
    assert!(!replica.suspended(&mut c).await.unwrap());
    replica.collect(&mut c).await.unwrap();
    assert!(sends(&sent(&replica, &mut c).await, "Romola"));
    run(&mut c, "UPDATE books SET title = 'Felix Holt'").await;
    replica.collect(&mut c).await.unwrap();
    assert!(sends(&sent(&replica, &mut c).await, "Felix Holt"));
}

/// Uninstalling a suspended replica leaves nothing of the suspension: installing again is a
/// fresh install that captures writes.
#[tokio::test]
async fn uninstalling_ends_a_suspension() {
    let world = World::new(4);
    let mut c = database(&world, 0).await;
    let replica = Replica::new(registry());
    replica.install(&mut c).await.unwrap();
    replica.suspend(&mut c).await.unwrap();
    replica.uninstall(&mut c).await.unwrap();
    assert!(!fongo_sync_sqlite::installed(&mut c).await.unwrap());
    replica.install(&mut c).await.unwrap();
    assert!(!replica.suspended(&mut c).await.unwrap());
    run(&mut c, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
    replica.collect(&mut c).await.unwrap();
    assert!(sends(&sent(&replica, &mut c).await, "Middlemarch"));
}

/// A resume when capture is not suspended is an install: rows written since the last collect
/// stay edits to send, whichever way it is asked to resume.
#[tokio::test]
async fn a_resume_when_not_suspended_keeps_uncollected_edits() {
    for how in [Resume::Send, Resume::Baseline] {
        let world = World::new(5);
        let mut c = database(&world, 0).await;
        let replica = Replica::new(registry());
        replica.install(&mut c).await.unwrap();
        run(&mut c, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
        replica.collect(&mut c).await.unwrap();
        sent(&replica, &mut c).await;
        run(&mut c, "UPDATE books SET title = 'Romola'").await;
        replica.resume(&mut c, how).await.unwrap();
        assert!(
            replica.inspect(&mut c).await.unwrap().pinned.is_empty(),
            "{how:?}"
        );
        replica.collect(&mut c).await.unwrap();
        assert!(
            sends(&sent(&replica, &mut c).await, "Romola"),
            "{how:?}: an edit collected by no one is sent"
        );
    }
}

/// A resume with no kernel tables is an install: the rows found are adopted as found, at the
/// oldest clocks, as an install adopts them.
#[tokio::test]
async fn a_resume_with_nothing_installed_is_an_install() {
    let installed = async |resume: bool| {
        let world = World::new(6);
        let mut c = database(&world, 0).await;
        run(&mut c, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
        let replica = Replica::new(registry());
        if resume {
            replica.suspend(&mut c).await.unwrap();
            replica.resume(&mut c, Resume::Send).await.unwrap();
        } else {
            replica.install(&mut c).await.unwrap();
        }
        replica.collect(&mut c).await.unwrap();
        (dump(&mut c).await, sent(&replica, &mut c).await)
    };
    assert_eq!(installed(true).await, installed(false).await);
}

/// An installed replica with a library collected and a row left to collect.
async fn installed(world: &World) -> (SqliteConnection, Replica) {
    let mut c = database(world, 0).await;
    let replica = Replica::new(registry());
    replica.install(&mut c).await.unwrap();
    run(
        &mut c,
        "INSERT INTO books (title, isbn) VALUES ('Middlemarch', 'x')",
    )
    .await;
    run(
        &mut c,
        "INSERT INTO notes (book_id, body) VALUES (1, 'slow')",
    )
    .await;
    replica.collect(&mut c).await.unwrap();
    run(&mut c, "INSERT INTO books (title) VALUES ('Romola')").await;
    (c, replica)
}

#[tokio::test]
async fn rescan_rolls_back_with_the_callers_transaction_and_capture_continues() {
    let (mut conn, replica) = installed(&World::new(30)).await;
    sent(&replica, &mut conn).await;
    let before = dump(&mut conn).await;
    run(&mut conn, "BEGIN IMMEDIATE").await;
    run(
        &mut conn,
        "UPDATE books SET title = 'rolled back' WHERE id = 1",
    )
    .await;
    let report = replica.rescan(&mut conn).await.unwrap();
    assert!(!report.more);
    let out = replica.outbox(&mut conn, u32::MAX).await.unwrap();
    assert!(sends(&out.changes, "rolled back"));
    assert!(sends(&out.changes, "Romola"));
    run(&mut conn, "ROLLBACK").await;
    assert_eq!(dump(&mut conn).await, before);
    run(&mut conn, "UPDATE books SET title = 'kept' WHERE id = 1").await;
    replica.collect(&mut conn).await.unwrap();
    let out = sent(&replica, &mut conn).await;
    assert!(!sends(&out, "rolled back"));
    assert!(sends(&out, "Romola"));
    assert!(sends(&out, "kept"));
}

/// Every public entry point that reads or writes the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Call {
    Installed,
    InstalledWithRegistry,
    Install,
    InstallStep,
    Suspend,
    Suspended,
    Resume,
    Uninstall,
    Collect,
    CollectStep,
    Rescan,
    UncollectedRows,
    Outbox,
    Acknowledge,
    Apply,
    ReleaseBases,
    Merged,
    Made,
    WrittenHere,
    GidForKey,
    KeyForGid,
    GroupOf,
    GidOf,
    Inspect,
    Files,
    Refers,
    HeldFiles,
    NothingPending,
    PendingRows,
    KeptRows,
    LongRows,
    PurgeStep,
    InstalledState,
    /// [`fongo_sync_sqlite::installed_state`], which takes no registry.
    InstalledStateUnregistered,
    Mark,
    UnsentSince,
    Undelivered,
    #[cfg(feature = "testing")]
    DateWrites,
}

const CALLS: &[Call] = &[
    Call::Installed,
    Call::InstalledWithRegistry,
    Call::Install,
    Call::InstallStep,
    Call::Suspend,
    Call::Suspended,
    Call::Resume,
    Call::Uninstall,
    Call::Collect,
    Call::CollectStep,
    Call::Rescan,
    Call::UncollectedRows,
    Call::Outbox,
    Call::Acknowledge,
    Call::Apply,
    Call::ReleaseBases,
    Call::Merged,
    Call::Made,
    Call::WrittenHere,
    Call::GidForKey,
    Call::KeyForGid,
    Call::GroupOf,
    Call::GidOf,
    Call::Inspect,
    Call::Files,
    Call::Refers,
    Call::HeldFiles,
    Call::NothingPending,
    Call::PendingRows,
    Call::KeptRows,
    Call::LongRows,
    Call::PurgeStep,
    Call::InstalledState,
    Call::InstalledStateUnregistered,
    Call::Mark,
    Call::UnsentSince,
    Call::Undelivered,
    #[cfg(feature = "testing")]
    Call::DateWrites,
];

/// What a call returned: `Ok`, with the answer where it is a count or a flag, or the error.
async fn call(call: Call, replica: &Replica, conn: &mut SqliteConnection) -> String {
    let gid = Gid([7; 16]);
    let shown = |r: Result<String, Error>| match r {
        Ok(v) if v.is_empty() => "Ok".to_string(),
        Ok(v) => format!("Ok({v})"),
        Err(e) => format!("Err({e:?})"),
    };
    let none = |_| String::new();
    shown(match call {
        Call::Installed => fongo_sync_sqlite::installed(conn)
            .await
            .map(|v| v.to_string()),
        Call::InstalledWithRegistry => replica.installed(conn).await.map(|v| v.to_string()),
        Call::Install => replica.install(conn).await.map(none),
        Call::InstallStep => replica.install_step(conn, 1).await.map(|_| String::new()),
        Call::Suspend => replica.suspend(conn).await.map(none),
        Call::Suspended => replica.suspended(conn).await.map(|v| v.to_string()),
        Call::Resume => replica.resume(conn, Resume::Send).await.map(none),
        Call::Uninstall => replica.uninstall(conn).await.map(none),
        Call::Rescan => replica.rescan(conn).await.map(|_| String::new()),
        Call::Collect => replica.collect(conn).await.map(|_| String::new()),
        Call::CollectStep => replica
            .collect_step(conn, 1)
            .await
            .counted()
            .map(|_| String::new()),
        Call::UncollectedRows => replica
            .uncollected_rows(conn, 10)
            .await
            .map(|v| v.to_string()),
        Call::Outbox => replica.outbox(conn, 10).await.map(|_| String::new()),
        Call::Acknowledge => replica.acknowledge(conn, 1, &[]).await.map(none),
        Call::Apply => replica.apply(conn, &[]).await.map(|_| String::new()),
        Call::ReleaseBases => replica.release_bases(conn, 1).await.map(none),
        Call::Merged => replica
            .merged(conn, "books", gid)
            .await
            .map(|_| String::new()),
        Call::Made => replica
            .made(conn, "books", gid)
            .await
            .map(|_| String::new()),
        Call::WrittenHere => replica
            .written_here(conn, "books", gid, &["title"])
            .await
            .map(|_| String::new()),
        Call::GidForKey => replica
            .gid_for_key(conn, "books", "[1]")
            .await
            .map(|_| String::new()),
        Call::KeyForGid => replica
            .key_for_gid(conn, "books", gid)
            .await
            .map(|_| String::new()),
        Call::GroupOf => replica
            .group_of(conn, "books", gid)
            .await
            .map(|_| String::new()),
        Call::GidOf => replica
            .gid_of(conn, "books", 1)
            .await
            .map(|_| String::new()),
        Call::Inspect => replica.inspect(conn).await.map(|_| String::new()),
        Call::Files => replica.files(conn, None, 10).await.map(|_| String::new()),
        Call::Refers => replica
            .refers(conn, &[fongo_sync_sqlite::FileRef::of(b"Middlemarch").hash])
            .await
            .map(|_| String::new()),
        Call::HeldFiles => replica.files_to_claim(conn).await.map(|_| String::new()),
        Call::NothingPending => replica.nothing_pending(conn).await.map(|v| v.to_string()),
        Call::PendingRows => replica.pending_rows(conn).await.map(|v| v.to_string()),
        Call::KeptRows => replica.kept_rows(conn).await.map(|v| v.to_string()),
        Call::LongRows => replica.long_rows(conn).await.map(|v| v.to_string()),
        Call::PurgeStep => replica
            .purge_step(conn, u64::MAX, None, 10)
            .await
            .map(|_| String::new()),
        Call::InstalledState => replica
            .installed_state(conn)
            .await
            .map(|v| format!("{v:?}")),
        Call::InstalledStateUnregistered => fongo_sync_sqlite::installed_state(conn)
            .await
            .map(|v| format!("{v:?}")),
        Call::Mark => replica.mark(conn).await.map(|_| String::new()),
        Call::UnsentSince => replica
            .unsent_since(conn, &MARK)
            .await
            .map(|_| String::new()),
        Call::Undelivered => replica.undelivered(conn).await.map(|_| String::new()),
        #[cfg(feature = "testing")]
        Call::DateWrites => replica
            .date_writes(conn, &MARK, 1)
            .await
            .map(|_| String::new()),
    })
}

/// A mark of no node, before every write.
const MARK: fongo_sync_sqlite::Mark = fongo_sync_sqlite::Mark {
    node: [0; 16],
    written: 0,
};

/// The state of the database a call meets.
#[derive(Debug, Clone, Copy)]
enum Laid {
    Installed,
    Suspended,
    /// Kernel tables of a layout one past this build's.
    Newer,
    /// Kernel tables of layout 3, laid down as the upgrade tests lay them.
    Older,
    /// Kernel tables of layout 4, laid down as the upgrade tests lay them.
    OlderFour,
    /// Kernel tables of layout 5, laid down as the upgrade tests lay them.
    OlderFive,
    /// Kernel tables of layout 6, laid down as the upgrade tests lay them.
    OlderSix,
    /// Kernel tables of layout 7, laid down as the upgrade tests lay them.
    OlderSeven,
    /// Kernel tables of layout 8, laid down as the upgrade tests lay them.
    OlderEight,
    /// Kernel tables of layout 2, which this build does not upgrade.
    Unknown,
    /// Kernel tables that record no layout.
    Unrecorded,
    /// No kernel tables.
    Absent,
    /// No kernel tables, but the client's own.
    ClientOnly,
    /// Kernel tables without `fongo_meta`.
    NoMeta,
    /// Kernel tables without `fongo_dirty`.
    NoDirty,
    /// Kernel tables without `fongo_ids`.
    NoIds,
    /// Every capture trigger dropped by hand, and no suspension recorded.
    TriggersLost,
    /// A suspension recorded with a value no build writes.
    OddFlag,
}

/// Drops the kernel's triggers whose names are like `like`.
async fn drop_triggers(conn: &mut SqliteConnection, like: &str) {
    let names: Vec<String> = sqlx::query_scalar(
        "SELECT name FROM sqlite_master WHERE type = 'trigger' AND name LIKE ?1",
    )
    .bind(like)
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    assert!(!names.is_empty(), "no trigger like {like}");
    for name in names {
        run(conn, &format!("DROP TRIGGER \"{name}\"")).await;
    }
}

/// Both forms of `installed_state` name the collections whose capture is lost in name order,
/// whatever order the registry declares them in.
#[tokio::test]
async fn both_installed_states_name_lost_collections_in_name_order() {
    let world = World::new(67);
    let mut c = world.connect(0).await;
    for sql in [
        "CREATE TABLE zines (id INTEGER PRIMARY KEY, title TEXT)",
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)",
    ] {
        run(&mut c, sql).await;
    }
    let replica = Replica::new(
        Registry::new(vec![
            Collection::minted("zines", "zines", "id").field("title"),
            Collection::minted("books", "books", "id").field("title"),
        ])
        .unwrap(),
    );
    replica.install(&mut c).await.unwrap();
    drop_triggers(&mut c, "fongo_zines_ai").await;
    drop_triggers(&mut c, "fongo_books_ai").await;
    let lost =
        fongo_sync_sqlite::Installed::Suspended(fongo_sync_sqlite::Suspension::CaptureLost(vec![
            "books".into(),
            "zines".into(),
        ]));
    assert_eq!(replica.installed_state(&mut c).await.unwrap(), lost);
    assert_eq!(
        fongo_sync_sqlite::installed_state(&mut c).await.unwrap(),
        lost
    );
}

async fn laid(state: Laid) -> (SqliteConnection, Replica) {
    let world = World::new(7);
    if let Laid::Absent | Laid::ClientOnly = state {
        let mut c = database(&world, 0).await;
        if let Laid::ClientOnly = state {
            run(
                &mut c,
                "CREATE TABLE fongo_client_state (library BLOB PRIMARY KEY)",
            )
            .await;
        }
        return (c, Replica::new(registry()));
    }
    let (mut c, replica) = installed(&world).await;
    if let Laid::Older | Laid::OlderFour | Laid::OlderFive = state {
        support::unnumbered_marks(&mut c).await;
    }
    if let Laid::OlderSix | Laid::OlderSeven = state {
        support::uncleared_marks(&mut c).await;
    }
    if let Laid::OlderEight = state {
        support::unindexed_outbox(&mut c).await;
    }
    let sql: &[&str] = match state {
        Laid::Installed | Laid::Absent | Laid::ClientOnly => &[],
        Laid::NoMeta => &["DROP TABLE fongo_meta"],
        Laid::NoDirty => &["DROP TABLE fongo_dirty"],
        Laid::NoIds => &["DROP TABLE fongo_ids"],
        Laid::TriggersLost => {
            drop_triggers(&mut c, "fongo%").await;
            &["UPDATE books SET title = 'Romola!' WHERE id = 2"]
        }
        Laid::OddFlag => &["INSERT INTO fongo_meta (key, value) VALUES ('suspended', 'x')"],
        Laid::Suspended => {
            replica.suspend(&mut c).await.unwrap();
            &["UPDATE books SET title = 'Romola!' WHERE id = 2"]
        }
        Laid::Newer => &["UPDATE fongo_meta SET value = 10 WHERE key = 'layout'"],
        Laid::OlderFive | Laid::OlderSeven | Laid::OlderEight => &[],
        Laid::OlderSix => &["UPDATE fongo_meta SET value = 6 WHERE key = 'layout'"],
        Laid::Older => &[
            "DROP TABLE fongo_found",
            "DROP INDEX fongo_shadow_files",
            "DROP INDEX fongo_foreign_files",
            "DROP INDEX fongo_pins_files",
            "ALTER TABLE fongo_pins DROP COLUMN shown",
            "UPDATE fongo_meta SET value = 3 WHERE key = 'layout'",
        ],
        Laid::OlderFour => &[
            "DROP INDEX fongo_shadow_files",
            "DROP INDEX fongo_foreign_files",
            "DROP INDEX fongo_pins_files",
            "ALTER TABLE fongo_pins DROP COLUMN shown",
            "UPDATE fongo_meta SET value = 4 WHERE key = 'layout'",
        ],
        Laid::Unknown => &["UPDATE fongo_meta SET value = 2 WHERE key = 'layout'"],
        Laid::Unrecorded => &["DELETE FROM fongo_meta WHERE key = 'layout'"],
    };
    for s in sql {
        run(&mut c, s).await;
    }
    (c, replica)
}

/// What `call` returns in `state`, and whether it must leave the database as it was.
fn expected(state: Laid, call: Call) -> (String, bool) {
    use Call::*;
    let refused = |e: &str| (format!("Err({e})"), true);
    let ok = |unchanged: bool| ("Ok".to_string(), unchanged);
    let read = matches!(
        call,
        Outbox
            | Merged
            | Made
            | WrittenHere
            | GidForKey
            | KeyForGid
            | GroupOf
            | GidOf
            | Inspect
            | Files
            | Refers
            | HeldFiles
            | Mark
            | UnsentSince
            | Undelivered
    );
    if call == InstalledState || call == InstalledStateUnregistered {
        let found = match state {
            Laid::Installed => "Current",
            Laid::Suspended | Laid::OddFlag => "Suspended(Recorded)",
            Laid::TriggersLost => "Suspended(CaptureLost([\"books\", \"notes\"]))",
            Laid::Newer => "Newer(10)",
            Laid::Older => "Older(3)",
            Laid::OlderFour => "Older(4)",
            Laid::OlderFive => "Older(5)",
            Laid::OlderSix => "Older(6)",
            Laid::OlderSeven => "Older(7)",
            Laid::OlderEight => "Older(8)",
            Laid::Unknown => "Unknown(Some(2))",
            Laid::Unrecorded => "Unknown(None)",
            Laid::Absent | Laid::ClientOnly => "Absent",
            Laid::NoMeta | Laid::NoDirty | Laid::NoIds => "Partial",
        };
        return (format!("Ok({found})"), true);
    }
    match state {
        Laid::Installed => match call {
            Installed | InstalledWithRegistry => ("Ok(true)".into(), true),
            Suspended => ("Ok(false)".into(), true),
            UncollectedRows => ("Ok(1)".into(), true),
            // The one not collected, and the two whose changes wait in the outbox.
            PendingRows | KeptRows => ("Ok(3)".into(), true),
            LongRows => ("Ok(0)".into(), true),
            NothingPending => ("Ok(false)".into(), true),
            _ => ok(read),
        },
        Laid::Suspended | Laid::TriggersLost | Laid::OddFlag => match call {
            Install | InstallStep | Collect | CollectStep | Rescan | Apply | UncollectedRows
            | PendingRows | KeptRows | LongRows | PurgeStep => refused("Suspended"),
            Installed | InstalledWithRegistry | Suspended => ("Ok(true)".into(), true),
            NothingPending => ("Ok(false)".into(), true),
            // Without a record, suspending records one.
            Suspend => ok(!matches!(state, Laid::TriggersLost)),
            _ => ok(read),
        },
        Laid::NoMeta | Laid::NoDirty | Laid::NoIds => match call {
            Uninstall => ok(false),
            _ => ("Err(Corrupt(".into(), true),
        },
        Laid::Newer => refused("NewerLayout { found: 10, known: 9 }"),
        Laid::Older
        | Laid::OlderFour
        | Laid::OlderFive
        | Laid::OlderSix
        | Laid::OlderSeven
        | Laid::OlderEight => {
            match call {
                // A suspend upgrades the layout, as an install does.
                Install | InstallStep | Resume | Uninstall | Suspend => ok(false),
                Suspended => ("Ok(false)".into(), true),
                _ if matches!(state, Laid::Older) => refused("OlderLayout { found: 3, known: 9 }"),
                _ if matches!(state, Laid::OlderFour) => {
                    refused("OlderLayout { found: 4, known: 9 }")
                }
                _ if matches!(state, Laid::OlderFive) => {
                    refused("OlderLayout { found: 5, known: 9 }")
                }
                _ if matches!(state, Laid::OlderSix) => {
                    refused("OlderLayout { found: 6, known: 9 }")
                }
                _ if matches!(state, Laid::OlderSeven) => {
                    refused("OlderLayout { found: 7, known: 9 }")
                }
                _ => refused("OlderLayout { found: 8, known: 9 }"),
            }
        }
        Laid::Unknown => match call {
            Uninstall => ok(false),
            _ => refused("UnknownLayout { found: Some(2), known: 9 }"),
        },
        Laid::Unrecorded => match call {
            Uninstall => ok(false),
            _ => refused("UnknownLayout { found: None, known: 9 }"),
        },
        Laid::Absent | Laid::ClientOnly => match call {
            Install | InstallStep | Resume => ok(false),
            Suspend => ok(true),
            // It removes the client's tables too.
            Uninstall => ok(matches!(state, Laid::Absent)),
            Installed | InstalledWithRegistry => ("Ok(false)".into(), true),
            UncollectedRows | PendingRows | KeptRows | LongRows => ("Ok(0)".into(), true),
            _ => refused("NotInstalled"),
        },
    }
}

/// Every entry point in every state: what it returns, and that a refusal changes nothing.
#[tokio::test]
async fn every_call_in_every_state() {
    let mut failures = Vec::new();
    for state in [
        Laid::Installed,
        Laid::Suspended,
        Laid::Newer,
        Laid::Older,
        Laid::OlderFour,
        Laid::OlderFive,
        Laid::OlderSix,
        Laid::OlderSeven,
        Laid::OlderEight,
        Laid::Unknown,
        Laid::Unrecorded,
        Laid::Absent,
        Laid::ClientOnly,
        Laid::NoMeta,
        Laid::NoDirty,
        Laid::NoIds,
        Laid::TriggersLost,
        Laid::OddFlag,
    ] {
        for &c in CALLS {
            let (mut conn, replica) = laid(state).await;
            let before = dump(&mut conn).await;
            let got = call(c, &replica, &mut conn).await;
            let (want, unchanged) = expected(state, c);
            let matched = match want.strip_suffix('(') {
                Some(prefix) => got.starts_with(prefix),
                None => got == want,
            };
            if !matched {
                failures.push(format!("{state:?} {c:?}: {got}, not {want}"));
            }
            if unchanged && dump(&mut conn).await != before {
                failures.push(format!("{state:?} {c:?}: changed the database"));
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// Layouts 3 to 8 are upgraded by an install, and only then do the other calls work on them.
#[tokio::test]
async fn an_older_layout_works_once_installed() {
    for state in [
        Laid::Older,
        Laid::OlderFour,
        Laid::OlderFive,
        Laid::OlderSix,
        Laid::OlderSeven,
        Laid::OlderEight,
    ] {
        for &c in CALLS {
            let (mut conn, replica) = laid(state).await;
            replica.install(&mut conn).await.unwrap();
            let got = call(c, &replica, &mut conn).await;
            assert!(got.starts_with("Ok"), "{state:?} {c:?}: {got}");
        }
    }
}

/// A second connection that, when the watched one starts its first write, writes in turn: in WAL
/// mode it commits; in rollback-journal mode, where it cannot commit while the first reads, it
/// begins and holds the write lock, as a writer about to commit would.
struct Intruder {
    other: *mut ffi::sqlite3,
    sql: CString,
    fired: AtomicBool,
    outcome: Mutex<Option<c_int>>,
}

// SAFETY: the other connection is used by one thread at a time: the trace callback, then the
// test once the call it watched has returned.
unsafe impl Send for Intruder {}
unsafe impl Sync for Intruder {}

unsafe extern "C" fn intrude(
    _: c_uint,
    ctx: *mut c_void,
    stmt: *mut c_void,
    _: *mut c_void,
) -> c_int {
    // SAFETY: `ctx` is the intruder leaked for the life of the test, and `stmt` the statement
    // starting, whose text lives as long as it does.
    let state = unsafe { &*ctx.cast::<Intruder>() };
    let text = unsafe { ffi::sqlite3_sql(stmt.cast()) };
    if text.is_null() {
        return 0;
    }
    let text = unsafe { CStr::from_ptr(text) }
        .to_string_lossy()
        .to_ascii_uppercase();
    let writes = ["INSERT", "UPDATE", "DELETE", "DROP"]
        .iter()
        .any(|w| text.trim_start().starts_with(w));
    if writes && !state.fired.swap(true, Ordering::SeqCst) {
        // SAFETY: the other connection is open, and nothing else uses it meanwhile.
        let rc = unsafe {
            ffi::sqlite3_exec(
                state.other,
                state.sql.as_ptr(),
                None,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
        };
        *state.outcome.lock().unwrap() = Some(rc);
    }
    0
}

async fn trace(conn: &mut SqliteConnection, intruder: Option<&'static Intruder>) {
    let mut handle = support::lock(conn).await;
    let ctx = intruder.map_or(std::ptr::null_mut(), |i| {
        std::ptr::from_ref::<Intruder>(i)
            .cast_mut()
            .cast::<c_void>()
    });
    // SAFETY: the handle is locked; the intruder is leaked and outlives the connection.
    let status = unsafe {
        ffi::sqlite3_trace_v2(
            handle.as_raw_handle().as_ptr(),
            if intruder.is_some() {
                ffi::SQLITE_TRACE_STMT as c_uint
            } else {
                0
            },
            intruder.map(|_| intrude as _),
            ctx,
        )
    };
    assert_eq!(status, ffi::SQLITE_OK);
}

/// Every call that writes.
#[derive(Debug, Clone, Copy)]
enum Writer {
    Collect,
    CollectStep,
    Rescan,
    Apply,
    Install,
    InstallStep,
    Resume,
    Suspend,
    Uninstall,
    Acknowledge,
    ReleaseBases,
    PurgeStep,
}

const WRITERS: &[Writer] = &[
    Writer::Collect,
    Writer::CollectStep,
    Writer::Rescan,
    Writer::Apply,
    Writer::Install,
    Writer::InstallStep,
    Writer::Resume,
    Writer::Suspend,
    Writer::Uninstall,
    Writer::Acknowledge,
    Writer::ReleaseBases,
    Writer::PurgeStep,
];

async fn write(w: Writer, replica: &Replica, conn: &mut SqliteConnection) -> Result<(), Error> {
    match w {
        Writer::Rescan => replica.rescan(conn).await.map(drop),
        Writer::Collect => replica.collect(conn).await.map(drop),
        Writer::CollectStep => replica.collect_step(conn, 100).await.counted().map(drop),
        Writer::Apply => replica.apply(conn, &[]).await.map(drop),
        Writer::Install => replica.install(conn).await,
        Writer::InstallStep => replica.install_step(conn, 100).await.map(drop),
        Writer::Resume => replica.resume(conn, Resume::Send).await,
        Writer::Suspend => replica.suspend(conn).await,
        Writer::Uninstall => replica.uninstall(conn).await,
        Writer::Acknowledge => replica.acknowledge(conn, i64::MAX, &[]).await,
        Writer::ReleaseBases => replica.release_bases(conn, i64::MAX).await,
        Writer::PurgeStep => replica.purge_step(conn, u64::MAX, None, 10).await.map(drop),
    }
}

/// Where a writing call runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Around {
    /// With no transaction open: the call owns its transaction.
    Nothing,
    /// In the caller's transaction, begun with `BEGIN IMMEDIATE`.
    Immediate,
    /// In the caller's transaction, begun deferred and holding a read.
    Deferred,
}

/// Each writing call, while another connection writes between its first read and its first
/// write: owning its transaction, or in a caller's begun immediately, it has the lock already and
/// keeps the other out; in a caller's deferred transaction it cannot, and fails as SQLite fails a
/// read that cannot become a write.
#[tokio::test]
async fn a_writing_call_takes_the_lock_before_it_reads() {
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("guards-busy-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut failures = Vec::new();
    for journal in ["delete", "wal"] {
        for around in [Around::Nothing, Around::Immediate, Around::Deferred] {
            for &w in WRITERS {
                let path = dir.join(format!("{journal}-{around:?}-{w:?}.db"));
                let _ = std::fs::remove_file(&path);
                let options = SqliteConnectOptions::new()
                    .filename(&path)
                    .create_if_missing(true)
                    .foreign_keys(true)
                    .busy_timeout(std::time::Duration::from_secs(5));
                let mut a = options.connect().await.unwrap();
                run(&mut a, &format!("PRAGMA journal_mode = {journal}")).await;
                for sql in SCHEMA {
                    run(&mut a, sql).await;
                }
                run(&mut a, "CREATE TABLE other (x)").await;
                let replica = Replica::new(registry());
                replica.install(&mut a).await.unwrap();
                run(&mut a, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
                replica.collect(&mut a).await.unwrap();
                run(&mut a, "INSERT INTO books (title) VALUES ('Romola')").await;
                if matches!(w, Writer::Resume) {
                    replica.suspend(&mut a).await.unwrap();
                }
                let mut other = std::ptr::null_mut();
                let name = CString::new(path.to_str().unwrap()).unwrap();
                // SAFETY: `name` is a path, and `other` receives the handle.
                let rc = unsafe {
                    ffi::sqlite3_open_v2(
                        name.as_ptr(),
                        &mut other,
                        ffi::SQLITE_OPEN_READWRITE,
                        std::ptr::null(),
                    )
                };
                assert_eq!(rc, ffi::SQLITE_OK);
                let sql = if journal == "wal" {
                    "INSERT INTO other VALUES (1)"
                } else {
                    "BEGIN IMMEDIATE; INSERT INTO other VALUES (1)"
                };
                let intruder: &'static Intruder = Box::leak(Box::new(Intruder {
                    other,
                    sql: CString::new(sql).unwrap(),
                    fired: AtomicBool::new(false),
                    outcome: Mutex::new(None),
                }));
                match around {
                    Around::Nothing => {}
                    Around::Immediate => run(&mut a, "BEGIN IMMEDIATE").await,
                    Around::Deferred => {
                        run(&mut a, "BEGIN").await;
                        run(&mut a, "SELECT count(*) FROM books").await;
                    }
                }
                trace(&mut a, Some(intruder)).await;
                let result = write(w, &replica, &mut a).await;
                trace(&mut a, None).await;
                match around {
                    Around::Nothing => {}
                    Around::Immediate => run(&mut a, "COMMIT").await,
                    Around::Deferred => run(&mut a, "ROLLBACK").await,
                }
                // SAFETY: the call has returned, so nothing else uses the other connection.
                unsafe {
                    if ffi::sqlite3_get_autocommit(other) == 0 {
                        let commit = CString::new("COMMIT").unwrap();
                        let rc = ffi::sqlite3_exec(
                            other,
                            commit.as_ptr(),
                            None,
                            std::ptr::null_mut(),
                            std::ptr::null_mut(),
                        );
                        assert_eq!(rc, ffi::SQLITE_OK);
                    }
                    ffi::sqlite3_close(other);
                }
                let at = format!("{journal} {around:?} {w:?}");
                let kept_out = *intruder.outcome.lock().unwrap();
                if !intruder.fired.load(Ordering::SeqCst) {
                    failures.push(format!("{at}: no write to intrude on"));
                }
                match (around, result) {
                    (Around::Deferred, Err(Error::Sqlite { code, .. }))
                        if code & 0xff == ffi::SQLITE_BUSY => {}
                    (Around::Deferred, other) => {
                        failures.push(format!("{at}: {other:?}, not a refusal of the lock"));
                    }
                    (_, Err(e)) => failures.push(format!("{at}: {e}")),
                    (_, Ok(())) if kept_out != Some(ffi::SQLITE_BUSY) => {
                        failures.push(format!("{at}: the other connection wrote: {kept_out:?}"));
                    }
                    (_, Ok(())) => {}
                }
            }
        }
    }
    let _ = std::fs::remove_dir_all(dir);
    assert!(failures.is_empty(), "{failures:#?}");
}

fn pinned(inspection: &fongo_sync_sqlite::Inspection, field: &str) -> bool {
    inspection.pinned.iter().any(|(_, _, f)| f == field)
}

/// Capture dropped without a suspend being recorded, as a build that recorded none left it, at
/// this layout or at layouts 8, 7, 6, 5, 4 and 3: an install is refused, and a resume compares the
/// tables as after a suspend, sending or keeping what was written meanwhile as asked.
#[tokio::test]
async fn capture_lost_without_a_record_is_resumed_as_a_suspension() {
    for layout in [9, 8, 7, 6, 5, 4, 3] {
        for how in [Resume::Send, Resume::Baseline] {
            let world = World::new(10);
            let mut c = database(&world, 0).await;
            let replica = Replica::new(registry());
            replica.install(&mut c).await.unwrap();
            run(&mut c, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
            replica.collect(&mut c).await.unwrap();
            sent(&replica, &mut c).await;
            drop_triggers(&mut c, "fongo%").await;
            run(&mut c, "UPDATE books SET title = 'Romola'").await;
            if layout == 6 {
                support::uncleared_marks(&mut c).await;
                run(
                    &mut c,
                    "UPDATE fongo_meta SET value = 6 WHERE key = 'layout'",
                )
                .await;
            }
            if layout == 7 {
                support::uncleared_marks(&mut c).await;
            }
            if layout == 8 {
                support::unindexed_outbox(&mut c).await;
            }
            if layout < 6 {
                support::unnumbered_marks(&mut c).await;
            }
            if layout < 5 {
                run(&mut c, "DROP INDEX fongo_shadow_files").await;
                run(&mut c, "DROP INDEX fongo_foreign_files").await;
                run(&mut c, "DROP INDEX fongo_pins_files").await;
                run(&mut c, "ALTER TABLE fongo_pins DROP COLUMN shown").await;
                run(
                    &mut c,
                    &format!("UPDATE fongo_meta SET value = {layout} WHERE key = 'layout'"),
                )
                .await;
            }
            if layout == 3 {
                run(&mut c, "DROP TABLE fongo_found").await;
            }
            let at = format!("layout {layout}, {how:?}");
            let before = dump(&mut c).await;
            let installed = replica.install(&mut c).await;
            assert!(
                matches!(installed, Err(Error::Suspended)),
                "{at}: {installed:?}"
            );
            assert_eq!(dump(&mut c).await, before, "{at}");
            replica.resume(&mut c, how).await.unwrap();
            assert!(!replica.suspended(&mut c).await.unwrap(), "{at}");
            replica.collect(&mut c).await.unwrap();
            let out = sent(&replica, &mut c).await;
            let inspection = replica.inspect(&mut c).await.unwrap();
            match how {
                Resume::Send => assert!(sends(&out, "Romola"), "{at}: {out:?}"),
                Resume::Baseline => {
                    assert!(!sends(&out, "Romola"), "{at}: {out:?}");
                    assert!(pinned(&inspection, "title"), "{at}: {inspection:?}");
                }
            }
            run(&mut c, "UPDATE books SET title = 'Felix Holt'").await;
            replica.collect(&mut c).await.unwrap();
            assert!(sends(&sent(&replica, &mut c).await, "Felix Holt"), "{at}");
        }
    }
}

/// One trigger of one collection missing suspends capture; the resume compares that
/// collection's table alone, so an edit to another collection, captured and not yet collected,
/// stays an edit to send even when the resume keeps what it finds as a baseline.
#[tokio::test]
async fn capture_lost_for_one_collection_is_resumed_for_it_alone() {
    let world = World::new(11);
    let mut c = database(&world, 0).await;
    let replica = Replica::new(registry());
    replica.install(&mut c).await.unwrap();
    run(&mut c, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
    run(
        &mut c,
        "INSERT INTO notes (book_id, body) VALUES (1, 'slow')",
    )
    .await;
    replica.collect(&mut c).await.unwrap();
    sent(&replica, &mut c).await;
    run(&mut c, "UPDATE notes SET body = 'quick'").await;
    drop_triggers(&mut c, "fongo_books_au").await;
    run(&mut c, "UPDATE books SET title = 'Romola'").await;
    assert!(replica.suspended(&mut c).await.unwrap());
    for refused in [
        replica.install(&mut c).await.map(drop),
        replica.collect(&mut c).await.map(drop),
        replica.apply(&mut c, &[]).await.map(drop),
    ] {
        assert!(matches!(refused, Err(Error::Suspended)), "{refused:?}");
    }
    replica.resume(&mut c, Resume::Baseline).await.unwrap();
    replica.collect(&mut c).await.unwrap();
    let out = sent(&replica, &mut c).await;
    let inspection = replica.inspect(&mut c).await.unwrap();
    assert!(!sends(&out, "Romola"), "{out:?}");
    assert!(pinned(&inspection, "title"), "{inspection:?}");
    assert!(!pinned(&inspection, "body"), "{inspection:?}");
    assert!(
        out.iter()
            .any(|ch| ch.field == "body" && ch.value == Value::Text("quick".into())),
        "{out:?}"
    );
}

/// An application that rebuilds a synced table without suspending, as SQLite's way of changing
/// a table does, drops its triggers with it: an install is refused, and a resume sends what the
/// rebuild changed.
#[tokio::test]
async fn a_table_rebuilt_without_a_suspend_is_resumed() {
    let world = World::new(12);
    let mut c = database(&world, 0).await;
    let replica = Replica::new(registry());
    replica.install(&mut c).await.unwrap();
    run(&mut c, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
    replica.collect(&mut c).await.unwrap();
    sent(&replica, &mut c).await;
    for sql in [
        "PRAGMA foreign_keys = OFF",
        "CREATE TABLE books_new (id INTEGER PRIMARY KEY, title TEXT NOT NULL, isbn TEXT UNIQUE, year INTEGER)",
        "INSERT INTO books_new (id, title, isbn) SELECT id, upper(title), isbn FROM books",
        "DROP TABLE books",
        "ALTER TABLE books_new RENAME TO books",
        "PRAGMA foreign_keys = ON",
    ] {
        run(&mut c, sql).await;
    }
    let installed = replica.install(&mut c).await;
    assert!(matches!(installed, Err(Error::Suspended)), "{installed:?}");
    replica.resume(&mut c, Resume::Send).await.unwrap();
    replica.collect(&mut c).await.unwrap();
    assert!(sends(&sent(&replica, &mut c).await, "MIDDLEMARCH"));
}

/// Boxes, and things that name one until it goes.
const BOXED: &[&str] = &[
    "CREATE TABLE boxes (id INTEGER PRIMARY KEY, name TEXT)",
    "CREATE TABLE things (
        id INTEGER PRIMARY KEY,
        name TEXT,
        box_id INTEGER REFERENCES boxes(id) ON DELETE SET NULL)",
];

fn boxed() -> Replica {
    Replica::new(
        Registry::new(vec![
            Collection::minted("boxes", "boxes", "id").field("name"),
            Collection::minted("things", "things", "id")
                .field("name")
                .reference("box_id", "boxes"),
        ])
        .unwrap(),
    )
}

/// Every statement of SQLite's own way of rebuilding `boxes`, with a write to a table that refers
/// to it while there is none.
const BOXES_REBUILT: &[&str] = &[
    "PRAGMA foreign_keys = OFF",
    "CREATE TABLE boxes_new (id INTEGER PRIMARY KEY, name TEXT, colour TEXT)",
    "INSERT INTO boxes_new (id, name) SELECT id, upper(name) FROM boxes",
    "DROP TABLE boxes",
    "UPDATE things SET name = 'mug', box_id = NULL WHERE id = 1",
    "ALTER TABLE boxes_new RENAME TO boxes",
    "PRAGMA foreign_keys = ON",
];

/// The capture triggers of a table that refers to the one rebuilt stay where they are, and name
/// no table but their own and the kernel's: SQLite resolves every trigger as it renames a table,
/// and those of a table written while another it refers to is gone.
#[tokio::test]
async fn a_table_others_refer_to_is_rebuilt_without_a_suspend_and_resumed() {
    let world = World::new(12);
    let mut c = world.connect(0).await;
    for sql in BOXED {
        run(&mut c, sql).await;
    }
    let replica = boxed();
    replica.install(&mut c).await.unwrap();
    run(&mut c, "INSERT INTO boxes VALUES (1, 'old')").await;
    run(
        &mut c,
        "INSERT INTO things VALUES (1, 'cup', 1), (2, 'jug', 1)",
    )
    .await;
    replica.collect(&mut c).await.unwrap();
    sent(&replica, &mut c).await;
    let refused = {
        let mut refused = Vec::new();
        for sql in BOXES_REBUILT {
            if let Err(e) = sqlx::query(*sql).execute(&mut c).await {
                refused.push(format!("{sql}: {e}"));
            }
        }
        refused
    };
    assert!(refused.is_empty(), "{refused:#?}");
    let installed = replica.install(&mut c).await;
    assert!(matches!(installed, Err(Error::Suspended)), "{installed:?}");
    replica.resume(&mut c, Resume::Send).await.unwrap();
    replica.collect(&mut c).await.unwrap();
    let mut out: Vec<String> = sent(&replica, &mut c)
        .await
        .iter()
        .map(|c| format!("{} {} {:?}", c.collection, c.field, c.value))
        .collect();
    out.sort();
    assert_eq!(
        out,
        [
            "boxes name Text(\"OLD\")",
            "things box_id Null",
            "things name Text(\"mug\")"
        ]
    );
}

const LAID: &str = "SELECT group_concat(sql, x'0a') FROM (SELECT sql FROM sqlite_master
                     WHERE type = 'trigger' ORDER BY name)";

/// Lays the triggers of the first build of this layout over those of this one: its update trigger
/// looked in the table a reference names, and none ran before a removal.
async fn lay_triggers_naming_boxes(c: &mut SqliteConnection) {
    let count = |n: i64| {
        format!(
            "INSERT INTO fongo_meta (key, value) VALUES ('written', {n})
             ON CONFLICT (key) DO UPDATE SET value = value + {n}"
        )
    };
    let quiet = "COALESCE((SELECT value FROM fongo_meta WHERE key = 'applying'), 0) <> 1";
    let written = "(SELECT value FROM fongo_meta WHERE key = 'written')";
    for sql in [
        "DROP TRIGGER \"fongo_boxes$leaving_ad\"".to_string(),
        "DROP TRIGGER fongo_boxes_ad".into(),
        "DROP TRIGGER fongo_things_au".into(),
        format!(
            "CREATE TRIGGER fongo_boxes_ad AFTER DELETE ON boxes WHEN {quiet} BEGIN {};
             INSERT INTO fongo_dirty (collection, key, at, gone, seq)
             VALUES ('boxes', json_array(OLD.id), 5, 2, {written})
             ON CONFLICT (collection, key) DO UPDATE SET at = excluded.at, seq = excluded.seq,
                gone = 2; END",
            count(1)
        ),
        format!(
            "CREATE TRIGGER fongo_things_au AFTER UPDATE OF id, name, box_id, rowid, oid, _rowid_
             ON things WHEN {quiet} AND OLD.id = NEW.id BEGIN {};
             INSERT INTO fongo_dirty (collection, key, at, seq, cleared)
             VALUES ('things', json_array(NEW.id), 5, {written},
                CASE WHEN NEW.box_id IS NULL AND OLD.box_id IS NOT NULL AND NEW.name IS OLD.name
                      AND NOT EXISTS (SELECT 1 FROM boxes WHERE id = OLD.box_id)
                     THEN {written} END)
             ON CONFLICT (collection, key) DO UPDATE SET at = excluded.at, seq = excluded.seq,
                cleared = CASE WHEN cleared = seq THEN excluded.cleared END; END",
            count(2)
        ),
    ] {
        run(c, &sql).await;
    }
}

/// Lays the triggers of the second build of this layout over those of this one: they took every
/// reference cleared since a removal began for one the removal cleared.
async fn lay_triggers_taking_every_clearing(c: &mut SqliteConnection) {
    let quiet = "COALESCE((SELECT value FROM fongo_meta WHERE key = 'applying'), 0) <> 1";
    let written = "(SELECT value FROM fongo_meta WHERE key = 'written')";
    let count = "INSERT INTO fongo_meta (key, value) VALUES ('written', 2)
                 ON CONFLICT (key) DO UPDATE SET value = value + 2";
    let began = "(SELECT -cleared FROM fongo_dirty WHERE collection = 'boxes'
                     AND key = json_array(OLD.id) AND cleared + seq < 0)";
    let marked = "EXISTS (SELECT 1 FROM fongo_dirty WHERE collection = 'boxes'
                     AND key = '[' || OLD.box_id || ']' AND";
    for sql in [
        "DROP TRIGGER fongo_boxes_ad".to_string(),
        "DROP TRIGGER fongo_things_au".into(),
        format!(
            "CREATE TRIGGER fongo_boxes_ad AFTER DELETE ON boxes WHEN {quiet} BEGIN {count};
             UPDATE fongo_dirty SET cleared = seq
              WHERE seq > {began} AND cleared + seq >= 0 AND cleared < -{began};
             INSERT INTO fongo_dirty (collection, key, at, gone, seq, cleared)
             VALUES ('boxes', json_array(OLD.id), 5, 2, {written}, {written})
             ON CONFLICT (collection, key) DO UPDATE SET at = excluded.at, seq = excluded.seq,
                gone = 2, cleared = excluded.cleared; END"
        ),
        format!(
            "CREATE TRIGGER fongo_things_au AFTER UPDATE OF id, name, box_id, rowid, oid, _rowid_
             ON things WHEN {quiet} AND OLD.id = NEW.id BEGIN {count};
             INSERT INTO fongo_dirty (collection, key, at, seq, cleared)
             VALUES ('things', json_array(NEW.id), 5, {written},
                CASE WHEN NEW.box_id IS NULL AND OLD.box_id IS NOT NULL AND NEW.name IS OLD.name
                      AND {marked} (cleared + seq < 0 OR gone = 2 AND cleared = seq))
                     THEN iif({marked} cleared + seq < 0), -{written}, {written}) END)
             ON CONFLICT (collection, key) DO UPDATE SET at = excluded.at, seq = excluded.seq,
                cleared = CASE WHEN cleared = seq THEN excluded.cleared
                               WHEN cleared < 0 AND cleared + seq >= 0
                                    AND excluded.cleared IS NOT NULL THEN cleared END; END"
        ),
    ] {
        run(c, &sql).await;
    }
}

/// Tables of this layout may hold the triggers of a build whose update trigger looked in the
/// table a reference names. The next install lays this build's, after which that table can be
/// rebuilt, and what the earlier ones marked is collected as they meant it.
#[tokio::test]
async fn triggers_that_name_the_table_referred_to_are_laid_again_by_an_install() {
    let world = World::new(12);
    let mut c = world.connect(0).await;
    for sql in BOXED {
        run(&mut c, sql).await;
    }
    let replica = boxed();
    replica.install(&mut c).await.unwrap();
    let ours: String = sqlx::query_scalar(LAID).fetch_one(&mut c).await.unwrap();
    run(&mut c, "INSERT INTO boxes VALUES (1, 'old'), (2, 'new')").await;
    run(
        &mut c,
        "INSERT INTO things VALUES (1, 'cup', 1), (2, 'jug', 2)",
    )
    .await;
    replica.collect(&mut c).await.unwrap();
    sent(&replica, &mut c).await;
    lay_triggers_naming_boxes(&mut c).await;
    run(&mut c, "DELETE FROM boxes WHERE id = 1").await;
    replica.install(&mut c).await.unwrap();
    let now: String = sqlx::query_scalar(LAID).fetch_one(&mut c).await.unwrap();
    assert_eq!(now, ours);
    replica.collect(&mut c).await.unwrap();
    let out = sent(&replica, &mut c).await;
    assert_eq!(out.len(), 1, "{out:#?}");
    for sql in BOXES_REBUILT {
        run(&mut c, sql).await;
    }
    replica.resume(&mut c, Resume::Send).await.unwrap();
}

/// An earlier build of this layout may have marked rows before this one opens the database, or open
/// it after this one marked them. Either way the next install lays its own triggers, and a cup
/// taken out of a box whose deletion was skipped is sent, though the box is deleted by the other
/// build's triggers than those the cup was marked by; a jug that went with its box is not.
#[tokio::test]
async fn marks_of_one_build_of_the_layout_lose_nothing_under_the_triggers_of_another() {
    for (first_build, older_marks) in [(true, true), (true, false), (false, true), (false, false)] {
        let world = World::new(12);
        let mut c = world.connect(0).await;
        for sql in BOXED {
            run(&mut c, sql).await;
        }
        run(&mut c, "CREATE TABLE spared (id INTEGER)").await;
        // SQLite runs the trigger made last first, so the kernel's before this one.
        run(
            &mut c,
            "CREATE TRIGGER spare BEFORE DELETE ON boxes
             WHEN OLD.id IN (SELECT id FROM spared) BEGIN SELECT RAISE(IGNORE); END",
        )
        .await;
        let replica = boxed();
        replica.install(&mut c).await.unwrap();
        let ours: String = sqlx::query_scalar(LAID).fetch_one(&mut c).await.unwrap();
        run(&mut c, "INSERT INTO boxes VALUES (1, 'old'), (2, 'new')").await;
        run(
            &mut c,
            "INSERT INTO things VALUES (1, 'cup', 1), (2, 'jug', 2)",
        )
        .await;
        replica.collect(&mut c).await.unwrap();
        sent(&replica, &mut c).await;
        for older in [older_marks, !older_marks] {
            if !older {
                replica.install(&mut c).await.unwrap();
                let now: String = sqlx::query_scalar(LAID).fetch_one(&mut c).await.unwrap();
                assert_eq!(now, ours);
            } else if first_build {
                lay_triggers_naming_boxes(&mut c).await;
            } else {
                lay_triggers_taking_every_clearing(&mut c).await;
            }
            if older == older_marks {
                run(&mut c, "INSERT INTO spared VALUES (1)").await;
                run(&mut c, "DELETE FROM boxes WHERE id = 1").await;
                run(&mut c, "UPDATE things SET box_id = NULL WHERE id = 1").await;
                run(&mut c, "DELETE FROM spared").await;
                if !older || !first_build {
                    let pending: i64 =
                        sqlx::query_scalar("SELECT count(*) FROM fongo_dirty WHERE cleared < 0")
                            .fetch_one(&mut c)
                            .await
                            .unwrap();
                    assert_eq!(pending, 2);
                }
            }
        }
        run(&mut c, "DELETE FROM boxes").await;
        replica.collect(&mut c).await.unwrap();
        let mut out: Vec<String> = sent(&replica, &mut c)
            .await
            .iter()
            .map(|c| format!("{} {} {:?}", c.collection, c.field, c.value))
            .collect();
        out.sort();
        assert_eq!(
            out,
            [
                "boxes $deleted Int(1)",
                "boxes $deleted Int(1)",
                "things box_id Null"
            ],
            "first build {first_build}, older marks {older_marks}"
        );
    }
}

/// Capture is intact where it was never laid: a first install in steps part of the way through,
/// and a collection the registry gains or loses. The one lost names no other: a registry lacking
/// one whose rows name its own is refused.
#[tokio::test]
async fn capture_never_laid_is_not_taken_for_lost() {
    let world = World::new(13);
    let mut c = database(&world, 0).await;
    run(
        &mut c,
        "INSERT INTO books (title) VALUES ('Middlemarch'), ('Romola')",
    )
    .await;
    run(
        &mut c,
        "INSERT INTO notes (book_id, body) VALUES (1, 'slow'), (2, 'quick')",
    )
    .await;
    let books = Replica::new(
        Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field("title")
                .field("isbn")
                .identity(&["isbn"]),
        ])
        .unwrap(),
    );
    assert!(books.install_step(&mut c, 1).await.unwrap().more);
    assert!(!books.suspended(&mut c).await.unwrap());
    support::collect_in_steps(&books, &mut c, 1).await;
    books.install(&mut c).await.unwrap();
    let both = Replica::new(registry());
    assert!(!both.suspended(&mut c).await.unwrap());
    both.install(&mut c).await.unwrap();
    both.collect(&mut c).await.unwrap();
    let refused = books.install(&mut c).await;
    assert!(
        matches!(&refused, Err(Error::NewerRegistry { collection, .. }) if collection == "notes"),
        "{refused:?}"
    );
    assert!(!books.suspended(&mut c).await.unwrap());

    let mut c = database(&world, 1).await;
    run(
        &mut c,
        "CREATE TABLE tags (id INTEGER PRIMARY KEY, name TEXT)",
    )
    .await;
    run(&mut c, "INSERT INTO books (title) VALUES ('Romola')").await;
    run(&mut c, "INSERT INTO tags (name) VALUES ('novel')").await;
    let mut tagged = books.registry().collections().to_vec();
    tagged.push(Collection::minted("tags", "tags", "id").field("name"));
    let tagged = Replica::new(Registry::new(tagged).unwrap());
    books.install(&mut c).await.unwrap();
    assert!(!tagged.suspended(&mut c).await.unwrap());
    tagged.install(&mut c).await.unwrap();
    books.install(&mut c).await.unwrap();
    assert!(!books.suspended(&mut c).await.unwrap());
    books.collect(&mut c).await.unwrap();
}

/// How many changes sent set `field` to `value`.
fn sent_times(changes: &[Change], field: &str, value: &str) -> usize {
    changes
        .iter()
        .filter(|c| c.field == field && c.value == Value::Text(value.into()))
        .count()
}

/// A migration that renames a synced table away, keeps it, and fills a new table of the name
/// takes the capture triggers along to the old table: capture of the collection is lost, so an
/// install is refused, and a resume lays the triggers on the new table, sends or keeps what the
/// migration changed as asked, once, and captures nothing written to the old table after.
#[tokio::test]
async fn a_table_renamed_away_and_kept_is_resumed() {
    for how in [Resume::Send, Resume::Baseline] {
        let world = World::new(14);
        let mut c = database(&world, 0).await;
        let replica = Replica::new(registry());
        replica.install(&mut c).await.unwrap();
        run(&mut c, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
        replica.collect(&mut c).await.unwrap();
        sent(&replica, &mut c).await;
        for sql in [
            "PRAGMA foreign_keys = OFF",
            "ALTER TABLE books RENAME TO books_old",
            "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT NOT NULL, isbn TEXT UNIQUE, year INTEGER)",
            "INSERT INTO books (id, title, isbn) SELECT id, upper(title), isbn FROM books_old",
            "PRAGMA foreign_keys = ON",
        ] {
            run(&mut c, sql).await;
        }
        assert!(replica.suspended(&mut c).await.unwrap(), "{how:?}");
        let installed = replica.install(&mut c).await;
        assert!(
            matches!(installed, Err(Error::Suspended)),
            "{how:?}: {installed:?}"
        );
        replica.resume(&mut c, how).await.unwrap();
        replica.collect(&mut c).await.unwrap();
        let out = sent(&replica, &mut c).await;
        let inspection = replica.inspect(&mut c).await.unwrap();
        match how {
            Resume::Send => assert_eq!(sent_times(&out, "title", "MIDDLEMARCH"), 1, "{out:?}"),
            Resume::Baseline => {
                assert_eq!(sent_times(&out, "title", "MIDDLEMARCH"), 0, "{out:?}");
                assert!(pinned(&inspection, "title"), "{inspection:?}");
            }
        }
        if how == Resume::Send {
            // Without a registry, triggers kept on the table renamed away are not seen as lost.
            assert_eq!(
                fongo_sync_sqlite::installed_state(&mut c).await.unwrap(),
                fongo_sync_sqlite::Installed::Current
            );
        }
        run(&mut c, "UPDATE books_old SET title = 'stale'").await;
        replica.collect(&mut c).await.unwrap();
        assert!(sent(&replica, &mut c).await.is_empty(), "{how:?}");
        assert_eq!(replica.uncollected_rows(&mut c, 10).await.unwrap(), 0);
        run(&mut c, "UPDATE books SET title = 'Romola'").await;
        replica.collect(&mut c).await.unwrap();
        assert_eq!(
            sent_times(&sent(&replica, &mut c).await, "title", "Romola"),
            1
        );
    }
}

/// An edit the triggers captured and no collect took, then capture suspended or one trigger
/// lost: a resume that keeps what changed meanwhile as a baseline still sends the captured edit,
/// once, and pins nothing of it; a field changed only while capture was off is pinned.
#[tokio::test]
async fn a_captured_edit_is_sent_on_a_baseline_resume() {
    for suspend in [true, false] {
        let world = World::new(15);
        let mut c = database(&world, 0).await;
        let replica = Replica::new(registry());
        replica.install(&mut c).await.unwrap();
        run(
            &mut c,
            "INSERT INTO books (title) VALUES ('Middlemarch'), ('Felix Holt')",
        )
        .await;
        replica.collect(&mut c).await.unwrap();
        sent(&replica, &mut c).await;
        run(&mut c, "UPDATE books SET title = 'Romola' WHERE id = 1").await;
        if suspend {
            replica.suspend(&mut c).await.unwrap();
        } else {
            drop_triggers(&mut c, "fongo_books_au").await;
        }
        run(&mut c, "UPDATE books SET title = 'quiet' WHERE id = 2").await;
        replica.resume(&mut c, Resume::Baseline).await.unwrap();
        replica.collect(&mut c).await.unwrap();
        let out = sent(&replica, &mut c).await;
        let inspection = replica.inspect(&mut c).await.unwrap();
        let at = if suspend {
            "suspended"
        } else {
            "a trigger lost"
        };
        assert_eq!(sent_times(&out, "title", "Romola"), 1, "{at}: {out:?}");
        assert_eq!(sent_times(&out, "title", "quiet"), 0, "{at}: {out:?}");
        assert_eq!(
            inspection.pinned,
            [("books".to_string(), "[2]".to_string(), "title".to_string())],
            "{at}"
        );
    }
}

/// A captured edit to one field and a change to another made while suspended: a baseline resume
/// sends the row's whole difference, the safe side, and pins nothing of it.
#[tokio::test]
async fn a_captured_row_changed_again_while_suspended_is_sent_whole() {
    let world = World::new(16);
    let mut c = database(&world, 0).await;
    let replica = Replica::new(registry());
    replica.install(&mut c).await.unwrap();
    run(
        &mut c,
        "INSERT INTO books (title, isbn) VALUES ('Middlemarch', 'x')",
    )
    .await;
    replica.collect(&mut c).await.unwrap();
    sent(&replica, &mut c).await;
    run(&mut c, "UPDATE books SET title = 'Romola'").await;
    replica.suspend(&mut c).await.unwrap();
    run(&mut c, "UPDATE books SET isbn = 'y'").await;
    replica.resume(&mut c, Resume::Baseline).await.unwrap();
    replica.collect(&mut c).await.unwrap();
    let out = sent(&replica, &mut c).await;
    assert_eq!(sent_times(&out, "title", "Romola"), 1, "{out:?}");
    assert_eq!(sent_times(&out, "isbn", "y"), 1, "{out:?}");
    assert!(replica.inspect(&mut c).await.unwrap().pinned.is_empty());
}

/// On layout 3, which recorded no suspension, `suspended` answers from the triggers, changing
/// nothing.
#[tokio::test]
async fn suspended_answers_on_an_older_layout() {
    for lose in [false, true] {
        let (mut c, replica) = laid(Laid::Older).await;
        if lose {
            drop_triggers(&mut c, "fongo_notes%").await;
        }
        let before = dump(&mut c).await;
        assert_eq!(replica.suspended(&mut c).await.unwrap(), lose);
        assert_eq!(dump(&mut c).await, before);
    }
}

/// Whether any change sent removes an entity.
fn removes(changes: &[Change]) -> bool {
    changes
        .iter()
        .any(|c| c.field == fongo_sync_sqlite::core::DELETED && c.value == Value::Int(1))
}

/// Two books, each with a note, collected and sent; then `books` is renamed away, a new table of
/// the name is filled from it with every title upper-cased, and `then` runs: writes the
/// application makes to the old table, or the rest of a migration.
async fn migrated_away(
    world: &World,
    before: &[&str],
    then: &[&str],
) -> (SqliteConnection, Replica) {
    let mut c = database(world, 0).await;
    let replica = Replica::new(registry());
    replica.install(&mut c).await.unwrap();
    run(
        &mut c,
        "INSERT INTO books (title, isbn) VALUES ('Middlemarch', 'x'), ('Romola', 'y')",
    )
    .await;
    run(
        &mut c,
        "INSERT INTO notes (book_id, body) VALUES (1, 'slow'), (2, 'quick')",
    )
    .await;
    replica.collect(&mut c).await.unwrap();
    sent(&replica, &mut c).await;
    for sql in before {
        run(&mut c, sql).await;
    }
    for sql in [
        "PRAGMA foreign_keys = OFF",
        "PRAGMA legacy_alter_table = ON",
        "ALTER TABLE books RENAME TO books_old",
        "PRAGMA legacy_alter_table = OFF",
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT NOT NULL, isbn TEXT UNIQUE, year INTEGER)",
    ] {
        run(&mut c, sql).await;
    }
    for sql in then {
        run(&mut c, sql).await;
    }
    run(&mut c, "PRAGMA foreign_keys = ON").await;
    (c, replica)
}

const COPY: &str =
    "INSERT INTO books (id, title, isbn) SELECT id, upper(title), isbn FROM books_old";

/// Writes the application makes to a table it renamed away and kept, before it resumes, are not
/// the collection's: the travelled triggers mark them under the collection's name, and a resume
/// takes nothing from those marks. What it sends or keeps is the new table against what was
/// sent: an install is refused; with `Send` the migrated titles are sent once each, with
/// `Baseline` they are kept; no book is removed or made again, and the notes keep their book.
#[tokio::test]
async fn writes_to_a_table_renamed_away_are_not_the_collections() {
    let scripts: [(&str, &[&str]); 3] = [
        (
            "an update of the old table",
            &[COPY, "UPDATE books_old SET isbn = isbn || '-old'"],
        ),
        ("the old table emptied", &[COPY, "DELETE FROM books_old"]),
        (
            "a migration in batches",
            &[
                "INSERT INTO books (id, title, isbn) SELECT id, upper(title), isbn FROM books_old WHERE id = 1",
                "DELETE FROM books_old WHERE id = 1",
                "INSERT INTO books (id, title, isbn) SELECT id, upper(title), isbn FROM books_old WHERE id = 2",
                "DELETE FROM books_old WHERE id = 2",
                "DROP TABLE books_old",
            ],
        ),
    ];
    for (what, then) in scripts {
        for how in [Resume::Send, Resume::Baseline] {
            let at = format!("{what}, {how:?}");
            let world = World::new(17);
            let (mut c, replica) = migrated_away(&world, &[], &[]).await;
            let gids = [
                replica.gid_of(&mut c, "books", 1).await.unwrap(),
                replica.gid_of(&mut c, "books", 2).await.unwrap(),
            ];
            for sql in then {
                run(&mut c, sql).await;
            }
            let installed = replica.install(&mut c).await;
            assert!(
                matches!(installed, Err(Error::Suspended)),
                "{at}: {installed:?}"
            );
            replica.resume(&mut c, how).await.unwrap();
            replica.collect(&mut c).await.unwrap();
            let out = sent(&replica, &mut c).await;
            assert!(!removes(&out), "{at}: {out:?}");
            assert!(!out.iter().any(|ch| ch.field == "isbn"), "{at}: {out:?}");
            let times = usize::from(how == Resume::Send);
            for title in ["MIDDLEMARCH", "ROMOLA"] {
                assert_eq!(sent_times(&out, "title", title), times, "{at}: {out:?}");
            }
            if how == Resume::Baseline {
                assert_eq!(
                    replica.inspect(&mut c).await.unwrap().pinned.len(),
                    2,
                    "{at}"
                );
            }
            for (id, gid) in [1, 2].into_iter().zip(gids) {
                assert_eq!(
                    replica.gid_of(&mut c, "books", id).await.unwrap(),
                    gid,
                    "{at}"
                );
            }
            assert_eq!(titles(&mut c).await, ["MIDDLEMARCH", "ROMOLA"], "{at}");
            let notes: i64 = sqlx::query_scalar("SELECT count(*) FROM notes")
                .fetch_one(&mut c)
                .await
                .unwrap();
            assert_eq!(notes, 2, "{at}");
        }
    }
}

/// The side taken where a mark cannot be trusted: an edit the triggers captured before the table
/// was renamed away, and no collect took, cannot be told from a write to the old table, so a
/// resume that keeps changes as a baseline keeps it too; `Send` sends it.
#[tokio::test]
async fn an_edit_captured_before_a_rename_away_is_kept_as_a_baseline() {
    for how in [Resume::Send, Resume::Baseline] {
        let world = World::new(18);
        let (mut c, replica) = migrated_away(
            &world,
            &["UPDATE books SET title = 'Felix Holt' WHERE id = 1"],
            &[COPY],
        )
        .await;
        replica.resume(&mut c, how).await.unwrap();
        replica.collect(&mut c).await.unwrap();
        let out = sent(&replica, &mut c).await;
        let times = usize::from(how == Resume::Send);
        assert_eq!(
            sent_times(&out, "title", "FELIX HOLT"),
            times,
            "{how:?}: {out:?}"
        );
        assert!(!removes(&out), "{how:?}: {out:?}");
    }
}

/// A collection the registry gains while capture is suspended is adopted on resuming as an
/// install adopts it: its rows are the oldest writes, at clock zero, and fill gaps rather than
/// overwrite.
#[tokio::test]
async fn a_collection_gained_while_suspended_is_adopted_as_an_install_adopts_it() {
    let adopted = async |resume: bool| {
        let world = World::new(19);
        let mut c = database(&world, 0).await;
        let books = Replica::new(
            Registry::new(vec![
                Collection::minted("books", "books", "id")
                    .field("title")
                    .field("isbn")
                    .identity(&["isbn"]),
            ])
            .unwrap(),
        );
        books.install(&mut c).await.unwrap();
        run(&mut c, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
        run(
            &mut c,
            "INSERT INTO notes (book_id, body) VALUES (1, 'slow')",
        )
        .await;
        books.collect(&mut c).await.unwrap();
        sent(&books, &mut c).await;
        let both = Replica::new(registry());
        if resume {
            books.suspend(&mut c).await.unwrap();
            both.resume(&mut c, Resume::Send).await.unwrap();
        } else {
            both.install(&mut c).await.unwrap();
        }
        both.collect(&mut c).await.unwrap();
        sent(&both, &mut c)
            .await
            .into_iter()
            .filter(|ch| ch.collection == "notes")
            .map(|ch| (ch.field, ch.value, ch.clock.wall_ms))
            .collect::<Vec<_>>()
    };
    let installed = adopted(false).await;
    assert!(!installed.is_empty());
    assert!(
        installed.iter().all(|(_, _, wall)| *wall == 0),
        "{installed:?}"
    );
    assert_eq!(adopted(true).await, installed);
}

/// The same writes to a table renamed away while capture runs, and only then a suspend: the
/// suspend finds the triggers away from the collection's table, so the resume trusts none of the
/// marks they left, as when no suspend is recorded.
#[tokio::test]
async fn writes_to_a_table_renamed_away_before_a_suspend_are_not_the_collections() {
    let scripts: [(&str, &[&str]); 2] = [
        (
            "an update of the old table",
            &[COPY, "UPDATE books_old SET isbn = isbn || '-old'"],
        ),
        ("the old table emptied", &[COPY, "DELETE FROM books_old"]),
    ];
    for (what, then) in scripts {
        for how in [Resume::Send, Resume::Baseline] {
            let at = format!("{what}, {how:?}");
            let world = World::new(20);
            let (mut c, replica) = migrated_away(&world, &[], then).await;
            let gids = [
                replica.gid_of(&mut c, "books", 1).await.unwrap(),
                replica.gid_of(&mut c, "books", 2).await.unwrap(),
            ];
            replica.suspend(&mut c).await.unwrap();
            replica.suspend(&mut c).await.unwrap();
            replica.resume(&mut c, how).await.unwrap();
            replica.collect(&mut c).await.unwrap();
            let out = sent(&replica, &mut c).await;
            assert!(!removes(&out), "{at}: {out:?}");
            assert!(!out.iter().any(|ch| ch.field == "isbn"), "{at}: {out:?}");
            let times = usize::from(how == Resume::Send);
            for title in ["MIDDLEMARCH", "ROMOLA"] {
                assert_eq!(sent_times(&out, "title", title), times, "{at}: {out:?}");
            }
            for (id, gid) in [1, 2].into_iter().zip(gids) {
                assert_eq!(
                    replica.gid_of(&mut c, "books", id).await.unwrap(),
                    gid,
                    "{at}"
                );
            }
        }
    }
}

/// Two collections' tables swapped by renames while capture runs, a row deleted from one, and
/// then a suspend: each collection's triggers marked the other's rows, so nothing is taken from
/// those marks; the entity whose row is still in its collection's table is neither removed nor
/// made again.
#[tokio::test]
async fn tables_swapped_before_a_suspend_take_nothing_from_the_marks() {
    let schema = [
        "CREATE TABLE ta (id INTEGER PRIMARY KEY, v TEXT)",
        "CREATE TABLE tb (id INTEGER PRIMARY KEY, v TEXT)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("a", "ta", "id").field("v"),
            Collection::minted("b", "tb", "id").field("v"),
        ])
        .unwrap()
    };
    for how in [Resume::Send, Resume::Baseline] {
        let world = World::new(21);
        let mut c = world.connect(0).await;
        for sql in schema {
            run(&mut c, sql).await;
        }
        let replica = Replica::new(registry());
        replica.install(&mut c).await.unwrap();
        run(&mut c, "INSERT INTO ta (v) VALUES ('a1'), ('a2')").await;
        run(&mut c, "INSERT INTO tb (v) VALUES ('b1'), ('b2')").await;
        replica.collect(&mut c).await.unwrap();
        sent(&replica, &mut c).await;
        let a2 = replica.gid_of(&mut c, "a", 2).await.unwrap();
        for sql in [
            "ALTER TABLE ta RENAME TO swap",
            "ALTER TABLE tb RENAME TO ta",
            "ALTER TABLE swap RENAME TO tb",
            "DELETE FROM tb WHERE id = 2",
        ] {
            run(&mut c, sql).await;
        }
        replica.suspend(&mut c).await.unwrap();
        replica.resume(&mut c, how).await.unwrap();
        replica.collect(&mut c).await.unwrap();
        let out = sent(&replica, &mut c).await;
        assert!(
            !out.iter().any(|ch| ch.collection == "a"
                && ch.field == fongo_sync_sqlite::core::DELETED
                && ch.value == Value::Int(1)),
            "{how:?}: {out:?}"
        );
        assert_eq!(replica.gid_of(&mut c, "a", 2).await.unwrap(), a2, "{how:?}");
    }
}

/// A suspend made while every trigger is on its own table, and a table renamed away only then:
/// the marks were left by the collection's own triggers, so a captured edit is still sent on a
/// baseline resume.
#[tokio::test]
async fn a_rename_after_a_suspend_keeps_the_marks_trusted() {
    let world = World::new(22);
    let mut c = database(&world, 0).await;
    let replica = Replica::new(registry());
    replica.install(&mut c).await.unwrap();
    run(
        &mut c,
        "INSERT INTO books (title) VALUES ('Middlemarch'), ('Romola')",
    )
    .await;
    replica.collect(&mut c).await.unwrap();
    sent(&replica, &mut c).await;
    run(&mut c, "UPDATE books SET title = 'Felix Holt' WHERE id = 1").await;
    replica.suspend(&mut c).await.unwrap();
    for sql in [
        "PRAGMA foreign_keys = OFF",
        "PRAGMA legacy_alter_table = ON",
        "ALTER TABLE books RENAME TO books_old",
        "PRAGMA legacy_alter_table = OFF",
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT NOT NULL, isbn TEXT UNIQUE)",
        "INSERT INTO books SELECT id, title, isbn FROM books_old",
        "PRAGMA foreign_keys = ON",
    ] {
        run(&mut c, sql).await;
    }
    replica.resume(&mut c, Resume::Baseline).await.unwrap();
    replica.collect(&mut c).await.unwrap();
    let out = sent(&replica, &mut c).await;
    assert_eq!(sent_times(&out, "title", "Felix Holt"), 1, "{out:?}");
    assert!(replica.inspect(&mut c).await.unwrap().pinned.is_empty());
}

/// Marks set aside: a row removed and made again at its minted id, captured and not collected,
/// is then the old entity changed: nothing is removed, and its new values are sent.
#[tokio::test]
async fn a_row_made_again_before_marks_are_set_aside_is_the_old_entity_changed() {
    let world = World::new(23);
    let mut c = database(&world, 0).await;
    let replica = Replica::new(registry());
    replica.install(&mut c).await.unwrap();
    run(&mut c, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
    replica.collect(&mut c).await.unwrap();
    sent(&replica, &mut c).await;
    let gid = replica.gid_of(&mut c, "books", 1).await.unwrap();
    run(&mut c, "DELETE FROM books WHERE id = 1").await;
    run(&mut c, "INSERT INTO books (id, title) VALUES (1, 'Romola')").await;
    drop_triggers(&mut c, "fongo%").await;
    replica.resume(&mut c, Resume::Send).await.unwrap();
    replica.collect(&mut c).await.unwrap();
    let out = sent(&replica, &mut c).await;
    assert!(!removes(&out), "{out:?}");
    assert_eq!(sent_times(&out, "title", "Romola"), 1, "{out:?}");
    assert_eq!(replica.gid_of(&mut c, "books", 1).await.unwrap(), gid);
}

/// A row found when its collection is first installed that names one the kernel has no entity for,
/// and that nothing marks, is adopted with it, both as the oldest writes.
#[tokio::test]
async fn a_found_row_naming_one_never_recorded_is_adopted_with_it() {
    let world = World::new(24);
    let mut c = database(&world, 0).await;
    let books = Replica::new(Registry::new(vec![registry().collections()[0].clone()]).unwrap());
    books.install(&mut c).await.unwrap();
    // As the kernel's own writes are, so the book is neither marked nor mapped.
    for sql in [
        "INSERT OR REPLACE INTO fongo_meta (key, value) VALUES ('applying', 1)",
        "INSERT INTO books (id, title) VALUES (9, 'Middlemarch')",
        "INSERT OR REPLACE INTO fongo_meta (key, value) VALUES ('applying', 0)",
        "INSERT INTO notes (book_id, body) VALUES (9, 'found')",
    ] {
        run(&mut c, sql).await;
    }
    let replica = Replica::new(registry());
    replica.install(&mut c).await.unwrap();
    replica.collect(&mut c).await.unwrap();
    assert_eq!(replica.uncollected_rows(&mut c, 10).await.unwrap(), 0);
    let out = sent(&replica, &mut c).await;
    assert_eq!(sent_times(&out, "title", "Middlemarch"), 1, "{out:?}");
    assert_eq!(sent_times(&out, "body", "found"), 1, "{out:?}");
    assert!(out.iter().all(|ch| ch.clock.wall_ms == 0), "{out:?}");
}

/// A row found when its collection is first installed that cannot be adopted yet, a note naming
/// a book too large to send, waits marked as the oldest write. A resume, whether it
/// trusts the marks or sets them aside, leaves it so: once it can be collected it is adopted at
/// clock zero, as it would have been without the resume.
#[tokio::test]
async fn a_found_row_that_waits_keeps_the_oldest_clock_through_a_resume() {
    let adopted = async |lose: Option<bool>| {
        let world = World::new(24);
        let mut c = database(&world, 0).await;
        let books = Replica::new(
            Registry::new(vec![
                Collection::minted("books", "books", "id")
                    .field("title")
                    .field("isbn")
                    .identity(&["isbn"]),
            ])
            .unwrap(),
        );
        books.install(&mut c).await.unwrap();
        let limited = books.record_max_envelope(&mut c, Some(2_000)).await;
        limited.unwrap();
        // As the kernel's own writes are, so the book is neither marked nor mapped.
        for sql in [
            "INSERT OR REPLACE INTO fongo_meta (key, value) VALUES ('applying', 1)",
            "INSERT INTO books (id, title) VALUES (9, printf('%.*c', 5000, 'x'))",
            "INSERT OR REPLACE INTO fongo_meta (key, value) VALUES ('applying', 0)",
            "INSERT INTO notes (book_id, body) VALUES (9, 'waiting')",
        ] {
            run(&mut c, sql).await;
        }
        let replica = Replica::new(registry());
        replica.install(&mut c).await.unwrap();
        assert_eq!(replica.uncollected_rows(&mut c, 10).await.unwrap(), 2);
        match lose {
            Some(true) => drop_triggers(&mut c, "fongo%").await,
            Some(false) => replica.suspend(&mut c).await.unwrap(),
            None => {}
        }
        if lose.is_some() {
            replica.resume(&mut c, Resume::Send).await.unwrap();
        }
        run(
            &mut c,
            "UPDATE books SET title = 'Middlemarch!' WHERE id = 9",
        )
        .await;
        replica.collect(&mut c).await.unwrap();
        sent(&replica, &mut c)
            .await
            .into_iter()
            .filter(|ch| ch.collection == "notes")
            .map(|ch| (ch.field, ch.clock.wall_ms))
            .collect::<Vec<_>>()
    };
    let installed = adopted(None).await;
    assert!(!installed.is_empty());
    assert!(
        installed.iter().all(|(_, wall)| *wall == 0),
        "{installed:?}"
    );
    for lose in [false, true] {
        assert_eq!(adopted(Some(lose)).await, installed, "lost by hand: {lose}");
    }
}

/// Names beginning `fongo_` are the kernel's and its client's, but only its own objects are
/// touched: an application's tables and triggers of such names, and tables whose names merely
/// look like the client's, survive a first install, a suspend and resume, and an uninstall. A
/// collection on a table so named is refused.
#[tokio::test]
async fn only_the_kernels_own_objects_are_touched() {
    let world = World::new(30);
    let mut c = database(&world, 0).await;
    for sql in [
        "CREATE TABLE fongo_cache (k TEXT, v TEXT)",
        "INSERT INTO fongo_cache VALUES ('reading list', 'Middlemarch')",
        "CREATE TABLE Fongo_Archive (k TEXT)",
        "INSERT INTO Fongo_Archive VALUES ('kept')",
        "CREATE TABLE fongo_clientele (k TEXT)",
        "CREATE TABLE fongoXclient_y (k TEXT)",
        "CREATE TABLE audit (title TEXT)",
        "CREATE TRIGGER fongo_audit_ai AFTER INSERT ON books BEGIN
            INSERT INTO audit VALUES (NEW.title); END",
        "CREATE TABLE fongo_client_state (library BLOB PRIMARY KEY)",
    ] {
        run(&mut c, sql).await;
    }
    let replica = Replica::new(registry());
    let theirs = async |c: &mut SqliteConnection| -> Vec<String> {
        sqlx::query_scalar(
            "SELECT type || ' ' || name FROM sqlite_master
              WHERE name IN ('fongo_cache', 'Fongo_Archive', 'fongo_clientele', 'fongoXclient_y',
                             'fongo_audit_ai', 'fongo_client_state')
              ORDER BY name",
        )
        .fetch_all(c)
        .await
        .unwrap()
    };
    let mine = [
        "table Fongo_Archive",
        "table fongoXclient_y",
        "trigger fongo_audit_ai",
        "table fongo_cache",
        "table fongo_clientele",
    ];
    replica.install(&mut c).await.unwrap();
    // The client's tables, left without the kernel's, are gone; the application's stay.
    assert_eq!(theirs(&mut c).await, mine);
    run(&mut c, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
    replica.collect(&mut c).await.unwrap();
    replica.suspend(&mut c).await.unwrap();
    replica.resume(&mut c, Resume::Send).await.unwrap();
    replica.install(&mut c).await.unwrap();
    run(&mut c, "INSERT INTO books (title) VALUES ('Romola')").await;
    let audited: i64 = sqlx::query_scalar("SELECT count(*) FROM audit")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(audited, 2, "the application's trigger still runs");
    replica.uninstall(&mut c).await.unwrap();
    assert_eq!(theirs(&mut c).await, mine);
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM fongo_cache")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(rows, 1);
    let named = Registry::new(vec![
        Collection::minted("books", "fongo_books", "id").field("title"),
    ]);
    match named {
        Err(Error::Registry(message)) => assert!(message.contains("reserved"), "{message}"),
        other => panic!("{other:?}"),
    }
}

/// A trigger of the application's named as a capture trigger the registry needs is refused by
/// name, by a first install, an install in steps and a resume alike, leaving the database as it
/// was; renamed, it is left alone.
#[tokio::test]
async fn a_trigger_named_as_a_capture_trigger_is_refused() {
    let world = World::new(31);
    let replica = Replica::new(registry());
    let mine = |name: &str| {
        format!(
            "CREATE TRIGGER \"{name}\" AFTER INSERT ON books BEGIN
                UPDATE books SET title = upper(NEW.title) WHERE id = NEW.id; END"
        )
    };
    let refused = |outcome: Result<(), Error>, name: &str| match outcome {
        Err(Error::Reserved { name: named }) => assert_eq!(named, name),
        other => panic!("{name}: {other:?}"),
    };
    let names = [
        "fongo_books_ai",
        "fongo_books_au",
        "FONGO_notes_AD",
        "Fongo_Notes$Moved_AU",
        "fongo_books$replace_ai",
        "FONGO_books$replace_AU",
    ];
    for (n, name) in names.into_iter().enumerate() {
        let mut c = database(&world, n as u64).await;
        run(&mut c, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
        run(&mut c, &mine(name)).await;
        let before = dump(&mut c).await;
        refused(replica.install(&mut c).await, name);
        refused(replica.install_step(&mut c, 1).await.map(drop), name);
        assert_eq!(dump(&mut c).await, before, "{name}");
        run(&mut c, &format!("DROP TRIGGER \"{name}\"")).await;
        replica.install(&mut c).await.unwrap();
        replica.collect(&mut c).await.unwrap();
        replica.suspend(&mut c).await.unwrap();
        run(&mut c, &mine(name)).await;
        let before = dump(&mut c).await;
        refused(replica.resume(&mut c, Resume::Send).await, name);
        assert_eq!(dump(&mut c).await, before, "{name}");
        run(&mut c, &format!("DROP TRIGGER \"{name}\"")).await;
        run(&mut c, &mine("books_upper")).await;
        replica.resume(&mut c, Resume::Send).await.unwrap();
        run(&mut c, "INSERT INTO books (title) VALUES ('Romola')").await;
        assert_eq!(titles(&mut c).await, ["Middlemarch", "ROMOLA"]);
        replica.collect(&mut c).await.unwrap();
        let sent = sent(&replica, &mut c).await;
        assert!(sends(&sent, "ROMOLA"), "{sent:?}");
    }
}

/// The registry after the application's migration that adds `year` to `books`.
fn with_year() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("isbn")
            .field("year")
            .identity(&["isbn"]),
        Collection::minted("notes", "notes", "id")
            .owner("book_id", "books")
            .field("body"),
    ])
    .unwrap()
}

/// `books` rebuilt with a new column, as an SQLite migration rebuilds a table: made anew,
/// filled, the old one dropped and the new one renamed into its place.
const ADD_YEAR: &[&str] = &[
    "PRAGMA foreign_keys = OFF",
    "CREATE TABLE books_new (
        id INTEGER PRIMARY KEY, title TEXT NOT NULL, isbn TEXT UNIQUE, year INTEGER)",
    "INSERT INTO books_new (id, title, isbn) SELECT id, title, isbn FROM books",
    "DROP TABLE books",
    "ALTER TABLE books_new RENAME TO books",
    "PRAGMA foreign_keys = ON",
];

/// An application update brings both a kernel of a later layout and a migration of its own, so
/// the first call on its database, at layout 8, 7, 6, 5, 4 or 3, is a suspend. It suspends, the
/// migration runs, and the resume keeps everything: a write captured before and not collected is sent,
/// what came from elsewhere stays, a write made while suspended is sent or kept as asked, and
/// capture works after.
#[tokio::test]
async fn an_older_layout_suspends_for_a_migration_and_resumes() {
    for layout in [8, 7, 6, 5, 4, 3] {
        for how in [Resume::Send, Resume::Baseline] {
            let at = format!("layout {layout}, {how:?}");
            let world = World::new(12);
            let mut c = database(&world, 0).await;
            let mut other = database(&world, 1).await;
            let replica = Replica::new(registry());
            replica.install(&mut c).await.unwrap();
            replica.install(&mut other).await.unwrap();
            run(&mut c, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
            replica.collect(&mut c).await.unwrap();
            sent(&replica, &mut c).await;
            run(&mut other, "INSERT INTO books (title) VALUES ('Romola')").await;
            replica.collect(&mut other).await.unwrap();
            let remote = sent(&replica, &mut other).await;
            replica.apply(&mut c, &remote).await.unwrap();
            let romola = replica.gid_of(&mut c, "books", 2).await.unwrap();
            assert!(romola.is_some(), "{at}");
            run(
                &mut c,
                "UPDATE books SET title = 'Middlemarch, a study' WHERE id = 1",
            )
            .await;
            if layout == 6 {
                support::uncleared_marks(&mut c).await;
                run(
                    &mut c,
                    "UPDATE fongo_meta SET value = 6 WHERE key = 'layout'",
                )
                .await;
            } else if layout == 7 {
                support::uncleared_marks(&mut c).await;
            } else if layout == 8 {
                support::unindexed_outbox(&mut c).await;
            } else {
                support::unnumbered_marks(&mut c).await;
            }
            if layout < 5 {
                run(&mut c, "DROP INDEX fongo_shadow_files").await;
                run(&mut c, "DROP INDEX fongo_foreign_files").await;
                run(&mut c, "DROP INDEX fongo_pins_files").await;
                run(&mut c, "ALTER TABLE fongo_pins DROP COLUMN shown").await;
                run(
                    &mut c,
                    &format!("UPDATE fongo_meta SET value = {layout} WHERE key = 'layout'"),
                )
                .await;
            }
            if layout == 3 {
                run(&mut c, "DROP TABLE fongo_found").await;
            }

            let replica = Replica::new(with_year());
            let early = replica.install(&mut c).await;
            assert!(matches!(early, Err(Error::Registry(_))), "{at}: {early:?}");
            replica.suspend(&mut c).await.unwrap();
            assert!(replica.suspended(&mut c).await.unwrap(), "{at}");
            for sql in ADD_YEAR {
                run(&mut c, sql).await;
            }
            run(&mut c, "UPDATE books SET year = 1871 WHERE id = 1").await;
            run(&mut c, "UPDATE books SET title = 'Felix Holt' WHERE id = 2").await;
            let installed = replica.install(&mut c).await;
            assert!(
                matches!(installed, Err(Error::Suspended)),
                "{at}: {installed:?}"
            );
            replica.resume(&mut c, how).await.unwrap();
            assert!(!replica.suspended(&mut c).await.unwrap(), "{at}");
            replica.collect(&mut c).await.unwrap();
            let out = sent(&replica, &mut c).await;
            assert!(sends(&out, "Middlemarch, a study"), "{at}: {out:?}");
            assert!(
                out.iter()
                    .any(|c| c.field == "year" && c.value == Value::Int(1871)),
                "{at}: {out:?}"
            );
            assert_eq!(
                replica.gid_of(&mut c, "books", 2).await.unwrap(),
                romola,
                "{at}"
            );
            match how {
                Resume::Send => assert!(sends(&out, "Felix Holt"), "{at}: {out:?}"),
                Resume::Baseline => {
                    assert!(!sends(&out, "Felix Holt"), "{at}: {out:?}");
                    let inspection = replica.inspect(&mut c).await.unwrap();
                    assert!(pinned(&inspection, "title"), "{at}: {inspection:?}");
                }
            }
            run(
                &mut c,
                "UPDATE books SET title = 'Daniel Deronda' WHERE id = 1",
            )
            .await;
            replica.collect(&mut c).await.unwrap();
            assert!(
                sends(&sent(&replica, &mut c).await, "Daniel Deronda"),
                "{at}"
            );
            assert_eq!(
                titles(&mut c).await,
                ["Daniel Deronda", "Felix Holt"],
                "{at}"
            );
        }
    }
}

/// Turns off SQLite's reading of a double-quoted name that names no column as a string, as an
/// application or an SQLite build may.
async fn strict_quotes(conn: &mut SqliteConnection) {
    let mut handle = support::lock(conn).await;
    for op in [ffi::SQLITE_DBCONFIG_DQS_DML, ffi::SQLITE_DBCONFIG_DQS_DDL] {
        // SAFETY: the handle is locked, and the option takes an int and an out-pointer that may
        // be null.
        let status = unsafe {
            ffi::sqlite3_db_config(
                handle.as_raw_handle().as_ptr(),
                op,
                0 as c_int,
                std::ptr::null_mut::<c_int>(),
            )
        };
        assert_eq!(status, ffi::SQLITE_OK);
    }
}

/// The registry after a migration that renames `books` to `titles`.
fn renamed() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "titles", "id")
            .field("title")
            .field("isbn")
            .identity(&["isbn"]),
        Collection::minted("notes", "notes", "id")
            .owner("book_id", "books")
            .field("body"),
    ])
    .unwrap()
}

async fn shown(conn: &mut SqliteConnection) -> Vec<Option<String>> {
    sqlx::query_scalar("SELECT shown FROM fongo_pins")
        .fetch_all(conn)
        .await
        .unwrap()
}

/// A pin made on layout 4 or 3 is shown, by the suspend that upgrades the layout where the
/// tables already hold its column, and by the resume after the application's migration, which
/// adds a column the registry names or renames the table, with SQLite reading no unknown name as
/// a string.
#[tokio::test]
async fn pins_of_an_older_layout_are_shown_across_a_suspended_migration() {
    for layout in [4, 3] {
        for rename in [false, true] {
            let at = format!("layout {layout}, rename {rename}");
            let world = World::new(13);
            let mut c = database(&world, 0).await;
            strict_quotes(&mut c).await;
            let replica = Replica::new(registry());
            replica.install(&mut c).await.unwrap();
            run(&mut c, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
            replica.collect(&mut c).await.unwrap();
            sent(&replica, &mut c).await;
            replica.suspend(&mut c).await.unwrap();
            run(&mut c, "UPDATE books SET title = 'Romola'").await;
            replica.resume(&mut c, Resume::Baseline).await.unwrap();
            assert!(pinned(&replica.inspect(&mut c).await.unwrap(), "title"));
            support::unnumbered_marks(&mut c).await;
            for sql in [
                "DROP INDEX fongo_shadow_files",
                "DROP INDEX fongo_foreign_files",
                "DROP INDEX fongo_pins_files",
                "ALTER TABLE fongo_pins DROP COLUMN shown",
                &format!("UPDATE fongo_meta SET value = {layout} WHERE key = 'layout'"),
            ] {
                run(&mut c, sql).await;
            }
            if layout == 3 {
                run(&mut c, "DROP TABLE fongo_found").await;
            }

            let replica = Replica::new(if rename { renamed() } else { with_year() });
            replica.suspend(&mut c).await.unwrap();
            let before: &[Option<String>] = if rename {
                &[None]
            } else {
                &[Some("Romola".into())]
            };
            assert_eq!(shown(&mut c).await, before, "{at}");
            if rename {
                run(&mut c, "ALTER TABLE books RENAME TO titles").await;
            } else {
                for sql in ADD_YEAR {
                    run(&mut c, sql).await;
                }
            }
            replica.resume(&mut c, Resume::Send).await.unwrap();
            assert_eq!(shown(&mut c).await, [Some("Romola".into())], "{at}");
            assert!(
                pinned(&replica.inspect(&mut c).await.unwrap(), "title"),
                "{at}"
            );
            let table = if rename { "titles" } else { "books" };
            run(&mut c, &format!("UPDATE {table} SET title = 'Felix Holt'")).await;
            replica.collect(&mut c).await.unwrap();
            assert!(sends(&sent(&replica, &mut c).await, "Felix Holt"), "{at}");
        }
    }
}

/// Two connections to a new file `path` in `journal` mode, holding the application's tables.
async fn two_connections(
    path: &std::path::Path,
    journal: &str,
) -> (SqliteConnection, SqliteConnection) {
    let options = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .foreign_keys(true)
        .busy_timeout(std::time::Duration::from_secs(5));
    let mut a = options.connect().await.unwrap();
    run(&mut a, &format!("PRAGMA journal_mode = {journal}")).await;
    for sql in SCHEMA {
        run(&mut a, sql).await;
    }
    let b = options.connect().await.unwrap();
    (a, b)
}

/// Every call reads which of the kernel's tables there are as of its own transaction, so it
/// sees what another connection made or dropped since its last call.
#[tokio::test]
async fn kernel_tables_another_connection_makes_or_drops_are_seen_at_the_next_call() {
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("guards-schema-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    for journal in ["delete", "wal"] {
        let path = dir.join(format!("{journal}.db"));
        let (mut a, mut b) = two_connections(&path, journal).await;
        let replica = Replica::new(registry());
        assert!(
            !fongo_sync_sqlite::installed(&mut a).await.unwrap(),
            "{journal}"
        );
        replica.install(&mut b).await.unwrap();
        assert!(
            fongo_sync_sqlite::installed(&mut a).await.unwrap(),
            "{journal}"
        );
        run(&mut a, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
        replica.collect(&mut a).await.unwrap();

        let made: Vec<String> = sqlx::query_scalar(
            "SELECT sql FROM sqlite_master WHERE tbl_name = 'fongo_found' AND sql IS NOT NULL
              ORDER BY type = 'table' DESC",
        )
        .fetch_all(&mut b)
        .await
        .unwrap();
        run(&mut b, "DROP TABLE fongo_found").await;
        let gone = fongo_sync_sqlite::installed(&mut a).await;
        assert!(
            matches!(gone, Err(Error::Corrupt(_))),
            "{journal}: {gone:?}"
        );
        let gone = replica.collect(&mut a).await;
        assert!(
            matches!(gone, Err(Error::Corrupt(_))),
            "{journal}: {gone:?}"
        );

        for sql in &made {
            run(&mut b, sql).await;
        }
        assert!(
            fongo_sync_sqlite::installed(&mut a).await.unwrap(),
            "{journal}"
        );
        run(&mut a, "UPDATE books SET title = 'Romola'").await;
        replica.collect(&mut a).await.unwrap();
        assert!(sends(&sent(&replica, &mut a).await, "Romola"), "{journal}");
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// A kernel table dropped in an application's transaction is missing to calls made inside it,
/// and there again once the transaction is rolled back.
#[tokio::test]
async fn a_kernel_table_dropped_in_a_transaction_rolled_back_is_there_again() {
    let world = World::new(11);
    let (mut c, replica) = installed(&world).await;
    run(&mut c, "BEGIN").await;
    run(&mut c, "DROP TABLE fongo_found").await;
    let gone = fongo_sync_sqlite::installed(&mut c).await;
    assert!(matches!(gone, Err(Error::Corrupt(_))), "{gone:?}");
    let gone = replica.collect(&mut c).await;
    assert!(matches!(gone, Err(Error::Corrupt(_))), "{gone:?}");
    run(&mut c, "ROLLBACK").await;
    assert!(fongo_sync_sqlite::installed(&mut c).await.unwrap());
    replica.collect(&mut c).await.unwrap();
    assert!(sends(&sent(&replica, &mut c).await, "Romola"));
}

/// A temporary view named as SQLite's list of tables hides nothing from the kernel: it reads the
/// list of the database's own schema, so it finds its tables, and every call works.
#[tokio::test]
async fn a_temporary_view_named_as_the_list_of_tables_hides_none_of_the_kernel_s() {
    let world = World::new(64);
    let mut conn = database(&world, 0).await;
    let replica = Replica::new(registry());
    replica.install(&mut conn).await.unwrap();
    run(
        &mut conn,
        "CREATE TEMP VIEW pragma_table_list AS
           SELECT 'main' AS schema, 'books' AS name, 'table' AS type, 0 AS strict",
    )
    .await;
    assert!(fongo_sync_sqlite::installed(&mut conn).await.unwrap());
    run(
        &mut conn,
        "INSERT INTO books (title) VALUES ('Middlemarch')",
    )
    .await;
    replica.collect(&mut conn).await.unwrap();
    replica.install(&mut conn).await.unwrap();
    assert!(sends(&sent(&replica, &mut conn).await, "Middlemarch"));
}

/// A table of the application's named as SQLite's list of tables is not read as that list: the
/// kernel's state is read whole, and an install, which reads the list for a table's strictness,
/// fails with SQLite's error rather than taking the table for the list.
#[tokio::test]
async fn a_table_named_as_the_list_of_tables_is_not_read_as_it() {
    let world = World::new(65);
    let mut conn = database(&world, 0).await;
    let replica = Replica::new(registry());
    replica.install(&mut conn).await.unwrap();
    run(
        &mut conn,
        "CREATE TABLE pragma_table_list (schema TEXT, name TEXT, type TEXT, strict INTEGER)",
    )
    .await;
    assert!(fongo_sync_sqlite::installed(&mut conn).await.unwrap());
    run(
        &mut conn,
        "INSERT INTO books (title) VALUES ('Middlemarch')",
    )
    .await;
    replica.collect(&mut conn).await.unwrap();
    assert!(sends(&sent(&replica, &mut conn).await, "Middlemarch"));
    match replica.install(&mut conn).await {
        Err(Error::Sqlite { message, .. }) => assert!(message.contains("pragma_table_list")),
        other => panic!("{other:?}"),
    }
}

/// Temporary objects named as the tables SQLite's pragmas read break no call: the kernel reads
/// each pragma in `main`.
#[tokio::test]
async fn temporary_objects_named_as_sqlite_s_pragmas_break_no_call() {
    for (n, name) in [
        "pragma_table_info",
        "pragma_table_xinfo",
        "pragma_index_xinfo",
        "pragma_index_list",
        "pragma_index_info",
    ]
    .into_iter()
    .enumerate()
    {
        for kind in ["VIEW", "TABLE"] {
            let world = World::new(66 + n as u64);
            let mut conn = database(&world, 0).await;
            let replica = Replica::new(registry());
            replica.install(&mut conn).await.unwrap();
            let made = match kind {
                "VIEW" => format!("CREATE TEMP VIEW {name} AS SELECT 'x' AS name"),
                _ => format!("CREATE TEMP TABLE {name} (name TEXT)"),
            };
            run(&mut conn, &made).await;
            assert!(
                fongo_sync_sqlite::installed(&mut conn).await.unwrap(),
                "{kind} {name}"
            );
            run(
                &mut conn,
                "INSERT INTO books (title) VALUES ('Middlemarch')",
            )
            .await;
            replica.collect(&mut conn).await.unwrap();
            let again = replica.install(&mut conn).await;
            assert!(again.is_ok(), "{kind} {name}: {again:?}");
            assert!(sends(&sent(&replica, &mut conn).await, "Middlemarch"));
        }
    }
}

#[tokio::test]
async fn missing_replace_capture_requires_resume() {
    for name in ["fongo_books$replace_ai", "fongo_books$replace_au"] {
        let world = World::new(11);
        let mut c = database(&world, 0).await;
        let replica = Replica::new(registry());
        replica.install(&mut c).await.unwrap();
        drop_triggers(&mut c, name).await;
        assert!(replica.suspended(&mut c).await.unwrap());
        assert!(matches!(
            replica.collect(&mut c).await,
            Err(Error::Suspended)
        ));
        replica.resume(&mut c, Resume::Send).await.unwrap();
        assert!(!replica.suspended(&mut c).await.unwrap());
    }
}

/// The number `sql` answers.
async fn number(conn: &mut SqliteConnection, sql: &'static str) -> i64 {
    sqlx::query_scalar(sql).fetch_one(conn).await.unwrap()
}

/// Opening again a database nothing has changed since, and collecting or applying nothing in it,
/// changes no page: another connection's caches stay good, and the write-ahead log does not grow.
/// Each reads the kernel's settings at once, not once for each thing recorded of each collection.
#[tokio::test]
async fn a_call_that_finds_nothing_to_do_writes_nothing() {
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("guards-unchanged-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    for journal in ["delete", "wal"] {
        let path = dir.join(format!("{journal}.db"));
        let (mut a, mut b) = two_connections(&path, journal).await;
        let replica = Replica::new(registry());
        replica.install(&mut a).await.unwrap();
        for sql in [
            "INSERT INTO books (title, isbn) VALUES ('Middlemarch', '1')",
            "INSERT INTO notes (book_id, body) VALUES (1, 'x')",
        ] {
            run(&mut a, sql).await;
        }
        replica.collect(&mut a).await.unwrap();
        assert!(sends(&sent(&replica, &mut a).await, "Middlemarch"));
        if journal == "wal" {
            run(&mut a, "PRAGMA wal_checkpoint(TRUNCATE)").await;
        }
        for w in [
            Writer::Install,
            Writer::InstallStep,
            Writer::Collect,
            Writer::CollectStep,
            Writer::Apply,
        ] {
            let before = number(&mut b, "PRAGMA data_version").await;
            let changes = number(&mut a, "SELECT total_changes()").await;
            let visits = Visits::watch(&mut a).await;
            write(w, &replica, &mut a).await.unwrap();
            let tally = visits.take();
            let changed = number(&mut a, "SELECT total_changes()").await - changes;
            let after = number(&mut b, "PRAGMA data_version").await;
            let log = std::fs::metadata(dir.join("wal.db-wal")).map_or(0, |m| m.len());
            let settings: Vec<(u64, String)> = tally
                .0
                .iter()
                .filter(|(text, _)| text.contains("fongo_meta") && !text.starts_with("CREATE"))
                .map(|(text, cost)| {
                    let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
                    (cost.statements, text)
                })
                .collect();
            let ran: u64 = settings.iter().map(|(n, _)| n).sum();
            assert!(
                before == after && log == 0 && changed == 0 && ran <= 4,
                "{journal} {w:?}: data_version {before} to {after}, {log} bytes of log, {changed} \
                 rows written, and {ran} statements on the settings:\n{settings:#?}"
            );
        }
    }
    let _ = std::fs::remove_dir_all(dir);
}
