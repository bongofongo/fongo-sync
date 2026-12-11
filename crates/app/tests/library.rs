//! `Library::open` and `Library::settle` on files of their own: an application's migrations run
//! with capture suspended around them, capture left suspended resumes, an update's new
//! collection installs in steps, and what stops sync leaves the library open.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use fongo_sync_app::{
    BoxError, Config, Hooks, Library, Migrations, OpenError, Opened, Pacer, Problem,
};
use fongo_sync_client::sqlite::core::Value;
use fongo_sync_client::sqlite::{Collected, Collection, Registry, Replica, Resume};
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};
use sqlx::{ConnectOptions, Connection};

mod support;

const SCHEMA: &[&str] = &[
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, publisher TEXT)",
    "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
];

fn books() -> Collection {
    Collection::minted("books", "books", "id")
        .field("title")
        .field("publisher")
}

fn notes() -> Collection {
    Collection::minted("notes", "notes", "id").field("body")
}

fn registry(collections: Vec<Collection>) -> Registry {
    Registry::new(collections).unwrap()
}

/// A directory of its own for one call's files, even where tests running at once in one process
/// give the same name.
fn scratch(name: &str) -> PathBuf {
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    let call = CALLS.fetch_add(1, Ordering::Relaxed);
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("app-{name}-{}-{call}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("library.db")
}

fn options(path: &Path) -> SqliteConnectOptions {
    SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .foreign_keys(true)
}

/// A library's database with the application's tables, synced under `synced` if given.
async fn database(name: &str, synced: Option<Registry>) -> (PathBuf, SqliteConnection) {
    let path = scratch(name);
    let mut conn = options(&path).connect().await.unwrap();
    for sql in SCHEMA {
        sqlx::query(sql).execute(&mut conn).await.unwrap();
    }
    if let Some(registry) = synced {
        Replica::new(registry).install(&mut conn).await.unwrap();
    }
    (path, conn)
}

async fn open<H: Hooks>(
    path: &Path,
    registry: Registry,
    hooks: H,
    migrations: &impl Migrations,
) -> Result<Opened<H>, OpenError> {
    Library::open(Config::new(options(path), registry), hooks, migrations).await
}

async fn exec(conn: &mut SqliteConnection, sql: &str) {
    sqlx::query(sql).execute(conn).await.unwrap();
}

async fn exists(conn: &mut SqliteConnection, kind: &str, name: &str) -> bool {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = ? AND name = ?)")
        .bind(kind)
        .bind(name)
        .fetch_one(conn)
        .await
        .unwrap()
}

async fn capture_installed(conn: &mut SqliteConnection) -> bool {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master
                         WHERE type = 'trigger' AND name LIKE 'fongo!_%' ESCAPE '!')",
    )
    .fetch_one(conn)
    .await
    .unwrap()
}

/// The values waiting to be sent for `collection.field`, oldest first.
async fn sent(
    conn: &mut SqliteConnection,
    replica: &Replica,
    collection: &str,
    field: &str,
) -> Vec<Value> {
    replica
        .outbox(conn, 10_000)
        .await
        .unwrap()
        .changes
        .into_iter()
        .filter(|c| c.collection == collection && c.field == field)
        .map(|c| c.value)
        .collect()
}

fn text(s: &str) -> Value {
    Value::Text(s.into())
}

/// Takes every title to upper case, a rewrite each device makes for itself, and adds a table;
/// pending until the table is there.
#[derive(Default)]
struct Upper {
    ran: AtomicUsize,
}

impl Migrations for Upper {
    async fn pending(&self, conn: &mut SqliteConnection) -> Result<bool, BoxError> {
        Ok(!exists(conn, "table", "shelves").await)
    }

    async fn run(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
        self.ran.fetch_add(1, Ordering::Relaxed);
        let mut tx = conn.begin().await?;
        sqlx::query("CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT)")
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE books SET title = upper(title)")
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }
}

#[tokio::test]
async fn a_library_that_does_not_sync_is_only_migrated() {
    let (path, mut conn) = database("plain", None).await;
    exec(
        &mut conn,
        "INSERT INTO books (title) VALUES ('Middlemarch')",
    )
    .await;

    let opened = open(&path, registry(vec![books()]), (), &Upper::default())
        .await
        .unwrap();
    assert!(!opened.synced && opened.migrated && !opened.more);
    assert!(opened.problem.is_none());
    assert!(!exists(&mut conn, "table", "fongo_meta").await);
    let title: String = sqlx::query_scalar("SELECT title FROM books")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(title, "MIDDLEMARCH");
}

/// What was written before the migrations is sent as it was written; what they rewrote is this
/// device's baseline, sent by no one; and writes after the open are captured again.
#[tokio::test]
async fn migrations_run_with_capture_suspended_and_what_they_write_is_the_baseline() {
    let (path, mut conn) = database("baseline", Some(registry(vec![books()]))).await;
    exec(
        &mut conn,
        "INSERT INTO books (title) VALUES ('Middlemarch')",
    )
    .await;

    let migrations = Upper::default();
    let opened = open(&path, registry(vec![books()]), (), &migrations)
        .await
        .unwrap();
    assert!(opened.synced && opened.migrated);
    assert!(opened.problem.is_none(), "{:?}", opened.problem);
    assert!(opened.collect_before.is_none());
    assert_eq!(migrations.ran.load(Ordering::Relaxed), 1);

    let replica = opened.library.replica();
    assert!(!replica.suspended(&mut conn).await.unwrap());
    assert_eq!(
        sent(&mut conn, replica, "books", "title").await,
        [text("Middlemarch")]
    );

    exec(&mut conn, "UPDATE books SET title = 'Middlemarch, a study'").await;
    replica.collect(&mut conn).await.unwrap();
    assert_eq!(
        sent(&mut conn, replica, "books", "title").await,
        [text("Middlemarch"), text("Middlemarch, a study")]
    );
}

/// The exclusive lock the migrations ran under is gone once the open returns, and the library
/// holds no connection.
#[tokio::test]
async fn an_open_library_holds_no_lock() {
    let (path, conn) = database("unlocked", Some(registry(vec![books()]))).await;
    conn.close().await.unwrap();
    let opened = open(&path, registry(vec![books()]), (), &Upper::default())
        .await
        .unwrap();
    assert!(opened.migrated);

    let mut other = options(&path)
        .busy_timeout(Duration::ZERO)
        .connect()
        .await
        .unwrap();
    sqlx::raw_sql("BEGIN EXCLUSIVE; COMMIT;")
        .execute(&mut other)
        .await
        .unwrap();
}

/// A suspend that fails leaves the schema as it was: migrations run with capture on would be
/// sent to every device as edits.
#[tokio::test]
async fn an_open_that_cannot_suspend_capture_migrates_nothing() {
    let (path, mut conn) = database("cannot-pause", None).await;
    for title in ["Middlemarch", "Romola", "Adam Bede", "Silas Marner"] {
        sqlx::query("INSERT INTO books (title, publisher) VALUES (?, 'Blackwood')")
            .bind(title)
            .execute(&mut conn)
            .await
            .unwrap();
    }
    let replica = Replica::new(registry(vec![books()]));
    assert!(replica.install_step(&mut conn, 1).await.unwrap().more);
    exec(
        &mut conn,
        "ALTER TABLE books RENAME COLUMN publisher TO imprint",
    )
    .await;

    let migrations = Upper::default();
    let refused = open(&path, registry(vec![books()]), (), &migrations)
        .await
        .unwrap_err();
    assert!(matches!(refused, OpenError::CannotPause(_)), "{refused:?}");
    assert_eq!(migrations.ran.load(Ordering::Relaxed), 0);
    assert!(!exists(&mut conn, "table", "shelves").await);
    assert!(capture_installed(&mut conn).await);

    let mut other = options(&path)
        .busy_timeout(Duration::ZERO)
        .connect()
        .await
        .unwrap();
    sqlx::raw_sql("BEGIN EXCLUSIVE; COMMIT;")
        .execute(&mut other)
        .await
        .unwrap();
}

#[tokio::test]
async fn capture_left_suspended_resumes_at_the_next_open_and_sends_what_was_written() {
    let (path, mut conn, replica) = collected_middlemarch("suspended").await;
    replica.suspend(&mut conn).await.unwrap();
    exec(&mut conn, "INSERT INTO books (title) VALUES ('Romola')").await;
    exec(
        &mut conn,
        "UPDATE books SET publisher = 'Blackwood' WHERE id = 1",
    )
    .await;

    let opened = open(&path, registry(vec![books()]), (), &()).await.unwrap();
    assert!(opened.problem.is_none(), "{:?}", opened.problem);
    assert!(!opened.migrated);
    assert!(!replica.suspended(&mut conn).await.unwrap());
    assert!(capture_installed(&mut conn).await);
    assert_eq!(
        sent(&mut conn, &replica, "books", "title").await,
        [text("Middlemarch"), text("Romola")]
    );
    assert_eq!(
        sent(&mut conn, &replica, "books", "publisher").await,
        [text("Blackwood")]
    );
}

/// Capture suspended other than for migrations resumes sending what was written meanwhile before
/// the migrations run, so that what they rewrite is still not sent.
#[tokio::test]
async fn capture_suspended_otherwise_resumes_before_the_migrations() {
    let (path, mut conn) = database("suspended-migrated", Some(registry(vec![books()]))).await;
    let replica = Replica::new(registry(vec![books()]));
    replica.suspend(&mut conn).await.unwrap();
    exec(&mut conn, "INSERT INTO books (title) VALUES ('Romola')").await;

    let opened = open(&path, registry(vec![books()]), (), &Upper::default())
        .await
        .unwrap();
    assert!(opened.migrated);
    assert!(opened.problem.is_none(), "{:?}", opened.problem);
    assert!(!replica.suspended(&mut conn).await.unwrap());
    assert_eq!(
        sent(&mut conn, &replica, "books", "title").await,
        [text("Romola")]
    );
}

/// Fails at the step after the migrations made `shelves`, as often as told.
#[derive(Debug)]
struct FailAfterMigrations {
    times: AtomicUsize,
}

impl FailAfterMigrations {
    fn times(times: usize) -> FailAfterMigrations {
        FailAfterMigrations {
            times: AtomicUsize::new(times),
        }
    }
}

impl Hooks for FailAfterMigrations {
    async fn after(
        &self,
        conn: &mut SqliteConnection,
        _collected: &Collected,
    ) -> Result<(), BoxError> {
        if exists(conn, "table", "shelves").await
            && self
                .times
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
        {
            return Err("the application's repair failed".into());
        }
        Ok(())
    }
}

/// A synced library with Middlemarch collected, so that what the migrations make of it is theirs.
async fn collected_middlemarch(name: &str) -> (PathBuf, SqliteConnection, Replica) {
    let (path, mut conn) = database(name, Some(registry(vec![books()]))).await;
    exec(
        &mut conn,
        "INSERT INTO books (title) VALUES ('Middlemarch')",
    )
    .await;
    let replica = Replica::new(registry(vec![books()]));
    replica.collect(&mut conn).await.unwrap();
    (path, conn, replica)
}

/// A resume after the migrations that fails once is tried again under the lock, still with what
/// they wrote as the baseline.
#[tokio::test]
async fn a_resume_after_the_migrations_that_fails_is_tried_again() {
    let (path, mut conn, replica) = collected_middlemarch("resume-again").await;
    let opened = open(
        &path,
        registry(vec![books()]),
        FailAfterMigrations::times(1),
        &Upper::default(),
    )
    .await
    .unwrap();
    assert!(opened.migrated);
    assert!(opened.problem.is_none(), "{:?}", opened.problem);
    assert!(!replica.suspended(&mut conn).await.unwrap());
    assert_eq!(
        sent(&mut conn, &replica, "books", "title").await,
        [text("Middlemarch")]
    );
}

/// A resume after the migrations that fails twice fails the open, leaving capture suspended for
/// them: a settle of a library opened before, as by another process, and the next open both
/// resume it with the migrations' work as the baseline, that open under the lock, trying again
/// a resume that fails once.
#[tokio::test]
async fn a_resume_that_fails_again_fails_the_open_and_the_baseline_stays_due() {
    for then in ["settle", "open", "open failing once"] {
        let (path, mut conn, replica) = collected_middlemarch("resume-fails").await;
        let before = open(&path, registry(vec![books()]), (), &()).await.unwrap();
        let refused = open(
            &path,
            registry(vec![books()]),
            FailAfterMigrations::times(2),
            &Upper::default(),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(refused, OpenError::CannotResume(Problem::Hook(_))),
            "{refused:?}"
        );
        assert!(exists(&mut conn, "table", "shelves").await);
        assert!(replica.suspended(&mut conn).await.unwrap());

        if then == "settle" {
            before.library.settle().await.unwrap();
        } else {
            let fails = usize::from(then == "open failing once");
            let hooks = FailAfterMigrations::times(fails);
            let opened = open(&path, registry(vec![books()]), hooks, &Upper::default())
                .await
                .unwrap();
            assert!(!opened.migrated);
            assert!(opened.problem.is_none(), "{then}: {:?}", opened.problem);
        }
        assert!(!replica.suspended(&mut conn).await.unwrap(), "{then}");
        assert_eq!(
            sent(&mut conn, &replica, "books", "title").await,
            [text("Middlemarch")],
            "{then}"
        );
        exec(&mut conn, "UPDATE books SET title = 'Middlemarch, a study'").await;
        replica.collect(&mut conn).await.unwrap();
        assert_eq!(
            sent(&mut conn, &replica, "books", "title").await,
            [text("Middlemarch"), text("Middlemarch, a study")],
            "{then}"
        );
    }
}

/// Rewrites every title, commits, then fails.
struct UpperThenFail;

impl Migrations for UpperThenFail {
    async fn pending(&self, conn: &mut SqliteConnection) -> Result<bool, BoxError> {
        Ok(!exists(conn, "table", "shelves").await)
    }

    async fn run(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
        sqlx::query("UPDATE books SET title = upper(title)")
            .execute(conn)
            .await?;
        Err("the second migration failed".into())
    }
}

/// Migrations that fail part-way are followed by the resume, with what they wrote as the
/// baseline, before the lock goes: what another connection writes after the failed open is sent
/// as written, whether the next open runs them again or another build has none.
#[tokio::test]
async fn migrations_that_fail_part_way_resume_capture_before_the_lock_goes() {
    for still_pending in [true, false] {
        let (path, mut conn, replica) = collected_middlemarch("fail-part-way").await;
        let refused = open(&path, registry(vec![books()]), (), &UpperThenFail)
            .await
            .unwrap_err();
        assert!(matches!(refused, OpenError::Migrations(_)), "{refused:?}");
        assert!(!replica.suspended(&mut conn).await.unwrap());
        exec(&mut conn, "INSERT INTO books (title) VALUES ('Romola')").await;
        exec(
            &mut conn,
            "UPDATE books SET publisher = 'Blackwood' WHERE id = 1",
        )
        .await;

        let opened = if still_pending {
            open(&path, registry(vec![books()]), (), &Upper::default()).await
        } else {
            open(&path, registry(vec![books()]), (), &()).await
        }
        .unwrap();
        assert_eq!(opened.migrated, still_pending);
        assert!(opened.problem.is_none(), "{:?}", opened.problem);
        opened.library.settle().await.unwrap();
        assert!(!replica.suspended(&mut conn).await.unwrap());
        assert_eq!(
            sent(&mut conn, &replica, "books", "title").await,
            [text("Middlemarch"), text("Romola")],
            "still pending: {still_pending}"
        );
        assert_eq!(
            sent(&mut conn, &replica, "books", "publisher").await,
            [text("Blackwood")],
            "still pending: {still_pending}"
        );
    }
}

/// A baseline is taken once: capture the application suspends itself after an open that ran the
/// migrations resumes sending what was written meanwhile.
#[tokio::test]
async fn a_baseline_once_taken_is_not_taken_again() {
    let (path, mut conn, replica) = collected_middlemarch("baseline-once").await;
    let opened = open(&path, registry(vec![books()]), (), &Upper::default())
        .await
        .unwrap();
    assert!(opened.migrated);
    replica.suspend(&mut conn).await.unwrap();
    exec(
        &mut conn,
        "UPDATE books SET publisher = 'Blackwood' WHERE id = 1",
    )
    .await;

    opened.library.settle().await.unwrap();
    assert!(!replica.suspended(&mut conn).await.unwrap());
    assert_eq!(
        sent(&mut conn, &replica, "books", "publisher").await,
        [text("Blackwood")]
    );
}

/// Capture left suspended for the migrations (a resume that failed twice), then resumed by the
/// application without this crate, as a build without it would.
async fn resumed_without_the_crate(name: &str, collections: fn() -> Vec<Collection>) -> PathBuf {
    let (path, mut conn) = database(name, Some(registry(collections()))).await;
    exec(
        &mut conn,
        "INSERT INTO books (title) VALUES ('Middlemarch')",
    )
    .await;
    exec(&mut conn, "INSERT INTO notes (body) VALUES ('Prelude')").await;
    let replica = Replica::new(registry(collections()));
    replica.collect(&mut conn).await.unwrap();
    let hooks = FailAfterMigrations::times(2);
    let refused = open(&path, registry(collections()), hooks, &Upper::default())
        .await
        .unwrap_err();
    assert!(matches!(refused, OpenError::CannotResume(_)), "{refused:?}");
    replica.resume(&mut conn, Resume::Baseline).await.unwrap();
    path
}

/// After capture suspended for the migrations was resumed without this crate, capture suspended
/// otherwise sends what was written meanwhile: by the application itself after an open, or by an
/// older registry that left a collection out.
#[tokio::test]
async fn a_resume_without_this_crate_leaves_no_baseline_due() {
    let path = resumed_without_the_crate("resumed-then-suspended", || vec![books()]).await;
    let opened = open(&path, registry(vec![books()]), (), &Upper::default())
        .await
        .unwrap();
    assert!(!opened.migrated);
    assert!(opened.problem.is_none(), "{:?}", opened.problem);
    let replica = opened.library.replica();
    let mut conn = options(&path).connect().await.unwrap();
    replica.suspend(&mut conn).await.unwrap();
    exec(
        &mut conn,
        "UPDATE books SET publisher = 'Blackwood' WHERE id = 1",
    )
    .await;
    opened.library.settle().await.unwrap();
    assert_eq!(
        sent(&mut conn, replica, "books", "publisher").await,
        [text("Blackwood")]
    );

    let both = || vec![books(), notes()];
    let path = resumed_without_the_crate("resumed-then-lost", both).await;
    let mut conn = options(&path).connect().await.unwrap();
    Replica::new(registry(vec![books()]))
        .install(&mut conn)
        .await
        .unwrap();
    exec(&mut conn, "UPDATE notes SET body = 'Finale' WHERE id = 1").await;
    let opened = open(&path, registry(both()), (), &Upper::default())
        .await
        .unwrap();
    assert!(opened.problem.is_none(), "{:?}", opened.problem);
    let replica = opened.library.replica();
    assert!(!replica.suspended(&mut conn).await.unwrap());
    assert_eq!(
        sent(&mut conn, replica, "notes", "body").await,
        [text("Prelude"), text("Finale")]
    );
}

/// An update's registry adds a collection whose table already holds rows: the open records them
/// and takes one step, and `settle` adopts the rest in steps.
#[tokio::test]
async fn a_collection_an_update_adds_is_installed_in_steps() {
    let (path, mut conn) = database("added", Some(registry(vec![books()]))).await;
    for n in 0..5 {
        sqlx::query("INSERT INTO notes (body) VALUES (?)")
            .bind(format!("note {n}"))
            .execute(&mut conn)
            .await
            .unwrap();
    }

    let mut config = Config::new(options(&path), registry(vec![books(), notes()]));
    config.collect_rows = 2;
    let opened = Library::open(config, (), &()).await.unwrap();
    assert!(opened.problem.is_none(), "{:?}", opened.problem);
    assert!(opened.more);
    let replica = opened.library.replica();
    assert!(sent(&mut conn, replica, "notes", "body").await.len() < 5);

    let settled = opened.library.settle().await.unwrap();
    assert!(!settled.more && settled.steps >= 2, "{settled:?}");
    assert_eq!(sent(&mut conn, replica, "notes", "body").await.len(), 5);
    assert_eq!(replica.uncollected_rows(&mut conn, 100).await.unwrap(), 0);
}

/// Each step of `settle` waits for the pacer, which leaves the lock free for its pause once
/// writers have held it for its hold.
#[tokio::test]
async fn settle_keeps_to_the_pacer() {
    let (path, mut conn) = database("paced", Some(registry(vec![books()]))).await;
    for n in 0..6 {
        sqlx::query("INSERT INTO books (title) VALUES (?)")
            .bind(format!("Middlemarch, book {n}"))
            .execute(&mut conn)
            .await
            .unwrap();
    }
    let pause = Duration::from_millis(40);
    let mut config = Config::new(options(&path), registry(vec![books()]));
    config.collect_rows = 2;
    config.pacer = Arc::new(Pacer::new(Duration::ZERO, pause));
    let opened = Library::open(config, (), &()).await.unwrap();

    let began = Instant::now();
    let settled = opened.library.settle().await.unwrap();
    assert!(settled.steps >= 3, "{settled:?}");
    assert!(began.elapsed() >= pause * settled.steps as u32);
    let replica = opened.library.replica();
    assert_eq!(replica.uncollected_rows(&mut conn, 100).await.unwrap(), 0);
}

/// A registry that left a collection out lost its capture; the open of a registry that has it
/// again resumes, sending what was written meanwhile.
#[tokio::test]
async fn capture_an_older_registry_lost_resumes_at_open() {
    let (path, mut conn) = database("lost", Some(registry(vec![books(), notes()]))).await;
    Replica::new(registry(vec![books()]))
        .install(&mut conn)
        .await
        .unwrap();
    exec(&mut conn, "INSERT INTO notes (body) VALUES ('Finale')").await;

    let opened = open(&path, registry(vec![books(), notes()]), (), &())
        .await
        .unwrap();
    assert!(opened.problem.is_none(), "{:?}", opened.problem);
    let replica = opened.library.replica();
    assert_eq!(
        sent(&mut conn, replica, "notes", "body").await,
        [text("Finale")]
    );
}

#[tokio::test]
async fn a_newer_kernel_stops_sync_and_the_migrations_but_not_the_open() {
    let (path, mut conn) = database("newer", Some(registry(vec![books()]))).await;
    exec(
        &mut conn,
        "UPDATE fongo_meta SET value = 99 WHERE key = 'layout'",
    )
    .await;

    let opened = open(&path, registry(vec![books()]), (), &()).await.unwrap();
    assert!(opened.synced);
    assert!(
        matches!(opened.problem, Some(Problem::NewerKernel { found: 99, .. })),
        "{:?}",
        opened.problem
    );
    assert!(matches!(
        opened.library.settle().await,
        Err(Problem::NewerKernel { found: 99, .. })
    ));

    let migrations = Upper::default();
    let refused = open(&path, registry(vec![books()]), (), &migrations)
        .await
        .unwrap_err();
    assert!(
        matches!(refused, OpenError::CannotPause(Problem::NewerKernel { .. })),
        "{refused:?}"
    );
    assert_eq!(migrations.ran.load(Ordering::Relaxed), 0);
}

/// Records each step it sees in a table of the application's, then fails if told to.
struct Record {
    fail: bool,
}

impl Hooks for Record {
    async fn before(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
        sqlx::query("CREATE TABLE IF NOT EXISTS seen (rows INTEGER)")
            .execute(conn)
            .await?;
        Ok(())
    }

    async fn after(
        &self,
        conn: &mut SqliteConnection,
        collected: &Collected,
    ) -> Result<(), BoxError> {
        sqlx::query("INSERT INTO seen VALUES (?)")
            .bind(collected.rows as i64)
            .execute(conn)
            .await?;
        if self.fail {
            return Err("the application's repair failed".into());
        }
        Ok(())
    }
}

/// The hooks write in the step's transaction: a failing one keeps nothing of the step, theirs or
/// the kernel's.
#[tokio::test]
async fn hooks_write_in_the_steps_transaction() {
    let (path, mut conn) = database("hooks", Some(registry(vec![books()]))).await;
    let replica = Replica::new(registry(vec![books()]));
    replica.suspend(&mut conn).await.unwrap();
    exec(&mut conn, "INSERT INTO books (title) VALUES ('Romola')").await;

    let opened = open(&path, registry(vec![books()]), Record { fail: true }, &())
        .await
        .unwrap();
    assert!(
        matches!(opened.problem, Some(Problem::Hook(_))),
        "{:?}",
        opened.problem
    );
    assert!(replica.suspended(&mut conn).await.unwrap());
    assert!(!exists(&mut conn, "table", "seen").await);

    let opened = open(&path, registry(vec![books()]), Record { fail: false }, &())
        .await
        .unwrap();
    assert!(opened.problem.is_none(), "{:?}", opened.problem);
    assert!(!replica.suspended(&mut conn).await.unwrap());
    let seen: i64 = sqlx::query_scalar("SELECT count(*) FROM seen")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(seen, 1);
}

/// Pending until asked a second time, as when another process migrated while this one waited
/// for the write lock.
#[derive(Default)]
struct MigratedMeanwhile {
    asked: AtomicUsize,
    ran: AtomicUsize,
}

impl Migrations for MigratedMeanwhile {
    async fn pending(&self, _conn: &mut SqliteConnection) -> Result<bool, BoxError> {
        Ok(self.asked.fetch_add(1, Ordering::Relaxed) == 0)
    }

    async fn run(&self, _conn: &mut SqliteConnection) -> Result<(), BoxError> {
        self.ran.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

#[tokio::test]
async fn migrations_another_process_ran_while_this_one_waited_are_not_run_again() {
    let (path, mut conn) = database("meanwhile", Some(registry(vec![books()]))).await;
    let migrations = MigratedMeanwhile::default();
    let opened = open(&path, registry(vec![books()]), (), &migrations)
        .await
        .unwrap();
    assert!(!opened.migrated);
    assert!(opened.problem.is_none(), "{:?}", opened.problem);
    assert_eq!(migrations.asked.load(Ordering::Relaxed), 2);
    assert_eq!(migrations.ran.load(Ordering::Relaxed), 0);
    assert!(capture_installed(&mut conn).await);
}

/// Another connection holding the write lock past the busy timeout stops sync at this open, not
/// the open.
#[tokio::test]
async fn a_busy_database_is_a_problem_the_next_open_retries() {
    let (path, mut conn) = database("busy", Some(registry(vec![books()]))).await;
    sqlx::raw_sql("BEGIN IMMEDIATE;")
        .execute(&mut conn)
        .await
        .unwrap();

    let config = Config::new(
        options(&path).busy_timeout(Duration::ZERO),
        registry(vec![books()]),
    );
    let opened = Library::open(config, (), &()).await.unwrap();
    assert!(
        matches!(opened.problem, Some(Problem::Busy)),
        "{:?}",
        opened.problem
    );
    sqlx::raw_sql("COMMIT;").execute(&mut conn).await.unwrap();
}

/// Libraries share nothing: each has its own database, pacer and lock, and opening several at
/// once is opening each.
#[tokio::test]
async fn libraries_open_at_once_each_on_its_own() {
    let (first, _a) = database("first", Some(registry(vec![books()]))).await;
    let (second, _b) = database("second", Some(registry(vec![books()]))).await;
    let (migrations, more) = (Upper::default(), Upper::default());
    let (one, other) = tokio::join!(
        open(&first, registry(vec![books()]), (), &migrations),
        open(&second, registry(vec![books()]), (), &more),
    );
    let (one, other) = (one.unwrap(), other.unwrap());
    assert!(one.migrated && other.migrated);
    assert!(!Arc::ptr_eq(one.library.pacer(), other.library.pacer()));
}

/// A schema the registry no longer fits keeps sync off but the library open, and the open after
/// it fits again sends what was written meanwhile.
#[tokio::test]
async fn a_registry_that_does_not_fit_keeps_sync_off_but_the_library_open() {
    let (path, mut conn) = database("unfit", Some(registry(vec![books()]))).await;
    let replica = Replica::new(registry(vec![books()]));
    replica.suspend(&mut conn).await.unwrap();
    exec(
        &mut conn,
        "INSERT INTO books (title) VALUES ('Daniel Deronda')",
    )
    .await;
    exec(
        &mut conn,
        "ALTER TABLE books RENAME COLUMN publisher TO imprint",
    )
    .await;

    let opened = open(&path, registry(vec![books()]), (), &()).await.unwrap();
    assert!(
        matches!(opened.problem, Some(Problem::Registry(_))),
        "{:?}",
        opened.problem
    );
    assert!(!capture_installed(&mut conn).await);

    exec(
        &mut conn,
        "ALTER TABLE books RENAME COLUMN imprint TO publisher",
    )
    .await;
    let opened = open(&path, registry(vec![books()]), (), &()).await.unwrap();
    assert!(opened.problem.is_none(), "{:?}", opened.problem);
    assert_eq!(
        sent(&mut conn, &replica, "books", "title").await,
        [text("Daniel Deronda")]
    );
}

/// A library with no kernel tables, as after another connection left sync, gets none from an
/// open or a settle.
#[tokio::test]
async fn a_library_that_left_sync_is_not_installed_again() {
    let (path, mut conn) = database("left", None).await;
    let opened = open(&path, registry(vec![books()]), (), &()).await.unwrap();
    assert!(!opened.synced);
    assert_eq!(opened.library.settle().await.unwrap().steps, 0);
    let kernel: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM sqlite_master WHERE name LIKE 'fongo!_%' ESCAPE '!'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(kernel, 0);
}

/// Tries a write from another connection while the migrations run.
struct TryAnotherWriter {
    path: PathBuf,
    refused: std::sync::Mutex<Option<bool>>,
}

impl Migrations for TryAnotherWriter {
    async fn pending(&self, conn: &mut SqliteConnection) -> Result<bool, BoxError> {
        Ok(!exists(conn, "table", "shelves").await)
    }

    async fn run(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
        let mut other = options(&self.path)
            .busy_timeout(Duration::ZERO)
            .connect()
            .await?;
        let written = sqlx::query("INSERT INTO books (title) VALUES ('Felix Holt')")
            .execute(&mut other)
            .await;
        other.close().await?;
        *self.refused.lock().unwrap() = Some(written.is_err());
        sqlx::query("CREATE TABLE shelves (id INTEGER PRIMARY KEY)")
            .execute(conn)
            .await?;
        Ok(())
    }
}

#[tokio::test]
async fn no_other_connection_writes_while_the_migrations_run() {
    let (path, conn) = database("exclusive", Some(registry(vec![books()]))).await;
    conn.close().await.unwrap();
    let migrations = TryAnotherWriter {
        path: path.clone(),
        refused: std::sync::Mutex::new(None),
    };
    let opened = open(&path, registry(vec![books()]), (), &migrations)
        .await
        .unwrap();
    assert!(opened.migrated);
    assert_eq!(*migrations.refused.lock().unwrap(), Some(true));
}

/// Capture suspended other than for migrations, as by the application itself, is resumed by
/// `settle` sending what was written meanwhile.
#[tokio::test]
async fn settle_resumes_capture_suspended_otherwise_and_sends_what_was_written() {
    let (path, mut conn, _) = collected_middlemarch("settle-resumes").await;
    let opened = open(&path, registry(vec![books()]), (), &()).await.unwrap();
    let replica = opened.library.replica();
    replica.suspend(&mut conn).await.unwrap();
    exec(&mut conn, "INSERT INTO books (title) VALUES ('Romola')").await;
    exec(
        &mut conn,
        "UPDATE books SET publisher = 'Blackwood' WHERE id = 1",
    )
    .await;

    let settled = opened.library.settle().await.unwrap();
    assert!(settled.steps >= 1, "{settled:?}");
    assert!(!replica.suspended(&mut conn).await.unwrap());
    assert_eq!(
        sent(&mut conn, replica, "books", "title").await,
        [text("Middlemarch"), text("Romola")]
    );
    assert_eq!(
        sent(&mut conn, replica, "books", "publisher").await,
        [text("Blackwood")]
    );
}

/// Turns sync on, or leaves it, from another connection the first time it is asked, as another
/// process might between the open's look and its lock.
struct SyncChangedMeanwhile {
    path: PathBuf,
    turn_on: bool,
    asked: AtomicUsize,
}

impl Migrations for SyncChangedMeanwhile {
    async fn pending(&self, conn: &mut SqliteConnection) -> Result<bool, BoxError> {
        if self.asked.fetch_add(1, Ordering::SeqCst) == 0 {
            let mut other = options(&self.path).connect().await?;
            let replica = Replica::new(registry(vec![books()]));
            if self.turn_on {
                replica.install(&mut other).await?;
            } else {
                replica.uninstall(&mut other).await?;
            }
            other.close().await?;
        }
        Ok(!exists(conn, "table", "shelves").await)
    }

    async fn run(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
        Upper::default().run(conn).await
    }
}

/// Whether the library syncs is asked again under the lock the migrations run in: sync turned on
/// meanwhile keeps what they rewrite from being sent, and sync left meanwhile leaves them to run
/// as on any library that does not sync.
#[tokio::test]
async fn sync_turned_on_or_left_while_the_open_looked() {
    let (path, mut conn) = database("turned-on", None).await;
    exec(
        &mut conn,
        "INSERT INTO books (title) VALUES ('Middlemarch')",
    )
    .await;
    let migrations = SyncChangedMeanwhile {
        path: path.clone(),
        turn_on: true,
        asked: AtomicUsize::new(0),
    };
    let opened = open(&path, registry(vec![books()]), (), &migrations)
        .await
        .unwrap();
    assert!(opened.synced && opened.migrated);
    assert!(opened.problem.is_none(), "{:?}", opened.problem);
    let replica = opened.library.replica();
    assert!(!replica.suspended(&mut conn).await.unwrap());
    assert_eq!(
        sent(&mut conn, replica, "books", "title").await,
        [text("Middlemarch")]
    );

    let (path, mut conn) = database("turned-off", Some(registry(vec![books()]))).await;
    let migrations = SyncChangedMeanwhile {
        path: path.clone(),
        turn_on: false,
        asked: AtomicUsize::new(0),
    };
    let opened = open(&path, registry(vec![books()]), (), &migrations)
        .await
        .unwrap();
    assert!(!opened.synced && opened.migrated);
    assert!(exists(&mut conn, "table", "shelves").await);
    assert!(!exists(&mut conn, "table", "fongo_meta").await);
}

/// Over kernel tables of an earlier layout nothing is collected before the migrations: the
/// suspend upgrades them whole, and the rows written before are sent once capture resumes, with
/// what the migrations made of them.
#[tokio::test]
async fn nothing_is_collected_from_an_earlier_layout_before_the_migrations() {
    let (path, mut conn) = database("layout-5", Some(registry(vec![books()]))).await;
    support::layout_5(&mut conn).await;
    exec(&mut conn, "INSERT INTO books (title) VALUES ('Romola')").await;

    let opened = open(&path, registry(vec![books()]), (), &Upper::default())
        .await
        .unwrap();
    assert!(opened.migrated);
    assert!(
        opened.collect_before.is_none(),
        "{:?}",
        opened.collect_before
    );
    assert!(opened.problem.is_none(), "{:?}", opened.problem);
    let replica = opened.library.replica();
    assert!(!replica.suspended(&mut conn).await.unwrap());
    assert_eq!(
        sent(&mut conn, replica, "books", "title").await,
        [text("ROMOLA")]
    );
}

/// Writes rows from another connection, twenty to a transaction, until told to stop.
fn writer(path: PathBuf, stop: Arc<AtomicBool>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut other = options(&path)
            .busy_timeout(Duration::from_secs(60))
            .connect()
            .await
            .unwrap();
        while !stop.load(Ordering::SeqCst) {
            sqlx::query(
                "INSERT INTO books (title)
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 20)
                 SELECT 'Felix Holt' FROM n",
            )
            .execute(&mut other)
            .await
            .unwrap();
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
}

/// `settle` takes the rows waiting when it can first count them, and stops, though another
/// connection keeps writing: with capture running, with capture suspended, which its first step
/// resumes, and over kernel tables of an earlier layout, which its first steps upgrade.
#[tokio::test]
async fn settle_stops_at_what_waited_while_a_writer_keeps_writing() {
    for case in ["running", "suspended", "layout 5"] {
        let (path, mut conn) = database("steady", Some(registry(vec![books()]))).await;
        if case == "layout 5" {
            support::layout_5(&mut conn).await;
        }
        for n in 0..200 {
            sqlx::query("INSERT INTO books (title) VALUES (?)")
                .bind(format!("Middlemarch, book {n}"))
                .execute(&mut conn)
                .await
                .unwrap();
        }
        let mut config = Config::new(options(&path), registry(vec![books()]));
        config.collect_rows = 10;
        config.pacer = Arc::new(Pacer::new(Duration::ZERO, Duration::from_millis(5)));
        let opened = Library::open(config, (), &()).await.unwrap();
        assert!(opened.problem.is_none(), "{case}: {:?}", opened.problem);
        if case == "suspended" {
            opened.library.replica().suspend(&mut conn).await.unwrap();
        }

        let stop = Arc::new(AtomicBool::new(false));
        let writes = writer(path.clone(), stop.clone());
        let stopped_first = {
            let stop = stop.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(60)).await;
                stop.swap(true, Ordering::SeqCst)
            })
        };
        let settled = opened.library.settle().await.unwrap();
        let stopped_by_settle = !stop.swap(true, Ordering::SeqCst);
        stopped_first.abort();
        writes.await.unwrap();
        assert!(
            stopped_by_settle,
            "{case}: settle ran until the writer stopped"
        );
        assert!(settled.rows >= 199, "{case}: {settled:?}");
    }
}
