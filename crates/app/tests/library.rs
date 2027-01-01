//! `Library::open` and `Library::settle` on files of their own: an application's migrations run
//! with capture suspended around them, capture left suspended resumes, an update's new
//! collection installs in steps, and what stops sync leaves the library open.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use fongo_sync_app::{
    BoxError, Config, Hooks, Library, Migrations, OpenError, Opened, Pacer, Problem, Refused,
};
use fongo_sync_client::sqlite::core::Value;
use fongo_sync_client::sqlite::{Collected, Collection, Registry, Replica};
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection, SqliteJournalMode};
use sqlx::{AssertSqlSafe, ConnectOptions, Connection};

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
        sqlx::query(*sql).execute(&mut conn).await.unwrap();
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
    sqlx::query(AssertSqlSafe(sql)).execute(conn).await.unwrap();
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
        .outbox(conn, u32::MAX)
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

/// The connect options may set SQLCipher's `key`, which their own debug output shows.
#[tokio::test]
async fn debug_output_shows_the_databases_file_and_not_its_key() {
    let (path, conn) = database("debug", None).await;
    conn.close().await.unwrap();
    let config = Config::new(
        options(&path).pragma("key", "'database-secret'"),
        registry(vec![books()]),
    );
    let of_config = [format!("{config:?}"), format!("{config:#?}")];
    let opened = Library::open(config, (), &()).await.unwrap();
    let of_library = [format!("{opened:?}"), format!("{:#?}", opened.library)];
    for text in of_config.iter().chain(&of_library) {
        assert!(!text.contains("database-secret"), "{text}");
        for shown in ["library.db", "books", "collect_rows"] {
            assert!(text.contains(shown), "no {shown} in {text}");
        }
    }
}

/// The lock the migrations ran under is gone once the open returns, and the library holds no
/// connection.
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

/// Without a journal SQLite undoes nothing, so an open that has migrations to run and edits to
/// collect stops before either writes, and says why; one with a journal does both.
#[tokio::test]
async fn an_open_without_a_journal_migrates_nothing_and_names_the_journal_mode() {
    let (path, mut conn, _) = collected_middlemarch("no-journal").await;
    exec(&mut conn, "INSERT INTO books (title) VALUES ('Romola')").await;
    let migrations = Upper::default();
    let without = options(&path).journal_mode(SqliteJournalMode::Off);
    let config = Config::new(without, registry(vec![books()]));
    let refused = Library::open(config, (), &migrations).await.unwrap_err();
    assert!(matches!(refused, OpenError::CannotPause(_)), "{refused:?}");
    let mut why = String::new();
    let mut error: Option<&dyn std::error::Error> = Some(&refused);
    while let Some(e) = error {
        why.push_str(&format!("{e}; "));
        error = e.source();
    }
    assert!(why.contains("journal_mode=OFF"), "{why}");
    assert_eq!(migrations.ran.load(Ordering::Relaxed), 0);
    assert!(!exists(&mut conn, "table", "shelves").await);
    assert!(capture_installed(&mut conn).await);
    let marks: i64 = sqlx::query_scalar("SELECT count(*) FROM fongo_dirty")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(marks, 1);

    let opened = open(&path, registry(vec![books()]), (), &migrations)
        .await
        .unwrap();
    assert!(opened.migrated && opened.problem.is_none() && opened.collect_before.is_none());
    assert_eq!(titles(&mut conn).await, ["MIDDLEMARCH", "ROMOLA"]);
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

/// A resume after the migrations that fails keeps nothing of them: the schema, the titles and
/// capture are as before the open, what is written next is captured, and the next open runs them
/// again.
#[tokio::test]
async fn a_resume_after_the_migrations_that_fails_keeps_nothing_of_them() {
    let (path, mut conn, replica) = collected_middlemarch("resume-fails").await;
    let migrations = Upper::default();
    let hooks = FailAfterMigrations::times(1);
    let refused = open(&path, registry(vec![books()]), hooks, &migrations)
        .await
        .unwrap_err();
    assert!(
        matches!(refused, OpenError::CannotResume(Problem::Hook(_))),
        "{refused:?}"
    );
    assert_eq!(migrations.ran.load(Ordering::Relaxed), 1);
    assert!(!exists(&mut conn, "table", "shelves").await);
    assert_eq!(titles(&mut conn).await, ["Middlemarch"]);
    assert!(!replica.suspended(&mut conn).await.unwrap());
    assert!(capture_installed(&mut conn).await);
    exec(
        &mut conn,
        "UPDATE books SET publisher = 'Blackwood' WHERE id = 1",
    )
    .await;

    let opened = open(&path, registry(vec![books()]), (), &migrations)
        .await
        .unwrap();
    assert!(opened.migrated);
    assert!(opened.problem.is_none(), "{:?}", opened.problem);
    assert_eq!(titles(&mut conn).await, ["MIDDLEMARCH"]);
    assert_eq!(
        sent(&mut conn, &replica, "books", "title").await,
        [text("Middlemarch")]
    );
    assert_eq!(
        sent(&mut conn, &replica, "books", "publisher").await,
        [text("Blackwood")]
    );
}

async fn titles(conn: &mut SqliteConnection) -> Vec<String> {
    sqlx::query_scalar("SELECT title FROM books ORDER BY id")
        .fetch_all(conn)
        .await
        .unwrap()
}

/// Rewrites every title, then fails before the migration commits.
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

/// Migrations that fail part-way keep nothing: what they rewrote is as it was and capture runs,
/// so what another connection writes after the failed open is sent as written, whether the next
/// open runs them or another build has none.
#[tokio::test]
async fn migrations_that_fail_part_way_keep_nothing() {
    for still_pending in [true, false] {
        let (path, mut conn, replica) = collected_middlemarch("fail-part-way").await;
        let refused = open(&path, registry(vec![books()]), (), &UpperThenFail)
            .await
            .unwrap_err();
        assert!(matches!(refused, OpenError::Migrations(_)), "{refused:?}");
        assert_eq!(titles(&mut conn).await, ["Middlemarch"]);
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

/// Stop after the migration has changed both schema and data. Preparation
/// already committed two separate steps, each with an application hook.
#[tokio::test]
async fn failed_and_cancelled_migrations_keep_only_committed_preparation_steps() {
    struct Interrupted {
        cancel: bool,
        reached: tokio::sync::Notify,
    }

    impl Migrations for Interrupted {
        async fn pending(&self, conn: &mut SqliteConnection) -> Result<bool, BoxError> {
            Upper::default().pending(conn).await
        }

        async fn run(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
            Upper::default().run(conn).await?;
            if self.cancel {
                self.reached.notify_one();
                std::future::pending::<()>().await;
            }
            Err("migration interrupted".into())
        }
    }

    for cancel in [false, true] {
        let (path, mut conn) = database("interrupted", Some(registry(vec![books()]))).await;
        exec(
            &mut conn,
            "INSERT INTO books (title) VALUES ('Romola'), ('Middlemarch')",
        )
        .await;
        let mut config = Config::new(options(&path), registry(vec![books()]));
        config.collect_rows = 1;
        config.state_dir = Some(path.parent().unwrap().to_owned());
        let migration = Interrupted {
            cancel,
            reached: tokio::sync::Notify::new(),
        };
        let mut opening = Box::pin(Library::open(
            config.clone(),
            Record { fail: false },
            &migration,
        ));
        if cancel {
            tokio::select! {
                result = &mut opening => panic!("expected migration to pause: {result:?}"),
                () = migration.reached.notified() => {}
            }
            drop(opening);
            // Wait for the dropped connection to release the write lock.
            exec(&mut conn, "BEGIN IMMEDIATE").await;
            exec(&mut conn, "ROLLBACK").await;
        } else {
            assert!(
                matches!(opening.await, Err(OpenError::Migrations(e)) if e.to_string() == "migration interrupted")
            );
        }

        let replica = Replica::new(registry(vec![books()]));
        assert!(!exists(&mut conn, "table", "shelves").await);
        assert_eq!(titles(&mut conn).await, ["Romola", "Middlemarch"]);
        assert!(!replica.suspended(&mut conn).await.unwrap());
        // The final collection inside the failed transaction also ran the
        // hook, but only the two earlier one-row steps can have survived.
        let seen: Vec<i64> = sqlx::query_scalar("SELECT rows FROM seen ORDER BY rowid")
            .fetch_all(&mut conn)
            .await
            .unwrap();
        assert_eq!(seen, [1, 1]);
        let queued = replica.outbox(&mut conn, u32::MAX).await.unwrap().changes;
        assert_eq!(queued.iter().filter(|c| c.field == "title").count(), 2);
        let opened = Library::open(config, (), &Upper::default()).await.unwrap();
        assert!(opened.migrated);
        opened.library.settle().await.unwrap();
        assert_eq!(titles(&mut conn).await, ["ROMOLA", "MIDDLEMARCH"]);
        assert_eq!(
            replica.outbox(&mut conn, u32::MAX).await.unwrap().changes,
            queued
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

/// A hook that lowers the longest value its connection stores keeps sync off, as a fault of the
/// application's, and the library open. What was written meanwhile goes once it no longer does.
#[tokio::test]
async fn a_connection_whose_length_limit_was_lowered_keeps_sync_off_but_the_library_open() {
    use fongo_sync_client::sqlite::Error;
    use libsqlite3_sys as ffi;

    struct Lowers(Arc<AtomicBool>);
    impl Hooks for Lowers {
        async fn check_schema(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
            if self.0.load(Ordering::SeqCst) {
                conn.ping().await?;
                let mut handle = conn.lock_handle().await?;
                let raw = handle.as_raw_handle().as_ptr();
                // SAFETY: the handle is open and locked.
                unsafe { ffi::sqlite3_limit(raw, ffi::SQLITE_LIMIT_LENGTH, 1 << 20) };
            }
            Ok(())
        }
    }

    let (path, mut conn) = database("lowered", Some(registry(vec![books()]))).await;
    exec(&mut conn, "INSERT INTO books (title) VALUES ('Romola')").await;
    let lowers = Arc::new(AtomicBool::new(true));
    let books = || registry(vec![books()]);
    let opened = open(&path, books(), Lowers(lowers.clone()), &()).await;
    let opened = opened.unwrap();
    assert!(
        matches!(
            opened.problem,
            Some(Problem::Registry(Error::LengthLimit {
                allowed: 1_048_576,
                ..
            }))
        ),
        "{:?}",
        opened.problem
    );
    let settled = opened.library.settle().await;
    assert!(settled.is_err(), "{settled:?}");
    let replica = opened.library.replica();
    assert!(sent(&mut conn, replica, "books", "title").await.is_empty());

    lowers.store(false, Ordering::SeqCst);
    opened.library.settle().await.unwrap();
    assert_eq!(sent(&mut conn, replica, "books", "title").await.len(), 1);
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

/// Another app version can upgrade the database between open and settle. Once the
/// count sees the newer registry, a hook using the old schema must not mask that error.
#[tokio::test]
async fn settle_reports_a_newer_registry_before_running_old_hooks() {
    struct CheckNotes;
    impl Hooks for CheckNotes {
        async fn before(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
            sqlx::query("SELECT body FROM notes LIMIT 1")
                .execute(conn)
                .await?;
            Ok(())
        }
    }

    let (path, mut conn) = database("upgrade-between", Some(registry(vec![books()]))).await;
    let opened = open(&path, registry(vec![books()]), CheckNotes, &())
        .await
        .unwrap();
    assert!(opened.problem.is_none());
    exec(&mut conn, "ALTER TABLE notes RENAME COLUMN body TO content").await;
    exec(&mut conn, "ALTER TABLE books ADD COLUMN review TEXT").await;
    let newer = Replica::new(registry(vec![books().field("review")]));
    newer.install(&mut conn).await.unwrap();
    exec(&mut conn, "INSERT INTO books (review) VALUES ('waiting')").await;

    let result = opened.library.settle().await;
    assert!(
        matches!(&result, Err(Problem::NewerApplication {collection, field})
        if collection == "books" && field == "review"),
        "{result:?}"
    );
    assert_eq!(newer.uncollected_rows(&mut conn, 10).await.unwrap(), 1);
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

/// A client upgrade can leave the kernel and app schema unchanged.
async fn future_client(conn: &mut SqliteConnection) {
    exec(
        conn,
        "CREATE TABLE fongo_client_meta (layout INTEGER NOT NULL)",
    )
    .await;
    exec(conn, "INSERT INTO fongo_client_meta VALUES (9999)").await;
}

#[tokio::test]
async fn newer_client_layout_keeps_plain_edits_pending_before_open_and_settle_hooks() {
    use fongo_sync_client::Error::NewerClientTables;

    struct Count(Arc<AtomicUsize>);
    impl Hooks for Count {
        async fn before(&self, _: &mut SqliteConnection) -> Result<(), BoxError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    let (path, mut conn) = database("client-open", Some(registry(vec![books()]))).await;
    exec(&mut conn, "INSERT INTO books (title) VALUES ('Romola')").await;
    future_client(&mut conn).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let opened = open(&path, registry(vec![books()]), Count(calls.clone()), &())
        .await
        .unwrap();
    let settled = opened.library.settle().await;
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    assert!(opened.synced);
    assert!(matches!(
        opened.problem,
        Some(Problem::Files(NewerClientTables { found: 9999, .. }))
    ));
    assert!(matches!(
        settled,
        Err(Problem::Files(NewerClientTables { found: 9999, .. }))
    ));
    let replica = opened.library.replica();
    assert_eq!(replica.uncollected_rows(&mut conn, 10).await.unwrap(), 1);
    exec(&mut conn, "DROP TABLE fongo_client_meta").await;
    opened.library.settle().await.unwrap();
    assert_eq!(
        sent(&mut conn, replica, "books", "title").await,
        [text("Romola")]
    );
}

#[tokio::test]
async fn newer_client_layout_stops_migrations_even_before_a_kernel_upgrade() {
    use fongo_sync_client::Error::NewerClientTables;

    for older in [false, true] {
        let (path, mut conn) = database("client-migrate", Some(registry(vec![books()]))).await;
        if older {
            support::layout_5(&mut conn).await;
        }
        exec(&mut conn, "INSERT INTO books (title) VALUES ('Romola')").await;
        future_client(&mut conn).await;
        let migrations = Upper::default();
        let result = open(&path, registry(vec![books()]), (), &migrations).await;
        assert_eq!(migrations.ran.load(Ordering::Relaxed), 0);
        assert!(matches!(
            result,
            Err(OpenError::CannotPause(Problem::Files(NewerClientTables {
                found: 9999,
                ..
            })))
        ));
        assert!(!exists(&mut conn, "table", "shelves").await);
        assert!(capture_installed(&mut conn).await);

        exec(&mut conn, "DROP TABLE fongo_client_meta").await;
        let opened = open(&path, registry(vec![books()]), (), &migrations)
            .await
            .unwrap();
        assert!(opened.migrated);
        assert_eq!(migrations.ran.load(Ordering::Relaxed), 1);
        let expected = if older { "ROMOLA" } else { "Romola" };
        assert_eq!(
            sent(&mut conn, opened.library.replica(), "books", "title").await,
            [text(expected)]
        );
    }
}

/// Even if the migration itself would clear a schema refusal, it must
/// leave the original rows and capture intact for a compatible build.
#[tokio::test]
async fn schema_refusal_stops_migration_before_suspending_or_upgrading_capture() {
    struct RefuseBeforeMigration;
    impl Hooks for RefuseBeforeMigration {
        async fn check_schema(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
            if !exists(conn, "table", "shelves").await {
                return Err("unsupported source schema".into());
            }
            Ok(())
        }
    }

    for older in [false, true] {
        let (path, mut conn) = database("schema-refused", Some(registry(vec![books()]))).await;
        if older {
            support::layout_5(&mut conn).await;
        }
        exec(&mut conn, "INSERT INTO books (title) VALUES ('Romola')").await;
        let migrations = Upper::default();
        let result = open(
            &path,
            registry(vec![books()]),
            RefuseBeforeMigration,
            &migrations,
        )
        .await;
        assert_eq!(migrations.ran.load(Ordering::Relaxed), 0);
        assert!(
            matches!(result, Err(OpenError::CannotPause(Problem::Hook(e))) if e.to_string() == "unsupported source schema")
        );
        assert!(!exists(&mut conn, "table", "shelves").await);
        assert_eq!(titles(&mut conn).await, ["Romola"]);
        assert!(capture_installed(&mut conn).await);

        let opened = open(&path, registry(vec![books()]), (), &migrations)
            .await
            .unwrap();
        assert!(opened.migrated);
        assert_eq!(migrations.ran.load(Ordering::Relaxed), 1);
        let expected = if older { "ROMOLA" } else { "Romola" };
        assert_eq!(
            sent(&mut conn, opened.library.replica(), "books", "title").await,
            [text(expected)]
        );
    }
}

#[tokio::test]
async fn schema_refusal_after_migration_rolls_back_the_rewrite_and_restores_capture() {
    struct RefuseAfterMigration;
    impl Hooks for RefuseAfterMigration {
        async fn check_schema(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
            if exists(conn, "table", "shelves").await {
                return Err("invalid migrated schema".into());
            }
            Ok(())
        }
    }

    let (path, mut conn, replica) = collected_middlemarch("schema-after").await;
    let migrations = Upper::default();
    let result = open(
        &path,
        registry(vec![books()]),
        RefuseAfterMigration,
        &migrations,
    )
    .await;
    assert!(
        matches!(result, Err(OpenError::CannotResume(Problem::Hook(e)))
        if e.to_string() == "invalid migrated schema")
    );
    assert_eq!(migrations.ran.load(Ordering::Relaxed), 1);
    assert!(!exists(&mut conn, "table", "shelves").await);
    assert_eq!(titles(&mut conn).await, ["Middlemarch"]);
    assert!(!replica.suspended(&mut conn).await.unwrap());
    exec(&mut conn, "UPDATE books SET title = 'Romola'").await;
    assert_eq!(replica.uncollected_rows(&mut conn, 10).await.unwrap(), 1);
}

/// Records each step it sees in a table of the application's, then fails if told to.
#[derive(Debug)]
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
    // Initial check, migration transaction and ordinary opening transaction.
    assert_eq!(migrations.asked.load(Ordering::Relaxed), 3);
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

/// Once another connection leaves sync, the last committed step still
/// counts but its remaining queue no longer exists.
#[tokio::test]
async fn leaving_sync_between_settle_steps_clears_more() {
    struct Pause {
        pacer: Arc<Pacer>,
        collecting: Arc<tokio::sync::Notify>,
    }

    impl Hooks for Pause {
        async fn after(&self, _: &mut SqliteConnection, step: &Collected) -> Result<(), BoxError> {
            if step.more {
                self.pacer.after_another_writer();
                self.collecting.notify_one();
            }
            Ok(())
        }
    }

    let (path, mut conn) = database("leave-between-steps", Some(registry(vec![books()]))).await;
    let mut config = Config::new(options(&path), registry(vec![books()]));
    config.collect_rows = 1;
    config.pacer = Arc::new(Pacer::new(Duration::MAX, Duration::from_secs(60)));
    let collecting = Arc::new(tokio::sync::Notify::new());
    let hooks = Pause {
        pacer: config.pacer.clone(),
        collecting: collecting.clone(),
    };
    let library = Library::open(config, hooks, &()).await.unwrap().library;
    exec(
        &mut conn,
        "INSERT INTO books (title) VALUES ('one'), ('two'), ('three')",
    )
    .await;
    let settle = library.settle();
    tokio::pin!(settle);
    tokio::select! {
        result = &mut settle => panic!("collection finished before uninstall: {result:?}"),
        () = async {
            collecting.notified().await;
            library.replica().uninstall(&mut conn).await.unwrap();
        } => {}
    }
    // Advance the pacer's pause only after uninstall has committed.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(61)).await;
    let settled = settle.await.unwrap();
    assert_eq!((settled.steps, settled.rows), (1, 1));
    assert!(!settled.more);
    assert!(!exists(&mut conn, "table", "fongo_meta").await);
    assert_eq!(titles(&mut conn).await.len(), 3);
}

/// After leaving sync, an ordinary local writer may hold the write
/// lock. A settle with no kernel tables needs only a read.
#[tokio::test]
async fn settling_after_leaving_sync_needs_no_write_lock() {
    let (path, mut conn) = database("left-busy", Some(registry(vec![books()]))).await;
    let config = Config::new(
        options(&path).busy_timeout(Duration::ZERO),
        registry(vec![books()]),
    );
    let opened = Library::open(config, (), &()).await.unwrap();
    assert!(opened.synced);
    opened.library.replica().uninstall(&mut conn).await.unwrap();
    exec(&mut conn, "BEGIN IMMEDIATE").await;
    let settled = opened.library.settle().await.unwrap();
    assert_eq!((settled.steps, settled.rows, settled.more), (0, 0, false));
    exec(&mut conn, "ROLLBACK").await;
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

/// A concurrent upgrade or restore leaves the registry unchanged but
/// invalidates the schema read that selected an ordinary open or migration.
#[tokio::test]
async fn open_rechecks_the_app_version_before_collecting_or_resuming() {
    struct Changed {
        path: PathBuf,
        version: i64,
    }

    impl Migrations for Changed {
        async fn pending(&self, conn: &mut SqliteConnection) -> Result<bool, BoxError> {
            let found: i64 = sqlx::query_scalar("PRAGMA user_version")
                .fetch_one(&mut *conn)
                .await?;
            if !conn.is_in_transaction() {
                let mut other = options(&self.path).connect().await?;
                exec(
                    &mut other,
                    &format!("PRAGMA user_version = {}", self.version),
                )
                .await;
                exec(&mut other, "INSERT INTO books (title) VALUES ('Romola')").await;
                other.close().await?;
            }
            if found > 1 {
                return Err(fongo_sync_app::NewerSchema { found, known: 1 }.into());
            }
            Ok(found < 1)
        }

        async fn run(&self, _: &mut SqliteConnection) -> Result<(), BoxError> {
            panic!("the open must retry before preparing a migration");
        }
    }

    for (initial, version, suspended) in [(1, 2, false), (1, 0, false), (0, 2, false), (0, 2, true)]
    {
        let (path, mut conn) = database("open-version", Some(registry(vec![books()]))).await;
        let replica = Replica::new(registry(vec![books()]));
        if suspended {
            replica.suspend(&mut conn).await.unwrap();
        }
        exec(&mut conn, &format!("PRAGMA user_version = {initial}")).await;
        let change = Changed {
            path: path.clone(),
            version,
        };
        let result = open(&path, registry(vec![books()]), (), &change).await;
        if version == 2 {
            assert!(
                matches!(&result, Err(OpenError::Migrations(e)) if e.is::<fongo_sync_app::NewerSchema>()),
                "{result:?}"
            );
        } else {
            assert!(matches!(result, Err(OpenError::Busy)), "{result:?}");
        }
        assert_eq!(replica.suspended(&mut conn).await.unwrap(), suspended);
        if !suspended {
            assert_eq!(replica.uncollected_rows(&mut conn, 10).await.unwrap(), 1);
            assert!(sent(&mut conn, &replica, "books", "title").await.is_empty());
        }
        let opened = open(&path, registry(vec![books()]), (), &()).await.unwrap();
        opened.library.settle().await.unwrap();
        assert_eq!(
            sent(&mut conn, &replica, "books", "title").await,
            [text("Romola")]
        );
    }
}

#[tokio::test]
async fn a_schema_change_between_collection_steps_preserves_the_remaining_edit() {
    struct UpgradeAfterFirst;

    impl Hooks for UpgradeAfterFirst {
        async fn after(&self, conn: &mut SqliteConnection, _: &Collected) -> Result<(), BoxError> {
            // Make the new version visible at the first commit, with no
            // timing dependency on a competing writer.
            sqlx::query("PRAGMA user_version = 2").execute(conn).await?;
            Ok(())
        }
    }

    impl Migrations for UpgradeAfterFirst {
        async fn pending(&self, conn: &mut SqliteConnection) -> Result<bool, BoxError> {
            let found: i64 = sqlx::query_scalar("PRAGMA user_version")
                .fetch_one(conn)
                .await?;
            if found > 1 {
                return Err(fongo_sync_app::NewerSchema { found, known: 1 }.into());
            }
            Ok(found < 1)
        }

        async fn run(&self, _: &mut SqliteConnection) -> Result<(), BoxError> {
            panic!("a newer version is already installed");
        }
    }

    let (path, mut conn) = database("between-steps", Some(registry(vec![books()]))).await;
    exec(
        &mut conn,
        "INSERT INTO books (title) VALUES ('Romola'), ('Middlemarch')",
    )
    .await;
    let mut config = Config::new(options(&path), registry(vec![books()]));
    config.collect_rows = 1;
    let result = Library::open(config, UpgradeAfterFirst, &UpgradeAfterFirst).await;
    assert!(
        matches!(result, Err(OpenError::Migrations(e)) if e.is::<fongo_sync_app::NewerSchema>())
    );
    let replica = Replica::new(registry(vec![books()]));
    assert_eq!(replica.uncollected_rows(&mut conn, 10).await.unwrap(), 1);
    assert_eq!(sent(&mut conn, &replica, "books", "title").await.len(), 1);
    let opened = open(&path, registry(vec![books()]), (), &()).await.unwrap();
    opened.library.settle().await.unwrap();
    let titles = sent(&mut conn, &replica, "books", "title").await;
    assert_eq!(titles.len(), 2);
    assert!(titles.contains(&text("Romola")) && titles.contains(&text("Middlemarch")));
}

/// Even when no migration is pending, open must install the new registry
/// on a newly synced database and leave an uninstalled one alone.
#[tokio::test]
async fn a_sync_change_during_a_no_migration_open_is_observed() {
    for turn_on in [true, false] {
        let initial = (!turn_on).then(|| registry(vec![books()]));
        let (path, mut conn) = database("current-schema", initial).await;
        exec(
            &mut conn,
            "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT)",
        )
        .await;
        exec(&mut conn, "INSERT INTO notes (body) VALUES ('first')").await;
        let migrations = SyncChangedMeanwhile {
            path: path.clone(),
            turn_on,
            asked: AtomicUsize::new(0),
        };
        let opened = open(&path, registry(vec![books(), notes()]), (), &migrations)
            .await
            .unwrap();
        assert!(!opened.migrated);
        assert!(opened.problem.is_none(), "{:?}", opened.problem);
        assert_eq!(opened.synced, turn_on);
        assert_eq!(capture_installed(&mut conn).await, turn_on);
        if turn_on {
            let replica = opened.library.replica();
            assert_eq!(
                sent(&mut conn, replica, "notes", "body").await,
                [text("first")]
            );
            exec(&mut conn, "INSERT INTO notes (body) VALUES ('second')").await;
            opened.library.settle().await.unwrap();
            assert_eq!(
                sent(&mut conn, replica, "notes", "body").await,
                [text("first"), text("second")]
            );
        } else {
            assert!(!exists(&mut conn, "table", "fongo_meta").await);
        }
    }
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

const WRITE_TWENTY: &str = "INSERT INTO books (title)
    WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 20)
    SELECT 'Felix Holt' FROM n";

/// Writes rows from another connection, twenty to a transaction, until told to stop.
fn writer(path: PathBuf, stop: Arc<AtomicBool>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut other = options(&path)
            .busy_timeout(Duration::from_secs(60))
            .connect()
            .await
            .unwrap();
        while !stop.load(Ordering::SeqCst) {
            exec(&mut other, WRITE_TWENTY).await;
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
}

/// `settle` takes the rows waiting when it can first count them, and stops, though another
/// connection keeps writing: with capture running, with capture suspended, which its first step
/// resumes, and over kernel tables of an earlier layout, which its first steps upgrade.
#[tokio::test]
async fn settle_stops_at_what_waited_while_a_writer_keeps_writing() {
    // Keep the competing connection, but don't depend on SQLite granting
    // it the lock during a short pause. Also write twice a step's worth in
    // each after-hook, starting at open, so the queue cannot drain.
    struct More(tokio::sync::mpsc::Sender<()>);

    impl Hooks for More {
        async fn after(&self, conn: &mut SqliteConnection, _: &Collected) -> Result<(), BoxError> {
            sqlx::query(WRITE_TWENTY).execute(conn).await?;
            let _ = self.0.try_send(());
            Ok(())
        }
    }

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
        let (send, mut receive) = tokio::sync::mpsc::channel(1);
        let opened = Library::open(config, More(send), &()).await.unwrap();
        assert!(opened.problem.is_none(), "{case}: {:?}", opened.problem);
        if case == "suspended" {
            opened.library.replica().suspend(&mut conn).await.unwrap();
        }

        let mut other = options(&path).connect().await.unwrap();
        let writes = tokio::spawn(async move {
            while receive.recv().await.is_some() {
                exec(&mut other, WRITE_TWENTY).await;
            }
        });
        let settled = tokio::time::timeout(Duration::from_secs(60), opened.library.settle())
            .await
            .expect("settle ran until the writer stopped")
            .unwrap();
        drop(opened);
        writes.await.unwrap();
        assert!(settled.rows >= 199, "{case}: {settled:?}");
        // A resume takes the whole table at once. Otherwise open left
        // 199 rows plus 20 from its hook. Only the writer's first batch
        // can also commit before settle takes its initial count.
        if case != "suspended" {
            assert!(matches!(settled.steps, 22 | 24), "{case}: {settled:?}");
            assert!(settled.more, "{case}: {settled:?}");
            let pending = Replica::new(registry(vec![books()]))
                .uncollected_rows(&mut conn, usize::MAX)
                .await
                .unwrap();
            assert!(pending >= 219, "{case}: {pending} pending");
        }
    }
}

fn wal(path: &Path) -> SqliteConnectOptions {
    options(path).journal_mode(SqliteJournalMode::Wal)
}

/// Other connections open on the database, idle or reading, do not keep an open from running the
/// migrations: they hold no lock it waits for.
#[tokio::test]
async fn an_open_runs_the_migrations_beside_other_open_connections() {
    for (journal, reading) in [("wal", false), ("wal", true), ("delete", false)] {
        let (path, conn) = database("beside", Some(registry(vec![books()]))).await;
        conn.close().await.unwrap();
        let config = if journal == "wal" {
            wal(&path)
        } else {
            options(&path)
        };
        let mut other = config.clone().connect().await.unwrap();
        exec(
            &mut other,
            "INSERT INTO books (title) VALUES ('Middlemarch')",
        )
        .await;
        if reading {
            exec(&mut other, "BEGIN").await;
            assert_eq!(titles(&mut other).await, ["Middlemarch"]);
        }

        let started = Instant::now();
        let opened = Library::open(
            Config::new(
                config.busy_timeout(Duration::from_secs(5)),
                registry(vec![books()]),
            ),
            (),
            &Upper::default(),
        )
        .await
        .unwrap();
        assert!(opened.migrated, "{journal} {reading}");
        assert!(opened.problem.is_none(), "{journal}: {:?}", opened.problem);
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{journal} {reading}"
        );
        if reading {
            assert_eq!(titles(&mut other).await, ["Middlemarch"]);
            exec(&mut other, "COMMIT").await;
        }
        assert_eq!(titles(&mut other).await, ["MIDDLEMARCH"]);
        exec(&mut other, "INSERT INTO books (title) VALUES ('Romola')").await;
        let replica = opened.library.replica();
        replica.collect(&mut other).await.unwrap();
        assert_eq!(
            sent(&mut other, replica, "books", "title").await,
            [text("Middlemarch"), text("Romola")],
            "{journal} {reading}"
        );
    }
}

/// Polls `call` `polls` times, a few milliseconds apart, and drops it if it has not finished:
/// whether it finished.
async fn poll_then_drop(call: impl std::future::Future, polls: usize) -> bool {
    let mut call = std::pin::pin!(call);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    for _ in 0..polls {
        if call.as_mut().poll(&mut cx).is_ready() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(3)).await;
    }
    false
}

/// Dropping the open at any wait leaves the migration wholly committed
/// or rolled back. Capture stays active and only application edits are sent.
#[tokio::test]
async fn an_open_dropped_part_way_leaves_the_library_as_before_or_opened() {
    for journal in ["wal", "delete"] {
        let mut finished = false;
        for polls in 1..400 {
            let (path, conn) = database("dropped", Some(registry(vec![books()]))).await;
            conn.close().await.unwrap();
            let config = if journal == "wal" {
                wal(&path)
            } else {
                options(&path)
            }
            .busy_timeout(Duration::from_secs(10));
            let replica = Replica::new(registry(vec![books()]));
            let mut conn = config.clone().connect().await.unwrap();
            exec(
                &mut conn,
                "INSERT INTO books (title) VALUES ('Middlemarch')",
            )
            .await;
            replica.collect(&mut conn).await.unwrap();
            exec(&mut conn, "UPDATE books SET publisher = 'Blackwood'").await;
            conn.close().await.unwrap();

            let mut library = Config::new(config.clone(), registry(vec![books()]));
            library.collect_rows = 1;
            let migrations = Upper::default();
            finished = poll_then_drop(Library::open(library, (), &migrations), polls).await;

            let mut conn = config.clone().connect().await.unwrap();
            // The dropped open's connection ends what it began as it closes: wait for its lock.
            exec(&mut conn, "BEGIN IMMEDIATE").await;
            exec(&mut conn, "ROLLBACK").await;
            let case = format!("{journal}, dropped after {polls} polls");
            assert!(!replica.suspended(&mut conn).await.unwrap(), "{case}");
            assert!(capture_installed(&mut conn).await, "{case}");
            let migrated = exists(&mut conn, "table", "shelves").await;
            let title = if migrated {
                "MIDDLEMARCH"
            } else {
                "Middlemarch"
            };
            assert_eq!(titles(&mut conn).await, [title], "{case}");
            exec(&mut conn, "INSERT INTO books (title) VALUES ('Romola')").await;

            let opened = Library::open(
                Config::new(config, registry(vec![books()])),
                (),
                &Upper::default(),
            )
            .await
            .unwrap();
            assert_eq!(opened.migrated, !migrated, "{case}");
            opened.library.settle().await.unwrap();
            assert_eq!(
                sent(&mut conn, &replica, "books", "title").await,
                [text("Middlemarch"), text("Romola")],
                "{case}"
            );
            assert_eq!(
                sent(&mut conn, &replica, "books", "publisher").await,
                [text("Blackwood")],
                "{case}"
            );
            if finished {
                break;
            }
        }
        assert!(finished, "{journal}: the open never finished");
    }
}

/// Two migrations, each in a transaction of its own with its record, as sqlx's migrator runs them;
/// the second fails where told.
struct EachInItsOwn {
    fail: bool,
}

impl Migrations for EachInItsOwn {
    async fn pending(&self, conn: &mut SqliteConnection) -> Result<bool, BoxError> {
        if !exists(conn, "table", "migrations").await {
            return Ok(true);
        }
        let applied: i64 = sqlx::query_scalar("SELECT count(*) FROM migrations")
            .fetch_one(conn)
            .await?;
        Ok(applied < 2)
    }

    async fn run(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
        sqlx::query("CREATE TABLE IF NOT EXISTS migrations (version INTEGER PRIMARY KEY)")
            .execute(&mut *conn)
            .await?;
        let second = if self.fail {
            "INSERT INTO no_such_table VALUES (1)"
        } else {
            "UPDATE books SET title = upper(title)"
        };
        for (version, sql) in [
            (
                1,
                "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT)",
            ),
            (2, second),
        ] {
            let mut tx = conn.begin().await?;
            sqlx::query(sql).execute(&mut *tx).await?;
            sqlx::query("INSERT INTO migrations (version) VALUES (?)")
                .bind(version)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
        }
        Ok(())
    }
}

/// Migrations that each begin and commit a transaction of their own, as sqlx's migrator does, run
/// inside the open's: one that fails keeps nothing of those before it, nor of their records.
#[tokio::test]
async fn migrations_in_transactions_of_their_own_run_inside_the_opens() {
    let (path, mut conn, replica) = collected_middlemarch("each-own").await;
    let refused = open(
        &path,
        registry(vec![books()]),
        (),
        &EachInItsOwn { fail: true },
    )
    .await
    .unwrap_err();
    assert!(matches!(refused, OpenError::Migrations(_)), "{refused:?}");
    assert!(!exists(&mut conn, "table", "shelves").await);
    assert!(!exists(&mut conn, "table", "migrations").await);
    assert_eq!(titles(&mut conn).await, ["Middlemarch"]);
    assert!(!replica.suspended(&mut conn).await.unwrap());

    let opened = open(
        &path,
        registry(vec![books()]),
        (),
        &EachInItsOwn { fail: false },
    )
    .await
    .unwrap();
    assert!(opened.migrated);
    let applied: i64 = sqlx::query_scalar("SELECT count(*) FROM migrations")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(applied, 2);
    assert_eq!(titles(&mut conn).await, ["MIDDLEMARCH"]);
    assert_eq!(
        sent(&mut conn, &replica, "books", "title").await,
        [text("Middlemarch")]
    );
}

/// Rebuilds `authors`, which `bylines` references with a cascading delete, as SQLite's own way of
/// changing a table does; leaves a byline without its author where told.
struct RebuildAuthors {
    keys_off: bool,
    orphan: bool,
}

impl Migrations for RebuildAuthors {
    async fn pending(&self, conn: &mut SqliteConnection) -> Result<bool, BoxError> {
        Ok(!exists(conn, "table", "shelves").await)
    }

    async fn run(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
        let mut tx = conn.begin().await?;
        for sql in [
            "CREATE TABLE shelves (id INTEGER PRIMARY KEY)",
            "CREATE TABLE authors_new (id INTEGER PRIMARY KEY, name TEXT, born INTEGER)",
            "INSERT INTO authors_new (id, name) SELECT id, name FROM authors",
            "DROP TABLE authors",
            "ALTER TABLE authors_new RENAME TO authors",
        ] {
            sqlx::query(sql).execute(&mut *tx).await?;
        }
        if self.orphan {
            sqlx::query("DELETE FROM authors").execute(&mut *tx).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    fn foreign_keys_off(&self) -> bool {
        self.keys_off
    }
}

/// Migrations that ask for foreign keys off rebuild a referenced table without deleting the rows
/// that reference it, and keep nothing where they leave a row that breaks a foreign key.
#[tokio::test]
async fn migrations_with_foreign_keys_off_keep_what_references_a_rebuilt_table() {
    for (keys_off, orphan) in [(true, false), (false, false), (true, true)] {
        let (path, mut conn) = database("keys-off", Some(registry(vec![books()]))).await;
        for sql in [
            "CREATE TABLE authors (id INTEGER PRIMARY KEY, name TEXT)",
            "CREATE TABLE bylines (book INTEGER, author INTEGER REFERENCES authors (id) ON DELETE CASCADE)",
            "INSERT INTO books (title) VALUES ('Middlemarch')",
            "INSERT INTO authors (name) VALUES ('George Eliot')",
            "INSERT INTO bylines VALUES (1, 1)",
        ] {
            exec(&mut conn, sql).await;
        }
        let migrations = RebuildAuthors { keys_off, orphan };
        let case = format!("keys off {keys_off}, orphan {orphan}");
        let opened = open(&path, registry(vec![books()]), (), &migrations).await;
        let bylines: i64 = sqlx::query_scalar("SELECT count(*) FROM bylines")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        if orphan {
            assert!(matches!(opened, Err(OpenError::Migrations(_))), "{case}");
            assert!(!exists(&mut conn, "table", "shelves").await, "{case}");
            assert_eq!(bylines, 1, "{case}");
        } else {
            assert!(opened.unwrap().migrated, "{case}");
            assert_eq!(bylines, i64::from(keys_off), "{case}");
        }
    }
}

/// An open beside a writer that never stops still ends, and what the writer wrote before the
/// migrations is sent as written, never as they rewrote it: the steps before the migrations take
/// what waited when they began, and the migrations' transaction the rest.
#[tokio::test]
async fn an_open_beside_a_writer_that_never_stops_sends_nothing_the_migrations_rewrote() {
    let (path, conn) = database("steady", Some(registry(vec![books()]))).await;
    conn.close().await.unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let writing = writer(path.clone(), stop.clone());
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut config = Config::new(
        options(&path).busy_timeout(Duration::from_secs(60)),
        registry(vec![books()]),
    );
    // Steps slower than the writer, which writes twenty rows to a transaction.
    config.collect_rows = 1;
    let opened = tokio::time::timeout(
        Duration::from_secs(120),
        Library::open(config, (), &Upper::default()),
    )
    .await
    .expect("the open ended")
    .unwrap();
    stop.store(true, Ordering::SeqCst);
    writing.await.unwrap();
    assert!(opened.migrated);
    assert!(opened.problem.is_none(), "{:?}", opened.problem);
    let mut conn = options(&path).connect().await.unwrap();
    let replica = opened.library.replica();
    replica.collect(&mut conn).await.unwrap();
    // The writer may produce more than one page of changes. Check
    // distinct books as well as the count, since every title is alike.
    let outbox = replica.outbox(&mut conn, u32::MAX).await.unwrap();
    let titles: Vec<_> = outbox
        .changes
        .iter()
        .filter(|c| c.collection == "books" && c.field == "title")
        .collect();
    let (written, rewritten): (i64, i64) =
        sqlx::query_as("SELECT count(*), count(*) FILTER (WHERE title = 'FELIX HOLT') FROM books")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert!(rewritten > 0);
    assert_eq!(
        titles.len() as i64,
        written,
        "every row written is sent once"
    );
    let distinct: std::collections::BTreeSet<_> = titles.iter().map(|c| c.gid).collect();
    assert_eq!(
        distinct.len(),
        titles.len(),
        "every book has one title write"
    );
    for change in titles {
        assert_eq!(change.value, text("Felix Holt"), "{:?}", change.gid);
    }
}

/// Sets every publisher, rewrites every title, runs `statements`, then makes the table that ends
/// it and sets every publisher again with the statement it set them with first. It passes the
/// first error on, as a migration must, or with `go_on` goes on past every error.
struct Misbehaves {
    statements: &'static [&'static str],
    go_on: bool,
}

impl Migrations for Misbehaves {
    async fn pending(&self, conn: &mut SqliteConnection) -> Result<bool, BoxError> {
        Ok(!exists(conn, "table", "shelves").await)
    }

    async fn run(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
        const SET: &str = "UPDATE books SET publisher = ?1";
        sqlx::query(SET)
            .bind("Blackwood")
            .execute(&mut *conn)
            .await?;
        sqlx::query("UPDATE books SET title = upper(title)")
            .execute(&mut *conn)
            .await?;
        let mut first = None;
        for sql in self.statements {
            if let Err(e) = sqlx::query(*sql).execute(&mut *conn).await {
                first.get_or_insert(e);
            }
            if !self.go_on
                && let Some(e) = first.take()
            {
                return Err(e.into());
            }
        }
        for done in [
            sqlx::query("CREATE TABLE shelves (id INTEGER PRIMARY KEY)")
                .execute(&mut *conn)
                .await,
            sqlx::query(SET).bind("Chapman").execute(&mut *conn).await,
        ] {
            if !self.go_on {
                done?;
            }
        }
        Ok(())
    }
}

/// The open refuses its migrations what would end its transaction, settings SQLite does not
/// change inside one, and every write once it has ended, as where a migration went on past an
/// error that rolled it back: it fails and keeps nothing, sends nothing, and leaves capture as it
/// was.
#[tokio::test]
async fn migrations_cannot_end_the_opens_transaction_or_go_on_past_its_end() {
    let pragma = |name: &str| Refused::Pragma { name: name.into() };
    let cases: [(&[&str], bool, Option<Refused>); 11] = [
        (
            &["INSERT OR ROLLBACK INTO books (id, title) VALUES (1, 'Romola')"],
            true,
            Some(Refused::TransactionEnded),
        ),
        (
            &["INSERT OR ROLLBACK INTO books (id, title) VALUES (1, 'Romola')"],
            false,
            None,
        ),
        (
            &["INSERT INTO guarded VALUES (1)"],
            true,
            Some(Refused::TransactionEnded),
        ),
        (&["ROLLBACK"], true, Some(Refused::TransactionStatement)),
        (&["COMMIT"], false, Some(Refused::TransactionStatement)),
        (&["COMMIT"], true, Some(Refused::TransactionStatement)),
        (&["BEGIN"], false, Some(Refused::TransactionStatement)),
        (
            &["PRAGMA foreign_keys = OFF"],
            true,
            Some(Refused::ForeignKeys),
        ),
        (
            &["PRAGMA journal_mode = WAL"],
            false,
            Some(pragma("journal_mode")),
        ),
        (
            &["PRAGMA main.synchronous = 0"],
            true,
            Some(pragma("synchronous")),
        ),
        (&["VACUUM"], false, Some(Refused::Vacuum)),
    ];
    for (statements, go_on, refused) in cases {
        let case = format!("{statements:?}, going on {go_on}");
        let (path, mut conn, replica) = collected_middlemarch("fenced").await;
        exec(
            &mut conn,
            "CREATE TABLE guarded (id INTEGER);
             CREATE TRIGGER guard BEFORE INSERT ON guarded
             BEGIN SELECT RAISE(ROLLBACK, 'refused'); END",
        )
        .await;
        let migrations = Misbehaves { statements, go_on };
        let failed = match open(&path, registry(vec![books()]), (), &migrations).await {
            Err(OpenError::Migrations(e)) => e,
            other => panic!("{case}: {other:?}"),
        };
        assert_eq!(
            failed.downcast_ref::<Refused>(),
            refused.as_ref(),
            "{case}: {failed}"
        );
        assert_eq!(titles(&mut conn).await, ["Middlemarch"], "{case}");
        let publishers: Vec<Option<String>> = sqlx::query_scalar("SELECT publisher FROM books")
            .fetch_all(&mut conn)
            .await
            .unwrap();
        assert_eq!(publishers, [None], "{case}");
        assert!(!exists(&mut conn, "table", "shelves").await, "{case}");
        assert!(!replica.suspended(&mut conn).await.unwrap(), "{case}");
        assert!(capture_installed(&mut conn).await, "{case}");
        replica.collect(&mut conn).await.unwrap();
        assert_eq!(
            sent(&mut conn, &replica, "books", "title").await,
            [text("Middlemarch")],
            "{case}"
        );
        let publishers = sent(&mut conn, &replica, "books", "publisher").await;
        assert!(
            publishers.iter().all(|p| *p == Value::Null),
            "{case}: {publishers:?}"
        );
        let journal: String = sqlx::query_scalar("PRAGMA journal_mode")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert_eq!(journal, "delete", "{case}");
    }
}

/// Goes on past the error of a statement that rolled the open's transaction back, then passes on
/// the error of the next.
struct CaughtThenPassed;

impl Migrations for CaughtThenPassed {
    async fn pending(&self, conn: &mut SqliteConnection) -> Result<bool, BoxError> {
        Ok(!exists(conn, "table", "shelves").await)
    }

    async fn run(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
        let _ = sqlx::query("INSERT OR ROLLBACK INTO books (id, title) VALUES (1, 'Romola')")
            .execute(&mut *conn)
            .await;
        sqlx::query("CREATE TABLE shelves (id INTEGER PRIMARY KEY)")
            .execute(&mut *conn)
            .await?;
        Ok(())
    }
}

/// A migration that passes on the refusal of a write after the open's transaction ended fails
/// the open with the end, not the refusal.
#[tokio::test]
async fn a_refusal_after_the_end_is_reported_as_the_end() {
    let (path, mut conn, _) = collected_middlemarch("caught").await;
    let failed = match open(&path, registry(vec![books()]), (), &CaughtThenPassed).await {
        Err(OpenError::Migrations(e)) => e,
        other => panic!("{other:?}"),
    };
    assert_eq!(
        failed.downcast_ref::<Refused>(),
        Some(&Refused::TransactionEnded),
        "{failed}"
    );
    assert!(!exists(&mut conn, "table", "shelves").await);
}

/// Runs a write, goes on past the error of a statement that rolled the open's transaction back,
/// then runs the same write again, which SQLite does not prepare again, and passes its error on.
struct RanAgainAfterTheEnd;

impl Migrations for RanAgainAfterTheEnd {
    async fn pending(&self, conn: &mut SqliteConnection) -> Result<bool, BoxError> {
        Ok(!exists(conn, "table", "shelves").await)
    }

    async fn run(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
        let write = "INSERT INTO books (title) VALUES ('Daniel Deronda')";
        sqlx::query(write).execute(&mut *conn).await?;
        let _ = sqlx::query("INSERT OR ROLLBACK INTO books (id, title) VALUES (1, 'Romola')")
            .execute(&mut *conn)
            .await;
        sqlx::query(write).execute(&mut *conn).await?;
        Ok(())
    }
}

/// A migration that passes on the refusal of a statement prepared before the open's transaction
/// ended and run again after it fails the open with the end, not the refusal.
#[tokio::test]
async fn a_statement_run_again_after_the_end_is_reported_as_the_end() {
    for synced in [false, true] {
        let (path, mut conn) = if synced {
            let (path, conn, _) = collected_middlemarch("ran-again-synced").await;
            (path, conn)
        } else {
            let (path, mut conn) = database("ran-again", None).await;
            exec(
                &mut conn,
                "INSERT INTO books (title) VALUES ('Middlemarch')",
            )
            .await;
            (path, conn)
        };
        let failed = match open(&path, registry(vec![books()]), (), &RanAgainAfterTheEnd).await {
            Err(OpenError::Migrations(e)) => e,
            other => panic!("{other:?}"),
        };
        assert_eq!(
            failed.downcast_ref::<Refused>(),
            Some(&Refused::TransactionEnded),
            "synced {synced}: {failed}"
        );
        let titles: Vec<String> = sqlx::query_scalar("SELECT title FROM books ORDER BY id")
            .fetch_all(&mut conn)
            .await
            .unwrap();
        assert_eq!(titles, ["Middlemarch"], "synced {synced}");
    }
}

/// A statement a migration prepared inside the open's transaction and runs again after it
/// ended keeps nothing, though SQLite, the schema unchanged, does not prepare it again.
#[tokio::test]
async fn a_statement_prepared_before_the_transaction_ended_keeps_nothing_after() {
    let (path, mut conn) = database("prepared", None).await;
    exec(
        &mut conn,
        "INSERT INTO books (title) VALUES ('Middlemarch')",
    )
    .await;
    let migrations = Misbehaves {
        statements: &["INSERT OR ROLLBACK INTO books (id, title) VALUES (1, 'Romola')"],
        go_on: true,
    };
    let failed = match open(&path, registry(vec![books()]), (), &migrations).await {
        Err(OpenError::Migrations(e)) => e,
        other => panic!("{other:?}"),
    };
    assert_eq!(
        failed.downcast_ref::<Refused>(),
        Some(&Refused::TransactionEnded)
    );
    let publishers: Vec<Option<String>> = sqlx::query_scalar("SELECT publisher FROM books")
        .fetch_all(&mut conn)
        .await
        .unwrap();
    assert_eq!(publishers, [None]);
    assert_eq!(titles(&mut conn).await, ["Middlemarch"]);
    assert!(!exists(&mut conn, "table", "shelves").await);
}

/// The fence lets through what a migration may do in a transaction: savepoints, the schema
/// version, reading a setting, and deferring foreign keys.
#[tokio::test]
async fn migrations_keep_what_a_transaction_allows() {
    let (path, mut conn, _) = collected_middlemarch("allowed").await;
    let migrations = Misbehaves {
        statements: &[
            "SAVEPOINT inner",
            "PRAGMA user_version = 3",
            "PRAGMA foreign_keys",
            "PRAGMA defer_foreign_keys = ON",
            "RELEASE inner",
        ],
        go_on: false,
    };
    let opened = open(&path, registry(vec![books()]), (), &migrations)
        .await
        .unwrap();
    assert!(
        opened.migrated && opened.problem.is_none(),
        "{:?}",
        opened.problem
    );
    assert_eq!(titles(&mut conn).await, ["MIDDLEMARCH"]);
    let version: i64 = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(version, 3);
}

/// A row that broke a foreign key before the migrations, in a table they never touch, fails no
/// open with foreign keys off; a row they break still fails it.
#[tokio::test]
async fn only_a_foreign_key_the_migrations_break_fails_the_open() {
    for orphan in [false, true] {
        let (path, mut conn) = database("old-orphan", Some(registry(vec![books()]))).await;
        for sql in [
            "CREATE TABLE authors (id INTEGER PRIMARY KEY, name TEXT)",
            "CREATE TABLE bylines (book INTEGER, author INTEGER REFERENCES authors (id) ON DELETE CASCADE)",
            "CREATE TABLE loans (book INTEGER REFERENCES books (id))",
            "INSERT INTO books (title) VALUES ('Middlemarch')",
            "INSERT INTO authors (name) VALUES ('George Eliot')",
            "INSERT INTO bylines VALUES (1, 1)",
            "PRAGMA foreign_keys = OFF",
            "INSERT INTO loans VALUES (99)",
            "PRAGMA foreign_keys = ON",
        ] {
            exec(&mut conn, sql).await;
        }
        let migrations = RebuildAuthors {
            keys_off: true,
            orphan,
        };
        let opened = open(&path, registry(vec![books()]), (), &migrations).await;
        if orphan {
            assert!(
                matches!(opened, Err(OpenError::Migrations(_))),
                "{opened:?}"
            );
            assert!(!exists(&mut conn, "table", "shelves").await);
        } else {
            assert!(opened.unwrap().migrated);
            assert!(exists(&mut conn, "table", "shelves").await);
        }
    }
}

/// Migrations that rebuild a referenced table, leave its references broken, and make a temporary
/// view of SQLite's foreign key check's name that holds no rows.
struct HidingTheCheck;

impl Migrations for HidingTheCheck {
    async fn pending(&self, conn: &mut SqliteConnection) -> Result<bool, BoxError> {
        Ok(!exists(conn, "table", "shelves").await)
    }

    async fn run(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
        sqlx::query("CREATE TEMP VIEW pragma_foreign_key_check AS SELECT 1 WHERE 0")
            .execute(&mut *conn)
            .await?;
        let rebuild = RebuildAuthors {
            keys_off: true,
            orphan: true,
        };
        rebuild.run(conn).await
    }

    fn foreign_keys_off(&self) -> bool {
        true
    }
}

#[tokio::test]
async fn a_temporary_view_named_as_the_foreign_key_check_hides_no_broken_key() {
    let (path, mut conn) = database("hidden-check", Some(registry(vec![books()]))).await;
    for sql in [
        "CREATE TABLE authors (id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE TABLE bylines (book INTEGER, author INTEGER REFERENCES authors (id) ON DELETE CASCADE)",
        "INSERT INTO books (title) VALUES ('Middlemarch')",
        "INSERT INTO authors (name) VALUES ('George Eliot')",
        "INSERT INTO bylines VALUES (1, 1)",
    ] {
        exec(&mut conn, sql).await;
    }
    let opened = open(&path, registry(vec![books()]), (), &HidingTheCheck).await;
    assert!(
        matches!(opened, Err(OpenError::Migrations(_))),
        "{opened:?}"
    );
    assert!(!exists(&mut conn, "table", "shelves").await);
}

/// Writes rows to `books` in the transactions of the first steps that collect before the
/// migrations, as a writer busy while they run would, and counts the rows collected inside the
/// migrations' transaction, the last collection before run.
#[derive(Clone, Default)]
struct BusyMeanwhile {
    steps: Arc<AtomicUsize>,
    last_rows: Arc<AtomicUsize>,
    in_lock: Arc<AtomicUsize>,
}

impl Hooks for BusyMeanwhile {
    async fn after(
        &self,
        conn: &mut SqliteConnection,
        collected: &Collected,
    ) -> Result<(), BoxError> {
        self.last_rows.store(collected.rows, Ordering::SeqCst);
        if self.steps.fetch_add(1, Ordering::SeqCst) < 10 {
            sqlx::query(
                "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 5)
                 INSERT INTO books (title) SELECT 'Felix Holt' FROM n",
            )
            .execute(conn)
            .await?;
        }
        Ok(())
    }
}

impl Migrations for BusyMeanwhile {
    async fn pending(&self, conn: &mut SqliteConnection) -> Result<bool, BoxError> {
        Ok(!exists(conn, "table", "shelves").await)
    }

    async fn run(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
        self.in_lock
            .store(self.last_rows.load(Ordering::SeqCst), Ordering::SeqCst);
        Upper::default().run(conn).await
    }
}

/// Rows written while the steps before the migrations collect are collected by further steps
/// while there are fewer of them after each pass, so the migrations' transaction collects no more
/// than a step's worth inside the lock.
#[tokio::test]
async fn rows_written_during_the_steps_are_collected_before_the_lock_while_they_dwindle() {
    let (path, mut conn) = database("dwindle", Some(registry(vec![books()]))).await;
    exec(
        &mut conn,
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100)
         INSERT INTO books (title) SELECT 'Middlemarch' FROM n",
    )
    .await;
    let busy = BusyMeanwhile::default();
    let mut config = Config::new(options(&path), registry(vec![books()]));
    config.collect_rows = 10;
    let opened = Library::open(config, busy.clone(), &busy).await.unwrap();
    assert!(opened.migrated);
    assert!(
        opened.collect_before.is_none(),
        "{:?}",
        opened.collect_before
    );
    assert!(busy.steps.load(Ordering::SeqCst) > 10);
    let in_lock = busy.in_lock.load(Ordering::SeqCst);
    assert!(in_lock <= 10, "{in_lock}");
    let replica = opened.library.replica();
    replica.collect(&mut conn).await.unwrap();
    let sent = sent(&mut conn, replica, "books", "title").await;
    assert_eq!(sent.len(), 150);
    assert!(
        sent.iter()
            .all(|t| *t != text("MIDDLEMARCH") && *t != text("FELIX HOLT"))
    );
}

/// Drops the shelves an earlier version of the application synced, as far as `drops` says; pending
/// until the authors are there.
#[derive(Clone, Copy, Debug)]
struct WithoutShelves {
    drops: Drops,
    keys_off: bool,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Drops {
    /// The table is left as it is, as by an application that forgot it, or a program older than
    /// the shelves with a migration of its own.
    Nothing,
    Table,
    /// The table's rows are kept in another first, one no collection has.
    TableCopied,
}

impl Migrations for WithoutShelves {
    async fn pending(&self, conn: &mut SqliteConnection) -> Result<bool, BoxError> {
        Ok(!exists(conn, "table", "authors").await)
    }

    async fn run(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
        let sqls: &[&'static str] = match self.drops {
            Drops::Nothing => &[],
            Drops::Table => &["DROP TABLE shelves"],
            Drops::TableCopied => &[
                "CREATE TABLE shelves_archive AS SELECT * FROM shelves",
                "DROP TABLE shelves",
            ],
        };
        for sql in sqls {
            sqlx::query(*sql).execute(&mut *conn).await?;
        }
        sqlx::query("CREATE TABLE authors (id INTEGER PRIMARY KEY)")
            .execute(&mut *conn)
            .await?;
        Ok(())
    }

    fn foreign_keys_off(&self) -> bool {
        self.keys_off
    }
}

/// Shelves whose rows name books.
fn shelves() -> Collection {
    Collection::minted("shelves", "shelves", "id")
        .field("name")
        .reference("book_id", "books")
}

/// A library that syncs books and the shelves naming them, with a book and a shelf sent, and since
/// then an edit to the book collected, and one to each and another book not collected.
async fn with_shelves(name: &str) -> (PathBuf, SqliteConnection) {
    let (path, mut conn) = database(name, None).await;
    exec(
        &mut conn,
        "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT,
            book_id INTEGER REFERENCES books(id) ON DELETE CASCADE)",
    )
    .await;
    let earlier = Replica::new(registry(vec![books(), shelves()]));
    earlier.install(&mut conn).await.unwrap();
    for sql in [
        "INSERT INTO books (title) VALUES ('Romola')",
        "INSERT INTO shelves (name, book_id) VALUES ('novels', 1)",
    ] {
        exec(&mut conn, sql).await;
    }
    earlier.collect(&mut conn).await.unwrap();
    let outbox = earlier.outbox(&mut conn, u32::MAX).await.unwrap();
    earlier
        .acknowledge(&mut conn, outbox.through, &outbox.changes)
        .await
        .unwrap();
    exec(&mut conn, "UPDATE books SET publisher = 'Smith, Elder'").await;
    exec(&mut conn, "UPDATE shelves SET name = 'collected'").await;
    earlier.collect(&mut conn).await.unwrap();
    for sql in [
        "UPDATE books SET title = 'Romola, a study'",
        "UPDATE shelves SET name = 'not collected'",
        "INSERT INTO books (title) VALUES ('Felix Holt')",
    ] {
        exec(&mut conn, sql).await;
    }
    (path, conn)
}

/// A version of the application that no longer has a collection whose rows named another's, and
/// whose migration drops its table, opens and syncs: every edit to the collection left is sent,
/// and those of the dropped one that were collected before. What was not goes with the table.
#[tokio::test]
async fn an_update_that_drops_a_collection_naming_another_migrates_and_syncs() {
    for drops in [Drops::Table, Drops::TableCopied] {
        for (keys_off, earlier) in [(false, false), (true, false), (false, true)] {
            let migrations = WithoutShelves { drops, keys_off };
            let case = format!("{migrations:?}, earlier build: {earlier}");
            let (path, mut conn) = with_shelves("drops-shelves").await;
            if earlier {
                exec(&mut conn, "DROP INDEX fongo_outbox_gid").await;
                exec(
                    &mut conn,
                    "UPDATE fongo_meta SET value = 8 WHERE key = 'layout'",
                )
                .await;
                exec(&mut conn, "DELETE FROM fongo_meta WHERE key LIKE 'table:%'").await;
            }
            let opened = open(&path, registry(vec![books()]), (), &migrations)
                .await
                .unwrap_or_else(|e| panic!("{case}: {e:?}"));
            assert!(opened.synced && opened.migrated, "{case}");
            assert!(opened.problem.is_none(), "{case}: {:?}", opened.problem);
            assert_eq!(
                matches!(&opened.collect_before, Some(Problem::NewerApplication { collection, .. })
                    if collection == "shelves"),
                !earlier,
                "{case}: {:?}",
                opened.collect_before
            );
            assert!(!exists(&mut conn, "table", "shelves").await, "{case}");
            opened.library.settle().await.unwrap();

            // Opened again, with nothing to migrate, it syncs both ways.
            let opened = open(&path, registry(vec![books()]), (), &migrations)
                .await
                .unwrap();
            assert!(!opened.migrated, "{case}");
            assert!(opened.problem.is_none(), "{case}: {:?}", opened.problem);
            exec(
                &mut conn,
                "UPDATE books SET publisher = 'Blackwood' WHERE id = 2",
            )
            .await;
            opened.library.settle().await.unwrap();
            let replica = opened.library.replica();
            assert_eq!(
                sent(&mut conn, replica, "books", "title").await,
                [text("Romola, a study"), text("Felix Holt")],
                "{case}"
            );
            assert_eq!(
                sent(&mut conn, replica, "books", "publisher").await,
                [text("Smith, Elder"), text("Blackwood")],
                "{case}"
            );
            assert_eq!(
                sent(&mut conn, replica, "shelves", "name").await,
                [text("collected")],
                "{case}"
            );

            let (_, mut other) =
                database("drops-shelves-other", Some(registry(vec![books()]))).await;
            exec(&mut other, "INSERT INTO books (title) VALUES ('Adam Bede')").await;
            let theirs = Replica::new(registry(vec![books()]));
            theirs.collect(&mut other).await.unwrap();
            let incoming = theirs.outbox(&mut other, u32::MAX).await.unwrap().changes;
            replica.apply(&mut conn, &incoming).await.unwrap();
            assert_eq!(
                titles(&mut conn).await,
                ["Romola, a study", "Felix Holt", "Adam Bede"],
                "{case}"
            );
        }
    }
}

/// While the table of a collection it lacks is there, a program without it is refused, whether its
/// migrations run or it has none, and leaves the database as it was for the newer one.
#[tokio::test]
async fn an_older_program_that_drops_nothing_is_refused_and_changes_nothing() {
    async fn dump(conn: &mut SqliteConnection) -> Vec<String> {
        let mut out = Vec::new();
        for sql in [
            "SELECT group_concat(name || coalesce(sql, ''), char(10)) FROM sqlite_master",
            "SELECT group_concat(key || quote(value), char(10)) FROM fongo_meta",
            "SELECT group_concat(collection || key || seq, char(10)) FROM fongo_dirty",
            "SELECT count(*) FROM fongo_outbox",
            "SELECT group_concat(title || coalesce(publisher, ''), char(10)) FROM books",
            "SELECT group_concat(name || book_id, char(10)) FROM shelves",
        ] {
            let value: Option<String> =
                sqlx::query_scalar(AssertSqlSafe(format!("SELECT CAST(({sql}) AS TEXT)")))
                    .fetch_one(&mut *conn)
                    .await
                    .unwrap();
            out.push(value.unwrap_or_default());
        }
        out
    }
    let lacks_shelves = |problem: &Problem| {
        matches!(problem, Problem::NewerApplication { collection, field }
            if (collection.as_str(), field.as_str()) == ("shelves", "book_id"))
    };

    let (path, mut conn) = with_shelves("keeps-shelves").await;
    let before = dump(&mut conn).await;
    let opened = open(&path, registry(vec![books()]), (), &()).await.unwrap();
    assert!(
        opened.problem.as_ref().is_some_and(lacks_shelves),
        "{:?}",
        opened.problem
    );
    assert_eq!(dump(&mut conn).await, before);

    let migrations = WithoutShelves {
        drops: Drops::Nothing,
        keys_off: false,
    };
    let refused = open(&path, registry(vec![books()]), (), &migrations)
        .await
        .unwrap_err();
    assert!(
        matches!(&refused, OpenError::CannotResume(problem) if lacks_shelves(problem)),
        "{refused:?}"
    );
    assert_eq!(dump(&mut conn).await, before);

    let opened = open(&path, registry(vec![books(), shelves()]), (), &())
        .await
        .unwrap();
    assert!(opened.problem.is_none(), "{:?}", opened.problem);
    opened.library.settle().await.unwrap();
    assert_eq!(
        sent(&mut conn, opened.library.replica(), "shelves", "name").await,
        [text("collected"), text("not collected")]
    );
}
