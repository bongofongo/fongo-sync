use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use fongo_sync_app::{
    BoxError, Config, Ended, Hooks, Library, Pacer, Problem, Rounds, SYNC_LOCK_FILE, SyncError,
    SyncFailure, SyncLock, Synced,
};
use fongo_sync_client::protocol::api::ErrorCode;
use fongo_sync_client::sqlite::{Collection, Registry, Replica};
use fongo_sync_client::{
    Credentials, Error as ClientError, Request, Response, Standing, Transport, TransportError,
};
use fongo_sync_testkit::seeded::{Replicas, Rng, Schedule, assert_settled, play};
use fongo_sync_testkit::{Device, Endpoint, TestServer, join, new_library};
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};
use sqlx::{AssertSqlSafe, ConnectOptions, Connection};
use tokio::sync::Notify;

const SCHEMA: [&str; 3] = [
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, year INTEGER)",
    "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, \
     book_id INTEGER REFERENCES books(id) ON DELETE CASCADE)",
    "CREATE TABLE settings (key TEXT NOT NULL PRIMARY KEY, value TEXT)",
];

const TITLES: [&str; 4] = ["Middlemarch", "Romola", "Silas Marner", "Adam Bede"];

fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("year"),
        Collection::minted("notes", "notes", "id")
            .owner("book_id", "books")
            .field("body"),
        Collection::natural("settings", "settings", &["key"])
            .field("key")
            .field("value"),
    ])
    .unwrap()
}

/// A directory of its own for one call's files, even where tests running at once in one process
/// give the same name.
fn scratch(name: &str) -> PathBuf {
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    let call = CALLS.fetch_add(1, Ordering::Relaxed);
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("round-{name}-{}-{call}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn options(path: &Path) -> SqliteConnectOptions {
    SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .foreign_keys(true)
}

/// One device's library: its directory, which holds the database and the sync lock, and its
/// credentials.
struct Shelf<H: Hooks = ()> {
    dir: PathBuf,
    library: Library<H>,
    credentials: Credentials,
}

impl<H: Hooks> Shelf<H> {
    fn database(&self) -> PathBuf {
        self.dir.join("library.db")
    }

    async fn conn(&self) -> SqliteConnection {
        options(&self.database()).connect().await.unwrap()
    }

    async fn exec(&self, sql: &str) {
        let mut conn = self.conn().await;
        sqlx::query(AssertSqlSafe(sql))
            .execute(&mut conn)
            .await
            .unwrap();
        conn.close().await.unwrap();
    }

    async fn sync(&self, server: &TestServer) -> Result<Synced, SyncError> {
        self.library
            .sync(server, &self.credentials, || server.time(), &mut ())
            .await
    }

    async fn device(&self) -> Device {
        Device {
            conn: self.conn().await,
            replica: self.library.replica().clone(),
            credentials: self.credentials.clone(),
        }
    }
}

fn config(dir: &Path) -> Config {
    let mut config = Config::new(options(&dir.join("library.db")), registry());
    config.state_dir = Some(dir.to_owned());
    config
}

/// A database with the application's tables and the kernel installed, in a directory of its own.
async fn synced_database(name: &str) -> PathBuf {
    let dir = scratch(name);
    let mut conn = options(&dir.join("library.db")).connect().await.unwrap();
    for sql in SCHEMA {
        sqlx::query(sql).execute(&mut conn).await.unwrap();
    }
    Replica::new(registry()).install(&mut conn).await.unwrap();
    conn.close().await.unwrap();
    dir
}

async fn open<H: Hooks>(config: Config, hooks: H) -> Library<H> {
    Library::open(config, hooks, &()).await.unwrap().library
}

async fn shelf_with<H: Hooks>(
    name: &str,
    credentials: Credentials,
    hooks: H,
    configure: impl FnOnce(&mut Config),
) -> Shelf<H> {
    let dir = synced_database(name).await;
    let mut config = config(&dir);
    configure(&mut config);
    let library = open(config, hooks).await;
    Shelf {
        dir,
        library,
        credentials,
    }
}

async fn shelf(name: &str, credentials: Credentials) -> Shelf {
    shelf_with(name, credentials, (), |_| {}).await
}

/// A library created on `server` and `n - 1` more devices joined to it.
async fn shelves(server: &TestServer, name: &str, n: usize) -> Vec<Shelf> {
    let first = new_library(server).await.unwrap();
    let mut shelves = vec![shelf(name, first.clone()).await];
    for _ in 1..n {
        let joined = join(server, &first).await.unwrap();
        shelves.push(shelf(name, joined).await);
    }
    shelves
}

async fn titles(shelf: &Shelf) -> Vec<String> {
    let mut conn = shelf.conn().await;
    let titles = sqlx::query_scalar("SELECT title FROM books ORDER BY title")
        .fetch_all(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    titles
}

#[tokio::test]
async fn rescan_recovers_a_missed_delete_offline_then_delivers_to_a_second_app() {
    use fongo_sync_app::{Due, IfDue, Scheduler};

    let server = TestServer::new();
    let devices = shelves(&server, "rescan", 2).await;
    let [a, b] = devices.as_slice() else {
        unreachable!()
    };
    let id = a.credentials.library_id();
    let scheduler = Scheduler::new(&a.dir, id, "1.0").with_clock(|| 1_700_000_000_000);
    let mut conn = a.conn().await;
    let replica = a.library.replica();
    assert!(matches!(
        a.library.rescan(id, || server.time(), None).await,
        Err(SyncError::Off)
    ));
    a.exec("CREATE UNIQUE INDEX by_year ON books(abs(year)) WHERE year IS NOT NULL")
        .await;
    a.exec("INSERT INTO books (id, title, year) VALUES (1, 'one', 1), (2, 'two', 2)")
        .await;
    scheduler
        .sync_if_due(&mut conn, replica, async |_| a.sync(&server).await)
        .await
        .unwrap();
    b.sync(&server).await.unwrap();
    assert_eq!(titles(b).await, ["one", "two"]);
    let survivor = replica
        .gid_of(&mut conn, "books", 2)
        .await
        .unwrap()
        .unwrap();
    let requests = server.requests();
    sqlx::query("PRAGMA recursive_triggers = OFF")
        .execute(&mut conn)
        .await
        .unwrap();
    let mut other_writer = a.library.connect().await.unwrap();
    sqlx::query("PRAGMA recursive_triggers = ON")
        .execute(&mut other_writer)
        .await
        .unwrap();
    let other_capture = replica.replace_capture(&mut other_writer).await.unwrap();
    assert!(other_capture.recursive_triggers);
    assert_eq!(other_capture.unsupported_indexes, ["by_year"]);
    drop(other_writer);
    let capture = replica.replace_capture(&mut conn).await.unwrap();
    assert!(!capture.recursive_triggers);
    assert_eq!(capture.unsupported_indexes, ["by_year"]);
    assert!(capture.stale_collections.is_empty());
    sqlx::query("REPLACE INTO books (id, title, year) VALUES (2, 'changed', 1)")
        .execute(&mut conn)
        .await
        .unwrap();
    let other = SyncLock::take(&a.dir).unwrap();
    assert!(matches!(
        a.library
            .rescan(id, || server.time(), Some(&scheduler))
            .await,
        Err(SyncError::Busy)
    ));
    drop(other);
    let stale = Credentials::for_new_library().unwrap().library_id();
    assert!(matches!(
        a.library
            .rescan(stale, || server.time(), Some(&scheduler))
            .await,
        Err(SyncError::Off)
    ));
    assert_eq!(
        scheduler
            .schedule(&mut conn, replica)
            .await
            .unwrap()
            .unwrap()
            .why,
        Some(Due::LocalChanges)
    );
    let report = a
        .library
        .rescan(id, || server.time(), Some(&scheduler))
        .await
        .unwrap();
    assert!(report.produced > 0);
    assert_eq!(
        replica.gid_of(&mut conn, "books", 2).await.unwrap(),
        Some(survivor)
    );
    assert_eq!(server.requests(), requests);
    assert_eq!(
        scheduler
            .schedule(&mut conn, replica)
            .await
            .unwrap()
            .unwrap()
            .why,
        Some(Due::Notified)
    );
    let delivery = scheduler
        .sync_if_due(&mut conn, replica, async |_| a.sync(&server).await)
        .await
        .unwrap();
    assert!(matches!(delivery, IfDue::Ran(_)));
    b.sync(&server).await.unwrap();
    assert_eq!(titles(b).await, ["changed"]);
    assert_eq!(
        a.library
            .rescan(id, || server.time(), Some(&scheduler))
            .await
            .unwrap()
            .produced,
        0
    );
    assert_eq!(
        scheduler
            .schedule(&mut conn, replica)
            .await
            .unwrap()
            .unwrap()
            .why,
        Some(Due::Idle)
    );
}

/// A single update can silently delete two other rows, one per unique
/// constraint. Their owned notes cascade, while the survivor keeps its note.
#[tokio::test]
async fn rescan_after_reopening_recovers_both_unique_conflicts_and_their_children() {
    let server = TestServer::new();
    let mut devices = shelves(&server, "rescan-multiple", 3).await;
    for device in &devices {
        device
            .exec("CREATE UNIQUE INDEX by_year ON books(abs(year)) WHERE year IS NOT NULL")
            .await;
        device
            .exec("CREATE UNIQUE INDEX by_title ON books(lower(title))")
            .await;
    }
    let a = &devices[0];
    a.exec("INSERT INTO books VALUES (1, 'one', 1), (2, 'two', 2), (3, 'three', 3)")
        .await;
    a.exec("INSERT INTO notes VALUES (1, 'first', 1), (2, 'second', 2), (3, 'third', 3)")
        .await;
    a.sync(&server).await.unwrap();
    devices[1].sync(&server).await.unwrap();
    assert_eq!(titles(&devices[1]).await, ["one", "three", "two"]);

    let mut conn = a.conn().await;
    let replica = a.library.replica();
    let survivor = replica
        .gid_of(&mut conn, "books", 3)
        .await
        .unwrap()
        .unwrap();
    let child = replica
        .gid_of(&mut conn, "notes", 3)
        .await
        .unwrap()
        .unwrap();
    sqlx::query("PRAGMA recursive_triggers = OFF")
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query("UPDATE OR REPLACE books SET title = 'one', year = 2 WHERE id = 3")
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    assert_eq!(titles(a).await, ["one"]);

    let id = a.credentials.library_id();
    let requests = server.requests();
    let dir = a.dir.clone();
    devices[0].library = open(config(&dir), ()).await;
    let a = &devices[0];
    let recovered = a.library.rescan(id, || server.time(), None).await.unwrap();
    assert!(recovered.produced > 0);
    assert_eq!(server.requests(), requests);

    // The server accepts the recovery but the app loses its reply. Reopen
    // with the request still pending and repeat the offline recovery.
    let before = server.log_len();
    server.reset_after(Endpoint::Append, 1);
    assert!(matches!(
        a.sync(&server).await,
        Err(SyncError::Client(fongo_sync_client::Error::Transport(_)))
    ));
    let accepted = server.log_len();
    assert!(accepted > before);
    devices[0].library = open(config(&dir), ()).await;
    let requests = server.requests();
    let repeated = devices[0]
        .library
        .rescan(id, || server.time(), None)
        .await
        .unwrap();
    assert_eq!(repeated.produced, 0);
    assert_eq!(server.requests(), requests);

    // One peer saw the old rows, the other syncs for the first time.
    for device in &devices {
        device.sync(&server).await.unwrap();
        let mut conn = device.conn().await;
        let books: Vec<(i64, String, i64)> = sqlx::query_as("SELECT id, title, year FROM books")
            .fetch_all(&mut conn)
            .await
            .unwrap();
        assert_eq!(books.len(), 1, "{books:?}");
        assert_eq!((books[0].1.as_str(), books[0].2), ("one", 2));
        let notes: Vec<(i64, String, i64)> = sqlx::query_as("SELECT id, body, book_id FROM notes")
            .fetch_all(&mut conn)
            .await
            .unwrap();
        assert_eq!(notes.len(), 1, "{notes:?}");
        assert_eq!((notes[0].1.as_str(), notes[0].2), ("third", books[0].0));
        let replica = device.library.replica();
        assert_eq!(
            replica
                .gid_of(&mut conn, "books", books[0].0)
                .await
                .unwrap(),
            Some(survivor)
        );
        assert_eq!(
            replica
                .gid_of(&mut conn, "notes", notes[0].0)
                .await
                .unwrap(),
            Some(child)
        );
        assert!(replica.inspect(&mut conn).await.unwrap().held.is_empty());
    }
    assert_eq!(server.log_len(), accepted);
}

#[tokio::test]
async fn bulk_edit_and_rescan_commit_together_or_leave_no_changes() {
    use fongo_sync_app::{Due, Scheduler};
    use fongo_sync_client::sqlite::Collected;

    struct Reject(AtomicBool);
    impl Hooks for Reject {
        async fn after(&self, _: &mut SqliteConnection, _: &Collected) -> Result<(), BoxError> {
            if self.0.load(Ordering::SeqCst) {
                return Err("reject scan".into());
            }
            Ok(())
        }
    }
    async fn replace(conn: &mut SqliteConnection) -> Result<(), sqlx::Error> {
        sqlx::query("PRAGMA recursive_triggers = OFF")
            .execute(&mut *conn)
            .await?;
        sqlx::query("UPDATE OR REPLACE books SET title = 'winner', year = 1 WHERE id = 2")
            .execute(conn)
            .await?;
        Ok(())
    }
    let server = TestServer::new();
    let first = new_library(&server).await.unwrap();
    let peer = shelf("bulk-peer", join(&server, &first).await.unwrap()).await;
    let a = shelf_with("bulk", first, Reject(AtomicBool::new(false)), |_| {}).await;
    let id = a.credentials.library_id();
    let mut db = a.conn().await;
    let replica = a.library.replica();
    let scheduler = Scheduler::new(&a.dir, id, "1").with_clock(|| 1_700_000_000_000);
    let now = || server.time();
    assert!(matches!(
        a.library
            .edit_and_rescan(id, now, None, async |_| panic!("sync is off"))
            .await,
        Err(SyncError::Off)
    ));
    a.exec("CREATE UNIQUE INDEX by_year ON books(year)").await;
    a.exec("INSERT INTO books VALUES (1, 'one', 1), (2, 'two', 2)")
        .await;
    scheduler
        .sync_if_due(&mut db, replica, async |_| a.sync(&server).await)
        .await
        .unwrap();
    peer.sync(&server).await.unwrap();
    let requests = server.requests();
    a.library.hooks().0.store(true, Ordering::SeqCst);
    let result = a
        .library
        .edit_and_rescan(id, now, Some(&scheduler), replace)
        .await;
    assert!(matches!(result, Err(SyncError::Prepare(Problem::Hook(_)))));
    let result = a
        .library
        .edit_with_replacements(id, now, Some(&scheduler), replace)
        .await;
    assert!(matches!(result, Err(SyncError::Prepare(Problem::Hook(_)))));
    a.library.hooks().0.store(false, Ordering::SeqCst);
    assert_eq!(titles(&peer).await, ["one", "two"]);
    assert_eq!(
        scheduler
            .schedule(&mut db, replica)
            .await
            .unwrap()
            .unwrap()
            .why,
        Some(Due::Idle)
    );
    assert!(
        replica
            .outbox(&mut db, u32::MAX)
            .await
            .unwrap()
            .changes
            .is_empty()
    );

    let result = a
        .library
        .edit_and_rescan(id, now, None, async |conn| {
            replace(conn).await?;
            sqlx::query("INSERT OR ROLLBACK INTO books (year) VALUES (1)")
                .execute(conn)
                .await?;
            Ok(())
        })
        .await;
    assert!(
        matches!(&result, Err(SyncError::Prepare(Problem::Database(sqlx::Error::Database(e))))
        if e.is_unique_violation()),
        "{result:?}"
    );

    let result = a
        .library
        .edit_and_rescan(id, now, None, async |conn| {
            replace(conn).await?;
            let _ = sqlx::query("COMMIT").execute(conn).await;
            Ok(())
        })
        .await;
    assert!(matches!(result, Err(SyncError::Prepare(Problem::Hook(_)))));
    let reached = Notify::new();
    let mut editing = Box::pin(a.library.edit_and_rescan(id, now, None, async |conn| {
        replace(conn).await?;
        reached.notify_one();
        std::future::pending().await
    }));
    tokio::select! {
        result = &mut editing => panic!("expected a paused edit: {result:?}"),
        () = reached.notified() => {}
    }
    drop(editing);
    let local: Vec<String> = sqlx::query_scalar("SELECT title FROM books ORDER BY id")
        .fetch_all(&mut db)
        .await
        .unwrap();
    assert_eq!(local, ["one", "two"]);
    let report = a
        .library
        .edit_and_rescan(id, now, Some(&scheduler), replace)
        .await
        .unwrap();
    assert!(report.produced > 0);
    assert_eq!(
        scheduler
            .schedule(&mut db, replica)
            .await
            .unwrap()
            .unwrap()
            .why,
        Some(Due::Notified)
    );
    assert_eq!(server.requests(), requests);
    scheduler
        .sync_if_due(&mut db, replica, async |_| a.sync(&server).await)
        .await
        .unwrap();
    peer.sync(&server).await.unwrap();
    assert_eq!(titles(&peer).await, ["winner"]);
}

#[tokio::test]
async fn rescan_checks_capture_and_client_layout_before_hooks() {
    let server = TestServer::new();
    let a = shelf_with(
        "rescan-guards",
        new_library(&server).await.unwrap(),
        Stamps::default(),
        |_| {},
    )
    .await;
    a.sync(&server).await.unwrap();
    a.library.hooks().0.lock().unwrap().clear();
    let id = a.credentials.library_id();
    let layout: i64 = sqlx::query_scalar("SELECT layout FROM fongo_client_meta")
        .fetch_one(&mut a.conn().await)
        .await
        .unwrap();
    a.exec("UPDATE fongo_client_meta SET layout = 9999").await;
    let result = a.library.rescan(id, || server.time(), None).await;
    assert!(
        matches!(
            result,
            Err(SyncError::Client(
                fongo_sync_client::Error::NewerClientTables { .. }
            ))
        ),
        "{result:?}"
    );
    a.library
        .replica()
        .suspend(&mut a.conn().await)
        .await
        .unwrap();
    let result = a.library.rescan(id, || server.time(), None).await;
    assert!(
        matches!(
            result,
            Err(SyncError::Kernel(
                fongo_sync_client::sqlite::Error::Suspended
            ))
        ),
        "{result:?}"
    );
    a.exec(&format!("UPDATE fongo_client_meta SET layout = {layout}"))
        .await;
    let other = Credentials::for_new_library().unwrap().library_id();
    assert!(matches!(
        a.library.rescan(other, || server.time(), None).await,
        Err(SyncError::Off)
    ));
    assert!(a.library.hooks().0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn offline_collection_can_request_delivery_before_the_idle_interval() {
    use fongo_sync_app::{Due, IfDue, Scheduler};

    let server = TestServer::new();
    let devices = shelves(&server, "offline-delivery", 2).await;
    let [a, b] = devices.as_slice() else {
        unreachable!()
    };
    let scheduler =
        Scheduler::new(&a.dir, a.credentials.library_id(), "1.0").with_clock(|| 1_700_000_000_000);
    let mut conn = a.conn().await;
    let replica = a.library.replica();
    let first = scheduler
        .sync_if_due(&mut conn, replica, async |_| a.sync(&server).await)
        .await
        .unwrap();
    assert!(matches!(first, IfDue::Ran(_)));

    let requests = server.requests();
    a.exec("INSERT INTO books (title) VALUES ('Romola')").await;
    let settled = a.library.settle_and_notify(&scheduler).await.unwrap();
    assert_eq!(settled.rows, 1);
    assert_eq!(server.requests(), requests);
    let due = scheduler
        .schedule(&mut conn, replica)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(due.why, Some(Due::Notified));
    let delivery = scheduler
        .sync_if_due(&mut conn, replica, async |_| a.sync(&server).await)
        .await
        .unwrap();
    assert!(matches!(delivery, IfDue::Ran(_)));
    b.sync(&server).await.unwrap();
    assert_eq!(titles(b).await, ["Romola"]);

    a.exec("UPDATE books SET title = 'Romola'").await;
    a.library.settle_and_notify(&scheduler).await.unwrap();
    let after = scheduler
        .schedule(&mut conn, replica)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after.why, Some(Due::Idle));
}

#[tokio::test]
async fn offline_collection_only_notifies_for_committed_steps() {
    use fongo_sync_app::{Due, Scheduler};
    use fongo_sync_client::sqlite::Collected;

    struct FailAt(AtomicUsize);
    impl Hooks for FailAt {
        async fn after(
            &self,
            _: &mut SqliteConnection,
            collected: &Collected,
        ) -> Result<(), BoxError> {
            if collected.produced > 0 && self.0.fetch_sub(1, Ordering::Relaxed) == 1 {
                return Err("reject this step".into());
            }
            Ok(())
        }
    }

    let server = TestServer::new();
    let first = new_library(&server).await.unwrap();
    let a = shelf_with(
        "partial-delivery",
        first,
        FailAt(AtomicUsize::new(1)),
        |config| config.collect_rows = 1,
    )
    .await;
    let scheduler =
        Scheduler::new(&a.dir, a.credentials.library_id(), "1.0").with_clock(|| 1_700_000_000_000);
    let mut conn = a.conn().await;
    let replica = a.library.replica();
    scheduler
        .sync_if_due(&mut conn, replica, async |_| a.sync(&server).await)
        .await
        .unwrap();
    a.exec("INSERT INTO books (title) VALUES ('Romola'), ('Middlemarch')")
        .await;
    let failed = a
        .library
        .rescan(
            a.credentials.library_id(),
            || server.time(),
            Some(&scheduler),
        )
        .await;
    assert!(
        matches!(failed, Err(SyncError::Prepare(Problem::Hook(_)))),
        "{failed:?}"
    );
    assert_eq!(replica.uncollected_rows(&mut conn, 10).await.unwrap(), 2);
    assert!(
        replica
            .outbox(&mut conn, 100)
            .await
            .unwrap()
            .changes
            .is_empty()
    );
    assert_eq!(
        scheduler
            .schedule(&mut conn, replica)
            .await
            .unwrap()
            .unwrap()
            .why,
        Some(Due::LocalChanges)
    );
    for (fail_at, expected) in [(1, Due::LocalChanges), (2, Due::Notified)] {
        a.library.hooks().0.store(fail_at, Ordering::Relaxed);
        let result = a.library.settle_and_notify(&scheduler).await;
        assert!(matches!(result, Err(Problem::Hook(_))), "{result:?}");
        let due = scheduler
            .schedule(&mut conn, replica)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(due.why, Some(expected));
    }
}

/// One device upgrades while the other still runs the previous schema. A
/// migration's local title stays local across a restart and the release of a
/// review too large to send. The older device learns the review on upgrade.
#[tokio::test]
async fn a_held_upgrade_across_two_app_versions_and_a_restart() {
    use fongo_sync_app::{Migrations, Told};

    struct Reviews {
        import: bool,
    }

    impl Migrations for Reviews {
        async fn pending(&self, conn: &mut SqliteConnection) -> Result<bool, BoxError> {
            Ok(sqlx::query_scalar(
                "SELECT NOT EXISTS(SELECT 1 FROM pragma_table_info('books') WHERE name = 'review')",
            )
            .fetch_one(conn)
            .await?)
        }

        async fn run(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
            sqlx::query("ALTER TABLE books ADD COLUMN review TEXT")
                .execute(&mut *conn)
                .await?;
            if self.import {
                sqlx::query("UPDATE books SET title = 'local', review = ?")
                    .bind("x".repeat(500))
                    .execute(conn)
                    .await?;
            }
            Ok(())
        }
    }

    async fn reopen(shelf: &mut Shelf, import: bool) {
        let mut config = config(&shelf.dir);
        let mut collections = config.registry.collections().to_vec();
        let books = collections.iter_mut().find(|c| c.name == "books").unwrap();
        *books = books.clone().field("review");
        config.registry = Registry::new(collections).unwrap();
        let opened = Library::open(config, (), &Reviews { import })
            .await
            .unwrap();
        assert!(opened.problem.is_none());
        shelf.library = opened.library;
    }

    let server = TestServer::new();
    server.max_batch_bytes(400);
    let mut pair = shelves(&server, "reviews", 2).await;
    let [a, b] = pair.as_mut_slice() else {
        unreachable!()
    };
    a.exec("INSERT INTO books (title) VALUES ('Emma')").await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();

    reopen(a, true).await;
    let held = a.sync(&server).await.unwrap();
    assert_eq!(held.sent(), 0);
    assert_eq!(held.last().unwrap().applied.too_large[0].field, "review");
    b.exec("UPDATE books SET year = 1815").await;
    b.sync(&server).await.unwrap();
    reopen(a, true).await;
    assert!(a.library.notices().await.unwrap().iter().any(|notice| {
        matches!(&notice.told, Told::TooLarge { field, .. } if field == "review")
    }));
    a.sync(&server).await.unwrap();
    a.exec("UPDATE books SET review = 'short'").await;
    assert_eq!(a.sync(&server).await.unwrap().sent(), 1);
    b.sync(&server).await.unwrap();
    assert_eq!(titles(a).await, ["local"]);
    assert_eq!(titles(b).await, ["Emma"]);

    reopen(b, false).await;
    for device in [&*a, &*b] {
        let rows: Vec<(i64, String)> = sqlx::query_as("SELECT year, review FROM books")
            .fetch_all(&mut device.conn().await)
            .await
            .unwrap();
        assert_eq!(rows, [(1815, "short".into())]);
    }
    b.exec("UPDATE books SET title = 'Emma Woodhouse'").await;
    b.sync(&server).await.unwrap();
    a.sync(&server).await.unwrap();
    assert_eq!(titles(a).await, ["Emma Woodhouse"]);
    fongo_sync_testkit::assert_converged(&mut [a.device().await, b.device().await]).await;
}

/// A book, or a field of one, or a note on one, or a setting; rows named by their place among
/// the rows, so that writes on different devices reach the same entities once synced.
fn statement(rng: &mut Rng) -> String {
    let nth = rng.below(4);
    let book = format!("(SELECT id FROM books ORDER BY title, id LIMIT 1 OFFSET {nth})");
    match rng.below(7) {
        0 | 1 => format!(
            "INSERT INTO books (title, year) VALUES ('{}', {})",
            TITLES[rng.below(TITLES.len())],
            1859 + rng.below(20)
        ),
        2 => format!(
            "UPDATE books SET year = {} WHERE id = {book}",
            1859 + rng.below(20)
        ),
        3 => format!(
            "UPDATE books SET title = '{}' WHERE id = {book}",
            TITLES[rng.below(TITLES.len())]
        ),
        4 => format!("DELETE FROM books WHERE id = {book}"),
        5 => format!(
            "INSERT INTO notes (body, book_id) SELECT 'note {}', id FROM books WHERE id = {book}",
            rng.below(100)
        ),
        _ => format!(
            "INSERT INTO settings (key, value) VALUES ('theme', '{}') \
             ON CONFLICT (key) DO UPDATE SET value = excluded.value",
            ["light", "dark", "sepia"][rng.below(3)]
        ),
    }
}

/// Libraries written by the application's own connections and synced by [`Library::sync`].
struct Libraries<'a>(&'a [Shelf]);

impl Replicas for Libraries<'_> {
    type Error = SyncError;

    fn count(&self) -> usize {
        self.0.len()
    }

    async fn write(&mut self, replica: usize, rng: &mut Rng) -> Result<(), SyncError> {
        self.0[replica].exec(&statement(rng)).await;
        Ok(())
    }

    async fn sync(&mut self, replica: usize, server: &TestServer) -> Result<bool, SyncError> {
        let synced = self.0[replica].sync(server).await?;
        Ok(synced.sent() + synced.received() > 0
            || synced.last().is_some_and(|report| report.sending_elsewhere))
    }
}

/// Libraries synced round by round converge, with nothing left over, on every seed's writes,
/// syncs and faults, and with a library whose sync is dropped part way, as when its program is
/// ended, syncing again once the others have settled.
#[tokio::test]
async fn libraries_settle_and_converge_on_every_seed() {
    let (mut failed, mut away) = (0, 0);
    for seed in 0..12 {
        let server = TestServer::new();
        let shelves = shelves(&server, "seeded", 3).await;
        let keys = shelves[0].credentials.library().clone();
        let schedule = Schedule::draw(seed, shelves.len(), 32);
        let played = play(&schedule, &server, &mut Libraries(&shelves))
            .await
            .unwrap_or_else(|failed| panic!("{failed}\n{schedule}"));
        failed += played.failed.len();
        away += played.away;
        let mut devices = Vec::new();
        for shelf in &shelves {
            devices.push(shelf.device().await);
        }
        assert_settled(&mut devices, &server, &keys).await;
    }
    assert!(failed > 0, "no fault ever failed a sync");
    assert!(
        away > 0,
        "no library ever went away in the middle of a sync"
    );
}

/// Two syncs of one library at once take turns: the second waits for the first, reaching the
/// server only once it is done, and both succeed, the changes sent once.
#[tokio::test]
async fn two_syncs_at_once_take_turns_and_both_succeed() {
    let server = TestServer::new();
    let a = &shelves(&server, "turns", 1).await[0];
    a.sync(&server).await.unwrap();
    a.exec("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    let before = server.count(Endpoint::Append);
    server.hold_on(Endpoint::Append);
    let second = async {
        server.held().await;
        let arrived = server.arrived();
        let second = a.sync(&server);
        tokio::pin!(second);
        let raced = tokio::time::timeout(Duration::from_millis(300), &mut second).await;
        assert!(raced.is_err(), "the second sync ran beside the first");
        assert_eq!(
            server.arrived(),
            arrived,
            "the second sync reached the server"
        );
        server.release();
        second.await
    };
    let (first, second) = tokio::join!(a.sync(&server), second);
    let (first, second) = (first.unwrap(), second.unwrap());
    assert!(
        first.sent() > 0 && second.sent() == 0,
        "{first:?} {second:?}"
    );
    assert_eq!(server.count(Endpoint::Append) - before, 1);
}

/// A library's subscription lapsed: what waits to be sent went up once and was refused. Until the
/// server says that the library is entitled again, a sync receives what others sent and asks for
/// the library's status in place of sending the envelope again, and the first after it sends it.
#[tokio::test]
async fn an_envelope_refused_for_want_of_a_subscription_is_not_sent_again_until_it_is_renewed() {
    fn unentitled(synced: Result<Synced, SyncError>) -> bool {
        matches!(synced, Err(SyncError::Client(e)) if e.standing() == Some(Standing::NotEntitled))
    }
    let server = TestServer::new();
    let pair = shelves(&server, "lapsed", 2).await;
    let (a, b) = (&pair[0], &pair[1]);
    server.offer_files(true);
    server.require_entitlement("renewal");
    let renew = async || {
        fongo_sync_client::present_entitlement(&server, &b.credentials, "renewal", || server.time())
            .await
            .unwrap()
    };
    a.exec("INSERT INTO books (title) VALUES ('Romola')").await;
    server.lapse();
    let sent = server.count(Endpoint::Append);
    assert!(unentitled(a.sync(&server).await));
    assert_eq!(server.count(Endpoint::Append), sent + 1);

    b.exec("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    renew().await;
    b.sync(&server).await.unwrap();
    server.lapse();
    let sent = server.count(Endpoint::Append);
    for _ in 0..3 {
        assert!(unentitled(a.sync(&server).await));
    }
    assert_eq!(server.count(Endpoint::Append), sent);
    assert_eq!(titles(a).await, ["Middlemarch", "Romola"]);

    renew().await;
    let asked = server.count(Endpoint::Status);
    assert!(a.sync(&server).await.unwrap().sent() > 0);
    a.exec("INSERT INTO books (title) VALUES ('Adam Bede')")
        .await;
    assert!(a.sync(&server).await.unwrap().sent() > 0);
    assert_eq!(server.count(Endpoint::Append), sent + 2);
    assert_eq!(server.count(Endpoint::Status), asked + 1);
}

/// While the server refuses to say for now, or no answer comes, the envelope refused before stays
/// here and the sync fails as the question did. The first sync whose question is answered goes by
/// the answer. A refusal that may be for good leaves only the append to ask by.
#[tokio::test]
async fn an_envelope_refused_for_want_of_a_subscription_waits_while_the_status_cannot_be_read() {
    let server = TestServer::new();
    let pair = shelves(&server, "lapsed-unread", 1).await;
    let a = &pair[0];
    server.offer_files(true);
    server.require_entitlement("renewal");
    a.exec("INSERT INTO books (title) VALUES ('Romola')").await;
    server.lapse();
    let sent = server.count(Endpoint::Append);
    assert!(a.sync(&server).await.is_err());
    assert_eq!(server.count(Endpoint::Append), sent + 1);

    for renewed in [false, true] {
        if renewed {
            fongo_sync_client::present_entitlement(&server, &a.credentials, "renewal", || {
                server.time()
            })
            .await
            .unwrap();
        }
        for (status, code) in [
            (429, "rate_limited"),
            (429, "of a gateway"),
            (500, "internal"),
            (503, "of a gateway"),
        ] {
            server.refuse_files(Some((status, code)));
            let refused = a.sync(&server).await;
            assert!(
                matches!(
                    &refused,
                    Err(SyncError::Client(ClientError::Server { status: s, .. })) if *s == status
                ),
                "{status} {code}: {refused:?}"
            );
            server.refuse_files(None);
        }
        server.unreachable_at(Endpoint::Status, 1);
        let unanswered = a.sync(&server).await;
        assert!(
            matches!(
                &unanswered,
                Err(SyncError::Client(ClientError::Transport(_)))
            ),
            "{unanswered:?}"
        );
        assert_eq!(server.count(Endpoint::Append), sent + 1, "{renewed}");
        if !renewed {
            // The server answers again, and says that the library still is not entitled.
            let refused = a.sync(&server).await;
            assert!(
                matches!(
                    &refused,
                    Err(SyncError::Client(e)) if e.standing() == Some(Standing::NotEntitled)
                ),
                "{refused:?}"
            );
            assert_eq!(server.count(Endpoint::Append), sent + 1);
        }
    }
    assert!(a.sync(&server).await.unwrap().sent() > 0);
    assert_eq!(server.count(Endpoint::Append), sent + 2);
}

/// A server that will not say for a reason that may stand is asked by the append, as one that
/// offers no status is: the envelope must not wait for an answer that never comes.
#[tokio::test]
async fn an_envelope_is_sent_again_to_a_server_that_refuses_its_status_for_good() {
    let server = TestServer::new();
    let pair = shelves(&server, "lapsed-refused", 1).await;
    let a = &pair[0];
    server.offer_files(true);
    a.exec("INSERT INTO books (title) VALUES ('Romola')").await;
    server.refuse_appends(Some(ErrorCode::NotEntitled));
    assert!(a.sync(&server).await.is_err());
    server.refuse_appends(None);
    server.refuse_files(Some((404, "of a later version")));
    let sent = server.count(Endpoint::Append);
    let _ = a.sync(&server).await;
    assert_eq!(server.count(Endpoint::Append), sent + 1);
}

/// A server that offers no status can only be asked by sending the envelope again.
#[tokio::test]
async fn an_envelope_is_sent_again_to_a_server_with_no_status_to_ask_for() {
    let server = TestServer::new();
    let shelf = shelf("lapsed-no-status", new_library(&server).await.unwrap()).await;
    shelf
        .exec("INSERT INTO books (title) VALUES ('Romola')")
        .await;
    server.refuse_appends(Some(ErrorCode::NotEntitled));
    for _ in 0..2 {
        assert!(shelf.sync(&server).await.is_err());
    }
    assert_eq!(server.count(Endpoint::Append), 2);
    server.refuse_appends(None);
    assert!(shelf.sync(&server).await.unwrap().sent() > 0);
}

/// An append that such a server takes is what says that the library is entitled again: nothing after
/// it asks.
#[tokio::test]
async fn a_server_with_no_status_is_not_asked_for_it_once_it_takes_an_envelope_again() {
    let server = TestServer::new();
    let shelf = shelf("renewed-no-status", new_library(&server).await.unwrap()).await;
    shelf
        .exec("INSERT INTO books (title) VALUES ('Romola')")
        .await;
    server.refuse_appends(Some(ErrorCode::NotEntitled));
    assert!(shelf.sync(&server).await.is_err());
    server.refuse_appends(None);
    server.max_batch_bytes(1_000);
    let title = "Middlemarch ".repeat(5);
    for asked in [1, 0] {
        for n in 0..60 {
            shelf
                .exec(&format!("INSERT INTO books (title) VALUES ('{title}{n}')"))
                .await;
        }
        let capabilities = server.count(Endpoint::Capabilities);
        let appends = server.count(Endpoint::Append);
        let synced = shelf.sync(&server).await.unwrap();
        assert!(server.count(Endpoint::Append) - appends > 3);
        // Each round asks for the capabilities once itself.
        assert_eq!(
            server.count(Endpoint::Capabilities) - capabilities - synced.rounds.len(),
            asked
        );
    }
}

/// Another program's sync of the library, holding its sync lock, makes a sync fail at once, as no
/// attempt, without reaching the server; once it lets go, the sync runs.
#[tokio::test]
async fn a_sync_while_another_program_holds_the_sync_lock_is_no_attempt() {
    let server = TestServer::new();
    let a = &shelves(&server, "lock", 1).await[0];
    a.exec("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    let requests = server.requests();
    let other = SyncLock::take(&a.dir).unwrap();
    assert!(a.dir.join(SYNC_LOCK_FILE).exists());
    let busy = a.sync(&server).await.unwrap_err();
    assert!(matches!(busy, SyncError::Busy), "{busy:?}");
    assert_eq!(busy.ended(), Ended::NoAttempt);
    assert_eq!(server.requests(), requests);
    drop(other);
    assert!(a.sync(&server).await.unwrap().sent() > 0);
}

/// The same library opened a second time, as by another program, cannot sync while the first
/// syncs: the sync lock keeps them apart.
#[tokio::test]
async fn a_library_opened_twice_syncs_once_at_a_time() {
    let server = TestServer::new();
    let a = &shelves(&server, "twice", 1).await[0];
    a.exec("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    let again = open(config(&a.dir), ()).await;
    server.hold_on(Endpoint::Append);
    let second = async {
        server.held().await;
        let busy = again
            .sync(&server, &a.credentials, || server.time(), &mut ())
            .await;
        server.release();
        busy
    };
    let (first, second) = tokio::join!(a.sync(&server), second);
    assert!(first.unwrap().sent() > 0);
    assert!(matches!(second, Err(SyncError::Busy)), "{second:?}");
}

/// Holds the write lock of a database for a while, as another connection of the application's
/// writing would.
async fn hold_write_lock(path: &Path, for_: Duration) -> tokio::task::JoinHandle<()> {
    let mut writer = options(path).connect().await.unwrap();
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut writer)
        .await
        .unwrap();
    sqlx::query("INSERT INTO books (title) VALUES ('Romola')")
        .execute(&mut writer)
        .await
        .unwrap();
    tokio::spawn(async move {
        tokio::time::sleep(for_).await;
        sqlx::query("COMMIT").execute(&mut writer).await.unwrap();
        writer.close().await.unwrap();
    })
}

fn quick(config: &mut Config) {
    config.rounds = Rounds {
        busy_retries: 4,
        busy_backoff: Duration::from_millis(50),
        busy_timeout: Duration::from_millis(50),
        elsewhere_rounds: 2,
    };
}

/// A sync that finds the database locked by another connection tries again until it is free,
/// and loses nothing of what either wrote.
#[tokio::test]
async fn a_sync_while_another_connection_writes_tries_again_and_loses_nothing() {
    let server = TestServer::new();
    let first = new_library(&server).await.unwrap();
    let a = shelf_with("busy-a", first.clone(), (), quick).await;
    let b = shelf("busy-b", join(&server, &first).await.unwrap()).await;
    a.exec("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    let release = hold_write_lock(&a.database(), Duration::from_millis(300)).await;
    let synced = a.sync(&server).await.unwrap();
    release.await.unwrap();
    assert!(synced.busy_retries > 0, "{synced:?}");
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    assert_eq!(titles(&b).await, ["Middlemarch", "Romola"]);
}

/// A newer client must be detected before old hooks run or a local edit
/// is collected, even if the kernel itself is still compatible.
#[tokio::test]
async fn a_newer_client_layout_stops_sync_before_preparation() {
    use fongo_sync_app::{Due, Scheduler, Status, Stop};

    #[derive(Default)]
    struct Obsolete(AtomicBool);
    impl Hooks for Obsolete {
        async fn before(&self, _: &mut SqliteConnection) -> Result<(), BoxError> {
            if self.0.load(Ordering::SeqCst) {
                return Err("obsolete app hook".into());
            }
            Ok(())
        }
    }

    let server = TestServer::new();
    let a = shelf_with(
        "client-upgrade",
        new_library(&server).await.unwrap(),
        Obsolete::default(),
        |_| {},
    )
    .await;
    a.sync(&server).await.unwrap();
    let mut conn = a.conn().await;
    let replica = a.library.replica();
    let mark = replica.mark(&mut conn).await.unwrap();
    a.exec("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    let waiting = replica.unsent_since(&mut conn, &mark).await.unwrap();
    assert!(waiting.is_some());
    let layout: i64 = sqlx::query_scalar("SELECT layout FROM fongo_client_meta")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    a.exec("UPDATE fongo_client_meta SET layout = 9999").await;
    let requests = server.requests();
    let scheduler = Scheduler::new(&a.dir, a.credentials.library_id(), "1.0");
    a.library.hooks().0.store(true, Ordering::SeqCst);
    let result = scheduler
        .sync_if_due(&mut conn, replica, async |_| a.sync(&server).await)
        .await;
    assert!(
        matches!(
            result,
            Err(SyncError::Client(
                fongo_sync_client::Error::NewerClientTables { found: 9999, .. }
            ))
        ),
        "{result:?}"
    );
    assert_eq!(
        scheduler.health().borrow().status,
        Status::Stopped(Stop::NeedsUpdate)
    );
    assert_eq!(
        scheduler
            .schedule(&mut conn, replica)
            .await
            .unwrap()
            .unwrap()
            .why,
        Some(Due::Stopped)
    );
    a.library.hooks().0.store(false, Ordering::SeqCst);
    assert!(matches!(
        a.sync(&server).await,
        Err(SyncError::Client(
            fongo_sync_client::Error::NewerClientTables { .. }
        ))
    ));
    assert_eq!(server.requests(), requests);
    assert_eq!(
        replica.unsent_since(&mut conn, &mark).await.unwrap(),
        waiting
    );
    a.exec(&format!("UPDATE fongo_client_meta SET layout = {layout}"))
        .await;
    a.sync(&server).await.unwrap();
    assert_eq!(replica.unsent_since(&mut conn, &mark).await.unwrap(), None);
}

/// The old hook needs a column removed by the new app. Checking the registry
/// must precede running that hook, even when capture needs to resume.
#[tokio::test]
async fn a_newer_registry_stops_sync_before_an_obsolete_hook_runs() {
    use fongo_sync_app::{Scheduler, Status, Stop};

    #[derive(Default)]
    struct OldHook(AtomicUsize);
    impl Hooks for OldHook {
        async fn before(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            sqlx::query("SELECT * FROM local_cache LIMIT 1")
                .execute(conn)
                .await?;
            Ok(())
        }
    }

    let server = TestServer::new();
    for suspended in [false, true] {
        let dir = synced_database("obsolete-hook").await;
        let mut conn = options(&dir.join("library.db")).connect().await.unwrap();
        sqlx::query("CREATE TABLE local_cache (id INTEGER)")
            .execute(&mut conn)
            .await
            .unwrap();
        let a = Shelf {
            library: open(config(&dir), OldHook::default()).await,
            credentials: new_library(&server).await.unwrap(),
            dir,
        };
        let calls = || a.library.hooks().0.load(Ordering::Relaxed);
        assert_eq!(calls(), 1);
        a.exec("DROP TABLE local_cache").await;
        a.exec("ALTER TABLE books ADD COLUMN review TEXT").await;
        let mut collections = registry().collections().to_vec();
        let books = collections.iter_mut().find(|c| c.name == "books").unwrap();
        *books = books.clone().field("review");
        let newer = Replica::new(Registry::new(collections).unwrap());
        newer.install(&mut conn).await.unwrap();
        if suspended {
            newer.suspend(&mut conn).await.unwrap();
        }
        let requests = server.requests();
        let scheduler = Scheduler::new(&a.dir, a.credentials.library_id(), "1.0");
        let result = scheduler
            .sync_if_due(&mut conn, a.library.replica(), async |_| {
                a.sync(&server).await
            })
            .await;
        assert!(
            matches!(&result, Err(SyncError::Prepare(Problem::NewerApplication { field, .. })) if field == "review"),
            "{result:?}"
        );
        assert_eq!(calls(), 1);
        assert_eq!(
            scheduler.health().borrow().status,
            Status::Stopped(Stop::NeedsUpdate)
        );
        assert_eq!(server.requests(), requests);
        assert_eq!(newer.suspended(&mut conn).await.unwrap(), suspended);
        let reopened = Library::open(config(&a.dir), OldHook::default(), &())
            .await
            .unwrap();
        assert!(matches!(
            reopened.problem,
            Some(Problem::NewerApplication { .. })
        ));
        assert_eq!(reopened.library.hooks().0.load(Ordering::Relaxed), 0);
    }
}

/// An older app discovers an incompatible database during preparation, before
/// the client makes a request. Retrying on a timer cannot change that result.
#[tokio::test]
async fn a_newer_database_stops_scheduled_app_sync_until_an_update() {
    use fongo_sync_app::{Due, Scheduler, Status, Stop};

    let server = TestServer::new();
    for layout in [true, false] {
        let a = shelf("update-required", new_library(&server).await.unwrap()).await;
        let mut conn = a.conn().await;
        if layout {
            a.exec("UPDATE fongo_meta SET value = 1000 WHERE key = 'layout'")
                .await;
        } else {
            a.exec("ALTER TABLE books ADD COLUMN review TEXT").await;
            let mut collections = registry().collections().to_vec();
            let books = collections.iter_mut().find(|c| c.name == "books").unwrap();
            *books = books.clone().field("review");
            Replica::new(Registry::new(collections).unwrap())
                .install(&mut conn)
                .await
                .unwrap();
        }
        let requests = server.requests();
        let scheduler = |version| Scheduler::new(&a.dir, a.credentials.library_id(), version);
        let old = scheduler("1.0");
        let replica = a.library.replica();
        let refused = old
            .sync_if_due(&mut conn, replica, async |_| a.sync(&server).await)
            .await;
        match (&refused, layout) {
            (Err(SyncError::Prepare(Problem::NewerKernel { found: 1000, .. })), true) => {}
            (Err(SyncError::Prepare(Problem::NewerApplication { field, .. })), false)
                if field == "review" => {}
            _ => panic!("{refused:?}"),
        }
        assert_eq!(server.requests(), requests);
        assert_eq!(
            old.health().borrow().status,
            Status::Stopped(Stop::NeedsUpdate)
        );
        drop(old);
        let same = scheduler("1.0");
        let stopped = same.schedule(&mut conn, replica).await.unwrap().unwrap();
        assert_eq!(
            (stopped.why, stopped.next_at, stopped.backoff),
            (Some(Due::Stopped), None, None)
        );
        drop(same);
        let updated = scheduler("1.1")
            .schedule(&mut conn, replica)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(updated.why, Some(Due::Open));
    }
}

#[test]
fn a_newer_database_also_stops_a_sync_finishing_a_move() {
    use fongo_sync_app::{MembershipError, Stop};
    use fongo_sync_client::sqlite::Error as Kernel;

    let newer = || Kernel::NewerRegistry {
        collection: "books".into(),
        field: "review".into(),
    };
    let identity = |error| SyncError::Identity(Box::new(error));
    let schema = || {
        fongo_sync_client::Error::Application(
            fongo_sync_app::NewerSchema { found: 2, known: 1 }.into(),
        )
    };
    for error in [
        identity(MembershipError::Move(schema())),
        SyncError::Kernel(newer()),
        identity(MembershipError::NewerKernel { found: 1000 }),
        identity(MembershipError::Kernel(newer())),
        identity(MembershipError::Move(
            fongo_sync_client::Error::NewerClientTables { found: 9, known: 1 },
        )),
    ] {
        assert_eq!(
            error.ended(),
            Ended::Stopped(Stop::NeedsUpdate),
            "{error:?}"
        );
    }
    assert_eq!(identity(MembershipError::NoIdentity).ended(), Ended::Failed);
}

#[test]
fn an_ordinary_hook_error_still_backs_off_even_with_the_same_message() {
    let message = fongo_sync_app::NewerSchema { found: 2, known: 1 }.to_string();
    for error in [
        SyncError::Prepare(Problem::Hook(message.clone().into())),
        SyncError::Client(fongo_sync_client::Error::Application(message.into())),
    ] {
        assert_eq!(error.ended(), Ended::Failed);
    }
}

/// A database locked through every try fails the sync as busy, a failure the schedule backs off
/// from, after the tries allowed.
#[tokio::test]
async fn a_database_locked_through_every_try_fails_busy() {
    let server = TestServer::new();
    let first = new_library(&server).await.unwrap();
    let a = shelf_with("locked", first, (), |config| {
        config.rounds = Rounds {
            busy_retries: 2,
            busy_backoff: Duration::from_millis(20),
            busy_timeout: Duration::from_millis(20),
            elsewhere_rounds: 2,
        };
    })
    .await;
    let release = hold_write_lock(&a.database(), Duration::from_secs(3)).await;
    let began = Instant::now();
    let failed = a.sync(&server).await.unwrap_err();
    assert!(
        matches!(failed, SyncError::Prepare(Problem::Busy)),
        "{failed:?}"
    );
    assert_eq!(failed.ended(), Ended::Failed);
    assert!(began.elapsed() >= Duration::from_millis(20 + 40));
    release.await.unwrap();
}

/// Records when the kernel's steps begin.
#[derive(Clone, Default)]
struct Stamps(Arc<Mutex<Vec<Instant>>>);

impl Hooks for Stamps {
    async fn before(&self, _: &mut SqliteConnection) -> Result<(), BoxError> {
        self.0.lock().unwrap().push(Instant::now());
        Ok(())
    }
}

/// A sync after a bulk writer spent the library's write-lock budget leaves the lock free for the
/// pause before it takes it.
#[tokio::test]
async fn a_sync_leaves_the_lock_free_for_the_pause_a_bulk_writer_left() {
    let server = TestServer::new();
    let first = new_library(&server).await.unwrap();
    let pause = Duration::from_millis(400);
    let pacer = Arc::new(Pacer::new(Duration::from_millis(5), pause));
    let stamps = Stamps::default();
    let a = shelf_with("pause", first, stamps.clone(), |config| {
        config.pacer = pacer.clone();
    })
    .await;
    stamps.0.lock().unwrap().clear();
    let hold = pacer.begin();
    std::thread::sleep(Duration::from_millis(10));
    hold.end();
    let ended = Instant::now();
    a.sync(&server).await.unwrap();
    let first_step = stamps.0.lock().unwrap()[0];
    assert!(first_step - ended >= pause, "{:?}", first_step - ended);
}

/// A pull too long for one call is read in rounds, each carrying on from what the one before
/// held the write lock for.
#[tokio::test]
async fn a_long_pull_takes_rounds_each_carrying_what_the_last_held() {
    let server = TestServer::new();
    let first = new_library(&server).await.unwrap();
    let a = shelf("long-a", first.clone()).await;
    a.exec("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.sync(&server).await.unwrap();
    // One call reads at most 1,000 pages; unreadable envelopes are refused without being opened.
    server.page_batches(1);
    for _ in 0..1_100 {
        server.append_raw(&[0; 8]);
    }
    let b = shelf_with(
        "long-b",
        join(&server, &first).await.unwrap(),
        (),
        |config| {
            config.pacer = Arc::new(Pacer::new(
                Duration::from_secs(3600),
                Duration::from_secs(60),
            ));
        },
    )
    .await;
    let synced = b.sync(&server).await.unwrap();
    let rounds = &synced.rounds;
    assert!(rounds.len() >= 2, "{rounds:#?}");
    assert!(rounds[0].report.more && !rounds.last().unwrap().report.more);
    assert!(rounds[0].report.held > Duration::ZERO);
    assert!(
        rounds[1].held_before >= rounds[0].report.held,
        "{:?} after {:?}",
        rounds[1].held_before,
        rounds[0].report.held
    );
    assert_eq!(titles(&b).await, ["Middlemarch"]);
}

/// The first round commits even if the next one fails before it reads
/// anything. Its saved status must tell a reopened app to keep reading.
#[tokio::test]
async fn an_interrupted_long_pull_records_more_until_the_last_page_arrives() {
    let server = TestServer::new();
    let first = new_library(&server).await.unwrap();
    let id = first.library_id();
    let a = shelf("interrupted-long-a", first.clone()).await;
    let mut b = shelf("interrupted-long-b", join(&server, &first).await.unwrap()).await;
    a.exec("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.sync(&server).await.unwrap();
    // Pad the first round with unreadable envelopes. The second book
    // must only reach the receiver after it resumes at the saved cursor.
    for _ in server.log_len()..1_000 {
        server.append_raw(&[0; 8]);
    }
    a.exec("INSERT INTO books (title) VALUES ('Romola')").await;
    a.sync(&server).await.unwrap();
    server.page_batches(1);
    // The first round reads a thousand pages, and each of the 999 unreadable envelopes once more.
    server.drop_at(Endpoint::Read, 2_000);
    let failed = b.sync(&server).await;
    assert!(
        matches!(
            failed,
            Err(SyncError::Client(fongo_sync_client::Error::Transport(_)))
        ),
        "{failed:?}"
    );
    b.library = open(config(&b.dir), ()).await;
    let partial = b.library.found_for(id).await.unwrap().unwrap();
    assert_eq!(partial.more, Some(true));
    assert_eq!(partial.waiting, Some(0));
    assert_eq!(titles(&b).await, ["Middlemarch"]);
    assert_eq!(
        fongo_sync_client::cursor(&mut b.conn().await, id)
            .await
            .unwrap(),
        1_000
    );
    let reads = server.count(Endpoint::Read);
    b.sync(&server).await.unwrap();
    // One page verifies the saved cursor and one delivers the last book.
    assert_eq!(server.count(Endpoint::Read) - reads, 2);
    assert_eq!(
        fongo_sync_client::cursor(&mut b.conn().await, id)
            .await
            .unwrap(),
        1_001
    );
    assert_eq!(titles(&b).await, ["Middlemarch", "Romola"]);
    let complete = b.library.found_for(id).await.unwrap().unwrap();
    assert_eq!(complete.more, Some(false));
}

/// A background caller can yield the sync lock while a busy library is
/// still growing and a foreground caller can resume where it left off.
#[tokio::test]
async fn a_limited_sync_yields_between_rounds_and_resumes_on_a_growing_log() {
    let server = TestServer::new();
    let first = new_library(&server).await.unwrap();
    let id = first.library_id();
    let a = shelf("growing-a", first.clone()).await;
    let b = shelf("growing-b", join(&server, &first).await.unwrap()).await;
    a.exec("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.sync(&server).await.unwrap();
    for _ in server.log_len()..1_001 {
        server.append_raw(&[0; 8]);
    }
    server.page_batches(1);
    let background = b.library.with_round_limit(1).clone();
    let partial = background
        .sync(&server, &b.credentials, || server.time(), &mut ())
        .await
        .unwrap();
    assert_eq!(partial.rounds.len(), 1);
    assert!(partial.needs_another_round());
    assert!(partial.last().unwrap().more);
    assert_eq!(
        b.library.found_for(id).await.unwrap().unwrap().more,
        Some(true)
    );
    assert_eq!(titles(&b).await, ["Middlemarch"]);
    let lock = SyncLock::take(&b.dir).unwrap();
    drop(lock);

    server.page_batches(100);
    a.exec("INSERT INTO books (title) VALUES ('Romola')").await;
    a.sync(&server).await.unwrap();
    server.page_batches(1);
    let reads = server.count(Endpoint::Read);
    let done = b.sync(&server).await.unwrap();
    assert!(!done.needs_another_round());
    // The cursor, the remaining envelope, which is read once more as it does not open, and the
    // book added after yielding.
    assert_eq!(server.count(Endpoint::Read) - reads, 4);
    assert_eq!(titles(&b).await, ["Middlemarch", "Romola"]);
    assert_eq!(
        background.found_for(id).await.unwrap().unwrap().more,
        Some(false)
    );
}

/// Capture left suspended, as by an open stopped before it resumed it, is resumed by the round,
/// and what was written meanwhile is sent.
#[tokio::test]
async fn a_round_resumes_capture_left_suspended_and_sends_what_was_written_meanwhile() {
    let server = TestServer::new();
    let shelves = shelves(&server, "suspended", 2).await;
    let (a, b) = (&shelves[0], &shelves[1]);
    let mut conn = a.conn().await;
    a.library.replica().suspend(&mut conn).await.unwrap();
    sqlx::query("INSERT INTO books (title) VALUES ('Middlemarch')")
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    let synced = a.sync(&server).await.unwrap();
    assert_eq!(synced.rounds[0].prepared.rows, 1);
    assert!(synced.sent() > 0);
    b.sync(&server).await.unwrap();
    assert_eq!(titles(b).await, ["Middlemarch"]);
}

/// A library whose kernel was removed, as by another program leaving sync, does not sync, and
/// nothing reaches the server.
#[tokio::test]
async fn a_library_without_the_kernel_does_not_sync() {
    let server = TestServer::new();
    let a = &shelves(&server, "off", 1).await[0];
    let mut conn = a.conn().await;
    a.library.replica().uninstall(&mut conn).await.unwrap();
    conn.close().await.unwrap();
    let requests = server.requests();
    let off = a.sync(&server).await.unwrap_err();
    assert!(matches!(off, SyncError::Off), "{off:?}");
    assert_eq!(server.requests(), requests);
}

#[tokio::test]
async fn a_disconnected_library_stays_off_while_another_connection_writes() {
    let server = TestServer::new();
    let first = new_library(&server).await.unwrap();
    let a = shelf_with("off-busy", first, (), |config| {
        config.rounds.busy_retries = 0;
        config.rounds.busy_timeout = Duration::ZERO;
    })
    .await;
    let mut writer = a.conn().await;
    a.library.replica().uninstall(&mut writer).await.unwrap();
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut writer)
        .await
        .unwrap();
    let requests = server.requests();
    let off = a.sync(&server).await.unwrap_err();
    sqlx::query("ROLLBACK").execute(&mut writer).await.unwrap();
    assert!(matches!(off, SyncError::Off), "{off:?}");
    assert_eq!(server.requests(), requests);
}

#[tokio::test]
async fn maintenance_distinguishes_stale_membership_from_a_busy_active_library() {
    let server = TestServer::new();
    let first = new_library(&server).await.unwrap();
    let a = shelf_with("maintenance-busy", first, Stamps::default(), |config| {
        config.rounds.busy_timeout = Duration::ZERO;
    })
    .await;
    a.sync(&server).await.unwrap();
    a.library.hooks().0.lock().unwrap().clear();
    let active = a.credentials.library_id();
    let stale = Credentials::for_new_library().unwrap().library_id();
    let mut writer = a.conn().await;
    let mut tx = writer.begin_with("BEGIN IMMEDIATE").await.unwrap();
    // The writer's uncommitted departure must not make the active library look off.
    let deleted = sqlx::query("DELETE FROM fongo_client_state WHERE library = ?")
        .bind(&active.0[..])
        .execute(&mut *tx)
        .await
        .unwrap();
    assert_eq!(deleted.rows_affected(), 1);
    let requests = server.requests();
    for id in [active, stale] {
        let scan = a
            .library
            .rescan(id, || server.time(), None)
            .await
            .unwrap_err();
        let purge = a
            .library
            .purge(id, u64::MAX, || server.time())
            .await
            .unwrap_err();
        for error in [scan, purge] {
            if id == stale {
                assert!(matches!(error, SyncError::Off), "{error:?}");
            } else {
                assert!(
                    matches!(&error, SyncError::Database(sqlx::Error::Database(e))
                        if e.code().as_deref() == Some("5")),
                    "{error:?}"
                );
            }
        }
    }
    tx.rollback().await.unwrap();
    assert!(a.library.hooks().0.lock().unwrap().is_empty());
    assert_eq!(server.requests(), requests);
}

#[tokio::test]
async fn a_lock_that_blocks_reads_does_not_charge_again_for_disconnect_checks() {
    let server = TestServer::new();
    let first = new_library(&server).await.unwrap();
    let a = shelf_with("exclusive-busy", first, (), |config| {
        config.rounds.busy_retries = 0;
        config.rounds.busy_timeout = Duration::from_secs(1);
    })
    .await;
    let mut writer = a.conn().await;
    let tx = writer.begin_with("BEGIN EXCLUSIVE").await.unwrap();
    let requests = server.requests();
    let start = Instant::now();
    let sync = a.sync(&server).await.unwrap_err();
    let sync_wait = start.elapsed();
    let scan = a
        .library
        .rescan(a.credentials.library_id(), || server.time(), None)
        .await
        .unwrap_err();
    let total = start.elapsed();
    tx.rollback().await.unwrap();
    assert!(
        matches!(sync, SyncError::Prepare(Problem::Busy)),
        "{sync:?}"
    );
    assert!(matches!(scan, SyncError::Database(_)), "{scan:?}");
    assert_eq!(server.requests(), requests);
    // Allow scheduling slack on top of one SQLite wait per operation.
    assert!(
        total < Duration::from_secs(4),
        "sync {sync_wait:?}, total {total:?}"
    );
}

/// The server, with the first read of a sync stopped until the test lets it go.
struct Gated {
    server: TestServer,
    armed: AtomicBool,
    entered: Notify,
    open: Notify,
}

impl Transport for Gated {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        if Endpoint::of(&request) == Endpoint::Read && self.armed.swap(false, Ordering::SeqCst) {
            self.entered.notify_one();
            self.open.notified().await;
        }
        self.server.send(request).await
    }
}

#[tokio::test]
async fn a_schema_upgrade_during_a_pull_leaves_the_batch_for_the_new_app() {
    struct Guard;
    impl Hooks for Guard {
        async fn check_schema(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
            let version: i64 = sqlx::query_scalar("PRAGMA user_version")
                .fetch_one(conn)
                .await?;
            if version > 1 {
                return Err(fongo_sync_app::NewerSchema {
                    found: version,
                    known: 1,
                }
                .into());
            }
            Ok(())
        }
    }

    let server = TestServer::new();
    let first = new_library(&server).await.unwrap();
    let second = join(&server, &first).await.unwrap();
    let sender = shelf("upgrade-sender", first).await;
    let receiver = shelf_with("upgrade-receiver", second, Guard, |_| {}).await;
    receiver.sync(&server).await.unwrap();
    let id = receiver.credentials.library_id();
    let mut db = receiver.conn().await;
    let before = fongo_sync_client::cursor(&mut db, id).await.unwrap();
    sender
        .exec("INSERT INTO books (title) VALUES ('Romola')")
        .await;
    sender.sync(&server).await.unwrap();

    let gated = Gated {
        server: server.clone(),
        armed: AtomicBool::new(true),
        entered: Notify::new(),
        open: Notify::new(),
    };
    let mut apply = ();
    let pull = receiver
        .library
        .sync(&gated, &receiver.credentials, || server.time(), &mut apply);
    tokio::pin!(pull);
    tokio::select! {
        result = &mut pull => panic!("sync ended before reading the log: {result:?}"),
        _ = gated.entered.notified() => {}
    }
    receiver.exec("PRAGMA user_version = 2").await;
    gated.open.notify_one();
    let result = pull.await;
    assert!(
        matches!(&result, Err(SyncError::Client(fongo_sync_client::Error::Application(e))) if e.is::<fongo_sync_app::NewerSchema>()),
        "{result:?}"
    );
    assert_eq!(
        result.unwrap_err().ended(),
        Ended::Stopped(fongo_sync_app::Stop::NeedsUpdate)
    );
    let refused = receiver
        .library
        .edit_and_rescan(
            id,
            || server.time(),
            None,
            async |_| panic!("the app schema is too new"),
        )
        .await;
    assert!(
        matches!(&refused, Err(SyncError::Prepare(Problem::Hook(e)))
        if e.is::<fongo_sync_app::NewerSchema>()),
        "{refused:?}"
    );
    assert_eq!(
        fongo_sync_client::cursor(&mut db, id).await.unwrap(),
        before
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM books")
            .fetch_one(&mut db)
            .await
            .unwrap(),
        0
    );

    // A compatible opening can still read the same envelope and commit it once.
    let current = open(config(&receiver.dir), ()).await;
    current
        .sync(&server, &receiver.credentials, || server.time(), &mut ())
        .await
        .unwrap();
    assert!(fongo_sync_client::cursor(&mut db, id).await.unwrap() > before);
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT title FROM books")
            .fetch_all(&mut db)
            .await
            .unwrap(),
        ["Romola"]
    );
}

/// Runs, on a second opening of one library's database, a sync that finds the changes it would
/// send claimed by a sync of the first opening still sending them: how its rounds went.
async fn sync_beside_another(name: &str, elsewhere_rounds: u32, limit: usize) -> Synced {
    let server = TestServer::new();
    let first = new_library(&server).await.unwrap();
    let dir = synced_database(name).await;
    let opening = |configure: fn(&mut Config)| {
        let mut config = Config::new(options(&dir.join("library.db")), registry());
        configure(&mut config);
        config.rounds.elsewhere_rounds = elsewhere_rounds;
        open(config, ())
    };
    let one = opening(|_| {}).await;
    let two = opening(quick).await.with_round_limit(limit);
    let mut conn = options(&dir.join("library.db")).connect().await.unwrap();
    sqlx::query("INSERT INTO books (title) VALUES ('Middlemarch')")
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();

    let gated = Arc::new(Gated {
        server: server.clone(),
        armed: AtomicBool::new(true),
        entered: Notify::new(),
        open: Notify::new(),
    });
    let id = first.library_id();
    let observer = opening(quick).await;
    let beside = tokio::spawn({
        let (gated, credentials) = (gated.clone(), first.clone());
        let server = server.clone();
        async move {
            two.sync(&*gated, &credentials, || server.time(), &mut ())
                .await
        }
    });
    gated.entered.notified().await;
    server.hold_on(Endpoint::Append);
    let sending = tokio::spawn({
        let server = server.clone();
        async move { one.sync(&server, &first, || server.time(), &mut ()).await }
    });
    server.held().await;
    gated.open.notify_one();
    let beside = beside.await.unwrap().unwrap();
    let found = observer.found_for(id).await.unwrap().unwrap();
    assert_eq!(
        found.sending_elsewhere,
        Some(beside.last().unwrap().sending_elsewhere)
    );
    server.release();
    sending.await.unwrap().unwrap();
    let finished = observer.found_for(id).await.unwrap().unwrap();
    assert_eq!(finished.sending_elsewhere, Some(false));
    beside
}

/// A sync that finds another sync of the database sending the changes it would send runs again,
/// as many rounds as allowed, rather than seal them twice.
#[tokio::test]
async fn a_sync_beside_another_that_is_sending_runs_again() {
    let again = sync_beside_another("elsewhere", 2, 2).await;
    assert!(again.rounds[0].report.sending_elsewhere, "{again:#?}");
    assert_eq!(again.rounds.len(), 2, "{again:#?}");
    assert!(!again.rounds[1].report.sending_elsewhere);

    let once = sync_beside_another("elsewhere-once", 0, usize::MAX).await;
    assert_eq!(once.rounds.len(), 1, "{once:#?}");
    assert!(once.rounds[0].report.sending_elsewhere);
    assert!(!again.needs_another_round());
    assert!(once.needs_another_round());

    let limited = sync_beside_another("elsewhere-limited", 2, 0).await;
    assert_eq!(limited.rounds.len(), 1);
    assert!(limited.needs_another_round());
}

/// A caller that already paces writes can choose many immediate retries.
/// Keep the lock until the call ends so every retry is exercised.
#[tokio::test]
async fn busy_policy_many_immediate_retries_end_with_busy() {
    let server = TestServer::new();
    let first = new_library(&server).await.unwrap();
    let a = shelf_with("many-retries", first, (), |config| {
        config.rounds.busy_retries = 33;
        config.rounds.busy_backoff = Duration::ZERO;
        config.rounds.busy_timeout = Duration::ZERO;
        config.pacer = Arc::new(Pacer::new(Duration::ZERO, Duration::ZERO));
    })
    .await;
    let mut writer = a.conn().await;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut writer)
        .await
        .unwrap();
    let failed = a.sync(&server).await.unwrap_err();
    assert!(
        matches!(failed, SyncError::Prepare(Problem::Busy)),
        "{failed:?}"
    );
    sqlx::query("ROLLBACK").execute(&mut writer).await.unwrap();
    a.sync(&server).await.unwrap();
}

/// SQLite accepts only a signed 32-bit millisecond count. A longer timeout
/// should still let both operations run on a database that is free.
#[tokio::test]
async fn busy_policy_long_timeout_allows_sync_and_purge() {
    let server = TestServer::new();
    let first = new_library(&server).await.unwrap();
    let a = shelf_with("long-timeout", first, (), |config| {
        config.rounds.busy_timeout = Duration::MAX;
    })
    .await;
    a.sync(&server).await.unwrap();
    let cleared = a
        .library
        .purge(a.credentials.library_id(), u64::MAX, || server.time())
        .await
        .unwrap();
    assert_eq!(cleared, 0);
}

#[tokio::test]
async fn replacement_edit_checks_the_locked_schema_and_delivers_deletions() {
    for (kind, index) in [
        ("current", "CREATE UNIQUE INDEX by_year ON books(year)"),
        ("stale", "CREATE UNIQUE INDEX by_year ON books(year)"),
        (
            "unsupported",
            "CREATE UNIQUE INDEX by_year ON books(abs(year))",
        ),
    ] {
        let server = TestServer::new();
        let devices = shelves(&server, kind, 2).await;
        let [a, b] = devices.as_slice() else {
            unreachable!()
        };
        let id = a.credentials.library_id();
        let now = || server.time();
        assert!(matches!(
            a.library
                .edit_with_replacements(id, now, None, async |_| panic!("sync is off"))
                .await,
            Err(SyncError::Off)
        ));
        // With an application trigger a rescan reinstalls capture. The
        // schema version therefore distinguishes a scan from collection.
        a.exec("CREATE TRIGGER app_update AFTER UPDATE ON books BEGIN SELECT 1; END")
            .await;
        if kind == "current" {
            a.exec(index).await;
        }
        a.exec("INSERT INTO books VALUES (1,'one',1),(2,'two',2)")
            .await;
        a.sync(&server).await.unwrap();
        b.sync(&server).await.unwrap();
        let mut db = a.conn().await;
        let replica = a.library.replica();
        let before = replica.replace_capture(&mut db).await.unwrap();
        assert!(before.stale_collections.is_empty());
        assert!(before.unsupported_indexes.is_empty());
        if kind != "current" {
            a.exec(index).await;
        }
        let schema = sqlx::query_scalar::<_, i64>("PRAGMA schema_version")
            .fetch_one(&mut db)
            .await
            .unwrap();
        let requests = server.requests();
        let report = a
            .library
            .edit_with_replacements(id, now, None, async |conn| {
                // Temporary staging tables do not change capture in main.
                sqlx::query("CREATE TEMP TABLE staging(id INTEGER)")
                    .execute(&mut *conn)
                    .await?;
                sqlx::query("PRAGMA recursive_triggers = OFF")
                    .execute(&mut *conn)
                    .await?;
                sqlx::query("UPDATE OR REPLACE books SET year=1, title='winner' WHERE id=2")
                    .execute(&mut *conn)
                    .await?;
                // The setting at collection need not be the one at the write.
                sqlx::query("PRAGMA recursive_triggers = ON")
                    .execute(conn)
                    .await?;
                Ok(())
            })
            .await
            .unwrap();
        assert!(report.produced > 0);
        assert!(!report.more);
        assert_eq!(server.requests(), requests);
        let after = sqlx::query_scalar::<_, i64>("PRAGMA schema_version")
            .fetch_one(&mut db)
            .await
            .unwrap();
        assert_eq!(after == schema, kind == "current", "{kind}");
        assert!(
            replica
                .replace_capture(&mut db)
                .await
                .unwrap()
                .stale_collections
                .is_empty()
        );
        a.sync(&server).await.unwrap();
        b.sync(&server).await.unwrap();
        assert_eq!(titles(a).await, ["winner"]);
        assert_eq!(titles(b).await, ["winner"], "{kind}");
    }
}

/// A unique index can exist for just the statement it constrains. The
/// schema at collection alone cannot tell which row the edit displaced.
#[tokio::test]
async fn replacement_edit_delivers_deletes_even_if_the_index_is_gone() {
    let server = TestServer::new();
    let devices = shelves(&server, "short-lived-index", 2).await;
    let [a, b] = devices.as_slice() else {
        unreachable!()
    };
    a.exec("INSERT INTO books VALUES (1,'one',1),(2,'two',2)")
        .await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    a.library
        .edit_with_replacements(
            a.credentials.library_id(),
            || server.time(),
            None,
            async |conn| {
                sqlx::query("PRAGMA recursive_triggers = OFF")
                    .execute(&mut *conn)
                    .await?;
                sqlx::query("CREATE UNIQUE INDEX only_during_import ON books(abs(year))")
                    .execute(&mut *conn)
                    .await?;
                sqlx::query("UPDATE OR REPLACE books SET year=-1 WHERE id=2")
                    .execute(&mut *conn)
                    .await?;
                sqlx::query("DROP INDEX only_during_import")
                    .execute(conn)
                    .await?;
                Ok(())
            },
        )
        .await
        .unwrap();
    assert_eq!(titles(a).await, ["two"]);
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    assert_eq!(titles(b).await, ["two"]);
}
