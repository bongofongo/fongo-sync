//! A sync the reader asks for, run through the scheduler, and the health a sync begun by hand
//! leaves.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use fongo_sync_app::{
    Backoff, Blocking, Config, Due, IdentityFile, IfDue, Library, Scheduler, Status, SyncError,
};
use fongo_sync_client::{Request, Response, Transport, TransportError};
use fongo_sync_testkit::{Endpoint, TestServer};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, Connection};

const SITE: &str = "https://books.example";

fn scratch(name: &str) -> PathBuf {
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    let call = CALLS.fetch_add(1, Ordering::Relaxed);
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("sync-now-{name}-{}-{call}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// The server, failing or never answering as the test says.
struct Faulty<'a> {
    server: &'a TestServer,
    fail: AtomicBool,
    hang: AtomicBool,
    sent: AtomicUsize,
}

impl Faulty<'_> {
    fn new(server: &TestServer) -> Faulty<'_> {
        Faulty {
            server,
            fail: AtomicBool::new(false),
            hang: AtomicBool::new(false),
            sent: AtomicUsize::new(0),
        }
    }
}

impl Transport for Faulty<'_> {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        self.sent.fetch_add(1, Ordering::SeqCst);
        if self.hang.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        if self.fail.load(Ordering::SeqCst) {
            return Err(TransportError::new("unreachable"));
        }
        self.server.send(request).await
    }
}

/// A device's library, the identity it created it with, and its scheduler.
struct Shelf {
    library: Library,
    identity: IdentityFile,
    scheduler: Scheduler,
}

impl Shelf {
    async fn new(server: &TestServer, name: &str) -> Shelf {
        let dir = scratch(name);
        let options = SqliteConnectOptions::new()
            .filename(dir.join("library.db"))
            .create_if_missing(true);
        let mut conn = options.connect().await.unwrap();
        sqlx::query("CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)")
            .execute(&mut conn)
            .await
            .unwrap();
        conn.close().await.unwrap();
        let registry = fongo_sync_client::sqlite::Registry::new(vec![
            fongo_sync_client::sqlite::Collection::minted("books", "books", "id").field("title"),
        ])
        .unwrap();
        let mut config = Config::new(options, registry);
        config.state_dir = Some(dir.clone());
        let library = Library::open(config, (), &()).await.unwrap().library;
        let identity = IdentityFile::new(dir.join("identity"));
        let made = library
            .create(server, SITE, &identity, None, || server.time())
            .await
            .unwrap();
        let scheduler = Scheduler::new(dir.join("schedule"), made.credentials.library_id(), "1.0");
        Shelf {
            library,
            identity,
            scheduler,
        }
    }

    async fn add(&self, title: &str) {
        let mut conn = self.library.connect().await.unwrap();
        sqlx::query("INSERT INTO books (title) VALUES (?)")
            .bind(title)
            .execute(&mut conn)
            .await
            .unwrap();
        conn.close().await.unwrap();
    }

    async fn sync_now(
        &self,
        transport: &Faulty<'_>,
    ) -> Result<Option<fongo_sync_app::Synced>, SyncError> {
        let server = transport.server;
        self.library
            .sync_now(
                &self.scheduler,
                transport,
                &self.identity,
                || server.time(),
                &mut (),
            )
            .await
    }

    /// A sync begun and ended by hand, nothing else asking the scheduler anything.
    async fn by_hand(&self, transport: &Faulty<'_>) -> Result<(), SyncError> {
        let server = transport.server;
        let mut conn = self.library.connect().await.unwrap();
        let run = self
            .scheduler
            .begin(&mut conn, self.library.replica())
            .await
            .unwrap();
        conn.close().await.unwrap();
        let result = self
            .library
            .sync_stored(transport, &self.identity, || server.time(), &mut ())
            .await;
        run.end(&result).await;
        result.map(drop)
    }

    fn status(&self) -> Status {
        self.scheduler.health().borrow().status
    }

    async fn schedule(&self) -> fongo_sync_app::Schedule {
        let mut conn = self.library.connect().await.unwrap();
        let schedule = self
            .scheduler
            .schedule(&mut conn, self.library.replica())
            .await
            .unwrap()
            .unwrap();
        conn.close().await.unwrap();
        schedule
    }
}

fn failing(failures: u32) -> impl Fn(Status) -> bool {
    move |status| matches!(status, Status::Failing(Backoff { failures: f, .. }) if f == failures)
}

#[tokio::test]
async fn health_tells_of_syncs_begun_by_hand() {
    let server = TestServer::new();
    let transport = Faulty::new(&server);
    let shelf = Shelf::new(&server, "by-hand").await;
    assert_eq!(shelf.status(), Status::Unknown);

    shelf.add("Middlemarch").await;
    shelf.by_hand(&transport).await.unwrap();
    let health = shelf.scheduler.health().borrow().clone();
    assert_eq!(health.status, Status::Idle);
    assert!(health.ended_at.is_some());

    transport.fail.store(true, Ordering::SeqCst);
    shelf.by_hand(&transport).await.unwrap_err();
    assert!(failing(1)(shelf.status()), "{:?}", shelf.status());
    shelf.by_hand(&transport).await.unwrap_err();
    assert!(failing(2)(shelf.status()), "{:?}", shelf.status());
}

#[tokio::test]
async fn a_sync_asked_for_runs_through_a_back_off_and_ends_it() {
    let server = TestServer::new();
    let transport = Faulty::new(&server);
    let shelf = Shelf::new(&server, "back-off").await;
    shelf.add("Middlemarch").await;

    transport.fail.store(true, Ordering::SeqCst);
    let failed = shelf.sync_now(&transport).await;
    assert!(matches!(failed, Err(SyncError::Client(_))), "{failed:?}");
    assert!(failing(1)(shelf.status()), "{:?}", shelf.status());
    let schedule = shelf.schedule().await;
    assert_eq!(schedule.why, Some(Due::Retry));
    assert!(!schedule.running);

    transport.fail.store(false, Ordering::SeqCst);
    let appended = server.count(Endpoint::Append);
    let synced = shelf.sync_now(&transport).await.unwrap();
    assert!(synced.is_some(), "a sync asked for waits for no back-off");
    assert!(
        server.count(Endpoint::Append) > appended,
        "the waiting book was sent"
    );
    assert_eq!(shelf.status(), Status::Idle);
    let schedule = shelf.schedule().await;
    assert_eq!((schedule.backoff, schedule.why), (None, Some(Due::Idle)));
}

#[tokio::test]
async fn a_sync_asked_for_while_a_scheduled_one_runs_starts_nothing() {
    let server = TestServer::new();
    let transport = Faulty::new(&server);
    let shelf = Shelf::new(&server, "in-flight").await;
    let mut conn = shelf.library.connect().await.unwrap();
    let ran = shelf
        .scheduler
        .sync_if_due(&mut conn, shelf.library.replica(), async |_| {
            assert_eq!(shelf.status(), Status::Syncing);
            let requests = server.requests();
            let asked = shelf.sync_now(&transport).await?;
            assert_eq!(server.requests(), requests, "nothing was sent");
            Ok::<_, SyncError>(asked.is_none())
        })
        .await
        .unwrap();
    conn.close().await.unwrap();
    assert_eq!(ran, IfDue::Ran(true));
    assert_eq!(shelf.status(), Status::Idle);
    assert!(shelf.sync_now(&transport).await.unwrap().is_some());
}

#[tokio::test]
async fn a_sync_asked_for_and_dropped_part_way_counts_as_failed() {
    let server = TestServer::new();
    let transport = Faulty::new(&server);
    let shelf = Shelf::new(&server, "dropped").await;
    transport.hang.store(true, Ordering::SeqCst);
    let mut asked = Box::pin(shelf.sync_now(&transport));
    while transport.sent.load(Ordering::SeqCst) == 0 {
        let polled = tokio::time::timeout(Duration::from_millis(5), asked.as_mut()).await;
        assert!(polled.is_err(), "the server never answers");
    }
    assert_eq!(shelf.status(), Status::Syncing);
    drop(asked);
    assert!(failing(1)(shelf.status()), "{:?}", shelf.status());
    assert!(!shelf.schedule().await.running);

    transport.hang.store(false, Ordering::SeqCst);
    assert!(shelf.sync_now(&transport).await.unwrap().is_some());
    assert_eq!(shelf.status(), Status::Idle);
}

#[test]
fn a_sync_asked_for_runs_through_blocking_from_a_plain_thread() {
    let server = TestServer::new();
    let transport = Faulty::new(&server);
    let blocking = Blocking::new().unwrap();
    let shelf = blocking.run(Shelf::new(&server, "blocking")).unwrap();
    blocking.run(shelf.add("Middlemarch")).unwrap();
    std::thread::scope(|threads| {
        threads
            .spawn(|| {
                let synced = blocking.run(shelf.sync_now(&transport)).unwrap().unwrap();
                assert!(synced.is_some());
            })
            .join()
            .unwrap();
    });
    let health = shelf.scheduler.health().borrow().clone();
    assert_eq!(health.status, Status::Idle);
    assert!(health.ended_at.is_some());
    drop(shelf);
    blocking.close().unwrap();
}
