//! Creating, joining and leaving a library, on testkit's server.

#[path = "support/meanwhile.rs"]
mod meanwhile;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fongo_sync_app::{
    BoxError, Config, CredentialStore, Hooks, Identity, IdentityFile, KeychainError, Library,
    MembershipError, MemoryKeychain, Notice, Problem, Purpose, Registration, SyncError, SyncLock,
    Told,
};
use fongo_sync_client::protocol::DeviceId;
use fongo_sync_client::protocol::api::{ErrorBody, ErrorCode};
use fongo_sync_client::sqlite::core::Change;
use fongo_sync_client::sqlite::{Applied, Collected, Collection, Installed, Registry, Replica};
use fongo_sync_client::{
    Credentials, DeviceList, Error as ClientError, Feature, Removal, Request, Response, Standing,
    Transport, TransportError,
};
use fongo_sync_http::{HttpTransport, Origin};
use fongo_sync_testkit::{Endpoint, TestServer};
use meanwhile::Meanwhile;
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};
use sqlx::{AssertSqlSafe, ConnectOptions, Connection};

const SCHEMA: [&str; 2] = [
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)",
    "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, \
     book_id INTEGER REFERENCES books(id) ON DELETE CASCADE)",
];

const SERVER: &str = "https://sync.example.org";

fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id").field_reporting_conflicts("title"),
        Collection::minted("notes", "notes", "id")
            .owner("book_id", "books")
            .field("body"),
    ])
    .unwrap()
}

fn scratch(name: &str) -> PathBuf {
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    let call = CALLS.fetch_add(1, Ordering::Relaxed);
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("membership-{name}-{}-{call}", std::process::id()));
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

/// A credential store in memory, which can be made to give back nothing, or to keep what it is
/// told to remove.
#[derive(Default)]
struct Store {
    kept: Mutex<Option<Identity>>,
    next: Mutex<Option<Identity>>,
    forgetful: AtomicBool,
    pause_load: AtomicBool,
    loading: tokio::sync::Notify,
    resume_load: tokio::sync::Notify,
    keeps_on_remove: AtomicBool,
    fail_empty_load: AtomicBool,
    fail_remove: AtomicBool,
    fail_store: AtomicBool,
    writes: AtomicUsize,
    removed: tokio::sync::Notify,
    /// A database and statement that the next remove uses to simulate an upgrade.
    newer_on_remove: Mutex<Option<(PathBuf, &'static str)>>,
}

impl Store {
    fn kept(&self) -> Option<Identity> {
        self.kept.lock().unwrap().clone()
    }
}

impl CredentialStore for Store {
    async fn load(&self) -> Result<Option<Identity>, BoxError> {
        if self.pause_load.swap(false, Ordering::SeqCst) {
            self.loading.notify_one();
            self.resume_load.notified().await;
        }
        if self.forgetful.load(Ordering::SeqCst) {
            return Ok(None);
        }
        let kept = self.kept();
        if kept.is_none() && self.fail_empty_load.swap(false, Ordering::SeqCst) {
            return Err("could not confirm removal".into());
        }
        Ok(kept)
    }

    async fn store(&self, identity: &Identity) -> Result<(), BoxError> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        if self.fail_store.load(Ordering::SeqCst) {
            return Err("the store takes nothing now".into());
        }
        *self.kept.lock().unwrap() = Some(identity.clone());
        Ok(())
    }

    async fn remove(&self) -> Result<(), BoxError> {
        let newer = self.newer_on_remove.lock().unwrap().take();
        if let Some((database, upgrade)) = newer {
            let mut conn = options(&database).connect().await?;
            sqlx::query(upgrade).execute(&mut conn).await?;
            conn.close().await?;
        }
        if !self.keeps_on_remove.load(Ordering::SeqCst) {
            *self.kept.lock().unwrap() = None;
            self.removed.notify_one();
        }
        if self.fail_remove.swap(false, Ordering::SeqCst) {
            return Err("removal failed".into());
        }
        Ok(())
    }

    async fn load_next(&self) -> Result<Option<Identity>, BoxError> {
        Ok(self.next.lock().unwrap().clone())
    }

    async fn store_next(&self, identity: &Identity) -> Result<(), BoxError> {
        *self.next.lock().unwrap() = Some(identity.clone());
        Ok(())
    }

    async fn remove_next(&self) -> Result<(), BoxError> {
        *self.next.lock().unwrap() = None;
        Ok(())
    }
}

/// The server, watched for a create or join asked while the store held nothing.
struct Watched<'a> {
    server: &'a TestServer,
    store: &'a Store,
    asked_unstored: AtomicBool,
}

impl<'a> Watched<'a> {
    fn new(server: &'a TestServer, store: &'a Store) -> Watched<'a> {
        Watched {
            server,
            store,
            asked_unstored: AtomicBool::new(false),
        }
    }
}

impl Transport for Watched<'_> {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        if matches!(
            Endpoint::of(&request),
            Endpoint::Create | Endpoint::AddDevice
        ) && self.store.kept().is_none()
        {
            self.asked_unstored.store(true, Ordering::SeqCst);
        }
        self.server.send(request).await
    }
}

/// One device's library, holding `titles`, synced with nothing yet.
struct Shelf<H: Hooks = ()> {
    dir: PathBuf,
    library: Library<H>,
    store: Store,
}

impl<H: Hooks> Shelf<H> {
    async fn conn(&self) -> SqliteConnection {
        options(&self.dir.join("library.db"))
            .connect()
            .await
            .unwrap()
    }

    async fn installed(&self) -> Installed {
        let mut conn = self.conn().await;
        self.library
            .replica()
            .installed_state(&mut conn)
            .await
            .unwrap()
    }

    async fn count_tables(&self, like: &str) -> i64 {
        let mut conn = self.conn().await;
        sqlx::query_scalar(
            "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name LIKE ?",
        )
        .bind(like)
        .fetch_one(&mut conn)
        .await
        .unwrap()
    }

    async fn titles(&self) -> Vec<String> {
        let mut conn = self.conn().await;
        sqlx::query_scalar("SELECT title FROM books ORDER BY title")
            .fetch_all(&mut conn)
            .await
            .unwrap()
    }

    async fn create(&self, server: &TestServer) -> Result<Identity, MembershipError> {
        self.library
            .create(server, SERVER, &self.store, None, || server.time())
            .await
    }

    async fn join(&self, server: &TestServer, code: &str) -> Result<Identity, MembershipError> {
        self.library
            .join(server, SERVER, &self.store, code, || server.time())
            .await
    }

    async fn sync(&self, server: &TestServer) -> Result<(), SyncError> {
        let credentials = self.store.kept().expect("an identity").credentials;
        self.library
            .sync(server, &credentials, || server.time(), &mut ())
            .await
            .map(drop)
    }
}

async fn shelf_with<H: Hooks>(name: &str, titles: &[&str], hooks: H) -> Shelf<H> {
    shelf_of(name, titles, hooks, registry()).await
}

async fn shelf_of<H: Hooks>(name: &str, titles: &[&str], hooks: H, registry: Registry) -> Shelf<H> {
    let dir = scratch(name);
    let database = dir.join("library.db");
    let mut conn = options(&database).connect().await.unwrap();
    for sql in SCHEMA {
        sqlx::query(sql).execute(&mut conn).await.unwrap();
    }
    for title in titles {
        sqlx::query("INSERT INTO books (title) VALUES (?)")
            .bind(title)
            .execute(&mut conn)
            .await
            .unwrap();
    }
    conn.close().await.unwrap();
    let mut config = Config::new(options(&database), registry);
    config.state_dir = Some(dir.clone());
    let library = Library::open(config, hooks, &()).await.unwrap().library;
    Shelf {
        dir,
        library,
        store: Store::default(),
    }
}

async fn shelf(name: &str, titles: &[&str]) -> Shelf {
    shelf_with(name, titles, ()).await
}

fn library_of(identity: &Identity) -> fongo_sync_client::protocol::LibraryId {
    identity.credentials.library_id()
}

/// The credentials are stored before the server is asked, and a create whose answer was lost is
/// repeated with them, registering nothing twice; then the library syncs.
#[tokio::test]
async fn a_create_stores_the_credentials_first_and_a_lost_answer_is_repeated() {
    let server = TestServer::new();
    let shelf = shelf("create-lost", &["Middlemarch"]).await;
    let watched = Watched::new(&server, &shelf.store);
    server.reset_after(Endpoint::Create, 1);
    let lost = shelf
        .library
        .create(&watched, SERVER, &shelf.store, None, || server.time())
        .await;
    assert!(matches!(lost, Err(MembershipError::Client(_))), "{lost:?}");
    let stored = shelf.store.kept().unwrap();
    assert_eq!(
        (stored.purpose, stored.registration),
        (Purpose::Create, Registration::Pending)
    );
    assert_eq!(server.libraries(), [library_of(&stored)]);
    assert_eq!(shelf.installed().await, Installed::Absent);

    let created = shelf
        .library
        .create(&watched, SERVER, &shelf.store, None, || server.time())
        .await
        .unwrap();
    assert!(!watched.asked_unstored.load(Ordering::SeqCst));
    assert_eq!(library_of(&created), library_of(&stored));
    assert_eq!(created.registration, Registration::Member);
    assert_eq!(
        shelf.store.kept().unwrap().registration,
        Registration::Member
    );
    assert_eq!(server.libraries().len(), 1);
    assert_eq!(server.devices(), 1);
    assert_eq!(
        library_of(&shelf.store.kept().unwrap()),
        library_of(&stored)
    );
    assert_ne!(shelf.installed().await, Installed::Absent);
    shelf.sync(&server).await.unwrap();
    assert!(server.log_len() > 0, "Middlemarch was sent");
}

/// Each app opens its own database and reads its identity from disk. The first
/// loses the reply to its write and exits before the second comes back online.
#[tokio::test]
async fn two_apps_recover_a_lost_append_over_http_after_reopening() {
    recover_lost_append(OfflineEdit::None).await;
}

#[tokio::test]
async fn two_apps_recover_edits_made_before_retrying_a_lost_append() {
    recover_lost_append(OfflineEdit::Rename).await;
    recover_lost_append(OfflineEdit::Replace).await;
}

enum OfflineEdit {
    None,
    Rename,
    Replace,
}

async fn recover_lost_append(edit: OfflineEdit) {
    use fongo_sync_client::sqlite::core::Value;

    let server = TestServer::new();
    let listener = server.serve().unwrap();
    let url = listener.url();
    let transport = || HttpTransport::new(Origin::parse(&url).unwrap()).unwrap();
    let now = || server.time();
    let mut first = shelf("http-first", &[]).await;
    let second = shelf("http-second", &[]).await;
    let a = IdentityFile::new(&first.dir);
    let b = IdentityFile::new(&second.dir);
    let created = first
        .library
        .create(&transport(), &url, &a, None, now)
        .await
        .unwrap();
    let code = created.credentials.recovery_code();
    second
        .library
        .join(&transport(), &url, &b, &code, now)
        .await
        .unwrap();

    // Both apps insert while disconnected, using the same local primary key.
    for (device, title) in [(&first, "Romola"), (&second, "Middlemarch")] {
        sqlx::query("INSERT INTO books (id, title) VALUES (1, ?)")
            .bind(title)
            .execute(&mut device.conn().await)
            .await
            .unwrap();
    }
    let before = server.log_len();
    server.reset_after(Endpoint::Append, 1);
    let lost = first
        .library
        .sync_stored(&transport(), &a, now, &mut ())
        .await;
    assert!(
        matches!(
            lost,
            Err(SyncError::Client(fongo_sync_client::Error::Transport(_)))
        ),
        "{lost:?}"
    );
    assert!(server.log_len() > before);
    drop(first.library);
    drop(a);

    second
        .library
        .sync_stored(&transport(), &b, now, &mut ())
        .await
        .unwrap();
    let expected = ["Middlemarch", "Romola"];
    assert_eq!(second.titles().await, expected);
    // While the first app is closed, the second adds a note to the
    // accepted book. Its local book ID differs from the first app's.
    if !matches!(edit, OfflineEdit::None) {
        let inserted = sqlx::query(
            "INSERT INTO notes (id, book_id, body) SELECT 1, id, 'remote' FROM books WHERE title = 'Romola'",
        )
        .execute(&mut second.conn().await)
        .await
        .unwrap();
        assert_eq!(inserted.rows_affected(), 1);
        second
            .library
            .sync_stored(&transport(), &b, now, &mut ())
            .await
            .unwrap();
    }
    let accepted = server.log_len();
    let appends = server.count(Endpoint::Append);
    let keys = created.credentials.library();
    let prior = server.changes(keys);
    let original = prior
        .iter()
        .find(|c| c.field == "title" && c.value == Value::Text("Romola".into()))
        .unwrap();

    let mut config = Config::new(options(&first.dir.join("library.db")), registry());
    config.state_dir = Some(first.dir.clone());
    first.library = Library::open(config, (), &()).await.unwrap().library;
    let a = IdentityFile::new(&first.dir);
    // Edit while still offline. Reading our accepted envelope back
    // must acknowledge only the earlier write, even if its row ID
    // has since been reused for a different book.
    let mut db = first.conn().await;
    let requests = server.requests();
    let expected = match edit {
        OfflineEdit::None => expected,
        OfflineEdit::Rename => {
            sqlx::query("UPDATE books SET title = 'Silas Marner' WHERE id = 1")
                .execute(&mut db)
                .await
                .unwrap();
            ["Middlemarch", "Silas Marner"]
        }
        OfflineEdit::Replace => {
            sqlx::query("DELETE FROM books WHERE id = 1")
                .execute(&mut db)
                .await
                .unwrap();
            sqlx::query("INSERT INTO books (id, title) VALUES (1, 'Silas Marner')")
                .execute(&mut db)
                .await
                .unwrap();
            ["Middlemarch", "Silas Marner"]
        }
    };
    if !matches!(edit, OfflineEdit::None) {
        // Same note ID on both devices. Only a rename should bring
        // both notes together under the same parent.
        sqlx::query("INSERT INTO notes (id, book_id, body) VALUES (1, 1, 'local')")
            .execute(&mut db)
            .await
            .unwrap();
    }
    db.close().await.unwrap();
    assert_eq!(server.requests(), requests);
    for (device, store) in [(&first, &a), (&second, &b), (&first, &a)] {
        device
            .library
            .sync_stored(&transport(), store, now, &mut ())
            .await
            .unwrap();
        assert_eq!(device.titles().await, expected);
        let notes: Vec<(String, String)> = sqlx::query_as(
            "SELECT body, title FROM notes LEFT JOIN books ON books.id = notes.book_id ORDER BY body",
        )
        .fetch_all(&mut device.conn().await)
        .await
        .unwrap();
        let bodies: &[&str] = match edit {
            OfflineEdit::None => &[],
            OfflineEdit::Rename => &["local", "remote"],
            OfflineEdit::Replace => &["local"],
        };
        assert_eq!(
            notes,
            bodies
                .iter()
                .map(|body| (body.to_string(), "Silas Marner".to_owned()))
                .collect::<Vec<_>>()
        );
    }
    let extra = usize::from(!matches!(edit, OfflineEdit::None));
    assert_eq!(server.log_len(), accepted + extra);
    assert_eq!(server.count(Endpoint::Append), appends + extra);
    assert!(server.sealed_twice(keys).is_empty());
    let log = server.changes(keys);
    let revisions: Vec<_> = log[prior.len()..]
        .iter()
        .filter(|c| c.field == "title")
        .collect();
    assert_eq!(revisions.len(), extra);
    if let Some(revision) = revisions.first() {
        let owners = |changes: &[Change]| {
            changes
                .iter()
                .filter(|c| c.collection == "notes" && c.field == "book_id")
                .map(|c| c.value.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(owners(&prior), [Value::Ref(original.gid)]);
        assert_eq!(owners(&log[prior.len()..]), [Value::Ref(revision.gid)]);
        assert_eq!(revision.value, Value::Text("Silas Marner".into()));
        assert_eq!(
            revision.gid == original.gid,
            matches!(edit, OfflineEdit::Rename)
        );
    }
    assert!(
        first
            .library
            .replica()
            .undelivered(&mut first.conn().await)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(server.devices(), 2);
}

/// A partial second page must leave the first page committed and the
/// receiver's disconnected edit available for the next sync.
#[tokio::test]
async fn two_apps_recover_a_truncated_second_page_over_http() {
    let server = TestServer::new();
    server.page_batches(1);
    let listener = server.serve().unwrap();
    let url = listener.url();
    let http = || HttpTransport::new(Origin::parse(&url).unwrap()).unwrap();
    let now = || server.time();
    let first = shelf("page-source", &[]).await;
    let mut second = shelf("page-target", &[]).await;
    let a = IdentityFile::new(&first.dir);
    let b = IdentityFile::new(&second.dir);
    let created = first
        .library
        .create(&http(), &url, &a, None, now)
        .await
        .unwrap();
    let library = library_of(&created);
    second
        .library
        .join(&http(), &url, &b, &created.credentials.recovery_code(), now)
        .await
        .unwrap();
    for title in ["Middlemarch", "Romola"] {
        sqlx::query("INSERT INTO books (title) VALUES (?)")
            .bind(title)
            .execute(&mut first.conn().await)
            .await
            .unwrap();
        first
            .library
            .sync_stored(&http(), &a, now, &mut ())
            .await
            .unwrap();
    }
    assert_eq!(server.log_len(), 2);
    sqlx::query("INSERT INTO books (title) VALUES ('Silas Marner')")
        .execute(&mut second.conn().await)
        .await
        .unwrap();
    server.cut_http_body(Endpoint::Read, 2, 17);
    let result = second.library.sync_stored(&http(), &b, now, &mut ()).await;
    let Err(SyncError::Client(fongo_sync_client::Error::Transport(error))) = result else {
        panic!("expected a truncated page: {result:?}");
    };
    assert_eq!(
        error
            .into_inner()
            .downcast_ref::<fongo_sync_http::Failure>(),
        Some(&fongo_sync_http::Failure::Body)
    );
    assert_eq!(second.titles().await, ["Middlemarch", "Silas Marner"]);
    assert_eq!(
        fongo_sync_client::cursor(&mut second.conn().await, library)
            .await
            .unwrap(),
        1
    );
    drop(second.library);
    drop(b);
    let mut config = Config::new(options(&second.dir.join("library.db")), registry());
    config.state_dir = Some(second.dir.clone());
    second.library = Library::open(config, (), &()).await.unwrap().library;
    let b = IdentityFile::new(&second.dir);
    for (device, store) in [(&second, &b), (&first, &a), (&second, &b)] {
        device
            .library
            .sync_stored(&http(), store, now, &mut ())
            .await
            .unwrap();
        assert_eq!(
            device.titles().await,
            ["Middlemarch", "Romola", "Silas Marner"]
        );
    }
    assert_eq!(server.log_len(), 3);
    assert_eq!(
        fongo_sync_client::cursor(&mut second.conn().await, library)
            .await
            .unwrap(),
        3
    );
}

/// A page of the log longer than the transport reads, from a server that states no limit on a
/// page's bytes, is asked for again with fewer envelopes. One envelope longer than that by itself
/// still fails the sync, saying so.
#[tokio::test]
async fn a_page_larger_than_the_transport_reads_is_asked_for_again_smaller() {
    let server = TestServer::new();
    let listener = server.serve().unwrap();
    let url = listener.url();
    let http = |page_limit| {
        let settings = fongo_sync_http::Settings {
            page_limit,
            ..Default::default()
        };
        HttpTransport::with_settings(Origin::parse(&url).unwrap(), &settings).unwrap()
    };
    let now = || server.time();
    let first = shelf("large-source", &[]).await;
    let second = shelf("large-target", &[]).await;
    let a = IdentityFile::new(&first.dir);
    let b = IdentityFile::new(&second.dir);
    let whole = http(fongo_sync_http::PAGE_LIMIT);
    let created = first
        .library
        .create(&whole, &url, &a, None, now)
        .await
        .unwrap();
    let code = created.credentials.recovery_code();
    second
        .library
        .join(&whole, &url, &b, &code, now)
        .await
        .unwrap();
    let mut titles = Vec::new();
    for n in 0..8 {
        // Text that compresses little: some 1.5 KB of an envelope.
        titles.push(
            (0..200u64)
                .map(|i| {
                    format!(
                        "{:016x}",
                        (n as u64 * 200 + i + 1).wrapping_mul(0x9e3779b97f4a7c15)
                    )
                })
                .collect::<String>(),
        );
        sqlx::query("INSERT INTO books (title) VALUES (?)")
            .bind(&titles[n])
            .execute(&mut first.conn().await)
            .await
            .unwrap();
        first
            .library
            .sync_stored(&whole, &a, now, &mut ())
            .await
            .unwrap();
    }
    assert_eq!(server.log_len(), 8);

    let result = second
        .library
        .sync_stored(&http(1000), &b, now, &mut ())
        .await;
    let Err(SyncError::Client(fongo_sync_client::Error::Transport(error))) = result else {
        panic!("expected an envelope too large: {result:?}");
    };
    assert_eq!(
        error
            .into_inner()
            .downcast_ref::<fongo_sync_http::Failure>(),
        Some(&fongo_sync_http::Failure::TooLarge)
    );
    let synced = second
        .library
        .sync_stored(&http(6000), &b, now, &mut ())
        .await;
    assert!(synced.is_ok(), "{synced:?}");
    titles.sort();
    assert_eq!(second.titles().await, titles);
}

/// Stop the child without dropping its scheduler, database or sync lock.
/// The second exit is after acceptance but before the client sees the reply.
struct ExitAtAppend {
    http: HttpTransport,
    phase: String,
}

impl Transport for ExitAtAppend {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        let append = Endpoint::of(&request) == Endpoint::Append;
        if append && self.phase == "before" {
            std::process::exit(71);
        }
        let response = self.http.send(request).await?;
        if append && self.phase == "after" {
            assert!((200..300).contains(&response.status));
            std::process::exit(72);
        }
        Ok(response)
    }
}

/// Record each remote note the app saw written. This table belongs to the
/// app and shares the transaction that applies a batch and advances its cursor.
struct ExitAtApply<'a>(&'a str);

impl fongo_sync_client::Apply for ExitAtApply<'_> {
    fn pace(&self) -> fongo_sync_client::Pace {
        fongo_sync_client::Pace {
            apply: 1,
            ..Default::default()
        }
    }

    async fn apply(
        &mut self,
        conn: &mut SqliteConnection,
        replica: &Replica,
        changes: &[Change],
    ) -> Result<Applied, fongo_sync_client::Error> {
        let applied = replica.apply(conn, changes).await?;
        if self.0 == "writing-conflict" && !applied.conflicts.is_empty() {
            // The app saves notices after this callback, in the pull transaction.
            // Exit inside SQLite's write for both insert and conflict retelling.
            conn.lock_handle().await.unwrap().set_update_hook(|change| {
                if change.table == "fongo_app_notices" {
                    std::process::exit(76);
                }
            });
        }
        for row in &applied.touched {
            if row.collection == "notes" && !row.deleted {
                sqlx::query("INSERT INTO received (note_key) VALUES (?)")
                    .bind(&row.key)
                    .execute(&mut *conn)
                    .await
                    .unwrap();
                if self.0 == "applying" {
                    std::process::exit(73);
                }
                if self.0 == "second-apply" {
                    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM received")
                        .fetch_one(&mut *conn)
                        .await
                        .unwrap();
                    if count == 2 {
                        std::process::exit(75);
                    }
                }
            }
        }
        Ok(applied)
    }

    async fn caught_up(
        &mut self,
        conn: &mut SqliteConnection,
        _: &Replica,
    ) -> Result<Option<Applied>, fongo_sync_client::Error> {
        if self.0 == "committed" {
            // This next transaction must roll back independently.
            sqlx::query("INSERT INTO received (note_key) VALUES ('unfinished')")
                .execute(conn)
                .await
                .unwrap();
            std::process::exit(74);
        }
        Ok(None)
    }
}

/// Stop immediately before SQLite commits the transaction that drained the
/// outbox, whether the acknowledgement came from a reply or a later pull.
struct ExitAtAck(bool);

impl Hooks for ExitAtAck {
    async fn before(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
        if self.0 {
            let deleted = Arc::new(AtomicBool::new(false));
            let flag = deleted.clone();
            let mut handle = conn.lock_handle().await?;
            handle.set_update_hook(move |change| {
                if change.table == "fongo_outbox"
                    && matches!(change.operation, sqlx::sqlite::SqliteOperation::Delete)
                {
                    flag.store(true, Ordering::Relaxed);
                }
            });
            handle.set_commit_hook(move || {
                if deleted.load(Ordering::Relaxed) {
                    std::process::exit(77);
                }
                true
            });
        }
        Ok(())
    }
}

async fn pending_upload(dir: &Path, identity: &Identity) -> (u64, Vec<Change>, Vec<u8>) {
    let mut conn = options(&dir.join("library.db")).connect().await.unwrap();
    let cursor = fongo_sync_client::cursor(&mut conn, library_of(identity))
        .await
        .unwrap();
    let outbox = Replica::new(registry())
        .outbox(&mut conn, u32::MAX)
        .await
        .unwrap();
    assert!(!outbox.changes.is_empty());
    let (through, envelope): (i64, Vec<u8>) =
        sqlx::query_as("SELECT sending_through, sending_envelope FROM fongo_client_state")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(through, outbox.through);
    assert!(!envelope.is_empty());
    conn.close().await.unwrap();
    (cursor, outbox.changes, envelope)
}

/// One cold start of one device. Only the directory, loopback address,
/// clock and fault point cross processes. The app loads its identity from disk.
async fn sync_child(dir: PathBuf) {
    use fongo_sync_app::{Due, IfDue, SchedulePolicy, Scheduler};
    use std::time::{SystemTime, UNIX_EPOCH};

    let addr: std::net::SocketAddr = std::env::var("FONGO_HTTP_ADDR").unwrap().parse().unwrap();
    assert!(addr.ip().is_loopback());
    let url = format!("http://{addr}");
    let store = IdentityFile::new(&dir);
    let own = store.peek().await.unwrap().unwrap();
    assert_eq!(own.server, url);
    let phase = std::env::var("FONGO_HTTP_PHASE").unwrap();
    let start: i64 = std::env::var("FONGO_HTTP_START").unwrap().parse().unwrap();
    let retry = start + i64::try_from(SchedulePolicy::default().first_backoff.as_millis()).unwrap();
    let at = match phase.as_str() {
        "early" => retry - 1,
        "retry" => retry,
        _ => start,
    };
    let scheduler = Scheduler::new(&dir, own.library, "1.0").with_clock(move || at);
    let mut config = Config::new(options(&dir.join("library.db")), registry());
    config.state_dir = Some(dir);
    let opened = Library::open(config, ExitAtAck(phase == "ack"), &())
        .await
        .unwrap();
    assert!(opened.problem.is_none(), "{:?}", opened.problem);
    let library = opened.library;
    let mut conn = library.connect().await.unwrap();
    if phase == "early" {
        // Even a fresh notification must respect the persisted backoff.
        scheduler.notified();
    }
    let schedule = scheduler
        .schedule(&mut conn, library.replica())
        .await
        .unwrap()
        .unwrap();
    if matches!(phase.as_str(), "early" | "retry") {
        assert_eq!(schedule.why, Some(Due::Retry));
        assert_eq!(schedule.next_at, Some(retry));
    } else {
        assert_eq!(schedule.why, Some(Due::Open));
    }
    let transport = ExitAtAppend {
        http: HttpTransport::new(Origin::parse(&url).unwrap()).unwrap(),
        phase,
    };
    let now = || {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
    };
    let result = library
        .sync_stored_if_due(
            &scheduler,
            &transport,
            &store,
            now,
            &mut ExitAtApply(&transport.phase),
        )
        .await;
    match transport.phase.as_str() {
        "lost" => {
            assert!(
                matches!(
                    result,
                    Err(SyncError::Client(fongo_sync_client::Error::Transport(_)))
                ),
                "{result:?}"
            );
            return;
        }
        "early" => {
            assert!(
                matches!(result.unwrap(), IfDue::NotDue { next_at: Some(t), why: Due::Retry } if t == retry)
            );
            return;
        }
        _ => assert!(matches!(result.unwrap(), IfDue::Ran(_))),
    }
    assert!(
        library
            .replica()
            .undelivered(&mut conn)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn two_apps_recover_across_process_exits_over_http() {
    if let Some(dir) = std::env::var_os("FONGO_HTTP_CHILD_DIR") {
        return sync_child(dir.into()).await;
    }

    for journal in ["delete", "wal"] {
        recover_across_exits(journal).await;
    }
}

async fn recover_across_exits(journal: &str) {
    let server = TestServer::new();
    server.page_batches(1);
    let listener = server.serve().unwrap();
    let url = listener.url();
    let http = HttpTransport::new(Origin::parse(&url).unwrap()).unwrap();
    let now = || server.time();
    let first = shelf("http-exit-a", &["Middlemarch"]).await;
    let second = shelf("http-exit-b", &[]).await;
    for device in [&first, &second] {
        let mut conn = device.conn().await;
        let mode: String =
            sqlx::query_scalar(AssertSqlSafe(format!("PRAGMA journal_mode = {journal}")))
                .fetch_one(&mut conn)
                .await
                .unwrap();
        assert_eq!(mode, journal);
        conn.close().await.unwrap();
    }
    let a = IdentityFile::new(&first.dir);
    let b = IdentityFile::new(&second.dir);
    let created = first
        .library
        .create(&http, &url, &a, None, now)
        .await
        .unwrap();
    let code = created.credentials.recovery_code();
    second
        .library
        .join(&http, &url, &b, &code, now)
        .await
        .unwrap();
    for (device, store) in [(&first, &a), (&second, &b)] {
        device
            .library
            .sync_stored(&http, store, now, &mut ())
            .await
            .unwrap();
        assert_eq!(device.titles().await, ["Middlemarch"]);
    }

    // Leave a separate page for the receiver to commit before the repeated entry.
    let baseline = server.log_len();
    sqlx::query("INSERT INTO notes (id, body, book_id) SELECT 2, 'chapter zero', id FROM books")
        .execute(&mut first.conn().await)
        .await
        .unwrap();
    first
        .library
        .sync_stored(&http, &a, now, &mut ())
        .await
        .unwrap();
    let initial = server.log_len();
    assert!(initial > baseline);

    // Offline inserts collide on the local key and refer to the same synced owner.
    let offline = server.requests();
    for (device, body) in [(&first, "chapter one"), (&second, "chapter two")] {
        sqlx::query("CREATE TABLE received (note_key TEXT NOT NULL)")
            .execute(&mut device.conn().await)
            .await
            .unwrap();
        sqlx::query("INSERT INTO notes (id, body, book_id) SELECT 1, ?, id FROM books")
            .bind(body)
            .execute(&mut device.conn().await)
            .await
            .unwrap();
        device.library.settle().await.unwrap();
    }
    assert_eq!(server.requests(), offline);
    let dirs = [first.dir, second.dir];
    drop((first.library, second.library, a, b, http));
    // Only the scheduler uses this clock. Keep HTTP and SQLite on real time.
    let start = (server.time() * 1_000).to_string();
    let run = |dir: &Path, phase: &str, expected: i32| {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "two_apps_recover_across_process_exits_over_http",
                "--nocapture",
            ])
            .env("FONGO_HTTP_CHILD_DIR", dir)
            .env("FONGO_HTTP_ADDR", listener.addr().to_string())
            .env("FONGO_HTTP_PHASE", phase)
            .env("FONGO_HTTP_START", &start)
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(expected),
            "{phase}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    run(&dirs[0], "before", 71);
    assert_eq!(server.log_len(), initial);
    let pending = pending_upload(&dirs[0], &created).await;
    run(&dirs[0], "after", 72);
    assert!(server.log_len() > initial);
    let landed = server.log_len();
    let appends = server.count(Endpoint::Append);
    run(&dirs[0], "ack", 77);
    assert_eq!(pending_upload(&dirs[0], &created).await, pending);
    assert_eq!(server.count(Endpoint::Append), appends);
    assert_eq!(server.log_len(), landed);
    // The protocol permits the server to keep a repeated envelope.
    server.repeat_last(1);
    let accepted = server.log_len();
    // Crash on both sides of the receive commit. The local edit must
    // stay queued until the next start, even once both remote edits are durable.
    for (phase, code, cursor, rows, receipts) in [
        ("applying", 73, baseline, 1, 0),
        ("second-apply", 75, initial, 2, 1),
        ("committed", 74, accepted, 3, 2),
    ] {
        run(&dirs[1], phase, code);
        let mut conn = options(&dirs[1].join("library.db"))
            .connect()
            .await
            .unwrap();
        let mode: String = sqlx::query_scalar("PRAGMA journal_mode")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert_eq!(mode, journal, "{phase}");
        let saved = fongo_sync_client::cursor(&mut conn, library_of(&created))
            .await
            .unwrap();
        assert_eq!(saved, cursor as u64, "{phase}");
        let counts: (i64, i64) =
            sqlx::query_as("SELECT (SELECT count(*) FROM notes), (SELECT count(*) FROM received)")
                .fetch_one(&mut conn)
                .await
                .unwrap();
        assert_eq!(counts, (rows, receipts), "{phase}");
        assert!(
            Replica::new(registry())
                .undelivered(&mut conn)
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(server.log_len(), accepted);
        conn.close().await.unwrap();
    }
    run(&dirs[1], "before", 71);
    let pending = pending_upload(&dirs[1], &created).await;
    assert_eq!(pending.0, accepted as u64);
    run(&dirs[1], "ack", 77);
    let both = server.log_len();
    assert!(both > accepted);
    assert_eq!(pending_upload(&dirs[1], &created).await, pending);
    let appends = server.count(Endpoint::Append);
    run(&dirs[1], "sync", 0);
    assert_eq!(server.count(Endpoint::Append), appends);
    for (dir, remote) in dirs
        .iter()
        .zip([&["chapter two"][..], &["chapter one", "chapter zero"]])
    {
        run(dir, "sync", 0);
        let mut conn = options(&dir.join("library.db")).connect().await.unwrap();
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT title, body FROM notes LEFT JOIN books ON books.id = notes.book_id ORDER BY body"
        )
        .fetch_all(&mut conn)
        .await
        .unwrap();
        assert_eq!(
            rows,
            [
                ("Middlemarch".to_owned(), "chapter one".to_owned()),
                ("Middlemarch".to_owned(), "chapter two".to_owned()),
                ("Middlemarch".to_owned(), "chapter zero".to_owned()),
            ]
        );
        let receipts: Vec<String> = sqlx::query_scalar(
            "SELECT body FROM received LEFT JOIN notes ON note_key = json_array(notes.id) ORDER BY body",
        )
        .fetch_all(&mut conn)
        .await
        .unwrap();
        assert_eq!(receipts, remote);
        let books: i64 = sqlx::query_scalar("SELECT count(*) FROM books")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert_eq!(books, 1);
    }
    assert_eq!(server.count(Endpoint::Append), appends);
    assert_eq!(server.log_len(), both);
    assert_eq!(server.devices(), 2);
    recover_later_edit(&dirs, &server, &created, run).await;
    recover_title_conflicts(&dirs, &server, run).await;
}

async fn reopen_books(dir: &Path) -> Library<()> {
    let mut config = Config::new(options(&dir.join("library.db")), registry());
    config.state_dir = Some(dir.to_owned());
    let opened = Library::open(config, (), &()).await.unwrap();
    assert!(opened.problem.is_none(), "{:?}", opened.problem);
    opened.library
}

async fn title_conflict(library: &Library<()>) -> Notice {
    let mut notices = library.notices().await.unwrap();
    notices.retain(|n| matches!(n.told, Told::Conflict { .. }));
    assert_eq!(notices.len(), 1, "{notices:?}");
    let notice = notices.pop().unwrap();
    assert!(
        matches!(&notice.told, Told::Conflict { collection, field, key: Some(_), .. }
        if collection == "books" && field == "title")
    );
    notice
}

/// Inspect the receiving app before it can retry its pending upload.
async fn interrupted_title(dir: &Path, cursor: usize) -> (String, Vec<Notice>) {
    let library = reopen_books(dir).await;
    let id = IdentityFile::new(dir)
        .peek()
        .await
        .unwrap()
        .unwrap()
        .library;
    let mut conn = library.connect().await.unwrap();
    assert_eq!(
        fongo_sync_client::cursor(&mut conn, id).await.unwrap(),
        cursor as u64
    );
    assert!(
        library
            .replica()
            .undelivered(&mut conn)
            .await
            .unwrap()
            .is_some()
    );
    let title = sqlx::query_scalar("SELECT title FROM books")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    let mut notices = library.notices().await.unwrap();
    notices.retain(|n| matches!(n.told, Told::Conflict { .. }));
    (title, notices)
}

/// Exit during notice storage, after the pull commits and after the upload
/// lands. Each pair of edits must leave exactly one durable telling.
async fn recover_title_conflicts(
    dirs: &[PathBuf; 2],
    server: &TestServer,
    run: impl Fn(&Path, &str, i32),
) {
    let mut previous: Option<fongo_sync_app::Shown> = None;
    for titles in [["Romola", "Silas Marner"], ["Adam Bede", "Felix Holt"]] {
        let baseline = server.log_len();
        // Reverse the edit order on the second round, keeping upload order fixed.
        let order = if previous.is_none() { [0, 1] } else { [1, 0] };
        for index in order {
            let (dir, title) = (&dirs[index], titles[index]);
            let mut conn = options(&dir.join("library.db")).connect().await.unwrap();
            sqlx::query("UPDATE books SET title = ?")
                .bind(title)
                .execute(&mut conn)
                .await
                .unwrap();
            conn.close().await.unwrap();
        }
        run(&dirs[0], "sync", 0);
        let before = server.log_len();
        assert!(before > baseline);
        let original = interrupted_title(&dirs[1], baseline).await;
        assert_eq!(original.0, titles[1]);
        run(&dirs[1], "writing-conflict", 76);
        assert_eq!(interrupted_title(&dirs[1], baseline).await, original);
        assert_eq!(server.log_len(), before);

        run(&dirs[1], "committed", 74);
        let (committed_title, committed_notices) = interrupted_title(&dirs[1], before).await;
        assert_eq!(server.log_len(), before);
        run(&dirs[1], "after", 72);
        let accepted = server.log_len();
        assert!(accepted > before);
        let appends = server.count(Endpoint::Append);
        let requests = server.requests();
        let library = reopen_books(&dirs[1]).await;
        let mut notice = title_conflict(&library).await;
        assert_eq!(committed_notices.as_slice(), std::slice::from_ref(&notice));
        assert!(!notice.seen);
        if let Some(old) = previous {
            // The user responds to the first dialog after the next conflict.
            assert_eq!(notice.id, old.id);
            assert!(notice.rev > old.rev);
            library.mark_seen(&[old]).await.unwrap();
            assert_eq!(title_conflict(&library).await, notice);
            library.mark_seen(&[notice.shown()]).await.unwrap();
            notice.seen = true;
        }
        previous = Some(notice.shown());
        drop(library);
        assert_eq!(server.requests(), requests);

        run(&dirs[1], "sync", 0);
        run(&dirs[0], "sync", 0);
        assert_eq!(server.log_len(), accepted);
        assert_eq!(server.count(Endpoint::Append), appends);
        let winner = if matches!(
            notice.told,
            Told::Conflict {
                remote_won: true,
                ..
            }
        ) {
            titles[0]
        } else {
            titles[1]
        };
        assert_eq!(committed_title, winner);
        for dir in dirs {
            let mut conn = options(&dir.join("library.db")).connect().await.unwrap();
            let books: Vec<String> = sqlx::query_scalar("SELECT title FROM books")
                .fetch_all(&mut conn)
                .await
                .unwrap();
            assert_eq!(books, [winner]);
        }
        assert_eq!(title_conflict(&reopen_books(&dirs[1]).await).await, notice);
    }
}

/// A user edits the same field offline after the server accepts the first
/// title. Reading back that upload must acknowledge only the older change.
async fn recover_later_edit(
    dirs: &[PathBuf; 2],
    server: &TestServer,
    identity: &Identity,
    run: impl Fn(&Path, &str, i32),
) {
    use fongo_sync_client::sqlite::core::Value;

    let [writer, reader] = dirs;
    let start = server.log_len();
    let appends = server.count(Endpoint::Append);
    let library = reopen_books(writer).await;
    let mut conn = library.connect().await.unwrap();
    sqlx::query("UPDATE books SET title = 'The Mill'")
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    run(writer, "after", 72);
    let (cursor, first, _) = pending_upload(writer, identity).await;
    assert_eq!(cursor, start as u64);
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].value, Value::Text("The Mill".into()));
    assert_eq!(server.log_len(), start + 1);
    run(reader, "sync", 0);

    let requests = server.requests();
    let mut conn = library.connect().await.unwrap();
    sqlx::query("UPDATE books SET title = 'The Mill on the Floss'")
        .execute(&mut conn)
        .await
        .unwrap();
    library.settle().await.unwrap();
    let queued = library.replica().outbox(&mut conn, u32::MAX).await.unwrap();
    conn.close().await.unwrap();
    assert_eq!(server.requests(), requests);
    assert_eq!(queued.changes.len(), 2);
    assert_eq!(queued.changes[0], first[0]);
    let later = &queued.changes[1];
    assert_eq!(later.gid, first[0].gid);
    assert_eq!(later.field, "title");
    assert_eq!(later.value, Value::Text("The Mill on the Floss".into()));

    // Stop after committing the old acknowledgement but before the new request.
    run(writer, "before", 71);
    let (cursor, remaining, _) = pending_upload(writer, identity).await;
    assert_eq!(cursor, (start + 1) as u64);
    assert_eq!(remaining, queued.changes[1..]);
    assert_eq!(server.count(Endpoint::Append), appends + 1);
    // The second upload lands but the connection closes before the reply.
    // Each retry check starts a new process with only the saved state.
    server.reset_after(Endpoint::Append, 1);
    run(writer, "lost", 0);
    assert_eq!(server.log_len(), start + 2);
    let pending = pending_upload(writer, identity).await;
    assert_eq!(pending.1, remaining);
    let requests = server.requests();
    run(writer, "early", 0);
    assert_eq!(server.requests(), requests);
    assert_eq!(pending_upload(writer, identity).await, pending);
    run(writer, "retry", 0);
    run(reader, "sync", 0);
    assert_eq!(server.log_len(), start + 2);
    assert_eq!(server.count(Endpoint::Append), appends + 2);
    for dir in dirs {
        let library = reopen_books(dir).await;
        let mut conn = library.connect().await.unwrap();
        let titles: Vec<String> = sqlx::query_scalar("SELECT title FROM books")
            .fetch_all(&mut conn)
            .await
            .unwrap();
        assert_eq!(titles, ["The Mill on the Floss"]);
        assert!(
            library
                .notices()
                .await
                .unwrap()
                .iter()
                .all(|n| !matches!(n.told, Told::Conflict { .. }))
        );
    }
}

/// A join keeps the rows here and sends them, brings in the library's, and is repeated with the
/// same credentials when its answer was lost.
#[tokio::test]
async fn a_join_adopts_the_rows_here_and_a_lost_answer_is_repeated() {
    let server = TestServer::new();
    let first = shelf("join-first", &["Middlemarch"]).await;
    let code = first
        .create(&server)
        .await
        .unwrap()
        .credentials
        .recovery_code();
    first.sync(&server).await.unwrap();

    let second = shelf("join-second", &["Romola"]).await;
    let watched = Watched::new(&server, &second.store);
    server.reset_after(Endpoint::AddDevice, 1);
    let lost = second
        .library
        .join(&watched, SERVER, &second.store, &code, || server.time())
        .await;
    assert!(matches!(lost, Err(MembershipError::Client(_))), "{lost:?}");
    let stored = second.store.kept().unwrap();
    assert_eq!(stored.purpose, Purpose::Join);
    let joined = second
        .library
        .join(&watched, SERVER, &second.store, &code, || server.time())
        .await
        .unwrap();
    assert!(!watched.asked_unstored.load(Ordering::SeqCst));
    assert_eq!(
        joined.credentials.device().verifying_key(),
        stored.credentials.device().verifying_key()
    );
    assert_eq!(server.devices(), 2);

    second.sync(&server).await.unwrap();
    first.sync(&server).await.unwrap();
    assert_eq!(first.titles().await, ["Middlemarch", "Romola"]);
    assert_eq!(second.titles().await, ["Middlemarch", "Romola"]);
}

/// Two devices of one library that both hold "Adam Bede", "Middlemarch" and "Romola", the second
/// then removed by the first. The removed one edits all the same, as does the other.
async fn removed_with_edits(server: &TestServer, name: &str) -> (Shelf, Shelf) {
    server.offer_removal(true);
    let a = shelf(
        &format!("{name}-a"),
        &["Adam Bede", "Middlemarch", "Romola"],
    )
    .await;
    let b = shelf(&format!("{name}-b"), &[]).await;
    let created = a.create(server).await.unwrap();
    a.sync(server).await.unwrap();
    let joined = b
        .join(server, &created.credentials.recovery_code())
        .await
        .unwrap();
    b.sync(server).await.unwrap();
    assert_eq!(b.titles().await, ["Adam Bede", "Middlemarch", "Romola"]);
    fongo_sync_client::remove_device(
        server,
        &created.credentials,
        joined.credentials.device_id(),
        || server.time(),
    )
    .await
    .unwrap();
    for (shelf, edits) in [
        (
            &b,
            &[
                "INSERT INTO books (title) VALUES ('Felix Holt')",
                "UPDATE books SET title = 'Middlemarch, 1871' WHERE title = 'Middlemarch'",
                "DELETE FROM books WHERE title = 'Adam Bede'",
            ][..],
        ),
        (&a, &["INSERT INTO books (title) VALUES ('Silas Marner')"]),
    ] {
        let mut conn = shelf.conn().await;
        for sql in edits {
            sqlx::query(*sql).execute(&mut conn).await.unwrap();
        }
    }
    let refused = b.sync(server).await.unwrap_err();
    assert!(
        matches!(&refused, SyncError::Client(e)
            if e.standing() == Some(fongo_sync_client::Standing::DeviceRemoved)),
        "{refused:?}"
    );
    (a, b)
}

/// Two devices of one library on a server that removes devices, each synced with the other.
async fn two_devices(server: &TestServer, name: &str) -> (Shelf, Shelf) {
    server.offer_removal(true);
    let a = shelf(&format!("{name}-a"), &["Middlemarch"]).await;
    let b = shelf(&format!("{name}-b"), &[]).await;
    let created = a.create(server).await.unwrap();
    a.sync(server).await.unwrap();
    b.join(server, &created.credentials.recovery_code())
        .await
        .unwrap();
    b.sync(server).await.unwrap();
    (a, b)
}

impl Shelf {
    fn device(&self) -> DeviceId {
        self.store.kept().unwrap().credentials.device_id()
    }

    async fn devices(&self, server: &TestServer) -> Result<DeviceList, MembershipError> {
        self.library
            .list_devices(server, &self.store, || server.time())
            .await
    }

    async fn remove(
        &self,
        server: &TestServer,
        device: DeviceId,
    ) -> Result<Removal, MembershipError> {
        self.library
            .remove_device(server, &self.store, device, || server.time())
            .await
    }
}

/// Each device lists both, and which of them it is; a removed one stays in the list as removed,
/// and is refused the list as it is refused a sync.
#[tokio::test]
async fn the_devices_of_a_library_are_listed_through_it() {
    let server = TestServer::new();
    let (a, b) = two_devices(&server, "list").await;
    let (first, second) = (a.device(), b.device());
    let listed = |list: &DeviceList| -> Vec<(DeviceId, bool, bool)> {
        let of = list.devices.iter();
        of.map(|d| (d.id, d.this_device, d.removed)).collect()
    };
    let list = a.devices(&server).await.unwrap();
    assert_eq!(
        listed(&list),
        [(first, true, false), (second, false, false)]
    );
    let list = b.devices(&server).await.unwrap();
    assert_eq!(
        listed(&list),
        [(first, false, false), (second, true, false)]
    );

    a.remove(&server, second).await.unwrap();
    let list = a.devices(&server).await.unwrap();
    assert_eq!(listed(&list), [(first, true, false), (second, false, true)]);
    assert_eq!(list.live().count(), 1);
    let refused = b.devices(&server).await;
    assert!(
        matches!(&refused, Err(MembershipError::Client(e))
            if e.standing() == Some(Standing::DeviceRemoved)),
        "{refused:?}"
    );
}

/// The devices are asked for as the identity stored, of a library that syncs, and beside no other
/// process's sync; where that cannot be, no server is asked.
#[tokio::test]
async fn devices_that_cannot_be_listed_ask_no_server() {
    let server = TestServer::new();
    let a = shelf("list-refused", &["Middlemarch"]).await;
    let got = a.devices(&server).await;
    assert!(matches!(got, Err(MembershipError::Off)), "{got:?}");

    a.create(&server).await.unwrap();
    let requests = server.requests();
    {
        let _lock = SyncLock::take(&a.dir).unwrap();
        let got = a.devices(&server).await;
        assert!(matches!(got, Err(MembershipError::Busy)), "{got:?}");
    }
    a.store.remove().await.unwrap();
    let got = a.devices(&server).await;
    assert!(matches!(got, Err(MembershipError::NoIdentity)), "{got:?}");
    assert_eq!(server.requests(), requests);
}

/// A server that answers for the devices only once it is told to.
struct SlowToList<'a> {
    server: &'a TestServer,
    asked: tokio::sync::Notify,
    answer: tokio::sync::Notify,
}

impl Transport for SlowToList<'_> {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        if Endpoint::of(&request) == Endpoint::Devices {
            self.asked.notify_one();
            self.answer.notified().await;
        }
        self.server.send(request).await
    }
}

/// A settings page that waits for a server slow to list the devices holds up neither this
/// process's syncs nor another's: only the identity it asks as is read under their locks.
#[tokio::test]
async fn a_library_syncs_while_its_devices_are_being_listed() {
    let server = TestServer::new();
    let (a, _b) = two_devices(&server, "list-slow").await;
    let slow = SlowToList {
        server: &server,
        asked: Default::default(),
        answer: Default::default(),
    };
    let listing = a.library.list_devices(&slow, &a.store, || server.time());
    let meanwhile = async {
        slow.asked.notified().await;
        let elsewhere = SyncLock::take(&a.dir).map(drop);
        let synced = tokio::time::timeout(Duration::from_secs(10), a.sync(&server)).await;
        slow.answer.notify_one();
        (elsewhere, synced)
    };
    let (listed, (elsewhere, synced)) = tokio::join!(listing, meanwhile);
    assert!(
        elsewhere.is_ok() && matches!(synced, Ok(Ok(_))),
        "another process's lock: {elsewhere:?}, this one's sync: {synced:?}"
    );
    assert_eq!(listed.unwrap().devices.len(), 2);
}

/// The removed device's next sync is refused, and its application is told by the refusal and by
/// its schedule, which stops; the device that removed it syncs on.
#[tokio::test]
async fn a_device_removed_through_the_library_is_refused_and_its_application_told() {
    use fongo_sync_app::{Ended, Scheduler, Status, Stop, SyncFailure};

    let server = TestServer::new();
    let (a, b) = two_devices(&server, "remove").await;
    let removed = a.remove(&server, b.device()).await.unwrap();
    let Removal::Removed(list) = &removed else {
        panic!("{removed:?}")
    };
    let live: Vec<_> = list.live().map(|d| d.id).collect();
    assert_eq!(live, [a.device()]);

    let id = library_of(&b.store.kept().unwrap());
    let scheduler = Scheduler::new(&b.dir, id, "1");
    let refused = b
        .library
        .sync_stored_if_due(&scheduler, &server, &b.store, || server.time(), &mut ())
        .await
        .unwrap_err();
    assert!(
        matches!(&refused, SyncError::Client(e) if e.standing() == Some(Standing::DeviceRemoved)),
        "{refused:?}"
    );
    assert_eq!(refused.ended(), Ended::Stopped(Stop::DeviceRemoved));
    assert_eq!(
        scheduler.health().borrow().status,
        Status::Stopped(Stop::DeviceRemoved)
    );
    let refused = b.remove(&server, a.device()).await;
    assert!(
        matches!(&refused, Err(MembershipError::Client(e))
            if e.standing() == Some(Standing::DeviceRemoved)),
        "{refused:?}"
    );

    // As after an answer that was lost.
    let again = a.remove(&server, b.device()).await;
    assert!(matches!(again, Ok(Removal::Removed(_))), "{again:?}");
    a.sync(&server).await.unwrap();
}

/// A device that is to go for good removes itself and then leaves: after the leave it has no
/// credentials to ask with.
#[tokio::test]
async fn a_device_removes_itself_and_then_leaves() {
    let server = TestServer::new();
    let (a, b) = two_devices(&server, "remove-itself").await;
    let gone = b.device();
    for _ in 0..2 {
        let clock = || server.time();
        let removed = b
            .library
            .remove_this_device(&server, &b.store, &(), clock)
            .await;
        assert!(matches!(removed, Ok(Removal::ThisDevice)), "{removed:?}");
    }
    assert_eq!(b.device(), gone, "the identity stays until the leave");
    let refused = b.sync(&server).await;
    assert!(
        matches!(&refused, Err(SyncError::Client(e))
            if e.standing() == Some(Standing::DeviceRemoved)),
        "{refused:?}"
    );
    b.library.leave_and_discard(&b.store).await.unwrap();
    assert_eq!(b.titles().await, ["Middlemarch"]);
    let off = b.remove(&server, gone).await;
    assert!(matches!(off, Err(MembershipError::Off)), "{off:?}");
    a.sync(&server).await.unwrap();
}

/// What cannot be removed is said so, and the devices stay as they were.
#[tokio::test]
async fn a_removal_that_cannot_be_made_removes_nothing() {
    let server = TestServer::new();
    let (a, b) = two_devices(&server, "remove-refused").await;
    let unknown = Credentials::for_new_library().unwrap().device_id();
    let got = a.remove(&server, unknown).await;
    assert!(matches!(got, Ok(Removal::NotListed(_))), "{got:?}");

    let requests = server.requests();
    {
        let _lock = SyncLock::take(&a.dir).unwrap();
        let busy = a.remove(&server, b.device()).await;
        assert!(matches!(busy, Err(MembershipError::Busy)), "{busy:?}");
    }
    let stored = a.store.kept().unwrap();
    a.store.remove().await.unwrap();
    let got = a.remove(&server, b.device()).await;
    assert!(matches!(got, Err(MembershipError::NoIdentity)), "{got:?}");
    assert_eq!(server.requests(), requests);
    a.store.store(&stored).await.unwrap();

    server.offer_removal(false);
    let got = a.remove(&server, b.device()).await;
    assert!(
        matches!(
            got,
            Err(MembershipError::Client(ClientError::NotOffered(
                Feature::DeviceRemoval
            )))
        ),
        "{got:?}"
    );
    b.sync(&server).await.unwrap();
}

/// The way back for a removed device: registering its stored credentials again, once the user gave
/// the code they show, restores its key, and its next sync sends every edit it made meanwhile.
#[tokio::test]
async fn a_removed_device_rejoins_with_its_stored_credentials_and_loses_no_edit() {
    let server = TestServer::new();
    let (a, b) = removed_with_edits(&server, "rejoin").await;
    let stored = b.store.kept().unwrap();
    let code = stored.credentials.recovery_code();

    // Neither a mistyped code nor another library's passes the check, and nothing is asked.
    assert!(Credentials::for_recovery_code("not a code").is_err());
    let other = Credentials::for_new_library().unwrap().recovery_code();
    let of = |code: &str| Credentials::for_recovery_code(code).unwrap().library_id();
    assert_ne!(of(&other), stored.credentials.library_id());
    assert_eq!(of(&code), stored.credentials.library_id());
    // A join is for a library that does not sync.
    let join = b.join(&server, &code).await;
    assert!(
        matches!(join, Err(MembershipError::AlreadySyncs)),
        "{join:?}"
    );
    assert!(b.sync(&server).await.is_err(), "still removed");

    // The second time the device is not removed, and nothing changes.
    for _ in 0..2 {
        let rejoined =
            fongo_sync_client::join_library_with(&server, &stored.credentials, || server.time())
                .await
                .unwrap();
        assert!(rejoined.proof_kept, "{rejoined:?}");
        for shelf in [&b, &a, &b] {
            shelf.sync(&server).await.unwrap();
        }
        assert_eq!(server.devices(), 2, "the same device, restored");
        for shelf in [&a, &b] {
            assert_eq!(
                shelf.titles().await,
                ["Felix Holt", "Middlemarch, 1871", "Romola", "Silas Marner"]
            );
        }
    }
}

/// Leaving and joining again is no way back for a removed device: it comes as a new one, whose
/// rows stand beside the library's and whose unsent edits and deletions of those are not made.
#[tokio::test]
async fn a_removed_device_that_leaves_and_joins_again_duplicates_its_rows() {
    let server = TestServer::new();
    let (a, b) = removed_with_edits(&server, "leave-join").await;
    let code = b.store.kept().unwrap().credentials.recovery_code();
    b.library.leave_and_discard(&b.store).await.unwrap();
    b.join(&server, &code).await.unwrap();
    for shelf in [&b, &a, &b] {
        shelf.sync(&server).await.unwrap();
    }
    assert_eq!(server.devices(), 3);
    for shelf in [&a, &b] {
        assert_eq!(
            shelf.titles().await,
            [
                "Adam Bede",
                "Felix Holt",
                "Middlemarch",
                "Middlemarch, 1871",
                "Romola",
                "Romola",
                "Silas Marner"
            ]
        );
    }
}

/// A library that syncs is neither created nor joined again, and nothing is asked.
#[tokio::test]
async fn a_library_that_syncs_is_not_created_or_joined_again() {
    let server = TestServer::new();
    let shelf = shelf("again", &["Middlemarch"]).await;
    let code = shelf
        .create(&server)
        .await
        .unwrap()
        .credentials
        .recovery_code();
    let requests = server.requests();
    assert!(matches!(
        shelf.create(&server).await,
        Err(MembershipError::AlreadySyncs)
    ));
    assert!(matches!(
        shelf.join(&server, &code).await,
        Err(MembershipError::AlreadySyncs)
    ));
    assert_eq!(server.requests(), requests);
}

/// A store that does not give back what it was given stops a create before the server is asked.
#[tokio::test]
async fn a_store_that_loses_the_credentials_stops_before_the_server_is_asked() {
    let server = TestServer::new();
    let shelf = shelf("forgetful", &["Middlemarch"]).await;
    shelf.store.forgetful.store(true, Ordering::SeqCst);
    assert!(matches!(
        shelf.create(&server).await,
        Err(MembershipError::NotStored)
    ));
    assert_eq!(server.requests(), 0);
    assert_eq!(shelf.installed().await, Installed::Absent);
}

/// What was stored for a create on another server, or for a join, or for a join of another
/// library, is not repeated: fresh credentials are made.
#[tokio::test]
async fn only_an_unfinished_attempt_of_the_same_kind_is_repeated() {
    let server = TestServer::new();
    let first = shelf("unfinished", &["Middlemarch"]).await;
    let elsewhere = Identity::new(
        Credentials::for_new_library().unwrap(),
        "https://elsewhere.example.org",
        Purpose::Create,
    );
    first.store.store(&elsewhere).await.unwrap();
    let created = first.create(&server).await.unwrap();
    assert_ne!(library_of(&created), library_of(&elsewhere));

    let other = shelf("unfinished-other", &["Romola"]).await;
    let code = created.credentials.recovery_code();
    let a_join = Identity::new(
        Credentials::for_new_library().unwrap(),
        SERVER,
        Purpose::Join,
    );
    other.store.store(&a_join).await.unwrap();
    let joined = other.join(&server, &code).await.unwrap();
    assert_eq!(library_of(&joined), library_of(&created));

    let third = shelf("unfinished-third", &["Silas Marner"]).await;
    third.store.store(&a_join).await.unwrap();
    assert_ne!(
        library_of(&third.create(&server).await.unwrap()),
        library_of(&a_join),
        "a join is not repeated by a create"
    );
}

struct BooksSchema;

impl Hooks for BooksSchema {
    async fn check_schema(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(conn)
            .await?;
        if version > 1 {
            return Err("unsupported books schema".into());
        }
        Ok(())
    }
}

#[tokio::test]
async fn a_newer_app_schema_blocks_create_and_join_before_storage_or_registration() {
    let server = TestServer::new();
    let owner = shelf("schema-owner", &[]).await;
    let code = owner
        .create(&server)
        .await
        .unwrap()
        .credentials
        .recovery_code();
    let d = shelf_with("schema-before-register", &["Romola"], BooksSchema).await;
    sqlx::query("PRAGMA user_version = 2")
        .execute(&mut d.conn().await)
        .await
        .unwrap();
    let requests = server.requests();
    for result in [d.create(&server).await, d.join(&server, &code).await] {
        assert!(matches!(result, Err(MembershipError::Schema(_))));
    }
    let prepared = d.library.prepare_create(SERVER, &d.store).await;
    assert!(matches!(prepared, Err(MembershipError::Schema(_))));
    assert_eq!(server.requests(), requests);
    assert_eq!(d.store.writes.load(Ordering::SeqCst), 0);
    assert!(d.store.kept().is_none());
    assert_eq!(d.installed().await, Installed::Absent);
}

#[tokio::test]
async fn a_schema_change_during_create_preserves_the_attempt_for_a_compatible_app() {
    let server = TestServer::new();
    let d = shelf_with("schema-during-register", &["Romola"], BooksSchema).await;
    server.hold_on(Endpoint::Create);
    let upgrade = async {
        server.held().await;
        sqlx::query("PRAGMA user_version = 2")
            .execute(&mut d.conn().await)
            .await
            .unwrap();
        server.release();
    };
    let (result, ()) = tokio::join!(d.create(&server), upgrade);
    assert!(matches!(
        result,
        Err(MembershipError::Install(Problem::Hook(_)))
    ));
    let saved = d.store.kept().unwrap();
    assert_eq!(saved.registration, Registration::Pending);
    assert_eq!(d.installed().await, Installed::Absent);
    let requests = server.requests();
    assert!(matches!(
        d.create(&server).await,
        Err(MembershipError::Schema(_))
    ));
    assert_eq!(server.requests(), requests);
    let mut config = Config::new(options(&d.dir.join("library.db")), registry());
    config.state_dir = Some(d.dir.clone());
    let updated = Library::open(config, (), &()).await.unwrap().library;
    let created = updated
        .create(&server, SERVER, &d.store, None, || server.time())
        .await
        .unwrap();
    assert_eq!(library_of(&created), library_of(&saved));
    assert_eq!((server.libraries().len(), server.devices()), (1, 1));
    assert_ne!(d.installed().await, Installed::Absent);
}

/// Fails the first install step once.
#[derive(Default)]
struct FailsOnce {
    failed: AtomicBool,
}

impl Hooks for FailsOnce {
    async fn after(&self, _: &mut SqliteConnection, _: &Collected) -> Result<(), BoxError> {
        if self.failed.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        Err("the application's hook failed".into())
    }
}

/// An install whose first step fails leaves sync off with the identity stored as an attempt, and
/// calling again repeats it and installs, registering nothing twice.
#[tokio::test]
async fn a_first_install_step_that_fails_is_taken_again_by_calling_again() {
    let server = TestServer::new();
    let shelf = shelf_with("install-fails", &["Middlemarch"], FailsOnce::default()).await;
    let failed = shelf.create(&server).await;
    assert!(
        matches!(failed, Err(MembershipError::Install(Problem::Hook(_)))),
        "{failed:?}"
    );
    let stored = shelf.store.kept().unwrap();
    assert_eq!(stored.registration, Registration::Pending);
    assert_eq!(shelf.installed().await, Installed::Absent);
    let created = shelf.create(&server).await.unwrap();
    assert_eq!(library_of(&created), library_of(&stored));
    assert_eq!(
        shelf.store.kept().unwrap().registration,
        Registration::Member
    );
    assert_eq!((server.libraries().len(), server.devices()), (1, 1));
    assert_ne!(shelf.installed().await, Installed::Absent);
}

/// A server that creates libraries only with an entitlement says so, and refuses a token it
/// cannot confirm; the same credentials go with each try.
#[tokio::test]
async fn a_create_on_a_server_that_needs_an_entitlement() {
    let server = TestServer::new();
    server.require_entitlement("renewed-2026");
    let shelf = shelf("entitlement", &["Middlemarch"]).await;
    let create = |token: Option<&'static str>| {
        shelf
            .library
            .create(&server, SERVER, &shelf.store, token, || server.time())
    };
    assert!(matches!(
        create(None).await,
        Err(MembershipError::EntitlementNeeded)
    ));
    let first = library_of(&shelf.store.kept().unwrap());
    assert!(matches!(
        create(Some("forged")).await,
        Err(MembershipError::EntitlementRefused(_))
    ));
    let created = create(Some("renewed-2026")).await.unwrap();
    assert_eq!(library_of(&created), first);
    assert_eq!(server.libraries(), [first]);
}

/// A server whose tokens are each for one library: the application learns the id its create will
/// use before the server is asked anything, and gets a token for it.
#[tokio::test]
async fn a_prepared_create_uses_the_id_its_entitlement_was_issued_for() {
    let server = TestServer::new();
    let shelf = shelf("prepared", &["Middlemarch"]).await;
    let prepared = shelf
        .library
        .prepare_create(SERVER, &shelf.store)
        .await
        .unwrap();
    assert_eq!(server.requests(), 0);
    let stored = shelf.store.kept().unwrap();
    assert_eq!(library_of(&stored), prepared);
    assert_eq!(
        (stored.purpose, stored.registration),
        (Purpose::Create, Registration::Pending)
    );
    assert_eq!(shelf.installed().await, Installed::Absent);

    let token = format!("for {prepared:?}");
    server.require_entitlement(&token);
    let created = shelf
        .library
        .create(&server, SERVER, &shelf.store, Some(&token), || {
            server.time()
        })
        .await
        .unwrap();
    assert_eq!(library_of(&created), prepared);
    assert_eq!(server.libraries(), [prepared]);
    shelf.sync(&server).await.unwrap();
}

/// Getting a token can take the user days, and the application may stop meanwhile, or lose the
/// server's answer: preparing again gives the id the first call chose, before the create and after.
#[tokio::test]
async fn preparing_a_create_again_after_a_stop_or_a_lost_answer_gives_the_same_id() {
    let server = TestServer::new();
    let shelf = shelf("prepared-again", &["Middlemarch"]).await;
    let store = IdentityFile::new(&shelf.dir);
    let prepared = shelf.library.prepare_create(SERVER, &store).await.unwrap();
    let Shelf { dir, library, .. } = shelf;
    drop((library, store));

    let mut config = Config::new(options(&dir.join("library.db")), registry());
    config.state_dir = Some(dir.clone());
    let library = Library::open(config, (), &()).await.unwrap().library;
    let store = IdentityFile::new(&dir);
    let again = async || library.prepare_create(SERVER, &store).await.unwrap();
    let create = async |token| {
        library
            .create(&server, SERVER, &store, token, || server.time())
            .await
    };
    assert_eq!(again().await, prepared);

    let token = format!("for {prepared:?}");
    server.require_entitlement(&token);
    let refused = create(None).await;
    assert!(
        matches!(refused, Err(MembershipError::EntitlementNeeded)),
        "{refused:?}"
    );
    assert_eq!(again().await, prepared);
    server.reset_after(Endpoint::Create, 1);
    let lost = create(Some(&token)).await;
    assert!(matches!(lost, Err(MembershipError::Client(_))), "{lost:?}");
    assert_eq!(server.libraries(), [prepared]);
    assert_eq!(again().await, prepared);
    assert_eq!(library_of(&create(Some(&token)).await.unwrap()), prepared);
    assert_eq!((server.libraries().len(), server.devices()), (1, 1));
}

/// Preparing is refused where the create would be, and changes nothing stored.
#[tokio::test]
async fn a_create_is_not_prepared_where_it_would_be_refused() {
    let server = TestServer::new();
    let shelf = shelf("prepared-refused", &["Middlemarch"]).await;
    let prepare = || shelf.library.prepare_create(SERVER, &shelf.store);
    {
        let _lock = SyncLock::take(&shelf.dir).unwrap();
        let busy = prepare().await;
        assert!(matches!(busy, Err(MembershipError::Busy)), "{busy:?}");
        assert!(shelf.store.kept().is_none());
    }
    let created = shelf.create(&server).await.unwrap();
    let writes = shelf.store.writes.load(Ordering::SeqCst);
    let syncs = prepare().await;
    assert!(
        matches!(syncs, Err(MembershipError::AlreadySyncs)),
        "{syncs:?}"
    );

    // As a leave whose store kept what it was told to remove.
    let mut conn = shelf.conn().await;
    shelf.library.replica().uninstall(&mut conn).await.unwrap();
    let left = prepare().await;
    assert!(matches!(left, Err(MembershipError::LeftOver)), "{left:?}");
    assert_eq!(shelf.store.writes.load(Ordering::SeqCst), writes);
    assert_eq!(
        library_of(&shelf.store.kept().unwrap()),
        library_of(&created)
    );
}

/// Leaving removes the identity, then the kernel's tables, and keeps every row; leaving a
/// library that does not sync removes any identity left.
#[tokio::test]
async fn leaving_removes_the_identity_then_the_kernel_and_keeps_every_row() {
    let server = TestServer::new();
    let shelf = shelf("leave", &["Middlemarch", "Romola"]).await;
    shelf.create(&server).await.unwrap();
    shelf.sync(&server).await.unwrap();
    let credentials = shelf.store.kept().unwrap().credentials;
    shelf.library.leave_and_discard(&shelf.store).await.unwrap();
    assert!(shelf.store.kept().is_none());
    assert_eq!(shelf.installed().await, Installed::Absent);
    assert_eq!(shelf.titles().await, ["Middlemarch", "Romola"]);
    let off = shelf
        .library
        .sync(&server, &credentials, || server.time(), &mut ())
        .await;
    assert!(matches!(off, Err(SyncError::Off)), "{off:?}");

    let left = Identity::new(credentials, SERVER, Purpose::Join);
    shelf.store.store(&left).await.unwrap();
    shelf.library.leave_and_discard(&shelf.store).await.unwrap();
    assert!(shelf.store.kept().is_none());
}

/// A create, join or leave while another program holds the sync lock is refused at once,
/// changing nothing.
#[tokio::test]
async fn a_create_or_leave_while_another_program_syncs_is_busy() {
    let server = TestServer::new();
    let shelf = shelf("busy", &["Middlemarch"]).await;
    let lock = SyncLock::take(&shelf.dir).unwrap();
    assert!(matches!(
        shelf.create(&server).await,
        Err(MembershipError::Busy)
    ));
    assert!(shelf.store.kept().is_none());
    assert_eq!(server.requests(), 0);
    drop(lock);
    shelf.create(&server).await.unwrap();

    let lock = SyncLock::take(&shelf.dir).unwrap();
    assert!(matches!(
        shelf.library.leave_and_discard(&shelf.store).await,
        Err(MembershipError::Busy)
    ));
    assert!(shelf.store.kept().is_some());
    drop(lock);
    shelf.library.leave_and_discard(&shelf.store).await.unwrap();
}

/// Leave must exclude app transfers before it reads the identity, including
/// transfers through a different open of the same database.
#[cfg(unix)]
#[tokio::test]
async fn cancelling_leave_allows_transfers_to_start_again() {
    use fongo_sync_app::DirectoryStore;
    use fongo_sync_client::protocol::FileRef;

    let server = TestServer::new();
    server.offer_files(true);
    let shelf = shelf("leave-transfer", &["Middlemarch"]).await;
    let credentials = shelf.create(&server).await.unwrap().credentials;
    shelf.sync(&server).await.unwrap();
    let mut config = Config::new(options(&shelf.dir.join("library.db")), registry());
    config.state_dir = Some(shelf.dir.clone());
    let other = Library::open(config, (), &()).await.unwrap().library;
    let dir = tempfile::tempdir().unwrap();
    let files = DirectoryStore::new(dir.path()).await.unwrap();
    let requests = server.requests();
    let clock = || server.time();
    shelf.store.pause_load.store(true, Ordering::SeqCst);
    let mut leave = Box::pin(shelf.library.leave_and_discard(&shelf.store));
    tokio::select! {
        result = &mut leave => panic!("leave ended before reading the identity: {result:?}"),
        () = shelf.store.loading.notified() => {}
    }
    for library in [&shelf.library, &other] {
        assert!(matches!(
            library
                .upload(&server, &credentials, &files, clock, 1)
                .await,
            Err(SyncError::Busy)
        ));
        assert!(matches!(
            library
                .download(&server, &credentials, &files, clock, 1)
                .await,
            Err(SyncError::Busy)
        ));
        assert!(matches!(
            library
                .fetch(&server, &credentials, &files, clock, FileRef::of(b"cover"))
                .await,
            Err(SyncError::Busy)
        ));
        assert!(
            matches!(library.recover_downloads(credentials.library_id(), &files, clock, None, 1).await,
            Err(fongo_sync_client::Error::Application(e)) if matches!(e.downcast_ref::<SyncError>(), Some(SyncError::Busy)))
        );
    }
    assert_eq!(server.requests(), requests);
    drop(leave);
    other
        .download(&server, &credentials, &files, clock, 1)
        .await
        .unwrap();
    assert!(server.requests() > requests);
}

/// A keychain read can take a while. No other opener can change the
/// membership during that read, and cancelling the sync releases both locks.
#[tokio::test]
async fn a_stored_sync_holds_the_sync_lock_while_reading_the_identity() {
    let server = TestServer::new();
    let shelf = shelf("stored-reading", &["Middlemarch"]).await;
    shelf.create(&server).await.unwrap();
    let requests = server.requests();
    shelf.store.pause_load.store(true, Ordering::SeqCst);
    let mut apply = ();
    let mut syncing = Box::pin(shelf.library.sync_stored(
        &server,
        &shelf.store,
        || server.time(),
        &mut apply,
    ));
    tokio::select! {
        result = &mut syncing => panic!("sync ended during the read: {result:?}"),
        () = shelf.store.loading.notified() => {}
    }
    assert!(matches!(SyncLock::take(&shelf.dir), Err(SyncError::Busy)));
    drop(syncing);
    assert_eq!(server.requests(), requests);
    shelf.library.leave_and_discard(&shelf.store).await.unwrap();
}

enum Lookup {
    Saved,
    Missing,
    Failed,
}

/// Once the schedule switches, the original lookup no longer tells us
/// whether the new library has a usable identity.
#[tokio::test]
async fn a_schedule_switch_during_identity_loading_cancels_the_old_job() {
    for lookup in [Lookup::Saved, Lookup::Missing, Lookup::Failed] {
        switch_during_load(lookup).await;
    }
}

async fn switch_during_load(lookup: Lookup) {
    use fongo_sync_app::{Ended, SCHEDULE_FILE, Scheduler, Stop, SyncFailure};

    for elsewhere in [false, true] {
        let server = TestServer::new();
        let a = shelf("switch-during-load", &["Middlemarch"]).await;
        let id = library_of(&a.create(&server).await.unwrap());
        let scheduler = Scheduler::new(&a.dir, id, "1");
        let requests = server.requests();
        let mut destination = id;
        destination.0[0] ^= 1;
        a.store.pause_load.store(true, Ordering::SeqCst);
        let mut apply = ();
        let sync = a.library.sync_stored_if_due(
            &scheduler,
            &server,
            &a.store,
            || server.time(),
            &mut apply,
        );
        tokio::pin!(sync);
        tokio::select! {
            result = &mut sync => panic!("sync ended before the read: {result:?}"),
            () = a.store.loading.notified() => {}
        }
        let file = a.dir.join(SCHEDULE_FILE);
        if elsewhere {
            let other = scratch("switch-during-load-other");
            Scheduler::new(&other, destination, "1")
                .stop(Stop::NeedsUpdate)
                .await;
            std::fs::copy(other.join(SCHEDULE_FILE), &file).unwrap();
        } else {
            scheduler.anew(destination).await;
            scheduler.stop(Stop::NeedsUpdate).await;
        }
        let saved = std::fs::read(&file).unwrap();
        if !matches!(lookup, Lookup::Saved) {
            a.store.remove().await.unwrap();
            a.store
                .fail_empty_load
                .store(matches!(lookup, Lookup::Failed), Ordering::SeqCst);
        }
        let before = a.store.kept().as_ref().map(library_of);
        a.store.resume_load.notify_one();
        let outcome = sync.await;
        assert_eq!(server.requests(), requests);
        let error = outcome.unwrap_err();
        assert!(
            matches!(&error, SyncError::Identity(e) if matches!(**e, MembershipError::LibraryChanged)),
            "{error:?}"
        );
        assert_eq!(error.ended(), Ended::NoAttempt);
        assert_eq!(std::fs::read(file).unwrap(), saved);
        assert_eq!(a.store.kept().as_ref().map(library_of), before);
    }
}

#[tokio::test]
async fn an_identity_lookup_failure_on_the_current_schedule_still_backs_off() {
    use fongo_sync_app::{Due, Ended, Scheduler, SyncFailure};

    for failed in [false, true] {
        let server = TestServer::new();
        let a = shelf("current-lookup", &["Middlemarch"]).await;
        let id = library_of(&a.create(&server).await.unwrap());
        let scheduler = Scheduler::new(&a.dir, id, "1");
        let requests = server.requests();
        a.store.remove().await.unwrap();
        a.store.fail_empty_load.store(failed, Ordering::SeqCst);
        let error = a
            .library
            .sync_stored_if_due(&scheduler, &server, &a.store, || server.time(), &mut ())
            .await
            .unwrap_err();
        assert_eq!(server.requests(), requests);
        assert_eq!(error.ended(), Ended::Failed);
        let SyncError::Identity(reason) = error else {
            panic!("{error:?}")
        };
        assert!(
            matches!(
                (failed, reason.as_ref()),
                (false, MembershipError::NoIdentity) | (true, MembershipError::Store(_))
            ),
            "{reason:?}"
        );
        let next = scheduler
            .schedule(&mut a.conn().await, a.library.replica())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(next.why, Some(Due::Retry));
        assert_eq!(next.backoff.unwrap().failures, 1);
    }
}

/// An application that starts anew for each check, as a background job does, knows from the
/// schedule that the library was found not entitled.
#[tokio::test]
async fn an_envelope_refused_for_want_of_a_subscription_is_not_sent_again_after_a_restart() {
    use fongo_sync_app::{IfDue, SchedulePolicy, Scheduler};

    let server = TestServer::new();
    let mut a = shelf("lapsed-restart", &["Middlemarch"]).await;
    let id = library_of(&a.create(&server).await.unwrap());
    server.offer_files(true);
    server.require_entitlement("renewal");
    server.lapse();
    let start = i64::try_from(server.time()).unwrap() * 1000;
    let interval = i64::try_from(SchedulePolicy::default().interval.as_millis()).unwrap();
    for check in 0..4 {
        let mut config = Config::new(options(&a.dir.join("library.db")), registry());
        config.state_dir = Some(a.dir.clone());
        a.library = Library::open(config, (), &()).await.unwrap().library;
        let scheduler =
            Scheduler::new(&a.dir, id, "1").with_clock(move || start + check * interval);
        let renewed = check == 3;
        if renewed {
            let credentials = a.store.kept().unwrap().credentials;
            fongo_sync_client::present_entitlement(&server, &credentials, "renewal", || {
                server.time()
            })
            .await
            .unwrap();
        }
        let checked = a
            .library
            .sync_stored_if_due(&scheduler, &server, &a.store, || server.time(), &mut ())
            .await;
        match checked {
            Ok(IfDue::Ran(synced)) if renewed => assert!(synced.sent() > 0),
            Err(SyncError::Client(e)) if !renewed => {
                assert_eq!(e.standing(), Some(Standing::NotEntitled));
            }
            other => panic!("check {check}: {other:?}"),
        }
        assert_eq!(
            server.count(Endpoint::Append),
            if renewed { 2 } else { 1 },
            "check {check}"
        );
    }
}

/// A leave can temporarily remove the identity before putting it back.
/// The other opener must report a busy sync to the scheduler.
#[tokio::test]
async fn a_stored_sync_checks_the_lock_before_reporting_a_missing_identity() {
    let server = TestServer::new();
    let shelf = shelf("stored-busy", &[]).await;
    let _lock = SyncLock::take(&shelf.dir).unwrap();
    let result = shelf
        .library
        .sync_stored(&server, &shelf.store, || server.time(), &mut ())
        .await;
    assert!(matches!(result, Err(SyncError::Busy)), "{result:?}");
    assert_eq!(server.requests(), 0);
}

/// A due sync that never began, as another process holds the sync lock or the database cannot be
/// opened, is due again in a few seconds: an application that wakes at `next_at` does not spin.
/// It is no failure, nothing of it is saved, and the sync runs at that time once it can.
#[cfg(unix)]
#[tokio::test]
async fn a_due_sync_that_could_not_begin_is_due_again_in_a_few_seconds() {
    use fongo_sync_app::{Due, IfDue, SCHEDULE_FILE, Scheduler};
    use std::sync::atomic::AtomicI64;

    for locked in [true, false] {
        let server = TestServer::new();
        let a = shelf("not-begun", &["Middlemarch"]).await;
        let id = library_of(&a.create(&server).await.unwrap());
        let start = server.time() as i64 * 1000;
        let clock = Arc::new(AtomicI64::new(start));
        let read = clock.clone();
        let scheduler =
            Scheduler::new(&a.dir, id, "1").with_clock(move || read.load(Ordering::SeqCst));
        let mut conn = a.conn().await;
        let requests = server.requests();
        let database = a.dir.join("library.db");
        let aside = a.dir.join("aside.db");
        let lock = locked.then(|| SyncLock::take(&a.dir).unwrap());
        if !locked {
            std::fs::rename(&database, &aside).unwrap();
            std::fs::create_dir(&database).unwrap();
        }
        let if_due = async || {
            a.library
                .sync_stored_if_due(&scheduler, &server, &a.store, || server.time(), &mut ())
                .await
        };

        let error = if_due().await.unwrap_err();
        assert_eq!(matches!(error, SyncError::Busy), locked, "{error:?}");
        assert_eq!(
            matches!(error, SyncError::Database(_)),
            !locked,
            "{error:?}"
        );
        let next = scheduler
            .schedule(&mut conn, a.library.replica())
            .await
            .unwrap()
            .unwrap();
        let at = next.next_at.unwrap();
        assert!(at > start && at <= start + 10_000, "{}", at - start);
        assert_eq!((next.why, next.backoff), (Some(Due::Open), None));
        assert!(!a.dir.join(SCHEDULE_FILE).exists());

        drop(lock);
        if !locked {
            std::fs::remove_dir(&database).unwrap();
            std::fs::rename(&aside, &database).unwrap();
        }
        assert_eq!(server.requests(), requests);
        clock.store(at, Ordering::SeqCst);
        let ran = if_due().await.unwrap();
        assert!(matches!(ran, IfDue::Ran(_)), "{ran:?}");
        // Nor does the wait outlive the sync that ran.
        scheduler.notified();
        assert!(matches!(if_due().await.unwrap(), IfDue::Ran(_)));
    }
}

/// A clock set back during that wait does not lengthen it.
#[tokio::test]
async fn a_clock_set_back_does_not_put_off_a_sync_that_could_not_begin() {
    use fongo_sync_app::{IfDue, Scheduler};
    use std::sync::atomic::AtomicI64;

    let server = TestServer::new();
    let a = shelf("not-begun-clock", &["Middlemarch"]).await;
    let id = library_of(&a.create(&server).await.unwrap());
    let start = server.time() as i64 * 1000;
    let clock = Arc::new(AtomicI64::new(start));
    let read = clock.clone();
    let scheduler = Scheduler::new(&a.dir, id, "1").with_clock(move || read.load(Ordering::SeqCst));
    let lock = SyncLock::take(&a.dir).unwrap();
    let if_due = async || {
        a.library
            .sync_stored_if_due(&scheduler, &server, &a.store, || server.time(), &mut ())
            .await
    };
    assert!(matches!(if_due().await, Err(SyncError::Busy)));
    drop(lock);
    clock.store(start - 86_400_000, Ordering::SeqCst);
    assert!(matches!(if_due().await.unwrap(), IfDue::Ran(_)));
}

/// The install keeps to the limit on envelopes the server states, and records it.
#[tokio::test]
async fn the_install_records_the_servers_limit_on_envelopes() {
    for titles in [&["Middlemarch"][..], &[]] {
        let server = TestServer::new();
        server.max_batch_bytes(64 * 1024);
        let shelf = shelf("max-envelope", titles).await;
        shelf.create(&server).await.unwrap();
        let mut conn = shelf.conn().await;
        let recorded = shelf
            .library
            .replica()
            .recorded_max_envelope(&mut conn)
            .await
            .unwrap();
        assert_eq!(recorded, Some(64 * 1024), "{titles:?}");
    }
}

/// Kernel tables of a newer layout are refused by a leave before anything is removed, the
/// identity among it.
#[tokio::test]
async fn a_leave_refuses_tables_of_a_newer_layout_changing_nothing() {
    let server = TestServer::new();
    let shelf = shelf("leave-newer", &["Middlemarch"]).await;
    shelf.create(&server).await.unwrap();
    let mut conn = shelf.conn().await;
    sqlx::query("UPDATE fongo_meta SET value = 1000 WHERE key = 'layout'")
        .execute(&mut conn)
        .await
        .unwrap();
    let refused = shelf.library.leave_and_discard(&shelf.store).await;
    assert!(
        matches!(refused, Err(MembershipError::NewerKernel { found: 1000 })),
        "{refused:?}"
    );
    assert!(shelf.store.kept().is_some());
    assert_eq!(shelf.installed().await, Installed::Newer(1000));
}

async fn leave_with_newer_client(during_removal: bool) {
    let server = TestServer::new();
    let shelf = shelf("leave-newer-client", &["Middlemarch"]).await;
    let created = shelf.create(&server).await.unwrap();
    shelf.sync(&server).await.unwrap();
    let mut conn = shelf.conn().await;
    let installed = shelf.installed().await;
    let writes = shelf.store.writes.load(Ordering::SeqCst);
    let upgrade = "UPDATE fongo_client_meta SET layout = 1000";
    if during_removal {
        *shelf.store.newer_on_remove.lock().unwrap() =
            Some((shelf.dir.join("library.db"), upgrade));
    } else {
        assert_eq!(
            sqlx::query(upgrade)
                .execute(&mut conn)
                .await
                .unwrap()
                .rows_affected(),
            1
        );
    }

    let refused = shelf.library.leave_and_discard(&shelf.store).await;
    assert!(
        matches!(
            refused,
            Err(MembershipError::Client(
                fongo_sync_client::Error::NewerClientTables { found: 1000, .. }
            ))
        ),
        "{refused:?}"
    );
    assert_eq!(
        shelf.store.writes.load(Ordering::SeqCst),
        writes + usize::from(during_removal)
    );
    let kept = shelf.store.kept().unwrap();
    assert_eq!(library_of(&kept), library_of(&created));
    assert_eq!(kept.registration, Registration::Member);
    assert_eq!(shelf.installed().await, installed);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT layout FROM fongo_client_meta")
            .fetch_one(&mut conn)
            .await
            .unwrap(),
        1000
    );
}

#[tokio::test]
async fn leave_preserves_newer_client_tables_and_identity() {
    leave_with_newer_client(false).await;
}

#[tokio::test]
async fn leave_restores_identity_if_newer_client_tables_appear_during_removal() {
    leave_with_newer_client(true).await;
}

fn refusal(code: ErrorCode) -> Response {
    Response {
        status: code.status(),
        headers: vec![("content-type".into(), "application/json".into())],
        body: serde_json::to_vec(&ErrorBody::new(code)).unwrap(),
    }
}

/// A server that answers a create by saying the device was removed, as one may that lost the
/// create's answer and removed the device meanwhile.
struct Removed<'a>(&'a TestServer);

impl Transport for Removed<'_> {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        if Endpoint::of(&request) != Endpoint::Create {
            return self.0.send(request).await;
        }
        Ok(refusal(ErrorCode::DeviceRemoved))
    }
}

/// A device the server says was removed before its registration was answered forgets its
/// credentials, so that calling again registers a new device rather than restore the removed one.
#[tokio::test]
async fn a_device_removed_before_its_registration_was_answered_forgets_its_credentials() {
    let server = TestServer::new();
    let shelf = shelf("removed", &["Middlemarch"]).await;
    let removed = shelf
        .library
        .create(&Removed(&server), SERVER, &shelf.store, None, || {
            server.time()
        })
        .await;
    assert!(
        matches!(removed, Err(MembershipError::RemovedBeforeRegistering)),
        "{removed:?}"
    );
    assert!(shelf.store.kept().is_none());
    assert_eq!(shelf.installed().await, Installed::Absent);
}

/// A server that refuses with `code` every request naming the library `library`, its create
/// among them, as a server does once it has deleted a library.
struct Gone<'a> {
    server: &'a TestServer,
    library: fongo_sync_client::protocol::LibraryId,
    code: ErrorCode,
}

impl Transport for Gone<'_> {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        let named = if Endpoint::of(&request) == Endpoint::Create {
            let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
            body["library"] == serde_json::to_value(self.library).unwrap()
        } else {
            let hex = self.library.to_hex();
            request.target.to_ascii_lowercase().contains(&hex)
        };
        if named {
            return Ok(refusal(self.code));
        }
        self.server.send(request).await
    }
}

/// A create whose answer was lost, of a library the server has deleted since, is refused for
/// good and its attempt forgotten, so that calling again creates another library; a join of a
/// library the server does not hold, or has deleted, is refused so too.
#[tokio::test]
async fn a_registration_refused_for_good_forgets_its_attempt() {
    let server = TestServer::new();
    let first = shelf("refused", &["Middlemarch"]).await;
    server.reset_after(Endpoint::Create, 1);
    let lost = first.create(&server).await;
    assert!(matches!(lost, Err(MembershipError::Client(_))), "{lost:?}");
    let attempt = first.store.kept().unwrap();
    let gone = Gone {
        server: &server,
        library: library_of(&attempt),
        code: ErrorCode::LibraryDeleted,
    };
    let create = || {
        first
            .library
            .create(&gone, SERVER, &first.store, None, || server.time())
    };
    let refused = create().await;
    assert!(
        matches!(refused, Err(MembershipError::Refused(_))),
        "{refused:?}"
    );
    assert!(first.store.kept().is_none());
    let created = create().await.unwrap();
    assert_ne!(library_of(&created), library_of(&attempt));
    assert_ne!(first.installed().await, Installed::Absent);

    let other = shelf("refused-join", &["Romola"]).await;
    let nowhere = Credentials::for_new_library().unwrap().recovery_code();
    let refused = other.join(&server, &nowhere).await;
    assert!(
        matches!(refused, Err(MembershipError::Refused(_))),
        "{refused:?}"
    );
    assert!(other.store.kept().is_none());
    assert_eq!(other.installed().await, Installed::Absent);

    let gone = Gone {
        server: &server,
        library: library_of(&created),
        code: ErrorCode::LibraryDeleted,
    };
    let code = created.credentials.recovery_code();
    let refused = other
        .library
        .join(&gone, SERVER, &other.store, &code, || server.time())
        .await;
    assert!(
        matches!(refused, Err(MembershipError::Refused(_))),
        "{refused:?}"
    );
    assert!(other.store.kept().is_none());

    let lapsed = Gone {
        code: ErrorCode::LibraryLapsed,
        ..gone
    };
    let refused = other
        .library
        .join(&lapsed, SERVER, &other.store, &code, || server.time())
        .await;
    assert!(
        matches!(refused, Err(MembershipError::Client(_))),
        "{refused:?}"
    );
    assert!(
        other.store.kept().is_some(),
        "a lapsed library may be renewed"
    );
}

/// A writer on the same runtime must be able to commit while leave waits for
/// its turn to remove the kernel tables.
#[tokio::test(flavor = "current_thread")]
async fn leaving_lets_a_writer_on_the_same_thread_finish() {
    let server = TestServer::new();
    let shelf = shelf("writer-during-leave", &["Middlemarch"]).await;
    shelf.create(&server).await.unwrap();
    let mut conn = shelf.conn().await;
    let mut writer = conn.begin_with("BEGIN IMMEDIATE").await.unwrap();
    sqlx::query("INSERT INTO books (title) VALUES ('Romola')")
        .execute(&mut *writer)
        .await
        .unwrap();
    let (left, ()) = tokio::join!(shelf.library.leave_and_discard(&shelf.store), async {
        tokio::time::timeout(Duration::from_secs(5), shelf.store.removed.notified())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        writer.commit().await.unwrap();
    });
    left.unwrap();
    assert!(shelf.store.kept().is_none());
    assert_eq!(shelf.installed().await, Installed::Absent);
    assert_eq!(shelf.titles().await, ["Middlemarch", "Romola"]);
}

/// If the writer outlasts the busy timeout, the device can still sync.
#[tokio::test]
async fn leaving_restores_the_identity_when_the_write_lock_is_busy() {
    let server = TestServer::new();
    let shelf = shelf("busy-leave", &["Middlemarch"]).await;
    let created = shelf.create(&server).await.unwrap();
    let database = options(&shelf.dir.join("library.db")).busy_timeout(Duration::ZERO);
    let mut config = Config::new(database, registry());
    config.state_dir = Some(shelf.dir.clone());
    let library = Library::open(config, (), &()).await.unwrap().library;
    let mut conn = shelf.conn().await;
    let writer = conn.begin_with("BEGIN IMMEDIATE").await.unwrap();
    let refused = library.leave_and_discard(&shelf.store).await;
    assert!(
        matches!(refused, Err(MembershipError::Kernel(_))),
        "{refused:?}"
    );
    writer.rollback().await.unwrap();
    assert_eq!(
        library_of(&shelf.store.kept().unwrap()),
        library_of(&created)
    );
    assert_ne!(shelf.installed().await, Installed::Absent);
    shelf.sync(&server).await.unwrap();
}

#[tokio::test]
async fn a_removal_error_restores_only_a_missing_device() {
    let server = TestServer::new();
    let shelf = shelf("partial-removal", &["Middlemarch"]).await;
    let created = shelf.create(&server).await.unwrap();
    for retained in [true, false] {
        let writes = shelf.store.writes.load(Ordering::SeqCst);
        shelf
            .store
            .keeps_on_remove
            .store(retained, Ordering::SeqCst);
        shelf.store.fail_remove.store(true, Ordering::SeqCst);
        let refused = shelf.library.leave_and_discard(&shelf.store).await;
        assert!(
            matches!(refused, Err(MembershipError::Store(ref e)) if e.to_string() == "removal failed"),
            "{refused:?}"
        );
        assert_ne!(shelf.installed().await, Installed::Absent);
        let saved = shelf
            .store
            .kept()
            .expect("lost device after partial removal");
        assert_eq!(
            saved.credentials.device_id(),
            created.credentials.device_id()
        );
        assert_eq!(
            shelf.store.writes.load(Ordering::SeqCst),
            writes + usize::from(!retained)
        );
        shelf.sync(&server).await.unwrap();
    }
    shelf.library.leave_and_discard(&shelf.store).await.unwrap();
    assert_eq!(shelf.installed().await, Installed::Absent);
    assert!(shelf.store.kept().is_none());
}

#[tokio::test]
async fn a_failed_removal_check_restores_the_device_before_returning() {
    let server = TestServer::new();
    let shelf = shelf("failed-removal-check", &["Middlemarch"]).await;
    let created = shelf.create(&server).await.unwrap();
    shelf.store.fail_empty_load.store(true, Ordering::SeqCst);
    let refused = shelf.library.leave_and_discard(&shelf.store).await;
    assert!(
        matches!(refused, Err(MembershipError::Store(ref e)) if e.to_string() == "could not confirm removal"),
        "{refused:?}"
    );
    assert_ne!(shelf.installed().await, Installed::Absent);
    let saved = shelf.store.kept().expect("lost device after store error");
    assert_eq!(
        saved.credentials.device_id(),
        created.credentials.device_id()
    );
    shelf.sync(&server).await.unwrap();
    shelf.library.leave_and_discard(&shelf.store).await.unwrap();
    assert_eq!(shelf.installed().await, Installed::Absent);
    assert!(shelf.store.kept().is_none());
}

/// A leave refused for a row written while it asked the server never let go of the credentials, so
/// the device syncs on even where the store would not have taken them back.
#[tokio::test]
async fn a_leave_refused_for_a_row_written_meanwhile_keeps_the_credentials_throughout() {
    let server = TestServer::new();
    let shelf = shelf("raced-leave", &["Middlemarch"]).await;
    let created = shelf.create(&server).await.unwrap();
    shelf.sync(&server).await.unwrap();
    shelf.store.fail_store.store(true, Ordering::SeqCst);
    let leave = || {
        let clock = || server.time();
        shelf.library.leave(&server, &shelf.store, &(), clock)
    };
    server.hold_on(Endpoint::Read);
    let write = async {
        server.held().await;
        sqlx::query("INSERT INTO books (title) VALUES ('Romola')")
            .execute(&mut shelf.conn().await)
            .await
            .unwrap();
        server.release();
    };
    let (left, ()) = tokio::join!(leave(), write);
    assert!(
        matches!(left, Err(MembershipError::WouldLose { changes: 1, .. })),
        "{left:?}"
    );
    let kept = shelf.store.kept().expect("the credentials went");
    assert_eq!(library_of(&kept), library_of(&created));
    shelf.sync(&server).await.unwrap();

    // Once sync is off, a store that keeps the identity is asked again by the next leave.
    shelf.store.keeps_on_remove.store(true, Ordering::SeqCst);
    let left = leave().await;
    assert!(matches!(left, Err(MembershipError::NotRemoved)), "{left:?}");
    assert_eq!(shelf.installed().await, Installed::Absent);
    let made = shelf.create(&server).await;
    assert!(matches!(made, Err(MembershipError::LeftOver)), "{made:?}");
    shelf.store.keeps_on_remove.store(false, Ordering::SeqCst);
    leave().await.unwrap();
    assert!(shelf.store.kept().is_none());
    assert_eq!(shelf.titles().await, ["Middlemarch", "Romola"]);
}

/// Where the credentials are gone though sync is installed, as when a leave that gives up what it
/// loses stopped between the two, a leave still finds the edits not sent, for which it needs no
/// server, and refuses; with none it finishes.
#[tokio::test]
async fn a_leave_without_credentials_finishes_only_where_no_edit_waits() {
    let server = TestServer::new();
    let shelf = shelf("credentials-gone", &["Middlemarch"]).await;
    let created = shelf.create(&server).await.unwrap();
    shelf.sync(&server).await.unwrap();
    let leave = || {
        let clock = || server.time();
        shelf.library.leave(&server, &shelf.store, &(), clock)
    };
    sqlx::query("INSERT INTO books (title) VALUES ('Romola')")
        .execute(&mut shelf.conn().await)
        .await
        .unwrap();
    shelf.store.remove().await.unwrap();
    let requests = server.requests();
    let left = leave().await;
    assert!(
        matches!(
            left,
            Err(MembershipError::WouldLose {
                changes: 1,
                files: 0,
                unread: None,
                notices: 0
            })
        ),
        "{left:?}"
    );
    assert_ne!(shelf.installed().await, Installed::Absent);

    shelf.store.store(&created).await.unwrap();
    shelf.sync(&server).await.unwrap();
    shelf.store.remove().await.unwrap();
    let asked = server.requests() - requests;
    leave().await.unwrap();
    assert_eq!(server.requests() - requests, asked);
    assert_eq!(shelf.installed().await, Installed::Absent);
    assert_eq!(shelf.titles().await, ["Middlemarch", "Romola"]);
}

/// A device whose app syncs with `registry`, older than the other's, holding all the other sent.
async fn beside_a_newer_app(server: &TestServer, name: &str, registry: Registry) -> Shelf {
    let newer = shelf(name, &["Middlemarch"]).await;
    let made = newer.create(server).await.unwrap();
    sqlx::query("INSERT INTO notes (book_id, body) SELECT id, 'slow' FROM books")
        .execute(&mut newer.conn().await)
        .await
        .unwrap();
    newer.sync(server).await.unwrap();
    let older = shelf_of(name, &[], (), registry).await;
    let code = made.credentials.recovery_code();
    older.join(server, &code).await.unwrap();
    older.sync(server).await.unwrap();
    older.sync(server).await.unwrap();
    assert_eq!(older.titles().await, ["Middlemarch"]);
    older
}

fn without_notes() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id").field_reporting_conflicts("title"),
    ])
    .unwrap()
}

fn without_bodies() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id").field_reporting_conflicts("title"),
        Collection::minted("notes", "notes", "id").owner("book_id", "books"),
    ])
    .unwrap()
}

/// What an older app received and cannot write is no loss while the server says that it holds the
/// library and that it is paid for: a synced device leaves without giving anything up.
#[tokio::test]
async fn an_older_app_that_is_synced_leaves_a_library_its_server_still_holds() {
    for (name, registry) in [
        ("older-collection", without_notes()),
        ("older-field", without_bodies()),
    ] {
        let server = TestServer::new();
        server.offer_files(true);
        let older = beside_a_newer_app(&server, name, registry).await;
        let clock = || server.time();
        (older.library.leave(&server, &older.store, &(), clock).await)
            .unwrap_or_else(|e| panic!("{name}: {e:?}"));
        assert_eq!(older.installed().await, Installed::Absent);
    }
}

/// A server may delete a library it is no longer paid for, though it still answers reads: what an
/// older app received and cannot write counts there, and a renewal makes it no loss again.
#[tokio::test]
async fn an_older_app_does_not_leave_a_lapsed_library_with_rows_it_cannot_write() {
    for (name, registry) in [
        ("lapsed-collection", without_notes()),
        ("lapsed-field", without_bodies()),
    ] {
        let server = TestServer::new();
        server.offer_files(true);
        let older = beside_a_newer_app(&server, name, registry).await;
        let clock = || server.time();
        let leave = || older.library.leave(&server, &older.store, &(), clock);
        server.require_entitlement("renewal");
        server.lapse();
        for lost_answer in [false, true] {
            // Where the server does not say whether the library lapsed, it may have.
            if lost_answer {
                server.drop_at(Endpoint::Status, 1);
            }
            let left = leave().await;
            let Err(MembershipError::WouldLose {
                changes: 1,
                files: 0,
                unread,
                notices: 0,
            }) = left
            else {
                panic!("{name}, {lost_answer}: {left:?}");
            };
            assert_eq!(unread, (!lost_answer).then_some(0), "{name}");
            assert_ne!(older.installed().await, Installed::Absent, "{name}");
        }
        if name == "lapsed-collection" {
            let credentials = older.store.kept().unwrap().credentials;
            fongo_sync_client::present_entitlement(&server, &credentials, "renewal", clock)
                .await
                .unwrap();
            leave().await.unwrap();
        } else {
            older.library.leave_and_discard(&older.store).await.unwrap();
        }
        assert_eq!(older.installed().await, Installed::Absent, "{name}");
    }
}

/// So where the library lapses at any step of the leave, until the database is given up: this may be
/// the last copy as much as where it had lapsed before.
#[tokio::test]
#[ignore = "known loss: a leave goes ahead with rows it cannot write where the library lapses after it asked for its status; see production-readiness ledger"]
async fn an_older_app_does_not_leave_a_library_that_lapses_meanwhile_with_rows_it_cannot_write() {
    let mut missed = Vec::new();
    for after in 1.. {
        let server = TestServer::new();
        server.offer_files(true);
        let older = beside_a_newer_app(&server, "lapses", without_notes()).await;
        server.require_entitlement("renewal");
        let wire = Meanwhile::new(&server, after, async { server.lapse() });
        let clock = || server.time();
        let left = older.library.leave(&wire, &older.store, &(), clock).await;
        let Some(step) = wire.acted() else {
            assert!(left.is_ok(), "{left:?}");
            assert!(after > 3, "{after}");
            break;
        };
        match left {
            Ok(()) => missed.push(step.name()),
            Err(MembershipError::WouldLose { changes: 1, .. }) => {
                assert_ne!(older.installed().await, Installed::Absent, "{step:?}");
            }
            Err(error) => panic!("{step:?}: {error:?}"),
        }
    }
    assert!(
        missed.is_empty(),
        "the leave went ahead though the library lapsed just after its: {missed:?}"
    );
}

/// A server without files has no way to say that a library lapsed, so it may have: what an older app
/// received and cannot write counts there whether it did or not, and the user may give it up.
#[tokio::test]
async fn an_older_app_does_not_leave_a_server_without_files_with_rows_it_cannot_write() {
    for (name, registry, lapsed) in [
        ("no-files-collection", without_notes(), true),
        ("no-files-field", without_bodies(), true),
        ("no-files-entitled", without_notes(), false),
    ] {
        let server = TestServer::new();
        server.offer_removal(true);
        let older = beside_a_newer_app(&server, name, registry).await;
        if lapsed {
            server.require_entitlement("renewal");
            server.lapse();
        }
        let clock = || server.time();
        let left = older.library.leave(&server, &older.store, &(), clock).await;
        let removed = (older.library)
            .remove_this_device(&server, &older.store, &(), clock)
            .await
            .map(drop);
        for refused in [left, removed] {
            assert!(
                matches!(
                    refused,
                    Err(MembershipError::WouldLose {
                        changes: 1,
                        files: 0,
                        unread: Some(0),
                        notices: 0
                    })
                ),
                "{name}: {refused:?}"
            );
        }
        assert_ne!(older.installed().await, Installed::Absent, "{name}");
        assert!(older.store.kept().is_some(), "{name}");
        older.library.leave_and_discard(&older.store).await.unwrap();
        assert_eq!(older.installed().await, Installed::Absent, "{name}");
    }
}

/// Leaves with nothing known to be on a server: once it deleted the library, while it cannot be
/// reached, and without credentials to ask with. Each is refused for one row, changing nothing.
async fn refused_for_the_last_copy(name: &str, registry: Registry) {
    let server = TestServer::new();
    let older = beside_a_newer_app(&server, name, registry).await;
    let identity = older.store.kept().unwrap();
    let refused = async |unread: Option<u64>, why: &str| {
        let clock = || server.time();
        let left = older.library.leave(&server, &older.store, &(), clock).await;
        let Err(MembershipError::WouldLose {
            changes: 1,
            files: 0,
            unread: found,
            notices: 0,
        }) = left
        else {
            panic!("{why}: {left:?}");
        };
        assert_eq!(found, unread, "{why}");
        assert_ne!(older.installed().await, Installed::Absent, "{why}");
    };
    older.store.remove().await.unwrap();
    refused(None, "no credentials").await;
    older.store.store(&identity).await.unwrap();
    server.drop_at(Endpoint::Read, 1);
    refused(None, "no answer").await;
    server.delete_library(library_of(&identity));
    refused(Some(0), "a deleted library").await;
    older.library.leave_and_discard(&older.store).await.unwrap();
}

/// Rows of a collection an older app lacks, kept for its update, may be the last copy.
#[tokio::test]
async fn an_older_app_does_not_leave_with_the_last_copy_of_rows_it_cannot_write() {
    refused_for_the_last_copy("last-rows", without_notes()).await;
}

/// So may the values of a field it does not declare.
#[tokio::test]
async fn an_older_app_does_not_leave_with_the_last_copy_of_values_it_cannot_write() {
    refused_for_the_last_copy("last-values", without_bodies()).await;
}

/// A leave forgets the notices, so one that tells what is told nowhere else, a conflict or a notice
/// of the application's own, holds it back until it is marked seen; one of how the device keeps its
/// secrets does not.
#[tokio::test]
async fn a_leave_is_refused_while_a_conflict_was_not_shown() {
    for what in ["seen", "discarded", "no-credentials", "the-applications"] {
        let server = TestServer::new();
        let first = shelf("unseen-first", &["Middlemarch"]).await;
        let made = first.create(&server).await.unwrap();
        first.sync(&server).await.unwrap();
        let shelf = shelf("unseen", &[]).await;
        let code = made.credentials.recovery_code();
        shelf.join(&server, &code).await.unwrap();
        shelf.sync(&server).await.unwrap();
        if what == "the-applications" {
            shelf.library.tell("import", "1", "half").await.unwrap();
        } else {
            for (device, title) in [(&first, "Romola"), (&shelf, "Felix Holt")] {
                sqlx::query("UPDATE books SET title = ?")
                    .bind(title)
                    .execute(&mut device.conn().await)
                    .await
                    .unwrap();
                device.sync(&server).await.unwrap();
            }
            shelf.sync(&server).await.unwrap();
        }
        let told = shelf.library.notices().await.unwrap();
        assert_eq!(told.len(), 1, "{what}: {told:?}");
        if what == "no-credentials" {
            shelf.store.remove().await.unwrap();
        }
        let clock = || server.time();
        let leave = || shelf.library.leave(&server, &shelf.store, &(), clock);
        let left = leave().await;
        assert!(
            matches!(
                left,
                Err(MembershipError::WouldLose {
                    changes: 0,
                    files: 0,
                    notices: 1,
                    ..
                })
            ),
            "{what}: {left:?}"
        );
        assert_ne!(shelf.installed().await, Installed::Absent, "{what}");
        assert_eq!(shelf.library.notices().await.unwrap(), told, "{what}");
        if what == "discarded" {
            shelf.library.leave_and_discard(&shelf.store).await.unwrap();
        } else {
            shelf.library.mark_seen(&[told[0].shown()]).await.unwrap();
            leave().await.unwrap();
        }
        assert_eq!(shelf.installed().await, Installed::Absent, "{what}");
        assert!(shelf.library.notices().await.unwrap().is_empty(), "{what}");
    }
}

/// One told while a leave asks the server is found in the transaction that uninstalls, and one
/// waiting is counted where the server cannot be asked, where sync is off, and where only a newer
/// build can read them. That the secrets are in a file holds nothing back.
#[tokio::test]
async fn a_notice_not_shown_holds_a_leave_back_wherever_it_is_found() {
    let server = TestServer::new();
    let shelf = shelf("told-meanwhile", &["Middlemarch"]).await;
    let store = IdentityFile::new(&shelf.dir);
    let clock = || server.time();
    shelf
        .library
        .create(&server, SERVER, &store, None, clock)
        .await
        .unwrap();
    let credentials = store.load().await.unwrap().unwrap().credentials;
    shelf
        .library
        .sync(&server, &credentials, clock, &mut ())
        .await
        .unwrap();
    let told = shelf.library.notices().await.unwrap();
    assert!(matches!(told[..], [ref n] if n.told == Told::SecretsInFile && !n.seen));
    let leave = || shelf.library.leave(&server, &store, &(), clock);
    let refused = |left: Result<(), MembershipError>, asked: Option<u64>| {
        let Err(MembershipError::WouldLose {
            changes: 0,
            files: 0,
            unread,
            notices: 1,
        }) = left
        else {
            panic!("{left:?}");
        };
        assert_eq!(unread, asked);
    };

    server.hold_on(Endpoint::Read);
    let tell = async {
        server.held().await;
        let shown = shelf.library.tell("import", "1", "half").await.unwrap();
        server.release();
        shown
    };
    let (left, shown) = tokio::join!(leave(), tell);
    refused(left, Some(0));
    assert!(store.load().await.unwrap().is_some());
    server.drop_at(Endpoint::Read, 1);
    refused(leave().await, None);

    let layout = "UPDATE fongo_app_meta SET value = ? WHERE key = 'notices_layout'";
    let mut conn = shelf.conn().await;
    sqlx::query(layout)
        .bind(2)
        .execute(&mut conn)
        .await
        .unwrap();
    let left = leave().await;
    assert!(
        matches!(left, Err(MembershipError::NewerKernel { found: 2 })),
        "{left:?}"
    );
    sqlx::query(layout)
        .bind(1)
        .execute(&mut conn)
        .await
        .unwrap();

    shelf.library.mark_seen(&[shown]).await.unwrap();
    leave().await.unwrap();
    assert_eq!(shelf.installed().await, Installed::Absent);
    let shown = shelf.library.tell("import", "1", "half").await.unwrap();
    refused(leave().await, None);
    shelf.library.mark_seen(&[shown]).await.unwrap();
    leave().await.unwrap();
    assert!(shelf.library.notices().await.unwrap().is_empty());
}

/// A store whose removals the application tells a notice in, as another task of it may while the
/// store waits for a keychain.
struct TellsOnRemove<'a> {
    shelf: &'a Shelf,
    /// In the removal of the identity saved for a move, the last thing before the notices go.
    next: bool,
}

impl TellsOnRemove<'_> {
    async fn tell(&self, next: bool) -> Result<(), BoxError> {
        if next == self.next {
            self.shelf.library.tell("import", "1", "half").await?;
        }
        Ok(())
    }
}

impl CredentialStore for TellsOnRemove<'_> {
    async fn load(&self) -> Result<Option<Identity>, BoxError> {
        self.shelf.store.load().await
    }

    async fn store(&self, identity: &Identity) -> Result<(), BoxError> {
        self.shelf.store.store(identity).await
    }

    async fn remove(&self) -> Result<(), BoxError> {
        self.tell(false).await?;
        self.shelf.store.remove().await
    }

    async fn load_next(&self) -> Result<Option<Identity>, BoxError> {
        self.shelf.store.load_next().await
    }

    async fn store_next(&self, identity: &Identity) -> Result<(), BoxError> {
        self.shelf.store.store_next(identity).await
    }

    async fn remove_next(&self) -> Result<(), BoxError> {
        self.tell(true).await?;
        self.shelf.store.remove_next().await
    }
}

/// Once a leave found every notice seen and uninstalled, one told while the store removes the
/// identity is kept as the leave finishes, alone, and holds the next leave back until it is seen.
/// So where the library did not sync. A leave that gives up what it loses forgets it.
#[tokio::test]
async fn a_notice_told_while_a_leave_removes_the_identity_is_kept() {
    let server = TestServer::new();
    let clock = || server.time();
    for next in [false, true] {
        let shelf = shelf("told-on-remove", &["Middlemarch"]).await;
        shelf.create(&server).await.unwrap();
        shelf.sync(&server).await.unwrap();
        let store = TellsOnRemove {
            shelf: &shelf,
            next,
        };
        let badge = shelf.library.notices_changed();
        for syncs in [true, false] {
            let seen = shelf.library.tell("import", "0", "done").await.unwrap();
            shelf.library.mark_seen(&[seen]).await.unwrap();
            assert_eq!(shelf.installed().await == Installed::Absent, !syncs);
            shelf
                .library
                .leave(&server, &store, &(), clock)
                .await
                .unwrap();
            assert_eq!(shelf.installed().await, Installed::Absent);
            assert!(shelf.store.kept().is_none());
            let told = shelf.library.notices().await.unwrap();
            let [notice] = &told[..] else {
                panic!("{next}, {syncs}: {told:?}");
            };
            assert!(!notice.seen, "{next}, {syncs}");
            assert!(
                matches!(&notice.told, Told::Application { key, .. } if key == "1"),
                "{next}, {syncs}: {told:?}"
            );
            assert_eq!(badge.borrow().count, 1, "{next}, {syncs}");
            assert!(shelf.library.found().await.unwrap().is_none());

            let left = shelf.library.leave(&server, &shelf.store, &(), clock).await;
            assert!(
                matches!(left, Err(MembershipError::WouldLose { notices: 1, .. })),
                "{next}, {syncs}: {left:?}"
            );
            shelf.library.mark_seen(&[notice.shown()]).await.unwrap();
            assert_eq!(badge.borrow().count, 0, "{next}, {syncs}");
        }
        shelf.library.leave_and_discard(&store).await.unwrap();
        assert!(shelf.library.notices().await.unwrap().is_empty(), "{next}");
        assert_eq!(badge.borrow().count, 0, "{next}");
    }
}

/// A leave whose store keeps the identity it was told to remove stops before the kernel's
/// tables, and the library syncs as before.
#[tokio::test]
async fn a_leave_whose_store_keeps_the_identity_changes_nothing_more() {
    let server = TestServer::new();
    let shelf = shelf("keeps", &["Middlemarch"]).await;
    shelf.create(&server).await.unwrap();
    shelf.store.keeps_on_remove.store(true, Ordering::SeqCst);
    let refused = shelf.library.leave_and_discard(&shelf.store).await;
    assert!(
        matches!(refused, Err(MembershipError::NotRemoved)),
        "{refused:?}"
    );
    assert_ne!(shelf.installed().await, Installed::Absent);
    shelf.sync(&server).await.unwrap();
}

/// An identity registered in a library, stored while sync is off, is left over: a create or join
/// refuses it, asking nothing, rather than register this device in that library again; once a
/// leave removes it, a create makes another library.
#[tokio::test]
async fn a_registered_identity_left_while_sync_is_off_is_refused() {
    let server = TestServer::new();
    let first = shelf("left-over", &["Middlemarch"]).await;
    let created = first.create(&server).await.unwrap();
    let code = created.credentials.recovery_code();
    first.library.leave_and_discard(&first.store).await.unwrap();
    first.store.store(&created).await.unwrap();
    let requests = server.requests();
    let refused = first.create(&server).await;
    assert!(
        matches!(refused, Err(MembershipError::LeftOver)),
        "{refused:?}"
    );
    let refused = first.join(&server, &code).await;
    assert!(
        matches!(refused, Err(MembershipError::LeftOver)),
        "{refused:?}"
    );
    assert_eq!(server.requests(), requests);
    assert_eq!(first.installed().await, Installed::Absent);

    first.library.leave_and_discard(&first.store).await.unwrap();
    let again = first.create(&server).await.unwrap();
    assert_ne!(library_of(&again), library_of(&created));
}

/// A leave that finds the kernel's tables of a newer layout only as it removes them, as when a
/// newer build opened the library meanwhile, stores the identity again.
#[tokio::test]
async fn a_leave_that_finds_a_newer_layout_late_stores_the_identity_again() {
    let server = TestServer::new();
    let shelf = shelf("leave-newer-late", &["Middlemarch"]).await;
    let created = shelf.create(&server).await.unwrap();
    *shelf.store.newer_on_remove.lock().unwrap() = Some((
        shelf.dir.join("library.db"),
        "UPDATE fongo_meta SET value = 1000 WHERE key = 'layout'",
    ));
    let refused = shelf.library.leave_and_discard(&shelf.store).await;
    assert!(
        matches!(refused, Err(MembershipError::NewerKernel { found: 1000 })),
        "{refused:?}"
    );
    let kept = shelf.store.kept().unwrap();
    assert_eq!(library_of(&kept), library_of(&created));
    assert_eq!(kept.registration, Registration::Member);
    assert_eq!(shelf.installed().await, Installed::Newer(1000));
}

/// A create refused as existing, which the client could not confirm as this device's earlier
/// one, or as lapsed, keeps its attempt: the id may be this device's own library, as when the
/// server's answer to the confirming read was lost, and a lapsed one is restored by a renewal.
#[tokio::test]
async fn a_create_refused_as_existing_or_lapsed_keeps_its_attempt() {
    let server = TestServer::new();
    for code in [ErrorCode::LibraryExists, ErrorCode::LibraryLapsed] {
        let shelf = shelf("exists", &["Middlemarch"]).await;
        server.reset_after(Endpoint::Create, 1);
        let lost = shelf.create(&server).await;
        assert!(matches!(lost, Err(MembershipError::Client(_))), "{lost:?}");
        let attempt = shelf.store.kept().unwrap();
        let unconfirmed = Gone {
            server: &server,
            library: library_of(&attempt),
            code,
        };
        let refused = shelf
            .library
            .create(&unconfirmed, SERVER, &shelf.store, None, || server.time())
            .await;
        assert!(
            matches!(refused, Err(MembershipError::Client(_))),
            "{code:?}: {refused:?}"
        );
        assert_eq!(
            library_of(&shelf.store.kept().unwrap()),
            library_of(&attempt)
        );
        let created = shelf.create(&server).await.unwrap();
        assert_eq!(library_of(&created), library_of(&attempt));
    }
}

/// An identity file keeps what a create stores, its secrets in the keychain, and a leave takes
/// both away; a leave also removes an identity whose keychain cannot be read now, which keeps
/// its item.
#[tokio::test]
async fn an_identity_file_keeps_what_a_create_stores_and_a_leave_removes() {
    let server = TestServer::new();
    for keychain_fails in [false, true] {
        let shelf = shelf("identity-file", &["Middlemarch"]).await;
        let keychain = Arc::new(MemoryKeychain::new());
        let store = IdentityFile::new(&shelf.dir).with_keychain(keychain.clone());
        let created = shelf
            .library
            .create(&server, SERVER, &store, None, || server.time())
            .await
            .unwrap();
        let kept = store.load().await.unwrap().unwrap();
        assert_eq!(library_of(&kept), library_of(&created));
        assert_eq!(kept.registration, Registration::Member);
        assert_eq!(keychain.names().len(), 1);
        shelf
            .library
            .sync(&server, &kept.credentials, || server.time(), &mut ())
            .await
            .unwrap();

        if keychain_fails {
            keychain.fail(Some(KeychainError::Unavailable));
        }
        shelf
            .library
            .tell("unwritten", "Middlemarch.md", "")
            .await
            .unwrap();
        shelf.library.leave_and_discard(&store).await.unwrap();
        assert!(shelf.library.notices().await.unwrap().is_empty());
        assert_eq!(shelf.library.found().await.unwrap(), None);
        assert!(!store.path().exists());
        assert_eq!(keychain.names().len(), usize::from(keychain_fails));
        assert_eq!(shelf.installed().await, Installed::Absent);
    }
}

/// A create whose keychain refuses the secrets keeps them in the identity file and tells it, until
/// a leave forgets every notice.
#[tokio::test]
async fn a_create_that_keeps_the_secrets_in_the_file_tells_it() {
    let server = TestServer::new();
    let shelf = shelf("secrets-in-file", &["Middlemarch"]).await;
    let keychain = Arc::new(MemoryKeychain::new());
    keychain.fail(Some(KeychainError::Unavailable));
    let store = IdentityFile::new(&shelf.dir).with_keychain(keychain);
    shelf
        .library
        .create(&server, SERVER, &store, None, || server.time())
        .await
        .unwrap();
    assert!(store.secrets_in_file().unwrap());
    let notices = shelf.library.notices().await.unwrap();
    assert!(
        matches!(
            &notices[..],
            [Notice {
                told: Told::SecretsInFile,
                seen: false,
                ..
            }]
        ),
        "{notices:?}"
    );
    shelf.library.leave_and_discard(&store).await.unwrap();
    assert!(shelf.library.notices().await.unwrap().is_empty());
    assert_eq!(shelf.count_tables("fongo_app_notices").await, 0);
}

/// A locked keychain leaves no identity in memory to restore. If the
/// database is already busy, leave must keep the stored identity intact.
#[tokio::test]
async fn a_busy_leave_with_a_locked_keychain_preserves_the_device() {
    let server = TestServer::new();
    for writer in [true, false] {
        let shelf = shelf("locked-keychain-busy-leave", &["Middlemarch"]).await;
        let keychain = Arc::new(MemoryKeychain::new());
        let store = IdentityFile::new(&shelf.dir).with_keychain(keychain.clone());
        let created = shelf
            .library
            .create(&server, SERVER, &store, None, || server.time())
            .await
            .unwrap();
        let database = options(&shelf.dir.join("library.db")).busy_timeout(Duration::ZERO);
        let mut config = Config::new(database, registry());
        config.state_dir = Some(shelf.dir.clone());
        let library = Library::open(config, (), &()).await.unwrap().library;
        let mut conn = shelf.conn().await;
        sqlx::query("PRAGMA journal_mode = DELETE")
            .execute(&mut conn)
            .await
            .unwrap();
        let mut blocker = conn
            .begin_with(if writer { "BEGIN IMMEDIATE" } else { "BEGIN" })
            .await
            .unwrap();
        sqlx::query("SELECT * FROM books")
            .fetch_all(&mut *blocker)
            .await
            .unwrap();
        keychain.fail(Some(KeychainError::Unavailable));
        let result = library.leave_and_discard(&store).await;
        blocker.rollback().await.unwrap();
        keychain.fail(None);
        assert!(
            matches!(result, Err(MembershipError::Kernel(_))),
            "{result:?}"
        );
        assert!(
            store.path().exists(),
            "identity removed with writer={writer}"
        );
        assert!(!store.keychain_items_left().unwrap());
        let saved = store.load().await.unwrap().unwrap();
        assert_eq!(library_of(&saved), library_of(&created));
        assert_eq!(
            saved.credentials.device_id(),
            created.credentials.device_id()
        );
        library
            .sync(&server, &saved.credentials, || server.time(), &mut ())
            .await
            .unwrap();
        keychain.fail(Some(KeychainError::Unavailable));
        library.leave_and_discard(&store).await.unwrap();
        assert_eq!(shelf.installed().await, Installed::Absent);
        assert!(!store.path().exists());
        keychain.fail(None);
        assert!(store.remove_keychain_items_left().await.unwrap());
        assert!(keychain.names().is_empty());
    }
}

/// A leave removes the identity before uninstalling capture. Hold a writer
/// so an automatic job sees the old tables and queues behind that leave.
#[tokio::test]
async fn a_stored_sync_queued_behind_leave_returns_off_without_a_retry() {
    use fongo_sync_app::{IfDue, Scheduler, Status};

    let server = TestServer::new();
    let shelf = shelf("queued-behind-leave", &["Middlemarch"]).await;
    let id = shelf
        .create(&server)
        .await
        .unwrap()
        .credentials
        .library_id();
    let scheduler = Scheduler::new(&shelf.dir, id, "1");
    let mut health = scheduler.health();
    let requests = server.requests();
    let mut conn = shelf.conn().await;
    let writer = conn.begin_with("BEGIN IMMEDIATE").await.unwrap();
    let queued = async {
        shelf.store.removed.notified().await;
        let mut apply = ();
        let sync = shelf.library.sync_stored_if_due(
            &scheduler,
            &server,
            &shelf.store,
            || server.time(),
            &mut apply,
        );
        tokio::pin!(sync);
        tokio::select! {
            result = &mut sync => panic!("sync did not wait for leave: {result:?}"),
            result = health.wait_for(|h| h.status == Status::Syncing) => { drop(result.unwrap()); }
        }
        writer.commit().await.unwrap();
        sync.await
    };
    let (left, outcome) = tokio::join!(shelf.library.leave_and_discard(&shelf.store), queued);
    left.unwrap();
    assert!(matches!(outcome, Ok(IfDue::Off)), "{outcome:?}");
    assert_eq!(server.requests(), requests);
    assert_eq!(health.borrow().status, Status::Off);
    assert_eq!(health.borrow().ended_at, None);
    assert_eq!(shelf.installed().await, Installed::Absent);
    assert_eq!(shelf.titles().await, ["Middlemarch"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scheduled_sync_rejects_a_rejoin_of_the_same_library() {
    use fongo_sync_app::{IfDue, Scheduler};

    let server = TestServer::new();
    let a = Arc::new(shelf("scheduled-rejoin", &[]).await);
    let first = a.create(&server).await.unwrap();
    let id = library_of(&first);
    let code = first.credentials.recovery_code();
    let requests = Arc::new(AtomicUsize::new(0));
    let scheduler = Scheduler::new(&a.dir, id, "1.0").with_clock({
        let a = Arc::clone(&a);
        let server = server.clone();
        let requests = Arc::clone(&requests);
        let swapped = AtomicBool::new(false);
        move || {
            // The first clock read follows the pending write check, before admission.
            if !swapped.swap(true, Ordering::SeqCst) {
                tokio::task::block_in_place(|| {
                    tokio::runtime::Handle::current().block_on(async {
                        a.library.leave_and_discard(&a.store).await.unwrap();
                        let joined = a.join(&server, &code).await.unwrap();
                        assert_eq!(library_of(&joined), id);
                        requests.store(server.requests(), Ordering::SeqCst);
                    })
                });
            }
            1_000
        }
    });
    let outcome = a
        .library
        .sync_stored_if_due(&scheduler, &server, &a.store, || server.time(), &mut ())
        .await;
    assert_eq!(server.requests(), requests.load(Ordering::SeqCst));
    assert!(
        matches!(outcome, Err(SyncError::Identity(ref e)) if matches!(**e, MembershipError::LibraryChanged)),
        "{outcome:?}"
    );
    let retry = a
        .library
        .sync_stored_if_due(&scheduler, &server, &a.store, || server.time(), &mut ())
        .await
        .unwrap();
    assert!(matches!(retry, IfDue::Ran(_)));
}

/// The server, where each answer that holds the envelope at 2 gives it other bytes. Past `left`
/// requests it answers none, so that a sync that would go on for ever fails.
struct NeverAlike {
    server: TestServer,
    served: AtomicUsize,
    left: AtomicUsize,
}

impl Transport for NeverAlike {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        use fongo_sync_client::protocol::api::BatchPage;

        let read = Endpoint::of(&request) == Endpoint::Read;
        let left = self
            .left
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
        if left.is_err() {
            return Err(TransportError::new("asked too often"));
        }
        let mut response = self.server.send(request).await?;
        if read && let Ok(mut page) = BatchPage::decode(&response.body) {
            if let Some(batch) = page.batches.iter_mut().find(|b| b.seq == 2) {
                let served = self.served.fetch_add(1, Ordering::SeqCst);
                let at = batch.envelope.len() - 1 - served % 64;
                batch.envelope[at] ^= 1;
            }
            response.body = page.encode();
        }
        Ok(response)
    }
}

/// A sync that meets an envelope whose bytes differ at every read ends, with the default round
/// limit too, and fails, so that the schedule says so and backs off instead of coming due at once
/// for ever. The third such sync gives the envelope up, tells of it, and reads on.
#[tokio::test]
async fn a_sync_of_an_envelope_never_served_alike_ends_and_backs_off_until_it_is_given_up() {
    use fongo_sync_app::{Due, IfDue, Scheduler, Status};
    use std::sync::atomic::AtomicI64;

    for limited in [false, true] {
        let server = TestServer::new();
        let a = shelf("never-alike-a", &["Middlemarch"]).await;
        let code = a.create(&server).await.unwrap().credentials.recovery_code();
        a.sync(&server).await.unwrap();
        for title in ["Romola", "Silas Marner"] {
            let mut conn = a.conn().await;
            sqlx::query("INSERT INTO books (title) VALUES (?)")
                .bind(title)
                .execute(&mut conn)
                .await
                .unwrap();
            a.sync(&server).await.unwrap();
        }
        assert_eq!(server.log_len(), 3);
        let mut b = shelf("never-alike-b", &["Adam Bede"]).await;
        let id = library_of(&b.join(&server, &code).await.unwrap());
        if limited {
            b.library = b.library.with_round_limit(1);
        }
        let altering = NeverAlike {
            server: server.clone(),
            served: AtomicUsize::new(0),
            left: AtomicUsize::new(100),
        };
        let clock = Arc::new(AtomicI64::new(
            i64::try_from(server.time()).unwrap() * 1_000,
        ));
        let scheduler = Scheduler::new(&b.dir, id, "1").with_clock({
            let clock = Arc::clone(&clock);
            move || clock.load(Ordering::SeqCst)
        });
        let sync = async || {
            b.library
                .sync_stored_if_due(&scheduler, &altering, &b.store, || server.time(), &mut ())
                .await
        };
        for failures in 1..=2 {
            let failed = sync().await;
            assert!(
                matches!(
                    failed,
                    Err(SyncError::Client(ClientError::MalformedResponse(_)))
                ),
                "{failed:?}"
            );
            assert_eq!(b.titles().await, ["Adam Bede", "Middlemarch"]);
            // What was written here went up all the same.
            assert_eq!(server.log_len(), 4);
            let status = scheduler.health().borrow().status;
            assert!(
                matches!(status, Status::Failing(backoff) if backoff.failures == failures),
                "{status:?}"
            );
            let asked = server.requests();
            let IfDue::NotDue {
                next_at: Some(next_at),
                why: Due::Retry,
            } = sync().await.unwrap()
            else {
                panic!("due at once");
            };
            assert_eq!(server.requests(), asked);
            assert!(next_at > clock.load(Ordering::SeqCst));
            clock.store(next_at, Ordering::SeqCst);
        }
        let IfDue::Ran(synced) = sync().await.unwrap() else {
            panic!("not due");
        };
        assert!(!synced.needs_another_round());
        assert_eq!(synced.last().unwrap().refused_total, 1);
        assert_eq!(
            b.titles().await,
            ["Adam Bede", "Middlemarch", "Silas Marner"]
        );
        let told: Vec<_> = b
            .library
            .notices()
            .await
            .unwrap()
            .into_iter()
            .map(|notice| notice.told)
            .collect();
        assert!(
            matches!(told[..], [Told::Refused { seq: 2, .. }]),
            "{told:?}"
        );
        assert_eq!(scheduler.health().borrow().status, Status::Idle);
        assert!(matches!(sync().await.unwrap(), IfDue::NotDue { .. }));
        assert!(altering.left.load(Ordering::SeqCst) > 60, "asked too often");
    }
}
