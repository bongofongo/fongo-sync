//! Library file queues, recovery and purging deleted rows on testkit's server.

#[allow(dead_code)]
#[path = "../../client/tests/support/store.rs"]
mod store;

#[path = "support/meanwhile.rs"]
mod meanwhile;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use fongo_sync_app::{
    BoxError, Config, CredentialStore, Identity, IdentityFile, Library, Migrations, OpenError,
    Pacer, Purpose, SyncError, Synced,
};
use fongo_sync_client::protocol::FileRef;
use fongo_sync_client::sqlite::{Collection, Registry, Replica};
use fongo_sync_client::{
    Apply, Credentials, Error as ClientError, FileStatus, Removal, download, note_files, upload,
};
use fongo_sync_testkit::{Endpoint, TestServer, new_library};
use meanwhile::Meanwhile;
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};
use sqlx::{AssertSqlSafe, ConnectOptions, Connection};
use store::MemStore;

fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .file("cover"),
    ])
    .unwrap()
}

fn scratch(name: &str) -> PathBuf {
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    let call = CALLS.fetch_add(1, Ordering::Relaxed);
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("purge-{name}-{}-{call}", std::process::id()));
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

/// One device's library, in a directory of its own.
struct Shelf {
    dir: PathBuf,
    library: Library,
    credentials: Credentials,
}

impl Shelf {
    async fn reopen(self) -> (Library, Credentials) {
        let mut config = Config::new(options(&self.dir.join("library.db")), registry());
        config.state_dir = Some(self.dir);
        drop(self.library);
        let opened = Library::open(config, (), &()).await.unwrap();
        assert!(opened.problem.is_none(), "{:?}", opened.problem);
        (opened.library, self.credentials)
    }

    async fn conn(&self) -> SqliteConnection {
        options(&self.dir.join("library.db"))
            .connect()
            .await
            .unwrap()
    }

    async fn exec(&self, sql: &str) {
        let mut conn = self.conn().await;
        sqlx::query(AssertSqlSafe(sql))
            .execute(&mut conn)
            .await
            .unwrap();
        conn.close().await.unwrap();
    }

    async fn count(&self, sql: &str) -> i64 {
        let mut conn = self.conn().await;
        let n = sqlx::query_scalar(AssertSqlSafe(sql))
            .fetch_one(&mut conn)
            .await
            .unwrap();
        conn.close().await.unwrap();
        n
    }

    async fn sync(&self, server: &TestServer) -> Result<Synced, SyncError> {
        self.library
            .sync(server, &self.credentials, || server.time(), &mut ())
            .await
    }

    async fn purge(&self, server: &TestServer, before: u64) -> Result<usize, SyncError> {
        self.library
            .purge(self.credentials.library_id(), before, || server.time())
            .await
    }

    /// Books with a cover each, `Middlemarch 1` to `Middlemarch {books}`.
    async fn shelve(&self, books: usize) {
        let mut conn = self.conn().await;
        for i in 1..=books {
            sqlx::query("INSERT INTO books (title, cover) VALUES (?, ?)")
                .bind(format!("Middlemarch {i}"))
                .bind(FileRef::of(format!("cover {i}").as_bytes()).encode())
                .execute(&mut conn)
                .await
                .unwrap();
        }
        conn.close().await.unwrap();
    }
}

/// A database with the books table and the kernel installed, opened as a library.
async fn shelf(name: &str, credentials: Credentials) -> Shelf {
    shelf_with(name, credentials, Arc::new(Pacer::default())).await
}

async fn shelf_with(name: &str, credentials: Credentials, pacer: Arc<Pacer>) -> Shelf {
    let dir = scratch(name);
    let mut conn = options(&dir.join("library.db")).connect().await.unwrap();
    sqlx::query("CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, cover BLOB)")
        .execute(&mut conn)
        .await
        .unwrap();
    Replica::new(registry()).install(&mut conn).await.unwrap();
    conn.close().await.unwrap();
    let mut config = Config::new(options(&dir.join("library.db")), registry());
    config.state_dir = Some(dir.clone());
    config.pacer = pacer;
    let library = Library::open(config, (), &()).await.unwrap().library;
    Shelf {
        dir,
        library,
        credentials,
    }
}

async fn queued(a: &Shelf, library: fongo_sync_client::protocol::LibraryId, file: FileRef) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM main.fongo_client_downloads WHERE library = ? AND hash = ?",
    )
    .bind(&library.0[..])
    .bind(&file.hash.0[..])
    .fetch_one(&mut a.conn().await)
    .await
    .unwrap()
}

/// A second application syncs the reference, stops after marking its
/// download, and reopens with only its database and durable store available.
#[tokio::test]
async fn two_libraries_recover_a_cover_offline_after_reopening() {
    recover_cover(b"cover 1").await;
}

/// A cover uploaded and never named by anything sent is known to its own device alone. As the
/// device removes itself through the library it retires nothing, since its own record cannot rule
/// out that the log names the cover, so the server keeps both that cover and the one the log names:
/// a leak, until the server deletes after a grace period what no device ever claimed.
#[tokio::test]
async fn a_library_that_removes_its_own_device_leaves_a_cover_only_it_knew_of() {
    let (server, a, b, source, _) = synced_cover(b"named").await;
    server.offer_removal(true);
    let clock = || server.time();
    let store = IdentityFile::new(scratch("identity"));
    let identity = Identity::new(a.credentials.clone(), "server", Purpose::Create);
    store.store(&identity).await.unwrap();
    let upload = || a.library.upload(&server, &a.credentials, &source, clock, 9);
    assert_eq!(upload().await.unwrap().done, 1);
    b.sync(&server).await.unwrap();
    a.sync(&server).await.unwrap();

    let unsent = source.put(b"unsent");
    let mut conn = a.conn().await;
    sqlx::query("INSERT INTO books (title, cover) VALUES ('Romola', ?)")
        .bind(unsent.encode())
        .execute(&mut conn)
        .await
        .unwrap();
    let collected = Replica::new(registry())
        .collect_reported(&mut conn)
        .await
        .unwrap();
    let id = a.credentials.library_id();
    note_files(&mut conn, id, &collected.files, server.time())
        .await
        .unwrap();
    assert_eq!(upload().await.unwrap().done, 1);
    assert_eq!(server.files(), 2);

    // Naming itself as another device is refused: a device goes only by a call that looks for what
    // would be lost, and this one gives up the book it did not send.
    let me = a.credentials.device_id();
    let named = a.library.remove_device(&server, &store, me, clock).await;
    assert!(
        matches!(
            named,
            Err(fongo_sync_app::MembershipError::Client(
                ClientError::ThisDevice
            ))
        ),
        "{named:?}"
    );
    let library = &a.library;
    let refused = library.remove_this_device(&server, &store, &source, clock);
    assert!(
        matches!(
            refused.await,
            Err(fongo_sync_app::MembershipError::WouldLose { changes: 1, .. })
        ),
        "the book was not sent"
    );
    let removal = library.remove_this_device_and_discard(&server, &store, clock);
    assert_eq!(removal.await.unwrap(), Removal::ThisDevice);
    b.sync(&server).await.unwrap();
    assert_eq!(server.sweep(), 0);
    assert_eq!(server.files(), 2);
}

/// Interrupt the second chunk, recover the first offline, then resume online.
#[tokio::test]
async fn two_libraries_recover_a_cover_prefix_and_fetch_only_the_missing_chunk() {
    let mut bytes = vec![42; fongo_sync_client::protocol::FILE_CHUNK_LEN];
    bytes.extend_from_slice(b"last chunk");
    recover_cover(&bytes).await;
}

async fn synced_cover(bytes: &[u8]) -> (TestServer, Shelf, Shelf, MemStore, FileRef) {
    let server = TestServer::new();
    server.offer_files(true);
    server.set_time(Some(server.time()));
    let a = shelf("writer", new_library(&server).await.unwrap()).await;
    let b = shelf(
        "reader",
        fongo_sync_testkit::join(&server, &a.credentials)
            .await
            .unwrap(),
    )
    .await;
    let source = MemStore::new();
    let file = source.put(bytes);
    sqlx::query("INSERT INTO books (title, cover) VALUES ('Middlemarch', ?)")
        .bind(file.encode())
        .execute(&mut a.conn().await)
        .await
        .unwrap();
    a.sync(&server).await.unwrap();
    (server, a, b, source, file)
}

#[tokio::test]
async fn restore_scan_pages_past_healthy_files_and_preserves_retries_offline() {
    let (server, a, b, source, first) = synced_cover(b"first").await;
    let second = source.put(b"second");
    sqlx::query("INSERT INTO books (title, cover) VALUES ('Daniel Deronda', ?)")
        .bind(second.encode())
        .execute(&mut a.conn().await)
        .await
        .unwrap();
    a.sync(&server).await.unwrap();
    let clock = || server.time();
    let id = b.credentials.library_id();
    a.library
        .upload(&server, &a.credentials, &source, clock, 2)
        .await
        .unwrap();
    b.sync(&server).await.unwrap();
    let target = MemStore::new();
    let download = || {
        b.library
            .download(&server, &b.credentials, &target, clock, 2)
    };
    assert_eq!(download().await.unwrap().done, 2);
    let mut files = [first, second];
    files.sort_by_key(FileRef::encode);
    let [healthy, lost] = files;
    let requests = server.requests();
    target.evict(&lost);
    let (added, next) = b
        .library
        .queue_missing_downloads(id, &target, clock, None, 1)
        .await
        .unwrap();
    assert_eq!(added, 0);
    let cursor = next.unwrap();
    // A failure on the second lookup must leave the entire page unqueued.
    let empty = MemStore::new();
    empty.set_away(&lost, true);
    assert!(matches!(
        b.library
            .queue_missing_downloads(id, &empty, clock, None, 8)
            .await,
        Err(SyncError::Client(ClientError::Store(_)))
    ));
    assert_eq!(queued(&b, id, lost).await, 0);
    assert_eq!(queued(&b, id, healthy).await, 0);
    let mut from = Some(cursor);
    let mut total = 0;
    while let Some(cursor) = from {
        let (added, next) = b
            .library
            .queue_missing_downloads(id, &target, clock, Some(&cursor), 1)
            .await
            .unwrap();
        total += added;
        from = next;
    }
    assert_eq!(total, 1);
    assert_eq!(queued(&b, id, healthy).await, 0);
    assert_eq!(queued(&b, id, lost).await, 1);
    b.exec("UPDATE fongo_client_downloads SET retry_at = 12345, requested = 1")
        .await;
    assert_eq!(
        b.library
            .queue_missing_downloads(id, &target, clock, None, 8)
            .await
            .unwrap()
            .0,
        0
    );
    assert_eq!(
        b.count(
            "SELECT count(*) FROM fongo_client_downloads WHERE retry_at = 12345 AND requested = 1"
        )
        .await,
        1
    );
    let pending = b.library.queued_downloads_page(id, None, 1).await.unwrap();
    assert!(
        matches!(pending.as_slice(), [(file, FileStatus::ToDownload { requested: true, .. })] if *file == lost)
    );
    assert_eq!(server.requests(), requests);
    assert_eq!(download().await.unwrap().done, 1);
    assert!(
        b.library
            .queued_downloads_page(id, None, 1)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(target.holds(&lost));
}

#[tokio::test]
async fn restore_scan_rechecks_references_after_waiting_for_storage() {
    let (server, a, _, target, file) = synced_cover(b"gone").await;
    let id = a.credentials.library_id();
    a.library
        .download(&server, &a.credentials, &target, || server.time(), 1)
        .await
        .unwrap();
    assert_eq!(queued(&a, id, file).await, 0);
    target.evict(&file);
    target.with(|s| s.opened.clear());
    target.with(|s| s.stop_at_open = Some(1));
    let gate = target.gate(store::Step::Open);
    let mut scan =
        Box::pin(
            a.library
                .queue_missing_downloads(id, &target, || server.time(), None, 8),
        );
    tokio::select! {
        result = &mut scan => panic!("scan ended before lookup: {result:?}"),
        () = gate.reached() => {}
    }
    a.exec("UPDATE books SET cover = NULL").await;
    a.sync(&server).await.unwrap();
    gate.release();
    assert_eq!(scan.await.unwrap().0, 0);
    assert_eq!(queued(&a, id, file).await, 0);
}

#[tokio::test]
async fn app_transfers_require_local_sync_state_before_contacting_the_server() {
    let (server, a, b, source, file) = synced_cover(b"cover").await;
    let foreign = new_library(&server).await.unwrap();
    let requests = server.requests();
    let clock = || server.time();
    for (library, credentials) in [(&a.library, &foreign), (&b.library, &b.credentials)] {
        assert!(
            library
                .queued_uploads(credentials.library_id())
                .await
                .unwrap()
                .is_empty()
        );
        assert!(matches!(
            library
                .queue_missing_downloads(credentials.library_id(), &source, clock, None, 8)
                .await,
            Err(SyncError::Off)
        ));
        assert!(matches!(
            library
                .may_drop(&server, credentials, clock, &[file.hash])
                .await,
            Err(SyncError::Off)
        ));
        assert!(matches!(
            library
                .upload(&server, credentials, &source, clock, 1)
                .await,
            Err(SyncError::Off)
        ));
        assert!(matches!(
            library
                .download(&server, credentials, &source, clock, 1)
                .await,
            Err(SyncError::Off)
        ));
        assert!(matches!(
            library
                .fetch(&server, credentials, &source, clock, file)
                .await,
            Err(SyncError::Off)
        ));
    }
    assert_eq!(server.requests(), requests);
    assert_eq!(a.count("SELECT count(*) FROM fongo_client_state").await, 1);
    assert_eq!(
        b.count("SELECT count(*) FROM sqlite_master WHERE name = 'fongo_client_state'")
            .await,
        0
    );
}

#[derive(Default)]
struct Upgrade {
    pause: bool,
    reached: tokio::sync::Notify,
}

impl Migrations for Upgrade {
    async fn pending(&self, conn: &mut SqliteConnection) -> Result<bool, BoxError> {
        Ok(sqlx::query_scalar::<_, i64>("PRAGMA user_version")
            .fetch_one(conn)
            .await?
            == 0)
    }

    async fn run(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
        sqlx::query("PRAGMA user_version = 1").execute(conn).await?;
        if self.pause {
            self.reached.notify_one();
            std::future::pending::<()>().await;
        }
        Ok(())
    }
}

fn upgrade_config(dir: &Path) -> Config {
    let mut config = Config::new(options(&dir.join("library.db")), registry());
    config.state_dir = Some(dir.to_owned());
    config
}

#[derive(Default)]
struct DelayedCheck {
    reads: AtomicUsize,
    read: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

impl Migrations for DelayedCheck {
    async fn pending(&self, conn: &mut SqliteConnection) -> Result<bool, BoxError> {
        let found: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(conn)
            .await?;
        if found > 1 {
            return Err(fongo_sync_app::NewerSchema { found, known: 1 }.into());
        }
        let pending = found == 0;
        if self.reads.fetch_add(1, Ordering::SeqCst) == 0 {
            assert!(pending);
            self.read.notify_one();
            self.resume.notified().await;
        }
        Ok(pending)
    }

    async fn run(&self, _: &mut SqliteConnection) -> Result<(), BoxError> {
        panic!("the other opener already ran this migration");
    }
}

#[tokio::test]
async fn a_stale_migration_opener_leaves_newer_edits_uncollected() {
    let (server, a, b, _, _) = synced_cover(b"cover").await;
    let delayed = DelayedCheck::default();
    let mut opening = Box::pin(Library::open(upgrade_config(&a.dir), (), &delayed));
    tokio::select! {
        result = &mut opening => panic!("expected the first schema check: {result:?}"),
        () = delayed.read.notified() => {}
    }
    // The newer app completes both upgrades and releases its locks.
    let winner = Library::open(upgrade_config(&a.dir), (), &Upgrade::default())
        .await
        .unwrap();
    assert!(winner.migrated);
    a.exec("PRAGMA user_version = 2").await;
    a.exec("UPDATE books SET title = 'later'").await;
    let mut db = a.conn().await;
    let replica = a.library.replica();
    assert_eq!(replica.uncollected_rows(&mut db, 10).await.unwrap(), 1);
    delayed.resume.notify_one();
    assert!(matches!(opening.await, Err(OpenError::Migrations(e))
        if e.is::<fongo_sync_app::NewerSchema>()));
    assert_eq!(replica.uncollected_rows(&mut db, 10).await.unwrap(), 1);
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    assert_eq!(
        b.count("SELECT count(*) FROM books WHERE title = 'later'")
            .await,
        1
    );
}

/// Another opener completes the migration after the first schema read
/// and immediately starts syncing or uploading. The loser should open
/// normally without collecting for a migration that no longer exists.
#[tokio::test]
async fn a_completed_migration_can_reopen_during_sync_or_upload() {
    for upload in [false, true] {
        let (server, a, _, source, _) = synced_cover(b"cover").await;
        let delayed = DelayedCheck::default();
        let mut opening = Box::pin(Library::open(upgrade_config(&a.dir), (), &delayed));
        tokio::select! {
            result = &mut opening => panic!("expected the first schema check: {result:?}"),
            () = delayed.read.notified() => {}
        }
        let winner = Library::open(upgrade_config(&a.dir), (), &Upgrade::default())
            .await
            .unwrap();
        assert!(winner.migrated);
        let library = winner.library;
        let now = || server.time();
        if upload {
            server.hold_on(Endpoint::Whole);
        } else {
            a.exec("UPDATE books SET title = 'Romola'").await;
            server.hold_on(Endpoint::Append);
        }
        let mut work = Box::pin(async {
            if upload {
                assert_eq!(
                    library
                        .upload(&server, &a.credentials, &source, now, 1)
                        .await
                        .unwrap()
                        .done,
                    1
                );
            } else {
                library
                    .sync(&server, &a.credentials, now, &mut ())
                    .await
                    .unwrap();
            }
        });
        tokio::select! {
            () = &mut work => panic!("expected the winner to hold the lock"),
            () = server.held() => {}
        }
        delayed.resume.notify_one();
        let reopened = opening.await.unwrap();
        assert!(reopened.synced && !reopened.migrated && reopened.problem.is_none());
        // Initial check, lock contention and ordinary opening transaction.
        assert_eq!(delayed.reads.load(Ordering::SeqCst), 3);
        assert_eq!(a.count("PRAGMA user_version").await, 1);
        // A failed transfer-lock attempt must release the sync lock.
        if upload {
            fongo_sync_app::SyncLock::take(&a.dir).unwrap();
        }
        server.release();
        work.await;
    }
}

#[tokio::test]
async fn a_migration_waits_for_row_sync_then_preserves_an_edit_after_a_lost_reply() {
    let (server, a, b, _, _) = synced_cover(b"cover").await;
    a.exec("UPDATE books SET title = 'sent'").await;
    server.hold_on(Endpoint::Append);
    server.reset_after(Endpoint::Append, 1);
    let mut sending = Box::pin(a.sync(&server));
    tokio::select! {
        result = &mut sending => panic!("sync ended before append: {result:?}"),
        () = server.held() => {}
    }
    // An ordinary open remains available. A migration must stop before
    // collecting a later edit, even though SQLite's write lock is free.
    let ordinary = Library::open(upgrade_config(&a.dir), (), &())
        .await
        .unwrap();
    assert!(!ordinary.migrated);
    a.exec("UPDATE books SET title = 'later'").await;
    let mut db = a.conn().await;
    let replica = a.library.replica();
    assert_eq!(replica.uncollected_rows(&mut db, 10).await.unwrap(), 1);
    let refused = Library::open(upgrade_config(&a.dir), (), &Upgrade::default()).await;
    assert!(matches!(refused, Err(OpenError::Busy)), "{refused:?}");
    assert_eq!(replica.uncollected_rows(&mut db, 10).await.unwrap(), 1);
    assert_eq!(a.count("PRAGMA user_version").await, 0);

    server.release();
    assert!(matches!(
        sending.await,
        Err(SyncError::Client(ClientError::Transport(_)))
    ));
    let accepted = server.log_len();
    b.sync(&server).await.unwrap();
    assert_eq!(
        b.count("SELECT count(*) FROM books WHERE title = 'sent'")
            .await,
        1
    );
    let upgraded = Library::open(upgrade_config(&a.dir), (), &Upgrade::default())
        .await
        .unwrap();
    assert!(upgraded.migrated);
    upgraded
        .library
        .sync(&server, &a.credentials, || server.time(), &mut ())
        .await
        .unwrap();
    b.sync(&server).await.unwrap();
    assert_eq!(server.log_len(), accepted + 1);
    for device in [&a, &b] {
        assert_eq!(
            device
                .count("SELECT count(*) FROM books WHERE title = 'later'")
                .await,
            1
        );
    }
}

#[tokio::test]
async fn a_pending_migration_excludes_sync_and_transfers_until_cancelled() {
    let (server, a, _, source, _) = synced_cover(b"ready to upload").await;
    let paused = Upgrade {
        pause: true,
        ..Upgrade::default()
    };
    let mut opening = Box::pin(Library::open(upgrade_config(&a.dir), (), &paused));
    tokio::select! {
        result = &mut opening => panic!("migration ended early: {result:?}"),
        () = paused.reached.notified() => {}
    }
    let requests = server.requests();
    let upload = || {
        a.library
            .upload(&server, &a.credentials, &source, || server.time(), 1)
    };
    assert!(matches!(a.sync(&server).await, Err(SyncError::Busy)));
    assert!(matches!(upload().await, Err(SyncError::Busy)));
    assert_eq!(server.requests(), requests);
    drop(opening);
    let opened = Library::open(upgrade_config(&a.dir), (), &Upgrade::default())
        .await
        .unwrap();
    assert!(opened.migrated);
    assert_eq!(a.count("PRAGMA user_version").await, 1);
    a.sync(&server).await.unwrap();
    assert_eq!(upload().await.unwrap().done, 1);
}

#[tokio::test]
async fn a_migration_reports_a_broken_lock_path_without_running() {
    let server = TestServer::new();
    for lock in [
        fongo_sync_app::SYNC_LOCK_FILE,
        fongo_sync_app::TRANSFER_LOCK_FILE,
    ] {
        let a = shelf("broken-migration-lock", new_library(&server).await.unwrap()).await;
        std::fs::create_dir(a.dir.join(lock)).unwrap();
        let result = Library::open(upgrade_config(&a.dir), (), &Upgrade::default()).await;
        assert!(matches!(result, Err(OpenError::Lock(_))), "{result:?}");
        assert_eq!(a.count("PRAGMA user_version").await, 0);
        assert!(
            !Library::open(upgrade_config(&a.dir), (), &())
                .await
                .unwrap()
                .migrated
        );
    }
}

/// Where the credentials are gone, as when only the database came back from a backup, a leave still
/// finds, without the server, the files it would lose: one whose upload waits, one this device has
/// yet to claim and one its store lacks. It refuses then, changing nothing, and otherwise finishes.
#[tokio::test]
async fn a_leave_without_credentials_counts_the_files_that_need_no_server() {
    use fongo_sync_app::MembershipError;

    let server = TestServer::new();
    server.offer_files(true);
    let a = shelf("leave-files", new_library(&server).await.unwrap()).await;
    let source = MemStore::new();
    let cover = source.put(b"cover 1");
    a.shelve(1).await;
    a.sync(&server).await.unwrap();
    let nowhere = IdentityFile::new(&a.dir);
    let clock = || server.time();
    let leave = || a.library.leave(&server, &nowhere, &source, clock);
    let refused = async |why: &str| {
        let requests = server.requests();
        let left = leave().await;
        assert!(
            matches!(
                left,
                Err(MembershipError::WouldLose {
                    changes: 0,
                    files: 1,
                    unread: None,
                    notices: 0
                })
            ),
            "{why}: {left:?}"
        );
        assert_eq!(server.requests(), requests, "{why}");
    };
    refused("an upload that waits").await;
    assert_eq!(
        a.count("SELECT count(*) FROM fongo_client_uploads").await,
        1
    );

    a.library
        .upload(&server, &a.credentials, &source, clock, 1)
        .await
        .unwrap();
    a.sync(&server).await.unwrap();
    source.evict(&cover);
    refused("a file the store lacks").await;
    source.put(b"cover 1");
    a.exec(
        "INSERT INTO fongo_client_unclaimed (library, id, added)
         SELECT library, randomblob(32), 1 FROM fongo_client_state",
    )
    .await;
    refused("a file to claim").await;

    a.exec("DELETE FROM fongo_client_unclaimed").await;
    leave().await.unwrap();
    let left = "SELECT count(*) FROM sqlite_master WHERE name LIKE 'fongo_client_%'";
    assert_eq!(a.count(left).await, 0);
    assert_eq!(a.count("SELECT count(*) FROM books").await, 1);
}

/// What this version cannot write may be the last copy too where the credentials are gone, and is
/// found where it came only after the leave looked: the transaction that uninstalls looks again.
#[tokio::test]
async fn a_leave_without_credentials_counts_a_row_it_cannot_write_that_came_after_its_look() {
    use fongo_sync_app::MembershipError;

    let server = TestServer::new();
    server.offer_files(true);
    let a = shelf("leave-late", new_library(&server).await.unwrap()).await;
    let source = MemStore::new();
    source.put(b"cover 1");
    a.shelve(1).await;
    a.sync(&server).await.unwrap();
    a.library
        .upload(&server, &a.credentials, &source, || server.time(), 1)
        .await
        .unwrap();
    a.sync(&server).await.unwrap();
    let nowhere = IdentityFile::new(&a.dir);
    let leave = || {
        a.library
            .leave(&server, &nowhere, &source, || server.time())
    };

    // The rows are counted before the files a row names are opened.
    let looked = source.gate(store::Step::Open);
    source.with(|s| s.stop_at_open = Some(s.opened.len() + 1));
    let write = async {
        looked.reached().await;
        a.exec(
            "INSERT INTO fongo_foreign (collection, gid, field, value, clock)
             VALUES ('notes', randomblob(16), 'body', 'slow', '1')",
        )
        .await;
        looked.release();
    };
    let (left, ()) = tokio::join!(leave(), write);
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
    let kernel = "SELECT count(*) FROM sqlite_master WHERE name = 'fongo_foreign'";
    assert_eq!(a.count(kernel).await, 1);

    a.exec("DELETE FROM fongo_foreign").await;
    leave().await.unwrap();
    assert_eq!(a.count(kernel).await, 0);
}

/// A held upload protects both the original library and an independent
/// opener using the same state directory. Cancellation releases both guards.
#[tokio::test]
async fn an_active_upload_excludes_leave_and_move_until_cancelled() {
    use fongo_sync_app::{IdentityFile, MembershipError};

    for shared_dir in [false, true] {
        let (server, a, _, source, _) = synced_cover(b"upload in progress").await;
        let mut config = Config::new(options(&a.dir.join("library.db")), registry());
        if shared_dir {
            config.state_dir = Some(a.dir.clone());
        }
        let writer = Library::open(config.clone(), (), &())
            .await
            .unwrap()
            .library;
        let other = if shared_dir {
            Library::open(config, (), &()).await.unwrap().library
        } else {
            writer.clone()
        };
        let identity = IdentityFile::new(&a.dir);
        let clock = || server.time();
        server.hold_nth_on(Endpoint::Whole, 1);
        let mut sending = Box::pin(writer.upload(&server, &a.credentials, &source, clock, 1));
        tokio::select! {
            result = &mut sending => panic!("upload ended before sending: {result:?}"),
            () = server.held() => {}
        }
        assert!(matches!(
            other
                .finish_move(&identity, a.credentials.library_id())
                .await,
            Err(MembershipError::Busy)
        ));
        assert!(matches!(
            other.leave_and_discard(&identity).await,
            Err(MembershipError::Busy)
        ));
        assert_eq!(
            a.count("SELECT count(*) FROM fongo_client_uploads").await,
            1
        );
        drop(sending);
        server.release();
        other.leave_and_discard(&identity).await.unwrap();
        let requests = server.requests();
        assert!(matches!(
            writer
                .upload(&server, &a.credentials, &source, clock, 1)
                .await,
            Err(SyncError::Off)
        ));
        assert_eq!(server.requests(), requests);
    }
}

fn on_demand_config(dir: &Path) -> Config {
    use fongo_sync_client::sqlite::Fetch;
    let registry = Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .file_fetched("cover", Fetch::OnDemand),
    ])
    .unwrap();
    let mut config = Config::new(options(&dir.join("library.db")), registry);
    config.state_dir = Some(dir.to_owned());
    config
}

async fn on_demand_reader(dir: &Path) -> Library {
    Library::open(on_demand_config(dir), (), &())
        .await
        .unwrap()
        .library
}

#[tokio::test]
async fn attachment_transfers_reject_an_obsolete_registry_before_network_access() {
    let (server, a, _, source, file) = synced_cover(b"old registry").await;
    let mut conn = a.conn().await;
    sqlx::query("ALTER TABLE books ADD COLUMN review TEXT")
        .execute(&mut conn)
        .await
        .unwrap();
    let books = registry().collections()[0].clone().field("review");
    Replica::new(Registry::new(vec![books]).unwrap())
        .install(&mut conn)
        .await
        .unwrap();
    let requests = server.requests();
    let clock = || server.time();
    for error in [
        a.library
            .upload(&server, &a.credentials, &source, clock, 1)
            .await
            .unwrap_err(),
        a.library
            .download(&server, &a.credentials, &source, clock, 1)
            .await
            .unwrap_err(),
        a.library
            .fetch(&server, &a.credentials, &source, clock, file)
            .await
            .unwrap_err(),
        a.library
            .may_drop(&server, &a.credentials, clock, &[file.hash])
            .await
            .unwrap_err(),
    ] {
        assert!(
            matches!(&error, SyncError::Prepare(fongo_sync_app::Problem::NewerApplication { field, .. }) if field == "review"),
            "{error:?}"
        );
    }
    assert_eq!(server.requests(), requests);
    assert_eq!(
        a.library
            .queued_uploads(a.credentials.library_id())
            .await
            .unwrap(),
        [file.hash]
    );
}

#[tokio::test]
async fn app_fetch_on_demand_can_publish_alongside_row_sync() {
    let (server, a, b, source, file) = synced_cover(b"on demand").await;
    let clock = || server.time();
    let id = a.credentials.library_id();
    let requests = server.requests();
    assert_eq!(a.library.queued_uploads(id).await.unwrap(), [file.hash]);
    let first = a.library.queued_uploads_page(id, None, 1).await.unwrap();
    assert_eq!(first, [file.hash]);
    assert!(
        a.library
            .queued_uploads_page(id, first.last().copied(), 1)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        a.library
            .may_drop(&server, &a.credentials, clock, &[file.hash])
            .await
            .unwrap(),
        [false]
    );
    assert_eq!(server.requests(), requests);
    let sent = a
        .library
        .upload(&server, &a.credentials, &source, clock, 1)
        .await
        .unwrap();
    assert_eq!(sent.done, 1);
    // The writer still names this cover in an automatic field.
    assert!(a.library.queued_uploads(id).await.unwrap().is_empty());
    assert_eq!(
        a.library
            .may_drop(&server, &a.credentials, clock, &[file.hash])
            .await
            .unwrap(),
        [false]
    );
    drop(b.library);
    let reader = on_demand_reader(&b.dir).await;
    reader
        .sync(&server, &b.credentials, clock, &mut ())
        .await
        .unwrap();
    let target = MemStore::new();
    let received = reader
        .download(&server, &b.credentials, &target, clock, 1)
        .await
        .unwrap();
    assert_eq!(received.done, 0);
    assert!(!target.holds(&file));
    target.with(|s| s.opened.clear());
    assert_eq!(
        reader
            .queue_missing_downloads(id, &target, clock, None, 8)
            .await
            .unwrap()
            .0,
        0
    );
    assert!(target.with(|s| s.opened.is_empty()));
    let gate = target.gate(store::Step::Accept);
    let mut fetch = Box::pin(reader.fetch(&server, &b.credentials, &target, clock, file));
    tokio::select! {
        result = &mut fetch => panic!("fetch ended before publication: {result:?}"),
        () = gate.reached() => {}
    }
    a.exec("UPDATE books SET title = 'Edited while fetching'")
        .await;
    a.sync(&server).await.unwrap();
    tokio::time::timeout(
        Duration::from_secs(10),
        reader.sync(&server, &b.credentials, clock, &mut ()),
    )
    .await
    .expect("sync waited for the file store")
    .unwrap();
    let title: String = sqlx::query_scalar("SELECT title FROM books")
        .fetch_one(&mut reader.connect().await.unwrap())
        .await
        .unwrap();
    assert_eq!(title, "Edited while fetching");
    assert!(!target.holds(&file));
    gate.release();
    assert_eq!(fetch.await.unwrap(), FileStatus::Idle);
    assert_eq!(target.get(&file).as_deref(), Some(b"on demand".as_slice()));

    // Only the on-demand reader may let go of its copy. An unknown
    // file between two identical requests must stay on the device.
    let hashes = [file.hash, FileRef::of(b"never uploaded").hash, file.hash];
    assert_eq!(
        reader
            .may_drop(&server, &b.credentials, clock, &hashes)
            .await
            .unwrap(),
        [true, false, true]
    );
    assert!(target.holds(&file));
    target.evict(&file);
    assert_eq!(
        reader
            .fetch(&server, &b.credentials, &target, clock, file)
            .await
            .unwrap(),
        FileStatus::Idle
    );
    assert_eq!(target.get(&file).as_deref(), Some(b"on demand".as_slice()));

    // A concurrent edit invalidates the entire answer. The server
    // request must exclude leave, without holding a SQLite write lock.
    let identity = fongo_sync_app::IdentityFile::new(&b.dir);
    server.hold_nth_on(Endpoint::Query, 1);
    let mut advice = Box::pin(reader.may_drop(&server, &b.credentials, clock, &hashes));
    tokio::select! {
        result = &mut advice => panic!("expected server check: {result:?}"),
        () = server.held() => {}
    }
    assert!(matches!(
        reader.leave_and_discard(&identity).await,
        Err(fongo_sync_app::MembershipError::Busy)
    ));
    sqlx::query("INSERT INTO books (title, cover) VALUES ('Romola', ?)")
        .bind(file.encode())
        .execute(&mut reader.connect().await.unwrap())
        .await
        .unwrap();
    server.release();
    assert_eq!(advice.await.unwrap(), [false; 3]);
    assert!(target.holds(&file));
}

/// Use the app's HTTP transport for membership, sync and file transfers.
/// The first full chunk reaches the server before the connection closes.
/// The receiver loses the last response, then receives only part of
/// the body when it retries. Neither failure can publish a partial file.
#[tokio::test]
async fn two_apps_resume_both_directions_over_http_after_reopening() {
    use fongo_sync_client::protocol::FILE_CHUNK_LEN;
    use fongo_sync_client::{create_library, join_library};
    use fongo_sync_http::{HttpTransport, Origin};

    let server = TestServer::new();
    server.offer_files(true);
    server.set_time(Some(server.time()));
    let clock = || server.time();
    let listener = server.serve().unwrap();
    let http = || HttpTransport::new(Origin::parse(&listener.url()).unwrap()).unwrap();
    let a = shelf("http-source", create_library(&http(), clock).await.unwrap()).await;
    let joined = join_library(&http(), &a.credentials.recovery_code(), clock)
        .await
        .unwrap();
    let b = shelf("http-target", joined).await;
    let library = b.credentials.library_id();
    let source = MemStore::new();
    let target = MemStore::new();
    let mut bytes = vec![0x52; FILE_CHUNK_LEN];
    bytes.extend_from_slice(b"final bytes");
    let file = source.put(&bytes);
    let last = file.layout().unwrap().stored_chunk_len(1).unwrap();
    let mut conn = a.library.connect().await.unwrap();
    sqlx::query("INSERT INTO books (title, cover) VALUES ('Romola', ?)")
        .bind(file.encode())
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    a.library
        .sync(&http(), &a.credentials, clock, &mut ())
        .await
        .unwrap();

    server.reset_after(Endpoint::ChunkUp, 1);
    let lost = a
        .library
        .upload(&http(), &a.credentials, &source, clock, 1)
        .await;
    assert!(
        matches!(lost, Err(SyncError::Client(ClientError::Transport(_)))),
        "{lost:?}"
    );
    assert_eq!(server.count(Endpoint::ChunkUp), 1);
    assert_eq!(server.files(), 0);
    let (writer, credentials) = a.reopen().await;
    let sent = writer
        .upload(&http(), &credentials, &source, clock, 1)
        .await
        .unwrap();
    assert_eq!((sent.done, sent.waiting, sent.bytes), (1, 0, last));
    assert_eq!(server.count(Endpoint::ChunkUp), 2);
    assert_eq!(server.files(), 1);

    b.library
        .sync(&http(), &b.credentials, clock, &mut ())
        .await
        .unwrap();
    server.reset_after(Endpoint::ChunkDown, 2);
    let lost = b
        .library
        .download(&http(), &b.credentials, &target, clock, 1)
        .await;
    assert!(
        matches!(lost, Err(SyncError::Client(ClientError::Transport(_)))),
        "{lost:?}"
    );
    assert_eq!(server.count(Endpoint::ChunkDown), 2);
    assert!(!target.holds(&file));
    assert!(matches!(
        b.library.file_status(library, &[file]).await.unwrap()[0],
        FileStatus::ToDownload {
            chunks_done: 1,
            chunks: 2,
            ..
        }
    ));
    target.crash(false);
    let (reader, credentials) = b.reopen().await;
    let saved = target.partials_of(&file);
    assert!(matches!(saved.as_slice(), [(_, FILE_CHUNK_LEN)]));
    server.cut_http_body(Endpoint::ChunkDown, 1, last as usize / 2);
    let cut = reader
        .download(&http(), &credentials, &target, clock, 1)
        .await;
    let Err(SyncError::Client(ClientError::Transport(error))) = cut else {
        panic!("expected an interrupted response body: {cut:?}");
    };
    assert!(!error.is_unsent());
    assert_eq!(
        error
            .into_inner()
            .downcast_ref::<fongo_sync_http::Failure>(),
        Some(&fongo_sync_http::Failure::Body)
    );
    assert_eq!(server.count(Endpoint::ChunkDown), 3);
    assert_eq!(target.partials_of(&file), saved);
    assert!(!target.holds(&file));
    assert!(matches!(
        reader.file_status(library, &[file]).await.unwrap()[0],
        FileStatus::ToDownload {
            chunks_done: 1,
            chunks: 2,
            refused: None,
            ..
        }
    ));
    // The clock is still frozen. No lease or backoff should block the retry.
    let received = reader
        .download(&http(), &credentials, &target, clock, 1)
        .await
        .unwrap();
    assert_eq!(
        (received.done, received.waiting, received.bytes),
        (1, 0, last)
    );
    assert_eq!(server.count(Endpoint::ChunkDown), 4);
    assert_eq!(target.get(&file).as_deref(), Some(bytes.as_slice()));
    assert!(target.partials_of(&file).is_empty());
    assert_eq!(
        reader.file_status(library, &[file]).await.unwrap(),
        [FileStatus::Idle]
    );
}

/// The receiving app can see the reference before the sender finishes.
/// Exercise a cancelled request and lost acknowledgements after storage.
#[tokio::test]
async fn two_libraries_recover_an_upload_without_resending_stored_chunks() {
    let mut bytes = vec![73; fongo_sync_client::protocol::FILE_CHUNK_LEN];
    bytes.extend_from_slice(b"second chunk");
    for lost_reply in [None, Some(Endpoint::ChunkUp), Some(Endpoint::Complete)] {
        let (server, a, b, source, file) = synced_cover(&bytes).await;
        let target = MemStore::new();
        let clock = || server.time();
        let mut sender = a.library.connect().await.unwrap();
        {
            let transfer = upload(
                &mut sender,
                a.library.replica(),
                &server,
                &a.credentials,
                &source,
                clock,
                1,
            );
            if let Some(endpoint) = lost_reply {
                server.reset_after(endpoint, 1);
                assert!(matches!(transfer.await, Err(ClientError::Transport(_))));
            } else {
                server.hold_nth_on(Endpoint::ChunkUp, 2);
                tokio::select! {
                    result = transfer => panic!("expected second chunk: {result:?}"),
                    () = server.held() => {}
                }
                server.release();
            }
        }
        sender.close().await.unwrap();
        let complete = lost_reply == Some(Endpoint::Complete);
        assert_eq!(server.files(), usize::from(complete));
        assert_eq!(
            server.count(Endpoint::ChunkUp),
            if complete { 2 } else { 1 }
        );
        b.sync(&server).await.unwrap();
        let mut receiver = b.library.connect().await.unwrap();
        if !complete {
            let early = download(
                &mut receiver,
                b.library.replica(),
                &server,
                &b.credentials,
                &target,
                clock,
                1,
            )
            .await
            .unwrap();
            assert_eq!((early.parked, early.bytes), (1, 0));
            let requests = server.requests();
            let id = b.credentials.library_id();
            let page = b.library.queued_downloads_page(id, None, 1).await.unwrap();
            let status = b.library.file_status(id, &[file]).await.unwrap()[0];
            assert!(matches!(
                status,
                FileStatus::ToDownload {
                    chunks: 2,
                    chunks_done: 0,
                    refused: Some(_),
                    ..
                }
            ));
            assert_eq!(page, [(file, status)]);
            assert_eq!(server.requests(), requests);
            assert_eq!(server.count(Endpoint::ChunkDown), 0);
            assert!(!target.holds(&file));
        }
        source.crash(false);
        let (writer, credentials) = a.reopen().await;
        let mut sender = writer.connect().await.unwrap();
        // A cancelled transfer retains its lease until expiry.
        if lost_reply.is_none() {
            let busy = upload(
                &mut sender,
                writer.replica(),
                &server,
                &credentials,
                &source,
                clock,
                1,
            )
            .await
            .unwrap();
            assert_eq!((busy.done, busy.bytes), (0, 0));
        }
        server.advance(601);
        let resumed = upload(
            &mut sender,
            writer.replica(),
            &server,
            &credentials,
            &source,
            clock,
            1,
        )
        .await
        .unwrap();
        assert_eq!((resumed.done, resumed.waiting), (1, 0), "{lost_reply:?}");
        let remaining = if complete {
            0
        } else {
            file.layout().unwrap().stored_chunk_len(1).unwrap()
        };
        assert_eq!(resumed.bytes, remaining);
        assert_eq!(server.count(Endpoint::ChunkUp), 2);
        assert_eq!(server.files(), 1);
        // The receiving device's first refusal waits an hour.
        if !complete {
            server.advance(3600 - 601);
        }
        let received = download(
            &mut receiver,
            b.library.replica(),
            &server,
            &b.credentials,
            &target,
            clock,
            1,
        )
        .await
        .unwrap();
        assert_eq!((received.done, received.waiting), (1, 0));
        assert_eq!(target.get(&file).as_deref(), Some(bytes.as_slice()));
        assert!(target.partials_of(&file).is_empty());
    }
}

/// Finishing a page removes its rows. The next page must still start
/// after the last reference, even when the store and app both restarted.
#[tokio::test]
async fn offline_recovery_pages_survive_removal_of_completed_rows() {
    let (server, a, b, source, first) = synced_cover(b"first").await;
    let mut files = vec![first];
    for title in ["second", "third"] {
        let file = source.put(title.as_bytes());
        sqlx::query("INSERT INTO books (title, cover) VALUES (?, ?)")
            .bind(title)
            .bind(file.encode())
            .execute(&mut a.conn().await)
            .await
            .unwrap();
        files.push(file);
    }
    files.sort_by_key(|f| (f.hash, f.size));
    a.sync(&server).await.unwrap();
    let clock = || server.time();
    let report = upload(
        &mut a.conn().await,
        a.library.replica(),
        &server,
        &a.credentials,
        &source,
        clock,
        3,
    )
    .await
    .unwrap();
    assert_eq!(report.done, 3);
    b.sync(&server).await.unwrap();
    let target = MemStore::new();
    for _ in &files {
        let gate = target.gate(store::Step::Accept);
        let mut conn = b.conn().await;
        tokio::select! {
            result = download(&mut conn, b.library.replica(), &server, &b.credentials, &target, clock, 1) =>
                panic!("expected a file awaiting acceptance: {result:?}"),
            () = gate.reached() => {}
        }
        conn.close().await.unwrap();
    }
    let requests = server.requests();
    target.crash(false);
    server.advance(601);
    let (reader, credentials) = b.reopen().await;
    let library = credentials.library_id();
    // The queue records all verified chunks, but the file is still
    // awaiting publication. Keep the display cursor across recovery.
    let pending = reader
        .queued_downloads_page(library, None, 2)
        .await
        .unwrap();
    let verified = FileStatus::ToDownload {
        chunks_done: 1,
        chunks: 1,
        requested: false,
        refused: None,
    };
    assert_eq!(pending, [(files[0], verified), (files[1], verified)]);
    assert!(files.iter().all(|file| !target.holds(file)));
    let page = reader
        .recover_downloads(library, &target, clock, None, 2)
        .await
        .unwrap();
    assert_eq!(
        page,
        [(files[0], FileStatus::Idle), (files[1], FileStatus::Idle)]
    );
    assert!(!target.holds(&files[2]));
    assert_eq!(
        reader
            .queued_downloads_page(library, Some(pending[1].0), 2)
            .await
            .unwrap(),
        [(files[2], verified)]
    );
    let next = reader
        .recover_downloads(library, &target, clock, Some(page[1].0), 2)
        .await
        .unwrap();
    assert_eq!(next, [(files[2], FileStatus::Idle)]);
    assert!(
        reader
            .queued_downloads_page(library, None, 2)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        reader
            .recover_downloads(library, &target, clock, None, 2)
            .await
            .unwrap()
            .is_empty()
    );
    for file in files {
        assert_eq!(target.get(&file), source.get(&file));
    }
    assert_eq!(server.requests(), requests);
}

async fn recover_cover(bytes: &[u8]) {
    use store::Step;

    let (server, a, b, source, file) = synced_cover(bytes).await;
    let library = b.credentials.library_id();
    let target = MemStore::new();
    let resume = file.layout().unwrap().chunk_count() > 1;
    let clock = || server.time();
    upload(
        &mut a.library.connect().await.unwrap(),
        a.library.replica(),
        &server,
        &a.credentials,
        &source,
        clock,
        1,
    )
    .await
    .unwrap();
    b.sync(&server).await.unwrap();
    let mut conn = b.library.connect().await.unwrap();
    let cover: Vec<u8> = sqlx::query_scalar("SELECT cover FROM books")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(cover, file.encode());
    {
        let mut transfer = Box::pin(download(
            &mut conn,
            b.library.replica(),
            &server,
            &b.credentials,
            &target,
            clock,
            1,
        ));
        if resume {
            server.hold_nth_on(Endpoint::ChunkDown, 2);
            tokio::select! {
                result = &mut transfer => panic!("download did not request chunk two: {result:?}"),
                () = server.held() => {}
            }
            drop(transfer);
            server.release();
            assert_eq!(server.count(Endpoint::ChunkDown), 1);
        } else {
            let gate = target.gate(Step::Accept);
            tokio::select! {
                result = &mut transfer => panic!("download did not reach acceptance: {result:?}"),
                () = gate.reached() => {}
            }
        }
    }
    conn.close().await.unwrap();
    target.crash(false);
    assert!(!target.holds(&file));
    let requests = server.requests();
    let (reader, credentials) = b.reopen().await;
    // The interrupted transfer still has a live lease.
    assert!(
        reader
            .recover_downloads(library, &target, clock, None, 1)
            .await
            .unwrap()
            .is_empty()
    );
    server.advance(601);
    assert!(
        reader
            .recover_downloads(library, &target, clock, None, 0)
            .await
            .unwrap()
            .is_empty()
    );
    let page = reader
        .recover_downloads(library, &target, clock, None, 1)
        .await
        .unwrap();
    assert_eq!(page.len(), 1);
    let (recovered, status) = page[0];
    assert_eq!(recovered, file);
    assert!(
        reader
            .recover_downloads(library, &target, clock, Some(recovered), 1)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        reader.file_status(library, &[file, file]).await.unwrap(),
        [status; 2]
    );
    let mut conn = reader.connect().await.unwrap();
    assert_eq!(server.requests(), requests);
    if resume {
        assert!(
            matches!(
                status,
                FileStatus::ToDownload {
                    chunks_done: 1,
                    chunks: 2,
                    ..
                }
            ),
            "{status:?}"
        );
        assert!(!target.holds(&file));
        // A second store restart must preserve the recovered prefix too.
        target.crash(false);
        let report = download(
            &mut conn,
            reader.replica(),
            &server,
            &credentials,
            &target,
            clock,
            1,
        )
        .await
        .unwrap();
        assert_eq!((report.done, report.waiting), (1, 0));
        assert_eq!(server.count(Endpoint::ChunkDown), 2);
        assert_eq!(
            report.bytes,
            file.layout().unwrap().stored_chunk_len(1).unwrap()
        );
    } else {
        assert_eq!(status, FileStatus::Idle);
    }
    assert_eq!(
        fongo_sync_client::file_status(&mut conn, library, &[file])
            .await
            .unwrap(),
        [FileStatus::Idle]
    );
    assert_eq!(target.get(&file).as_deref(), Some(bytes));
    assert!(target.partials_of(&file).is_empty());
    assert!(
        reader
            .recover_downloads(library, &target, clock, None, 10)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn standalone_collection_keeps_files_on_open_and_settle() {
    let server = TestServer::new();
    for reopen in [false, true] {
        let a = shelf("standalone", new_library(&server).await.unwrap()).await;
        a.shelve(1).await;
        a.sync(&server).await.unwrap();
        let id = a.credentials.library_id();
        let requests = server.requests();
        let cover = FileRef::of(b"replacement");
        sqlx::query("UPDATE books SET cover = ?")
            .bind(cover.encode())
            .execute(&mut a.conn().await)
            .await
            .unwrap();
        if reopen {
            let config = Config::new(options(&a.dir.join("library.db")), registry());
            let opened = Library::open(config, (), &()).await.unwrap();
            assert!(opened.problem.is_none(), "{:?}", opened.problem);
        } else {
            a.library.settle().await.unwrap();
        }
        assert_eq!(queued(&a, id, cover).await, 1);
        assert_eq!(
            a.count("SELECT count(*) FROM main.fongo_client_retiring")
                .await,
            1
        );
        assert_eq!(server.requests(), requests);
    }
}

#[tokio::test]
async fn standalone_collection_follows_a_move_and_never_guesses_between_libraries() {
    let server = TestServer::new();
    let a = shelf("standalone-move", new_library(&server).await.unwrap()).await;
    a.shelve(1).await;
    a.library.settle().await.unwrap();
    assert_eq!(
        a.count("SELECT count(*) FROM sqlite_master WHERE name LIKE 'fongo_client_%'")
            .await,
        0
    );
    a.sync(&server).await.unwrap();
    let old = a.credentials.library_id();
    let next = new_library(&server).await.unwrap().library_id();
    fongo_sync_client::move_to_library_and_discard(
        &mut a.conn().await,
        a.library.replica(),
        old,
        next,
    )
    .await
    .unwrap();
    let cover = FileRef::of(b"after move");
    sqlx::query("UPDATE books SET cover = ?")
        .bind(cover.encode())
        .execute(&mut a.conn().await)
        .await
        .unwrap();
    a.library.settle().await.unwrap();
    assert_eq!(queued(&a, next, cover).await, 1);
    assert_eq!(queued(&a, old, cover).await, 0);
    let other = new_library(&server).await.unwrap().library_id();
    sqlx::query("INSERT INTO main.fongo_client_state (library) VALUES (?)")
        .bind(&other.0[..])
        .execute(&mut a.conn().await)
        .await
        .unwrap();
    let unknown = FileRef::of(b"unknown");
    sqlx::query("UPDATE books SET cover = ?")
        .bind(unknown.encode())
        .execute(&mut a.conn().await)
        .await
        .unwrap();
    a.library.settle().await.unwrap();
    for id in [old, next, other] {
        assert_eq!(queued(&a, id, unknown).await, 0);
    }
}

/// A later layout may move or reshape the table that used to name the
/// library. Its absence is not evidence that file queues are unnecessary.
#[tokio::test]
async fn offline_collection_preserves_file_edits_when_client_state_moves() {
    use fongo_sync_app::Problem;

    let server = TestServer::new();
    let a = shelf("newer-file-owner", new_library(&server).await.unwrap()).await;
    a.sync(&server).await.unwrap();
    let requests = server.requests();
    let layout = a.count("SELECT layout FROM fongo_client_meta").await;
    a.shelve(1).await;
    a.exec("UPDATE fongo_client_meta SET layout = 9999").await;
    a.exec("ALTER TABLE fongo_client_state RENAME TO future_state")
        .await;
    let result = a.library.settle().await;
    assert!(
        matches!(
            result,
            Err(Problem::Files(ClientError::NewerClientTables {
                found: 9999,
                ..
            }))
        ),
        "{result:?}"
    );
    let mut conn = a.conn().await;
    assert_eq!(
        a.library
            .replica()
            .uncollected_rows(&mut conn, 10)
            .await
            .unwrap(),
        1
    );
    assert!(
        a.library
            .replica()
            .outbox(&mut conn, 100)
            .await
            .unwrap()
            .changes
            .is_empty()
    );
    a.exec("ALTER TABLE future_state RENAME TO fongo_client_state")
        .await;
    a.exec(&format!("UPDATE fongo_client_meta SET layout = {layout}"))
        .await;
    a.library.settle().await.unwrap();
    assert_eq!(
        queued(&a, a.credentials.library_id(), FileRef::of(b"cover 1")).await,
        1
    );
    assert_eq!(server.requests(), requests);
}

#[tokio::test]
async fn offline_maintenance_checks_client_layout_before_interpreting_membership() {
    use fongo_sync_app::{Ended, Stop, SyncFailure};

    let server = TestServer::new();
    let a = shelf("newer-membership", new_library(&server).await.unwrap()).await;
    a.sync(&server).await.unwrap();
    let requests = server.requests();
    a.exec("UPDATE fongo_client_meta SET layout = 9999").await;
    a.exec("ALTER TABLE fongo_client_state RENAME COLUMN library TO future_id")
        .await;
    let id = a.credentials.library_id();
    let rescan = a
        .library
        .rescan(id, || server.time(), None)
        .await
        .unwrap_err();
    let purge = a.purge(&server, u64::MAX).await.unwrap_err();
    for error in [rescan, purge] {
        assert!(
            matches!(
                error,
                SyncError::Client(ClientError::NewerClientTables { found: 9999, .. })
            ),
            "{error:?}"
        );
        assert_eq!(error.ended(), Ended::Stopped(Stop::NeedsUpdate));
    }
    assert_eq!(server.requests(), requests);
}

#[tokio::test]
async fn standalone_collection_retries_after_a_queue_failure() {
    use fongo_sync_app::Problem;
    let server = TestServer::new();
    let a = shelf("standalone-retry", new_library(&server).await.unwrap()).await;
    a.sync(&server).await.unwrap();
    let id = a.credentials.library_id();
    a.shelve(1).await;
    a.exec(
        "CREATE TRIGGER reject_download BEFORE INSERT ON fongo_client_downloads
            BEGIN SELECT RAISE(ABORT, 'queue unavailable'); END",
    )
    .await;
    let config = Config::new(options(&a.dir.join("library.db")), registry());
    let opened = Library::open(config, (), &()).await.unwrap();
    assert!(
        matches!(opened.problem, Some(Problem::Files(_))),
        "{:?}",
        opened.problem
    );
    assert!(matches!(
        opened.library.settle().await,
        Err(Problem::Files(_))
    ));
    let mut conn = a.conn().await;
    let replica = opened.library.replica();
    assert_eq!(replica.uncollected_rows(&mut conn, 10).await.unwrap(), 1);
    assert!(
        replica
            .outbox(&mut conn, 100)
            .await
            .unwrap()
            .changes
            .is_empty()
    );
    a.exec("DROP TRIGGER reject_download").await;
    opened.library.settle().await.unwrap();
    assert_eq!(queued(&a, id, FileRef::of(b"cover 1")).await, 1);
    assert!(
        !replica
            .outbox(&mut conn, 100)
            .await
            .unwrap()
            .changes
            .is_empty()
    );
}

#[tokio::test]
async fn standalone_collection_protects_file_edits_across_migration() {
    use fongo_sync_app::{BoxError, Migrations, OpenError, Problem};

    struct AddBook;
    impl Migrations for AddBook {
        async fn pending(&self, conn: &mut SqliteConnection) -> Result<bool, BoxError> {
            Ok(
                sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM books WHERE title = 'new')")
                    .fetch_one(conn)
                    .await?,
            )
        }

        async fn run(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
            sqlx::query("INSERT INTO books (title, cover) VALUES ('new', ?)")
                .bind(FileRef::of(b"from migration").encode())
                .execute(conn)
                .await?;
            Ok(())
        }
    }

    let server = TestServer::new();
    let a = shelf("standalone-migrate", new_library(&server).await.unwrap()).await;
    a.sync(&server).await.unwrap();
    let id = a.credentials.library_id();
    let config = Config::new(options(&a.dir.join("library.db")), registry());
    a.shelve(1).await;
    a.exec(
        "CREATE TRIGGER reject_download BEFORE INSERT ON fongo_client_downloads
            BEGIN SELECT RAISE(ABORT, 'queue unavailable'); END",
    )
    .await;
    let failed = Library::open(config.clone(), (), &AddBook).await;
    assert!(
        matches!(failed, Err(OpenError::CannotPause(Problem::Files(_)))),
        "{failed:?}"
    );
    assert_eq!(a.count("SELECT count(*) FROM books").await, 1);
    assert_eq!(
        a.library
            .replica()
            .uncollected_rows(&mut a.conn().await, 10)
            .await
            .unwrap(),
        1
    );
    a.exec("DROP TRIGGER reject_download").await;
    let opened = Library::open(config, (), &AddBook).await.unwrap();
    assert!(opened.migrated);
    assert_eq!(queued(&a, id, FileRef::of(b"cover 1")).await, 1);
    assert_eq!(queued(&a, id, FileRef::of(b"from migration")).await, 1);
}

/// The first network request can fail after preparation committed. The
/// next round will see no new change for this cover, even after reopening.
#[tokio::test]
async fn preparing_a_round_saves_file_changes_before_the_first_request() {
    for suspended in [false, true] {
        let server = TestServer::new();
        let a = shelf("prepare-files", new_library(&server).await.unwrap()).await;
        a.shelve(1).await;
        a.sync(&server).await.unwrap();
        let mut conn = a.conn().await;
        if suspended {
            a.library.replica().suspend(&mut conn).await.unwrap();
        }
        let next = FileRef::of(b"replacement");
        sqlx::query("UPDATE books SET cover = ?")
            .bind(next.encode())
            .execute(&mut conn)
            .await
            .unwrap();
        conn.close().await.unwrap();
        server.unreachable_at(fongo_sync_testkit::Endpoint::Capabilities, 1);
        assert!(matches!(
            a.sync(&server).await,
            Err(SyncError::Client(ClientError::Transport(_)))
        ));
        let mut conn = a.conn().await;
        let id = a.credentials.library_id();
        assert_eq!(
            a.library
                .replica()
                .uncollected_rows(&mut conn, 10)
                .await
                .unwrap(),
            0
        );
        for (table, hash) in [
            ("retiring", FileRef::of(b"cover 1").hash),
            ("downloads", next.hash),
            ("named", next.hash),
        ] {
            let found: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
                "SELECT count(*) FROM main.fongo_client_{table} WHERE library = ? AND hash = ?"
            )))
            .bind(&id.0[..])
            .bind(&hash.0[..])
            .fetch_one(&mut conn)
            .await
            .unwrap();
            assert_eq!(found, 1, "{table}, suspended={suspended}");
        }
        let synced = a.sync(&server).await.unwrap();
        assert!(synced.sent() > 0);
        assert!(synced.rounds[0].prepared.files.added.is_empty());
    }
}

#[tokio::test]
async fn preparing_a_round_rolls_back_if_queueing_a_file_fails() {
    let server = TestServer::new();
    let a = shelf("prepare-rollback", new_library(&server).await.unwrap()).await;
    a.sync(&server).await.unwrap();
    a.shelve(1).await;
    a.exec(
        "CREATE TRIGGER reject_download BEFORE INSERT ON fongo_client_downloads
            BEGIN SELECT RAISE(ABORT, 'queue unavailable'); END",
    )
    .await;
    let requests = server.requests();
    let failed = a.sync(&server).await;
    assert!(matches!(failed, Err(SyncError::Client(_))), "{failed:?}");
    assert_eq!(server.requests(), requests);
    let mut conn = a.conn().await;
    let replica = a.library.replica();
    assert_eq!(replica.uncollected_rows(&mut conn, 10).await.unwrap(), 1);
    assert!(
        replica
            .outbox(&mut conn, 100)
            .await
            .unwrap()
            .changes
            .is_empty()
    );
    a.exec("DROP TRIGGER reject_download").await;
    let synced = a.sync(&server).await.unwrap();
    assert_eq!(
        synced.rounds[0].prepared.files.automatic,
        [FileRef::of(b"cover 1")]
    );
    assert!(synced.sent() > 0);
}

#[tokio::test]
async fn rescan_commits_the_file_queue_and_outbox_together() {
    let server = TestServer::new();
    let a = shelf("rescan-files", new_library(&server).await.unwrap()).await;
    let id = a.credentials.library_id();
    a.shelve(1).await;
    a.sync(&server).await.unwrap();
    let requests = server.requests();
    let next = FileRef::of(b"new cover");
    let mut conn = a.conn().await;
    sqlx::query("UPDATE books SET cover = ?")
        .bind(next.encode())
        .execute(&mut conn)
        .await
        .unwrap();
    let replica = a.library.replica();
    let pending =
        async |conn: &mut SqliteConnection| replica.outbox(conn, u32::MAX).await.unwrap().changes;
    let before = pending(&mut conn).await;
    a.exec(
        "CREATE TRIGGER reject_download BEFORE INSERT ON fongo_client_downloads
            BEGIN SELECT RAISE(ABORT, 'queue unavailable'); END",
    )
    .await;
    let failed = a.library.rescan(id, || server.time(), None).await;
    assert!(matches!(failed, Err(SyncError::Client(_))), "{failed:?}");
    assert_eq!(pending(&mut conn).await, before);
    assert_eq!(replica.uncollected_rows(&mut conn, 10).await.unwrap(), 1);
    assert_eq!(
        a.count("SELECT count(*) FROM fongo_client_retiring").await,
        0
    );
    a.exec("DROP TRIGGER reject_download").await;
    let report = a.library.rescan(id, || server.time(), None).await.unwrap();
    assert_eq!(report.files.automatic, [next]);
    assert_eq!(report.files.dropped, [FileRef::of(b"cover 1").hash]);
    assert_eq!(
        a.count("SELECT count(*) FROM fongo_client_retiring").await,
        1
    );
    let queued: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM fongo_client_downloads WHERE library = ? AND hash = ?",
    )
    .bind(&id.0[..])
    .bind(&next.hash.0[..])
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(queued, 1);
    assert!(pending(&mut conn).await.len() > before.len());
    assert_eq!(server.requests(), requests);
}

/// A purge clears the covers of books deleted and collected, over as many steps as it takes,
/// notes the covers as candidates to retire, and leaves the clearings for the next sync to send;
/// another purge finds nothing more.
#[tokio::test]
async fn a_purge_clears_the_files_of_deleted_rows_and_notes_them() {
    let server = TestServer::new();
    let a = shelf("cleared", new_library(&server).await.unwrap()).await;
    a.shelve(450).await;
    a.sync(&server).await.unwrap();
    a.exec("DELETE FROM books WHERE id > 1").await;
    a.sync(&server).await.unwrap();
    assert_eq!(a.purge(&server, u64::MAX).await.unwrap(), 449);
    assert_eq!(
        a.count("SELECT count(*) FROM fongo_client_retiring").await,
        449,
        "every cover the rows named, a candidate"
    );
    assert_eq!(a.count("SELECT count(*) FROM books").await, 1);
    assert!(a.sync(&server).await.unwrap().sent() > 0);
    assert_eq!(a.purge(&server, u64::MAX).await.unwrap(), 0);
}

/// Rows deleted after `before`, and rows whose deletion is not yet collected, keep their files.
#[tokio::test]
async fn a_purge_leaves_rows_deleted_later_or_not_yet_collected() {
    let server = TestServer::new();
    let a = shelf("later", new_library(&server).await.unwrap()).await;
    a.shelve(2).await;
    a.sync(&server).await.unwrap();
    a.exec("DELETE FROM books WHERE id = 1").await;
    a.sync(&server).await.unwrap();
    assert_eq!(a.purge(&server, 1).await.unwrap(), 0, "deleted after");
    a.exec("DELETE FROM books WHERE id = 2").await;
    assert_eq!(
        a.purge(&server, u64::MAX).await.unwrap(),
        1,
        "the first only"
    );
}

/// A database sync was never turned on for has nothing to purge.
#[tokio::test]
async fn a_purge_of_a_library_that_does_not_sync_is_refused() {
    let dir = scratch("off");
    let mut conn = options(&dir.join("library.db")).connect().await.unwrap();
    sqlx::query("CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, cover BLOB)")
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    let config = Config::new(options(&dir.join("library.db")), registry());
    let library: Library = Library::open(config, (), &()).await.unwrap().library;
    let credentials = Credentials::for_new_library().unwrap();
    let refused = library
        .purge(credentials.library_id(), u64::MAX, || 0)
        .await;
    assert!(matches!(refused, Err(SyncError::Off)), "{refused:?}");
}

/// A purge keeps to the library's pacer: once its budget is spent, each step waits out the pause.
#[tokio::test]
async fn a_purge_leaves_the_write_lock_free_as_its_pacer_says() {
    let server = TestServer::new();
    let pause = Duration::from_millis(300);
    let pacer = Arc::new(Pacer::new(Duration::from_nanos(1), pause));
    let a = shelf_with("paced", new_library(&server).await.unwrap(), pacer).await;
    a.shelve(450).await;
    a.sync(&server).await.unwrap();
    a.exec("DELETE FROM books").await;
    a.sync(&server).await.unwrap();
    let started = Instant::now();
    assert_eq!(a.purge(&server, u64::MAX).await.unwrap(), 450);
    assert!(
        started.elapsed() >= pause * 3,
        "three steps after the sync's, each after a pause: {:?}",
        started.elapsed()
    );
}

/// Holds up the first gap between a sync's transactions, with none of them open, and says when.
struct Gap {
    entered: Arc<tokio::sync::Notify>,
    held: bool,
}

impl Apply for Gap {
    async fn between(&mut self, _conn: &mut SqliteConnection) -> Result<(), ClientError> {
        if !self.held {
            self.held = true;
            self.entered.notify_one();
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        Ok(())
    }
}

/// A purge waits for a sync of the library in this process to end, even where the sync holds no
/// transaction open.
#[tokio::test]
async fn a_purge_waits_for_a_sync_under_way() {
    let server = TestServer::new();
    let a = shelf("turn", new_library(&server).await.unwrap()).await;
    a.shelve(1).await;
    a.sync(&server).await.unwrap();
    a.exec("UPDATE books SET title = 'Romola'").await;
    let entered = Arc::new(tokio::sync::Notify::new());
    let mut gap = Gap {
        entered: entered.clone(),
        held: false,
    };
    let sync = async {
        let synced = a
            .library
            .sync(&server, &a.credentials, || server.time(), &mut gap)
            .await;
        (synced, Instant::now())
    };
    let purge = async {
        entered.notified().await;
        let purged = a.purge(&server, u64::MAX).await;
        (purged, Instant::now())
    };
    let ((synced, synced_at), (purged, purged_at)) = tokio::join!(sync, purge);
    synced.unwrap();
    purged.unwrap();
    assert!(purged_at > synced_at);
}

/// A purge waits out its pacer's pause between steps outside the library's turn: a sync asked
/// meanwhile goes before the next step, rather than behind the pause and the step, and the next
/// step waits out the pause after the sync.
#[tokio::test]
async fn a_sync_asked_between_a_purges_steps_goes_before_the_next() {
    let server = TestServer::new();
    let pause = Duration::from_millis(500);
    let pacer = Arc::new(Pacer::new(Duration::from_nanos(1), pause));
    let a = shelf_with("between", new_library(&server).await.unwrap(), pacer).await;
    a.shelve(800).await;
    a.sync(&server).await.unwrap();
    a.exec("DELETE FROM books").await;
    a.sync(&server).await.unwrap();
    let noted = "SELECT count(*) FROM fongo_client_retiring";
    let sync = async {
        let mut asked = 0;
        while asked == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
            asked = a.count(noted).await;
        }
        a.sync(&server).await.unwrap();
        let synced_at = Instant::now();
        let synced = a.count(noted).await;
        while a.count(noted).await == synced {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        (asked, synced, synced_at.elapsed())
    };
    let (purged, (asked, synced, next_step)) = tokio::join!(a.purge(&server, u64::MAX), sync);
    assert_eq!(purged.unwrap(), 800);
    assert!(asked < 800, "asked after the first step: {asked}");
    assert_eq!(
        synced, asked,
        "no step between the sync's asking and its end"
    );
    assert!(
        next_step >= pause.mul_f32(0.9),
        "the next step after a pause from the sync's end: {next_step:?}"
    );
}

/// `before` is in seconds, as `now` is: a purge before a day ago clears nothing deleted now, and
/// one before a day ahead clears it. One more than a day ahead, as now in milliseconds is, is
/// refused, clearing nothing.
#[tokio::test]
async fn a_purge_takes_its_time_in_seconds() {
    let server = TestServer::new();
    let a = shelf("seconds", new_library(&server).await.unwrap()).await;
    a.shelve(3).await;
    a.sync(&server).await.unwrap();
    a.exec("DELETE FROM books").await;
    a.sync(&server).await.unwrap();
    // A tick between calls turns the first refused second into an allowed one.
    let now = server.time();
    server.set_time(Some(now));
    let day = 24 * 60 * 60;
    assert_eq!(a.purge(&server, now - day).await.unwrap(), 0);
    for ahead in [now * 1000, now + day + 1] {
        let refused = a.purge(&server, ahead).await;
        assert!(
            matches!(refused, Err(SyncError::PurgeAhead { before, now: at }) if before == ahead && at == now),
            "{refused:?}"
        );
    }
    assert_eq!(a.purge(&server, now + day).await.unwrap(), 3);
}

/// A purge whose library was left between two of its steps, and another made, stops there: it
/// clears nothing of the other library's deleted rows, and keeps no state of its own library in
/// the database.
#[tokio::test]
async fn a_purge_stops_where_its_library_was_left_between_its_steps() {
    let server = TestServer::new();
    let pause = Duration::from_millis(1000);
    let pacer = Arc::new(Pacer::new(Duration::from_nanos(1), pause));
    let a = shelf_with("left-between", new_library(&server).await.unwrap(), pacer).await;
    a.shelve(800).await;
    a.sync(&server).await.unwrap();
    a.exec("DELETE FROM books").await;
    a.sync(&server).await.unwrap();
    let left = a.credentials.library_id();
    let other = new_library(&server).await.unwrap();
    // Another program, whose pacer the purge's does not hold back.
    let mut config = Config::new(options(&a.dir.join("library.db")), registry());
    config.state_dir = Some(a.dir.clone());
    let elsewhere: Library = Library::open(config, (), &()).await.unwrap().library;
    let sync_other = || async {
        elsewhere
            .sync(&server, &other, || server.time(), &mut ())
            .await
    };
    // Stop polling the purge as soon as a step has committed. Replacing the library
    // can then take as long as it needs without racing the end of the pacer's pause.
    let mut purge = std::pin::pin!(a.purge(&server, u64::MAX));
    let first_step = async {
        loop {
            let cleared = a.count("SELECT count(*) FROM fongo_client_retiring").await;
            if cleared > 0 {
                return cleared;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::select! {
        result = &mut purge => panic!("purge finished before the library was left: {result:?}"),
        cleared = first_step => assert!(cleared < 800, "already cleared {cleared}"),
    }
    let mut conn = a.conn().await;
    let replica = Replica::new(registry());
    replica.uninstall(&mut conn).await.unwrap();
    replica.install(&mut conn).await.unwrap();
    conn.close().await.unwrap();
    a.shelve(10).await;
    sync_other().await.unwrap();
    a.exec("DELETE FROM books").await;
    sync_other().await.unwrap();
    let purged = purge.await;
    assert!(matches!(purged, Err(SyncError::Off)), "{purged:?}");
    let mut conn = a.conn().await;
    let kept: i64 = sqlx::query_scalar("SELECT count(*) FROM fongo_client_state WHERE library = ?")
        .bind(&left.0[..])
        .fetch_one(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    assert_eq!(kept, 0, "no state of the library left");
    let cleared = elsewhere
        .purge(other.library_id(), u64::MAX, || server.time())
        .await
        .unwrap();
    assert_eq!(
        cleared, 10,
        "the other library's deleted rows were left to its own purge"
    );
}

#[cfg(unix)]
mod directory_store {
    use super::*;
    use fongo_sync_app::{
        CredentialStore, DirectoryPartial, DirectoryReader, DirectoryStore, IdentityFile,
        MembershipError,
    };
    use fongo_sync_client::{FileReader, FileStore, PartialFile, PartialToken, StoreError};
    use fongo_sync_http::{HttpTransport, Origin};
    use std::io::{self, Cursor, Read};
    use std::os::unix::fs::PermissionsExt;
    use std::process::{Command, Stdio};

    struct BeforePublish<'a> {
        store: &'a DirectoryStore,
        marked: tokio::sync::mpsc::Sender<PartialToken>,
    }

    impl FileStore for BeforePublish<'_> {
        type Reader = DirectoryReader;
        type Partial = DirectoryPartial;

        async fn open(&self, file: &FileRef) -> Result<Option<DirectoryReader>, StoreError> {
            self.store.open(file).await
        }
        async fn partial(
            &self,
            file: &FileRef,
            token: &PartialToken,
        ) -> Result<DirectoryPartial, StoreError> {
            self.store.partial(file, token).await
        }
        async fn reopen_partial(
            &self,
            file: &FileRef,
            token: &PartialToken,
        ) -> Result<Option<DirectoryPartial>, StoreError> {
            self.store.reopen_partial(file, token).await
        }
        async fn accept(&self, _: &FileRef, token: &PartialToken) -> Result<(), StoreError> {
            self.marked.send(*token).await.unwrap();
            std::future::pending().await
        }
        async fn discard(&self, file: &FileRef, token: &PartialToken) -> Result<(), StoreError> {
            self.store.discard(file, token).await
        }
    }

    async fn contents(store: &DirectoryStore, file: FileRef) -> Vec<u8> {
        let mut reader = store.open(&file).await.unwrap().unwrap();
        let mut result = Vec::new();
        let mut buf = vec![0; 65536];
        loop {
            let n = reader.read(&mut buf).await.unwrap();
            if n == 0 {
                return result;
            }
            result.extend_from_slice(&buf[..n]);
        }
    }

    #[tokio::test]
    async fn import_attachment_protects_the_reference_until_commit() {
        let server = TestServer::new();
        server.offer_files(true);
        let a = shelf("import", new_library(&server).await.unwrap()).await;
        let other = open_device(&a.dir).await;
        let dir = tempfile::tempdir().unwrap();
        let store = DirectoryStore::new(dir.path()).await.unwrap();
        let requests = server.requests();
        let ready = tokio::sync::Notify::new();
        let resume = tokio::sync::Notify::new();
        let bytes = b"offline cover";
        let file = FileRef::of(bytes);
        let mut saving = Box::pin(a.library.import_attachment(
            &store,
            Cursor::new(bytes),
            async |conn, cover| {
                let row = sqlx::query("INSERT INTO books (title, cover) VALUES ('Romola', ?)")
                    .bind(cover.encode())
                    .execute(conn)
                    .await?;
                ready.notify_one();
                resume.notified().await;
                Ok(row.last_insert_rowid())
            },
        ));
        tokio::select! {
            result = &mut saving => panic!("expected an uncommitted row: {result:?}"),
            () = ready.notified() => {}
        }
        assert_eq!(contents(&store, file).await, bytes);
        assert_eq!(a.count("SELECT count(*) FROM books").await, 0);
        for library in [&a.library, &other] {
            assert!(matches!(
                library
                    .evict(&server, &a.credentials, &store, || server.time(), file)
                    .await,
                Err(SyncError::Busy)
            ));
        }
        resume.notify_one();
        assert_eq!(saving.await.unwrap(), (file, 1));
        assert_eq!(a.count("SELECT count(*) FROM books").await, 1);
        assert_eq!(server.requests(), requests);

        a.sync(&server).await.unwrap();
        assert_eq!(
            other
                .queued_uploads(a.credentials.library_id())
                .await
                .unwrap(),
            [file.hash]
        );
        let report = other
            .upload(&server, &a.credentials, &store, || server.time(), 1)
            .await
            .unwrap();
        assert_eq!(report.done, 1);
    }

    #[tokio::test]
    async fn cancelled_import_keeps_transfer_access_until_the_reader_finishes() {
        struct Paused {
            started: Option<tokio::sync::oneshot::Sender<()>>,
            resume: std::sync::mpsc::Receiver<()>,
        }
        impl Read for Paused {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                let Some(started) = self.started.take() else {
                    return Ok(0);
                };
                started.send(()).unwrap();
                self.resume.recv().map_err(io::Error::other)?;
                buf[0] = 42;
                Ok(1)
            }
        }

        let server = TestServer::new();
        let credentials = new_library(&server).await.unwrap();
        for shared in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let files = tempfile::tempdir().unwrap();
            let store = DirectoryStore::new(files.path()).await.unwrap();
            let library = new_device(dir.path()).await;
            let (library, other) = if shared {
                (library, open_device(dir.path()).await)
            } else {
                let config = Config::new(options(&dir.path().join("library.db")), registry());
                let local = Library::open(config, (), &()).await.unwrap().library;
                (local.clone(), local)
            };
            let (started, waiting) = tokio::sync::oneshot::channel();
            let (resume, paused) = std::sync::mpsc::channel();
            let mut import = Box::pin(library.import_attachment(
                &store,
                Paused {
                    started: Some(started),
                    resume: paused,
                },
                async |_, _| -> Result<(), sqlx::Error> { panic!("cancelled save") },
            ));
            tokio::select! {
                result = &mut import => panic!("expected a paused reader: {result:?}"),
                result = waiting => result.unwrap(),
            }
            drop(import);
            let file = FileRef::of(&[42]);
            let evict = || other.evict(&server, &credentials, &store, || server.time(), file);
            let blocked = evict().await;
            assert!(
                matches!(blocked, Err(SyncError::Busy)),
                "shared={shared}: {blocked:?}"
            );
            if shared {
                let migrating =
                    Library::open(upgrade_config(dir.path()), (), &Upgrade::default()).await;
                assert!(matches!(migrating, Err(OpenError::Busy)), "{migrating:?}");
            }
            resume.send(()).unwrap();
            // Once the worker releases transfer access the offline library
            // reaches the normal membership check.
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    match evict().await {
                        Err(SyncError::Busy) => tokio::task::yield_now().await,
                        Err(SyncError::Off) => break,
                        result => panic!("unexpected eviction: {result:?}"),
                    }
                }
            })
            .await
            .unwrap();
            assert_eq!(contents(&store, file).await, [42]);
            if shared {
                let opened = Library::open(upgrade_config(dir.path()), (), &Upgrade::default())
                    .await
                    .unwrap();
                assert!(opened.migrated);
            }
        }
    }

    #[tokio::test]
    async fn import_attachment_rolls_back_failed_or_cancelled_edits() {
        let dir = tempfile::tempdir().unwrap();
        let library = new_device(dir.path()).await;
        let files = tempfile::tempdir().unwrap();
        let store = DirectoryStore::new(files.path()).await.unwrap();
        let bytes = b"shared cover";
        let file = store.import(Cursor::new(bytes)).await.unwrap();
        let insert = async |conn: &mut SqliteConnection, cover: FileRef| {
            sqlx::query("INSERT INTO books (title, cover) VALUES ('Romola', ?)")
                .bind(cover.encode())
                .execute(conn)
                .await?;
            Ok::<(), sqlx::Error>(())
        };
        let result = library
            .import_attachment(&store, Cursor::new(bytes), async |conn, cover| {
                insert(conn, cover).await?;
                Err::<(), _>(sqlx::Error::RowNotFound)
            })
            .await;
        assert!(matches!(
            result,
            Err(SyncError::Client(ClientError::Database(_)))
        ));

        let ready = tokio::sync::Notify::new();
        let mut saving =
            Box::pin(
                library.import_attachment(&store, Cursor::new(bytes), async |conn, cover| {
                    insert(conn, cover).await?;
                    ready.notify_one();
                    std::future::pending::<Result<(), sqlx::Error>>().await
                }),
            );
        tokio::select! {
            result = &mut saving => panic!("expected a pending save: {result:?}"),
            () = ready.notified() => {}
        }
        drop(saving);
        let mut conn = library.connect().await.unwrap();
        let mut tx = conn.begin_with("BEGIN IMMEDIATE").await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM books")
                .fetch_one(&mut *tx)
                .await
                .unwrap(),
            0
        );
        tx.rollback().await.unwrap();
        assert_eq!(contents(&store, file).await, bytes);
    }

    #[tokio::test]
    async fn import_attachment_keeps_control_of_the_save_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let library = new_device(dir.path()).await;
        let files = tempfile::tempdir().unwrap();
        let store = DirectoryStore::new(files.path()).await.unwrap();
        let mut db = library.connect().await.unwrap();
        let bytes = b"cover";
        let insert = async |conn: &mut SqliteConnection, file: FileRef| {
            sqlx::query("INSERT INTO books (id, cover) VALUES (1, ?)")
                .bind(file.encode())
                .execute(conn)
                .await?;
            Ok::<(), sqlx::Error>(())
        };
        for statement in [
            "COMMIT",
            "ROLLBACK",
            "INSERT OR ROLLBACK INTO books (id) VALUES (1)",
        ] {
            let result = library
                .import_attachment(&store, Cursor::new(bytes), async |conn, file| {
                    insert(conn, file).await?;
                    // Even if a callback ignores an error, neither the original
                    // write nor a cached statement after rollback can escape.
                    let _ = sqlx::query(statement).execute(&mut *conn).await;
                    let _ = insert(conn, file).await;
                    Ok(())
                })
                .await;
            assert!(result.is_err(), "{statement}: {result:?}");
            assert_eq!(
                sqlx::query_scalar::<_, i64>("SELECT count(*) FROM books")
                    .fetch_one(&mut db)
                    .await
                    .unwrap(),
                0,
                "{statement}"
            );
        }
        // sqlx nested transactions are savepoints and still work.
        let (file, id) = library
            .import_attachment(&store, Cursor::new(bytes), async |conn, file| {
                let mut nested = conn.begin().await?;
                insert(&mut nested, file).await?;
                nested.commit().await?;
                Ok(1_i64)
            })
            .await
            .unwrap();
        let saved: Vec<u8> = sqlx::query_scalar("SELECT cover FROM books WHERE id = ?")
            .bind(id)
            .fetch_one(&mut db)
            .await
            .unwrap();
        assert_eq!(saved, file.encode());
        assert_eq!(contents(&store, file).await, bytes);
    }

    #[tokio::test]
    async fn a_commit_during_the_schema_check_invalidates_removal() {
        use fongo_sync_app::{BoxError, Hooks};
        use tokio::sync::Notify;

        #[derive(Default)]
        struct Pause {
            armed: std::sync::atomic::AtomicBool,
            reached: Notify,
            resume: Notify,
        }
        impl Hooks for Pause {
            async fn check_schema(&self, _: &mut SqliteConnection) -> Result<(), BoxError> {
                if self.armed.swap(false, Ordering::SeqCst) {
                    self.reached.notify_one();
                    self.resume.notified().await;
                }
                Ok(())
            }
        }

        let (server, a, b, source, file) = synced_cover(b"cover").await;
        let now = || server.time();
        a.library
            .upload(&server, &a.credentials, &source, now, 1)
            .await
            .unwrap();
        drop(b.library);
        let mut writer = options(&b.dir.join("library.db"))
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
            .connect()
            .await
            .unwrap();
        let reader = Library::open(on_demand_config(&b.dir), Pause::default(), &())
            .await
            .unwrap()
            .library;
        reader
            .sync(&server, &b.credentials, now, &mut ())
            .await
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let store = DirectoryStore::new(dir.path()).await.unwrap();
        reader
            .fetch(&server, &b.credentials, &store, now, file)
            .await
            .unwrap();
        let hashes = [file.hash];
        let advice = || reader.may_drop(&server, &b.credentials, now, &hashes);
        assert_eq!(advice().await.unwrap(), [true]);
        for evict in [false, true] {
            let gate = reader.hooks();
            gate.armed.store(true, Ordering::SeqCst);
            let mut check = Box::pin(async {
                if evict {
                    reader
                        .evict(&server, &b.credentials, &store, now, file)
                        .await
                        .unwrap()
                } else {
                    advice().await.unwrap()[0]
                }
            });
            tokio::select! {
                result = &mut check => panic!("missed schema check: {result}"),
                () = gate.reached.notified() => {}
            }
            // WAL lets a second opener upgrade while the first still sees
            // the old schema. No pending book edits would prevent eviction.
            let change = if evict {
                "PRAGMA user_version = 2"
            } else {
                "PRAGMA user_version = 1"
            };
            sqlx::query(change).execute(&mut writer).await.unwrap();
            gate.resume.notify_one();
            assert!(!check.await);
            assert_eq!(contents(&store, file).await, b"cover");
            assert_eq!(advice().await.unwrap(), [true]);
        }
    }

    #[tokio::test]
    async fn evict_only_the_checked_copy_and_fetch_it_again() {
        let bytes = b"on demand cover";
        let (server, a, b, source, file) = synced_cover(bytes).await;
        let clock = || server.time();
        let dir = tempfile::tempdir().unwrap();
        let store = DirectoryStore::new(dir.path()).await.unwrap();
        let id = store.ensure_id().await.unwrap();
        assert_eq!(store.import(Cursor::new(bytes)).await.unwrap(), file);
        // The only copy must stay while queued, then while named automatically.
        assert!(
            !a.library
                .evict(&server, &a.credentials, &store, clock, file)
                .await
                .unwrap()
        );
        assert_eq!(
            a.library
                .upload(&server, &a.credentials, &source, clock, 1)
                .await
                .unwrap()
                .done,
            1
        );
        assert!(
            !a.library
                .evict(&server, &a.credentials, &store, clock, file)
                .await
                .unwrap()
        );
        assert_eq!(contents(&store, file).await, bytes);

        drop(b.library);
        let reader = on_demand_reader(&b.dir).await;
        let dir = tempfile::tempdir().unwrap();
        let target = DirectoryStore::new(dir.path()).await.unwrap();
        let target_id = target.ensure_id().await.unwrap();
        let evict = || reader.evict(&server, &b.credentials, &target, clock, file);
        assert!(matches!(evict().await, Err(SyncError::Off)));
        reader
            .sync(&server, &b.credentials, clock, &mut ())
            .await
            .unwrap();
        let requests = server.requests();
        assert!(!evict().await.unwrap());
        assert_eq!(server.requests(), requests);
        let fetch = || reader.fetch(&server, &b.credentials, &target, clock, file);
        assert_eq!(fetch().await.unwrap(), FileStatus::Idle);
        server.drop_at(Endpoint::Query, 1);
        assert!(matches!(
            evict().await,
            Err(SyncError::Client(ClientError::Transport(_)))
        ));
        assert_eq!(contents(&target, file).await, bytes);

        server.hold_nth_on(Endpoint::Query, 1);
        let mut checking = Box::pin(evict());
        tokio::select! {
            result = &mut checking => panic!("expected a server check: {result:?}"),
            () = server.held() => {}
        }
        let refused = reader
            .import_attachment(&target, Cursor::new(b"do not publish"), async |_, _| Ok(()))
            .await;
        assert!(matches!(refused, Err(SyncError::Busy)));
        assert!(
            target
                .open(&FileRef::of(b"do not publish"))
                .await
                .unwrap()
                .is_none()
        );
        assert!(matches!(fetch().await, Err(SyncError::Busy)));
        assert_eq!(target.import(Cursor::new(bytes)).await.unwrap(), file);
        server.release();
        assert!(!checking.await.unwrap());
        assert_eq!(contents(&target, file).await, bytes);

        // An edit can start while the request is in flight. Even if the
        // check saw the earlier snapshot, eviction must see this commit.
        server.hold_nth_on(Endpoint::Query, 1);
        let mut checking = Box::pin(evict());
        tokio::select! {
            result = &mut checking => panic!("expected a server check: {result:?}"),
            () = server.held() => {}
        }
        let mut conn = reader.connect().await.unwrap();
        let mut tx = conn.begin().await.unwrap();
        sqlx::query("UPDATE books SET title = 'new title'")
            .execute(&mut *tx)
            .await
            .unwrap();
        server.release();
        let (result, committed) = tokio::join!(checking, tx.commit());
        committed.unwrap();
        assert!(!result.unwrap());
        assert_eq!(contents(&target, file).await, bytes);
        reader
            .sync(&server, &b.credentials, clock, &mut ())
            .await
            .unwrap();
        assert!(evict().await.unwrap());
        let reopened = DirectoryStore::reopen(dir.path(), target_id).await.unwrap();
        assert!(reopened.open(&file).await.unwrap().is_none());
        assert_eq!(fetch().await.unwrap(), FileStatus::Idle);
        assert_eq!(contents(&reopened, file).await, bytes);
        assert_eq!(store.ensure_id().await.unwrap(), id);
        assert_eq!(contents(&store, file).await, bytes);
    }

    #[tokio::test]
    async fn concurrent_setup_agrees_on_one_durable_directory_id() {
        let dir = tempfile::tempdir().unwrap();
        let a = DirectoryStore::new(dir.path()).await.unwrap();
        let b = DirectoryStore::new(dir.path()).await.unwrap();
        let (left, right, third) = tokio::join!(a.ensure_id(), b.ensure_id(), a.ensure_id());
        let id = left.unwrap();
        assert_eq!(id, right.unwrap());
        assert_eq!(id, third.unwrap());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
        let saved = serde_json::to_vec(&id).unwrap();
        drop((a, b));
        let restored = DirectoryStore::reopen(dir.path(), serde_json::from_slice(&saved).unwrap())
            .await
            .unwrap();
        assert_eq!(restored.ensure_id().await.unwrap(), id);
    }

    #[tokio::test]
    async fn checked_reopen_never_initializes_or_repairs_a_replacement() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("attachments");
        let old = root.path().join("original");
        std::fs::create_dir(&path).unwrap();
        let store = DirectoryStore::new(&path).await.unwrap();
        let file = store.import(Cursor::new(b"original")).await.unwrap();
        let id = store.ensure_id().await.unwrap();
        drop(store);
        std::fs::rename(&path, &old).unwrap();
        assert!(matches!(DirectoryStore::reopen(&path, id).await, Err(e) if e.is_not_now()));
        assert!(!path.exists());
        std::fs::create_dir(&path).unwrap();
        assert!(matches!(DirectoryStore::reopen(&path, id).await, Err(e) if e.is_not_now()));
        assert_eq!(std::fs::read_dir(&path).unwrap().count(), 0);
        let other = DirectoryStore::new(&path).await.unwrap();
        let other_id = other.ensure_id().await.unwrap();
        assert_ne!(id, other_id);
        assert!(matches!(DirectoryStore::reopen(&path, id).await, Err(e) if e.is_not_now()));
        assert_eq!(other.ensure_id().await.unwrap(), other_id);
        let marker = std::fs::read_dir(&path)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        for bytes in [vec![], vec![1; 15], vec![2; 17]] {
            std::fs::write(&marker, &bytes).unwrap();
            assert!(matches!(DirectoryStore::reopen(&path, id).await, Err(e) if !e.is_not_now()));
            assert!(other.ensure_id().await.is_err());
            assert_eq!(std::fs::read(&marker).unwrap(), bytes);
        }
        let original = DirectoryStore::reopen(&old, id).await.unwrap();
        assert_eq!(contents(&original, file).await, b"original");
    }

    #[tokio::test]
    async fn a_replacement_directory_cannot_take_over_an_open_store() {
        let root = tempfile::tempdir().unwrap();
        let location = root.path().join("attachments");
        let moved = root.path().join("moved");
        std::fs::create_dir(&location).unwrap();
        let store = DirectoryStore::new(&location).await.unwrap();
        let file = store.import(Cursor::new(b"original")).await.unwrap();
        let clone = store.clone();
        std::fs::rename(&location, &moved).unwrap();
        std::fs::create_dir(&location).unwrap();
        assert!(matches!(clone.open(&file).await, Err(e) if e.is_not_now()));
        assert!(matches!(store.import(io::empty()).await, Err(e) if e.is_not_now()));
        assert_eq!(std::fs::read_dir(&location).unwrap().count(), 0);
        std::fs::remove_dir(&location).unwrap();
        std::fs::rename(&moved, &location).unwrap();
        assert_eq!(contents(&clone, file).await, b"original");
    }

    #[tokio::test]
    async fn moving_the_store_during_import_leaves_the_replacement_untouched() {
        struct MoveDuringRead {
            root: PathBuf,
        }
        impl Read for MoveDuringRead {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                let path = self.root.join("attachments");
                let staged = std::fs::read_dir(&path)?.next().unwrap()?.file_name();
                std::fs::rename(&path, self.root.join("old"))?;
                std::fs::create_dir(&path)?;
                std::fs::write(path.join(staged), b"other import")?;
                Ok(0)
            }
        }
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("attachments");
        std::fs::create_dir(&path).unwrap();
        let store = DirectoryStore::new(&path).await.unwrap();
        let result = store
            .import(MoveDuringRead {
                root: root.path().to_owned(),
            })
            .await;
        assert!(matches!(result, Err(e) if e.is_not_now()));
        let entry = std::fs::read_dir(path).unwrap().next().unwrap().unwrap();
        assert!(entry.file_name().to_str().unwrap().starts_with(".import-"));
        assert_eq!(std::fs::read(entry.path()).unwrap(), b"other import");
    }

    async fn open_device(dir: &Path) -> Library {
        let mut config = Config::new(options(&dir.join("library.db")), registry());
        config.state_dir = Some(dir.to_owned());
        let opened = Library::open(config, (), &()).await.unwrap();
        assert!(opened.problem.is_none(), "{:?}", opened.problem);
        opened.library
    }

    async fn new_device(dir: &Path) -> Library {
        let mut conn = options(&dir.join("library.db")).connect().await.unwrap();
        sqlx::query("CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, cover BLOB)")
            .execute(&mut conn)
            .await
            .unwrap();
        conn.close().await.unwrap();
        open_device(dir).await
    }

    async fn initialize_store(dir: &Path) -> fongo_sync_app::DirectoryId {
        std::fs::create_dir(dir.join("files")).unwrap();
        let id = DirectoryStore::new(dir.join("files"))
            .await
            .unwrap()
            .ensure_id()
            .await
            .unwrap();
        std::fs::write(dir.join("store-id"), serde_json::to_vec(&id).unwrap()).unwrap();

        id
    }

    const CHILD: &str = "FONGO_TRANSFER_PROCESS_DIR";

    #[cfg(not(any(target_os = "espidf", target_os = "horizon", target_os = "redox")))]
    #[tokio::test]
    async fn cleanup_imports_waits_for_a_writer_process_to_exit() {
        use std::io::{BufRead, BufReader, Write};
        use std::os::unix::fs::symlink;

        struct ExitDuringRead;
        impl Read for ExitDuringRead {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                println!("import staged");
                io::stdout().flush()?;
                // Parent closes stdin after trying cleanup on the live file.
                assert_eq!(io::stdin().read(&mut [0])?, 0);
                std::process::exit(75);
            }
        }
        if let Some(path) = std::env::var_os(CHILD) {
            let store = DirectoryStore::new(Path::new(&path)).await.unwrap();
            let result = store
                .import(Cursor::new(b"unfinished").chain(ExitDuringRead))
                .await;
            panic!("expected interrupted import: {result:?}");
        }

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let store = DirectoryStore::new(root).await.unwrap();
        let id = store.ensure_id().await.unwrap();
        let file = store.import(Cursor::new(b"published")).await.unwrap();
        let keep = [
            ".import-01.2",
            ".import-1.2.bak",
            ".import-3.00",
            "download.part",
        ];
        for name in keep {
            std::fs::write(root.join(name), b"keep").unwrap();
        }
        std::fs::create_dir(root.join(".import-1.3")).unwrap();
        symlink("download.part", root.join(".import-1.4")).unwrap();
        std::fs::write(root.join(".import-1.5"), b"abandoned").unwrap();

        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "directory_store::cleanup_imports_waits_for_a_writer_process_to_exit",
                "--nocapture",
            ])
            .env(CHILD, root)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let output = BufReader::new(child.stdout.take().unwrap());
        assert!(
            output
                .lines()
                .any(|line| line.unwrap().ends_with("import staged"))
        );
        assert_eq!(store.cleanup_imports().await.unwrap(), None);
        assert!(root.join(".import-1.5").exists());
        drop(child.stdin.take());
        assert_eq!(child.wait().unwrap().code(), Some(75));

        let store = DirectoryStore::reopen(root, id).await.unwrap();
        assert_eq!(store.cleanup_imports().await.unwrap(), Some(2));
        assert_eq!(store.cleanup_imports().await.unwrap(), Some(0));
        assert_eq!(contents(&store, file).await, b"published");
        for name in keep {
            assert_eq!(std::fs::read(root.join(name)).unwrap(), b"keep");
        }
        assert!(root.join(".import-1.3").is_dir());
        assert!(root.join(".import-1.4").is_symlink());
        DirectoryStore::reopen(root, id).await.unwrap();
    }

    fn child_command(
        test: &str,
        dir: &Path,
        listener: &fongo_sync_testkit::HttpServer,
        time: u64,
    ) -> Command {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", test, "--nocapture"])
            .env(CHILD, dir)
            .env("FONGO_TRANSFER_ADDR", listener.addr().to_string())
            .env("FONGO_TRANSFER_TIME", time.to_string())
            .stdout(Stdio::null());
        command
    }

    async fn reopen_child(
        dir: &Path,
    ) -> (Library, HttpTransport, Credentials, DirectoryStore, u64) {
        let addr: std::net::SocketAddr = std::env::var("FONGO_TRANSFER_ADDR")
            .unwrap()
            .parse()
            .unwrap();
        assert!(addr.ip().is_loopback());
        let time = std::env::var("FONGO_TRANSFER_TIME")
            .unwrap()
            .parse()
            .unwrap();
        let identity = IdentityFile::new(dir).load().await.unwrap().unwrap();
        assert_eq!(identity.server, format!("http://{addr}"));
        let http = HttpTransport::new(Origin::parse(&identity.server).unwrap()).unwrap();
        let id = serde_json::from_slice(&std::fs::read(dir.join("store-id")).unwrap()).unwrap();
        let store = DirectoryStore::reopen(dir.join("files"), id).await.unwrap();
        (
            open_device(dir).await,
            http,
            identity.credentials,
            store,
            time,
        )
    }

    struct ExitAfterUpload {
        http: HttpTransport,
        endpoint: Endpoint,
        code: i32,
    }

    impl fongo_sync_client::Transport for ExitAfterUpload {
        async fn send(
            &self,
            request: fongo_sync_client::Request,
        ) -> Result<fongo_sync_client::Response, fongo_sync_client::TransportError> {
            let endpoint = Endpoint::of(&request);
            let response = self.http.send(request).await?;
            if endpoint == self.endpoint {
                assert!((200..300).contains(&response.status));
                // The server committed the request. The client never sees its reply.
                std::process::exit(self.code);
            }
            Ok(response)
        }
    }

    #[tokio::test]
    async fn resume_after_an_uploader_process_exits() {
        if let Some(path) = std::env::var_os(CHILD) {
            let (writer, http, credentials, source, time) = reopen_child(Path::new(&path)).await;
            let (endpoint, code) = match std::env::var("FONGO_UPLOAD_PHASE").unwrap().as_str() {
                "whole" => (Endpoint::Whole, 74),
                "chunk" => (Endpoint::ChunkUp, 72),
                "complete" => (Endpoint::Complete, 73),
                _ => panic!("unknown upload interruption"),
            };
            let transport = ExitAfterUpload {
                http,
                endpoint,
                code,
            };
            let result = writer
                .upload(&transport, &credentials, &source, || time, 1)
                .await;
            panic!("upload missed {endpoint:?}: {result:?}");
        }

        for bytes in [
            vec![],
            b"cover".to_vec(),
            vec![83; fongo_sync_client::protocol::FILE_CHUNK_LEN + 31],
        ] {
            check_upload_restart(bytes).await;
        }
    }

    async fn check_upload_restart(bytes: Vec<u8>) {
        let server = TestServer::new();
        server.offer_files(true);
        server.set_time(Some(server.time()));
        let listener = server.serve().unwrap();
        let http = HttpTransport::new(Origin::parse(&listener.url()).unwrap()).unwrap();
        let clock = || server.time();
        let sender = tempfile::tempdir().unwrap();
        let dir = sender.path();
        let identity = IdentityFile::new(dir);
        let writer = new_device(dir).await;
        let credentials = writer
            .create(&http, &listener.url(), &identity, None, clock)
            .await
            .unwrap()
            .credentials;
        let id = initialize_store(dir).await;
        let source = DirectoryStore::reopen(dir.join("files"), id).await.unwrap();

        let file = source.import(Cursor::new(bytes.clone())).await.unwrap();
        sqlx::query("INSERT INTO books (title, cover) VALUES ('Romola', ?)")
            .bind(file.encode())
            .execute(&mut writer.connect().await.unwrap())
            .await
            .unwrap();
        writer
            .sync_stored(&http, &identity, clock, &mut ())
            .await
            .unwrap();
        drop((writer, source));

        let receiver = tempfile::tempdir().unwrap();
        let reader = new_device(receiver.path()).await;
        let joined = reader
            .join(
                &http,
                &listener.url(),
                &IdentityFile::new(receiver.path()),
                &credentials.recovery_code(),
                clock,
            )
            .await
            .unwrap();
        reader
            .sync(&http, &joined.credentials, clock, &mut ())
            .await
            .unwrap();
        let target_id = initialize_store(receiver.path()).await;
        let target = DirectoryStore::reopen(receiver.path().join("files"), target_id)
            .await
            .unwrap();

        let whole = bytes.len() <= fongo_sync_client::protocol::FILE_CHUNK_LEN;
        let phases: &[(&str, i32, usize, usize)] = if whole {
            &[("whole", 74, 0, 1)]
        } else {
            &[("chunk", 72, 1, 0), ("complete", 73, 2, 1)]
        };
        for &(phase, exit, chunks, published) in phases {
            let status = child_command(
                "directory_store::resume_after_an_uploader_process_exits",
                dir,
                &listener,
                clock(),
            )
            .env("FONGO_UPLOAD_PHASE", phase)
            .status()
            .unwrap();
            assert_eq!(status.code(), Some(exit), "{phase}");
            assert_eq!(server.count(Endpoint::ChunkUp), chunks);
            assert_eq!(
                server.count(Endpoint::Complete),
                if whole { 0 } else { published }
            );
            assert_eq!(server.count(Endpoint::Whole), usize::from(whole));
            assert_eq!(server.files(), published);

            let writer = open_device(dir).await;
            let source = DirectoryStore::reopen(dir.join("files"), id).await.unwrap();
            let busy = writer
                .upload(&http, &credentials, &source, clock, 1)
                .await
                .unwrap();
            assert_eq!((busy.done, busy.waiting, busy.bytes), (0, 1, 0));
            assert_eq!(
                writer
                    .file_status(credentials.library_id(), &[file])
                    .await
                    .unwrap(),
                [FileStatus::ToUpload { refused: None }]
            );
            if published == 0 {
                let early = reader
                    .download(&http, &joined.credentials, &target, clock, 1)
                    .await
                    .unwrap();
                assert_eq!((early.parked, early.bytes), (1, 0));
                assert!(target.open(&file).await.unwrap().is_none());
            }
            server.advance(601);
        }
        let writer = open_device(dir).await;
        let source = DirectoryStore::reopen(dir.join("files"), id).await.unwrap();
        let report = writer
            .upload(&http, &credentials, &source, clock, 1)
            .await
            .unwrap();
        let resent = if whole {
            file.layout().unwrap().stored_chunk_len(0).unwrap()
        } else {
            0
        };
        assert_eq!((report.done, report.waiting, report.bytes), (1, 0, resent));
        assert_eq!(server.count(Endpoint::Whole), if whole { 2 } else { 0 });
        assert_eq!(server.count(Endpoint::ChunkUp), if whole { 0 } else { 2 });
        assert_eq!(server.count(Endpoint::Complete), usize::from(!whole));
        assert_eq!(server.files(), 1);
        // Automatic fields also queue the sender's own reference. The
        // download pass should find it on disk without requesting chunks.
        let local = writer
            .download(&http, &credentials, &source, clock, 1)
            .await
            .unwrap();
        assert_eq!((local.done, local.waiting, local.bytes), (1, 0, 0));
        assert_eq!(server.count(Endpoint::ChunkDown), 0);
        assert_eq!(
            writer
                .file_status(credentials.library_id(), &[file])
                .await
                .unwrap(),
            [FileStatus::Idle]
        );

        // Fetch immediately even if the earlier incomplete download triggered backoff.
        assert_eq!(
            reader
                .fetch(&http, &joined.credentials, &target, clock, file)
                .await
                .unwrap(),
            FileStatus::Idle
        );
        assert_eq!(contents(&target, file).await, bytes);
    }

    /// Exercise the OS lock and the SQLite lease independently. Exit the
    /// downloader without dropping its connection, file handles or lock.
    #[tokio::test]
    async fn resume_after_a_downloader_process_exits() {
        const EXIT: i32 = 71;
        if let Some(path) = std::env::var_os(CHILD) {
            let (reader, http, credentials, store, time) = reopen_child(Path::new(&path)).await;
            // Closing the pipe also terminates the child if the parent unwinds.
            std::thread::spawn(|| {
                let mut byte = [0];
                if io::stdin().read(&mut byte).unwrap() == 0 {
                    std::process::exit(EXIT);
                }
            });
            let result = reader
                .download(&http, &credentials, &store, || time, 1)
                .await;
            panic!("download ended before process exit: {result:?}");
        }

        let bytes = vec![37; fongo_sync_client::protocol::FILE_CHUNK_LEN + 29];
        let (server, sender, _, source, file) = synced_cover(&bytes).await;
        let listener = server.serve().unwrap();
        let http = HttpTransport::new(Origin::parse(&listener.url()).unwrap()).unwrap();
        let clock = || server.time();
        let sent = sender
            .library
            .upload(&http, &sender.credentials, &source, clock, 1)
            .await
            .unwrap();
        assert_eq!(sent.done, 1);

        let receiver = tempfile::tempdir().unwrap();
        let dir = receiver.path();
        let reader = new_device(dir).await;
        let identity = IdentityFile::new(dir);
        let joined = reader
            .join(
                &http,
                &listener.url(),
                &identity,
                &sender.credentials.recovery_code(),
                clock,
            )
            .await
            .unwrap();
        reader
            .sync_stored(&http, &identity, clock, &mut ())
            .await
            .unwrap();
        let library = joined.credentials.library_id();
        let id = initialize_store(dir).await;

        server.hold_nth_on(Endpoint::ChunkDown, 2);
        let mut child = child_command(
            "directory_store::resume_after_a_downloader_process_exits",
            dir,
            &listener,
            clock(),
        )
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
        tokio::select! {
            () = server.held() => {}
            status = async {
                loop {
                    if let Some(status) = child.try_wait().unwrap() { break status; }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            } => panic!("downloader exited before the second request: {status}"),
        }
        #[cfg(not(any(target_os = "espidf", target_os = "horizon", target_os = "redox")))]
        {
            let target = DirectoryStore::reopen(dir.join("files"), id).await.unwrap();
            assert!(matches!(
                reader.cleanup_downloads(library, &target).await,
                Err(SyncError::Busy)
            ));
        }
        // A second process may open the current schema, but a pending
        // update cannot change it while this download is using it.
        let ordinary = Library::open(upgrade_config(dir), (), &()).await.unwrap();
        assert!(!ordinary.migrated);
        assert!(matches!(
            Library::open(upgrade_config(dir), (), &Upgrade::default()).await,
            Err(OpenError::Busy)
        ));
        assert!(matches!(
            reader.leave_and_discard(&identity).await,
            Err(MembershipError::Busy)
        ));
        assert!(matches!(
            reader.finish_move(&identity, library).await,
            Err(MembershipError::Busy)
        ));
        assert!(matches!(
            reader.file_status(library, &[file]).await.unwrap()[0],
            FileStatus::ToDownload {
                chunks_done: 1,
                chunks: 2,
                ..
            }
        ));
        // wait closes the child's stdin. No Rust destructors run in the child.
        assert_eq!(child.wait().unwrap().code(), Some(EXIT));
        let exclusive = std::fs::OpenOptions::new()
            .write(true)
            .open(dir.join(fongo_sync_app::TRANSFER_LOCK_FILE))
            .unwrap();
        exclusive.try_lock().unwrap();
        drop(exclusive);

        let upgraded = Library::open(upgrade_config(dir), (), &Upgrade::default())
            .await
            .unwrap();
        assert!(upgraded.migrated);
        let reader = upgraded.library;
        let requests = server.requests();
        let target = DirectoryStore::reopen(dir.join("files"), id).await.unwrap();
        assert!(target.open(&file).await.unwrap().is_none());
        assert!(
            reader
                .recover_downloads(library, &target, clock, None, 1)
                .await
                .unwrap()
                .is_empty()
        );
        #[cfg(not(any(target_os = "espidf", target_os = "horizon", target_os = "redox")))]
        {
            // The live lease hides this file from recovery, but the queue
            // still owns its exact token. Only the abandoned copy may go.
            let root = dir.join("files");
            let partial = std::fs::read_dir(&root)
                .unwrap()
                .map(|e| e.unwrap().path())
                .find(|path| path.extension().is_some_and(|ext| ext == "part"))
                .unwrap();
            let reference = partial
                .file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .split_once('.')
                .unwrap()
                .0;
            let orphan = root.join(format!("{reference}.{}.part", "ab".repeat(16)));
            let malformed = root.join(format!("00.{}.part", "ab".repeat(16)));
            std::fs::write(&orphan, b"stale").unwrap();
            std::fs::write(&malformed, b"keep").unwrap();
            let other = fongo_sync_client::protocol::LibraryId([9; 16]);
            assert!(matches!(
                reader.cleanup_downloads(other, &target).await,
                Err(SyncError::Off)
            ));
            assert!(orphan.exists());
            assert_eq!(reader.cleanup_downloads(library, &target).await.unwrap(), 1);
            assert!(!orphan.exists());
            assert!(partial.exists());
            assert!(malformed.exists());
            assert_eq!(reader.cleanup_downloads(library, &target).await.unwrap(), 0);
        }
        server.advance(601);
        let page = reader
            .recover_downloads(library, &target, clock, None, 1)
            .await
            .unwrap();
        assert!(
            matches!(page.as_slice(), [(found, FileStatus::ToDownload { chunks_done: 1, chunks: 2, .. })] if *found == file)
        );
        assert_eq!(server.requests(), requests);
        server.release();
        let received = reader
            .download(&http, &joined.credentials, &target, clock, 1)
            .await
            .unwrap();
        assert_eq!((received.done, received.waiting), (1, 0));
        assert_eq!(
            received.bytes,
            file.layout().unwrap().stored_chunk_len(1).unwrap()
        );
        assert_eq!(contents(&target, file).await, bytes);
        reader.leave_and_discard(&identity).await.unwrap();
    }

    #[tokio::test]
    async fn wrong_length_published_files_are_repaired_by_download_and_fetch() {
        let bytes = b"restored cover";
        let (server, a, b, source, file) = synced_cover(bytes).await;
        let clock = || server.time();
        a.library
            .upload(&server, &a.credentials, &source, clock, 1)
            .await
            .unwrap();
        b.sync(&server).await.unwrap();
        let id = b.credentials.library_id();
        assert_eq!(queued(&b, id, file).await, 1);

        let dir = tempfile::tempdir().unwrap();
        let store = DirectoryStore::new(dir.path()).await.unwrap();
        assert_eq!(store.import(Cursor::new(bytes)).await.unwrap(), file);
        let path = std::fs::read_dir(dir.path())
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        // Simulate an incomplete backup restored under the published name.
        std::fs::write(&path, b"short").unwrap();
        let store = DirectoryStore::new(dir.path()).await.unwrap();
        let report = b
            .library
            .download(&server, &b.credentials, &store, clock, 1)
            .await
            .unwrap();
        assert_eq!(report.done, 1);
        assert_eq!(contents(&store, file).await, bytes);
        assert_eq!(queued(&b, id, file).await, 0);

        // A later oversized copy must not suppress an explicit request.
        // Keep those bytes on disk until a verified replacement is ready.
        let long = b"restored cover plus trailing bytes";
        std::fs::write(&path, long).unwrap();
        assert!(store.open(&file).await.unwrap().is_none());
        server.reset_after(Endpoint::ChunkDown, 1);
        let fetch = || {
            b.library
                .fetch(&server, &b.credentials, &store, clock, file)
        };
        assert!(matches!(
            fetch().await,
            Err(SyncError::Client(ClientError::Transport(_)))
        ));
        assert_eq!(queued(&b, id, file).await, 1);
        assert_eq!(std::fs::read(&path).unwrap(), long);
        assert_eq!(fetch().await.unwrap(), FileStatus::Idle);
        assert_eq!(contents(&store, file).await, bytes);
        assert_eq!(queued(&b, id, file).await, 0);
    }

    #[tokio::test]
    async fn verified_fetch_repairs_same_length_damage_after_the_first_buffer() {
        let bytes = vec![42; 65537];
        let (server, a, b, source, file) = synced_cover(&bytes).await;
        let clock = || server.time();
        a.library
            .upload(&server, &a.credentials, &source, clock, 1)
            .await
            .unwrap();
        b.sync(&server).await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let store = DirectoryStore::new(dir.path()).await.unwrap();
        assert_eq!(
            store.import(Cursor::new(bytes.clone())).await.unwrap(),
            file
        );
        let checked = store.clone().with_verification();
        assert_eq!(contents(&checked, file).await, bytes);
        let path = std::fs::read_dir(dir.path())
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let mut damaged = bytes.clone();
        *damaged.last_mut().unwrap() ^= 1;
        std::fs::write(&path, &damaged).unwrap();
        assert!(checked.clone().open(&file).await.unwrap().is_none());
        assert_eq!(contents(&store, file).await, damaged);

        let fetch = |store| b.library.fetch(&server, &b.credentials, store, clock, file);
        assert_eq!(fetch(&checked).await.unwrap(), FileStatus::Idle);
        assert_eq!(contents(&checked, file).await, bytes);
        assert_eq!(queued(&b, b.credentials.library_id(), file).await, 0);
        assert_eq!(server.count(Endpoint::ChunkDown), 1);
        assert_eq!(fetch(&checked).await.unwrap(), FileStatus::Idle);
        assert_eq!(server.count(Endpoint::ChunkDown), 1);

        // A later restore can lose bytes after the queue has been cleared.
        std::fs::write(&path, &damaged).unwrap();
        let id = b.credentials.library_id();
        let requests = server.requests();
        assert_eq!(
            b.library
                .queue_missing_downloads(id, &store, clock, None, 8)
                .await
                .unwrap()
                .0,
            0
        );
        assert_eq!(
            b.library
                .queue_missing_downloads(id, &checked, clock, None, 8)
                .await
                .unwrap()
                .0,
            1
        );
        assert_eq!(server.requests(), requests);
        let (library, credentials) = b.reopen().await;
        let checked = DirectoryStore::new(dir.path())
            .await
            .unwrap()
            .with_verification();
        let report = library
            .download(&server, &credentials, &checked, clock, 1)
            .await
            .unwrap();
        assert_eq!(report.done, 1);
        assert_eq!(contents(&checked, file).await, bytes);
    }

    #[tokio::test]
    async fn recover_a_verified_file_from_disk_without_the_server() {
        let bytes = vec![51; fongo_sync_client::protocol::FILE_CHUNK_LEN + 13];
        let (server, a, b, _, file) = synced_cover(&bytes).await;
        let source_dir = tempfile::tempdir().unwrap();
        let parent = tempfile::tempdir().unwrap();
        let target_dir = parent.path().join("attachments");
        std::fs::create_dir(&target_dir).unwrap();
        let source = DirectoryStore::new(source_dir.path()).await.unwrap();
        assert_eq!(
            source.import(Cursor::new(bytes.clone())).await.unwrap(),
            file
        );
        let clock = || server.time();
        let sent = upload(
            &mut a.conn().await,
            a.library.replica(),
            &server,
            &a.credentials,
            &source,
            clock,
            1,
        )
        .await
        .unwrap();
        assert_eq!(sent.done, 1);
        b.sync(&server).await.unwrap();

        let (token, id) = {
            let target = DirectoryStore::new(&target_dir).await.unwrap();
            let (marked, mut events) = tokio::sync::mpsc::channel(1);
            let gate = BeforePublish {
                store: &target,
                marked,
            };
            let mut conn = b.conn().await;
            let token = tokio::select! {
                result = download(&mut conn, b.library.replica(), &server, &b.credentials, &gate, clock, 1) =>
                    panic!("expected a verified partial file: {result:?}"),
                token = events.recv() => token.unwrap(),
            };
            conn.close().await.unwrap();
            assert!(target.open(&file).await.unwrap().is_none());
            assert!(
                target
                    .reopen_partial(&file, &token)
                    .await
                    .unwrap()
                    .is_some()
            );
            // Even a synced directory must not be accepted as a verified file.
            let partial = std::fs::read_dir(&target_dir)
                .unwrap()
                .next()
                .unwrap()
                .unwrap()
                .path();
            let saved = parent.path().join("saved-partial");
            std::fs::rename(&partial, &saved).unwrap();
            std::fs::create_dir(&partial).unwrap();
            assert!(target.reopen_partial(&file, &token).await.is_err());
            assert!(target.accept(&file, &token).await.is_err());
            assert!(target.open(&file).await.unwrap().is_none());
            std::fs::remove_dir(&partial).unwrap();
            // A short replacement has no published copy to fall back to.
            std::fs::write(&partial, b"short").unwrap();
            assert!(target.accept(&file, &token).await.is_err());
            assert!(target.open(&file).await.unwrap().is_none());
            target.discard(&file, &token).await.unwrap();
            std::fs::rename(&saved, &partial).unwrap();

            // A different directory at the same location must never receive
            // a partial file or cause a successful discard or acceptance.
            let moved = parent.path().join("moved");
            std::fs::rename(&target_dir, &moved).unwrap();
            std::fs::create_dir(&target_dir).unwrap();
            assert!(matches!(target.reopen_partial(&file, &token).await, Err(e) if e.is_not_now()));
            assert!(matches!(target.partial(&file, &token).await, Err(e) if e.is_not_now()));
            assert!(matches!(target.accept(&file, &token).await, Err(e) if e.is_not_now()));
            assert!(matches!(target.discard(&file, &token).await, Err(e) if e.is_not_now()));
            assert_eq!(std::fs::read_dir(&target_dir).unwrap().count(), 0);
            std::fs::remove_dir(&target_dir).unwrap();
            std::fs::rename(&moved, &target_dir).unwrap();
            (token, target.ensure_id().await.unwrap())
        };
        let requests = server.requests();
        server.advance(601);
        let (library, credentials) = b.reopen().await;
        let target = DirectoryStore::reopen(&target_dir, id).await.unwrap();
        let page = library
            .recover_downloads(credentials.library_id(), &target, clock, None, 8)
            .await
            .unwrap();
        assert_eq!(page, [(file, FileStatus::Idle)]);
        assert_eq!(server.requests(), requests);
        assert!(
            target
                .reopen_partial(&file, &token)
                .await
                .unwrap()
                .is_none()
        );
        // A wrapper using FileStore's default reopen_partial can recreate
        // an empty partial after publication. A late accept of the original
        // verified token must leave the published bytes intact.
        drop(target.partial(&file, &token).await.unwrap());
        target.accept(&file, &token).await.unwrap();
        assert_eq!(contents(&target, file).await, bytes);
        let (accepted, discarded) =
            tokio::join!(target.accept(&file, &token), target.discard(&file, &token));
        accepted.unwrap();
        discarded.unwrap();
        target.accept(&file, &token).await.unwrap();
        assert_eq!(contents(&target, file).await, bytes);
        // A same-length damaged partial must not replace the good copy.
        let checked = target.with_verification();
        let mut partial = checked.partial(&file, &token).await.unwrap();
        partial.truncate(file.size).await.unwrap();
        drop(partial);
        checked.accept(&file, &token).await.unwrap();
        assert_eq!(contents(&checked, file).await, bytes);
        checked.discard(&file, &token).await.unwrap();

        let entries: Vec<_> = std::fs::read_dir(&target_dir).unwrap().collect();
        assert_eq!(entries.len(), 2); // The published file and its store's ID.
        for entry in entries {
            assert_eq!(
                entry.unwrap().metadata().unwrap().permissions().mode() & 0o077,
                0
            );
        }
    }

    #[tokio::test]
    async fn recovery_does_not_create_a_partial_when_the_blob_is_missing() {
        let (server, _a, b, _source, file) = synced_cover(b"not uploaded yet").await;
        b.sync(&server).await.unwrap();
        let clock = || server.time();
        let dir = tempfile::tempdir().unwrap();
        let target = DirectoryStore::new(dir.path()).await.unwrap();
        let no_parts = || {
            assert!(std::fs::read_dir(dir.path()).unwrap().all(|entry| {
                entry
                    .unwrap()
                    .path()
                    .extension()
                    .is_none_or(|ext| ext != "part")
            }));
        };
        for _ in 0..2 {
            let report = download(
                &mut b.conn().await,
                b.library.replica(),
                &server,
                &b.credentials,
                &target,
                clock,
                1,
            )
            .await
            .unwrap();
            assert_eq!((report.done, report.parked), (0, 1));
            no_parts();
            let requests = server.requests();
            let page = b
                .library
                .recover_downloads(b.credentials.library_id(), &target, clock, None, 1)
                .await
                .unwrap();
            assert!(
                matches!(page.as_slice(), [(found, FileStatus::ToDownload { chunks_done: 0, .. })] if *found == file)
            );
            assert_eq!(server.requests(), requests);
            no_parts();
            server.advance(86_400);
        }
    }

    #[tokio::test]
    async fn reopen_a_partial_on_disk_and_resume_only_the_missing_chunk() {
        resume_from_disk(false).await;
    }

    #[tokio::test]
    async fn recovery_forgets_a_lost_prefix_without_recreating_it_on_disk() {
        resume_from_disk(true).await;
    }

    async fn resume_from_disk(lose_prefix: bool) {
        let bytes = vec![27; fongo_sync_client::protocol::FILE_CHUNK_LEN + 17];
        let (server, a, b, source, file) = synced_cover(&bytes).await;
        let clock = || server.time();
        let sent = upload(
            &mut a.conn().await,
            a.library.replica(),
            &server,
            &a.credentials,
            &source,
            clock,
            1,
        )
        .await
        .unwrap();
        assert_eq!(sent.done, 1);
        b.sync(&server).await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        {
            let target = DirectoryStore::new(dir.path()).await.unwrap();
            let mut conn = b.conn().await;
            server.hold_nth_on(Endpoint::ChunkDown, 2);
            tokio::select! {
                result = download(&mut conn, b.library.replica(), &server, &b.credentials, &target, clock, 1) =>
                    panic!("expected a second chunk request: {result:?}"),
                () = server.held() => {}
            }
            server.release();
            conn.close().await.unwrap();
        }
        let requests = server.requests();
        server.advance(601);
        let (library, credentials) = b.reopen().await;
        {
            let target = DirectoryStore::new(dir.path()).await.unwrap();
            let page = library
                .recover_downloads(credentials.library_id(), &target, clock, None, 1)
                .await
                .unwrap();
            assert!(
                matches!(page.as_slice(), [(found, FileStatus::ToDownload { chunks_done: 1, chunks: 2, .. })] if *found == file)
            );
            assert!(target.open(&file).await.unwrap().is_none());
            if lose_prefix {
                // Restore only the queue, losing the prefix saved by recovery.
                let mut files = std::fs::read_dir(dir.path()).unwrap();
                let part = files.next().unwrap().unwrap().path();
                assert_eq!(part.extension().unwrap(), "part");
                assert!(files.next().is_none());
                std::fs::remove_file(part).unwrap();
                let page = library
                    .recover_downloads(credentials.library_id(), &target, clock, None, 1)
                    .await
                    .unwrap();
                assert!(
                    matches!(page.as_slice(), [(found, FileStatus::ToDownload { chunks_done: 0, chunks: 2, .. })] if *found == file)
                );
                assert!(
                    library
                        .recover_downloads(credentials.library_id(), &target, clock, None, 1)
                        .await
                        .unwrap()
                        .is_empty()
                );
                assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
            }
            assert_eq!(server.requests(), requests);
        }
        let target = DirectoryStore::new(dir.path()).await.unwrap();
        let received = download(
            &mut library.connect().await.unwrap(),
            library.replica(),
            &server,
            &credentials,
            &target,
            clock,
            1,
        )
        .await
        .unwrap();
        assert_eq!(received.done, 1);
        let layout = file.layout().unwrap();
        let expected = layout.stored_chunk_len(1).unwrap()
            + if lose_prefix {
                layout.stored_chunk_len(0).unwrap()
            } else {
                0
            };
        assert_eq!(received.bytes, expected);
        assert_eq!(
            server.count(Endpoint::ChunkDown),
            if lose_prefix { 3 } else { 2 }
        );
        assert_eq!(contents(&target, file).await, bytes);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_pipe_is_neither_a_store_nor_an_attachment() {
        use rustix::fs::{CWD, Mode, mkfifoat};
        let dir = tempfile::tempdir().unwrap();
        let store = DirectoryStore::new(dir.path()).await.unwrap();
        let file = store.import(io::empty()).await.unwrap();
        let path = std::fs::read_dir(dir.path())
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        std::fs::remove_file(&path).unwrap();
        mkfifoat(CWD, &path, Mode::RUSR | Mode::WUSR).unwrap();

        let checks = async {
            assert!(DirectoryStore::new(&path).await.is_err());
            assert!(store.open(&file).await.is_err());
        };
        if tokio::time::timeout(std::time::Duration::from_secs(5), checks)
            .await
            .is_err()
        {
            // Release any blocked open so the runtime can shut down on failure.
            let _writer = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .unwrap();
            panic!("attachment store blocked opening a pipe");
        }
    }

    #[tokio::test]
    async fn failed_import_cleans_up_and_a_missing_store_is_not_an_empty_store() {
        struct Fails;
        impl Read for Fails {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                Err(io::Error::other("source interrupted"))
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let store = DirectoryStore::new(dir.path()).await.unwrap();
        assert!(
            store
                .import(Cursor::new(b"prefix").chain(Fails))
                .await
                .is_err()
        );
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        let first = store.import(io::empty()).await.unwrap();
        let second = store.import(Cursor::new(b"book")).await.unwrap();
        assert_eq!(contents(&store, second).await, b"book");
        assert!(contents(&store, first).await.is_empty());
        let other = FileRef {
            size: first.size + 1,
            ..first
        };
        assert!(store.open(&other).await.unwrap().is_none());
        dir.close().unwrap();
        assert!(matches!(store.open(&first).await, Err(e) if e.is_not_now()));
    }
}

/// Leaving a library, or moving it to one made anew, gives up the device's credentials for it:
/// what only its server holds is then out of this device's reach. Each test asks for what was
/// there afterwards, whether the call went ahead or was refused.
mod last_copy {
    use super::*;
    use fongo_sync_app::{MembershipError, Remake};
    use fongo_sync_client::{FileStore, Transport};

    const SERVER: &str = "https://sync.example.org";

    struct Device {
        library: Library,
        identity: IdentityFile,
        files: MemStore,
    }

    fn serving_files() -> TestServer {
        let server = TestServer::new();
        server.offer_files(true);
        server.set_time(Some(server.time()));
        server
    }

    async fn device(name: &str) -> Device {
        let dir = scratch(name);
        let mut conn = options(&dir.join("library.db")).connect().await.unwrap();
        sqlx::query("CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, cover BLOB)")
            .execute(&mut conn)
            .await
            .unwrap();
        conn.close().await.unwrap();
        Device {
            library: on_demand_reader(&dir).await,
            identity: IdentityFile::new(&dir),
            files: MemStore::new(),
        }
    }

    /// Devices of one new library, which hold the book the first one added.
    async fn devices<const N: usize>(server: &TestServer, name: &str) -> [Device; N] {
        let mut all = Vec::new();
        for n in 0..N {
            all.push(device(&format!("{name}-{n}")).await);
        }
        let clock = || server.time();
        let (first, others) = all.split_first().unwrap();
        let made = first
            .library
            .create(server, SERVER, &first.identity, None, clock)
            .await
            .unwrap();
        let code = made.credentials.recovery_code();
        for other in others {
            other
                .library
                .join(server, SERVER, &other.identity, &code, clock)
                .await
                .unwrap();
        }
        first.add("Middlemarch", None).await;
        for d in &all {
            d.sync(server).await.unwrap();
        }
        all.try_into().ok().unwrap()
    }

    impl Device {
        async fn exec(&self, sql: &str) {
            let mut conn = self.library.connect().await.unwrap();
            sqlx::query(AssertSqlSafe(sql))
                .execute(&mut conn)
                .await
                .unwrap();
        }

        async fn add(&self, title: &str, cover: Option<FileRef>) {
            let mut conn = self.library.connect().await.unwrap();
            sqlx::query("INSERT INTO books (title, cover) VALUES (?, ?)")
                .bind(title)
                .bind(cover.map(|file| file.encode()))
                .execute(&mut conn)
                .await
                .unwrap();
        }

        async fn titles(&self) -> Vec<String> {
            let mut conn = self.library.connect().await.unwrap();
            sqlx::query_scalar("SELECT title FROM books ORDER BY title")
                .fetch_all(&mut conn)
                .await
                .unwrap()
        }

        /// The device's credentials, of whichever library it now syncs with, if any.
        async fn credentials(&self) -> Option<Credentials> {
            let stored = self.identity.load().await.unwrap();
            stored.map(|identity| identity.credentials)
        }

        async fn sync(&self, server: &TestServer) -> Result<Synced, SyncError> {
            let credentials = self.credentials().await.ok_or(SyncError::Off)?;
            self.library
                .sync(server, &credentials, || server.time(), &mut ())
                .await
        }

        /// The bytes of `file`, from the server where this device does not hold them.
        async fn read(&self, server: &TestServer, file: FileRef) -> Option<Vec<u8>> {
            let _ = self.sync(server).await;
            if let Some(credentials) = self.credentials().await {
                let clock = || server.time();
                let _ = self
                    .library
                    .fetch(server, &credentials, &self.files, clock, file)
                    .await;
            }
            self.files.get(&file)
        }

        /// Adds a book with a cover, uploads it, and lets go of the copy here, as the server
        /// allows, which then holds the only one.
        async fn add_evicted(&self, server: &TestServer) -> FileRef {
            let clock = || server.time();
            let file = self.files.put(b"the only copy");
            self.add("Romola", Some(file)).await;
            self.sync(server).await.unwrap();
            let credentials = self.credentials().await.unwrap();
            let sent = self
                .library
                .upload(server, &credentials, &self.files, clock, 1)
                .await;
            assert_eq!(sent.unwrap().done, 1);
            for fetched in [false, true] {
                let may = self
                    .library
                    .may_drop(server, &credentials, clock, &[file.hash])
                    .await;
                assert_eq!(may.unwrap(), [true]);
                self.files.evict(&file);
                if !fetched {
                    let read = self.read(server, file).await;
                    assert!(read.is_some(), "it can be fetched again");
                }
            }
            assert!(!self.files.holds(&file));
            file
        }

        async fn leave(&self, server: &TestServer) -> Result<(), MembershipError> {
            let clock = || server.time();
            self.library
                .leave(server, &self.identity, &self.files, clock)
                .await
        }

        /// Makes the library anew though its server still serves it.
        async fn remake(&self, server: &TestServer) -> Result<Identity, MembershipError> {
            let asked = Remake {
                seen: self.credentials().await.unwrap().library_id(),
                entitlement: None,
                force: true,
            };
            let clock = || server.time();
            self.library
                .remake(
                    server,
                    server,
                    SERVER,
                    &self.identity,
                    &self.files,
                    asked,
                    clock,
                )
                .await
        }

        async fn follow(
            &self,
            server: &TestServer,
            made: &Identity,
        ) -> Result<Identity, MembershipError> {
            let seen = self.credentials().await.unwrap().library_id();
            let code = made.credentials.recovery_code();
            let clock = || server.time();
            self.library
                .follow(
                    server,
                    server,
                    SERVER,
                    &self.identity,
                    &self.files,
                    seen,
                    &code,
                    clock,
                )
                .await
        }
    }

    #[tokio::test]
    async fn a_last_device_that_leaves_does_not_give_up_a_file_only_the_server_holds() {
        let server = serving_files();
        let [a] = devices(&server, "leave-evicted").await;
        let file = a.add_evicted(&server).await;
        let left = a.leave(&server).await;
        let read = a.read(&server, file).await;
        assert!(
            read.is_some(),
            "only the recovery code still reaches the file, and leaving did not tell: {left:?}"
        );
    }

    /// Adds a book with a cover `a` alone holds, which the server holds complete and can no longer
    /// read.
    async fn add_unreadable(a: &Device, server: &TestServer) -> FileRef {
        let file = a.files.put(b"the only copy");
        a.add("Romola", Some(file)).await;
        a.sync(server).await.unwrap();
        assert_eq!(a.upload(server).await, 1);
        let keys = a.credentials().await.unwrap();
        let id = keys.library().file_name_key().blob_id(&file.hash);
        server.lose_chunk(id, 0);
        file
    }

    /// The one device that holds a file leaves: the server calls the file complete and cannot read
    /// it, so nobody who stays or joins later could have it.
    #[tokio::test]
    #[ignore = "known loss: a leave takes the server's word that a file is complete, though it cannot read it"]
    async fn the_only_holder_of_a_file_the_server_cannot_read_does_not_leave_untold() {
        let server = serving_files();
        let [a, b] = devices(&server, "leave-unreadable").await;
        let file = add_unreadable(&a, &server).await;
        let code = a.credentials().await.unwrap().recovery_code();
        let left = a.leave(&server).await;
        let joiner = device("leave-unreadable-joiner").await;
        joiner
            .library
            .join(&server, SERVER, &joiner.identity, &code, || server.time())
            .await
            .unwrap();
        for _ in 0..5 {
            for d in [&b, &joiner] {
                if d.read(&server, file).await.is_some() {
                    return;
                }
            }
            server.advance(86_400);
        }
        assert!(
            left.is_err(),
            "no device of the library can read the file, and leaving did not tell: {left:?}"
        );
    }

    /// As [`Library::may_drop`] is asked, the copy removed is the last there is.
    #[cfg(unix)]
    #[tokio::test]
    #[ignore = "known loss: evict takes the server's word that a file is complete, so it deletes the last copy of one it cannot read"]
    async fn evict_keeps_the_last_copy_of_a_file_the_server_cannot_read() {
        let server = serving_files();
        let clock = || server.time();
        let [a, b] = devices(&server, "evict-unreadable").await;
        let file = add_unreadable(&a, &server).await;
        let dir = tempfile::tempdir().unwrap();
        let store = fongo_sync_app::DirectoryStore::new(dir.path())
            .await
            .unwrap();
        let held = store.import(&b"the only copy"[..]).await.unwrap();
        assert_eq!(held, file);
        // The store in memory stood in for this one until here.
        a.files.evict(&file);
        let credentials = a.credentials().await.unwrap();
        let evicted = a
            .library
            .evict(&server, &credentials, &store, clock, file)
            .await
            .unwrap();
        let mut fetched = Vec::new();
        for _ in 0..3 {
            let again = a.library.fetch(&server, &credentials, &store, clock, file);
            fetched.push(again.await);
        }
        assert!(
            store.open(&file).await.unwrap().is_some() || b.read(&server, file).await.is_some(),
            "evict answered {evicted}, and then no device holds the file nor can fetch it: \
             {fetched:?}"
        );
    }

    #[tokio::test]
    async fn a_device_that_leaves_does_not_drop_what_it_has_not_sent() {
        let server = serving_files();
        let [a, b] = devices(&server, "leave-unsent").await;
        a.add("Adam Bede", None).await;
        a.sync(&server).await.unwrap();
        b.sync(&server).await.unwrap();
        a.exec("UPDATE books SET title = 'Middlemarch, revised' WHERE title = 'Middlemarch'")
            .await;
        a.exec("DELETE FROM books WHERE title = 'Adam Bede'").await;
        let left = a.leave(&server).await;
        let _ = a.sync(&server).await;
        b.sync(&server).await.unwrap();
        assert_eq!(
            b.titles().await,
            ["Middlemarch, revised"],
            "the edit and the deletion never reach the other device; left: {left:?}"
        );
    }

    #[tokio::test]
    async fn a_forced_remake_does_not_give_up_a_file_only_the_old_server_holds() {
        let server = serving_files();
        let [a] = devices(&server, "remake-evicted").await;
        let file = a.add_evicted(&server).await;
        let made = a.remake(&server).await.map(drop);
        let read = a.read(&server, file).await;
        assert!(
            read.is_some(),
            "only the old recovery code still reaches the file, and remaking did not tell: {made:?}"
        );
    }

    #[tokio::test]
    async fn a_forced_remake_does_not_give_up_what_it_has_not_read() {
        let server = serving_files();
        let [a, lost] = devices(&server, "remake-unread").await;
        lost.add("Romola", None).await;
        lost.sync(&server).await.unwrap();
        drop(lost);
        let made = a.remake(&server).await.map(drop);
        a.sync(&server).await.unwrap();
        assert_eq!(
            a.titles().await,
            ["Middlemarch", "Romola"],
            "a row the old library holds is out of reach; remade: {made:?}"
        );
    }

    /// The file is named in the old library only after the other device left it.
    #[tokio::test]
    async fn a_follow_does_not_give_up_a_file_only_the_old_server_holds() {
        let server = serving_files();
        let [a, b] = devices(&server, "follow-evicted").await;
        let made = a.remake(&server).await.unwrap();
        let file = b.add_evicted(&server).await;
        let followed = b.follow(&server, &made).await.map(drop);
        let read = b.read(&server, file).await;
        assert!(
            read.is_some(),
            "only the old recovery code, or a device still on the old library, still reaches the \
             file, and following did not tell: {followed:?}"
        );
    }

    #[tokio::test]
    async fn a_follow_does_not_give_up_what_it_has_not_read() {
        let server = serving_files();
        let [a, b, lost] = devices(&server, "follow-unread").await;
        let made = a.remake(&server).await.unwrap();
        lost.add("Romola", None).await;
        lost.sync(&server).await.unwrap();
        drop(lost);
        let followed = b.follow(&server, &made).await.map(drop);
        b.sync(&server).await.unwrap();
        assert_eq!(
            b.titles().await,
            ["Middlemarch", "Romola"],
            "a row the old library holds is out of reach; followed: {followed:?}"
        );
    }

    /// Synced and with every file fetched first, a device that makes the library anew, or follows
    /// it there, loses nothing.
    #[tokio::test]
    async fn a_move_made_once_all_is_read_and_fetched_keeps_every_row_and_file() {
        let server = serving_files();
        let clock = || server.time();
        let [a, b] = devices(&server, "move-fetched").await;
        let file = b.add_evicted(&server).await;
        for d in [&a, &b] {
            assert!(d.read(&server, file).await.is_some());
        }
        let made = a.remake(&server).await.unwrap();
        b.follow(&server, &made).await.unwrap();
        a.sync(&server).await.unwrap();
        let credentials = a.credentials().await.unwrap();
        let sent = a
            .library
            .upload(&server, &credentials, &a.files, clock, 1)
            .await;
        assert_eq!(sent.unwrap().done, 1);
        for d in [&a, &b] {
            assert!(d.read(&server, file).await.is_some());
            assert_eq!(d.titles().await, ["Middlemarch", "Romola"]);
        }
    }

    fn lost<T: std::fmt::Debug>(result: Result<T, MembershipError>) -> (u64, u64, Option<u64>) {
        match result {
            Err(MembershipError::WouldLose {
                changes,
                files,
                unread,
                notices: 0,
            }) => (changes, files, unread),
            other => panic!("expected what would be lost, got {other:?}"),
        }
    }

    impl Device {
        async fn upload(&self, server: &TestServer) -> usize {
            let credentials = self.credentials().await.unwrap();
            let clock = || server.time();
            let sent = self
                .library
                .upload(server, &credentials, &self.files, clock, 9);
            sent.await.unwrap().done
        }

        /// The library it is on, and what it is stored under for a move under way.
        async fn stored(&self) -> (Option<fongo_sync_client::protocol::LibraryId>, bool) {
            (
                self.credentials().await.map(|c| c.library_id()),
                self.identity.load_next().await.unwrap().is_some(),
            )
        }
    }

    /// A refused leave says how many edits, deletions, files and envelopes would be lost, and
    /// changes nothing: the device still syncs, its uploads go, and once all is exchanged the same
    /// leave goes ahead, with nothing lost to the others.
    #[tokio::test]
    async fn a_refused_leave_changes_nothing_and_goes_ahead_once_all_is_exchanged() {
        let server = serving_files();
        let [a, b] = devices(&server, "leave-refused").await;
        a.add("Adam Bede", None).await;
        a.sync(&server).await.unwrap();
        b.sync(&server).await.unwrap();
        let on = a.stored().await;

        let cover = a.files.put(b"a cover");
        a.add("Romola", Some(cover)).await;
        a.sync(&server).await.unwrap();
        a.exec("UPDATE books SET title = 'Middlemarch, revised' WHERE title = 'Middlemarch'")
            .await;
        a.exec("DELETE FROM books WHERE title = 'Adam Bede'").await;
        b.add("Felix Holt", None).await;
        b.sync(&server).await.unwrap();
        let held = server.envelopes();
        assert_eq!(lost(a.leave(&server).await), (2, 1, Some(1)));
        assert_eq!(a.stored().await, on);
        assert_eq!(server.envelopes(), held);
        assert_eq!(server.devices(), 2);

        a.sync(&server).await.unwrap();
        assert_eq!(lost(a.leave(&server).await), (0, 1, Some(0)));
        assert_eq!(a.upload(&server).await, 1);
        a.sync(&server).await.unwrap();
        a.leave(&server).await.unwrap();
        assert_eq!(a.stored().await, (None, false));
        assert!(matches!(a.sync(&server).await, Err(SyncError::Off)));

        assert_eq!(b.read(&server, cover).await.unwrap(), b"a cover");
        let all = ["Felix Holt", "Middlemarch, revised", "Romola"];
        assert_eq!(b.titles().await, all);
        assert_eq!(a.titles().await, all, "a device that leaves keeps its rows");
    }

    /// A row written while the leave asks the server is found as it uninstalls: the leave is refused
    /// then, the credentials are back, and the row is sent.
    #[tokio::test]
    async fn a_row_written_while_a_leave_looks_is_not_lost() {
        let server = serving_files();
        let [a, b] = devices(&server, "leave-raced").await;
        let on = a.stored().await;
        server.hold_on(fongo_sync_testkit::Endpoint::Read);
        let write = async {
            server.held().await;
            a.add("Romola", None).await;
            server.release();
        };
        let (left, ()) = tokio::join!(a.leave(&server), write);
        assert_eq!(lost(left), (1, 0, Some(0)));
        assert_eq!(a.stored().await, on);
        a.sync(&server).await.unwrap();
        b.sync(&server).await.unwrap();
        assert_eq!(b.titles().await, ["Middlemarch", "Romola"]);
        a.leave(&server).await.unwrap();
    }

    /// Where the server does not say what it holds, a leave is refused with what was found here, or
    /// with why it did not say; so is a device the server removed. The named override asks
    /// nothing, and gives up what was not sent.
    #[tokio::test]
    async fn a_leave_the_server_cannot_answer_is_refused_unless_told_to_discard() {
        let server = serving_files();
        server.offer_removal(true);
        let [a, b] = devices(&server, "leave-offline").await;
        let on = a.stored().await;
        server.drop_at(fongo_sync_testkit::Endpoint::Read, 1);
        let left = a.leave(&server).await;
        assert!(
            matches!(
                left,
                Err(MembershipError::NotChecked(ClientError::Transport(_)))
            ),
            "{left:?}"
        );
        server.behave();
        a.add("Romola", None).await;
        server.drop_at(fongo_sync_testkit::Endpoint::Read, 1);
        assert_eq!(lost(a.leave(&server).await), (1, 0, None));
        server.behave();
        assert_eq!(a.stored().await, on);

        let requests = server.requests();
        a.library.leave_and_discard(&a.identity).await.unwrap();
        assert_eq!(server.requests(), requests);
        assert_eq!(a.stored().await, (None, false));
        assert_eq!(a.titles().await, ["Middlemarch", "Romola"]);
        b.sync(&server).await.unwrap();
        assert_eq!(b.titles().await, ["Middlemarch"], "given up as asked");

        let clock = || server.time();
        let removed = b
            .library
            .remove_this_device(&server, &b.identity, &b.files, clock)
            .await;
        assert_eq!(removed.unwrap(), Removal::ThisDevice);
        let left = b.leave(&server).await;
        assert!(
            matches!(&left, Err(MembershipError::NotChecked(e)) if e.standing().is_some()),
            "{left:?}"
        );
        b.library.leave_and_discard(&b.identity).await.unwrap();
    }

    /// A refused remake registers no library and stores nothing for one, forced as it is, and an
    /// edit not sent is no reason to refuse, since it moves. With the file fetched the same call
    /// goes ahead; the override goes ahead without it.
    #[tokio::test]
    async fn a_refused_remake_registers_nothing_and_the_override_goes_ahead() {
        let server = serving_files();
        for discard in [false, true] {
            let [a, b] = devices(&server, &format!("remake-refused-{discard}")).await;
            let file = a.add_evicted(&server).await;
            b.add("Felix Holt", None).await;
            b.sync(&server).await.unwrap();
            a.exec("UPDATE books SET title = 'Middlemarch, revised' WHERE title = 'Middlemarch'")
                .await;
            let (on, libraries) = (a.stored().await, server.libraries().len());
            assert_eq!(lost(a.remake(&server).await), (0, 1, Some(1)));
            assert_eq!(a.stored().await, on);
            assert_eq!(server.libraries().len(), libraries);

            if discard {
                let asked = Remake {
                    seen: on.0.unwrap(),
                    entitlement: None,
                    force: true,
                };
                let clock = || server.time();
                let made = a
                    .library
                    .remake_and_discard(&server, &server, SERVER, &a.identity, asked, clock)
                    .await;
                assert_ne!(Some(made.unwrap().credentials.library_id()), on.0);
                assert!(a.read(&server, file).await.is_none(), "given up as asked");
                assert_eq!(a.titles().await, ["Middlemarch, revised", "Romola"]);
                continue;
            }
            assert!(a.read(&server, file).await.is_some());
            a.remake(&server).await.unwrap();
            assert_ne!(a.stored().await.0, on.0);
            a.sync(&server).await.unwrap();
            assert_eq!(a.upload(&server).await, 1);
            assert_eq!(
                a.titles().await,
                ["Felix Holt", "Middlemarch, revised", "Romola"]
            );
        }
    }

    /// A refused follow leaves the device on its library with nothing registered in the other; the
    /// override goes ahead, and gives up what it had not read.
    #[tokio::test]
    async fn a_refused_follow_changes_nothing_and_the_override_goes_ahead() {
        let server = serving_files();
        let [a, b, c] = devices(&server, "follow-refused").await;
        let made = a.remake(&server).await.unwrap();
        c.add("Romola", None).await;
        c.sync(&server).await.unwrap();
        b.add("Felix Holt", None).await;
        let on = b.stored().await;
        let added = server.count(fongo_sync_testkit::Endpoint::AddDevice);
        assert_eq!(lost(b.follow(&server, &made).await), (0, 0, Some(1)));
        assert_eq!(b.stored().await, on);
        assert_eq!(server.count(fongo_sync_testkit::Endpoint::AddDevice), added);

        let (seen, code) = (on.0.unwrap(), made.credentials.recovery_code());
        let clock = || server.time();
        b.library
            .follow_and_discard(&server, SERVER, &b.identity, seen, &code, clock)
            .await
            .unwrap();
        b.sync(&server).await.unwrap();
        assert_eq!(b.titles().await, ["Felix Holt", "Middlemarch"]);
    }

    /// How a device gives up a library.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Gives {
        Leave,
        Remake,
        Follow,
    }

    /// Gives up the library `library` is on, over `transport`, to follow it to the one `code` names.
    async fn give_up<T: Transport, S: CredentialStore, F: FileStore>(
        how: Gives,
        library: &Library,
        transport: &T,
        store: &S,
        files: &F,
        code: &str,
        time: u64,
    ) -> Result<(), MembershipError> {
        let clock = || time;
        if how == Gives::Leave {
            return library.leave(transport, store, files, clock).await;
        }
        let seen = store.load().await.unwrap().unwrap();
        let seen = seen.credentials.library_id();
        if how == Gives::Follow {
            let followed = library.follow(
                transport, transport, SERVER, store, files, seen, code, clock,
            );
            return followed.await.map(drop);
        }
        let asked = Remake {
            seen,
            entitlement: None,
            force: true,
        };
        let made = library.remake(transport, transport, SERVER, store, files, asked, clock);
        made.await.map(drop)
    }

    impl Device {
        /// Gives up the library it is on, over `transport`.
        async fn give_up<T: Transport>(
            &self,
            how: Gives,
            transport: &T,
            server: &TestServer,
            code: &str,
        ) -> Result<(), MembershipError> {
            let (store, files) = (&self.identity, &self.files);
            let time = server.time();
            give_up(how, &self.library, transport, store, files, code, time).await
        }

        /// Makes the library anew without the files only the old one has, where another is to
        /// follow it there; the code it does so with.
        async fn to_follow(&self, how: Gives, server: &TestServer) -> String {
            if how != Gives::Follow {
                return String::new();
            }
            let asked = Remake {
                seen: self.credentials().await.unwrap().library_id(),
                entitlement: None,
                force: true,
            };
            let clock = || server.time();
            let made = self
                .library
                .remake_and_discard(server, server, SERVER, &self.identity, asked, clock)
                .await;
            made.unwrap().credentials.recovery_code()
        }
    }

    /// Two devices of a library, all exchanged, one of whose books has a cover both the first device
    /// and the server hold.
    async fn with_a_cover(server: &TestServer, name: &str) -> ([Device; 2], FileRef) {
        let [a, b] = devices(server, name).await;
        let cover = a.files.put(b"a cover");
        a.add("Romola", Some(cover)).await;
        a.sync(server).await.unwrap();
        assert_eq!(a.upload(server).await, 1);
        a.sync(server).await.unwrap();
        b.sync(server).await.unwrap();
        ([a, b], cover)
    }

    /// An envelope another device appends at any step of a leave or a remake, until the database is
    /// given up, holds it back as one appended before it does: the device would never read it.
    async fn refused_for_an_envelope_appended_meanwhile(how: Gives) {
        let mut missed = Vec::new();
        for after in 1.. {
            let server = serving_files();
            let ([a, b], _) = with_a_cover(&server, &format!("late-{how:?}-{after}")).await;
            let wire = Meanwhile::new(&server, after, async {
                b.add("Silas Marner", None).await;
                b.sync(&server).await.unwrap();
            });
            let gave_up = a.give_up(how, &wire, &server, "").await;
            let Some(step) = wire.acted() else {
                assert!(gave_up.is_ok(), "{gave_up:?}");
                assert!(after > 3, "{after}");
                break;
            };
            let _ = a.sync(&server).await;
            if gave_up.is_err() {
                assert_eq!(lost(gave_up), (0, 0, Some(1)), "{step:?}");
                assert_eq!(a.titles().await.len(), 3, "{step:?}");
            } else if a.titles().await.len() < 3 {
                missed.push(step.name());
            }
        }
        assert!(
            missed.is_empty(),
            "{how:?} went ahead past an envelope appended just after its: {missed:?}"
        );
    }

    #[tokio::test]
    #[ignore = "known loss: a leave goes ahead past an envelope another device appends after its look at the log; see production-readiness ledger"]
    async fn a_leave_is_refused_for_an_envelope_appended_while_it_looks() {
        refused_for_an_envelope_appended_meanwhile(Gives::Leave).await;
    }

    #[tokio::test]
    #[ignore = "known loss: a move goes ahead past an envelope another device appends after its look at the log; see production-readiness ledger"]
    async fn a_remake_is_refused_for_an_envelope_appended_while_it_registers() {
        refused_for_an_envelope_appended_meanwhile(Gives::Remake).await;
    }

    /// A file the application drops from its own store at any step of a leave or a move, until the
    /// database is given up, holds it back as one dropped before it does: only the server of the
    /// library given up still has it. So does one dropped as a row is written. The device syncs as
    /// before, and is held back until the file is here again; then the same call goes ahead, to the
    /// library it registered where it had, and the other device gets the file and the row.
    async fn refused_for_a_file_dropped_meanwhile(how: Gives, edits: bool) {
        let mut missed = Vec::new();
        for after in 1.. {
            let server = serving_files();
            let name = format!("drop-{how:?}-{edits}-{after}");
            let ([a, b], cover) = with_a_cover(&server, &name).await;
            let code = b.to_follow(how, &server).await;
            let (on, _) = a.stored().await;
            let wire = Meanwhile::new(&server, after, async {
                a.files.evict(&cover);
                if edits {
                    a.add("Silas Marner", None).await;
                }
            });
            let gave_up = a.give_up(how, &wire, &server, &code).await;
            let Some(step) = wire.acted() else {
                assert!(gave_up.is_ok(), "{gave_up:?}");
                assert!(after > 3, "{after}");
                break;
            };
            if gave_up.is_ok() {
                if a.read(&server, cover).await.is_none() {
                    missed.push(step.name());
                }
                continue;
            }
            let (changes, files, unread) = lost(gave_up);
            assert_eq!((files, unread), (1, Some(0)), "{step:?}");
            assert!(
                changes <= u64::from(edits && how == Gives::Leave),
                "{step:?}"
            );
            assert_eq!(a.stored().await.0, on, "{step:?}");
            let registered = a.identity.load_next().await.unwrap();
            let again = a.give_up(how, &server, &server, &code).await;
            assert_eq!(lost(again).1, 1, "{step:?}");

            assert!(a.read(&server, cover).await.is_some(), "{step:?}");
            let again = a.give_up(how, &server, &server, &code).await;
            again.unwrap_or_else(|e| panic!("{step:?}: {e:?}"));
            assert!(a.files.holds(&cover), "{step:?}");
            if let Some(registered) = registered {
                let to = registered.credentials.library_id();
                assert_eq!(a.stored().await, (Some(to), false), "{step:?}");
            }
            if how != Gives::Leave {
                a.sync(&server).await.unwrap();
                assert_eq!(a.upload(&server).await, 1, "{step:?}");
                a.sync(&server).await.unwrap();
            }
            if how == Gives::Remake {
                assert!(b.read(&server, cover).await.is_some(), "{step:?}");
                let made = a.identity.load().await.unwrap().unwrap();
                b.follow(&server, &made).await.unwrap();
                b.files.evict(&cover);
            }
            assert_eq!(b.read(&server, cover).await.unwrap(), b"a cover");
            let all = ["Middlemarch", "Romola", "Silas Marner"];
            let all = &all[..2 + usize::from(edits)];
            assert_eq!(a.titles().await, all, "{step:?}");
            assert_eq!(b.titles().await, all, "{step:?}");
        }
        assert!(
            missed.is_empty(),
            "{how:?} went ahead without a file dropped just after its: {missed:?}"
        );
    }

    #[tokio::test]
    async fn a_leave_is_refused_for_a_file_dropped_while_it_looks() {
        for edits in [false, true] {
            refused_for_a_file_dropped_meanwhile(Gives::Leave, edits).await;
        }
    }

    #[tokio::test]
    async fn a_remake_is_refused_for_a_file_dropped_while_it_registers() {
        for edits in [false, true] {
            refused_for_a_file_dropped_meanwhile(Gives::Remake, edits).await;
        }
    }

    #[tokio::test]
    async fn a_follow_is_refused_for_a_file_dropped_while_it_registers() {
        for edits in [false, true] {
            refused_for_a_file_dropped_meanwhile(Gives::Follow, edits).await;
        }
    }

    /// The store is asked again in the transaction that gives the library up. Where it cannot
    /// answer then, or the call is dropped as it asks, nothing of the library is given up.
    #[tokio::test]
    async fn a_store_that_does_not_answer_as_a_library_is_given_up_holds_it_back() {
        for how in [Gives::Leave, Gives::Remake, Gives::Follow] {
            for dropped in [false, true] {
                let server = serving_files();
                let name = format!("unanswered-{how:?}-{dropped}");
                let ([a, b], cover) = with_a_cover(&server, &name).await;
                let code = b.to_follow(how, &server).await;
                let (on, _) = a.stored().await;
                let asked = a.give_up(how, &server, &server, &code);
                if dropped {
                    a.files.with(|s| s.stop_at_open = Some(s.opened.len() + 2));
                    let gate = a.files.gate(store::Step::Open);
                    tokio::select! {
                        gave_up = asked => panic!("{how:?} did not ask again: {gave_up:?}"),
                        () = gate.reached() => {}
                    }
                } else {
                    a.files.away_at(Some(2));
                    let gave_up = asked.await;
                    assert!(
                        matches!(
                            gave_up,
                            Err(MembershipError::NotChecked(ClientError::Store(_)))
                        ),
                        "{how:?}: {gave_up:?}"
                    );
                }
                assert_eq!(a.stored().await.0, on, "{how:?}");
                a.files.evict(&cover);
                let gave_up = a.give_up(how, &server, &server, &code).await;
                assert_eq!(lost(gave_up), (0, 1, Some(0)), "{how:?}");
                assert!(a.read(&server, cover).await.is_some(), "{how:?}");
                a.give_up(how, &server, &server, &code).await.unwrap();
                assert!(a.files.holds(&cover));
            }
        }
    }

    /// A library the server deleted has no file to give up, so one this device lacks, or drops as it
    /// gives the library up, holds it back at no step.
    #[tokio::test]
    async fn a_deleted_library_is_given_up_without_the_files_it_had() {
        for how in [Gives::Leave, Gives::Remake] {
            let server = serving_files();
            let ([a, _b], cover) = with_a_cover(&server, &format!("deleted-{how:?}")).await;
            a.add_evicted(&server).await;
            let (on, _) = a.stored().await;
            server.delete_library(on.unwrap());
            let wire = Meanwhile::new(&server, 1, async { a.files.evict(&cover) });
            a.give_up(how, &wire, &server, "").await.unwrap();
            assert_ne!(a.stored().await.0, on);
            assert!(!a.files.holds(&cover));
            assert_eq!(a.titles().await, ["Middlemarch", "Romola", "Romola"]);
        }
    }

    #[cfg(unix)]
    mod stopped {
        use super::*;
        use fongo_sync_app::{BoxError, DirectoryPartial, DirectoryReader, DirectoryStore};
        use fongo_sync_client::{PartialToken, Request, Response, StoreError, TransportError};
        use fongo_sync_http::{HttpTransport, Origin};
        use std::process::{Command, Stdio, exit};

        const DIR: &str = "FONGO_GIVING_UP_DIR";
        const DONE: i32 = 70;
        const ENDED: i32 = 71;
        const LOOKING: i32 = 72;

        /// The server, the files and the identity of a process that ends at the step which takes
        /// `left` to 0: once the server has handled a request and before its answer is here, or as
        /// the files or the identity are asked.
        struct Ends {
            http: HttpTransport,
            files: DirectoryStore,
            identity: IdentityFile,
            left: AtomicUsize,
        }

        impl Ends {
            fn step(&self, ended: i32) {
                if self.left.fetch_sub(1, Ordering::Relaxed) == 1 {
                    exit(ended);
                }
            }
        }

        impl Transport for Ends {
            async fn send(&self, request: Request) -> Result<Response, TransportError> {
                let answer = self.http.send(request).await;
                self.step(ENDED);
                answer
            }
        }

        impl FileStore for Ends {
            type Reader = DirectoryReader;
            type Partial = DirectoryPartial;

            async fn open(&self, file: &FileRef) -> Result<Option<DirectoryReader>, StoreError> {
                self.step(LOOKING);
                self.files.open(file).await
            }
            async fn partial(
                &self,
                _: &FileRef,
                _: &PartialToken,
            ) -> Result<DirectoryPartial, StoreError> {
                unreachable!("giving a library up downloads nothing")
            }
            async fn accept(&self, _: &FileRef, _: &PartialToken) -> Result<(), StoreError> {
                unreachable!("giving a library up downloads nothing")
            }
            async fn discard(&self, _: &FileRef, _: &PartialToken) -> Result<(), StoreError> {
                unreachable!("giving a library up downloads nothing")
            }
        }

        impl CredentialStore for Ends {
            async fn load(&self) -> Result<Option<Identity>, BoxError> {
                self.step(ENDED);
                self.identity.load().await
            }
            async fn store(&self, identity: &Identity) -> Result<(), BoxError> {
                self.step(ENDED);
                self.identity.store(identity).await
            }
            async fn remove(&self) -> Result<(), BoxError> {
                self.step(ENDED);
                self.identity.remove().await
            }
            async fn load_next(&self) -> Result<Option<Identity>, BoxError> {
                self.step(ENDED);
                self.identity.load_next().await
            }
            async fn store_next(&self, identity: &Identity) -> Result<(), BoxError> {
                self.step(ENDED);
                self.identity.store_next(identity).await
            }
            async fn remove_next(&self) -> Result<(), BoxError> {
                self.step(ENDED);
                self.identity.remove_next().await
            }
            async fn switch_to_next(&self) -> Result<(), BoxError> {
                self.step(ENDED);
                self.identity.switch_to_next().await
            }
        }

        async fn end_part_way(dir: &Path) -> ! {
            let set = |name| std::env::var(name).unwrap();
            let how = match set("FONGO_GIVING_UP").as_str() {
                "Leave" => Gives::Leave,
                "Remake" => Gives::Remake,
                how => panic!("unknown way to give up a library: {how}"),
            };
            let ends = Ends {
                http: HttpTransport::new(Origin::parse(&set("FONGO_GIVING_UP_URL")).unwrap())
                    .unwrap(),
                files: DirectoryStore::new(dir.join("files")).await.unwrap(),
                identity: IdentityFile::new(dir),
                left: AtomicUsize::new(set("FONGO_GIVING_UP_STEP").parse().unwrap()),
            };
            let time = set("FONGO_GIVING_UP_TIME").parse().unwrap();
            let library = on_demand_reader(dir).await;
            give_up(how, &library, &ends, &ends, &ends, "", time)
                .await
                .unwrap();
            exit(DONE)
        }

        /// A process that ends at any step of a leave or a remake, at each request, at each look at
        /// the store, the one under the write lock among them, and at each use of the identity. The
        /// application, started again, drops the file where the library was not given up yet: the
        /// same call is then refused until the file is fetched. Once it went ahead, a device that
        /// joins with the recovery code gets the file.
        #[tokio::test]
        async fn a_process_that_ends_at_any_step_of_giving_up_a_library_loses_no_file() {
            if let Some(dir) = std::env::var_os(DIR) {
                end_part_way(Path::new(&dir)).await;
            }
            for how in [Gives::Leave, Gives::Remake] {
                // Steps at which the process ended before and after the library was given up.
                let mut ended = (0, 0);
                let mut looking = 0;
                for step in 1.. {
                    let server = serving_files();
                    let listener = server.serve().unwrap();
                    let url = listener.url();
                    let http = HttpTransport::new(Origin::parse(&url).unwrap()).unwrap();
                    let clock = || server.time();
                    let dir = scratch(&format!("ends-{how:?}-{step}"));
                    let mut conn = options(&dir.join("library.db")).connect().await.unwrap();
                    sqlx::query(
                        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, cover BLOB)",
                    )
                    .execute(&mut conn)
                    .await
                    .unwrap();
                    std::fs::create_dir(dir.join("files")).unwrap();
                    let files = DirectoryStore::new(dir.join("files")).await.unwrap();
                    files.ensure_id().await.unwrap();
                    let cover = files.import(&b"a cover"[..]).await.unwrap();
                    let identity = IdentityFile::new(&dir);
                    let library = on_demand_reader(&dir).await;
                    let made = library.create(&http, SERVER, &identity, None, clock).await;
                    let credentials = made.unwrap().credentials;
                    sqlx::query("INSERT INTO books (title, cover) VALUES ('Romola', ?)")
                        .bind(cover.encode())
                        .execute(&mut conn)
                        .await
                        .unwrap();
                    conn.close().await.unwrap();
                    let sync = async |library: &Library, credentials: &Credentials| {
                        let synced = library.sync(&http, credentials, clock, &mut ()).await;
                        synced.unwrap();
                    };
                    let upload = async |library: &Library, credentials: &Credentials| {
                        sync(library, credentials).await;
                        let sent = library.upload(&http, credentials, &files, clock, 9).await;
                        assert_eq!(sent.unwrap().done, 1);
                        sync(library, credentials).await;
                    };
                    upload(&library, &credentials).await;
                    drop(library);

                    let status = Command::new(std::env::current_exe().unwrap())
                        .args([
                            "--exact",
                            "last_copy::stopped::a_process_that_ends_at_any_step_of_giving_up_a_library_loses_no_file",
                            "--nocapture",
                        ])
                        .env(DIR, &dir)
                        .env("FONGO_GIVING_UP", format!("{how:?}"))
                        .env("FONGO_GIVING_UP_STEP", step.to_string())
                        .env("FONGO_GIVING_UP_TIME", clock().to_string())
                        .env("FONGO_GIVING_UP_URL", &url)
                        .stdout(Stdio::null())
                        .status()
                        .unwrap();
                    if status.code() == Some(DONE) {
                        break;
                    }
                    match status.code() {
                        Some(ENDED) => {}
                        Some(LOOKING) => looking += 1,
                        other => panic!("{how:?} {step}: {other:?}"),
                    }

                    let library = on_demand_reader(&dir).await;
                    let again = || give_up(how, &library, &http, &identity, &files, "", clock());
                    match library
                        .evict(&http, &credentials, &files, clock, cover)
                        .await
                    {
                        Ok(dropped) => {
                            assert!(dropped, "{how:?} {step}");
                            assert_eq!(lost(again().await), (0, 1, Some(0)), "{how:?} {step}");
                            let fetched = library
                                .fetch(&http, &credentials, &files, clock, cover)
                                .await;
                            assert_eq!(fetched.unwrap(), FileStatus::Idle);
                            ended.0 += 1;
                        }
                        Err(SyncError::Off | SyncError::Client(ClientError::MovedAway { .. })) => {
                            ended.1 += 1;
                        }
                        other => panic!("{how:?} {step}: {other:?}"),
                    }
                    let on = identity.load().await.unwrap();
                    let on = on.map(|on| on.credentials.library_id());
                    if how == Gives::Leave || on == Some(credentials.library_id()) {
                        again().await.unwrap();
                    }
                    assert!(
                        files.open(&cover).await.unwrap().is_some(),
                        "{how:?} {step}"
                    );
                    let left = match identity.load().await.unwrap() {
                        None => credentials,
                        Some(moved) => {
                            assert_ne!(moved.credentials.library_id(), credentials.library_id());
                            upload(&library, &moved.credentials).await;
                            moved.credentials
                        }
                    };

                    let reader = device(&format!("ends-reader-{how:?}-{step}")).await;
                    let code = left.recovery_code();
                    let joined = reader
                        .library
                        .join(&server, SERVER, &reader.identity, &code, clock)
                        .await;
                    joined.unwrap();
                    assert_eq!(reader.read(&server, cover).await.unwrap(), b"a cover");
                    assert_eq!(reader.titles().await, ["Romola"], "{how:?} {step}");
                }
                assert!(ended.0 > 5 && ended.1 > 0, "{how:?}: {ended:?}");
                assert_eq!(looking, 2, "{how:?} looks before its requests and after");
            }
        }
    }
}
