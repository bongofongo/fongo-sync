//! Moving a library to one made anew, on testkit's server: the server deletes the library the
//! devices sync with, one device makes it anew, the others follow.

use std::collections::VecDeque;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fongo_sync_app::{
    BoxError, Config, CredentialStore, Identity, IdentityFile, Keychain, KeychainError, Library,
    MembershipError, MemoryKeychain, NEXT_IDENTITY_FILE, Purpose, Registration, Remake, SyncError,
};
use fongo_sync_client::protocol::api::{Devices, ErrorBody, ErrorCode};
use fongo_sync_client::protocol::{Envelope, LibraryId};
use fongo_sync_client::sqlite::core::{Gid, Strategy};
use fongo_sync_client::sqlite::{Collection, Registry};
use fongo_sync_client::{
    Credentials, Error as ClientError, Request, Response, Transport, TransportError,
};
use fongo_sync_testkit::{Endpoint, TestServer};
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};
use sqlx::{AssertSqlSafe, ConnectOptions, Connection};
use zeroize::Zeroizing;

const SCHEMA: [&str; 2] = [
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)",
    "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, \
     book_id INTEGER REFERENCES books(id) ON DELETE CASCADE)",
];

const SERVER: &str = "https://sync.example.org";

fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id").field("title"),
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
        .join(format!("moving-{name}-{}-{call}", std::process::id()));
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

fn refusal(code: ErrorCode) -> Response {
    Response {
        status: code.status(),
        headers: vec![("content-type".into(), "application/json".into())],
        body: serde_json::to_vec(&ErrorBody::new(code)).unwrap(),
    }
}

/// testkit's server, made to refuse every request naming a library, its create among them, as a
/// server does once it deleted that library, and to change the device lists it answers.
#[derive(Default)]
struct Server {
    inner: TestServer,
    refused: Mutex<Vec<(LibraryId, ErrorCode)>>,
    devices: Mutex<VecDeque<Answer>>,
}

/// How [`Server`] answers a device list.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Answer {
    AsIs,
    /// Not JSON.
    Garbled,
    /// The list without its devices, the recovery key alone, as a server answering across a
    /// removal might.
    Unlisted,
}

impl Server {
    /// Refuses with `code` every request naming `library` from now on.
    fn refuse(&self, library: LibraryId, code: ErrorCode) {
        let mut refused = self.refused.lock().unwrap();
        refused.retain(|(l, _)| *l != library);
        refused.push((library, code));
    }

    fn serve(&self, library: LibraryId) {
        self.refused.lock().unwrap().retain(|(l, _)| *l != library);
    }

    /// The device lists the server answers from now on are answered as `answers` says, in order.
    fn answer_devices(&self, answers: &[Answer]) {
        *self.devices.lock().unwrap() = answers.iter().copied().collect();
    }
}

impl Deref for Server {
    type Target = TestServer;

    fn deref(&self) -> &TestServer {
        &self.inner
    }
}

impl Transport for Server {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        let endpoint = Endpoint::of(&request);
        let names = |library: LibraryId| {
            if endpoint == Endpoint::Create {
                let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
                body["library"] == serde_json::to_value(library).unwrap()
            } else {
                request
                    .target
                    .to_ascii_lowercase()
                    .contains(&library.to_hex())
            }
        };
        let refused = self
            .refused
            .lock()
            .unwrap()
            .iter()
            .find(|(library, _)| names(*library))
            .map(|(_, code)| *code);
        if let Some(code) = refused {
            return Ok(refusal(code));
        }
        let answer = match endpoint {
            Endpoint::Devices => self.devices.lock().unwrap().pop_front(),
            _ => None,
        };
        let mut response = self.inner.send(request).await?;
        match answer {
            Some(Answer::Garbled) => response.body = b"not a device list".to_vec(),
            Some(Answer::Unlisted) if response.status == 200 => {
                let mut devices: Devices = serde_json::from_slice(&response.body).unwrap();
                devices.devices.retain(|device| device.recovery);
                response.body = serde_json::to_vec(&devices).unwrap();
            }
            _ => {}
        }
        Ok(response)
    }
}

/// A keychain in memory that can be made to refuse deletions alone.
#[derive(Default)]
struct Keys {
    held: MemoryKeychain,
    refuse_deletes: AtomicBool,
}

impl Keys {
    fn names(&self) -> Vec<String> {
        self.held.names()
    }
}

impl Keychain for Keys {
    fn get(&self, name: &str) -> Result<Option<Zeroizing<Vec<u8>>>, KeychainError> {
        self.held.get(name)
    }

    fn set(&self, name: &str, secret: &[u8]) -> Result<(), KeychainError> {
        self.held.set(name, secret)
    }

    fn delete(&self, name: &str) -> Result<(), KeychainError> {
        if self.refuse_deletes.load(Ordering::SeqCst) {
            return Err(KeychainError::Failed);
        }
        self.held.delete(name)
    }
}

/// Where a move is made to stop.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Stop {
    /// Once the credentials are stored, before they are marked as sent with a create.
    Sending,
    /// Once the server registered the credentials stored for it.
    Registered,
    /// Inside the kernel's move, which is undone.
    InsideMove,
    /// Once the move committed, before the switch.
    Moved,
}

/// An [`IdentityFile`] that can be made to fail where a move is to stop.
struct Stopping {
    file: IdentityFile,
    next_unavailable: AtomicBool,
    stop: Mutex<Option<Stop>>,
}

impl Stopping {
    fn new(dir: &Path, keys: &Arc<Keys>) -> Stopping {
        Stopping {
            file: IdentityFile::new(dir).with_keychain(keys.clone()),
            next_unavailable: AtomicBool::new(false),
            stop: Mutex::new(None),
        }
    }

    fn stops(&self, at: Stop) -> bool {
        *self.stop.lock().unwrap() == Some(at)
    }
}

impl CredentialStore for Stopping {
    async fn load(&self) -> Result<Option<Identity>, BoxError> {
        self.file.load().await
    }

    async fn store(&self, identity: &Identity) -> Result<(), BoxError> {
        self.file.store(identity).await
    }

    async fn remove(&self) -> Result<(), BoxError> {
        self.file.remove().await
    }

    async fn load_next(&self) -> Result<Option<Identity>, BoxError> {
        if self.next_unavailable.load(Ordering::SeqCst) {
            return Err("destination is temporarily unavailable".into());
        }
        self.file.load_next().await
    }

    async fn store_next(&self, identity: &Identity) -> Result<(), BoxError> {
        if identity.create_sent
            && identity.registration == Registration::Pending
            && self.stops(Stop::Sending)
        {
            return Err("stopped before the create".into());
        }
        self.file.store_next(identity).await?;
        if identity.registration != Registration::Pending && self.stops(Stop::Registered) {
            return Err("stopped once registered".into());
        }
        Ok(())
    }

    async fn remove_next(&self) -> Result<(), BoxError> {
        self.file.remove_next().await
    }

    async fn switch_to_next(&self) -> Result<(), BoxError> {
        if self.stops(Stop::Moved) {
            return Err("stopped before the switch".into());
        }
        self.file.switch_to_next().await
    }

    async fn secrets_in_file(&self) -> bool {
        CredentialStore::secrets_in_file(&self.file).await
    }
}

/// A credential store in memory that takes the default switch, whose removal of the identity a
/// move goes to can be made to fail once that identity is the device's own too, as when the
/// switch stops between its two steps.
#[derive(Default)]
struct Memory {
    own: Mutex<Option<Identity>>,
    next: Mutex<Option<Identity>>,
    fail_next_removal: AtomicBool,
}

impl CredentialStore for Memory {
    async fn load(&self) -> Result<Option<Identity>, BoxError> {
        Ok(self.own.lock().unwrap().clone())
    }

    async fn store(&self, identity: &Identity) -> Result<(), BoxError> {
        *self.own.lock().unwrap() = Some(identity.clone());
        Ok(())
    }

    async fn remove(&self) -> Result<(), BoxError> {
        *self.own.lock().unwrap() = None;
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
        let mut next = self.next.lock().unwrap();
        let switched = next.as_ref().is_some_and(|next| {
            self.own
                .lock()
                .unwrap()
                .as_ref()
                .map(|own| own.credentials.library_id())
                == Some(next.credentials.library_id())
        });
        if switched && self.fail_next_removal.swap(false, Ordering::SeqCst) {
            return Err("the removal failed".into());
        }
        *next = None;
        Ok(())
    }
}

/// One device's library, with its secrets in a keychain in memory.
struct Shelf<S: CredentialStore = Stopping> {
    dir: PathBuf,
    library: Library,
    store: S,
    keys: Arc<Keys>,
}

async fn open(dir: &Path) -> Library {
    let mut config = Config::new(options(&dir.join("library.db")), registry());
    config.state_dir = Some(dir.to_path_buf());
    Library::open(config, (), &()).await.unwrap().library
}

async fn shelf_with<S: CredentialStore>(
    name: &str,
    titles: &[&str],
    store: impl FnOnce(&Path, &Arc<Keys>) -> S,
) -> Shelf<S> {
    let dir = scratch(name);
    let mut conn = options(&dir.join("library.db")).connect().await.unwrap();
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
    let keys = Arc::new(Keys::default());
    Shelf {
        library: open(&dir).await,
        store: store(&dir, &keys),
        dir,
        keys,
    }
}

async fn shelf(name: &str, titles: &[&str]) -> Shelf {
    shelf_with(name, titles, Stopping::new).await
}

impl<S: CredentialStore> Shelf<S> {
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
    }

    async fn rows(&self, sql: &str) -> Vec<String> {
        let mut conn = self.conn().await;
        sqlx::query_scalar(AssertSqlSafe(sql))
            .fetch_all(&mut conn)
            .await
            .unwrap()
    }

    async fn titles(&self) -> Vec<String> {
        self.rows("SELECT title FROM books ORDER BY title").await
    }

    async fn notes(&self) -> Vec<String> {
        self.rows("SELECT body FROM notes ORDER BY body").await
    }

    async fn add(&self, title: &str) {
        let mut conn = self.conn().await;
        sqlx::query("INSERT INTO books (title) VALUES (?)")
            .bind(title)
            .execute(&mut conn)
            .await
            .unwrap();
    }

    async fn identity(&self) -> Identity {
        self.store.load().await.unwrap().expect("an identity")
    }

    /// The library the device syncs with.
    async fn on(&self) -> LibraryId {
        self.identity().await.credentials.library_id()
    }

    /// The library a move that stopped part-way stored for the device to go to.
    async fn next(&self) -> Identity {
        self.store
            .load_next()
            .await
            .unwrap()
            .expect("an identity stored for a move")
    }

    async fn create(&self, server: &Server) -> Identity {
        self.library
            .create(server, SERVER, &self.store, None, || server.time())
            .await
            .unwrap()
    }

    async fn join(&self, server: &Server, code: &str) {
        self.library
            .join(server, SERVER, &self.store, code, || server.time())
            .await
            .unwrap();
    }

    async fn sync(&self, server: &Server) -> Result<(), SyncError> {
        let credentials = self.identity().await.credentials;
        self.library
            .sync(server, &credentials, || server.time(), &mut ())
            .await
            .map(drop)
    }

    /// Syncs, which the server refuses as it does a library it deleted.
    async fn sync_deleted(&self, server: &Server) {
        let got = self.sync(server).await;
        assert!(
            matches!(&got, Err(SyncError::Client(e)) if e.standing().is_some()),
            "{got:?}"
        );
    }

    /// Syncs, which the kernel refuses for a database that moved away; the library it moved to.
    async fn moved_away(&self, server: &Server) -> LibraryId {
        match self.sync(server).await {
            Err(SyncError::Client(ClientError::MovedAway { to })) => to,
            got => panic!("{got:?}"),
        }
    }

    async fn remake_as(
        &self,
        server: &Server,
        asked: Remake<'_>,
    ) -> Result<Identity, MembershipError> {
        self.library
            .remake(server, server, SERVER, &self.store, &(), asked, || {
                server.time()
            })
            .await
    }

    async fn remade(&self, server: &Server) -> Result<Identity, MembershipError> {
        let seen = self.on().await;
        self.remake_as(server, asked(seen)).await
    }

    /// Makes the library anew, whatever only the library it is on has.
    async fn remade_and_discarded(&self, server: &Server) -> Result<Identity, MembershipError> {
        let asked = asked(self.on().await);
        let clock = || server.time();
        self.library
            .remake_and_discard(server, server, SERVER, &self.store, asked, clock)
            .await
    }

    /// Makes the library anew; the new library's recovery code.
    async fn remake(&self, server: &Server) -> String {
        self.remade(server)
            .await
            .unwrap()
            .credentials
            .recovery_code()
    }

    async fn follow_from(
        &self,
        server: &Server,
        seen: LibraryId,
        code: &str,
    ) -> Result<Identity, MembershipError> {
        self.library
            .follow(server, server, SERVER, &self.store, &(), seen, code, || {
                server.time()
            })
            .await
    }

    async fn followed(&self, server: &Server, code: &str) -> Result<Identity, MembershipError> {
        let seen = self.on().await;
        self.follow_from(server, seen, code).await
    }

    async fn follow(&self, server: &Server, code: &str) {
        self.followed(server, code).await.unwrap();
    }

    async fn finish(&self, to: LibraryId) -> Result<Identity, MembershipError> {
        self.library.finish_move(&self.store, to).await
    }

    fn next_file(&self) -> PathBuf {
        self.dir.join(NEXT_IDENTITY_FILE)
    }

    /// A copy of the database, beside it.
    async fn back_up(&self) -> PathBuf {
        let copy = self.dir.join("backup.db");
        self.exec(&format!("VACUUM INTO '{}'", copy.display()))
            .await;
        copy
    }

    /// Puts the copy `saved` in the database's place and stores `identity`, as a restore of both
    /// while the library stays open would, without the devices' keys that copy kept: what the next
    /// sync knows of them is then what the open library kept in memory.
    async fn put_back(&self, saved: &Path, identity: &Identity) {
        for beside in ["library.db-wal", "library.db-shm"] {
            let _ = std::fs::remove_file(self.dir.join(beside));
        }
        std::fs::copy(saved, self.dir.join("library.db")).unwrap();
        self.exec("DELETE FROM fongo_client_listed").await;
        self.store.store(identity).await.unwrap();
    }
}

impl Shelf {
    /// The same device after a restart.
    async fn reopen(self) -> Shelf {
        drop(self.library);
        Shelf {
            library: open(&self.dir).await,
            store: Stopping::new(&self.dir, &self.keys),
            dir: self.dir,
            keys: self.keys,
        }
    }

    /// Makes the library anew, stopping at `stop`.
    async fn stopped_at(&self, server: &Server, stop: Stop) {
        if stop == Stop::InsideMove {
            self.exec(
                "CREATE TRIGGER stop_the_move BEFORE INSERT ON fongo_client_moved \
                 BEGIN SELECT RAISE(ABORT, 'stopped inside the move'); END",
            )
            .await;
        }
        *self.store.stop.lock().unwrap() = Some(stop);
        let stopped = self.remade(server).await;
        *self.store.stop.lock().unwrap() = None;
        if stop == Stop::InsideMove {
            self.exec("DROP TRIGGER stop_the_move").await;
        }
        let expected = match stop {
            Stop::InsideMove => matches!(stopped, Err(MembershipError::Move(_))),
            Stop::Sending | Stop::Registered | Stop::Moved => {
                matches!(stopped, Err(MembershipError::Store(_)))
            }
        };
        assert!(expected, "{stop:?}: {stopped:?}");
    }
}

fn asked(seen: LibraryId) -> Remake<'static> {
    Remake {
        seen,
        entitlement: None,
        force: false,
    }
}

async fn converge<S: CredentialStore>(devices: &[&Shelf<S>], server: &Server) {
    for _ in 0..3 {
        for d in devices {
            d.sync(server).await.unwrap();
        }
    }
}

/// The server deletes the library `d` syncs with.
async fn delete<S: CredentialStore>(server: &Server, d: &Shelf<S>) {
    server.refuse(d.on().await, ErrorCode::LibraryDeleted);
}

/// Two devices syncing a book and a note on it.
async fn pair(server: &Server, name: &str) -> (Shelf, Shelf) {
    let a = shelf(&format!("{name}-a"), &["Middlemarch"]).await;
    a.exec("INSERT INTO notes (body, book_id) VALUES ('Dorothea reads Casaubon', 1)")
        .await;
    let b = shelf(&format!("{name}-b"), &[]).await;
    let code = a.create(server).await.credentials.recovery_code();
    b.join(server, &code).await;
    converge(&[&a, &b], server).await;
    (a, b)
}

/// The kernel moves `d`'s database to `to`, as a move whose credentials never reached the store
/// would have.
async fn moved_elsewhere(d: &Shelf, to: LibraryId) {
    let from = d.on().await;
    let mut conn = d.conn().await;
    let mut tx = conn.begin_with("BEGIN IMMEDIATE").await.unwrap();
    fongo_sync_client::move_to_library_and_discard(&mut tx, d.library.replica(), from, to)
        .await
        .unwrap();
    tx.commit().await.unwrap();
}

/// Devices that move to a library made anew keep one copy of each row, what the deleted library
/// took and what it never did, and keep no identity for a move once it is done.
#[tokio::test]
async fn devices_that_move_to_a_library_made_anew_keep_one_copy_of_each_row() {
    let server = Server::default();
    let (a, b) = pair(&server, "one-copy").await;
    let from = a.on().await;
    delete(&server, &a).await;
    a.add("Felix Holt").await;
    a.sync_deleted(&server).await;
    b.add("Romola").await;
    b.sync_deleted(&server).await;

    let code = a.remake(&server).await;
    b.follow(&server, &code).await;
    converge(&[&a, &b], &server).await;

    for d in [&a, &b] {
        assert_ne!(d.on().await, from);
        assert_eq!(d.on().await, a.on().await);
        assert_eq!(d.titles().await, ["Felix Holt", "Middlemarch", "Romola"]);
        assert_eq!(d.notes().await, ["Dorothea reads Casaubon"]);
        assert!(!d.next_file().exists());
        assert!(!d.store.file.keychain_items_left().unwrap());
    }
    assert_eq!(a.keys.names().len(), 1);
}

#[tokio::test]
async fn three_devices_that_move_with_delivery_repeated_and_late_keep_one_copy_of_each_row() {
    let server = Server::default();
    let a = shelf("three-a", &["Middlemarch"]).await;
    let (b, c) = (shelf("three-b", &[]).await, shelf("three-c", &[]).await);
    let code = a.create(&server).await.credentials.recovery_code();
    b.join(&server, &code).await;
    c.join(&server, &code).await;
    converge(&[&a, &b, &c], &server).await;
    // a's book reaches the old library, which c never reads; b's and c's own never leave.
    a.add("Adam Bede").await;
    a.sync(&server).await.unwrap();
    b.add("Romola").await;
    c.exec("INSERT INTO notes (body, book_id) VALUES ('Gwendolen at the roulette table', 1)")
        .await;
    delete(&server, &a).await;

    let code = a.remake(&server).await;
    a.sync(&server).await.unwrap();
    server.repeat_last(3);
    // b's reads stop at a's first envelope, so its own lands after ones it has not read.
    server.lag_reads(Some(1));
    b.follow(&server, &code).await;
    b.sync(&server).await.unwrap();
    server.lag_reads(None);
    server.repeat_last(2);
    c.follow(&server, &code).await;
    converge(&[&a, &b, &c], &server).await;

    for d in [&a, &b, &c] {
        assert_eq!(d.on().await, a.on().await);
        assert_eq!(d.titles().await, ["Adam Bede", "Middlemarch", "Romola"]);
        assert_eq!(d.notes().await, ["Gwendolen at the roulette table"]);
    }
}

/// A move that stops before it commits leaves the device syncing with the library it moves from,
/// so nothing reaches the new one; making it again finishes it with the same library, and the
/// rows the old library took reach the device that follows.
#[tokio::test]
async fn a_move_stopped_before_it_commits_syncs_nothing_with_the_new_library() {
    for stop in [Stop::Registered, Stop::InsideMove] {
        let server = Server::default();
        let (a, b) = pair(&server, "before-commit").await;
        let from = a.on().await;
        // The old library took this book from a, and b never read it.
        a.add("Felix Holt").await;
        a.sync(&server).await.unwrap();
        delete(&server, &a).await;

        a.stopped_at(&server, stop).await;
        let to = a.next().await.credentials.library_id();
        let a = a.reopen().await;
        assert_eq!(a.on().await, from, "{stop:?}");
        a.sync_deleted(&server).await;
        assert!(
            server.log(to).is_empty(),
            "{stop:?}: the new library was synced"
        );

        let code = a.remake(&server).await;
        assert_eq!(a.on().await, to, "{stop:?}");
        b.follow(&server, &code).await;
        converge(&[&a, &b], &server).await;
        for d in [&a, &b] {
            assert_eq!(d.titles().await, ["Felix Holt", "Middlemarch"], "{stop:?}");
            assert_eq!(d.notes().await, ["Dorothea reads Casaubon"], "{stop:?}");
        }
    }
}

/// A transient error reading the destination must not turn the old server's
/// refusal into a permanent stop. The next automatic attempt finishes the move.
#[tokio::test]
async fn an_unavailable_destination_retries_after_the_old_library_is_deleted() {
    use fongo_sync_app::{Due, IfDue, Scheduler};
    use std::sync::atomic::AtomicI64;

    for stop in [Stop::Registered, Stop::Moved] {
        let server = Server::default();
        let (a, _b) = pair(&server, "retry-destination").await;
        let from = a.on().await;
        delete(&server, &a).await;
        a.stopped_at(&server, stop).await;
        let to = a.next().await.credentials.library_id();
        let clock = Arc::new(AtomicI64::new(1_700_000_000_000));
        let scheduler = Scheduler::new(&a.dir, from, "1.0").with_clock({
            let clock = clock.clone();
            move || clock.load(Ordering::Relaxed)
        });
        let mut conn = a.conn().await;
        let replica = a.library.replica();
        a.store.next_unavailable.store(true, Ordering::SeqCst);
        let failed = scheduler
            .sync_if_due(&mut conn, replica, async |_| {
                a.library
                    .sync_stored(&server, &a.store, || server.time(), &mut ())
                    .await
            })
            .await;
        let due = scheduler
            .schedule(&mut conn, replica)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(due.why, Some(Due::Retry), "{stop:?}");
        assert!(
            matches!(&failed, Err(SyncError::Identity(e)) if matches!(e.as_ref(), MembershipError::Store(_))),
            "{failed:?}"
        );
        assert_eq!(a.on().await, from);
        a.store.next_unavailable.store(false, Ordering::SeqCst);
        assert_eq!(a.next().await.credentials.library_id(), to);
        clock.store(due.next_at.unwrap(), Ordering::Relaxed);
        let result = scheduler
            .sync_if_due(&mut conn, replica, async |_| {
                a.library
                    .sync_stored(&server, &a.store, || server.time(), &mut ())
                    .await
            })
            .await
            .unwrap();
        assert!(matches!(result, IfDue::Ran(synced) if synced.moved_to == Some(to)));
        scheduler.anew(to).await;
        assert_eq!(a.on().await, to);
        assert!(!a.next_file().exists());
        assert_eq!(server.libraries().len(), 2);
    }
}

#[tokio::test]
async fn a_limited_stored_sync_is_due_again_and_resumes_after_restart() {
    use fongo_sync_app::{Due, IfDue, Scheduler};

    let server = Server::default();
    let a = shelf("scheduled-source", &["Middlemarch"]).await;
    let b = shelf("scheduled-reader", &[]).await;
    let first = a.create(&server).await;
    let id = first.credentials.library_id();
    b.join(&server, &first.credentials.recovery_code()).await;
    a.sync(&server).await.unwrap();
    for _ in server.log_len()..1_001 {
        server.append_raw(&[0; 8]);
    }
    server.page_batches(1);
    let scheduler = Scheduler::new(&b.dir, id, "1");
    let limited = b.library.with_round_limit(1);
    let outcome = limited
        .sync_stored_if_due(&scheduler, &server, &b.store, || server.time(), &mut ())
        .await
        .unwrap();
    assert!(
        matches!(outcome, IfDue::Ran(ref synced) if synced.needs_another_round()),
        "{outcome:?}"
    );
    let mut conn = b.conn().await;
    let next = scheduler
        .schedule(&mut conn, b.library.replica())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.why, Some(Due::Notified));
    drop(scheduler);

    // The in-memory notification is gone. An opening sync still resumes
    // from the saved cursor, including the one-page verification read and
    // a second read of the last envelope, which does not open.
    let reopened = Scheduler::new(&b.dir, id, "1");
    let next = reopened
        .schedule(&mut conn, b.library.replica())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.why, Some(Due::Open));
    let reads = server.count(Endpoint::Read);
    let outcome = limited
        .sync_stored_if_due(&reopened, &server, &b.store, || server.time(), &mut ())
        .await
        .unwrap();
    assert!(
        matches!(outcome, IfDue::Ran(ref synced) if !synced.needs_another_round()),
        "{outcome:?}"
    );
    assert_eq!(server.count(Endpoint::Read) - reads, 3);
    let requests = server.requests();
    let outcome = limited
        .sync_stored_if_due(&reopened, &server, &b.store, || server.time(), &mut ())
        .await
        .unwrap();
    assert!(
        matches!(outcome, IfDue::NotDue { why: Due::Idle, .. }),
        "{outcome:?}"
    );
    assert_eq!(server.requests(), requests);
}

#[tokio::test]
async fn a_destination_stop_survives_the_automatic_switch_and_restart() {
    use fongo_sync_app::{Due, Scheduler};

    let server = Server::default();
    let (a, _b) = pair(&server, "scheduled-move").await;
    let from = a.on().await;
    delete(&server, &a).await;
    a.stopped_at(&server, Stop::Moved).await;
    let to = a.next().await.credentials.library_id();
    server.refuse(to, ErrorCode::DeviceRemoved);
    let scheduler = Scheduler::new(&a.dir, from, "1.0");
    let mut conn = a.conn().await;
    let replica = a.library.replica();
    let result = a
        .library
        .sync_stored_if_due(&scheduler, &server, &a.store, || server.time(), &mut ())
        .await;
    assert!(matches!(result, Err(SyncError::Client(_))));
    assert_eq!(a.on().await, to);
    drop(scheduler);
    let reopened = Scheduler::new(&a.dir, to, "1.0");
    let schedule = reopened
        .schedule(&mut conn, replica)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(schedule.why, Some(Due::Stopped));
    assert_eq!(
        schedule.stopped_by,
        Some(fongo_sync_app::Stop::DeviceRemoved)
    );
}

/// The switch is durable before the first sync with the destination. An app
/// needs the new library ID even if that sync cannot return a report.
#[tokio::test]
async fn a_stored_switch_is_reported_when_the_destination_refuses_sync() {
    use fongo_sync_app::{Ended, SyncFailure};

    let server = Server::default();
    let (a, _b) = pair(&server, "destination-refused").await;
    let from = a.on().await;
    let original = a.library.found_for(from).await.unwrap().unwrap();
    delete(&server, &a).await;
    a.stopped_at(&server, Stop::Moved).await;
    let to = a.next().await.credentials.library_id();
    *a.store.stop.lock().unwrap() = Some(Stop::Moved);
    let failed = a
        .library
        .sync_stored_with_switch(
            &server,
            &a.store,
            || server.time(),
            &mut (),
            |_| panic!("the store refused the switch"),
        )
        .await;
    assert!(matches!(failed, Err(SyncError::Identity(_))));
    *a.store.stop.lock().unwrap() = None;
    server.refuse(to, ErrorCode::DeviceRemoved);
    let mut switched = None;
    let result = a
        .library
        .sync_stored_with_switch(
            &server,
            &a.store,
            || server.time(),
            &mut (),
            |id| switched = Some(id),
        )
        .await;
    let error = result.unwrap_err();
    assert_eq!(
        error.ended(),
        Ended::Stopped(fongo_sync_app::Stop::DeviceRemoved)
    );
    assert_eq!(a.on().await, to);
    assert_eq!(switched, Some(to));
    assert!(!a.next_file().exists());
    // The store has switched, but the last successful sync still describes the source.
    assert_eq!(a.library.found().await.unwrap(), Some(original));
    assert_eq!(a.library.found_for(to).await.unwrap(), None);
    server.serve(to);
    let again = a
        .library
        .sync_stored_with_switch(
            &server,
            &a.store,
            || server.time(),
            &mut (),
            |_| panic!("already switched"),
        )
        .await
        .unwrap();
    assert_eq!(again.moved_to, None);
    assert_eq!(a.library.found_for(from).await.unwrap(), None);
    assert_eq!(
        a.library.found_for(to).await.unwrap().unwrap().library,
        Some(to)
    );
    assert!(again.sent() > 0);
}

#[tokio::test]
async fn a_stored_switch_is_reported_before_a_cancelled_destination_sync() {
    let server = Server::default();
    let (a, b) = pair(&server, "destination-cancelled").await;
    delete(&server, &a).await;
    a.stopped_at(&server, Stop::Moved).await;
    let to = a.next().await.credentials.library_id();
    let mut switched = None;
    a.add("Romola").await;
    server.hold_on(Endpoint::Append);
    {
        let mut apply = ();
        let sync = a.library.sync_stored_with_switch(
            &server,
            &a.store,
            || server.time(),
            &mut apply,
            |id| switched = Some(id),
        );
        tokio::select! {
            result = sync => panic!("expected an append, got {result:?}"),
            () = server.held() => {}
        }
    }
    server.release();
    assert_eq!(switched, Some(to));
    let a = a.reopen().await;
    assert_eq!(a.on().await, to);
    let code = a.identity().await.credentials.recovery_code();
    b.follow(&server, &code).await;
    converge(&[&a, &b], &server).await;
    assert_eq!(a.titles().await, ["Middlemarch", "Romola"]);
    assert_eq!(b.titles().await, a.titles().await);
    assert_eq!(server.libraries().len(), 2);
}

/// A move that committed and stopped before the switch leaves the old library refused by the
/// kernel, naming the new one; finishing the move, after a restart, makes the credentials stored
/// for it the device's own.
#[tokio::test]
async fn a_move_that_stopped_after_it_committed_is_finished() {
    let server = Server::default();
    let (a, b) = pair(&server, "after-commit").await;
    let from = a.on().await;
    a.add("Felix Holt").await;
    a.sync(&server).await.unwrap();
    delete(&server, &a).await;

    a.stopped_at(&server, Stop::Moved).await;
    let to = a.next().await.credentials.library_id();
    let a = a.reopen().await;
    assert_eq!(a.on().await, from);
    assert_eq!(a.moved_away(&server).await, to);
    let finished = a.finish(to).await.unwrap();
    assert_eq!(finished.credentials.library_id(), to);
    assert_eq!(a.on().await, to);
    assert!(!a.next_file().exists());
    assert_eq!(a.finish(to).await.unwrap().credentials.library_id(), to);

    a.sync(&server).await.unwrap();
    let code = a.identity().await.credentials.recovery_code();
    b.follow(&server, &code).await;
    converge(&[&a, &b], &server).await;
    for d in [&a, &b] {
        assert_eq!(d.titles().await, ["Felix Holt", "Middlemarch"]);
    }
}

/// A move that stored a registered destination and stopped before the database moved is not what
/// the check allowed once the device synced on: where the server then refuses the device, a sync
/// finishes nothing, as the old library may hold what the device never read. Its credentials stay,
/// so that rejoining reads the rest, and the move asked for again finishes.
#[tokio::test]
async fn a_move_that_stopped_before_it_committed_is_not_finished_on_an_old_check() {
    for code in [
        ErrorCode::DeviceRemoved,
        ErrorCode::UnknownDevice,
        ErrorCode::LibraryNotFound,
    ] {
        for discards in [false, true] {
            let server = Server::default();
            let (a, b) = pair(&server, "old-check").await;
            let from = a.on().await;
            let forced = Remake {
                force: true,
                ..asked(from)
            };
            *a.store.stop.lock().unwrap() = Some(Stop::Registered);
            let stopped = a.remake_as(&server, forced).await;
            assert!(
                matches!(stopped, Err(MembershipError::Store(_))),
                "{stopped:?}"
            );
            let to = a.next().await.credentials.library_id();
            let a = a.reopen().await;
            a.sync(&server).await.unwrap();
            b.add("Romola").await;
            b.sync(&server).await.unwrap();
            server.refuse(from, code);

            let synced = a
                .library
                .sync_stored(&server, &a.store, || server.time(), &mut ())
                .await;
            assert!(
                matches!(&synced, Err(SyncError::Client(ClientError::Server { code: got, .. })) if *got == code),
                "{synced:?}"
            );
            let finished = a.finish(to).await;
            assert!(
                matches!(finished, Err(MembershipError::MoveUnfinished)),
                "{finished:?}"
            );
            let asked_again = a.remake_as(&server, forced).await;
            assert!(
                matches!(asked_again, Err(MembershipError::NotChecked(_))),
                "{asked_again:?}"
            );
            assert_eq!(a.on().await, from);
            assert_eq!(a.next().await.credentials.library_id(), to);

            if discards {
                a.remade_and_discarded(&server).await.unwrap();
                assert_eq!(a.titles().await, ["Middlemarch"]);
            } else {
                server.serve(from);
                a.sync(&server).await.unwrap();
                a.remake_as(&server, forced).await.unwrap();
                assert_eq!(a.titles().await, ["Middlemarch", "Romola"]);
            }
            assert_eq!(a.on().await, to);
            assert_eq!(server.libraries().len(), 2);
        }
    }
}

/// Wherever a move stops once its new library is registered, a move that gives nothing up is
/// finished without discarding: asked for again it takes up the same library, and where the server
/// deleted the old one a stored sync finishes it too. A device that never synced the old library
/// keeps no record of it for the move to change, so there `finish_move` cannot tell a move that
/// committed from one that did not, and refuses both.
#[tokio::test]
async fn a_stopped_move_that_gives_nothing_up_is_finished_without_discarding() {
    for synced in [false, true] {
        for stop in [Stop::Registered, Stop::Moved] {
            for (deleted, by_sync) in [(false, false), (true, false), (true, true)] {
                let case = format!("{synced} {stop:?} {deleted} {by_sync}");
                let server = Server::default();
                let a = shelf("nothing-given-up-a", &["Middlemarch"]).await;
                a.create(&server).await;
                if synced {
                    a.sync(&server).await.unwrap();
                }
                a.add("Felix Holt").await;
                let from = a.on().await;
                if deleted {
                    delete(&server, &a).await;
                }
                let forced = Remake {
                    force: true,
                    ..asked(from)
                };
                *a.store.stop.lock().unwrap() = Some(stop);
                let stopped = a.remake_as(&server, forced).await;
                assert!(
                    matches!(stopped, Err(MembershipError::Store(_))),
                    "{case}: {stopped:?}"
                );
                let to = a.next().await.credentials.library_id();
                let a = a.reopen().await;

                if !(synced && stop == Stop::Moved) {
                    let finished = a.finish(to).await;
                    assert!(
                        matches!(finished, Err(MembershipError::MoveUnfinished)),
                        "{case}: {finished:?}"
                    );
                    assert_eq!(a.on().await, from, "{case}");
                    assert_eq!(a.next().await.credentials.library_id(), to, "{case}");
                }
                if by_sync {
                    let moved = a
                        .library
                        .sync_stored(&server, &a.store, || server.time(), &mut ())
                        .await
                        .unwrap();
                    assert_eq!(moved.moved_to, Some(to), "{case}");
                } else {
                    a.remake_as(&server, forced).await.unwrap();
                }
                assert_eq!(a.on().await, to, "{case}");
                assert!(!a.next_file().exists(), "{case}");
                assert_eq!(server.libraries().len(), 2, "{case}");

                let b = shelf("nothing-given-up-b", &[]).await;
                let code = a.identity().await.credentials.recovery_code();
                b.join(&server, &code).await;
                converge(&[&a, &b], &server).await;
                for d in [&a, &b] {
                    assert_eq!(d.titles().await, ["Felix Holt", "Middlemarch"], "{case}");
                }
            }
        }
    }
}

/// The identity stored is still the old library's, which the server may go on serving: the devices
/// asked about there are not those of the library the database is on, so neither call asks the
/// server, and both name the library to finish the move to, as a sync does.
#[tokio::test]
async fn devices_are_neither_listed_nor_removed_in_a_library_the_database_moved_from() {
    let server = Server::default();
    server.offer_removal(true);
    let (a, b) = pair(&server, "devices-moved").await;
    let device = b.identity().await.credentials.device_id();
    *a.store.stop.lock().unwrap() = Some(Stop::Moved);
    let forced = Remake {
        force: true,
        ..asked(a.on().await)
    };
    let stopped = a.remake_as(&server, forced).await;
    *a.store.stop.lock().unwrap() = None;
    assert!(
        matches!(stopped, Err(MembershipError::Store(_))),
        "{stopped:?}"
    );
    let to = a.next().await.credentials.library_id();
    assert_eq!(a.moved_away(&server).await, to);

    let requests = server.requests();
    let listed = a
        .library
        .list_devices(&server, &a.store, || server.time())
        .await;
    let removed = a
        .library
        .remove_device(&server, &a.store, device, || server.time())
        .await;
    let named = |got: &MembershipError| matches!(got, MembershipError::Client(ClientError::MovedAway { to: now }) if *now == to);
    assert!(
        listed.as_ref().is_err_and(named) && removed.as_ref().is_err_and(named),
        "{listed:?}\n{removed:?}"
    );
    assert_eq!(server.requests(), requests);
    b.sync(&server).await.unwrap();

    a.finish(to).await.unwrap();
    let listed = a
        .library
        .list_devices(&server, &a.store, || server.time())
        .await
        .unwrap();
    assert_eq!(listed.devices.len(), 1, "{listed:?}");
}

#[tokio::test]
async fn following_the_library_a_device_syncs_with_moves_nothing() {
    let server = Server::default();
    let a = shelf("already-on", &["Middlemarch"]).await;
    let code = a.create(&server).await.credentials.recovery_code();
    let got = a.followed(&server, &code).await;
    assert!(matches!(got, Err(MembershipError::AlreadyOn)), "{got:?}");
    assert!(!a.next_file().exists());

    let off = shelf("off", &["Middlemarch"]).await;
    let got = off.remake_as(&server, asked(LibraryId([1; 16]))).await;
    assert!(matches!(got, Err(MembershipError::Off)), "{got:?}");
    let got = off.follow_from(&server, LibraryId([1; 16]), &code).await;
    assert!(matches!(got, Err(MembershipError::Off)), "{got:?}");
}

/// Credentials stored for a library other than the one the database moved to, unreadable ones,
/// ones never registered and none at all are never taken up: nothing changes. Registered ones of
/// the library the database moved to are.
#[tokio::test]
async fn a_move_is_finished_only_with_the_credentials_of_the_library_moved_to() {
    let server = Server::default();
    let (a, _b) = pair(&server, "finished-only").await;
    let from = a.on().await;
    delete(&server, &a).await;
    a.stopped_at(&server, Stop::Registered).await;
    let stored = a.next().await.credentials.library_id();
    let a = a.reopen().await;
    let elsewhere = Credentials::for_new_library().unwrap();
    moved_elsewhere(&a, elsewhere.library_id()).await;
    assert_eq!(a.moved_away(&server).await, elsewhere.library_id());

    let unfinished = |got: Result<Identity, MembershipError>| {
        assert!(
            matches!(got, Err(MembershipError::MoveUnfinished)),
            "{got:?}"
        );
    };
    unfinished(a.finish(elsewhere.library_id()).await);
    unfinished(a.finish(stored).await);
    assert_eq!(a.on().await, from);
    assert_eq!(a.next().await.credentials.library_id(), stored);
    std::fs::write(a.next_file(), b"not an identity").unwrap();
    unfinished(a.finish(elsewhere.library_id()).await);
    std::fs::remove_file(a.next_file()).unwrap();
    unfinished(a.finish(elsewhere.library_id()).await);
    let mut pending = Identity::new(elsewhere, SERVER, Purpose::Join);
    a.store.store_next(&pending).await.unwrap();
    unfinished(a.finish(pending.credentials.library_id()).await);
    assert_eq!(a.on().await, from);

    pending.registration = Registration::Member;
    a.store.store_next(&pending).await.unwrap();
    let finished = a.finish(pending.credentials.library_id()).await.unwrap();
    assert_eq!(a.on().await, finished.credentials.library_id());
    assert!(!a.next_file().exists());
}

/// A move that committed and lost the credentials it stored is finished by following the new
/// library with its recovery code.
#[tokio::test]
async fn a_move_that_lost_its_credentials_is_finished_by_following_the_new_library() {
    let server = Server::default();
    let (a, b) = pair(&server, "lost-follow").await;
    a.add("Felix Holt").await;
    a.sync(&server).await.unwrap();
    delete(&server, &a).await;
    a.stopped_at(&server, Stop::Moved).await;
    let next = a.next().await;
    let (to, code) = (
        next.credentials.library_id(),
        next.credentials.recovery_code(),
    );
    std::fs::remove_file(a.next_file()).unwrap();
    let a = a.reopen().await;
    assert_eq!(a.moved_away(&server).await, to);
    let got = a.finish(to).await;
    assert!(
        matches!(got, Err(MembershipError::MoveUnfinished)),
        "{got:?}"
    );

    a.follow(&server, &code).await;
    assert_eq!(a.on().await, to);
    b.follow(&server, &code).await;
    converge(&[&a, &b], &server).await;
    for d in [&a, &b] {
        assert_eq!(d.titles().await, ["Felix Holt", "Middlemarch"]);
    }
}

/// Leaving drops the identity a stopped move stored, and so does a create or a join.
#[tokio::test]
async fn leaving_or_registering_drops_the_identity_a_stopped_move_stored() {
    let server = Server::default();
    let (a, _b) = pair(&server, "leave-drops").await;
    delete(&server, &a).await;
    a.stopped_at(&server, Stop::Registered).await;
    assert!(a.next_file().exists());
    a.library.leave_and_discard(&a.store).await.unwrap();
    assert!(!a.next_file().exists());
    assert_eq!(a.keys.names(), Vec::<String>::new());

    let left = Identity::new(
        Credentials::for_new_library().unwrap(),
        SERVER,
        Purpose::Create,
    );
    a.store.store_next(&left).await.unwrap();
    a.create(&server).await;
    assert!(!a.next_file().exists());
    assert_eq!(a.keys.names().len(), 1);
}

/// The keychain item of the library moved from that cannot be deleted stays, and the move
/// succeeds all the same; it is told of as left over, and deleted once the keychain takes it.
/// So is one a leave could not delete, which a later create deletes.
#[tokio::test]
async fn a_keychain_that_keeps_the_old_item_fails_no_move() {
    let server = Server::default();
    let (a, b) = pair(&server, "keeps-old").await;
    let old = a.keys.names();
    assert_eq!(old.len(), 1);
    delete(&server, &a).await;

    a.stopped_at(&server, Stop::Moved).await;
    a.keys.refuse_deletes.store(true, Ordering::SeqCst);
    let to = a.moved_away(&server).await;
    a.finish(to).await.unwrap();
    a.sync(&server).await.unwrap();
    let names = a.keys.names();
    assert_eq!(names.len(), 2, "{names:?}");
    assert!(names.contains(&old[0]));
    assert!(
        names.iter().any(|n| n.starts_with(&to.to_hex())),
        "{names:?}"
    );
    assert!(a.store.file.keychain_items_left().unwrap());
    assert!(!a.store.file.remove_keychain_items_left().await.unwrap());
    a.keys.refuse_deletes.store(false, Ordering::SeqCst);
    assert!(a.store.file.remove_keychain_items_left().await.unwrap());
    assert!(!a.store.file.keychain_items_left().unwrap());
    assert_eq!(a.keys.names().len(), 1);
    let code = a.identity().await.credentials.recovery_code();
    b.follow(&server, &code).await;
    converge(&[&a, &b], &server).await;
    assert_eq!(b.titles().await, ["Middlemarch"]);

    a.keys.refuse_deletes.store(true, Ordering::SeqCst);
    a.library.leave_and_discard(&a.store).await.unwrap();
    assert!(a.store.file.keychain_items_left().unwrap());
    assert_eq!(a.keys.names().len(), 1);
    a.keys.refuse_deletes.store(false, Ordering::SeqCst);
    let created = a.create(&server).await;
    assert!(!a.store.file.keychain_items_left().unwrap());
    let names = a.keys.names();
    assert_eq!(names.len(), 1);
    assert!(
        names[0].starts_with(&created.credentials.library_id().to_hex()),
        "{names:?}"
    );
}

/// Two moves asked of one library at once make one library, whether two programs share the
/// directory or one is asked twice: the second finds the library changed, or the sync lock taken,
/// and does nothing. A follow from a library the device no longer syncs with does nothing either.
#[tokio::test]
async fn moves_asked_at_once_make_one_library() {
    let server = Server::default();
    let (a, b) = pair(&server, "at-once").await;
    delete(&server, &a).await;
    let one_done = |first: &Result<Identity, MembershipError>,
                    second: &Result<Identity, MembershipError>| {
        let refused = |r: &Result<Identity, MembershipError>| {
            matches!(
                r,
                Err(MembershipError::LibraryChanged | MembershipError::Busy)
            )
        };
        (first.is_ok() && refused(second)) || (refused(first) && second.is_ok())
    };

    let other = Shelf {
        library: open(&a.dir).await,
        store: Stopping::new(&a.dir, &a.keys),
        dir: a.dir.clone(),
        keys: a.keys.clone(),
    };
    let was = a.on().await;
    let (first, second) = tokio::join!(
        a.remake_as(&server, asked(was)),
        other.remake_as(&server, asked(was))
    );
    assert!(one_done(&first, &second), "{first:?} {second:?}");
    assert_eq!(server.libraries().len(), 2);
    assert_ne!(a.on().await, was);
    drop(other);

    let was = a.on().await;
    server.refuse(was, ErrorCode::LibraryDeleted);
    let (first, second) = tokio::join!(
        a.remake_as(&server, asked(was)),
        a.remake_as(&server, asked(was))
    );
    assert!(one_done(&first, &second), "{first:?} {second:?}");
    assert_eq!(server.libraries().len(), 3);
    let code = a.identity().await.credentials.recovery_code();
    let got = b.follow_from(&server, was, &code).await;
    assert!(
        matches!(got, Err(MembershipError::LibraryChanged)),
        "{got:?}"
    );
    b.follow(&server, &code).await;
    converge(&[&a, &b], &server).await;
    assert_eq!(b.titles().await, ["Middlemarch"]);
}

/// Credentials stored for a library the server refuses for good go, and the next remake makes a
/// library afresh rather than ask for that one again.
#[tokio::test]
async fn a_stored_library_the_server_refuses_for_good_is_made_afresh() {
    for code in [
        ErrorCode::LibraryDeleted,
        ErrorCode::LibraryNotFound,
        ErrorCode::DeviceRemoved,
    ] {
        let server = Server::default();
        let (a, b) = pair(&server, "refused-for-good").await;
        delete(&server, &a).await;
        a.stopped_at(&server, Stop::Registered).await;
        let stored = a.next().await.credentials.library_id();
        server.refuse(stored, code);
        let got = a.remade(&server).await;
        assert!(
            matches!(
                got,
                Err(MembershipError::Refused(_) | MembershipError::RemovedBeforeRegistering)
            ),
            "{code:?}: {got:?}"
        );
        assert!(!a.next_file().exists(), "{code:?}");

        let recovery = a.remake(&server).await;
        assert_ne!(a.on().await, stored, "{code:?}");
        assert_eq!(server.libraries().len(), 3, "{code:?}");
        b.follow(&server, &recovery).await;
        converge(&[&a, &b], &server).await;
        assert_eq!(b.titles().await, ["Middlemarch"], "{code:?}");
    }
}

/// Stored credentials of a library whose devices do not list this one, as where other keys hold
/// its id, go, and the next remake makes a library afresh; a device list that is not in the
/// documented form keeps them.
#[tokio::test]
async fn stored_credentials_of_a_library_other_keys_hold_are_made_afresh() {
    let server = Server::default();
    let (a, b) = pair(&server, "other-keys").await;
    delete(&server, &a).await;
    let held = b.remake(&server).await;
    let others = Credentials::for_recovery_code(&held).unwrap();
    let theirs = others.library_id();
    a.store
        .store_next(&Identity::new(others, SERVER, Purpose::Create))
        .await
        .unwrap();
    // The create's own read of the list, then the move's.
    server.answer_devices(&[Answer::AsIs, Answer::Garbled]);
    let got = a.remade(&server).await;
    assert!(matches!(got, Err(MembershipError::Client(_))), "{got:?}");
    assert!(a.next_file().exists());
    let got = a.remade(&server).await;
    assert!(matches!(got, Err(MembershipError::Refused(_))), "{got:?}");
    assert!(!a.next_file().exists());

    a.remake(&server).await;
    assert_ne!(a.on().await, theirs);
    assert_eq!(server.libraries().len(), 3);
}

/// Credentials stored for a library the server says exists, as where the answer to their create
/// was lost, go once the library's device list, in the documented form, lacks this device, and
/// the next remake makes a library afresh; a list in any other form keeps them, and the next
/// remake takes them up.
#[tokio::test]
async fn a_device_list_that_lacks_the_device_drops_the_credentials_it_was_read_with() {
    for answer in [Answer::Unlisted, Answer::Garbled] {
        let server = Server::default();
        let (a, _b) = pair(&server, "unlisted").await;
        delete(&server, &a).await;
        server.reset_after(Endpoint::Create, 1);
        assert!(a.remade(&server).await.is_err());
        let made = a.next().await.credentials.library_id();
        // The create's own read of the list, then the move's.
        server.answer_devices(&[Answer::Unlisted, answer]);
        let got = a.remade(&server).await;
        let dropped = answer == Answer::Unlisted;
        if dropped {
            assert!(matches!(got, Err(MembershipError::Refused(_))), "{got:?}");
        } else {
            assert!(matches!(got, Err(MembershipError::Client(_))), "{got:?}");
        }
        assert_eq!(a.next_file().exists(), !dropped, "{answer:?}");

        a.remake(&server).await;
        assert_eq!(a.on().await == made, !dropped, "{answer:?}");
        assert_eq!(server.libraries().len(), if dropped { 3 } else { 2 });
    }
}

/// Credentials stored for a library the server finds lapsed are kept: it may be the one a create
/// whose answer was lost made, and the lapse ends with a renewal. The next remake makes it.
#[tokio::test]
async fn a_stored_library_found_lapsed_keeps_its_credentials() {
    let server = Server::default();
    let (a, b) = pair(&server, "lapsed").await;
    delete(&server, &a).await;
    a.stopped_at(&server, Stop::Registered).await;
    let stored = a.next().await.credentials.library_id();
    server.refuse(stored, ErrorCode::LibraryLapsed);
    let got = a.remade(&server).await;
    assert!(matches!(got, Err(MembershipError::Client(_))), "{got:?}");
    assert_eq!(a.next().await.credentials.library_id(), stored);

    server.serve(stored);
    let code = a.remake(&server).await;
    assert_eq!(a.on().await, stored);
    assert_eq!(server.libraries().len(), 2);
    b.follow(&server, &code).await;
    converge(&[&a, &b], &server).await;
    assert_eq!(b.titles().await, ["Middlemarch"]);
}

/// Credentials a stopped move stored that no create went out with go, with their keychain item,
/// when a later move does not take them up; another move is refused while a create went out with
/// them, since the library it made may exist; leaving drops them all.
#[tokio::test]
async fn credentials_no_move_takes_up_leave_no_keychain_item() {
    let server = Server::default();
    let (a, b) = pair(&server, "no-item").await;
    delete(&server, &a).await;
    let code = b.remake(&server).await;
    *a.store.stop.lock().unwrap() = Some(Stop::Registered);
    let got = a.followed(&server, &code).await;
    *a.store.stop.lock().unwrap() = None;
    assert!(matches!(got, Err(MembershipError::Store(_))), "{got:?}");
    assert_eq!(a.keys.names().len(), 2);
    a.remake(&server).await;
    let names = a.keys.names();
    assert_eq!(names.len(), 1, "{names:?}");
    assert!(names[0].starts_with(&a.on().await.to_hex()), "{names:?}");

    delete(&server, &a).await;
    a.stopped_at(&server, Stop::Registered).await;
    assert_eq!(a.keys.names().len(), 2);
    let got = a.followed(&server, &code).await;
    assert!(
        matches!(got, Err(MembershipError::RemakeUnfinished)),
        "{got:?}"
    );
    assert_eq!(a.keys.names().len(), 2);
    a.library.leave_and_discard(&a.store).await.unwrap();
    assert_eq!(a.keys.names(), Vec::<String>::new());
}

/// A library this device made anew whose answer was lost stays reachable: another move is
/// refused until making it anew again finds it, and the device then moves on to the library the
/// others moved to, keeping one copy of each row.
#[tokio::test]
async fn a_remake_whose_answer_was_lost_is_found_by_the_next_remake() {
    let server = Server::default();
    let (a, b) = pair(&server, "answer-lost").await;
    delete(&server, &a).await;
    let code = b.remake(&server).await;
    server.reset_after(Endpoint::Create, 1);
    let got = a.remade(&server).await;
    assert!(matches!(got, Err(MembershipError::Client(_))), "{got:?}");
    assert_eq!(server.libraries().len(), 3);
    let made = a.next().await.credentials.library_id();
    assert!(a.next().await.create_sent);
    let got = a.followed(&server, &code).await;
    assert!(
        matches!(got, Err(MembershipError::RemakeUnfinished)),
        "{got:?}"
    );

    a.remake(&server).await;
    assert_eq!(a.on().await, made);
    assert_eq!(server.libraries().len(), 3);
    a.follow(&server, &code).await;
    converge(&[&a, &b], &server).await;
    for d in [&a, &b] {
        assert_eq!(d.titles().await, ["Middlemarch"]);
        assert_eq!(d.notes().await, ["Dorothea reads Casaubon"]);
    }
}

/// Credentials a remake stored and never sent a create with go when the device follows the
/// library another made: the follow goes ahead, and no library is made for them. Registered
/// ones stay, however they were marked.
#[tokio::test]
async fn credentials_no_create_went_out_with_give_way_to_a_follow() {
    let server = Server::default();
    let (a, b) = pair(&server, "never-sent").await;
    delete(&server, &a).await;
    let code = b.remake(&server).await;
    let mut registered = Identity::new(
        Credentials::for_new_library().unwrap(),
        SERVER,
        Purpose::Create,
    );
    registered.registration = Registration::Member;
    a.store.store_next(&registered).await.unwrap();
    let got = a.followed(&server, &code).await;
    assert!(
        matches!(got, Err(MembershipError::RemakeUnfinished)),
        "{got:?}"
    );
    a.store.remove_next().await.unwrap();

    let creates = server.count(Endpoint::Create);
    a.stopped_at(&server, Stop::Sending).await;
    let stored = a.next().await;
    assert!(!stored.create_sent);
    assert_eq!(stored.registration, Registration::Pending);
    assert_eq!(server.count(Endpoint::Create), creates);
    a.follow(&server, &code).await;
    assert_eq!(a.on().await, b.on().await);
    assert!(a.store.load_next().await.unwrap().is_none());
    assert_eq!(server.count(Endpoint::Create), creates);
    assert_eq!(server.libraries().len(), 2);
    converge(&[&a, &b], &server).await;
    for d in [&a, &b] {
        assert_eq!(d.titles().await, ["Middlemarch"]);
    }
}

/// A remake whose create the transport never sent, as when the server's port refused the
/// connection, leaves its credentials unmarked, and they give way to a follow. Once a create
/// with them may have gone out, they stay marked, a repeat that is never sent included.
#[tokio::test]
async fn credentials_whose_create_was_never_sent_give_way_to_a_follow() {
    let server = Server::default();
    let (a, b) = pair(&server, "unsent").await;
    delete(&server, &a).await;
    let code = b.remake(&server).await;
    let libraries = server.libraries().len();
    server.unreachable_at(Endpoint::Create, 1);
    let got = a.remade(&server).await;
    assert!(
        matches!(&got, Err(MembershipError::Client(ClientError::Transport(e))) if e.is_unsent()),
        "{got:?}"
    );
    let stored = a.next().await;
    assert!(!stored.create_sent);
    assert_eq!(stored.registration, Registration::Pending);
    a.follow(&server, &code).await;
    assert_eq!(a.on().await, b.on().await);
    assert!(a.store.load_next().await.unwrap().is_none());
    assert_eq!(server.libraries().len(), libraries);

    delete(&server, &a).await;
    let code = b.remake(&server).await;
    let libraries = server.libraries().len();
    server.drop_at(Endpoint::Create, 1);
    let got = a.remade(&server).await;
    assert!(
        matches!(&got, Err(MembershipError::Client(ClientError::Transport(e))) if !e.is_unsent()),
        "{got:?}"
    );
    assert!(a.next().await.create_sent);
    server.unreachable_at(Endpoint::Create, 1);
    let got = a.remade(&server).await;
    assert!(
        matches!(&got, Err(MembershipError::Client(ClientError::Transport(e))) if e.is_unsent()),
        "{got:?}"
    );
    assert!(a.next().await.create_sent);
    let got = a.followed(&server, &code).await;
    assert!(
        matches!(got, Err(MembershipError::RemakeUnfinished)),
        "{got:?}"
    );
    assert_eq!(server.libraries().len(), libraries);

    a.remake(&server).await;
    a.follow(&server, &code).await;
    converge(&[&a, &b], &server).await;
    for d in [&a, &b] {
        assert_eq!(d.on().await, b.on().await);
        assert_eq!(d.titles().await, ["Middlemarch"]);
        assert_eq!(d.notes().await, ["Dorothea reads Casaubon"]);
    }
}

/// A move finished while the keychain cannot be asked changes nothing, and is finished once it
/// answers.
#[tokio::test]
async fn a_move_finished_while_the_keychain_cannot_be_asked_is_finished_later() {
    let server = Server::default();
    let (a, _b) = pair(&server, "keychain-unavailable").await;
    let from = a.on().await;
    delete(&server, &a).await;
    a.stopped_at(&server, Stop::Moved).await;
    let to = a.next().await.credentials.library_id();
    a.keys.held.fail(Some(KeychainError::Unavailable));
    for _ in 0..2 {
        let got = a.finish(to).await;
        assert!(matches!(got, Err(MembershipError::Store(_))), "{got:?}");
    }
    a.keys.held.fail(None);
    assert_eq!(a.on().await, from);
    a.finish(to).await.unwrap();
    assert_eq!(a.on().await, to);
    a.sync(&server).await.unwrap();
}

/// A move that committed and lost the credentials it stored is finished by making the library
/// anew again: the database moves on from the library it moved to, and every row reaches the
/// newest, what the deleted library took and what it never did.
#[tokio::test]
async fn a_move_that_lost_its_credentials_is_finished_by_remaking_again() {
    let server = Server::default();
    let (a, b) = pair(&server, "lost-remake").await;
    a.add("Felix Holt").await;
    a.sync(&server).await.unwrap();
    delete(&server, &a).await;
    a.add("Romola").await;
    a.stopped_at(&server, Stop::Moved).await;
    let lost = a.next().await.credentials.library_id();
    std::fs::remove_file(a.next_file()).unwrap();
    let a = a.reopen().await;
    assert_eq!(a.moved_away(&server).await, lost);

    // What the library the database is of holds cannot be asked for without its credentials.
    let got = a.remade(&server).await;
    assert!(
        matches!(
            got,
            Err(MembershipError::NotChecked(ClientError::MovedAway { to })) if to == lost
        ),
        "{got:?}"
    );
    let made = a.remade_and_discarded(&server).await.unwrap();
    let code = made.credentials.recovery_code();
    assert_ne!(a.on().await, lost);
    b.follow(&server, &code).await;
    converge(&[&a, &b], &server).await;
    for d in [&a, &b] {
        assert_eq!(d.titles().await, ["Felix Holt", "Middlemarch", "Romola"]);
        assert_eq!(d.notes().await, ["Dorothea reads Casaubon"]);
    }
}

/// A server that creates a library only with an entitlement takes a remake with a token, and
/// refuses one without before any library is made; the device that follows needs none.
#[tokio::test]
async fn a_remake_where_the_server_requires_an_entitlement_takes_a_token() {
    let server = Server::default();
    let (a, b) = pair(&server, "entitlement").await;
    server.require_entitlement("for any library");
    delete(&server, &a).await;
    let seen = a.on().await;
    let with = |entitlement| {
        a.remake_as(
            &server,
            Remake {
                seen,
                entitlement,
                force: false,
            },
        )
    };
    let got = with(None).await;
    assert!(
        matches!(got, Err(MembershipError::EntitlementNeeded)),
        "{got:?}"
    );
    let got = with(Some("not one")).await;
    assert!(
        matches!(got, Err(MembershipError::EntitlementRefused(_))),
        "{got:?}"
    );
    assert_eq!(server.libraries().len(), 1);
    let code = with(Some("for any library"))
        .await
        .unwrap()
        .credentials
        .recovery_code();
    assert_eq!(server.libraries().len(), 2);
    b.follow(&server, &code).await;
    converge(&[&a, &b], &server).await;
    assert_eq!(b.notes().await, ["Dorothea reads Casaubon"]);
}

/// Credentials whose first create the server refused for want of an entitlement go, so a follow
/// goes ahead. Once a create may have gone out with them, the refusal keeps them, since the
/// library it made may exist, and making it anew with a token finishes it.
#[tokio::test]
async fn credentials_whose_first_create_wanted_an_entitlement_give_way_to_a_follow() {
    let server = Server::default();
    let (a, b) = pair(&server, "unentitled").await;
    delete(&server, &a).await;
    let code = b.remake(&server).await;
    server.require_entitlement("for any library");
    let seen = a.on().await;
    let with = |entitlement| {
        a.remake_as(
            &server,
            Remake {
                seen,
                entitlement,
                force: false,
            },
        )
    };
    let libraries = server.libraries().len();
    let got = with(None).await;
    assert!(
        matches!(got, Err(MembershipError::EntitlementNeeded)),
        "{got:?}"
    );
    assert!(a.store.load_next().await.unwrap().is_none());
    let got = with(Some("not one")).await;
    assert!(
        matches!(got, Err(MembershipError::EntitlementRefused(_))),
        "{got:?}"
    );
    assert!(a.store.load_next().await.unwrap().is_none());

    server.drop_at(Endpoint::Create, 1);
    let got = with(Some("not one")).await;
    assert!(matches!(got, Err(MembershipError::Client(_))), "{got:?}");
    let marked = a.next().await;
    assert!(marked.create_sent);
    let got = with(Some("not one")).await;
    assert!(
        matches!(got, Err(MembershipError::EntitlementRefused(_))),
        "{got:?}"
    );
    let kept = a.next().await;
    assert!(kept.create_sent);
    assert_eq!(
        kept.credentials.library_id(),
        marked.credentials.library_id()
    );
    let got = a.followed(&server, &code).await;
    assert!(
        matches!(got, Err(MembershipError::RemakeUnfinished)),
        "{got:?}"
    );
    assert_eq!(server.libraries().len(), libraries);

    with(Some("for any library")).await.unwrap();
    assert_eq!(a.on().await, marked.credentials.library_id());
    assert_eq!(server.libraries().len(), libraries + 1);
    a.follow(&server, &code).await;
    converge(&[&a, &b], &server).await;
    for d in [&a, &b] {
        assert_eq!(d.on().await, b.on().await);
        assert_eq!(d.notes().await, ["Dorothea reads Casaubon"]);
    }
}

#[tokio::test]
async fn suspended_capture_stops_registration_until_edits_can_move() {
    use fongo_sync_client::sqlite::Error;

    for lost_trigger in [false, true] {
        let server = Server::default();
        let (a, b) = pair(&server, "pause-before-move").await;
        let from = a.on().await;
        let forced = Remake {
            force: true,
            ..asked(from)
        };
        if lost_trigger {
            a.exec("DROP TRIGGER fongo_books_ai").await;
        } else {
            a.library
                .replica()
                .suspend(&mut a.conn().await)
                .await
                .unwrap();
        }
        a.add("Romola").await;
        let requests = server.requests();
        let result = a.remake_as(&server, forced).await;
        assert_eq!(server.requests(), requests);
        assert!(
            matches!(result, Err(MembershipError::Kernel(Error::Suspended))),
            "{result:?}"
        );
        assert_eq!(a.on().await, from);
        assert!(!a.next_file().exists());

        a.library.settle().await.unwrap();
        let code = a
            .remake_as(&server, forced)
            .await
            .unwrap()
            .credentials
            .recovery_code();
        b.follow(&server, &code).await;
        converge(&[&a, &b], &server).await;
        assert_eq!(b.titles().await, ["Middlemarch", "Romola"]);
        assert_eq!(server.libraries().len(), 2);
    }
}

#[tokio::test]
async fn suspended_capture_during_registration_keeps_the_new_library_for_retry() {
    use fongo_sync_client::sqlite::Error;
    let server = Server::default();
    let a = shelf("pause-during-create", &["Middlemarch"]).await;
    let from = a.create(&server).await.credentials.library_id();
    let forced = Remake {
        force: true,
        ..asked(from)
    };
    server.hold_on(Endpoint::Create);
    let pause = async {
        server.held().await;
        a.library
            .replica()
            .suspend(&mut a.conn().await)
            .await
            .unwrap();
        server.release();
    };
    let (result, ()) = tokio::join!(a.remake_as(&server, forced), pause);
    assert!(matches!(
        result,
        Err(MembershipError::Kernel(Error::Suspended))
    ));
    assert_eq!(a.on().await, from);
    let to = a.next().await.credentials.library_id();
    a.library.settle().await.unwrap();
    // The database did not move, so the move is asked for again, which looks again.
    a.remake_as(&server, forced).await.unwrap();
    assert_eq!(a.on().await, to);
    assert_eq!(server.libraries().len(), 2);
}

async fn upgrade_registry(a: &Shelf) -> Registry {
    use fongo_sync_client::sqlite::Replica;
    a.exec("ALTER TABLE books ADD COLUMN review TEXT").await;
    let mut collections = registry().collections().to_vec();
    let books = collections.iter_mut().find(|c| c.name == "books").unwrap();
    *books = books.clone().field("review");
    let registry = Registry::new(collections).unwrap();
    Replica::new(registry.clone())
        .install(&mut a.conn().await)
        .await
        .unwrap();
    registry
}

#[tokio::test]
async fn newer_client_tables_prevent_destination_registration_and_preserve_a_pending_switch() {
    use fongo_sync_app::{Ended, Stop as SyncStop, SyncFailure};

    let server = Server::default();
    let (a, b) = pair(&server, "client-upgrade-move").await;
    let from = a.on().await;
    delete(&server, &a).await;
    a.stopped_at(&server, Stop::Moved).await;
    let to = a.next().await.credentials.library_id();
    let code = a.next().await.credentials.recovery_code();
    b.exec("UPDATE fongo_client_meta SET layout = 1000").await;
    let mut conn = a.conn().await;
    let layout: i64 = sqlx::query_scalar("SELECT layout FROM fongo_client_meta")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    a.exec("UPDATE fongo_client_meta SET layout = 1000").await;
    let requests = server.requests();
    let refused = |result: Result<Identity, MembershipError>| {
        assert!(
            matches!(
                &result,
                Err(MembershipError::Move(ClientError::NewerClientTables {
                    found: 1000,
                    ..
                }))
            ),
            "{result:?}"
        );
    };
    refused(b.followed(&server, &code).await);
    assert!(b.store.load_next().await.unwrap().is_none());
    assert_eq!(b.on().await, from);
    refused(a.followed(&server, &code).await);
    refused(
        a.remake_as(
            &server,
            Remake {
                force: true,
                ..asked(from)
            },
        )
        .await,
    );
    refused(a.finish(to).await);
    let error = a
        .library
        .sync_stored(&server, &a.store, || server.time(), &mut ())
        .await
        .unwrap_err();
    assert_eq!(error.ended(), Ended::Stopped(SyncStop::NeedsUpdate));
    assert_eq!(server.requests(), requests);
    assert_eq!(a.on().await, from);
    assert_eq!(a.next().await.credentials.library_id(), to);

    sqlx::query("UPDATE fongo_client_meta SET layout = ?")
        .bind(layout)
        .execute(&mut conn)
        .await
        .unwrap();
    a.finish(to).await.unwrap();
    assert_eq!(a.on().await, to);
    assert_eq!(server.requests(), requests);
    sqlx::query("UPDATE fongo_client_meta SET layout = ?")
        .bind(layout)
        .execute(&mut b.conn().await)
        .await
        .unwrap();
    b.follow(&server, &code).await;
    assert_eq!(b.on().await, to);
    converge(&[&a, &b], &server).await;
}

#[tokio::test]
async fn an_app_schema_change_blocks_a_move_before_or_during_registration() {
    struct Guard;
    impl fongo_sync_app::Hooks for Guard {
        async fn check_schema(&self, conn: &mut SqliteConnection) -> Result<(), BoxError> {
            let version: i64 = sqlx::query_scalar("PRAGMA user_version")
                .fetch_one(conn)
                .await?;
            if version > 1 {
                return Err("newer app schema".into());
            }
            Ok(())
        }
    }
    for during in [false, true] {
        let server = Server::default();
        let a = shelf("schema-change-move", &["Middlemarch"]).await;
        let from = a.create(&server).await.credentials.library_id();
        a.sync(&server).await.unwrap();
        a.sync(&server).await.unwrap();
        let cursor = fongo_sync_client::cursor(&mut a.conn().await, from)
            .await
            .unwrap();
        assert!(cursor > 0);
        let mut config = Config::new(options(&a.dir.join("library.db")), registry());
        config.state_dir = Some(a.dir.clone());
        let old = Library::open(config, Guard, &()).await.unwrap().library;
        let upgrade = "PRAGMA user_version = 2";
        if during {
            server.hold_on(Endpoint::Create);
        } else {
            a.exec(upgrade).await;
        }
        let requests = server.requests();
        let remake = old.remake(
            &server,
            &server,
            SERVER,
            &a.store,
            &(),
            Remake {
                force: true,
                ..asked(from)
            },
            || server.time(),
        );
        let result = if during {
            tokio::pin!(remake);
            tokio::select! {
                result = &mut remake => panic!("remake ended before registration: {result:?}"),
                _ = server.held() => {}
            }
            a.exec(upgrade).await;
            server.release();
            remake.await
        } else {
            remake.await
        };
        let refused = |result: Result<Identity, MembershipError>| {
            assert!(
                matches!(&result, Err(MembershipError::Move(ClientError::Application(e))) if e.to_string() == "newer app schema"),
                "{result:?}"
            );
        };
        refused(result);
        assert_eq!(a.on().await, from);
        assert_eq!(
            fongo_sync_client::cursor(&mut a.conn().await, from)
                .await
                .unwrap(),
            cursor
        );
        if !during {
            assert_eq!(server.requests(), requests);
            assert!(a.store.load_next().await.unwrap().is_none());
            continue;
        }

        // Registration succeeded, but the database still belongs to the
        // source. Only a compatible app may complete the move and switch.
        let to = a.next().await.credentials.library_id();
        let requests = server.requests();
        refused(old.finish_move(&a.store, to).await);
        assert_eq!(a.on().await, from);
        assert_eq!(a.next().await.credentials.library_id(), to);
        assert_eq!(server.requests(), requests);
        // The database did not move, so the move is asked for again, which looks again.
        let unmoved = a.finish(to).await;
        assert!(
            matches!(unmoved, Err(MembershipError::MoveUnfinished)),
            "{unmoved:?}"
        );
        let again = Remake {
            force: true,
            ..asked(from)
        };
        a.remake_as(&server, again).await.unwrap();
        assert_eq!(a.on().await, to);
        assert_eq!(server.libraries().len(), 2);
        a.sync(&server).await.unwrap();
        let b = shelf("schema-change-follower", &[]).await;
        b.join(&server, &a.identity().await.credentials.recovery_code())
            .await;
        b.sync(&server).await.unwrap();
        assert_eq!(b.titles().await, ["Middlemarch"]);
    }
}

#[tokio::test]
async fn a_newer_registry_during_registration_preserves_the_destination_for_retry() {
    use fongo_sync_client::sqlite::Error;

    let server = Server::default();
    let a = shelf("upgrade-during-create", &["Middlemarch"]).await;
    let from = a.create(&server).await.credentials.library_id();
    let forced = Remake {
        force: true,
        ..asked(from)
    };
    server.hold_on(Endpoint::Create);
    let upgrade = async {
        server.held().await;
        let registry = upgrade_registry(&a).await;
        server.release();
        registry
    };
    let (result, registry) = tokio::join!(a.remake_as(&server, forced), upgrade);
    assert!(
        matches!(&result, Err(MembershipError::Kernel(Error::NewerRegistry { field, .. })) if field == "review"),
        "{result:?}"
    );
    assert_eq!(a.on().await, from);
    let to = a.next().await.credentials.library_id();
    assert_ne!(from, to);
    assert_eq!(server.libraries().len(), 2);
    let mut config = Config::new(options(&a.dir.join("library.db")), registry);
    config.state_dir = Some(a.dir.clone());
    let updated = Library::open(config, (), &()).await.unwrap().library;
    // The database did not move, so the move is asked for again, which looks again.
    let clock = || server.time();
    updated
        .remake(&server, &server, SERVER, &a.store, &(), forced, clock)
        .await
        .unwrap();
    assert_eq!(a.on().await, to);
    assert_eq!(server.libraries().len(), 2);
}

/// An older app must leave both identities and the server alone, including
/// when a previous move committed but its identity switch was interrupted.
#[tokio::test]
async fn a_newer_registry_prevents_a_move_and_preserves_an_unfinished_switch() {
    use fongo_sync_client::sqlite::Error;
    for interrupted in [false, true] {
        let server = Server::default();
        let (a, b) = pair(&server, "upgrade-move").await;
        let from = a.on().await;
        delete(&server, &a).await;
        let target = if interrupted {
            a.stopped_at(&server, Stop::Moved).await;
            Some(a.next().await.credentials.library_id())
        } else {
            None
        };
        let code = b.remake(&server).await;
        let registry = upgrade_registry(&a).await;
        let requests = server.requests();
        let refused = |result: Result<Identity, MembershipError>| {
            assert!(
                matches!(&result, Err(MembershipError::Kernel(Error::NewerRegistry { field, .. })) if field == "review"),
                "{result:?}"
            );
        };
        if let Some(to) = target {
            refused(a.finish(to).await);
        }
        refused(
            a.remake_as(
                &server,
                Remake {
                    force: true,
                    ..asked(from)
                },
            )
            .await,
        );
        refused(a.followed(&server, &code).await);
        assert_eq!(server.requests(), requests);
        assert_eq!(a.on().await, from);
        assert_eq!(
            a.store
                .load_next()
                .await
                .unwrap()
                .map(|i| i.credentials.library_id()),
            target
        );
        if let Some(to) = target {
            let mut config = Config::new(options(&a.dir.join("library.db")), registry);
            config.state_dir = Some(a.dir.clone());
            let updated = Library::open(config, (), &()).await.unwrap().library;
            updated.finish_move(&a.store, to).await.unwrap();
            assert_eq!(a.on().await, to);
        }
    }
}

/// A remake is refused while the server still serves the library this device syncs with, or
/// cannot be asked, unless forced; it asks only once it knows the library it asks of is the one
/// the caller saw.
#[tokio::test]
async fn a_remake_of_a_library_still_served_is_refused_unless_forced() {
    let server = Server::default();
    let (a, b) = pair(&server, "still-served").await;
    let got = a.remade(&server).await;
    assert!(matches!(got, Err(MembershipError::StillServed)), "{got:?}");
    server.drop_at(Endpoint::Devices, 1);
    let got = a.remade(&server).await;
    assert!(matches!(got, Err(MembershipError::NotAsked(_))), "{got:?}");
    let asked_before = server.count(Endpoint::Devices);
    let got = a.remake_as(&server, asked(LibraryId([1; 16]))).await;
    assert!(
        matches!(got, Err(MembershipError::LibraryChanged)),
        "{got:?}"
    );
    assert_eq!(server.count(Endpoint::Devices), asked_before);
    assert_eq!(server.libraries().len(), 1);
    assert!(!a.next_file().exists());

    let seen = a.on().await;
    let forced = Remake {
        seen,
        entitlement: None,
        force: true,
    };
    let code = a
        .remake_as(&server, forced)
        .await
        .unwrap()
        .credentials
        .recovery_code();
    assert_ne!(a.on().await, seen);
    b.follow(&server, &code).await;
    converge(&[&a, &b], &server).await;
    assert_eq!(b.titles().await, ["Middlemarch"]);
}

/// A remake goes ahead where the server says that the library was deleted or is not there, or
/// that it removed this device or does not know it. The library may still be there after all but
/// the first, on this server or, where it has no such library, on the one it was made on, with what
/// this device cannot ask for, so then only a call that gives it up goes ahead, and the refusal
/// before it changes nothing.
#[tokio::test]
async fn a_remake_goes_ahead_where_the_library_is_not_served_to_this_device() {
    for code in [
        ErrorCode::LibraryDeleted,
        ErrorCode::LibraryNotFound,
        ErrorCode::DeviceRemoved,
        ErrorCode::UnknownDevice,
    ] {
        let server = Server::default();
        let (a, _b) = pair(&server, "not-served").await;
        let from = a.on().await;
        server.refuse(from, code);
        if code != ErrorCode::LibraryDeleted {
            let got = a.remade(&server).await;
            assert!(
                matches!(got, Err(MembershipError::NotChecked(_))),
                "{got:?}"
            );
            assert_eq!(a.on().await, from);
            assert!(!a.next_file().exists());
            assert_eq!(server.libraries().len(), 1);
            a.remade_and_discarded(&server).await.unwrap();
        } else {
            a.remade(&server).await.unwrap();
        }
        assert_ne!(a.on().await, from, "{code:?}");
    }
    let server = Server::default();
    let (a, _b) = pair(&server, "lapsed-served").await;
    server.refuse(a.on().await, ErrorCode::LibraryLapsed);
    let got = a.remade(&server).await;
    assert!(matches!(got, Err(MembershipError::NotAsked(_))), "{got:?}");
}

/// A store whose switch stops between storing the identity a move went to and removing it keeps
/// both of one library; finishing the move removes the one kept for the move, and so does the
/// next move from that library, which makes a library afresh rather than take it up.
#[tokio::test]
async fn a_default_switch_that_stops_part_way_is_finished() {
    for finished in [true, false] {
        let server = Server::default();
        let a = shelf_with("default-switch", &["Middlemarch"], |_, _| Memory::default()).await;
        a.create(&server).await;
        a.sync(&server).await.unwrap();
        delete(&server, &a).await;
        a.store.fail_next_removal.store(true, Ordering::SeqCst);
        let got = a.remade(&server).await;
        assert!(matches!(got, Err(MembershipError::Store(_))), "{got:?}");
        let to = a.on().await;
        assert_eq!(a.next().await.credentials.library_id(), to);
        if finished {
            a.finish(to).await.unwrap();
        } else {
            delete(&server, &a).await;
            a.remake(&server).await;
            assert_ne!(a.on().await, to);
        }
        assert!(a.store.load_next().await.unwrap().is_none());
        a.sync(&server).await.unwrap();
    }
}

/// The scheduler decides to run while a move holds the library turn.
/// Once admitted, the old job must not sync the destination on the
/// source's schedule, even if the new identity is already usable.
#[tokio::test]
async fn a_scheduled_sync_queued_behind_a_move_leaves_the_destination_alone() {
    use fongo_sync_app::{Due, Ended, IfDue, Scheduler, Status, SyncFailure};

    let server = Server::default();
    let a = shelf("queued-behind-move", &["Middlemarch"]).await;
    let from = a.create(&server).await.credentials.library_id();
    let scheduler = Scheduler::new(&a.dir, from, "1");
    let mut health = scheduler.health();
    let reads = server.count(Endpoint::Read);
    let appends = server.count(Endpoint::Append);
    server.hold_on(Endpoint::Create);
    let moving = a.remake_as(
        &server,
        Remake {
            force: true,
            ..asked(from)
        },
    );
    let queued = async {
        server.held().await;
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
            result = &mut sync => panic!("sync did not wait for the move: {result:?}"),
            result = health.wait_for(|h| h.status == Status::Syncing) => { drop(result.unwrap()); }
        }
        server.release();
        sync.await
    };
    let (moved, result) = tokio::join!(moving, queued);
    let to = moved.unwrap().credentials.library_id();
    assert_ne!(from, to);
    // The move's own look at what the library left holds.
    assert_eq!(server.count(Endpoint::Read), reads + 1);
    assert_eq!(server.count(Endpoint::Append), appends);
    let error = result.unwrap_err();
    assert!(
        matches!(&error, SyncError::Identity(e) if matches!(**e, MembershipError::LibraryChanged))
    );
    assert_eq!(error.ended(), Ended::NoAttempt);
    let next = scheduler
        .schedule(&mut a.conn().await, a.library.replica())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.why, Some(Due::Open));
    assert!(next.backoff.is_none());
    scheduler.anew(to).await;
    let retry = a
        .library
        .sync_stored_if_due(&scheduler, &server, &a.store, || server.time(), &mut ())
        .await
        .unwrap();
    assert!(matches!(retry, IfDue::Ran(synced) if synced.sent() > 0));
}

/// Change the schedule after a job is admitted but before it gets the
/// library turn. Only the manual upload should contact the server.
async fn queued_after_upload(
    a: &Shelf,
    server: &Server,
    scheduler: &fongo_sync_app::Scheduler,
    change: impl AsyncFnOnce(),
) -> Result<fongo_sync_app::IfDue<fongo_sync_app::Synced>, SyncError> {
    use fongo_sync_app::Status;

    let mut health = scheduler.health();
    server.hold_on(Endpoint::Append);
    let queued = async {
        server.held().await;
        let mut apply = ();
        let sync =
            a.library
                .sync_stored_if_due(scheduler, server, &a.store, || server.time(), &mut apply);
        tokio::pin!(sync);
        tokio::select! {
            result = &mut sync => panic!("sync did not wait for the upload: {result:?}"),
            result = health.wait_for(|h| h.status == Status::Syncing) => { drop(result.unwrap()); }
        }
        change().await;
        server.release();
        sync.await
    };
    let manual = async {
        a.sync(server).await.unwrap();
        server.requests()
    };
    let (after_upload, outcome) = tokio::join!(manual, queued);
    assert_eq!(server.requests(), after_upload);
    outcome
}

/// Turning off automatic sync during a manual upload should leave that
/// upload alone and stop an automatic job still queued behind it.
#[tokio::test]
async fn opting_out_while_a_stored_sync_waits_skips_the_queued_job() {
    use fongo_sync_app::{IfDue, Scheduler};

    let server = Server::default();
    let a = shelf("queued-opt-out", &["Middlemarch"]).await;
    let id = a.create(&server).await.credentials.library_id();
    let scheduler = Scheduler::new(&a.dir, id, "1");
    let health = scheduler.health();
    let outcome = queued_after_upload(&a, &server, &scheduler, async || {
        scheduler.set_automatic(false).await.unwrap();
    })
    .await
    .unwrap();
    assert!(matches!(outcome, IfDue::Off), "{outcome:?}");
    assert_eq!(health.borrow().ended_at, None);
    assert!(!health.borrow().automatic);
    scheduler.set_automatic(true).await.unwrap();
    let resumed = a
        .library
        .sync_stored_if_due(&scheduler, &server, &a.store, || server.time(), &mut ())
        .await
        .unwrap();
    assert!(matches!(resumed, IfDue::Ran(_)), "{resumed:?}");
}

#[tokio::test]
async fn a_queued_job_respects_a_new_stop_until_resumed() {
    use fongo_sync_app::{Due, IfDue, Scheduler, Stop};

    let server = Server::default();
    let a = shelf("queued-stop", &["Middlemarch"]).await;
    let id = a.create(&server).await.credentials.library_id();
    let scheduler = Scheduler::new(&a.dir, id, "1");
    let outcome = queued_after_upload(&a, &server, &scheduler, async || {
        scheduler.stop(Stop::NeedsUpdate).await;
    })
    .await
    .unwrap();
    assert!(
        matches!(
            outcome,
            IfDue::NotDue {
                why: Due::Stopped,
                next_at: None
            }
        ),
        "{outcome:?}"
    );
    assert_eq!(scheduler.health().borrow().ended_at, None);
    scheduler.resume(|stop| stop == Stop::NeedsUpdate).await;
    let resumed = a
        .library
        .sync_stored_if_due(&scheduler, &server, &a.store, || server.time(), &mut ())
        .await
        .unwrap();
    assert!(matches!(resumed, IfDue::Ran(_)));
}

#[tokio::test]
async fn a_queued_job_respects_a_retry_saved_while_it_waited() {
    use fongo_sync_app::{Due, IfDue, SCHEDULE_FILE, Scheduler};

    let server = Server::default();
    let a = shelf("queued-retry", &["Middlemarch"]).await;
    let id = a.create(&server).await.credentials.library_id();
    let scheduler = Scheduler::new(&a.dir, id, "1").with_clock(|| 1000);
    // Produce a real schedule file with a separate scheduler, then install
    // it while this process is waiting, as another process would.
    let other = scratch("queued-retry-other");
    let writer = Scheduler::new(&other, id, "1").with_clock(|| 1000);
    let run = writer
        .begin(&mut a.conn().await, a.library.replica())
        .await
        .unwrap();
    run.end(&Err::<(), _>(SyncError::Off)).await;
    let outcome = queued_after_upload(&a, &server, &scheduler, async || {
        std::fs::copy(other.join(SCHEDULE_FILE), a.dir.join(SCHEDULE_FILE)).unwrap();
    })
    .await
    .unwrap();
    assert!(
        matches!(
            outcome,
            IfDue::NotDue {
                why: Due::Retry,
                next_at: Some(31_000)
            }
        ),
        "{outcome:?}"
    );
    let next = scheduler
        .schedule(&mut a.conn().await, a.library.replica())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.backoff.unwrap().failures, 1);
    assert_eq!(next.next_at, Some(31_000));
}

/// A different process saves a failure while this job waits for the library.
/// Its clock was a day ahead. The returned deadline must survive a restart.
#[tokio::test]
async fn a_queued_job_keeps_the_corrected_deadline_after_a_clock_change() {
    use fongo_sync_app::{Due, IfDue, SCHEDULE_FILE, Scheduler, Stop};

    for (why, delay) in [(Due::Retry, 30_000), (Due::Stopped, 900_000)] {
        let server = Server::default();
        let a = shelf("queued-clock", &["Middlemarch"]).await;
        let id = a.create(&server).await.credentials.library_id();
        let scheduler = Scheduler::new(&a.dir, id, "1").with_clock(|| 1000);
        let other = scratch("queued-clock-other");
        let writer = Scheduler::new(&other, id, "1").with_clock(|| 86_401_000);
        if why == Due::Stopped {
            writer.stop(Stop::LibraryLapsed).await;
        } else {
            let run = writer
                .begin(&mut a.conn().await, a.library.replica())
                .await
                .unwrap();
            run.end(&Err::<(), _>(SyncError::Off)).await;
        }
        let outcome = queued_after_upload(&a, &server, &scheduler, async || {
            std::fs::copy(other.join(SCHEDULE_FILE), a.dir.join(SCHEDULE_FILE)).unwrap();
        })
        .await
        .unwrap();
        let due = 1000 + delay;
        assert!(
            matches!(outcome, IfDue::NotDue { why: reason, next_at: Some(at) } if reason == why && at == due),
            "{outcome:?}"
        );
        drop(scheduler);

        let reopened = Scheduler::new(&a.dir, id, "1").with_clock(move || due);
        let result = a
            .library
            .sync_stored_if_due(&reopened, &server, &a.store, || server.time(), &mut ())
            .await
            .unwrap();
        assert!(matches!(result, IfDue::Ran(_)), "{why:?}: {result:?}");
    }
}

/// The scheduler can switch while the stored identity is still the old
/// one. Neither the old transport nor the new library's stop applies.
#[tokio::test]
async fn a_queued_job_rejects_a_replaced_schedule_before_using_the_old_identity() {
    use fongo_sync_app::{Ended, SCHEDULE_FILE, Scheduler, Stop, SyncFailure};

    for (stopped, elsewhere) in [(true, false), (false, false), (true, true)] {
        let server = Server::default();
        let a = shelf("queued-replaced", &["Middlemarch"]).await;
        let id = a.create(&server).await.credentials.library_id();
        let scheduler = Scheduler::new(&a.dir, id, "1");
        let mut destination = id;
        destination.0[0] ^= 1;
        let file = a.dir.join(SCHEDULE_FILE);
        let mut saved = Vec::new();
        let outcome = queued_after_upload(&a, &server, &scheduler, async || {
            if elsewhere {
                let other = scratch("queued-replaced-other");
                let writer = Scheduler::new(&other, destination, "1");
                writer.stop(Stop::NeedsUpdate).await;
                std::fs::copy(other.join(SCHEDULE_FILE), &file).unwrap();
            } else {
                scheduler.anew(destination).await;
                if stopped {
                    scheduler.stop(Stop::NeedsUpdate).await;
                }
            }
            saved = std::fs::read(&file).unwrap();
        })
        .await;
        let error = outcome.unwrap_err();
        assert!(
            matches!(&error, SyncError::Identity(e) if matches!(**e, MembershipError::LibraryChanged)),
            "{error:?}"
        );
        assert_eq!(error.ended(), Ended::NoAttempt);
        assert_eq!(std::fs::read(file).unwrap(), saved);
        assert_eq!(a.on().await, id);
    }
}

/// The same cancellation should count differently on either side of
/// starting the stored sync. A queued job has made no attempt yet.
#[tokio::test]
async fn cancelling_a_queued_stored_sync_only_backs_off_after_it_starts() {
    use fongo_sync_app::{Due, Scheduler, Status};
    use std::time::Duration;

    let server = Server::default();
    let a = shelf("cancel-queued", &["Middlemarch"]).await;
    let id = a.create(&server).await.credentials.library_id();
    let scheduler = Scheduler::new(&a.dir, id, "1");
    let mut health = scheduler.health();
    server.hold_on(Endpoint::Append);
    let queued = async {
        server.held().await;
        let requests = server.requests();
        {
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
                result = &mut sync => panic!("sync did not wait for the upload: {result:?}"),
                result = health.wait_for(|h| h.status == Status::Syncing) => { drop(result.unwrap()); }
            }
            // Keep the manual upload suspended through the job's timeout.
            assert!(
                tokio::time::timeout(Duration::from_millis(100), &mut sync)
                    .await
                    .is_err()
            );
        }
        assert_eq!(server.requests(), requests);
        server.release();
    };
    let (manual, ()) = tokio::join!(a.sync(&server), queued);
    manual.unwrap();
    let mut conn = a.conn().await;
    let next = scheduler
        .schedule(&mut conn, a.library.replica())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.why, Some(Due::Open));
    assert!(next.backoff.is_none());
    assert_eq!(health.borrow().ended_at, None);

    server.hold_on(Endpoint::Read);
    {
        let mut apply = ();
        let sync = a.library.sync_stored_if_due(
            &scheduler,
            &server,
            &a.store,
            || server.time(),
            &mut apply,
        );
        tokio::select! {
            result = sync => panic!("expected a server read: {result:?}"),
            () = server.held() => {}
        }
    }
    server.release();
    let next = scheduler
        .schedule(&mut conn, a.library.replica())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.why, Some(Due::Retry));
    assert_eq!(next.backoff.unwrap().failures, 1);
}

/// A move can finish before admission, while the scheduler is reading
/// pending writes. The caller still supplied the source transport.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_move_before_admission_cannot_retarget_a_stored_job() {
    use fongo_sync_app::{IfDue, Scheduler};

    let server = Arc::new(Server::default());
    let a = Arc::new(shelf("move-before-admission", &["Middlemarch"]).await);
    let from = a.create(&server).await.credentials.library_id();
    let other = Scheduler::new(&a.dir, from, "1");
    let scheduler = Scheduler::new(&a.dir, from, "1").with_clock({
        let a = Arc::clone(&a);
        let server = Arc::clone(&server);
        let moved = AtomicBool::new(false);
        move || {
            if !moved.swap(true, Ordering::SeqCst) {
                tokio::task::block_in_place(|| {
                    tokio::runtime::Handle::current().block_on(async {
                        let destination = a
                            .remake_as(
                                &server,
                                Remake {
                                    force: true,
                                    ..asked(from)
                                },
                            )
                            .await
                            .unwrap();
                        other.anew(destination.credentials.library_id()).await;
                    })
                });
            }
            1_000
        }
    });
    let reads = server.count(Endpoint::Read);
    let appends = server.count(Endpoint::Append);
    let outcome = a
        .library
        .sync_stored_if_due(
            &scheduler,
            server.as_ref(),
            &a.store,
            || server.time(),
            &mut (),
        )
        .await;
    assert_ne!(a.on().await, from);
    // The move's own look at what the library left holds.
    assert_eq!(server.count(Endpoint::Read), reads + 1);
    assert_eq!(server.count(Endpoint::Append), appends);
    assert!(
        matches!(&outcome, Err(SyncError::Identity(e)) if matches!(**e, MembershipError::LibraryChanged)),
        "{outcome:?}"
    );
    let retry = a
        .library
        .sync_stored_if_due(
            &scheduler,
            server.as_ref(),
            &a.store,
            || server.time(),
            &mut (),
        )
        .await
        .unwrap();
    assert!(matches!(retry, IfDue::Ran(synced) if synced.sent() > 0));
}

/// How many device lists the server is asked for while `d`, as its application would, syncs as
/// the identity it stores and receives something.
async fn lists_to_receive(d: &Shelf, server: &Server) -> usize {
    let asked = server.count(Endpoint::Devices);
    let synced = d
        .library
        .sync_stored(server, &d.store, || server.time(), &mut ())
        .await
        .unwrap();
    assert!(synced.received() > 0, "{synced:?}");
    server.count(Endpoint::Devices) - asked
}

/// `a` writes `title` and sends it.
async fn send(a: &Shelf, server: &Server, title: &str) {
    a.add(title).await;
    a.sync(server).await.unwrap();
}

/// The identity is read from its store for every sync, and what the last one learned of the
/// library's devices is kept beside it: only an envelope of a device not met before costs a
/// device list, whichever clone syncs and whatever asked it to.
#[tokio::test]
async fn a_stored_sync_asks_for_the_device_list_only_for_a_device_not_met_before() {
    use fongo_sync_app::{IfDue, Scheduler};

    let server = Server::default();
    let (a, b) = pair(&server, "lists").await;
    send(&a, &server, "Romola").await;
    // The sync that made them a pair, though not as the stored identity, left it in the database.
    assert_eq!(lists_to_receive(&b, &server).await, 0);
    send(&a, &server, "Felix Holt").await;
    assert_eq!(lists_to_receive(&b, &server).await, 0);

    send(&a, &server, "Adam Bede").await;
    let asked = server.count(Endpoint::Devices);
    let scheduler = Scheduler::new(&b.dir, b.on().await, "1");
    let ran = b
        .library
        .with_round_limit(1)
        .sync_stored_if_due(&scheduler, &server, &b.store, || server.time(), &mut ())
        .await
        .unwrap();
    assert!(
        matches!(&ran, IfDue::Ran(synced) if synced.received() > 0),
        "{ran:?}"
    );
    assert_eq!(server.count(Endpoint::Devices) - asked, 0);

    let c = shelf("lists-c", &[]).await;
    c.join(&server, &a.identity().await.credentials.recovery_code())
        .await;
    c.sync(&server).await.unwrap();
    send(&c, &server, "Silas Marner").await;
    assert_eq!(lists_to_receive(&b, &server).await, 1);
    send(&c, &server, "Theophrastus Such").await;
    assert_eq!(lists_to_receive(&b, &server).await, 0);
    assert_eq!(
        b.titles().await,
        [
            "Adam Bede",
            "Felix Holt",
            "Middlemarch",
            "Romola",
            "Silas Marner",
            "Theophrastus Such"
        ]
    );
}

/// The devices of the library are kept in the database too, so that the first sync that receives
/// something after a restart asks for no list either, where no device is new.
#[tokio::test]
async fn a_stored_sync_after_a_restart_asks_for_no_device_list() {
    let server = Server::default();
    let (a, b) = pair(&server, "lists-restart").await;
    send(&a, &server, "Romola").await;
    lists_to_receive(&b, &server).await;
    let b = b.reopen().await;
    send(&a, &server, "Felix Holt").await;
    assert_eq!(lists_to_receive(&b, &server).await, 0);

    // The scheduler's syncs go by it as well.
    let b = b.reopen().await;
    send(&a, &server, "Adam Bede").await;
    let asked = server.count(Endpoint::Devices);
    let scheduler = fongo_sync_app::Scheduler::new(&b.dir, b.on().await, "1");
    let ran = b
        .library
        .sync_stored_if_due(&scheduler, &server, &b.store, || server.time(), &mut ())
        .await
        .unwrap();
    assert!(
        matches!(&ran, fongo_sync_app::IfDue::Ran(synced) if synced.received() > 0),
        "{ran:?}"
    );
    assert_eq!(server.count(Endpoint::Devices) - asked, 0);

    let c = shelf("lists-restart-c", &[]).await;
    c.join(&server, &a.identity().await.credentials.recovery_code())
        .await;
    c.sync(&server).await.unwrap();
    send(&c, &server, "Silas Marner").await;
    let b = b.reopen().await;
    assert_eq!(lists_to_receive(&b, &server).await, 1);
}

/// What was learned of one library's devices is not carried into the library a device moves to,
/// whether the application asked for the move or a sync finished it.
#[tokio::test]
async fn a_stored_sync_asks_for_the_device_list_afresh_after_a_move() {
    let server = Server::default();
    let (a, b) = pair(&server, "lists-move").await;
    send(&a, &server, "Romola").await;
    lists_to_receive(&b, &server).await;
    delete(&server, &a).await;
    let code = a.remake(&server).await;
    b.follow(&server, &code).await;
    send(&a, &server, "Felix Holt").await;
    assert_eq!(lists_to_receive(&b, &server).await, 1);
    send(&a, &server, "Adam Bede").await;
    assert_eq!(lists_to_receive(&b, &server).await, 0);

    delete(&server, &b).await;
    b.stopped_at(&server, Stop::Moved).await;
    let to = b.next().await.credentials;
    a.follow(&server, &to.recovery_code()).await;
    send(&a, &server, "Silas Marner").await;
    // This sync finishes the move, then receives from the library moved to.
    assert_eq!(lists_to_receive(&b, &server).await, 1);
    assert_eq!(b.on().await, to.library_id());
    send(&a, &server, "Theophrastus Such").await;
    assert_eq!(lists_to_receive(&b, &server).await, 0);
}

/// A device that left and joined again is another device, which learns the library's devices
/// itself.
#[tokio::test]
async fn a_stored_sync_asks_for_the_device_list_afresh_after_a_rejoin() {
    let server = Server::default();
    let (a, b) = pair(&server, "lists-rejoin").await;
    send(&a, &server, "Romola").await;
    lists_to_receive(&b, &server).await;
    let left = b.identity().await.credentials;
    b.library.leave_and_discard(&b.store).await.unwrap();
    b.join(&server, &left.recovery_code()).await;
    assert_ne!(b.identity().await.credentials.device_id(), left.device_id());
    assert_eq!(lists_to_receive(&b, &server).await, 1);
    send(&a, &server, "Felix Holt").await;
    assert_eq!(lists_to_receive(&b, &server).await, 0);
}

/// Another process may leave and join again while this one has the library open. The next sync
/// here goes as the device stored now, and with nothing learned as the one before.
#[tokio::test]
async fn a_stored_sync_goes_as_the_identity_another_process_stored() {
    let server = Server::default();
    let (a, b) = pair(&server, "lists-elsewhere").await;
    send(&a, &server, "Romola").await;
    lists_to_receive(&b, &server).await;
    let left = b.identity().await.credentials;

    let elsewhere = open(&b.dir).await;
    let store = Stopping::new(&b.dir, &b.keys);
    elsewhere.leave_and_discard(&store).await.unwrap();
    elsewhere
        .join(&server, SERVER, &store, &left.recovery_code(), || {
            server.time()
        })
        .await
        .unwrap();
    let stored = store.load().await.unwrap().unwrap().credentials;
    assert_ne!(stored.device_id(), left.device_id());

    let sent = server.log(left.library_id()).len();
    b.add("Felix Holt").await;
    assert_eq!(lists_to_receive(&b, &server).await, 1);
    let log = server.log(left.library_id());
    assert!(log.len() > sent);
    for envelope in &log[sent..] {
        assert_eq!(
            Envelope::decode(envelope).unwrap().device,
            stored.device_id()
        );
    }
    send(&a, &server, "Adam Bede").await;
    assert_eq!(lists_to_receive(&b, &server).await, 0);
}

/// A scheduled sync that finds the library gone, or the schedule and the stored identity on two
/// libraries, keeps none of what the last sync went as, as one asked for keeps none: were the same
/// identity stored again, the next sync asks for the device list afresh. One that only finds
/// automatic sync turned off keeps it, as the device is still on the library.
#[tokio::test]
async fn a_scheduled_sync_that_finds_the_library_left_forgets_what_it_synced_as() {
    use fongo_sync_app::{IfDue, Scheduler};

    for (case, lists) in [("turned-off", 0), ("uninstalled", 1), ("changed", 1)] {
        let server = Server::default();
        let (a, b) = pair(&server, &format!("lists-{case}")).await;
        send(&a, &server, "Romola").await;
        lists_to_receive(&b, &server).await;
        let (identity, id) = (b.identity().await, b.on().await);
        let saved = b.back_up().await;

        let mut scheduled = id;
        if case == "changed" {
            scheduled.0[0] ^= 1;
        }
        let scheduler = Scheduler::new(scratch(&format!("lists-{case}-schedule")), scheduled, "1");
        match case {
            "turned-off" => scheduler.set_automatic(false).await.unwrap(),
            "uninstalled" => {
                let elsewhere = open(&b.dir).await;
                elsewhere.leave_and_discard(&b.store).await.unwrap();
            }
            _ => {}
        }
        let outcome = b
            .library
            .sync_stored_if_due(&scheduler, &server, &b.store, || server.time(), &mut ())
            .await;
        match &outcome {
            Ok(IfDue::Off) => assert_ne!(case, "changed"),
            Err(SyncError::Identity(e)) if matches!(**e, MembershipError::LibraryChanged) => {
                assert_eq!(case, "changed");
            }
            _ => panic!("{case}: {outcome:?}"),
        }

        b.put_back(&saved, &identity).await;
        send(&a, &server, "Felix Holt").await;
        assert_eq!(lists_to_receive(&b, &server).await, lists, "{case}");
    }
}

/// A sync that finishes a move to a library on another server syncs nothing more, and keeps
/// nothing of the library left either.
#[tokio::test]
async fn a_stored_sync_that_finishes_a_move_to_another_server_forgets_the_library_left() {
    let server = Server::default();
    let (a, b) = pair(&server, "lists-server").await;
    send(&a, &server, "Romola").await;
    lists_to_receive(&b, &server).await;
    let (identity, id) = (b.identity().await, b.on().await);
    let saved = b.back_up().await;

    delete(&server, &b).await;
    b.stopped_at(&server, Stop::Moved).await;
    let mut next = b.next().await;
    next.server = "https://elsewhere.example.org".into();
    b.store.store_next(&next).await.unwrap();
    let synced = b
        .library
        .sync_stored(&server, &b.store, || server.time(), &mut ())
        .await
        .unwrap();
    assert_eq!(synced.moved_to, Some(next.credentials.library_id()));

    server.serve(id);
    b.put_back(&saved, &identity).await;
    send(&a, &server, "Felix Holt").await;
    assert_eq!(lists_to_receive(&b, &server).await, 1);
}

/// Moves `d` by force to a library made on `to`, which still leaves the one it synced with served.
/// The server it leaves is not asked what it holds: `to` could only say that it has no such library.
async fn forced(d: &Shelf, to: &Server) -> Result<Identity, MembershipError> {
    let asked = Remake {
        force: true,
        ..asked(d.on().await)
    };
    let clock = || to.time();
    d.library
        .remake_and_discard(to, to, SERVER, &d.store, asked, clock)
        .await
}

/// Syncs, which fails for the one title of `d`'s too long for `server`, naming its row.
async fn too_long(d: &Shelf, server: &Server) {
    let got = d.sync(server).await;
    let Err(SyncError::Client(ClientError::ChangeTooLarge {
        collection,
        field,
        key,
        max: 4096,
        ..
    })) = &got
    else {
        panic!("{got:?}");
    };
    let long = d
        .rows("SELECT '[' || id || ']' FROM books WHERE length(title) > 4096")
        .await;
    assert_eq!((collection.as_str(), field.as_str()), ("books", "title"));
    assert_eq!(key.as_slice(), long);
}

/// A library moved to a server that takes shorter envelopes than the one it left: the value the
/// old server took and the new one does not stops the sending, named by each sync, until it is
/// shortened on one of the devices that hold it; then every device sends again. So too where the
/// move is finished by a sync after it stopped.
#[tokio::test]
async fn a_value_too_long_for_the_server_moved_to_stops_sending_only_until_it_is_shortened() {
    for stopped in [false, true] {
        let (wide, narrow) = (Server::default(), Server::default());
        narrow.max_batch_bytes(4096);
        let a = shelf("narrow-a", &[&"M".repeat(10_000), "Romola"]).await;
        let b = shelf("narrow-b", &[]).await;
        let code = a.create(&wide).await.credentials.recovery_code();
        b.join(&wide, &code).await;
        converge(&[&a, &b], &wide).await;
        assert_eq!(b.titles().await.len(), 2);

        if stopped {
            *a.store.stop.lock().unwrap() = Some(Stop::Moved);
            assert!(matches!(
                forced(&a, &narrow).await,
                Err(MembershipError::Store(_))
            ));
            *a.store.stop.lock().unwrap() = None;
            let got = a
                .library
                .sync_stored(&narrow, &a.store, || narrow.time(), &mut ())
                .await;
            assert!(
                matches!(
                    &got,
                    Err(SyncError::Client(ClientError::ChangeTooLarge { .. }))
                ),
                "{got:?}"
            );
        } else {
            forced(&a, &narrow).await.unwrap();
        }
        let code = a.identity().await.credentials.recovery_code();
        let (seen, clock) = (b.on().await, || narrow.time());
        b.library
            .follow(&narrow, &wide, SERVER, &b.store, &(), seen, &code, clock)
            .await
            .unwrap();
        a.add("Felix Holt").await;
        b.add("Adam Bede").await;
        for _ in 0..2 {
            too_long(&a, &narrow).await;
            too_long(&b, &narrow).await;
        }

        // b held the long title too, and is given the short one by a.
        a.exec("UPDATE books SET title = 'Middlemarch' WHERE id = 1")
            .await;
        converge(&[&a, &b], &narrow).await;
        let c = shelf("narrow-c", &[]).await;
        c.join(&narrow, &code).await;
        c.sync(&narrow).await.unwrap();
        for d in [&a, &b, &c] {
            assert_eq!(
                d.titles().await,
                ["Adam Bede", "Felix Holt", "Middlemarch", "Romola"],
                "stopped: {stopped}"
            );
        }
    }
}

/// The kernel keeps the values of a row deleted long ago and a move sends them again, though no
/// device will show them: one too long for the server moved to stops nothing.
#[tokio::test]
async fn a_value_too_long_for_the_server_moved_to_stops_nothing_once_its_row_is_deleted() {
    let (wide, narrow) = (Server::default(), Server::default());
    narrow.max_batch_bytes(4096);
    let a = shelf("deleted-a", &[&"M".repeat(10_000), "Romola"]).await;
    a.create(&wide).await;
    a.sync(&wide).await.unwrap();
    a.exec("DELETE FROM books WHERE id = 1").await;
    a.sync(&wide).await.unwrap();

    forced(&a, &narrow).await.unwrap();
    a.sync(&narrow).await.unwrap();
    let b = shelf("deleted-b", &[]).await;
    let code = a.identity().await.credentials.recovery_code();
    b.join(&narrow, &code).await;
    b.sync(&narrow).await.unwrap();
    assert_eq!(b.titles().await, ["Romola"]);
}

/// A device whose tables can hold each kind of value that, too long for a server, stops the
/// sending: a plain field, a natural key, a `Max` field and a field of an owned row.
async fn varied(name: &str) -> Shelf {
    let registry = Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field_with("best", Strategy::Max),
        Collection::minted("notes", "notes", "id")
            .owner("book_id", "books")
            .field("body"),
        Collection::natural("settings", "settings", &["key"])
            .field("key")
            .field("value"),
    ])
    .unwrap();
    let dir = scratch(name);
    let mut conn = options(&dir.join("library.db")).connect().await.unwrap();
    for sql in SCHEMA.iter().chain(&[
        "ALTER TABLE books ADD COLUMN best TEXT",
        "CREATE TABLE settings (key TEXT PRIMARY KEY NOT NULL, value TEXT)",
    ]) {
        sqlx::query(*sql).execute(&mut conn).await.unwrap();
    }
    conn.close().await.unwrap();
    let mut config = Config::new(options(&dir.join("library.db")), registry);
    config.state_dir = Some(dir.clone());
    let keys = Arc::new(Keys::default());
    Shelf {
        library: Library::open(config, (), &()).await.unwrap().library,
        store: Stopping::new(&dir, &keys),
        dir,
        keys,
    }
}

/// Such a device that wrote `sql` and synced it, to a server that takes long envelopes.
async fn varied_with(name: &str, sql: &str) -> Shelf {
    let (a, wide) = (varied(name).await, Server::default());
    a.exec(sql).await;
    a.create(&wide).await;
    a.sync(&wide).await.unwrap();
    a
}

/// Moves `a` to a server that takes envelopes of 4096 bytes, then makes a small edit there.
async fn narrowed(a: &Shelf) -> Server {
    let narrow = Server::default();
    narrow.max_batch_bytes(4096);
    forced(a, &narrow).await.unwrap();
    a.exec("INSERT INTO settings VALUES ('theme', 'dark')")
        .await;
    narrow
}

/// What a sync of `a` tells is too long to send: the collection, the field, and the row by its
/// key and, where an error tells it, its gid.
async fn told_too_long(
    a: &Shelf,
    server: &Server,
) -> Vec<(String, String, Option<String>, Option<Gid>)> {
    let credentials = a.identity().await.credentials;
    let got = a
        .library
        .sync(server, &credentials, || server.time(), &mut ())
        .await;
    match got {
        Ok(synced) => synced
            .last()
            .unwrap()
            .applied
            .too_large
            .iter()
            .cloned()
            .map(|too| (too.collection, too.field, Some(too.key), None))
            .collect(),
        Err(SyncError::Client(ClientError::ChangeTooLarge {
            collection,
            field,
            gid,
            key,
            ..
        })) => vec![(collection, field, key, Some(gid))],
        Err(other) => panic!("{other:?}"),
    }
}

/// The theme a device that joins `a`'s library now is given.
async fn theme_elsewhere(a: &Shelf, server: &Server) -> Vec<String> {
    let b = varied("elsewhere").await;
    let code = a.identity().await.credentials.recovery_code();
    b.join(server, &code).await;
    b.sync(server).await.unwrap();
    b.rows("SELECT value FROM settings WHERE key = 'theme'")
        .await
}

/// Leaves and joins again, as a new device that takes the rows as it finds them.
async fn rejoin(a: &Shelf, server: &Server) {
    let code = a.identity().await.credentials.recovery_code();
    a.library.leave_and_discard(&a.store).await.unwrap();
    a.join(server, &code).await;
}

/// Asks that a value the device still shows, too long for the server moved to, is named by the
/// sync and holds back nothing else: a small edit made after it reaches another device.
///
/// Today the sync names it and stops there: `ChangeTooLarge` for `books.title`, row `[1]`, each
/// time, and the other device is given nothing. Shortening the value lets everything through
/// ([`a_value_too_long_for_the_server_moved_to_stops_sending_only_until_it_is_shortened`]). Whether
/// to refuse the move, to send the rest or to keep a notice is the owner's to choose.
#[tokio::test]
#[ignore = "owner question 9: a value still shown and too long to send stops all behind it"]
async fn a_shown_value_too_long_for_the_server_moved_to_holds_back_nothing_else() {
    let long = "M".repeat(10_000);
    let a = varied_with(
        "stuck-shown",
        &format!("INSERT INTO books (title) VALUES ('{long}')"),
    )
    .await;
    let narrow = narrowed(&a).await;

    let told = told_too_long(&a, &narrow).await;
    assert_eq!(told.len(), 1);
    let (collection, field, key, _) = &told[0];
    assert_eq!((collection.as_str(), field.as_str()), ("books", "title"));
    assert_eq!(key.as_deref(), Some("[1]"));
    assert_eq!(theme_elsewhere(&a, &narrow).await, ["dark"]);
}

/// Asks the same where the value is a natural key.
///
/// Today: `ChangeTooLarge` for `settings.key`, whose key is the long one itself, on each sync, and
/// the other device is given nothing. Giving the row a shorter key makes another entity of it and
/// leaves the long key waiting, after which the error names no local row. The choice is the
/// owner's.
#[tokio::test]
#[ignore = "owner question 9: a natural key too long to send stops all behind it"]
async fn a_natural_key_too_long_for_the_server_moved_to_holds_back_nothing_else() {
    let long = "K".repeat(10_000);
    let a = varied_with(
        "stuck-key",
        &format!("INSERT INTO settings VALUES ('{long}', 'on')"),
    )
    .await;
    let narrow = narrowed(&a).await;

    let told = told_too_long(&a, &narrow).await;
    assert_eq!(told.len(), 1);
    let (collection, field, key, _) = &told[0];
    assert_eq!((collection.as_str(), field.as_str()), ("settings", "key"));
    assert!(*key == Some(format!("[\"{long}\"]")));
    assert_eq!(theme_elsewhere(&a, &narrow).await, ["dark"]);
}

/// The way out where a natural key is too long: the application shortens it, leaves and joins
/// again, which takes the rows as found, and what waited is sent. The rows of a minted collection
/// the server already took are doubled by it, as by any join, so this is no remedy to advise
/// lightly.
#[tokio::test]
async fn a_natural_key_too_long_for_the_server_moved_to_is_cleared_by_joining_again_without_it() {
    let long = "K".repeat(10_000);
    let a = varied_with(
        "cleared-key",
        &format!("INSERT INTO settings VALUES ('{long}', 'on')"),
    )
    .await;
    let narrow = narrowed(&a).await;
    assert_eq!(told_too_long(&a, &narrow).await.len(), 1);

    a.exec("UPDATE settings SET key = 'short' WHERE key LIKE 'K%'")
        .await;
    rejoin(&a, &narrow).await;
    assert!(told_too_long(&a, &narrow).await.is_empty());
    assert_eq!(theme_elsewhere(&a, &narrow).await, ["dark"]);
}

/// Asks the same where the value is that of a `Max` field.
///
/// Today: `ChangeTooLarge` for `books.best`, row `[1]`, on each sync, and the other device is given
/// nothing. A smaller value, or NULL, written in its place is put back to the long one and
/// changes nothing. The choice is the owner's.
#[tokio::test]
#[ignore = "owner question 9: a Max field's value too long to send stops all behind it"]
async fn a_greatest_value_too_long_for_the_server_moved_to_holds_back_nothing_else() {
    let long = "M".repeat(10_000);
    let a = varied_with(
        "stuck-greatest",
        &format!("INSERT INTO books (best) VALUES ('{long}')"),
    )
    .await;
    let narrow = narrowed(&a).await;

    let told = told_too_long(&a, &narrow).await;
    assert_eq!(told.len(), 1);
    let (collection, field, key, _) = &told[0];
    assert_eq!((collection.as_str(), field.as_str()), ("books", "best"));
    assert_eq!(key.as_deref(), Some("[1]"));
    assert_eq!(theme_elsewhere(&a, &narrow).await, ["dark"]);
}

/// The ways out where the value of a `Max` field is too long: a shorter value that is greater, or
/// the row's deletion, takes its place, and what waited is sent.
#[tokio::test]
async fn a_greatest_value_too_long_for_the_server_moved_to_gives_way_to_a_greater_or_a_deletion() {
    for way_out in ["UPDATE books SET best = 'N'", "DELETE FROM books"] {
        let long = "M".repeat(10_000);
        let a = varied_with(
            "cleared-greatest",
            &format!("INSERT INTO books (best) VALUES ('{long}')"),
        )
        .await;
        let narrow = narrowed(&a).await;
        assert_eq!(told_too_long(&a, &narrow).await.len(), 1);

        a.exec(way_out).await;
        assert!(told_too_long(&a, &narrow).await.is_empty(), "{way_out}");
        assert_eq!(theme_elsewhere(&a, &narrow).await, ["dark"], "{way_out}");
    }
}

/// A device moved to a server its long note is too long for, whose book another device that was
/// never given the note then deleted: the note is gone with its owner and is not itself deleted.
/// Also the server and the note's gid.
async fn orphaned(name: &str) -> (Shelf, Server, Gid) {
    let long = "N".repeat(10_000);
    let a = varied_with(
        name,
        &format!(
            "INSERT INTO books (title) VALUES ('Romola'); \
             INSERT INTO notes (body, book_id) VALUES ('{long}', 1)"
        ),
    )
    .await;
    let narrow = narrowed(&a).await;
    let mut conn = a.conn().await;
    let replica = a.library.replica();
    let note = replica.gid_of(&mut conn, "notes", 1).await.unwrap();
    drop(conn);
    // The book goes out before the note stops the sending.
    assert_eq!(told_too_long(&a, &narrow).await.len(), 1);

    let b = varied(&format!("{name}-b")).await;
    let code = a.identity().await.credentials.recovery_code();
    b.join(&narrow, &code).await;
    b.sync(&narrow).await.unwrap();
    assert_eq!(b.titles().await, ["Romola"]);
    b.exec("DELETE FROM books").await;
    b.sync(&narrow).await.unwrap();
    (a, narrow, note.unwrap())
}

/// Asks the same where the value is of a row that went with its owner, which another device
/// deleted.
///
/// Today: `ChangeTooLarge` for `notes.body` on each sync, with the note's gid but no key, as no
/// row is left to name or to shorten, and the other device is given nothing. Where the device that
/// deletes the owner holds the row too, the row is deleted with it and gives way. The choice is
/// the owner's.
#[tokio::test]
#[ignore = "owner question 9: a value too long to send of a row gone with its owner stops all behind it"]
async fn a_value_too_long_for_the_server_moved_to_holds_back_nothing_else_once_its_owner_is_gone() {
    let (a, narrow, note) = orphaned("stuck-orphan").await;

    let told = told_too_long(&a, &narrow).await;
    assert!(a.notes().await.is_empty());
    assert_eq!(told.len(), 1);
    let (collection, field, _, gid) = &told[0];
    assert_eq!((collection.as_str(), field.as_str()), ("notes", "body"));
    assert_eq!(*gid, Some(note));
    assert_eq!(theme_elsewhere(&a, &narrow).await, ["dark"]);
}

/// The way out where the value is of a row that went with its owner: leaving and joining again,
/// which takes the rows as found, that one no longer among them.
#[tokio::test]
async fn a_value_too_long_whose_owner_is_gone_is_cleared_by_joining_again() {
    let (a, narrow, _) = orphaned("cleared-orphan").await;
    assert_eq!(told_too_long(&a, &narrow).await.len(), 1);
    assert!(a.notes().await.is_empty());

    rejoin(&a, &narrow).await;
    assert!(told_too_long(&a, &narrow).await.is_empty());
    assert_eq!(theme_elsewhere(&a, &narrow).await, ["dark"]);
}
