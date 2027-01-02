//! Files beside the rows: claims sent with appends, the settled report and retirements, against
//! the in-memory server's rule for deleting files.
//!
//! The random schedules are the test that matters. Several devices write references to a few
//! contents, overwrite and delete them, merge records, clear deleted rows' files and change their
//! registry, and sync through a server that fails a request, loses an answer or never answers
//! (the sync is then dropped), that stops offering files and offers them again, refuses claims
//! for want of room, and serves a device one envelope damaged, which it skips. Time moves on by
//! days and the server deletes what its rule lets it. At every deletion, no file deleted may be
//! named by the log from the deletion's `through` on, by any device's rows or outbox, outside the
//! protocol's limits: a value a device wrote after it last reported that it has settled, and
//! what a device that skipped an envelope shows. A device that skipped never retires again. Once
//! the schedule goes quiet, in a schedule where no device skipped, every complete file nothing
//! names is deleted. Along the way every file a device appends a reference to is queued for upload
//! by its own seal, and every content an upload run asks the server about that the server lacks
//! and the device holds is queued, while one named anew during the run is left to the next.

#[allow(dead_code)]
mod support;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;

use fongo_sync_client::protocol::api::{BatchPage, BlobInfo, ErrorBody, ErrorCode};
use fongo_sync_client::protocol::{
    BlobId, ContentHash, DeviceId, Envelope, FileRef, LibraryId, LibraryKeys, SigningKey,
    WrapSecret, open,
};
use fongo_sync_client::sqlite::core::{Change, Gid, Hlc, Strategy, Value, wins};
use fongo_sync_client::sqlite::{Collection, Fetch, Registry, Replica, Resume};
use fongo_sync_client::{
    Apply, Credentials, Error, FileRefusal, FileStatus, Method, Pace, Request, Response,
    SyncReport, Transport, TransportError, add_device, create_library_with, download, fetch,
    file_status, join_library_with, may_drop, move_to_library_and_discard, note_files,
    remove_device, remove_this_device_and_discard, sync, sync_with, upload,
};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{AssertSqlSafe, ConnectOptions, Connection, SqliteConnection};
use support::Server;
use support::blobs::DAY;
use support::seeded::{Wall, control, splitmix};
use support::store::{MemStore, Step};

const SCHEMA: &str =
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, cover BLOB, back BLOB)";

/// The first version declares `cover` as naming files, fetched automatically; the second adds
/// `back`, naming files fetched on demand from the first version that declares it; the third
/// fetches `back` automatically.
fn registry(version: u8) -> Registry {
    let mut books = Collection::minted("books", "books", "id")
        .field("title")
        .file("cover");
    if version >= 2 {
        let mode = if version >= 3 {
            Fetch::Automatic
        } else {
            Fetch::OnDemand
        };
        books = books.file_fetched("back", mode);
    }
    Registry::new(vec![books]).unwrap()
}

fn content_bytes(k: u64) -> Vec<u8> {
    format!("content {k}").into_bytes()
}

fn content(k: u64) -> FileRef {
    FileRef::of(&content_bytes(k))
}

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Rng {
        Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }

    fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }
}

/// 32 bytes fixed by `seed` and `n`.
fn keyed(seed: u64, n: u64) -> [u8; 32] {
    let mut rng = Rng::new(seed.wrapping_mul(1_000_003).wrapping_add(n));
    std::array::from_fn(|_| rng.below(256) as u8)
}

/// Carries a device's requests to the server; once told to, damages one envelope of another
/// device's in the next page that holds one between its first and its last, as a server or network that
/// corrupted it would, so that the device refuses it.
///
/// Once armed, it also appends another device's envelope just before this device's next append,
/// so that this device's lands past its cursor; and, before this device's next claim, has the
/// application clear a file field and collect on a second connection, so that the sync finds a
/// change pending that it did not send. Armed to name a content anew, before the next query about
/// files it has the application clear every reference to the content and collect, then write one
/// back and collect, on a second connection.
struct Wire {
    server: Arc<Server>,
    me: DeviceId,
    damage: AtomicBool,
    /// Refuses the next claiming append with `library_full`, as a full library would.
    full_once: AtomicBool,
    race: std::sync::Mutex<Option<(LibraryId, Vec<u8>)>>,
    meddle: tokio::sync::Mutex<Option<Meddle>>,
    rename: tokio::sync::Mutex<Option<(Meddle, FileRef)>>,
    /// The content named anew, once it was.
    renamed: std::sync::Mutex<Option<FileRef>>,
}

/// The application on a second connection to a device's database.
struct Meddle {
    conn: SqliteConnection,
    replica: Replica,
    library: LibraryId,
    now: u64,
}

impl Transport for Wire {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        let reading = request.method == Method::Get && request.target.contains("/batches?");
        if request.method == Method::Post
            && (request.target.ends_with("/batches") || request.target.ends_with("/claiming"))
            && let Some((library, envelope)) = self.race.lock().unwrap().take()
        {
            self.server.inject(library, envelope);
        }
        if request.target.ends_with("/claiming") && self.full_once.swap(false, Ordering::SeqCst) {
            return Ok(Response {
                status: ErrorCode::LibraryFull.status(),
                headers: vec![("content-type".into(), "application/json".into())],
                body: serde_json::to_vec(&ErrorBody::new(ErrorCode::LibraryFull)).unwrap(),
            });
        }
        if request.target.ends_with("/blobs/claim")
            && let Some(mut m) = self.meddle.lock().await.take()
        {
            sqlx::query(
                "UPDATE books SET cover = NULL
                  WHERE id = (SELECT min(id) FROM books WHERE cover IS NOT NULL)",
            )
            .execute(&mut m.conn)
            .await
            .unwrap();
            let collected = m.replica.collect_reported(&mut m.conn).await.unwrap();
            note_files(&mut m.conn, m.library, &collected.files, m.now)
                .await
                .unwrap();
        }
        if request.target.ends_with("/blobs/query")
            && let Some((mut m, file)) = self.rename.lock().await.take()
        {
            let encoded = file.encode();
            let ids: Vec<i64> =
                sqlx::query_scalar("SELECT id FROM books WHERE cover = ?1 OR back = ?1")
                    .bind(&encoded)
                    .fetch_all(&mut m.conn)
                    .await
                    .unwrap();
            for sql in [
                "UPDATE books SET cover = NULL WHERE cover = ?",
                "UPDATE books SET back = NULL WHERE back = ?",
            ] {
                sqlx::query(sql)
                    .bind(&encoded)
                    .execute(&mut m.conn)
                    .await
                    .unwrap();
            }
            let collected = m.replica.collect_reported(&mut m.conn).await.unwrap();
            note_files(&mut m.conn, m.library, &collected.files, m.now)
                .await
                .unwrap();
            let dropped = collected.files.dropped.contains(&file.hash);
            if let Some(id) = ids.first() {
                sqlx::query("UPDATE books SET cover = ? WHERE id = ?")
                    .bind(&encoded)
                    .bind(id)
                    .execute(&mut m.conn)
                    .await
                    .unwrap();
                let collected = m.replica.collect_reported(&mut m.conn).await.unwrap();
                note_files(&mut m.conn, m.library, &collected.files, m.now)
                    .await
                    .unwrap();
                if dropped && collected.files.added.contains(&file) {
                    *self.renamed.lock().unwrap() = Some(file);
                }
            }
        }
        let mut response = self.server.send(request).await?;
        if reading && response.status == 200 && self.damage.load(Ordering::SeqCst) {
            let mut page = BatchPage::decode(&response.body).unwrap();
            let last = page.batches.len().saturating_sub(1);
            let other = page.batches[..last]
                .iter_mut()
                .skip(1)
                .find(|b| Envelope::decode(&b.envelope).is_ok_and(|e| e.device != self.me));
            if let Some(batch) = other {
                let middle = batch.envelope.len() / 2;
                batch.envelope[middle] ^= 0x20;
                self.damage.store(false, Ordering::SeqCst);
                response.body = page.encode();
            }
        }
        Ok(response)
    }
}

struct Device {
    path: std::path::PathBuf,
    conn: SqliteConnection,
    replica: Replica,
    credentials: Credentials,
    version: u8,
    wire: Wire,
    /// Contents this device wrote a reference to since it last reported that it has settled.
    since_report: BTreeSet<ContentHash>,
    /// The position the server last held as this device's settled report.
    settled: u64,
    /// Where the server's record of retirements stood when this device skipped an envelope.
    skipped_from: Option<usize>,
    store: MemStore,
    /// Contents written into rows before their bytes reached the store.
    late: Vec<u64>,
    /// Contents this device asked for with `fetch`.
    asked: BTreeSet<ContentHash>,
    /// Files the store took that were checked.
    checked: usize,
}

impl Device {
    async fn new(
        server: &Arc<Server>,
        credentials: Credentials,
        version: u8,
        path: std::path::PathBuf,
        wall: &Arc<Mutex<Wall>>,
        stream: u64,
    ) -> Device {
        let mut conn = SqliteConnectOptions::new()
            .filename(&path)
            .create_if_missing(true)
            .synchronous(sqlx::sqlite::SqliteSynchronous::Off)
            .foreign_keys(true)
            .connect()
            .await
            .unwrap();
        control(&mut conn, wall, stream).await;
        sqlx::query(SCHEMA).execute(&mut conn).await.unwrap();
        let replica = Replica::new(registry(version));
        replica.install(&mut conn).await.unwrap();
        let wire = Wire {
            server: server.clone(),
            me: credentials.device_id(),
            damage: AtomicBool::new(false),
            full_once: AtomicBool::new(false),
            race: std::sync::Mutex::new(None),
            meddle: tokio::sync::Mutex::new(None),
            rename: tokio::sync::Mutex::new(None),
            renamed: std::sync::Mutex::new(None),
        };
        Device {
            path,
            conn,
            replica,
            credentials,
            version,
            wire,
            since_report: BTreeSet::new(),
            settled: 0,
            skipped_from: None,
            store: MemStore::new(),
            late: Vec::new(),
            asked: BTreeSet::new(),
            checked: 0,
        }
    }

    fn library(&self) -> LibraryId {
        self.credentials.library_id()
    }

    async fn sync(&mut self, server: &Server) -> Result<SyncReport, Error> {
        let clock = || server.time();
        sync(
            &mut self.conn,
            &self.replica,
            &self.wire,
            &self.credentials,
            clock,
        )
        .await
    }

    async fn books(&mut self) -> Vec<i64> {
        sqlx::query_scalar("SELECT id FROM books ORDER BY id")
            .fetch_all(&mut self.conn)
            .await
            .unwrap()
    }

    /// The contents it remembers that no envelope it knows of in the log names, each with the
    /// position the changes through do not refer to it.
    async fn remembered(&mut self) -> Vec<(ContentHash, u64)> {
        let made: Option<i64> =
            sqlx::query_scalar("SELECT 1 FROM sqlite_master WHERE name = 'fongo_client_unsent'")
                .fetch_optional(&mut self.conn)
                .await
                .unwrap();
        if made.is_none() {
            return Vec::new();
        }
        let rows: Vec<(Vec<u8>, i64)> =
            sqlx::query_as("SELECT hash, through FROM fongo_client_unsent ORDER BY hash")
                .fetch_all(&mut self.conn)
                .await
                .unwrap();
        rows.into_iter()
            .map(|(hash, through)| (ContentHash(hash.try_into().unwrap()), through as u64))
            .collect()
    }

    /// Writes what `sql` says, collects it and notes the files, and uploads what is due, all
    /// before any sync of it.
    async fn write_and_upload(&mut self, server: &Server, sql: &str, file: Option<FileRef>) {
        self.run(sql, file).await;
        let collected = self.replica.collect_reported(&mut self.conn).await.unwrap();
        let library = self.library();
        note_files(&mut self.conn, library, &collected.files, server.time())
            .await
            .unwrap();
        self.upload(server).await;
    }

    /// Uploads what is due.
    async fn upload(&mut self, server: &Server) {
        let (conn, store) = (&mut self.conn, &self.store);
        let clock = || server.time();
        upload(
            conn,
            &self.replica,
            &self.wire,
            &self.credentials,
            store,
            clock,
            9,
        )
        .await
        .unwrap();
    }

    async fn leave(&mut self, server: &Server) {
        let clock = || server.time();
        let removal = remove_this_device_and_discard(&self.wire, &self.credentials, clock)
            .await
            .unwrap();
        assert_eq!(removal, fongo_sync_client::Removal::ThisDevice);
    }

    /// Every reference the rows show.
    async fn shown(&mut self) -> Vec<FileRef> {
        let rows: Vec<Pair> = sqlx::query_as("SELECT cover, back FROM books")
            .fetch_all(&mut self.conn)
            .await
            .unwrap();
        rows.into_iter()
            .flat_map(|(a, b)| [a, b])
            .flatten()
            .filter_map(|b| FileRef::decode(&b).ok())
            .collect()
    }

    /// Every reference the outbox and the envelope recorded as being sent carry.
    async fn unsent(&mut self) -> Vec<FileRef> {
        let outbox = self.replica.outbox(&mut self.conn, u32::MAX).await.unwrap();
        let mut changes = outbox.changes;
        let synced: Option<i64> = sqlx::query_scalar(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'fongo_client_state'",
        )
        .fetch_optional(&mut self.conn)
        .await
        .unwrap();
        let mut recorded: Option<Vec<u8>> = None;
        if synced.is_some() {
            recorded = sqlx::query_scalar("SELECT sending_envelope FROM fongo_client_state")
                .fetch_optional(&mut self.conn)
                .await
                .unwrap()
                .flatten();
        }
        if let Some(envelope) = recorded {
            let key = self.credentials.device().verifying_key();
            changes.extend(
                open(&envelope, self.credentials.library(), |_| Some(key))
                    .unwrap()
                    .changes,
            );
        }
        changes.iter().filter_map(|c| reference(&c.value)).collect()
    }

    async fn recorded_skipped(&mut self) -> bool {
        sqlx::query_scalar::<_, Option<i64>>("SELECT skipped FROM fongo_client_state")
            .fetch_optional(&mut self.conn)
            .await
            .unwrap()
            .flatten()
            .is_some()
    }
}

/// A row's `cover` and `back`.
type Pair = (Option<Vec<u8>>, Option<Vec<u8>>);

fn reference(value: &Value) -> Option<FileRef> {
    match value {
        Value::Blob(b) => FileRef::decode(b).ok(),
        _ => None,
    }
}

/// The changes of each envelope of the log, by position from 1; one that does not open holds none.
fn envelopes(server: &Server, keys: &LibraryKeys) -> Vec<Vec<Change>> {
    server.with(|s| {
        let library = &s.libraries[&keys.id];
        library
            .log
            .iter()
            .map(|bytes| {
                open(bytes, keys, |id| {
                    library
                        .devices
                        .iter()
                        .find(|d| !d.recovery && DeviceId::of(&d.public_key) == id)
                        .map(|d| d.public_key)
                })
                .map_or(Vec::new(), |o| o.changes)
            })
            .collect()
    })
}

/// The files the envelopes `device` appended to the log from `from` on name.
fn appended_by(server: &Server, keys: &LibraryKeys, from: usize, device: DeviceId) -> Vec<FileRef> {
    let log = server.log(keys.id);
    let changes = envelopes(server, keys);
    log.iter()
        .zip(changes)
        .skip(from)
        .filter(|(bytes, _)| Envelope::decode(bytes).is_ok_and(|e| e.device == device))
        .flat_map(|(_, changes)| changes)
        .filter_map(|c| reference(&c.value))
        .collect()
}

/// The contents each prefix of the log refers to by the protocol's definition, under the
/// registry that marks the most fields: for each position from 1, the set through it.
fn referred_by_prefix(log: &[Vec<Change>]) -> Vec<BTreeSet<ContentHash>> {
    let files = registry(2);
    let mut winners: BTreeMap<(String, Gid, String), (Value, Hlc)> = BTreeMap::new();
    let mut out = Vec::with_capacity(log.len());
    for changes in log {
        for c in changes {
            if !c.clock.encodable() || !files.is_file(&c.collection, &c.field) {
                continue;
            }
            let slot = (c.collection.clone(), c.gid, c.field.clone());
            let held = winners.get(&slot).map(|(v, h)| (v, h));
            if wins(Strategy::Lww, held, &c.value, &c.clock) {
                winners.insert(slot, (c.value.clone(), c.clock));
            }
        }
        out.push(
            winners
                .values()
                .filter_map(|(v, _)| reference(v).map(|f| f.hash))
                .collect(),
        );
    }
    out
}

/// Polls `future` until it ends, or until the server holds a request it never answers; then
/// drops it, as a crash would.
async fn until_hung<F: Future>(server: &Server, future: F) -> Option<F::Output> {
    let mut future = pin!(future);
    let mut hung = pin!(server.hung());
    std::future::poll_fn(|cx| {
        if let Poll::Ready(out) = future.as_mut().poll(cx) {
            return Poll::Ready(Some(out));
        }
        if hung.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        Poll::Pending
    })
    .await
}

#[derive(Debug, Default)]
struct Tally {
    steps: usize,
    syncs: usize,
    failed: usize,
    retired: usize,
    deleted: usize,
    skips: usize,
    plain: usize,
    claims_refused: usize,
    /// Deletions before the schedule went quiet.
    early: usize,
    transfers: usize,
    /// Files uploaded or downloaded, or found done.
    done: usize,
    /// Files a store could not serve now, left due.
    away: usize,
    fetched: usize,
    evicted: usize,
    /// Download runs stalled past their lease while another took over.
    stalled: usize,
    /// Devices removed.
    removed: usize,
    /// Devices that removed themselves, of those.
    left: usize,
    /// Contents found kept as ones no envelope named, after a sync, each checked against the log.
    unsent: usize,
    /// Uploads set aside as too large, of contents their device holds and names, that an upload
    /// run found not due while the device was due to ask the server about them.
    refused_named: usize,
    /// Contents named anew while an upload run asked the server about files, after their device
    /// had asked about them once.
    renamed: usize,
    /// Contents an upload run asked the server about that it lacked and the device held.
    looked_missing: usize,
    /// Upload runs during which the store could not serve a content the run was due to ask
    /// about.
    looking_away: usize,
}

/// A queue row's hash, size, tries, when it is due, refusal and when it was added.
type QueuedRow = (Vec<u8>, i64, i64, i64, Option<i64>, i64);

/// Uploads set aside, each with its tries, when it is due, refusal and when it was added, and the
/// fetch digest and walk flag of the state.
type SetAside = (
    Vec<(FileRef, (i64, i64, Option<i64>, i64))>,
    Option<(Option<Vec<u8>>, bool)>,
);

struct World {
    server: Arc<Server>,
    keys: LibraryKeys,
    devices: Vec<Device>,
    /// Ids of the contents, to name what was deleted.
    names: HashMap<BlobId, ContentHash>,
    /// Devices may be served a damaged envelope.
    skips: bool,
    /// Contents deleted within a limit of the protocol, which a device may name and nobody hold.
    lost: BTreeSet<ContentHash>,
    /// Contents some device put into its store; others were only ever named.
    held_once: BTreeSet<ContentHash>,
    /// Contents a device wrote a reference to while its store lacked them and the server did, and
    /// which the server has not held since: the rule that bytes come before the reference was
    /// broken, so nobody may hold them, though a device let go of them or left with them before.
    bare: BTreeSet<ContentHash>,
    /// The clock every database of the world reads.
    wall: Arc<Mutex<Wall>>,
    /// Where the streams of random bytes of the world's connections are drawn from.
    streams: u64,
    /// Devices removed, which take no more steps and whose state protects nothing.
    removed: Vec<Device>,
    /// Contents only a removed device held, not complete on the server and still queued there to
    /// upload when it was removed: they went with it.
    held_by_removed: BTreeSet<ContentHash>,
    /// Contents a device that removed itself remembered as named by no envelope, each with the last
    /// position kept with it. Nothing retires such a file until the server has a grace period.
    left_behind: BTreeMap<ContentHash, u64>,
    /// Until when the server refuses every file as too large, if it does.
    refused_until: Option<u64>,
    /// The draws of the refusals, apart from the schedule's, so that the rest of a schedule is as
    /// it was without them.
    side: Rng,
    tally: Tally,
}

impl World {
    async fn new(seed: u64) -> World {
        let server = Arc::new(Server::new());
        let keys = LibraryKeys::new(
            LibraryId(keyed(seed, 0)[..16].try_into().unwrap()),
            keyed(seed, 1),
        );
        let credentials: Vec<Credentials> = [2, 4, 6]
            .iter()
            .map(|&n| {
                Credentials::new(keys.clone(), SigningKey::from_bytes(&keyed(seed, n)), 0)
                    .with_wrap_secret(WrapSecret::from_bytes(&keyed(seed, n + 1)))
            })
            .collect();
        let clock = || server.time();
        create_library_with(&*server, &credentials[0], clock)
            .await
            .unwrap();
        join_library_with(&*server, &credentials[1], clock)
            .await
            .unwrap();
        add_device(
            &*server,
            &credentials[0],
            &credentials[2].device_offer().unwrap(),
            clock,
        )
        .await
        .unwrap();
        let dir = support::scratch(&format!("files-{seed}"));
        let mut streams = seed;
        let wall = Arc::new(Mutex::new(Wall {
            ms: 1_900_000_000_000,
            rng: splitmix(&mut streams),
        }));
        let mut devices = Vec::new();
        for (i, c) in credentials.into_iter().enumerate() {
            let version = if i == 2 { 2 } else { 1 };
            let path = dir.join(format!("{i}.db"));
            let stream = splitmix(&mut streams);
            devices.push(Device::new(&server, c, version, path, &wall, stream).await);
        }
        let key = keys.file_name_key();
        let names = (0..8)
            .map(|k| (key.blob_id(&content(k).hash), content(k).hash))
            .collect();
        World {
            server,
            keys,
            devices,
            names,
            skips: false,
            lost: BTreeSet::new(),
            held_once: BTreeSet::new(),
            bare: BTreeSet::new(),
            wall,
            streams,
            removed: Vec::new(),
            held_by_removed: BTreeSet::new(),
            left_behind: BTreeMap::new(),
            refused_until: None,
            side: Rng::new(!seed),
            tally: Tally::default(),
        }
    }

    /// Another connection to device `d`'s database, reading the world's clock and random bytes
    /// of its own.
    async fn connect(&mut self, d: usize) -> SqliteConnection {
        let mut conn = SqliteConnectOptions::new()
            .filename(&self.devices[d].path)
            .foreign_keys(true)
            .connect()
            .await
            .unwrap();
        control(&mut conn, &self.wall, splitmix(&mut self.streams)).await;
        conn
    }

    /// Removes device `d`, by itself on every other call, as a user who is done with it does, which
    /// leaves what it uploaded and no envelope names on the server, and otherwise
    /// from another device, as a user does with a lost one: whatever it had
    /// not sent or uploaded is gone, and the server no longer waits for it to delete files. A
    /// content goes with it only where no device left holds it, the server lacks it whole and the
    /// removed device had not yet uploaded it.
    async fn remove(&mut self, rng: &mut Rng, d: usize) {
        let others: Vec<usize> = (0..self.devices.len()).filter(|&e| e != d).collect();
        let e = others[rng.below(others.len() as u64) as usize];
        let server = self.server.clone();
        let device = self.devices[d].credentials.device_id();
        if self.tally.steps.is_multiple_of(2) {
            self.check_unsent(d).await;
            for (hash, through) in self.devices[d].remembered().await {
                let kept = self.left_behind.entry(hash).or_default();
                *kept = through.max(*kept);
            }
            let gone = &mut self.devices[d];
            let clock = || server.time();
            let removal = remove_this_device_and_discard(&*server, &gone.credentials, clock)
                .await
                .unwrap();
            assert_eq!(removal, fongo_sync_client::Removal::ThisDevice);
            self.tally.left += 1;
        } else {
            let removal = remove_device(&*server, &self.devices[e].credentials, device, || {
                server.time()
            })
            .await
            .unwrap();
            assert!(
                matches!(removal, fongo_sync_client::Removal::Removed(_)),
                "{removal:?}"
            );
        }
        let mut gone = self.devices.remove(d);
        let queued = gone.queued_uploads().await;
        let files = self.server.files(self.keys.id);
        let key = self.keys.file_name_key();
        for k in queued {
            let file = content(k);
            if gone.store.holds(&file)
                && !self.devices.iter().any(|e| e.store.holds(&file))
                && !files.is_complete(&key.blob_id(&file.hash))
            {
                self.held_by_removed.insert(file.hash);
            }
        }
        self.removed.push(gone);
        self.tally.removed += 1;
    }

    /// Runs an upload or a download on device `d`, with a fault at a random request or none,
    /// after putting into its store, sometimes, the bytes it wrote references to too early.
    async fn transfer(&mut self, rng: &mut Rng, d: usize, faults: bool, up: bool) {
        let server = self.server.clone();
        // Drawn apart from the schedule, so that the rest of a schedule is as it was without it.
        if up && faults && self.side.one_in(3) {
            let shown = self.devices[d].shown().await;
            let due = self.devices[d].due_to_look(server.time()).await;
            // Not one named at this very time and never asked about since, whose time naming it
            // anew leaves as it was.
            let named_now = server.time().saturating_sub(DAY) as i64;
            let aimed: Vec<FileRef> = shown
                .iter()
                .filter(|f| due.iter().any(|(g, at)| g == *f && *at != named_now))
                .copied()
                .collect();
            let pick = if aimed.is_empty() { &shown } else { &aimed };
            if !pick.is_empty() {
                let file = pick[self.side.below(pick.len() as u64) as usize];
                self.devices[d].since_report.insert(file.hash);
                let conn = self.connect(d).await;
                let device = &self.devices[d];
                let meddle = Meddle {
                    conn,
                    replica: Replica::new(registry(device.version)),
                    library: device.library(),
                    now: server.time(),
                };
                *device.wire.rename.lock().await = Some((meddle, file));
            }
        }
        let device = &mut self.devices[d];
        if !faults || rng.one_in(2) {
            for k in std::mem::take(&mut device.late) {
                device.store.put(&content_bytes(k));
                self.held_once.insert(content(k).hash);
            }
        }
        let before = if up {
            device.queued_uploads().await
        } else {
            BTreeSet::new()
        };
        let fault = if faults { rng.below(6) } else { 5 };
        let at = 1 + rng.below(8) as usize;
        match fault {
            0 => server.fail_at(at),
            1 => server.lose_at(at),
            2 => server.hang_at(at, rng.one_in(2)),
            _ => {}
        }
        // The store cannot serve one queued file throughout the run, or answers so at one
        // operation. An upload refused as not on the server is none, but the record of a file
        // found neither there nor in the store.
        let (table, of) = if up {
            ("fongo_client_uploads", "refusal IS NOT 5")
        } else {
            ("fongo_client_downloads", "1")
        };
        let mut away = None;
        if faults && rng.one_in(4) {
            let synced: Option<i64> = sqlx::query_scalar(AssertSqlSafe(format!(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = '{table}'"
            )))
            .fetch_optional(&mut device.conn)
            .await
            .unwrap();
            let queued: Vec<QueuedRow> = match synced {
                Some(_) => sqlx::query_as(AssertSqlSafe(format!(
                    "SELECT hash, size, tries, retry_at, refusal, added FROM {table} WHERE {of}"
                )))
                .fetch_all(&mut device.conn)
                .await
                .unwrap(),
                None => Vec::new(),
            };
            if !queued.is_empty() {
                let (hash, size, tries, retry_at, refusal, added) =
                    queued[rng.below(queued.len() as u64) as usize].clone();
                let file = FileRef {
                    hash: ContentHash(hash.try_into().unwrap()),
                    size: size as u64,
                };
                device.store.set_away(&file, true);
                let walk: (Option<Vec<u8>>, bool) =
                    sqlx::query_as("SELECT fetch_digest, rescan FROM fongo_client_state")
                        .fetch_one(&mut device.conn)
                        .await
                        .unwrap();
                away = Some((file, (tries, retry_at, refusal), added, walk));
            }
        }
        if faults && rng.one_in(8) {
            device.store.away_at(Some(1 + rng.below(12) as usize));
        }
        // The store cannot serve, throughout the run, a content it holds that the run is due to
        // ask the server about and the server lacks.
        let mut looking_away = None;
        if up && faults {
            let files = server.files(self.keys.id);
            let key = self.keys.file_name_key();
            let candidates: Vec<FileRef> = device
                .due_to_look(server.time())
                .await
                .into_iter()
                .map(|(f, _)| f)
                .filter(|f| device.store.holds(f) && !files.is_complete(&key.blob_id(&f.hash)))
                .collect();
            if !candidates.is_empty() && self.side.one_in(2) {
                let file = candidates[self.side.below(candidates.len() as u64) as usize];
                device.store.set_away(&file, true);
                looking_away = Some(file);
            }
        }
        let set_aside = if up {
            device.set_aside(server.time()).await
        } else {
            (Vec::new(), None)
        };
        let library = device.library();
        let named: Option<i64> = sqlx::query_scalar(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'fongo_client_named'",
        )
        .fetch_optional(&mut device.conn)
        .await
        .unwrap();
        let looked_before = if up && named.is_some() {
            device.named().await
        } else {
            Vec::new()
        };
        for (file, _) in &set_aside.0 {
            if named.is_none() || !device.store.holds(file) {
                continue;
            }
            let status = file_status(&mut device.conn, library, &[*file])
                .await
                .unwrap()[0];
            let due: Option<i64> = sqlx::query_scalar(
                "SELECT 1 FROM fongo_client_named WHERE hash = ? AND size = ? AND checked_at <= ?",
            )
            .bind(&file.hash.0[..])
            .bind(file.size as i64)
            .bind(server.time().saturating_sub(DAY) as i64)
            .fetch_optional(&mut device.conn)
            .await
            .unwrap();
            if status
                == (FileStatus::ToUpload {
                    refused: Some(FileRefusal::TooLarge),
                })
                && due.is_some()
            {
                self.tally.refused_named += 1;
            }
        }
        let clock = || server.time();
        let max = 1 + rng.below(4) as usize;
        let result = if up {
            until_hung(
                &server,
                upload(
                    &mut device.conn,
                    &device.replica,
                    &device.wire,
                    &device.credentials,
                    &device.store,
                    clock,
                    max,
                ),
            )
            .await
        } else {
            until_hung(
                &server,
                download(
                    &mut device.conn,
                    &device.replica,
                    &device.wire,
                    &device.credentials,
                    &device.store,
                    clock,
                    max,
                ),
            )
            .await
        };
        server.behave();
        device.store.away_at(None);
        if let Some(file) = looking_away {
            device.store.set_away(&file, false);
            self.tally.looking_away += 1;
        }
        device.wire.rename.lock().await.take();
        // A content named anew during the run, unless it was named at this very time and never
        // asked about since, is due to be asked about again, as the server may have let it go
        // while nothing named it.
        let renamed = device.wire.renamed.lock().unwrap().take();
        let due = server.time().saturating_sub(DAY) as i64;
        if let Some(file) = renamed
            && looked_before.iter().any(|(f, at)| *f == file && *at != due)
        {
            self.tally.renamed += 1;
            let now = device.named().await;
            assert!(
                now.iter().any(|(f, at)| *f == file && *at <= due),
                "device {d} took a content named anew during an upload run as asked about: {now:?}"
            );
        }
        // Every content the run asked the server about that it lacks and the store holds is
        // queued, whatever the store answered about it, unless the state no longer refers to it.
        // Only the look moves a content to the run's time, as naming one anew moves its time too;
        // one kept there before the run was asked about by an earlier run in the same second.
        if up && named.is_some() {
            let files = server.files(self.keys.id);
            let key = self.keys.file_name_key();
            let asked = server.time() as i64;
            for (file, at) in device.named().await {
                let was = looked_before
                    .iter()
                    .find(|(f, _)| *f == file)
                    .map(|(_, a)| *a);
                if at != asked
                    || was == Some(asked)
                    || !device.store.holds(&file)
                    || files.is_complete(&key.blob_id(&file.hash))
                    || !device
                        .replica
                        .refers(&mut device.conn, &[file.hash])
                        .await
                        .unwrap()[0]
                {
                    continue;
                }
                self.tally.looked_missing += 1;
                let queued: Option<i64> = sqlx::query_scalar(
                    "SELECT 1 FROM fongo_client_uploads WHERE hash = ? AND size = ?",
                )
                .bind(&file.hash.0[..])
                .bind(file.size as i64)
                .fetch_optional(&mut device.conn)
                .await
                .unwrap();
                assert!(
                    queued.is_some(),
                    "device {d} asked about a content it holds, which the server lacks, and left \
                     it unqueued"
                );
            }
        }
        if let Some((file, before, added, (digest, rescan))) = away {
            device.store.set_away(&file, false);
            // Left as it was, unless done without the store, as a file the server holds is; a run
            // that walked the state's references, as one after a change of fetch modes does,
            // queued it again, due at once, as a new addition.
            let after: Option<(i64, i64, Option<i64>, i64)> = sqlx::query_as(AssertSqlSafe(format!(
                "SELECT tries, retry_at, refusal, added FROM {table} WHERE hash = ? AND size = ?"
            )))
            .bind(&file.hash.0[..])
            .bind(file.size as i64)
            .fetch_optional(&mut device.conn)
            .await
            .unwrap();
            let digest_now: Option<Vec<u8>> =
                sqlx::query_scalar("SELECT fetch_digest FROM fongo_client_state")
                    .fetch_one(&mut device.conn)
                    .await
                    .unwrap();
            let walked = rescan || digest_now != digest;
            let (tries, _, refusal) = before;
            assert!(
                after.is_none_or(|(t, r, f, a)| {
                    (t, r, f) == before && a == added
                        || walked && (t, r, f) == (tries, 0, refusal) && a > added
                }),
                "a file the store could not serve was set aside: {before:?} added {added}, then {after:?}"
            );
        }
        // A row set aside stays so until it is due, whatever names its file meanwhile, unless the
        // run walked the state's references, which queue every file anew, or the server holds its
        // file, which the look at the contents named finds.
        if let (rows, Some((digest, rescan))) = set_aside {
            let files = server.files(self.keys.id);
            let key = self.keys.file_name_key();
            let digest_now: Option<Vec<u8>> =
                sqlx::query_scalar("SELECT fetch_digest FROM fongo_client_state")
                    .fetch_one(&mut device.conn)
                    .await
                    .unwrap();
            if !rescan && digest_now == digest {
                for (file, row) in rows {
                    let after: Option<(i64, i64, Option<i64>, i64)> = sqlx::query_as(
                        "SELECT tries, retry_at, refusal, added FROM fongo_client_uploads
                          WHERE hash = ? AND size = ?",
                    )
                    .bind(&file.hash.0[..])
                    .bind(file.size as i64)
                    .fetch_optional(&mut device.conn)
                    .await
                    .unwrap();
                    if after.is_none() && files.is_complete(&key.blob_id(&file.hash)) {
                        continue;
                    }
                    assert_eq!(
                        after,
                        Some(row),
                        "device {d} took up an upload set aside as {row:?} before it was due"
                    );
                }
            }
        }
        self.tally.transfers += 1;
        match result {
            Some(Ok(report)) => {
                self.tally.done += report.done;
                self.tally.away += report.away;
            }
            Some(Err(Error::Transport(_))) | None => assert!(fault < 3, "a clean transfer failed"),
            Some(Err(error)) => panic!("a transfer failed: {error}"),
        }
        fongo_sync_client::check_connection(&mut device.conn)
            .await
            .unwrap();
        device.check_accepts(d).await;
        self.uploads_reached(d, &before).await;
    }

    /// Notes that device `d` is about to write a reference to content `k` without putting its bytes
    /// into its store first, unless the store or the server holds them.
    fn wrote_bare(&mut self, d: usize, k: u64) {
        let file = content(k);
        let id = self.keys.file_name_key().blob_id(&file.hash);
        let complete = self.server.files(self.keys.id).is_complete(&id);
        if !complete && !self.devices[d].store.holds(&file) {
            self.bare.insert(file.hash);
        }
    }

    /// Checks that every upload device `d` queued at `before` and queues no more is complete on
    /// the server: the device lets a row go only once the server holds its file whole, and nothing
    /// is deleted while a run goes on.
    async fn uploads_reached(&mut self, d: usize, before: &BTreeSet<u64>) {
        let after = self.devices[d].queued_uploads().await;
        let files = self.server.files(self.keys.id);
        let key = self.keys.file_name_key();
        for k in before.difference(&after) {
            assert!(
                files.is_complete(&key.blob_id(&content(*k).hash)),
                "device {d} let go of the upload of content {k}, which the server lacks"
            );
        }
        self.bare
            .retain(|hash| !files.is_complete(&key.blob_id(hash)));
    }

    /// Asks device `d` for content `k` with `fetch`, with a fault at a random request or none.
    async fn fetch(&mut self, rng: &mut Rng, d: usize, k: u64, faults: bool) {
        let server = self.server.clone();
        let fault = if faults { rng.below(6) } else { 5 };
        match fault {
            0 => server.fail_at(1 + rng.below(6) as usize),
            1 => server.lose_at(1 + rng.below(6) as usize),
            2 => server.hang_at(1 + rng.below(6) as usize, rng.one_in(2)),
            _ => {}
        }
        let device = &mut self.devices[d];
        device.asked.insert(content(k).hash);
        let result = until_hung(
            &server,
            fetch(
                &mut device.conn,
                &device.replica,
                &device.wire,
                &device.credentials,
                &device.store,
                || server.time(),
                content(k),
            ),
        )
        .await;
        server.behave();
        self.tally.fetched += 1;
        match result {
            Some(Ok(_)) => {}
            Some(Err(Error::Transport(_))) | None => assert!(fault < 3, "a clean fetch failed"),
            Some(Err(error)) => panic!("a fetch failed: {error}"),
        }
        fongo_sync_client::check_connection(&mut device.conn)
            .await
            .unwrap();
        device.check_accepts(d).await;
    }

    /// Deletes device `d`'s copy of one of the contents it holds where `may_drop` says it may,
    /// after a sync with no fault, so that sometimes nothing of its own is unsent.
    async fn evict(&mut self, rng: &mut Rng, d: usize) {
        let held: Vec<u64> = (0..8)
            .filter(|&k| self.devices[d].store.holds(&content(k)))
            .collect();
        if held.is_empty() {
            return;
        }
        let k = held[rng.below(held.len() as u64) as usize];
        self.sync(rng, d, false).await;
        self.transfer(rng, d, false, true).await;
        let server = self.server.clone();
        let device = &mut self.devices[d];
        let file = content(k);
        let may = may_drop(
            &mut device.conn,
            &device.replica,
            &device.wire,
            &device.credentials,
            || server.time(),
            &[file.hash],
        )
        .await
        .unwrap();
        if may == [true] {
            let complete = server
                .files(self.keys.id)
                .is_complete(&self.keys.file_name_key().blob_id(&file.hash));
            assert!(complete, "may_drop let a copy go that the server lacks");
            device.store.evict(&file);
            self.tally.evicted += 1;
        }
    }

    /// A download run on device `d`, or a fetch of a file it names and lacks where there is one,
    /// that stalls past its lease after reading a partial file through, while a download run on
    /// a second connection takes the device's files over; then the stalled run goes on. A
    /// stalled run whose row another took over accepts nothing.
    async fn stall(&mut self, d: usize) {
        let mut other = self.connect(d).await;
        let server = self.server.clone();
        let complete = server.files(self.keys.id);
        let key = self.keys.file_name_key();
        let device = &mut self.devices[d];
        let mut lacking = None;
        for k in 0..8 {
            let file = content(k);
            let named = device
                .replica
                .fetch_of(&mut device.conn, &[file.hash])
                .await
                .unwrap()[0]
                .is_some();
            if named && !device.store.holds(&file) && complete.is_complete(&key.blob_id(&file.hash))
            {
                lacking = Some(file);
            }
        }
        if let Some(file) = lacking {
            device.asked.insert(file.hash);
        }
        {
            let (conn, replica, wire, credentials, store) = (
                &mut device.conn,
                &device.replica,
                &device.wire,
                &device.credentials,
                &device.store,
            );
            let clock = || server.time();
            let checked = store.gate(Step::ReadToEnd);
            let stalled = async {
                match lacking {
                    Some(file) => fetch(conn, replica, wire, credentials, store, clock, file)
                        .await
                        .map(|_| ()),
                    None => download(conn, replica, wire, credentials, store, clock, 100)
                        .await
                        .map(|_| ()),
                }
            };
            let mut stalled = pin!(stalled);
            let reached = tokio::select! {
                ran = &mut stalled => {
                    ran.unwrap();
                    false
                }
                () = checked.reached() => true,
            };
            if !reached {
                store.ungate(Step::ReadToEnd);
            } else {
                self.tally.stalled += 1;
                let rows: Vec<(Option<Vec<u8>>, bool)> = sqlx::query_as(
                    "SELECT partial, accepting FROM fongo_client_downloads
                  WHERE lease_owner IS NOT NULL",
                )
                .fetch_all(&mut other)
                .await
                .unwrap();
                server.advance(11 * 60);
                download(&mut other, replica, wire, credentials, store, clock, 100)
                    .await
                    .unwrap();
                checked.release();
                stalled.await.unwrap();
                // The stalled run's token, of the row it held, unless that row was marked: a marked
                // row is finished by whichever run comes first.
                let calls = store.with(|s| s.accept_calls.clone());
                for (token, accepting) in rows {
                    if let (Some(token), false) = (token, accepting) {
                        assert!(
                            !calls.iter().any(|(_, t)| t.as_bytes()[..] == token[..]),
                            "a run stalled past its lease asked the store to accept its file"
                        );
                    }
                }
            }
        }
        device.check_accepts(d).await;
        self.check_unsent(d).await;
    }

    async fn write(&mut self, rng: &mut Rng, d: usize) {
        let books = self.devices[d].books().await;
        let field = if self.devices[d].version >= 2 && rng.one_in(3) {
            "back"
        } else {
            "cover"
        };
        let value: Option<Vec<u8>> = match rng.below(10) {
            0..4 => {
                let k = rng.below(8);
                if rng.one_in(6) {
                    self.wrote_bare(d, k);
                    self.devices[d].late.push(k);
                } else {
                    self.devices[d].store.put(&content_bytes(k));
                    self.held_once.insert(content(k).hash);
                }
                self.devices[d].since_report.insert(content(k).hash);
                Some(content(k).encode())
            }
            4..7 => {
                let shown = self.devices[d].shown().await;
                match shown.get(rng.below(shown.len().max(1) as u64) as usize) {
                    Some(file) => {
                        self.devices[d].since_report.insert(file.hash);
                        Some(file.encode())
                    }
                    None => None,
                }
            }
            7..9 => None,
            _ => Some(b"not a reference".to_vec()),
        };
        let conn = &mut self.devices[d].conn;
        if books.is_empty() || rng.one_in(4) {
            sqlx::query(AssertSqlSafe(format!(
                "INSERT INTO books (title, {field}) VALUES ('Middlemarch', ?)"
            )))
            .bind(value)
            .execute(conn)
            .await
            .unwrap();
        } else if rng.one_in(5) {
            let id = books[rng.below(books.len() as u64) as usize];
            sqlx::query("DELETE FROM books WHERE id = ?")
                .bind(id)
                .execute(conn)
                .await
                .unwrap();
        } else {
            let id = books[rng.below(books.len() as u64) as usize];
            sqlx::query(AssertSqlSafe(format!(
                "UPDATE books SET {field} = ? WHERE id = ?"
            )))
            .bind(value)
            .bind(id)
            .execute(conn)
            .await
            .unwrap();
        }
    }

    /// Syncs a device, with a fault at a random request or none; returns whether it was clean.
    async fn sync(&mut self, rng: &mut Rng, d: usize, faults: bool) -> bool {
        let server = self.server.clone();
        let fault = if faults { rng.below(8) } else { 7 };
        let at = 1 + rng.below(10) as usize;
        match fault {
            0 => server.fail_at(at),
            1 => server.lose_at(at),
            2 => server.hang_at(at, rng.one_in(2)),
            _ => {}
        }
        let retired_before = server.files(self.keys.id).retired.len();
        let head = server.log(self.keys.id).len();
        let device = &mut self.devices[d];
        let result = until_hung(&server, device.sync(&server)).await;
        server.behave();
        self.tally.syncs += 1;
        // Every file an envelope this device appended names was queued for upload as it sealed
        // the envelope, held or not, and is kept until the server holds it: the look at the
        // contents the state refers to is not what uploads what a device names itself.
        let me = device.credentials.device_id();
        let key = self.keys.file_name_key();
        for file in appended_by(&server, &self.keys, head, me) {
            let heal: Option<i64> = sqlx::query_scalar(
                "SELECT heal FROM fongo_client_uploads WHERE hash = ? AND size = ?",
            )
            .bind(&file.hash.0[..])
            .bind(file.size as i64)
            .fetch_optional(&mut device.conn)
            .await
            .unwrap();
            assert!(
                heal == Some(0)
                    || server
                        .files(self.keys.id)
                        .is_complete(&key.blob_id(&file.hash)),
                "device {d} appended an envelope naming {file:?} without queueing it ({heal:?})"
            );
        }
        let clean = match result {
            Some(Ok(report)) => {
                self.tally.plain += report.files.plain;
                self.tally.claims_refused += usize::from(report.files.claims_refused.is_some());
                true
            }
            Some(Err(Error::Transport(error))) => {
                assert!(fault != 7, "a sync with no fault failed: {error}");
                self.tally.failed += 1;
                false
            }
            Some(Err(Error::Server { code, .. })) if fault != 7 => {
                panic!("a sync failed with {code:?}")
            }
            Some(Err(error)) => panic!("a sync failed: {error}"),
            None => {
                assert!(fault != 7, "a sync with no fault hung");
                self.tally.failed += 1;
                fongo_sync_client::check_connection(&mut device.conn)
                    .await
                    .unwrap();
                false
            }
        };
        let files = server.files(self.keys.id);
        let me = device.credentials.device_id();
        let now = files.settled.get(&me).copied().unwrap_or(0);
        if now > device.settled {
            device.settled = now;
            device.since_report.clear();
        }
        if device.skipped_from.is_none() && device.recorded_skipped().await {
            device.skipped_from = Some(retired_before);
            self.tally.skips += 1;
        }
        if let Some(from) = device.skipped_from {
            let retired = files.retired[from..].iter().any(|(_, r)| r.device == me);
            assert!(!retired, "a device that skipped an envelope retired a file");
        }
        self.check_unsent(d).await;
        clean
    }

    /// Checks that the changes through the position kept with each content device `d` remembers as
    /// named by no envelope do not refer to it, as the record says.
    async fn check_unsent(&mut self, d: usize) {
        let device = &mut self.devices[d];
        let rows = device.remembered().await;
        assert!(rows.is_empty() || device.skipped_from.is_none());
        if rows.is_empty() {
            return;
        }
        let referred = referred_by_prefix(&envelopes(&self.server, &self.keys));
        for (hash, through) in rows {
            self.tally.unsent += 1;
            assert!(
                !referred[through as usize - 1].contains(&hash),
                "device {d} remembers {hash:?} as named by no change through {through}"
            );
        }
    }

    /// Checks every deletion the sweep makes against the log and every device.
    async fn sweep(&mut self) {
        let deleted = self.server.sweep(self.keys.id);
        if deleted.is_empty() {
            return;
        }
        let log = envelopes(&self.server, &self.keys);
        let referred = referred_by_prefix(&log);
        let excused: BTreeSet<ContentHash> = self
            .devices
            .iter()
            .flat_map(|d| d.since_report.iter().copied())
            .collect();
        for deletion in &deleted {
            self.tally.deleted += 1;
            let hash = self.names[&deletion.id];
            let through = deletion.retirement.through;
            // The retiring device judged exactly the changes through `through`: no excuse.
            assert!(
                through == 0 || !referred[through as usize - 1].contains(&hash),
                "deleted {hash:?} under a retirement through {through}, which the changes through \
                 {through} refer to"
            );
            if excused.contains(&hash) {
                self.lost.insert(hash);
                continue;
            }
            for (at, set) in referred
                .iter()
                .enumerate()
                .skip(through.saturating_sub(1) as usize)
            {
                assert!(
                    !set.contains(&hash),
                    "deleted {hash:?} under a retirement through {through}, which the log refers \
                     to through {}",
                    at + 1
                );
            }
            for (i, device) in self.devices.iter_mut().enumerate() {
                let shown = device.shown().await;
                assert!(
                    device.skipped_from.is_some() || !shown.iter().any(|f| f.hash == hash),
                    "device {i} shows {hash:?}, deleted under a retirement through {through}"
                );
                let unsent = device.unsent().await;
                assert!(
                    !unsent.iter().any(|f| f.hash == hash),
                    "device {i} holds unsent {hash:?}, deleted under a retirement through {through}"
                );
            }
        }
    }

    /// Refuses every file as too large for a day or so, and runs an upload on device `d` under the
    /// refusal, so that what it holds and queues is set aside with it while other devices go on
    /// naming those files. It comes some hours on, so that what the device asked the server about
    /// earlier may be set aside past the time it is due to ask again. Only the refusal's own draws
    /// decide when it comes and how long it lasts.
    async fn refuse(&mut self, d: usize) {
        if self.refused_until.is_some() {
            return;
        }
        let mut side = std::mem::replace(&mut self.side, Rng::new(0));
        self.server.advance(1 + side.below(DAY / 2));
        self.refused_until = Some(self.server.time() + DAY / 2 + side.below(DAY));
        self.server.with(|s| s.caps.max_blob_bytes = Some(1));
        self.transfer(&mut side, d, false, true).await;
        self.side = side;
    }

    async fn step(&mut self, rng: &mut Rng, faults: bool) {
        self.tally.steps += 1;
        if self
            .refused_until
            .is_some_and(|until| self.server.time() >= until)
        {
            self.refused_until = None;
            self.server.with(|s| s.caps.max_blob_bytes = None);
        }
        let d = rng.below(self.devices.len() as u64) as usize;
        match rng.below(113) {
            0..25 => self.write(rng, d).await,
            25..55 => {
                self.sync(rng, d, faults).await;
            }
            55..63 => {
                for d in 0..self.devices.len() {
                    self.sync(rng, d, faults).await;
                }
            }
            63..67 => {
                let books = self.devices[d].books().await;
                if books.len() >= 2 {
                    let keep = books[rng.below(books.len() as u64) as usize];
                    let fold = books[rng.below(books.len() as u64) as usize];
                    let device = &mut self.devices[d];
                    let declared = device
                        .replica
                        .declare_same(
                            &mut device.conn,
                            "books",
                            &format!("[{keep}]"),
                            &format!("[{fold}]"),
                        )
                        .await
                        .unwrap();
                    let library = device.library();
                    note_files(
                        &mut device.conn,
                        library,
                        &declared.files,
                        self.server.time(),
                    )
                    .await
                    .unwrap();
                }
            }
            67..70 => {
                let device = &mut self.devices[d];
                let library = device.library();
                let mut from = None;
                loop {
                    let purged = device
                        .replica
                        .purge_step(&mut device.conn, u64::MAX / 2, from.as_ref(), 3)
                        .await
                        .unwrap();
                    note_files(&mut device.conn, library, &purged.files, self.server.time())
                        .await
                        .unwrap();
                    from = purged.next;
                    if from.is_none() {
                        break;
                    }
                }
            }
            70..76 => {
                let up = rng.one_in(2);
                self.transfer(rng, d, faults, up).await;
            }
            76..87 => {
                self.server.advance(DAY / 2 + rng.below(DAY));
                self.sweep().await;
            }
            90..91 if faults => {
                let on = !self.server.with(|s| s.caps.blobs);
                self.server.set_blobs(on);
            }
            91..93 if faults && self.skips => {
                self.devices[d].wire.damage.store(true, Ordering::SeqCst);
            }
            96..98 if faults => {
                let e = (d + 1) % self.devices.len();
                let nonce = fongo_sync_client::protocol::random_nonce().unwrap();
                let signer = self.devices[e].credentials.device();
                let envelope = fongo_sync_client::protocol::seal(&[], &self.keys, 0, signer, nonce);
                *self.devices[d].wire.race.lock().unwrap() = Some((self.keys.id, envelope));
            }
            87..90 | 98..100 => {
                // A new reference whose claiming append is refused for want of room leaves an
                // id to claim, so the meddling comes before the sync reads its state.
                let k = rng.below(8);
                self.wrote_bare(d, k);
                let device = &mut self.devices[d];
                device.since_report.insert(content(k).hash);
                device
                    .run(
                        "INSERT INTO books (title, cover) VALUES ('Emma', ?)",
                        Some(content(k)),
                    )
                    .await;
                device.wire.full_once.store(true, Ordering::SeqCst);
                let conn = self.connect(d).await;
                let device = &self.devices[d];
                *device.wire.meddle.lock().await = Some(Meddle {
                    conn,
                    replica: Replica::new(registry(device.version)),
                    library: device.library(),
                    now: self.server.time(),
                });
            }
            100..104 => {
                let k = rng.below(8);
                self.fetch(rng, d, k, faults).await;
            }
            104..107 => self.evict(rng, d).await,
            107..110 => self.stall(d).await,
            93..96 | 110..112 if self.devices[d].version < 3 => {
                let device = &mut self.devices[d];
                device.wire.meddle.lock().await.take();
                device.version += 1;
                device.replica = Replica::new(registry(device.version));
                let collected = device
                    .replica
                    .install_reported(&mut device.conn)
                    .await
                    .unwrap();
                let library = device.library();
                note_files(
                    &mut device.conn,
                    library,
                    &collected.files,
                    self.server.time(),
                )
                .await
                .unwrap();
            }
            112 if self.devices.len() > 1 && rng.one_in(3) => self.remove(rng, d).await,
            91..93 | 112 => self.refuse(d).await,
            _ => {}
        }
    }

    /// Whether the final state still refuses `file` the upload `refusal` stopped: a file too large
    /// for its layout or for the server, or a library at its limit of records. No other refusal
    /// outlasts the quiet end.
    fn refusal_stands(&self, refusal: FileRefusal, file: &FileRef) -> bool {
        match refusal {
            FileRefusal::TooLarge => match file.layout() {
                Err(_) => true,
                Ok(layout) => self
                    .server
                    .with(|s| s.caps.max_blob_bytes)
                    .is_some_and(|max| BlobInfo::from(layout).size > max),
            },
            FileRefusal::LibraryFull => {
                let records = self.server.files(self.keys.id).records();
                self.server
                    .with(|s| s.max_records)
                    .is_some_and(|max| records >= max)
            }
            _ => false,
        }
    }

    /// Once quiet, and once uploads and downloads have run: every content a device's state names
    /// in an automatic field and the server holds complete is held by that device; no on-demand
    /// content is queued unasked; every content a device asked for, names and the server holds
    /// complete is held once asked again; no upload row is left for a file its device holds and
    /// the server holds complete, and every file a device holds and queues to upload with no
    /// refusal is complete on the server; every content a device holds and the log refers to is
    /// complete on the server, whoever named it and queued or not, unless its upload stands
    /// refused for a reason the final state still gives (a file too large, a library at its limit
    /// of records); and every content a device names that some device once held is held by some
    /// device or complete on the server, unless it was deleted within a limit of the protocol, a
    /// device wrote a reference to it without its bytes while the server lacked it, or it went
    /// with a removed device before it was uploaded. An upload only a device's look at the contents
    /// its state refers to queued is kept only while it holds the file and refers to it. Every
    /// other upload a device lets go of along the way is complete on the server.
    async fn available(&mut self) {
        for _ in 0..3 {
            for d in 0..self.devices.len() {
                let server = self.server.clone();
                let clock = || server.time();
                let before = self.devices[d].queued_uploads().await;
                let device = &mut self.devices[d];
                upload(
                    &mut device.conn,
                    &device.replica,
                    &device.wire,
                    &device.credentials,
                    &device.store,
                    clock,
                    100,
                )
                .await
                .unwrap();
                self.uploads_reached(d, &before).await;
                let device = &mut self.devices[d];
                download(
                    &mut device.conn,
                    &device.replica,
                    &device.wire,
                    &device.credentials,
                    &device.store,
                    clock,
                    100,
                )
                .await
                .unwrap();
                device.check_accepts(d).await;
            }
            self.server.advance(DAY);
        }
        let files = self.server.files(self.keys.id);
        let key = self.keys.file_name_key();
        let mut named = BTreeSet::new();
        for (d, device) in self.devices.iter_mut().enumerate() {
            for k in 0..8 {
                let file = content(k);
                let mode = device
                    .replica
                    .fetch_of(&mut device.conn, &[file.hash])
                    .await
                    .unwrap()[0];
                if mode.is_some() {
                    named.insert(k);
                }
                let complete = files.is_complete(&key.blob_id(&file.hash));
                if mode == Some(Fetch::Automatic) && complete {
                    assert!(
                        device.store.holds(&file),
                        "device {d} lacks automatic content {k}"
                    );
                }
                if mode == Some(Fetch::OnDemand) && !device.store.holds(&file) {
                    let rows: i64 = sqlx::query_scalar(
                        "SELECT count(*) FROM fongo_client_downloads
                          WHERE hash = ? AND requested = 0",
                    )
                    .bind(&file.hash.0[..])
                    .fetch_one(&mut device.conn)
                    .await
                    .unwrap();
                    assert_eq!(rows, 0, "device {d} queued on-demand content {k} unasked");
                }
                if device.store.holds(&file) && complete {
                    let rows: i64 = sqlx::query_scalar(
                        "SELECT count(*) FROM fongo_client_uploads WHERE hash = ?",
                    )
                    .bind(&file.hash.0[..])
                    .fetch_one(&mut device.conn)
                    .await
                    .unwrap();
                    assert_eq!(rows, 0, "device {d} still queues content {k} to upload");
                }
                if device.store.holds(&file) && !complete {
                    let unrefused: i64 = sqlx::query_scalar(
                        "SELECT count(*) FROM fongo_client_uploads
                          WHERE hash = ? AND refusal IS NULL",
                    )
                    .bind(&file.hash.0[..])
                    .fetch_one(&mut device.conn)
                    .await
                    .unwrap();
                    assert_eq!(
                        unrefused, 0,
                        "device {d} holds content {k} and queues it to upload with no refusal, \
                         but the server lacks it"
                    );
                }
                // An upload only the look queued is kept only while the device holds the file and
                // its state refers to it.
                let heal: Option<i64> = sqlx::query_scalar(
                    "SELECT 1 FROM fongo_client_uploads WHERE hash = ? AND heal = 1",
                )
                .bind(&file.hash.0[..])
                .fetch_optional(&mut device.conn)
                .await
                .unwrap();
                if heal.is_some() {
                    let refers = device
                        .replica
                        .refers(&mut device.conn, &[file.hash])
                        .await
                        .unwrap()[0];
                    assert!(
                        device.store.holds(&file) && refers,
                        "device {d} keeps an upload of content {k} only its look queued, though \
                         it holds it {} and refers to it {refers}",
                        device.store.holds(&file)
                    );
                }
            }
        }
        let library = self.keys.id;
        // A value only a device's own state keeps, such as a row held back, is not the server's
        // to hold until it is sent.
        let log = referred_by_prefix(&envelopes(&self.server, &self.keys))
            .pop()
            .unwrap_or_default();
        let mut owed = Vec::new();
        for (d, device) in self.devices.iter_mut().enumerate() {
            for k in 0..8 {
                let file = content(k);
                if device.store.holds(&file)
                    && log.contains(&file.hash)
                    && !files.is_complete(&key.blob_id(&file.hash))
                {
                    let status = file_status(&mut device.conn, library, &[file])
                        .await
                        .unwrap()[0];
                    owed.push((d, k, status));
                }
            }
        }
        for (d, k, status) in owed {
            let file = content(k);
            match status {
                FileStatus::ToUpload {
                    refused: Some(refusal),
                } => assert!(
                    self.refusal_stands(refusal, &file),
                    "device {d} holds content {k}, which the log refers to and the server lacks, \
                     refused as {refusal:?}, which the final state does not give"
                ),
                _ => panic!(
                    "device {d} holds content {k}, which the log refers to, but the server lacks it \
                     ({status:?})"
                ),
            }
        }
        for k in named {
            let file = content(k);
            let complete = files.is_complete(&key.blob_id(&file.hash));
            let held = self.devices.iter().any(|d| d.store.holds(&file));
            assert!(
                complete
                    || held
                    || self.lost.contains(&file.hash)
                    || !self.held_once.contains(&file.hash)
                    || self.bare.contains(&file.hash)
                    || self.held_by_removed.contains(&file.hash),
                "content {k} is named and held nowhere"
            );
        }
        for d in 0..self.devices.len() {
            for k in 0..8 {
                let file = content(k);
                let device = &mut self.devices[d];
                let mode = device
                    .replica
                    .fetch_of(&mut device.conn, &[file.hash])
                    .await
                    .unwrap()[0];
                let complete = files.is_complete(&key.blob_id(&file.hash));
                if device.asked.contains(&file.hash) && mode.is_some() && complete {
                    let server = self.server.clone();
                    let status = fetch(
                        &mut device.conn,
                        &device.replica,
                        &device.wire,
                        &device.credentials,
                        &device.store,
                        || server.time(),
                        file,
                    )
                    .await
                    .unwrap();
                    assert_eq!(status, FileStatus::Idle, "device {d} content {k}");
                    assert!(device.store.holds(&file), "device {d} asked for {k}");
                    device.check_accepts(d).await;
                }
            }
        }
    }

    /// Whether the file `id` of content `hash` was known only to devices that removed themselves: one
    /// remembered it, no envelope past the position kept with it names it in any field, and no
    /// device left has it as a candidate or remembers it. Such a file is an allowed leak; any other
    /// that nothing names must be deleted.
    async fn only_left_behind(&mut self, id: BlobId, hash: ContentHash) -> bool {
        let Some(&through) = self.left_behind.get(&hash) else {
            return false;
        };
        let named_past = envelopes(&self.server, &self.keys)
            .iter()
            .skip(through as usize)
            .flatten()
            .any(|c| reference(&c.value).is_some_and(|f| f.hash == hash));
        if named_past
            || self
                .server
                .files(self.keys.id)
                .retirements
                .contains_key(&id)
        {
            return false;
        }
        for device in &mut self.devices {
            let candidate: Option<i64> =
                sqlx::query_scalar("SELECT 1 FROM fongo_client_retiring WHERE hash = ?")
                    .bind(&hash.0[..])
                    .fetch_optional(&mut device.conn)
                    .await
                    .unwrap();
            if candidate.is_some() || device.remembered().await.iter().any(|(h, _)| *h == hash) {
                return false;
            }
        }
        true
    }

    /// No faults from here on: every file the log names is complete, every device writes once more so that the
    /// log grows past any floor, and every device syncs every day until well past the wait. Then
    /// every complete file that no device that never skipped refers to, and no device claims, is
    /// deleted, where some device never skipped, but for one only a device that removed itself
    /// remembered ([`World::only_left_behind`]).
    async fn quiet(&mut self, rng: &mut Rng) {
        self.server.behave();
        self.server.set_blobs(true);
        self.server.with(|s| {
            s.max_records = None;
            s.caps.max_blob_bytes = None;
        });
        self.refused_until = None;
        for device in &self.devices {
            device.wire.damage.store(false, Ordering::SeqCst);
            device.wire.race.lock().unwrap().take();
            device.wire.full_once.store(false, Ordering::SeqCst);
            device.wire.meddle.lock().await.take();
            device.wire.rename.lock().await.take();
        }
        // Every held file goes up now, waiting out any backoff, so that what completes later
        // cannot be a file nothing names left undeleted at the end.
        for _ in 0..3 {
            for d in 0..self.devices.len() {
                self.transfer(rng, d, false, true).await;
            }
            self.server.advance(DAY);
        }
        for d in 0..self.devices.len() {
            sqlx::query("INSERT INTO books (title) VALUES ('Persuasion')")
                .execute(&mut self.devices[d].conn)
                .await
                .unwrap();
        }
        // Ids appended plainly are claimed at the head once their envelopes are answered; until
        // the log grows past that claim every retirement through it is void, so the days below
        // begin once none is left to claim.
        for _ in 0..10 {
            let mut left = 0;
            for d in 0..self.devices.len() {
                assert!(self.sync(rng, d, false).await, "a quiet sync failed");
                let n: i64 = sqlx::query_scalar("SELECT count(*) FROM fongo_client_unclaimed")
                    .fetch_one(&mut self.devices[d].conn)
                    .await
                    .unwrap();
                left += n;
            }
            if left == 0 {
                break;
            }
        }
        let wait = self.server.with(|s| s.caps.blob_wait_days.unwrap_or(7)) as u64;
        for day in 0..wait + 4 {
            // A claim at the head voids every retirement through it, so the log grows each day.
            let d = day as usize % self.devices.len();
            sqlx::query("UPDATE books SET title = 'Emma' WHERE id = (SELECT max(id) FROM books)")
                .execute(&mut self.devices[d].conn)
                .await
                .unwrap();
            for _ in 0..2 {
                for d in 0..self.devices.len() {
                    assert!(self.sync(rng, d, false).await, "a quiet sync failed");
                }
            }
            for d in 0..self.devices.len() {
                self.transfer(rng, d, false, false).await;
            }
            self.server.advance(DAY);
            self.sweep().await;
        }
        // Only the devices whose state a content passed through record it as a candidate: where
        // all of them skipped an envelope, nothing retires it.
        if self.devices.iter().any(|d| d.skipped_from.is_some()) {
            self.available().await;
            return;
        }
        let complete: Vec<BlobId> = self
            .server
            .files(self.keys.id)
            .complete
            .into_iter()
            .collect();
        let mut expected = Vec::new();
        for id in complete {
            let hash = self.names[&id];
            let mut named = false;
            for device in &mut self.devices {
                if device.skipped_from.is_none() {
                    named |= device
                        .replica
                        .refers(&mut device.conn, &[hash])
                        .await
                        .unwrap()[0];
                }
                let claim = device
                    .replica
                    .files_to_claim(&mut device.conn)
                    .await
                    .unwrap();
                named |= claim.iter().any(|f| f.hash == hash);
            }
            if !named && !self.only_left_behind(id, hash).await {
                expected.push(hash);
            }
        }
        if !expected.is_empty() {
            let mut why = Vec::new();
            for hash in &expected {
                for device in &mut self.devices {
                    let rows: Vec<(Option<i64>, Option<i64>)> = sqlx::query_as(
                        "SELECT sent_at, sent_through FROM fongo_client_retiring WHERE hash = ?",
                    )
                    .bind(&hash.0[..])
                    .fetch_all(&mut device.conn)
                    .await
                    .unwrap();
                    let state: (Option<i64>, i64, i64) = sqlx::query_as(
                        "SELECT skipped, settled_sent, cursor FROM fongo_client_state",
                    )
                    .fetch_one(&mut device.conn)
                    .await
                    .unwrap();
                    let unclaimed: Vec<(Vec<u8>, i64)> =
                        sqlx::query_as("SELECT id, added FROM fongo_client_unclaimed")
                            .fetch_all(&mut device.conn)
                            .await
                            .unwrap();
                    let held = device
                        .replica
                        .files_to_claim(&mut device.conn)
                        .await
                        .unwrap();
                    why.push(format!(
                        "{hash:?}: candidate {rows:?}, state {state:?}, unclaimed {}, held {held:?}",
                        unclaimed.len()
                    ));
                }
                let id = self.keys.file_name_key().blob_id(hash);
                let files = self.server.files(self.keys.id);
                why.push(format!(
                    "server: claimed at {}, floor {}, kept {:?}, settled {:?}, head {}, now {}",
                    files.claimed_at(&id),
                    files.floor,
                    files.retirements.get(&id),
                    files.settled.values().collect::<Vec<_>>(),
                    self.server.log(self.keys.id).len(),
                    self.server.time(),
                ));
            }
            panic!(
                "complete files nothing names were never deleted:\n{}",
                why.join("\n")
            );
        }
        self.available().await;
    }
}

/// `FONGO_FILES_CASES` seeds from `FONGO_FILES_SEED` (8 from 1 by default), each of
/// `FONGO_FILES_STEPS` random steps (300 by default) and a quiet end. The databases read their
/// clock and random bytes from the seed, so a case runs alike each time. A device may be removed
/// by another along the way; it takes no more steps and what it holds protects nothing, and the
/// quiet end then deletes what only it held back.
#[tokio::test]
async fn no_file_a_device_or_the_log_names_is_deleted_and_every_file_nothing_names_is() {
    let first = env("FONGO_FILES_SEED", 1);
    let steps = env("FONGO_FILES_STEPS", 300);
    let mut total = Tally::default();
    for seed in first..first + env("FONGO_FILES_CASES", 8) {
        let world = schedule(seed, steps).await;
        let tally = &world.tally;
        println!("seed {seed}: {tally:?}");
        total.steps += tally.steps;
        total.syncs += tally.syncs;
        total.failed += tally.failed;
        total.deleted += tally.deleted;
        total.skips += tally.skips;
        total.plain += tally.plain;
        total.claims_refused += tally.claims_refused;
        total.retired += world.server.files(world.keys.id).retired.len();
        total.early += tally.early;
        total.transfers += tally.transfers;
        total.done += tally.done;
        total.away += tally.away;
        total.fetched += tally.fetched;
        total.evicted += tally.evicted;
        total.stalled += tally.stalled;
        total.removed += tally.removed;
        total.left += tally.left;
        total.unsent += tally.unsent;
        total.refused_named += tally.refused_named;
        total.renamed += tally.renamed;
        total.looked_missing += tally.looked_missing;
        total.looking_away += tally.looking_away;
    }
    println!("all: {total:?}");
    assert!(total.deleted > 0, "the schedules deleted nothing");
    assert!(
        total.away > 0,
        "no store answered that it could not serve a file now"
    );
    assert!(total.removed > 0, "the schedules removed no device");
    assert!(total.left > 0, "no device removed itself");
    assert!(total.unsent > 0, "no content was found unsent");
    assert!(
        total.refused_named > 0,
        "no upload set aside as too large was found while its device was due to ask about it"
    );
}

/// Seed 49 of the schedules above: a content named anew during an upload run whose query then
/// failed, so its time moved forward without the look asking about it.
#[tokio::test]
async fn the_schedule_of_seed_49_holds() {
    let world = schedule(49, 300).await;
    assert!(
        world.tally.renamed > 0,
        "nothing was named anew during a run"
    );
}

/// Seed 120 of the schedules above: a device writes a reference without its bytes, which only a
/// device that had left ever held, where no row named them.
#[tokio::test]
async fn the_schedule_of_seed_120_holds() {
    let world = schedule(120, 300).await;
    assert!(
        world.bare.contains(&content(2).hash),
        "nothing named the content without its bytes"
    );
}

/// Seed 161 of the schedules above: a device leaves just after uploading a file that no other
/// device's rows ever showed, though an envelope named it.
#[tokio::test]
async fn the_schedule_of_seed_161_holds() {
    let world = schedule(161, 300).await;
    assert!(world.tally.left > 0, "no device removed itself");
}

/// One schedule of `steps` random steps from `seed`, and its quiet end.
async fn schedule(seed: u64, steps: u64) -> World {
    let mut rng = Rng::new(seed);
    let mut world = World::new(seed).await;
    world.server.with(|s| {
        s.caps.blobs = true;
        s.caps.device_removal = true;
        s.caps.max_query_ids = Some(1 + (seed % 3) as u32);
        s.caps.blob_wait_days = Some(1 + (seed % 2) as u32);
        s.caps.max_page_batches = Some(1 + (seed % 4) as u32);
        s.store_again = seed.is_multiple_of(5);
        if seed.is_multiple_of(3) {
            s.max_records = Some(6);
        }
    });
    world.skips = seed % 3 == 2;
    for _ in 0..steps {
        world.step(&mut rng, true).await;
    }
    world.tally.early = world.tally.deleted;
    world.quiet(&mut rng).await;
    world
}

impl Device {
    /// Checks every file the store took since the last check: its bytes are what its reference
    /// names, and this device fetches the content automatically or asked for it.
    async fn check_accepts(&mut self, d: usize) {
        let taken: Vec<(FileRef, Vec<u8>)> =
            self.store.with(|s| s.accepted[self.checked..].to_vec());
        self.checked += taken.len();
        for (file, bytes) in taken {
            assert_eq!(
                FileRef::of(&bytes),
                file,
                "device {d} accepted bytes it did not verify"
            );
            let mode = self
                .replica
                .fetch_of(&mut self.conn, &[file.hash])
                .await
                .unwrap()[0];
            assert!(
                mode == Some(Fetch::Automatic) || self.asked.contains(&file.hash),
                "device {d} accepted an on-demand file it did not ask for"
            );
        }
        assert_eq!(self.store.with(|s| s.shared_writes), 0);
    }

    /// The contents an upload run at `now` is due to ask the server about, each with when it last
    /// did: not asked about for a day, and queued for no upload; none before the tables exist.
    async fn due_to_look(&mut self, now: u64) -> Vec<(FileRef, i64)> {
        let made: Option<i64> = sqlx::query_scalar(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'fongo_client_named'",
        )
        .fetch_optional(&mut self.conn)
        .await
        .unwrap();
        if made.is_none() {
            return Vec::new();
        }
        let rows: Vec<(Vec<u8>, i64, i64)> = sqlx::query_as(
            "SELECT hash, size, checked_at FROM fongo_client_named n WHERE checked_at <= ?
               AND NOT EXISTS (SELECT 1 FROM fongo_client_uploads u
                                WHERE u.hash = n.hash AND u.size = n.size)",
        )
        .bind(now.saturating_sub(DAY) as i64)
        .fetch_all(&mut self.conn)
        .await
        .unwrap();
        rows.into_iter()
            .map(|(hash, size, at)| {
                let file = FileRef {
                    hash: ContentHash(hash.try_into().unwrap()),
                    size: size as u64,
                };
                (file, at)
            })
            .collect()
    }

    /// The contents the device's state refers to, as its tables keep them, each with when the
    /// server was last asked about it.
    async fn named(&mut self) -> Vec<(FileRef, i64)> {
        let rows: Vec<(Vec<u8>, i64, i64)> =
            sqlx::query_as("SELECT hash, size, checked_at FROM fongo_client_named")
                .fetch_all(&mut self.conn)
                .await
                .unwrap();
        rows.into_iter()
            .map(|(hash, size, at)| {
                let file = FileRef {
                    hash: ContentHash(hash.try_into().unwrap()),
                    size: size as u64,
                };
                (file, at)
            })
            .collect()
    }

    /// The contents this device queues to upload, but those only its look at the contents its
    /// state refers to queued, which it forgets once it no longer holds them or no longer refers
    /// to them; none before its first sync made the queue.
    async fn queued_uploads(&mut self) -> BTreeSet<u64> {
        let made: Option<i64> = sqlx::query_scalar(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'fongo_client_uploads'",
        )
        .fetch_optional(&mut self.conn)
        .await
        .unwrap();
        if made.is_none() {
            return BTreeSet::new();
        }
        let hashes: Vec<Vec<u8>> =
            sqlx::query_scalar("SELECT hash FROM fongo_client_uploads WHERE heal = 0")
                .fetch_all(&mut self.conn)
                .await
                .unwrap();
        (0..8)
            .filter(|&k| hashes.iter().any(|h| h[..] == content(k).hash.0[..]))
            .collect()
    }

    /// The device's uploads set aside until after `now`, with their tries, when they are due,
    /// refusal and when they were added, and how the state's references were last walked; nothing
    /// before its first sync.
    async fn set_aside(&mut self, now: u64) -> SetAside {
        let made: Option<i64> = sqlx::query_scalar(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'fongo_client_uploads'",
        )
        .fetch_optional(&mut self.conn)
        .await
        .unwrap();
        if made.is_none() {
            return (Vec::new(), None);
        }
        let walk: Option<(Option<Vec<u8>>, bool)> =
            sqlx::query_as("SELECT fetch_digest, rescan FROM fongo_client_state")
                .fetch_optional(&mut self.conn)
                .await
                .unwrap();
        let Some(walk) = walk else {
            return (Vec::new(), None);
        };
        let rows: Vec<QueuedRow> = sqlx::query_as(
            "SELECT hash, size, tries, retry_at, refusal, added FROM fongo_client_uploads
              WHERE retry_at > ? AND refusal IS NOT 5",
        )
        .bind(now as i64)
        .fetch_all(&mut self.conn)
        .await
        .unwrap();
        let rows = rows
            .into_iter()
            .map(|(hash, size, tries, retry_at, refusal, added)| {
                let file = FileRef {
                    hash: ContentHash(hash.try_into().unwrap()),
                    size: size as u64,
                };
                (file, (tries, retry_at, refusal, added))
            })
            .collect();
        (rows, Some(walk))
    }

    async fn run(&mut self, sql: &str, value: Option<FileRef>) {
        sqlx::query(AssertSqlSafe(sql))
            .bind(value.map(|f| f.encode()))
            .execute(&mut self.conn)
            .await
            .unwrap();
    }

    async fn cursor(&mut self) -> u64 {
        let library = self.library();
        fongo_sync_client::cursor(&mut self.conn, library)
            .await
            .unwrap()
    }
}

/// A library of three devices on a server that offers files and takes `max_ids` ids per list.
async fn library(max_ids: Option<u32>, seed: u64) -> World {
    let world = World::new(seed).await;
    world.server.with(|s| {
        s.caps.blobs = true;
        s.caps.device_removal = true;
        s.caps.max_query_ids = max_ids;
        s.caps.blob_wait_days = Some(1);
    });
    world
}

/// Each envelope that sets references to files is appended with their ids, claimed at its
/// position, and no envelope names more ids than the server takes in one list.
#[tokio::test]
async fn each_envelope_claims_the_files_it_sets_and_is_cut_at_the_servers_limit() {
    let mut w = library(Some(2), 1001).await;
    let server = w.server.clone();
    let a = &mut w.devices[0];
    for k in 0..5 {
        a.run(
            "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?)",
            Some(content(k)),
        )
        .await;
    }
    let report = a.sync(&server).await.unwrap();
    assert_eq!((report.files.claimed, report.files.plain), (5, 0));
    assert_eq!(
        server.count(
            Method::Post,
            &format!("/v1/libraries/{}/batches/claiming", w.keys.id.to_hex())
        ),
        3
    );
    let files = server.files(w.keys.id);
    let key = w.keys.file_name_key();
    for (seq, changes) in envelopes(&server, &w.keys).iter().enumerate() {
        let ids: BTreeSet<BlobId> = changes
            .iter()
            .filter_map(|c| reference(&c.value))
            .map(|f| key.blob_id(&f.hash))
            .collect();
        assert!(ids.len() <= 2);
        for id in ids {
            assert_eq!(files.claims[&id].0, seq as u64 + 1);
        }
    }
}

/// An envelope appended without its claims, because the server did not offer files or had no
/// room for them, keeps its rows moving; its ids are claimed before the device next reports
/// that it has settled, and no report comes while that claim is refused.
#[tokio::test]
async fn files_appended_without_their_claims_are_claimed_before_the_next_settled_report() {
    let mut w = library(None, 1002).await;
    let server = w.server.clone();
    let id = |k| w.keys.file_name_key().blob_id(&content(k).hash);
    let (one, two) = (id(1), id(2));
    server.set_blobs(false);
    let a = &mut w.devices[0];
    a.run(
        "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?)",
        Some(content(1)),
    )
    .await;
    let report = a.sync(&server).await.unwrap();
    assert_eq!((report.files.plain, report.files.settled), (1, None));
    server.set_blobs(true);
    server.with(|s| s.max_records = Some(0));
    a.run(
        "INSERT INTO books (title, cover) VALUES ('Persuasion', ?)",
        Some(content(2)),
    )
    .await;
    let report = a.sync(&server).await.unwrap();
    assert_eq!(report.files.claims_refused, Some(ErrorCode::LibraryFull));
    assert_eq!(report.files.plain, 1);
    assert_eq!(report.files.refused, Some(ErrorCode::LibraryFull));
    assert_eq!(report.files.settled, None);
    assert_eq!(server.log(w.keys.id).len(), 2, "the rows were appended");
    server.with(|s| s.max_records = None);
    let report = a.sync(&server).await.unwrap();
    assert_eq!(report.files.settled, Some(2));
    let files = server.files(w.keys.id);
    assert_eq!((files.claims[&one].0, files.claims[&two].0), (2, 2));
}

/// A device retires a content only through the last envelope its state includes, never while an
/// envelope of its own is unanswered or lies in the log past its cursor, and never again once it
/// has skipped an envelope.
#[tokio::test]
async fn a_device_retires_only_through_its_cursor_and_never_once_it_skipped() {
    let mut w = library(None, 1003).await;
    let server = w.server.clone();
    let key = w.keys.file_name_key();
    let (one, two) = (key.blob_id(&content(1).hash), key.blob_id(&content(2).hash));
    let other = w.devices[1].credentials.device().clone();
    let a = &mut w.devices[0];
    a.run(
        "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?)",
        Some(content(1)),
    )
    .await;
    a.run(
        "INSERT INTO books (title, cover) VALUES ('Persuasion', ?)",
        Some(content(2)),
    )
    .await;
    a.sync(&server).await.unwrap();
    server.complete_directly(w.keys.id, one);
    server.complete_directly(w.keys.id, two);

    // Unanswered, the append may have landed anywhere: nothing is retired.
    a.run(
        "UPDATE books SET cover = NULL WHERE title = 'Middlemarch'",
        None,
    )
    .await;
    server.lose_if(|r| r.target.ends_with("/batches/claiming") || r.target.ends_with("/batches"));
    assert!(matches!(a.sync(&server).await, Err(Error::Transport(_))));
    server.behave();
    assert!(server.files(w.keys.id).retired.is_empty());
    let report = a.sync(&server).await.unwrap();
    assert_eq!(report.files.retired, 1);
    let cursor = a.cursor().await;
    let retired = server.files(w.keys.id).retired;
    assert_eq!((retired[0].0, retired[0].1.through), (one, cursor));

    // A later version's envelope stops the pull; this device's own append lands past it.
    let newer = support::seal_as(
        fongo_sync_client::protocol::ENVELOPE_FORMAT + 1,
        &fongo_sync_client::protocol::encode_batch(&[]),
        &w.keys,
        0,
        &other,
        [7; 24],
    );
    server.inject(w.keys.id, newer);
    a.run(
        "UPDATE books SET cover = NULL WHERE title = 'Persuasion'",
        None,
    )
    .await;
    let report = a.sync(&server).await.unwrap();
    let stop = report
        .newer
        .expect("the pull stops at the later version's envelope");
    assert_eq!((report.files.retired, report.files.skipped), (0, false));
    server.advance(2 * DAY);
    assert_eq!(a.sync(&server).await.unwrap().files.retired, 0);

    // Stepping past it skips it: the device never retires again.
    let library = a.library();
    fongo_sync_client::step_past(&mut a.conn, library, stop.seq, stop.digest)
        .await
        .unwrap();
    let report = a.sync(&server).await.unwrap();
    assert!(report.files.skipped);
    server.advance(2 * DAY);
    let report = a.sync(&server).await.unwrap();
    assert_eq!((report.files.retired, report.files.skipped), (0, true));
    assert_eq!(server.files(w.keys.id).retired.len(), 1);
}

/// A change the application collects on another connection while a sync runs is pending: the
/// sync neither reports that it has settled nor retires the file that change stopped naming,
/// though its state no longer refers to it; the next sync sends the change and then retires.
#[tokio::test]
async fn a_change_collected_during_a_sync_keeps_it_from_settling_and_retiring() {
    let mut w = library(None, 1004).await;
    let server = w.server.clone();
    let one = w.keys.file_name_key().blob_id(&content(1).hash);
    let a = &mut w.devices[0];
    a.run(
        "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?)",
        Some(content(1)),
    )
    .await;
    a.sync(&server).await.unwrap();
    server.complete_directly(w.keys.id, one);
    // An envelope this sync appends plainly leaves an id to claim, once everything is sent and
    // before the sync reads its state.
    a.wire.full_once.store(true, Ordering::SeqCst);
    a.run(
        "INSERT INTO books (title, cover) VALUES ('Persuasion', ?)",
        Some(content(2)),
    )
    .await;
    let conn = SqliteConnectOptions::new()
        .filename(&a.path)
        .foreign_keys(true)
        .connect()
        .await
        .unwrap();
    *a.wire.meddle.lock().await = Some(Meddle {
        conn,
        replica: Replica::new(registry(a.version)),
        library: a.library(),
        now: server.time(),
    });
    let settled = server.files(w.keys.id).settled.clone();
    let report = a.sync(&server).await.unwrap();
    assert!(a.wire.meddle.lock().await.is_none(), "the claim was made");
    assert_eq!(report.files.plain, 1);
    assert_eq!((report.files.settled, report.files.retired), (None, 0));
    assert_eq!(server.files(w.keys.id).settled, settled);
    let report = a.sync(&server).await.unwrap();
    assert_eq!(report.files.retired, 1);
    let cursor = a.cursor().await;
    assert_eq!(report.files.settled, Some(cursor));
    let retired = server.files(w.keys.id).retired;
    assert_eq!((retired[0].0, retired[0].1.through), (one, cursor));
}

/// What runs on other connections once the server has handled a claim and before its answer.
struct Race {
    other: SqliteConnection,
    other_replica: Replica,
    other_credentials: Credentials,
    second: SqliteConnection,
    second_replica: Replica,
    credentials: Credentials,
}

/// Carries a device's requests; once the server has handled its claim, and before the answer
/// arrives, another device syncs and retires, and a second sync on this device's database sends
/// an envelope naming the claimed file again, plainly.
struct RaceWire {
    server: Arc<Server>,
    race: tokio::sync::Mutex<Option<Race>>,
}

impl Transport for RaceWire {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        let claim = request.target.ends_with("/blobs/claim");
        let response = self.server.send(request).await?;
        if claim && let Some(mut r) = self.race.lock().await.take() {
            let server = self.server.clone();
            let clock = || server.time();
            sqlx::query("INSERT INTO books (title) VALUES ('Emma')")
                .execute(&mut r.other)
                .await
                .unwrap();
            sync(
                &mut r.other,
                &r.other_replica,
                &*server,
                &r.other_credentials,
                clock,
            )
            .await
            .unwrap();
            for (title, k) in [("Persuasion", 1), ("Mansfield Park", 2)] {
                sqlx::query("INSERT INTO books (title, cover) VALUES (?, ?)")
                    .bind(title)
                    .bind(content(k).encode())
                    .execute(&mut r.second)
                    .await
                    .unwrap();
            }
            let report = sync(
                &mut r.second,
                &r.second_replica,
                &*server,
                &r.credentials,
                clock,
            )
            .await
            .unwrap();
            assert_eq!(report.files.plain, 1, "the racing envelope went plainly");
        }
        Ok(response)
    }
}

async fn connect(path: &std::path::Path) -> SqliteConnection {
    SqliteConnectOptions::new()
        .filename(path)
        .foreign_keys(true)
        .connect()
        .await
        .unwrap()
}

/// An id recorded to claim while a claim of the same id is under way stays recorded: the claim
/// was made before the envelope that names it again was appended.
#[tokio::test]
async fn an_id_added_to_claim_while_it_is_being_claimed_is_claimed_again() {
    let mut w = library(None, 1100).await;
    let server = w.server.clone();
    let x = w.keys.file_name_key().blob_id(&content(1).hash);
    server.set_blobs(false);
    w.devices[0]
        .run(
            "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?)",
            Some(content(1)),
        )
        .await;
    assert_eq!(w.devices[0].sync(&server).await.unwrap().files.plain, 1);
    server.set_blobs(true);
    server.complete_directly(w.keys.id, x);
    w.devices[1].sync(&server).await.unwrap();
    // The device replaces X, and its claim of X fails, so X stays to claim.
    w.devices[0]
        .run("UPDATE books SET cover = NULL", None)
        .await;
    server.fail_if(|r| r.target.ends_with("/blobs/claim"));
    let _ = w.devices[0].sync(&server).await;
    server.behave();
    assert_eq!(server.log(w.keys.id).len(), 2);
    server.with(|s| s.max_records = Some(1));
    let race = Race {
        other: connect(&w.devices[1].path).await,
        other_replica: Replica::new(registry(1)),
        other_credentials: w.devices[1].credentials.clone(),
        second: connect(&w.devices[0].path).await,
        second_replica: Replica::new(registry(1)),
        credentials: w.devices[0].credentials.clone(),
    };
    let wire = RaceWire {
        server: server.clone(),
        race: tokio::sync::Mutex::new(Some(race)),
    };
    let a = &mut w.devices[0];
    let clock = || server.time();
    sync(&mut a.conn, &a.replica, &wire, &a.credentials, clock)
        .await
        .unwrap();
    assert!(wire.race.lock().await.is_none(), "the race ran");
    let plain_at = server.log(w.keys.id).len() as u64;
    server.with(|s| s.max_records = None);
    for _ in 0..4 {
        for d in 0..3 {
            w.devices[d].sync(&server).await.unwrap();
        }
        server.advance(DAY);
        server.sweep(w.keys.id);
    }
    let files = server.files(w.keys.id);
    assert!(
        files.claimed_at(&x) >= plain_at,
        "X, appended plainly at {plain_at}, was claimed only at {}",
        files.claimed_at(&x)
    );
    assert!(files.deleted.iter().all(|d| d.id != x), "X was deleted");
}

/// A failure while claiming, settling or retiring does not fail a sync whose rows went through:
/// it is reported, and the next sync settles.
#[tokio::test]
async fn a_failure_after_the_rows_went_through_is_reported_and_tried_again() {
    let mut w = library(None, 1005).await;
    let server = w.server.clone();
    let a = &mut w.devices[0];
    a.run(
        "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?)",
        Some(content(1)),
    )
    .await;
    server.fail_if(|r| r.target.ends_with("/settled"));
    let report = a.sync(&server).await.unwrap();
    server.behave();
    assert_eq!(server.log(w.keys.id).len(), 1);
    assert!(report.files.failed.is_some(), "{report:?}");
    assert_eq!(report.files.settled, None);
    let report = a.sync(&server).await.unwrap();
    assert_eq!((report.files.failed, report.files.settled), (None, Some(1)));
}

/// The requests the server answered since the first `from`, by the last part of their path.
fn asked(server: &Server, from: usize) -> Vec<String> {
    server.with(|s| {
        s.requests[from..]
            .iter()
            .map(|(_, target)| {
                let path = target.split('?').next().unwrap();
                path.rsplit('/').next().unwrap().to_owned()
            })
            .collect()
    })
}

/// A settled report lets the server delete files, so a device that knows of none in the library
/// does not send one with each sync that moved rows.
#[tokio::test]
async fn a_library_without_files_is_synced_without_settled_reports() {
    let mut w = library(None, 1030).await;
    let server = w.server.clone();
    let [a, b, ..] = &mut w.devices[..] else {
        unreachable!()
    };
    let sent = |from| asked(&server, from);
    let mark = || server.with(|s| s.requests.len());

    a.run("INSERT INTO books (title) VALUES ('Emma')", None)
        .await;
    let from = mark();
    a.sync(&server).await.unwrap();
    assert_eq!(sent(from), ["capabilities", "batches", "batches"]);

    b.run("INSERT INTO books (title) VALUES ('Persuasion')", None)
        .await;
    let from = mark();
    let report = b.sync(&server).await.unwrap();
    assert!(report.received > 0 && report.sent > 0, "{report:?}");
    assert_eq!(
        sent(from),
        ["capabilities", "batches", "devices", "batches"]
    );

    let from = mark();
    assert!(a.sync(&server).await.unwrap().received > 0);
    assert_eq!(sent(from), ["capabilities", "batches", "devices"]);

    let from = mark();
    a.sync(&server).await.unwrap();
    assert_eq!(sent(from), ["capabilities", "batches"]);
    let made: i64 =
        sqlx::query_scalar("SELECT count(*) FROM sqlite_master WHERE name = 'fongo_client_unsent'")
            .fetch_one(&mut a.conn)
            .await
            .unwrap();
    assert_eq!(made, 0, "the table comes with the first file");
}

/// Once a file is named, the devices that sent and received it report, and go on reporting until
/// it is replaced, retired and deleted, however long the library had none before.
#[tokio::test]
async fn a_librarys_first_file_is_reported_past_by_every_device_until_it_is_deleted() {
    let mut w = library(None, 1031).await;
    let server = w.server.clone();
    let id = w.keys.id;
    let blob = w.keys.file_name_key().blob_id(&content(1).hash);
    for title in ["Emma", "Persuasion"] {
        let sql = format!("INSERT INTO books (title) VALUES ('{title}')");
        w.devices[0].run(&sql, None).await;
        for d in &mut w.devices {
            assert_eq!(d.sync(&server).await.unwrap().files.settled, None);
        }
    }
    let head = |server: &Server| server.log(id).len() as u64;

    w.devices[0]
        .run("UPDATE books SET cover = ? WHERE id = 1", Some(content(1)))
        .await;
    server.complete_directly(id, blob);
    for d in &mut w.devices {
        let report = d.sync(&server).await.unwrap();
        assert_eq!(report.files.settled, Some(head(&server)));
    }
    // A change that names no file still moves the position the others wait for.
    w.devices[1]
        .run("INSERT INTO books (title) VALUES ('Middlemarch')", None)
        .await;
    w.devices[1].sync(&server).await.unwrap();
    for d in &mut w.devices {
        d.sync(&server).await.unwrap();
        let me = d.credentials.device_id();
        assert_eq!(server.files(id).settled.get(&me), Some(&head(&server)));
    }

    w.devices[0]
        .run("UPDATE books SET cover = NULL WHERE id = 1", None)
        .await;
    for _ in 0..2 {
        for d in &mut w.devices {
            d.sync(&server).await.unwrap();
        }
    }
    let files = server.files(id);
    assert!(files.retired.iter().any(|(retired, _)| *retired == blob));
    server.advance(DAY + 1);
    assert_eq!(server.sweep(id).len(), 1);
}

/// A file named and given up while a device was away leaves nothing in the state it reaches in
/// one apply, and still waits for that device: having read an envelope that names it, the device
/// reports.
#[tokio::test]
async fn a_file_come_and_gone_while_a_device_was_away_is_reported_past_when_it_returns() {
    let mut w = library(None, 1032).await;
    let server = w.server.clone();
    let id = w.keys.id;
    let blob = w.keys.file_name_key().blob_id(&content(1).hash);
    w.devices[0]
        .run(
            "INSERT INTO books (title, cover) VALUES ('Emma', ?)",
            Some(content(1)),
        )
        .await;
    server.complete_directly(id, blob);
    w.devices[0].sync(&server).await.unwrap();
    w.devices[0]
        .run("UPDATE books SET cover = NULL", None)
        .await;
    for _ in 0..2 {
        w.devices[0].sync(&server).await.unwrap();
    }
    assert_eq!(server.files(id).retired.len(), 1);
    server.advance(DAY + 1);
    assert!(server.sweep(id).is_empty(), "two devices have not reported");
    for d in &mut w.devices[1..] {
        let report = d.sync(&server).await.unwrap();
        assert!(d.shown().await.is_empty());
        assert_eq!(report.files.settled, Some(2));
    }
    assert_eq!(server.sweep(id).len(), 1);
}

/// The report a device owes over a file that came and went while it was away outlives the sync
/// that read of the file: where it was lost, or that sync ended before it, the next sync sends
/// it though it reads nothing new, and so does every sync after that moves the position. In a
/// library nobody writes to, the server would otherwise keep the file for good.
#[tokio::test]
async fn a_report_lost_over_a_file_come_and_gone_is_sent_by_the_next_sync() {
    for (seed, ends_before) in [(1036, false), (1037, true)] {
        let mut w = library(None, seed).await;
        let server = w.server.clone();
        let id = w.keys.id;
        let blob = w.keys.file_name_key().blob_id(&content(1).hash);
        w.devices[0]
            .run(
                "INSERT INTO books (title, cover) VALUES ('Emma', ?)",
                Some(content(1)),
            )
            .await;
        server.complete_directly(id, blob);
        w.devices[0].sync(&server).await.unwrap();
        w.devices[0]
            .run("UPDATE books SET cover = NULL", None)
            .await;
        for _ in 0..2 {
            w.devices[0].sync(&server).await.unwrap();
        }
        assert_eq!(server.files(id).retired.len(), 1);

        let back = &mut w.devices[1];
        let me = back.credentials.device_id();
        if ends_before {
            // The cursor is stored past what was read, and then the sync's own append fails.
            back.run("INSERT INTO books (title) VALUES ('Persuasion')", None)
                .await;
            server.fail_if(|r| r.method == Method::Post);
            back.sync(&server).await.unwrap_err();
        } else {
            server.fail_if(|r| r.target.ends_with("/settled"));
            let report = back.sync(&server).await.unwrap();
            assert!(report.files.failed.is_some(), "{report:?}");
        }
        server.behave();
        assert_eq!(back.cursor().await, 2);
        assert_eq!(server.files(id).settled.get(&me), None);
        back.sync(&server).await.unwrap();
        let head = server.log(id).len() as u64;
        assert_eq!(
            server.files(id).settled.get(&me),
            Some(&head),
            "the lost report was not sent, ended before it: {ends_before}"
        );

        // It is sent once, and again once the position moves.
        assert_eq!(back.sync(&server).await.unwrap().files.settled, None);
        w.devices[2].sync(&server).await.unwrap();
        server.advance(DAY + 1);
        assert_eq!(server.sweep(id).len(), 1);
        w.devices[0]
            .run("INSERT INTO books (title) VALUES ('Middlemarch')", None)
            .await;
        w.devices[0].sync(&server).await.unwrap();
        let report = w.devices[1].sync(&server).await.unwrap();
        assert_eq!(report.files.settled, Some(server.log(id).len() as u64));
    }
}

/// A file only a field this version does not declare names is kept as unknown data, which counts:
/// the device reports past the envelope that names it, and past those that follow.
#[tokio::test]
async fn a_file_named_by_a_field_unknown_here_is_reported_past() {
    let mut w = library(None, 1033).await;
    let server = w.server.clone();
    let versions: Vec<u8> = w.devices.iter().map(|d| d.version).collect();
    let newer = versions.iter().position(|v| *v >= 2).expect("a newer one");
    let older = versions.iter().position(|v| *v == 1).expect("an older one");
    w.devices[newer]
        .run(
            "INSERT INTO books (title, back) VALUES ('Emma', ?)",
            Some(content(1)),
        )
        .await;
    w.devices[newer].sync(&server).await.unwrap();
    let report = w.devices[older].sync(&server).await.unwrap();
    assert_eq!(report.files.settled, Some(1));
    w.devices[newer]
        .run("INSERT INTO books (title) VALUES ('Persuasion')", None)
        .await;
    w.devices[newer].sync(&server).await.unwrap();
    let report = w.devices[older].sync(&server).await.unwrap();
    assert_eq!(report.files.settled, Some(2));
}

/// A device cannot know of every file the server may hold back for it, such as one uploaded and
/// given up before any envelope named it, so one that knows of none still reports now and then.
#[tokio::test]
async fn a_device_that_knows_of_no_file_reports_once_the_log_has_grown_by_a_hundred() {
    let mut w = library(None, 1034).await;
    let server = w.server.clone();
    let [a, b, ..] = &mut w.devices[..] else {
        unreachable!()
    };
    let mut reported = Vec::new();
    for n in 0..205 {
        a.run(
            &format!("INSERT INTO books (title) VALUES ('Volume {n}')"),
            None,
        )
        .await;
        reported.extend(a.sync(&server).await.unwrap().files.settled);
    }
    assert_eq!(reported, [100, 200]);
    assert_eq!(b.sync(&server).await.unwrap().files.settled, Some(205));
}

/// A value a migration wrote is kept as the device's own and sent in no envelope, but its file is
/// claimed and queued to upload. Where the application gives it up before the upload is done, the
/// device retires it once it is, and the server waits for every other device, none of which can
/// know of the file. In a library nobody writes to, each reports a week after it left a report
/// out, once, and the server deletes the file.
#[tokio::test]
async fn a_file_given_up_that_no_envelope_named_is_deleted_in_a_quiet_library() {
    let mut w = library(None, 1038).await;
    let server = w.server.clone();
    let id = w.keys.id;
    let blob = w.keys.file_name_key().blob_id(&content(1).hash);
    w.devices[0]
        .run("INSERT INTO books (title) VALUES ('Emma')", None)
        .await;
    for d in &mut w.devices {
        d.sync(&server).await.unwrap();
    }
    let a = &mut w.devices[0];
    a.store.put(&content_bytes(1));
    a.replica.suspend(&mut a.conn).await.unwrap();
    a.run("UPDATE books SET cover = ?", Some(content(1))).await;
    let resumed = a
        .replica
        .resume_reported(&mut a.conn, Resume::Baseline)
        .await
        .unwrap();
    note_files(&mut a.conn, id, &resumed.files, server.time())
        .await
        .unwrap();
    assert_eq!(a.sync(&server).await.unwrap().files.claimed, 1);
    a.run("UPDATE books SET cover = NULL", None).await;
    a.sync(&server).await.unwrap();
    let sent = upload(
        &mut a.conn,
        &a.replica,
        &a.wire,
        &a.credentials,
        &a.store,
        || server.time(),
        9,
    )
    .await
    .unwrap();
    assert_eq!(sent.done, 1);
    for d in &mut w.devices {
        d.sync(&server).await.unwrap();
    }
    let named = envelopes(&server, &w.keys)
        .concat()
        .iter()
        .any(|c| reference(&c.value).is_some());
    assert!(!named, "no envelope names the file");
    assert!(server.files(id).is_complete(&blob));
    assert_eq!(server.files(id).retired.len(), 1);

    // The wait has passed, and two devices have not reported.
    server.advance(6 * DAY);
    for d in &mut w.devices {
        assert_eq!(d.sync(&server).await.unwrap().files.settled, None);
    }
    assert!(server.sweep(id).is_empty());
    server.advance(DAY);
    for d in &mut w.devices[1..] {
        assert_eq!(
            d.sync(&server).await.unwrap().files.settled,
            Some(2),
            "a week on, the server still waits for this device"
        );
    }
    assert_eq!(server.sweep(id).len(), 1);

    // Nothing is owed until the position moves, and then not for another week.
    server.advance(30 * DAY);
    for d in &mut w.devices[1..] {
        assert_eq!(d.sync(&server).await.unwrap().files.settled, None);
    }
    w.devices[1]
        .run("INSERT INTO books (title) VALUES ('Persuasion')", None)
        .await;
    for (days, settled) in [(0, None), (6, None), (1, Some(3)), (30, None)] {
        server.advance(days * DAY);
        let report = w.devices[1].sync(&server).await.unwrap();
        assert_eq!(report.files.settled, settled, "after {days} more days");
    }
}

/// A file of a value a migration wrote, kept as the device's own and sent in no envelope, that the
/// application gives up only once it is uploaded, whether it clears the value, puts another file
/// in its place or deletes the row: only this device can know of it, and retires it, and the
/// server deletes it once every device has reported.
#[tokio::test]
async fn a_file_kept_as_the_devices_own_and_given_up_once_uploaded_is_deleted() {
    for (n, given_up) in [
        "UPDATE books SET cover = NULL",
        "UPDATE books SET cover = ?",
        "DELETE FROM books",
    ]
    .into_iter()
    .enumerate()
    {
        let mut w = library(None, 1040 + n as u64).await;
        let server = w.server.clone();
        let id = w.keys.id;
        let blob = w.keys.file_name_key().blob_id(&content(1).hash);
        w.devices[0]
            .run("INSERT INTO books (title) VALUES ('Emma')", None)
            .await;
        for d in &mut w.devices {
            d.sync(&server).await.unwrap();
        }
        let a = &mut w.devices[0];
        a.store.put(&content_bytes(1));
        a.replica.suspend(&mut a.conn).await.unwrap();
        a.run("UPDATE books SET cover = ?", Some(content(1))).await;
        let resumed = a
            .replica
            .resume_reported(&mut a.conn, Resume::Baseline)
            .await
            .unwrap();
        note_files(&mut a.conn, id, &resumed.files, server.time())
            .await
            .unwrap();
        assert_eq!(a.sync(&server).await.unwrap().files.claimed, 1);
        let sent = upload(
            &mut a.conn,
            &a.replica,
            &a.wire,
            &a.credentials,
            &a.store,
            || server.time(),
            9,
        )
        .await
        .unwrap();
        assert_eq!(sent.done, 1);
        assert!(server.files(id).is_complete(&blob));

        let instead = given_up.contains('?').then(|| content(2));
        a.run(given_up, instead).await;
        // The others report at the latest a week after they first left a report out.
        for _ in 0..9 {
            for d in &mut w.devices {
                d.sync(&server).await.unwrap();
            }
            server.advance(DAY);
            server.sweep(id);
        }
        let named = envelopes(&server, &w.keys)
            .concat()
            .iter()
            .any(|c| reference(&c.value).is_some_and(|f| f.hash == content(1).hash));
        assert!(!named, "{given_up}: no envelope names the file");
        assert!(
            !server.files(id).is_complete(&blob),
            "{given_up}: the server still holds the file"
        );
    }
}

/// What a device remembers of the files no envelope named is its own record alone, which a server
/// whose log was restored to an earlier position does not bear out. So a device that removes itself
/// asks the server for nothing but its removal, and the record stays with it.
#[tokio::test]
async fn a_device_that_removes_itself_retires_nothing_it_only_remembers() {
    let mut w = library(None, 1049).await;
    let server = w.server.clone();
    let id = w.keys.id;
    let blob = w.keys.file_name_key().blob_id(&content(1).hash);
    let a = &mut w.devices[0];
    a.run("INSERT INTO books (title) VALUES ('Emma')", None)
        .await;
    a.sync(&server).await.unwrap();
    a.store.put(&content_bytes(1));
    let set = "UPDATE books SET cover = ?";
    a.write_and_upload(&server, set, Some(content(1))).await;
    let remembered = a.remembered().await;
    assert_eq!(remembered, [(content(1).hash, 1)]);

    let from = server.with(|s| s.requests.len());
    a.leave(&server).await;
    assert_eq!(asked(&server, from), ["capabilities", "remove"]);
    assert!(server.files(id).retired.is_empty());
    assert!(server.files(id).is_complete(&blob));
    assert_eq!(a.remembered().await, remembered);
}

/// A file uploaded before any envelope named it, whose device then leaves the library, is known to
/// no device that stays, whether the value naming it was still waiting to be sent or already given
/// up. It stays on the server however long the others go on reporting: a leak, until the server
/// itself deletes after a grace period what no device ever claimed. The device that leaves does not
/// retire it, since it cannot rule out that the log comes to name the file at a position it judged.
#[tokio::test]
async fn a_file_no_envelope_named_stays_on_the_server_once_its_device_left() {
    for (n, given_up, files_before) in [
        (0, false, false),
        (1, true, false),
        (2, false, true),
        (3, true, true),
    ] {
        let case = format!("given up {given_up}, files before {files_before}");
        let mut w = library(None, 1050 + n).await;
        let server = w.server.clone();
        let id = w.keys.id;
        let blob = w.keys.file_name_key().blob_id(&content(1).hash);
        let first = files_before.then(|| content(2));
        w.devices[0]
            .run("INSERT INTO books (title, cover) VALUES ('Emma', ?)", first)
            .await;
        for d in &mut w.devices {
            d.sync(&server).await.unwrap();
        }
        let a = &mut w.devices[0];
        a.store.put(&content_bytes(1));
        let insert = "INSERT INTO books (title, cover) VALUES ('Persuasion', ?)";
        a.write_and_upload(&server, insert, Some(content(1))).await;
        assert!(server.files(id).is_complete(&blob), "{case}");
        if given_up {
            let clear = "UPDATE books SET cover = NULL WHERE title = 'Persuasion'";
            a.write_and_upload(&server, clear, None).await;
        }
        assert_eq!(a.remembered().await, [(content(1).hash, 1)], "{case}");
        let table: String = sqlx::query_scalar(
            "SELECT group_concat(name || ' ' || type || ' ' || \"notnull\" || ' ' || pk, ', ')
               FROM pragma_table_info('fongo_client_unsent')",
        )
        .fetch_one(&mut a.conn)
        .await
        .unwrap();
        assert_eq!(
            table,
            "library BLOB 1 1, hash BLOB 1 2, through INTEGER 1 0, sent INTEGER 1 0"
        );
        // What it knows outlives a restart.
        a.conn = connect(&a.path).await;
        a.leave(&server).await;
        assert!(server.files(id).retired.is_empty(), "{case}");

        // The others report at the latest a week after they first left a report out.
        for _ in 0..9 {
            for d in &mut w.devices[1..] {
                d.sync(&server).await.unwrap();
            }
            server.advance(DAY);
            server.sweep(id);
        }
        assert!(server.files(id).is_complete(&blob), "{case}");
        assert!(server.files(id).retired.is_empty(), "{case}");
    }
}

/// A file whose reference was given up before any envelope carried it goes with the device that
/// leaves: nothing named it, so it was never queued. A reference another device writes to it
/// afterwards, without putting the bytes into its store first, names a file held nowhere; that
/// device says so, and uploads the file once it has the bytes.
#[tokio::test]
async fn a_reference_written_without_its_bytes_after_their_holder_left_waits_as_not_held() {
    let mut w = library(None, 1059).await;
    let server = w.server.clone();
    let id = w.keys.id;
    let file = content(1);
    let blob = w.keys.file_name_key().blob_id(&file.hash);
    let mut a = w.devices.remove(0);
    a.store.put(&content_bytes(1));
    let insert = "INSERT INTO books (title, cover) VALUES ('Persuasion', ?)";
    a.run(insert, Some(file)).await;
    a.run("UPDATE books SET cover = NULL", None).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await;
    assert!(a.queued_uploads().await.is_empty(), "nothing names it");
    assert!(!server.files(id).is_complete(&blob));
    a.leave(&server).await;

    let b = &mut w.devices[0];
    b.run(insert, Some(file)).await;
    b.sync(&server).await.unwrap();
    b.upload(&server).await;
    let waits = FileStatus::ToUpload {
        refused: Some(FileRefusal::NotHeld),
    };
    assert_eq!(
        file_status(&mut b.conn, id, &[file]).await.unwrap(),
        [waits]
    );
    assert!(!server.files(id).is_complete(&blob));

    b.store.put(&content_bytes(1));
    server.advance(DAY);
    b.upload(&server).await;
    assert!(server.files(id).is_complete(&blob));
}

/// A value that lost to a later one as it arrived names its file in the log alone: no row of a
/// device that reads it ever shows the file. Those devices keep it all the same, so the file is
/// deleted though the only device that ever showed it uploads it and leaves at once.
#[tokio::test]
async fn a_file_named_only_by_a_value_that_lost_is_deleted_though_its_uploader_left() {
    let mut w = library(None, 1058).await;
    let server = w.server.clone();
    let id = w.keys.id;
    let blob = w.keys.file_name_key().blob_id(&content(1).hash);
    w.devices[0]
        .run("INSERT INTO books (title) VALUES ('Emma')", None)
        .await;
    for d in &mut w.devices {
        d.sync(&server).await.unwrap();
    }
    let set = "UPDATE books SET cover = ?";
    let mut a = w.devices.remove(0);
    a.store.put(&content_bytes(1));
    a.run(set, Some(content(1))).await;
    a.sync(&server).await.unwrap();
    let b = &mut w.devices[0];
    b.store.put(&content_bytes(2));
    b.run(set, Some(content(2))).await;
    b.sync(&server).await.unwrap();
    w.devices[1].sync(&server).await.unwrap();
    a.sync(&server).await.unwrap();
    for d in w.devices.iter_mut().chain([&mut a]) {
        assert_eq!(d.shown().await, [content(2)]);
    }
    a.upload(&server).await;
    assert!(server.files(id).is_complete(&blob));
    a.leave(&server).await;
    assert!(server.files(id).retired.is_empty(), "an envelope named it");

    for _ in 0..4 {
        for d in &mut w.devices {
            d.sync(&server).await.unwrap();
            d.upload(&server).await;
        }
        server.advance(DAY);
        server.sweep(id);
    }
    assert!(!server.files(id).is_complete(&blob));
}

/// What a value kept as the device's own, an envelope whose answer was lost or an envelope read
/// since names is not retired by a device that leaves, nor is a file another device named meanwhile,
/// unknown to the one that leaves: it retires nothing.
#[tokio::test]
async fn a_device_that_leaves_retires_no_file_something_else_names() {
    for (n, named_by) in ["kept", "lost answer", "sent", "read", "not read"]
        .into_iter()
        .enumerate()
    {
        let mut w = library(None, 1060 + n as u64).await;
        let server = w.server.clone();
        let id = w.keys.id;
        let blob = w.keys.file_name_key().blob_id(&content(1).hash);
        w.devices[0]
            .run("INSERT INTO books (title) VALUES ('Emma')", None)
            .await;
        for d in &mut w.devices {
            d.sync(&server).await.unwrap();
        }
        let insert = "INSERT INTO books (title, cover) VALUES ('Persuasion', ?)";
        let [a, b, ..] = &mut w.devices[..] else {
            unreachable!()
        };
        a.store.put(&content_bytes(1));
        a.write_and_upload(&server, insert, Some(content(1))).await;
        if named_by == "kept" {
            // A migration's write, kept as the device's own beside the one waiting to be sent.
            a.replica.suspend(&mut a.conn).await.unwrap();
            let set = "UPDATE books SET cover = ? WHERE title = 'Emma'";
            a.run(set, Some(content(1))).await;
            let resumed = a
                .replica
                .resume_reported(&mut a.conn, Resume::Baseline)
                .await
                .unwrap();
            note_files(&mut a.conn, id, &resumed.files, server.time())
                .await
                .unwrap();
        }
        assert!(server.files(id).is_complete(&blob), "{named_by}");
        assert_eq!(a.remembered().await.len(), 1, "{named_by}");
        match named_by {
            "lost answer" => {
                server.lose_if(|r| r.target.ends_with("/claiming"));
                a.sync(&server).await.unwrap_err();
                server.behave();
                assert_eq!(a.remembered().await.len(), 1, "it may not have landed");
            }
            "sent" => {
                a.sync(&server).await.unwrap();
                assert!(a.remembered().await.is_empty(), "the log names it");
            }
            "read" | "not read" => {
                b.run(insert, Some(content(1))).await;
                b.sync(&server).await.unwrap();
                if named_by == "read" {
                    // It reads the other's envelope, and its own never leaves.
                    server.fail_if(|r| r.target.ends_with("/claiming"));
                    a.sync(&server).await.unwrap_err();
                    server.behave();
                    assert!(a.remembered().await.is_empty(), "the log names it");
                }
            }
            _ => {}
        }
        a.leave(&server).await;
        assert!(server.files(id).retired.is_empty(), "{named_by}");
        for _ in 0..9 {
            for d in &mut w.devices[1..] {
                d.sync(&server).await.unwrap();
            }
            server.advance(DAY);
            server.sweep(id);
        }
        assert!(server.files(id).is_complete(&blob), "{named_by}");
    }
}

/// A content only a field this version does not declare names is one the log names, though no
/// operation reported it: named here too, and never sent, its file is not retired as the device
/// leaves.
#[tokio::test]
async fn a_device_that_leaves_retires_no_file_a_field_unknown_here_names() {
    // Holds trivially while a device that leaves retires nothing; kept for when one does.
    let mut w = library(None, 1072).await;
    let server = w.server.clone();
    let id = w.keys.id;
    let blob = w.keys.file_name_key().blob_id(&content(1).hash);
    let versions: Vec<u8> = w.devices.iter().map(|d| d.version).collect();
    let newer = versions.iter().position(|v| *v >= 2).expect("a newer one");
    let older = versions.iter().position(|v| *v == 1).expect("an older one");
    w.devices[newer].store.put(&content_bytes(1));
    for (sql, back) in [
        (
            "INSERT INTO books (title, back) VALUES ('Emma', ?)",
            Some(content(1)),
        ),
        ("INSERT INTO books (title) VALUES ('Persuasion')", None),
    ] {
        w.devices[newer].run(sql, back).await;
        w.devices[newer].sync(&server).await.unwrap();
        w.devices[newer].upload(&server).await;
        w.devices[older].sync(&server).await.unwrap();
    }
    let a = &mut w.devices[older];
    a.store.put(&content_bytes(1));
    let set = "UPDATE books SET cover = ? WHERE title = 'Persuasion'";
    a.write_and_upload(&server, set, Some(content(1))).await;
    a.leave(&server).await;
    outlives_the_others_reports(&mut w, &server, older, blob).await;
    assert!(server.files(id).retired.is_empty());
}

/// An application need not report that its own operation gave a content up. The log names it still
/// while that is not sent, so where the device names it again and leaves, its file is not retired,
/// whether the look at the contents named found it given up meanwhile or the report of it came
/// late, after the content was named anew.
#[tokio::test]
async fn a_device_that_leaves_retires_no_file_given_up_without_a_report() {
    // Holds trivially while a device that leaves retires nothing; kept for when one does.
    for (n, late) in [(0, false), (1, true)] {
        let mut w = library(None, 1073 + n).await;
        let server = w.server.clone();
        let blob = w.keys.file_name_key().blob_id(&content(1).hash);
        let a = &mut w.devices[0];
        a.store.put(&content_bytes(1));
        let insert = "INSERT INTO books (title, cover) VALUES ('Emma', ?)";
        a.write_and_upload(&server, insert, Some(content(1))).await;
        a.sync(&server).await.unwrap();
        let title = "INSERT INTO books (title) VALUES ('Persuasion')";
        a.run(title, None).await;
        a.sync(&server).await.unwrap();
        // So that no upload is left that keeps the content as a candidate once it is done.
        a.upload(&server).await;
        let clear = "UPDATE books SET cover = NULL WHERE title = 'Emma'";
        let set = "UPDATE books SET cover = ? WHERE title = 'Persuasion'";
        if late {
            // Given up, named again and sent before the first of the two is reported.
            a.run(clear, None).await;
            let given_up = a.replica.collect_reported(&mut a.conn).await.unwrap();
            assert_eq!(given_up.files.dropped, [content(1).hash]);
            a.run(set, Some(content(1))).await;
            a.sync(&server).await.unwrap();
            a.upload(&server).await;
            let library = a.library();
            note_files(&mut a.conn, library, &given_up.files, server.time())
                .await
                .unwrap();
            a.sync(&server).await.unwrap();
            let clear = "UPDATE books SET cover = NULL WHERE title = 'Persuasion'";
            a.run(clear, None).await;
            a.replica.collect_reported(&mut a.conn).await.unwrap();
        } else {
            a.run(clear, None).await;
            a.replica.collect_reported(&mut a.conn).await.unwrap();
        }
        server.advance(DAY + 1);
        a.upload(&server).await;
        a.write_and_upload(&server, set, Some(content(1))).await;
        a.leave(&server).await;
        outlives_the_others_reports(&mut w, &server, 0, blob).await;
        assert!(server.files(w.keys.id).retired.is_empty(), "late: {late}");
    }
}

/// Lets the devices but `gone` sync and report for longer than the server waits, and checks that it
/// still holds the file `blob`.
async fn outlives_the_others_reports(w: &mut World, server: &Server, gone: usize, blob: BlobId) {
    let id = w.keys.id;
    for _ in 0..9 {
        for (d, device) in w.devices.iter_mut().enumerate() {
            if d != gone {
                device.sync(server).await.unwrap();
            }
        }
        server.advance(DAY);
        server.sweep(id);
    }
    assert!(
        server.files(id).is_complete(&blob),
        "the server deleted a file the log names, retired as {:?}",
        server.files(id).retired
    );
}

/// The user asked to leave, so a server that refuses to retire files, or fails to answer, keeps no
/// device in, trivially while one that leaves asks for no retirement; the memory stays, for a device
/// that comes back.
#[tokio::test]
async fn a_device_leaves_though_its_files_cannot_be_retired() {
    let mut w = library(None, 1070).await;
    let server = w.server.clone();
    let a = &mut w.devices[0];
    a.run("INSERT INTO books (title) VALUES ('Emma')", None)
        .await;
    a.sync(&server).await.unwrap();
    a.store.put(&content_bytes(1));
    let set = "UPDATE books SET cover = ?";
    a.write_and_upload(&server, set, Some(content(1))).await;
    server.fail_if(|r| r.target.ends_with("/blobs/retire"));
    a.leave(&server).await;
    assert!(server.files(w.keys.id).retired.is_empty());
    let refused = w.devices[0].sync(&server).await.unwrap_err();
    assert!(
        matches!(refused, Error::Server { code, .. } if code == ErrorCode::DeviceRemoved),
        "{refused:?}"
    );
    assert_eq!(w.devices[0].remembered().await.len(), 1);
}

/// A position in one library's log says nothing of another's, so a move forgets what it was kept
/// with.
#[tokio::test]
async fn a_move_forgets_the_files_no_envelope_named() {
    let mut w = library(None, 1071).await;
    let server = w.server.clone();
    let a = &mut w.devices[0];
    a.run("INSERT INTO books (title) VALUES ('Emma')", None)
        .await;
    a.sync(&server).await.unwrap();
    a.store.put(&content_bytes(1));
    let set = "UPDATE books SET cover = ?";
    a.write_and_upload(&server, set, Some(content(1))).await;
    assert_eq!(a.remembered().await.len(), 1);
    let to = Credentials::for_new_library().unwrap();
    let from = a.library();
    move_to_library_and_discard(&mut a.conn, &a.replica, from, to.library_id())
        .await
        .unwrap();
    assert!(a.remembered().await.is_empty());
}

/// Whether the server offers files and whether one was ever named are facts apart: a server that
/// stops offering them for a while takes nothing from what the device knows of its library, which
/// still has nothing to report.
#[tokio::test]
async fn a_server_that_stopped_offering_files_for_a_while_is_still_owed_no_report() {
    let mut w = library(None, 1043).await;
    let server = w.server.clone();
    let a = &mut w.devices[0];
    for (offered, title) in [(true, "Emma"), (false, "Persuasion"), (true, "Romola")] {
        server.set_blobs(offered);
        a.run(
            &format!("INSERT INTO books (title) VALUES ('{title}')"),
            None,
        )
        .await;
        let report = a.sync(&server).await.unwrap();
        assert_eq!(report.files.offered, offered);
        assert_eq!(report.files.settled, None, "after {title}");
    }
    server.advance(7 * DAY);
    assert_eq!(a.sync(&server).await.unwrap().files.settled, Some(3));
}

/// The week is counted anew where it was counted from a clock that ran ahead, so a clock set right
/// does not put the report off until it reaches that time.
#[tokio::test]
async fn a_report_left_out_while_the_clock_ran_ahead_is_sent_a_week_after_it_is_set_right() {
    let mut w = library(None, 1039).await;
    let server = w.server.clone();
    let a = &mut w.devices[0];
    a.run("INSERT INTO books (title) VALUES ('Emma')", None)
        .await;
    server.with(|s| s.caps.skew_secs = 1_000 * DAY);
    let ahead = || server.time() + 400 * DAY;
    let report = sync(&mut a.conn, &a.replica, &a.wire, &a.credentials, ahead)
        .await
        .unwrap();
    assert_eq!((report.sent, report.files.settled), (2, None));
    for (days, settled) in [(0, None), (6, None), (1, Some(1))] {
        server.advance(days * DAY);
        let report = a.sync(&server).await.unwrap();
        assert_eq!(report.files.settled, settled, "after {days} more days");
    }
}

/// A device that moved from another library holds a state its log cannot account for, so it
/// cannot tell what files the library had, and reports.
#[tokio::test]
async fn a_device_that_moved_here_reports_though_it_knows_of_no_file() {
    let mut w = library(None, 1035).await;
    let server = w.server.clone();
    let a = &mut w.devices[0];
    a.run("INSERT INTO books (title) VALUES ('Emma')", None)
        .await;
    assert_eq!(a.sync(&server).await.unwrap().files.settled, None);
    let to = Credentials::for_new_library().unwrap();
    create_library_with(&*server, &to, || server.time())
        .await
        .unwrap();
    let from = a.library();
    move_to_library_and_discard(&mut a.conn, &a.replica, from, to.library_id())
        .await
        .unwrap();
    a.credentials = to;
    let report = a.sync(&server).await.unwrap();
    assert!(report.sent > 0);
    assert_eq!(report.files.settled, Some(1));
}

/// A server that does not offer files is sent nothing about them.
#[tokio::test]
async fn a_server_without_files_is_sent_nothing_about_them() {
    let mut w = library(None, 1006).await;
    let server = w.server.clone();
    server.set_blobs(false);
    let a = &mut w.devices[0];
    a.run("INSERT INTO books (title) VALUES ('Middlemarch')", None)
        .await;
    a.sync(&server).await.unwrap();
    a.sync(&server).await.unwrap();
    let requests = server.with(|s| s.requests.clone());
    assert!(
        requests.iter().all(|(_, t)| !t.contains("/blobs/")
            && !t.ends_with("/settled")
            && !t.ends_with("/claiming")),
        "{requests:?}"
    );
}

/// An envelope recorded by an earlier layout, with no record of its claims, that does not open is
/// refused rather than appended without them.
#[tokio::test]
async fn an_earlier_layouts_envelope_that_does_not_open_is_not_appended() {
    let mut w = library(None, 1007).await;
    let server = w.server.clone();
    let a = &mut w.devices[0];
    a.run(
        "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?)",
        Some(content(1)),
    )
    .await;
    server.fail_if(|r| r.target.ends_with("/batches/claiming"));
    assert!(matches!(a.sync(&server).await, Err(Error::Transport(_))));
    server.behave();
    let envelope: Vec<u8> = sqlx::query_scalar("SELECT sending_envelope FROM fongo_client_state")
        .fetch_one(&mut a.conn)
        .await
        .unwrap();
    let mut damaged = envelope.clone();
    let middle = damaged.len() / 2;
    damaged[middle] ^= 0x20;
    sqlx::query("UPDATE fongo_client_state SET sending_claims = NULL, sending_envelope = ?")
        .bind(damaged)
        .execute(&mut a.conn)
        .await
        .unwrap();
    assert!(matches!(a.sync(&server).await, Err(Error::Database(_))));
    assert!(server.log(w.keys.id).is_empty());
}

/// Polls `future` until `hold` is reached; it must not end first.
async fn until_reached<F: Future + Unpin>(future: &mut F, hold: &support::Hold) {
    let mut reached = pin!(hold.reached());
    std::future::poll_fn(|cx| {
        if std::pin::Pin::new(&mut *future).poll(cx).is_ready() {
            panic!("the future ended before the hold");
        }
        reached.as_mut().poll(cx)
    })
    .await
}

type Racing = std::pin::Pin<Box<dyn Future<Output = Result<SyncReport, Error>> + Send>>;

/// Carries a device's requests; at its first read of the log, after it has loaded its state,
/// stops offering files and runs another sync on the same database until its plain append is
/// held, then offers files again.
struct GateWire {
    server: Arc<Server>,
    other: tokio::sync::Mutex<Option<(Racing, Arc<support::Hold>)>>,
    parked: tokio::sync::Mutex<Option<Racing>>,
}

impl Transport for GateWire {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        if request.target.contains("/batches?")
            && let Some((mut other, hold)) = self.other.lock().await.take()
        {
            self.server.set_blobs(false);
            until_reached(&mut other, &hold).await;
            self.server.set_blobs(true);
            *self.parked.lock().await = Some(other);
        }
        self.server.send(request).await
    }
}

/// An id recorded to claim for a plain append still under way is not claimed before that append
/// lands, where a claim would be recorded below the envelope it covers.
#[tokio::test]
async fn a_claim_waits_for_the_plain_append_it_covers() {
    let mut w = library(None, 1008).await;
    let server = w.server.clone();
    let id = w.keys.id;
    let y = w.keys.file_name_key().blob_id(&content(3).hash);
    w.devices[0].sync(&server).await.unwrap();
    let mut second = connect(&w.devices[0].path).await;
    sqlx::query("INSERT INTO books (title, cover) VALUES ('Emma', ?)")
        .bind(content(3).encode())
        .execute(&mut second)
        .await
        .unwrap();
    let hold = server.hold_if(
        |r| r.method == Method::Post && r.target.ends_with("/batches"),
        false,
    );
    let (srv, credentials) = (server.clone(), w.devices[0].credentials.clone());
    let other: Racing = Box::pin(async move {
        let replica = Replica::new(registry(1));
        let clock = || srv.time();
        sync(&mut second, &replica, &*srv, &credentials, clock).await
    });
    let wire = GateWire {
        server: server.clone(),
        other: tokio::sync::Mutex::new(Some((other, hold.clone()))),
        parked: tokio::sync::Mutex::new(None),
    };
    let a = &mut w.devices[0];
    let clock = || server.time();
    sync(&mut a.conn, &a.replica, &wire, &a.credentials, clock)
        .await
        .unwrap();
    hold.release();
    let other = wire.parked.lock().await.take().expect("the other sync ran");
    assert_eq!(other.await.unwrap().files.plain, 1);
    let at = server.log(id).len() as u64;
    w.devices[0].sync(&server).await.unwrap();
    assert_eq!(server.files(id).settled.values().max(), Some(&at));
    assert!(
        server.files(id).claimed_at(&y) >= at,
        "Y, appended plainly at {at}, is claimed only at {}",
        server.files(id).claimed_at(&y)
    );
}

/// Files appended without their claims are still claimed after the device uninstalls and joins
/// again on the same key, before it settles.
#[tokio::test]
async fn files_appended_without_their_claims_outlive_an_uninstall() {
    let mut w = library(None, 1009).await;
    let server = w.server.clone();
    let id = w.keys.id;
    let y = w.keys.file_name_key().blob_id(&content(3).hash);
    server.set_blobs(false);
    let a = &mut w.devices[0];
    a.run(
        "INSERT INTO books (title, cover) VALUES ('Emma', ?)",
        Some(content(3)),
    )
    .await;
    assert_eq!(a.sync(&server).await.unwrap().files.plain, 1);
    let at = server.log(id).len() as u64;
    a.replica.uninstall(&mut a.conn).await.unwrap();
    sqlx::query("DELETE FROM books")
        .execute(&mut a.conn)
        .await
        .unwrap();
    a.replica.install(&mut a.conn).await.unwrap();
    server.set_blobs(true);
    let report = a.sync(&server).await.unwrap();
    assert_eq!(report.files.settled, Some(at));
    let claimed = server.files(id).claims.get(&y).map(|c| c.0);
    assert!(
        claimed >= Some(at),
        "Y, appended plainly at {at}, was claimed at {claimed:?}"
    );
}

/// A library whose first device was rebuilt while an envelope naming content 3 it sent without its
/// claims was in flight, and synced since: it claimed the file and settled. Another device that
/// let the file go then retired it, and only after that did the envelope land, which the first
/// device has not read. The server holds the file, sealed from its bytes. With `refusing` it
/// offers files throughout, but has no room for the claims the envelope is sent with. Gives the
/// file's id and where the envelope landed.
async fn landed_after_a_rebuild(seed: u64, refusing: bool) -> (World, BlobId, u64) {
    landed(seed, refusing, false, false).await
}

/// [`landed_after_a_rebuild`], where with `known` the envelope sets the cover of a book the log
/// held before, which the rebuilt device has, and with `past` every device settled past the
/// retirement before the envelope landed, so that only its claim keeps the file.
async fn landed(seed: u64, refusing: bool, known: bool, past: bool) -> (World, BlobId, u64) {
    let mut w = library(None, seed).await;
    let server = w.server.clone();
    let id = w.keys.id;
    let y = server.complete_with(id, &w.keys, &content_bytes(3));
    let (first, others) = w.devices.split_at_mut(1);
    let (z, last) = others.split_at_mut(1);
    let (a, z) = (&mut first[0], &mut z[0]);
    if known {
        a.run("INSERT INTO books (title) VALUES ('Persuasion')", None)
            .await;
        a.sync(&server).await.unwrap();
    }
    z.run(
        "INSERT INTO books (title, cover) VALUES ('Emma', ?)",
        Some(content(3)),
    )
    .await;
    z.sync(&server).await.unwrap();

    if refusing {
        server.respond(|r| {
            let claiming = r.target.ends_with("/batches/claiming");
            claiming.then(|| refusal(ErrorCode::LibraryFull))
        });
    } else {
        server.set_blobs(false);
    }
    let names = if known {
        "UPDATE books SET cover = ? WHERE title = 'Persuasion'"
    } else {
        "INSERT INTO books (title, cover) VALUES ('Persuasion', ?)"
    };
    a.run(names, Some(content(3))).await;
    let (path, credentials) = (a.path.clone(), a.credentials.clone());
    let hold = server.hold_if(support::is_append, false);
    let mut old = Box::pin(a.sync(&server));
    until_reached(&mut old, &hold).await;

    let mut second = connect(&path).await;
    let replica = Replica::new(registry(1));
    replica.uninstall(&mut second).await.unwrap();
    sqlx::query("DELETE FROM books")
        .execute(&mut second)
        .await
        .unwrap();
    replica.install(&mut second).await.unwrap();
    server.behave();
    server.set_blobs(true);
    let clock = || server.time();
    let since = sync(&mut second, &replica, &*server, &credentials, clock).await;
    assert_eq!(since.unwrap().files.claimed, 1);
    z.run(
        "UPDATE books SET cover = ? WHERE title = 'Emma'",
        Some(content(4)),
    )
    .await;
    assert_eq!(z.sync(&server).await.unwrap().files.retired, 1);
    if past {
        let through = Some(server.log(id).len() as u64);
        let since = sync(&mut second, &replica, &*server, &credentials, clock).await;
        assert_eq!(since.unwrap().files.settled, through);
        assert_eq!(last[0].sync(&server).await.unwrap().files.settled, through);
    }
    hold.release();
    assert!(old.await.is_err());
    let at = server.log(id).len() as u64;
    assert!(server.files(id).claimed_at(&y) < at);
    (w, y, at)
}

fn refusal(code: ErrorCode) -> Response {
    Response {
        status: code.status(),
        headers: vec![("content-type".into(), "application/json".into())],
        body: serde_json::to_vec(&ErrorBody::new(code)).unwrap(),
    }
}

/// Syncs every device and lets the server delete what it may, twice over: never `y`.
async fn assert_kept(w: &mut World, y: BlobId) {
    let server = w.server.clone();
    for _ in 0..2 {
        for device in &mut w.devices {
            device.sync(&server).await.unwrap();
        }
        server.advance(8 * DAY);
        let deleted = server.sweep(w.keys.id);
        assert!(!deleted.iter().any(|d| d.id == y), "{deleted:?}");
    }
}

/// The ids the device keeps to claim.
async fn unclaimed(conn: &mut SqliteConnection) -> Vec<Vec<u8>> {
    sqlx::query_scalar("SELECT id FROM fongo_client_unclaimed")
        .fetch_all(conn)
        .await
        .unwrap()
}

/// An envelope appended without its claims reaches the server only once the device that sent it was
/// rebuilt and claimed its files, which it does before it settles: the claim is recorded short of
/// where the envelope lands. The device claims them there once it reads the envelope, though
/// another that let the file go has retired it in between.
#[tokio::test]
async fn a_file_of_a_plain_append_that_lands_after_a_rebuild_is_kept() {
    let (mut w, y, _) = landed_after_a_rebuild(1013, false).await;
    assert_kept(&mut w, y).await;
}

/// So where the envelope went plainly because the server had no room for its claims.
#[tokio::test]
async fn a_file_whose_claims_were_refused_before_a_rebuild_is_kept() {
    let (mut w, y, _) = landed_after_a_rebuild(1050, true).await;
    assert_kept(&mut w, y).await;
}

/// So where the rebuilt device holds no copy, nor any other: it is told to let no copy go until
/// the file is claimed, and gets this one back from the server.
#[tokio::test]
async fn a_file_a_rebuilt_device_let_go_of_is_kept_on_the_server() {
    let (mut w, y, _) = landed_after_a_rebuild(1051, false).await;
    let server = w.server.clone();
    server.complete_directly(w.keys.id, w.keys.file_name_key().blob_id(&content(5).hash));
    let other = [content(5).hash];
    let clock = || server.time();
    let a = &mut w.devices[0];
    assert!(!a.store.holds(&content(3)));
    server.respond(|r| {
        let claim = r.target.ends_with("/blobs/claim");
        claim.then(|| refusal(ErrorCode::LibraryFull))
    });
    let report = a.sync(&server).await.unwrap();
    assert_eq!(report.files.settled, None);
    let advice = may_drop(
        &mut a.conn,
        &a.replica,
        &*server,
        &a.credentials,
        clock,
        &other,
    )
    .await;
    assert_eq!(advice.unwrap(), [false]);
    server.behave();
    a.sync(&server).await.unwrap();
    let advice = may_drop(
        &mut a.conn,
        &a.replica,
        &*server,
        &a.credentials,
        clock,
        &other,
    )
    .await;
    assert_eq!(advice.unwrap(), [true]);
    assert_kept(&mut w, y).await;
    let a = &mut w.devices[0];
    download(
        &mut a.conn,
        &a.replica,
        &*server,
        &a.credentials,
        &a.store,
        clock,
        100,
    )
    .await
    .unwrap();
    assert_eq!(a.store.get(&content(3)), Some(content_bytes(3)));
}

/// Whichever commit or request of the sync that reads the envelope fails, between its pages too,
/// the cursor is past the envelope only with its file kept to claim or claimed there, and the
/// next sync claims it.
#[tokio::test]
async fn a_file_that_landed_after_a_rebuild_is_kept_whatever_fails_as_it_is_read() {
    let mut kept_to_claim = 0;
    for commits in [true, false] {
        for n in 1.. {
            let (mut w, y, at) = landed_after_a_rebuild(1052, false).await;
            let server = w.server.clone();
            let z = &mut w.devices[1];
            // More than a page holds after the envelope, each an envelope of its own.
            for _ in 0..6 {
                z.run("INSERT INTO books (title) VALUES ('Villette')", None)
                    .await;
                z.sync(&server).await.unwrap();
            }
            let failed = Arc::new(AtomicBool::new(false));
            let a = &mut w.devices[0];
            if commits {
                let (mut seen, failed) = (0, failed.clone());
                a.conn.ping().await.unwrap();
                let mut handle = a.conn.lock_handle().await.unwrap();
                handle.set_commit_hook(move || {
                    seen += 1;
                    failed.fetch_or(seen == n, Ordering::SeqCst);
                    seen != n
                });
            } else {
                let (mut seen, failed) = (0, failed.clone());
                server.fail_if(move |_| {
                    seen += 1;
                    failed.fetch_or(seen == n, Ordering::SeqCst);
                    seen == n
                });
            }
            let _ = a.sync(&server).await;
            a.conn.ping().await.unwrap();
            a.conn.lock_handle().await.unwrap().remove_commit_hook();
            server.behave();
            if a.cursor().await >= at {
                let kept = unclaimed(&mut a.conn).await.contains(&y.0.to_vec());
                kept_to_claim += usize::from(kept);
                assert!(
                    kept || server.files(w.keys.id).claimed_at(&y) >= at,
                    "past the envelope without its file, {n}, commits: {commits}"
                );
            }
            assert_kept(&mut w, y).await;
            if !failed.load(Ordering::SeqCst) {
                assert!(n > 4, "only {n}");
                break;
            }
        }
    }
    // Claimed at once, it is left so only where the claim is not recorded as made.
    assert!(kept_to_claim > 0, "{kept_to_claim}");
}

/// The log may hold the envelope twice, and a device reads it again after each rebuild: its file is
/// kept to claim once. It is claimed though the state no longer refers to it, as another device may
/// have copied the reference meanwhile.
#[tokio::test]
async fn an_envelope_the_database_does_not_know_read_twice_keeps_its_file_to_claim_once() {
    let (mut w, y, at) = landed_after_a_rebuild(1053, false).await;
    let server = w.server.clone();
    let id = w.keys.id;
    let envelope = server.log(id)[at as usize - 1].clone();
    server.inject(id, envelope);
    server.respond(|r| {
        let claim = r.target.ends_with("/blobs/claim");
        claim.then(|| refusal(ErrorCode::LibraryFull))
    });
    let a = &mut w.devices[0];
    a.sync(&server).await.unwrap();
    assert_eq!(a.cursor().await, at + 1);
    assert_eq!(unclaimed(&mut a.conn).await, [y.0.to_vec()]);
    server.behave();
    assert_eq!(a.sync(&server).await.unwrap().files.claimed, 1);
    assert!(unclaimed(&mut a.conn).await.is_empty());

    a.run("UPDATE books SET cover = NULL", None).await;
    a.sync(&server).await.unwrap();
    a.replica.uninstall(&mut a.conn).await.unwrap();
    a.run("DELETE FROM books", None).await;
    a.replica.install(&mut a.conn).await.unwrap();
    let report = a.sync(&server).await.unwrap();
    assert_eq!((report.received > 0, report.files.claimed), (true, 1));
    assert!(unclaimed(&mut a.conn).await.is_empty());
}

/// A device that was not rebuilt knows its own envelopes, one whose answer was lost and one
/// another connection sent while a sync ran included, and claims nothing again on reading them.
#[tokio::test]
async fn an_envelope_the_database_knows_is_not_claimed_again_when_read() {
    let mut w = library(None, 1054).await;
    let server = w.server.clone();
    let claims = format!("/v1/libraries/{}/blobs/claim", w.keys.id.to_hex());
    let a = &mut w.devices[0];
    a.run(
        "INSERT INTO books (title, cover) VALUES ('Emma', ?)",
        Some(content(1)),
    )
    .await;
    server.lose_if(|r| r.target.ends_with("/batches/claiming"));
    assert!(matches!(a.sync(&server).await, Err(Error::Transport(_))));
    server.behave();
    assert!(a.sync(&server).await.unwrap().sent > 0);

    let (path, credentials) = (a.path.clone(), a.credentials.clone());
    let hold = server.hold_if(support::is_read, false);
    let mut first = Box::pin(a.sync(&server));
    until_reached(&mut first, &hold).await;
    let mut second = connect(&path).await;
    sqlx::query("INSERT INTO books (title, cover) VALUES ('Persuasion', ?)")
        .bind(content(2).encode())
        .execute(&mut second)
        .await
        .unwrap();
    let clock = || server.time();
    let replica = Replica::new(registry(1));
    let sent = sync(&mut second, &replica, &*server, &credentials, clock).await;
    assert_eq!(sent.unwrap().files.claimed, 1);
    hold.release();
    first.await.unwrap();
    assert_eq!(server.count(Method::Post, &claims), 0);
    assert!(unclaimed(&mut second).await.is_empty());
}

/// Why every append of a device fails, sync after sync, while the server takes its other requests.
#[derive(Clone, Copy, Debug)]
enum Stuck {
    /// The library has no room for another envelope.
    Full,
    /// Each append times out.
    TimesOut,
    /// The next change alone is longer than the server takes, since it lowered its limit.
    TooLarge,
}

impl Stuck {
    /// Fails every append from now, and the `n`th request.
    fn begin(self, server: &Server, library: LibraryId, n: usize) {
        if matches!(self, Stuck::Full) {
            let held: usize = server.log(library).iter().map(Vec::len).sum();
            server.with(|s| s.caps.max_library_bytes = Some(held as u64));
        }
        if matches!(self, Stuck::TooLarge) {
            server.with(|s| s.caps.max_batch_bytes = Some(TOO_LONG as u64));
        }
        let mut seen = 0;
        server.fail_if(move |r| {
            seen += 1;
            seen == n || (matches!(self, Stuck::TimesOut) && is_any_append(r))
        });
    }

    fn end(self, server: &Server) {
        server.behave();
        server.with(|s| {
            s.caps.max_library_bytes = None;
            s.caps.max_batch_bytes = None;
        });
    }
}

/// A title of this length is more than [`Stuck::TooLarge`] lets through.
const TOO_LONG: usize = 1_000;

fn is_any_append(r: &Request) -> bool {
    support::is_append(r) || r.target.ends_with("/batches/claiming")
}

fn is_claim(r: &Request) -> bool {
    r.target.ends_with("/blobs/claim")
}

/// How many requests to claim files the server had.
fn claims(server: &Server, library: LibraryId) -> usize {
    let path = format!("/v1/libraries/{}/blobs/claim", library.to_hex());
    server.count(Method::Post, &path)
}

/// Syncs every device and lets the server delete what it may, twice over, while each sync of the
/// first device fails: never `y`.
async fn assert_kept_while_stuck(w: &mut World, y: BlobId, case: &str) {
    let server = w.server.clone();
    for _ in 0..2 {
        for (d, device) in w.devices.iter_mut().enumerate() {
            let synced = device.sync(&server).await;
            assert_eq!(synced.is_err(), d == 0, "{case}: {synced:?}");
        }
        server.advance(8 * DAY);
        let deleted = server.sweep(w.keys.id);
        assert!(!deleted.iter().any(|d| d.id == y), "{case}: {deleted:?}");
    }
}

/// A device that reads the envelope claims its file though none of its own edits goes through, as
/// in a library with no room left, whatever the edit names, and whichever request of the sync that
/// reads the envelope fails too.
#[tokio::test]
async fn a_file_that_landed_after_a_rebuild_is_kept_though_every_append_fails() {
    for stuck in [Stuck::Full, Stuck::TimesOut] {
        for edit in [None, Some(content(3))] {
            for n in 0..7 {
                let case = format!("{stuck:?}, {edit:?}, {n}");
                let (mut w, y, at) = landed(1055, false, false, true).await;
                let server = w.server.clone();
                let a = &mut w.devices[0];
                a.run(
                    "INSERT INTO books (title, cover) VALUES ('Shirley', ?)",
                    edit,
                )
                .await;
                stuck.begin(&server, w.keys.id, n);
                let failed = a.sync(&server).await;
                assert!(failed.is_err(), "{case}: {failed:?}");
                assert_kept_while_stuck(&mut w, y, &case).await;
                assert!(server.files(w.keys.id).claimed_at(&y) >= at, "{case}");
                stuck.end(&server);
                assert_kept(&mut w, y).await;
                assert!(w.devices[0].unsent().await.is_empty(), "{case}");
            }
        }
    }
}

/// A file another device has just copied the reference of, from the envelope that landed, is claimed
/// though a later envelope has replaced that reference by the time the rebuilt device reads both: the
/// copy arrives only once the wait of the retirement every device settled past is over, by when each
/// of them may have let its copy of the file go.
#[tokio::test]
async fn a_file_that_landed_after_a_rebuild_is_kept_though_it_was_replaced_since() {
    let (mut w, y, at) = landed(1082, true, false, true).await;
    let server = w.server.clone();
    let b = &mut w.devices[2];
    b.sync(&server).await.unwrap();
    assert!(b.shown().await.contains(&content(3)));
    let copied = "UPDATE books SET cover = (SELECT cover FROM books WHERE title = 'Persuasion')
                   WHERE title = 'Emma'";
    b.run(copied, None).await;
    let c = &mut w.devices[1];
    c.sync(&server).await.unwrap();
    let replaced = "UPDATE books SET cover = NULL WHERE title = 'Persuasion'";
    c.run(replaced, None).await;
    c.sync(&server).await.unwrap();
    for _ in 0..2 {
        for device in &mut w.devices[..2] {
            device.sync(&server).await.unwrap();
        }
        server.advance(8 * DAY);
        let deleted = server.sweep(w.keys.id);
        assert!(!deleted.iter().any(|d| d.id == y), "{deleted:?}");
    }
    assert!(server.files(w.keys.id).claimed_at(&y) >= at);
    assert_kept(&mut w, y).await;
    for device in &mut w.devices {
        assert!(device.shown().await.contains(&content(3)));
    }
}

/// The three devices of a library whose first one appended an envelope naming content 3 plainly, as
/// the server had no room for its claims, and lost the claim it made at the end of that sync.
/// Every device settled past a retirement of the file before that, so that only a claim keeps it.
/// Gives the file's id and where the envelope landed.
async fn sent_plainly(seed: u64) -> (World, BlobId, u64) {
    let mut w = library(None, seed).await;
    let server = w.server.clone();
    let id = w.keys.id;
    let y = server.complete_with(id, &w.keys, &content_bytes(3));
    let z = &mut w.devices[1];
    z.run(
        "INSERT INTO books (title, cover) VALUES ('Emma', ?)",
        Some(content(3)),
    )
    .await;
    z.sync(&server).await.unwrap();
    z.run("UPDATE books SET cover = NULL", None).await;
    for _ in 0..3 {
        for device in &mut w.devices {
            device.sync(&server).await.unwrap();
        }
    }
    server.respond(|r| {
        let claiming = r.target.ends_with("/batches/claiming");
        claiming.then(|| refusal(ErrorCode::LibraryFull))
    });
    server.fail_if(is_claim);
    let a = &mut w.devices[0];
    for k in [3, 4] {
        let sql = "INSERT INTO books (title, cover) VALUES ('Persuasion', ?)";
        a.run(sql, Some(content(k))).await;
    }
    let report = a.sync(&server).await.unwrap();
    assert_eq!((report.files.plain, report.files.settled), (1, None));
    server.behave();
    let at = server.log(id).len() as u64;
    assert!(server.files(id).claimed_at(&y) < at);
    (w, y, at)
}

/// A device never rebuilt claims the files of an envelope it sent plainly though none of its later
/// edits goes through, as in a library with no room left, whatever they name, the same file
/// included, and whichever request of the next sync fails too.
#[tokio::test]
async fn a_file_sent_plainly_is_kept_though_the_library_takes_no_later_append() {
    assert_kept_as_sent_plainly(Stuck::Full).await;
}

/// So where each later append times out.
#[tokio::test]
async fn a_file_sent_plainly_is_kept_though_every_later_append_times_out() {
    assert_kept_as_sent_plainly(Stuck::TimesOut).await;
}

/// So where the next change is longer than the server takes, and is never sealed.
#[tokio::test]
async fn a_file_sent_plainly_is_kept_though_the_next_change_is_too_large() {
    assert_kept_as_sent_plainly(Stuck::TooLarge).await;
}

async fn assert_kept_as_sent_plainly(stuck: Stuck) {
    for edit in [None, Some(content(3))] {
        for n in 0..7 {
            let case = format!("{stuck:?}, {edit:?}, {n}");
            let (mut w, y, at) = sent_plainly(1080).await;
            let server = w.server.clone();
            let a = &mut w.devices[0];
            let title = match stuck {
                Stuck::TooLarge => "x".repeat(TOO_LONG),
                _ => "Shirley".into(),
            };
            let sql = format!("INSERT INTO books (title, cover) VALUES ('{title}', ?)");
            a.run(&sql, edit).await;
            a.replica.collect(&mut a.conn).await.unwrap();
            stuck.begin(&server, w.keys.id, n);
            let failed = a.sync(&server).await;
            assert!(failed.is_err(), "{case}: {failed:?}");
            assert_kept_while_stuck(&mut w, y, &case).await;
            assert!(server.files(w.keys.id).claimed_at(&y) >= at, "{case}");
            stuck.end(&server);
            assert_kept(&mut w, y).await;
            let a = &mut w.devices[0];
            assert!(a.unsent().await.is_empty(), "{case}");
            assert!(unclaimed(&mut a.conn).await.is_empty(), "{case}");
        }
    }
}

/// So where two syncs of the device run at once, held at any of their requests in turn, and it is
/// the other that finds the envelope landed: with a pull that reads past it, or with one stopped
/// short of it by an envelope of a device the server does not list yet, and though the one that
/// sent it is cut off before the answer comes.
#[tokio::test]
async fn a_file_sent_plainly_is_kept_whichever_of_two_syncs_finds_it_landed() {
    for (blocked, cut) in [(false, false), (true, false), (true, true)] {
        let mut both_held = 0;
        for first_at in 1.. {
            let mut first_held = false;
            for second_at in 1.. {
                let held = plainly_sent_by_two_syncs(blocked, cut, first_at, second_at).await;
                first_held |= held[0];
                both_held += usize::from(held[0] && held[1]);
                if !held[1] {
                    break;
                }
            }
            if !first_held {
                break;
            }
        }
        assert!(both_held > 20, "{both_held}");
    }
}

/// What `future` came to, or `None` once it waits at `hold`.
async fn ended_or_held<F: Future + Unpin>(
    future: &mut F,
    hold: &support::Hold,
) -> Option<F::Output> {
    tokio::select! {
        biased;
        ended = future => Some(ended),
        () = hold.reached() => None,
    }
}

/// Two syncs of one device at once: the first gets no answer to its request `first_at` until the
/// second, begun meanwhile, comes to its request `second_at`; the second then waits while the first
/// goes on to its next request, and ends before the answer to that one comes, or with `cut` before
/// the first is cut off there. The edit they send
/// names content 3, which every device settled past a retirement of, and the server refuses its
/// claims. Checks that the file is kept though the next edit names it too and never goes through.
/// Returns whether each came to the request it was to wait at.
async fn plainly_sent_by_two_syncs(
    blocked: bool,
    cut: bool,
    first_at: usize,
    second_at: usize,
) -> [bool; 2] {
    let case = format!("blocked: {blocked}, cut off: {cut}, held at {first_at} and {second_at}");
    let mut w = library(None, 1090).await;
    let server = w.server.clone();
    let id = w.keys.id;
    let y = server.complete_with(id, &w.keys, &content_bytes(3));
    let z = &mut w.devices[1];
    z.run(
        "INSERT INTO books (title, cover) VALUES ('Emma', ?)",
        Some(content(3)),
    )
    .await;
    z.sync(&server).await.unwrap();
    z.run("UPDATE books SET cover = NULL", None).await;
    for _ in 0..3 {
        for device in &mut w.devices {
            device.sync(&server).await.unwrap();
        }
    }
    let unlisted = SigningKey::from_bytes(&keyed(1090, 77));
    if blocked {
        let envelope = fongo_sync_client::protocol::seal(&[], &w.keys, 0, &unlisted, [9; 24]);
        server.inject(id, envelope);
    }
    server.respond(|r| {
        let claiming = r.target.ends_with("/batches/claiming");
        claiming.then(|| refusal(ErrorCode::LibraryFull))
    });
    server.fail_if(is_claim);
    let a = &mut w.devices[0];
    let named = "INSERT INTO books (title, cover) VALUES ('Persuasion', ?)";
    a.run(named, Some(content(3))).await;
    let before = server.log(id).len();

    let hold = |at: usize, handled: bool| {
        let mut seen = 0;
        let nth = move |_: &Request| {
            seen += 1;
            seen == at
        };
        server.hold_if(nth, handled)
    };
    let (path, credentials) = (a.path.clone(), a.credentials.clone());
    let mut beside = connect(&path).await;
    let replica = Replica::new(registry(1));
    let clock = || server.time();
    let mut first = Box::pin(a.sync(&server));
    let mut second = Box::pin(sync(&mut beside, &replica, &*server, &credentials, clock));

    let held_first = hold(first_at, true);
    let mut first_ended = ended_or_held(&mut first, &held_first).await;
    let held_second = hold(second_at, false);
    let mut second_ended = ended_or_held(&mut second, &held_second).await;
    let held = [first_ended.is_none(), second_ended.is_none()];
    let held_again = hold(1, true);
    held_first.release();
    if first_ended.is_none() {
        first_ended = ended_or_held(&mut first, &held_again).await;
    }
    server.hold_if(|_| false, false);
    held_second.release();
    if second_ended.is_none() {
        second_ended = Some(second.as_mut().await);
    }
    held_again.release();
    if first_ended.is_none() && !cut {
        first_ended = Some(first.as_mut().await);
    }
    drop((first, second));
    assert!(cut || first_ended.is_some());
    for ended in first_ended.into_iter().chain(second_ended) {
        assert!(ended.is_ok(), "{case}: {ended:?}");
    }
    server.behave();
    let log = server.log(id).len();
    if cut && log == before {
        // Cut off before the envelope was sent plainly, which the next sync sends with its claims.
        return held;
    }
    assert_eq!(unclaimed(&mut beside).await, [y.0.to_vec()], "{case}");
    let at = log as u64;
    assert!(server.files(id).claimed_at(&y) < at, "{case}");
    if blocked {
        // Listed as removed since, so that no file waits for it to settle.
        server.register(id, unlisted.verifying_key());
        server.mark_removed(id, unlisted.verifying_key());
    }

    // The next edit names the file again and is sealed while the claim fails too.
    let a = &mut w.devices[0];
    a.run(named, Some(content(3))).await;
    server.fail_if(|r| is_claim(r) || is_any_append(r));
    a.sync(&server).await.unwrap_err();
    server.fail_if(is_any_append);
    assert_kept_while_stuck(&mut w, y, &case).await;
    assert!(server.files(id).claimed_at(&y) >= at, "{case}");
    server.behave();
    assert_kept(&mut w, y).await;
    let a = &mut w.devices[0];
    assert!(a.unsent().await.is_empty(), "{case}");
    assert!(unclaimed(&mut a.conn).await.is_empty(), "{case}");
    held
}

/// So where the answer to the plain append is lost, and the device learns from the log alone that
/// the envelope landed, while the next edit names the file again and never goes through.
#[tokio::test]
async fn a_file_sent_plainly_whose_answer_was_lost_is_kept_though_every_later_append_fails() {
    for stuck in [Stuck::Full, Stuck::TimesOut] {
        let mut w = library(None, 1081).await;
        let server = w.server.clone();
        let id = w.keys.id;
        let y = server.complete_with(id, &w.keys, &content_bytes(3));
        let z = &mut w.devices[1];
        z.run(
            "INSERT INTO books (title, cover) VALUES ('Emma', ?)",
            Some(content(3)),
        )
        .await;
        z.sync(&server).await.unwrap();
        z.run("UPDATE books SET cover = NULL", None).await;
        for _ in 0..3 {
            for device in &mut w.devices {
                device.sync(&server).await.unwrap();
            }
        }
        server.respond(|r| {
            let claiming = r.target.ends_with("/batches/claiming");
            claiming.then(|| refusal(ErrorCode::LibraryFull))
        });
        server.lose_if(support::is_append);
        let a = &mut w.devices[0];
        for title in ["Persuasion", "Shirley"] {
            let sql = format!("INSERT INTO books (title, cover) VALUES ('{title}', ?)");
            a.run(&sql, Some(content(3))).await;
            if title == "Persuasion" {
                assert!(matches!(a.sync(&server).await, Err(Error::Transport(_))));
            }
        }
        server.behave();
        let at = server.log(id).len() as u64;
        assert!(server.files(id).claimed_at(&y) < at);
        stuck.begin(&server, id, 0);
        assert_kept_while_stuck(&mut w, y, &format!("{stuck:?}")).await;
        assert!(server.files(id).claimed_at(&y) >= at, "{stuck:?}");
        stuck.end(&server);
        assert_kept(&mut w, y).await;
    }
}

/// Nor does it wait for the rest of the log, where a page past the envelope never comes.
#[tokio::test]
async fn a_file_that_landed_after_a_rebuild_is_kept_though_the_log_is_not_read_on() {
    let (mut w, y, at) = landed(1062, false, false, true).await;
    let server = w.server.clone();
    for _ in 0..4 {
        let z = &mut w.devices[1];
        z.run("INSERT INTO books (title) VALUES ('Villette')", None)
            .await;
        z.sync(&server).await.unwrap();
    }
    server.with(|s| s.caps.max_page_batches = Some(2));
    let a = &mut w.devices[0];
    let mut pages = 0;
    server.fail_if(move |r| {
        pages += usize::from(support::is_read(r));
        support::is_read(r) && pages > 1
    });
    let failed = a.sync(&server).await;
    assert!(matches!(failed, Err(Error::Transport(_))), "{failed:?}");
    assert!((at..at + 4).contains(&a.cursor().await));
    server.advance(8 * DAY);
    let deleted = server.sweep(w.keys.id);
    assert!(!deleted.iter().any(|d| d.id == y), "{deleted:?}");
    server.behave();
    assert_kept(&mut w, y).await;
}

/// While an envelope is recorded as being sent, a file it names is claimed only where one read from
/// the log names it too, and stays to claim once the envelope being sent has landed.
#[tokio::test]
async fn a_file_read_while_an_envelope_naming_it_is_sent_is_claimed_for_each() {
    let (mut w, y, at) = landed_after_a_rebuild(1056, false).await;
    let server = w.server.clone();
    let id = w.keys.id;
    let envelope = server.log(id)[at as usize - 1].clone();
    let refuse_claims = |r: &Request| {
        let claiming = r.target.ends_with("/batches/claiming");
        claiming.then(|| refusal(ErrorCode::LibraryFull))
    };
    server.respond(refuse_claims);
    server.fail_if(support::is_append);
    let a = &mut w.devices[0];
    a.run(
        "INSERT INTO books (title, cover) VALUES ('Shirley', ?)",
        Some(content(3)),
    )
    .await;
    let before = claims(&server, id);
    for _ in 0..3 {
        assert!(a.sync(&server).await.is_err());
        assert_eq!(claims(&server, id), before + 1, "claimed once, as read");
        assert_eq!(unclaimed(&mut a.conn).await, [y.0.to_vec()]);
    }
    server.inject(id, envelope);
    for _ in 0..2 {
        assert!(a.sync(&server).await.is_err());
        assert_eq!(claims(&server, id), before + 2, "claimed where read again");
        assert_eq!(server.files(id).claimed_at(&y), at + 1);
        assert_eq!(unclaimed(&mut a.conn).await, [y.0.to_vec()]);
    }
    server.behave();
    server.respond(refuse_claims);
    a.sync(&server).await.unwrap();
    server.behave();
    a.sync(&server).await.unwrap();
    let landed = server.log(id).len() as u64;
    assert_eq!(landed, at + 2);
    assert!(server.files(id).claimed_at(&y) >= landed);
    assert!(unclaimed(&mut a.conn).await.is_empty());
}

/// A device that was not rebuilt claims nothing while its plain append fails, sync after sync.
#[tokio::test]
async fn a_file_only_an_envelope_being_sent_names_is_not_claimed() {
    let mut w = library(None, 1057).await;
    let server = w.server.clone();
    server.respond(|r| {
        let claiming = r.target.ends_with("/batches/claiming");
        claiming.then(|| refusal(ErrorCode::LibraryFull))
    });
    server.fail_if(support::is_append);
    let a = &mut w.devices[0];
    a.run(
        "INSERT INTO books (title, cover) VALUES ('Emma', ?)",
        Some(content(1)),
    )
    .await;
    for _ in 0..3 {
        assert!(a.sync(&server).await.is_err());
    }
    assert_eq!(claims(&server, w.keys.id), 0);
}

/// A plain append that lands while the claim of a file read from the log is answered names the file
/// past that claim, so it is claimed again.
#[tokio::test]
async fn a_file_sent_again_while_it_is_claimed_as_read_is_claimed_again() {
    let (mut w, y, _) = landed_after_a_rebuild(1058, false).await;
    let server = w.server.clone();
    let a = &mut w.devices[0];
    let (path, credentials) = (a.path.clone(), a.credentials.clone());
    server.respond(|r| {
        let claiming = r.target.ends_with("/batches/claiming");
        claiming.then(|| refusal(ErrorCode::LibraryFull))
    });
    let hold = server.hold_if(is_claim, true);
    let mut first = Box::pin(a.sync(&server));
    until_reached(&mut first, &hold).await;
    let mut second = connect(&path).await;
    sqlx::query("INSERT INTO books (title, cover) VALUES ('Shirley', ?)")
        .bind(content(3).encode())
        .execute(&mut second)
        .await
        .unwrap();
    let fails_claims = Arc::new(AtomicBool::new(true));
    let fails = fails_claims.clone();
    server.fail_if(move |r| is_claim(r) && fails.load(Ordering::SeqCst));
    let clock = || server.time();
    let replica = Replica::new(registry(1));
    let sent = sync(&mut second, &replica, &*server, &credentials, clock).await;
    assert_eq!(sent.unwrap().files.plain, 1);
    fails_claims.store(false, Ordering::SeqCst);
    hold.release();
    first.await.unwrap();
    let landed = server.log(w.keys.id).len() as u64;
    assert!(server.files(w.keys.id).claimed_at(&y) >= landed);
}

/// An edit this device has not sent may never be: until it is, the log names the file it replaces,
/// which is claimed as any other.
#[tokio::test]
async fn a_file_an_unsent_edit_replaces_is_kept_while_the_log_names_it() {
    for stuck in [Stuck::Full, Stuck::TimesOut] {
        let (mut w, y, _) = landed(1059, false, true, true).await;
        let server = w.server.clone();
        let a = &mut w.devices[0];
        a.run(
            "UPDATE books SET cover = ? WHERE title = 'Persuasion'",
            Some(content(5)),
        )
        .await;
        stuck.begin(&server, w.keys.id, 0);
        assert_kept_while_stuck(&mut w, y, &format!("{stuck:?}")).await;
        // Until the first device is lost with its edit.
        let shown = w.devices[1].shown().await;
        assert!(shown.contains(&content(3)), "{shown:?}");
        stuck.end(&server);
    }
}

/// Applies each envelope in a transaction of its own.
struct OneByOne;

impl Apply for OneByOne {
    fn pace(&self) -> Pace {
        Pace {
            apply: 1,
            ..Pace::default()
        }
    }
}

/// Rebuilds the first device and syncs it, applying each envelope alone.
async fn rebuilt(w: &mut World) -> SyncReport {
    let server = w.server.clone();
    let a = &mut w.devices[0];
    a.replica.uninstall(&mut a.conn).await.unwrap();
    a.run("DELETE FROM books", None).await;
    a.replica.install(&mut a.conn).await.unwrap();
    let clock = || server.time();
    let (conn, own) = (&mut a.conn, &a.credentials);
    sync_with(conn, &a.replica, &*server, own, clock, &mut OneByOne)
        .await
        .unwrap()
}

/// Forgets every record but `y`'s, as a server that deleted the others' files does, and leaves
/// room for no other.
fn no_room_beside(server: &Server, library: LibraryId, y: BlobId) {
    server.with(|s| {
        let files = &mut s.libraries.get_mut(&library).unwrap().files;
        files.claims.retain(|id, _| *id == y);
        assert_eq!(files.records(), 1);
        s.max_records = Some(1);
    });
}

/// A rebuilt device reads again every envelope it sent, and passes through states that refer to
/// files deleted long ago. A server with no room for their records would refuse to have them claimed
/// for good: they are forgotten, so the device settles, and deleting goes on.
#[tokio::test]
async fn files_a_rebuilt_devices_history_no_longer_names_do_not_keep_it_from_settling() {
    for max_ids in [None, Some(1)] {
        let mut w = library(max_ids, 1060).await;
        let server = w.server.clone();
        let id = w.keys.id;
        let y = server.complete_with(id, &w.keys, &content_bytes(3));
        let a = &mut w.devices[0];
        for title in ["Emma", "Persuasion"] {
            let sql = format!("INSERT INTO books (title, cover) VALUES ('{title}', ?)");
            a.run(&sql, Some(content(3))).await;
            a.sync(&server).await.unwrap();
        }
        for k in 20..26 {
            let sql = "UPDATE books SET cover = ? WHERE title = 'Persuasion'";
            a.run(sql, Some(content(k))).await;
            a.sync(&server).await.unwrap();
        }
        a.run(
            "UPDATE books SET cover = NULL WHERE title = 'Persuasion'",
            None,
        )
        .await;
        a.sync(&server).await.unwrap();
        no_room_beside(&server, id, y);
        let report = rebuilt(&mut w).await;
        let head = server.log(id).len() as u64;
        assert_eq!(
            report.files.settled,
            Some(head),
            "{max_ids:?}: {:?}",
            report.files
        );
        assert_eq!(server.files(id).claimed_at(&y), head);
        assert!(unclaimed(&mut w.devices[0].conn).await.is_empty());
    }
}

/// A file another device is still uploading, sent plainly beside one the server has no room to
/// record and replaced since, is claimed by itself before the device forgets it, whichever of its
/// requests about files fails first: another device may have copied the reference and not have sent
/// the copy. The upload then ends, and a retirement every device had settled past before the file
/// was named again arrives only then.
#[tokio::test]
async fn a_file_still_uploading_is_claimed_beside_one_the_server_has_no_room_for() {
    for fails in 0.. {
        let mut w = library(None, 1090).await;
        let server = w.server.clone();
        let id = w.keys.id;
        let y = server.complete_with(id, &w.keys, &content_bytes(3));
        let uploading = |on: bool| {
            server.with(|s| {
                let complete = &mut s.libraries.get_mut(&id).unwrap().files.complete;
                assert!(if on {
                    complete.remove(&y)
                } else {
                    complete.insert(y)
                });
            });
        };
        uploading(true);
        let z = &mut w.devices[1];
        let emma = "INSERT INTO books (title, cover) VALUES ('Emma', ?)";
        z.run(emma, Some(content(3))).await;
        z.sync(&server).await.unwrap();
        z.run("UPDATE books SET cover = ?", Some(content(4))).await;
        for _ in 0..2 {
            for device in &mut w.devices {
                device.sync(&server).await.unwrap();
            }
        }
        let through = server.log(id).len() as u64;
        let settled = server.files(id).settled;
        assert!(settled.len() == 3 && settled.values().all(|at| *at == through));

        server.with(|s| s.max_records = Some(s.libraries[&id].files.records()));
        let a = &mut w.devices[0];
        for (title, k) in [("Persuasion", 3), ("Shirley", 20)] {
            let sql = format!("INSERT INTO books (title, cover) VALUES ('{title}', ?)");
            a.run(&sql, Some(content(k))).await;
        }
        let report = a.sync(&server).await.unwrap();
        assert_eq!((report.files.plain, report.files.settled), (1, None));
        let at = server.log(id).len() as u64;
        let b = &mut w.devices[2];
        b.sync(&server).await.unwrap();
        let copied = "UPDATE books SET cover = (SELECT cover FROM books WHERE title = 'Persuasion')
                       WHERE title = 'Emma'";
        b.run(copied, None).await;
        let z = &mut w.devices[1];
        z.sync(&server).await.unwrap();
        let replaced = "UPDATE books SET cover = NULL WHERE title != 'Emma'";
        z.run(replaced, None).await;
        z.sync(&server).await.unwrap();

        let mut asked = 0;
        let failed = Arc::new(Mutex::new(false));
        let noted = failed.clone();
        server.respond(move |r| {
            asked += usize::from(r.target.contains("/blobs/"));
            let now = r.target.contains("/blobs/") && asked == fails;
            *noted.lock().unwrap() |= now;
            now.then(|| refusal(ErrorCode::Internal))
        });
        let a = &mut w.devices[0];
        for _ in 0..2 {
            a.sync(&server).await.unwrap();
        }
        server.behave();
        assert!(unclaimed(&mut a.conn).await.is_empty(), "{fails}");
        uploading(false);
        server.with(|s| {
            let retirement = support::blobs::Retirement {
                through,
                arrived: s.now,
                device: w.devices[1].credentials.device_id(),
            };
            let files = &mut s.libraries.get_mut(&id).unwrap().files;
            files.retire(y, retirement);
        });
        server.advance(8 * DAY);
        let deleted = server.sweep(id);
        assert!(!deleted.iter().any(|d| d.id == y), "{fails}: {deleted:?}");
        assert!(server.files(id).claimed_at(&y) >= at, "{fails}");
        server.with(|s| s.max_records = None);
        assert_kept(&mut w, y).await;
        for device in &mut w.devices {
            assert!(device.shown().await.contains(&content(3)), "{fails}");
        }
        if fails > 0 && !*failed.lock().unwrap() {
            assert!(fails > 4, "{fails}");
            break;
        }
    }
}

/// So is one the state still refers to, which waits for nothing but the end of its upload: the
/// device is then away as the upload ends and the retirement arrives, and the log names the file.
#[tokio::test]
async fn a_file_still_uploading_that_the_state_refers_to_is_claimed_beside_one_with_no_room() {
    for fails in 0.. {
        let mut w = library(None, 1100).await;
        let server = w.server.clone();
        let id = w.keys.id;
        let y = server.complete_with(id, &w.keys, &content_bytes(3));
        let uploads = |ended: bool| {
            server.with(|s| {
                let complete = &mut s.libraries.get_mut(&id).unwrap().files.complete;
                assert!(if ended {
                    complete.insert(y)
                } else {
                    complete.remove(&y)
                });
            });
        };
        uploads(false);
        let z = &mut w.devices[1];
        let emma = "INSERT INTO books (title, cover) VALUES ('Emma', ?)";
        z.run(emma, Some(content(3))).await;
        z.sync(&server).await.unwrap();
        z.run("UPDATE books SET cover = ?", Some(content(4))).await;
        for _ in 0..2 {
            for device in &mut w.devices {
                device.sync(&server).await.unwrap();
            }
        }
        let through = server.log(id).len() as u64;
        let settled = server.files(id).settled;
        assert!(settled.len() == 3 && settled.values().all(|at| *at == through));

        server.with(|s| s.max_records = Some(s.libraries[&id].files.records()));
        let mut asked = 0;
        let failed = Arc::new(Mutex::new(false));
        let noted = failed.clone();
        server.respond(move |r| {
            asked += usize::from(r.target.contains("/blobs/"));
            let now = r.target.contains("/blobs/") && asked == fails;
            *noted.lock().unwrap() |= now;
            now.then(|| refusal(ErrorCode::Internal))
        });
        let a = &mut w.devices[0];
        for (title, k) in [("Persuasion", 3), ("Shirley", 20)] {
            let sql = format!("INSERT INTO books (title, cover) VALUES ('{title}', ?)");
            a.run(&sql, Some(content(k))).await;
        }
        let report = a.sync(&server).await.unwrap();
        assert_eq!((report.files.plain, report.files.settled), (1, None));
        let at = server.log(id).len() as u64;
        // Where a request failed, the next sync makes it again.
        if fails > 0 {
            a.sync(&server).await.unwrap();
        }
        server.behave();
        let kept = unclaimed(&mut a.conn).await;
        uploads(true);
        server.with(|s| {
            let retirement = support::blobs::Retirement {
                through,
                arrived: s.now,
                device: w.devices[1].credentials.device_id(),
            };
            let files = &mut s.libraries.get_mut(&id).unwrap().files;
            files.retire(y, retirement);
        });
        server.advance(8 * DAY);
        let deleted = server.sweep(id);
        assert!(!deleted.iter().any(|d| d.id == y), "{fails}: {deleted:?}");
        assert!(server.files(id).claimed_at(&y) >= at, "{fails}");
        let missing = w.keys.file_name_key().blob_id(&content(20).hash);
        assert_eq!(kept, [missing.0], "{fails}");
        server.with(|s| s.max_records = None);
        assert_kept(&mut w, y).await;
        if fails > 0 && !*failed.lock().unwrap() {
            assert!(fails > 3, "{fails}");
            break;
        }
    }
}

/// Of many such files at most 64 are claimed by themselves at a look, and the rest at the next
/// ones; one whose claim is refused for another reason than room stays to be claimed, and ends the
/// look. Where the server has room, none is claimed by itself.
#[tokio::test]
async fn many_files_still_uploading_are_claimed_by_themselves_a_part_at_a_time() {
    const MANY: u64 = 150;
    let mut w = library(None, 1102).await;
    let server = w.server.clone();
    let id = w.keys.id;
    for k in 100..100 + MANY {
        let y = server.complete_with(id, &w.keys, &content_bytes(k));
        server.with(|s| {
            let complete = &mut s.libraries.get_mut(&id).unwrap().files.complete;
            assert!(complete.remove(&y));
        });
    }
    server.with(|s| s.max_records = Some(s.libraries[&id].files.records()));
    // How many files each claim of the device named, and whether those of one are refused.
    let claims = Arc::new(Mutex::new(Vec::new()));
    let refusing = Arc::new(AtomicBool::new(true));
    let (noted, refuses) = (claims.clone(), refusing.clone());
    server.respond(move |r| {
        if !r.target.ends_with("/blobs/claim") {
            return None;
        }
        let list: fongo_sync_client::protocol::api::BlobIds =
            serde_json::from_slice(&r.body).unwrap();
        noted.lock().unwrap().push(list.ids.len());
        (list.ids.len() == 1 && refuses.load(Ordering::Relaxed))
            .then(|| refusal(ErrorCode::Internal))
    });
    let alone = || {
        let claims = std::mem::take(&mut *claims.lock().unwrap());
        claims.iter().filter(|n| **n == 1).count()
    };
    let a = &mut w.devices[0];
    for k in std::iter::once(20).chain(100..100 + MANY) {
        let sql = "INSERT INTO books (title, cover) VALUES ('Emma', ?)";
        a.run(sql, Some(content(k))).await;
    }
    let all = usize::try_from(MANY).unwrap() + 1;
    a.sync(&server).await.unwrap();
    assert_eq!(unclaimed(&mut a.conn).await.len(), all);
    assert_eq!(alone(), 1);

    refusing.store(false, Ordering::Relaxed);
    let mut left = all;
    for n in 0.. {
        let report = a.sync(&server).await.unwrap();
        assert_eq!(report.files.settled, None);
        let now = unclaimed(&mut a.conn).await.len();
        // A sync looks twice.
        assert!(alone() <= 128, "{n}");
        assert!(now < left || left == 1, "{n}: {now} of {left}");
        left = now;
        if left == 1 {
            break;
        }
    }
    // The one there is no room for is asked for once a sync, by itself.
    a.sync(&server).await.unwrap();
    alone();
    let missing = w.keys.file_name_key().blob_id(&content(20).hash);
    assert_eq!(unclaimed(&mut a.conn).await, [missing.0]);

    server.with(|s| s.max_records = None);
    for k in [21, 22] {
        let sql = "INSERT INTO books (title, cover) VALUES ('Emma', ?)";
        a.run(sql, Some(content(k))).await;
    }
    let report = a.sync(&server).await.unwrap();
    assert!(report.files.settled.is_some(), "{:?}", report.files);
    assert!(unclaimed(&mut a.conn).await.is_empty());
    // Its own list, of the one file, and no other.
    assert_eq!(alone(), 1);
}

/// Another device still uploads 150 files it named once and gave up, and its sync, which has read the
/// log, asks whether the server holds them, to retire them, but waits for the answer. The first device
/// then names them all, in a library with no room to record one more file, syncs `syncs` times, and is
/// away from then on. The uploads end, the answer comes and the retirements arrive. Gives how many
/// files the log names the server then deletes.
async fn deleted_while_their_claims_wait(syncs: usize) -> usize {
    const MANY: u64 = 150;
    let mut w = library(None, 1110).await;
    let server = w.server.clone();
    let id = w.keys.id;
    let files: BTreeSet<BlobId> = (100..100 + MANY)
        .map(|k| server.complete_with(id, &w.keys, &content_bytes(k)))
        .collect();
    let uploads = |ended: bool| {
        server.with(|s| {
            let complete = &mut s.libraries.get_mut(&id).unwrap().files.complete;
            *complete = if ended {
                files.clone()
            } else {
                BTreeSet::new()
            };
        });
    };
    uploads(false);
    let emma = "INSERT INTO books (title, cover) VALUES ('Emma', ?)";
    let z = &mut w.devices[1];
    for k in 100..100 + MANY {
        z.run(emma, Some(content(k))).await;
    }
    z.sync(&server).await.unwrap();
    z.run("UPDATE books SET cover = NULL", None).await;
    for _ in 0..2 {
        for device in &mut w.devices {
            device.sync(&server).await.unwrap();
        }
    }
    let through = server.log(id).len() as u64;
    let settled = server.files(id).settled;
    assert!(settled.len() == 3 && settled.values().all(|at| *at == through));

    server.advance(DAY);
    server.with(|s| s.max_records = Some(s.libraries[&id].files.records()));
    let (first, others) = w.devices.split_at_mut(1);
    let (a, z) = (&mut first[0], &mut others[0]);
    let hold = server.hold_if(|r| r.target.ends_with("/blobs/query"), false);
    let mut retiring = Box::pin(z.sync(&server));
    until_reached(&mut retiring, &hold).await;
    for k in std::iter::once(20).chain(100..100 + MANY) {
        a.run(emma, Some(content(k))).await;
    }
    for n in 0..syncs {
        let report = a.sync(&server).await.unwrap();
        assert_eq!(report.files.plain > 0, n == 0, "{:?}", report.files);
        assert_eq!(report.files.settled, None);
    }
    uploads(true);
    hold.release();
    let report = retiring.await.unwrap();
    assert_eq!(report.files.retired, files.len());

    server.advance(8 * DAY);
    let deleted = server.sweep(id);
    let named = referred_by_prefix(&envelopes(&server, &w.keys));
    let key = w.keys.file_name_key();
    let named: BTreeSet<BlobId> = (named.last().unwrap().iter())
        .map(|hash| key.blob_id(hash))
        .collect();
    assert!(files.is_subset(&named));
    deleted.iter().filter(|d| named.contains(&d.id)).count()
}

/// A device that syncs once more within the server's wait claims the rest of such files in time.
#[tokio::test]
async fn files_past_the_first_look_are_kept_where_the_device_syncs_again() {
    assert_eq!(deleted_while_their_claims_wait(2).await, 0);
}

/// The log names every such file from the first sync on, so none may be deleted though the device is
/// away after it: it claimed only 64 of them, and a retirement each
/// device had settled past arrives for the rest.
#[tokio::test]
#[ignore = "known loss: of more than 64 files still uploading, those not claimed in one sync can be deleted though the log names them; see production-readiness ledger"]
async fn files_past_the_first_look_are_kept_though_the_device_is_away_after_it() {
    assert_eq!(
        deleted_while_their_claims_wait(1).await,
        0,
        "files the log names were deleted"
    );
}

/// What became of the envelope that names a file the server had no record of, and no room for, by the
/// time the upload of the file begins.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Since {
    /// Its device still keeps the file to claim, and is away.
    Kept,
    /// A later change replaced the reference, so its device forgot the file; a third device had
    /// copied the reference before, and has not sent the copy.
    Forgotten,
}

/// A file named once and given up, whose record the server dropped, is named again in a library with
/// no room to record it, while a sync of the device that holds it, which has read the log, asks
/// whether the server holds the file, to retire it, and waits for the answer. Only then is there room,
/// and the upload begins and ends, and its device, told that it may, lets go of its copy. The
/// retirement, judged before the file was named again, arrives last. Every device settled past it
/// before. Gives whether anyone holds the file once the devices are back.
async fn held_after_a_late_upload(since: Since) -> bool {
    let mut w = library(None, 1111).await;
    let server = w.server.clone();
    let id = w.keys.id;
    let file = content(3);
    let y = w.keys.file_name_key().blob_id(&file.hash);
    let z = &mut w.devices[1];
    z.store.put(&content_bytes(3));
    let emma = "INSERT INTO books (title, cover) VALUES ('Emma', ?)";
    z.run(emma, Some(file)).await;
    z.sync(&server).await.unwrap();
    z.run("UPDATE books SET cover = NULL", None).await;
    for _ in 0..2 {
        for device in &mut w.devices {
            device.sync(&server).await.unwrap();
        }
    }
    server.with(|s| s.caps.blob_incomplete_days = Some(2));
    server.advance(3 * DAY);
    server.sweep(id);
    assert_eq!(server.files(id).records(), 0);
    let villette = "INSERT INTO books (title) VALUES ('Villette')";
    w.devices[0].run(villette, None).await;
    for _ in 0..2 {
        for device in &mut w.devices {
            device.sync(&server).await.unwrap();
        }
    }
    let through = server.log(id).len() as u64;
    let files = server.files(id);
    assert!(files.floor < through);
    assert!(files.settled.len() == 3 && files.settled.values().all(|at| *at == through));

    server.advance(DAY);
    server.with(|s| s.max_records = Some(0));
    let (first, others) = w.devices.split_at_mut(1);
    let (z, b) = others.split_at_mut(1);
    let (a, z, b) = (&mut first[0], &mut z[0], &mut b[0]);
    let (path, credentials, store) = (z.path.clone(), z.credentials.clone(), z.store.clone());
    let hold = server.hold_if(|r| r.target.ends_with("/blobs/query"), false);
    let mut retiring = Box::pin(z.sync(&server));
    until_reached(&mut retiring, &hold).await;

    let named = "INSERT INTO books (title, cover) VALUES ('Persuasion', ?)";
    a.run(named, Some(file)).await;
    assert_eq!(a.sync(&server).await.unwrap().files.plain, 1);
    assert_eq!(unclaimed(&mut a.conn).await, [y.0]);
    if since == Since::Forgotten {
        b.sync(&server).await.unwrap();
        let copied = "UPDATE books SET cover = (SELECT cover FROM books WHERE title = 'Persuasion')
                       WHERE title = 'Emma'";
        b.run(copied, None).await;
        let replaced = "UPDATE books SET cover = NULL WHERE title = 'Persuasion'";
        a.run(replaced, None).await;
        a.sync(&server).await.unwrap();
        assert!(unclaimed(&mut a.conn).await.is_empty());
    }

    server.with(|s| s.max_records = None);
    let mut beside = connect(&path).await;
    let replica = Replica::new(registry(1));
    let clock = || server.time();
    let sent = upload(
        &mut beside,
        &replica,
        &*server,
        &credentials,
        &store,
        clock,
        9,
    );
    assert_eq!(sent.await.unwrap().done, 1);
    let asked = [file.hash];
    let advice = may_drop(&mut beside, &replica, &*server, &credentials, clock, &asked);
    assert_eq!(advice.await.unwrap(), [true]);
    store.evict(&file);
    hold.release();
    assert_eq!(retiring.await.unwrap().files.retired, 1);
    assert_eq!(server.files(id).retired.last().unwrap().1.through, through);

    server.advance(8 * DAY);
    server.sweep(id);
    for _ in 0..2 {
        for device in &mut w.devices {
            device.sync(&server).await.unwrap();
        }
    }
    for device in &mut w.devices {
        assert!(device.shown().await.contains(&file), "{since:?}");
    }
    server.files(id).is_complete(&y) || w.devices.iter().any(|d| d.store.holds(&file))
}

/// A device that still keeps a file to claim when its upload begins and ends, and is away for the
/// server's wait, finds the file there when it is back: the log names it all along.
#[tokio::test]
#[ignore = "known loss: a file uploaded while the claim of it still waits for room is deleted under an older retirement; see production-readiness ledger"]
async fn a_file_uploaded_while_the_claim_of_it_waits_for_room_is_kept() {
    assert!(
        held_after_a_late_upload(Since::Kept).await,
        "nobody holds a file every device shows"
    );
}

/// So does one that had copied the reference from an envelope whose device has forgotten the file.
#[tokio::test]
#[ignore = "known loss: an upload that begins and ends after the id was forgotten is deleted under an older retirement while a copied reference is unsent; see production-readiness ledger"]
async fn a_file_uploaded_after_the_claim_of_it_was_forgotten_is_kept() {
    assert!(
        held_after_a_late_upload(Since::Forgotten).await,
        "nobody holds a file every device shows"
    );
}

/// A temporary limit on claiming keeps no file from being retired, which is what makes the room the
/// claims wait for, whether it is met claiming a list or a file by itself. It is still reported, and
/// the files stay to be claimed.
#[tokio::test]
async fn a_rate_limited_claim_keeps_no_file_from_being_retired() {
    for alone in [true, false] {
        let mut w = library(None, 1103).await;
        let server = w.server.clone();
        let id = w.keys.id;
        let old = w.keys.file_name_key().blob_id(&content(1).hash);
        let a = &mut w.devices[0];
        let sql = "INSERT INTO books (title, cover) VALUES ('Emma', ?)";
        a.run(sql, Some(content(1))).await;
        a.sync(&server).await.unwrap();
        server.complete_directly(id, old);
        a.run("UPDATE books SET cover = NULL", None).await;
        a.run(sql, Some(content(2))).await;
        a.run(sql, Some(content(3))).await;
        server.with(|s| s.max_records = Some(s.libraries[&id].files.records()));
        server.rate_limit_if(move |r| {
            r.target.ends_with("/blobs/claim") && {
                let list: fongo_sync_client::protocol::api::BlobIds =
                    serde_json::from_slice(&r.body).unwrap();
                (list.ids.len() == 1) == alone
            }
        });
        for retired in [1, 0] {
            let report = a.sync(&server).await.unwrap();
            assert!(report.files.failed.is_some(), "{alone}: {report:?}");
            assert_eq!(report.files.retired, retired, "{alone}: {report:?}");
            assert_eq!(report.files.settled, None, "{alone}");
            assert!(server.files(id).retirements.contains_key(&old), "{alone}");
            assert_eq!(unclaimed(&mut a.conn).await.len(), 2, "{alone}");
        }
    }
}

/// Files the server has no room to record keep the device from settling, but not the others it has
/// to claim from being claimed, in the same list or in one after theirs.
#[tokio::test]
async fn a_file_beside_ones_the_server_has_no_room_for_is_claimed() {
    for max_ids in [None, Some(3), Some(1)] {
        let mut w = library(max_ids, 1061).await;
        let server = w.server.clone();
        let id = w.keys.id;
        let y = server.complete_with(id, &w.keys, &content_bytes(3));
        let key = w.keys.file_name_key();
        let before = (20..26).filter(|&k| key.blob_id(&content(k).hash) < y);
        assert!(before.count() > 0);
        let a = &mut w.devices[0];
        for k in [3, 20, 21, 22, 23, 24, 25] {
            let sql = "INSERT INTO books (title, cover) VALUES ('Emma', ?)";
            a.run(sql, Some(content(k))).await;
            a.sync(&server).await.unwrap();
        }
        no_room_beside(&server, id, y);
        let head = server.log(id).len() as u64;
        let report = rebuilt(&mut w).await;
        assert_eq!(report.files.refused, Some(ErrorCode::LibraryFull));
        assert_eq!(report.files.settled, None);
        assert_eq!(server.files(id).claimed_at(&y), head, "{max_ids:?}");
        let a = &mut w.devices[0];
        assert_eq!(unclaimed(&mut a.conn).await.len(), 6);
        server.with(|s| s.max_records = None);
        let report = a.sync(&server).await.unwrap();
        assert_eq!(report.files.settled, Some(head), "{:?}", report.files);
        assert!(unclaimed(&mut a.conn).await.is_empty());
    }
}

/// A file every device settled past the retirement of, sent again plainly beside ones the server
/// has no room to record, is claimed by itself, in the same list as theirs or in one after it:
/// their refusal, sync after sync, would otherwise leave it to be deleted.
#[tokio::test]
async fn a_file_sent_plainly_beside_ones_the_server_has_no_room_for_is_claimed() {
    for max_ids in [None, Some(2)] {
        let mut w = library(max_ids, 1070).await;
        let server = w.server.clone();
        let id = w.keys.id;
        let y = server.complete_with(id, &w.keys, &content_bytes(3));
        let key = w.keys.file_name_key();
        let before = (20..60).filter(|&k| key.blob_id(&content(k).hash) < y);
        let unknown: Vec<u64> = before.take(2).chain(60..64).collect();
        assert_eq!(unknown.len(), 6, "two of them in a list before its own");
        let z = &mut w.devices[1];
        z.run(
            "INSERT INTO books (title, cover) VALUES ('Emma', ?)",
            Some(content(3)),
        )
        .await;
        z.sync(&server).await.unwrap();
        z.run("UPDATE books SET cover = NULL", None).await;
        for _ in 0..3 {
            for device in &mut w.devices {
                device.sync(&server).await.unwrap();
            }
        }
        server.with(|s| s.max_records = Some(s.libraries[&id].files.records()));
        let a = &mut w.devices[0];
        for k in [3].iter().chain(&unknown) {
            let sql = "INSERT INTO books (title, cover) VALUES ('Shirley', ?)";
            a.run(sql, Some(content(*k))).await;
        }
        let report = a.sync(&server).await.unwrap();
        assert!(report.files.plain > 0, "{max_ids:?}: {:?}", report.files);
        assert_eq!(report.files.refused, Some(ErrorCode::LibraryFull));
        assert_eq!(report.files.settled, None);
        assert_eq!(unclaimed(&mut a.conn).await.len(), 6, "{max_ids:?}");
        for _ in 0..2 {
            for device in &mut w.devices {
                device.sync(&server).await.unwrap();
            }
            server.advance(2 * DAY);
            let deleted = server.sweep(id);
            assert!(
                !deleted.iter().any(|d| d.id == y),
                "{max_ids:?}: {deleted:?}"
            );
        }
        server.with(|s| s.max_records = None);
        let report = w.devices[0].sync(&server).await.unwrap();
        assert!(report.files.settled.is_some(), "{:?}", report.files);
        assert!(unclaimed(&mut w.devices[0].conn).await.is_empty());
    }
}

/// A claim answered only once another sync claimed the same file, settled past its retirement and
/// sent it plainly again leaves it to claim: what is kept then is not what the claim read.
#[tokio::test]
async fn a_claim_answered_late_leaves_the_file_sent_again_since_to_claim() {
    let mut w = library(None, 1071).await;
    let server = w.server.clone();
    let id = w.keys.id;
    let y = server.complete_with(id, &w.keys, &content_bytes(3));
    let (first, others) = w.devices.split_at_mut(1);
    let a = &mut first[0];
    let (path, credentials) = (a.path.clone(), a.credentials.clone());
    a.run(
        "INSERT INTO books (title, cover) VALUES ('Emma', ?)",
        Some(content(3)),
    )
    .await;
    server.respond(|r| {
        let claiming = r.target.ends_with("/batches/claiming");
        claiming.then(|| refusal(ErrorCode::LibraryFull))
    });
    let hold = server.hold_if(is_claim, true);
    let mut late = Box::pin(a.sync(&server));
    until_reached(&mut late, &hold).await;

    let mut second = connect(&path).await;
    let replica = Replica::new(registry(1));
    let clock = || server.time();
    let synced = sync(&mut second, &replica, &*server, &credentials, clock).await;
    assert_eq!(synced.unwrap().files.claimed, 1);
    others[0].sync(&server).await.unwrap();
    others[0].run("UPDATE books SET cover = NULL", None).await;
    for _ in 0..3 {
        for device in others.iter_mut() {
            device.sync(&server).await.unwrap();
        }
        let synced = sync(&mut second, &replica, &*server, &credentials, clock).await;
        synced.unwrap();
    }
    sqlx::query("INSERT INTO books (title, cover) VALUES ('Shirley', ?)")
        .bind(content(3).encode())
        .execute(&mut second)
        .await
        .unwrap();
    server.fail_if(is_claim);
    let sent = sync(&mut second, &replica, &*server, &credentials, clock).await;
    assert_eq!(sent.unwrap().files.plain, 1);
    let landed = server.log(id).len() as u64;
    assert_eq!(unclaimed(&mut second).await, [y.0.to_vec()]);
    hold.release();
    let _ = late.await;
    assert_eq!(unclaimed(&mut second).await, [y.0.to_vec()], "still kept");

    server.behave();
    for _ in 0..2 {
        for device in &mut w.devices {
            device.sync(&server).await.unwrap();
        }
        server.advance(2 * DAY);
        let deleted = server.sweep(id);
        assert!(!deleted.iter().any(|d| d.id == y), "{deleted:?}");
    }
    assert!(server.files(id).claimed_at(&y) >= landed);
}

/// Whichever request of a sync the application rebuilds the device during, those that claim files,
/// retire one and report the position settled at included, what the sync learns from the answer
/// is not written into the rebuilt database, whose own file is claimed and settled past in turn.
#[tokio::test]
async fn a_rebuild_during_any_request_about_files_is_left_alone_by_the_sync() {
    let during = rebuilt_during_requests_about_files(false).await;
    for request in [
        "capabilities",
        "batches",
        "claiming",
        "claim",
        "query",
        "retire",
        "settled",
    ] {
        assert!(during.contains(request), "{request} is not in {during:?}");
    }
}

/// So where the server has no room for the claims of the envelope being sent, which then goes
/// without them once they are recorded to be made.
#[tokio::test]
async fn a_rebuild_while_an_envelopes_claims_are_refused_is_left_alone_by_the_sync() {
    let during = rebuilt_during_requests_about_files(true).await;
    for request in ["claiming", "batches", "claim"] {
        assert!(during.contains(request), "{request} is not in {during:?}");
    }
}

/// The last parts of the requests a sync was held at, each held in turn while the device was
/// rebuilt. With `refusing` the server refuses the claims that sync sends an envelope with.
async fn rebuilt_during_requests_about_files(refusing: bool) -> BTreeSet<String> {
    let mut during = BTreeSet::new();
    for n in 1.. {
        let mut w = library(None, 1012).await;
        let server = w.server.clone();
        let key = w.keys.file_name_key();
        let a = &mut w.devices[0];
        a.run(
            "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?)",
            Some(content(1)),
        )
        .await;
        a.sync(&server).await.unwrap();
        server.complete_directly(w.keys.id, key.blob_id(&content(1).hash));
        // Appended without its claim, so that the next sync claims it.
        server.set_blobs(false);
        a.run(
            "INSERT INTO books (title, cover) VALUES ('Persuasion', ?)",
            Some(content(2)),
        )
        .await;
        a.sync(&server).await.unwrap();
        server.set_blobs(true);
        a.run(
            "UPDATE books SET cover = ? WHERE title = 'Middlemarch'",
            Some(content(4)),
        )
        .await;

        if refusing {
            server.respond(|r| {
                let claiming = r.target.ends_with("/batches/claiming");
                claiming.then(|| Response {
                    status: ErrorCode::LibraryFull.status(),
                    headers: vec![("content-type".into(), "application/json".into())],
                    body: serde_json::to_vec(&ErrorBody::new(ErrorCode::LibraryFull)).unwrap(),
                })
            });
        }
        let mut seen = 0;
        let nth = move |_: &Request| {
            seen += 1;
            seen == n
        };
        let hold = server.hold_if(nth, true);
        let (path, credentials) = (a.path.clone(), a.credentials.clone());
        let mut old = Box::pin(a.sync(&server));
        let ended = tokio::select! {
            biased;
            ended = &mut old => Some(ended),
            () = hold.reached() => None,
        };
        if let Some(ended) = ended {
            ended.unwrap();
            break;
        }
        let target = server.with(|s| s.requests.last().unwrap().1.clone());
        let last = target.split('?').next().unwrap().rsplit('/').next();
        during.insert(last.unwrap().to_string());
        server.behave();

        let mut second = connect(&path).await;
        let replica = Replica::new(registry(1));
        replica.uninstall(&mut second).await.unwrap();
        sqlx::query("DELETE FROM books")
            .execute(&mut second)
            .await
            .unwrap();
        replica.install(&mut second).await.unwrap();
        sqlx::query("INSERT INTO books (title, cover) VALUES ('Emma', ?)")
            .bind(content(3).encode())
            .execute(&mut second)
            .await
            .unwrap();
        // A sync since records the new book as being sent, and is cut off before it is.
        {
            let appending = server.hold_if(|r| r.target.ends_with("/batches/claiming"), false);
            let clock = || server.time();
            let mut cut = Box::pin(sync(&mut second, &replica, &*server, &credentials, clock));
            until_reached(&mut cut, &appending).await;
        }
        server.behave();
        let version = "PRAGMA main.data_version";
        let before: i64 = sqlx::query_scalar(version)
            .fetch_one(&mut second)
            .await
            .unwrap();
        hold.release();
        // The rows went through before the requests about files, so a sync that fails there says
        // so in its report.
        match old.await {
            Err(error) => assert!(matches!(error, Error::ResolvedMeanwhile), "{n}: {error:?}"),
            Ok(report) => assert!(report.files.failed.is_some(), "{n}, {target}: {report:?}"),
        }
        let after: i64 = sqlx::query_scalar(version)
            .fetch_one(&mut second)
            .await
            .unwrap();
        assert_eq!(after, before, "written during {target}");

        let a = &mut w.devices[0];
        let report = a.sync(&server).await.unwrap();
        let head = server.log(w.keys.id).len() as u64;
        assert_eq!(a.cursor().await, head, "{target}");
        assert_eq!(report.files.settled, Some(head), "{target}");
        let titles: Vec<String> = sqlx::query_scalar("SELECT title FROM books ORDER BY title")
            .fetch_all(&mut a.conn)
            .await
            .unwrap();
        assert_eq!(titles, ["Emma", "Middlemarch", "Persuasion"], "{target}");
        let emma = envelopes(&server, &w.keys)
            .iter()
            .flatten()
            .filter(|c| reference(&c.value) == Some(content(3)))
            .count();
        assert_eq!(emma, 1, "{target}");
        let files = server.files(w.keys.id);
        assert!(files.claims.contains_key(&key.blob_id(&content(3).hash)));
    }
    during
}

/// Carries a device's requests; before the first whose target ends with `at`, runs `sql` on a
/// second connection to the device's database.
struct Hooked {
    server: Arc<Server>,
    at: &'static str,
    sql: tokio::sync::Mutex<Option<(SqliteConnection, &'static str)>>,
}

impl Transport for Hooked {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        if request.target.ends_with(self.at)
            && let Some((mut conn, sql)) = self.sql.lock().await.take()
        {
            sqlx::query(sql).execute(&mut conn).await.unwrap();
        }
        self.server.send(request).await
    }
}

/// A device with a candidate due, complete on the server, and a sync through `hooked`.
async fn due_candidate(seed: u64, at: &'static str, sql: &'static str) -> (World, SyncReport) {
    let mut w = library(None, seed).await;
    let server = w.server.clone();
    let one = w.keys.file_name_key().blob_id(&content(1).hash);
    let a = &mut w.devices[0];
    a.run(
        "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?)",
        Some(content(1)),
    )
    .await;
    a.sync(&server).await.unwrap();
    server.complete_directly(w.keys.id, one);
    a.run("UPDATE books SET cover = NULL", None).await;
    let wire = Hooked {
        server: server.clone(),
        at,
        sql: tokio::sync::Mutex::new(Some((connect(&a.path).await, sql))),
    };
    let clock = || server.time();
    let report = sync(&mut a.conn, &a.replica, &wire, &a.credentials, clock)
        .await
        .unwrap();
    assert!(wire.sql.lock().await.is_none(), "the hook ran");
    (w, report)
}

/// A write on another connection after the state was read keeps the sync from reporting that it
/// has settled; a retirement, a fact about the changes through the cursor, still goes.
#[tokio::test]
async fn a_write_after_the_state_was_read_keeps_the_settled_report_back() {
    let (_w, report) = due_candidate(
        1010,
        "/blobs/query",
        "INSERT INTO books (title) VALUES ('Emma')",
    )
    .await;
    assert_eq!((report.files.retired, report.files.settled), (1, None));
}

/// Carries a device's requests, and notes when the first query about files goes.
struct Queried {
    server: Arc<Server>,
    seen: AtomicBool,
}

impl Transport for Queried {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        if request.target.ends_with("/blobs/query") {
            self.seen.store(true, Ordering::Relaxed);
        }
        self.server.send(request).await
    }
}

/// An application that writes a row at its first turn after the query, on the sync's connection.
struct WritesAfterTheQuery<'a> {
    seen: &'a AtomicBool,
    wrote: bool,
}

impl Apply for WritesAfterTheQuery<'_> {
    async fn between(&mut self, conn: &mut SqliteConnection) -> Result<(), Error> {
        if self.seen.load(Ordering::Relaxed) && !self.wrote {
            sqlx::query("INSERT INTO books (title) VALUES ('Emma')")
                .execute(conn)
                .await?;
            self.wrote = true;
        }
        Ok(())
    }
}

/// So does a write the application makes on the sync's own connection, in a turn it is given
/// between that read and the report; the next sync sends the write and reports.
#[tokio::test]
async fn a_write_made_in_between_after_the_state_was_read_keeps_the_settled_report_back() {
    let mut w = library(None, 1019).await;
    let server = w.server.clone();
    let id = w.keys.id;
    let one = w.keys.file_name_key().blob_id(&content(1).hash);
    let a = &mut w.devices[0];
    a.run(
        "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?)",
        Some(content(1)),
    )
    .await;
    a.sync(&server).await.unwrap();
    server.complete_directly(id, one);
    a.run("UPDATE books SET cover = NULL", None).await;
    let wire = Queried {
        server: server.clone(),
        seen: AtomicBool::new(false),
    };
    let mut writes = WritesAfterTheQuery {
        seen: &wire.seen,
        wrote: false,
    };
    let clock = || server.time();
    let report = sync_with(
        &mut a.conn,
        &a.replica,
        &wire,
        &a.credentials,
        clock,
        &mut writes,
    )
    .await
    .unwrap();
    assert!(writes.wrote, "the application wrote after the query");
    assert_eq!((report.files.retired, report.files.settled), (1, None));
    let report = a.sync(&server).await.unwrap();
    let head = server.log(id).len() as u64;
    assert_eq!((report.sent > 0, report.files.settled), (true, Some(head)));
}

/// A fault stored by another connection after the state was read stops retiring and settling.
#[tokio::test]
async fn a_fault_stored_after_the_state_was_read_stops_retiring_and_settling() {
    let (w, report) = due_candidate(
        1011,
        "/blobs/query",
        "UPDATE fongo_client_state SET fault_kind = 2, fault_seq = 1",
    )
    .await;
    assert_eq!((report.files.retired, report.files.settled), (0, None));
    assert!(w.server.files(w.keys.id).retired.is_empty());
}

/// An envelope recorded by an earlier layout, which kept no record of its claims, that the pull
/// finds landed has its files claimed before the device settles.
#[tokio::test]
async fn an_earlier_layouts_envelope_found_landed_has_its_files_claimed() {
    let mut w = library(None, 1012).await;
    let server = w.server.clone();
    let id = w.keys.id;
    let y = w.keys.file_name_key().blob_id(&content(3).hash);
    server.set_blobs(false);
    let a = &mut w.devices[0];
    a.run(
        "INSERT INTO books (title, cover) VALUES ('Emma', ?)",
        Some(content(3)),
    )
    .await;
    server.lose_if(|r| r.method == Method::Post && r.target.ends_with("/batches"));
    assert!(matches!(a.sync(&server).await, Err(Error::Transport(_))));
    server.behave();
    let at = server.log(id).len() as u64;
    for sql in [
        "UPDATE fongo_client_state SET sending_claims = NULL",
        "DELETE FROM fongo_client_unclaimed",
    ] {
        sqlx::query(sql).execute(&mut a.conn).await.unwrap();
    }
    server.set_blobs(true);
    let report = a.sync(&server).await.unwrap();
    assert_eq!(server.log(id).len() as u64, at, "found, not sent again");
    assert_eq!(report.files.settled, Some(at));
    let claimed = server.files(id).claims.get(&y).map(|c| c.0);
    assert!(
        claimed >= Some(at),
        "Y, appended plainly at {at}, was claimed at {claimed:?}"
    );
}

/// An envelope recorded with more ids than the server now takes in one list is sealed again
/// under the new limit, every part with its claims, not appended without them.
#[tokio::test]
async fn an_envelope_naming_more_ids_than_the_server_now_takes_is_sealed_again() {
    let mut w = library(None, 1013).await;
    let server = w.server.clone();
    let id = w.keys.id;
    let a = &mut w.devices[0];
    for k in 0..3 {
        a.run(
            "INSERT INTO books (title, cover) VALUES ('Emma', ?)",
            Some(content(k)),
        )
        .await;
    }
    server.fail_if(|r| r.target.ends_with("/batches/claiming"));
    assert!(matches!(a.sync(&server).await, Err(Error::Transport(_))));
    server.behave();
    server.with(|s| s.caps.max_query_ids = Some(1));
    let report = a.sync(&server).await.unwrap();
    assert_eq!((report.files.plain, report.files.claimed), (0, 3));
    assert_eq!(server.log(id).len(), 3);
}

/// A device that resolved a fault in the log by resending everything holds changes from a log
/// the server no longer serves, so it counts as having skipped an envelope.
#[tokio::test]
async fn resolving_a_fault_by_resending_everything_counts_as_having_skipped() {
    let mut w = library(None, 1014).await;
    let server = w.server.clone();
    let a = &mut w.devices[0];
    a.run(
        "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?)",
        Some(content(1)),
    )
    .await;
    a.sync(&server).await.unwrap();
    sqlx::query("UPDATE fongo_client_state SET fault_kind = 2, fault_seq = 1")
        .execute(&mut a.conn)
        .await
        .unwrap();
    let library = a.library();
    fongo_sync_client::resend_all(&mut a.conn, &a.replica, library)
        .await
        .unwrap();
    let report = a.sync(&server).await.unwrap();
    assert!(report.files.skipped, "{report:?}");
}

/// A server restored from a backup may hold a shorter log, and an older record of where each
/// device settled. A device that resends everything into it reports where it settles in that log,
/// below where it settled in the longer one, so that files retired since can be deleted.
#[tokio::test]
async fn a_device_settles_again_after_resending_into_a_shorter_log() {
    let mut w = library(None, 1020).await;
    let server = w.server.clone();
    let id = w.keys.id;
    let a = &mut w.devices[0];
    for title in ["Middlemarch", "Emma", "Persuasion"] {
        let sql = format!("INSERT INTO books (title, cover) VALUES ('{title}', ?)");
        a.run(&sql, Some(content(1))).await;
        a.sync(&server).await.unwrap();
    }
    let me = a.credentials.device_id();
    assert_eq!(server.files(id).settled.get(&me), Some(&3));
    server.roll_back(id, 1);
    server.with(|s| {
        let files = &mut s.libraries.get_mut(&id).unwrap().files;
        files.settled.insert(me, 1);
    });
    assert!(matches!(a.sync(&server).await, Err(Error::LogFault(_))));
    fongo_sync_client::resend_all(&mut a.conn, &a.replica, id)
        .await
        .unwrap();
    let report = a.sync(&server).await.unwrap();
    let head = server.log(id).len() as u64;
    assert!(head < 3, "the log is still shorter than it was: {head}");
    assert_eq!(report.files.settled, Some(head));
    assert_eq!(server.files(id).settled.get(&me), Some(&head));
}

/// A server can allow more ids than fit comfortably in one request or
/// one SQLite read. Leave the rest of the candidates for the next sync.
#[tokio::test]
async fn a_large_server_limit_keeps_retirement_checks_bounded() {
    let mut w = library(Some(u32::MAX), 1018).await;
    let server = w.server.clone();
    let a = &mut w.devices[0];
    a.run("INSERT INTO books (title) VALUES ('Middlemarch')", None)
        .await;
    a.sync(&server).await.unwrap();
    sqlx::query(
        "WITH RECURSIVE files(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM files WHERE n < 4001)
         INSERT INTO fongo_client_retiring (library, hash, since)
         SELECT ?1, CAST(printf('%032x', n) AS BLOB), ?2 FROM files",
    )
    .bind(&a.library().0[..])
    .bind(server.time() as i64)
    .execute(&mut a.conn)
    .await
    .unwrap();
    let sizes = Arc::new(Mutex::new(Vec::new()));
    let seen = sizes.clone();
    server.respond(move |request| {
        if request.target.ends_with("/blobs/query") {
            let list: fongo_sync_client::protocol::api::BlobIds =
                serde_json::from_slice(&request.body).unwrap();
            seen.lock().unwrap().push(list.ids.len());
        }
        None
    });
    a.sync(&server).await.unwrap();
    assert_eq!(*sizes.lock().unwrap(), [1000; 4]);
    a.sync(&server).await.unwrap();
    assert_eq!(*sizes.lock().unwrap(), [1000, 1000, 1000, 1000, 1]);
    let left: i64 =
        sqlx::query_scalar("SELECT count(*) FROM fongo_client_retiring WHERE sent_at IS NULL")
            .fetch_one(&mut a.conn)
            .await
            .unwrap();
    assert_eq!(left, 0);
}

/// Compare SQLite work on the same idle library before and after filling
/// its retirement queue. Exclude the one-time cost of building the index.
#[tokio::test]
async fn idle_sync_skips_retirement_candidates_waiting_for_tomorrow() {
    use std::sync::atomic::AtomicUsize;

    async fn work(device: &mut Device, server: &Server) -> usize {
        let ticks = Arc::new(AtomicUsize::new(0));
        let count = ticks.clone();
        device
            .conn
            .lock_handle()
            .await
            .unwrap()
            .set_progress_handler(100, move || {
                count.fetch_add(1, Ordering::Relaxed);
                true
            });
        let report = device.sync(server).await.unwrap();
        device
            .conn
            .lock_handle()
            .await
            .unwrap()
            .remove_progress_handler();
        assert_eq!(report.files.retired, 0);
        ticks.load(Ordering::Relaxed)
    }

    let mut w = library(Some(1), 1017).await;
    let server = w.server.clone();
    let a = &mut w.devices[0];
    a.sync(&server).await.unwrap();
    let empty = work(a, &server).await;
    sqlx::query(
        "WITH RECURSIVE files(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM files WHERE n < 20000)
         INSERT INTO fongo_client_retiring (library, hash, since, sent_at)
         SELECT ?1, CAST(printf('%032x', n) AS BLOB), ?2, ?2 FROM files",
    )
    .bind(&a.library().0[..])
    .bind(server.time() as i64)
    .execute(&mut a.conn)
    .await
    .unwrap();
    a.sync(&server).await.unwrap();
    let waiting = work(a, &server).await;
    eprintln!("SQLite ticks per idle sync: {empty} empty, {waiting} waiting");
    assert!(
        waiting < empty + 100,
        "idle sync scanned the retirement queue"
    );
}

/// The server may finish an upload after the last reference went away.
/// A check made on a fast clock must not hide that file for years.
#[tokio::test]
async fn a_clock_correction_rechecks_a_missing_retirement_candidate() {
    let mut w = library(None, 1016).await;
    let server = w.server.clone();
    let file = content(1);
    let id = w.keys.file_name_key().blob_id(&file.hash);
    let a = &mut w.devices[0];
    a.run(
        "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?)",
        Some(file),
    )
    .await;
    a.sync(&server).await.unwrap();
    a.run("UPDATE books SET cover = NULL", None).await;
    assert_eq!(a.sync(&server).await.unwrap().files.retired, 0);
    let now = server.time();
    server.advance(365 * DAY);
    assert_eq!(a.sync(&server).await.unwrap().files.retired, 0);
    let checked: i64 =
        sqlx::query_scalar("SELECT sent_at FROM fongo_client_retiring WHERE hash = ?")
            .bind(&file.hash.0[..])
            .fetch_one(&mut a.conn)
            .await
            .unwrap();
    assert_eq!(checked, server.time() as i64);
    server.with(|s| s.now = now);
    server.complete_directly(w.keys.id, id);
    assert_eq!(a.sync(&server).await.unwrap().files.retired, 1);
    assert!(server.files(w.keys.id).retirements.contains_key(&id));
    server.advance(DAY - 1);
    assert_eq!(a.sync(&server).await.unwrap().files.retired, 0);
    server.advance(1);
    assert_eq!(a.sync(&server).await.unwrap().files.retired, 1);
}

/// A temporary limit met partway through retiring keeps the retirements the server accepted
/// before it: the next sync sends only the rest.
#[tokio::test]
async fn retirements_accepted_before_a_rate_limit_are_kept() {
    let mut w = library(None, 1015).await;
    let server = w.server.clone();
    let key = w.keys.file_name_key();
    let a = &mut w.devices[0];
    for (title, k) in [("Middlemarch", 1), ("Persuasion", 2)] {
        a.run(
            &format!("INSERT INTO books (title, cover) VALUES ('{title}', ?)"),
            Some(content(k)),
        )
        .await;
    }
    a.sync(&server).await.unwrap();
    for k in [1, 2] {
        server.complete_directly(w.keys.id, key.blob_id(&content(k).hash));
    }
    a.run("UPDATE books SET cover = NULL", None).await;
    server.with(|s| s.caps.max_query_ids = Some(1));
    let is_retire = |target: &str| target.ends_with("/blobs/retire");
    let mut retires = 0;
    server.rate_limit_if(move |r| {
        retires += usize::from(is_retire(&r.target));
        is_retire(&r.target) && retires == 2
    });
    let report = a.sync(&server).await.unwrap();
    assert!(report.files.failed.is_some(), "{report:?}");
    assert_eq!(report.files.refused, None, "{report:?}");
    server.behave();
    assert_eq!(server.files(w.keys.id).retired.len(), 1);
    let before = server.with(|s| s.requests.len());
    let report = a.sync(&server).await.unwrap();
    assert_eq!(report.files.retired, 1, "{report:?}");
    let sent = server.with(|s| {
        s.requests[before..]
            .iter()
            .filter(|(_, t)| is_retire(t))
            .count()
    });
    assert_eq!(sent, 1);
    assert_eq!(server.files(w.keys.id).retired.len(), 2);
}

/// A row held back for its size whose pending write names a file: the file is not claimed while
/// the row is held, the old one it replaces is neither retired nor its record settled past, as
/// the held write is pending, and once the row is sent the new file is claimed with it.
#[tokio::test]
async fn a_row_held_for_its_size_claims_its_file_only_when_it_is_sent() {
    let mut w = library(None, 1100).await;
    let server = w.server.clone();
    server.with(|s| s.caps.max_batch_bytes = Some(400));
    let key = w.keys.file_name_key();
    let (one, two) = (key.blob_id(&content(1).hash), key.blob_id(&content(2).hash));
    let a = &mut w.devices[0];
    a.run(
        "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?)",
        Some(content(1)),
    )
    .await;
    let report = a.sync(&server).await.unwrap();
    assert_eq!(report.files.claimed, 1);
    server.complete_directly(w.keys.id, one);
    a.sync(&server).await.unwrap();
    let settled = server.files(w.keys.id).settled.clone();
    a.run(
        &format!("UPDATE books SET title = '{}', cover = ?", "x".repeat(500)),
        Some(content(2)),
    )
    .await;
    for _ in 0..2 {
        let report = a.sync(&server).await.unwrap();
        assert_eq!(report.applied.too_large.len(), 1, "{report:#?}");
        assert_eq!(report.sent, 0);
        assert_eq!(
            (
                report.files.claimed,
                report.files.settled,
                report.files.retired
            ),
            (0, None, 0),
            "{report:#?}"
        );
        let settling = a.replica.settling(&mut a.conn).await.unwrap();
        assert!(settling.pending);
        assert!(!settling.claim.contains(&content(2)));
        assert!(!server.files(w.keys.id).claims.contains_key(&two));
        assert_eq!(server.files(w.keys.id).settled, settled);
        assert!(server.files(w.keys.id).retired.is_empty());
    }
    a.run("UPDATE books SET title = 'Middlemarch'", None).await;
    let report = a.sync(&server).await.unwrap();
    assert!(report.applied.too_large.is_empty(), "{report:#?}");
    assert_eq!(report.files.claimed, 1, "{report:#?}");
    assert!(server.files(w.keys.id).claims.contains_key(&two));
}
