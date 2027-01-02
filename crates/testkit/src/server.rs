//! [`TestServer`]: a sync server in memory that follows the protocol, and can be told to fail.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fongo_sync_client::protocol::api::{
    AddDevice, Appended, BatchPage, BlobDigest, BlobIds, BlobInfo, BlobState, Capabilities,
    ClaimingAppend, CompleteBlob, CompleteBlobs, CreateLibrary, DeviceRecord, Devices, Entitlement,
    ErrorBody, ErrorCode, HaveChunk, LibraryStatus, MissingBlobs, ReadBatches, RemoveDevice,
    RetireBlobs, Route, Settled, SignedWrapKey, StoredBatch,
};
use fongo_sync_client::protocol::{
    BlobId, ContentHash, DeviceId, HEADER_DEVICE, HEADER_NONCE, HEADER_SIGNATURE, HEADER_TIMESTAMP,
    LibraryId, LibraryKeys, ListedMemberProof, MemberProof, PROTOCOL_VERSION, RequestAuth,
    SEALED_CHUNK_LEN, VerifyingKey, open, verify_envelope, verify_request,
};
use fongo_sync_client::sqlite::core::Change;
use fongo_sync_client::{Method, Request, Response, Transport, TransportError};

use crate::http::{HttpRequest, HttpResponse, HttpServer, block_on_for};

/// The route a request went to, as [`TestServer`] counts, names and matches requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum Endpoint {
    Capabilities,
    /// Creating a library.
    Create,
    /// Listing the devices.
    Devices,
    AddDevice,
    RemoveDevice,
    /// Reading a page of the log.
    Read,
    Append,
    ClaimingAppend,
    Notifications,
    /// Beginning a file's upload.
    Begin,
    /// Reading a file's shape.
    Blob,
    ChunkUp,
    ChunkDown,
    Complete,
    /// Uploading a file of one chunk whole.
    Whole,
    /// Asking which files the server holds complete.
    Query,
    Claim,
    Retire,
    Settled,
    Status,
    Entitlement,
    /// Anything the protocol does not route.
    Other,
}

impl Endpoint {
    /// The endpoint `request` goes to.
    pub fn of(request: &Request) -> Endpoint {
        let Some((route, _)) = Route::parse(&request.target) else {
            return Endpoint::Other;
        };
        let post = request.method == Method::Post;
        match route {
            Route::Capabilities => Endpoint::Capabilities,
            Route::Libraries => Endpoint::Create,
            Route::Devices(_) if post => Endpoint::AddDevice,
            Route::Devices(_) => Endpoint::Devices,
            Route::RemoveDevice(_) => Endpoint::RemoveDevice,
            Route::Batches(_) if post => Endpoint::Append,
            Route::Batches(_) => Endpoint::Read,
            Route::BatchesClaiming(_) => Endpoint::ClaimingAppend,
            Route::Notifications(_) => Endpoint::Notifications,
            Route::Blob(..) if post => Endpoint::Begin,
            Route::Blob(..) => Endpoint::Blob,
            Route::BlobChunk(..) if post => Endpoint::ChunkUp,
            Route::BlobChunk(..) => Endpoint::ChunkDown,
            Route::BlobComplete(..) => Endpoint::Complete,
            Route::BlobWhole(..) => Endpoint::Whole,
            Route::BlobsQuery(_) => Endpoint::Query,
            Route::BlobsClaim(_) => Endpoint::Claim,
            Route::BlobsRetire(_) => Endpoint::Retire,
            Route::Settled(_) => Endpoint::Settled,
            Route::Status(_) => Endpoint::Status,
            Route::Entitlement(_) => Endpoint::Entitlement,
        }
    }

    /// A short lowercase name, stable across versions of this crate.
    pub fn name(self) -> &'static str {
        match self {
            Endpoint::Capabilities => "capabilities",
            Endpoint::Create => "create",
            Endpoint::Devices => "devices",
            Endpoint::AddDevice => "add device",
            Endpoint::RemoveDevice => "remove device",
            Endpoint::Read => "read",
            Endpoint::Append => "append",
            Endpoint::ClaimingAppend => "claiming append",
            Endpoint::Notifications => "notifications",
            Endpoint::Begin => "begin",
            Endpoint::Blob => "blob",
            Endpoint::ChunkUp => "chunk up",
            Endpoint::ChunkDown => "chunk down",
            Endpoint::Complete => "complete",
            Endpoint::Whole => "whole",
            Endpoint::Query => "query",
            Endpoint::Claim => "claim",
            Endpoint::Retire => "retire",
            Endpoint::Settled => "settled",
            Endpoint::Status => "status",
            Endpoint::Entitlement => "entitlement",
            Endpoint::Other => "other",
        }
    }
}

impl fmt::Display for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// How long a request served over HTTP may wait to be answered, and [`TestServer::held`] for a
/// held request to arrive.
const GIVE_UP: Duration = Duration::from_secs(300);

/// How far a request's timestamp may be from the server's clock, in seconds.
const SKEW: u64 = 300;
/// Most distinct ids in one list.
const MAX_QUERY_IDS: u32 = 64;
/// The longest JSON body listing ids that is read, as the protocol bounds it: room for
/// [`MAX_QUERY_IDS`] ids, so that a list repeating ids is bounded too.
const MAX_IDS_BODY: usize = 1024 + 67 * MAX_QUERY_IDS as usize;

/// What the server keeps of one library.
#[derive(Clone, Default)]
struct Library {
    devices: Vec<DeviceRecord>,
    log: Vec<Vec<u8>>,
    files: Files,
    /// Not entitled: every write the protocol refuses `not_entitled` is refused, until a token
    /// the server takes is presented.
    lapsed: bool,
}

/// A library's files, and the rule by which the server may delete one.
#[derive(Clone, Default)]
struct Files {
    blobs: HashMap<BlobId, Blob>,
    /// The greatest position each id was claimed at.
    claims: HashMap<BlobId, u64>,
    /// Every id counts as claimed at this position: the log's head when files were last offered.
    floor: u64,
    /// The positions of the retirements of each complete blob that were not void when they
    /// arrived, at most four.
    retirements: HashMap<BlobId, Vec<u64>>,
    /// The greatest position each device reported it has settled at.
    settled: HashMap<DeviceId, u64>,
}

/// A file's stored chunks, complete or still being uploaded.
#[derive(Clone)]
struct Blob {
    info: BlobInfo,
    chunks: BTreeMap<u64, Vec<u8>>,
    /// Chunks listed whose bytes are lost ([`TestServer::lose_chunk`]).
    unreadable: BTreeSet<u64>,
    complete: bool,
}

impl Files {
    fn used(&self) -> u64 {
        self.blobs
            .values()
            .flat_map(|b| b.chunks.values())
            .map(|c| c.len() as u64)
            .sum()
    }

    fn is_complete(&self, id: &BlobId) -> bool {
        self.blobs.get(id).is_some_and(|b| b.complete)
    }

    fn claimed_at(&self, id: &BlobId) -> u64 {
        self.claims.get(id).copied().unwrap_or(0).max(self.floor)
    }

    fn claim(&mut self, ids: &[BlobId], at: u64) {
        for id in ids {
            let claimed = self.claims.entry(*id).or_default();
            *claimed = (*claimed).max(at);
        }
    }

    fn retire(&mut self, id: BlobId, through: u64) {
        let floor = self.claimed_at(&id);
        if !self.is_complete(&id) || through <= floor {
            return;
        }
        let kept = self.retirements.entry(id).or_default();
        kept.retain(|t| *t > floor);
        if kept.len() < 4 {
            kept.push(through);
        }
    }

    /// Deletes every complete blob with a retirement that is not void and that every device of
    /// `settling` has settled at or past; how many it deleted.
    fn sweep(&mut self, settling: &[DeviceId]) -> usize {
        let due: Vec<BlobId> = self
            .retirements
            .iter()
            .filter(|(id, kept)| {
                kept.iter().any(|through| {
                    *through > self.claimed_at(id)
                        && settling
                            .iter()
                            .all(|d| self.settled.get(d).copied().unwrap_or(0) >= *through)
                })
            })
            .map(|(id, _)| *id)
            .collect();
        for id in &due {
            self.blobs.remove(id);
            self.retirements.remove(id);
            self.claims.remove(id);
        }
        due.len()
    }
}

struct State {
    libraries: HashMap<LibraryId, Library>,
    /// Libraries deleted, whose ids are never created again.
    deleted: HashSet<LibraryId>,
    /// Nonces of requests served, which a request may not use again.
    seen: HashSet<(DeviceId, [u8; 16])>,
    /// The server's clock in unix seconds, or the system's when `None`.
    clock: Option<u64>,

    files: bool,
    removal: bool,
    read_have: bool,
    max_batch_bytes: u64,
    max_devices: u32,
    page_batches: u32,
    page_bytes: Option<u64>,
    store_duplicates: bool,
    allowance: Option<u64>,
    requires_entitlement: bool,
    tokens: HashSet<String>,

    arrived: usize,
    requests: usize,
    endpoints: Vec<Endpoint>,
    // Keep fault scheduling independent of the length of the request log.
    counts: BTreeMap<Endpoint, usize>,

    horizon: Option<usize>,
    hang_at: Option<usize>,
    hold_at: Option<usize>,
    hold_on: Option<(Endpoint, usize)>,
    lose_answer_at: Option<usize>,
    drop_at: Option<(Endpoint, usize)>,
    unreachable_at: Option<(Endpoint, usize)>,
    reset_after: Option<(Endpoint, usize)>,
    cut_http_body: Option<(Endpoint, usize, usize)>,
    refuse_appends: Option<ErrorCode>,
    refuse_adds: Option<ErrorCode>,
    refuse_files: Option<(u16, String)>,
    tamper_chunks: bool,
    loses_removals: bool,
}

impl Default for State {
    fn default() -> State {
        State {
            libraries: HashMap::new(),
            deleted: HashSet::new(),
            seen: HashSet::new(),
            clock: None,
            files: false,
            removal: false,
            read_have: false,
            max_batch_bytes: 1 << 20,
            max_devices: 8,
            page_batches: 2,
            page_bytes: None,
            store_duplicates: false,
            allowance: None,
            requires_entitlement: false,
            tokens: HashSet::new(),
            arrived: 0,
            requests: 0,
            endpoints: Vec::new(),
            counts: BTreeMap::new(),
            horizon: None,
            hang_at: None,
            hold_at: None,
            hold_on: None,
            lose_answer_at: None,
            drop_at: None,
            unreachable_at: None,
            reset_after: None,
            cut_http_body: None,
            refuse_appends: None,
            refuse_adds: None,
            refuse_files: None,
            tamper_chunks: false,
            loses_removals: false,
        }
    }
}

/// All a [`TestServer`] stored at one moment, from [`TestServer::snapshot`].
#[derive(Clone)]
pub struct Snapshot {
    libraries: HashMap<LibraryId, Library>,
    deleted: HashSet<LibraryId>,
    seen: HashSet<(DeviceId, [u8; 16])>,
}

impl fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Snapshot").finish_non_exhaustive()
    }
}

/// A request held before it is answered, until [`TestServer::release`].
#[derive(Default)]
struct Hold {
    reached: tokio::sync::Notify,
    released: tokio::sync::Notify,
}

/// A sync server in memory, for tests of an application's sync.
///
/// It implements [`Transport`], so a test hands it to [`fongo_sync_client::sync`] and the other
/// calls of the client as it would an HTTP transport, and [`TestServer::serve`] puts it on a
/// loopback port for tests that go through the application's real HTTP stack. It is cheap to
/// clone; every clone is the same server.
///
/// It follows the protocol as `fongo_sync_protocol::api` states it and as a server that keeps
/// to it would: requests are checked against the signing device's key, the server's clock and
/// the nonces already used; an append must be an envelope the device signed for that library;
/// an envelope the log holds already is answered at the position it has; a library that is not
/// entitled is refused every write the protocol names; a removed device is refused everything.
/// Where the protocol allows a server to choose, it chooses as stated on the switch that offers
/// the other choice. What it does not do: notifications, waits before deleting files (each
/// [`TestServer::sweep`] is the wait passing), a limit on blob records, rate limits.
///
/// By default it offers no files, no device removal and no conditional reads, pages of two
/// envelopes, envelopes of up to a mebibyte, eight devices a library, 64 distinct ids a list in a
/// JSON body of at most 1024 bytes plus 67 for each, and reads the system clock. These are lower
/// than a production server's, so that tests reach them with a few rows; a client keeps to
/// whatever a server states, and one that does here does on a server with higher limits.
///
/// Counting: a request has *arrived* as soon as the transport is called, and is *a request* once
/// it is past any hold, whether it is then answered, dropped or hung. "From now on" counts start
/// at the next request.
#[derive(Clone, Default)]
pub struct TestServer {
    state: Arc<Mutex<State>>,
    hold: Arc<Hold>,
}

impl fmt::Debug for TestServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TestServer")
            .field("requests", &self.requests())
            .finish_non_exhaustive()
    }
}

impl TestServer {
    pub fn new() -> TestServer {
        TestServer::default()
    }

    fn with<R>(&self, f: impl FnOnce(&mut State) -> R) -> R {
        f(&mut self.state.lock().unwrap_or_else(PoisonError::into_inner))
    }

    // The clock.

    /// The server's time in unix seconds, which a request's timestamp must be within the skew
    /// of. Pass `|| server.time()` as a client call's `now` to sign by it.
    pub fn time(&self) -> u64 {
        self.with(|s| s.now())
    }

    /// Stops the server's clock at `secs`, or lets it read the system clock again.
    pub fn set_time(&self, secs: Option<u64>) {
        self.with(|s| s.clock = secs);
    }

    /// Moves a stopped clock on by `secs`; a clock reading the system's is stopped at its
    /// current reading first.
    pub fn advance(&self, secs: u64) {
        self.with(|s| s.clock = Some(s.now() + secs));
    }

    // What the server offers.

    /// Offers files from now on, or no longer. When it begins to offer them, every id counts as
    /// claimed at each library's head, since envelopes appended before claimed nothing.
    pub fn offer_files(&self, on: bool) {
        self.with(|s| {
            if on && !s.files {
                for library in s.libraries.values_mut() {
                    library.files.floor = library.files.floor.max(library.log.len() as u64);
                }
            }
            s.files = on;
        });
    }

    /// Offers removing a device from now on, or no longer.
    pub fn offer_removal(&self, on: bool) {
        self.with(|s| s.removal = on);
    }

    /// Offers comparing the envelope at a reader's cursor itself
    /// ([`Capabilities::read_have`]) from now on, or no longer.
    pub fn offer_read_have(&self, on: bool) {
        self.with(|s| s.read_have = on);
    }

    /// From now on a library is created only with an entitlement, and `token` is one the server
    /// takes, for any library; presenting it renews a lapsed library.
    pub fn require_entitlement(&self, token: &str) {
        self.with(|s| {
            s.requires_entitlement = true;
            s.tokens.insert(token.to_owned());
        });
    }

    /// Every library's entitlement lapses: the writes the protocol refuses `not_entitled` are
    /// refused, and reads served, until a token is presented.
    pub fn lapse(&self) {
        self.with(|s| {
            for library in s.libraries.values_mut() {
                library.lapsed = true;
            }
        });
    }

    /// Deletes `library`'s copy, as a hosted service may once its subscription lapses, and keeps
    /// a record of its id: from now on every route of the library answers `library_deleted`
    /// before the request is authenticated, and a create of the id answers `library_exists`.
    pub fn delete_library(&self, library: LibraryId) {
        self.with(|s| {
            s.libraries.remove(&library);
            s.deleted.insert(library);
        });
    }

    /// Allows at most `n` devices not removed in a library from now on.
    pub fn max_devices(&self, n: u32) {
        self.with(|s| s.max_devices = n);
    }

    /// Says from now on that it accepts envelopes of at most `bytes`, and refuses larger ones.
    pub fn max_batch_bytes(&self, bytes: u64) {
        self.with(|s| s.max_batch_bytes = bytes);
    }

    /// Serves pages of at most `n` envelopes from now on.
    pub fn page_batches(&self, n: u32) {
        self.with(|s| s.page_batches = n.max(1));
    }

    /// Serves pages of at most `bytes` of envelopes from now on, or of any size, within
    /// [`TestServer::page_batches`]. One envelope longer than that still comes, alone.
    pub fn page_bytes(&self, bytes: Option<u64>) {
        self.with(|s| s.page_bytes = bytes);
    }

    pub(crate) fn pages(&self) -> u32 {
        self.with(|s| s.page_batches)
    }

    /// Lets every library store at most `bytes` of files, or any amount.
    pub fn allowance(&self, bytes: Option<u64>) {
        self.with(|s| s.allowance = bytes);
    }

    /// Stores an envelope the log already holds again at the head, as the protocol allows a
    /// server to, rather than answering the position it has; or no longer.
    pub fn store_duplicates(&self, on: bool) {
        self.with(|s| s.store_duplicates = on);
    }

    // What the server has seen and holds.

    /// Requests so far, past any hold, answered or not.
    pub fn requests(&self) -> usize {
        self.with(|s| s.requests)
    }

    /// Requests that have arrived, held ones included.
    pub fn arrived(&self) -> usize {
        self.with(|s| s.arrived)
    }

    /// The endpoint of every request so far, in order.
    pub fn endpoints(&self) -> Vec<Endpoint> {
        self.with(|s| s.endpoints.clone())
    }

    /// Requests so far to `endpoint`.
    pub fn count(&self, endpoint: Endpoint) -> usize {
        self.with(|s| s.count(endpoint))
    }

    /// The libraries created, in no order.
    pub fn libraries(&self) -> Vec<LibraryId> {
        self.with(|s| s.libraries.keys().copied().collect())
    }

    /// Envelopes in every library's log.
    pub fn log_len(&self) -> usize {
        self.with(|s| s.libraries.values().map(|l| l.log.len()).sum())
    }

    /// Every library's log, one after another.
    pub fn envelopes(&self) -> Vec<Vec<u8>> {
        self.with(|s| s.libraries.values().flat_map(|l| l.log.clone()).collect())
    }

    /// One library's log.
    pub fn log(&self, library: LibraryId) -> Vec<Vec<u8>> {
        self.with(|s| {
            s.libraries
                .get(&library)
                .map(|l| l.log.clone())
                .unwrap_or_default()
        })
    }

    /// Every change in a library's log, opened with its keys, in log order; an envelope the keys
    /// cannot open, or from a key the library does not list, is left out.
    pub fn changes(&self, keys: &LibraryKeys) -> Vec<Change> {
        self.with(|s| {
            let Some(library) = s.libraries.get(&keys.id) else {
                return Vec::new();
            };
            let key_of = |id: DeviceId| {
                library
                    .devices
                    .iter()
                    .find(|d| !d.recovery && DeviceId::of(&d.public_key) == id)
                    .map(|d| d.public_key)
            };
            library
                .log
                .iter()
                .filter_map(|bytes| open(bytes, keys, key_of).ok())
                .flat_map(|opened| opened.changes)
                .collect()
        })
    }

    /// Every change that two different envelopes of a library's log carry, once each: changes
    /// a device sealed again rather than send what it sealed before. An envelope stored twice,
    /// byte for byte, counts once.
    pub fn sealed_twice(&self, keys: &LibraryKeys) -> Vec<Change> {
        let envelopes: BTreeSet<Vec<u8>> = self.log(keys.id).into_iter().collect();
        let opened: Vec<Vec<u8>> = envelopes.into_iter().collect();
        let mut seen = HashSet::new();
        let mut twice = Vec::new();
        for envelope in opened {
            let changes = self.with(|s| {
                let library = s.libraries.get(&keys.id)?;
                let key_of = |id: DeviceId| {
                    library
                        .devices
                        .iter()
                        .find(|d| !d.recovery && DeviceId::of(&d.public_key) == id)
                        .map(|d| d.public_key)
                };
                open(&envelope, keys, key_of).ok().map(|o| o.changes)
            });
            for change in changes.into_iter().flatten() {
                let id = (
                    change.collection.clone(),
                    change.gid,
                    change.field.clone(),
                    change.clock,
                );
                if !seen.insert(id) {
                    twice.push(change);
                }
            }
        }
        twice
    }

    /// Devices every library lists, recovery keys left out, removed devices included.
    pub fn devices(&self) -> usize {
        self.with(|s| {
            s.libraries
                .values()
                .flat_map(|l| &l.devices)
                .filter(|d| !d.recovery)
                .count()
        })
    }

    /// Files every library holds complete.
    pub fn files(&self) -> usize {
        self.with(|s| {
            s.libraries
                .values()
                .flat_map(|l| l.files.blobs.values())
                .filter(|b| b.complete)
                .count()
        })
    }

    /// Deletes each complete file the protocol lets a server delete once its wait has passed: one
    /// with a retirement through a position above its latest claim, that every device neither
    /// removed nor the recovery key has settled at or past. The wait itself is not kept: calling
    /// this is its passing. Nothing while files are not offered. How many it deleted.
    pub fn sweep(&self) -> usize {
        self.with(|s| {
            if !s.files {
                return 0;
            }
            s.libraries
                .values_mut()
                .map(|library| {
                    let settling: Vec<DeviceId> = Devices {
                        devices: library.devices.clone(),
                    }
                    .settling()
                    .map(|d| DeviceId::of(&d.public_key))
                    .collect();
                    library.files.sweep(&settling)
                })
                .sum()
        })
    }

    // Changing the log behind the devices' backs.

    /// All the server stores now: every library's log, devices and files, with what was claimed,
    /// retired and settled, the libraries deleted and the nonces used. What it offers, its clock,
    /// its limits and the failures set are no part of it.
    pub fn snapshot(&self) -> Snapshot {
        self.with(|s| Snapshot {
            libraries: s.libraries.clone(),
            deleted: s.deleted.clone(),
            seen: s.seen.clone(),
        })
    }

    /// Puts everything stored back to what it was at `snapshot`, as a server restored from a backup
    /// does.
    pub fn restore(&self, snapshot: &Snapshot) {
        let Snapshot {
            libraries,
            deleted,
            seen,
        } = snapshot.clone();
        self.with(|s| {
            s.libraries = libraries;
            s.deleted = deleted;
            s.seen = seen;
        });
    }

    /// Loses the bytes of chunk `n` of the file `blob`, though the server still lists the chunk and
    /// calls the file complete, as one does whose record of a chunk outlives the object it names: a
    /// read of the chunk fails with [`ErrorCode::Internal`], every other answer is as it was, and
    /// sending the chunk again to a complete file changes nothing.
    ///
    /// # Panics
    ///
    /// When no library holds that chunk.
    pub fn lose_chunk(&self, blob: BlobId, n: u64) {
        let lost = self.with(|s| {
            s.libraries
                .values_mut()
                .filter_map(|library| library.files.blobs.get_mut(&blob))
                .filter(|b| b.chunks.contains_key(&n))
                .map(|b| b.unreadable.insert(n))
                .count()
        });
        assert!(lost > 0, "no library holds chunk {n} of that file");
    }

    /// Keeps only the first `n` envelopes of every library's log, and the devices and files as they
    /// are. [`TestServer::restore`] puts back everything, as a restored backup would.
    pub fn roll_back_to(&self, n: usize) {
        self.with(|s| {
            for library in s.libraries.values_mut() {
                library.log.truncate(n);
            }
        });
    }

    /// Appends `envelope` as it is to every library's log, with none of an append's checks.
    pub fn append_raw(&self, envelope: &[u8]) {
        self.with(|s| {
            for library in s.libraries.values_mut() {
                library.log.push(envelope.to_vec());
            }
        });
    }

    /// Appends `n` copies of the last envelope of every library's log, as a server that stores
    /// an envelope sent again would.
    pub fn repeat_last(&self, n: usize) {
        self.with(|s| {
            for library in s.libraries.values_mut() {
                if let Some(last) = library.log.last().cloned() {
                    library.log.extend(std::iter::repeat_n(last, n));
                }
            }
        });
    }

    /// Reads see only the first `horizon` envelopes of each log, as from a replica of the
    /// server that lags; or all of it. The protocol has a server never show a log shorter than
    /// one it has served, so a horizon short of what a device has read is, to that device, a log
    /// that lost envelopes: it stops with `LogFault::Behind` until the application resolves it.
    pub fn lag_reads(&self, horizon: Option<usize>) {
        self.with(|s| s.horizon = horizon);
    }

    // Failures.

    /// The `n`-th request from now on, counted from 1, is never answered and never handled; or
    /// none.
    pub fn hang_at(&self, n: Option<usize>) {
        self.with(|s| s.hang_at = n.map(|n| s.requests + n));
    }

    /// The `n`-th request from now on, counted from 1, is carried out, but its answer never
    /// comes: the transport's future never resolves.
    pub fn lose_answer_at(&self, n: usize) {
        self.with(|s| s.lose_answer_at = Some(s.requests + n));
    }

    /// The `n`-th request from now on to `endpoint`, counted from 1, never reaches the server:
    /// the transport fails as on a connection reset.
    pub fn drop_at(&self, endpoint: Endpoint, n: usize) {
        self.with(|s| {
            let seen = s.count(endpoint);
            s.drop_at = Some((endpoint, seen + n));
        });
    }

    /// The `n`-th request from now on to `endpoint`, counted from 1, never reaches the server,
    /// and the transport knows it ([`TransportError::unsent`]), as when the connection is
    /// refused.
    pub fn unreachable_at(&self, endpoint: Endpoint, n: usize) {
        self.with(|s| {
            let seen = s.count(endpoint);
            s.unreachable_at = Some((endpoint, seen + n));
        });
    }

    /// The `n`-th request from now on to `endpoint`, counted from 1, is carried out, then the
    /// transport fails as on a connection reset, so the device does not learn that it was.
    pub fn reset_after(&self, endpoint: Endpoint, n: usize) {
        self.with(|s| {
            let seen = s.count(endpoint);
            s.reset_after = Some((endpoint, seen + n));
        });
    }

    /// On the `n`-th HTTP response for `endpoint` from now, announce the full
    /// content length but send at most `bytes` of the body before closing.
    /// Counts responses as they become ready, across all [`Self::serve`]
    /// listeners. Direct transport calls and lost replies do not count.
    /// [`Self::behave`] cancels a pending cut.
    ///
    /// # Panics
    ///
    /// Panics if `n` is zero. Responses are counted from one.
    pub fn cut_http_body(&self, endpoint: Endpoint, n: usize, bytes: usize) {
        assert!(n > 0, "responses are counted from one");
        self.with(|s| s.cut_http_body = Some((endpoint, n, bytes)));
    }

    /// The `n`-th request to arrive from now on, counted from 1, waits until
    /// [`TestServer::release`].
    pub fn hold_at(&self, n: usize) {
        self.with(|s| s.hold_at = Some(s.arrived + n));
    }

    /// The next request to `endpoint` waits until [`TestServer::release`].
    pub fn hold_on(&self, endpoint: Endpoint) {
        self.hold_nth_on(endpoint, 1);
    }

    /// Holds the `n`-th arrival at `endpoint` from now until [`TestServer::release`].
    /// Other endpoints do not count. For example, hold the second chunk download
    /// to stop a transfer after it has saved the first chunk.
    ///
    /// # Panics
    ///
    /// Panics if `n` is zero. Arrivals are counted from one.
    pub fn hold_nth_on(&self, endpoint: Endpoint, n: usize) {
        assert!(n > 0, "arrivals are counted from one");
        self.with(|s| s.hold_on = Some((endpoint, n)));
    }

    /// Returns once the held request has arrived.
    ///
    /// # Panics
    ///
    /// When none has after five minutes: no request reached the hold, or the hold was released
    /// before this was called.
    pub async fn held(&self) {
        self.held_within(GIVE_UP).await;
    }

    async fn held_within(&self, limit: Duration) {
        let reached = self.hold.reached.notified();
        if self.with(|s| s.hold_at.is_some_and(|at| s.arrived >= at)) {
            return;
        }
        // A thread keeps the time, so this needs no runtime's timer; it ends when `stop` drops.
        let (fire, mut expired) = tokio::sync::oneshot::channel::<()>();
        let (stop, stopped) = std::sync::mpsc::channel::<()>();
        std::thread::spawn(move || {
            if stopped.recv_timeout(limit) == Err(std::sync::mpsc::RecvTimeoutError::Timeout) {
                let _ = fire.send(());
            }
        });
        let mut reached = std::pin::pin!(reached);
        let gave_up = std::future::poll_fn(|cx| {
            if reached.as_mut().poll(cx).is_ready() {
                return std::task::Poll::Ready(false);
            }
            std::pin::Pin::new(&mut expired).poll(cx).map(|_| true)
        })
        .await;
        drop(stop);
        assert!(
            !gave_up,
            "TestServer::held: no request was held within {limit:?}; none reached the hold, \
             or it was released before held() was called"
        );
    }

    /// Lets a held request go on.
    pub fn release(&self) {
        self.with(|s| s.hold_at = None);
        self.hold.released.notify_waiters();
    }

    /// Refuses every append, at either batch path, with `code` from now on, or no longer.
    pub fn refuse_appends(&self, code: Option<ErrorCode>) {
        self.with(|s| s.refuse_appends = code);
    }

    /// Refuses every device added with `code` from now on, or no longer.
    pub fn refuse_adds(&self, code: Option<ErrorCode>) {
        self.with(|s| s.refuse_adds = code);
    }

    /// Refuses every request to a file's route but a claiming append and a settled report, while
    /// files are offered, with `status` and an error body carrying `code` from now on, or no
    /// longer. The code need not be one this version knows, as a later server's may not be.
    pub fn refuse_files(&self, refusal: Option<(u16, &str)>) {
        self.with(|s| s.refuse_files = refusal.map(|(status, code)| (status, code.to_owned())));
    }

    /// Serves every chunk with one byte changed from now on, or no longer.
    pub fn tamper_chunks(&self, on: bool) {
        self.with(|s| s.tamper_chunks = on);
    }

    /// Answers each removal from now on with a list that lacks the device named, removing
    /// nothing, as a server that misbehaves would; or no longer.
    pub fn lose_removals(&self, on: bool) {
        self.with(|s| s.loses_removals = on);
    }

    /// Ends every failure set above: hangs, losses, drops, holds, refusals, tampering and lag.
    /// What the server offers and holds is left as it is.
    pub fn behave(&self) {
        self.with(|s| {
            s.horizon = None;
            s.hang_at = None;
            s.hold_at = None;
            s.hold_on = None;
            s.lose_answer_at = None;
            s.drop_at = None;
            s.unreachable_at = None;
            s.reset_after = None;
            s.cut_http_body = None;
            s.refuse_appends = None;
            s.refuse_adds = None;
            s.refuse_files = None;
            s.tamper_chunks = false;
            s.loses_removals = false;
        });
        self.hold.released.notify_waiters();
    }

    /// This server on a loopback port, over HTTP/1.1, until the returned handle is dropped. A
    /// request it hangs, holds or loses the answer to is given up after five minutes, its
    /// connection closed with no answer, so that its thread ends.
    pub fn serve(&self) -> std::io::Result<HttpServer> {
        let server = self.clone();
        crate::http::serve_limited(move |request| server.answer_http(request))
    }

    fn answer_http(&self, request: HttpRequest) -> Option<(HttpResponse, usize)> {
        let method = match request.method.as_str() {
            "GET" => Method::Get,
            "POST" => Method::Post,
            _ => return Some((to_http(refusal(ErrorCode::MethodNotAllowed)), usize::MAX)),
        };
        let known = [
            HEADER_DEVICE,
            HEADER_TIMESTAMP,
            HEADER_NONCE,
            HEADER_SIGNATURE,
            "content-type",
        ];
        let headers = request
            .headers
            .into_iter()
            .filter_map(|(name, value)| {
                let name = known.into_iter().find(|k| name.eq_ignore_ascii_case(k))?;
                Some((name, value))
            })
            .collect();
        let request = Request {
            method,
            target: request.target,
            headers,
            body: request.body,
        };
        let endpoint = Endpoint::of(&request);
        let response = block_on_for(self.send(request), GIVE_UP)?.ok()?;
        let limit = self.with(|s| {
            if let Some((wanted, remaining, bytes)) = &mut s.cut_http_body
                && *wanted == endpoint
            {
                *remaining -= 1;
                if *remaining == 0 {
                    let limit = *bytes;
                    s.cut_http_body = None;
                    return limit;
                }
            }
            usize::MAX
        });
        Some((to_http(response), limit))
    }
}

fn to_http(response: Response) -> HttpResponse {
    HttpResponse {
        status: response.status,
        headers: response.headers,
        body: response.body,
    }
}

impl Transport for TestServer {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        let endpoint = Endpoint::of(&request);
        let released = self.hold.released.notified();
        let hold = self.with(|s| {
            s.arrived += 1;
            if let Some((wanted, remaining)) = &mut s.hold_on
                && *wanted == endpoint
            {
                *remaining -= 1;
                if *remaining == 0 {
                    s.hold_on = None;
                    s.hold_at = Some(s.arrived);
                }
            }
            s.hold_at == Some(s.arrived)
        });
        if hold {
            self.hold.reached.notify_waiters();
            released.await;
        }
        tokio::task::yield_now().await;
        let response = self.with(|s| {
            s.requests += 1;
            s.endpoints.push(endpoint);
            let count = s.counts.entry(endpoint).or_default();
            *count += 1;
            let nth = *count;
            if s.drop_at == Some((endpoint, nth)) {
                return Some(Err(TransportError::new("connection reset")));
            }
            if s.unreachable_at == Some((endpoint, nth)) {
                return Some(Err(TransportError::unsent("connection refused")));
            }
            if s.hang_at == Some(s.requests) {
                return None;
            }
            let answer = s.answer(&request, endpoint);
            if s.lose_answer_at == Some(s.requests) {
                return None;
            }
            if s.reset_after == Some((endpoint, nth)) {
                return Some(Err(TransportError::new("connection reset")));
            }
            Some(Ok(answer))
        });
        match response {
            Some(response) => response,
            None => std::future::pending().await,
        }
    }
}

fn refusal(code: ErrorCode) -> Response {
    json(code.status(), &ErrorBody::new(code))
}

fn no_content() -> Response {
    Response {
        status: 204,
        headers: Vec::new(),
        body: Vec::new(),
    }
}

fn json<T: serde::Serialize>(status: u16, value: &T) -> Response {
    Response {
        status,
        headers: vec![("content-type".into(), "application/json".into())],
        body: serde_json::to_vec(value).expect("the protocol's messages serialise"),
    }
}

fn binary(body: Vec<u8>) -> Response {
    Response {
        status: 200,
        headers: vec![("content-type".into(), "application/octet-stream".into())],
        body,
    }
}

fn parse<T: serde::de::DeserializeOwned>(body: &[u8]) -> Result<T, ErrorCode> {
    serde_json::from_slice(body).map_err(|_| ErrorCode::MalformedRequest)
}

/// Refuses a list of ids whose body is longer than [`MAX_IDS_BODY`], before reading it.
fn ids_body(request: &Request) -> Result<(), ErrorCode> {
    if request.body.len() > MAX_IDS_BODY {
        return Err(ErrorCode::TooLarge);
    }
    Ok(())
}

/// The library whose path a route is under, if any.
fn library_of(route: &Route) -> Option<LibraryId> {
    match *route {
        Route::Capabilities | Route::Libraries => None,
        Route::Devices(id)
        | Route::Batches(id)
        | Route::BatchesClaiming(id)
        | Route::Notifications(id)
        | Route::Blob(id, _)
        | Route::BlobChunk(id, _, _)
        | Route::BlobComplete(id, _)
        | Route::BlobWhole(id, _)
        | Route::BlobsQuery(id)
        | Route::BlobsClaim(id)
        | Route::BlobsRetire(id)
        | Route::Settled(id)
        | Route::Status(id)
        | Route::Entitlement(id)
        | Route::RemoveDevice(id) => Some(id),
    }
}

/// Whether a route is served only while files are offered.
fn file_route(route: &Route) -> bool {
    matches!(
        route,
        Route::BatchesClaiming(_)
            | Route::Blob(..)
            | Route::BlobChunk(..)
            | Route::BlobComplete(..)
            | Route::BlobWhole(..)
            | Route::BlobsQuery(_)
            | Route::BlobsClaim(_)
            | Route::BlobsRetire(_)
            | Route::Settled(_)
            | Route::Status(_)
            | Route::Entitlement(_)
    )
}

fn header<'a>(request: &'a Request, name: &str) -> Result<&'a str, ErrorCode> {
    request
        .headers
        .iter()
        .find(|(n, _)| *n == name)
        .map(|(_, v)| v.as_str())
        .ok_or(ErrorCode::Unauthenticated)
}

fn record(
    public_key: VerifyingKey,
    wrap: Option<SignedWrapKey>,
    member_proof: Option<MemberProof>,
) -> DeviceRecord {
    DeviceRecord {
        public_key,
        recovery: false,
        wrap,
        member_proof: member_proof.map(ListedMemberProof::from),
        removed: false,
        last_seen: None,
    }
}

impl State {
    fn count(&self, endpoint: Endpoint) -> usize {
        self.counts.get(&endpoint).copied().unwrap_or(0)
    }

    fn now(&self) -> u64 {
        self.clock.unwrap_or_else(|| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_secs())
        })
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            protocol_version: PROTOCOL_VERSION,
            protocol_versions: vec![PROTOCOL_VERSION],
            blobs: self.files,
            notifications: false,
            skew_secs: SKEW,
            max_batch_bytes: Some(self.max_batch_bytes),
            max_library_bytes: None,
            max_devices: Some(self.max_devices),
            max_page_batches: Some(self.page_batches),
            max_page_bytes: self.page_bytes,
            max_blob_bytes: None,
            max_query_ids: Some(MAX_QUERY_IDS),
            blob_wait_days: None,
            blob_incomplete_days: None,
            device_removal: self.removal,
            read_have: self.read_have,
        }
    }

    fn answer(&mut self, request: &Request, endpoint: Endpoint) -> Response {
        if Route::parse(&request.target)
            .and_then(|(route, _)| library_of(&route))
            .is_some_and(|id| self.deleted.contains(&id))
        {
            return refusal(ErrorCode::LibraryDeleted);
        }
        if let Some((status, code)) = &self.refuse_files
            && self.files
            && !matches!(endpoint, Endpoint::ClaimingAppend | Endpoint::Settled)
            && Route::parse(&request.target).is_some_and(|(r, _)| file_route(&r))
        {
            return json(
                *status,
                &serde_json::json!({ "code": code, "message": "refused" }),
            );
        }
        self.handle(request).unwrap_or_else(refusal)
    }

    fn authenticate(&mut self, request: &Request, key: &VerifyingKey) -> Result<(), ErrorCode> {
        let auth = RequestAuth::from_headers(
            header(request, HEADER_DEVICE)?,
            header(request, HEADER_TIMESTAMP)?,
            header(request, HEADER_NONCE)?,
            header(request, HEADER_SIGNATURE)?,
        )?;
        verify_request(
            &auth,
            key,
            request.method.as_str(),
            &request.target,
            &request.body,
            self.now(),
            SKEW,
        )?;
        if !self.seen.insert((auth.device, auth.nonce)) {
            return Err(ErrorCode::ReplayedRequest);
        }
        Ok(())
    }

    /// The record of the library's key that signed `request`, checked in a server's order: the
    /// library, the key, the signature and nonce, then whether the key was removed. A request
    /// served moves the key's `last_seen` to the start of the hour.
    fn member(&mut self, request: &Request, id: LibraryId) -> Result<DeviceRecord, ErrorCode> {
        let device = DeviceId::from_hex(header(request, HEADER_DEVICE)?)
            .ok_or(ErrorCode::Unauthenticated)?;
        let key = self
            .libraries
            .get(&id)
            .ok_or(ErrorCode::LibraryNotFound)?
            .devices
            .iter()
            .find(|d| DeviceId::of(&d.public_key) == device)
            .map(|d| d.public_key)
            .ok_or(ErrorCode::UnknownDevice)?;
        self.authenticate(request, &key)?;
        let now = self.now();
        let record = self
            .library(id)
            .devices
            .iter_mut()
            .find(|d| d.public_key == key)
            .expect("the key was found above");
        if record.removed {
            return Err(ErrorCode::DeviceRemoved);
        }
        record.last_seen = Some(now - now % 3600);
        Ok(record.clone())
    }

    /// [`State::member`] for a route the recovery key may not use.
    fn device(&mut self, request: &Request, id: LibraryId) -> Result<DeviceRecord, ErrorCode> {
        let record = self.member(request, id)?;
        if record.recovery {
            return Err(ErrorCode::Forbidden);
        }
        Ok(record)
    }

    fn library(&mut self, id: LibraryId) -> &mut Library {
        self.libraries
            .get_mut(&id)
            .expect("the library was checked to exist")
    }

    fn writable(&self, id: LibraryId) -> Result<(), ErrorCode> {
        if self.libraries[&id].lapsed {
            Err(ErrorCode::NotEntitled)
        } else {
            Ok(())
        }
    }

    /// Refuses a write that would store `adding` more bytes of files while the library is not
    /// entitled or past its allowance.
    fn may_store(&self, id: LibraryId, adding: u64) -> Result<(), ErrorCode> {
        self.writable(id)?;
        match self.allowance {
            Some(max) if self.libraries[&id].files.used() + adding > max => {
                Err(ErrorCode::QuotaExceeded)
            }
            _ => Ok(()),
        }
    }

    fn id_list(&self, ids: &[BlobId]) -> Result<(), ErrorCode> {
        if ids.iter().collect::<BTreeSet<_>>().len() > MAX_QUERY_IDS as usize {
            return Err(ErrorCode::MalformedRequest);
        }
        Ok(())
    }

    fn status(&self, id: LibraryId) -> LibraryStatus {
        LibraryStatus {
            entitled: !self.libraries[&id].lapsed,
            used_bytes: self.libraries[&id].files.used(),
            allowance_bytes: self.allowance,
        }
    }

    fn handle(&mut self, request: &Request) -> Result<Response, ErrorCode> {
        let (route, query) = Route::parse(&request.target).ok_or(ErrorCode::NotFound)?;
        match (route, request.method) {
            (Route::Capabilities, Method::Get) => Ok(json(200, &self.capabilities())),
            (Route::Libraries, Method::Post) => self.create(request),
            (Route::Devices(id), Method::Get) => {
                self.member(request, id)?;
                let devices = self.libraries[&id].devices.clone();
                Ok(json(200, &Devices { devices }))
            }
            (Route::Devices(id), Method::Post) => {
                self.member(request, id)?;
                let add: AddDevice = parse(&request.body)?;
                if let Some(code) = self.refuse_adds {
                    return Err(code);
                }
                if add.wrap.is_some() && !add.verify_wrap(id) {
                    return Err(ErrorCode::InvalidProof);
                }
                self.add_device(id, &add)
            }
            (Route::Batches(id), Method::Post) => {
                let record = self.device(request, id)?;
                let seq = self.append(id, &record, &request.body, &[])?;
                Ok(json(200, &Appended { seq }))
            }
            (Route::Batches(id), Method::Get) => {
                self.device(request, id)?;
                let parse = if self.read_have {
                    ReadBatches::parse_query_with_have
                } else {
                    ReadBatches::parse_query
                };
                let read = parse(query.unwrap_or("")).map_err(|_| ErrorCode::MalformedRequest)?;
                Ok(binary(self.page(id, &read).encode()))
            }
            (Route::RemoveDevice(_), _) if !self.removal => Err(ErrorCode::NotFound),
            (Route::RemoveDevice(id), Method::Post) => self.remove_device(request, id),
            (Route::Notifications(_), _) => Err(ErrorCode::NotFound),
            (route, _) if file_route(&route) && !self.files => Err(ErrorCode::NotFound),
            (route, method) if file_route(&route) => self.handle_file(request, route, method),
            _ => Err(ErrorCode::MethodNotAllowed),
        }
    }

    fn create(&mut self, request: &Request) -> Result<Response, ErrorCode> {
        let create: CreateLibrary = parse(&request.body)?;
        self.authenticate(request, &create.device_key)?;
        if !create.verify() || (create.wrap.is_some() && !create.verify_wrap()) {
            return Err(ErrorCode::InvalidProof);
        }
        if create.device_key == create.recovery_key {
            return Err(ErrorCode::MalformedRequest);
        }
        if self.libraries.contains_key(&create.library) || self.deleted.contains(&create.library) {
            return Err(ErrorCode::LibraryExists);
        }
        if self.requires_entitlement
            && !create
                .entitlement
                .as_ref()
                .is_some_and(|t| self.tokens.contains(t))
        {
            return Err(ErrorCode::NotEntitled);
        }
        let now = self.now();
        let devices = vec![
            DeviceRecord {
                last_seen: Some(now - now % 3600),
                ..record(create.device_key, create.wrap, create.member_proof)
            },
            DeviceRecord {
                recovery: true,
                ..record(create.recovery_key, None, None)
            },
        ];
        self.libraries.insert(
            create.library,
            Library {
                devices: devices.clone(),
                ..Library::default()
            },
        );
        Ok(json(201, &Devices { devices }))
    }

    /// Adds a device, or restores a removed one, within the limit on devices not removed.
    fn add_device(&mut self, id: LibraryId, add: &AddDevice) -> Result<Response, ErrorCode> {
        let max = self.max_devices as usize;
        let library = self.library(id);
        let live = Devices {
            devices: library.devices.clone(),
        }
        .settling()
        .count();
        let status = match library
            .devices
            .iter_mut()
            .find(|d| d.public_key == add.device_key)
        {
            Some(listed) if !listed.removed => 200,
            _ if live >= max => return Err(ErrorCode::DeviceLimit),
            Some(listed) => {
                *listed = record(add.device_key, add.wrap, add.member_proof);
                201
            }
            None => {
                library
                    .devices
                    .push(record(add.device_key, add.wrap, add.member_proof));
                201
            }
        };
        let devices = library.devices.clone();
        Ok(json(status, &Devices { devices }))
    }

    fn remove_device(&mut self, request: &Request, id: LibraryId) -> Result<Response, ErrorCode> {
        self.device(request, id)?;
        let remove: RemoveDevice = parse(&request.body)?;
        let loses = self.loses_removals;
        let library = self.library(id);
        let mut devices = Devices {
            devices: library.devices.clone(),
        };
        if loses {
            devices
                .devices
                .retain(|d| DeviceId::of(&d.public_key) != remove.device);
            return Ok(json(200, &devices));
        }
        devices.remove(remove.device)?;
        library.devices = devices.devices.clone();
        Ok(json(200, &devices))
    }

    /// Appends `envelope`, which `record`'s key signed, claiming `ids`: its position, or the
    /// position of an identical envelope the log holds, whose claims count at the head.
    fn append(
        &mut self,
        id: LibraryId,
        record: &DeviceRecord,
        envelope: &[u8],
        ids: &[BlobId],
    ) -> Result<u64, ErrorCode> {
        if let Some(code) = self.refuse_appends {
            return Err(code);
        }
        if envelope.len() as u64 > self.max_batch_bytes {
            return Err(ErrorCode::TooLarge);
        }
        let opened = verify_envelope(envelope, &record.public_key)?;
        if opened.library != id {
            return Err(ErrorCode::EnvelopeWrongLibrary);
        }
        let held = self.libraries[&id]
            .log
            .iter()
            .position(|stored| stored == envelope)
            .filter(|_| !self.store_duplicates);
        if held.is_none() {
            self.writable(id)?;
        }
        let library = self.library(id);
        let head = library.log.len() as u64;
        let seq = match held {
            Some(at) => {
                library.files.claim(ids, head);
                at as u64 + 1
            }
            None => {
                library.log.push(envelope.to_vec());
                library.files.claim(ids, head + 1);
                head + 1
            }
        };
        Ok(seq)
    }

    fn page(&self, id: LibraryId, read: &ReadBatches) -> BatchPage {
        let limit = read
            .limit
            .unwrap_or(self.page_batches)
            .min(self.page_batches) as usize;
        let log = &self.libraries[&id].log;
        let log = &log[..self.horizon.unwrap_or(log.len()).min(log.len())];
        let matched = read.have.is_some_and(|have| {
            let at = usize::try_from(read.after - 1).ok();
            at.and_then(|at| log.get(at))
                .is_some_and(|envelope| ContentHash::of(envelope).0 == have)
        });
        // Without the envelope the reader holds, the page it would get without naming it.
        let back = u64::from(read.have.is_some() && !matched);
        let after = usize::try_from(read.after - back).map_or(log.len(), |a| a.min(log.len()));
        let most = self.page_bytes.unwrap_or(u64::MAX);
        let mut bytes = 0;
        let batches: Vec<StoredBatch> = log[after..]
            .iter()
            .take(limit)
            .take_while(|envelope| {
                let first = bytes == 0;
                bytes += envelope.len() as u64;
                first || bytes <= most
            })
            .enumerate()
            .map(|(i, envelope)| StoredBatch {
                seq: (after + i + 1) as u64,
                envelope: envelope.clone(),
            })
            .collect();
        BatchPage {
            more: after + batches.len() < log.len(),
            batches,
            matched,
        }
    }

    fn handle_file(
        &mut self,
        request: &Request,
        route: Route,
        method: Method,
    ) -> Result<Response, ErrorCode> {
        match (route, method) {
            (Route::BatchesClaiming(id), Method::Post) => {
                let longest = self.max_batch_bytes as usize + 10 + 32 * MAX_QUERY_IDS as usize;
                if request.body.len() > longest {
                    return Err(ErrorCode::TooLarge);
                }
                let record = self.device(request, id)?;
                let claiming = ClaimingAppend::decode(&request.body)
                    .map_err(|_| ErrorCode::MalformedRequest)?;
                self.id_list(&claiming.ids)?;
                let seq = self.append(id, &record, &claiming.envelope, &claiming.ids)?;
                Ok(json(200, &Appended { seq }))
            }
            (Route::Blob(id, blob), Method::Post) => {
                self.device(request, id)?;
                self.begin(id, blob, parse(&request.body)?)
            }
            (Route::Blob(id, blob), Method::Get) => {
                self.device(request, id)?;
                match self.libraries[&id].files.blobs.get(&blob) {
                    None => Err(ErrorCode::BlobNotFound),
                    Some(b) if !b.complete => Err(ErrorCode::BlobIncomplete),
                    Some(b) => Ok(json(200, &b.info)),
                }
            }
            (Route::BlobChunk(id, blob, n), Method::Post) => {
                self.device(request, id)?;
                self.put_chunk(id, blob, n, &request.body)
            }
            (Route::BlobChunk(id, blob, n), Method::Get) => {
                self.device(request, id)?;
                self.get_chunk(id, blob, n)
            }
            (Route::BlobComplete(id, blob), Method::Post) => {
                self.device(request, id)?;
                self.complete(id, blob, &request.body)
            }
            (Route::BlobWhole(id, blob), Method::Post) => {
                self.device(request, id)?;
                self.whole(id, blob, &request.body)
            }
            (Route::BlobsQuery(id), Method::Post) => {
                ids_body(request)?;
                self.device(request, id)?;
                let asked: BlobIds = parse(&request.body)?;
                self.id_list(&asked.ids)?;
                let complete = self.of_ids(id, &asked.ids, true);
                Ok(json(200, &CompleteBlobs { complete }))
            }
            (Route::BlobsClaim(id), Method::Post) => {
                ids_body(request)?;
                self.device(request, id)?;
                let asked: BlobIds = parse(&request.body)?;
                self.id_list(&asked.ids)?;
                self.writable(id)?;
                let missing = self.of_ids(id, &asked.ids, false);
                let library = self.library(id);
                let head = library.log.len() as u64;
                library.files.claim(&asked.ids, head);
                Ok(json(200, &MissingBlobs { missing }))
            }
            (Route::BlobsRetire(id), Method::Post) => {
                ids_body(request)?;
                self.device(request, id)?;
                let retired: RetireBlobs = parse(&request.body)?;
                self.id_list(&retired.ids)?;
                if retired.through > self.libraries[&id].log.len() as u64 {
                    return Err(ErrorCode::MalformedRequest);
                }
                self.writable(id)?;
                let library = self.library(id);
                for blob in retired.ids {
                    library.files.retire(blob, retired.through);
                }
                Ok(no_content())
            }
            (Route::Settled(id), Method::Post) => {
                let record = self.device(request, id)?;
                let settled: Settled = parse(&request.body)?;
                let library = self.library(id);
                if settled.seq > library.log.len() as u64 {
                    return Err(ErrorCode::MalformedRequest);
                }
                let at = library
                    .files
                    .settled
                    .entry(DeviceId::of(&record.public_key))
                    .or_default();
                *at = (*at).max(settled.seq);
                Ok(no_content())
            }
            (Route::Status(id), Method::Get) => {
                self.device(request, id)?;
                Ok(json(200, &self.status(id)))
            }
            (Route::Entitlement(id), Method::Post) => {
                self.device(request, id)?;
                let presented: Entitlement = parse(&request.body)?;
                if self.requires_entitlement {
                    if !self.tokens.contains(&presented.entitlement) {
                        return Err(ErrorCode::NotEntitled);
                    }
                    self.library(id).lapsed = false;
                }
                Ok(json(200, &self.status(id)))
            }
            _ => Err(ErrorCode::MethodNotAllowed),
        }
    }

    /// Those of `ids` the library holds complete, or those it does not, each once, in order.
    fn of_ids(&self, id: LibraryId, ids: &[BlobId], complete: bool) -> Vec<BlobId> {
        let files = &self.libraries[&id].files;
        ids.iter()
            .filter(|i| files.is_complete(i) == complete)
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    fn begin(
        &mut self,
        id: LibraryId,
        blob: BlobId,
        info: BlobInfo,
    ) -> Result<Response, ErrorCode> {
        if !info.is_valid() {
            return Err(ErrorCode::MalformedRequest);
        }
        match self.libraries[&id].files.blobs.get(&blob) {
            Some(b) if b.info != info => return Err(ErrorCode::BlobMismatch),
            Some(b) if b.complete => {}
            Some(_) => self.writable(id)?,
            None => self.may_store(id, 0)?,
        }
        let b = self.library(id).files.blobs.entry(blob).or_insert(Blob {
            info,
            chunks: BTreeMap::new(),
            unreadable: BTreeSet::new(),
            complete: false,
        });
        Ok(json(
            200,
            &BlobState {
                complete: b.complete,
                have: b.chunks.iter().map(|(n, c)| HaveChunk::of(*n, c)).collect(),
            },
        ))
    }

    fn put_chunk(
        &mut self,
        id: LibraryId,
        blob: BlobId,
        n: u64,
        body: &[u8],
    ) -> Result<Response, ErrorCode> {
        if body.len() > SEALED_CHUNK_LEN {
            return Err(ErrorCode::TooLarge);
        }
        let b = self.libraries[&id]
            .files
            .blobs
            .get(&blob)
            .ok_or(ErrorCode::BlobNotFound)?;
        if b.info.stored_chunk_len(n) != Some(body.len() as u64) {
            return Err(ErrorCode::MalformedRequest);
        }
        if b.complete {
            return if b.chunks.get(&n).is_some_and(|c| c == body) {
                Ok(no_content())
            } else {
                Err(ErrorCode::BlobMismatch)
            };
        }
        let replaced = b.chunks.get(&n).map_or(0, |c| c.len() as u64);
        self.may_store(id, (body.len() as u64).saturating_sub(replaced))?;
        let b = self
            .library(id)
            .files
            .blobs
            .get_mut(&blob)
            .expect("the blob was found above");
        b.chunks.insert(n, body.to_vec());
        b.unreadable.remove(&n);
        Ok(no_content())
    }

    fn complete(
        &mut self,
        id: LibraryId,
        blob: BlobId,
        body: &[u8],
    ) -> Result<Response, ErrorCode> {
        let asked: CompleteBlob = parse(body)?;
        let b = self.libraries[&id]
            .files
            .blobs
            .get(&blob)
            .ok_or(ErrorCode::BlobNotFound)?;
        let mut digest = BlobDigest::new(b.info.chunks);
        for (n, c) in &b.chunks {
            digest
                .add(*n, HaveChunk::of(*n, c).sha256)
                .map_err(|_| ErrorCode::Internal)?;
        }
        let held = digest.finish().map_err(|_| ErrorCode::BlobIncomplete)?;
        if held != asked.digest {
            return Err(ErrorCode::BlobMismatch);
        }
        if !b.complete {
            self.writable(id)?;
        }
        let b = self
            .library(id)
            .files
            .blobs
            .get_mut(&blob)
            .expect("the blob was found above");
        b.complete = true;
        Ok(json(200, &b.info))
    }

    fn whole(&mut self, id: LibraryId, blob: BlobId, body: &[u8]) -> Result<Response, ErrorCode> {
        if body.len() > SEALED_CHUNK_LEN {
            return Err(ErrorCode::TooLarge);
        }
        let info = BlobInfo {
            size: body.len() as u64,
            chunks: 1,
        };
        if !info.is_valid() {
            return Err(ErrorCode::MalformedRequest);
        }
        let replaced = match self.libraries[&id].files.blobs.get(&blob) {
            Some(b) if b.info != info => return Err(ErrorCode::BlobMismatch),
            Some(b) if b.complete => {
                return if b.chunks.get(&0).is_some_and(|c| c == body) {
                    Ok(json(200, &info))
                } else {
                    Err(ErrorCode::BlobMismatch)
                };
            }
            Some(b) => b.chunks.get(&0).map_or(0, |c| c.len() as u64),
            None => 0,
        };
        self.may_store(id, info.size.saturating_sub(replaced))?;
        self.library(id).files.blobs.insert(
            blob,
            Blob {
                info,
                chunks: [(0, body.to_vec())].into(),
                unreadable: BTreeSet::new(),
                complete: true,
            },
        );
        Ok(json(200, &info))
    }

    fn get_chunk(&mut self, id: LibraryId, blob: BlobId, n: u64) -> Result<Response, ErrorCode> {
        let b = self.libraries[&id]
            .files
            .blobs
            .get(&blob)
            .ok_or(ErrorCode::BlobNotFound)?;
        if n >= b.info.chunks {
            return Err(ErrorCode::MalformedRequest);
        }
        if !b.complete {
            return Err(ErrorCode::BlobIncomplete);
        }
        if b.unreadable.contains(&n) {
            return Err(ErrorCode::Internal);
        }
        let mut body = b.chunks.get(&n).cloned().ok_or(ErrorCode::Internal)?;
        if self.tamper_chunks
            && let Some(last) = body.last_mut()
        {
            *last ^= 1;
        }
        Ok(binary(body))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::TestServer;

    #[tokio::test]
    async fn held_gives_up_when_no_request_is_held() {
        let waiting = tokio::spawn(async {
            TestServer::new()
                .held_within(Duration::from_millis(50))
                .await;
        });
        let ended = tokio::time::timeout(Duration::from_secs(20), waiting)
            .await
            .expect("held() gave up within its limit");
        let panic = ended
            .expect_err("held() returned with nothing held")
            .into_panic();
        let message = panic.downcast_ref::<String>().expect("a formatted message");
        assert!(
            message.contains("no request was held within 50ms"),
            "{message}"
        );
    }
}
