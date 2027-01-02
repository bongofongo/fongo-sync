//! An in-memory sync server that follows the protocol closely enough to drive the client, and can
//! be told to misbehave; replicas over in-memory SQLite to sync through it; and a writer of
//! envelopes in formats this build does not read.
//!
//! Where it differs from a server that follows the protocol: restoring a removed key replaces
//! its whole record with the one the request makes.

pub mod blobs;
pub mod seeded;
pub mod store;

use std::collections::{BTreeSet, HashMap, HashSet};
use std::str::FromStr;
use std::sync::{Arc, Mutex};

use fongo_sync_client::protocol::api::{
    AddDevice, Appended, BatchPage, BlobDigest, BlobIds, BlobInfo, BlobState, Capabilities,
    ClaimingAppend, CompleteBlob, CompleteBlobs, CreateLibrary, DeviceRecord, Devices, Entitlement,
    ErrorBody, ErrorCode, HaveChunk, LibraryStatus, MissingBlobs, ReadBatches, RemoveDevice,
    RetireBlobs, Route, Settled, SignedWrapKey, StoredBatch,
};
use fongo_sync_client::protocol::{
    BATCH_FORMAT, BlobId, DeviceId, Envelope, FileRef, FileSealer, HEADER_DEVICE, HEADER_NONCE,
    HEADER_SIGNATURE, HEADER_TIMESTAMP, LibraryId, LibraryKeys, ListedMemberProof,
    PROTOCOL_VERSION, RequestAuth, SEALED_CHUNK_LEN, SigningKey, VerifyingKey, encode_batch, open,
    verify_envelope, verify_request,
};
use fongo_sync_client::sqlite::core::Change;
use fongo_sync_client::sqlite::{Collection, Registry, Replica};
use fongo_sync_client::{
    Credentials, Error, Method, Request, Response, SyncReport, Transport, TransportError, sync,
};
use sha2::{Digest, Sha256};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{AssertSqlSafe, ConnectOptions, SqliteConnection};

pub const NOW: u64 = 1_700_000_000;

pub fn now() -> u64 {
    NOW
}

type Tamper = Box<dyn FnMut(BatchPage) -> Vec<u8> + Send>;
type Respond = Box<dyn FnMut(&Request) -> Option<Response> + Send>;
type Lose = Box<dyn FnMut(&Request) -> bool + Send>;
type TamperChunk = Box<dyn FnMut(BlobId, u64, Vec<u8>) -> Vec<u8> + Send>;
type LieHave = Box<dyn FnMut(BlobId, &mut BlobState) + Send>;
type LieInfo = Box<dyn FnMut(BlobId) -> Option<BlobInfo> + Send>;
type StoreWrong = Box<dyn FnMut(BlobId, u64, &mut Vec<u8>) + Send>;

#[derive(Clone)]
pub struct Library {
    pub devices: Vec<DeviceRecord>,
    pub log: Vec<Vec<u8>>,
    pub files: blobs::Files,
    /// What the newest token taken for it gave, as `(paid_until, iat)`.
    pub entitlement: Option<(u64, u64)>,
}

/// A token the server's entitlement policy reads, registered by a test with [`Server::issue`]:
/// it names one library, gives that library the service until `paid_until`, was issued at `iat`
/// and verifies until `exp`.
#[derive(Debug, Clone, Copy)]
pub struct Token {
    pub library: LibraryId,
    pub paid_until: u64,
    pub iat: u64,
    pub exp: u64,
}

pub struct State {
    pub caps: Capabilities,
    pub now: u64,
    pub libraries: HashMap<LibraryId, Library>,
    seen: HashSet<(DeviceId, [u8; 16])>,
    /// Every request that reached the server, as method and target.
    pub requests: Vec<(Method, String)>,
    /// The length of the body answering each request in `requests`, whether or not it arrived.
    pub answered: Vec<usize>,
    /// An append of bytes the log already holds stores them again, as the protocol allows.
    pub store_again: bool,
    /// Answers a read with `have`, where the capabilities offer it, as if it had none.
    pub ignores_have: bool,
    /// Numbers of envelopes whose bytes the server lost, as [`Server::lose_body`] has it.
    pub lost: HashSet<(LibraryId, u64)>,
    /// Loses the response to each request it returns true for, once handled.
    lose_if: Option<Lose>,
    /// Fails each request it returns true for before it reaches the server.
    fail_if: Option<Lose>,
    /// Refuses each request it returns true for with `rate_limited` and a `retry-after`, as a
    /// server over one of its temporary limits does, handling nothing.
    rate_limit_if: Option<Lose>,
    pub counted: usize,
    /// The n-th request from when it was set never reaches the server.
    fail_at: Option<usize>,
    /// The n-th request from when it was set is handled, but its response is lost.
    lose_at: Option<usize>,
    /// The n-th request from when it was set, handled or not, never gets an answer.
    hang_at: Option<(usize, bool)>,
    /// A request has hung.
    hung: bool,
    /// Woken when a request hangs.
    hung_waker: Option<std::task::Waker>,
    /// Rewrites every batch page before it is sent.
    tamper: Option<Tamper>,
    /// Answers a request in the server's place when it returns a response.
    respond: Option<Respond>,
    /// The next device list leaves out the device added last.
    pub stale_devices: bool,
    /// Keys every device list leaves out.
    pub hidden: Vec<VerifyingKey>,
    /// Keys every device list marks as a recovery key, as a dishonest relay may.
    pub marked_recovery: Vec<VerifyingKey>,
    /// Stores this as every registered device's membership proof in place of the one sent, as a
    /// server that drops or mangles the field would.
    pub stored_proof: Option<Option<ListedMemberProof>>,
    /// Stores this as every registered device's wrap key in place of the one sent.
    pub stored_wrap: Option<Option<SignedWrapKey>>,
    /// Holds the first request it returns true for, before the server handles it or, when set,
    /// after, until released.
    hold: Option<(Lose, bool, Arc<Hold>)>,
    /// Most blob records a library may have; `library_full` past it.
    pub max_records: Option<usize>,
    /// Whether libraries may be entitled at all: false makes every library lapsed, whatever
    /// [`State::requires_entitlement`] and its tokens say. See [`State::is_entitled`].
    pub entitled: bool,
    /// Most stored blob bytes per library; past it, writes that store bytes are refused.
    pub allowance: Option<u64>,
    /// Rewrites each chunk served, given its blob and index.
    tamper_chunk: Option<TamperChunk>,
    /// Adds to every object of every JSON answer a field no version names, as a later version
    /// of the protocol may.
    pub widen: bool,
    /// Whether every answer carries a `Date` header, from [`State::now`].
    pub dates: bool,
    /// Rewrites the answer to each begin that does not refuse.
    lie_have: Option<LieHave>,
    /// Answers each `GET` of a blob, `complete` and `whole` with this shape, where it gives one.
    lie_info: Option<LieInfo>,
    /// Rewrites each chunk before it is stored, as a server that keeps other bytes than it was
    /// sent would; its `have` then reports what it stored.
    store_wrong: Option<StoreWrong>,
    /// Most device records, removed ones included and the recovery key not, a library may have;
    /// a new key past it is refused `device_limit`, while restoring a removed key adds none.
    pub max_device_records: Option<usize>,
    /// Creating a library needs a valid token, and the library is entitled while the server's
    /// clock is at or before what the newest token it took gave.
    pub requires_entitlement: bool,
    /// The tokens the policy can verify.
    pub tokens: HashMap<String, Token>,
    /// A create's token is checked before whether the library exists, the other order the
    /// protocol allows.
    pub policy_first: bool,
    /// Each device a removal took out, with its library: the server closes its notification
    /// channels then.
    pub closed: Vec<(LibraryId, DeviceId)>,
}

/// All the server stored at one moment, as a backup of its database and bodies keeps it: each
/// library's log, devices and files, with what was claimed, retired and settled, and the nonces
/// used. What the server offers, its clock and how it was told to misbehave are no part of it.
#[derive(Clone)]
pub struct Snapshot {
    libraries: HashMap<LibraryId, Library>,
    seen: HashSet<(DeviceId, [u8; 16])>,
    lost: HashSet<(LibraryId, u64)>,
}

impl Snapshot {
    /// Envelopes in a library's log then.
    pub fn log_len(&self, library: LibraryId) -> usize {
        self.libraries[&library].log.len()
    }
}

/// A request held in the transport: [`Hold::reached`] returns once it is, and [`Hold::release`]
/// lets it go on.
#[derive(Default)]
pub struct Hold {
    reached: tokio::sync::Notify,
    released: tokio::sync::Notify,
}

impl Hold {
    pub async fn reached(&self) {
        self.reached.notified().await;
    }

    /// Lets whoever waits in [`Hold::reached`] go on, as though the request had been held.
    pub fn reach(&self) {
        self.reached.notify_one();
    }

    pub fn release(&self) {
        self.released.notify_one();
    }
}

pub struct Server {
    state: Mutex<State>,
}

fn error(code: ErrorCode) -> Response {
    Response {
        status: code.status(),
        headers: vec![("content-type".into(), "application/json".into())],
        body: serde_json::to_vec(&ErrorBody::new(code)).unwrap(),
    }
}

/// `response` with a field no version names added to every object of its body, where the body is
/// JSON.
fn widened(mut response: Response) -> Response {
    fn widen(value: &mut serde_json::Value) {
        match value {
            serde_json::Value::Object(fields) => {
                fields.values_mut().for_each(widen);
                fields.insert("from_a_later_version".into(), serde_json::json!({"n": [1]}));
            }
            serde_json::Value::Array(items) => items.iter_mut().for_each(widen),
            _ => {}
        }
    }
    let json = response
        .headers
        .iter()
        .any(|(n, v)| n == "content-type" && v == "application/json");
    if let (true, Ok(mut body)) = (
        json,
        serde_json::from_slice::<serde_json::Value>(&response.body),
    ) {
        widen(&mut body);
        response.body = serde_json::to_vec(&body).unwrap();
    }
    response
}

/// Unix time `secs` as an HTTP date, `Sun, 06 Nov 1994 08:49:37 GMT`.
pub fn http_date(secs: u64) -> String {
    const DAYS: [&str; 7] = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"];
    const MONTHS: [&str; 12] = [
        "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec", "Jan", "Feb",
    ];
    let (days, of_day) = (secs / 86_400, secs % 86_400);
    // A proleptic Gregorian date from days since 1970-01-01, counting years from March.
    let z = days + 719_468;
    let (era, of_cycle) = (z / 146_097, z % 146_097);
    let of_era = (of_cycle - of_cycle / 1460 + of_cycle / 36_524 - of_cycle / 146_096) / 365;
    let of_year = of_cycle - (365 * of_era + of_era / 4 - of_era / 100);
    let m = (5 * of_year + 2) / 153;
    let day = of_year - (153 * m + 2) / 5 + 1;
    let year = era * 400 + of_era + u64::from(m >= 10);
    format!(
        "{}, {day:02} {} {year} {:02}:{:02}:{:02} GMT",
        DAYS[(days % 7) as usize],
        MONTHS[m as usize],
        of_day / 3600,
        of_day / 60 % 60,
        of_day % 60
    )
}

fn json<T: serde::Serialize>(status: u16, value: &T) -> Response {
    Response {
        status,
        headers: vec![("content-type".into(), "application/json".into())],
        body: serde_json::to_vec(value).unwrap(),
    }
}

fn header<'a>(request: &'a Request, name: &str) -> Result<&'a str, ErrorCode> {
    request
        .headers
        .iter()
        .find(|(n, _)| *n == name)
        .map(|(_, v)| v.as_str())
        .ok_or(ErrorCode::Unauthenticated)
}

impl Server {
    pub fn new() -> Server {
        Server {
            state: Mutex::new(State {
                caps: Capabilities {
                    protocol_version: PROTOCOL_VERSION,
                    protocol_versions: Vec::new(),
                    blobs: false,
                    notifications: true,
                    skew_secs: 300,
                    max_batch_bytes: Some(1 << 20),
                    max_library_bytes: None,
                    max_devices: Some(8),
                    max_page_batches: Some(4),
                    max_page_bytes: None,
                    max_blob_bytes: None,
                    max_query_ids: None,
                    blob_wait_days: None,
                    blob_incomplete_days: None,
                    device_removal: false,
                    read_have: false,
                },
                now: NOW,
                libraries: HashMap::new(),
                seen: HashSet::new(),
                requests: Vec::new(),
                answered: Vec::new(),
                store_again: false,
                ignores_have: false,
                lost: HashSet::new(),
                lose_if: None,
                fail_if: None,
                rate_limit_if: None,
                counted: 0,
                fail_at: None,
                lose_at: None,
                hang_at: None,
                hung: false,
                hung_waker: None,
                tamper: None,
                respond: None,
                stale_devices: false,
                hidden: Vec::new(),
                marked_recovery: Vec::new(),
                stored_proof: None,
                stored_wrap: None,
                hold: None,
                max_records: None,
                entitled: true,
                allowance: None,
                tamper_chunk: None,
                widen: false,
                dates: true,
                lie_have: None,
                lie_info: None,
                store_wrong: None,
                max_device_records: None,
                requires_entitlement: false,
                tokens: HashMap::new(),
                policy_first: false,
                closed: Vec::new(),
            }),
        }
    }

    pub fn with<R>(&self, f: impl FnOnce(&mut State) -> R) -> R {
        f(&mut self.state.lock().unwrap())
    }

    pub fn fail_at(&self, n: usize) {
        self.with(|s| {
            s.counted = 0;
            s.fail_at = Some(n);
        });
    }

    pub fn lose_at(&self, n: usize) {
        self.with(|s| {
            s.counted = 0;
            s.lose_at = Some(n);
        });
    }

    /// The n-th request, handled by the server when `handled`, never gets an answer.
    pub fn hang_at(&self, n: usize, handled: bool) {
        self.with(|s| {
            s.counted = 0;
            s.hang_at = Some((n, handled));
            s.hung = false;
        });
    }

    /// Returns once a request has hung.
    pub async fn hung(&self) {
        std::future::poll_fn(|cx| {
            self.with(|s| {
                if s.hung {
                    std::task::Poll::Ready(())
                } else {
                    s.hung_waker = Some(cx.waker().clone());
                    std::task::Poll::Pending
                }
            })
        })
        .await
    }

    pub fn tamper(&self, f: impl FnMut(BatchPage) -> Vec<u8> + Send + 'static) {
        self.with(|s| s.tamper = Some(Box::new(f)));
    }

    pub fn lose_if(&self, f: impl FnMut(&Request) -> bool + Send + 'static) {
        self.with(|s| s.lose_if = Some(Box::new(f)));
    }

    pub fn fail_if(&self, f: impl FnMut(&Request) -> bool + Send + 'static) {
        self.with(|s| s.fail_if = Some(Box::new(f)));
    }

    /// Bytes of the bodies answering requests to targets starting with `path`, from request
    /// number `from` on.
    pub fn bytes_since(&self, from: usize, path: &str) -> usize {
        self.with(|s| {
            s.requests[from..]
                .iter()
                .zip(&s.answered[from..])
                .filter(|((_, t), _)| t.starts_with(path))
                .map(|(_, n)| n)
                .sum()
        })
    }

    /// Holds the first request from now that `f` returns true for: before the server handles it,
    /// or with `handled` after, so that it is stored and only its answer waits.
    pub fn hold_if(
        &self,
        f: impl FnMut(&Request) -> bool + Send + 'static,
        handled: bool,
    ) -> Arc<Hold> {
        let hold = Arc::new(Hold::default());
        self.with(|s| s.hold = Some((Box::new(f), handled, hold.clone())));
        hold
    }

    pub fn rate_limit_if(&self, f: impl FnMut(&Request) -> bool + Send + 'static) {
        self.with(|s| s.rate_limit_if = Some(Box::new(f)));
    }

    pub fn respond(&self, f: impl FnMut(&Request) -> Option<Response> + Send + 'static) {
        self.with(|s| s.respond = Some(Box::new(f)));
    }

    pub fn behave(&self) {
        self.with(|s| {
            s.fail_at = None;
            s.lose_at = None;
            s.hang_at = None;
            s.hung = false;
            s.tamper = None;
            s.respond = None;
            s.lose_if = None;
            s.fail_if = None;
            s.rate_limit_if = None;
            s.store_again = false;
            s.stale_devices = false;
            s.hidden.clear();
            s.hold = None;
            s.tamper_chunk = None;
            s.lie_have = None;
            s.lie_info = None;
            s.store_wrong = None;
        });
    }

    pub fn log(&self, library: LibraryId) -> Vec<Vec<u8>> {
        self.with(|s| s.libraries[&library].log.clone())
    }

    /// Appends bytes to a library's log without any of the checks an append gets.
    pub fn inject(&self, library: LibraryId, envelope: Vec<u8>) {
        self.with(|s| s.libraries.get_mut(&library).unwrap().log.push(envelope));
    }

    /// Puts other bytes at `seq` in a library's log, as a server read by a build that understands
    /// what was stored there would serve it.
    pub fn replace(&self, library: LibraryId, seq: u64, envelope: Vec<u8>) {
        self.with(|s| s.libraries.get_mut(&library).unwrap().log[seq as usize - 1] = envelope);
    }

    /// Loses the bytes stored at `seq`, though the log still numbers and recognises the envelope: a
    /// page ends before it, one that would begin with it fails, and an append of the same bytes
    /// stores them again.
    pub fn lose_body(&self, library: LibraryId, seq: u64) {
        self.with(|s| s.lost.insert((library, seq)));
    }

    /// Loses the bytes of chunk `n` of `id`, though the server still lists the chunk and holds the
    /// file as complete as before, as one does whose record of a chunk outlives the object it names:
    /// a read of the chunk fails, every other answer is as it was, and sending the chunk again to a
    /// complete file changes nothing. Only an upload not complete yet stores it anew.
    pub fn lose_chunk(&self, library: LibraryId, id: BlobId, n: u64) {
        self.with(|s| {
            let files = &mut s.libraries.get_mut(&library).unwrap().files;
            assert!(files.uploads[&id].chunks.contains_key(&n));
            files.unreadable.insert((id, n));
        });
    }

    /// All the server stores now.
    pub fn snapshot(&self) -> Snapshot {
        self.with(|s| Snapshot {
            libraries: s.libraries.clone(),
            seen: s.seen.clone(),
            lost: s.lost.clone(),
        })
    }

    /// Puts everything stored back to what it was at `snapshot`.
    pub fn restore(&self, snapshot: &Snapshot) {
        let Snapshot {
            libraries,
            seen,
            lost,
        } = snapshot.clone();
        self.with(|s| {
            s.libraries = libraries;
            s.seen = seen;
            s.lost = lost;
        });
    }

    /// Keeps the first `len` envelopes of a library's log and drops the rest, and keeps its devices
    /// and files as they are: a log cut short alone. [`Server::restore`] puts back all of it.
    pub fn roll_back(&self, library: LibraryId, len: usize) {
        self.with(|s| {
            let log = &mut s.libraries.get_mut(&library).unwrap().log;
            assert!(len <= log.len(), "the log is shorter than {len}");
            log.truncate(len);
        });
    }

    /// Lists a key as a device without any request.
    pub fn register(&self, library: LibraryId, key: VerifyingKey) {
        self.with(|s| {
            s.libraries
                .get_mut(&library)
                .unwrap()
                .devices
                .push(DeviceRecord {
                    public_key: key,
                    recovery: false,
                    wrap: None,
                    member_proof: None,
                    removed: false,
                    last_seen: None,
                })
        });
    }

    /// Marks a listed key removed, as a removal would, without any request.
    pub fn mark_removed(&self, library: LibraryId, key: VerifyingKey) {
        self.with(|s| {
            let devices = &mut s.libraries.get_mut(&library).unwrap().devices;
            let record = devices
                .iter_mut()
                .find(|d| d.public_key == key)
                .expect("the key is listed");
            record.removed = true;
        });
    }

    /// Every change in the log, opened with the library's keys.
    pub fn changes(&self, keys: &LibraryKeys) -> Vec<Change> {
        self.with(|s| {
            let library = &s.libraries[&keys.id];
            let mut changes = Vec::new();
            for bytes in &library.log {
                let opened = open(bytes, keys, |id| {
                    library
                        .devices
                        .iter()
                        .find(|d| !d.recovery && DeviceId::of(&d.public_key) == id)
                        .map(|d| d.public_key)
                });
                if let Ok(opened) = opened {
                    changes.extend(opened.changes);
                }
            }
            changes
        })
    }

    /// Every change in the log, opened with the library's keys, taking copies of one envelope once.
    pub fn changes_once(&self, keys: &LibraryKeys) -> Vec<Change> {
        let log = self.log(keys.id);
        let mut seen = HashSet::new();
        let mut kept = Vec::new();
        for (i, bytes) in log.iter().enumerate() {
            if seen.insert(bytes.clone()) {
                kept.push(i);
            }
        }
        self.with(|s| {
            let library = &s.libraries[&keys.id];
            let mut changes = Vec::new();
            for i in kept {
                let opened = open(&library.log[i], keys, |id| {
                    library
                        .devices
                        .iter()
                        .find(|d| !d.recovery && DeviceId::of(&d.public_key) == id)
                        .map(|d| d.public_key)
                });
                if let Ok(opened) = opened {
                    changes.extend(opened.changes);
                }
            }
            changes
        })
    }

    /// The server's clock, which requests must be stamped near.
    pub fn time(&self) -> u64 {
        self.with(|s| s.now)
    }

    /// Moves the server's clock on.
    pub fn advance(&self, secs: u64) {
        self.with(|s| s.now += secs);
    }

    /// Offers files or stops; on beginning to offer them, every library counts each id as claimed
    /// at its head.
    pub fn set_blobs(&self, on: bool) {
        self.with(|s| {
            if on && !s.caps.blobs {
                for library in s.libraries.values_mut() {
                    library.files.floor = library.files.floor.max(library.log.len() as u64);
                }
            }
            s.caps.blobs = on;
        });
    }

    /// Holds `id` complete, as an upload that ended would leave it.
    pub fn complete_directly(&self, library: LibraryId, id: BlobId) {
        self.with(|s| {
            let library = s.libraries.get_mut(&library).unwrap();
            library.files.complete.insert(id);
        });
    }

    /// Holds `bytes` complete, sealed under `keys`, as an honest upload would leave them.
    pub fn complete_with(&self, library: LibraryId, keys: &LibraryKeys, bytes: &[u8]) -> BlobId {
        let (id, blob) = sealed(keys, FileRef::of(bytes), bytes, self.time());
        self.with(|s| {
            let files = &mut s.libraries.get_mut(&library).unwrap().files;
            files.complete.insert(id);
            files.uploads.insert(id, blob);
            files.unreadable.retain(|(of, _)| *of != id);
        });
        id
    }

    pub fn tamper_chunk(&self, f: impl FnMut(BlobId, u64, Vec<u8>) -> Vec<u8> + Send + 'static) {
        self.with(|s| s.tamper_chunk = Some(Box::new(f)));
    }

    pub fn lie_have(&self, f: impl FnMut(BlobId, &mut BlobState) + Send + 'static) {
        self.with(|s| s.lie_have = Some(Box::new(f)));
    }

    pub fn lie_info(&self, f: impl FnMut(BlobId) -> Option<BlobInfo> + Send + 'static) {
        self.with(|s| s.lie_info = Some(Box::new(f)));
    }

    pub fn store_wrong(&self, f: impl FnMut(BlobId, u64, &mut Vec<u8>) + Send + 'static) {
        self.with(|s| s.store_wrong = Some(Box::new(f)));
    }

    /// The stored chunks of `id`, if an upload of it was begun.
    pub fn blob(&self, library: LibraryId, id: BlobId) -> Option<blobs::Blob> {
        self.with(|s| s.libraries[&library].files.uploads.get(&id).cloned())
    }

    /// Deletes what the rule lets the server delete now, and returns what it deleted. Nothing,
    /// while files are not offered.
    pub fn sweep(&self, library: LibraryId) -> Vec<blobs::Deletion> {
        self.with(|s| {
            if !s.caps.blobs {
                return Vec::new();
            }
            let wait = u64::from(s.caps.blob_wait_days.unwrap_or(7)) * blobs::DAY;
            let idle = s
                .caps
                .blob_incomplete_days
                .map(|d| s.now.saturating_sub(u64::from(d) * blobs::DAY));
            let now = s.now;
            let library = s.libraries.get_mut(&library).unwrap();
            let settling: Vec<DeviceId> = Devices {
                devices: library.devices.clone(),
            }
            .settling()
            .map(|d| DeviceId::of(&d.public_key))
            .collect();
            let head = library.log.len() as u64;
            library
                .files
                .sweep(&settling, head, now, now.saturating_sub(wait), idle)
        })
    }

    /// A library's files as the server holds them.
    pub fn files(&self, library: LibraryId) -> blobs::Files {
        self.with(|s| s.libraries[&library].files.clone())
    }

    /// Registers a token the policy verifies, and returns it.
    pub fn issue(&self, library: LibraryId, paid_until: u64, iat: u64, exp: u64) -> String {
        self.with(|s| {
            let token = format!("token-{}", s.tokens.len());
            let issued = Token {
                library,
                paid_until,
                iat,
                exp,
            };
            s.tokens.insert(token.clone(), issued);
            token
        })
    }

    pub fn count(&self, method: Method, path: &str) -> usize {
        self.with(|s| {
            s.requests
                .iter()
                .filter(|(m, t)| *m == method && t.starts_with(path))
                .count()
        })
    }
}

impl Transport for Server {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        let held = self.with(|s| match s.hold.take() {
            Some((mut f, handled, hold)) => {
                if f(&request) {
                    Some((handled, hold))
                } else {
                    s.hold = Some((f, handled, hold));
                    None
                }
            }
            None => None,
        });
        let answer = match held {
            Some((false, hold)) => {
                hold.reach();
                hold.released.notified().await;
                self.exchange(request)
            }
            Some((true, hold)) => {
                let answer = self.exchange(request);
                hold.reach();
                hold.released.notified().await;
                answer
            }
            None => self.exchange(request),
        };
        match answer {
            Some(answer) => answer,
            None => std::future::pending().await,
        }
    }
}

impl Server {
    /// The answer to one request, or none when it hangs.
    fn exchange(&self, request: Request) -> Option<Result<Response, TransportError>> {
        let mut state = self.state.lock().unwrap();
        state.counted += 1;
        let n = state.counted;
        let fail = state.fail_if.as_mut().is_some_and(|f| f(&request));
        if state.fail_at == Some(n) || fail {
            return Some(Err(TransportError::new("connection refused")));
        }
        if state.hang_at == Some((n, false)) {
            state.hang();
            return None;
        }
        state
            .requests
            .push((request.method, request.target.clone()));
        let limited = state.rate_limit_if.as_mut().is_some_and(|f| f(&request));
        let response = match state.respond.as_mut().and_then(|f| f(&request)) {
            Some(response) => response,
            None if limited => {
                let mut response = error(ErrorCode::RateLimited);
                response.headers.push(("retry-after".into(), "30".into()));
                response
            }
            None => state.handle(&request).unwrap_or_else(error),
        };
        let mut response = if state.widen {
            widened(response)
        } else {
            response
        };
        if state.dates {
            response.headers.push(("date".into(), http_date(state.now)));
        }
        state.answered.push(response.body.len());
        if state.hang_at == Some((n, true)) {
            state.hang();
            return None;
        }
        let lose = state.lose_if.as_mut().is_some_and(|f| f(&request));
        if state.lose_at == Some(n) || lose {
            return Some(Err(TransportError::new("connection reset")));
        }
        Some(Ok(response))
    }
}

/// `file` sealed from `bytes` under `keys`, as an honest uploader stores it.
pub fn sealed(keys: &LibraryKeys, file: FileRef, bytes: &[u8], now: u64) -> (BlobId, blobs::Blob) {
    let mut sealer = FileSealer::new(keys, file).unwrap();
    let info = BlobInfo::from(sealer.layout());
    let id = sealer.blob_id();
    let mut chunks = std::collections::BTreeMap::new();
    let mut rest = bytes;
    loop {
        while let Some(chunk) = sealer.next_chunk().unwrap() {
            chunks.insert(chunk.index, chunk.bytes);
        }
        if rest.is_empty() && chunks.len() as u64 == info.chunks {
            break;
        }
        let took = sealer.feed(rest).unwrap();
        rest = &rest[took..];
    }
    sealer.finish().unwrap();
    (
        id,
        blobs::Blob {
            info,
            chunks,
            touched: now,
        },
    )
}

fn no_content() -> Response {
    Response {
        status: 204,
        headers: Vec::new(),
        body: Vec::new(),
    }
}

/// Whether a route is served only while files are offered.
fn blob_route(route: &Route) -> bool {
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

impl State {
    /// The record of the device that signed a request to a route for devices only.
    fn device(&mut self, request: &Request, id: LibraryId) -> Result<DeviceRecord, ErrorCode> {
        let record = self.member(request, id)?;
        if record.recovery {
            return Err(ErrorCode::Forbidden);
        }
        Ok(record)
    }

    /// Refuses a list of more distinct ids than the server takes.
    fn id_list(&self, ids: &[BlobId]) -> Result<(), ErrorCode> {
        let distinct = ids.iter().collect::<BTreeSet<_>>().len();
        match self.caps.max_query_ids {
            Some(max) if distinct > max as usize => Err(ErrorCode::MalformedRequest),
            _ => Ok(()),
        }
    }

    /// Refuses a write of a blob that stores bytes while the library is not entitled or over its
    /// allowance.
    fn may_store(&self, id: LibraryId, adding: u64) -> Result<(), ErrorCode> {
        if !self.is_entitled(id) {
            return Err(ErrorCode::NotEntitled);
        }
        let used = self.libraries[&id].files.used();
        match self.allowance {
            Some(max) if used + adding > max => Err(ErrorCode::QuotaExceeded),
            _ => Ok(()),
        }
    }

    /// The shape a complete blob is answered with.
    fn info_of(&mut self, blob: BlobId, info: BlobInfo) -> BlobInfo {
        self.lie_info.as_mut().and_then(|f| f(blob)).unwrap_or(info)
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
        if self.caps.max_blob_bytes.is_some_and(|max| info.size > max) {
            return Err(ErrorCode::BlobTooLarge);
        }
        let files = &self.libraries[&id].files;
        let complete = files.is_complete(&blob);
        match files.uploads.get(&blob) {
            Some(b) if b.info != info => return Err(ErrorCode::BlobMismatch),
            None if complete => {
                let mut state = BlobState {
                    complete: true,
                    have: Vec::new(),
                };
                if let Some(f) = self.lie_have.as_mut() {
                    f(blob, &mut state);
                }
                return Ok(json(200, &state));
            }
            _ => {}
        }
        if !complete {
            if !self.is_entitled(id) {
                return Err(ErrorCode::NotEntitled);
            }
            if !files.uploads.contains_key(&blob) {
                self.may_store(id, 0)?;
                self.room(id, &[blob])?;
            }
        }
        let now = self.now;
        let files = &mut self.libraries.get_mut(&id).unwrap().files;
        let b = files.uploads.entry(blob).or_insert(blobs::Blob {
            info,
            chunks: std::collections::BTreeMap::new(),
            touched: now,
        });
        if !complete {
            b.touched = now;
        }
        let mut state = BlobState {
            complete,
            have: b.chunks.iter().map(|(n, c)| HaveChunk::of(*n, c)).collect(),
        };
        if let Some(f) = self.lie_have.as_mut() {
            f(blob, &mut state);
        }
        Ok(json(200, &state))
    }

    fn put_chunk(
        &mut self,
        id: LibraryId,
        blob: BlobId,
        n: u64,
        mut body: Vec<u8>,
    ) -> Result<Response, ErrorCode> {
        if body.len() > SEALED_CHUNK_LEN {
            return Err(ErrorCode::TooLarge);
        }
        let files = &self.libraries[&id].files;
        let b = files.uploads.get(&blob).ok_or(ErrorCode::BlobNotFound)?;
        if b.info.stored_chunk_len(n) != Some(body.len() as u64) {
            return Err(ErrorCode::MalformedRequest);
        }
        if files.is_complete(&blob) {
            return match b.chunks.get(&n) == Some(&body) {
                true => Ok(no_content()),
                false => Err(ErrorCode::BlobMismatch),
            };
        }
        if b.chunks.get(&n) != Some(&body) {
            let adding = body.len() as u64;
            let replaced = b.chunks.get(&n).map_or(0, |c| c.len() as u64);
            self.may_store(id, adding.saturating_sub(replaced))?;
        } else if !self.is_entitled(id) {
            return Err(ErrorCode::NotEntitled);
        }
        if let Some(f) = self.store_wrong.as_mut() {
            f(blob, n, &mut body);
        }
        let now = self.now;
        let files = &mut self.libraries.get_mut(&id).unwrap().files;
        files.unreadable.remove(&(blob, n));
        let b = files.uploads.get_mut(&blob).unwrap();
        b.chunks.insert(n, body);
        b.touched = now;
        Ok(no_content())
    }

    fn complete(
        &mut self,
        id: LibraryId,
        blob: BlobId,
        body: &[u8],
    ) -> Result<Response, ErrorCode> {
        let files = &self.libraries[&id].files;
        let b = files.uploads.get(&blob).ok_or(ErrorCode::BlobNotFound)?;
        let asked: CompleteBlob =
            serde_json::from_slice(body).map_err(|_| ErrorCode::MalformedRequest)?;
        let mut digest = BlobDigest::new(b.info.chunks);
        for (n, c) in &b.chunks {
            digest
                .add(*n, HaveChunk::of(*n, c).sha256)
                .map_err(|_| ErrorCode::Internal)?;
        }
        let info = b.info;
        if !files.is_complete(&blob) {
            // The file's state is answered before the library's entitlement.
            let Ok(held) = digest.finish() else {
                return Err(ErrorCode::BlobIncomplete);
            };
            if held != asked.digest {
                return Err(ErrorCode::BlobMismatch);
            }
            if !self.is_entitled(id) {
                return Err(ErrorCode::NotEntitled);
            }
            self.libraries
                .get_mut(&id)
                .unwrap()
                .files
                .complete
                .insert(blob);
        } else if digest.finish().ok() != Some(asked.digest) {
            return Err(ErrorCode::BlobMismatch);
        }
        let info = self.info_of(blob, info);
        Ok(json(200, &info))
    }

    fn whole(&mut self, id: LibraryId, blob: BlobId, body: Vec<u8>) -> Result<Response, ErrorCode> {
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
        if self.caps.max_blob_bytes.is_some_and(|max| info.size > max) {
            return Err(ErrorCode::BlobTooLarge);
        }
        let files = &self.libraries[&id].files;
        if let Some(b) = files.uploads.get(&blob) {
            if b.info != info {
                return Err(ErrorCode::BlobMismatch);
            }
            if files.is_complete(&blob) {
                if b.chunks.get(&0) != Some(&body) {
                    return Err(ErrorCode::BlobMismatch);
                }
                let info = self.info_of(blob, info);
                return Ok(json(200, &info));
            }
        } else if files.is_complete(&blob) {
            return Err(ErrorCode::BlobMismatch);
        } else {
            self.room(id, &[blob])?;
        }
        let replaced = files
            .uploads
            .get(&blob)
            .and_then(|b| b.chunks.get(&0))
            .map_or(0, |c| c.len() as u64);
        self.may_store(id, info.size.saturating_sub(replaced))?;
        let mut body = body;
        if let Some(f) = self.store_wrong.as_mut() {
            f(blob, 0, &mut body);
        }
        let now = self.now;
        let files = &mut self.libraries.get_mut(&id).unwrap().files;
        files.uploads.insert(
            blob,
            blobs::Blob {
                info,
                chunks: [(0, body)].into(),
                touched: now,
            },
        );
        files.complete.insert(blob);
        files.unreadable.remove(&(blob, 0));
        let info = self.info_of(blob, info);
        Ok(json(200, &info))
    }

    fn get_blob(&mut self, id: LibraryId, blob: BlobId) -> Result<Response, ErrorCode> {
        let files = &self.libraries[&id].files;
        let Some(b) = files.uploads.get(&blob) else {
            return Err(if files.is_complete(&blob) {
                ErrorCode::BlobIncomplete
            } else {
                ErrorCode::BlobNotFound
            });
        };
        if !files.is_complete(&blob) {
            return Err(ErrorCode::BlobIncomplete);
        }
        let info = b.info;
        let info = self.info_of(blob, info);
        Ok(json(200, &info))
    }

    fn get_chunk(&mut self, id: LibraryId, blob: BlobId, n: u64) -> Result<Response, ErrorCode> {
        let files = &self.libraries[&id].files;
        let b = files.uploads.get(&blob).ok_or(ErrorCode::BlobNotFound)?;
        if n >= b.info.chunks {
            return Err(ErrorCode::MalformedRequest);
        }
        if !files.is_complete(&blob) {
            return Err(ErrorCode::BlobIncomplete);
        }
        if files.unreadable.contains(&(blob, n)) {
            return Err(ErrorCode::Internal);
        }
        let mut body = b.chunks.get(&n).cloned().ok_or(ErrorCode::Internal)?;
        if let Some(f) = self.tamper_chunk.as_mut() {
            body = f(blob, n, body);
        }
        Ok(Response {
            status: 200,
            headers: vec![("content-type".into(), "application/octet-stream".into())],
            body,
        })
    }

    /// Refuses ids that need records the library has no room for.
    fn room(&self, id: LibraryId, ids: &[BlobId]) -> Result<(), ErrorCode> {
        let files = &self.libraries[&id].files;
        let new = files.new_records(ids);
        match self.max_records {
            Some(max) if new > 0 && files.records() + new > max => Err(ErrorCode::LibraryFull),
            _ => Ok(()),
        }
    }

    /// Appends `envelope`, signed by `record`'s key, claiming `ids` at its position, or at the
    /// head for a copy of an envelope the log holds; returns its position and whether it is new.
    fn append(
        &mut self,
        id: LibraryId,
        record: &DeviceRecord,
        envelope: &[u8],
        ids: &[BlobId],
    ) -> Result<(u64, bool), ErrorCode> {
        if self
            .caps
            .max_batch_bytes
            .is_some_and(|max| envelope.len() as u64 > max)
        {
            return Err(ErrorCode::TooLarge);
        }
        let opened = verify_envelope(envelope, &record.public_key)?;
        if opened.library != id {
            return Err(ErrorCode::EnvelopeWrongLibrary);
        }
        let log = &self.libraries[&id].log;
        let stored = log.iter().position(|stored| *stored == envelope);
        let held: usize = log.iter().map(Vec::len).sum();
        let full = self
            .caps
            .max_library_bytes
            .is_some_and(|max| (held + envelope.len()) as u64 > max);
        let new = stored.is_none() || self.store_again;
        if full && new {
            return Err(ErrorCode::LibraryFull);
        }
        self.room(id, ids)?;
        // An envelope the log holds is recognised before the policy, as the protocol allows.
        if new {
            self.writable(id)?;
        }
        let now = self.now;
        let store_again = self.store_again;
        let library = self.libraries.get_mut(&id).unwrap();
        let (seq, new) = match stored.filter(|_| !store_again) {
            Some(at) => (at as u64 + 1, false),
            None => {
                library.log.push(envelope.to_vec());
                (library.log.len() as u64, true)
            }
        };
        let at = if new { seq } else { library.log.len() as u64 };
        library.files.claim(ids, at, now);
        self.lost.remove(&(id, seq));
        Ok((seq, new))
    }

    /// What `token` gives `library`, as `(paid_until, iat)`: refused `not_entitled` unless the
    /// policy verifies it, for that library, before it expires.
    fn verify_token(
        &self,
        token: Option<&str>,
        library: LibraryId,
    ) -> Result<(u64, u64), ErrorCode> {
        token
            .and_then(|t| self.tokens.get(t))
            .filter(|t| t.library == library && self.now < t.exp)
            .map(|t| (t.paid_until, t.iat))
            .ok_or(ErrorCode::NotEntitled)
    }

    /// Whether the library is entitled now: unless `entitled` is false, always where the policy
    /// requires no entitlement, and otherwise while the newest token taken covers the clock. Every
    /// write the protocol refuses `not_entitled`, envelopes and blobs alike, asks this.
    fn is_entitled(&self, id: LibraryId) -> bool {
        self.entitled
            && (!self.requires_entitlement
                || self.libraries[&id]
                    .entitlement
                    .is_some_and(|(paid_until, _)| self.now <= paid_until))
    }

    /// Refuses a write to a library that is not entitled.
    fn writable(&self, id: LibraryId) -> Result<(), ErrorCode> {
        if self.is_entitled(id) {
            Ok(())
        } else {
            Err(ErrorCode::NotEntitled)
        }
    }

    /// The library's status: the stored blob bytes and the allowance they count against.
    fn status(&self, id: LibraryId) -> LibraryStatus {
        LibraryStatus {
            entitled: self.is_entitled(id),
            used_bytes: self.libraries[&id].files.used(),
            allowance_bytes: self.allowance,
        }
    }

    fn hang(&mut self) {
        self.hung = true;
        if let Some(waker) = self.hung_waker.take() {
            waker.wake();
        }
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
            self.now,
            self.caps.skew_secs,
        )?;
        if !self.seen.insert((auth.device, auth.nonce)) {
            return Err(ErrorCode::ReplayedRequest);
        }
        Ok(())
    }

    /// The record of the library's key that signed the request, checked in the server's order:
    /// the library, the key, the signature, the nonce, and only then whether the key was removed.
    /// Every request that is served moves the key's `last_seen` to the start of the hour; one
    /// refused as removed does not, which the protocol allows.
    fn member(&mut self, request: &Request, id: LibraryId) -> Result<DeviceRecord, ErrorCode> {
        let device = DeviceId::from_hex(header(request, HEADER_DEVICE)?)
            .ok_or(ErrorCode::Unauthenticated)?;
        let library = self.libraries.get(&id).ok_or(ErrorCode::LibraryNotFound)?;
        let key = library
            .devices
            .iter()
            .find(|d| DeviceId::of(&d.public_key) == device)
            .map(|d| d.public_key)
            .ok_or(ErrorCode::UnknownDevice)?;
        self.authenticate(request, &key)?;
        let hour = self.now - self.now % 3600;
        let record = self
            .libraries
            .get_mut(&id)
            .unwrap()
            .devices
            .iter_mut()
            .find(|d| d.public_key == key)
            .unwrap();
        if record.removed {
            return Err(ErrorCode::DeviceRemoved);
        }
        record.last_seen = Some(hour);
        Ok(record.clone())
    }

    fn handle(&mut self, request: &Request) -> Result<Response, ErrorCode> {
        let (route, query) = Route::parse(&request.target).ok_or(ErrorCode::NotFound)?;
        match (route, request.method) {
            (Route::Capabilities, Method::Get) => Ok(json(200, &self.caps)),
            (Route::Libraries, Method::Post) => {
                let create: CreateLibrary = serde_json::from_slice(&request.body)
                    .map_err(|_| ErrorCode::MalformedRequest)?;
                self.authenticate(request, &create.device_key)?;
                if !create.verify() || (create.wrap.is_some() && !create.verify_wrap()) {
                    return Err(ErrorCode::InvalidProof);
                }
                let token = create.entitlement.as_deref();
                let mut entitlement = None;
                if self.requires_entitlement && self.policy_first {
                    entitlement = Some(self.verify_token(token, create.library)?);
                }
                if self.libraries.contains_key(&create.library) {
                    return Err(ErrorCode::LibraryExists);
                }
                if self.requires_entitlement && entitlement.is_none() {
                    entitlement = Some(self.verify_token(token, create.library)?);
                }
                let devices = vec![
                    DeviceRecord {
                        public_key: create.device_key,
                        recovery: false,
                        wrap: self.stored_wrap.unwrap_or(create.wrap),
                        member_proof: self
                            .stored_proof
                            .unwrap_or(create.member_proof.map(Into::into)),
                        removed: false,
                        last_seen: Some(self.now - self.now % 3600),
                    },
                    DeviceRecord {
                        public_key: create.recovery_key,
                        recovery: true,
                        wrap: None,
                        member_proof: None,
                        removed: false,
                        last_seen: None,
                    },
                ];
                self.libraries.insert(
                    create.library,
                    Library {
                        devices: devices.clone(),
                        log: Vec::new(),
                        files: blobs::Files::default(),
                        entitlement,
                    },
                );
                Ok(json(201, &Devices { devices }))
            }
            (Route::Devices(id), Method::Get) => {
                self.member(request, id)?;
                let mut devices = self.libraries[&id].devices.clone();
                if std::mem::take(&mut self.stale_devices) {
                    devices.pop();
                }
                devices.retain(|d| !self.hidden.contains(&d.public_key));
                for d in &mut devices {
                    d.recovery |= self.marked_recovery.contains(&d.public_key);
                }
                Ok(json(200, &Devices { devices }))
            }
            (Route::Devices(id), Method::Post) => {
                self.member(request, id)?;
                let add: AddDevice = serde_json::from_slice(&request.body)
                    .map_err(|_| ErrorCode::MalformedRequest)?;
                if add.wrap.is_some() && !add.verify_wrap(id) {
                    return Err(ErrorCode::InvalidProof);
                }
                let max = self.caps.max_devices;
                let max_records = self.max_device_records;
                let library = self.libraries.get_mut(&id).unwrap();
                let record = DeviceRecord {
                    public_key: add.device_key,
                    recovery: false,
                    wrap: self.stored_wrap.unwrap_or(add.wrap),
                    member_proof: self
                        .stored_proof
                        .unwrap_or(add.member_proof.map(Into::into)),
                    removed: false,
                    last_seen: None,
                };
                let live = library
                    .devices
                    .iter()
                    .filter(|d| !d.recovery && !d.removed)
                    .count();
                let full = max.is_some_and(|max| live >= max as usize);
                let records = library.devices.iter().filter(|d| !d.recovery).count();
                let no_record = max_records.is_some_and(|max| records >= max);
                let status = match library
                    .devices
                    .iter_mut()
                    .find(|d| d.public_key == record.public_key)
                {
                    Some(listed) if !listed.removed => 200,
                    Some(_) if full => return Err(ErrorCode::DeviceLimit),
                    Some(listed) => {
                        *listed = record;
                        201
                    }
                    None if full || no_record => return Err(ErrorCode::DeviceLimit),
                    None => {
                        library.devices.push(record);
                        201
                    }
                };
                Ok(json(
                    status,
                    &Devices {
                        devices: library.devices.clone(),
                    },
                ))
            }
            (Route::Batches(id), Method::Post) => {
                let record = self.member(request, id)?;
                if record.recovery {
                    return Err(ErrorCode::Forbidden);
                }
                let (seq, _) = self.append(id, &record, &request.body, &[])?;
                Ok(json(200, &Appended { seq }))
            }
            (route, _) if !self.caps.blobs && blob_route(&route) => Err(ErrorCode::NotFound),
            (Route::BatchesClaiming(id), Method::Post) => {
                let record = self.device(request, id)?;
                let claiming = ClaimingAppend::decode(&request.body)
                    .map_err(|_| ErrorCode::MalformedRequest)?;
                self.id_list(&claiming.ids)?;
                let (seq, _) = self.append(id, &record, &claiming.envelope, &claiming.ids)?;
                Ok(json(200, &Appended { seq }))
            }
            (Route::Blob(id, blob), Method::Post) => {
                self.device(request, id)?;
                let info: BlobInfo = serde_json::from_slice(&request.body)
                    .map_err(|_| ErrorCode::MalformedRequest)?;
                self.begin(id, blob, info)
            }
            (Route::Blob(id, blob), Method::Get) => {
                self.device(request, id)?;
                self.get_blob(id, blob)
            }
            (Route::BlobChunk(id, blob, n), Method::Post) => {
                self.device(request, id)?;
                self.put_chunk(id, blob, n, request.body.clone())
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
                self.whole(id, blob, request.body.clone())
            }
            (Route::BlobsClaim(id), Method::Post) => {
                self.device(request, id)?;
                let asked: BlobIds = serde_json::from_slice(&request.body)
                    .map_err(|_| ErrorCode::MalformedRequest)?;
                self.id_list(&asked.ids)?;
                self.room(id, &asked.ids)?;
                self.writable(id)?;
                let now = self.now;
                let library = self.libraries.get_mut(&id).unwrap();
                let head = library.log.len() as u64;
                library.files.claim(&asked.ids, head, now);
                let missing = asked
                    .ids
                    .iter()
                    .filter(|i| !library.files.complete.contains(i))
                    .copied()
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect();
                Ok(json(200, &MissingBlobs { missing }))
            }
            (Route::BlobsQuery(id), Method::Post) => {
                self.device(request, id)?;
                let asked: BlobIds = serde_json::from_slice(&request.body)
                    .map_err(|_| ErrorCode::MalformedRequest)?;
                self.id_list(&asked.ids)?;
                let files = &self.libraries[&id].files;
                let complete = asked
                    .ids
                    .iter()
                    .filter(|i| files.complete.contains(i))
                    .copied()
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect();
                Ok(json(200, &CompleteBlobs { complete }))
            }
            (Route::BlobsRetire(id), Method::Post) => {
                let record = self.device(request, id)?;
                let retire: RetireBlobs = serde_json::from_slice(&request.body)
                    .map_err(|_| ErrorCode::MalformedRequest)?;
                self.id_list(&retire.ids)?;
                self.writable(id)?;
                let now = self.now;
                let library = self.libraries.get_mut(&id).unwrap();
                if retire.through > library.log.len() as u64 {
                    return Err(ErrorCode::MalformedRequest);
                }
                let retirement = blobs::Retirement {
                    through: retire.through,
                    arrived: now,
                    device: DeviceId::of(&record.public_key),
                };
                for blob in retire.ids.iter().collect::<BTreeSet<_>>() {
                    library.files.retire(*blob, retirement);
                }
                Ok(Response {
                    status: 204,
                    headers: Vec::new(),
                    body: Vec::new(),
                })
            }
            (Route::Settled(id), Method::Post) => {
                let record = self.device(request, id)?;
                let settled: Settled = serde_json::from_slice(&request.body)
                    .map_err(|_| ErrorCode::MalformedRequest)?;
                let library = self.libraries.get_mut(&id).unwrap();
                if settled.seq > library.log.len() as u64 {
                    return Err(ErrorCode::MalformedRequest);
                }
                let at = library
                    .files
                    .settled
                    .entry(DeviceId::of(&record.public_key))
                    .or_default();
                *at = (*at).max(settled.seq);
                Ok(Response {
                    status: 204,
                    headers: Vec::new(),
                    body: Vec::new(),
                })
            }
            (Route::RemoveDevice(_), _) if !self.caps.device_removal => Err(ErrorCode::NotFound),
            (Route::RemoveDevice(id), Method::Post) => {
                self.device(request, id)?;
                let remove: RemoveDevice = serde_json::from_slice(&request.body)
                    .map_err(|_| ErrorCode::MalformedRequest)?;
                let library = self.libraries.get_mut(&id).unwrap();
                let mut devices = Devices {
                    devices: library.devices.clone(),
                };
                let live = devices
                    .settling()
                    .any(|d| DeviceId::of(&d.public_key) == remove.device);
                devices.remove(remove.device)?;
                library.devices = devices.devices.clone();
                if live {
                    self.closed.push((id, remove.device));
                }
                Ok(json(200, &devices))
            }
            (Route::Status(id), Method::Get) => {
                self.device(request, id)?;
                Ok(json(200, &self.status(id)))
            }
            (Route::Entitlement(id), Method::Post) => {
                self.device(request, id)?;
                let presented: Entitlement = serde_json::from_slice(&request.body)
                    .map_err(|_| ErrorCode::MalformedRequest)?;
                if self.requires_entitlement {
                    let (paid_until, iat) = self.verify_token(Some(&presented.entitlement), id)?;
                    let library = self.libraries.get_mut(&id).unwrap();
                    if library.entitlement.is_none_or(|(_, held)| iat > held) {
                        library.entitlement = Some((paid_until, iat));
                    }
                }
                Ok(json(200, &self.status(id)))
            }
            (Route::Batches(id), Method::Get) => {
                if self.member(request, id)?.recovery {
                    return Err(ErrorCode::Forbidden);
                }
                let parse = if self.caps.read_have {
                    ReadBatches::parse_query_with_have
                } else {
                    ReadBatches::parse_query
                };
                let mut read =
                    parse(query.unwrap_or("")).map_err(|_| ErrorCode::MalformedRequest)?;
                if self.ignores_have {
                    read.have = None;
                }
                let limit = read
                    .limit
                    .unwrap_or(u32::MAX)
                    .min(self.caps.max_page_batches.unwrap_or(u32::MAX))
                    as usize;
                let log = &self.libraries[&id].log;
                let mut after = (read.after as usize).min(log.len());
                let mut matched = false;
                if let Some(have) = read.have {
                    let held = log.get(read.after as usize - 1);
                    matched = held.is_some_and(|e| <[u8; 32]>::from(Sha256::digest(e)) == have);
                    if !matched {
                        after = (read.after as usize - 1).min(log.len());
                    }
                }
                let most = self.caps.max_page_bytes.unwrap_or(u64::MAX);
                let mut bytes = 0;
                let batches: Vec<StoredBatch> = log[after..]
                    .iter()
                    .take(limit)
                    // One envelope longer than a page may be still comes alone.
                    .take_while(|envelope| {
                        let first = bytes == 0;
                        bytes += envelope.len() as u64;
                        first || bytes <= most
                    })
                    .enumerate()
                    .take_while(|(i, _)| !self.lost.contains(&(id, (after + i + 1) as u64)))
                    .map(|(i, envelope)| StoredBatch {
                        seq: (after + i + 1) as u64,
                        envelope: envelope.clone(),
                    })
                    .collect();
                if batches.is_empty() && after < log.len() {
                    return Err(ErrorCode::Internal);
                }
                let page = BatchPage {
                    more: after + batches.len() < log.len(),
                    batches,
                    matched,
                };
                let body = match self.tamper.as_mut() {
                    Some(tamper) => tamper(page),
                    None => page.encode(),
                };
                Ok(Response {
                    status: 200,
                    headers: vec![("content-type".into(), "application/octet-stream".into())],
                    body,
                })
            }
            _ => Err(ErrorCode::MethodNotAllowed),
        }
    }
}

pub const SCHEMA: &[&str] = &[
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT NOT NULL, year INTEGER)",
    "CREATE TABLE notes (
        id INTEGER PRIMARY KEY,
        book_id INTEGER REFERENCES books(id) ON DELETE CASCADE,
        body TEXT)",
    "CREATE TABLE settings (key TEXT NOT NULL PRIMARY KEY, value TEXT NOT NULL)",
];

pub fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("year"),
        Collection::minted("notes", "notes", "id")
            .owner("book_id", "books")
            .field_reporting_conflicts("body"),
        Collection::natural("settings", "settings", &["key"])
            .field("key")
            .field("value"),
    ])
    .unwrap()
}

pub struct Peer {
    pub conn: SqliteConnection,
    pub replica: Replica,
    pub credentials: Credentials,
}

impl Peer {
    pub async fn new(credentials: Credentials) -> Peer {
        let options = SqliteConnectOptions::from_str("sqlite::memory:").unwrap();
        Peer::create(options, credentials).await
    }

    /// A new replica over a database file.
    pub async fn new_at(path: &std::path::Path, credentials: Credentials) -> Peer {
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true);
        Peer::create(options, credentials).await
    }

    async fn create(options: SqliteConnectOptions, credentials: Credentials) -> Peer {
        Peer::installing_over(options, credentials, &[], Replica::new(registry())).await
    }

    /// A new database in memory holding the rows `rows` writes before `replica` first installs
    /// over them.
    pub async fn new_over(credentials: Credentials, rows: &[&str], replica: Replica) -> Peer {
        let options = SqliteConnectOptions::from_str("sqlite::memory:").unwrap();
        Peer::installing_over(options, credentials, rows, replica).await
    }

    async fn installing_over(
        options: SqliteConnectOptions,
        credentials: Credentials,
        rows: &[&str],
        replica: Replica,
    ) -> Peer {
        let mut conn = options.foreign_keys(true).connect().await.unwrap();
        for sql in SCHEMA.iter().chain(rows) {
            sqlx::query(AssertSqlSafe(*sql))
                .execute(&mut conn)
                .await
                .unwrap();
        }
        replica.install(&mut conn).await.unwrap();
        Peer {
            conn,
            replica,
            credentials,
        }
    }

    /// A replica over a database file that already holds the schema, such as a backup.
    pub async fn open(path: &std::path::Path, credentials: Credentials) -> Peer {
        let mut conn = SqliteConnectOptions::new()
            .filename(path)
            .foreign_keys(true)
            .connect()
            .await
            .unwrap();
        let replica = Replica::new(registry());
        replica.install(&mut conn).await.unwrap();
        Peer {
            conn,
            replica,
            credentials,
        }
    }

    /// Writes a copy of the database to `path`.
    pub async fn back_up(&mut self, path: &std::path::Path) {
        let _ = std::fs::remove_file(path);
        let path = path.to_str().unwrap();
        assert!(!path.contains('\''));
        sqlx::query(AssertSqlSafe(format!("VACUUM INTO '{path}'")))
            .execute(&mut self.conn)
            .await
            .unwrap();
    }

    pub async fn run(&mut self, sql: &str) {
        sqlx::query(AssertSqlSafe(sql))
            .execute(&mut self.conn)
            .await
            .unwrap();
    }

    pub async fn sync(&mut self, server: &Server) -> Result<SyncReport, Error> {
        sync(
            &mut self.conn,
            &self.replica,
            server,
            &self.credentials,
            now,
        )
        .await
    }

    pub async fn cursor(&mut self) -> u64 {
        fongo_sync_client::cursor(&mut self.conn, self.credentials.library_id())
            .await
            .unwrap()
    }

    pub async fn lines(&mut self, sql: &str) -> Vec<String> {
        sqlx::query_scalar(AssertSqlSafe(sql))
            .fetch_all(&mut self.conn)
            .await
            .unwrap()
    }

    /// Every row, each with the global id of its entity and of the entity it names.
    pub async fn dump(&mut self) -> Vec<String> {
        let books: Vec<(i64, String, Option<i64>)> =
            sqlx::query_as("SELECT id, title, year FROM books")
                .fetch_all(&mut self.conn)
                .await
                .unwrap();
        let notes: Vec<(i64, Option<String>, Option<i64>)> =
            sqlx::query_as("SELECT id, body, book_id FROM notes")
                .fetch_all(&mut self.conn)
                .await
                .unwrap();
        let mut lines = Vec::new();
        for (id, title, year) in books {
            let gid = self.gid("books", Some(id)).await;
            let year = year.map_or("-".to_string(), |y| y.to_string());
            lines.push(format!(
                "book {} {title} y={year}",
                gid.as_deref().unwrap_or("UNMAPPED")
            ));
        }
        for (id, body, book) in notes {
            let gid = self.gid("notes", Some(id)).await;
            let book = self.gid("books", book).await;
            lines.push(format!(
                "note {} {} b={}",
                gid.as_deref().unwrap_or("UNMAPPED"),
                body.as_deref().unwrap_or("-"),
                book.as_deref().unwrap_or("-"),
            ));
        }
        lines.extend(
            self.settings()
                .await
                .into_iter()
                .map(|s| format!("setting {s}")),
        );
        lines.sort();
        lines
    }

    async fn gid(&mut self, collection: &str, id: Option<i64>) -> Option<String> {
        let id = id?;
        let gid = self
            .replica
            .gid_of(&mut self.conn, collection, id)
            .await
            .unwrap();
        gid.map(|gid| gid.to_hex())
    }

    /// The merged state: the winning entry of every field, and which entities are one.
    pub async fn merged(&mut self) -> String {
        let inspection = self.replica.inspect(&mut self.conn).await.unwrap();
        format!("{:#?}\n{:#?}", inspection.registers, inspection.aliases)
    }

    pub async fn settings(&mut self) -> Vec<String> {
        self.lines("SELECT key || '=' || value FROM settings ORDER BY key")
            .await
    }
}

/// Whether `request` appends an envelope.
pub fn is_append(request: &Request) -> bool {
    request.method == Method::Post && request.target.ends_with("/batches")
}

/// Whether `request` reads the log.
pub fn is_read(request: &Request) -> bool {
    request.method == Method::Get && request.target.contains("/batches")
}

/// Puts the client's tables back to layout 8, as a build of that layout would have left them: it
/// packed into `blobs_seen` what `none_named` and `unreported_since` say. Tests that go further
/// back begin here.
pub async fn as_layout_eight(conn: &mut SqliteConnection) {
    for sql in [
        "UPDATE fongo_client_state SET blobs_seen =
            (coalesce(unreported_since, 0) << 2) | 2 | coalesce(blobs_seen, 0)
          WHERE none_named = 1",
        "ALTER TABLE fongo_client_state DROP COLUMN none_named",
        "ALTER TABLE fongo_client_state DROP COLUMN unreported_since",
        "DROP TABLE fongo_client_listed",
        "DROP TABLE IF EXISTS fongo_client_unsent",
        "ALTER TABLE fongo_client_state DROP COLUMN exact_at",
        "ALTER TABLE fongo_client_state DROP COLUMN devices_rev",
        "UPDATE fongo_client_meta SET layout = 8",
    ] {
        sqlx::query(sql).execute(&mut *conn).await.unwrap();
    }
}

/// A directory of its own for one call's files, even where tests running at once in one process
/// give the same name.
pub fn scratch(name: &str) -> std::path::PathBuf {
    static CALLS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let call = CALLS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("client-{name}-{}-{call}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Syncs every peer in turn until a whole round moves nothing.
pub async fn settle(peers: &mut [Peer], server: &Server) {
    for _ in 0..10 {
        let mut moved = false;
        for peer in peers.iter_mut() {
            let report = peer.sync(server).await.unwrap();
            moved |= report.sent > 0 || report.received > 0;
        }
        if !moved {
            return;
        }
    }
    panic!("the peers never stopped sending");
}

/// Every peer holds the same rows and the same merged state, and every row has a global id.
pub async fn assert_converged(peers: &mut [Peer]) -> Vec<String> {
    let first = peers[0].dump().await;
    let merged = peers[0].merged().await;
    assert!(
        !first.iter().any(|line| line.contains("UNMAPPED")),
        "a row has no global id: {first:#?}"
    );
    for peer in peers.iter_mut().skip(1) {
        assert_eq!(peer.dump().await, first);
        assert_eq!(peer.merged().await, merged);
    }
    first
}

/// No change sits in the log twice but in copies of one envelope: nothing was sealed into two
/// different envelopes.
pub fn assert_no_change_sent_twice(server: &Server, keys: &LibraryKeys) {
    let changes = server.changes_once(keys);
    let mut seen = HashSet::new();
    for change in &changes {
        let key = (
            change.collection.clone(),
            change.gid,
            change.field.clone(),
            change.clock,
        );
        assert!(seen.insert(key), "sent twice: {change:?}");
    }
}

/// Seals `plaintext` as the protocol seals a batch, writing `format` as the envelope's format in
/// its bytes, its signature and its associated data: what a version that kept the layout but
/// wrote that format would send. With `ENVELOPE_FORMAT` and `encode_batch`'s output it is
/// exactly what `seal` writes.
pub fn seal_as(
    format: u8,
    plaintext: &[u8],
    keys: &LibraryKeys,
    epoch: u32,
    device: &SigningKey,
    nonce: [u8; 24],
) -> Vec<u8> {
    use chacha20poly1305::aead::{Aead, KeyInit, Payload};

    let mut info = b"fongo-sync/v1/batch-key".to_vec();
    info.extend_from_slice(&epoch.to_be_bytes());
    let mut key = [0u8; 32];
    hkdf::Hkdf::<sha2::Sha256>::new(Some(&keys.id.0), keys.secret())
        .expand(&info, &mut key)
        .unwrap();
    let device_id = DeviceId::of(&device.verifying_key());
    let mut aad = b"fongo-sync/v1/batch\0".to_vec();
    aad.push(format);
    aad.extend_from_slice(&keys.id.0);
    aad.extend_from_slice(&device_id.0);
    aad.extend_from_slice(&epoch.to_be_bytes());
    let ciphertext = chacha20poly1305::XChaCha20Poly1305::new(&key.into())
        .encrypt(
            chacha20poly1305::XNonce::from_slice(&nonce),
            Payload {
                msg: plaintext,
                aad: &aad,
            },
        )
        .unwrap();
    let mut out = vec![format];
    out.extend_from_slice(&keys.id.0);
    out.extend_from_slice(&device_id.0);
    out.extend_from_slice(&epoch.to_be_bytes());
    out.extend_from_slice(&nonce);
    put_varint(&mut out, ciphertext.len() as u64);
    out.extend_from_slice(&ciphertext);
    sign_unsigned(out, device)
}

/// Appends to an envelope's unsigned bytes `device`'s signature over them.
fn sign_unsigned(mut unsigned: Vec<u8>, device: &SigningKey) -> Vec<u8> {
    use ed25519_dalek::Signer;

    let mut message = b"fongo-sync/v1/envelope\0".to_vec();
    message.extend_from_slice(&unsigned);
    unsigned.extend_from_slice(&device.sign(&message).to_bytes());
    unsigned
}

/// `envelope` signed again by `device`, so that what was changed in it is all that is wrong.
pub fn re_signed(envelope: &Envelope, device: &SigningKey) -> Vec<u8> {
    let bytes = envelope.encode();
    sign_unsigned(bytes[..bytes.len() - 64].to_vec(), device)
}

/// `encode_batch`'s bytes with another format and flags.
pub fn batch_as(format: u8, flags: u8, changes: &[Change]) -> Vec<u8> {
    let mut bytes = encode_batch(changes);
    bytes[0] = format;
    bytes[1] = flags;
    bytes
}

/// A batch of `changes` in the current format, but with the first change's value written as
/// `tag` followed by `payload`, as a version with a type of value this build lacks would.
pub fn batch_with_value(changes: &[Change], tag: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = vec![BATCH_FORMAT, 0];
    put_varint(&mut out, changes.len() as u64);
    let first = &changes[0];
    put_varint(&mut out, first.collection.len() as u64);
    out.extend_from_slice(first.collection.as_bytes());
    out.extend_from_slice(&first.gid.0);
    put_varint(&mut out, first.field.len() as u64);
    out.extend_from_slice(first.field.as_bytes());
    out.push(tag);
    out.extend_from_slice(payload);
    out.extend_from_slice(&first.clock.wall_ms.to_be_bytes());
    out.extend_from_slice(&first.clock.counter.to_be_bytes());
    out.extend_from_slice(&first.clock.node.0);
    for change in &changes[1..] {
        // A batch of one change: format, flags and a count of 1, then the change.
        out.extend_from_slice(&encode_batch(std::slice::from_ref(change))[3..]);
    }
    out
}

fn put_varint(out: &mut Vec<u8>, mut n: u64) {
    while n >= 0x80 {
        out.push((n as u8) | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}
