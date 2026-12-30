//! Moving files' bytes: uploads of what this device holds and the server lacks, from their durable
//! queue, and what [`crate::download`] shares with them.
//!
//! No transaction spans a request: every row is read, and every change to the queue is made, in a
//! short transaction of its own on the caller's connection. A crash, a lost answer or a dropped
//! future at any point leaves the row queued, and a later run takes it up again once the dropped
//! run's hold on it has run out. Uploads never write the replica, and never change what is
//! claimed, settled or skipped; the one record of theirs that bears on deleting a file is a
//! candidate to retire, which the settle phase judges again from one read of the state.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use fongo_sync_protocol::api::{
    BlobDigest, BlobIds, BlobInfo, BlobState, Capabilities, CompleteBlob, CompleteBlobs, ErrorCode,
    HaveChunk, Route,
};
use fongo_sync_protocol::{
    BlobId, ContentHash, FileRef, FileSealer, LibraryId, random_request_nonce,
};
use fongo_sync_sqlite::{Fetch, Replica};
use sha2::{Digest, Sha256};
use sqlx::SqliteConnection;

use crate::begin::writing;
use crate::credentials::Credentials;
use crate::error::Error;
use crate::files::{self, id_limit};
use crate::queue::{self, FileRefusal, Leased, Queue, Queued, Retry};
use crate::rpc::{Body, Rpc, json};
use crate::state;
use crate::store::{FileReader, FileStore};
use crate::sync::{Pace, pause};
use crate::transport::{Method, Transport};

/// Seconds in a day: the longest wait of a parked upload, and the wait of one too large.
pub(crate) const DAY: u64 = 86_400;
/// Bytes read from the store at a time.
pub(crate) const READ_LEN: usize = 1 << 16;
/// Lists of contents the state refers to that one upload run looks at.
const NAMED_LISTS: usize = 4;
/// Maximum queue rows buffered at a time, even when the app requests
/// every file. After skipping unavailable files, keep reading in batches.
pub(crate) const READ_ON: usize = 100;

/// What one [`upload`] or [`crate::download`] run did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct TransferReport {
    /// The server offered files ([`Capabilities::blobs`]); when it did not, nothing was sent and
    /// the queues are as they were.
    pub offered: bool,
    /// Files uploaded or found complete on the server (upload), or accepted, found held or
    /// forgotten as no longer wanted (download).
    pub done: usize,
    /// Stored bytes sent or received, chunks' nonces and tags included.
    pub bytes: u64,
    /// Files set aside with a refusal of their own, to try again later. An upload counts among
    /// them, once, each file the state names that it found neither on the server nor in the store
    /// for a day or more: [`crate::file_status`] says which, as [`crate::FileStatus::ToUpload`]
    /// with [`FileRefusal::NotOnServer`].
    pub parked: usize,
    /// Files the store could not serve now ([`crate::StoreError::not_now`]), left due as they
    /// were.
    pub away: usize,
    /// A refusal for the whole library that ended the run: [`FileRefusal::NotEntitled`],
    /// [`FileRefusal::OverAllowance`] or [`FileRefusal::LibraryFull`].
    pub stopped: Option<FileRefusal>,
    /// Rows due at the end of the run.
    pub waiting: usize,
}

/// What became of one file.
pub(crate) enum Outcome {
    Done,
    /// Set aside for retry, with the refusal to show, if any.
    Park(Option<FileRefusal>, Retry),
    /// A refusal for the whole library.
    Stop(FileRefusal),
    /// Another run holds the file now: left to it, nothing written.
    Elsewhere,
    /// The store cannot serve the file now: left due as it was.
    Away,
}

/// Whether the store answered that it cannot serve a file now.
pub(crate) fn not_now(error: &Error) -> bool {
    matches!(error, Error::Store(e) if e.is_not_now())
}

/// Whether a failure is the file's own, to set it aside and go on with the next: the store
/// failed on it, or the server answered it in a way this build does not expect. A store with no
/// room, a transport failure, a clock too far off, a removed device, a library the server no longer serves, a server
/// over a temporary limit or a database failure ends the run, and so does a [`server_failure`]
/// until it has met the same file in several runs.
pub(crate) fn file_failure(error: &Error) -> bool {
    match error {
        Error::Store(e) => !e.is_full(),
        Error::MalformedResponse(_) => true,
        Error::Server { code, .. } => !ends_the_run(*code),
        _ => false,
    }
}

/// Whether the server, or a gateway before it, failed rather than answered what it was asked: most
/// likely it would fail at the next request too. A gateway also says so with a status of 408, where
/// its time for the request ran out, or 425, where it would not pass the request on yet.
pub(crate) fn server_failure(error: &Error) -> bool {
    matches!(
        error,
        Error::Server {
            status: 500..,
            code: ErrorCode::Internal | ErrorCode::Unknown,
        } | Error::Server {
            status: 408 | 425,
            code: ErrorCode::Unknown,
        }
    )
}

/// Whether a refusal is the run's rather than one request's.
fn ends_the_run(code: ErrorCode) -> bool {
    matches!(
        code,
        ErrorCode::DeviceRemoved
            | ErrorCode::RateLimited
            | ErrorCode::LibraryLapsed
            | ErrorCode::LibraryDeleted
    )
}

/// A request's answer: its body, or the code the server refused it with. Any other failure is
/// the run's, or one with no code to act on, kept with its status for [`server_failure`].
pub(crate) type Answer = Result<Vec<u8>, ErrorCode>;

fn answer(result: Result<Vec<u8>, Error>) -> Result<Answer, Error> {
    match result {
        Ok(body) => Ok(Ok(body)),
        Err(Error::Server { code, .. })
            if !ends_the_run(code) && !matches!(code, ErrorCode::Internal | ErrorCode::Unknown) =>
        {
            Ok(Err(code))
        }
        Err(error) => Err(error),
    }
}

/// The refusal for the whole library that `code` is, if it is one.
fn library_refusal(code: ErrorCode) -> Option<FileRefusal> {
    match code {
        ErrorCode::NotEntitled => Some(FileRefusal::NotEntitled),
        ErrorCode::QuotaExceeded => Some(FileRefusal::OverAllowance),
        ErrorCode::LibraryFull => Some(FileRefusal::LibraryFull),
        _ => None,
    }
}

pub(crate) fn refused(code: ErrorCode) -> Error {
    Error::Server {
        status: code.status(),
        code,
    }
}

pub(crate) fn store_error(error: crate::store::StoreError) -> Error {
    Error::Store(error)
}

/// Reject an impossible count before indexing the buffer or treating the
/// contents as damaged. A store read error preserves a durable partial.
pub(crate) fn read_count(n: usize, limit: usize) -> Result<usize, Error> {
    if n > limit {
        return Err(Error::Store(crate::store::StoreError::new(
            "file store reported more bytes than the read buffer holds",
        )));
    }
    Ok(n)
}

/// Runs `f` in a transaction of its own, which takes the write lock first ([`writing`]).
pub(crate) async fn write<F, R>(conn: &mut SqliteConnection, f: F) -> Result<R, Error>
where
    F: AsyncFnOnce(&mut SqliteConnection) -> Result<R, Error>,
{
    write_held(&Held::default(), conn, f).await
}

/// [`write`], counting in `held` how long it holds the lock.
pub(crate) async fn write_held<F, R>(
    held: &Held,
    conn: &mut SqliteConnection,
    f: F,
) -> Result<R, Error>
where
    F: AsyncFnOnce(&mut SqliteConnection) -> Result<R, Error>,
{
    let mut tx = writing(conn).await?;
    let began = Instant::now();
    let out = f(&mut tx).await?;
    tx.commit().await?;
    held.since(began);
    Ok(out)
}

/// How long a run has held the write lock, in nanoseconds, since it last left it free. Small files
/// leave next to nothing between a run's writes, so a writer waiting in SQLite's busy handler,
/// which sleeps up to 100 ms between tries, would find the lock free only by chance until the run
/// ended or its timeout did. So a run leaves the lock free as a sync does by default ([`Pace`]).
#[derive(Default)]
pub(crate) struct Held(AtomicU64);

impl Held {
    /// Counts a write that began at `began` and has ended.
    fn since(&self, began: Instant) {
        let held = u64::try_from(began.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.0.fetch_add(held, Ordering::Relaxed);
    }

    /// Before the next file: leaves the lock free for a while once the run has held it for long.
    pub(crate) async fn turn(&self) {
        let pace = Pace::default();
        if Duration::from_nanos(self.0.load(Ordering::Relaxed)) >= pace.hold {
            pause(pace.pause).await;
            self.0.store(0, Ordering::Relaxed);
        }
    }
}

/// What a run needs of its caller.
pub(crate) struct Run<'a, T, N> {
    pub(crate) rpc: Rpc<'a, T, N>,
    pub(crate) replica: &'a Replica,
    pub(crate) credentials: &'a Credentials,
    pub(crate) library: LibraryId,
    pub(crate) caps: Capabilities,
    /// This run's mark on the rows it works on.
    pub(crate) token: [u8; 16],
    pub(crate) held: Held,
}

impl<T: Transport, N: Fn() -> u64 + Sync> Run<'_, T, N> {
    pub(crate) fn now(&self) -> u64 {
        (self.rpc.now)()
    }

    async fn post(&self, route: Route, body: Body) -> Result<Answer, Error> {
        answer(
            self.rpc
                .call(
                    Method::Post,
                    route.path(),
                    body,
                    Some(self.credentials.device()),
                )
                .await,
        )
    }

    pub(crate) async fn get(&self, route: Route) -> Result<Answer, Error> {
        answer(
            self.rpc
                .call(
                    Method::Get,
                    route.path(),
                    Body::Empty,
                    Some(self.credentials.device()),
                )
                .await,
        )
    }

    pub(crate) fn id(&self, file: &FileRef) -> BlobId {
        self.credentials
            .library()
            .file_name_key()
            .blob_id(&file.hash)
    }

    /// The ids of `ids` the server holds complete, asked in lists it takes.
    pub(crate) async fn complete(&self, ids: &[BlobId]) -> Result<HashSet<BlobId>, Error> {
        let mut out = HashSet::new();
        // Ask once per content even if several references name it.
        let mut seen = HashSet::new();
        let unique: Vec<_> = ids.iter().copied().filter(|id| seen.insert(*id)).collect();
        drop(seen);
        for list in unique.chunks(id_limit(&self.caps)) {
            let body = serde_json::to_vec(&BlobIds { ids: list.to_vec() })
                .map_err(|_| Error::MalformedResponse("unserialisable"))?;
            let body = match self
                .post(Route::BlobsQuery(self.library), Body::Json(body))
                .await?
            {
                Ok(body) => body,
                Err(code) => return Err(refused(code)),
            };
            let complete: CompleteBlobs =
                json(&body, "a query's answer is not the documented JSON")?;
            // An unsolicited id must never authorize deleting a local copy.
            let requested: HashSet<_> = list.iter().copied().collect();
            out.extend(
                complete
                    .complete
                    .into_iter()
                    .filter(|id| requested.contains(id)),
            );
        }
        Ok(out)
    }

    /// How long a blob begun with another shape may keep its record.
    fn incomplete_wait(&self) -> u64 {
        self.caps
            .blob_incomplete_days
            .map_or(DAY, |d| u64::from(d) * DAY)
    }
}

/// Reads the capabilities, prepares the client's tables and says whether files are offered.
pub(crate) async fn begin<'a, T: Transport, N: Fn() -> u64 + Sync>(
    conn: &mut SqliteConnection,
    replica: &'a Replica,
    transport: &'a T,
    credentials: &'a Credentials,
    now: &'a N,
) -> Result<Run<'a, T, N>, Error> {
    let library = credentials.library_id();
    write(conn, async |tx: &mut SqliteConnection| {
        state::ensure(tx, library).await
    })
    .await?;
    contact(replica, transport, credentials, now).await
}

async fn contact<'a, T: Transport, N: Fn() -> u64 + Sync>(
    replica: &'a Replica,
    transport: &'a T,
    credentials: &'a Credentials,
    now: &'a N,
) -> Result<Run<'a, T, N>, Error> {
    let library = credentials.library_id();
    let rpc = Rpc { transport, now };
    let caps = rpc.capabilities().await?;
    let token = random_request_nonce().map_err(|_| Error::Randomness)?;
    Ok(Run {
        rpc,
        replica,
        credentials,
        library,
        caps,
        token,
        held: Held::default(),
    })
}

/// A digest of the registry's fetch modes: SHA-256 of each file field's collection, field and
/// mode, one line each.
fn fetch_digest(replica: &Replica) -> Vec<u8> {
    let mut hash = Sha256::new();
    for (collection, field, mode) in replica.registry().fetch_modes() {
        let mode = if mode == Fetch::Automatic { "A" } else { "D" };
        hash.update(format!("{collection}\t{field}\t{mode}\n").as_bytes());
    }
    hash.finalize().to_vec()
}

/// The fetch modes a transfer observed in this library. Check them with
/// the write lock held before applying a page or taking a queued download.
pub(crate) struct FetchModes {
    digest: Vec<u8>,
    resets: i64,
}

impl FetchModes {
    /// None if another transfer changed modes or the library was reset.
    pub(crate) async fn pending(
        &self,
        tx: &mut SqliteConnection,
        library: LibraryId,
    ) -> Result<Option<i64>, Error> {
        Ok(sqlx::query_scalar(
            "SELECT rescan FROM main.fongo_client_state
              WHERE library = ? AND fetch_digest = ? AND resets = ?",
        )
        .bind(&library.0[..])
        .bind(&self.digest[..])
        .bind(self.resets)
        .fetch_optional(tx)
        .await?)
    }
}

/// Uploads and downloads set the device's fetch modes in their first write.
/// A slow capabilities response must not put an older registry back in force.
/// A failed request leaves the walk pending for a later transfer.
pub(crate) async fn begin_transfer<'a, T: Transport, N: Fn() -> u64 + Sync, S: FileStore>(
    conn: &mut SqliteConnection,
    replica: &'a Replica,
    transport: &'a T,
    credentials: &'a Credentials,
    store: &S,
    now: &'a N,
    queue: Queue,
) -> Result<(Run<'a, T, N>, FetchModes), Error> {
    let (library, digest) = (credentials.library_id(), fetch_digest(replica));
    let (walk, resets) = write(conn, async |tx: &mut SqliteConnection| {
        state::ensure(tx, library).await?;
        queue.index_transfer_order(tx).await?;
        queue::correct_retries(tx, queue, library, now()).await?;
        sqlx::query(
            "UPDATE main.fongo_client_state SET rescan = 1, fetch_digest = ?1
              WHERE library = ?2 AND fetch_digest IS NOT ?1",
        )
        .bind(&digest[..])
        .bind(&library.0[..])
        .execute(&mut *tx)
        .await?;
        let pending: (i64, i64) =
            sqlx::query_as("SELECT rescan, resets FROM main.fongo_client_state WHERE library = ?")
                .bind(&library.0[..])
                .fetch_one(&mut *tx)
                .await?;
        Ok(pending)
    })
    .await?;
    let observed = FetchModes { digest, resets };
    let run = contact(replica, transport, credentials, now).await?;
    if run.caps.blobs && walk != 0 {
        rescan(&run, conn, store, &observed).await?;
    }
    Ok((run, observed))
}

/// Walks the state's references into the contents the state refers to and the download queue
/// while the tables say to: after an upgrade from a layout that kept no queues, and whenever the
/// registry's fetch modes differ from those of the last walk. A file fetched automatically that
/// the store lacks, or fails on, is queued for download. Uploads are left to the look at the
/// contents the state refers to, which asks the server about a content before this device sends
/// it, so that a walk sends nothing the look did not ask about, however much the store holds.
/// After an upgrade from a layout that kept queues and not those contents, the references are
/// walked into the contents alone, without opening a file. A walk cut short begins again. The
/// listing is not a snapshot, so a file referred to throughout can be missed in a narrow race; it
/// is then moved only once an operation reports it or a claim finds it missing.
async fn rescan<T: Transport, N: Fn() -> u64 + Sync, S: FileStore>(
    run: &Run<'_, T, N>,
    conn: &mut SqliteConnection,
    store: &S,
    observed: &FetchModes,
) -> Result<(), Error> {
    let library = run.library;
    let Some(walk) = observed.pending(conn, library).await? else {
        return Ok(());
    };
    if walk == 0 {
        return Ok(());
    }
    let queues = walk == 1;
    let mut from = None;
    loop {
        let page = run
            .replica
            .files(conn, from.as_ref(), id_limit(&run.caps))
            .await?;
        let files: Vec<FileRef> = page.files.iter().map(|r| r.file).collect();
        let hashes: Vec<ContentHash> = files.iter().map(|f| f.hash).collect();
        let modes = if queues {
            run.replica.fetch_of(conn, &hashes).await?
        } else {
            Vec::new()
        };
        let mut down = Vec::new();
        for (file, mode) in files.iter().zip(modes) {
            // One the store fails on may be lacking: the download's run asks again, and sets the
            // file aside while the store fails on it.
            if mode == Some(Fetch::Automatic) && !matches!(store.open(file).await, Ok(Some(_))) {
                down.push(*file);
            }
        }
        let now = run.now();
        let last = page.next.is_none();
        let applied = write(conn, async |tx: &mut SqliteConnection| {
            // A newer walk may already have removed unwanted files while we
            // waited on the store. Never restore them from a stale page.
            if observed.pending(tx, library).await? != Some(walk) {
                return Ok(false);
            }
            files::add_named(tx, library, &files, false, now).await?;
            queue::add(tx, Queue::Downloads, library, &down, now, false).await?;
            if last {
                sqlx::query("UPDATE main.fongo_client_state SET rescan = 0 WHERE library = ?")
                    .bind(&library.0[..])
                    .execute(&mut *tx)
                    .await?;
            }
            Ok(true)
        })
        .await?;
        if last || !applied {
            return Ok(());
        }
        from = page.next;
    }
}

/// Uploads, from `store`, up to `max_files` of the files due in the upload queue, oldest first:
/// each in one request when it is one chunk, else by beginning an upload, sending each chunk the
/// server does not already hold as this device seals it, and completing it. A file the server
/// already holds complete is done without sending it; one this device's store does not hold, or
/// whose bytes are not what its reference names, is set aside as [`FileRefusal::NotHeld`] and
/// tried again, after a backoff that grows to a day, until the server holds it complete, whatever
/// this device's state names now, since a reference it sent may be named elsewhere and the bytes
/// may still arrive. A reference copied from elsewhere that this device never holds therefore
/// stays queued, at the cost of one store lookup a day. An upload is completed only once every
/// byte read has been checked against the reference.
///
/// A completed file that nothing refers to is kept as a candidate to retire, so that a file that
/// never entered any state is deleted too.
///
/// Before it takes the queue, it makes sure the server holds each content the state refers to
/// that the store holds, whoever named it, so that a file another device named and could not
/// upload, such as one it named without its bytes or one of a device removed before it uploaded,
/// is not lost while this device holds it. It asks the server about each content the state refers
/// to in the next run after it is named anew and again a day after it last asked, in lists of at
/// most 1,000 ids or the smaller [`Capabilities::max_query_ids`]. The lists are independent of
/// what the store holds and what is queued. It queues those the server lacks that the store
/// holds. A file queued already keeps its wait and
/// its refusal, and one the server holds is done. An upload queued only so is forgotten once the
/// store no longer holds its file or the state no longer refers to it, as it was not this device
/// that named it.
///
/// One the server lacks and the store does not hold either is lost unless another device holds it,
/// as after the server lost a file every device had let go of. Found so again a day or more after
/// it was first, by when the device that named it has likely uploaded it, it is counted once in
/// [`TransferReport::parked`], and [`crate::file_status`] says so of it until it is found on the
/// server or in the store or the state stops naming it. A file with a download waiting is left to
/// that, which says the same.
///
/// Those lists are all it asks the server about which contents it holds, so that what it asks never
/// depends on what the store holds or what waits in the queue. A positive reply clears only the upload
/// seen when asking. A new or renewed upload for that content waits for the next run.
/// One only the look queued whose content is due to be asked about
/// again waits for the run whose look asks about it, as the lists take contents in the order they
/// came due. Any other is tried without asking, its store lookup and its size checked first, so that a file it does not
/// hold, or holds and cannot send, sends nothing. The server learns that this device holds a file
/// only when it starts to send it, which it does for a file the server lacked when the look last
/// asked about it, and, without asking, for one the server may hold complete already: one the look
/// asked about less than a day before, one this device queued as it sealed it or as a claim found
/// it missing, whose claim already named it to the server, or one queued under an earlier layout.
///
/// A run leaves a file alone while another run holds its lease, across connections
/// and processes. If a stalled upload finishes after a takeover, it leaves the
/// replacement's queue entry intact.
///
/// A store failure, or an answer this build does not expect, about
/// one file sets that file aside with the same backoff, and the run goes on with the next; a
/// file the store cannot serve now ([`crate::StoreError::not_now`]) is left due as it was, and
/// the run takes the next in its place. It
/// stops at a refusal for the whole library ([`TransferReport::stopped`]), and fails, leaving the
/// queue as it was, on a transport error, [`Error::ClockSkew`], a removed device, a server over a
/// temporary limit ([`Error::is_temporary`]) or a database error. `now` gives the current unix
/// time in seconds.
///
/// It fails too, with every file still due, where the server fails: a status of 500 or more with
/// [`ErrorCode::Internal`] or no code this build knows, as a gateway answers for a server that is
/// down, or a status of 408 or 425 with no code this build knows. The third run in which that meets
/// the same file sets it aside with the backoff and goes on with the next.
///
/// Run it on a connection of its own, beside [`crate::sync`]; a run dropped at any point is
/// taken up again by a later one, once its hold on the file it was sending has run out.
///
/// An [`Error::Transport`] that [`is_unsent`](crate::TransportError::is_unsent) says only that the
/// request that failed never left this device: an earlier request of the same call may have reached
/// the server and been acted on. Treat it as any other transport failure.
///
/// Requires a connection with no open transaction. See [`crate::check_connection`].
///
/// An application of `fongo-sync-app` calls `Library::upload` instead, which opens that connection
/// and keeps a leave or a move of the library from running meanwhile.
#[allow(clippy::too_many_arguments)]
pub async fn upload<T: Transport, S: FileStore>(
    conn: &mut SqliteConnection,
    replica: &Replica,
    transport: &T,
    credentials: &Credentials,
    store: &S,
    now: impl Fn() -> u64 + Sync,
    max_files: usize,
) -> Result<TransferReport, Error> {
    crate::check_connection(conn).await?;
    let (run, _) = begin_transfer(
        conn,
        replica,
        transport,
        credentials,
        store,
        &now,
        Queue::Uploads,
    )
    .await?;
    let mut report = TransferReport {
        offered: run.caps.blobs,
        ..TransferReport::default()
    };
    if !run.caps.blobs {
        return Ok(report);
    }
    let (asked, done) = heal(&run, conn, store).await?;
    report.done += done;
    let (library, token) = (run.library, &run.token);
    let (mut taken, mut after, mut read) = (0, None, max_files.min(READ_ON));
    'run: while taken < max_files {
        let rows = queue::due(
            conn,
            Queue::Uploads,
            library,
            run.now(),
            after.as_ref(),
            read,
        )
        .await?;
        after = rows.last().copied();
        for row in &rows {
            if taken == max_files {
                break 'run;
            }
            // Asked about only within the look's lists: one it did not ask about is tried without
            // asking, the store and the size checked before anything is sent, unless only the look
            // queued it and its content is due to be asked about again, as one beyond this run's
            // lists is: it waits for the run whose look asks about it.
            let answer = asked.get(&run.id(&row.file)).copied();
            // The look already cleared matching uploads. A positive reply cannot
            // discharge a newer upload or one that another run held.
            if answer == Some(true) {
                continue;
            }
            if answer.is_none() && row.heal && due_to_look(&run, conn, &row.file).await? {
                continue;
            }
            run.held.turn().await;
            let began = Instant::now();
            let leased = queue::lease(conn, library, &row.file, token, run.now()).await?;
            run.held.since(began);
            match leased {
                Leased::Mine => taken += 1,
                Leased::Held => {
                    taken += 1;
                    continue;
                }
                Leased::Gone => continue,
            }
            let outcome = match upload_one(&run, conn, store, row, &mut report).await {
                Ok(outcome) => outcome,
                Err(error) if not_now(&error) => Outcome::Away,
                Err(error)
                    if server_failure(&error)
                        && queue::server_failed(
                            conn,
                            Queue::Uploads,
                            library,
                            &row.file,
                            token,
                        )
                        .await? =>
                {
                    return Err(error);
                }
                Err(error) if file_failure(&error) => Outcome::Park(None, Retry::Backoff),
                Err(error) => {
                    // A run that ends lets the file go at once; one dropped holds it until
                    // its lease runs out.
                    let _ = queue::release(conn, Queue::Uploads, library, &row.file, token).await;
                    return Err(error);
                }
            };
            match outcome {
                Outcome::Elsewhere => {}
                Outcome::Away => {
                    taken -= 1;
                    report.away += 1;
                    queue::release(conn, Queue::Uploads, library, &row.file, token).await?;
                }
                Outcome::Done => {
                    report.done += 1;
                    uploaded(&run, conn, row).await?;
                }
                // Queued for a content this device held when it looked, or whose copy is not what
                // it names; the next look queues it again where it holds it then.
                Outcome::Park(Some(FileRefusal::NotHeld), _) if row.heal => {
                    write_held(&run.held, conn, async |tx: &mut SqliteConnection| {
                        // The look that found it named no more left the upload to end here.
                        if replica.refers(tx, &[row.file.hash]).await? == [false] {
                            return queue::finish_upload(tx, library, row, token).await;
                        }
                        queue::upload_absent(tx, library, row, run.now(), token).await
                    })
                    .await?;
                }
                Outcome::Park(refusal, retry) => {
                    report.parked += 1;
                    write_held(&run.held, conn, async |tx: &mut SqliteConnection| {
                        queue::park(
                            tx,
                            Queue::Uploads,
                            library,
                            row,
                            refusal,
                            run.now(),
                            retry,
                            token,
                        )
                        .await
                    })
                    .await?;
                }
                Outcome::Stop(refusal) => {
                    report.stopped = Some(refusal);
                    write_held(&run.held, conn, async |tx: &mut SqliteConnection| {
                        queue::note(tx, library, row, refusal, token).await
                    })
                    .await?;
                    break 'run;
                }
            }
        }
        if rows.len() < read {
            break;
        }
        read = (max_files - taken).clamp(id_limit(&run.caps).min(READ_ON), READ_ON);
    }
    let (waiting, lost) = queue::uploads_left(conn, library, run.now()).await?;
    report.waiting = waiting;
    if lost {
        // Last, with nothing left that could fail or be cut short and take the report with it: what
        // a run found and did not come to report, the next one does.
        report.parked += write(conn, async |tx: &mut SqliteConnection| {
            let files = queue::lost(tx, library).await?;
            let hashes: Vec<ContentHash> = files.iter().map(|f| f.hash).collect();
            let mut told = 0;
            for (file, referred) in files.iter().zip(replica.refers(tx, &hashes).await?) {
                if !referred {
                    queue::forget_absent(tx, library, file).await?;
                } else if queue::tell_lost(tx, library, file).await? {
                    told += 1;
                }
            }
            Ok(told)
        })
        .await?;
    }
    Ok(report)
}

/// Makes sure the server holds what this device holds of the contents its state refers to, whoever
/// named them, and answers, for each content it asked about, whether the server holds it complete,
/// and how many uploads it dropped as done. Records each content held neither by the server nor by
/// the store ([`queue::add_absent`]), for the run's end to report. Takes up to [`NAMED_LISTS`]
/// lists of the contents due, in the order they came due: one named anew comes due as it is named,
/// one asked about a day after it was asked, and one kept with a time past the clock, as it ran
/// ahead then, at once, after those due already; one of those the lists leave out is kept as come
/// due a day before the clock, so that it keeps its place before those that come due later. It
/// keeps those the state no longer refers to as candidates to retire instead; asks the server about
/// the rest; queues for upload, as only this look does, those it lacks that no upload covers and
/// that the store holds or cannot answer for now or at all, unless the state stopped referring to
/// them meanwhile; and drops uploads the server holds complete if still queued at the same version
/// and free of another run's lease.
///
/// What it asks the server follows the state alone, never what the store holds nor what is queued,
/// so the server learns nothing of what this device holds or lets go of from it. So the server is
/// asked about each content the state refers to once a day, and about one named anew as soon as the
/// lists reach it, however many others are named after it: on an idle library, a query a day for
/// each list of those contents, and a store lookup only for a content the server lacks that no
/// upload covers.
async fn heal<T: Transport, N: Fn() -> u64 + Sync, S: FileStore>(
    run: &Run<'_, T, N>,
    conn: &mut SqliteConnection,
    store: &S,
) -> Result<(HashMap<BlobId, bool>, usize), Error> {
    let library = run.library;
    let clock = run.now();
    let limit = id_limit(&run.caps).saturating_mul(NAMED_LISTS);
    // Two bounded reads of the index, so the look never reads every content due.
    // A content, when it was asked about, its row in the upload queue and that row's refusal, and
    // whether a download of it waits.
    type Named = (Vec<u8>, i64, i64, Option<i64>, Option<i64>, bool);
    let rows: Vec<Named> = sqlx::query_as(
        "SELECT hash, size, checked_at,
                (SELECT u.added FROM main.fongo_client_uploads u
                         WHERE u.library = ?1 AND u.hash = n.hash AND u.size = n.size),
                (SELECT u.refusal FROM main.fongo_client_uploads u
                         WHERE u.library = ?1 AND u.hash = n.hash AND u.size = n.size),
                EXISTS (SELECT 1 FROM main.fongo_client_downloads d
                         WHERE d.library = ?1 AND d.hash = n.hash AND d.size = n.size)
           FROM (SELECT * FROM (SELECT hash, size, checked_at FROM main.fongo_client_named
                                 WHERE library = ?1 AND checked_at <= ?2
                                 ORDER BY checked_at, hash, size LIMIT ?4)
                 UNION ALL
                 SELECT * FROM (SELECT hash, size, checked_at FROM main.fongo_client_named
                                 WHERE library = ?1 AND checked_at > ?3
                                 ORDER BY checked_at, hash, size LIMIT ?4)) n
          ORDER BY checked_at, hash, size",
    )
    .bind(&library.0[..])
    .bind(queue::at(clock.saturating_sub(DAY)))
    .bind(queue::at(clock))
    .bind(i64::try_from(limit).unwrap_or(i64::MAX))
    .fetch_all(&mut *conn)
    .await?;
    if rows.is_empty() {
        return Ok((HashMap::new(), 0));
    }
    let mut named = Vec::with_capacity(rows.len());
    let (mut recorded, mut coming) = (HashSet::new(), HashSet::new());
    for (hash, size, checked_at, queued, refusal, download) in rows {
        let file = queue::file_of(hash, size)?;
        // No upload covers one a look before this found nowhere: only the record of that is there.
        let absent = refusal.is_some() && refusal == FileRefusal::NotOnServer.code();
        if absent {
            recorded.insert(file);
        }
        if download {
            coming.insert(file);
        }
        named.push((file, checked_at, queued.filter(|_| !absent)));
    }
    // Past the lists, only those kept with a time past the clock: placed after every content due,
    // they would wait for good while the look is behind.
    let ahead: Vec<(FileRef, i64)> = named
        .split_off(named.len().min(limit))
        .into_iter()
        .map(|(file, checked_at, _)| (file, checked_at))
        .collect();
    let hashes: Vec<ContentHash> = named.iter().map(|(f, ..)| f.hash).collect();
    let referred = run.replica.refers(conn, &hashes).await?;
    let (mut gone, mut looked) = (Vec::new(), Vec::new());
    for (&(file, checked_at, queued), referred) in named.iter().zip(referred) {
        if referred {
            looked.push((file, checked_at, queued));
        } else {
            gone.push(file);
        }
    }
    let ids: Vec<BlobId> = looked.iter().map(|(f, ..)| run.id(f)).collect();
    let complete = run.complete(&ids).await?;
    let (mut missing, mut held) = (Vec::new(), Vec::new());
    // Those held neither there nor here, and those whose record as such is to go.
    let (mut nowhere, mut back) = (Vec::new(), Vec::new());
    for (&(file, _, queued), id) in looked.iter().zip(&ids) {
        if complete.contains(id) {
            if let Some(added) = queued {
                held.push((file, added));
            }
            if recorded.contains(&file) {
                back.push(file);
            }
            continue;
        }
        if queued.is_some() {
            continue;
        }
        // One the store cannot answer for is left to the upload, which tries it again.
        if !matches!(store.open(&file).await, Ok(None)) {
            missing.push(file);
        } else if !coming.contains(&file) {
            nowhere.push(file);
        } else if recorded.contains(&file) {
            // The download that waits for it says so instead.
            back.push(file);
        }
    }
    let (replica, now) = (run.replica, run.now());
    let done = write(conn, async |tx: &mut SqliteConnection| {
        let hashes: Vec<ContentHash> = gone.iter().map(|f| f.hash).collect();
        for (file, referred) in gone.iter().zip(replica.refers(tx, &hashes).await?) {
            if !referred {
                // Given up in an operation nothing reported, or by a value that lost to another. The
                // log may name it still where the first is not sent yet, so it stays known.
                files::add_candidates(tx, library, &[file.hash], now).await?;
                sqlx::query(
                    "DELETE FROM main.fongo_client_named WHERE library = ? AND hash = ? AND size = ?",
                )
                .bind(&library.0[..])
                .bind(&file.hash.0[..])
                .bind(queue::size_of(file)?)
                .execute(&mut *tx)
                .await?;
                queue::forget_absent(tx, library, file).await?;
            }
        }
        let hashes: Vec<ContentHash> = missing.iter().map(|f| f.hash).collect();
        let referred = replica.refers(tx, &hashes).await?;
        let missing: Vec<FileRef> = missing
            .iter()
            .zip(referred)
            .filter_map(|(file, referred)| referred.then_some(*file))
            .collect();
        queue::add_heals(tx, library, &missing, now).await?;
        let hashes: Vec<ContentHash> = nowhere.iter().map(|f| f.hash).collect();
        for (file, referred) in nowhere.iter().zip(replica.refers(tx, &hashes).await?) {
            if referred {
                queue::add_absent(tx, library, file, now).await?;
            }
        }
        for file in &back {
            queue::forget_absent(tx, library, file).await?;
        }
        let mut done = Vec::new();
        for &(file, added) in &held {
            if queue::complete(tx, library, &file, added, now).await? {
                done.push(file.hash);
            }
        }
        // A content whose upload is done stays a candidate to retire if nothing refers to it.
        let gone: Vec<ContentHash> = done
            .iter()
            .zip(replica.refers(tx, &done).await?)
            .filter_map(|(hash, referred)| (!referred).then_some(*hash))
            .collect();
        files::add_candidates(tx, library, &gone, now).await?;
        for (file, checked_at) in &ahead {
            sqlx::query(
                "UPDATE main.fongo_client_named SET checked_at = ?
                  WHERE library = ? AND hash = ? AND size = ? AND checked_at = ?",
            )
            .bind(queue::at(clock.saturating_sub(DAY)))
            .bind(&library.0[..])
            .bind(&file.hash.0[..])
            .bind(queue::size_of(file)?)
            .bind(checked_at)
            .execute(&mut *tx)
            .await?;
        }
        // Left due where an operation named it anew since the read, which moves its time, unless
        // one dropped it and named it anew in the very second it was named before, or a day to
        // the second after it was last asked about. Left due too where the server lacks it and the
        // upload that covered it at the read is gone, as from a database rebuilt since, which names
        // it anew: nothing else would queue it for a day.
        for ((file, checked_at, queued), id) in looked.iter().zip(&ids) {
            sqlx::query(
                "UPDATE main.fongo_client_named SET checked_at = ?1
                  WHERE library = ?2 AND hash = ?3 AND size = ?4 AND checked_at = ?5
                    AND (?6 OR EXISTS (SELECT 1 FROM main.fongo_client_uploads
                                        WHERE library = ?2 AND hash = ?3 AND size = ?4))",
            )
            .bind(queue::at(now))
            .bind(&library.0[..])
            .bind(&file.hash.0[..])
            .bind(queue::size_of(file)?)
            .bind(checked_at)
            .bind(queued.is_none() || complete.contains(id))
            .execute(&mut *tx)
            .await?;
        }
        Ok(done.len())
    })
    .await?;
    let answers = ids
        .into_iter()
        .map(|id| (id, complete.contains(&id)))
        .collect();
    Ok((answers, done))
}

/// Whether the look at the contents the state refers to is due to ask the server about `file`,
/// one kept with a time past the clock among them, as the look takes it.
async fn due_to_look<T: Transport, N: Fn() -> u64 + Sync>(
    run: &Run<'_, T, N>,
    conn: &mut SqliteConnection,
    file: &FileRef,
) -> Result<bool, Error> {
    let clock = run.now();
    let due: Option<i64> = sqlx::query_scalar(
        "SELECT 1 FROM main.fongo_client_named
          WHERE library = ? AND hash = ? AND size = ? AND (checked_at <= ? OR checked_at > ?)",
    )
    .bind(&run.library.0[..])
    .bind(&file.hash.0[..])
    .bind(queue::size_of(file)?)
    .bind(queue::at(clock.saturating_sub(DAY)))
    .bind(queue::at(clock))
    .fetch_optional(&mut *conn)
    .await?;
    Ok(due.is_some())
}

/// Forgets an upload that is done, and keeps the content as a candidate to retire if nothing refers
/// to it. The look's schedule is left as it was, so that what it asks follows the state alone.
async fn uploaded<T: Transport, N: Fn() -> u64 + Sync>(
    run: &Run<'_, T, N>,
    conn: &mut SqliteConnection,
    row: &Queued,
) -> Result<(), Error> {
    let (library, replica, now, token) = (run.library, run.replica, run.now(), &run.token);
    write_held(&run.held, conn, async |tx: &mut SqliteConnection| {
        queue::finish_upload(tx, library, row, token).await?;
        if replica.refers(tx, &[row.file.hash]).await? == [false] {
            files::add_candidates(tx, library, &[row.file.hash], now).await?;
        }
        Ok(())
    })
    .await
}

/// The outcome of a refusal of a begin or `whole`.
fn refusal_of_begin<T: Transport, N: Fn() -> u64 + Sync>(
    run: &Run<'_, T, N>,
    code: ErrorCode,
) -> Result<Outcome, Error> {
    if let Some(refusal) = library_refusal(code) {
        return Ok(Outcome::Stop(refusal));
    }
    match code {
        ErrorCode::BlobTooLarge => Ok(Outcome::Park(
            Some(FileRefusal::TooLarge),
            Retry::After(DAY),
        )),
        // Another shape was begun, by a device holding other bytes under this reference: its
        // record is dropped once idle.
        ErrorCode::BlobMismatch => Ok(Outcome::Park(None, Retry::After(run.incomplete_wait()))),
        code => Err(refused(code)),
    }
}

/// Feed directly from the read buffer. A short read can straddle a chunk
/// boundary, so retain its unread tail until the caller takes the full chunk.
async fn feed<R: FileReader>(
    reader: &mut R,
    sealer: &mut FileSealer,
    buf: &mut [u8],
    pending: &mut Range<usize>,
) -> Result<bool, Error> {
    if Range::is_empty(pending) {
        let n = read_count(reader.read(buf).await.map_err(store_error)?, buf.len())?;
        if n == 0 {
            return Ok(false);
        }
        *pending = 0..n;
    }
    // A failed sealer reports the same error when the caller asks for a chunk.
    if let Ok(took) = sealer.feed(&buf[pending.clone()]) {
        pending.start += took;
    }
    Ok(true)
}

async fn upload_one<T: Transport, N: Fn() -> u64 + Sync, S: FileStore>(
    run: &Run<'_, T, N>,
    conn: &mut SqliteConnection,
    store: &S,
    row: &Queued,
    report: &mut TransferReport,
) -> Result<Outcome, Error> {
    let file = row.file;
    let not_held = Outcome::Park(Some(FileRefusal::NotHeld), Retry::Backoff);
    // Kept while the store lacks the bytes, whatever this device's state names now: a reference
    // it sent may be named elsewhere, and the bytes may still arrive.
    let Some(reader) = store.open(&file).await.map_err(store_error)? else {
        return Ok(not_held);
    };
    let too_large = Outcome::Park(Some(FileRefusal::TooLarge), Retry::After(DAY));
    let Ok(layout) = file.layout() else {
        return Ok(too_large);
    };
    let info = BlobInfo::from(layout);
    if run.caps.max_blob_bytes.is_some_and(|max| info.size > max) {
        return Ok(too_large);
    }
    if info.chunks == 1 {
        return upload_whole(run, reader, row, info, report).await;
    }
    // A begin that finds no upload, or a `complete` short of chunks, begins again once; a
    // `complete` that finds other chunks than this device sealed begins again once, sending every
    // chunk.
    let mut first = Some(reader);
    let (mut restarts, mut trust) = (0, true);
    loop {
        match upload_chunks(run, conn, store, first.take(), row, info, trust, report).await? {
            Chunked::Outcome(outcome) => return Ok(outcome),
            Chunked::Again if restarts < 1 => restarts += 1,
            Chunked::Distrust if trust => trust = false,
            Chunked::Again | Chunked::Distrust => {
                return Ok(Outcome::Park(None, Retry::Backoff));
            }
        }
    }
}

/// Uploads a one-chunk file in one request.
async fn upload_whole<T: Transport, N: Fn() -> u64 + Sync, R: FileReader>(
    run: &Run<'_, T, N>,
    mut reader: R,
    row: &Queued,
    info: BlobInfo,
    report: &mut TransferReport,
) -> Result<Outcome, Error> {
    let file = row.file;
    let not_held = Outcome::Park(Some(FileRefusal::NotHeld), Retry::Backoff);
    let mut sealer = FileSealer::new(run.credentials.library(), file)
        .map_err(|_| refused(ErrorCode::Internal))?;
    let (mut buf, mut pending) = (vec![0; READ_LEN], 0..0);
    let mut chunk = None;
    loop {
        match sealer.next_chunk() {
            Ok(Some(c)) => chunk = Some(c),
            Ok(None) => {}
            Err(_) => return Ok(not_held),
        }
        if !feed(&mut reader, &mut sealer, &mut buf, &mut pending).await? {
            break;
        }
    }
    drop(reader);
    match sealer.next_chunk() {
        Ok(Some(c)) => chunk = Some(c),
        Ok(None) => {}
        Err(_) => return Ok(not_held),
    }
    // The sealer gives out the last chunk only once the bytes match the reference.
    let (Some(chunk), Ok(())) = (chunk, sealer.finish()) else {
        return Ok(not_held);
    };
    let sent = chunk.bytes.len() as u64;
    let id = run.id(&file);
    let body = match run
        .post(Route::BlobWhole(run.library, id), Body::Binary(chunk.bytes))
        .await?
    {
        Ok(body) => body,
        Err(code) => return refusal_of_begin(run, code),
    };
    report.bytes += sent;
    let answered: BlobInfo = json(&body, "a blob's answer is not the documented JSON")?;
    if answered != info {
        return Err(Error::MalformedResponse(
            "the server answered an upload with another shape",
        ));
    }
    Ok(Outcome::Done)
}

/// What one attempt at a chunked upload came to.
enum Chunked {
    Outcome(Outcome),
    /// Begin again: the upload was dropped, or is short of chunks.
    Again,
    /// Begin again sending every chunk: the server holds other chunks than this device sealed.
    Distrust,
}

/// One attempt at a chunked upload: begin, send each chunk the server lacks, complete.
#[allow(clippy::too_many_arguments)]
async fn upload_chunks<T: Transport, N: Fn() -> u64 + Sync, S: FileStore>(
    run: &Run<'_, T, N>,
    conn: &mut SqliteConnection,
    store: &S,
    first: Option<S::Reader>,
    row: &Queued,
    info: BlobInfo,
    trust: bool,
    report: &mut TransferReport,
) -> Result<Chunked, Error> {
    let file = row.file;
    let id = run.id(&file);
    let not_held = Chunked::Outcome(Outcome::Park(Some(FileRefusal::NotHeld), Retry::Backoff));
    let body = serde_json::to_vec(&info).map_err(|_| Error::MalformedResponse("unserialisable"))?;
    let state = match run
        .post(Route::Blob(run.library, id), Body::Json(body))
        .await?
    {
        Ok(body) => json::<BlobState>(&body, "a begin's answer is not the documented JSON")?,
        Err(code) => return refusal_of_begin(run, code).map(Chunked::Outcome),
    };
    if state.complete {
        return Ok(Chunked::Outcome(Outcome::Done));
    }
    let have: BTreeMap<u64, HaveChunk> = if trust {
        state.have.into_iter().map(|h| (h.n, h)).collect()
    } else {
        BTreeMap::new()
    };
    // The first attempt already opened the file to check availability.
    // Restart from byte zero only if the server still needs the upload.
    let mut reader = match first {
        Some(reader) => reader,
        None => match store.open(&file).await.map_err(store_error)? {
            Some(reader) => reader,
            None => return Ok(not_held),
        },
    };
    let mut sealer = FileSealer::new(run.credentials.library(), file)
        .map_err(|_| refused(ErrorCode::Internal))?;
    let mut digest = BlobDigest::new(info.chunks);
    let (mut buf, mut pending) = (vec![0; READ_LEN], 0..0);
    let mut more = true;
    loop {
        let chunk = match sealer.next_chunk() {
            Ok(Some(chunk)) => chunk,
            Ok(None) if more => {
                more = feed(&mut reader, &mut sealer, &mut buf, &mut pending).await?;
                continue;
            }
            Ok(None) => break,
            // The file is not what its reference names: never complete it.
            Err(_) => return Ok(not_held),
        };
        digest
            .add_chunk(&chunk)
            .map_err(|_| Error::MalformedResponse("a chunk is out of range"))?;
        if have.get(&chunk.index).is_some_and(|h| h.holds(&chunk)) {
            continue;
        }
        let sent = chunk.bytes.len() as u64;
        let route = Route::BlobChunk(run.library, id, chunk.index);
        match run.post(route, Body::Binary(chunk.bytes)).await? {
            Ok(_) => {
                report.bytes += sent;
                let (library, now) = (run.library, run.now());
                if queue::lease(conn, library, &file, &run.token, now).await? != Leased::Mine {
                    return Ok(Chunked::Outcome(Outcome::Elsewhere));
                }
            }
            Err(ErrorCode::BlobNotFound) => return Ok(Chunked::Again),
            // Completed meanwhile, by another device; the begin says so.
            Err(ErrorCode::BlobMismatch) => return Ok(Chunked::Again),
            Err(code) => match library_refusal(code) {
                Some(refusal) => return Ok(Chunked::Outcome(Outcome::Stop(refusal))),
                None => return Err(refused(code)),
            },
        }
    }
    drop(reader);
    if sealer.finish().is_err() {
        return Ok(not_held);
    }
    let digest = digest
        .finish()
        .map_err(|_| Error::MalformedResponse("a chunk is missing from the digest"))?;
    let body = serde_json::to_vec(&CompleteBlob { digest })
        .map_err(|_| Error::MalformedResponse("unserialisable"))?;
    let answered = match run
        .post(Route::BlobComplete(run.library, id), Body::Json(body))
        .await?
    {
        Ok(body) => json::<BlobInfo>(&body, "a completion's answer is not the documented JSON")?,
        Err(ErrorCode::BlobMismatch) => return Ok(Chunked::Distrust),
        Err(ErrorCode::BlobIncomplete | ErrorCode::BlobNotFound) => return Ok(Chunked::Again),
        Err(code) => match library_refusal(code) {
            Some(refusal) => return Ok(Chunked::Outcome(Outcome::Stop(refusal))),
            None => return Err(refused(code)),
        },
    };
    if answered != info {
        return Err(Error::MalformedResponse(
            "the server answered a completion with another shape",
        ));
    }
    Ok(Chunked::Outcome(Outcome::Done))
}
