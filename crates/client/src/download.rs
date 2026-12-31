//! Downloads of what the state names and the store lacks, from their durable queue, fetching a
//! file on request, and whether a local copy may go.
//!
//! Each download is assembled in a partial file of its own, named by the content and a random
//! [`PartialToken`]. The queue row records the token, how many chunks of that partial file are
//! durable, and whether it was checked whole and is being accepted. A run first claims the row in
//! one transaction:
//!
//! - a row another run holds a lease on is left to it;
//! - a row marked as being accepted keeps its token;
//! - a row whose last holder let go of it (it ended, with an error, a refusal or a parked file)
//!   keeps its token and its progress, since that holder will never write again;
//! - any other row, never begun or held by a run whose lease ran out, gets a fresh token with no
//!   progress, and the partial file of the token it named is discarded after the claim commits,
//!   since the run that wrote it may be merely slow and come back.
//!
//! Offline recovery can instead copy durable chunks from an expired writer
//! into a fresh token. It verifies the copy before replacing the expired token.
//! Only a complete, verified file can be marked for acceptance.
//!
//! A run records progress only while the row still names its token. Once the run has written
//! every chunk it reads the whole partial file back and checks it against the reference, writes
//! nothing more to it, and then, in one transaction, finds that the row still names its token
//! and the file is still wanted and marks the row as being accepted. Only then does it ask the
//! store to accept that token's partial file, and then forgets the row. A run that finds the row
//! naming another token, at any step, discards its own partial file and accepts nothing.
//!
//! Why no interleaving lets the store accept bytes that were not verified: the store accepts
//! only a token a row was marked with, and a row is marked only by the run that wrote that
//! token's partial file, after checking it whole and writing nothing since. No other run writes
//! through that token meanwhile. Each new token is random. An offline copy is private
//! until verified. A claim keeps a token only when its last holder ended or the row is marked. A run
//! taking over from a slow writer changes the token. After a crash between marking and
//! acceptance, recovery reads the marked file through again and checks both ownership and
//! demand before accepting it. A crash after acceptance leaves a row whose file the store
//! holds, which the next run forgets.
//! Two runs that both accept one marked token hand the store the same verified file twice, which
//! it takes once. The lease only spares duplicate work; nothing above depends on it.

use std::collections::HashSet;

use fongo_sync_protocol::api::{BlobInfo, ErrorCode, Route};
use fongo_sync_protocol::{
    BlobId, ContentHash, FILE_CHUNK_LEN, FileHasher, FileOpener, FileRef, LibraryId,
    random_request_nonce,
};
use fongo_sync_sqlite::{Fetch, FilesFrom, Replica};
use sqlx::{AssertSqlSafe, Row, SqliteConnection};

use crate::credentials::Credentials;
use crate::error::Error;
use crate::queue::{
    self, FileRefusal, FileStatus, Queue, Queued, Retry, at, lease_end, lease_live, size_of,
};
use crate::state;
use crate::store::{FileStore, PartialFile, PartialToken};
use crate::transfer::{
    DAY, FetchModes, Held, Outcome, READ_LEN, READ_ON, Run, TransferReport, begin, begin_transfer,
    file_failure, not_now, read_count, refused, server_failure, store_error, write, write_held,
};
use crate::transport::Transport;

/// Whether a file is wanted by the state now: something refers to it through a field fetched
/// automatically, or through any field and the application asked for it.
fn wanted(mode: Option<Fetch>, requested: bool) -> bool {
    match mode {
        Some(Fetch::Automatic) => true,
        Some(_) => requested,
        None => false,
    }
}

/// A download row as a run's claim left it.
#[derive(Debug, Clone, Copy)]
struct Claim {
    /// The partial file this run works on.
    token: PartialToken,
    /// A previous run released this token, possibly before recording progress.
    resuming: bool,
    /// The row is marked: `token`'s partial file was checked whole and is being accepted.
    accepting: bool,
    chunks_done: u64,
    added: i64,
    /// Restore an elapsed deadline if the store cannot serve this attempt.
    elapsed_retry: Option<i64>,
    requested: bool,
    /// The token the row named before, of a run that may still be working: its partial file is
    /// this run's to discard.
    stale: Option<PartialToken>,
}

#[derive(Clone, Copy)]
struct Expired {
    owner: [u8; 16],
    token: PartialToken,
    until: i64,
    chunks_done: u64,
}

enum Claimed {
    /// Another transfer changed the fetch modes before this claim.
    Superseded,
    /// No row, or one no longer due where only a due row is taken: another run or connection
    /// finished it or set it aside.
    Gone,
    /// Another run holds it.
    Busy {
        chunks_done: u64,
    },
    Mine(Claim),
    /// No lease taken. Only a verified copy may replace this expired writer.
    Expired {
        source: Expired,
        copy: Claim,
    },
}

fn token_of(bytes: Option<Vec<u8>>) -> Result<Option<PartialToken>, Error> {
    bytes
        .map(|b| {
            <[u8; 16]>::try_from(b.as_slice())
                .map(PartialToken)
                .map_err(|_| state::corrupt("a download's partial token is not 16 bytes"))
        })
        .transpose()
}

/// All partial files still named by this library's download queue, including
/// live leases, zero recorded chunks and files awaiting acceptance. Unlike
/// [`crate::recoverable_downloads`], this does not filter by readiness.
///
/// To reclaim unlisted partials, exclude transfers and recovery from before
/// this snapshot until deletion finishes. A run can be copying verified
/// bytes into a new file before the queue names its token. Use a separate
/// store for each library. This read does not upgrade client tables.
pub async fn queued_partials(
    conn: &mut SqliteConnection,
    library: LibraryId,
) -> Result<Vec<(FileRef, PartialToken)>, Error> {
    let mut tx = crate::begin::reading(conn).await?;
    let read = async {
        if !state::has_partials(&mut tx, library).await? {
            // A damaged layout marker must never turn a populated queue
            // into permission to remove every partial in the store.
            if state::has_column(&mut tx, "fongo_client_downloads", "partial").await? {
                return Err(state::corrupt(
                    "partial downloads without a matching client layout",
                ));
            }
            return Ok(Vec::new());
        }
        let rows = sqlx::query(
            "SELECT hash, size, partial FROM main.fongo_client_downloads
             WHERE library = ? AND partial IS NOT NULL ORDER BY hash, size",
        )
        .bind(&library.0[..])
        .fetch_all(&mut *tx)
        .await?;
        rows.iter()
            .map(|row| {
                let file = queue::file_of(row.try_get(0)?, row.try_get(1)?)?;
                let token = token_of(row.try_get(2)?)?
                    .ok_or_else(|| state::corrupt("missing partial token"))?;
                Ok((file, token))
            })
            .collect()
    }
    .await;
    tx.rollback().await?;
    read
}

/// The condition naming one download's row, by the first three parameters: a macro, so that the
/// statements it is part of are literals.
macro_rules! key {
    () => {
        "library = ?1 AND hash = ?2 AND size = ?3"
    };
}

#[derive(Clone, Copy)]
enum Selection<'a> {
    Due(&'a FetchModes),
    Requested,
    Local,
}

/// The local part of a download, also used without a transport or credentials.
struct Local<'a> {
    replica: &'a Replica,
    library: LibraryId,
    token: [u8; 16],
    clock: &'a (dyn Fn() -> u64 + Sync),
    held: &'a Held,
}

impl Local<'_> {
    fn now(&self) -> u64 {
        (self.clock)()
    }
}

/// Claims `file`'s row by the rule in the module documentation.
async fn claim(
    conn: &mut SqliteConnection,
    run: &Local<'_>,
    file: &FileRef,
    selection: Selection<'_>,
) -> Result<Claimed, Error> {
    let (library, owner, now) = (run.library, &run.token, run.now());
    let fresh = PartialToken(random_request_nonce().map_err(|_| Error::Randomness)?);
    let size = size_of(file)?;
    write_held(run.held, conn, async |tx: &mut SqliteConnection| {
        if let Selection::Due(observed) = selection
            && observed.pending(tx, library).await?.is_none()
        {
            return Ok(Claimed::Superseded);
        }
        let found = sqlx::query(AssertSqlSafe(format!(
            "SELECT added, requested, chunks_done, partial, accepting, lease_owner, lease_until,
                    retry_at, {}
               FROM main.fongo_client_downloads WHERE {}",
            queue::download_wait_sql(),
            key!()
        )))
        .bind(&library.0[..])
        .bind(&file.hash.0[..])
        .bind(size)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(r) = found else {
            return Ok(Claimed::Gone);
        };
        let retry_at: i64 = r.try_get(7)?;
        if matches!(selection, Selection::Due(_)) && retry_at > at(now) {
            return Ok(Claimed::Gone);
        }
        let chunks_done = queue::count_of(r.try_get(2)?)?;
        let partial = token_of(r.try_get(3)?)?;
        let accepting: bool = r.try_get(4)?;
        let holder: Option<Vec<u8>> = r.try_get(5)?;
        let until: i64 = r.try_get(6)?;
        let other = holder.as_deref().filter(|h| *h != owner.as_slice());
        if other.is_some() && lease_live(until, now) {
            return Ok(Claimed::Busy {
                chunks_done: queue::reported_progress(file, chunks_done, accepting),
            });
        }
        if matches!(selection, Selection::Local) {
            let Some(source) = partial else {
                return Ok(Claimed::Gone);
            };
            if let Some(writer) = other
                && !accepting
            {
                return Ok(Claimed::Expired {
                    source: Expired {
                        owner: writer.try_into().map_err(|_| {
                            state::corrupt("a download lease owner is not 16 bytes")
                        })?,
                        token: source,
                        until,
                        chunks_done,
                    },
                    copy: Claim {
                        token: fresh,
                        resuming: false,
                        accepting: false,
                        chunks_done: queue::chunks_of(file),
                        added: r.try_get(0)?,
                        elapsed_retry: None,
                        requested: r.try_get(1)?,
                        stale: None,
                    },
                });
            }
        }
        let (token, chunks_done, stale) = match partial {
            Some(token) if accepting || other.is_none() => (token, chunks_done, None),
            stale => (fresh, 0, stale),
        };
        // Consume a due wait in the claim transaction. Otherwise a clock
        // correction after cancellation can start that same wait again.
        // Offline recovery may run before the deadline and must preserve it.
        let claimed_retry = match selection {
            Selection::Due(_) => retry_at.min(0),
            Selection::Local | Selection::Requested => {
                let wait: i64 = r.try_get(8)?;
                retry_at.min(at(now).saturating_add(wait))
            }
        };
        sqlx::query(concat!("UPDATE main.fongo_client_downloads
                SET partial = ?4, chunks_done = ?5, lease_owner = ?6, lease_until = ?7, retry_at = ?8
              WHERE ", key!()))
        .bind(&library.0[..])
        .bind(&file.hash.0[..])
        .bind(size)
        .bind(&token.0[..])
        .bind(i64::try_from(chunks_done).map_err(|_| state::corrupt("a chunk count exceeds i64"))?)
        .bind(&owner[..])
        .bind(lease_end(now))
        .bind(claimed_retry)
        .execute(&mut *tx)
        .await?;
        Ok(Claimed::Mine(Claim {
            token,
            resuming: partial.is_some() && other.is_none(),
            accepting,
            chunks_done,
            added: r.try_get(0)?,
            elapsed_retry: matches!(selection, Selection::Due(_)).then_some(retry_at),
            requested: r.try_get(1)?,
            stale,
        }))
    })
    .await
}

/// Records that `chunks` chunks of `token`'s partial file are written and durable, renewing the
/// lease; whether the row still names `token`, and so recorded anything.
async fn progress(
    run: &Local<'_>,
    conn: &mut SqliteConnection,
    file: &FileRef,
    token: &PartialToken,
    chunks: u64,
) -> Result<bool, Error> {
    let updated = sqlx::query(concat!("UPDATE main.fongo_client_downloads SET chunks_done = ?4, lease_owner = ?5, lease_until = ?6
          WHERE ", key!(), " AND partial IS ?7 AND accepting = 0"))
    .bind(&run.library.0[..])
    .bind(&file.hash.0[..])
    .bind(size_of(file)?)
    .bind(i64::try_from(chunks).map_err(|_| state::corrupt("a chunk count exceeds i64"))?)
    .bind(&run.token[..])
    .bind(lease_end(run.now()))
    .bind(&token.0[..])
    .execute(&mut *conn)
    .await?
    .rows_affected();
    Ok(updated == 1)
}

/// Detaches the partial and deletes the row only at the requested version.
/// Recovery shares a marked token, so only its current owner can detach it.
async fn let_go<S: FileStore>(
    conn: &mut SqliteConnection,
    store: &S,
    run: &Local<'_>,
    file: &FileRef,
    claim: &Claim,
    delete: Option<i64>,
) -> Result<bool, Error> {
    let (library, token) = (run.library, &claim.token);
    let named = write_held(run.held, conn, async |tx: &mut SqliteConnection| {
        let mut named = 0;
        if let Some(added) = delete {
            named += sqlx::query(concat!(
                "DELETE FROM main.fongo_client_downloads
                  WHERE ",
                key!(),
                " AND partial IS ?4 AND added = ?5 AND lease_owner IS ?6"
            ))
            .bind(&library.0[..])
            .bind(&file.hash.0[..])
            .bind(size_of(file)?)
            .bind(&token.0[..])
            .bind(added)
            .bind(&run.token[..])
            .execute(&mut *tx)
            .await?
            .rows_affected();
        }
        named += sqlx::query(concat!(
            "UPDATE main.fongo_client_downloads SET partial = NULL, chunks_done = 0, accepting = 0
              WHERE ",
            key!(),
            " AND partial IS ?4 AND lease_owner IS ?5"
        ))
        .bind(&library.0[..])
        .bind(&file.hash.0[..])
        .bind(size_of(file)?)
        .bind(&token.0[..])
        .bind(&run.token[..])
        .execute(&mut *tx)
        .await?
        .rows_affected();
        Ok(named > 0)
    })
    .await?;
    if named || !claim.accepting {
        discard_unnamed(store, file, token).await;
    } else {
        discard_if_unnamed(conn, store, library, file, token).await?;
    }
    Ok(named)
}

/// The default reopen_partial may recreate a partial after another run
/// publishes it. Tokens never return to the queue once removed.
async fn discard_if_unnamed<S: FileStore>(
    conn: &mut SqliteConnection,
    store: &S,
    library: LibraryId,
    file: &FileRef,
    token: &PartialToken,
) -> Result<(), Error> {
    let named: bool = sqlx::query_scalar(concat!(
        "SELECT EXISTS(SELECT 1 FROM main.fongo_client_downloads
         WHERE ",
        key!(),
        " AND partial IS ?4)"
    ))
    .bind(&library.0[..])
    .bind(&file.hash.0[..])
    .bind(size_of(file)?)
    .bind(&token.0[..])
    .fetch_one(conn)
    .await?;
    if !named {
        discard_unnamed(store, file, token).await;
    }
    Ok(())
}

/// Discards `token`'s partial file, which the row no longer names: what becomes of the file no
/// longer depends on it, so one the store cannot discard, now or at all, is left behind, as a
/// crash can leave one.
async fn discard_unnamed<S: FileStore>(store: &S, file: &FileRef, token: &PartialToken) {
    let _ = store.discard(file, token).await;
}

/// What the check before accepting found.
enum Marked {
    /// The row names this run's token and is marked as being accepted.
    Yes,
    /// The file is no longer wanted: the row no longer names the token.
    Unwanted,
    /// The row names another token, or is gone.
    Lost,
}

/// Replace or clear a partial only while the same writer still has the
/// same expired lease and progress. A partial copy is immediately available
/// to resume. A complete copy is marked in this same transaction.
async fn replace_expired(
    conn: &mut SqliteConnection,
    run: &Local<'_>,
    file: &FileRef,
    source: Expired,
    copy: Option<&Claim>,
) -> Result<bool, Error> {
    // The clock may have changed again while the copy was made. The
    // update below also requires the exact expiry checked here.
    let now = run.now();
    if lease_live(source.until, now) {
        return Ok(false);
    }
    let chunks = copy.map_or(0, |claim| claim.chunks_done);
    let wait = queue::download_wait_sql();
    let changed = sqlx::query(AssertSqlSafe(format!(
        "UPDATE main.fongo_client_downloads SET partial = ?5, chunks_done = ?6,
                lease_owner = NULL, lease_until = ?10,
                retry_at = CASE WHEN retry_at - ({wait}) > ?11 THEN ?11 + ({wait}) ELSE retry_at END
         WHERE {} AND partial IS ?4 AND accepting = 0 AND lease_owner IS ?9
           AND lease_until = ?7 AND chunks_done = ?8",
        key!()
    )))
    .bind(&run.library.0[..])
    .bind(&file.hash.0[..])
    .bind(size_of(file)?)
    .bind(&source.token.0[..])
    .bind(copy.map(|claim| &claim.token.0[..]))
    .bind(i64::try_from(chunks).map_err(|_| state::corrupt("a chunk count exceeds i64"))?)
    .bind(source.until)
    .bind(
        i64::try_from(source.chunks_done)
            .map_err(|_| state::corrupt("a chunk count exceeds i64"))?,
    )
    .bind(&source.owner[..])
    .bind(lease_end(now))
    .bind(at(now))
    .execute(conn)
    .await?;
    Ok(changed.rows_affected() == 1)
}

/// Marks the verified token only while the row still names it or the
/// expired source it replaces. Checks that the file is still wanted in the
/// same transaction. An unwanted file's row is deleted, guarded by `added`,
/// or else stops naming the token.
async fn mark(
    run: &Local<'_>,
    conn: &mut SqliteConnection,
    file: &FileRef,
    claim: &Claim,
    replace: Option<Expired>,
) -> Result<Marked, Error> {
    let (library, owner) = (run.library, run.token);
    write_held(run.held, conn, async |tx: &mut SqliteConnection| {
        let now = run.now();
        let until = lease_end(now);
        if let Some(source) = replace
            && !replace_expired(tx, run, file, source, Some(claim)).await?
        {
            return Ok(Marked::Lost);
        }
        // A recovery taking over a marked partial keeps its token. Check
        // the owner too, since verification can outlast the lease.
        let requested: Option<bool> = sqlx::query_scalar(concat!("SELECT requested FROM main.fongo_client_downloads
              WHERE ", key!(), " AND partial IS ?4 AND accepting = ?5
                AND (?5 = 0 OR lease_owner IS ?6)"))
        .bind(&library.0[..])
        .bind(&file.hash.0[..])
        .bind(size_of(file)?)
        .bind(&claim.token.0[..])
        .bind(claim.accepting)
        .bind(&owner[..])
        .fetch_optional(&mut *tx)
        .await?;
        let Some(requested) = requested else {
            return Ok(Marked::Lost);
        };
        let mode = run.replica.fetch_of(tx, &[file.hash]).await?[0];
        if !wanted(mode, requested) {
            for sql in [
                concat!(
                    "DELETE FROM main.fongo_client_downloads WHERE ",
                    key!(),
                    " AND partial IS ?4 AND added = ?5"
                ),
                concat!(
                    "UPDATE main.fongo_client_downloads SET partial = NULL, chunks_done = 0, accepting = 0
                  WHERE ",
                    key!(),
                    " AND partial IS ?4"
                ),
            ] {
                sqlx::query(sql)
                    .bind(&library.0[..])
                    .bind(&file.hash.0[..])
                    .bind(size_of(file)?)
                    .bind(&claim.token.0[..])
                    .bind(claim.added)
                    .execute(&mut *tx)
                    .await?;
            }
            return Ok(Marked::Unwanted);
        }
        // A single chunk skips the intermediate progress write. Recovery
        // can also verify bytes that reached disk before the last update.
        // Record all verified chunks atomically with the acceptance mark.
        let chunks = i64::try_from(queue::chunks_of(file))
            .map_err(|_| state::corrupt("a chunk count exceeds i64"))?;
        sqlx::query(concat!("UPDATE main.fongo_client_downloads
                SET accepting = 1, lease_owner = ?5, lease_until = ?6, chunks_done = ?7
              WHERE ", key!(), " AND partial IS ?4"))
        .bind(&library.0[..])
        .bind(&file.hash.0[..])
        .bind(size_of(file)?)
        .bind(&claim.token.0[..])
        .bind(&owner[..])
        .bind(until)
        .bind(chunks)
        .execute(&mut *tx)
        .await?;
        Ok(Marked::Yes)
    })
    .await
}

/// After publication, remove the row or detach the token if queued again.
/// A recovery can take over the same marked token while the store is
/// publishing, so both changes must still belong to this run.
async fn accepted(
    run: &Local<'_>,
    conn: &mut SqliteConnection,
    file: &FileRef,
    claim: &Claim,
) -> Result<(), Error> {
    let library = run.library;
    write_held(run.held, conn, async |tx: &mut SqliteConnection| {
        for sql in [
            concat!(
                "DELETE FROM main.fongo_client_downloads
              WHERE ",
                key!(),
                " AND partial IS ?4 AND lease_owner IS ?5 AND added = ?6"
            ),
            concat!(
                "UPDATE main.fongo_client_downloads
                SET partial = NULL, chunks_done = 0, accepting = 0, lease_owner = NULL
              WHERE ",
                key!(),
                " AND partial IS ?4 AND lease_owner IS ?5"
            ),
        ] {
            sqlx::query(sql)
                .bind(&library.0[..])
                .bind(&file.hash.0[..])
                .bind(size_of(file)?)
                .bind(&claim.token.0[..])
                .bind(&run.token[..])
                .bind(claim.added)
                .execute(&mut *tx)
                .await?;
        }
        Ok(())
    })
    .await
}

/// Downloads, into `store`, up to `max_files` of the files due in the download queue: those the
/// application asked for with [`fetch`] first, then the smallest, then the oldest. A file the
/// store already holds is done; one no longer wanted, because nothing refers to it or only fields
/// fetched on demand do and nobody asked for it, is forgotten with its partial file. Each chunk is
/// authenticated as it arrives and written to a partial file of this download's own, and the
/// progress recorded once the store has made it durable, so a later run resumes after the last
/// chunk recorded. The whole partial file is then read back and checked against the reference,
/// and handed to [`FileStore::accept`] only if it matches and the file is still wanted; no
/// unverified byte is ever accepted, whatever other runs on the same tables do meanwhile.
///
/// A file the server does not hold complete is set aside as [`FileRefusal::NotOnServer`], for 15
/// seconds, then 1, 4 and 16 minutes, then an hour, doubling up to a day: the row that names a file
/// reaches the server before the file does, so run again 15 seconds after a run that set files
/// aside ([`TransferReport::parked`]). One whose bytes or shape fail verification, as
/// [`FileRefusal::Damaged`], tried again after a backoff that grows to a week, since a complete
/// blob never changes: one completed with other content under its reference stays damaged for as
/// long as anything refers to it, a limit of this version of the protocol. A library that is not
/// entitled still downloads. A store failure, or an answer this build does not expect, about one
/// file sets that file aside, and the run goes on with the next; a file the store cannot serve now
/// ([`crate::StoreError::not_now`]) is left due with its progress, and the run takes the next in
/// its place. A partial file no row names any more is discarded; one the store cannot discard, now
/// or at all, is left behind, and what became of its file stands.
///
/// If another transfer changes fetch modes, this run may finish its current file
/// but leaves further claims to a run with the new modes.
///
/// A file another run is downloading is left to it. A run that ends, with an error or a file set
/// aside, lets go of its file, and the next run resumes it; one dropped or crashed holds it for
/// ten minutes, after which the next run starts that file afresh.
///
/// It fails, leaving the row as it was, on a transport error, [`Error::ClockSkew`], a removed
/// device, a server over a temporary limit ([`Error::is_temporary`]) or a database error, and, as
/// [`crate::upload`] does, where the server fails, until the third run in which that meets the
/// same file. A store with no room ([`crate::StoreError::full`]) ends it the same way, as
/// [`Error::Store`]. Run it on a connection of its own, beside [`crate::sync`].
///
/// An [`Error::Transport`] that [`is_unsent`](crate::TransportError::is_unsent) says only that the
/// request that failed never left this device: an earlier request of the same call may have reached
/// the server and been acted on. Treat it as any other transport failure.
///
/// Requires a connection with no open transaction. See [`crate::check_connection`].
///
/// An application of `fongo-sync-app` calls `Library::download` instead, which opens that connection
/// and keeps a leave or a move of the library from running meanwhile.
#[allow(clippy::too_many_arguments)]
pub async fn download<T: Transport, S: FileStore>(
    conn: &mut SqliteConnection,
    replica: &Replica,
    transport: &T,
    credentials: &Credentials,
    store: &S,
    now: impl Fn() -> u64 + Sync,
    max_files: usize,
) -> Result<TransferReport, Error> {
    crate::check_connection(conn).await?;
    let (run, observed) = begin_transfer(
        conn,
        replica,
        transport,
        credentials,
        store,
        &now,
        Queue::Downloads,
    )
    .await?;
    let mut report = TransferReport {
        offered: run.caps.blobs,
        ..TransferReport::default()
    };
    if !run.caps.blobs {
        return Ok(report);
    }
    let (mut taken, mut after, mut read) = (0, None, max_files.min(READ_ON));
    'run: while taken < max_files {
        let rows = queue::due(
            conn,
            Queue::Downloads,
            run.library,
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
            let away = report.away;
            let came = download_row(
                &run,
                conn,
                store,
                row,
                &mut report,
                Selection::Due(&observed),
            )
            .await?;
            if matches!(came, Came::Superseded) {
                break 'run;
            }
            if !matches!(came, Came::Gone) && report.away == away {
                taken += 1;
            }
        }
        if rows.len() < read {
            break;
        }
        read = READ_ON;
    }
    report.waiting = queue::count_due(conn, Queue::Downloads, run.library, run.now()).await?;
    Ok(report)
}

/// Checks one page of references offline and queues missing automatic files for
/// [`download`]. Returns the number of new queue entries and the next cursor.
/// Pass `None` initially and stop only when the returned cursor is `None`.
/// As in [`Replica::files`], the minimum page size is one. A scan is not a
/// snapshot. Repeat after concurrent changes or restart from the beginning
/// after a process exit. Use the same registry as for transfers.
///
/// Store errors abort the page before any queue writes. Retry with the same
/// cursor. Existing downloads keep their leases, progress, requests and
/// retry times. Requires a connection with no open transaction and a clock
/// returning Unix seconds.
pub async fn queue_missing_downloads<S: FileStore>(
    conn: &mut SqliteConnection,
    replica: &Replica,
    library: LibraryId,
    store: &S,
    now: impl Fn() -> u64 + Sync,
    from: Option<&FilesFrom>,
    limit: usize,
) -> Result<(usize, Option<FilesFrom>), Error> {
    crate::check_connection(conn).await?;
    let page = replica.files(conn, from, limit).await?;
    if page.files.is_empty() {
        return Ok((0, page.next));
    }
    let hashes: Vec<_> = page.files.iter().map(|r| r.file.hash).collect();
    let modes = replica.fetch_of(conn, &hashes).await?;
    let mut missing = Vec::new();
    for (reference, mode) in page.files.into_iter().zip(modes) {
        if mode == Some(Fetch::Automatic)
            && store
                .open(&reference.file)
                .await
                .map_err(store_error)?
                .is_none()
        {
            missing.push(reference.file);
        }
    }
    if missing.is_empty() {
        return Ok((0, page.next));
    }

    // Store reads can be slow. Recheck demand under the write lock only
    // after all I/O, and never reset a concurrent download's backoff.
    let hashes: Vec<_> = missing.iter().map(|f| f.hash).collect();
    let queued_at = at(now());
    let added = write(conn, async |tx: &mut SqliteConnection| {
        state::ensure(tx, library).await?;
        let modes = replica.fetch_of(tx, &hashes).await?;
        let mut added = 0;
        for (file, mode) in missing.iter().zip(modes) {
            if mode == Some(Fetch::Automatic) {
                let result = sqlx::query(
                    "INSERT INTO main.fongo_client_downloads (library, hash, size, queued_at)
                     VALUES (?, ?, ?, ?) ON CONFLICT (library, hash, size) DO NOTHING",
                )
                .bind(&library.0[..])
                .bind(&file.hash.0[..])
                .bind(size_of(file)?)
                .bind(queued_at)
                .execute(&mut *tx)
                .await?;
                added += usize::from(result.rows_affected() == 1);
            }
        }
        Ok(added)
    })
    .await?;
    Ok((added, page.next))
}

/// Asks for `file`, fetched automatically or on demand, and downloads it now, ahead of the
/// queue, whatever its backoff. The request is recorded before anything is sent, so a request
/// that cannot finish now, because the file is not on the server yet, is damaged, or the answer
/// was lost or the future dropped, is carried on by later [`download`] runs until the file is
/// held or nothing refers to it. Returns [`FileStatus::Idle`], recording nothing, where the state
/// does not refer to the file; [`FileStatus::Downloading`] at once where another run is
/// downloading it; otherwise what the queues say of it afterwards, `Idle` once it is held.
///
/// It fails as [`download`] does, with the request kept.
///
/// An [`Error::Transport`] that [`is_unsent`](crate::TransportError::is_unsent) says only that the
/// request that failed never left this device: an earlier request of the same call may have reached
/// the server and been acted on. Treat it as any other transport failure.
///
/// Requires a connection with no open transaction. See [`crate::check_connection`].
///
/// An application of `fongo-sync-app` calls `Library::fetch` instead, which opens that connection
/// and keeps a leave or a move of the library from running meanwhile.
pub async fn fetch<T: Transport, S: FileStore>(
    conn: &mut SqliteConnection,
    replica: &Replica,
    transport: &T,
    credentials: &Credentials,
    store: &S,
    now: impl Fn() -> u64 + Sync,
    file: FileRef,
) -> Result<FileStatus, Error> {
    crate::check_connection(conn).await?;
    let library = credentials.library_id();
    let asked_at = now();
    let asked = write(conn, async |tx: &mut SqliteConnection| {
        state::ensure(tx, library).await?;
        if replica.fetch_of(tx, &[file.hash]).await? == [None] {
            return Ok(false);
        }
        queue::add(tx, Queue::Downloads, library, &[file], asked_at, true).await?;
        Ok(true)
    })
    .await?;
    if !asked {
        return Ok(FileStatus::Idle);
    }
    let run = begin(conn, replica, transport, credentials, &now).await?;
    if run.caps.blobs
        && let Some(row) = queue::row(conn, Queue::Downloads, library, &file).await?
        && let Came::Busy(chunks_done) = download_row(
            &run,
            conn,
            store,
            &row,
            &mut TransferReport::default(),
            Selection::Requested,
        )
        .await?
    {
        return Ok(FileStatus::Downloading {
            chunks_done,
            chunks: queue::chunks_of(&file),
        });
    }
    status(conn, library, file).await
}

/// Tries to finish a queued download using only local bytes, even during
/// backoff. No request is sent or queued. Use the active library's ID and
/// a clock giving Unix seconds. As with [`fetch`], the result describes the
/// queue. Check [`FileStore::open`] for availability since [`FileStatus::Idle`]
/// can also mean nothing wants the file.
///
/// A released partial can be complete even if SQLite never recorded
/// the final chunk. Check the bytes before relying on the count. If any are missing,
/// [`download`] or [`fetch`] can resume it later. A live lease returns
/// [`FileStatus::Downloading`]. After expiry, a marked file is rechecked
/// directly when its length matches. For a marked file restored at a
/// different length or an unmarked file whose writer may still run, this
/// operation verifies a separate copy before taking over. It copies at most
/// the referenced length, ignoring any stale tail on the source. This may
/// require temporary space for one additional copy. When only
/// part survives, complete recorded chunks are copied for a later online
/// transfer. A missing source or one with no complete recorded chunk
/// resets progress to zero. A failed copy leaves the expired writer's row intact. Store errors
/// during copying are returned directly except for [`crate::StoreError::not_now`],
/// which leaves the file queued. Other store failures are handled as in [`download`], which
/// returns only [`crate::StoreError::full`].
///
/// Requires a connection with no open transaction. See [`crate::check_connection`].
pub async fn finish_download<S: FileStore>(
    conn: &mut SqliteConnection,
    replica: &Replica,
    library: LibraryId,
    store: &S,
    now: impl Fn() -> u64 + Sync,
    file: FileRef,
) -> Result<FileStatus, Error> {
    crate::check_connection(conn).await?;
    if !state::existing_queue(conn, library).await? {
        return Ok(FileStatus::Idle);
    }
    if let Some(row) = queue::row(conn, Queue::Downloads, library, &file).await? {
        let run = Local {
            replica,
            library,
            clock: &now,
            token: random_request_nonce().map_err(|_| Error::Randomness)?,
            held: &Held::default(),
        };
        match claim(conn, &run, &file, Selection::Local).await? {
            Claimed::Superseded => unreachable!("local recovery uses no transfer modes"),
            Claimed::Gone => {}
            Claimed::Busy { chunks_done } => {
                return Ok(FileStatus::Downloading {
                    chunks_done,
                    chunks: queue::chunks_of(&file),
                });
            }
            Claimed::Expired { source, mut copy } => {
                match copy_verified(store, &file, source, &copy.token).await {
                    Ok(Copied::Whole) => {
                        let result =
                            accept_verified(&run, conn, store, &file, &copy, Some(source)).await;
                        record(
                            &run,
                            conn,
                            &row,
                            &copy,
                            result,
                            &mut TransferReport::default(),
                        )
                        .await?;
                    }
                    Ok(Copied::Prefix(chunks)) => {
                        copy.chunks_done = chunks;
                        let replaced = write(conn, async |tx: &mut SqliteConnection| {
                            replace_expired(tx, &run, &file, source, Some(&copy)).await
                        })
                        .await?;
                        let unused = if replaced { source.token } else { copy.token };
                        discard_unnamed(store, &file, &unused).await;
                    }
                    result => {
                        if matches!(result, Ok(Copied::Missing)) {
                            // No copy was started. Forget stale progress only
                            // if the original writer has not advanced.
                            write(conn, async |tx: &mut SqliteConnection| {
                                replace_expired(tx, &run, &file, source, None).await
                            })
                            .await?;
                        } else {
                            discard_unnamed(store, &file, &copy.token).await;
                        }
                        discard_if_unnamed(conn, store, library, &file, &source.token).await?;
                        if let Err(error) = result
                            && !not_now(&error)
                        {
                            return Err(error);
                        }
                    }
                }
            }
            Claimed::Mine(claim) => {
                let result = match prepare(&run, conn, store, &row, &claim).await {
                    Ok(Prepared::Ended(outcome)) => Ok(outcome),
                    Ok(Prepared::Missing) => {
                        // Nothing left to inspect offline. Keep the download
                        // and its retry deadline, but retire the missing token.
                        sqlx::query(concat!(
                            "UPDATE main.fongo_client_downloads
                                SET lease_owner = NULL, partial = NULL, chunks_done = 0
                              WHERE ",
                            key!(),
                            " AND lease_owner IS ?4 AND partial IS ?5 AND accepting = 0"
                        ))
                        .bind(&library.0[..])
                        .bind(&file.hash.0[..])
                        .bind(size_of(&file)?)
                        .bind(&run.token[..])
                        .bind(&claim.token.0[..])
                        .execute(&mut *conn)
                        .await?;
                        return status(conn, library, file).await;
                    }
                    Ok(Prepared::Continue(..)) => {
                        // Need more bytes. Preserve the original wait and try count.
                        queue::release(conn, Queue::Downloads, library, &file, &run.token).await?;
                        return status(conn, library, file).await;
                    }
                    Err(error) => Err(error),
                };
                record(
                    &run,
                    conn,
                    &row,
                    &claim,
                    result,
                    &mut TransferReport::default(),
                )
                .await?;
            }
        }
    }
    status(conn, library, file).await
}

async fn status(
    conn: &mut SqliteConnection,
    library: LibraryId,
    file: FileRef,
) -> Result<FileStatus, Error> {
    Ok(queue::file_status(conn, library, &[file])
        .await?
        .pop()
        .unwrap_or(FileStatus::Idle))
}

/// What a run that came to a row did.
enum Came {
    /// A newer transfer now sets the fetch modes.
    Superseded,
    /// Nothing: the row was gone, or no longer due where only a due row is taken.
    Gone,
    /// Nothing: another run holds the row, having made this progress.
    Busy(u64),
    /// Worked on it.
    Worked,
}

/// Works on a due row or one requested explicitly by the app.
async fn download_row<T: Transport, N: Fn() -> u64 + Sync, S: FileStore>(
    run: &Run<'_, T, N>,
    conn: &mut SqliteConnection,
    store: &S,
    row: &Queued,
    report: &mut TransferReport,
    selection: Selection<'_>,
) -> Result<Came, Error> {
    let local = Local {
        replica: run.replica,
        library: run.library,
        token: run.token,
        clock: run.rpc.now,
        held: &run.held,
    };
    run.held.turn().await;
    let claim = match claim(conn, &local, &row.file, selection).await? {
        Claimed::Superseded => return Ok(Came::Superseded),
        Claimed::Gone => return Ok(Came::Gone),
        Claimed::Busy { chunks_done } => return Ok(Came::Busy(chunks_done)),
        Claimed::Mine(claim) => claim,
        Claimed::Expired { .. } => unreachable!("only offline recovery copies expired files"),
    };
    let result = download_one(run, &local, conn, store, row, &claim, report).await;
    record(&local, conn, row, &claim, result, report).await?;
    Ok(Came::Worked)
}

async fn record(
    run: &Local<'_>,
    conn: &mut SqliteConnection,
    row: &Queued,
    claim: &Claim,
    result: Result<Outcome, Error>,
    report: &mut TransferReport,
) -> Result<(), Error> {
    let (library, owner) = (run.library, &run.token);
    let outcome = match result {
        Ok(outcome) => outcome,
        Err(error) if not_now(&error) => Outcome::Away,
        Err(error)
            if server_failure(&error)
                && queue::server_failed(conn, Queue::Downloads, library, &row.file, owner)
                    .await? =>
        {
            return Err(error);
        }
        Err(error) if file_failure(&error) => Outcome::Park(None, Retry::Backoff),
        Err(error) => {
            // A run that ends lets the file go at once; one dropped holds it until its lease
            // runs out.
            let _ = queue::release(conn, Queue::Downloads, library, &row.file, owner).await;
            return Err(error);
        }
    };
    match outcome {
        Outcome::Elsewhere => {}
        Outcome::Away => {
            report.away += 1;
            let Some(deadline) = claim.elapsed_retry else {
                queue::release(conn, Queue::Downloads, library, &row.file, owner).await?;
                return Ok(());
            };
            // The store was unavailable. Leave the retry as it was, unless
            // another request made the file due again while we held it.
            sqlx::query(concat!(
                "UPDATE main.fongo_client_downloads SET lease_owner = NULL,
                    retry_at = CASE WHEN added = ?5 THEN ?6 ELSE retry_at END
                  WHERE ",
                key!(),
                " AND lease_owner IS ?4"
            ))
            .bind(&library.0[..])
            .bind(&row.file.hash.0[..])
            .bind(size_of(&row.file)?)
            .bind(&owner[..])
            .bind(claim.added)
            .bind(deadline)
            .execute(conn)
            .await?;
        }
        Outcome::Done => {
            report.done += 1;
            // A row kept because the file was queued again meanwhile is due at once.
            queue::release(conn, Queue::Downloads, library, &row.file, owner).await?;
        }
        Outcome::Park(refusal, retry) => {
            report.parked += 1;
            let row = Queued {
                added: claim.added,
                ..*row
            };
            write_held(run.held, conn, async |tx: &mut SqliteConnection| {
                queue::park(
                    tx,
                    Queue::Downloads,
                    library,
                    &row,
                    refusal,
                    run.now(),
                    retry,
                    owner,
                )
                .await
            })
            .await?;
        }
        Outcome::Stop(refusal) => report.stopped = Some(refusal),
    }
    Ok(())
}

async fn download_one<T: Transport, N: Fn() -> u64 + Sync, S: FileStore>(
    remote: &Run<'_, T, N>,
    run: &Local<'_>,
    conn: &mut SqliteConnection,
    store: &S,
    row: &Queued,
    claim: &Claim,
    report: &mut TransferReport,
) -> Result<Outcome, Error> {
    let (file, library, token) = (row.file, run.library, &claim.token);
    let done = match prepare(run, conn, store, row, claim).await? {
        Prepared::Ended(outcome) => return Ok(outcome),
        Prepared::Missing => {
            if claim.chunks_done > 0 && !progress(run, conn, &file, token, 0).await? {
                return Ok(Outcome::Elsewhere);
            }
            0
        }
        Prepared::Continue(done) => done,
    };
    let damaged = || Outcome::Park(Some(FileRefusal::Damaged), Retry::Backoff);
    let not_on_server = || Outcome::Park(Some(FileRefusal::NotOnServer), Retry::Backoff);
    let Ok(layout) = file.layout() else {
        return Ok(Outcome::Park(
            Some(FileRefusal::TooLarge),
            Retry::After(DAY),
        ));
    };
    let info = BlobInfo::from(layout);
    let id = remote.id(&file);
    let chunk_len = FILE_CHUNK_LEN as u64;
    match remote.get(Route::Blob(library, id)).await? {
        Ok(body) => match serde_json::from_slice::<BlobInfo>(&body) {
            Ok(answered) if answered == info => {}
            _ => return Ok(damaged()),
        },
        Err(ErrorCode::BlobNotFound | ErrorCode::BlobIncomplete) => return Ok(not_on_server()),
        Err(code) => return Err(refused(code)),
    }
    // The prefix may have changed while the metadata request was in flight.
    let (mut partial, len) = open_partial(store, &file, token).await?;
    let Some(done) = retained_progress(run, conn, &file, token, done, len).await? else {
        drop(partial);
        discard_unnamed(store, &file, token).await;
        return Ok(Outcome::Elsewhere);
    };
    let want = (done * chunk_len).min(file.size);
    if len > want {
        partial.truncate(want).await.map_err(store_error)?;
    }
    let opener = FileOpener::new(remote.credentials.library(), file)
        .map_err(|_| refused(ErrorCode::Internal))?;
    for n in done..info.chunks {
        let mut tries = 0;
        loop {
            let mut stored = match remote.get(Route::BlobChunk(library, id, n)).await? {
                Ok(stored) => stored,
                Err(ErrorCode::BlobNotFound | ErrorCode::BlobIncomplete) => {
                    return Ok(not_on_server());
                }
                Err(code) => return Err(refused(code)),
            };
            report.bytes += stored.len() as u64;
            match opener.open_in_place(n, &mut stored) {
                Ok(plain) => {
                    partial
                        .write_at(n * chunk_len, plain)
                        .await
                        .map_err(store_error)?;
                    break;
                }
                Err(_) if tries == 0 => tries += 1,
                Err(_) => return Ok(damaged()),
            }
        }
        partial.sync().await.map_err(store_error)?;
        if info.chunks > 1 && !progress(run, conn, &file, token, n + 1).await? {
            drop(partial);
            discard_unnamed(store, &file, token).await;
            return Ok(Outcome::Elsewhere);
        }
    }
    finish(
        run,
        conn,
        store,
        row,
        claim,
        partial,
        info.chunks == 1 && done == 0,
    )
    .await
}

enum Prepared {
    Missing,
    Ended(Outcome),
    Continue(u64),
}

async fn open_partial<S: FileStore>(
    store: &S,
    file: &FileRef,
    token: &PartialToken,
) -> Result<(S::Partial, u64), Error> {
    let mut partial = store.partial(file, token).await.map_err(store_error)?;
    let len = partial.length().await.map_err(store_error)?;
    Ok((partial, len))
}

/// Only whole recorded chunks can survive a shortened file. A lost
/// claim returns None so the caller drops its handle before discarding.
async fn retained_progress(
    run: &Local<'_>,
    conn: &mut SqliteConnection,
    file: &FileRef,
    token: &PartialToken,
    done: u64,
    len: u64,
) -> Result<Option<u64>, Error> {
    if len >= file.size {
        return Ok(Some(done));
    }
    let retained = done.min(len / FILE_CHUNK_LEN as u64);
    if retained == done || progress(run, conn, file, token, retained).await? {
        Ok(Some(retained))
    } else {
        Ok(None)
    }
}

async fn prepare<S: FileStore>(
    run: &Local<'_>,
    conn: &mut SqliteConnection,
    store: &S,
    row: &Queued,
    claim: &Claim,
) -> Result<Prepared, Error> {
    let (file, token) = (row.file, &claim.token);
    if let Some(stale) = &claim.stale {
        discard_unnamed(store, &file, stale).await;
    }
    if store.open(&file).await.map_err(store_error)?.is_some() {
        let_go(conn, store, run, &file, claim, Some(claim.added)).await?;
        return Ok(Prepared::Ended(Outcome::Done));
    }
    if claim.accepting {
        return accept_marked(run, conn, store, &file, claim)
            .await
            .map(Prepared::Ended);
    }
    let mode = run.replica.fetch_of(conn, &[file.hash]).await?[0];
    if !wanted(mode, claim.requested) {
        let_go(conn, store, run, &file, claim, Some(claim.added)).await?;
        return Ok(Prepared::Ended(Outcome::Done));
    }
    let chunks = queue::chunks_of(&file);
    let done = claim.chunks_done.min(chunks);
    if !claim.resuming || chunks == 0 {
        return Ok(Prepared::Continue(done));
    }
    // Probe without creating a file or requiring write access to a prefix.
    let Some(mut probe) = store
        .reopen_partial(&file, token)
        .await
        .map_err(store_error)?
    else {
        return Ok(Prepared::Missing);
    };
    let mut len = probe.length().await.map_err(store_error)?;
    drop(probe);
    if len >= file.size {
        // A complete copy needs a writable handle for truncation and sync.
        let (mut partial, actual) = open_partial(store, &file, token).await?;
        len = actual;
        if len >= file.size {
            if len > file.size {
                partial.truncate(file.size).await.map_err(store_error)?;
            }
            // Also flush a truncation left by an earlier failed sync.
            partial.sync().await.map_err(store_error)?;
            if done == chunks {
                return finish(run, conn, store, row, claim, partial, false)
                    .await
                    .map(Prepared::Ended);
            }
            // A durable write can outlive a failed SQLite update. If the
            // extra bytes are wrong, retain the recorded prefix for resume.
            if verified(&mut partial, &file).await? {
                drop(partial);
                return accept_verified(run, conn, store, &file, claim, None)
                    .await
                    .map(Prepared::Ended);
            }
        }
    }
    // Correct stale progress even if the next metadata request fails.
    let Some(done) = retained_progress(run, conn, &file, token, done, len).await? else {
        discard_unnamed(store, &file, token).await;
        return Ok(Prepared::Ended(Outcome::Elsewhere));
    };
    Ok(Prepared::Continue(done))
}

async fn finish<S: FileStore>(
    run: &Local<'_>,
    conn: &mut SqliteConnection,
    store: &S,
    row: &Queued,
    claim: &Claim,
    mut partial: S::Partial,
    save_on_error: bool,
) -> Result<Outcome, Error> {
    let (file, token) = (row.file, &claim.token);
    let damaged = || Outcome::Park(Some(FileRefusal::Damaged), Retry::Backoff);
    // This run alone writes through `token`, and writes nothing more from here on.
    let whole = verified(&mut partial, &file).await;
    drop(partial);
    // A single chunk normally goes straight to marking the file. Save its
    // progress only on a read failure, avoiding another write on success.
    if whole.is_err() && save_on_error && !progress(run, conn, &file, token, 1).await? {
        discard_unnamed(store, &file, token).await;
        return Ok(Outcome::Elsewhere);
    }
    if !whole? {
        let named = let_go(conn, store, run, &file, claim, None).await?;
        return Ok(if named { damaged() } else { Outcome::Elsewhere });
    }
    accept_verified(run, conn, store, &file, claim, None).await
}

enum Copied {
    Whole,
    Prefix(u64),
    /// The source has no complete recorded chunk left to copy.
    Missing,
    /// The expected bytes of an oversized source failed verification.
    Damaged,
    Unusable,
}

/// The previous writer may still run. Read its bytes without writing them,
/// and verify the independent durable copy before changing the queue.
async fn copy_verified<S: FileStore>(
    store: &S,
    file: &FileRef,
    source: Expired,
    target: &PartialToken,
) -> Result<Copied, Error> {
    let Some(mut src) = store
        .reopen_partial(file, &source.token)
        .await
        .map_err(store_error)?
    else {
        return Ok(Copied::Missing);
    };
    let len = src.length().await.map_err(store_error)?;
    copy_restored(store, file, src, len, source.chunks_done, target).await
}

/// Never trim a source another run can still use. Copy only the expected
/// bytes, or the complete durable chunks when fewer bytes survived.
async fn copy_restored<S: FileStore>(
    store: &S,
    file: &FileRef,
    mut src: S::Partial,
    len: u64,
    chunks_done: u64,
    target: &PartialToken,
) -> Result<Copied, Error> {
    let mut digest = (len != file.size).then(FileHasher::new);
    let len = if len < file.size {
        let chunks = chunks_done.min(len / FILE_CHUNK_LEN as u64);
        if chunks == 0 {
            return Ok(Copied::Missing);
        }
        chunks * FILE_CHUNK_LEN as u64
    } else {
        file.size
    };
    let mut dst = store.partial(file, target).await.map_err(store_error)?;
    let mut buf = vec![0; READ_LEN];
    let mut offset = 0;
    while offset < len {
        let limit = (len - offset).min(READ_LEN as u64) as usize;
        let n = src
            .read_at(offset, &mut buf[..limit])
            .await
            .map_err(store_error)?;
        let n = read_count(n, limit)?;
        if n == 0 {
            return Ok(Copied::Unusable);
        }
        if let Some(hash) = &mut digest {
            hash.update(&buf[..n]);
        }
        dst.write_at(offset, &buf[..n]).await.map_err(store_error)?;
        offset += n as u64;
    }
    drop(src);
    // A prefix can only be checked against the bytes read here. For an
    // oversized source distinguish bad input from a failed local copy.
    let expected = digest.map_or(*file, FileHasher::finish);
    let copied = if len < file.size {
        Copied::Prefix(len / FILE_CHUNK_LEN as u64)
    } else if expected != *file {
        return Ok(Copied::Damaged);
    } else {
        Copied::Whole
    };
    dst.sync().await.map_err(store_error)?;
    Ok(if verified(&mut dst, &expected).await? {
        copied
    } else {
        Copied::Unusable
    })
}

async fn accept_verified<S: FileStore>(
    run: &Local<'_>,
    conn: &mut SqliteConnection,
    store: &S,
    file: &FileRef,
    claim: &Claim,
    replace: Option<Expired>,
) -> Result<Outcome, Error> {
    let marked = mark(run, conn, file, claim, replace).await?;
    if let Some(source) = replace
        && !matches!(marked, Marked::Lost)
    {
        discard_unnamed(store, file, &source.token).await;
    }
    let token = &claim.token;
    match marked {
        Marked::Yes => {}
        Marked::Unwanted => {
            discard_unnamed(store, file, token).await;
            return Ok(Outcome::Done);
        }
        Marked::Lost => {
            if !claim.accepting {
                discard_unnamed(store, file, token).await;
            }
            return Ok(Outcome::Elsewhere);
        }
    }
    store.accept(file, token).await.map_err(store_error)?;
    accepted(run, conn, file, claim).await?;
    Ok(Outcome::Done)
}

// A marked token can still be in an earlier call to accept. Replace
// it only after verifying an independent copy and checking ownership.
// None means the source itself cannot be salvaged.
async fn repair_marked<S: FileStore>(
    run: &Local<'_>,
    conn: &mut SqliteConnection,
    store: &S,
    file: &FileRef,
    claim: &Claim,
    src: S::Partial,
    len: u64,
) -> Result<Option<Outcome>, Error> {
    if len < file.size && len < FILE_CHUNK_LEN as u64 {
        return Ok(None);
    }
    let token = PartialToken(random_request_nonce().map_err(|_| Error::Randomness)?);
    let chunks = queue::chunks_of(file);
    let result = copy_restored(store, file, src, len, chunks, &token).await;
    let (whole, done) = match result {
        Ok(Copied::Whole) => (true, chunks),
        Ok(Copied::Prefix(done)) => (false, done),
        other => {
            discard_unnamed(store, file, &token).await;
            return match other? {
                Copied::Unusable => Err(Error::Store(crate::StoreError::new(
                    "could not verify restored partial copy",
                ))),
                _ => Ok(None),
            };
        }
    };
    let changed = sqlx::query(concat!(
        "UPDATE main.fongo_client_downloads
            SET partial = ?6, chunks_done = ?7, accepting = ?8,
                lease_owner = CASE WHEN ?8 THEN lease_owner ELSE NULL END
          WHERE ",
        key!(),
        " AND partial IS ?4 AND lease_owner IS ?5 AND accepting = 1"
    ))
    .bind(&run.library.0[..])
    .bind(&file.hash.0[..])
    .bind(size_of(file)?)
    .bind(&claim.token.0[..])
    .bind(&run.token[..])
    .bind(&token.0[..])
    .bind(i64::try_from(done).map_err(|_| state::corrupt("a chunk count exceeds i64"))?)
    .bind(whole)
    .execute(&mut *conn)
    .await?;
    if changed.rows_affected() == 0 {
        discard_unnamed(store, file, &token).await;
        return Ok(Some(Outcome::Elsewhere));
    }
    discard_unnamed(store, file, &claim.token).await;
    if !whole {
        // The switch released the verified prefix for the next transfer.
        // Leave any existing retry deadline and try count alone.
        return Ok(Some(Outcome::Elsewhere));
    }
    let copy = Claim {
        token,
        chunks_done: done,
        ..*claim
    };
    accept_verified(run, conn, store, file, &copy, None)
        .await
        .map(Some)
}

/// Finishes a row another run marked and did not forget: it crashed, or stalled past its lease,
/// after the mark. Recheck the file, salvaging a separate copy if a restore changed
/// its length. A missing or damaged file starts over. Forget unwanted files.
async fn accept_marked<S: FileStore>(
    run: &Local<'_>,
    conn: &mut SqliteConnection,
    store: &S,
    file: &FileRef,
    claim: &Claim,
) -> Result<Outcome, Error> {
    let mode = run.replica.fetch_of(conn, &[file.hash]).await?[0];
    if !wanted(mode, claim.requested) {
        let_go(conn, store, run, file, claim, Some(claim.added)).await?;
        return Ok(Outcome::Done);
    }
    let whole = match store
        .reopen_partial(file, &claim.token)
        .await
        .map_err(store_error)?
    {
        Some(mut partial) => {
            let len = partial.length().await.map_err(store_error)?;
            if len == file.size {
                verified_bytes(&mut partial, file).await?
            } else {
                if let Some(outcome) =
                    repair_marked(run, conn, store, file, claim, partial, len).await?
                {
                    return Ok(outcome);
                }
                false
            }
        }
        None => false,
    };
    if !whole {
        // The previous run can publish between prepare's open and this read.
        if store.open(file).await.map_err(store_error)?.is_some() {
            let_go(conn, store, run, file, claim, Some(claim.added)).await?;
            return Ok(Outcome::Done);
        }
        let_go(conn, store, run, file, claim, None).await?;
        return Ok(Outcome::Park(None, Retry::After(0)));
    }
    accept_verified(run, conn, store, file, claim, None).await
}

/// Whether the partial file holds exactly the bytes `file` names, as stored.
async fn verified<P: PartialFile>(partial: &mut P, file: &FileRef) -> Result<bool, Error> {
    if partial.length().await.map_err(store_error)? != file.size {
        return Ok(false);
    }
    verified_bytes(partial, file).await
}

async fn verified_bytes<P: PartialFile>(partial: &mut P, file: &FileRef) -> Result<bool, Error> {
    let mut hasher = FileHasher::new();
    let mut buf = vec![0; READ_LEN];
    let mut at = 0;
    while at < file.size {
        let limit = (file.size - at).min(READ_LEN as u64) as usize;
        let n = partial
            .read_at(at, &mut buf[..limit])
            .await
            .map_err(store_error)?;
        let n = read_count(n, limit)?;
        if n == 0 {
            return Ok(false);
        }
        hasher.update(&buf[..n]);
        at += n as u64;
    }
    Ok(hasher.verify(file).is_ok())
}

/// One indexed upload lookup per hash, with one trip to SQLite per page.
/// Bind a single buffer of fixed-width hashes to stay within SQLite's
/// variable limit. The queue key starts with (library, hash), so any
/// queued size excludes that content. The look's record of a content it
/// found nowhere, the only row refused so, is no upload.
async fn unqueued(
    conn: &mut SqliteConnection,
    library: LibraryId,
    hashes: &[ContentHash],
) -> Result<Vec<ContentHash>, Error> {
    let mut candidates = Vec::with_capacity(hashes.len());
    for page in hashes.chunks(128) {
        let packed: Vec<u8> = page.iter().flat_map(|hash| hash.0).collect();
        let positions: Vec<i64> = sqlx::query_scalar(
            "WITH RECURSIVE positions(i) AS (
                VALUES(0) UNION ALL SELECT i + 1 FROM positions WHERE i + 1 < ?1
             )
             SELECT i FROM positions WHERE NOT EXISTS (
                SELECT 1 FROM main.fongo_client_uploads
                 WHERE library = ?2 AND hash = substr(?3, 1 + i * ?4, ?4)
                   AND refusal IS NOT ?5
             ) ORDER BY i",
        )
        .bind(page.len() as i64)
        .bind(&library.0[..])
        .bind(packed)
        .bind(page[0].0.len() as i64)
        .bind(FileRefusal::NotOnServer.code())
        .fetch_all(&mut *conn)
        .await?;
        candidates.extend(positions.into_iter().map(|i| page[i as usize]));
    }
    Ok(candidates)
}

/// For each of `hashes`, whether the application may delete its local copy of that content now.
/// Repeated hashes are checked once and answered in every input position. If another
/// connection commits between the local checks and the final database version check,
/// every answer is false. Call again to check the new state.
///
/// Never while this device owes an upload of it (a row in its upload queue), and never while a
/// field fetched automatically names it, since it would only be fetched again. Otherwise only
/// when the server answers that it holds the blob complete, so that the file can be had again,
/// and only while nothing of this device's own is unsent: no write waits to be collected, the
/// outbox is empty, no envelope is being sent, every id appended without its claim has been
/// claimed, and no row held back or field kept as this device's own shows the content. A
/// content no state of this device names is held to the same rule: a reference this device sent
/// may still be named elsewhere. So a local file that nothing refers to and that was never
/// uploaded is not droppable: the server does not hold it.
///
/// Why that is enough: every change of this device's own that names the content has then been
/// appended with its claim, or claimed since, at a position past any retirement made by a device
/// whose state did not yet hold that change, and a retirement through a position at or below a
/// claim is void. What remains is the protocol's first limit: a change written after this answer
/// and before its claim reaches the server names a file the server may delete meanwhile. The
/// server is asked, in one query per list it takes, only where it offers files.
///
/// "Complete on the server" is the server's word, and what a blob holds is checked only on
/// download: a member of the library holding its key could complete a blob under a reference
/// with other content, and a device that let go of its copy then cannot get the file back
/// ([`FileRefusal::Damaged`]), a limit of this version of the protocol.
///
/// This is the one rule an application must keep to: a copy deleted otherwise, while this device
/// is the only holder, is lost for every device.
///
/// An [`Error::Transport`] that [`is_unsent`](crate::TransportError::is_unsent) says only that the
/// request that failed never left this device: an earlier request of the same call may have reached
/// the server and been acted on. Treat it as any other transport failure.
///
/// Requires a connection with no open transaction. See [`crate::check_connection`].
pub async fn may_drop<T: Transport>(
    conn: &mut SqliteConnection,
    replica: &Replica,
    transport: &T,
    credentials: &Credentials,
    now: impl Fn() -> u64 + Sync,
    hashes: &[ContentHash],
) -> Result<Vec<bool>, Error> {
    crate::check_connection(conn).await?;
    let library = credentials.library_id();
    // Preserve first occurrence order for requests without doing duplicate
    // queue and reference lookups under the write lock.
    let mut seen = HashSet::new();
    let mut distinct: Vec<_> = hashes.iter().copied().filter(|h| seen.insert(*h)).collect();
    drop(seen);
    let snapshot = write(conn, async |tx: &mut SqliteConnection| {
        state::ensure(tx, library).await?;
        let sending: bool = sqlx::query_scalar(
            "SELECT sending_envelope IS NOT NULL
                    OR EXISTS (SELECT 1 FROM main.fongo_client_unclaimed u WHERE u.library = s.library)
               FROM main.fongo_client_state s WHERE s.library = ?",
        )
        .bind(&library.0[..])
        .fetch_one(&mut *tx)
        .await?;
        let settling = replica.settling(tx).await?;
        if sending || settling.pending {
            return Ok(None);
        }
        let shown: HashSet<_> = settling.claim.iter().map(|f| f.hash).collect();
        distinct.retain(|hash| !shown.contains(hash));
        let candidates = unqueued(tx, library, &distinct).await?;
        if candidates.is_empty() {
            return Ok(None);
        }
        let modes = replica.fetch_of(tx, &candidates).await?;
        let version = crate::files::data_version(tx).await?;
        Ok(Some((candidates, modes, version)))
    })
    .await?;
    let Some((candidates, modes, version)) = snapshot else {
        return Ok(vec![false; hashes.len()]);
    };
    let ask: Vec<_> = candidates
        .into_iter()
        .zip(modes)
        .filter_map(|(hash, mode)| (mode != Some(Fetch::Automatic)).then_some(hash))
        .collect();
    if ask.is_empty() {
        return Ok(vec![false; hashes.len()]);
    }
    let run = begin(conn, replica, transport, credentials, &now).await?;
    if !run.caps.blobs {
        return Ok(vec![false; hashes.len()]);
    }
    let key = credentials.library().file_name_key();
    let ids: Vec<BlobId> = ask.iter().map(|h| key.blob_id(h)).collect();
    let complete = run.complete(&ids).await?;
    let allowed: HashSet<_> = ask
        .into_iter()
        .zip(ids)
        .filter_map(|(hash, id)| complete.contains(&id).then_some(hash))
        .collect();
    let mut advice: Vec<bool> = hashes.iter().map(|hash| allowed.contains(hash)).collect();
    // An edit or a newly queued upload can invalidate the local snapshot
    // while any of the server queries is in flight.
    if advice.contains(&true) && crate::files::data_version(conn).await? != version {
        advice.fill(false);
    }
    Ok(advice)
}
