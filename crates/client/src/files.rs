//! Files beside the rows: claiming the files each envelope sets references to, recording the
//! contents the state stops referring to, reporting the position the device has settled at, and
//! retiring contents nothing refers to. No file's bytes move here.
//!
//! The rules are the protocol's (`fongo_sync_protocol::api`, "Deleting files"). How this client
//! keeps them:
//!
//! - An envelope whose changes set references to files goes to the claiming append with the ids
//!   of those files, which [`fongo_sync_sqlite::Outbox::files`] gives, and is cut so that it names
//!   no more than the server's [`Capabilities::max_query_ids`]. One sent to the plain append
//!   instead, because the server does not offer files or refused the claiming append, has its
//!   ids written to `fongo_client_unclaimed` before it is sent, and they are claimed before the
//!   device next reports that it has settled.
//! - Every operation of a sync that merges reports the contents its state stopped referring to,
//!   which are kept as candidates in the transaction of that operation. An envelope refused or
//!   stepped past is recorded as skipped in the transaction that moves the cursor past it; from
//!   then on the device records and retires nothing, until it joins afresh.
//! - The settled report and the retirements are judged from one read of the database: the cursor,
//!   whether an envelope is being sent or one of this device's lies in the log past the cursor,
//!   whether anything is pending and which files rows held back name
//!   ([`Replica::settling`]), and which candidates the state refers to
//!   ([`Replica::refers`]). The retirements go before anything else is written. No claim is made
//!   while an envelope is recorded as being sent, since its plain append may not have landed. A
//!   stored or resolved fault in the log stops every request of this phase.
//! - A settled report only ever lets the server delete a file, so a device leaves it out while
//!   nothing it read or holds ever named one in the library ([`owes_a_report`]), and reports only
//!   once the log has grown by [`UNREPORTED`] since it last did, or [`UNREPORTED_DAYS`] after it
//!   first left a report out since. That none was named is recorded
//!   with the row, and the transaction that takes in the first file, or moves the cursor past an
//!   envelope naming it, ends it for good: from then on a report is owed whenever the cursor is
//!   past the last one the server acknowledged, however many were lost in between.
//! - A content this device's own write names anew is kept in `fongo_client_unsent` until an
//!   envelope naming it is in the log, since until then no other device can know of the file it may
//!   have uploaded. Given up while the device stays, it is a candidate like any other; a device
//!   that removes itself retires what is left there first ([`retire_unsent`]). The memory is this
//!   device's own, so the others still report now and then in a library they know of no file in:
//!   the server waits for each of them before it deletes such a file.
//! - Other connections may write, collect, apply or resume while a sync runs. Just before the
//!   settled report, the client checks that no other connection has committed since that read,
//!   and leaves the report to a later sync if one has. The application may write on the sync's own
//!   connection in its turn before a write of this phase ([`Apply::between`]), so after such a
//!   turn the state is read again, and the report waits for a later sync unless it still holds.
//!   What remains is the protocol's first limit: a write made between that check and the server's
//!   recording of the report counts as made after the report, so a file it names can be deleted if
//!   it is sent without its claim.

use std::collections::{BTreeSet, HashMap, HashSet};

use fongo_sync_protocol::api::{
    Appended, BlobIds, Capabilities, ClaimingAppend, CompleteBlobs, ErrorCode, MissingBlobs,
    RetireBlobs, Route, Settled,
};
use fongo_sync_protocol::{BlobId, ContentHash, FileRef, LibraryId, open};
use fongo_sync_sqlite::core::{Change, Value};
use fongo_sync_sqlite::{FileChanges, Replica};
use sqlx::{Row, SqliteConnection};

use crate::begin::{reading, writing};
use crate::credentials::Credentials;
use crate::error::Error;
use crate::queue::{self, Queue};
use crate::rpc::{Body, Rpc, json};
use crate::state::{self, as_i64, seq_of};
use crate::sync::{Apply, Steps, abandon};
use crate::transfer::DAY;
use crate::transport::{Method, Transport};

/// Seconds between two retirements, or two queries, of one candidate.
pub(crate) const RESEND_SECS: u64 = 86_400;
/// Bound standalone requests and the local work sized from them, even
/// if the server allows a much larger list. Claiming appends use the
/// server limit directly because their claims travel with the envelope.
const MAX_IDS: usize = 1_000;
/// Lists of candidates one sync looks at.
const DUE_LISTS: usize = 4;
/// How far the log grows before a device that knows of no file in the library reports all the
/// same. The server may wait for it over a file it cannot know of, one uploaded for a value another
/// device kept as its own and gave up, or one that device retired as it left, which no envelope
/// named: waiting keeps such a file longer, and never deletes one too early. What a device remembers
/// of its own files ([`add_unsent`]) cannot stand in for this, as these are another device's.
const UNREPORTED: u64 = 100;
/// Days after such a device first left a report out until it reports however little the log grew,
/// so that a library nobody writes to does not keep such a file for good.
const UNREPORTED_DAYS: i64 = 7;
/// Values and rows held back that one look for a file in the state reads at a time, and how many
/// times it reads on past values that only look like references before it takes one for a file.
const FILES_LOOK: (usize, usize) = (16, 4);
/// Changes waiting to be sent that a device that leaves looks through for the files they name. One
/// that only a change past these names stays on the server.
const WAITING_READ: u32 = 20_000;

/// What one sync did about files.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct FilesReport {
    /// The server offered files ([`Capabilities::blobs`]) when the sync began.
    pub offered: bool,
    /// Ids claimed, with an append or at the claim route, counted once per request.
    pub claimed: usize,
    /// Envelopes setting references to files that were appended without their claims, to be
    /// claimed before the next settled report.
    pub plain: usize,
    /// Why the server refused a claiming append, which was then appended plainly.
    pub claims_refused: Option<ErrorCode>,
    /// The position this sync reported the device settled at. A device that knows of no file in
    /// the library has nothing to report, and does so only now and then.
    pub settled: Option<u64>,
    /// Ids this sync asked the server to retire.
    pub retired: usize,
    /// The server refused a claim, a settled report, a query or a retirement with this code:
    /// what depended on it waits for a later sync.
    pub refused: Option<ErrorCode>,
    /// This device has skipped an envelope, or cannot tell whether it did, so it never retires
    /// a file again until it joins the library afresh.
    pub skipped: bool,
    /// Claiming, settling or retiring stopped on this failure, such as a lost answer, after the
    /// rows were exchanged; the sync still succeeds, and the next one tries again.
    pub failed: Option<String>,
}

/// Ids per list, at least one.
pub(crate) fn id_limit(caps: &Capabilities) -> usize {
    caps.max_query_ids
        .map_or(MAX_IDS, |n| usize::try_from(n).unwrap_or(MAX_IDS))
        .clamp(1, MAX_IDS)
}

/// The ids of `files`, once each, in their order.
pub(crate) fn ids_of(credentials: &Credentials, files: &[FileRef]) -> Vec<BlobId> {
    let key = credentials.library().file_name_key();
    let mut seen = HashSet::new();
    files
        .iter()
        .map(|f| key.blob_id(&f.hash))
        .filter(|id| seen.insert(*id))
        .collect()
}

/// Whether one of `changes` sets a value that is a reference to a file, in any field.
pub(crate) fn names_a_file(changes: &[Change]) -> bool {
    changes
        .iter()
        .any(|c| matches!(&c.value, Value::Blob(b) if FileRef::decode(b).is_ok()))
}

/// Every reference to a file that `changes` set, in any field, whether this version of the
/// application declares it as naming files or not.
fn named_by(changes: &[Change]) -> Vec<FileRef> {
    changes
        .iter()
        .filter_map(|change| match &change.value {
            Value::Blob(bytes) => FileRef::decode(bytes).ok(),
            _ => None,
        })
        .collect()
}

/// How many of `changes`, from the front, set references to at most `max` distinct ids, where
/// `files` is what the outbox gives for all of them: a change counts when its value is one of
/// those references. At least 1 when `changes` is not empty, as one change sets at most one.
pub(crate) fn claim_cut(
    credentials: &Credentials,
    changes: &[Change],
    files: &[FileRef],
    max: usize,
) -> usize {
    let key = credentials.library().file_name_key();
    let named: HashSet<Vec<u8>> = files.iter().map(FileRef::encode).collect();
    let mut ids = HashSet::new();
    for (n, change) in changes.iter().enumerate() {
        if let Value::Blob(bytes) = &change.value
            && named.contains(bytes)
            && let Ok(file) = FileRef::decode(bytes)
        {
            ids.insert(key.blob_id(&file.hash));
            if ids.len() > max.max(1) {
                return n;
            }
        }
    }
    changes.len()
}

/// The ids an envelope recorded by an earlier layout claims: every value of its changes that is
/// a reference, in any field, which is never fewer than the outbox gave. One that does not open is
/// refused: what it names cannot be claimed, and it must not be appended without its claims.
pub(crate) fn envelope_claims(
    credentials: &Credentials,
    envelope: &[u8],
) -> Result<Vec<BlobId>, Error> {
    let opened = open(envelope, credentials.library(), |_| {
        Some(credentials.device().verifying_key())
    })
    .map_err(|_| {
        state::corrupt(
            "the envelope recorded as being sent does not open, so its files are unknown",
        )
    })?;
    Ok(ids_of(credentials, &named_by(&opened.changes)))
}

/// Records that the device skipped the envelope at `seq`, keeping the lowest, and forgets every
/// candidate, since the device never retires again.
pub(crate) async fn record_skipped(
    conn: &mut SqliteConnection,
    library: LibraryId,
    seq: u64,
) -> Result<(), Error> {
    sqlx::query(
        "UPDATE main.fongo_client_state SET skipped = min(coalesce(skipped, ?1), ?1) WHERE library = ?2",
    )
    .bind(as_i64(seq)?)
    .bind(&library.0[..])
    .execute(&mut *conn)
    .await?;
    sqlx::query("DELETE FROM main.fongo_client_retiring WHERE library = ?")
        .bind(&library.0[..])
        .execute(&mut *conn)
        .await?;
    state::forget_unsent(conn, library).await
}

/// Remembers the contents of `files`, which an operation named anew, as ones no envelope named,
/// before the operation is recorded otherwise. The changes through the position kept do not refer
/// to them. Where no envelope through the cursor named any file, none can. Otherwise the state was
/// exactly the changes through `exact_at`, and a content they refer to is always kept as named or
/// as a candidate, so that one kept as neither is not among them:
///
/// - Each content an envelope names, in whatever field, is kept as named in the transaction that
///   moves the cursor past the envelope ([`keep_read`]) or records it as being sent
///   ([`seal_unsent`]), whatever the operations report.
/// - What ends that, a report that the state gave the content up ([`take`]) or the look at the
///   contents named finding so, makes it a candidate in the same transaction.
/// - A candidate the state refers to after all is forgotten only while kept as named, and one it
///   does not refer to only as `exact_at` moves to where that was so ([`retire`]). A value merging
///   gave up never comes back, so only a later envelope, which keeps it again, can name it there.
/// - A device that resends everything, moves, or skips an envelope counts as having skipped one, and
///   remembers nothing. A row made by an earlier layout has no `exact_at`, as that layout kept less
///   than this; the walk of the references does not give it one, since it can miss a file.
async fn add_unsent(
    conn: &mut SqliteConnection,
    library: LibraryId,
    files: &[FileRef],
) -> Result<(), Error> {
    if files.is_empty() {
        return Ok(());
    }
    sqlx::query(state::UNSENT).execute(&mut *conn).await?;
    let mut seen = HashSet::new();
    for file in files.iter().filter(|f| seen.insert(f.hash)) {
        sqlx::query(
            "INSERT OR IGNORE INTO main.fongo_client_unsent (library, hash, through)
             SELECT ?1, ?2, at FROM (
                SELECT CASE none_named WHEN 1 THEN min(cursor, coalesce(anchor_seq, cursor))
                       ELSE exact_at END AS at
                  FROM main.fongo_client_state
                 WHERE library = ?1 AND skipped IS NULL AND exact_at IS NOT NULL)
              WHERE at > 0
                AND NOT EXISTS (SELECT 1 FROM main.fongo_client_named
                                 WHERE library = ?1 AND hash = ?2)
                AND NOT EXISTS (SELECT 1 FROM main.fongo_client_retiring
                                 WHERE library = ?1 AND hash = ?2)",
        )
        .bind(&library.0[..])
        .bind(&file.hash.0[..])
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// Marks the contents `changes`, those of an envelope recorded as being sent, name as on their way.
/// Each is kept as named too, even where the application left out what its own operation did, so
/// that no envelope in the log names a content the tables never held.
pub(crate) async fn seal_unsent(
    conn: &mut SqliteConnection,
    library: LibraryId,
    changes: &[Change],
    now: u64,
) -> Result<(), Error> {
    let files = named_by(changes);
    if files.is_empty() {
        return Ok(());
    }
    record_file(conn, library).await?;
    add_named(conn, library, &files, false, now).await?;
    if !state::has_unsent(conn).await? {
        return Ok(());
    }
    for file in files {
        sqlx::query("UPDATE main.fongo_client_unsent SET sent = 1 WHERE library = ? AND hash = ?")
            .bind(&library.0[..])
            .bind(&file.hash.0[..])
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}

/// Forgets `envelope` as being sent once it was refused: what it named is unsent still. Another
/// envelope recorded since stays, with what it names.
pub(crate) async fn sending_refused(
    conn: &mut SqliteConnection,
    library: LibraryId,
    envelope: &[u8],
) -> Result<(), Error> {
    if !state::clear_sending(conn, library, envelope).await? || !state::has_unsent(conn).await? {
        return Ok(());
    }
    sqlx::query("UPDATE main.fongo_client_unsent SET sent = 0 WHERE library = ? AND sent = 1")
        .bind(&library.0[..])
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// Forgets `envelope` as being sent once it is in the log, and what it names as unsent, where it
/// may name a file. Another envelope recorded since stays, with what it names.
pub(crate) async fn sending_landed(
    conn: &mut SqliteConnection,
    library: LibraryId,
    envelope: &[u8],
    may_name_a_file: bool,
) -> Result<(), Error> {
    let cleared = state::clear_sending(conn, library, envelope).await?;
    if !cleared || !may_name_a_file || !state::has_unsent(conn).await? {
        return Ok(());
    }
    sqlx::query("DELETE FROM main.fongo_client_unsent WHERE library = ? AND sent = 1")
        .bind(&library.0[..])
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// Keeps every content `changes`, read from the log, name as named, and forgets it as unsent. An
/// operation reports a content only where a field this version declares comes to name it, so one
/// named by a field it does not, or by a value that lost to another, is kept here alone. Those of
/// `reported`, which [`take`] took, are kept already, as named or as candidates.
pub(crate) async fn keep_read(
    conn: &mut SqliteConnection,
    library: LibraryId,
    changes: &[Change],
    reported: Option<&FileChanges>,
    now: u64,
) -> Result<(), Error> {
    let files = named_by(changes);
    let mut kept: HashSet<ContentHash> = HashSet::new();
    if let Some(reported) = reported {
        let named = reported.added.iter().chain(&reported.automatic);
        kept.extend(named.map(|file| file.hash));
        kept.extend(&reported.dropped);
    }
    let unreported: Vec<FileRef> = files
        .iter()
        .filter(|file| !kept.contains(&file.hash))
        .copied()
        .collect();
    add_named(conn, library, &unreported, false, now).await?;
    let hashes: BTreeSet<ContentHash> = files.iter().map(|file| file.hash).collect();
    drop_unsent(conn, library, &Vec::from_iter(hashes)).await
}

async fn drop_unsent(
    conn: &mut SqliteConnection,
    library: LibraryId,
    hashes: &[ContentHash],
) -> Result<(), Error> {
    if !state::has_unsent(conn).await? {
        return Ok(());
    }
    for hash in hashes {
        sqlx::query("DELETE FROM main.fongo_client_unsent WHERE library = ? AND hash = ?")
            .bind(&library.0[..])
            .bind(&hash.0[..])
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}

/// Before this device gives up its membership: retires the files it began or finished uploading
/// that no envelope named, each through the position kept with it. No other device knows of them,
/// so once this one is gone nothing would ever retire them.
///
/// Left alone are a file an envelope being sent names, which may have landed, one to claim, one
/// a row held back or a value kept as the device's own names, and one the state refers to, as
/// [`retire`] asks it, though no change waiting to be sent names it. An envelope naming one of the
/// rest that lands later carries its claim past `through`, which voids the retirement. A device that
/// skipped an envelope, or with a fault in its log, retires nothing. Nothing is written, so that a
/// departure that fails afterwards, and is tried again or given up, leaves the memory whole.
pub(crate) async fn retire_unsent<T: Transport, N: Fn() -> u64 + Sync>(
    rpc: &Rpc<'_, T, N>,
    conn: &mut SqliteConnection,
    replica: &Replica,
    credentials: &Credentials,
    caps: &Capabilities,
) -> Result<(), Error> {
    if !caps.blobs {
        return Ok(());
    }
    let library = credentials.library_id();
    let key = credentials.library().file_name_key();
    let mut tx = reading(conn).await?;
    let read = async {
        if !state::has_unsent(&mut tx).await? {
            return Ok((Vec::new(), HashSet::new()));
        }
        let rows: Vec<(Vec<u8>, i64)> = sqlx::query_as(
            "SELECT u.hash, u.through FROM main.fongo_client_unsent u
               JOIN main.fongo_client_state s ON s.library = u.library
              WHERE u.library = ? AND u.sent = 0 AND s.skipped IS NULL AND s.fault_kind IS NULL
              ORDER BY u.through, u.hash",
        )
        .bind(&library.0[..])
        .fetch_all(&mut *tx)
        .await?;
        if rows.is_empty() {
            return Ok((Vec::new(), HashSet::new()));
        }
        let rows = rows
            .into_iter()
            .map(|(hash, through)| {
                let hash = <[u8; 32]>::try_from(hash.as_slice())
                    .map_err(|_| state::corrupt("an unsent content is not 32 bytes"))?;
                Ok((ContentHash(hash), seq_of(through)?))
            })
            .collect::<Result<Vec<(ContentHash, u64)>, Error>>()?;
        let unclaimed: Vec<Vec<u8>> =
            sqlx::query_scalar("SELECT id FROM main.fongo_client_unclaimed WHERE library = ?")
                .bind(&library.0[..])
                .fetch_all(&mut *tx)
                .await?;
        let settling = replica.settling(&mut tx).await?;
        let mut spared: HashSet<Vec<u8>> = unclaimed.into_iter().collect();
        spared.extend(
            settling
                .claim
                .iter()
                .map(|f| key.blob_id(&f.hash).0.to_vec()),
        );
        let hashes: Vec<ContentHash> = rows.iter().map(|(hash, _)| *hash).collect();
        let referred = replica.refers(&mut tx, &hashes).await?;
        let waiting: HashSet<ContentHash> = if settling.pending && referred.contains(&true) {
            let outbox = replica.outbox(&mut tx, WAITING_READ).await?;
            named_by(&outbox.changes).iter().map(|f| f.hash).collect()
        } else {
            HashSet::new()
        };
        for (hash, referred) in hashes.iter().zip(referred) {
            if referred && !waiting.contains(hash) {
                spared.insert(key.blob_id(hash).0.to_vec());
            }
        }
        Ok::<_, Error>((rows, spared))
    }
    .await;
    tx.rollback().await?;
    let (rows, spared) = read?;
    let unsent: Vec<(u64, BlobId)> = rows
        .iter()
        .map(|(hash, through)| (*through, key.blob_id(hash)))
        .filter(|(_, id)| !spared.contains(&id.0[..]))
        .collect();
    for list in unsent.chunk_by(|a, b| a.0 == b.0) {
        for list in list.chunks(id_limit(caps)) {
            let ids: Vec<BlobId> = list.iter().map(|(_, id)| *id).collect();
            // A retirement of a file the server does not hold whole is ignored, so only those it
            // does are named.
            let body = post(
                rpc,
                credentials,
                Route::BlobsQuery(library),
                &BlobIds { ids },
            )
            .await?;
            let held: CompleteBlobs = json(&body, "a query's answer is not the documented JSON")?;
            let held: HashSet<BlobId> = held.complete.into_iter().collect();
            let ids: Vec<BlobId> = list
                .iter()
                .map(|(_, id)| *id)
                .filter(|id| held.contains(id))
                .collect();
            if ids.is_empty() {
                continue;
            }
            let through = list[0].0;
            let retire = RetireBlobs { through, ids };
            post(rpc, credentials, Route::BlobsRetire(library), &retire).await?;
        }
    }
    Ok(())
}

/// Keeps `hashes` as candidates to retire, due at once, unless the device has skipped an
/// envelope. A candidate kept already begins again: what a retirement sent before found, such as
/// a file since deleted and uploaded again, no longer stands.
pub(crate) async fn add_candidates(
    conn: &mut SqliteConnection,
    library: LibraryId,
    hashes: &[ContentHash],
    now: u64,
) -> Result<(), Error> {
    for hash in hashes {
        sqlx::query(
            "INSERT INTO main.fongo_client_retiring (library, hash, since)
             SELECT ?1, ?2, ?3 WHERE EXISTS (
                SELECT 1 FROM main.fongo_client_state WHERE library = ?1 AND skipped IS NULL)
             ON CONFLICT (library, hash)
             DO UPDATE SET sent_at = NULL, sent_through = NULL, added = added + 1",
        )
        .bind(&library.0[..])
        .bind(&hash.0[..])
        .bind(i64::try_from(now).unwrap_or(i64::MAX))
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// Keeps `files` as contents the state refers to, due to be asked about from `now`: each is kept
/// as last asked about a day before, so that the look, which takes the contents asked about
/// longest ago first, takes them in the order they came due. With `again`, one kept already is
/// asked about in the next upload run too, as one named anew may have been deleted while nothing
/// named it: one not due becomes due from `now`, and one due already keeps its place, a second
/// earlier, so that a look that read it meanwhile finds it changed. A content listed more than
/// once is kept once.
pub(crate) async fn add_named(
    conn: &mut SqliteConnection,
    library: LibraryId,
    files: &[FileRef],
    again: bool,
    now: u64,
) -> Result<(), Error> {
    let sql = if again {
        "INSERT INTO main.fongo_client_named (library, hash, size, checked_at) VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT (library, hash, size) DO UPDATE
            SET checked_at = CASE WHEN checked_at <= ?4 THEN checked_at - 1 ELSE ?4 END"
    } else {
        "INSERT OR IGNORE INTO main.fongo_client_named (library, hash, size, checked_at)
         VALUES (?1, ?2, ?3, ?4)"
    };
    let due = queue::at(now.saturating_sub(DAY));
    let mut seen = BTreeSet::new();
    for file in files {
        if !seen.insert(file.encode()) {
            continue;
        }
        sqlx::query(sql)
            .bind(&library.0[..])
            .bind(&file.hash.0[..])
            .bind(queue::size_of(file)?)
            .bind(due)
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}

/// Records that a file was named in the library, so that every position the device settles at is
/// reported from now on.
pub(crate) async fn record_file(
    conn: &mut SqliteConnection,
    library: LibraryId,
) -> Result<(), Error> {
    sqlx::query(
        "UPDATE main.fongo_client_state SET none_named = 0, unreported_since = NULL
          WHERE library = ? AND none_named = 1",
    )
    .bind(&library.0[..])
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Takes what an operation reports about the files: the contents the state stopped referring to,
/// as candidates to retire, no longer named, and no longer to upload where only the look at the
/// contents named queued them; the files a field fetched automatically names anew, to download;
/// and every content named anew, to look at.
pub(crate) async fn take(
    conn: &mut SqliteConnection,
    library: LibraryId,
    changes: &FileChanges,
    now: u64,
) -> Result<(), Error> {
    let named: Vec<FileRef> = changes
        .added
        .iter()
        .chain(&changes.automatic)
        .copied()
        .collect();
    // While the state still says whether any file was named before these.
    add_unsent(conn, library, &named).await?;
    if !(changes.dropped.is_empty() && named.is_empty()) {
        record_file(conn, library).await?;
    }
    add_candidates(conn, library, &changes.dropped, now).await?;
    for hash in &changes.dropped {
        for sql in [
            "DELETE FROM main.fongo_client_named WHERE library = ? AND hash = ?",
            "DELETE FROM main.fongo_client_uploads WHERE library = ? AND hash = ? AND heal = 1",
        ] {
            sqlx::query(sql)
                .bind(&library.0[..])
                .bind(&hash.0[..])
                .execute(&mut *conn)
                .await?;
        }
    }
    let automatic = &changes.automatic;
    queue::add(conn, Queue::Downloads, library, automatic, now, false).await?;
    add_named(conn, library, &named, true, now).await
}

/// Keeps `ids` to claim before the next settled report.
pub(crate) async fn add_unclaimed(
    conn: &mut SqliteConnection,
    library: LibraryId,
    ids: &[BlobId],
) -> Result<(), Error> {
    for id in ids {
        sqlx::query(
            "INSERT INTO main.fongo_client_unclaimed (library, id) VALUES (?, ?)
             ON CONFLICT (library, id) DO UPDATE SET added = added + 1",
        )
        .bind(&library.0[..])
        .bind(&id.0[..])
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// Takes from what an operation the application ran itself reports, such as
/// [`Replica::collect_reported`], [`Replica::purge_step`] or [`Replica::declare_same`], the
/// contents the state stopped referring to, as candidates to retire, the files it made a field
/// fetched automatically name ([`FileChanges::automatic`]), to download, and every content it
/// named anew ([`FileChanges::added`]), so that [`crate::upload`] makes sure the server holds it
/// if this device does. A sync takes them from its own operations. A content left out of
/// `dropped` is retired by this device only once a later [`crate::upload`] finds that the state no
/// longer refers to it, which is never unsafe: the file stays on the server until then. One left out of `automatic` is downloaded only once another operation reports it, or
/// on [`crate::fetch`]; one left out of `added` is looked at within a day of the last look.
///
/// It may run inside the caller's transaction, ideally the one of the operation it reports on.
/// The caller then begins it `BEGIN IMMEDIATE`, so that while another connection writes this
/// waits for the write lock: inside a deferred one that has read, its first write fails at once
/// with `SQLITE_BUSY`. `now` is the current unix time in seconds.
pub async fn note_files(
    conn: &mut SqliteConnection,
    library: LibraryId,
    changes: &FileChanges,
    now: u64,
) -> Result<(), Error> {
    if changes.dropped.is_empty() && changes.automatic.is_empty() && changes.added.is_empty() {
        return Ok(());
    }
    let mut tx = writing(conn).await?;
    state::ensure(&mut tx, library).await?;
    take(&mut tx, library, changes, now).await?;
    tx.commit().await?;
    Ok(())
}

/// Adds what a later operation did to the files to what earlier ones did, by net effect: a
/// content dropped and then referred to again is neither dropped nor, if it was referred to
/// before, added; one added and then dropped is dropped.
pub(crate) fn merge_files(into: &mut FileChanges, from: FileChanges) {
    let dropped: HashSet<ContentHash> = from.dropped.iter().copied().collect();
    let added: HashSet<ContentHash> = from.added.iter().map(|f| f.hash).collect();
    let before: HashSet<ContentHash> = into.dropped.iter().copied().collect();
    into.added.retain(|f| !dropped.contains(&f.hash));
    into.automatic.retain(|f| !dropped.contains(&f.hash));
    let mut fetched: BTreeSet<Vec<u8>> = into.automatic.iter().map(FileRef::encode).collect();
    for file in from.automatic {
        if fetched.insert(file.encode()) {
            into.automatic.push(file);
        }
    }
    into.automatic.sort_by_key(FileRef::encode);
    into.dropped.retain(|h| !added.contains(h));
    let mut known: BTreeSet<Vec<u8>> = into.added.iter().map(FileRef::encode).collect();
    for file in from.added {
        if !before.contains(&file.hash) && known.insert(file.encode()) {
            into.added.push(file);
        }
    }
    into.added.sort_by_key(FileRef::encode);
    for hash in from.dropped {
        if !into.dropped.contains(&hash) {
            into.dropped.push(hash);
        }
    }
    for value in from.not_references {
        if !into.not_references.contains(&value) {
            into.not_references.push(value);
        }
    }
}

/// Appends `envelope` claiming `ids`.
pub(crate) async fn append_claiming<T: Transport, N: Fn() -> u64 + Sync>(
    rpc: &Rpc<'_, T, N>,
    credentials: &Credentials,
    ids: &[BlobId],
    envelope: Vec<u8>,
) -> Result<u64, Error> {
    let body = ClaimingAppend {
        ids: ids.to_vec(),
        envelope,
    }
    .encode();
    let body = rpc
        .call(
            Method::Post,
            Route::BatchesClaiming(credentials.library_id()).path(),
            Body::Binary(body),
            Some(credentials.device()),
        )
        .await?;
    let appended: Appended = json(&body, "an append's answer is not the documented JSON")?;
    if appended.seq == 0 || i64::try_from(appended.seq).is_err() {
        return Err(Error::MalformedResponse(
            "an append's sequence number is out of range",
        ));
    }
    Ok(appended.seq)
}

/// Whether a claiming append was refused in one of the two ways the protocol lets the same
/// envelope go to the plain append, to be claimed before the next settled report: the library has
/// no room for a new record, or the route is not served, as it is not while the server does not
/// offer files. Any other refusal fails the sync.
pub(crate) fn refuses_the_claims(code: ErrorCode) -> bool {
    matches!(code, ErrorCode::LibraryFull | ErrorCode::NotFound)
}

async fn post<T: Transport, N: Fn() -> u64 + Sync, B: serde::Serialize>(
    rpc: &Rpc<'_, T, N>,
    credentials: &Credentials,
    route: Route,
    body: &B,
) -> Result<Vec<u8>, Error> {
    let body = serde_json::to_vec(body).map_err(|_| Error::MalformedResponse("unserialisable"))?;
    rpc.call(
        Method::Post,
        route.path(),
        Body::Json(body),
        Some(credentials.device()),
    )
    .await
}

/// What one read of the database says the device may report and retire.
struct Snapshot {
    /// The last envelope every envelope through which the state has dealt with.
    cursor: u64,
    sending: bool,
    /// An envelope of this device's lies in the log past `cursor`.
    past: bool,
    skipped: bool,
    settled_sent: u64,
    unclaimed: bool,
    pending: bool,
    claim: Vec<FileRef>,
    due: Vec<Due>,
    /// No file was ever named in the library, as far as the client recorded.
    none_named: bool,
    /// The day such a device first left a report out since its last, if it did.
    unreported_since: Option<i64>,
    /// The client keeps a record of some file of this library: a candidate, a content the state
    /// refers to, or one to upload or download.
    recorded: bool,
    /// A fault in the log is stored, or one was resolved since the sync began.
    fault: bool,
    /// SQLite's count of commits other connections made, to tell whether any came since.
    version: i64,
}

impl Snapshot {
    /// Whether a report judged from `before`, whose files were claimed since, holds of this too.
    fn still_settles(&self, before: &Snapshot) -> bool {
        !(self.sending || self.pending || self.unclaimed || self.fault)
            && self.version == before.version
            && self.cursor == before.cursor
            && self.claim == before.claim
    }
}

/// A candidate due, as the snapshot read it.
struct Due {
    hash: ContentHash,
    /// The state refers to it.
    referred: bool,
    /// A retirement of it was sent.
    sent: bool,
    /// How many times it was recorded: a write that acts on what the snapshot read applies only
    /// while this is unchanged.
    added: i64,
}

/// Compare on the same connection before and after a server request.
/// Commits on other connections change this value, our own writes do not.
pub(crate) async fn data_version(conn: &mut SqliteConnection) -> Result<i64, Error> {
    Ok(sqlx::query_scalar("PRAGMA main.data_version")
        .fetch_one(conn)
        .await?)
}

async fn snapshot(
    conn: &mut SqliteConnection,
    replica: &Replica,
    resets: i64,
    library: LibraryId,
    due: usize,
    now: u64,
) -> Result<Snapshot, Error> {
    let mut tx = reading(conn).await?;
    let read = async {
        let row = sqlx::query(
            "SELECT min(s.cursor, coalesce(s.anchor_seq, s.cursor)),
                    s.sending_envelope IS NOT NULL, s.skipped IS NOT NULL, s.settled_sent,
                    EXISTS (SELECT 1 FROM main.fongo_client_appended a
                             WHERE a.library = s.library
                               AND a.seq > min(s.cursor, coalesce(s.anchor_seq, s.cursor))),
                    EXISTS (SELECT 1 FROM main.fongo_client_unclaimed u WHERE u.library = s.library),
                    s.fault_kind IS NOT NULL OR s.resets != ?,
                    EXISTS (SELECT 1 FROM main.fongo_client_named n WHERE n.library = s.library)
                    OR EXISTS (SELECT 1 FROM main.fongo_client_retiring r WHERE r.library = s.library)
                    OR EXISTS (SELECT 1 FROM main.fongo_client_uploads u WHERE u.library = s.library)
                    OR EXISTS (SELECT 1 FROM main.fongo_client_downloads d WHERE d.library = s.library),
                    s.none_named, s.unreported_since
               FROM main.fongo_client_state s WHERE s.library = ?",
        )
        .bind(resets)
        .bind(&library.0[..])
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(Error::MovedMeanwhile)?;
        let version = data_version(&mut tx).await?;
        let settling = replica.settling(&mut tx).await?;
        // A future check came from a fast clock. Reconsider the candidate
        // under the same reference and cursor checks as any other due file.
        let cutoff = i64::try_from(now.saturating_sub(RESEND_SECS)).unwrap_or(i64::MAX);
        // Merge three disjoint index ranges. A single OR can scan every
        // candidate even when none is due. SQLite sorts NULLs first.
        let rows = sqlx::query(
            "SELECT hash, sent_through IS NOT NULL, added, sent_at
               FROM main.fongo_client_retiring INDEXED BY fongo_client_retiring_due
              WHERE library = ?1 AND sent_at IS NULL
              UNION ALL
             SELECT hash, sent_through IS NOT NULL, added, sent_at
               FROM main.fongo_client_retiring INDEXED BY fongo_client_retiring_due
              WHERE library = ?1 AND sent_at <= ?2
              UNION ALL
             SELECT hash, sent_through IS NOT NULL, added, sent_at
               FROM main.fongo_client_retiring INDEXED BY fongo_client_retiring_due
              WHERE library = ?1 AND sent_at > ?3
              ORDER BY sent_at, hash LIMIT ?4",
        )
        .bind(&library.0[..])
        .bind(cutoff)
        .bind(queue::at(now))
        .bind(i64::try_from(due).unwrap_or(i64::MAX))
        .fetch_all(&mut *tx)
        .await?;
        let mut hashes = Vec::with_capacity(rows.len());
        let mut due = Vec::with_capacity(rows.len());
        for r in &rows {
            let bytes: Vec<u8> = r.try_get(0)?;
            let hash = <[u8; 32]>::try_from(bytes.as_slice())
                .map_err(|_| state::corrupt("a candidate is not 32 bytes"))?;
            hashes.push(ContentHash(hash));
            due.push(Due {
                hash: ContentHash(hash),
                referred: false,
                sent: r.try_get(1)?,
                added: r.try_get(2)?,
            });
        }
        for (due, referred) in due.iter_mut().zip(replica.refers(&mut tx, &hashes).await?) {
            due.referred = referred;
        }
        Ok::<_, Error>(Snapshot {
            cursor: seq_of(row.try_get(0)?)?,
            sending: row.try_get(1)?,
            skipped: row.try_get(2)?,
            settled_sent: seq_of(row.try_get(3)?)?,
            past: row.try_get(4)?,
            unclaimed: row.try_get(5)?,
            fault: row.try_get(6)?,
            recorded: row.try_get(7)?,
            none_named: row.try_get(8)?,
            unreported_since: row.try_get(9)?,
            version,
            pending: settling.pending,
            claim: settling.claim,
            due,
        })
    }
    .await;
    tx.rollback().await?;
    read
}

/// Whether the server may need to hear that the device settled at the snapshot's cursor, which
/// is past the last position it acknowledged. The report's one use is to let the server delete a
/// retired file, so none is owed while no file was ever named in the library as far as this
/// device can tell; the log's growth, or the time since one was first left out, then makes it due.
async fn owes_a_report<A: Apply>(
    conn: &mut SqliteConnection,
    steps: &mut Steps<'_, A>,
    snap: &Snapshot,
    read_from: u64,
    now: u64,
) -> Result<bool, Error> {
    if snap.cursor <= snap.settled_sent {
        return Ok(false);
    }
    if !snap.none_named {
        return Ok(true);
    }
    let library = steps.library;
    if knows_of_a_file(conn, steps, snap, read_from).await? {
        // Kept before the report is sent, so that a lost one is owed still.
        write(conn, steps, async |tx: &mut SqliteConnection| {
            record_file(tx, library).await
        })
        .await?;
        return Ok(true);
    }
    if snap.cursor - snap.settled_sent >= UNREPORTED {
        return Ok(true);
    }
    let (today, since) = (queue::at(now / DAY), snap.unreported_since);
    // A day to come was read from a fast clock: counted from today instead.
    if let Some(since) = since.filter(|since| (1..=today).contains(since)) {
        return Ok(today - since >= UNREPORTED_DAYS);
    }
    write(conn, steps, async |tx: &mut SqliteConnection| {
        sqlx::query(
            "UPDATE main.fongo_client_state SET unreported_since = ?
              WHERE library = ? AND none_named = 1",
        )
        .bind(today)
        .bind(&library.0[..])
        .execute(&mut *tx)
        .await?;
        Ok(())
    })
    .await?;
    Ok(false)
}

/// Whether a file is in this device's state, its queues or its candidates, for one no envelope or
/// operation of a sync recorded. A device that skipped an envelope cannot tell, and counts as
/// knowing of one. `read_from` is the cursor the sync began at: the state is looked through only
/// when the sync moved past it, so that an idle sync costs no more.
async fn knows_of_a_file<A: Apply>(
    conn: &mut SqliteConnection,
    steps: &Steps<'_, A>,
    snap: &Snapshot,
    read_from: u64,
) -> Result<bool, Error> {
    if snap.recorded || snap.skipped || !snap.claim.is_empty() {
        return Ok(true);
    }
    if snap.cursor <= read_from {
        return Ok(false);
    }
    let (at_most, looks) = FILES_LOOK;
    let mut from = None;
    for _ in 0..looks {
        let page = steps.replica.files(conn, from.as_ref(), at_most).await?;
        if !page.files.is_empty() {
            return Ok(true);
        }
        from = page.next;
        if from.is_none() {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Runs `write` in a write transaction of the sync's.
async fn write<A: Apply, F>(
    conn: &mut SqliteConnection,
    steps: &mut Steps<'_, A>,
    write: F,
) -> Result<(), Error>
where
    F: AsyncFnOnce(&mut SqliteConnection) -> Result<(), Error>,
{
    let (mut tx, began) = steps.begin(conn).await?;
    if let Err(error) = write(&mut tx).await {
        return Err(abandon(tx, error).await);
    }
    tx.commit().await?;
    steps.committed(began);
    Ok(())
}

/// Turns a server's refusal into `Ok(None)`, noting it in the report; a temporary limit ends the
/// phase, as a lost answer does.
fn refused<V>(result: Result<V, Error>, report: &mut FilesReport) -> Result<Option<V>, Error> {
    match result {
        Ok(v) => Ok(Some(v)),
        Err(Error::Server { code, .. }) if code != ErrorCode::RateLimited => {
            report.refused = Some(code);
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

/// After the outbox is sent: notes whether the server offers files, and where it does, claims
/// the ids appended without their claims, reports the position the device settled at, where
/// [`owes_a_report`] says so, and retires the candidates its state does not refer to. `read_from`
/// is the cursor the sync began at.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn settle_and_retire<T: Transport, N: Fn() -> u64 + Sync, A: Apply>(
    rpc: &Rpc<'_, T, N>,
    conn: &mut SqliteConnection,
    steps: &mut Steps<'_, A>,
    credentials: &Credentials,
    caps: &Capabilities,
    read_from: u64,
    now: u64,
    report: &mut FilesReport,
) -> Result<(), Error> {
    let library = credentials.library_id();
    let seen: Option<i64> =
        sqlx::query_scalar("SELECT blobs_seen FROM main.fongo_client_state WHERE library = ?")
            .bind(&library.0[..])
            .fetch_optional(&mut *conn)
            .await?
            .ok_or(Error::MovedMeanwhile)?;
    let offered = i64::from(caps.blobs);
    // A server never seen offering files needs no record that it does not.
    if seen != Some(offered) && (caps.blobs || seen.is_some()) {
        write(conn, steps, async |tx: &mut SqliteConnection| {
            // A server that begins to offer files again voids every retirement through its head.
            if offered == 1 && seen == Some(0) {
                sqlx::query(
                    "UPDATE main.fongo_client_retiring SET sent_at = NULL WHERE library = ?",
                )
                .bind(&library.0[..])
                .execute(&mut *tx)
                .await?;
            }
            sqlx::query("UPDATE main.fongo_client_state SET blobs_seen = ? WHERE library = ?")
                .bind(offered)
                .bind(&library.0[..])
                .execute(&mut *tx)
                .await?;
            Ok(())
        })
        .await?;
    }
    if !caps.blobs {
        return Ok(());
    }
    // Existing layout-seven databases also need the index. Build it
    // before the read snapshot, only on servers offering file support.
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS main.fongo_client_retiring_due
            ON fongo_client_retiring (library, sent_at, hash)",
    )
    .execute(&mut *conn)
    .await?;
    let max = id_limit(caps);
    let claimed = claim_unclaimed(rpc, conn, steps, credentials, max, report).await?;
    let resets = steps.resets;
    steps.turned = false;
    let snap = snapshot(conn, steps.replica, resets, library, max * DUE_LISTS, now).await?;
    report.skipped = snap.skipped;
    let quiet = !snap.sending && !snap.pending && !snap.fault;
    if quiet && !snap.skipped && !snap.past && snap.cursor > 0 && !snap.due.is_empty() {
        retire(rpc, conn, steps, credentials, max, &snap, now, report).await?;
    }
    if claimed
        && quiet
        && !snap.unclaimed
        && owes_a_report(conn, steps, &snap, read_from, now).await?
    {
        settle(rpc, conn, steps, credentials, max, &snap, now, report).await?;
    }
    Ok(())
}

/// Whether the database is as the snapshot read it, as far as a request about to go depends on
/// it: with `any`, no other connection has committed since; otherwise no fault was stored or
/// resolved, and the database did not move out of the library, since.
async fn unchanged(
    conn: &mut SqliteConnection,
    library: LibraryId,
    resets: i64,
    snap: &Snapshot,
    any: bool,
) -> Result<bool, Error> {
    if any {
        return Ok(data_version(conn).await? == snap.version);
    }
    let fault: Option<bool> = sqlx::query_scalar(
        "SELECT fault_kind IS NOT NULL OR resets != ? FROM main.fongo_client_state WHERE library = ?",
    )
    .bind(resets)
    .bind(&library.0[..])
    .fetch_optional(&mut *conn)
    .await?;
    Ok(fault == Some(false))
}

/// Claims every id appended without its claim, forgetting each list once claimed. Returns
/// whether all were.
async fn claim_unclaimed<T: Transport, N: Fn() -> u64 + Sync, A: Apply>(
    rpc: &Rpc<'_, T, N>,
    conn: &mut SqliteConnection,
    steps: &mut Steps<'_, A>,
    credentials: &Credentials,
    max: usize,
    report: &mut FilesReport,
) -> Result<bool, Error> {
    let library = credentials.library_id();
    loop {
        // An id is recorded before its plain append is sent, so while an envelope is recorded as
        // being sent its append may not have landed yet, and a claim now would be recorded below
        // it. The rows and that record are read in one transaction.
        let mut tx = reading(conn).await?;
        let read = async {
            let sending: bool = sqlx::query_scalar(
                "SELECT sending_envelope IS NOT NULL FROM main.fongo_client_state WHERE library = ?",
            )
            .bind(&library.0[..])
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(Error::MovedMeanwhile)?;
            let rows: Vec<(Vec<u8>, i64)> = sqlx::query_as(
                "SELECT id, added FROM main.fongo_client_unclaimed WHERE library = ? ORDER BY id LIMIT ?",
            )
            .bind(&library.0[..])
            .bind(i64::try_from(max).unwrap_or(i64::MAX))
            .fetch_all(&mut *tx)
            .await?;
            Ok::<_, Error>((sending, rows))
        }
        .await;
        tx.rollback().await?;
        let (sending, rows) = read?;
        if rows.is_empty() {
            return Ok(true);
        }
        if sending {
            return Ok(false);
        }
        let bytes: Vec<u8> = rows.iter().flat_map(|(id, _)| id.clone()).collect();
        let ids = state::ids_of(Some(bytes))?.unwrap_or_default();
        let added: Vec<i64> = rows.iter().map(|(_, added)| *added).collect();
        let claimed = post(
            rpc,
            credentials,
            Route::BlobsClaim(library),
            &BlobIds { ids: ids.clone() },
        )
        .await;
        let Some(body) = refused(claimed, report)? else {
            return Ok(false);
        };
        let _: MissingBlobs = json(&body, "a claim's answer is not the documented JSON")?;
        report.claimed += ids.len();
        // An id recorded again since it was read may name an envelope appended after the claim.
        write(conn, steps, async |tx: &mut SqliteConnection| {
            for (id, added) in ids.iter().zip(&added) {
                sqlx::query(
                    "DELETE FROM main.fongo_client_unclaimed WHERE library = ? AND id = ? AND added = ?",
                )
                .bind(&library.0[..])
                .bind(&id.0[..])
                .bind(added)
                .execute(&mut *tx)
                .await?;
            }
            Ok(())
        })
        .await?;
    }
}

/// Keep each file with the request that claims its content. Several
/// sizes can share a hash, and every size needs its own upload row.
#[derive(Default)]
struct ClaimList {
    ids: Vec<BlobId>,
    files: Vec<(usize, FileRef)>,
}

fn claim_lists(
    files: &[FileRef],
    max: usize,
    mut id_of: impl FnMut(&FileRef) -> BlobId,
) -> Vec<ClaimList> {
    let mut lists = Vec::new();
    let mut positions = HashMap::new();
    for file in files {
        let id = id_of(file);
        let (page, index) = *positions.entry(id).or_insert_with(|| {
            if lists
                .last()
                .is_none_or(|list: &ClaimList| list.ids.len() == max)
            {
                lists.push(ClaimList::default());
            }
            let page = lists.len() - 1;
            let ids = &mut lists[page].ids;
            ids.push(id);
            (page, ids.len() - 1)
        });
        lists[page].files.push((index, *file));
    }
    lists
}

impl ClaimList {
    fn uploads(self, answer: MissingBlobs) -> Vec<FileRef> {
        let missing: HashSet<_> = answer.missing.into_iter().collect();
        self.files
            .into_iter()
            .filter_map(|(i, file)| missing.contains(&self.ids[i]).then_some(file))
            .collect()
    }
}

/// Claims what rows held back and values kept as the device's own name, queueing for upload those
/// the server answers missing, and then reports the snapshot's cursor as settled.
#[allow(clippy::too_many_arguments)]
async fn settle<T: Transport, N: Fn() -> u64 + Sync, A: Apply>(
    rpc: &Rpc<'_, T, N>,
    conn: &mut SqliteConnection,
    steps: &mut Steps<'_, A>,
    credentials: &Credentials,
    max: usize,
    snap: &Snapshot,
    now: u64,
    report: &mut FilesReport,
) -> Result<(), Error> {
    let library = credentials.library_id();
    let key = credentials.library().file_name_key();
    for list in claim_lists(&snap.claim, max, |file| key.blob_id(&file.hash)) {
        let claimed = post(
            rpc,
            credentials,
            Route::BlobsClaim(library),
            &BlobIds {
                ids: list.ids.clone(),
            },
        )
        .await;
        let Some(body) = refused(claimed, report)? else {
            return Ok(());
        };
        let answer: MissingBlobs = json(&body, "a claim's answer is not the documented JSON")?;
        report.claimed += list.ids.len();
        let upload = list.uploads(answer);
        if !upload.is_empty() {
            write(conn, steps, async |tx: &mut SqliteConnection| {
                queue::add(tx, Queue::Uploads, library, &upload, now, false).await
            })
            .await?;
        }
    }
    // The report asserts that nothing is unsent now: a write, apply or fault on another
    // connection since the snapshot leaves it to the next sync.
    if !unchanged(conn, library, steps.resets, snap, true).await? {
        return Ok(());
    }
    // So does what the application did on this one, in a turn given since.
    if steps.turned {
        let again = snapshot(conn, steps.replica, steps.resets, library, 0, now).await?;
        if !again.still_settles(snap) {
            return Ok(());
        }
    }
    let seq = snap.cursor;
    let sent = post(rpc, credentials, Route::Settled(library), &Settled { seq }).await;
    if refused(sent, report)?.is_none() {
        return Ok(());
    }
    report.settled = Some(seq);
    let exact = !snap.past && !snap.skipped;
    write(conn, steps, async |tx: &mut SqliteConnection| {
        sqlx::query(
            "UPDATE main.fongo_client_state
                SET settled_sent = max(settled_sent, ?1), unreported_since = NULL,
                    exact_at = CASE WHEN ?2 THEN max(exact_at, ?1) ELSE exact_at END
              WHERE library = ?3",
        )
        .bind(as_i64(seq)?)
        .bind(exact)
        .bind(&library.0[..])
        .execute(&mut *tx)
        .await?;
        Ok(())
    })
    .await
}

/// Forgets the due candidates the snapshot's state refers to that are kept as named, and looks at
/// the others it refers to again a day later, asks the server which of the rest
/// it holds complete, and retires those through the snapshot's cursor. A candidate retired
/// before that the server no longer holds complete is forgotten; one never complete is kept, to
/// look at again a day later.
#[allow(clippy::too_many_arguments)]
async fn retire<T: Transport, N: Fn() -> u64 + Sync, A: Apply>(
    rpc: &Rpc<'_, T, N>,
    conn: &mut SqliteConnection,
    steps: &mut Steps<'_, A>,
    credentials: &Credentials,
    max: usize,
    snap: &Snapshot,
    now: u64,
    report: &mut FilesReport,
) -> Result<(), Error> {
    let library = credentials.library_id();
    let key = credentials.library().file_name_key();
    let referred: Vec<&Due> = snap.due.iter().filter(|d| d.referred).collect();
    let rest: Vec<&Due> = snap.due.iter().filter(|d| !d.referred).collect();
    let mut retired = Vec::new();
    let mut checked = Vec::new();
    let mut gone = Vec::new();
    // A failure partway is returned once what was done before it is recorded.
    let mut stopped = None;
    for list in rest.chunks(max) {
        let ids: Vec<BlobId> = list.iter().map(|d| key.blob_id(&d.hash)).collect();
        let asked = post(
            rpc,
            credentials,
            Route::BlobsQuery(library),
            &BlobIds { ids: ids.clone() },
        )
        .await;
        let body = match refused(asked, report) {
            Ok(Some(body)) => body,
            Ok(None) => break,
            Err(error) => {
                stopped = Some(error);
                break;
            }
        };
        let complete: CompleteBlobs = json(&body, "a query's answer is not the documented JSON")?;
        let complete: HashSet<BlobId> = complete.complete.into_iter().collect();
        let mut to_retire = Vec::new();
        for (&due, id) in list.iter().zip(&ids) {
            if complete.contains(id) {
                to_retire.push((due, *id));
            } else if due.sent {
                gone.push(due);
            } else {
                checked.push(due);
            }
        }
        if to_retire.is_empty() {
            continue;
        }
        if !unchanged(conn, library, steps.resets, snap, false).await? {
            break;
        }
        let retire = RetireBlobs {
            through: snap.cursor,
            ids: to_retire.iter().map(|(_, id)| *id).collect(),
        };
        let sent = post(rpc, credentials, Route::BlobsRetire(library), &retire).await;
        match refused(sent, report) {
            Ok(Some(_)) => {}
            Ok(None) => break,
            Err(error) => {
                stopped = Some(error);
                break;
            }
        }
        report.retired += to_retire.len();
        retired.extend(to_retire.into_iter().map(|(d, _)| d));
    }
    let through = as_i64(snap.cursor)?;
    let at = i64::try_from(now).unwrap_or(i64::MAX);
    // A candidate recorded again since the snapshot is due again, whatever was found here.
    write(conn, steps, async |tx: &mut SqliteConnection| {
        // The changes through an earlier position may refer to a candidate forgotten below.
        sqlx::query(
            "UPDATE main.fongo_client_state SET exact_at = max(exact_at, ?) WHERE library = ?",
        )
        .bind(through)
        .bind(&library.0[..])
        .execute(&mut *tx)
        .await?;
        let handled: Vec<ContentHash> = retired.iter().chain(&gone).map(|due| due.hash).collect();
        drop_unsent(tx, library, &handled).await?;
        for due in &gone {
            sqlx::query(
                "DELETE FROM main.fongo_client_retiring WHERE library = ? AND hash = ? AND added = ?",
            )
            .bind(&library.0[..])
            .bind(&due.hash.0[..])
            .bind(due.added)
            .execute(&mut *tx)
            .await?;
        }
        for due in &referred {
            let forgotten = sqlx::query(
                "DELETE FROM main.fongo_client_retiring WHERE library = ?1 AND hash = ?2 AND added = ?3
                    AND EXISTS (SELECT 1 FROM main.fongo_client_named
                                 WHERE library = ?1 AND hash = ?2)",
            )
            .bind(&library.0[..])
            .bind(&due.hash.0[..])
            .bind(due.added)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            // Kept as named nowhere, as where a report that it was given up came after it was
            // named anew: forgotten, nothing would tell that the log may name it.
            if forgotten == 0 {
                checked.push(due);
            }
        }
        for (due, through) in retired
            .iter()
            .map(|d| (d, Some(through)))
            .chain(checked.iter().map(|d| (d, None)))
        {
            sqlx::query(
                "UPDATE main.fongo_client_retiring SET sent_at = ?, sent_through = coalesce(?, sent_through)
                  WHERE library = ? AND hash = ? AND added = ?",
            )
            .bind(at)
            .bind(through)
            .bind(&library.0[..])
            .bind(&due.hash.0[..])
            .bind(due.added)
            .execute(&mut *tx)
            .await?;
        }
        Ok(())
    })
    .await?;
    stopped.map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Another handle on the database may have ended the envelope this one was sending and recorded
    /// the next. What the next names is then left on its way, however the first ended.
    #[tokio::test]
    async fn an_envelope_that_ended_leaves_what_the_one_recorded_since_names_on_its_way() {
        use sqlx::Connection;
        let mut conn = SqliteConnection::connect(":memory:").await.unwrap();
        let library = LibraryId([1; 16]);
        state::ensure(&mut conn, library).await.unwrap();
        sqlx::query(state::UNSENT).execute(&mut conn).await.unwrap();
        let next = state::Sending {
            through: 2,
            envelope: b"next".to_vec(),
            after: None,
            claims: None,
        };
        state::record_sending(&mut conn, library, &next)
            .await
            .unwrap();
        sqlx::query("INSERT INTO fongo_client_unsent VALUES (?, x'aa', 1, 1)")
            .bind(&library.0[..])
            .execute(&mut conn)
            .await
            .unwrap();
        let sent = "SELECT sent FROM fongo_client_unsent";
        for landed in [false, true] {
            if landed {
                sending_landed(&mut conn, library, b"first", true)
                    .await
                    .unwrap();
            } else {
                sending_refused(&mut conn, library, b"first").await.unwrap();
            }
            let now: Option<i64> = sqlx::query_scalar(sent)
                .fetch_optional(&mut conn)
                .await
                .unwrap();
            assert_eq!(now, Some(1), "landed: {landed}");
        }
        sending_landed(&mut conn, library, b"next", true)
            .await
            .unwrap();
        let left: Option<i64> = sqlx::query_scalar(sent)
            .fetch_optional(&mut conn)
            .await
            .unwrap();
        assert_eq!(left, None);
    }

    #[test]
    fn claim_answers_only_queue_their_own_files_including_all_sizes() {
        let a = FileRef::of(b"a");
        let b = FileRef::of(b"b");
        let c = FileRef::of(b"c");
        let other = FileRef { size: 2, ..a };
        let id = |f: FileRef| BlobId(f.hash.0);
        let mut lists = claim_lists(&[a, b, c, other], 2, |f| id(*f)).into_iter();
        let first = lists.next().unwrap();
        let second = lists.next().unwrap();
        assert!(lists.next().is_none());
        assert_eq!(first.ids, [id(a), id(b)]);
        assert_eq!(second.ids, [id(c)]);
        assert_eq!(
            first.uploads(MissingBlobs {
                missing: vec![id(c), id(a), id(a)]
            }),
            [a, other]
        );
        assert!(
            second
                .uploads(MissingBlobs {
                    missing: vec![id(b)]
                })
                .is_empty()
        );
    }
}
