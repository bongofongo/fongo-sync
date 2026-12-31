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
//!   device next reports that it has settled: at the end of that sync, or in a later one as soon
//!   as its pull ends, before anything is sent ([`claim_early`]): the server no longer waits for a
//!   device that settled before the append, and whatever the device sends next may fail each time.
//! - A database rebuilt meanwhile has no record of the envelope, which may land after those claims,
//!   and after the device settled past a retirement of a file it names. So the files an envelope of
//!   this device's names that the database does not know of are kept to claim in the transaction
//!   that moves the cursor past it ([`keep_unrecorded`]), every one, as an edit not sent yet may be
//!   all that replaces its value. They are claimed as the others are, and where the server has no
//!   room for a list, each by itself ([`claim_alone`]). Only one the server has no record of,
//!   neither the file nor an upload of it, and no room for one, is forgotten unclaimed, where a
//!   state with nothing unsent does not refer to it.
//! - Every operation of a sync that merges reports the contents its state stopped referring to,
//!   which are kept as candidates in the transaction of that operation. An envelope refused or
//!   stepped past is recorded as skipped in the transaction that moves the cursor past it; from
//!   then on the device records and retires nothing, until it joins afresh.
//! - The settled report and the retirements are judged from one read of the database: the cursor,
//!   whether an envelope is being sent or one of this device's lies in the log past the cursor,
//!   whether anything is pending and which files rows held back name
//!   ([`Replica::settling`]), and which candidates the state refers to
//!   ([`Replica::refers`]). The retirements go before anything else is written. While an envelope
//!   is recorded as being sent, a file it names is claimed only where an envelope known to be in
//!   the log names it too ([`READ`]), and stays to claim then, since the plain append of the one
//!   being sent may not have landed. A stored or resolved fault in the log stops every request of
//!   this phase.
//! - A settled report only ever lets the server delete a file, so a device leaves it out while
//!   nothing it read or holds ever named one in the library ([`owes_a_report`]), and reports only
//!   once the log has grown by [`UNREPORTED`] since it last did, or [`UNREPORTED_DAYS`] after it
//!   first left a report out since. That none was named is recorded
//!   with the row, and the transaction that takes in the first file, or moves the cursor past an
//!   envelope naming it, ends it for good: from then on a report is owed whenever the cursor is
//!   past the last one the server acknowledged, however many were lost in between.
//! - A content this device's own write names anew is kept in `fongo_client_unsent` until an
//!   envelope naming it is in the log, since until then no other device can know of the file it may
//!   have uploaded. Given up while the device stays, it is a candidate like any other. What is left
//!   there when a device removes itself is retired by nobody, since the record cannot rule out that
//!   a log restored to an earlier position comes to name the file at one it judged: the file stays
//!   on the server until the server has a grace period of its own for such files. The memory is
//!   this device's own, so the others still report now and then in a library they know of no file
//!   in: the server waits for each of them before it deletes a file.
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
use crate::state::{self, READ, as_i64, seq_of};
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
/// device kept as its own and gave up, which no envelope named: waiting keeps such a file longer,
/// and never deletes one too early. What a device remembers of its own files ([`add_unsent`]) cannot
/// stand in for this, as these are another device's.
const UNREPORTED: u64 = 100;
/// Days after such a device first left a report out until it reports however little the log grew,
/// so that a library nobody writes to does not keep such a file for good.
const UNREPORTED_DAYS: i64 = 7;
/// Values and rows held back that one look for a file in the state reads at a time, and how many
/// times it reads on past values that only look like references before it takes one for a file.
const FILES_LOOK: (usize, usize) = (16, 4);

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
/// may name a file. Another envelope recorded since stays, with what it names. Returns whether it was
/// recorded: only then are its changes the outbox's through the position it covers.
pub(crate) async fn sending_landed(
    conn: &mut SqliteConnection,
    library: LibraryId,
    envelope: &[u8],
    may_name_a_file: bool,
) -> Result<bool, Error> {
    let cleared = state::clear_sending(conn, library, envelope).await?;
    if !cleared || !may_name_a_file || !state::has_unsent(conn).await? {
        return Ok(cleared);
    }
    sqlx::query("DELETE FROM main.fongo_client_unsent WHERE library = ? AND sent = 1")
        .bind(&library.0[..])
        .execute(&mut *conn)
        .await?;
    Ok(cleared)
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
    keep_to_claim(conn, library, ids, 0, 1).await
}

/// Keeps `ids` to claim: each counted from `first` where it was not kept, and `step` more where it
/// was. A count begins at `first` and a random part below [`READ`], so that a claim answered late
/// does not take a row kept since another sync claimed and forgot the one it read for that one.
/// The part leaves half the range below [`READ`] to count up in.
async fn keep_to_claim(
    conn: &mut SqliteConnection,
    library: LibraryId,
    ids: &[BlobId],
    first: i64,
    step: i64,
) -> Result<(), Error> {
    for id in ids {
        sqlx::query(
            "INSERT INTO main.fongo_client_unclaimed (library, id, added)
             VALUES (?1, ?2, ?3 + abs(random() % ?5))
             ON CONFLICT (library, id) DO UPDATE SET added = added + ?4",
        )
        .bind(&library.0[..])
        .bind(&id.0[..])
        .bind(first)
        .bind(step)
        .bind(READ / 2)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// Counts the files kept to claim as named by an envelope in the log, in the transaction that
/// records that the one being sent landed: there is one at a time, so every other they were kept for
/// landed before it, or was refused, for which a claim does no harm. Where another sync recorded that
/// first, the next envelope may be being sent already: its files are claimed early then, and stay
/// kept to claim until it has landed ([`claim_unclaimed`]). From then on they are claimed
/// though the next envelope names them too and never goes through.
pub(crate) async fn unclaimed_landed(
    conn: &mut SqliteConnection,
    library: LibraryId,
) -> Result<(), Error> {
    sqlx::query(
        "UPDATE main.fongo_client_unclaimed SET added = added + ?1
          WHERE library = ?2 AND added < ?1",
    )
    .bind(READ)
    .bind(&library.0[..])
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// A content an envelope of this device's names that the database does not know of.
pub(crate) struct Unrecorded {
    /// Where the envelope lies in the log.
    seq: u64,
    id: BlobId,
}

/// The contents `changes`, those of the envelope at `seq`, name in any field, once each.
pub(crate) fn unrecorded(
    credentials: &Credentials,
    changes: &[Change],
    seq: u64,
) -> Vec<Unrecorded> {
    let key = credentials.library().file_name_key();
    let mut seen = HashSet::new();
    named_by(changes)
        .iter()
        .filter(|file| seen.insert(file.hash))
        .map(|file| Unrecorded {
            seq,
            id: key.blob_id(&file.hash),
        })
        .collect()
}

/// Keeps the ids of `files` to claim, in the transaction that is about to move the cursor past the
/// envelopes naming them. But not of an envelope another sync moved it past already, which knew the
/// envelope or did this.
pub(crate) async fn keep_unrecorded(
    conn: &mut SqliteConnection,
    library: LibraryId,
    files: &[Unrecorded],
) -> Result<(), Error> {
    if files.is_empty() {
        return Ok(());
    }
    let (position, cursor) = state::stored_position(conn, library).await?;
    // What this build read, short of the cursor where an earlier build moved it, which claims
    // nothing.
    let read = position.map_or(0, |at| at.min(cursor));
    let ids: BTreeSet<BlobId> = files
        .iter()
        .filter(|file| file.seq > read)
        .map(|file| file.id)
        .collect();
    keep_to_claim(conn, library, &Vec::from_iter(ids), READ, READ).await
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
    let mut claimed = claim_unclaimed(rpc, conn, steps, credentials, max, report).await;
    if claimed.is_ok() {
        // Some refused before anything was sent may be replaced only by what was.
        claimed = claim_alone(rpc, conn, steps, credentials, report).await;
    }
    // A claim that failed, as under a rate limit, keeps no file from being retired: that is what
    // makes room for the ones a full library refuses.
    let failed = claimed.err().map(of_a_request).transpose()?;
    let resets = *steps.resets;
    steps.turned = false;
    let snap = snapshot(conn, steps.replica, resets, library, max * DUE_LISTS, now).await?;
    report.skipped = snap.skipped;
    let quiet = !snap.sending && !snap.pending && !snap.fault;
    if quiet && !snap.skipped && !snap.past && snap.cursor > 0 && !snap.due.is_empty() {
        retire(rpc, conn, steps, credentials, max, &snap, now, report).await?;
    }
    if let Some(error) = failed {
        return Err(error);
    }
    if quiet && !snap.unclaimed && owes_a_report(conn, steps, &snap, read_from, now).await? {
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

/// Claims the files kept to claim for envelopes in the log, sent plainly before this sync or read by
/// its pull, as soon as the pull has ended: the server may be waiting for nothing else before it
/// deletes one, and what the sync does next may fail each time. A request that fails or is refused
/// leaves its files kept to claim, for the end of this sync or the next one, and does not fail this
/// one.
pub(crate) async fn claim_early<T: Transport, N: Fn() -> u64 + Sync, A: Apply>(
    rpc: &Rpc<'_, T, N>,
    conn: &mut SqliteConnection,
    steps: &mut Steps<'_, A>,
    credentials: &Credentials,
    caps: &Capabilities,
    report: &mut FilesReport,
) -> Result<(), Error> {
    let max = id_limit(caps);
    let claimed = claim_unclaimed(rpc, conn, steps, credentials, max, report).await;
    unless_failed(claimed)?;
    unless_failed(claim_alone(rpc, conn, steps, credentials, report).await)
}

/// Passes over the failure of a request about files that a later one makes again.
fn unless_failed(result: Result<(), Error>) -> Result<(), Error> {
    result.or_else(|error| of_a_request(error).map(|_| ()))
}

/// The failure of a request about files, which leaves the device as it was; any other error is
/// returned as one.
fn of_a_request(error: Error) -> Result<Error, Error> {
    match error {
        Error::Transport(_)
        | Error::Server { .. }
        | Error::ClockSkew
        | Error::MalformedResponse(_) => Ok(error),
        error => Err(error),
    }
}

/// Most files [`claim_alone`] claims at once: a device rebuilt from a long log may have many, and the
/// rest wait for the next look, the device not settling until then.
const CLAIMED_ALONE: usize = 64;

/// Claims by itself each of the files kept to claim that this sync found absent
/// ([`Steps::absent_claims`]). The server refuses a list whole over one id it has no record of and
/// no room for, but it has a record of each upload under way, which it does not hold complete
/// either: once that ends, it may be waiting for nothing but this claim before it deletes the file.
/// Where nothing was refused for want of room, there is none, and this asks nothing.
///
/// One the server refuses for room even so has no record there. It is forgotten if the state does
/// not refer to it, where nothing is unsent. The envelopes that named it are among the changes the
/// state is of, all of them in the log, so a later change replaced each value that named it, and no
/// change added to them brings it back: only one that names the file anew, which carries its own
/// claim. The server would refuse such a file, one it deleted long ago for example, for good, and
/// the device would never settle again. One it has a record of is claimed though it was replaced:
/// another device may have copied the reference before it was, and not have sent that yet.
///
/// One the state refers to stays to be claimed, and so does one whose answer does not come, or says
/// anything else. They are taken in no order, so that none is always behind as many that the server
/// has no room for, and in one sync each only once, unless it may be forgotten.
async fn claim_alone<T: Transport, N: Fn() -> u64 + Sync, A: Apply>(
    rpc: &Rpc<'_, T, N>,
    conn: &mut SqliteConnection,
    steps: &mut Steps<'_, A>,
    credentials: &Credentials,
    report: &mut FilesReport,
) -> Result<(), Error> {
    if steps.absent_claims.is_empty() {
        return Ok(());
    }
    let library = credentials.library_id();
    let mut tx = reading(conn).await?;
    let read = async {
        // One an envelope being sent may name is claimed again once that has landed.
        let sending = state::sending(&mut tx, library).await?;
        let kept: Vec<(Vec<u8>, i64)> = sqlx::query_as(
            "SELECT id, added FROM main.fongo_client_unclaimed WHERE library = ? ORDER BY random()",
        )
        .bind(&library.0[..])
        .fetch_all(&mut *tx)
        .await?;
        let replaced = replaced(&mut tx, steps, credentials).await?;
        Ok::<_, Error>((sending, kept, HashMap::<BlobId, i64>::from_iter(replaced)))
    }
    .await;
    tx.rollback().await?;
    let (sending, kept, replaced) = read?;
    let bytes: Vec<u8> = kept.iter().flat_map(|(id, _)| id.clone()).collect();
    let ids = state::ids_of(Some(bytes))?.unwrap_or_default();
    let due: Vec<(BlobId, i64)> = ids
        .into_iter()
        .zip(kept.iter().map(|(_, added)| *added))
        .filter(|(id, _)| steps.absent_claims.contains(id))
        .filter(|(id, _)| replaced.contains_key(id) || !steps.alone_claims.contains(id))
        .take(CLAIMED_ALONE)
        .collect();
    let mut done = Vec::new();
    let mut failed = Ok(());
    for (id, added) in due {
        match claim_list(rpc, credentials, &[id], report).await {
            Ok(true) => {
                steps.absent_claims.remove(&id);
                if !sending {
                    done.push((id, added));
                }
            }
            Ok(false) if report.refused != Some(ErrorCode::LibraryFull) => break,
            Ok(false) => {
                steps.alone_claims.insert(id);
                if replaced.contains_key(&id) {
                    done.push((id, added));
                }
            }
            Err(error) => {
                failed = Err(error);
                break;
            }
        }
    }
    if !done.is_empty() {
        // One kept again since is of an envelope the state read here may not have held.
        write(conn, steps, async |tx: &mut SqliteConnection| {
            for (id, added) in &done {
                forget_unclaimed(tx, library, id, *added).await?;
            }
            Ok(())
        })
        .await?;
    }
    failed
}

/// The ids [`claim_alone`] may forget, each with its count, from one read of the database. The
/// table has no content to look for in the state, but each content an envelope named is kept as
/// named or as a candidate to retire, unless the device skipped an envelope: an id of neither is
/// left to claim.
async fn replaced<A: Apply>(
    conn: &mut SqliteConnection,
    steps: &Steps<'_, A>,
    credentials: &Credentials,
) -> Result<Vec<(BlobId, i64)>, Error> {
    let library = credentials.library_id();
    let replica = steps.replica;
    let rows: Vec<(Vec<u8>, i64)> = sqlx::query_as(
        "SELECT id, added FROM main.fongo_client_unclaimed WHERE library = ? AND added >= ?",
    )
    .bind(&library.0[..])
    .bind(READ)
    .fetch_all(&mut *conn)
    .await?;
    if rows.is_empty()
        || state::sending(conn, library).await?
        || !replica.nothing_pending(conn).await?
    {
        return Ok(Vec::new());
    }
    let absent: HashSet<&[u8]> = steps.absent_claims.iter().map(|id| &id.0[..]).collect();
    let kept: HashMap<Vec<u8>, i64> = rows
        .into_iter()
        .filter(|(id, _)| absent.contains(&id[..]))
        .collect();
    let key = credentials.library().file_name_key();
    let mut replaced = Vec::new();
    for sql in [
        "SELECT DISTINCT hash FROM main.fongo_client_named
          WHERE library = ? AND hash > ? ORDER BY hash LIMIT ?",
        "SELECT hash FROM main.fongo_client_retiring
          WHERE library = ? AND hash > ? ORDER BY hash LIMIT ?",
    ] {
        let mut after = Vec::new();
        loop {
            let page: Vec<Vec<u8>> = sqlx::query_scalar(sql)
                .bind(&library.0[..])
                .bind(&after)
                .bind(MAX_IDS as i64)
                .fetch_all(&mut *conn)
                .await?;
            let Some(last) = page.last() else {
                break;
            };
            after.clone_from(last);
            let mut hashes = Vec::new();
            let mut found = Vec::new();
            for bytes in page {
                let hash = <[u8; 32]>::try_from(bytes)
                    .map_err(|_| state::corrupt("a content is not 32 bytes"))?;
                let id = key.blob_id(&ContentHash(hash));
                if let Some(&added) = kept.get(&id.0[..]) {
                    hashes.push(ContentHash(hash));
                    found.push((id, added));
                }
            }
            if hashes.is_empty() {
                continue;
            }
            let referred = replica.refers(conn, &hashes).await?;
            let dropped = found.into_iter().zip(referred);
            replaced.extend(dropped.filter_map(|(id, referred)| (!referred).then_some(id)));
        }
    }
    Ok(replaced)
}

/// Forgets `id` as one to claim, unless it was kept again since it was read counted as `added`.
async fn forget_unclaimed(
    conn: &mut SqliteConnection,
    library: LibraryId,
    id: &BlobId,
    added: i64,
) -> Result<(), Error> {
    sqlx::query(
        "DELETE FROM main.fongo_client_unclaimed WHERE library = ? AND id = ? AND added = ?",
    )
    .bind(&library.0[..])
    .bind(&id.0[..])
    .bind(added)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Claims the ids kept to claim, each list forgotten once claimed: all but those this sync was
/// refused already, and those only an envelope being sent may name, which has yet to land as far as
/// the database knows. The ids a refusal was for are passed over, noted in
/// [`Steps::refused_claims`], but for those the server holds ([`claim_held`]): it may be waiting
/// for nothing else before it deletes one, whatever keeps this device from claiming the others. It
/// goes through the ids once, in at most three requests a list.
async fn claim_unclaimed<T: Transport, N: Fn() -> u64 + Sync, A: Apply>(
    rpc: &Rpc<'_, T, N>,
    conn: &mut SqliteConnection,
    steps: &mut Steps<'_, A>,
    credentials: &Credentials,
    max: usize,
    report: &mut FilesReport,
) -> Result<(), Error> {
    let library = credentials.library_id();
    let mut after = Vec::new();
    loop {
        // An id is recorded before its plain append is sent, so while an envelope is recorded as
        // being sent its append may not have landed yet, and a claim now would be recorded below
        // it. The rows and that record are read in one transaction. Where the ids of that envelope
        // are not recorded, any may be its own.
        let mut tx = reading(conn).await?;
        let found = async {
            let row = sqlx::query(
                "SELECT sending_envelope IS NOT NULL, sending_claims, sending_through
                   FROM main.fongo_client_state WHERE library = ?",
            )
            .bind(&library.0[..])
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(Error::MovedMeanwhile)?;
            let sending: bool = row.try_get(0)?;
            let sent = state::ids_of(row.try_get(1)?)?;
            let through: Option<i64> = row.try_get(2)?;
            let rows: Vec<(Vec<u8>, i64)> = sqlx::query_as(
                "SELECT id, added FROM main.fongo_client_unclaimed
                  WHERE library = ? AND id > ? ORDER BY id LIMIT ?",
            )
            .bind(&library.0[..])
            .bind(&after)
            .bind(i64::try_from(max).unwrap_or(i64::MAX))
            .fetch_all(&mut *tx)
            .await?;
            let sent = sent.map(HashSet::<BlobId>::from_iter);
            let being_sent =
                move |id: &BlobId| sending && sent.as_ref().is_none_or(|sent| sent.contains(id));
            Ok::<_, Error>((being_sent, through, rows))
        }
        .await;
        tx.rollback().await?;
        let (being_sent, through, rows) = found?;
        let Some((last, _)) = rows.last() else {
            return Ok(());
        };
        after.clone_from(last);
        let bytes: Vec<u8> = rows.iter().flat_map(|(id, _)| id.clone()).collect();
        let ids = state::ids_of(Some(bytes))?.unwrap_or_default();
        let kept: Vec<(BlobId, i64)> = ids
            .into_iter()
            .zip(rows.iter().map(|(_, added)| *added))
            .filter(|(id, added)| *added >= READ || !being_sent(id))
            .filter(|(id, _)| !steps.refused_claims.contains(id))
            .collect();
        if kept.is_empty() {
            continue;
        }
        let ids: Vec<BlobId> = kept.iter().map(|(id, _)| *id).collect();
        let claimed = match claim_list(rpc, credentials, &ids, report).await? {
            true => ids.iter().copied().collect(),
            false => {
                let absent = &mut steps.absent_claims;
                let held = claim_held(rpc, credentials, &ids, absent, report).await?;
                let refused = ids.iter().filter(|id| !held.contains(id));
                steps.refused_claims.extend(refused);
                held
            }
        };
        if claimed.is_empty() {
            continue;
        }
        // An id recorded again since it was read may name an envelope appended after the claim.
        write(conn, steps, async |tx: &mut SqliteConnection| {
            for (id, added) in kept.iter().filter(|(id, _)| claimed.contains(id)) {
                if !being_sent(id) {
                    forget_unclaimed(tx, library, id, *added).await?;
                    continue;
                }
                // The envelope being sent may land past this claim: kept for it alone, counted as
                // it never was, or a claim still to be answered could take it for the row it read.
                // Where that envelope has ended since, it may have landed past the claim: the row
                // is left as it is, to be claimed again.
                sqlx::query(
                    "UPDATE main.fongo_client_unclaimed SET added = added % ?1 + 1
                      WHERE library = ?2 AND id = ?3 AND added = ?4
                        AND EXISTS (SELECT 1 FROM main.fongo_client_state
                                     WHERE library = ?2 AND sending_through = ?5)",
                )
                .bind(READ)
                .bind(&library.0[..])
                .bind(&id.0[..])
                .bind(added)
                .bind(through)
                .execute(&mut *tx)
                .await?;
            }
            Ok(())
        })
        .await?;
    }
}

/// Claims `ids` in one request; `false`, noted in the report, where the server refused it.
async fn claim_list<T: Transport, N: Fn() -> u64 + Sync>(
    rpc: &Rpc<'_, T, N>,
    credentials: &Credentials,
    ids: &[BlobId],
    report: &mut FilesReport,
) -> Result<bool, Error> {
    let route = Route::BlobsClaim(credentials.library_id());
    let claimed = post(rpc, credentials, route, &BlobIds { ids: ids.to_vec() }).await;
    let Some(body) = refused(claimed, report)? else {
        return Ok(false);
    };
    let _: MissingBlobs = json(&body, "a claim's answer is not the documented JSON")?;
    report.claimed += ids.len();
    Ok(true)
}

/// Claims those of `ids`, a list the server refused to claim, that it holds complete, and returns
/// them. It refuses a list whole over one id it has no room to record, but it has a record of each
/// file it holds complete, and those alone can it delete now. The others are added to `absent`, one
/// still being uploaded among them, which [`claim_alone`] claims.
async fn claim_held<T: Transport, N: Fn() -> u64 + Sync>(
    rpc: &Rpc<'_, T, N>,
    credentials: &Credentials,
    ids: &[BlobId],
    absent: &mut HashSet<BlobId>,
    report: &mut FilesReport,
) -> Result<HashSet<BlobId>, Error> {
    if report.refused != Some(ErrorCode::LibraryFull) {
        return Ok(HashSet::new());
    }
    let route = Route::BlobsQuery(credentials.library_id());
    let asked = post(rpc, credentials, route, &BlobIds { ids: ids.to_vec() }).await;
    let Some(body) = refused(asked, report)? else {
        return Ok(HashSet::new());
    };
    let complete: CompleteBlobs = json(&body, "a query's answer is not the documented JSON")?;
    let complete: HashSet<BlobId> = complete.complete.into_iter().collect();
    let (held, others): (Vec<BlobId>, Vec<BlobId>) =
        ids.iter().partition(|id| complete.contains(id));
    absent.extend(others);
    if held.is_empty()
        || held.len() == ids.len()
        || !claim_list(rpc, credentials, &held, report).await?
    {
        return Ok(HashSet::new());
    }
    Ok(HashSet::from_iter(held))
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
    if !unchanged(conn, library, *steps.resets, snap, true).await? {
        return Ok(());
    }
    // So does what the application did on this one, in a turn given since.
    if steps.turned {
        let again = snapshot(conn, steps.replica, *steps.resets, library, 0, now).await?;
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
        if !unchanged(conn, library, *steps.resets, snap, false).await? {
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
