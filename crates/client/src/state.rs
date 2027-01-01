//! What the client keeps in the database, one row per library: its position in the server's log,
//! the digest of the envelope there with the position it is for, the log's fingerprint up to some
//! position, the envelope it is about to append and the head it knew then, the envelope its pull
//! last stopped at and one the application chose to step past, a fault found in the log and how
//! many times one was resolved; where each envelope it appended landed, with a digest of it, until
//! it reads the log past it; and where its latest appends that it has read past landed. For files:
//! the ids the envelope being sent claims, ids appended without their claims and not claimed since,
//! whether the device ever skipped an envelope, the last position it reported settled at, whether
//! the server last offered files, whether no file was ever named and since when a settled report
//! was left out, the contents it may retire, the files it is to upload, with whether only the look
//! at the contents the state refers to queued each, and to download, whether the state's references
//! are to be walked into the download queue or only into the contents and the fetch modes they were
//! last walked under, and the contents the state refers to with when the server was last asked
//! whether it holds each. And the conflicts applies, and [`crate::Apply::caught_up`] where a sync
//! keeps them, found that no sync has returned yet; the envelopes skipped that no sync has returned
//! yet; the libraries the database moved from, which it syncs no more; and the public keys of the
//! library's devices, as the server last listed them. No secret is stored here.
//!
//! The tables are of layout 9, recorded in `fongo_client_meta`. Layouts 1 to 8 are upgraded in
//! place, in one transaction. A device whose tables are upgraded from before layout 4 counts as
//! having skipped an envelope, since an earlier layout kept no record of it: it never retires a
//! file again until it joins afresh. One upgraded from before layout 6 is marked (`rescan` 1) to
//! have the state's references walked into the download queue and the contents it refers to by the
//! next transfer, whose look at those contents queues the uploads, since no layout before 6 queued
//! downloads, and none before 5 queued uploads; one upgraded from layout 6 (`rescan` 2) to have
//! them walked into the contents alone, which no earlier layout kept, without opening a file or
//! queueing one, since its queues are whole. Layout 6 adds the token of the partial file a download
//! is assembled in, and whether it is being accepted; layout 7 adds the contents the state refers
//! to, marks an upload only the look at them queued, and adds the record of the libraries moved
//! from, which builds of layouts 2 to 6 never read: each refuses these tables by their recorded
//! layout, as below, so none syncs such a library; layout 8 adds the envelopes skipped that no sync
//! has returned, and what an earlier layout's sync skipped and never returned is not known; layout
//! 9 gives a column each to three facts layout 8 packed into `blobs_seen`, which
//! [`unpack_blobs_seen`] takes apart, and adds the keys of the library's devices and the contents no
//! envelope named yet, which a library synced under an earlier layout does not keep, since those
//! layouts kept no record of every file the log names. It also has three columns that nothing uses
//! yet, `devices_rev` of `fongo_client_state` and `removed` and `told` of `fongo_client_listed`, so
//! that a report of the devices added to the library needs no other layout. Layout 1 kept no record of its layout: a sync of a layout-1
//! build on these tables asks the server for its capabilities, adds a row with cursor 0 for a
//! library that has none, and then fails reading the column `through`, which layout 2 renamed,
//! before it reads the log or writes anything else. A build of layout 2 or later reads the layout
//! first, so every sync of it that begins after the upgrade refuses these tables with
//! [`Error::NewerClientTables`].
//!
//! A sync of a layout-2 build already running when another connection upgrades the tables goes on
//! with its own statements, which touch none of layout 3's columns. It can move the cursor alone,
//! where this build moves it with the position of its digest: the next syncs of this build then
//! read on from the position it last stored, applying again what the older build applied and
//! storing their progress as that position, never moving the cursor back, until they reach where
//! the older build got, which the log must reach. So a resolution that set the cursor to 0 is not
//! undone, a log that went back is still found, and an append landing right after the moved cursor
//! is read in its turn, after what lies before it. Where the older build's advance comes after a
//! resolution, the sync of this build that next reads to the end of the log finds a second fault if
//! the log does not reach the cursor that build moved, and that asks for a second resolution. On
//! tables just upgraded, where this build has stored no cursor yet, the digest kept for the old
//! position is not taken for the new one's, and the log is hashed again up to the cursor. It can
//! drop records of appends read past without keeping them in `fongo_client_passed`: an append later
//! answered at such a position is then read back before it is taken for reuse. It does not see a
//! stored fault, and goes on applying and sending until it ends.

use fongo_sync_protocol::{BlobId, DeviceId, LibraryId, VerifyingKey, random_request_nonce};
use sha2::{Digest, Sha256};
use sqlx::{AssertSqlSafe, Row, SqliteConnection};

use crate::begin::{reading, writing};
use crate::error::Error;
use crate::fault::LogFault;
use crate::losses::Read;

/// The layout of the client's tables this build reads and writes.
pub(crate) const LAYOUT: i64 = 9;

pub(crate) const META: &str =
    "CREATE TABLE IF NOT EXISTS main.fongo_client_meta (layout INTEGER NOT NULL)";

/// One row per library. `resets` tells a sync that the record it loaded is still the one it writes
/// to: it starts where [`first_resets`] says and counts up as a fault is resolved, the database
/// moves into the library or a sync gives up an envelope ([`give_up`]). In a row an earlier build
/// made it started at 0.
///
/// Its columns about whether the device reports where it settled:
///
/// - `blobs_seen`: whether the server offered files when a sync last looked, 1 or 0, or NULL while
///   it was never seen offering them.
/// - `none_named`: 1 while no envelope the device read and nothing it holds ever named a file in the
///   library; 0 once one was named, and where the device cannot tell. Only a row made with the
///   cursor at 0 begins with 1. A layout-8 build kept it in `blobs_seen`, and one that did not know
///   it stored 0 or 1 over it, which says no more than that the device cannot tell, but only in a
///   sync that got through sending. Where such a build moved the cursor past an envelope naming a
///   file and completed no sync from then on, this is 1 and false. The files that build kept a
///   record of are found all the same; for any other, the device reports where it settled only once
///   the log has grown enough or a week has passed, and the server meanwhile keeps a retired file,
///   never deleting one early.
/// - `unreported_since`: the day since the epoch on which such a device first left a settled report
///   out since its last; NULL while it left none out.
/// - `exact_at`: a position the state was exactly the changes through, whose files are each in
///   `fongo_client_named` or `fongo_client_retiring` unless a retirement at or before it found the
///   content no longer referred to; 0 before the first, and NULL for good in a row an earlier layout
///   made, whose tables may lack a file the changes refer to.
///
/// `stopped_seq` and `stopped_digest` say which envelope the last pull stopped at: one a later
/// version may have written, or, with [`unlike`] for its digest, one no two reads of which agreed.
/// An earlier build takes the second for the first, which only has it read that envelope alone.
///
/// And one no build writes or reads yet, kept for a report of the devices added to the library:
///
/// - `devices_rev`: the server's number for the list of devices `fongo_client_listed` holds, or
///   NULL while it is not known, as it is in every row so far.
const STATE: &str = "CREATE TABLE IF NOT EXISTS main.fongo_client_state (
    library BLOB PRIMARY KEY,
    cursor INTEGER NOT NULL DEFAULT 0,
    sending_through INTEGER,
    sending_envelope BLOB,
    sending_after INTEGER,
    stopped_seq INTEGER,
    stopped_digest BLOB,
    passing_seq INTEGER,
    passing_digest BLOB,
    anchor BLOB,
    anchor_seq INTEGER,
    chain_seq INTEGER NOT NULL DEFAULT 0,
    chain BLOB,
    fault_kind INTEGER,
    fault_seq INTEGER,
    fault_other INTEGER,
    resets INTEGER NOT NULL DEFAULT 0,
    tracked_from INTEGER NOT NULL DEFAULT 0,
    sending_claims BLOB,
    skipped INTEGER,
    settled_sent INTEGER NOT NULL DEFAULT 0,
    blobs_seen INTEGER,
    rescan INTEGER NOT NULL DEFAULT 0,
    fetch_digest BLOB,
    none_named INTEGER NOT NULL DEFAULT 0,
    unreported_since INTEGER,
    exact_at INTEGER,
    devices_rev INTEGER)";

const APPENDED: &str = "CREATE TABLE IF NOT EXISTS main.fongo_client_appended (
    library BLOB NOT NULL,
    seq INTEGER NOT NULL,
    through INTEGER NOT NULL,
    digest BLOB,
    PRIMARY KEY (library, seq))";

const PASSED: &str = "CREATE TABLE IF NOT EXISTS main.fongo_client_passed (
    library BLOB NOT NULL,
    seq INTEGER NOT NULL,
    digest BLOB,
    PRIMARY KEY (library, seq))";

/// Ids of files appended without their claims, at the batch path, and not claimed since: each is
/// claimed before the device next reports that it has settled. `added` counts the times an id
/// was recorded, from a random number, so that a claim forgets only what it read, and is at least
/// [`READ`] where an envelope known to be in the log names it.
const UNCLAIMED: &str = "CREATE TABLE IF NOT EXISTS main.fongo_client_unclaimed (
    library BLOB NOT NULL,
    id BLOB NOT NULL,
    added INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (library, id)) WITHOUT ROWID";

/// What an id kept to claim for an envelope the pull read, or one that landed since, counts in
/// `added`, where one kept for an envelope about to be sent counts one: whether an envelope in the
/// log names it for certain. An earlier build adds one to it, and claims it as any other.
pub(crate) const READ: i64 = 1 << 32;

/// Contents the state stopped referring to, to retire once a settled state says nothing refers to
/// them: since when, when and through what position a retirement or a query was last sent, and
/// how many times it was recorded, so that what a sync read is not taken for a later record.
const RETIRING: &str = "CREATE TABLE IF NOT EXISTS main.fongo_client_retiring (
    library BLOB NOT NULL,
    hash BLOB NOT NULL,
    since INTEGER NOT NULL,
    sent_at INTEGER,
    sent_through INTEGER,
    added INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (library, hash)) WITHOUT ROWID";

/// Files to upload, by content and size: when first queued, not before when to try again, how
/// many tries in a row failed, the last refusal, how many times it was queued, so that a run
/// forgets only what it read, which run works on it until when, so that one run at a time does,
/// across connections and processes, and whether only the look at the contents the state refers
/// to queued it, so that it is forgotten once this device holds it no more or the state no longer
/// refers to it. A row [`crate::queue`] keeps of a file found nowhere, and an upload made of one,
/// has a `tries` below 0 that counts nothing.
const UPLOADS: &str = "CREATE TABLE IF NOT EXISTS main.fongo_client_uploads (
    library BLOB NOT NULL,
    hash BLOB NOT NULL,
    size INTEGER NOT NULL,
    queued_at INTEGER NOT NULL,
    retry_at INTEGER NOT NULL DEFAULT 0,
    tries INTEGER NOT NULL DEFAULT 0,
    refusal INTEGER,
    added INTEGER NOT NULL DEFAULT 0,
    lease_owner BLOB,
    lease_until INTEGER NOT NULL DEFAULT 0,
    heal INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (library, hash, size)) WITHOUT ROWID";

/// Files to download, as uploads, with whether the application asked for the file, the token of
/// the partial file the download is assembled in, how many chunks of it are written and made
/// durable, and whether it was checked whole and is being accepted.
const DOWNLOADS: &str = "CREATE TABLE IF NOT EXISTS main.fongo_client_downloads (
    library BLOB NOT NULL,
    hash BLOB NOT NULL,
    size INTEGER NOT NULL,
    queued_at INTEGER NOT NULL,
    retry_at INTEGER NOT NULL DEFAULT 0,
    tries INTEGER NOT NULL DEFAULT 0,
    refusal INTEGER,
    added INTEGER NOT NULL DEFAULT 0,
    chunks_done INTEGER NOT NULL DEFAULT 0,
    requested INTEGER NOT NULL DEFAULT 0,
    lease_owner BLOB,
    lease_until INTEGER NOT NULL DEFAULT 0,
    partial BLOB,
    accepting INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (library, hash, size)) WITHOUT ROWID";

/// Contents the state refers to, by content and size, so that the server holds those this device
/// holds whoever named them: when the server was last asked about each, or, for one named anew, a
/// day before it was named, so that it is due from then.
const NAMED: &str = "CREATE TABLE IF NOT EXISTS main.fongo_client_named (
    library BLOB NOT NULL,
    hash BLOB NOT NULL,
    size INTEGER NOT NULL,
    checked_at INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (library, hash, size)) WITHOUT ROWID";

const NAMED_DUE: &str = "CREATE INDEX IF NOT EXISTS main.fongo_client_named_due
    ON fongo_client_named (library, checked_at)";

const UPLOADS_DUE: &str = "CREATE INDEX IF NOT EXISTS main.fongo_client_uploads_due
    ON fongo_client_uploads (library, retry_at)";

const DOWNLOADS_DUE: &str = "CREATE INDEX IF NOT EXISTS main.fongo_client_downloads_due
    ON fongo_client_downloads (library, retry_at, size)";

/// Recovery and cleanup visit only downloads with saved tokens. Cover both
/// reads so SQLite can skip the wider queue even before ANALYZE runs.
pub(crate) const DOWNLOAD_PARTIALS: &str =
    "CREATE INDEX IF NOT EXISTS main.fongo_client_downloads_partials
    ON fongo_client_downloads (library, hash, size, partial, lease_owner, lease_until)
    WHERE partial IS NOT NULL";

/// Conflicts applies, and [`crate::Apply::caught_up`] where a sync keeps them, found that no sync
/// has returned yet, in order; `batch` is the `id` of the first conflict of the apply, or the
/// `caught_up`, that found it. Ids are never used twice, so a sync forgets only what it read.
/// Values are encoded as [`crate::conflicts`] encodes them; `base` is NULL where the field had none.
pub(crate) const CONFLICTS: &str = "CREATE TABLE IF NOT EXISTS main.fongo_client_conflicts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    library BLOB NOT NULL,
    batch INTEGER NOT NULL,
    collection TEXT NOT NULL,
    gid BLOB NOT NULL,
    key TEXT,
    field TEXT NOT NULL,
    base BLOB,
    local BLOB NOT NULL,
    remote BLOB NOT NULL,
    remote_won INTEGER NOT NULL)";

/// Envelopes skipped, each kept in the transaction that moved the cursor past it, that no sync has
/// returned yet, in order: where, the device it named, unverified, and why, as [`crate::refused`]
/// numbers it. `more` counts those skipped after it that are not kept one by one. Ids are never
/// used twice, so a sync forgets only what it read.
pub(crate) const REFUSED: &str = "CREATE TABLE IF NOT EXISTS main.fongo_client_refused (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    library BLOB NOT NULL,
    seq INTEGER NOT NULL,
    device BLOB,
    reason INTEGER NOT NULL,
    more INTEGER NOT NULL DEFAULT 0)";

/// Libraries this database moved from with [`crate::move_to_library`], each with the library it
/// moved to from there, or on to since: a sync, transfer or fetch of one is refused.
const MOVED: &str = "CREATE TABLE IF NOT EXISTS main.fongo_client_moved (
    library BLOB PRIMARY KEY,
    moved_to BLOB NOT NULL) WITHOUT ROWID";

/// The public keys of the library's devices, as the server listed them to `device`, this database's
/// at the time, when it last asked: a sync of that device asks again only on meeting a signer they
/// lack. Keys alone, as the id of each is its hash.
///
/// Two columns no build writes or reads yet, kept for a report of the devices added to the library.
/// Every row has their defaults, which say of a key that there is nothing to report:
///
/// - `removed`: 1 where the server listed the key as removed when the list was last read.
/// - `told`: 0 from when the key appears, or comes back from removed, until a sync has reported it.
const LISTED: &str = "CREATE TABLE IF NOT EXISTS main.fongo_client_listed (
    library BLOB NOT NULL,
    device BLOB NOT NULL,
    key BLOB NOT NULL,
    removed INTEGER NOT NULL DEFAULT 0,
    told INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (library, device, key)) WITHOUT ROWID";

/// Contents this device's own writes named anew that no envelope the server accepted has named
/// since: only this device knows of them, and an upload may have begun or finished. The changes
/// through `through` do not refer to the content, which stays true whatever is written later, though
/// not of a log the server restored to before there, so nothing is retired on this record alone.
/// `sent` is 1 while an envelope naming it is recorded as being sent.
///
/// Made with the first content kept, not with the other tables: opening a library reads its whole
/// schema, and one without files needs no table for them.
pub(crate) const UNSENT: &str = "CREATE TABLE IF NOT EXISTS main.fongo_client_unsent (
    library BLOB NOT NULL,
    hash BLOB NOT NULL,
    through INTEGER NOT NULL,
    sent INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (library, hash)) WITHOUT ROWID";

/// What layout 2 adds to layout 1's `fongo_client_state`, after renaming two of its columns.
const ADDED_IN_TWO: [(&str, &str); 5] = [
    ("sending_after", "INTEGER"),
    ("stopped_seq", "INTEGER"),
    ("stopped_digest", "BLOB"),
    ("passing_seq", "INTEGER"),
    ("passing_digest", "BLOB"),
];

/// What layout 3 adds to layout 2's `fongo_client_state`.
const ADDED_IN_THREE: [(&str, &str); 9] = [
    ("anchor", "BLOB"),
    ("anchor_seq", "INTEGER"),
    ("chain_seq", "INTEGER NOT NULL DEFAULT 0"),
    ("chain", "BLOB"),
    ("fault_kind", "INTEGER"),
    ("fault_seq", "INTEGER"),
    ("fault_other", "INTEGER"),
    ("resets", "INTEGER NOT NULL DEFAULT 0"),
    ("tracked_from", "INTEGER NOT NULL DEFAULT 0"),
];

/// What layout 4 adds to layout 3's `fongo_client_state`.
const ADDED_IN_FOUR: [(&str, &str); 4] = [
    ("sending_claims", "BLOB"),
    ("skipped", "INTEGER"),
    ("settled_sent", "INTEGER NOT NULL DEFAULT 0"),
    ("blobs_seen", "INTEGER"),
];

/// What layout 5 adds to layout 4's `fongo_client_state`.
const ADDED_IN_FIVE: [(&str, &str); 2] = [
    ("rescan", "INTEGER NOT NULL DEFAULT 0"),
    ("fetch_digest", "BLOB"),
];

/// What layout 6 adds to layout 5's `fongo_client_downloads`.
const ADDED_IN_SIX: [(&str, &str); 2] = [
    ("partial", "BLOB"),
    ("accepting", "INTEGER NOT NULL DEFAULT 0"),
];

/// What layout 7 adds to layout 5's `fongo_client_uploads`.
const ADDED_IN_SEVEN: [(&str, &str); 1] = [("heal", "INTEGER NOT NULL DEFAULT 0")];

/// What layout 9 adds to layout 8's `fongo_client_state`.
const ADDED_IN_NINE: [(&str, &str); 4] = [
    ("none_named", "INTEGER NOT NULL DEFAULT 0"),
    ("unreported_since", "INTEGER"),
    ("exact_at", "INTEGER"),
    ("devices_rev", "INTEGER"),
];

/// How many of this database's appends it keeps a record of once read past, so that an append
/// answered with the place of an earlier copy of the same envelope is told from reuse.
const PASSED_KEPT: i64 = 1_024;

/// A SHA-256 of an envelope's bytes.
pub(crate) type Digest32 = [u8; 32];

/// What stands in the place of an envelope's digest where no two reads of it gave the same bytes,
/// before a count of the syncs that found so. No envelope is known to have such a digest.
const UNLIKE: &[u8; 31] = b"fongo-sync/v1/unsettled-reads\0\0";

/// The digest put down for an envelope of which `syncs` syncs each read no bytes twice.
pub(crate) fn unlike(syncs: u8) -> Digest32 {
    let mut digest = [syncs; 32];
    digest[..31].copy_from_slice(UNLIKE);
    digest
}

/// How many syncs [`unlike`] made `digest` of; `None` for an envelope's own.
pub(crate) fn unlike_syncs(digest: &Digest32) -> Option<u8> {
    digest.strip_prefix(UNLIKE).map(|rest| rest[0])
}

pub(crate) fn digest(bytes: &[u8]) -> Digest32 {
    Sha256::digest(bytes).into()
}

const CHAIN_DOMAIN: &[u8] = b"fongo-sync/v1/log-chain\0";

/// The fingerprint of an empty log: SHA-256 of the domain, a zero byte and the library id.
pub(crate) fn chain_start(library: LibraryId) -> Digest32 {
    let mut hash = Sha256::new();
    hash.update(CHAIN_DOMAIN);
    hash.update([0]);
    hash.update(library.0);
    hash.finalize().into()
}

/// The fingerprint through `seq`, from the one through `seq - 1` and the digest of the envelope
/// at `seq`: SHA-256 of the domain, a one byte, the previous fingerprint, `seq` as eight
/// big-endian bytes and the digest.
pub(crate) fn chain_step(previous: Digest32, seq: u64, envelope: Digest32) -> Digest32 {
    let mut hash = Sha256::new();
    hash.update(CHAIN_DOMAIN);
    hash.update([1]);
    hash.update(previous);
    hash.update(seq.to_be_bytes());
    hash.update(envelope);
    hash.finalize().into()
}

pub(crate) struct State {
    /// Where the pull begins: the stored cursor, or where this build last stored it when a build
    /// that keeps no digest has moved it since.
    pub(crate) cursor: u64,
    /// The stored cursor such a build moved it to, which the log must reach.
    pub(crate) reach: Option<u64>,
    /// The digest of the envelope at the cursor, when known.
    pub(crate) anchor: Option<Digest32>,
    /// The log's fingerprint through a position at or before the cursor.
    pub(crate) chain: (u64, Digest32),
    pub(crate) sending: Option<Sending>,
    /// Where this database's appends landed in the log, past the cursor, with the digest of each
    /// where it was recorded.
    pub(crate) appended: Vec<(u64, Option<Digest32>)>,
    /// The envelope the last pull stopped at, as a later version's.
    pub(crate) stopped: Option<(u64, Digest32)>,
    /// An envelope the application chose to step past.
    pub(crate) passing: Option<(u64, Digest32)>,
    pub(crate) fault: Option<LogFault>,
    /// Which record this is; a sync that loaded another writes nothing. See [`first_resets`].
    pub(crate) resets: i64,
    /// An envelope was skipped that no sync has returned.
    pub(crate) refused: bool,
    /// Some file is kept to claim.
    pub(crate) unclaimed: bool,
}

/// An envelope recorded before it was appended, with the outbox position it covers and the head
/// of the log the client knew when it recorded it, after which it can only have landed.
pub(crate) struct Sending {
    pub(crate) through: i64,
    pub(crate) envelope: Vec<u8>,
    pub(crate) after: Option<u64>,
    /// The ids of the files the envelope's changes set references to; `None` where an earlier
    /// layout recorded it.
    pub(crate) claims: Option<Vec<BlobId>>,
}

pub(crate) fn corrupt(what: &str) -> Error {
    Error::Database(fongo_sync_sqlite::Error::Corrupt(what.into()))
}

pub(crate) fn seq_of(value: i64) -> Result<u64, Error> {
    u64::try_from(value).map_err(|_| corrupt("a sequence number is negative"))
}

pub(crate) fn as_i64(seq: u64) -> Result<i64, Error> {
    i64::try_from(seq).map_err(|_| corrupt("a sequence number exceeds i64"))
}

fn digest_of(bytes: Option<Vec<u8>>) -> Result<Option<Digest32>, Error> {
    bytes
        .map(|b| Digest32::try_from(b.as_slice()).map_err(|_| corrupt("a digest is not 32 bytes")))
        .transpose()
}

enum Layout {
    /// No client tables.
    None,
    /// Layout 1's tables, which record no layout.
    One,
    Two,
    Three,
    Four,
    Five,
    Six,
    Seven,
    Eight,
    Current,
}

pub(crate) async fn exists(conn: &mut SqliteConnection, table: &str) -> Result<bool, Error> {
    Ok(
        sqlx::query("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?")
            .bind(table)
            .fetch_optional(&mut *conn)
            .await?
            .is_some(),
    )
}

pub(crate) async fn has_column(
    conn: &mut SqliteConnection,
    table: &str,
    column: &str,
) -> Result<bool, Error> {
    Ok(
        sqlx::query("SELECT 1 FROM main.pragma_table_info(?, 'main') WHERE name = ?")
            .bind(table)
            .bind(column)
            .fetch_optional(&mut *conn)
            .await?
            .is_some(),
    )
}

/// The layout of the client's tables, refusing a later one or a record that is not one layout.
async fn layout(conn: &mut SqliteConnection) -> Result<Layout, Error> {
    // Read before asking whether the table is there, which looks through the whole schema: nearly
    // every read finds it.
    let read = sqlx::query_scalar("SELECT layout FROM main.fongo_client_meta")
        .fetch_all(&mut *conn)
        .await;
    let found: Vec<i64> = match read {
        Ok(found) => found,
        Err(_) if !exists(conn, "fongo_client_meta").await? => {
            let any = exists(conn, "fongo_client_state").await?
                || exists(conn, "fongo_client_appended").await?;
            return Ok(if any { Layout::One } else { Layout::None });
        }
        // Another connection may have made the tables since the read; any other error comes again.
        Err(_) => {
            sqlx::query_scalar("SELECT layout FROM main.fongo_client_meta")
                .fetch_all(&mut *conn)
                .await?
        }
    };
    match found[..] {
        [] => Ok(Layout::None),
        [2] => Ok(Layout::Two),
        [3] => Ok(Layout::Three),
        [4] => Ok(Layout::Four),
        [5] => Ok(Layout::Five),
        [6] => Ok(Layout::Six),
        [7] => Ok(Layout::Seven),
        [8] => Ok(Layout::Eight),
        [LAYOUT] => Ok(Layout::Current),
        [later] if later > LAYOUT => Err(Error::NewerClientTables {
            found: later,
            known: LAYOUT,
        }),
        _ => Err(corrupt("the client's tables record no single known layout")),
    }
}

/// Columns available to read-only attachment status queries.
#[derive(Clone, Copy)]
pub(crate) enum FileQueues {
    Absent,
    Basic,
    WithPartials,
}

pub(crate) async fn file_queues(conn: &mut SqliteConnection) -> Result<FileQueues, Error> {
    Ok(match layout(conn).await? {
        Layout::Five => FileQueues::Basic,
        Layout::Six | Layout::Seven | Layout::Eight | Layout::Current => FileQueues::WithPartials,
        _ => FileQueues::Absent,
    })
}

/// Checks the client table layout without creating or upgrading tables.
/// Accepts absent tables and layouts this client can upgrade. A later layout
/// returns [`Error::NewerClientTables`]. To guard local work before a sync,
/// call this inside the same write transaction as that work.
pub async fn check(conn: &mut SqliteConnection) -> Result<(), Error> {
    layout(conn).await.map(|_| ())
}

/// Where `resets` starts in a row made now: at random, so that a sync that loaded an earlier row of
/// the library, which an uninstall or a move dropped, is told from one of this row. What such a
/// sync has read and sent is not this row's: the outbox may count from 1 again since, and the
/// cursor from 0. Two rows start alike once in 2^61. It is at least 2^61, which no row an earlier
/// build made at 0 has counted to, and below 2^62, which leaves room to count up.
fn first_resets() -> Result<i64, Error> {
    const FROM: u64 = 1 << 61;
    let random = random_request_nonce().map_err(|_| Error::Randomness)?;
    let (half, _) = random.split_at(8);
    let drawn = half.iter().fold(0, |n, &byte| n << 8 | u64::from(byte));
    as_i64(FROM | (drawn & (FROM - 1)))
}

/// Makes the client's tables of [`LAYOUT`] if they are of another, and a row for `library`;
/// refuses a library the database moved from, making no row for it.
pub(crate) async fn ensure(conn: &mut SqliteConnection, library: LibraryId) -> Result<(), Error> {
    if matches!(layout(conn).await?, Layout::Current) {
        add_record(conn, library).await?;
    } else {
        // In one transaction with the row: a sync that began before the tables were dropped would
        // take tables without it for those of a database moved out of the library.
        let mut tx = writing(conn).await?;
        prepare(&mut tx).await?;
        add_record(&mut tx, library).await?;
        tx.commit().await?;
    }
    check_moved(conn, library).await
}

/// Makes a row for `library` unless there is one or the database moved from it.
async fn add_record(conn: &mut SqliteConnection, library: LibraryId) -> Result<(), Error> {
    // One statement, so that a move committing on another connection comes wholly before or after
    // it, even outside a transaction: a row the move dropped is never made again.
    sqlx::query(
        "INSERT OR IGNORE INTO main.fongo_client_state (library, none_named, exact_at, resets)
         SELECT ?1, 1, 0, ?2
          WHERE NOT EXISTS (SELECT 1 FROM main.fongo_client_moved WHERE library = ?1)",
    )
    .bind(&library.0[..])
    .bind(first_resets()?)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Layout six introduced partial files. Inspect them without migrating the database.
pub(crate) async fn has_partials(
    conn: &mut SqliteConnection,
    library: LibraryId,
) -> Result<bool, Error> {
    match layout(conn).await? {
        Layout::Seven | Layout::Eight | Layout::Current => check_moved(conn, library).await?,
        Layout::Six => {}
        _ => return Ok(false),
    }
    Ok(true)
}

/// Opens an existing download queue without creating client state for a
/// library. Older queues still need their normal layout upgrade.
pub(crate) async fn existing_queue(
    conn: &mut SqliteConnection,
    library: LibraryId,
) -> Result<bool, Error> {
    if !queues(conn).await? {
        return Ok(false);
    }
    check_moved(conn, library).await?;
    Ok(true)
}

/// Upgrades the client's tables where there are any, and says whether there are.
pub(crate) async fn queues(conn: &mut SqliteConnection) -> Result<bool, Error> {
    match layout(conn).await? {
        Layout::None => return Ok(false),
        Layout::Current => {}
        _ => prepare(conn).await?,
    }
    Ok(true)
}

async fn check_moved(conn: &mut SqliteConnection, library: LibraryId) -> Result<(), Error> {
    let moved: Option<Vec<u8>> =
        sqlx::query_scalar("SELECT moved_to FROM main.fongo_client_moved WHERE library = ?")
            .bind(&library.0[..])
            .fetch_optional(&mut *conn)
            .await?;
    match moved {
        None => Ok(()),
        Some(to) => Err(moved_away(to)?),
    }
}

/// The refusal of a library the database moved from, naming the library `to` it moved to.
fn moved_away(to: Vec<u8>) -> Result<Error, Error> {
    let to = to
        .try_into()
        .map_err(|_| corrupt("a library moved to is not 16 bytes"))?;
    Ok(Error::MovedAway { to: LibraryId(to) })
}

/// Adds each of `columns` that `table` lacks. The names and types go into the statement as they
/// are, so they are this file's own constants.
async fn add_columns(
    conn: &mut SqliteConnection,
    table: &'static str,
    columns: &[(&'static str, &'static str)],
) -> Result<(), Error> {
    for (name, kind) in columns {
        if !has_column(conn, table, name).await? {
            sqlx::query(AssertSqlSafe(format!(
                "ALTER TABLE main.{table} ADD COLUMN {name} {kind}"
            )))
            .execute(&mut *conn)
            .await?;
        }
    }
    Ok(())
}

/// Makes the client's tables of [`LAYOUT`], upgrading layouts 1 to 8 in place, in one
/// transaction.
async fn prepare(conn: &mut SqliteConnection) -> Result<(), Error> {
    let mut tx = writing(conn).await?;
    let found = layout(&mut tx).await?;
    if let Layout::None | Layout::One = found {
        if has_column(&mut tx, "fongo_client_state", "through").await? {
            for sql in [
                "ALTER TABLE main.fongo_client_state RENAME COLUMN through TO sending_through",
                "ALTER TABLE main.fongo_client_state RENAME COLUMN envelope TO sending_envelope",
            ] {
                sqlx::query(sql).execute(&mut *tx).await?;
            }
            add_columns(&mut tx, "fongo_client_state", &ADDED_IN_TWO).await?;
        }
        if exists(&mut tx, "fongo_client_appended").await?
            && !has_column(&mut tx, "fongo_client_appended", "digest").await?
        {
            sqlx::query("ALTER TABLE main.fongo_client_appended ADD COLUMN digest BLOB")
                .execute(&mut *tx)
                .await?;
        }
    }
    if !matches!(
        found,
        Layout::Three
            | Layout::Four
            | Layout::Five
            | Layout::Six
            | Layout::Seven
            | Layout::Eight
            | Layout::Current
    ) && exists(&mut tx, "fongo_client_state").await?
    {
        add_columns(&mut tx, "fongo_client_state", &ADDED_IN_THREE).await?;
        // Appends read past before now left no record, so none is known up to the cursor.
        sqlx::query("UPDATE main.fongo_client_state SET tracked_from = cursor")
            .execute(&mut *tx)
            .await?;
    }
    if !matches!(
        found,
        Layout::Four | Layout::Five | Layout::Six | Layout::Seven | Layout::Eight | Layout::Current
    ) && exists(&mut tx, "fongo_client_state").await?
    {
        add_columns(&mut tx, "fongo_client_state", &ADDED_IN_FOUR).await?;
        // An earlier layout kept no record of envelopes skipped, so each may have been.
        sqlx::query("UPDATE main.fongo_client_state SET skipped = 0")
            .execute(&mut *tx)
            .await?;
    }
    if !matches!(found, Layout::Current) {
        if !matches!(found, Layout::Seven | Layout::Eight)
            && exists(&mut tx, "fongo_client_state").await?
        {
            add_columns(&mut tx, "fongo_client_state", &ADDED_IN_FIVE).await?;
            // No layout before 7 kept the contents the state refers to: the state's references
            // are walked into them, and into the download queue where an earlier layout kept none.
            let sql = if matches!(found, Layout::Six) {
                "UPDATE main.fongo_client_state SET rescan = 2 WHERE rescan = 0"
            } else {
                "UPDATE main.fongo_client_state SET rescan = 1"
            };
            sqlx::query(sql).execute(&mut *tx).await?;
        }
        if exists(&mut tx, "fongo_client_downloads").await? {
            add_columns(&mut tx, "fongo_client_downloads", &ADDED_IN_SIX).await?;
        }
        if exists(&mut tx, "fongo_client_uploads").await? {
            add_columns(&mut tx, "fongo_client_uploads", &ADDED_IN_SEVEN).await?;
        }
        if exists(&mut tx, "fongo_client_state").await? {
            add_columns(&mut tx, "fongo_client_state", &ADDED_IN_NINE).await?;
            unpack_blobs_seen(&mut tx).await?;
        }
        for sql in [
            STATE,
            APPENDED,
            PASSED,
            UNCLAIMED,
            RETIRING,
            UPLOADS,
            DOWNLOADS,
            UPLOADS_DUE,
            DOWNLOADS_DUE,
            DOWNLOAD_PARTIALS,
            NAMED,
            NAMED_DUE,
            CONFLICTS,
            REFUSED,
            MOVED,
            LISTED,
        ] {
            sqlx::query(sql).execute(&mut *tx).await?;
        }
        sqlx::query("DELETE FROM main.fongo_client_meta")
            .execute(&mut *tx)
            .await?;
        sqlx::query("INSERT INTO main.fongo_client_meta (layout) VALUES (?)")
            .bind(LAYOUT)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(())
}

/// Takes apart what layout 8 packed into `blobs_seen`, on rows of that layout or an earlier one.
/// There 2 or more said that no file was ever named: its lowest bit was then whether the server was
/// seen offering files, and from its third bit on stood the day a settled report was first left out,
/// or 0. Below 2 it said only whether the server offered files, as it does now, and whether a file
/// was named was not known.
///
/// The column keeps its name and its first fact rather than being dropped: SQLite checks the whole
/// schema when a column is dropped, so a view of the application's that no longer resolves would
/// fail the upgrade, and [`crate::file_status`] reads it from tables of layouts 5 on without
/// upgrading them.
async fn unpack_blobs_seen(conn: &mut SqliteConnection) -> Result<(), Error> {
    sqlx::query(
        "UPDATE main.fongo_client_state SET
            none_named = 1,
            unreported_since = CASE WHEN blobs_seen >= 4 THEN blobs_seen >> 2 END,
            blobs_seen = nullif(blobs_seen & 1, 0)
          WHERE blobs_seen >= 2",
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The stored fingerprint and its position; none stored at position 0 is the empty log's.
fn chain_of(
    library: LibraryId,
    seq: i64,
    chain: Option<Vec<u8>>,
) -> Result<(u64, Digest32), Error> {
    let seq = seq_of(seq)?;
    match digest_of(chain)? {
        Some(chain) => Ok((seq, chain)),
        None if seq == 0 => Ok((0, chain_start(library))),
        None => Err(corrupt("a fingerprint's position is stored without it")),
    }
}

/// A stored fault, from its columns.
fn fault_of(
    kind: Option<i64>,
    seq: Option<i64>,
    other: Option<i64>,
) -> Result<Option<LogFault>, Error> {
    let Some(kind) = kind else {
        return Ok(None);
    };
    let seq = seq_of(seq.ok_or_else(|| corrupt("a stored fault has no position"))?)?;
    let other = other.map(seq_of).transpose()?;
    Ok(Some(match (kind, other) {
        (1, None) => LogFault::Behind { cursor: seq },
        (2, None) => LogFault::Rewritten { seq },
        (3, None) => LogFault::Diverged { seq },
        (4, Some(furthest)) => LogFault::Reused { seq, furthest },
        (5, None) => LogFault::AppendReplaced { seq },
        (6, None) => LogFault::AppendMissing { seq },
        _ => return Err(corrupt("a stored fault is of no kind this build knows")),
    }))
}

/// A fault's columns: its kind, position and second number.
fn fault_columns(fault: LogFault) -> (i64, u64, Option<u64>) {
    match fault {
        LogFault::Behind { cursor } => (1, cursor, None),
        LogFault::Rewritten { seq } => (2, seq, None),
        LogFault::Diverged { seq } => (3, seq, None),
        LogFault::Reused { seq, furthest } => (4, seq, Some(furthest)),
        LogFault::AppendReplaced { seq } => (5, seq, None),
        LogFault::AppendMissing { seq } => (6, seq, None),
    }
}

pub(crate) async fn load(conn: &mut SqliteConnection, library: LibraryId) -> Result<State, Error> {
    ensure(conn, library).await?;
    // Only a move committed on another connection since `ensure` drops the row.
    read(conn, library).await?.ok_or(Error::MovedMeanwhile)
}

/// [`load`], making no record of a library this database has none of: `None` there. Refuses a
/// library the database moved from.
pub(crate) async fn existing(
    conn: &mut SqliteConnection,
    library: LibraryId,
) -> Result<Option<State>, Error> {
    if !existing_queue(conn, library).await? {
        return Ok(None);
    }
    read(conn, library).await
}

async fn read(conn: &mut SqliteConnection, library: LibraryId) -> Result<Option<State>, Error> {
    let row = sqlx::query(
        "SELECT cursor, sending_through, sending_envelope, sending_after, stopped_seq,
                stopped_digest, passing_seq, passing_digest, anchor, chain_seq, chain,
                fault_kind, fault_seq, fault_other, resets, anchor_seq, sending_claims,
                EXISTS (SELECT 1 FROM main.fongo_client_refused r WHERE r.library = s.library),
                EXISTS (SELECT 1 FROM main.fongo_client_unclaimed u WHERE u.library = s.library)
         FROM main.fongo_client_state s WHERE library = ?1",
    )
    .bind(&library.0[..])
    .fetch_optional(&mut *conn)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let cursor: i64 = row.try_get(0)?;
    let through: Option<i64> = row.try_get(1)?;
    let envelope: Option<Vec<u8>> = row.try_get(2)?;
    let after: Option<i64> = row.try_get(3)?;
    let mark = |seq: Option<i64>, digest: Option<Vec<u8>>| -> Result<_, Error> {
        Ok(match (seq, digest_of(digest)?) {
            (Some(seq), Some(digest)) => Some((seq_of(seq)?, digest)),
            _ => None,
        })
    };
    let stopped = mark(row.try_get(4)?, row.try_get(5)?)?;
    let passing = mark(row.try_get(6)?, row.try_get(7)?)?;
    let chain = chain_of(library, row.try_get(9)?, row.try_get(10)?)?;
    // This build writes the cursor and the position its digest is for together; only a build that
    // keeps no digest moves the cursor alone. The pull then reads on from the position this build
    // wrote, applying again what that build applied, and requires the log to reach where it got.
    let stored = u64::try_from(cursor).map_err(|_| corrupt("the cursor is negative"))?;
    let anchor_seq = row.try_get::<Option<i64>, _>(15)?.map(seq_of).transpose()?;
    let (cursor, reach) = match anchor_seq {
        Some(at) if at < stored && chain.0 <= at => (at, Some(stored)),
        _ => (stored, None),
    };
    let anchor = digest_of(row.try_get(8)?)?.filter(|_| anchor_seq == Some(cursor));
    let fault = fault_of(row.try_get(11)?, row.try_get(12)?, row.try_get(13)?)?;
    let resets: i64 = row.try_get(14)?;
    let appended: Vec<(i64, Option<Vec<u8>>)> =
        sqlx::query_as("SELECT seq, digest FROM main.fongo_client_appended WHERE library = ?")
            .bind(&library.0[..])
            .fetch_all(&mut *conn)
            .await?;
    Ok(Some(State {
        cursor,
        reach,
        anchor,
        chain,
        fault,
        resets,
        sending: match (through, envelope) {
            (Some(through), Some(envelope)) => Some(Sending {
                through,
                envelope,
                after: after.map(seq_of).transpose()?,
                claims: ids_of(row.try_get(16)?)?,
            }),
            _ => None,
        },
        appended: appended
            .into_iter()
            .map(|(seq, digest)| Ok((seq_of(seq)?, digest_of(digest)?)))
            .collect::<Result<_, Error>>()?,
        stopped,
        passing,
        refused: row.try_get(17)?,
        unclaimed: row.try_get(18)?,
    }))
}

/// Ids stored one after another, 32 bytes each.
pub(crate) fn ids_of(bytes: Option<Vec<u8>>) -> Result<Option<Vec<BlobId>>, Error> {
    let Some(bytes) = bytes else {
        return Ok(None);
    };
    if bytes.len() % 32 != 0 {
        return Err(corrupt("stored ids are not 32 bytes each"));
    }
    Ok(Some(
        bytes
            .chunks_exact(32)
            .map(|id| BlobId(id.try_into().unwrap_or([0; 32])))
            .collect(),
    ))
}

pub(crate) fn ids_bytes(ids: &[BlobId]) -> Vec<u8> {
    ids.iter().flat_map(|id| id.0).collect()
}

/// Whether another sync of this database stored `seq` as its cursor with another envelope there
/// or another fingerprint through it than `anchor` and `chain`: the server served two logs.
pub(crate) async fn diverges(
    conn: &mut SqliteConnection,
    library: LibraryId,
    seq: u64,
    anchor: Option<Digest32>,
    chain: Option<Digest32>,
) -> Result<Option<LogFault>, Error> {
    let row = sqlx::query(
        "SELECT cursor, anchor, chain_seq, chain, anchor_seq FROM main.fongo_client_state
         WHERE library = ?",
    )
    .bind(&library.0[..])
    .fetch_one(&mut *conn)
    .await?;
    let at = as_i64(seq)?;
    let anchor_seq: Option<i64> = row.try_get(4)?;
    if row.try_get::<i64, _>(0)? != at && anchor_seq != Some(at) {
        return Ok(None);
    }
    let stored_anchor = digest_of(row.try_get(1)?)?.filter(|_| anchor_seq == Some(at));
    let (chain_seq, stored_chain) = chain_of(library, row.try_get(2)?, row.try_get(3)?)?;
    let differs = |stored: Option<Digest32>, mine: Option<Digest32>| {
        stored.zip(mine).is_some_and(|(s, m)| s != m)
    };
    let diverged =
        differs(stored_anchor, anchor) || (chain_seq == seq && differs(Some(stored_chain), chain));
    Ok(diverged.then_some(LogFault::Diverged { seq }))
}

/// Moves the cursor forward to `seq`, with the digest of the envelope there and, when known, the
/// fingerprint through it, all in one statement; never back. Where another sync already stored
/// `seq`, fills in what it lacks; [`diverges`] says first whether the two disagree. Where the
/// stored cursor is past `seq` and this build's position short of it, stores `seq` as that
/// position.
pub(crate) async fn advance(
    conn: &mut SqliteConnection,
    library: LibraryId,
    seq: u64,
    anchor: Option<Digest32>,
    chain: Option<Digest32>,
) -> Result<(), Error> {
    let at = as_i64(seq)?;
    let moved = sqlx::query(
        "UPDATE main.fongo_client_state SET cursor = ?1, anchor = ?2,
            anchor_seq = ?1,
            chain_seq = CASE WHEN ?3 IS NULL THEN chain_seq ELSE ?1 END,
            chain = CASE WHEN ?3 IS NULL THEN chain ELSE ?3 END
         WHERE library = ?4 AND cursor < ?1",
    )
    .bind(at)
    .bind(anchor.map(|a| a.to_vec()))
    .bind(chain.map(|c| c.to_vec()))
    .bind(&library.0[..])
    .execute(&mut *conn)
    .await?
    .rows_affected();
    if moved == 1 {
        return Ok(());
    }
    sqlx::query(
        "UPDATE main.fongo_client_state SET
            anchor = CASE WHEN ?1 IS NOT NULL AND (anchor IS NULL OR anchor_seq IS NOT ?3)
                          THEN ?1 ELSE anchor END,
            anchor_seq = CASE WHEN ?1 IS NOT NULL AND (anchor IS NULL OR anchor_seq IS NOT ?3)
                              THEN ?3 ELSE anchor_seq END,
            chain = CASE WHEN ?2 IS NOT NULL AND chain_seq < ?3 THEN ?2 ELSE chain END,
            chain_seq = CASE WHEN ?2 IS NOT NULL AND chain_seq < ?3 THEN ?3 ELSE chain_seq END
         WHERE library = ?4 AND cursor = ?3",
    )
    .bind(anchor.map(|a| a.to_vec()))
    .bind(chain.map(|c| c.to_vec()))
    .bind(at)
    .bind(&library.0[..])
    .execute(&mut *conn)
    .await?;
    // Short of a cursor a build that keeps no digest moved on, the pull's progress is this
    // build's position, kept apart from the cursor, which only ever moves forward.
    sqlx::query(
        "UPDATE main.fongo_client_state SET anchor = ?1, anchor_seq = ?3,
            chain = CASE WHEN ?2 IS NOT NULL AND chain_seq < ?3 THEN ?2 ELSE chain END,
            chain_seq = CASE WHEN ?2 IS NOT NULL AND chain_seq < ?3 THEN ?3 ELSE chain_seq END
         WHERE library = ?4 AND cursor > ?3 AND anchor_seq < ?3 AND ?1 IS NOT NULL",
    )
    .bind(anchor.map(|a| a.to_vec()))
    .bind(chain.map(|c| c.to_vec()))
    .bind(at)
    .bind(&library.0[..])
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Where this build last stored its position in the log, and the stored cursor, which a build
/// that keeps no digest may have moved past it; `None` for the first on tables just upgraded.
pub(crate) async fn stored_position(
    conn: &mut SqliteConnection,
    library: LibraryId,
) -> Result<(Option<u64>, u64), Error> {
    let row =
        sqlx::query("SELECT anchor_seq, cursor FROM main.fongo_client_state WHERE library = ?")
            .bind(&library.0[..])
            .fetch_one(&mut *conn)
            .await?;
    let anchor_seq = row.try_get::<Option<i64>, _>(0)?.map(seq_of).transpose()?;
    Ok((anchor_seq, seq_of(row.try_get(1)?)?))
}

/// Stores the fingerprint through `at`, hashed on from the one stored through `from`, unless
/// another sync stored a fingerprint meanwhile; with `anchor`, the digest of the envelope at
/// `at`, where `at` is the cursor and none is stored.
pub(crate) async fn record_chain(
    conn: &mut SqliteConnection,
    library: LibraryId,
    from: u64,
    at: u64,
    chain: Digest32,
    anchor: Option<Digest32>,
) -> Result<(), Error> {
    sqlx::query(
        "UPDATE main.fongo_client_state SET chain_seq = ?1, chain = ?2,
            anchor = CASE WHEN cursor = ?1 AND ?3 IS NOT NULL
                               AND (anchor IS NULL OR anchor_seq IS NOT ?1)
                          THEN ?3 ELSE anchor END,
            anchor_seq = CASE WHEN cursor = ?1 AND ?3 IS NOT NULL
                                   AND (anchor IS NULL OR anchor_seq IS NOT ?1)
                              THEN ?1 ELSE anchor_seq END
         WHERE library = ?4 AND chain_seq = ?5 AND cursor >= ?1",
    )
    .bind(as_i64(at)?)
    .bind(&chain[..])
    .bind(anchor.map(|a| a.to_vec()))
    .bind(&library.0[..])
    .bind(as_i64(from)?)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The stored cursor. Fails with the stored fault, with [`Error::ResolvedMeanwhile`] when a fault
/// was resolved, the database moved into the library or was rebuilt, or another sync gave up an
/// envelope, since the sync loaded `resets`,
/// or when the cursor is short of `least`, where the sync last knew it to be, or with
/// [`Error::MovedMeanwhile`] when the database moved out of the library.
///
/// The cursor goes back only with a record of another `resets`, but for a record put back as it was
/// before, with the rows, by a backup restored into the live file, and one made at 0 by an earlier
/// build in the place of another such.
pub(crate) async fn check_turn(
    conn: &mut SqliteConnection,
    library: LibraryId,
    resets: i64,
    least: u64,
) -> Result<u64, Error> {
    let row = sqlx::query(
        "SELECT fault_kind, fault_seq, fault_other, resets, cursor FROM main.fongo_client_state
         WHERE library = ?",
    )
    .bind(&library.0[..])
    .fetch_optional(&mut *conn)
    .await?
    .ok_or(Error::MovedMeanwhile)?;
    if let Some(fault) = fault_of(row.try_get(0)?, row.try_get(1)?, row.try_get(2)?)? {
        return Err(Error::LogFault(fault));
    }
    let cursor = seq_of(row.try_get(4)?)?;
    if row.try_get::<i64, _>(3)? != resets || cursor < least {
        return Err(Error::ResolvedMeanwhile);
    }
    Ok(cursor)
}

/// Makes the record another, in the transaction that moves the cursor past the envelope at `seq`,
/// which the sync gives up because no two of its reads agreed: the fingerprint has a marker in the
/// place of its digest from there on, so a sync that began before and had its bytes would take the
/// log this one read for another. Returns `false`, changing nothing, where the stored position is
/// past the envelope already: another sync read it.
pub(crate) async fn give_up(
    conn: &mut SqliteConnection,
    library: LibraryId,
    seq: u64,
) -> Result<bool, Error> {
    let made = sqlx::query(
        "UPDATE main.fongo_client_state SET resets = resets + 1
          WHERE library = ? AND min(cursor, coalesce(anchor_seq, cursor)) < ?",
    )
    .bind(&library.0[..])
    .bind(as_i64(seq)?)
    .execute(&mut *conn)
    .await?
    .rows_affected();
    Ok(made == 1)
}

/// Stores `fault`, found by a sync that loaded `resets` and last knew the cursor at `least`, in a
/// transaction of its own, unless a fault is stored already, or one was resolved or an older copy
/// of the database put in its place since, as [`check_turn`] tells; returns the fault stored.
pub(crate) async fn record_fault(
    conn: &mut SqliteConnection,
    library: LibraryId,
    resets: i64,
    least: u64,
    fault: LogFault,
) -> Result<LogFault, Error> {
    let mut tx = writing(conn).await?;
    let stored = record_fault_in(&mut tx, library, resets, least, fault).await?;
    tx.commit().await?;
    stored.ok_or(Error::ResolvedMeanwhile)
}

/// [`record_fault`] in the caller's transaction; `None` when none is stored.
pub(crate) async fn record_fault_in(
    conn: &mut SqliteConnection,
    library: LibraryId,
    resets: i64,
    least: u64,
    fault: LogFault,
) -> Result<Option<LogFault>, Error> {
    let (kind, seq, other) = fault_columns(fault);
    sqlx::query(
        "UPDATE main.fongo_client_state SET fault_kind = ?1, fault_seq = ?2, fault_other = ?3
         WHERE library = ?4 AND fault_kind IS NULL AND resets = ?5 AND cursor >= ?6",
    )
    .bind(kind)
    .bind(as_i64(seq)?)
    .bind(other.map(as_i64).transpose()?)
    .bind(&library.0[..])
    .bind(resets)
    .bind(as_i64(least)?)
    .execute(&mut *conn)
    .await?;
    let row = sqlx::query(
        "SELECT fault_kind, fault_seq, fault_other FROM main.fongo_client_state WHERE library = ?",
    )
    .bind(&library.0[..])
    .fetch_one(&mut *conn)
    .await?;
    fault_of(row.try_get(0)?, row.try_get(1)?, row.try_get(2)?)
}

/// Whether an append of the envelope with `digest`, answered with `seq`, may reuse a position:
/// `seq` is at or before the stored cursor or a recorded append of this database, and no record
/// says this envelope was there. Positions up to where records began cannot be told and pass. It
/// is proof of nothing yet: the server may hold a copy of the envelope there, as when two syncs
/// appended it and their answers came back out of order.
pub(crate) async fn reused(
    conn: &mut SqliteConnection,
    library: LibraryId,
    seq: u64,
    digest: Digest32,
) -> Result<Option<LogFault>, Error> {
    let row = sqlx::query(
        "SELECT max(cursor, coalesce((SELECT max(seq) FROM main.fongo_client_appended
                                       WHERE library = ?1), 0)),
                tracked_from
         FROM main.fongo_client_state WHERE library = ?1",
    )
    .bind(&library.0[..])
    .fetch_one(&mut *conn)
    .await?;
    let read = seq_of(row.try_get(0)?)?;
    let tracked_from = seq_of(row.try_get(1)?)?;
    if seq > read || seq <= tracked_from {
        return Ok(None);
    }
    let at = as_i64(seq)?;
    let there = sqlx::query(
        "SELECT 1 FROM main.fongo_client_appended
          WHERE library = ?1 AND seq = ?2 AND (digest IS NULL OR digest = ?3)
         UNION ALL
         SELECT 1 FROM main.fongo_client_passed
          WHERE library = ?1 AND seq = ?2 AND (digest IS NULL OR digest = ?3)",
    )
    .bind(&library.0[..])
    .bind(at)
    .bind(&digest[..])
    .fetch_optional(&mut *conn)
    .await?
    .is_some();
    Ok((!there).then_some(LogFault::Reused {
        seq,
        furthest: read,
    }))
}

/// Records that an envelope with `digest`, covering the outbox through `through`, landed at `seq`.
pub(crate) async fn record_appended(
    conn: &mut SqliteConnection,
    library: LibraryId,
    seq: u64,
    through: i64,
    digest: Digest32,
) -> Result<(), Error> {
    sqlx::query(
        "INSERT OR REPLACE INTO main.fongo_client_appended (library, seq, through, digest)
         VALUES (?, ?, ?, ?)",
    )
    .bind(&library.0[..])
    .bind(as_i64(seq)?)
    .bind(through)
    .bind(&digest[..])
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Records that the envelope with `digest`, recorded where a later copy of it landed, is first in
/// the log at `seq`.
pub(crate) async fn land_at(
    conn: &mut SqliteConnection,
    library: LibraryId,
    digest: Digest32,
    seq: u64,
) -> Result<(), Error> {
    let through: Option<i64> = sqlx::query_scalar(
        "SELECT max(through) FROM main.fongo_client_appended WHERE library = ? AND digest = ?",
    )
    .bind(&library.0[..])
    .bind(&digest[..])
    .fetch_one(&mut *conn)
    .await?;
    if let Some(through) = through {
        sqlx::query("DELETE FROM main.fongo_client_appended WHERE library = ? AND digest = ?")
            .bind(&library.0[..])
            .bind(&digest[..])
            .execute(&mut *conn)
            .await?;
        record_appended(conn, library, seq, through, digest).await?;
    }
    Ok(())
}

/// Forgets the appends at or before `read`, returning the furthest outbox position they covered.
pub(crate) async fn read_past(
    conn: &mut SqliteConnection,
    library: LibraryId,
    read: u64,
) -> Result<Option<i64>, Error> {
    let read = as_i64(read)?;
    let through: Option<i64> = sqlx::query_scalar(
        "SELECT max(through) FROM main.fongo_client_appended WHERE library = ? AND seq <= ?",
    )
    .bind(&library.0[..])
    .bind(read)
    .fetch_one(&mut *conn)
    .await?;
    if through.is_some() {
        for sql in [
            "INSERT OR REPLACE INTO main.fongo_client_passed (library, seq, digest)
             SELECT library, seq, digest FROM main.fongo_client_appended
              WHERE library = ?1 AND seq <= ?2",
            "DELETE FROM main.fongo_client_appended WHERE library = ?1 AND seq <= ?2",
        ] {
            sqlx::query(sql)
                .bind(&library.0[..])
                .bind(read)
                .execute(&mut *conn)
                .await?;
        }
        let oldest_kept: Option<i64> = sqlx::query_scalar(
            "SELECT seq FROM main.fongo_client_passed WHERE library = ?
             ORDER BY seq DESC LIMIT 1 OFFSET ?",
        )
        .bind(&library.0[..])
        .bind(PASSED_KEPT)
        .fetch_optional(&mut *conn)
        .await?;
        if let Some(forgotten) = oldest_kept {
            sqlx::query(
                "UPDATE main.fongo_client_state SET tracked_from = max(tracked_from, ?2)
                 WHERE library = ?1",
            )
            .bind(&library.0[..])
            .bind(forgotten)
            .execute(&mut *conn)
            .await?;
            sqlx::query("DELETE FROM main.fongo_client_passed WHERE library = ? AND seq <= ?")
                .bind(&library.0[..])
                .bind(forgotten)
                .execute(&mut *conn)
                .await?;
        }
    }
    Ok(through)
}

/// Whether an envelope is recorded as being sent, by this sync or another.
pub(crate) async fn sending(
    conn: &mut SqliteConnection,
    library: LibraryId,
) -> Result<bool, Error> {
    Ok(sqlx::query_scalar(
        "SELECT sending_envelope IS NOT NULL FROM main.fongo_client_state WHERE library = ?",
    )
    .bind(&library.0[..])
    .fetch_optional(&mut *conn)
    .await?
    .unwrap_or(false))
}

/// Whether `envelope` is still the one recorded as being sent.
pub(crate) async fn still_sending(
    conn: &mut SqliteConnection,
    library: LibraryId,
    envelope: &[u8],
) -> Result<bool, Error> {
    Ok(sqlx::query(
        "SELECT 1 FROM main.fongo_client_state WHERE library = ? AND sending_envelope = ?",
    )
    .bind(&library.0[..])
    .bind(envelope)
    .fetch_optional(&mut *conn)
    .await?
    .is_some())
}

/// Whether the database has a record of where an envelope with `digest` landed, which every sync
/// that ends one as sent leaves, in the transaction that takes its changes out of the outbox.
pub(crate) async fn landed(
    conn: &mut SqliteConnection,
    library: LibraryId,
    digest: Digest32,
) -> Result<bool, Error> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM main.fongo_client_appended
                         WHERE library = ?1 AND digest = ?2)
             OR EXISTS (SELECT 1 FROM main.fongo_client_passed
                         WHERE library = ?1 AND digest = ?2)",
    )
    .bind(&library.0[..])
    .bind(&digest[..])
    .fetch_one(&mut *conn)
    .await?)
}

/// What the database knows of an envelope this device signed: where a sync appended it, or the
/// outbox position it covers if it is the one recorded as being sent.
pub(crate) enum Known {
    Appended(Vec<u64>),
    Sending(i64),
}

pub(crate) async fn known(
    conn: &mut SqliteConnection,
    library: LibraryId,
    digest: Digest32,
    envelope: &[u8],
) -> Result<Option<Known>, Error> {
    let seqs: Vec<i64> = sqlx::query_scalar(
        "SELECT seq FROM main.fongo_client_appended WHERE library = ? AND digest = ? ORDER BY seq",
    )
    .bind(&library.0[..])
    .bind(&digest[..])
    .fetch_all(&mut *conn)
    .await?;
    if !seqs.is_empty() {
        let seqs = seqs.into_iter().map(seq_of).collect::<Result<_, _>>()?;
        return Ok(Some(Known::Appended(seqs)));
    }
    let through: Option<i64> = sqlx::query_scalar(
        "SELECT sending_through FROM main.fongo_client_state WHERE library = ? AND sending_envelope = ?",
    )
    .bind(&library.0[..])
    .bind(envelope)
    .fetch_optional(&mut *conn)
    .await?
    .flatten();
    Ok(through.map(Known::Sending))
}

/// The stored fingerprint and its position.
pub(crate) async fn stored_chain(
    conn: &mut SqliteConnection,
    library: LibraryId,
) -> Result<(u64, Digest32), Error> {
    let row = sqlx::query("SELECT chain_seq, chain FROM main.fongo_client_state WHERE library = ?")
        .bind(&library.0[..])
        .fetch_one(&mut *conn)
        .await?;
    chain_of(library, row.try_get(0)?, row.try_get(1)?)
}

/// Records `sending` as being sent, unless an envelope already is.
pub(crate) async fn record_sending(
    conn: &mut SqliteConnection,
    library: LibraryId,
    sending: &Sending,
) -> Result<(), Error> {
    let recorded = sqlx::query(
        "UPDATE main.fongo_client_state
         SET sending_through = ?, sending_envelope = ?, sending_after = ?, sending_claims = ?
         WHERE library = ? AND sending_envelope IS NULL",
    )
    .bind(sending.through)
    .bind(&sending.envelope[..])
    .bind(sending.after.map(as_i64).transpose()?)
    .bind(sending.claims.as_deref().map(ids_bytes))
    .bind(&library.0[..])
    .execute(&mut *conn)
    .await?
    .rows_affected();
    if recorded != 1 {
        return Err(corrupt("an envelope was already recorded as being sent"));
    }
    Ok(())
}

/// Records the ids `envelope`, recorded as being sent, claims, where it is still the one.
pub(crate) async fn record_claims(
    conn: &mut SqliteConnection,
    library: LibraryId,
    envelope: &[u8],
    claims: &[BlobId],
) -> Result<(), Error> {
    sqlx::query(
        "UPDATE main.fongo_client_state SET sending_claims = ?
         WHERE library = ? AND sending_envelope = ?",
    )
    .bind(ids_bytes(claims))
    .bind(&library.0[..])
    .bind(envelope)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Forgets `envelope` as being sent; another envelope recorded since stays. Returns whether it was
/// recorded.
pub(crate) async fn clear_sending(
    conn: &mut SqliteConnection,
    library: LibraryId,
    envelope: &[u8],
) -> Result<bool, Error> {
    let cleared = sqlx::query(
        "UPDATE main.fongo_client_state
         SET sending_through = NULL, sending_envelope = NULL, sending_after = NULL,
             sending_claims = NULL
         WHERE library = ? AND sending_envelope = ?",
    )
    .bind(&library.0[..])
    .bind(envelope)
    .execute(&mut *conn)
    .await?
    .rows_affected();
    Ok(cleared > 0)
}

/// Records where the pull stopped at a later version's envelope, or before one no two reads of
/// which agreed, unless the stored position is already past it, and forgets a recorded stop the
/// stored position has passed: the cursor, or this build's position where a build that keeps no
/// digest moved the cursor past it. Written after the cursor, so that a stop another sync recorded
/// further on stays.
pub(crate) async fn record_stop(
    conn: &mut SqliteConnection,
    library: LibraryId,
    stopped: Option<(u64, Digest32)>,
) -> Result<(), Error> {
    let seq = stopped.map(|(seq, _)| as_i64(seq)).transpose()?;
    sqlx::query(
        "UPDATE main.fongo_client_state SET
            stopped_seq = CASE WHEN ?1 > min(cursor, coalesce(anchor_seq, cursor)) THEN ?1
                               WHEN stopped_seq <= min(cursor, coalesce(anchor_seq, cursor))
                               THEN NULL ELSE stopped_seq END,
            stopped_digest = CASE WHEN ?1 > min(cursor, coalesce(anchor_seq, cursor)) THEN ?2
                                  WHEN stopped_seq <= min(cursor, coalesce(anchor_seq, cursor))
                                  THEN NULL ELSE stopped_digest END
         WHERE library = ?3",
    )
    .bind(seq)
    .bind(stopped.map(|(_, digest)| digest.to_vec()))
    .bind(&library.0[..])
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Forgets an envelope to step past once the pull has read through it.
pub(crate) async fn clear_passing(
    conn: &mut SqliteConnection,
    library: LibraryId,
    read: u64,
) -> Result<(), Error> {
    sqlx::query(
        "UPDATE main.fongo_client_state SET passing_seq = NULL, passing_digest = NULL
         WHERE library = ? AND passing_seq <= ?",
    )
    .bind(&library.0[..])
    .bind(as_i64(read)?)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Lets the next sync step past the envelope its pull stopped at, at `seq` with bytes whose
/// SHA-256 is `digest`, as [`crate::Newer`] gives them: that envelope is skipped as
/// [`crate::Refusal::SteppedPast`] and the pull reads on. Fails with [`Error::NotStoppedAt`],
/// changing nothing, unless the last sync stopped at exactly that envelope and nothing has read
/// past it since.
///
/// This gives up that envelope's changes on this device for good: a build that could read them
/// does not go back for them. Offer it only on the user's say, for an envelope no build is
/// expected to read, such as one whose bytes were damaged.
///
/// It applies to a stop of every [`crate::Unknown`] kind. The next sync still reads the envelope
/// first: if it can now read it, because this device has since learned the key of its epoch, it
/// applies it and steps past nothing. Bytes other than those named are never stepped past: should
/// the server hold other bytes there, against the rule that bytes once served never change, a
/// device stopped before them reads them as any envelope, and one that stepped past the damaged
/// bytes, whose cursor they are then, finds [`crate::LogFault::Rewritten`].
pub async fn step_past(
    conn: &mut SqliteConnection,
    library: LibraryId,
    seq: u64,
    digest: [u8; 32],
) -> Result<(), Error> {
    let not_there = Error::NotStoppedAt { seq };
    if !matches!(layout(conn).await?, Layout::Current) {
        return Err(not_there);
    }
    let mut tx = writing(conn).await?;
    let found = sqlx::query(
        "UPDATE main.fongo_client_state SET passing_seq = stopped_seq, passing_digest = stopped_digest
         WHERE library = ? AND stopped_seq = ? AND stopped_digest = ?
           AND min(cursor, coalesce(anchor_seq, cursor)) = ? - 1",
    )
    .bind(&library.0[..])
    .bind(as_i64(seq)?)
    .bind(&digest[..])
    .bind(as_i64(seq)?)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if found != 1 {
        tx.rollback().await?;
        return Err(not_there);
    }
    tx.commit().await?;
    Ok(())
}

/// The sequence number of the last envelope in `library`'s log that this database has applied or
/// knows it wrote; 0 before the first sync, and where the kernel is not installed. Where a build of
/// the client that keeps no digest of the envelope at the cursor moved the cursor past where this
/// build last stored it, this is where this build stored it, from which its syncs read on, so that
/// [`crate::worth_syncing`] says a sync is worth running until they have read that far. Fails, as
/// the kernel's own calls do, where its tables are of a layout other than the one this build uses,
/// and where the client's own tables are of a later layout than this build's.
pub async fn cursor(conn: &mut SqliteConnection, library: LibraryId) -> Result<u64, Error> {
    // One transaction, so the checks and the read see one state of the database.
    let mut tx = reading(conn).await?;
    let cursor = read_cursor(&mut tx, library).await;
    tx.rollback().await?;
    u64::try_from(cursor?.unwrap_or(0)).map_err(|_| corrupt("the cursor is negative"))
}

/// The stored fault, read in one transaction; `None` with no client tables.
pub(crate) async fn read_fault(
    conn: &mut SqliteConnection,
    library: LibraryId,
) -> Result<Option<LogFault>, Error> {
    let mut tx = reading(conn).await?;
    let read = async {
        if !matches!(layout(&mut tx).await?, Layout::Current) {
            return Ok(None);
        }
        let row = sqlx::query(
            "SELECT fault_kind, fault_seq, fault_other FROM main.fongo_client_state WHERE library = ?",
        )
        .bind(&library.0[..])
        .fetch_optional(&mut *tx)
        .await?;
        match row {
            Some(row) => fault_of(row.try_get(0)?, row.try_get(1)?, row.try_get(2)?),
            None => Ok(None),
        }
    }
    .await;
    tx.rollback().await?;
    read
}

/// The stored fingerprint and its position, read in one transaction; the empty log's with no
/// client tables, and position 0 on tables of an earlier layout, which kept none.
pub(crate) async fn read_chain(
    conn: &mut SqliteConnection,
    library: LibraryId,
) -> Result<(u64, Digest32), Error> {
    let mut tx = reading(conn).await?;
    let read = async {
        if !matches!(layout(&mut tx).await?, Layout::Current) {
            return Ok((0, chain_start(library)));
        }
        let row =
            sqlx::query("SELECT chain_seq, chain FROM main.fongo_client_state WHERE library = ?")
                .bind(&library.0[..])
                .fetch_optional(&mut *tx)
                .await?;
        match row {
            Some(row) => chain_of(library, row.try_get(0)?, row.try_get(1)?),
            None => Ok((0, chain_start(library))),
        }
    }
    .await;
    tx.rollback().await?;
    read
}

/// Whether a content was ever kept as one no envelope named: only then is there a table of them.
pub(crate) async fn has_unsent(conn: &mut SqliteConnection) -> Result<bool, Error> {
    exists(conn, "fongo_client_unsent").await
}

/// Forgets every content kept as one no envelope named.
pub(crate) async fn forget_unsent(
    conn: &mut SqliteConnection,
    library: LibraryId,
) -> Result<(), Error> {
    if has_unsent(conn).await? {
        sqlx::query("DELETE FROM main.fongo_client_unsent WHERE library = ?")
            .bind(&library.0[..])
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}

/// [`crate::resend_all`] once the connection is checked.
pub(crate) async fn resend_all(
    conn: &mut SqliteConnection,
    replica: &fongo_sync_sqlite::Replica,
    library: LibraryId,
) -> Result<usize, Error> {
    if !matches!(layout(conn).await?, Layout::Current) {
        return Err(Error::NoLogFault);
    }
    let mut tx = writing(conn).await?;
    let reset = sqlx::query(
        "UPDATE main.fongo_client_state SET
            cursor = 0, anchor = NULL, anchor_seq = 0, chain_seq = 0, chain = NULL,
            sending_through = NULL, sending_envelope = NULL, sending_after = NULL,
            sending_claims = NULL,
            stopped_seq = NULL, stopped_digest = NULL,
            fault_kind = NULL, fault_seq = NULL, fault_other = NULL,
            resets = resets + 1, tracked_from = 0, skipped = coalesce(skipped, 0),
            settled_sent = 0
         WHERE library = ? AND fault_kind IS NOT NULL",
    )
    .bind(&library.0[..])
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if reset != 1 {
        tx.rollback().await?;
        return Err(Error::NoLogFault);
    }
    for sql in [
        "DELETE FROM main.fongo_client_appended WHERE library = ?",
        "DELETE FROM main.fongo_client_passed WHERE library = ?",
        "DELETE FROM main.fongo_client_retiring WHERE library = ?",
    ] {
        sqlx::query(sql)
            .bind(&library.0[..])
            .execute(&mut *tx)
            .await?;
    }
    forget_unsent(&mut tx, library).await?;
    let sent = replica.resend(&mut tx).await?;
    tx.commit().await?;
    Ok(sent)
}

/// The keys of the library's devices that the server last listed to `device`. What is no key, as in
/// a damaged database, is passed over.
pub(crate) async fn listed(
    conn: &mut SqliteConnection,
    library: LibraryId,
    device: DeviceId,
) -> Result<Vec<VerifyingKey>, Error> {
    let keys: Vec<Vec<u8>> = sqlx::query_scalar(
        "SELECT CAST(key AS BLOB) FROM main.fongo_client_listed WHERE library = ? AND device = ?",
    )
    .bind(&library.0[..])
    .bind(&device.0[..])
    .fetch_all(&mut *conn)
    .await?;
    Ok(keys
        .iter()
        .filter_map(|key| VerifyingKey::from_bytes(key.as_slice().try_into().ok()?).ok())
        .collect())
}

/// Keeps `keys`, the devices of the library as the server listed them to `device`, in place of what
/// it listed before, to this device or to another this database was.
pub(crate) async fn keep_listed(
    conn: &mut SqliteConnection,
    library: LibraryId,
    device: DeviceId,
    keys: &[VerifyingKey],
) -> Result<(), Error> {
    sqlx::query("DELETE FROM main.fongo_client_listed WHERE library = ?")
        .bind(&library.0[..])
        .execute(&mut *conn)
        .await?;
    for key in keys {
        sqlx::query(
            "INSERT OR IGNORE INTO main.fongo_client_listed (library, device, key) VALUES (?, ?, ?)",
        )
        .bind(&library.0[..])
        .bind(&device.0[..])
        .bind(&key.as_bytes()[..])
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// Moves this database's record from library `from` to `to`, in one transaction, records that it
/// moved from `from`, and puts every change the replica keeps in its outbox again; see
/// [`crate::move_to_library`]. Changes nothing where no record of `from` is kept, where it moved
/// from `from` to `to` already, or where `from` is `to`; refuses a move from a library it left for
/// another, and, with `read`, one of another record than that, or whose log was read to elsewhere
/// than there.
pub(crate) async fn move_library(
    conn: &mut SqliteConnection,
    replica: &fongo_sync_sqlite::Replica,
    from: LibraryId,
    to: LibraryId,
    read: Option<Read>,
) -> Result<usize, Error> {
    match layout(conn).await? {
        _ if from == to => return Ok(0),
        Layout::None => return Ok(0),
        Layout::Current => {}
        _ => prepare(conn).await?,
    }
    let mut tx = writing(conn).await?;
    let left = from;
    let (from, to) = (&from.0[..], &to.0[..]);
    let moved: Option<Vec<u8>> =
        sqlx::query_scalar("SELECT moved_to FROM main.fongo_client_moved WHERE library = ?")
            .bind(from)
            .fetch_optional(&mut *tx)
            .await?;
    if let Some(moved) = moved {
        tx.rollback().await?;
        return match moved_away(moved)? {
            Error::MovedAway { to: there } if there.0[..] == *to => Ok(0),
            refused => Err(refused),
        };
    }
    let record: Option<i64> =
        sqlx::query_scalar("SELECT resets FROM main.fongo_client_state WHERE library = ?")
            .bind(from)
            .fetch_optional(&mut *tx)
            .await?;
    let Some(record) = record else {
        tx.rollback().await?;
        return Ok(0);
    };
    // What was read since the check may name files it did not look for, and a check of another
    // database looked for none of this one's.
    if let Some(read) = read
        && (Read {
            cursor: cursor(&mut tx, left).await?,
            record,
        }) != read
    {
        tx.rollback().await?;
        return Err(Error::WouldLose {
            changes: 0,
            files: 0,
            unread: None,
        });
    }
    // Reported by the next sync of `to`; the refusals with their places in `from`'s log.
    for sql in [
        "UPDATE main.fongo_client_conflicts SET library = ?1 WHERE library = ?2",
        "UPDATE main.fongo_client_refused SET library = ?1 WHERE library = ?2",
    ] {
        sqlx::query(sql)
            .bind(to)
            .bind(from)
            .execute(&mut *tx)
            .await?;
    }
    // Blobs are named by the library's key, so each download starts over under `to`.
    sqlx::query(
        "INSERT INTO main.fongo_client_downloads (library, hash, size, queued_at, requested)
         SELECT ?1, hash, size, queued_at, requested FROM main.fongo_client_downloads WHERE library = ?2
         ON CONFLICT (library, hash, size)
         DO UPDATE SET requested = max(requested, excluded.requested)",
    )
    .bind(to)
    .bind(from)
    .execute(&mut *tx)
    .await?;
    for sql in [
        "DELETE FROM main.fongo_client_state WHERE library = ?",
        "DELETE FROM main.fongo_client_appended WHERE library = ?",
        "DELETE FROM main.fongo_client_passed WHERE library = ?",
        "DELETE FROM main.fongo_client_unclaimed WHERE library = ?",
        "DELETE FROM main.fongo_client_retiring WHERE library = ?",
        "DELETE FROM main.fongo_client_uploads WHERE library = ?",
        "DELETE FROM main.fongo_client_downloads WHERE library = ?",
        "DELETE FROM main.fongo_client_named WHERE library = ?",
        "DELETE FROM main.fongo_client_listed WHERE library = ?",
    ] {
        sqlx::query(sql).bind(from).execute(&mut *tx).await?;
    }
    // The state now holds changes from outside `to`'s log, so it is never judged by that log.
    sqlx::query("DELETE FROM main.fongo_client_retiring WHERE library = ?")
        .bind(to)
        .execute(&mut *tx)
        .await?;
    if has_unsent(&mut tx).await? {
        sqlx::query("DELETE FROM main.fongo_client_unsent WHERE library IN (?, ?)")
            .bind(from)
            .bind(to)
            .execute(&mut *tx)
            .await?;
    }
    // Moved back to a library it left, the database syncs it again; one it left for `from` it
    // left for `to` now.
    sqlx::query("DELETE FROM main.fongo_client_moved WHERE library = ?")
        .bind(to)
        .execute(&mut *tx)
        .await?;
    for sql in [
        "UPDATE main.fongo_client_moved SET moved_to = ?1 WHERE moved_to = ?2",
        "INSERT INTO main.fongo_client_moved (library, moved_to) VALUES (?2, ?1)",
    ] {
        sqlx::query(sql)
            .bind(to)
            .bind(from)
            .execute(&mut *tx)
            .await?;
    }
    sqlx::query("INSERT OR IGNORE INTO main.fongo_client_state (library, resets) VALUES (?, ?)")
        .bind(to)
        .bind(first_resets()?)
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "UPDATE main.fongo_client_state SET
            rescan = 1, skipped = coalesce(skipped, 0), resets = resets + 1
         WHERE library = ?",
    )
    .bind(to)
    .execute(&mut *tx)
    .await?;
    let sent = replica.resend(&mut tx).await?;
    tx.commit().await?;
    Ok(sent)
}

async fn read_cursor(
    conn: &mut SqliteConnection,
    library: LibraryId,
) -> Result<Option<i64>, Error> {
    if !fongo_sync_sqlite::installed(conn).await? {
        return Ok(None);
    }
    check(conn).await?;
    if !exists(conn, "fongo_client_state").await? {
        return Ok(None);
    }
    let sql = match layout(conn).await? {
        Layout::Three
        | Layout::Four
        | Layout::Five
        | Layout::Six
        | Layout::Seven
        | Layout::Eight
        | Layout::Current => {
            "SELECT CASE WHEN anchor_seq < cursor AND chain_seq <= anchor_seq THEN anchor_seq
                         ELSE cursor END
             FROM main.fongo_client_state WHERE library = ?"
        }
        _ => "SELECT cursor FROM main.fongo_client_state WHERE library = ?",
    };
    Ok(sqlx::query_scalar(sql)
        .bind(&library.0[..])
        .fetch_optional(&mut *conn)
        .await?)
}
