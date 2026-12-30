//! The durable queues of files to upload and to download, and what they say of a file.
//!
//! A row is keyed by content and size. Queueing a file again makes its row due at once, counts the
//! queueing in `added` and keeps `tries`; a run that acts on a row it read deletes it only while
//! `added` is what it read, so a file queued again meanwhile stays. A download row exists only for
//! a content fetched automatically or one the application asked for with [`crate::fetch`].

use std::collections::{HashMap, HashSet};

use fongo_sync_protocol::api::BlobInfo;
use fongo_sync_protocol::{ContentHash, FileRef, LibraryId};
use sqlx::{AssertSqlSafe, Row, SqliteConnection};

use crate::begin::reading;
use crate::error::Error;
use crate::state::{self, FileQueues, corrupt};
use crate::transfer::DAY;

/// Why a file waits, as [`FileStatus`] gives it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FileRefusal {
    /// The server did not offer files when this device last asked.
    NotOffered,
    /// The library is not entitled to store files: uploads stop, downloads go on.
    NotEntitled,
    /// The library is over its allowance of stored bytes.
    OverAllowance,
    /// The library has no room for another record.
    LibraryFull,
    /// The file is larger than the server or the stream format allows.
    TooLarge,
    /// The server holds no complete blob of the file: not uploaded yet, rightly deleted, or lost.
    /// On a file waiting to be uploaded, this device's store does not hold it either, and has not
    /// for a day or more: see [`FileStatus::ToUpload`].
    NotOnServer,
    /// What the server served for the file failed verification. It is never shown, and is tried
    /// again after a backoff of up to a week, or at once by [`crate::fetch`]. A blob completed
    /// with other content under the file's reference stays so: this version of the protocol has
    /// no way to replace a complete blob. A member of the library holding its key can complete a
    /// blob so; then a device that let go of its copy because the server said it held the file
    /// complete cannot get the file back.
    Damaged,
    /// The application's store does not hold the bytes the reference names.
    NotHeld,
}

impl FileRefusal {
    pub(crate) fn code(self) -> Option<i64> {
        Some(match self {
            FileRefusal::NotOffered => return None,
            FileRefusal::NotEntitled => 1,
            FileRefusal::OverAllowance => 2,
            FileRefusal::LibraryFull => 3,
            FileRefusal::TooLarge => 4,
            FileRefusal::NotOnServer => 5,
            FileRefusal::Damaged => 6,
            FileRefusal::NotHeld => 7,
        })
    }

    pub(crate) fn of_code(code: Option<i64>) -> Result<Option<FileRefusal>, Error> {
        Ok(Some(match code {
            None => return Ok(None),
            Some(1) => FileRefusal::NotEntitled,
            Some(2) => FileRefusal::OverAllowance,
            Some(3) => FileRefusal::LibraryFull,
            Some(4) => FileRefusal::TooLarge,
            Some(5) => FileRefusal::NotOnServer,
            Some(6) => FileRefusal::Damaged,
            Some(7) => FileRefusal::NotHeld,
            Some(_) => return Err(corrupt("a queued file's refusal is of no known kind")),
        }))
    }
}

/// What the client's queues say of a file, as [`file_status`] reads them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FileStatus {
    /// In no queue: held (the store says), not wanted, or fetched on demand and not asked for.
    Idle,
    /// Waiting to be uploaded, with the last refusal, if any.
    ///
    /// With [`FileRefusal::NotOnServer`], the state names a file that neither the server nor this
    /// device's store holds: an [`upload`](crate::upload) found it so twice, a day or more apart.
    /// Unless another device holds it, which then uploads it, or the server gets it back, the file
    /// is lost: tell the user which. It is said until an upload finds the file on the server or in
    /// the store, or the state stops naming it. A download of the file that waits is reported
    /// instead.
    ToUpload { refused: Option<FileRefusal> },
    /// Waiting to be downloaded: `chunks_done` of `chunks` are written and durable, whether
    /// [`crate::fetch`] asked for it, and the last refusal, if any.
    ToDownload {
        chunks_done: u64,
        chunks: u64,
        requested: bool,
        refused: Option<FileRefusal>,
    },
    /// Another run is downloading the file now, `chunks_done` of `chunks` so far: only
    /// [`crate::fetch`] and [`crate::finish_download`] report this when leaving a file to that run.
    Downloading { chunks_done: u64, chunks: u64 },
}

/// The queues' two tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Queue {
    Uploads,
    Downloads,
}

impl Queue {
    fn name(self) -> &'static str {
        match self {
            Queue::Uploads => "fongo_client_uploads",
            Queue::Downloads => "fongo_client_downloads",
        }
    }

    fn order(self) -> &'static str {
        match self {
            Queue::Uploads => "queued_at, hash, size",
            Queue::Downloads => "requested DESC, size, queued_at, hash",
        }
    }

    pub(crate) async fn index_transfer_order(
        self,
        conn: &mut SqliteConnection,
    ) -> Result<(), Error> {
        // Existing layout-seven queues gain the recovery index on their
        // next download. Offline listings must also work on read-only stores.
        if self == Queue::Downloads {
            sqlx::query(state::DOWNLOAD_PARTIALS)
                .execute(&mut *conn)
                .await?;
        }
        let table = self.name();
        for (suffix, condition) in [
            ("free_ready", "lease_owner IS NULL AND retry_at <= 0"),
            ("free_retries", "lease_owner IS NULL AND retry_at > 0"),
            ("held_order", "lease_owner IS NOT NULL"),
        ] {
            sqlx::query(AssertSqlSafe(format!(
                "CREATE INDEX IF NOT EXISTS main.{table}_{suffix}
                    ON {table} (library, {}) WHERE {condition}",
                self.order()
            )))
            .execute(&mut *conn)
            .await?;
        }
        sqlx::query(AssertSqlSafe(format!(
            "CREATE INDEX IF NOT EXISTS main.{table}_leases
                ON {table} (library, lease_until) WHERE lease_owner IS NOT NULL"
        )))
        .execute(&mut *conn)
        .await?;
        Ok(())
    }
}

pub(crate) fn size_of(file: &FileRef) -> Result<i64, Error> {
    i64::try_from(file.size).map_err(|_| corrupt("a file's size exceeds i64"))
}

pub(crate) fn at(now: u64) -> i64 {
    i64::try_from(now).unwrap_or(i64::MAX)
}

/// What tells a row of the upload queue that is no upload, but the record that the look at the
/// contents the state refers to found one neither on the server nor in the store: no upload is
/// ever refused so. `queued_at` is when it was first found so, and `tries` is [`ABSENT`],
/// [`LOST`] or [`TOLD`], which it stays while the look takes it for an upload again. It comes due a
/// day after each look, when the next look takes it up again, so that a build that knows no such
/// record tries it as an upload.
fn absent_sql() -> String {
    let absent = FileRefusal::NotOnServer.code().expect("stored refusal");
    format!("(heal = 1 AND refusal IS {absent})")
}

/// The `tries` of a record of a file found nowhere, for less than a day as far as was seen. Below
/// 0, as no count of failures is, so that an upload that failed before its file was found nowhere
/// is not taken for a file reported.
const ABSENT: i64 = -1;
/// That of one found so again a day or more later, and in no run's report yet.
const LOST: i64 = -2;
/// That of one a run reported.
const TOLD: i64 = -3;

/// Queues `files` in `queue`, in the caller's transaction; `requested` marks a download asked for,
/// and never unmarks one. An upload queued so is kept until the server holds its file, whoever
/// queued it before.
pub(crate) async fn add(
    conn: &mut SqliteConnection,
    queue: Queue,
    library: LibraryId,
    files: &[FileRef],
    now: u64,
    requested: bool,
) -> Result<(), Error> {
    // Start each upload at a fresh version. Deleting and recreating a row within
    // one clock tick must not reuse the version seen by a pending server query.
    // Keep the high bits clear for subsequent increments.
    let absent = absent_sql();
    let sql = match queue {
        Queue::Uploads => format!(
            "INSERT INTO main.fongo_client_uploads (library, hash, size, queued_at, added)
             VALUES (?, ?, ?, ?, random() & 0x3fffffffffffffff)
             ON CONFLICT (library, hash, size) DO UPDATE SET added = added + 1, retry_at = 0,
                heal = 0, tries = max(tries, 0),
                refusal = CASE WHEN {absent} THEN NULL ELSE refusal END"
        ),
        Queue::Downloads => {
            "INSERT INTO main.fongo_client_downloads (library, hash, size, queued_at, requested)
             VALUES (?, ?, ?, ?, ?)
             ON CONFLICT (library, hash, size) DO UPDATE SET added = added + 1, retry_at = 0,
                requested = max(requested, excluded.requested)"
                .to_owned()
        }
    };
    for file in files {
        let mut q = sqlx::query(AssertSqlSafe(sql.as_str()))
            .bind(&library.0[..])
            .bind(&file.hash.0[..])
            .bind(size_of(file)?)
            .bind(at(now));
        if queue == Queue::Downloads {
            q = q.bind(requested);
        }
        q.execute(&mut *conn).await?;
    }
    Ok(())
}

/// Queues for upload, as only the look at the contents the state refers to does, those of `files`
/// not queued already, in the caller's transaction: a row queued already keeps its wait, its
/// refusal and its mark. The record of one found nowhere before becomes its upload.
pub(crate) async fn add_heals(
    conn: &mut SqliteConnection,
    library: LibraryId,
    files: &[FileRef],
    now: u64,
) -> Result<(), Error> {
    // What the record says stays, as the store may turn out not to hold the bytes after all.
    let sql = format!(
        "INSERT INTO main.fongo_client_uploads (library, hash, size, queued_at, heal, added)
         VALUES (?, ?, ?, ?, 1, random() & 0x3fffffffffffffff)
         ON CONFLICT (library, hash, size) DO UPDATE SET added = added + 1, retry_at = 0,
            refusal = NULL WHERE {}",
        absent_sql()
    );
    for file in files {
        sqlx::query(AssertSqlSafe(sql.as_str()))
            .bind(&library.0[..])
            .bind(&file.hash.0[..])
            .bind(size_of(file)?)
            .bind(at(now))
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}

/// Records, in the caller's transaction, that the look at `now` found `file`, which the state
/// refers to, neither on the server nor in the store. An upload queued meanwhile stands. It is to be
/// reported from a day after it was first found so, which leaves the device that named it a day to
/// upload it.
pub(crate) async fn add_absent(
    conn: &mut SqliteConnection,
    library: LibraryId,
    file: &FileRef,
    now: u64,
) -> Result<(), Error> {
    sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO main.fongo_client_uploads
                (library, hash, size, queued_at, retry_at, refusal, tries, heal, added)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, {ABSENT}, 1, random() & 0x3fffffffffffffff)
         ON CONFLICT (library, hash, size) DO UPDATE SET retry_at = excluded.retry_at,
            queued_at = min(queued_at, excluded.queued_at) WHERE {}",
        absent_sql()
    )))
    .bind(&library.0[..])
    .bind(&file.hash.0[..])
    .bind(size_of(file)?)
    .bind(at(now))
    .bind(at(now.saturating_add(DAY)))
    .bind(FileRefusal::NotOnServer.code())
    .execute(&mut *conn)
    .await?;
    mark_lost(conn, library, file, now).await
}

/// Marks the record of `file` as found nowhere, if there is one, as [`LOST`] from a day after it was
/// first found so, for [`tell_lost`] to report.
async fn mark_lost(
    conn: &mut SqliteConnection,
    library: LibraryId,
    file: &FileRef,
    now: u64,
) -> Result<(), Error> {
    sqlx::query(AssertSqlSafe(format!(
        "UPDATE main.fongo_client_uploads SET tries = {LOST}
          WHERE library = ? AND hash = ? AND size = ? AND tries = {ABSENT} AND queued_at <= ?
            AND {}",
        absent_sql()
    )))
    .bind(&library.0[..])
    .bind(&file.hash.0[..])
    .bind(size_of(file)?)
    .bind(at(now.saturating_sub(DAY)))
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The files found nowhere that no run reported yet.
pub(crate) async fn lost(
    conn: &mut SqliteConnection,
    library: LibraryId,
) -> Result<Vec<FileRef>, Error> {
    let rows: Vec<(Vec<u8>, i64)> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT hash, size FROM main.fongo_client_uploads
          WHERE library = ? AND tries = {LOST} AND {}",
        absent_sql()
    )))
    .bind(&library.0[..])
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|(hash, size)| file_of(hash, size))
        .collect()
}

/// Counts `file`, one of [`lost`], as reported, in the caller's transaction. Returns whether it was
/// still to be.
pub(crate) async fn tell_lost(
    conn: &mut SqliteConnection,
    library: LibraryId,
    file: &FileRef,
) -> Result<bool, Error> {
    let told = sqlx::query(AssertSqlSafe(format!(
        "UPDATE main.fongo_client_uploads SET tries = {TOLD}
          WHERE library = ? AND hash = ? AND size = ? AND tries = {LOST} AND {}",
        absent_sql()
    )))
    .bind(&library.0[..])
    .bind(&file.hash.0[..])
    .bind(size_of(file)?)
    .execute(&mut *conn)
    .await?
    .rows_affected();
    Ok(told == 1)
}

/// Forgets, in the caller's transaction, that `file` was found nowhere: it is back, or the state
/// no longer refers to it.
pub(crate) async fn forget_absent(
    conn: &mut SqliteConnection,
    library: LibraryId,
    file: &FileRef,
) -> Result<(), Error> {
    sqlx::query(AssertSqlSafe(format!(
        "DELETE FROM main.fongo_client_uploads
          WHERE library = ? AND hash = ? AND size = ? AND {}",
        absent_sql()
    )))
    .bind(&library.0[..])
    .bind(&file.hash.0[..])
    .bind(size_of(file)?)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Turns the upload of `row`, which only the look queued and whose bytes the store turned out not
/// to hold, into the record [`add_absent`] makes, and lets go of `token`'s hold on it. One made of
/// such a record goes on as that one; any other begins now, whatever it failed of before. One
/// renewed or taken over meanwhile stands.
pub(crate) async fn upload_absent(
    conn: &mut SqliteConnection,
    library: LibraryId,
    row: &Queued,
    now: u64,
    token: &[u8; 16],
) -> Result<(), Error> {
    let turned = sqlx::query(AssertSqlSafe(format!(
        "UPDATE main.fongo_client_uploads
            SET refusal = ?1, queued_at = CASE WHEN tries < 0 THEN queued_at ELSE ?8 END,
                tries = CASE WHEN tries < 0 THEN tries ELSE {ABSENT} END, retry_at = ?2,
                lease_owner = NULL, lease_until = 0
          WHERE library = ?3 AND hash = ?4 AND size = ?5 AND added = ?6 AND lease_owner IS ?7
            AND heal = 1"
    )))
    .bind(FileRefusal::NotOnServer.code())
    .bind(at(now.saturating_add(DAY)))
    .bind(&library.0[..])
    .bind(&row.file.hash.0[..])
    .bind(size_of(&row.file)?)
    .bind(row.added)
    .bind(&token[..])
    .bind(at(now))
    .execute(&mut *conn)
    .await?
    .rows_affected();
    if turned == 0 {
        release(conn, Queue::Uploads, library, &row.file, token).await?;
        return Ok(());
    }
    mark_lost(conn, library, &row.file, now).await
}

/// A queued row, as a run reads it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Queued {
    pub(crate) file: FileRef,
    pub(crate) queued_at: i64,
    pub(crate) added: i64,
    pub(crate) refusal: Option<FileRefusal>,
    pub(crate) chunks_done: u64,
    pub(crate) requested: bool,
    /// An upload only the look at the contents the state refers to queued.
    pub(crate) heal: bool,
}

pub(crate) fn file_of(hash: Vec<u8>, size: i64) -> Result<FileRef, Error> {
    Ok(FileRef {
        hash: ContentHash(
            <[u8; 32]>::try_from(hash.as_slice())
                .map_err(|_| corrupt("a queued file's hash is not 32 bytes"))?,
        ),
        size: u64::try_from(size).map_err(|_| corrupt("a queued file's size is negative"))?,
    })
}

pub(crate) fn count_of(n: i64) -> Result<u64, Error> {
    u64::try_from(n).map_err(|_| corrupt("a download's progress is negative"))
}

fn row_of(queue: Queue, r: &sqlx::sqlite::SqliteRow) -> Result<Queued, Error> {
    let downloads = queue == Queue::Downloads;
    Ok(Queued {
        file: file_of(r.try_get(0)?, r.try_get(1)?)?,
        queued_at: r.try_get(2)?,
        added: r.try_get(3)?,
        refusal: FileRefusal::of_code(r.try_get(4)?)?,
        chunks_done: if downloads {
            count_of(r.try_get(5)?)?
        } else {
            0
        },
        requested: downloads && r.try_get::<bool, _>(6)?,
        heal: !downloads && r.try_get::<bool, _>(5)?,
    })
}

fn columns(queue: Queue) -> &'static str {
    match queue {
        Queue::Uploads => "hash, size, queued_at, added, refusal, heal",
        Queue::Downloads => "hash, size, queued_at, added, refusal, chunks_done, requested",
    }
}

/// Up to `max` rows due at `now`, after `after` in the order they are taken: uploads oldest
/// first; downloads asked for first, then smallest, then oldest.
pub(crate) async fn due(
    conn: &mut SqliteConnection,
    queue: Queue,
    library: LibraryId,
    now: u64,
    after: Option<&Queued>,
    max: usize,
) -> Result<Vec<Queued>, Error> {
    let table = queue.name();
    let columns = columns(queue);
    let order = queue.order();
    let past = match (queue, after) {
        (_, None) => "",
        (Queue::Uploads, Some(_)) => "AND (queued_at, hash, size) > (?4, ?5, ?6)",
        (Queue::Downloads, Some(_)) => {
            "AND (-requested, size, queued_at, hash) > (-?4, ?5, ?6, ?7)"
        }
    };
    let ordered = |select: String| {
        if queue == Queue::Downloads && after.is_some() {
            // Requested sorts descending. Seek within that priority first,
            // then start the lower priority at its first row.
            let same = "AND requested = ?4 AND (size, queued_at, hash) > (?5, ?6, ?7)";
            format!("{select} {same} UNION ALL {select} AND requested < ?4")
        } else {
            format!("{select} {past}")
        }
    };
    // Every piece of these statements is a constant chosen by the queue and the cursor.
    let query = |sql: String, limit| -> Result<_, Error> {
        let mut q = sqlx::query(AssertSqlSafe(sql))
            .bind(&library.0[..])
            .bind(at(now))
            .bind(i64::try_from(limit).unwrap_or(i64::MAX));
        if let Some(row) = after {
            q = match queue {
                Queue::Uploads => q
                    .bind(row.queued_at)
                    .bind(&row.file.hash.0[..])
                    .bind(size_of(&row.file)?),
                Queue::Downloads => q
                    .bind(i64::from(row.requested))
                    .bind(size_of(&row.file)?)
                    .bind(row.queued_at)
                    .bind(&row.file.hash.0[..]),
            };
        }
        Ok(q)
    };

    // The deadline index skips future retries, but has to sort those due.
    // The transfer-order index avoids that sort, but may walk past many
    // waiting files. Sample one full page after the cursor even for a small
    // request. Prefer transfer order if the sample reaches the end or at
    // least one in sixteen retries is due: walking a few extra rows costs
    // less than repeatedly sorting a backlog. The probe only chooses an
    // index. The page itself reads one snapshot.
    let sample = ordered(format!(
        "SELECT {columns}, retry_at FROM main.{table} INDEXED BY {table}_free_retries
          WHERE library = ?1 AND lease_owner IS NULL AND retry_at > 0"
    ));
    let end = match (queue, after) {
        (_, None) => 4,
        (Queue::Uploads, Some(_)) => 7,
        (Queue::Downloads, Some(_)) => 8,
    };
    // A crash can leave a backlog of expired leases. Sample in transfer order
    // so a dense backlog needs no repeated sort, while live leases can still
    // be skipped by deadline when only a few files are available.
    let leased = ordered(format!(
        "SELECT {columns}, retry_at, lease_until FROM main.{table} INDEXED BY {table}_held_order
          WHERE library = ?1 AND lease_owner IS NOT NULL"
    ));
    let probe = format!(
        "SELECT CASE
            WHEN NOT EXISTS(SELECT 1 FROM main.{table} INDEXED BY {table}_due
                 WHERE library = ?1 AND retry_at > 0 AND retry_at <= ?2 LIMIT 1 OFFSET ?3) THEN 0
            WHEN NOT EXISTS(SELECT 1 FROM main.{table} INDEXED BY {table}_due
                 WHERE library = ?1 AND retry_at > ?2) THEN 1
            ELSE (SELECT count(*) < ?3 OR 16 * count(*) FILTER (WHERE retry_at <= ?2) >= ?3
                    FROM ({sample} ORDER BY {order} LIMIT ?3))
         END,
         CASE
            WHEN EXISTS(SELECT 1 FROM main.{table} INDEXED BY {table}_leases
                        WHERE library = ?1 AND lease_owner IS NOT NULL AND lease_until <= ?2)
              OR EXISTS(SELECT 1 FROM main.{table} INDEXED BY {table}_leases
                        WHERE library = ?1 AND lease_owner IS NOT NULL AND lease_until > ?{end})
            THEN (SELECT 16 * count(*) FILTER (WHERE retry_at <= ?2
                       AND (lease_until <= ?2 OR lease_until > ?{end})) >= ?3
                    FROM ({leased} ORDER BY {order} LIMIT ?3))
            ELSE 0
         END"
    );
    let plan = query(probe, crate::transfer::READ_ON)?
        .bind(lease_end(now))
        .fetch_one(&mut *conn)
        .await?;
    let in_order: bool = plan.try_get(0)?;
    let leases_in_order: bool = plan.try_get(1)?;
    let ready = ordered(format!(
        "SELECT {columns} FROM main.{table} INDEXED BY {table}_free_ready
          WHERE library = ?1 AND lease_owner IS NULL AND retry_at <= 0"
    ));
    let index = if in_order { "free_retries" } else { "due" };
    let retries = format!(
        "SELECT {columns} FROM main.{table} INDEXED BY {table}_{index}
          WHERE library = ?1 AND lease_owner IS NULL AND retry_at > 0 AND retry_at <= ?2"
    );
    let retries = if in_order {
        ordered(retries)
    } else {
        format!("{retries} {past}")
    };
    // Seek both sides of the live interval separately. A clock correction
    // can put a stale deadline more than one lease into the future.
    let held = if leases_in_order {
        ordered(format!(
            "SELECT {columns} FROM main.{table} INDEXED BY {table}_held_order
              WHERE library = ?1 AND lease_owner IS NOT NULL AND retry_at <= ?2
                AND (lease_until <= ?2 OR lease_until > ?{end})"
        ))
    } else {
        let held = format!(
            "SELECT {columns} FROM main.{table} INDEXED BY {table}_leases
              WHERE library = ?1 AND lease_owner IS NOT NULL AND retry_at <= ?2 {past}"
        );
        format!("{held} AND lease_until <= ?2 UNION ALL {held} AND lease_until > ?{end}")
    };
    let sql = format!("{ready} UNION ALL {retries} UNION ALL {held} ORDER BY {order} LIMIT ?3");
    let rows = query(sql, max)?
        .bind(lease_end(now))
        .fetch_all(&mut *conn)
        .await?;
    rows.iter().map(|r| row_of(queue, r)).collect()
}

/// Rows due at `now` left in the upload queue, and whether it holds a record [`lost`] lists.
pub(crate) async fn uploads_left(
    conn: &mut SqliteConnection,
    library: LibraryId,
    now: u64,
) -> Result<(usize, bool), Error> {
    let (due, lost): (i64, bool) = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT (SELECT count(*) FROM main.fongo_client_uploads
                  WHERE library = ?1 AND retry_at <= ?2),
                EXISTS (SELECT 1 FROM main.fongo_client_uploads
                         WHERE library = ?1 AND tries = {LOST} AND {})",
        absent_sql()
    )))
    .bind(&library.0[..])
    .bind(at(now))
    .fetch_one(&mut *conn)
    .await?;
    Ok((usize::try_from(due).unwrap_or(0), lost))
}

/// Rows due at `now` left in `queue`.
pub(crate) async fn count_due(
    conn: &mut SqliteConnection,
    queue: Queue,
    library: LibraryId,
    now: u64,
) -> Result<usize, Error> {
    let n: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT count(*) FROM main.{} WHERE library = ? AND retry_at <= ?",
        queue.name()
    )))
    .bind(&library.0[..])
    .bind(at(now))
    .fetch_one(&mut *conn)
    .await?;
    Ok(usize::try_from(n).unwrap_or(0))
}

/// The row of `file` in `queue`, if any.
pub(crate) async fn row(
    conn: &mut SqliteConnection,
    queue: Queue,
    library: LibraryId,
    file: &FileRef,
) -> Result<Option<Queued>, Error> {
    let found = sqlx::query(AssertSqlSafe(format!(
        "SELECT {} FROM main.{} WHERE library = ? AND hash = ? AND size = ?",
        columns(queue),
        queue.name()
    )))
    .bind(&library.0[..])
    .bind(&file.hash.0[..])
    .bind(size_of(file)?)
    .fetch_optional(&mut *conn)
    .await?;
    found.as_ref().map(|r| row_of(queue, r)).transpose()
}

/// Deletes the upload of `row`, which is done, and otherwise lets go of `token`'s hold on it.
/// A stalled run can return after another run has claimed the same file,
/// even without a change to `added`. Only remove or release our own row.
pub(crate) async fn finish_upload(
    conn: &mut SqliteConnection,
    library: LibraryId,
    row: &Queued,
    token: &[u8; 16],
) -> Result<(), Error> {
    let removed = sqlx::query(
        "DELETE FROM main.fongo_client_uploads
          WHERE library = ? AND hash = ? AND size = ? AND added = ? AND lease_owner IS ?",
    )
    .bind(&library.0[..])
    .bind(&row.file.hash.0[..])
    .bind(size_of(&row.file)?)
    .bind(row.added)
    .bind(&token[..])
    .execute(&mut *conn)
    .await?
    .rows_affected();
    if removed == 0 {
        release(conn, Queue::Uploads, library, &row.file, token).await?;
    }
    Ok(())
}

/// Deletes the upload of `file`, whose content the server holds complete, unless renewed or held.
/// Returns whether it did.
pub(crate) async fn complete(
    conn: &mut SqliteConnection,
    library: LibraryId,
    file: &FileRef,
    added: i64,
    now: u64,
) -> Result<bool, Error> {
    let done = sqlx::query(
        "DELETE FROM main.fongo_client_uploads
          WHERE library = ? AND hash = ? AND size = ? AND added = ?
            AND (lease_owner IS NULL OR lease_until <= ? OR lease_until > ?)",
    )
    .bind(&library.0[..])
    .bind(&file.hash.0[..])
    .bind(size_of(file)?)
    .bind(added)
    .bind(at(now))
    .bind(lease_end(now))
    .execute(&mut *conn)
    .await?
    .rows_affected();
    Ok(done == 1)
}

/// Seconds a run's hold on a file lasts unless renewed; a run that crashed holds it no longer.
const LEASE_SECS: u64 = 600;

/// Also the latest possible expiry of a live lease. A later deadline
/// means the clock went back since that lease was taken or renewed.
pub(crate) fn lease_end(now: u64) -> i64 {
    at(now.saturating_add(LEASE_SECS))
}

pub(crate) fn lease_live(until: i64, now: u64) -> bool {
    until > at(now) && until <= lease_end(now)
}

/// What a run that asked for a row's hold found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Leased {
    /// This run holds it now.
    Mine,
    /// Another run holds it.
    Held,
    /// The row is gone, or no longer due: another run or connection finished it or set it aside
    /// after this run read the queue.
    Gone,
}

/// Renews `token`'s hold on `file`'s upload until `now` plus [`LEASE_SECS`], or takes it where the
/// row is due and no other run holds it. Nothing happens to a row that is gone.
pub(crate) async fn lease(
    conn: &mut SqliteConnection,
    library: LibraryId,
    file: &FileRef,
    token: &[u8; 16],
    now: u64,
) -> Result<Leased, Error> {
    let taken = sqlx::query(
        "UPDATE main.fongo_client_uploads SET lease_owner = ?1, lease_until = ?2
          WHERE library = ?3 AND hash = ?4 AND size = ?5
            AND (lease_owner IS ?1
                 OR ((lease_owner IS NULL OR lease_until <= ?6 OR lease_until > ?2) AND retry_at <= ?6))",
    )
    .bind(&token[..])
    .bind(lease_end(now))
    .bind(&library.0[..])
    .bind(&file.hash.0[..])
    .bind(size_of(file)?)
    .bind(at(now))
    .execute(&mut *conn)
    .await?
    .rows_affected();
    if taken == 1 {
        return Ok(Leased::Mine);
    }
    let due: Option<i64> = sqlx::query_scalar(
        "SELECT 1 FROM main.fongo_client_uploads
          WHERE library = ?1 AND hash = ?2 AND size = ?3 AND retry_at <= ?4",
    )
    .bind(&library.0[..])
    .bind(&file.hash.0[..])
    .bind(size_of(file)?)
    .bind(at(now))
    .fetch_optional(&mut *conn)
    .await?;
    Ok(if due.is_some() {
        Leased::Held
    } else {
        Leased::Gone
    })
}

/// Lets go of `token`'s hold on `file`'s row in `queue`, if it has one.
pub(crate) async fn release(
    conn: &mut SqliteConnection,
    queue: Queue,
    library: LibraryId,
    file: &FileRef,
    token: &[u8; 16],
) -> Result<(), Error> {
    sqlx::query(AssertSqlSafe(format!(
        "UPDATE main.{} SET lease_owner = NULL
          WHERE library = ? AND hash = ? AND size = ? AND lease_owner IS ?",
        queue.name()
    )))
    .bind(&library.0[..])
    .bind(&file.hash.0[..])
    .bind(size_of(file)?)
    .bind(&token[..])
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The runs in which the server may fail at a file, the last of which sets it aside.
const SERVER_FAILURES: i64 = 3;

/// Counts a run that ends as the server failed at `file`, which stays due, and lets go of
/// `token`'s hold on it. Whether it did: not once this run is the last of [`SERVER_FAILURES`],
/// which sets the file aside and goes on, so that a file the server always fails at does not keep
/// those behind it waiting for ever.
///
/// A row whose `retry_at` is zero or less is due at once; below zero, it is the number of such
/// runs since the file was last queued or set aside. They are kept apart from `tries`, which
/// counts failures of the file's own, however long ago.
pub(crate) async fn server_failed(
    conn: &mut SqliteConnection,
    queue: Queue,
    library: LibraryId,
    file: &FileRef,
    token: &[u8; 16],
) -> Result<bool, Error> {
    let counted = sqlx::query(AssertSqlSafe(format!(
        "UPDATE main.{} SET retry_at = min(retry_at, 0) - 1, lease_owner = NULL
          WHERE library = ? AND hash = ? AND size = ? AND lease_owner IS ? AND retry_at > ?",
        queue.name()
    )))
    .bind(&library.0[..])
    .bind(&file.hash.0[..])
    .bind(size_of(file)?)
    .bind(&token[..])
    .bind(1 - SERVER_FAILURES)
    .execute(&mut *conn)
    .await?
    .rows_affected();
    Ok(counted == 1)
}

const FIRST_RETRY: u64 = 3_600;
const MAX_DOUBLINGS: i64 = 30;
const DAMAGED_WAIT: u64 = 7 * crate::transfer::DAY;
/// The first wait for a file that is not on the server. The envelope naming a file is appended
/// before the file is uploaded, so a device that reads it at once asks too early, most often by
/// seconds.
const FIRST_ABSENT_RETRY: u64 = 15;
/// How many waits for such a file, each four times the last, come before those from one hour on:
/// 15 seconds, 1, 4 and 16 minutes. A file that never comes costs these few requests once.
const ABSENT_RETRIES: i64 = 4;

/// An ordinary failure doubles the wait from one hour up to the cap for
/// its refusal, after a few short waits for a file that is not on the
/// server. Some outcomes specify a fixed delay instead.
pub(crate) enum Retry {
    Backoff,
    After(u64),
}

/// Use the same calculation when parking a file and when reconstructing
/// the start of a download wait after a clock correction.
fn wait_sql(refusal: &str, previous: &str) -> String {
    use crate::transfer::DAY;
    format!(
        "CASE WHEN {refusal} = {large} THEN {DAY}
              WHEN {refusal} = {absent} THEN
                  CASE WHEN {previous} < {ABSENT_RETRIES}
                       THEN {FIRST_ABSENT_RETRY} << (2 * max(0, {previous}))
                       ELSE min({FIRST_RETRY} << min({MAX_DOUBLINGS}, {previous} - {ABSENT_RETRIES}),
                                {DAY}) END
              ELSE min({FIRST_RETRY} << min({MAX_DOUBLINGS}, max(0, {previous})),
                       CASE WHEN {refusal} = {damaged} THEN {DAMAGED_WAIT} ELSE {DAY} END) END",
        large = FileRefusal::TooLarge.code().expect("stored refusal"),
        absent = FileRefusal::NotOnServer.code().expect("stored refusal"),
        damaged = FileRefusal::Damaged.code().expect("stored refusal"),
    )
}

/// The failures before this one, which ends with refusal `?1`, as its wait counts them. The short
/// waits for a file that is not on the server count towards no other failure's wait, and no other
/// failure brings them back. An upload made of a record of a file found nowhere has none.
fn previous_sql() -> String {
    let absent = FileRefusal::NotOnServer.code().expect("stored refusal");
    format!(
        "(CASE WHEN tries <= 0 THEN 0
               WHEN (refusal IS {absent}) = (?1 IS {absent}) THEN tries
               WHEN ?1 IS {absent} THEN tries + {ABSENT_RETRIES}
               ELSE max(0, tries - {ABSENT_RETRIES}) END)"
    )
}

/// The recorded count includes the failure that started the wait.
pub(crate) fn download_wait_sql() -> &'static str {
    static WAIT: std::sync::LazyLock<String> =
        std::sync::LazyLock::new(|| wait_sql("refusal", "tries - 1"));
    &WAIT
}

async fn correct_download_retries(
    conn: &mut SqliteConnection,
    library: LibraryId,
    now: u64,
) -> Result<(), Error> {
    let wait = download_wait_sql();
    // Earlier builds computed other waits, in an index of another name, which they make again.
    sqlx::query("DROP INDEX IF EXISTS main.fongo_client_downloads_retry_start")
        .execute(&mut *conn)
        .await?;
    sqlx::query(AssertSqlSafe(format!(
        "CREATE INDEX IF NOT EXISTS main.fongo_client_downloads_retry_began
            ON fongo_client_downloads (library, retry_at - ({wait})) WHERE retry_at > 0"
    )))
    .execute(&mut *conn)
    .await?;
    // A cancelled offline check may still own the partial. Adjust its
    // retry only after expiry, without taking its token or its lease.
    sqlx::query(AssertSqlSafe(format!(
        "UPDATE main.fongo_client_downloads INDEXED BY fongo_client_downloads_retry_began
            SET retry_at = ?2 + ({wait}),
                lease_until = CASE WHEN lease_owner IS NULL THEN ?3 ELSE lease_until END
          WHERE library = ?1 AND retry_at > 0 AND retry_at - ({wait}) > ?2
            AND (lease_owner IS NULL OR (partial IS NOT NULL AND lease_until > ?3))"
    )))
    .bind(&library.0[..])
    .bind(at(now))
    .bind(lease_end(now))
    .execute(conn)
    .await?;
    Ok(())
}

/// For uploads we keep the last lease deadline, without an
/// owner, ten minutes after the start of the wait. If even the start is
/// ahead of the clock, move both timestamps back together. This preserves
/// the original wait (including server-specific incomplete blob lifetimes)
/// and a second poll at the same time does nothing. Older clients left the
/// last renewal instead, so their wait can include time spent transferring.
pub(crate) async fn correct_retries(
    conn: &mut SqliteConnection,
    queue: Queue,
    library: LibraryId,
    now: u64,
) -> Result<(), Error> {
    if queue == Queue::Downloads {
        return correct_download_retries(conn, library, now).await;
    }
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS main.fongo_client_uploads_retry_lease
            ON fongo_client_uploads (library, lease_until) WHERE retry_at > 0",
    )
    .execute(&mut *conn)
    .await?;
    // An interrupted retry can still name its owner. A deadline already
    // reached when that lease began is spent. Clear only that deadline,
    // leaving the expired lease for the normal takeover check.
    sqlx::query(
        "UPDATE main.fongo_client_uploads INDEXED BY fongo_client_uploads_retry_lease
            SET retry_at = CASE WHEN lease_owner IS NULL
                                THEN max(?2, retry_at - (lease_until - ?3)) ELSE 0 END,
                lease_until = CASE WHEN lease_owner IS NULL THEN ?3 ELSE lease_until END
          WHERE library = ?1 AND retry_at > 0 AND lease_until > ?3 AND retry_at > ?2
            AND (lease_owner IS NULL OR retry_at <= lease_until - ?4)",
    )
    .bind(&library.0[..])
    .bind(at(now))
    .bind(lease_end(now))
    .bind(at(LEASE_SECS))
    .execute(conn)
    .await?;
    Ok(())
}

/// Sets `row.file` aside in `queue` with `refusal` and `retry`, counting a try, and lets go
/// of `token`'s hold on it. A row queued again since it was read stays due; a row another run
/// holds is left alone.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn park(
    conn: &mut SqliteConnection,
    queue: Queue,
    library: LibraryId,
    row: &Queued,
    refusal: Option<FileRefusal>,
    now: u64,
    retry: Retry,
    token: &[u8; 16],
) -> Result<(), Error> {
    // Another run may have failed between reading the page and claiming
    // this file. SQLite evaluates the wait with the count before this
    // increment, in the same update that checks ownership and requeueing.
    let delay = match retry {
        Retry::Backoff => None,
        Retry::After(seconds) => Some(at(seconds)),
    };
    let previous = previous_sql();
    let wait = wait_sql("?1", &previous);
    sqlx::query(AssertSqlSafe(format!(
        "UPDATE main.{} SET refusal = ?1, tries = {previous} + 1,
            retry_at = CASE WHEN added != ?2 THEN retry_at
                            WHEN ?3 = 0 THEN 0
                            ELSE ?4 + min(?5, coalesce(?3, {wait})) END,
            lease_owner = NULL, lease_until = ?6
         WHERE library = ?7 AND hash = ?8 AND size = ?9 AND lease_owner IS ?10",
        queue.name()
    )))
    .bind(refusal.and_then(FileRefusal::code))
    .bind(row.added)
    .bind(delay)
    .bind(at(now))
    .bind(i64::MAX - at(now))
    .bind(lease_end(now))
    .bind(&library.0[..])
    .bind(&row.file.hash.0[..])
    .bind(size_of(&row.file)?)
    .bind(&token[..])
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Notes `refusal` on the upload of `row.file` without setting it aside, and lets go of `token`'s
/// hold on it: the refusal is the library's, and the run stops.
pub(crate) async fn note(
    conn: &mut SqliteConnection,
    library: LibraryId,
    row: &Queued,
    refusal: FileRefusal,
    token: &[u8; 16],
) -> Result<(), Error> {
    sqlx::query(
        "UPDATE main.fongo_client_uploads SET refusal = ?, lease_owner = NULL
          WHERE library = ? AND hash = ? AND size = ? AND lease_owner IS ?",
    )
    .bind(refusal.code())
    .bind(&library.0[..])
    .bind(&row.file.hash.0[..])
    .bind(size_of(&row.file)?)
    .bind(&token[..])
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The number of chunks `file` is stored in, or 0 where it is too large to store.
pub(crate) fn chunks_of(file: &FileRef) -> u64 {
    file.layout()
        .map_or(0, |layout| BlobInfo::from(layout).chunks)
}

/// Lists candidates for [`crate::finish_download`] in hash and size order, even during backoff.
/// Pass Unix seconds for `now`, and `None` for the first page. Continue with the last file of
/// each page as the exclusive `after` cursor until a page is empty. A zero limit returns no files.
///
/// Each page reads a separate snapshot without claiming files or upgrading tables. A live lease
/// skips the file. A lease ending more than ten minutes ahead of `now` counts
/// as expired after a clock correction. A later scan can pick up newly expired leases and other changes behind the
/// cursor. A candidate may have only some chunks or no longer be present in the store.
pub async fn recoverable_downloads(
    conn: &mut SqliteConnection,
    library: LibraryId,
    now: u64,
    after: Option<FileRef>,
    limit: usize,
) -> Result<Vec<FileRef>, Error> {
    let mut tx = reading(conn).await?;
    let read = async {
        if !state::has_partials(&mut tx, library).await? {
            return Ok(Vec::new());
        }
        // Even a released writer may have persisted the entire file
        // before SQLite failed to record its first chunk.
        let sql = if after.is_some() {
            "SELECT hash, size FROM main.fongo_client_downloads
             WHERE library = ? AND partial IS NOT NULL
               AND (lease_owner IS NULL OR lease_until <= ? OR lease_until > ?)
               AND (hash, size) > (?, ?) ORDER BY hash, size LIMIT ?"
        } else {
            "SELECT hash, size FROM main.fongo_client_downloads
             WHERE library = ? AND partial IS NOT NULL
               AND (lease_owner IS NULL OR lease_until <= ? OR lease_until > ?)
             ORDER BY hash, size LIMIT ?"
        };
        let mut query = sqlx::query(sql)
            .bind(&library.0[..])
            .bind(at(now))
            .bind(lease_end(now));
        if let Some(file) = &after {
            query = query.bind(&file.hash.0[..]).bind(size_of(file)?);
        }
        let rows = query
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&mut *tx)
            .await?;
        rows.iter()
            .map(|r| file_of(r.try_get(0)?, r.try_get(1)?))
            .collect()
    }
    .await;
    tx.rollback().await?;
    read
}

/// The contents still to be uploaded to `library` from this device, queued or parked after a
/// failure or a refusal, each once, in order: bytes the client has yet to send, which the
/// application keeps for as long as they are listed. A file this device holds no bytes of, which
/// [`file_status`] says is not on the server, is not among them. A read in one transaction; empty where the
/// client's tables do not exist yet, and refusing tables of a later layout
/// ([`Error::NewerClientTables`]).
pub async fn queued_uploads(
    conn: &mut SqliteConnection,
    library: LibraryId,
) -> Result<Vec<ContentHash>, Error> {
    queued_uploads_page(conn, library, None, usize::MAX).await
}

/// One page of [`queued_uploads`] in ascending hash order, including parked
/// uploads. Start with `None`, then pass the last hash as the exclusive
/// `after` cursor until a page is empty. A zero limit returns no hashes.
///
/// Each call reads its own snapshot unless the caller holds a transaction.
/// New entries behind the cursor will appear on a fresh scan. Use
/// [`crate::may_drop`] before removing local files.
pub async fn queued_uploads_page(
    conn: &mut SqliteConnection,
    library: LibraryId,
    after: Option<ContentHash>,
    limit: usize,
) -> Result<Vec<ContentHash>, Error> {
    let mut tx = reading(conn).await?;
    let read = async {
        state::check(&mut tx).await?;
        if !state::exists(&mut tx, "fongo_client_uploads").await? {
            return Ok(Vec::new());
        }
        // Keep the cursor predicate directly on the primary key so later
        // pages can seek past earlier uploads, including every size of a hash.
        let sql = if after.is_some() {
            "SELECT DISTINCT hash FROM main.fongo_client_uploads
             WHERE library = ? AND refusal IS NOT ? AND hash > ? ORDER BY hash LIMIT ?"
        } else {
            "SELECT DISTINCT hash FROM main.fongo_client_uploads
             WHERE library = ? AND refusal IS NOT ? ORDER BY hash LIMIT ?"
        };
        let mut query = sqlx::query_scalar(sql)
            .bind(&library.0[..])
            .bind(FileRefusal::NotOnServer.code());
        if let Some(hash) = &after {
            query = query.bind(&hash.0[..]);
        }
        let hashes: Vec<Vec<u8>> = query
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&mut *tx)
            .await?;
        hashes
            .into_iter()
            .map(|hash| {
                <[u8; 32]>::try_from(hash)
                    .map(ContentHash)
                    .map_err(|_| corrupt("a queued upload's hash is not 32 bytes"))
            })
            .collect()
    }
    .await;
    tx.rollback().await?;
    read
}

async fn files_not_offered(conn: &mut SqliteConnection, library: LibraryId) -> Result<bool, Error> {
    let seen: Option<Option<i64>> =
        sqlx::query_scalar("SELECT blobs_seen FROM main.fongo_client_state WHERE library = ?")
            .bind(&library.0[..])
            .fetch_optional(conn)
            .await?;
    Ok(seen.flatten() == Some(0))
}

fn download_status_columns(layout: FileQueues) -> String {
    let mark = match layout {
        FileQueues::WithPartials => "accepting",
        FileQueues::Basic | FileQueues::Absent => "0 AS accepting",
    };
    format!("{}, {mark}", columns(Queue::Downloads))
}

// Before the final chunk count was recorded with the verification mark,
// a fully verified file could still show no progress. Only normalize this
// for display. Recovery must still inspect the actual bytes in the store.
pub(crate) fn reported_progress(file: &FileRef, done: u64, accepting: bool) -> u64 {
    if accepting { chunks_of(file) } else { done }
}

fn status_row(queue: Queue, row: &sqlx::sqlite::SqliteRow) -> Result<Queued, Error> {
    let mut entry = row_of(queue, row)?;
    if queue == Queue::Downloads {
        entry.chunks_done =
            reported_progress(&entry.file, entry.chunks_done, row.try_get("accepting")?);
    }
    Ok(entry)
}

impl Queued {
    fn status(&self, queue: Queue, not_offered: bool) -> FileStatus {
        let refused = if not_offered {
            Some(FileRefusal::NotOffered)
        } else {
            self.refusal
        };
        match queue {
            Queue::Uploads => FileStatus::ToUpload { refused },
            Queue::Downloads => FileStatus::ToDownload {
                chunks_done: self.chunks_done,
                chunks: chunks_of(&self.file),
                requested: self.requested,
                refused,
            },
        }
    }
}

/// Lists downloads in hash and size order, including unstarted files,
/// leased files and retries. Each entry reports [`FileStatus::ToDownload`]
/// even if an upload masks the download in [`file_status`]. Progress is
/// what the queue recorded, without inspecting the store or claiming work.
///
/// Pass `None` first, then the last reference from each page until a page
/// is empty. A zero limit returns no entries. Each call reads a separate
/// snapshot unless the caller holds a transaction. The read never upgrades
/// client tables. Use [`recoverable_downloads`] for offline recovery.
pub async fn queued_downloads_page(
    conn: &mut SqliteConnection,
    library: LibraryId,
    after: Option<FileRef>,
    limit: usize,
) -> Result<Vec<(FileRef, FileStatus)>, Error> {
    let mut tx = reading(conn).await?;
    let read = async {
        let layout = state::file_queues(&mut tx).await?;
        if !state::exists(&mut tx, "fongo_client_downloads").await? {
            return Ok(Vec::new());
        }
        let not_offered = files_not_offered(&mut tx, library).await?;
        let mut sql = format!(
            "SELECT {} FROM main.fongo_client_downloads WHERE library = ?",
            download_status_columns(layout)
        );
        if after.is_some() {
            sql.push_str(" AND (hash, size) > (?, ?)");
        }
        sql.push_str(" ORDER BY hash, size LIMIT ?");
        let mut query = sqlx::query(AssertSqlSafe(sql)).bind(&library.0[..]);
        if let Some(file) = &after {
            query = query.bind(&file.hash.0[..]).bind(size_of(file)?);
        }
        let rows = query
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&mut *tx)
            .await?;
        rows.iter()
            .map(|row| {
                let download = status_row(Queue::Downloads, row)?;
                Ok((
                    download.file,
                    download.status(Queue::Downloads, not_offered),
                ))
            })
            .collect()
    }
    .await;
    tx.rollback().await?;
    read
}

/// Returns queue status in input order from one local snapshot. Reads layouts
/// 5 and 6 without upgrading them. Before file queues exist, every file is
/// [`FileStatus::Idle`]. If the server did not offer files when last asked,
/// queued files report [`FileRefusal::NotOffered`] regardless of the saved refusal.
pub async fn file_status(
    conn: &mut SqliteConnection,
    library: LibraryId,
    files: &[FileRef],
) -> Result<Vec<FileStatus>, Error> {
    let mut tx = reading(conn).await?;
    let read = async {
        let layout = state::file_queues(&mut tx).await?;
        if matches!(layout, FileQueues::Absent) {
            return Ok(vec![FileStatus::Idle; files.len()]);
        }
        let not_offered = files_not_offered(&mut tx, library).await?;
        let download_fields = download_status_columns(layout);
        let absent = FileRefusal::NotOnServer.code().expect("stored refusal");
        let mut statuses = HashMap::new();
        // Those only the look's record of a file found nowhere gives a status.
        let mut recorded = HashSet::new();
        let distinct: Vec<_> = files
            .iter()
            .filter(|&file| statuses.insert(file, FileStatus::Idle).is_none())
            .collect();
        for page in distinct.chunks(128) {
            // Keep binary hashes intact. Each size's array index locates its
            // 32-byte hash. Drive both primary-key lookups from this short list.
            let hashes: Vec<u8> = page.iter().flat_map(|file| file.hash.0).collect();
            let sizes = page
                .iter()
                .map(|file| size_of(file))
                .collect::<Result<Vec<_>, _>>()?;
            let sizes = serde_json::to_string(&sizes).expect("integer arrays serialise");
            for queue in [Queue::Uploads, Queue::Downloads] {
                // Only the transfer worker uses heal. Project its default
                // so the same row decoder works before layout 7 added it.
                let fields = match queue {
                    Queue::Uploads => "hash, size, queued_at, added, refusal, 0 AS heal",
                    Queue::Downloads => download_fields.as_str(),
                };
                // One found nowhere for less than a day may only not be uploaded yet.
                let told = match queue {
                    Queue::Uploads => {
                        format!("AND (q.refusal IS NOT {absent} OR q.tries <= {LOST})")
                    }
                    Queue::Downloads => String::new(),
                };
                let rows = sqlx::query(AssertSqlSafe(format!(
                    "WITH RECURSIVE wanted(i) AS (
                         VALUES(0) UNION ALL SELECT i + 1 FROM wanted WHERE i + 1 < ?4
                     )
                     SELECT {fields}, i AS position
                     FROM wanted CROSS JOIN main.{} AS q
                     WHERE q.library = ?2 AND q.hash = substr(?3, 1 + i * 32, 32)
                       AND q.size = json_extract(?1, '$[' || i || ']') {told}",
                    queue.name()
                )))
                .bind(&sizes)
                .bind(&library.0[..])
                .bind(&hashes)
                .bind(page.len() as i64)
                .fetch_all(&mut *tx)
                .await?;
                for row in rows {
                    let file = page[row.try_get::<i64, _>("position")? as usize];
                    // As in a single-file lookup, an upload hides any download.
                    if statuses[file] != FileStatus::Idle && !recorded.contains(file) {
                        continue;
                    }
                    let r = status_row(queue, &row)?;
                    if queue == Queue::Uploads && r.refusal == Some(FileRefusal::NotOnServer) {
                        recorded.insert(file);
                    }
                    let status = r.status(queue, not_offered);
                    statuses.insert(file, status);
                }
            }
        }
        Ok::<_, Error>(files.iter().map(|file| statuses[file]).collect())
    }
    .await;
    tx.rollback().await?;
    read
}
