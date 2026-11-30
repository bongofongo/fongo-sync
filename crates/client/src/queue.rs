//! The durable queue of files to upload, and what it says of a file.
//!
//! A row is keyed by content and size. Queueing a file again makes its row due at once, counts the
//! queueing in `added` and keeps `tries`; a run that acts on a row it read deletes it only while
//! `added` is what it read, so a file queued again meanwhile stays.

use fongo_sync_protocol::{ContentHash, FileRef, LibraryId};
use sqlx::{Connection, Row, SqliteConnection};

use crate::error::Error;
use crate::state::{self, corrupt};

/// Why a file waits, as [`FileStatus`] gives it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FileRefusal {
    /// The server did not offer files when this device last asked.
    NotOffered,
    /// The library is not entitled to store files.
    NotEntitled,
    /// The library is over its allowance of stored bytes.
    OverAllowance,
    /// The library has no room for another record.
    LibraryFull,
    /// The file is larger than the server or the stream format allows.
    TooLarge,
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
            Some(7) => FileRefusal::NotHeld,
            Some(_) => return Err(corrupt("a queued file's refusal is of no known kind")),
        }))
    }
}

/// What the client's queue says of a file, as [`file_status`] reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FileStatus {
    /// Not waiting to be uploaded: done, or never queued on this device.
    Idle,
    /// Waiting to be uploaded, with the last refusal, if any.
    ToUpload { refused: Option<FileRefusal> },
}

fn size_of(file: &FileRef) -> Result<i64, Error> {
    i64::try_from(file.size).map_err(|_| corrupt("a file's size exceeds i64"))
}

fn at(now: u64) -> i64 {
    i64::try_from(now).unwrap_or(i64::MAX)
}

/// Queues `files` for upload, in the caller's transaction.
pub(crate) async fn add(
    conn: &mut SqliteConnection,
    library: LibraryId,
    files: &[FileRef],
    now: u64,
) -> Result<(), Error> {
    for file in files {
        sqlx::query(
            "INSERT INTO fongo_client_uploads (library, hash, size, queued_at) VALUES (?, ?, ?, ?)
             ON CONFLICT (library, hash, size) DO UPDATE SET added = added + 1, retry_at = 0",
        )
        .bind(&library.0[..])
        .bind(&file.hash.0[..])
        .bind(size_of(file)?)
        .bind(at(now))
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// A queued row, as a run reads it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Queued {
    pub(crate) file: FileRef,
    pub(crate) tries: i64,
    pub(crate) added: i64,
}

fn file_of(hash: Vec<u8>, size: i64) -> Result<FileRef, Error> {
    Ok(FileRef {
        hash: ContentHash(
            <[u8; 32]>::try_from(hash.as_slice())
                .map_err(|_| corrupt("a queued file's hash is not 32 bytes"))?,
        ),
        size: u64::try_from(size).map_err(|_| corrupt("a queued file's size is negative"))?,
    })
}

fn row_of(r: &sqlx::sqlite::SqliteRow) -> Result<Queued, Error> {
    Ok(Queued {
        file: file_of(r.try_get(0)?, r.try_get(1)?)?,
        tries: r.try_get(2)?,
        added: r.try_get(3)?,
    })
}

const COLUMNS: &str = "hash, size, tries, added";

/// Up to `max` rows due at `now`, oldest first.
pub(crate) async fn due(
    conn: &mut SqliteConnection,
    library: LibraryId,
    now: u64,
    max: usize,
) -> Result<Vec<Queued>, Error> {
    let rows = sqlx::query(&format!(
        "SELECT {COLUMNS} FROM fongo_client_uploads WHERE library = ? AND retry_at <= ?
          ORDER BY queued_at, hash, size LIMIT ?"
    ))
    .bind(&library.0[..])
    .bind(at(now))
    .bind(i64::try_from(max).unwrap_or(i64::MAX))
    .fetch_all(&mut *conn)
    .await?;
    rows.iter().map(row_of).collect()
}

/// Rows due at `now` left in the queue.
pub(crate) async fn count_due(
    conn: &mut SqliteConnection,
    library: LibraryId,
    now: u64,
) -> Result<usize, Error> {
    let n: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM fongo_client_uploads WHERE library = ? AND retry_at <= ?",
    )
    .bind(&library.0[..])
    .bind(at(now))
    .fetch_one(&mut *conn)
    .await?;
    Ok(usize::try_from(n).unwrap_or(0))
}

/// Deletes the row of `row.file` while it was queued no more times than when it was read, and
/// otherwise lets go of `token`'s hold on it.
pub(crate) async fn done(
    conn: &mut SqliteConnection,
    library: LibraryId,
    row: &Queued,
    token: &[u8; 16],
) -> Result<(), Error> {
    for sql in [
        "DELETE FROM fongo_client_uploads
          WHERE library = ?1 AND hash = ?2 AND size = ?3 AND added = ?4",
        "UPDATE fongo_client_uploads SET lease_owner = NULL
          WHERE library = ?1 AND hash = ?2 AND size = ?3 AND lease_owner IS ?5",
    ] {
        sqlx::query(sql)
            .bind(&library.0[..])
            .bind(&row.file.hash.0[..])
            .bind(size_of(&row.file)?)
            .bind(row.added)
            .bind(&token[..])
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}

/// Seconds a run's hold on a file lasts unless renewed; a run that crashed holds it no longer.
pub(crate) const LEASE_SECS: u64 = 600;

/// Takes or renews `token`'s hold on `file`'s row until `now` plus [`LEASE_SECS`], unless another
/// run holds it; whether this run holds it now. Nothing happens to a row that is gone.
pub(crate) async fn lease(
    conn: &mut SqliteConnection,
    library: LibraryId,
    file: &FileRef,
    token: &[u8; 16],
    now: u64,
) -> Result<bool, Error> {
    let taken = sqlx::query(
        "UPDATE fongo_client_uploads SET lease_owner = ?1, lease_until = ?2
          WHERE library = ?3 AND hash = ?4 AND size = ?5
            AND (lease_owner IS NULL OR lease_owner = ?1 OR lease_until <= ?6)",
    )
    .bind(&token[..])
    .bind(at(now.saturating_add(LEASE_SECS)))
    .bind(&library.0[..])
    .bind(&file.hash.0[..])
    .bind(size_of(file)?)
    .bind(at(now))
    .execute(&mut *conn)
    .await?
    .rows_affected();
    Ok(taken == 1)
}

/// Lets go of `token`'s hold on `file`'s row, if it has one.
pub(crate) async fn release(
    conn: &mut SqliteConnection,
    library: LibraryId,
    file: &FileRef,
    token: &[u8; 16],
) -> Result<(), Error> {
    sqlx::query(
        "UPDATE fongo_client_uploads SET lease_owner = NULL
          WHERE library = ? AND hash = ? AND size = ? AND lease_owner IS ?",
    )
    .bind(&library.0[..])
    .bind(&file.hash.0[..])
    .bind(size_of(file)?)
    .bind(&token[..])
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Seconds a file parked for the `tries`-th time in a row waits: an hour, doubling, at most
/// `cap`.
pub(crate) fn backoff(tries: i64, cap: u64) -> u64 {
    let doublings = u32::try_from(tries.saturating_sub(1).clamp(0, 30)).unwrap_or(30);
    3_600u64.saturating_mul(1 << doublings).min(cap)
}

/// Sets `row.file` aside with `refusal` until `retry_at`, counting a try, and lets go of
/// `token`'s hold on it. A row queued again since it was read stays due.
pub(crate) async fn park(
    conn: &mut SqliteConnection,
    library: LibraryId,
    row: &Queued,
    refusal: Option<FileRefusal>,
    retry_at: u64,
    token: &[u8; 16],
) -> Result<(), Error> {
    sqlx::query(
        "UPDATE fongo_client_uploads SET refusal = ?, tries = tries + 1,
            retry_at = CASE WHEN added = ? THEN ? ELSE retry_at END, lease_owner = NULL
         WHERE library = ? AND hash = ? AND size = ? AND lease_owner IS ?",
    )
    .bind(refusal.and_then(FileRefusal::code))
    .bind(row.added)
    .bind(at(retry_at))
    .bind(&library.0[..])
    .bind(&row.file.hash.0[..])
    .bind(size_of(&row.file)?)
    .bind(&token[..])
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Notes `refusal` on `row.file` without setting it aside, and lets go of `token`'s hold on it:
/// the refusal is the library's, and the run stops.
pub(crate) async fn note(
    conn: &mut SqliteConnection,
    library: LibraryId,
    row: &Queued,
    refusal: FileRefusal,
    token: &[u8; 16],
) -> Result<(), Error> {
    sqlx::query(
        "UPDATE fongo_client_uploads SET refusal = ?, lease_owner = NULL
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

/// What the client's queue says of each of `files`, in their order. A read in one transaction; it
/// sends nothing, and answers [`FileStatus::Idle`] for every file where the client's tables do not
/// exist yet. A refusal of [`FileRefusal::NotOffered`] is given while the server did not offer
/// files when last asked, whatever the row says.
pub async fn file_status(
    conn: &mut SqliteConnection,
    library: LibraryId,
    files: &[FileRef],
) -> Result<Vec<FileStatus>, Error> {
    let mut tx = conn.begin().await?;
    let read = async {
        if !state::current(&mut tx).await? {
            return Ok(vec![FileStatus::Idle; files.len()]);
        }
        let seen: Option<Option<i64>> =
            sqlx::query_scalar("SELECT blobs_seen FROM fongo_client_state WHERE library = ?")
                .bind(&library.0[..])
                .fetch_optional(&mut *tx)
                .await?;
        let not_offered = seen.flatten() == Some(0);
        let mut out = Vec::with_capacity(files.len());
        for file in files {
            let found: Option<Option<i64>> = sqlx::query_scalar(
                "SELECT refusal FROM fongo_client_uploads WHERE library = ? AND hash = ? AND size = ?",
            )
            .bind(&library.0[..])
            .bind(&file.hash.0[..])
            .bind(size_of(file)?)
            .fetch_optional(&mut *tx)
            .await?;
            out.push(match found {
                Some(code) => FileStatus::ToUpload {
                    refused: if not_offered {
                        Some(FileRefusal::NotOffered)
                    } else {
                        FileRefusal::of_code(code)?
                    },
                },
                None => FileStatus::Idle,
            });
        }
        Ok::<_, Error>(out)
    }
    .await;
    tx.rollback().await?;
    read
}
