//! The durable queue of files to upload, and what it says of a file.
//!
//! A row is keyed by content and size. Queueing a file again makes its row due at once, counts the
//! queueing in `added` and keeps `tries`; a run that acts on a row it read deletes it only while
//! `added` is what it read, so a file queued again meanwhile stays.

use fongo_sync_protocol::{FileRef, LibraryId};
use sqlx::{Connection, SqliteConnection};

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
