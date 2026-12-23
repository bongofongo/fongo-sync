//! Local attachment queries and restart recovery for an open library.

use fongo_sync_client::protocol::{FileRef, LibraryId};
use fongo_sync_client::{Error, FileStatus, FileStore, finish_download, recoverable_downloads};
use sqlx::Connection;

use crate::{Hooks, Library};

impl<H: Hooks> Library<H> {
    /// Reads the transfer queues for a list of attachments in one snapshot,
    /// preserving input order and repeats. No network or file store access.
    /// An upload takes precedence over a download of the same reference.
    /// [`FileStatus::Idle`] means neither is queued. Check [`FileStore::open`]
    /// separately to see whether the file is available.
    pub async fn file_status(
        &self,
        library: LibraryId,
        files: &[FileRef],
    ) -> Result<Vec<FileStatus>, Error> {
        let mut conn = self.connect().await?;
        let result = fongo_sync_client::file_status(&mut conn, library, files).await;
        let _ = conn.close().await;
        result
    }

    /// Attempts offline recovery of at most `limit` downloads after a restart.
    /// Pass a clock returning Unix seconds, the library's file store and
    /// `None` for the first page. With a positive limit, continue from the
    /// last returned reference until the page is empty, even when a file
    /// still needs chunks. A zero limit does no work.
    ///
    /// Each [`finish_download`] runs separately and checks its lease again.
    /// A file can become busy or disappear since the page was selected.
    /// A failure stops the page and leaves earlier work committed. Retry
    /// from the same cursor. Scan again from the start for leases that
    /// expire behind the cursor. Recovery can need space for an extra copy.
    pub async fn recover_downloads<S: FileStore>(
        &self,
        library: LibraryId,
        store: &S,
        now: impl Fn() -> u64 + Sync,
        after: Option<FileRef>,
        limit: usize,
    ) -> Result<Vec<(FileRef, FileStatus)>, Error> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut conn = self.connect_for_round().await?;
        let result = async {
            let files = recoverable_downloads(&mut conn, library, now(), after, limit).await?;
            let mut results = Vec::with_capacity(files.len());
            for file in files {
                let status =
                    finish_download(&mut conn, self.replica(), library, store, &now, file).await?;
                results.push((file, status));
            }
            Ok(results)
        }
        .await;
        let _ = conn.close().await;
        result
    }
}
