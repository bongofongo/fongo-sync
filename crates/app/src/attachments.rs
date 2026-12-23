//! Attachment transfers, queue queries and restart recovery for an open library.

use fongo_sync_client::protocol::{FileRef, LibraryId};
use fongo_sync_client::{
    Credentials, Error, FileStatus, FileStore, TransferReport, Transport, finish_download,
    recoverable_downloads,
};
use sqlx::{Connection, SqliteConnection};

use crate::library::{kernel_present, require_synced};
use crate::{Hooks, Library, SyncError};

impl<H: Hooks> Library<H> {
    // The client can initialize state for new libraries. At the app layer
    // require a prior sync and release the read snapshot before any file I/O.
    async fn transfer_connection(&self, library: LibraryId) -> Result<SqliteConnection, SyncError> {
        let mut conn = self
            .connect_for_round()
            .await
            .map_err(SyncError::Database)?;
        let mut tx = conn.begin().await.map_err(SyncError::Database)?;
        if !kernel_present(&mut tx).await.map_err(SyncError::Database)? {
            return Err(SyncError::Off);
        }
        require_synced(&mut tx, library).await?;
        tx.rollback().await.map_err(SyncError::Database)?;
        Ok(conn)
    }

    /// Uploads up to `max_files` due attachments after sync. See
    /// [`fongo_sync_client::upload`] for queue order and retry behavior.
    /// The clock returns Unix seconds.
    ///
    /// This, [`Self::download`] and [`Self::fetch`] use independent connections
    /// alongside sync. They return [`SyncError::Off`] before contacting the server
    /// if the database has no sync state for this library at the start. Stop
    /// transfers before leaving or moving a library.
    pub async fn upload<T: Transport, S: FileStore>(
        &self,
        transport: &T,
        credentials: &Credentials,
        store: &S,
        now: impl Fn() -> u64 + Sync,
        max_files: usize,
    ) -> Result<TransferReport, SyncError> {
        let mut conn = self.transfer_connection(credentials.library_id()).await?;
        let result = fongo_sync_client::upload(
            &mut conn,
            self.replica(),
            transport,
            credentials,
            store,
            now,
            max_files,
        )
        .await;
        let _ = conn.close().await;
        result.map_err(SyncError::Client)
    }

    /// Downloads up to `max_files` due attachments, requested files first.
    /// Uses the same clock and membership rules as [`Self::upload`]. See
    /// [`fongo_sync_client::download`] for progress and retry behavior.
    pub async fn download<T: Transport, S: FileStore>(
        &self,
        transport: &T,
        credentials: &Credentials,
        store: &S,
        now: impl Fn() -> u64 + Sync,
        max_files: usize,
    ) -> Result<TransferReport, SyncError> {
        let mut conn = self.transfer_connection(credentials.library_id()).await?;
        let result = fongo_sync_client::download(
            &mut conn,
            self.replica(),
            transport,
            credentials,
            store,
            now,
            max_files,
        )
        .await;
        let _ = conn.close().await;
        result.map_err(SyncError::Client)
    }

    /// Requests a referenced attachment immediately, including an on-demand file.
    /// An unfinished request stays queued for [`Self::download`]. Check
    /// [`FileStore::open`] for availability because [`FileStatus::Idle`] can
    /// also mean nothing refers to this file. See [`Self::upload`] for clock
    /// and membership rules and [`fongo_sync_client::fetch`] for retry behavior.
    pub async fn fetch<T: Transport, S: FileStore>(
        &self,
        transport: &T,
        credentials: &Credentials,
        store: &S,
        now: impl Fn() -> u64 + Sync,
        file: FileRef,
    ) -> Result<FileStatus, SyncError> {
        let mut conn = self.transfer_connection(credentials.library_id()).await?;
        let result = fongo_sync_client::fetch(
            &mut conn,
            self.replica(),
            transport,
            credentials,
            store,
            now,
            file,
        )
        .await;
        let _ = conn.close().await;
        result.map_err(SyncError::Client)
    }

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
