//! Attachment transfers, queue queries and restart recovery for an open library.

use std::fs::{File, OpenOptions, TryLockError};

use fongo_sync_client::protocol::{ContentHash, FileRef, LibraryId};
use fongo_sync_client::sqlite::FilesFrom;
use fongo_sync_client::{
    Credentials, Error, FileStatus, FileStore, TransferReport, Transport, finish_download,
    recoverable_downloads,
};
use sqlx::{Connection, SqliteConnection};

use crate::library::require_synced;
use crate::{Hooks, Library, MembershipError, Problem, SyncError};

/// Shared by app attachment transfers and held exclusively during migrations,
/// leave, moves, eviction and download cleanup. Keep this file in place for
/// the lifetime of the state directory.
pub const TRANSFER_LOCK_FILE: &str = "transfers.lock";

async fn data_version(conn: &mut SqliteConnection) -> Result<i64, SyncError> {
    sqlx::query_scalar("PRAGMA main.data_version")
        .fetch_one(conn)
        .await
        .map_err(SyncError::Database)
}

impl<H: Hooks> Library<H> {
    // A separate lock lets ordinary row sync run alongside attachment I/O.
    // Never wait here: membership changes already hold the sync turn.
    fn transfer_lock(&self, exclusive: bool) -> Result<Option<File>, SyncError> {
        let Some(dir) = self.state_dir() else {
            return Ok(None);
        };
        std::fs::create_dir_all(dir).map_err(SyncError::Lock)?;
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(dir.join(TRANSFER_LOCK_FILE))
            .map_err(SyncError::Lock)?;
        let locked = if exclusive {
            file.try_lock()
        } else {
            file.try_lock_shared()
        };
        match locked {
            Ok(()) => Ok(Some(file)),
            Err(TryLockError::WouldBlock) => Err(SyncError::Busy),
            Err(TryLockError::Error(e)) => Err(SyncError::Lock(e)),
        }
    }

    fn transfer_guard(
        &self,
    ) -> Result<(tokio::sync::OwnedRwLockReadGuard<()>, Option<File>), SyncError> {
        let local = self
            .transfers
            .clone()
            .try_read_owned()
            .map_err(|_| SyncError::Busy)?;
        Ok((local, self.transfer_lock(false)?))
    }

    pub(crate) fn exclusive_transfer_guard(
        &self,
    ) -> Result<(tokio::sync::OwnedRwLockWriteGuard<()>, Option<File>), SyncError> {
        let local = self
            .transfers
            .clone()
            .try_write_owned()
            .map_err(|_| SyncError::Busy)?;
        Ok((local, self.transfer_lock(true)?))
    }

    pub(crate) fn exclude_transfers(
        &self,
    ) -> Result<(tokio::sync::OwnedRwLockWriteGuard<()>, Option<File>), MembershipError> {
        self.exclusive_transfer_guard()
            .map_err(|error| match error {
                SyncError::Lock(e) => MembershipError::Lock(e),
                _ => MembershipError::Busy,
            })
    }

    // Check the registry before invoking application code. An import can
    // precede sync installation. Recovery also works without credentials.
    async fn check_attachment_schema(
        &self,
        conn: &mut SqliteConnection,
        library: Option<LibraryId>,
    ) -> Result<(), SyncError> {
        let installed = self
            .replica()
            .installed(conn)
            .await
            .map_err(Problem::of_kernel)
            .map_err(SyncError::Prepare)?;
        if let Some(id) = library {
            if !installed {
                return Err(SyncError::Off);
            }
            require_synced(conn, id).await?;
        } else if installed {
            fongo_sync_client::check_client_layout(conn)
                .await
                .map_err(SyncError::Client)?;
        }
        if installed && self.replica().suspended(conn).await? {
            return Err(SyncError::Kernel(
                fongo_sync_client::sqlite::Error::Suspended,
            ));
        }
        self.hooks()
            .check_schema(conn)
            .await
            .map_err(Problem::Hook)
            .map_err(SyncError::Prepare)
    }

    // Keep the version from the same snapshot as the schema check. A
    // migration can commit before the client starts checking references.
    async fn transfer_connection(
        &self,
        library: LibraryId,
    ) -> Result<(SqliteConnection, i64), SyncError> {
        let mut conn = self
            .connect_for_round()
            .await
            .map_err(SyncError::Database)?;
        let mut tx = conn.begin().await.map_err(SyncError::Database)?;
        let version = data_version(&mut tx).await?;
        self.check_attachment_schema(&mut tx, Some(library)).await?;
        tx.rollback().await.map_err(SyncError::Database)?;
        Ok((conn, version))
    }

    /// Imports bytes into this library's private Unix store and saves their
    /// reference in an application transaction. Returns the file and the
    /// callback's result. Works offline, including before the first sync.
    ///
    /// Holds shared transfer access through commit so [`Self::evict`], leave
    /// and moves cannot intervene. Independent openers must share the same
    /// state directory. A conflict returns [`SyncError::Busy`] before import.
    /// If cancelled while reading, the blocking task retains shared access
    /// until it finishes. Use a reader that can finish independently.
    ///
    /// The transaction starts only after the bytes are durable. It calls
    /// [`Hooks::check_schema`] under the write lock before invoking `save`.
    /// Use the supplied connection and let this method manage the transaction.
    /// Nested sqlx transactions use savepoints. An explicit transaction
    /// statement fails the import even if the callback ignores its error.
    /// Returning an error rolls back the SQL changes. Failure or cancellation
    /// can leave an unreferenced file, which may also be in use elsewhere.
    /// If interrupted during commit, check the row before retrying.
    #[cfg(unix)]
    pub async fn import_attachment<T>(
        &self,
        store: &crate::DirectoryStore,
        source: impl std::io::Read + Send + 'static,
        save: impl AsyncFnOnce(&mut SqliteConnection, FileRef) -> Result<T, sqlx::Error>,
    ) -> Result<(FileRef, T), SyncError> {
        let (file, _guard) = store
            .import_guarded(source, self.transfer_guard()?)
            .await
            .map_err(|e| SyncError::Client(Error::Store(e)))?;
        let mut conn = self.connect().await.map_err(SyncError::Database)?;
        let mut tx = conn
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(SyncError::Database)?;
        self.check_attachment_schema(&mut tx, None).await?;
        let sql_error = |e| SyncError::Client(Error::from(e));
        let result = async {
            let saved = crate::library::guarded_edit(
                &mut tx,
                async move |conn| save(conn, file).await,
                sql_error,
            )
            .await?;
            tx.commit().await.map_err(sql_error)?;
            Ok((file, saved))
        }
        .await;
        let _ = conn.close().await;
        result
    }

    /// Uploads up to `max_files` due attachments after sync. See
    /// [`fongo_sync_client::upload`] for queue order and retry behavior.
    /// The clock returns Unix seconds. `credentials` are those of the identity in
    /// the application's [`crate::CredentialStore`], loaded for each call: those
    /// of a library this one has left or moved from are refused before the server
    /// is asked.
    ///
    /// This, [`Self::download`] and [`Self::fetch`] use independent connections
    /// alongside sync. They return [`SyncError::Off`] before contacting the server
    /// if the database has no sync state for this library at the start.
    /// Transfers and [`Self::recover_downloads`] can overlap each other, but
    /// exclude leave and move operations. A conflicting transfer returns
    /// [`SyncError::Busy`]. Use the same [`crate::Config::state_dir`] for
    /// independent opens to coordinate across processes.
    pub async fn upload<T: Transport, S: FileStore>(
        &self,
        transport: &T,
        credentials: &Credentials,
        store: &S,
        now: impl Fn() -> u64 + Sync,
        max_files: usize,
    ) -> Result<TransferReport, SyncError> {
        let _guard = self.transfer_guard()?;
        let (mut conn, _) = self.transfer_connection(credentials.library_id()).await?;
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
        let _guard = self.transfer_guard()?;
        let (mut conn, _) = self.transfer_connection(credentials.library_id()).await?;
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

    /// Scans one page of attachment references offline after a restore.
    /// Queues missing automatic files for [`Self::download`] without changing
    /// existing retries. Returns the number newly queued and the next cursor.
    /// Start with `None`, pass a positive page size and a Unix seconds clock,
    /// and continue until the cursor is `None`, even on pages adding nothing.
    /// Retry a failed page from the same cursor. Restart from the beginning
    /// after a process exit or concurrent edits. See
    /// [`fongo_sync_client::queue_missing_downloads`] for scan semantics.
    pub async fn queue_missing_downloads<S: FileStore>(
        &self,
        library: LibraryId,
        store: &S,
        now: impl Fn() -> u64 + Sync,
        from: Option<&FilesFrom>,
        limit: usize,
    ) -> Result<(usize, Option<FilesFrom>), SyncError> {
        let _guard = self.transfer_guard()?;
        let (mut conn, _) = self.transfer_connection(library).await?;
        let result = fongo_sync_client::queue_missing_downloads(
            &mut conn,
            self.replica(),
            library,
            store,
            now,
            from,
            limit,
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
        let _guard = self.transfer_guard()?;
        let (mut conn, _) = self.transfer_connection(credentials.library_id()).await?;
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

    /// Lists distinct content hashes still awaiting upload, including parked
    /// uploads, in hash order. This local snapshot needs no network. Keep
    /// these contents even if no current row names them. Absence from this
    /// list alone never authorizes deletion. See [`Self::may_drop`].
    pub async fn queued_uploads(&self, library: LibraryId) -> Result<Vec<ContentHash>, Error> {
        self.queued_uploads_page(library, None, usize::MAX).await
    }

    /// A bounded snapshot of [`Self::queued_uploads`]. Start with `None` and
    /// a positive limit, then pass the last hash until a page is empty.
    /// A zero limit returns no entries. Each page sees a new snapshot, so
    /// refresh from the start to see uploads added behind the cursor.
    /// Check [`Self::may_drop`] before removing any local copies.
    pub async fn queued_uploads_page(
        &self,
        library: LibraryId,
        after: Option<ContentHash>,
        limit: usize,
    ) -> Result<Vec<ContentHash>, Error> {
        let mut conn = self.connect().await?;
        let result = fongo_sync_client::queued_uploads_page(&mut conn, library, after, limit).await;
        let _ = conn.close().await;
        result
    }

    /// Lists pending downloads and their saved progress in hash and size order.
    /// Includes unstarted, leased and parked files, even if [`Self::file_status`]
    /// would show an upload. No network or file store access.
    ///
    /// Start with `None` and a positive limit. Continue with the last reference
    /// until a page is empty. Refresh from the start for newer changes.
    /// For offline recovery use [`Self::recover_downloads`] instead.
    pub async fn queued_downloads_page(
        &self,
        library: LibraryId,
        after: Option<FileRef>,
        limit: usize,
    ) -> Result<Vec<(FileRef, FileStatus)>, Error> {
        let mut conn = self.connect().await?;
        let result =
            fongo_sync_client::queued_downloads_page(&mut conn, library, after, limit).await;
        let _ = conn.close().await;
        result
    }

    /// Checks which completed local copies the application may remove now.
    /// Answers follow the input order, including duplicates. This may query
    /// the server and never deletes files. Uses the same clock and membership
    /// rules as [`Self::upload`].
    ///
    /// Keep the bytes on error or a false answer. Coordinate local edits
    /// with removal and never cache a positive answer. A new reference can
    /// still race with server deletion after this check. See
    /// [`fongo_sync_client::may_drop`] for the full conditions and limits.
    pub async fn may_drop<T: Transport>(
        &self,
        transport: &T,
        credentials: &Credentials,
        now: impl Fn() -> u64 + Sync,
        hashes: &[ContentHash],
    ) -> Result<Vec<bool>, SyncError> {
        let _guard = self.transfer_guard()?;
        let (mut conn, version) = self.transfer_connection(credentials.library_id()).await?;
        let mut advice = fongo_sync_client::may_drop(
            &mut conn,
            self.replica(),
            transport,
            credentials,
            now,
            hashes,
        )
        .await
        .map_err(SyncError::Client)?;
        if advice.contains(&true) && data_version(&mut conn).await? != version {
            advice.fill(false);
        }
        let _ = conn.close().await;
        Ok(advice)
    }

    /// Removes one completed attachment from this library's private Unix store
    /// only if [`Self::may_drop`] permits it. Returns true only for a removal.
    /// A missing file, changed database, concurrent import or replacement
    /// can return false. Conflicting app transfers return [`SyncError::Busy`].
    ///
    /// Coordinate all openers through the same state directory, exclude raw
    /// client transfers and use the correct store for this library. Coordinate
    /// new references with eviction as described for [`Self::may_drop`].
    /// Once the final local check starts it may finish after cancellation.
    /// On a filesystem error the file may already be gone. Check the store
    /// before retrying or fetching again.
    #[cfg(unix)]
    pub async fn evict<T: Transport>(
        &self,
        transport: &T,
        credentials: &Credentials,
        store: &crate::DirectoryStore,
        now: impl Fn() -> u64 + Sync,
        file: FileRef,
    ) -> Result<bool, SyncError> {
        let guard = self.exclusive_transfer_guard()?;
        let (mut conn, version) = self.transfer_connection(credentials.library_id()).await?;
        let Some(original) = store
            .pin(file)
            .await
            .map_err(|e| SyncError::Client(Error::Store(e)))?
        else {
            return Ok(false);
        };
        let allowed = fongo_sync_client::may_drop(
            &mut conn,
            self.replica(),
            transport,
            credentials,
            now,
            &[file.hash],
        )
        .await
        .map_err(SyncError::Client)?;
        if allowed != [true] {
            return Ok(false);
        }
        // Take the SQLite lock only once the blocking worker is ready.
        // Cancellation cannot release either lock while unlink is pending.
        let store = store.clone();
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            tokio::runtime::Handle::current().block_on(async {
                let mut tx = conn
                    .begin_with("BEGIN IMMEDIATE")
                    .await
                    .map_err(SyncError::Database)?;
                let current = data_version(&mut tx).await?;
                let removed = if current == version {
                    store
                        .remove_pinned(file, original)
                        .map_err(|e| SyncError::Client(Error::Store(e)))
                } else {
                    Ok(false)
                };
                tx.rollback().await.map_err(SyncError::Database)?;
                removed
            })
        })
        .await
        .map_err(|e| SyncError::Client(Error::Application(Box::new(e))))?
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

    /// Removes abandoned partial downloads from this library's private directory.
    /// Keeps every partial named by the queue regardless of its lease or progress.
    /// Returns the number removed. A failed pass may be retried.
    ///
    /// Pass only the store belonging to this database and library. All openers
    /// must use the same state directory or be clones of this handle. Exclude
    /// direct client transfers yourself. A concurrent app transfer, recovery,
    /// leave or move returns [`SyncError::Busy`] before inspecting the store.
    #[cfg(all(
        unix,
        not(any(target_os = "espidf", target_os = "horizon", target_os = "redox"))
    ))]
    pub async fn cleanup_downloads(
        &self,
        library: LibraryId,
        store: &crate::DirectoryStore,
    ) -> Result<usize, SyncError> {
        let guard = self.exclusive_transfer_guard()?;
        let (mut conn, _) = self.transfer_connection(library).await?;
        let queued = fongo_sync_client::queued_partials(&mut conn, library).await;
        let _ = conn.close().await;
        store
            .cleanup_partials(queued.map_err(SyncError::Client)?, guard)
            .await
            .map_err(|e| SyncError::Client(Error::Store(e)))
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
    /// A conflict with a leave or move returns [`Error::Application`] carrying
    /// [`SyncError::Busy`]. Retry the page after the operation finishes.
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
        let _guard = self
            .transfer_guard()
            .map_err(|e| Error::Application(Box::new(e)))?;
        let mut conn = self.connect_for_round().await?;
        let result = async {
            let mut tx = conn.begin().await?;
            self.check_attachment_schema(&mut tx, None)
                .await
                .map_err(|e| match e {
                    SyncError::Client(error) => error,
                    other => Error::Application(Box::new(other)),
                })?;
            let files = recoverable_downloads(&mut tx, library, now(), after, limit).await?;
            tx.rollback().await?;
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
