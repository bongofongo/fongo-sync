//! [`Library::purge`]: the file fields of deleted rows cleared, so that their files can go.

use fongo_sync_client::protocol::LibraryId;
use sqlx::sqlite::SqliteConnection;
use sqlx::{ConnectOptions, Connection};

use crate::library::{Hooks, Library, kernel_present};
use crate::round::SyncError;

/// About how many deleted rows one step of a purge looks at.
const PURGE_ROWS: usize = 200;

/// How far after now a purge's `before` may be; `u64::MAX` aside, one later is taken for a
/// mistake.
const AHEAD: u64 = 24 * 60 * 60;

impl<H: Hooks> Library<H> {
    /// Clears the fields naming files of rows deleted before `before` (seconds since the Unix
    /// epoch, as `now` gives them, by the clock of the winning deletion; `u64::MAX` for every
    /// deleted row), so that no change names their files any longer and the server can let them
    /// go once every device has. A `before` more than a day after now, as one in milliseconds
    /// would be, is refused ([`SyncError::PurgeAhead`]). Which rows, and why a clearing never
    /// shows, is
    /// [`Replica::purge_step`](fongo_sync_client::sqlite::Replica::purge_step)'s to say: a row
    /// is cleared once its deletion has been collected, as a sync collects it. Each clearing is a
    /// local write the next sync sends; how many there were.
    ///
    /// It runs in steps of about 200 deleted rows, each a transaction of its own taken in the
    /// library's turn, after its syncs, and paced by its pacer as a bulk writer is: a step waits
    /// out the pacer's pause outside the turn, so that a sync asked meanwhile goes first. A step
    /// notes in its transaction the contents its rows stopped naming, as candidates for this
    /// device to retire ([`fongo_sync_client::note_files`]), for `library`, the library's id;
    /// `now` is the current Unix time in seconds. Each step stops the purge with
    /// [`SyncError::Off`] where the kernel holds nothing of `library`, as before its first sync,
    /// and after a leave, though another library was made or joined since. A purge that fails
    /// keeps the steps before; running it again finishes it.
    pub async fn purge(
        &self,
        library: LibraryId,
        before: u64,
        now: impl Fn() -> u64,
    ) -> Result<usize, SyncError> {
        let options = self
            .database_options()
            .clone()
            .busy_timeout(self.rounds_policy().busy_timeout);
        let mut conn = options.connect().await.map_err(SyncError::Database)?;
        let purged = self.purge_on(&mut conn, library, before, &now).await;
        let _ = conn.close().await;
        purged
    }

    async fn purge_on(
        &self,
        conn: &mut SqliteConnection,
        library: LibraryId,
        before: u64,
        now: &impl Fn() -> u64,
    ) -> Result<usize, SyncError> {
        let at = now();
        if before != u64::MAX && before > at.saturating_add(AHEAD) {
            return Err(SyncError::PurgeAhead { before, now: at });
        }
        if !kernel_present(conn).await.map_err(SyncError::Database)? {
            return Err(SyncError::Off);
        }
        let before = before.saturating_mul(1000);
        let mut from = None;
        let mut cleared = 0;
        loop {
            let turn = loop {
                self.pacer().ready().await;
                let turn = self.turn.lock().await;
                if self.pacer().is_ready() {
                    break turn;
                }
            };
            let mut tx = conn
                .begin_with("BEGIN IMMEDIATE")
                .await
                .map_err(SyncError::Database)?;
            if !synced(&mut tx, library)
                .await
                .map_err(SyncError::Database)?
            {
                return Err(SyncError::Off);
            }
            let hold = self.pacer().begin();
            let purged = self
                .replica()
                .purge_step(&mut tx, before, from.as_ref(), PURGE_ROWS)
                .await?;
            fongo_sync_client::note_files(&mut tx, library, &purged.files, now())
                .await
                .map_err(SyncError::Client)?;
            tx.commit().await.map_err(SyncError::Database)?;
            hold.end();
            drop(turn);
            cleared += purged.cleared;
            match purged.next {
                Some(next) => from = Some(next),
                None => return Ok(cleared),
            }
        }
    }
}

/// Whether the client's state records `library`, as it does from that library's first sync until
/// a leave drops the kernel's tables.
async fn synced(conn: &mut SqliteConnection, library: LibraryId) -> Result<bool, sqlx::Error> {
    let state: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master \
         WHERE type = 'table' AND name = 'fongo_client_state')",
    )
    .fetch_one(&mut *conn)
    .await?;
    if !state {
        return Ok(false);
    }
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM main.fongo_client_state WHERE library = ?)")
        .bind(&library.0[..])
        .fetch_one(conn)
        .await
}
