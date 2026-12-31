use std::fs::{File, OpenOptions, TryLockError};
use std::future::Future;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::time::Duration;

use fongo_sync_client::protocol::LibraryId;
use fongo_sync_client::sqlite::core::Change;
use fongo_sync_client::sqlite::{self, Applied, Collected, Error as KernelError, Replica};
use fongo_sync_client::{
    Apply, Credentials, Error as ClientError, Pace, Refused, Standing, SyncReport, Transport,
};
use sqlx::Connection;
use sqlx::sqlite::SqliteConnection;

use crate::lapsed::Asking;
use crate::library::{Hooks, Library, Problem, Step, kernel_present, stop_waiting};
use crate::notices::{self, NoticesError};
use crate::schedule::{Ended, Stop, SyncFailure};

/// The file in a library's state directory whose OS lock is the turn of the one sync of the
/// library at a time across processes. It is never removed: two holders could then lock two
/// files.
pub const SYNC_LOCK_FILE: &str = "sync.lock";

/// How a sync goes on when one round cannot finish it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rounds {
    /// Tries after the first when another connection holds the database. Default 4.
    pub busy_retries: u32,
    /// The wait after the first busy try, doubled after each one after it. Default 100 ms.
    pub busy_backoff: Duration,
    /// How long each try waits for the write lock, shorter than the application's own: a sync
    /// that finds the database locked gives way and tries again rather than wait, since in
    /// rollback-journal mode two waiting writers can only fail anyway. Default 1 s.
    /// Capped at SQLite's maximum of `i32::MAX` milliseconds for both sync and purge.
    pub busy_timeout: Duration,
    /// Rounds a sync runs again after another sync on the same database held its changes back
    /// ([`SyncReport::sending_elsewhere`]). Default 2.
    pub elsewhere_rounds: u32,
}

impl Default for Rounds {
    fn default() -> Rounds {
        Rounds {
            busy_retries: 4,
            busy_backoff: Duration::from_millis(100),
            busy_timeout: Duration::from_secs(1),
            elsewhere_rounds: 2,
        }
    }
}

/// One round of a sync: the pace it started with and what the client reported.
#[derive(Debug)]
pub struct Round {
    /// How long writers had held the write lock, counted by the library's pacer, as the round
    /// began: the sync pauses where one longer sync would have.
    pub held_before: Duration,
    /// What the steps before the round collected. Their file changes are already
    /// recorded in the client's queues, separately from the client report.
    pub prepared: Collected,
    pub report: SyncReport,
}

/// What [`Library::sync`] did, round by round.
#[derive(Debug, Default)]
pub struct Synced {
    pub rounds: Vec<Round>,
    /// Tries that found the database locked by another connection and were made again.
    pub busy_retries: u32,
    /// The library a move that stopped before its switch went to, where [`Library::sync_stored`]
    /// finished it: the device now syncs with it, and the rounds are its. Start the schedule anew
    /// ([`crate::Scheduler::anew`]) unless [`crate::Run::switched_to`] handled the switch.
    pub moved_to: Option<fongo_sync_client::protocol::LibraryId>,
}

impl Synced {
    /// The last round's report: what the sync leaves standing, such as [`SyncReport::head`].
    pub fn last(&self) -> Option<&SyncReport> {
        self.rounds.last().map(|r| &r.report)
    }

    /// Whether the last round needed to continue reading the log or left
    /// sending to another sync. Call sync again soon in either case. A false
    /// result does not rule out blocked changes or rows waiting on constraints.
    pub fn needs_another_round(&self) -> bool {
        self.last()
            .is_some_and(|report| report.more || report.sending_elsewhere)
    }

    /// Changes received over every round.
    pub fn received(&self) -> usize {
        self.rounds.iter().map(|r| r.report.received).sum()
    }

    /// Changes sent over every round.
    pub fn sent(&self) -> usize {
        self.rounds.iter().map(|r| r.report.sent).sum()
    }
}

/// Why [`Library::sync`] failed. Each step commits separately. Even in the
/// failed round, earlier commits and their notices stay. A later sync picks
/// up from the last committed step.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SyncError {
    /// Another operation holds a conflicting sync or attachment lock.
    #[error("another operation is using this library")]
    Busy,
    /// The database has no kernel tables: sync is off for it. [`Library::purge`] says so too
    /// where they hold nothing of the library it was given, as after a leave.
    #[error("sync is off for this library")]
    Off,
    /// [`Library::purge`] was given a time more than a day after now, as a time in milliseconds
    /// rather than seconds would be; both are seconds since the Unix epoch.
    #[error("a purge was asked to clear rows deleted up to a day or more from now")]
    PurgeAhead { before: u64, now: u64 },
    /// The steps before a round or the work of a rescan failed.
    #[error("sync could not prepare this library")]
    Prepare(#[source] Problem),
    /// The client finished, but the round's notices and status could not be
    /// saved. The changes sent and received are already committed.
    #[error("the completed round's notices and status could not be saved")]
    Report(#[source] NoticesError),
    #[error(transparent)]
    Client(ClientError),
    #[error("the library's sync or attachment lock could not be taken")]
    Lock(#[source] std::io::Error),
    #[error("the library's database could not be opened")]
    Database(#[source] sqlx::Error),
    #[error(transparent)]
    Kernel(#[from] KernelError),
    /// [`Library::sync_stored`] could not read the device's identity, or could not finish the
    /// move it found stopped before its switch.
    #[error("the device's identity could not be read, or its move finished")]
    Identity(#[source] Box<crate::MembershipError>),
}

/// A newer database can be discovered before the client runs, or while a
/// stored sync finishes a move. All three paths stop until the app updates.
impl SyncFailure for SyncError {
    fn ended(&self) -> Ended {
        use crate::MembershipError;

        let stop = match self {
            SyncError::Busy => return Ended::NoAttempt,
            SyncError::Client(e) => return e.ended(),
            SyncError::Prepare(Problem::Hook(e)) => Stop::of_application(e.as_ref()),
            SyncError::Prepare(Problem::NewerKernel { .. } | Problem::NewerApplication { .. }) => {
                Some(Stop::NeedsUpdate)
            }
            SyncError::Kernel(e) => Stop::of_kernel(e),
            SyncError::Identity(e) => match e.as_ref() {
                MembershipError::LibraryChanged => return Ended::NoAttempt,
                MembershipError::NewerKernel { .. } => Some(Stop::NeedsUpdate),
                MembershipError::Kernel(e) => Stop::of_kernel(e),
                MembershipError::Move(e) => Stop::of(e),
                _ => None,
            },
            _ => None,
        };
        stop.map_or(Ended::Failed, Ended::Stopped)
    }
}

/// The OS lock on a library's [`SYNC_LOCK_FILE`], released when dropped and by the OS when the
/// process ends.
#[derive(Debug)]
pub struct SyncLock {
    _file: File,
}

impl SyncLock {
    /// The lock, or [`SyncError::Busy`] at once if another holds it.
    pub fn take(state_dir: &Path) -> Result<SyncLock, SyncError> {
        std::fs::create_dir_all(state_dir).map_err(SyncError::Lock)?;
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(state_dir.join(SYNC_LOCK_FILE))
            .map_err(SyncError::Lock)?;
        match file.try_lock() {
            Ok(()) => Ok(SyncLock { _file: file }),
            Err(TryLockError::WouldBlock) => Err(SyncError::Busy),
            Err(TryLockError::Error(e)) => Err(SyncError::Lock(e)),
        }
    }
}

/// The application's [`Apply`] with the pace the library's pacer gives the round, keeping what
/// each of its transactions tells as notices in that transaction, at `at`.
struct Paced<'a, A, H> {
    apply: &'a mut A,
    hooks: &'a H,
    library: LibraryId,
    pace: Pace,
    at: i64,
}

fn noticed(error: NoticesError) -> ClientError {
    match error {
        NoticesError::Database(e) => ClientError::Database(sqlite::Error::Sql(e)),
        other => ClientError::Application(Box::new(other)),
    }
}

impl<A: Apply, H: Hooks> Apply for Paced<'_, A, H> {
    async fn apply(
        &mut self,
        conn: &mut SqliteConnection,
        replica: &Replica,
        changes: &[Change],
    ) -> Result<Applied, ClientError> {
        self.hooks
            .check_schema(conn)
            .await
            .map_err(ClientError::Application)?;
        let applied = self.apply.apply(conn, replica, changes).await?;
        notices::keep(conn, &notices::of_applied(&applied), self.at)
            .await
            .map_err(noticed)?;
        Ok(applied)
    }

    async fn collect(
        &mut self,
        conn: &mut SqliteConnection,
        replica: &Replica,
        rows: usize,
    ) -> Result<Collected, ClientError> {
        self.hooks
            .check_schema(conn)
            .await
            .map_err(ClientError::Application)?;
        let collected = self.apply.collect(conn, replica, rows).await?;
        notices::keep(conn, &notices::of_collected(&collected), self.at)
            .await
            .map_err(noticed)?;
        Ok(collected)
    }

    async fn caught_up(
        &mut self,
        conn: &mut SqliteConnection,
        replica: &Replica,
    ) -> Result<Option<Applied>, ClientError> {
        self.hooks
            .check_schema(conn)
            .await
            .map_err(ClientError::Application)?;
        let applied = self.apply.caught_up(conn, replica).await?;
        if let Some(applied) = &applied {
            notices::keep(conn, &notices::of_applied(applied), self.at)
                .await
                .map_err(noticed)?;
        }
        Ok(applied)
    }

    async fn refused(
        &mut self,
        conn: &mut SqliteConnection,
        refused: &[Refused],
    ) -> Result<(), ClientError> {
        self.hooks
            .check_schema(conn)
            .await
            .map_err(ClientError::Application)?;
        self.apply.refused(conn, refused).await?;
        notices::keep(conn, &notices::of_refused(refused, self.library), self.at)
            .await
            .map_err(noticed)?;
        Ok(())
    }

    fn between(
        &mut self,
        conn: &mut SqliteConnection,
    ) -> impl Future<Output = Result<(), ClientError>> + Send {
        self.apply.between(conn)
    }

    fn pace(&self) -> Pace {
        self.pace
    }

    fn keeps_conflicts(&self) -> bool {
        self.apply.keeps_conflicts()
    }
}

/// How one try of a round ended.
enum Tried {
    Done(Box<Round>, u32),
    /// Another connection held the database: the error, should no try find it free.
    Busy(SyncError),
    ResolvedMeanwhile,
    Failed(SyncError),
}

impl<H: Hooks> Library<H> {
    /// Returns a clone that runs at most `limit` successful rounds per library
    /// per call to [`Self::sync`] or [`Self::sync_stored`] and its switch variant.
    /// Zero counts as one. The original handle is unchanged. Clones still
    /// share the sync turn, pacer and notice stream.
    ///
    /// Use this to yield between rounds on a growing log. The sync saves
    /// the last round as usual and releases the lock on return. Check
    /// [`Synced::needs_another_round`] and arrange another call if needed.
    /// With automatic sync, signal [`crate::Scheduler::notified`] after the run.
    /// The limit does not bound time, busy retries or work within a round.
    /// A stored sync that switches libraries starts a fresh limit at the destination.
    #[must_use]
    pub fn with_round_limit(&self, limit: usize) -> Self {
        let mut limited = self.clone();
        limited.round_limit = limit.max(1);
        limited
    }

    /// Syncs the library with the server `transport` reaches, as `credentials`, in as many rounds
    /// as it takes, subject to [`Self::with_round_limit`]. Calls take turns in this process.
    /// With a state directory ([`crate::Config::state_dir`]), each also takes the library's
    /// [`SyncLock`] across processes, failing at once with [`SyncError::Busy`] if held.
    ///
    /// Each try opens a connection of its own with [`Rounds::busy_timeout`] and closes it before
    /// the next, so nothing that might hold the write lock outlives the try. A round first takes,
    /// in a transaction of its own between the library's [`Hooks`], what an open would: capture
    /// suspended resumes sending what was written meanwhile, or else an install step.
    /// File changes from that step are recorded in the same transaction with
    /// [`fongo_sync_client::note_files`], even if the client later fails to connect.
    /// Then the client's sync runs with `apply`, paced by the library's pacer, which counts what each
    /// round held for the next. Rounds go on while the client reports [`SyncReport::more`], and
    /// up to [`Rounds::elsewhere_rounds`] while another sync on the database is sending; a try
    /// that finds the database locked is made again after a wait doubling from
    /// [`Rounds::busy_backoff`], up to [`Rounds::busy_retries`] times, as is one the client
    /// reports [`ClientError::ResolvedMeanwhile`] for.
    /// If preparation finds the database locked but can still read that the kernel tables
    /// are gone, sync returns [`SyncError::Off`] without retrying.
    ///
    /// After the client finishes, saving the report gets its own busy retries
    /// under the same policy. These retry only the local transaction. A failure
    /// here returns [`SyncError::Report`] without replaying the network round.
    ///
    /// Once the server refused what this device has to send as the library is not entitled
    /// ([`Standing::NotEntitled`]), later syncs still receive what others sent, but ask for the
    /// library's status in place of sending the refused envelope again, and fail the same way
    /// until the server says that the library is entitled. While the server cannot say for now, as
    /// when it limits requests, fails or does not answer, they fail as the question did. A server
    /// that offers no status is sent the envelope each time. This `Library` and its clones
    /// remember the refusal while open; after a restart only [`Self::sync_stored_if_due`] knows of
    /// it, from the schedule, where the last sync before it failed so, and any other sync sends
    /// the envelope once more.
    pub async fn sync<T: Transport, A: Apply>(
        &self,
        transport: &T,
        credentials: &Credentials,
        now: impl Fn() -> u64 + Sync,
        apply: &mut A,
    ) -> Result<Synced, SyncError> {
        let _turn = self.turn.lock().await;
        let _lock = self.sync_lock()?;
        self.rounds_held(transport, credentials, &now, apply).await
    }

    pub(crate) fn sync_lock(&self) -> Result<Option<SyncLock>, SyncError> {
        self.state_dir().map(SyncLock::take).transpose()
    }

    /// The caller holds the turn and the sync lock for all rounds.
    pub(crate) async fn rounds_held<T: Transport, A: Apply>(
        &self,
        transport: &T,
        credentials: &Credentials,
        now: &(impl Fn() -> u64 + Sync),
        apply: &mut A,
    ) -> Result<Synced, SyncError> {
        let asking = Asking {
            transport,
            credentials,
            now,
            refused: &self.unentitled,
        };
        let result = self.rounds_with(&asking, credentials, now, apply).await;
        if let Err(SyncError::Client(e)) = &result
            && e.standing() == Some(Standing::NotEntitled)
        {
            self.unentitled.store(true, Ordering::Relaxed);
        }
        result
    }

    async fn rounds_with<T: Transport, A: Apply>(
        &self,
        transport: &T,
        credentials: &Credentials,
        now: &(impl Fn() -> u64 + Sync),
        apply: &mut A,
    ) -> Result<Synced, SyncError> {
        let policy = self.rounds_policy();
        let mut backoff = policy.busy_backoff;
        let mut synced = Synced::default();
        let (mut busy, mut elsewhere) = (0, 0);
        loop {
            match self.try_round(transport, credentials, now, apply).await {
                Tried::Done(round, retries) => {
                    synced.busy_retries = synced.busy_retries.saturating_add(retries);
                    busy = 0;
                    backoff = policy.busy_backoff;
                    let report = &round.report;
                    let again = synced.rounds.len() + 1 < self.round_limit
                        && (report.more
                            || (report.sending_elsewhere && elsewhere < policy.elsewhere_rounds));
                    if report.sending_elsewhere {
                        elsewhere = elsewhere.saturating_add(1);
                        if again {
                            tokio::time::sleep(policy.busy_backoff).await;
                        }
                    }
                    synced.rounds.push(*round);
                    if !again {
                        return Ok(synced);
                    }
                    continue;
                }
                Tried::Busy(_) if busy < policy.busy_retries => {
                    tokio::time::sleep(backoff).await;
                    // How long the try held the lock is unknown: a wait shorter than the pause is
                    // followed by the pause.
                    if backoff < self.pacer().pause() {
                        self.pacer().after_another_writer();
                    }
                    synced.busy_retries = synced.busy_retries.saturating_add(1);
                }
                Tried::ResolvedMeanwhile if busy < policy.busy_retries => {}
                Tried::ResolvedMeanwhile => {
                    return Err(SyncError::Client(ClientError::ResolvedMeanwhile));
                }
                Tried::Busy(e) | Tried::Failed(e) => return Err(e),
            }
            busy += 1;
            // Double the duration directly. Even a zero wait can outlast
            // the range of a separate power-of-two multiplier.
            backoff = backoff.saturating_mul(2);
        }
    }

    async fn try_round<T: Transport, A: Apply>(
        &self,
        transport: &T,
        credentials: &Credentials,
        now: &(impl Fn() -> u64 + Sync),
        apply: &mut A,
    ) -> Tried {
        let mut conn = match self.connect_for_round().await {
            Ok(conn) => conn,
            Err(e) if sqlx_busy(&e) => return Tried::Busy(SyncError::Database(e)),
            Err(e) => return Tried::Failed(SyncError::Database(e)),
        };
        let mut tried = self
            .round_on(&mut conn, transport, credentials, now, apply)
            .await;
        if !matches!(tried, Tried::Busy(_)) || stop_waiting(&mut conn).await {
            // A writer can prevent preparation even after another process
            // removed sync. Retry unless a read confirms it is off.
            if matches!(tried, Tried::Busy(SyncError::Prepare(Problem::Busy)))
                && matches!(kernel_present(&mut conn).await, Ok(false))
            {
                tried = Tried::Failed(SyncError::Off);
            }
            self.publish_unseen(&mut conn).await;
        }
        let _ = conn.close().await;
        tried
    }

    async fn round_on<T: Transport, A: Apply>(
        &self,
        conn: &mut SqliteConnection,
        transport: &T,
        credentials: &Credentials,
        now: &(impl Fn() -> u64 + Sync),
        apply: &mut A,
    ) -> Tried {
        let pacer = self.pacer();
        pacer.ready().await;
        let prepared = match self
            .file_step(
                conn,
                Step::Prepare,
                credentials.library_id(),
                now,
                None,
                async |_| Ok(()),
            )
            .await
        {
            Ok(collected) => collected,
            Err(error @ SyncError::Prepare(Problem::Busy)) => return Tried::Busy(error),
            Err(SyncError::Client(error)) if client_busy(&error) => {
                return Tried::Busy(SyncError::Client(error));
            }
            Err(error) => return Tried::Failed(error),
        };
        pacer.ready().await;
        let pace = pacer.pace_for_sync(apply.pace());
        let held_before = pace.held;
        let at = i64::try_from(now()).unwrap_or(i64::MAX);
        let mut paced = Paced {
            apply,
            hooks: self.hooks(),
            library: credentials.library_id(),
            pace,
            at,
        };
        let report = fongo_sync_client::sync_with(
            conn,
            self.replica(),
            transport,
            credentials,
            now,
            &mut paced,
        )
        .await;
        match report {
            Ok(report) => {
                pacer.synced(report.held);
                let tellings = notices::of_round(&report, self.replica().registry());
                let found = notices::found_of(&report, at, credentials.library_id());
                let retries = match save_report(conn, &tellings, &found, self.rounds_policy()).await
                {
                    Ok(retries) => retries,
                    Err(error) => return Tried::Failed(SyncError::Report(error)),
                };
                Tried::Done(
                    Box::new(Round {
                        held_before,
                        prepared,
                        report,
                    }),
                    retries,
                )
            }
            Err(e) if client_busy(&e) => Tried::Busy(SyncError::Client(e)),
            Err(ClientError::ResolvedMeanwhile) => Tried::ResolvedMeanwhile,
            Err(e) => Tried::Failed(SyncError::Client(e)),
        }
    }
}

/// Repeating the client round could lose a one-time file failure or
/// conflict. Keep the original report and retry only its transaction.
async fn save_report(
    conn: &mut SqliteConnection,
    tellings: &[notices::Telling],
    found: &notices::Found,
    policy: Rounds,
) -> Result<u32, NoticesError> {
    let mut backoff = policy.busy_backoff;
    let mut retries = 0;
    loop {
        match keep_round(conn, tellings, found).await {
            Ok(()) => return Ok(retries),
            Err(NoticesError::Database(e)) if retries < policy.busy_retries && sqlx_busy(&e) => {
                tokio::time::sleep(backoff).await;
                backoff = backoff.saturating_mul(2);
                retries += 1;
            }
            Err(error) => return Err(error),
        }
    }
}

/// Keeps, in a transaction of its own, what a round that succeeded told beyond its applies and
/// what it found standing.
async fn keep_round(
    conn: &mut SqliteConnection,
    tellings: &[notices::Telling],
    found: &notices::Found,
) -> Result<(), NoticesError> {
    let mut tx = conn
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(NoticesError::Database)?;
    notices::keep(&mut tx, tellings, found.at).await?;
    notices::keep_found(&mut tx, found).await?;
    tx.commit().await.map_err(NoticesError::Database)
}

/// SQLITE_BUSY or SQLITE_LOCKED, with any extended code.
fn sqlite_busy(code: i32) -> bool {
    matches!(code & 0xff, 5 | 6)
}

pub(crate) fn sqlx_busy(e: &sqlx::Error) -> bool {
    e.as_database_error()
        .and_then(|d| d.code())
        .and_then(|c| c.parse::<i32>().ok())
        .is_some_and(sqlite_busy)
}

/// Whether the client's sync failed because another connection held the database.
fn client_busy(e: &ClientError) -> bool {
    match e {
        ClientError::Database(sqlite::Error::Sql(e)) => sqlx_busy(e),
        ClientError::Database(sqlite::Error::Sqlite { code, .. }) => sqlite_busy(*code),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::ConnectOptions;
    use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode};

    #[tokio::test]
    async fn schema_rejection_precedes_each_transactional_apply_callback() {
        struct Refuse;
        impl Hooks for Refuse {
            async fn check_schema(&self, _: &mut SqliteConnection) -> Result<(), crate::BoxError> {
                Err("schema changed".into())
            }
        }
        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        let replica = Replica::new(sqlite::Registry::new(vec![]).unwrap());
        let mut paced = Paced {
            apply: &mut (),
            hooks: &Refuse,
            library: LibraryId([1; 16]),
            pace: Pace::default(),
            at: 0,
        };
        for result in [
            paced.collect(&mut conn, &replica, 1).await.map(drop),
            paced.apply(&mut conn, &replica, &[]).await.map(drop),
            paced.refused(&mut conn, &[]).await,
            paced.caught_up(&mut conn, &replica).await.map(drop),
        ] {
            assert!(
                matches!(&result, Err(ClientError::Application(e)) if e.to_string() == "schema changed"),
                "{result:?}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_busy_report_commit_retries_only_its_transaction() {
        let dir = std::env::temp_dir().join(format!("fongo-report-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("library.db");
        let options = SqliteConnectOptions::new()
            .filename(&path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Delete)
            .busy_timeout(Duration::ZERO);
        let mut conn = options.connect().await.unwrap();
        notices::create(&mut conn).await.unwrap();
        let mut reader = options.connect().await.unwrap();
        // In rollback-journal mode a reader permits both writes but
        // prevents the commit. Each try must roll both writes back.
        let mut read = reader.begin().await.unwrap();
        sqlx::query("SELECT * FROM fongo_app_meta")
            .fetch_all(&mut *read)
            .await
            .unwrap();
        let mut report = SyncReport::default();
        report.files.failed = Some("offline".into());
        let registry = sqlite::Registry::new(vec![]).unwrap();
        let tellings = notices::of_round(&report, &registry);
        let found = notices::found_of(&report, 42, fongo_sync_client::protocol::LibraryId([1; 16]));
        let policy = Rounds {
            busy_retries: 2,
            busy_backoff: Duration::from_secs(1),
            ..Rounds::default()
        };
        let start = tokio::time::Instant::now();
        let error = save_report(&mut conn, &tellings, &found, policy)
            .await
            .unwrap_err();
        assert!(
            matches!(&error, NoticesError::Database(e) if sqlx_busy(e)),
            "{error:?}"
        );
        assert_eq!(start.elapsed(), Duration::from_secs(3));
        read.commit().await.unwrap();
        let counts = || {
            sqlx::query_as::<_, (i64, i64)>(
                "SELECT (SELECT count(*) FROM fongo_app_meta WHERE key = 'found'),
                    (SELECT count(*) FROM fongo_app_notices)",
            )
        };
        assert_eq!(counts().fetch_one(&mut conn).await.unwrap(), (0, 0));
        assert_eq!(
            save_report(&mut conn, &tellings, &found, policy)
                .await
                .unwrap(),
            0
        );
        assert_eq!(counts().fetch_one(&mut conn).await.unwrap(), (1, 1));
        reader.close().await.unwrap();
        conn.close().await.unwrap();
        std::fs::remove_file(path).unwrap();
        std::fs::remove_dir(dir).unwrap();
    }
}
