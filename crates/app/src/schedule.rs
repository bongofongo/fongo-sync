//! When a library syncs on its own, decided in one place so that every part of an application
//! asks the same question: [`Scheduler`]. And [`Health`], what it knows of the library's sync, as
//! a stream.
//!
//! A sync is due at the first ask after the scheduler is made, as when the library opens; when
//! the application requests prompt delivery ([`Scheduler::notified`]); once local writes settle
//! ([`SchedulePolicy::settle`] after the last, or [`SchedulePolicy::max_wait`] after the first
//! while writes go on); every [`SchedulePolicy::interval`] otherwise, to bring in what other
//! devices sent; and, after a failure, once its back-off has passed. A refusal that stands
//! ([`Stop`]) stops automatic syncs until a sync the application asks for succeeds, or the
//! application says what stopped them was put right ([`Scheduler::resume`]).
//!
//! What the scheduler knows is held in memory, and a copy of what must survive a restart, the
//! per-device setting among it, in a file of the state directory the application gives, written
//! whole by syncing a temporary file and renaming it. On Unix the scheduler then syncs the
//! directory. Every change is made under a short lock on a
//! file beside it, after taking in what a scheduler in another process wrote there since this one
//! last read or wrote it, and written past it, so that two processes of one library, such as a
//! background service and the application's window, lose neither's changes. A copy that could
//! not be written is written again at the next ask, and [`Health::file`] says so meanwhile, as it
//! says when the lock could not be taken, or when another process has joined another library.
//!
//! Every call that changes the schedule is async. Where another process holds the lock, the wait
//! for it, and the change, are made in a blocking task of the runtime, which keeps the lock no
//! longer than the change however the caller's future goes: dropped or left unpolled, the change
//! is made all the same, unless the process ends first, as on `std::process::exit`, which waits
//! for no blocking task. Without a runtime the calling thread waits.

use std::fs::TryLockError;
use std::io::Write;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use fongo_sync_client::protocol::LibraryId;
use fongo_sync_client::sqlite::{self, Installed, Mark, Replica};
use fongo_sync_client::{Error as ClientError, Standing};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sqlx::SqliteConnection;
use tokio::sync::watch;

/// A stored job must use the library selected with its transport.
pub(crate) struct StoredTurn<'a, E> {
    mutex: &'a tokio::sync::Mutex<()>,
    library: LibraryId,
    changed: fn() -> E,
}

impl<E> StoredTurn<'_, E> {
    fn stale(&self, state: &State) -> bool {
        !state.still_on(self.library)
    }
}

/// The name of the scheduler's file in the state directory.
pub const SCHEDULE_FILE: &str = "schedule.json";

/// The file beside [`SCHEDULE_FILE`] whose lock every change to it is made under.
pub const SCHEDULE_LOCK_FILE: &str = "schedule.lock";

/// Generations from here up read as unreadable, so that adding to one never overflows.
const HIGHEST_GENERATION: u64 = 1 << 62;

/// The layout of [`SCHEDULE_FILE`] this build writes.
const LAYOUT: u64 = 1;

/// How old a temporary file of an interrupted write must be before an open removes it.
const LEFT_TEMPORARY: Duration = Duration::from_secs(3600);

/// How long a change waits for [`SCHEDULE_LOCK_FILE`] by default before it goes on without.
pub const SCHEDULE_LOCK_WAIT: Duration = Duration::from_secs(3);

/// How long automatic syncs wait after one that was no attempt. Nothing of it is recorded that
/// would move the next one on, so an application that wakes when a sync is due would otherwise
/// ask again at once, over and over, while another process holds the lock.
const NO_ATTEMPT_WAIT: Duration = Duration::from_secs(5);

/// The durations a [`Scheduler`] decides by. With the defaults a device that is not writing can
/// take up to 15 minutes to show an edit another device has sent: this crate opens no channel on
/// which the server could say that something new is there. An application that learns of a change
/// by its own means calls [`Scheduler::notified`]. These times are for rows alone: no sync moves
/// a file, and the application calls [`crate::Library::upload`] and [`crate::Library::download`]
/// itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchedulePolicy {
    /// How long after the last local write a sync waits for more. Default 30 s.
    pub settle: Duration,
    /// How long after the first local write yet to be delivered a sync waits at most while
    /// writes go on. Default 5 min.
    pub max_wait: Duration,
    /// How often a library with nothing to deliver syncs, to bring in what other devices sent,
    /// and how often one stopped by a refusal that may be put right elsewhere checks again
    /// ([`Stop::rechecks`]). Counted from the end of the last sync. Default 15 min.
    pub interval: Duration,
    /// The wait after the first failure in a row; it doubles with each, up to `max_backoff`.
    /// A sync that got further in the server's log before it failed starts the count again, so
    /// that a long log is read in short waits over a link that drops every sync: one that had an
    /// envelope accepted, or that applied some of what it read. A sync that fails applies what it
    /// read first; one cut off loses what it had not applied, up to
    /// [`Pace::apply`](fongo_sync_client::Pace::apply) changes. While an envelope waits that was
    /// sent in vain, only having one accepted counts, so that it does not go up again and again
    /// because other devices write. Default 30 s.
    pub first_backoff: Duration,
    /// The longest wait after a failure. Default 30 min.
    pub max_backoff: Duration,
}

impl Default for SchedulePolicy {
    fn default() -> SchedulePolicy {
        SchedulePolicy {
            settle: Duration::from_secs(30),
            max_wait: Duration::from_secs(5 * 60),
            interval: Duration::from_secs(15 * 60),
            first_backoff: Duration::from_secs(30),
            max_backoff: Duration::from_secs(30 * 60),
        }
    }
}

impl SchedulePolicy {
    /// The wait after `failures` failures in a row: doubling sixteen times at most.
    pub fn backoff(&self, failures: u32) -> Duration {
        let doublings = failures.saturating_sub(1).min(16);
        self.first_backoff
            .saturating_mul(2u32.pow(doublings))
            .min(self.max_backoff)
    }
}

/// Why the next automatic sync is when it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Due {
    /// No sync has ended since the scheduler was made, or since automatic syncs started again.
    Open,
    /// [`Scheduler::notified`] signalled changes, or a scheduled stored sync
    /// returned with another round needed.
    Notified,
    /// Something written here since the last sync began is yet to be collected. Changes a sync
    /// collected and left in the outbox go with the next sync, on its own schedule: a sync that
    /// succeeded leaves them while the log is still being hashed, and one that failed backs off.
    LocalChanges,
    /// Nothing waits to be delivered; the sync brings in what other devices sent.
    Idle,
    /// The last sync failed, and its back-off ends then. The back-off is waited out after a
    /// restart too, where [`Due::Open`] would sync at once.
    Retry,
    /// What stopped automatic syncs still stands ([`Schedule::stopped_by`]).
    Stopped,
}

/// How long automatic syncs wait after failures in a row, counted from the last sync that got
/// further in the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Backoff {
    pub failures: u32,
    pub delay: Duration,
}

/// A refusal that stops automatic syncs: each lasts until something outside the refused sync
/// changes it, so syncing again on a timer would only be refused again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Stop {
    /// [`Standing::DeviceRemoved`].
    DeviceRemoved,
    /// [`Standing::NotAMember`]. It is not checked again: a device that waits for another to add it
    /// ([`fongo_sync_client::add_device`]) syncs on its own once the application, told that it was
    /// added, calls [`Scheduler::resume`], or a sync asked for by hand succeeds.
    NotAMember,
    /// [`Standing::NoSuchLibrary`].
    NoSuchLibrary,
    /// [`Standing::LibraryDeleted`].
    LibraryDeleted,
    /// [`Standing::NotEntitled`]: the server takes nothing new until the library's
    /// subscription is renewed, which another device may do.
    NotEntitled,
    /// [`Standing::LibraryLapsed`]: the server serves nothing of the library until it is
    /// renewed, which another device may do.
    LibraryLapsed,
    /// This build cannot sync the library: the server serves only newer protocols, or a newer
    /// build wrote the database's sync tables or a registry with fields this one lacks,
    /// or the app reported [`crate::NewerSchema`]. Only the refused
    /// application version is stopped ([`Scheduler::new`]). A success
    /// on another version leaves that warning in place.
    NeedsUpdate,
    /// The server's log is not the one this device read or wrote
    /// ([`fongo_sync_client::LogFault`]), found at position `at`.
    LogFault { at: u64 },
}

impl Stop {
    /// The stop a sync's failure means, if any.
    pub fn of(error: &ClientError) -> Option<Stop> {
        if let Some(standing) = error.standing() {
            return match standing {
                Standing::DeviceRemoved => Some(Stop::DeviceRemoved),
                Standing::NotAMember => Some(Stop::NotAMember),
                Standing::NoSuchLibrary => Some(Stop::NoSuchLibrary),
                Standing::LibraryDeleted => Some(Stop::LibraryDeleted),
                Standing::NotEntitled => Some(Stop::NotEntitled),
                Standing::LibraryLapsed => Some(Stop::LibraryLapsed),
                _ => None,
            };
        }
        match error {
            ClientError::NewerProtocol { .. } | ClientError::NewerClientTables { .. } => {
                Some(Stop::NeedsUpdate)
            }
            ClientError::Database(error) => Self::of_kernel(error),
            ClientError::Application(error) => Self::of_application(error.as_ref()),
            ClientError::LogFault(fault) => Some(Stop::LogFault { at: fault.seq() }),
            _ => None,
        }
    }

    pub(crate) fn of_application(error: &(dyn std::error::Error + 'static)) -> Option<Stop> {
        error
            .is::<crate::NewerSchema>()
            .then_some(Stop::NeedsUpdate)
    }

    pub(crate) fn of_kernel(error: &sqlite::Error) -> Option<Stop> {
        match error {
            sqlite::Error::NewerLayout { .. } | sqlite::Error::NewerRegistry { .. } => {
                Some(Stop::NeedsUpdate)
            }
            _ => None,
        }
    }

    /// Whether a sync checks again every [`SchedulePolicy::interval`] while it stands, since it
    /// can be put right from another device. If the check fails transiently, the
    /// next check waits another interval from the end of that attempt.
    pub fn rechecks(self) -> bool {
        matches!(self, Stop::NotEntitled | Stop::LibraryLapsed)
    }

    /// A version change clears NeedsUpdate but cannot resolve a device
    /// removal or another stop that requires explicit recovery.
    fn takes_precedence_over(self, other: Stop) -> bool {
        !self.rechecks()
            && (other.rechecks() || (other == Stop::NeedsUpdate && self != Stop::NeedsUpdate))
    }
}

/// How a sync that failed counts for the schedule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ended {
    /// It failed: automatic syncs back off.
    Failed,
    /// It was refused in a way that stands: automatic syncs stop.
    Stopped(Stop),
    /// It was no attempt, as when another sync held the turn: nothing is recorded, and the next
    /// automatic sync is due as before, though not for a few seconds.
    NoAttempt,
}

/// What a sync's error means for the schedule.
pub trait SyncFailure {
    fn ended(&self) -> Ended;
}

impl SyncFailure for ClientError {
    fn ended(&self) -> Ended {
        Stop::of(self).map_or(Ended::Failed, Ended::Stopped)
    }
}

/// When this device syncs next on its own, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Schedule {
    /// The per-device setting ([`Scheduler::set_automatic`]): off means only when asked.
    pub automatic: bool,
    /// A sync begun through this library's scheduler, in this process, is running.
    pub running: bool,
    /// Milliseconds since the Unix epoch; at or before now when a sync is due. `None` when
    /// automatic sync is off, or stopped by a refusal that does not check again.
    pub next_at: Option<i64>,
    pub why: Option<Due>,
    pub backoff: Option<Backoff>,
    /// What stopped automatic syncs.
    pub stopped_by: Option<Stop>,
}

/// What [`Scheduler::sync_if_due`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IfDue<T> {
    /// It ran the sync, which answered this.
    Ran(T),
    /// `next_at` is in milliseconds since the Unix epoch; `None` when automatic syncs are
    /// stopped by a refusal that does not check again.
    NotDue { next_at: Option<i64>, why: Due },
    /// A sync begun through this library's scheduler, in this process, is running; nothing was
    /// started.
    Running,
    /// The database holds no kernel tables, or automatic sync is off: this device syncs only when
    /// asked, or [`SCHEDULE_FILE`] cannot be read for now, which [`Health::file`] tells apart. A
    /// loop that asks goes on asking, since automatic sync can be back at a later ask.
    Off,
}

/// What the scheduler knows of the library's sync: the stream [`Scheduler::health`] gives. It
/// changes when a sync begins or ends through the library's scheduler, when the setting or a stop
/// changes through it, when the scheduler first looks at the database, and when it reads what a
/// scheduler in another process recorded since, which it does whenever it is asked whether a
/// sync is due.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Health {
    pub status: Status,
    /// The per-device setting: off means only when asked. Off too while `file` says that the
    /// setting cannot be read, or is not this build's or this library's.
    pub automatic: bool,
    /// When the last sync ended, in milliseconds since the Unix epoch.
    pub ended_at: Option<i64>,
    /// Whether [`SCHEDULE_FILE`] holds what the scheduler knows.
    pub file: FileState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Status {
    /// The scheduler has not looked at the database yet: nothing has asked it anything.
    Unknown,
    /// The database holds no kernel tables.
    Off,
    /// A sync begun through the library's scheduler is running. A run dropped without its end
    /// while another process holds the lock counts as running until its end is recorded, up to
    /// the lock's wait ([`Scheduler::with_lock_wait`]).
    Syncing,
    /// The last sync succeeded, or none has ended. A success can leave
    /// entities waiting. See [`crate::Found::waiting`] from [`crate::Library::found`].
    Idle,
    /// Syncs failed in a row, and automatic syncs back off.
    Failing(Backoff),
    /// A refusal that stands stopped automatic syncs.
    Stopped(Stop),
}

/// What [`SCHEDULE_FILE`] holds, against what the scheduler knows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FileState {
    /// What the scheduler knows, or nothing where it knows nothing worth keeping.
    Written,
    /// The last write failed, possibly after the file became visible but before
    /// its directory was synced. The scheduler retries at the next ask.
    NotWritten,
    /// Something the scheduler could not read whole. While the setting is what it could not
    /// read, automatic sync pauses. The next write replaces damaged content, as after a sync
    /// asked for or [`Scheduler::set_automatic`], and ends the pause: what is written is the
    /// setting last known, or on where none is, as with no file, never the pause as the user's
    /// choice. An I/O error prevents replacement until the file can be checked again.
    Unreadable,
    /// A layout a newer build wrote: it is left as it is, never written over, and automatic sync
    /// is off while it stands.
    Newer,
    /// What the scheduler knows, written without the lock beside it, which could not be taken
    /// in time ([`Scheduler::with_lock_wait`]) or at all: a scheduler in another process may
    /// change the file at once and lose this one's change, or its own. The next change or ask
    /// that takes the lock ends it.
    Unlocked,
    /// Another library's schedule, put there since this scheduler wrote or read one of its own
    /// library's: another process of the application left the library and joined that one.
    /// Nothing is written over it, and automatic sync is off here, until [`Scheduler::anew`]
    /// or a restart.
    ///
    /// A scheduler made where the file could not be read whole cannot tell a process of the
    /// library this device left from one of the library it joined: where such a process still
    /// runs beside it, whichever of the two writes its library's schedule first leaves the other
    /// behind, the joined library's among them. A restart of the process left behind ends it.
    LeftBehind,
}

/// One library's schedule. Make one when the library opens, and give it every sync the
/// application runs, automatic or asked for, through [`Scheduler::begin`] and [`Run::end`]
/// ([`Scheduler::sync_if_due`] does both): a sync the application asks for ends a stop and resets
/// the back-off when it succeeds, as an automatic one does.
///
/// A process holds one schedule per state directory: a second scheduler made on the directory
/// while the first lives shares the first's, runs included, so that neither writes over what the
/// other recorded. Each decides by its own policy, clock and version, so where they differ the
/// most eager asker decides when syncs run, and health shows the view of the one that changed it
/// last: give every scheduler of a library the same.
pub struct Scheduler {
    shared: Arc<Shared>,
    policy: SchedulePolicy,
    version: String,
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    lock_wait: Duration,
}

/// What [`Scheduler::begin_if_due`] found under the lock.
enum NotStarted {
    /// The last sync's mark changed while SQLite was being read.
    Recheck,
    NotDue(Next),
    Running,
    Off,
}

/// What every scheduler of one state directory in a process holds together.
struct Shared {
    dir: PathBuf,
    state: Mutex<State>,
    health: watch::Sender<Health>,
}

#[derive(Clone)]
struct State {
    library: LibraryId,
    /// What the scheduler knows that a restart keeps; the file is a copy of it.
    kept: Kept,
    file: FileState,
    /// The file's setting could not be read, so automatic sync waits until the file is repaired
    /// or replaced. Kept apart from the setting, so that no write records it as the user's choice.
    paused: bool,
    /// Keep an I/O failure separate from malformed bytes. Until a read
    /// succeeds we cannot tell whether another writer owns the file.
    read_error: Option<std::io::ErrorKind>,
    /// Generation observed when the user opted out, until file replacement.
    /// A restored backup can contain an earlier forget.
    pending_opt_out: Option<u64>,
    /// The user turned automatic sync on again over an opt-out the file held, until file
    /// replacement: an opt-out found there since is that one, written back by a process that never
    /// learned of the change.
    pending_opt_in: bool,
    /// No write has saved the setting as this scheduler holds it, chosen or forgotten here.
    setting_unsaved: bool,
    /// The generation a setting chosen here was written at without the lock. A process that held
    /// the lock meanwhile may still replace that file with one made from what it read before.
    unlocked_setting: Option<u64>,
    /// A refusal this process has not saved. Reading a partial schedule
    /// can change both file status and generation without resolving it.
    pending_stop: bool,
    /// A manual result from before the first read, kept separately while
    /// partial files supply provisional settings and retry counts.
    pending_result: Option<Box<PendingResult>>,
    /// The highest generation the file was seen to hold: the next write goes past it.
    file_generation: u64,
    /// The file as this scheduler last wrote it, or read it at the open or to take it in: one
    /// that differs was written by another process since.
    last_seen: Option<Vec<u8>>,
    /// Whether the file held this library's schedule as this scheduler last wrote or took it
    /// in: another library's found after is another process's join, which leaves this one
    /// behind.
    named: bool,
    /// The last change could not take the lock.
    unlocked: bool,
    seen: Seen,
    /// Whether the database holds the kernel's tables, once looked at.
    installed: Option<bool>,
    running: bool,
    /// Destination confirmed by the running sync and the notification count
    /// then. A stop or leave can need the new identity before the run ends.
    switched: Option<(LibraryId, u64)>,
    /// A run begun before a join, forget or successful resume ends without effect.
    epoch: u64,
    /// A run may clear or replace only a stop recorded before it began.
    stops: u64,
}

#[derive(Clone)]
struct PendingResult {
    local: Kept,
    /// The first partial file's generation, when it named this library.
    /// An intervening partial read must not move this boundary.
    observed: Option<NonZeroU64>,
}

/// What the schedule knows only while the process lives.
#[derive(Debug, Clone, Default)]
struct Seen {
    /// A sync ended since the scheduler was made.
    attempted: bool,
    waiting: Option<Waiting>,
    /// Notifications counted, and how many of them a sync took.
    notices: u64,
    notices_taken: u64,
    /// No sync is due before this, set by one that was no attempt.
    put_off: Option<i64>,
}

/// Deadlines only carry over while the same database counts forward.
#[derive(Debug, Clone, Copy)]
struct Waiting {
    mark: Mark,
    /// The earliest observed edit, even if the same row is repeatedly rewritten.
    first: i64,
    /// The latest write's timestamp and when we first counted it, which can be
    /// earlier if its timestamp is ahead of the scheduler's clock.
    dated: i64,
    last: i64,
}

impl std::fmt::Debug for Scheduler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Scheduler")
            .field("dir", &self.shared.dir)
            .field("policy", &self.policy)
            .field("version", &self.version)
            .finish_non_exhaustive()
    }
}

impl Scheduler {
    /// The schedule of `library` kept in `state_dir`, a directory of the application's that
    /// holds nothing else of this library's. A schedule found there for another library is not
    /// this one's, but for the per-device setting. `version` is the application's own: a refusal
    /// for want of an update ([`Stop::NeedsUpdate`]) applies only to that version. With the default
    /// policy and the system clock.
    pub fn new(
        state_dir: impl Into<PathBuf>,
        library: LibraryId,
        version: impl Into<String>,
    ) -> Scheduler {
        let shared = Shared::open(state_dir.into(), library);
        let scheduler = Scheduler {
            shared,
            policy: SchedulePolicy::default(),
            version: version.into(),
            clock: Arc::new(system_now),
            lock_wait: SCHEDULE_LOCK_WAIT,
        };
        {
            let mut state = scheduler.state();
            if state.library != library {
                scheduler.start_anew(&mut state, library);
            }
            scheduler.publish(&state);
        }
        scheduler
    }

    pub fn with_policy(mut self, policy: SchedulePolicy) -> Scheduler {
        self.policy = policy;
        self.publish(&self.state());
        self
    }

    /// Reads the time, in milliseconds since the Unix epoch, from `clock` rather than the
    /// system's, as a test does.
    pub fn with_clock(mut self, clock: impl Fn() -> i64 + Send + Sync + 'static) -> Scheduler {
        self.clock = Arc::new(clock);
        self
    }

    /// Waits at most `wait` for [`SCHEDULE_LOCK_FILE`], held by a scheduler in another process,
    /// before a change goes on without it ([`FileState::Unlocked`]), rather than
    /// [`SCHEDULE_LOCK_WAIT`].
    pub fn with_lock_wait(mut self, wait: Duration) -> Scheduler {
        self.lock_wait = wait;
        self
    }

    pub fn policy(&self) -> &SchedulePolicy {
        &self.policy
    }

    /// The stream of [`Health`].
    pub fn health(&self) -> watch::Receiver<Health> {
        self.shared.health.subscribe()
    }

    /// Runs `sync` on `conn` if a sync is due, and answers what it did. Never waits for a sync
    /// in progress: one begun through the library's scheduler answers [`IfDue::Running`]. A sync
    /// that ran and failed fails so, and the schedule counts it as [`SyncFailure::ended`] says;
    /// one dropped while the callback runs, as by a timeout, counts as failed.
    /// Once the callback succeeds, cancellation during the collection check
    /// still records success, using the starting mark if the check is incomplete.
    pub async fn sync_if_due<T, E>(
        &self,
        conn: &mut SqliteConnection,
        replica: &Replica,
        sync: impl AsyncFnOnce(&mut SqliteConnection) -> Result<T, E>,
    ) -> Result<IfDue<T>, E>
    where
        E: SyncFailure + From<sqlite::Error>,
    {
        self.sync_if_due_with_run(conn, replica, async move |conn, _| sync(conn).await)
            .await
    }

    /// Like [`Self::sync_if_due`], also giving the sync its run so it can
    /// report an identity switch through [`Run::switched_to`].
    pub async fn sync_if_due_with_run<T, E>(
        &self,
        conn: &mut SqliteConnection,
        replica: &Replica,
        sync: impl AsyncFnOnce(&mut SqliteConnection, &mut Run) -> Result<T, E>,
    ) -> Result<IfDue<T>, E>
    where
        E: SyncFailure + From<sqlite::Error>,
    {
        self.sync_if_due_with_turn(conn, replica, None, || Ok(None), sync)
            .await
    }

    /// Recheck after an asynchronous identity lookup. Preview the schedule
    /// as in schedule() so a replacement on disk is visible without writing it.
    pub(crate) fn still_on(&self, library: LibraryId) -> bool {
        let mut preview = self.state().clone();
        self.read_into(&mut preview);
        preview.still_on(library)
    }

    /// Whether the last sync found the library not entitled, in this process or before it.
    pub(crate) fn unentitled(&self) -> bool {
        self.stop_of(&self.state().kept) == Some(Stop::NotEntitled)
    }

    /// Capture the library before even opening the round's database connection.
    pub(crate) fn stored_turn<'a, E>(
        &self,
        mutex: &'a tokio::sync::Mutex<()>,
        changed: fn() -> E,
    ) -> StoredTurn<'a, E> {
        StoredTurn {
            mutex,
            library: self.state().library,
            changed,
        }
    }

    /// A stored sync waits for the library turn before taking its starting
    /// write mark and counting cancellation as a failed attempt.
    pub(crate) async fn sync_if_due_with_turn<T, E>(
        &self,
        conn: &mut SqliteConnection,
        replica: &Replica,
        turn: Option<StoredTurn<'_, E>>,
        lock: impl FnOnce() -> Result<Option<crate::SyncLock>, E>,
        sync: impl AsyncFnOnce(&mut SqliteConnection, &mut Run) -> Result<T, E>,
    ) -> Result<IfDue<T>, E>
    where
        E: SyncFailure + From<sqlite::Error>,
    {
        self.locked(|s, lock| s.refresh(lock)).await;
        let installed = self.installed(conn, replica).await?;
        if installed == Installed::Absent {
            return Ok(IfDue::Off);
        }
        let (run, observed_node) = loop {
            let (library, mark, waiting, failures) = {
                let state = self.state();
                if let Some(job) = &turn
                    && job.stale(&state)
                {
                    return Err((job.changed)());
                }
                if !automatic(&state) {
                    return Ok(IfDue::Off);
                }
                if state.running {
                    return Ok(IfDue::Running);
                }
                (
                    state.library,
                    since(&state.kept),
                    state.seen.waiting,
                    state.kept.failures,
                )
            };
            // Keep the schedule lock free during the database read. If the
            // mark moved meanwhile, read again from the new position.
            let Some(mut found) = self
                .pending(conn, replica, &installed, &mark, waiting)
                .await?
            else {
                return Ok(IfDue::Off);
            };
            if failures > 1 {
                found.position = position(conn, library).await;
            }
            let node = found.node;
            let observed_at = self.now();
            match self
                .locked(move |s, lock| s.begin_if_due(lock, library, mark, found, observed_at))
                .await
            {
                Err(NotStarted::Recheck) => continue,
                Ok(run) => break (run, node),
                Err(NotStarted::NotDue(next)) => {
                    return Ok(IfDue::NotDue {
                        next_at: next.at,
                        why: next.why,
                    });
                }
                Err(NotStarted::Running) => return Ok(IfDue::Running),
                Err(NotStarted::Off) => {
                    if let Some(job) = &turn
                        && job.stale(&self.state())
                    {
                        return Err((job.changed)());
                    }
                    return Ok(IfDue::Off);
                }
            }
        };
        // Until started(), dropping the run records NoAttempt. Keep the
        // scheduler reserved while queued, without holding its file lock.
        let guard = if let Some(job) = &turn {
            let guard = job.mutex.lock().await;
            let deferred = self.deferred_after_wait(run.epoch).await;
            // A replacement library's stop or retry belongs to its own job.
            let skipped = if job.stale(&self.state()) {
                Some(Err((job.changed)()))
            } else {
                deferred.map(Ok)
            };
            if let Some(result) = skipped {
                drop(guard);
                run.finish(Some(Ended::NoAttempt), None).await;
                return result;
            }
            Some(guard)
        } else {
            None
        };
        // A leave can finish after admission, including while waiting
        // for either lock. The starting mark checks for the kernel tables
        // without another schema scan.
        let sync_lock = match lock() {
            Ok(lock) => lock,
            Err(error) => {
                drop(guard);
                let result = Err(error);
                run.end(&result).await;
                return result;
            }
        };
        let mark = replica.mark(conn).await;
        if matches!(mark, Err(sqlite::Error::NotInstalled)) {
            self.set_installed(false);
            drop(sync_lock);
            drop(guard);
            run.finish(Some(Ended::NoAttempt), None).await;
            return Ok(IfDue::Off);
        }
        // A leave followed by a rejoin can preserve the remote library ID.
        // Local edits advance the write count but preserve the node.
        if let Some(job) = &turn
            && (job.stale(&self.state())
                || matches!((observed_node, &mark), (Some(node), Ok(start)) if node != start.node))
        {
            drop(sync_lock);
            drop(guard);
            run.finish(Some(Ended::NoAttempt), None).await;
            return Err((job.changed)());
        }
        let position = position(conn, run.library).await;
        let mut run = run.started(mark, position);
        let result = sync(conn, &mut run).await;
        drop(sync_lock);
        drop(guard);
        run.end_with_collection(&result, conn, replica).await;
        result.map(IfDue::Ran)
    }

    /// Refresh after acquiring the library turn. A stop or backoff can
    /// supersede an already due job. Its original local write mark may
    /// have changed, so do not reschedule it on the basis of idle time.
    async fn deferred_after_wait<T>(&self, epoch: u64) -> Option<IfDue<T>> {
        let Some((now, next)) = self
            .locked(move |s, lock| {
                s.refresh(lock);
                let mut state = s.state();
                if !automatic(&state) {
                    return None;
                }
                let now = s.now();
                // A future failure saved while we waited starts its delay now.
                // Keep that origin so the next check won't restart the delay.
                // A queued run must leave a replacement schedule untouched.
                if state.epoch == epoch && normalize(&mut state.kept, now) {
                    s.keep(&mut state, "could not record when to sync next");
                }
                Some((now, s.decide(&state.kept, &state.seen, now)))
            })
            .await
        else {
            return Some(IfDue::Off);
        };
        if matches!(next.why, Due::Stopped | Due::Retry) && next.at.is_none_or(|at| at > now) {
            return Some(IfDue::NotDue {
                next_at: next.at,
                why: next.why,
            });
        }
        None
    }

    /// When this device syncs next on its own, and why; `None` when the database holds no
    /// kernel tables. Includes changes saved by other processes without waiting
    /// for the schedule lock. Apart from checking whether sync is installed,
    /// this leaves the scheduler and its health stream unchanged.
    pub async fn schedule(
        &self,
        conn: &mut SqliteConnection,
        replica: &Replica,
    ) -> Result<Option<Schedule>, sqlite::Error> {
        let installed = self.installed(conn, replica).await?;
        if installed == Installed::Absent {
            return Ok(None);
        }
        let (mut mark, mut waiting) = {
            let state = self.state();
            (since(&state.kept), state.seen.waiting)
        };
        let (mut state, found, observed_at) = loop {
            let Some(found) = self
                .pending(conn, replica, &installed, &mark, waiting)
                .await?
            else {
                return Ok(None);
            };
            let observed_at = self.now();
            let mut preview = self.state().clone();
            self.read_into(&mut preview);
            let latest = since(&preview.kept);
            if latest == mark || preview.running || !automatic(&preview) {
                break (preview, found, observed_at);
            }
            // A sync covered some of the writes we looked at. Use the
            // same starting point as the next sync_if_due decision.
            mark = latest;
            waiting = preview.seen.waiting;
        };
        let stopped_by = self.stop_of(&state.kept);
        if !automatic(&state) {
            return Ok(Some(Schedule {
                automatic: false,
                running: state.running,
                next_at: None,
                why: None,
                backoff: None,
                stopped_by,
            }));
        }
        if state.kept.failures > 1 {
            let position = position(conn, state.library).await;
            state.kept.got_to(position);
        }
        let now = self.now();
        if !state.running {
            observe_writes(&mut state.seen, &found, observed_at.min(now));
        }
        normalize(&mut state.kept, now);
        let next = self.decide(&state.kept, &state.seen, now);
        Ok(Some(Schedule {
            automatic: true,
            running: state.running,
            next_at: next.at,
            why: Some(next.why),
            backoff: next.backoff,
            stopped_by,
        }))
    }

    /// Begins a sync, automatic or asked for: `None` while one begun through the library's
    /// scheduler runs. Pass the result to [`Run::end_with_collection`] or
    /// [`Run::end`]. A run dropped before either future is polled counts as failed.
    pub async fn begin(&self, conn: &mut SqliteConnection, replica: &Replica) -> Option<Run> {
        self.locked(|s, lock| s.refresh(lock)).await;
        let run = {
            let mut state = self.state();
            if state.running {
                return None;
            }
            self.start(&mut state, self.now())
        };
        let mark = replica.mark(conn).await;
        let position = position(conn, run.library).await;
        Some(run.started(mark, position))
    }

    /// Turns automatic sync on or off for this device alone. Off, the device syncs only when
    /// asked. [`Scheduler::forget`] forgets the setting. The setting holds from now on even where
    /// it could not be written, which the error says. Repeating the call or checking
    /// for a due sync retries the write. Repeating the setting repairs a partial
    /// schedule, and repeating "off" recreates a missing file so the setting
    /// survives a restart. A setting that could not be saved is retried
    /// even if another process recorded a sync for this library in the meantime,
    /// as is one saved while another process held the lock too long, where that
    /// one then wrote what it had read before.
    /// If another process writes first, its schedule
    /// is taken in before applying any new setting. It cannot be changed while
    /// [`SCHEDULE_FILE`] is a newer build's
    /// ([`FileState::Newer`]) or another library's ([`FileState::LeftBehind`]).
    pub async fn set_automatic(&self, on: bool) -> std::io::Result<()> {
        self.locked(move |s, lock| s.set_automatic_under(on, lock))
            .await
    }

    fn set_automatic_under(&self, on: bool, lock: &Lock) -> std::io::Result<()> {
        let mut state = self.state();
        self.take_in(&mut state, lock);
        let refused = match state.file {
            FileState::Newer => "the schedule was written by a newer version of the application",
            FileState::LeftBehind => "the schedule is now another library's",
            _ => "",
        };
        if !refused.is_empty() {
            self.publish(&state);
            return Err(std::io::Error::other(refused));
        }
        // A partial schedule may disagree with the setting retained in
        // memory. With no file a restart defaults to automatic sync on.
        if state.kept.only_when_asked != on
            && !state.paused
            && state.read_error.is_none()
            && state.file == FileState::Written
            && (on || self.shared.dir.join(SCHEDULE_FILE).is_file())
        {
            self.publish(&state);
            return Ok(());
        }
        // Without an earlier look at the file nothing tells which opt-out it holds.
        let over_opt_out = state.kept.only_when_asked
            && state.pending_opt_out.is_none()
            && state.last_seen.is_some();
        // A restored schedule can be behind the highest generation seen.
        // Failed writes advance the in-memory generation only, so retain
        // the original observation across retries.
        state.pending_opt_out = if on {
            None
        } else if state.file == FileState::Written {
            Some(state.kept.generation)
        } else {
            state.pending_opt_out.or(Some(state.file_generation))
        };
        state.pending_opt_in = on && (state.pending_opt_in || over_opt_out);
        state.setting_unsaved = true;
        state.kept.only_when_asked = !on;
        state.paused = false;
        self.write_past(&mut state)
    }

    /// Signals a remote change or edits collected by [`crate::Library::settle_and_notify`].
    /// A sync is due on the next check if automatic sync is enabled and neither stopped
    /// nor backing off. The next sync that begins after the signal and counts as an
    /// attempt consumes it.
    pub fn notified(&self) {
        self.state().seen.notices += 1;
    }

    /// Records a refusal that stands, learned outside a sync; it ends the count of failures, as
    /// one a sync ends with does. It outlives a sync running as it is recorded, even one that
    /// succeeds. Each explicit call replaces the previous reason. For a refusal
    /// from a sync, use [`Run::end`] so overlapping checks are reconciled.
    /// A failure to record is logged.
    pub async fn stop(&self, stop: Stop) {
        self.locked(move |s, lock| s.stop_under(stop, lock)).await;
    }

    fn stop_under(&self, stop: Stop, lock: &Lock) {
        let mut state = self.state();
        self.take_in(&mut state, lock);
        if let Some((library, before)) = state.switched.take() {
            self.start_destination(&mut state, lock, library, before);
        }
        state.kept.failures = 0;
        state.pending_stop = true;
        state.kept.stopped = Some(KeptStop::of(stop, &self.version));
        state.kept.stopped_at = Some(self.now());
        state.kept.stop_generation = NonZeroU64::new(state.next_generation());
        state.stops += 1;
        self.keep(&mut state, "could not record that automatic sync stopped");
    }

    /// Starts automatic syncs again, with one due at once, where `solved` says that what stopped
    /// them was put right, as after a renewal or a rejoin. A sync already running finishes
    /// without changing the resumed schedule. A failure to record is logged.
    pub async fn resume(&self, solved: impl FnOnce(Stop) -> bool + Send + 'static) {
        self.locked(move |s, lock| s.resume_under(solved, lock))
            .await;
    }

    fn resume_under(&self, solved: impl FnOnce(Stop) -> bool, lock: &Lock) {
        let mut state = self.state();
        self.take_in(&mut state, lock);
        // Until the switch is recorded, any stop here belongs to the
        // library we left. A destination stop records the switch itself.
        if state.switched.is_some() || !self.stop_of(&state.kept).is_some_and(solved) {
            self.publish(&state);
            return;
        }
        state.pending_stop = false;
        state.kept.stopped = None;
        state.kept.stopped_at = None;
        state.kept.failures = 0;
        state.kept.ended_at = None;
        state.kept.stop_generation = NonZeroU64::new(state.next_generation());
        state.kept.reset_generation = state.kept.stop_generation;
        state.seen.put_off = None;
        state.epoch += 1;
        self.keep(
            &mut state,
            "could not record that automatic sync may start again",
        );
    }

    /// Forgets the schedule of the library this device synced with, keeping the setting, and
    /// starts `library`'s, as when the device joins another. Where a scheduler in another process
    /// already started `library`'s, as when the join was made there, that one is taken in. A sync
    /// of the earlier library still running ends without effect. Ends [`FileState::LeftBehind`].
    /// A failure to record is logged.
    pub async fn anew(&self, library: LibraryId) {
        self.locked(move |s, lock| s.anew_under(library, lock))
            .await;
    }

    fn anew_under(&self, library: LibraryId, lock: &Lock) {
        let mut state = self.state();
        self.take_in(&mut state, lock);
        self.start_anew(&mut state, library);
        if self.take_in(&mut state, lock) {
            self.publish(&state);
            return;
        }
        self.keep(&mut state, "could not record when to sync next");
    }

    /// Forgets the schedule and the setting, as when the device leaves the library. A sync still
    /// running ends without effect. [`SCHEDULE_FILE`] is written as the library's forgotten
    /// schedule, past what any scheduler wrote, so that one of the library in another process
    /// takes the forgetting in rather than write back what it held, and one of another library
    /// passes it by; a newer build's file or another library's is left as it is.
    ///
    /// A forget that could not be written holds in this process, and is written at the next
    /// change or ask that can, unless a scheduler in another process writes the file first, or
    /// this one restarts: the schedule written before it, the setting among it, then stands,
    /// and the setting the forget was to clear carries over to the library the device joins
    /// next.
    pub async fn forget(&self) -> std::io::Result<()> {
        self.locked(|s, lock| s.forget_under(lock)).await
    }

    fn forget_under(&self, lock: &Lock) -> std::io::Result<()> {
        let mut state = self.state();
        self.take_in(&mut state, lock);
        if let Some((library, before)) = state.switched.take() {
            self.start_destination(&mut state, lock, library, before);
        }
        let mut forgotten = State::new(state.library);
        forgotten.kept.forgotten = true;
        forgotten.kept.reset_generation = NonZeroU64::new(state.next_generation());
        forgotten.kept.forget_generation = forgotten.kept.reset_generation;
        forgotten.kept.generation = state.kept.generation;
        forgotten.file_generation = state.file_generation;
        forgotten.read_error = state.read_error;
        forgotten.last_seen = state.last_seen.take();
        forgotten.named = state.named;
        forgotten.unlocked = state.unlocked;
        forgotten.setting_unsaved = true;
        forgotten.epoch = state.epoch + 1;
        forgotten.running = state.running;
        forgotten.installed = state.installed;
        match state.file {
            FileState::Newer => {
                forgotten.kept.only_when_asked = true;
                forgotten.file = FileState::Newer;
            }
            FileState::LeftBehind => forgotten.file = FileState::LeftBehind,
            _ => {}
        }
        *state = forgotten;
        self.write_past(&mut state)
    }

    fn now(&self) -> i64 {
        (self.clock)()
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.shared
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn start_anew(&self, state: &mut State, library: LibraryId) {
        state.kept = Kept {
            library: Some(library),
            only_when_asked: state.kept.only_when_asked,
            generation: state.kept.generation,
            reset_generation: NonZeroU64::new(state.next_generation()),
            forget_generation: state.kept.forget_generation,
            ..Kept::default()
        };
        state.pending_opt_out = None;
        state.pending_opt_in = false;
        state.unlocked_setting = None;
        state.pending_stop = false;
        state.pending_result = None;
        state.library = library;
        state.seen = Seen::default();
        state.switched = None;
        state.epoch += 1;
        state.named = false;
        if state.file == FileState::LeftBehind {
            state.file = if state.paused {
                FileState::Unreadable
            } else {
                FileState::Written
            };
        }
    }

    /// Called under the schedule lock after reading the source schedule.
    /// Only a fresh destination can take the running sync's outcome. Respect
    /// an existing destination schedule and a later join to a third library.
    fn start_destination(
        &self,
        state: &mut State,
        lock: &Lock,
        library: LibraryId,
        before: u64,
    ) -> bool {
        let mut destination = state.clone();
        self.start_anew(&mut destination, library);
        if self.take_in(&mut destination, lock) {
            *state = destination;
            return false;
        }
        if matches!(state.file, FileState::LeftBehind | FileState::Newer) {
            return false;
        }
        destination.seen.notices = state.seen.notices.saturating_sub(before);
        *state = destination;
        true
    }

    /// Another handle on this scheduler's schedule, for work that outlives a borrow of it.
    fn handle(&self) -> Scheduler {
        Scheduler {
            shared: self.shared.clone(),
            policy: self.policy,
            version: self.version.clone(),
            clock: self.clock.clone(),
            lock_wait: self.lock_wait,
        }
    }

    /// Makes `change` under the lock beside [`SCHEDULE_FILE`], taken first: at once where the lock
    /// is free; where another process holds it, in a blocking task that waits for it and holds it
    /// until the change is made, so that the runtime's threads never wait for another process,
    /// and a caller that drops the future or stops polling it keeps the lock no longer. Without a
    /// runtime the calling thread waits.
    async fn locked<R: Send + 'static>(
        &self,
        change: impl FnOnce(&Scheduler, &Lock) -> R + Send + 'static,
    ) -> R {
        let file = match Lock::try_now(&self.shared.dir) {
            Ok(lock) => return change(self, &lock),
            Err(file) => file,
        };
        let wait = self.lock_wait;
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                let scheduler = self.handle();
                runtime
                    .spawn_blocking(move || change(&scheduler, &Lock::wait(file, wait)))
                    .await
                    .unwrap_or_else(|error| std::panic::resume_unwind(error.into_panic()))
            }
            Err(_) => change(self, &Lock::wait(file, wait)),
        }
    }

    /// Takes in what a scheduler in another process recorded since this one last looked, and
    /// writes again what could not be written.
    fn refresh(&self, lock: &Lock) {
        let mut state = self.state();
        self.take_in(&mut state, lock);
        if state.file == FileState::NotWritten && state.read_error.is_none() {
            let _ = self.write_past(&mut state);
        }
        self.publish(&state);
    }

    /// Under `lock`, taken first, takes in what the file holds where it differs from what this
    /// scheduler last wrote or read there, and answers whether it took it as this library's
    /// schedule: a schedule of this library, a stop among it counting as one recorded now; this
    /// library's forgotten schedule, which a forget elsewhere wrote, and which a sync still
    /// running here then ends without changing; another library's, once this scheduler has held
    /// its own library's, which leaves it behind ([`FileState::LeftBehind`]); or a newer build's
    /// file, which turns automatic sync off and stops every write. Another library's forgotten
    /// schedule, or one found before this scheduler held its own, is passed by and written past.
    /// Where the lock could not be taken, it goes on without, and health says so.
    fn take_in(&self, state: &mut State, lock: &Lock) -> bool {
        match lock {
            Lock::Held { .. } => state.unlocked = false,
            Lock::Unlocked(error) => {
                if !state.unlocked {
                    tracing::warn!(
                        %error,
                        "the schedule's lock could not be taken: another process may change it at once"
                    );
                }
                state.unlocked = true;
            }
        }
        self.read_into(state)
    }

    /// Writers hold the schedule lock. A preview can read into a private
    /// copy without it because writers replace the file by atomic rename.
    fn read_into(&self, state: &mut State) -> bool {
        if matches!(state.file, FileState::Newer | FileState::LeftBehind) {
            return false;
        }
        // On a cold open we have no earlier bytes to tell whether the
        // file changed. Reconcile unsaved restrictions with the first
        // intact schedule for this library.
        let recovering = state.read_error.take().is_some()
            && state.last_seen.is_none()
            && state.file == FileState::NotWritten;
        let (mut kept, whole, paused, bytes) = match read(&self.shared.dir) {
            Read::Failed(kind) => {
                state.read_error = Some(kind);
                return false;
            }
            Read::Missing => return false,
            Read::Newer => {
                state.file = FileState::Newer;
                state.kept.only_when_asked = true;
                return false;
            }
            Read::Kept {
                kept,
                whole,
                paused,
                bytes,
            } => (kept, whole, paused, bytes),
        };
        state.file_generation = state.file_generation.max(kept.generation);
        if state.last_seen.as_ref() == Some(&bytes) {
            if !state.unlocked {
                state.unlocked_setting = None;
            }
            return false;
        }
        // Another library's schedule remains its own even when an
        // unrelated field cannot be read.
        if !kept.names(state.library) {
            if state.named && !kept.forgotten {
                tracing::warn!(
                    "another process joined another library: this one syncs no more on its own"
                );
                state.file = FileState::LeftBehind;
                state.paused = paused;
            } else if !state.named && !state.setting_unsaved {
                // The setting is the device's, whichever library it stands with, and may have
                // changed there since this scheduler opened on that schedule or was left behind.
                state.kept.only_when_asked =
                    kept.only_when_asked || (paused && state.kept.only_when_asked);
            }
            return false;
        }
        if recovering && !whole && state.kept.ended_at.is_some() && state.kept.stopped.is_none() {
            // Once a partial file is adopted its failure count may already
            // include the saved streak. Only merge our own attempts on repair.
            state.pending_result = Some(Box::new(PendingResult {
                local: state.kept.clone(),
                observed: kept.library.and(NonZeroU64::new(kept.generation)),
            }));
        }
        // A setting that cannot be read leaves the one known before it, which
        // the next write saves.
        if paused {
            kept.only_when_asked |= state.kept.only_when_asked;
        }
        // On joining a library explicitly named by the file, take in
        // the readable fields just as at open, including any stop.
        if !whole && (state.named || kept.library.is_none()) {
            // A partial file can disable automatic sync but cannot enable it.
            kept.only_when_asked |= state.kept.only_when_asked;
            // A damaged write mark must not hide a newer refusal or retry.
            // Require a known library and generation, and never replace a
            // standing stop with a retry or resume polling a removed device.
            let wait = match (self.stop_of(&state.kept), self.stop_of(&kept)) {
                (Some(old), Some(new)) => !old.takes_precedence_over(new),
                (Some(_), None) => false,
                (None, Some(_)) => true,
                (None, None) => kept.failures > 0 && kept.ended_at.is_some(),
            };
            if kept.library.is_none() || kept.generation <= state.kept.generation || !wait {
                state.kept.only_when_asked = kept.only_when_asked;
                state.paused |= paused;
                // Recognize a repair even when it restores the original bytes.
                state.last_seen = Some(bytes);
                state.file = FileState::Unreadable;
                return false;
            }
        }
        // An older writer has no stop generation. Its reason and time still
        // distinguish a new refusal, and a resume clears the last end time.
        let changed =
            kept.stop_generation.is_some() && kept.stop_generation != state.kept.stop_generation;
        // Before the first sync a preference write also has no end time.
        // A writer that never saw our unsaved stop cannot have cleared it
        // by implication. An explicit reset below still takes precedence.
        let resumed = !state.pending_stop
            && kept.stopped.is_none()
            && kept.ended_at.is_none()
            && (changed || state.kept.stopped.is_some());
        // A later setting change or completed sync may already have
        // replaced the first file written after the reset.
        let reset =
            kept.reset_generation.is_some() && kept.reset_generation != state.kept.reset_generation;
        let restarted = reset || kept.forgotten || resumed;
        // A settings change does not start a new wait. Keep the first
        // observation of a repeatedly edited row until a sync covers it.
        if restarted || since(&kept) != since(&state.kept) {
            state.seen.waiting = None;
        }
        if restarted {
            state.switched = None;
            state.epoch += 1;
        } else if kept.stopped.is_some()
            && (changed
                || kept.stopped != state.kept.stopped
                // A current writer can advance the recheck time without
                // receiving a new refusal. Only older writers need this fallback.
                || (kept.stop_generation.is_none() && kept.stopped_at != state.kept.stopped_at))
        {
            state.stops += 1;
        }
        let mut retry = whole
            && if recovering {
                self.recover_pending(state, &mut kept)
            } else {
                state.pending_stop && !restarted && self.recover_stop(state, &mut kept)
            };
        if whole && let Some(pending) = state.pending_result.take() {
            // Repair can reveal an old reset that the partial file hid.
            // A reset written after that file supersedes the pending result,
            // even if an intermediate read already adopted its generation.
            let reset_since = match (pending.observed, kept.reset_generation) {
                (Some(observed), Some(at)) => at > observed,
                _ => reset,
            };
            if !reset_since && !resumed {
                retry |= self.recover_result(&pending.local, state.file_generation, &mut kept);
            }
        }
        // A resume resets the run history but preserves the preference.
        // A forget may already have been followed by a resume and a sync.
        if whole && let Some(observed) = state.pending_opt_out {
            // Older writers identify a forget only in its original file.
            let forgot = kept
                .forget_generation
                .map(NonZeroU64::get)
                .or_else(|| kept.forgotten.then_some(kept.generation));
            if kept.only_when_asked || forgot.is_some_and(|at| at > observed) {
                state.pending_opt_out = None;
                state.setting_unsaved = false;
            } else {
                kept.only_when_asked = true;
                retry = true;
            }
        } else if whole && state.pending_opt_in {
            // Past a forget, which cleared the opt-out, one is new.
            if kept.only_when_asked && kept.forget_generation == state.kept.forget_generation {
                kept.only_when_asked = false;
                retry = true;
            } else {
                state.pending_opt_in = false;
                state.setting_unsaved = false;
            }
        } else if whole
            && let Some(written) = state.unlocked_setting
            && kept.generation <= written
            && !kept.forgotten
            && kept.only_when_asked != state.kept.only_when_asked
        {
            // Whoever had read the setting would have written past it.
            kept.only_when_asked = state.kept.only_when_asked;
            state.setting_unsaved = true;
            retry = true;
        } else if whole {
            state.setting_unsaved = false;
        }
        if whole {
            state.unlocked_setting = None;
        }
        // Only a recovered local refusal has a generation beyond the file.
        state.pending_stop = kept
            .stop_generation
            .is_some_and(|n| n.get() > state.file_generation);
        state.kept = Kept {
            forgotten: false,
            ..*kept
        };
        state.paused = paused || (state.paused && !whole);
        state.file = if !whole {
            FileState::Unreadable
        } else if retry {
            FileState::NotWritten
        } else {
            FileState::Written
        };
        state.last_seen = Some(bytes);
        state.named = true;
        true
    }

    /// Apply an unsaved refusal without replacing the other writer's sync result.
    fn recover_stop(&self, state: &State, kept: &mut Kept) -> bool {
        // Keep the recovered write mark. A refusal learned while
        // the file was inaccessible belongs to the next write,
        // after every generation on disk, not the in-memory count.
        if let Some(stop) = self.stop_of(&state.kept)
            && self
                .stop_of(kept)
                .is_none_or(|saved| stop.takes_precedence_over(saved))
        {
            // This version never saw the saved retry. Its update warning
            // must leave the deadline intact for a compatible version.
            if stop != Stop::NeedsUpdate {
                kept.failures = 0;
            }
            kept.stopped = state.kept.stopped.clone();
            kept.stopped_at = state.kept.stopped_at;
            kept.stop_generation = NonZeroU64::new(state.file_generation + 1);
            return true;
        }
        false
    }

    /// Merge settings and sync results from before the first successful
    /// read. The recovered file supplies the generation history.
    /// Return whether the combined schedule needs to be saved.
    fn recover_pending(&self, state: &State, kept: &mut Kept) -> bool {
        let mut retry = false;
        // A pending opt-in cannot clear a saved opt-out.
        if state.kept.only_when_asked && !kept.only_when_asked {
            kept.only_when_asked = true;
            retry = true;
        }
        self.recover_stop(state, kept)
            || self.recover_result(&state.kept, state.file_generation, kept)
            || retry
    }

    /// Reconcile only the result. An unreadable setting in a partial file
    /// paused automatic sync but was never a request to turn it off.
    fn recover_result(&self, local: &Kept, file_generation: u64, kept: &mut Kept) -> bool {
        if local.failures == 0
            && local.stopped.is_none()
            && local.success_generation.is_some()
            && let Some(finished) = local.ended_at
            && !kept.forgotten
            && self.stop_of(kept).is_none()
            && kept.ended_at.is_some_and(|at| at < finished)
        {
            // Only a strictly later success can displace the saved
            // result. Keep its mark and idle interval together.
            kept.started = local.started.clone();
            kept.ended_at = Some(finished);
            kept.success_generation = NonZeroU64::new(file_generation + 1);
            kept.failures = 0;
            // No stop applies to this build. Preserve any update warning
            // for a different build that still uses the same directory.
            return true;
        } else if local.failures > 0
            && let Some(failed_at) = local.ended_at
            && !kept.forgotten
            && self.stop_of(kept).is_none()
            && kept.ended_at.is_none_or(|at| at <= failed_at)
        {
            // The two counts cover distinct attempts. A successful
            // manual sync or reset while the file was inaccessible
            // broke the earlier streak.
            let previous = if local.success_generation.is_some() || local.reset_generation.is_some()
            {
                0
            } else {
                kept.failures
            };
            kept.failures = previous.saturating_add(local.failures);
            kept.failed_from = local.failed_from;
            kept.ended_at = Some(failed_at);
            return true;
        }
        false
    }

    /// Whether the database holds the kernel's tables, which health then says.
    async fn installed(
        &self,
        conn: &mut SqliteConnection,
        replica: &Replica,
    ) -> Result<Installed, sqlite::Error> {
        let installed = replica.installed_state(conn).await?;
        self.set_installed(installed != Installed::Absent);
        Ok(installed)
    }

    /// Reuse the layout just read for health. The write query checks
    /// the kernel again in its own snapshot. A leave between those
    /// reads means sync is off, distinct from an installed idle library.
    async fn pending(
        &self,
        conn: &mut SqliteConnection,
        replica: &Replica,
        installed: &Installed,
        since: &Start,
        waiting: Option<Waiting>,
    ) -> Result<Option<PendingWrites>, sqlite::Error> {
        if !matches!(installed, Installed::Current | Installed::Suspended(_)) {
            // The write times of other layouts are unknown.
            return Ok(Some(PendingWrites::default()));
        }
        // Once collection covered the start, let the database exclude
        // examined edits. Restoring a backup rolls that boundary back
        // too, even if new edits have already reused the old count.
        let mut after = since.mark;
        if since.examined {
            after.written = 0;
        }
        // A previously seen future date can still sort after every
        // new edit, even when another row with a later date changed.
        let observed = waiting
            .filter(|old| old.last < old.dated)
            .map_or(after, |old| old.mark);
        let (current, times) = match replica.unsent_since_observed(conn, &after, &observed).await {
            Err(sqlite::Error::NotInstalled) => {
                self.set_installed(false);
                return Ok(None);
            }
            result => result?,
        };
        Ok(Some(PendingWrites {
            node: Some(current.node),
            newer: times.and_then(|t| t.latest_new.map(|last| (observed, last))),
            times: times.map(|t| (current, t.first, t.last)),
            rewound: current < since.mark,
            position: None,
        }))
    }

    fn set_installed(&self, installed: bool) {
        let mut state = self.state();
        state.installed = Some(installed);
        self.publish(&state);
    }

    fn start(&self, state: &mut State, now: i64) -> Run {
        state.running = true;
        self.publish(state);
        Run {
            scheduler: self.handle(),
            library: state.library,
            started: None,
            position: None,
            on_drop: Some(Ended::NoAttempt),
            ended: false,
            generation: state.kept.generation,
            initial_failures: state.kept.failures,
            epoch: state.epoch,
            stops: state.stops,
            renewal: if self.stop_of(&state.kept).is_some_and(Stop::rechecks) {
                match state.kept.stopped_at {
                    Some(at) if now >= at.saturating_add(ms(self.policy.interval)) => {
                        RenewalCheck::DueSince(at)
                    }
                    _ => RenewalCheck::Early,
                }
            } else {
                RenewalCheck::None
            },
            notices: state.seen.notices,
            follow_up: false,
            put_off: false,
        }
    }

    /// The stop that applies to this version of the application.
    fn stop_of(&self, kept: &Kept) -> Option<Stop> {
        kept.stopped.as_ref().and_then(|s| s.stop(&self.version))
    }

    /// Under `lock`, taken first: takes in what the file holds, then what an ask found, so that
    /// the next asks measure from the same times (writes waiting, and times recorded after `now`,
    /// as when the clock was set back, which count from `now`), and starts a run where a sync is
    /// due by what it then knows.
    fn begin_if_due(
        &self,
        lock: &Lock,
        library: LibraryId,
        mark: Start,
        found: PendingWrites,
        observed_at: i64,
    ) -> Result<Run, NotStarted> {
        let mut state = self.state();
        if state.running {
            return Err(NotStarted::Running);
        }
        self.take_in(&mut state, lock);
        if !automatic(&state) {
            self.publish(&state);
            return Err(NotStarted::Off);
        }
        // Two fresh schedules can have identical starting marks. Discard
        // the observation before applying it to a different library.
        if state.library != library || since(&state.kept) != mark {
            self.publish(&state);
            return Err(NotStarted::Recheck);
        }
        // Waiting for the lock counts toward settling. Compare saved times
        // with the clock now, since another writer can finish during the wait.
        let now = self.now();
        observe_writes(&mut state.seen, &found, observed_at.min(now));
        // A restored database can reuse the saved count. Forget it while
        // we still know it is stale, even if the restored copy is clean.
        if found.rewound {
            state.kept.started = None;
        }
        let further = state.kept.got_to(found.position);
        if normalize(&mut state.kept, now) || found.rewound || further {
            self.keep(&mut state, "could not record when to sync next");
        }
        let next = self.decide(&state.kept, &state.seen, now);
        match next.at {
            Some(at) if at <= now => Ok(self.start(&mut state, now)),
            _ => {
                self.publish(&state);
                Err(NotStarted::NotDue(next))
            }
        }
    }

    fn decide(&self, kept: &Kept, seen: &Seen, now: i64) -> Next {
        let mut next = self.decide_by_record(kept, seen, now);
        // One further ahead than the wait was set before the clock was set back.
        let furthest = now.saturating_add(ms(NO_ATTEMPT_WAIT));
        if let Some(until) = seen.put_off.filter(|&at| at > now && at <= furthest) {
            next.at = next.at.map(|at| at.max(until));
        }
        next
    }

    /// Puts the next automatic sync off for a few seconds, for one that was no attempt.
    pub(crate) fn put_off(&self) {
        self.put_off_in(&mut self.state());
    }

    fn put_off_in(&self, state: &mut State) {
        state.seen.put_off = Some(self.now().saturating_add(ms(NO_ATTEMPT_WAIT)));
    }

    fn decide_by_record(&self, kept: &Kept, seen: &Seen, now: i64) -> Next {
        let policy = &self.policy;
        if let Some(stop) = self.stop_of(kept) {
            return Next {
                at: stop.rechecks().then(|| {
                    kept.stopped_at
                        .unwrap_or(now)
                        .saturating_add(ms(policy.interval))
                }),
                why: Due::Stopped,
                backoff: None,
            };
        }
        if kept.failures > 0 {
            let delay = policy.backoff(kept.failures);
            return Next {
                at: Some(kept.ended_at.map_or(now, |t| t.saturating_add(ms(delay)))),
                why: Due::Retry,
                backoff: Some(Backoff {
                    failures: kept.failures,
                    delay,
                }),
            };
        }
        let Some(ended) = kept.ended_at.filter(|_| seen.attempted) else {
            return Next::now(now, Due::Open);
        };
        if seen.notices > seen.notices_taken {
            return Next::now(now, Due::Notified);
        }
        let idle = ended.saturating_add(ms(policy.interval));
        let (at, why) = match seen.waiting {
            Some(Waiting { first, last, .. }) => {
                let local = last
                    .saturating_add(ms(policy.settle))
                    .min(first.saturating_add(ms(policy.max_wait)));
                if local <= idle {
                    (local, Due::LocalChanges)
                } else {
                    (idle, Due::Idle)
                }
            }
            None => (idle, Due::Idle),
        };
        Next {
            at: Some(at),
            why,
            backoff: None,
        }
    }

    /// Records a change to what the scheduler knows, made under the lock taken before
    /// [`Scheduler::take_in`]: written past every generation seen, and shown; a forgotten
    /// schedule is written as one until a write of it succeeds. A failure to write is returned;
    /// what was changed holds anyway, and is written again at the next ask. Nothing is written
    /// over a newer build's file or another library's ([`FileState::LeftBehind`]).
    fn write_past(&self, state: &mut State) -> std::io::Result<()> {
        state.kept.generation = state.next_generation();
        let written = if matches!(state.file, FileState::Newer | FileState::LeftBehind) {
            Ok(())
        } else {
            self.write(state)
        };
        self.publish(state);
        written
    }

    /// [`Scheduler::write_past`], logging a failure to write with `failed`.
    fn keep(&self, state: &mut State, failed: &str) {
        if let Err(error) = self.write_past(state) {
            tracing::warn!(%error, "{failed}");
        }
    }

    fn write(&self, state: &mut State) -> std::io::Result<()> {
        let kept = Kept {
            library: Some(state.library),
            ..state.kept.clone()
        };
        state.file = FileState::NotWritten;
        if let Some(kind) = state.read_error {
            return Err(kind.into());
        }
        // From here the setting is the one written, as every change holds
        // even where the write of it fails.
        state.paused = false;
        let bytes = write(&self.shared.dir, &kept)?;
        // The rename is visible even if syncing the directory fails. Remember
        // these bytes so the next refresh retries instead of treating our own
        // file as a successful write by another process.
        state.file_generation = kept.generation;
        state.last_seen = Some(bytes);
        let own = state.setting_unsaved || state.unlocked_setting.is_some();
        state.unlocked_setting = (own && state.unlocked).then_some(kept.generation);
        state.setting_unsaved = false;
        state.pending_opt_out = None;
        state.pending_opt_in = false;
        state.pending_stop = false;
        state.pending_result = None;
        state.named = true;
        #[cfg(unix)]
        std::fs::File::open(&self.shared.dir)?.sync_all()?;
        state.kept.forgotten = false;
        state.file = FileState::Written;
        Ok(())
    }

    fn publish(&self, state: &State) {
        let kept = &state.kept;
        let status = match state.installed {
            None if !state.running => Status::Unknown,
            Some(false) => Status::Off,
            _ if state.running => Status::Syncing,
            _ => match self.stop_of(kept) {
                Some(stop) => Status::Stopped(stop),
                None if kept.failures > 0 => Status::Failing(Backoff {
                    failures: kept.failures,
                    delay: self.policy.backoff(kept.failures),
                }),
                None => Status::Idle,
            },
        };
        let health = Health {
            status,
            automatic: automatic(state),
            ended_at: kept.ended_at,
            file: match state.file {
                _ if state.read_error.is_some() => FileState::Unreadable,
                FileState::Written if state.unlocked => FileState::Unlocked,
                file => file,
            },
        };
        self.shared.health.send_if_modified(|h| {
            let changed = *h != health;
            *h = health;
            changed
        });
    }
}

impl Shared {
    /// The schedule of `dir` this process holds, or else the one its file holds.
    fn open(dir: PathBuf, library: LibraryId) -> Arc<Shared> {
        static OPEN: Mutex<Vec<(PathBuf, Weak<Shared>)>> = Mutex::new(Vec::new());
        let _ = std::fs::create_dir_all(&dir);
        let key = std::fs::canonicalize(&dir).unwrap_or_else(|_| dir.clone());
        let mut open = OPEN.lock().unwrap_or_else(PoisonError::into_inner);
        open.retain(|(_, shared)| shared.strong_count() > 0);
        if let Some(shared) = open
            .iter()
            .find(|(path, _)| *path == key)
            .and_then(|(_, shared)| shared.upgrade())
        {
            return shared;
        }
        remove_left_temporaries(&dir);
        let mut state = State::new(library);
        match read(&dir) {
            Read::Failed(kind) => {
                state.read_error = Some(kind);
                state.named = true;
            }
            Read::Missing => state.named = true,
            Read::Newer => {
                state.kept.only_when_asked = true;
                state.file = FileState::Newer;
            }
            Read::Kept {
                kept,
                whole,
                paused,
                bytes,
            } => {
                state.file_generation = kept.generation;
                state.paused = paused;
                if kept.names(library) {
                    // Only cache schedules we adopted. A later join can
                    // select the very file we passed by on this open.
                    state.last_seen = Some(bytes);
                    state.named = true;
                    state.kept = Kept {
                        forgotten: false,
                        ..*kept
                    };
                } else {
                    state.kept.only_when_asked = kept.only_when_asked;
                    state.kept.generation = kept.generation;
                }
                if !whole {
                    state.file = FileState::Unreadable;
                }
            }
        }
        let shared = Arc::new(Shared {
            dir,
            state: Mutex::new(state),
            health: watch::Sender::new(Health {
                status: Status::Unknown,
                automatic: true,
                ended_at: None,
                file: FileState::Written,
            }),
        });
        open.push((key, Arc::downgrade(&shared)));
        shared
    }
}

impl State {
    fn still_on(&self, library: LibraryId) -> bool {
        // A switch in this process updates the library. A different process
        // leaves the old ID in memory and marks the schedule left behind.
        self.library == library && self.file != FileState::LeftBehind
    }

    fn next_generation(&self) -> u64 {
        self.kept
            .generation
            .max(self.file_generation)
            .saturating_add(1)
    }

    fn new(library: LibraryId) -> State {
        State {
            library,
            kept: Kept {
                library: Some(library),
                ..Kept::default()
            },
            file: FileState::Written,
            paused: false,
            read_error: None,
            pending_opt_out: None,
            pending_opt_in: false,
            setting_unsaved: false,
            unlocked_setting: None,
            pending_stop: false,
            pending_result: None,
            file_generation: 0,
            last_seen: None,
            named: false,
            unlocked: false,
            seen: Seen::default(),
            installed: None,
            running: false,
            switched: None,
            epoch: 0,
            stops: 0,
        }
    }
}

/// The starting mark and whether collection examined all edits through it.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Start {
    mark: Mark,
    examined: bool,
}

fn since(kept: &Kept) -> Start {
    kept.started
        .as_ref()
        .and_then(KeptMark::mark)
        .unwrap_or(Start {
            mark: Mark {
                node: [0; 16],
                written: 0,
            },
            examined: false,
        })
}

#[derive(Default)]
struct PendingWrites {
    /// Available even when no edits are pending on a supported layout.
    node: Option<[u8; 16]>,
    times: Option<(Mark, i64, i64)>,
    /// Last date among writes since a previously observed future date.
    newer: Option<(Mark, i64)>,
    rewound: bool,
    /// How far in the log the device is, read where failures are counted.
    position: Option<u64>,
}

/// How far in the log of `library` the device got: where it has read and applied to or, while an
/// envelope is recorded as being sent, where the last one the server accepted landed. A sync sends
/// after it has read, so where sending is what fails each sync can still read further. One that
/// fails as it reads, with an envelope recorded, cannot be told apart here and is taken for one
/// that could not send. `None` where that cannot be read.
async fn position(conn: &mut SqliteConnection, library: LibraryId) -> Option<u64> {
    let read = fongo_sync_client::cursor(conn, library).await.ok()?;
    let sending: Result<Option<Option<i64>>, _> = sqlx::query_scalar(
        "SELECT max((SELECT coalesce(max(seq), 0) FROM main.fongo_client_appended
                      WHERE library = ?1),
                    (SELECT coalesce(max(seq), 0) FROM main.fongo_client_passed
                      WHERE library = ?1))
         FROM main.fongo_client_state WHERE library = ?1 AND sending_envelope IS NOT NULL",
    )
    .bind(&library.0[..])
    .fetch_optional(conn)
    .await;
    match sending {
        Ok(None) => Some(read),
        Ok(Some(accepted)) => u64::try_from(accepted.unwrap_or(0)).ok(),
        // Before the first sync the client's tables are not there.
        Err(_) => (read == 0).then_some(0),
    }
}

/// Takes in the writes an ask found waiting, each taken at its date or, where that is after
/// `now`, at the first `now` that saw it, for good.
fn observe_writes(seen: &mut Seen, found: &PendingWrites, now: i64) {
    seen.waiting = found.times.map(|(mark, first, dated)| {
        // A restore can roll back edits we timed even when the count is
        // still ahead of the last sync. A new node is incomparable too.
        let previous = seen.waiting.filter(|old| mark >= old.mark);
        let first = previous.map_or(first, |old| old.first.min(first)).min(now);
        let last = match (previous, found.newer) {
            (Some(old), _) if mark == old.mark && dated == old.dated => old.last,
            (Some(old), Some((since, last))) if old.mark == since => old.last.min(dated).max(last),
            _ => dated,
        }
        .min(now);
        Waiting {
            mark,
            first,
            dated,
            last,
        }
    });
}

/// Times recorded after `now` become `now`, and a stop recorded with no time is taken at `now`:
/// whether anything changed.
fn normalize(kept: &mut Kept, now: i64) -> bool {
    let mut changed = false;
    if kept.ended_at.is_some_and(|t| t > now) {
        kept.ended_at = Some(now);
        changed = true;
    }
    if kept.stopped.is_some() && kept.stopped_at.is_none_or(|t| t > now) {
        kept.stopped_at = Some(now);
        changed = true;
    }
    changed
}

/// Only the interval that was due at the start of a check stays due
/// across a clock correction. Another process can start a new interval.
#[derive(Clone, Copy, PartialEq, Eq)]
enum RenewalCheck {
    None,
    Early,
    DueSince(i64),
}

/// A sync that began through a [`Scheduler`]: while it lives the scheduler answers that one runs.
#[must_use = "a run dropped without its end counts as failed"]
pub struct Run {
    scheduler: Scheduler,
    /// The library whose schedule admitted this run, even if a later
    /// call to `anew` changes the shared scheduler before sync starts.
    pub(crate) library: LibraryId,
    /// The mark of the local writes as the sync began.
    started: Option<Start>,
    /// How far in the log the device was as the sync began.
    position: Option<u64>,
    /// What to record on cancellation. As in record(), None means success.
    on_drop: Option<Ended>,
    ended: bool,
    /// Schedule generation seen before this attempt began.
    generation: u64,
    /// Distinguish a concurrent retry from a settings-only write.
    initial_failures: u32,
    epoch: u64,
    stops: u64,
    renewal: RenewalCheck,
    notices: u64,
    /// Queue another turn only if this run's success still applies.
    pub(crate) follow_up: bool,
    /// The sync answered that it was no attempt, as distinct from a run dropped while queued.
    put_off: bool,
}

impl Run {
    fn started(mut self, mark: Result<Mark, sqlite::Error>, position: Option<u64>) -> Self {
        self.position = position;
        self.started = match mark {
            Ok(mark) => Some(Start {
                mark,
                examined: false,
            }),
            Err(error) => {
                tracing::warn!(%error, "could not read how far local writes are counted");
                None
            }
        };
        self.on_drop = Some(Ended::Failed);
        self
    }

    /// Checks whether collection examined all edits up to this run's starting
    /// mark. This check alone does not supply a sync result. Dropping the run
    /// during it counts as failure. Prefer [`Self::end_with_collection`] after
    /// a manual sync so cancellation preserves the result.
    pub async fn confirm_collection(&mut self, conn: &mut SqliteConnection, replica: &Replica) {
        if let Some(start) = &mut self.started
            && start.mark.written > 0
            && let Ok(examined) = replica.examined_mark(conn).await
            && examined >= start.mark
        {
            start.examined = true;
        }
    }

    /// Use as the callback of [`crate::Library::sync_stored_with_switch`].
    /// At the end of this run, or sooner if the app calls [`Scheduler::stop`]
    /// or [`Scheduler::forget`], start the destination schedule as [`Scheduler::anew`]
    /// would and keep any refusal or retry delay there, including on cancellation.
    /// A successful switch leaves an opening sync due since a destination on
    /// another server may still need its first sync. Do not also call `anew`.
    pub fn switched_to(&mut self, library: LibraryId) {
        let mut state = self.scheduler.state();
        if state.epoch == self.epoch {
            state.switched = Some((library, state.seen.notices));
        }
    }

    /// Records how the sync ended: a success resets the back-off and ends a stop recorded before
    /// it began; a refusal that stands stops automatic syncs; any other failure backs off; one
    /// that was no attempt changes nothing, but that no automatic sync is due for a few
    /// seconds. A transient failure or cancellation
    /// leaves a success saved by another process during the run intact.
    /// If a later attempt already failed after that success, this run's
    /// success also leaves the newer retry in place.
    /// When two processes check an existing lapse, a late renewal refusal,
    /// transient failure or cancellation after
    /// the other check cleared it leaves the successful schedule intact.
    /// If the two checks report different stops, one that prevents further
    /// automatic checks takes precedence over one that schedules another check.
    /// A stop that persists across versions also takes precedence over
    /// [`Stop::NeedsUpdate`], including on a failed manual retry.
    /// An update warning preserves a success or retry recorded during
    /// this run so another app version can still use that schedule.
    /// A failure to record is logged. Once the future is
    /// first polled the end is recorded, even if it is then dropped.
    pub fn end<T, E: SyncFailure>(
        mut self,
        result: &Result<T, E>,
    ) -> impl Future<Output = ()> + Send + use<T, E> {
        let ended = ended(result);
        self.put_off = ended == Some(Ended::NoAttempt);
        self.finish(ended, None)
    }

    /// Like [`Self::end`], checking collection progress on success so a
    /// restored database can reuse write counts. Use the database and replica
    /// passed to [`Scheduler::begin`]. Once polled, cancellation during the
    /// check still records success. An interrupted or failed read leaves the
    /// starting mark in effect without confirming collection.
    pub fn end_with_collection<'a, T, E: SyncFailure>(
        mut self,
        result: &Result<T, E>,
        conn: &'a mut SqliteConnection,
        replica: &'a Replica,
    ) -> impl Future<Output = ()> + Send + use<'a, T, E> {
        let ended = ended(result);
        self.put_off = ended == Some(Ended::NoAttempt);
        self.finish(ended, Some((conn, replica)))
    }

    async fn finish(
        mut self,
        ended: Option<Ended>,
        check: Option<(&mut SqliteConnection, &Replica)>,
    ) {
        // Record the caller's outcome even if cancelled at the first await.
        self.on_drop = ended;
        if ended.is_none()
            && let Some((conn, replica)) = check
        {
            self.confirm_collection(conn, replica).await;
        }
        let scheduler = self.scheduler.handle();
        scheduler
            .locked(move |_, lock| {
                self.ended = true;
                self.record(ended, lock);
            })
            .await;
    }

    fn another_succeeded(&self, kept: &Kept) -> bool {
        kept.success_generation
            .is_some_and(|saved| saved.get() > self.generation)
    }

    /// Whether to keep the schedule another process recorded while this
    /// run was in progress. A setting change alone advances only generation.
    fn superseded(&self, state: &State, ended: Option<Ended>) -> bool {
        let kept = &state.kept;
        // A warning for another version can coexist with our success or
        // retry. Still check for intervening successes and newer retries.
        let other_version = kept.stopped.is_some() && self.scheduler.stop_of(kept).is_none();
        if state.stops != self.stops
            && !(other_version && matches!(ended, None | Some(Ended::Failed)))
        {
            // Preserve the whole newer schedule, including its write mark.
            // A stronger refusal still wins, even if another process
            // cleared a lapse after we observed it.
            return match ended {
                Some(Ended::Stopped(stop)) if !stop.rechecks() => self
                    .scheduler
                    .stop_of(kept)
                    .is_some_and(|current| !stop.takes_precedence_over(current)),
                _ => true,
            };
        }
        let other_succeeded = self.another_succeeded(kept);
        let renewed = self.renewal != RenewalCheck::None && kept.stopped.is_none();
        match ended {
            // A retry after an intervening success belongs to a subsequent
            // attempt. Our earlier run cannot establish that it recovered.
            None => other_succeeded && kept.failures > 0,
            Some(Ended::Failed) => other_succeeded || renewed,
            Some(Ended::Stopped(stop)) => {
                (renewed && stop.rechecks())
                    || self
                        .scheduler
                        .stop_of(kept)
                        .is_some_and(|current| current.takes_precedence_over(stop))
            }
            Some(Ended::NoAttempt) => true,
        }
    }

    fn record(&self, ended: Option<Ended>, lock: &Lock) {
        let scheduler = &self.scheduler;
        let mut state = scheduler.state();
        state.running = false;
        scheduler.take_in(&mut state, lock);
        if state.epoch != self.epoch {
            scheduler.publish(&state);
            return;
        }
        if self.put_off {
            scheduler.put_off_in(&mut state);
        }
        let mut notices = self.notices;
        let mut position = self.position;
        if let Some((library, before)) = state.switched.take() {
            if !scheduler.start_destination(&mut state, lock, library, before) {
                scheduler.publish(&state);
                return;
            }
            notices = 0;
            // It counts the log of the library left.
            position = None;
            if matches!(ended, None | Some(Ended::NoAttempt)) {
                scheduler.keep(&mut state, "could not record the new library's schedule");
                return;
            }
        } else if self.superseded(&state, ended) {
            scheduler.publish(&state);
            return;
        }
        let seen = &mut state.seen;
        seen.attempted = true;
        seen.waiting = None;
        seen.put_off = None;
        seen.notices_taken = seen.notices_taken.max(notices);
        if ended.is_none() && self.follow_up {
            seen.notices += 1;
        }
        let now = scheduler.now();
        let next = state.next_generation();
        let kept = &mut state.kept;
        // An update warning is version-specific. Keep the other run's
        // mark, time and retry count together, even if both clocks agree.
        let keep_result = matches!(ended, Some(Ended::Stopped(Stop::NeedsUpdate)))
            && (self.another_succeeded(kept) || kept.failures > self.initial_failures);
        if !keep_result {
            if let Some(mark) = self.started {
                kept.started = Some(KeptMark::of(mark));
            }
            kept.ended_at = Some(now);
        }
        match ended {
            Some(Ended::Stopped(stop)) => {
                if !keep_result {
                    kept.failures = 0;
                }
                kept.stopped = Some(KeptStop::of(stop, &scheduler.version));
                kept.stopped_at = Some(now);
                kept.stop_generation = NonZeroU64::new(next);
                state.pending_stop = true;
            }
            None => {
                kept.success_generation = NonZeroU64::new(next);
                kept.failures = 0;
                kept.failed_from = None;
                if scheduler.stop_of(kept).is_some() {
                    kept.stopped = None;
                    kept.stopped_at = None;
                    state.pending_stop = false;
                }
            }
            Some(_) => {
                // How far this run got is read at the next ask: a run dropped here cannot.
                kept.got_to(position);
                kept.failures = kept.failures.saturating_add(1);
                kept.failed_from = position;
                // A due check stays due if the clock moves back mid-run, unless
                // another process has already moved the deadline. An early
                // manual failure must leave the automatic deadline alone.
                if scheduler.stop_of(kept).is_some_and(Stop::rechecks)
                    && kept.stopped_at.is_none_or(|at| {
                        self.renewal == RenewalCheck::DueSince(at)
                            || now >= at.saturating_add(ms(scheduler.policy.interval))
                    })
                {
                    kept.stopped_at = Some(now);
                }
            }
        }
        scheduler.keep(&mut state, "could not record when to sync next");
    }
}

/// A run dropped without its end: where the lock is busy and a runtime is there, it is recorded
/// in a blocking task, and the run counts as running until then.
impl Drop for Run {
    fn drop(&mut self) {
        if self.ended {
            return;
        }
        self.ended = true;
        let ended = self.on_drop;
        let file = match Lock::try_now(&self.scheduler.shared.dir) {
            Ok(lock) => return self.record(ended, &lock),
            Err(file) => file,
        };
        let wait = self.scheduler.lock_wait;
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                let run = Run {
                    scheduler: self.scheduler.handle(),
                    library: self.library,
                    started: self.started,
                    position: self.position,
                    on_drop: ended,
                    ended: true,
                    generation: self.generation,
                    initial_failures: self.initial_failures,
                    epoch: self.epoch,
                    stops: self.stops,
                    renewal: self.renewal,
                    notices: self.notices,
                    follow_up: self.follow_up,
                    put_off: self.put_off,
                };
                drop(runtime.spawn_blocking(move || run.record(ended, &Lock::wait(file, wait))));
            }
            Err(_) => self.record(ended, &Lock::wait(file, wait)),
        }
    }
}

fn ended<T, E: SyncFailure>(result: &Result<T, E>) -> Option<Ended> {
    match result {
        Ok(_) => None,
        Err(e) => Some(e.ended()),
    }
}

/// Whether the device syncs on its own: the setting, unless it cannot be read for now or another
/// process joined another library.
fn automatic(state: &State) -> bool {
    state.read_error.is_none()
        && !state.paused
        && !state.kept.only_when_asked
        && state.file != FileState::LeftBehind
}

struct Next {
    at: Option<i64>,
    why: Due,
    backoff: Option<Backoff>,
}

impl Next {
    fn now(now: i64, why: Due) -> Next {
        Next {
            at: Some(now),
            why,
            backoff: None,
        }
    }
}

/// [`SCHEDULE_FILE`]. Times are milliseconds since the Unix epoch.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Kept {
    /// The library the schedule is of, in hex.
    library: Option<LibraryId>,
    /// The library's schedule was forgotten, as when the device left it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    forgotten: bool,
    /// Moves on with every write, past every generation the writer saw, so that what it writes
    /// differs from every file before it.
    generation: u64,
    only_when_asked: bool,
    /// The mark of the local writes when the last sync began: writes counted after it were made
    /// since. A count, so a clock set back cannot hide a write.
    started: Option<KeptMark>,
    ended_at: Option<i64>,
    failures: u32,
    /// How far in the log the device got before the last failure counted, as [`position`] tells:
    /// once it is further, that sync or one since got something done, and only what failed after
    /// it counts.
    #[serde(skip_serializing_if = "Option::is_none")]
    failed_from: Option<u64>,
    stopped: Option<KeptStop>,
    /// Start of the current wait, initially the time of the refusal.
    stopped_at: Option<i64>,
    /// Last successful sync, even if a later write changed the settings.
    #[serde(skip_serializing_if = "Option::is_none")]
    success_generation: Option<NonZeroU64>,
    /// Generation of the last refusal or explicit resume. Two refusals can
    /// share both reason and time, and a setting change advances only generation.
    #[serde(skip_serializing_if = "Option::is_none")]
    stop_generation: Option<NonZeroU64>,
    /// Last resume, forget or fresh start. Runs begun before it cannot
    /// change the schedule, even if they missed the reset itself.
    #[serde(skip_serializing_if = "Option::is_none")]
    reset_generation: Option<NonZeroU64>,
    /// Last explicit forget, the only reset that clears the preference.
    #[serde(skip_serializing_if = "Option::is_none")]
    forget_generation: Option<NonZeroU64>,
}

impl Kept {
    /// Whether this is `library`'s schedule; one that names none is taken as the library's.
    fn names(&self, library: LibraryId) -> bool {
        self.library.is_none_or(|named| named == library)
    }

    /// Forgets all but the last failure where the device has got to `position` in the log since,
    /// and answers whether that changed the wait.
    fn got_to(&mut self, position: Option<u64>) -> bool {
        let further = matches!((self.failed_from, position), (Some(from), Some(to)) if to > from);
        if !further {
            return false;
        }
        self.failed_from = position;
        let fewer = self.failures > 1;
        self.failures = self.failures.min(1);
        fewer
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct KeptMark {
    node: Box<str>,
    written: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    examined: Option<i64>,
}

impl KeptMark {
    fn of(Start { mark, examined }: Start) -> KeptMark {
        KeptMark {
            node: mark
                .node
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
                .into_boxed_str(),
            written: mark.written,
            examined: examined.then_some(mark.written),
        }
    }

    fn mark(&self) -> Option<Start> {
        let mut node = [0; 16];
        if self.written < 0
            || self.examined.is_some_and(|n| n < 0 || n > self.written)
            || self.node.len() != 32
            || !self.node.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return None;
        }
        for (i, byte) in node.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&self.node[2 * i..2 * i + 2], 16).ok()?;
        }
        Some(Start {
            mark: Mark {
                node,
                written: self.written,
            },
            examined: self.examined == Some(self.written),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "stop")]
enum KeptStop {
    DeviceRemoved,
    NotAMember,
    NoSuchLibrary,
    LibraryDeleted,
    NotEntitled,
    LibraryLapsed,
    /// `version` is the application's version that was refused.
    NeedsUpdate {
        version: String,
    },
    LogFault {
        at: u64,
    },
}

impl KeptStop {
    fn of(stop: Stop, version: &str) -> KeptStop {
        match stop {
            Stop::DeviceRemoved => KeptStop::DeviceRemoved,
            Stop::NotAMember => KeptStop::NotAMember,
            Stop::NoSuchLibrary => KeptStop::NoSuchLibrary,
            Stop::LibraryDeleted => KeptStop::LibraryDeleted,
            Stop::NotEntitled => KeptStop::NotEntitled,
            Stop::LibraryLapsed => KeptStop::LibraryLapsed,
            Stop::NeedsUpdate => KeptStop::NeedsUpdate {
                version: version.to_owned(),
            },
            Stop::LogFault { at } => KeptStop::LogFault { at },
        }
    }

    fn stop(&self, version: &str) -> Option<Stop> {
        Some(match self {
            KeptStop::DeviceRemoved => Stop::DeviceRemoved,
            KeptStop::NotAMember => Stop::NotAMember,
            KeptStop::NoSuchLibrary => Stop::NoSuchLibrary,
            KeptStop::LibraryDeleted => Stop::LibraryDeleted,
            KeptStop::NotEntitled => Stop::NotEntitled,
            KeptStop::LibraryLapsed => Stop::LibraryLapsed,
            KeptStop::NeedsUpdate { version: refused } if refused == version => Stop::NeedsUpdate,
            KeptStop::NeedsUpdate { .. } => return None,
            KeptStop::LogFault { at } => Stop::LogFault { at: *at },
        })
    }
}

/// What [`SCHEDULE_FILE`] held.
enum Read {
    Missing,
    Failed(std::io::ErrorKind),
    /// A layout this build does not know.
    Newer,
    /// What could be read, of the file `bytes`; `whole` where every field could. A field that
    /// could not be read is left out, and `paused` says that automatic sync waits for a repair:
    /// the setting could not be read, or not whose schedule it stands in.
    Kept {
        kept: Box<Kept>,
        whole: bool,
        paused: bool,
        bytes: Vec<u8>,
    },
}

fn read(dir: &Path) -> Read {
    let bytes = match std::fs::read(dir.join(SCHEDULE_FILE)) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Read::Missing,
        Err(e) => return Read::Failed(e.kind()),
    };
    let Ok(Value::Object(fields)) = serde_json::from_slice::<Value>(&bytes) else {
        return unreadable(bytes, 0, false);
    };
    let setting = match fields.get("only_when_asked") {
        None => Some(false),
        Some(setting) => setting.as_bool(),
    };
    let only_when_asked = setting.unwrap_or(false);
    match fields.get("layout").and_then(Value::as_u64) {
        Some(LAYOUT) => {}
        Some(layout) if layout > LAYOUT => return Read::Newer,
        _ => return unreadable(bytes, 0, only_when_asked),
    }
    let mut whole = setting.is_some();
    let mut valid_library = true;
    let library = parse(&fields, "library", &mut valid_library);
    let generation = match parse(&fields, "generation", &mut whole) {
        Some(generation) if generation >= HIGHEST_GENERATION => {
            whole = false;
            0
        }
        generation => generation.unwrap_or(0),
    };
    // An absent name is valid in older schedules. A malformed name
    // cannot establish which library a stop or write mark belongs to.
    // Keep only the generation, so a later repair can write past it, and
    // an opt-out, which is the device's whichever library it stands with.
    if !valid_library {
        return unreadable(bytes, generation, only_when_asked);
    }
    // Each recorded event belongs to a write of this schedule, starting
    // at one. A reference to a nonexistent write must not make a damaged
    // file look like a valid reset of a standing stop or retry.
    let event = |name: &str, whole: &mut bool| {
        parse::<NonZeroU64>(&fields, name, whole).filter(|n| {
            let valid = n.get() <= generation;
            *whole &= valid;
            valid
        })
    };
    let kept = Box::new(Kept {
        library,
        forgotten: match fields.get("forgotten") {
            None | Some(Value::Null) => false,
            Some(Value::Bool(forgotten)) => *forgotten,
            Some(_) => {
                whole = false;
                false
            }
        },
        generation,
        only_when_asked,
        // Validate the mark before deciding whether this file is whole.
        // Falling back only in since() would let a malformed mark clear
        // a stop or turn automatic sync back on in a running scheduler.
        started: parse::<KeptMark>(&fields, "started", &mut whole).filter(|started| {
            let valid = started.mark().is_some();
            whole &= valid;
            valid
        }),
        ended_at: parse(&fields, "ended_at", &mut whole),
        failures: parse(&fields, "failures", &mut whole).unwrap_or(0),
        failed_from: parse(&fields, "failed_from", &mut whole),
        stopped: parse(&fields, "stopped", &mut whole),
        stopped_at: parse(&fields, "stopped_at", &mut whole),
        success_generation: event("success_generation", &mut whole),
        stop_generation: event("stop_generation", &mut whole),
        reset_generation: event("reset_generation", &mut whole),
        forget_generation: event("forget_generation", &mut whole),
    });
    Read::Kept {
        kept,
        whole,
        paused: setting.is_none(),
        bytes,
    }
}

/// The schedule when its file, `bytes`, could not be read: automatic sync pauses, and an opt-out
/// found in it still counts.
fn unreadable(bytes: Vec<u8>, generation: u64, only_when_asked: bool) -> Read {
    Read::Kept {
        kept: Box::new(Kept {
            generation,
            only_when_asked,
            ..Kept::default()
        }),
        whole: false,
        paused: true,
        bytes,
    }
}

/// The field `name` of `fields`, `None` where it is missing or null; where it cannot be read,
/// `None`, and `whole` is cleared.
fn parse<T: serde::de::DeserializeOwned>(
    fields: &Map<String, Value>,
    name: &str,
    whole: &mut bool,
) -> Option<T> {
    let value = fields.get(name).filter(|v| !v.is_null())?;
    let parsed = serde_json::from_value(value.clone()).ok();
    if parsed.is_none() {
        *whole = false;
    }
    parsed
}

/// Writes `kept` whole, and answers the bytes written.
fn write(dir: &Path, kept: &Kept) -> std::io::Result<Vec<u8>> {
    let mut fields = match serde_json::to_value(kept)? {
        Value::Object(fields) => fields,
        _ => Map::new(),
    };
    fields.insert("layout".to_owned(), Value::from(LAYOUT));
    let bytes = serde_json::to_vec(&Value::Object(fields))?;
    std::fs::create_dir_all(dir)?;
    let (temporary, mut file) = crate::temporary::create(
        dir,
        &format!(".{SCHEDULE_FILE}."),
        &mut std::fs::OpenOptions::new(),
    )?;
    let written = (|| {
        file.write_all(&bytes)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&temporary, dir.join(SCHEDULE_FILE))
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    written.map(|()| bytes)
}

/// The OS lock on [`SCHEDULE_LOCK_FILE`], held until dropped, and released by the OS when the
/// process ends; or why it could not be taken.
enum Lock {
    Held { _file: std::fs::File },
    Unlocked(std::io::Error),
}

impl Lock {
    /// The lock where it is free, or why it cannot be taken; the file where another holds it.
    fn try_now(dir: &Path) -> Result<Lock, std::fs::File> {
        let file = match Lock::open(dir) {
            Ok(file) => file,
            Err(error) => return Ok(Lock::Unlocked(error)),
        };
        match file.try_lock() {
            Ok(()) => Ok(Lock::Held { _file: file }),
            Err(TryLockError::Error(error)) => Ok(Lock::Unlocked(error)),
            Err(TryLockError::WouldBlock) => Err(file),
        }
    }

    fn open(dir: &Path) -> std::io::Result<std::fs::File> {
        std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(dir.join(SCHEDULE_LOCK_FILE))
    }

    /// The lock, waiting at most `wait` for a scheduler in another process to let go of it, which
    /// it does once its change is written.
    fn wait(file: std::fs::File, wait: Duration) -> Lock {
        let started = Instant::now();
        let mut pause = Duration::from_millis(1);
        loop {
            match file.try_lock() {
                Ok(()) => return Lock::Held { _file: file },
                Err(TryLockError::Error(error)) => return Lock::Unlocked(error),
                Err(TryLockError::WouldBlock) => {
                    let left = wait.saturating_sub(started.elapsed());
                    if left.is_zero() {
                        return Lock::Unlocked(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "another process held the lock too long",
                        ));
                    }
                    std::thread::sleep(pause.min(left));
                    pause = (pause * 2).min(Duration::from_millis(50));
                }
            }
        }
    }
}

/// Removes the temporary files of writes that were interrupted long ago, as by a crash.
fn remove_left_temporaries(dir: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    let prefix = format!(".{SCHEDULE_FILE}.");
    for entry in entries.flatten() {
        if !crate::temporary::matches(&entry.file_name(), &prefix) {
            continue;
        }
        let old = entry
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|modified| modified.elapsed().ok())
            .is_some_and(|age| age > LEFT_TEMPORARY);
        if old {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

fn system_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

fn ms(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::ConnectOptions;

    #[tokio::test]
    async fn a_leave_between_the_layout_and_write_checks_updates_health() {
        let dir = tempfile::tempdir().unwrap();
        let scheduler = Scheduler::new(dir.path(), LibraryId([1; 16]), "1");
        let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
            .in_memory(true)
            .connect()
            .await
            .unwrap();
        let replica = Replica::new(sqlite::Registry::new(vec![]).unwrap());
        replica.install(&mut conn).await.unwrap();
        let installed = scheduler.installed(&mut conn, &replica).await.unwrap();
        assert_eq!(installed, Installed::Current);
        let mark = since(&scheduler.state().kept);
        replica.uninstall(&mut conn).await.unwrap();
        assert!(
            scheduler
                .pending(&mut conn, &replica, &installed, &mark, None)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(scheduler.health().borrow().status, Status::Off);
    }
}
