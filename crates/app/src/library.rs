use std::fmt;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use fongo_sync_client::Credentials;
use fongo_sync_client::protocol::LibraryId;
use fongo_sync_client::sqlite::{
    COLLECT_ROWS, Collected, Error as KernelError, FileChanges, Registry, Replica, Resume,
    installed,
};
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};
use sqlx::{ConnectOptions, Connection, Sqlite, Transaction};

use crate::fence::{self, Refused};
use crate::hosted::{Abandoning, PendingLink, Shown};
use crate::notices::{self, NoticesError, Unseen};
use crate::round::{Rounds, SyncError, sqlx_busy};
use crate::{Pacer, Scheduler};

/// An error of the application's, from its [`Hooks`] or [`Migrations`].
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// A newer application schema that this build cannot sync. Return this
/// error directly in a [`BoxError`] from [`Hooks::check_schema`] to stop
/// scheduled syncs with [`crate::Stop::NeedsUpdate`]. For a transient
/// failure reading the version, return the underlying error instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("application schema version {found} is newer than supported version {known}")]
pub struct NewerSchema {
    /// Schema version recorded in the database.
    pub found: i64,
    /// Latest schema version supported by this build.
    pub known: i64,
}

/// Rows the install at open collects: it is there to install, and leaves collecting to
/// [`Library::settle`] and to syncs, which pace their steps.
pub const OPEN_STEP_ROWS: usize = 1;

/// Passes of steps the open takes at most before the migrations' transaction, each collecting as
/// many rows as waited when it began.
const PASSES: usize = 8;

/// What a [`Library`] is opened with. Of `database`, `Debug` shows only the file: the options'
/// own output shows every pragma, SQLCipher's `key` among them.
#[derive(Clone)]
pub struct Config {
    /// How to connect to the application's database: its file, and the settings every connection
    /// of the application's uses, such as `foreign_keys` and a busy timeout. Each piece of work
    /// opens a connection of its own from these and closes it when done, so a library left idle
    /// holds none. An in-memory database is a new, empty one on every connection: use a file.
    pub database: SqliteConnectOptions,
    pub registry: Registry,
    /// Rows a step of collecting takes, in [`Library::settle`] and before the migrations. By
    /// default [`COLLECT_ROWS`].
    pub collect_rows: usize,
    /// The database's write-lock budget, which [`Library::settle`] and [`Library::sync`] keep to
    /// and which the application's own bulk writers share. One per database: two databases never
    /// share one.
    pub pacer: Arc<Pacer>,
    /// How a sync goes on when one round cannot finish it.
    pub rounds: Rounds,
    /// Directory for the [`crate::SyncLock`] that keeps syncs and membership changes apart
    /// and the [`crate::TRANSFER_LOCK_FILE`] that coordinates transfers and migrations.
    /// Give every opener of the same database the same directory. Without one, only a
    /// [`Library`] and its clones share a turn. Separate opens can run concurrently even in
    /// one process.
    pub state_dir: Option<PathBuf>,
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("database", &self.database.get_filename())
            .field("registry", &self.registry)
            .field("collect_rows", &self.collect_rows)
            .field("pacer", &self.pacer)
            .field("rounds", &self.rounds)
            .field("state_dir", &self.state_dir)
            .finish()
    }
}

impl Config {
    pub fn new(database: SqliteConnectOptions, registry: Registry) -> Config {
        Config {
            database,
            registry,
            collect_rows: COLLECT_ROWS,
            pacer: Arc::new(Pacer::default()),
            rounds: Rounds::default(),
            state_dir: None,
        }
    }
}

/// What the application derives from rows the kernel writes. Before and after run on the connection
/// inside a transaction the library opened, around each install step, resume, rescan and collect step it
/// takes, and must neither commit nor roll it back: what they write is committed with the
/// kernel's work or not at all. A failure rolls the step back. By default they do nothing.
///
/// While the migrations run, the open sets an authorizer of its own on its connection, which
/// replaces any authorizer the connection had and is removed after them, leaving none: set an
/// authorizer of the application's in [`Hooks::after`], or on a connection after the open.
///
/// Implement them with `async fn`; the futures must be `Send`.
pub trait Hooks: Send + Sync + 'static {
    /// Check that this build can work with the application's current schema.
    /// Called under the write lock before [`Self::before`], before each purge
    /// step, before an imported attachment's save callback and before
    /// the client's [`fongo_sync_client::Apply`] callbacks
    /// for collection, apply, refused envelopes and caught-up work. Attachment transfers, recovery,
    /// removal checks and download cleanup check in a read transaction
    /// before starting. Create and join also
    /// check in a read transaction before registration, including before
    /// starting a hosted create link or fetching its token. Moves check in a
    /// read transaction before registration or finishing a pending move
    /// and under the write lock before moving the database. A migration can commit
    /// between these transactions, including while a request is in flight.
    ///
    /// Read only. Allow the old schema during collection before migrations.
    /// On a synced database the migration transaction checks the source
    /// schema before suspending capture and the result before resuming it.
    /// A refusal fails the open with [`OpenError::CannotPause`] or
    /// [`OpenError::CannotResume`], respectively.
    /// An error aborts the step as [`Problem::Hook`] or, inside a client
    /// transaction, [`fongo_sync_client::Error::Application`]. Earlier
    /// commits stand. Return [`NewerSchema`] when sync requires an app
    /// update. Direct application SQL must do its own checks.
    fn check_schema(
        &self,
        conn: &mut SqliteConnection,
    ) -> impl Future<Output = Result<(), BoxError>> + Send {
        let _ = conn;
        async { Ok(()) }
    }

    /// Before the kernel writes, such as to lay temporary triggers that record what it changes.
    fn before(
        &self,
        conn: &mut SqliteConnection,
    ) -> impl Future<Output = Result<(), BoxError>> + Send {
        let _ = conn;
        async { Ok(()) }
    }

    /// After the kernel wrote: `collected` lists the rows it wrote or removed
    /// ([`Collected::touched`]) and what it did to the files rows refer to.
    fn after(
        &self,
        conn: &mut SqliteConnection,
        collected: &Collected,
    ) -> impl Future<Output = Result<(), BoxError>> + Send {
        let _ = (conn, collected);
        async { Ok(()) }
    }
}

impl Hooks for () {}

/// The application's own schema migrations, which [`Library::open`] runs.
///
/// Every device runs the same migrations, so what they rewrite in synced tables must not be sent
/// as edits: on a synced library they run with change capture suspended, and the rows they
/// rewrite become this device's baseline. Implement them with `async fn`; the futures must be
/// `Send`. `()` has none.
pub trait Migrations: Send + Sync {
    /// Whether a migration is waiting. Another opener may migrate meanwhile,
    /// so open asks again under the write lock for each preparation
    /// step, the migration and the ordinary synced open. With a state
    /// directory it also rechecks after attempting the locks. Keep this
    /// check read-only and inexpensive.
    fn pending(
        &self,
        conn: &mut SqliteConnection,
    ) -> impl Future<Output = Result<bool, BoxError>> + Send;

    /// Runs all waiting migrations in one SQLite transaction. It takes
    /// the write lock with `BEGIN IMMEDIATE` and holds it through commit
    /// or rollback. On a synced library this transaction also suspends
    /// capture before the migrations and resumes it afterwards.
    ///
    /// Earlier preparation steps commit independently. Their collected
    /// edits and hook writes survive a migration failure. If the process
    /// exits or the open is cancelled during commit, reopen to find out
    /// whether the migration transaction committed. Record the schema
    /// version in this transaction so [`Migrations::pending`] can tell.
    ///
    /// `run` must pass every error on. Where it goes on past one that ended the transaction, such
    /// as a statement's `OR ROLLBACK`, a trigger's `RAISE(ROLLBACK)` or a full disk, every write
    /// after it is refused and the open fails with [`Refused::TransactionEnded`].
    ///
    /// A transaction begun on `conn` with sqlx (`conn.begin()`), as sqlx's migrator begins one
    /// for each migration, is a savepoint of the open's. The open refuses, failing with
    /// [`Refused`]: `BEGIN`, `COMMIT` and `ROLLBACK` run by `run` itself; `VACUUM`, and setting
    /// `journal_mode`, `synchronous`, `page_size` or `auto_vacuum`, which SQLite does not do inside
    /// a transaction, or does only for a `VACUUM`: they change no row and so need no suspended
    /// capture, so run them before the open; and setting `foreign_keys`, which does nothing inside
    /// a transaction: see [`Migrations::foreign_keys_off`]. It refuses them with an authorizer
    /// of its own, which replaces any authorizer on `conn` while `run` runs, and leaves none
    /// after: see [`Hooks`].
    ///
    /// Every wait for the lock is on a busy timeout, and the waits add up. The open waits on its
    /// own (from [`Config::database`]) at each step before the migrations, again as its
    /// transaction begins, and, in rollback-journal mode, again as it commits, until every reader
    /// has finished, since a commit there needs the database to itself; readers that start
    /// meanwhile wait for it. In WAL mode readers keep their own snapshots
    /// while the migration commits. Other writers wait on their own busy
    /// timeout. Rewriting 100,000 rows can take seconds. Give other
    /// connections a busy timeout longer than the longest migration.
    fn run(&self, conn: &mut SqliteConnection)
    -> impl Future<Output = Result<(), BoxError>> + Send;

    /// Whether the migrations run with foreign keys off, as one that rebuilds a table other
    /// tables reference must, so that dropping the old table deletes no row of theirs. SQLite
    /// turns them off only outside a transaction, so the open does it before its transaction
    /// begins and turns them back on after. It checks every foreign key (`PRAGMA
    /// foreign_key_check`) before the migrations and again before it commits, keeping nothing
    /// where they leave more rows breaking one than broke one before: a row that broke one
    /// already, in whatever table, fails no open. Rows are counted, not named, since a rebuilt or
    /// renamed table names its rows anew: migrations that mend one such row and break another
    /// pass. False by default.
    fn foreign_keys_off(&self) -> bool {
        false
    }
}

impl Migrations for () {
    async fn pending(&self, _conn: &mut SqliteConnection) -> Result<bool, BoxError> {
        Ok(false)
    }

    async fn run(&self, _conn: &mut SqliteConnection) -> Result<(), BoxError> {
        Ok(())
    }
}

/// Why sync cannot go on, though the library is open and the application's data is there.
/// Nothing of the step that met it was kept; the next open, [`Library::settle`] or sync tries
/// again.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Problem {
    /// The kernel's tables were laid down by a newer build of the kernel, which an update of the
    /// application brings. Only such a build uses them; nothing here reads or changes them.
    #[error("this library was synced by a newer version of the application; update to sync it")]
    NewerKernel { found: i64, known: i64 },
    /// The kernel's tables are of a layout this build cannot upgrade, or some are missing.
    /// Leaving sync removes them.
    #[error("this library's sync state cannot be read by this version")]
    UnreadableKernel(#[source] KernelError),
    /// A newer version of the application used the database, under a registry declaring
    /// `collection.field`, which this one lacks.
    #[error("this library was used by a newer version of the application; update to sync it")]
    NewerApplication { collection: String, field: String },
    /// The registry cannot be used on this database: the tables lack what it names, it gives a
    /// field another kind than a registry the database was installed under, or a trigger of the
    /// application's has a name reserved to the kernel. Or the application's connection cannot be
    /// used, as where a hook lowered `SQLITE_LIMIT_LENGTH` on it ([`KernelError::LengthLimit`]). A
    /// fault of the application's: nothing kept is lost, and a sync that met it backs off as any
    /// that failed.
    #[error("the application's sync registry or connection does not fit this database")]
    Registry(#[source] KernelError),
    /// Another connection held the database past the busy timeout.
    #[error("the library is busy")]
    Busy,
    /// A hook of the application's failed.
    #[error("the application's work around a sync step failed")]
    Hook(#[source] BoxError),
    #[error("the database could not be read or written")]
    Database(#[source] sqlx::Error),
    /// The step could not keep a notice for a row it held back.
    #[error("a notice about a row that cannot be sent could not be kept")]
    Notices(#[source] NoticesError),
    /// The client layout could not be used or local file changes could not be queued.
    #[error("the library's client state could not be read or updated")]
    Files(#[source] fongo_sync_client::Error),
    /// Anything else the kernel refused.
    #[error("sync could not bring this library up to date")]
    Kernel(#[source] KernelError),
}

impl Problem {
    pub(crate) fn of_kernel(error: KernelError) -> Problem {
        match error {
            KernelError::NewerLayout { found, known } => Problem::NewerKernel { found, known },
            KernelError::UnknownLayout { .. } | KernelError::Corrupt(_) => {
                Problem::UnreadableKernel(error)
            }
            KernelError::NewerRegistry { collection, field } => {
                Problem::NewerApplication { collection, field }
            }
            KernelError::Registry(_)
            | KernelError::FileKind { .. }
            | KernelError::Reserved { .. }
            | KernelError::LengthLimit { .. } => Problem::Registry(error),
            KernelError::Sqlite { code, .. } if busy(code) => Problem::Busy,
            KernelError::Sql(e) => Problem::of_sql(e),
            other => Problem::Kernel(other),
        }
    }

    fn of_sql(error: sqlx::Error) -> Problem {
        let code = error
            .as_database_error()
            .and_then(|e| e.code())
            .and_then(|code| code.parse::<i32>().ok());
        if code.is_some_and(busy) {
            Problem::Busy
        } else {
            Problem::Database(error)
        }
    }
}

/// SQLITE_BUSY or SQLITE_LOCKED, with any extended code.
fn busy(code: i32) -> bool {
    matches!(code & 0xff, 5 | 6)
}

/// Why [`Library::open`] failed. Any preparation steps that committed
/// before the failure keep their changes, including writes by [`Hooks`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum OpenError {
    /// A pending migration could not take the sync and transfer locks,
    /// or became necessary after an ordinary open began. Retry the open
    /// when the conflicting operation finishes.
    #[error("another operation is using the library during a pending update")]
    Busy,
    /// The migration could not take the sync or transfer lock.
    #[error("the library's sync or attachment lock could not be taken for its update")]
    Lock(#[source] std::io::Error),
    #[error("the library's database could not be opened")]
    Database(#[source] sqlx::Error),
    /// Preparation inside the migration transaction failed before
    /// [`Migrations::run`] could start.
    #[error("the library could not be prepared for its update")]
    CannotPause(#[source] Problem),
    /// A schema check failed, the migration returned an error, or the
    /// foreign key check rejected the result. Any migration writes roll
    /// back. The next open checks again for pending migrations.
    #[error("the library could not be updated")]
    Migrations(#[source] BoxError),
    /// Resuming capture failed. The migration transaction rolls back,
    /// including the schema changes and the suspension of capture.
    #[error("the library could not be made ready to sync after its update")]
    CannotResume(#[source] Problem),
}

/// A library just opened, and what the open found.
#[derive(Debug)]
pub struct Opened<H: Hooks = ()> {
    pub library: Library<H>,
    /// Whether the database had the kernel's tables at the last check during open.
    /// Open checks after the app checks its schema and again under the write
    /// lock when it takes a sync step or runs migrations.
    pub synced: bool,
    /// Whether the application's migrations ran.
    pub migrated: bool,
    /// Why sync cannot go on yet, though the library opened.
    pub problem: Option<Problem>,
    /// Steps remain that [`Library::settle`] takes, or else the next sync: rows waiting to be
    /// collected, rows the install found still to be adopted, an upgrade not finished.
    pub more: bool,
    /// What the collecting before the migrations could not do. The rows it left, their writes
    /// captured, are sent when capture resumes after the migrations, as edits, with what the
    /// migrations made of them. [`Problem::NewerApplication`] here, where [`Self::problem`] is
    /// none, is of a collection this version lacks whose rows name those of one it has: nothing is
    /// collected while its table is there, and the migrations dropped it.
    pub collect_before: Option<Problem>,
}

/// What [`Library::settle`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Settled {
    /// Transactions it took.
    pub steps: usize,
    /// Rows they collected.
    pub rows: usize,
    /// Rows written meanwhile or held back still wait for the next sync.
    /// False if a later step found that another connection uninstalled sync.
    pub more: bool,
}

/// One database of the application's, synced or not yet, with its registry, pacer and hooks.
/// Holds no connection between calls, and nothing once per process: any number can be open at
/// once, each opened when first used. A clone shares the pacer and the hooks.
///
/// `Debug` shows the database's file alone, as that of [`Config`] does.
pub struct Library<H: Hooks = ()> {
    database: SqliteConnectOptions,
    replica: Arc<Replica>,
    pacer: Arc<Pacer>,
    hooks: Arc<H>,
    collect_rows: usize,
    rounds: Rounds,
    pub(crate) round_limit: usize,
    state_dir: Option<Arc<Path>>,
    unseen: Arc<tokio::sync::watch::Sender<Unseen>>,
    /// Queue application notice writes with leave so a stream of short
    /// transactions cannot keep winning the SQLite write lock ahead of it.
    pub(crate) notice_turn: Arc<tokio::sync::Mutex<()>>,
    /// Transfers share access. Leaving and moving require exclusive access.
    pub(crate) transfers: Arc<tokio::sync::RwLock<()>>,
    /// The turn shared by this opening and its clones.
    pub(crate) turn: Arc<tokio::sync::Mutex<()>>,
    /// The credentials the last stored sync went as, which remember the library's devices.
    synced_as: Arc<std::sync::Mutex<Option<Credentials>>>,
    /// The last sync was refused as the library is not entitled.
    pub(crate) unentitled: Arc<AtomicBool>,
    /// The link to a hosted site under way, and what a status shows of it.
    pub(crate) link: Arc<tokio::sync::Mutex<Option<PendingLink>>>,
    pub(crate) shown: Arc<std::sync::Mutex<Option<Shown>>>,
    pub(crate) abandoning: Arc<Abandoning>,
}

impl<H: Hooks + fmt::Debug> fmt::Debug for Library<H> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Library")
            .field("database", &self.database.get_filename())
            .field("replica", &self.replica)
            .field("pacer", &self.pacer)
            .field("hooks", &self.hooks)
            .field("collect_rows", &self.collect_rows)
            .field("rounds", &self.rounds)
            .field("state_dir", &self.state_dir)
            .field("link", &self.link)
            .field("shown", &self.shown)
            .finish_non_exhaustive()
    }
}

impl<H: Hooks> Clone for Library<H> {
    fn clone(&self) -> Library<H> {
        Library {
            database: self.database.clone(),
            replica: self.replica.clone(),
            pacer: self.pacer.clone(),
            hooks: self.hooks.clone(),
            collect_rows: self.collect_rows,
            rounds: self.rounds,
            round_limit: self.round_limit,
            state_dir: self.state_dir.clone(),
            unseen: self.unseen.clone(),
            notice_turn: self.notice_turn.clone(),
            transfers: self.transfers.clone(),
            turn: self.turn.clone(),
            synced_as: self.synced_as.clone(),
            unentitled: self.unentitled.clone(),
            link: self.link.clone(),
            shown: self.shown.clone(),
            abandoning: self.abandoning.clone(),
        }
    }
}

/// How the kernel's tables stand, read in the transaction about to change them.
#[derive(Clone, Copy)]
enum Kernel {
    Absent,
    Current,
    /// Of an earlier layout, which an install, a resume or a suspend upgrades.
    Older,
}

async fn kernel_state(conn: &mut SqliteConnection, replica: &Replica) -> Result<Kernel, Problem> {
    match replica.installed(conn).await {
        Ok(false) => Ok(Kernel::Absent),
        Ok(true) => Ok(Kernel::Current),
        Err(KernelError::OlderLayout { .. }) => Ok(Kernel::Older),
        Err(e) => Err(Problem::of_kernel(e)),
    }
}

/// [`kernel_state`] before the migrations, which may drop the table of a collection this version
/// of the application no longer has. A registry refused for lacking a whole collection, which is
/// looked at after all else, is let by to them: what suspends capture writes to no table of the
/// application's, and the check after them refuses it, keeping nothing, if the table is there.
async fn state_to_migrate(
    conn: &mut SqliteConnection,
    replica: &Replica,
) -> Result<Kernel, Problem> {
    let has = |name: &str| {
        replica
            .registry()
            .collections()
            .iter()
            .any(|c| c.name == name)
    };
    match kernel_state(conn, replica).await {
        Err(Problem::NewerApplication { collection, .. }) if !has(&collection) => {
            match installed(conn).await {
                Err(KernelError::OlderLayout { .. }) => Ok(Kernel::Older),
                other => other
                    .map(|there| {
                        if there {
                            Kernel::Current
                        } else {
                            Kernel::Absent
                        }
                    })
                    .map_err(Problem::of_kernel),
            }
        }
        state => state,
    }
}

/// Check both layouts under the offline step's write lock. A migration can
/// upgrade an older kernel during suspension without first collecting any
/// rows, so checking only when there are files to queue would be too late.
async fn offline_state(conn: &mut SqliteConnection, replica: &Replica) -> Result<Kernel, Problem> {
    let kernel = kernel_state(conn, replica).await?;
    client_fits(conn, kernel).await
}

/// `kernel`, once the client's layout is one this build knows.
async fn client_fits(conn: &mut SqliteConnection, kernel: Kernel) -> Result<Kernel, Problem> {
    if !matches!(kernel, Kernel::Absent) {
        fongo_sync_client::check_client_layout(conn)
            .await
            .map_err(Problem::Files)?;
    }
    Ok(kernel)
}

/// Whether the database has any of the kernel's tables, of whatever layout.
pub(crate) async fn kernel_present(conn: &mut SqliteConnection) -> Result<bool, sqlx::Error> {
    match installed(conn).await {
        Ok(present) => Ok(present),
        Err(KernelError::Sql(e)) => Err(e),
        Err(_) => Ok(true),
    }
}

async fn has_client_state(conn: &mut SqliteConnection) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM main.sqlite_master
         WHERE type = 'table' AND name = 'fongo_client_state')",
    )
    .fetch_one(conn)
    .await
}

/// An open or settle has no credentials. Resolve the destination again
/// under each step's write lock, so a move between steps cannot leave
/// files queued against the old library. Never create a membership here.
async fn note_local_files(
    conn: &mut SqliteConnection,
    files: &FileChanges,
) -> Result<(), fongo_sync_client::Error> {
    if files.added.is_empty() && files.automatic.is_empty() && files.dropped.is_empty() {
        return Ok(());
    }
    // A newer layout may have renamed the state table. Treating it as
    // absent would commit the edits without their file queue entries.
    fongo_sync_client::check_client_layout(conn).await?;
    if !has_client_state(conn).await? {
        return Ok(());
    }
    let ids: Vec<Vec<u8>> =
        sqlx::query_scalar("SELECT library FROM main.fongo_client_state LIMIT 2")
            .fetch_all(&mut *conn)
            .await?;
    let [id] = ids.as_slice() else {
        return Ok(());
    };
    let library = LibraryId(
        id.as_slice()
            .try_into()
            .map_err(|_| KernelError::Corrupt("a client library ID is not 16 bytes".into()))?,
    );
    fongo_sync_client::note_files(conn, library, files, notices::now() as u64).await
}

/// Check the layout and membership in the same transaction. A maintenance
/// step holds its write transaction through the work that follows.
pub(crate) async fn require_synced(
    conn: &mut SqliteConnection,
    library: LibraryId,
) -> Result<(), SyncError> {
    fongo_sync_client::check_client_layout(conn)
        .await
        .map_err(SyncError::Client)?;
    if !has_client_state(conn).await.map_err(SyncError::Database)? {
        return Err(SyncError::Off);
    }
    let active: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM main.fongo_client_state WHERE library = ?)",
    )
    .bind(&library.0[..])
    .fetch_one(conn)
    .await
    .map_err(SyncError::Database)?;
    if !active {
        return Err(SyncError::Off);
    }
    Ok(())
}

/// Only for a dedicated connection about to close. After a busy error,
/// best-effort reads must not each start another full SQLite wait.
pub(crate) async fn stop_waiting(conn: &mut SqliteConnection) -> bool {
    sqlx::query("PRAGMA busy_timeout = 0")
        .execute(conn)
        .await
        .is_ok()
}

/// A competing writer can prevent a rescan or purge from checking membership.
/// Only a consistent read confirming the library is gone supersedes that error.
pub(crate) async fn maintenance_result<T>(
    conn: &mut SqliteConnection,
    library: LibraryId,
    result: Result<T, SyncError>,
) -> Result<T, SyncError> {
    if matches!(&result, Err(SyncError::Database(e)) if sqlx_busy(e))
        && stop_waiting(conn).await
        && let Ok(mut read) = conn.begin().await
        && matches!(
            require_synced(&mut read, library).await,
            Err(SyncError::Off)
        )
    {
        return Err(SyncError::Off);
    }
    result
}

/// Keep an application edit inside the library's write transaction.
/// Each caller retains its existing mapping for SQL errors from the edit.
pub(crate) async fn guarded_edit<T>(
    conn: &mut SqliteConnection,
    edit: impl AsyncFnOnce(&mut SqliteConnection) -> Result<T, sqlx::Error>,
    sql_error: impl FnOnce(sqlx::Error) -> SyncError,
) -> Result<T, SyncError> {
    let guard = fence::raise(conn).await.map_err(SyncError::Database)?;
    let result = edit(conn).await;
    let refused = guard.lift(conn).await.map_err(SyncError::Database)?;
    // OR ROLLBACK can end the transaction. Preserve the original error
    // when the callback passed it through, even if the guard also fired.
    let saved = result.map_err(sql_error)?;
    if refused.is_some() {
        return Err(SyncError::Prepare(Problem::Hook(
            "the edit ended the transaction or attempted a forbidden connection change".into(),
        )));
    }
    Ok(saved)
}

async fn main_schema_version(conn: &mut SqliteConnection) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("PRAGMA main.schema_version")
        .fetch_one(conn)
        .await
}

async fn foreign_keys(conn: &mut SqliteConnection) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("PRAGMA foreign_keys")
        .fetch_one(conn)
        .await
}

async fn set_foreign_keys(conn: &mut SqliteConnection, on: bool) -> Result<(), sqlx::Error> {
    let sql = if on {
        "PRAGMA foreign_keys = ON"
    } else {
        "PRAGMA foreign_keys = OFF"
    };
    sqlx::query(sql).execute(conn).await.map(drop)
}

/// The rows that break a foreign key.
async fn broken_keys(conn: &mut SqliteConnection) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT count(*) FROM main.pragma_foreign_key_check(NULL, 'main')")
        .fetch_one(conn)
        .await
}

/// The kernel's work for one step.
#[derive(Clone, Copy)]
pub(crate) enum Step {
    /// At open: resume capture suspended, or else install with the smallest step.
    Open,
    /// Resume capture suspended, take an upgrade's next install step, or else collect a step.
    Next,
    /// Collect a step, before the migrations.
    Collect,
    /// Compare all registered tables with their images while capture is running.
    Rescan,
    /// Collect an edit, scanning if replacements could bypass capture.
    Replace { schema_before: Option<i64> },
    /// Collect every row waiting, in the migrations' transaction.
    CollectAll,
    /// Resume capture, suspended for the migrations, with what they wrote as the baseline.
    Baseline,
    /// Before a sync's round: resume capture suspended, or else an install step.
    Prepare,
    /// After a create or join: the smallest first step of an install, with the server's limit
    /// on envelopes, which the install keeps to and records.
    Install { max: Option<u64> },
}

impl<H: Hooks> Library<H> {
    /// Opens the library at `config.database`, as every open of it should:
    ///
    /// - Where `migrations` has one waiting, on a synced library: capture suspended otherwise, as
    ///   where an older registry lost a collection's, resumes sending what was written meanwhile
    ///   ([`Resume::Send`]), and what was written before is collected in steps. Then one
    ///   transaction takes the write lock, asks again whether the library syncs and whether a
    ///   migration waits, since another process may have changed either meanwhile, collects what
    ///   was written since the steps, suspends change capture, runs the migrations, and resumes
    ///   capture with what they wrote as this device's baseline ([`Resume::Baseline`]), since
    ///   every device runs them for itself. A failure to suspend
    ///   ([`OpenError::CannotPause`]), migrate ([`OpenError::Migrations`])
    ///   or resume ([`OpenError::CannotResume`]) rolls back this transaction.
    ///   Where the registry lacks a collection whose rows name another's, the migrations must
    ///   drop its table, or the resume is refused.
    ///   Earlier steps keep their committed edits and hook writes, even
    ///   if the open is cancelled. After an interruption, reopen to check
    ///   which migrations remain. Problems collecting edits appear in
    ///   [`Opened::collect_before`]. Kernel tables of an earlier layout are upgraded by the
    ///   suspend, whole; nothing can be collected from them before.
    /// - Where one is waiting on a library that does not sync, the transaction only runs them.
    /// - Otherwise, on a synced library, in one transaction: capture suspended resumes sending
    ///   what was written meanwhile; or else the registry is installed with a step of
    ///   [`OPEN_STEP_ROWS`], which also takes the first step of an upgrade of the kernel's
    ///   tables. [`Opened::more`] says whether steps remain for [`Library::settle`].
    ///
    /// With [`Config::state_dir`] set, a pending migration takes the sync
    /// and transfer locks before collecting edits. A conflict returns
    /// [`OpenError::Busy`] only if a migration still waits on recheck.
    /// An open without pending migrations takes neither lock.
    ///
    /// On a synced library a newer client layout stops collection before hooks
    /// with [`Problem::Files`]. Pending migrations fail with [`OpenError::CannotPause`].
    /// Where the database records exactly one client library, open and migration
    /// steps save file changes in that library's queues in the same transaction.
    ///
    /// What stops sync but not the library, such as tables laid down by a newer kernel or a
    /// registry of an older application, is [`Opened::problem`]; the next open or sync tries
    /// again.
    pub async fn open(
        config: Config,
        hooks: H,
        migrations: &impl Migrations,
    ) -> Result<Opened<H>, OpenError> {
        let library = Library {
            database: config.database,
            replica: Arc::new(Replica::new(config.registry)),
            pacer: config.pacer,
            hooks: Arc::new(hooks),
            collect_rows: config.collect_rows.max(1),
            rounds: config.rounds,
            round_limit: usize::MAX,
            state_dir: config.state_dir.map(Arc::from),
            unseen: Arc::new(tokio::sync::watch::Sender::new(Unseen::default())),
            notice_turn: Arc::default(),
            transfers: Arc::default(),
            turn: Arc::default(),
            synced_as: Arc::default(),
            unentitled: Arc::default(),
            link: Arc::default(),
            shown: Arc::default(),
            abandoning: Arc::default(),
        };
        let mut conn = library.connect().await.map_err(OpenError::Database)?;
        let opened = library.open_on(&mut conn, migrations).await;
        // A new subscriber needs the persisted count before the first sync,
        // even with sync off. Unreadable notices do not prevent an open.
        if opened.is_ok() {
            library.publish_unseen(&mut conn).await;
        }
        let _ = conn.close().await;
        opened
    }

    async fn open_on(
        &self,
        conn: &mut SqliteConnection,
        migrations: &impl Migrations,
    ) -> Result<Opened<H>, OpenError> {
        let pending = migrations
            .pending(conn)
            .await
            .map_err(OpenError::Migrations)?;
        let guards = if pending {
            // Match leave and move lock order. Release the sync lock if
            // the transfer lock is busy before calling application code.
            let attempt = self.sync_lock().and_then(|sync| {
                self.exclusive_transfer_guard()
                    .map(|transfers| (sync, transfers))
            });
            let acquired = match attempt {
                Ok(guards) => Some(guards),
                Err(SyncError::Lock(e)) => return Err(OpenError::Lock(e)),
                Err(SyncError::Busy) => None,
                Err(_) => return Err(OpenError::Busy),
            };
            // A newer build may have finished and released both locks
            // since our first read. Check before running collection hooks.
            if (self.state_dir().is_some() || acquired.is_none())
                && !migrations
                    .pending(conn)
                    .await
                    .map_err(OpenError::Migrations)?
            {
                None
            } else {
                Some(acquired.ok_or(OpenError::Busy)?)
            }
        } else {
            None
        };
        // Another connection can join or leave during either schema check.
        let mut opened = Opened {
            library: self.clone(),
            synced: kernel_present(conn).await.map_err(OpenError::Database)?,
            migrated: false,
            problem: None,
            more: false,
            collect_before: None,
        };
        if let Some(_guards) = guards {
            if opened.synced {
                self.collect_before(conn, migrations, &mut opened).await?;
            }
            self.migrate(conn, migrations, &mut opened).await?;
        } else if opened.synced {
            self.open_step(conn, migrations, &mut opened).await?;
        }
        Ok(opened)
    }

    /// Before the migrations' transaction, each step in a transaction of its own: capture
    /// suspended otherwise resumes, and the rows waiting are collected in passes. A pass takes as
    /// many rows as waited when it began, so that a writer that never stops cannot keep it going;
    /// another follows while the last left fewer rows waiting than it began with, up to
    /// [`PASSES`], until no more than a step's worth wait. The transaction that holds the lock
    /// collects the rest. A resume that fails here is tried again there.
    async fn collect_before(
        &self,
        conn: &mut SqliteConnection,
        migrations: &impl Migrations,
        opened: &mut Opened<H>,
    ) -> Result<(), OpenError> {
        if self.replica.suspended(conn).await.unwrap_or(false)
            && !matches!(
                self.checked_open_step(conn, migrations, Step::Next).await?,
                Ok(Some(_))
            )
        {
            return Ok(());
        }
        // These passes are optional. If counting fails, leave collection to the
        // migration transaction, which checks the database again under the lock.
        let mut left = self.uncollected(conn).await.unwrap_or(0);
        for _ in 0..PASSES {
            let began = left;
            if began == 0 || !self.collect_pass(conn, migrations, opened, began).await? {
                return Ok(());
            }
            left = self.uncollected(conn).await.unwrap_or(0);
            if left <= self.collect_rows || left >= began {
                return Ok(());
            }
        }
        Ok(())
    }

    /// Steps collecting `rows` rows: whether more may wait after them.
    async fn collect_pass(
        &self,
        conn: &mut SqliteConnection,
        migrations: &impl Migrations,
        opened: &mut Opened<H>,
        mut rows: usize,
    ) -> Result<bool, OpenError> {
        while rows > 0 {
            match self
                .checked_open_step(conn, migrations, Step::Collect)
                .await?
            {
                Ok(Some(collected)) if collected.more => {
                    rows = rows.saturating_sub(collected.rows.max(1));
                }
                Ok(_) => return Ok(false),
                Err(problem) => {
                    opened.collect_before = Some(problem);
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// Runs the migrations in one transaction, with foreign keys off around it where they ask,
    /// and takes the open's step instead where another process ran them meanwhile.
    async fn migrate(
        &self,
        conn: &mut SqliteConnection,
        migrations: &impl Migrations,
        opened: &mut Opened<H>,
    ) -> Result<(), OpenError> {
        let restore = if migrations.foreign_keys_off() {
            let on = foreign_keys(conn).await.map_err(OpenError::Database)?;
            set_foreign_keys(conn, false)
                .await
                .map_err(OpenError::Database)?;
            on
        } else {
            false
        };
        let ran = self.migrate_once(conn, migrations, opened).await;
        if restore {
            set_foreign_keys(conn, true)
                .await
                .map_err(OpenError::Database)?;
        }
        if !ran? && opened.synced {
            self.open_step(conn, migrations, opened).await?;
        }
        Ok(())
    }

    /// The migrations' transaction: whether it ran them.
    async fn migrate_once(
        &self,
        conn: &mut SqliteConnection,
        migrations: &impl Migrations,
        opened: &mut Opened<H>,
    ) -> Result<bool, OpenError> {
        let mut tx = conn
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(OpenError::Database)?;
        let hold = self.pacer.begin();
        let ran = self.migrate_in(&mut tx, migrations, opened).await;
        let ended = match ran {
            Ok(true) => tx.commit().await,
            _ => tx.rollback().await,
        };
        hold.end();
        let ran = ran?;
        ended.map_err(OpenError::Database)?;
        opened.migrated = ran;
        Ok(ran)
    }

    async fn migrate_in(
        &self,
        tx: &mut Transaction<'_, Sqlite>,
        migrations: &impl Migrations,
        opened: &mut Opened<H>,
    ) -> Result<bool, OpenError> {
        opened.synced = kernel_present(tx).await.map_err(OpenError::Database)?;
        if !migrations
            .pending(tx)
            .await
            .map_err(OpenError::Migrations)?
        {
            return Ok(false);
        }
        if opened.synced {
            self.pause(tx, opened)
                .await
                .map_err(OpenError::CannotPause)?;
        }
        let keys_off = migrations.foreign_keys_off();
        let broken = if keys_off {
            broken_keys(tx).await.map_err(OpenError::Database)?
        } else {
            0
        };
        let fence = fence::raise(tx).await.map_err(OpenError::Database)?;
        let ran = migrations.run(tx).await;
        let refused = fence.lift(tx).await.map_err(OpenError::Database)?;
        match (ran, refused) {
            (Err(error), None) => return Err(OpenError::Migrations(fence::vacuum_or(error))),
            (Err(error), Some(Refused::TransactionEnded)) if !fence::denied(&error) => {
                return Err(OpenError::Migrations(fence::vacuum_or(error)));
            }
            (_, Some(refused)) => return Err(OpenError::Migrations(Box::new(refused))),
            (Ok(()), None) => {}
        }
        if keys_off && broken_keys(tx).await.map_err(OpenError::Database)? > broken {
            return Err(OpenError::Migrations(
                "the migrations left a row that breaks a foreign key".into(),
            ));
        }
        if opened.synced {
            let kernel = offline_state(tx, &self.replica)
                .await
                .map_err(OpenError::CannotResume)?;
            let resumed = self
                .nested(tx, Step::Baseline, kernel)
                .await
                .map_err(OpenError::CannotResume)?;
            opened.more = resumed.more;
        }
        Ok(true)
    }

    /// In the migrations' transaction: resumes capture suspended otherwise, collects what was
    /// written since the steps before, and suspends capture.
    async fn pause(
        &self,
        tx: &mut SqliteConnection,
        opened: &mut Opened<H>,
    ) -> Result<(), Problem> {
        let kernel = state_to_migrate(tx, &self.replica).await?;
        let kernel = client_fits(tx, kernel).await?;
        if self
            .replica
            .suspended(tx)
            .await
            .map_err(Problem::of_kernel)?
        {
            self.nested(tx, Step::Next, kernel).await?;
        }
        // A schema refusal must stop the migration even when collection
        // can fail and be retried, or an older layout skips it entirely.
        self.hooks.check_schema(tx).await.map_err(Problem::Hook)?;
        if matches!(state_to_migrate(tx, &self.replica).await?, Kernel::Current)
            && let Err(problem) = self.nested(tx, Step::CollectAll, Kernel::Current).await
        {
            // A migration must not replace a pending file edit after a failed queue write.
            if matches!(problem, Problem::Files(_)) {
                return Err(problem);
            }
            opened.collect_before = Some(problem);
        }
        let files = self
            .replica
            .suspend_reported(tx)
            .await
            .map_err(Problem::of_kernel)?;
        note_local_files(tx, &files).await.map_err(Problem::Files)
    }

    async fn open_step(
        &self,
        conn: &mut SqliteConnection,
        migrations: &impl Migrations,
        opened: &mut Opened<H>,
    ) -> Result<(), OpenError> {
        match self.checked_open_step(conn, migrations, Step::Open).await? {
            Ok(Some(collected)) => opened.more = collected.more,
            // Step::Open returns None only if sync was uninstalled
            // before we acquired the write lock.
            Ok(None) => opened.synced = false,
            Err(problem) => opened.problem = Some(problem),
        }
        Ok(())
    }

    /// A schema error fails the open. A sync problem belongs to the
    /// individual step and the caller may still proceed with migration.
    async fn checked_open_step(
        &self,
        conn: &mut SqliteConnection,
        migrations: &impl Migrations,
        step: Step,
    ) -> Result<Result<Option<Collected>, Problem>, OpenError> {
        let mut tx = match conn.begin_with("BEGIN IMMEDIATE").await {
            Ok(tx) => tx,
            Err(error) => return Ok(Err(Problem::of_sql(error))),
        };
        let hold = self.pacer.begin();
        // Independent openers may share only SQLite's write lock. Check
        // every transaction, including a resume before the first pass.
        let pending = migrations
            .pending(&mut tx)
            .await
            .map_err(OpenError::Migrations)?;
        match (step, pending) {
            // Retry from the start to take the migration locks in order.
            (Step::Open, true) => return Err(OpenError::Busy),
            // Someone already migrated. Leave the final check to migrate_in.
            (Step::Next | Step::Collect, false) => return Ok(Ok(None)),
            _ => {}
        }
        let result = self.step_in(tx, step).await;
        hold.end();
        if let Ok(Some(collected)) = &result {
            self.after_step(conn, step, collected, None).await;
        }
        Ok(result)
    }

    /// Wait outside the turn so a sync can run during the pacer's pause.
    pub(crate) async fn paced_turn(&self) -> tokio::sync::MutexGuard<'_, ()> {
        loop {
            self.pacer.ready().await;
            let turn = self.turn.lock().await;
            if self.pacer.is_ready() {
                return turn;
            }
        }
    }

    /// Recovers missed writes offline, before the next sync can overwrite them.
    /// Like [`Replica::rescan`], this treats missing rows as deletions. Use it
    /// only when the local tables reflect the application's intended edits.
    /// It takes the library's sync lock and holds SQLite's write lock for one
    /// full scan, including the application's [`Hooks`], notices and
    /// [`fongo_sync_client::note_files`]. The clock returns Unix seconds.
    ///
    /// Pass the active library's ID and optionally its scheduler, which gets
    /// a notification only after new outbox changes commit. Returns
    /// [`SyncError::Off`] before the first sync or after leaving that library.
    /// This also applies during write contention if membership remains readable.
    /// Capture must be running. No network requests are made.
    pub async fn rescan(
        &self,
        library: LibraryId,
        now: impl Fn() -> u64,
        scheduler: Option<&Scheduler>,
    ) -> Result<Collected, SyncError> {
        self.maintenance_step(Step::Rescan, library, now, scheduler, async |_| Ok(()))
            .await
    }

    /// Runs a bulk edit and [`Self::rescan`] in one write transaction.
    /// Use this for imports that can bypass capture, such as SQLite
    /// `UPDATE OR REPLACE` on a unique index over `abs(year)` with recursive
    /// triggers off. The scan compares
    /// all registered tables, including unrelated pending edits. Prefer
    /// ordinary captured writes for routine edits.
    ///
    /// The callback runs once after membership, capture and schema checks,
    /// before the scan's hooks. Use the supplied connection for application
    /// data only and propagate SQL errors. Leave transaction management to
    /// the library. A failed edit, hook, scan or file queue update rolls
    /// back the edit. If interrupted during commit, inspect the local rows
    /// before retrying. No network requests are made by the library.
    pub async fn edit_and_rescan(
        &self,
        library: LibraryId,
        now: impl Fn() -> u64,
        scheduler: Option<&Scheduler>,
        edit: impl AsyncFnOnce(&mut SqliteConnection) -> Result<(), sqlx::Error>,
    ) -> Result<Collected, SyncError> {
        self.bulk_edit(Step::Rescan, library, now, scheduler, edit)
            .await
    }

    /// Runs a bulk edit that can replace rows, then collects all pending
    /// edits in the same write transaction. Requires an active library
    /// that has synced. The callback and rollback rules are the same as
    /// [`Self::edit_and_rescan`]. An import can create and drop a unique
    /// index around its data edits. Leave table migrations to [`Self::open`].
    ///
    /// Checks [`Replica::replace_capture`] under the write lock. If trigger
    /// definitions are stale, any registered table has an unsupported
    /// unique index, or the main schema version changed during the edit,
    /// scans all registered tables. Otherwise collects only
    /// pending edits. The callback can change recursive triggers, so the
    /// decision does not rely on their final setting. Use this only when
    /// missing local rows should be sent as deletions.
    ///
    /// For recovery of earlier missed edits, use [`Self::rescan`] or
    /// [`Self::edit_and_rescan`] to force a scan.
    pub async fn edit_with_replacements(
        &self,
        library: LibraryId,
        now: impl Fn() -> u64,
        scheduler: Option<&Scheduler>,
        edit: impl AsyncFnOnce(&mut SqliteConnection) -> Result<(), sqlx::Error>,
    ) -> Result<Collected, SyncError> {
        self.bulk_edit(
            Step::Replace {
                schema_before: None,
            },
            library,
            now,
            scheduler,
            edit,
        )
        .await
    }

    async fn bulk_edit(
        &self,
        step: Step,
        library: LibraryId,
        now: impl Fn() -> u64,
        scheduler: Option<&Scheduler>,
        edit: impl AsyncFnOnce(&mut SqliteConnection) -> Result<(), sqlx::Error>,
    ) -> Result<Collected, SyncError> {
        self.maintenance_step(step, library, now, scheduler, async move |conn| {
            self.hooks
                .check_schema(conn)
                .await
                .map_err(|e| SyncError::Prepare(Problem::Hook(e)))?;
            guarded_edit(conn, edit, |e| SyncError::Prepare(Problem::of_sql(e))).await
        })
        .await
    }

    async fn maintenance_step(
        &self,
        step: Step,
        library: LibraryId,
        now: impl Fn() -> u64,
        scheduler: Option<&Scheduler>,
        edit: impl AsyncFnOnce(&mut SqliteConnection) -> Result<(), SyncError>,
    ) -> Result<Collected, SyncError> {
        let _turn = self.paced_turn().await;
        let _lock = self.sync_lock()?;
        let mut conn = self
            .connect_for_round()
            .await
            .map_err(SyncError::Database)?;
        let result = self
            .file_step(&mut conn, step, library, now, scheduler, edit)
            .await;
        maintenance_result(&mut conn, library, result).await
    }

    /// A sync, rescan or bulk edit knows which library owns the file queues.
    /// Commit them with collection, even if the next request never starts.
    pub(crate) async fn file_step(
        &self,
        conn: &mut SqliteConnection,
        mut step: Step,
        library: LibraryId,
        now: impl Fn() -> u64,
        scheduler: Option<&Scheduler>,
        edit: impl AsyncFnOnce(&mut SqliteConnection) -> Result<(), SyncError>,
    ) -> Result<Collected, SyncError> {
        let database = move |error| match step {
            Step::Prepare => SyncError::Prepare(Problem::of_sql(error)),
            _ => SyncError::Database(error),
        };
        let mut tx = conn.begin_with("BEGIN IMMEDIATE").await.map_err(database)?;
        let hold = self.pacer.begin();
        let kernel = if matches!(step, Step::Rescan | Step::Replace { .. }) {
            // An unrelated library is off even if capture is suspended.
            // Report kernel incompatibilities before client layout errors.
            let membership = require_synced(&mut tx, library).await;
            if matches!(membership, Err(SyncError::Off)) {
                return Err(SyncError::Off);
            }
            // Maintenance requires active capture on the current layout. Check
            // before hooks, even if there will be no file changes to record.
            if !self
                .replica
                .installed(&mut tx)
                .await
                .map_err(Problem::of_kernel)
                .map_err(SyncError::Prepare)?
            {
                return Err(SyncError::Off);
            }
            if self.replica.suspended(&mut tx).await? {
                return Err(SyncError::Kernel(KernelError::Suspended));
            }
            membership?;
            fongo_sync_client::cursor(&mut tx, library)
                .await
                .map_err(SyncError::Client)?;
            if let Step::Replace { schema_before } = &mut step {
                *schema_before = Some(main_schema_version(&mut tx).await.map_err(database)?);
            }
            edit(&mut tx).await?;
            Kernel::Current
        } else {
            match kernel_state(&mut tx, &self.replica)
                .await
                .map_err(SyncError::Prepare)?
            {
                Kernel::Absent => return Err(SyncError::Off),
                kernel => {
                    // The client checks again in its own round. Guard this
                    // earlier transaction before hooks or collection can run.
                    fongo_sync_client::check_client_layout(&mut tx)
                        .await
                        .map_err(SyncError::Client)?;
                    kernel
                }
            }
        };
        let collected = self
            .work(&mut tx, step, kernel)
            .await
            .map_err(SyncError::Prepare)?;
        if collected.files != Default::default() {
            fongo_sync_client::note_files(&mut tx, library, &collected.files, now())
                .await
                .map_err(SyncError::Client)?;
        }
        tx.commit().await.map_err(database)?;
        hold.end();
        self.after_step(conn, step, &collected, scheduler).await;
        Ok(collected)
    }

    /// Takes what an open left in steps, each a transaction of its own kept to the pacer: capture
    /// suspended resumes sending what was written meanwhile, an upgrade of the kernel's tables
    /// takes its install steps, and rows waiting are collected, as many as waited when it began,
    /// so that writes made meanwhile cannot keep it going. Does nothing on a library that does
    /// not sync. A sync takes the same steps first; calling this after an open spares the first
    /// sync the work. Each step records file changes when the database identifies
    /// one client library, as [`Self::open`] does. To request early delivery, use
    /// [`Self::settle_and_notify`].
    pub async fn settle(&self) -> Result<Settled, Problem> {
        self.settle_with(None).await
    }

    /// Like [`Self::settle`], calling [`Scheduler::notified`] on this library's scheduler
    /// after each committed step that produced changes, even if a later step fails.
    /// This makes no network requests. Check [`Scheduler::sync_if_due`] when online again.
    /// The notification lives in this scheduler only and respects stops and backoff.
    pub async fn settle_and_notify(&self, scheduler: &Scheduler) -> Result<Settled, Problem> {
        self.settle_with(Some(scheduler)).await
    }

    async fn settle_with(&self, scheduler: Option<&Scheduler>) -> Result<Settled, Problem> {
        let mut conn = self.connect().await.map_err(Problem::of_sql)?;
        let settled = self.settle_on(&mut conn, scheduler).await;
        let _ = conn.close().await;
        settled
    }

    async fn settle_on(
        &self,
        conn: &mut SqliteConnection,
        scheduler: Option<&Scheduler>,
    ) -> Result<Settled, Problem> {
        let mut settled = Settled::default();
        // Not known while capture is suspended or the kernel's tables are of an earlier layout:
        // taken once the steps that resume or upgrade them have.
        let mut left = self.settle_budget(conn).await?;
        // Zero can mean no kernel at all. Avoid taking the write lock
        // then, but still run the step on an installed library, where
        // adoption or work held back may remain even with no dirty rows.
        if left == Some(0) && !kernel_present(conn).await.map_err(Problem::of_sql)? {
            return Ok(settled);
        }
        loop {
            self.pacer.ready().await;
            let Some(collected) = self.step_with(conn, Step::Next, scheduler).await? else {
                // Another connection left sync between committed steps.
                settled.more = false;
                return Ok(settled);
            };
            settled.steps += 1;
            settled.rows += collected.rows;
            settled.more = collected.more;
            if !collected.more {
                return Ok(settled);
            }
            match &mut left {
                Some(left) => {
                    *left = left.saturating_sub(collected.rows.max(1));
                    if *left == 0 {
                        return Ok(settled);
                    }
                }
                None => left = self.settle_budget(conn).await?,
            }
        }
    }

    async fn settle_budget(&self, conn: &mut SqliteConnection) -> Result<Option<usize>, Problem> {
        match self.uncollected(conn).await {
            Ok(rows) => Ok(Some(rows)),
            Err(KernelError::Suspended | KernelError::OlderLayout { .. }) => Ok(None),
            Err(error) => Err(Problem::of_kernel(error)),
        }
    }

    async fn uncollected(&self, conn: &mut SqliteConnection) -> Result<usize, KernelError> {
        self.replica.uncollected_rows(conn, usize::MAX).await
    }

    /// One transaction of the kernel's work, between the application's hooks, counted by the
    /// pacer. `None` where there was nothing to do: no kernel tables, as when another connection
    /// left sync since the library looked, or nothing to collect from before an upgrade.
    pub(crate) async fn step(
        &self,
        conn: &mut SqliteConnection,
        step: Step,
    ) -> Result<Option<Collected>, Problem> {
        self.step_with(conn, step, None).await
    }

    async fn step_with(
        &self,
        conn: &mut SqliteConnection,
        step: Step,
        scheduler: Option<&Scheduler>,
    ) -> Result<Option<Collected>, Problem> {
        let tx = conn
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(Problem::of_sql)?;
        let hold = self.pacer.begin();
        let collected = self.step_in(tx, step).await?;
        hold.end();
        if let Some(collected) = &collected {
            self.after_step(conn, step, collected, scheduler).await;
        }
        Ok(collected)
    }

    async fn step_in(
        &self,
        mut tx: Transaction<'_, Sqlite>,
        step: Step,
    ) -> Result<Option<Collected>, Problem> {
        let kernel = offline_state(&mut tx, &self.replica).await?;
        if (matches!(kernel, Kernel::Absent) && !matches!(step, Step::Install { .. }))
            || matches!((step, kernel), (Step::Collect, Kernel::Older))
        {
            return Ok(None);
        }
        let collected = self.work(&mut tx, step, kernel).await?;
        tx.commit().await.map_err(Problem::of_sql)?;
        Ok(Some(collected))
    }

    async fn after_step(
        &self,
        conn: &mut SqliteConnection,
        step: Step,
        collected: &Collected,
        scheduler: Option<&Scheduler>,
    ) {
        if collected.produced > 0
            && let Some(scheduler) = scheduler
        {
            scheduler.notified();
        }
        if !matches!(step, Step::Open | Step::Collect)
            && (!collected.too_large.is_empty() || !collected.unsendable.is_empty())
        {
            self.publish_unseen(conn).await;
        }
    }

    /// The kernel's work in a savepoint of the transaction `conn` has open, between the
    /// application's hooks, so that a failure keeps nothing of it and leaves the transaction to
    /// go on.
    async fn nested(
        &self,
        conn: &mut SqliteConnection,
        step: Step,
        kernel: Kernel,
    ) -> Result<Collected, Problem> {
        let mut savepoint = conn.begin().await.map_err(Problem::of_sql)?;
        match self.work(&mut savepoint, step, kernel).await {
            Ok(collected) => {
                savepoint.commit().await.map_err(Problem::of_sql)?;
                Ok(collected)
            }
            Err(problem) => {
                savepoint.rollback().await.map_err(Problem::of_sql)?;
                Err(problem)
            }
        }
    }

    async fn work(
        &self,
        conn: &mut SqliteConnection,
        step: Step,
        kernel: Kernel,
    ) -> Result<Collected, Problem> {
        if matches!(step, Step::Open | Step::Install { .. } | Step::Baseline) {
            notices::create(conn).await.map_err(Problem::of_sql)?;
        }
        // pause checks before the optional CollectAll savepoint.
        if !matches!(step, Step::CollectAll) {
            self.hooks.check_schema(conn).await.map_err(Problem::Hook)?;
        }
        self.hooks.before(conn).await.map_err(Problem::Hook)?;
        let collected = self
            .kernel_step(conn, step, kernel)
            .await
            .map_err(Problem::of_kernel)?;
        // This step may be the only collection before a restart or a failed
        // network request. Keep its warnings before the transaction commits.
        let tellings = notices::of_collected(&collected);
        if !tellings.is_empty() {
            notices::keep(conn, &tellings, notices::now())
                .await
                .map_err(|error| match error {
                    NoticesError::Database(e) => Problem::of_sql(e),
                    other => Problem::Notices(other),
                })?;
        }
        self.hooks
            .after(conn, &collected)
            .await
            .map_err(Problem::Hook)?;
        if matches!(
            step,
            Step::Open | Step::Next | Step::Collect | Step::CollectAll | Step::Baseline
        ) {
            note_local_files(conn, &collected.files)
                .await
                .map_err(Problem::Files)?;
        }
        Ok(collected)
    }

    async fn kernel_step(
        &self,
        conn: &mut SqliteConnection,
        step: Step,
        kernel: Kernel,
    ) -> Result<Collected, KernelError> {
        let replica = &self.replica;
        if let Step::Install { max } = step {
            let replica = Replica::clone(replica).with_max_envelope(max);
            let collected = replica.install_step(conn, OPEN_STEP_ROWS).await?;
            replica.record_max_envelope(conn, max).await?;
            return Ok(collected);
        }
        if let Step::Replace { schema_before } = step {
            // An index used during the edit may already be gone. Include
            // the before hook, but ignore changes to temporary objects.
            if schema_before != Some(main_schema_version(conn).await?) {
                return replica.rescan(conn).await;
            }
            let capture = replica.replace_capture(conn).await?;
            if capture.stale_collections.is_empty() && capture.unsupported_indexes.is_empty() {
                return replica.collect_reported(conn).await;
            }
            return replica.rescan(conn).await;
        }
        if matches!(step, Step::Rescan) {
            return replica.rescan(conn).await;
        }
        if matches!(step, Step::Baseline) {
            return replica.resume_reported(conn, Resume::Baseline).await;
        }
        // Suspended also where a registry that left a collection out lost its capture.
        if !matches!(step, Step::Collect | Step::CollectAll) && replica.suspended(conn).await? {
            return replica.resume_reported(conn, Resume::Send).await;
        }
        match (step, kernel) {
            (Step::Open, _) => replica.install_step(conn, OPEN_STEP_ROWS).await,
            (Step::Prepare, _) => replica.install_step(conn, self.collect_rows).await,
            (Step::Next, Kernel::Older) => replica.install_step(conn, self.collect_rows).await,
            (Step::CollectAll, _) => replica.collect_reported(conn).await,
            _ => replica.collect_step(conn, self.collect_rows).await,
        }
    }

    /// A new connection to the library's database, with the application's settings.
    pub async fn connect(&self) -> Result<SqliteConnection, sqlx::Error> {
        self.database.connect().await
    }

    pub fn replica(&self) -> &Replica {
        &self.replica
    }

    /// Both a sync round and a purge use the round's busy timeout. SQLite
    /// takes signed milliseconds and sqlx panics if the conversion fails.
    pub(crate) async fn connect_for_round(&self) -> Result<SqliteConnection, sqlx::Error> {
        let limit = Duration::from_millis(i32::MAX as u64);
        self.database
            .clone()
            .busy_timeout(self.rounds.busy_timeout.min(limit))
            .connect()
            .await
    }

    /// `stored`, just read from the store, or the credentials the last stored sync went as where
    /// they are the same, byte for byte. Those remember the devices the server listed, which
    /// credentials read back do not, so that a sync need not ask for the list again. The store
    /// decides which they are, as another process may have replaced what it holds.
    pub(crate) fn remembered(&self, stored: Credentials) -> Credentials {
        let mut last = self.last_synced_as();
        match &*last {
            Some(last) if *last.to_bytes() == *stored.to_bytes() => last.clone(),
            _ => last.insert(stored).clone(),
        }
    }

    /// Drops the credentials the last stored sync went as, and their secrets with them.
    pub(crate) fn forget_synced_as(&self) {
        *self.last_synced_as() = None;
    }

    fn last_synced_as(&self) -> std::sync::MutexGuard<'_, Option<Credentials>> {
        self.synced_as
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn rounds_policy(&self) -> Rounds {
        self.rounds
    }

    pub(crate) fn state_dir(&self) -> Option<&Path> {
        self.state_dir.as_deref()
    }

    pub(crate) fn unseen_sender(&self) -> &tokio::sync::watch::Sender<Unseen> {
        &self.unseen
    }

    /// The database's write-lock budget, for the application's own bulk writers to share.
    pub fn pacer(&self) -> &Arc<Pacer> {
        &self.pacer
    }

    pub fn hooks(&self) -> &H {
        &self.hooks
    }
}
