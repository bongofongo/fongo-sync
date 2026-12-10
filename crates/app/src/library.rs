use std::future::Future;
use std::sync::Arc;

use fongo_sync_client::sqlite::{
    COLLECT_ROWS, Collected, Error as KernelError, Registry, Replica, Resume, installed,
};
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};
use sqlx::{ConnectOptions, Connection};

use crate::Pacer;

/// An error of the application's, from its [`Hooks`] or [`Migrations`].
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Rows the install at open collects: it is there to install, and leaves collecting to
/// [`Library::settle`] and to syncs, which pace their steps.
pub const OPEN_STEP_ROWS: usize = 1;

/// What a [`Library`] is opened with.
#[derive(Debug, Clone)]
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
    /// The database's write-lock budget, which [`Library::settle`] keeps to and which the
    /// application's own bulk writers share. One per database: two databases never share one.
    pub pacer: Arc<Pacer>,
}

impl Config {
    pub fn new(database: SqliteConnectOptions, registry: Registry) -> Config {
        Config {
            database,
            registry,
            collect_rows: COLLECT_ROWS,
            pacer: Arc::new(Pacer::default()),
        }
    }
}

/// What the application derives from rows the kernel writes. Both are called on the connection
/// inside a transaction the library opened, around each install step, resume and collect step it
/// takes, and must neither commit nor roll it back: what they write is committed with the
/// kernel's work or not at all. A failure rolls the step back. By default they do nothing.
///
/// Implement them with `async fn`; the futures must be `Send`.
pub trait Hooks: Send + Sync + 'static {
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
    /// Whether a migration is waiting. On a synced library it is asked again once the write lock
    /// is held, since another process may have migrated meanwhile.
    fn pending(
        &self,
        conn: &mut SqliteConnection,
    ) -> impl Future<Output = Result<bool, BoxError>> + Send;

    /// Runs every waiting migration. On a synced library, `conn` holds the database's write lock
    /// exclusively until they end (`PRAGMA locking_mode = EXCLUSIVE`), so no other connection or
    /// process writes while capture is suspended; it may begin and commit transactions of its
    /// own, and must end every one it begins.
    fn run(&self, conn: &mut SqliteConnection)
    -> impl Future<Output = Result<(), BoxError>> + Send;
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
    /// application's has a name reserved to the kernel. A fault of the application's.
    #[error("the application's sync registry does not fit this database")]
    Registry(#[source] KernelError),
    /// Another connection held the database past the busy timeout.
    #[error("the library is busy")]
    Busy,
    /// A hook of the application's failed.
    #[error("the application's work around a sync step failed")]
    Hook(#[source] BoxError),
    #[error("the database could not be read or written")]
    Database(#[source] sqlx::Error),
    /// Anything else the kernel refused.
    #[error("sync could not bring this library up to date")]
    Kernel(#[source] KernelError),
}

impl Problem {
    fn of_kernel(error: KernelError) -> Problem {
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
            | KernelError::Reserved { .. } => Problem::Registry(error),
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

/// Why [`Library::open`] failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum OpenError {
    #[error("the library's database could not be opened")]
    Database(#[source] sqlx::Error),
    /// Change capture could not be suspended before the migrations, so none ran: they would have
    /// been sent to every device as edits.
    #[error("the library could not be prepared for its update")]
    CannotPause(#[source] Problem),
    /// The application's migrations failed. On a synced library, capture stays suspended; the
    /// next open runs the migrations again and then resumes it, sending what was written
    /// meanwhile, what these wrote before failing among it.
    #[error("the library could not be updated")]
    Migrations(#[source] BoxError),
}

/// A library just opened, and what the open found.
#[derive(Debug)]
pub struct Opened<H: Hooks = ()> {
    pub library: Library<H>,
    /// Whether the database has the kernel's tables: whether sync was turned on for it. A library
    /// that does not sync is only migrated.
    pub synced: bool,
    /// Whether the application's migrations ran.
    pub migrated: bool,
    /// Why sync cannot go on yet, though the library opened.
    pub problem: Option<Problem>,
    /// Steps remain that [`Library::settle`] takes, or else the next sync: rows waiting to be
    /// collected, rows the install found still to be adopted, an upgrade not finished.
    pub more: bool,
    /// What the collecting before the migrations could not do. The rows it left are sent when
    /// capture resumes after the migrations, as edits, with what the migrations made of them.
    pub collect_before: Option<Problem>,
}

/// What [`Library::settle`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Settled {
    /// Transactions it took.
    pub steps: usize,
    /// Rows they collected.
    pub rows: usize,
    /// Rows written meanwhile, or held back, still wait; the next sync collects them.
    pub more: bool,
}

/// One database of the application's, synced or not yet, with its registry, pacer and hooks.
/// Holds no connection between calls, and nothing once per process: any number can be open at
/// once, each opened when first used. A clone shares the pacer and the hooks.
#[derive(Debug)]
pub struct Library<H: Hooks = ()> {
    database: SqliteConnectOptions,
    replica: Arc<Replica>,
    pacer: Arc<Pacer>,
    hooks: Arc<H>,
    collect_rows: usize,
}

impl<H: Hooks> Clone for Library<H> {
    fn clone(&self) -> Library<H> {
        Library {
            database: self.database.clone(),
            replica: self.replica.clone(),
            pacer: self.pacer.clone(),
            hooks: self.hooks.clone(),
            collect_rows: self.collect_rows,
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

async fn kernel_state(conn: &mut SqliteConnection) -> Result<Kernel, Problem> {
    match installed(conn).await {
        Ok(false) => Ok(Kernel::Absent),
        Ok(true) => Ok(Kernel::Current),
        Err(KernelError::OlderLayout { .. }) => Ok(Kernel::Older),
        Err(e) => Err(Problem::of_kernel(e)),
    }
}

/// Whether the database has any of the kernel's tables, of whatever layout.
async fn kernel_present(conn: &mut SqliteConnection) -> Result<bool, sqlx::Error> {
    match installed(conn).await {
        Ok(present) => Ok(present),
        Err(KernelError::Sql(e)) => Err(e),
        Err(_) => Ok(true),
    }
}

/// Other connections and processes wait on their busy timeout, then fail busy, until
/// [`release_write_lock`].
async fn hold_write_lock(conn: &mut SqliteConnection) -> Result<(), sqlx::Error> {
    sqlx::raw_sql("PRAGMA locking_mode = EXCLUSIVE; BEGIN EXCLUSIVE; COMMIT;")
        .execute(conn)
        .await
        .map(drop)
}

/// The lock goes at the first read after the mode changes back.
async fn release_write_lock(conn: &mut SqliteConnection) -> Result<(), sqlx::Error> {
    sqlx::raw_sql("PRAGMA locking_mode = NORMAL; SELECT count(*) FROM sqlite_master;")
        .execute(conn)
        .await
        .map(drop)
}

/// The kernel's work for one transaction.
#[derive(Clone, Copy)]
enum Step {
    /// At open: resume capture suspended as `Resume` says, or else install with the smallest
    /// step.
    Open(Resume),
    /// Resume capture suspended, take an upgrade's next install step, or else collect a step.
    Next,
    /// Collect a step, before the migrations.
    Collect,
}

impl<H: Hooks> Library<H> {
    /// Opens the library at `config.database`, as every open of it should:
    ///
    /// - Where `migrations` has one waiting on a synced library, it holds the write lock
    ///   exclusively, collects in steps what was written before (what that cannot do is
    ///   [`Opened::collect_before`]), suspends change capture, runs the migrations, resumes
    ///   capture with what they wrote as this device's baseline ([`Resume::Baseline`]), and
    ///   releases the lock. A failure to suspend is returned before any migration runs. Capture
    ///   an earlier open left suspended stays so through the migrations and then resumes sending
    ///   what was written meanwhile ([`Resume::Send`]), since that cannot be told from what they
    ///   write. Kernel tables of an earlier layout are upgraded by the suspend, whole, while the
    ///   lock is held; nothing can be collected from them before.
    /// - Otherwise, on a synced library, in one transaction: capture an earlier open left
    ///   suspended, or a collection's capture an older registry left lost, resumes sending what
    ///   was written meanwhile; or else the registry is installed with a step of
    ///   [`OPEN_STEP_ROWS`], which also takes the first step of an upgrade of the kernel's
    ///   tables. [`Opened::more`] says whether steps remain for [`Library::settle`].
    /// - A library that does not sync is only migrated.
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
        };
        let mut conn = library.connect().await.map_err(OpenError::Database)?;
        let opened = library.open_on(&mut conn, migrations).await;
        let _ = conn.close().await;
        opened
    }

    async fn open_on(
        &self,
        conn: &mut SqliteConnection,
        migrations: &impl Migrations,
    ) -> Result<Opened<H>, OpenError> {
        let mut opened = Opened {
            library: self.clone(),
            synced: kernel_present(conn).await.map_err(OpenError::Database)?,
            migrated: false,
            problem: None,
            more: false,
            collect_before: None,
        };
        let pending = migrations
            .pending(conn)
            .await
            .map_err(OpenError::Migrations)?;
        if !opened.synced {
            if pending {
                migrations.run(conn).await.map_err(OpenError::Migrations)?;
                opened.migrated = true;
            }
        } else if !pending {
            self.open_step(conn, Resume::Send, &mut opened).await;
        } else {
            hold_write_lock(conn).await.map_err(OpenError::Database)?;
            let held = self.migrate_held(conn, migrations, &mut opened).await;
            let released = release_write_lock(conn).await;
            held?;
            released.map_err(OpenError::Database)?;
        }
        Ok(opened)
    }

    async fn migrate_held(
        &self,
        conn: &mut SqliteConnection,
        migrations: &impl Migrations,
        opened: &mut Opened<H>,
    ) -> Result<(), OpenError> {
        if !migrations
            .pending(conn)
            .await
            .map_err(OpenError::Migrations)?
        {
            self.open_step(conn, Resume::Send, opened).await;
            return Ok(());
        }
        let resume = self
            .pause_for_migrations(conn, opened)
            .await
            .map_err(OpenError::CannotPause)?;
        migrations.run(conn).await.map_err(OpenError::Migrations)?;
        opened.migrated = true;
        self.open_step(conn, resume, opened).await;
        Ok(())
    }

    /// Collects what was written before the migrations, then suspends capture, and says how
    /// capture resumes after them.
    async fn pause_for_migrations(
        &self,
        conn: &mut SqliteConnection,
        opened: &mut Opened<H>,
    ) -> Result<Resume, Problem> {
        if self
            .replica
            .suspended(conn)
            .await
            .map_err(Problem::of_kernel)?
        {
            return Ok(Resume::Send);
        }
        loop {
            match self.step(conn, Step::Collect).await {
                Ok(Some(collected)) if collected.more => {}
                Ok(_) => break,
                Err(problem) => {
                    opened.collect_before = Some(problem);
                    break;
                }
            }
        }
        self.replica
            .suspend(conn)
            .await
            .map_err(Problem::of_kernel)?;
        Ok(Resume::Baseline)
    }

    async fn open_step(&self, conn: &mut SqliteConnection, how: Resume, opened: &mut Opened<H>) {
        match self.step(conn, Step::Open(how)).await {
            Ok(collected) => opened.more = collected.is_some_and(|c| c.more),
            Err(problem) => opened.problem = Some(problem),
        }
    }

    /// Takes what an open left in steps, each a transaction of its own kept to the pacer: capture
    /// suspended resumes sending what was written meanwhile, an upgrade of the kernel's tables
    /// takes its install steps, and rows waiting are collected, as many as waited when it began,
    /// so that writes made meanwhile cannot keep it going. Does nothing on a library that does
    /// not sync. A sync takes the same steps first; calling this after an open spares the first
    /// sync the work.
    pub async fn settle(&self) -> Result<Settled, Problem> {
        let mut conn = self.connect().await.map_err(Problem::of_sql)?;
        let settled = self.settle_on(&mut conn).await;
        let _ = conn.close().await;
        settled
    }

    async fn settle_on(&self, conn: &mut SqliteConnection) -> Result<Settled, Problem> {
        let mut settled = Settled::default();
        let mut left = self
            .replica
            .uncollected_rows(conn, usize::MAX)
            .await
            .unwrap_or(usize::MAX);
        loop {
            self.pacer.ready().await;
            let Some(collected) = self.step(conn, Step::Next).await? else {
                return Ok(settled);
            };
            settled.steps += 1;
            settled.rows += collected.rows;
            settled.more = collected.more;
            left = left.saturating_sub(collected.rows.max(1));
            if !collected.more || left == 0 {
                return Ok(settled);
            }
        }
    }

    /// One transaction of the kernel's work, between the application's hooks, counted by the
    /// pacer. `None` where there was nothing to do: no kernel tables, as when another connection
    /// left sync since the library looked, or nothing to collect from before an upgrade.
    async fn step(
        &self,
        conn: &mut SqliteConnection,
        step: Step,
    ) -> Result<Option<Collected>, Problem> {
        let mut tx = conn
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(Problem::of_sql)?;
        let hold = self.pacer.begin();
        let kernel = kernel_state(&mut tx).await?;
        if matches!(kernel, Kernel::Absent)
            || matches!((step, kernel), (Step::Collect, Kernel::Older))
        {
            return Ok(None);
        }
        self.hooks.before(&mut tx).await.map_err(Problem::Hook)?;
        let collected = self
            .kernel_step(&mut tx, step, kernel)
            .await
            .map_err(Problem::of_kernel)?;
        self.hooks
            .after(&mut tx, &collected)
            .await
            .map_err(Problem::Hook)?;
        tx.commit().await.map_err(Problem::of_sql)?;
        hold.end();
        Ok(Some(collected))
    }

    async fn kernel_step(
        &self,
        conn: &mut SqliteConnection,
        step: Step,
        kernel: Kernel,
    ) -> Result<Collected, KernelError> {
        let replica = &self.replica;
        let how = match step {
            Step::Open(how) => how,
            Step::Next | Step::Collect => Resume::Send,
        };
        // Suspended also where a registry that left a collection out lost its capture.
        if !matches!(step, Step::Collect) && replica.suspended(conn).await? {
            return replica.resume_reported(conn, how).await;
        }
        match (step, kernel) {
            (Step::Open(_), _) => replica.install_step(conn, OPEN_STEP_ROWS).await,
            (Step::Next, Kernel::Older) => replica.install_step(conn, self.collect_rows).await,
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

    /// The database's write-lock budget, for the application's own bulk writers to share.
    pub fn pacer(&self) -> &Arc<Pacer> {
        &self.pacer
    }

    pub fn hooks(&self) -> &H {
        &self.hooks
    }
}
