//! A synced reading list: the simplest whole integration of the managed library, for an
//! application with no async code of its own that reads and writes its tables through rusqlite.
//!
//! Run it from the workspace root with
//! `cargo run --locked -p fongo-sync-app --example reading_list`; `cargo test -p fongo-sync-app`
//! runs it as a test. [docs/reading-list.md](../../../docs/reading-list.md) walks through it.
//!
//! Each device is what one process of the application would hold:
//!
//! - its own SQLite file, whose table `books` the application declares in [`SCHEMA`] and then
//!   reads and writes through its own `rusqlite::Connection`, with plain SQL and no call into
//!   the kernel;
//! - a [`Library`] on the same file, which syncs it through sqlx connections of its own, driven
//!   from plain threads through a [`Blocking`];
//! - an [`IdentityFile`] holding the device's credentials, and a [`Scheduler`] whose [`Health`]
//!   the application shows.
//!
//! The scenario: the phone creates the library and the laptop joins it with the recovery code;
//! each adds a book offline and both converge; both annotate the same book while apart, and the
//! later edit wins on both, with a notice on the device that is told; a sync whose reply is lost
//! shows as failing and the next sync recovers without a duplicate; the phone restarts from its
//! files alone and goes on syncing.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fongo_sync_app::{
    Backoff, Blocking, BoxError, Config, CredentialStore, Health, IdentityFile, Library,
    Migrations, Scheduler, Status, SyncError, Synced, Told,
};
use fongo_sync_client::sqlite::{Collection, Registry};
use fongo_sync_testkit::{Endpoint, TestServer};
use sqlx::Connection;
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};

/// A server's name as the application stores it beside the credentials. `TestServer` answers
/// every request in memory; a real application passes `HttpTransport` from `fongo-sync-http`.
const SITE: &str = "https://books.example";

/// The application's migrations, in order; `PRAGMA user_version` counts those that ran.
///
/// They are plain SQL the application owns, but they run through [`Library::open`], on its
/// connection and in its transaction, so that what they write to synced tables is not sent as
/// edits. Never migrate a synced table through the application's own connection.
const SCHEMA: &[&str] =
    &["CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT NOT NULL, author TEXT, note TEXT)"];

struct Schema;

impl Migrations for Schema {
    async fn pending(&self, db: &mut SqliteConnection) -> Result<bool, BoxError> {
        Ok(user_version(db).await? < SCHEMA.len())
    }

    async fn run(&self, db: &mut SqliteConnection) -> Result<(), BoxError> {
        for &sql in &SCHEMA[user_version(db).await?..] {
            sqlx::query(sql).execute(&mut *db).await?;
        }
        let version = format!("PRAGMA user_version = {}", SCHEMA.len());
        sqlx::query(sqlx::AssertSqlSafe(version))
            .execute(db)
            .await?;
        Ok(())
    }
}

async fn user_version(db: &mut SqliteConnection) -> Result<usize, BoxError> {
    let version: i64 = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(db)
        .await?;
    Ok(usize::try_from(version)?)
}

/// What the kernel syncs. Local integer ids differ between devices: `minted` gives every row an
/// identity of the kernel's own, so the application never sends or compares its ids. `title`
/// and `author` merge by clock: the later write wins, a tie at one clock to the greater value.
/// `note` merges the same way and also reports a concurrent edit as a notice.
fn registry() -> Result<Registry, BoxError> {
    let books = Collection::minted("books", "books", "id")
        .field("title")
        .field("author")
        .field_reporting_conflicts("note");
    Ok(Registry::new(vec![books])?)
}

/// One device: what one process of the application holds for one library.
struct Device {
    dir: PathBuf,
    db: rusqlite::Connection,
    library: Library,
    identity: IdentityFile,
    scheduler: Option<Scheduler>,
    // Declared last, so dropped last: nothing above outlives the runtime it was used on.
    blocking: Blocking,
}

impl Device {
    /// Opens the device's files, creating them on the first run. Nothing here talks to a server.
    fn open(dir: &Path) -> Result<Device, BoxError> {
        fs::create_dir_all(dir)?;
        let file = dir.join("books.db");
        let blocking = Blocking::new()?;
        let database = SqliteConnectOptions::new()
            .filename(&file)
            .create_if_missing(true);
        let mut config = Config::new(database, registry()?);
        config.state_dir = Some(dir.to_owned());
        let opened = blocking.run(Library::open(config, (), &Schema))??;
        if let Some(problem) = opened.problem {
            return Err(problem.into());
        }
        let identity = IdentityFile::new(dir);
        let scheduler = blocking
            .run(identity.load())??
            .map(|stored| scheduler(dir, &stored.credentials));
        let db = rusqlite::Connection::open(&file)?;
        // Every sync takes SQLite's write lock in short turns: the application's writes wait them out.
        db.busy_timeout(Duration::from_secs(10))?;
        Ok(Device {
            dir: dir.to_owned(),
            db,
            library: opened.library,
            identity,
            scheduler,
            blocking,
        })
    }

    fn create(&mut self, server: &TestServer) -> Result<String, BoxError> {
        let made = self.blocking.run(self.library.create(
            server,
            SITE,
            &self.identity,
            None,
            || server.time(),
        ))??;
        self.scheduler = Some(scheduler(&self.dir, &made.credentials));
        Ok(made.credentials.recovery_code())
    }

    fn join(&mut self, server: &TestServer, recovery_code: &str) -> Result<(), BoxError> {
        let joined = self.blocking.run(self.library.join(
            server,
            SITE,
            &self.identity,
            recovery_code,
            || server.time(),
        ))??;
        self.scheduler = Some(scheduler(&self.dir, &joined.credentials));
        Ok(())
    }

    /// A sync the reader asked for. It goes through the scheduler like an automatic one, so
    /// that [`Health`] and the back-off count it.
    fn try_sync(&self, server: &TestServer) -> Result<Result<Synced, SyncError>, BoxError> {
        let scheduler = self.scheduler.as_ref().ok_or("not a member of a library")?;
        let library = &self.library;
        self.blocking.run(async {
            let mut conn = library.connect().await?;
            let run = scheduler.begin(&mut conn, library.replica()).await;
            conn.close().await?;
            let run = run.ok_or("a sync is already running")?;
            let result = library
                .sync_stored(server, &self.identity, || server.time(), &mut ())
                .await;
            run.end(&result).await;
            Ok::<_, BoxError>(result)
        })?
    }

    fn sync(&self, server: &TestServer) -> Result<(), BoxError> {
        self.try_sync(server)??;
        Ok(())
    }

    /// What the application's status line shows. Asking for the schedule first is what makes
    /// the scheduler look at the database: until something does, [`Health`] says
    /// [`Status::Unknown`], however many syncs ended through [`Scheduler::begin`].
    fn health(&self) -> Result<Option<Health>, BoxError> {
        let Some(scheduler) = &self.scheduler else {
            return Ok(None);
        };
        self.blocking.run(async {
            let mut conn = self.library.connect().await?;
            scheduler
                .schedule(&mut conn, self.library.replica())
                .await?;
            conn.close().await?;
            Ok::<_, BoxError>(())
        })??;
        Ok(Some(scheduler.health().borrow().clone()))
    }

    /// The notices not yet shown, worded for the reader, each marked seen once shown.
    fn show_notices(&self) -> Result<Vec<String>, BoxError> {
        let notices = self.blocking.run(self.library.notices())??;
        let mut shown = Vec::new();
        let mut lines = Vec::new();
        for notice in notices.iter().filter(|notice| !notice.seen) {
            lines.push(describe_notice(&notice.told));
            shown.push(notice.shown());
        }
        self.blocking.run(self.library.mark_seen(&shown))??;
        Ok(lines)
    }

    fn add(&self, title: &str, author: &str) -> rusqlite::Result<()> {
        self.db.execute(
            "INSERT INTO books (title, author) VALUES (?1, ?2)",
            (title, author),
        )?;
        Ok(())
    }

    fn annotate(&self, title: &str, note: &str) -> rusqlite::Result<usize> {
        self.db
            .execute("UPDATE books SET note = ?2 WHERE title = ?1", (title, note))
    }

    fn books(&self) -> rusqlite::Result<Vec<(String, Option<String>)>> {
        let mut query = self
            .db
            .prepare("SELECT title, note FROM books ORDER BY title")?;
        let rows = query.query_map((), |row| Ok((row.get(0)?, row.get(1)?)))?;
        rows.collect()
    }
}

/// The device's scheduler, in a directory of its own, as [`Scheduler::new`] asks.
fn scheduler(dir: &Path, credentials: &fongo_sync_client::Credentials) -> Scheduler {
    Scheduler::new(dir.join("schedule"), credentials.library_id(), "1.0")
}

/// The status line an application could show for its library.
fn describe_health(health: &Health) -> String {
    match health.status {
        Status::Idle if health.ended_at.is_some() => "Up to date".into(),
        Status::Idle => "Not synced yet".into(),
        Status::Off => "Sync is off".into(),
        Status::Syncing => "Syncing".into(),
        Status::Failing(Backoff { failures, delay }) => format!(
            "Could not sync ({failures} failed in a row); trying again in {} s",
            delay.as_secs()
        ),
        Status::Stopped(stop) => format!("Sync stopped until this is put right: {stop:?}"),
        _ => "Sync status unknown".into(),
    }
}

fn describe_notice(told: &Told) -> String {
    match told {
        Told::Conflict {
            field, remote_won, ..
        } => {
            let kept = if *remote_won {
                "another device's"
            } else {
                "this device's"
            };
            format!("A book's {field} was changed on two devices at once; {kept} change was kept")
        }
        Told::Copied { .. } => "A copy of this library's database is syncing as this device".into(),
        Told::SecretsInFile => SECRETS_IN_FILE.into(),
        other => format!("{other:?}"),
    }
}

const SECRETS_IN_FILE: &str = "This device's sync secrets are kept in a file, not the keychain";

fn books(list: &[(&str, Option<&str>)]) -> Vec<(String, Option<String>)> {
    list.iter()
        .map(|(title, note)| (title.to_string(), note.map(str::to_string)))
        .collect()
}

/// The whole scenario, in a directory that is removed afterwards. Panics where a device shows
/// something else than it should.
fn run(root: &Path) -> Result<Vec<String>, BoxError> {
    let mut log = Vec::new();
    let server = TestServer::new();
    let phone_dir = root.join("phone");
    let mut phone = Device::open(&phone_dir)?;
    let mut laptop = Device::open(&root.join("laptop"))?;
    assert!(
        phone.health()?.is_none(),
        "a device of no library has no schedule"
    );

    let recovery_code = phone.create(&server)?;
    laptop.join(&server, &recovery_code)?;

    // Offline: each device adds a book the other has not seen.
    phone.add("Middlemarch", "George Eliot")?;
    laptop.add("Romola", "George Eliot")?;
    for device in [&phone, &laptop, &phone] {
        device.sync(&server)?;
    }
    let both = books(&[("Middlemarch", None), ("Romola", None)]);
    assert_eq!(phone.books()?, both);
    assert_eq!(laptop.books()?, both);
    log.push(format!(
        "Both devices list {} books.",
        laptop.books()?.len()
    ));

    // Apart again, both annotate Middlemarch; the laptop does so later.
    assert_eq!(phone.annotate("Middlemarch", "Finished")?, 1);
    std::thread::sleep(Duration::from_millis(5));
    assert_eq!(laptop.annotate("Middlemarch", "Rereading")?, 1);
    for device in [&phone, &laptop, &phone] {
        device.sync(&server)?;
    }
    let annotated = books(&[("Middlemarch", Some("Rereading")), ("Romola", None)]);
    assert_eq!(phone.books()?, annotated);
    assert_eq!(laptop.books()?, annotated);
    // The laptop's change reached the log after the phone's, so the laptop is the one told.
    // Without a keychain, `IdentityFile` keeps the secrets in its file and says so.
    let conflict =
        "A book's note was changed on two devices at once; this device's change was kept";
    let told = laptop.show_notices()?;
    assert!(told.iter().any(|line| line == conflict), "{told:?}");
    assert!(
        told.iter()
            .all(|line| line == conflict || line == SECRETS_IN_FILE),
        "{told:?}"
    );
    assert_eq!(laptop.show_notices()?, Vec::<String>::new());
    log.push(format!("Laptop: {conflict}."));

    // The server takes the phone's next send but its reply is lost.
    phone.add("Silas Marner", "George Eliot")?;
    server.reset_after(Endpoint::Append, 1);
    let failed = phone.try_sync(&server)?;
    assert!(matches!(failed, Err(SyncError::Client(_))), "{failed:?}");
    let health = phone.health()?.ok_or("no schedule")?;
    assert!(matches!(
        health.status,
        Status::Failing(Backoff { failures: 1, .. })
    ));
    log.push(format!("Phone: {}.", describe_health(&health)));
    phone.sync(&server)?;
    assert_eq!(
        describe_health(&phone.health()?.ok_or("no schedule")?),
        "Up to date"
    );
    laptop.sync(&server)?;
    let three = books(&[
        ("Middlemarch", Some("Rereading")),
        ("Romola", None),
        ("Silas Marner", None),
    ]);
    assert_eq!(laptop.books()?, three);

    // The phone's process ends; a new one opens the same files and knows nothing else.
    drop(phone);
    let phone = Device::open(&phone_dir)?;
    assert_eq!(phone.books()?, three);
    assert_eq!(
        describe_health(&phone.health()?.ok_or("the identity was not kept")?),
        "Up to date",
        "the last sync's end is kept across a restart"
    );
    assert_eq!(phone.annotate("Romola", "Next")?, 1);
    phone.sync(&server)?;
    laptop.sync(&server)?;
    let after = books(&[
        ("Middlemarch", Some("Rereading")),
        ("Romola", Some("Next")),
        ("Silas Marner", None),
    ]);
    assert_eq!(phone.books()?, after);
    assert_eq!(laptop.books()?, after);
    log.push(format!(
        "After a restart both devices list the same {} books.",
        after.len()
    ));
    Ok(log)
}

fn main() -> Result<(), BoxError> {
    let root = Scratch::new()?;
    for line in run(&root.0)? {
        println!("{line}");
    }
    Ok(())
}

/// A directory of the example's own, removed when dropped, even on a panic. The device's
/// credentials are written there.
struct Scratch(PathBuf);

impl Scratch {
    fn new() -> io::Result<Scratch> {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path =
            std::env::temp_dir().join(format!("fongo-reading-list-{}-{stamp}", std::process::id()));
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        builder.create(&path)?;
        Ok(Scratch(path))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn two_devices_converge_resolve_a_conflict_recover_and_restart() {
    let root = Scratch::new().unwrap();
    let log = run(&root.0).unwrap();
    assert_eq!(log.len(), 4);
}
