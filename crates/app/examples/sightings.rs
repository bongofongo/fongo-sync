//! Run from the workspace root with `cargo run --locked -p fongo-sync-app --example sightings`.
//! See docs/sightings.md for the recovery sequence and production considerations.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::{SystemTime, UNIX_EPOCH};

use fongo_sync_app::{BoxError, Config, IdentityFile, Library, Migrations, SyncError};
use fongo_sync_client::Error as ClientError;
use fongo_sync_client::sqlite::{Collection, Registry};
use fongo_sync_testkit::{Endpoint, TestServer};
use sqlx::Connection;
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};

// A server identifier only. TestServer handles every request in memory.
const SITE: &str = "https://birds.example";

struct Schema;

impl Migrations for Schema {
    async fn pending(&self, db: &mut SqliteConnection) -> Result<bool, BoxError> {
        Ok(sqlx::query_scalar::<_, i64>("PRAGMA user_version")
            .fetch_one(db)
            .await?
            == 0)
    }

    async fn run(&self, db: &mut SqliteConnection) -> Result<(), BoxError> {
        sqlx::query("CREATE TABLE sightings (id INTEGER PRIMARY KEY, species TEXT, flock INTEGER)")
            .execute(&mut *db)
            .await?;
        sqlx::query("PRAGMA user_version = 1").execute(db).await?;
        Ok(())
    }
}

struct Device {
    library: Library,
    identity: IdentityFile,
}

impl Device {
    async fn open(dir: &Path) -> Result<Self, BoxError> {
        fs::create_dir_all(dir)?;
        let database = SqliteConnectOptions::new()
            .filename(dir.join("birds.db"))
            .create_if_missing(true)
            .foreign_keys(true);
        let sightings = Collection::minted("sightings", "sightings", "id")
            .field("species")
            .field("flock");
        let mut config = Config::new(database, Registry::new(vec![sightings])?);
        config.state_dir = Some(dir.to_owned());
        let opened = Library::open(config, (), &Schema).await?;
        if let Some(problem) = opened.problem {
            return Err(problem.into());
        }
        Ok(Self {
            library: opened.library,
            identity: IdentityFile::new(dir),
        })
    }

    async fn sync(&self, server: &TestServer) -> Result<(), SyncError> {
        self.library
            .sync_stored(server, &self.identity, || server.time(), &mut ())
            .await?;
        Ok(())
    }

    async fn has_pending_changes(&self) -> Result<bool, BoxError> {
        let mut db = self.library.connect().await?;
        let pending = self.library.replica().undelivered(&mut db).await?;
        db.close().await?;
        Ok(pending.is_some())
    }

    async fn check_sightings(&self, flock: i64) -> Result<(), BoxError> {
        let mut db = self.library.connect().await?;
        let rows: Vec<(String, i64)> = sqlx::query_as("SELECT species, flock FROM sightings")
            .fetch_all(&mut db)
            .await?;
        db.close().await?;
        assert_eq!(rows, vec![("Sandhill crane".to_owned(), flock)]);
        Ok(())
    }
}

fn main() -> ExitCode {
    let Ok(mut root) = ScratchDir::new() else {
        eprintln!("Could not create a private temporary directory.");
        return ExitCode::FAILURE;
    };
    // Keep the guard outside the runtime so SQLite can finish closing first.
    let result = run(root.0.as_deref().unwrap());
    let cleanup = root.cleanup();
    if result.is_err() {
        // Avoid printing credentials or transport details from an error chain.
        eprintln!("The sightings example failed.");
        return ExitCode::FAILURE;
    }
    if cleanup.is_err() {
        return ExitCode::FAILURE;
    }
    println!("Phone write acknowledged. Both devices show one sighting of 8 Sandhill cranes.");
    ExitCode::SUCCESS
}

#[tokio::main(flavor = "current_thread")]
async fn run(root: &Path) -> Result<(), BoxError> {
    let server = TestServer::new();
    let phone_dir = root.join("phone");
    let phone = Device::open(&phone_dir).await?;
    let laptop = Device::open(&root.join("laptop")).await?;
    let now = || server.time();

    {
        let owner = phone
            .library
            .create(&server, SITE, &phone.identity, None, now)
            .await?;
        let code = owner.credentials.recovery_code();
        laptop
            .library
            .join(&server, SITE, &laptop.identity, &code, now)
            .await?;
    }

    let mut db = phone.library.connect().await?;
    sqlx::query("INSERT INTO sightings (species, flock) VALUES ('Sandhill crane', 7)")
        .execute(&mut db)
        .await?;
    db.close().await?;

    // The server accepts the write, but the phone never sees its reply.
    server.reset_after(Endpoint::Append, 1);
    assert!(matches!(
        phone.sync(&server).await,
        Err(SyncError::Client(ClientError::Transport(_)))
    ));
    drop(phone);

    laptop.sync(&server).await?;
    laptop.check_sightings(7).await?;

    // Correct the original while the phone is closed.
    let mut db = laptop.library.connect().await?;
    let correction = sqlx::query(
        "UPDATE sightings SET flock = 8 WHERE species = 'Sandhill crane' AND flock = 7",
    )
    .execute(&mut db)
    .await?;
    db.close().await?;
    assert_eq!(correction.rows_affected(), 1);
    laptop.sync(&server).await?;

    // Retry sync from disk without repeating the observation or registration.
    let phone = Device::open(&phone_dir).await?;
    assert!(phone.has_pending_changes().await?);
    phone.sync(&server).await?;
    assert!(!phone.has_pending_changes().await?);
    laptop.sync(&server).await?;
    phone.check_sightings(8).await?;
    laptop.check_sightings(8).await?;
    Ok(())
}

// Only remove a directory we created ourselves, including on error or unwind.
struct ScratchDir(Option<PathBuf>);

impl ScratchDir {
    fn new() -> io::Result<Self> {
        let parent = std::env::temp_dir();
        let pid = std::process::id();
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        for attempt in 0..128 {
            let path = parent.join(format!("fongo-sightings-{pid}-{stamp}-{attempt}"));
            // Atomic creation rejects existing files, directories and symlinks.
            match builder.create(&path) {
                Ok(()) => return Ok(Self(Some(path))),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
        }
        Err(io::ErrorKind::AlreadyExists.into())
    }

    fn cleanup(&mut self) -> io::Result<()> {
        let Some(path) = self.0.take() else {
            return Ok(());
        };
        match fs::remove_dir_all(path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => {
                eprintln!("Could not remove temporary data. Identity files may remain.");
                Err(error)
            }
        }
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = self.cleanup();
    }
}
