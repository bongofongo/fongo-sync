//! The code of "Use it in your app" in the README, run by two devices over HTTP against a test
//! server on this computer. Run with `cargo run --locked -p fongo-sync-app --example readme`.
//! `cargo test --locked -p fongo-sync-app --example readme` also checks that the README shows
//! this code as it stands here.

#![cfg_attr(not(unix), allow(dead_code, unused_imports))]

use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[cfg(unix)]
use fongo_sync_app::DirectoryStore;
use fongo_sync_app::{
    BoxError, Config, CredentialStore, FileState, Health, Hooks, IdentityFile, IfDue, Library,
    Migrations, NewerSchema, Scheduler, Status, Synced,
};
use fongo_sync_client::FileStore;
use fongo_sync_client::sqlite::{Collection, Registry};
use fongo_sync_http::{HttpTransport, Origin};
use fongo_sync_testkit::TestServer;
use sqlx::Connection;
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};

/// The newest schema this build knows, kept in `PRAGMA user_version`.
const SCHEMA: i64 = 1;

struct Schema;

impl Migrations for Schema {
    async fn pending(&self, db: &mut SqliteConnection) -> Result<bool, BoxError> {
        let found: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(db)
            .await?;
        if found > SCHEMA {
            let known = SCHEMA;
            return Err(NewerSchema { found, known }.into());
        }
        Ok(found < SCHEMA)
    }

    async fn run(&self, db: &mut SqliteConnection) -> Result<(), BoxError> {
        sqlx::query("CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, cover BLOB)")
            .execute(&mut *db)
            .await?;
        sqlx::query("PRAGMA user_version = 1").execute(db).await?;
        Ok(())
    }
}

impl Hooks for Schema {
    async fn check_schema(&self, db: &mut SqliteConnection) -> Result<(), BoxError> {
        self.pending(db).await.map(drop)
    }
}

/// Unix seconds, as the client's calls take them.
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

async fn open(dir: &Path) -> Result<Library<Schema>, BoxError> {
    let database = SqliteConnectOptions::new()
        .filename(dir.join("books.db"))
        .create_if_missing(true);
    let books = Collection::minted("books", "books", "id")
        .field_reporting_conflicts("title")
        .file("cover");
    let mut config = Config::new(database, Registry::new(vec![books])?);
    config.state_dir = Some(dir.to_owned());
    let opened = Library::open(config, Schema, &Schema).await?;
    match opened.problem {
        Some(problem) => Err(problem.into()),
        None => Ok(opened.library),
    }
}

/// What a device needs to sync, and the recovery code to show the user.
struct Joined {
    identity: IdentityFile,
    http: HttpTransport,
    scheduler: Scheduler,
    recovery_code: String,
}

/// Creates a library on `server`, or joins the one `code` names.
async fn start(
    library: &Library<Schema>,
    dir: &Path,
    server: &str,
    code: Option<&str>,
) -> Result<Joined, BoxError> {
    let identity = IdentityFile::new(dir);
    let http = HttpTransport::new(Origin::parse(server)?)?;
    let made = match code {
        None => library.create(&http, server, &identity, None, now).await?,
        Some(code) => library.join(&http, server, &identity, code, now).await?,
    };
    let library_id = made.credentials.library_id();
    let scheduler = Scheduler::new(dir, library_id, env!("CARGO_PKG_VERSION"));
    scheduler.anew(library_id).await;
    Ok(Joined {
        identity,
        http,
        scheduler,
        recovery_code: made.credentials.recovery_code(),
    })
}

async fn edit<T>(
    library: &Library<Schema>,
    write: impl AsyncFnOnce(&mut SqliteConnection) -> Result<T, sqlx::Error>,
) -> Result<T, BoxError> {
    let mut db = library.connect().await?;
    let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
    if library.hooks().pending(&mut tx).await? {
        return Err("reopen the library to migrate it".into());
    }
    let written = write(&mut tx).await?;
    tx.commit().await?;
    Ok(written)
}

async fn sync_now(library: &Library<Schema>, joined: &Joined) -> Result<Synced, BoxError> {
    let Joined {
        identity,
        http,
        scheduler,
        ..
    } = joined;
    let mut db = library.connect().await?;
    let begun = scheduler.begin(&mut db, library.replica()).await;
    let mut run = begun.ok_or("a sync is running")?;
    let result = library
        .sync_stored_with_switch(http, identity, now, &mut (), |id| run.switched_to(id))
        .await;
    run.end_with_collection(&result, &mut db, library.replica())
        .await;
    Ok(result?)
}

/// Uploads and downloads what is due, and says whether to ask for a file again soon.
async fn move_files<S: FileStore>(
    library: &Library<Schema>,
    joined: &Joined,
    store: &S,
) -> Result<bool, BoxError> {
    let Joined { identity, http, .. } = joined;
    let device = identity.load().await?.ok_or("not in a library")?;
    let credentials = &device.credentials;
    library
        .upload(http, credentials, store, now, usize::MAX)
        .await?;
    let received = library
        .download(http, credentials, store, now, usize::MAX)
        .await?;
    Ok(received.parked > 0)
}

type Pause = (Status, FileState);

/// What pauses automatic sync, to show the user, or `None` while it goes on. `off` is what the
/// last ask answered, and `shown` what the user was shown last.
fn pause(off: bool, health: &Health, shown: Option<Pause>) -> Option<Pause> {
    // A sync the user asked for runs over a pause, and says how it stands once it ends.
    if health.status == Status::Syncing && shown.is_some() {
        return shown;
    }
    let paused = off || !health.automatic || matches!(health.status, Status::Stopped(_));
    paused.then_some((health.status, health.file))
}

/// Syncs whenever the scheduler says so, until it is dropped.
async fn keep_synced<S: FileStore>(library: &Library<Schema>, joined: &Joined, store: &S) {
    let Joined {
        identity,
        http,
        scheduler,
        ..
    } = joined;
    let mut files_at = 0;
    let mut shown = None;
    loop {
        let checked = library
            .sync_stored_if_due(scheduler, http, identity, now, &mut ())
            .await;
        let off = matches!(checked, Ok(IfDue::Off));
        match checked {
            Ok(IfDue::Ran(_)) => files_at = 0,
            Ok(_) => {}
            Err(error) => eprintln!("sync failed: {error}"),
        }
        let health = scheduler.health().borrow().clone();
        let state = pause(off, &health, shown);
        if state != shown {
            match state {
                Some((status, file)) => eprintln!("automatic sync is paused: {status:?}, {file:?}"),
                None => eprintln!("automatic sync is on again"),
            }
            shown = state;
        }
        if !off && now() >= files_at {
            let moved = move_files(library, joined, store).await;
            if let Err(error) = &moved {
                eprintln!("files failed: {error}");
            }
            files_at = now() + if matches!(moved, Ok(true)) { 15 } else { 600 };
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

#[cfg(not(unix))]
fn main() {}

#[cfg(unix)]
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), BoxError> {
    let desktop_dir = tempfile::tempdir()?;
    let phone_dir = tempfile::tempdir()?;
    let server = TestServer::new();
    server.offer_files(true);
    let served = server.serve()?;

    let desktop = open(desktop_dir.path()).await?;
    let on_desktop = start(&desktop, desktop_dir.path(), &served.url(), None).await?;
    let id = edit(&desktop, async |db| {
        sqlx::query("INSERT INTO books (title) VALUES (?)")
            .bind("Romola")
            .execute(db)
            .await
            .map(|done| done.last_insert_rowid())
    })
    .await?;
    let covers = covers(desktop_dir.path()).await?;
    let bytes = std::io::Cursor::new(b"a cover");
    let (cover, _) = desktop
        .import_attachment(&covers, bytes, async |db, cover| {
            sqlx::query("UPDATE books SET cover = ? WHERE id = ?")
                .bind(cover.encode())
                .bind(id)
                .execute(db)
                .await
        })
        .await?;
    let synced = sync_now(&desktop, &on_desktop).await?;
    println!("The desktop sent {} changes.", synced.sent());
    move_files(&desktop, &on_desktop, &covers).await?;

    let phone = open(phone_dir.path()).await?;
    let code = Some(on_desktop.recovery_code.as_str());
    let on_phone = start(&phone, phone_dir.path(), &served.url(), code).await?;
    let covers = self::covers(phone_dir.path()).await?;
    let arrives = async {
        while covers.open(&cover).await?.is_none() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok::<_, BoxError>(())
    };
    tokio::select! {
        () = keep_synced(&phone, &on_phone, &covers) => {}
        arrived = tokio::time::timeout(Duration::from_secs(120), arrives) => arrived??,
    }
    let title: String = sqlx::query_scalar("SELECT title FROM books")
        .fetch_one(&mut phone.connect().await?)
        .await?;
    assert_eq!(title, "Romola");
    println!("The phone has {title} and its cover.");
    Ok(())
}

/// An empty private directory for the files of the library kept in `dir`.
#[cfg(unix)]
async fn covers(dir: &Path) -> Result<DirectoryStore, BoxError> {
    let covers = dir.join("covers");
    std::fs::create_dir(&covers)?;
    Ok(DirectoryStore::new(&covers).await?)
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    #[test]
    fn two_devices_sync_with_the_code_the_readme_shows() {
        super::main().unwrap();
    }

    /// One ask that finds the schedule damaged pauses automatic sync, and the loop goes on: once
    /// the setting is saved again, the loop syncs again.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_loop_outlives_a_schedule_it_could_not_read() {
        use super::*;
        use fongo_sync_app::SCHEDULE_FILE;

        let dir = tempfile::tempdir().unwrap();
        let server = TestServer::new();
        server.offer_files(true);
        let served = server.serve().unwrap();
        let library = open(dir.path()).await.unwrap();
        let joined = start(&library, dir.path(), &served.url(), None)
            .await
            .unwrap();
        sync_now(&library, &joined).await.unwrap();
        let covers = covers(dir.path()).await.unwrap();
        std::fs::write(dir.path().join(SCHEDULE_FILE), b"").unwrap();
        let mut health = joined.scheduler.health();
        let before = health.borrow().ended_at;
        let repaired = async {
            let damaged = |h: &fongo_sync_app::Health| h.file == FileState::Unreadable;
            assert!(!health.wait_for(damaged).await.unwrap().automatic);
            // The ask that found the damage answers before the setting is saved.
            tokio::time::sleep(Duration::from_secs(1)).await;
            joined.scheduler.set_automatic(true).await.unwrap();
            joined.scheduler.notified();
            health.wait_for(|h| h.ended_at > before).await.unwrap();
        };
        tokio::select! {
            () = keep_synced(&library, &joined, &covers) => panic!("the loop ended"),
            done = tokio::time::timeout(Duration::from_secs(60), repaired) => done.unwrap(),
        }
    }

    /// An ask that finds the kernel tables gone, as once another process left the library, answers
    /// `Off` while the setting is still on: the user is told that nothing syncs.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_library_left_elsewhere_is_shown_as_paused() {
        use super::*;

        let dir = tempfile::tempdir().unwrap();
        let server = TestServer::new();
        let served = server.serve().unwrap();
        let library = open(dir.path()).await.unwrap();
        let joined = start(&library, dir.path(), &served.url(), None)
            .await
            .unwrap();
        sync_now(&library, &joined).await.unwrap();
        let mut db = library.connect().await.unwrap();
        library.replica().uninstall(&mut db).await.unwrap();
        let checked = library
            .sync_stored_if_due(
                &joined.scheduler,
                &joined.http,
                &joined.identity,
                now,
                &mut (),
            )
            .await;
        assert!(matches!(checked, Ok(IfDue::Off)));
        let health = joined.scheduler.health().borrow().clone();
        assert!(health.automatic);
        let paused = pause(true, &health, None);
        assert_eq!(paused, Some((health.status, health.file)));
    }

    /// A sync the user asks for runs over a stop or a pause without ending it.
    #[test]
    fn a_sync_running_over_a_pause_leaves_it_shown() {
        use super::*;

        let running = Health {
            status: Status::Syncing,
            automatic: true,
            ended_at: None,
            file: FileState::Written,
        };
        let shown = Some((Status::Off, FileState::Written));
        assert_eq!(pause(false, &running, shown), shown);
        assert_eq!(pause(false, &running, None), None);
        let ended = Health {
            status: Status::Idle,
            ..running
        };
        assert_eq!(pause(false, &ended, shown), None);
    }

    /// Every line but its indentation, since the README shows bodies without their functions.
    fn lines(text: &str) -> String {
        text.lines()
            .fold("\n".to_owned(), |all, line| all + line.trim() + "\n")
    }

    #[test]
    fn the_readme_shows_this_code_as_it_stands() {
        let readme = include_str!("../../../README.md");
        let section = readme
            .split("\n## ")
            .find(|s| s.starts_with("Use it in your app\n"));
        let here = lines(include_str!("readme.rs"));
        let mut blocks = 0;
        for block in section.unwrap().split("```rust\n").skip(1) {
            let shown = lines(block.split("```").next().unwrap());
            assert!(here.contains(&shown), "not in this file: {shown}");
            blocks += 1;
        }
        assert!(blocks > 0);
    }
}
