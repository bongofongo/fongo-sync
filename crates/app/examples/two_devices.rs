//! Run with `cargo run --locked -p fongo-sync-app --example two_devices`.
//! Two independent SQLite databases talk directly to an in-memory test server.

use std::path::Path;

use fongo_sync_app::{BoxError, Config, IdentityFile, Library, Migrations, SyncError};
use fongo_sync_client::Error as ClientError;
use fongo_sync_client::sqlite::{Collection, Registry};
use fongo_sync_testkit::{Endpoint, TestServer};
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};

struct Schema;

impl Migrations for Schema {
    async fn pending(&self, db: &mut SqliteConnection) -> Result<bool, BoxError> {
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(db)
            .await?;
        Ok(version == 0)
    }

    async fn run(&self, db: &mut SqliteConnection) -> Result<(), BoxError> {
        sqlx::query("CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, author TEXT)")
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
        let db = SqliteConnectOptions::new()
            .filename(dir.join("books.db"))
            .create_if_missing(true);
        // SQLite assigns local IDs. Sync gives each book a cross-device identity.
        let books = Collection::minted("books", "books", "id")
            .field("title")
            .field("author");
        let mut config = Config::new(db, Registry::new(vec![books])?);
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

    async fn books(&self) -> Result<Vec<(String, String)>, BoxError> {
        let mut db = self.library.connect().await?;
        Ok(
            sqlx::query_as("SELECT title, author FROM books ORDER BY title")
                .fetch_all(&mut db)
                .await?,
        )
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), BoxError> {
    // Each directory holds a database, a sync lock and a disposable identity.
    let desktop_dir = tempfile::tempdir()?;
    let phone_dir = tempfile::tempdir()?;
    let server = TestServer::new();
    let origin = "https://sync.example.invalid";
    let now = || server.time();
    let desktop = Device::open(desktop_dir.path()).await?;
    let phone = Device::open(phone_dir.path()).await?;

    // Pass the recovery code privately. The example never prints it.
    let code = desktop
        .library
        .create(&server, origin, &desktop.identity, None, now)
        .await?
        .credentials
        .recovery_code();
    phone
        .library
        .join(&server, origin, &phone.identity, &code, now)
        .await?;
    drop(code);

    sqlx::query("INSERT INTO books (title, author) VALUES ('Middlemarch', 'G. Eliot')")
        .execute(&mut desktop.library.connect().await?)
        .await?;
    desktop.sync(&server).await?;
    phone.sync(&server).await?;
    let initial = desktop.books().await?;
    assert_eq!(initial.len(), 1);
    assert_eq!(phone.books().await?, initial);
    println!("Both devices start with {initial:?}");

    // Edit different fields of the same book without syncing in between.
    sqlx::query("UPDATE books SET title = 'Middlemarch, A Study of Provincial Life'")
        .execute(&mut desktop.library.connect().await?)
        .await?;
    sqlx::query("UPDATE books SET author = 'George Eliot'")
        .execute(&mut phone.library.connect().await?)
        .await?;
    println!("Offline desktop {:?}", desktop.books().await?);
    println!("Offline phone   {:?}", phone.books().await?);

    // Reopen using the same directory. No second join or recovery code is needed.
    drop(phone);
    let phone = Device::open(phone_dir.path()).await?;
    desktop.sync(&server).await?;
    phone.sync(&server).await?;
    desktop.sync(&server).await?;
    let merged = desktop.books().await?;
    assert_eq!(
        merged,
        [(
            "Middlemarch, A Study of Provincial Life".to_owned(),
            "George Eliot".to_owned()
        )]
    );
    assert_eq!(phone.books().await?, merged);
    assert_eq!(server.devices(), 2);
    println!("Both devices now have {merged:?}");

    // The server accepts the phone's edit, but the reply never reaches it.
    sqlx::query("UPDATE books SET author = 'Eliot'")
        .execute(&mut phone.library.connect().await?)
        .await?;
    let before = server.log_len();
    server.reset_after(Endpoint::Append, 1);
    match phone.sync(&server).await {
        Err(SyncError::Client(ClientError::Transport(_))) => {}
        Err(other) => return Err(other.into()),
        Ok(()) => return Err("expected a lost append reply".into()),
    }
    assert!(server.log_len() > before);
    drop(phone);

    // An error does not tell the phone whether its write landed. The
    // desktop can already read it and make a newer edit to the same field.
    desktop.sync(&server).await?;
    let title = &merged[0].0;
    assert_eq!(desktop.books().await?, [(title.clone(), "Eliot".into())]);
    println!("The phone lost the reply, but the desktop received the author edit.");
    sqlx::query("UPDATE books SET author = 'Eliot, George'")
        .execute(&mut desktop.library.connect().await?)
        .await?;
    desktop.sync(&server).await?;

    // Retry sync from the saved state. Replaying the SQL UPDATE here
    // would create a fresh edit and could overwrite the desktop's change.
    let accepted = server.log_len();
    let appends = server.count(Endpoint::Append);
    let phone = Device::open(phone_dir.path()).await?;
    phone.sync(&server).await?;
    desktop.sync(&server).await?;
    let recovered = phone.books().await?;
    assert_eq!(recovered, [(title.clone(), "Eliot, George".into())]);
    assert_eq!(desktop.books().await?, recovered);
    assert_eq!(server.log_len(), accepted);
    assert_eq!(server.count(Endpoint::Append), appends);
    assert_eq!(server.devices(), 2);
    println!("After reopening and retrying, both devices have {recovered:?}");
    Ok(())
}

#[test]
fn offline_edits_and_a_lost_reply_survive_reopening() -> Result<(), BoxError> {
    main()
}
