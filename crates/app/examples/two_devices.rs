//! Run with `cargo run --locked -p fongo-sync-app --example two_devices`.
//! Two independent SQLite databases talk directly to an in-memory test server.

use std::path::Path;

use fongo_sync_app::{BoxError, Config, Hooks, IdentityFile, Library, Migrations, SyncError};
use fongo_sync_client::sqlite::{Collection, Registry};
use fongo_sync_client::{Credentials, Error as ClientError};
use fongo_sync_testkit::{Endpoint, TestServer};
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};

#[derive(Clone, Copy, PartialEq)]
enum Schema {
    V1 = 1,
    V2 = 2,
}

async fn version(db: &mut SqliteConnection) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(db)
        .await
}

impl Migrations for Schema {
    async fn pending(&self, db: &mut SqliteConnection) -> Result<bool, BoxError> {
        let current = version(db).await?;
        if !(0..=*self as i64).contains(&current) {
            return Err(format!("unsupported books schema version {current}").into());
        }
        Ok(current < *self as i64)
    }

    async fn run(&self, db: &mut SqliteConnection) -> Result<(), BoxError> {
        // Library::open runs all pending steps in a single transaction.
        if version(db).await? == 0 {
            sqlx::query("CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, author TEXT)")
                .execute(&mut *db)
                .await?;
            sqlx::query("PRAGMA user_version = 1")
                .execute(&mut *db)
                .await?;
        }
        if *self == Schema::V2 {
            sqlx::query("ALTER TABLE books ADD COLUMN isbn TEXT")
                .execute(&mut *db)
                .await?;
            sqlx::query("PRAGMA user_version = 2").execute(db).await?;
        }
        Ok(())
    }
}

impl Hooks for Schema {
    async fn before(&self, db: &mut SqliteConnection) -> Result<(), BoxError> {
        // Recheck under the write lock in case another process upgraded
        // after open. An older schema is expected during pre-migration collection.
        self.pending(db).await.map(drop)
    }
}

struct Device {
    library: Library<Schema>,
    identity: IdentityFile,
}

impl Device {
    async fn open(dir: &Path, schema: Schema) -> Result<Self, BoxError> {
        let db = SqliteConnectOptions::new()
            .filename(dir.join("books.db"))
            .create_if_missing(true);
        // SQLite assigns local IDs. Sync gives each book a cross-device identity.
        let mut books = Collection::minted("books", "books", "id")
            .field("title")
            .field("author");
        if schema == Schema::V2 {
            books = books.field("isbn");
        }
        let mut config = Config::new(db, Registry::new(vec![books])?);
        config.state_dir = Some(dir.to_owned());
        let opened = Library::open(config, schema, &schema).await?;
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

async fn pair(
    desktop: &Device,
    phone: &Device,
    server: &TestServer,
) -> Result<Credentials, BoxError> {
    let origin = "https://sync.example.invalid";
    let now = || server.time();
    // Pass the recovery code privately. The example never prints it.
    let created = desktop
        .library
        .create(server, origin, &desktop.identity, None, now)
        .await?;
    let code = created.credentials.recovery_code();
    phone
        .library
        .join(server, origin, &phone.identity, &code, now)
        .await?;
    Ok(created.credentials)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), BoxError> {
    // Each directory holds a database, a sync lock and a disposable identity.
    let desktop_dir = tempfile::tempdir()?;
    let phone_dir = tempfile::tempdir()?;
    let server = TestServer::new();
    let desktop = Device::open(desktop_dir.path(), Schema::V1).await?;
    let phone = Device::open(phone_dir.path(), Schema::V1).await?;
    pair(&desktop, &phone, &server).await?;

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
    let phone = Device::open(phone_dir.path(), Schema::V1).await?;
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
    let phone = Device::open(phone_dir.path(), Schema::V1).await?;
    phone.sync(&server).await?;
    desktop.sync(&server).await?;
    let recovered = phone.books().await?;
    assert_eq!(recovered, [(title.clone(), "Eliot, George".into())]);
    assert_eq!(desktop.books().await?, recovered);
    assert_eq!(server.log_len(), accepted);
    assert_eq!(server.count(Endpoint::Append), appends);
    assert_eq!(server.devices(), 2);
    println!("After reopening and retrying, both devices have {recovered:?}");

    // Upgrade only the desktop. The older phone stores the incoming
    // ISBN in sync state until its registry declares the column.
    drop(desktop);
    let desktop = Device::open(desktop_dir.path(), Schema::V2).await?;
    sqlx::query("UPDATE books SET isbn = '9780141439549'")
        .execute(&mut desktop.library.connect().await?)
        .await?;
    desktop.sync(&server).await?;
    phone.sync(&server).await?;
    sqlx::query("UPDATE books SET author = 'George Eliot'")
        .execute(&mut phone.library.connect().await?)
        .await?;
    phone.sync(&server).await?;
    desktop.sync(&server).await?;
    drop(phone);

    // No network access is needed to reveal the previously received ISBN.
    let requests = server.requests();
    let phone = Device::open(phone_dir.path(), Schema::V2).await?;
    phone.library.settle().await?;
    for device in [&desktop, &phone] {
        let isbn: String = sqlx::query_scalar("SELECT isbn FROM books")
            .fetch_one(&mut device.library.connect().await?)
            .await?;
        assert_eq!(isbn, "9780141439549");
        assert_eq!(device.books().await?, merged);
    }
    assert_eq!(server.requests(), requests);
    let appends = server.count(Endpoint::Append);
    phone.sync(&server).await?;
    assert_eq!(server.count(Endpoint::Append), appends);
    println!("Both devices kept the ISBN and the older phone's author edit.");
    Ok(())
}

#[test]
fn offline_edits_and_a_lost_reply_survive_reopening() -> Result<(), BoxError> {
    main()
}

#[tokio::test]
async fn an_older_build_refuses_an_upgraded_database() -> Result<(), BoxError> {
    let dir = tempfile::tempdir()?;
    let current = Device::open(dir.path(), Schema::V2).await?;
    sqlx::query("INSERT INTO books (isbn) VALUES ('sample')")
        .execute(&mut current.library.connect().await?)
        .await?;
    drop(current);
    let Err(error) = Device::open(dir.path(), Schema::V1).await else {
        panic!("version one opened a version two database");
    };
    assert!(matches!(
        error.downcast_ref::<fongo_sync_app::OpenError>(),
        Some(fongo_sync_app::OpenError::Migrations(_))
    ));
    let reopened = Device::open(dir.path(), Schema::V2).await?;
    let mut db = reopened.library.connect().await?;
    assert_eq!(version(&mut db).await?, 2);
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT isbn FROM books")
            .fetch_one(&mut db)
            .await?,
        "sample"
    );
    Ok(())
}

#[tokio::test]
async fn upgrade_between_a_lost_reply_and_retry_keeps_only_the_new_edit_pending()
-> Result<(), BoxError> {
    let desktop_dir = tempfile::tempdir()?;
    let phone_dir = tempfile::tempdir()?;
    let server = TestServer::new();
    let desktop = Device::open(desktop_dir.path(), Schema::V2).await?;
    let phone = Device::open(phone_dir.path(), Schema::V1).await?;
    let credentials = pair(&desktop, &phone, &server).await?;
    let keys = credentials.library();
    sqlx::query("INSERT INTO books (title, author, isbn) VALUES ('Middlemarch', 'G. Eliot', '9780141439549')")
        .execute(&mut desktop.library.connect().await?)
        .await?;
    desktop.sync(&server).await?;
    phone.sync(&server).await?;

    // The older phone knows the ISBN only through its sync state.
    sqlx::query("UPDATE books SET author = 'Eliot'")
        .execute(&mut phone.library.connect().await?)
        .await?;
    server.reset_after(Endpoint::Append, 1);
    assert!(matches!(
        phone.sync(&server).await,
        Err(SyncError::Client(ClientError::Transport(_)))
    ));
    desktop.sync(&server).await?;
    assert_eq!(
        desktop.books().await?,
        [("Middlemarch".into(), "Eliot".into())]
    );
    sqlx::query("UPDATE books SET author = 'George Eliot'")
        .execute(&mut desktop.library.connect().await?)
        .await?;
    desktop.sync(&server).await?;

    // Close with a new edit that has never been collected. Migration must
    // preserve it separately from the accepted edit still awaiting a reply.
    let requests = server.requests();
    let prior = server.changes(keys);
    sqlx::query("UPDATE books SET title = 'Middlemarch, A Study of Provincial Life'")
        .execute(&mut phone.library.connect().await?)
        .await?;
    drop(phone);
    let phone = Device::open(phone_dir.path(), Schema::V2).await?;
    phone.library.settle().await?;
    let book = async |device: &Device| {
        sqlx::query_as::<_, (String, String, String)>("SELECT title, author, isbn FROM books")
            .fetch_all(&mut device.library.connect().await?)
            .await
    };
    let title = "Middlemarch, A Study of Provincial Life";
    assert_eq!(
        book(&phone).await?,
        [(title.into(), "Eliot".into(), "9780141439549".into())]
    );
    assert_eq!(server.requests(), requests);

    let appends = server.count(Endpoint::Append);
    phone.sync(&server).await?;
    desktop.sync(&server).await?;
    phone.sync(&server).await?;
    for device in [&phone, &desktop] {
        assert_eq!(
            book(device).await?,
            [(title.into(), "George Eliot".into(), "9780141439549".into())]
        );
    }
    assert_eq!(server.count(Endpoint::Append), appends + 1);
    let log = server.changes(keys);
    let [edit] = &log[prior.len()..] else {
        panic!("expected only the pending title edit");
    };
    assert_eq!(edit.field, "title");
    assert_eq!(
        edit.gid,
        prior.iter().find(|c| c.field == "title").unwrap().gid
    );
    Ok(())
}

#[tokio::test]
async fn an_open_device_stops_before_syncing_a_newer_app_schema() -> Result<(), BoxError> {
    let desktop_dir = tempfile::tempdir()?;
    let phone_dir = tempfile::tempdir()?;
    let server = TestServer::new();
    let desktop = Device::open(desktop_dir.path(), Schema::V2).await?;
    let phone = Device::open(phone_dir.path(), Schema::V2).await?;
    let credentials = pair(&desktop, &phone, &server).await?;
    desktop.sync(&server).await?;

    // A newer app changes a local table without adding any synced fields.
    // The registry alone cannot detect the upgrade.
    let mut db = desktop.library.connect().await?;
    sqlx::raw_sql(
        "BEGIN IMMEDIATE;
         CREATE TABLE reading_progress (book_id INTEGER PRIMARY KEY, page INTEGER);
         PRAGMA user_version = 3;
         COMMIT;",
    )
    .execute(&mut db)
    .await?;
    sqlx::query("INSERT INTO books (title, author) VALUES ('Romola', 'George Eliot')")
        .execute(&mut db)
        .await?;
    let requests = server.requests();
    assert!(matches!(
        desktop.library.settle().await,
        Err(fongo_sync_app::Problem::Hook(_))
    ));
    let scan = desktop
        .library
        .rescan(credentials.library_id(), || server.time(), None)
        .await;
    for result in [desktop.sync(&server).await, scan.map(drop)] {
        assert!(
            matches!(&result, Err(SyncError::Prepare(fongo_sync_app::Problem::Hook(e)))
                if e.to_string() == "unsupported books schema version 3"),
            "{result:?}"
        );
    }
    assert_eq!(server.requests(), requests);
    assert_eq!(
        desktop
            .library
            .replica()
            .uncollected_rows(&mut db, 10)
            .await?,
        1
    );
    Ok(())
}
