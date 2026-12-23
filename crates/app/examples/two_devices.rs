//! Run with `cargo run --locked -p fongo-sync-app --example two_devices`.
//! Two independent SQLite databases talk directly to an in-memory test server.

use std::path::Path;

use fongo_sync_app::{
    BoxError, Config, CredentialStore, Due, Hooks, IdentityFile, IfDue, Library, Migrations,
    NewerSchema, Notice, Scheduler, SyncError, Synced, Told,
};
use fongo_sync_client::sqlite::{Collection, Registry};
use fongo_sync_client::{Credentials, Error as ClientError};
use fongo_sync_testkit::{Endpoint, TestServer};
use sqlx::query::Query;
use sqlx::sqlite::{SqliteArguments, SqliteConnectOptions, SqliteConnection};
use sqlx::{Connection, Sqlite};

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
        let known = *self as i64;
        if current > known {
            return Err(NewerSchema {
                found: current,
                known,
            }
            .into());
        }
        if current < 0 {
            return Err(format!("unsupported books schema version {current}").into());
        }
        Ok(current < known)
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
            sqlx::query("ALTER TABLE books ADD COLUMN cover BLOB")
                .execute(&mut *db)
                .await?;
            sqlx::query("PRAGMA user_version = 2").execute(db).await?;
        }
        Ok(())
    }
}

impl Hooks for Schema {
    async fn check_schema(&self, db: &mut SqliteConnection) -> Result<(), BoxError> {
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
            .field_reporting_conflicts("title")
            .field("author");
        if schema == Schema::V2 {
            books = books.field("isbn").file("cover");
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

    async fn edit<'q>(
        &self,
        query: Query<'q, Sqlite, SqliteArguments<'q>>,
    ) -> Result<(), BoxError> {
        // Direct app writes bypass sync hooks. Hold the write lock from
        // the schema check through the edit so a migration cannot intervene.
        let mut db = self.library.connect().await?;
        let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
        if self.library.hooks().pending(&mut tx).await? {
            return Err("reopen the database to finish migrating before editing".into());
        }
        query.execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn sync(&self, server: &TestServer) -> Result<(), SyncError> {
        self.library
            .sync_stored(server, &self.identity, || server.time(), &mut ())
            .await?;
        Ok(())
    }

    async fn scheduler(&self, dir: &Path, server: &TestServer) -> Result<Scheduler, BoxError> {
        let saved = self
            .identity
            .load()
            .await?
            .ok_or("missing device identity")?;
        let version = match self.library.hooks() {
            Schema::V1 => "1.0",
            Schema::V2 => "2.0",
        };
        // Only the example needs a controllable clock. Scheduler::new uses
        // system milliseconds, while testkit's clock counts seconds.
        let clock = server.clone();
        Ok(Scheduler::new(dir, saved.credentials.library_id(), version)
            .with_clock(move || (clock.time() * 1_000) as i64))
    }

    async fn check(
        &self,
        scheduler: &Scheduler,
        server: &TestServer,
    ) -> Result<IfDue<Synced>, SyncError> {
        self.library
            .sync_stored_if_due(scheduler, server, &self.identity, || server.time(), &mut ())
            .await
    }

    async fn unseen_conflicts(&self) -> Result<Vec<Notice>, BoxError> {
        const PAGE: usize = 20;
        let mut conflicts = Vec::new();
        let mut before = None;
        loop {
            let page = self.library.unseen_notices_page(before, PAGE).await?;
            let done = page.len() < PAGE;
            // Advance before filtering. Other notices, such as where the
            // disposable identity is stored, must stay unacknowledged.
            before = page.last().map(Notice::shown);
            conflicts.extend(
                page.into_iter()
                    .filter(|n| matches!(n.told, Told::Conflict { .. })),
            );
            if done {
                return Ok(conflicts);
            }
        }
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
    server.offer_files(true);
    let desktop = Device::open(desktop_dir.path(), Schema::V1).await?;
    let phone = Device::open(phone_dir.path(), Schema::V1).await?;
    pair(&desktop, &phone, &server).await?;

    desktop
        .edit(sqlx::query(
            "INSERT INTO books (title, author) VALUES ('Middlemarch', 'G. Eliot')",
        ))
        .await?;
    desktop.sync(&server).await?;
    phone.sync(&server).await?;
    let initial = desktop.books().await?;
    assert_eq!(initial.len(), 1);
    assert_eq!(phone.books().await?, initial);
    println!("Both devices start with {initial:?}");

    // Edit different fields of the same book without syncing in between.
    desktop
        .edit(sqlx::query(
            "UPDATE books SET title = 'Middlemarch, A Study of Provincial Life'",
        ))
        .await?;
    phone
        .edit(sqlx::query("UPDATE books SET author = 'George Eliot'"))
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
    phone
        .edit(sqlx::query("UPDATE books SET author = 'Eliot'"))
        .await?;
    let before = server.log_len();
    server.set_time(Some(server.time()));
    let scheduler = phone.scheduler(phone_dir.path(), &server).await?;
    server.reset_after(Endpoint::Append, 1);
    match phone.check(&scheduler, &server).await {
        Err(SyncError::Client(ClientError::Transport(_))) => {}
        Err(other) => return Err(other.into()),
        Ok(_) => return Err("expected a lost append reply".into()),
    }
    assert!(server.log_len() > before);
    let expected_retry = server.time() + scheduler.policy().backoff(1).as_secs();
    drop(scheduler);
    drop(phone);

    // An error does not tell the phone whether its write landed. The
    // desktop can already read it and make a newer edit to the same field.
    desktop.sync(&server).await?;
    let title = &merged[0].0;
    assert_eq!(desktop.books().await?, [(title.clone(), "Eliot".into())]);
    println!("The phone lost the reply, but the desktop received the author edit.");
    desktop
        .edit(sqlx::query("UPDATE books SET author = 'Eliot, George'"))
        .await?;
    desktop.sync(&server).await?;

    // Ten seconds of the original retry delay pass while the phone is closed.
    server.advance(10);
    // Retry sync from the saved state. Replaying the SQL UPDATE here
    // would create a fresh edit and could overwrite the desktop's change.
    let accepted = server.log_len();
    let appends = server.count(Endpoint::Append);
    let phone = Device::open(phone_dir.path(), Schema::V1).await?;
    let scheduler = phone.scheduler(phone_dir.path(), &server).await?;
    // A notification about the desktop edit cannot bypass the saved retry delay.
    scheduler.notified();
    let requests = server.requests();
    let IfDue::NotDue {
        why: Due::Retry,
        next_at: Some(retry_at),
    } = phone.check(&scheduler, &server).await?
    else {
        return Err("expected the retry deadline to survive reopening".into());
    };
    assert_eq!(server.requests(), requests);
    assert_eq!(u64::try_from(retry_at)?, expected_retry * 1_000);
    let wait = u64::try_from(retry_at)?.div_ceil(1_000) - server.time();
    assert!(wait > 0);
    println!("The reopened phone waits {wait}s before retrying despite a notification.");
    // A real background worker would ask the OS to wake it at retry_at.
    server.advance(wait);
    assert!(matches!(
        phone.check(&scheduler, &server).await?,
        IfDue::Ran(_)
    ));
    let requests = server.requests();
    assert!(matches!(
        phone.check(&scheduler, &server).await?,
        IfDue::NotDue { why: Due::Idle, .. }
    ));
    assert_eq!(server.requests(), requests);
    drop(scheduler);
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
    desktop
        .edit(sqlx::query("UPDATE books SET isbn = '9780141439549'"))
        .await?;
    desktop.sync(&server).await?;
    phone.sync(&server).await?;
    phone
        .edit(sqlx::query("UPDATE books SET author = 'George Eliot'"))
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

    #[cfg(unix)]
    let phone = share_cover(
        &desktop,
        desktop_dir.path(),
        phone,
        phone_dir.path(),
        &server,
    )
    .await?;

    desktop
        .edit(sqlx::query("UPDATE books SET title = 'Middlemarch'"))
        .await?;
    phone
        .edit(sqlx::query(
            "UPDATE books SET title = 'Middlemarch: A Study of Provincial Life'",
        ))
        .await?;
    conflicting_titles(&desktop, phone, phone_dir.path(), &server).await
}

/// Sync the reference separately from the bytes, then read the cover offline.
#[cfg(unix)]
async fn share_cover(
    desktop: &Device,
    desktop_dir: &Path,
    phone: Device,
    phone_dir: &Path,
    server: &TestServer,
) -> Result<Device, BoxError> {
    use fongo_sync_app::DirectoryStore;
    use fongo_sync_client::{FileReader, FileStore, protocol::FileRef};
    use std::io::Cursor;

    // First setup in fresh, private temporary directories.
    let source_dir = desktop_dir.join("attachments");
    let target_dir = phone_dir.join("attachments");
    std::fs::create_dir(&source_dir)?;
    std::fs::create_dir(&target_dir)?;
    let source = DirectoryStore::new(&source_dir).await?;
    let target = DirectoryStore::new(&target_dir).await?;
    let saved_id = target.ensure_id().await?;
    let bytes = br#"<svg xmlns="http://www.w3.org/2000/svg" width="160" height="240"><text x="10" y="50">Middlemarch</text></svg>"#;
    let (file, updated) = desktop
        .library
        .import_attachment(&source, Cursor::new(bytes), async |db, cover| {
            // The hook rejects newer schemas. A restored older one needs migration.
            if version(db).await? != Schema::V2 as i64 {
                return Err(sqlx::Error::Protocol("reopen before editing".into()));
            }
            let row = sqlx::query("UPDATE books SET cover = ?")
                .bind(cover.encode())
                .execute(db)
                .await?;
            Ok(row.rows_affected())
        })
        .await?;
    assert_eq!(updated, 1);
    desktop.sync(server).await?;
    phone.sync(server).await?;
    let read_cover = async |device: &Device| -> Result<FileRef, BoxError> {
        let encoded: Vec<u8> = sqlx::query_scalar("SELECT cover FROM books")
            .fetch_one(&mut device.library.connect().await?)
            .await?;
        Ok(FileRef::decode(&encoded)?)
    };
    assert_eq!(read_cover(&phone).await?, file);
    assert!(target.open(&file).await?.is_none());
    println!("The phone has the cover reference. Its bytes are still on the desktop.");

    let now = || server.time();
    let sender = desktop
        .identity
        .load()
        .await?
        .ok_or("missing desktop identity")?;
    let receiver = phone
        .identity
        .load()
        .await?
        .ok_or("missing phone identity")?;
    let sent = desktop
        .library
        .upload(server, &sender.credentials, &source, now, 1)
        .await?;
    assert_eq!(sent.done, 1);
    let received = phone
        .library
        .download(server, &receiver.credentials, &target, now, 1)
        .await?;
    assert_eq!(received.done, 1);
    drop((phone, target));

    // A real app persists saved_id in device-local settings outside the store.
    let requests = server.requests();
    let phone = Device::open(phone_dir, Schema::V2).await?;
    let target = DirectoryStore::reopen(&target_dir, saved_id).await?;
    let reference = read_cover(&phone).await?;
    let mut reader = target.open(&reference).await?.ok_or("missing cover")?;
    let mut copy = Vec::new();
    let mut buf = [0; 64];
    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        copy.extend_from_slice(&buf[..n]);
    }
    assert_eq!(copy, bytes);
    assert_eq!(server.requests(), requests);
    println!(
        "After reopening offline, the phone read all {} cover bytes.",
        copy.len()
    );
    Ok(phone)
}

/// The second device to sync discovers the concurrent edits on pull.
/// Its conflict notice must survive a lost reply to the subsequent append.
async fn conflicting_titles(
    desktop: &Device,
    phone: Device,
    phone_dir: &Path,
    server: &TestServer,
) -> Result<(), BoxError> {
    let desktop_title = desktop.books().await?.remove(0).0;
    let phone_title = phone.books().await?.remove(0).0;
    assert_ne!(desktop_title, phone_title);
    desktop.sync(server).await?;
    let before = server.log_len();
    server.reset_after(Endpoint::Append, 1);
    assert!(matches!(
        phone.sync(server).await,
        Err(SyncError::Client(ClientError::Transport(_)))
    ));
    assert!(server.log_len() > before);
    let appends = server.count(Endpoint::Append);
    drop(phone);

    // Show the saved conflict offline. The notice describes the winner
    // from the phone's point of view, regardless of the order of edits.
    let requests = server.requests();
    let phone = Device::open(phone_dir, Schema::V2).await?;
    let notices = phone.unseen_conflicts().await?;
    let [notice] = notices.as_slice() else {
        return Err(format!("expected one title conflict, got {notices:?}").into());
    };
    let Told::Conflict {
        collection,
        field,
        remote_won,
        ..
    } = &notice.told
    else {
        return Err("expected a field conflict".into());
    };
    assert_eq!((collection.as_str(), field.as_str()), ("books", "title"));
    assert!(!notice.seen);
    let winner = if *remote_won {
        desktop_title
    } else {
        phone_title
    };
    // No local writes since sync. Resolve the entity and read the book
    // in one snapshot, even if the original local ID has been reused.
    let mut db = phone.library.connect().await?;
    let mut tx = db.begin().await?;
    let gid = notice
        .conflict_gid(&mut tx)
        .await?
        .ok_or("missing conflict identity")?;
    let key = phone
        .library
        .replica()
        .key_for_gid(&mut tx, collection, gid)
        .await?
        .ok_or("the book no longer has a local row")?;
    let title: String =
        sqlx::query_scalar("SELECT title FROM books WHERE id = json_extract(?1, '$[0]')")
            .bind(key)
            .fetch_one(&mut *tx)
            .await?;
    tx.commit().await?;
    db.close().await?;
    assert_eq!(title, winner);
    println!("Both devices edited the title. Sync kept {winner:?}.");
    phone.library.mark_seen_if_unchanged(&notices).await?;
    assert_eq!(server.requests(), requests);

    // Retrying acknowledges the accepted edit without telling the user twice.
    phone.sync(server).await?;
    desktop.sync(server).await?;
    drop(phone);
    let phone = Device::open(phone_dir, Schema::V2).await?;
    phone.sync(server).await?;
    for device in [desktop, &phone] {
        assert_eq!(
            device.books().await?,
            [(winner.clone(), "George Eliot".into())]
        );
    }
    let mut expected = notices;
    expected[0].seen = true;
    assert!(phone.unseen_conflicts().await?.is_empty());
    let mut history = phone.library.notices().await?;
    history.retain(|n| matches!(n.told, Told::Conflict { .. }));
    assert_eq!(history, expected);
    assert!(
        !desktop
            .library
            .notices()
            .await?
            .iter()
            .any(|n| matches!(n.told, Told::Conflict { .. }))
    );
    assert_eq!(server.count(Endpoint::Append), appends);
    println!("Both devices agree after retry. The phone kept the conflict marked as seen.");
    Ok(())
}

#[test]
fn offline_edits_and_a_lost_reply_survive_reopening() -> Result<(), BoxError> {
    main()
}

/// The device that uploads second need not have made the later edit.
#[tokio::test]
async fn the_phone_collects_its_title_first_but_uploads_second() -> Result<(), BoxError> {
    let desktop_dir = tempfile::tempdir()?;
    let phone_dir = tempfile::tempdir()?;
    let server = TestServer::new();
    let desktop = Device::open(desktop_dir.path(), Schema::V2).await?;
    let phone = Device::open(phone_dir.path(), Schema::V2).await?;
    pair(&desktop, &phone, &server).await?;
    desktop
        .edit(sqlx::query(
            "INSERT INTO books (title, author) VALUES ('Draft', 'George Eliot')",
        ))
        .await?;
    desktop.sync(&server).await?;
    phone.sync(&server).await?;

    phone
        .edit(sqlx::query("UPDATE books SET title = 'Phone title'"))
        .await?;
    phone.library.settle().await?;
    desktop
        .edit(sqlx::query("UPDATE books SET title = 'Desktop title'"))
        .await?;
    conflicting_titles(&desktop, phone, phone_dir.path(), &server).await
}

#[tokio::test]
async fn an_older_build_refuses_an_upgraded_database() -> Result<(), BoxError> {
    let dir = tempfile::tempdir()?;
    let current = Device::open(dir.path(), Schema::V2).await?;
    current
        .edit(sqlx::query("INSERT INTO books (isbn) VALUES ('sample')"))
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
    desktop
        .edit(
            sqlx::query("INSERT INTO books (title, author, isbn) VALUES (?, ?, ?)")
                .bind("Middlemarch")
                .bind("G. Eliot")
                .bind("9780141439549"),
        )
        .await?;
    desktop.sync(&server).await?;
    phone.sync(&server).await?;

    // The older phone knows the ISBN only through its sync state.
    phone
        .edit(sqlx::query("UPDATE books SET author = 'Eliot'"))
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
    desktop
        .edit(sqlx::query("UPDATE books SET author = 'George Eliot'"))
        .await?;
    desktop.sync(&server).await?;

    // Close with a new edit that has never been collected. Migration must
    // preserve it separately from the accepted edit still awaiting a reply.
    let requests = server.requests();
    let prior = server.changes(keys);
    phone
        .edit(sqlx::query(
            "UPDATE books SET title = 'Middlemarch, A Study of Provincial Life'",
        ))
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
    let stale = desktop.edit(sqlx::query("DELETE FROM books")).await;
    assert_eq!(
        stale.unwrap_err().downcast_ref::<NewerSchema>(),
        Some(&NewerSchema { found: 3, known: 2 })
    );
    assert_eq!(
        desktop.books().await?,
        [("Romola".into(), "George Eliot".into())]
    );
    assert!(matches!(
        desktop.library.settle().await,
        Err(fongo_sync_app::Problem::Hook(_))
    ));
    let scan = desktop
        .library
        .rescan(credentials.library_id(), || server.time(), None)
        .await;
    let purge = desktop
        .library
        .purge(credentials.library_id(), u64::MAX, || server.time())
        .await;
    for result in [desktop.sync(&server).await, scan.map(drop), purge.map(drop)] {
        assert!(
            matches!(&result, Err(SyncError::Prepare(fongo_sync_app::Problem::Hook(e)))
                if e.downcast_ref::<NewerSchema>() == Some(&NewerSchema { found: 3, known: 2 })),
            "{result:?}"
        );
    }
    #[cfg(unix)]
    {
        let dir = tempfile::tempdir()?;
        let store = fongo_sync_app::DirectoryStore::new(dir.path()).await?;
        let file = store.import(std::io::empty()).await?;
        let now = || server.time();
        let library = &desktop.library;
        let id = credentials.library_id();
        for error in [
            library
                .upload(&server, &credentials, &store, now, 1)
                .await
                .unwrap_err(),
            library
                .download(&server, &credentials, &store, now, 1)
                .await
                .unwrap_err(),
            library
                .fetch(&server, &credentials, &store, now, file)
                .await
                .unwrap_err(),
            library
                .may_drop(&server, &credentials, now, &[file.hash])
                .await
                .unwrap_err(),
            library
                .evict(&server, &credentials, &store, now, file)
                .await
                .unwrap_err(),
            #[cfg(not(any(target_os = "espidf", target_os = "horizon", target_os = "redox")))]
            library.cleanup_downloads(id, &store).await.unwrap_err(),
        ] {
            assert!(
                matches!(&error, SyncError::Prepare(fongo_sync_app::Problem::Hook(e))
                if e.downcast_ref::<NewerSchema>() == Some(&NewerSchema { found: 3, known: 2 })),
                "{error:?}"
            );
        }
        assert!(
            matches!(library.recover_downloads(id, &store, now, None, 1).await,
            Err(ClientError::Application(e)) if matches!(e.downcast_ref::<SyncError>(), Some(SyncError::Prepare(fongo_sync_app::Problem::Hook(_)))))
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

#[tokio::test]
async fn an_older_open_app_cannot_overwrite_an_edit_after_upgrade() -> Result<(), BoxError> {
    let dir = tempfile::tempdir()?;
    let old = Device::open(dir.path(), Schema::V1).await?;
    old.edit(
        sqlx::query("INSERT INTO books (title, author) VALUES (?, ?)")
            .bind("Romola")
            .bind("G. Eliot"),
    )
    .await?;

    // A second instance migrates the same file while the first is still open.
    let current = Device::open(dir.path(), Schema::V2).await?;
    current
        .edit(sqlx::query("UPDATE books SET author = ?").bind("George Eliot"))
        .await?;
    #[cfg(unix)]
    {
        let files = tempfile::tempdir()?;
        let store = fongo_sync_app::DirectoryStore::new(files.path()).await?;
        let stale = old
            .library
            .import_attachment::<()>(&store, std::io::empty(), async |_, _| {
                panic!("a stale app must not run the save callback")
            })
            .await;
        assert!(
            matches!(stale, Err(SyncError::Prepare(fongo_sync_app::Problem::Hook(e)))
            if e.downcast_ref::<NewerSchema>() == Some(&NewerSchema { found: 2, known: 1 }))
        );
    }
    let stale = old
        .edit(sqlx::query("UPDATE books SET author = ?").bind("Eliot"))
        .await;
    assert_eq!(
        current.books().await?,
        [("Romola".into(), "George Eliot".into())]
    );
    assert_eq!(
        stale.unwrap_err().downcast_ref::<NewerSchema>(),
        Some(&NewerSchema { found: 2, known: 1 })
    );
    Ok(())
}

#[tokio::test]
async fn a_restored_older_database_requires_reopening_before_edits() -> Result<(), BoxError> {
    let dir = tempfile::tempdir()?;
    let current = Device::open(dir.path(), Schema::V2).await?;
    let mut db = current.library.connect().await?;
    // Restore the version one schema while the version two app is idle.
    sqlx::raw_sql("ALTER TABLE books DROP COLUMN cover; ALTER TABLE books DROP COLUMN isbn; PRAGMA user_version = 1;")
        .execute(&mut db)
        .await?;
    db.close().await?;
    let insert =
        || sqlx::query("INSERT INTO books (title, author) VALUES ('Romola', 'George Eliot')");
    assert!(current.edit(insert()).await.is_err());
    assert!(current.books().await?.is_empty());
    drop(current);
    let reopened = Device::open(dir.path(), Schema::V2).await?;
    reopened.edit(insert()).await?;
    assert_eq!(
        reopened.books().await?,
        [("Romola".into(), "George Eliot".into())]
    );
    Ok(())
}

#[tokio::test]
async fn a_schema_upgrade_stops_automatic_sync_until_the_app_updates() -> Result<(), BoxError> {
    use fongo_sync_app::{Status, Stop};

    let desktop_dir = tempfile::tempdir()?;
    let phone_dir = tempfile::tempdir()?;
    let server = TestServer::new();
    let desktop = Device::open(desktop_dir.path(), Schema::V2).await?;
    let phone = Device::open(phone_dir.path(), Schema::V2).await?;
    let id = pair(&desktop, &phone, &server).await?.library_id();
    let mut db = phone.library.connect().await?;
    sqlx::query("PRAGMA user_version = 3")
        .execute(&mut db)
        .await?;
    let replica = phone.library.replica();
    let scheduler = |version| Scheduler::new(phone_dir.path(), id, version);
    let old = scheduler("2.0");
    let requests = server.requests();
    let result = phone.check(&old, &server).await;
    assert!(matches!(
        result,
        Err(SyncError::Prepare(fongo_sync_app::Problem::Hook(_)))
    ));
    assert_eq!(server.requests(), requests);
    assert_eq!(
        old.health().borrow().status,
        Status::Stopped(Stop::NeedsUpdate)
    );
    drop(old);

    let same = scheduler("2.0")
        .schedule(&mut db, replica)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (same.why, same.next_at, same.backoff),
        (Some(Due::Stopped), None, None)
    );
    let updated = scheduler("3.0")
        .schedule(&mut db, replica)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(updated.why, Some(Due::Open));
    Ok(())
}
