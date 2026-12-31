//! The README's Rust code outside "Use it in your app", each block in the smallest function that
//! compiles it, run by two devices against a test server in memory. The section itself is
//! examples/readme.rs. A block of the README that is in neither file fails the test here, so an
//! example there cannot fall behind the crates' interface.

#![cfg(unix)]

use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use fongo_sync_app::{
    BoxError, Config, DirectoryId, DirectoryStore, IdentityFile, IfDue, Library, Scheduler, Synced,
};
use fongo_sync_client::protocol::{ContentHash, FileRef, LibraryId};
use fongo_sync_client::sqlite::{Collected, Collection, Fetch, Registry};
use fongo_sync_client::{Apply, Credentials, FileStatus, FileStore, TransferReport};
use fongo_sync_testkit::TestServer;
use sqlx::ConnectOptions;
use sqlx::sqlite::SqliteConnectOptions;

async fn check_capture(library: &Library) -> Result<(), BoxError> {
    let mut conn = library.connect().await?;
    let capture = library.replica().replace_capture(&mut conn).await?;
    if !capture.stale_collections.is_empty() {
        eprintln!(
            "Reinstall capture before writing to {:?}",
            capture.stale_collections
        );
    }
    if !capture.recursive_triggers && !capture.unsupported_indexes.is_empty() {
        eprintln!(
            "REPLACE can miss deletions through {:?}",
            capture.unsupported_indexes
        );
    }
    assert!(capture.stale_collections.is_empty());
    assert!(capture.unsupported_indexes.is_empty());
    Ok(())
}

async fn replace_rows(
    library: &Library,
    library_id: LibraryId,
    scheduler: Scheduler,
    year: i64,
    book_id: i64,
) -> Result<Collected, BoxError> {
    let report = library
        .edit_with_replacements(library_id, now, Some(&scheduler), async |db| {
            sqlx::query("UPDATE OR REPLACE books SET year = ? WHERE id = ?")
                .bind(year)
                .bind(book_id)
                .execute(db)
                .await?;
            Ok(())
        })
        .await?;
    Ok(report)
}

async fn sync_in_a_callback(
    library: &Library,
    scheduler: &Scheduler,
    server: TestServer,
    store: IdentityFile,
    mut apply: impl Apply,
) -> Result<IfDue<Synced>, BoxError> {
    let mut conn = library.connect().await?;
    let result = scheduler
        .sync_if_due_with_run(&mut conn, library.replica(), async |_, run| {
            library
                .sync_stored_with_switch(&server, &store, now, &mut apply, |id| run.switched_to(id))
                .await
        })
        .await;
    Ok(result?)
}

async fn sync_in_the_background(
    library: &Library,
    scheduler: Scheduler,
    server: TestServer,
    store: IdentityFile,
    mut apply: impl Apply,
) -> Result<IfDue<Synced>, BoxError> {
    let background = library.with_round_limit(1);
    let outcome = background
        .sync_stored_if_due(&scheduler, &server, &store, now, &mut apply)
        .await?;
    Ok(outcome)
}

async fn import_a_cover(
    library: &Library,
    attachment_dir: &Path,
    cover_bytes: Vec<u8>,
) -> Result<(DirectoryId, FileRef, i64), BoxError> {
    use fongo_sync_app::DirectoryStore;
    use fongo_sync_client::FileStore;

    // First setup on a known volume. Save id in device-local settings.
    let store = DirectoryStore::new(&attachment_dir).await?;
    let id = store.ensure_id().await?;
    let (file, book_id) = library
        .import_attachment(
            &store,
            std::io::Cursor::new(cover_bytes),
            async |conn, cover| {
                let row = sqlx::query("INSERT INTO books (title, cover) VALUES (?, ?)")
                    .bind("Romola")
                    .bind(cover.encode())
                    .execute(conn)
                    .await?;
                Ok(row.last_insert_rowid())
            },
        )
        .await?;
    let reader = store.open(&file).await?;
    assert!(reader.is_some());
    Ok((id, file, book_id))
}

async fn queue_what_is_missing(
    library: &Library,
    library_id: LibraryId,
    store: &DirectoryStore,
) -> Result<(), BoxError> {
    let checked = store.clone().with_verification();
    let mut cursor = None;
    loop {
        let (added, next) = library
            .queue_missing_downloads(library_id, &checked, now, cursor.as_ref(), 64)
            .await?;
        println!("Queued {added} more downloads");
        cursor = next;
        if cursor.is_none() {
            break;
        }
    }
    Ok(())
}

async fn reopen(attachment_dir: &Path, saved_id: DirectoryId) -> Result<DirectoryStore, BoxError> {
    let store = DirectoryStore::reopen(&attachment_dir, saved_id).await?;
    Ok(store)
}

async fn transfer(
    library: &Library,
    transport: TestServer,
    credentials: Credentials,
    store: DirectoryStore,
    file: FileRef,
) -> Result<(TransferReport, TransferReport, FileStatus), BoxError> {
    let sent = library
        .upload(&transport, &credentials, &store, &now, 8)
        .await?;
    let received = library
        .download(&transport, &credentials, &store, &now, 8)
        .await?;
    // When the reader selects an attachment, request it ahead of the queue.
    let status = library
        .fetch(&transport, &credentials, &store, &now, file)
        .await?;
    Ok((sent, received, status))
}

async fn ask_what_can_go(
    library: &Library,
    transport: TestServer,
    credentials: Credentials,
    file: FileRef,
) -> Result<(Vec<ContentHash>, Vec<bool>), BoxError> {
    let pending = library.queued_uploads(credentials.library_id()).await?;
    let allowed = library
        .may_drop(&transport, &credentials, &now, &[file.hash])
        .await?;
    Ok((pending, allowed))
}

/// The last upload it read.
async fn page_uploads(
    library: &Library,
    credentials: &Credentials,
) -> Result<Option<ContentHash>, BoxError> {
    let mut after = None;
    loop {
        let page = library
            .queued_uploads_page(credentials.library_id(), after, 100)
            .await?;
        let Some(&last) = page.last() else { break };
        // Display or process this page before reading the next one.
        after = Some(last);
    }
    Ok(after)
}

async fn remove_a_copy(
    library: &Library,
    transport: TestServer,
    credentials: Credentials,
    store: DirectoryStore,
    file: FileRef,
) -> Result<bool, BoxError> {
    let removed = library
        .evict(&transport, &credentials, &store, &now, file)
        .await?;
    Ok(removed)
}

/// The last download it tried.
async fn recover(
    library: &Library,
    library_id: LibraryId,
    store: DirectoryStore,
) -> Result<Option<FileRef>, BoxError> {
    let mut after = None;
    loop {
        let page = library
            .recover_downloads(library_id, &store, &now, after, 8)
            .await?;
        let Some(&(last, _)) = page.last() else { break };
        after = Some(last);
    }
    Ok(after)
}

/// The last download it read.
async fn page_downloads(
    library: &Library,
    library_id: LibraryId,
) -> Result<Option<FileRef>, BoxError> {
    let mut after = None;
    loop {
        let page = library
            .queued_downloads_page(library_id, after, 100)
            .await?;
        let Some(&(last, _)) = page.last() else { break };
        // Each pair holds a file reference and its FileStatus::ToDownload.
        after = Some(last);
    }
    Ok(after)
}

/// Unix seconds, as the client's calls take them.
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

const SERVER: &str = "https://sync.example";

/// A library in `dir` whose application has made its table.
async fn open(dir: &Path) -> Result<Library, BoxError> {
    let database = SqliteConnectOptions::new()
        .filename(dir.join("books.db"))
        .create_if_missing(true);
    sqlx::query(
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, year INTEGER, cover, scan)",
    )
    .execute(&mut database.connect().await?)
    .await?;
    let books = Collection::minted("books", "books", "id")
        .field("title")
        .field("year")
        .file("cover")
        .file_fetched("scan", Fetch::OnDemand);
    let mut config = Config::new(database, Registry::new(vec![books])?);
    config.state_dir = Some(dir.to_owned());
    let opened = Library::open(config, (), &()).await?;
    match opened.problem {
        Some(problem) => Err(problem.into()),
        None => Ok(opened.library),
    }
}

/// An empty directory for the files of the library kept in `dir`.
fn attachments(dir: &Path) -> Result<PathBuf, BoxError> {
    let attachments = dir.join("attachments");
    std::fs::create_dir(&attachments)?;
    Ok(attachments)
}

async fn scheduler(dir: &Path, library_id: LibraryId) -> Scheduler {
    let scheduler = Scheduler::new(dir, library_id, "test");
    scheduler.anew(library_id).await;
    scheduler
}

#[tokio::test]
async fn the_code_the_readme_shows_does_what_the_text_around_it_says() -> Result<(), BoxError> {
    let server = TestServer::new();
    server.offer_files(true);

    let desktop_dir = tempfile::tempdir()?;
    let desktop = open(desktop_dir.path()).await?;
    let desktop_files = attachments(desktop_dir.path())?;
    let (saved_id, file, book_id) =
        import_a_cover(&desktop, &desktop_files, b"a cover".to_vec()).await?;
    let identity = IdentityFile::new(desktop_dir.path());
    let made = desktop
        .create(&server, SERVER, &identity, None, now)
        .await?;
    let credentials = made.credentials;
    let library_id = credentials.library_id();
    let schedule = scheduler(desktop_dir.path(), library_id).await;
    let outcome = sync_in_the_background(
        &desktop,
        schedule,
        server.clone(),
        IdentityFile::new(desktop_dir.path()),
        (),
    )
    .await?;
    assert!(matches!(outcome, IfDue::Ran(_)));

    let store = reopen(&desktop_files, saved_id).await?;
    assert!(store.open(&file).await?.is_some());
    assert_eq!(page_uploads(&desktop, &credentials).await?, Some(file.hash));
    // Only a file whose field is fetched on demand may go: a cover would be fetched again.
    let bytes = std::io::Cursor::new(b"a scan");
    let (scan, _) = desktop
        .import_attachment(&store, bytes, async |conn, scan| {
            sqlx::query("UPDATE books SET scan = ? WHERE id = ?")
                .bind(scan.encode())
                .bind(book_id)
                .execute(conn)
                .await
        })
        .await?;
    desktop
        .sync_stored(&server, &identity, now, &mut ())
        .await?;
    let (pending, allowed) =
        ask_what_can_go(&desktop, server.clone(), credentials.clone(), scan).await?;
    assert!(pending.contains(&scan.hash));
    assert_eq!(allowed, [false]);
    let (sent, _, status) = transfer(
        &desktop,
        server.clone(),
        credentials.clone(),
        store.clone(),
        file,
    )
    .await?;
    assert_eq!((sent.done, status), (2, FileStatus::Idle));
    let (pending, allowed) =
        ask_what_can_go(&desktop, server.clone(), credentials.clone(), scan).await?;
    assert_eq!((pending, allowed), (vec![], vec![true]));
    assert!(
        remove_a_copy(
            &desktop,
            server.clone(),
            credentials.clone(),
            store.clone(),
            scan
        )
        .await?
    );
    assert!(store.open(&scan).await?.is_none());

    check_capture(&desktop).await?;
    let schedule = Scheduler::new(desktop_dir.path(), library_id, "test");
    replace_rows(&desktop, library_id, schedule, 1863, book_id).await?;
    let year: i64 = sqlx::query_scalar("SELECT year FROM books WHERE id = ?")
        .bind(book_id)
        .fetch_one(&mut desktop.connect().await?)
        .await?;
    assert_eq!(year, 1863);

    let phone_dir = tempfile::tempdir()?;
    let phone = open(phone_dir.path()).await?;
    let store = DirectoryStore::new(attachments(phone_dir.path())?).await?;
    let identity = IdentityFile::new(phone_dir.path());
    let code = credentials.recovery_code();
    let made = phone.join(&server, SERVER, &identity, &code, now).await?;
    let credentials = made.credentials;
    let schedule = scheduler(phone_dir.path(), library_id).await;
    let result = sync_in_a_callback(&phone, &schedule, server.clone(), identity, ()).await?;
    assert!(matches!(result, IfDue::Ran(_)));
    assert_eq!(page_downloads(&phone, library_id).await?, Some(file));
    let (_, received, status) = transfer(
        &phone,
        server.clone(),
        credentials.clone(),
        store.clone(),
        file,
    )
    .await?;
    assert_eq!((received.done, status), (1, FileStatus::Idle));

    assert!(store.open(&file).await?.is_some());
    assert_eq!(page_downloads(&phone, library_id).await?, None);

    let restored = phone_dir.path().join("restored");
    std::fs::create_dir(&restored)?;
    let store = DirectoryStore::new(&restored).await?;
    queue_what_is_missing(&phone, library_id, &store).await?;
    assert_eq!(page_downloads(&phone, library_id).await?, Some(file));
    // Nothing of it is here yet, so there is nothing to recover.
    assert_eq!(recover(&phone, library_id, store).await?, None);
    Ok(())
}

/// Every line but its indentation, since the README shows bodies without their functions.
fn lines(text: &str) -> String {
    text.lines()
        .fold("\n".to_owned(), |all, line| all + line.trim() + "\n")
}

#[test]
fn every_rust_block_in_the_readme_is_code_that_is_compiled() {
    let compiled = [
        lines(include_str!("../examples/readme.rs")),
        lines(include_str!("readme_snippets.rs")),
    ];
    let readme = include_str!("../../../README.md");
    let mut blocks = 0;
    for block in readme.split("```rust").skip(1) {
        // What follows the language, as in "rust,ignore", exempts nothing.
        let (_, code) = block.split_once('\n').unwrap();
        let shown = lines(code.split("```").next().unwrap().trim_end());
        assert!(
            compiled.iter().any(|source| source.contains(&shown)),
            "neither examples/readme.rs nor this file has this code of the README: {shown}"
        );
        blocks += 1;
    }
    assert!(blocks > 0);
}
