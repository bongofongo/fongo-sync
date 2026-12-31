//! Moving devices from one library to another with `move_to_library`, against the in-memory
//! server: every row arrives once, edits not yet sent included, every file is reachable from the
//! new library, a move that fails part way leaves the database as it was, and the old library is
//! refused from then on. And what a device would give up as it leaves, moves or removes itself is
//! found first (`check_leave`, `check_move`, `remove_this_device`), and refused with nothing changed.

#[allow(dead_code)]
mod support;

use fongo_sync_client::protocol::api::{ErrorBody, ErrorCode};
use fongo_sync_client::protocol::{FileRef, LibraryId};
use fongo_sync_client::sqlite::core::{Gid, Hlc, Value};
use fongo_sync_client::sqlite::{Collection, Fetch, FileChanges, Registry, Replica};
use fongo_sync_client::{
    Apply, Checked, Credentials, Error, FileStatus, Removal, Response, Standing, SyncReport,
    TransferReport, check_leave, check_move, create_library, cursor, download, fetch, file_status,
    join_library, may_drop, move_to_library, move_to_library_and_discard, note_files,
    remove_this_device, sync, sync_with, upload,
};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{AssertSqlSafe, ConnectOptions, Connection, SqliteConnection};
use support::store::MemStore;
use support::{Server, is_append, is_read, now, scratch};
use tokio::sync::oneshot;

const SCHEMA: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS books (id INTEGER PRIMARY KEY, title TEXT NOT NULL, cover BLOB,
        text BLOB)",
    "CREATE TABLE IF NOT EXISTS notes (
        id INTEGER PRIMARY KEY,
        book_id INTEGER REFERENCES books(id) ON DELETE CASCADE,
        body TEXT)",
    "CREATE TABLE IF NOT EXISTS settings (key TEXT NOT NULL PRIMARY KEY, value TEXT NOT NULL)",
];

/// Books with a cover fetched as it appears and a text fetched on demand, notes whose bodies
/// report conflicts, and settings keyed by name.
fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .file_fetched("cover", Fetch::Automatic)
            .file_fetched("text", Fetch::OnDemand),
        Collection::minted("notes", "notes", "id")
            .owner("book_id", "books")
            .field_reporting_conflicts("body"),
        Collection::natural("settings", "settings", &["key"])
            .field("key")
            .field("value"),
    ])
    .unwrap()
}

fn bytes(n: u8, len: usize) -> Vec<u8> {
    (0..len).map(|i| (i as u8).wrapping_mul(31) ^ n).collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// A book's id, title, cover and text.
type BookRow = (i64, String, Option<Vec<u8>>, Option<Vec<u8>>);

struct Dev {
    conn: SqliteConnection,
    replica: Replica,
    credentials: Credentials,
    store: MemStore,
}

impl Dev {
    async fn new(credentials: Credentials) -> Dev {
        Dev::at(":memory:", credentials).await
    }

    /// A replica over the database at `path`, made if missing; a second one over the same file
    /// is a second connection to it.
    async fn at(path: &str, credentials: Credentials) -> Dev {
        let mut conn = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .foreign_keys(true)
            .connect()
            .await
            .unwrap();
        for sql in SCHEMA {
            sqlx::query(*sql).execute(&mut conn).await.unwrap();
        }
        let replica = Replica::new(registry());
        replica.install(&mut conn).await.unwrap();
        Dev {
            conn,
            replica,
            credentials,
            store: MemStore::new(),
        }
    }

    fn library(&self) -> LibraryId {
        self.credentials.library_id()
    }

    async fn run(&mut self, sql: &str) {
        sqlx::query(AssertSqlSafe(sql))
            .execute(&mut self.conn)
            .await
            .unwrap();
    }

    async fn sync(&mut self, server: &Server) -> Result<SyncReport, Error> {
        sync(
            &mut self.conn,
            &self.replica,
            server,
            &self.credentials,
            || server.time(),
        )
        .await
    }

    async fn sync_with(
        &mut self,
        server: &Server,
        apply: &mut impl Apply,
    ) -> Result<SyncReport, Error> {
        sync_with(
            &mut self.conn,
            &self.replica,
            server,
            &self.credentials,
            || server.time(),
            apply,
        )
        .await
    }

    async fn upload(&mut self, server: &Server) -> Result<TransferReport, Error> {
        upload(
            &mut self.conn,
            &self.replica,
            server,
            &self.credentials,
            &self.store,
            || server.time(),
            100,
        )
        .await
    }

    async fn download(&mut self, server: &Server) -> Result<TransferReport, Error> {
        download(
            &mut self.conn,
            &self.replica,
            server,
            &self.credentials,
            &self.store,
            || server.time(),
            100,
        )
        .await
    }

    async fn fetch(&mut self, server: &Server, file: FileRef) -> Result<FileStatus, Error> {
        fetch(
            &mut self.conn,
            &self.replica,
            server,
            &self.credentials,
            &self.store,
            || server.time(),
            file,
        )
        .await
    }

    /// Writes a book with a cover and a text this device holds, and a note on it. Returns the
    /// cover and the text.
    async fn book(&mut self, title: &str, n: u8) -> (FileRef, FileRef) {
        let cover = self.store.put(&bytes(n, 100));
        let text = self.store.put(&bytes(n.wrapping_add(100), 200));
        sqlx::query("INSERT INTO books (title, cover, text) VALUES (?, ?, ?)")
            .bind(title)
            .bind(cover.encode())
            .bind(text.encode())
            .execute(&mut self.conn)
            .await
            .unwrap();
        sqlx::query("INSERT INTO notes (book_id, body) VALUES (last_insert_rowid(), ?)")
            .bind(format!("on {title}"))
            .execute(&mut self.conn)
            .await
            .unwrap();
        (cover, text)
    }

    /// Moves this database to the library of `to`, which it syncs from now on. Returns how many
    /// changes the move put in the outbox.
    async fn move_to(&mut self, to: Credentials) -> usize {
        let from = self.library();
        let moved =
            move_to_library_and_discard(&mut self.conn, &self.replica, from, to.library_id())
                .await
                .unwrap();
        self.credentials = to;
        moved
    }

    async fn gid(&mut self, collection: &str, id: Option<i64>) -> String {
        match id {
            Some(id) => self
                .replica
                .gid_of(&mut self.conn, collection, id)
                .await
                .unwrap()
                .map_or("UNMAPPED".into(), |g| g.to_hex()),
            None => "-".into(),
        }
    }

    /// Every row, each with the global id of its entity and of the entity it names.
    async fn rows(&mut self) -> Vec<String> {
        let books: Vec<BookRow> = sqlx::query_as("SELECT id, title, cover, text FROM books")
            .fetch_all(&mut self.conn)
            .await
            .unwrap();
        let notes: Vec<(i64, Option<i64>, Option<String>)> =
            sqlx::query_as("SELECT id, book_id, body FROM notes")
                .fetch_all(&mut self.conn)
                .await
                .unwrap();
        let mut lines = Vec::new();
        for (id, title, cover, text) in books {
            let gid = self.gid("books", Some(id)).await;
            let (cover, text) = (cover.as_deref().map(hex), text.as_deref().map(hex));
            lines.push(format!("book {gid} {title} {cover:?} {text:?}"));
        }
        for (id, book, body) in notes {
            let (gid, book) = (
                self.gid("notes", Some(id)).await,
                self.gid("books", book).await,
            );
            lines.push(format!("note {gid} {body:?} of {book}"));
        }
        let settings: Vec<String> = sqlx::query_scalar("SELECT key || '=' || value FROM settings")
            .fetch_all(&mut self.conn)
            .await
            .unwrap();
        lines.extend(settings.into_iter().map(|s| format!("setting {s}")));
        lines.sort();
        lines
    }

    async fn column(&mut self, sql: &str) -> Vec<String> {
        let mut values: Vec<String> = sqlx::query_scalar(AssertSqlSafe(sql))
            .fetch_all(&mut self.conn)
            .await
            .unwrap();
        values.sort();
        values
    }

    /// Every file the rows name.
    async fn files(&mut self) -> Vec<FileRef> {
        let values: Vec<Vec<u8>> = sqlx::query_scalar(
            "SELECT cover FROM books WHERE cover IS NOT NULL
             UNION ALL SELECT text FROM books WHERE text IS NOT NULL",
        )
        .fetch_all(&mut self.conn)
        .await
        .unwrap();
        values.iter().map(|v| FileRef::decode(v).unwrap()).collect()
    }

    /// This replica's node, and the latest clock among the entries it keeps.
    async fn node_and_latest(&mut self) -> (Option<Gid>, Hlc) {
        let inspection = self.replica.inspect(&mut self.conn).await.unwrap();
        let latest = inspection.registers.iter().map(|r| r.4).max().unwrap();
        (inspection.node, latest)
    }

    /// The clock of the entry holding `value` in a setting.
    async fn clock_of_setting(&mut self, value: &str) -> Hlc {
        let inspection = self.replica.inspect(&mut self.conn).await.unwrap();
        let value = Value::Text(value.into());
        inspection
            .registers
            .iter()
            .find(|r| r.0 == "settings" && r.2 == "value" && r.3 == value)
            .unwrap()
            .4
    }

    /// Each client table and the outbox, row by row.
    async fn tables(&mut self) -> Vec<String> {
        let mut out = Vec::new();
        for table in [
            "fongo_outbox",
            "fongo_client_state",
            "fongo_client_appended",
            "fongo_client_passed",
            "fongo_client_unclaimed",
            "fongo_client_retiring",
            "fongo_client_uploads",
            "fongo_client_downloads",
            "fongo_client_named",
            "fongo_client_conflicts",
            "fongo_client_refused",
            "fongo_client_moved",
        ] {
            let columns: Vec<String> = sqlx::query_scalar("SELECT name FROM pragma_table_info(?)")
                .bind(table)
                .fetch_all(&mut self.conn)
                .await
                .unwrap();
            let row = columns
                .iter()
                .map(|c| format!("quote({c})"))
                .collect::<Vec<_>>()
                .join(" || ' ' || ");
            let rows = self
                .column(&format!("SELECT '{table} ' || {row} FROM {table}"))
                .await;
            out.extend(rows);
        }
        out
    }
}

/// Syncs, uploads and downloads on each device in turn, three times over.
async fn round(devs: &mut [Dev], server: &Server) {
    for _ in 0..3 {
        for dev in devs.iter_mut() {
            dev.sync(server).await.unwrap();
            dev.upload(server).await.unwrap();
            dev.download(server).await.unwrap();
        }
    }
}

/// A library of `n` devices, each with a book whose cover every device holds and whose text only
/// it holds, and a setting. Then the first device renames another's book and writes one more,
/// which the last device never reads, and the second writes a book and edits a note it never
/// sends. Then the server deletes the library.
async fn before_the_move(server: &Server, n: usize) -> Vec<Dev> {
    server.set_blobs(true);
    let made = create_library(server, now).await.unwrap();
    let mut devs = vec![Dev::new(made.clone()).await];
    for _ in 1..n {
        let joined = join_library(server, &made.recovery_code(), now)
            .await
            .unwrap();
        devs.push(Dev::new(joined).await);
    }
    for (i, dev) in devs.iter_mut().enumerate() {
        dev.book(&format!("book {i}"), i as u8).await;
    }
    devs[0]
        .run("INSERT INTO settings VALUES ('theme', 'light')")
        .await;
    round(&mut devs, server).await;
    devs[0]
        .run("UPDATE books SET title = 'book 1, renamed' WHERE title = 'book 1'")
        .await;
    devs[0].book("late", 50).await;
    devs[0].sync(server).await.unwrap();
    devs[0].upload(server).await.unwrap();
    for dev in &mut devs[1..n - 1] {
        dev.sync(server).await.unwrap();
        dev.download(server).await.unwrap();
    }
    devs[1].book("unsent", 60).await;
    devs[1]
        .run("UPDATE notes SET body = 'on book 1, edited' WHERE body = 'on book 1'")
        .await;
    let old = devs[0].library();
    server.with(|s| s.libraries.remove(&old));
    devs
}

/// The devices of [`before_the_move`] move to a library the first creates, each joining it, and
/// then sync for the first time in `order`; with `repeat`, the first append of the second to sync
/// is stored but its answer lost, and the server stores an envelope appended again as it is.
async fn moved(n: usize, order: &[usize], repeat: bool) {
    let server = Server::new();
    let mut devs = before_the_move(&server, n).await;
    let old = devs[0].library();
    let before: Vec<(Option<Gid>, Hlc)> = {
        let mut out = Vec::new();
        for dev in &mut devs {
            out.push(dev.node_and_latest().await);
        }
        out
    };
    let made = create_library(&server, now).await.unwrap();
    let new = made.library_id();
    let mut credentials = vec![made.clone()];
    for _ in 1..n {
        credentials.push(
            join_library(&server, &made.recovery_code(), now)
                .await
                .unwrap(),
        );
    }
    for (dev, credentials) in devs.iter_mut().zip(credentials) {
        assert!(dev.move_to(credentials).await > 0);
        assert_eq!(cursor(&mut dev.conn, new).await.unwrap(), 0);
        assert_eq!(cursor(&mut dev.conn, old).await.unwrap(), 0);
        assert_eq!(
            dev.column("SELECT hex(library) FROM fongo_client_state")
                .await,
            [hex(&new.0).to_uppercase()]
        );
    }

    let mut conflicts = 0;
    for (k, &i) in order.iter().enumerate() {
        if repeat && k == 1 {
            server.with(|s| s.store_again = true);
            let mut first = true;
            server.lose_if(move |r| is_append(r) && std::mem::take(&mut first));
        }
        match devs[i].sync(&server).await {
            Ok(report) => conflicts += report.applied.conflicts.len(),
            Err(error) => assert!(repeat && k == 1, "{error:?}"),
        }
        devs[i].upload(&server).await.unwrap();
    }
    for _ in 0..3 {
        for dev in &mut devs {
            let report = dev.sync(&server).await.unwrap();
            conflicts += report.applied.conflicts.len();
            // Its state holds changes from outside the new library's log.
            assert!(report.files.skipped, "{report:?}");
            dev.upload(&server).await.unwrap();
            dev.download(&server).await.unwrap();
        }
    }
    assert_eq!(conflicts, 0);

    // One copy of every row, the edits not sent before included.
    let rows = devs[0].rows().await;
    assert!(!rows.iter().any(|r| r.contains("UNMAPPED")), "{rows:#?}");
    for dev in &mut devs[1..] {
        assert_eq!(dev.rows().await, rows);
    }
    let mut titles: Vec<String> = (0..n).map(|i| format!("book {i}")).collect();
    titles[1] = "book 1, renamed".into();
    titles.extend(["late".into(), "unsent".into()]);
    titles.sort();
    assert_eq!(devs[0].column("SELECT title FROM books").await, titles);
    let mut bodies: Vec<String> = titles.iter().map(|t| format!("on {t}")).collect();
    for body in &mut bodies {
        if body == "on book 1, renamed" {
            *body = "on book 1, edited".into();
        }
    }
    bodies.sort();
    assert_eq!(devs[0].column("SELECT body FROM notes").await, bodies);
    assert_eq!(
        devs[0].column("SELECT key || value FROM settings").await,
        ["themelight"]
    );

    // Every file is on the new library's server, every cover on every device, and a text one
    // device alone held reaches another that asks for it.
    let key = made.library().file_name_key();
    let files = devs[0].files().await;
    assert_eq!(files.len(), 2 * titles.len());
    let held = server.files(new);
    for file in &files {
        assert!(held.is_complete(&key.blob_id(&file.hash)), "{file:?}");
    }
    let covers: Vec<FileRef> = files[..titles.len()].to_vec();
    for dev in &devs {
        for cover in &covers {
            assert!(dev.store.holds(cover));
        }
    }
    let unsent_text = FileRef::of(&bytes(160, 200));
    assert!(!devs[0].store.holds(&unsent_text));
    assert_eq!(
        devs[0].fetch(&server, unsent_text).await.unwrap(),
        FileStatus::Idle
    );
    assert!(devs[0].store.holds(&unsent_text));

    // The node and clock carry over: an edit after the move is dated after everything before.
    for (i, (dev, (node, latest))) in devs.iter_mut().zip(before).enumerate() {
        dev.run(&format!(
            "INSERT INTO settings VALUES ('moved {i}', 'by {i}')"
        ))
        .await;
        dev.replica.collect(&mut dev.conn).await.unwrap();
        let clock = dev.clock_of_setting(&format!("by {i}")).await;
        assert_eq!(Some(clock.node), node);
        assert_eq!(dev.node_and_latest().await.0, node);
        assert!(clock > latest, "{clock:?} {latest:?}");
    }
}

#[tokio::test]
async fn two_devices_moved_to_a_new_library_hold_every_row_once_and_reach_every_file() {
    moved(2, &[0, 1], false).await;
    moved(2, &[1, 0], true).await;
}

#[tokio::test]
async fn three_devices_moved_in_either_order_hold_every_row_once_and_reach_every_file() {
    moved(3, &[0, 1, 2], false).await;
    moved(3, &[0, 2, 1], true).await;
}

#[tokio::test]
async fn three_devices_whose_first_syncs_come_in_any_order_converge_alike() {
    moved(3, &[2, 0, 1], false).await;
    moved(3, &[1, 2, 0], true).await;
}

/// Fills each client table with a row for the library `dev` syncs.
async fn a_row_in_every_table(dev: &mut Dev) {
    let library = dev.library();
    for sql in [
        "INSERT INTO fongo_client_appended (library, seq, through) VALUES (?1, 99, 1)",
        "INSERT INTO fongo_client_passed (library, seq) VALUES (?1, 98)",
        "INSERT INTO fongo_client_unclaimed (library, id) VALUES (?1, zeroblob(32))",
        "INSERT INTO fongo_client_retiring (library, hash, since) VALUES (?1, zeroblob(32), 5)",
        "INSERT OR IGNORE INTO fongo_client_uploads (library, hash, size, queued_at)
         VALUES (?1, zeroblob(32), 9, 5)",
        "INSERT INTO fongo_client_downloads
            (library, hash, size, queued_at, tries, requested, chunks_done, partial, retry_at)
         VALUES (?1, x'11', 9, 7, 2, 1, 1, x'0102', 99)",
        "INSERT INTO fongo_client_named (library, hash, size, checked_at)
         VALUES (?1, zeroblob(32), 9, 5)",
        "INSERT INTO fongo_client_conflicts
            (library, batch, collection, gid, field, local, remote, remote_won)
         VALUES (?1, 1, 'books', zeroblob(16), 'title', x'00', x'00', 1)",
        "INSERT INTO fongo_client_refused (library, seq, reason) VALUES (?1, 97, 1)",
    ] {
        sqlx::query(sql)
            .bind(&library.0[..])
            .execute(&mut dev.conn)
            .await
            .unwrap();
    }
}

/// A move that fails at any of its writes leaves every client table and the outbox as they were;
/// one that succeeds keeps nothing of the old library but its downloads, from their start, its
/// conflicts and its refusals, records the new one from position 0, to be walked into the queues, and records that
/// the database moved from the old one to it, as from a library it had left for the old one, and
/// no longer from the new one, to which it moves back.
#[tokio::test]
async fn a_move_failing_at_any_step_leaves_the_database_as_it_was() {
    let server = Server::new();
    server.set_blobs(true);
    let made = create_library(&server, now).await.unwrap();
    let mut a = Dev::new(made).await;
    a.book("Middlemarch", 1).await;
    a.sync(&server).await.unwrap();
    a.run("UPDATE notes SET body = 'not sent'").await;
    a_row_in_every_table(&mut a).await;
    let old = a.library();
    let new = create_library(&server, now).await.unwrap().library_id();
    let third = create_library(&server, now).await.unwrap().library_id();
    // The database moved from `new` to `old` before, and from `third` to `old`.
    for left in [new, third] {
        sqlx::query("INSERT INTO fongo_client_moved (library, moved_to) VALUES (?, ?)")
            .bind(&left.0[..])
            .bind(&old.0[..])
            .execute(&mut a.conn)
            .await
            .unwrap();
    }
    let before = a.tables().await;
    for (table, write) in [
        ("fongo_outbox", "INSERT"),
        ("fongo_client_conflicts", "UPDATE"),
        ("fongo_client_refused", "UPDATE"),
        ("fongo_client_downloads", "INSERT"),
        ("fongo_client_state", "DELETE"),
        ("fongo_client_appended", "DELETE"),
        ("fongo_client_passed", "DELETE"),
        ("fongo_client_unclaimed", "DELETE"),
        ("fongo_client_retiring", "DELETE"),
        ("fongo_client_uploads", "DELETE"),
        ("fongo_client_downloads", "DELETE"),
        ("fongo_client_named", "DELETE"),
        ("fongo_client_moved", "DELETE"),
        ("fongo_client_moved", "UPDATE"),
        ("fongo_client_moved", "INSERT"),
        ("fongo_client_state", "INSERT"),
        ("fongo_client_state", "UPDATE"),
    ] {
        a.run(&format!(
            "CREATE TEMP TRIGGER fail BEFORE {write} ON {table}
             BEGIN SELECT RAISE(ABORT, 'fail'); END"
        ))
        .await;
        let failed = move_to_library_and_discard(&mut a.conn, &a.replica, old, new).await;
        assert!(
            matches!(failed, Err(Error::Database(_))),
            "{write} {table}: {failed:?}"
        );
        assert_eq!(a.tables().await, before, "{write} {table}");
        a.run("DROP TRIGGER temp.fail").await;
    }

    let outbox = a.column("SELECT 'row' FROM fongo_outbox").await.len();
    let moved = move_to_library_and_discard(&mut a.conn, &a.replica, old, new)
        .await
        .unwrap();
    assert!(moved > 0);
    assert_eq!(
        a.column("SELECT 'row' FROM fongo_outbox").await.len(),
        outbox + moved
    );
    let third = hex(&third.0).to_uppercase();
    let (old, new) = (hex(&old.0).to_uppercase(), hex(&new.0).to_uppercase());
    let tables = a.tables().await;
    assert!(
        !tables
            .iter()
            .any(|row| row.contains(&old) && !row.starts_with("fongo_client_moved")),
        "{tables:#?}"
    );
    assert_eq!(
        a.column("SELECT hex(library) || ' ' || hex(moved_to) FROM fongo_client_moved")
            .await,
        {
            let mut moved = [format!("{old} {new}"), format!("{third} {new}")];
            moved.sort();
            moved
        }
    );
    assert_eq!(
        a.column(
            "SELECT hex(library) || ' ' || cursor || ' ' || rescan || ' ' || skipped
             FROM fongo_client_state"
        )
        .await,
        [format!("{new} 0 1 0")]
    );
    assert_eq!(
        a.column(
            "SELECT hex(library) || ' ' || hex(hash) || ' ' || size || ' ' || queued_at || ' '
                    || requested || ' ' || tries || ' ' || chunks_done || ' '
                    || quote(partial) || ' ' || retry_at
             FROM fongo_client_downloads WHERE hash = x'11'"
        )
        .await,
        [format!("{new} 11 9 7 1 0 0 NULL 0")]
    );
    for table in ["fongo_client_conflicts", "fongo_client_refused"] {
        assert_eq!(
            a.column(&format!("SELECT hex(library) FROM {table}")).await,
            std::slice::from_ref(&new),
            "{table}"
        );
    }
    for table in [
        "fongo_client_appended",
        "fongo_client_passed",
        "fongo_client_unclaimed",
        "fongo_client_retiring",
        "fongo_client_uploads",
        "fongo_client_named",
    ] {
        assert!(
            a.column(&format!("SELECT 'row' FROM {table}"))
                .await
                .is_empty(),
            "{table}"
        );
    }
}

/// A move made again once it committed, one to the library it is from, and one on a database
/// that never synced change nothing.
#[tokio::test]
async fn a_move_made_again_or_to_its_own_library_changes_nothing() {
    let server = Server::new();
    let made = create_library(&server, now).await.unwrap();
    let mut a = Dev::new(made.clone()).await;
    a.book("Middlemarch", 1).await;
    a.sync(&server).await.unwrap();
    let (old, new) = (
        made.library_id(),
        create_library(&server, now).await.unwrap(),
    );
    let new = new.library_id();
    assert_eq!(
        move_to_library_and_discard(&mut a.conn, &a.replica, old, old)
            .await
            .unwrap(),
        0
    );
    assert!(
        move_to_library_and_discard(&mut a.conn, &a.replica, old, new)
            .await
            .unwrap()
            > 0
    );
    let after = a.tables().await;
    for (from, to) in [(old, new), (new, new)] {
        assert_eq!(
            move_to_library_and_discard(&mut a.conn, &a.replica, from, to)
                .await
                .unwrap(),
            0
        );
        assert_eq!(a.tables().await, after);
    }

    let mut fresh = Dev::new(made).await;
    fresh.book("Romola", 2).await;
    assert_eq!(
        move_to_library_and_discard(&mut fresh.conn, &fresh.replica, old, new)
            .await
            .unwrap(),
        0
    );
    let tables: Vec<String> = fresh
        .column("SELECT name FROM sqlite_master WHERE name LIKE 'fongo_client%'")
        .await;
    assert!(tables.is_empty(), "{tables:?}");
}

/// Pauses a sync between two of its steps once it has caught up, until told to go on.
struct Park {
    armed: bool,
    parked: Option<oneshot::Sender<()>>,
    go: Option<oneshot::Receiver<()>>,
}

impl Apply for Park {
    async fn caught_up(
        &mut self,
        _: &mut SqliteConnection,
        _: &Replica,
    ) -> Result<Option<fongo_sync_client::sqlite::Applied>, Error> {
        self.armed = true;
        Ok(None)
    }

    async fn between(&mut self, _: &mut SqliteConnection) -> Result<(), Error> {
        if self.armed
            && let Some(parked) = self.parked.take()
        {
            parked.send(()).unwrap();
            self.go.take().unwrap().await.unwrap();
        }
        Ok(())
    }
}

/// A sync on one connection while the database moves on another writes nothing more: one of the
/// old library appends nothing there, one of the new library appends nothing before the move's
/// own record, and what either would have sent goes to the new library with the rest.
async fn synced_while_moving(of_new: bool) {
    let dir = scratch("moved-meanwhile");
    let path = dir.join("x.db");
    let path = path.to_str().unwrap();
    let server = Server::new();
    let made = create_library(&server, now).await.unwrap();
    let mut x = Dev::at(path, made.clone()).await;
    let mut y = Dev::at(path, made.clone()).await;
    x.book("Middlemarch", 1).await;
    x.sync(&server).await.unwrap();
    x.run("INSERT INTO settings VALUES ('theme', 'dark')").await;
    let new = create_library(&server, now).await.unwrap();
    if of_new {
        x.credentials = new.clone();
    }
    let synced = x.library();
    let logged = server.log(synced).len();
    let (parked_tx, parked) = oneshot::channel();
    let (go, go_rx) = oneshot::channel();
    let mut park = Park {
        armed: false,
        parked: Some(parked_tx),
        go: Some(go_rx),
    };
    let first = x.sync_with(&server, &mut park);
    let second = async {
        parked.await.unwrap();
        assert!(y.move_to(new.clone()).await > 0);
        go.send(()).unwrap();
    };
    let (first, ()) = tokio::join!(first, second);
    if of_new {
        assert!(matches!(first, Err(Error::ResolvedMeanwhile)), "{first:?}");
    } else {
        assert!(matches!(first, Err(Error::MovedMeanwhile)), "{first:?}");
    }
    assert_eq!(server.log(synced).len(), logged);
    let report = y.sync(&server).await.unwrap();
    assert!(report.sent > 0, "{report:?}");
    let joined = join_library(&server, &new.recovery_code(), now)
        .await
        .unwrap();
    let mut b = Dev::new(joined).await;
    b.sync(&server).await.unwrap();
    assert_eq!(b.rows().await, y.rows().await);
    assert_eq!(
        b.column("SELECT key || value FROM settings").await,
        ["themedark"]
    );
}

#[tokio::test]
async fn a_sync_of_the_old_library_while_the_database_moves_writes_nothing_more() {
    synced_while_moving(false).await;
}

#[tokio::test]
async fn a_sync_of_the_new_library_while_the_database_moves_into_it_writes_nothing_more() {
    synced_while_moving(true).await;
}

/// A sync of a library the database moved into, whose answer comes once the database has moved on
/// and back again, writes nothing into the record made anew.
#[tokio::test]
async fn a_sync_of_a_library_the_database_left_and_came_back_to_writes_nothing_more() {
    let path = scratch("moved-away-and-back").join("x.db");
    let path = path.to_str().unwrap();
    let server = Server::new();
    let one = create_library(&server, now).await.unwrap();
    let two = create_library(&server, now).await.unwrap();
    let three = create_library(&server, now).await.unwrap();
    let mut x = Dev::at(path, one.clone()).await;
    let mut y = Dev::at(path, one).await;
    x.book("Middlemarch", 1).await;
    x.sync(&server).await.unwrap();
    y.move_to(two.clone()).await;
    x.credentials = two.clone();
    x.sync(&server).await.unwrap();
    let joined = join_library(&server, &two.recovery_code(), now)
        .await
        .unwrap();
    let mut b = Dev::new(joined).await;
    b.book("Emma", 2).await;
    b.sync(&server).await.unwrap();

    let hold = server.hold_if(is_read, true);
    let mut old = Box::pin(x.sync(&server));
    tokio::select! {
        _ = &mut old => panic!("the read was never held"),
        () = hold.reached() => {}
    }
    y.move_to(three).await;
    y.move_to(two.clone()).await;
    hold.release();
    let ended = old.await;
    assert!(matches!(ended, Err(Error::ResolvedMeanwhile)), "{ended:?}");
    assert_eq!(cursor(&mut y.conn, two.library_id()).await.unwrap(), 0);
    y.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    assert_eq!(b.rows().await, y.rows().await);
}

/// Keeps the conflicts a sync finds, as `sync` does when told to.
struct KeepsConflicts;

impl Apply for KeepsConflicts {
    fn keeps_conflicts(&self) -> bool {
        true
    }
}

/// A conflict a sync of the old library found and kept, but could not return, is returned by the
/// first sync of the new one.
#[tokio::test]
async fn a_conflict_kept_in_the_old_library_is_returned_by_the_first_sync_of_the_new() {
    let server = Server::new();
    let made = create_library(&server, now).await.unwrap();
    let joined = join_library(&server, &made.recovery_code(), now)
        .await
        .unwrap();
    let (mut a, mut b) = (Dev::new(made).await, Dev::new(joined).await);
    a.book("Middlemarch", 1).await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    a.run("UPDATE notes SET body = 'one'").await;
    a.sync(&server).await.unwrap();
    b.run("UPDATE notes SET body = 'two'").await;
    server.fail_if(is_append);
    assert!(matches!(
        b.sync_with(&server, &mut KeepsConflicts).await,
        Err(Error::Transport(_))
    ));
    server.behave();
    let new = create_library(&server, now).await.unwrap();
    let rejoined = join_library(&server, &new.recovery_code(), now)
        .await
        .unwrap();
    a.move_to(new).await;
    b.move_to(rejoined).await;
    let report = b.sync(&server).await.unwrap();
    let conflicts = &report.applied.conflicts;
    assert_eq!(conflicts.len(), 1, "{report:#?}");
    assert_eq!(
        (conflicts[0].local.clone(), conflicts[0].remote.clone()),
        (Value::Text("two".into()), Value::Text("one".into()))
    );
    a.sync(&server).await.unwrap();
    assert!(b.sync(&server).await.unwrap().applied.conflicts.is_empty());
    assert_eq!(a.rows().await, b.rows().await);
}

/// A file asked for in the old library, which its server never got, is downloaded from the new
/// one once the device that holds it has moved and uploaded it there.
#[tokio::test]
async fn a_file_asked_for_in_the_old_library_is_fetched_from_the_new_one() {
    let server = Server::new();
    server.set_blobs(true);
    let made = create_library(&server, now).await.unwrap();
    let joined = join_library(&server, &made.recovery_code(), now)
        .await
        .unwrap();
    let (mut a, mut b) = (Dev::new(made).await, Dev::new(joined).await);
    let (_, text) = a.book("Middlemarch", 1).await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    let asked = b.fetch(&server, text).await.unwrap();
    assert!(
        matches!(
            asked,
            FileStatus::ToDownload {
                requested: true,
                ..
            }
        ),
        "{asked:?}"
    );
    let new = create_library(&server, now).await.unwrap();
    let rejoined = join_library(&server, &new.recovery_code(), now)
        .await
        .unwrap();
    let id = new.library_id();
    b.move_to(rejoined).await;
    let status = file_status(&mut b.conn, id, &[text]).await.unwrap();
    assert!(
        matches!(
            status[..],
            [FileStatus::ToDownload {
                requested: true,
                chunks_done: 0,
                refused: None,
                ..
            }]
        ),
        "{status:?}"
    );
    a.move_to(new).await;
    a.sync(&server).await.unwrap();
    assert_eq!(a.upload(&server).await.unwrap().done, 2);
    b.sync(&server).await.unwrap();
    b.download(&server).await.unwrap();
    assert!(b.store.holds(&text));
}

/// Asserts that `refused` is the refusal of a library the database moved from, naming `to`.
fn moved_away<T: std::fmt::Debug>(refused: Result<T, Error>, to: LibraryId) {
    assert!(
        matches!(refused, Err(Error::MovedAway { to: named }) if named == to),
        "{refused:?}"
    );
}

/// Once moved, every sync, transfer and fetch of the old library, and every report of its files,
/// is refused before it asks the server anything or writes anything, and what the outbox holds,
/// an edit never sent included, goes to the new library.
#[tokio::test]
async fn a_library_moved_from_is_refused_and_the_outbox_goes_to_the_new_one() {
    let server = Server::new();
    server.set_blobs(true);
    let made = create_library(&server, now).await.unwrap();
    let mut a = Dev::new(made.clone()).await;
    let (cover, _) = a.book("Middlemarch", 1).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    a.run("UPDATE notes SET body = 'not sent'").await;
    let new = create_library(&server, now).await.unwrap();
    assert!(a.move_to(new.clone()).await > 0);

    a.credentials = made.clone();
    let old = a.library();
    let tables = a.tables().await;
    let (logged, asked) = (server.log(old).len(), server.with(|s| s.requests.len()));
    moved_away(a.sync(&server).await, new.library_id());
    moved_away(a.upload(&server).await, new.library_id());
    moved_away(a.download(&server).await, new.library_id());
    moved_away(a.fetch(&server, cover).await, new.library_id());
    moved_away(
        fongo_sync_client::recoverable_downloads(&mut a.conn, old, now(), None, 10).await,
        new.library_id(),
    );
    moved_away(
        fongo_sync_client::finish_download(&mut a.conn, &a.replica, old, &a.store, now, cover)
            .await,
        new.library_id(),
    );
    let dropped = may_drop(
        &mut a.conn,
        &a.replica,
        &server,
        &a.credentials,
        || server.time(),
        &[cover.hash],
    )
    .await;
    moved_away(dropped, new.library_id());
    let mut changes = FileChanges::default();
    changes.automatic.push(cover);
    changes.dropped.push(cover.hash);
    moved_away(
        note_files(&mut a.conn, old, &changes, now()).await,
        new.library_id(),
    );
    assert_eq!(a.tables().await, tables);
    assert_eq!(cursor(&mut a.conn, old).await.unwrap(), 0);
    assert_eq!(server.log(old).len(), logged);
    assert_eq!(server.with(|s| s.requests.len()), asked);

    a.credentials = new.clone();
    let report = a.sync(&server).await.unwrap();
    assert!(report.sent > 0, "{report:?}");
    assert_eq!(server.log(old).len(), logged);
    let joined = join_library(&server, &new.recovery_code(), now)
        .await
        .unwrap();
    let mut b = Dev::new(joined).await;
    b.sync(&server).await.unwrap();
    assert_eq!(b.rows().await, a.rows().await);
    assert_eq!(b.column("SELECT body FROM notes").await, ["not sent"]);
}

/// Moved on from the library it moved to, the database is refused both earlier libraries, naming
/// the last; moved back to the first, it syncs that one again and is refused the others, naming
/// the first.
#[tokio::test]
async fn moving_on_names_the_last_library_and_moving_back_syncs_the_first_again() {
    let server = Server::new();
    let one = create_library(&server, now).await.unwrap();
    let two = create_library(&server, now).await.unwrap();
    let three = create_library(&server, now).await.unwrap();
    let mut a = Dev::new(one.clone()).await;
    a.book("Middlemarch", 1).await;
    a.sync(&server).await.unwrap();
    a.move_to(two.clone()).await;
    a.move_to(three.clone()).await;
    for left in [&one, &two] {
        a.credentials = left.clone();
        moved_away(a.sync(&server).await, three.library_id());
    }
    a.credentials = three.clone();
    a.move_to(one.clone()).await;
    a.sync(&server).await.unwrap();
    for left in [&two, &three] {
        a.credentials = left.clone();
        moved_away(a.sync(&server).await, one.library_id());
    }
    let joined = join_library(&server, &one.recovery_code(), now)
        .await
        .unwrap();
    let mut b = Dev::new(joined).await;
    b.sync(&server).await.unwrap();
    assert_eq!(b.rows().await, a.rows().await);
}

/// A move inside the application's transaction, beside its record of which library the database
/// syncs, takes effect with that transaction: none of it with a rollback, and all of it, the
/// refusal of the old library included, with a commit.
#[tokio::test]
async fn a_move_inside_the_applications_transaction_takes_effect_with_its_commit() {
    let server = Server::new();
    let made = create_library(&server, now).await.unwrap();
    let mut a = Dev::new(made.clone()).await;
    a.book("Middlemarch", 1).await;
    a.sync(&server).await.unwrap();
    a.run("UPDATE notes SET body = 'not sent'").await;
    let new = create_library(&server, now).await.unwrap();
    let (old, to) = (made.library_id(), new.library_id());
    a.run("CREATE TABLE synced (library TEXT NOT NULL)").await;
    a.run(&format!("INSERT INTO synced VALUES ('{}')", old.to_hex()))
        .await;
    let tables = a.tables().await;
    for commit in [false, true] {
        let mut tx = a.conn.begin_with("BEGIN IMMEDIATE").await.unwrap();
        assert!(
            move_to_library_and_discard(&mut tx, &a.replica, old, to)
                .await
                .unwrap()
                > 0
        );
        sqlx::query("UPDATE synced SET library = ?")
            .bind(to.to_hex())
            .execute(&mut *tx)
            .await
            .unwrap();
        if commit {
            tx.commit().await.unwrap();
        } else {
            tx.rollback().await.unwrap();
            assert_eq!(a.tables().await, tables);
            assert_eq!(a.column("SELECT library FROM synced").await, [old.to_hex()]);
        }
    }
    assert_eq!(a.column("SELECT library FROM synced").await, [to.to_hex()]);
    moved_away(a.sync(&server).await, to);
    a.credentials = new.clone();
    assert!(a.sync(&server).await.unwrap().sent > 0);
    let joined = join_library(&server, &new.recovery_code(), now)
        .await
        .unwrap();
    let mut b = Dev::new(joined).await;
    b.sync(&server).await.unwrap();
    assert_eq!(b.rows().await, a.rows().await);
    assert_eq!(b.column("SELECT body FROM notes").await, ["not sent"]);
}

/// A move from a library the database already left for another is refused, naming that one,
/// and changes nothing: the database never moved to the library asked for. The same move made
/// again changes nothing and returns 0.
#[tokio::test]
async fn a_move_from_a_library_left_for_another_is_refused_naming_it() {
    let server = Server::new();
    let made = create_library(&server, now).await.unwrap();
    let mut a = Dev::new(made.clone()).await;
    a.book("Middlemarch", 1).await;
    a.sync(&server).await.unwrap();
    let old = made.library_id();
    let [left_for, other] = [
        create_library(&server, now).await.unwrap().library_id(),
        create_library(&server, now).await.unwrap().library_id(),
    ];
    assert!(
        move_to_library_and_discard(&mut a.conn, &a.replica, old, left_for)
            .await
            .unwrap()
            > 0
    );
    let tables = a.tables().await;
    moved_away(
        move_to_library_and_discard(&mut a.conn, &a.replica, old, other).await,
        left_for,
    );
    assert_eq!(a.tables().await, tables);
    assert_eq!(
        move_to_library_and_discard(&mut a.conn, &a.replica, old, left_for)
            .await
            .unwrap(),
        0
    );
    assert_eq!(a.tables().await, tables);
}

/// Where sqlx counts a transaction that SQLite has already ended, a move would commit on its own,
/// out of the caller's reach, so it is refused and changes nothing.
#[tokio::test]
async fn a_move_on_a_connection_whose_transaction_sqlite_ended_is_refused() {
    let server = Server::new();
    let made = create_library(&server, now).await.unwrap();
    let mut a = Dev::new(made.clone()).await;
    a.book("Middlemarch", 1).await;
    a.sync(&server).await.unwrap();
    let new = create_library(&server, now).await.unwrap().library_id();
    let tables = a.tables().await;
    let mut tx = a.conn.begin().await.unwrap();
    sqlx::query("COMMIT").execute(&mut *tx).await.unwrap();
    let refused = move_to_library_and_discard(&mut tx, &a.replica, made.library_id(), new).await;
    assert!(
        matches!(refused, Err(Error::ConnectionUnsound { source: None })),
        "{refused:?}"
    );
    drop(tx);
    assert_eq!(a.tables().await, tables);
}

impl Dev {
    async fn check_leave(&mut self, server: &Server) -> Result<bool, Error> {
        let (conn, store) = (&mut self.conn, &self.store);
        let clock = || server.time();
        check_leave(conn, &self.replica, server, &self.credentials, store, clock).await
    }

    async fn check_move(&mut self, server: &Server) -> Result<Checked, Error> {
        let (conn, store) = (&mut self.conn, &self.store);
        let clock = || server.time();
        check_move(conn, &self.replica, server, &self.credentials, store, clock).await
    }

    async fn remove_itself(&mut self, server: &Server) -> Result<Removal, Error> {
        let (conn, store) = (&mut self.conn, &self.store);
        let clock = || server.time();
        remove_this_device(conn, &self.replica, server, &self.credentials, store, clock).await
    }

    /// Checks that a leave and this device's own removal would lose `leave`, and a move `moving`,
    /// each as its changes, files and envelopes not read, and that being told so changes nothing.
    async fn would_lose(&mut self, server: &Server, leave: Counts, moving: Counts) {
        let before = (self.tables().await, self.rows().await);
        let library = self.library();
        let held = server.log(library).len();
        assert_eq!(lost(self.check_leave(server).await), leave, "leaving");
        assert_eq!(lost(self.remove_itself(server).await), leave, "removed");
        assert_eq!(lost(self.check_move(server).await), moving, "moving");
        assert_eq!((self.tables().await, self.rows().await), before);
        assert_eq!(server.log(library).len(), held);
    }
}

/// Changes, files and envelopes not read.
type Counts = (u64, u64, Option<u64>);

const NOTHING: Counts = (0, 0, Some(0));

/// What `checked` says would be lost; [`NOTHING`] where it gave leave to go ahead.
fn lost<T>(checked: Result<T, Error>) -> Counts {
    match checked {
        Ok(_) => NOTHING,
        Err(Error::WouldLose {
            changes,
            files,
            unread,
        }) => (changes, files, unread),
        Err(error) => panic!("expected what would be lost, got {error:?}"),
    }
}

/// Two devices of one library on a server that offers removal, with one book both hold whole.
async fn two_level(server: &Server) -> (Dev, Dev) {
    server.with(|s| s.caps.device_removal = true);
    server.set_blobs(true);
    let made = create_library(server, now).await.unwrap();
    let joined = join_library(server, &made.recovery_code(), now)
        .await
        .unwrap();
    let (mut a, mut b) = (Dev::new(made).await, Dev::new(joined).await);
    let (_, text) = a.book("Middlemarch", 1).await;
    a.sync(server).await.unwrap();
    a.upload(server).await.unwrap();
    a.sync(server).await.unwrap();
    b.sync(server).await.unwrap();
    b.download(server).await.unwrap();
    b.fetch(server, text).await.unwrap();
    for dev in [&mut a, &mut b] {
        dev.sync(server).await.unwrap();
    }
    a.sync(server).await.unwrap();
    (a, b)
}

/// Each kind of thing that would be lost is counted, by a leave and by this device's own removal
/// alike, and by a move only where the move would not carry it. Nothing is changed by the refusal:
/// what was counted is then sent, and the same calls go ahead.
#[tokio::test]
async fn what_would_be_lost_is_counted_and_a_refusal_changes_nothing() {
    let server = Server::new();
    let (mut a, mut b) = two_level(&server).await;
    assert!(a.check_leave(&server).await.unwrap());
    let _ = a.check_move(&server).await.unwrap();

    // An edit and a deletion not sent.
    a.book("Romola", 2).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    a.sync(&server).await.unwrap();
    a.run("UPDATE books SET title = 'Middlemarch, revised' WHERE id = 1")
        .await;
    a.run("DELETE FROM notes WHERE book_id = 2").await;
    a.would_lose(&server, (2, 0, Some(0)), NOTHING).await;
    a.sync(&server).await.unwrap();
    a.check_leave(&server).await.unwrap();

    // Two files whose upload waits, of a row that was sent.
    a.book("Felix Holt", 3).await;
    a.sync(&server).await.unwrap();
    a.would_lose(&server, (0, 2, Some(0)), NOTHING).await;
    a.upload(&server).await.unwrap();
    a.sync(&server).await.unwrap();
    a.check_leave(&server).await.unwrap();

    // Envelopes not read, and then the files they name, which only the server is known to have.
    b.would_lose(&server, (0, 0, Some(3)), (0, 0, Some(3)))
        .await;
    b.sync(&server).await.unwrap();
    b.would_lose(&server, (0, 4, Some(0)), (0, 4, Some(0)))
        .await;
    b.download(&server).await.unwrap();
    for file in b.files().await {
        b.fetch(&server, file).await.unwrap();
    }
    b.check_leave(&server).await.unwrap();

    // A server that stopped offering files keeps none for the others.
    server.set_blobs(false);
    b.would_lose(&server, (0, 6, Some(0)), NOTHING).await;
    server.set_blobs(true);

    // A file this device let go of, though another device holds it.
    let file = b.files().await[0];
    b.store.evict(&file);
    b.would_lose(&server, (0, 1, Some(0)), (0, 1, Some(0)))
        .await;
    b.fetch(&server, file).await.unwrap();

    // What this device wrote itself is not unread, though it has not read on past it.
    b.run("UPDATE notes SET body = 'from b' WHERE book_id = 1")
        .await;
    b.sync(&server).await.unwrap();
    let removed = b.remove_itself(&server).await.unwrap();
    assert_eq!(removed, Removal::ThisDevice);
    a.sync(&server).await.unwrap();
    assert_eq!(a.rows().await, b.rows().await);
}

/// A value longer than the connection stores waits outside the merge, which a move resends: it
/// counts for a move as for a leave, until a connection that stores it takes it in.
#[cfg(feature = "testing")]
#[tokio::test]
async fn a_value_too_long_for_the_connection_is_not_left_behind_by_a_move() {
    let server = Server::new();
    let (mut a, mut b) = two_level(&server).await;
    a.run("UPDATE notes SET body = printf('%.*c', 200000, 'x')")
        .await;
    a.sync(&server).await.unwrap();
    b.replica = b.replica.clone().testing_a_lowered_length_limit();
    limit_length(&mut b.conn, 50_000).await;
    b.sync(&server).await.unwrap();
    b.would_lose(&server, (1, 0, Some(0)), (1, 0, Some(0)))
        .await;
    limit_length(&mut b.conn, 1_000_000_000).await;
    b.sync(&server).await.unwrap();
    b.check_leave(&server).await.unwrap();
    let _ = b.check_move(&server).await.unwrap();
    assert_eq!(b.rows().await, a.rows().await);
}

/// Lowers, or raises, the longest text or blob `conn` stores to `bytes`.
#[cfg(feature = "testing")]
async fn limit_length(conn: &mut SqliteConnection, bytes: std::ffi::c_int) {
    use libsqlite3_sys as ffi;
    let mut handle = conn.lock_handle().await.unwrap();
    // SAFETY: the handle is open and locked.
    unsafe {
        ffi::sqlite3_limit(
            handle.as_raw_handle().as_ptr(),
            ffi::SQLITE_LIMIT_LENGTH,
            bytes,
        )
    };
}

/// A move takes the check it was given for as far as the log was read then: with more read since,
/// which may name files nothing looked for, it is refused and changes nothing.
#[tokio::test]
async fn a_move_checked_before_more_was_read_is_refused() {
    let server = Server::new();
    let (mut a, mut b) = two_level(&server).await;
    let to = create_library(&server, now).await.unwrap();
    let checked = a.check_move(&server).await.unwrap();
    b.book("Romola", 2).await;
    b.sync(&server).await.unwrap();
    a.sync(&server).await.unwrap();
    let before = a.tables().await;
    let moved = move_to_library(&mut a.conn, &a.replica, checked, to.library_id()).await;
    assert_eq!(lost(moved), (0, 0, None));
    assert_eq!(a.tables().await, before);

    // The files are b's still to upload.
    assert_eq!(lost(a.check_move(&server).await), (0, 2, Some(0)));
    b.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    a.sync(&server).await.unwrap();
    a.download(&server).await.unwrap();
    for file in a.files().await {
        a.fetch(&server, file).await.unwrap();
    }
    a.sync(&server).await.unwrap();
    a.run("UPDATE notes SET body = 'not sent'").await;
    let checked = a.check_move(&server).await.unwrap();
    let moved = move_to_library(&mut a.conn, &a.replica, checked, to.library_id()).await;
    assert!(moved.unwrap() > 0);
}

/// A check of one database says nothing of another of the same library, read as far as it is.
#[tokio::test]
async fn a_move_checked_on_another_database_is_refused() {
    let server = Server::new();
    let (mut a, mut b) = two_level(&server).await;
    b.sync(&server).await.unwrap();
    let to = create_library(&server, now).await.unwrap();
    let library = a.library();
    let read = cursor(&mut a.conn, library).await.unwrap();
    assert_eq!(cursor(&mut b.conn, library).await.unwrap(), read);
    let file = b.files().await[0];
    b.store.evict(&file);
    let checked = a.check_move(&server).await.unwrap();
    let before = b.tables().await;
    let moved = move_to_library(&mut b.conn, &b.replica, checked, to.library_id()).await;
    assert_eq!(lost(moved), (0, 0, None));
    assert_eq!(b.tables().await, before);
}

/// Where the server cannot say what it holds, a check refuses: with what it found here, or with why
/// the server did not say. A library the server deleted holds nothing, so only what was not sent
/// counts then.
#[tokio::test]
async fn what_the_server_cannot_say_is_refused_and_a_deleted_library_has_nothing() {
    let server = Server::new();
    let (mut a, mut b) = two_level(&server).await;
    let refuse = |code: ErrorCode| {
        move |request: &fongo_sync_client::Request| {
            request.target.contains("/batches").then(|| Response {
                status: code.status(),
                headers: Vec::new(),
                body: serde_json::to_vec(&ErrorBody::new(code)).unwrap(),
            })
        }
    };
    server.fail_if(|_| true);
    let checked = a.check_leave(&server).await;
    assert!(matches!(checked, Err(Error::Transport(_))), "{checked:?}");
    let checked = a.check_move(&server).await;
    assert!(matches!(checked, Err(Error::Transport(_))), "{checked:?}");
    a.run("UPDATE notes SET body = 'not sent'").await;
    assert_eq!(lost(a.check_leave(&server).await), (1, 0, None));
    let checked = a.check_move(&server).await;
    assert!(matches!(checked, Err(Error::Transport(_))), "{checked:?}");
    server.behave();

    server.respond(refuse(ErrorCode::LibraryDeleted));
    assert_eq!(lost(a.check_leave(&server).await), (1, 0, Some(0)));
    let _ = a.check_move(&server).await.unwrap();
    let file = b.files().await[0];
    b.store.evict(&file);
    assert!(!b.check_leave(&server).await.unwrap());
    let _ = b.check_move(&server).await.unwrap();
    server.behave();

    // A server that has no such library may be another than the one this device synced with.
    server.respond(refuse(ErrorCode::LibraryNotFound));
    assert_eq!(lost(a.check_leave(&server).await), (1, 0, None));
    let standing = a.check_move(&server).await.unwrap_err().standing();
    assert_eq!(standing, Some(Standing::NoSuchLibrary));
    assert_eq!(lost(b.check_leave(&server).await), (0, 1, None));
    assert_eq!(lost(b.check_move(&server).await), (0, 1, None));
    server.behave();

    server.respond(refuse(ErrorCode::DeviceRemoved));
    b.fetch(&server, file).await.unwrap();
    let standing = b.check_leave(&server).await.unwrap_err().standing();
    assert_eq!(standing, Some(Standing::DeviceRemoved));
    server.behave();

    // A log cut back is not the one this device read.
    server.roll_back(b.library(), 0);
    let checked = b.check_leave(&server).await;
    assert!(matches!(checked, Err(Error::LogFault(_))), "{checked:?}");
}

/// This device's own removal, asked again after its answer was lost, is done, though the server no
/// longer says what it holds; and an application that keeps no files passes the store that is
/// none.
#[tokio::test]
async fn removing_this_device_again_after_a_lost_answer_is_done() {
    let server = Server::new();
    let (mut a, _) = two_level(&server).await;
    server.lose_if(|request| request.target.ends_with("/devices/remove"));
    let lost = a.remove_itself(&server).await;
    assert!(matches!(lost, Err(Error::Transport(_))), "{lost:?}");
    server.behave();
    let again = a.remove_itself(&server).await.unwrap();
    assert_eq!(again, Removal::ThisDevice);

    let mut c = Dev::new(create_library(&server, now).await.unwrap()).await;
    c.run("INSERT INTO settings VALUES ('theme', 'dark')").await;
    let clock = || server.time();
    let checked = check_leave(&mut c.conn, &c.replica, &server, &c.credentials, &(), clock).await;
    assert_eq!(self::lost(checked), (1, 0, Some(0)));
    c.sync(&server).await.unwrap();
    check_leave(&mut c.conn, &c.replica, &server, &c.credentials, &(), clock)
        .await
        .unwrap();
}
