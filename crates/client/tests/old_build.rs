//! Databases that the crates of revisions `bd41f69` and `3719db5` themselves wrote, taken over by
//! this build: opened, their client tables upgraded, synced with the log their server held, and
//! synced on. Every other upgrade test makes its older database with this source, so it cannot
//! notice what this source has forgotten about the older one. The README of each in `fixtures` says
//! what the databases hold.

#[allow(dead_code)]
mod support;

#[allow(dead_code)]
#[path = "../../sqlite/tests/support/statements.rs"]
mod statements;

use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use fongo_sync_client::protocol::api::Devices;
use fongo_sync_client::protocol::{FileRef, LibraryId};
use fongo_sync_client::sqlite::core::Strategy;
use fongo_sync_client::sqlite::{
    Collection, Fetch, Installed, LocalDefault, Registry, Replica, Resume,
};
use fongo_sync_client::{
    Credentials, Error, FileStatus, SyncReport, download, fetch, join_library, log_fault, sync,
    upload,
};
use serde_json::Value;
use sqlx::sqlite::{LockedSqliteHandle, SqliteConnectOptions};
use sqlx::{AssertSqlSafe, ConnectOptions, Connection, SqliteConnection};
use statements::Statements;
use support::store::MemStore;
use support::{Library, Server, assert_no_change_sent_twice, scratch};

/// The application's schema, as the fixture's generator has it.
const SCHEMA: &[&str] = &[
    "CREATE TABLE books (
        id INTEGER PRIMARY KEY,
        title TEXT NOT NULL,
        isbn_13 TEXT UNIQUE,
        series TEXT,
        series_index REAL,
        last_modified INTEGER NOT NULL DEFAULT 0,
        reader_cover BLOB)",
    "CREATE TABLE highlights (
        id INTEGER PRIMARY KEY,
        book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
        text TEXT NOT NULL,
        page INTEGER)",
    "CREATE TABLE notes (
        id INTEGER PRIMARY KEY,
        book_id INTEGER REFERENCES books(id) ON DELETE SET NULL,
        highlight_id INTEGER REFERENCES highlights(id) ON DELETE SET NULL,
        file_path TEXT NOT NULL UNIQUE,
        last_modified INTEGER NOT NULL)",
    "CREATE TABLE note_bodies (
        note_id INTEGER NOT NULL PRIMARY KEY REFERENCES notes(id) ON DELETE CASCADE,
        body TEXT NOT NULL)",
    "CREATE TABLE book_tags (
        book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
        tag TEXT NOT NULL,
        source TEXT NOT NULL,
        PRIMARY KEY (book_id, tag, source))",
    "CREATE TABLE book_lists (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE)",
    "CREATE TABLE store_files (
        id INTEGER PRIMARY KEY,
        book_id INTEGER REFERENCES books(id) ON DELETE SET NULL,
        format TEXT NOT NULL,
        content BLOB)",
    "CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT)",
    "CREATE TABLE cover_backfill (
        book_id INTEGER PRIMARY KEY REFERENCES books(id) ON DELETE CASCADE,
        tried_at INTEGER)",
];

/// What the application's next version adds. The device that wrote part of the log had it already.
const LATER: &[&str] = &[
    "ALTER TABLE books ADD COLUMN publisher TEXT",
    "CREATE TABLE flashcards (
        id INTEGER PRIMARY KEY,
        book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
        word TEXT NOT NULL)",
];

fn replica(later: bool) -> Replica {
    let mut books = Collection::minted("books", "books", "id")
        .field("title")
        .field("isbn_13")
        .field("series")
        .field("series_index")
        .field_with("last_modified", Strategy::Max)
        .file_fetched("reader_cover", Fetch::Automatic)
        .identity(&["isbn_13"])
        .together(&["series", "series_index"])
        .local_dependent("cover_backfill", "book_id");
    if later {
        books = books.field("publisher");
    }
    let mut collections = vec![
        books,
        Collection::minted("highlights", "highlights", "id")
            .owner("book_id", "books")
            .field("text")
            .field("page"),
        Collection::minted("notes", "notes", "id")
            .reference("book_id", "books")
            .reference("highlight_id", "highlights")
            .field("file_path")
            .identity(&["file_path"])
            .local_default("last_modified", LocalDefault::Sql("unixepoch()".into())),
        Collection::natural("note_bodies", "note_bodies", &["note_id"])
            .owner("note_id", "notes")
            .field_reporting_conflicts("body"),
        Collection::natural("book_tags", "book_tags", &["book_id", "tag", "source"])
            .owner("book_id", "books")
            .field("tag")
            .field("source"),
        Collection::minted("book_lists", "book_lists", "id").field("name"),
        Collection::minted("store_files", "store_files", "id")
            .reference("book_id", "books")
            .field("format")
            .file_fetched("content", Fetch::OnDemand),
    ];
    if later {
        collections.push(
            Collection::minted("flashcards", "flashcards", "id")
                .owner("book_id", "books")
                .field("word"),
        );
    }
    Replica::new(Registry::new(collections).unwrap())
}

/// The system's clock, which the fixture's queues and leases were dated by.
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

/// A revision that wrote databases, with the layout of its client's tables and the cursor of its
/// device.
#[derive(Clone, Copy)]
struct Revision {
    name: &'static str,
    layout: &'static str,
    cursor: u64,
}

const BD41F69: Revision = Revision {
    name: "bd41f69",
    layout: "7",
    cursor: 6,
};

/// The last to write tables of layout 8.
const LAYOUT_EIGHT: Revision = Revision {
    name: "3719db5",
    layout: "8",
    cursor: 7,
};

const REVISIONS: [Revision; 2] = [BD41F69, LAYOUT_EIGHT];

/// The layout this build writes.
const LAYOUT: &str = "9";

impl Revision {
    fn fixture(&self, name: &str) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(self.name)
            .join(name)
    }
}

fn unhex(text: &Value) -> Vec<u8> {
    let text = text.as_str().unwrap();
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}

fn strings(list: &Value) -> Vec<String> {
    serde_json::from_value(list.clone()).unwrap()
}

/// What the old server held, on a server of this build, and the old device's credentials.
struct Recorded {
    revision: Revision,
    json: Value,
    server: Server,
    credentials: Credentials,
}

fn recorded(revision: Revision) -> Recorded {
    let path = revision.fixture("server.json");
    let json: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let old = served(revision, json);
    for content in strings(&old.json["server_files"]) {
        let (id, keys) = (old.credentials.library_id(), old.credentials.library());
        old.server.complete_with(id, keys, content.as_bytes());
    }
    old
}

/// The library that revision left a settled report out of, in which no file was ever named.
fn recorded_quiet() -> Recorded {
    let old = recorded(LAYOUT_EIGHT);
    served(LAYOUT_EIGHT, old.json["quiet"].clone())
}

fn served(revision: Revision, json: Value) -> Recorded {
    let credentials = Credentials::from_bytes(&unhex(&json["credentials"])).unwrap();
    let library = LibraryId(unhex(&json["library"]).try_into().unwrap());
    assert_eq!(credentials.library_id(), library);
    let devices: Devices = serde_json::from_value(json["devices"].clone()).unwrap();
    let server = Server::new();
    server.with(|s| {
        s.caps.blobs = true;
        s.now = now();
        s.libraries.insert(
            library,
            Library {
                devices: devices.devices,
                log: json["log"].as_array().unwrap().iter().map(unhex).collect(),
                files: Default::default(),
                entitlement: None,
            },
        );
    });
    Recorded {
        revision,
        json,
        server,
        credentials,
    }
}

struct Device {
    conn: SqliteConnection,
    replica: Replica,
    credentials: Credentials,
}

impl Device {
    /// The old database in the file at `path`, as an application opens it, nothing run on it yet.
    async fn over(path: &Path, credentials: &Credentials) -> Device {
        Device {
            conn: SqliteConnectOptions::new()
                .filename(path)
                .foreign_keys(true)
                .connect()
                .await
                .unwrap(),
            replica: replica(false),
            credentials: credentials.clone(),
        }
    }

    /// A copy of the old database, not opened by the kernel yet.
    async fn old(name: &str, old: &Recorded) -> Device {
        Device::old_of(name, old, "device.db").await
    }

    /// A copy of the old revision's database `file`.
    async fn old_of(name: &str, old: &Recorded, file: &str) -> Device {
        let path = scratch(name).join("device.db");
        std::fs::copy(old.revision.fixture(file), &path).unwrap();
        Device::over(&path, &old.credentials).await
    }

    /// A device this build makes, joining the library.
    async fn fresh(old: &Recorded, later: bool) -> Device {
        let credentials = join_library(&old.server, &old.credentials.recovery_code(), now)
            .await
            .unwrap();
        let mut device = Device {
            conn: SqliteConnectOptions::new()
                .in_memory(true)
                .foreign_keys(true)
                .connect()
                .await
                .unwrap(),
            replica: replica(later),
            credentials,
        };
        device.run(SCHEMA).await;
        if later {
            device.run(LATER).await;
        }
        device.replica.install(&mut device.conn).await.unwrap();
        device
    }

    async fn run(&mut self, statements: &[&str]) {
        for sql in statements {
            let ran = sqlx::query(AssertSqlSafe(*sql))
                .execute(&mut self.conn)
                .await;
            ran.unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
    }

    async fn sync(&mut self, server: &Server) -> Result<SyncReport, Error> {
        sync(
            &mut self.conn,
            &self.replica,
            server,
            &self.credentials,
            now,
        )
        .await
    }

    async fn lines(&mut self, sql: &str) -> Vec<String> {
        sqlx::query_scalar(AssertSqlSafe(sql))
            .fetch_all(&mut self.conn)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
    }

    /// Every row of the tables whose names match `tables`, each column as SQLite quotes it.
    async fn rows(&mut self, tables: &str) -> Vec<String> {
        let names = self
            .lines(&format!(
                "SELECT name FROM sqlite_master WHERE type = 'table'
                    AND name NOT LIKE 'sqlite_%' AND {tables} ORDER BY name"
            ))
            .await;
        let mut out = Vec::new();
        for table in names {
            let columns = self
                .lines(&format!(
                    "SELECT 'quote(' || name || ')' FROM pragma_table_info('{table}')"
                ))
                .await
                .join(" || ' ' || ");
            let sql = format!("SELECT '{table} ' || {columns} FROM {table} ORDER BY 1");
            out.extend(self.lines(&sql).await);
        }
        out
    }

    /// The application's rows, as the generator recorded them.
    async fn app_rows(&mut self) -> Vec<String> {
        self.rows("name NOT LIKE 'fongo_%'").await
    }

    /// The synced rows in words, naming each other by what they hold and not by local ids.
    async fn library(&mut self) -> Vec<String> {
        let mut out = Vec::new();
        for sql in [
            "SELECT title || ' ' || quote(isbn_13) || quote(series) || quote(series_index)
                    || ' ' || last_modified || ' ' || quote(reader_cover) FROM books ORDER BY 1",
            "SELECT b.title || ': ' || h.text || ' ' || h.page
               FROM highlights h JOIN books b ON b.id = h.book_id ORDER BY 1",
            "SELECT n.file_path || ' of ' || coalesce(b.title, '-') || ' on '
                    || coalesce(h.text, '-') || ': ' || coalesce(t.body, '-')
               FROM notes n LEFT JOIN books b ON b.id = n.book_id
               LEFT JOIN highlights h ON h.id = n.highlight_id
               LEFT JOIN note_bodies t ON t.note_id = n.id ORDER BY 1",
            "SELECT b.title || ' ' || t.tag || ' ' || t.source
               FROM book_tags t JOIN books b ON b.id = t.book_id ORDER BY 1",
            "SELECT 'list ' || name FROM book_lists ORDER BY 1",
            "SELECT b.title || ' ' || s.format || ' ' || quote(s.content)
               FROM store_files s JOIN books b ON b.id = s.book_id ORDER BY 1",
        ] {
            out.extend(self.lines(sql).await);
        }
        out
    }

    async fn client_layout(&mut self) -> Vec<String> {
        self.lines("SELECT CAST(layout AS TEXT) FROM fongo_client_meta")
            .await
    }
}

/// `report` raises nothing a sound database and server would not.
#[track_caller]
fn assert_sound(report: &SyncReport) {
    let applied = &report.applied;
    assert!(
        report.refused.is_empty() && report.refused_total == 0,
        "{report:?}"
    );
    assert!(
        report.blocked.is_none() && report.newer.is_none(),
        "{report:?}"
    );
    assert!(!report.sending_elsewhere && !report.more, "{report:?}");
    assert!(applied.shared.is_empty(), "{report:?}");
    assert!(
        applied.too_large.is_empty() && applied.unsendable.is_empty(),
        "{report:?}"
    );
    let files = &report.files;
    assert!(files.offered && !files.skipped, "{report:?}");
    assert!(
        files.refused.is_none() && files.claims_refused.is_none() && files.failed.is_none(),
        "{report:?}"
    );
}

/// Syncs both until neither sends or receives, then holds them to one library and one merge.
async fn converge(a: &mut Device, b: &mut Device, server: &Server) -> Vec<String> {
    for round in 0.. {
        assert!(round < 8, "the devices never stopped sending");
        let mut moved = false;
        for device in [&mut *a, &mut *b] {
            let report = device.sync(server).await.unwrap();
            assert_sound(&report);
            moved |= report.sent > 0 || report.received > 0;
        }
        if !moved {
            break;
        }
    }
    let library = a.library().await;
    assert_eq!(b.library().await, library);
    let mut merged = Vec::new();
    for device in [a, b] {
        let found = device.replica.inspect(&mut device.conn).await.unwrap();
        assert_eq!(found.uncollected, []);
        merged.push(format!("{:#?}\n{:#?}", found.registers, found.aliases));
        let id = device.credentials.library_id();
        assert_eq!(log_fault(&mut device.conn, id).await.unwrap(), None);
    }
    assert_eq!(merged[0], merged[1]);
    library
}

#[tokio::test]
async fn an_earlier_builds_database_is_upgraded_in_place_with_every_row_kept() {
    let old = recorded(BD41F69);
    let mut a = Device::old("old-build-opens", &old).await;
    let written = strings(&old.json["rows"]);
    assert_eq!(a.app_rows().await, written);
    assert_eq!(
        a.replica.installed_state(&mut a.conn).await.unwrap(),
        Installed::Older(7)
    );
    // Read from the tables: every call but an install refuses an older layout.
    let held = "name IN ('fongo_held', 'fongo_alias')";
    let node = "SELECT hex(value) FROM fongo_meta WHERE key = 'node'";
    let before = (a.rows(held).await, a.lines(node).await);
    let marked = "SELECT CAST(count(*) AS TEXT) FROM fongo_dirty";
    assert_eq!(a.lines(marked).await, ["5"]);

    let opened = a.replica.install_reported(&mut a.conn).await.unwrap();
    // The five rows written since the last collect are taken; nothing is changed or held back.
    assert_eq!(opened.rows, 5, "{opened:?}");
    assert!(
        opened.touched.is_empty() && !opened.more && opened.files.dropped.is_empty(),
        "{opened:?}"
    );
    assert!(
        opened.too_large.is_empty() && opened.unsendable.is_empty(),
        "{opened:?}"
    );
    assert_eq!(a.app_rows().await, written);
    assert_eq!((a.rows(held).await, a.lines(node).await), before);
    assert_eq!(before.1.len(), 1);
    let after = a.replica.inspect(&mut a.conn).await.unwrap();
    assert_eq!((after.held.len(), after.uncollected), (1, vec![]));
    let again = a.replica.install_reported(&mut a.conn).await.unwrap();
    assert_eq!((again.rows, again.produced), (0, 0), "{again:?}");
}

/// The columns of the client's tables, as `table column`, but for the record of their layout.
const COLUMNS: &str = "SELECT m.name || ' ' || c.name
    FROM sqlite_master m JOIN pragma_table_info(m.name) c
   WHERE m.type = 'table' AND m.name LIKE 'fongo_client_%' AND m.name <> 'fongo_client_meta'
   ORDER BY m.name, c.cid";

/// Every row of the tables in `columns`, each with the columns listed there.
async fn rows_in(a: &mut Device, columns: &[String]) -> Vec<String> {
    let mut tables: Vec<(&str, Vec<String>)> = Vec::new();
    for line in columns {
        let (table, column) = line.split_once(' ').unwrap();
        if tables.last().is_none_or(|(t, _)| *t != table) {
            tables.push((table, Vec::new()));
        }
        let of = &mut tables.last_mut().unwrap().1;
        of.push(format!("'{column} ' || quote({column})"));
    }
    let mut out = Vec::new();
    for (table, columns) in tables {
        let columns = columns.join(" || ' ' || ");
        let sql = format!("SELECT '{table} ' || {columns} FROM {table} ORDER BY 1");
        out.extend(a.lines(&sql).await);
    }
    out
}

/// Asks for a file nothing names, which upgrades the client's tables and does nothing else.
async fn upgrade(a: &mut Device, server: &Server) {
    let (nothing, store) = (FileRef::of(b"named by nothing"), MemStore::new());
    let (conn, credentials) = (&mut a.conn, &a.credentials);
    let asked = fetch(conn, &a.replica, server, credentials, &store, now, nothing)
        .await
        .unwrap();
    assert_eq!(asked, FileStatus::Idle);
}

#[tokio::test]
async fn an_earlier_builds_client_tables_are_upgraded_with_everything_they_held() {
    for revision in REVISIONS {
        let old = recorded(revision);
        let mut a = Device::old("old-build-upgrades", &old).await;
        let id = old.credentials.library_id();
        let columns = a.lines(COLUMNS).await;
        let before = rows_in(&mut a, &columns).await;
        assert_eq!(a.client_layout().await, [revision.layout]);
        let mut new = Device::fresh(&old, false).await;
        upgrade(&mut new, &old.server).await;
        let sending = "SELECT CAST(cursor AS TEXT) || ' ' || (sending_envelope IS NOT NULL)
                         FROM fongo_client_state";
        assert_eq!(a.lines(sending).await, [format!("{} 1", revision.cursor)]);

        // The kernel's own upgrade leaves the client's tables alone.
        a.replica.install(&mut a.conn).await.unwrap();
        assert_eq!(a.client_layout().await, [revision.layout]);
        upgrade(&mut a, &old.server).await;
        assert_eq!(a.client_layout().await, [LAYOUT]);
        assert_eq!(rows_in(&mut a, &columns).await, before);
        assert_eq!(a.lines(COLUMNS).await, new.lines(COLUMNS).await);
        // Neither says that no file was named: the one kept no such record, and the other had
        // read of one.
        assert_eq!(a.lines(REPORTING).await, ["1 0 NULL"]);
        assert_eq!(
            a.lines("SELECT CAST(count(*) AS TEXT) FROM fongo_client_refused")
                .await,
            ["0"]
        );
        let cursor = fongo_sync_client::cursor(&mut a.conn, id).await.unwrap();
        assert_eq!(cursor, revision.cursor);
        assert_eq!(a.app_rows().await, strings(&old.json["rows"]));
    }
}

/// What the client's row says about reporting where the device settled.
const REPORTING: &str = "SELECT quote(blobs_seen) || ' ' || none_named || ' '
    || quote(unreported_since) FROM fongo_client_state";

/// A database whose build had packed what it knew of the library's files into one number: this
/// build reads the same three facts from their columns, leaves a report out until the week that
/// build began counting has passed, and then sends it.
#[tokio::test]
async fn the_week_an_earlier_build_began_counting_ends_when_it_would_have() {
    let old = recorded_quiet();
    let mut a = Device::old_of("old-build-quiet", &old, "quiet.db").await;
    let day = old.json["day"].as_u64().unwrap();
    let packed = "SELECT CAST(blobs_seen AS TEXT) FROM fongo_client_state";
    assert_eq!(a.lines(packed).await, [(day * 4 + 3).to_string()]);
    a.replica.install(&mut a.conn).await.unwrap();
    let columns = a.lines(COLUMNS).await;
    let kept: Vec<String> = columns
        .into_iter()
        .filter(|c| c != "fongo_client_state blobs_seen")
        .collect();
    let before = rows_in(&mut a, &kept).await;
    upgrade(&mut a, &old.server).await;
    assert_eq!(a.client_layout().await, [LAYOUT]);
    assert_eq!(rows_in(&mut a, &kept).await, before);
    assert_eq!(a.lines(REPORTING).await, [format!("1 1 {day}")]);

    old.server.with(|s| s.caps.skew_secs = u64::MAX);
    for (days, settled) in [(0, None), (6, None), (7, Some(2))] {
        let at = || (day + days) * 86_400 + 60;
        let (conn, credentials) = (&mut a.conn, &a.credentials);
        let report = sync(conn, &a.replica, &old.server, credentials, at)
            .await
            .unwrap();
        assert_sound(&report);
        assert_eq!(report.files.settled, settled, "after {days} days");
    }
    assert_eq!(a.lines(REPORTING).await, ["1 1 NULL"]);
}

#[tokio::test]
async fn an_earlier_builds_device_syncs_on_where_it_stopped_and_converges_with_a_new_one() {
    for revision in REVISIONS {
        syncs_on(revision).await;
    }
}

async fn syncs_on(revision: Revision) {
    let old = recorded(revision);
    let (server, id) = (&old.server, old.credentials.library_id());
    let mut a = Device::old("old-build-syncs", &old).await;
    a.replica.install(&mut a.conn).await.unwrap();
    let logged = server.log(id).len();
    assert_eq!(old.json["log_when_closed"], logged - 1);

    let report = a.sync(server).await.unwrap();
    assert_sound(&report);
    assert_eq!(a.client_layout().await, [LAYOUT]);
    // The envelope whose answer the old build never had is found in the log, not sent again; what
    // was collected or only written then goes in one more.
    assert_eq!(server.log(id).len(), logged + 1);
    // The conflict the old build found, and never returned, is returned once.
    let [conflict] = &report.applied.conflicts[..] else {
        panic!("{report:?}");
    };
    assert_eq!(
        (conflict.collection.as_str(), conflict.field.as_str()),
        ("note_bodies", "body")
    );
    assert!(!conflict.remote_won);
    let quiet = a.sync(server).await.unwrap();
    assert_sound(&quiet);
    assert_eq!((quiet.sent, quiet.received), (0, 0), "{quiet:?}");
    assert!(quiet.applied.conflicts.is_empty(), "{quiet:?}");

    let mut c = Device::fresh(&old, false).await;
    let library = converge(&mut a, &mut c, server).await;
    assert_eq!(server.log(id).len(), logged + 1, "nothing more was sent");
    let has = |library: &[String], text: &str| library.iter().any(|l| l.contains(text));
    for pending in [
        "Romola",
        "romola.md of Romola on -: Florence.",
        "the greatest benefit 12",
        "hummed busily 6",
        "'Palliser'2.5 400",
        "Phineas Finn, the Irish Member",
        "Read slowly, in spring.",
    ] {
        assert!(has(&library, pending), "{pending}: {library:#?}");
    }
    for gone in ["Adam Bede", "a roar", "politics"] {
        assert!(!has(&library, gone), "{gone}: {library:#?}");
    }

    // Both write on. Renaming the list lets the row the old build held back show at last.
    a.run(&[
        "UPDATE book_lists SET name = name || ' at the desk'",
        "INSERT INTO highlights (book_id, text, page)
            SELECT id, 'the hidden life', 839 FROM books WHERE title LIKE 'Middlemarch%'",
    ])
    .await;
    a.sync(server).await.unwrap();
    c.run(&[
        "DELETE FROM highlights WHERE text = 'the greatest benefit'",
        "UPDATE books SET title = 'Silas Marner: The Weaver of Raveloe'
          WHERE isbn_13 = '9780141439754'",
        "UPDATE note_bodies SET body = 'Florence, again.' WHERE body = 'Florence.'",
    ])
    .await;
    let library = converge(&mut a, &mut c, server).await;
    for there in [
        "list To read",
        "at the desk",
        "the hidden life",
        "Weaver of Raveloe",
        "Florence, again.",
    ] {
        assert!(has(&library, there), "{there}: {library:#?}");
    }
    assert!(!has(&library, "the greatest benefit"), "{library:#?}");
    assert_eq!(a.lines("SELECT name FROM book_lists").await.len(), 2);
    for device in [&mut a, &mut c] {
        let found = device.replica.inspect(&mut device.conn).await.unwrap();
        assert_eq!(found.held, []);
    }
    assert_no_change_sent_twice(server, old.credentials.library());
}

#[tokio::test]
async fn the_file_queues_an_earlier_build_left_are_worked_off() {
    for revision in REVISIONS {
        works_off_the_queues(revision).await;
    }
}

async fn works_off_the_queues(revision: Revision) {
    let old = recorded(revision);
    let id = old.credentials.library_id();
    let held = old.server.files(id).uploads.len();
    let mut a = Device::old("old-build-files", &old).await;
    a.replica.install(&mut a.conn).await.unwrap();
    assert_sound(&a.sync(&old.server).await.unwrap());
    let store = MemStore::new();
    for content in strings(&old.json["device_files"]) {
        store.put(content.as_bytes());
    }
    let (conn, replica, credentials) = (&mut a.conn, &a.replica, &a.credentials);
    let sent = upload(conn, replica, &old.server, credentials, &store, now, 9)
        .await
        .unwrap();
    assert_eq!((sent.parked, sent.waiting), (0, 0), "{sent:?}");
    // The one the server lacked was sent, and none it held.
    assert_eq!(old.server.files(id).uploads.len(), held + 1);
    assert_eq!(sent.bytes, 60, "{sent:?}");
    // The cover the old build's download was cut off from: its row names a partial file.
    let got = download(conn, replica, &old.server, credentials, &store, now, 9)
        .await
        .unwrap();
    assert_eq!((got.parked, got.waiting), (0, 0), "{got:?}");
    assert!(store.holds(&FileRef::of(b"Silas Marner's cover")));

    // The cover the old build never uploaded reaches a new device, and a book file on demand.
    let mut c = Device::fresh(&old, false).await;
    c.sync(&old.server).await.unwrap();
    let store = MemStore::new();
    let (conn, replica, credentials) = (&mut c.conn, &c.replica, &c.credentials);
    download(conn, replica, &old.server, credentials, &store, now, 9)
        .await
        .unwrap();
    let text = FileRef::of(b"Silas Marner's text");
    fetch(conn, replica, &old.server, credentials, &store, now, text)
        .await
        .unwrap();
    for content in [
        "Middlemarch's cover",
        "Phineas Finn's cover",
        "Silas Marner's cover",
        "Silas Marner's text",
    ] {
        assert!(store.holds(&FileRef::of(content.as_bytes())), "{content}");
    }
}

/// The application's next version migrates the old build's database in its first open under this
/// build: what other devices wrote to the table and the column it adds, which the old build kept
/// aside, appears, and the migration sends nothing.
#[tokio::test]
async fn what_an_earlier_build_kept_aside_shows_once_the_application_declares_it() {
    let old = recorded(BD41F69);
    let mut a = Device::old("old-build-migrates", &old).await;
    a.replica.suspend(&mut a.conn).await.unwrap();
    a.run(LATER).await;
    a.replica = replica(true);
    a.replica
        .resume(&mut a.conn, Resume::Baseline)
        .await
        .unwrap();
    let later = [
        "SELECT b.title || ' ' || f.word FROM flashcards f JOIN books b ON b.id = f.book_id",
        "SELECT title || ' ' || publisher FROM books WHERE publisher IS NOT NULL",
    ];
    let shows = ["Silas Marner weaver", "Silas Marner Penguin"];
    for (sql, shown) in later.iter().zip(shows) {
        assert_eq!(a.lines(sql).await, [shown]);
    }
    let logged = old.server.log(old.credentials.library_id()).len();
    let mut c = Device::fresh(&old, true).await;
    converge(&mut a, &mut c, &old.server).await;
    assert_eq!(
        old.server.log(old.credentials.library_id()).len(),
        logged + 1
    );
    for (sql, shown) in later.iter().zip(shows) {
        assert_eq!(c.lines(sql).await, [shown]);
    }
    assert_no_change_sent_twice(&old.server, old.credentials.library());
}

/// The first open stopped at any statement leaves what that build packed as it was, or taken
/// apart whole, and the next open ends with it taken apart once.
#[tokio::test]
async fn what_an_earlier_build_packed_is_taken_apart_whole_or_not_at_all() {
    let old = recorded_quiet();
    let day = old.json["day"].as_u64().unwrap();
    let apart = format!("1 1 {day}");
    let path = scratch("old-build-quiet-stopped").join("device.db");
    let copy = || {
        for suffix in ["-wal", "-shm"] {
            let _ = std::fs::remove_file(path.with_file_name(format!("device.db{suffix}")));
        }
        std::fs::copy(old.revision.fixture("quiet.db"), &path).unwrap();
    };
    copy();
    let mut a = Device::over(&path, &old.credentials).await;
    let statements = Statements::watch(&mut a.conn).await;
    first_open(&mut a, &old.server).await.unwrap();
    let count = statements.count();
    a.conn.close().await.unwrap();
    let mut left = 0;
    for n in 1..=count {
        copy();
        let mut a = Device::over(&path, &old.credentials).await;
        a.run(&["PRAGMA synchronous = OFF"]).await;
        let statements = Statements::watch(&mut a.conn).await;
        statements.stop_at(n);
        let _ = first_open(&mut a, &old.server).await;
        drop(a);

        let mut a = Device::over(&path, &old.credentials).await;
        if a.client_layout().await == ["8"] {
            left += 1;
            let packed = "SELECT CAST(blobs_seen AS TEXT) FROM fongo_client_state";
            let packed = a.lines(packed).await;
            assert_eq!(packed, [(day * 4 + 3).to_string()], "after statement {n}");
            let columns = a.lines(COLUMNS).await.join(", ");
            assert!(!columns.contains("none_named"), "after statement {n}");
        }
        first_open(&mut a, &old.server).await.unwrap();
        assert_eq!(a.client_layout().await, [LAYOUT], "after statement {n}");
        assert_eq!(a.lines(REPORTING).await, [&*apart], "after statement {n}");
        a.conn.close().await.unwrap();
    }
    assert!(left > 10, "{left} of {count} left layout 8");
}

/// The connection's SQLite handle, as `sqlite/tests/support` takes it, for [`Statements`].
async fn lock(conn: &mut SqliteConnection) -> LockedSqliteHandle<'_> {
    conn.ping().await.unwrap();
    conn.lock_handle().await.unwrap()
}

/// The first open under this build: the install, and the upgrade of the client's tables.
async fn first_open(a: &mut Device, server: &Server) -> Result<(), Error> {
    a.replica.install(&mut a.conn).await?;
    let (nothing, store) = (FileRef::of(b"named by nothing"), MemStore::new());
    let (conn, credentials) = (&mut a.conn, &a.credentials);
    fetch(conn, &a.replica, server, credentials, &store, now, nothing).await?;
    Ok(())
}

#[tokio::test]
async fn a_first_open_stopped_at_any_statement_is_finished_by_the_next() {
    stopped_at_any_statement(BD41F69).await;
}

#[tokio::test]
async fn a_first_open_of_layout_eight_stopped_at_any_statement_is_finished_by_the_next() {
    stopped_at_any_statement(LAYOUT_EIGHT).await;
}

async fn stopped_at_any_statement(revision: Revision) {
    let path = scratch(&format!("old-build-stopped-{}", revision.name)).join("device.db");
    let copy = || {
        for suffix in ["-wal", "-shm"] {
            let _ = std::fs::remove_file(path.with_file_name(format!("device.db{suffix}")));
        }
        std::fs::copy(revision.fixture("device.db"), &path).unwrap();
    };
    copy();
    let old = recorded(revision);
    let logged = old.server.log(old.credentials.library_id()).len();
    let mut a = Device::over(&path, &old.credentials).await;
    let columns_before = a.lines(COLUMNS).await;
    let before = rows_in(&mut a, &columns_before).await;
    let statements = Statements::watch(&mut a.conn).await;
    first_open(&mut a, &old.server).await.unwrap();
    let count = statements.count();
    let unsent = "SELECT collection || ' ' || field || ' ' || quote(value) FROM fongo_outbox
                   WHERE field NOT IN ('book_id', 'note_id') ORDER BY seq";
    let waiting = a.lines(unsent).await;
    let columns = a.lines(COLUMNS).await;
    let upgraded = rows_in(&mut a, &columns).await;
    assert_sound(&a.sync(&old.server).await.unwrap());
    let expected = a.library().await;
    a.conn.close().await.unwrap();
    assert!(count > 50, "{count}");

    let mut failed = 0;
    for n in 1..=count {
        copy();
        let mut a = Device::over(&path, &old.credentials).await;
        a.run(&["PRAGMA synchronous = OFF"]).await;
        let statements = Statements::watch(&mut a.conn).await;
        statements.stop_at(n);
        failed += u64::from(first_open(&mut a, &old.server).await.is_err());
        drop(a);

        let mut a = Device::over(&path, &old.credentials).await;
        a.run(&["PRAGMA synchronous = OFF"]).await;
        if a.client_layout().await == [revision.layout] {
            let there = a.lines(COLUMNS).await;
            assert_eq!(there, columns_before, "after statement {n}");
            let rows = rows_in(&mut a, &there).await;
            assert_eq!(rows, before, "after statement {n}");
        }
        let again = first_open(&mut a, &old.server).await;
        again.unwrap_or_else(|e| panic!("after statement {n}: {e}"));
        assert_eq!(a.client_layout().await, [LAYOUT], "after statement {n}");
        assert_eq!(
            a.app_rows().await,
            strings(&old.json["rows"]),
            "after statement {n}"
        );
        assert_eq!(a.lines(unsent).await, waiting, "after statement {n}");
        let rows = rows_in(&mut a, &columns).await;
        assert_eq!(rows, upgraded, "after statement {n}");
        // Syncing after every one would take most of the test's time.
        if n % 10 == 0 {
            let old = recorded(revision);
            assert_sound(&a.sync(&old.server).await.unwrap());
            assert_eq!(a.library().await, expected, "after statement {n}");
            let log = old.server.log(old.credentials.library_id()).len();
            assert_eq!(log, logged + 1, "after statement {n}");
        }
        a.conn.close().await.unwrap();
    }
    eprintln!("{count} statements, {failed} of them ending the first open");
    assert!(failed > count / 2, "{failed} of {count}");
}
