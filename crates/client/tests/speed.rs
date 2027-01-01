//! The kernel's speed over fixed scenarios, each a piece of work over a library of a given number
//! of rows: the application's writes with and without capture; collecting and applying them,
//! over many owners and under one; sending to the server and joining from its log; an identity
//! declared over rows already held; a write on its way to another device; many idle libraries
//! opened and synced; and a file sealed and opened. Each counts the statements SQLite runs, the
//! steps of its virtual machine, which grow with the rows it visits, the rows it scans in full and
//! the pages it reads; and each is timed.
//!
//! `make speed` holds the counts at 1,000 rows to `speed/baseline.json`. A count more than
//! `ABOVE` per cent over its baseline fails; so does one more than `BELOW` per cent under it, until
//! `make speed SPEED_RECORD=1` records the gain, so that the baseline follows every gain and a
//! later loss shows. Counts answer the same on any machine and at any load; times do not, so they
//! are printed and never checked. Random minted ids can move the page count for a single write
//! past the limit, so the baseline uses the median page count of five independent libraries.
//! `make speed-bench` prints the table at 1,000 and 20,000 rows in a
//! release build, with the machine and its load.

#[allow(dead_code)]
mod support;
#[allow(dead_code)]
#[path = "../../sqlite/tests/support/visits.rs"]
mod visits;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::{Duration, Instant};

use fongo_sync_client::protocol::{FileHasher, FileOpener, FileRef, FileSealer, LibraryKeys};
use fongo_sync_client::sqlite::core::Change;
use fongo_sync_client::sqlite::{COLLECT_ROWS, Collection, Registry, Replica};
use fongo_sync_client::{Credentials, Pace, create_library, join_library, sync};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{AssertSqlSafe, ConnectOptions, Connection, SqliteConnection};
use support::{Peer, SCHEMA, Server, now, registry, scratch};
use visits::{Cost, Tally, Visits};

/// Per cent a count may rise over its baseline.
const ABOVE: u64 = 2;
/// Per cent a count may fall under its baseline before the gain must be recorded.
const BELOW: u64 = 10;
/// The rows the baseline is taken at.
const BASELINE_ROWS: u32 = 1_000;
/// Libraries open at once in the idle scenario.
const LIBRARIES: usize = 50;

/// A scenario's line of the table.
struct Line {
    what: String,
    rows: u32,
    cost: Cost,
    took: Duration,
}

struct Table {
    rows: u32,
    lines: Vec<Line>,
    notes: Vec<String>,
}

impl Table {
    fn add(&mut self, what: &str, tally: Tally, since: Instant) {
        self.lines.push(Line {
            what: what.into(),
            rows: self.rows,
            cost: tally.total(),
            took: since.elapsed(),
        });
    }
}

async fn run(conn: &mut SqliteConnection, sql: &str) {
    sqlx::query(AssertSqlSafe(sql)).execute(conn).await.unwrap();
}

async fn count(conn: &mut SqliteConnection, sql: &str) -> i64 {
    sqlx::query_scalar(AssertSqlSafe(sql))
        .fetch_one(conn)
        .await
        .unwrap()
}

/// A database in memory with the tables of the test library, and the replica's capture on them
/// when `tracked`.
async fn database(tracked: bool) -> SqliteConnection {
    let mut conn = SqliteConnectOptions::from_str("sqlite::memory:")
        .unwrap()
        .foreign_keys(true)
        .connect()
        .await
        .unwrap();
    for sql in SCHEMA {
        run(&mut conn, sql).await;
    }
    // Without it, deleting a book scans every note: the application's cost, not the kernel's.
    run(&mut conn, "CREATE INDEX notes_book ON notes (book_id)").await;
    if tracked {
        Replica::new(registry()).install(&mut conn).await.unwrap();
    }
    conn
}

/// Writes `rows` rows from book `from` on: half of them books, each with a note.
async fn write_books(conn: &mut SqliteConnection, from: u32, rows: u32) {
    let last = from + rows / 2 - 1;
    run(
        conn,
        &format!(
            "WITH RECURSIVE n(x) AS (SELECT {from} UNION ALL SELECT x + 1 FROM n WHERE x < {last})
             INSERT INTO books (id, title, year) SELECT x, 'Middlemarch ' || x, 1800 + x % 200
             FROM n"
        ),
    )
    .await;
    run(
        conn,
        &format!(
            "INSERT INTO notes (book_id, body) SELECT id, 'a note on ' || title FROM books
             WHERE id >= {from}"
        ),
    )
    .await;
}

async fn collect(replica: &Replica, conn: &mut SqliteConnection) {
    while replica.collect_step(conn, COLLECT_ROWS).await.unwrap().more {}
}

async fn drain(replica: &Replica, conn: &mut SqliteConnection) -> Vec<Change> {
    let outbox = replica.outbox(conn, u32::MAX).await.unwrap();
    replica
        .acknowledge(conn, outbox.through, &outbox.changes)
        .await
        .unwrap();
    outbox.changes
}

async fn apply(replica: &Replica, conn: &mut SqliteConnection, changes: &[Change]) {
    for part in changes.chunks(Pace::default().apply) {
        replica.apply(conn, part).await.unwrap();
    }
}

/// The application writing its rows, then changing each book, then deleting every book and with
/// it every note: without capture, and with it.
async fn capture(table: &mut Table) {
    for (tracked, what) in [(false, "writes, untracked"), (true, "writes, captured")] {
        let mut conn = database(tracked).await;
        let visits = Visits::watch(&mut conn).await;
        let since = Instant::now();
        write_books(&mut conn, 1, table.rows).await;
        run(&mut conn, "UPDATE books SET year = year + 1").await;
        run(&mut conn, "DELETE FROM books").await;
        table.add(what, visits.take(), since);
    }
}

/// Rows written on one replica since its last collect, collected in steps and applied on another
/// in parts, where both hold as many rows already.
async fn collect_and_apply(table: &mut Table) {
    let rows = table.rows;
    let replica = Replica::new(registry());
    let (mut a, mut b) = (database(true).await, database(true).await);
    write_books(&mut a, 1, rows).await;
    collect(&replica, &mut a).await;
    let first = drain(&replica, &mut a).await;
    apply(&replica, &mut b, &first).await;
    write_books(&mut a, rows / 2 + 1, rows).await;
    let visits = Visits::watch(&mut a).await;
    let since = Instant::now();
    collect(&replica, &mut a).await;
    table.add("collect", visits.take(), since);
    let changes = drain(&replica, &mut a).await;
    let visits = Visits::watch(&mut b).await;
    let since = Instant::now();
    apply(&replica, &mut b, &changes).await;
    table.add("apply", visits.take(), since);
    assert_eq!(
        count(&mut b, "SELECT count(*) FROM notes").await,
        i64::from(rows)
    );
}

/// Marks of one book, each identified by its book and a hash of its text, as an application
/// keeps a reader's highlights.
fn marks_registry() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id").field("title"),
        Collection::minted("marks", "marks", "id")
            .identity(&["book_id", "hash"])
            .owner("book_id", "books")
            .field("hash")
            .field("text"),
    ])
    .unwrap()
}

async fn marks_database(replica: &Replica) -> SqliteConnection {
    let mut conn = SqliteConnectOptions::from_str("sqlite::memory:")
        .unwrap()
        .foreign_keys(true)
        .connect()
        .await
        .unwrap();
    for sql in [
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)",
        "CREATE TABLE marks (
            id INTEGER PRIMARY KEY,
            book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
            hash TEXT NOT NULL,
            text TEXT,
            UNIQUE (book_id, hash))",
    ] {
        run(&mut conn, sql).await;
    }
    replica.install(&mut conn).await.unwrap();
    conn
}

async fn write_marks(conn: &mut SqliteConnection, from: u32, rows: u32) {
    let last = from + rows - 1;
    run(
        conn,
        &format!(
            "WITH RECURSIVE n(x) AS (SELECT {from} UNION ALL SELECT x + 1 FROM n WHERE x < {last})
             INSERT INTO marks (book_id, hash, text)
             SELECT 1, printf('%016x', x * 2654435761), 'Passage ' || x FROM n"
        ),
    )
    .await;
}

/// As [`collect_and_apply`], for marks all under one book.
async fn one_owner(table: &mut Table) {
    let rows = table.rows;
    let replica = Replica::new(marks_registry());
    let (mut a, mut b) = (
        marks_database(&replica).await,
        marks_database(&replica).await,
    );
    run(
        &mut a,
        "INSERT INTO books (id, title) VALUES (1, 'Middlemarch')",
    )
    .await;
    write_marks(&mut a, 1, rows).await;
    collect(&replica, &mut a).await;
    let first = drain(&replica, &mut a).await;
    apply(&replica, &mut b, &first).await;
    write_marks(&mut a, rows + 1, rows).await;
    let visits = Visits::watch(&mut a).await;
    let since = Instant::now();
    collect(&replica, &mut a).await;
    table.add("collect, under one owner", visits.take(), since);
    let changes = drain(&replica, &mut a).await;
    let visits = Visits::watch(&mut b).await;
    let since = Instant::now();
    apply(&replica, &mut b, &changes).await;
    table.add("apply, under one owner", visits.take(), since);
    assert_eq!(
        count(&mut b, "SELECT count(*) FROM marks").await,
        i64::from(rows * 2)
    );
}

/// A server that takes large envelopes and pages of any number of them.
fn server() -> Server {
    let server = Server::new();
    server.with(|s| {
        s.caps.max_page_batches = None;
        s.caps.max_batch_bytes = Some(1 << 22);
    });
    server
}

/// A new library, and the credentials of a second device in it.
async fn library(server: &Server) -> (Credentials, Credentials) {
    let made = create_library(server, now).await.unwrap();
    let joined = join_library(server, &made.recovery_code(), now)
        .await
        .unwrap();
    (made, joined)
}

/// A device sending its rows to the server, and a second device joining from the server's log.
async fn send_and_join(table: &mut Table) {
    let server = server();
    let (made, joined) = library(&server).await;
    let mut a = Peer::new(made).await;
    write_books(&mut a.conn, 1, table.rows).await;
    let visits = Visits::watch(&mut a.conn).await;
    let since = Instant::now();
    a.sync(&server).await.unwrap();
    table.add("send to the server", visits.take(), since);
    let mut b = Peer::new(joined).await;
    let visits = Visits::watch(&mut b.conn).await;
    let since = Instant::now();
    b.sync(&server).await.unwrap();
    table.add("join from the log", visits.take(), since);
    assert_eq!(
        count(&mut b.conn, "SELECT count(*) FROM notes").await,
        i64::from(table.rows / 2)
    );
}

/// A write on one device until a second device holds it: the first device's sync, then the
/// second's, in a library both hold.
async fn sight(rows: u32) -> (Cost, Duration) {
    let server = server();
    let (made, joined) = library(&server).await;
    let (mut a, mut b) = (Peer::new(made).await, Peer::new(joined).await);
    write_books(&mut a.conn, 1, rows).await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    let (on_a, on_b) = (
        Visits::watch(&mut a.conn).await,
        Visits::watch(&mut b.conn).await,
    );
    let since = Instant::now();
    a.run("INSERT INTO books (title, year) VALUES ('Felix Holt', 1866)")
        .await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    let took = since.elapsed();
    let mut tally = on_a.take();
    for (text, cost) in on_b.take().0 {
        *tally.0.entry(text).or_default() += cost;
    }
    let held = count(
        &mut b.conn,
        "SELECT count(*) FROM books WHERE title = 'Felix Holt'",
    )
    .await;
    assert_eq!(held, 1);
    (tally.total(), took)
}

/// Only pages vary with the layout of the indexes. Keep the highest work counts for the
/// other metrics so even one extra scan shows up. Timings are descriptive only.
fn sight_cost(samples: &[Cost; 5]) -> Cost {
    let mut pages = samples.map(|c| c.pages);
    pages.sort_unstable();
    Cost {
        pages: pages[2],
        statements: samples.iter().map(|c| c.statements).max().unwrap(),
        steps: samples.iter().map(|c| c.steps).max().unwrap(),
        scanned: samples.iter().map(|c| c.scanned).max().unwrap(),
    }
}

#[test]
fn single_write_suppresses_page_outliers_but_keeps_repeated_growth_and_extra_scans() {
    let mut samples = [790, 772, 778, 772, 784].map(|pages| Cost {
        pages,
        ..Cost::default()
    });
    samples[0].scanned = 1;
    assert_eq!(sight_cost(&samples).pages, 778);
    assert_eq!(sight_cost(&samples).scanned, 1);
    samples[1].pages = 790;
    samples[3].pages = 790;
    assert_eq!(sight_cost(&samples).pages, 790);
}

async fn single_write(table: &mut Table, baseline: bool) {
    let (cost, took) = if baseline {
        let mut samples = [Cost::default(); 5];
        let mut times = [Duration::ZERO; 5];
        for (cost, time) in samples.iter_mut().zip(&mut times) {
            (*cost, *time) = sight(table.rows).await;
        }
        table.notes.push(format!(
            "Single write pages across five libraries: {:?}",
            samples.map(|c| c.pages)
        ));
        times.sort_unstable();
        (sight_cost(&samples), times[2])
    } else {
        sight(table.rows).await
    };
    table.lines.push(Line {
        what: "a write, until another device holds it".into(),
        rows: table.rows,
        cost,
        took,
    });
}

/// The work of a sync that sends `books` books again, each made after one deleted since, whose title
/// the server no longer takes, and the envelopes it appends.
async fn send_past_long_titles(books: u32) -> (Tally, usize) {
    let server = server();
    let (made, _) = library(&server).await;
    let id = made.library_id();
    let mut a = Peer::new(made).await;
    a.run(&format!(
        "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < 2 * {books})
         INSERT INTO books (title, year)
         SELECT iif(x % 2, hex(zeroblob(2500)), 'Romola'), 1863 FROM n"
    ))
    .await;
    a.sync(&server).await.unwrap();
    a.run("DELETE FROM books WHERE title <> 'Romola'").await;
    a.sync(&server).await.unwrap();
    server.with(|s| s.caps.max_batch_bytes = Some(4096));
    a.replica.resend(&mut a.conn).await.unwrap();
    let before = server.log(id).len();
    let visits = Visits::watch(&mut a.conn).await;
    a.sync(&server).await.unwrap();
    (visits.take(), server.log(id).len() - before)
}

/// Values too long for the server give way together, though changes that are sent lie between
/// them: the work of sending past them grows with their number and not its square, and what lies
/// between them does not go out in an envelope for each.
#[tokio::test]
async fn sending_past_values_that_give_way_takes_work_in_proportion() {
    let (few, _) = send_past_long_titles(200).await;
    let (many, appended) = send_past_long_titles(400).await;
    let (steps, more) = (few.total().steps, many.total().steps);
    assert!(
        more < 3 * steps && appended < 100,
        "{steps} steps for 200, {more} for 400 in {appended} envelopes:\n{}",
        many.busiest(6)
    );
}

/// The memory SQLite holds in this process, in bytes.
fn sqlite_memory() -> i64 {
    // SAFETY: a counter SQLite keeps for the process; reading it has no precondition.
    unsafe { libsqlite3_sys::sqlite3_memory_used() }
}

/// [`LIBRARIES`] libraries on one device, each synced and holding the rows: all opened at once,
/// then each synced with nothing to send or receive.
async fn idle_libraries(table: &mut Table) {
    let dir = scratch(&format!("speed-idle-{}", table.rows));
    let server = server();
    let (made, _) = library(&server).await;
    let first = dir.join("first.db");
    let mut a = Peer::new_at(&first, made.clone()).await;
    write_books(&mut a.conn, 1, table.rows).await;
    a.sync(&server).await.unwrap();
    a.conn.close().await.unwrap();
    let paths: Vec<PathBuf> = (0..LIBRARIES)
        .map(|i| {
            let path = dir.join(format!("{i}.db"));
            std::fs::copy(&first, &path).unwrap();
            path
        })
        .collect();
    let before = sqlite_memory();
    let mut open = Vec::new();
    let mut tally = Tally::default();
    let since = Instant::now();
    for path in &paths {
        let (conn, replica, visits) = opened(path).await;
        merge(&mut tally, visits.take());
        open.push((conn, replica, visits));
    }
    table.add(&format!("open {LIBRARIES} libraries at once"), tally, since);
    table.notes.push(format!(
        "{LIBRARIES} libraries of {} rows open at once: SQLite holds {:.1} MB more",
        table.rows,
        (sqlite_memory() - before) as f64 / 1e6
    ));
    let mut tally = Tally::default();
    let since = Instant::now();
    for (conn, replica, visits) in &mut open {
        let report = sync(conn, replica, &server, &made, now).await.unwrap();
        assert_eq!((report.sent, report.received), (0, 0));
        merge(&mut tally, visits.take());
    }
    table.add(&format!("sync {LIBRARIES} idle libraries"), tally, since);
    drop(open);
    let _ = std::fs::remove_dir_all(&dir);
}

async fn opened(path: &Path) -> (SqliteConnection, Replica, Visits) {
    let mut conn = SqliteConnectOptions::new()
        .filename(path)
        .foreign_keys(true)
        .connect()
        .await
        .unwrap();
    let visits = Visits::watch(&mut conn).await;
    let replica = Replica::new(registry());
    replica.install(&mut conn).await.unwrap();
    (conn, replica, visits)
}

fn merge(into: &mut Tally, from: Tally) {
    for (text, cost) in from.0 {
        *into.0.entry(text).or_default() += cost;
    }
}

/// Series sharing a code in pairs, each with a volume, installed without an identity and then
/// with one over the code, in steps, until the pairs are joined.
async fn identity(table: &mut Table) {
    fn series(identity: bool) -> Registry {
        let series = Collection::minted("series", "series", "id")
            .field("code")
            .field("name");
        Registry::new(vec![
            if identity {
                series.identity(&["code"])
            } else {
                series
            },
            Collection::minted("volumes", "volumes", "id")
                .owner("series_id", "series")
                .field("title"),
        ])
        .unwrap()
    }
    let mut conn = SqliteConnectOptions::from_str("sqlite::memory:")
        .unwrap()
        .foreign_keys(true)
        .connect()
        .await
        .unwrap();
    let last = table.rows / 2;
    for sql in [
        "CREATE TABLE series (id INTEGER PRIMARY KEY, code TEXT, name TEXT)".to_string(),
        "CREATE TABLE volumes (
            id INTEGER PRIMARY KEY,
            series_id INTEGER NOT NULL REFERENCES series(id) ON DELETE CASCADE,
            title TEXT)"
            .into(),
        "CREATE INDEX volumes_series ON volumes (series_id)".into(),
        format!(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < {last})
             INSERT INTO series (id, code, name) SELECT x, 'c' || (x / 2), 'Middlemarch ' || x
             FROM n"
        ),
        "INSERT INTO volumes (series_id, title) SELECT id, 'Book ' || id FROM series".into(),
    ] {
        run(&mut conn, &sql).await;
    }
    let before = Replica::new(series(false));
    before.install(&mut conn).await.unwrap();
    collect(&before, &mut conn).await;
    drain(&before, &mut conn).await;
    let visits = Visits::watch(&mut conn).await;
    let since = Instant::now();
    let replica = Replica::new(series(true));
    let mut step = replica.install_step(&mut conn, COLLECT_ROWS).await.unwrap();
    while step.more {
        step = replica.collect_step(&mut conn, COLLECT_ROWS).await.unwrap();
    }
    table.add("an identity declared, in steps", visits.take(), since);
    assert_eq!(
        count(&mut conn, "SELECT count(*) FROM series").await,
        i64::from(last / 2 + 1)
    );
}

/// A file of as many KiB as the table's rows, sealed, then opened and checked against its
/// reference.
fn files(table: &mut Table) {
    let keys = LibraryKeys::generate().unwrap();
    let bytes: Vec<u8> = (0..table.rows as usize * 1024)
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
        .collect();
    let since = Instant::now();
    let file = FileRef::of(&bytes);
    let mut sealer = FileSealer::new(&keys, file).unwrap();
    let count = sealer.layout().chunk_count();
    let mut chunks = BTreeMap::new();
    let mut rest = &bytes[..];
    loop {
        while let Some(chunk) = sealer.next_chunk().unwrap() {
            chunks.insert(chunk.index, chunk.bytes);
        }
        if rest.is_empty() && chunks.len() as u64 == count {
            break;
        }
        let took = sealer.feed(rest).unwrap();
        rest = &rest[took..];
    }
    sealer.finish().unwrap();
    let sealed = since.elapsed();
    let since = Instant::now();
    let opener = FileOpener::new(&keys, file).unwrap();
    let mut hasher = FileHasher::new();
    for (index, stored) in &chunks {
        hasher.update(&opener.open(*index, stored).unwrap());
    }
    hasher.verify(&file).unwrap();
    let opened = since.elapsed();
    for (what, took) in [
        ("a file of as many KiB, sealed", sealed),
        ("a file of as many KiB, opened", opened),
    ] {
        table.lines.push(Line {
            what: what.into(),
            rows: table.rows,
            cost: Cost::default(),
            took,
        });
    }
}

/// Every scenario at `rows` rows.
async fn scenarios(rows: u32, baseline: bool) -> Table {
    let mut table = Table {
        rows,
        lines: Vec::new(),
        notes: Vec::new(),
    };
    capture(&mut table).await;
    collect_and_apply(&mut table).await;
    one_owner(&mut table).await;
    send_and_join(&mut table).await;
    identity(&mut table).await;
    single_write(&mut table, baseline).await;
    idle_libraries(&mut table).await;
    files(&mut table);
    table
}

fn load() -> String {
    std::fs::read_to_string("/proc/loadavg")
        .map(|s| s.split_whitespace().take(3).collect::<Vec<_>>().join(" "))
        .unwrap_or_else(|_| "unknown".into())
}

fn machine() -> String {
    let cpu = std::fs::read_to_string("/proc/cpuinfo")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("model name"))
                .and_then(|l| l.split(':').nth(1))
                .map(|m| m.trim().to_string())
        })
        .unwrap_or_else(|| std::env::consts::ARCH.into());
    let threads = std::thread::available_parallelism().map_or(0, |n| n.get());
    let build = if cfg!(debug_assertions) {
        "test profile, not optimised for speed"
    } else {
        "release"
    };
    format!("{cpu}, {threads} threads; {build} build")
}

fn print(tables: &[Table], started: &str) {
    println!(
        "\n{:<44} {:>7} {:>10} {:>11} {:>13} {:>11} {:>11}",
        "scenario", "rows", "ms", "statements", "steps", "scanned", "pages"
    );
    for table in tables {
        for l in &table.lines {
            println!(
                "{:<44} {:>7} {:>10.1} {:>11} {:>13} {:>11} {:>11}",
                l.what,
                l.rows,
                l.took.as_secs_f64() * 1000.0,
                l.cost.statements,
                l.cost.steps,
                l.cost.scanned,
                l.cost.pages
            );
        }
    }
    for table in tables {
        for note in &table.notes {
            println!("{note}");
        }
    }
    println!(
        "{}; load average {started} at the start, {} at the end",
        machine(),
        load()
    );
}

/// The table at `SPEED_ROWS` rows, by default 1,000 and 20,000: `make speed-bench`.
#[tokio::test]
#[ignore = "a benchmark: make speed-bench"]
async fn speed_table() {
    let started = load();
    let sizes: Vec<u32> = std::env::var("SPEED_ROWS")
        .ok()
        .map(|s| s.split(',').filter_map(|n| n.trim().parse().ok()).collect())
        .unwrap_or_else(|| vec![1_000, 20_000]);
    let mut tables = Vec::new();
    for rows in sizes {
        tables.push(scenarios(rows, false).await);
    }
    print(&tables, &started);
}

fn baseline_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/speed/baseline.json")
}

/// Whether `SPEED_RECORD` asks to record the counts. A value it does not know fails, rather than
/// checking the counts when recording them was meant.
fn recording() -> bool {
    match std::env::var("SPEED_RECORD").as_deref() {
        Err(_) | Ok("" | "0" | "false" | "no") => false,
        Ok("1" | "true" | "yes") => true,
        Ok(other) => {
            panic!("SPEED_RECORD={other:?}: 1 records the counts, 0 or nothing checks them")
        }
    }
}

/// The counts at [`BASELINE_ROWS`] rows stay within the baseline: `make speed`, part of
/// `make release-check`.
#[tokio::test]
#[ignore = "the speed ratchet: make speed"]
async fn speed_counts_stay_within_the_baseline() {
    let record = recording();
    let started = load();
    let table = scenarios(BASELINE_ROWS, true).await;
    let counted: BTreeMap<&str, Cost> = table
        .lines
        .iter()
        .filter(|l| l.cost != Cost::default())
        .map(|l| (l.what.as_str(), l.cost))
        .collect();
    print(std::slice::from_ref(&table), &started);
    let path = baseline_path();
    if record {
        let scenarios: serde_json::Map<String, serde_json::Value> = counted
            .iter()
            .map(|(what, c)| {
                (
                    (*what).to_string(),
                    serde_json::json!({
                        "statements": c.statements,
                        "steps": c.steps,
                        "scanned": c.scanned,
                        "pages": c.pages,
                    }),
                )
            })
            .collect();
        let recorded = serde_json::json!({
            "rows": BASELINE_ROWS,
            "scenarios": scenarios,
        });
        let text = serde_json::to_string_pretty(&recorded).unwrap();
        std::fs::write(&path, text + "\n").unwrap();
        println!("{} rewritten", path.display());
        return;
    }
    let recorded: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(&path).expect("the baseline; SPEED_RECORD=1 writes it"),
    )
    .unwrap();
    assert_eq!(recorded["rows"], BASELINE_ROWS);
    let mut worse = Vec::new();
    let mut better = Vec::new();
    let empty = serde_json::Map::new();
    let scenarios = recorded["scenarios"].as_object().unwrap_or(&empty);
    for (what, now) in &counted {
        let Some(was) = scenarios.get(*what) else {
            worse.push(format!("{what}: not in the baseline"));
            continue;
        };
        for (name, now) in [
            ("statements", now.statements),
            ("steps", now.steps),
            ("scanned", now.scanned),
            ("pages", now.pages),
        ] {
            let Some(was) = was[name].as_u64() else {
                worse.push(format!("{what} {name}: not in the baseline"));
                continue;
            };
            let delta = format!("{what} {name}: {now}, baseline {was}");
            if now * 100 > was * (100 + ABOVE) + 100 {
                worse.push(delta);
            } else if now * 100 + 100 < was * (100 - BELOW) {
                better.push(delta);
            }
        }
    }
    for what in scenarios.keys() {
        if !counted.contains_key(what.as_str()) {
            worse.push(format!("{what}: in the baseline, not measured now"));
        }
    }
    assert!(
        worse.is_empty() && better.is_empty(),
        "counts moved past the baseline:\n  {}\n(a change that moves them on purpose records them: \
         make speed SPEED_RECORD=1)",
        worse
            .iter()
            .chain(&better)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n  ")
    );
}
