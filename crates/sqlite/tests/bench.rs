//! How long the kernel takes over a large library, printed as a table so runs can be compared:
//! `make bench`. Ignored by default; meaningful only in a release build. One test that is not
//! ignored checks, by counting statements and SQLite's work rather than time, that a small batch
//! costs no more in a large library than in a small one, with a field naming files or without,
//! and the questions about files neither.

mod support;

use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use fongo_sync_sqlite::core::{Change, DELETED, Gid, Hlc, Value};
use fongo_sync_sqlite::{COLLECT_ROWS, Collection, Registry, Replica};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{AssertSqlSafe, ConnectOptions, SqliteConnection};
use support::statements::Statements;

const ROWS: i64 = 50_000;
const DIRTY: i64 = 3_000;
const GROUP: u8 = 200;

const SCHEMA: &[&str] = &[
    "CREATE TABLE books (
        id INTEGER PRIMARY KEY, title TEXT, isbn TEXT UNIQUE, year INTEGER, pages INTEGER,
        cover BLOB)",
    "CREATE TABLE notes (
        id INTEGER PRIMARY KEY,
        book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
        body TEXT)",
    "CREATE INDEX notes_book ON notes (book_id)",
    "CREATE TABLE tags (
        book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
        tag TEXT NOT NULL,
        note TEXT,
        PRIMARY KEY (book_id, tag))",
];

fn registry() -> Registry {
    registry_with(false)
}

/// The registry, with books naming a cover file or not.
fn registry_with(files: bool) -> Registry {
    let mut books = Collection::minted("books", "books", "id")
        .field("title")
        .field("isbn")
        .field("year")
        .field("pages")
        .identity(&["isbn"]);
    if files {
        books = books.file("cover");
    }
    Registry::new(vec![
        books,
        Collection::minted("notes", "notes", "id")
            .owner("book_id", "books")
            .field("body"),
        Collection::natural("tags", "tags", &["book_id", "tag"])
            .owner("book_id", "books")
            .field("tag")
            .field("note"),
    ])
    .unwrap()
}

async fn database() -> SqliteConnection {
    let mut conn = SqliteConnectOptions::from_str("sqlite::memory:")
        .unwrap()
        .foreign_keys(true)
        .connect()
        .await
        .unwrap();
    for sql in SCHEMA {
        sqlx::query(*sql).execute(&mut conn).await.unwrap();
    }
    conn
}

async fn run(conn: &mut SqliteConnection, sql: &str) {
    sqlx::query(AssertSqlSafe(sql)).execute(conn).await.unwrap();
}

async fn drain(replica: &Replica, conn: &mut SqliteConnection) -> Vec<Change> {
    let outbox = replica.outbox(conn, u32::MAX).await.unwrap();
    replica.acknowledge(conn, outbox.through).await.unwrap();
    outbox.changes
}

/// SQL for a file reference of a few bytes whose hash is `x`, an integer expression.
fn cover(x: &str) -> String {
    format!("unhex('01' || printf('%064x', {x}) || '05')")
}

struct Table(Vec<(String, Duration)>);

impl Table {
    fn time(&mut self, what: &str, started: Instant) {
        self.0.push((what.to_string(), started.elapsed()));
    }
}

/// Two replicas of a library of `books` books, each with a note and a tag, the second made by
/// applying what the first sent.
async fn library(replica: &Replica, books: i64) -> (SqliteConnection, SqliteConnection) {
    let mut a = database().await;
    run(
        &mut a,
        &format!(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < {books})
             INSERT INTO books (title, isbn, year, pages, cover)
             SELECT 'title ' || x, 'isbn ' || x, x, x, {} FROM n",
            cover("x")
        ),
    )
    .await;
    run(
        &mut a,
        "INSERT INTO notes (book_id, body) SELECT id, 'note' FROM books",
    )
    .await;
    run(
        &mut a,
        "INSERT INTO tags (book_id, tag) SELECT id, 'read' FROM books",
    )
    .await;
    replica.install(&mut a).await.unwrap();
    replica.collect(&mut a).await.unwrap();
    let all = drain(replica, &mut a).await;
    let mut b = database().await;
    replica.install(&mut b).await.unwrap();
    replica.apply(&mut b, &all).await.unwrap();
    (a, b)
}

/// A few edits of every kind the first replica makes, as one batch.
async fn small_batch(replica: &Replica, a: &mut SqliteConnection) -> Vec<Change> {
    run(
        a,
        &format!(
            "UPDATE books SET title = title || '!', cover = {} WHERE id IN (2, 3)",
            cover("id + 1000000")
        ),
    )
    .await;
    run(
        a,
        "INSERT INTO notes (book_id, body) VALUES (4, 'more'), (5, 'more')",
    )
    .await;
    run(a, "DELETE FROM books WHERE id = 6").await;
    run(a, "INSERT INTO tags (book_id, tag) VALUES (7, 'new')").await;
    run(a, "UPDATE tags SET note = 'n' WHERE book_id = 8").await;
    replica.collect(a).await.unwrap();
    drain(replica, a).await
}

/// Counts SQLite's virtual machine work on a connection, in units of 64 instructions.
async fn count_work(conn: &mut SqliteConnection) -> Arc<AtomicU64> {
    let work = Arc::new(AtomicU64::new(0));
    let counter = work.clone();
    let mut handle = support::lock(conn).await;
    handle.set_progress_handler(64, move || {
        counter.fetch_add(1, Ordering::Relaxed);
        true
    });
    work
}

/// Every statement in `texts` looks kernel tables up by an index, but for the marks of what to
/// collect and what waits, which are as long as the work they stand for, and a test for any pin.
async fn indexed(conn: &mut SqliteConnection, texts: &std::collections::BTreeSet<String>) {
    for text in texts.iter().filter(|t| !t.starts_with("--")) {
        let detail: Vec<String> = support::rows(conn, &format!("EXPLAIN QUERY PLAN {text}"), &[])
            .await
            .into_iter()
            .map(|row| format!("{:?}", row[3]))
            .collect();
        let scans: Vec<&String> = detail
            .iter()
            .filter(|d| d.contains("SCAN") && d.contains("fongo_"))
            .filter(|d| !d.contains("fongo_dirty") && !d.contains("fongo_held"))
            .filter(|_| !text.starts_with("SELECT 1 FROM main.fongo_pins LIMIT 1"))
            .collect();
        assert!(
            scans.is_empty(),
            "{text} reads a whole kernel table: {detail:?}"
        );
    }
}

/// Statements and work of applying a small batch, then collecting a one-row edit, then applying
/// the deletion of a book with a note, both edited here, while an edit of every book waits to be
/// sent, in a library of `books` books.
async fn small_costs(books: i64, files: bool) -> [(u64, u64); 3] {
    // Lost work asked for, which costs an apply of a deletion more.
    let asks = registry_with(files).collections().to_vec().into_iter();
    let asks = asks.map(|c| c.field_reporting_conflicts("$deleted"));
    let replica = Replica::new(Registry::new(asks.collect()).unwrap());
    let (mut a, mut b) = library(&replica, books).await;
    let batch = small_batch(&replica, &mut a).await;
    let statements = Statements::watch(&mut b).await;
    let work = count_work(&mut b).await;
    replica.apply(&mut b, &batch).await.unwrap();
    let applied = (statements.count(), work.swap(0, Ordering::Relaxed));
    let mut texts = statements.texts();
    run(&mut b, "UPDATE books SET year = 1871 WHERE id = 9").await;
    statements.reset();
    replica.collect(&mut b).await.unwrap();
    let collected = (statements.count(), work.load(Ordering::Relaxed));
    texts.extend(statements.texts());

    run(&mut b, "UPDATE books SET pages = pages + 1").await;
    let book = "(SELECT id FROM books WHERE isbn = 'isbn 10')";
    run(
        &mut b,
        &format!("UPDATE notes SET body = 'mine' WHERE book_id = {book}"),
    )
    .await;
    replica.collect(&mut b).await.unwrap();
    run(&mut a, &format!("DELETE FROM books WHERE id = {book}")).await;
    replica.collect(&mut a).await.unwrap();
    let deletion = drain(&replica, &mut a).await;
    statements.reset();
    work.store(0, Ordering::Relaxed);
    let lost = replica.apply(&mut b, &deletion).await.unwrap().conflicts;
    let deleted = (statements.count(), work.load(Ordering::Relaxed));
    assert_eq!(lost.len(), 2, "the book and its note: {lost:?}");
    texts.extend(statements.texts());
    indexed(&mut b, &texts).await;
    [applied, collected, deleted]
}

#[tokio::test]
async fn a_small_batch_costs_no_more_in_a_larger_library() {
    for files in [false, true] {
        let small = small_costs(500, files).await;
        let large = small_costs(4_000, files).await;
        let asked = ["apply", "collect", "apply a deletion of rows edited here"];
        for ((what, s), l) in asked.iter().zip(small).zip(large) {
            eprintln!(
                "{what}, files {files}: {} statements, work {}; then {} and {}",
                s.0, s.1, l.0, l.1
            );
            assert!(l.0 <= s.0 + 10, "{what}: {} statements, then {}", s.0, l.0);
            assert!(
                l.1 <= s.1 + s.1 / 2 + 10,
                "{what}: work {}, then {}",
                s.1,
                l.1
            );
        }
    }
}

/// Statements and work of each question about files, and of a step clearing the files of 20
/// books deleted, in a library of `books` books with a cover each.
async fn file_costs(books: i64) -> Vec<(u64, u64)> {
    let replica = Replica::new(registry_with(true));
    let (mut a, mut b) = library(&replica, books).await;
    run(&mut a, "DELETE FROM books WHERE id BETWEEN 100 AND 119").await;
    replica.collect(&mut a).await.unwrap();
    let deleted = drain(&replica, &mut a).await;
    replica.apply(&mut b, &deleted).await.unwrap();
    let asked: Vec<fongo_sync_sqlite::ContentHash> = (0..10u8)
        .map(|i| fongo_sync_sqlite::FileRef::of(&[i]).hash)
        .collect();
    let statements = Statements::watch(&mut b).await;
    let work = count_work(&mut b).await;
    let mut costs = Vec::new();
    let mut texts = std::collections::BTreeSet::new();
    for what in 0..4 {
        statements.reset();
        work.store(0, Ordering::Relaxed);
        match what {
            0 => drop(replica.refers(&mut b, &asked).await.unwrap()),
            1 => {
                // Every page, the costliest kept: a late one must cost what the first does.
                let (mut from, mut most, mut first, mut listed) = (None, (0, 0), None, 0);
                loop {
                    statements.reset();
                    work.store(0, Ordering::Relaxed);
                    let page = replica.files(&mut b, from.as_ref(), 10).await.unwrap();
                    let cost = (statements.count(), work.load(Ordering::Relaxed));
                    texts.extend(statements.texts());
                    listed += page.files.len();
                    let first = *first.get_or_insert(cost);
                    assert!(
                        cost.0 <= first.0 + 2 && cost.1 <= first.1 + first.1 / 2 + 10,
                        "a page after {listed} references costs {cost:?}, the first {first:?}"
                    );
                    most = most.max(cost);
                    match page.next {
                        Some(next) => from = Some(next),
                        None => break,
                    }
                }
                assert_eq!(listed, books as usize);
                costs.push(most);
                continue;
            }
            2 => drop(replica.files_to_claim(&mut b).await.unwrap()),
            _ => {
                let step = replica
                    .purge_step(&mut b, u64::MAX, None, 100)
                    .await
                    .unwrap();
                assert_eq!((step.examined, step.cleared), (20, 20), "{step:?}");
            }
        }
        costs.push((statements.count(), work.load(Ordering::Relaxed)));
        texts.extend(statements.texts());
    }
    indexed(&mut b, &texts).await;
    costs
}

#[tokio::test]
async fn questions_about_files_cost_no_more_in_a_larger_library() {
    let small = file_costs(500).await;
    let large = file_costs(4_000).await;
    for ((what, s), l) in ["refers", "files, any page", "files_to_claim", "purge_step"]
        .iter()
        .zip(small)
        .zip(large)
    {
        eprintln!(
            "{what}: {} statements, work {}; then {} and {}",
            s.0, s.1, l.0, l.1
        );
        assert!(l.0 <= s.0 + 10, "{what}: {} statements, then {}", s.0, l.0);
        assert!(
            l.1 <= s.1 + s.1 / 2 + 10,
            "{what}: work {}, then {}",
            s.1,
            l.1
        );
    }
}

/// Statements and work of an operation, with the statements it ran most for a failure message.
struct Cost {
    statements: u64,
    work: u64,
    busiest: String,
}

impl Cost {
    fn of(statements: &Statements, work: &AtomicU64) -> Cost {
        let cost = Cost {
            statements: statements.count(),
            work: work.swap(0, Ordering::Relaxed),
            busiest: statements.busiest(8),
        };
        statements.reset();
        cost
    }
}

/// Fails unless `large`, for `times` as much, costs about `times` as much as `small`.
fn near_linear(what: &str, times: u64, small: &Cost, large: &Cost) {
    eprintln!(
        "{what}: {} statements, work {}; {times} times as much: {} and {}",
        small.statements, small.work, large.statements, large.work
    );
    assert!(
        large.statements <= small.statements * times * 11 / 10 + 50,
        "{what}: {} statements, then {} for {times} times as much. The most run:\n{}",
        small.statements,
        large.statements,
        large.busiest
    );
    assert!(
        large.work <= small.work * times * 3 / 2 + 50,
        "{what}: work {}, then {} for {times} times as much. The most run:\n{}",
        small.work,
        large.work,
        large.busiest
    );
}

/// Collecting and applying `n` natural children of one parent, which share the first part of
/// their key.
async fn children_costs(n: u32) -> [Cost; 2] {
    let replica = Replica::new(registry());
    let (mut a, mut b) = library(&replica, 10).await;
    run(
        &mut a,
        &format!(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < {n})
             INSERT INTO tags (book_id, tag) SELECT 2, 'tag ' || x FROM n"
        ),
    )
    .await;
    let (sa, wa) = (Statements::watch(&mut a).await, count_work(&mut a).await);
    replica.collect(&mut a).await.unwrap();
    let collected = Cost::of(&sa, &wa);
    let tags = drain(&replica, &mut a).await;
    let (sb, wb) = (Statements::watch(&mut b).await, count_work(&mut b).await);
    replica.apply(&mut b, &tags).await.unwrap();
    [collected, Cost::of(&sb, &wb)]
}

#[tokio::test]
async fn natural_children_of_one_parent_cost_in_proportion_to_their_number() {
    let small = children_costs(150).await;
    let large = children_costs(600).await;
    for ((what, s), l) in ["collect", "apply"].iter().zip(&small).zip(&large) {
        near_linear(what, 4, s, l);
    }
}

/// Applying one change to a member of `size` entities found to be one, then collecting an edit to
/// the group's row. Forming the group is not counted: each entity's clashes are asked of every
/// other, so the rows read grow as the square of the entities that clash at once.
async fn group_costs(size: u8) -> [Cost; 2] {
    let replica = Replica::new(registry());
    let mut c = database().await;
    replica.install(&mut c).await.unwrap();
    let at = |n: u32| Hlc {
        wall_ms: 1_700_000_000_000,
        counter: n,
        node: Gid([1; 16]),
    };
    let mut group = Vec::new();
    for i in 0..size {
        let n = u32::from(i) * 3;
        for (field, value, k) in [
            (DELETED, Value::Int(0), n),
            ("title", Value::Text(format!("copy {i}")), n + 1),
            ("isbn", Value::Text("one".into()), n + 2),
        ] {
            group.push(Change {
                collection: "books".into(),
                gid: Gid([i; 16]),
                field: field.into(),
                value,
                clock: at(k),
            });
        }
    }
    replica.apply(&mut c, &group).await.unwrap();
    let (st, work) = (Statements::watch(&mut c).await, count_work(&mut c).await);
    let one = Change {
        collection: "books".into(),
        gid: Gid([size / 2; 16]),
        field: "title".into(),
        value: Value::Text("the one".into()),
        clock: at(10_000),
    };
    replica.apply(&mut c, &[one]).await.unwrap();
    let applied = Cost::of(&st, &work);
    run(&mut c, "UPDATE books SET year = 1871").await;
    st.reset();
    replica.collect(&mut c).await.unwrap();
    [applied, Cost::of(&st, &work)]
}

#[tokio::test]
async fn a_group_costs_in_proportion_to_its_members() {
    let small = group_costs(40).await;
    let large = group_costs(160).await;
    for ((what, s), l) in ["apply to a member", "collect the row"]
        .iter()
        .zip(&small)
        .zip(&large)
    {
        near_linear(what, 4, s, l);
    }
}

/// Books, and chapters owned by a book and identity keyed by it and their name.
fn chapters_registry() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id").field("title"),
        Collection::minted("chapters", "chapters", "id")
            .owner("book_id", "books")
            .field("name")
            .identity(&["book_id", "name"]),
    ])
    .unwrap()
}

async fn chapters_database(replica: &Replica) -> SqliteConnection {
    let mut conn = SqliteConnectOptions::from_str("sqlite::memory:")
        .unwrap()
        .foreign_keys(true)
        .connect()
        .await
        .unwrap();
    run(
        &mut conn,
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)",
    )
    .await;
    run(
        &mut conn,
        "CREATE TABLE chapters (
            id INTEGER PRIMARY KEY,
            book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
            name TEXT,
            UNIQUE (book_id, name))",
    )
    .await;
    replica.install(&mut conn).await.unwrap();
    conn
}

/// Collecting `n` chapters of one book inserted at once, applying them, then collecting and
/// applying an edit to one, with the time each of the four took.
async fn chapters_costs(n: u32) -> [(Cost, Duration); 4] {
    let replica = Replica::new(chapters_registry());
    let mut a = chapters_database(&replica).await;
    let mut b = chapters_database(&replica).await;
    run(&mut a, "INSERT INTO books (id, title) VALUES (1, 'a book')").await;
    replica.collect(&mut a).await.unwrap();
    let book = drain(&replica, &mut a).await;
    replica.apply(&mut b, &book).await.unwrap();
    let (sa, wa) = (Statements::watch(&mut a).await, count_work(&mut a).await);
    let (sb, wb) = (Statements::watch(&mut b).await, count_work(&mut b).await);
    let mut out = Vec::new();
    for edit in [
        format!(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < {n})
             INSERT INTO chapters (book_id, name) SELECT 1, 'chapter ' || x FROM n"
        ),
        "UPDATE chapters SET name = 'prelude' WHERE id = 1".to_string(),
    ] {
        run(&mut a, &edit).await;
        sa.reset();
        wa.swap(0, Ordering::Relaxed);
        let started = Instant::now();
        replica.collect(&mut a).await.unwrap();
        out.push((Cost::of(&sa, &wa), started.elapsed()));
        let changes = drain(&replica, &mut a).await;
        sb.reset();
        wb.swap(0, Ordering::Relaxed);
        let started = Instant::now();
        replica.apply(&mut b, &changes).await.unwrap();
        out.push((Cost::of(&sb, &wb), started.elapsed()));
    }
    out.try_into().map_err(|_| ()).unwrap()
}

const CHAPTERS: [&str; 4] = [
    "collect the chapters",
    "apply them",
    "collect an edit to one",
    "apply it",
];

/// Siblings under one owner differ in the rest of their identity key, so none clashes with
/// another, and inserting them at once costs in proportion to their number.
#[tokio::test]
async fn chapters_of_one_book_cost_in_proportion_to_their_number() {
    let small = chapters_costs(250).await;
    let large = chapters_costs(1_000).await;
    for ((what, s), l) in CHAPTERS.iter().zip(&small).zip(&large) {
        near_linear(what, 4, &s.0, &l.0);
    }
}

/// How SQLite answers the statements an edit to one chapter runs, in a library of 20,000 books
/// with a chapter each and 5,000 chapters of one book, printed: `make bench`.
#[tokio::test]
#[ignore = "a benchmark: make bench"]
async fn chapters_query_plans() {
    let replica = Replica::new(chapters_registry());
    let mut a = chapters_database(&replica).await;
    for sql in [
        "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < 20000)
         INSERT INTO books (id, title) SELECT x, 'title ' || x FROM n",
        "INSERT INTO chapters (book_id, name) SELECT id, 'chapter 1' FROM books",
        "WITH RECURSIVE n(x) AS (SELECT 2 UNION ALL SELECT x + 1 FROM n WHERE x < 5000)
         INSERT INTO chapters (book_id, name) SELECT 1, 'chapter ' || x FROM n",
    ] {
        run(&mut a, sql).await;
    }
    replica.collect(&mut a).await.unwrap();
    let statements = Statements::watch(&mut a).await;
    run(&mut a, "UPDATE chapters SET name = 'prelude' WHERE id = 3").await;
    replica.collect(&mut a).await.unwrap();
    println!("{} statements", statements.count());
    for text in statements.texts() {
        if !text.contains("fongo_shadow") || text.starts_with("--") {
            continue;
        }
        println!("{}", text.split_whitespace().collect::<Vec<_>>().join(" "));
        for row in support::rows(&mut a, &format!("EXPLAIN QUERY PLAN {text}"), &[]).await {
            println!("    {:?}", row[3]);
        }
    }
}

/// Pairs identity keyed by both their fields, and gids kept in another collection.
fn pairs_registry() -> Registry {
    Registry::new(vec![
        Collection::minted("others", "others", "id").field("a"),
        Collection::minted("pairs", "pairs", "id")
            .field("a")
            .field("b")
            .field("note")
            .identity(&["a", "b"]),
        Collection::minted("singles", "singles", "id")
            .field("a")
            .field("b")
            .field("note")
            .identity(&["a"]),
    ])
    .unwrap()
}

/// What applying an edit to the note of one pair costs, where `n` gids hold the value of one key
/// field, `common`, that the pair holds, and each another value of the other field: deleted
/// pairs, or gids kept in `others`. In `singles` the key is `a` alone.
async fn pair_edit_cost(n: u32, collection: &str, common: &str, deleted: bool) -> Cost {
    let replica = Replica::new(pairs_registry());
    let mut conn = SqliteConnectOptions::from_str("sqlite::memory:")
        .unwrap()
        .connect()
        .await
        .unwrap();
    run(&mut conn, "CREATE TABLE others (id INTEGER PRIMARY KEY, a)").await;
    run(
        &mut conn,
        "CREATE TABLE pairs (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, note)",
    )
    .await;
    run(
        &mut conn,
        "CREATE TABLE singles (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, note)",
    )
    .await;
    replica.install(&mut conn).await.unwrap();
    let at = |wall_ms: u64, counter: u32| Hlc {
        wall_ms: 1_700_000_000_000 + wall_ms,
        counter,
        node: Gid([1; 16]),
    };
    let change = |collection: &str, gid: Gid, field: &str, value: Value, clock: Hlc| Change {
        collection: collection.into(),
        gid,
        field: field.into(),
        value,
        clock,
    };
    let pair = Gid([1; 16]);
    let mut base = vec![
        change(collection, pair, DELETED, Value::Int(0), at(1, 0)),
        change(collection, pair, "a", Value::Int(1), at(1, 0)),
        change(collection, pair, "b", Value::Int(2), at(1, 0)),
    ];
    let other = if common == "a" { "b" } else { "a" };
    let held = if common == "a" { 1 } else { 2 };
    for k in 0..n {
        let mut bytes = [2; 16];
        bytes[12..].copy_from_slice(&k.to_be_bytes());
        let g = Gid(bytes);
        if deleted {
            base.push(change(collection, g, DELETED, Value::Int(1), at(2, k)));
        } else {
            base.push(change("others", g, "a", Value::Int(0), at(0, k)));
        }
        base.push(change(collection, g, common, Value::Int(held), at(1, k)));
        base.push(change(
            collection,
            g,
            other,
            Value::Int(100 + i64::from(k)),
            at(1, k),
        ));
    }
    replica.apply(&mut conn, &base).await.unwrap();
    let (st, work) = (
        Statements::watch(&mut conn).await,
        count_work(&mut conn).await,
    );
    let edit = change(collection, pair, "note", Value::Text("n".into()), at(3, 0));
    replica.apply(&mut conn, &[edit]).await.unwrap();
    Cost::of(&st, &work)
}

/// A key field many gids hold, though none can clash because they are deleted or kept
/// elsewhere, costs an edit to the pair nothing more as they grow, whether it is the key's first
/// field or its second.
#[tokio::test]
async fn an_edit_costs_the_same_however_many_unqualified_gids_hold_one_key_field() {
    for common in ["a", "b"] {
        for deleted in [true, false] {
            let small = pair_edit_cost(200, "pairs", common, deleted).await;
            let large = pair_edit_cost(4_000, "pairs", common, deleted).await;
            eprintln!(
                "common {common}, deleted {deleted}: {} statements, work {}; then {} and {}",
                small.statements, small.work, large.statements, large.work
            );
            assert!(
                large.statements <= small.statements && large.work <= small.work + 20,
                "common {common}, deleted {deleted}: {} statements, work {}, then {} and {}. The most run:\n{}",
                small.statements,
                small.work,
                large.statements,
                large.work,
                large.busiest
            );
        }
    }
}

/// Where the key is one field, every gid holding its value is an index row that the question
/// for the holders reads, though deleted or kept elsewhere: SQLite's work grows with them, in
/// the same few statements. Skipping them in the index would take a column of the facts saying
/// whether each gid is kept in the collection and not deleted there.
#[tokio::test]
async fn a_one_field_key_reads_every_holder_of_its_value_in_the_same_statements() {
    for deleted in [true, false] {
        let small = pair_edit_cost(200, "singles", "a", deleted).await;
        let large = pair_edit_cost(4_000, "singles", "a", deleted).await;
        eprintln!(
            "deleted {deleted}: {} statements, work {}; then {} and {}",
            small.statements, small.work, large.statements, large.work
        );
        assert_eq!(large.statements, small.statements);
        near_linear("an edit", 20, &small, &large);
    }
}

/// Books, and marks owned by a book: minted with an identity led by their book, or natural,
/// keyed by their book and a hash of their text.
fn marks_registry(natural: bool) -> Registry {
    let marks = if natural {
        Collection::natural("marks", "marks", &["book_id", "hash"])
    } else {
        Collection::minted("marks", "marks", "id").identity(&["book_id", "hash"])
    };
    Registry::new(vec![
        Collection::minted("books", "books", "id").field("title"),
        marks
            .owner("book_id", "books")
            .field("hash")
            .field("text")
            .field("page"),
    ])
    .unwrap()
}

async fn marks_database(replica: &Replica, natural: bool, books: u32) -> SqliteConnection {
    let mut conn = SqliteConnectOptions::from_str("sqlite::memory:")
        .unwrap()
        .foreign_keys(true)
        .connect()
        .await
        .unwrap();
    let key = if natural {
        "PRIMARY KEY (book_id, hash)"
    } else {
        "id INTEGER PRIMARY KEY, UNIQUE (book_id, hash)"
    };
    run(
        &mut conn,
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)",
    )
    .await;
    run(
        &mut conn,
        &format!(
            "CREATE TABLE marks (
                book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
                hash TEXT NOT NULL, text TEXT, page INTEGER, {key})"
        ),
    )
    .await;
    if books > 0 {
        run(
            &mut conn,
            &format!(
                "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < {books})
                 INSERT INTO books (id, title) SELECT x, 'Middlemarch, part ' || x FROM n"
            ),
        )
        .await;
    }
    replica.install(&mut conn).await.unwrap();
    conn
}

/// Collecting in steps `n` marks inserted at once into a library already holding `n`, all of one
/// book or each of a book of its own, then applying them elsewhere in parts, as a sync does.
async fn marks_costs(n: u32, natural: bool, spread: bool) -> [Cost; 2] {
    let replica = Replica::new(marks_registry(natural));
    let books = if spread { 2 * n } else { 1 };
    let mut a = marks_database(&replica, natural, books).await;
    let mut b = marks_database(&replica, natural, 0).await;
    let (sa, wa) = (Statements::watch(&mut a).await, count_work(&mut a).await);
    let (sb, wb) = (Statements::watch(&mut b).await, count_work(&mut b).await);
    let mut costs = Vec::new();
    for round in 0..2 {
        let book = if spread { "x" } else { "1" };
        run(
            &mut a,
            &format!(
                "WITH RECURSIVE n(x) AS (SELECT {} UNION ALL SELECT x + 1 FROM n WHERE x < {})
                 INSERT INTO marks (book_id, hash, text, page)
                 SELECT {book}, 'hash ' || x, 'passage ' || x, x FROM n",
                round * n + 1,
                (round + 1) * n
            ),
        )
        .await;
        sa.reset();
        wa.swap(0, Ordering::Relaxed);
        while replica.collect_step(&mut a, 100).await.unwrap().more {}
        let collected = Cost::of(&sa, &wa);
        let changes = drain(&replica, &mut a).await;
        sb.reset();
        wb.swap(0, Ordering::Relaxed);
        for part in changes.chunks(400) {
            replica.apply(&mut b, part).await.unwrap();
        }
        costs = vec![collected, Cost::of(&sb, &wb)];
    }
    costs.try_into().map_err(|_| ()).unwrap()
}

/// Rows owned by one row, or each by a row of its own, cost in proportion to their number to
/// collect in steps and to apply in parts, whether an identity led by the owner or a natural key
/// beginning with it makes them its own: no row's collect or apply reads its siblings.
#[tokio::test]
async fn owned_rows_cost_in_proportion_to_their_number_under_one_owner_or_many() {
    for natural in [false, true] {
        for spread in [false, true] {
            let small = marks_costs(200, natural, spread).await;
            let large = marks_costs(800, natural, spread).await;
            for ((what, s), l) in ["collect in steps", "apply in parts"]
                .iter()
                .zip(&small)
                .zip(&large)
            {
                near_linear(
                    &format!("{what}, natural {natural}, one owner {}", !spread),
                    4,
                    s,
                    l,
                );
            }
        }
    }
}

/// `chapters_costs` at three sizes, printed: `make bench`.
#[tokio::test]
#[ignore = "a benchmark: make bench"]
async fn chapters_timings() {
    for n in [100, 1_000, 5_000] {
        for (what, (cost, took)) in CHAPTERS.iter().zip(chapters_costs(n).await) {
            println!(
                "{n:>5} chapters, {what:<24} {:>9} statements {:>12} work {:>10.1} ms",
                cost.statements,
                cost.work,
                took.as_secs_f64() * 1e3
            );
        }
    }
}

#[tokio::test]
#[ignore = "a benchmark: make bench"]
async fn timings() {
    let plain = timings_with(false).await;
    let files = timings_with(true).await;
    println!("\n{:<60} {:>12} {:>12}", "operation", "ms", "with files");
    for ((what, took), (_, with)) in plain.0.iter().zip(&files.0) {
        println!(
            "{what:<60} {:>12.1} {:>12.1}",
            took.as_secs_f64() * 1000.0,
            with.as_secs_f64() * 1000.0
        );
    }
}

/// The timings of [`timings`], with books naming a cover file, one each and changed with every
/// edit, or with no field naming files.
async fn timings_with(files: bool) -> Table {
    let mut table = Table(Vec::new());
    let replica = Replica::new(registry_with(files));

    // A library of books adopted by a first install.
    let mut a = database().await;
    run(
        &mut a,
        &format!(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < {ROWS})
             INSERT INTO books (title, isbn, year, pages, cover)
             SELECT 'title ' || x, 'isbn ' || x, x, x, {} FROM n",
            cover("x")
        ),
    )
    .await;
    let started = Instant::now();
    replica.install(&mut a).await.unwrap();
    table.time("install adopting 50,000 rows", started);
    let started = Instant::now();
    replica.collect(&mut a).await.unwrap();
    table.time("first collect of 50,000 rows", started);
    let adopted = drain(&replica, &mut a).await;

    let mut b = database().await;
    replica.install(&mut b).await.unwrap();
    let started = Instant::now();
    replica.apply(&mut b, &adopted).await.unwrap();
    table.time(
        &format!("apply of {} changes to a fresh replica", adopted.len()),
        started,
    );

    // Edits to some of the rows.
    run(
        &mut a,
        &format!(
            "UPDATE books SET title = title || '!', cover = {} WHERE id <= {DIRTY}",
            cover("id + 1000000")
        ),
    )
    .await;
    let started = Instant::now();
    replica.collect(&mut a).await.unwrap();
    table.time("collect of 3,000 edited rows", started);
    let edits = drain(&replica, &mut a).await;
    let started = Instant::now();
    replica.apply(&mut b, &edits).await.unwrap();
    table.time("apply of those edits", started);

    // One book owning many notes, deleted.
    run(
        &mut a,
        &format!(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < {ROWS})
             INSERT INTO notes (book_id, body) SELECT 1, 'note ' || x FROM n"
        ),
    )
    .await;
    replica.collect(&mut a).await.unwrap();
    let notes = drain(&replica, &mut a).await;
    replica.apply(&mut b, &notes).await.unwrap();
    run(&mut a, "DELETE FROM books WHERE id = 1").await;
    let started = Instant::now();
    replica.collect(&mut a).await.unwrap();
    table.time("collect of a delete of an owner of 50,000 rows", started);
    let delete = drain(&replica, &mut a).await;
    let started = Instant::now();
    replica.apply(&mut b, &delete).await.unwrap();
    table.time("apply of that delete", started);

    // Many tags of one book: natural keys that share their first part.
    run(
        &mut a,
        "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < 10000)
             INSERT INTO tags (book_id, tag) SELECT 2, 'tag ' || x FROM n",
    )
    .await;
    replica.collect(&mut a).await.unwrap();
    let tags = drain(&replica, &mut a).await;
    let started = Instant::now();
    replica.apply(&mut b, &tags).await.unwrap();
    table.time("apply of 10,000 tags of one book", started);
    run(
        &mut a,
        "INSERT INTO tags (book_id, tag) VALUES (2, 'one more')",
    )
    .await;
    run(
        &mut a,
        "UPDATE tags SET note = 'n' WHERE book_id = 2 AND tag = 'tag 7'",
    )
    .await;
    let started = Instant::now();
    replica.collect(&mut a).await.unwrap();
    table.time("collect of two tag edits beside 10,000 tags", started);
    let tag_edits = drain(&replica, &mut a).await;
    let started = Instant::now();
    replica.apply(&mut b, &tag_edits).await.unwrap();
    table.time("apply of those edits", started);

    // Many entities found to be one.
    let mut c = database().await;
    replica.install(&mut c).await.unwrap();
    let at = |n: u32| Hlc {
        wall_ms: 1_700_000_000_000,
        counter: n,
        node: Gid([1; 16]),
    };
    let mut group = Vec::new();
    for i in 0..GROUP {
        let gid = Gid([i; 16]);
        let n = u32::from(i) * 3;
        for (field, value, k) in [
            (DELETED, Value::Int(0), n),
            ("title", Value::Text(format!("copy {i}")), n + 1),
            ("isbn", Value::Text("one".into()), n + 2),
        ] {
            group.push(Change {
                collection: "books".into(),
                gid,
                field: field.into(),
                value,
                clock: at(k),
            });
        }
    }
    let started = Instant::now();
    replica.apply(&mut c, &group).await.unwrap();
    table.time("apply of 200 entities with one identity", started);
    let joined = replica.inspect(&mut c).await.unwrap().aliases.len();
    assert_eq!(
        joined,
        usize::from(GROUP),
        "the entities did not become one group"
    );
    let one = Change {
        collection: "books".into(),
        gid: Gid([GROUP / 2; 16]),
        field: "title".into(),
        value: Value::Text("the one".into()),
        clock: at(10_000),
    };
    let started = Instant::now();
    replica.apply(&mut c, &[one]).await.unwrap();
    table.time("apply of one change to a member of that group", started);
    run(&mut c, "UPDATE books SET year = 1871").await;
    let started = Instant::now();
    replica.collect(&mut c).await.unwrap();
    table.time("collect of an edit to that group's row", started);

    // A small batch, and a one-row edit, in libraries of two sizes.
    for books in [10_000, 100_000] {
        let started = Instant::now();
        let (mut a, mut b) = library(&replica, books).await;
        table.time(
            &format!("first sync of {books} books with a note and a tag each"),
            started,
        );
        let batch = small_batch(&replica, &mut a).await;
        let started = Instant::now();
        replica.apply(&mut b, &batch).await.unwrap();
        table.time(
            &format!("apply of {} changes to {books} books", batch.len()),
            started,
        );
        run(&mut b, "UPDATE books SET year = 1871 WHERE id = 9").await;
        let started = Instant::now();
        replica.collect(&mut b).await.unwrap();
        table.time(
            &format!("collect of a one-row edit in {books} books"),
            started,
        );
        if books < 100_000 {
            continue;
        }
        // The questions about files, in the larger library, and clearing the deleted rows' files.
        let asked: Vec<fongo_sync_sqlite::ContentHash> = (0..1000u32)
            .map(|i| fongo_sync_sqlite::FileRef::of(&i.to_be_bytes()).hash)
            .collect();
        let started = Instant::now();
        replica.refers(&mut b, &asked).await.unwrap();
        table.time("refers, 1,000 files, in 100000 books", started);
        let started = Instant::now();
        let mut from = None;
        let mut listed = 0;
        loop {
            let page = replica.files(&mut b, from.as_ref(), 1000).await.unwrap();
            listed += page.files.len();
            match page.next {
                Some(next) => from = Some(next),
                None => break,
            }
        }
        assert_eq!(listed, if files { 100_000 } else { 0 });
        table.time("files, every page of 1,000, in 100000 books", started);
        run(&mut a, "DELETE FROM books WHERE id <= 10000").await;
        replica.collect(&mut a).await.unwrap();
        let deleted = drain(&replica, &mut a).await;
        let started = Instant::now();
        replica.apply(&mut b, &deleted).await.unwrap();
        table.time("apply of a delete of 10,000 books in 100000", started);
        let started = Instant::now();
        let mut from = None;
        loop {
            let step = replica
                .purge_step(&mut b, u64::MAX, from.as_ref(), 1000)
                .await
                .unwrap();
            match step.next {
                Some(next) => from = Some(next),
                None => break,
            }
        }
        table.time("purge steps of 1,000 over 10,000 deleted books", started);
    }

    table
}

/// What a call that finds nothing to do costs, in a schema of the kernel's tables alone and in
/// one with 1,500 more objects, in time and in SQLite's work (units of 64 instructions): every
/// call reads the kernel's tables and triggers from the schema. `make bench` prints it.
#[tokio::test]
#[ignore = "a benchmark: make bench"]
async fn idle_calls_in_a_large_schema() {
    const CALLS: u32 = 500;
    println!("\n{:<60} {:>12} {:>12}", "idle call", "ms", "work");
    for extra in [0, 500] {
        let replica = Replica::new(registry());
        let mut c = database().await;
        for i in 0..extra {
            run(
                &mut c,
                &format!("CREATE TABLE extra_{i} (id INTEGER PRIMARY KEY, v TEXT)"),
            )
            .await;
            run(
                &mut c,
                &format!("CREATE INDEX extra_{i}_v ON extra_{i} (v)"),
            )
            .await;
            run(
                &mut c,
                &format!(
                    "CREATE TRIGGER extra_{i}_t AFTER INSERT ON extra_{i} BEGIN SELECT 1; END"
                ),
            )
            .await;
        }
        replica.install(&mut c).await.unwrap();
        let work = count_work(&mut c).await;
        for what in ["collect", "collect_step", "apply of nothing", "outbox"] {
            work.store(0, Ordering::Relaxed);
            let started = Instant::now();
            for _ in 0..CALLS {
                match what {
                    "collect" => drop(replica.collect(&mut c).await.unwrap()),
                    "collect_step" => {
                        drop(replica.collect_step(&mut c, COLLECT_ROWS).await.unwrap())
                    }
                    "apply of nothing" => drop(replica.apply(&mut c, &[]).await.unwrap()),
                    _ => drop(replica.outbox(&mut c, 10).await.unwrap()),
                }
            }
            let each = started.elapsed().as_secs_f64() * 1000.0 / f64::from(CALLS);
            let done = work.load(Ordering::Relaxed) / u64::from(CALLS);
            println!(
                "{:<60} {each:>12.3} {done:>12}",
                format!("{what}, {} more objects", 3 * extra)
            );
        }
    }
}

/// What capturing writes and collecting them cost, by how many rows are marked: statements
/// started and SQLite's work (units of 64 instructions) for one statement editing every book,
/// whose capture triggers each mark one row, for one collect of those rows, for collecting them
/// in steps of [`COLLECT_ROWS`], and for a suspend that finds them marked, on this layout or on
/// layout 5, which it upgrades first. `make bench` prints it.
#[tokio::test]
#[ignore = "a benchmark: make bench"]
async fn capture_and_collect_by_rows_marked() {
    println!(
        "\n{:<44} {:>12} {:>12} {:>12}",
        "rows marked", "statements", "work", "work per row"
    );
    for n in [10_000i64, 100_000] {
        for how in ["whole", "steps", "suspend", "upgrade"] {
            let replica = Replica::new(registry());
            let mut a = database().await;
            run(
                &mut a,
                &format!(
                    "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < {n})
                     INSERT INTO books (title, isbn, year, pages) SELECT 'title ' || x, 'isbn ' || x, x, x FROM n"
                ),
            )
            .await;
            replica.install(&mut a).await.unwrap();
            drain(&replica, &mut a).await;
            let statements = Statements::watch(&mut a).await;
            let work = count_work(&mut a).await;
            let report = |what: &str| {
                let done = work.swap(0, Ordering::Relaxed);
                println!(
                    "{:<44} {:>12} {done:>12} {:>12.2}",
                    format!("{n}, {what}"),
                    statements.count(),
                    done as f64 / n as f64
                );
                statements.reset();
            };
            report("setup");
            run(&mut a, "UPDATE books SET year = year + 1").await;
            report(&format!("capture ({how})"));
            match how {
                "whole" => {
                    replica.collect(&mut a).await.unwrap();
                    report("collect");
                }
                "steps" => {
                    while replica
                        .collect_step(&mut a, COLLECT_ROWS)
                        .await
                        .unwrap()
                        .more
                    {}
                    report("collect in steps of 1,000");
                }
                "suspend" => {
                    replica.suspend(&mut a).await.unwrap();
                    report("suspend");
                }
                _ => {
                    support::unnumbered_marks(&mut a).await;
                    report("lay layout 5 down again");
                    replica.suspend(&mut a).await.unwrap();
                    report("suspend, upgrading layout 5");
                }
            }
        }
    }
}

/// What the questions about files cost while 10,000 rows are held back, each showing a cover
/// the merge has replaced: every one of them reads every row held back. `make bench` prints it.
#[tokio::test]
#[ignore = "a benchmark: make bench"]
async fn questions_about_files_with_rows_held_back() {
    const HELD: i64 = 10_000;
    let replica = Replica::new(registry_with(true));
    let (mut a, mut b) = library(&replica, HELD).await;
    run(&mut b, "CREATE TABLE locked (on_ INTEGER)").await;
    run(&mut b, "INSERT INTO locked VALUES (1)").await;
    run(
        &mut b,
        "CREATE TRIGGER no_cover BEFORE UPDATE OF cover ON books
          WHEN (SELECT on_ FROM locked) BEGIN SELECT RAISE(ABORT, 'locked'); END",
    )
    .await;
    run(
        &mut a,
        &format!("UPDATE books SET cover = {}", cover("id + 1000000")),
    )
    .await;
    replica.collect(&mut a).await.unwrap();
    let changes = drain(&replica, &mut a).await;
    let mut table = Table(Vec::new());
    let started = Instant::now();
    let applied = replica.apply(&mut b, &changes).await.unwrap();
    table.time("apply holding back 10,000 rows", started);
    assert_eq!(applied.waiting as i64, HELD);
    let one = [fongo_sync_sqlite::FileRef::of(b"Middlemarch").hash];
    let started = Instant::now();
    replica.refers(&mut b, &one).await.unwrap();
    table.time("refers, one content", started);
    let started = Instant::now();
    replica.files(&mut b, None, 1000).await.unwrap();
    table.time("files, one page of 1,000", started);
    let (started, mut from, mut pages) = (Instant::now(), None, 0);
    loop {
        let page = replica.files(&mut b, from.as_ref(), 100).await.unwrap();
        pages += 1;
        match page.next {
            Some(next) => from = Some(next),
            None => break,
        }
    }
    table.time(
        &format!("files, every page of 100 ({pages} pages)"),
        started,
    );
    let started = Instant::now();
    let claimed = replica.files_to_claim(&mut b).await.unwrap();
    table.time("files_to_claim", started);
    assert_eq!(claimed.len() as i64, HELD);
    let started = Instant::now();
    replica.apply(&mut b, &[]).await.unwrap();
    table.time("apply of nothing, retrying every row held", started);
    println!("\n{:<60} {:>12}", "with 10,000 rows held back", "ms");
    for (what, took) in &table.0 {
        println!("{what:<60} {:>12.1}", took.as_secs_f64() * 1000.0);
    }
}
