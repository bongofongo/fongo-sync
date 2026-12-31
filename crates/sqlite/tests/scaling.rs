//! How the rows SQLite visits grow with the rows a replica works on. Each test does one kind of
//! work over `N` books, each with a note and a tag, and over ten times as many, counting the
//! statements run, the steps SQLite's virtual machine takes, which grow with the rows visited, the
//! rows scanned in full, and the pages read, which show what a single step reads, as `count(*)`
//! does.
//! Ten times the rows may cost at most a little more than ten times as much: work that grows with
//! the square of the rows costs a hundred times as much, and fails. Idle work may cost no more at
//! all. Opening a library is held instead to a few passes over its schema for each collection.
//! Counts, unlike times, answer the same on a loaded machine. `make speed` runs these with the
//! speed ratchet in `crates/client/tests/speed.rs`.

mod support;

use std::str::FromStr;

use fongo_sync_sqlite::core::{Change, Strategy};
use fongo_sync_sqlite::{Collection, Registry, Replica, Resume};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{AssertSqlSafe, ConnectOptions, SqliteConnection};
use support::visits::{Tally, Visits};

const N: u32 = 150;
/// Rows a step of collecting or installing takes: small enough that both sizes take several.
const STEP: usize = 100;
/// Changes an apply takes.
const PART: usize = 500;

const SCHEMA: &[&str] = &[
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, isbn TEXT, year INTEGER)",
    "CREATE INDEX books_isbn ON books (isbn)",
    "CREATE TABLE notes (
        id INTEGER PRIMARY KEY,
        book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
        body TEXT)",
    "CREATE INDEX notes_book ON notes (book_id)",
    "CREATE TABLE tags (
        book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
        tag TEXT NOT NULL,
        PRIMARY KEY (book_id, tag))",
];

/// Books, minted, with an identity; a note on a book, minted; a book's tag, keyed by its book.
/// With `identity` false, books are declared without theirs.
fn registry(identity: bool) -> Registry {
    registry_with(identity, Collection::field)
}

/// [`registry`], with a book's title and a note's body declared as `text` declares them.
fn registry_with(identity: bool, text: fn(Collection, &str) -> Collection) -> Registry {
    let books = text(Collection::minted("books", "books", "id"), "title")
        .field("isbn")
        .field("year");
    Registry::new(vec![
        if identity {
            books.identity(&["isbn"])
        } else {
            books
        },
        text(
            Collection::minted("notes", "notes", "id").owner("book_id", "books"),
            "body",
        ),
        Collection::natural("tags", "tags", &["book_id", "tag"])
            .owner("book_id", "books")
            .field("tag"),
    ])
    .unwrap()
}

async fn database() -> SqliteConnection {
    database_of(SCHEMA).await
}

async fn database_of(schema: &[&str]) -> SqliteConnection {
    let mut conn = SqliteConnectOptions::from_str("sqlite::memory:")
        .unwrap()
        .foreign_keys(true)
        .connect()
        .await
        .unwrap();
    for sql in schema {
        run(&mut conn, sql).await;
    }
    conn
}

async fn count(conn: &mut SqliteConnection, table: &str) -> i64 {
    sqlx::query_scalar(AssertSqlSafe(format!("SELECT count(*) FROM {table}")))
        .fetch_one(conn)
        .await
        .unwrap()
}

async fn run(conn: &mut SqliteConnection, sql: &str) {
    sqlx::query(AssertSqlSafe(sql)).execute(conn).await.unwrap();
}

/// Writes `books` books, from the `from`th, each with an isbn of its own, a note and a tag.
async fn write_books(conn: &mut SqliteConnection, from: u32, books: u32) {
    run(
        conn,
        &format!(
            "WITH RECURSIVE n(x) AS (SELECT {from} UNION ALL SELECT x + 1 FROM n
                                     WHERE x < {from} + {books} - 1)
             INSERT INTO books (id, title, isbn, year)
             SELECT x, 'Middlemarch ' || x, 'isbn ' || x, 1800 + x % 200 FROM n"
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
    run(
        conn,
        &format!("INSERT INTO tags (book_id, tag) SELECT id, 'read' FROM books WHERE id >= {from}"),
    )
    .await;
}

async fn drain(replica: &Replica, conn: &mut SqliteConnection) -> Vec<Change> {
    let outbox = replica.outbox(conn, u32::MAX).await.unwrap();
    replica
        .acknowledge(conn, outbox.through, &outbox.changes)
        .await
        .unwrap();
    outbox.changes
}

async fn collect_in_steps(replica: &Replica, conn: &mut SqliteConnection) {
    while replica.collect_step(conn, STEP).await.unwrap().more {}
}

async fn apply_in_parts(replica: &Replica, conn: &mut SqliteConnection, changes: &[Change]) {
    for part in changes.chunks(PART) {
        replica.apply(conn, part).await.unwrap();
    }
}

/// Requires `large`, the cost of ten times the rows of `small`, to be at most eleven times it in
/// statements and steps, twelve and a half in rows scanned and sixteen in pages, and says where
/// the work went when it is not. Work grows here by 9.8 to 10.1 times in statements and steps, and
/// by up to 10.9 in rows scanned, a step's few scans of small tables weighing less in the larger;
/// pages grow by up to 14, since a lookup reads a page for each level of an index, and one ten
/// times as large may be a level deeper. A term of n log n rows passes as long as it is less than
/// about a quarter of the work; the speed ratchet, at its fixed size, holds the whole of it.
fn linear(what: &str, small: &Tally, large: &Tally) {
    let (s, l) = (small.total(), large.total());
    eprintln!("{what}: {s}; ten times the rows, {l}");
    for (name, a, b, most) in [
        ("statements", s.statements, l.statements, 11 * s.statements),
        ("steps", s.steps, l.steps, 11 * s.steps),
        ("rows scanned", s.scanned, l.scanned, s.scanned * 25 / 2),
        ("pages", s.pages, l.pages, 16 * s.pages),
    ] {
        assert!(
            b <= most + 100,
            "{what}: {name} grew from {a} to {b} over ten times the rows. The busiest at {N}:\n{}\
             and at ten times as many:\n{}",
            small.busiest(8),
            large.busiest(8)
        );
    }
}

/// What a replica's collect in steps of `books` books written since its last collect cost, and
/// what a second replica's apply of their changes in parts cost; both replicas held `books` books
/// already.
async fn collect_and_apply(books: u32) -> [Tally; 2] {
    let replica = Replica::new(registry(true));
    let (mut a, mut b) = (database().await, database().await);
    replica.install(&mut a).await.unwrap();
    replica.install(&mut b).await.unwrap();
    write_books(&mut a, 1, books).await;
    collect_in_steps(&replica, &mut a).await;
    let first = drain(&replica, &mut a).await;
    apply_in_parts(&replica, &mut b, &first).await;
    let (on_a, on_b) = (Visits::watch(&mut a).await, Visits::watch(&mut b).await);
    write_books(&mut a, books + 1, books).await;
    on_a.take();
    collect_in_steps(&replica, &mut a).await;
    let collected = on_a.take();
    let changes = drain(&replica, &mut a).await;
    on_b.take();
    apply_in_parts(&replica, &mut b, &changes).await;
    [collected, on_b.take()]
}

#[tokio::test]
#[ignore = "part of the speed suite: make speed"]
async fn collecting_in_steps_and_applying_in_parts_cost_in_proportion_to_the_rows() {
    let [collect, apply] = collect_and_apply(N).await;
    let [collect_10, apply_10] = collect_and_apply(N * 10).await;
    linear("collect in steps", &collect, &collect_10);
    linear("apply in parts", &apply, &apply_10);
}

/// Changes a page of sending takes.
const PAGE: u32 = 500;

/// What sending the changes of `books` books written since the last send cost, the outbox read a
/// page at a time and each page acknowledged, as a client sends; and how many changes went.
async fn sent(books: u32) -> (Tally, u64) {
    let replica = Replica::new(registry(true));
    let mut conn = database().await;
    replica.install(&mut conn).await.unwrap();
    write_books(&mut conn, 1, books).await;
    collect_in_steps(&replica, &mut conn).await;
    drain(&replica, &mut conn).await;
    write_books(&mut conn, books + 1, books).await;
    collect_in_steps(&replica, &mut conn).await;
    let visits = Visits::watch(&mut conn).await;
    let mut changes = 0;
    loop {
        let outbox = replica.outbox(&mut conn, PAGE).await.unwrap();
        if outbox.changes.is_empty() {
            break;
        }
        changes += outbox.changes.len() as u64;
        replica
            .acknowledge(&mut conn, outbox.through, &outbox.changes)
            .await
            .unwrap();
    }
    (visits.take(), changes)
}

#[tokio::test]
#[ignore = "part of the speed suite: make speed"]
async fn sending_costs_in_proportion_to_the_changes_and_a_few_statements_a_page() {
    let (small, changes) = sent(N).await;
    let (large, changes_10) = sent(N * 10).await;
    linear("send in pages", &small, &large);
    for (tally, changes) in [(small, changes), (large, changes_10)] {
        let c = tally.total();
        let pages = changes.div_ceil(u64::from(PAGE)) + 1;
        assert!(
            c.statements <= 30 * pages && c.scanned <= changes + 100,
            "sending {changes} changes in pages of {PAGE}: {c}, where a page takes a few \
             statements and each change is stepped through once:\n{}",
            tally.busiest(8)
        );
    }
}

/// Natural collections in the smaller of the libraries `opened` opens.
const SHELVES: usize = 4;
/// Passes over the schema an open may make for each collection.
const PASSES: u64 = 6;

/// What opening again a library of `shelves` natural collections, each a table of its own, cost,
/// as an install over its own; and the rows of its schema.
async fn opened(shelves: usize) -> (Tally, u64) {
    let mut conn = SqliteConnectOptions::from_str("sqlite::memory:")
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut collections = Vec::new();
    for i in 0..shelves {
        let name = format!("shelf_{i}");
        run(
            &mut conn,
            &format!("CREATE TABLE {name} (title TEXT NOT NULL PRIMARY KEY, copies INTEGER)"),
        )
        .await;
        collections.push(
            Collection::natural(&name, &name, &["title"])
                .field("title")
                .field("copies"),
        );
    }
    let replica = Replica::new(Registry::new(collections).unwrap());
    replica.install(&mut conn).await.unwrap();
    let schema: i64 = sqlx::query_scalar("SELECT count(*) FROM sqlite_master")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    let visits = Visits::watch(&mut conn).await;
    replica.install(&mut conn).await.unwrap();
    (visits.take(), schema.unsigned_abs())
}

/// Opening a library whose capture is as this build lays it passes over its whole schema, which has
/// no index, twice however many collections it has. Where the open lays the capture triggers
/// again, SQLite drops each by a pass, about three for each collection. The schema grows with the
/// collections, so a further question of it for every collection or trigger costs in their square.
/// The speed ratchet holds the two passes; the bound here has room for laying them.
#[tokio::test]
#[ignore = "part of the speed suite: make speed"]
async fn opening_passes_over_the_schema_a_few_times_a_collection() {
    for shelves in [SHELVES, SHELVES * 10] {
        let (tally, schema) = opened(shelves).await;
        let c = tally.total();
        let shelves = shelves as u64;
        eprintln!(
            "opening {shelves} natural collections, {schema} rows of schema: {c}; {:.2} passes a \
             collection",
            c.scanned as f64 / (schema * shelves) as f64
        );
        assert!(
            c.scanned <= PASSES * shelves * schema + 4 * schema,
            "opening {shelves} natural collections passed over the {schema} rows of the schema \
             more than {PASSES} times a collection: {c}\n{}",
            tally.busiest(8)
        );
    }
}

/// What installing `replica` in steps cost: a first step, then steps of collecting until none is
/// left.
async fn installed_in_steps(replica: &Replica, conn: &mut SqliteConnection) -> Tally {
    let visits = Visits::watch(conn).await;
    let mut step = replica.install_step(conn, STEP).await.unwrap();
    while step.more {
        step = replica.collect_step(conn, STEP).await.unwrap();
    }
    visits.take()
}

async fn count_books(conn: &mut SqliteConnection) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM books")
        .fetch_one(conn)
        .await
        .unwrap()
}

/// What declaring an identity over `books` books already installed cost, where pairs of them
/// share the isbn it names. The first step joins them whole.
async fn declared(books: u32) -> Tally {
    let mut conn = database().await;
    let before = Replica::new(registry(false));
    before.install(&mut conn).await.unwrap();
    write_books(&mut conn, 1, books).await;
    run(&mut conn, "UPDATE books SET isbn = 'isbn ' || (id / 2)").await;
    collect_in_steps(&before, &mut conn).await;
    drain(&before, &mut conn).await;
    let tally = installed_in_steps(&Replica::new(registry(true)), &mut conn).await;
    assert_eq!(count_books(&mut conn).await, i64::from(books / 2 + 1));
    tally
}

#[tokio::test]
#[ignore = "part of the speed suite: make speed"]
async fn an_identity_declared_over_rows_held_costs_in_proportion_to_them() {
    let small = declared(N).await;
    let large = declared(N * 10).await;
    linear("an identity declared over rows held", &small, &large);
}

/// What a first install in steps over `books` books the application wrote before it cost: later
/// steps adopt the rows the first one found.
async fn first_install(books: u32, registry: Registry) -> Tally {
    let mut conn = database().await;
    write_books(&mut conn, 1, books).await;
    let replica = Replica::new(registry);
    let tally = installed_in_steps(&replica, &mut conn).await;
    let changes = drain(&replica, &mut conn).await;
    assert!(
        changes.len() >= 3 * books as usize,
        "{} changes",
        changes.len()
    );
    tally
}

#[tokio::test]
#[ignore = "part of the speed suite: make speed"]
async fn a_first_install_in_steps_costs_in_proportion_to_the_rows() {
    let small = first_install(N, registry(true)).await;
    let large = first_install(N * 10, registry(true)).await;
    linear("a first install in steps", &small, &large);
}

/// Each text found in a field that reports conflicts is remembered until it is sent.
#[tokio::test]
#[ignore = "part of the speed suite: make speed"]
async fn a_first_install_of_fields_that_report_conflicts_costs_in_proportion_to_the_rows() {
    let reporting = || registry_with(true, Collection::field_reporting_conflicts);
    let small = first_install(N, reporting()).await;
    let large = first_install(N * 10, reporting()).await;
    linear(
        "a first install in steps, reporting conflicts",
        &small,
        &large,
    );
}

/// What forgetting the texts a first install over `books` books found cost, each page of what it
/// sends released as it is read back, as a client does, with a text of every tenth book edited
/// after the install and `kept` reports waiting for an apply.
async fn released(books: u32, kept: u32) -> Tally {
    let mut conn = database().await;
    write_books(&mut conn, 1, books).await;
    let replica = Replica::new(registry_with(true, Collection::field_reporting_conflicts));
    installed_in_steps(&replica, &mut conn).await;
    run(
        &mut conn,
        "UPDATE books SET title = title || '!' WHERE id % 10 = 0",
    )
    .await;
    collect_in_steps(&replica, &mut conn).await;
    // As a report kept, whose values nothing here reads.
    run(
        &mut conn,
        &format!(
            "INSERT INTO fongo_bases (collection, gid, field, local, local_clock, seq)
             SELECT '$overwritten', id, 'title', x'', '', {} FROM books WHERE id <= {kept}",
            i64::MAX
        ),
    )
    .await;
    let mut all = Tally::default();
    loop {
        let outbox = replica.outbox(&mut conn, PAGE).await.unwrap();
        if outbox.changes.is_empty() {
            break;
        }
        replica
            .acknowledge(&mut conn, outbox.through, &outbox.changes)
            .await
            .unwrap();
        let visits = Visits::watch(&mut conn).await;
        replica
            .release_bases(&mut conn, outbox.through)
            .await
            .unwrap();
        for (text, cost) in visits.take().0 {
            *all.0.entry(text).or_default() += cost;
        }
    }
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM fongo_bases")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(left, i64::from(kept), "bases left once all is released");
    all
}

/// A release passes over the texts it forgets and no other still remembered, so that what a first
/// install found is forgotten in proportion to it, however many releases that takes.
#[tokio::test]
#[ignore = "part of the speed suite: make speed"]
async fn releasing_what_a_first_install_found_costs_in_proportion_to_it() {
    let small = released(N, 10).await;
    let large = released(N * 10, 10).await;
    linear("releases after a first install", &small, &large);
}

/// What the apply cost that reports the title of each of `books` books that gave way to the
/// library's, which came before the field was declared, as an install found; and how long it took.
async fn reported(books: u32) -> (Tally, std::time::Duration) {
    let wide = Replica::new(registry_with(true, Collection::field_reporting_conflicts));
    let mut library = database().await;
    wide.install(&mut library).await.unwrap();
    write_books(&mut library, 1, books).await;
    collect_in_steps(&wide, &mut library).await;
    let changes = drain(&wide, &mut library).await;
    let mut conn = database().await;
    let nothing = Registry::new(vec![
        Collection::minted("books", "books", "id").field("year"),
    ]);
    let narrow = Replica::new(nothing.unwrap());
    narrow.install(&mut conn).await.unwrap();
    apply_in_parts(&narrow, &mut conn, &changes).await;
    run(&mut conn, "UPDATE books SET title = 'found ' || id").await;
    wide.install(&mut conn).await.unwrap();
    let visits = Visits::watch(&mut conn).await;
    let began = std::time::Instant::now();
    let applied = wide.apply(&mut conn, &[]).await.unwrap();
    let took = began.elapsed();
    let told: std::collections::BTreeSet<_> = applied
        .conflicts
        .iter()
        .map(|c| (c.collection.clone(), c.gid, c.field.clone()))
        .collect();
    assert_eq!(
        (applied.conflicts.len(), told.len()),
        (books as usize, books as usize),
        "each text once"
    );
    (visits.take(), took)
}

/// Each text that gave way is looked for once among what the apply reports already. The counts
/// tell of the statements, and the times printed of the comparing, which no count here sees.
#[tokio::test]
#[ignore = "part of the speed suite: make speed"]
async fn reporting_what_an_install_found_to_give_way_costs_in_proportion_to_it() {
    let (small, took) = reported(N).await;
    let (large, took_10) = reported(N * 10).await;
    eprintln!("reporting {N} texts took {took:?}, and ten times as many {took_10:?}");
    linear("reports of what gave way", &small, &large);
}

/// What the application's own writes cost with the replica's capture on them: `books` books
/// written, each with a note and a tag, then each retitled, then each deleted.
async fn captured(books: u32) -> Tally {
    let mut conn = database().await;
    Replica::new(registry(true))
        .install(&mut conn)
        .await
        .unwrap();
    let visits = Visits::watch(&mut conn).await;
    write_books(&mut conn, 1, books).await;
    run(&mut conn, "UPDATE books SET title = title || '!'").await;
    run(&mut conn, "DELETE FROM books").await;
    visits.take()
}

#[tokio::test]
#[ignore = "part of the speed suite: make speed"]
async fn captured_writes_cost_in_proportion_to_the_rows() {
    let small = captured(N).await;
    let large = captured(N * 10).await;
    linear("writes captured", &small, &large);
}

/// What a collect, an outbox and an apply cost with nothing to do, in a library of `books` books.
async fn idle(books: u32) -> Tally {
    let replica = Replica::new(registry(true));
    let mut conn = database().await;
    replica.install(&mut conn).await.unwrap();
    write_books(&mut conn, 1, books).await;
    collect_in_steps(&replica, &mut conn).await;
    drain(&replica, &mut conn).await;
    let visits = Visits::watch(&mut conn).await;
    assert!(!replica.collect_step(&mut conn, STEP).await.unwrap().more);
    assert!(drain(&replica, &mut conn).await.is_empty());
    replica.apply(&mut conn, &[]).await.unwrap();
    replica.install(&mut conn).await.unwrap();
    visits.take()
}

#[tokio::test]
#[ignore = "part of the speed suite: make speed"]
async fn idle_work_costs_the_same_however_many_rows_a_library_holds() {
    let small = idle(N).await;
    let large = idle(N * 10).await;
    let (s, l) = (small.total(), large.total());
    eprintln!("idle: {s}; with ten times the rows, {l}");
    assert!(
        l.statements <= s.statements && l.steps <= s.steps + s.steps / 10 && l.scanned <= s.scanned,
        "idle work grew with the rows a library holds, from {s} to {l}. The busiest at {N}:\n{}\
         and at ten times as many:\n{}",
        small.busiest(8),
        large.busiest(8)
    );
}

/// What applying `visits` visits costs where the user kept the best of `kept` scores on resuming,
/// and a trigger answers each visit up to `noted` by writing to another score.
async fn kept_beside(kept: u32, visits: u32, noted: u32) -> Tally {
    let schema = [
        "CREATE TABLE visits (n INTEGER PRIMARY KEY)",
        "CREATE TABLE scores (id INTEGER PRIMARY KEY, code TEXT, best INTEGER, note TEXT)",
        "CREATE INDEX scores_code ON scores (code)",
    ];
    let registry = Registry::new(vec![
        Collection::natural("visits", "visits", &["n"]).field("n"),
        Collection::minted("scores", "scores", "id")
            .field("code")
            .field_with("best", Strategy::Max)
            .field("note")
            .identity(&["code"]),
    ])
    .unwrap();
    let first = Replica::new(registry.clone());
    let mut conn = database_of(&schema).await;
    first.install(&mut conn).await.unwrap();
    for n in 1..=visits {
        run(&mut conn, &format!("INSERT INTO visits VALUES ({n})")).await;
    }
    first.collect(&mut conn).await.unwrap();
    let found = drain(&first, &mut conn).await;

    let replica = Replica::new(registry);
    let mut conn = database_of(&schema).await;
    replica.install(&mut conn).await.unwrap();
    for sql in [
        "INSERT INTO scores (code, best) VALUES ('free', 1)".to_string(),
        format!(
            "WITH n (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM n WHERE n < {kept})
             INSERT INTO scores (code, best) SELECT 'c' || n, 5 FROM n WHERE {kept} > 0"
        ),
        format!(
            "CREATE TRIGGER noted AFTER INSERT ON visits WHEN NEW.n <= {noted} BEGIN
                UPDATE scores SET note = NEW.n WHERE code = 'free'; END"
        ),
    ] {
        run(&mut conn, &sql).await;
    }
    replica.collect(&mut conn).await.unwrap();
    drain(&replica, &mut conn).await;
    replica.suspend(&mut conn).await.unwrap();
    run(&mut conn, "UPDATE scores SET best = 3 WHERE code <> 'free'").await;
    replica.resume(&mut conn, Resume::Baseline).await.unwrap();
    assert_eq!(count(&mut conn, "fongo_pins").await, i64::from(kept));
    let counted = Visits::watch(&mut conn).await;
    let applied = replica.apply(&mut conn, &found).await.unwrap();
    let tally = counted.take();
    assert!(applied.held.is_empty(), "{:?}", applied.held);
    assert_eq!(count(&mut conn, "visits").await, i64::from(visits));
    assert_eq!(count(&mut conn, "fongo_pins").await, i64::from(kept));
    assert_eq!(count(&mut conn, "fongo_dirty").await, 0);
    tally
}

#[tokio::test]
#[ignore = "part of the speed suite: make speed"]
async fn writes_a_trigger_answers_cost_the_same_however_many_values_are_kept() {
    let small = kept_beside(200, 50, 50).await;
    let large = kept_beside(2_000, 50, 50).await;
    let (s, l) = (small.total(), large.total());
    eprintln!("50 writes a trigger answers beside 200 kept values: {s}; beside 2,000: {l}");
    assert!(
        l.statements <= s.statements && l.steps <= s.steps + s.steps / 10,
        "what a write costs grew with the values kept, from {s} to {l}. The busiest at 200:\n{}\
         and at 2,000:\n{}",
        small.busiest(8),
        large.busiest(8)
    );
}

/// Once an apply tries its writes, one no trigger answers costs what it does where nothing is kept,
/// but for the one statement that gives up what an earlier row at the key of a new one kept.
#[tokio::test]
#[ignore = "part of the speed suite: make speed"]
async fn a_write_no_trigger_answers_costs_the_same_where_a_value_is_kept() {
    let mut more = Vec::new();
    for kept in [0, 200] {
        let mut ran = Vec::new();
        for visits in [10, 50] {
            let mut tally = kept_beside(kept, visits, 1).await;
            tally
                .0
                .retain(|text, _| !text.starts_with("DELETE FROM main.fongo_pins"));
            ran.push(tally.total().statements);
        }
        more.push(ran[1] - ran[0]);
    }
    eprintln!("40 writes more that no trigger answers: {more:?} statements");
    assert_eq!(more[0], more[1]);
}
