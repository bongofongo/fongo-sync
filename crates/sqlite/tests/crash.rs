//! An apply, a collect, an install, a suspend or a resume ended at any statement leaves the
//! database as it was, and doing it again gives what it would have given had it never been
//! interrupted. Each run is made from one seed, so the run interrupted at the `n`th statement
//! starts from the same state as every other.

mod support;

use std::path::{Path, PathBuf};

use fongo_sync_sqlite::core::{Change, Value};
use fongo_sync_sqlite::{Collection, Registry, Replica};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{AssertSqlSafe, ConnectOptions, SqliteConnection};
use support::Counted;
use support::statements::Statements;
use support::world::World;

const SCHEMA: &[&str] = &[
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT NOT NULL, isbn TEXT UNIQUE)",
    "CREATE TABLE notes (
        id INTEGER PRIMARY KEY,
        book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
        body TEXT)",
    "CREATE TABLE tags (
        book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
        tag TEXT NOT NULL,
        PRIMARY KEY (book_id, tag))",
];

fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("isbn")
            .identity(&["isbn"]),
        Collection::minted("notes", "notes", "id")
            .owner("book_id", "books")
            .field("body"),
        Collection::natural("tags", "tags", &["book_id", "tag"])
            .owner("book_id", "books")
            .field("tag"),
    ])
    .unwrap()
}

/// [`registry`] and, for columns and a table added since, a field and a collection.
fn upgraded() -> Registry {
    let mut collections = registry().collections().to_vec();
    collections[0] = collections[0].clone().field("pages");
    collections.push(Collection::minted("shelves", "shelves", "id").field("name"));
    Registry::new(collections).unwrap()
}

async fn run(conn: &mut SqliteConnection, sql: &str) {
    sqlx::query(AssertSqlSafe(sql)).execute(conn).await.unwrap();
}

/// Every object in the schema and every row of every table, the kernel's included.
async fn dump(conn: &mut SqliteConnection) -> Vec<String> {
    let mut out: Vec<String> = support::rows(conn, "SELECT * FROM sqlite_master", &[])
        .await
        .into_iter()
        .map(|row| format!("sqlite_master {row:?}"))
        .collect();
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY 1",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    for t in tables {
        for row in support::rows(conn, &format!("SELECT * FROM \"{t}\""), &[]).await {
            out.push(format!("{t} {row:?}"));
        }
    }
    out.sort();
    out
}

/// The application's rows.
async fn shown(conn: &mut SqliteConnection) -> Vec<String> {
    let mut out = Vec::new();
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ('books', 'notes', 'tags', 'shelves')",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    for t in tables {
        for row in support::rows(conn, &format!("SELECT * FROM {t}"), &[]).await {
            out.push(format!("{t} {row:?}"));
        }
    }
    out.sort();
    out
}

/// Two replicas: the first has made a library and sent it; the second has made a book with the
/// same isbn, edited and removed rows, and collected none of it. Returns the second and what the
/// first sent.
async fn setting(world: &World) -> (SqliteConnection, Replica, Vec<Change>) {
    let replica = Replica::new(registry());
    let mut a = world.connect(0).await;
    let mut b = world.connect(1).await;
    for conn in [&mut a, &mut b] {
        for sql in SCHEMA {
            run(conn, sql).await;
        }
        replica.install(conn).await.unwrap();
    }
    run(
        &mut a,
        "INSERT INTO books (title, isbn) VALUES ('Middlemarch', 'x'), ('Romola', 'y')",
    )
    .await;
    run(
        &mut a,
        "INSERT INTO notes (book_id, body) VALUES (1, 'slow'), (2, 'quick')",
    )
    .await;
    run(
        &mut a,
        "INSERT INTO tags (book_id, tag) VALUES (1, 'classic'), (2, 'italy')",
    )
    .await;
    replica.collect(&mut a).await.unwrap();
    let first = replica.outbox(&mut a, u32::MAX).await.unwrap().changes;
    replica.apply(&mut b, &first).await.unwrap();
    run(&mut a, "UPDATE books SET title = 'Romola!' WHERE id = 2").await;
    run(&mut a, "DELETE FROM notes WHERE id = 1").await;
    replica.collect(&mut a).await.unwrap();
    let all = replica.outbox(&mut a, u32::MAX).await.unwrap().changes;
    let second = all[first.len()..].to_vec();
    run(
        &mut b,
        "INSERT INTO books (title, isbn) VALUES ('Felix Holt', 'z')",
    )
    .await;
    run(
        &mut b,
        "INSERT INTO notes (book_id, body) VALUES (3, 'mine')",
    )
    .await;
    run(
        &mut b,
        "INSERT INTO tags (book_id, tag) VALUES (3, 'classic')",
    )
    .await;
    run(
        &mut b,
        "UPDATE books SET isbn = 'w' WHERE title = 'Middlemarch'",
    )
    .await;
    run(
        &mut b,
        "UPDATE books SET isbn = 'x' WHERE title = 'Felix Holt'",
    )
    .await;
    run(&mut b, "DELETE FROM tags WHERE tag = 'italy'").await;
    (b, replica, second)
}

#[derive(Clone, Copy, Debug)]
enum Op {
    Apply,
    /// An apply in which one table refuses a delete after another cascaded from it, so that it
    /// is undone and starts again.
    Refused,
    /// An apply in which triggers of the application's write a synced row and delete another, so
    /// that it is undone and starts again, each write rehearsed.
    Answered,
    Collect,
}

/// [`setting`], with what makes `op` do what it says.
async fn setting_for(op: Op) -> (SqliteConnection, Replica, Vec<Change>) {
    let (mut conn, replica, batch) = setting(&World::new(7)).await;
    if matches!(op, Op::Refused) {
        for sql in [
            "CREATE TABLE pins (note_id INTEGER REFERENCES notes(id) ON DELETE RESTRICT)",
            "CREATE TABLE seen (note_id INTEGER REFERENCES notes(id) ON DELETE CASCADE)",
            "INSERT INTO pins SELECT id FROM notes WHERE body = 'slow'",
            "INSERT INTO seen SELECT id FROM notes WHERE body = 'slow'",
        ] {
            run(&mut conn, sql).await;
        }
    }
    if matches!(op, Op::Answered) {
        run(
            &mut conn,
            "CREATE TRIGGER answers AFTER UPDATE OF title ON books BEGIN
             UPDATE notes SET body = 'answered' WHERE book_id = NEW.id;
             DELETE FROM tags WHERE book_id = 1; END",
        )
        .await;
    }
    (conn, replica, batch)
}

/// What is sent once the application has edited another field of the row a trigger wrote during
/// [`Op::Answered`].
async fn sent_after(replica: &Replica, conn: &mut SqliteConnection) -> Vec<String> {
    run(conn, "UPDATE notes SET book_id = 1 WHERE body = 'answered'").await;
    replica.collect(conn).await.unwrap();
    let sent = replica.outbox(conn, u32::MAX).await.unwrap().changes;
    let sent = sent.iter();
    sent.map(|c| format!("{} {} {:?}", c.collection, c.field, c.value))
        .collect()
}

async fn perform(op: Op, replica: &Replica, conn: &mut SqliteConnection, batch: &[Change]) -> bool {
    match op {
        Op::Apply | Op::Refused | Op::Answered => replica.apply(conn, batch).await.is_ok(),
        Op::Collect => replica.collect(conn).await.is_ok(),
    }
}

async fn every_statement(op: Op) -> u64 {
    let (mut conn, replica, batch) = setting_for(op).await;
    assert!(perform(op, &replica, &mut conn, &batch).await);
    let expected = shown(&mut conn).await;
    let answered = matches!(op, Op::Answered);
    let sends = if answered {
        sent_after(&replica, &mut conn).await.len()
    } else {
        0
    };
    let mut n = 1;
    loop {
        let (mut conn, replica, batch) = setting_for(op).await;
        let before = dump(&mut conn).await;
        let statements = Statements::watch(&mut conn).await;
        statements.stop_at(n);
        if perform(op, &replica, &mut conn, &batch).await {
            assert!(n > 1, "{op:?} ran no statement");
            return n - 1;
        }
        statements.stop_at(0);
        assert_eq!(
            dump(&mut conn).await,
            before,
            "{op:?} stopped at statement {n} left a change"
        );
        assert!(
            perform(op, &replica, &mut conn, &batch).await,
            "{op:?} again after {n}"
        );
        assert_eq!(
            shown(&mut conn).await,
            expected,
            "{op:?} again after statement {n}"
        );
        if answered {
            let sent = sent_after(&replica, &mut conn).await;
            assert_eq!(sent.len(), sends, "{sent:?}");
            assert!(!sent.iter().any(|c| c.contains("answered")), "{sent:?}");
        }
        n += 1;
    }
}

#[tokio::test]
async fn an_apply_stopped_at_any_statement_changes_nothing_and_completes_when_run_again() {
    let statements = every_statement(Op::Apply).await;
    eprintln!("apply: {statements} statements");
    assert!(statements > 50, "{statements}");
}

#[tokio::test]
async fn an_apply_starting_again_stopped_at_any_statement_changes_nothing() {
    let (mut conn, replica, batch) = setting_for(Op::Refused).await;
    let statements = Statements::watch(&mut conn).await;
    assert_eq!(replica.apply(&mut conn, &batch).await.unwrap().waiting, 1);
    assert!(statements.started("ROLLBACK TO fongo_write") > 0);
    let statements = every_statement(Op::Refused).await;
    eprintln!("an apply starting again: {statements} statements");
}

/// Stopped at any statement and made again, it keeps what the triggers wrote from being sent.
#[tokio::test]
async fn an_apply_that_triggers_answer_stopped_at_any_statement_changes_nothing() {
    let (mut conn, replica, batch) = setting_for(Op::Answered).await;
    let statements = Statements::watch(&mut conn).await;
    replica.apply(&mut conn, &batch).await.unwrap();
    assert!(statements.started("ROLLBACK TO fongo_rehearsal") > 0);
    let shown = shown(&mut conn).await;
    assert!(shown.iter().any(|r| r.contains("answered")), "{shown:?}");
    let sent = sent_after(&replica, &mut conn).await;
    assert!(
        sent.iter().any(|c| c.starts_with("notes book_id")),
        "{sent:?}"
    );
    assert!(!sent.iter().any(|c| c.contains("answered")), "{sent:?}");
    let statements = every_statement(Op::Answered).await;
    eprintln!("an apply that triggers answer: {statements} statements");
}

/// A directory removed when dropped, also when a test fails.
struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Opens the database file at `path`, keeping so few pages in memory that a transaction writes
/// into the file before it commits.
async fn open(path: &Path, journal: &str) -> SqliteConnection {
    let mut conn = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .foreign_keys(true)
        .connect()
        .await
        .unwrap();
    run(&mut conn, &format!("PRAGMA journal_mode = {journal}")).await;
    run(&mut conn, "PRAGMA cache_size = 1").await;
    // The end of a process loses nothing the system was given.
    run(&mut conn, "PRAGMA synchronous = OFF").await;
    conn
}

/// Copies a database file and what stands beside it, as they are at this instant.
fn copy_files(from: &Path, to: &Path) {
    for beside in ["", "-journal", "-wal"] {
        let named = |p: &Path| PathBuf::from(format!("{}{beside}", p.display()));
        let _ = std::fs::remove_file(named(to));
        if named(from).exists() {
            std::fs::copy(named(from), named(to)).unwrap();
        }
    }
    let _ = std::fs::remove_file(format!("{}-shm", to.display()));
}

/// The process ends at any statement of an apply that triggers answer: what it leaves on disk is
/// opened by another, which is given the changes again. The edit made before is kept and sent,
/// what the triggers wrote is not sent as the user's, and the replicas come to show the same.
#[tokio::test]
async fn an_apply_that_triggers_answer_killed_at_any_statement_is_made_whole_when_reopened() {
    interrupted_trigger_apply(false).await;
}

/// A trigger that updates only a local unique column could delete another note.
/// Keep its pinned body through a crash, then allow recovery once the slot is free.
#[tokio::test]
async fn a_local_unique_collision_keeps_the_other_note_across_a_kill_at_any_statement() {
    interrupted_trigger_apply(true).await;
}

async fn interrupted_trigger_apply(replaces: bool) {
    let rows = "SELECT 'book ' || title FROM books
        UNION ALL SELECT 'note ' || n.body || ' on ' || b.title
          FROM notes AS n JOIN books AS b ON b.id = n.book_id
        UNION ALL SELECT 'tag ' || t.tag || ' on ' || b.title
          FROM tags AS t JOIN books AS b ON b.id = t.book_id
        ORDER BY 1";
    let world = World::new(8);
    let replica = Replica::new(registry());
    let mut a = world.connect(0).await;
    let mut b = world.connect(1).await;
    for conn in [&mut a, &mut b] {
        for sql in SCHEMA {
            run(conn, sql).await;
        }
        if replaces {
            run(conn, "ALTER TABLE notes ADD COLUMN slot TEXT").await;
            run(conn, "CREATE UNIQUE INDEX slots ON notes(slot)").await;
        }
        replica.install(conn).await.unwrap();
    }
    for sql in [
        "INSERT INTO books (title, isbn) VALUES ('Middlemarch', 'x'), ('Romola', 'y')",
        "INSERT INTO notes (book_id, body) VALUES (1, 'slow'), (2, 'quick')",
    ] {
        run(&mut a, sql).await;
    }
    replica.collect(&mut a).await.unwrap();
    let first = replica.outbox(&mut a, u32::MAX).await.unwrap().changes;
    replica.apply(&mut b, &first).await.unwrap();
    run(&mut a, "UPDATE books SET title = 'Romola!' WHERE id = 2").await;
    replica.collect(&mut a).await.unwrap();
    let batch = replica.outbox(&mut a, u32::MAX).await.unwrap().changes[first.len()..].to_vec();
    if replaces {
        run(&mut b, "UPDATE notes SET slot = body").await;
        run(
            &mut b,
            "CREATE TRIGGER answers AFTER UPDATE OF title ON books BEGIN
             UPDATE OR REPLACE notes SET slot = 'slow' WHERE book_id = NEW.id; END",
        )
        .await;
        replica.suspend(&mut b).await.unwrap();
        run(&mut b, "UPDATE notes SET body = 'kept' WHERE body = 'slow'").await;
        replica
            .resume(&mut b, fongo_sync_sqlite::Resume::Baseline)
            .await
            .unwrap();
    } else {
        run(
            &mut b,
            "CREATE TRIGGER answers AFTER UPDATE OF title ON books BEGIN
         UPDATE notes SET body = 'answered' WHERE book_id = NEW.id;
         INSERT OR IGNORE INTO tags (book_id, tag) VALUES (NEW.id, 'made'); END",
        )
        .await;
        run(&mut b, "UPDATE notes SET body = 'mine' WHERE body = 'slow'").await;
    }

    let dir = Scratch(
        PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("crash-{replaces}-{}", std::process::id())),
    );
    let _ = std::fs::remove_dir_all(&dir.0);
    std::fs::create_dir_all(&dir.0).unwrap();
    let at = |name: &str| dir.0.join(name);
    let mut base = open(&at("base"), "DELETE").await;
    world.restore(&mut b, &mut base).await;
    drop(base);
    for journal in ["DELETE", "WAL"] {
        let (mut n, mut ended, mut hot) = (0, false, 0);
        while !ended {
            n += 1;
            copy_files(&at("base"), &at("run"));
            let mut conn = open(&at("run"), journal).await;
            let statements = Statements::watch(&mut conn).await;
            let (from, to) = (at("run"), at("killed"));
            statements.stop_with(n, move || copy_files(&from, &to));
            let applied = Replica::new(registry()).apply(&mut conn, &batch).await;
            // A statement that ends before it reads the interrupt is no end of the apply.
            ended = applied.is_ok() && statements.count() < n;
            if ended {
                copy_files(&at("run"), &at("killed"));
            }
            drop(conn);
            hot += usize::from(at("killed-journal").exists());

            let replica = Replica::new(registry());
            let mut conn = open(&at("killed"), journal).await;
            let whole: String = sqlx::query_scalar("PRAGMA integrity_check")
                .fetch_one(&mut conn)
                .await
                .unwrap();
            assert_eq!(whole, "ok", "{journal}, killed at {n}");
            let applied = replica.apply(&mut conn, &batch).await.unwrap();
            if replaces {
                assert_eq!(applied.held.len(), 1, "{journal}, killed at {n}");
                let shown: Vec<String> =
                    sqlx::query_scalar(rows).fetch_all(&mut conn).await.unwrap();
                assert_eq!(
                    shown,
                    [
                        "book Middlemarch",
                        "book Romola",
                        "note kept on Middlemarch",
                        "note quick on Romola"
                    ],
                    "{journal}, killed at {n}"
                );
                // Resolve the local collision and edit the protected row before retry.
                run(
                    &mut conn,
                    "UPDATE notes SET slot = 'free', body = 'mine' WHERE body = 'kept'",
                )
                .await;
                let retry = replica.apply(&mut conn, &batch).await.unwrap();
                assert!(retry.held.is_empty(), "{journal}, killed at {n}");
                let sent = replica.outbox(&mut conn, u32::MAX).await.unwrap().changes;
                let mut other = world.copy(&mut a, 2).await;
                replica.apply(&mut other, &sent).await.unwrap();
                for db in [&mut conn, &mut other] {
                    let shown: Vec<String> = sqlx::query_scalar(rows).fetch_all(db).await.unwrap();
                    assert_eq!(
                        shown,
                        [
                            "book Middlemarch",
                            "book Romola!",
                            "note mine on Middlemarch",
                            "note quick on Romola!"
                        ],
                        "{journal}, killed at {n}"
                    );
                }
                continue;
            }
            assert!(applied.held.is_empty(), "{journal}, killed at {n}");
            let shown: Vec<String> = sqlx::query_scalar(rows).fetch_all(&mut conn).await.unwrap();
            assert_eq!(
                shown,
                [
                    "book Middlemarch",
                    "book Romola!",
                    "note answered on Romola!",
                    "note mine on Middlemarch",
                    "tag made on Romola!"
                ],
                "{journal}, killed at {n}"
            );
            run(
                &mut conn,
                "UPDATE notes SET book_id = (SELECT id FROM books WHERE title = 'Middlemarch')
                  WHERE body = 'answered'",
            )
            .await;
            replica.collect(&mut conn).await.unwrap();
            let sent = replica.outbox(&mut conn, u32::MAX).await.unwrap().changes;
            let named: Vec<(&str, bool)> = sent
                .iter()
                .filter(|c| c.clock.wall_ms > 0)
                .map(|c| (c.field.as_str(), c.value == Value::Text("mine".into())))
                .collect();
            assert_eq!(
                named,
                [("body", true), ("book_id", false)],
                "{journal}, killed at {n}"
            );
            let mut other = world.copy(&mut a, 2).await;
            replica.apply(&mut other, &sent).await.unwrap();
            for conn in [&mut other, &mut conn] {
                let shown: Vec<String> = sqlx::query_scalar(rows).fetch_all(conn).await.unwrap();
                assert_eq!(
                    shown,
                    [
                        "book Middlemarch",
                        "book Romola!",
                        "note mine on Middlemarch",
                        "note quick on Middlemarch",
                        "tag made on Romola!"
                    ],
                    "{journal}, killed at {n}"
                );
            }
        }
        eprintln!("{journal}: {n} statements, {hot} left a journal");
        assert!(n > 50, "{journal}: {n}");
        assert!(journal == "WAL" || hot > 10, "{journal}: {hot}");
    }
}

/// The process ends at any statement of the apply whose trigger makes a book without its identity,
/// or of the collect of the user's edit that gives it one, or of a note that names it: what is left
/// on disk is opened by another, which does all of it again. The user's edit is sent, a note with
/// the book it names, and what the trigger put in the book never replaces what the record it joins
/// holds.
#[tokio::test]
async fn a_row_a_trigger_made_without_an_identity_outlives_a_kill_at_any_statement() {
    const ROWS: &str = "SELECT 'book ' || title || ' ' || COALESCE(isbn, '-') FROM books
        UNION ALL SELECT 'note ' || n.body || ' on ' || b.title
          FROM notes AS n JOIN books AS b ON b.id = n.book_id
        ORDER BY 1";
    let cases: [(&str, &[&str]); 2] = [
        (
            "UPDATE books SET isbn = 'z' WHERE title = 'made'",
            &["book Emma! x", "book Real z"],
        ),
        (
            "INSERT INTO notes (book_id, body) SELECT id, 'mine' FROM books WHERE title = 'made'",
            &[
                "book Emma! x",
                "book Real z",
                "book made -",
                "note mine on made",
            ],
        ),
    ];
    let dir = Scratch(
        PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("made-{}", std::process::id())),
    );
    let _ = std::fs::remove_dir_all(&dir.0);
    std::fs::create_dir_all(&dir.0).unwrap();
    let at = |name: &str| dir.0.join(name);
    for (edit, settled) in cases {
        for collects in [false, true] {
            let world = World::new(8);
            let replica = Replica::new(registry());
            let mut a = world.connect(0).await;
            let mut b = world.connect(1).await;
            for conn in [&mut a, &mut b] {
                for sql in SCHEMA {
                    run(conn, sql).await;
                }
                replica.install(conn).await.unwrap();
            }
            let mut batches = Vec::new();
            let mut taken = 0;
            for sql in [
                "INSERT INTO books (title, isbn) VALUES ('Emma', 'x')",
                "UPDATE books SET title = 'Emma!'",
                "INSERT INTO books (title, isbn) VALUES ('Real', 'z')",
            ] {
                run(&mut a, sql).await;
                replica.collect(&mut a).await.unwrap();
                let all = replica.outbox(&mut a, u32::MAX).await.unwrap().changes;
                batches.push(all[taken..].to_vec());
                taken = all.len();
            }
            replica.apply(&mut b, &batches[0]).await.unwrap();
            run(
                &mut b,
                "CREATE TRIGGER makes AFTER UPDATE OF title ON books WHEN NEW.title = 'Emma!' BEGIN
                 INSERT INTO books (title) VALUES ('made'); END",
            )
            .await;
            if collects {
                replica.apply(&mut b, &batches[1]).await.unwrap();
                run(&mut b, edit).await;
            }
            let _ = std::fs::remove_file(at("base"));
            let mut base = open(&at("base"), "DELETE").await;
            world.restore(&mut b, &mut base).await;
            drop(base);
            for journal in ["DELETE", "WAL"] {
                let (mut n, mut ended) = (0, false);
                while !ended {
                    n += 1;
                    let context = format!("{edit}, {journal}, collects: {collects}, killed at {n}");
                    copy_files(&at("base"), &at("run"));
                    let mut conn = open(&at("run"), journal).await;
                    let statements = Statements::watch(&mut conn).await;
                    let (from, to) = (at("run"), at("killed"));
                    statements.stop_with(n, move || copy_files(&from, &to));
                    let replica = Replica::new(registry());
                    let done = match collects {
                        true => replica.collect(&mut conn).await.is_ok(),
                        false => replica.apply(&mut conn, &batches[1]).await.is_ok(),
                    };
                    ended = done && statements.count() < n;
                    if ended {
                        copy_files(&at("run"), &at("killed"));
                    }
                    drop(conn);

                    let replica = Replica::new(registry());
                    let mut conn = open(&at("killed"), journal).await;
                    let applied = replica.apply(&mut conn, &batches[1]).await.unwrap();
                    assert!(applied.held.is_empty(), "{context}");
                    if !collects {
                        run(&mut conn, edit).await;
                    }
                    replica.collect(&mut conn).await.unwrap();
                    let sent = replica.outbox(&mut conn, u32::MAX).await.unwrap().changes;
                    let applied = replica.apply(&mut conn, &batches[2]).await.unwrap();
                    assert!(applied.held.is_empty(), "{context}");
                    let mut other = world.copy(&mut a, 2).await;
                    replica.apply(&mut other, &sent).await.unwrap();
                    for conn in [&mut other, &mut conn] {
                        let shown: Vec<String> =
                            sqlx::query_scalar(ROWS).fetch_all(conn).await.unwrap();
                        assert_eq!(shown, settled, "{context}: {sent:?}");
                    }
                }
                eprintln!("{journal}, collects: {collects}: {n} statements");
                assert!(n > 20, "{journal}: {n}");
            }
        }
    }
}

/// The process ends at any statement of an apply that moves codes labels follow: one label is
/// carried off its code and given it again, and with a label here that wants a code that goes, the
/// shelf at it waits. What is left on disk is opened by another, which is given the changes again:
/// every label shows what it was sent with or has here, and an edit of it sends nothing else.
#[tokio::test]
async fn an_apply_that_carries_followers_killed_at_any_statement_is_made_whole_when_reopened() {
    let schema = [
        "CREATE TABLE shelves (id INTEGER PRIMARY KEY, code TEXT UNIQUE)",
        "CREATE TABLE labels (id INTEGER PRIMARY KEY, body TEXT,
                              code TEXT REFERENCES shelves(code) ON UPDATE CASCADE)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("shelves", "shelves", "id").field("code"),
            Collection::minted("labels", "labels", "id")
                .field("body")
                .field("code"),
        ])
        .unwrap()
    };
    let labels = "SELECT body || ' ' || code FROM labels ORDER BY 1";
    let replica = Replica::new(registry());
    let dir = Scratch(
        PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("crash-followed-{}", std::process::id())),
    );
    for wanted in [false, true] {
        let world = World::new(9);
        let mut a = world.connect(0).await;
        let mut b = world.connect(1).await;
        for conn in [&mut a, &mut b] {
            for sql in schema {
                run(conn, sql).await;
            }
            replica.install(conn).await.unwrap();
        }
        run(&mut a, "INSERT INTO shelves VALUES (1, 'x'), (2, 'y')").await;
        run(
            &mut a,
            "INSERT INTO labels VALUES (1, 'p', 'x'), (2, 'q', 'y')",
        )
        .await;
        replica.collect(&mut a).await.unwrap();
        let first = replica.outbox(&mut a, u32::MAX).await.unwrap().changes;
        replica.apply(&mut b, &first).await.unwrap();
        for sql in [
            "UPDATE shelves SET code = 'z' WHERE id = 1",
            "UPDATE shelves SET code = 'x' WHERE id = 2",
            "UPDATE labels SET code = 'x' WHERE id = 1",
        ] {
            run(&mut a, sql).await;
        }
        replica.collect(&mut a).await.unwrap();
        let batch = replica.outbox(&mut a, u32::MAX).await.unwrap().changes[first.len()..].to_vec();
        if wanted {
            run(&mut b, "INSERT INTO labels VALUES (9, 'mine', 'y')").await;
        }
        let shown: &[&str] = if wanted {
            &["mine y", "p x", "q y"]
        } else {
            &["p x", "q x"]
        };
        let _ = std::fs::remove_dir_all(&dir.0);
        std::fs::create_dir_all(&dir.0).unwrap();
        let at = |name: &str| dir.0.join(name);
        let mut base = open(&at("base"), "DELETE").await;
        world.restore(&mut b, &mut base).await;
        drop(base);
        {
            let journal = if wanted { "WAL" } else { "DELETE" };
            let (mut n, mut ended) = (0, false);
            while !ended {
                n += 1;
                let when = format!("{journal}, wanted {wanted}, killed at {n}");
                copy_files(&at("base"), &at("run"));
                let mut conn = open(&at("run"), journal).await;
                let statements = Statements::watch(&mut conn).await;
                let (from, to) = (at("run"), at("killed"));
                statements.stop_with(n, move || copy_files(&from, &to));
                let applied = Replica::new(registry()).apply(&mut conn, &batch).await;
                ended = applied.is_ok() && statements.count() < n;
                if ended {
                    copy_files(&at("run"), &at("killed"));
                }
                drop(conn);

                let replica = Replica::new(registry());
                let mut conn = open(&at("killed"), journal).await;
                let applied = replica.apply(&mut conn, &batch).await.unwrap();
                let now: Vec<String> = sqlx::query_scalar(labels)
                    .fetch_all(&mut conn)
                    .await
                    .unwrap();
                if wanted {
                    assert!(!applied.held.is_empty(), "{when}");
                    assert_eq!(now[0], shown[0], "{when}");
                } else {
                    assert!(applied.held.is_empty(), "{when}: {:?}", applied.held);
                    assert_eq!(now, shown, "{when}");
                }
                replica.collect(&mut conn).await.unwrap();
                let outbox = replica.outbox(&mut conn, u32::MAX).await.unwrap();
                replica
                    .acknowledge(&mut conn, outbox.through, &outbox.changes)
                    .await
                    .unwrap();
                run(&mut conn, "UPDATE labels SET body = body || '!'").await;
                replica.collect(&mut conn).await.unwrap();
                let sent = replica.outbox(&mut conn, u32::MAX).await.unwrap().changes;
                assert_eq!(sent.len(), now.len(), "{when}: {sent:#?}");
                assert!(sent.iter().all(|c| c.field == "body"), "{when}: {sent:#?}");
            }
            eprintln!("{journal}, wanted {wanted}: {n} statements");
            assert!(n > 50, "{journal}: {n}");
        }
    }
}

#[tokio::test]
async fn a_collect_stopped_at_any_statement_changes_nothing_and_completes_when_run_again() {
    let statements = every_statement(Op::Collect).await;
    eprintln!("collect: {statements} statements");
    assert!(statements > 20, "{statements}");
}

/// A replica whose tables hold rows written before its first install, with the triggers
/// suspended and rows changed meanwhile, as [`Steps::Resume`] finds it, or not yet installed.
async fn found(world: &World, install: bool) -> (SqliteConnection, Replica) {
    let replica = Replica::new(registry());
    let mut c = world.connect(2).await;
    for sql in SCHEMA {
        run(&mut c, sql).await;
    }
    run(
        &mut c,
        "INSERT INTO books (title, isbn) VALUES ('Middlemarch', 'x'), ('Romola', NULL), ('Felix Holt', 'z')",
    )
    .await;
    run(
        &mut c,
        "INSERT INTO notes (book_id, body) VALUES (1, 'slow'), (2, 'quick'), (3, 'mine')",
    )
    .await;
    run(
        &mut c,
        "INSERT INTO tags (book_id, tag) VALUES (1, 'classic'), (3, 'classic')",
    )
    .await;
    if install {
        replica.install(&mut c).await.unwrap();
        replica.suspend(&mut c).await.unwrap();
        run(&mut c, "UPDATE books SET title = 'Romola!' WHERE id = 2").await;
        run(&mut c, "DELETE FROM notes WHERE id = 1").await;
        run(
            &mut c,
            "INSERT INTO tags (book_id, tag) VALUES (2, 'italy')",
        )
        .await;
    }
    (c, replica)
}

/// Operations made in bounded steps of one row, or whole where they have none.
#[derive(Clone, Copy, Debug)]
enum Steps {
    /// Steps of collecting what [`setting`] left uncollected.
    Collect,
    /// An install over [`setting`], then steps of collecting.
    Install,
    /// A first install over rows found in the tables, then steps of collecting.
    First,
    /// A full comparison while capture remains enabled.
    Rescan,
    /// A resume, which collects whole.
    Resume,
    /// A resume that takes what changed while capture was off as this replica's baseline.
    ResumeBaseline,
    /// An install over [`setting`] of a registry that declares a field and a collection the
    /// tables gained since, which collects whole.
    Upgrade,
    /// An application's open after migrating its tables: capture suspended under the old
    /// registry, a column and a table added and rows written meanwhile, then a resume that takes
    /// what changed as the replica's baseline, under a registry that declares the new field and
    /// collection.
    UpgradeBaseline,
    /// The same open, resumed sending what changed.
    UpgradeSend,
    /// A suspend while a first install in steps has records waiting, which it adopts first.
    Suspend,
    /// A suspend after a table was renamed away and written, whose marks it sets aside.
    SuspendAway,
    /// A resume after a table was renamed away and written, with no suspend: it sets the marks
    /// aside and compares the table.
    ResumeAway,
}

async fn begin(op: Steps) -> (SqliteConnection, Replica) {
    let world = World::new(7);
    match op {
        Steps::Collect | Steps::Install | Steps::Rescan => {
            let (conn, replica, _) = setting(&world).await;
            (conn, replica)
        }
        Steps::First => found(&world, false).await,
        Steps::Resume | Steps::ResumeBaseline => found(&world, true).await,
        Steps::Upgrade => {
            let (mut conn, _, _) = setting(&world).await;
            for sql in [
                "ALTER TABLE books ADD COLUMN pages INTEGER",
                "UPDATE books SET pages = 800 WHERE title = 'Middlemarch'",
                "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT)",
                "INSERT INTO shelves (name) VALUES ('novels'), ('essays')",
            ] {
                run(&mut conn, sql).await;
            }
            (conn, Replica::new(upgraded()))
        }
        Steps::UpgradeBaseline | Steps::UpgradeSend => {
            let (mut conn, _) = found(&world, true).await;
            for sql in [
                "ALTER TABLE books ADD COLUMN pages INTEGER",
                "UPDATE books SET pages = 800 WHERE title = 'Middlemarch'",
                "UPDATE books SET title = 'Felix Holt, the Radical' WHERE id = 3",
                "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT)",
                "INSERT INTO shelves (name) VALUES ('novels'), ('essays')",
                "DELETE FROM tags WHERE tag = 'classic' AND book_id = 3",
            ] {
                run(&mut conn, sql).await;
            }
            (conn, Replica::new(upgraded()))
        }
        Steps::Suspend => {
            let (mut conn, replica) = found(&world, false).await;
            assert!(replica.install_step(&mut conn, 1).await.unwrap().more);
            (conn, replica)
        }
        Steps::SuspendAway | Steps::ResumeAway => away(&world).await,
    }
}

/// A replica whose `books` were collected, then edited without a collect, then renamed away and
/// copied into a new table of the name, the old table kept and written: its capture triggers,
/// gone with it, marked those writes as the collection's.
async fn away(world: &World) -> (SqliteConnection, Replica) {
    let (mut c, replica) = found(world, false).await;
    replica.install(&mut c).await.unwrap();
    replica.collect(&mut c).await.unwrap();
    for sql in [
        "UPDATE books SET title = 'Daniel Deronda' WHERE id = 1",
        "PRAGMA foreign_keys = OFF",
        "PRAGMA legacy_alter_table = ON",
        "ALTER TABLE books RENAME TO books_old",
        "PRAGMA legacy_alter_table = OFF",
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT NOT NULL, isbn TEXT UNIQUE)",
        "INSERT INTO books SELECT id, upper(title), isbn FROM books_old",
        "UPDATE books_old SET isbn = 'old' WHERE id = 1",
        "DELETE FROM books_old WHERE id = 3",
        "PRAGMA foreign_keys = ON",
    ] {
        run(&mut c, sql).await;
    }
    (c, replica)
}

/// The `i`th call of `op`, and whether more follow it.
async fn call(op: Steps, i: usize, replica: &Replica, conn: &mut SqliteConnection) -> Option<bool> {
    let done = match (op, i) {
        (Steps::Install | Steps::First | Steps::Upgrade, 0) => replica.install_step(conn, 1).await,
        (Steps::Rescan, _) => replica.rescan(conn).await,
        (Steps::ResumeBaseline | Steps::UpgradeBaseline, _) => {
            return replica
                .resume(conn, fongo_sync_sqlite::Resume::Baseline)
                .await
                .ok()
                .map(|()| false);
        }
        (Steps::Resume | Steps::UpgradeSend, _) => {
            return replica
                .resume(conn, fongo_sync_sqlite::Resume::Send)
                .await
                .ok()
                .map(|()| false);
        }
        (Steps::Suspend | Steps::SuspendAway, _) => {
            return replica.suspend(conn).await.ok().map(|()| false);
        }
        (Steps::ResumeAway, _) => {
            return replica
                .resume(conn, fongo_sync_sqlite::Resume::Send)
                .await
                .ok()
                .map(|()| false);
        }
        _ => replica.collect_step(conn, 1).await.counted(),
    };
    done.ok().map(|collected| collected.more)
}

/// What was sent, without the gids and clocks a call made again mints anew.
async fn sent(replica: &Replica, conn: &mut SqliteConnection) -> Vec<String> {
    let mut out: Vec<String> = replica
        .outbox(conn, u32::MAX)
        .await
        .unwrap()
        .changes
        .iter()
        .map(|c| {
            let value = match &c.value {
                fongo_sync_sqlite::core::Value::Ref(_) => "a reference".to_string(),
                other => format!("{other:?}"),
            };
            format!("{} {} {value}", c.collection, c.field)
        })
        .collect();
    out.sort();
    out
}

/// Runs `op`'s calls from the `from`th until none is left; the number of calls.
async fn finish(op: Steps, from: usize, replica: &Replica, conn: &mut SqliteConnection) -> usize {
    let mut i = from;
    loop {
        let more = call(op, i, replica, conn).await.expect("a call fails");
        i += 1;
        if !more {
            return i;
        }
    }
}

/// Whether capture is suspended as `op` leaves it once finished.
async fn suspended(
    op: Steps,
    replica: &Replica,
    conn: &mut SqliteConnection,
) -> Result<(), String> {
    let suspended = replica.suspended(conn).await.map_err(|e| e.to_string())?;
    if suspended != matches!(op, Steps::Suspend | Steps::SuspendAway) {
        return Err(format!("{op:?} left capture suspended: {suspended}"));
    }
    Ok(())
}

/// Stops each call of `op` at each of its statements in turn: a call stopped changes nothing,
/// and the calls that follow, that one first, finish with the rows and sent changes of a run never
/// stopped, nothing left to collect, and capture suspended only by a suspend. Returns the
/// statements counted.
async fn every_statement_of_every_step(op: Steps) -> u64 {
    let (mut conn, replica) = begin(op).await;
    let calls = finish(op, 0, &replica, &mut conn).await;
    let expected = (shown(&mut conn).await, sent(&replica, &mut conn).await);
    assert!(
        replica
            .inspect(&mut conn)
            .await
            .unwrap()
            .uncollected
            .is_empty(),
        "{op:?} left rows to collect"
    );
    suspended(op, &replica, &mut conn).await.unwrap();
    let mut total = 0;
    for i in 0..calls {
        let (mut conn, replica) = begin(op).await;
        for j in 0..i {
            call(op, j, &replica, &mut conn).await.unwrap();
        }
        let statements = Statements::watch(&mut conn).await;
        call(op, i, &replica, &mut conn).await.unwrap();
        let count = statements.count();
        total += count;
        for n in 1..=count {
            let (mut conn, replica) = begin(op).await;
            for j in 0..i {
                call(op, j, &replica, &mut conn).await.unwrap();
            }
            let before = dump(&mut conn).await;
            let statements = Statements::watch(&mut conn).await;
            statements.stop_at(n);
            let stopped = call(op, i, &replica, &mut conn).await.is_none();
            statements.stop_at(0);
            let from = if stopped {
                assert_eq!(
                    dump(&mut conn).await,
                    before,
                    "{op:?} call {i} stopped at statement {n} left a change"
                );
                i
            } else {
                i + 1
            };
            if from < calls {
                finish(op, from, &replica, &mut conn).await;
            }
            assert_eq!(
                (shown(&mut conn).await, sent(&replica, &mut conn).await),
                expected,
                "{op:?} call {i} stopped at statement {n}, then finished"
            );
            assert!(
                replica
                    .inspect(&mut conn)
                    .await
                    .unwrap()
                    .uncollected
                    .is_empty(),
                "{op:?} call {i} stopped at statement {n} left rows to collect"
            );
            suspended(op, &replica, &mut conn)
                .await
                .unwrap_or_else(|e| panic!("call {i} stopped at statement {n}: {e}"));
        }
    }
    eprintln!("{op:?}: {calls} calls, {total} statements");
    assert!(
        calls > 1
            || matches!(
                op,
                Steps::Rescan
                    | Steps::Resume
                    | Steps::ResumeBaseline
                    | Steps::UpgradeBaseline
                    | Steps::UpgradeSend
                    | Steps::Upgrade
                    | Steps::First
                    | Steps::Suspend
                    | Steps::SuspendAway
                    | Steps::ResumeAway
            ),
        "{op:?} took one step"
    );
    total
}

#[tokio::test]
async fn a_step_of_collecting_stopped_at_any_statement_changes_nothing_and_the_steps_finish() {
    every_statement_of_every_step(Steps::Collect).await;
}

#[tokio::test]
async fn a_step_of_installing_stopped_at_any_statement_changes_nothing_and_the_steps_finish() {
    every_statement_of_every_step(Steps::Install).await;
    every_statement_of_every_step(Steps::First).await;
}

#[tokio::test]
async fn a_rescan_stopped_at_any_statement_changes_nothing_and_completes_when_run_again() {
    every_statement_of_every_step(Steps::Rescan).await;
}

#[tokio::test]
async fn a_resume_stopped_at_any_statement_changes_nothing_and_completes_when_run_again() {
    every_statement_of_every_step(Steps::Resume).await;
}

#[tokio::test]
async fn a_resume_taking_a_baseline_stopped_at_any_statement_changes_nothing_and_completes() {
    every_statement_of_every_step(Steps::ResumeBaseline).await;
}

#[tokio::test]
async fn a_step_of_installing_a_changed_registry_stopped_at_any_statement_changes_nothing() {
    every_statement_of_every_step(Steps::Upgrade).await;
}

#[tokio::test]
async fn an_open_after_migrations_resumed_under_a_changed_registry_stopped_at_any_statement() {
    every_statement_of_every_step(Steps::UpgradeBaseline).await;
    every_statement_of_every_step(Steps::UpgradeSend).await;
}

#[tokio::test]
async fn a_suspend_stopped_at_any_statement_changes_nothing_and_completes_when_run_again() {
    every_statement_of_every_step(Steps::Suspend).await;
}

#[tokio::test]
async fn setting_marks_aside_stopped_at_any_statement_changes_nothing_and_completes_when_run_again()
{
    every_statement_of_every_step(Steps::SuspendAway).await;
    every_statement_of_every_step(Steps::ResumeAway).await;
}

/// Polls `future` until it has been pending `polls` times, then drops it. Whether it finished.
async fn dropped_after<F: std::future::Future>(future: F, polls: usize) -> Option<F::Output> {
    let mut future = std::pin::pin!(future);
    let mut pending = 0;
    std::future::poll_fn(|cx| match future.as_mut().poll(cx) {
        std::task::Poll::Ready(out) => std::task::Poll::Ready(Some(out)),
        std::task::Poll::Pending if pending == polls => std::task::Poll::Ready(None),
        std::task::Poll::Pending => {
            pending += 1;
            std::task::Poll::Pending
        }
    })
    .await
}

/// Each call of `op` dropped at each point it waits: the database is as before the call or as
/// after it, the connection still serves, and the calls that follow finish the job.
async fn every_suspension_of_every_step(op: Steps) {
    let (mut conn, replica) = begin(op).await;
    let calls = finish(op, 0, &replica, &mut conn).await;
    let expected = (shown(&mut conn).await, sent(&replica, &mut conn).await);
    for i in 0..calls {
        for polls in 0.. {
            let (mut conn, replica) = begin(op).await;
            for j in 0..i {
                call(op, j, &replica, &mut conn).await.unwrap();
            }
            let before = dump(&mut conn).await;
            if dropped_after(call(op, i, &replica, &mut conn), polls)
                .await
                .is_some()
            {
                assert!(polls > 0, "{op:?} call {i} never waits");
                break;
            }
            let now = dump(&mut conn).await;
            let from = if now == before { i } else { i + 1 };
            if from > i && calls > i + 1 {
                finish(op, from, &replica, &mut conn).await;
            } else if from == i {
                finish(op, i, &replica, &mut conn).await;
            }
            assert_eq!(
                (shown(&mut conn).await, sent(&replica, &mut conn).await),
                expected,
                "{op:?} call {i} dropped after {polls} polls"
            );
            suspended(op, &replica, &mut conn)
                .await
                .unwrap_or_else(|e| panic!("call {i} dropped after {polls} polls: {e}"));
        }
    }
}

#[tokio::test]
async fn a_step_dropped_where_it_waits_is_whole_or_not_done_and_the_steps_finish() {
    for op in [
        Steps::Collect,
        Steps::Install,
        Steps::First,
        Steps::Resume,
        Steps::Rescan,
        Steps::Suspend,
        Steps::SuspendAway,
        Steps::ResumeAway,
    ] {
        every_suspension_of_every_step(op).await;
    }
}

/// No transaction or savepoint of a step is left open, whether it ran with no transaction open
/// or inside the caller's, and stopped at any statement or not.
async fn no_transaction_left(conn: &mut SqliteConnection) -> Result<(), String> {
    use sqlx::Connection;
    if conn.is_in_transaction() {
        return Err("sqlx counts a transaction".into());
    }
    sqlx::query("BEGIN")
        .execute(&mut *conn)
        .await
        .map_err(|e| format!("BEGIN: {e}"))?;
    for savepoint in ["fongo", "fongo_step"] {
        if sqlx::query(AssertSqlSafe(format!("RELEASE {savepoint}")))
            .execute(&mut *conn)
            .await
            .is_ok()
        {
            return Err(format!("savepoint {savepoint} left"));
        }
    }
    sqlx::query("ROLLBACK")
        .execute(&mut *conn)
        .await
        .map_err(|e| format!("ROLLBACK: {e}"))?;
    Ok(())
}

#[tokio::test]
async fn a_step_stopped_at_any_statement_leaves_no_transaction_open() {
    let (mut conn, replica) = begin(Steps::Collect).await;
    let statements = Statements::watch(&mut conn).await;
    replica.collect_step(&mut conn, 1).await.counted().unwrap();
    let count = statements.count();
    for n in 1..=count {
        let (mut conn, replica) = begin(Steps::Collect).await;
        let statements = Statements::watch(&mut conn).await;
        statements.stop_at(n);
        let step = replica.collect_step(&mut conn, 1).await.counted();
        statements.stop_at(0);
        no_transaction_left(&mut conn)
            .await
            .unwrap_or_else(|e| panic!("statement {n}: {e}; {step:?}"));
        let (mut conn, replica) = begin(Steps::Collect).await;
        let statements = Statements::watch(&mut conn).await;
        sqlx::query("BEGIN").execute(&mut conn).await.unwrap();
        statements.stop_at(n + 1);
        let step = replica.collect_step(&mut conn, 1).await.counted();
        statements.stop_at(0);
        for savepoint in ["fongo", "fongo_step"] {
            assert!(
                sqlx::query(AssertSqlSafe(format!("RELEASE {savepoint}")))
                    .execute(&mut conn)
                    .await
                    .is_err(),
                "in a transaction, statement {n}: savepoint {savepoint} left; {step:?}"
            );
        }
        let _ = sqlx::query("ROLLBACK").execute(&mut conn).await;
    }
}

/// A step that cannot take the write lock, or cannot commit while another connection reads,
/// fails with nothing collected and the connection sound, in either journal mode; the steps
/// then finish.
#[tokio::test]
async fn a_step_kept_from_the_lock_leaves_the_connection_sound() {
    use sqlx::ConnectOptions;
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("crash-busy-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    for journal in ["delete", "wal"] {
        let path = dir.join(format!("{journal}.db"));
        let options = sqlx::sqlite::SqliteConnectOptions::new()
            .filename(&path)
            .create_if_missing(true)
            .foreign_keys(true)
            .busy_timeout(std::time::Duration::from_millis(100));
        let mut a = options.connect().await.unwrap();
        run(&mut a, &format!("PRAGMA journal_mode = {journal}")).await;
        for sql in SCHEMA {
            run(&mut a, sql).await;
        }
        let replica = Replica::new(registry());
        replica.install(&mut a).await.unwrap();
        run(
            &mut a,
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 300)
             INSERT INTO books (title) SELECT 'Middlemarch ' || i FROM n",
        )
        .await;
        let before = replica.uncollected_rows(&mut a, usize::MAX).await.unwrap();
        let mut other = options.connect().await.unwrap();
        run(&mut other, "BEGIN IMMEDIATE").await;
        assert!(replica.collect_step(&mut a, 100).await.counted().is_err());
        no_transaction_left(&mut a).await.unwrap();
        run(&mut other, "ROLLBACK").await;
        assert_eq!(
            replica.uncollected_rows(&mut a, usize::MAX).await.unwrap(),
            before
        );
        run(&mut other, "BEGIN").await;
        run(&mut other, "SELECT count(*) FROM books").await;
        let step = replica.collect_step(&mut a, 100).await.counted();
        no_transaction_left(&mut a).await.unwrap();
        run(&mut other, "COMMIT").await;
        if step.is_err() {
            assert_eq!(
                replica.uncollected_rows(&mut a, usize::MAX).await.unwrap(),
                before
            );
        }
        support::collect_in_steps(&replica, &mut a, 100).await;
        assert_eq!(
            replica.uncollected_rows(&mut a, usize::MAX).await.unwrap(),
            0
        );
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// An upgrade that has to defer a whole row, or the next collect after
/// the application shortens the value. Both start with an empty outbox.
async fn oversized_upgrade(releasing: bool) -> (SqliteConnection, Replica) {
    let mut conn = World::new(71).connect(0).await;
    run(
        &mut conn,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, title TEXT, a TEXT, b TEXT)",
    )
    .await;
    let table = Collection::minted("t", "t", "id").field("title");
    let old =
        Replica::new(Registry::new(vec![table.clone()]).unwrap()).with_max_envelope(Some(400));
    old.install(&mut conn).await.unwrap();
    run(&mut conn, "INSERT INTO t VALUES (1, 'book', NULL, NULL)").await;
    old.collect(&mut conn).await.unwrap();
    let outbox = old.outbox(&mut conn, u32::MAX).await.unwrap();
    old.acknowledge(&mut conn, outbox.through, &outbox.changes)
        .await
        .unwrap();
    run(
        &mut conn,
        &format!(
            "UPDATE t SET title = 'edited', a = '{}', b = 'found'",
            "x".repeat(500)
        ),
    )
    .await;
    let replica = Replica::new(Registry::new(vec![table.field("a").field("b")]).unwrap());
    if releasing {
        assert_eq!(
            replica
                .install_reported(&mut conn)
                .await
                .unwrap()
                .too_large
                .len(),
            1
        );
        run(&mut conn, "UPDATE t SET a = 'short'").await;
    }
    (conn, replica)
}

#[tokio::test]
async fn interrupted_upgrade_and_release_retry_without_partial_writes() {
    for releasing in [false, true] {
        let operation = async |r: &Replica, conn: &mut SqliteConnection| {
            if releasing {
                r.collect_reported(conn).await
            } else {
                r.install_reported(conn).await
            }
        };
        let (mut conn, replica) = oversized_upgrade(releasing).await;
        let watch = Statements::watch(&mut conn).await;
        let ok = operation(&replica, &mut conn).await.unwrap();
        let count = watch.count();
        assert_eq!(ok.too_large.len(), usize::from(!releasing));
        assert_eq!(ok.produced, if releasing { 3 } else { 0 });
        let expected = dump(&mut conn).await;
        for n in 1..=count {
            let (mut conn, replica) = oversized_upgrade(releasing).await;
            let before = dump(&mut conn).await;
            let watch = Statements::watch(&mut conn).await;
            watch.stop_at(n);
            let result = operation(&replica, &mut conn).await;
            watch.stop_at(0);
            if result.is_err() {
                assert_eq!(
                    dump(&mut conn).await,
                    before,
                    "partial result at statement {n}, releasing {releasing}"
                );
                operation(&replica, &mut conn).await.unwrap();
            }
            assert_eq!(
                dump(&mut conn).await,
                expected,
                "different result at statement {n}, releasing {releasing}"
            );
        }
        assert!(count > 0);
    }
}
