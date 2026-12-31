//! Two versions of one application, an older registry and a newer one that adds a field or a
//! collection, used in turn on one database, as two programs of the application at different
//! versions sharing one data directory do. A registry that lacks a field a registry this database
//! was installed under declared is refused by every operation, changing nothing, so an edit the
//! newer one's user makes reaches every replica once the newer program runs again. A collection
//! the older registry lacks is left without triggers by its install, so the newer one finds
//! capture lost and resumes; but a registry that lacks a collection whose rows name rows of its
//! own is refused too, since what it did to those would reach the others unseen.

mod support;

use fongo_sync_sqlite::core::{ALIAS, Change, DELETED, Gid, Hlc, Value};
use fongo_sync_sqlite::{Collection, Error, HeldReason, Registry, Replica, Resume};
use sqlx::SqliteConnection;
use support::Counted;
use support::peer::{Peer, later};
use support::statements::Statements;

const SCHEMA: &[&str] = &[
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, subtitle TEXT)",
    "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT)",
];

fn older() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id").field("title"),
    ])
    .unwrap()
}

fn newer() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("subtitle"),
    ])
    .unwrap()
}

fn newer_together() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("subtitle")
            .together(&["title", "subtitle"]),
    ])
    .unwrap()
}

fn newer_collection() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id").field("title"),
        Collection::minted("shelves", "shelves", "id").field("name"),
    ])
    .unwrap()
}

#[derive(Clone, Copy)]
enum When {
    /// The newer program's user edits; the older program installs, then the newer one again.
    BeforeOlderInstalls,
    /// The older program installs; the user edits through the newer program before it installs
    /// again.
    WhileOlderInstalled,
}

/// Device `b`, on the newer registry, sets `edited` to 'x', and device `a` takes it. Then on
/// `a` the user sets it to 'y' while the older program opens the database, and `a` sends once
/// the newer program opens it again. Where the newer install refuses, as capture lost, `a`
/// resumes sending what changed. Returns what `a` shows, what it sent, and what `b` shows after
/// taking it.
async fn alternate(
    newer: fn() -> Registry,
    table: &str,
    edited: &str,
    when: When,
) -> (Vec<String>, Vec<Change>, Vec<String>) {
    let mut hub = Vec::new();
    let mut a = Peer::new(SCHEMA, newer()).await;
    let mut b = Peer::new(SCHEMA, newer()).await;
    a.checking = false;
    b.checking = false;
    b.run(&format!("INSERT INTO {table} (id) VALUES (1)")).await;
    b.sync(&mut hub).await;
    later();
    b.run(&format!("UPDATE {table} SET {edited} = 'x'")).await;
    b.sync(&mut hub).await;
    a.sync(&mut hub).await;
    let read = format!("SELECT {edited} FROM {table}");
    assert_eq!(a.lines(&read).await, ["x"]);

    later();
    let edit = format!("UPDATE {table} SET {edited} = 'y'");
    let lacks_a_field = table == "books";
    match when {
        When::BeforeOlderInstalls => {
            a.run(&edit).await;
            opens_older(&mut a.conn, lacks_a_field).await;
        }
        When::WhileOlderInstalled => {
            opens_older(&mut a.conn, lacks_a_field).await;
            a.run(&edit).await;
        }
    }
    a.replica = Replica::new(newer());
    let replica = a.replica.clone();
    match replica.install(&mut a.conn).await {
        Ok(_) => {}
        Err(Error::Suspended) => replica.resume(&mut a.conn, Resume::Send).await.unwrap(),
        Err(e) => panic!("{e}"),
    }
    let sent = a.push(&mut hub).await;
    b.pull(&hub).await;
    (a.lines(&read).await, sent, b.lines(&read).await)
}

async fn assert_kept(newer: fn() -> Registry, table: &str, edited: &str, when: When) {
    let (here, sent, there) = alternate(newer, table, edited, when).await;
    assert_eq!(here, ["y"], "sent {sent:?}");
    assert_eq!(there, ["y"], "sent {sent:?}");
}

/// The older program installs its registry: refused, changing nothing, where it lacks a field the
/// database knows.
async fn opens_older(conn: &mut SqliteConnection, refused: bool) {
    let older = Replica::new(older());
    if refused {
        let before = dump(conn).await;
        newer_registry(older.install(conn).await);
        assert_eq!(dump(conn).await, before);
    } else {
        older.install(conn).await.unwrap();
    }
}

/// Requires `outcome` to be the refusal of a registry lacking `books.subtitle`.
#[track_caller]
fn newer_registry<T: std::fmt::Debug>(outcome: Result<T, Error>) {
    match outcome {
        Err(Error::NewerRegistry { collection, field }) => {
            assert_eq!((collection.as_str(), field.as_str()), ("books", "subtitle"));
        }
        other => panic!("{other:?}"),
    }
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

#[tokio::test]
async fn an_edit_to_a_new_field_made_before_the_older_registry_is_refused_is_kept() {
    assert_kept(newer, "books", "subtitle", When::BeforeOlderInstalls).await;
}

#[tokio::test]
async fn an_edit_to_a_new_field_made_after_the_older_registry_is_refused_is_kept() {
    assert_kept(newer, "books", "subtitle", When::WhileOlderInstalled).await;
}

#[tokio::test]
async fn an_edit_to_a_new_field_in_a_set_made_before_the_older_registry_is_refused_is_kept() {
    assert_kept(
        newer_together,
        "books",
        "subtitle",
        When::BeforeOlderInstalls,
    )
    .await;
}

#[tokio::test]
async fn an_edit_to_a_new_field_in_a_set_made_after_the_older_registry_is_refused_is_kept() {
    assert_kept(
        newer_together,
        "books",
        "subtitle",
        When::WhileOlderInstalled,
    )
    .await;
}

#[tokio::test]
async fn an_edit_to_a_new_collection_made_before_the_older_registry_installs_is_kept() {
    assert_kept(
        newer_collection,
        "shelves",
        "name",
        When::BeforeOlderInstalls,
    )
    .await;
}

#[tokio::test]
async fn an_edit_to_a_new_collection_made_while_the_older_registry_is_installed_is_kept() {
    assert_kept(
        newer_collection,
        "shelves",
        "name",
        When::WhileOlderInstalled,
    )
    .await;
}

/// The older program was running when the newer one installed its registry, and goes on without
/// installing again.
#[tokio::test]
async fn an_edit_to_a_new_collection_outlives_a_collect_by_an_older_program_still_running() {
    for older_collects in [false, true] {
        let mut hub = Vec::new();
        let mut a = Peer::new(SCHEMA, older()).await;
        a.checking = false;
        let running = a.replica.clone();
        a.upgrade(newer_collection()).await;
        a.run("INSERT INTO shelves (id, name) VALUES (1, 'x')")
            .await;
        a.push(&mut hub).await;
        a.run("UPDATE shelves SET name = 'y'").await;
        if older_collects {
            running.collect(&mut a.conn).await.unwrap();
        }
        let sent = a.push(&mut hub).await;
        assert!(
            sent.iter()
                .any(|c| c.field == "name" && c.value == Value::Text("y".into())),
            "older program collected: {older_collects}; sent {sent:?}"
        );
    }
}

/// A device whose older program runs on after the newer one has installed, and the older
/// program's replica. Shelf 1 is named 'x', and sent.
async fn both_running(hub: &mut Vec<Change>) -> (Peer, Replica) {
    let mut a = Peer::new(SCHEMA, older()).await;
    a.checking = false;
    let running = a.replica.clone();
    a.upgrade(newer_collection()).await;
    a.run("INSERT INTO shelves (id, name) VALUES (1, 'x')")
        .await;
    a.run("INSERT INTO books (id, title) VALUES (1, 'Romola')")
        .await;
    a.push(hub).await;
    (a, running)
}

const SHELVES: &str = "SELECT name FROM shelves ORDER BY id";

/// What the older program does while a shelf waits to be sent, each more than once.
#[derive(Clone, Copy, Debug)]
enum Older {
    Collects,
    Steps,
    Applies,
}

impl Older {
    async fn acts(
        self,
        running: &Replica,
        conn: &mut SqliteConnection,
        incoming: &[Change],
    ) -> Result<(), Error> {
        match self {
            Older::Collects => running.collect(conn).await.map(drop),
            Older::Steps => running.collect_step(conn, 1).await.map(drop),
            Older::Applies => running.apply(conn, incoming).await.map(drop),
        }
    }
}

/// The older program is ended at each statement of what it does, does it again, and again: the
/// newer program sends its edits, made before and between, and the replicas agree.
#[tokio::test]
async fn an_edit_to_a_new_collection_outlives_an_older_program_stopped_at_any_statement() {
    for act in [Older::Collects, Older::Steps, Older::Applies] {
        let mut n = 1;
        loop {
            let mut hub = Vec::new();
            let (mut a, running) = both_running(&mut hub).await;
            let mut b = Peer::new(SCHEMA, newer_collection()).await;
            b.checking = false;
            b.pull(&hub).await;
            b.run("UPDATE books SET title = 'Middlemarch'").await;
            b.run("INSERT INTO shelves (id, name) VALUES (2, 'theirs')")
                .await;
            b.push(&mut hub).await;
            let incoming = hub[a.taken.len()..].to_vec();
            a.run("UPDATE shelves SET name = 'y' WHERE id = 1").await;
            a.run("INSERT INTO books (id, title) VALUES (2, 'Felix Holt')")
                .await;
            let before = dump(&mut a.conn).await;
            let statements = Statements::watch(&mut a.conn).await;
            statements.stop_at(n);
            let whole = act.acts(&running, &mut a.conn, &incoming).await.is_ok();
            statements.stop_at(0);
            if !whole {
                assert_eq!(dump(&mut a.conn).await, before, "{act:?} stopped at {n}");
                act.acts(&running, &mut a.conn, &incoming).await.unwrap();
            }
            a.run("INSERT INTO shelves (id, name) VALUES (3, 'z')")
                .await;
            act.acts(&running, &mut a.conn, &incoming).await.unwrap();
            let sent = a.push(&mut hub).await;
            for name in ["y", "z"] {
                assert!(
                    sent.iter().any(|c| c.value == Value::Text(name.into())),
                    "{act:?} stopped at {n}: sent {sent:?}"
                );
            }
            // The newer program opens again, which takes what the older one received for it.
            a.install().await;
            a.cursor = 0;
            a.pull(&hub).await;
            b.pull(&hub).await;
            let mut shelves = a.lines(SHELVES).await;
            shelves.sort();
            assert_eq!(shelves, ["theirs", "y", "z"], "{act:?} stopped at {n}");
            let mut theirs = b.lines(SHELVES).await;
            theirs.sort();
            assert_eq!(theirs, shelves, "{act:?} stopped at {n}");
            let books = "SELECT title FROM books ORDER BY title";
            assert_eq!(a.lines(books).await, ["Felix Holt", "Middlemarch"]);
            assert_eq!(b.lines(books).await, ["Felix Holt", "Middlemarch"]);
            if whole {
                break;
            }
            n += 1;
        }
        assert!(n > 10, "{act:?} ran {n} statements");
    }
}

/// The edits an older program leaves are none of its own to send: it counts none waiting, its
/// steps end, and it asks for no sync, but answers that something is pending, as a file only a
/// shelf not yet collected names must not be retired. The newer program counts them.
#[tokio::test]
async fn an_older_program_goes_idle_over_the_edits_it_leaves() {
    let mut hub = Vec::new();
    let (mut a, running) = both_running(&mut hub).await;
    for i in 0..300 {
        a.run(&format!("INSERT INTO shelves (name) VALUES ('s{i}')"))
            .await;
    }
    a.run("UPDATE books SET title = 'Middlemarch'").await;
    let c = &mut a.conn;
    assert_eq!(running.uncollected_rows(c, usize::MAX).await.unwrap(), 1);
    assert_eq!(running.uncollected_rows(c, 1).await.unwrap(), 1);
    let start = running.mark(c).await.unwrap();
    let step = running.collect_step(c, 1).await.unwrap();
    assert!(!step.more, "{step:?}");
    assert_eq!((step.rows, step.produced), (1, 1));
    for _ in 0..2 {
        let step = running.collect_step(c, 1).await.unwrap();
        assert_eq!((step.rows, step.produced, step.more), (0, 0, false));
    }
    let outbox = running.outbox(c, 10).await.unwrap();
    running
        .acknowledge(c, outbox.through, &outbox.changes)
        .await
        .unwrap();
    assert_eq!(running.uncollected_rows(c, usize::MAX).await.unwrap(), 0);
    assert_eq!(running.unsent_since(c, &start).await.unwrap(), None);
    assert_eq!(running.undelivered(c).await.unwrap(), None);
    assert!(!running.nothing_pending(c).await.unwrap());

    let newer = a.replica.clone();
    let c = &mut a.conn;
    assert_eq!(newer.uncollected_rows(c, usize::MAX).await.unwrap(), 300);
    let sent = a.push(&mut hub).await;
    assert_eq!(sent.iter().filter(|c| c.field == "name").count(), 300);
    assert!(running.nothing_pending(&mut a.conn).await.unwrap());
}

/// An edit the older program left is dated when it was made: a later one made elsewhere, which
/// the older program received meanwhile, wins over it everywhere once the newer program opens.
#[tokio::test]
async fn an_edit_an_older_program_left_loses_to_a_later_one_it_received() {
    for older_applies in [false, true] {
        let mut hub = Vec::new();
        let (mut a, running) = both_running(&mut hub).await;
        let mut b = Peer::new(SCHEMA, newer_collection()).await;
        b.checking = false;
        b.pull(&hub).await;
        a.cursor = hub.len();
        later();
        a.run("UPDATE shelves SET name = 'earlier'").await;
        later();
        b.run("UPDATE shelves SET name = 'later'").await;
        b.push(&mut hub).await;
        if older_applies {
            let incoming = &hub[a.cursor..];
            running.apply(&mut a.conn, incoming).await.unwrap();
            running.apply(&mut a.conn, incoming).await.unwrap();
            a.install().await;
        } else {
            a.pull(&hub).await;
        }
        a.push(&mut hub).await;
        b.pull(&hub).await;
        let shown = (a.lines(SHELVES).await, b.lines(SHELVES).await);
        let later = vec!["later".to_string()];
        assert_eq!(shown, (later.clone(), later), "older: {older_applies}");
    }
}

/// Two devices whose users write shelves and books in turn, one of them through a newer program
/// beside an older one that goes on collecting, sending and receiving, in 30 random orders. The
/// last write to each row stands on both devices once the newer program has opened again. Only
/// where the shelf was written on both at once may the other write stand: one the older program
/// left is collected, and dated, after books written later.
#[tokio::test]
async fn the_last_write_to_each_row_stands_whatever_order_two_versions_of_a_program_sync_in() {
    for seed in 0..30u64 {
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let mut random = |below: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 33) % below
        };
        let mut hub = Vec::new();
        let (mut a, running) = both_running(&mut hub).await;
        let newer = a.replica.clone();
        let mut b = Peer::new(SCHEMA, newer_collection()).await;
        b.checking = false;
        b.pull(&hub).await;
        a.cursor = hub.len();
        let mut last = ["x".to_string(), "Romola".to_string()];
        // The write to the shelf on `a` not collected when `b` last wrote it.
        let (mut left, mut at_once) = (false, None);
        let mut done = Vec::new();
        for n in 0..40 {
            let act = random(12);
            done.push(act);
            match act {
                0..=4 => {
                    std::thread::sleep(std::time::Duration::from_millis(2));
                    // Shelves more than books, and more on the device of the two programs.
                    let book = random(3) == 0;
                    let edit = if book {
                        format!("UPDATE books SET title = '{n}'")
                    } else {
                        format!("UPDATE shelves SET name = '{n}'")
                    };
                    if !book {
                        at_once = (left && act >= 3).then(|| at_once.unwrap_or(last[0].clone()));
                        left |= act < 3;
                    }
                    last[usize::from(book)] = n.to_string();
                    if act < 3 { &mut a } else { &mut b }.run(&edit).await;
                }
                5 => drop(running.collect(&mut a.conn).await.unwrap()),
                6 => drop(running.collect_step(&mut a.conn, 1).await.unwrap()),
                7 | 8 => {
                    a.replica = if act == 7 { &running } else { &newer }.clone();
                    a.push(&mut hub).await;
                    a.pull(&hub).await;
                    a.replica = newer.clone();
                    left &= act == 7;
                }
                9 => {
                    a.install().await;
                    left = false;
                }
                _ => drop(b.sync(&mut hub).await),
            }
        }
        a.install().await;
        for _ in 0..2 {
            a.sync(&mut hub).await;
            b.sync(&mut hub).await;
        }
        if let Some(name) = at_once
            && a.lines(SHELVES).await == [name.clone()]
        {
            last[0] = name;
        }
        for peer in [&mut a, &mut b] {
            let rows = "SELECT name FROM shelves UNION ALL SELECT title FROM books";
            assert_eq!(peer.lines(rows).await, last, "seed {seed}: {done:?}");
            assert_eq!(peer.int("SELECT count(*) FROM fongo_dirty").await, 0);
        }
    }
}

/// Rows a first install in steps found, with the record of the registry it had lost: an older
/// program that collects cannot adopt the shelves among them, and leaves them to be collected.
#[tokio::test]
async fn rows_found_of_a_new_collection_outlive_an_older_program_without_the_record_of_their_registry()
 {
    for lost in [
        "DELETE FROM fongo_meta WHERE key = 'found_registry'",
        "UPDATE fongo_meta SET value = 1 WHERE key = 'found_registry'",
    ] {
        for older_collects in [false, true] {
            let mut a = Peer::bare(SCHEMA, newer_collection()).await;
            a.checking = false;
            a.run("INSERT INTO shelves (id, name) VALUES (1, 'x'), (2, 'y'), (3, 'z')")
                .await;
            let newer = a.replica.clone();
            assert!(newer.install_step(&mut a.conn, 1).await.unwrap().more);
            a.run(lost).await;
            if older_collects {
                let running = Replica::new(older());
                running.collect(&mut a.conn).await.unwrap();
                running.collect(&mut a.conn).await.unwrap();
            }
            let sent = a.push(&mut Vec::new()).await;
            let names = sent.iter().filter(|c| c.field == "name").count();
            assert_eq!(names, 3, "older: {older_collects}, {lost}: {sent:?}");
        }
    }
}

/// What a pin of an older layout shows is filled in by the first install whose registry has its
/// collection, not forgotten by one before it that lacks it.
#[tokio::test]
async fn a_pin_of_a_collection_an_upgrading_registry_leaves_out_is_shown_when_it_comes_back() {
    let mut a = Peer::new(SCHEMA, newer_collection()).await;
    a.checking = false;
    a.run("INSERT INTO shelves (id, name) VALUES (1, 'x')")
        .await;
    a.push(&mut Vec::new()).await;
    let replica = a.replica.clone();
    replica.suspend(&mut a.conn).await.unwrap();
    a.run("UPDATE shelves SET name = 'own'").await;
    replica.resume(&mut a.conn, Resume::Baseline).await.unwrap();
    support::unnumbered_marks(&mut a.conn).await;
    for sql in [
        "DROP INDEX fongo_shadow_files",
        "DROP INDEX fongo_foreign_files",
        "DROP INDEX fongo_pins_files",
        "ALTER TABLE fongo_pins DROP COLUMN shown",
        "UPDATE fongo_meta SET value = 4 WHERE key = 'layout'",
    ] {
        a.run(sql).await;
    }
    let older = Replica::new(older());
    older.install(&mut a.conn).await.unwrap();
    replica.resume(&mut a.conn, Resume::Send).await.unwrap();
    let shown = a.lines("SELECT shown FROM fongo_pins").await;
    assert_eq!(shown, ["own"]);
}

/// Shelves that name books, and books two of which an `isbn` may make one.
const NAMING: &[&str] = &[
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, isbn TEXT)",
    "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT,
        book_id INTEGER REFERENCES books(id) ON DELETE SET NULL)",
];

fn naming() -> [Registry; 2] {
    let books = Collection::minted("books", "books", "id")
        .field("title")
        .field("isbn")
        .identity(&["isbn"]);
    let shelves = Collection::minted("shelves", "shelves", "id")
        .field("name")
        .reference("book_id", "books");
    [
        Registry::new(vec![books.clone()]).unwrap(),
        Registry::new(vec![books, shelves]).unwrap(),
    ]
}

/// The title of the book each shelf names.
const NAMED: &str = "SELECT coalesce((SELECT title FROM books WHERE id = book_id), 'none')
                     FROM shelves ORDER BY shelves.id";

/// What an older program does that syncs a database holding shelves it knows nothing of.
#[derive(Clone, Copy, Debug)]
enum Runs {
    /// Nothing: how the newer program does alone.
    Not,
    /// It was running when the newer one installed, and does this.
    On(Older),
    /// It opens the database, which it may be refused, collects and exits; the newer one opens
    /// again.
    Again,
}

const RUNS: [Runs; 5] = [
    Runs::Not,
    Runs::On(Older::Collects),
    Runs::On(Older::Steps),
    Runs::On(Older::Applies),
    Runs::Again,
];

impl Runs {
    /// Has `older` do this on `a`, twice, with `incoming`. Returns whether it was refused each
    /// time, as a registry lacking `shelves.book_id`, and changed nothing.
    async fn act(self, older: &Registry, a: &mut Peer, incoming: &[Change]) -> bool {
        let older = Replica::new(older.clone());
        let before = dump(&mut a.conn).await;
        let mut refused = true;
        for _ in 0..2 {
            let outcomes = match self {
                Runs::Not => Vec::new(),
                Runs::On(act) => vec![act.acts(&older, &mut a.conn, incoming).await],
                Runs::Again => vec![
                    older.install(&mut a.conn).await.map(drop),
                    older.collect(&mut a.conn).await.map(drop),
                ],
            };
            for outcome in outcomes {
                refused &= matches!(&outcome, Err(Error::NewerRegistry { collection, field })
                    if (collection.as_str(), field.as_str()) == ("shelves", "book_id"));
            }
        }
        if matches!(self, Runs::Again) {
            let newer = a.replica.clone();
            match newer.install(&mut a.conn).await {
                Ok(_) => {}
                Err(Error::Suspended) => newer.resume(&mut a.conn, Resume::Send).await.unwrap(),
                Err(e) => panic!("{e}"),
            }
        }
        refused && (matches!(self, Runs::Again) || dump(&mut a.conn).await == before)
    }
}

/// Two devices of the newer program, one of which an older one shares, with books 1 and 2 on
/// both, and shelf 1, named 'x', on book 2.
async fn sharing(schema: &[&str], newer: &Registry, hub: &mut Vec<Change>) -> (Peer, Peer) {
    let mut a = Peer::new(schema, newer.clone()).await;
    let mut b = Peer::new(schema, newer.clone()).await;
    a.checking = false;
    b.checking = false;
    a.run("INSERT INTO books (id, title) VALUES (1, 'Romola'), (2, 'Felix Holt')")
        .await;
    a.run("INSERT INTO shelves (id, name, book_id) VALUES (1, 'x', 2)")
        .await;
    a.sync(hub).await;
    b.sync(hub).await;
    a.sync(hub).await;
    (a, b)
}

/// Shelves that go with the book they name.
const GOING: &[&str] = &[
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, isbn TEXT)",
    "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT,
        book_id INTEGER REFERENCES books(id) ON DELETE CASCADE)",
];

const BY_NAME: &str = "SELECT name FROM shelves ORDER BY name";

/// A shelf not yet sent names a book another device removed. The older program does not know that
/// a row names the book, whose removal would take the shelf along, or clear what it names.
#[tokio::test]
async fn an_unsent_row_naming_a_removed_row_outlives_an_older_program() {
    for schema in [GOING, NAMING] {
        for runs in RUNS {
            let [older, newer] = naming();
            let mut hub = Vec::new();
            let (mut a, mut b) = sharing(schema, &newer, &mut hub).await;
            a.run("INSERT INTO shelves (id, name, book_id) VALUES (5, 'mine', 2)")
                .await;
            b.run("DELETE FROM shelves").await;
            b.run("DELETE FROM books WHERE title = 'Felix Holt'").await;
            b.push(&mut hub).await;
            let incoming = hub[a.cursor..].to_vec();
            let refused = runs.act(&older, &mut a, &incoming).await;
            for _ in 0..2 {
                a.sync(&mut hub).await;
                b.sync(&mut hub).await;
            }
            assert_eq!(a.lines(BY_NAME).await, ["mine"], "{runs:?}");
            assert_eq!(b.lines(BY_NAME).await, ["mine"], "{runs:?}");
            assert!(refused, "{runs:?}");
        }
    }
}

/// The same of a shelf sent before and edited since: no device is told it was removed.
#[tokio::test]
async fn an_edited_row_naming_a_removed_row_outlives_an_older_program() {
    for runs in RUNS {
        let [older, newer] = naming();
        let mut hub = Vec::new();
        let (mut a, mut b) = sharing(GOING, &newer, &mut hub).await;
        // The other device never sees the shelf go with the book, only the book removed.
        b.run("UPDATE shelves SET book_id = NULL").await;
        b.run("DELETE FROM books WHERE title = 'Felix Holt'").await;
        b.push(&mut hub).await;
        let removal: Vec<Change> = hub[a.cursor..]
            .iter()
            .filter(|c| c.collection == "books")
            .cloned()
            .collect();
        a.run("UPDATE shelves SET name = 'mine'").await;
        let refused = runs.act(&older, &mut a, &removal).await;
        for _ in 0..2 {
            a.sync(&mut hub).await;
            b.sync(&mut hub).await;
        }
        let removed = |c: &Change| {
            c.collection == "shelves" && c.field == DELETED && c.value == Value::Int(1)
        };
        assert!(!hub.iter().any(removed), "{runs:?}");
        assert_eq!(a.lines(BY_NAME).await, ["mine"], "{runs:?}");
        assert_eq!(b.lines(BY_NAME).await, ["mine"], "{runs:?}");
        assert!(refused, "{runs:?}");
    }
}

/// Another device moves the shelf to another book, then removes the one it was on. The older
/// program would keep the move for the newer one and remove the book, and the shelf with it, which
/// a comparison of the tables then takes for a removal by the user.
#[tokio::test]
async fn a_row_moved_from_a_removed_row_outlives_an_older_program() {
    for rescans in [false, true] {
        for runs in RUNS {
            let [older, newer] = naming();
            let mut hub = Vec::new();
            let (mut a, mut b) = sharing(GOING, &newer, &mut hub).await;
            b.run("UPDATE shelves SET book_id = (SELECT id FROM books WHERE title = 'Romola')")
                .await;
            b.run("DELETE FROM books WHERE title = 'Felix Holt'").await;
            b.push(&mut hub).await;
            let incoming = hub[a.cursor..].to_vec();
            let refused = runs.act(&older, &mut a, &incoming).await;
            if rescans {
                a.replica.clone().rescan(&mut a.conn).await.unwrap();
            }
            a.sync(&mut hub).await;
            b.sync(&mut hub).await;
            assert_eq!(a.lines(NAMED).await, ["Romola"], "{runs:?}");
            assert_eq!(b.lines(NAMED).await, ["Romola"], "{runs:?}");
            assert!(refused, "{runs:?}");
        }
    }
}

/// The newer program holds the removal of a book that a shelf still names, as a trigger keeps the
/// shelf from moving. An older one that has only an edit of its own to collect would bring the
/// removal about, and take the shelf along.
#[tokio::test]
async fn a_removal_held_for_a_row_that_names_it_stays_held_beside_an_older_program() {
    for runs in RUNS {
        let [older, newer] = naming();
        let mut hub = Vec::new();
        let (mut a, mut b) = sharing(GOING, &newer, &mut hub).await;
        a.run(
            "CREATE TRIGGER refused BEFORE UPDATE OF book_id ON shelves
             BEGIN SELECT RAISE(ABORT, 'no'); END",
        )
        .await;
        b.run("UPDATE shelves SET book_id = (SELECT id FROM books WHERE title = 'Romola')")
            .await;
        b.run("DELETE FROM books WHERE title = 'Felix Holt'").await;
        b.push(&mut hub).await;
        let held = a.pull(&hub).await.held;
        assert!(
            held.iter()
                .any(|h| h.reason == Some(HeldReason::StillReferenced)),
            "{held:?}"
        );
        a.run("UPDATE books SET title = 'Middlemarch' WHERE title = 'Romola'")
            .await;
        let refused = runs.act(&older, &mut a, &[]).await;
        assert_eq!(a.lines(BY_NAME).await, ["x"], "{runs:?}");
        a.run("DROP TRIGGER refused").await;
        a.sync(&mut hub).await;
        b.sync(&mut hub).await;
        for peer in [&mut a, &mut b] {
            assert_eq!(peer.lines(NAMED).await, ["Middlemarch"], "{runs:?}");
            let books = "SELECT title FROM books";
            assert_eq!(peer.lines(books).await, ["Middlemarch"], "{runs:?}");
        }
        assert!(refused, "{runs:?}");
    }
}

/// A shelf names a book made at the id of one removed. Were the older program to collect the
/// books first, the shelf's id would name what it named before as far as the kernel can tell.
#[tokio::test]
async fn a_shelf_naming_a_book_made_again_outlives_a_collect_by_an_older_program_still_running() {
    for runs in RUNS {
        let [older, newer] = naming();
        let mut hub = Vec::new();
        let (mut a, mut b) = sharing(NAMING, &newer, &mut hub).await;
        a.run("DELETE FROM books WHERE id = 2").await;
        a.run("INSERT INTO books (id, title) VALUES (2, 'Middlemarch')")
            .await;
        a.run("UPDATE shelves SET book_id = 2").await;
        let refused = runs.act(&older, &mut a, &[]).await;
        a.sync(&mut hub).await;
        b.sync(&mut hub).await;
        assert_eq!(a.lines(NAMED).await, ["Middlemarch"], "{runs:?}");
        assert_eq!(b.lines(NAMED).await, ["Middlemarch"], "{runs:?}");
        assert!(refused, "{runs:?}");
    }
}

/// Two books turn out to be one, and the row of one goes; the shelf that named it names the other.
/// A book then made at the id let go is not the one the shelf names.
#[tokio::test]
async fn a_shelf_naming_a_book_found_to_be_another_outlives_an_older_program_still_running() {
    for runs in RUNS {
        let [older, newer] = naming();
        let mut hub = Vec::new();
        let (mut a, mut b) = sharing(NAMING, &newer, &mut hub).await;
        a.run("UPDATE books SET isbn = id, title = 'Romola'").await;
        a.run("INSERT INTO shelves (id, name, book_id) VALUES (2, 'y', 1)")
            .await;
        a.sync(&mut hub).await;
        b.sync(&mut hub).await;
        b.run("UPDATE books SET isbn = '1'").await;
        b.sync(&mut hub).await;
        let incoming = hub[a.cursor..].to_vec();
        let mut refused = runs.act(&older, &mut a, &incoming).await;
        a.sync(&mut hub).await;
        for id in [1, 2] {
            a.run(&format!(
                "INSERT OR IGNORE INTO books (id, title) VALUES ({id}, 'Middlemarch')"
            ))
            .await;
        }
        a.run(
            "UPDATE shelves SET book_id = (SELECT id FROM books WHERE title = 'Middlemarch')
                WHERE id = 1",
        )
        .await;
        refused &= runs.act(&older, &mut a, &[]).await;
        a.run("UPDATE shelves SET name = name || '2'").await;
        a.sync(&mut hub).await;
        b.sync(&mut hub).await;
        let named = ["Middlemarch", "Romola"];
        assert_eq!(a.lines(NAMED).await, named, "{runs:?}");
        assert_eq!(b.lines(NAMED).await, named, "{runs:?}");
        assert!(refused, "{runs:?}");
    }
}

/// A foreign key no registry declares, of a synced table or of one between, through which a write
/// to a book reaches a shelf: the older program is refused as where a registry declares it.
#[tokio::test]
async fn an_older_program_is_refused_where_an_undeclared_key_reaches_a_row_it_does_not_know() {
    let books = "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)";
    let directly = |action: &str| {
        vec![format!(
            "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT,
                book_id INTEGER REFERENCES books(id) {action})"
        )]
    };
    let through = vec![
        "CREATE TABLE places (id INTEGER PRIMARY KEY,
            of INTEGER REFERENCES books(id) ON DELETE CASCADE)"
            .to_string(),
        "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT,
            book_id INTEGER REFERENCES places(id) ON DELETE SET NULL)"
            .to_string(),
    ];
    for (tables, reached) in [
        (directly("ON DELETE CASCADE"), true),
        (directly("ON DELETE SET NULL"), true),
        (directly("ON UPDATE CASCADE"), true),
        (through, true),
        (directly(""), false),
        (directly("ON DELETE RESTRICT"), false),
    ] {
        let mut schema = vec![books];
        schema.extend(tables.iter().map(String::as_str));
        let mut a = Peer::new(&schema, older()).await;
        a.checking = false;
        let running = a.replica.clone();
        a.upgrade(newer_collection()).await;
        for outcome in [
            running.collect(&mut a.conn).await.map(drop),
            running.apply(&mut a.conn, &[]).await.map(drop),
            running.installed(&mut a.conn).await.map(drop),
            running.install(&mut a.conn).await.map(drop),
        ] {
            let refused = matches!(&outcome, Err(Error::NewerRegistry { collection, field })
                if (collection.as_str(), field.as_str()) == ("shelves", "book_id"));
            assert_eq!(refused, reached, "{tables:?}: {outcome:?}");
            assert_eq!(outcome.is_ok(), !reached, "{tables:?}: {outcome:?}");
        }
    }
}

/// An application that no longer has a collection, and dropped its table, leaves nothing a
/// registry without it could lose: that registry installs, whatever the collection named and
/// whatever other table has a column of that name. Until the table is gone it is refused, also
/// where an install by an earlier build, which refused nothing and recorded no table, took the
/// triggers away.
#[tokio::test]
async fn a_registry_without_a_collection_whose_table_is_gone_installs() {
    for bare in [false, true] {
        let [older, newer] = naming();
        let mut hub = Vec::new();
        let (mut a, _) = sharing(GOING, &newer, &mut hub).await;
        a.run("CREATE TABLE loans (id INTEGER PRIMARY KEY, book_id INTEGER)")
            .await;
        if bare {
            for kind in ["ai", "au", "ad", "$moved_au"] {
                a.run(&format!("DROP TRIGGER IF EXISTS \"fongo_shelves_{kind}\""))
                    .await;
            }
            a.run("DELETE FROM fongo_meta WHERE key LIKE 'table:%'")
                .await;
        }
        let older = Replica::new(older);
        for outcome in [
            older.install(&mut a.conn).await.map(drop),
            older.collect(&mut a.conn).await.map(drop),
        ] {
            assert!(
                matches!(outcome, Err(Error::NewerRegistry { .. })),
                "{outcome:?}"
            );
        }
        a.run("DROP TABLE shelves").await;
        a.replica = older;
        a.install().await;
        a.run("UPDATE books SET title = 'Middlemarch' WHERE id = 1")
            .await;
        assert_eq!(a.push(&mut hub).await.len(), 1, "bare: {bare}");
    }
}

/// The table of a collection dropped is known from any other with its columns, such as a copy the
/// application's migration kept: where an install recorded it, and where only an earlier build
/// installed, which recorded none, from the suspend before the migration.
#[tokio::test]
async fn a_registry_without_a_collection_installs_beside_a_copy_of_its_table() {
    const FORGET: &str = "DELETE FROM fongo_meta WHERE key LIKE 'table:%'";
    for (recorded, suspends) in [(true, false), (true, true), (false, true)] {
        let case = format!("recorded: {recorded}, suspends: {suspends}");
        let [older, newer] = naming();
        let mut hub = Vec::new();
        let (mut a, _) = sharing(GOING, &newer, &mut hub).await;
        let older = Replica::new(older);
        if !recorded {
            a.run(FORGET).await;
        }
        a.run("UPDATE books SET title = 'Middlemarch' WHERE id = 1")
            .await;
        if suspends {
            older.suspend(&mut a.conn).await.unwrap();
        }
        a.run("CREATE TABLE shelves_archive AS SELECT * FROM shelves")
            .await;
        if suspends {
            let refused = older.resume(&mut a.conn, Resume::Baseline).await;
            assert!(
                matches!(refused, Err(Error::NewerRegistry { .. })),
                "{case}: {refused:?}"
            );
        }
        a.run("DROP TABLE shelves").await;
        if suspends {
            older.resume(&mut a.conn, Resume::Baseline).await.unwrap();
        }
        a.replica = older;
        a.install().await;
        let sent = a.push(&mut hub).await;
        assert_eq!(sent.len(), 1, "{case}: {sent:?}");
        assert_eq!(sent[0].value, Value::Text("Middlemarch".into()), "{case}");
        let kept = "SELECT name FROM shelves_archive";
        assert_eq!(a.lines(kept).await, ["x"], "{case}");
        // Nor is a table made later, under the name the dropped one had, the collection's.
        for sql in [
            "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT,
                book_id INTEGER REFERENCES books(id) ON DELETE CASCADE)",
            "INSERT INTO shelves (name, book_id) VALUES ('own', 1)",
            "UPDATE books SET title = 'Romola' WHERE id = 1",
        ] {
            a.run(sql).await;
        }
        a.install().await;
        assert_eq!(a.push(&mut hub).await.len(), 1, "{case}");
    }
}

/// While capture is suspended no trigger tells which table a collection had. An older program is
/// refused a resume all the same where a foreign key no registry declares reaches it, whichever
/// program suspended, and the newer one then sends what was written meanwhile.
#[tokio::test]
async fn an_older_program_is_refused_a_resume_where_an_undeclared_key_reaches_a_row() {
    for older_suspends in [false, true] {
        for recorded in [false, true] {
            let case = format!("older suspends: {older_suspends}, recorded: {recorded}");
            let mut hub = Vec::new();
            let schema = [
                "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)",
                "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT,
                    book_id INTEGER REFERENCES books(id) ON DELETE CASCADE)",
            ];
            let mut a = Peer::new(&schema, newer_collection()).await;
            a.checking = false;
            a.run("INSERT INTO books (id, title) VALUES (1, 'Romola')")
                .await;
            a.run("INSERT INTO shelves (id, name, book_id) VALUES (1, 'x', 1)")
                .await;
            a.push(&mut hub).await;
            if !recorded {
                a.run("DELETE FROM fongo_meta WHERE key LIKE 'table:%'")
                    .await;
            }
            let newer = a.replica.clone();
            let older = Replica::new(older());
            let suspends = if older_suspends { &older } else { &newer };
            suspends.suspend(&mut a.conn).await.unwrap();
            a.run("UPDATE shelves SET name = 'y'").await;
            let before = dump(&mut a.conn).await;
            for how in [Resume::Send, Resume::Baseline] {
                let refused = older.resume(&mut a.conn, how).await;
                assert!(
                    matches!(&refused, Err(Error::NewerRegistry { collection, field })
                        if (collection.as_str(), field.as_str()) == ("shelves", "book_id")),
                    "{case}: {refused:?}"
                );
            }
            assert_eq!(dump(&mut a.conn).await, before, "{case}");
            newer.resume(&mut a.conn, Resume::Send).await.unwrap();
            let sent = a.push(&mut hub).await;
            assert_eq!(sent.len(), 1, "{case}: {sent:?}");
            assert_eq!(sent[0].value, Value::Text("y".into()), "{case}");
        }
    }
}

/// A version of the application without the shelves suspends, drops their table and resumes, ended
/// at each statement of the two and doing it again: the edits to the books that waited are sent,
/// also one made between, and those of the shelves that were collected.
#[tokio::test]
async fn an_update_that_drops_a_collection_stopped_at_any_statement_loses_no_edit() {
    for suspending in [true, false] {
        let mut n = 1;
        loop {
            let case = format!("suspending: {suspending}, stopped at {n}");
            let [without, newer] = naming();
            let mut hub = Vec::new();
            let (mut a, mut b) = sharing(GOING, &newer, &mut hub).await;
            a.run("UPDATE shelves SET name = 'y'").await;
            a.replica.collect(&mut a.conn).await.unwrap();
            a.run("UPDATE books SET title = 'Middlemarch' WHERE id = 1")
                .await;
            let without = Replica::new(without);
            let statements = Statements::watch(&mut a.conn).await;
            let mut whole = true;
            if suspending {
                statements.stop_at(n);
                whole = without.suspend(&mut a.conn).await.is_ok();
                statements.stop_at(0);
                a.run("UPDATE books SET title = 'Adam Bede' WHERE id = 2")
                    .await;
            }
            without.suspend(&mut a.conn).await.unwrap();
            a.run("DROP TABLE shelves").await;
            if !suspending {
                a.run("UPDATE books SET title = 'Adam Bede' WHERE id = 2")
                    .await;
                let before = dump(&mut a.conn).await;
                statements.stop_at(n);
                whole = without.resume(&mut a.conn, Resume::Send).await.is_ok();
                statements.stop_at(0);
                if !whole {
                    assert_eq!(dump(&mut a.conn).await, before, "{case}");
                }
            }
            without.resume(&mut a.conn, Resume::Send).await.unwrap();
            a.replica = without;
            a.push(&mut hub).await;
            b.pull(&hub).await;
            let titles = "SELECT title FROM books ORDER BY title";
            for peer in [&mut a, &mut b] {
                assert_eq!(
                    peer.lines(titles).await,
                    ["Adam Bede", "Middlemarch"],
                    "{case}"
                );
            }
            assert_eq!(b.lines(BY_NAME).await, ["y"], "{case}");
            if whole {
                break;
            }
            n += 1;
        }
        assert!(n > 5, "suspending: {suspending}: {n} statements");
    }
}

/// The same older program takes in changes while a shelf waits for what refuses it to go.
#[tokio::test]
async fn a_held_row_of_a_new_collection_outlives_an_apply_by_an_older_program_still_running() {
    for older_applies in [false, true] {
        let mut hub = Vec::new();
        let mut b = Peer::new(SCHEMA, newer_collection()).await;
        b.run("INSERT INTO shelves (id, name) VALUES (1, 'x')")
            .await;
        b.push(&mut hub).await;
        let mut a = Peer::new(SCHEMA, older()).await;
        a.checking = false;
        let running = a.replica.clone();
        a.upgrade(newer_collection()).await;
        a.run(
            "CREATE TRIGGER refused BEFORE INSERT ON shelves
             BEGIN SELECT RAISE(ABORT, 'no'); END",
        )
        .await;
        assert_eq!(a.pull(&hub).await.held.len(), 1);
        if older_applies {
            running.apply(&mut a.conn, &[]).await.unwrap();
        }
        a.run("DROP TRIGGER refused").await;
        a.apply(&[]).await;
        let shown = a.lines("SELECT name FROM shelves").await;
        assert_eq!(shown, ["x"], "older program applied: {older_applies}");
    }
}

/// Shelf 1 of `b` waits on `a` for a trigger that refuses it, and the older program on `a`.
async fn one_held(hub: &mut Vec<Change>) -> (Peer, Peer, Replica) {
    let mut b = Peer::new(SCHEMA, newer_collection()).await;
    b.checking = false;
    b.run("INSERT INTO shelves (id, name) VALUES (1, 'x')")
        .await;
    b.push(hub).await;
    let mut a = Peer::new(SCHEMA, older()).await;
    a.checking = false;
    let running = a.replica.clone();
    a.upgrade(newer_collection()).await;
    a.run(
        "CREATE TRIGGER refused BEFORE INSERT ON shelves WHEN NEW.name = 'x'
         BEGIN SELECT RAISE(ABORT, 'no'); END",
    )
    .await;
    assert_eq!(a.pull(hub).await.held.len(), 1);
    (a, b, running)
}

/// The older program is ended at each statement of what it does, does it again, and again, taking
/// the same changes twice, while the newer program's user writes another shelf. The row held is
/// written once nothing refuses it, and the replicas agree.
#[tokio::test]
async fn a_held_row_of_a_new_collection_outlives_an_older_program_stopped_at_any_statement() {
    for act in [Older::Collects, Older::Steps, Older::Applies] {
        let mut n = 1;
        loop {
            let mut hub = Vec::new();
            let (mut a, mut b, running) = one_held(&mut hub).await;
            b.run("INSERT INTO books (id, title) VALUES (1, 'Romola')")
                .await;
            b.push(&mut hub).await;
            a.run("INSERT INTO books (id, title) VALUES (1, 'Felix Holt')")
                .await;
            let before = dump(&mut a.conn).await;
            let statements = Statements::watch(&mut a.conn).await;
            statements.stop_at(n);
            let whole = act.acts(&running, &mut a.conn, &hub).await.is_ok();
            statements.stop_at(0);
            if !whole {
                assert_eq!(dump(&mut a.conn).await, before, "{act:?} stopped at {n}");
                act.acts(&running, &mut a.conn, &hub).await.unwrap();
            }
            a.run("INSERT INTO shelves (id, name) VALUES (5, 'mine')")
                .await;
            act.acts(&running, &mut a.conn, &hub).await.unwrap();
            // What waits is the newer program's to report, not the older one's.
            let applied = running.apply(&mut a.conn, &[]).await.unwrap();
            assert_eq!((applied.waiting, applied.held.len()), (0, 0));
            let applied = a.apply(&[]).await;
            assert_eq!((applied.waiting, applied.held.len()), (1, 1));
            a.run("DROP TRIGGER refused").await;
            a.sync(&mut hub).await;
            b.sync(&mut hub).await;
            for (sql, rows) in [
                ("SELECT name FROM shelves ORDER BY name", ["mine", "x"]),
                (
                    "SELECT title FROM books ORDER BY title",
                    ["Felix Holt", "Romola"],
                ),
            ] {
                assert_eq!(a.lines(sql).await, rows, "{act:?} stopped at {n}");
                assert_eq!(b.lines(sql).await, rows, "{act:?} stopped at {n}");
            }
            if whole {
                break;
            }
            n += 1;
        }
        assert!(n > 10, "{act:?} ran {n} statements");
    }
}

/// The older program opens again, which leaves the shelves without triggers, and applies: the row
/// held is written when the newer one, finding capture lost, resumes.
#[tokio::test]
async fn a_held_row_of_a_new_collection_outlives_the_older_registry_installing() {
    let mut hub = Vec::new();
    let (mut a, _, running) = one_held(&mut hub).await;
    running.install(&mut a.conn).await.unwrap();
    running.apply(&mut a.conn, &[]).await.unwrap();
    a.run("DROP TRIGGER refused").await;
    let newer = a.replica.clone();
    let refused = newer.install(&mut a.conn).await;
    assert!(matches!(refused, Err(Error::Suspended)), "{refused:?}");
    newer.resume(&mut a.conn, Resume::Send).await.unwrap();
    assert_eq!(a.lines(SHELVES).await, ["x"]);
}

/// A row held back may show a file nothing else names, and an older program cannot read which: it
/// never reports nothing pending, so that no device retires the file, while the newer one can.
#[tokio::test]
async fn a_held_row_of_a_new_collection_is_pending_to_an_older_program() {
    let mut hub = Vec::new();
    let (mut a, _, running) = one_held(&mut hub).await;
    running.apply(&mut a.conn, &[]).await.unwrap();
    assert!(!running.nothing_pending(&mut a.conn).await.unwrap());
    assert!(a.replica.nothing_pending(&mut a.conn).await.unwrap());
    a.run("DROP TRIGGER refused").await;
    a.apply(&[]).await;
    assert!(running.nothing_pending(&mut a.conn).await.unwrap());
}

/// Every operation that reads the registry refuses one lacking a field the database knows, and
/// changes nothing, suspended or not; the newer registry then goes on as before.
#[tokio::test]
async fn every_operation_refuses_a_registry_lacking_a_known_field_and_changes_nothing() {
    let mut a = Peer::new(SCHEMA, newer()).await;
    a.run("INSERT INTO books (title, subtitle) VALUES ('Middlemarch', 'A Study')")
        .await;
    a.run("INSERT INTO books (title) VALUES ('Romola')").await;
    a.replica.collect(&mut a.conn).await.unwrap();
    a.run("UPDATE books SET subtitle = 'of Provincial Life' WHERE id = 1")
        .await;
    let older = Replica::new(older());
    let c = &mut a.conn;
    let before = dump(c).await;
    assert!(a.replica.installed(c).await.unwrap());
    newer_registry(older.installed(c).await);
    newer_registry(older.install(c).await);
    newer_registry(older.install_reported(c).await);
    newer_registry(older.install_step(c, 1).await);
    newer_registry(older.resume(c, Resume::Send).await);
    newer_registry(older.resume_reported(c, Resume::Baseline).await);
    newer_registry(older.suspend(c).await);
    newer_registry(older.suspend_reported(c).await);
    newer_registry(older.collect(c).await);
    newer_registry(older.collect_reported(c).await);
    newer_registry(older.collect_step(c, 1).await.counted());
    newer_registry(older.uncollected_rows(c, 10).await);
    newer_registry(older.apply(c, &[]).await);
    newer_registry(older.resend(c).await);
    newer_registry(older.purge_step(c, u64::MAX, None, 10).await);
    newer_registry(older.declare_same(c, "books", "[1]", "[2]").await);
    assert_eq!(dump(c).await, before);

    // Suspended, an install is refused as suspended, and suspending again changes nothing.
    a.replica.suspend(c).await.unwrap();
    let before = dump(c).await;
    assert!(a.replica.installed(c).await.unwrap());
    newer_registry(older.installed(c).await);
    assert!(matches!(older.install(c).await, Err(Error::Suspended)));
    newer_registry(older.resume(c, Resume::Send).await);
    newer_registry(older.resume_reported(c, Resume::Baseline).await);
    older.suspend(c).await.unwrap();
    assert_eq!(dump(c).await, before);
    a.replica.resume(c, Resume::Send).await.unwrap();
    let mut hub = Vec::new();
    let sent = a.push(&mut hub).await;
    assert!(
        sent.iter()
            .any(|c| c.field == "subtitle" && c.value == Value::Text("of Provincial Life".into())),
        "{sent:?}"
    );
}

/// An upgrade that only adds fields or collections installs, as does the registry a database was
/// last installed under, whatever it adds.
#[tokio::test]
async fn an_upgrade_that_adds_fields_installs() {
    let mut a = Peer::new(SCHEMA, older()).await;
    a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.upgrade(newer_collection()).await;
    a.upgrade(newer()).await;
    a.run("UPDATE books SET subtitle = 'A Study'").await;
    a.upgrade(newer_together()).await;
    a.install().await;
    let mut hub = Vec::new();
    let sent = a.push(&mut hub).await;
    assert!(sent.iter().any(|c| c.field == "subtitle"), "{sent:?}");
}

/// A database whose kernel tables an older layout laid recorded only the fields of the registry
/// it was last installed under: that registry still opens it, upgrading it, and so does one that
/// adds a field; one lacking a field it recorded is refused.
#[tokio::test]
async fn a_database_of_an_older_layout_opens_with_its_own_registry() {
    for (layout, upgrade) in [(4, false), (4, true), (3, false)] {
        let mut a = Peer::new(SCHEMA, newer()).await;
        a.run("INSERT INTO books (title, subtitle) VALUES ('Middlemarch', 'A Study')")
            .await;
        a.replica.collect(&mut a.conn).await.unwrap();
        let mut downgrade = vec![
            "DROP INDEX fongo_shadow_files".to_string(),
            "DROP INDEX fongo_foreign_files".to_string(),
            "DROP INDEX fongo_pins_files".to_string(),
            "ALTER TABLE fongo_pins DROP COLUMN shown".to_string(),
            "DELETE FROM fongo_meta WHERE key LIKE 'files:%' OR key LIKE 'plain:%'".to_string(),
            format!("UPDATE fongo_meta SET value = {layout} WHERE key = 'layout'"),
        ];
        if layout == 3 {
            downgrade.extend([
                "DROP INDEX fongo_found_batch".to_string(),
                "DROP TABLE fongo_found".to_string(),
                "DROP INDEX fongo_dirty_order".to_string(),
            ]);
        }
        support::unnumbered_marks(&mut a.conn).await;
        for sql in &downgrade {
            a.run(sql).await;
        }
        let c = &mut a.conn;
        newer_registry(Replica::new(older()).install(c).await);
        let registry = if upgrade {
            Registry::new(vec![
                Collection::minted("books", "books", "id")
                    .field("title")
                    .field("subtitle")
                    .file("cover"),
            ])
            .unwrap()
        } else {
            newer()
        };
        if upgrade {
            a.run("ALTER TABLE books ADD COLUMN cover BLOB").await;
        }
        a.upgrade(registry).await;
        a.run("UPDATE books SET subtitle = 'of Provincial Life'")
            .await;
        let mut hub = Vec::new();
        let sent = a.push(&mut hub).await;
        assert!(sent.iter().any(|c| c.field == "subtitle"), "{sent:?}");
        let refused = Replica::new(older()).install(&mut a.conn).await;
        assert!(
            matches!(refused, Err(Error::NewerRegistry { .. })),
            "{refused:?}"
        );
    }
}

/// A registry that retires the field it lacks installs: the field is neither captured nor shown.
#[tokio::test]
async fn a_registry_that_retires_a_known_field_installs() {
    let mut hub = Vec::new();
    let mut a = Peer::new(SCHEMA, newer()).await;
    a.checking = false;
    a.run("INSERT INTO books (title, subtitle) VALUES ('Middlemarch', 'A Study')")
        .await;
    a.push(&mut hub).await;
    assert!(newer().retire("books", "subtitle").is_err());
    assert!(older().retire("shelves", "name").is_err());
    a.upgrade(older().retire("books", "subtitle").unwrap())
        .await;
    a.run("UPDATE books SET subtitle = 'of Provincial Life', title = 'Romola'")
        .await;
    let sent = a.push(&mut hub).await;
    assert!(sent.iter().all(|c| c.field != "subtitle"), "{sent:?}");
    assert!(sent.iter().any(|c| c.field == "title"), "{sent:?}");
}

/// A gid first claimed in a collection a registry no longer declares is kept, under that
/// registry, in the next collection it was claimed in, and an entity arriving there with its
/// identity is found to be one with it.
#[tokio::test]
async fn a_gid_first_claimed_in_a_collection_no_longer_declared_clashes_where_it_is_kept() {
    let schema = [
        "CREATE TABLE x (id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE TABLE j (id INTEGER PRIMARY KEY, name TEXT)",
    ];
    let j = || {
        Collection::minted("j", "j", "id")
            .field("name")
            .identity(&["name"])
    };
    let both = Registry::new(vec![Collection::minted("x", "x", "id").field("name"), j()]).unwrap();
    let at = |collection: &str, gid: Gid, field: &str, value: Value, wall_ms: u64| Change {
        collection: collection.into(),
        gid,
        field: field.into(),
        value,
        clock: Hlc {
            wall_ms,
            counter: 0,
            node: Gid([9; 16]),
        },
    };
    let (kept, arriving) = (Gid([5; 16]), Gid([6; 16]));
    let name = || Value::Text("n".into());
    let mut a = Peer::new(&schema, both).await;
    a.apply(&[at("x", kept, DELETED, Value::Int(0), 1_700_000_000_001)])
        .await;
    a.replica = Replica::new(Registry::new(vec![j()]).unwrap());
    a.install().await;
    a.apply(&[
        at("j", kept, DELETED, Value::Int(0), 1_700_000_000_002),
        at("j", kept, "name", name(), 1_700_000_000_002),
    ])
    .await;
    a.apply(&[
        at("j", arriving, DELETED, Value::Int(0), 1_700_000_000_003),
        at("j", arriving, "name", name(), 1_700_000_000_003),
    ])
    .await;
    let sent = a.push(&mut Vec::new()).await;
    assert!(
        sent.iter().any(|c| c.collection == "j"
            && c.gid == arriving
            && c.field == ALIAS
            && c.value == Value::Ref(kept)),
        "{sent:?}"
    );
}
