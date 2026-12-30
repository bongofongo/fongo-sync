//! Two versions of one application, an older registry and a newer one that adds a field or a
//! collection, used in turn on one database, as two programs of the application at different
//! versions sharing one data directory do. A registry that lacks a field a registry this database
//! was installed under declared is refused by every operation, changing nothing, so an edit the
//! newer one's user makes reaches every replica once the newer program runs again. A collection
//! the older registry lacks is left without triggers by its install, so the newer one finds
//! capture lost and resumes.

mod support;

use fongo_sync_sqlite::core::{ALIAS, Change, DELETED, Gid, Hlc, Value};
use fongo_sync_sqlite::{Collection, Error, Registry, Replica, Resume};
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
    let through = running.outbox(c, 10).await.unwrap().through;
    running.acknowledge(c, through).await.unwrap();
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

/// A shelf names a book made at the id of one removed. The older program collects the books
/// first, after which the shelf's id names what it named before as far as the kernel can tell.
#[tokio::test]
#[ignore = "data-loss risk: a program lacking a collection gives a row its rows name a new entity"]
async fn a_shelf_naming_a_book_made_again_outlives_a_collect_by_an_older_program_still_running() {
    for older_collects in [false, true] {
        let [older, newer] = naming();
        let mut hub = Vec::new();
        let mut a = Peer::new(NAMING, older).await;
        a.checking = false;
        let running = a.replica.clone();
        a.upgrade(newer.clone()).await;
        let mut b = Peer::new(NAMING, newer).await;
        b.checking = false;
        a.run("INSERT INTO books (id, title) VALUES (1, 'Romola')")
            .await;
        a.run("INSERT INTO shelves (id, name, book_id) VALUES (1, 'x', 1)")
            .await;
        a.sync(&mut hub).await;
        b.sync(&mut hub).await;
        a.run("DELETE FROM books").await;
        a.run("INSERT INTO books (id, title) VALUES (1, 'Middlemarch')")
            .await;
        a.run("UPDATE shelves SET book_id = 1").await;
        if older_collects {
            running.collect(&mut a.conn).await.unwrap();
        }
        a.sync(&mut hub).await;
        b.sync(&mut hub).await;
        let named = (a.lines(NAMED).await, b.lines(NAMED).await);
        let made = vec!["Middlemarch".to_string()];
        assert_eq!(named, (made.clone(), made), "older: {older_collects}");
    }
}

/// Two books turn out to be one, and the row of one goes. The older program brings that about,
/// and the database clears what a shelf named: a later edit of the shelf does not send that.
#[tokio::test]
async fn a_shelf_naming_a_book_found_to_be_another_outlives_an_older_program_still_running() {
    for older_applies in [false, true] {
        let [older, newer] = naming();
        let mut hub = Vec::new();
        let mut a = Peer::new(NAMING, older).await;
        a.checking = false;
        let running = a.replica.clone();
        a.upgrade(newer.clone()).await;
        let mut b = Peer::new(NAMING, newer).await;
        b.checking = false;
        a.run("INSERT INTO books (id, title, isbn) VALUES (1, 'Romola', '1'), (2, 'Romola', '2')")
            .await;
        a.run("INSERT INTO shelves (id, name, book_id) VALUES (1, 'x', 1), (2, 'y', 2)")
            .await;
        a.sync(&mut hub).await;
        b.sync(&mut hub).await;
        b.run("UPDATE books SET isbn = '1'").await;
        b.sync(&mut hub).await;
        if older_applies {
            let incoming = &hub[a.cursor..];
            running.apply(&mut a.conn, incoming).await.unwrap();
        }
        a.sync(&mut hub).await;
        a.run("UPDATE shelves SET name = name || '2'").await;
        a.sync(&mut hub).await;
        b.sync(&mut hub).await;
        let named = (a.lines(NAMED).await, b.lines(NAMED).await);
        let one = vec!["Romola".to_string(); 2];
        assert_eq!(named, (one.clone(), one), "older: {older_applies}");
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
