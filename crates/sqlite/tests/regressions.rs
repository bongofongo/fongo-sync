//! Ways replicas once parted or lost what was live, each in the smallest setting that showed it.
//! Every apply and collect is checked against the reference model, and every settled replica
//! must show its view.

mod support;

use std::collections::BTreeSet;

use fongo_sync_sqlite::core::{ALIAS, Change, DELETED, Gid, Hlc, Value};
use fongo_sync_sqlite::{Applied, Collection, Held, HeldReason, Registry, Resume};
use support::peer::{Peer, later, make, same_everywhere, settle};

fn change(collection: &str, gid: Gid, field: &str, value: Value, wall_ms: u64) -> Change {
    Change {
        collection: collection.into(),
        gid,
        field: field.into(),
        value,
        clock: Hlc {
            wall_ms,
            counter: 0,
            node: Gid([9; 16]),
        },
    }
}

/// A clock far ahead of any real one, but within what the text form holds.
const SOON: u64 = 1_900_000_000_000;

// What the kernel leaves in a row is not an edit.

fn shelf_books(not_null: bool) -> Vec<String> {
    let isbn = if not_null {
        "isbn TEXT NOT NULL UNIQUE"
    } else {
        "isbn TEXT UNIQUE"
    };
    vec![
        format!("CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, {isbn}, current INTEGER)"),
        "CREATE UNIQUE INDEX one_current ON books (current) WHERE current = 1".into(),
    ]
}

fn current_books() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("isbn")
            .field("current")
            .identity(&["isbn"]),
    ])
    .unwrap()
}

#[tokio::test]
async fn a_held_row_edited_here_sends_only_the_edit() {
    for not_null in [false, true] {
        let schema = shelf_books(not_null);
        let schema: Vec<&str> = schema.iter().map(String::as_str).collect();
        let mut held = false;
        for _ in 0..40 {
            let mut hub = Vec::new();
            let mut peers = make(3, &schema, current_books).await;
            peers[0]
                .run(
                    "INSERT INTO books (id, title, isbn)
                     VALUES (1, 'one', 'x'), (2, 'two', 'y'), (3, 'three', 'z')",
                )
                .await;
            settle(&mut peers, &mut hub).await;
            later();
            // The first book takes a new isbn and becomes current, the second takes its old
            // isbn; meanwhile another replica makes the third book current.
            peers[0]
                .run("UPDATE books SET isbn = 'p', current = 1 WHERE title = 'one'")
                .await;
            peers[0]
                .run("UPDATE books SET isbn = 'x' WHERE title = 'two'")
                .await;
            peers[0].push(&mut hub).await;
            peers[2]
                .run("UPDATE books SET current = 1 WHERE title = 'three'")
                .await;
            peers[2].push(&mut hub).await;
            let applied = peers[1].pull(&hub).await;
            let one = format!(
                "[{}]",
                peers[1]
                    .int("SELECT id FROM books WHERE title = 'one'")
                    .await
            );
            if !applied
                .held
                .iter()
                .any(|h| h.key.as_deref() == Some(one.as_str()))
            {
                continue;
            }
            held = true;
            later();
            peers[1]
                .run("UPDATE books SET title = 'one!' WHERE title = 'one'")
                .await;
            let sent = peers[1].push(&mut hub).await;
            let fields: Vec<&str> = sent.iter().map(|c| c.field.as_str()).collect();
            assert_eq!(fields, ["title"], "{sent:#?}");
            break;
        }
        assert!(held, "the first book was never held");
    }
}

#[tokio::test]
async fn half_of_a_set_written_together_is_not_sent() {
    let schema = [
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, status TEXT, finished INTEGER,
                             isbn TEXT UNIQUE)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field("title")
                .field("status")
                .field("finished")
                .field("isbn")
                .together(&["status", "finished"])
                .identity(&["isbn"]),
        ])
        .unwrap()
    };
    let rows = "SELECT COALESCE(title, '-') || ' ' || COALESCE(status, '-') || ' '
                       || COALESCE(finished, '-') FROM books ORDER BY 1";
    let mut hub = Vec::new();
    let mut peers = make(2, &schema, registry).await;
    peers[0]
        .run("INSERT INTO books (title) VALUES ('one')")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[0]
        .run("UPDATE books SET status = 'done', finished = 2")
        .await;
    let sent = peers[0].push(&mut hub).await;
    let half: Vec<Change> = sent.into_iter().filter(|c| c.field == "finished").collect();
    peers[1].apply(&half).await;
    // The model shows a set from its latest write, NULL where that write has not arrived.
    assert_eq!(peers[1].lines(rows).await, ["one - 2"]);
    later();
    peers[1].run("UPDATE books SET title = 'one!'").await;
    let sent = peers[1].push(&mut hub).await;
    assert_eq!(
        sent.iter().map(|c| c.field.as_str()).collect::<Vec<_>>(),
        ["title"]
    );
    settle(&mut peers, &mut hub).await;
    assert_eq!(same_everywhere(&mut peers, rows).await, ["one! done 2"]);

    // The same with the half arriving at a replica that merges two books.
    let mut hub = Vec::new();
    let mut peers = make(3, &schema, registry).await;
    peers[0]
        .run("INSERT INTO books (title, isbn) VALUES ('one', 'i')")
        .await;
    peers[0].push(&mut hub).await;
    later();
    peers[0]
        .run("UPDATE books SET status = 'done', finished = 2")
        .await;
    peers[0].push(&mut hub).await;
    peers[2]
        .run("INSERT INTO books (title, isbn) VALUES ('two', 'i')")
        .await;
    peers[2].push(&mut hub).await;
    let half: Vec<Change> = hub
        .iter()
        .filter(|c| c.field != "status")
        .cloned()
        .collect();
    peers[1].apply(&half).await;
    later();
    peers[1].run("UPDATE books SET title = 'three'").await;
    let sent = peers[1].push(&mut hub).await;
    assert!(
        sent.iter()
            .all(|c| c.field != "status" && c.field != "finished"),
        "{sent:#?}"
    );
    settle(&mut peers, &mut hub).await;
    assert_eq!(same_everywhere(&mut peers, rows).await, ["three done 2"]);
}

// One meaning of alive.

#[tokio::test]
async fn a_book_on_a_shelf_deleted_meanwhile_does_not_take_its_live_twin_with_it() {
    let schema = [
        "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE TABLE books (
            id INTEGER PRIMARY KEY,
            shelf_id INTEGER NOT NULL REFERENCES shelves(id) ON DELETE CASCADE,
            title TEXT,
            isbn TEXT UNIQUE)",
        "CREATE TABLE notes (
            id INTEGER PRIMARY KEY,
            book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
            body TEXT)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("shelves", "shelves", "id").field("name"),
            Collection::minted("books", "books", "id")
                .owner("shelf_id", "shelves")
                .field("title")
                .field("isbn")
                .identity(&["isbn"]),
            Collection::minted("notes", "notes", "id")
                .owner("book_id", "books")
                .field("body"),
        ])
        .unwrap()
    };
    let rows = "SELECT 'book ' || b.title || ' on ' || s.name FROM books b
                  JOIN shelves s ON s.id = b.shelf_id
                UNION ALL SELECT 'note ' || body FROM notes
                UNION ALL SELECT 'shelf ' || name FROM shelves ORDER BY 1";
    let mut hub = Vec::new();
    let mut peers = make(3, &schema, registry).await;
    peers[0]
        .run("INSERT INTO shelves (name) VALUES ('S'), ('T')")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[2]
        .run(
            "INSERT INTO books (shelf_id, title, isbn)
             SELECT id, 'Y', 'i' FROM shelves WHERE name = 'T'",
        )
        .await;
    peers[2]
        .run("INSERT INTO notes (book_id, body) SELECT id, 'on Y' FROM books")
        .await;
    later();
    peers[2].run("DELETE FROM shelves WHERE name = 'S'").await;
    let made = peers[2].push(&mut hub).await;
    later();
    peers[0]
        .run(
            "INSERT INTO books (shelf_id, title, isbn)
             SELECT id, 'X', 'i' FROM shelves WHERE name = 'S'",
        )
        .await;
    let doomed = peers[0].push(&mut hub).await;
    // One replica meets the book on the doomed shelf first.
    peers[1].apply(&doomed).await;
    peers[1].apply(&made).await;
    peers[1].cursor = hub.len();
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, rows).await,
        ["book Y on T", "note on Y", "shelf T"]
    );
}

/// How a replica collects what it wrote.
#[derive(Clone, Copy, Debug)]
enum Collecting {
    Whole,
    Steps(usize),
    /// Written with capture suspended, and sent on resuming.
    Suspended,
}

/// Collects one step of about `rows` rows, checking it; whether marked rows are left.
async fn collect_a_step(p: &mut Peer, rows: usize) -> bool {
    let seen = support::seen(&mut p.conn, &p.replica, &p.taken).await;
    p.writes.before(&mut p.conn, &p.replica, &seen).await;
    let step = p.replica.collect_step(&mut p.conn, rows).await.unwrap();
    p.writes.touched(&step.touched);
    if step.more {
        p.writes.after_step(&mut p.conn, &p.replica).await;
    } else {
        p.writes.after(&mut p.conn, &p.replica).await;
    }
    p.midway().await;
    step.more
}

/// Collects in steps of about `rows` rows until none are left, checking each step.
async fn collect_in_steps(p: &mut Peer, rows: usize) {
    while collect_a_step(p, rows).await {}
}

/// A replica retitles a book whose row shows the book's twin from elsewhere, and in the same
/// writes leaves its own book dead: `kill` deletes the shelf it is on, the room of that shelf,
/// or moves the shelf into a room the writes then delete, before or after the title. However
/// the writes are collected, the title is shown everywhere, whichever of the two books has the
/// smaller gid.
async fn retitled_as_its_member_dies(kill: &str) {
    let schema = [
        "CREATE TABLE rooms (id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE TABLE shelves (
            id INTEGER PRIMARY KEY,
            room_id INTEGER NOT NULL REFERENCES rooms(id) ON DELETE CASCADE,
            name TEXT)",
        "CREATE TABLE books (
            id INTEGER PRIMARY KEY,
            shelf_id INTEGER NOT NULL REFERENCES shelves(id) ON DELETE CASCADE,
            title TEXT,
            isbn TEXT UNIQUE)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("rooms", "rooms", "id").field("name"),
            Collection::minted("shelves", "shelves", "id")
                .owner("room_id", "rooms")
                .field("name"),
            Collection::minted("books", "books", "id")
                .owner("shelf_id", "shelves")
                .field("title")
                .field("isbn")
                .identity(&["isbn"]),
        ])
        .unwrap()
    };
    let rows = "SELECT b.title || ' on ' || s.name FROM books b
                  JOIN shelves s ON s.id = b.shelf_id ORDER BY 1";
    let made = |sent: &[Change]| {
        sent.iter()
            .find(|c| c.collection == "books" && c.field == DELETED)
            .map(|c| c.gid)
            .unwrap()
    };
    let kill_sql = match kill {
        "shelf" => "DELETE FROM shelves WHERE name = 'mine'",
        "room" => "DELETE FROM rooms WHERE name = 'rmine'",
        _ => {
            "UPDATE shelves SET room_id = (SELECT id FROM rooms WHERE name = 'rgone')
               WHERE name = 'mine'"
        }
    };
    for how in [
        Collecting::Whole,
        Collecting::Steps(1),
        Collecting::Steps(2),
        Collecting::Suspended,
    ] {
        let mut orders = BTreeSet::new();
        for trial in 0..64 {
            let first = trial % 2 == 0;
            let mut hub = Vec::new();
            let mut peers = make(3, &schema, registry).await;
            peers[0]
                .run("INSERT INTO rooms (name) VALUES ('rmine')")
                .await;
            peers[0]
                .run("INSERT INTO shelves (room_id, name) SELECT id, 'mine' FROM rooms")
                .await;
            peers[0]
                .run("INSERT INTO books (shelf_id, title, isbn) SELECT id, 'one', 'i' FROM shelves")
                .await;
            let own = made(&peers[0].push(&mut hub).await);
            later();
            peers[1]
                .run("INSERT INTO rooms (name) VALUES ('rtheirs')")
                .await;
            peers[1]
                .run("INSERT INTO shelves (room_id, name) SELECT id, 'theirs' FROM rooms")
                .await;
            peers[1]
                .run("INSERT INTO books (shelf_id, title, isbn) SELECT id, 'two', 'i' FROM shelves")
                .await;
            let twin = made(&peers[1].push(&mut hub).await);
            later();
            peers[0].pull(&hub).await;
            peers[2].pull(&hub).await;
            assert_eq!(peers[0].lines(rows).await, ["two on theirs"]);
            if kill == "move" {
                peers[0]
                    .run("INSERT INTO rooms (name) VALUES ('rgone')")
                    .await;
                peers[0].push(&mut hub).await;
                peers[2].pull(&hub).await;
            }
            later();
            let mut writes = vec![kill_sql, "UPDATE books SET title = 'three'"];
            if kill == "move" {
                writes.push("DELETE FROM rooms WHERE name = 'rgone'");
            }
            if !first {
                writes.swap(0, 1);
            }
            if let Collecting::Suspended = how {
                peers[0].suspend().await;
            }
            for sql in &writes {
                peers[0].run(sql).await;
            }
            match how {
                Collecting::Whole => {}
                Collecting::Steps(n) => collect_in_steps(&mut peers[0], n).await,
                Collecting::Suspended => peers[0].resume(Resume::Send).await,
            }
            peers[0].push(&mut hub).await;
            settle(&mut peers, &mut hub).await;
            assert_eq!(
                same_everywhere(&mut peers, rows).await,
                ["three on theirs"],
                "{kill} collected {how:?}, the title written {}, the replica's own book's gid \
                 the {} of the two",
                if first { "last" } else { "first" },
                if own < twin { "smaller" } else { "larger" }
            );
            orders.insert((first, own < twin));
            if orders.len() == 4 {
                break;
            }
        }
        assert_eq!(
            orders.len(),
            4,
            "the trials did not give each order of the writes with each order of the gids"
        );
    }
}

#[tokio::test]
async fn a_title_collected_with_the_deletion_of_its_books_shelf_is_shown_however_collected() {
    retitled_as_its_member_dies("shelf").await;
}

#[tokio::test]
async fn a_title_collected_with_the_deletion_of_its_books_room_is_shown_however_collected() {
    retitled_as_its_member_dies("room").await;
}

#[tokio::test]
async fn a_title_collected_with_a_move_of_its_books_shelf_into_a_room_deleted_is_shown() {
    retitled_as_its_member_dies("move").await;
}

/// A replica retitles a book whose row shows the book's twin from elsewhere, and its own book
/// dies later: with `elsewhere`, another replica deletes the shelf it is on before the title
/// arrives there; else the replica itself deletes that shelf after sending the title. The title
/// is shown everywhere, whichever of the two books has the smaller gid.
async fn retitled_before_its_member_dies(elsewhere: bool) {
    let schema = [
        "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE TABLE books (
            id INTEGER PRIMARY KEY,
            shelf_id INTEGER NOT NULL REFERENCES shelves(id) ON DELETE CASCADE,
            title TEXT,
            isbn TEXT UNIQUE)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("shelves", "shelves", "id").field("name"),
            Collection::minted("books", "books", "id")
                .owner("shelf_id", "shelves")
                .field("title")
                .field("isbn")
                .identity(&["isbn"]),
        ])
        .unwrap()
    };
    let rows = "SELECT b.title || ' on ' || s.name FROM books b
                  JOIN shelves s ON s.id = b.shelf_id ORDER BY 1";
    let made = |sent: &[Change]| {
        sent.iter()
            .find(|c| c.collection == "books" && c.field == DELETED)
            .map(|c| c.gid)
            .unwrap()
    };
    let mut orders = BTreeSet::new();
    for _ in 0..64 {
        let mut hub = Vec::new();
        let mut peers = make(3, &schema, registry).await;
        peers[0]
            .run("INSERT INTO shelves (name) VALUES ('mine')")
            .await;
        peers[0]
            .run("INSERT INTO books (shelf_id, title, isbn) SELECT id, 'one', 'i' FROM shelves")
            .await;
        let own = made(&peers[0].push(&mut hub).await);
        later();
        peers[1]
            .run("INSERT INTO shelves (name) VALUES ('theirs')")
            .await;
        peers[1]
            .run("INSERT INTO books (shelf_id, title, isbn) SELECT id, 'two', 'i' FROM shelves")
            .await;
        let twin = made(&peers[1].push(&mut hub).await);
        later();
        peers[0].pull(&hub).await;
        peers[2].pull(&hub).await;
        assert_eq!(peers[0].lines(rows).await, ["two on theirs"]);
        later();
        let kill = "DELETE FROM shelves WHERE name = 'mine'";
        if elsewhere {
            peers[2].run(kill).await;
            peers[2].push(&mut hub).await;
        }
        later();
        peers[0].run("UPDATE books SET title = 'three'").await;
        peers[0].push(&mut hub).await;
        if !elsewhere {
            settle(&mut peers, &mut hub).await;
            later();
            peers[0].run(kill).await;
            peers[0].push(&mut hub).await;
        }
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, rows).await,
            ["three on theirs"],
            "the replica's own book's gid the {} of the two",
            if own < twin { "smaller" } else { "larger" }
        );
        orders.insert(own < twin);
        if orders.len() == 2 {
            break;
        }
    }
    assert_eq!(
        orders.len(),
        2,
        "the trials did not give both orders of the gids"
    );
}

#[tokio::test]
async fn a_title_sent_before_its_book_dies_here_is_kept() {
    retitled_before_its_member_dies(false).await;
}

#[tokio::test]
async fn a_title_written_as_another_replica_kills_its_book_is_kept() {
    retitled_before_its_member_dies(true).await;
}

const SHELVED: &[&str] = &[
    "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT)",
    "CREATE TABLE books (
        id INTEGER PRIMARY KEY,
        shelf_id INTEGER NOT NULL REFERENCES shelves(id) ON DELETE CASCADE,
        title TEXT,
        isbn TEXT UNIQUE)",
    "CREATE TABLE fillers (id INTEGER PRIMARY KEY, v TEXT)",
];

fn shelved() -> Registry {
    Registry::new(vec![
        Collection::minted("shelves", "shelves", "id").field("name"),
        Collection::minted("books", "books", "id")
            .owner("shelf_id", "shelves")
            .field("title")
            .field("isbn")
            .identity(&["isbn"]),
        Collection::minted("fillers", "fillers", "id").field("v"),
    ])
    .unwrap()
}

/// The gid of the book `sent` makes.
fn book_made(sent: &[Change]) -> Gid {
    sent.iter()
        .find(|c| c.collection == "books" && c.field == DELETED)
        .map(|c| c.gid)
        .unwrap()
}

/// Makes, on each of `peers` in turn, a shelf and on it a book of one isbn, sending each; returns
/// each book's gid and what each peer sent.
async fn twins_on_shelves(
    peers: &mut [Peer],
    hub: &mut Vec<Change>,
    made: &[(&str, &str)],
) -> (Vec<Gid>, Vec<Vec<Change>>) {
    let (mut gids, mut bundles) = (Vec::new(), Vec::new());
    for (p, (shelf, title)) in made.iter().enumerate() {
        peers[p]
            .run(&format!("INSERT INTO shelves (name) VALUES ('{shelf}')"))
            .await;
        peers[p]
            .run(&format!(
                "INSERT INTO books (shelf_id, title, isbn) SELECT id, '{title}', 'i' FROM shelves"
            ))
            .await;
        let sent = peers[p].push(hub).await;
        gids.push(book_made(&sent));
        bundles.push(sent);
        later();
    }
    (gids, bundles)
}

/// A replica retitles its book; twins of it made on two other replicas reach it later, the
/// second only once the title is collected. With `solo` the replica knows of neither twin when it
/// writes, so the title goes to its own book alone; else it knows of the first, whose shelf is
/// then deleted where it was made, before the title arrives there. The replica takes the twins
/// and deletes the shelf its own book is on, so every book the title went to is dead. The title
/// is shown everywhere, the replica collecting whole or a row at a time with the twins taken
/// between its steps, whichever of the three books has the smallest gid.
async fn retitled_before_its_twins_arrive(solo: bool) {
    for steps in [false, true] {
        let mut smallest = BTreeSet::new();
        for _ in 0..64 {
            let mut hub = Vec::new();
            let mut peers = make(3, SHELVED, shelved).await;
            let (made, bundles) = twins_on_shelves(
                &mut peers,
                &mut hub,
                &[("mine", "one"), ("second", "two"), ("third", "four")],
            )
            .await;
            let third = hub.split_off(hub.len() - bundles[2].len());
            if !solo {
                peers[0].pull(&hub).await;
            }
            later();
            peers[0].run("UPDATE books SET title = 'three'").await;
            if steps {
                for i in 0..6 {
                    peers[0]
                        .run(&format!("INSERT INTO fillers (v) VALUES ('f{i}')"))
                        .await;
                }
                assert!(collect_a_step(&mut peers[0], 1).await);
            } else {
                peers[0].push(&mut hub).await;
            }
            later();
            if !solo {
                peers[1]
                    .run("DELETE FROM shelves WHERE name = 'second'")
                    .await;
                peers[1].push(&mut hub).await;
                later();
            }
            hub.extend(third);
            peers[0].pull(&hub).await;
            later();
            peers[0]
                .run("DELETE FROM shelves WHERE name = 'mine'")
                .await;
            if steps {
                collect_in_steps(&mut peers[0], 1).await;
            }
            peers[0].push(&mut hub).await;
            settle(&mut peers, &mut hub).await;
            let first = (0..3).min_by_key(|&i| made[i]).unwrap();
            assert_eq!(
                same_everywhere(&mut peers, "SELECT title FROM books").await,
                ["three"],
                "collected {}, the smallest gid book {first}'s",
                if steps { "a row at a time" } else { "whole" }
            );
            smallest.insert(first);
            if smallest.len() == 3 {
                break;
            }
        }
        assert_eq!(
            smallest.len(),
            3,
            "the trials did not give each book the smallest gid"
        );
    }
}

#[tokio::test]
async fn a_title_written_before_its_books_twins_arrived_outlives_the_book() {
    retitled_before_its_twins_arrive(true).await;
}

#[tokio::test]
async fn a_title_outlives_every_book_it_went_to_once_a_twin_arrives() {
    retitled_before_its_twins_arrive(false).await;
}

/// A replica retitles a book whose row shows the book's twin from elsewhere and sends the title,
/// after another replica, which has not yet taken the title, deleted the shelf the replica's own
/// book is on; the replica is never heard from again. The others show the title, whichever of
/// the two books has the smaller gid: it went to the twin as well.
#[tokio::test]
async fn a_title_whose_writer_is_gone_outlives_its_book_dying_elsewhere() {
    let mut smaller = BTreeSet::new();
    for _ in 0..64 {
        let mut hub = Vec::new();
        let mut peers = make(3, SHELVED, shelved).await;
        let (made, _) =
            twins_on_shelves(&mut peers, &mut hub, &[("mine", "one"), ("theirs", "two")]).await;
        peers[0].pull(&hub).await;
        peers[2].pull(&hub).await;
        later();
        peers[2]
            .run("DELETE FROM shelves WHERE name = 'mine'")
            .await;
        peers[2].push(&mut hub).await;
        later();
        peers[0].run("UPDATE books SET title = 'three'").await;
        peers[0].push(&mut hub).await;
        let mut left: Vec<Peer> = peers.drain(1..).collect();
        settle(&mut left, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut left, "SELECT title FROM books").await,
            ["three"],
            "the writer's own book's gid the {} of the two",
            if made[0] < made[1] {
                "smaller"
            } else {
                "larger"
            }
        );
        smaller.insert(made[0] < made[1]);
        if smaller.len() == 2 {
            break;
        }
    }
    assert_eq!(
        smaller.len(),
        2,
        "the trials did not give both orders of the gids"
    );
}

/// A replica retitles its book before it knows of a twin made elsewhere. Another replica, which
/// took both books and shows the twin's shelf, deletes the shelf of the replica's book, and the
/// replica takes the twin and that deletion in one apply. The title is shown everywhere,
/// whichever book has the smaller gid: the replica's book joins the twin as it dies.
#[tokio::test]
async fn a_title_outlives_its_book_dying_as_its_twin_arrives() {
    let mut smaller = BTreeSet::new();
    for _ in 0..64 {
        let mut hub = Vec::new();
        let mut peers = make(3, SHELVED, shelved).await;
        let (made, bundles) =
            twins_on_shelves(&mut peers, &mut hub, &[("mine", "one"), ("theirs", "two")]).await;
        peers[2].pull(&hub).await;
        peers[0].run("UPDATE books SET title = 'three'").await;
        peers[0].push(&mut hub).await;
        later();
        peers[2]
            .run("DELETE FROM shelves WHERE name = 'mine'")
            .await;
        let mut batch = bundles[1].clone();
        batch.extend(peers[2].push(&mut hub).await);
        peers[0].apply(&batch).await;
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, "SELECT title FROM books").await,
            ["three"],
            "the replica's own book's gid the {} of the two",
            if made[0] < made[1] {
                "smaller"
            } else {
                "larger"
            }
        );
        smaller.insert(made[0] < made[1]);
        if smaller.len() == 2 {
            break;
        }
    }
    assert_eq!(
        smaller.len(),
        2,
        "the trials did not give both orders of the gids"
    );
}

/// A replica retitles its book before it knows of two twins made elsewhere, takes them, and
/// deletes the shelf its own book is on, so the title moves off that book. The replica that made
/// one twin deletes it, not knowing the others. The title is shown everywhere, whichever twin has
/// the smaller gid: it outlives the twin deleted while the other lives.
#[tokio::test]
async fn a_title_moved_off_a_dying_book_outlives_a_twin_deleted_elsewhere() {
    let mut smaller = BTreeSet::new();
    for _ in 0..64 {
        let mut hub = Vec::new();
        let mut peers = make(3, SHELVED, shelved).await;
        let (made, _) = twins_on_shelves(
            &mut peers,
            &mut hub,
            &[("mine", "one"), ("second", "two"), ("third", "four")],
        )
        .await;
        peers[0].run("UPDATE books SET title = 'three'").await;
        peers[0].push(&mut hub).await;
        peers[0].pull(&hub).await;
        later();
        peers[0]
            .run("DELETE FROM shelves WHERE name = 'mine'")
            .await;
        peers[0].push(&mut hub).await;
        later();
        peers[1].run("DELETE FROM books").await;
        peers[1].push(&mut hub).await;
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, "SELECT title FROM books").await,
            ["three"],
            "the deleted twin's gid the {} of the two",
            if made[1] < made[2] {
                "smaller"
            } else {
                "larger"
            }
        );
        smaller.insert(made[1] < made[2]);
        if smaller.len() == 2 {
            break;
        }
    }
    assert_eq!(
        smaller.len(),
        2,
        "the trials did not give both orders of the gids"
    );
}

/// A replica puts a book on its shelf; three twins of it are made on replicas of their own, and
/// the replica then retitles its book, knowing none of them. The makers of two of the twins, the
/// two with the smaller gids or the two with the larger, each delete their own, knowing no other
/// book, then take the book and the other twins but not the other deletion. The book's replica
/// takes the twins and deletes its shelf. Each replica that sees the book die holds live, as the
/// smallest or as the largest, a twin deleted elsewhere: the title is shown, as each sent it to
/// every twin it held live, so no choice of one of them by their order keeps it.
#[tokio::test]
async fn a_title_moved_off_a_dying_book_outlives_the_twin_each_mover_held_smallest_or_largest() {
    for largest in [false, true] {
        let mut hub = Vec::new();
        let mut peers = make(4, SHELVED, shelved).await;
        peers[0]
            .run("INSERT INTO shelves (name) VALUES ('mine')")
            .await;
        peers[0]
            .run("INSERT INTO books (shelf_id, title, isbn) SELECT id, 'one', 'i' FROM shelves")
            .await;
        let mut book = peers[0].push(&mut hub).await;
        later();
        let mut twins = Vec::new();
        for (p, shelf, title) in [
            (1, "first", "two"),
            (2, "second", "four"),
            (3, "third", "five"),
        ] {
            peers[p]
                .run(&format!("INSERT INTO shelves (name) VALUES ('{shelf}')"))
                .await;
            peers[p]
                .run(&format!(
                    "INSERT INTO books (shelf_id, title, isbn) SELECT id, '{title}', 'i' FROM shelves"
                ))
                .await;
            let sent = peers[p].push(&mut hub).await;
            twins.push((book_made(&sent), p, sent));
            later();
        }
        twins.sort_by_key(|(gid, _, _)| *gid);
        let [(_, x, tx), (_, y, ty), (_, z, tz)]: [_; 3] = twins.try_into().unwrap();
        peers[0].run("UPDATE books SET title = 'three'").await;
        book.extend(peers[0].push(&mut hub).await);
        later();
        for p in if largest { [y, z] } else { [x, y] } {
            peers[p].run("DELETE FROM books").await;
            peers[p].push(&mut hub).await;
        }
        peers[0]
            .apply(&[tx.clone(), ty.clone(), tz.clone()].concat())
            .await;
        later();
        peers[0]
            .run("DELETE FROM shelves WHERE name = 'mine'")
            .await;
        let death = peers[0].push(&mut hub).await;
        for (p, others) in [(x, [&ty, &tz]), (y, [&tx, &tz]), (z, [&tx, &ty])] {
            peers[p]
                .apply(&[others[0].clone(), others[1].clone(), book.clone()].concat())
                .await;
            peers[p].apply(&death).await;
            peers[p].push(&mut hub).await;
        }
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, "SELECT title FROM books").await,
            ["three"],
            "largest {largest}"
        );
    }
}

/// A replica retitles its book before it takes a twin of it, then deletes the book's shelf: its
/// collect moves the title to the twin, so the replica shows it at once and sends it.
#[tokio::test]
async fn a_collect_killing_a_book_moves_its_title_to_its_twin() {
    let mut hub = Vec::new();
    let mut peers = make(2, SHELVED, shelved).await;
    let (made, _) =
        twins_on_shelves(&mut peers, &mut hub, &[("mine", "one"), ("theirs", "two")]).await;
    peers[0].run("UPDATE books SET title = 'three'").await;
    peers[0].push(&mut hub).await;
    peers[0].pull(&hub).await;
    later();
    peers[0]
        .run("DELETE FROM shelves WHERE name = 'mine'")
        .await;
    let sent = peers[0].push(&mut hub).await;
    assert_eq!(peers[0].lines("SELECT title FROM books").await, ["three"]);
    assert!(
        sent.iter().any(|c| c.gid == made[1]
            && c.field == "title"
            && c.value == Value::Text("three".into())),
        "{sent:?}"
    );
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, "SELECT title FROM books").await,
        ["three"]
    );
}

/// A replica puts a book on its shelf and retitles it. A replica that took the shelf alone deletes
/// it, so the book dies where it is the only member of its group. A twin of the book was made
/// earlier elsewhere, and a replica that took both while they lived made them one; what it sends
/// arrives only after the book died, and it is never heard from again. The others take the
/// book's death and the joining in two applies, or only the twin's maker is left and takes the
/// book, its title, its death and the joining in one. The title is shown, whichever book has the
/// smaller gid: the twin lives, and the book's title is the latest.
#[tokio::test]
async fn a_title_outlives_its_book_dying_before_its_group_has_a_live_member() {
    for alone in [false, true] {
        let mut smaller = BTreeSet::new();
        for _ in 0..64 {
            let mut hub = Vec::new();
            let mut joined = Vec::new();
            let mut peers = make(4, SHELVED, shelved).await;
            peers[1]
                .run("INSERT INTO shelves (name) VALUES ('theirs')")
                .await;
            peers[1]
                .run("INSERT INTO books (shelf_id, title, isbn) SELECT id, 'two', 'i' FROM shelves")
                .await;
            let twin = book_made(&peers[1].push(&mut hub).await);
            later();
            peers[0]
                .run("INSERT INTO shelves (name) VALUES ('mine')")
                .await;
            peers[0].push(&mut hub).await;
            peers[2].pull(&hub).await;
            later();
            peers[0]
                .run(
                    "INSERT INTO books (shelf_id, title, isbn)
                     SELECT id, 'one', 'i' FROM shelves WHERE name = 'mine'",
                )
                .await;
            let mine = book_made(&peers[0].push(&mut hub).await);
            peers[3].pull(&hub).await;
            let alias = peers[3].push(&mut joined).await;
            assert!(alias.iter().any(|c| c.field == ALIAS), "{alias:#?}");
            later();
            peers[0].run("UPDATE books SET title = 'three'").await;
            peers[0].push(&mut hub).await;
            later();
            peers[2]
                .run("DELETE FROM shelves WHERE name = 'mine'")
                .await;
            peers[2].push(&mut hub).await;
            let mut left = if alone {
                vec![peers.swap_remove(1)]
            } else {
                for peer in peers.iter_mut().take(3) {
                    peer.pull(&hub).await;
                }
                peers.truncate(3);
                peers
            };
            later();
            hub.extend(joined);
            settle(&mut left, &mut hub).await;
            assert!(
                !hub.iter()
                    .any(|c| c.gid == mine && c.field == DELETED && c.value == Value::Int(1)),
                "the book dies with its shelf, not deleted itself"
            );
            assert_eq!(
                same_everywhere(&mut left, "SELECT title FROM books").await,
                ["three"],
                "{}, the dying book's gid the {} of the two",
                if alone {
                    "the twin's maker alone"
                } else {
                    "in two applies"
                },
                if mine < twin { "smaller" } else { "larger" }
            );
            smaller.insert(mine < twin);
            if smaller.len() == 2 {
                break;
            }
        }
        assert_eq!(
            smaller.len(),
            2,
            "the trials did not give both orders of the gids"
        );
    }
}

/// Two replicas each put a book of one isbn on a shelf of their own, which a third took alone;
/// the second replica takes the first's book, and its retitling, and makes the books one. The
/// third deletes the first's shelf, and the second moves the title onto its own book. The first
/// retitles its book again, then takes all that but the second's shelf, which it is given only
/// later, on its own: until then the second's book is not live there either, so the first sees its
/// group with no live member as its book dies. Its later title is shown everywhere.
#[tokio::test]
async fn a_title_written_again_outlives_its_book_where_the_twin_s_shelf_arrives_late() {
    let mut hub = Vec::new();
    let mut peers = make(3, SHELVED, shelved).await;
    peers[0]
        .run("INSERT INTO shelves (name) VALUES ('mine')")
        .await;
    peers[0].push(&mut hub).await;
    peers[1]
        .run("INSERT INTO shelves (name) VALUES ('theirs')")
        .await;
    peers[1].push(&mut hub).await;
    peers[2].pull(&hub).await;
    let start = hub.len();
    later();
    peers[1]
        .run(
            "INSERT INTO books (shelf_id, title, isbn)
             SELECT id, 'two', 'i' FROM shelves WHERE name = 'theirs'",
        )
        .await;
    peers[1].push(&mut hub).await;
    later();
    peers[0]
        .run(
            "INSERT INTO books (shelf_id, title, isbn)
             SELECT id, 'one', 'i' FROM shelves WHERE name = 'mine'",
        )
        .await;
    peers[0].push(&mut hub).await;
    later();
    peers[0].run("UPDATE books SET title = 'three'").await;
    peers[0].push(&mut hub).await;
    peers[1].pull(&hub).await;
    later();
    peers[2]
        .run("DELETE FROM shelves WHERE name = 'mine'")
        .await;
    peers[2].push(&mut hub).await;
    peers[1].pull(&hub).await;
    let moved = peers[1].push(&mut hub).await;
    assert!(
        moved
            .iter()
            .any(|c| c.field == "title" && c.value == Value::Text("three".into())),
        "{moved:#?}"
    );
    later();
    peers[0].run("UPDATE books SET title = 'five'").await;
    peers[0].push(&mut hub).await;
    let late: Vec<Change> = hub[start..].to_vec();
    peers[0].apply(&late).await;
    let shelves: Vec<Change> = hub[..start].to_vec();
    peers[0].apply(&shelves).await;
    peers[0].cursor = hub.len();
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, "SELECT title FROM books").await,
        ["five"]
    );
}

/// Two replicas each put a book of one isbn on a shelf of their own, and one of them takes the
/// other's book, makes the books one and retitles them; replicas that took the shelves alone
/// delete them, so both books die and neither is deleted. A third book of the isbn, made earlier
/// elsewhere, arrives only after. Where its maker took the two books while they lived, it made
/// the three one, and the title moves to the third book; where it never saw them, the third book
/// is an entity of its own and keeps its title.
#[tokio::test]
async fn a_title_moves_to_a_twin_arriving_after_its_books_died_only_if_made_one_with_them() {
    for seen in [true, false] {
        let mut hub = Vec::new();
        let mut held = Vec::new();
        let mut peers = make(5, SHELVED, shelved).await;
        peers[2]
            .run("INSERT INTO shelves (name) VALUES ('third')")
            .await;
        peers[2]
            .run("INSERT INTO books (shelf_id, title, isbn) SELECT id, 'four', 'i' FROM shelves")
            .await;
        peers[2].push(&mut held).await;
        later();
        for (p, shelf) in [(0, "mine"), (1, "theirs")] {
            peers[p]
                .run(&format!("INSERT INTO shelves (name) VALUES ('{shelf}')"))
                .await;
            peers[p].push(&mut hub).await;
        }
        peers[3].pull(&hub).await;
        peers[4].pull(&hub).await;
        later();
        for (p, title) in [(0, "one"), (1, "two")] {
            peers[p]
                .run(&format!(
                    "INSERT INTO books (shelf_id, title, isbn) SELECT id, '{title}', 'i' FROM shelves"
                ))
                .await;
            peers[p].push(&mut hub).await;
            later();
        }
        peers[0].pull(&hub).await;
        later();
        peers[0].run("UPDATE books SET title = 'three'").await;
        peers[0].push(&mut hub).await;
        peers[1].pull(&hub).await;
        if seen {
            peers[2].pull(&hub).await;
        }
        later();
        for (p, shelf) in [(3, "theirs"), (4, "mine")] {
            peers[p]
                .run(&format!("DELETE FROM shelves WHERE name = '{shelf}'"))
                .await;
            peers[p].push(&mut hub).await;
        }
        peers[0].pull(&hub).await;
        peers[1].pull(&hub).await;
        hub.extend(held);
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, "SELECT title FROM books").await,
            [if seen { "three" } else { "four" }],
            "the third book's maker {} the two",
            if seen { "saw" } else { "never saw" }
        );
    }
}

/// The orders in which [`a_twin_dead_unseen`] gives its fourth replica the book and the twin's
/// death: the book after the death and its shelf alone after the book (`Late`); the book with
/// its shelf after the death (`Together`); the book before the death and its shelf alone after it
/// (`Chain`). The book's maker making the two one comes with the book each time.
#[derive(Clone, Copy, Debug)]
enum Arrival {
    Late,
    Together,
    Chain,
}

/// A replica puts a book of an isbn on its shelf; a second, unaware of it, puts a later twin on a
/// shelf of its own; the first takes the twin while it lives and makes the two one. A third
/// replica that took only the twin's shelf deletes it, so the twin dies and is not deleted, where
/// no replica holds the book live. A fourth replica takes the twin, its death and the book in
/// `order`, the book dead until its shelf arrives. Once the shelf is there it shows the twin's
/// later title, before any other replica moves the title to it, and so does every replica.
async fn a_twin_dead_unseen(order: Arrival) {
    let mut hub = Vec::new();
    let mut peers = make(4, SHELVED, shelved).await;
    peers[0]
        .run("INSERT INTO shelves (name) VALUES ('mine')")
        .await;
    let mine = peers[0].push(&mut hub).await;
    peers[1]
        .run("INSERT INTO shelves (name) VALUES ('theirs')")
        .await;
    let theirs = peers[1].push(&mut hub).await;
    peers[2].apply(&theirs).await;
    later();
    peers[0]
        .run("INSERT INTO books (shelf_id, title, isbn) SELECT id, 'one', 'i' FROM shelves")
        .await;
    let book = peers[0].push(&mut hub).await;
    later();
    peers[1]
        .run("INSERT INTO books (shelf_id, title, isbn) SELECT id, 'two', 'i' FROM shelves")
        .await;
    let twin = peers[1].push(&mut hub).await;
    peers[0]
        .apply(&[theirs.clone(), twin.clone()].concat())
        .await;
    let one = peers[0].push(&mut hub).await;
    assert!(one.iter().any(|c| c.field == ALIAS), "{one:#?}");
    later();
    peers[2]
        .run("DELETE FROM shelves WHERE name = 'theirs'")
        .await;
    let death = peers[2].push(&mut hub).await;
    let parts: Vec<Vec<Change>> = match order {
        Arrival::Late => vec![theirs, twin, death, book, one, mine],
        Arrival::Together => vec![theirs, twin, death, [mine, book, one].concat()],
        Arrival::Chain => vec![theirs, twin, book, one, death, mine],
    };
    for part in &parts {
        peers[3].apply(part).await;
    }
    assert_eq!(
        same_everywhere(&mut peers[3..], "SELECT title FROM books").await,
        ["two"],
        "{order:?}, as the fourth replica took it"
    );
    peers[3].cursor = hub.len();
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, "SELECT title FROM books").await,
        ["two"],
        "{order:?}"
    );
}

#[tokio::test]
async fn a_shelf_arriving_alone_after_its_book_lends_the_book_its_dead_twin_s_title() {
    a_twin_dead_unseen(Arrival::Late).await;
}

#[tokio::test]
async fn a_book_arriving_after_its_twin_died_takes_the_twin_s_title() {
    a_twin_dead_unseen(Arrival::Together).await;
}

#[tokio::test]
async fn a_book_dead_before_its_twin_died_takes_its_title_once_its_shelf_arrives() {
    a_twin_dead_unseen(Arrival::Chain).await;
}

/// A replica takes a twin that died with its shelf, then the alias making it one with a book, and
/// only then the book the alias names, which it knew nothing of: its `$deleted` and shelf first,
/// apart from its isbn. The book holds no fact yet but the alias naming it, and its first writes
/// are of no identity, yet they join a live member to the dead twin's group, which then shows the
/// twin's later title. Where the alias names the twin, the twin is the one taken late, dead.
#[tokio::test]
async fn a_member_an_alias_names_before_its_own_writes_still_moves_on_death() {
    let mut hub = Vec::new();
    let mut peers = make(4, SHELVED, shelved).await;
    peers[0]
        .run("INSERT INTO shelves (name) VALUES ('mine')")
        .await;
    let mine = peers[0].push(&mut hub).await;
    peers[1]
        .run("INSERT INTO shelves (name) VALUES ('theirs')")
        .await;
    let theirs = peers[1].push(&mut hub).await;
    peers[2].apply(&theirs).await;
    later();
    peers[0]
        .run("INSERT INTO books (shelf_id, title, isbn) SELECT id, 'one', 'i' FROM shelves")
        .await;
    let book = peers[0].push(&mut hub).await;
    later();
    peers[1]
        .run("INSERT INTO books (shelf_id, title, isbn) SELECT id, 'two', 'i' FROM shelves")
        .await;
    let twin = peers[1].push(&mut hub).await;
    peers[0]
        .apply(&[theirs.clone(), twin.clone()].concat())
        .await;
    let one = peers[0].push(&mut hub).await;
    assert!(one.iter().all(|c| c.field == ALIAS), "{one:#?}");
    later();
    peers[2]
        .run("DELETE FROM shelves WHERE name = 'theirs'")
        .await;
    let death = peers[2].push(&mut hub).await;
    let Value::Ref(named) = one[0].value else {
        panic!("{one:#?}")
    };
    let (early, late) = if named == book_made(&book) {
        (twin, book)
    } else {
        assert_eq!(named, book_made(&twin));
        (book, twin)
    };
    let (keyed, unkeyed): (Vec<Change>, Vec<Change>) =
        late.into_iter().partition(|c| c.field == "isbn");
    for part in [theirs, mine, death, early, one, unkeyed, keyed] {
        peers[3].apply(&part).await;
    }
    assert_eq!(
        same_everywhere(&mut peers[3..], "SELECT title FROM books").await,
        ["two"]
    );
}

const TAGGED: &[&str] = &[
    "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT)",
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, isbn TEXT UNIQUE)",
    "CREATE TABLE tags (
        book_id INTEGER NOT NULL REFERENCES books(id),
        tag TEXT NOT NULL,
        shelf_id INTEGER NOT NULL REFERENCES shelves(id) ON DELETE CASCADE,
        note TEXT,
        PRIMARY KEY (book_id, tag))",
];

fn tagged() -> Registry {
    Registry::new(vec![
        Collection::minted("shelves", "shelves", "id").field("name"),
        Collection::minted("books", "books", "id")
            .field("title")
            .field("isbn")
            .identity(&["isbn"]),
        Collection::natural("tags", "tags", &["book_id", "tag"])
            .reference("book_id", "books")
            .field("tag")
            .owner("shelf_id", "shelves")
            .field("note"),
    ])
    .unwrap()
}

/// Two twin books each tagged alike, so the two tags are one group through their keys, though
/// neither tag has an alias. The later tag's writer, unaware its new shelf was deleted, moves the
/// tag there: the tag holds facts, no alias and owns nothing, and its owner write is of no key,
/// yet it dies by its owner, so a replica that takes the move shows its later note on the twin's
/// tag.
#[tokio::test]
async fn a_tag_grouped_by_its_key_moved_to_a_dead_shelf_lends_its_note() {
    let mut hub = Vec::new();
    let mut peers = make(4, TAGGED, tagged).await;
    peers[0]
        .run("INSERT INTO shelves (name) VALUES ('kept'), ('gone')")
        .await;
    peers[0].sync(&mut hub).await;
    peers[1].pull(&hub).await;
    peers[2].pull(&hub).await;
    peers[3].pull(&hub).await;
    peers[1]
        .run("INSERT INTO books (title, isbn) VALUES ('Middlemarch', 'i')")
        .await;
    peers[1]
        .run("INSERT INTO tags (book_id, tag, shelf_id, note) SELECT b.id, 'a', s.id, 'old' FROM books b, shelves s WHERE s.name = 'kept'")
        .await;
    let earlier = peers[1].push(&mut hub).await;
    later();
    peers[0]
        .run("INSERT INTO books (title, isbn) VALUES ('Middlemarch', 'i')")
        .await;
    peers[0]
        .run("INSERT INTO tags (book_id, tag, shelf_id, note) SELECT b.id, 'a', s.id, 'new' FROM books b, shelves s WHERE s.name = 'kept'")
        .await;
    let later_tag = peers[0].push(&mut hub).await;
    peers[2].apply(&[earlier, later_tag].concat()).await;
    peers[2].push(&mut hub).await;
    assert_eq!(peers[2].lines("SELECT note FROM tags").await, ["new"]);
    later();
    peers[3]
        .run("DELETE FROM shelves WHERE name = 'gone'")
        .await;
    let death = peers[3].push(&mut hub).await;
    peers[2].apply(&death).await;
    later();
    peers[0]
        .run("UPDATE tags SET shelf_id = (SELECT id FROM shelves WHERE name = 'gone')")
        .await;
    let moved = peers[0].push(&mut hub).await;
    assert!(
        moved
            .iter()
            .all(|c| c.collection == "tags" && c.field == "shelf_id"),
        "{moved:#?}"
    );
    peers[2].apply(&moved).await;
    assert_eq!(peers[2].lines("SELECT note FROM tags").await, ["new"]);

    peers[2].push(&mut hub).await;

    // This writer still sees the shelf. The receiver must carry its late
    // edit to the live tag even though neither tag has an alias of its own.
    later();
    peers[0].run("UPDATE tags SET note = 'late'").await;
    let edit = peers[0].push(&mut hub).await;
    assert_eq!(edit.len(), 1);
    assert_eq!(edit[0].field, "note");
    peers[2].apply(&edit).await;
    assert_eq!(peers[2].lines("SELECT note FROM tags").await, ["late"]);
    let forwarded = peers[2].push(&mut hub).await;
    let notes: Vec<_> = forwarded.iter().filter(|c| c.field == "note").collect();
    assert_eq!(notes.len(), 1);
    assert_ne!(notes[0].gid, edit[0].gid);
    assert_eq!(notes[0].clock, edit[0].clock);
    peers[2].apply(&edit).await;
    assert!(peers[2].push(&mut hub).await.is_empty());
}

const COVERED: &[&str] = &[
    "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT)",
    "CREATE TABLE books (
        id INTEGER PRIMARY KEY,
        shelf_id INTEGER NOT NULL REFERENCES shelves(id) ON DELETE CASCADE,
        title TEXT,
        isbn TEXT UNIQUE)",
    "CREATE TABLE covers (
        book_id INTEGER PRIMARY KEY REFERENCES books(id) ON DELETE CASCADE,
        url TEXT)",
];

fn covered() -> Registry {
    Registry::new(vec![
        Collection::minted("shelves", "shelves", "id").field("name"),
        Collection::minted("books", "books", "id")
            .owner("shelf_id", "shelves")
            .field("title")
            .field("isbn")
            .identity(&["isbn"]),
        Collection::natural("covers", "covers", &["book_id"])
            .owner("book_id", "books")
            .field("url"),
    ])
    .unwrap()
}

/// Covers are one per book, keyed by their owner field alone. Twin books are made one, and one
/// dies with its shelf while the other lives. A later cover of the dead book, which the facts
/// hold nothing of, arrives where a cover of the live twin is held. It lives by its owner's
/// group, as the twin's cover does, so the group shows its url with nothing moved.
#[tokio::test]
async fn a_cover_keyed_by_its_owner_alone_lives_by_its_owner_s_group() {
    let mut hub = Vec::new();
    let mut peers = make(4, COVERED, covered).await;
    peers[0]
        .run("INSERT INTO shelves (name) VALUES ('mine')")
        .await;
    let mine = peers[0].push(&mut hub).await;
    peers[1]
        .run("INSERT INTO shelves (name) VALUES ('theirs')")
        .await;
    let theirs = peers[1].push(&mut hub).await;
    peers[3].apply(&mine).await;
    peers[0]
        .run("INSERT INTO books (shelf_id, title, isbn) SELECT id, 'one', 'i' FROM shelves")
        .await;
    let book = peers[0].push(&mut hub).await;
    peers[1]
        .run("INSERT INTO books (shelf_id, title, isbn) SELECT id, 'two', 'i' FROM shelves")
        .await;
    let twin = peers[1].push(&mut hub).await;
    peers[1]
        .run("INSERT INTO covers (book_id, url) SELECT id, 'old' FROM books")
        .await;
    let twin_cover = peers[1].push(&mut hub).await;
    later();
    peers[0]
        .run("INSERT INTO covers (book_id, url) SELECT id, 'new' FROM books")
        .await;
    let cover = peers[0].push(&mut hub).await;
    later();
    peers[3]
        .run("DELETE FROM shelves WHERE name = 'mine'")
        .await;
    let death = peers[3].push(&mut hub).await;
    peers[2].apply(&[mine, theirs, book, twin].concat()).await;
    assert_eq!(
        peers[2].lines("SELECT 'made one' FROM books").await,
        ["made one"]
    );
    peers[2].apply(&[twin_cover, death].concat()).await;
    assert_eq!(peers[2].lines("SELECT url FROM covers").await, ["old"]);
    peers[2].apply(&cover).await;
    assert_eq!(peers[2].lines("SELECT url FROM covers").await, ["new"]);
    let sent = peers[2].push(&mut hub).await;
    assert!(sent.iter().all(|c| c.field != "url"), "{sent:#?}");
}

fn grouped_books() -> Registry {
    Registry::new(vec![
        Collection::minted("shelves", "shelves", "id").field("name"),
        Collection::minted("books", "books", "id")
            .owner("shelf_id", "shelves")
            .field("title")
            .field("isbn")
            .together(&["title", "isbn"]),
    ])
    .unwrap()
}

#[tokio::test]
async fn a_complete_grouped_edit_survives_two_books_losing_their_shelf() {
    let (gone, here, first, second, kept) = (
        Gid([1; 16]),
        Gid([2; 16]),
        Gid([3; 16]),
        Gid([4; 16]),
        Gid([5; 16]),
    );
    let initial = [
        change("shelves", gone, DELETED, Value::Int(0), 1),
        change("shelves", here, DELETED, Value::Int(0), 1),
        change("books", first, "shelf_id", Value::Ref(gone), 2),
        change("books", second, "shelf_id", Value::Ref(gone), 2),
        change("books", kept, "shelf_id", Value::Ref(here), 2),
        change("books", first, ALIAS, Value::Ref(kept), 3),
        change("books", second, ALIAS, Value::Ref(kept), 3),
    ];
    let title = |gid| change("books", gid, "title", Value::Text("new".into()), 4);
    let isbn = |gid| change("books", gid, "isbn", Value::Text("second".into()), 4);
    let edit = [title(first), title(second), isbn(second)];
    let deletion = change("shelves", gone, DELETED, Value::Int(1), 5);
    let mut peers = make(3, SHELVED, grouped_books).await;
    for (i, peer) in peers.iter_mut().enumerate() {
        peer.apply(&initial).await;
        let mut sent = Vec::new();
        peer.push(&mut sent).await;
        sent.clear();
        let death = std::slice::from_ref(&deletion);
        match i {
            0 => {
                peer.apply(&edit).await;
                peer.apply(death).await;
            }
            1 => {
                peer.apply(&[death, &edit].concat()).await;
            }
            _ => {
                peer.apply(death).await;
                peer.apply(&edit).await;
            }
        }
        peer.push(&mut sent).await;
        assert_eq!(sent.len(), 2, "receiver {i}: {sent:?}");
        assert!(sent.contains(&title(kept)) && sent.contains(&isbn(kept)));
        peer.apply(&edit).await;
        assert!(peer.push(&mut sent).await.is_empty());
    }
    assert_eq!(
        same_everywhere(&mut peers, "SELECT title || ' ' || isbn FROM books").await,
        ["new second"]
    );
}

/// An older sender can cut a set across envelopes. One receiver gets
/// both parts together, two get them separately after the owner
/// deletion, and one gets forwarded copies first. A replay must not keep producing copies.
#[tokio::test]
async fn a_split_late_edit_reaches_the_surviving_twin_in_either_order() {
    let (gone, here, lost, kept) = (Gid([1; 16]), Gid([2; 16]), Gid([3; 16]), Gid([4; 16]));
    let initial = [
        change("shelves", gone, DELETED, Value::Int(1), 4),
        change("shelves", here, DELETED, Value::Int(0), 1),
        change("books", lost, "shelf_id", Value::Ref(gone), 2),
        change("books", kept, "shelf_id", Value::Ref(here), 2),
        change("books", kept, "title", Value::Text("old".into()), 2),
        change("books", kept, "isbn", Value::Text("first".into()), 2),
        change("books", lost, ALIAS, Value::Ref(kept), 3),
    ];
    let write = [
        change("books", lost, "title", Value::Text("new".into()), 5),
        change("books", lost, "isbn", Value::Text("second".into()), 5),
    ];
    let mut peers = make(4, SHELVED, grouped_books).await;
    for (index, peer) in peers[..3].iter_mut().enumerate() {
        let mut sent = Vec::new();
        peer.apply(&initial).await;
        peer.push(&mut sent).await;
        sent.clear();
        if index == 0 {
            peer.apply(&write).await;
        } else {
            let first = index - 1;
            peer.apply(std::slice::from_ref(&write[first])).await;
            peer.push(&mut sent).await;
            peer.apply(std::slice::from_ref(&write[1 - first])).await;
        }
        peer.push(&mut sent).await;
        assert_eq!(sent.len(), 2, "receiver {index}: {sent:?}");
        for original in &write {
            assert!(sent.contains(&Change {
                gid: kept,
                ..original.clone()
            }));
        }
        peer.apply(&write).await;
        assert!(peer.push(&mut sent).await.is_empty());
    }
    // A fourth receiver got a complete copy on the first survivor
    // and only its title on another before it got the original edit.
    let peer = &mut peers[3];
    let other = Gid([5; 16]);
    let on = |index: usize, gid| Change {
        gid,
        ..write[index].clone()
    };
    peer.apply(&initial).await;
    peer.apply(&[
        change("books", other, "shelf_id", Value::Ref(here), 2),
        change("books", other, ALIAS, Value::Ref(kept), 3),
        on(0, kept),
        on(1, kept),
        on(0, other),
    ])
    .await;
    let mut sent = Vec::new();
    peer.push(&mut sent).await;
    peer.apply(&write).await;
    assert_eq!(peer.push(&mut sent).await, [on(1, other)]);
    peer.apply(&write).await;
    assert!(peer.push(&mut sent).await.is_empty());
    assert_eq!(
        same_everywhere(&mut peers, "SELECT title || ' ' || isbn FROM books").await,
        ["new second"]
    );
}

/// A replica retitles its book while it knows of no twin, and is never heard from again. Two
/// replicas take the book and a twin made elsewhere and make them one; a replica that took the
/// book's shelf alone deletes it, so the book dies with its owner, and then takes both books.
/// The title reaches only the dead book: after its death (`apart`), or with it where the death is
/// news. It is the latest write to the group, which shows it only if a write reaching a member
/// already dead moves on.
#[tokio::test]
async fn a_title_reaching_its_book_once_dead_is_shown_by_the_twin() {
    for apart in [true, false] {
        let mut hub = Vec::new();
        let mut peers = make(4, SHELVED, shelved).await;
        peers[0]
            .run("INSERT INTO shelves (name) VALUES ('mine')")
            .await;
        peers[0].push(&mut hub).await;
        peers[3].pull(&hub).await;
        later();
        peers[0]
            .run("INSERT INTO books (shelf_id, title, isbn) SELECT id, 'one', 'i' FROM shelves")
            .await;
        peers[0].push(&mut hub).await;
        later();
        peers[1]
            .run("INSERT INTO shelves (name) VALUES ('theirs')")
            .await;
        peers[1]
            .run("INSERT INTO books (shelf_id, title, isbn) SELECT id, 'two', 'i' FROM shelves")
            .await;
        peers[1].push(&mut hub).await;
        for peer in &mut peers[1..3] {
            peer.pull(&hub).await;
            peer.push(&mut hub).await;
        }
        later();
        peers[3]
            .run("DELETE FROM shelves WHERE name = 'mine'")
            .await;
        peers[3].push(&mut hub).await;
        peers[3].pull(&hub).await;
        if apart {
            peers[1].pull(&hub).await;
            peers[2].pull(&hub).await;
        }
        later();
        peers[0].run("UPDATE books SET title = 'three'").await;
        peers[0].push(&mut hub).await;
        let mut left: Vec<Peer> = peers.drain(1..).collect();
        settle(&mut left, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut left, "SELECT title FROM books").await,
            ["three"],
            "the title arriving {}",
            if apart { "after the death" } else { "with it" }
        );
    }
}

/// `bundle` with every gid it names replaced by one below every gid made at random, keeping the
/// order of the gids it names.
fn below_all(bundle: &[Change]) -> Vec<Change> {
    let gids: BTreeSet<Gid> = bundle.iter().map(|c| c.gid).collect();
    let fresh: std::collections::BTreeMap<Gid, Gid> = gids
        .iter()
        .enumerate()
        .map(|(i, g)| {
            let mut b = [0u8; 16];
            b[15] = i as u8 + 1;
            (*g, Gid(b))
        })
        .collect();
    bundle
        .iter()
        .map(|c| {
            let mut c = c.clone();
            c.gid = fresh[&c.gid];
            if let Value::Ref(r) = &c.value
                && let Some(f) = fresh.get(r)
            {
                c.value = Value::Ref(*f);
            }
            c
        })
        .collect()
}

/// A replica edits a field that reports conflicts, of a book whose row shows the book's twin from
/// elsewhere. A third twin, made before the edit on a third replica with a gid below the other
/// two, joins the group, so its canonical gid moves to the newcomer: with `apart`, before an edit
/// the twin's replica makes later arrives, and then with `again` the replica edits the field once
/// more; else in the same apply as that edit. The newcomer's title, written after the value the
/// replica's edit replaced, is a conflict of its own. Each apply reports one conflict, against
/// the value the replica's first edit replaced, with its latest edit as the local value, under
/// the newcomer's gid.
async fn conflict_as_the_canonical_moves(apart: bool, again: bool) {
    let schema = ["CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, isbn TEXT UNIQUE)"];
    let registry = || {
        Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field_reporting_conflicts("title")
                .field("isbn")
                .identity(&["isbn"]),
        ])
        .unwrap()
    };
    let mut hub = Vec::new();
    let mut peers = make(3, &schema, registry).await;
    let mut made = Vec::new();
    for (p, title) in ["one", "two", "four"].into_iter().enumerate() {
        peers[p]
            .run(&format!(
                "INSERT INTO books (title, isbn) VALUES ('{title}', 'i')"
            ))
            .await;
        made.push(peers[p].push(&mut hub).await);
        later();
    }
    let third = below_all(&hub.split_off(hub.len() - made[2].len()));
    peers[0].pull(&hub).await;
    peers[1].pull(&hub).await;
    later();
    peers[0].run("UPDATE books SET title = 'three'").await;
    peers[0].push(&mut hub).await;
    let local = if apart {
        hub.extend(third.iter().cloned());
        let applied = peers[0].pull(&hub).await;
        assert_eq!(told(&applied), [conflict("two", "three", "four", false)]);
        if again {
            later();
            peers[0].run("UPDATE books SET title = 'five'").await;
            peers[0].push(&mut hub).await;
            "five"
        } else {
            "three"
        }
    } else {
        "three"
    };
    later();
    peers[1].run("UPDATE books SET title = 'other'").await;
    peers[1].push(&mut hub).await;
    if !apart {
        hub.extend(third.iter().cloned());
    }
    let applied = peers[0].pull(&hub).await;
    assert_eq!(
        told(&applied),
        [conflict("two", local, "other", true)],
        "the newcomer {}",
        if apart { "first" } else { "with the edit" }
    );
    assert_eq!(applied.conflicts[0].gid, third[0].gid);
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, "SELECT title FROM books").await,
        ["other"]
    );
}

#[tokio::test]
async fn a_conflict_is_reported_against_its_base_as_a_newcomer_takes_the_canonical_gid() {
    conflict_as_the_canonical_moves(true, false).await;
    conflict_as_the_canonical_moves(false, false).await;
}

#[tokio::test]
async fn an_edit_after_a_newcomer_took_the_canonical_gid_keeps_the_first_base() {
    conflict_as_the_canonical_moves(true, true).await;
}

/// A replica holds a book whose row shows the book's twin from elsewhere and deletes the shelf
/// its own book is on. Before it collects, it upgrades: with `set` to a registry that draws the
/// title and subtitle into one set, after editing the subtitle; else to one that syncs the
/// subtitle, which only its own row holds. What the install records for the group goes to the
/// member that the deletion it collects leaves live, so it is shown everywhere, whichever of the
/// two books has the smaller gid and however the install collects.
async fn upgraded_as_its_member_dies(set: bool) {
    let schema = [
        "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE TABLE books (
            id INTEGER PRIMARY KEY,
            shelf_id INTEGER NOT NULL REFERENCES shelves(id) ON DELETE CASCADE,
            title TEXT,
            isbn TEXT UNIQUE,
            subtitle TEXT)",
    ];
    let registry = |wide: bool, together: bool| {
        let mut books = Collection::minted("books", "books", "id")
            .owner("shelf_id", "shelves")
            .field("title")
            .field("isbn")
            .identity(&["isbn"]);
        if wide {
            books = books.field("subtitle");
        }
        if together {
            books = books.together(&["title", "subtitle"]);
        }
        Registry::new(vec![
            Collection::minted("shelves", "shelves", "id").field("name"),
            books,
        ])
        .unwrap()
    };
    let rows = "SELECT b.title || '/' || COALESCE(b.subtitle, '-') || ' on ' || s.name
                  FROM books b JOIN shelves s ON s.id = b.shelf_id ORDER BY 1";
    let made = |sent: &[Change]| {
        sent.iter()
            .find(|c| c.collection == "books" && c.field == DELETED)
            .map(|c| c.gid)
            .unwrap()
    };
    for steps in [None, Some(1), Some(2)] {
        let mut orders = BTreeSet::new();
        for _ in 0..64 {
            let mut hub = Vec::new();
            let mut peers = make(3, &schema, || registry(set, false)).await;
            peers[0]
                .run("INSERT INTO shelves (name) VALUES ('mine')")
                .await;
            peers[0]
                .run(
                    "INSERT INTO books (shelf_id, title, isbn, subtitle)
                     SELECT id, 'one', 'i', 'sub' FROM shelves",
                )
                .await;
            let own = made(&peers[0].push(&mut hub).await);
            later();
            peers[1]
                .run("INSERT INTO shelves (name) VALUES ('theirs')")
                .await;
            peers[1]
                .run("INSERT INTO books (shelf_id, title, isbn) SELECT id, 'two', 'i' FROM shelves")
                .await;
            let twin = made(&peers[1].push(&mut hub).await);
            later();
            peers[0].pull(&hub).await;
            peers[2].pull(&hub).await;
            if set {
                later();
                peers[0].run("UPDATE books SET subtitle = 'sub'").await;
                peers[0].push(&mut hub).await;
                peers[2].pull(&hub).await;
            }
            later();
            peers[0]
                .run("DELETE FROM shelves WHERE name = 'mine'")
                .await;
            for (n, p) in peers.iter_mut().enumerate() {
                match steps {
                    Some(rows) if n == 0 => p.upgrade_in_steps(registry(true, set), rows).await,
                    _ => p.upgrade(registry(true, set)).await,
                }
            }
            peers[0].push(&mut hub).await;
            settle(&mut peers, &mut hub).await;
            assert_eq!(
                same_everywhere(&mut peers, rows).await,
                ["two/sub on theirs"],
                "installed {steps:?}, the replica's own book's gid the {} of the two",
                if own < twin { "smaller" } else { "larger" }
            );
            orders.insert(own < twin);
            if orders.len() == 2 {
                break;
            }
        }
        assert_eq!(
            orders.len(),
            2,
            "the trials did not give each order of the gids"
        );
    }
}

#[tokio::test]
async fn a_field_adopted_as_the_install_collects_the_deletion_of_its_books_shelf_is_shown() {
    upgraded_as_its_member_dies(false).await;
}

#[tokio::test]
async fn a_set_completed_as_the_install_collects_the_deletion_of_its_books_shelf_is_shown() {
    upgraded_as_its_member_dies(true).await;
}

/// A replica retitles each of many books, each one of a pair with a twin from elsewhere that its
/// row shows, and then renames the shelf its own books are on. Collected in steps, no step
/// reaches past what it was asked to take for the rename: a rename leaves every member of every
/// pair as live as it was, so no retitle needs it collected first.
#[tokio::test]
async fn a_rename_written_after_edits_to_pairs_leaves_their_steps_as_asked() {
    let schema = [
        "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE TABLE books (
            id INTEGER PRIMARY KEY,
            shelf_id INTEGER NOT NULL REFERENCES shelves(id) ON DELETE CASCADE,
            title TEXT,
            isbn TEXT UNIQUE)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("shelves", "shelves", "id").field("name"),
            Collection::minted("books", "books", "id")
                .owner("shelf_id", "shelves")
                .field("title")
                .field("isbn")
                .identity(&["isbn"]),
        ])
        .unwrap()
    };
    let (pairs, rows) = (24, 3);
    let mut hub = Vec::new();
    let mut peers = make(3, &schema, registry).await;
    for (p, tag) in [(0, "mine"), (1, "theirs")] {
        peers[p]
            .run(&format!("INSERT INTO shelves (name) VALUES ('{tag}')"))
            .await;
        peers[p]
            .run(&format!(
                "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i + 1 < {pairs})
                 INSERT INTO books (shelf_id, title, isbn)
                 SELECT (SELECT id FROM shelves), 'b' || i, 'i' || i FROM n"
            ))
            .await;
        peers[p].push(&mut hub).await;
        later();
    }
    peers[0].pull(&hub).await;
    later();
    for id in peers[0]
        .lines("SELECT CAST(id AS TEXT) FROM books ORDER BY id")
        .await
    {
        peers[0]
            .run(&format!(
                "UPDATE books SET title = 'r' || id WHERE id = {id}"
            ))
            .await;
    }
    peers[0]
        .run("UPDATE shelves SET name = 'renamed' WHERE name = 'mine'")
        .await;
    let p = &mut peers[0];
    let mut taken = Vec::new();
    loop {
        let seen = support::seen(&mut p.conn, &p.replica, &p.taken).await;
        p.writes.before(&mut p.conn, &p.replica, &seen).await;
        let step = p.replica.collect_step(&mut p.conn, rows).await.unwrap();
        p.writes.touched(&step.touched);
        if step.more {
            p.writes.after_step(&mut p.conn, &p.replica).await;
        } else {
            p.writes.after(&mut p.conn, &p.replica).await;
        }
        p.midway().await;
        taken.push((step.rows, step.abandoned));
        if !step.more {
            break;
        }
    }
    assert!(
        taken
            .iter()
            .all(|&(n, given_up)| n <= rows && given_up == 0),
        "rows taken and given up by each step of {rows}: {taken:?}"
    );
    peers[0].push(&mut hub).await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(
            &mut peers,
            "SELECT CAST(count(*) AS TEXT) FROM books WHERE title LIKE 'r%'"
        )
        .await,
        [pairs.to_string()]
    );
}

#[tokio::test]
async fn a_tag_completed_by_a_local_write_joins_its_twin_everywhere() {
    let schema = [
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, isbn TEXT UNIQUE)",
        "CREATE TABLE tags (
            book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
            tag TEXT NOT NULL,
            note TEXT,
            PRIMARY KEY (book_id, tag))",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field("title")
                .field("isbn")
                .identity(&["isbn"]),
            Collection::natural("tags", "tags", &["book_id", "tag"])
                .owner("book_id", "books")
                .field("tag")
                .field("note"),
        ])
        .unwrap()
    };
    let rows = "SELECT tag || ' ' || COALESCE(note, '-') FROM tags ORDER BY 1";
    for _ in 0..10 {
        let mut hub = Vec::new();
        let mut peers = make(3, &schema, registry).await;
        peers[1]
            .run("INSERT INTO books (id, title, isbn) VALUES (1, 'Y', 'i')")
            .await;
        peers[1]
            .run("INSERT INTO tags (book_id, tag) VALUES (1, 't')")
            .await;
        peers[1].push(&mut hub).await;
        let theirs = hub.len();
        peers[0]
            .run("INSERT INTO books (id, title, isbn) VALUES (1, 'X', 'i')")
            .await;
        peers[0]
            .run("INSERT INTO tags (book_id, tag) VALUES (1, 't')")
            .await;
        peers[0].push(&mut hub).await;
        // The second replica takes the other book, then that book's tag without its tag field.
        let books: Vec<Change> = hub[theirs..]
            .iter()
            .filter(|c| c.collection == "books")
            .cloned()
            .collect();
        let partial: Vec<Change> = hub[theirs..]
            .iter()
            .filter(|c| c.collection == "tags" && c.field != "tag")
            .cloned()
            .collect();
        peers[1].apply(&books).await;
        peers[1].apply(&partial).await;
        later();
        peers[1].run("UPDATE tags SET note = 'mine'").await;
        peers[1].push(&mut hub).await;
        peers[1].cursor = theirs;
        settle(&mut peers, &mut hub).await;
        assert_eq!(same_everywhere(&mut peers, rows).await, ["t mine"]);
    }
}

// What another device sends is data, and is weighed the same everywhere.

fn library() -> Registry {
    Registry::new(vec![
        Collection::minted("authors", "authors", "id").field("name"),
        Collection::minted("books", "books", "id")
            .field("title")
            .reference("author_id", "authors")
            .field("isbn")
            .identity(&["isbn"]),
        Collection::minted("notes", "notes", "id")
            .owner("book_id", "books")
            .field("body"),
    ])
    .unwrap()
}

const LIBRARY: &[&str] = &[
    "CREATE TABLE authors (id INTEGER PRIMARY KEY, name TEXT)",
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, author_id INTEGER,
                         isbn TEXT UNIQUE)",
    "CREATE TABLE notes (
        id INTEGER PRIMARY KEY,
        book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
        body TEXT)",
];

const LIBRARY_ROWS: &str = "
    SELECT 'author ' || a.name FROM authors a
    UNION ALL SELECT 'book ' || b.title || ' by ' || COALESCE(a.name, '-')
      FROM books b LEFT JOIN authors a ON a.id = b.author_id
    UNION ALL SELECT 'note ' || n.body || ' on ' || b.title
      FROM notes n JOIN books b ON b.id = n.book_id
    ORDER BY 1";

async fn library_peers(hub: &mut Vec<Change>) -> (Vec<Peer>, [Gid; 4]) {
    let mut peers = make(2, LIBRARY, library).await;
    peers[0]
        .run("INSERT INTO authors (id, name) VALUES (1, 'Eliot'), (2, 'Gaskell')")
        .await;
    peers[0]
        .run(
            "INSERT INTO books (id, title, author_id, isbn)
             VALUES (1, 'Middlemarch', 1, 'x'), (2, 'Cranford', 2, 'y')",
        )
        .await;
    peers[0]
        .run("INSERT INTO notes (id, book_id, body) VALUES (1, 1, 'slow')")
        .await;
    settle(&mut peers, hub).await;
    let ids = [
        peers[0].gid("authors", 1).await,
        peers[0].gid("books", 1).await,
        peers[0].gid("books", 2).await,
        peers[0].gid("notes", 1).await,
    ];
    (peers, ids)
}

#[tokio::test]
async fn changes_that_cross_collections_change_nothing_here() {
    let mut hub = Vec::new();
    let (mut peers, [author, book, other, _]) = library_peers(&mut hub).await;
    let before = peers[1].lines(LIBRARY_ROWS).await;
    let hostile = [
        // An alias under a collection the registry does not have, between two books.
        change("nonsense", book, ALIAS, Value::Ref(other), SOON),
        // An alias that names an author as the same as a book.
        change("books", book, ALIAS, Value::Ref(author), SOON),
        // Tombstones that are neither 0 nor 1.
        change("books", book, DELETED, Value::Int(5), SOON),
        change("books", other, DELETED, Value::Text("yes".into()), SOON),
    ];
    let mut alone = hub.clone();
    for change in &hostile {
        peers[1].apply(std::slice::from_ref(change)).await;
        alone.push(change.clone());
    }
    assert_eq!(
        peers[1].lines(LIBRARY_ROWS).await,
        [
            "author Eliot",
            "author Gaskell",
            "book Cranford by Gaskell",
            "book Middlemarch by Eliot",
            "note slow on Middlemarch",
        ]
    );
    // The same changes in the other order leave the other replica where this one is.
    let mut reversed: Vec<Change> = hostile.to_vec();
    reversed.reverse();
    peers[0].apply(&reversed).await;
    later();
    peers[1].run("UPDATE books SET title = title || '!'").await;
    hub.extend(hostile);
    settle(&mut peers, &mut hub).await;
    let rows = same_everywhere(&mut peers, LIBRARY_ROWS).await;
    assert_eq!(rows.len(), before.len());
}

#[tokio::test]
async fn a_clock_beyond_what_can_be_stored_is_ignored_everywhere() {
    let mut hub = Vec::new();
    let (mut peers, [_, book, _, _]) = library_peers(&mut hub).await;
    hub.push(Change {
        collection: "books".into(),
        gid: book,
        field: "title".into(),
        value: Value::Text("far".into()),
        clock: Hlc {
            wall_ms: u64::MAX,
            counter: u32::MAX,
            node: Gid([7; 16]),
        },
    });
    settle(&mut peers, &mut hub).await;
    peers[1]
        .run("UPDATE books SET title = 'mine' WHERE title = 'Middlemarch'")
        .await;
    settle(&mut peers, &mut hub).await;
    let rows = same_everywhere(&mut peers, LIBRARY_ROWS).await;
    assert!(
        rows.contains(&"book mine by Eliot".to_string()),
        "{rows:#?}"
    );
}

/// A change stamped with the last reading the text form holds is kept, but its clock is not
/// adopted: a replica that adopted it could issue no later reading the text form holds, and
/// would send readings others read back as other ones.
#[tokio::test]
async fn a_clock_at_the_last_reading_is_kept_and_leaves_room_to_tick() {
    let mut hub = Vec::new();
    let (mut peers, [_, book, _, _]) = library_peers(&mut hub).await;
    hub.push(Change {
        collection: "books".into(),
        gid: book,
        field: "title".into(),
        value: Value::Text("last".into()),
        clock: Hlc {
            wall_ms: 0xFFFF_FFFF_FFFF,
            counter: u32::MAX,
            node: Gid([7; 16]),
        },
    });
    settle(&mut peers, &mut hub).await;
    later();
    peers[1]
        .run("UPDATE books SET title = 'mine' WHERE isbn = 'y'")
        .await;
    let first = peers[1].push(&mut hub).await;
    later();
    peers[1]
        .run("UPDATE books SET title = 'mine again' WHERE isbn = 'y'")
        .await;
    let second = peers[1].push(&mut hub).await;
    let clocks: Vec<Hlc> = first.iter().chain(&second).map(|c| c.clock).collect();
    assert!(
        clocks
            .iter()
            .all(|c| c.encodable() && c.wall_ms < 0xFFFF_FFFF_FFFF)
    );
    assert!(clocks.windows(2).all(|w| w[0] < w[1]), "{clocks:?}");
    settle(&mut peers, &mut hub).await;
    let rows = same_everywhere(&mut peers, LIBRARY_ROWS).await;
    assert!(
        rows.contains(&"book last by Eliot".to_string()),
        "{rows:#?}"
    );
    assert!(
        rows.contains(&"book mine again by Gaskell".to_string()),
        "{rows:#?}"
    );
}

// What happens while the triggers are off.

#[tokio::test]
async fn rows_removed_and_added_while_suspended_are_deleted_and_made() {
    let schema = ["CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, isbn TEXT UNIQUE)"];
    let registry = || {
        Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field("title")
                .field("isbn")
                .identity(&["isbn"]),
        ])
        .unwrap()
    };
    let rows = "SELECT title || ' ' || COALESCE(isbn, '-') FROM books ORDER BY 1";
    for how in [Resume::Send, Resume::Baseline] {
        let mut hub = Vec::new();
        let mut peers = make(2, &schema, registry).await;
        peers[0]
            .run("INSERT INTO books (id, title, isbn) VALUES (1, 'one', 'x'), (2, 'two', 'y')")
            .await;
        settle(&mut peers, &mut hub).await;
        let two = peers[0].gid("books", 2).await;
        peers[0].suspend().await;
        peers[0].run("DELETE FROM books WHERE id = 2").await;
        peers[0]
            .run("INSERT INTO books (id, title, isbn) VALUES (3, 'three', 't')")
            .await;
        peers[0].resume(how).await;
        // A row made after resuming takes the freed local id, and is a new entity.
        peers[0]
            .run("INSERT INTO books (id, title, isbn) VALUES (2, 'new', 'n')")
            .await;
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, rows).await,
            ["new n", "one x", "three t"]
        );
        assert_ne!(peers[0].gid("books", 2).await, two);
    }
}

// Work that grows with what an apply touches, not with its square.

/// The work SQLite does on the replica that takes a book's delete, the book owning `notes`.
async fn work_to_delete_an_owner_of(notes: i64) -> u64 {
    let schema = [
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)",
        "CREATE TABLE notes (
            id INTEGER PRIMARY KEY,
            book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
            body TEXT)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("books", "books", "id").field("title"),
            Collection::minted("notes", "notes", "id")
                .owner("book_id", "books")
                .field("body"),
        ])
        .unwrap()
    };
    let mut hub = Vec::new();
    let mut peers = make(2, &schema, registry).await;
    for peer in peers.iter_mut() {
        peer.checking = false;
    }
    peers[0]
        .run("INSERT INTO books (id, title) VALUES (1, 'Middlemarch')")
        .await;
    peers[0]
        .run(&format!(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < {notes})
             INSERT INTO notes (book_id, body) SELECT 1, 'note ' || x FROM n"
        ))
        .await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(peers[1].int("SELECT count(*) FROM notes").await, notes);
    peers[0].run("DELETE FROM books").await;
    peers[0].push(&mut hub).await;
    let work = peers[1].count_work().await;
    peers[1].pull(&hub).await;
    let done = work.load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(peers[1].int("SELECT count(*) FROM notes").await, 0);
    for peer in peers.iter_mut() {
        peer.settled().await;
    }
    done
}

/// Removing the rows one by one against all the others once took minutes: work that grows with
/// the square of the rows grows sixteenfold when they grow fourfold.
#[tokio::test]
async fn deleting_an_owner_of_many_rows_takes_work_in_proportion() {
    let small = work_to_delete_an_owner_of(1_000).await;
    let large = work_to_delete_an_owner_of(4_000).await;
    assert!(large < small * 8, "{small} then {large}");
}

// A merge whose given-up row another table holds.

#[tokio::test]
async fn a_given_up_row_held_by_another_table_waits_and_its_edits_are_sent() {
    let schema = [
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, isbn TEXT UNIQUE)",
        "CREATE TABLE notes (
            id INTEGER PRIMARY KEY,
            book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
            body TEXT)",
        "CREATE TABLE pins (book_id INTEGER NOT NULL UNIQUE REFERENCES books(id))",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field("title")
                .field("isbn")
                .identity(&["isbn"])
                .local_dependent("pins", "book_id"),
            Collection::minted("notes", "notes", "id")
                .owner("book_id", "books")
                .field("body"),
        ])
        .unwrap()
    };
    let rows = "SELECT 'book ' || isbn FROM books
                UNION ALL SELECT 'note ' || n.body || ' on ' || b.isbn
                  FROM notes n JOIN books b ON b.id = n.book_id ORDER BY 1";
    let mut hub = Vec::new();
    let mut peers = make(3, &schema, registry).await;
    peers[0]
        .run("INSERT INTO books (title, isbn) VALUES ('one', 'x'), ('two', 'y')")
        .await;
    settle(&mut peers, &mut hub).await;
    // The second replica pins both books, so the one a merge gives up cannot be deleted there.
    peers[1].run("INSERT INTO pins SELECT id FROM books").await;
    later();
    peers[0]
        .run("UPDATE books SET isbn = 'w' WHERE title = 'one'")
        .await;
    peers[0].push(&mut hub).await;
    peers[2]
        .run("UPDATE books SET isbn = 'w' WHERE title = 'two'")
        .await;
    peers[2].push(&mut hub).await;
    let applied = peers[1].pull(&hub).await;
    let replica = peers[1].replica.clone();
    let inspection = replica.inspect(&mut peers[1].conn).await.unwrap();
    let (_, left) = inspection.leftover.first().expect("a row is left over");
    let left: i64 = left.trim_matches(|c| c == '[' || c == ']').parse().unwrap();
    assert!(
        applied
            .held
            .iter()
            .any(|h| h.key.as_deref() == Some(format!("[{left}]").as_str())),
        "{:#?}",
        applied.held
    );

    // Edited, or given a note, the row still stands for the entity it stood for, a member of the
    // group it joined: the edit is that entity's and the note names it, and both are sent.
    peers[1]
        .run(&format!(
            "UPDATE books SET title = 'kept?' WHERE id = {left}"
        ))
        .await;
    peers[1]
        .run(&format!(
            "INSERT INTO notes (book_id, body) VALUES ({left}, 'late')"
        ))
        .await;
    let sent = peers[1].push(&mut hub).await;
    assert!(
        sent.iter()
            .any(|c| c.field == "title" && c.value == Value::Text("kept?".into())),
        "{sent:#?}"
    );
    assert!(
        sent.iter()
            .any(|c| c.collection == "notes" && c.value == Value::Text("late".into())),
        "{sent:#?}"
    );

    // Let go, the merge completes and the note follows the row kept.
    peers[1]
        .run(&format!("DELETE FROM pins WHERE book_id = {left}"))
        .await;
    let applied = peers[1].apply(&[]).await;
    assert!(applied.held.is_empty(), "{:#?}", applied.held);
    assert_eq!(peers[1].int("SELECT count(*) FROM books").await, 1);
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, rows).await,
        ["book w", "note late on w"]
    );
    assert_eq!(
        same_everywhere(&mut peers, "SELECT title FROM books").await,
        ["kept?"]
    );
}

// Registries that change over time.

const RATED: &[&str] =
    &["CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, status TEXT, finished INTEGER)"];

/// Before `finished` was declared, or after it was retired: a registry that leaves out a field
/// the database knows is refused unless it retires it.
fn before() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("status"),
    ])
    .unwrap()
    .retire("books", "finished")
    .unwrap()
}

fn after() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("status")
            .field("finished"),
    ])
    .unwrap()
}

fn grouped() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("status")
            .field("finished")
            .together(&["status", "finished"]),
    ])
    .unwrap()
}

const RATED_ROWS: &str = "SELECT title || ' ' || COALESCE(status, '-') || ' '
                                 || COALESCE(finished, '-') FROM books ORDER BY 1";

async fn upgrade(peer: &mut Peer, registry: Registry) {
    peer.upgrade(registry).await;
}

#[tokio::test]
async fn a_field_reaches_rows_whenever_each_replica_learns_of_it() {
    let mut hub = Vec::new();
    let mut peers = make(3, RATED, before).await;
    peers[0]
        .run("INSERT INTO books (title, finished) VALUES ('one', 7)")
        .await;
    settle(&mut peers, &mut hub).await;
    // One replica upgrades and writes the field; another hears of it before it upgrades.
    upgrade(&mut peers[0], after()).await;
    later();
    peers[0]
        .run("INSERT INTO books (title, finished) VALUES ('two', 3)")
        .await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(peers[1].lines(RATED_ROWS).await, ["one - -", "two - -"]);
    upgrade(&mut peers[1], after()).await;
    settle(&mut peers, &mut hub).await;
    upgrade(&mut peers[2], after()).await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, RATED_ROWS).await,
        ["one - 7", "two - 3"]
    );
}

#[tokio::test]
async fn a_database_installed_before_fields_were_recorded_adopts_a_new_field() {
    let mut hub = Vec::new();
    let mut peers = make(2, RATED, after).await;
    upgrade(&mut peers[0], before()).await;
    peers[0]
        .run("INSERT INTO books (title, finished) VALUES ('one', 5)")
        .await;
    settle(&mut peers, &mut hub).await;
    peers[0]
        .run(
            "DELETE FROM fongo_meta WHERE key LIKE 'fields:%' OR key LIKE 'together:%'
                OR key LIKE 'plain:%' OR key LIKE 'files:%'",
        )
        .await;
    upgrade(&mut peers[0], after()).await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(same_everywhere(&mut peers, RATED_ROWS).await, ["one - 5"]);
}

#[tokio::test]
async fn a_field_that_joins_a_set_already_written_is_recorded_with_it() {
    let mut hub = Vec::new();
    let mut peers = make(2, RATED, before).await;
    peers[0]
        .run("INSERT INTO books (title, status, finished) VALUES ('one', 'done', 7)")
        .await;
    settle(&mut peers, &mut hub).await;
    upgrade(&mut peers[0], grouped()).await;
    settle(&mut peers, &mut hub).await;
    upgrade(&mut peers[1], grouped()).await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, RATED_ROWS).await,
        ["one done 7"]
    );
}

// A set redrawn by an upgrade is completed at a clock just past its latest write, with the
// values the replica's registers hold, so an edit made elsewhere and not yet pulled still wins.

const WIDE: &[&str] = &[
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, status TEXT,
                                             finished INTEGER, rating INTEGER)",
];

/// Before `rating` was declared, or after it was retired.
fn paired() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("status")
            .field("finished")
            .together(&["status", "finished"]),
    ])
    .unwrap()
    .retire("books", "rating")
    .unwrap()
}

fn widened() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("status")
            .field("finished")
            .field("rating")
            .together(&["status", "finished", "rating"]),
    ])
    .unwrap()
}

fn reordered() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("status")
            .field("finished")
            .together(&["finished", "status"]),
    ])
    .unwrap()
}

const WIDE_ROWS: &str = "SELECT title || ' ' || COALESCE(status, '-') || ' '
                                || COALESCE(finished, '-') || ' ' || COALESCE(rating, '-')
                           FROM books ORDER BY 1";

#[tokio::test]
async fn widening_a_set_keeps_an_edit_the_installer_has_not_pulled() {
    let mut hub = Vec::new();
    let mut peers = make(2, WIDE, paired).await;
    peers[0]
        .run("INSERT INTO books (title, status, finished, rating) VALUES ('one', 'reading', 1, 4)")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[1]
        .run("UPDATE books SET status = 'done', finished = 2")
        .await;
    peers[1].push(&mut hub).await;
    later();
    upgrade(&mut peers[0], widened()).await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(peers[1].lines(WIDE_ROWS).await, ["one done 2 -"]);
    upgrade(&mut peers[1], widened()).await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, WIDE_ROWS).await,
        ["one done 2 4"]
    );
}

#[tokio::test]
async fn replicas_that_widen_a_set_apart_agree_and_keep_an_older_replicas_edit() {
    let mut hub = Vec::new();
    let mut peers = make(3, WIDE, paired).await;
    peers[0]
        .run("INSERT INTO books (title, status, finished) VALUES ('one', 'reading', 1)")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[2]
        .run("UPDATE books SET status = 'done', finished = 2")
        .await;
    peers[2].push(&mut hub).await;
    later();
    peers[0].run("UPDATE books SET rating = 4").await;
    upgrade(&mut peers[0], widened()).await;
    peers[0].push(&mut hub).await;
    later();
    peers[1].run("UPDATE books SET rating = 5").await;
    upgrade(&mut peers[1], widened()).await;
    peers[1].push(&mut hub).await;
    settle(&mut peers, &mut hub).await;
    upgrade(&mut peers[2], widened()).await;
    settle(&mut peers, &mut hub).await;
    let rows = same_everywhere(&mut peers, WIDE_ROWS).await;
    assert!(
        rows == ["one done 2 4"] || rows == ["one done 2 5"],
        "{rows:?}"
    );
}

#[tokio::test]
async fn grouping_fields_written_apart_keeps_an_edit_the_installer_has_not_pulled() {
    let mut hub = Vec::new();
    let mut peers = make(2, RATED, after).await;
    peers[0]
        .run("INSERT INTO books (title, status, finished) VALUES ('one', 'reading', 1)")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[0].run("UPDATE books SET status = 'started'").await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[1].run("UPDATE books SET finished = 2").await;
    peers[1].push(&mut hub).await;
    later();
    upgrade(&mut peers[0], grouped()).await;
    settle(&mut peers, &mut hub).await;
    upgrade(&mut peers[1], grouped()).await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, RATED_ROWS).await,
        ["one started 2"]
    );
}

#[tokio::test]
async fn redrawing_sets_leaves_a_partly_arrived_write_alone() {
    let mut hub = Vec::new();
    let mut peers = make(2, RATED, grouped).await;
    peers[0]
        .run("INSERT INTO books (title) VALUES ('one')")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[0]
        .run("UPDATE books SET status = 'done', finished = 2")
        .await;
    let sent = peers[0].push(&mut hub).await;
    let half: Vec<Change> = sent.into_iter().filter(|c| c.field == "finished").collect();
    peers[1].apply(&half).await;
    upgrade(&mut peers[1], reordered()).await;
    let sent = peers[1].push(&mut hub).await;
    assert!(
        sent.iter()
            .all(|c| c.field != "status" && c.field != "finished"),
        "{sent:#?}"
    );
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, RATED_ROWS).await,
        ["one done 2"]
    );
}

/// A set written in another order is the same set: an upgrade that only reorders it sends
/// nothing, even where a write that has partly arrived leaves the set's fields at two clocks over
/// an older write that holds a value for the part still on its way.
#[tokio::test]
async fn a_reorder_leaves_a_partly_arrived_write_over_an_older_one_alone() {
    let mut hub = Vec::new();
    let mut peers = make(2, WIDE, paired).await;
    peers[0]
        .run("INSERT INTO books (title, status, finished) VALUES ('one', 'reading', 1)")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[0]
        .run("UPDATE books SET status = 'done', finished = 2")
        .await;
    let sent = peers[0].push(&mut hub).await;
    let half: Vec<Change> = sent.into_iter().filter(|c| c.field == "finished").collect();
    peers[1].apply(&half).await;
    upgrade(&mut peers[1], reordered()).await;
    let sent = peers[1].push(&mut hub).await;
    assert_eq!(sent, []);
    upgrade(&mut peers[0], reordered()).await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, WIDE_ROWS).await,
        ["one done 2 -"]
    );
}

#[tokio::test]
async fn a_redraw_sends_what_the_merge_holds_not_what_a_held_row_holds() {
    let mut hub = Vec::new();
    let mut peers = make(2, WIDE, paired).await;
    peers[0]
        .run("INSERT INTO books (title, status, finished) VALUES ('one', 'reading', 1)")
        .await;
    settle(&mut peers, &mut hub).await;
    peers[1]
        .run(
            "CREATE TRIGGER refuse AFTER UPDATE OF status ON books WHEN NEW.status = 'lost'
             BEGIN SELECT json('{'); END",
        )
        .await;
    later();
    peers[0]
        .run("UPDATE books SET status = 'lost', finished = 9")
        .await;
    peers[0].push(&mut hub).await;
    let applied = peers[1].pull(&hub).await;
    assert_eq!(applied.waiting, 1, "{:#?}", applied.held);
    peers[1].run("UPDATE books SET rating = 3").await;
    later();
    upgrade(&mut peers[1], widened()).await;
    let sent = peers[1].push(&mut hub).await;
    assert!(
        sent.iter()
            .all(|c| c.value != Value::Text("reading".into())),
        "{sent:#?}"
    );
    peers[0].pull(&hub).await;
    assert_eq!(peers[0].lines(WIDE_ROWS).await, ["one lost 9 -"]);
    upgrade(&mut peers[0], widened()).await;
    peers[1].run("DROP TRIGGER refuse").await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, WIDE_ROWS).await,
        ["one lost 9 3"]
    );
}

#[tokio::test]
async fn an_edit_not_yet_collected_when_a_set_is_widened_is_sent_after_as_an_edit() {
    let mut hub = Vec::new();
    let mut peers = make(2, WIDE, paired).await;
    peers[0]
        .run("INSERT INTO books (title, status, finished) VALUES ('one', 'reading', 1)")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[1]
        .run("UPDATE books SET status = 'done', finished = 2")
        .await;
    peers[1].push(&mut hub).await;
    later();
    peers[0]
        .run("UPDATE books SET status = 'dropped', finished = NULL, rating = 4")
        .await;
    upgrade(&mut peers[0], widened()).await;
    let sent = peers[0].push(&mut hub).await;
    let status: Vec<(&Value, Hlc)> = sent
        .iter()
        .filter(|c| c.field == "status")
        .map(|c| (&c.value, c.clock))
        .collect();
    assert_eq!(status.len(), 2, "{sent:#?}");
    assert_eq!(*status[0].0, Value::Text("reading".into()));
    assert_eq!(*status[1].0, Value::Text("dropped".into()));
    assert!(status[0].1 < status[1].1);
    settle(&mut peers, &mut hub).await;
    upgrade(&mut peers[1], widened()).await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, WIDE_ROWS).await,
        ["one dropped - 4"]
    );
}

#[tokio::test]
async fn a_completion_may_share_a_clock_with_another_row_written_in_its_millisecond() {
    let mut hub = Vec::new();
    let mut peers = make(2, WIDE, paired).await;
    peers[0]
        .run("INSERT INTO books (title) VALUES ('one'), ('two')")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[0]
        .run("UPDATE books SET status = 'reading', finished = 1, rating = 4")
        .await;
    let written = peers[0].push(&mut hub).await;
    later();
    peers[1]
        .run("UPDATE books SET status = 'done', finished = 2 WHERE title = 'two'")
        .await;
    peers[1].push(&mut hub).await;
    upgrade(&mut peers[0], widened()).await;
    let completed = peers[0].push(&mut hub).await;
    // Both rows were written in one millisecond, at successive clocks of one node: the first
    // row's set is completed at the second's clock.
    let clocks: BTreeSet<Hlc> = written.iter().map(|c| c.clock).collect();
    assert_eq!(clocks.len(), 2, "{written:#?}");
    assert!(
        completed.iter().any(|c| clocks.contains(&c.clock)),
        "{completed:#?}"
    );
    later();
    peers[0]
        .run("UPDATE books SET title = 'one!' WHERE title = 'one'")
        .await;
    let edited = peers[0].push(&mut hub).await;
    assert!(
        edited
            .iter()
            .all(|e| completed.iter().all(|c| c.clock < e.clock))
    );
    settle(&mut peers, &mut hub).await;
    upgrade(&mut peers[1], widened()).await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, WIDE_ROWS).await,
        ["one! reading 1 4", "two done 2 4"]
    );
}

#[tokio::test]
async fn widening_after_a_downgrade_keeps_an_edit_the_installer_has_not_pulled() {
    let mut hub = Vec::new();
    let mut peers = make(2, WIDE, paired).await;
    peers[0]
        .run("INSERT INTO books (title, status, finished, rating) VALUES ('one', 'reading', 1, 4)")
        .await;
    settle(&mut peers, &mut hub).await;
    upgrade(&mut peers[0], widened()).await;
    upgrade(&mut peers[1], widened()).await;
    settle(&mut peers, &mut hub).await;
    upgrade(&mut peers[0], paired()).await;
    later();
    peers[0]
        .run("UPDATE books SET status = 'done', finished = 2")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[1]
        .run("UPDATE books SET status = 'paused', finished = NULL, rating = 5")
        .await;
    peers[1].push(&mut hub).await;
    upgrade(&mut peers[0], widened()).await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, WIDE_ROWS).await,
        ["one paused - 5"]
    );
}

fn plain_rating() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("status")
            .field("finished")
            .field("rating")
            .together(&["status", "finished"]),
    ])
    .unwrap()
}

/// A field that leaves a set shows its own latest write that the merge still holds: a row that
/// showed it NULL under the wider set, because a later write to the set did not carry it, takes
/// its value back on install, and nothing is sent.
#[tokio::test]
async fn a_field_that_leaves_a_set_shows_its_own_value_again() {
    let mut hub = Vec::new();
    let mut peers = make(2, WIDE, plain_rating).await;
    peers[0]
        .run("INSERT INTO books (title, status, finished, rating) VALUES ('one', 'reading', 1, 4)")
        .await;
    settle(&mut peers, &mut hub).await;
    upgrade(&mut peers[0], widened()).await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[1]
        .run("UPDATE books SET status = 'done', finished = 2")
        .await;
    peers[1].push(&mut hub).await;
    peers[0].pull(&hub).await;
    assert_eq!(peers[0].lines(WIDE_ROWS).await, ["one done 2 -"]);
    upgrade(&mut peers[0], plain_rating()).await;
    assert_eq!(peers[0].lines(WIDE_ROWS).await, ["one done 2 4"]);
    assert_eq!(peers[0].push(&mut hub).await, []);
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, WIDE_ROWS).await,
        ["one done 2 4"]
    );
}

const WIDER: &[&str] = &[
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, status TEXT,
                                              finished INTEGER, rating INTEGER, note TEXT)",
];

fn wider() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("status")
            .field("finished")
            .field("rating")
            .field("note")
            .together(&["status", "finished", "rating", "note"]),
    ])
    .unwrap()
}

fn noted() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("status")
            .field("finished")
            .field("rating")
            .field("note")
            .together(&["status", "finished"])
            .together(&["rating", "note"]),
    ])
    .unwrap()
}

const WIDER_ROWS: &str = "SELECT title || ' ' || COALESCE(status, '-') || ' '
                                 || COALESCE(finished, '-') || ' ' || COALESCE(rating, '-')
                                 || ' ' || COALESCE(note, '-')
                            FROM books ORDER BY 1";

#[tokio::test]
async fn a_second_redraw_keeps_an_edit_the_installer_has_not_pulled() {
    let mut hub = Vec::new();
    let mut peers = make(2, WIDER, paired).await;
    peers[0]
        .run(
            "INSERT INTO books (title, status, finished, rating, note)
             VALUES ('one', 'reading', 1, 4, 'n')",
        )
        .await;
    settle(&mut peers, &mut hub).await;
    upgrade(&mut peers[0], widened()).await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[1]
        .run("UPDATE books SET status = 'done', finished = 2")
        .await;
    peers[1].push(&mut hub).await;
    later();
    upgrade(&mut peers[0], wider()).await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(peers[0].lines(WIDER_ROWS).await, ["one done 2 - -"]);
    upgrade(&mut peers[1], wider()).await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, WIDER_ROWS).await,
        ["one done 2 4 n"]
    );
}

#[tokio::test]
async fn a_set_made_only_of_new_fields_is_adopted_from_the_rows() {
    let mut hub = Vec::new();
    let mut peers = make(2, WIDER, paired).await;
    peers[0]
        .run("INSERT INTO books (title, status) VALUES ('one', 'reading'), ('two', NULL)")
        .await;
    settle(&mut peers, &mut hub).await;
    peers[0]
        .run("UPDATE books SET rating = 4, note = 'n' WHERE title = 'one'")
        .await;
    upgrade(&mut peers[0], noted()).await;
    settle(&mut peers, &mut hub).await;
    upgrade(&mut peers[1], noted()).await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, WIDER_ROWS).await,
        ["one reading - 4 n", "two - - - -"]
    );
}

#[tokio::test]
async fn a_stepped_install_widens_a_set_without_beating_an_edit_it_has_not_pulled() {
    let mut hub = Vec::new();
    let mut peers = make(2, WIDE, paired).await;
    peers[0]
        .run(
            "INSERT INTO books (title, status, finished, rating)
             VALUES ('one', 'reading', 1, 4), ('two', 'reading', 1, 5), ('three', NULL, NULL, 6)",
        )
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[1]
        .run("UPDATE books SET status = 'done', finished = 2 WHERE title = 'one'")
        .await;
    peers[1].push(&mut hub).await;
    later();
    peers[0]
        .run("UPDATE books SET title = title || '!' WHERE title <> 'one'")
        .await;
    later();
    peers[0]
        .run("UPDATE books SET status = 'done', finished = 3 WHERE title = 'two!'")
        .await;
    peers[0].upgrade_in_steps(widened(), 1).await;
    settle(&mut peers, &mut hub).await;
    upgrade(&mut peers[1], widened()).await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, WIDE_ROWS).await,
        ["one done 2 4", "three! - - 6", "two! done 3 5"]
    );
}

#[tokio::test]
async fn a_set_widened_on_resuming_keeps_an_edit_the_installer_has_not_pulled() {
    for how in [Resume::Send, Resume::Baseline] {
        let mut hub = Vec::new();
        let mut peers = make(2, WIDE, paired).await;
        peers[0]
            .run(
                "INSERT INTO books (title, status, finished)
                 VALUES ('one', 'reading', 1), ('two', 'reading', 1)",
            )
            .await;
        settle(&mut peers, &mut hub).await;
        later();
        peers[1]
            .run("UPDATE books SET status = 'done', finished = 2 WHERE title = 'one'")
            .await;
        peers[1].push(&mut hub).await;
        later();
        peers[0].suspend().await;
        peers[0]
            .run("UPDATE books SET status = 'dropped', finished = NULL WHERE title = 'two'")
            .await;
        peers[0].run("UPDATE books SET rating = 4").await;
        peers[0].replica = fongo_sync_sqlite::Replica::new(widened());
        peers[0].resume(how).await;
        settle(&mut peers, &mut hub).await;
        upgrade(&mut peers[1], widened()).await;
        settle(&mut peers, &mut hub).await;
        if how == Resume::Send {
            assert_eq!(
                same_everywhere(&mut peers, WIDE_ROWS).await,
                ["one done 2 4", "two dropped - 4"]
            );
            continue;
        }
        // The baseline stays in the row it was written to, and only there.
        for (peer, two) in peers.iter_mut().zip(["two dropped - 4", "two reading 1 4"]) {
            peer.settled().await;
            assert_eq!(peer.lines(WIDE_ROWS).await, ["one done 2 4", two]);
        }
    }
}

const SHARED: &[&str] = &["CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT,
                                               isbn TEXT UNIQUE, status TEXT, finished INTEGER,
                                               rating INTEGER)"];

fn shared(set: &[&str]) -> Registry {
    let mut books = Collection::minted("books", "books", "id")
        .field("title")
        .field("isbn")
        .field("status")
        .field("finished");
    if set.contains(&"rating") {
        books = books.field("rating");
    }
    Registry::new(vec![books.together(set).identity(&["isbn"])]).unwrap()
}

#[tokio::test]
async fn a_merged_group_widens_its_set_without_beating_an_edit_the_installer_has_not_pulled() {
    let (old, new) = (
        || shared(&["status", "finished"]),
        || shared(&["status", "finished", "rating"]),
    );
    let mut hub = Vec::new();
    let mut peers = make(2, SHARED, old).await;
    peers[0]
        .run("INSERT INTO books (title, isbn, status, finished) VALUES ('one', 'i', 'reading', 1)")
        .await;
    peers[0].push(&mut hub).await;
    later();
    peers[1]
        .run("INSERT INTO books (title, isbn, status, finished) VALUES ('uno', 'i', 'started', 3)")
        .await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(peers[0].int("SELECT count(*) FROM books").await, 1);
    later();
    peers[1]
        .run("UPDATE books SET status = 'done', finished = 2")
        .await;
    peers[1].push(&mut hub).await;
    later();
    peers[0].run("UPDATE books SET rating = 4").await;
    upgrade(&mut peers[0], new()).await;
    settle(&mut peers, &mut hub).await;
    upgrade(&mut peers[1], new()).await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, WIDE_ROWS).await,
        ["uno done 2 4"]
    );
}

/// Accepted, and stated with `Collection::together`: where a replica still on the old registry
/// wrote the set after the redraw's clock, the field the set gained reads NULL until that replica
/// upgrades; a write to the set meanwhile records that NULL, and the value adopted is gone.
#[tokio::test]
async fn a_value_a_set_gains_is_lost_to_an_edit_made_before_every_replica_upgrades() {
    let mut hub = Vec::new();
    let mut peers = make(2, WIDE, paired).await;
    peers[0]
        .run("INSERT INTO books (title, status, finished, rating) VALUES ('one', 'reading', 1, 4)")
        .await;
    settle(&mut peers, &mut hub).await;
    upgrade(&mut peers[0], widened()).await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[1]
        .run("UPDATE books SET status = 'done', finished = 2")
        .await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(peers[0].lines(WIDE_ROWS).await, ["one done 2 -"]);
    later();
    peers[0].run("UPDATE books SET finished = 3").await;
    settle(&mut peers, &mut hub).await;
    upgrade(&mut peers[1], widened()).await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, WIDE_ROWS).await,
        ["one done 3 -"]
    );
}

/// Applies all of `hub` to every peer, its own changes among them, and requires that none
/// reports a node another database writes as.
async fn none_shared(peers: &mut [Peer], hub: &[Change]) {
    for (i, peer) in peers.iter_mut().enumerate() {
        let applied = peer.apply(hub).await;
        assert!(applied.shared.is_empty(), "peer {i}: {:?}", applied.shared);
    }
}

async fn node_of(peer: &mut Peer) -> Gid {
    let inspection = peer.replica.inspect(&mut peer.conn).await.unwrap();
    inspection.node.unwrap()
}

/// A completion's clock is one this node may never have ticked to, or may have given another
/// row in the same millisecond, or is the first reading of wall 1: it is still one this
/// database issued, so neither it nor another database takes it for a copy's.
#[tokio::test]
async fn a_completion_applied_again_anywhere_reports_no_shared_node() {
    let mut hub = Vec::new();
    let mut found = Peer::bare(WIDE, paired()).await;
    found
        .run(
            "INSERT INTO books (title, status, finished, rating) VALUES ('found', 'reading', 1, 5)",
        )
        .await;
    found.install().await;
    let mut peers = vec![found, Peer::new(WIDE, paired()).await];
    peers[0]
        .run("INSERT INTO books (title, status) VALUES ('one', 'reading'), ('two', 'reading')")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[1]
        .run("UPDATE books SET status = 'done', finished = 2 WHERE title <> 'found'")
        .await;
    settle(&mut peers, &mut hub).await;
    // The latest write peer 0 knows of is peer 1's, so its completions lie past its own clock.
    let theirs = hub.last().unwrap().clock;
    peers[0]
        .run("UPDATE books SET rating = 4 WHERE title <> 'found'")
        .await;
    upgrade(&mut peers[0], widened()).await;
    let sent = peers[0].push(&mut hub).await;
    let mine = node_of(&mut peers[0]).await;
    let clocks: BTreeSet<Hlc> = sent.iter().map(|c| c.clock).collect();
    assert!(clocks.iter().all(|c| c.node == mine), "{sent:#?}");
    assert!(clocks.iter().any(|c| c.wall_ms == 1), "{sent:#?}");
    assert!(
        clocks
            .iter()
            .any(|c| c.wall_ms == theirs.wall_ms && c.counter > theirs.counter),
        "{sent:#?}"
    );
    none_shared(&mut peers, &hub).await;
    upgrade(&mut peers[1], widened()).await;
    settle(&mut peers, &mut hub).await;
    none_shared(&mut peers, &hub).await;
    assert_eq!(
        same_everywhere(&mut peers, WIDE_ROWS).await,
        ["found reading 1 5", "one done 2 4", "two done 2 4"]
    );
}

const LAST_MS: u64 = 0xFFFF_FFFF_FFFF;

/// One book per clock, each made with its set written by another node at that clock, applied to
/// a fresh replica one at a time in order; the replica then widens the set. Returns the clock it
/// completed each book's set at, `None` where it sent nothing, and its rows.
async fn completed_at(at: &[(u64, u32)]) -> (Vec<Option<Hlc>>, Vec<String>) {
    let other = Gid([9; 16]);
    let mut peer = Peer::new(WIDE, paired()).await;
    let mut hub = Vec::new();
    let mut books = Vec::new();
    for (i, &(wall_ms, counter)) in at.iter().enumerate() {
        let gid = Gid([i as u8 + 1; 16]);
        let clock = Hlc {
            wall_ms,
            counter,
            node: other,
        };
        let made: Vec<Change> = [
            (DELETED, Value::Int(0)),
            ("title", Value::Text(format!("b{i}"))),
            ("status", Value::Text("done".into())),
            ("finished", Value::Int(i as i64)),
        ]
        .into_iter()
        .map(|(field, value)| Change {
            collection: "books".into(),
            gid,
            field: field.into(),
            value,
            clock,
        })
        .collect();
        hub.extend(made.iter().cloned());
        peer.apply(&made).await;
        books.push(gid);
    }
    peer.run("UPDATE books SET rating = 4").await;
    upgrade(&mut peer, widened()).await;
    // What a set left as it was holds of the field it gained is never sent.
    peer.checking = !at.iter().any(|&(wall_ms, _)| wall_ms == LAST_MS);
    let sent = peer.push(&mut hub).await;
    peer.checking = true;
    let mine = node_of(&mut peer).await;
    let clocks = books
        .iter()
        .map(|g| {
            let of: BTreeSet<Hlc> = sent
                .iter()
                .filter(|c| c.gid == *g)
                .map(|c| c.clock)
                .collect();
            assert!(
                of.len() <= 1 && of.iter().all(|c| c.node == mine),
                "{sent:#?}"
            );
            of.into_iter().next()
        })
        .collect();
    let mut peers = vec![peer, Peer::new(WIDE, widened()).await];
    none_shared(&mut peers, &hub).await;
    peers[0].settled().await;
    let rows = peers[0].lines(WIDE_ROWS).await;
    (clocks, rows)
}

#[tokio::test]
async fn a_completion_past_the_last_counter_of_a_millisecond_takes_the_next_millisecond() {
    let (clocks, rows) = completed_at(&[(SOON, u32::MAX)]).await;
    let at = clocks[0].unwrap();
    assert_eq!((at.wall_ms, at.counter), (SOON + 1, 0));
    assert_eq!(rows, ["b0 done 0 4"]);
}

/// Past a set written at wall 0, where counters number adoptions, a completion takes the first
/// reading of wall 1, so a counter from elsewhere never moves this node's own numbering.
#[tokio::test]
async fn a_completion_of_a_set_written_at_wall_zero_takes_the_first_reading_of_wall_one() {
    for at in [
        &[(0, 5), (0, 3)][..],
        &[(0, u32::MAX - 1), (0, 7), (0, u32::MAX)][..],
    ] {
        let (clocks, rows) = completed_at(at).await;
        let at: Vec<(u64, u32)> = clocks
            .iter()
            .map(|c| c.map(|c| (c.wall_ms, c.counter)).unwrap())
            .collect();
        assert!(at.iter().all(|&c| c == (1, 0)), "{at:?}");
        assert_eq!(rows.len(), at.len());
        assert!(rows.iter().all(|r| r.ends_with(" 4")), "{rows:?}");
    }
}

/// A set last written in the last millisecond the text form holds cannot be recorded again at a
/// later clock: it is left as that write left it, and the field it gained reads NULL. Only a
/// device writing against the application's intent stamps such a clock, and no later write can
/// change the set either.
#[tokio::test]
async fn a_set_written_in_the_last_millisecond_is_not_completed() {
    let (clocks, rows) = completed_at(&[(LAST_MS, 3), (SOON, 0)]).await;
    assert_eq!(clocks[0], None);
    assert!(clocks[1].is_some());
    assert_eq!(rows, ["b0 done 0 -", "b1 done 1 4"]);
}

#[tokio::test]
async fn a_database_without_a_record_of_its_sets_widens_them_as_any_other() {
    let mut hub = Vec::new();
    let mut peers = make(2, WIDE, paired).await;
    peers[0]
        .run("INSERT INTO books (title, status, finished) VALUES ('one', 'reading', 1)")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[1]
        .run("UPDATE books SET status = 'done', finished = 2")
        .await;
    peers[1].push(&mut hub).await;
    let forget = "DELETE FROM fongo_meta WHERE key = 'together:books'";
    peers[0].run(forget).await;
    upgrade(&mut peers[0], paired()).await;
    assert_eq!(peers[0].push(&mut hub).await, []);
    peers[0].run(forget).await;
    peers[0].run("UPDATE books SET rating = 4").await;
    upgrade(&mut peers[0], widened()).await;
    settle(&mut peers, &mut hub).await;
    upgrade(&mut peers[1], widened()).await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, WIDE_ROWS).await,
        ["one done 2 4"]
    );
}

const FOUND: &[&str] = &[
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, status TEXT,
                                             finished INTEGER, rating INTEGER, extra TEXT)",
];

/// `paired`, `widened`, or `widened` with a plain field more.
fn found(version: u8) -> Registry {
    let books = Collection::minted("books", "books", "id")
        .field("title")
        .field("status")
        .field("finished");
    let (books, retired): (_, &[&str]) = match version {
        0 => (
            books.together(&["status", "finished"]),
            &["rating", "extra"],
        ),
        1 => (
            books
                .field("rating")
                .together(&["status", "finished", "rating"]),
            &["extra"],
        ),
        _ => (
            books
                .field("rating")
                .field("extra")
                .together(&["status", "finished", "rating"]),
            &[],
        ),
    };
    let mut registry = Registry::new(vec![books]).unwrap();
    for field in retired {
        registry = registry.retire("books", field).unwrap();
    }
    registry
}

/// Requires that no two of `sent` give one register one clock.
fn one_clock_per_write(sent: &[Change]) {
    for (i, a) in sent.iter().enumerate() {
        for b in &sent[..i] {
            assert!(
                !(a.gid == b.gid && a.field == b.field && a.clock == b.clock),
                "{a:?}\n{b:?}"
            );
        }
    }
}

/// A found row's set is written at wall 0; a change from elsewhere at wall 0 with a counter near
/// the last becomes the set's latest write. Completing the set past it must not spend this
/// node's adoption sequence, or every later adoption would take one clock, and a field adopted
/// twice with two values would carry two values at one clock.
#[tokio::test]
async fn a_foreign_adoption_counter_never_makes_a_clock_reused() {
    let mut a = Peer::bare(FOUND, found(0)).await;
    a.run(
        "INSERT INTO books (title, status, finished, rating, extra)
         VALUES ('one', 'r', 1, 4, 'e1'), ('two', 'r', 2, 5, 'e2')",
    )
    .await;
    a.install().await;
    let mut peers = vec![a, Peer::new(FOUND, found(0)).await];
    let mut hub = Vec::new();
    settle(&mut peers, &mut hub).await;
    let gid = peers[0].gid("books", 1).await;
    hub.push(Change {
        collection: "books".into(),
        gid,
        field: "status".into(),
        value: Value::Text("f".into()),
        clock: Hlc {
            wall_ms: 0,
            counter: u32::MAX - 1,
            node: Gid([7; 16]),
        },
    });
    settle(&mut peers, &mut hub).await;
    let mut sent = Vec::new();
    for version in [1, 2, 1, 2] {
        if version == 1 {
            peers[0].run("UPDATE books SET extra = extra || '+'").await;
        }
        upgrade(&mut peers[0], found(version)).await;
        sent.extend(peers[0].push(&mut hub).await);
    }
    let mine = node_of(&mut peers[0]).await;
    assert!(sent.iter().all(|c| c.clock.node == mine), "{sent:#?}");
    assert!(
        sent.iter()
            .all(|c| c.clock.wall_ms != 0 || c.clock.counter < 100),
        "{sent:#?}"
    );
    one_clock_per_write(&sent);
    none_shared(&mut peers, &hub).await;
    upgrade(&mut peers[1], found(2)).await;
    settle(&mut peers, &mut hub).await;
    none_shared(&mut peers, &hub).await;
    assert_eq!(
        same_everywhere(
            &mut peers,
            "SELECT title || ' ' || status || ' ' || rating || ' ' || extra FROM books ORDER BY 1"
        )
        .await,
        ["one f 4 e1++", "two r 5 e2++"]
    );
}

/// Widening, narrowing and widening again over a set whose latest write is a change from
/// elsewhere at wall 0 with a counter near the last, with the fields it gains written while not
/// declared, so each widening adopts them anew:
/// every clock this node gives one register is its own, and no replica takes it for another
/// database's.
#[tokio::test]
async fn widening_again_over_a_foreign_adoption_counter_reuses_no_clock() {
    let mut a = Peer::bare(FOUND, found(0)).await;
    a.run(
        "INSERT INTO books (title, status, finished, rating, extra) VALUES ('one', 'r', 1, 4, 'e')",
    )
    .await;
    a.install().await;
    let mut peers = vec![a, Peer::new(FOUND, found(0)).await];
    let mut hub = Vec::new();
    settle(&mut peers, &mut hub).await;
    let gid = peers[0].gid("books", 1).await;
    for (field, value) in [
        ("status", Value::Text("f".into())),
        ("finished", Value::Int(9)),
    ] {
        hub.push(Change {
            collection: "books".into(),
            gid,
            field: field.into(),
            value,
            clock: Hlc {
                wall_ms: 0,
                counter: u32::MAX - 1,
                node: Gid([7; 16]),
            },
        });
    }
    settle(&mut peers, &mut hub).await;
    let mut sent = Vec::new();
    for n in 0..5 {
        let version = if n % 2 == 0 { 2 } else { 0 };
        if version == 2 && n > 0 {
            peers[0]
                .run(&format!("UPDATE books SET rating = {n}, extra = 'e{n}'"))
                .await;
        }
        upgrade(&mut peers[0], found(version)).await;
        sent.extend(peers[0].push(&mut hub).await);
    }
    one_clock_per_write(&sent);
    none_shared(&mut peers, &hub).await;
    upgrade(&mut peers[1], found(2)).await;
    settle(&mut peers, &mut hub).await;
    none_shared(&mut peers, &hub).await;
    same_everywhere(&mut peers, WIDE_ROWS).await;
}

const APART: &[&str] =
    &["CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, status TEXT, note TEXT)"];

fn apart(grouped: bool) -> Registry {
    let books = Collection::minted("books", "books", "id")
        .field("title")
        .field("status")
        .field("note");
    let books = if grouped {
        books.together(&["status", "note"])
    } else {
        books
    };
    Registry::new(vec![books]).unwrap()
}

/// Grouping fields written apart records the set again just past its latest write, which can be
/// later than an edit made elsewhere to another of its fields and not yet received. That edit
/// is lost for good: the merge no longer holds it, so narrowing the set again does not bring it
/// back.
#[tokio::test]
async fn an_older_edit_beaten_by_grouping_fields_stays_lost_after_narrowing() {
    let rows = "SELECT title || ' ' || status || ' ' || note FROM books";
    let mut hub = Vec::new();
    let mut peers = make(2, APART, || apart(false)).await;
    peers[0]
        .run("INSERT INTO books (title, status, note) VALUES ('one', 's0', 'n0')")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[1].run("UPDATE books SET status = 's1'").await;
    peers[1].push(&mut hub).await;
    later();
    peers[0].run("UPDATE books SET note = 'n1'").await;
    upgrade(&mut peers[0], apart(true)).await;
    settle(&mut peers, &mut hub).await;
    upgrade(&mut peers[1], apart(true)).await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(same_everywhere(&mut peers, rows).await, ["one s0 n1"]);
    for peer in peers.iter_mut() {
        upgrade(peer, apart(false)).await;
    }
    settle(&mut peers, &mut hub).await;
    assert_eq!(same_everywhere(&mut peers, rows).await, ["one s0 n1"]);
}

const NOTED: &[&str] = &[
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, status TEXT,
                                              note TEXT, rating INTEGER)",
];

fn noting(widened: bool) -> Registry {
    let books = Collection::minted("books", "books", "id")
        .field("title")
        .field("status")
        .field_reporting_conflicts("note");
    let books = if widened {
        books
            .field("rating")
            .together(&["status", "note", "rating"])
    } else {
        books.together(&["status", "note"])
    };
    Registry::new(vec![books]).unwrap()
}

/// A set recorded again by an upgrade carries the value an edit elsewhere replaced. The edit
/// wins, and the record is reported as a conflict whose remote value is the base, so a three-way
/// merge gives the local value back. A write that does change the field is reported too.
#[tokio::test]
async fn a_completion_is_reported_with_the_base_and_the_edit_kept() {
    let rows = "SELECT title || ' ' || COALESCE(status, '-') || ' ' || COALESCE(note, '-') || ' '
                       || COALESCE(rating, '-') FROM books";
    let mut hub = Vec::new();
    let mut peers = make(2, NOTED, || noting(false)).await;
    peers[0]
        .run("INSERT INTO books (title, status, note) VALUES ('one', 'reading', 'n0')")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[1].run("UPDATE books SET note = 'mine'").await;
    peers[1].push(&mut hub).await;
    later();
    peers[0].run("UPDATE books SET rating = 4").await;
    upgrade(&mut peers[0], noting(true)).await;
    peers[0].push(&mut hub).await;
    let applied = peers[1].pull(&hub).await;
    assert_eq!(told(&applied), [conflict("n0", "mine", "n0", false)]);
    // The set is reported once, with `status` beside `note`.
    assert!(applied.conflicts.is_empty(), "{:?}", applied.conflicts);
    let fields: Vec<&str> = applied.set_conflicts[0]
        .fields
        .iter()
        .map(|f| f.field.as_str())
        .collect();
    assert_eq!(fields, ["status", "note"]);
    assert_eq!(peers[1].lines("SELECT note FROM books").await, ["mine"]);
    later();
    peers[0].run("UPDATE books SET note = 'theirs'").await;
    peers[0].push(&mut hub).await;
    let applied = peers[1].pull(&hub).await;
    assert_eq!(told(&applied), [conflict("n0", "mine", "theirs", true)]);
    upgrade(&mut peers[1], noting(true)).await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, rows).await,
        ["one reading theirs 4"]
    );
}

fn conflict(base: &str, local: &str, remote: &str, won: bool) -> (String, String, String, bool) {
    (base.into(), local.into(), remote.into(), won)
}

/// Base, local and remote text of each conflict reported, and of `note` where it is reported with
/// the rest of its set, and whether the remote edit won.
fn told(applied: &fongo_sync_sqlite::Applied) -> Vec<(String, String, String, bool)> {
    fn text(v: &Value) -> String {
        match v {
            Value::Text(t) => t.clone(),
            _ => panic!("{v:?}"),
        }
    }
    let alone = applied
        .conflicts
        .iter()
        .map(|c| (&c.field, &c.base, &c.local, &c.remote, c.remote_won));
    let in_sets = applied.set_conflicts.iter().flat_map(|s| {
        s.fields
            .iter()
            .filter(|f| f.field == "note")
            .map(|f| (&f.field, &f.base, &f.local, &f.remote, s.remote_won))
    });
    alone
        .chain(in_sets)
        .map(|(_, base, local, remote, won)| {
            (
                base.as_ref().map_or("-".into(), text),
                text(local),
                text(remote),
                won,
            )
        })
        .collect()
}

/// Peer 2 changes the note from x to z; peer 1, having seen z, sets it back to x; peer 0, having
/// seen neither, edits it to y and then takes both, in one apply or in two. Peer 0 is told the
/// remote side's latest value, x, and never z alone as the last word. The world's clock puts
/// many writes in one millisecond and steps back.
async fn set_back(seed: u64, apart: bool) -> Vec<Vec<(String, String, String, bool)>> {
    let world = support::world::World::stepping_back(seed, 4, 3);
    let mut peers = Vec::new();
    for n in 0..3 {
        peers.push(Peer::in_world(&world, n, NOTED, noting(false)).await);
    }
    let mut hub = Vec::new();
    peers[0]
        .run("INSERT INTO books (title, status, note) VALUES ('one', 'reading', 'x')")
        .await;
    settle(&mut peers, &mut hub).await;
    // As an application does once it has read the log past what it sent: the others have seen x.
    let made = &mut peers[0];
    let replica = made.replica.clone();
    replica
        .release_bases(&mut made.conn, i64::MAX)
        .await
        .unwrap();
    peers[2].run("UPDATE books SET note = 'z'").await;
    peers[2].push(&mut hub).await;
    peers[1].pull(&hub).await;
    peers[1].run("UPDATE books SET note = 'x'").await;
    peers[1].push(&mut hub).await;
    peers[0].run("UPDATE books SET note = 'y'").await;
    let theirs = hub[peers[0].cursor..].to_vec();
    let mut reports = Vec::new();
    let applies: Vec<&[Change]> = if apart {
        let z = theirs
            .iter()
            .position(|c| c.value == Value::Text("x".into()))
            .unwrap();
        vec![&theirs[..z], &theirs[z..]]
    } else {
        vec![&theirs[..]]
    };
    for changes in applies {
        let applied = peers[0].apply(changes).await;
        reports.push(told(&applied));
    }
    peers[0].cursor = hub.len();
    let shown = peers[0].lines("SELECT note FROM books").await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, "SELECT note FROM books").await,
        shown
    );
    reports
}

#[tokio::test]
async fn a_remote_set_back_in_one_apply_is_reported_as_the_latest_remote_value() {
    for seed in 0..4 {
        let reports = set_back(seed, false).await;
        assert_eq!(reports.len(), 1);
        let [(base, local, remote, _)] = &reports[0][..] else {
            panic!("seed {seed}: {reports:?}");
        };
        assert_eq!(
            (&base[..], &local[..], &remote[..]),
            ("x", "y", "x"),
            "seed {seed}"
        );
    }
}

#[tokio::test]
async fn a_remote_set_back_after_its_change_was_reported_is_reported_again() {
    for seed in 0..4 {
        let reports = set_back(seed, true).await;
        let remotes: Vec<Vec<&str>> = reports
            .iter()
            .map(|r| r.iter().map(|(_, _, remote, _)| remote.as_str()).collect())
            .collect();
        assert_eq!(remotes, [vec!["z"], vec!["x"]], "seed {seed}: {reports:?}");
    }
}

// What a table refuses, or retries, never stops an apply.

/// Applies to a fresh replica `n` books whose titles, held unique by `index` but not an
/// identity, all move one place along at once, each to the title of the next. Returns the
/// statements the second apply ran and how many books it left waiting.
async fn statements_to_shift_titles(n: u64, index: &str) -> (u64, usize) {
    let schema = [
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)",
        index,
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("books", "books", "id").field("title"),
        ])
        .unwrap()
    };
    let mut peer = Peer::new(&schema, registry()).await;
    peer.checking = false;
    let gid = |i: u64| {
        let mut bytes = [0u8; 16];
        bytes[8..].copy_from_slice(&i.to_be_bytes());
        Gid(bytes)
    };
    let title = |i: u64| Value::Text(format!("t{i:05}"));
    let mut made = Vec::new();
    for i in 0..n {
        made.push(change("books", gid(i), DELETED, Value::Int(0), SOON));
        made.push(change("books", gid(i), "title", title(i), SOON));
    }
    peer.apply(&made).await;
    let shifted: Vec<Change> = (0..n)
        .map(|i| change("books", gid(i), "title", title(i + 1), SOON + 1))
        .collect();
    let statements = support::statements::Statements::watch(&mut peer.conn).await;
    let applied = peer.apply(&shifted).await;
    (statements.count(), applied.waiting)
}

/// The plan does not order writes by an index on an expression, and each round of retrying what
/// the table refused writes one book, so without a bound on the rounds the work would grow as the
/// square of the books.
#[tokio::test]
async fn retrying_refused_writes_takes_a_bounded_number_of_rounds() {
    let index = "CREATE UNIQUE INDEX titles ON books (lower(title))";
    let (small, waiting) = statements_to_shift_titles(40, index).await;
    assert!(waiting > 0, "every book was written in one apply");
    let (large, _) = statements_to_shift_titles(160, index).await;
    assert!(large < small * 6, "{small} then {large}");
}

#[tokio::test]
async fn a_shift_of_values_only_the_table_holds_unique_takes_work_in_proportion_to_the_rows() {
    let index = "CREATE UNIQUE INDEX titles ON books (title)";
    let (small, waiting) = statements_to_shift_titles(40, index).await;
    assert_eq!(waiting, 0);
    let (large, waiting) = statements_to_shift_titles(160, index).await;
    assert_eq!(waiting, 0);
    assert!(large < small * 6, "{small} then {large}");
}

#[tokio::test]
async fn a_value_a_table_or_its_triggers_refuse_is_held_and_everything_else_applies() {
    let schema = [
        "CREATE TABLE books (id INTEGER PRIMARY KEY,
                             title TEXT CHECK (title IS NULL OR typeof(title) = 'text'))",
        "CREATE TABLE attempted (title TEXT)",
        "CREATE TRIGGER boom AFTER UPDATE OF title ON books WHEN NEW.title = 'boom'
         BEGIN INSERT INTO attempted VALUES (NEW.title); SELECT json('{'); END",
        "CREATE TABLE tags (
            book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
            tag TEXT NOT NULL,
            PRIMARY KEY (book_id, tag))",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("books", "books", "id").field("title"),
            Collection::natural("tags", "tags", &["book_id", "tag"])
                .owner("book_id", "books")
                .field("tag"),
        ])
        .unwrap()
    };
    let mut hub = Vec::new();
    let mut peers = make(2, &schema, registry).await;
    peers[0]
        .run("INSERT INTO books (id, title) VALUES (1, 'one'), (2, 'two'), (3, 'three')")
        .await;
    settle(&mut peers, &mut hub).await;
    let [one, two, three] = [
        peers[0].gid("books", 1).await,
        peers[0].gid("books", 2).await,
        peers[0].gid("books", 3).await,
    ];
    let blob = Value::Blob(vec![1, 2, 3]);
    let tag = Gid::derive("tags", &[Value::Ref(three), blob.clone()]);
    let batch = [
        change("books", one, "title", blob, SOON),
        change("books", two, "title", Value::Text("boom".into()), SOON),
        change("books", one, "title", Value::Real(f64::NAN), SOON + 1),
        change("tags", tag, DELETED, Value::Int(0), SOON),
        change("tags", tag, "book_id", Value::Ref(three), SOON),
        change("tags", tag, "tag", Value::Blob(vec![1, 2, 3]), SOON),
        change("books", three, "title", Value::Text("fine".into()), SOON),
    ];
    // A failed trigger that already wrote must roll back the entire apply.
    // Make the counted write independent of capture trigger ordering.
    let receiver = &mut peers[1];
    let before = receiver.replica.inspect(&mut receiver.conn).await.unwrap();
    let result = receiver.replica.apply(&mut receiver.conn, &batch).await;
    assert!(
        matches!(
            result,
            Err(fongo_sync_sqlite::Error::Sqlite {
                code: libsqlite3_sys::SQLITE_ERROR,
                ..
            })
        ),
        "{result:?}"
    );
    assert_eq!(
        receiver.replica.inspect(&mut receiver.conn).await.unwrap(),
        before
    );
    assert_eq!(receiver.int("SELECT count(*) FROM attempted").await, 0);
    assert_eq!(
        receiver
            .lines("SELECT title FROM books ORDER BY title")
            .await,
        ["one", "three", "two"]
    );

    // With the same error before any writes, only the refused rows wait.
    receiver.run("DROP TRIGGER boom").await;
    receiver
        .run(
            "CREATE TRIGGER boom BEFORE UPDATE OF title ON books WHEN NEW.title = 'boom'
         BEGIN SELECT json('{'); END",
        )
        .await;
    let applied = peers[1].apply(&batch).await;
    assert_eq!(applied.waiting, 3, "{:#?}", applied.held);
    assert_eq!(
        peers[1]
            .lines("SELECT title FROM books ORDER BY title")
            .await,
        ["fine", "one", "two"]
    );
    let later = [change(
        "books",
        three,
        "title",
        Value::Text("later".into()),
        SOON + 2,
    )];
    let applied = peers[1].apply(&later).await;
    assert_eq!(applied.waiting, 3);
    assert_eq!(
        peers[1]
            .lines("SELECT title FROM books ORDER BY title")
            .await,
        ["later", "one", "two"]
    );
    peers[1]
        .run("UPDATE books SET title = 'mine' WHERE title = 'later'")
        .await;
    let sent = peers[1].push(&mut hub).await;
    assert_eq!(sent.len(), 1, "{sent:#?}");
}

// A full-text index an application keeps by triggers.

const ITEMS: &str = "CREATE TABLE items (id INTEGER PRIMARY KEY, code TEXT UNIQUE, title TEXT)";

/// An FTS5 index over `items` that reads its text from the table, and the triggers that keep it.
const TITLES: [&str; 4] = [
    "CREATE VIRTUAL TABLE titles USING fts5(title, content='items', content_rowid='id')",
    "CREATE TRIGGER titles_ai AFTER INSERT ON items
     BEGIN INSERT INTO titles (rowid, title) VALUES (NEW.id, NEW.title); END",
    "CREATE TRIGGER titles_ad AFTER DELETE ON items
     BEGIN INSERT INTO titles (titles, rowid, title) VALUES ('delete', OLD.id, OLD.title); END",
    "CREATE TRIGGER titles_au AFTER UPDATE ON items
     BEGIN INSERT INTO titles (titles, rowid, title) VALUES ('delete', OLD.id, OLD.title);
           INSERT INTO titles (rowid, title) VALUES (NEW.id, NEW.title); END",
];

fn coded_items() -> Registry {
    Registry::new(vec![
        Collection::minted("items", "items", "id")
            .field("code")
            .field("title")
            .identity(&["code"]),
    ])
    .unwrap()
}

/// Fails unless the index holds what the table does.
async fn check_titles(peer: &mut Peer) {
    peer.run("INSERT INTO titles (titles, rank) VALUES ('integrity-check', 1)")
        .await;
}

#[tokio::test]
async fn a_full_text_index_kept_by_triggers_follows_applies_merges_and_deletes() {
    let schema: Vec<&str> = [ITEMS].into_iter().chain(TITLES).collect();
    let mut hub = Vec::new();
    let mut peers = make(2, &schema, coded_items).await;
    // Both make the item coded 'b', so one of the two rows is given up by the merge.
    peers[0]
        .run("INSERT INTO items (code, title) VALUES ('a', 'red kite'), ('b', 'red deer')")
        .await;
    peers[1]
        .run("INSERT INTO items (code, title) VALUES ('c', 'grey seal'), ('b', 'roe deer')")
        .await;
    settle(&mut peers, &mut hub).await;
    for peer in &mut peers {
        check_titles(peer).await;
    }
    later();
    peers[0]
        .run("UPDATE items SET title = 'black kite' WHERE code = 'a'")
        .await;
    peers[1].run("DELETE FROM items WHERE code = 'c'").await;
    settle(&mut peers, &mut hub).await;
    let rows = "SELECT code || ' ' || title FROM items ORDER BY code";
    let shown = same_everywhere(&mut peers, rows).await;
    assert_eq!(shown.len(), 2, "{shown:?}");
    for peer in &mut peers {
        check_titles(peer).await;
        let found = "SELECT i.code FROM titles t JOIN items i ON i.id = t.rowid
                      WHERE titles MATCH ";
        assert_eq!(peer.lines(&format!("{found} 'black'")).await, ["a"]);
        assert_eq!(peer.lines(&format!("{found} 'deer'")).await, ["b"]);
    }
}

/// An index made over rows already there and never rebuilt lacks them, so the trigger that takes
/// a deleted row out of it fails after SQLite counted the delete. The apply ends with that error,
/// which has to say where to look, since every later sync ends the same way.
#[tokio::test]
async fn an_apply_a_stale_full_text_index_fails_names_the_row_and_goes_on_once_it_is_rebuilt() {
    let mut hub = Vec::new();
    let mut peers = make(2, &[ITEMS], coded_items).await;
    peers[0]
        .run("INSERT INTO items (code, title) VALUES ('a', 'red kite'), ('b', 'red deer')")
        .await;
    settle(&mut peers, &mut hub).await;
    let gid = peers[0].gid("items", 1).await;
    for sql in TITLES {
        peers[1].run(sql).await;
    }
    later();
    peers[0].run("DELETE FROM items WHERE code = 'a'").await;
    let changes = peers[0].push(&mut hub).await;
    let receiver = &mut peers[1];
    let result = receiver.replica.apply(&mut receiver.conn, &changes).await;
    let Err(fongo_sync_sqlite::Error::Sqlite { code, message }) = &result else {
        panic!("{result:?}");
    };
    assert_eq!(*code, libsqlite3_sys::SQLITE_CORRUPT_VTAB, "{message}");
    assert!(message.contains("`items`"), "{message}");
    assert!(message.contains(&gid.to_hex()), "{message}");
    assert_eq!(receiver.int("SELECT count(*) FROM items").await, 2);

    receiver
        .run("INSERT INTO titles (titles) VALUES ('rebuild')")
        .await;
    assert!(peers[1].pull(&hub).await.held.is_empty());
    check_titles(&mut peers[1]).await;
    let rows = "SELECT code || ' ' || title FROM items ORDER BY code";
    assert_eq!(same_everywhere(&mut peers, rows).await, ["b red deer"]);
}

// What a column's affinity converts.

#[tokio::test]
async fn a_value_the_column_converts_is_not_sent_back() {
    let schema = ["CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, year INTEGER)"];
    let registry = || {
        Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field("title")
                .field("year"),
        ])
        .unwrap()
    };
    let mut hub = Vec::new();
    let mut peers = make(2, &schema, registry).await;
    peers[0]
        .run("INSERT INTO books (title, year) VALUES ('Middlemarch', 1871)")
        .await;
    settle(&mut peers, &mut hub).await;
    // The row shows the integer SQLite stores, the model the text that arrived.
    peers[1].checking = false;
    let gid = peers[1].gid("books", 1).await;
    peers[1]
        .apply(&[change(
            "books",
            gid,
            "year",
            Value::Text("1872".into()),
            SOON,
        )])
        .await;
    assert_eq!(
        peers[1]
            .lines("SELECT typeof(year) || ' ' || year FROM books")
            .await,
        ["integer 1872"]
    );
    peers[1]
        .run("UPDATE books SET title = 'Middlemarch!'")
        .await;
    let sent = peers[1].push(&mut hub).await;
    let fields: Vec<&str> = sent.iter().map(|c| c.field.as_str()).collect();
    assert_eq!(fields, ["title"], "{sent:#?}");
}

// A row that waits keeps what names it.

#[tokio::test]
async fn a_row_still_named_by_a_row_whose_write_was_refused_is_not_removed() {
    let schema = [
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)",
        "CREATE TABLE notes (
            id INTEGER PRIMARY KEY,
            book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
            body TEXT)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("books", "books", "id").field("title"),
            Collection::minted("notes", "notes", "id")
                .owner("book_id", "books")
                .field("body"),
        ])
        .unwrap()
    };
    let mut hub = Vec::new();
    let mut peers = make(2, &schema, registry).await;
    peers[0]
        .run("INSERT INTO books (title) VALUES ('Middlemarch'), ('Romola')")
        .await;
    peers[0]
        .run("INSERT INTO notes (book_id, body) VALUES (1, 'first')")
        .await;
    settle(&mut peers, &mut hub).await;
    // Here every write to the note is refused, so it cannot move off the book being deleted.
    peers[1]
        .run("CREATE TRIGGER refuse BEFORE UPDATE ON notes BEGIN SELECT RAISE(ABORT, 'refused'); END")
        .await;
    peers[0]
        .run("UPDATE notes SET book_id = 2, body = 'moved'")
        .await;
    peers[0].run("DELETE FROM books WHERE id = 1").await;
    peers[0].push(&mut hub).await;
    let applied = peers[1].pull(&hub).await;
    assert!(!applied.held.is_empty(), "{applied:#?}");
    assert_eq!(
        peers[1]
            .lines(
                "SELECT n.body || ' on ' || b.title FROM notes n JOIN books b ON b.id = n.book_id"
            )
            .await,
        ["first on Middlemarch"]
    );
}

// A cycle that goes in only from the side a CHECK allows.

fn albums() -> Registry {
    Registry::new(vec![
        Collection::minted("owners", "owners", "id")
            .field("name")
            .field("bare")
            .reference("cover_id", "photos"),
        Collection::minted("photos", "photos", "id")
            .field("title")
            .field("orphan")
            .owner("owner_id", "owners"),
    ])
    .unwrap()
}

/// Every owner has a cover, one of its own photos, so neither row can go in whole first. The
/// tables say through `owners` and `photos` which of the two takes NULL in the meantime.
async fn covers(owners: &str, photos: &str, bare: i64, orphan: i64) -> (Vec<Peer>, Applied) {
    let owners = format!(
        "CREATE TABLE owners (id INTEGER PRIMARY KEY, name TEXT, bare INTEGER,
                              cover_id INTEGER REFERENCES photos(id) ON DELETE SET NULL {owners})"
    );
    let photos = format!(
        "CREATE TABLE photos (id INTEGER PRIMARY KEY, title TEXT, orphan INTEGER,
                              owner_id INTEGER REFERENCES owners(id) ON DELETE CASCADE {photos})"
    );
    let mut hub = Vec::new();
    let mut peers = make(2, &[&owners, &photos], albums).await;
    peers[0].run("BEGIN").await;
    peers[0].run("PRAGMA defer_foreign_keys = ON").await;
    for i in 1..=5 {
        peers[0]
            .run(&format!(
                "INSERT INTO owners VALUES ({i}, 'owner {i}', {bare}, {i})"
            ))
            .await;
        peers[0]
            .run(&format!(
                "INSERT INTO photos VALUES ({i}, 'photo {i}', {orphan}, {i})"
            ))
            .await;
    }
    peers[0].run("COMMIT").await;
    peers[0].push(&mut hub).await;
    let applied = peers[1].pull(&hub).await;
    (peers, applied)
}

async fn covers_arrive(owners: &str, photos: &str, bare: i64, orphan: i64) {
    let (mut peers, applied) = covers(owners, photos, bare, orphan).await;
    assert!(applied.held.is_empty(), "{:#?}", applied.held);
    let rows = "SELECT o.name || ' ' || p.title || ' ' || q.title FROM owners o
                  JOIN photos p ON p.id = o.cover_id JOIN photos q ON q.owner_id = o.id
                 ORDER BY 1";
    let shown = same_everywhere(&mut peers, rows).await;
    assert_eq!(shown.len(), 5, "{shown:?}");
    assert_eq!(shown[0], "owner 1 photo 1 photo 1");
}

const COVER_NEEDED: &str = ", CHECK (cover_id IS NOT NULL OR bare = 1)";
const OWNER_NEEDED: &str = ", CHECK (owner_id IS NOT NULL OR orphan = 1)";

#[tokio::test]
async fn an_owner_and_its_cover_arrive_where_a_check_lets_only_one_of_them_in_first() {
    covers_arrive("", OWNER_NEEDED, 0, 0).await;
    covers_arrive(COVER_NEEDED, "", 0, 0).await;
    covers_arrive(COVER_NEEDED, OWNER_NEEDED, 1, 0).await;
    covers_arrive(COVER_NEEDED, OWNER_NEEDED, 0, 1).await;
}

/// The rows are tried from both sides, so what SQLite said of the first is kept: the plan alone
/// would call them all a cycle, and the CHECK is what the application can do something about.
#[tokio::test]
async fn a_cycle_no_side_of_which_a_check_lets_in_is_held_with_what_sqlite_said() {
    let (mut peers, applied) = covers(COVER_NEEDED, OWNER_NEEDED, 0, 0).await;
    assert_eq!(applied.waiting, 10);
    let checked = HeldReason::Sqlite {
        code: libsqlite3_sys::SQLITE_CONSTRAINT_CHECK,
    };
    for held in &applied.held {
        assert_eq!(held.reason, Some(checked), "{held:?}");
    }
    assert_eq!(peers[1].int("SELECT count(*) FROM owners").await, 0);
    let again = peers[1].apply(&[]).await;
    assert_eq!(again.held, applied.held);
}

/// Rings of `size` steps, each naming the next, are made at once and pulled. A CHECK lets only the
/// last step of each ring name none. Returns the statements the pull ran.
async fn rings_arrive(rings: i64, size: i64) -> u64 {
    let registry = || {
        Registry::new(vec![
            Collection::minted("steps", "steps", "id")
                .field("name")
                .field("last")
                .reference("next_id", "steps"),
        ])
        .unwrap()
    };
    let schema = "CREATE TABLE steps (id INTEGER PRIMARY KEY, name TEXT, last INTEGER,
                                      next_id INTEGER REFERENCES steps(id),
                                      CHECK (last = 1 OR next_id IS NOT NULL))";
    let mut hub = Vec::new();
    let mut peers = make(2, &[schema], registry).await;
    peers[0].run("BEGIN").await;
    peers[0].run("PRAGMA defer_foreign_keys = ON").await;
    for ring in 0..rings {
        for i in 0..size {
            let (id, next) = (ring * size + i + 1, ring * size + (i + 1) % size + 1);
            let last = i64::from(i == size - 1);
            peers[0]
                .run(&format!(
                    "INSERT INTO steps VALUES ({id}, 'step {id:04}', {last}, {next})"
                ))
                .await;
        }
    }
    peers[0].run("COMMIT").await;
    peers[0].push(&mut hub).await;
    let statements = support::statements::Statements::watch(&mut peers[1].conn).await;
    let applied = peers[1].pull(&hub).await;
    let ran = statements.count();
    assert_eq!(applied.waiting, 0, "{:#?}", applied.held.first());
    let shown = same_everywhere(
        &mut peers,
        "SELECT s.name || ' to ' || n.name FROM steps s JOIN steps n ON n.id = s.next_id ORDER BY 1",
    )
    .await;
    assert_eq!(shown.len() as i64, rings * size);
    ran
}

/// Rows of one collection differ in whether they take the NULL, and which is tried first is
/// chance: one that refuses it says nothing of the others.
#[tokio::test]
async fn a_ring_of_rows_arrives_where_a_check_lets_only_one_of_them_in_first() {
    rings_arrive(8, 3).await;
    rings_arrive(3, 7).await;
}

#[tokio::test]
async fn a_long_ring_only_one_row_of_which_can_go_first_takes_work_in_proportion_to_it() {
    let small = rings_arrive(1, 30).await;
    let large = rings_arrive(1, 120).await;
    assert!(large < small * 6, "{small} then {large}");
}

// Values that change rows under a unique constraint the registry does not name.

fn ranked() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id").field("title"),
        Collection::minted("notes", "notes", "id")
            .field("body")
            .field("place")
            .field("done")
            .owner("book_id", "books"),
    ])
    .unwrap()
}

/// Notes a, b, c and d of book 1 at places 1 to 4, their table made with `rules` and `index`,
/// synced to a second device. `moves` are then made in one transaction and pulled.
async fn moved(rules: &str, index: &str, moves: &[&str]) -> (Vec<Peer>, Applied) {
    let books = "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)";
    let notes = format!(
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, done INTEGER NOT NULL DEFAULT 0,
                             book_id INTEGER NOT NULL REFERENCES books(id), {rules})"
    );
    let mut schema = vec![books, &notes];
    schema.extend((!index.is_empty()).then_some(index));
    let mut hub = Vec::new();
    let mut peers = make(2, &schema, ranked).await;
    peers[0].run("INSERT INTO books VALUES (1, 'one')").await;
    peers[0]
        .run(
            "INSERT INTO notes (id, body, book_id, place)
             VALUES (1, 'a', 1, 1), (2, 'b', 1, 2), (3, 'c', 1, 3), (4, 'd', 1, 4)",
        )
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[0].run("BEGIN").await;
    for sql in moves {
        peers[0].run(sql).await;
    }
    peers[0].run("COMMIT").await;
    let sent = peers[0].push(&mut hub).await;
    // The places the rows held on the way are the sender's own.
    assert!(!sent.iter().any(|c| c.value == Value::Int(99)), "{sent:#?}");
    let applied = peers[1].pull(&hub).await;
    (peers, applied)
}

/// Every way of holding places unique that a table can have, with the rest of the table's rules.
const PLACES_UNIQUE: &[(&str, &str)] = &[
    ("place INTEGER UNIQUE", ""),
    ("place INTEGER NOT NULL UNIQUE", ""),
    ("place INTEGER UNIQUE CHECK (place IS NOT NULL)", ""),
    ("place INTEGER, UNIQUE (book_id, place)", ""),
    (
        "place INTEGER NOT NULL CHECK (place >= 0), UNIQUE (book_id, place)",
        "",
    ),
    ("place TEXT NOT NULL UNIQUE", ""),
    ("place REAL NOT NULL UNIQUE", ""),
    ("place INTEGER UNIQUE ON CONFLICT IGNORE", ""),
    ("place INTEGER NOT NULL UNIQUE ON CONFLICT REPLACE", ""),
    (
        "place INTEGER NOT NULL",
        "CREATE UNIQUE INDEX places ON notes (book_id, place) WHERE done = 0",
    ),
];

async fn moves_arrive(moves: &[&str], places: [i64; 4]) {
    for (rules, index) in PLACES_UNIQUE {
        let (mut peers, applied) = moved(rules, index, moves).await;
        assert!(
            applied.held.is_empty(),
            "{rules} {index}: {:#?}",
            applied.held
        );
        let mut hub = Vec::new();
        assert!(peers[1].push(&mut hub).await.is_empty());
        let shown = same_everywhere(
            &mut peers,
            "SELECT body || ' ' || CAST(place AS INTEGER) FROM notes ORDER BY body",
        )
        .await;
        let wanted: Vec<String> = ["a", "b", "c", "d"]
            .iter()
            .zip(places)
            .map(|(body, place)| format!("{body} {place}"))
            .collect();
        assert_eq!(shown, wanted, "{rules} {index}");
    }
}

#[tokio::test]
async fn two_rows_that_swap_a_value_only_the_table_holds_unique_arrive() {
    moves_arrive(
        &[
            "UPDATE notes SET place = 99 WHERE id = 1",
            "UPDATE notes SET place = 1 WHERE id = 2",
            "UPDATE notes SET place = 2 WHERE id = 1",
        ],
        [2, 1, 3, 4],
    )
    .await;
}

#[tokio::test]
async fn a_value_only_the_table_holds_unique_moves_from_row_to_row() {
    // Down a chain whose last row takes a place no row had, whichever end is written first.
    moves_arrive(
        &[
            "UPDATE notes SET place = 5 WHERE id = 3",
            "UPDATE notes SET place = 3 WHERE id = 2",
            "UPDATE notes SET place = 2 WHERE id = 1",
        ],
        [2, 3, 5, 4],
    )
    .await;
    moves_arrive(
        &[
            "UPDATE notes SET place = 0 WHERE id = 1",
            "UPDATE notes SET place = 1 WHERE id = 2",
            "UPDATE notes SET place = 2 WHERE id = 3",
        ],
        [0, 1, 2, 4],
    )
    .await;
}

#[tokio::test]
async fn rows_that_change_places_all_round_arrive() {
    let round = [
        "UPDATE notes SET place = 99 WHERE id = 1",
        "UPDATE notes SET place = 1 WHERE id = 3",
        "UPDATE notes SET place = 3 WHERE id = 2",
        "UPDATE notes SET place = 2 WHERE id = 1",
    ];
    moves_arrive(&round, [2, 3, 1, 4]).await;
    let pairs = [
        "UPDATE notes SET place = place + 10",
        "UPDATE notes SET place = 15 - place",
    ];
    moves_arrive(&pairs, [4, 3, 2, 1]).await;
}

/// A row made at once at the place of one deleted, or of one that moves to its own.
#[tokio::test]
async fn a_new_row_takes_the_place_another_leaves() {
    for (rules, index) in PLACES_UNIQUE {
        let (mut peers, applied) = moved(
            rules,
            index,
            &[
                "DELETE FROM notes WHERE id = 1",
                "UPDATE notes SET place = 7 WHERE id = 2",
                "INSERT INTO notes (id, body, book_id, place) VALUES (8, 'e', 1, 1), (9, 'f', 1, 2)",
            ],
        )
        .await;
        assert!(applied.held.is_empty(), "{rules}: {:#?}", applied.held);
        let shown = same_everywhere(
            &mut peers,
            "SELECT body || ' ' || CAST(place AS INTEGER) FROM notes ORDER BY body",
        )
        .await;
        assert_eq!(
            shown,
            ["b 7", "c 3", "d 4", "e 1", "f 2"],
            "{rules} {index}"
        );
    }
}

/// Where the kernel wrote a value of its own to make room, and a row then cannot take its final
/// values, none of it stands.
#[tokio::test]
async fn a_swap_of_required_values_that_a_table_refuses_leaves_the_rows_as_they_were() {
    let places = "SELECT body || ' ' || place FROM notes ORDER BY body";
    let swap = [
        "UPDATE notes SET place = 9 WHERE id = 1",
        "UPDATE notes SET place = 1 WHERE id = 2",
        "UPDATE notes SET place = 2 WHERE id = 1",
    ];
    // No value of the kernel's own passes the check.
    let rules = "place INTEGER NOT NULL UNIQUE CHECK (place BETWEEN 0 AND 9)";
    let (mut peers, applied) = moved(rules, "", &swap).await;
    assert_eq!(applied.waiting, 2, "{applied:?}");
    assert!(applied.touched.is_empty(), "{applied:?}");
    let shown = peers[1].lines(places).await;
    assert_eq!(shown, ["a 1", "b 2", "c 3", "d 4"]);

    // One row's final value is refused, once whichever row went first has made room.
    let mut hub = Vec::new();
    let notes = "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, done INTEGER,
                                     place INTEGER NOT NULL UNIQUE, book_id INTEGER)";
    let books = "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)";
    let mut peers = make(2, &[books, notes], ranked).await;
    peers[0]
        .run("INSERT INTO notes (id, body, place) VALUES (1, 'a', 1), (2, 'b', 2), (3, 'c', 3)")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    for sql in [
        "UPDATE notes SET place = 9 WHERE id = 1",
        "UPDATE notes SET place = 1 WHERE id = 3",
        "UPDATE notes SET place = 3 WHERE id = 2",
        "UPDATE notes SET place = 2 WHERE id = 1",
    ] {
        peers[0].run(sql).await;
    }
    peers[0].push(&mut hub).await;
    for body in ["a", "b", "c"] {
        peers[1]
            .run(&format!(
                "CREATE TRIGGER refuse BEFORE UPDATE OF place ON notes
                   WHEN NEW.body = '{body}' AND NEW.place < 9
                   BEGIN SELECT RAISE(ABORT, 'not here'); END"
            ))
            .await;
        let applied = peers[1].pull(&hub).await;
        assert_eq!(applied.waiting, 3, "{applied:?}");
        assert!(applied.touched.is_empty(), "{applied:?}");
        assert!(applied.held.iter().all(|h| h.reason.is_some()));
        assert_eq!(peers[1].lines(places).await, ["a 1", "b 2", "c 3"]);
        let sent = hub.len();
        peers[1].push(&mut hub).await;
        assert_eq!(hub.len(), sent);
        peers[1].run("DROP TRIGGER refuse").await;
    }
    let applied = peers[1].apply(&[]).await;
    assert!(applied.held.is_empty(), "{:#?}", applied.held);
    let shown = same_everywhere(&mut peers, places).await;
    assert_eq!(shown, ["a 2", "b 3", "c 1"]);
}

/// Shelves at codes x and y, a label naming each, synced to a second device, which then pulls a
/// swap of the codes. The labels are of a registered table or in the second device's alone, and
/// name codes by a foreign key with `action`. The code is the shelves' `identity`, or not.
async fn codes_swapped(
    identity: bool,
    code: &str,
    action: &str,
    registered: bool,
    named: &[&str],
) -> (Vec<Peer>, Applied) {
    let schema = [
        &format!("CREATE TABLE shelves (id INTEGER PRIMARY KEY, code TEXT {code} UNIQUE)"),
        &format!(
            "CREATE TABLE labels (id INTEGER PRIMARY KEY, body TEXT,
                                  code TEXT REFERENCES Shelves(code) {action})"
        ),
    ];
    let registry = || {
        let labels = Collection::minted("labels", "labels", "id")
            .field("body")
            .field("code");
        let shelves = Collection::minted("shelves", "shelves", "id").field("code");
        let mut all = vec![if identity {
            shelves.identity(&["code"])
        } else {
            shelves
        }];
        all.extend(registered.then_some(labels));
        Registry::new(all).unwrap()
    };
    let mut hub = Vec::new();
    let mut peers = make(2, &schema.map(|s| s.as_str()), registry).await;
    peers[0]
        .run("INSERT INTO shelves VALUES (1, 'x'), (2, 'y')")
        .await;
    if registered {
        for code in named {
            let label = format!("INSERT INTO labels (body, code) VALUES ('on {code}', '{code}')");
            peers[0].run(&label).await;
        }
    }
    settle(&mut peers, &mut hub).await;
    if !registered {
        for code in named {
            let label = format!("INSERT INTO labels (body, code) VALUES ('on {code}', '{code}')");
            peers[1].run(&label).await;
        }
    }
    later();
    // The labels keep the codes they name, so nothing of them is sent.
    peers[0].run("PRAGMA foreign_keys = OFF").await;
    for sql in [
        "UPDATE shelves SET code = 'z' WHERE code = 'x'",
        "UPDATE shelves SET code = 'x' WHERE code = 'y'",
        "UPDATE shelves SET code = 'y' WHERE code = 'z'",
    ] {
        peers[0].run(sql).await;
    }
    assert_eq!(peers[0].push(&mut hub).await.len(), 2);
    let applied = peers[1].pull(&hub).await;
    (peers, applied)
}

const LABELS: &str = "SELECT body || ' ' || COALESCE(code, 'none') FROM labels ORDER BY body";

/// Checks that the swap waits, with the shelves and the labels as they were and nothing to send.
async fn codes_as_they_were((mut peers, applied): (Vec<Peer>, Applied), case: &str) -> Vec<Peer> {
    let labels = peers[1].lines(LABELS).await;
    assert!(
        labels.iter().all(|l| l[3..4] == l[5..]),
        "{case}: {labels:?}"
    );
    assert_eq!(applied.waiting, 2, "{case}: {applied:?}");
    assert!(applied.held.iter().all(|h| h.reason.is_some()), "{case}");
    assert!(applied.touched.is_empty(), "{case}: {applied:?}");
    let codes = "SELECT code FROM shelves ORDER BY code";
    assert_eq!(peers[1].lines(codes).await, ["x", "y"], "{case}");
    assert!(peers[1].push(&mut Vec::new()).await.is_empty(), "{case}");
    peers
}

/// A row given a value for a while takes along the rows that name its own by a foreign key with
/// an ON UPDATE action, and those do not all come back: such a swap waits.
#[tokio::test]
async fn a_swap_of_values_other_rows_follow_waits_and_leaves_them_as_they_were() {
    for (identity, code) in [
        (false, ""),
        (false, "NOT NULL"),
        (true, ""),
        (true, "NOT NULL"),
    ] {
        for action in ["CASCADE", "SET NULL", "SET DEFAULT"] {
            for registered in [false, true] {
                let case = format!("{identity} {code} {action} {registered}");
                let action = format!("ON UPDATE {action}");
                let swapped = codes_swapped(identity, code, &action, registered, &["x", "y"]).await;
                let cycle = |h: &Held| h.reason == Some(HeldReason::ConstraintCycle);
                assert_eq!(swapped.1.held.iter().all(cycle), identity, "{case}");
                let mut peers = codes_as_they_were(swapped, &case).await;
                if registered {
                    later();
                    peers[1]
                        .run("UPDATE labels SET body = 'by x' WHERE code = 'x'")
                        .await;
                    let sent = peers[1].push(&mut Vec::new()).await;
                    assert_eq!(sent.len(), 1, "{case}: {sent:#?}");
                    assert_eq!(sent[0].field, "body", "{case}");
                }
                // With foreign keys off nothing follows. An identity that refuses NULL takes no
                // value of the kernel's own, so its swap waits all the same.
                peers[1].run("PRAGMA foreign_keys = OFF").await;
                let labels = peers[1].lines(LABELS).await;
                let applied = peers[1].apply(&[]).await;
                let waiting = if identity && code == "NOT NULL" { 2 } else { 0 };
                assert_eq!(applied.waiting, waiting, "{case}: {applied:?}");
                assert_eq!(peers[1].lines(LABELS).await, labels, "{case}");
            }
        }
    }
}

/// A book's shelf is deleted and the one it moves to takes the old one's name, so the book would
/// be on no shelf for a while, and the marks that name it by its shelf would be left with none.
#[tokio::test]
async fn a_reference_other_rows_follow_is_not_cleared_for_a_while() {
    for action in ["CASCADE", "SET NULL"] {
        let marks = format!(
            "CREATE TABLE marks (body TEXT, shelf INTEGER REFERENCES books(shelf) ON UPDATE {action})"
        );
        let schema = [
            "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE)",
            "CREATE TABLE books (id INTEGER PRIMARY KEY, shelf INTEGER UNIQUE REFERENCES shelves(id))",
            &marks,
        ];
        let registry = || {
            Registry::new(vec![
                Collection::minted("shelves", "shelves", "id")
                    .field("name")
                    .identity(&["name"]),
                Collection::minted("books", "books", "id").reference("shelf", "shelves"),
            ])
            .unwrap()
        };
        let mut hub = Vec::new();
        let mut peers = make(2, &schema, registry).await;
        peers[0].run("INSERT INTO shelves VALUES (1, 'x')").await;
        peers[0].run("INSERT INTO books VALUES (1, 1)").await;
        settle(&mut peers, &mut hub).await;
        peers[1]
            .run("INSERT INTO marks SELECT 'here', shelf FROM books")
            .await;
        later();
        for sql in [
            "INSERT INTO shelves VALUES (2, 'z')",
            "UPDATE books SET shelf = 2",
            "DELETE FROM shelves WHERE id = 1",
            "UPDATE shelves SET name = 'x' WHERE id = 2",
        ] {
            peers[0].run(sql).await;
        }
        peers[0].push(&mut hub).await;
        let applied = peers[1].pull(&hub).await;
        let named = "SELECT count(*) FROM marks JOIN books ON books.shelf = marks.shelf";
        assert_eq!(peers[1].int(named).await, 1, "{action}: {applied:?}");
        assert_eq!(applied.waiting, 3, "{action}: {applied:?}");
        let cycle = |h: &Held| h.reason == Some(HeldReason::ConstraintCycle);
        assert!(applied.held.iter().all(cycle), "{action}: {applied:?}");
        assert!(applied.touched.is_empty(), "{action}: {applied:?}");
    }
}

/// No row names a new one yet, so new rows that name each other go in, one with NULL at first,
/// though a swap of values in the same column waits.
#[tokio::test]
async fn new_rows_take_values_other_rows_follow_while_a_swap_of_them_waits() {
    let schema = [
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT,
                             pair INTEGER UNIQUE REFERENCES notes(id))",
        "CREATE TABLE marks (body TEXT, pair INTEGER REFERENCES notes(pair) ON UPDATE CASCADE)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("notes", "notes", "id")
                .field("body")
                .reference("pair", "notes")
                .identity(&["pair"]),
        ])
        .unwrap()
    };
    let mut hub = Vec::new();
    let mut peers = make(2, &schema, registry).await;
    peers[0]
        .run("INSERT INTO notes VALUES (3, 'c', NULL), (4, 'd', NULL), (1, 'a', 3), (2, 'b', 4)")
        .await;
    settle(&mut peers, &mut hub).await;
    peers[1]
        .run("INSERT INTO marks SELECT body, pair FROM notes WHERE pair IS NOT NULL")
        .await;
    later();
    for sql in [
        "UPDATE notes SET pair = NULL WHERE id = 1",
        "UPDATE notes SET pair = 3 WHERE id = 2",
        "UPDATE notes SET pair = 4 WHERE id = 1",
        "INSERT INTO notes VALUES (5, 'e', NULL), (6, 'f', 5)",
        "UPDATE notes SET pair = 6 WHERE id = 5",
    ] {
        peers[0].run(sql).await;
    }
    peers[0].push(&mut hub).await;
    let applied = peers[1].pull(&hub).await;
    let marks = "SELECT m.body || n.body FROM marks m JOIN notes n USING (pair) ORDER BY 1";
    assert_eq!(peers[1].lines(marks).await, ["aa", "bb"], "{applied:?}");
    assert_eq!(applied.waiting, 2, "{applied:?}");
    let pairs = "SELECT n.body || p.body FROM notes n JOIN notes p ON p.id = n.pair ORDER BY 1";
    let pairs = peers[1].lines(pairs).await;
    assert_eq!(pairs, ["ac", "bd", "ef", "fe"], "{applied:?}");
}

/// A shelf that is to have no code can let go of the one it has first, whatever follows it: that
/// NULL is its own and stays, so the shelf that takes the code and gives up its name can go next.
#[tokio::test]
async fn a_row_that_ends_without_a_value_other_rows_follow_gives_it_up_first() {
    let schema = [
        "CREATE TABLE shelves (id INTEGER PRIMARY KEY, code TEXT UNIQUE, name TEXT NOT NULL UNIQUE)",
        "CREATE TABLE labels (body TEXT, code TEXT REFERENCES shelves(code) ON UPDATE CASCADE)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("shelves", "shelves", "id")
                .field("code")
                .field("name")
                .identity(&["code"])
                .identity(&["name"]),
        ])
        .unwrap()
    };
    let mut hub = Vec::new();
    let mut peers = make(2, &schema, registry).await;
    peers[0]
        .run("INSERT INTO shelves VALUES (1, 'x', 'p'), (2, 'y', 'q')")
        .await;
    settle(&mut peers, &mut hub).await;
    peers[1]
        .run("INSERT INTO labels SELECT name, code FROM shelves")
        .await;
    later();
    for sql in [
        "UPDATE shelves SET code = NULL WHERE id = 1",
        "UPDATE shelves SET code = 'x', name = 'r' WHERE id = 2",
        "UPDATE shelves SET name = 'q' WHERE id = 1",
    ] {
        peers[0].run(sql).await;
    }
    peers[0].push(&mut hub).await;
    let applied = peers[1].pull(&hub).await;
    assert_eq!(applied.waiting, 0, "{applied:?}");
    let shelves = "SELECT coalesce(code, 'none') || name FROM shelves ORDER BY 1";
    assert_eq!(peers[1].lines(shelves).await, ["noneq", "xr"]);
    let labels = "SELECT body || coalesce(code, ' none') FROM labels ORDER BY 1";
    assert_eq!(peers[1].lines(labels).await, ["p none", "qx"]);
}

/// Shelves with a code and a name, each an identity, at (x, p) and (y, q) on two devices, and a
/// label naming each by its code, which follows it: of a registered table, or in the second
/// device's alone.
async fn shelves_with_followers(registered: bool) -> (Vec<Peer>, Vec<Change>) {
    let schema = [
        "CREATE TABLE shelves (id INTEGER PRIMARY KEY, code TEXT UNIQUE, name TEXT NOT NULL UNIQUE)",
        "CREATE TABLE labels (id INTEGER PRIMARY KEY, body TEXT,
                              code TEXT REFERENCES shelves(code) ON UPDATE CASCADE)",
    ];
    let registry = || {
        let shelves = Collection::minted("shelves", "shelves", "id")
            .field("code")
            .field("name")
            .identity(&["code"])
            .identity(&["name"]);
        let labels = Collection::minted("labels", "labels", "id")
            .field("body")
            .field("code");
        let mut all = vec![shelves];
        all.extend(registered.then_some(labels));
        Registry::new(all).unwrap()
    };
    let mut hub = Vec::new();
    let mut peers = make(2, &schema, registry).await;
    let labels = "INSERT INTO labels (body, code) SELECT name, code FROM shelves";
    peers[0]
        .run("INSERT INTO shelves VALUES (1, 'x', 'p'), (2, 'y', 'q')")
        .await;
    if registered {
        peers[0].run(labels).await;
    }
    settle(&mut peers, &mut hub).await;
    if !registered {
        peers[1].run(labels).await;
    }
    later();
    (peers, hub)
}

const SHELVES: &str = "SELECT coalesce(code, 'none') || ' ' || name FROM shelves ORDER BY 1";

/// A NULL the row is to end with is written ahead of the rest of the row's values. Where those are
/// refused, the row holds what it held, and so do the shelf that took its code and their labels.
#[tokio::test]
async fn a_row_refused_after_it_gave_up_a_value_for_good_has_it_again() {
    let (mut peers, mut hub) = shelves_with_followers(false).await;
    for sql in [
        "UPDATE shelves SET code = NULL WHERE id = 1",
        "UPDATE shelves SET code = 'x', name = 'r' WHERE id = 2",
        "UPDATE shelves SET name = 'q' WHERE id = 1",
    ] {
        peers[0].run(sql).await;
    }
    peers[0].push(&mut hub).await;
    peers[1]
        .run(
            "CREATE TRIGGER refuse BEFORE UPDATE OF name ON shelves WHEN NEW.name = 'q'
             BEGIN SELECT RAISE(ABORT, 'not here'); END",
        )
        .await;
    let applied = peers[1].pull(&hub).await;
    assert_eq!(peers[1].lines(SHELVES).await, ["x p", "y q"], "{applied:?}");
    assert_eq!(peers[1].lines(LABELS).await, ["p x", "q y"], "{applied:?}");
    assert_eq!(applied.waiting, 2, "{applied:?}");
    assert!(applied.touched.is_empty(), "{applied:?}");
    peers[1].run("DROP TRIGGER refuse").await;
    let applied = peers[1].apply(&[]).await;
    assert_eq!(applied.waiting, 0, "{applied:?}");
    assert_eq!(
        same_everywhere(&mut peers, SHELVES).await,
        ["none q", "x r"]
    );
}

/// A shelf takes the code another moved on from, and labels of a synced table follow both. Each
/// label is to show, on the device that receives this, the code it was sent with.
async fn labels_that_follow_a_moved_code(then: &[&str], shown: [&str; 2]) {
    let (mut peers, mut hub) = shelves_with_followers(true).await;
    for sql in [
        "UPDATE shelves SET code = 'z' WHERE id = 1",
        "UPDATE shelves SET code = 'x' WHERE id = 2",
    ] {
        peers[0].run(sql).await;
    }
    for sql in then {
        peers[0].run(sql).await;
    }
    assert_eq!(peers[0].lines(LABELS).await, shown);
    peers[0].push(&mut hub).await;
    let applied = peers[1].pull(&hub).await;
    assert_eq!(peers[1].lines(SHELVES).await, ["x q", "z p"], "{applied:?}");
    assert_eq!(peers[1].lines(LABELS).await, shown, "{applied:?}");
}

#[tokio::test]
#[ignore = "known: labels are written before the shelves, whose cascade then carries them on"]
async fn a_synced_label_that_followed_a_moved_code_shows_what_was_sent() {
    labels_that_follow_a_moved_code(&[], ["p z", "q x"]).await;
}

#[tokio::test]
#[ignore = "known: labels are written before the shelves, whose cascade then carries them on"]
async fn a_synced_label_put_back_on_a_moved_code_shows_what_was_sent() {
    let back = "UPDATE labels SET code = 'x' WHERE body = 'p'";
    labels_that_follow_a_moved_code(&[back], ["p x", "q x"]).await;
}

/// A shelf that is to have no code would give it up first, but labels of a synced table follow it,
/// and one is to name that code in the end. SQLite would take the label along to NULL, and nothing
/// would bring it back, so the shelves wait and every label shows what it is to.
#[tokio::test]
async fn a_value_synced_rows_follow_is_not_given_up_first_even_for_good() {
    for put_back in [false, true] {
        let (mut peers, mut hub) = shelves_with_followers(true).await;
        for sql in [
            "UPDATE shelves SET code = NULL WHERE id = 1",
            "UPDATE shelves SET code = 'x', name = 'r' WHERE id = 2",
            "UPDATE shelves SET name = 'q' WHERE id = 1",
        ] {
            peers[0].run(sql).await;
        }
        if put_back {
            // The label holds what it held before, so nothing of it is sent.
            let back = "UPDATE labels SET code = 'x' WHERE body = 'p'";
            peers[0].run(back).await;
        }
        let sent = peers[0].push(&mut hub).await;
        let labels = sent.iter().filter(|c| c.collection == "labels").count();
        assert_eq!(labels, 2 - usize::from(put_back), "{sent:?}");
        let applied = peers[1].pull(&hub).await;
        let shown = peers[1].lines(LABELS).await;
        let first = if put_back { "p x" } else { "p none" };
        assert_eq!(shown, [first, "q x"], "{applied:?}");
        assert_eq!(peers[1].lines(SHELVES).await, ["x p", "y q"]);
        assert_eq!(applied.waiting, 2, "{applied:?}");
        let cycle = |h: &Held| h.reason == Some(HeldReason::ConstraintCycle);
        assert!(applied.held.iter().all(cycle), "{applied:?}");
        assert!(peers[1].push(&mut hub).await.is_empty());

        // Another name for the first shelf leaves nothing for either to wait on but the code.
        later();
        peers[0].run("UPDATE labels SET code = NULL").await;
        peers[0]
            .run("UPDATE shelves SET name = 's' WHERE id = 1")
            .await;
        peers[0].push(&mut hub).await;
        let applied = peers[1].pull(&hub).await;
        assert_eq!(applied.waiting, 0, "{applied:?}");
        assert_eq!(
            same_everywhere(&mut peers, SHELVES).await,
            ["none s", "x r"]
        );
        same_everywhere(&mut peers, LABELS).await;
    }
}

/// Where nothing need hold a value for a while, the rows are written in turn, and those that
/// name them follow.
#[tokio::test]
async fn a_value_other_rows_follow_moves_down_a_chain() {
    let schema = [
        "CREATE TABLE shelves (id INTEGER PRIMARY KEY, code INTEGER UNIQUE)",
        "CREATE TABLE labels (body TEXT, code INTEGER REFERENCES shelves(code) ON UPDATE CASCADE)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("shelves", "shelves", "id").field("code"),
        ])
        .unwrap()
    };
    let mut hub = Vec::new();
    let mut peers = make(2, &schema, registry).await;
    for code in 1..=20 {
        let shelf = format!("INSERT INTO shelves VALUES ({code}, {code})");
        peers[0].run(&shelf).await;
    }
    settle(&mut peers, &mut hub).await;
    peers[1]
        .run("INSERT INTO labels SELECT 'at ' || code, code FROM shelves")
        .await;
    later();
    for code in (1..=20).rev() {
        let shelf = format!("UPDATE shelves SET code = code + 1 WHERE id = {code}");
        peers[0].run(&shelf).await;
    }
    peers[0].push(&mut hub).await;
    let applied = peers[1].pull(&hub).await;
    assert_eq!(applied.waiting, 0, "{:?}", applied.held.first());
    let moved = "SELECT count(*) FROM labels WHERE body = 'at ' || (code - 1)";
    assert_eq!(peers[1].int(moved).await, 20);
}

/// A foreign key that lets no named value change refuses the kernel's too: the swap waits.
#[tokio::test]
async fn a_swap_of_values_other_rows_hold_in_place_waits() {
    for (identity, code) in [(false, ""), (false, "NOT NULL"), (true, "")] {
        for action in ["", "ON UPDATE RESTRICT"] {
            for registered in [false, true] {
                let case = format!("{identity} {code} {action} {registered}");
                let swapped = codes_swapped(identity, code, action, registered, &["x", "y"]).await;
                codes_as_they_were(swapped, &case).await;
            }
        }
    }
}

/// A row that holds NULL for a while has its own value again if it cannot take the one it was
/// to have: a third row holds, on this device alone, a value one of the two needs.
#[tokio::test]
async fn a_swap_one_of_whose_rows_is_refused_leaves_no_row_without_its_value() {
    let registry = |identity: &[&str]| {
        let notes = Collection::minted("notes", "notes", "id")
            .field("place")
            .field("code");
        let notes = match identity {
            [] => notes,
            fields => notes.identity(fields),
        };
        Registry::new(vec![notes]).unwrap()
    };
    let shown = "SELECT place || ' ' || code FROM notes ORDER BY id";
    let schema =
        ["CREATE TABLE notes (id INTEGER PRIMARY KEY, place INTEGER UNIQUE, code TEXT UNIQUE)"];
    for identity in [&[][..], &["place"]] {
        // Which of the two is written first is chance.
        for refused in [1, 2] {
            let case = format!("{identity:?} {refused}");
            let mut hub = Vec::new();
            let mut peers = make(2, &schema, || registry(identity)).await;
            peers[0]
                .run("INSERT INTO notes VALUES (1, 1, 'a'), (2, 2, 'b')")
                .await;
            settle(&mut peers, &mut hub).await;
            let before = peers[1].lines(shown).await;
            peers[1].run("INSERT INTO notes VALUES (3, 3, 'q')").await;
            later();
            for sql in [
                "UPDATE notes SET place = 9 WHERE id = 1",
                "UPDATE notes SET place = 1 WHERE id = 2",
                "UPDATE notes SET place = 2 WHERE id = 1",
                &format!("UPDATE notes SET code = 'q' WHERE id = {refused}"),
            ] {
                peers[0].run(sql).await;
            }
            peers[0].push(&mut hub).await;
            let applied = peers[1].pull(&hub).await;
            assert_eq!(peers[1].lines(shown).await[..2], before[..], "{case}");
            assert_eq!(applied.waiting, 2, "{case}: {applied:?}");
            assert!(applied.touched.is_empty(), "{case}: {applied:?}");
            peers[1]
                .run("UPDATE notes SET code = 'r' WHERE id = 3")
                .await;
            let applied = peers[1].apply(&[]).await;
            assert_eq!(applied.waiting, 0, "{case}: {applied:?}");
            settle(&mut peers, &mut hub).await;
            let shown = "SELECT place || ' ' || code FROM notes ORDER BY place";
            let wanted = match refused {
                1 => ["1 b", "2 q", "3 r"],
                _ => ["1 q", "2 a", "3 r"],
            };
            assert_eq!(same_everywhere(&mut peers, shown).await, wanted, "{case}");
        }
    }
}

/// The same of a reference that is a row's identity: it was NULL to let go of the guest it named,
/// not for want of a row to name.
#[tokio::test]
async fn a_swap_of_references_one_of_whose_rows_is_refused_leaves_no_row_without_its_own() {
    let schema = [
        "CREATE TABLE guests (id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE TABLE seats (id INTEGER PRIMARY KEY, code TEXT UNIQUE,
                             guest INTEGER UNIQUE REFERENCES guests(id))",
    ];
    let shown = "SELECT s.code || ' ' || ifnull(g.name, 'nobody')
                   FROM seats s LEFT JOIN guests g ON g.id = s.guest ORDER BY s.id";
    for identity in [false, true] {
        let registry = || {
            let seats = Collection::minted("seats", "seats", "id")
                .field("code")
                .reference("guest", "guests");
            let seats = if identity {
                seats.identity(&["guest"])
            } else {
                seats
            };
            let guests = Collection::minted("guests", "guests", "id").field("name");
            Registry::new(vec![guests, seats]).unwrap()
        };
        // Which of the two is written first is chance.
        for refused in [1, 2] {
            let case = format!("{identity} {refused}");
            let mut hub = Vec::new();
            let mut peers = make(2, &schema, registry).await;
            peers[0]
                .run("INSERT INTO guests VALUES (1, 'ann'), (2, 'bob')")
                .await;
            peers[0]
                .run("INSERT INTO seats VALUES (1, 'a', 1), (2, 'b', 2)")
                .await;
            settle(&mut peers, &mut hub).await;
            let before = peers[1].lines(shown).await;
            peers[1]
                .run("INSERT INTO seats VALUES (3, 'q', NULL)")
                .await;
            later();
            for sql in [
                "UPDATE seats SET guest = NULL WHERE id = 1",
                "UPDATE seats SET guest = 1 WHERE id = 2",
                "UPDATE seats SET guest = 2 WHERE id = 1",
                &format!("UPDATE seats SET code = 'q' WHERE id = {refused}"),
            ] {
                peers[0].run(sql).await;
            }
            peers[0].push(&mut hub).await;
            let applied = peers[1].pull(&hub).await;
            assert_eq!(peers[1].lines(shown).await[..2], before[..], "{case}");
            assert_eq!(applied.waiting, 2, "{case}: {applied:?}");
            assert!(applied.touched.is_empty(), "{case}: {applied:?}");
            peers[1]
                .run("UPDATE seats SET code = 'r' WHERE id = 3")
                .await;
            let applied = peers[1].apply(&[]).await;
            assert_eq!(applied.waiting, 0, "{case}: {applied:?}");
            settle(&mut peers, &mut hub).await;
            let wanted = match refused {
                1 => ["b ann", "q bob", "r nobody"],
                _ => ["a bob", "q ann", "r nobody"],
            };
            let shown = shown.replace("ORDER BY s.id", "ORDER BY s.code");
            assert_eq!(same_everywhere(&mut peers, &shown).await, wanted, "{case}");
        }
    }
}

/// Of two new rows that name each other, one is refused for a code in use, and the other goes in
/// without its reference: it has let go of nothing, though the table's unique indexes were read.
#[tokio::test]
async fn a_new_row_stands_without_its_reference_to_one_refused_for_a_value_in_use() {
    let schema = [
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, code TEXT UNIQUE,
                                       pair INTEGER REFERENCES notes(id))",
    ];
    let registry = || {
        let notes = Collection::minted("notes", "notes", "id")
            .field("code")
            .reference("pair", "notes");
        Registry::new(vec![notes]).unwrap()
    };
    let mut hub = Vec::new();
    let mut peers = make(2, &schema, registry).await;
    // Which of a pair is tried first is chance, and only the refused one going first asks for the
    // other to be tried after the indexes were read: of eight pairs, some do.
    let pairs = 1..=8;
    for n in pairs.clone() {
        peers[1]
            .run(&format!("INSERT INTO notes VALUES ({n}, 'q{n}', NULL)"))
            .await;
        let (one, other) = (2 * n, 2 * n + 1);
        peers[0]
            .run(&format!(
                "INSERT INTO notes VALUES ({one}, 'a{n}', NULL), ({other}, 'q{n}', {one})"
            ))
            .await;
        peers[0]
            .run(&format!("UPDATE notes SET pair = {other} WHERE id = {one}"))
            .await;
    }
    peers[0].push(&mut hub).await;
    let applied = peers[1].pull(&hub).await;
    let shown = "SELECT n.code || ' ' || ifnull(p.code, 'alone') FROM notes n
                   LEFT JOIN notes p ON p.id = n.pair ORDER BY 1";
    let numbered = |lines: &[&str]| -> Vec<String> {
        let each = |line: &&str| {
            pairs
                .clone()
                .map(|n| line.replace('#', &n.to_string()))
                .collect()
        };
        lines.iter().flat_map::<Vec<_>, _>(each).collect()
    };
    let wanted = numbered(&["a# alone", "q# alone"]);
    assert_eq!(peers[1].lines(shown).await, wanted, "{applied:?}");
    peers[1]
        .run("UPDATE notes SET code = replace(code, 'q', 'r') WHERE code LIKE 'q%'")
        .await;
    let applied = peers[1].apply(&[]).await;
    assert_eq!(applied.waiting, 0, "{applied:?}");
    settle(&mut peers, &mut hub).await;
    let wanted = numbered(&["a# q#", "q# a#", "r# alone"]);
    assert_eq!(same_everywhere(&mut peers, shown).await, wanted);
}

/// One of the shelves could hold NULL for a while, but the other cannot leave the code its label
/// names.
#[tokio::test]
async fn a_swap_of_values_one_of_which_other_rows_hold_in_place_waits() {
    for action in ["", "ON UPDATE RESTRICT"] {
        for named in ["x", "y"] {
            for registered in [false, true] {
                let case = format!("{action} {named} {registered}");
                let swapped = codes_swapped(false, "", action, registered, &[named]).await;
                codes_as_they_were(swapped, &case).await;
            }
        }
    }
}

/// Rows a partial index does not hold to it may share a value. One that keeps such a value waits
/// for no other to let go of it.
#[tokio::test]
async fn a_row_outside_a_partial_index_that_keeps_a_shared_value_is_written() {
    let schema = [
        "CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, live INTEGER, tag TEXT NOT NULL UNIQUE,
                             book_id INTEGER NOT NULL UNIQUE REFERENCES things(id),
                             shelf_id INTEGER NOT NULL REFERENCES things(id))",
        "CREATE UNIQUE INDEX live_on ON notes (shelf_id) WHERE live = 1",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("things", "things", "id").field("name"),
            Collection::minted("notes", "notes", "id")
                .field("live")
                .field("tag")
                .reference("book_id", "things")
                .reference("shelf_id", "things"),
        ])
        .unwrap()
    };
    let mut hub = Vec::new();
    let mut peers = make(2, &schema, registry).await;
    peers[0]
        .run(
            "INSERT INTO things VALUES (1, 'one'), (2, 'two'), (3, 'three'), (4, 'four'), (5, 's'),
                                       (6, 't')",
        )
        .await;
    peers[0]
        .run(
            "INSERT INTO notes VALUES (1, 0, 'a', 1, 5), (2, 0, 'c', 2, 5), (3, 0, 'b', 3, 6),
                                      (4, 1, 'd', 4, 5)",
        )
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    // The first and third swap tags; the second takes the book the first leaves, and leaves the
    // shelf the first stays on.
    for sql in [
        "UPDATE notes SET tag = 'z' WHERE id = 3",
        "UPDATE notes SET tag = 'b', book_id = 6 WHERE id = 1",
        "UPDATE notes SET tag = 'a' WHERE id = 3",
        "UPDATE notes SET book_id = 1, shelf_id = 6 WHERE id = 2",
    ] {
        peers[0].run(sql).await;
    }
    peers[0].push(&mut hub).await;
    let applied = peers[1].pull(&hub).await;
    assert!(applied.held.is_empty(), "{:#?}", applied.held);
    let shown = "SELECT tag || ' ' || b.name || ' ' || s.name FROM notes
                   JOIN things b ON b.id = book_id JOIN things s ON s.id = shelf_id ORDER BY tag";
    assert_eq!(
        same_everywhere(&mut peers, shown).await,
        ["a three t", "b t s", "c one t", "d four s"]
    );
}

/// A new folder goes in with its cover NULL, the cover being a note in it, and is refused for its
/// name, which the folder that moves into it has yet to give up. That says nothing of the NULL.
#[tokio::test]
async fn a_folder_refused_for_its_name_goes_in_later_with_its_cover_null_at_first() {
    let schema = [
        "CREATE TABLE folders (id INTEGER PRIMARY KEY, name TEXT UNIQUE,
                               parent_id INTEGER REFERENCES folders(id),
                               cover_id INTEGER REFERENCES notes(id))",
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT,
                             folder_id INTEGER NOT NULL REFERENCES folders(id))",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("folders", "folders", "id")
                .field("name")
                .reference("parent_id", "folders")
                .reference("cover_id", "notes"),
            Collection::minted("notes", "notes", "id")
                .field("body")
                .reference("folder_id", "folders"),
        ])
        .unwrap()
    };
    let mut hub = Vec::new();
    let mut peers = make(2, &schema, registry).await;
    peers[0]
        .run("INSERT INTO folders VALUES (1, 'Inbox', NULL, NULL)")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    for sql in [
        "UPDATE folders SET name = 'Old' WHERE id = 1",
        "INSERT INTO folders VALUES (2, 'Inbox', NULL, NULL)",
        "INSERT INTO notes VALUES (1, 'cover', 2)",
        "UPDATE folders SET cover_id = 1 WHERE id = 2",
        "UPDATE folders SET parent_id = 2 WHERE id = 1",
    ] {
        peers[0].run(sql).await;
    }
    peers[0].push(&mut hub).await;
    let applied = peers[1].pull(&hub).await;
    assert!(applied.held.is_empty(), "{:#?}", applied.held);
    let shown = "SELECT f.name || ' in ' || COALESCE(p.name, 'none') || ' ' || COALESCE(n.body, '')
                   FROM folders f LEFT JOIN folders p ON p.id = f.parent_id
                   LEFT JOIN notes n ON n.id = f.cover_id ORDER BY f.name";
    assert_eq!(
        same_everywhere(&mut peers, shown).await,
        ["Inbox in none cover", "Old in Inbox "]
    );
}

/// A trigger of the application's that writes and then refuses what the kernel puts in a row for
/// a while keeps the swap waiting, and nothing else.
#[tokio::test]
async fn a_trigger_that_fails_on_a_value_held_for_a_while_ends_no_apply() {
    for (rules, refuses, waiting) in [
        ("", "NEW.place IS NULL OR NEW.place > 99", 2),
        ("", "NEW.place IS NULL", 0),
        ("NOT NULL", "NEW.place > 99", 2),
        // Of the two final values, one is refused.
        ("", "NEW.place = 1", 2),
        ("NOT NULL", "NEW.place = 2", 2),
    ] {
        for raise in ["ABORT", "FAIL"] {
            let case = format!("{rules} {refuses} {raise}");
            let place = format!("place INTEGER {rules} UNIQUE");
            let (mut peers, _) =
                moved(&place, "", &["UPDATE notes SET body = 'a' WHERE id = 1"]).await;
            let mut hub: Vec<Change> = peers[0].taken.clone();
            peers[1].run("CREATE TABLE log (body TEXT)").await;
            peers[1]
                .run(&format!(
                    "CREATE TRIGGER logged AFTER UPDATE OF place ON notes WHEN {refuses}
                     BEGIN INSERT INTO log VALUES (NEW.body);
                           SELECT RAISE({raise}, 'not here'); END"
                ))
                .await;
            later();
            for sql in [
                "UPDATE notes SET place = 9 WHERE id = 1",
                "UPDATE notes SET place = 1 WHERE id = 2",
                "UPDATE notes SET place = 2 WHERE id = 1",
                "UPDATE notes SET body = 'e' WHERE id = 4",
            ] {
                peers[0].run(sql).await;
            }
            let sent = peers[0].push(&mut hub).await;
            let applied = peers[1].apply(&sent).await;
            assert_eq!(applied.waiting, waiting, "{case}: {applied:?}");
            let shown = "SELECT body || ' ' || place FROM notes ORDER BY body";
            let wanted = match waiting {
                0 => ["a 2", "b 1", "c 3", "e 4"],
                _ => ["a 1", "b 2", "c 3", "e 4"],
            };
            assert_eq!(peers[1].lines(shown).await, wanted, "{case}");
            assert_eq!(peers[1].int("SELECT count(*) FROM log").await, 0, "{case}");
            peers[1].run("DROP TRIGGER logged").await;
            assert_eq!(peers[1].apply(&[]).await.waiting, 0, "{case}");
            let shown = same_everywhere(&mut peers, shown).await;
            assert_eq!(shown, ["a 2", "b 1", "c 3", "e 4"], "{case}");
        }
    }
}

/// What a trigger copies of a value the kernel gives a row for a while stays where it was copied,
/// unless the trigger passes over it.
#[tokio::test]
async fn a_history_kept_by_a_trigger_holds_the_kernels_values_unless_it_passes_over_them() {
    let rules = "place TEXT NOT NULL UNIQUE";
    let (mut peers, _) = moved(rules, "", &["UPDATE notes SET done = 1 WHERE id = 4"]).await;
    for (table, when) in [
        ("history", ""),
        ("clean", "WHEN NEW.place NOT LIKE 'fongo:%'"),
    ] {
        peers[1]
            .run(&format!("CREATE TABLE {table} (place TEXT)"))
            .await;
        peers[1]
            .run(&format!(
                "CREATE TRIGGER keep_{table} AFTER UPDATE OF place ON notes {when}
                 BEGIN INSERT INTO {table} VALUES (NEW.place); END"
            ))
            .await;
    }
    later();
    for sql in [
        "UPDATE notes SET place = 9 WHERE id = 1",
        "UPDATE notes SET place = 1 WHERE id = 2",
        "UPDATE notes SET place = 2 WHERE id = 1",
    ] {
        peers[0].run(sql).await;
    }
    let sent = peers[0].push(&mut Vec::new()).await;
    assert_eq!(peers[1].apply(&sent).await.waiting, 0);
    let kept = "SELECT place FROM clean ORDER BY place";
    assert_eq!(peers[1].lines(kept).await, ["1", "2"]);
    let own = "SELECT count(*) FROM history WHERE place LIKE 'fongo:%'";
    assert_eq!(peers[1].int(own).await, 1);
    let left = "SELECT count(*) FROM notes WHERE place LIKE 'fongo:%'";
    assert_eq!(peers[1].int(left).await, 0);
}

/// The plan compares values exactly: a swap under a collation is written where the values are the
/// same, and waits where one row takes what another holds in other letter case.
#[tokio::test]
async fn a_swap_of_values_equal_only_by_a_collation_waits() {
    for (taken, waiting) in [("a", 0), ("A", 2)] {
        let swap = [
            "UPDATE notes SET place = 'a' WHERE id = 1",
            "UPDATE notes SET place = 'b' WHERE id = 2",
        ];
        let (mut peers, _) = moved("place TEXT UNIQUE COLLATE NOCASE", "", &swap).await;
        later();
        for sql in [
            "UPDATE notes SET place = 'c' WHERE id = 1",
            &format!("UPDATE notes SET place = '{taken}' WHERE id = 2"),
            "UPDATE notes SET place = 'b' WHERE id = 1",
        ] {
            peers[0].run(sql).await;
        }
        let sent = peers[0].push(&mut Vec::new()).await;
        let applied = peers[1].apply(&sent).await;
        assert_eq!(applied.waiting, waiting, "{taken}: {applied:?}");
        let places = "SELECT place FROM notes WHERE body IN ('a', 'b') ORDER BY body";
        let wanted = if waiting > 0 { ["a", "b"] } else { ["b", "a"] };
        assert_eq!(peers[1].lines(places).await, wanted, "{taken}");
    }
}

/// The new shelf needs the old one's name, the book the new shelf, and the old shelf cannot go
/// before the book has moved, so the new shelf goes in under a name of the kernel's own.
#[tokio::test]
async fn a_book_moves_to_a_new_shelf_that_takes_the_required_name_of_the_old() {
    let schema = [
        "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE)",
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT,
                             shelf_id INTEGER NOT NULL REFERENCES shelves(id) ON DELETE CASCADE)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("shelves", "shelves", "id").field("name"),
            Collection::minted("books", "books", "id")
                .field("title")
                .owner("shelf_id", "shelves"),
        ])
        .unwrap()
    };
    let shown = "SELECT title || ' on ' || name FROM books JOIN shelves ON shelves.id = shelf_id";
    let mut hub = Vec::new();
    let mut peers = make(2, &schema, registry).await;
    peers[0].run("INSERT INTO shelves VALUES (1, 'read')").await;
    peers[0]
        .run("INSERT INTO books VALUES (1, 'Emma', 1)")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    for sql in [
        "INSERT INTO shelves VALUES (2, 'temporary')",
        "UPDATE books SET shelf_id = 2",
        "DELETE FROM shelves WHERE id = 1",
        "UPDATE shelves SET name = 'read'",
    ] {
        peers[0].run(sql).await;
    }
    peers[0].push(&mut hub).await;
    let old = peers[1].gid("shelves", 1).await;
    peers[1]
        .run(
            "CREATE TRIGGER refuse BEFORE UPDATE OF name ON shelves
             BEGIN SELECT RAISE(ABORT, 'not here'); END",
        )
        .await;
    let applied = peers[1].pull(&hub).await;
    assert_eq!(applied.waiting, 3, "{applied:?}");
    assert!(applied.touched.is_empty(), "{applied:?}");
    assert_eq!(peers[1].lines(shown).await, ["Emma on read"]);
    assert_eq!(peers[1].gid("shelves", 1).await, old);
    peers[1].run("DROP TRIGGER refuse").await;
    let applied = peers[1].apply(&[]).await;
    assert!(applied.held.is_empty(), "{:#?}", applied.held);
    assert_eq!(same_everywhere(&mut peers, shown).await, ["Emma on read"]);
    assert_eq!(peers[1].int("SELECT count(*) FROM shelves").await, 1);
}

// What a deletion clears by itself.

fn boxed_things() -> Registry {
    Registry::new(vec![
        Collection::minted("boxes", "boxes", "id").field("name"),
        Collection::minted("things", "things", "id")
            .field("name")
            .reference("box_id", "boxes"),
    ])
    .unwrap()
}

const BOXED_THINGS: [&str; 2] = [
    "CREATE TABLE boxes (id INTEGER PRIMARY KEY, name TEXT)",
    "CREATE TABLE things (
        id INTEGER PRIMARY KEY,
        name TEXT,
        box_id INTEGER REFERENCES boxes(id) ON DELETE SET NULL)",
];

const PLACES: &str = "SELECT t.name || ' in ' || COALESCE(b.name, 'none')
                        FROM things t LEFT JOIN boxes b ON b.id = t.box_id ORDER BY t.name";

/// Two peers with a cup and a jug in the box 'old', of which the second has since moved the cup
/// to the box 'new' and sent nothing yet.
async fn cup_moved_elsewhere() -> (Vec<Peer>, Vec<Change>) {
    let mut hub = Vec::new();
    let mut peers = make(2, &BOXED_THINGS, boxed_things).await;
    peers[0]
        .run("INSERT INTO boxes VALUES (1, 'old'), (2, 'new')")
        .await;
    peers[0]
        .run("INSERT INTO things VALUES (1, 'cup', 1), (2, 'jug', 1)")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[1]
        .run(
            "UPDATE things SET box_id = (SELECT id FROM boxes WHERE name = 'new')
              WHERE name = 'cup'",
        )
        .await;
    later();
    (peers, hub)
}

#[tokio::test]
async fn deleting_a_box_does_not_undo_an_earlier_move_out_of_it() {
    let (mut peers, mut hub) = cup_moved_elsewhere().await;
    peers[0].run("DELETE FROM boxes WHERE name = 'old'").await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, PLACES).await,
        ["cup in new", "jug in none"]
    );
}

/// The row, its image and the deletion collected with it are the same as where SQLite cleared
/// the reference: only the box, still there as the cup left it, tells the two apart.
#[tokio::test]
async fn a_thing_taken_out_of_a_box_just_before_the_box_is_deleted_stays_out() {
    let (mut peers, mut hub) = cup_moved_elsewhere().await;
    peers[0]
        .run("UPDATE things SET box_id = NULL WHERE name = 'cup'")
        .await;
    peers[0].run("DELETE FROM boxes WHERE name = 'old'").await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, PLACES).await,
        ["cup in none", "jug in none"]
    );
}

/// A box replaced at its own key is the same box, edited, yet SQLite clears what named it while
/// no row is there: that a reference's target was missing as it was cleared does not say that
/// the target is deleted.
#[tokio::test]
async fn things_a_replaced_box_let_go_of_are_let_go_everywhere() {
    let mut hub = Vec::new();
    let mut peers = make(2, &BOXED_THINGS, boxed_things).await;
    peers[0].run("INSERT INTO boxes VALUES (1, 'old')").await;
    peers[0]
        .run("INSERT INTO things VALUES (1, 'cup', 1)")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[0]
        .run("REPLACE INTO boxes VALUES (1, 'renamed')")
        .await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(same_everywhere(&mut peers, PLACES).await, ["cup in none"]);
    let names = "SELECT name FROM boxes";
    assert_eq!(same_everywhere(&mut peers, names).await, ["renamed"]);
}

/// SQLite removes a row for a conflict without running its delete triggers, unless recursive
/// triggers are on, so nothing says why what named it was cleared, and the NULL is sent.
#[tokio::test]
async fn a_thing_whose_box_another_box_replaced_is_sent_as_in_none() {
    let schema = [
        "CREATE TABLE boxes (id INTEGER PRIMARY KEY, name TEXT UNIQUE)",
        BOXED_THINGS[1],
    ];
    for (recursive, nulls) in [("OFF", 1), ("ON", 0)] {
        let mut hub = Vec::new();
        let mut peers = make(2, &schema, boxed_things).await;
        peers[0]
            .run(&format!("PRAGMA recursive_triggers = {recursive}"))
            .await;
        peers[0].run("INSERT INTO boxes VALUES (1, 'old')").await;
        peers[0]
            .run("INSERT INTO things VALUES (1, 'cup', 1)")
            .await;
        settle(&mut peers, &mut hub).await;
        later();
        peers[0].run("REPLACE INTO boxes VALUES (2, 'old')").await;
        let sent = peers[0].push(&mut hub).await;
        assert_eq!(boxes_set(&sent), nulls, "{recursive}: {sent:#?}");
        settle(&mut peers, &mut hub).await;
        assert_eq!(same_everywhere(&mut peers, PLACES).await, ["cup in none"]);
    }
}

/// Whether anything in `sent` sets a thing's box.
fn boxes_set(sent: &[Change]) -> usize {
    sent.iter().filter(|c| c.field == "box_id").count()
}

/// The deletion alone says that the things are in no box. The other device clears the reference
/// itself, with capture quiet, as it applies the deletion, and has nothing to send either.
#[tokio::test]
async fn things_left_by_a_deleted_box_are_in_none_everywhere_and_nobody_sends_it() {
    let mut hub = Vec::new();
    let mut peers = make(3, &BOXED_THINGS, boxed_things).await;
    peers[0]
        .run("INSERT INTO boxes VALUES (1, 'old'), (2, 'new')")
        .await;
    peers[0]
        .run("INSERT INTO things VALUES (1, 'cup', 1), (2, 'jug', 1)")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[0].run("DELETE FROM boxes WHERE name = 'old'").await;
    let sent = peers[0].push(&mut hub).await;
    assert_eq!(sent.len(), 1, "{sent:#?}");
    let applied = peers[1].pull(&hub).await;
    assert!(applied.held.is_empty(), "{applied:#?}");
    assert!(peers[1].push(&mut hub).await.is_empty());
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, PLACES).await,
        ["cup in none", "jug in none"]
    );
}

/// A move made elsewhere stands whichever side of the deletion its clock falls, and whichever of
/// the two arrives first at a device that made neither.
#[tokio::test]
async fn a_move_made_as_the_old_box_is_deleted_stands_whichever_came_first() {
    for moved_first in [true, false] {
        for deletion_first in [true, false] {
            let mut hub = Vec::new();
            let mut peers = make(3, &BOXED_THINGS, boxed_things).await;
            peers[0]
                .run("INSERT INTO boxes VALUES (1, 'old'), (2, 'new')")
                .await;
            peers[0]
                .run("INSERT INTO things VALUES (1, 'cup', 1), (2, 'jug', 1)")
                .await;
            settle(&mut peers, &mut hub).await;
            let (mut deletion, mut moved) = (Vec::new(), Vec::new());
            for moving in [moved_first, !moved_first] {
                later();
                if moving {
                    peers[1]
                        .run(
                            "UPDATE things SET box_id = (SELECT id FROM boxes WHERE name = 'new')
                              WHERE name = 'cup'",
                        )
                        .await;
                    moved = peers[1].push(&mut hub).await;
                } else {
                    peers[0].run("DELETE FROM boxes WHERE name = 'old'").await;
                    deletion = peers[0].push(&mut hub).await;
                }
            }
            assert_eq!((boxes_set(&deletion), boxes_set(&moved)), (0, 1));
            if deletion_first {
                peers[2].apply(&deletion).await;
                peers[2].apply(&moved).await;
            } else {
                peers[2].apply(&moved).await;
                peers[2].apply(&deletion).await;
            }
            settle(&mut peers, &mut hub).await;
            assert_eq!(
                same_everywhere(&mut peers, PLACES).await,
                ["cup in new", "jug in none"],
                "moved first {moved_first}, deletion first {deletion_first}"
            );
        }
    }
}

/// SQLite gives a new row the id of the one just deleted, where that was the greatest.
#[tokio::test]
async fn a_move_stands_where_another_box_has_taken_the_deleted_ones_id() {
    let (mut peers, mut hub) = cup_moved_elsewhere().await;
    peers[0].run("DELETE FROM boxes WHERE name = 'old'").await;
    peers[0].run("INSERT INTO boxes VALUES (1, 'next')").await;
    let sent = peers[0].push(&mut hub).await;
    assert_eq!(boxes_set(&sent), 0, "{sent:#?}");
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, PLACES).await,
        ["cup in new", "jug in none"]
    );
}

/// A mark says one thing of all the writes to its row: once the application has written the row,
/// before the deletion or after it, everything the row holds is sent. So a reference it cleared
/// itself is, though SQLite then cleared another in the same row and both targets are gone.
#[tokio::test]
async fn a_reference_cleared_by_hand_is_sent_beside_one_its_target_took_along() {
    let schema = [
        BOXED_THINGS[0],
        "CREATE TABLE things (
            id INTEGER PRIMARY KEY,
            name TEXT,
            box_id INTEGER REFERENCES boxes(id) ON DELETE SET NULL,
            spare_id INTEGER REFERENCES boxes(id) ON DELETE SET NULL)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("boxes", "boxes", "id").field("name"),
            Collection::minted("things", "things", "id")
                .field("name")
                .reference("box_id", "boxes")
                .reference("spare_id", "boxes"),
        ])
        .unwrap()
    };
    let by_hand = "UPDATE things SET spare_id = NULL";
    let delete = |name| format!("DELETE FROM boxes WHERE name = '{name}'");
    for writes in [
        [by_hand.to_string(), delete("old"), delete("spare")],
        [delete("old"), by_hand.to_string(), delete("spare")],
    ] {
        let mut hub = Vec::new();
        let mut peers = make(2, &schema, registry).await;
        peers[0]
            .run("INSERT INTO boxes VALUES (1, 'old'), (2, 'spare'), (3, 'new')")
            .await;
        peers[0]
            .run("INSERT INTO things VALUES (1, 'cup', 1, 2)")
            .await;
        settle(&mut peers, &mut hub).await;
        later();
        peers[1]
            .run("UPDATE things SET spare_id = (SELECT id FROM boxes WHERE name = 'new')")
            .await;
        later();
        for sql in &writes {
            peers[0].run(sql).await;
        }
        settle(&mut peers, &mut hub).await;
        let rows = "SELECT name || ' ' || (box_id IS NULL) || (spare_id IS NULL) FROM things";
        assert_eq!(
            same_everywhere(&mut peers, rows).await,
            ["cup 11"],
            "{writes:?}"
        );
    }
}

const SPARE_BOXES: [&str; 2] = [
    BOXED_THINGS[0],
    "CREATE TABLE things (
        id INTEGER PRIMARY KEY,
        name TEXT,
        box_id INTEGER REFERENCES boxes(id) ON DELETE SET NULL,
        spare_id INTEGER REFERENCES boxes(id) ON DELETE SET NULL)",
];

fn spare_boxes() -> Registry {
    Registry::new(vec![
        Collection::minted("boxes", "boxes", "id").field("name"),
        Collection::minted("things", "things", "id")
            .field("name")
            .reference("box_id", "boxes")
            .reference("spare_id", "boxes"),
    ])
    .unwrap()
}

/// A row that names two boxes, or one twice, is written once for each reference SQLite clears, in
/// one deletion or in several: all of them only followed the deletions.
#[tokio::test]
async fn a_thing_that_loses_both_its_boxes_sends_nothing_of_it() {
    for (spare, deletions) in [
        (2, vec!["DELETE FROM boxes"]),
        (1, vec!["DELETE FROM boxes WHERE id = 1"]),
        (
            2,
            vec![
                "DELETE FROM boxes WHERE id = 1",
                "DELETE FROM boxes WHERE id = 2",
            ],
        ),
    ] {
        let mut hub = Vec::new();
        let mut peers = make(2, &SPARE_BOXES, spare_boxes).await;
        peers[0]
            .run("INSERT INTO boxes VALUES (1, 'old'), (2, 'spare')")
            .await;
        peers[0]
            .run(&format!("INSERT INTO things VALUES (1, 'cup', 1, {spare})"))
            .await;
        settle(&mut peers, &mut hub).await;
        for sql in &deletions {
            peers[0].run(sql).await;
        }
        let sent = peers[0].push(&mut hub).await;
        assert!(sent.iter().all(|c| c.field == DELETED), "{sent:#?}");
        settle(&mut peers, &mut hub).await;
        let rows = "SELECT name || ' ' || (box_id IS NULL) || (spare_id IS NULL) FROM things";
        assert_eq!(same_everywhere(&mut peers, rows).await, ["cup 11"]);
    }
}

/// A trigger of the application's that skips a deletion runs after the kernel has marked that one
/// began. What the application clears by hand from then on is its edit all the same, whether the
/// box is deleted for good next, or with another the thing was in, or after a collect in steps
/// that took the mark of the skipped deletion alone.
#[tokio::test]
async fn a_thing_taken_out_of_a_box_whose_deletion_was_skipped_stays_out() {
    for (stepped, deletions) in [
        (false, vec!["DELETE FROM boxes WHERE name = 'old'"]),
        (true, vec!["DELETE FROM boxes WHERE name = 'old'"]),
        (
            false,
            vec![
                "DELETE FROM boxes WHERE name = 'spare'",
                "DELETE FROM boxes WHERE name = 'old'",
            ],
        ),
        (
            true,
            vec![
                "DELETE FROM boxes WHERE name = 'old'",
                "DELETE FROM boxes WHERE name = 'spare'",
            ],
        ),
    ] {
        let mut hub = Vec::new();
        let mut peers = make(2, &SPARE_BOXES, spare_boxes).await;
        peers[0]
            .run("INSERT INTO boxes VALUES (1, 'old'), (2, 'spare'), (3, 'new')")
            .await;
        peers[0]
            .run("INSERT INTO things VALUES (1, 'cup', 1, 2)")
            .await;
        settle(&mut peers, &mut hub).await;
        later();
        peers[1]
            .run("UPDATE things SET box_id = (SELECT id FROM boxes WHERE name = 'new')")
            .await;
        later();
        // SQLite runs the trigger made last first: the kernel's is laid again after this one.
        peers[0]
            .run(
                "CREATE TRIGGER kept BEFORE DELETE ON boxes
                 WHEN EXISTS (SELECT 1 FROM things WHERE box_id = OLD.id)
                 BEGIN SELECT RAISE(IGNORE); END",
            )
            .await;
        peers[0]
            .run("DROP TRIGGER \"fongo_boxes$leaving_ad\"")
            .await;
        let a = &mut peers[0];
        a.replica.install(&mut a.conn).await.unwrap();
        a.run("DELETE FROM boxes WHERE name = 'old'").await;
        assert_eq!(a.int("SELECT count(*) FROM boxes").await, 3);
        let begun = "SELECT count(*) FROM fongo_dirty WHERE cleared < 0";
        assert_eq!(a.int(begun).await, 1);
        a.run("UPDATE things SET box_id = NULL").await;
        if stepped {
            let step = a.replica.collect_step(&mut a.conn, 1).await.unwrap();
            assert_eq!((step.rows, step.more), (1, true), "{step:?}");
        }
        for sql in &deletions {
            a.run(sql).await;
        }
        settle(&mut peers, &mut hub).await;
        let rows = "SELECT name || ' ' || (box_id IS NULL) FROM things";
        assert_eq!(
            same_everywhere(&mut peers, rows).await,
            ["cup 1"],
            "stepped {stepped}, {deletions:?}"
        );
    }
}

/// Lays `trigger` of the application's and then the kernel's before a box goes, which SQLite so
/// runs first: it runs the trigger made last first.
async fn behind_the_kernels(p: &mut Peer, trigger: &str) {
    p.run(trigger).await;
    p.run("DROP TRIGGER \"fongo_boxes$leaving_ad\"").await;
    p.replica.install(&mut p.conn).await.unwrap();
}

/// A removal takes along only what cleared references to the row it removes. A box whose deletion
/// was skipped stays marked as going, and what a trigger of the application's takes out of it
/// while another box goes is an edit: the box is there. So it is whether the two deletions are two
/// statements, or one, or one stopped part of the way, or one within the other.
#[tokio::test]
async fn a_thing_taken_out_of_a_box_that_stayed_as_another_went_stays_out() {
    let take_out = "UPDATE things SET box_id = NULL WHERE box_id = 1;";
    for (way, spared, nested, deletions) in [
        (
            "two statements",
            "IGNORE",
            "",
            vec![
                "DELETE FROM boxes WHERE id = 1",
                "DELETE FROM boxes WHERE id = 2",
            ],
        ),
        (
            "one statement",
            "IGNORE",
            "",
            vec!["DELETE FROM boxes WHERE id IN (1, 2)"],
        ),
        (
            "a statement that fails",
            "FAIL, 'spared'",
            "",
            vec![
                "DELETE FROM boxes WHERE id = 1",
                "DELETE FROM boxes WHERE id = 2",
            ],
        ),
        (
            "one within the other",
            "IGNORE",
            "DELETE FROM boxes WHERE id = 1;",
            vec!["DELETE FROM boxes WHERE id = 2"],
        ),
    ] {
        let mut hub = Vec::new();
        let mut peers = make(2, &BOXED_THINGS, boxed_things).await;
        peers[0]
            .run("INSERT INTO boxes VALUES (1, 'old'), (2, 'spare'), (3, 'new')")
            .await;
        peers[0]
            .run("INSERT INTO things VALUES (1, 'cup', 1)")
            .await;
        settle(&mut peers, &mut hub).await;
        later();
        peers[1]
            .run("UPDATE things SET box_id = (SELECT id FROM boxes WHERE name = 'new')")
            .await;
        later();
        let a = &mut peers[0];
        a.run("CREATE TABLE spared (id INTEGER)").await;
        a.run("INSERT INTO spared VALUES (1)").await;
        behind_the_kernels(
            a,
            &format!(
                "CREATE TRIGGER spare BEFORE DELETE ON boxes
                 WHEN OLD.id IN (SELECT id FROM spared) BEGIN SELECT RAISE({spared}); END"
            ),
        )
        .await;
        behind_the_kernels(
            a,
            &format!(
                "CREATE TRIGGER take_out BEFORE DELETE ON boxes WHEN OLD.id = 2
                 BEGIN {nested} {take_out} END"
            ),
        )
        .await;
        for sql in deletions {
            let done = sqlx::query(sql).execute(&mut a.conn).await;
            let fails = spared != "IGNORE" && sql.ends_with("id = 1");
            assert_eq!(done.is_err(), fails, "{way}: {done:?}");
        }
        assert_eq!(a.lines(PLACES).await, ["cup in none"], "{way}");
        assert_eq!(a.int("SELECT count(*) FROM boxes").await, 2, "{way}");
        a.run("DELETE FROM spared").await;
        a.run("DELETE FROM boxes WHERE id = 1").await;
        let sent = a.push(&mut hub).await;
        assert_eq!(boxes_set(&sent), 1, "{way}: {sent:#?}");
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, PLACES).await,
            ["cup in none"],
            "{way}"
        );
    }
}

/// A trigger of the application's made after the kernel's runs before the one that records a
/// deletion, and may have put another box at the id by then. The things that name it are in the
/// new box, and what is taken out of that is an edit.
#[tokio::test]
async fn a_thing_taken_out_of_a_box_its_deletion_made_again_stays_out() {
    for (taken_out, place) in [(false, "cup in inbox"), (true, "cup in none")] {
        let (mut peers, mut hub) = cup_moved_elsewhere().await;
        let a = &mut peers[0];
        a.run(
            "CREATE TRIGGER inbox AFTER DELETE ON boxes WHEN OLD.id = 1
             BEGIN INSERT INTO boxes VALUES (1, 'inbox'); END",
        )
        .await;
        a.run("PRAGMA foreign_keys = OFF").await;
        a.run("DELETE FROM boxes WHERE id = 1").await;
        if taken_out {
            a.run("UPDATE things SET box_id = NULL").await;
        }
        a.run("DROP TRIGGER inbox").await;
        a.run("PRAGMA foreign_keys = ON").await;
        let sent = a.push(&mut hub).await;
        assert_eq!(boxes_set(&sent), 2, "taken out {taken_out}: {sent:#?}");
        let gone = sent
            .iter()
            .filter(|c| c.field == DELETED && c.value == Value::Int(1))
            .count();
        assert_eq!(gone, 1, "{sent:#?}");
        settle(&mut peers, &mut hub).await;
        let jug = place.replace("cup", "jug");
        assert_eq!(
            same_everywhere(&mut peers, PLACES).await,
            [place, jug.as_str()]
        );
        assert_eq!(
            same_everywhere(&mut peers, "SELECT name FROM boxes ORDER BY name").await,
            ["inbox", "new"]
        );
    }
}

/// A limit: with foreign keys on, SQLite clears what named the box before such a trigger puts
/// another at its id, and once one is there the kernel's cannot tell those NULLs from edits. They
/// are sent, and undo a move made earlier elsewhere.
#[tokio::test]
async fn a_box_its_deletion_made_again_has_the_nulls_it_left_sent_as_edits() {
    let (mut peers, mut hub) = cup_moved_elsewhere().await;
    let a = &mut peers[0];
    a.run(
        "CREATE TRIGGER inbox AFTER DELETE ON boxes WHEN OLD.id = 1
         BEGIN INSERT INTO boxes VALUES (1, 'inbox'); END",
    )
    .await;
    a.run("DELETE FROM boxes WHERE id = 1").await;
    a.run("DROP TRIGGER inbox").await;
    let sent = a.push(&mut hub).await;
    assert_eq!(boxes_set(&sent), 2, "{sent:#?}");
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, PLACES).await,
        ["cup in none", "jug in none"]
    );
}

/// A limit: `RAISE(FAIL)` keeps what its statement did so far and runs nothing more of it. From a
/// trigger that runs before the kernel's, it leaves the box gone and nothing that says so but the
/// mark that a deletion began, as one that was skipped leaves too, so the NULLs are sent as edits.
#[tokio::test]
async fn a_deletion_failed_once_the_box_is_gone_has_the_nulls_it_left_sent_as_edits() {
    let (mut peers, mut hub) = cup_moved_elsewhere().await;
    let a = &mut peers[0];
    a.run(
        "CREATE TRIGGER failing AFTER DELETE ON boxes
         BEGIN SELECT RAISE(FAIL, 'too late'); END",
    )
    .await;
    let deleted = sqlx::query("DELETE FROM boxes WHERE id = 1")
        .execute(&mut a.conn)
        .await;
    assert!(deleted.is_err());
    assert_eq!(a.int("SELECT count(*) FROM boxes WHERE id = 1").await, 0);
    a.run("DROP TRIGGER failing").await;
    let sent = a.push(&mut hub).await;
    assert_eq!(boxes_set(&sent), 2, "{sent:#?}");
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, PLACES).await,
        ["cup in none", "jug in none"]
    );
}

/// Where the rows that name a deleted row are of its own table, one may itself be marked as going,
/// by a deletion that was skipped. What the application then clears in it is its edit, and what
/// the deletion of the row it names clears reads the same everywhere.
#[tokio::test]
async fn a_branch_whose_own_deletion_was_skipped_loses_its_parent() {
    let schema = ["CREATE TABLE boxes (
        id INTEGER PRIMARY KEY,
        name TEXT,
        box_id INTEGER REFERENCES boxes(id) ON DELETE SET NULL)"];
    let nested = || {
        Registry::new(vec![
            Collection::minted("boxes", "boxes", "id")
                .field("name")
                .reference("box_id", "boxes"),
        ])
        .unwrap()
    };
    for by_hand in [false, true] {
        let mut hub = Vec::new();
        let mut peers = make(2, &schema, nested).await;
        peers[0]
            .run("INSERT INTO boxes VALUES (1, 'old', NULL), (2, 'new', NULL), (3, 'cup', 1)")
            .await;
        settle(&mut peers, &mut hub).await;
        later();
        if by_hand {
            peers[1]
                .run(
                    "UPDATE boxes SET box_id = (SELECT id FROM boxes WHERE name = 'new')
                      WHERE name = 'cup'",
                )
                .await;
            later();
        }
        let a = &mut peers[0];
        behind_the_kernels(
            a,
            "CREATE TRIGGER spare BEFORE DELETE ON boxes WHEN OLD.id = 3
             BEGIN SELECT RAISE(IGNORE); END",
        )
        .await;
        a.run("DELETE FROM boxes WHERE id = 3").await;
        if by_hand {
            a.run("UPDATE boxes SET box_id = NULL WHERE id = 3").await;
        }
        a.run("DELETE FROM boxes WHERE id = 1").await;
        a.run("DROP TRIGGER spare").await;
        let sent = a.push(&mut hub).await;
        // The mark of the skipped deletion ends as any write to the row does, so the NULL is sent.
        assert_eq!(boxes_set(&sent), 1, "by hand {by_hand}: {sent:#?}");
        settle(&mut peers, &mut hub).await;
        let rows = "SELECT b.name || ' in ' || COALESCE(p.name, 'none')
                      FROM boxes b LEFT JOIN boxes p ON p.id = b.box_id ORDER BY 1";
        assert_eq!(
            same_everywhere(&mut peers, rows).await,
            ["cup in none", "new in none"],
            "by hand {by_hand}"
        );
    }
}

/// SQLite may delete what a box holds, and what that holds, before it clears the other references
/// to the box or after, by which table was made first. Either way it all follows the one deletion,
/// also in a thing that names several of the rows that went.
#[tokio::test]
async fn a_box_deleted_with_all_it_holds_sends_deletions_alone() {
    let boxes = "CREATE TABLE boxes (id INTEGER PRIMARY KEY, name TEXT)";
    let drawers = "CREATE TABLE drawers (
        id INTEGER PRIMARY KEY,
        name TEXT,
        box_id INTEGER REFERENCES boxes(id) ON DELETE CASCADE)";
    let trays = "CREATE TABLE trays (
        id INTEGER PRIMARY KEY,
        name TEXT,
        drawer_id INTEGER REFERENCES drawers(id) ON DELETE CASCADE)";
    let things = "CREATE TABLE things (
        id INTEGER PRIMARY KEY,
        name TEXT,
        box_id INTEGER REFERENCES boxes(id) ON DELETE SET NULL,
        drawer_id INTEGER REFERENCES drawers(id) ON DELETE SET NULL,
        tray_id INTEGER REFERENCES trays(id) ON DELETE SET NULL)";
    let registry = || {
        Registry::new(vec![
            Collection::minted("boxes", "boxes", "id").field("name"),
            Collection::minted("drawers", "drawers", "id")
                .field("name")
                .owner("box_id", "boxes"),
            Collection::minted("trays", "trays", "id")
                .field("name")
                .owner("drawer_id", "drawers"),
            Collection::minted("things", "things", "id")
                .field("name")
                .reference("box_id", "boxes")
                .reference("drawer_id", "drawers")
                .reference("tray_id", "trays"),
        ])
        .unwrap()
    };
    for schema in [
        [boxes, drawers, trays, things],
        [things, boxes, drawers, trays],
        [things, trays, drawers, boxes],
        [drawers, things, boxes, trays],
    ] {
        let mut hub = Vec::new();
        let mut peers = make(2, &schema, registry).await;
        peers[0]
            .run("INSERT INTO boxes VALUES (1, 'old'), (2, 'new')")
            .await;
        peers[0]
            .run("INSERT INTO drawers VALUES (1, 'top', 1), (2, 'low', 1)")
            .await;
        peers[0]
            .run("INSERT INTO trays VALUES (1, 'left', 1), (2, 'right', 2)")
            .await;
        peers[0]
            .run(
                "INSERT INTO things VALUES (1, 'cup', 1, NULL, NULL), (2, 'jug', NULL, 1, NULL),
                                           (3, 'mug', NULL, NULL, 1), (4, 'pan', 2, 1, NULL),
                                           (5, 'pot', 1, 1, NULL), (6, 'tin', 1, NULL, 1),
                                           (7, 'urn', NULL, 1, 1), (8, 'wok', 1, 1, 1),
                                           (9, 'yam', 1, 2, 2)",
            )
            .await;
        settle(&mut peers, &mut hub).await;
        later();
        peers[1]
            .run(
                "UPDATE things SET box_id = (SELECT id FROM boxes WHERE name = 'new')
                  WHERE name <> 'pan'",
            )
            .await;
        later();
        peers[0].run("DELETE FROM boxes WHERE id = 1").await;
        let sent = peers[0].push(&mut hub).await;
        assert!(
            sent.iter().all(|c| c.field == DELETED),
            "{schema:?}: {sent:#?}"
        );
        assert_eq!(sent.len(), 5, "{schema:?}: {sent:#?}");
        settle(&mut peers, &mut hub).await;
        let rows = "SELECT t.name || ' in ' || COALESCE(b.name, 'none')
                           || (t.drawer_id IS NULL) || (t.tray_id IS NULL)
                      FROM things t LEFT JOIN boxes b ON b.id = t.box_id ORDER BY t.name";
        assert_eq!(
            same_everywhere(&mut peers, rows).await,
            [
                "cup", "jug", "mug", "pan", "pot", "tin", "urn", "wok", "yam"
            ]
            .map(|thing| format!("{thing} in new11")),
            "{schema:?}"
        );
    }
}

/// A box may go while another does, by a trigger of the application's, and be spared in that. What
/// the trigger then takes out of it is an edit, in a thing the outer deletion cleared as well.
#[tokio::test]
async fn a_thing_taken_out_of_a_box_spared_within_anothers_deletion_stays_out() {
    let mut hub = Vec::new();
    let mut peers = make(2, &SPARE_BOXES, spare_boxes).await;
    peers[0]
        .run("INSERT INTO boxes VALUES (1, 'old'), (2, 'spare'), (3, 'new')")
        .await;
    peers[0]
        .run("INSERT INTO things VALUES (1, 'cup', 1, 2)")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[1]
        .run("UPDATE things SET spare_id = (SELECT id FROM boxes WHERE name = 'new')")
        .await;
    later();
    let a = &mut peers[0];
    behind_the_kernels(
        a,
        "CREATE TRIGGER kept BEFORE DELETE ON boxes WHEN OLD.id = 2
         BEGIN SELECT RAISE(IGNORE); END",
    )
    .await;
    a.run(
        "CREATE TRIGGER take_out AFTER DELETE ON boxes WHEN OLD.id = 1
         BEGIN DELETE FROM boxes WHERE id = 2; UPDATE things SET spare_id = NULL; END",
    )
    .await;
    a.run("DELETE FROM boxes WHERE id = 1").await;
    assert_eq!(a.int("SELECT count(*) FROM boxes").await, 2);
    a.run("DROP TRIGGER kept").await;
    a.run("DELETE FROM boxes WHERE id = 2").await;
    let sent = a.push(&mut hub).await;
    assert!(sent.iter().any(|c| c.field == "spare_id"), "{sent:#?}");
    settle(&mut peers, &mut hub).await;
    let rows = "SELECT name || (box_id IS NULL) || (spare_id IS NULL) FROM things";
    assert_eq!(same_everywhere(&mut peers, rows).await, ["cup11"]);
}

/// A box made at the id of a deleted one is another box: a thing put in it and taken out of it by
/// hand was edited, though that box is deleted too before anything is collected, or after.
#[tokio::test]
async fn a_thing_taken_out_of_a_box_made_again_and_deleted_again_stays_out() {
    for collected in [false, true] {
        let (mut peers, mut hub) = cup_moved_elsewhere().await;
        let a = &mut peers[0];
        a.run("DELETE FROM boxes WHERE id = 1").await;
        a.run("INSERT INTO boxes VALUES (1, 'again')").await;
        a.run("UPDATE things SET box_id = 1 WHERE name = 'cup'")
            .await;
        if collected {
            settle(&mut peers, &mut hub).await;
            later();
            peers[1]
                .run(
                    "UPDATE things SET box_id = (SELECT id FROM boxes WHERE name = 'new')
                      WHERE name = 'cup'",
                )
                .await;
            later();
        }
        let a = &mut peers[0];
        a.run("UPDATE things SET box_id = NULL WHERE name = 'cup'")
            .await;
        a.run("DELETE FROM boxes WHERE id = 1").await;
        let sent = a.push(&mut hub).await;
        assert_eq!(boxes_set(&sent), 1, "collected {collected}: {sent:#?}");
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, PLACES).await,
            ["cup in none", "jug in none"],
            "collected {collected}"
        );
    }
}

/// A deletion rolled back leaves nothing that says the box went: what is taken out of it after is
/// an edit, whether the box stays or is deleted then.
#[tokio::test]
async fn a_thing_taken_out_of_a_box_whose_deletion_was_rolled_back_stays_out() {
    for deleted in [false, true] {
        let (mut peers, mut hub) = cup_moved_elsewhere().await;
        let a = &mut peers[0];
        for sql in [
            "BEGIN",
            "SAVEPOINT tried",
            "DELETE FROM boxes WHERE id = 1",
            "ROLLBACK TO tried",
            "RELEASE tried",
            "UPDATE things SET box_id = NULL WHERE name = 'cup'",
        ] {
            a.run(sql).await;
        }
        if deleted {
            a.run("DELETE FROM boxes WHERE id = 1").await;
        }
        a.run("COMMIT").await;
        let sent = a.push(&mut hub).await;
        assert_eq!(boxes_set(&sent), 1, "deleted {deleted}: {sent:#?}");
        settle(&mut peers, &mut hub).await;
        let jug = if deleted { "jug in none" } else { "jug in old" };
        assert_eq!(
            same_everywhere(&mut peers, PLACES).await,
            ["cup in none", jug],
            "deleted {deleted}"
        );
    }
}

/// What cleared a reference before the upgrade is not known, so it is sent, as it was before.
#[tokio::test]
async fn marks_made_before_an_upgrade_send_the_references_they_hold_cleared() {
    let (mut peers, mut hub) = cup_moved_elsewhere().await;
    peers[0].run("DELETE FROM boxes WHERE name = 'old'").await;
    let a = &mut peers[0];
    support::uncleared_marks(&mut a.conn).await;
    a.replica.install(&mut a.conn).await.unwrap();
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, PLACES).await,
        ["cup in none", "jug in none"]
    );
    // From the upgrade on, a deletion takes its references along.
    peers[0].run("INSERT INTO boxes VALUES (7, 'late')").await;
    peers[0].run("UPDATE things SET box_id = 7").await;
    settle(&mut peers, &mut hub).await;
    peers[0].run("DELETE FROM boxes WHERE id = 7").await;
    let sent = peers[0].push(&mut hub).await;
    assert_eq!(sent.len(), 1, "{sent:#?}");
}

/// Boxes of one name are one, but a deleted box is one with none: the things the deletion took out
/// do not come back with a box made after it, though the merge still says they were in the old one.
#[tokio::test]
async fn things_a_deleted_box_let_go_of_stay_out_of_one_made_again_under_its_name() {
    let named = || {
        Registry::new(vec![
            Collection::minted("boxes", "boxes", "id")
                .field("name")
                .identity(&["name"]),
            Collection::minted("things", "things", "id")
                .field("name")
                .reference("box_id", "boxes"),
        ])
        .unwrap()
    };
    let schema = [
        "CREATE TABLE boxes (id INTEGER PRIMARY KEY, name TEXT UNIQUE)",
        BOXED_THINGS[1],
    ];
    // Made again before the deletion is collected, after it, and by a device that heard of it.
    let mut found = Vec::new();
    for made in 0..3 {
        let mut hub = Vec::new();
        let mut peers = make(2, &schema, named).await;
        peers[0]
            .run("INSERT INTO boxes VALUES (1, 'old'), (2, 'new')")
            .await;
        peers[0]
            .run("INSERT INTO things VALUES (1, 'cup', 1)")
            .await;
        settle(&mut peers, &mut hub).await;
        later();
        peers[0].run("DELETE FROM boxes WHERE name = 'old'").await;
        if made > 0 {
            peers[0].push(&mut hub).await;
        }
        later();
        if made == 2 {
            settle(&mut peers, &mut hub).await;
            later();
            peers[1].run("INSERT INTO boxes VALUES (9, 'old')").await;
        } else {
            peers[0].run("INSERT INTO boxes VALUES (9, 'old')").await;
        }
        settle(&mut peers, &mut hub).await;
        found.push(same_everywhere(&mut peers, PLACES).await);
    }
    assert_eq!(found, [["cup in none"], ["cup in none"], ["cup in none"]]);
}

/// With foreign keys off, a box deleted and another made at its id leave the things naming the
/// new one, though nobody wrote them: that is sent, and holds everywhere.
#[tokio::test]
async fn things_naming_a_box_made_at_the_id_of_a_deleted_one_are_sent_as_in_the_new_one() {
    let mut hub = Vec::new();
    let mut peers = make(2, &BOXED_THINGS, boxed_things).await;
    peers[0].run("INSERT INTO boxes VALUES (1, 'old')").await;
    peers[0]
        .run("INSERT INTO things VALUES (1, 'cup', 1)")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[0].run("PRAGMA foreign_keys = OFF").await;
    peers[0].run("DELETE FROM boxes").await;
    peers[0].run("INSERT INTO boxes VALUES (1, 'next')").await;
    let sent = peers[0].push(&mut hub).await;
    assert_eq!(boxes_set(&sent), 1, "{sent:#?}");
    settle(&mut peers, &mut hub).await;
    assert_eq!(same_everywhere(&mut peers, PLACES).await, ["cup in next"]);
}

/// Two boxes made apart under one name are one, and deleting it deletes only what the device that
/// did it knew of. The other's box stands for both, so what was in the deleted one is in it, on the
/// device that deleted it too.
#[tokio::test]
async fn things_in_a_deleted_box_are_in_the_one_made_elsewhere_under_its_name() {
    let named = || {
        Registry::new(vec![
            Collection::minted("boxes", "boxes", "id")
                .field("name")
                .identity(&["name"]),
            Collection::minted("things", "things", "id")
                .field("name")
                .reference("box_id", "boxes"),
        ])
        .unwrap()
    };
    let schema = [
        "CREATE TABLE boxes (id INTEGER PRIMARY KEY, name TEXT UNIQUE)",
        BOXED_THINGS[1],
    ];
    let mut hub = Vec::new();
    let mut peers = make(2, &schema, named).await;
    peers[0].run("INSERT INTO boxes VALUES (1, 'old')").await;
    peers[0]
        .run("INSERT INTO things VALUES (1, 'cup', 1)")
        .await;
    peers[0].push(&mut hub).await;
    later();
    peers[1].run("INSERT INTO boxes VALUES (5, 'old')").await;
    peers[1].pull(&hub).await;
    peers[1].push(&mut hub).await;
    later();
    peers[0].run("DELETE FROM boxes WHERE name = 'old'").await;
    let sent = peers[0].push(&mut hub).await;
    assert_eq!(sent.len(), 1, "{sent:#?}");
    assert_eq!(sent[0].field, DELETED);
    assert_eq!(peers[0].lines(PLACES).await, ["cup in none"]);
    settle(&mut peers, &mut hub).await;
    assert_eq!(same_everywhere(&mut peers, PLACES).await, ["cup in old"]);
    let boxes = "SELECT name FROM boxes";
    assert_eq!(same_everywhere(&mut peers, boxes).await, ["old"]);
}
