//! Rows that wait behind a row held back for its size, because they name it as a new row: what
//! the application wrote to them is kept through applies, and arrives, dated when it is
//! collected at last, once the held row fits.

mod support;

use fongo_sync_sqlite::core::{Change, Value};
use fongo_sync_sqlite::{Collection, Registry};
use support::peer::{Peer, later, same_everywhere, settle};

const SCHEMA: &[&str] = &[
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)",
    "CREATE TABLE notes (
        id INTEGER PRIMARY KEY,
        book_id INTEGER REFERENCES books(id) ON DELETE CASCADE,
        body TEXT,
        tag TEXT)",
];

const MAX: u64 = 400;

fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id").field("title"),
        Collection::minted("notes", "notes", "id")
            .owner("book_id", "books")
            .field("body")
            .field("tag")
            .identity(&["tag"]),
    ])
    .unwrap()
}

fn long() -> String {
    "x".repeat(500)
}

const NOTES: &str = "SELECT COALESCE(b.title, '?') || ': ' || n.body || ' ' || COALESCE(n.tag, '-')
    FROM notes n LEFT JOIN books b ON b.id = n.book_id ORDER BY 1";

/// Two devices on one recorded limit, holding book 1 and note 1 on it.
async fn pair() -> (Vec<Peer>, Vec<Change>) {
    let mut peers = vec![
        Peer::new(SCHEMA, registry()).await,
        Peer::new(SCHEMA, registry()).await,
    ];
    for p in peers.iter_mut() {
        p.checking = false;
        p.replica
            .record_max_envelope(&mut p.conn, Some(MAX))
            .await
            .unwrap();
    }
    let mut hub = Vec::new();
    peers[0]
        .run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    peers[0]
        .run("INSERT INTO notes (book_id, body) VALUES (1, 'first')")
        .await;
    settle(&mut peers, &mut hub).await;
    (peers, hub)
}

fn no_long(hub: &[Change]) {
    assert!(
        hub.iter()
            .all(|ch| !matches!(&ch.value, Value::Text(t) if t.len() > 400))
    );
}

/// B writes first, `b_sql`; A later moves note 1 onto a new book titled `title` and writes it
/// with `a_sql`. Once A's book is short, both devices agree, and their rows are returned.
async fn moved_after(b_sql: &[&str], a_sql: &str, title: &str) -> Vec<String> {
    moved_after_setup(&[], b_sql, a_sql, title).await
}

/// [`moved_after`], with A writing `setup` first, settled on both devices.
async fn moved_after_setup(
    setup: &[&str],
    b_sql: &[&str],
    a_sql: &str,
    title: &str,
) -> Vec<String> {
    let (mut peers, mut hub) = pair().await;
    for sql in setup {
        peers[0].run(sql).await;
    }
    settle(&mut peers, &mut hub).await;
    later();
    for sql in b_sql {
        peers[1].run(sql).await;
    }
    later();
    peers[0]
        .run(&format!("INSERT INTO books (title) VALUES ('{title}')"))
        .await;
    peers[0].run(a_sql).await;
    peers[0].push(&mut hub).await;
    peers[1].push(&mut hub).await;
    peers[0].pull(&hub).await;
    settle(&mut peers, &mut hub).await;
    no_long(&hub);
    peers[0]
        .run("UPDATE books SET title = 'Romola' WHERE length(title) > 400")
        .await;
    settle(&mut peers, &mut hub).await;
    no_long(&hub);
    same_everywhere(&mut peers, NOTES).await
}

/// The note's later edit wins over B's earlier one, held or not.
#[tokio::test]
async fn a_note_waiting_behind_a_held_book_keeps_its_edit() {
    let b = ["UPDATE notes SET body = 'from B'"];
    let a = "UPDATE notes SET book_id = 2, body = 'from A'";
    let ordinary = moved_after(&b, a, "Romola").await;
    assert_eq!(ordinary, ["Romola: from A -"]);
    assert_eq!(moved_after(&b, a, &long()).await, ordinary);
}

/// B moved the note to another book first; A's later move wins, held or not.
#[tokio::test]
async fn a_note_waiting_behind_a_held_book_keeps_its_move() {
    let b = [
        "INSERT INTO books (title) VALUES ('Felix Holt')",
        "UPDATE notes SET book_id = (SELECT max(id) FROM books)",
    ];
    let a = "UPDATE notes SET book_id = (SELECT max(id) FROM books), body = 'from A'";
    let ordinary = moved_after(&b, a, "Romola").await;
    assert_eq!(ordinary, ["Romola: from A -"]);
    assert_eq!(moved_after(&b, a, &long()).await, ordinary);
}

/// B makes another note the same, by identity, as note 1, so the two merge on A, which gives up
/// one of its two rows, note 1's in some trials. A's later move and edit of note 1, waiting behind
/// its held book, survives the merge either way.
#[tokio::test]
async fn a_note_waiting_behind_a_held_book_survives_a_merge_from_elsewhere() {
    let setup = [
        "UPDATE notes SET tag = 't'",
        "INSERT INTO notes (book_id, body) VALUES (1, 'second')",
    ];
    let b = ["UPDATE notes SET tag = 't' WHERE body = 'second'"];
    let a = "UPDATE notes SET book_id = 2, body = 'from A' WHERE id = 1";
    for _ in 0..16 {
        let ordinary = moved_after_setup(&setup, &b, a, "Romola").await;
        assert_eq!(ordinary, ["Romola: from A t"]);
        assert_eq!(moved_after_setup(&setup, &b, a, &long()).await, ordinary);
    }
}
