//! Two records made one: what each replica shows, keeps and reports, whatever else was written
//! meanwhile and in whatever order it arrives. Every apply and collect is checked against the
//! reference model, and every settled replica must show its view.

mod support;

use fongo_sync_sqlite::core::{Change, Strategy};
use fongo_sync_sqlite::{Collection, Registry, Touched};
use support::peer::{Peer, later, make, same_everywhere, settle};

const SCHEMA: &[&str] = &[
    "CREATE TABLE books (
        id INTEGER PRIMARY KEY,
        title TEXT,
        isbn TEXT UNIQUE,
        pages INTEGER,
        status TEXT,
        finished INTEGER)",
    "CREATE TABLE notes (
        id INTEGER PRIMARY KEY,
        book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
        body TEXT)",
    "CREATE TABLE loans (
        id INTEGER PRIMARY KEY,
        book_id INTEGER REFERENCES books(id) ON DELETE SET NULL,
        borrower TEXT)",
    // A book is read at one place at a time.
    "CREATE TABLE readings (
        id INTEGER PRIMARY KEY,
        book_id INTEGER NOT NULL UNIQUE REFERENCES books(id) ON DELETE CASCADE,
        page INTEGER)",
    "CREATE TABLE tags (
        book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
        tag TEXT NOT NULL,
        PRIMARY KEY (book_id, tag))",
    "CREATE TABLE settings (key TEXT NOT NULL PRIMARY KEY, value TEXT)",
    // Kept on each device alone: where its reader is in a book, and the books on its own shelf,
    // which may not be removed while shelved.
    "CREATE TABLE positions (
        book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
        page INTEGER)",
    "CREATE TABLE shelf (book_id INTEGER NOT NULL REFERENCES books(id))",
];

fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("isbn")
            .field_with("pages", Strategy::Max)
            .field("status")
            .field("finished")
            .together(&["status", "finished"])
            .identity(&["isbn"])
            .local_dependent("positions", "book_id"),
        Collection::minted("notes", "notes", "id")
            .owner("book_id", "books")
            .field("body"),
        Collection::minted("loans", "loans", "id")
            .reference("book_id", "books")
            .field("borrower"),
        Collection::minted("readings", "readings", "id")
            .owner("book_id", "books")
            .field("page"),
        Collection::natural("tags", "tags", &["book_id", "tag"])
            .owner("book_id", "books")
            .field("tag"),
        Collection::natural("settings", "settings", &["key"])
            .field("key")
            .field("value"),
    ])
    .unwrap()
}

/// What every replica must show alike: each book by title, and what names it by its title.
const ROWS: &str = "
    SELECT 'book ' || COALESCE(title, '-') FROM books
    UNION ALL SELECT 'note ' || n.body || ' on ' || b.title
      FROM notes n JOIN books b ON b.id = n.book_id
    UNION ALL SELECT 'loan to ' || l.borrower || ' of ' || COALESCE(b.title, '-')
      FROM loans l LEFT JOIN books b ON b.id = l.book_id
    UNION ALL SELECT 'reading at ' || r.page || ' of ' || b.title
      FROM readings r JOIN books b ON b.id = r.book_id
    UNION ALL SELECT 'tag ' || t.tag || ' on ' || b.title
      FROM tags t JOIN books b ON b.id = t.book_id
    ORDER BY 1";

/// Two books on every peer, the second to be folded into the first, each known by a note on it.
async fn two_books(peers: &mut [Peer], hub: &mut Vec<Change>) {
    peers[0]
        .run("INSERT INTO books (id, title) VALUES (1, 'Middlemarch'), (2, 'Middlemarch')")
        .await;
    peers[0]
        .run("INSERT INTO notes (book_id, body) VALUES (1, 'kept'), (2, 'folded')")
        .await;
    settle(peers, hub).await;
}

/// The local id of the book the note `body` is on.
async fn book_of(peer: &mut Peer, body: &str) -> i64 {
    peer.int(&format!("SELECT book_id FROM notes WHERE body = '{body}'"))
        .await
}

/// The local id of the only book.
async fn only_book(peer: &mut Peer) -> i64 {
    assert_eq!(peer.int("SELECT count(*) FROM books").await, 1);
    peer.int("SELECT id FROM books").await
}

/// Every book a note or loan names, and every book a position names, is the only book.
async fn all_name_the_only_book(peer: &mut Peer) -> i64 {
    let book = only_book(peer).await;
    for sql in [
        "SELECT count(*) FROM notes WHERE book_id <> (SELECT id FROM books)",
        "SELECT count(*) FROM loans WHERE book_id IS NOT (SELECT id FROM books)",
        "SELECT count(*) FROM positions WHERE book_id <> (SELECT id FROM books)",
    ] {
        assert_eq!(peer.int(sql).await, 0, "{sql}");
    }
    book
}

fn key(id: i64) -> String {
    format!("[{id}]")
}

fn listed<'t>(touched: &'t [Touched], collection: &str, id: i64) -> Option<&'t Touched> {
    touched
        .iter()
        .find(|t| t.collection == collection && t.key == key(id))
}

// The loss a delete and a move make.

/// How an application folds one record into another without the kernel's help: it moves the
/// children and deletes the record. What another replica adds to it meanwhile is lost.
#[tokio::test]
async fn folding_by_moving_and_deleting_loses_what_another_replica_added_meanwhile() {
    let mut hub = Vec::new();
    let mut peers = make(2, SCHEMA, registry).await;
    two_books(&mut peers, &mut hub).await;
    let x = book_of(&mut peers[1], "folded").await;
    peers[1]
        .run(&format!(
            "INSERT INTO notes (book_id, body) VALUES ({x}, 'added')"
        ))
        .await;
    peers[1]
        .run(&format!(
            "INSERT INTO loans (book_id, borrower) VALUES ({x}, 'Dorothea')"
        ))
        .await;
    peers[1].push(&mut hub).await;
    peers[0]
        .run("UPDATE notes SET book_id = 1 WHERE book_id = 2")
        .await;
    peers[0].run("DELETE FROM books WHERE id = 2").await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, ROWS).await,
        [
            "book Middlemarch",
            "loan to Dorothea of -",
            "note folded on Middlemarch",
            "note kept on Middlemarch",
        ]
    );
}

// What follows the row kept, and what is reported, on a replica that finds two records to be
// one by an identity.

/// Positions, kept on each device alone, follow the book kept on a replica that finds two
/// records to be one by an identity, as they always have; what it reports names the row kept
/// beside the row removed, under one id, though nothing in the row kept changed.
#[tokio::test]
async fn a_merge_by_identity_reports_the_row_kept_beside_the_row_removed() {
    let mut hub = Vec::new();
    let mut peers = make(3, SCHEMA, registry).await;
    peers[0]
        .run("INSERT INTO books (title, isbn) VALUES ('Middlemarch', 'x')")
        .await;
    peers[0].push(&mut hub).await;
    peers[1]
        .run("INSERT INTO books (title, isbn) VALUES ('Middlemarch', 'y')")
        .await;
    peers[1].push(&mut hub).await;
    peers[2].pull(&hub).await;
    peers[2]
        .run("INSERT INTO positions SELECT id, id * 10 FROM books")
        .await;
    later();
    // The book of the larger id takes the other's isbn, so the row kept, the other's, is left
    // as it was.
    let (x, y) = (
        peers[0].gid("books", 1).await,
        peers[1].gid("books", 1).await,
    );
    let (larger, isbn) = if x < y { (1, 'x') } else { (0, 'y') };
    peers[larger]
        .run(&format!("UPDATE books SET isbn = '{isbn}'"))
        .await;
    peers[larger].push(&mut hub).await;
    let applied = peers[2].pull(&hub).await;
    let kept = all_name_the_only_book(&mut peers[2]).await;
    let ids: Vec<&Touched> = applied
        .touched
        .iter()
        .filter(|t| t.collection == "books")
        .collect();
    let k = listed(&applied.touched, "books", kept).unwrap_or_else(|| panic!("{ids:?}"));
    let r = ids
        .iter()
        .find(|t| t.deleted)
        .unwrap_or_else(|| panic!("{ids:?}"));
    assert!(!k.deleted);
    assert_eq!(k.gid, r.gid);
    assert_eq!(
        peers[2]
            .lines("SELECT count(*) || ' ' || count(DISTINCT book_id) FROM positions")
            .await,
        ["2 1"]
    );
    settle(&mut peers, &mut hub).await;
    same_everywhere(&mut peers, ROWS).await;
}
