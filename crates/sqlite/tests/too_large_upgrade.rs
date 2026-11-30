//! A registry upgrade that declares a field over values already in its column, under a recorded
//! limit, does not hold back a row whose value is too large to send: it adopts it, and the
//! device's sync stops with `ChangeTooLarge`. These tests show what holding such a row would
//! have to get right, and are ignored while the upgrade does not hold.

mod support;

use fongo_sync_sqlite::core::{Change, Value};
use fongo_sync_sqlite::{Collection, Registry, Replica};
use support::peer::{Peer, later, same_everywhere, settle};

const SCHEMA: &[&str] =
    &["CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, status TEXT, finished TEXT)"];

const MAX: u64 = 400;

fn before() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id").field("title"),
    ])
    .unwrap()
}

/// `status` and `finished` declared, alone or as a set that changes together.
fn after(together: bool) -> Registry {
    let books = Collection::minted("books", "books", "id")
        .field("title")
        .field("status")
        .field("finished");
    let books = if together {
        books.together(&["status", "finished"])
    } else {
        books
    };
    Registry::new(vec![books]).unwrap()
}

fn no_long(hub: &[Change]) {
    assert!(
        hub.iter()
            .all(|ch| !matches!(&ch.value, Value::Text(t) if t.len() > 400)),
        "a long value was sent"
    );
}

const BOOKS: &str = "SELECT title || ' ' || COALESCE(status, '-') || ' ' || COALESCE(finished, '-')
    FROM books ORDER BY 1";

#[tokio::test]
#[ignore = "a registry upgrade declaring a field over a value too long to send stops the device's sync until the value is shortened"]
async fn an_upgrade_declaring_a_field_over_a_long_value_holds_the_row_back() {
    for together in [false, true] {
        let mut peers = vec![
            Peer::new(SCHEMA, before()).await,
            Peer::new(SCHEMA, before()).await,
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
            .run("INSERT INTO books (title) VALUES ('Middlemarch'), ('Romola')")
            .await;
        settle(&mut peers, &mut hub).await;
        peers[0]
            .run(&format!(
                "UPDATE books SET status = '{}', finished = '1871' WHERE title = 'Middlemarch'",
                "x".repeat(500)
            ))
            .await;
        peers[0]
            .run("UPDATE books SET status = 'read', finished = '1863' WHERE title = 'Romola'")
            .await;
        let a = &mut peers[0];
        a.replica = Replica::new(after(together));
        let installed = a.replica.install_reported(&mut a.conn).await.unwrap();
        let held: Vec<_> = installed
            .too_large
            .iter()
            .map(|t| (t.collection.as_str(), t.field.as_str()))
            .collect();
        assert_eq!(held, [("books", "status")], "together {together}");
        peers[1].upgrade(after(together)).await;
        settle(&mut peers, &mut hub).await;
        no_long(&hub);
        assert_eq!(
            peers[1].lines(BOOKS).await,
            ["Middlemarch - -", "Romola read 1863"],
            "together {together}"
        );
        peers[0]
            .run("UPDATE books SET status = 'read' WHERE length(status) > 400")
            .await;
        settle(&mut peers, &mut hub).await;
        no_long(&hub);
        assert_eq!(
            same_everywhere(&mut peers, BOOKS).await,
            ["Middlemarch read 1871", "Romola read 1863"],
            "together {together}"
        );
        for p in peers.iter_mut() {
            assert_eq!(
                p.replica.uncollected_rows(&mut p.conn, 10).await.unwrap(),
                0
            );
        }
    }
}

/// Under `before`, A writes `isbn` and `year`, and a title of its own when `pending`; B upgrades
/// first and writes year 1871; A upgrades, declaring both over what it found, and later shortens
/// `isbn`. Both devices then agree, and their row is returned.
async fn found_beside(isbn: String, pending: bool) -> Vec<String> {
    let schema =
        &["CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, isbn TEXT, year TEXT)"][..];
    let v2 = || {
        Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field("title")
                .field("isbn")
                .field("year"),
        ])
        .unwrap()
    };
    let mut peers = vec![
        Peer::new(schema, before()).await,
        Peer::new(schema, before()).await,
    ];
    for p in peers.iter_mut() {
        p.checking = false;
        p.replica
            .record_max_envelope(&mut p.conn, Some(MAX))
            .await
            .unwrap();
    }
    let mut hub: Vec<Change> = Vec::new();
    peers[0]
        .run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    settle(&mut peers, &mut hub).await;
    peers[0]
        .run(&format!("UPDATE books SET isbn = '{isbn}', year = '1999'"))
        .await;
    if pending {
        peers[0]
            .run("UPDATE books SET title = 'Middlemarch, A'")
            .await;
    }
    later();
    peers[1].upgrade(v2()).await;
    peers[1].run("UPDATE books SET year = '1871'").await;
    peers[1].push(&mut hub).await;
    later();
    peers[0].upgrade(v2()).await;
    peers[0].pull(&hub).await;
    settle(&mut peers, &mut hub).await;
    peers[0]
        .run("UPDATE books SET isbn = 'isbn-a' WHERE length(isbn) > 400")
        .await;
    settle(&mut peers, &mut hub).await;
    same_everywhere(
        &mut peers,
        "SELECT title || ' ' || COALESCE(isbn, '-') || ' ' || COALESCE(year, '-') FROM books",
    )
    .await
}

/// A value found at an upgrade is the oldest write, so B's later year wins over A's found one,
/// whether or not A's `isbn` is too long to send.
#[tokio::test]
#[ignore = "if the upgrade held the row, a found field would be dated by the reader's later write"]
async fn a_found_value_held_with_a_long_one_stays_the_oldest_write() {
    for pending in [false, true] {
        let ordinary = found_beside("isbn-short".into(), pending).await;
        let held = found_beside("x".repeat(500), pending).await;
        let year = |rows: &[String]| rows[0].rsplit(' ').next().unwrap().to_string();
        assert_eq!(year(&ordinary), "1871", "pending {pending}");
        assert_eq!(year(&held), year(&ordinary), "pending {pending}");
    }
}
