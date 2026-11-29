//! A row whose pending write holds a change too large for any envelope the server takes is held
//! back whole by every collect of a replica that knows the limit, and taken whole once it fits.

mod support;

use fongo_sync_sqlite::core::{Change, Value};
use fongo_sync_sqlite::{Collection, Error, FileRef, Refusal, Registry, Replica, TooLarge};
use sqlx::SqliteConnection;
use support::peer::Peer;

const SCHEMA: &[&str] = &[
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, isbn TEXT, cover BLOB)",
    "CREATE TABLE notes (
        id INTEGER PRIMARY KEY,
        book_id INTEGER REFERENCES books(id) ON DELETE CASCADE,
        body TEXT)",
];

const MAX: u64 = 400;

fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("isbn")
            .file("cover")
            .identity(&["isbn"]),
        Collection::minted("notes", "notes", "id")
            .owner("book_id", "books")
            .field("body"),
    ])
    .unwrap()
}

async fn peer() -> Peer {
    let mut peer = Peer::new(SCHEMA, registry()).await;
    peer.replica = Replica::new(registry()).with_max_envelope(Some(MAX));
    peer.checking = false;
    peer
}

fn long() -> String {
    "x".repeat(500)
}

/// What the outbox holds, acknowledged.
async fn sent(replica: &Replica, conn: &mut SqliteConnection) -> Vec<Change> {
    let outbox = replica.outbox(conn, u32::MAX).await.unwrap();
    replica.acknowledge(conn, outbox.through).await.unwrap();
    outbox.changes
}

fn names(too_large: &[TooLarge]) -> Vec<(&str, &str, &str)> {
    too_large
        .iter()
        .map(|t| (t.collection.as_str(), t.key.as_str(), t.field.as_str()))
        .collect()
}

#[tokio::test]
async fn a_collect_holds_the_row_back_whole_until_it_fits() {
    let mut a = peer().await;
    let replica = a.replica.clone();
    let c = &mut a.conn;
    support::peer::later();
    sqlx::query("INSERT INTO books (title, isbn, cover) VALUES (?1, 'a', ?2)")
        .bind(long())
        .bind(FileRef::of(&[1; 3]).encode())
        .execute(&mut *c)
        .await
        .unwrap();
    sqlx::query("INSERT INTO books (title) VALUES ('Middlemarch')")
        .execute(&mut *c)
        .await
        .unwrap();
    let collected = replica.collect_reported(c).await.unwrap();
    assert_eq!(names(&collected.too_large), [("books", "[1]", "title")]);
    assert!(collected.too_large[0].bytes as u64 > MAX);
    assert_eq!(collected.too_large[0].max, MAX);
    assert!(collected.files.added.is_empty(), "{:?}", collected.files);
    assert_eq!(replica.uncollected_rows(c, 10).await.unwrap(), 1);
    let out = sent(&replica, c).await;
    assert!(
        out.iter()
            .all(|ch| ch.value != Value::Text("a".into()) && ch.field != "cover"),
        "{out:?}"
    );
    assert!(replica.files_to_claim(c).await.unwrap().is_empty());
    // Applying nothing collects too, and reports it again.
    let applied = replica.apply(c, &[]).await.unwrap();
    assert_eq!(names(&applied.too_large), [("books", "[1]", "title")]);
    // A replica that knows no limit takes it, as before.
    assert_eq!(Replica::new(registry()).max_envelope(), None);

    sqlx::query("UPDATE books SET title = 'Romola' WHERE id = 1")
        .execute(&mut *c)
        .await
        .unwrap();
    let collected = replica.collect_reported(c).await.unwrap();
    assert!(collected.too_large.is_empty());
    assert_eq!(collected.files.added, [FileRef::of(&[1; 3])]);
    let out = sent(&replica, c).await;
    let fields: Vec<&str> = out.iter().map(|ch| ch.field.as_str()).collect();
    assert!(
        ["title", "isbn", "cover"]
            .iter()
            .all(|f| fields.contains(f)),
        "{out:?}"
    );
}

/// A row held back takes part in no declaration and no merge by identity, and a resend sends
/// nothing of its pending write.
#[tokio::test]
async fn a_row_held_for_its_size_is_neither_declared_nor_resent() {
    let mut a = peer().await;
    let replica = a.replica.clone();
    let c = &mut a.conn;
    for sql in [
        "INSERT INTO books (title, isbn) VALUES ('Middlemarch', 'a')",
        "INSERT INTO books (title) VALUES ('Romola')",
    ] {
        sqlx::query(sql).execute(&mut *c).await.unwrap();
    }
    replica.collect(c).await.unwrap();
    sent(&replica, c).await;
    sqlx::query("INSERT INTO books (title, isbn) VALUES (?1, 'a')")
        .bind(long())
        .execute(&mut *c)
        .await
        .unwrap();
    sqlx::query("UPDATE books SET title = ?1 WHERE id = 2")
        .bind(long())
        .execute(&mut *c)
        .await
        .unwrap();
    // The new row shares an identity with book 1, but is merged with nothing while held.
    let refused = replica.declare_same(c, "books", "[1]", "[3]").await;
    assert!(
        matches!(refused, Err(Error::Refused(Refusal::NotShown { .. }))),
        "{refused:?}"
    );
    assert_eq!(replica.uncollected_rows(c, 10).await.unwrap(), 2);
    let resent = replica.resend(c).await.unwrap();
    let out = sent(&replica, c).await;
    assert_eq!(out.len(), resent);
    assert!(
        out.iter().all(|ch| ch.value != Value::Text(long())),
        "{out:?}"
    );
    let shown: Vec<String> =
        sqlx::query_scalar("SELECT CAST(length(title) AS TEXT) FROM books ORDER BY id")
            .fetch_all(&mut *c)
            .await
            .unwrap();
    assert_eq!(shown, ["11", "500", "500"]);

    // Declaring the row sent before whose edit is held keeps that edit held.
    let declared = replica
        .declare_same(c, "books", "[1]", "[2]")
        .await
        .unwrap();
    assert_eq!(declared.kept, "[1]");
    let out = sent(&replica, c).await;
    assert!(
        out.iter().all(|ch| ch.value != Value::Text(long())),
        "{out:?}"
    );

    sqlx::query("UPDATE books SET title = 'Felix Holt' WHERE id = 3")
        .execute(&mut *c)
        .await
        .unwrap();
    let collected = replica.collect_reported(c).await.unwrap();
    assert!(collected.too_large.is_empty(), "{collected:?}");
    assert_eq!(replica.uncollected_rows(c, 10).await.unwrap(), 0);
    let titles: Vec<String> = sqlx::query_scalar("SELECT title FROM books ORDER BY id")
        .fetch_all(&mut *c)
        .await
        .unwrap();
    assert_eq!(titles.len(), 1, "{titles:?}");
}
