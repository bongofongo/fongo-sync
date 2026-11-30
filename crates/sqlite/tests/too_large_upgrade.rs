//! A registry upgrade that declares a field over values already in its column, under a recorded
//! limit: a row holding a value too large to send is held back, not recorded, and arrives once
//! shortened; every other row's value is adopted as before.

mod support;

use fongo_sync_sqlite::core::{Change, Value};
use fongo_sync_sqlite::{Collection, Registry, Replica};
use support::peer::{Peer, same_everywhere, settle};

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
