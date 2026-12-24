//! Registry upgrades under a known envelope limit. A pending adoption keeps the
//! clock it received at the upgrade, even across reopen and later local edits.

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
    let applied = peers[0].pull(&hub).await;
    assert_eq!(applied.too_large.len(), usize::from(isbn.len() > 400));
    settle(&mut peers, &mut hub).await;
    no_long(&hub);
    if isbn.len() > 400 {
        assert!(!hub.iter().any(|ch| ch.value == Value::Text("1999".into())));
        assert_eq!(
            peers[1].lines("SELECT title FROM books").await,
            ["Middlemarch"]
        );
        peers[0].upgrade_in_steps(v2(), 1).await;
    }
    peers[0]
        .run("UPDATE books SET isbn = 'isbn-a' WHERE length(isbn) > 400")
        .await;
    settle(&mut peers, &mut hub).await;
    no_long(&hub);
    let year = hub
        .iter()
        .find(|ch| ch.value == Value::Text("1999".into()))
        .unwrap();
    assert_eq!(year.clock.wall_ms, 0);
    if pending {
        let edit = hub
            .iter()
            .find(|ch| ch.value == Value::Text("Middlemarch, A".into()))
            .unwrap();
        assert!(edit.clock.wall_ms > 0);
    }
    same_everywhere(
        &mut peers,
        "SELECT title || ' ' || COALESCE(isbn, '-') || ' ' || COALESCE(year, '-') FROM books",
    )
    .await
}

/// A value found at an upgrade is the oldest write, so B's later year wins over A's found one,
/// whether or not A's `isbn` is too long to send.
#[tokio::test]
async fn a_found_value_held_with_a_long_one_stays_the_oldest_write() {
    for pending in [false, true] {
        let ordinary = found_beside("isbn-short".into(), pending).await;
        let held = found_beside("x".repeat(500), pending).await;
        let year = |rows: &[String]| rows[0].rsplit(' ').next().unwrap().to_string();
        assert_eq!(year(&ordinary), "1871", "pending {pending}");
        assert_eq!(year(&held), year(&ordinary), "pending {pending}");
    }
}

/// The newly declared fields each fit alone. Holding the set keeps the
/// ordinary title edit on the same row back too.
#[tokio::test]
async fn a_set_held_across_reopen_is_adopted_at_its_exact_limit() {
    let mut p = Peer::new(SCHEMA, before()).await;
    p.checking = false;
    let mut hub = Vec::new();
    p.run("INSERT INTO books (title) VALUES ('before')").await;
    p.push(&mut hub).await;
    p.run(&format!(
        "UPDATE books SET title = 'after', status = '{}', finished = '{}'",
        "s".repeat(110),
        "f".repeat(110)
    ))
    .await;
    p.replica = Replica::new(after(true)).with_max_envelope(Some(MAX));
    let held = p.replica.install_step(&mut p.conn, 1).await.unwrap();
    assert_eq!(held.too_large.len(), 1);
    assert_eq!(held.too_large[0].field, "status");
    let bytes = held.too_large[0].bytes;
    assert!(bytes > MAX as usize);
    assert_eq!(held.produced, 0);
    p.replica = Replica::new(after(true));
    assert_eq!(
        p.replica
            .install_reported(&mut p.conn)
            .await
            .unwrap()
            .too_large,
        held.too_large
    );
    assert!(p.push_in_steps(&mut hub, 1).await.is_empty());
    p.replica
        .record_max_envelope(&mut p.conn, Some(bytes as u64 - 1))
        .await
        .unwrap();
    assert!(p.push(&mut hub).await.is_empty());
    p.replica
        .record_max_envelope(&mut p.conn, Some(bytes as u64))
        .await
        .unwrap();
    let sent = p.push_in_steps(&mut hub, 1).await;
    assert_eq!(sent.len(), 3);
    let set: Vec<_> = sent.into_iter().filter(|c| c.field != "title").collect();
    assert_eq!(set.len(), 2);
    assert_eq!(set[0].clock, set[1].clock);
    assert_eq!(set[0].clock.wall_ms, 0);
    let sealed = |changes: &[Change]| {
        fongo_sync_protocol::sealed_len(fongo_sync_protocol::encode_batch(changes).len())
    };
    assert_eq!(sealed(&set), bytes);
    assert!(
        set.iter()
            .all(|c| sealed(std::slice::from_ref(c)) <= MAX as usize)
    );
    assert!(p.push(&mut hub).await.is_empty());
}

/// A second upgrade adds a field and groups it with a previously deferred
/// value. There is no register for the first value yet.
#[tokio::test]
async fn redrawing_a_set_while_one_of_its_fields_is_held_keeps_that_value() {
    let mut p = Peer::new(SCHEMA, before()).await;
    p.checking = false;
    let mut hub = Vec::new();
    p.run("INSERT INTO books (title) VALUES ('Emma')").await;
    p.push(&mut hub).await;
    let status = "x".repeat(500);
    p.run(&format!(
        "UPDATE books SET status = '{status}', finished = '1815'"
    ))
    .await;
    p.replica
        .record_max_envelope(&mut p.conn, Some(MAX))
        .await
        .unwrap();
    p.upgrade(
        Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field("title")
                .field("status"),
        ])
        .unwrap(),
    )
    .await;
    assert!(p.push(&mut hub).await.is_empty());
    p.upgrade(after(true)).await;
    assert!(p.push(&mut hub).await.is_empty());
    assert_eq!(p.int("SELECT length(status) FROM books").await, 500);
    p.replica
        .record_max_envelope(&mut p.conn, None)
        .await
        .unwrap();
    let sent = p.push(&mut hub).await;
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0].clock, sent[1].clock);
    assert!(sent.iter().any(|c| c.value == Value::Text(status.clone())));
    assert!(sent.iter().any(|c| c.value == Value::Text("1815".into())));
}

/// A table rebuild drops the capture triggers. Resume then has to recover
/// pending adoptions from their images even when every column still agrees.
#[tokio::test]
async fn rebuilding_the_table_does_not_forget_a_held_upgrade() {
    for how in [
        fongo_sync_sqlite::Resume::Send,
        fongo_sync_sqlite::Resume::Baseline,
    ] {
        let mut p = Peer::new(SCHEMA, before()).await;
        p.checking = false;
        let mut hub = Vec::new();
        p.run("INSERT INTO books (title) VALUES ('Emma')").await;
        p.push(&mut hub).await;
        p.run(&format!(
            "UPDATE books SET status = '{}', finished = '1815'",
            "s".repeat(500)
        ))
        .await;
        p.replica
            .record_max_envelope(&mut p.conn, Some(MAX))
            .await
            .unwrap();
        p.upgrade(after(false)).await;
        assert!(p.push(&mut hub).await.is_empty());
        p.run("ALTER TABLE books RENAME TO old_books").await;
        p.run(SCHEMA[0]).await;
        p.run("INSERT INTO books SELECT * FROM old_books").await;
        p.run("DROP TABLE old_books").await;
        let resumed = p.replica.resume_reported(&mut p.conn, how).await.unwrap();
        assert_eq!(resumed.too_large.len(), 1, "{how:?}");
        p.run("UPDATE books SET status = 'read'").await;
        let sent = p.push(&mut hub).await;
        assert_eq!(sent.len(), 2);
        assert!(
            sent.iter()
                .any(|ch| ch.field == "finished" && ch.clock.wall_ms == 0)
        );
        no_long(&hub);
    }
}

#[tokio::test]
async fn a_second_field_adopted_while_an_ordinary_edit_is_too_large_waits_with_it() {
    let mut p = Peer::new(SCHEMA, before()).await;
    p.checking = false;
    let mut hub = Vec::new();
    p.run("INSERT INTO books (title) VALUES ('Emma')").await;
    p.push(&mut hub).await;
    p.replica
        .record_max_envelope(&mut p.conn, Some(MAX))
        .await
        .unwrap();
    p.run(&format!(
        "UPDATE books SET title = '{}', finished = '1815'",
        "t".repeat(500)
    ))
    .await;
    p.upgrade(after(false)).await;
    assert!(p.push(&mut hub).await.is_empty());
    p.run("UPDATE books SET title = 'short'").await;
    let sent = p.push(&mut hub).await;
    assert_eq!(sent.len(), 2);
    assert!(
        sent.iter()
            .any(|ch| ch.field == "finished" && ch.clock.wall_ms == 0)
    );
    no_long(&hub);
}

/// A mark made solely to retry an adoption is not a captured application edit.
/// Baseline keeps changes made while suspended local, including changes to a
/// field whose original value is still waiting to be sent.
#[tokio::test]
async fn a_held_upgrade_does_not_publish_a_local_baseline() {
    for already_held in [false, true] {
        let mut p = Peer::new(SCHEMA, before()).await;
        p.checking = false;
        let mut hub = Vec::new();
        p.run("INSERT INTO books (title) VALUES ('Emma')").await;
        p.push(&mut hub).await;
        p.replica
            .record_max_envelope(&mut p.conn, Some(MAX))
            .await
            .unwrap();
        p.run(&format!(
            "UPDATE books SET status = '{}', finished = '1815'",
            "s".repeat(500)
        ))
        .await;
        assert!(p.push(&mut hub).await.is_empty());
        assert_eq!(p.replica.uncollected_rows(&mut p.conn, 1).await.unwrap(), 0);
        if already_held {
            p.upgrade(after(false)).await;
        }
        p.suspend().await;
        p.run("UPDATE books SET title = 'local'").await;
        if already_held {
            p.run("UPDATE books SET finished = 'private'").await;
        } else {
            p.replica = Replica::new(after(false));
        }
        p.resume(fongo_sync_sqlite::Resume::Baseline).await;
        assert!(p.push(&mut hub).await.is_empty());
        p.run("UPDATE books SET status = 'read'").await;
        let sent = p.push(&mut hub).await;
        assert_eq!(sent.len(), 2, "already held {already_held}: {sent:?}");
        assert!(sent.iter().any(|ch| ch.value == Value::Text("1815".into())));
        assert!(sent.iter().any(|ch| ch.value == Value::Text("read".into())));
        let shown = if already_held { "private" } else { "1815" };
        assert_eq!(p.lines(BOOKS).await, [format!("local read {shown}")]);
    }
}

/// The application's next write replaces the retry mark, so a later baseline
/// must still send the captured row, including edits made while suspended.
#[tokio::test]
async fn a_captured_edit_after_a_held_upgrade_is_sent_on_resume() {
    let mut p = Peer::new(SCHEMA, before()).await;
    p.checking = false;
    let mut hub = Vec::new();
    p.run(&format!(
        "INSERT INTO books (title, status) VALUES ('Emma', '{}')",
        "s".repeat(500)
    ))
    .await;
    p.push(&mut hub).await;
    p.replica
        .record_max_envelope(&mut p.conn, Some(MAX))
        .await
        .unwrap();
    p.upgrade(after(false)).await;
    p.run("UPDATE books SET title = 'captured'").await;
    p.suspend().await;
    p.run("UPDATE books SET finished = '1815'").await;
    p.resume(fongo_sync_sqlite::Resume::Baseline).await;
    assert!(p.push(&mut hub).await.is_empty());
    p.run("UPDATE books SET status = 'read'").await;
    let sent = p.push(&mut hub).await;
    assert_eq!(sent.len(), 3, "{sent:?}");
    assert!(
        sent.iter()
            .any(|ch| ch.value == Value::Text("captured".into()))
    );
    assert!(sent.iter().any(|ch| ch.value == Value::Text("1815".into())));
    no_long(&hub);
}
