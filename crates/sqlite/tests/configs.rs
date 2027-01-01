//! Configurations of the application's schema, connection and registry outside the shape the
//! other tests use, each in the smallest setting that shows it. Those the kernel supports must
//! converge: every peer checks itself against the model after each apply and collect, every write
//! the application made must be sent and nothing else, and replicas end showing the model's view.
//! Those it is to refuse must be refused with an error of its own, leaving the database as it was.
//! Ignored tests are those the kernel does not yet refuse or handle.

mod support;

use std::ffi::{CString, c_int, c_void};
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};

use fongo_sync_sqlite::core::model;
use fongo_sync_sqlite::core::{Change, DELETED, Strategy, Value};
use fongo_sync_sqlite::{
    Applied, Collection, Conflict, Error, HeldReason, LocalDefault, Made, Registry, Replica, Resume,
};
use libsqlite3_sys as ffi;
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{AssertSqlSafe, ConnectOptions, SqliteConnection};
use support::peer::{Peer, same_everywhere, settle};
use support::statements::Statements;
use support::world::World;

const LIBRARY: &[&str] = &[
    "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT)",
    "CREATE TABLE books (
        id INTEGER PRIMARY KEY,
        shelf_id INTEGER NOT NULL REFERENCES shelves(id) ON DELETE CASCADE,
        title TEXT,
        status TEXT,
        archived INTEGER,
        isbn TEXT UNIQUE)",
    "CREATE TABLE notes (
        id INTEGER PRIMARY KEY,
        book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
        body TEXT)",
];

fn library() -> Registry {
    Registry::new(vec![
        Collection::minted("shelves", "shelves", "id").field("name"),
        Collection::minted("books", "books", "id")
            .owner("shelf_id", "shelves")
            .field("title")
            .field("status")
            .field("archived")
            .field("isbn")
            .identity(&["isbn"]),
        Collection::minted("notes", "notes", "id")
            .owner("book_id", "books")
            .field("body"),
    ])
    .unwrap()
}

const LIBRARY_ROWS: &str = "
    SELECT 'shelf ' || name FROM shelves
    UNION ALL SELECT 'book ' || b.title || ' on ' || s.name || ' ' || COALESCE(b.status, '-')
           || ' ' || COALESCE(b.archived, '-')
      FROM books b JOIN shelves s ON s.id = b.shelf_id
    UNION ALL SELECT 'note ' || n.body || ' on ' || b.title
      FROM notes n JOIN books b ON b.id = n.book_id
    ORDER BY 1";

const ITEMS: &[&str] =
    &["CREATE TABLE items (id INTEGER PRIMARY KEY, code TEXT UNIQUE, title TEXT)"];

fn items() -> Registry {
    Registry::new(vec![
        Collection::minted("items", "items", "id")
            .field("code")
            .field("title"),
    ])
    .unwrap()
}

const ITEM_ROWS: &str =
    "SELECT COALESCE(code, '-') || ' ' || COALESCE(title, '-') FROM items ORDER BY 1";

async fn peers_in(world: &World, n: u64, schema: &[&str], registry: fn() -> Registry) -> Vec<Peer> {
    let mut peers = Vec::new();
    for i in 0..n {
        peers.push(Peer::in_world(world, i, schema, registry()).await);
    }
    peers
}

/// A shelf `S` holding book `A` with note `n1`, on every peer.
async fn shelved(world: &World, hub: &mut Vec<Change>) -> Vec<Peer> {
    let mut peers = peers_in(world, 2, LIBRARY, library).await;
    peers[0]
        .run("INSERT INTO shelves (id, name) VALUES (1, 'S')")
        .await;
    peers[0]
        .run("INSERT INTO books (id, shelf_id, title, archived) VALUES (1, 1, 'A', 0)")
        .await;
    peers[0]
        .run("INSERT INTO notes (book_id, body) VALUES (1, 'n1')")
        .await;
    settle(&mut peers, hub).await;
    world.later(5);
    peers
}

/// The names of the kernel's tables and triggers in every database `conn` has open.
async fn kernel_objects(conn: &mut SqliteConnection) -> Vec<String> {
    let schemas: Vec<String> = sqlx::query_scalar("SELECT name FROM pragma_database_list")
        .fetch_all(&mut *conn)
        .await
        .unwrap();
    let mut names = Vec::new();
    for schema in schemas {
        let found: Vec<String> = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT name FROM \"{schema}\".sqlite_master WHERE name LIKE 'fongo!_%' ESCAPE '!'"
        )))
        .fetch_all(&mut *conn)
        .await
        .unwrap();
        names.extend(found.into_iter().map(|n| format!("{schema}.{n}")));
    }
    names
}

/// `install` of `registry` on `conn` is refused with a registry error, leaving no kernel table
/// or trigger behind.
async fn refused_on(conn: &mut SqliteConnection, registry: Registry) {
    let result = Replica::new(registry).install(conn).await;
    assert_eq!(
        kernel_objects(conn).await,
        Vec::<String>::new(),
        "install answered {result:?}"
    );
    assert!(
        matches!(result, Err(Error::Registry(_))),
        "install answered {result:?}"
    );
}

/// [`refused_on`] a fresh database holding `schema`.
async fn refused(schema: &[&str], registry: Registry) {
    let mut conn = World::new(50).connect(0).await;
    for sql in schema {
        sqlx::query(AssertSqlSafe(*sql))
            .execute(&mut conn)
            .await
            .unwrap();
    }
    refused_on(&mut conn, registry).await;
}

// REPLACE that removes a row at another key.

async fn replace_at_another_key(statement: &str, recursive: bool) {
    let world = World::new(1);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, ITEMS, items).await;
    if recursive {
        for peer in &mut peers {
            peer.run("PRAGMA recursive_triggers = ON").await;
        }
    }
    peers[0]
        .run("INSERT INTO items (id, code, title) VALUES (1, 'X', 'a'), (2, 'Y', 'b')")
        .await;
    settle(&mut peers, &mut hub).await;
    world.later(5);
    peers[0].run(statement).await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, ITEM_ROWS).await,
        ["X b2"],
        "{statement}, recursive_triggers {recursive}"
    );
}

const REPLACING: [&str; 3] = [
    "INSERT OR REPLACE INTO items (id, code, title) VALUES (2, 'X', 'b2')",
    "REPLACE INTO items (id, code, title) VALUES (2, 'X', 'b2')",
    "UPDATE OR REPLACE items SET code = 'X', title = 'b2' WHERE id = 2",
];

#[tokio::test]
async fn a_replace_that_removes_a_row_at_another_key_sends_its_delete() {
    for statement in REPLACING {
        replace_at_another_key(statement, false).await;
    }
}

#[tokio::test]
async fn with_recursive_triggers_a_replace_that_removes_a_row_at_another_key_sends_its_delete() {
    for statement in REPLACING {
        replace_at_another_key(statement, true).await;
    }
}

/// Recover a missed delete before any remote apply can write the old row back.
#[tokio::test]
async fn rescan_recovers_a_replace_without_changing_the_surviving_identity() {
    for statement in REPLACING {
        let world = World::new(1);
        let mut hub = Vec::new();
        let mut peers = peers_in(&world, 2, ITEMS, items).await;
        peers[0].run("PRAGMA recursive_triggers = OFF").await;
        peers[0]
            .run("INSERT INTO items (id, code, title) VALUES (1, 'X', 'a'), (2, 'Y', 'b')")
            .await;
        settle(&mut peers, &mut hub).await;
        world.later(5);
        let p = &mut peers[0];
        let removed = p.gid("items", 1).await;
        let survivor = p.gid("items", 2).await;
        p.run(statement).await;
        let waiting = p.writes.installing(&mut p.conn, &p.replica, &p.taken).await;
        let report = p.replica.rescan(&mut p.conn).await.unwrap();
        assert!(!report.more);
        assert!(report.produced > 0);
        assert_eq!(p.replica.rescan(&mut p.conn).await.unwrap().produced, 0);
        p.writes.installed(&mut p.conn, &p.replica, waiting).await;
        assert_eq!(p.gid("items", 2).await, survivor);
        let sent = p.push(&mut hub).await;
        assert!(
            sent.iter().any(|c| c.gid == removed && c.field == DELETED),
            "{sent:?}"
        );
        assert!(
            sent.iter().any(|c| c.gid == survivor && c.field == "title"),
            "{sent:?}"
        );
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, ITEM_ROWS).await,
            ["X b2"],
            "{statement}"
        );
    }
}

// Natural keys holding a blob or a real.

#[tokio::test]
async fn a_natural_key_column_declared_blob_is_refused_at_install() {
    refused(
        &["CREATE TABLE devices (uuid BLOB NOT NULL PRIMARY KEY, name TEXT)"],
        Registry::new(vec![
            Collection::natural("devices", "devices", &["uuid"])
                .field("uuid")
                .field("name"),
        ])
        .unwrap(),
    )
    .await;
}

// The rowid changed through its own name.

#[tokio::test]
async fn a_key_changed_through_the_rowid_is_sent() {
    for name in ["rowid", "oid", "_rowid_"] {
        let world = World::new(4);
        let mut hub = Vec::new();
        let mut peers = peers_in(&world, 2, ITEMS, items).await;
        peers[0]
            .run("INSERT INTO items (id, code, title) VALUES (1, 'X', 'a')")
            .await;
        settle(&mut peers, &mut hub).await;
        world.later(5);
        peers[0]
            .run(&format!("UPDATE items SET {name} = 10 WHERE id = 1"))
            .await;
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, ITEM_ROWS).await,
            ["X a"],
            "{name}"
        );
        assert_eq!(
            peers[0].lines("SELECT CAST(id AS TEXT) FROM items").await,
            ["10"]
        );
    }
}

/// A natural key that is the rowid's alias moves with the rowid too, and a column of the
/// application's named as the rowid can be changed like any other.
#[tokio::test]
async fn a_natural_key_changed_through_the_rowid_is_sent() {
    let schema = &["CREATE TABLE counts (n INTEGER PRIMARY KEY, oid TEXT)"];
    fn counts() -> Registry {
        Registry::new(vec![
            Collection::natural("counts", "counts", &["n"])
                .field("n")
                .field("oid"),
        ])
        .unwrap()
    }
    let world = World::new(54);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, schema, counts).await;
    peers[0]
        .run("INSERT INTO counts (n, oid) VALUES (1, 'a')")
        .await;
    settle(&mut peers, &mut hub).await;
    world.later(5);
    peers[0].run("UPDATE counts SET rowid = 7").await;
    peers[0].run("UPDATE counts SET oid = 'b'").await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, "SELECT n || ' ' || oid FROM counts").await,
        ["7 b"]
    );
}

/// An update that names the key, or the rowid, and leaves the key as it was is an edit: the row
/// stays marked as present, and only the field it changed is sent.
#[tokio::test]
async fn an_update_naming_the_key_that_keeps_it_is_an_edit() {
    let schema = &[
        "CREATE TABLE tags (tag TEXT NOT NULL PRIMARY KEY, n INTEGER)",
        "CREATE TABLE items (id INTEGER PRIMARY KEY, title TEXT)",
    ];
    fn both() -> Registry {
        Registry::new(vec![
            Collection::natural("tags", "tags", &["tag"])
                .field("tag")
                .field("n"),
            Collection::minted("items", "items", "id").field("title"),
        ])
        .unwrap()
    }
    let read = "SELECT tag || ' ' || n FROM tags UNION ALL SELECT 'item ' || title FROM items
                ORDER BY 1";
    let writes = [
        ("UPDATE tags SET tag = 'b', n = 4 WHERE tag = 'b'", "n"),
        ("UPDATE tags SET tag = tag, n = 4", "n"),
        ("UPDATE tags SET rowid = rowid, n = 4", "n"),
        ("UPDATE items SET id = id, title = 'four'", "title"),
        ("UPDATE items SET rowid = rowid, title = 'four'", "title"),
        ("UPDATE items SET oid = oid, title = 'four'", "title"),
    ];
    for (n, (write, field)) in writes.into_iter().enumerate() {
        let world = World::new(77 + n as u64);
        let mut hub = Vec::new();
        let mut peers = peers_in(&world, 2, schema, both).await;
        peers[0]
            .run("INSERT INTO tags (tag, n) VALUES ('b', 1)")
            .await;
        peers[0]
            .run("INSERT INTO items (id, title) VALUES (1, 'one')")
            .await;
        settle(&mut peers, &mut hub).await;
        world.later(5);
        peers[0].run(write).await;
        let gone = "SELECT count(*) FROM fongo_dirty WHERE gone <> 0";
        assert_eq!(peers[0].int(gone).await, 0, "{write}");
        let sent = peers[0].push(&mut hub).await;
        let fields: Vec<&str> = sent.iter().map(|c| c.field.as_str()).collect();
        assert_eq!(fields, [field], "{write}");
        settle(&mut peers, &mut hub).await;
        let shown: &[&str] = if field == "n" {
            &["b 4", "item one"]
        } else {
            &["b 1", "item four"]
        };
        assert_eq!(same_everywhere(&mut peers, read).await, shown, "{write}");
    }
}

/// GEN_SEED=424242 marked a row for an unrelated write after its target disappeared.
/// Sending a NULL for the untouched reference would override another replica's edit.
#[tokio::test]
async fn editing_another_field_after_deleting_a_target_preserves_a_remote_reassignment() {
    let schema = &["CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT,
                     r INTEGER REFERENCES t(id) ON DELETE SET NULL)"];
    let world = World::new(5);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, schema, || {
        Registry::new(vec![
            Collection::minted("t", "t", "id")
                .field("name")
                .reference("r", "t"),
        ])
        .unwrap()
    })
    .await;
    peers[0].run("PRAGMA foreign_keys = OFF").await;
    peers[0]
        .run("INSERT INTO t VALUES (1, 'gone', NULL), (2, 'kept', NULL), (3, 'old', 1)")
        .await;
    settle(&mut peers, &mut hub).await;

    world.later(5);
    peers[1]
        .run("UPDATE t SET r = (SELECT id FROM t WHERE name = 'kept') WHERE name = 'old'")
        .await;
    peers[1].push(&mut hub).await;
    world.later(5);
    peers[0].run("DELETE FROM t WHERE id = 1").await;
    peers[0].run("UPDATE t SET name = 'new' WHERE id = 3").await;
    let sent = peers[0].push(&mut hub).await;
    assert!(sent.iter().all(|ch| ch.field != "r"), "{sent:?}");
    assert_eq!(
        peers[0].int("SELECT r IS NULL FROM t WHERE id = 3").await,
        1
    );
    settle(&mut peers, &mut hub).await;
    let rows = same_everywhere(
        &mut peers,
        "SELECT a.name || ' on ' || b.name FROM t a JOIN t b ON b.id = a.r",
    )
    .await;
    assert_eq!(rows, ["new on kept"]);
}

/// A BEFORE trigger may skip a write without returning an error. The mapping must still
/// describe the row on disk, so a later apply can retry without another delivery.
async fn ignored_write(operation: &str, statement: &str, before: &[&str], after: &[&str]) {
    let world = World::new(5);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, ITEMS, items).await;
    if !before.is_empty() {
        peers[0]
            .run("INSERT INTO items VALUES (1, 'a', 'old')")
            .await;
        settle(&mut peers, &mut hub).await;
        world.later(5);
    }
    peers[1]
        .run(&format!(
            "CREATE TRIGGER skip_write BEFORE {operation} ON items BEGIN SELECT RAISE(IGNORE); END"
        ))
        .await;
    peers[0].run(statement).await;
    let changes = peers[0].push(&mut hub).await;
    let applied = peers[1].apply(&changes).await;
    assert_eq!(applied.held.len(), 1, "{applied:?}");
    assert_eq!(applied.held[0].reason, Some(HeldReason::NoRowsChanged));
    assert!(applied.touched.is_empty(), "{applied:?}");
    assert_eq!(peers[1].lines(ITEM_ROWS).await, before);
    assert_eq!(
        peers[1].int("SELECT count(*) FROM fongo_ids").await,
        before.len() as i64
    );
    // Without another delivery the same row can be held for a new reason.
    peers[1].run("DROP TRIGGER skip_write").await;
    peers[1]
        .run(&format!(
            "CREATE TRIGGER refuse_write BEFORE {operation} ON items
             BEGIN SELECT RAISE(ABORT, 'private details'); END"
        ))
        .await;
    let refused = peers[1].apply(&[]).await;
    assert_eq!(refused.held.len(), 1);
    assert_eq!(refused.held[0].gid, applied.held[0].gid);
    assert_eq!(
        refused.held[0].reason,
        Some(HeldReason::Sqlite {
            code: ffi::SQLITE_CONSTRAINT_TRIGGER,
        })
    );
    assert!(refused.touched.is_empty());
    assert_eq!(peers[1].lines(ITEM_ROWS).await, before);
    peers[1].run("DROP TRIGGER refuse_write").await;
    let retried = peers[1].apply(&[]).await;
    assert!(retried.held.is_empty(), "{retried:?}");
    assert_eq!(retried.touched.len(), 1);
    assert_eq!(same_everywhere(&mut peers, ITEM_ROWS).await, after);
}

#[tokio::test]
async fn an_ignored_insert_waits_without_taking_an_id() {
    ignored_write(
        "INSERT",
        "INSERT INTO items VALUES (1, 'a', 'new')",
        &[],
        &["a new"],
    )
    .await;
}

#[tokio::test]
async fn an_ignored_update_waits_without_changing_the_image() {
    ignored_write(
        "UPDATE",
        "UPDATE items SET title = 'new'",
        &["a old"],
        &["a new"],
    )
    .await;
}

#[tokio::test]
async fn an_ignored_delete_waits_without_giving_up_the_id() {
    ignored_write("DELETE", "DELETE FROM items", &["a old"], &[]).await;
}

/// A local-only unique column can refuse an arriving row without raising a constraint error.
#[tokio::test]
async fn an_insert_skipped_by_a_unique_constraint_waits_for_the_value() {
    let schema = &[
        "CREATE TABLE items (id INTEGER PRIMARY KEY, code TEXT UNIQUE, title TEXT,
                     slot INTEGER DEFAULT 1 UNIQUE ON CONFLICT IGNORE /* ON CONFLICT REPLACE */)",
    ];
    let world = World::new(5);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, schema, items).await;
    peers[0]
        .run("INSERT INTO items VALUES (1, 'a', 'old', 1)")
        .await;
    settle(&mut peers, &mut hub).await;
    peers[0]
        .run("INSERT INTO items VALUES (2, 'b', 'new', 2)")
        .await;
    let changes = peers[0].push(&mut hub).await;
    let applied = peers[1].apply(&changes).await;
    assert_eq!(applied.held.len(), 1, "{applied:?}");
    assert_eq!(applied.held[0].reason, Some(HeldReason::NoRowsChanged));
    assert!(applied.touched.is_empty());
    assert_eq!(peers[1].lines(ITEM_ROWS).await, ["a old"]);
    peers[1].run("UPDATE items SET slot = 2").await;
    assert!(peers[1].apply(&[]).await.held.is_empty());
    assert_eq!(
        same_everywhere(&mut peers, ITEM_ROWS).await,
        ["a old", "b new"]
    );
}

// What the application's triggers write while the kernel writes is not captured. These two
// state that limit: the write stays on the replica whose trigger made it and is never sent.

/// Collects on `peer` and returns what it then has to send.
async fn to_send(peer: &mut Peer) -> Vec<Change> {
    peer.replica.collect(&mut peer.conn).await.unwrap();
    let outbox = peer.replica.outbox(&mut peer.conn, u32::MAX).await;
    outbox.unwrap().changes
}

#[tokio::test]
async fn a_delete_an_application_trigger_makes_during_an_apply_stays_on_that_replica() {
    let world = World::new(5);
    let mut hub = Vec::new();
    let mut peers = shelved(&world, &mut hub).await;
    for peer in &mut peers {
        peer.run(
            "CREATE TRIGGER archive_notes AFTER UPDATE OF archived ON books
             WHEN NEW.archived = 1 BEGIN DELETE FROM notes WHERE book_id = NEW.id; END",
        )
        .await;
    }
    peers[1]
        .run("INSERT INTO notes (book_id, body) VALUES (1, 'n2')")
        .await;
    let noted = peers[1].push(&mut hub).await;
    peers[0].run("UPDATE books SET archived = 1").await;
    let archived = peers[0].push(&mut hub).await;
    peers[0].apply(&noted).await;
    let (one, other) = peers.split_at_mut(1);
    let (one, other) = (&mut one[0], &mut other[0]);
    other
        .replica
        .apply(&mut other.conn, &archived)
        .await
        .unwrap();
    assert!(to_send(other).await.is_empty());
    assert_eq!(
        one.lines(LIBRARY_ROWS).await,
        ["book A on S - 1", "note n2 on A", "shelf S"]
    );
    assert_eq!(
        other.lines(LIBRARY_ROWS).await,
        ["book A on S - 1", "shelf S"]
    );
}

#[tokio::test]
async fn a_field_an_application_trigger_sets_during_an_apply_stays_on_that_replica() {
    let world = World::new(6);
    let mut hub = Vec::new();
    let mut peers = shelved(&world, &mut hub).await;
    for peer in &mut peers {
        peer.run(
            "CREATE TRIGGER archive_closes AFTER UPDATE OF archived ON books
             WHEN NEW.archived = 1 BEGIN UPDATE books SET status = 'closed' WHERE id = NEW.id; END",
        )
        .await;
    }
    peers[0].run("UPDATE books SET archived = 1").await;
    let archived = peers[0].push(&mut hub).await;
    world.later(5);
    peers[1].run("UPDATE books SET status = 'reading'").await;
    let reading = peers[1].push(&mut hub).await;
    peers[0].apply(&reading).await;
    let (one, other) = peers.split_at_mut(1);
    let (one, other) = (&mut one[0], &mut other[0]);
    other
        .replica
        .apply(&mut other.conn, &archived)
        .await
        .unwrap();
    assert!(to_send(other).await.is_empty());
    assert_eq!(
        one.lines(LIBRARY_ROWS).await,
        ["book A on S reading 1", "note n1 on A", "shelf S"]
    );
    assert_eq!(
        other.lines(LIBRARY_ROWS).await,
        ["book A on S closed 1", "note n1 on A", "shelf S"]
    );
}

/// Nor is it sent with the row's next edit, dated as made then and newer than the one it hides.
#[tokio::test]
async fn a_field_an_application_trigger_sets_during_an_apply_is_not_sent_with_a_later_edit() {
    let world = World::new(6);
    let mut hub = Vec::new();
    let mut peers = shelved(&world, &mut hub).await;
    peers[1]
        .run(
            "CREATE TRIGGER archive_closes AFTER UPDATE OF archived ON books
             WHEN NEW.archived = 1 BEGIN UPDATE books SET status = 'closed' WHERE id = NEW.id; END",
        )
        .await;
    peers[0].run("UPDATE books SET archived = 1").await;
    let archived = peers[0].push(&mut hub).await;
    world.later(5);
    peers[1].run("UPDATE books SET status = 'reading'").await;
    let reading = peers[1].push(&mut hub).await;
    peers[0].apply(&reading).await;
    let (one, other) = peers.split_at_mut(1);
    let (one, other) = (&mut one[0], &mut other[0]);
    other
        .replica
        .apply(&mut other.conn, &archived)
        .await
        .unwrap();
    assert!(to_send(other).await.is_empty());

    // The user of the replica whose trigger ran edits only the title.
    world.later(5);
    other.run("UPDATE books SET title = 'B'").await;
    let sent = to_send(other).await;
    one.apply(&sent).await;
    let fields: Vec<&str> = sent.iter().map(|c| c.field.as_str()).collect();
    assert_eq!(
        (fields, one.lines(LIBRARY_ROWS).await),
        (
            vec!["title"],
            ["book B on S reading 1", "note n1 on B", "shelf S"]
                .map(String::from)
                .to_vec()
        )
    );
}

/// The fields of `changes`, in order.
fn fields_of(changes: &[Change]) -> Vec<&str> {
    changes.iter().map(|c| c.field.as_str()).collect()
}

/// Collects on `peer` and sends what it then has to send, as [`to_send`] finds it.
async fn sent_by(peer: &mut Peer) -> Vec<Change> {
    peer.replica.collect(&mut peer.conn).await.unwrap();
    let outbox = peer.replica.outbox(&mut peer.conn, u32::MAX).await.unwrap();
    let sent = peer
        .replica
        .acknowledge(&mut peer.conn, outbox.through, &outbox.changes);
    sent.await.unwrap();
    outbox.changes
}

/// [`shelved`], where the second peer closes a book as it is archived, after the first archived
/// book `A` and learnt that the second is reading it. Returns the change that archives it, which
/// the second is yet to apply.
async fn archived_while_reading(world: &World, hub: &mut Vec<Change>) -> (Vec<Peer>, Vec<Change>) {
    let mut peers = shelved(world, hub).await;
    peers[1]
        .run(
            "CREATE TRIGGER archive_closes AFTER UPDATE OF archived ON books
             WHEN NEW.archived = 1 BEGIN UPDATE books SET status = 'closed' WHERE id = NEW.id; END",
        )
        .await;
    peers[0].run("UPDATE books SET archived = 1").await;
    let archived = peers[0].push(hub).await;
    world.later(5);
    peers[1].run("UPDATE books SET status = 'reading'").await;
    let reading = peers[1].push(hub).await;
    peers[0].apply(&reading).await;
    world.later(5);
    (peers, archived)
}

/// The change that sets the trigger off is delivered three times, with an edit of the same row
/// made here before it, not yet collected, and one made after.
#[tokio::test]
async fn edits_around_an_apply_that_sets_off_a_trigger_are_all_that_is_sent() {
    for (before, after, sends, ends) in [
        (
            "title = 'B'",
            "isbn = 'i'",
            ["title", "isbn"],
            "book B on S reading 1",
        ),
        (
            "status = 'mine'",
            "title = 'B'",
            ["status", "title"],
            "book B on S mine 1",
        ),
        (
            "title = 'B'",
            "status = 'again'",
            ["title", "status"],
            "book B on S again 1",
        ),
        (
            "title = 'B'",
            "title = 'C'",
            ["title", "title"],
            "book C on S reading 1",
        ),
    ] {
        let world = World::new(6);
        let mut hub = Vec::new();
        let (mut peers, archived) = archived_while_reading(&world, &mut hub).await;
        let mut sent = Vec::new();
        peers[1].run(&format!("UPDATE books SET {before}")).await;
        for _ in 0..3 {
            let other = &mut peers[1];
            let applied = other.replica.apply(&mut other.conn, &archived).await;
            assert!(applied.unwrap().held.is_empty());
            sent.extend(sent_by(other).await);
            world.later(5);
        }
        peers[1].run(&format!("UPDATE books SET {after}")).await;
        sent.extend(sent_by(&mut peers[1]).await);
        assert_eq!(fields_of(&sent), sends, "{before}, then {after}");
        peers[0].apply(&sent).await;
        for peer in &mut peers {
            let rows = peer.lines(LIBRARY_ROWS).await;
            assert_eq!(
                rows,
                [
                    ends,
                    "note n1 on A".replace('A', &ends[5..6]).as_str(),
                    "shelf S"
                ]
            );
        }
    }
}

/// The trigger writes another row than the one the kernel wrote.
#[tokio::test]
async fn a_field_an_application_trigger_sets_in_another_row_is_not_sent_with_a_later_edit() {
    let world = World::new(6);
    let mut hub = Vec::new();
    let mut peers = shelved(&world, &mut hub).await;
    peers[0]
        .run("INSERT INTO books (id, shelf_id, title, status, archived) VALUES (2, 1, 'Z', 'new', 0)")
        .await;
    settle(&mut peers, &mut hub).await;
    peers[1]
        .run(
            "CREATE TEMP TRIGGER archive_closes AFTER UPDATE OF archived ON main.books BEGIN
             UPDATE books SET status = 'closed' WHERE shelf_id = NEW.shelf_id;
             UPDATE shelves SET name = 'closed' WHERE id = NEW.shelf_id; END",
        )
        .await;
    world.later(5);
    peers[0]
        .run("UPDATE books SET archived = 1 WHERE title = 'A'")
        .await;
    let archived = peers[0].push(&mut hub).await;
    let (one, other) = peers.split_at_mut(1);
    let (one, other) = (&mut one[0], &mut other[0]);
    let applied = other.replica.apply(&mut other.conn, &archived).await;
    let mut touched: Vec<(String, String)> = applied
        .unwrap()
        .touched
        .into_iter()
        .map(|t| (t.collection, t.key))
        .collect();
    assert_eq!(
        other.lines(LIBRARY_ROWS).await,
        [
            "book A on closed closed 1",
            "book Z on closed closed 0",
            "note n1 on A",
            "shelf closed"
        ]
    );
    world.later(5);
    other.run("UPDATE books SET title = title || '!'").await;
    let sent = sent_by(other).await;
    assert_eq!(fields_of(&sent), ["title", "title"]);
    one.apply(&sent).await;
    assert_eq!(
        one.lines(LIBRARY_ROWS).await,
        [
            "book A! on S - 1",
            "book Z! on S new 0",
            "note n1 on A!",
            "shelf S"
        ]
    );
    // What the triggers changed is reported with the rest.
    touched.sort();
    let row = |c: &str, k: &str| (c.to_string(), k.to_string());
    assert_eq!(
        touched,
        [
            row("books", "[1]"),
            row("books", "[2]"),
            row("shelves", "[1]")
        ]
    );
}

/// A row a trigger deleted stands for its entity no more, so one made at the id it freed is a new
/// one, and the row is back once it is next written elsewhere.
#[tokio::test]
async fn a_row_made_where_an_application_trigger_deleted_one_during_an_apply_is_new() {
    let world = World::new(5);
    let mut hub = Vec::new();
    let mut peers = shelved(&world, &mut hub).await;
    peers[1]
        .run(
            "CREATE TRIGGER archive_notes AFTER UPDATE OF archived ON books
             WHEN NEW.archived = 1 BEGIN DELETE FROM notes WHERE book_id = NEW.id; END",
        )
        .await;
    peers[0].run("UPDATE books SET archived = 1").await;
    let archived = peers[0].push(&mut hub).await;
    let (one, other) = peers.split_at_mut(1);
    let (one, other) = (&mut one[0], &mut other[0]);
    let applied = other.replica.apply(&mut other.conn, &archived).await;
    let touched = applied.unwrap().touched;
    assert!(sent_by(other).await.is_empty());
    world.later(5);
    other
        .run("INSERT INTO notes (id, book_id, body) VALUES (1, 1, 'mine')")
        .await;
    let sent = sent_by(other).await;
    one.apply(&sent).await;
    assert_eq!(
        one.lines(LIBRARY_ROWS).await,
        [
            "book A on S - 1",
            "note mine on A",
            "note n1 on A",
            "shelf S"
        ]
    );
    world.later(5);
    one.run("UPDATE notes SET body = 'n1!' WHERE body = 'n1'")
        .await;
    let edited = one.push(&mut hub).await;
    let applied = other.replica.apply(&mut other.conn, &edited).await;
    assert!(applied.unwrap().held.is_empty());
    assert!(sent_by(other).await.is_empty());
    for peer in [one, other] {
        assert_eq!(
            peer.lines(LIBRARY_ROWS).await,
            [
                "book A on S - 1",
                "note mine on A",
                "note n1! on A",
                "shelf S"
            ]
        );
    }
    assert!(
        touched.iter().any(|t| t.collection == "notes" && t.deleted),
        "{touched:?}"
    );
}

/// The trigger deletes the very row the kernel writes. The write waits, and is reported: a row to
/// be updated stays as it was, and goes on to its record's values once nothing deletes it, and one
/// to be inserted leaves no id standing for the record, for a row made there next to be taken for.
#[tokio::test]
async fn a_row_an_application_trigger_deletes_as_it_is_written_waits() {
    for event in ["UPDATE OF archived", "INSERT"] {
        let world = World::new(5);
        let mut hub = Vec::new();
        let mut peers = shelved(&world, &mut hub).await;
        peers[1]
            .run(&format!(
                "CREATE TRIGGER drops AFTER {event} ON books WHEN NEW.archived = 1
                 BEGIN DELETE FROM books WHERE id = NEW.id; END"
            ))
            .await;
        let inserts = event == "INSERT";
        let sql = match inserts {
            true => "INSERT INTO books (id, shelf_id, title, archived) VALUES (2, 1, 'Z', 1)",
            false => "UPDATE books SET archived = 1",
        };
        peers[0].run(sql).await;
        let sent = peers[0].push(&mut hub).await;
        let (one, other) = peers.split_at_mut(1);
        let (one, other) = (&mut one[0], &mut other[0]);
        for _ in 0..2 {
            let applied = other.replica.apply(&mut other.conn, &sent).await.unwrap();
            let reasons = reasons_of(&applied);
            assert_eq!(reasons, [Some(HeldReason::NoRowsChanged)], "{event}");
            let rows = ["book A on S - 0", "note n1 on A", "shelf S"];
            assert_eq!(other.lines(LIBRARY_ROWS).await, rows, "{event}");
        }
        assert!(sent_by(other).await.is_empty());
        world.later(5);
        if inserts {
            other
                .run("INSERT INTO books (id, shelf_id, title, archived) VALUES (2, 1, 'mine', 0)")
                .await;
        } else {
            other.run("UPDATE books SET status = 'mine'").await;
        }
        one.apply(&sent_by(other).await).await;
        other.run("DROP TRIGGER drops").await;
        let applied = other.replica.apply(&mut other.conn, &[]).await.unwrap();
        assert!(applied.held.is_empty(), "{event}: {:?}", applied.held);
        assert!(sent_by(other).await.is_empty());
        let rows = match inserts {
            true => "book A on S - 0,book Z on S - 1,book mine on S - 0,note n1 on A,shelf S",
            false => "book A on S mine 1,note n1 on A,shelf S",
        };
        for peer in [one, other] {
            assert_eq!(peer.lines(LIBRARY_ROWS).await.join(","), rows, "{event}");
        }
    }
}

/// A trigger's REPLACE that removes a row at another key, for a unique value both have, runs no
/// delete trigger. Where the row holds an edit held back, the write that sets it off waits for it.
#[tokio::test]
async fn a_write_whose_trigger_would_replace_a_row_with_an_edit_held_back_waits_for_it() {
    let world = World::new(6);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, ITEMS_AND_TAGS, items_and_tags).await;
    peers[0]
        .run("INSERT INTO items VALUES (1, 'a', 'one', NULL)")
        .await;
    settle(&mut peers, &mut hub).await;
    peers[1]
        .run(
            "CREATE TRIGGER item AFTER INSERT ON tags BEGIN
             INSERT OR REPLACE INTO items (code, title) VALUES ('a', 'grey'); END",
        )
        .await;
    peers[0]
        .run("INSERT INTO tags VALUES ('t', 'red', NULL)")
        .await;
    let tag = peers[0].push(&mut hub).await;
    world.later(5);
    let (one, other) = peers.split_at_mut(1);
    let (one, other) = (&mut one[0], &mut other[0]);
    other
        .run("UPDATE items SET title = CAST(x'6dff' AS TEXT)")
        .await;
    for _ in 0..3 {
        let applied = other.replica.apply(&mut other.conn, &tag).await.unwrap();
        assert_eq!(applied.unsendable.len(), 1);
        assert_eq!(reasons_of(&applied), [ANSWERED]);
        let held_back = "SELECT count(*) FROM items WHERE title = CAST(x'6dff' AS TEXT)";
        assert_eq!(other.int(held_back).await, 1);
        assert!(sent_by(other).await.is_empty());
    }
    world.later(5);
    other.run("UPDATE items SET title = 'mine'").await;
    let applied = other.replica.apply(&mut other.conn, &[]).await.unwrap();
    assert!(applied.held.is_empty(), "{:?}", applied.held);
    one.apply(&sent_by(other).await).await;
    for peer in [one, other] {
        assert_eq!(peer.lines(ITEM_ROWS).await, ["a mine"]);
        assert_eq!(peer.lines(TAG_ROWS).await, ["t red -"]);
    }
}

/// The apply that waits for the edit is stopped at each of its statements in turn, and made again:
/// the edit held back is still there, still held, and sent once it can be.
#[tokio::test]
async fn an_apply_waiting_for_an_edit_held_back_stopped_at_any_statement_keeps_the_edit() {
    let mut n = 0;
    loop {
        n += 1;
        let world = World::new(6);
        let mut hub = Vec::new();
        let mut peers = peers_in(&world, 2, ITEMS_AND_TAGS, items_and_tags).await;
        peers[0]
            .run("INSERT INTO items VALUES (1, 'a', 'one', NULL)")
            .await;
        settle(&mut peers, &mut hub).await;
        peers[0]
            .run("INSERT INTO tags VALUES ('t', 'red', NULL)")
            .await;
        let tag = peers[0].push(&mut hub).await;
        let (one, other) = peers.split_at_mut(1);
        let (one, other) = (&mut one[0], &mut other[0]);
        for sql in [
            "CREATE TRIGGER item AFTER INSERT ON tags BEGIN
             INSERT OR REPLACE INTO items (code, title) VALUES ('a', 'grey'); END",
            "UPDATE items SET title = CAST(x'6dff' AS TEXT)",
        ] {
            other.run(sql).await;
        }
        let statements = Statements::watch(&mut other.conn).await;
        statements.stop_at(n);
        let stopped = other.replica.apply(&mut other.conn, &tag).await.is_err();
        statements.stop_at(0);
        let applied = other.replica.apply(&mut other.conn, &tag).await.unwrap();
        assert_eq!(applied.unsendable.len(), 1, "stopped at {n}");
        assert_eq!(reasons_of(&applied), [ANSWERED], "stopped at {n}");
        other.run("UPDATE items SET note = 'mine'").await;
        other
            .run("UPDATE items SET title = replace(CAST(title AS TEXT), CAST(x'ff' AS TEXT), 'y')")
            .await;
        one.apply(&sent_by(other).await).await;
        assert_eq!(one.lines(ITEM_ROWS).await, ["a my"], "stopped at {n}");
        if !stopped {
            assert!(n > 30, "{n}");
            return;
        }
    }
}

/// A trigger deletes a row in answer to a write, and a later write of the same apply is to name it.
/// The id it had is not written: a row made there next would be taken for the one named.
#[tokio::test]
async fn a_row_an_application_trigger_deleted_is_not_named_by_what_the_apply_writes_next() {
    let world = World::new(6);
    let mut hub = Vec::new();
    let mut peers = shelved(&world, &mut hub).await;
    for sql in [
        "INSERT INTO shelves VALUES (2, 'T')",
        "INSERT INTO books (id, shelf_id, title) VALUES (2, 1, 'B')",
    ] {
        peers[0].run(sql).await;
    }
    settle(&mut peers, &mut hub).await;
    // With foreign keys enforced the database refuses such an id itself.
    for sql in [
        "PRAGMA foreign_keys = OFF",
        "CREATE TABLE once (fired INTEGER)",
        "CREATE TRIGGER clears AFTER UPDATE OF shelf_id ON books
         WHEN NOT EXISTS (SELECT 1 FROM once)
         BEGIN INSERT INTO once VALUES (1); DELETE FROM shelves WHERE name = 'T'; END",
    ] {
        peers[1].run(sql).await;
    }
    peers[0].run("UPDATE books SET shelf_id = 2").await;
    let sent = peers[0].push(&mut hub).await;
    let (one, other) = peers.split_at_mut(1);
    let (one, other) = (&mut one[0], &mut other[0]);
    let applied = other.replica.apply(&mut other.conn, &sent).await.unwrap();
    assert!(applied.held.is_empty(), "{:?}", applied.held);
    let named = "SELECT s.name FROM books b JOIN shelves s ON s.id = b.shelf_id";
    assert_eq!(other.lines(named).await, ["T", "T"]);
    world.later(5);
    other
        .run("INSERT OR IGNORE INTO shelves VALUES (2, 'mine')")
        .await;
    one.apply(&sent_by(other).await).await;
    assert_eq!(one.lines(named).await, ["T", "T"]);
}

/// What a replica resumed with a baseline keeps as its own is nowhere but in its row, and is sent
/// to no one. A write whose trigger would overwrite it, or delete the row, waits.
#[tokio::test]
async fn a_write_whose_trigger_would_take_a_value_kept_as_a_baseline_waits() {
    for does in [
        "UPDATE tags SET note = 'grey', colour = 'grey'",
        "DELETE FROM tags",
        "INSERT OR REPLACE INTO tags (name, colour) VALUES ('t', 'grey')",
    ] {
        let world = World::new(6);
        let mut hub = Vec::new();
        let mut peers = peers_in(&world, 2, ITEMS_AND_TAGS, items_and_tags).await;
        peers[0]
            .run("INSERT INTO tags VALUES ('t', 'red', NULL)")
            .await;
        settle(&mut peers, &mut hub).await;
        peers[0]
            .run("INSERT INTO items VALUES (1, 'a', 'one', NULL)")
            .await;
        let item = peers[0].push(&mut hub).await;
        let other = &mut peers[1];
        other.suspend().await;
        other.run("UPDATE tags SET note = 'own'").await;
        other.resume(Resume::Baseline).await;
        other
            .run(&format!(
                "CREATE TRIGGER tag AFTER INSERT ON items BEGIN {does}; END"
            ))
            .await;
        for _ in 0..2 {
            let applied = other.replica.apply(&mut other.conn, &item).await.unwrap();
            assert_eq!(reasons_of(&applied), [ANSWERED], "{does}");
            assert_eq!(other.lines(TAG_ROWS).await, ["t red own"], "{does}");
        }
        assert!(sent_by(other).await.is_empty());
        other.run("DROP TRIGGER tag").await;
        let applied = other.replica.apply(&mut other.conn, &[]).await.unwrap();
        assert!(applied.held.is_empty(), "{does}: {:?}", applied.held);
        assert_eq!(other.lines(TAG_ROWS).await, ["t red own"], "{does}");
        assert_eq!(other.lines(ITEM_ROWS).await, ["a one"], "{does}");
    }
}

/// An edit held back, here for text that is not UTF-8, is nowhere but in its row. A write that
/// would have a trigger overwrite it, or delete the row, waits until it is collected.
#[tokio::test]
async fn a_write_whose_trigger_would_take_an_edit_held_back_waits_for_it() {
    for (does, ends) in [
        ("UPDATE notes SET body = 'shut' WHERE book_id = NEW.id", 1),
        ("DELETE FROM notes WHERE book_id = NEW.id", 0),
    ] {
        let world = World::new(6);
        let mut hub = Vec::new();
        let mut peers = shelved(&world, &mut hub).await;
        peers[1]
            .run(&format!(
                "CREATE TRIGGER shuts AFTER UPDATE OF archived ON books BEGIN {does}; END"
            ))
            .await;
        peers[0].run("UPDATE books SET archived = 1").await;
        let archived = peers[0].push(&mut hub).await;
        let (one, other) = peers.split_at_mut(1);
        let (one, other) = (&mut one[0], &mut other[0]);
        let held_back = "UPDATE notes SET body = CAST(x'6dff' AS TEXT)";
        other.run(held_back).await;
        for _ in 0..2 {
            let applied = other
                .replica
                .apply(&mut other.conn, &archived)
                .await
                .unwrap();
            assert_eq!(applied.unsendable.len(), 1);
            let reasons: Vec<_> = applied.held.iter().map(|h| h.reason).collect();
            let code = ffi::SQLITE_CONSTRAINT_TRIGGER;
            assert_eq!(reasons, [Some(HeldReason::Sqlite { code })], "{does}");
            assert_eq!(other.int("SELECT archived FROM books").await, 0);
            assert_eq!(
                other
                    .int("SELECT body = CAST(x'6dff' AS TEXT) FROM notes")
                    .await,
                1,
                "{does}"
            );
        }
        world.later(5);
        other.run("UPDATE notes SET body = 'mine'").await;
        let applied = other.replica.apply(&mut other.conn, &[]).await.unwrap();
        assert!(applied.held.is_empty(), "{does}: {:?}", applied.held);
        assert_eq!(other.int("SELECT archived FROM books").await, 1);
        assert_eq!(other.int("SELECT count(*) FROM notes").await, ends);
        let sent = sent_by(other).await;
        assert_eq!(fields_of(&sent), ["body"], "{does}");
        one.apply(&sent).await;
        assert_eq!(
            one.lines(LIBRARY_ROWS).await,
            ["book A on S - 1", "note mine on A", "shelf S"]
        );
    }
}

/// Two books exchange a unique value, for which one lets go of its own first and both are undone
/// where either is refused, as the trigger's write to a note held back makes one of them.
#[tokio::test]
async fn writes_that_set_off_a_trigger_and_are_undone_together_leave_nothing_to_send() {
    for holds_back in [false, true] {
        let world = World::new(6);
        let mut hub = Vec::new();
        let mut peers = shelved(&world, &mut hub).await;
        for sql in [
            "UPDATE books SET isbn = 'x'",
            "INSERT INTO books (id, shelf_id, title, isbn, archived) VALUES (2, 1, 'Z', 'y', 0)",
            "INSERT INTO notes (book_id, body) VALUES (2, 'n2')",
        ] {
            peers[0].run(sql).await;
        }
        settle(&mut peers, &mut hub).await;
        peers[1]
            .run(
                "CREATE TRIGGER moves AFTER UPDATE OF isbn ON books BEGIN
                 UPDATE books SET status = 'moved' WHERE id = NEW.id;
                 UPDATE notes SET body = 'moved' WHERE book_id = NEW.id; END",
            )
            .await;
        world.later(5);
        for sql in [
            "UPDATE books SET isbn = NULL WHERE id = 1",
            "UPDATE books SET isbn = 'x' WHERE id = 2",
            "UPDATE books SET isbn = 'y' WHERE id = 1",
        ] {
            peers[0].run(sql).await;
        }
        let swapped = peers[0].push(&mut hub).await;
        let (one, other) = peers.split_at_mut(1);
        let (one, other) = (&mut one[0], &mut other[0]);
        if holds_back {
            other
                .run("UPDATE notes SET body = CAST(x'6dff' AS TEXT) WHERE book_id = 2")
                .await;
        }
        let applied = other.replica.apply(&mut other.conn, &swapped).await;
        assert_eq!(applied.unwrap().held.len(), if holds_back { 2 } else { 0 });
        let moved = "SELECT count(*) FROM books WHERE status = 'moved'";
        assert_eq!(other.int(moved).await, if holds_back { 0 } else { 2 });
        world.later(5);
        other.run("UPDATE books SET title = title || '!'").await;
        other
            .run("UPDATE notes SET body = 'mine' WHERE book_id = 2")
            .await;
        let applied = other.replica.apply(&mut other.conn, &[]).await.unwrap();
        assert!(applied.held.is_empty(), "{:?}", applied.held);
        let sent = sent_by(other).await;
        assert_eq!(fields_of(&sent), ["title", "title", "body"]);
        one.apply(&sent).await;
        assert_eq!(
            one.lines(LIBRARY_ROWS).await,
            [
                "book A! on S - 0",
                "book Z! on S - 0",
                "note mine on Z!",
                "note n1 on A!",
                "shelf S"
            ]
        );
        let isbns = "SELECT title || isbn FROM books ORDER BY 1";
        assert_eq!(other.lines(isbns).await, ["A!y", "Z!x"]);
        assert_eq!(one.lines(isbns).await, ["A!y", "Z!x"]);
    }
}

/// What a foreign key's action changes in a synced row that names a value the kernel moves.
#[tokio::test]
async fn a_field_a_foreign_key_clears_during_an_apply_is_not_sent_with_a_later_edit() {
    let registry = || {
        Registry::new(vec![
            Collection::minted("shelves", "shelves", "id").field("code"),
            Collection::minted("labels", "labels", "id")
                .field("body")
                .field("code"),
        ])
        .unwrap()
    };
    for action in ["SET NULL", "SET DEFAULT"] {
        let labels = format!(
            "CREATE TABLE labels (id INTEGER PRIMARY KEY, body TEXT,
                code TEXT DEFAULT 'd' REFERENCES shelves(code) ON UPDATE {action})"
        );
        let schema = [
            "CREATE TABLE shelves (id INTEGER PRIMARY KEY, code TEXT NOT NULL UNIQUE)",
            &labels,
        ];
        let world = World::new(6);
        let mut hub = Vec::new();
        let mut peers = peers_in(&world, 2, &schema, registry).await;
        peers[0]
            .run("INSERT INTO shelves VALUES (1, 'd'), (2, 'x')")
            .await;
        settle(&mut peers, &mut hub).await;
        world.later(5);
        peers[0]
            .run("UPDATE shelves SET code = 'z' WHERE code = 'x'")
            .await;
        let moved = peers[0].push(&mut hub).await;
        let other = &mut peers[1];
        other
            .run("INSERT INTO labels (body, code) VALUES ('l', 'x')")
            .await;
        sent_by(other).await;
        other.replica.apply(&mut other.conn, &moved).await.unwrap();
        world.later(5);
        other.run("UPDATE labels SET body = 'm'").await;
        assert_eq!(fields_of(&sent_by(other).await), ["body"], "{action}");
    }
}

/// Finding what a trigger wrote takes an operation made over again, which only one whose writes
/// changed more than their own rows, where that may be a synced row, pays for.
#[tokio::test]
async fn an_apply_is_made_once_unless_a_trigger_may_have_written_a_synced_row() {
    for (trigger, again) in [
        ("SELECT 1", false),
        ("INSERT INTO log VALUES (NEW.title)", false),
        ("UPDATE books SET stamped = 'now' WHERE id = NEW.id", false),
        (
            "INSERT INTO titles (titles, rowid, title) VALUES ('delete', OLD.id, OLD.title);
             INSERT INTO titles (rowid, title) VALUES (NEW.id, NEW.title)",
            false,
        ),
        ("UPDATE books SET status = 'x' WHERE id = -1", false),
        ("UPDATE books SET status = 'x' WHERE id = NEW.id", true),
    ] {
        let world = World::new(6);
        let mut hub = Vec::new();
        let mut peers = shelved(&world, &mut hub).await;
        for sql in [
            "CREATE TABLE log (title TEXT)",
            "ALTER TABLE books ADD COLUMN stamped TEXT",
            "CREATE VIRTUAL TABLE titles USING fts5 (title, content='books', content_rowid='id')",
            "INSERT INTO titles (titles) VALUES ('rebuild')",
            &format!("CREATE TRIGGER t AFTER UPDATE ON books BEGIN {trigger}; END"),
        ] {
            peers[1].run(sql).await;
        }
        peers[0].run("UPDATE books SET title = 'B'").await;
        let sent = peers[0].push(&mut hub).await;
        let other = &mut peers[1];
        // The triggers this file's checks add count among what a write changes besides.
        let checks =
            "SELECT name FROM sqlite_master WHERE type = 'trigger' AND name LIKE 'witness%'";
        for name in other.lines(checks).await {
            other.run(&format!("DROP TRIGGER \"{name}\"")).await;
        }
        let statements = Statements::watch(&mut other.conn).await;
        other.replica.apply(&mut other.conn, &sent).await.unwrap();
        let rehearsed = statements.started("SAVEPOINT fongo_rehearsal") > 0;
        assert_eq!(rehearsed, again, "{trigger}");
    }
}

/// Why each entity `applied` holds is held, in order.
fn reasons_of(applied: &Applied) -> Vec<Option<HeldReason>> {
    applied.held.iter().map(|h| h.reason).collect()
}

/// The reason of a write not made because a trigger would answer it with a loss.
const ANSWERED: Option<HeldReason> = Some(HeldReason::Sqlite {
    code: ffi::SQLITE_CONSTRAINT_TRIGGER,
});

/// A value kept as a baseline in a field a trigger had put one in is this replica's own: an edit of
/// another field of its set sends it with the set, not what was received for it before.
#[tokio::test]
async fn a_baseline_kept_over_what_a_trigger_put_in_a_set_goes_with_the_set() {
    let schema = &[
        "CREATE TABLE tasks (name TEXT NOT NULL PRIMARY KEY, status TEXT, finished TEXT,
             archived INTEGER)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::natural("tasks", "tasks", &["name"])
                .field("name")
                .field("status")
                .field("finished")
                .field("archived")
                .together(&["status", "finished"]),
        ])
        .unwrap()
    };
    let world = World::new(6);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, schema, registry).await;
    peers[0]
        .run("INSERT INTO tasks VALUES ('a', 'reading', NULL, 0)")
        .await;
    settle(&mut peers, &mut hub).await;
    peers[0].run("UPDATE tasks SET archived = 1").await;
    let archived = peers[0].push(&mut hub).await;
    let (one, other) = peers.split_at_mut(1);
    let (one, other) = (&mut one[0], &mut other[0]);
    other
        .run(
            "CREATE TRIGGER closes AFTER UPDATE OF archived ON tasks
             BEGIN UPDATE tasks SET status = 'closed'; END",
        )
        .await;
    other
        .replica
        .apply(&mut other.conn, &archived)
        .await
        .unwrap();
    other.replica.suspend(&mut other.conn).await.unwrap();
    other.run("UPDATE tasks SET status = 'own'").await;
    let resumed = other.replica.resume(&mut other.conn, Resume::Baseline);
    resumed.await.unwrap();
    world.later(5);
    other.run("UPDATE tasks SET finished = '2020'").await;
    one.apply(&sent_by(other).await).await;
    let rows = "SELECT status || ' ' || finished FROM tasks";
    assert_eq!(one.lines(rows).await, ["own 2020"]);
    assert_eq!(other.lines(rows).await, ["own 2020"]);
}

/// A row a trigger deleted is still named by rows that show, once their records change: it is put
/// back for them, not waited for. Where the table refuses it, that is reported, and both rows go
/// in once it does not, though neither record has changed.
#[tokio::test]
async fn a_row_naming_one_an_application_trigger_deleted_takes_the_next_edit_of_its_record() {
    for (action, owned) in [("SET NULL", false), ("CASCADE", true)] {
        for refused in [false, true] {
            let books = format!(
                "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, archived INTEGER,
                    shelf_id INTEGER REFERENCES shelves(id) ON DELETE {action})"
            );
            let schema = [
                "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT)",
                &books,
            ];
            let registry = match owned {
                true => || shelves_and_books(|c| c.owner("shelf_id", "shelves")),
                false => || shelves_and_books(|c| c.reference("shelf_id", "shelves")),
            };
            let world = World::new(6);
            let mut hub = Vec::new();
            let mut peers = peers_in(&world, 2, &schema, registry).await;
            peers[0].run("INSERT INTO shelves VALUES (1, 'S')").await;
            peers[0]
                .run("INSERT INTO books VALUES (1, 'A', 0, 1)")
                .await;
            settle(&mut peers, &mut hub).await;
            peers[1]
                .run(
                    "CREATE TRIGGER clears AFTER INSERT ON shelves WHEN NEW.name = 'Q'
                     BEGIN DELETE FROM shelves WHERE name = 'S'; END",
                )
                .await;
            peers[0].run("INSERT INTO shelves VALUES (2, 'Q')").await;
            let other_shelf = peers[0].push(&mut hub).await;
            world.later(5);
            peers[0].run("UPDATE books SET title = 'B'").await;
            let titled = peers[0].push(&mut hub).await;
            let other = &mut peers[1];
            other
                .replica
                .apply(&mut other.conn, &other_shelf)
                .await
                .unwrap();
            assert_eq!(other.lines("SELECT name FROM shelves").await, ["Q"]);
            if refused {
                other
                    .run(
                        "CREATE TRIGGER full BEFORE INSERT ON shelves
                         BEGIN SELECT RAISE(ABORT, 'full'); END",
                    )
                    .await;
                let applied = other.replica.apply(&mut other.conn, &titled).await.unwrap();
                assert!(reasons_of(&applied).contains(&ANSWERED), "{applied:?}");
                other.run("DROP TRIGGER full").await;
            }
            let again = if refused { &[][..] } else { &titled[..] };
            let applied = other.replica.apply(&mut other.conn, again).await.unwrap();
            assert!(applied.held.is_empty(), "{action}: {:?}", applied.held);
            assert!(sent_by(other).await.is_empty());
            let rows = "SELECT b.title || ' on ' || s.name FROM books b
                          JOIN shelves s ON s.id = b.shelf_id";
            assert_eq!(other.lines(rows).await, ["B on S"], "{action}");
        }
    }
}

fn shelves_and_books(names: fn(Collection) -> Collection) -> Registry {
    let books = Collection::minted("books", "books", "id")
        .field("title")
        .field("archived");
    Registry::new(vec![
        Collection::minted("shelves", "shelves", "id").field("name"),
        names(books),
    ])
    .unwrap()
}

/// A write to one field of a set that changes together sends the set whole. Of the fields the user
/// left alone it sends what was received, not what a trigger put there: in a row the kernel updated
/// or inserted, and again and again, as the trigger puts it back.
#[tokio::test]
async fn a_set_is_sent_with_what_was_received_for_a_field_an_application_trigger_set() {
    let schema = &[
        "CREATE TABLE tasks (name TEXT NOT NULL PRIMARY KEY, status TEXT, finished TEXT,
             archived INTEGER)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::natural("tasks", "tasks", &["name"])
                .field("name")
                .field("status")
                .field("finished")
                .field("archived")
                .together(&["status", "finished"]),
        ])
        .unwrap()
    };
    let rows =
        "SELECT name || ' ' || status || ' ' || COALESCE(finished, '-') FROM tasks ORDER BY 1";
    for inserted in [false, true] {
        let world = World::new(6);
        let mut hub = Vec::new();
        let mut peers = peers_in(&world, 2, schema, registry).await;
        let archived = i64::from(inserted);
        peers[0]
            .run(&format!(
                "INSERT INTO tasks VALUES ('a', 'reading', NULL, {archived})"
            ))
            .await;
        let mut sent = peers[0].push(&mut hub).await;
        let (one, other) = peers.split_at_mut(1);
        let (one, other) = (&mut one[0], &mut other[0]);
        if !inserted {
            other.apply(&sent).await;
            world.later(5);
            one.run("UPDATE tasks SET archived = 1").await;
            sent = one.push(&mut hub).await;
        }
        for event in ["INSERT", "UPDATE"] {
            other
                .run(&format!(
                    "CREATE TRIGGER closes_{event} AFTER {event} ON tasks
                     WHEN NEW.archived = 1 AND NEW.status <> 'closed'
                     BEGIN UPDATE tasks SET status = 'closed' WHERE name = NEW.name; END"
                ))
                .await;
        }
        other.replica.apply(&mut other.conn, &sent).await.unwrap();
        assert_eq!(other.lines(rows).await, ["a closed -"]);
        for finished in ["2020", "2021"] {
            world.later(5);
            other
                .run(&format!("UPDATE tasks SET finished = '{finished}'"))
                .await;
            let sent = sent_by(other).await;
            assert_eq!(fields_of(&sent), ["status", "finished"]);
            one.apply(&sent).await;
            assert_eq!(one.lines(rows).await, [format!("a reading {finished}")]);
        }
        // The user's own write of the field is sent.
        world.later(5);
        other
            .run("UPDATE tasks SET status = 'mine', archived = 0")
            .await;
        one.apply(&sent_by(other).await).await;
        assert_eq!(one.lines(rows).await, ["a mine 2021"]);
        assert_eq!(other.lines(rows).await, ["a mine 2021"]);
    }
}

/// Items, and tags known by their name.
const ITEMS_AND_TAGS: &[&str] = &[
    "CREATE TABLE items (id INTEGER PRIMARY KEY, code TEXT UNIQUE, title TEXT, note TEXT)",
    "CREATE TABLE tags (name TEXT NOT NULL PRIMARY KEY, colour TEXT, note TEXT)",
];

fn items_and_tags() -> Registry {
    Registry::new(vec![
        Collection::minted("items", "items", "id")
            .field("code")
            .field("title")
            .field("note")
            .identity(&["code"]),
        Collection::natural("tags", "tags", &["name"])
            .field("name")
            .field("colour")
            .field("note"),
    ])
    .unwrap()
}

const TAG_ROWS: &str = "SELECT name || ' ' || COALESCE(colour, '-') || ' ' || COALESCE(note, '-') FROM tags ORDER BY 1";

/// Whether every one of `changes` has the oldest clock, which no value written anywhere loses to.
fn oldest(changes: &[Change]) -> bool {
    changes.iter().all(|c| c.clock.wall_ms == 0)
}

/// A row a trigger makes during an apply, of a record known by its natural key or an identity and
/// made on another replica too, is recorded as a row found at an install is, as the oldest write:
/// what the trigger left in it never replaces what another replica wrote, not even once the user
/// edits it.
#[tokio::test]
async fn a_row_an_application_trigger_makes_during_an_apply_sends_only_what_is_edited() {
    let world = World::new(6);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, ITEMS_AND_TAGS, items_and_tags).await;
    peers[1]
        .run(
            "CREATE TRIGGER tag AFTER INSERT ON items BEGIN
             INSERT OR IGNORE INTO tags (name, colour) VALUES (NEW.code, 'grey');
             INSERT OR IGNORE INTO items (code, title) VALUES ('z', 'grey'); END",
        )
        .await;
    peers[0]
        .run("INSERT INTO items VALUES (1, 'a', 'one', NULL)")
        .await;
    let item = peers[0].push(&mut hub).await;
    world.later(5);
    peers[0]
        .run("INSERT INTO tags VALUES ('a', 'red', NULL)")
        .await;
    peers[0]
        .run("INSERT INTO items VALUES (2, 'z', 'red', NULL)")
        .await;
    let red = peers[0].push(&mut hub).await;
    let (one, other) = peers.split_at_mut(1);
    let (one, other) = (&mut one[0], &mut other[0]);
    other.replica.apply(&mut other.conn, &item).await.unwrap();
    let made = sent_by(other).await;
    assert!(oldest(&made), "{made:?}");
    world.later(5);
    other.run("UPDATE tags SET note = 'n'").await;
    other
        .run("UPDATE items SET note = 'n' WHERE code = 'z'")
        .await;
    let sent = sent_by(other).await;
    assert_eq!(fields_of(&sent), ["note", "note"]);
    one.apply(&made).await;
    one.apply(&sent).await;
    let applied = other.replica.apply(&mut other.conn, &red).await.unwrap();
    assert!(applied.held.is_empty(), "{:?}", applied.held);
    let items = "SELECT code || ' ' || title || ' ' || COALESCE(note, '-') FROM items ORDER BY 1";
    for peer in [one, other] {
        assert_eq!(peer.lines(TAG_ROWS).await, ["a red n"]);
        assert_eq!(peer.lines(items).await, ["a one -", "z red n"]);
    }
}

/// A row a trigger makes without an identity is no other replica's, and stays unsent. Given an
/// identity by the user later, it is found to be one with another replica's record, and what the
/// trigger left in it is sent as the oldest write.
#[tokio::test]
async fn a_row_an_application_trigger_makes_without_an_identity_does_not_overwrite_the_one_it_joins()
 {
    let world = World::new(6);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, ITEMS_AND_TAGS, items_and_tags).await;
    peers[1]
        .run(
            "CREATE TRIGGER item AFTER INSERT ON tags BEGIN
             INSERT INTO items (title) VALUES ('grey'); END",
        )
        .await;
    peers[0]
        .run("INSERT INTO tags VALUES ('a', 'red', NULL)")
        .await;
    let tag = peers[0].push(&mut hub).await;
    world.later(5);
    peers[0]
        .run("INSERT INTO items VALUES (1, 'z', 'red', NULL)")
        .await;
    peers[0].push(&mut hub).await;
    let (one, other) = peers.split_at_mut(1);
    let (one, other) = (&mut one[0], &mut other[0]);
    other.replica.apply(&mut other.conn, &tag).await.unwrap();
    assert!(sent_by(other).await.is_empty());
    world.later(5);
    other.run("UPDATE items SET code = 'z'").await;
    let sent = sent_by(other).await;
    one.apply(&sent).await;
    assert_eq!(one.lines(ITEM_ROWS).await, ["z red"]);
}

/// What the user changes in a row a trigger made without an identity is an edit made then, and the
/// rest is no one's, though the trigger wrote in the row again, or the user edited it before
/// giving it the identity; a row made anew at its id is the user's whole. The record it joins is
/// edited elsewhere meanwhile, and everything arrives twice.
#[tokio::test]
async fn a_users_edits_of_a_row_made_without_an_identity_are_all_that_wins_in_the_one_it_joins() {
    let cases: [(&[&str], &str); 6] = [
        (&["UPDATE items SET code = 'z'"], "z blue -"),
        (&["UPDATE items SET code = 'z', title = 'mine'"], "z mine -"),
        (
            &["UPDATE items SET note = 'n'", "UPDATE items SET code = 'z'"],
            "z blue n",
        ),
        (
            &[
                "UPDATE items SET title = 'mine'",
                "UPDATE items SET code = 'z'",
            ],
            "z mine -",
        ),
        (
            &["DELETE FROM items; INSERT INTO items VALUES (1, 'z', 'grey LAST', NULL)"],
            "z grey LAST -",
        ),
        (
            &[
                "DELETE FROM items",
                "INSERT INTO items VALUES (1, 'z', 'grey LAST', NULL)",
            ],
            "z grey LAST -",
        ),
    ];
    for (edits, settled) in cases {
        for last in ["a", "b"] {
            let context = format!("{edits:?} after {last}");
            let settled = settled.replace("LAST", last);
            let world = World::new(6);
            let mut hub = Vec::new();
            let mut peers = peers_in(&world, 2, ITEMS_AND_TAGS, items_and_tags).await;
            peers[1]
                .run(
                    "CREATE TRIGGER item AFTER INSERT ON tags BEGIN
                     INSERT INTO items (title) SELECT 'grey' WHERE NOT EXISTS (SELECT 1 FROM items);
                     UPDATE items SET title = 'grey ' || NEW.name WHERE title LIKE 'grey%'; END",
                )
                .await;
            let (one, other) = peers.split_at_mut(1);
            let (one, other) = (&mut one[0], &mut other[0]);
            for name in ["a", "b"] {
                one.run(&format!("INSERT INTO tags VALUES ('{name}', 'red', NULL)"))
                    .await;
                let tag = one.push(&mut hub).await;
                other.replica.apply(&mut other.conn, &tag).await.unwrap();
                assert!(sent_by(other).await.is_empty(), "{context}");
                if name == last {
                    break;
                }
            }
            one.run("INSERT INTO items VALUES (1, 'z', 'red', NULL)")
                .await;
            let mut theirs = one.push(&mut hub).await;
            world.later(5);
            one.run("UPDATE items SET title = 'blue'").await;
            theirs.extend(one.push(&mut hub).await);
            world.later(5);
            let mut sent = Vec::new();
            for sql in edits {
                for sql in sql.split("; ") {
                    other.run(&sql.replace("LAST", last)).await;
                }
                sent.extend(sent_by(other).await);
                assert!(sent_by(other).await.is_empty(), "{context}");
            }
            for _ in 0..2 {
                one.apply(&sent).await;
                let applied = other.replica.apply(&mut other.conn, &theirs).await;
                assert!(applied.unwrap().held.is_empty(), "{context}");
            }
            let rows = "SELECT code || ' ' || title || ' ' || COALESCE(note, '-') FROM items";
            for peer in [&mut *one, &mut *other] {
                assert_eq!(peer.lines(rows).await, [&*settled], "{context}: {sent:?}");
            }
            assert_eq!(other.int("SELECT count(*) FROM fongo_found").await, 0);
            // What is written after goes both ways, a deletion too.
            world.later(5);
            one.run("UPDATE items SET title = 'late'").await;
            let late = one.push(&mut hub).await;
            other.replica.apply(&mut other.conn, &late).await.unwrap();
            let titles = "SELECT title FROM items";
            assert_eq!(other.lines(titles).await, ["late"], "{context}");
            other.run("DELETE FROM items").await;
            one.apply(&sent_by(other).await).await;
            assert_eq!(one.int("SELECT count(*) FROM items").await, 0, "{context}");
        }
    }
}

/// A row a trigger made without an identity and a trigger removes again is forgotten: one the
/// user makes at its id is the user's whole.
#[tokio::test]
async fn a_row_made_where_a_trigger_made_and_removed_one_without_an_identity_is_the_users() {
    let world = World::new(6);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, ITEMS_AND_TAGS, items_and_tags).await;
    peers[1]
        .run(
            "CREATE TRIGGER item AFTER INSERT ON tags BEGIN
             DELETE FROM items;
             INSERT INTO items (title) SELECT 'grey' WHERE NEW.name = 'a'; END",
        )
        .await;
    let (one, other) = peers.split_at_mut(1);
    let (one, other) = (&mut one[0], &mut other[0]);
    for (name, made) in [("a", 1), ("b", 0)] {
        one.run(&format!("INSERT INTO tags VALUES ('{name}', 'red', NULL)"))
            .await;
        let tag = one.push(&mut hub).await;
        other.replica.apply(&mut other.conn, &tag).await.unwrap();
        assert_eq!(other.int("SELECT count(*) FROM items").await, made);
        assert_eq!(other.int("SELECT count(*) FROM fongo_found").await, made);
    }
    one.run("INSERT INTO items VALUES (1, 'z', 'red', NULL)")
        .await;
    one.push(&mut hub).await;
    world.later(5);
    other
        .run("INSERT INTO items VALUES (1, 'z', 'grey', NULL)")
        .await;
    one.apply(&sent_by(other).await).await;
    assert_eq!(one.lines(ITEM_ROWS).await, ["z grey"]);
}

/// A row a trigger gives an identity after making it without one is recorded then, as the oldest
/// write.
#[tokio::test]
async fn a_row_a_trigger_gives_an_identity_later_is_recorded_as_the_oldest_write() {
    let world = World::new(6);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, ITEMS_AND_TAGS, items_and_tags).await;
    peers[1]
        .run(
            "CREATE TRIGGER item AFTER INSERT ON tags BEGIN
             UPDATE items SET code = 'z' WHERE title = 'grey';
             INSERT INTO items (title) SELECT 'grey' WHERE NEW.name = 'a'; END",
        )
        .await;
    let (one, other) = peers.split_at_mut(1);
    let (one, other) = (&mut one[0], &mut other[0]);
    let mut made = Vec::new();
    for name in ["a", "b"] {
        assert!(made.is_empty(), "{made:?}");
        one.run(&format!("INSERT INTO tags VALUES ('{name}', 'red', NULL)"))
            .await;
        let tag = one.push(&mut hub).await;
        other.replica.apply(&mut other.conn, &tag).await.unwrap();
        made = sent_by(other).await;
    }
    assert!(!made.is_empty() && oldest(&made), "{made:?}");
    assert_eq!(other.int("SELECT count(*) FROM fongo_found").await, 0);
    one.run("INSERT INTO items VALUES (1, 'z', 'red', NULL)")
        .await;
    let red = one.push(&mut hub).await;
    one.apply(&made).await;
    other.replica.apply(&mut other.conn, &red).await.unwrap();
    for peer in [one, other] {
        assert_eq!(peer.lines(ITEM_ROWS).await, ["z red"]);
    }
}

/// What a migration changes in a row a trigger made without an identity is the user's edit or the
/// replica's baseline, as the resume says; the rest is no one's, whenever the user gives it one.
#[tokio::test]
async fn a_row_made_without_an_identity_that_a_migration_changes_overwrites_only_with_that() {
    for (how, changes, settled) in [
        (Resume::Send, "upper(title)", "z GREY"),
        (Resume::Baseline, "upper(title)", "z red"),
        (Resume::Send, "title", "z red"),
        (Resume::Baseline, "title", "z red"),
    ] {
        let context = format!("{how:?} {changes}");
        let world = World::new(6);
        let mut hub = Vec::new();
        let mut peers = peers_in(&world, 2, ITEMS_AND_TAGS, items_and_tags).await;
        peers[1]
            .run(
                "CREATE TRIGGER item AFTER INSERT ON tags BEGIN
                 INSERT INTO items (title) VALUES ('grey'); END",
            )
            .await;
        let (one, other) = peers.split_at_mut(1);
        let (one, other) = (&mut one[0], &mut other[0]);
        one.run("INSERT INTO tags VALUES ('a', 'red', NULL)").await;
        let tag = one.push(&mut hub).await;
        other.replica.apply(&mut other.conn, &tag).await.unwrap();
        one.run("INSERT INTO items VALUES (1, 'z', 'red', NULL)")
            .await;
        let red = one.push(&mut hub).await;
        world.later(5);
        other.replica.suspend(&mut other.conn).await.unwrap();
        other
            .run(&format!("UPDATE items SET title = {changes}"))
            .await;
        let resumed = other.replica.resume(&mut other.conn, how).await;
        resumed.unwrap();
        let mut sent = sent_by(other).await;
        world.later(5);
        other.run("UPDATE items SET code = 'z'").await;
        sent.extend(sent_by(other).await);
        one.apply(&sent).await;
        other.replica.apply(&mut other.conn, &red).await.unwrap();
        for peer in [one, other] {
            assert_eq!(peer.lines(ITEM_ROWS).await, [settled], "{context}");
        }
    }
}

/// A row a trigger makes without an identity has no record until the user edits it. A row the user
/// makes that names it is sent with it, the row named as the oldest write.
#[tokio::test]
async fn a_row_naming_one_an_application_trigger_makes_without_an_identity_is_sent() {
    let world = World::new(6);
    let mut hub = Vec::new();
    let mut peers = shelved(&world, &mut hub).await;
    peers[1]
        .run(
            "CREATE TRIGGER copies AFTER UPDATE OF archived ON books BEGIN
             INSERT INTO books (shelf_id, title) VALUES (NEW.shelf_id, 'made'); END",
        )
        .await;
    peers[0].run("UPDATE books SET archived = 1").await;
    let archived = peers[0].push(&mut hub).await;
    let other = &mut peers[1];
    let applied = other.replica.apply(&mut other.conn, &archived).await;
    applied.unwrap();
    assert!(sent_by(other).await.is_empty());
    other
        .run("INSERT INTO notes (book_id, body) SELECT id, 'mine' FROM books WHERE title = 'made'")
        .await;
    let sent = sent_by(other).await;
    assert!(fields_of(&sent).contains(&"body"), "nothing sent: {sent:?}");
}

/// So it is whatever the user writes that names such a row, itself or through another a trigger
/// made, in a row made, moved, or that the trigger had name it: the rows named go before it, once,
/// and with what the user changed in them meanwhile and nothing else dated as an edit. So too
/// where nothing was kept of them, as by an earlier build, and collecting a row at a time.
#[tokio::test]
async fn rows_a_trigger_made_without_an_identity_go_with_the_first_row_sent_that_names_them() {
    // What the user writes, the fields then sent as edits, and what both replicas show.
    let cases: [(&[&str], &[&str], &[&str]); 5] = [
        (
            &["INSERT INTO notes (book_id, body) VALUES (2, 'mine')"],
            &["body", "book_id"],
            &["note mine on made", "note n1 on A"],
        ),
        (
            &["UPDATE notes SET book_id = 2"],
            &["book_id"],
            &["note n1 on made"],
        ),
        (
            &["UPDATE books SET title = 'B' WHERE id = 1"],
            &["title"],
            &["note n1 on B"],
        ),
        (
            &[
                "INSERT INTO notes (book_id, body) VALUES (2, 'mine')",
                "UPDATE books SET title = 'own' WHERE id = 2",
            ],
            &["body", "book_id", "title"],
            &["note mine on own", "note n1 on A"],
        ),
        (
            &[
                "UPDATE books SET isbn = 'z' WHERE id = 2",
                "INSERT INTO notes (book_id, body) VALUES (2, 'mine')",
            ],
            &["body", "book_id", "isbn"],
            &["note mine on Real", "note n1 on A"],
        ),
    ];
    for (writes, edited, settled) in cases {
        for kept in [true, false] {
            // An edit of a row of which nothing was kept cannot be told from what was there.
            if !kept && writes.len() > 1 {
                continue;
            }
            for steps in [false, true] {
                let context = format!("{writes:?}, kept: {kept}, steps: {steps}");
                let world = World::new(6);
                let mut hub = Vec::new();
                let mut peers = shelved(&world, &mut hub).await;
                peers[1]
                    .run(
                        "CREATE TRIGGER copies AFTER UPDATE OF archived ON books BEGIN
                         INSERT INTO shelves (name) VALUES ('new');
                         INSERT INTO books (shelf_id, title) SELECT max(id), 'made' FROM shelves;
                         UPDATE books SET shelf_id = (SELECT max(id) FROM shelves)
                          WHERE id = NEW.id; END",
                    )
                    .await;
                let (one, other) = peers.split_at_mut(1);
                let (one, other) = (&mut one[0], &mut other[0]);
                one.run("UPDATE books SET archived = 1").await;
                let archived = one.push(&mut hub).await;
                one.run("INSERT INTO books VALUES (5, 1, 'Real', NULL, 0, 'z')")
                    .await;
                let real = one.push(&mut hub).await;
                for _ in 0..2 {
                    let applied = other.replica.apply(&mut other.conn, &archived).await;
                    applied.unwrap();
                }
                assert!(sent_by(other).await.is_empty(), "{context}");
                assert_eq!(other.int("SELECT count(*) FROM books").await, 2);
                if !kept {
                    other.run("DELETE FROM fongo_found").await;
                }
                world.later(5);
                for sql in writes {
                    other.run(sql).await;
                }
                let mut more = steps;
                while more {
                    let step = other.replica.collect_step(&mut other.conn, 1).await;
                    more = step.unwrap().more;
                }
                let sent = sent_by(other).await;
                assert!(sent_by(other).await.is_empty(), "{context}");
                let (made, edits): (Vec<Change>, Vec<Change>) =
                    sent.iter().cloned().partition(|c| c.clock.wall_ms == 0);
                assert!(!made.is_empty(), "{context}: {sent:?}");
                let mut fields = fields_of(&edits);
                fields.retain(|f| *f != DELETED);
                fields.sort_unstable();
                assert_eq!(fields, edited, "{context}: {sent:?}");
                for _ in 0..2 {
                    assert!(one.apply(&sent).await.held.is_empty(), "{context}");
                    let applied = other.replica.apply(&mut other.conn, &real).await.unwrap();
                    assert!(applied.held.is_empty(), "{context}: {:?}", applied.held);
                }
                let rows = "SELECT 'note ' || n.body || ' on ' || b.title
                              FROM notes n JOIN books b ON b.id = n.book_id ORDER BY 1";
                for peer in [&mut *one, &mut *other] {
                    assert_eq!(peer.lines(rows).await, settled, "{context}: {sent:?}");
                    let uncollected = "SELECT count(*) FROM fongo_dirty";
                    assert_eq!(peer.int(uncollected).await, 0, "{context}");
                }
                // A deletion of what a trigger made is sent as any is.
                world.later(5);
                other
                    .run("DELETE FROM books WHERE title IN ('made', 'own')")
                    .await;
                one.apply(&sent_by(other).await).await;
                let made = "SELECT count(*) FROM books WHERE title IN ('made', 'own')";
                assert_eq!(one.int(made).await, 0, "{context}");
            }
        }
    }
}

/// A shelf at an id the user gave to another, which a book a trigger made there without an
/// identity names, on the second of two peers, with foreign keys not enforced; and what the first
/// sent since of a book `Real` whose identity the user is yet to give the one made.
async fn made_on_a_replaced_shelf(
    world: &World,
    hub: &mut Vec<Change>,
) -> (Vec<Peer>, Vec<Change>) {
    let mut peers = shelved(world, hub).await;
    peers[1]
        .run(
            "CREATE TRIGGER copies AFTER UPDATE OF archived ON books WHEN NEW.archived = 1 BEGIN
             INSERT INTO books (shelf_id, title) VALUES (NEW.shelf_id, 'made'); END",
        )
        .await;
    peers[1]
        .run(
            "CREATE TRIGGER clears AFTER UPDATE OF archived ON books WHEN NEW.archived = 2 BEGIN
             DELETE FROM books WHERE title = 'made'; END",
        )
        .await;
    let (one, other) = peers.split_at_mut(1);
    let (one, other) = (&mut one[0], &mut other[0]);
    one.run("UPDATE books SET archived = 1").await;
    let archived = one.push(hub).await;
    one.run("INSERT INTO shelves VALUES (2, 'T')").await;
    one.run("INSERT INTO books VALUES (5, 2, 'Real', NULL, 0, 'z')")
        .await;
    let real = one.push(hub).await;
    let applied = other.replica.apply(&mut other.conn, &archived).await;
    applied.unwrap();
    assert!(sent_by(other).await.is_empty());
    world.later(5);
    other.run("PRAGMA foreign_keys = OFF").await;
    other.run("DELETE FROM shelves WHERE id = 1").await;
    other.run("INSERT INTO shelves VALUES (1, 'S2')").await;
    (peers, real)
}

/// Copies of the two peers of [`made_on_a_replaced_shelf`], to go on from.
async fn copies(world: &World, from: &mut [Peer]) -> [Peer; 2] {
    let mut other = from[1].copy(world, 3).await;
    other.run("PRAGMA foreign_keys = OFF").await;
    [from[0].copy(world, 2).await, other]
}

/// A book a trigger made without an identity that names a shelf the user replaced at its id goes
/// with the new shelf, still as the oldest write: given an identity later, what the trigger put in
/// it replaces nothing of the record it joins. So too where nothing was kept of it, and where
/// either collect is stopped at any statement and made again.
#[tokio::test]
async fn a_row_a_trigger_made_that_names_a_row_replaced_at_its_id_overwrites_nothing_it_joins() {
    let world = World::new(6);
    let (mut from, real) = made_on_a_replaced_shelf(&world, &mut Vec::new()).await;
    for (kept, stopping) in [(true, Some(0)), (true, Some(1)), (false, None)] {
        let mut n = 0;
        loop {
            n += 1;
            let context = format!("kept: {kept}, collect {stopping:?} stopped at {n}");
            let [one, other] = &mut copies(&world, &mut from).await;
            if !kept {
                other.run("DELETE FROM fongo_found").await;
            }
            let statements = Statements::watch(&mut other.conn).await;
            let mut stopped = false;
            let mut sent = Vec::new();
            for collect in [0, 1] {
                if collect == 1 {
                    world.later(5);
                    other
                        .run("UPDATE books SET isbn = 'z' WHERE title = 'made'")
                        .await;
                }
                if Some(collect) == stopping {
                    statements.stop_at(n);
                    stopped = other.replica.collect(&mut other.conn).await.is_err();
                    statements.stop_at(0);
                }
                sent.extend(sent_by(other).await);
            }
            for _ in 0..2 {
                for (peer, changes) in [(&mut *one, &sent), (&mut *other, &real)] {
                    let applied = peer.replica.apply(&mut peer.conn, changes).await.unwrap();
                    assert!(applied.held.is_empty(), "{context}: {:?}", applied.held);
                }
            }
            for peer in [one, other] {
                let titles = peer.lines("SELECT title FROM books WHERE isbn = 'z'").await;
                assert_eq!(titles, ["Real"], "{context}: {sent:?}");
                assert_eq!(peer.int("SELECT count(*) FROM fongo_found").await, 0);
                assert_eq!(peer.int("SELECT count(*) FROM fongo_dirty").await, 0);
            }
            if !stopped {
                assert!(stopping.is_none() || n > 20, "{n}");
                break;
            }
        }
    }
}

/// How the row a trigger made goes from its id, whose next row is the user's.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Goes {
    /// Another replica deleted it.
    Deleted,
    /// A trigger deletes it as the kernel applies.
    ByATrigger,
}

/// What was kept of a row a trigger made goes once the row has a record, and with the row at the
/// latest, where an earlier build left it: a row the user makes at its id is the user's whole,
/// though it holds what the trigger put in the one before. So too where the collect that records
/// the first, the apply that removes it or the collect of the second is stopped at any statement
/// and made again.
#[tokio::test]
async fn a_row_made_at_the_id_of_one_a_trigger_made_and_that_was_sent_is_the_users_whole() {
    let world = World::new(6);
    let (mut from, real) = made_on_a_replaced_shelf(&world, &mut Vec::new()).await;
    for goes in [Goes::Deleted, Goes::ByATrigger] {
        for (left, stopping) in [(false, 0), (false, 1), (false, 2), (true, 1)] {
            let mut n = 0;
            loop {
                n += 1;
                let context = format!("{goes:?}, left: {left}, {stopping} stopped at {n}");
                let [one, other] = &mut copies(&world, &mut from).await;
                other
                    .run("CREATE TABLE before AS SELECT * FROM fongo_found")
                    .await;
                let statements = Statements::watch(&mut other.conn).await;
                let mut stopped = false;
                let mut sent = Vec::new();
                for step in 0..3 {
                    let mut changes = Vec::new();
                    if step == 1 {
                        if left {
                            other
                                .run("INSERT OR REPLACE INTO fongo_found SELECT * FROM before")
                                .await;
                        }
                        one.replica.apply(&mut one.conn, &sent).await.unwrap();
                        world.later(5);
                        one.run(match goes {
                            Goes::Deleted => "DELETE FROM books WHERE title = 'made'",
                            Goes::ByATrigger => "UPDATE books SET archived = 2 WHERE title = 'A'",
                        })
                        .await;
                        changes = sent_by(one).await;
                    } else if step == 2 {
                        let left = "SELECT count(*) FROM books WHERE id = 2";
                        assert_eq!(other.int(left).await, 0, "{context}");
                        world.later(5);
                        other
                            .run("INSERT INTO books VALUES (2, 1, 'made', NULL, NULL, 'z')")
                            .await;
                    }
                    for again in [false, true] {
                        if !again {
                            if step != stopping {
                                continue;
                            }
                            statements.stop_at(n);
                        }
                        let done = match step {
                            1 => other
                                .replica
                                .apply(&mut other.conn, &changes)
                                .await
                                .map(drop),
                            _ => other.replica.collect(&mut other.conn).await.map(drop),
                        };
                        statements.stop_at(0);
                        match again {
                            true => done.unwrap(),
                            false => stopped = done.is_err(),
                        }
                    }
                    sent = sent_by(other).await;
                }
                let edited = |f: &str| sent.iter().any(|c| c.field == f && c.clock.wall_ms > 0);
                assert!(edited("title") && edited("shelf_id"), "{context}: {sent:?}");
                for (peer, changes) in [(&mut *one, &sent), (&mut *other, &real)] {
                    let applied = peer.replica.apply(&mut peer.conn, changes).await.unwrap();
                    assert!(applied.held.is_empty(), "{context}: {:?}", applied.held);
                }
                for peer in [one, other] {
                    let titles = peer.lines("SELECT title FROM books WHERE isbn = 'z'").await;
                    assert_eq!(titles, ["made"], "{context}: {sent:?}");
                }
                if !stopped {
                    assert!(n > 20, "{n}");
                    break;
                }
            }
        }
    }
}

/// A row a trigger makes of a record known by its key, which names one it made without an
/// identity, goes at once with the one it names, both as the oldest writes, and neither waits.
#[tokio::test]
async fn a_natural_row_a_trigger_makes_goes_with_the_row_it_names_that_the_trigger_made() {
    let schema = [
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)",
        "CREATE TABLE tags (book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
             tag TEXT NOT NULL, note TEXT, PRIMARY KEY (book_id, tag))",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("books", "books", "id").field("title"),
            Collection::natural("tags", "tags", &["book_id", "tag"])
                .owner("book_id", "books")
                .field("tag")
                .field("note"),
        ])
        .unwrap()
    };
    let world = World::new(6);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, &schema, registry).await;
    peers[1]
        .run(
            "CREATE TRIGGER copies AFTER INSERT ON books WHEN NEW.title = 'A' BEGIN
             INSERT INTO books (title) VALUES ('made');
             INSERT INTO tags (book_id, tag) SELECT max(id), 't' FROM books; END",
        )
        .await;
    let (one, other) = peers.split_at_mut(1);
    let (one, other) = (&mut one[0], &mut other[0]);
    one.run("INSERT INTO books VALUES (1, 'A')").await;
    let book = one.push(&mut hub).await;
    for _ in 0..2 {
        let applied = other.replica.apply(&mut other.conn, &book).await.unwrap();
        assert!(applied.held.is_empty(), "{:?}", applied.held);
    }
    let made = sent_by(other).await;
    assert!(!made.is_empty() && oldest(&made), "{made:?}");
    world.later(5);
    other.run("UPDATE tags SET note = 'n'").await;
    let edited = sent_by(other).await;
    assert_eq!(fields_of(&edited), ["note"]);
    one.apply(&made).await;
    one.apply(&edited).await;
    let rows = "SELECT b.title || ' ' || t.tag || ' ' || t.note
                  FROM tags t JOIN books b ON b.id = t.book_id";
    for peer in [one, other] {
        assert_eq!(peer.lines(rows).await, ["made t n"]);
        assert_eq!(peer.int("SELECT count(*) FROM books").await, 2);
        assert_eq!(peer.int("SELECT count(*) FROM fongo_dirty").await, 0);
    }
}

/// A row that names one a trigger made that is too large to send waits, and every collect reports
/// the one it waits for; both go once it can.
#[tokio::test]
async fn a_row_naming_one_a_trigger_made_that_cannot_be_sent_waits_and_is_reported() {
    for kept in [true, false] {
        let world = World::new(6);
        let mut hub = Vec::new();
        let mut peers = shelved(&world, &mut hub).await;
        peers[1]
            .run(
                "CREATE TRIGGER copies AFTER UPDATE OF archived ON books BEGIN
                 INSERT INTO books (shelf_id, title)
                 VALUES (NEW.shelf_id, printf('%.*c', 5000, 'x')); END",
            )
            .await;
        let (one, other) = peers.split_at_mut(1);
        let (one, other) = (&mut one[0], &mut other[0]);
        one.run("UPDATE books SET archived = 1").await;
        let archived = one.push(&mut hub).await;
        let limited = other.replica.clone();
        let limited = limited.record_max_envelope(&mut other.conn, Some(2_000));
        limited.await.unwrap();
        let applied = other.replica.apply(&mut other.conn, &archived).await;
        applied.unwrap();
        if !kept {
            other.run("DELETE FROM fongo_found").await;
        }
        other
            .run("INSERT INTO notes (book_id, body) VALUES (2, 'mine')")
            .await;
        for _ in 0..2 {
            let collected = other.replica.collect_reported(&mut other.conn).await;
            let too_large = collected.unwrap().too_large;
            let named: Vec<_> = too_large
                .iter()
                .map(|t| (&*t.collection, &*t.key))
                .collect();
            assert_eq!(named, [("books", "[2]")], "kept: {kept}");
            assert!(sent_by(other).await.is_empty(), "kept: {kept}");
        }
        let raised = other.replica.clone();
        let raised = raised.record_max_envelope(&mut other.conn, None);
        raised.await.unwrap();
        let sent = sent_by(other).await;
        assert!(oldest(
            &sent
                .iter()
                .filter(|c| c.collection == "books")
                .cloned()
                .collect::<Vec<_>>()
        ));
        one.apply(&sent).await;
        let notes = "SELECT n.body || ' on ' || length(b.title)
                       FROM notes n JOIN books b ON b.id = n.book_id ORDER BY 1";
        for peer in [one, other] {
            assert_eq!(peer.lines(notes).await, ["mine on 5000", "n1 on 1"]);
        }
    }
}

/// Where the one named is longer than the kernel's record of it can be and nothing was kept of it,
/// as by an earlier build, it is reported all the same, and stops neither a collect nor an apply.
#[cfg(feature = "testing")]
#[tokio::test]
async fn a_row_naming_one_a_trigger_made_too_long_to_keep_waits_and_stops_nothing_else() {
    let world = World::new(6);
    let mut hub = Vec::new();
    let mut peers = shelved(&world, &mut hub).await;
    peers[1]
        .run(
            "CREATE TRIGGER copies AFTER UPDATE OF archived ON books BEGIN
             INSERT INTO books (shelf_id, title)
             VALUES (NEW.shelf_id, printf('%.*c', 49900, 'x')); END",
        )
        .await;
    let (one, other) = peers.split_at_mut(1);
    let (one, other) = (&mut one[0], &mut other[0]);
    one.run("UPDATE books SET archived = 1").await;
    let archived = one.push(&mut hub).await;
    one.run("INSERT INTO shelves VALUES (2, 'T')").await;
    let shelf = one.push(&mut hub).await;
    let applied = other.replica.apply(&mut other.conn, &archived).await;
    applied.unwrap();
    other.run("DELETE FROM fongo_found").await;
    other.replica = other.replica.clone().testing_a_lowered_length_limit();
    limit_length(&mut other.conn, 50_000).await;
    other
        .run("INSERT INTO notes (book_id, body) VALUES (2, 'mine')")
        .await;
    other.run("INSERT INTO shelves VALUES (7, 'own')").await;
    for again in [false, true] {
        let collected = other.replica.collect_reported(&mut other.conn).await;
        let too_large = collected.unwrap().too_large;
        let named: Vec<_> = too_large
            .iter()
            .map(|t| (&*t.collection, &*t.key))
            .collect();
        assert_eq!(named, [("books", "[2]")]);
        let sent = sent_by(other).await;
        assert_eq!(sent.is_empty(), again, "{sent:?}");
        assert!(sent.iter().all(|c| c.collection == "shelves"), "{sent:?}");
        one.apply(&sent).await;
        other.replica.apply(&mut other.conn, &shelf).await.unwrap();
    }
    limit_length(&mut other.conn, 1_000_000).await;
    let sent = sent_by(other).await;
    one.apply(&sent).await;
    let rows = "SELECT n.body || ' on ' || length(b.title)
                  FROM notes n JOIN books b ON b.id = n.book_id ORDER BY 1";
    for peer in [one, other] {
        assert_eq!(peer.lines(rows).await, ["mine on 49900", "n1 on 1"]);
        assert_eq!(peer.int("SELECT count(*) FROM shelves").await, 3);
    }
}

/// The record comes with the change whose trigger makes its row, before or after it, and shows as
/// it was received.
#[tokio::test]
async fn a_record_received_with_the_change_whose_trigger_makes_its_row_is_shown() {
    for tag_first in [false, true] {
        let world = World::new(6);
        let mut hub = Vec::new();
        let mut peers = peers_in(&world, 2, ITEMS_AND_TAGS, items_and_tags).await;
        peers[1]
            .run(
                "CREATE TRIGGER tag AFTER INSERT ON items BEGIN
                 INSERT OR REPLACE INTO tags (name, colour) VALUES (NEW.code, 'grey'); END",
            )
            .await;
        let mut writes = [
            "INSERT INTO items VALUES (1, 'a', 'one', NULL)",
            "INSERT INTO tags VALUES ('a', 'red', NULL)",
        ];
        if tag_first {
            writes.reverse();
        }
        for sql in writes {
            peers[0].run(sql).await;
        }
        let sent = peers[0].push(&mut hub).await;
        let (one, other) = peers.split_at_mut(1);
        let (one, other) = (&mut one[0], &mut other[0]);
        let applied = other.replica.apply(&mut other.conn, &sent).await.unwrap();
        assert!(applied.held.is_empty(), "{:?}", applied.held);
        let made = sent_by(other).await;
        assert!(oldest(&made), "{made:?}");
        world.later(5);
        other.run("UPDATE tags SET note = 'n'").await;
        let sent = sent_by(other).await;
        assert_eq!(fields_of(&sent), ["note"]);
        one.apply(&made).await;
        one.apply(&sent).await;
        assert_eq!(one.lines(TAG_ROWS).await, ["a red n"]);
        assert_eq!(other.lines(TAG_ROWS).await, ["a red n"]);
    }
}

/// A trigger that puts back a row the kernel deletes keeps it from being deleted, as one that
/// skips the delete does: the row waits as it was, still that of its record, and is reported.
#[tokio::test]
async fn a_delete_an_application_trigger_undoes_waits_without_giving_up_the_record() {
    let world = World::new(6);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, ITEMS_AND_TAGS, items_and_tags).await;
    peers[0]
        .run("INSERT INTO tags VALUES ('a', 'red', NULL)")
        .await;
    settle(&mut peers, &mut hub).await;
    peers[1]
        .run(
            "CREATE TRIGGER keeps AFTER DELETE ON tags BEGIN
             INSERT INTO tags (name, colour) VALUES (OLD.name, 'grey'); END",
        )
        .await;
    peers[0].run("DELETE FROM tags").await;
    let deleted = peers[0].push(&mut hub).await;
    world.later(5);
    peers[0]
        .run("INSERT INTO tags VALUES ('a', 'blue', NULL)")
        .await;
    let remade = peers[0].push(&mut hub).await;
    let (one, other) = peers.split_at_mut(1);
    let (one, other) = (&mut one[0], &mut other[0]);
    for _ in 0..2 {
        let applied = other.replica.apply(&mut other.conn, &deleted).await;
        assert_eq!(
            reasons_of(&applied.unwrap()),
            [Some(HeldReason::NoRowsChanged)]
        );
        assert_eq!(other.lines(TAG_ROWS).await, ["a red -"]);
    }
    world.later(5);
    other.run("UPDATE tags SET note = 'n'").await;
    let sent = sent_by(other).await;
    assert_eq!(fields_of(&sent), ["note"]);
    one.apply(&sent).await;
    let applied = other.replica.apply(&mut other.conn, &remade).await.unwrap();
    assert!(applied.held.is_empty(), "{:?}", applied.held);
    assert_eq!(one.lines(TAG_ROWS).await, ["a blue n"]);
    assert_eq!(other.lines(TAG_ROWS).await, ["a blue n"]);
}

/// A row a trigger gives another natural key stands for another record from then on, one another
/// replica may have written.
#[tokio::test]
async fn a_row_an_application_trigger_moves_to_another_key_does_not_overwrite_the_record_there() {
    let world = World::new(6);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, ITEMS_AND_TAGS, items_and_tags).await;
    peers[0]
        .run("INSERT INTO tags VALUES ('a', 'red', NULL)")
        .await;
    settle(&mut peers, &mut hub).await;
    peers[1]
        .run(
            "CREATE TRIGGER moves AFTER UPDATE OF note ON tags WHEN NEW.name = 'a'
             BEGIN UPDATE tags SET name = 'b' WHERE name = 'a'; END",
        )
        .await;
    peers[0].run("UPDATE tags SET note = 'x'").await;
    let noted = peers[0].push(&mut hub).await;
    world.later(5);
    peers[0]
        .run("INSERT INTO tags VALUES ('b', 'blue', NULL)")
        .await;
    let made = peers[0].push(&mut hub).await;
    let (one, other) = peers.split_at_mut(1);
    let (one, other) = (&mut one[0], &mut other[0]);
    other.replica.apply(&mut other.conn, &noted).await.unwrap();
    assert_eq!(other.lines(TAG_ROWS).await, ["b red x"]);
    let first = sent_by(other).await;
    assert!(oldest(&first), "{first:?}");
    world.later(5);
    other.run("UPDATE tags SET note = 'n'").await;
    let sent = sent_by(other).await;
    one.apply(&first).await;
    one.apply(&sent).await;
    let applied = other.replica.apply(&mut other.conn, &made).await.unwrap();
    assert!(applied.held.is_empty(), "{:?}", applied.held);
    assert_eq!(one.lines(TAG_ROWS).await, ["a red x", "b blue n"]);
    assert_eq!(
        other
            .lines("SELECT colour FROM tags WHERE name = 'b'")
            .await,
        ["blue"]
    );
}

/// A row a merge gives up has the rows written here that name it moved to the row kept. Where a
/// trigger answers that by writing over an edit held back, of the row kept or of the row moved, or
/// by deleting either, the merge waits.
#[tokio::test]
async fn a_merge_whose_trigger_would_take_an_edit_held_back_waits_for_it() {
    let bad = "CAST(x'6dff' AS TEXT)";
    for (does, blocks) in [
        (
            "UPDATE books SET status = 'moved' WHERE id = NEW.book_id",
            "status",
        ),
        ("DELETE FROM books WHERE id = NEW.book_id", "status"),
        ("UPDATE notes SET body = 'moved' WHERE id = NEW.id", "body"),
        ("DELETE FROM notes WHERE id = NEW.id", "body"),
    ] {
        let world = World::new(6);
        let mut hub = Vec::new();
        let mut peers = shelved(&world, &mut hub).await;
        peers[0]
            .run("INSERT INTO books (id, shelf_id, title, archived) VALUES (2, 1, 'A', 0)")
            .await;
        settle(&mut peers, &mut hub).await;
        let (first, second) = (
            peers[1].gid("books", 1).await,
            peers[1].gid("books", 2).await,
        );
        let (kept, gone) = if first < second { (1, 2) } else { (2, 1) };
        peers[0].run("DELETE FROM notes").await;
        settle(&mut peers, &mut hub).await;
        // Both replicas gave the books the same ids.
        peers[0].declare("books", kept, gone).await.unwrap();
        let joined = peers[0].push(&mut hub).await;
        let other = &mut peers[1];
        other
            .run(&format!(
                "CREATE TRIGGER moves AFTER UPDATE OF book_id ON notes BEGIN {does}; END"
            ))
            .await;
        world.later(5);
        if blocks == "status" {
            other
                .run(&format!(
                    "UPDATE books SET status = {bad} WHERE id = {kept}"
                ))
                .await;
        }
        other
            .run(&format!(
                "INSERT INTO notes (id, book_id, body) VALUES (9, {gone}, {bad})"
            ))
            .await;
        for _ in 0..2 {
            let applied = other.replica.apply(&mut other.conn, &joined).await.unwrap();
            assert_eq!(reasons_of(&applied), [ANSWERED], "{does}");
            assert_eq!(
                other
                    .int(&format!("SELECT count(*) FROM notes WHERE body = {bad}"))
                    .await,
                1,
                "{does}"
            );
            if blocks == "status" {
                let held = format!("SELECT status = {bad} FROM books WHERE id = {kept}");
                assert_eq!(other.int(&held).await, 1, "{does}");
            }
        }
        // Collected, the edits are kept, and the merge is made.
        world.later(5);
        other.run("UPDATE books SET status = 'mine'").await;
        other.run("UPDATE notes SET body = 'mine'").await;
        let applied = other.replica.apply(&mut other.conn, &[]).await.unwrap();
        // Where the trigger deletes the note as it is moved, the move waits still.
        let deletes = does.starts_with("DELETE");
        assert_eq!(
            applied.held.is_empty(),
            !deletes,
            "{does}: {:?}",
            applied.held
        );
        let sent = sent_by(other).await;
        if deletes {
            other.run("DROP TRIGGER moves").await;
            let applied = other.replica.apply(&mut other.conn, &[]).await.unwrap();
            assert!(applied.held.is_empty(), "{does}: {:?}", applied.held);
            assert!(sent_by(other).await.is_empty());
            let rows = ["book A on S mine 0", "note mine on A", "shelf S"];
            assert_eq!(other.lines(LIBRARY_ROWS).await, rows, "{does}");
        }
        let one = &mut peers[0];
        one.apply(&sent).await;
        assert_eq!(
            one.lines(LIBRARY_ROWS).await,
            ["book A on S mine 0", "note mine on A", "shelf S"],
            "{does}"
        );
    }
}

/// So is a row known by a key that names the one given up: its edit held back follows it to its new
/// key, whether or not a trigger answers the move, and a trigger that deletes it there keeps the
/// merge from being made.
#[tokio::test]
async fn an_edit_held_back_follows_a_row_a_merge_gives_another_key() {
    let bad = "CAST(x'6dff' AS TEXT)";
    let schema = &[
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)",
        "CREATE TABLE tags (book_id INTEGER NOT NULL REFERENCES books(id), tag TEXT NOT NULL,
             note TEXT, PRIMARY KEY (book_id, tag))",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("books", "books", "id").field("title"),
            Collection::natural("tags", "tags", &["book_id", "tag"])
                .owner("book_id", "books")
                .field("tag")
                .field("note"),
        ])
        .unwrap()
    };
    for does in ["", "UPDATE books SET title = 'moved'", "DELETE FROM tags"] {
        let world = World::new(6);
        let mut hub = Vec::new();
        let mut peers = peers_in(&world, 2, schema, registry).await;
        peers[0]
            .run("INSERT INTO books VALUES (1, 'A'), (2, 'A')")
            .await;
        settle(&mut peers, &mut hub).await;
        let (first, second) = (
            peers[1].gid("books", 1).await,
            peers[1].gid("books", 2).await,
        );
        let (kept, gone) = if first < second { (1, 2) } else { (2, 1) };
        peers[0].declare("books", kept, gone).await.unwrap();
        let joined = peers[0].push(&mut hub).await;
        let (one, other) = peers.split_at_mut(1);
        let (one, other) = (&mut one[0], &mut other[0]);
        if !does.is_empty() {
            other
                .run(&format!(
                    "CREATE TRIGGER moves AFTER UPDATE OF book_id ON tags BEGIN {does}; END"
                ))
                .await;
        }
        other
            .run(&format!("INSERT INTO tags VALUES ({gone}, 't', {bad})"))
            .await;
        let applied = other.replica.apply(&mut other.conn, &joined).await.unwrap();
        let waits = does.starts_with("DELETE");
        assert_eq!(
            reasons_of(&applied),
            Vec::from_iter(waits.then_some(ANSWERED)),
            "{does}"
        );
        assert_eq!(other.int("SELECT count(*) FROM tags").await, 1, "{does}");
        // It is still reported as held back, and nothing of it is sent.
        let applied = other.replica.apply(&mut other.conn, &[]).await.unwrap();
        assert_eq!(applied.unsendable.len(), 1, "{does}");
        assert!(sent_by(other).await.is_empty(), "{does}");
        world.later(5);
        other.run("UPDATE tags SET note = 'mine'").await;
        one.apply(&sent_by(other).await).await;
        assert_eq!(
            one.lines("SELECT tag || ' ' || note FROM tags").await,
            ["t mine"],
            "{does}"
        );
    }
}

/// A write whose trigger makes a synced row the kernel cannot record, here at a key that is a blob
/// or not UTF-8, or with other text that is not, is not made: what else the trigger does would go unseen, or the row could never
/// be told from the user's.
#[tokio::test]
async fn a_write_whose_trigger_makes_a_row_that_cannot_be_recorded_waits() {
    for key in [
        "name) VALUES (x'00'",
        "name) VALUES (CAST(x'6dff' AS TEXT)",
        "name, colour) VALUES ('a', CAST(x'6dff' AS TEXT)",
    ] {
        let world = World::new(6);
        let mut hub = Vec::new();
        let mut peers = peers_in(&world, 2, ITEMS_AND_TAGS, items_and_tags).await;
        peers[0]
            .run("INSERT INTO items VALUES (1, 'a', 'one', NULL)")
            .await;
        settle(&mut peers, &mut hub).await;
        peers[1]
            .run(&format!(
                "CREATE TRIGGER tag AFTER INSERT ON items BEGIN
                 UPDATE items SET title = 'closed' WHERE id = 1;
                 INSERT INTO tags ({key}); END"
            ))
            .await;
        world.later(5);
        peers[0]
            .run("INSERT INTO items VALUES (2, 'b', 'two', NULL)")
            .await;
        let sent = peers[0].push(&mut hub).await;
        let (one, other) = peers.split_at_mut(1);
        let (one, other) = (&mut one[0], &mut other[0]);
        for _ in 0..2 {
            let applied = other.replica.apply(&mut other.conn, &sent).await.unwrap();
            assert_eq!(reasons_of(&applied), [ANSWERED], "{key}");
            assert_eq!(other.lines(ITEM_ROWS).await, ["a one"], "{key}");
            assert_eq!(other.int("SELECT count(*) FROM tags").await, 0, "{key}");
        }
        world.later(5);
        other.run("UPDATE items SET note = 'n'").await;
        let edited = sent_by(other).await;
        assert_eq!(fields_of(&edited), ["note"], "{key}");
        one.apply(&edited).await;
        other.run("DROP TRIGGER tag").await;
        let applied = other.replica.apply(&mut other.conn, &[]).await.unwrap();
        assert!(applied.held.is_empty(), "{key}: {:?}", applied.held);
        for peer in [one, other] {
            assert_eq!(peer.lines(ITEM_ROWS).await, ["a one", "b two"], "{key}");
        }
    }
}

/// So does one whose trigger makes a row without an identity that its table holds but the kernel's
/// record of it does not: what the trigger put there could not be told from the user's later.
#[cfg(feature = "testing")]
#[tokio::test]
async fn a_write_whose_trigger_makes_a_row_too_long_to_keep_a_record_of_waits() {
    let world = World::new(6);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, ITEMS_AND_TAGS, items_and_tags).await;
    peers[1]
        .run(
            "CREATE TRIGGER item AFTER INSERT ON tags BEGIN
             INSERT INTO items (title) VALUES (printf('%.*c', 49900, 'x')); END",
        )
        .await;
    peers[0]
        .run("INSERT INTO tags VALUES ('a', 'red', NULL)")
        .await;
    let tag = peers[0].push(&mut hub).await;
    let other = &mut peers[1];
    other.replica = other.replica.clone().testing_a_lowered_length_limit();
    limit_length(&mut other.conn, 50_000).await;
    for _ in 0..2 {
        let applied = other.replica.apply(&mut other.conn, &tag).await.unwrap();
        assert_eq!(reasons_of(&applied), [ANSWERED]);
        assert_eq!(other.int("SELECT count(*) FROM items").await, 0);
        assert!(other.lines(TAG_ROWS).await.is_empty());
    }
    other.run("DROP TRIGGER item").await;
    let applied = other.replica.apply(&mut other.conn, &[]).await.unwrap();
    assert!(applied.held.is_empty(), "{:?}", applied.held);
    assert_eq!(other.lines(TAG_ROWS).await, ["a red -"]);
}

/// So does one whose trigger grows a row it made before past what the kernel can keep a record of,
/// or puts text in it that cannot be sent, whether the row was made in the same apply or an earlier
/// one, whether or not it then has an identity, and once the user's edit gave it a record too.
/// Nothing else waits with it.
#[cfg(feature = "testing")]
#[tokio::test]
async fn a_write_whose_trigger_grows_a_row_it_made_past_what_can_be_kept_waits_alone() {
    const GROWN: &str = "printf('%.*c', 49970, 'x')";
    let made = "INSERT INTO items (title) VALUES ('grey')";
    for (first, then) in [
        (made, format!("UPDATE items SET title = {GROWN}")),
        (
            made,
            format!("UPDATE items SET code = 'z', title = {GROWN}"),
        ),
        (
            made,
            "UPDATE items SET code = 'z', title = CAST(x'6dff' AS TEXT)".into(),
        ),
        (
            made,
            format!("INSERT INTO items (code, title) VALUES ('z', {GROWN})"),
        ),
    ] {
        for together in [false, true] {
            let context = format!("{then}, together: {together}");
            let world = World::new(6);
            let mut hub = Vec::new();
            let mut peers = peers_in(&world, 2, ITEMS_AND_TAGS, items_and_tags).await;
            for (name, does) in [("a", first), ("b", &then)] {
                peers[1]
                    .run(&format!(
                        "CREATE TRIGGER on_{name} AFTER INSERT ON tags WHEN NEW.name = '{name}'
                         BEGIN {does}; END"
                    ))
                    .await;
            }
            let (one, other) = peers.split_at_mut(1);
            let (one, other) = (&mut one[0], &mut other[0]);
            let mut batches = Vec::new();
            for name in ["a", "b", "c"] {
                one.run(&format!("INSERT INTO tags VALUES ('{name}', 'red', NULL)"))
                    .await;
                batches.push(one.push(&mut hub).await);
            }
            if together {
                batches = vec![batches.concat()];
            }
            other.replica = other.replica.clone().testing_a_lowered_length_limit();
            limit_length(&mut other.conn, 50_000).await;
            for _ in 0..2 {
                for batch in &batches {
                    let applied = other.replica.apply(&mut other.conn, batch).await;
                    let applied = applied.unwrap_or_else(|e| panic!("{context}: {e}"));
                    let held = applied.held.len();
                    assert!(held <= 1, "{context}: {:?}", applied.held);
                    if held == 1 {
                        assert_eq!(reasons_of(&applied), [ANSWERED], "{context}");
                    }
                }
                assert_eq!(other.lines(ITEM_ROWS).await, ["- grey"], "{context}");
                assert_eq!(other.lines(TAG_ROWS).await, ["a red -", "c red -"]);
                assert!(sent_by(other).await.is_empty(), "{context}");
            }
            world.later(5);
            other.run("UPDATE items SET code = 'y'").await;
            let mut sent = sent_by(other).await;
            sent.retain(|c| c.clock.wall_ms > 0 && c.field != DELETED);
            assert_eq!(fields_of(&sent), ["code"], "{context}");
            other.run("DROP TRIGGER on_b").await;
            let applied = other.replica.apply(&mut other.conn, &[]).await.unwrap();
            assert!(applied.held.is_empty(), "{context}: {:?}", applied.held);
            assert_eq!(other.int("SELECT count(*) FROM tags").await, 3);
        }
    }
}

/// An insert whose row its trigger deletes, or gives another key, is not made, however often it is
/// tried: what else the trigger does is not done.
#[tokio::test]
async fn an_insert_whose_row_an_application_trigger_takes_away_leaves_nothing() {
    for does in [
        "DELETE FROM items WHERE id = NEW.id",
        "UPDATE items SET id = NEW.id + 100 WHERE id = NEW.id",
    ] {
        let world = World::new(6);
        let mut hub = Vec::new();
        let mut peers = peers_in(&world, 2, ITEMS_AND_TAGS, items_and_tags).await;
        peers[0]
            .run("INSERT INTO tags VALUES ('a', 'red', NULL)")
            .await;
        settle(&mut peers, &mut hub).await;
        peers[1].run("CREATE TABLE log (id INTEGER)").await;
        peers[1]
            .run(&format!(
                "CREATE TRIGGER takes AFTER INSERT ON items BEGIN
                 INSERT INTO log VALUES (NEW.id);
                 UPDATE tags SET colour = 'grey'; {does}; END"
            ))
            .await;
        peers[0]
            .run("INSERT INTO items VALUES (1, 'a', 'one', NULL)")
            .await;
        let sent = peers[0].push(&mut hub).await;
        let other = &mut peers[1];
        for _ in 0..3 {
            let applied = other.replica.apply(&mut other.conn, &sent).await.unwrap();
            assert_eq!(
                reasons_of(&applied),
                [Some(HeldReason::NoRowsChanged)],
                "{does}"
            );
            assert_eq!(other.int("SELECT count(*) FROM log").await, 0, "{does}");
            assert_eq!(other.int("SELECT count(*) FROM items").await, 0, "{does}");
            assert_eq!(other.lines(TAG_ROWS).await, ["a red -"], "{does}");
        }
        other.run("DROP TRIGGER takes").await;
        let applied = other.replica.apply(&mut other.conn, &[]).await.unwrap();
        assert!(applied.held.is_empty(), "{does}: {:?}", applied.held);
        assert_eq!(other.lines(ITEM_ROWS).await, ["a one"], "{does}");
    }
}

// Two replicas that make the same record while apart, each with its own value of a field that
// reports conflicts.

/// Item `a` titled 'one' on one replica and later 'two' on another, which then learns of the
/// first's: each makes the item itself, or, where it `stood` before, edits it. The second is told
/// of the title that lost.
async fn told_of_the_title_that_lost(registry: fn() -> Registry, stood: bool) {
    let world = World::new(5);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, TITLED_ITEMS, registry).await;
    if stood {
        peers[0]
            .run("INSERT INTO items VALUES (1, 'a', 'base', NULL)")
            .await;
        settle(&mut peers, &mut hub).await;
        world.later(5);
    }
    let write = |title: &str| match stood {
        true => format!("UPDATE items SET title = '{title}'"),
        false => format!("INSERT INTO items VALUES (1, 'a', '{title}', NULL)"),
    };
    peers[0].run(&write("one")).await;
    peers[0].push(&mut hub).await;
    world.later(5);
    peers[1].run(&write("two")).await;
    let conflicts = peers[1].pull(&hub).await.conflicts;
    settle(&mut peers, &mut hub).await;
    assert_eq!(same_everywhere(&mut peers, ITEM_ROWS).await, ["a two"]);
    let told: Vec<_> = conflicts
        .into_iter()
        .map(|c| (c.field, c.local, c.remote, c.remote_won))
        .collect();
    let text = |s: &str| Value::Text(s.into());
    assert_eq!(
        told,
        [("title".to_string(), text("two"), text("one"), false)],
        "the item stood before: {stood}"
    );
}

const TITLED_ITEMS: &[&str] = &["CREATE TABLE items (id INTEGER PRIMARY KEY,
    code TEXT NOT NULL UNIQUE, title TEXT, note TEXT)"];

/// Items known by their code: by a natural key, or by an identity.
fn items_by_key() -> Registry {
    Registry::new(vec![
        Collection::natural("items", "items", &["code"])
            .field("code")
            .field_reporting_conflicts("title")
            .field("note"),
    ])
    .unwrap()
}

fn items_by_identity() -> Registry {
    Registry::new(vec![
        Collection::minted("items", "items", "id")
            .field("code")
            .field_reporting_conflicts("title")
            .field("note")
            .identity(&["code"]),
    ])
    .unwrap()
}

const BY_CODE: [fn() -> Registry; 2] = [items_by_key, items_by_identity];

#[tokio::test]
async fn a_natural_key_record_created_on_two_replicas_reports_the_text_that_lost() {
    told_of_the_title_that_lost(items_by_key, true).await;
    told_of_the_title_that_lost(items_by_key, false).await;
}

#[tokio::test]
async fn an_identity_joined_record_created_on_two_replicas_reports_the_text_that_lost() {
    told_of_the_title_that_lost(items_by_identity, true).await;
    told_of_the_title_that_lost(items_by_identity, false).await;
}

/// The local and remote value of each conflict, in order, and whether the remote one won.
fn told(applied: &Applied) -> Vec<(String, String, bool)> {
    let text = |v: &Value| match v {
        Value::Text(t) => t.clone(),
        other => format!("{other:?}"),
    };
    let field = |c: &Conflict| assert_eq!((c.field.as_str(), &c.base), ("title", &None), "{c:?}");
    applied.conflicts.iter().for_each(field);
    applied
        .conflicts
        .iter()
        .map(|c| (text(&c.local), text(&c.remote), c.remote_won))
        .collect()
}

fn lost(local: &str, remote: &str, remote_won: bool) -> Vec<(String, String, bool)> {
    vec![(local.into(), remote.into(), remote_won)]
}

/// Item `a` made on every replica of `titles`, in that order, each with its title, and sent by
/// none.
async fn made_apart(world: &World, registry: fn() -> Registry, titles: &[&str]) -> Vec<Peer> {
    let mut peers = peers_in(world, titles.len() as u64, TITLED_ITEMS, registry).await;
    for (peer, title) in peers.iter_mut().zip(titles) {
        world.later(5);
        // Other ids, so that no two rows agree by chance.
        peer.run("INSERT INTO items (code, title) VALUES ('other', NULL)")
            .await;
        peer.run("DELETE FROM items").await;
        peer.run(&format!(
            "INSERT INTO items (code, title) VALUES ('a', '{title}')"
        ))
        .await;
    }
    peers
}

/// Both replicas find both titles in their reports, whichever learns of the other's first, and
/// whether or not it collected its own before the other's came.
#[tokio::test]
async fn each_replica_that_made_a_record_is_told_of_the_others_text() {
    for registry in BY_CODE {
        for collected in [false, true] {
            for first in [0, 1] {
                let world = World::new(41);
                let mut peers = made_apart(&world, registry, &["one", "two"]).await;
                let mut sent = [Vec::new(), Vec::new()];
                peers[first].push(&mut sent[first]).await;
                if collected {
                    let c = &mut peers[1 - first];
                    c.replica.clone().collect(&mut c.conn).await.unwrap();
                }
                let applied = peers[1 - first].apply(&sent[first]).await;
                let expected = [lost("one", "two", true), lost("two", "one", false)];
                assert_eq!(told(&applied), expected[1 - first], "{collected}");
                peers[1 - first].push(&mut sent[1 - first]).await;
                let applied = peers[first].apply(&sent[1 - first]).await;
                assert_eq!(told(&applied), expected[first], "{collected}");
                // Once each, however often the changes come.
                for i in [0, 1] {
                    let applied = peers[i].apply(&sent[1 - i]).await;
                    assert_eq!(told(&applied), [], "{collected}");
                }
                let mut hub = sent.concat();
                settle(&mut peers, &mut hub).await;
                assert_eq!(same_everywhere(&mut peers, ITEM_ROWS).await, ["a two"]);
            }
        }
    }
}

/// A record made alike on two replicas lost nothing, nor one made on one of them; an edit made
/// of it elsewhere before this replica's own was seen did not lose to what it replaced.
#[tokio::test]
async fn records_made_alike_or_once_report_nothing() {
    for registry in BY_CODE {
        let world = World::new(42);
        let mut peers = made_apart(&world, registry, &["same", "same"]).await;
        for n in 0..20 {
            peers[n % 2]
                .run(&format!(
                    "INSERT INTO items (code, title) VALUES ('{n}', 't{n}')"
                ))
                .await;
        }
        // One made with no title loses to one with a title, and no text is lost.
        world.later(5);
        peers[0]
            .run("INSERT INTO items (code, title) VALUES ('b', 'text')")
            .await;
        world.later(5);
        peers[1].run("INSERT INTO items (code) VALUES ('b')").await;
        let mut hub = Vec::new();
        for _ in 0..3 {
            for peer in &mut peers {
                assert_eq!(told(&peer.sync(&mut hub).await), []);
            }
        }
        assert_eq!(same_everywhere(&mut peers, ITEM_ROWS).await.len(), 22);
    }
}

/// Of three titles given apart, each replica is told of the latest it had not seen; between them
/// the reports hold every title that lost.
#[tokio::test]
async fn three_replicas_that_make_a_record_report_every_text_that_lost() {
    for registry in BY_CODE {
        for order in [[0, 1, 2], [2, 1, 0], [1, 2, 0]] {
            let world = World::new(43);
            let mut peers = made_apart(&world, registry, &["one", "two", "three"]).await;
            let mut hub = Vec::new();
            let mut reported = std::collections::BTreeSet::new();
            for _ in 0..2 {
                for i in order {
                    for (local, remote, _) in told(&peers[i].sync(&mut hub).await) {
                        reported.extend([local, remote]);
                    }
                }
            }
            for title in ["one", "two"] {
                assert!(reported.contains(title), "{order:?}: {reported:?}");
            }
            settle(&mut peers, &mut hub).await;
            let shown = same_everywhere(&mut peers, ITEM_ROWS).await;
            assert_eq!(shown, ["a three"], "{order:?}");
        }
    }
}

/// The collect of the record made here, or the apply that brings the other's, is ended at each
/// of its statements and done again: the report comes once, from the apply that is kept.
#[tokio::test]
async fn a_text_that_lost_is_reported_once_though_the_work_is_stopped_at_any_statement() {
    for registry in BY_CODE {
        for stops_collect in [false, true] {
            let mut n = 1;
            loop {
                let world = World::new(44);
                let mut peers = made_apart(&world, registry, &["one", "two"]).await;
                let mut hub = Vec::new();
                peers[0].push(&mut hub).await;
                let b = &mut peers[1];
                let replica = b.replica.clone();
                let statements = Statements::watch(&mut b.conn).await;
                statements.stop_at(n);
                let mut reports = Vec::new();
                let whole = if stops_collect {
                    replica.collect(&mut b.conn).await.is_ok()
                } else {
                    match replica.apply(&mut b.conn, &hub).await {
                        Ok(applied) => {
                            reports.extend(told(&applied));
                            true
                        }
                        Err(_) => false,
                    }
                };
                statements.stop_at(0);
                // An edit made between the two tries is the text the report then holds.
                let edited = !whole && n % 2 == 0;
                if edited {
                    b.run("UPDATE items SET title = 'edited'").await;
                }
                reports.extend(told(&b.apply(&hub).await));
                reports.extend(told(&b.apply(&hub).await));
                let local = if edited { "edited" } else { "two" };
                assert_eq!(reports, lost(local, "one", false), "stopped at {n}");
                if whole {
                    break;
                }
                n += 1;
            }
            assert!(n > 10, "{n} statements");
        }
    }
}

/// Released, as once the log is read past what was sent, a record made here meets later edits of
/// it as any row does; and an edit made here since is told of one made elsewhere at once, over
/// what it replaced.
#[tokio::test]
async fn a_record_made_here_and_edited_later_reports_as_one_that_stood() {
    for registry in BY_CODE {
        let world = World::new(45);
        let mut peers = made_apart(&world, registry, &["one"]).await;
        peers.push(Peer::in_world(&world, 7, TITLED_ITEMS, registry()).await);
        let mut hub = Vec::new();
        peers[0].push(&mut hub).await;
        // Edited again before the release, it still replaced nothing any other replica saw.
        peers[0].run("UPDATE items SET title = 'more'").await;
        peers[0].push(&mut hub).await;
        let c = &mut peers[0];
        let through = i64::MAX;
        c.replica
            .clone()
            .release_bases(&mut c.conn, through)
            .await
            .unwrap();
        peers[1].pull(&hub).await;
        world.later(5);
        peers[1].run("UPDATE items SET title = 'theirs'").await;
        peers[1].push(&mut hub).await;
        assert_eq!(told(&peers[0].pull(&hub).await), []);
        world.later(5);
        peers[1].run("UPDATE items SET title = 'left'").await;
        peers[1].push(&mut hub).await;
        world.later(5);
        peers[0].run("UPDATE items SET title = 'right'").await;
        let conflicts = peers[0].pull(&hub).await.conflicts;
        assert_eq!(conflicts.len(), 1, "{conflicts:?}");
        let text = |s: &str| Value::Text(s.into());
        let c = &conflicts[0];
        assert_eq!(
            (&c.base, &c.local, &c.remote, c.remote_won),
            (&Some(text("theirs")), &text("right"), &text("left"), false)
        );
    }
}

/// A record removed and made again replaced the title it had: that title coming again is no edit
/// made at once, and one made elsewhere meanwhile is.
#[tokio::test]
async fn a_record_made_again_reports_only_what_came_after_the_text_it_had() {
    let world = World::new(46);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, TITLED_ITEMS, items_by_key).await;
    peers[1]
        .run("INSERT INTO items (code, title) VALUES ('a', 'old')")
        .await;
    settle(&mut peers, &mut hub).await;
    world.later(5);
    peers[0].run("DELETE FROM items").await;
    peers[0]
        .replica
        .clone()
        .collect(&mut peers[0].conn)
        .await
        .unwrap();
    world.later(5);
    peers[0]
        .run("INSERT INTO items (code, title) VALUES ('a', 'again')")
        .await;
    let titles = |applied: Applied| -> Vec<(Option<Value>, Value)> {
        let mut all = applied.conflicts;
        all.retain(|c| c.field == "title");
        all.into_iter().map(|c| (c.base, c.remote)).collect()
    };
    let old = hub.clone();
    assert_eq!(titles(peers[0].apply(&old).await), []);
    peers[1].run("UPDATE items SET title = 'edited'").await;
    peers[1].push(&mut hub).await;
    let text = |s: &str| Value::Text(s.into());
    assert_eq!(
        titles(peers[0].pull(&hub).await),
        [(Some(text("old")), text("edited"))]
    );
}

/// Fields that change together are reported as one set, unless all of it was made alike.
#[tokio::test]
async fn a_set_of_a_record_created_on_two_replicas_is_reported_whole() {
    let registry = || {
        Registry::new(vec![
            Collection::natural("items", "items", &["code"])
                .field("code")
                .field_reporting_conflicts("title")
                .field("note")
                .together(&["title", "note"]),
        ])
        .unwrap()
    };
    for (note, sets) in [("other", 1), ("same", 0)] {
        let world = World::new(47);
        let mut peers = peers_in(&world, 2, TITLED_ITEMS, registry).await;
        for (peer, note) in peers.iter_mut().zip(["same", note]) {
            world.later(5);
            peer.run(&format!(
                "INSERT INTO items (code, title, note) VALUES ('a', 'title', '{note}')"
            ))
            .await;
        }
        let mut hub = Vec::new();
        peers[0].push(&mut hub).await;
        let applied = peers[1].pull(&hub).await;
        assert_eq!(applied.conflicts, [], "{note}");
        assert_eq!(applied.set_conflicts.len(), sets, "{note}");
        for conflict in applied.set_conflicts {
            let notes = &conflict.fields[1];
            let text = |s: &str| Value::Text(s.into());
            assert_eq!(
                (&notes.local, &notes.remote),
                (&text("other"), &text("same"))
            );
        }
    }
}

/// What a build that remembered nothing of a record made here left waiting to be sent has no
/// report to give of a value that comes for the same record; two records found to be one hold
/// both values, and report them. The merge goes on as it did.
#[tokio::test]
async fn a_record_waiting_from_an_earlier_build_reports_only_where_two_records_join() {
    let reports = [Vec::new(), lost("two", "one", false)];
    for (registry, expected) in BY_CODE.into_iter().zip(reports) {
        let world = World::new(48);
        let mut peers = made_apart(&world, registry, &["one", "two"]).await;
        let mut hub = Vec::new();
        peers[0].push(&mut hub).await;
        let c = &mut peers[1];
        c.replica.clone().collect(&mut c.conn).await.unwrap();
        c.run("DELETE FROM fongo_bases").await;
        c.install().await;
        assert_eq!(told(&c.pull(&hub).await), expected);
        settle(&mut peers, &mut hub).await;
        assert_eq!(same_everywhere(&mut peers, ITEM_ROWS).await, ["a two"]);
    }
}

/// A row found at a first install is remembered until it is read back, as one made here is, for
/// each field that reports conflicts and holds a value.
#[tokio::test]
async fn rows_found_at_a_first_install_are_remembered_until_released() {
    for registry in BY_CODE {
        let mut a = Peer::bare(TITLED_ITEMS, registry()).await;
        a.run("INSERT INTO items (code, title, note) VALUES ('a', 'found', 'n'), ('b', NULL, 'n')")
            .await;
        a.install().await;
        let remembered = "SELECT count(*) FROM fongo_bases";
        assert_eq!(a.int(remembered).await, 1);
        a.push(&mut Vec::new()).await;
        let mut peers = [a];
        release(&mut peers).await;
        assert_eq!(peers[0].int(remembered).await, 0);
    }
}

/// A release forgets what was sent through it and nothing else, whatever was edited again since,
/// whether what stood before it is released or not, and through a rebuild of the file.
#[tokio::test]
async fn a_release_forgets_every_edit_sent_through_it_and_no_other() {
    let remembered = "SELECT code || ' ' || b.seq FROM items
        JOIN fongo_ids f ON f.key = json_array(code) JOIN fongo_bases b ON b.gid = f.gid
        ORDER BY 1";
    let mut a = Peer::bare(TITLED_ITEMS, items_by_key()).await;
    let rows: Vec<String> = (0..9).map(|i| format!("('{i}', 'found {i}')")).collect();
    a.run(&format!(
        "INSERT INTO items (code, title) VALUES {}",
        rows.join(", ")
    ))
    .await;
    a.upgrade_in_steps(items_by_key(), 2).await;
    let replica = a.replica.clone();
    let mut expected: std::collections::BTreeMap<String, i64> = Default::default();
    let mut through = 0;
    for round in 0..40 {
        // Rows of every age are edited again, those just edited and the oldest among them.
        for i in [round % 9, (round * 5 + 3) % 9] {
            a.run(&format!(
                "UPDATE items SET title = 'round {round}' WHERE code = '{i}'"
            ))
            .await;
            replica.collect(&mut a.conn).await.unwrap();
        }
        if round % 7 == 0 {
            a.run("VACUUM").await;
        }
        for line in a.lines(remembered).await {
            let (code, seq) = line.split_once(' ').unwrap();
            expected.insert(code.into(), seq.parse().unwrap());
        }
        // Some releases bring nothing, and some leave most of what is remembered.
        let last = a.int("SELECT max(seq) FROM fongo_bases").await;
        through += (last - through) * (round % 4) / 4;
        // As once sent and acknowledged: the base of an edit still waiting stays.
        a.run(&format!("DELETE FROM fongo_outbox WHERE seq <= {through}"))
            .await;
        replica.release_bases(&mut a.conn, through).await.unwrap();
        expected.retain(|_, seq| *seq > through);
        let left: Vec<String> = expected.iter().map(|(c, s)| format!("{c} {s}")).collect();
        let held: Vec<String> = a.lines(remembered).await;
        assert_eq!(held, left, "round {round}, through {through}");
        assert_eq!(
            a.int("SELECT count(*) FROM fongo_bases").await as usize,
            left.len()
        );
    }
    a.run("DELETE FROM fongo_outbox").await;
    replica.release_bases(&mut a.conn, i64::MAX).await.unwrap();
    assert_eq!(a.int("SELECT count(*) FROM fongo_bases").await, 0);
}

// Text that gave way unseen: of a row found at a first install, of one of two records found to be
// one later, and of a value that came while the row's own write waited.

/// A peer of `world` whose tables hold what `rows` writes, and which has yet to install.
async fn holding(world: &World, n: u64, registry: Registry, rows: &str) -> Peer {
    let mut peer = Peer::bare(&[], registry).await;
    peer.conn = world.connect(n).await;
    for sql in TITLED_ITEMS {
        peer.run(sql).await;
    }
    peer.run(rows).await;
    peer
}

/// Forgets what every peer's edits so far replaced, as each does that has read them back.
async fn release(peers: &mut [Peer]) {
    for peer in peers {
        let replica = peer.replica.clone();
        replica
            .release_bases(&mut peer.conn, i64::MAX)
            .await
            .unwrap();
    }
}

/// A row in a device's tables before its first install loses to what the library holds, and that
/// device is told of the text it held, once, whichever way it installs.
#[tokio::test]
async fn a_row_found_at_a_first_install_that_loses_to_the_library_reports_its_text() {
    for registry in BY_CODE {
        for steps in [false, true] {
            let world = World::new(61);
            let mut hub = Vec::new();
            let mut peers = made_apart(&world, registry, &["library"]).await;
            peers[0]
                .run("INSERT INTO items (code, title) VALUES ('b', 'alike'), ('c', NULL)")
                .await;
            settle(&mut peers, &mut hub).await;
            release(&mut peers).await;
            world.later(5);
            let rows = "INSERT INTO items (code, title, note)
                VALUES ('b', 'alike', 'mine'), ('a', 'found', 'mine'), ('d', 'only', NULL)";
            let mut joins = holding(&world, 7, registry(), rows).await;
            match steps {
                true => joins.upgrade_in_steps(registry(), 1).await,
                false => joins.install().await,
            }
            assert_eq!(
                told(&joins.pull(&hub).await),
                lost("found", "library", true),
                "in steps: {steps}"
            );
            assert_eq!(told(&joins.apply(&hub).await), []);
            joins.push(&mut hub).await;
            assert_eq!(told(&peers[0].pull(&hub).await), []);
            peers.push(joins);
            settle(&mut peers, &mut hub).await;
            assert_eq!(
                same_everywhere(&mut peers, ITEM_ROWS).await,
                ["a library", "b alike", "c -", "d only"]
            );
        }
    }
}

const BOOKS: &[&str] =
    &["CREATE TABLE books (id INTEGER PRIMARY KEY, isbn TEXT, title TEXT, note TEXT)"];

fn books_by_isbn() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("isbn")
            .field_reporting_conflicts("title")
            .field("note")
            .identity(&["isbn"]),
    ])
    .unwrap()
}

/// Two books every replica holds, one without its ISBN, are one once it is typed: each replica
/// that wrote one of the titles is told of both, once, wherever the ISBN was typed and whichever
/// title was the later.
#[tokio::test]
async fn two_records_found_to_be_one_later_report_the_text_that_lost() {
    for typed_by in [0, 1, 2] {
        for later in [0, 1] {
            let world = World::new(62);
            let mut hub = Vec::new();
            let mut peers = peers_in(&world, 3, BOOKS, books_by_isbn).await;
            for i in [1 - later, later] {
                world.later(5);
                let (isbn, title) = [("'1'", "one"), ("NULL", "two")][i];
                peers[i]
                    .run(&format!(
                        "INSERT INTO books (isbn, title) VALUES ({isbn}, '{title}')"
                    ))
                    .await;
            }
            settle(&mut peers, &mut hub).await;
            release(&mut peers).await;
            world.later(5);
            peers[typed_by]
                .run("UPDATE books SET isbn = '1' WHERE isbn IS NULL")
                .await;
            let mut reports = [Vec::new(), Vec::new(), Vec::new()];
            for _ in 0..3 {
                for (peer, reports) in peers.iter_mut().zip(&mut reports) {
                    reports.extend(told(&peer.sync(&mut hub).await));
                }
            }
            for (peer, reports) in peers.iter_mut().zip(&mut reports) {
                reports.extend(told(&peer.apply(&hub).await));
            }
            let expected = [
                lost("one", "two", later == 1),
                lost("two", "one", later == 0),
                Vec::new(),
            ];
            assert_eq!(reports, expected, "typed by {typed_by}, later {later}");
            settle(&mut peers, &mut hub).await;
            let shown = same_everywhere(&mut peers, "SELECT title FROM books").await;
            assert_eq!(shown, [["one", "two"][later]]);
        }
    }
}

/// A title too long to send keeps its row from being sent while another's comes for the same
/// item. Shortened, it takes that one's place, which nobody here has seen: it is reported.
#[tokio::test]
async fn a_value_that_came_while_a_row_was_too_large_is_reported_when_the_row_is_sent() {
    for registry in BY_CODE {
        for collected in [false, true] {
            let world = World::new(63);
            let mut hub = Vec::new();
            let mut peers = peers_in(&world, 2, TITLED_ITEMS, registry).await;
            peers[0]
                .run("INSERT INTO items (code, title) VALUES ('a', 'theirs')")
                .await;
            peers[0].push(&mut hub).await;
            world.later(5);
            let b = &mut peers[1];
            b.replica = b.replica.clone().with_max_envelope(Some(400));
            b.run("INSERT INTO items (code, title) VALUES ('a', printf('%500d', 1))")
                .await;
            let applied = b.pull(&hub).await;
            assert_eq!(applied.too_large.len(), 1);
            assert_eq!(told(&applied), []);
            world.later(5);
            b.run("UPDATE items SET title = 'short'").await;
            if collected {
                b.push(&mut hub).await;
            }
            let mut reports = told(&b.apply(&[]).await);
            reports.extend(told(&b.apply(&hub).await));
            assert_eq!(reports, lost("short", "theirs", false), "{collected}");
            settle(&mut peers, &mut hub).await;
            assert_eq!(same_everywhere(&mut peers, ITEM_ROWS).await, ["a short"]);
        }
    }
}

/// The same of an edit too large to send to an item both hold.
#[tokio::test]
async fn a_value_that_came_while_an_edit_was_too_large_is_reported_when_the_edit_is_sent() {
    for registry in BY_CODE {
        let world = World::new(64);
        let mut hub = Vec::new();
        let mut peers = peers_in(&world, 2, TITLED_ITEMS, registry).await;
        peers[0]
            .run("INSERT INTO items (code, title) VALUES ('a', 'base')")
            .await;
        settle(&mut peers, &mut hub).await;
        release(&mut peers).await;
        world.later(5);
        peers[0].run("UPDATE items SET title = 'theirs'").await;
        peers[0].push(&mut hub).await;
        world.later(5);
        let b = &mut peers[1];
        b.replica = b.replica.clone().with_max_envelope(Some(400));
        b.run("UPDATE items SET title = printf('%500d', 1)").await;
        assert_eq!(b.pull(&hub).await.conflicts, []);
        world.later(5);
        b.run("UPDATE items SET title = 'short'").await;
        b.push(&mut hub).await;
        let mut reports = b.apply(&[]).await.conflicts;
        reports.extend(b.apply(&hub).await.conflicts);
        let reports: Vec<_> = reports
            .into_iter()
            .map(|c| (c.base, c.local, c.remote, c.remote_won))
            .collect();
        let text = |s: &str| Value::Text(s.into());
        assert_eq!(
            reports,
            [(Some(text("base")), text("short"), text("theirs"), false)]
        );
        settle(&mut peers, &mut hub).await;
        assert_eq!(same_everywhere(&mut peers, ITEM_ROWS).await, ["a short"]);
    }
}

/// Nothing is reported where no text was lost: the two records held the same title, or one held
/// none, or the row too large took the title that came.
#[tokio::test]
async fn records_joined_or_sent_late_report_no_text_that_was_not_lost() {
    for (one, two) in [("'same'", "'same'"), ("NULL", "'two'"), ("'one'", "NULL")] {
        let world = World::new(65);
        let mut hub = Vec::new();
        let mut peers = peers_in(&world, 2, BOOKS, books_by_isbn).await;
        for (peer, (isbn, title)) in peers.iter_mut().zip([("'1'", one), ("NULL", two)]) {
            world.later(5);
            peer.run(&format!(
                "INSERT INTO books (isbn, title) VALUES ({isbn}, {title})"
            ))
            .await;
        }
        settle(&mut peers, &mut hub).await;
        release(&mut peers).await;
        world.later(5);
        peers[0].run("UPDATE books SET isbn = '1'").await;
        for _ in 0..2 {
            for peer in &mut peers {
                assert_eq!(told(&peer.sync(&mut hub).await), [], "{one} {two}");
            }
        }
        same_everywhere(&mut peers, "SELECT coalesce(title, '-') FROM books").await;
    }
    for registry in BY_CODE {
        let world = World::new(66);
        let mut hub = Vec::new();
        let mut peers = peers_in(&world, 2, TITLED_ITEMS, registry).await;
        peers[0]
            .run("INSERT INTO items (code, title) VALUES ('a', 'theirs')")
            .await;
        peers[0].push(&mut hub).await;
        let b = &mut peers[1];
        b.replica = b.replica.clone().with_max_envelope(Some(400));
        b.run("INSERT INTO items (code, title) VALUES ('a', printf('%500d', 1))")
            .await;
        b.pull(&hub).await;
        world.later(5);
        b.run("UPDATE items SET title = 'theirs'").await;
        assert_eq!(told(&b.sync(&mut hub).await), []);
        settle(&mut peers, &mut hub).await;
        assert_eq!(same_everywhere(&mut peers, ITEM_ROWS).await, ["a theirs"]);
    }
}

/// What a collect found is kept whole until an apply reports it: a release forgets none of it,
/// and an apply that fails leaves it.
#[tokio::test]
async fn a_text_that_gave_way_in_a_collect_waits_for_an_apply_to_report_it() {
    let world = World::new(67);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, BOOKS, books_by_isbn).await;
    for (peer, values) in peers.iter_mut().zip(["'1', 'one'", "NULL, 'two'"]) {
        world.later(5);
        peer.run(&format!(
            "INSERT INTO books (isbn, title) VALUES ({values})"
        ))
        .await;
    }
    settle(&mut peers, &mut hub).await;
    let b = &mut peers[1];
    b.run("UPDATE books SET isbn = '1'").await;
    b.push(&mut hub).await;
    release(&mut peers).await;
    let b = &mut peers[1];
    b.install().await;
    let replica = b.replica.clone();
    let statements = Statements::watch(&mut b.conn).await;
    let mut n = 1;
    loop {
        statements.stop_at(n);
        let tried = replica.apply(&mut b.conn, &[]).await;
        statements.stop_at(0);
        match tried {
            Ok(applied) => {
                assert_eq!(told(&applied), lost("two", "one", false));
                break;
            }
            Err(_) => n += 1,
        }
    }
    assert!(n > 5, "{n} statements");
    assert_eq!(told(&b.apply(&[]).await), []);
    assert_eq!(b.int("SELECT count(*) FROM fongo_bases").await, 0);
}

/// Whether anything is kept for an apply, a text to report or a value too long to store, is asked
/// of the settings it reads as it begins: where nothing is, an apply runs no statement for it.
#[tokio::test]
async fn an_apply_runs_no_statement_to_ask_whether_anything_is_kept_for_it() {
    let world = World::new(77);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, TITLED_ITEMS, items_by_key).await;
    peers[0]
        .run("INSERT INTO items (code, note) VALUES ('a', 'n'), ('b', 'n')")
        .await;
    peers[0].push(&mut hub).await;
    let b = &mut peers[1];
    let replica = b.replica.clone();
    let statements = Statements::watch(&mut b.conn).await;
    for changes in [&hub[..], &[]] {
        statements.reset();
        replica.apply(&mut b.conn, changes).await.unwrap();
        let asked = [
            "SELECT value FROM main.fongo_meta",
            "SELECT min(collection) FROM main.fongo_bases",
        ];
        let asked = asked.map(|text| statements.started(text));
        assert_eq!(asked, [0, 0], "{} changes", changes.len());
    }
}

/// So is whether a value too long to store is kept beside the rows a collect sends, which asks
/// for one setting once it writes: the longest envelope recorded.
#[tokio::test]
async fn a_collect_runs_no_statement_to_ask_whether_a_value_is_kept_beside_its_rows() {
    let world = World::new(78);
    let mut a = Peer::in_world(&world, 0, TITLED_ITEMS, items_by_key()).await;
    a.run("INSERT INTO items (code, note) VALUES ('a', 'n'), ('b', 'n')")
        .await;
    let replica = a.replica.clone();
    let statements = Statements::watch(&mut a.conn).await;
    statements.reset();
    assert!(replica.collect(&mut a.conn).await.unwrap() > 0);
    assert_eq!(statements.started("SELECT value FROM main.fongo_meta"), 1);
}

/// Every operation that may find a text that gave way is ended at each of its statements and done
/// again, an edit made between the two tries or not: the text is reported once.
#[tokio::test]
async fn a_text_that_gave_way_is_reported_once_though_the_work_is_stopped_at_any_statement() {
    // A found row's install, the collect that finds two records one, and that of a row shortened;
    // or, with `apply`, the apply that does the same work first.
    for work in ["found", "joined", "shortened"] {
        for apply in [false, true] {
            let mut n = 1;
            loop {
                let world = World::new(68);
                let mut hub = Vec::new();
                let titles = |title: &str| {
                    format!("INSERT INTO items (code, title) VALUES ('a', '{title}')")
                };
                let registry = match work {
                    "joined" => books_by_isbn,
                    _ => items_by_key,
                };
                let schema = if work == "joined" {
                    BOOKS
                } else {
                    TITLED_ITEMS
                };
                let mut peers = peers_in(&world, 1, schema, registry).await;
                match work {
                    "joined" => {
                        peers[0]
                            .run("INSERT INTO books (isbn, title) VALUES ('1', 'theirs')")
                            .await
                    }
                    _ => peers[0].run(&titles("theirs")).await,
                }
                peers[0].push(&mut hub).await;
                world.later(5);
                let mut b = match work {
                    "found" => holding(&world, 7, registry(), &titles("mine")).await,
                    _ => Peer::in_world(&world, 7, schema, registry()).await,
                };
                match work {
                    "found" if apply => b.install().await,
                    "found" => {}
                    "joined" => {
                        b.pull(&hub).await;
                        b.run("INSERT INTO books (title) VALUES ('mine')").await;
                        b.push(&mut hub).await;
                        b.run("UPDATE books SET isbn = '1'").await;
                    }
                    _ => {
                        b.replica = b.replica.clone().with_max_envelope(Some(400));
                        b.run(&titles(&"x".repeat(500))).await;
                        b.pull(&hub).await;
                        world.later(5);
                        b.run("UPDATE items SET title = 'mine'").await;
                    }
                }
                let replica = b.replica.clone();
                let statements = Statements::watch(&mut b.conn).await;
                statements.stop_at(n);
                let mut reports = Vec::new();
                let whole = match (apply, work) {
                    (true, _) => match replica.apply(&mut b.conn, &hub).await {
                        Ok(applied) => {
                            reports.extend(told(&applied));
                            true
                        }
                        Err(_) => false,
                    },
                    (false, "found") => replica.install(&mut b.conn).await.is_ok(),
                    (false, _) => replica.collect(&mut b.conn).await.is_ok(),
                };
                statements.stop_at(0);
                let edited = !whole && n % 2 == 0 && work != "found";
                world.later(5);
                if edited {
                    let table = if work == "joined" { "books" } else { "items" };
                    b.run(&format!(
                        "UPDATE {table} SET title = 'edited' WHERE title = 'mine'"
                    ))
                    .await;
                }
                if work == "found" && !apply {
                    replica.install(&mut b.conn).await.unwrap();
                }
                for _ in 0..2 {
                    let applied = replica.apply(&mut b.conn, &hub).await.unwrap();
                    reports.extend(told(&applied));
                }
                let local = if edited { "edited" } else { "mine" };
                let expected = lost(local, "theirs", work == "found");
                assert_eq!(reports, expected, "{work}, in an apply: {apply}, at {n}");
                if whole {
                    break;
                }
                n += 1;
            }
            assert!(n > 10, "{n} statements");
        }
    }
}

/// Where the library's title was itself found at a first install, the row found here may take its
/// place: the device it was found on is told of the title that lost.
#[tokio::test]
async fn a_found_row_that_wins_reports_the_librarys_text() {
    for registry in BY_CODE {
        let world = World::new(69);
        let mut hub = Vec::new();
        let row = "INSERT INTO items (code, title) VALUES ('a', 'library')";
        let mut a = holding(&world, 0, registry(), row).await;
        a.install().await;
        a.push(&mut hub).await;
        // Found after another row, it is the later of the two oldest writes.
        let rows = "INSERT INTO items (code, title) VALUES ('0', NULL), ('a', 'found')";
        let mut b = holding(&world, 1, registry(), rows).await;
        b.install().await;
        let mut peers = [a, b];
        release(&mut peers[..1]).await;
        assert_eq!(
            told(&peers[1].pull(&hub).await),
            lost("found", "library", false)
        );
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, ITEM_ROWS).await,
            ["0 -", "a found"]
        );
    }
}

/// Rows of a natural key that names a parent become one where their parents do.
#[tokio::test]
async fn rows_that_are_one_since_their_parents_are_report_the_text_that_lost() {
    let schema = &[
        BOOKS[0],
        "CREATE TABLE pages (book_id INTEGER NOT NULL REFERENCES books (id), n INTEGER NOT NULL,
            title TEXT, PRIMARY KEY (book_id, n))",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field("isbn")
                .identity(&["isbn"]),
            Collection::natural("pages", "pages", &["book_id", "n"])
                .owner("book_id", "books")
                .field("n")
                .field_reporting_conflicts("title"),
        ])
        .unwrap()
    };
    for typed_by in [0, 1] {
        let world = World::new(70);
        let mut hub = Vec::new();
        let mut peers = peers_in(&world, 2, schema, registry).await;
        for (peer, (isbn, title)) in peers.iter_mut().zip([("'1'", "one"), ("NULL", "two")]) {
            world.later(5);
            peer.run(&format!("INSERT INTO books (isbn) VALUES ({isbn})"))
                .await;
            peer.run(&format!("INSERT INTO pages VALUES (1, 1, '{title}')"))
                .await;
        }
        settle(&mut peers, &mut hub).await;
        release(&mut peers).await;
        world.later(5);
        peers[typed_by].run("UPDATE books SET isbn = '1'").await;
        let mut reports = [Vec::new(), Vec::new()];
        for _ in 0..3 {
            for (peer, reports) in peers.iter_mut().zip(&mut reports) {
                reports.extend(told(&peer.sync(&mut hub).await));
            }
        }
        let expected = [lost("one", "two", true), lost("two", "one", false)];
        assert_eq!(reports, expected, "typed by {typed_by}");
        let shown = same_everywhere(&mut peers, "SELECT title FROM pages").await;
        assert_eq!(shown, ["two"]);
    }
}

/// A collection, or a field, declared once the application's tables hold it: what the library
/// brought before then, or another device held too, takes the place of what is found, which is
/// reported.
#[tokio::test]
async fn what_is_found_of_a_collection_or_field_declared_later_is_reported_where_it_loses() {
    let nothing = || {
        let other = Collection::minted("others", "others", "id").field("name");
        Registry::new(vec![other]).unwrap()
    };
    let whole = || {
        Registry::new(vec![
            Collection::minted("others", "others", "id").field("name"),
            Collection::natural("items", "items", &["code"])
                .field("code")
                .field_reporting_conflicts("title")
                .field("note"),
        ])
        .unwrap()
    };
    let untitled = || {
        let items = Collection::natural("items", "items", &["code"]).field("code");
        Registry::new(vec![items.field("note")]).unwrap()
    };
    for steps in [false, true] {
        let world = World::new(71);
        let mut hub = Vec::new();
        let others = "CREATE TABLE others (id INTEGER PRIMARY KEY, name TEXT)";
        let schema = [TITLED_ITEMS[0], others];
        let mut a = Peer::in_world(&world, 0, &schema, whole()).await;
        a.run("INSERT INTO items (code, title) VALUES ('a', 'library')")
            .await;
        a.push(&mut hub).await;
        let mut b = Peer::in_world(&world, 1, &schema, nothing()).await;
        b.run("INSERT INTO items (code, title) VALUES ('a', 'found')")
            .await;
        b.checking = false;
        b.pull(&hub).await;
        match steps {
            true => b.upgrade_in_steps(whole(), 1).await,
            false => b.upgrade(whole()).await,
        }
        let mut reports = told(&b.apply(&[]).await);
        reports.extend(told(&b.apply(&hub).await));
        assert_eq!(reports, lost("found", "library", true), "in steps: {steps}");
        assert_eq!(b.lines(ITEM_ROWS).await, ["a library"]);

        let world = World::new(72);
        let mut hub = Vec::new();
        let mut peers = peers_in(&world, 2, TITLED_ITEMS, untitled).await;
        peers[0].run("INSERT INTO items (code) VALUES ('a')").await;
        settle(&mut peers, &mut hub).await;
        let mut reported = std::collections::BTreeSet::new();
        for (peer, title) in peers.iter_mut().zip(["one", "two"]) {
            peer.run(&format!("UPDATE items SET title = '{title}'"))
                .await;
            match steps {
                true => peer.upgrade_in_steps(items_by_key(), 1).await,
                false => peer.upgrade(items_by_key()).await,
            }
        }
        for _ in 0..2 {
            for peer in &mut peers {
                for (local, remote, _) in told(&peer.sync(&mut hub).await) {
                    reported.extend([local, remote]);
                }
            }
        }
        same_everywhere(&mut peers, ITEM_ROWS).await;
        assert_eq!(
            Vec::from_iter(reported),
            ["one", "two"],
            "in steps: {steps}"
        );
    }
}

/// Two replicas holding item `a` with a note, the second with a title found in its table, and a
/// link too long to send if `large`, before it declared either, or the title in a set with the
/// note if `together`; and the changes by which the first, which declared them, gave the item
/// another title, which end what was sent. If `early`, the second had taken those before it
/// declared the fields.
async fn found_later(
    together: bool,
    large: bool,
    early: bool,
) -> (Vec<Peer>, Vec<Change>, Vec<Change>) {
    found_beside(together, large, early, false, None).await
}

/// [`found_later`], the first having written the title in no set if `alone`, so that the second is
/// to record the set whole itself, and the second having given the item the note `edited`, if any, uncollected when it
/// declared the fields.
async fn found_beside(
    together: bool,
    large: bool,
    early: bool,
    alone: bool,
    edited: Option<&str>,
) -> (Vec<Peer>, Vec<Change>, Vec<Change>) {
    let schema = &[
        "CREATE TABLE items (code TEXT NOT NULL PRIMARY KEY, title TEXT, note TEXT,
        link TEXT)",
    ];
    fn items() -> Collection {
        Collection::natural("items", "items", &["code"]).field("code")
    }
    let narrow = || Registry::new(vec![items().field("note")]).unwrap();
    let world = World::new(76);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, schema, narrow).await;
    peers[0]
        .run("INSERT INTO items (code, note) VALUES ('a', 'n')")
        .await;
    settle(&mut peers, &mut hub).await;
    release(&mut peers).await;
    world.later(5);
    let drawn = |together: bool| {
        let wide = items().field_reporting_conflicts("title").field("note");
        let wide = wide.field("link");
        Registry::new(vec![match together {
            true => wide.together(&["title", "note"]),
            false => wide,
        }])
        .unwrap()
    };
    let wide = || drawn(together);
    let from = hub.len();
    peers[0].upgrade(drawn(together && !alone)).await;
    peers[0].run("UPDATE items SET title = 'library'").await;
    peers[0].push(&mut hub).await;
    if alone {
        peers[0].upgrade(wide()).await;
    }
    let brought = hub[from..].to_vec();
    let b = &mut peers[1];
    b.checking = false;
    b.run("UPDATE items SET title = 'found'").await;
    if large {
        b.run("UPDATE items SET link = printf('%500d', 1)").await;
    }
    if early {
        b.apply(&brought).await;
    }
    world.later(5);
    if let Some(note) = edited {
        b.run(&format!("UPDATE items SET note = '{note}'")).await;
        world.later(5);
    }
    b.replica = Replica::new(wide()).with_max_envelope(Some(400));
    let installed = b.replica.install_reported(&mut b.conn).await.unwrap();
    assert_eq!(installed.too_large.len(), usize::from(large));
    world.later(5);
    (peers, hub, brought)
}

const FOUND_LATER: &str = "SELECT code || ' ' || title || ' ' || note || ' ' ||
    COALESCE(link, '-') FROM items";

/// A value found in a field declared since is reported where it loses,
/// though its row waited to be sent, another field declared with it holding too much, or though
/// its field joins a set written before, whether the library's came before it was sent or after.
#[tokio::test]
async fn a_found_value_sent_late_or_in_a_set_is_reported_where_it_loses() {
    for (together, large, when) in [
        (false, true, "waiting"),
        (false, true, "after"),
        (true, true, "early"),
        (true, true, "waiting"),
        (true, true, "after"),
        (true, false, "early"),
        (true, false, "after"),
        (false, true, "early"),
    ] {
        let case = format!("in a set: {together}, too large: {large}, {when}");
        let (mut peers, mut hub, brought) = found_later(together, large, when == "early").await;
        let b = &mut peers[1];
        let mut reports = Vec::new();
        if when == "waiting" {
            reports.extend(told(&b.apply(&brought).await));
            assert_eq!(b.lines(FOUND_LATER).await[0][..7], *"a found", "{case}");
        }
        b.run("UPDATE items SET link = 'l'").await;
        b.push(&mut hub).await;
        for _ in 0..2 {
            reports.extend(told(&b.apply(&brought).await));
        }
        assert_eq!(reports, lost("found", "library", true), "{case}");
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, FOUND_LATER).await,
            ["a library n l"],
            "{case}"
        );
    }
}

/// Where the user edits its set while the row waits, or had before the upgrade, the found text goes
/// with the edit in place of the library's: that one is reported, and the found one is not.
#[tokio::test]
async fn a_found_value_sent_with_an_edit_of_its_set_reports_the_librarys_text_alone() {
    for (before, between) in [(false, false), (false, true), (true, false), (true, true)] {
        let case = format!("edited before the upgrade: {before}, an apply between: {between}");
        let edited = before.then_some("edited");
        let (mut peers, mut hub, brought) = found_beside(true, !before, true, true, edited).await;
        let b = &mut peers[1];
        let mut reports = Vec::new();
        if between {
            reports.extend(told(&b.apply(&[]).await));
        }
        assert_eq!(b.lines(FOUND_LATER).await[0][..7], *"a found", "{case}");
        if !before {
            b.run("UPDATE items SET note = 'edited'").await;
        }
        b.run("UPDATE items SET link = 'l'").await;
        b.push(&mut hub).await;
        for _ in 0..2 {
            reports.extend(told(&b.apply(&brought).await));
        }
        assert_eq!(reports, lost("found", "library", false), "{case}");
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, FOUND_LATER).await,
            ["a found edited l"],
            "{case}"
        );
    }
}

/// Where nobody edits the set, the library's text takes the place of the found one once the row is
/// sent, or a later one of the library's does: the found text is reported then, once.
#[tokio::test]
async fn a_found_value_whose_set_is_sent_as_the_library_wrote_it_is_reported_once() {
    for (later, between) in [(false, false), (false, true), (true, true)] {
        let (mut peers, mut hub, brought) = found_beside(true, true, true, true, None).await;
        let mut remote = "library";
        if later {
            peers[0].run("UPDATE items SET title = 'later'").await;
            remote = "later";
        }
        peers[0].push(&mut hub).await;
        let b = &mut peers[1];
        let mut reports = Vec::new();
        if between {
            let come = if later { &hub[..] } else { &brought[..] };
            reports.extend(told(&b.apply(come).await));
            assert_eq!(reports, [], "{later}");
            assert_eq!(b.lines(FOUND_LATER).await[0][..7], *"a found");
        }
        b.run("UPDATE items SET link = 'l'").await;
        b.push(&mut hub).await;
        for _ in 0..2 {
            reports.extend(told(&b.apply(&brought).await));
        }
        assert_eq!(reports, lost("found", remote, true), "{later}, {between}");
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, FOUND_LATER).await,
            [format!("a {remote} n l")]
        );
    }
}

/// What a waiting set takes from the library is no text of this device: one the library writes over
/// meanwhile is not reported here.
#[tokio::test]
async fn a_received_value_in_a_set_that_waits_is_not_reported_when_the_library_changes_it() {
    let schema = &[
        "CREATE TABLE items (code TEXT NOT NULL PRIMARY KEY, title TEXT, note TEXT,
        link TEXT)",
    ];
    fn items() -> Collection {
        Collection::natural("items", "items", &["code"]).field("code")
    }
    let narrow = || {
        let narrow = items().field_reporting_conflicts("note");
        Registry::new(vec![narrow]).unwrap()
    };
    let wide = || {
        let wide = items().field_reporting_conflicts("title");
        let wide = wide.field_reporting_conflicts("note").field("link");
        Registry::new(vec![wide.together(&["title", "note"])]).unwrap()
    };
    let world = World::new(77);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, schema, narrow).await;
    peers[0]
        .run("INSERT INTO items (code, note) VALUES ('a', 'n')")
        .await;
    settle(&mut peers, &mut hub).await;
    release(&mut peers).await;
    world.later(5);
    let b = &mut peers[1];
    b.checking = false;
    b.run("UPDATE items SET title = 'found', link = printf('%500d', 1)")
        .await;
    b.replica = Replica::new(wide()).with_max_envelope(Some(400));
    let installed = b.replica.install_reported(&mut b.conn).await.unwrap();
    assert_eq!(installed.too_large.len(), 1);
    world.later(5);
    peers[0].run("UPDATE items SET note = 'n2'").await;
    peers[0].push(&mut hub).await;
    let b = &mut peers[1];
    let mut reports = b.apply(&hub).await.conflicts;
    b.run("UPDATE items SET link = 'l'").await;
    b.push(&mut hub).await;
    reports.extend(b.apply(&hub).await.conflicts);
    let notes: Vec<_> = reports.iter().filter(|c| c.field == "note").collect();
    assert_eq!(notes, Vec::<&Conflict>::new(), "{reports:?}");
}

/// So it is where the library's user had cleared the field, whose text here goes with it.
#[tokio::test]
async fn a_found_value_that_loses_to_a_cleared_one_is_reported() {
    for (together, when) in [(false, "waiting"), (false, "after"), (true, "waiting")] {
        let (mut peers, mut hub, _) = found_later(together, true, false).await;
        let from = hub.len();
        peers[0].run("UPDATE items SET title = NULL").await;
        peers[0].push(&mut hub).await;
        let cleared = hub[from..].to_vec();
        let b = &mut peers[1];
        let mut reports = Vec::new();
        if when == "waiting" {
            reports.extend(told(&b.apply(&cleared).await));
        }
        b.run("UPDATE items SET link = 'l'").await;
        b.push(&mut hub).await;
        let rest = if when == "after" { &cleared[..] } else { &[] };
        for _ in 0..2 {
            reports.extend(told(&b.apply(rest).await));
        }
        assert_eq!(reports, lost("found", "Null", true), "{together}, {when}");
        settle(&mut peers, &mut hub).await;
        let rows = "SELECT coalesce(title, '-') || ' ' || link FROM items";
        assert_eq!(same_everywhere(&mut peers, rows).await, ["- l"]);
    }
}

/// The collect that sends such a row is ended at each of its statements and done again, an edit
/// made between the two tries or not.
#[tokio::test]
async fn a_found_value_sent_late_is_reported_once_though_the_collect_is_stopped_at_any_statement() {
    for waiting in [false, true] {
        let mut n = 1;
        loop {
            let (mut peers, mut hub, brought) = found_later(false, true, false).await;
            let b = &mut peers[1];
            let mut reports = Vec::new();
            if waiting {
                reports.extend(told(&b.apply(&brought).await));
            }
            b.run("UPDATE items SET link = 'l'").await;
            let replica = b.replica.clone();
            let statements = Statements::watch(&mut b.conn).await;
            statements.stop_at(n);
            let whole = replica.collect(&mut b.conn).await.is_ok();
            statements.stop_at(0);
            let edited = !whole && n % 2 == 0;
            if edited {
                b.run("UPDATE items SET note = 'edited'").await;
            }
            b.push(&mut hub).await;
            for _ in 0..2 {
                reports.extend(told(&b.apply(&brought).await));
            }
            let case = format!("came while it waited: {waiting}, at {n}");
            assert_eq!(reports, lost("found", "library", true), "{case}");
            settle(&mut peers, &mut hub).await;
            let note = if edited { "edited" } else { "n" };
            assert_eq!(
                same_everywhere(&mut peers, FOUND_LATER).await,
                [format!("a library {note} l")],
                "{case}"
            );
            if whole {
                break;
            }
            n += 1;
        }
        assert!(n > 10, "{n} statements");
    }
}

/// Two records its user declares one report the title not shown, on each device that wrote one.
#[tokio::test]
async fn two_records_declared_one_report_the_text_that_lost() {
    let world = World::new(73);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, BOOKS, books_by_isbn).await;
    for (peer, title) in peers.iter_mut().zip(["one", "two"]) {
        world.later(5);
        peer.run(&format!("INSERT INTO books (title) VALUES ('{title}')"))
            .await;
    }
    settle(&mut peers, &mut hub).await;
    release(&mut peers).await;
    world.later(5);
    peers[0].declare("books", 1, 2).await.unwrap();
    peers[0].push(&mut hub).await;
    assert_eq!(told(&peers[1].pull(&hub).await), lost("two", "one", false));
    assert_eq!(told(&peers[0].pull(&hub).await), lost("one", "two", true));
    settle(&mut peers, &mut hub).await;
    same_everywhere(&mut peers, "SELECT title FROM books").await;
}

/// An edit over a value this replica put in the row itself, while suspended, in place of one from
/// elsewhere the row showed, is an edit over what the user had seen.
#[tokio::test]
async fn an_edit_over_this_replicas_own_baseline_reports_nothing() {
    for registry in BY_CODE {
        let world = World::new(74);
        let mut hub = Vec::new();
        let mut peers = peers_in(&world, 2, TITLED_ITEMS, registry).await;
        peers[0]
            .run("INSERT INTO items (code, title) VALUES ('a', 'theirs')")
            .await;
        settle(&mut peers, &mut hub).await;
        let b = &mut peers[1];
        b.suspend().await;
        b.run("UPDATE items SET title = 'baseline'").await;
        b.resume(Resume::Baseline).await;
        world.later(5);
        b.run("UPDATE items SET title = 'mine'").await;
        assert_eq!(b.sync(&mut hub).await.conflicts, []);
        settle(&mut peers, &mut hub).await;
        assert_eq!(same_everywhere(&mut peers, ITEM_ROWS).await, ["a mine"]);
    }
}

// A field a replica's registry lacks, declared later.

#[tokio::test]
async fn a_field_unknown_when_its_changes_arrived_is_merged_by_its_later_strategy() {
    let schema = &["CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, pages INTEGER)"];
    let wide = || {
        Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field("title")
                .field_with("pages", Strategy::Max),
        ])
        .unwrap()
    };
    let narrow = || {
        Registry::new(vec![
            Collection::minted("books", "books", "id").field("title"),
        ])
        .unwrap()
    };
    let world = World::new(7);
    let mut hub = Vec::new();
    let mut a = Peer::in_world(&world, 0, schema, wide()).await;
    let mut b = Peer::in_world(&world, 1, schema, narrow()).await;
    world.hold(true);
    a.run("INSERT INTO books (id, title, pages) VALUES (1, 'T', 500)")
        .await;
    a.push(&mut hub).await;
    a.run("UPDATE books SET pages = 700").await;
    a.push(&mut hub).await;
    world.hold(false);
    world.later(5);
    a.run("UPDATE books SET pages = 300").await;
    a.push(&mut hub).await;
    b.pull(&hub).await;
    // A replica that knows neither the collection nor the field first learns only the
    // collection. Deliver the same writes out of order, twice, across another install.
    let mut c = Peer::in_world(&world, 2, schema, Registry::new(vec![]).unwrap()).await;
    let reversed: Vec<_> = hub.iter().rev().cloned().collect();
    c.apply(&reversed).await;
    c.upgrade(narrow()).await;
    c.apply(&reversed).await;
    for peer in [&mut b, &mut c] {
        peer.install().await;
        assert_eq!(peer.int("SELECT count(*) FROM fongo_foreign").await, 1);
    }
    // A resend needs both winners, and nothing else for this field.
    b.replica.resend(&mut b.conn).await.unwrap();
    let outbox = b.replica.outbox(&mut b.conn, u32::MAX).await.unwrap();
    b.replica
        .acknowledge(&mut b.conn, outbox.through, &outbox.changes)
        .await
        .unwrap();
    let resent = outbox.changes;
    let mut pages: Vec<_> = resent.iter().filter(|c| c.field == "pages").collect();
    pages.sort_by_key(|c| c.clock);
    let original: Vec<_> = hub.iter().filter(|c| c.field == "pages").collect();
    assert_eq!(pages, original[1..]);
    let mut d = Peer::in_world(&world, 3, schema, wide()).await;
    d.apply(&resent).await;
    assert_eq!(d.int("SELECT pages FROM books").await, 700);
    // The same facts with an ordinary field must still take the latest write.
    let mut e = Peer::in_world(&world, 4, schema, narrow()).await;
    e.apply(&resent).await;
    e.upgrade(
        Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field("title")
                .field("pages"),
        ])
        .unwrap(),
    )
    .await;
    assert_eq!(e.int("SELECT pages FROM books").await, 300);
    assert_eq!(e.int("SELECT count(*) FROM fongo_foreign").await, 0);
    b.upgrade(wide()).await;
    c.upgrade_in_steps(wide(), 1).await;
    for peer in [&mut b, &mut c] {
        assert_eq!(peer.int("SELECT count(*) FROM fongo_foreign").await, 0);
        assert_eq!(peer.int("SELECT pages FROM books").await, 700);
    }
    let mut peers = vec![a, b, c];
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, "SELECT title || ' ' || pages FROM books").await,
        ["T 700"]
    );
}

// AUTOINCREMENT.

#[tokio::test]
async fn an_autoincrement_id_is_not_given_again() {
    let schema = &[
        "CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, code TEXT UNIQUE, title TEXT)",
        "CREATE TABLE opened (item_id INTEGER)",
    ];
    let world = World::new(9);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, schema, items).await;
    peers[1]
        .run("INSERT INTO items (title) VALUES ('a'), ('b'), ('c')")
        .await;
    peers[1].run("INSERT INTO opened VALUES (3)").await;
    settle(&mut peers, &mut hub).await;
    world.later(5);
    peers[1].run("DELETE FROM items WHERE id = 3").await;
    settle(&mut peers, &mut hub).await;
    world.later(5);
    peers[0]
        .run("INSERT INTO items (title) VALUES ('new')")
        .await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, ITEM_ROWS).await,
        ["- a", "- b", "- new"]
    );
    assert_eq!(
        peers[1]
            .lines("SELECT i.title FROM opened o JOIN items i ON i.id = o.item_id")
            .await,
        Vec::<String>::new(),
        "a row from elsewhere took id 3, which this replica's own table still names"
    );
}

// A natural key compared without case.

const NOCASE: &[&str] =
    &["CREATE TABLE tags (tag TEXT NOT NULL COLLATE NOCASE PRIMARY KEY, n INTEGER)"];

fn tags() -> Registry {
    Registry::new(vec![
        Collection::natural("tags", "tags", &["tag"])
            .field("tag")
            .field("n"),
    ])
    .unwrap()
}

#[tokio::test]
async fn a_key_or_identity_column_whose_collation_is_not_binary_is_refused_at_install() {
    refused(NOCASE, tags()).await;
    refused(
        &["CREATE TABLE books (id INTEGER PRIMARY KEY, isbn TEXT COLLATE NOCASE UNIQUE)"],
        Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field("isbn")
                .identity(&["isbn"]),
        ])
        .unwrap(),
    )
    .await;
}

// Type affinity converting a key value.

#[tokio::test]
async fn text_written_to_an_integer_natural_key_is_one_entity() {
    let schema = &["CREATE TABLE codes (code INTEGER NOT NULL UNIQUE, label TEXT)"];
    let world = World::new(12);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, schema, codes).await;
    peers[0]
        .run("INSERT INTO codes (code, label) VALUES ('42', 'a')")
        .await;
    settle(&mut peers, &mut hub).await;
    world.later(5);
    peers[1].run("UPDATE codes SET label = 'b'").await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(
            &mut peers,
            "SELECT typeof(code) || ' ' || code || ' ' || label FROM codes"
        )
        .await,
        ["integer 42 b"]
    );
}

fn codes() -> Registry {
    Registry::new(vec![
        Collection::natural("codes", "codes", &["code"])
            .field("code")
            .field("label"),
    ])
    .unwrap()
}

/// Every live row of `collection` in the model of everything the peers have taken in.
fn model_rows(peers: &[Peer], collection: &str) -> Vec<model::Row> {
    let everything: Vec<Change> = peers.iter().flat_map(|p| p.taken.iter().cloned()).collect();
    let schema = peers[0].replica.registry().model_schema();
    let view = model::view(&schema, &everything);
    view.rows(collection).map(|(_, row)| row.clone()).collect()
}

/// A key written as text where another replica's column holds integers. The model compares the
/// key exactly, so the check is on what each table shows and what the model makes live.
#[tokio::test]
async fn a_key_one_replica_holds_as_text_and_another_as_an_integer_is_one_entity() {
    for from in [0, 1] {
        converted_key(from, false).await;
        converted_key(from, true).await;
    }
}

async fn converted_key(from: usize, legacy: bool) {
    let world = World::new(13);
    let mut hub = Vec::new();
    let mut peers = vec![
        Peer::in_world(
            &world,
            0,
            &["CREATE TABLE codes (code TEXT NOT NULL UNIQUE, label TEXT)"],
            codes(),
        )
        .await,
        Peer::in_world(
            &world,
            1,
            &["CREATE TABLE codes (code INTEGER NOT NULL UNIQUE, label TEXT)"],
            codes(),
        )
        .await,
    ];
    for peer in &mut peers {
        peer.checking = false;
    }
    let to = 1 - from;
    peers[from]
        .run("INSERT INTO codes (code, label) VALUES ('42', 'a')")
        .await;
    let sent = peers[from].push(&mut hub).await;
    let gid = sent[0].gid;
    let applied = peers[to].pull(&hub).await;
    let local = [r#"["42"]"#, "[42]"][to];
    assert!(applied.held.is_empty());
    assert_eq!(applied.touched.len(), 1);
    assert_eq!(applied.touched[0].key, local);
    assert_eq!(applied.touched[0].gid, gid);
    // A duplicate delivery leaves the mapping under the stored key.
    let applied = peers[to].apply(&sent).await;
    assert!(applied.touched.is_empty());
    assert_eq!(peers[to].lines("SELECT key FROM fongo_ids").await, [local]);
    // Earlier versions kept the key as bound alongside an image of the actual
    // values. A new remote edit before any local edit repairs such a mapping.
    if legacy {
        let bound = [r#"["42"]"#, "[42]"][from];
        sqlx::query("UPDATE fongo_ids SET key = ? WHERE collection = 'codes'")
            .bind(bound)
            .execute(&mut peers[to].conn)
            .await
            .unwrap();
    }
    world.later(5);
    peers[from].run("UPDATE codes SET label = 'remote'").await;
    peers[from].push(&mut hub).await;
    let peer = &mut peers[to];
    let repaired = peer.pull(&hub).await;
    assert!(repaired.held.is_empty());
    assert_eq!(peer.lines("SELECT label FROM codes").await, ["remote"]);
    assert!(
        repaired
            .touched
            .iter()
            .any(|t| t.key == local && !t.deleted)
    );
    assert_eq!(peer.int("SELECT count(*) FROM fongo_ids").await, 1);
    assert_eq!(
        peer.replica
            .key_for_gid(&mut peer.conn, "codes", gid)
            .await
            .unwrap()
            .as_deref(),
        Some(local)
    );
    assert_eq!(
        peer.replica
            .gid_for_key(&mut peer.conn, "codes", local)
            .await
            .unwrap(),
        Some(gid)
    );
    world.later(5);
    peer.run("UPDATE codes SET label = 'b'").await;
    let edit = peer.push_in_steps(&mut hub, 1).await;
    assert_eq!(edit.len(), 1, "{edit:?}");
    assert_eq!(edit[0].field, "label");
    assert_eq!(edit[0].gid, gid);
    settle(&mut peers, &mut hub).await;
    for (i, peer) in peers.iter_mut().enumerate() {
        assert_eq!(
            peer.lines("SELECT code || ' ' || label FROM codes").await,
            ["42 b"],
            "peer {i}"
        );
    }
    let live = model_rows(&peers, "codes");
    assert_eq!(live.len(), 1, "the model shows {live:?}");
    world.later(5);
    peers[to].run("DELETE FROM codes").await;
    let gone = peers[to].push(&mut hub).await;
    assert_eq!(gone.len(), 1);
    assert_eq!(gone[0].field, DELETED);
    assert_eq!(gone[0].gid, gid);
    settle(&mut peers, &mut hub).await;
    assert!(model_rows(&peers, "codes").is_empty());
    for peer in &mut peers {
        assert_eq!(peer.int("SELECT count(*) FROM codes").await, 0);
    }
}

/// Two distinct text keys can have the same local representation. The second
/// entity must wait for the first one's key, never take over its mapping.
#[tokio::test]
async fn two_text_keys_converted_to_one_integer_keep_their_own_entities() {
    let world = World::new(13);
    let mut a = Peer::in_world(
        &world,
        0,
        &["CREATE TABLE codes (code TEXT NOT NULL UNIQUE, label TEXT)"],
        codes(),
    )
    .await;
    let mut b = Peer::in_world(
        &world,
        1,
        &["CREATE TABLE codes (code INTEGER NOT NULL UNIQUE, label TEXT)"],
        codes(),
    )
    .await;
    b.checking = false; // The model holds text where this table shows an integer.
    let mut hub = Vec::new();
    a.run("INSERT INTO codes VALUES ('042', 'first')").await;
    let first = a.push(&mut hub).await[0].gid;
    assert!(b.pull(&hub).await.held.is_empty());
    a.run("INSERT INTO codes VALUES ('42', 'second')").await;
    let second = a.push(&mut hub).await[0].gid;
    assert_ne!(first, second);
    let applied = b.pull(&hub).await;
    assert_eq!(applied.held.len(), 1);
    assert_eq!(applied.held[0].gid, second);
    assert_eq!(
        b.replica
            .gid_for_key(&mut b.conn, "codes", "[42]")
            .await
            .unwrap(),
        Some(first)
    );
    b.run("UPDATE codes SET label = 'edited'").await;
    let edits = b.push(&mut hub).await;
    assert_eq!(edits.len(), 1);
    assert_eq!(edits[0].gid, first);
    a.pull(&hub).await;
    assert_eq!(
        a.lines("SELECT code || ' ' || label FROM codes ORDER BY code")
            .await,
        ["042 edited", "42 second"]
    );
    a.run("DELETE FROM codes WHERE code = '042'").await;
    a.push(&mut hub).await;
    assert!(b.pull(&hub).await.held.is_empty());
    assert_eq!(b.lines("SELECT label FROM codes").await, ["second"]);
    assert_eq!(
        b.replica
            .gid_for_key(&mut b.conn, "codes", "[42]")
            .await
            .unwrap(),
        Some(second)
    );
}

// The application's triggers during its own writes.

#[tokio::test]
async fn what_an_application_trigger_writes_during_a_local_write_is_sent() {
    let world = World::new(14);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, LIBRARY, library).await;
    for sql in [
        "CREATE TRIGGER first_note AFTER INSERT ON books BEGIN
             INSERT INTO notes (book_id, body) VALUES (NEW.id, 'first');
             UPDATE books SET status = 'new' WHERE id = NEW.id; END",
        "CREATE TRIGGER put_away AFTER UPDATE OF archived ON books WHEN NEW.archived = 1 BEGIN
             DELETE FROM notes WHERE book_id = NEW.id;
             UPDATE shelves SET name = name || '*' WHERE id = NEW.shelf_id; END",
    ] {
        peers[0].run(sql).await;
    }
    peers[0]
        .run("INSERT INTO shelves (id, name) VALUES (1, 'S')")
        .await;
    peers[0]
        .run("INSERT INTO books (id, shelf_id, title, archived) VALUES (1, 1, 'A', 0)")
        .await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, LIBRARY_ROWS).await,
        ["book A on S new 0", "note first on A", "shelf S"]
    );
    world.later(5);
    peers[0].run("UPDATE books SET archived = 1").await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, LIBRARY_ROWS).await,
        ["book A on S* new 1", "shelf S*"]
    );
}

// Text in another encoding than UTF-8.

/// The kernel reads the keys it records as UTF-8 bytes. In a database of another encoding it would
/// find no row by them and leave every write marked, unsent and unreported.
#[tokio::test]
async fn a_database_whose_text_is_not_utf8_is_refused_at_install() {
    for encoding in ["UTF-16le", "UTF-16be"] {
        for (schema, registry, write) in [
            (ITEMS, items(), "INSERT INTO items VALUES (1, 'a', 'one')"),
            (KEYED, keyed(), "INSERT INTO tags VALUES ('a', 1)"),
        ] {
            let mut conn = World::new(54).connect(0).await;
            let set = format!("PRAGMA encoding = '{encoding}'");
            for sql in [set.as_str()].iter().chain(schema).chain([&write]) {
                sqlx::query(AssertSqlSafe(*sql))
                    .execute(&mut conn)
                    .await
                    .unwrap();
            }
            let replica = Replica::new(registry);
            let whole = replica.install_reported(&mut conn).await;
            let step = replica.install_step(&mut conn, 1).await;
            for installed in [whole, step] {
                assert!(
                    matches!(&installed, Err(Error::Registry(m)) if m.contains(encoding)),
                    "{encoding}: {installed:?}"
                );
            }
            assert_eq!(kernel_objects(&mut conn).await, Vec::<String>::new());
        }
    }
}

// A synced table in an attached database.

#[tokio::test]
async fn a_table_in_an_attached_database_is_refused_at_install() {
    let mut conn = World::new(15).connect(0).await;
    for sql in [
        "ATTACH ':memory:' AS aux",
        "CREATE TABLE aux.items (id INTEGER PRIMARY KEY, code TEXT UNIQUE, title TEXT)",
    ] {
        sqlx::query(sql).execute(&mut conn).await.unwrap();
    }
    refused_on(&mut conn, items()).await;
}

// Write-ahead logging.

struct Wall(Arc<AtomicI64>);

unsafe extern "C" fn wall_seconds(
    ctx: *mut ffi::sqlite3_context,
    _: c_int,
    _: *mut *mut ffi::sqlite3_value,
) {
    // SAFETY: SQLite passes the user data this function was registered with.
    let wall = unsafe { &*ffi::sqlite3_user_data(ctx).cast::<Wall>() };
    let seconds = (wall.0.load(Ordering::SeqCst) as f64 + 0.5) / 1000.0;
    unsafe { ffi::sqlite3_result_double(ctx, seconds) };
}

unsafe extern "C" fn drop_wall(wall: *mut c_void) {
    // SAFETY: SQLite passes back the pointer it was given, once.
    drop(unsafe { Box::from_raw(wall.cast::<Wall>()) });
}

/// Replaces `unixepoch` on `conn` with a clock that reads `wall`, in milliseconds.
async fn set_wall(conn: &mut SqliteConnection, wall: &Arc<AtomicI64>) {
    let mut handle = support::lock(conn).await;
    let name = CString::new("unixepoch").unwrap();
    let source = Box::into_raw(Box::new(Wall(wall.clone())));
    // SAFETY: the handle is open and locked; SQLite owns the source from here.
    let status = unsafe {
        ffi::sqlite3_create_function_v2(
            handle.as_raw_handle().as_ptr(),
            name.as_ptr(),
            1,
            ffi::SQLITE_UTF8 | ffi::SQLITE_INNOCUOUS,
            source.cast::<c_void>(),
            Some(wall_seconds),
            None,
            None,
            Some(drop_wall),
        )
    };
    assert_eq!(status, ffi::SQLITE_OK);
}

/// A replica over a database file in `journal` mode, whose wall clock stands still at `wall`
/// until the test moves it, so every write between two moves shares a millisecond.
async fn file_peer(
    path: &PathBuf,
    journal: &str,
    wall: &Arc<AtomicI64>,
    schema: &[&'static str],
    registry: Registry,
) -> Peer {
    let mut conn = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .foreign_keys(true)
        .connect()
        .await
        .unwrap();
    set_wall(&mut conn, wall).await;
    let mode: String =
        sqlx::query_scalar(AssertSqlSafe(format!("PRAGMA journal_mode = {journal}")))
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(mode.to_lowercase(), journal.to_lowercase());
    for sql in schema {
        sqlx::query(*sql).execute(&mut conn).await.unwrap();
    }
    let mut peer = Peer {
        conn,
        replica: Replica::new(registry),
        cursor: 0,
        taken: Vec::new(),
        checking: true,
        suspended: false,
        writes: Default::default(),
    };
    peer.install().await;
    peer
}

/// A directory removed when dropped, also when a test fails.
struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn scratch() -> Scratch {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "configs-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    Scratch(dir)
}

async fn converge_in(journal: &str) -> Vec<String> {
    let dir = scratch();
    let wall = Arc::new(AtomicI64::new(1_700_000_000_000));
    let later = || {
        wall.fetch_add(5, Ordering::SeqCst);
    };
    let mut peers = Vec::new();
    for n in 0..3 {
        peers.push(
            file_peer(
                &dir.0.join(format!("{n}.db")),
                journal,
                &wall,
                LIBRARY,
                library(),
            )
            .await,
        );
    }
    let mut hub = Vec::new();
    peers[0]
        .run("INSERT INTO shelves (id, name) VALUES (1, 'S')")
        .await;
    peers[0]
        .run("INSERT INTO books (id, shelf_id, title) VALUES (1, 1, 'A'), (2, 1, 'B')")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[0]
        .run("UPDATE books SET title = 'A0' WHERE title = 'A'")
        .await;
    peers[1]
        .run("UPDATE books SET status = 'reading' WHERE title = 'A'")
        .await;
    later();
    peers[1]
        .run("UPDATE books SET title = 'A1' WHERE title = 'A'")
        .await;
    peers[2].run("DELETE FROM books WHERE title = 'B'").await;
    peers[0]
        .run("INSERT INTO books (shelf_id, title, isbn) VALUES (1, 'C0', '9')")
        .await;
    later();
    peers[1]
        .run("INSERT INTO books (shelf_id, title, isbn) VALUES (1, 'C1', '9')")
        .await;
    settle(&mut peers, &mut hub).await;
    same_everywhere(&mut peers, LIBRARY_ROWS).await
}

#[tokio::test]
async fn replicas_in_write_ahead_logging_converge_as_in_the_default_mode() {
    let wal = converge_in("WAL").await;
    let default = converge_in("DELETE").await;
    assert_eq!(wal, default);
    assert_eq!(
        wal,
        ["book A1 on S reading -", "book C1 on S - -", "shelf S"]
    );
}

// recursive_triggers on, with deletes cascading through owners.

#[tokio::test]
async fn with_recursive_triggers_a_cascading_delete_is_sent_once_and_whole() {
    let world = World::new(16);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 3, LIBRARY, library).await;
    for peer in &mut peers {
        peer.run("PRAGMA recursive_triggers = ON").await;
    }
    peers[0]
        .run("INSERT INTO shelves (id, name) VALUES (1, 'S'), (2, 'T')")
        .await;
    peers[0]
        .run("INSERT INTO books (id, shelf_id, title) VALUES (1, 1, 'A'), (2, 1, 'B'), (3, 2, 'C')")
        .await;
    peers[0]
        .run("INSERT INTO notes (book_id, body) VALUES (1, 'a1'), (1, 'a2'), (2, 'b1'), (3, 'c1')")
        .await;
    settle(&mut peers, &mut hub).await;
    world.later(5);
    peers[1]
        .run("INSERT INTO notes (book_id, body) VALUES (1, 'a3')")
        .await;
    peers[1].push(&mut hub).await;
    peers[0].run("DELETE FROM shelves WHERE name = 'S'").await;
    let sent = peers[0].push(&mut hub).await;
    let mut deletes: Vec<_> = sent
        .iter()
        .filter(|c| c.field == DELETED)
        .map(|c| (c.collection.clone(), c.gid))
        .collect();
    let all = deletes.len();
    deletes.sort();
    deletes.dedup();
    assert_eq!(deletes.len(), all, "a delete was sent twice: {sent:?}");
    assert!(
        sent.iter()
            .any(|c| c.collection == "shelves" && c.field == DELETED)
    );
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, LIBRARY_ROWS).await,
        ["book C on T - -", "note c1 on C", "shelf T"]
    );
}

// A panic inside a kernel call.

/// Counts the progress handler's calls on `conn`, panicking at the `at`th, as a callback the
/// application gave SQLite may; sqlx catches the panic and SQLite interrupts the statement.
async fn arm(conn: &mut SqliteConnection, at: usize) -> Arc<AtomicUsize> {
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let mut handle = support::lock(conn).await;
    handle.set_progress_handler(100, move || {
        assert_ne!(
            counted.fetch_add(1, Ordering::SeqCst) + 1,
            at,
            "the handler panics"
        );
        true
    });
    calls
}

async fn disarm(conn: &mut SqliteConnection) {
    support::lock(conn).await.remove_progress_handler();
}

/// Applies with a panic at the `at`th progress call, in the application's own transaction or in
/// none, then writes and syncs. Returns how many progress calls the apply made.
async fn apply_stopped_at(at: usize, in_transaction: bool) -> usize {
    let world = World::new(17);
    let mut hub = Vec::new();
    let mut peers = shelved(&world, &mut hub).await;
    peers[0]
        .run("INSERT INTO books (shelf_id, title, isbn) VALUES (1, 'B', '7')")
        .await;
    peers[0].run("UPDATE notes SET body = 'n1!'").await;
    peers[0].push(&mut hub).await;
    world.later(5);
    let p = &mut peers[1];
    if in_transaction {
        p.run("BEGIN IMMEDIATE").await;
    }
    let batch = hub[p.cursor..].to_vec();
    p.writes.before(&mut p.conn, &p.replica, &p.taken).await;
    let calls = arm(&mut p.conn, at).await;
    let result = p.replica.apply(&mut p.conn, &batch).await;
    disarm(&mut p.conn).await;
    let calls = calls.load(Ordering::SeqCst);
    match &result {
        Ok(_) => {
            p.taken.extend(batch);
            p.cursor = hub.len();
            p.writes.after(&mut p.conn, &p.replica).await;
        }
        Err(e) => assert!(calls >= at, "the apply failed before the panic: {e:?}"),
    }
    p.run("INSERT INTO shelves (name) VALUES ('mine')").await;
    p.run("UPDATE books SET status = 'kept' WHERE title = 'A'")
        .await;
    if in_transaction {
        let committed = sqlx::query("COMMIT").execute(&mut p.conn).await;
        if let Err(e) = committed {
            assert!(
                result.is_err() && e.to_string().contains("no transaction is active"),
                "{e}"
            );
        }
    }
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, LIBRARY_ROWS).await,
        [
            "book A on S kept 0",
            "book B on S - -",
            "note n1! on A",
            "shelf S",
            "shelf mine"
        ],
        "stopped at progress call {at} of {calls}, in a transaction: {in_transaction}"
    );
    calls
}

async fn a_panic_inside_an_apply_leaves_capture_working(in_transaction: bool) {
    let hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(|info| {
        if !info.to_string().contains("the handler panics") {
            eprintln!("{info}");
        }
    }));
    let total = apply_stopped_at(usize::MAX, in_transaction).await;
    assert!(total > 10, "the apply made only {total} progress calls");
    for at in (1..=total).step_by(total.div_ceil(24)) {
        apply_stopped_at(at, in_transaction).await;
    }
    std::panic::set_hook(hook);
}

#[tokio::test]
async fn a_panic_inside_an_apply_leaves_capture_working_outside_a_transaction() {
    a_panic_inside_an_apply_leaves_capture_working(false).await;
}

#[tokio::test]
async fn a_panic_inside_an_apply_leaves_capture_working_inside_the_applications_transaction() {
    a_panic_inside_an_apply_leaves_capture_working(true).await;
}

// A wall clock at or before 1970.

/// Writes on a wall clock reading `start` are sent in the order written and win as the latest;
/// with `maker`, the making of the row reads as that.
async fn writes_before_the_epoch(start: i64, maker: Option<Made>) {
    let wall = Arc::new(AtomicI64::new(start));
    let mut conn = SqliteConnectOptions::from_str("sqlite::memory:")
        .unwrap()
        .foreign_keys(true)
        .connect()
        .await
        .unwrap();
    set_wall(&mut conn, &wall).await;
    for sql in LIBRARY {
        sqlx::query(*sql).execute(&mut conn).await.unwrap();
    }
    let mut early = Peer {
        conn,
        replica: Replica::new(library()),
        cursor: 0,
        taken: Vec::new(),
        checking: true,
        suspended: false,
        writes: Default::default(),
    };
    early.install().await;
    let world = World::new(40);
    let mut honest = Peer::in_world(&world, 1, LIBRARY, library()).await;
    let mut hub = Vec::new();
    early
        .run("INSERT INTO shelves (id, name) VALUES (1, 'S')")
        .await;
    early
        .run("INSERT INTO books (id, shelf_id, title) VALUES (1, 1, 'A')")
        .await;
    let mut sent = early.push(&mut hub).await;
    early.run("UPDATE books SET title = 'B'").await;
    sent.extend(early.push(&mut hub).await);
    let clocks: Vec<_> = sent
        .iter()
        .filter(|c| c.collection == "books" && c.field == "title")
        .map(|c| c.clock)
        .collect();
    assert!(
        clocks.len() == 2 && clocks[0] < clocks[1],
        "wall {start}: two writes of one field were sent at {clocks:?}"
    );
    let gid = early.gid("books", 1).await;
    let made = early
        .replica
        .made(&mut early.conn, "books", gid)
        .await
        .unwrap();
    honest.pull(&hub).await;
    world.later(5);
    honest.run("UPDATE books SET title = 'H'").await;
    honest.push(&mut hub).await;
    early.pull(&hub).await;
    early.run("UPDATE books SET title = 'E'").await;
    let mut peers = vec![early, honest];
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, LIBRARY_ROWS).await,
        ["book E on S - -", "shelf S"],
        "wall {start}"
    );
    if let Some(maker) = maker {
        assert_eq!(made, Some(maker), "wall {start}");
    }
}

/// As `Made::Adopted` documents, a making stamped at exactly 0 reads as adopted.
#[tokio::test]
async fn writes_made_at_the_epoch_are_ordered_and_their_making_reads_as_adopted() {
    writes_before_the_epoch(0, Some(Made::Adopted)).await;
}

/// As `Made::Adopted` documents, a making stamped before the epoch reads as adopted.
#[tokio::test]
async fn writes_made_before_the_epoch_are_ordered_and_their_making_reads_as_adopted() {
    writes_before_the_epoch(-5000, Some(Made::Adopted)).await;
}

// Further configurations: what install does not check of the tables against the registry.

#[test]
fn an_identity_over_a_field_merged_by_greatest_value_is_refused() {
    let made = Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field_with("isbn", Strategy::Max)
            .identity(&["title", "isbn"]),
    ]);
    assert!(matches!(made, Err(Error::Registry(_))), "{made:?}");
}

#[tokio::test]
async fn an_identity_column_of_no_type_or_a_blob_is_refused_at_install() {
    for kind in ["", "BLOB", "ANY) STRICT --", "NUMERIC", "ANY"] {
        let table = format!("CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, isbn {kind})");
        let registry = Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field("title")
                .field("isbn")
                .identity(&["title", "isbn"]),
        ])
        .unwrap();
        if matches!(kind, "NUMERIC" | "ANY") {
            let mut conn = World::new(50).connect(0).await;
            sqlx::query(AssertSqlSafe(table.as_str()))
                .execute(&mut conn)
                .await
                .unwrap();
            Replica::new(registry).install(&mut conn).await.unwrap();
        } else {
            refused(&[&table], registry).await;
        }
    }
}

/// A field that merged by clock may not come to merge by greatest value, nor the reverse, once a
/// registry declaring it was installed; a field declared for the first time merges either way.
#[tokio::test]
async fn a_field_that_comes_to_merge_otherwise_is_refused() {
    fn paged(pages: Strategy, seen: Option<Strategy>) -> Registry {
        let mut books = Collection::minted("books", "books", "id")
            .field("title")
            .field_with("pages", pages);
        if let Some(seen) = seen {
            books = books.field_with("seen", seen);
        }
        Registry::new(vec![books]).unwrap()
    }
    fn by_clock() -> Registry {
        paged(Strategy::Lww, None)
    }
    fn by_greatest() -> Registry {
        paged(Strategy::Max, None)
    }
    fn by_clock_and_more() -> Registry {
        paged(Strategy::Lww, Some(Strategy::Max))
    }
    fn by_greatest_and_more() -> Registry {
        paged(Strategy::Max, Some(Strategy::Lww))
    }
    const SCHEMA: &[&str] =
        &["CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, pages INTEGER, seen INTEGER)"];
    let ways: [[fn() -> Registry; 3]; 2] = [
        [by_clock, by_greatest, by_clock_and_more],
        [by_greatest, by_clock, by_greatest_and_more],
    ];
    for [was, changed, more] in ways {
        let world = World::new(61);
        let mut peer = peers_in(&world, 1, SCHEMA, was).await.remove(0);
        peer.run("INSERT INTO books (title, pages) VALUES ('A', 3)")
            .await;
        peer.push(&mut Vec::new()).await;
        change_refused(&mut peer, changed).await;
        Replica::new(more()).install(&mut peer.conn).await.unwrap();
    }
}

/// A build that records no strategies installs a registry with a field this build has not seen;
/// the field is then one whose strategy nothing recorded, and this build installs it either way.
#[tokio::test]
async fn a_field_an_earlier_build_declared_first_is_not_taken_for_one_that_changed() {
    fn paged(seen: Option<Strategy>) -> Registry {
        let mut books = Collection::minted("books", "books", "id")
            .field("title")
            .field_with("pages", Strategy::Max);
        if let Some(seen) = seen {
            books = books.field_with("seen", seen);
        }
        Registry::new(vec![books]).unwrap()
    }
    const SCHEMA: &[&str] =
        &["CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, pages INTEGER, seen INTEGER)"];
    for seen in [Strategy::Max, Strategy::Lww] {
        let world = World::new(62);
        let mut peer = peers_in(&world, 1, SCHEMA, || paged(None)).await.remove(0);
        peer.run("INSERT INTO books (title, pages) VALUES ('A', 3)")
            .await;
        peer.push(&mut Vec::new()).await;
        let recorded = peer
            .lines("SELECT value FROM fongo_meta WHERE key = 'greatest:books'")
            .await;
        Replica::new(paged(Some(seen)))
            .install(&mut peer.conn)
            .await
            .unwrap();
        // The earlier build's install records the field and leaves the strategies as they were.
        sqlx::query("UPDATE fongo_meta SET value = ?1 WHERE key = 'greatest:books'")
            .bind(&recorded[0])
            .execute(&mut peer.conn)
            .await
            .unwrap();
        Replica::new(paged(Some(seen)))
            .install(&mut peer.conn)
            .await
            .unwrap();
        // Once this build has installed it, its strategy is recorded.
        let other = match seen {
            Strategy::Max => Strategy::Lww,
            _ => Strategy::Max,
        };
        let changed = Replica::new(paged(Some(other)))
            .install(&mut peer.conn)
            .await;
        assert!(matches!(changed, Err(Error::Registry(_))), "{changed:?}");
    }
}

/// SQLite 3.54.1 keeps the real of the least integer as a real here, while
/// 3.55.0 stores it as an integer. The index considers the values equal either
/// way. Only identical storage classes give them the same kernel identity.
#[tokio::test]
async fn the_least_integer_and_its_real_in_an_identity_column_follow_storage_class() {
    for kind in ["INTEGER", "NUMERIC"] {
        let schema = format!("CREATE TABLE t (id INTEGER PRIMARY KEY, k {kind} UNIQUE, v TEXT)");
        fn keyed() -> Registry {
            Registry::new(vec![
                Collection::minted("t", "t", "id")
                    .field("k")
                    .field("v")
                    .identity(&["k"]),
            ])
            .unwrap()
        }
        let world = World::new(63);
        let replica = Replica::new(keyed());
        let mut conns = Vec::new();
        for (i, k) in ["-9223372036854775808", "-9223372036854775808.0"]
            .into_iter()
            .enumerate()
        {
            let mut conn = world.connect(i as u64).await;
            sqlx::query(AssertSqlSafe(schema.as_str()))
                .execute(&mut conn)
                .await
                .unwrap();
            replica.install(&mut conn).await.unwrap();
            sqlx::query(AssertSqlSafe(format!(
                "INSERT INTO t (k, v) VALUES ({k}, 'p{i}')"
            )))
            .execute(&mut conn)
            .await
            .unwrap();
            conns.push(conn);
        }
        let mut sent = Vec::new();
        let mut types = Vec::new();
        for conn in &mut conns {
            let stored: String = sqlx::query_scalar("SELECT typeof(k) FROM t")
                .fetch_one(&mut *conn)
                .await
                .unwrap();
            types.push(stored);
            replica.collect(conn).await.unwrap();
            sent.push(replica.outbox(conn, u32::MAX).await.unwrap().changes);
            world.later(5);
        }
        assert_eq!(types[0], "integer");
        assert!(matches!(types[1].as_str(), "integer" | "real"));
        let distinct = types[0] != types[1];
        for (conn, from) in conns.iter_mut().zip([1, 0]) {
            let applied = replica.apply(conn, &sent[from]).await.unwrap();
            assert_eq!(
                applied.held.len(),
                usize::from(distinct),
                "{kind}: {applied:?}"
            );
            let rows: Vec<String> = sqlx::query_scalar("SELECT typeof(k) || ' ' || v FROM t")
                .fetch_all(conn)
                .await
                .unwrap();
            let winner = if distinct { 1 - from } else { 1 };
            assert_eq!(rows, [format!("{} p{winner}", types[winner])], "{kind}");
        }
    }
}

#[tokio::test]
async fn a_minted_key_column_that_is_not_an_integer_primary_key_is_refused_at_install() {
    refused(
        &["CREATE TABLE devices (id TEXT PRIMARY KEY, name TEXT)"],
        Registry::new(vec![
            Collection::minted("devices", "devices", "id").field("name"),
        ])
        .unwrap(),
    )
    .await;
}

#[tokio::test]
async fn a_natural_key_no_unique_index_enforces_is_refused_at_install() {
    refused(
        &["CREATE TABLE prefs (key TEXT NOT NULL, value TEXT)"],
        Registry::new(vec![
            Collection::natural("prefs", "prefs", &["key"])
                .field("key")
                .field("value"),
        ])
        .unwrap(),
    )
    .await;
}

#[tokio::test]
async fn two_collections_over_one_table_are_refused_at_install() {
    refused(
        &["CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)"],
        Registry::new(vec![
            Collection::minted("books", "books", "id").field("title"),
            Collection::minted("titles", "books", "id").field("title"),
        ])
        .unwrap(),
    )
    .await;
}

#[tokio::test]
async fn a_local_dependent_naming_no_table_is_refused_at_install() {
    refused(
        &["CREATE TABLE books (id INTEGER PRIMARY KEY, isbn TEXT UNIQUE)"],
        Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field("isbn")
                .identity(&["isbn"])
                .local_dependent("readings", "book_id"),
        ])
        .unwrap(),
    )
    .await;
}

#[tokio::test]
async fn a_local_default_that_does_not_prepare_is_refused_at_install() {
    refused(
        &["CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, seen INTEGER NOT NULL)"],
        Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field("title")
                .local_default("seen", LocalDefault::Sql("SELEC 1".into())),
        ])
        .unwrap(),
    )
    .await;
}

fn prefs() -> Registry {
    Registry::new(vec![
        Collection::natural("prefs", "prefs", &["scope", "key"])
            .field("scope")
            .field("key")
            .field("value"),
    ])
    .unwrap()
}

/// What holds a natural key unique: the primary key, or a unique index over some of the key's
/// columns; not an index that is partial, over an expression, or over a column outside the key.
#[tokio::test]
async fn a_natural_key_is_held_unique_by_an_index_within_it() {
    let table = "CREATE TABLE prefs (scope TEXT NOT NULL, key TEXT NOT NULL, value TEXT";
    for held in [
        format!("{table}, PRIMARY KEY (key, scope))"),
        format!("{table}, UNIQUE (scope, key))"),
        format!("{table}, PRIMARY KEY (scope, key)) WITHOUT ROWID"),
        format!("{table}); CREATE UNIQUE INDEX one ON prefs (key)"),
    ] {
        let mut conn = World::new(51).connect(0).await;
        sqlx::raw_sql(AssertSqlSafe(held.as_str()))
            .execute(&mut conn)
            .await
            .unwrap();
        let installed = Replica::new(prefs()).install(&mut conn).await;
        assert!(installed.is_ok(), "{held}: {installed:?}");
    }
    for open in [
        format!("{table}); CREATE INDEX many ON prefs (scope, key)"),
        format!("{table}); CREATE UNIQUE INDEX some ON prefs (scope, key) WHERE value IS NOT NULL"),
        format!("{table}); CREATE UNIQUE INDEX wide ON prefs (scope, key, value)"),
        format!("{table}); CREATE UNIQUE INDEX folded ON prefs (scope, lower(key))"),
    ] {
        let mut conn = World::new(51).connect(0).await;
        sqlx::raw_sql(AssertSqlSafe(open.as_str()))
            .execute(&mut conn)
            .await
            .unwrap();
        refused_on(&mut conn, prefs()).await;
    }
}

/// The rowid holds unique any key it is one column of.
#[tokio::test]
async fn a_natural_key_that_includes_the_rowid_installs_and_syncs() {
    let schema = &["CREATE TABLE t (id INTEGER PRIMARY KEY, kind TEXT NOT NULL, v TEXT)"];
    fn kinds() -> Registry {
        Registry::new(vec![
            Collection::natural("t", "t", &["id", "kind"])
                .field("id")
                .field("kind")
                .field("v"),
        ])
        .unwrap()
    }
    let world = World::new(61);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, schema, kinds).await;
    peers[0]
        .run("INSERT INTO t (id, kind, v) VALUES (1, 'a', 'x'), (2, 'b', 'y')")
        .await;
    settle(&mut peers, &mut hub).await;
    world.later(5);
    peers[1].run("UPDATE t SET v = 'z' WHERE id = 1").await;
    peers[1].run("UPDATE t SET kind = 'c' WHERE id = 2").await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, "SELECT id || kind || v FROM t ORDER BY id").await,
        ["1az", "2cy"]
    );
}

/// Lowers the number of variables `conn` binds to a statement to `variables`.
async fn limit_variables(conn: &mut SqliteConnection, variables: c_int) {
    let mut handle = support::lock(conn).await;
    // SAFETY: the handle is open and locked.
    unsafe {
        ffi::sqlite3_limit(
            handle.as_raw_handle().as_ptr(),
            ffi::SQLITE_LIMIT_VARIABLE_NUMBER,
            variables,
        )
    };
}

/// Lowers, or raises, the longest text or blob `conn` stores to `bytes`.
#[cfg(feature = "testing")]
async fn limit_length(conn: &mut SqliteConnection, bytes: c_int) {
    let mut handle = support::lock(conn).await;
    // SAFETY: the handle is open and locked.
    unsafe {
        ffi::sqlite3_limit(
            handle.as_raw_handle().as_ptr(),
            ffi::SQLITE_LIMIT_LENGTH,
            bytes,
        )
    };
}

/// A value another device sent that is longer than the application lets this connection store is
/// held and reported by every apply, while the rest of its row applies, and goes in with the first
/// apply on a connection that stores it, though nothing sends it again. So too where an apply is
/// stopped at any of its statements and made again.
#[cfg(feature = "testing")]
#[tokio::test]
async fn a_received_value_longer_than_the_connection_stores_is_held_until_it_can_be_stored() {
    const ROWS: &str = "SELECT code || ' ' || COALESCE(length(title), '-') FROM items ORDER BY 1";
    let toobig = Some(HeldReason::Sqlite {
        code: ffi::SQLITE_TOOBIG,
    });
    for (raises, edits) in [(false, false), (false, true), (true, false)] {
        for n in 0.. {
            let context = format!(
                "stops the {}, edits: {edits}, {n}",
                ["first", "last"][usize::from(raises)]
            );
            let world = World::new(5);
            let mut peers = peers_in(&world, 2, ITEMS, items).await;
            for sql in [
                "INSERT INTO items VALUES (1, 'a', printf('%.*c', 200000, 'x'))",
                "INSERT INTO items VALUES (2, 'b', 'short')",
            ] {
                peers[0].run(sql).await;
            }
            let mut hub = Vec::new();
            let sent = peers[0].push(&mut hub).await;
            let other = &mut peers[1];
            other.replica = other.replica.clone().testing_a_lowered_length_limit();
            limit_length(&mut other.conn, 50_000).await;
            let mut stopped = false;
            if !raises {
                let statements = Statements::watch(&mut other.conn).await;
                statements.stop_at(n);
                stopped = other.replica.apply(&mut other.conn, &sent).await.is_err();
                statements.stop_at(0);
            }
            for incoming in [&sent[..], &sent[..], &[]] {
                let applied = other
                    .replica
                    .apply(&mut other.conn, incoming)
                    .await
                    .unwrap();
                assert_eq!(other.lines(ROWS).await, ["a -", "b 5"], "{context}");
                let held: Vec<_> = applied
                    .held
                    .iter()
                    .map(|h| (h.collection.as_str(), h.key.as_deref(), h.reason))
                    .collect();
                let id = other.int("SELECT id FROM items WHERE code = 'a'").await;
                let key = format!("[{id}]");
                assert_eq!(held, [("items", Some(&key[..]), toobig)], "{context}");
                assert_eq!(applied.waiting, 1, "{context}");
            }
            assert!(to_send(other).await.is_empty(), "{context}");
            world.later(5);
            if edits {
                other
                    .run("UPDATE items SET title = 'mine' WHERE code = 'a'")
                    .await;
            }
            limit_length(&mut other.conn, 1_000_000).await;
            if raises {
                let statements = Statements::watch(&mut other.conn).await;
                statements.stop_at(n);
                stopped = other.replica.apply(&mut other.conn, &[]).await.is_err();
                statements.stop_at(0);
            }
            let applied = other.replica.apply(&mut other.conn, &[]).await.unwrap();
            assert!(applied.held.is_empty(), "{context}: {:?}", applied.held);
            let title = if edits { "a 4" } else { "a 200000" };
            assert_eq!(other.lines(ROWS).await, [title, "b 5"], "{context}");
            assert_eq!(other.int("SELECT count(*) FROM fongo_found").await, 0);
            let mine = to_send(other).await;
            assert_eq!(mine.len(), usize::from(edits), "{context}");
            peers[0].apply(&mine).await;
            assert_eq!(peers[0].lines(ROWS).await, [title, "b 5"], "{context}");
            if edits || n > 0 && !stopped {
                assert!(edits || n > 20, "{n}");
                break;
            }
        }
    }
}

/// A row that cannot be without such a value waits whole, and says why; so it does where the value
/// comes again on a connection that stores still less, and where a later registry is the first to
/// declare its collection.
#[cfg(feature = "testing")]
#[tokio::test]
async fn a_row_that_needs_a_value_longer_than_the_connection_stores_waits_for_it() {
    const SCHEMA: &[&str] = &[
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE TABLE scans (id INTEGER PRIMARY KEY, name TEXT, page BLOB NOT NULL)",
    ];
    let notes = || Collection::minted("notes", "notes", "id").field("name");
    let scans = || {
        Collection::minted("scans", "scans", "id")
            .field("name")
            .field("page")
    };
    let both = || Registry::new(vec![notes(), scans()]).unwrap();
    const ROWS: &str = "SELECT name || ' ' || hex(substr(page, 1, 2)) || length(page) FROM scans";
    for declared in [true, false] {
        let world = World::new(5);
        let mut one = Peer::in_world(&world, 1, SCHEMA, both()).await;
        let first = if declared {
            both()
        } else {
            Registry::new(vec![notes()]).unwrap()
        };
        let mut other = Peer::in_world(&world, 2, SCHEMA, first).await;
        one.run("INSERT INTO scans VALUES (1, 's', CAST(printf('%.*c', 200000, 'x') AS BLOB))")
            .await;
        let mut hub = Vec::new();
        let sent = one.push(&mut hub).await;
        for bytes in [50_000, 20_000, 100_000] {
            other.replica = other.replica.clone().testing_a_lowered_length_limit();
            limit_length(&mut other.conn, bytes).await;
            let applied = other.replica.apply(&mut other.conn, &sent).await.unwrap();
            let held: Vec<_> = applied.held.iter().map(|h| h.reason).collect();
            let code = ffi::SQLITE_TOOBIG;
            let expected = [Some(HeldReason::Sqlite { code })];
            assert_eq!(held, expected[..usize::from(declared)], "{bytes}");
            assert_eq!(other.int("SELECT count(*) FROM scans").await, 0);
        }
        limit_length(&mut other.conn, 1_000_000).await;
        if !declared {
            other.replica = Replica::new(both()).testing_a_lowered_length_limit();
            other.replica.install(&mut other.conn).await.unwrap();
        }
        let applied = other.replica.apply(&mut other.conn, &[]).await.unwrap();
        assert!(applied.held.is_empty(), "{:?}", applied.held);
        assert_eq!(other.lines(ROWS).await, ["s 7878200000"], "{declared}");
        assert!(to_send(&mut other).await.is_empty());
    }
}

/// A registry whose widest row takes more variables to write than the connection binds to a
/// statement is refused at install, rather than failing the first apply that writes such a row.
/// One at the limit installs, and an apply writes and rewrites its rows, every field at once.
#[tokio::test]
async fn a_row_taking_more_variables_than_the_connection_binds_is_refused_at_install() {
    for natural in [false, true] {
        for fields in [11usize, 12] {
            let names: Vec<String> = (0..fields).map(|i| format!("f{i}")).collect();
            let columns: Vec<String> = names.iter().map(|n| format!("{n} TEXT NOT NULL")).collect();
            let table = if natural {
                format!(
                    "CREATE TABLE items ({}, PRIMARY KEY (f0))",
                    columns.join(", ")
                )
            } else {
                format!(
                    "CREATE TABLE items (id INTEGER PRIMARY KEY, {})",
                    columns.join(", ")
                )
            };
            let registry = || {
                let mut c = if natural {
                    Collection::natural("items", "items", &["f0"])
                } else {
                    Collection::minted("items", "items", "id")
                };
                for n in &names {
                    c = c.field(n);
                }
                Registry::new(vec![c]).unwrap()
            };
            let case = format!("natural {natural}, {fields} fields");
            let world = World::new(53);
            let mut from = world.connect(0).await;
            let mut to = world.connect(1).await;
            for conn in [&mut from, &mut to] {
                sqlx::raw_sql(AssertSqlSafe(table.as_str()))
                    .execute(&mut *conn)
                    .await
                    .unwrap();
            }
            limit_variables(&mut to, 12).await;
            if fields == 12 {
                refused_on(&mut to, registry()).await;
                continue;
            }
            let replica = Replica::new(registry());
            replica.install(&mut from).await.unwrap();
            replica.install(&mut to).await.unwrap();
            let values =
                |v: &str| -> Vec<String> { names.iter().map(|n| format!("'{v}{n}'")).collect() };
            let sets = |v: &str| -> Vec<String> {
                names.iter().map(|n| format!("{n} = '{v}{n}'")).collect()
            };
            for sql in [
                format!(
                    "INSERT INTO items ({}) VALUES ({})",
                    names.join(", "),
                    values("a").join(", ")
                ),
                format!("UPDATE items SET {}", sets("b").join(", ")),
            ] {
                sqlx::raw_sql(AssertSqlSafe(sql.as_str()))
                    .execute(&mut from)
                    .await
                    .unwrap();
                replica.collect(&mut from).await.unwrap();
                let outbox = replica.outbox(&mut from, u32::MAX).await.unwrap();
                replica
                    .acknowledge(&mut from, outbox.through, &outbox.changes)
                    .await
                    .unwrap();
                let applied = replica.apply(&mut to, &outbox.changes).await;
                assert!(applied.is_ok(), "{case}: {applied:?}");
            }
            let q = format!("SELECT {} FROM items", names.join(" || ' ' || "));
            assert_eq!(
                support::rows(&mut to, &q, &[]).await,
                support::rows(&mut from, &q, &[]).await,
                "{case}"
            );
            assert_eq!(support::rows(&mut to, &q, &[]).await.len(), 1, "{case}");
        }
    }
}

/// Keeps in `widest` the most variables any statement started on `conn` binds.
async fn measure_variables(conn: &mut SqliteConnection, widest: &Arc<AtomicUsize>) {
    unsafe extern "C" fn started(
        _: std::ffi::c_uint,
        ctx: *mut c_void,
        stmt: *mut c_void,
        _: *mut c_void,
    ) -> c_int {
        // SAFETY: `ctx` is the counter leaked for the life of the connection, and `stmt` the
        // statement starting.
        let widest = unsafe { &*ctx.cast::<AtomicUsize>() };
        let bound = unsafe { ffi::sqlite3_bind_parameter_count(stmt.cast()) };
        widest.fetch_max(usize::try_from(bound).unwrap_or(0), Ordering::Relaxed);
        0
    }
    let mut handle = support::lock(conn).await;
    let ctx = Arc::into_raw(widest.clone()) as *mut c_void;
    // SAFETY: the handle is open and locked; the counter outlives the connection, being leaked.
    let status = unsafe {
        ffi::sqlite3_trace_v2(
            handle.as_raw_handle().as_ptr(),
            ffi::SQLITE_TRACE_STMT as std::ffi::c_uint,
            Some(started),
            ctx,
        )
    };
    assert_eq!(status, ffi::SQLITE_OK);
}

/// [`library`], with a title that reports conflicts.
fn reporting_library() -> Registry {
    let mut collections = library().collections().to_vec();
    collections[1] = Collection::minted("books", "books", "id")
        .owner("shelf_id", "shelves")
        .field_reporting_conflicts("title")
        .field("status")
        .field("archived")
        .field("isbn")
        .identity(&["isbn"]);
    Registry::new(collections).unwrap()
}

/// Installs, edits concurrently, merges by identity, deletes, suspends and resumes, settling
/// after each.
async fn every_kind_of_work(peers: &mut [Peer]) {
    let mut hub = Vec::new();
    for peer in peers.iter_mut() {
        peer.install().await;
    }
    peers[0]
        .run("INSERT INTO shelves (id, name) VALUES (1, 'S'), (2, 'T')")
        .await;
    peers[0]
        .run("INSERT INTO books (id, shelf_id, title, isbn) VALUES (1, 1, 'Middlemarch', 'x')")
        .await;
    peers[0]
        .run("INSERT INTO notes (id, book_id, body) VALUES (1, 1, 'slow')")
        .await;
    settle(peers, &mut hub).await;
    peers[0]
        .run("UPDATE books SET title = 'Romola' WHERE id = 1")
        .await;
    peers[1]
        .run("UPDATE books SET title = 'Felix Holt', status = 'read' WHERE id = 1")
        .await;
    settle(peers, &mut hub).await;
    for (i, peer) in peers.iter_mut().enumerate() {
        peer.run(&format!(
            "INSERT INTO books (shelf_id, title, isbn) VALUES (2, 'copy {i}', 'y')"
        ))
        .await;
    }
    settle(peers, &mut hub).await;
    peers[1].run("DELETE FROM shelves WHERE id = 2").await;
    peers[1].run("DELETE FROM notes WHERE id = 1").await;
    settle(peers, &mut hub).await;
    peers[0].suspend().await;
    peers[0]
        .run("UPDATE books SET archived = 1 WHERE id = 1")
        .await;
    peers[0].resume(Resume::Send).await;
    settle(peers, &mut hub).await;
    same_everywhere(peers, LIBRARY_ROWS).await;
}

/// An install asks the connection to bind as many variables as the widest statement the kernel
/// runs, here the record of a local edit's base for a field that reports conflicts: one fewer is
/// refused, and at that many every kind of work goes through.
#[tokio::test]
async fn an_install_asks_for_as_many_variables_as_the_kernels_widest_statement() {
    let widest = Arc::new(AtomicUsize::new(0));
    let world = World::new(54);
    let mut peers = peers_in(&world, 2, LIBRARY, reporting_library).await;
    for peer in &mut peers {
        measure_variables(&mut peer.conn, &widest).await;
    }
    every_kind_of_work(&mut peers).await;
    let widest = widest.load(Ordering::Relaxed);
    assert!(
        widest > 6,
        "no statement of the kernel's own was the widest: {widest}"
    );

    let mut conn = World::new(55).connect(0).await;
    for sql in LIBRARY {
        sqlx::query(*sql).execute(&mut conn).await.unwrap();
    }
    limit_variables(&mut conn, (widest - 1) as c_int).await;
    refused_on(&mut conn, reporting_library()).await;
    limit_variables(&mut conn, widest as c_int).await;
    Replica::new(reporting_library())
        .install(&mut conn)
        .await
        .unwrap();

    let world = World::new(54);
    let mut peers = peers_in(&world, 2, LIBRARY, reporting_library).await;
    for peer in &mut peers {
        limit_variables(&mut peer.conn, widest as c_int).await;
    }
    every_kind_of_work(&mut peers).await;
}

/// A connection that binds fewer variables than a row of a collection takes to write, lowered
/// after the install, holds the rows an apply would write there, each with the reason, until an
/// apply on a connection that binds enough writes them.
#[tokio::test]
async fn a_row_held_for_a_limit_lowered_since_the_install_says_so() {
    let names: Vec<String> = (0..12).map(|i| format!("f{i}")).collect();
    let columns: Vec<String> = names.iter().map(|n| format!("{n} TEXT")).collect();
    let table = format!(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, {})",
        columns.join(", ")
    );
    let registry = || {
        let mut c = Collection::minted("items", "items", "id");
        for n in &names {
            c = c.field(n);
        }
        Registry::new(vec![c]).unwrap()
    };
    let world = World::new(56);
    let mut from = world.connect(0).await;
    let mut to = world.connect(1).await;
    let replica = Replica::new(registry());
    for conn in [&mut from, &mut to] {
        sqlx::raw_sql(AssertSqlSafe(table.as_str()))
            .execute(&mut *conn)
            .await
            .unwrap();
        replica.install(&mut *conn).await.unwrap();
    }
    limit_variables(&mut to, 12).await;
    let values: Vec<String> = names.iter().map(|n| format!("'{n}'")).collect();
    sqlx::raw_sql(AssertSqlSafe(format!(
        "INSERT INTO items ({}) VALUES ({})",
        names.join(", "),
        values.join(", ")
    )))
    .execute(&mut from)
    .await
    .unwrap();
    replica.collect(&mut from).await.unwrap();
    let outbox = replica.outbox(&mut from, u32::MAX).await.unwrap();
    let applied = replica.apply(&mut to, &outbox.changes).await.unwrap();
    let reasons: Vec<_> = applied.held.iter().map(|h| h.reason).collect();
    assert_eq!(
        reasons,
        [Some(fongo_sync_sqlite::HeldReason::VariableLimit {
            needed: 13,
            allowed: 12
        })]
    );
    assert_eq!(
        support::rows(&mut to, "SELECT f0 FROM items", &[])
            .await
            .len(),
        0
    );

    limit_variables(&mut to, 13).await;
    let applied = replica.apply(&mut to, &[]).await.unwrap();
    assert!(applied.held.is_empty(), "{:?}", applied.held);
    assert_eq!(
        support::rows(&mut to, "SELECT f0 FROM items", &[])
            .await
            .len(),
        1
    );
}

#[tokio::test]
async fn a_table_that_is_only_temporary_or_a_view_is_refused_at_install() {
    for schema in [
        "CREATE TEMP TABLE items (id INTEGER PRIMARY KEY, code TEXT UNIQUE, title TEXT)",
        "CREATE TABLE stock (id INTEGER PRIMARY KEY, code TEXT UNIQUE, title TEXT);
         CREATE VIEW items AS SELECT id, code, title FROM stock",
    ] {
        let mut conn = World::new(52).connect(0).await;
        sqlx::raw_sql(schema).execute(&mut conn).await.unwrap();
        let result = Replica::new(items()).install(&mut conn).await;
        assert!(
            matches!(result, Err(Error::Registry(_))),
            "{schema}: {result:?}"
        );
        let left: Vec<String> = kernel_objects(&mut conn).await;
        assert_eq!(left, Vec::<String>::new(), "{schema}");
    }
}

#[tokio::test]
async fn a_minted_key_that_is_not_the_rowid_is_refused_at_install() {
    for table in [
        "CREATE TABLE items (id INTEGER PRIMARY KEY, code TEXT, title TEXT) WITHOUT ROWID",
        "CREATE TABLE items (id INT PRIMARY KEY, code TEXT, title TEXT)",
        "CREATE TABLE items (id INTEGER PRIMARY KEY DESC, code TEXT, title TEXT)",
        "CREATE TABLE items (id INTEGER NOT NULL UNIQUE, code TEXT, title TEXT)",
        "CREATE TABLE items (id INTEGER, code TEXT, title TEXT, PRIMARY KEY (id, code))",
    ] {
        refused(&[table], items()).await;
    }
}

#[tokio::test]
async fn a_local_dependent_naming_no_column_is_refused_at_install() {
    refused(
        &[
            "CREATE TABLE books (id INTEGER PRIMARY KEY, isbn TEXT UNIQUE)",
            "CREATE TABLE readings (id INTEGER PRIMARY KEY, book INTEGER)",
        ],
        Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field("isbn")
                .identity(&["isbn"])
                .local_dependent("readings", "book_id"),
        ])
        .unwrap(),
    )
    .await;
}

/// A resume checks as an install does, and a database installed before the checks were made is
/// refused as it stands, with its kernel tables untouched.
#[tokio::test]
async fn a_resume_refuses_what_an_install_refuses() {
    let mut conn = World::new(53).connect(0).await;
    sqlx::raw_sql("CREATE TABLE prefs (scope TEXT NOT NULL, key TEXT NOT NULL, value TEXT, UNIQUE (scope, key))")
        .execute(&mut conn)
        .await
        .unwrap();
    let replica = Replica::new(prefs());
    replica.install(&mut conn).await.unwrap();
    replica.suspend(&mut conn).await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE moved (scope TEXT NOT NULL, key TEXT NOT NULL, value TEXT);
         INSERT INTO moved SELECT * FROM prefs; DROP TABLE prefs; ALTER TABLE moved RENAME TO prefs",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let before = kernel_objects(&mut conn).await;
    let resumed = replica
        .resume(&mut conn, fongo_sync_sqlite::Resume::Send)
        .await;
    assert!(matches!(resumed, Err(Error::Registry(_))), "{resumed:?}");
    assert_eq!(kernel_objects(&mut conn).await, before);
}

#[tokio::test]
async fn references_whose_foreign_key_acts_otherwise_than_the_registry_says_converge() {
    let schema = &[
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)",
        "CREATE TABLE notes (
            id INTEGER PRIMARY KEY,
            book_id INTEGER REFERENCES books(id) ON DELETE SET NULL,
            body TEXT)",
        "CREATE TABLE marks (
            id INTEGER PRIMARY KEY,
            book_id INTEGER REFERENCES books(id) ON DELETE CASCADE,
            body TEXT)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("books", "books", "id").field("title"),
            Collection::minted("notes", "notes", "id")
                .owner("book_id", "books")
                .field("body"),
            Collection::minted("marks", "marks", "id")
                .reference("book_id", "books")
                .field("body"),
        ])
        .unwrap()
    };
    let world = World::new(25);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, schema, registry).await;
    peers[0]
        .run("INSERT INTO books (id, title) VALUES (1, 'A')")
        .await;
    peers[0]
        .run("INSERT INTO notes (book_id, body) VALUES (1, 'n')")
        .await;
    peers[0]
        .run("INSERT INTO marks (book_id, body) VALUES (1, 'm')")
        .await;
    settle(&mut peers, &mut hub).await;
    world.later(5);
    peers[0].run("DELETE FROM books").await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(
            &mut peers,
            "SELECT 'note ' || body || ' ' || COALESCE(book_id, '-') FROM notes
             UNION ALL SELECT 'mark ' || body FROM marks ORDER BY 1",
        )
        .await,
        ["note n -"]
    );
}

/// Whether `error` is a refusal of the kernel's own, rather than SQLite's or a state it found.
fn kernel_refusal(error: &Error) -> bool {
    !matches!(
        error,
        Error::Sql(_)
            | Error::Sqlite { .. }
            | Error::Corrupt(_)
            | Error::Suspended
            | Error::NotInstalled
            | Error::NewerLayout { .. }
            | Error::OlderLayout { .. }
            | Error::UnknownLayout { .. }
    )
}

/// What a correct kernel gives for a value it may not hold as written: the application's write
/// succeeds; the value then reaches every replica exactly as `read` shows it, or the collect is
/// refused with an error of the kernel's own, or reports the row as held, and nothing of
/// `collection` is sent.
async fn exact_or_refused(
    peers: &mut [Peer],
    collection: &str,
    write: &str,
    read: &str,
    expected: &[&str],
) {
    let mut hub = Vec::new();
    for peer in peers.iter_mut() {
        peer.checking = false;
    }
    let written = sqlx::query(AssertSqlSafe(write))
        .execute(&mut peers[0].conn)
        .await;
    assert!(
        written.is_ok(),
        "the application's own write failed: {written:?}"
    );
    let p = &mut peers[0];
    let collected = p.replica.collect_reported(&mut p.conn).await;
    let held = match &collected {
        Err(e) => {
            assert!(kernel_refusal(e), "the collect failed with {e:?}");
            true
        }
        Ok(collected) => collected
            .unsendable
            .iter()
            .any(|u| u.collection == collection),
    };
    if held {
        let outbox = p.replica.outbox(&mut p.conn, u32::MAX).await.unwrap();
        assert!(
            outbox.changes.iter().all(|c| c.collection != collection),
            "{:?}",
            outbox.changes
        );
        return;
    }
    settle(peers, &mut hub).await;
    for (i, peer) in peers.iter_mut().enumerate() {
        assert_eq!(peer.lines(read).await, expected, "peer {i}");
    }
}

#[tokio::test]
async fn text_that_is_not_utf8_is_sent_as_written_or_refused() {
    let world = World::new(26);
    let mut peers = peers_in(&world, 2, LIBRARY, library).await;
    exact_or_refused(
        &mut peers,
        "shelves",
        "INSERT INTO shelves (name) VALUES (CAST(x'ff41' AS TEXT))",
        "SELECT hex(name) FROM shelves",
        &["FF41"],
    )
    .await;
}

/// Two natural keys, one of a column declared `TEXT` and one of a column with no type.
fn keyed() -> Registry {
    Registry::new(vec![
        Collection::natural("tags", "tags", &["tag"])
            .field("tag")
            .field("n"),
        Collection::natural("labels", "labels", &["label"])
            .field("label")
            .field("n"),
    ])
    .unwrap()
}

const KEYED: &[&str] = &[
    "CREATE TABLE tags (tag TEXT NOT NULL PRIMARY KEY, n INTEGER)",
    "CREATE TABLE labels (label NOT NULL PRIMARY KEY, n INTEGER)",
];

/// Blobs that JSON reads as JSON, `x'00'` as `null` and `x'01'` as `true`, and blobs it refuses.
const BLOBS: &[&str] = &["x'00'", "x'01'", "x'00ff'", "x''"];

/// A blob written to a natural key column is refused where it is written, whatever it holds: a
/// key is recorded as JSON, which holds no blob, so the application's own statement fails and
/// changes nothing.
#[tokio::test]
async fn a_blob_written_to_a_natural_key_fails_the_write() {
    let world = World::new(41);
    let mut peers = peers_in(&world, 2, KEYED, keyed).await;
    for (table, column) in [("tags", "tag"), ("labels", "label")] {
        peers[0]
            .run(&format!(
                "INSERT INTO {table} ({column}, n) VALUES ('a', 1)"
            ))
            .await;
        for blob in BLOBS {
            for write in [
                format!("INSERT INTO {table} ({column}, n) VALUES ({blob}, 2)"),
                format!("UPDATE {table} SET {column} = {blob}"),
            ] {
                let written = sqlx::query(AssertSqlSafe(write.as_str()))
                    .execute(&mut peers[0].conn)
                    .await;
                assert!(
                    matches!(&written, Err(e) if e.to_string().contains("JSON cannot hold BLOB")),
                    "{write}: {written:?}"
                );
            }
        }
    }
    let mut hub = Vec::new();
    settle(&mut peers, &mut hub).await;
    for read in [
        "SELECT typeof(tag) || ' ' || tag || ' ' || n FROM tags",
        "SELECT typeof(label) || ' ' || label || ' ' || n FROM labels",
    ] {
        assert_eq!(same_everywhere(&mut peers, read).await, ["text a 1"]);
    }
}

/// A blob a natural key column already holds, written before an install or while capture was
/// suspended, is refused by the install or the resume, which changes nothing.
#[tokio::test]
async fn a_blob_already_in_a_natural_key_is_refused_by_an_install_or_a_resume() {
    for (table, column) in [("tags", "tag"), ("labels", "label")] {
        for blob in BLOBS {
            let written = format!("INSERT INTO {table} ({column}, n) VALUES ('a', 1), ({blob}, 2)");
            let mut schema = KEYED.to_vec();
            schema.push(&written);
            refused(&schema, keyed()).await;
            for how in [Resume::Send, Resume::Baseline] {
                let mut conn = World::new(43).connect(0).await;
                for sql in KEYED {
                    sqlx::query(*sql).execute(&mut conn).await.unwrap();
                }
                let replica = Replica::new(keyed());
                replica.install(&mut conn).await.unwrap();
                replica.suspend(&mut conn).await.unwrap();
                sqlx::query(AssertSqlSafe(written.as_str()))
                    .execute(&mut conn)
                    .await
                    .unwrap();
                let resumed = replica.resume(&mut conn, how).await;
                assert!(
                    matches!(resumed, Err(Error::Registry(_))),
                    "{written}, {how:?}: {resumed:?}"
                );
                assert!(replica.suspended(&mut conn).await.unwrap());
            }
        }
    }
}

/// Lays on `labels` capture triggers that let a blob into the key, as a build from before the
/// refusal did.
async fn unguarded(conn: &mut SqliteConnection) {
    let triggers: Vec<(String, String)> = sqlx::query_as(
        "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND tbl_name = 'labels'",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    let guard = "iif(typeof(NEW.\"label\") = 'blob', RAISE(ABORT, 'JSON cannot hold BLOB values'), NEW.\"label\")";
    let mut changed = 0;
    for (name, sql) in triggers {
        let earlier = sql.replace(guard, "NEW.\"label\"");
        if earlier != sql {
            changed += 1;
            sqlx::query(AssertSqlSafe(format!("DROP TRIGGER \"{name}\"")))
                .execute(&mut *conn)
                .await
                .unwrap();
            sqlx::query(AssertSqlSafe(earlier.as_str()))
                .execute(&mut *conn)
                .await
                .unwrap();
        }
    }
    assert!(changed > 0, "no trigger refuses a blob in the key");
}

/// The statements `conn` runs while installing `replica` that look for a blob in a key.
async fn looks_for_blob_keys(conn: &mut SqliteConnection, replica: &Replica) -> Vec<String> {
    let statements = support::statements::Statements::watch(conn).await;
    let installed = replica.install(conn).await;
    let looked = statements
        .texts()
        .into_iter()
        .filter(|t| t.contains("= 'blob' LIMIT 1"))
        .collect();
    assert!(installed.is_ok(), "{installed:?}");
    looked
}

/// An install over capture triggers that let a blob into a natural key, laid by a build from
/// before the refusal, looks in the key columns and refuses a blob the application wrote under
/// them, changing nothing; over the triggers it lays itself, it does not look.
#[tokio::test]
async fn an_install_over_triggers_that_let_a_blob_into_a_key_refuses_the_blob() {
    let mut conn = World::new(44).connect(0).await;
    for sql in KEYED {
        sqlx::query(*sql).execute(&mut conn).await.unwrap();
    }
    let replica = Replica::new(keyed());
    replica.install(&mut conn).await.unwrap();
    assert_eq!(
        looks_for_blob_keys(&mut conn, &replica).await,
        Vec::<String>::new()
    );
    unguarded(&mut conn).await;
    assert_eq!(looks_for_blob_keys(&mut conn, &replica).await.len(), 1);

    unguarded(&mut conn).await;
    sqlx::query("INSERT INTO labels (label, n) VALUES (jsonb('[1,2]'), 1), ('plain', 2)")
        .execute(&mut conn)
        .await
        .unwrap();
    replica.collect(&mut conn).await.unwrap();
    let schema = "SELECT name || ' ' || COALESCE(sql, '') FROM sqlite_master ORDER BY name";
    let before = support::rows(&mut conn, schema, &[]).await;
    let installed = replica.install(&mut conn).await;
    assert!(
        matches!(&installed, Err(Error::Registry(m)) if m.contains("blob")),
        "{installed:?}"
    );
    assert_eq!(support::rows(&mut conn, schema, &[]).await, before);
    sqlx::query("DELETE FROM labels WHERE typeof(label) = 'blob'")
        .execute(&mut conn)
        .await
        .unwrap();
    replica.install(&mut conn).await.unwrap();
    let written = sqlx::query("INSERT INTO labels (label, n) VALUES (x'01', 3)")
        .execute(&mut conn)
        .await;
    assert!(
        matches!(&written, Err(e) if e.to_string().contains("JSON cannot hold BLOB")),
        "{written:?}"
    );
}

#[tokio::test]
async fn a_real_written_to_an_integer_natural_key_is_synced_or_refused() {
    let world = World::new(42);
    let schema = &["CREATE TABLE codes (code INTEGER NOT NULL UNIQUE, label TEXT)"];
    let mut peers = peers_in(&world, 2, schema, codes).await;
    exact_or_refused(
        &mut peers,
        "codes",
        "INSERT INTO codes (code, label) VALUES (1.0 / 3, 'a')",
        "SELECT typeof(code) || ' ' || (code = 1.0 / 3) || ' ' || label FROM codes",
        &["real 1 a"],
    )
    .await;
}

#[tokio::test]
async fn a_temporary_table_named_as_a_synced_one_is_not_written_in_its_place() {
    let world = World::new(27);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, ITEMS, items).await;
    // The checks read the tables as the application names them, which finds the temporary one.
    peers[1].checking = false;
    peers[1]
        .run("CREATE TEMP TABLE items (id INTEGER PRIMARY KEY, code TEXT UNIQUE, title TEXT)")
        .await;
    peers[0]
        .run("INSERT INTO items (code, title) VALUES ('X', 'a')")
        .await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(peers[1].int("SELECT count(*) FROM temp.items").await, 0);
    world.later(5);
    peers[0]
        .run("UPDATE items SET title = 'b' WHERE code = 'X'")
        .await;
    peers[0]
        .run("INSERT INTO items (code, title) VALUES ('Y', 'c')")
        .await;
    settle(&mut peers, &mut hub).await;
    world.later(5);
    peers[0].run("DELETE FROM items WHERE code = 'Y'").await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(peers[1].int("SELECT count(*) FROM temp.items").await, 0);
    peers[1].run("DROP TABLE temp.items").await;
    peers[1].checking = true;
    peers[1].midway().await;
    assert_eq!(same_everywhere(&mut peers, ITEM_ROWS).await, ["X b"]);
}

/// A capture trigger is laid on the table its name finds, so an install made while a temporary
/// table hides a synced one is refused.
#[tokio::test]
async fn an_install_while_a_temporary_table_hides_a_synced_one_is_refused() {
    for hiding in [
        "CREATE TEMP TABLE items (id INTEGER PRIMARY KEY, code TEXT UNIQUE, title TEXT)",
        "CREATE TEMP VIEW Items AS SELECT 1 AS id, 'x' AS code, 'y' AS title",
    ] {
        let mut conn = World::new(63).connect(0).await;
        for sql in ITEMS {
            sqlx::query(*sql).execute(&mut conn).await.unwrap();
        }
        sqlx::query(hiding).execute(&mut conn).await.unwrap();
        refused_on(&mut conn, items()).await;
    }
}

#[tokio::test]
async fn a_row_from_elsewhere_finds_an_id_when_the_largest_is_taken() {
    let world = World::new(28);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, ITEMS, items).await;
    peers[1]
        .run("INSERT INTO items (id, title) VALUES (1, 'one'), (9223372036854775807, 'max')")
        .await;
    settle(&mut peers, &mut hub).await;
    world.later(5);
    peers[0]
        .run("INSERT INTO items (title) VALUES ('new')")
        .await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, ITEM_ROWS).await,
        ["- max", "- new", "- one"]
    );
}

/// An `AUTOINCREMENT` table that has given its largest id refuses the application's own inserts,
/// and a row from elsewhere waits as they do, rather than take an id the table retired.
#[tokio::test]
async fn a_row_from_elsewhere_waits_when_an_autoincrement_table_is_spent() {
    let schema = &[
        "CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, code TEXT UNIQUE, title TEXT)",
    ];
    let world = World::new(60);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, schema, items).await;
    peers[1]
        .run("INSERT INTO items (id, title) VALUES (9223372036854775807, 'max')")
        .await;
    peers[1].run("DELETE FROM items").await;
    peers[1].push(&mut hub).await;
    peers[0].pull(&hub).await;
    world.later(5);
    peers[0]
        .run("INSERT INTO items (title) VALUES ('new')")
        .await;
    peers[0].push(&mut hub).await;
    let applied = peers[1].pull(&hub).await;
    assert_eq!(applied.held.len(), 1, "{applied:?}");
    assert_eq!(peers[1].lines(ITEM_ROWS).await, Vec::<String>::new());
}

#[tokio::test]
async fn a_row_moved_into_a_natural_key_another_row_left_converges() {
    let schema = &["CREATE TABLE tags (tag TEXT NOT NULL PRIMARY KEY, n INTEGER)"];
    let world = World::new(29);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, schema, tags).await;
    peers[0]
        .run("INSERT INTO tags (tag, n) VALUES ('a', 1), ('c', 3)")
        .await;
    settle(&mut peers, &mut hub).await;
    world.later(5);
    peers[1].run("DELETE FROM tags WHERE tag = 'a'").await;
    peers[1].push(&mut hub).await;
    world.later(5);
    peers[0]
        .run("UPDATE tags SET tag = 'b' WHERE tag = 'a'")
        .await;
    peers[0]
        .run("UPDATE tags SET tag = 'a' WHERE tag = 'c'")
        .await;
    settle(&mut peers, &mut hub).await;
    same_everywhere(&mut peers, "SELECT tag || ' ' || n FROM tags ORDER BY 1").await;
}

const NOTED: &[&str] = &["CREATE TABLE tags (tag TEXT NOT NULL PRIMARY KEY, n INTEGER, note TEXT)"];

fn noted() -> Registry {
    Registry::new(vec![
        Collection::natural("tags", "tags", &["tag"])
            .field("tag")
            .field("n")
            .field("note"),
    ])
    .unwrap()
}

/// A row that leaves its key and comes back to it before a collect, by whatever way and edited
/// or not on the way, is the entity it was: only what was edited is sent, so a note another
/// replica wrote meanwhile stays.
#[tokio::test]
async fn a_natural_row_moved_away_and_back_sends_only_what_was_edited() {
    let ways: [(&[&str], Option<i64>); 5] = [
        (
            &[
                "UPDATE tags SET tag = 'b' WHERE tag = 'a'",
                "UPDATE tags SET tag = 'a' WHERE tag = 'b'",
            ],
            None,
        ),
        (
            &[
                "UPDATE tags SET tag = 'b' WHERE tag = 'a'",
                "UPDATE tags SET tag = 'c' WHERE tag = 'b'",
                "UPDATE tags SET tag = 'a' WHERE tag = 'c'",
            ],
            None,
        ),
        (
            &[
                "UPDATE tags SET tag = 'b' WHERE tag = 'a'",
                "UPDATE tags SET n = 2 WHERE tag = 'b'",
                "UPDATE tags SET tag = 'a' WHERE tag = 'b'",
            ],
            Some(2),
        ),
        (
            &[
                "UPDATE tags SET tag = 'b', n = 2 WHERE tag = 'a'",
                "UPDATE tags SET tag = 'c' WHERE tag = 'b'",
                "UPDATE tags SET n = 3 WHERE tag = 'c'",
                "UPDATE tags SET tag = 'a', n = 4 WHERE tag = 'c'",
            ],
            Some(4),
        ),
        (
            &[
                "UPDATE tags SET tag = 'b' WHERE tag = 'a'",
                "UPDATE tags SET tag = 'a' WHERE tag = 'b'",
                "UPDATE tags SET tag = 'b' WHERE tag = 'a'",
                "UPDATE tags SET tag = 'a' WHERE tag = 'b'",
                "UPDATE tags SET n = 5 WHERE tag = 'a'",
            ],
            Some(5),
        ),
    ];
    for (way, edited) in ways {
        let world = World::new(58);
        let mut hub = Vec::new();
        let mut peers = peers_in(&world, 2, NOTED, noted).await;
        peers[0]
            .run("INSERT INTO tags (tag, n) VALUES ('a', 1)")
            .await;
        settle(&mut peers, &mut hub).await;
        world.later(5);
        peers[1].run("UPDATE tags SET note = 'kept'").await;
        peers[1].push(&mut hub).await;
        world.later(5);
        // The write check counts a row that reaches a key as written there whole.
        peers[0].checking = false;
        for sql in way {
            peers[0].run(sql).await;
        }
        let sent = peers[0].push(&mut hub).await;
        let fields: Vec<&str> = sent.iter().map(|c| c.field.as_str()).collect();
        let expected: &[&str] = if edited.is_some() { &["n"] } else { &[] };
        assert_eq!(fields, expected, "{way:?} sent {sent:?}");
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(
                &mut peers,
                "SELECT tag || ' ' || n || ' ' || note FROM tags"
            )
            .await,
            [format!("a {} kept", edited.unwrap_or(1))],
            "{way:?}"
        );
    }
}

/// Marks that carry the key their row left are read by a build from before they did, whose
/// install lays triggers that carry nothing: under it, and under this build after it, what the
/// application wrote reaches every replica.
#[tokio::test]
async fn marks_that_carry_a_key_are_read_by_an_earlier_build() {
    let read = "SELECT tag || ' ' || n FROM tags ORDER BY 1";
    for writes_under_it in [false, true] {
        let world = World::new(64);
        let mut hub = Vec::new();
        let mut peers = peers_in(&world, 2, NOTED, noted).await;
        peers[0]
            .run("INSERT INTO tags (tag, n) VALUES ('a', 1), ('c', 3), ('e', 5), ('g', 7)")
            .await;
        settle(&mut peers, &mut hub).await;
        world.later(5);
        // The write check counts a row that reaches a key as written there whole.
        peers[0].checking = false;
        for sql in [
            "UPDATE tags SET tag = 'x' WHERE tag = 'a'",
            "UPDATE tags SET tag = 'a' WHERE tag = 'c'",
            "UPDATE tags SET tag = 'y' WHERE tag = 'e'",
            "UPDATE tags SET tag = 'z', n = 8 WHERE tag = 'g'",
        ] {
            peers[0].run(sql).await;
        }
        let carried = peers[0]
            .int("SELECT count(*) FROM fongo_dirty WHERE gone < 0")
            .await;
        assert_eq!(carried, 3);
        support::earlier_triggers(&mut peers[0].conn).await;
        if writes_under_it {
            for sql in [
                "UPDATE tags SET tag = 'e' WHERE tag = 'y'",
                "UPDATE tags SET tag = 'w' WHERE tag = 'x'",
                "UPDATE tags SET n = 9 WHERE tag = 'z'",
                "UPDATE tags SET tag = 'g' WHERE tag = 'z'",
                "INSERT INTO tags (tag, n) VALUES ('x', 4)",
            ] {
                peers[0].run(sql).await;
            }
        }
        let written = peers[0].lines(read).await;
        settle(&mut peers, &mut hub).await;
        assert_eq!(same_everywhere(&mut peers, read).await, written);
        // This build again, over whatever marks the earlier one left.
        world.later(5);
        peers[0]
            .run("UPDATE tags SET tag = 'q' WHERE tag = 'a'")
            .await;
        peers[0].install().await;
        for sql in [
            "UPDATE tags SET tag = 'a' WHERE tag = 'q'",
            "UPDATE tags SET tag = 'c' WHERE tag = 'x'",
        ] {
            peers[0].run(sql).await;
        }
        let written = peers[0].lines(read).await;
        settle(&mut peers, &mut hub).await;
        assert_eq!(same_everywhere(&mut peers, read).await, written);
    }
}

/// A build from before a moved row had a trigger of its own takes that trigger for one of its
/// capture triggers and drops it at its install, with the others; the three it lays then
/// capture a row that moves and one that does not, and this build's install lays its own again.
#[tokio::test]
async fn an_earlier_build_drops_the_trigger_for_moved_rows_and_captures_alone() {
    let schema = &[
        "CREATE TABLE tags (tag TEXT NOT NULL PRIMARY KEY, n INTEGER, note TEXT)",
        "CREATE TABLE items (id INTEGER PRIMARY KEY, title TEXT)",
    ];
    fn both() -> Registry {
        Registry::new(vec![
            Collection::natural("tags", "tags", &["tag"])
                .field("tag")
                .field("n")
                .field("note"),
            Collection::minted("items", "items", "id").field("title"),
        ])
        .unwrap()
    }
    let triggers = "SELECT name FROM sqlite_master WHERE type = 'trigger' AND name LIKE 'fongo%'
                    ORDER BY 1";
    let read = "SELECT tag || ' ' || n FROM tags UNION ALL SELECT 'item ' || title FROM items
                ORDER BY 1";
    let world = World::new(75);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, schema, both).await;
    let laid = peers[0].lines(triggers).await;
    assert_eq!(
        laid,
        [
            "fongo_items$moved_au",
            "fongo_items_ad",
            "fongo_items_ai",
            "fongo_items_au",
            "fongo_tags$moved_au",
            "fongo_tags$replace_ai",
            "fongo_tags$replace_au",
            "fongo_tags_ad",
            "fongo_tags_ai",
            "fongo_tags_au",
        ]
    );
    for sql in [
        "INSERT INTO tags (tag, n) VALUES ('a', 1), ('c', 3)",
        "INSERT INTO items (id, title) VALUES (1, 'one'), (2, 'two')",
    ] {
        peers[0].run(sql).await;
    }
    settle(&mut peers, &mut hub).await;
    world.later(5);
    // The write check counts a row that reaches a key as written there whole.
    peers[0].checking = false;
    support::earlier_triggers(&mut peers[0].conn).await;
    assert_eq!(
        peers[0].lines(triggers).await,
        [
            "fongo_items_ad",
            "fongo_items_ai",
            "fongo_items_au",
            "fongo_tags_ad",
            "fongo_tags_ai",
            "fongo_tags_au",
        ]
    );
    for sql in [
        "UPDATE tags SET tag = 'b' WHERE tag = 'a'",
        "UPDATE tags SET n = 4 WHERE tag = 'c'",
        "UPDATE items SET id = 7 WHERE id = 1",
        "UPDATE items SET title = 'TWO' WHERE id = 2",
    ] {
        peers[0].run(sql).await;
    }
    let written = peers[0].lines(read).await;
    assert_eq!(written, ["b 1", "c 4", "item TWO", "item one"]);
    settle(&mut peers, &mut hub).await;
    assert_eq!(same_everywhere(&mut peers, read).await, written);
    world.later(5);
    peers[0].install().await;
    assert_eq!(peers[0].lines(triggers).await, laid);
    for sql in [
        "UPDATE tags SET tag = 'd', n = 5 WHERE tag = 'c'",
        "UPDATE tags SET n = 2 WHERE tag = 'b'",
        "UPDATE items SET id = 8, title = 'two' WHERE id = 2",
        "UPDATE items SET title = 'ONE' WHERE id = 7",
    ] {
        peers[0].run(sql).await;
    }
    let written = peers[0].lines(read).await;
    assert_eq!(written, ["b 2", "d 5", "item ONE", "item two"]);
    settle(&mut peers, &mut hub).await;
    assert_eq!(same_everywhere(&mut peers, read).await, written);
}

/// Without its trigger for moved rows a collection's row that changes its key goes unseen, so
/// the loss of that trigger is capture lost, as the loss of any of the other three is: calls
/// refuse until a resume has compared the tables.
#[tokio::test]
async fn a_dropped_trigger_for_moved_rows_is_capture_lost() {
    let schema = &[
        "CREATE TABLE tags (tag TEXT NOT NULL PRIMARY KEY, n INTEGER, note TEXT)",
        "CREATE TABLE items (id INTEGER PRIMARY KEY, title TEXT)",
    ];
    fn both() -> Registry {
        Registry::new(vec![
            Collection::natural("tags", "tags", &["tag"])
                .field("tag")
                .field("n")
                .field("note"),
            Collection::minted("items", "items", "id").field("title"),
        ])
        .unwrap()
    }
    let read = "SELECT tag || ' ' || n FROM tags UNION ALL SELECT 'item ' || title FROM items
                ORDER BY 1";
    for (dropped, moves) in [
        (
            "fongo_tags$moved_au",
            "UPDATE tags SET tag = 'b' WHERE tag = 'a'",
        ),
        (
            "fongo_items$moved_au",
            "UPDATE items SET id = 7 WHERE id = 1",
        ),
    ] {
        let world = World::new(76);
        let mut hub = Vec::new();
        let mut peers = peers_in(&world, 2, schema, both).await;
        for sql in [
            "INSERT INTO tags (tag, n) VALUES ('a', 1)",
            "INSERT INTO items (id, title) VALUES (1, 'one')",
        ] {
            peers[0].run(sql).await;
        }
        settle(&mut peers, &mut hub).await;
        world.later(5);
        peers[0].checking = false;
        peers[0].run(&format!("DROP TRIGGER \"{dropped}\"")).await;
        peers[0].run(moves).await;
        let p = &mut peers[0];
        let collected = p.replica.collect(&mut p.conn).await;
        assert!(
            matches!(collected, Err(Error::Suspended)),
            "{dropped}: {collected:?}"
        );
        assert!(p.replica.suspended(&mut p.conn).await.unwrap(), "{dropped}");
        p.replica.resume(&mut p.conn, Resume::Send).await.unwrap();
        let written = peers[0].lines(read).await;
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, read).await,
            written,
            "{dropped}"
        );
    }
}

/// Rows that pass through each other's keys end where the application put them on every
/// replica, whichever of them a key's mark last saw, and against a removal made elsewhere of
/// any key they passed through: each ends at a key it was not collected at, or came back to
/// its own after resting at a key another row was collected at, and so is a new record.
#[tokio::test]
async fn natural_rows_moved_through_each_others_keys_converge() {
    let ways: [&[&str]; 4] = [
        &[
            "UPDATE tags SET tag = 'x' WHERE tag = 'a'",
            "UPDATE tags SET tag = 'a' WHERE tag = 'c'",
            "UPDATE tags SET tag = 'c' WHERE tag = 'a'",
            "UPDATE tags SET tag = 'a' WHERE tag = 'x'",
        ],
        &[
            "UPDATE tags SET tag = 'x' WHERE tag = 'a'",
            "UPDATE tags SET tag = 'a' WHERE tag = 'c'",
            "UPDATE tags SET tag = 'c' WHERE tag = 'x'",
        ],
        &[
            "UPDATE tags SET tag = 'x' WHERE tag = 'a'",
            "UPDATE tags SET n = 9 WHERE tag = 'c'",
            "UPDATE tags SET tag = 'a' WHERE tag = 'c'",
        ],
        &[
            "DELETE FROM tags WHERE tag = 'a'",
            "UPDATE tags SET tag = 'a' WHERE tag = 'c'",
            "UPDATE tags SET tag = 'c' WHERE tag = 'a'",
        ],
    ];
    for way in ways {
        for removed in ["a", "c"] {
            let world = World::new(59);
            let mut hub = Vec::new();
            let mut peers = peers_in(&world, 2, NOTED, noted).await;
            peers[0]
                .run("INSERT INTO tags (tag, n) VALUES ('a', 1), ('c', 3)")
                .await;
            settle(&mut peers, &mut hub).await;
            world.later(5);
            peers[1]
                .run(&format!("DELETE FROM tags WHERE tag = '{removed}'"))
                .await;
            peers[1].push(&mut hub).await;
            world.later(5);
            for sql in way {
                peers[0].run(sql).await;
            }
            let read = "SELECT tag || ' ' || n FROM tags ORDER BY 1";
            let written = peers[0].lines(read).await;
            assert!(!written.is_empty());
            peers[0].checking = false;
            settle(&mut peers, &mut hub).await;
            let shown = same_everywhere(&mut peers, read).await;
            assert_eq!(shown, written, "{way:?}, {removed} removed elsewhere");
        }
    }
}

// Further configurations: a registry that changes between installs.

fn without_status() -> Registry {
    let mut collections = library().collections().to_vec();
    for c in &mut collections {
        c.fields.retain(|f| f.name != "status");
    }
    Registry::new(collections).unwrap()
}

/// Every table of `conn` in the main and temporary schemas, the kernel's and `sqlite_sequence`
/// among them, with its rows, every object's definition, and the user version.
async fn dump(conn: &mut SqliteConnection) -> Vec<String> {
    let mut out = Vec::new();
    for schema in ["main", "temp"] {
        let objects: Vec<(String, String, Option<String>)> = sqlx::query_as(AssertSqlSafe(
            format!("SELECT type, name, sql FROM {schema}.sqlite_master ORDER BY type, name"),
        ))
        .fetch_all(&mut *conn)
        .await
        .unwrap();
        for (kind, name, sql) in objects {
            out.push(format!(
                "{schema} {kind} {name} {}",
                sql.unwrap_or_default()
            ));
            if kind != "table" {
                continue;
            }
            let mut rows: Vec<String> =
                support::rows(conn, &format!("SELECT * FROM {schema}.\"{name}\""), &[])
                    .await
                    .iter()
                    .map(|row| format!("{schema}.{name} {row:?}"))
                    .collect();
            rows.sort();
            out.extend(rows);
        }
    }
    let version: i64 = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    out.push(format!("user_version {version}"));
    out
}

/// A change of registry that is not purely additive is refused with a registry error, by an
/// install and by a collect, and leaves the database as it was.
async fn change_refused(peer: &mut Peer, registry: fn() -> Registry) {
    change_refused_as(peer, registry, |e| matches!(e, Error::Registry(_))).await;
}

async fn change_refused_as(peer: &mut Peer, registry: fn() -> Registry, is: fn(&Error) -> bool) {
    let before = dump(&mut peer.conn).await;
    let installed = Replica::new(registry()).install(&mut peer.conn).await;
    assert_eq!(
        dump(&mut peer.conn).await,
        before,
        "install answered {installed:?}"
    );
    assert!(
        matches!(&installed, Err(e) if is(e)),
        "install answered {installed:?}"
    );
    let collected = Replica::new(registry()).collect(&mut peer.conn).await;
    assert_eq!(
        dump(&mut peer.conn).await,
        before,
        "collect answered {collected:?}"
    );
    assert!(
        matches!(&collected, Err(e) if is(e)),
        "collect answered {collected:?}"
    );
}

#[tokio::test]
async fn a_registry_lacking_a_field_the_installed_one_has_is_refused() {
    let world = World::new(30);
    let mut hub = Vec::new();
    let mut peers = shelved(&world, &mut hub).await;
    peers[0].run("UPDATE books SET status = 'new'").await;
    change_refused_as(&mut peers[0], without_status, |e| {
        matches!(e, Error::NewerRegistry { collection, field }
            if collection == "books" && field == "status")
    })
    .await;
}

#[tokio::test]
async fn a_plain_field_that_becomes_a_reference_is_refused() {
    let world = World::new(32);
    let mut peers = peers_in(&world, 1, SHELF_REFS, plain_shelf).await;
    peers[0]
        .run("INSERT INTO shelves (id, name) VALUES (5, 'S')")
        .await;
    peers[0]
        .run("INSERT INTO books (title, shelf) VALUES ('A', 5)")
        .await;
    peers[0].push(&mut Vec::new()).await;
    change_refused(&mut peers[0], referring_shelf).await;
}

const SHELF_REFS: &[&str] = &[
    "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT)",
    "CREATE TABLE books (
        id INTEGER PRIMARY KEY,
        title TEXT,
        shelf INTEGER REFERENCES shelves(id) ON DELETE SET NULL)",
];

fn plain_shelf() -> Registry {
    Registry::new(vec![
        Collection::minted("shelves", "shelves", "id").field("name"),
        Collection::minted("books", "books", "id")
            .field("title")
            .field("shelf"),
    ])
    .unwrap()
}

fn referring_shelf() -> Registry {
    Registry::new(vec![
        Collection::minted("shelves", "shelves", "id").field("name"),
        Collection::minted("books", "books", "id")
            .field("title")
            .reference("shelf", "shelves"),
    ])
    .unwrap()
}

/// A reference declared plain, or to another collection, is refused as a plain field declared a
/// reference is; a field retired meanwhile is still held to what it was; and a registry that
/// only adds a field, a reference or a collection installs.
#[tokio::test]
async fn a_field_keeps_its_kind_through_every_registry_and_what_is_added_installs() {
    fn plain_again() -> Registry {
        plain_shelf()
    }
    fn to_books() -> Registry {
        Registry::new(vec![
            Collection::minted("shelves", "shelves", "id").field("name"),
            Collection::minted("books", "books", "id")
                .field("title")
                .reference("shelf", "books"),
        ])
        .unwrap()
    }
    fn retired() -> Registry {
        Registry::new(vec![
            Collection::minted("shelves", "shelves", "id").field("name"),
            Collection::minted("books", "books", "id").field("title"),
        ])
        .unwrap()
        .retire("books", "shelf")
        .unwrap()
    }
    fn wider(shelf_refers: bool) -> Registry {
        let books = Collection::minted("books", "books", "id").field("title");
        let books = if shelf_refers {
            books.reference("shelf", "shelves")
        } else {
            books.field("shelf")
        };
        Registry::new(vec![
            Collection::minted("shelves", "shelves", "id")
                .field("name")
                .field("room"),
            books.reference("beside", "shelves"),
            Collection::minted("rooms", "rooms", "id").field("name"),
        ])
        .unwrap()
    }
    let schema = &[
        "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT, room TEXT)",
        "CREATE TABLE books (
            id INTEGER PRIMARY KEY,
            title TEXT,
            shelf INTEGER REFERENCES shelves(id) ON DELETE SET NULL,
            beside INTEGER REFERENCES shelves(id) ON DELETE SET NULL)",
        "CREATE TABLE rooms (id INTEGER PRIMARY KEY, name TEXT)",
    ];
    let world = World::new(55);
    let mut peers = peers_in(&world, 1, schema, referring_shelf).await;
    let peer = &mut peers[0];
    peer.run("INSERT INTO shelves (id, name) VALUES (5, 'S')")
        .await;
    peer.run("INSERT INTO books (title, shelf) VALUES ('A', 5)")
        .await;
    peer.push(&mut Vec::new()).await;
    change_refused(peer, plain_again).await;
    change_refused(peer, to_books).await;
    peer.upgrade(retired()).await;
    change_refused(peer, plain_again).await;
    peer.checking = false;
    peer.upgrade(wider(true)).await;
    change_refused(peer, || wider(false)).await;
}

/// A database whose kernel tables record no shape, as an earlier build left them, is held to
/// none until an install records the registry's.
#[tokio::test]
async fn a_database_that_records_no_shape_is_held_to_the_next_one_installed() {
    let world = World::new(56);
    let mut peers = peers_in(&world, 1, SHELF_REFS, plain_shelf).await;
    let peer = &mut peers[0];
    peer.run("INSERT INTO shelves (id, name) VALUES (5, 'S')")
        .await;
    peer.push(&mut Vec::new()).await;
    peer.run("DELETE FROM fongo_meta WHERE key LIKE 'shape:%'")
        .await;
    peer.checking = false;
    peer.upgrade(referring_shelf()).await;
    change_refused(peer, plain_shelf).await;
}

#[tokio::test]
async fn a_reference_that_becomes_an_owner_is_refused() {
    fn notes(owned: bool) -> Registry {
        let notes = Collection::minted("notes", "notes", "id").field("body");
        let notes = if owned {
            notes.owner("book_id", "books")
        } else {
            notes.reference("book_id", "books")
        };
        Registry::new(vec![
            Collection::minted("books", "books", "id").field("title"),
            notes,
        ])
        .unwrap()
    }
    let schema = &[
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)",
        "CREATE TABLE notes (
            id INTEGER PRIMARY KEY,
            book_id INTEGER REFERENCES books(id) ON DELETE CASCADE,
            body TEXT)",
    ];
    let world = World::new(33);
    let mut peers = peers_in(&world, 1, schema, || notes(false)).await;
    peers[0]
        .run("INSERT INTO books (id, title) VALUES (1, 'A')")
        .await;
    peers[0]
        .run("INSERT INTO notes (book_id, body) VALUES (1, 'n')")
        .await;
    peers[0].push(&mut Vec::new()).await;
    change_refused(&mut peers[0], || notes(true)).await;
}

/// Plain to owner, owner to plain, minted to natural and natural to minted are each refused:
/// what a replica moves off a dying member and what it counts as a sign of a shared node are
/// read from these, so they read alike under every registry.
#[tokio::test]
async fn a_field_that_would_stay_on_its_row_under_one_registry_and_not_another_is_refused() {
    fn shelved(owned: bool) -> Registry {
        let books = Collection::minted("books", "books", "id").field("title");
        let books = if owned {
            books.owner("shelf", "shelves")
        } else {
            books.field("shelf")
        };
        Registry::new(vec![
            Collection::minted("shelves", "shelves", "id").field("name"),
            books,
        ])
        .unwrap()
    }
    fn codes(natural: bool) -> Registry {
        let codes = if natural {
            Collection::natural("codes", "codes", &["code"])
        } else {
            Collection::minted("codes", "codes", "id")
        };
        Registry::new(vec![codes.field("code").field("name")]).unwrap()
    }
    fn declared_otherwise(e: &Error) -> bool {
        matches!(e, Error::Registry(m) if m.starts_with("`books.shelf` was declared otherwise"))
    }
    fn keyed_otherwise(e: &Error) -> bool {
        matches!(e, Error::Registry(m) if m.starts_with("the key of `codes`"))
    }
    let schema = &[
        "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE TABLE books (
            id INTEGER PRIMARY KEY,
            title TEXT,
            shelf INTEGER REFERENCES shelves(id) ON DELETE CASCADE)",
        "CREATE TABLE codes (id INTEGER PRIMARY KEY, code TEXT NOT NULL UNIQUE, name TEXT)",
    ];
    let owner: [fn() -> Registry; 2] = [|| shelved(false), || shelved(true)];
    let key: [fn() -> Registry; 2] = [|| codes(false), || codes(true)];
    let cases = [
        (owner[0], owner[1], declared_otherwise as fn(&Error) -> bool),
        (owner[1], owner[0], declared_otherwise),
        (key[0], key[1], keyed_otherwise),
        (key[1], key[0], keyed_otherwise),
    ];
    for (seed, (was, now, is)) in (77..).zip(cases) {
        let world = World::new(seed);
        let mut peers = peers_in(&world, 1, schema, was).await;
        for row in [
            "INSERT INTO shelves (id, name) VALUES (1, 'S')",
            "INSERT INTO books (title, shelf) VALUES ('A', 1)",
            "INSERT INTO codes (code, name) VALUES ('c', 'n')",
        ] {
            peers[0].run(row).await;
        }
        peers[0].push(&mut Vec::new()).await;
        change_refused_as(&mut peers[0], now, is).await;
    }
}

#[tokio::test]
async fn an_identity_added_later_joins_rows_that_already_share_it() {
    let schema = &["CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, isbn TEXT)"];
    fn books(identity: bool) -> Registry {
        let books = Collection::minted("books", "books", "id")
            .field("title")
            .field("isbn");
        let books = if identity {
            books.identity(&["isbn"])
        } else {
            books
        };
        Registry::new(vec![books]).unwrap()
    }
    let world = World::new(34);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, schema, || books(false)).await;
    peers[0]
        .run("INSERT INTO books (title, isbn) VALUES ('C0', '9')")
        .await;
    world.later(5);
    peers[1]
        .run("INSERT INTO books (title, isbn) VALUES ('C1', '9')")
        .await;
    settle(&mut peers, &mut hub).await;
    // One connection also has a scratch view named after SQLite's
    // table function for enumerating declared collections.
    peers[0].run("CREATE TABLE json_each (value TEXT)").await;
    peers[0]
        .run("CREATE TEMP VIEW json_each AS SELECT 1 AS value")
        .await;
    for peer in &mut peers {
        peer.checking = false;
        peer.upgrade(books(true)).await;
    }
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, "SELECT title FROM books").await,
        ["C1"]
    );
}

/// A database that records no shape does not say which identities it knew: the install that
/// first records one joins the rows that share any the registry declares.
#[tokio::test]
async fn an_identity_added_over_a_database_that_records_no_shape_joins_rows() {
    let schema = &["CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, isbn TEXT)"];
    fn books(identity: bool) -> Registry {
        let books = Collection::minted("books", "books", "id")
            .field("title")
            .field("isbn");
        let books = if identity {
            books.identity(&["isbn"])
        } else {
            books
        };
        Registry::new(vec![books]).unwrap()
    }
    let world = World::new(62);
    let mut hub = Vec::new();
    let mut peers = peers_in(&world, 2, schema, || books(false)).await;
    peers[0]
        .run("INSERT INTO books (title, isbn) VALUES ('C0', '9')")
        .await;
    world.later(5);
    peers[1]
        .run("INSERT INTO books (title, isbn) VALUES ('C1', '9')")
        .await;
    settle(&mut peers, &mut hub).await;
    for peer in &mut peers {
        peer.run("DELETE FROM fongo_meta WHERE key LIKE 'shape:%'")
            .await;
        peer.upgrade(books(true)).await;
    }
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, "SELECT title FROM books").await,
        ["C1"]
    );
    for peer in &mut peers {
        peer.upgrade(books(true)).await;
        assert!(peer.push(&mut Vec::new()).await.is_empty());
    }
}

/// A minted collection stays minted, though its key column may take another name: its rows are
/// known by their ids, not by the column's name.
#[tokio::test]
async fn a_minted_key_may_be_renamed_and_never_made_natural() {
    fn minted(column: &str) -> Registry {
        Registry::new(vec![
            Collection::minted("items", "items", column)
                .field("code")
                .field("title"),
        ])
        .unwrap()
    }
    fn natural() -> Registry {
        Registry::new(vec![
            Collection::natural("items", "items", &["code"])
                .field("code")
                .field("title"),
        ])
        .unwrap()
    }
    let schema =
        &["CREATE TABLE items (id INTEGER PRIMARY KEY, code TEXT NOT NULL UNIQUE, title TEXT)"];
    let world = World::new(57);
    let mut peers = peers_in(&world, 1, schema, || minted("id")).await;
    let peer = &mut peers[0];
    peer.run("INSERT INTO items (id, code, title) VALUES (1, 'X', 'a')")
        .await;
    let mut hub = Vec::new();
    peer.push(&mut hub).await;
    change_refused(peer, natural).await;
    peer.replica.suspend(&mut peer.conn).await.unwrap();
    sqlx::query("ALTER TABLE items RENAME COLUMN id TO item_id")
        .execute(&mut peer.conn)
        .await
        .unwrap();
    let renamed = Replica::new(minted("item_id"));
    renamed
        .resume(&mut peer.conn, fongo_sync_sqlite::Resume::Send)
        .await
        .unwrap();
    sqlx::query("UPDATE items SET title = 'b' WHERE item_id = 1")
        .execute(&mut peer.conn)
        .await
        .unwrap();
    renamed.collect(&mut peer.conn).await.unwrap();
    let sent = renamed.outbox(&mut peer.conn, u32::MAX).await.unwrap();
    assert!(
        sent.changes
            .iter()
            .any(|c| c.field == "title" && c.gid == hub[0].gid),
        "{:?}",
        sent.changes
    );
}

#[tokio::test]
async fn a_natural_key_that_gains_a_field_is_refused() {
    fn marks(key: &[&str]) -> Registry {
        Registry::new(vec![
            Collection::natural("marks", "marks", key)
                .field("code")
                .field("kind")
                .field("label"),
        ])
        .unwrap()
    }
    let schema = &["CREATE TABLE marks (
        code TEXT NOT NULL UNIQUE, kind TEXT NOT NULL, label TEXT, PRIMARY KEY (code, kind))"];
    let world = World::new(36);
    let mut peers = peers_in(&world, 1, schema, || marks(&["code"])).await;
    peers[0]
        .run("INSERT INTO marks VALUES ('x', 'a', 'one')")
        .await;
    peers[0].push(&mut Vec::new()).await;
    change_refused(&mut peers[0], || marks(&["code", "kind"])).await;
}

// A trigger of the application's on one synced table that writes another only what the kernel
// writes there itself when it applies the same change, and a column that is not synced.

const FILED: &[&str] = &[
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, isbn TEXT UNIQUE)",
    "CREATE TABLE files (
        id INTEGER PRIMARY KEY,
        book_id INTEGER,
        sha TEXT NOT NULL,
        loose_since INTEGER)",
    "CREATE UNIQUE INDEX files_book_sha ON files (book_id, sha)",
    "CREATE TABLE device (n INTEGER)",
    "CREATE TRIGGER files_loose AFTER DELETE ON books BEGIN
        UPDATE files SET book_id = NULL, loose_since = (SELECT n FROM device)
         WHERE book_id = OLD.id; END",
];

fn filed() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("isbn")
            .identity(&["isbn"]),
        Collection::minted("files", "files", "id")
            .reference("book_id", "books")
            .field("sha")
            .identity(&["book_id", "sha"]),
    ])
    .unwrap()
}

const FILED_ROWS: &str = "
    SELECT 'book ' || title FROM books
    UNION ALL SELECT 'file ' || f.sha || ' of ' || COALESCE(b.title, '-')
      FROM files f LEFT JOIN books b ON b.id = f.book_id
    ORDER BY 1";

/// Three replicas, each with its own value for the column the trigger also sets, which is not
/// synced. Book `A` holds file `x` and book `B` file `y`, everywhere.
async fn filed_peers(world: &World, hub: &mut Vec<Change>) -> Vec<Peer> {
    let mut peers = peers_in(world, 3, FILED, filed).await;
    for (i, peer) in peers.iter_mut().enumerate() {
        peer.run(&format!("INSERT INTO device VALUES ({})", 100 + i))
            .await;
    }
    for sql in [
        "INSERT INTO books (id, title) VALUES (1, 'A'), (2, 'B')",
        "INSERT INTO files (book_id, sha) VALUES (1, 'x'), (2, 'y')",
    ] {
        peers[0].run(sql).await;
    }
    settle(&mut peers, hub).await;
    world.later(5);
    peers
}

fn brief(changes: &[Change]) -> Vec<String> {
    let mut out: Vec<String> = changes
        .iter()
        .map(|c| match &c.value {
            fongo_sync_sqlite::core::Value::Ref(_) => format!("{} {} a row", c.collection, c.field),
            value => format!("{} {} {value:?}", c.collection, c.field),
        })
        .collect();
    out.sort();
    out
}

const LOOSE: &str = "SELECT sha || ' ' || COALESCE(loose_since, '-') FROM files ORDER BY 1";

/// Gives `peer` each of `changes` alone and twice over, last first.
async fn backwards_twice(peer: &mut Peer, changes: &[Change]) {
    for one in changes.iter().rev() {
        peer.apply(std::slice::from_ref(one)).await;
        peer.apply(std::slice::from_ref(one)).await;
    }
}

/// Every replica has sent all it has to send.
async fn nothing_more_to_send(peers: &mut [Peer]) {
    for (i, peer) in peers.iter_mut().enumerate() {
        let more = peer.push(&mut Vec::new()).await;
        assert!(more.is_empty(), "peer {i} sends {:?}", brief(&more));
    }
}

/// The deletion is all that is sent. The trigger clears the reference once the book is gone, which
/// is what `ON DELETE SET NULL` does, so the NULL is no edit of its own: every replica reads a
/// reference to a deleted row as NULL, whether or not it has a trigger that would clear it.
#[tokio::test]
async fn what_a_trigger_writes_with_the_application_s_delete_is_sent_once() {
    let world = World::new(71);
    let mut hub = Vec::new();
    let mut peers = filed_peers(&world, &mut hub).await;
    peers[2].run("DROP TRIGGER files_loose").await;
    peers[0].run("DELETE FROM books WHERE title = 'A'").await;
    let sent = peers[0].push(&mut hub).await;
    assert_eq!(brief(&sent), ["books $deleted Int(1)"]);
    peers[1].apply(&sent).await;
    backwards_twice(&mut peers[2], &sent).await;
    // The row itself holds NULL, not an id that names nothing.
    for (i, peer) in peers.iter_mut().enumerate() {
        assert_eq!(
            peer.lines("SELECT sha || ' ' || (book_id IS NULL) FROM files ORDER BY 1")
                .await,
            ["x 1", "y 0"],
            "peer {i}"
        );
    }
    nothing_more_to_send(&mut peers).await;
    assert_eq!(
        same_everywhere(&mut peers, FILED_ROWS).await,
        ["book B", "file x of -", "file y of B"]
    );
    // The kernel clears a reference to a row before it removes the row, so the trigger finds
    // nothing to write on a replica the deletion is delivered to.
    assert_eq!(peers[0].lines(LOOSE).await, ["x 100", "y -"]);
    for peer in &mut peers[1..] {
        assert_eq!(peer.lines(LOOSE).await, ["x -", "y -"]);
    }
}

#[tokio::test]
async fn a_delete_delivered_alone_clears_what_the_trigger_would() {
    let world = World::new(74);
    let mut hub = Vec::new();
    let mut peers = filed_peers(&world, &mut hub).await;
    peers[0].run("DELETE FROM books WHERE title = 'A'").await;
    let sent = peers[0].push(&mut hub).await;
    let deletion: Vec<Change> = sent
        .iter()
        .filter(|c| c.collection == "books")
        .cloned()
        .collect();
    peers[1].apply(&deletion).await;
    assert_eq!(
        peers[1].lines(FILED_ROWS).await,
        ["book B", "file x of -", "file y of B"]
    );
    assert!(peers[1].push(&mut Vec::new()).await.is_empty());
    peers[1].apply(&sent).await;
    peers[2].apply(&sent).await;
    nothing_more_to_send(&mut peers).await;
    same_everywhere(&mut peers, FILED_ROWS).await;
}

#[tokio::test]
async fn a_delete_applied_over_a_row_not_yet_sent_that_names_the_deleted_row_converges() {
    let world = World::new(72);
    let mut hub = Vec::new();
    let mut peers = filed_peers(&world, &mut hub).await;
    peers[1]
        .run("INSERT INTO files (book_id, sha) SELECT id, 'z' FROM books WHERE title = 'A'")
        .await;
    peers[0].run("DELETE FROM books WHERE title = 'A'").await;
    let deleted = peers[0].push(&mut hub).await;
    world.later(5);
    peers[1].apply(&deleted).await;
    let filed = peers[1].push(&mut hub).await;
    assert_eq!(
        brief(&filed),
        [
            "files $deleted Int(0)",
            "files book_id a row",
            "files sha Text(\"z\")"
        ]
    );
    peers[0].apply(&filed).await;
    let both: Vec<Change> = deleted.iter().chain(&filed).cloned().collect();
    backwards_twice(&mut peers[2], &both).await;
    nothing_more_to_send(&mut peers).await;
    assert_eq!(
        same_everywhere(&mut peers, FILED_ROWS).await,
        ["book B", "file x of -", "file y of B", "file z of -"]
    );
}

#[tokio::test]
async fn a_row_removed_as_one_with_another_keeps_what_named_it_from_the_trigger() {
    let world = World::new(73);
    let mut hub = Vec::new();
    let mut peers = filed_peers(&world, &mut hub).await;
    let mut sent = Vec::new();
    for (i, peer) in peers.iter_mut().enumerate().take(2) {
        peer.run(&format!(
            "INSERT INTO books (title, isbn) VALUES ('C{i}', 'i')"
        ))
        .await;
        peer.run(&format!(
            "INSERT INTO files (book_id, sha) SELECT id, 'c{i}' FROM books WHERE isbn = 'i'"
        ))
        .await;
        world.later(5);
        sent.push(peer.push(&mut hub).await);
    }
    let (first, second) = (sent[0].clone(), sent[1].clone());
    peers[0].apply(&second).await;
    peers[1].apply(&first).await;
    let both: Vec<Change> = first.iter().chain(&second).cloned().collect();
    backwards_twice(&mut peers[2], &both).await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, FILED_ROWS).await,
        [
            "book A",
            "book B",
            "book C1",
            "file c0 of C1",
            "file c1 of C1",
            "file x of A",
            "file y of B"
        ]
    );
    for peer in &mut peers {
        assert_eq!(peer.lines(LOOSE).await, ["c0 -", "c1 -", "x -", "y -"]);
    }
}

/// RAISE(ROLLBACK) returns the same extended error code as RAISE(ABORT),
/// but it removes the transaction that protects every subsequent write.
#[tokio::test]
async fn a_trigger_rollback_stops_apply_before_any_autocommit_writes() {
    let world = World::new(5);
    let mut peers = peers_in(&world, 2, ITEMS, items).await;
    peers[0]
        .run("INSERT INTO items VALUES (1, 'a', 'one'), (2, 'b', 'two')")
        .await;
    let changes = peers[0].push(&mut Vec::new()).await;
    let receiver = &mut peers[1];
    receiver
        .run(
            "CREATE TRIGGER stop_apply BEFORE INSERT ON items
        BEGIN SELECT RAISE(ROLLBACK, 'cancel import'); END",
        )
        .await;
    let before = dump(&mut receiver.conn).await;
    let error = receiver
        .replica
        .apply(&mut receiver.conn, &changes)
        .await
        .unwrap_err();
    let after = dump(&mut receiver.conn).await;
    let added: Vec<_> = after.iter().filter(|line| !before.contains(line)).collect();
    assert!(
        after == before,
        "writes survived rollback: {added:?}, {error:?}"
    );
    assert!(
        matches!(
            error,
            Error::Sqlite {
                code: ffi::SQLITE_CONSTRAINT_TRIGGER,
                ..
            }
        ),
        "{error:?}"
    );
    receiver.run("DROP TRIGGER stop_apply").await;
    let applied = receiver.apply(&changes).await;
    assert!(applied.held.is_empty());
    assert_eq!(
        same_everywhere(&mut peers, ITEM_ROWS).await,
        ["a one", "b two"]
    );
}

/// A merge can encounter a rollback while repointing rows outside the registry,
/// before the DELETE that would give up the second record.
#[tokio::test]
async fn a_trigger_rollback_while_repointing_stops_the_merge() {
    let mut peer = Peer::new(
        &[
            ITEMS[0],
            "CREATE TABLE pins (item_id INTEGER REFERENCES items(id))",
        ],
        Registry::new(vec![
            Collection::minted("items", "items", "id")
                .field("code")
                .field("title")
                .local_dependent("pins", "item_id"),
        ])
        .unwrap(),
    )
    .await;
    peer.run("INSERT INTO items VALUES (1, 'a', 'one'), (2, 'b', 'two')")
        .await;
    peer.run("INSERT INTO pins VALUES (2)").await;
    peer.push(&mut Vec::new()).await;
    for (when, action) in [("BEFORE", "ROLLBACK"), ("AFTER", "FAIL")] {
        peer.run(&format!(
            "CREATE TRIGGER stop_move {when} UPDATE ON pins
             BEGIN SELECT RAISE({action}, 'cancel move'); END"
        ))
        .await;
        let before = dump(&mut peer.conn).await;
        let error = peer
            .replica
            .declare_same(&mut peer.conn, "items", "[1]", "[2]")
            .await
            .unwrap_err();
        assert!(
            matches!(
                error,
                Error::Sqlite {
                    code: ffi::SQLITE_CONSTRAINT_TRIGGER,
                    ..
                }
            ),
            "{error:?}"
        );
        assert_eq!(dump(&mut peer.conn).await, before);
        peer.run("DROP TRIGGER stop_move").await;
    }
    let merged = peer
        .replica
        .declare_same(&mut peer.conn, "items", "[1]", "[2]")
        .await
        .unwrap();
    assert!(merged.held.is_empty());
    assert_eq!(peer.int("SELECT item_id FROM pins").await, 1);
    assert_eq!(peer.int("SELECT count(*) FROM items").await, 1);
}

/// Two items declared one, while rows name the one given up that no merge moves as a write of
/// their own: a row of a table outside the registry, and a synced row not collected, as it cannot
/// be sent. Where moving either fails in a trigger, the declaration ends with that error, which
/// says what table was being written and names the row given up.
#[tokio::test]
async fn a_move_that_ends_a_merge_names_the_table_and_the_row_given_up() {
    let mut peer = Peer::new(
        &[
            ITEMS[0],
            "CREATE TABLE pins (item_id INTEGER REFERENCES items(id))",
            "CREATE TABLE notes (id INTEGER PRIMARY KEY, item_id INTEGER REFERENCES items(id), body TEXT)",
        ],
        Registry::new(vec![
            Collection::minted("items", "items", "id")
                .field("code")
                .field("title")
                .local_dependent("pins", "item_id"),
            Collection::minted("notes", "notes", "id")
                .reference("item_id", "items")
                .field("body"),
        ])
        .unwrap(),
    )
    .await;
    for sql in [
        "INSERT INTO items VALUES (1, 'a', 'one'), (2, 'b', 'two')",
        "INSERT INTO pins VALUES (2)",
        "INSERT INTO notes VALUES (1, 2, CAST(x'ff' AS TEXT))",
    ] {
        peer.run(sql).await;
    }
    peer.replica.collect(&mut peer.conn).await.unwrap();
    let given_up = peer.gid("items", 2).await;
    for table in ["pins", "notes"] {
        peer.run(&format!(
            "CREATE TRIGGER stop_move AFTER UPDATE ON {table}
             BEGIN SELECT RAISE(FAIL, 'cancel move'); END"
        ))
        .await;
        let error = peer
            .replica
            .declare_same(&mut peer.conn, "items", "[1]", "[2]")
            .await
            .unwrap_err();
        let Error::Sqlite { code, message } = &error else {
            panic!("{table}: {error:?}");
        };
        assert_eq!(*code, ffi::SQLITE_CONSTRAINT_TRIGGER, "{message}");
        for part in [
            "cancel move",
            &format!("`{table}`"),
            "`items`",
            &given_up.to_hex(),
        ] {
            assert!(message.contains(part), "{table}, {part}: {message}");
        }
        let found = peer
            .replica
            .key_for_gid(&mut peer.conn, "items", given_up)
            .await;
        assert_eq!(found.unwrap().as_deref(), Some("[2]"), "{table}");
        peer.run("DROP TRIGGER stop_move").await;
    }
    peer.replica
        .declare_same(&mut peer.conn, "items", "[1]", "[2]")
        .await
        .unwrap();
    for table in ["pins", "notes"] {
        let named = peer.int(&format!("SELECT item_id FROM {table}")).await;
        assert_eq!(named, 1, "{table}");
    }
}

#[tokio::test]
async fn a_unique_constraint_rollback_ends_the_callers_transaction() {
    let world = World::new(5);
    let mut peers = peers_in(&world, 2, &[
        "CREATE TABLE items (id INTEGER PRIMARY KEY, code TEXT UNIQUE ON CONFLICT ROLLBACK, title TEXT)",
    ], items).await;
    peers[0]
        .run("INSERT INTO items VALUES (1, 'a', 'theirs')")
        .await;
    let changes = peers[0].push(&mut Vec::new()).await;
    let receiver = &mut peers[1];
    let before = dump(&mut receiver.conn).await;
    receiver.run("BEGIN IMMEDIATE").await;
    receiver
        .run("INSERT INTO items VALUES (1, 'a', 'ours')")
        .await;
    let error = receiver
        .replica
        .apply(&mut receiver.conn, &changes)
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            Error::Sqlite {
                code: ffi::SQLITE_CONSTRAINT_UNIQUE,
                ..
            }
        ),
        "{error:?}"
    );
    assert_eq!(dump(&mut receiver.conn).await, before);
    receiver.run("BEGIN IMMEDIATE").await;
    let applied = receiver.apply(&changes).await;
    receiver.run("COMMIT").await;
    assert!(applied.held.is_empty());
    assert_eq!(same_everywhere(&mut peers, ITEM_ROWS).await, ["a theirs"]);
}

/// FAIL keeps writes that SQLite made before the trigger raised the error.
/// Those writes must never commit without the matching image and mapping.
#[tokio::test]
async fn an_after_trigger_failure_cannot_commit_a_partial_apply() {
    for (operation, sql, expected) in [
        (
            "INSERT",
            "INSERT INTO items VALUES (2, 'b', 'new')",
            vec!["a old", "b new"],
        ),
        ("UPDATE", "UPDATE items SET title = 'new'", vec!["a new"]),
        ("DELETE", "DELETE FROM items", vec![]),
    ] {
        let world = World::new(5);
        let mut peers = peers_in(&world, 2, ITEMS, items).await;
        peers[0]
            .run("INSERT INTO items VALUES (1, 'a', 'old')")
            .await;
        let mut hub = Vec::new();
        settle(&mut peers, &mut hub).await;
        world.later(5);
        peers[0].run(sql).await;
        let changes = peers[0].push(&mut hub).await;
        let receiver = &mut peers[1];
        receiver
            .run(&format!(
                "CREATE TRIGGER stop_write AFTER {operation} ON items
            BEGIN SELECT RAISE(FAIL, 'partial write'); END"
            ))
            .await;
        let before = dump(&mut receiver.conn).await;
        let result = receiver.replica.apply(&mut receiver.conn, &changes).await;
        assert_eq!(
            receiver.lines(ITEM_ROWS).await,
            ["a old"],
            "{operation}: {result:?}"
        );
        assert!(
            matches!(
                result,
                Err(Error::Sqlite {
                    code: ffi::SQLITE_CONSTRAINT_TRIGGER,
                    ..
                })
            ),
            "{result:?}"
        );
        assert_eq!(dump(&mut receiver.conn).await, before);
        receiver.run("DROP TRIGGER stop_write").await;
        assert!(receiver.apply(&changes).await.held.is_empty());
        assert_eq!(same_everywhere(&mut peers, ITEM_ROWS).await, expected);
    }
}

/// A BEFORE trigger can change another table without changing the target.
/// The caller's earlier work must survive the rollback to the replica's savepoint.
#[tokio::test]
async fn a_failing_trigger_cannot_leak_side_effects_into_the_callers_transaction() {
    let world = World::new(5);
    let mut peers = peers_in(&world, 2, ITEMS, items).await;
    peers[0]
        .run("INSERT INTO items VALUES (1, 'a', 'one')")
        .await;
    let changes = peers[0].push(&mut Vec::new()).await;
    let receiver = &mut peers[1];
    receiver.run("CREATE TABLE audit (entry TEXT)").await;
    receiver
        .run(
            "CREATE TRIGGER check_write BEFORE INSERT ON items BEGIN
                      INSERT INTO audit VALUES ('attempt');
                      SELECT RAISE(FAIL, 'stop');
                  END",
        )
        .await;
    receiver.run("BEGIN IMMEDIATE").await;
    receiver.run("INSERT INTO audit VALUES ('caller')").await;
    let before = dump(&mut receiver.conn).await;
    let error = receiver
        .replica
        .apply(&mut receiver.conn, &changes)
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            Error::Sqlite {
                code: ffi::SQLITE_CONSTRAINT_TRIGGER,
                ..
            }
        ),
        "{error:?}"
    );
    assert_eq!(dump(&mut receiver.conn).await, before);
    receiver.run("COMMIT").await;
    assert_eq!(receiver.lines("SELECT entry FROM audit").await, ["caller"]);
    receiver.run("DROP TRIGGER check_write").await;
    assert!(receiver.apply(&changes).await.held.is_empty());
    assert_eq!(same_everywhere(&mut peers, ITEM_ROWS).await, ["a one"]);
}

const RESTRICT: &str = "REFERENCES items(id) ON DELETE RESTRICT";
const CASCADE: &str = "REFERENCES items(id) ON DELETE CASCADE";
const REQUIRED: &str = "NOT NULL REFERENCES items(id) ON DELETE SET NULL";

/// Two tables this device keeps to itself name an item another device deletes, and one of them
/// refuses the delete with `code`. SQLite runs the actions of foreign keys one after another, so
/// the other can lose its row first. The whole delete is undone, and only the item waits.
async fn a_refused_delete_waits(loans: &str, history: &str, code: i32) {
    let world = World::new(5);
    let mut peers = peers_in(&world, 2, ITEMS, items).await;
    peers[0]
        .run("INSERT INTO items VALUES (1, 'a', 'old')")
        .await;
    let mut hub = Vec::new();
    settle(&mut peers, &mut hub).await;
    world.later(5);
    let receiver = &mut peers[1];
    for sql in [
        &format!("CREATE TABLE loans (item_id INTEGER {loans})"),
        &format!("CREATE TABLE history (item_id INTEGER {history})"),
        "INSERT INTO loans VALUES (1)",
        "INSERT INTO history VALUES (1)",
    ] {
        receiver.run(sql).await;
    }
    peers[0].run("DELETE FROM items").await;
    peers[0]
        .run("INSERT INTO items VALUES (2, 'b', 'new')")
        .await;
    peers[0].push(&mut hub).await;

    let receiver = &mut peers[1];
    // In a transaction of the caller's, as a client applies; the operations below make their own.
    receiver.run("BEGIN IMMEDIATE").await;
    let applied = receiver.pull(&hub).await;
    receiver.run("COMMIT").await;
    let reasons: Vec<_> = applied.held.iter().map(|h| h.reason).collect();
    assert_eq!(
        reasons,
        [Some(HeldReason::Sqlite { code })],
        "{loans}, {history}"
    );
    assert_eq!(receiver.lines(ITEM_ROWS).await, ["a old", "b new"]);
    for table in ["loans", "history"] {
        let kept = format!("SELECT count(*) FROM {table}");
        assert_eq!(receiver.int(&kept).await, 1, "{loans}, {history}: {table}");
    }

    // Each later operation tries the row again, whatever else it does.
    receiver
        .run("UPDATE items SET title = 'newer' WHERE code = 'b'")
        .await;
    assert_eq!(receiver.push(&mut hub).await.len(), 1);
    assert_eq!(receiver.apply(&[]).await.waiting, 1);
    for table in ["loans", "history"] {
        receiver.run(&format!("DELETE FROM {table}")).await;
    }
    assert_eq!(receiver.apply(&[]).await.waiting, 0);
    settle(&mut peers, &mut hub).await;
    assert_eq!(same_everywhere(&mut peers, ITEM_ROWS).await, ["b newer"]);
}

#[tokio::test]
async fn a_delete_one_table_restricts_after_another_cascaded_waits_until_it_is_let_go() {
    let code = ffi::SQLITE_CONSTRAINT_TRIGGER;
    a_refused_delete_waits(RESTRICT, CASCADE, code).await;
    a_refused_delete_waits(CASCADE, RESTRICT, code).await;
}

#[tokio::test]
async fn a_delete_setting_null_where_a_table_refuses_it_waits_until_it_is_let_go() {
    let code = ffi::SQLITE_CONSTRAINT_NOTNULL;
    a_refused_delete_waits(REQUIRED, CASCADE, code).await;
    a_refused_delete_waits(CASCADE, REQUIRED, code).await;
}

const DEFERRED: &str = "REFERENCES items(id) DEFERRABLE INITIALLY DEFERRED";

/// SQLite checks a deferred foreign key at COMMIT, long after the delete that broke it. The
/// kernel must find that delete, or the whole sync would fail for as long as the row is named.
#[tokio::test]
async fn a_delete_a_deferred_foreign_key_refuses_waits_until_it_is_let_go() {
    let code = ffi::SQLITE_CONSTRAINT_FOREIGNKEY;
    a_refused_delete_waits(DEFERRED, CASCADE, code).await;
    a_refused_delete_waits(CASCADE, DEFERRED, code).await;
}

/// A batch can break a deferred foreign key with one write and mend it with a later one, also
/// while another row of it is refused for one it leaves broken.
#[tokio::test]
async fn a_deferred_foreign_key_mended_within_the_batch_holds_nothing() {
    const SCHEMA: &[&str] = &[
        "CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT,
                              tag TEXT REFERENCES tags(name) DEFERRABLE INITIALLY DEFERRED)",
        "CREATE TABLE tags (name TEXT NOT NULL PRIMARY KEY)",
    ];
    fn registry() -> Registry {
        Registry::new(vec![
            Collection::minted("things", "things", "id")
                .field("name")
                .field("tag"),
            Collection::natural("tags", "tags", &["name"]).field("name"),
        ])
        .unwrap()
    }
    const ROWS: &str = "SELECT name || ' ' || COALESCE(tag, '-') FROM things
                        UNION ALL SELECT 'tag ' || name FROM tags ORDER BY 1";
    for blocked in [false, true] {
        let world = World::new(5);
        let mut peers = peers_in(&world, 2, SCHEMA, registry).await;
        peers[0]
            .run("INSERT INTO tags VALUES ('gone'), ('old')")
            .await;
        peers[0]
            .run("INSERT INTO things VALUES (1, 'one', 'old')")
            .await;
        let mut hub = Vec::new();
        settle(&mut peers, &mut hub).await;
        world.later(5);
        if blocked {
            peers[1]
                .run("CREATE TABLE pins (tag TEXT REFERENCES tags(name) DEFERRABLE INITIALLY DEFERRED)")
                .await;
            peers[1].run("INSERT INTO pins VALUES ('gone')").await;
        }
        for sql in [
            "INSERT INTO tags VALUES ('new')",
            "UPDATE things SET tag = 'new'",
            "INSERT INTO things VALUES (2, 'two', 'new')",
            "DELETE FROM tags WHERE name IN ('gone', 'old')",
        ] {
            peers[0].run(sql).await;
        }
        peers[0].push(&mut hub).await;
        let applied = peers[1].pull(&hub).await;
        let reasons: Vec<_> = applied.held.iter().map(|h| h.reason).collect();
        let rows = peers[1].lines(ROWS).await;
        if blocked {
            let code = ffi::SQLITE_CONSTRAINT_FOREIGNKEY;
            assert_eq!(reasons, [Some(HeldReason::Sqlite { code })]);
            assert_eq!(rows, ["one new", "tag gone", "tag new", "two new"]);
            peers[1].run("DELETE FROM pins").await;
            assert_eq!(peers[1].apply(&[]).await.waiting, 0);
        } else {
            assert_eq!(reasons, []);
        }
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, ROWS).await,
            ["one new", "tag new", "two new"]
        );
    }
}

/// SQLite says only whether any deferred foreign key is broken. Where the caller broke one
/// before the operation, no write of the kernel's is blamed for it.
#[tokio::test]
async fn a_deferred_violation_of_the_callers_holds_no_row() {
    let world = World::new(5);
    let mut peers = peers_in(&world, 2, ITEMS, items).await;
    peers[0]
        .run("INSERT INTO items VALUES (1, 'a', 'old')")
        .await;
    let mut hub = Vec::new();
    settle(&mut peers, &mut hub).await;
    world.later(5);
    peers[0].run("DELETE FROM items").await;
    peers[0].push(&mut hub).await;
    let receiver = &mut peers[1];
    receiver
        .run(&format!("CREATE TABLE loans (item_id INTEGER {DEFERRED})"))
        .await;
    receiver.run("BEGIN IMMEDIATE").await;
    receiver.run("INSERT INTO loans VALUES (7)").await;
    assert_eq!(receiver.pull(&hub).await.waiting, 0);
    receiver.run("DELETE FROM loans").await;
    receiver.run("COMMIT").await;
    settle(&mut peers, &mut hub).await;
    assert!(same_everywhere(&mut peers, ITEM_ROWS).await.is_empty());
}

const TAGS: &str = "CREATE TABLE tags (name TEXT NOT NULL PRIMARY KEY)";

/// Things name a tag in a plain field, the only way to name a row synced by its natural key.
fn tagged() -> Registry {
    Registry::new(vec![
        Collection::natural("tags", "tags", &["name"]).field("name"),
        Collection::minted("things", "things", "id")
            .field("name")
            .field("tag"),
    ])
    .unwrap()
}

const TAGGED_ROWS: &str = "SELECT name || ' ' || COALESCE(tag, '-') FROM things
                           UNION ALL SELECT 'tag ' || name FROM tags ORDER BY 1";

/// Two peers with tags `a` and `b` and a thing `old` under `a`, whose foreign key does `action`.
async fn tagged_peers(world: &World, hub: &mut Vec<Change>, action: &str) -> Vec<Peer> {
    let things = format!(
        "CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT, note TEXT,
                              tag TEXT REFERENCES tags(name) ON DELETE {action})"
    );
    let mut peers = peers_in(world, 2, &[TAGS, &things], tagged).await;
    peers[0].run("INSERT INTO tags VALUES ('a'), ('b')").await;
    peers[0]
        .run("INSERT INTO things (id, name, tag) VALUES (1, 'old', 'a')")
        .await;
    settle(&mut peers, hub).await;
    world.later(5);
    peers
}

/// One device deletes a tag while another files a new thing under it. SQLite must not remove or
/// change that thing where the delete arrives, unseen by the kernel.
#[tokio::test]
async fn a_deleted_natural_row_another_row_names_waits_until_it_is_let_go() {
    for (action, settled_by) in [
        ("CASCADE", "UPDATE things SET tag = 'b' WHERE name = 'new'"),
        ("CASCADE", "DELETE FROM things WHERE name = 'new'"),
        ("SET NULL", "UPDATE things SET tag = 'b' WHERE name = 'new'"),
        (
            "SET DEFAULT",
            "UPDATE things SET tag = 'b' WHERE name = 'new'",
        ),
    ] {
        let world = World::new(5);
        let mut hub = Vec::new();
        let mut peers = tagged_peers(&world, &mut hub, action).await;
        peers[0].run("DELETE FROM tags WHERE name = 'a'").await;
        peers[1]
            .run("INSERT INTO things (id, name, tag) VALUES (2, 'new', 'a')")
            .await;
        peers[0].push(&mut hub).await;
        let applied = peers[1].sync(&mut hub).await;
        let held: Vec<_> = applied
            .held
            .iter()
            .map(|h| (h.collection.as_str(), h.reason))
            .collect();
        assert_eq!(
            held,
            [("tags", Some(HeldReason::StillReferenced))],
            "{action}"
        );
        let kept = "SELECT count(*) FROM things WHERE name = 'new' AND tag = 'a'";
        assert_eq!(peers[1].int(kept).await, 1, "{action}");
        settle(&mut peers, &mut hub).await;
        world.later(5);

        peers[1].run(settled_by).await;
        settle(&mut peers, &mut hub).await;
        let mut expected = vec!["tag b"];
        if settled_by.starts_with("UPDATE") {
            expected.insert(0, "new b");
        }
        if action != "CASCADE" {
            expected.insert(1, "old -");
        }
        assert_eq!(
            same_everywhere(&mut peers, TAGGED_ROWS).await,
            expected,
            "{action}, {settled_by}"
        );
    }
}

/// What the deleting device's own cascade did arrives with the delete, so nothing waits.
#[tokio::test]
async fn a_natural_row_deleted_with_the_rows_that_name_it_holds_nothing() {
    for (action, expected) in [
        ("CASCADE", vec!["tag b"]),
        ("SET NULL", vec!["old -", "tag b"]),
    ] {
        let world = World::new(5);
        let mut hub = Vec::new();
        let mut peers = tagged_peers(&world, &mut hub, action).await;
        peers[0].run("DELETE FROM tags WHERE name = 'a'").await;
        peers[0].push(&mut hub).await;
        assert!(peers[1].pull(&hub).await.held.is_empty(), "{action}");
        settle(&mut peers, &mut hub).await;
        assert_eq!(same_everywhere(&mut peers, TAGGED_ROWS).await, expected);
    }
}

/// A table can name its own rows by their natural key. A row that names only itself is no reason
/// to wait, and a tree goes from its leaves up within one apply.
#[tokio::test]
async fn a_tree_of_natural_rows_is_deleted_whole_unless_another_device_added_to_it() {
    fn folders() -> Registry {
        Registry::new(vec![
            Collection::natural("folders", "folders", &["path"])
                .field("path")
                .field("parent"),
        ])
        .unwrap()
    }
    const SCHEMA: &[&str] = &["CREATE TABLE folders (path TEXT NOT NULL PRIMARY KEY,
                                   parent TEXT REFERENCES folders ON DELETE CASCADE)"];
    const ROWS: &str = "SELECT path FROM folders ORDER BY 1";
    for added in [false, true] {
        let world = World::new(5);
        let mut hub = Vec::new();
        let mut peers = peers_in(&world, 2, SCHEMA, folders).await;
        peers[0]
            .run("INSERT INTO folders VALUES ('a', 'a'), ('ab', 'a'), ('abc', 'ab'), ('abcd', 'abc')")
            .await;
        settle(&mut peers, &mut hub).await;
        world.later(5);
        if added {
            peers[1]
                .run("INSERT INTO folders VALUES ('abe', 'ab')")
                .await;
        }
        peers[0].run("DELETE FROM folders WHERE path = 'a'").await;
        peers[0].push(&mut hub).await;
        let held = peers[1].pull(&hub).await.held;
        if added {
            assert!(
                held.iter()
                    .all(|h| h.reason == Some(HeldReason::StillReferenced)),
                "{held:?}"
            );
            assert_eq!(peers[1].lines(ROWS).await, ["a", "ab", "abe"]);
            peers[1].run("DELETE FROM folders WHERE path = 'abe'").await;
        } else {
            assert!(held.is_empty(), "{held:?}");
        }
        settle(&mut peers, &mut hub).await;
        assert!(same_everywhere(&mut peers, ROWS).await.is_empty());
    }
}

/// A foreign key that would change only what this device keeps to itself, or that SQLite does not
/// enforce, loses nothing the kernel answers for.
#[tokio::test]
async fn a_foreign_key_that_changes_no_synced_row_holds_no_delete() {
    for (note, enforced) in [("tag", true), ("note", true), ("tag", false)] {
        let world = World::new(5);
        let mut hub = Vec::new();
        let things = format!(
            "CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT, note TEXT, tag TEXT,
                                  FOREIGN KEY ({note}) REFERENCES tags(name) ON DELETE SET NULL)"
        );
        let mut peers = peers_in(&world, 2, &[TAGS, &things], tagged).await;
        peers[0].run("INSERT INTO tags VALUES ('a')").await;
        settle(&mut peers, &mut hub).await;
        world.later(5);
        if !enforced {
            peers[1].run("PRAGMA foreign_keys = OFF").await;
        }
        peers[1]
            .run(&format!(
                "INSERT INTO things (name, {note}) VALUES ('new', 'a')"
            ))
            .await;
        peers[0].run("DELETE FROM tags").await;
        peers[0].push(&mut hub).await;
        let held = peers[1].pull(&hub).await.held.len();
        assert_eq!(held, usize::from(note == "tag" && enforced), "{note}");
    }
}

/// Shelves, and things each in a box that no registry names, so that only the device it is on knows
/// which shelf it stands on.
fn boxed() -> Registry {
    Registry::new(vec![
        Collection::minted("shelves", "shelves", "id").field("name"),
        Collection::natural("things", "things", &["name"])
            .field("name")
            .field("note")
            .field("box"),
    ])
    .unwrap()
}

const BOXED_ROWS: &str = "SELECT 'shelf ' || name FROM shelves UNION ALL
     SELECT name || ' ' || COALESCE(note, '-') || ' ' || COALESCE(box, '-') FROM things
      ORDER BY 1";

/// How a shelf's delete reaches a thing through tables no registry names: straight through the
/// boxes, or through a box within a box; and what the thing's own foreign key then does.
const REACHES: [(&str, &str); 4] = [
    ("b", "CASCADE"),
    ("inner", "CASCADE"),
    ("b", "SET NULL"),
    ("inner", "SET NULL"),
];

/// Two peers with a shelf `s` and a thing `t` in the box `within`, which only on the second stands
/// on the shelf.
async fn boxed_peers(
    world: &World,
    hub: &mut Vec<Change>,
    (within, action): (&str, &str),
) -> Vec<Peer> {
    let things = format!(
        "CREATE TABLE things (name TEXT NOT NULL PRIMARY KEY, note TEXT,
                              box TEXT REFERENCES boxes(label) ON DELETE {action})"
    );
    let schema = [
        "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE TABLE boxes (label TEXT PRIMARY KEY,
                             shelf INTEGER REFERENCES shelves(id) ON DELETE CASCADE,
                             outer TEXT REFERENCES boxes(label) ON DELETE CASCADE)",
        &things,
    ];
    let mut peers = peers_in(world, 2, &schema, boxed).await;
    for peer in &mut peers {
        peer.run("INSERT INTO boxes VALUES ('b', NULL, NULL), ('inner', NULL, 'b')")
            .await;
    }
    peers[0].run("INSERT INTO shelves VALUES (1, 's')").await;
    peers[0]
        .run(&format!("INSERT INTO things VALUES ('t', 'n', '{within}')"))
        .await;
    settle(&mut peers, hub).await;
    peers[1]
        .run("UPDATE boxes SET shelf = (SELECT id FROM shelves) WHERE label = 'b'")
        .await;
    world.later(5);
    peers
}

/// A delete from another device would have SQLite take a synced row along, or change it, through a
/// table this device keeps to itself, where every other device keeps the row. It waits, as it does
/// where the row names the one deleted itself, until the row is let go, and nothing of it is sent.
#[tokio::test]
async fn a_delete_that_reaches_a_synced_row_through_an_unsynced_table_waits_until_it_is_let_go() {
    for reach in REACHES {
        for (settled_by, expected) in [
            ("UPDATE boxes SET shelf = NULL", vec!["t n BOX"]),
            ("UPDATE things SET box = NULL", vec!["t n -"]),
            ("DELETE FROM things", vec![]),
        ] {
            let context = format!("{reach:?}, {settled_by}");
            let world = World::new(5);
            let mut hub = Vec::new();
            let mut peers = boxed_peers(&world, &mut hub, reach).await;
            peers[0].run("DELETE FROM shelves").await;
            peers[0].push(&mut hub).await;
            let there = format!("t n {}", reach.0);
            for _ in 0..2 {
                let applied = peers[1].sync(&mut hub).await;
                let held: Vec<_> = applied
                    .held
                    .iter()
                    .map(|h| (h.collection.as_str(), h.reason))
                    .collect();
                assert_eq!(
                    peers[1].lines(BOXED_ROWS).await,
                    ["shelf s", &there],
                    "{context}: {held:?}"
                );
                assert_eq!(
                    held,
                    [("shelves", Some(HeldReason::StillReferenced))],
                    "{context}"
                );
                assert!(to_send(&mut peers[1]).await.is_empty(), "{context}");
            }
            assert_eq!(peers[1].int("SELECT count(*) FROM boxes").await, 2);
            settle(&mut peers, &mut hub).await;
            world.later(5);

            peers[1].run(settled_by).await;
            settle(&mut peers, &mut hub).await;
            let expected: Vec<_> = expected
                .iter()
                .map(|row| row.replace("BOX", reach.0))
                .collect();
            assert_eq!(
                same_everywhere(&mut peers, BOXED_ROWS).await,
                expected,
                "{context}"
            );
        }
    }
}

/// An edit of the row the delete would reach, made before the delete comes and not collected, is
/// sent, and the delete waits all the same; so too where the apply is stopped at any statement and
/// made again.
#[tokio::test]
async fn a_delete_that_reaches_an_edited_row_through_an_unsynced_table_loses_nothing_if_stopped() {
    for reach in [REACHES[0], REACHES[3]] {
        for n in 0.. {
            let world = World::new(5);
            let mut hub = Vec::new();
            let mut peers = boxed_peers(&world, &mut hub, reach).await;
            peers[0].run("DELETE FROM shelves").await;
            let gone = peers[0].push(&mut hub).await;
            peers[1].run("UPDATE things SET note = 'mine'").await;
            peers[1]
                .run("INSERT INTO things VALUES ('new', 'n', 'b')")
                .await;
            let other = &mut peers[1];
            let statements = Statements::watch(&mut other.conn).await;
            statements.stop_at(n);
            let stopped = other.replica.apply(&mut other.conn, &gone).await.is_err();
            statements.stop_at(0);
            let applied = other.replica.apply(&mut other.conn, &gone).await.unwrap();
            let held: Vec<_> = applied.held.iter().map(|h| h.reason).collect();
            let context = format!("{reach:?}, {n}");
            assert_eq!(held, [Some(HeldReason::StillReferenced)], "{context}");
            let there = format!("t mine {}", reach.0);
            assert_eq!(
                other.lines(BOXED_ROWS).await,
                ["new n b", "shelf s", &there],
                "{context}"
            );
            let sent = to_send(other).await;
            assert!(
                sent.iter()
                    .all(|c| c.field != DELETED || c.value == Value::Int(0))
            );
            let one = &mut peers[0];
            one.apply(&sent).await;
            assert_eq!(
                one.lines(BOXED_ROWS).await,
                ["new n b", &there],
                "{context}"
            );
            if n > 0 && !stopped {
                assert!(n > 20, "{n}");
                break;
            }
        }
    }
}

/// Where the deleting device's boxes stand on the shelf too, what its own cascade did to the things
/// arrives with the delete, in whichever order, and nothing waits.
#[tokio::test]
async fn a_delete_that_comes_with_what_it_reaches_through_an_unsynced_table_holds_nothing() {
    for reach in REACHES {
        for turned in [false, true] {
            let world = World::new(5);
            let mut hub = Vec::new();
            let mut peers = boxed_peers(&world, &mut hub, reach).await;
            peers[0]
                .run("UPDATE boxes SET shelf = 1 WHERE label = 'b'")
                .await;
            peers[0].run("DELETE FROM shelves").await;
            let mut sent = peers[0].push(&mut hub).await;
            if turned {
                sent.reverse();
            }
            let applied = peers[1].apply(&sent).await;
            let context = format!("{reach:?}, {turned}: {sent:?}");
            assert!(applied.held.is_empty(), "{context}: {:?}", applied.held);
            assert!(to_send(&mut peers[1]).await.is_empty(), "{context}");
            let expected = match reach.1 {
                "CASCADE" => vec![],
                _ => vec!["t n -"],
            };
            assert_eq!(
                same_everywhere(&mut peers, BOXED_ROWS).await,
                expected,
                "{context}"
            );
        }
    }
}

/// Undoing one refused write must not hide a trigger that keeps part of another, or lose what
/// the caller wrote before the operation.
#[tokio::test]
async fn a_trigger_failure_beside_a_refused_delete_still_keeps_nothing() {
    for (action, ends) in [("FAIL", false), ("ROLLBACK", true)] {
        let world = World::new(5);
        let mut peers = peers_in(&world, 2, ITEMS, items).await;
        peers[0]
            .run("INSERT INTO items VALUES (1, 'a', 'old')")
            .await;
        let mut hub = Vec::new();
        settle(&mut peers, &mut hub).await;
        world.later(5);
        peers[0].run("DELETE FROM items").await;
        peers[0]
            .run("INSERT INTO items VALUES (2, 'b', 'new')")
            .await;
        let changes = peers[0].push(&mut hub).await;
        let receiver = &mut peers[1];
        for sql in [
            "CREATE TABLE loans (item_id INTEGER REFERENCES items(id) ON DELETE RESTRICT)",
            "CREATE TABLE history (item_id INTEGER REFERENCES items(id) ON DELETE CASCADE)",
            "INSERT INTO loans VALUES (1)",
            "INSERT INTO history VALUES (1)",
            "CREATE TABLE audit (entry TEXT)",
            &format!(
                "CREATE TRIGGER check_write AFTER INSERT ON items BEGIN
                     INSERT INTO audit VALUES ('attempt');
                     SELECT RAISE({action}, 'stop');
                 END"
            ),
        ] {
            receiver.run(sql).await;
        }
        let alone = dump(&mut receiver.conn).await;
        receiver.run("BEGIN IMMEDIATE").await;
        receiver.run("INSERT INTO audit VALUES ('caller')").await;
        let before = dump(&mut receiver.conn).await;
        let result = receiver.replica.apply(&mut receiver.conn, &changes).await;
        assert!(
            matches!(
                result,
                Err(Error::Sqlite {
                    code: ffi::SQLITE_CONSTRAINT_TRIGGER,
                    ..
                })
            ),
            "{action}: {result:?}"
        );
        let expected = if ends { &alone } else { &before };
        assert_eq!(&dump(&mut receiver.conn).await, expected, "{action}");
        if !ends {
            receiver.run("COMMIT").await;
        }
        receiver.run("DROP TRIGGER check_write").await;
        assert_eq!(receiver.apply(&changes).await.waiting, 1);
        receiver.run("DELETE FROM loans").await;
        assert_eq!(receiver.apply(&[]).await.waiting, 0);
        assert_eq!(same_everywhere(&mut peers, ITEM_ROWS).await, ["b new"]);
    }
}

/// A table's default conflict policy must not delete a second entity and
/// cascade to its children while applying the first entity's write.
#[tokio::test]
async fn a_replace_policy_cannot_evict_another_record_during_apply() {
    for update in [false, true] {
        let schema = &[
            "CREATE TABLE items (id INTEGER PRIMARY KEY, code TEXT UNIQUE ON /*policy*/ CONFLICT RePlAcE, title TEXT)",
            "CREATE TABLE pins (item_id INTEGER REFERENCES items(id) ON DELETE CASCADE)",
        ];
        let world = World::new(5);
        let mut peers = peers_in(&world, 2, schema, items).await;
        let mut hub = Vec::new();
        if update {
            peers[0]
                .run("INSERT INTO items VALUES (1, 'b', 'theirs')")
                .await;
            settle(&mut peers, &mut hub).await;
        }
        peers[1]
            .run("INSERT INTO items VALUES (2, 'a', 'ours')")
            .await;
        peers[1].run("INSERT INTO pins VALUES (2)").await;
        peers[1].push(&mut hub).await;
        let ours = peers[1].gid("items", 2).await;
        peers[0]
            .run(if update {
                "UPDATE items SET code = 'a'"
            } else {
                "INSERT INTO items VALUES (1, 'a', 'theirs')"
            })
            .await;
        let changes = peers[0].push(&mut hub).await;
        let applied = peers[1].apply(&changes).await;
        assert_eq!(
            peers[1].int("SELECT count(*) FROM pins").await,
            1,
            "{applied:?}"
        );
        assert_eq!(peers[1].gid("items", 2).await, ours);
        assert_eq!(applied.held.len(), 1);
        assert_eq!(
            applied.held[0].reason,
            Some(HeldReason::Sqlite {
                code: ffi::SQLITE_CONSTRAINT_UNIQUE
            })
        );
        assert!(applied.touched.is_empty());
        peers[1]
            .run("UPDATE items SET code = 'c' WHERE id = 2")
            .await;
        assert!(peers[1].apply(&[]).await.held.is_empty());
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, ITEM_ROWS).await,
            ["a theirs", "c ours"]
        );
    }
}

#[tokio::test]
async fn replace_marks_every_conflict_but_sends_only_actual_deletions() {
    let schema = &[
        "CREATE TABLE items (id INTEGER PRIMARY KEY, code TEXT, title TEXT UNIQUE, scope TEXT DEFAULT 'local')",
        "CREATE UNIQUE INDEX codes ON items (scope, code COLLATE NOCASE)",
    ];
    let world = World::new(6);
    let mut peers = peers_in(&world, 2, schema, items).await;
    let mut hub = Vec::new();
    let p = &mut peers[0];
    p.run("PRAGMA recursive_triggers = OFF").await;
    p.run(
        "INSERT INTO items(id, code, title) VALUES (1,'X','one'), (2,'Y','two'), (3,'Z','three')",
    )
    .await;
    settle(&mut peers, &mut hub).await;
    world.later(5);
    let p = &mut peers[0];
    let survivor = p.gid("items", 3).await;
    p.run("INSERT OR IGNORE INTO items(code, title) VALUES ('x','two')")
        .await;
    p.run("INSERT INTO items(code, title) VALUES ('x','two') ON CONFLICT DO NOTHING")
        .await;
    assert!(p.push(&mut hub).await.is_empty());
    p.run("UPDATE OR REPLACE items SET code = 'x', title = 'two' WHERE id = 3")
        .await;
    let sent = p.push_in_steps(&mut hub, 1).await;
    assert_eq!(
        sent.iter()
            .filter(|c| c.field == DELETED && c.gid != survivor)
            .count(),
        2
    );
    assert_eq!(p.gid("items", 3).await, survivor);
    settle(&mut peers, &mut hub).await;
    assert_eq!(same_everywhere(&mut peers, ITEM_ROWS).await, ["x two"]);
}

/// A BEFORE trigger sees the supplied NULL. SQLite substitutes the default
/// later and can evict the row already holding it without firing DELETE.
#[tokio::test]
async fn replace_with_null_can_displace_the_row_holding_a_default() {
    for statement in [
        "INSERT OR REPLACE INTO items VALUES (2, NULL, 'new')",
        "UPDATE OR REPLACE items SET code = NULL, title = 'new' WHERE id = 2",
    ] {
        let schema = &[
            "CREATE TABLE items (id INTEGER PRIMARY KEY, code TEXT NOT NULL DEFAULT (lower('X')) UNIQUE, title TEXT)",
        ];
        let world = World::new(7);
        let mut peers = peers_in(&world, 2, schema, items).await;
        let mut hub = Vec::new();
        peers[0].run("PRAGMA recursive_triggers = OFF").await;
        peers[0]
            .run("INSERT INTO items VALUES (1,'x','old'), (2,'y','kept'), (3,'z','other')")
            .await;
        settle(&mut peers, &mut hub).await;
        world.later(5);
        let p = &mut peers[0];
        let removed = p.gid("items", 1).await;
        let survivor = p.gid("items", 2).await;
        p.run(statement).await;
        assert_eq!(p.lines(ITEM_ROWS).await, ["x new", "z other"]);
        let sent = p.push_in_steps(&mut hub, 1).await;
        assert!(sent.iter().any(|c| c.gid == removed && c.field == DELETED));
        assert!(sent.iter().all(|c| c.gid == removed || c.gid == survivor));
        assert_eq!(p.gid("items", 2).await, survivor);
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, ITEM_ROWS).await,
            ["x new", "z other"]
        );
    }
}

/// Only a supplied NULL needs the conservative lookup. In a composite
/// index, values known before the write still restrict the candidates.
#[tokio::test]
async fn required_defaults_keep_normal_writes_indexed_and_conflicts_scoped() {
    let schema = &[
        "CREATE TABLE items (id INTEGER PRIMARY KEY, code TEXT NOT NULL DEFAULT 'x', title TEXT,
                             UNIQUE(title, code COLLATE NOCASE))",
    ];
    let world = World::new(8);
    let mut p = peers_in(&world, 1, schema, items).await.remove(0);
    p.run("PRAGMA recursive_triggers = OFF").await;
    p.run(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i < 2000)
           INSERT INTO items SELECT i, 'X', 'group' || i FROM n",
    )
    .await;
    p.push(&mut Vec::new()).await;
    let work = p.count_work().await;
    p.run("INSERT INTO items VALUES (2001, 'y', 'group1')")
        .await;
    p.run("UPDATE items SET code = 'z' WHERE id = 2001").await;
    support::lock(&mut p.conn).await.remove_progress_handler();
    assert!(
        work.load(Ordering::Relaxed) < 5,
        "ordinary writes scanned the table"
    );
    p.run("UPDATE OR REPLACE items SET code = NULL WHERE id = 2001")
        .await;
    assert_eq!(p.int("SELECT count(*) FROM fongo_dirty").await, 2);
    assert_eq!(p.int("SELECT count(*) FROM items WHERE id = 1").await, 0);
}

/// A partial index can contain just one of many rows with the same value.
/// Capture must use its predicate and collation when finding that row.
#[tokio::test]
async fn replace_displaces_only_the_row_in_a_partial_unique_index() {
    for statement in [
        "INSERT OR REPLACE INTO items VALUES (3, 'x', 'new')",
        "UPDATE OR REPLACE items SET code = 'x', title = 'new' WHERE id = 3",
    ] {
        let schema = &[
            "CREATE TABLE items (id INTEGER PRIMARY KEY, code TEXT, title TEXT)",
            r#"CREATE UNIQUE INDEX "where ""WHERE""" ON items (code COLLATE NOCASE)
                /* WHERE 0 */ wHeRe items.title <> 'inactive' AND title <> 'WHERE' -- trailing"#,
        ];
        let world = World::new(9);
        let mut peers = peers_in(&world, 2, schema, items).await;
        let mut hub = Vec::new();
        peers[0].run("PRAGMA recursive_triggers = OFF").await;
        peers[0]
            .run("INSERT INTO items VALUES (1,'X','old'), (2,'x','inactive'), (3,'y','kept')")
            .await;
        settle(&mut peers, &mut hub).await;
        world.later(5);
        let p = &mut peers[0];
        let removed = p.gid("items", 1).await;
        let survivor = p.gid("items", 3).await;
        p.run(statement).await;
        assert_eq!(p.lines(ITEM_ROWS).await, ["x inactive", "x new"]);
        assert_eq!(p.int("SELECT count(*) FROM fongo_dirty").await, 2);
        let sent = p.push_in_steps(&mut hub, 1).await;
        assert!(sent.iter().any(|c| c.gid == removed && c.field == DELETED));
        assert!(sent.iter().all(|c| c.gid == removed || c.gid == survivor));
        assert_eq!(p.gid("items", 3).await, survivor);
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, ITEM_ROWS).await,
            ["x inactive", "x new"]
        );
    }
}

#[tokio::test]
async fn partial_replace_probes_stay_indexed_and_ignore_inactive_duplicates() {
    let schema = &[
        "CREATE TABLE items (id INTEGER PRIMARY KEY, code TEXT, title TEXT)",
        "CREATE UNIQUE INDEX active ON items(code) WHERE title <> 'inactive'",
    ];
    let world = World::new(10);
    let mut p = peers_in(&world, 1, schema, items).await.remove(0);
    p.run("PRAGMA recursive_triggers = OFF").await;
    p.run("INSERT INTO items VALUES (2001,'x','active')").await;
    let mut hub = Vec::new();
    p.push(&mut hub).await;
    let existing = p.gid("items", 2001).await;
    // Exercise the lookup at scale without syncing the padding rows.
    p.run("BEGIN").await;
    p.run(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i < 2000)
           INSERT INTO items SELECT i, 'x', 'inactive' FROM n",
    )
    .await;
    let insert = "REPLACE INTO items VALUES (2002,'x','inactive')";
    let work = p.count_work().await;
    p.run(insert).await;
    support::lock(&mut p.conn).await.remove_progress_handler();
    assert!(
        work.load(Ordering::Relaxed) < 5,
        "replacement scanned inactive duplicates"
    );
    p.run("ROLLBACK").await;
    assert_eq!(p.int("SELECT count(*) FROM fongo_dirty").await, 0);
    p.run(insert).await;
    let sent = p.push(&mut hub).await;
    assert_eq!(p.gid("items", 2001).await, existing);
    let inserted = p.gid("items", 2002).await;
    assert!(!sent.is_empty() && sent.iter().all(|c| c.gid == inserted));
}

/// SQLite can replace a row by its storage id even when the application
/// syncs an entirely different natural key.
#[tokio::test]
async fn replacing_an_unnamed_rowid_sends_the_displaced_natural_key() {
    for (extra, alias) in [
        ("", "oid"),
        (", RoWiD INTEGER DEFAULT 10", "_rowid_"),
        (
            ", rowid INTEGER GENERATED ALWAYS AS (n+1), _rowid_ INTEGER DEFAULT 10",
            "oid",
        ),
        (
            ", oid INTEGER DEFAULT 10, _rowid_ INTEGER DEFAULT 10",
            "rowid",
        ),
    ] {
        for update in [false, true] {
            let sql =
                format!("CREATE TABLE tags (tag TEXT NOT NULL PRIMARY KEY, n INTEGER{extra})");
            let world = World::new(11);
            let mut peers = peers_in(&world, 2, &[&sql], tags).await;
            let mut hub = Vec::new();
            peers[0].run("PRAGMA recursive_triggers = OFF").await;
            peers[0]
                .run(&format!(
                    "INSERT INTO tags({alias},tag,n) VALUES (42,'old',1),(43,'other',2)"
                ))
                .await;
            settle(&mut peers, &mut hub).await;
            world.later(5);
            let write = if update {
                format!("UPDATE OR REPLACE tags SET {alias}=42, n=3 WHERE tag='other'")
            } else {
                format!("INSERT OR REPLACE INTO tags({alias},tag,n) VALUES (42,'other',3)")
            };
            peers[0].run(&write).await;
            peers[0].push_in_steps(&mut hub, 1).await;
            settle(&mut peers, &mut hub).await;
            assert_eq!(
                same_everywhere(&mut peers, "SELECT tag || ' ' || n FROM tags").await,
                ["other 3"]
            );
        }
    }
}

#[tokio::test]
async fn tables_without_an_accessible_rowid_need_no_storage_id_probe() {
    for schema in [
        "CREATE TABLE tags(tag TEXT NOT NULL PRIMARY KEY, n INTEGER) WITHOUT ROWID",
        "CREATE TABLE tags(tag TEXT NOT NULL PRIMARY KEY, n INTEGER, ROWID INTEGER, oid INTEGER, _RowID_ INTEGER)",
    ] {
        let world = World::new(12);
        let mut peers = peers_in(&world, 2, &[schema], tags).await;
        let mut hub = Vec::new();
        assert_eq!(peers[0].int("SELECT count(*) FROM sqlite_master WHERE type = 'trigger' AND name GLOB 'fongo_tags$replace_*'").await, 0);
        peers[0]
            .run("INSERT INTO tags(tag,n) VALUES ('a',1), ('b',2)")
            .await;
        settle(&mut peers, &mut hub).await;
        peers[0]
            .run("REPLACE INTO tags(tag,n) VALUES ('a',3)")
            .await;
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, "SELECT tag || n FROM tags ORDER BY tag").await,
            ["a3", "b2"]
        );
    }
}

/// SQLite can expose -1 as NEW.rowid before allocating an id. A row
/// actually stored at -1 survives and must not contribute any changes.
#[tokio::test]
async fn allocating_an_unnamed_rowid_does_not_remove_a_negative_id() {
    let world = World::new(13);
    let mut peers = peers_in(
        &world,
        2,
        &["CREATE TABLE tags(tag TEXT NOT NULL PRIMARY KEY, n INTEGER)"],
        tags,
    )
    .await;
    let mut hub = Vec::new();
    peers[0]
        .run("INSERT INTO tags(rowid,tag,n) VALUES (-1,'a',1)")
        .await;
    settle(&mut peers, &mut hub).await;
    peers[0]
        .run("REPLACE INTO tags(tag,n) VALUES ('b',2)")
        .await;
    let sent = peers[0].push(&mut hub).await;
    assert!(!sent.is_empty() && sent.iter().all(|change| change.gid == sent[0].gid));
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, "SELECT tag || n FROM tags ORDER BY tag").await,
        ["a1", "b2"]
    );
}

#[tokio::test]
async fn reinstall_reuses_unchanged_capture_and_refreshes_it_for_new_indexes() {
    // Peer::install adds its own witness triggers. Start with only the
    // replica's triggers, then add an application trigger explicitly.
    let mut p = Peer::bare(NOTED, noted()).await;
    p.replica.install(&mut p.conn).await.unwrap();
    let schema = "PRAGMA schema_version";
    let before = p.int(schema).await;
    p.replica.install(&mut p.conn).await.unwrap();
    assert_eq!(p.int(schema).await, before);
    p.run("CREATE UNIQUE INDEX tags_n ON tags(n)").await;
    let indexed = p.int(schema).await;
    p.replica.install(&mut p.conn).await.unwrap();
    assert!(p.int(schema).await > indexed);
    p.run("INSERT INTO tags(tag,n) VALUES ('a',1), ('b',2)")
        .await;
    p.replica.collect(&mut p.conn).await.unwrap();
    p.run("UPDATE OR REPLACE tags SET n=1 WHERE tag='b'").await;
    p.replica.collect(&mut p.conn).await.unwrap();
    let sent = p.replica.outbox(&mut p.conn, 100).await.unwrap();
    assert!(
        sent.changes
            .iter()
            .any(|ch| ch.field == DELETED && ch.value == fongo_sync_sqlite::core::Value::Int(1))
    );
    p.run("DROP INDEX tags_n").await;
    let dropped = p.int(schema).await;
    p.replica.install(&mut p.conn).await.unwrap();
    assert!(p.int(schema).await > dropped);
    let current = p.int(schema).await;
    p.replica.install(&mut p.conn).await.unwrap();
    assert_eq!(p.int(schema).await, current);
    p.run("CREATE TRIGGER app_write AFTER UPDATE ON tags BEGIN SELECT 1; END")
        .await;
    let with_app = p.int(schema).await;
    p.replica.install(&mut p.conn).await.unwrap();
    assert!(p.int(schema).await > with_app);
    assert_eq!(
        p.int("SELECT count(*) FROM sqlite_master WHERE name='app_write'")
            .await,
        1
    );
}

/// The two codes compare differently as stored, but an expression in
/// the unique index folds them to the same value.
#[tokio::test]
async fn replace_through_an_expression_index_sends_the_displaced_row() {
    for index in [
        "CREATE UNIQUE INDEX codes ON items(lower(code))",
        r#"CREATE UNIQUE INDEX "codes(,)" ON items (title, LOWER( /* , */ "code" ) COLLATE NOCASE DESC) WHERE title IS NOT NULL"#,
        "CREATE UNIQUE INDEX codes ON items (trim(lower([code])) ASC)",
        "CREATE UNIQUE INDEX codes ON items(length(rtrim(ltrim(code))))",
    ] {
        for write in [
            "REPLACE INTO items VALUES (2, 'x', 'live')",
            "UPDATE OR REPLACE items SET code='x' WHERE id=2",
        ] {
            let schema = &[
                "CREATE TABLE items(id INTEGER PRIMARY KEY, code TEXT, title TEXT)",
                index,
            ];
            let world = World::new(15);
            let mut peers = peers_in(&world, 2, schema, items).await;
            let mut hub = Vec::new();
            peers[0].run("PRAGMA recursive_triggers = OFF").await;
            peers[0]
                .run("INSERT INTO items VALUES (1,'X','live'), (2,'yy','live'), (3,NULL,'other')")
                .await;
            settle(&mut peers, &mut hub).await;
            world.later(5);
            let p = &mut peers[0];
            let removed = p.gid("items", 1).await;
            let survivor = p.gid("items", 2).await;
            p.run(write).await;
            let sent = p.push_in_steps(&mut hub, 1).await;
            assert!(
                sent.iter()
                    .any(|ch| ch.gid == removed && ch.field == DELETED)
            );
            assert_eq!(p.gid("items", 2).await, survivor);
            settle(&mut peers, &mut hub).await;
            assert_eq!(
                same_everywhere(&mut peers, ITEM_ROWS).await,
                ["- other", "x live"]
            );
        }
    }
}

#[tokio::test]
async fn expression_replace_seeks_the_index_and_handles_default_substitution() {
    let schema = &[
        "CREATE TABLE items(id INTEGER PRIMARY KEY, code TEXT NOT NULL DEFAULT 'X', title TEXT)",
        "CREATE UNIQUE INDEX codes ON items(upper(trim(code))) WHERE title IS NOT NULL",
    ];
    let world = World::new(16);
    let mut peers = peers_in(&world, 2, schema, items).await;
    let mut hub = Vec::new();
    peers[0].run("PRAGMA recursive_triggers = OFF").await;
    peers[0]
        .run("INSERT INTO items VALUES (1,' x ','old'), (2,'y','kept'), (3,'x',NULL)")
        .await;
    settle(&mut peers, &mut hub).await;
    world.later(5);
    let p = &mut peers[0];
    p.run("BEGIN").await;
    p.run(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i < 2000)
           INSERT INTO items(code,title) SELECT 'code' || i, 'live' FROM n",
    )
    .await;
    let work = p.count_work().await;
    p.run("UPDATE OR REPLACE items SET code='X' WHERE id=2")
        .await;
    support::lock(&mut p.conn).await.remove_progress_handler();
    assert!(
        work.load(Ordering::Relaxed) < 5,
        "replacement scanned the table"
    );
    p.run("ROLLBACK").await;

    p.run("UPDATE OR REPLACE items SET code=NULL WHERE id=2")
        .await;
    assert_eq!(p.int("SELECT count(*) FROM fongo_dirty").await, 2);
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, ITEM_ROWS).await,
        ["X kept", "x -"]
    );
}

/// Evaluating an index expression outside its predicate could make an
/// otherwise valid application write fail with integer overflow.
#[tokio::test]
async fn unsupported_expression_indexes_leave_application_writes_alone() {
    let schema = &[
        "CREATE TABLE items(id INTEGER PRIMARY KEY, code INTEGER, title TEXT)",
        "CREATE UNIQUE INDEX risky ON items(abs(code)) WHERE title IS NOT NULL",
        "CREATE UNIQUE INDEX complex ON items(substr(title, 1, 2), lower(title))",
    ];
    let world = World::new(17);
    let mut p = peers_in(&world, 1, schema, items).await.remove(0);
    p.run("INSERT INTO items VALUES (1,-9223372036854775808,NULL)")
        .await;
    let triggers = "SELECT count(*) FROM sqlite_master
                    WHERE type='trigger' AND name GLOB 'fongo_items$replace_*'";
    assert_eq!(p.int(triggers).await, 0);
}

/// SQLite can recompute a generated index key after a BEFORE trigger
/// has seen a non-null placeholder in place of the final default.
#[tokio::test]
async fn replace_recomputes_generated_unique_columns_after_default_substitution() {
    for mode in ["VIRTUAL", "STORED"] {
        for write in [
            "INSERT OR REPLACE INTO items VALUES (2, NULL, 'live')",
            "UPDATE OR REPLACE items SET code=NULL WHERE id=2",
        ] {
            let table = format!(
                "CREATE TABLE items(id INTEGER PRIMARY KEY, code TEXT NOT NULL DEFAULT 'x',
                 title TEXT, normalized TEXT AS (lower(coalesce(code, 'pending'))) {mode})"
            );
            let schema = &[
                table.as_str(),
                "CREATE UNIQUE INDEX codes ON items(title, normalized) WHERE title IS NOT NULL",
            ];
            let world = World::new(18);
            let mut peers = peers_in(&world, 2, schema, items).await;
            let mut hub = Vec::new();
            peers[0].run("PRAGMA recursive_triggers = OFF").await;
            peers[0]
                .run("INSERT INTO items VALUES (1,'X','live'), (2,'y','live'), (3,'X','other')")
                .await;
            settle(&mut peers, &mut hub).await;
            world.later(5);
            let p = &mut peers[0];
            let removed = p.gid("items", 1).await;
            p.run(write).await;
            assert_eq!(p.lines(ITEM_ROWS).await, ["X other", "x live"]);
            assert_eq!(p.int("SELECT count(*) FROM fongo_dirty").await, 2);
            let sent = p.push_in_steps(&mut hub, 1).await;
            assert!(sent.iter().any(|c| c.gid == removed && c.field == DELETED));
            settle(&mut peers, &mut hub).await;
            assert_eq!(
                same_everywhere(&mut peers, ITEM_ROWS).await,
                ["X other", "x live"]
            );
        }
    }
}

#[tokio::test]
async fn generated_unique_key_keeps_writes_without_substitution_indexed() {
    let schema = &[
        "CREATE TABLE items(id INTEGER PRIMARY KEY, code TEXT NOT NULL DEFAULT 'x', title TEXT,
                            normalized TEXT AS (lower(code)) UNIQUE)",
    ];
    let world = World::new(19);
    let mut p = peers_in(&world, 1, schema, items).await.remove(0);
    p.run("PRAGMA recursive_triggers = OFF").await;
    p.run("INSERT INTO items VALUES (1,'X','old'), (2,'y','live')")
        .await;
    p.push(&mut Vec::new()).await;
    p.run("BEGIN").await;
    p.run(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i < 2000)
           INSERT INTO items(code,title) SELECT 'code' || i, 'live' FROM n",
    )
    .await;
    let work = p.count_work().await;
    p.run("INSERT INTO items(code,title) VALUES ('ordinary','new')")
        .await;
    p.run("UPDATE OR REPLACE items SET code='x' WHERE id=2")
        .await;
    support::lock(&mut p.conn).await.remove_progress_handler();
    assert!(
        work.load(Ordering::Relaxed) < 5,
        "ordinary writes scanned the table"
    );
    p.run("ROLLBACK").await;

    p.run("UPDATE OR REPLACE items SET code=NULL WHERE id=2")
        .await;
    assert_eq!(p.int("SELECT count(*) FROM fongo_dirty").await, 2);
    assert_eq!(p.lines(ITEM_ROWS).await, ["x live"]);
}

/// A BEFORE INSERT trigger cannot predict the allocated id. Recursive
/// triggers report the actual deletion after SQLite has chosen it.
#[tokio::test]
async fn recursive_triggers_capture_generated_keys_based_on_an_allocated_id() {
    let schema = &[
        "CREATE TABLE items(id INTEGER PRIMARY KEY, code TEXT, title TEXT,
                            slot INTEGER AS (id % 2) UNIQUE)",
    ];
    let world = World::new(20);
    let mut p = peers_in(&world, 1, schema, items).await.remove(0);
    let mut hub = Vec::new();
    p.run("PRAGMA recursive_triggers = ON").await;
    p.run("INSERT INTO items(code,title) VALUES ('x','old'), ('y','kept')")
        .await;
    p.push(&mut hub).await;
    let removed = p.gid("items", 1).await;
    world.later(5);
    p.run("REPLACE INTO items(code,title) VALUES ('z','new')")
        .await;
    assert_eq!(p.lines(ITEM_ROWS).await, ["y kept", "z new"]);
    let sent = p.push_in_steps(&mut hub, 1).await;
    assert!(sent.iter().any(|c| c.gid == removed && c.field == DELETED));
}

#[tokio::test]
async fn allocated_ids_can_displace_rows_through_generated_keys() {
    for mode in ["VIRTUAL", "STORED"] {
        let table = format!(
            "CREATE TABLE items(id INTEGER PRIMARY KEY AUTOINCREMENT, code TEXT, title TEXT,
                bucket INTEGER AS /* id */ (([Id] % 2)),
                slot INTEGER GENERATED ALWAYS AS (bucket + 1) {mode})"
        );
        let schema = &[
            table.as_str(),
            "CREATE UNIQUE INDEX slots ON items(title, slot) WHERE title IS NOT NULL",
        ];
        let world = World::new(21);
        let mut p = peers_in(&world, 1, schema, items).await.remove(0);
        let mut hub = Vec::new();
        p.run("PRAGMA recursive_triggers = OFF").await;
        p.run("INSERT INTO items VALUES (1,'x','live'), (2,'y','other')")
            .await;
        p.push(&mut hub).await;
        let removed = p.gid("items", 1).await;
        world.later(5);
        p.run("REPLACE INTO items(code,title) VALUES ('z','live')")
            .await;
        assert_eq!(p.lines(ITEM_ROWS).await, ["y other", "z live"]);
        assert_eq!(p.int("SELECT count(*) FROM fongo_dirty").await, 2);
        let sent = p.push_in_steps(&mut hub, 1).await;
        assert!(sent.iter().any(|c| c.gid == removed && c.field == DELETED));
    }
}

#[tokio::test]
async fn allocated_ids_can_displace_rows_through_expression_keys() {
    let schema = &[
        "CREATE TABLE items(id INTEGER PRIMARY KEY, code TEXT, title TEXT)",
        "CREATE UNIQUE INDEX digits ON items(length(id))",
    ];
    let world = World::new(22);
    let mut peers = peers_in(&world, 2, schema, items).await;
    let mut hub = Vec::new();
    peers[0].run("PRAGMA recursive_triggers = OFF").await;
    peers[0].run("INSERT INTO items VALUES (1,'x','old')").await;
    settle(&mut peers, &mut hub).await;
    let removed = peers[0].gid("items", 1).await;
    world.later(5);
    peers[0]
        .run("REPLACE INTO items(code,title) VALUES ('z','new')")
        .await;
    let sent = peers[0].push_in_steps(&mut hub, 1).await;
    assert!(sent.iter().any(|c| c.gid == removed && c.field == DELETED));
    settle(&mut peers, &mut hub).await;
    assert_eq!(same_everywhere(&mut peers, ITEM_ROWS).await, ["z new"]);
}

/// A generated display value depends on the allocated id and a default,
/// but the unique search key depends only on code, through another column.
#[tokio::test]
async fn unrelated_generated_columns_do_not_turn_imports_into_table_scans() {
    let schema = &[
        "CREATE TABLE items(id INTEGER PRIMARY KEY, code TEXT, title TEXT NOT NULL DEFAULT 'live',
            label TEXT AS (printf('%d,%s',id,title)),
            normalized TEXT AS (lower([clean code])) UNIQUE,
            [clean code] TEXT AS (trim(code)) STORED)",
    ];
    let world = World::new(23);
    let mut p = peers_in(&world, 1, schema, items).await.remove(0);
    p.run("PRAGMA recursive_triggers = OFF").await;
    p.run("INSERT INTO items VALUES (1,' X ','old'), (2,'y','kept')")
        .await;
    let mut hub = Vec::new();
    p.push(&mut hub).await;
    let removed = p.gid("items", 1).await;
    p.run("BEGIN").await;
    let work = p.count_work().await;
    p.run(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i < 500)
           INSERT INTO items(code) SELECT 'code' || i FROM n",
    )
    .await;
    support::lock(&mut p.conn).await.remove_progress_handler();
    let thousands = work.load(Ordering::Relaxed);
    assert!(
        thousands < 500,
        "500 inserts took {thousands} thousand VM instructions"
    );
    p.run("ROLLBACK").await;

    world.later(5);
    p.run("REPLACE INTO items(code,title) VALUES ('x',NULL)")
        .await;
    assert_eq!(p.int("SELECT count(*) FROM fongo_dirty").await, 2);
    let sent = p.push_in_steps(&mut hub, 1).await;
    assert!(sent.iter().any(|c| c.gid == removed && c.field == DELETED));
}

/// Forward references and quoted names must not hide a real dependency.
/// The doubled quote exercises conservative capture for ambiguous tokens.
#[tokio::test]
async fn generated_keys_follow_defaults_through_quoted_columns() {
    for intermediate in [r#""clean, code""#, r#""clean""code""#] {
        let table = format!(
            "CREATE TABLE items(id INTEGER PRIMARY KEY, code TEXT NOT NULL DEFAULT 'x', title TEXT,
                normalized TEXT AS (lower({intermediate})) UNIQUE,
                {intermediate} TEXT AS (trim(/* ) , */ [CoDe])) STORED)"
        );
        let world = World::new(24);
        let mut peers = peers_in(&world, 2, &[&table], items).await;
        let mut hub = Vec::new();
        peers[0].run("PRAGMA recursive_triggers = OFF").await;
        peers[0]
            .run("INSERT INTO items VALUES (1,' X ','old'), (2,'y','new')")
            .await;
        settle(&mut peers, &mut hub).await;
        world.later(5);
        peers[0]
            .run("UPDATE OR REPLACE items SET code=NULL WHERE id=2")
            .await;
        settle(&mut peers, &mut hub).await;
        assert_eq!(same_everywhere(&mut peers, ITEM_ROWS).await, ["x new"]);
    }
}

/// The index folds a generated value again. Capture needs both the
/// expression lookup and the fallback when a default changes its input.
#[tokio::test]
async fn unique_expressions_on_generated_columns_send_replacements() {
    for mode in ["VIRTUAL", "STORED"] {
        let table = format!(
            "CREATE TABLE items(id INTEGER PRIMARY KEY, code TEXT NOT NULL DEFAULT 'x', title TEXT,
                [clean code] TEXT AS (trim(code)) {mode})"
        );
        let schema = &[
            table.as_str(),
            "CREATE UNIQUE INDEX codes ON items(title, lower([Clean Code])) WHERE title IS NOT NULL",
        ];
        for write in [
            "INSERT OR REPLACE INTO items VALUES (2,'x','live')",
            "UPDATE OR REPLACE items SET code=NULL WHERE id=2",
        ] {
            let world = World::new(25);
            let mut peers = peers_in(&world, 2, schema, items).await;
            let mut hub = Vec::new();
            peers[0].run("PRAGMA recursive_triggers = OFF").await;
            peers[0]
                .run("INSERT INTO items VALUES (1,' X ','live'), (2,'y','live'), (3,'X','other')")
                .await;
            settle(&mut peers, &mut hub).await;
            let removed = peers[0].gid("items", 1).await;
            world.later(5);
            let p = &mut peers[0];
            p.run(write).await;
            assert_eq!(p.int("SELECT count(*) FROM fongo_dirty").await, 2);
            let sent = p.push_in_steps(&mut hub, 1).await;
            assert!(sent.iter().any(|c| c.gid == removed && c.field == DELETED));
            settle(&mut peers, &mut hub).await;
            assert_eq!(
                same_everywhere(&mut peers, ITEM_ROWS).await,
                ["X other", "x live"]
            );
        }
    }
}

#[tokio::test]
async fn generated_columns_used_in_expressions_remain_unwritable_keys() {
    let schema = &[
        "CREATE TABLE tags(name TEXT, n TEXT GENERATED ALWAYS AS (trim(name)) UNIQUE)",
        "CREATE UNIQUE INDEX folded ON tags(lower(n))",
    ];
    let registry = Registry::new(vec![
        Collection::natural("tags", "tags", &["n"])
            .field("n")
            .field("name"),
    ])
    .unwrap();
    refused(schema, registry).await;
}

/// Check the writing connection without installing, collecting pending
/// edits or changing how the app handles same-key replacements.
#[tokio::test]
async fn replace_capture_reports_unsupported_indexes_and_stale_triggers() {
    let mut p = Peer::bare(ITEMS, items()).await;
    assert!(matches!(
        p.replica.replace_capture(&mut p.conn).await,
        Err(Error::NotInstalled)
    ));
    p.install().await;
    p.run("PRAGMA recursive_triggers = OFF").await;
    p.run("INSERT INTO items VALUES (1,'x','one')").await;
    p.run("CREATE UNIQUE INDEX folded ON items(lower(title))")
        .await;
    p.run("CREATE UNIQUE INDEX z ON items(code, substr(title,1,2))")
        .await;
    p.run("CREATE UNIQUE INDEX [a b] ON items(abs(id)) WHERE title IS NOT NULL")
        .await;
    p.run("CREATE INDEX ordinary ON items(abs(id))").await;
    p.run("CREATE TEMP TABLE other(id INTEGER)").await;
    p.run("CREATE UNIQUE INDEX temp.ignored ON other(abs(id))")
        .await;
    let schema = p.int("PRAGMA schema_version").await;
    p.run("PRAGMA query_only = ON").await;
    let report = p.replica.replace_capture(&mut p.conn).await.unwrap();
    assert!(!report.recursive_triggers);
    assert_eq!(report.unsupported_indexes, ["a b", "z"]);
    assert_eq!(report.stale_collections, ["items"]);
    assert_eq!(p.int("PRAGMA recursive_triggers").await, 0);
    assert_eq!(p.int("PRAGMA schema_version").await, schema);
    assert_eq!(p.int("SELECT count(*) FROM fongo_dirty").await, 1);
    p.run("PRAGMA query_only = OFF").await;
    p.install().await;
    p.run("PRAGMA recursive_triggers = ON").await;
    let current = p.replica.replace_capture(&mut p.conn).await.unwrap();
    assert!(current.recursive_triggers);
    assert_eq!(current.unsupported_indexes, report.unsupported_indexes);
    assert!(current.stale_collections.is_empty());
    p.run("DROP INDEX z").await;
    p.run("DROP INDEX [a b]").await;
    let supported = p.replica.replace_capture(&mut p.conn).await.unwrap();
    assert!(supported.unsupported_indexes.is_empty());
    assert!(supported.stale_collections.is_empty());
    p.suspend().await;
    assert!(matches!(
        p.replica.replace_capture(&mut p.conn).await,
        Err(Error::Suspended)
    ));
}

/// A child created offline needs a parent that the other device deleted.
/// Its reference does not imply ownership, so deleting the parent must
/// wait instead of letting SQLite cascade through the child.
#[tokio::test]
async fn a_required_reference_holds_the_delete_until_reassigned() {
    let schema = &[
        "CREATE TABLE parents(id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE TABLE children(id INTEGER PRIMARY KEY,
            parent INTEGER NOT NULL REFERENCES parents(id) ON DELETE CASCADE)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("parents", "parents", "id").field("name"),
            Collection::minted("children", "children", "id").reference("parent", "parents"),
        ])
        .unwrap()
    };
    let world = World::new(26);
    let mut peers = peers_in(&world, 2, schema, registry).await;
    let mut hub = Vec::new();
    peers[0].run("INSERT INTO parents VALUES (1,'old')").await;
    settle(&mut peers, &mut hub).await;
    let old = peers[0].gid("parents", 1).await;
    world.later(5);
    peers[0].run("INSERT INTO children VALUES (1,1)").await;
    peers[0].push(&mut hub).await;
    let child = peers[0].gid("children", 1).await;
    peers[1].run("DELETE FROM parents").await;
    peers[1].push(&mut hub).await;
    let joined = "SELECT name FROM children JOIN parents ON parent=parents.id";
    for _ in 0..2 {
        let kept = peers[0].pull(&hub).await;
        let absent = peers[1].pull(&hub).await;
        assert_eq!(kept.waiting, 2, "{kept:?}");
        assert_eq!(absent.waiting, 1, "{absent:?}");
        assert!(
            kept.held
                .iter()
                .any(|row| row.gid == old && row.reason == Some(HeldReason::StillReferenced)),
            "{kept:?}"
        );
        for applied in [&kept, &absent] {
            assert!(
                applied.held.iter().any(|row| row.gid == child
                    && row.reason
                        == Some(HeldReason::Sqlite {
                            code: libsqlite3_sys::SQLITE_CONSTRAINT_NOTNULL
                        })),
                "{applied:?}"
            );
        }
        assert_eq!(peers[0].lines(joined).await, ["old"]);
        assert!(peers[1].lines(joined).await.is_empty());
    }
    world.later(5);
    peers[0].run("INSERT INTO parents VALUES (2,'new')").await;
    peers[0].run("UPDATE children SET parent=2").await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(same_everywhere(&mut peers, joined).await, ["new"]);
    assert_eq!(
        same_everywhere(&mut peers, "SELECT name FROM parents").await,
        ["new"]
    );
    for p in &mut peers {
        assert!(p.apply(&[]).await.held.is_empty());
        assert_eq!(p.gid("children", 1).await, child);
    }
}

/// A deletion that waits for a row still naming its own has beaten the edit all the same: the
/// apply that brings it reports the edit, and none after it does.
#[tokio::test]
async fn an_edit_lost_to_a_delete_that_waits_is_reported_once() {
    let schema = &[
        "CREATE TABLE parents(id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE TABLE children(id INTEGER PRIMARY KEY,
            parent INTEGER NOT NULL REFERENCES parents(id) ON DELETE CASCADE)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("parents", "parents", "id").field("name"),
            Collection::minted("children", "children", "id").reference("parent", "parents"),
        ])
        .unwrap()
    };
    let world = World::new(28);
    let mut peers = peers_in(&world, 2, schema, registry).await;
    let mut hub = Vec::new();
    peers[0].run("INSERT INTO parents VALUES (1,'old')").await;
    settle(&mut peers, &mut hub).await;
    let old = peers[0].gid("parents", 1).await;
    world.later(5);
    peers[0].run("INSERT INTO children VALUES (1,1)").await;
    peers[0].run("UPDATE parents SET name='older'").await;
    peers[1].run("DELETE FROM parents").await;
    peers[1].push(&mut hub).await;
    let kept = peers[0].pull(&hub).await;
    assert!(
        kept.held
            .iter()
            .any(|row| row.gid == old && row.reason == Some(HeldReason::StillReferenced)),
        "{kept:?}"
    );
    let [lost] = &kept.conflicts[..] else {
        panic!("{kept:?}")
    };
    assert_eq!(
        (lost.gid, &lost.field[..], lost.remote_won),
        (old, "$deleted", true)
    );
    let again = peers[0].apply(&hub.clone()).await;
    assert_eq!(again.conflicts, [], "{again:?}");
    world.later(5);
    peers[0].run("INSERT INTO parents VALUES (2,'new')").await;
    peers[0].run("UPDATE children SET parent=2").await;
    let gone = peers[0].apply(&[]).await;
    assert!(gone.touched.iter().any(|t| t.gid == old && t.deleted));
    assert_eq!(gone.conflicts, [], "{gone:?}");
}

/// A self-reference vanishes with the deleted row. A second row in the
/// same table must still block deletion until its own write succeeds.
#[tokio::test]
async fn a_self_reference_does_not_hide_another_row_blocking_a_delete() {
    let schema = &[
        "CREATE TABLE nodes(id INTEGER PRIMARY KEY, parent INTEGER REFERENCES nodes(id) ON DELETE CASCADE)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("nodes", "nodes", "id").reference("parent", "nodes"),
        ])
        .unwrap()
    };
    let world = World::new(27);
    let mut peers = peers_in(&world, 2, schema, registry).await;
    let mut hub = Vec::new();
    peers[0].run("INSERT INTO nodes VALUES (1,1)").await;
    settle(&mut peers, &mut hub).await;
    let root = peers[0].gid("nodes", 1).await;
    peers[0].run("INSERT INTO nodes VALUES (2,1)").await;
    settle(&mut peers, &mut hub).await;
    world.later(5);
    peers[1]
        .run(
            "CREATE TRIGGER keep_parent BEFORE UPDATE OF parent ON nodes
        WHEN NEW.parent IS NULL BEGIN SELECT RAISE(IGNORE); END",
        )
        .await;
    peers[0]
        .run("UPDATE nodes SET parent=NULL WHERE id=2")
        .await;
    peers[0].run("DELETE FROM nodes WHERE id=1").await;
    peers[0].push(&mut hub).await;
    let held = peers[1].pull(&hub).await;
    assert!(
        held.held
            .iter()
            .any(|row| row.gid == root && row.reason == Some(HeldReason::StillReferenced)),
        "{held:?}"
    );
    assert_eq!(peers[1].int("SELECT count(*) FROM nodes").await, 2);
    peers[1].run("DROP TRIGGER keep_parent").await;
    assert!(peers[1].apply(&[]).await.held.is_empty());
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, "SELECT coalesce(parent,'none') FROM nodes").await,
        ["none"]
    );
}

/// Every row of every table of `peer`'s database, the kernel's among them.
async fn everything(peer: &mut Peer) -> Vec<String> {
    let mut out = Vec::new();
    for table in peer
        .lines("SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name")
        .await
    {
        let columns = peer
            .lines(&format!(
                "SELECT group_concat('quote(\"' || name || '\")', ' || '','' || ')
                   FROM pragma_table_info('{table}')"
            ))
            .await;
        let rows = format!(
            "SELECT '{table} ' || {} FROM \"{table}\" ORDER BY 1",
            columns[0]
        );
        out.extend(peer.lines(&rows).await);
    }
    out
}

/// With `PRAGMA journal_mode=OFF` SQLite undoes nothing that reached the file, and in memory
/// nothing at all, so an operation of the kernel's that failed would stand half done. Each is
/// refused before it writes anything, in the caller's transaction too, which goes on; and once the
/// database has a journal, all that waited is sent and applied.
#[tokio::test]
async fn nothing_is_written_in_a_database_without_a_journal_until_it_has_one() {
    for (file, then) in [(true, "WAL"), (true, "DELETE"), (false, "MEMORY")] {
        let dir = scratch();
        let wall = Arc::new(AtomicI64::new(1_700_000_000_000));
        let later = || {
            wall.fetch_add(5, Ordering::SeqCst);
        };
        let mut peers = Vec::new();
        for n in 0..2 {
            let (path, journal) = if file {
                (dir.0.join(format!("{n}.db")), "DELETE")
            } else {
                (PathBuf::from(":memory:"), "MEMORY")
            };
            peers.push(file_peer(&path, journal, &wall, ITEMS_AND_TAGS, items_and_tags()).await);
        }
        let mut hub = Vec::new();
        peers[0]
            .run("CREATE INDEX items_title ON items (title, note)")
            .await;
        peers[1]
            .run("CREATE INDEX items_title ON items (title, note)")
            .await;
        peers[0]
            .run(
                "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100)
                 INSERT INTO items SELECT i, 'c' || i, 'old' || i, printf('%.*c', 999, 'n') FROM n",
            )
            .await;
        settle(&mut peers, &mut hub).await;
        later();
        peers[0].run("UPDATE items SET title = 'new' || id").await;
        peers[0]
            .run("INSERT INTO tags VALUES ('t', 'red', NULL)")
            .await;
        let changes = peers[0].push(&mut hub).await;
        later();
        let (one, other) = peers.split_at_mut(1);
        let (one, other) = (&mut one[0], &mut other[0]);
        for sql in [
            "CREATE TRIGGER item AFTER INSERT ON tags BEGIN
             INSERT OR REPLACE INTO items (code, title) VALUES ('c1', 'grey'); END",
            "PRAGMA journal_mode = OFF",
            "PRAGMA cache_size = 10",
            "UPDATE items SET note = 'mine' WHERE code = 'c2'",
        ] {
            other.run(sql).await;
        }
        assert_eq!(other.lines("PRAGMA journal_mode").await, ["off"]);
        let before = everything(other).await;
        let (conn, replica) = (&mut other.conn, &other.replica);
        let mut refused = Vec::new();
        refused.push(replica.apply(conn, &changes).await.map(drop));
        let sound = everything(other).await == before;
        assert!(sound, "{then}: what a refused apply wrote stands");
        assert_eq!(other.lines("PRAGMA integrity_check").await, ["ok"]);
        let (conn, replica) = (&mut other.conn, &other.replica);
        refused.push(replica.collect(conn).await.map(drop));
        refused.push(replica.collect_step(conn, 1).await.map(drop));
        refused.push(replica.install(conn).await);
        refused.push(replica.install_step(conn, 1).await.map(drop));
        refused.push(replica.rescan(conn).await.map(drop));
        refused.push(replica.suspend(conn).await);
        refused.push(replica.resume(conn, Resume::Send).await);
        refused.push(replica.resend(conn).await.map(drop));
        refused.push(replica.give_way(conn).await.map(drop));
        refused.push(replica.acknowledge(conn, 1, &[]).await);
        refused.push(replica.release_bases(conn, 1).await.map(drop));
        refused.push(replica.uninstall(conn).await);
        for (n, refused) in refused.into_iter().enumerate() {
            let refused = refused.expect_err(&format!("{then}: call {n}")).to_string();
            assert!(refused.contains("journal_mode=OFF"), "{refused}");
        }
        assert!(everything(other).await == before, "{then}: a refusal wrote");
        // In a transaction of the application's, what it wrote itself is its own to keep.
        other.run("BEGIN").await;
        other
            .run("UPDATE items SET note = 'own' WHERE code = 'c3'")
            .await;
        let refused = other.replica.apply(&mut other.conn, &changes).await;
        assert!(refused.is_err());
        other
            .run("UPDATE items SET note = 'own' WHERE code = 'c4'")
            .await;
        other.run("COMMIT").await;
        assert_eq!(other.lines("PRAGMA integrity_check").await, ["ok"]);

        other.run(&format!("PRAGMA journal_mode = {then}")).await;
        let applied = other.replica.apply(&mut other.conn, &changes).await;
        assert!(applied.unwrap().held.is_empty());
        later();
        one.apply(&sent_by(other).await).await;
        for peer in [one, other] {
            assert_eq!(peer.lines(TAG_ROWS).await, ["t red -"]);
            let noted = "SELECT code || ' ' || title || ' ' || note FROM items
                          WHERE length(note) < 300 ORDER BY 1";
            assert_eq!(
                peer.lines(noted).await,
                ["c2 new2 mine", "c3 new3 own", "c4 new4 own"],
                "{then}"
            );
            let renamed = "SELECT count(*) FROM items WHERE title = 'new' || substr(code, 2)";
            assert_eq!(peer.int(renamed).await, 100, "{then}");
            assert_eq!(peer.lines("PRAGMA integrity_check").await, ["ok"]);
        }
    }
}
