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
#[ignore = "data-loss risk K2: a collect drops the marks of a collection its registry lacks"]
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

/// The same older program takes in changes while a shelf waits for what refuses it to go.
#[tokio::test]
#[ignore = "data-loss risk K4: an apply forgets the held rows of a collection its registry lacks"]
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
