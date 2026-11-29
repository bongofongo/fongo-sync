//! Two versions of one application, an older registry and a newer one that adds a field or a
//! collection, installed in turn on one database, as two programs of the application at
//! different versions sharing one data directory do. An edit the newer one's user makes reaches
//! every replica, whichever registry's triggers were installed when it was made. A collection the
//! older registry lacks is left without triggers by its install, so the newer one finds capture
//! lost and resumes.

mod support;

use fongo_sync_sqlite::core::Change;
use fongo_sync_sqlite::{Collection, Error, Registry, Replica, Resume};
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
/// `a` the user sets it to 'y' while the two registries install in turn, and `a` sends.
/// Where the newer install refuses, as capture lost, `a` resumes sending what changed. Returns
/// what `a` shows, what it sent, and what `b` shows after taking it.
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
    match when {
        When::BeforeOlderInstalls => {
            a.run(&edit).await;
            a.upgrade(older()).await;
        }
        When::WhileOlderInstalled => {
            a.upgrade(older()).await;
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

#[tokio::test]
#[ignore = "known fault: an edit to a field the older registry lacks, made before it installs, is adopted at the oldest clock and loses to an earlier write"]
async fn an_edit_to_a_new_field_made_before_the_older_registry_installs_is_kept() {
    assert_kept(newer, "books", "subtitle", When::BeforeOlderInstalls).await;
}

#[tokio::test]
#[ignore = "known fault: an edit to a field the older registry lacks, made while its triggers are installed, is adopted at the oldest clock and loses to an earlier write"]
async fn an_edit_to_a_new_field_made_while_the_older_registry_is_installed_is_kept() {
    assert_kept(newer, "books", "subtitle", When::WhileOlderInstalled).await;
}

#[tokio::test]
#[ignore = "known fault: an edit to a field in a set the older registry lacks, made before it installs, is never sent and the row is rewritten to an earlier write"]
async fn an_edit_to_a_new_field_in_a_set_made_before_the_older_registry_installs_is_kept() {
    assert_kept(
        newer_together,
        "books",
        "subtitle",
        When::BeforeOlderInstalls,
    )
    .await;
}

#[tokio::test]
#[ignore = "known fault: an edit to a field in a set the older registry lacks, made while its triggers are installed, is never sent and the row is rewritten to an earlier write"]
async fn an_edit_to_a_new_field_in_a_set_made_while_the_older_registry_is_installed_is_kept() {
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
