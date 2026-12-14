//! A write to a set of fields that change together travels and is reported whole: the outbox
//! tells where it can be cut, collecting holds back a set write too long for any envelope though
//! each of its fields fits alone, and a local write to a set and a remote one that an apply holds
//! whole are reported once, with every field of the set.

mod support;

use fongo_sync_sqlite::core::{Change, Gid, Hlc, Value};
use fongo_sync_sqlite::{Collection, Outbox, Registry, Replica, SetConflict};
use sqlx::SqliteConnection;
use support::peer::{Peer, later};

/// `note` sits between two fields of the set, so a write to the set and to `note` interleaves
/// them.
const SCHEMA: &[&str] = &["CREATE TABLE items (
    id INTEGER PRIMARY KEY,
    title TEXT,
    value TEXT,
    note TEXT,
    source TEXT,
    fetched_at INTEGER)"];

const SET: [&str; 3] = ["value", "source", "fetched_at"];

fn items(set: &[&str]) -> Collection {
    Collection::minted("items", "items", "id")
        .field("title")
        .field_reporting_conflicts("value")
        .field("note")
        .field_reporting_conflicts("source")
        .field("fetched_at")
        .together(set)
}

fn registry() -> Registry {
    Registry::new(vec![items(&SET)]).unwrap()
}

async fn peer() -> Peer {
    Peer::new(SCHEMA, registry()).await
}

/// The whole outbox, left in place.
async fn outbox(replica: &Replica, conn: &mut SqliteConnection) -> Outbox {
    replica.outbox(conn, u32::MAX).await.unwrap()
}

/// Whether a cut of `changes` after the first `at` leaves some write to the set on both sides.
fn splits(changes: &[Change], at: usize) -> bool {
    let write = |c: &Change| (c.collection.clone(), c.gid, c.clock);
    changes[..at].iter().any(|before| {
        SET.contains(&before.field.as_str())
            && changes[at..]
                .iter()
                .any(|after| write(after) == write(before) && SET.contains(&after.field.as_str()))
    })
}

fn change(field: &str, gid: u8, wall_ms: u64) -> Change {
    Change {
        collection: "items".into(),
        gid: Gid([gid; 16]),
        field: field.into(),
        value: Value::Text(field.into()),
        clock: Hlc {
            wall_ms,
            counter: 0,
            node: Gid([9; 16]),
        },
    }
}

#[tokio::test]
async fn the_outbox_is_cut_only_between_writes_to_a_set() {
    let mut a = peer().await;
    let replica = a.replica.clone();
    a.run("INSERT INTO items (title, value, note, source, fetched_at) VALUES ('Middlemarch', 'v', 'n', 's', 1)")
        .await;
    replica.collect(&mut a.conn).await.unwrap();
    later();
    a.run("INSERT INTO items (title) VALUES ('Persuasion')")
        .await;
    later();
    a.run("UPDATE items SET note = 'n2', value = 'v2' WHERE id = 1")
        .await;
    replica.collect(&mut a.conn).await.unwrap();
    let all = outbox(&replica, &mut a.conn).await;
    let changes = &all.changes;
    assert!(changes.len() > 8, "{changes:?}");
    assert!(
        (1..changes.len()).any(|at| splits(changes, at)),
        "no cut splits a set write: {changes:?}"
    );
    for n in 0..=changes.len() {
        let want = (0..=n).rev().find(|&at| !splits(changes, at)).unwrap();
        assert_eq!(all.whole(n), want, "{n}");
    }
    assert_eq!(all.finishing(), 0);
    for limit in 1..changes.len() {
        let front = replica.outbox(&mut a.conn, limit as u32).await.unwrap();
        assert_eq!(front.changes, changes[..limit]);
        let finish = (limit..=changes.len())
            .find(|&at| !splits(changes, at))
            .unwrap();
        assert_eq!(front.finishing(), finish - limit, "{limit}");
        let more = replica
            .outbox(&mut a.conn, (limit + front.finishing()) as u32)
            .await
            .unwrap();
        assert_eq!(
            more.whole(more.changes.len()),
            more.changes.len(),
            "{limit}"
        );
    }
}

#[tokio::test]
async fn a_write_goes_on_across_a_cut_only_inside_one_set() {
    let replica = Replica::new(registry());
    let at = |fields: &[&str]| -> Vec<Change> { fields.iter().map(|f| change(f, 1, 7)).collect() };
    assert!(replica.continues(&at(&["value"]), &at(&["source"])));
    assert!(replica.continues(&at(&["value", "note"]), &at(&["source"])));
    assert!(replica.continues(&at(&["title", "value"]), &at(&["note", "fetched_at"])));
    assert!(!replica.continues(&at(&["title"]), &at(&["value", "source"])));
    assert!(!replica.continues(&at(&["value", "source", "fetched_at"]), &at(&["note"])));
    assert!(!replica.continues(&[], &at(&["value"])));
    // Another entity, or another clock, is another write.
    assert!(!replica.continues(&at(&["value"]), &[change("source", 2, 7)]));
    assert!(!replica.continues(&at(&["value"]), &[change("source", 1, 8)]));

    // A receiver holds on where the next envelope carries only the field between the set's parts.
    assert!(!replica.continues(&at(&["value"]), &at(&["note"])));
    assert!(replica.write_goes_on(&at(&["value"]), &at(&["note"])));
    assert!(replica.write_goes_on(&at(&["value"]), &at(&["source"])));
    assert!(!replica.write_goes_on(&at(&["value", "source", "fetched_at"]), &at(&["note"])));
    assert!(!replica.write_goes_on(&at(&["value"]), &[change("note", 2, 7)]));
    assert!(!replica.write_goes_on(&at(&["value"]), &[change("note", 1, 8)]));
    assert!(!replica.write_goes_on(&at(&["title"]), &at(&["note"])));

    assert!(replica.ends_inside_set(&at(&["title", "value", "note"])));
    assert!(!replica.ends_inside_set(&at(&["value", "source", "fetched_at", "note"])));
    assert!(!replica.ends_inside_set(&at(&["title"])));
}

/// A replica whose registry lacks a collection cannot tell its sets, so its resend keeps each of
/// the collection's writes, one entity at one clock, whole.
#[tokio::test]
async fn a_resend_keeps_whole_each_write_to_a_collection_its_registry_lacks() {
    let mut a = peer().await;
    let mut b = Peer::new(
        &["CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT)"],
        Registry::new(vec![
            Collection::minted("shelves", "shelves", "id").field("name"),
        ])
        .unwrap(),
    )
    .await;
    b.checking = false;
    let mut log = Vec::new();
    a.run("INSERT INTO items (title, value, note, source, fetched_at) VALUES ('Middlemarch', 'v', 'n', 's', 1)")
        .await;
    later();
    a.run("INSERT INTO items (title, value) VALUES ('Persuasion', 'w')")
        .await;
    a.push(&mut log).await;
    b.pull(&log).await;
    let resent = b.replica.resend(&mut b.conn).await.unwrap();
    assert_eq!(resent, log.len());
    let all = outbox(&b.replica, &mut b.conn).await;
    let changes = &all.changes;
    let one =
        |x: &Change, y: &Change| (&x.collection, x.gid, x.clock) == (&y.collection, y.gid, y.clock);
    for at in 1..changes.len() {
        let inside = one(&changes[at - 1], &changes[at]);
        assert_eq!(
            b.replica.continues(&changes[..at], &changes[at..]),
            inside,
            "{at}: {changes:?}"
        );
        assert_eq!(all.whole(at) == at, !inside, "{at}");
    }
    assert!(!b.replica.ends_inside_set(changes));
    // Where the registry holds the collection, only the set's fields are kept together.
    let mut c = peer().await;
    c.pull(&log).await;
    c.replica.resend(&mut c.conn).await.unwrap();
    let all = outbox(&c.replica, &mut c.conn).await;
    for at in 1..all.changes.len() {
        assert_eq!(all.whole(at) == at, !splits(&all.changes, at), "{at}");
    }
}

/// The length of the envelope that the set write of the row `id` seals to, as the outbox of a
/// replica that knows no limit holds it.
async fn sealed_set(conn: &mut SqliteConnection, replica: &Replica) -> usize {
    let all = outbox(replica, conn).await;
    let set: Vec<Change> = all
        .changes
        .into_iter()
        .filter(|c| SET.contains(&c.field.as_str()))
        .collect();
    assert_eq!(set.len(), 3);
    let plain: Vec<Change> = set
        .into_iter()
        .map(|c| Change {
            gid: Gid([0; 16]),
            clock: Hlc::zero(Gid([0; 16])),
            ..c
        })
        .collect();
    fongo_sync_protocol::sealed_len(fongo_sync_protocol::encode_batch(&plain).len())
}

const HALF: usize = 300;

fn insert_long() -> String {
    let long = "x".repeat(HALF);
    format!(
        "INSERT INTO items (title, value, source, fetched_at) VALUES ('Middlemarch', '{long}', '{long}', 1)"
    )
}

#[tokio::test]
async fn a_set_write_too_long_for_one_envelope_is_held_back_whole_and_one_at_the_limit_is_sent() {
    let mut free = peer().await;
    free.run(&insert_long()).await;
    free.replica.collect(&mut free.conn).await.unwrap();
    let limit = sealed_set(&mut free.conn, &free.replica).await;
    // Each field fits alone, far below the limit.
    assert!(limit > 2 * HALF);

    for (max, held) in [(limit as u64, false), (limit as u64 - 1, true)] {
        let mut a = peer().await;
        a.checking = false;
        a.replica = Replica::new(registry()).with_max_envelope(Some(max));
        a.run(&insert_long()).await;
        let collected = a.replica.collect_reported(&mut a.conn).await.unwrap();
        let sent = outbox(&a.replica, &mut a.conn).await.changes;
        if held {
            assert_eq!(collected.too_large.len(), 1, "{max}");
            let too = &collected.too_large[0];
            assert_eq!(
                (
                    too.collection.as_str(),
                    too.key.as_str(),
                    too.field.as_str()
                ),
                ("items", "[1]", "value"),
                "the set's longest field, the first in the registry's order"
            );
            assert_eq!((too.bytes, too.max), (limit, max));
            assert!(sent.is_empty(), "{sent:?}");
            // Shortened, it is sent whole.
            a.run("UPDATE items SET source = 's'").await;
            let collected = a.replica.collect_reported(&mut a.conn).await.unwrap();
            assert!(collected.too_large.is_empty());
            let sent = outbox(&a.replica, &mut a.conn).await.changes;
            assert!(
                SET.iter().all(|f| sent.iter().any(|c| c.field == *f)),
                "{sent:?}"
            );
        } else {
            assert!(collected.too_large.is_empty(), "{max}");
            assert!(
                SET.iter().all(|f| sent.iter().any(|c| c.field == *f)),
                "{sent:?}"
            );
        }
    }
}

/// Two replicas holding one item as `a` made it, `b` with the set written again, collected and
/// not sent, and `a` with it written again later by `theirs`, not collected.
async fn edited_apart(
    b_registry: Registry,
    a_registry: Registry,
    theirs: &str,
) -> (Peer, Peer, Vec<Change>) {
    let mut a = Peer::new(SCHEMA, a_registry).await;
    let mut b = Peer::new(SCHEMA, b_registry).await;
    a.checking = false;
    b.checking = false;
    let mut log = Vec::new();
    a.run("INSERT INTO items (title, value, source, fetched_at) VALUES ('Middlemarch', 'base', 'shelf', 1)")
        .await;
    a.push(&mut log).await;
    b.pull(&log).await;
    later();
    b.run("UPDATE items SET value = 'mine', source = 'reader', fetched_at = 2")
        .await;
    b.replica.collect(&mut b.conn).await.unwrap();
    later();
    a.run(theirs).await;
    (a, b, log)
}

const THEIRS: &str = "UPDATE items SET value = 'theirs', source = 'provider', fetched_at = 3";

fn fields(set: &SetConflict) -> Vec<(String, Option<Value>, Value, Value)> {
    set.fields
        .iter()
        .map(|f| {
            (
                f.field.clone(),
                f.base.clone(),
                f.local.clone(),
                f.remote.clone(),
            )
        })
        .collect()
}

fn text(s: &str) -> Value {
    Value::Text(s.into())
}

#[tokio::test]
async fn a_local_and_a_remote_write_to_a_set_are_reported_once_with_every_field() {
    let (mut a, mut b, mut log) = edited_apart(registry(), registry(), THEIRS).await;
    a.push(&mut log).await;
    let applied = b.pull(&log).await;
    assert!(applied.conflicts.is_empty(), "{:?}", applied.conflicts);
    assert_eq!(
        applied.set_conflicts.len(),
        1,
        "{:?}",
        applied.set_conflicts
    );
    let set = &applied.set_conflicts[0];
    assert_eq!(set.collection, "items");
    assert_eq!(set.key.as_deref(), Some("[1]"));
    assert_eq!(set.gid, b.gid("items", 1).await);
    assert!(set.remote_won);
    assert_eq!(
        fields(set),
        [
            (
                "value".into(),
                Some(text("base")),
                text("mine"),
                text("theirs")
            ),
            (
                "source".into(),
                Some(text("shelf")),
                text("reader"),
                text("provider")
            ),
            (
                "fetched_at".into(),
                Some(Value::Int(1)),
                Value::Int(2),
                Value::Int(3)
            ),
        ]
    );
    assert_eq!(
        b.lines("SELECT value || ' ' || source || ' ' || fetched_at FROM items")
            .await,
        ["theirs provider 3"]
    );
    // Reported once: the same remote write applied again reports nothing.
    let again = b.apply(&log).await;
    assert!(again.set_conflicts.is_empty() && again.conflicts.is_empty());
}

#[tokio::test]
async fn a_remote_set_write_applied_in_parts_reports_each_field_on_its_own() {
    let (mut a, mut b, mut log) = edited_apart(registry(), registry(), THEIRS).await;
    let sent = a.push(&mut log).await;
    let value = sent.iter().position(|c| c.field == "value").unwrap();
    let (first, rest) = sent.split_at(value + 1);
    let first = b.apply(first).await;
    let rest = b.apply(rest).await;
    let fields = |applied: &fongo_sync_sqlite::Applied| -> Vec<String> {
        assert!(
            applied.set_conflicts.is_empty(),
            "{:?}",
            applied.set_conflicts
        );
        applied.conflicts.iter().map(|c| c.field.clone()).collect()
    };
    assert_eq!(fields(&first), ["value"]);
    assert_eq!(fields(&rest), ["source"]);
}

/// A replica whose registry draws the set narrower writes it without `fetched_at`: a replica
/// drawing it wider never holds that write whole, and reports each field on its own.
#[tokio::test]
async fn a_set_written_narrower_elsewhere_reports_each_field_on_its_own() {
    let narrower = Registry::new(vec![items(&["value", "source"])]).unwrap();
    let theirs = "UPDATE items SET value = 'theirs', source = 'provider'";
    let (mut a, mut b, mut log) = edited_apart(registry(), narrower, theirs).await;
    let sent = a.push(&mut log).await;
    assert!(!sent.iter().any(|c| c.field == "fetched_at"), "{sent:?}");
    let applied = b.pull(&log).await;
    assert!(
        applied.set_conflicts.is_empty(),
        "{:?}",
        applied.set_conflicts
    );
    let mut fields: Vec<&str> = applied.conflicts.iter().map(|c| c.field.as_str()).collect();
    fields.sort();
    assert_eq!(fields, ["source", "value"]);
}
