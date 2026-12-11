//! Fields whose writes are dated by a stamp the application writes beside them
//! (`Collection::field_stamped`): the latest stamp wins, whenever a replica wrote or found it.
//! Every apply and collect is checked against the reference model.

mod support;

use fongo_sync_sqlite::core::{Change, Strategy as Merge, Value};
use fongo_sync_sqlite::{Collection, Error, Registry, Replica};
use support::peer::{Peer, later, same_everywhere, settle};

const SCHEMA: &[&str] = &["CREATE TABLE choices (
        provider TEXT NOT NULL PRIMARY KEY,
        enabled INTEGER,
        at INTEGER,
        note TEXT)"];

const ROWS: &str = "SELECT provider || ' ' || quote(enabled) || ' ' || quote(at) FROM choices
                     ORDER BY provider";

/// A provider's choice, dated by `at`, beside a note merged by clock.
fn registry() -> Registry {
    Registry::new(vec![
        Collection::natural("choices", "choices", &["provider"])
            .field("provider")
            .field_stamped("enabled", "at")
            .field_with("at", Merge::Max)
            .field("note"),
    ])
    .unwrap()
}

/// A replica over the schema holding the rows `rows` writes before it first installs.
async fn found(rows: &[&str]) -> Peer {
    let mut peer = Peer::bare(SCHEMA, registry()).await;
    for sql in rows {
        peer.run(sql).await;
    }
    peer.install().await;
    peer
}

/// The changes to `field` among `sent`.
fn to(field: &str, sent: &[Change]) -> Vec<Change> {
    sent.iter().filter(|c| c.field == field).cloned().collect()
}

/// A choice a replica found at install is dated by its stamp, so one made later in real time
/// wins over one written after the install, and of two found choices the later wins, whichever
/// replica adopted more rows. A choice found with no stamp is dated as adopted and loses to any
/// stamped one.
#[tokio::test]
async fn a_choice_found_at_install_is_dated_by_its_stamp() {
    let a = found(&[
        "INSERT INTO choices (provider, enabled, at) VALUES ('crossref', 0, 2000)",
        "INSERT INTO choices (provider, enabled, at) VALUES ('openalex', 0, 3000)",
        "INSERT INTO choices (provider, enabled, at) VALUES ('arxiv', 1, NULL)",
    ])
    .await;
    let mut b = found(&[
        "INSERT INTO choices (provider, enabled, at) VALUES ('crossref', 1, 1000)",
        "INSERT INTO choices (provider, enabled, at) VALUES ('pubmed', 1, 1)",
        "INSERT INTO choices (provider, enabled, at) VALUES ('zotero', 1, 1)",
    ])
    .await;
    // After its install, b switches openalex on and arxiv off, stamped before a's openalex and
    // after a's unstamped arxiv.
    b.run("INSERT INTO choices (provider, enabled, at) VALUES ('openalex', 1, 2500)")
        .await;
    b.run("INSERT INTO choices (provider, enabled, at) VALUES ('arxiv', 0, 10)")
        .await;
    let mut peers = [a, b];
    let mut hub = Vec::new();
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, ROWS).await,
        [
            "arxiv 0 10",
            "crossref 0 2000",
            "openalex 0 3000",
            "pubmed 1 1",
            "zotero 1 1",
        ]
    );
}

/// A write stamped before the value the replica holds loses to it as soon as it is collected:
/// the row shows the winner again, and the write is sent all the same, dated by its stamp.
#[tokio::test]
async fn a_write_stamped_before_the_winner_loses_at_once_and_the_row_shows_the_winner() {
    let mut peers = [
        Peer::new(SCHEMA, registry()).await,
        Peer::new(SCHEMA, registry()).await,
    ];
    let mut hub = Vec::new();
    peers[0]
        .run("INSERT INTO choices (provider, enabled, at) VALUES ('crossref', 0, 2000)")
        .await;
    settle(&mut peers, &mut hub).await;
    peers[1]
        .run("UPDATE choices SET enabled = 1, at = 1000 WHERE provider = 'crossref'")
        .await;
    let sent = peers[1].push(&mut hub).await;
    let enabled = to("enabled", &sent);
    assert_eq!(enabled.len(), 1, "{sent:?}");
    assert_eq!(enabled[0].clock.wall_ms, 1000);
    assert_eq!(peers[1].lines(ROWS).await, ["crossref 0 2000"]);
    settle(&mut peers, &mut hub).await;
    assert_eq!(same_everywhere(&mut peers, ROWS).await, ["crossref 0 2000"]);
}

/// Two devices whose clocks disagree: the choice stamped later wins, though it was written and
/// sent first, and a choice written after it with an earlier stamp does not displace it. Two
/// choices stamped alike go to the greater counter and node, as the clock orders them.
#[tokio::test]
async fn devices_with_skewed_clocks_agree_on_the_latest_stamp() {
    let mut peers = [
        Peer::new(SCHEMA, registry()).await,
        Peer::new(SCHEMA, registry()).await,
    ];
    let mut hub = Vec::new();
    // a's clock runs ahead: it stamps 9000 for what b, on time, stamps 8000 later on.
    peers[0]
        .run("INSERT INTO choices (provider, enabled, at) VALUES ('crossref', 1, 9000)")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[1]
        .run("UPDATE choices SET enabled = 0, at = 8000 WHERE provider = 'crossref'")
        .await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(same_everywhere(&mut peers, ROWS).await, ["crossref 1 9000"]);
    peers[1]
        .run("UPDATE choices SET enabled = 0, at = 9500 WHERE provider = 'crossref'")
        .await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(same_everywhere(&mut peers, ROWS).await, ["crossref 0 9500"]);

    // Written apart, stamped alike.
    peers[0]
        .run("UPDATE choices SET enabled = 1, at = 10000 WHERE provider = 'crossref'")
        .await;
    peers[1]
        .run("UPDATE choices SET enabled = 2, at = 10000 WHERE provider = 'crossref'")
        .await;
    let mut sent = peers[0].push(&mut hub).await;
    sent.extend(peers[1].push(&mut hub).await);
    let enabled = to("enabled", &sent);
    assert_eq!(enabled.len(), 2, "{sent:?}");
    assert!(enabled.iter().all(|c| c.clock.wall_ms == 10000));
    let winner = enabled
        .iter()
        .max_by(|x, y| x.clock.cmp(&y.clock).then(x.value.total_cmp(&y.value)))
        .unwrap();
    settle(&mut peers, &mut hub).await;
    let Value::Int(value) = winner.value else {
        panic!("{winner:?}");
    };
    let want = format!("crossref {value} 10000");
    assert_eq!(same_everywhere(&mut peers, ROWS).await, [want]);
}

/// A write whose stamp is NULL, not an integer, negative or past the clock's range is dated as
/// adopted rows are, and loses to any stamped write, though made after it.
#[tokio::test]
async fn a_write_with_no_stamp_in_range_loses_to_every_stamped_write() {
    let mut peers = [
        Peer::new(SCHEMA, registry()).await,
        Peer::new(SCHEMA, registry()).await,
    ];
    let mut hub = Vec::new();
    peers[0]
        .run(
            "INSERT INTO choices (provider, enabled, at) VALUES
                ('a', 0, 1), ('b', 0, 1), ('c', 0, 1), ('d', 0, 1), ('e', 0, 1)",
        )
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[1]
        .run(
            "UPDATE choices SET enabled = 1, at = CASE provider
                WHEN 'a' THEN NULL WHEN 'b' THEN 'soon' WHEN 'c' THEN 1.5 WHEN 'd' THEN -5
                ELSE 281474976710656 END",
        )
        .await;
    let sent = peers[1].push(&mut hub).await;
    let enabled = to("enabled", &sent);
    assert_eq!(enabled.len(), 5, "{sent:?}");
    assert!(enabled.iter().all(|c| c.clock.wall_ms == 0), "{enabled:?}");
    settle(&mut peers, &mut hub).await;
    // The stamp itself merges by greatest value: text above numbers, the range's edge above 1.
    assert_eq!(
        same_everywhere(&mut peers, ROWS).await,
        [
            "a 0 1",
            "b 0 'soon'",
            "c 0 1.5",
            "d 0 1",
            "e 0 281474976710656"
        ]
    );
}

/// A choice changed with its stamp left as it was is dated as the write before it: the two share
/// a clock and the greater value wins. Neither replica takes that for another database writing as
/// one of them.
#[tokio::test]
async fn a_stamp_left_alike_shares_a_clock_and_is_no_sign_of_a_shared_node() {
    let mut peers = [
        Peer::new(SCHEMA, registry()).await,
        Peer::new(SCHEMA, registry()).await,
    ];
    let mut hub = Vec::new();
    peers[0]
        .run("INSERT INTO choices (provider, enabled, at) VALUES ('crossref', 1, 5000)")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[0]
        .run("UPDATE choices SET enabled = 0 WHERE provider = 'crossref'")
        .await;
    let sent = peers[0].push(&mut hub).await;
    let enabled = to("enabled", &hub);
    assert_eq!(enabled.len(), 2, "{sent:?}");
    assert_eq!(enabled[0].clock, enabled[1].clock);
    assert_eq!(peers[0].lines(ROWS).await, ["crossref 1 5000"]);
    for peer in &mut peers {
        let applied = peer.pull(&hub).await;
        assert!(applied.shared.is_empty(), "{applied:?}");
    }
    assert_eq!(same_everywhere(&mut peers, ROWS).await, ["crossref 1 5000"]);
}

/// A stamp far ahead is not a reading of any clock: neither the replica that collects it nor one
/// that applies it dates its next write any later for it.
#[tokio::test]
async fn a_stamp_far_ahead_moves_no_clock() {
    let mut peers = [
        Peer::new(SCHEMA, registry()).await,
        Peer::new(SCHEMA, registry()).await,
    ];
    let mut hub = Vec::new();
    let far: u64 = 4_000_000_000_000;
    peers[0]
        .run(&format!(
            "INSERT INTO choices (provider, enabled, at) VALUES ('crossref', 1, {far})"
        ))
        .await;
    settle(&mut peers, &mut hub).await;
    for peer in &mut peers {
        peer.run("UPDATE choices SET note = hex(randomblob(4))")
            .await;
        let sent = peer.push(&mut hub).await;
        let note = to("note", &sent);
        assert_eq!(note.len(), 1, "{sent:?}");
        assert!(note[0].clock.wall_ms < far / 2, "{note:?}");
    }
    settle(&mut peers, &mut hub).await;
    same_everywhere(&mut peers, ROWS).await;
}

/// A stamp is a field of the same collection, merged by greatest value and outside the key, in a
/// column of integer affinity; the field it stamps is plain, outside the key, the identities and
/// the sets.
#[tokio::test]
async fn a_stamp_that_is_not_an_integer_field_of_the_collection_is_refused() {
    let choices = || Collection::natural("choices", "choices", &["provider"]).field("provider");
    let refused = |c: Collection| {
        assert!(
            matches!(Registry::new(vec![c.clone()]), Err(Error::Registry(_))),
            "{c:?}"
        );
    };
    // Not declared, or declared in another collection.
    refused(choices().field_stamped("enabled", "at"));
    let other = Registry::new(vec![
        choices().field_stamped("enabled", "at"),
        Collection::natural("times", "times", &["at"]).field_with("at", Merge::Max),
    ]);
    assert!(matches!(other, Err(Error::Registry(_))));
    // Merged by clock, a file, a key field, or stamped itself.
    refused(choices().field_stamped("enabled", "at").field("at"));
    refused(choices().field_stamped("enabled", "at").file("at"));
    refused(choices().field_stamped("enabled", "provider"));
    refused(
        choices()
            .field_stamped("enabled", "at")
            .field_stamped("at", "enabled"),
    );
    // The stamped field in a key or a set.
    refused(
        Collection::natural("choices", "choices", &["enabled"])
            .field_stamped("enabled", "at")
            .field_with("at", Merge::Max),
    );
    refused(
        choices()
            .field_stamped("enabled", "at")
            .field_with("at", Merge::Max)
            .field("note")
            .together(&["enabled", "note"]),
    );
    assert!(
        Registry::new(vec![
            choices()
                .field_stamped("enabled", "at")
                .field_with("at", Merge::Max)
        ])
        .is_ok()
    );

    // A column of another affinity is refused at install.
    for declared in ["TEXT", "REAL", "BLOB", ""] {
        let sql = format!(
            "CREATE TABLE choices (provider TEXT NOT NULL PRIMARY KEY, enabled INTEGER, at {declared}, note TEXT)"
        );
        let mut peer = Peer::bare(&[sql.as_str()], registry()).await;
        let installed = Replica::new(registry()).install(&mut peer.conn).await;
        assert!(
            matches!(&installed, Err(Error::Registry(m)) if m.contains("stamp column")),
            "{declared}: {installed:?}"
        );
    }
}
