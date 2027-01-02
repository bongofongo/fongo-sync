//! Fields whose writes are dated by a stamp the application writes beside them
//! (`Collection::field_stamped`): the latest stamp wins, whenever a replica wrote or found it.
//! Every apply and collect is checked against the reference model.

mod support;

use fongo_sync_sqlite::core::{Change, Strategy as Merge, Value};
use fongo_sync_sqlite::{Collection, Error, HeldReason, Registry, Replica, Resume};
use support::peer::{Peer, later, same_everywhere, settle};
use support::statements::Statements;
use support::world::World;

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

/// A write whose stamp is NULL, not an integer or negative is dated as adopted rows are, and loses
/// to any stamped write, though made after it. The stamp itself is kept as none, so it holds no
/// greater value than a stamp does: the row shows the stamp it had.
#[tokio::test]
async fn a_write_with_no_stamp_loses_to_every_stamped_write_and_keeps_no_stamp() {
    let mut peers = [
        Peer::new(SCHEMA, registry()).await,
        Peer::new(SCHEMA, registry()).await,
    ];
    let mut hub = Vec::new();
    peers[0]
        .run(
            "INSERT INTO choices (provider, enabled, at) VALUES
                ('a', 0, 1), ('b', 0, 1), ('c', 0, 1), ('d', 0, 1)",
        )
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[1]
        .run(
            "UPDATE choices SET enabled = 1, at = CASE provider
                WHEN 'a' THEN NULL WHEN 'b' THEN 'soon' WHEN 'c' THEN 1.5 ELSE -5 END",
        )
        .await;
    let sent = peers[1].push(&mut hub).await;
    let enabled = to("enabled", &sent);
    assert_eq!(enabled.len(), 4, "{sent:?}");
    assert!(enabled.iter().all(|c| c.clock.wall_ms == 0), "{enabled:?}");
    let at = to("at", &sent);
    assert_eq!(at.len(), 4, "{sent:?}");
    assert!(at.iter().all(|c| c.value == Value::Null), "{at:?}");
    let rows = ["a 0 1", "b 0 1", "c 0 1", "d 0 1"];
    assert_eq!(peers[1].lines(ROWS).await, rows);
    settle(&mut peers, &mut hub).await;
    assert_eq!(same_everywhere(&mut peers, ROWS).await, rows);
}

/// A stamp more than a day past the wall time at which the device that collects it wrote it is
/// kept as a day past it, both where it dates the write and in the stamp itself, so it does not hold the field
/// for longer than a day: a write collected later with a stamp as far ahead wins over it.
#[tokio::test]
async fn a_stamp_far_ahead_is_kept_a_day_past_the_time_it_is_written() {
    const DAY: u64 = 24 * 60 * 60 * 1000;
    let now = || {
        let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
        u64::try_from(since.unwrap().as_millis()).unwrap()
    };
    let mut peers = [
        Peer::new(SCHEMA, registry()).await,
        Peer::new(SCHEMA, registry()).await,
    ];
    let mut hub = Vec::new();
    let mut kept = Vec::new();
    for (i, far) in [
        (0, "281474976710655"),
        (1, "281474976710656"),
        (0, "9223372036854775807"),
        (1, "(unixepoch() + 2 * 86400) * 1000"),
    ] {
        later();
        let before = now();
        peers[i]
            .run(&format!(
                "INSERT INTO choices (provider, enabled, at) VALUES ('crossref', {i}, {far})
                 ON CONFLICT (provider) DO UPDATE SET enabled = excluded.enabled, at = excluded.at"
            ))
            .await;
        let sent = peers[i].push(&mut hub).await;
        let after = now();
        let enabled = to("enabled", &sent);
        let at = to("at", &sent);
        assert!(enabled.len() == 1 && at.len() == 1, "{sent:?}");
        let stamp = enabled[0].clock.wall_ms;
        assert_eq!(at[0].value, Value::Int(stamp as i64), "{sent:?}");
        assert!((before + DAY..=after + DAY).contains(&stamp), "{sent:?}");
        assert!(
            kept.last().is_none_or(|last| *last < stamp),
            "{kept:?} {stamp}"
        );
        kept.push(stamp);
        assert_eq!(
            peers[i].lines(ROWS).await,
            [format!("crossref {i} {stamp}")]
        );
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, ROWS).await,
            [format!("crossref {i} {stamp}")]
        );
    }
}

/// A row an install adopts keeps its stamp against the wall time of the install: one
/// within a day of it as it is, one further ahead as a day past it.
#[tokio::test]
async fn a_stamp_found_at_install_is_kept_against_the_time_of_the_install() {
    const DAY: u64 = 24 * 60 * 60 * 1000;
    let now = || {
        let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
        u64::try_from(since.unwrap().as_millis()).unwrap()
    };
    let before = now();
    let hour_ago = before - 60 * 60 * 1000;
    let mut a = found(&[&format!(
        "INSERT INTO choices (provider, enabled, at) VALUES
            ('crossref', 1, {hour_ago}), ('pubmed', 1, 9000000000000000)"
    )])
    .await;
    let mut hub = Vec::new();
    let sent = a.push(&mut hub).await;
    let after = now();
    let sorted = |mut v: Vec<u64>| {
        v.sort_unstable();
        v
    };
    let walls = sorted(
        to("enabled", &sent)
            .iter()
            .map(|c| c.clock.wall_ms)
            .collect(),
    );
    let kept = sorted(
        to("at", &sent)
            .iter()
            .map(|c| match c.value {
                Value::Int(ms) => ms as u64,
                _ => panic!("{sent:?}"),
            })
            .collect(),
    );
    assert_eq!(kept.len(), 2, "{sent:?}");
    assert_eq!(kept[0], hour_ago, "{sent:?}");
    assert!((before + DAY..=after + DAY).contains(&kept[1]), "{sent:?}");
    assert_eq!(walls, kept, "{sent:?}");
    assert_eq!(
        a.lines(ROWS).await,
        [
            format!("crossref 1 {hour_ago}"),
            format!("pubmed 1 {}", kept[1])
        ]
    );
}

/// A row deleted and made again at its key with a stamp before the one its value held, or none,
/// shows that value again as soon as it is collected: the deletion ended the row, not the value.
#[tokio::test]
async fn a_row_made_again_with_an_earlier_stamp_shows_the_value_it_held() {
    for again in [
        "('crossref', 1, 1000, 'fresh')",
        "('crossref', 1, NULL, 'fresh')",
    ] {
        let mut peers = [
            Peer::new(SCHEMA, registry()).await,
            Peer::new(SCHEMA, registry()).await,
        ];
        let mut hub = Vec::new();
        peers[0]
            .run("INSERT INTO choices VALUES ('crossref', 0, 6000, 'old')")
            .await;
        settle(&mut peers, &mut hub).await;
        later();
        peers[1].run("DELETE FROM choices").await;
        settle(&mut peers, &mut hub).await;
        later();
        peers[0]
            .run(&format!("INSERT INTO choices VALUES {again}"))
            .await;
        peers[0].push(&mut hub).await;
        assert_eq!(peers[0].lines(ROWS).await, ["crossref 0 6000"], "{again}");
        settle(&mut peers, &mut hub).await;
        assert_eq!(same_everywhere(&mut peers, ROWS).await, ["crossref 0 6000"]);
    }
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
/// that applies it dates its next write any later for it, and the replica that wrote it does not
/// take it for a reading another database issued as its node when it comes back.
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
    peers[0].push(&mut hub).await;
    for peer in &mut peers {
        let applied = peer.pull(&hub).await;
        assert!(applied.shared.is_empty(), "{applied:?}");
    }
    // Kept a day past the time it was collected, the stamp is still past any reading since.
    let stamp = to("enabled", &hub)[0].clock.wall_ms;
    for peer in &mut peers {
        peer.run("UPDATE choices SET note = hex(randomblob(4))")
            .await;
        let sent = peer.push(&mut hub).await;
        let note = to("note", &sent);
        assert_eq!(note.len(), 1, "{sent:?}");
        assert!(note[0].clock.wall_ms < stamp, "{note:?} {stamp}");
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

/// The registry of a version that syncs `enabled` and `at` but does not stamp `enabled`.
fn unstamped() -> Registry {
    Registry::new(vec![
        Collection::natural("choices", "choices", &["provider"])
            .field("provider")
            .field("enabled")
            .field_with("at", Merge::Max)
            .field("note"),
    ])
    .unwrap()
}

/// The registry of a version that syncs another table and not `choices`.
fn without() -> Registry {
    Registry::new(vec![
        Collection::natural("others", "others", &["k"]).field("k"),
    ])
    .unwrap()
}

/// The registry of a version that syncs `choices` but not `enabled`.
fn before_enabled() -> Registry {
    Registry::new(vec![
        Collection::natural("choices", "choices", &["provider"])
            .field("provider")
            .field_with("at", Merge::Max)
            .field("note"),
    ])
    .unwrap()
}

/// A replica whose registry lacks the collection keeps a stamped write for a later registry and
/// moves its clock no further for it. Upgraded to a registry that stamps the field, it still does
/// not; upgraded to one that declares the field and does not stamp it, it takes the stamp as a
/// reading of a clock, as it would have taken the write had it declared the field all along.
#[tokio::test]
async fn a_stamp_kept_for_a_later_registry_moves_the_clock_only_of_one_that_does_not_stamp_it() {
    for (upgraded, moves) in [(registry(), false), (unstamped(), true)] {
        let schema = [
            "CREATE TABLE others (k TEXT NOT NULL PRIMARY KEY)",
            SCHEMA[0],
        ];
        let mut peers = [
            Peer::new(SCHEMA, registry()).await,
            Peer::new(&schema, without()).await,
        ];
        let mut hub = Vec::new();
        peers[0]
            .run(
                "INSERT INTO choices (provider, enabled, at) VALUES ('crossref', 1, 4000000000000)",
            )
            .await;
        settle(&mut peers, &mut hub).await;
        let stamp = to("enabled", &hub)[0].clock.wall_ms;
        peers[1].run("INSERT INTO others VALUES ('x')").await;
        let sent = peers[1].push(&mut hub).await;
        assert!(to("k", &sent)[0].clock.wall_ms < stamp, "{sent:?} {stamp}");
        peers[1].upgrade(upgraded).await;
        assert_eq!(peers[1].lines(ROWS).await, [format!("crossref 1 {stamp}")]);
        peers[1].run("UPDATE choices SET note = 'after'").await;
        let sent = peers[1].push(&mut hub).await;
        let note = to("note", &sent);
        assert_eq!(note.len(), 1, "{sent:?}");
        assert_eq!(note[0].clock.wall_ms >= stamp, moves, "{note:?} {stamp}");
    }
}

/// An upgrade that declares a stamped field over rows that already hold values for it dates each
/// value it adopts by the stamp beside it, so a value stamped later than one another replica wrote
/// before the upgrade wins over it, whether the upgrade adopts in one step or several.
#[tokio::test]
async fn an_upgrade_declaring_a_stamped_field_dates_what_it_adopts_by_its_stamp() {
    for steps in [false, true] {
        let mut peers = [
            Peer::new(SCHEMA, before_enabled()).await,
            Peer::new(SCHEMA, registry()).await,
        ];
        let mut hub = Vec::new();
        peers[0]
            .run("INSERT INTO choices VALUES ('crossref', 1, 5000, 'n'), ('pubmed', 1, 5000, 'n')")
            .await;
        settle(&mut peers, &mut hub).await;
        later();
        peers[1]
            .run("UPDATE choices SET enabled = 0, at = 3000")
            .await;
        peers[1].push(&mut hub).await;
        peers[0].pull(&hub).await;
        later();
        if steps {
            peers[0].upgrade_in_steps(registry(), 1).await;
        } else {
            peers[0].upgrade(registry()).await;
        }
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, ROWS).await,
            ["crossref 1 5000", "pubmed 1 5000"],
            "steps {steps}"
        );
    }
}

/// Rows found by an install in steps and adopted after the registry changed are adopted under the
/// registry they were found with, and dated by the stamps the current registry declares there.
#[tokio::test]
async fn rows_found_before_the_registry_changed_are_dated_by_their_stamps() {
    let noted = || {
        Registry::new(vec![
            Collection::natural("choices", "choices", &["provider"])
                .field("provider")
                .field_stamped("enabled", "at")
                .field_with("at", Merge::Max),
        ])
        .unwrap()
    };
    let mut a = Peer::bare(SCHEMA, noted()).await;
    a.checking = false;
    a.run(
        "INSERT INTO choices (provider, enabled, at) VALUES
            ('crossref', 1, 5000), ('pubmed', 1, 5000), ('zotero', 1, 5000)",
    )
    .await;
    let first = a.replica.clone();
    assert!(first.install_step(&mut a.conn, 1).await.unwrap().more);
    let mut b = Peer::new(SCHEMA, registry()).await;
    b.run(
        "INSERT INTO choices (provider, enabled, at) VALUES
            ('crossref', 0, 3000), ('pubmed', 0, 3000), ('zotero', 0, 3000)",
    )
    .await;
    a.upgrade(registry()).await;
    let mut peers = [a, b];
    let mut hub = Vec::new();
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, ROWS).await,
        ["crossref 1 5000", "pubmed 1 5000", "zotero 1 5000"]
    );
}

/// A stamp far ahead is kept a day past the wall time at which the device that collects it wrote
/// it, not past its clock's reading: a replica that declares the field without stamping it takes each kept stamp
/// for a reading and dates its own next write by it, and the collecting replica observes that
/// write, but the stamps it keeps after it are no further ahead.
#[tokio::test]
async fn far_stamps_relayed_by_a_replica_that_does_not_stamp_them_stay_a_day_ahead() {
    const DAY: u64 = 24 * 60 * 60 * 1000;
    for relay in [unstamped(), registry()] {
        let world = World::new(7);
        let mut peers = [
            Peer::in_world(&world, 0, SCHEMA, registry()).await,
            Peer::in_world(&world, 1, SCHEMA, relay).await,
        ];
        let mut hub = Vec::new();
        for round in 0..6 {
            world.later(1000);
            let wall = peers[0]
                .int("SELECT CAST(unixepoch('subsec') * 1000 AS INTEGER)")
                .await;
            let wall = u64::try_from(wall).unwrap();
            peers[0]
                .run(&format!(
                    "INSERT INTO choices (provider, enabled, at)
                     VALUES ('crossref', {round}, 4000000000000)
                     ON CONFLICT (provider)
                     DO UPDATE SET enabled = excluded.enabled, at = excluded.at"
                ))
                .await;
            let sent = peers[0].push(&mut hub).await;
            let enabled = to("enabled", &sent);
            assert_eq!(enabled.len(), 1, "{sent:?}");
            let ahead = enabled[0].clock.wall_ms - wall;
            assert!(
                (DAY..DAY + 1000).contains(&ahead),
                "round {round}: {ahead} ms ahead"
            );
            peers[1].pull(&hub).await;
            world.later(1000);
            peers[1]
                .run(&format!("UPDATE choices SET note = 'r{round}'"))
                .await;
            peers[1].push(&mut hub).await;
            peers[0].pull(&hub).await;
        }
    }
}

/// A step that collects rows marked with no time of writing, as an upgrade marks the rows it finds
/// of a collection that already holds entities from elsewhere, keeps their stamps against the
/// device's wall time, not against its clock, which a change dated ahead moved on: the upgrade in
/// steps keeps the stamp a whole one does.
#[tokio::test]
async fn rows_marked_with_no_time_keep_their_stamps_against_the_wall_in_steps() {
    const DAY: u64 = 24 * 60 * 60 * 1000;
    let others = || Collection::natural("others", "others", &["k"]).field("k");
    let prefs = || {
        Collection::minted("prefs", "prefs", "id")
            .field("provider")
            .identity(&["provider"])
            .field_stamped("enabled", "at")
            .field_with("at", Merge::Max)
    };
    let both = || Registry::new(vec![others(), prefs()]).unwrap();
    let schema = [
        "CREATE TABLE others (k TEXT NOT NULL PRIMARY KEY)",
        "CREATE TABLE prefs (id INTEGER PRIMARY KEY, provider TEXT, enabled INTEGER, at INTEGER)",
    ];
    let rows = "SELECT provider || ' ' || quote(enabled) FROM prefs ORDER BY provider";
    let mut kept = Vec::new();
    for steps in [false, true] {
        let (here, ahead) = (World::new(8), World::new(9));
        ahead.later(3 * DAY);
        let only_others = Registry::new(vec![others()]).unwrap();
        let mut peers = [
            Peer::in_world(&here, 0, &schema, only_others).await,
            Peer::in_world(&ahead, 0, &schema, both()).await,
        ];
        let mut hub = Vec::new();
        peers[0]
            .run(
                "INSERT INTO prefs (provider, enabled, at) VALUES
                    ('pubmed', 1, 9000000000000000), ('arxiv', 1, 9000000000000000)",
            )
            .await;
        peers[1].run("INSERT INTO others VALUES ('x')").await;
        peers[1]
            .run("INSERT INTO prefs (provider, enabled, at) VALUES ('crossref', 1, 1000)")
            .await;
        settle(&mut peers, &mut hub).await;
        // Written before the upgrade and marked after the rows it finds, so a step can end at
        // them.
        peers[0].run("INSERT INTO others VALUES ('y')").await;
        let wall = peers[0]
            .int("SELECT CAST(unixepoch('subsec') * 1000 AS INTEGER)")
            .await;
        let wall = u64::try_from(wall).unwrap();
        if steps {
            peers[0].upgrade_in_steps(both(), 1).await;
        } else {
            peers[0].upgrade(both()).await;
        }
        let sent = peers[0].push(&mut hub).await;
        let at: Vec<u64> = to("at", &sent)
            .iter()
            .filter_map(|c| match c.value {
                Value::Int(ms) => u64::try_from(ms).ok(),
                _ => None,
            })
            .collect();
        assert_eq!(at.len(), 2, "steps {steps}: {sent:?}");
        for at in at {
            let ahead = at - wall;
            assert!(
                (DAY..DAY + 1000).contains(&ahead),
                "steps {steps}: kept {ahead} ms past the wall"
            );
            kept.push(ahead / 1000);
        }
        settle(&mut peers, &mut hub).await;
        same_everywhere(&mut peers, rows).await;
    }
    assert!(kept.iter().all(|k| *k == kept[0]), "{kept:?}");
}

/// A stamp is kept a day past the wall time at its row's last write on the device that collects
/// it, not the time it is collected, so one collect of it, whole an hour later or in steps on a
/// copy of the database, keeps it alike.
#[tokio::test]
async fn a_stamp_is_kept_against_the_time_its_row_was_written_however_it_is_collected() {
    const DAY: u64 = 24 * 60 * 60 * 1000;
    let world = World::new(10);
    let mut peer = Peer::in_world(&world, 0, SCHEMA, registry()).await;
    world.hold(true);
    peer.run(
        "INSERT INTO choices (provider, enabled, at) VALUES ('crossref', 1, 9000000000000000)",
    )
    .await;
    let written = peer
        .int("SELECT CAST(unixepoch('subsec') * 1000 AS INTEGER)")
        .await;
    world.hold(false);
    world.later(60 * 60 * 1000);
    peer.run("INSERT INTO choices (provider, enabled, at) VALUES ('arxiv', 1, 1000)")
        .await;
    let mut copy = peer.copy(&world, 1).await;
    let kept = written + DAY as i64;
    for (how, sent) in [
        ("whole", peer.push(&mut Vec::new()).await),
        ("in steps", copy.push_in_steps(&mut Vec::new(), 1).await),
    ] {
        let at: Vec<Value> = to("at", &sent).into_iter().map(|c| c.value).collect();
        assert!(
            at.contains(&Value::Int(kept)),
            "{how}: {at:?}, written at {written}"
        );
        let enabled = to("enabled", &sent);
        assert!(
            enabled.iter().any(|c| c.clock.wall_ms == kept as u64),
            "{how}: {enabled:?}"
        );
    }
}

/// Items, and settings whose value is dated by the stamp beside it, with a count merged by greatest
/// value.
const SETTINGS: &[&str] = &[
    "CREATE TABLE items (name TEXT NOT NULL PRIMARY KEY, done INTEGER)",
    "CREATE TABLE settings (name TEXT NOT NULL PRIMARY KEY, value TEXT,
         updated_at INTEGER, uses INTEGER, note TEXT)",
];

/// The time as an application writes it, in whole seconds.
const NOW: &str = "CAST(unixepoch('subsec') AS INTEGER) * 1000";

fn settings() -> Registry {
    Registry::new(vec![
        Collection::natural("items", "items", &["name"])
            .field("name")
            .field("done"),
        Collection::natural("settings", "settings", &["name"])
            .field("name")
            .field_stamped("value", "updated_at")
            .field_with("updated_at", Merge::Max)
            .field_with("uses", Merge::Max)
            .field("note"),
    ])
    .unwrap()
}

const SETTING_ROWS: &str = "SELECT name || ' ' || COALESCE(value, '-') || ' ' ||
     COALESCE(uses, '-') || ' ' || COALESCE(note, '-') FROM settings ORDER BY 1";

/// Two replicas of [`settings`] in `world`.
async fn two(world: &World) -> [Peer; 2] {
    [
        Peer::in_world(world, 1, SETTINGS, settings()).await,
        Peer::in_world(world, 2, SETTINGS, settings()).await,
    ]
}

/// Collects on `peer` and sends what it then has to send, some of which a trigger may have written.
async fn sent_by(peer: &mut Peer) -> Vec<Change> {
    peer.replica.collect(&mut peer.conn).await.unwrap();
    let outbox = peer.replica.outbox(&mut peer.conn, u32::MAX).await.unwrap();
    let sent = peer
        .replica
        .acknowledge(&mut peer.conn, outbox.through, &outbox.changes);
    sent.await.unwrap();
    outbox.changes
}

/// A setting a trigger makes during an apply is no one's choice, whatever stamp and greatest value
/// the trigger gave it: it never replaces what a user chose before on another replica, not where
/// the setting was known and deleted here either, and a choice made here after is sent.
#[tokio::test]
async fn a_row_a_trigger_makes_during_an_apply_is_never_dated_by_its_stamp() {
    for known in [false, true] {
        for makes in [
            format!("(name, value, updated_at, uses) VALUES ('theme', 'grey', {NOW}, 9)"),
            format!("(name, updated_at, uses) VALUES ('theme', {NOW}, 9)"),
        ] {
            let world = World::new(6);
            let mut hub = Vec::new();
            let [mut one, mut other] = two(&world).await;
            let red = format!("INSERT INTO settings VALUES ('theme', 'red', {NOW}, 3, NULL)");
            if known {
                one.run(&red).await;
                other.apply(&one.push(&mut hub).await).await;
                world.later(5_000);
                one.run("DELETE FROM settings").await;
                other.apply(&one.push(&mut hub).await).await;
                world.later(5_000);
            }
            one.run("INSERT INTO items VALUES ('a', 0)").await;
            let item = one.push(&mut hub).await;
            one.run(&red).await;
            let chosen = one.push(&mut hub).await;
            world.later(5_000);
            other
                .run(&format!(
                    "CREATE TRIGGER defaults AFTER INSERT ON items
                     BEGIN INSERT OR IGNORE INTO settings {makes}; END"
                ))
                .await;
            other.replica.apply(&mut other.conn, &item).await.unwrap();
            let made = sent_by(&mut other).await;
            one.apply(&made).await;
            let context = format!("known: {known}, {makes}: {made:?}");
            assert_eq!(
                one.lines(SETTING_ROWS).await,
                ["theme red 3 -"],
                "{context}"
            );
            let applied = other.replica.apply(&mut other.conn, &chosen).await.unwrap();
            assert!(applied.held.is_empty(), "{context}: {:?}", applied.held);
            assert_eq!(
                other.lines(SETTING_ROWS).await,
                ["theme red 3 -"],
                "{context}"
            );
            world.later(5_000);
            other
                .run(&format!(
                    "UPDATE settings SET value = 'blue', updated_at = {NOW}"
                ))
                .await;
            one.apply(&sent_by(&mut other).await).await;
            assert_eq!(
                one.lines(SETTING_ROWS).await,
                ["theme blue 3 -"],
                "{context}"
            );
        }
    }
}

/// A trigger stamps the row an apply writes. The user's choice, made within the same second, or
/// without writing the stamp, is dated no earlier than it was made: it wins over one made before it
/// on another replica, whether or not that one has arrived.
#[tokio::test]
async fn a_choice_made_after_a_trigger_stamped_its_row_is_dated_when_it_was_made() {
    for stamps in [NOW, "0", "NULL"] {
        for sets in [format!(", updated_at = {NOW}"), String::new()] {
            // The replica whose node wins a tie is the one that made the older choice, or not.
            for (from, to, meanwhile) in [(0, 1, false), (1, 0, false), (0, 1, true)] {
                let world = World::new(6);
                let mut hub = Vec::new();
                let mut peers = two(&world).await;
                peers[from]
                    .run(&format!(
                        "INSERT INTO settings VALUES ('theme', 'red', {NOW}, 3, NULL)"
                    ))
                    .await;
                let sent = peers[from].push(&mut hub).await;
                peers[to].apply(&sent).await;
                peers[to]
                    .run(&format!(
                        "CREATE TRIGGER touched AFTER UPDATE OF note ON settings
                         BEGIN UPDATE settings SET updated_at = {stamps}; END"
                    ))
                    .await;
                world.later(5_000);
                peers[from].run("UPDATE settings SET note = 'n'").await;
                let noted = peers[from].push(&mut hub).await;
                let other = &mut peers[to];
                other.replica.apply(&mut other.conn, &noted).await.unwrap();
                assert!(sent_by(other).await.is_empty());
                let mut green = Vec::new();
                if meanwhile {
                    world.later(5_000);
                    peers[from]
                        .run(&format!(
                            "UPDATE settings SET value = 'green', updated_at = {NOW}"
                        ))
                        .await;
                    green = peers[from].push(&mut hub).await;
                    world.later(5_000);
                }
                let other = &mut peers[to];
                other
                    .run(&format!("UPDATE settings SET value = 'blue'{sets}"))
                    .await;
                let sent = sent_by(other).await;
                other.replica.apply(&mut other.conn, &green).await.unwrap();
                peers[from].apply(&sent).await;
                for peer in &mut peers {
                    assert_eq!(
                        peer.lines(SETTING_ROWS).await,
                        ["theme blue 3 n"],
                        "stamped {stamps}, then set{sets}: {sent:?}"
                    );
                }
                let stamp = "SELECT updated_at FROM settings";
                assert_eq!(peers[0].int(stamp).await, peers[1].int(stamp).await);
            }
        }
    }
}

/// The apply whose triggers make one setting and stamp another is stopped at each of its statements
/// in turn, made again, and delivered once more: what is sent then is what one apply would send.
#[tokio::test]
async fn an_apply_whose_triggers_stamp_rows_stopped_at_any_statement_sends_no_more_when_made_again()
{
    let mut n = 0;
    loop {
        n += 1;
        let world = World::new(6);
        let mut hub = Vec::new();
        let [mut one, mut other] = two(&world).await;
        one.run(&format!(
            "INSERT INTO settings VALUES ('font', 'serif', {NOW}, 3, NULL)"
        ))
        .await;
        other.apply(&one.push(&mut hub).await).await;
        for (event, does) in [
            (
                "INSERT ON items",
                format!("INSERT OR IGNORE INTO settings VALUES ('theme', 'grey', {NOW}, 9, NULL)"),
            ),
            (
                "UPDATE OF note ON settings",
                format!("UPDATE settings SET updated_at = {NOW}"),
            ),
        ] {
            let name = &event[..6];
            other
                .run(&format!(
                    "CREATE TRIGGER on_{name} AFTER {event} BEGIN {does}; END"
                ))
                .await;
        }
        world.later(5_000);
        one.run("INSERT INTO items VALUES ('a', 0)").await;
        one.run("UPDATE settings SET note = 'n'").await;
        let batch = one.push(&mut hub).await;
        one.run(&format!(
            "INSERT INTO settings VALUES ('theme', 'red', {NOW}, 3, NULL)"
        ))
        .await;
        one.push(&mut hub).await;
        world.later(5_000);
        let statements = Statements::watch(&mut other.conn).await;
        statements.stop_at(n);
        let stopped = other.replica.apply(&mut other.conn, &batch).await.is_err();
        statements.stop_at(0);
        for _ in 0..1 + usize::from(stopped) {
            other.replica.apply(&mut other.conn, &batch).await.unwrap();
        }
        one.apply(&sent_by(&mut other).await).await;
        assert_eq!(
            one.lines(SETTING_ROWS).await,
            ["font serif 3 n", "theme red 3 -"],
            "stopped at {n}"
        );
        world.later(5_000);
        other
            .run("UPDATE settings SET value = 'mono' WHERE name = 'font'")
            .await;
        one.apply(&sent_by(&mut other).await).await;
        assert_eq!(
            one.lines(SETTING_ROWS).await,
            ["font mono 3 n", "theme red 3 -"],
            "stopped at {n}"
        );
        if !stopped {
            assert!(n > 30, "{n}");
            return;
        }
    }
}

/// A setting a trigger made during an apply is stamped 0, which dates nothing. The user's choice
/// for it is dated when it was made even where the application leaves the stamp alone, and wins
/// over one made before it on another replica, however often what set the trigger off arrives.
#[tokio::test]
async fn a_choice_made_for_a_row_a_trigger_made_is_dated_when_it_was_made_without_a_stamp() {
    // The replica whose node wins a tie is the one that made the older choice, or not.
    for (from, to) in [(0, 1), (1, 0)] {
        for (red, sent_first) in [(true, false), (false, true), (true, true)] {
            let world = World::new(6);
            let mut hub = Vec::new();
            let mut peers = two(&world).await;
            peers[to]
                .run(&format!(
                    "CREATE TRIGGER defaults AFTER INSERT ON items BEGIN
                     INSERT OR IGNORE INTO settings VALUES ('theme', 'grey', {NOW}, NULL, NULL);
                     END"
                ))
                .await;
            peers[from].run("INSERT INTO items VALUES ('a', 0)").await;
            let item = peers[from].push(&mut hub).await;
            let mut older = Vec::new();
            world.later(5_000);
            if red {
                peers[from]
                    .run(&format!(
                        "INSERT INTO settings VALUES ('theme', 'red', {NOW}, 3, NULL)"
                    ))
                    .await;
                older = peers[from].push(&mut hub).await;
            }
            world.later(5_000);
            let other = &mut peers[to];
            for _ in 0..2 {
                other.replica.apply(&mut other.conn, &item).await.unwrap();
            }
            // What the trigger made has been sent, or is still to be.
            let mut sent = Vec::new();
            if sent_first {
                sent = sent_by(other).await;
            }
            world.later(5_000);
            other.run("UPDATE settings SET value = 'blue'").await;
            other.replica.apply(&mut other.conn, &item).await.unwrap();
            sent.extend(sent_by(other).await);
            other.replica.apply(&mut other.conn, &older).await.unwrap();
            peers[from].apply(&sent).await;
            peers[from].apply(&sent).await;
            let settled = if red {
                "theme blue 3 -"
            } else {
                "theme blue - -"
            };
            for peer in &mut peers {
                assert_eq!(peer.lines(SETTING_ROWS).await, [settled], "{sent:?}");
            }
            let stamp = "SELECT updated_at FROM settings";
            assert_eq!(peers[0].int(stamp).await, peers[1].int(stamp).await);
            // One made later still wins over it.
            world.later(5_000);
            peers[from]
                .run(&format!(
                    "UPDATE settings SET value = 'green', updated_at = {NOW}"
                ))
                .await;
            let later = peers[from].push(&mut hub).await;
            let other = &mut peers[to];
            other.replica.apply(&mut other.conn, &later).await.unwrap();
            let settled = settled.replace("blue", "green");
            assert_eq!(other.lines(SETTING_ROWS).await, [settled]);
        }
    }
}

/// A stamp of 0 that the application wrote itself says that what it dates is the oldest there is: a
/// default it changes without a stamp never wins over a choice.
#[tokio::test]
async fn a_default_an_application_stamped_0_still_loses_to_any_choice() {
    let world = World::new(6);
    let mut hub = Vec::new();
    let [mut one, mut other] = two(&world).await;
    other
        .run("INSERT INTO settings VALUES ('theme', 'grey', 0, NULL, NULL)")
        .await;
    sent_by(&mut other).await;
    one.run(&format!(
        "INSERT INTO settings VALUES ('theme', 'red', {NOW}, NULL, NULL)"
    ))
    .await;
    let chosen = one.push(&mut hub).await;
    world.later(5_000);
    other.run("UPDATE settings SET value = 'white'").await;
    one.apply(&sent_by(&mut other).await).await;
    other.apply(&chosen).await;
    for peer in [&mut one, &mut other] {
        assert_eq!(peer.lines(SETTING_ROWS).await, ["theme red - -"]);
    }
}

/// A setting a trigger made that waits, here for its size, is no one's choice after a suspend and a
/// resume either: its stamp does not win over what a user chose before on another replica.
#[tokio::test]
async fn a_row_a_trigger_made_that_waits_across_a_resume_is_still_no_ones_choice() {
    for how in [Resume::Send, Resume::Baseline] {
        let world = World::new(6);
        let mut hub = Vec::new();
        let [mut one, mut other] = two(&world).await;
        one.run("INSERT INTO items VALUES ('a', 0)").await;
        let item = one.push(&mut hub).await;
        one.run(&format!(
            "INSERT INTO settings VALUES ('theme', 'red', {NOW}, 3, NULL)"
        ))
        .await;
        one.push(&mut hub).await;
        world.later(5_000);
        other
            .run(&format!(
                "CREATE TRIGGER defaults AFTER INSERT ON items BEGIN
                 INSERT INTO settings VALUES
                     ('theme', 'grey', {NOW}, 9, printf('%.*c', 5000, 'n')); END"
            ))
            .await;
        let replica = other.replica.clone();
        let limited = replica.record_max_envelope(&mut other.conn, Some(2_000));
        assert!(limited.await.unwrap());
        other.replica.apply(&mut other.conn, &item).await.unwrap();
        assert!(sent_by(&mut other).await.is_empty());
        other.replica.suspend(&mut other.conn).await.unwrap();
        other.replica.resume(&mut other.conn, how).await.unwrap();
        let limited = replica.record_max_envelope(&mut other.conn, None);
        assert!(limited.await.unwrap());
        let sent = sent_by(&mut other).await;
        assert!(!sent.is_empty());
        one.apply(&sent).await;
        assert_eq!(
            one.lines("SELECT name || ' ' || value || ' ' || uses FROM settings")
                .await,
            ["theme red 3"],
            "{how:?}"
        );
    }
}

/// What a row a trigger makes holds of a field merged by greatest value goes with it where the row
/// cannot be without: in its key, which names its record, or in a column that takes no NULL.
#[tokio::test]
async fn a_row_a_trigger_makes_is_sent_with_the_greatest_values_it_cannot_be_without() {
    let schema = [
        "CREATE TABLE items (name TEXT NOT NULL PRIMARY KEY)",
        "CREATE TABLE levels (level INTEGER NOT NULL PRIMARY KEY, label TEXT, best INTEGER)",
        "CREATE TABLE scores (name TEXT NOT NULL PRIMARY KEY, best INTEGER NOT NULL, last INTEGER)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::natural("items", "items", &["name"]).field("name"),
            Collection::natural("levels", "levels", &["level"])
                .field_with("level", Merge::Max)
                .field("label")
                .field_with("best", Merge::Max),
            Collection::natural("scores", "scores", &["name"])
                .field("name")
                .field_with("best", Merge::Max)
                .field_with("last", Merge::Max),
        ])
        .unwrap()
    };
    let makes = [
        (
            "INSERT INTO levels VALUES (3, 'three', 7)",
            "SELECT level || ' ' || label || ' ' || COALESCE(best, '-') FROM levels",
            "3 three -",
        ),
        (
            "INSERT INTO scores VALUES ('a', 7, 8)",
            "SELECT name || ' ' || best || ' ' || COALESCE(last, '-') FROM scores",
            "a 7 -",
        ),
    ];
    for (does, rows, expected) in makes {
        let world = World::new(6);
        let mut hub = Vec::new();
        let mut one = Peer::in_world(&world, 1, &schema, registry()).await;
        let mut other = Peer::in_world(&world, 2, &schema, registry()).await;
        one.run("INSERT INTO items VALUES ('a')").await;
        let item = one.push(&mut hub).await;
        other
            .run(&format!(
                "CREATE TRIGGER makes AFTER INSERT ON items BEGIN {does}; END"
            ))
            .await;
        let applied = other.replica.apply(&mut other.conn, &item).await.unwrap();
        assert!(applied.held.is_empty(), "{does}: {:?}", applied.held);
        let sent = sent_by(&mut other).await;
        let applied = one.replica.apply(&mut one.conn, &sent).await.unwrap();
        assert!(applied.held.is_empty(), "{does}: {:?}", applied.held);
        for peer in [&mut one, &mut other] {
            assert_eq!(peer.lines(rows).await, [expected], "{does}: {sent:?}");
        }
    }
}

/// Items, and scores known by a code, whose best is merged by greatest value.
const SCORES: [&str; 2] = [
    "CREATE TABLE items (name TEXT NOT NULL PRIMARY KEY)",
    "CREATE TABLE scores (id INTEGER PRIMARY KEY, code TEXT UNIQUE, value TEXT,
         updated_at INTEGER, best INTEGER, note TEXT)",
];

fn scores() -> Registry {
    Registry::new(vec![
        Collection::natural("items", "items", &["name"]).field("name"),
        Collection::minted("scores", "scores", "id")
            .field("code")
            .field_stamped("value", "updated_at")
            .field_with("updated_at", Merge::Max)
            .field_with("best", Merge::Max)
            .field("note")
            .identity(&["code"]),
    ])
    .unwrap()
}

/// A greatest value a trigger put in a row without an identity is sent with the user's edit of the
/// row, as no other replica has the record, and left out where the edit gives the row an identity
/// another's record has. A stamp dates nothing in either.
#[tokio::test]
async fn a_greatest_value_a_trigger_made_is_sent_only_where_it_can_win_over_no_ones() {
    let rows =
        "SELECT COALESCE(code, '-') || ' ' || value || ' ' || best || ' ' || COALESCE(note, '-')
                  FROM scores ORDER BY 1";
    for (edit, settled) in [
        ("note = 'n'", &["- grey 9 n", "z red 3 -"][..]),
        ("code = 'z'", &["z red 3 -"]),
        ("code = 'z', best = 10", &["z red 10 -"]),
        ("code = 'z', value = 'blue'", &["z blue 3 -"]),
    ] {
        let world = World::new(6);
        let mut hub = Vec::new();
        let mut one = Peer::in_world(&world, 1, &SCORES, scores()).await;
        let mut other = Peer::in_world(&world, 2, &SCORES, scores()).await;
        one.run("INSERT INTO items VALUES ('a')").await;
        let item = one.push(&mut hub).await;
        one.run(&format!(
            "INSERT INTO scores VALUES (1, 'z', 'red', {NOW}, 3, NULL)"
        ))
        .await;
        let red = one.push(&mut hub).await;
        world.later(5_000);
        other
            .run(&format!(
                "CREATE TRIGGER makes AFTER INSERT ON items BEGIN
                 INSERT INTO scores (value, updated_at, best) VALUES ('grey', {NOW}, 9); END"
            ))
            .await;
        other.replica.apply(&mut other.conn, &item).await.unwrap();
        world.later(5_000);
        other.run(&format!("UPDATE scores SET {edit}")).await;
        let sent = sent_by(&mut other).await;
        one.apply(&sent).await;
        other.replica.apply(&mut other.conn, &red).await.unwrap();
        for peer in [&mut one, &mut other] {
            assert_eq!(peer.lines(rows).await, settled, "{edit}: {sent:?}");
        }
    }
}

/// What a trigger put in a row without an identity is no one's also where the user's write takes the
/// row to another id: of a record another replica has, it replaces nothing the user left alone. So
/// too where the row waits for its size first, where the edits are collected in steps, and where a
/// collect is stopped at any statement and made again.
#[tokio::test]
async fn what_a_trigger_put_in_a_row_is_no_ones_where_the_user_gives_the_row_another_id() {
    let rows =
        "SELECT code || ' ' || value || ' ' || best || ' ' || COALESCE(substr(note, 1, 2), '-')
                  FROM scores WHERE code IS NOT NULL";
    for (edit, settled) in [
        ("id = 50, code = 'z'", "z red 3 -"),
        ("id = 50, code = 'z', best = 10", "z red 10 -"),
        ("id = 50, code = 'z', value = 'blue'", "z blue 3 -"),
        (
            "id = 50, code = 'z', note = printf('%.*c', 5000, 'n')",
            "z red 3 nn",
        ),
    ] {
        let world = World::new(6);
        let mut hub = Vec::new();
        let mut one = Peer::in_world(&world, 1, &SCORES, scores()).await;
        let mut from = Peer::in_world(&world, 2, &SCORES, scores()).await;
        one.run("INSERT INTO items VALUES ('a')").await;
        let item = one.push(&mut hub).await;
        one.run(&format!(
            "INSERT INTO scores VALUES (1, 'z', 'red', {NOW}, 3, NULL)"
        ))
        .await;
        let red = one.push(&mut hub).await;
        world.later(5_000);
        from.run(&format!(
            "CREATE TRIGGER makes AFTER INSERT ON items BEGIN
             INSERT INTO scores (value, updated_at, best) VALUES ('grey', {NOW}, 9); END"
        ))
        .await;
        from.replica.apply(&mut from.conn, &item).await.unwrap();
        limit(&mut from, Some(2_000)).await;
        world.later(5_000);
        from.run(&format!("UPDATE scores SET {edit}")).await;
        from.run("INSERT INTO items VALUES ('b')").await;
        for n in 0.. {
            let at = format!("{edit}, stopped at {n}");
            let mut other = from.copy(&world, 3).await;
            let statements = Statements::watch(&mut other.conn).await;
            statements.stop_at(n);
            let mut stopped = false;
            loop {
                match other.replica.collect_step(&mut other.conn, 1).await {
                    Ok(step) if !step.more => break,
                    Ok(_) => {}
                    Err(e) => {
                        assert!(!stopped, "{at}: {e}");
                        stopped = true;
                        statements.stop_at(0);
                    }
                }
            }
            statements.stop_at(0);
            limit(&mut other, None).await;
            let sent = sent_by(&mut other).await;
            let mut last = one.copy(&world, 4).await;
            last.apply(&sent).await;
            other.replica.apply(&mut other.conn, &red).await.unwrap();
            for peer in [&mut last, &mut other] {
                assert_eq!(peer.lines(rows).await, [settled], "{at}: {sent:?}");
            }
            assert_eq!(
                other.int("SELECT count(*) FROM fongo_found").await,
                0,
                "{at}"
            );
            if n > 0 && !stopped {
                assert!(n > 20, "{at}");
                break;
            }
        }
    }
}

/// The marks say that a row came from the id it was made at only until it is written again.
#[tokio::test]
#[ignore = "known loss: a row a trigger made, taken to another id and then edited, is sent whole as the user's"]
async fn what_a_trigger_put_in_a_row_is_no_ones_where_the_row_is_edited_after_its_id_is() {
    edited_after_all_is_said(
        "UPDATE scores SET id = 50; UPDATE scores SET code = 'z'",
        "",
    )
    .await;
}

/// A build before what a trigger put in a row was kept left nothing that tells it from the user's.
#[tokio::test]
#[ignore = "known loss: a row a trigger made under a build that kept nothing of it is sent whole as the user's"]
async fn what_a_trigger_put_in_a_row_under_an_earlier_build_is_no_ones() {
    edited_after_all_is_said(
        "UPDATE scores SET code = 'z'",
        "DELETE FROM fongo_found WHERE batch = -2",
    )
    .await;
}

/// A record `z` of one replica outlasts the value a trigger of another put in a row that the user
/// then makes that record by `edits`, where the database first had `before` done to it.
async fn edited_after_all_is_said(edits: &str, before: &str) {
    let world = World::new(6);
    let mut hub = Vec::new();
    let mut one = Peer::in_world(&world, 1, &VISITS, visits()).await;
    let mut other = Peer::in_world(&world, 2, &VISITS, visits()).await;
    other
        .run(
            "CREATE TRIGGER makes AFTER INSERT ON visits BEGIN
             INSERT INTO scores (note) VALUES ('made'); END",
        )
        .await;
    one.run("INSERT INTO visits VALUES (9)").await;
    let visit = one.push(&mut hub).await;
    one.run("INSERT INTO scores (code, note) VALUES ('z', 'written')")
        .await;
    one.push(&mut hub).await;
    other.replica.apply(&mut other.conn, &visit).await.unwrap();
    other.run(before).await;
    world.later(5_000);
    other.run(edits).await;
    let sent = sent_by(&mut other).await;
    one.apply(&sent).await;
    assert_eq!(one.lines(BESTS).await, ["z - written"], "{sent:?}");
}

/// A write of what the row holds already changes nothing that could be seen in it.
#[tokio::test]
#[ignore = "known loss: a value the user writes over the same one of a trigger's is sent as no one's"]
async fn a_value_the_user_writes_over_the_same_one_of_a_triggers_is_the_users() {
    let world = World::new(6);
    let mut hub = Vec::new();
    let mut one = Peer::in_world(&world, 1, &VISITS, visits()).await;
    let mut other = Peer::in_world(&world, 2, &VISITS, visits()).await;
    other
        .run(
            "CREATE TRIGGER makes AFTER INSERT ON visits BEGIN
             INSERT INTO scores (note) VALUES ('same'); END",
        )
        .await;
    one.run("INSERT INTO visits VALUES (9)").await;
    let visit = one.push(&mut hub).await;
    one.run("INSERT INTO scores (code, note) VALUES ('z', 'older')")
        .await;
    one.push(&mut hub).await;
    other.replica.apply(&mut other.conn, &visit).await.unwrap();
    world.later(5_000);
    other
        .run("UPDATE scores SET code = 'z', note = 'same'")
        .await;
    let sent = sent_by(&mut other).await;
    one.apply(&sent).await;
    assert_eq!(one.lines(BESTS).await, ["z - same"], "{sent:?}");
}

/// Nor does it win where the row was sent before the user gave it the identity: what someone wrote
/// in the record it then joins is not replaced by what no one did.
#[tokio::test]
#[ignore = "known loss: a trigger's greatest value sent before its row had an identity wins over one written"]
async fn a_greatest_value_a_trigger_made_wins_over_no_ones_when_its_row_is_named_later() {
    let world = World::new(6);
    let mut hub = Vec::new();
    let mut one = Peer::in_world(&world, 1, &VISITS, visits()).await;
    let mut other = Peer::in_world(&world, 2, &VISITS, visits()).await;
    other
        .run(
            "CREATE TRIGGER makes AFTER INSERT ON visits BEGIN
             INSERT INTO scores (best) VALUES (NEW.n); END",
        )
        .await;
    one.run("INSERT INTO visits VALUES (9)").await;
    let visit = one.push(&mut hub).await;
    one.run("INSERT INTO scores (code, best) VALUES ('z', 3)")
        .await;
    let written = one.push(&mut hub).await;
    other.replica.apply(&mut other.conn, &visit).await.unwrap();
    world.later(5_000);
    let mut sent = Vec::new();
    for edit in ["note = 'n'", "code = 'z'"] {
        other.run(&format!("UPDATE scores SET {edit}")).await;
        sent.extend(sent_by(&mut other).await);
        world.later(5_000);
    }
    one.apply(&sent).await;
    let applied = other.replica.apply(&mut other.conn, &written).await;
    applied.unwrap();
    for peer in [&mut one, &mut other] {
        assert_eq!(peer.lines(BESTS).await, ["z 3 n"], "{sent:?}");
    }
}

/// Where the user's edit gives the row an identity no other replica is known to have, the greatest
/// value the trigger put there is not sent, as it would win over that of a record yet to come, but
/// it is not taken from the row either: it stays as this replica's own, and is said to be, until
/// the user writes another or a record brings one. So too where the collect of the edit is stopped
/// at any statement and made again.
#[tokio::test]
async fn a_greatest_value_a_trigger_made_stays_in_the_row_the_user_gives_an_identity() {
    let rows =
        "SELECT code || ' ' || value || ' ' || COALESCE(best, '-') || ' ' || COALESCE(note, '-')
                  FROM scores ORDER BY 1";
    let mut n = 0;
    loop {
        n += 1;
        let world = World::new(6);
        let mut hub = Vec::new();
        let mut one = Peer::in_world(&world, 1, &SCORES, scores()).await;
        let mut other = Peer::in_world(&world, 2, &SCORES, scores()).await;
        one.run("INSERT INTO items VALUES ('a')").await;
        let item = one.push(&mut hub).await;
        other
            .run(&format!(
                "CREATE TRIGGER makes AFTER INSERT ON items BEGIN
                 INSERT INTO scores (value, updated_at, best) VALUES ('grey', {NOW}, 9); END"
            ))
            .await;
        other.replica.apply(&mut other.conn, &item).await.unwrap();
        world.later(5_000);
        other.run("UPDATE scores SET code = 'z'").await;
        let statements = Statements::watch(&mut other.conn).await;
        statements.stop_at(n);
        let stopped = other.replica.collect(&mut other.conn).await.is_err();
        statements.stop_at(0);
        let sent = sent_by(&mut other).await;
        assert!(sent.iter().all(|c| c.field != "best"), "{n}: {sent:?}");
        assert_eq!(other.lines(rows).await, ["z grey 9 -"], "stopped at {n}");
        let own = |key: &str| [("scores".to_string(), key.to_string(), "best".to_string())];
        let kept = other.replica.inspect(&mut other.conn).await.unwrap();
        assert_eq!(kept.pinned, own("[1]"), "stopped at {n}");
        one.apply(&sent).await;
        assert_eq!(one.lines(rows).await, ["z grey - -"], "stopped at {n}");
        // What changes besides takes it from neither the row nor what is sent.
        world.later(5_000);
        one.run("UPDATE scores SET note = 'n'").await;
        let noted = one.push(&mut hub).await;
        other.replica.apply(&mut other.conn, &noted).await.unwrap();
        other.run("UPDATE scores SET value = 'blue'").await;
        let sent = sent_by(&mut other).await;
        assert!(sent.iter().all(|c| c.field != "best"), "{n}: {sent:?}");
        one.apply(&sent).await;
        assert_eq!(other.lines(rows).await, ["z blue 9 n"], "stopped at {n}");
        // The next that is written takes its place: the user's, or another replica's, though less.
        world.later(5_000);
        let best = match n % 2 {
            0 => {
                other.run("UPDATE scores SET best = 10").await;
                10
            }
            _ => {
                one.run("UPDATE scores SET best = 3").await;
                3
            }
        };
        let theirs = one.push(&mut hub).await;
        other.replica.apply(&mut other.conn, &theirs).await.unwrap();
        one.apply(&sent_by(&mut other).await).await;
        for peer in [&mut one, &mut other] {
            assert_eq!(peer.lines(rows).await, [format!("z blue {best} n")], "{n}");
            assert_eq!(peer.int("SELECT count(*) FROM fongo_pins").await, 0, "{n}");
        }
        if !stopped {
            assert!(n > 20, "{n}");
            return;
        }
    }
}

/// Visits, and scores known by a code, whose best is merged by greatest value.
const VISITS: [&str; 2] = [
    "CREATE TABLE visits (n INTEGER NOT NULL PRIMARY KEY)",
    "CREATE TABLE scores (id INTEGER PRIMARY KEY, code TEXT UNIQUE, best INTEGER,
         note TEXT UNIQUE)",
];

/// The same, each best the number of a rank, which it follows where that changes.
const RANKED: [&str; 3] = [
    VISITS[0],
    "CREATE TABLE ranks (n INTEGER PRIMARY KEY)",
    "CREATE TABLE scores (id INTEGER PRIMARY KEY, code TEXT UNIQUE,
         best INTEGER REFERENCES ranks (n) ON UPDATE CASCADE, note TEXT UNIQUE)",
];

const BESTS: &str =
    "SELECT code || ' ' || COALESCE(best, '-') || ' ' || COALESCE(note, '-') FROM scores
      ORDER BY code DESC";

const KEPT: &str = "SELECT key || ' ' || field || ' ' || shown FROM fongo_pins ORDER BY 1";

fn visits() -> Registry {
    Registry::new(vec![
        Collection::natural("visits", "visits", &["n"]).field("n"),
        Collection::minted("scores", "scores", "id")
            .field("code")
            .field_with("best", Merge::Max)
            .field("note")
            .identity(&["code"]),
    ])
    .unwrap()
}

/// Two replicas of [`VISITS`]. At the second a visit of 9 makes a score, to which the user has
/// given a code, and there is the trigger `then` besides.
async fn visited(then: &str, hub: &mut Vec<Change>) -> (World, Peer, Peer) {
    visited_over(&VISITS, then, None, hub).await
}

/// [`visited`], of the tables `schema` makes, where the user keeps `best`, if any, on resuming
/// before the score has a code.
async fn visited_over(
    schema: &[&str],
    then: &str,
    best: Option<i64>,
    hub: &mut Vec<Change>,
) -> (World, Peer, Peer) {
    let world = World::new(6);
    let mut one = Peer::in_world(&world, 1, schema, visits()).await;
    let mut other = Peer::in_world(&world, 2, schema, visits()).await;
    other
        .run(&format!(
            "CREATE TRIGGER makes AFTER INSERT ON visits WHEN NEW.n = 9 BEGIN
             INSERT INTO scores (best) VALUES (NEW.n); END;
             CREATE TRIGGER {then}; END"
        ))
        .await;
    one.run("INSERT INTO visits VALUES (9)").await;
    let visit = one.push(hub).await;
    if schema == RANKED {
        other.run("INSERT INTO ranks VALUES (9), (12)").await;
    }
    other.replica.apply(&mut other.conn, &visit).await.unwrap();
    if let Some(best) = best {
        // A row that waits, here for its size, is not sent on resuming.
        let replica = other.replica.clone();
        let limited = replica.record_max_envelope(&mut other.conn, Some(2_000));
        assert!(limited.await.unwrap());
        other.replica.suspend(&mut other.conn).await.unwrap();
        other
            .run(&format!(
                "UPDATE scores SET best = {best}, note = printf('%.*c', 5000, 'n')"
            ))
            .await;
        let resumed = other.replica.resume(&mut other.conn, Resume::Baseline);
        resumed.await.unwrap();
        let limited = replica.record_max_envelope(&mut other.conn, None);
        assert!(limited.await.unwrap());
        other.run("UPDATE scores SET note = NULL").await;
    }
    world.later(5_000);
    other.run("UPDATE scores SET code = 'z'").await;
    let sent = sent_by(&mut other).await;
    assert!(sent.iter().all(|c| c.field != "best"), "{sent:?}");
    one.apply(&sent).await;
    assert_eq!(one.lines(BESTS).await, ["z - -"]);
    let best = best.unwrap_or(9);
    assert_eq!(other.lines(BESTS).await, [format!("z {best} -")]);
    assert_eq!(other.lines(KEPT).await, [format!("[1] best {best}")]);
    world.later(5_000);
    (world, one, other)
}

/// The greatest value a trigger put in a row the user then gave an identity is the trigger's to
/// raise, unlike one the user kept: the write that has it do so is made, whether it is of another
/// row or of that one, and what the trigger puts there stays as this replica's own. So too where
/// the apply is stopped at any statement and made again, and where it is made twice.
#[tokio::test]
async fn a_greatest_value_a_trigger_made_in_a_row_given_an_identity_gives_way_to_the_trigger() {
    let cases = [
        (
            "raises AFTER INSERT ON visits BEGIN
             UPDATE scores SET best = NEW.n WHERE NEW.n > COALESCE(best, 0)",
            "INSERT INTO visits VALUES (12)",
            "z 12 -",
        ),
        (
            "raises AFTER UPDATE OF note ON scores BEGIN
             UPDATE scores SET best = 12 WHERE id = NEW.id",
            "UPDATE scores SET note = 'n'",
            "z 12 n",
        ),
        // The row is written anew where it was, as the same score.
        (
            "raises AFTER INSERT ON visits WHEN NEW.n = 12 BEGIN
             INSERT OR REPLACE INTO scores (id, code, best) VALUES (1, 'z', NEW.n)",
            "INSERT INTO visits VALUES (12)",
            "z 12 -",
        ),
    ];
    for (then, write, expected) in cases {
        let mut n = 0;
        loop {
            n += 1;
            let at = format!("{then}, stopped at {n}");
            let mut hub = Vec::new();
            let (world, mut one, mut other) = visited(then, &mut hub).await;
            one.run(write).await;
            let sent = one.push(&mut hub).await;
            let statements = Statements::watch(&mut other.conn).await;
            statements.stop_at(n);
            let stopped = other.replica.apply(&mut other.conn, &sent).await.is_err();
            statements.stop_at(0);
            for _ in 0..2 {
                let applied = other.replica.apply(&mut other.conn, &sent).await.unwrap();
                assert!(applied.held.is_empty(), "{at}: {:?}", applied.held);
                assert_eq!(other.lines(BESTS).await, [expected], "{at}");
                assert_eq!(other.lines(KEPT).await, ["[1] best 12"], "{at}");
            }
            let own = sent_by(&mut other).await;
            assert!(own.is_empty(), "{at}: {own:?}");
            // What another replica then writes shows.
            world.later(5_000);
            one.run("UPDATE scores SET best = 3, note = 'm'").await;
            let theirs = one.push(&mut hub).await;
            let applied = other.replica.apply(&mut other.conn, &theirs).await.unwrap();
            assert!(applied.held.is_empty(), "{at}: {:?}", applied.held);
            if !then.contains("OF note") {
                assert_eq!(other.lines(BESTS).await, ["z 3 m"], "{at}");
            }
            assert!(other.lines(KEPT).await.is_empty(), "{at}");
            if !stopped {
                assert!(n > 20, "{at}");
                break;
            }
        }
    }
}

/// Where the trigger would take that value from the row, and leave no greater one of the same score
/// there, the write waits and is reported, as nothing else holds the value: not where the row goes,
/// for good or to be made anew, not where another comes to its place, and not where the value goes
/// or falls. The value is then as it was, and once the user has written another the write is made.
/// So too where the apply is stopped at any statement and made again.
#[tokio::test]
async fn a_write_whose_trigger_would_take_a_greatest_value_kept_in_a_row_away_waits() {
    for then in [
        "INSERT OR REPLACE INTO scores (code, best) VALUES ('z', NEW.n)",
        "INSERT OR REPLACE INTO scores (id, code) VALUES (1, 'z')",
        "INSERT OR REPLACE INTO scores (id, code, best) VALUES (1, 'y', NEW.n)",
        "UPDATE scores SET id = 5, best = NEW.n",
        "UPDATE scores SET id = 5",
        "UPDATE scores SET code = 'y', best = NEW.n",
        "UPDATE scores SET best = NULL",
        "UPDATE scores SET best = 5",
        "DELETE FROM scores",
    ] {
        let mut n = 0;
        loop {
            n += 1;
            let at = format!("{then}, stopped at {n}");
            let mut hub = Vec::new();
            let then = format!("takes AFTER INSERT ON visits WHEN NEW.n = 12 BEGIN {then}");
            let (world, mut one, mut other) = visited(&then, &mut hub).await;
            one.run("INSERT INTO visits VALUES (12)").await;
            let visit = one.push(&mut hub).await;
            let statements = Statements::watch(&mut other.conn).await;
            statements.stop_at(n);
            let stopped = other.replica.apply(&mut other.conn, &visit).await.is_err();
            statements.stop_at(0);
            for _ in 0..2 {
                let applied = other.replica.apply(&mut other.conn, &visit).await.unwrap();
                assert_eq!(other.lines(BESTS).await, ["z 9 -"], "{at}");
                assert_eq!(other.lines(KEPT).await, ["[1] best 9"], "{at}");
                assert_eq!(other.lines("SELECT n || '' FROM visits").await, ["9"]);
                let [held] = applied.held.as_slice() else {
                    panic!("{at}: {:?}", applied.held);
                };
                let code = libsqlite3_sys::SQLITE_CONSTRAINT_TRIGGER;
                assert_eq!(held.reason, Some(HeldReason::Sqlite { code }), "{at}");
            }
            // Written by the user, the value is sent, and then no longer keeps the visit waiting.
            world.later(5_000);
            other.run("UPDATE scores SET best = 10").await;
            let own = sent_by(&mut other).await;
            assert!(own.iter().any(|c| c.value == Value::Int(10)), "{own:?}");
            let applied = other.replica.apply(&mut other.conn, &visit).await.unwrap();
            assert!(applied.held.is_empty(), "{at}: {:?}", applied.held);
            assert_eq!(other.int("SELECT count(*) FROM visits").await, 2, "{at}");
            one.apply(&own).await;
            assert_eq!(one.lines(BESTS).await, ["z 10 -"], "{at}");
            if !stopped {
                assert!(n > 20, "{at}");
                break;
            }
        }
    }
}

/// A row whose own write is tried again in a later round of the apply, as one whose note another
/// row has yet to give up, keeps what a trigger raised its greatest value to in an earlier one. So
/// too where the apply is stopped at any statement and made again.
#[tokio::test]
async fn a_greatest_value_a_trigger_raised_stays_where_the_row_is_written_in_a_later_round() {
    let then = "raises AFTER INSERT ON visits BEGIN
                UPDATE scores SET best = NEW.n WHERE code = 'z' AND NEW.n > COALESCE(best, 0)";
    let mut n = 0;
    loop {
        n += 1;
        let mut hub = Vec::new();
        let (world, mut one, mut other) = visited(then, &mut hub).await;
        one.run("UPDATE scores SET note = 'a'").await;
        one.run("INSERT INTO scores (code, note) VALUES ('y', 'b')")
            .await;
        let noted = one.push(&mut hub).await;
        other.replica.apply(&mut other.conn, &noted).await.unwrap();
        assert_eq!(other.lines(BESTS).await, ["z 9 a", "y - b"]);
        world.later(5_000);
        one.run("INSERT INTO visits VALUES (12)").await;
        for (note, code) in [("NULL", "z"), ("'a'", "y"), ("'b'", "z")] {
            one.run(&format!(
                "UPDATE scores SET note = {note} WHERE code = '{code}'"
            ))
            .await;
        }
        let sent = one.push(&mut hub).await;
        let statements = Statements::watch(&mut other.conn).await;
        statements.stop_at(n);
        let stopped = other.replica.apply(&mut other.conn, &sent).await.is_err();
        statements.stop_at(0);
        for _ in 0..2 {
            let applied = other.replica.apply(&mut other.conn, &sent).await.unwrap();
            assert!(applied.held.is_empty(), "{n}: {:?}", applied.held);
            assert_eq!(other.lines(BESTS).await, ["z 12 b", "y - a"], "{n}");
            assert_eq!(other.lines(KEPT).await, ["[1] best 12"], "{n}");
        }
        assert!(sent_by(&mut other).await.is_empty(), "{n}");
        if !stopped {
            assert!(n > 20, "{n}");
            break;
        }
    }
}

/// A greatest value whose column follows another row's by an `ON UPDATE` action is not the
/// trigger's to raise, as nothing would tell that the row is off what it is due: the write waits,
/// and is reported. So too where the apply is stopped at any statement and made again.
#[tokio::test]
async fn a_write_whose_trigger_would_raise_a_kept_value_that_follows_anothers_waits() {
    let then = "raises AFTER INSERT ON visits BEGIN
                UPDATE scores SET best = NEW.n WHERE NEW.n > COALESCE(best, 0)";
    let mut n = 0;
    loop {
        n += 1;
        let mut hub = Vec::new();
        let (_world, mut one, mut other) = visited_over(&RANKED, then, None, &mut hub).await;
        one.run("INSERT INTO visits VALUES (12)").await;
        let visit = one.push(&mut hub).await;
        let statements = Statements::watch(&mut other.conn).await;
        statements.stop_at(n);
        let stopped = other.replica.apply(&mut other.conn, &visit).await.is_err();
        statements.stop_at(0);
        for _ in 0..2 {
            let applied = other.replica.apply(&mut other.conn, &visit).await.unwrap();
            let [held] = applied.held.as_slice() else {
                panic!("{n}: {:?}", applied.held);
            };
            assert_eq!(held.reason, Some(HeldReason::StillReferenced), "{n}");
            assert_eq!(other.lines(BESTS).await, ["z 9 -"], "{n}");
            assert_eq!(other.lines(KEPT).await, ["[1] best 9"], "{n}");
        }
        if !stopped {
            assert!(n > 20, "{n}");
            break;
        }
    }
}

/// A value the user kept on resuming in a row a trigger had made is the user's, also once the user
/// has given the row an identity, and a write whose trigger would raise it waits.
#[tokio::test]
async fn a_value_the_user_kept_before_a_row_had_an_identity_is_not_the_triggers_to_change() {
    let then = "raises AFTER INSERT ON visits BEGIN
                UPDATE scores SET best = NEW.n WHERE NEW.n > COALESCE(best, 0)";
    let mut n = 0;
    loop {
        n += 1;
        let mut hub = Vec::new();
        let (_world, mut one, mut other) = visited_over(&VISITS, then, Some(10), &mut hub).await;
        one.run("INSERT INTO visits VALUES (12)").await;
        let visit = one.push(&mut hub).await;
        let statements = Statements::watch(&mut other.conn).await;
        statements.stop_at(n);
        let stopped = other.replica.apply(&mut other.conn, &visit).await.is_err();
        statements.stop_at(0);
        for _ in 0..2 {
            let applied = other.replica.apply(&mut other.conn, &visit).await.unwrap();
            assert_eq!(other.lines(BESTS).await, ["z 10 -"], "{n}");
            assert_eq!(other.lines(KEPT).await, ["[1] best 10"], "{n}");
            let [held] = applied.held.as_slice() else {
                panic!("{n}: {:?}", applied.held);
            };
            let code = libsqlite3_sys::SQLITE_CONSTRAINT_TRIGGER;
            assert_eq!(held.reason, Some(HeldReason::Sqlite { code }), "{n}");
        }
        if !stopped {
            assert!(n > 20, "{n}");
            break;
        }
    }
}

/// Nor does the value go from the row where it is on resuming that the user gives the row an identity
/// and keeps it so: it is not sent, and stays as this replica's own, the trigger's to raise, or the
/// user's where the user wrote it too. So too where the resume is stopped at any statement and made
/// again.
#[tokio::test]
async fn a_greatest_value_stays_in_a_row_a_trigger_made_whose_identity_is_kept_on_resuming() {
    let schema = [
        VISITS[0],
        VISITS[1],
        "CREATE TRIGGER makes AFTER INSERT ON visits WHEN NEW.n = 9 BEGIN
         INSERT INTO scores (best) VALUES (NEW.n); END",
        "CREATE TRIGGER raises AFTER INSERT ON visits WHEN NEW.n = 12 BEGIN
         UPDATE scores SET best = NEW.n WHERE NEW.n > COALESCE(best, 0); END",
    ];
    for (seen, edit, best, users) in [
        (Seen::Suspended, "code = 'z'", 9, false),
        (Seen::Lost, "code = 'z'", 9, false),
        (Seen::Suspended, "code = 'z', best = 10", 10, true),
    ] {
        let world = World::new(6);
        let mut hub = Vec::new();
        let mut one = Peer::in_world(&world, 1, &VISITS, visits()).await;
        let mut from = Peer::in_world(&world, 2, &schema, visits()).await;
        one.run("INSERT INTO visits VALUES (9)").await;
        let visit = one.push(&mut hub).await;
        from.replica.apply(&mut from.conn, &visit).await.unwrap();
        world.later(5_000);
        match seen {
            Seen::Lost => from.run("DROP TRIGGER fongo_scores_au").await,
            _ => from.replica.suspend(&mut from.conn).await.unwrap(),
        }
        from.run(&format!("UPDATE scores SET {edit}")).await;
        for n in 1.. {
            let at = format!("{seen:?}, {edit}, stopped at {n}");
            let mut other = from.copy(&world, 2 + n).await;
            let stopped = resumes_stopped_at(&mut other, Resume::Baseline, n).await;
            let sent = sent_by(&mut other).await;
            assert!(sent.iter().all(|c| c.field != "best"), "{at}: {sent:?}");
            let row = format!("z {best} -");
            assert_eq!(other.lines(BESTS).await, [row.as_str()], "{at}");
            assert_eq!(
                other.lines(KEPT).await,
                [format!("[1] best {best}")],
                "{at}"
            );
            let mut last = one.copy(&world, 1_000).await;
            last.replica.apply(&mut last.conn, &sent).await.unwrap();
            assert_eq!(last.lines(BESTS).await, ["z - -"], "{at}");
            // The trigger may raise what it put there, and not what the user wrote.
            world.later(5_000);
            last.run("INSERT INTO visits VALUES (12)").await;
            let raising = sent_by(&mut last).await;
            let applied = other.replica.apply(&mut other.conn, &raising).await;
            assert_eq!(applied.unwrap().held.is_empty(), !users, "{at}");
            let best = if users { best } else { 12 };
            assert_eq!(other.lines(BESTS).await, [format!("z {best} -")], "{at}");
            // What is next written takes its place.
            world.later(5_000);
            last.run("UPDATE scores SET best = 3").await;
            let theirs = sent_by(&mut last).await;
            other.replica.apply(&mut other.conn, &theirs).await.unwrap();
            let best = if users { 12 } else { 3 };
            assert_eq!(other.lines(BESTS).await, [format!("z {best} -")], "{at}");
            assert!(other.lines(KEPT).await.is_empty(), "{at}");
            if !stopped {
                assert!(n > 20, "{at}");
                break;
            }
        }
    }
}

/// So too where the row waits for its size as it is resumed, and the user then shortens it: only
/// that edit is the user's, and the value stays. A collect is stopped at any statement and made again.
#[tokio::test]
async fn a_greatest_value_stays_where_its_row_waits_as_its_identity_is_kept_on_resuming() {
    let world = World::new(6);
    let mut hub = Vec::new();
    let mut one = Peer::in_world(&world, 1, &VISITS, visits()).await;
    let mut from = Peer::in_world(&world, 2, &VISITS, visits()).await;
    from.run(
        "CREATE TRIGGER makes AFTER INSERT ON visits BEGIN
         INSERT INTO scores (best) VALUES (NEW.n); END",
    )
    .await;
    one.run("INSERT INTO visits VALUES (9)").await;
    let visit = one.push(&mut hub).await;
    from.replica.apply(&mut from.conn, &visit).await.unwrap();
    world.later(5_000);
    limit(&mut from, Some(2_000)).await;
    from.replica.suspend(&mut from.conn).await.unwrap();
    from.run("UPDATE scores SET code = 'z', note = printf('%.*c', 5000, 'n')")
        .await;
    let kept = Resume::Baseline;
    from.replica.resume(&mut from.conn, kept).await.unwrap();
    world.later(5_000);
    from.run("UPDATE scores SET note = 'n'").await;
    for n in 0.. {
        let mut other = from.copy(&world, 3).await;
        let statements = Statements::watch(&mut other.conn).await;
        statements.stop_at(n);
        let stopped = other.replica.collect(&mut other.conn).await.is_err();
        statements.stop_at(0);
        let sent = sent_by(&mut other).await;
        assert!(sent.iter().all(|c| c.field != "best"), "{n}: {sent:?}");
        let mut last = one.copy(&world, 4).await;
        last.apply(&sent).await;
        assert_eq!(last.lines(BESTS).await, ["z - n"], "{n}");
        assert_eq!(other.lines(BESTS).await, ["z 9 n"], "{n}");
        assert_eq!(other.lines(KEPT).await, ["[1] best 9"], "{n}");
        if n > 0 && !stopped {
            assert!(n > 10, "{n}");
            break;
        }
    }
}

/// Once the user keeps another value there on resuming, it is the user's, and a write whose
/// trigger would overwrite it waits.
#[tokio::test]
async fn a_value_the_user_keeps_in_place_of_a_triggers_is_not_the_triggers_to_change() {
    let mut hub = Vec::new();
    let then = "raises AFTER INSERT ON visits BEGIN
                UPDATE scores SET best = NEW.n WHERE NEW.n > COALESCE(best, 0)";
    let (_world, mut one, mut other) = visited(then, &mut hub).await;
    other.replica.suspend(&mut other.conn).await.unwrap();
    other.run("UPDATE scores SET best = 10").await;
    let resumed = other.replica.resume(&mut other.conn, Resume::Baseline);
    resumed.await.unwrap();
    one.run("INSERT INTO visits VALUES (12)").await;
    let visit = one.push(&mut hub).await;
    for _ in 0..2 {
        let applied = other.replica.apply(&mut other.conn, &visit).await.unwrap();
        let [held] = applied.held.as_slice() else {
            panic!("{:?}", applied.held);
        };
        let code = libsqlite3_sys::SQLITE_CONSTRAINT_TRIGGER;
        assert_eq!(held.reason, Some(HeldReason::Sqlite { code }));
        assert_eq!(other.lines(BESTS).await, ["z 10 -"]);
    }
    // Given up, it no longer keeps the visit waiting.
    other.run("UPDATE scores SET best = 11").await;
    let own = sent_by(&mut other).await;
    assert!(own.iter().any(|c| c.value == Value::Int(11)), "{own:?}");
    let applied = other.replica.apply(&mut other.conn, &visit).await.unwrap();
    assert!(applied.held.is_empty(), "{:?}", applied.held);
}

/// Scores known by a code, each the best of its slot, where no two of a slot are as good.
const SLOTTED: [&str; 2] = [
    VISITS[0],
    "CREATE TABLE scores (id INTEGER PRIMARY KEY, code TEXT UNIQUE, best INTEGER,
         slot INTEGER NOT NULL, note TEXT, UNIQUE (best, slot))",
];

const SLOTS: &str = "SELECT code || ' ' || COALESCE(best, '-') || ' ' || slot FROM scores
      ORDER BY code DESC";

/// Two replicas of [`SLOTTED`]. At the second a visit of 9 made the score z in slot 1, to which the
/// user has given its code, and the first wrote y, a 9 in slot 2: a swap of their slots has one of
/// them give up its best for a while. The trigger `then` is there besides. Returned with whether z
/// is the one that does.
async fn slotted(seed: u64, then: &str, hub: &mut Vec<Change>) -> (World, Peer, Peer, bool) {
    let registry = || {
        Registry::new(vec![
            Collection::natural("visits", "visits", &["n"]).field("n"),
            Collection::minted("scores", "scores", "id")
                .field("code")
                .field_with("best", Merge::Max)
                .field("slot")
                .field("note")
                .identity(&["code"]),
        ])
        .unwrap()
    };
    let world = World::new(seed);
    let mut one = Peer::in_world(&world, 1, &SLOTTED, registry()).await;
    let mut other = Peer::in_world(&world, 2, &SLOTTED, registry()).await;
    other
        .run(&format!(
            "CREATE TRIGGER makes AFTER INSERT ON visits WHEN NEW.n = 9 BEGIN
             INSERT INTO scores (best, slot) VALUES (NEW.n, 1); END;
             CREATE TRIGGER notes AFTER INSERT ON visits WHEN NEW.n = 20 BEGIN
             UPDATE scores SET note = 'x' WHERE code = 'y'; END;
             CREATE TRIGGER {then}; END"
        ))
        .await;
    one.run("INSERT INTO visits VALUES (9)").await;
    let visit = one.push(hub).await;
    other.replica.apply(&mut other.conn, &visit).await.unwrap();
    world.later(5_000);
    other.run("UPDATE scores SET code = 'z'").await;
    one.apply(&sent_by(&mut other).await).await;
    one.run("INSERT INTO scores (code, best, slot) VALUES ('y', 9, 2)")
        .await;
    let y = one.push(hub).await;
    let applied = other.replica.apply(&mut other.conn, &y).await.unwrap();
    assert!(applied.held.is_empty(), "{:?}", applied.held);
    assert_eq!(other.lines(SLOTS).await, ["z 9 1", "y 9 2"]);
    assert_eq!(other.lines(KEPT).await, ["[1] best 9"]);
    let id = other.int("SELECT id FROM scores WHERE code = 'y'").await;
    let parked = other.gid("scores", 1).await < other.gid("scores", id).await;
    world.later(5_000);
    (world, one, other, parked)
}

/// Seeds of [`slotted`], with whether z is the one to give its best up.
const PARKED: [(u64, bool); 2] = [(6, false), (9, true)];

/// Swaps the slots of the two scores.
const SWAP: &str = "UPDATE scores SET slot = 3 WHERE code = 'z';
                    UPDATE scores SET slot = 3 - slot WHERE code = 'y';
                    UPDATE scores SET slot = 3 - (SELECT slot FROM scores WHERE code = 'y')
                     WHERE code = 'z'";

/// A row whose greatest value gives way for a while, for another row to take its place among unique
/// ones, has it back in a write of the kernel's own, and a trigger may raise it in answer to that
/// one too: what the trigger puts there is then kept, and put back the next time it gives way. So
/// too where either apply is stopped at any statement and made again, and where it is made twice.
#[tokio::test]
async fn a_greatest_value_a_trigger_raises_as_it_is_put_back_stays() {
    let then = "raises AFTER UPDATE OF slot ON scores WHEN NEW.code = 'z' AND NEW.slot = 2 BEGIN
                UPDATE scores SET best = 12 WHERE id = NEW.id";
    for (seed, z) in PARKED {
        let mut hub = Vec::new();
        let (world, mut one, mut from, parked) = slotted(seed, then, &mut hub).await;
        assert_eq!(parked, z, "{seed}");
        let mut sent = Vec::new();
        for writes in [
            &[SWAP][..],
            &[
                "UPDATE scores SET best = 12 WHERE code = 'y'",
                SWAP,
                "INSERT INTO visits VALUES (20)",
            ],
        ] {
            for write in writes {
                one.run(write).await;
            }
            sent.push(one.push(&mut hub).await);
            world.later(5_000);
        }
        for n in 1.. {
            let at = format!("stopped at {n}, z parked: {z}");
            let mut other = from.copy(&world, 2 + n).await;
            let statements = Statements::watch(&mut other.conn).await;
            let mut stopped = false;
            for (sent, expected) in sent.iter().zip([["z 12 2", "y 9 1"], ["z 12 1", "y 12 2"]]) {
                statements.stop_at(n);
                stopped |= other.replica.apply(&mut other.conn, sent).await.is_err();
                statements.stop_at(0);
                for _ in 0..2 {
                    let applied = other.replica.apply(&mut other.conn, sent).await.unwrap();
                    assert!(applied.held.is_empty(), "{at}: {:?}", applied.held);
                    assert_eq!(other.lines(SLOTS).await, expected, "{at}");
                    assert_eq!(other.lines(KEPT).await, ["[1] best 12"], "{at}");
                }
                let own = sent_by(&mut other).await;
                assert!(own.is_empty(), "{at}: {own:?}");
            }
            if !stopped {
                assert!(n > 20, "{at}");
                break;
            }
        }
    }
}

/// Where the trigger would leave less there than it was, or nothing, both rows stay as they were
/// and are reported: nothing else holds the value.
#[tokio::test]
async fn a_write_that_puts_a_greatest_value_back_waits_where_a_trigger_would_take_it() {
    for best in ["5", "NULL"] {
        let then = format!(
            "takes AFTER UPDATE OF slot ON scores WHEN NEW.code = 'z' AND NEW.slot = 2 BEGIN
             UPDATE scores SET best = {best} WHERE id = NEW.id"
        );
        for (seed, z) in PARKED {
            let mut hub = Vec::new();
            let (world, mut one, mut from, parked) = slotted(seed, &then, &mut hub).await;
            assert_eq!(parked, z, "{seed}");
            one.run(SWAP).await;
            let sent = one.push(&mut hub).await;
            for n in 1.. {
                let at = format!("{best}, stopped at {n}, z parked: {z}");
                let mut other = from.copy(&world, 2 + n).await;
                let statements = Statements::watch(&mut other.conn).await;
                statements.stop_at(n);
                let stopped = other.replica.apply(&mut other.conn, &sent).await.is_err();
                statements.stop_at(0);
                for _ in 0..2 {
                    let applied = other.replica.apply(&mut other.conn, &sent).await.unwrap();
                    assert_eq!(other.lines(SLOTS).await, ["z 9 1", "y 9 2"], "{at}");
                    assert_eq!(other.lines(KEPT).await, ["[1] best 9"], "{at}");
                    assert_eq!(applied.held.len(), 2, "{at}: {:?}", applied.held);
                }
                // Once the trigger lets it be, both are made.
                other.run("DROP TRIGGER takes").await;
                let applied = other.replica.apply(&mut other.conn, &sent).await.unwrap();
                assert!(applied.held.is_empty(), "{at}: {:?}", applied.held);
                assert_eq!(other.lines(SLOTS).await, ["z 9 2", "y 9 1"], "{at}");
                assert_eq!(other.lines(KEPT).await, ["[1] best 9"], "{at}");
                if !stopped {
                    assert!(n > 20, "{at}");
                    break;
                }
            }
        }
    }
}

/// One that gave way for a while and was put back is still the trigger's to raise, and one the user
/// kept is still not, whether or not any trigger ran as it was put back.
#[tokio::test]
async fn a_greatest_value_that_gave_way_for_a_while_is_whose_it_was() {
    let then = "raises AFTER INSERT ON visits WHEN NEW.n = 12 BEGIN
                UPDATE scores SET best = NEW.n WHERE code = 'z'";
    for (kept, watched) in [(false, false), (false, true), (true, false), (true, true)] {
        for (seed, z) in PARKED {
            let mut hub = Vec::new();
            let (world, mut one, mut other, parked) = slotted(seed, then, &mut hub).await;
            assert_eq!(parked, z, "{seed}");
            let at = format!("z parked: {parked}, kept: {kept}, watched: {watched}");
            if kept {
                // The user's own, as good as y's too.
                for best in [8, 9] {
                    other.replica.suspend(&mut other.conn).await.unwrap();
                    other
                        .run(&format!("UPDATE scores SET best = {best} WHERE code = 'z'"))
                        .await;
                    let resumed = other.replica.resume(&mut other.conn, Resume::Baseline);
                    resumed.await.unwrap();
                }
            }
            one.run(SWAP).await;
            if watched {
                one.run("INSERT INTO visits VALUES (20)").await;
            }
            let swapped = one.push(&mut hub).await;
            let applied = other.replica.apply(&mut other.conn, &swapped).await;
            assert!(applied.unwrap().held.is_empty(), "{at}");
            assert_eq!(other.lines(SLOTS).await, ["z 9 2", "y 9 1"], "{at}");
            assert_eq!(other.lines(KEPT).await, ["[1] best 9"], "{at}");
            world.later(5_000);
            one.run("INSERT INTO visits VALUES (12)").await;
            let visit = one.push(&mut hub).await;
            let applied = other.replica.apply(&mut other.conn, &visit).await.unwrap();
            let best = if kept { 9 } else { 12 };
            assert_eq!(applied.held.len(), usize::from(kept), "{at}: {applied:?}");
            assert_eq!(
                other.lines(SLOTS).await,
                [format!("z {best} 2"), "y 9 1".into()]
            );
            assert_eq!(other.lines(KEPT).await, [format!("[1] best {best}")]);
        }
    }
}

/// A trigger that does otherwise in the write than it did as the write was tried, here by how many
/// changes the connection made, takes nothing either: it raises the value, or the write waits. So
/// too where the apply is stopped at any statement and made again.
#[tokio::test]
async fn a_greatest_value_stays_though_a_trigger_does_otherwise_the_second_time() {
    let then = "turns AFTER INSERT ON visits WHEN NEW.n = 12 BEGIN
                UPDATE scores SET best = CASE WHEN total_changes() < (SELECT n FROM bound)
                 THEN 50 ELSE 3 END WHERE code = 'z'";
    let bound = "CREATE TABLE bound (n INTEGER)";
    let schema = [VISITS[0], VISITS[1], bound];
    let mut hub = Vec::new();
    let (world, mut one, mut from) = visited_over(&schema, then, None, &mut hub).await;
    one.run("INSERT INTO visits VALUES (12)").await;
    let visit = one.push(&mut hub).await;
    let mut turned = 0;
    let mut seen = [0; 2];
    for more in 0..100 {
        for n in 0.. {
            let mut other = from.copy(&world, 3 + more).await;
            other
                .run(&format!(
                    "INSERT INTO bound SELECT total_changes() + {more}"
                ))
                .await;
            let at = format!("{more} more, stopped at {n}");
            let statements = Statements::watch(&mut other.conn).await;
            statements.stop_at(n);
            let stopped = other.replica.apply(&mut other.conn, &visit).await.is_err();
            let turns = statements.started("ROLLBACK TO fongo_again") > 0;
            statements.stop_at(0);
            for _ in 0..2 {
                let applied = other.replica.apply(&mut other.conn, &visit).await.unwrap();
                let held = !applied.held.is_empty();
                seen[usize::from(held)] += 1;
                let best = if held { 9 } else { 50 };
                assert_eq!(other.lines(BESTS).await, [format!("z {best} -")], "{at}");
                assert_eq!(other.lines(KEPT).await, [format!("[1] best {best}")]);
            }
            // Stopped at each only where the two do differ.
            turned += u32::from(turns);
            if n == 0 && !turns || n > 0 && !stopped {
                break;
            }
        }
    }
    assert!(turned > 1 && !seen.contains(&0), "{turned} {seen:?}");
}

/// A trigger that reaches the value only in the write, and did not as the write was tried, takes
/// nothing either, whether or not it wrote another row both times: the write waits and is reported.
/// So too where the apply is stopped at any statement and made again.
#[tokio::test]
async fn a_greatest_value_stays_where_a_trigger_reaches_its_row_only_the_second_time() {
    let turned = "WHERE code = 'z' AND total_changes() >= (SELECT n FROM bound)";
    let bound = "CREATE TABLE bound (n INTEGER)";
    let schema = [VISITS[0], VISITS[1], bound];
    for takes in [
        format!(
            "UPDATE scores SET note = 'x' WHERE code = 'y';
             UPDATE scores SET best = 3 {turned}"
        ),
        format!("UPDATE scores SET best = NULL {turned}"),
        format!("DELETE FROM scores {turned}"),
    ] {
        let then = format!("turns AFTER INSERT ON visits WHEN NEW.n = 12 BEGIN {takes}");
        let mut hub = Vec::new();
        let (world, mut one, mut from) = visited_over(&schema, &then, None, &mut hub).await;
        one.run("INSERT INTO scores (code, note) VALUES ('y', 'b')")
            .await;
        let y = one.push(&mut hub).await;
        from.replica.apply(&mut from.conn, &y).await.unwrap();
        one.run("INSERT INTO visits VALUES (12)").await;
        let visit = one.push(&mut hub).await;
        let mut turned = 0;
        for more in 0..60 {
            for n in 0.. {
                let mut other = from.copy(&world, 3 + more).await;
                other
                    .run(&format!(
                        "INSERT INTO bound SELECT total_changes() + {more}"
                    ))
                    .await;
                let at = format!("{takes}, {more} more, stopped at {n}");
                let statements = Statements::watch(&mut other.conn).await;
                statements.stop_at(n);
                let stopped = other.replica.apply(&mut other.conn, &visit).await.is_err();
                let turns = statements.started("ROLLBACK TO fongo_again") > 0;
                statements.stop_at(0);
                for _ in 0..2 {
                    let applied = other.replica.apply(&mut other.conn, &visit).await.unwrap();
                    let held = !applied.held.is_empty();
                    let code = libsqlite3_sys::SQLITE_CONSTRAINT_TRIGGER;
                    let reason = Some(HeldReason::Sqlite { code });
                    assert!(applied.held.iter().all(|h| h.reason == reason), "{at}");
                    let note = if held || !takes.contains("'x'") {
                        "b"
                    } else {
                        "x"
                    };
                    let rows = ["z 9 -".to_string(), format!("y - {note}")];
                    assert_eq!(other.lines(BESTS).await, rows, "{at}");
                    assert_eq!(other.lines(KEPT).await, ["[1] best 9"], "{at}");
                    let visits = other.int("SELECT count(*) FROM visits").await;
                    assert_eq!(visits, if held { 1 } else { 2 }, "{at}");
                }
                if n == 0 && turns {
                    // What the user then changes in the row is all that is sent of it.
                    other
                        .run("UPDATE scores SET note = 'm' WHERE code = 'z'")
                        .await;
                    let own = sent_by(&mut other).await;
                    let own: Vec<_> = own.iter().map(|c| c.field.as_str()).collect();
                    assert_eq!(own, ["note"], "{at}");
                }
                // Stopped at each only where the two do differ.
                turned += u32::from(turns);
                if n == 0 && !turns || n > 0 && !stopped {
                    break;
                }
            }
        }
        assert!(turned > 1, "{takes}: {turned}");
    }
}

/// So does an edit of the user's that waits to be sent, here for its size, which nothing else holds
/// either: where a trigger reaches its row only in the write, or does there what it did not before,
/// the write waits, and the edit is sent once it can be.
#[tokio::test]
async fn an_edit_that_waits_stays_where_a_trigger_reaches_its_row_only_the_second_time() {
    let turned = "total_changes() >= (SELECT n FROM bound)";
    let bound = "CREATE TABLE bound (n INTEGER)";
    let schema = [VISITS[0], VISITS[1], bound];
    let rows = "SELECT code || ' ' || COALESCE(best, '-') || ' ' || length(note) FROM scores
                 ORDER BY code DESC";
    for takes in [
        format!(
            "UPDATE scores SET note = 'x' WHERE code = 'y';
             UPDATE scores SET note = 'taken' WHERE code = 'z' AND {turned}"
        ),
        format!("UPDATE scores SET note = iif({turned}, 'taken', note) WHERE code = 'z'"),
        format!("DELETE FROM scores WHERE code = 'z' AND {turned}"),
    ] {
        let world = World::new(6);
        let mut hub = Vec::new();
        let mut one = Peer::in_world(&world, 1, &schema, visits()).await;
        let mut from = Peer::in_world(&world, 2, &schema, visits()).await;
        from.run(&format!(
            "CREATE TRIGGER turns AFTER INSERT ON visits WHEN NEW.n = 12 BEGIN {takes}; END"
        ))
        .await;
        one.run("INSERT INTO scores (code, best, note) VALUES ('y', 1, 'b1'), ('z', 2, 'b2')")
            .await;
        let found = one.push(&mut hub).await;
        from.replica.apply(&mut from.conn, &found).await.unwrap();
        world.later(5_000);
        limit(&mut from, Some(2_000)).await;
        from.run("UPDATE scores SET note = printf('%.*c', 5000, 'n') WHERE code = 'z'")
            .await;
        assert!(sent_by(&mut from).await.is_empty());
        one.run("INSERT INTO visits VALUES (12)").await;
        let visit = one.push(&mut hub).await;
        let mut turned = 0;
        for more in 0..60 {
            for n in 0.. {
                let mut other = from.copy(&world, 3 + more).await;
                other
                    .run(&format!(
                        "INSERT INTO bound SELECT total_changes() + {more}"
                    ))
                    .await;
                let at = format!("{takes}, {more} more, stopped at {n}");
                let statements = Statements::watch(&mut other.conn).await;
                statements.stop_at(n);
                let stopped = other.replica.apply(&mut other.conn, &visit).await.is_err();
                let turns = statements.started("ROLLBACK TO fongo_again") > 0;
                statements.stop_at(0);
                for _ in 0..2 {
                    let applied = other.replica.apply(&mut other.conn, &visit).await.unwrap();
                    let held = applied.held.iter().any(|h| h.collection == "visits");
                    let y = if held || !takes.contains("'x'") { 2 } else { 1 };
                    let shown = ["z 2 5000".to_string(), format!("y 1 {y}")];
                    assert_eq!(other.lines(rows).await, shown, "{at}");
                    let visits = other.int("SELECT count(*) FROM visits").await;
                    assert_eq!(visits, i64::from(!held), "{at}");
                }
                if n == 0 && turns {
                    limit(&mut other, None).await;
                    let own = sent_by(&mut other).await;
                    let own: Vec<_> = own.iter().map(|c| c.field.as_str()).collect();
                    assert_eq!(own, ["note"], "{at}");
                }
                turned += u32::from(turns);
                if n == 0 && !turns || n > 0 && !stopped {
                    break;
                }
            }
        }
        assert!(turned > 1, "{takes}: {turned}");
    }
}

/// A trigger that replaces the row of such an edit only in the write, which runs no trigger of the
/// row it removes, takes nothing either. One that writes elsewhere, a row at a key it draws anew
/// each time included, has its write made beside the edit, which is left as it was, as is the count
/// of the writes made here.
#[tokio::test]
async fn an_edit_that_waits_stays_where_a_trigger_replaces_its_row_only_the_second_time() {
    let turned = "total_changes() >= (SELECT n FROM bound)";
    let unique = "CREATE TABLE scores (id INTEGER PRIMARY KEY, code TEXT UNIQUE, best INTEGER,
                  note TEXT)";
    let schema = [VISITS[0], unique, "CREATE TABLE bound (n INTEGER)"];
    let marks = "SELECT key || ' ' || at || ' ' || seq || ' ' || gone FROM fongo_dirty";
    let world = World::new(6);
    let mut hub = Vec::new();
    let mut one = Peer::in_world(&world, 1, &schema, visits()).await;
    let mut from = Peer::in_world(&world, 2, &schema, visits()).await;
    from.run(&format!(
        "CREATE TRIGGER turns AFTER INSERT ON visits WHEN NEW.n = 12 BEGIN
         INSERT INTO scores (id, note) VALUES (1000 + abs(random() % 1000000), 'drawn');
         INSERT OR REPLACE INTO scores (id, code, note) SELECT 50, 'z', 'taken' WHERE {turned};
         END"
    ))
    .await;
    one.run("INSERT INTO scores (code, best, note) VALUES ('y', 1, 'b1'), ('z', 2, 'b2')")
        .await;
    let found = one.push(&mut hub).await;
    from.replica.apply(&mut from.conn, &found).await.unwrap();
    world.later(5_000);
    limit(&mut from, Some(2_000)).await;
    from.run("UPDATE scores SET note = printf('%.*c', 5000, 'n') WHERE code = 'z'")
        .await;
    assert!(sent_by(&mut from).await.is_empty());
    one.run("INSERT INTO visits VALUES (12)").await;
    let visit = one.push(&mut hub).await;
    let (mut turned, mut made) = (0, 0);
    for more in 0..60 {
        let mut other = from.copy(&world, 3 + more).await;
        other
            .run(&format!(
                "INSERT INTO bound SELECT total_changes() + {more}"
            ))
            .await;
        let edits = other.lines(marks).await;
        let mark = other.replica.mark(&mut other.conn).await.unwrap();
        let statements = Statements::watch(&mut other.conn).await;
        let applied = other.replica.apply(&mut other.conn, &visit).await.unwrap();
        let held = applied.held.iter().any(|h| h.collection == "visits");
        turned += u32::from(statements.started("ROLLBACK TO fongo_again") > 0);
        made += u32::from(!held);
        let z = "SELECT best || ' ' || length(note) FROM scores WHERE code = 'z'";
        assert_eq!(other.lines(z).await, ["2 5000"], "{more}");
        let visits = other.int("SELECT count(*) FROM visits").await;
        assert_eq!(visits, i64::from(!held), "{more}");
        let drawn = other.int("SELECT count(*) FROM scores WHERE note = 'drawn'");
        assert_eq!(drawn.await, visits, "{more}");
        assert_eq!(other.lines(marks).await, edits, "{more}");
        let now = other.replica.mark(&mut other.conn).await.unwrap();
        assert_eq!(now, mark, "{more}");
    }
    assert!(turned > 1 && made > 1, "{turned} {made}");
}

/// A table of scores that the trigger `takes` answers a visit in, with the key column declared
/// `key`, known by its code and kind where `known`, a column `slot` that is not synced declared
/// `slot`, a constraint of the table's `also` and the objects `index` makes.
struct Replaced<'a> {
    key: &'a str,
    known: bool,
    slot: &'a str,
    also: &'a str,
    index: &'a [&'a str],
    takes: &'a str,
}

/// With `recursive_triggers` off, a REPLACE removes a row and runs no delete trigger. A trigger that
/// removes so the row z, of a value the user kept or of an edit that waits to be sent, takes
/// neither: its write waits and is reported, also where it changes another row that capture does
/// see. So too where the apply is stopped at any statement and made again. The same trigger with x
/// for z removes no row, and its write is made.
async fn takes_no_row_that_holds_what_nothing_else_does(case: Replaced<'_>) {
    let Replaced {
        key,
        known,
        slot,
        also,
        index,
        takes,
    } = case;
    let marks = "SELECT key || ' ' || at || ' ' || seq || ' ' || gone FROM fongo_dirty";
    let rows = "SELECT code || ' ' || best || ' ' || length(note) FROM scores ORDER BY code";
    let z = if key == "REAL" { "0.3" } else { "2" };
    let scores = format!(
        "CREATE TABLE scores (id {key} NOT NULL PRIMARY KEY, code TEXT, kind TEXT,
         best INTEGER, note TEXT, slot {slot}{also})"
    );
    let mut schema = vec![VISITS[0], scores.as_str()];
    schema.extend(index);
    let of_scores = match key {
        "INTEGER" => Collection::minted("scores", "scores", "id"),
        _ => Collection::natural("scores", "scores", &["id"]).field("id"),
    };
    let of_scores = of_scores
        .field("code")
        .field("kind")
        .field_with("best", Merge::Lww)
        .field("note");
    let registry = Registry::new(vec![
        Collection::natural("visits", "visits", &["n"]).field("n"),
        match known {
            true => of_scores.identity(&["code", "kind"]),
            false => of_scores,
        },
    ])
    .unwrap();
    for pinned in [true, false] {
        let world = World::new(6);
        let mut hub = Vec::new();
        let mut one = Peer::in_world(&world, 1, &schema, registry.clone()).await;
        let mut from = Peer::in_world(&world, 2, &schema, registry.clone()).await;
        from.run(&format!(
            "CREATE TRIGGER takes AFTER INSERT ON visits BEGIN {takes}; END"
        ))
        .await;
        one.run(&format!(
            "INSERT INTO scores (id, code, kind, best, note)
             VALUES (1, 'y', 'k', 1, 'b1'), ({z}, 'z', 'k', 2, 'b2')"
        ))
        .await;
        let found = one.push(&mut hub).await;
        from.replica.apply(&mut from.conn, &found).await.unwrap();
        // Written on one replica alone, as no other is told of it.
        from.run("UPDATE scores SET slot = code").await;
        world.later(5_000);
        if pinned {
            from.replica.suspend(&mut from.conn).await.unwrap();
            from.run("UPDATE scores SET best = 9 WHERE code = 'z'")
                .await;
            let resumed = from.replica.resume(&mut from.conn, Resume::Baseline);
            resumed.await.unwrap();
        } else {
            limit(&mut from, Some(2_000)).await;
            from.run("UPDATE scores SET note = printf('%.*c', 5000, 'n') WHERE code = 'z'")
                .await;
        }
        assert!(sent_by(&mut from).await.is_empty());
        let shown = match pinned {
            true => ["y 1 2", "z 9 2"],
            false => ["y 1 2", "z 2 5000"],
        };
        let (kept, edits) = (from.lines(KEPT).await, from.lines(marks).await);
        assert_eq!((kept.len(), edits.len()), (pinned.into(), (!pinned).into()));
        one.run("INSERT INTO visits VALUES (12)").await;
        let visit = one.push(&mut hub).await;
        // Where SQLite does tell of the row, that is as it was.
        let mut told = from.copy(&world, 5).await;
        told.run("PRAGMA recursive_triggers = ON").await;
        let applied = told.replica.apply(&mut told.conn, &visit).await.unwrap();
        assert_eq!((applied.held.len(), told.lines(rows).await.len()), (1, 2));
        assert_eq!(
            told.lines(rows).await,
            shown,
            "{key}, {known}, {slot}{also}, {index:?}, {takes}"
        );
        // One that removes neither is made beside them.
        let mut free = from.copy(&world, 6).await;
        let elsewhere = takes.replace("'z'", "'x'");
        free.run("DROP TRIGGER takes").await;
        free.run(&format!(
            "CREATE TRIGGER takes AFTER INSERT ON visits BEGIN {elsewhere}; END"
        ))
        .await;
        let applied = free.replica.apply(&mut free.conn, &visit).await.unwrap();
        assert!(applied.held.is_empty(), "{elsewhere}: {:?}", applied.held);
        assert_eq!(free.int("SELECT count(*) FROM visits").await, 1);
        assert!(free.lines(rows).await.contains(&shown[1].to_string()));
        assert_eq!(free.lines(KEPT).await, kept, "{elsewhere}");
        assert_eq!(free.lines(marks).await, edits, "{elsewhere}");
        for n in 0.. {
            let at = format!(
                "{key}, {known}, {slot}{also}, {index:?}, {takes}, {pinned}, stopped at {n}"
            );
            let mut other = from.copy(&world, 3).await;
            let statements = Statements::watch(&mut other.conn).await;
            statements.stop_at(n);
            let stopped = other.replica.apply(&mut other.conn, &visit).await.is_err();
            statements.stop_at(0);
            for _ in 0..2 {
                let applied = other.replica.apply(&mut other.conn, &visit).await.unwrap();
                assert_eq!(other.lines(rows).await, shown, "{at}");
                assert_eq!(other.lines(KEPT).await, kept, "{at}");
                assert_eq!(other.lines(marks).await, edits, "{at}");
                assert_eq!(other.int("SELECT count(*) FROM visits").await, 0, "{at}");
                let [held] = applied.held.as_slice() else {
                    panic!("{at}: {:?}", applied.held);
                };
                let code = libsqlite3_sys::SQLITE_CONSTRAINT_TRIGGER;
                assert_eq!(held.collection, "visits", "{at}");
                assert_eq!(held.reason, Some(HeldReason::Sqlite { code }), "{at}");
            }
            if n == 0 || !stopped {
                // Nothing says the row went: the edit alone is sent, once it can be.
                limit(&mut other, None).await;
                let own = sent_by(&mut other).await;
                let mut last = one.copy(&world, 4).await;
                last.apply(&own).await;
                let has = match pinned {
                    true => ["y 1 2", "z 2 2"],
                    false => shown,
                };
                assert_eq!(last.lines(rows).await, has, "{at}");
            }
            if n > 0 && !stopped {
                assert!(n > 20, "{at}");
                break;
            }
        }
    }
}

const SLOT_Z: &str = "UPDATE OR REPLACE scores SET slot = 'z' WHERE code = 'y'";

/// SQLite tells no trigger of a row a REPLACE removes through a unique index on an expression, and
/// capture can look for none there.
#[tokio::test]
async fn a_row_a_trigger_replaces_through_an_index_capture_cannot_see_keeps_what_only_it_holds() {
    for (key, known) in [("INTEGER", false), ("INTEGER", true), ("REAL", false)] {
        for takes in [
            "INSERT OR REPLACE INTO scores (id, code, kind, best) VALUES (50, 'z', 'k', 3)",
            "UPDATE OR REPLACE scores SET code = 'z' WHERE code = 'y'",
        ] {
            takes_no_row_that_holds_what_nothing_else_does(Replaced {
                key,
                known,
                slot: "TEXT",
                also: "",
                index: &["CREATE UNIQUE INDEX sx ON scores (code || '/' || kind)"],
                takes,
            })
            .await;
        }
    }
}

/// An UPDATE of a column that is not synced removes a synced row all the same where a unique index
/// reads the column: alone, beside a synced one, in an expression, in what a computed column holds,
/// or to tell which rows the index has.
#[tokio::test]
async fn a_row_a_trigger_replaces_by_a_column_that_is_not_synced_keeps_what_only_it_holds() {
    for (key, index) in [
        ("INTEGER", "CREATE UNIQUE INDEX sx ON scores (slot)"),
        ("REAL", "CREATE UNIQUE INDEX sx ON scores (slot)"),
        ("INTEGER", "CREATE UNIQUE INDEX sx ON scores (kind, SLOT)"),
        ("INTEGER", "CREATE UNIQUE INDEX sx ON scores (slot || kind)"),
        ("INTEGER", "CREATE UNIQUE INDEX sx ON scores (made)"),
        (
            "INTEGER",
            "CREATE UNIQUE INDEX sx ON scores (kind) WHERE slot = 'z'",
        ),
    ] {
        takes_no_row_that_holds_what_nothing_else_does(Replaced {
            key,
            known: false,
            slot: "TEXT",
            also: ", made TEXT AS (slot || '!')",
            index: &[index],
            takes: SLOT_Z,
        })
        .await;
    }
}

/// So too where the table itself says that the column is unique, of which SQLite has no text of an
/// index, and where it says that a row in the way is replaced, whatever the trigger says.
#[tokio::test]
async fn a_row_a_trigger_replaces_by_a_unique_constraint_not_synced_keeps_what_only_it_holds() {
    let plain = "UPDATE scores SET slot = 'z' WHERE code = 'y'";
    for (slot, also, takes) in [
        ("TEXT UNIQUE", "", SLOT_Z),
        ("TEXT", ", UNIQUE (slot)", SLOT_Z),
        ("TEXT", ", UNIQUE (kind, slot)", SLOT_Z),
        ("TEXT UNIQUE ON CONFLICT REPLACE", "", plain),
        ("TEXT", ", UNIQUE (kind, slot) ON CONFLICT REPLACE", plain),
        (
            "TEXT UNIQUE",
            "",
            "INSERT OR REPLACE INTO scores (id, code, kind, slot) VALUES (50, 'w', 'k', 'z')",
        ),
        (
            "TEXT UNIQUE",
            "",
            "REPLACE INTO scores (id, code, kind, slot) VALUES (50, 'w', 'k', 'z')",
        ),
    ] {
        takes_no_row_that_holds_what_nothing_else_does(Replaced {
            key: "INTEGER",
            known: false,
            slot,
            also,
            index: &[],
            takes,
        })
        .await;
    }
}

/// A trigger's statement replaces as the one that fired the trigger does, whatever it says itself:
/// here an UPDATE that says nothing, fired by a REPLACE in a table that is not synced.
#[tokio::test]
async fn a_row_replaced_by_a_trigger_that_a_replace_fires_keeps_what_only_it_holds() {
    for log in ["INSERT OR REPLACE INTO", "REPLACE INTO"] {
        takes_no_row_that_holds_what_nothing_else_does(Replaced {
            key: "INTEGER",
            known: false,
            slot: "TEXT UNIQUE",
            also: "",
            index: &[
                "CREATE TABLE log (slot TEXT PRIMARY KEY)",
                "CREATE TRIGGER logged AFTER INSERT ON log BEGIN
                 UPDATE scores SET slot = NEW.slot WHERE code = 'y'; END",
            ],
            takes: &format!("{log} log VALUES ('z')"),
        })
        .await;
    }
}

/// A row that holds nothing but what its record does goes where a trigger of the apply replaces it,
/// as where SQLite tells of it, by an index capture cannot look in too: it is reported as removed
/// here, no deletion is ever sent, a row the user makes at the id it frees is another record, and it
/// is back once its record is next written. So too where the apply is stopped at any statement and
/// made again, and where it brings an edit of the row besides.
#[tokio::test]
async fn a_row_a_trigger_replaces_unseen_that_holds_nothing_of_its_own_goes_from_one_replica_alone()
{
    let rows = "SELECT code || ' ' || best || ' ' || COALESCE(note, '-') FROM scores ORDER BY code";
    let index = "CREATE UNIQUE INDEX sx ON scores (code || '/' || kind)";
    let registry = Registry::new(vec![
        Collection::natural("visits", "visits", &["n"]).field("n"),
        Collection::minted("scores", "scores", "id")
            .field("code")
            .field("kind")
            .field("best")
            .field("note"),
    ])
    .unwrap();
    let schema = [
        VISITS[0],
        "CREATE TABLE scores (id INTEGER PRIMARY KEY, code TEXT, kind TEXT, best INTEGER, note TEXT)",
        index,
    ];
    for (takes, left) in [
        (
            "UPDATE OR REPLACE scores SET code = 'z' WHERE code = 'y'",
            &["z 1 b1"][..],
        ),
        (
            "INSERT OR REPLACE INTO scores (id, code, kind, best) VALUES (50, 'z', 'k', 3)",
            &["y 1 b1", "z 3 -"],
        ),
    ] {
        for edited in [false, true] {
            let world = World::new(6);
            let mut hub = Vec::new();
            let mut one = Peer::in_world(&world, 1, &schema, registry.clone()).await;
            let mut from = Peer::in_world(&world, 2, &schema, registry.clone()).await;
            from.run(&format!(
                "CREATE TRIGGER takes AFTER INSERT ON visits BEGIN {takes}; END"
            ))
            .await;
            one.run(
                "INSERT INTO scores (code, kind, best, note)
                 VALUES ('y', 'k', 1, 'b1'), ('z', 'k', 2, 'b2')",
            )
            .await;
            let found = one.push(&mut hub).await;
            from.replica.apply(&mut from.conn, &found).await.unwrap();
            let z = from.gid("scores", 2).await;
            world.later(5_000);
            one.run("INSERT INTO visits VALUES (12)").await;
            if edited {
                one.run("UPDATE scores SET best = 5 WHERE code = 'z'").await;
            }
            let visit = one.push(&mut hub).await;
            for n in 0.. {
                let mut ends = Vec::new();
                let mut stopped = false;
                for told in ["ON", "OFF"] {
                    let at = format!("{takes}, edited: {edited}, {told}, stopped at {n}");
                    let mut other = from.copy(&world, 3).await;
                    other
                        .run(&format!("PRAGMA recursive_triggers = {told}"))
                        .await;
                    let statements = Statements::watch(&mut other.conn).await;
                    statements.stop_at(n);
                    let first = other.replica.apply(&mut other.conn, &visit).await;
                    statements.stop_at(0);
                    stopped = first.is_err();
                    let applied = match first {
                        Ok(applied) => applied,
                        Err(_) => other.replica.apply(&mut other.conn, &visit).await.unwrap(),
                    };
                    let gone: Vec<_> = applied
                        .touched
                        .iter()
                        .filter(|t| t.collection == "scores" && t.deleted)
                        .map(|t| (t.key.as_str(), t.gid))
                        .collect();
                    assert_eq!(gone, [("[2]", z)], "{at}: {applied:?}");
                    assert_eq!(other.lines(rows).await, left, "{at}");
                    // Each way the kernel may come to look for the row it had.
                    let mut sent = Vec::new();
                    other.replica.suspend(&mut other.conn).await.unwrap();
                    let resumed = other.replica.resume(&mut other.conn, Resume::Send);
                    resumed.await.unwrap();
                    sent.extend(sent_by(&mut other).await);
                    world.later(5_000);
                    other
                        .run("INSERT INTO scores (id, code, kind, best, note) VALUES (2, 'w', 'k', 7, 'own')")
                        .await;
                    sent.extend(sent_by(&mut other).await);
                    let of_z: Vec<_> = sent.iter().filter(|c| c.gid == z).collect();
                    assert!(of_z.is_empty(), "{at}: {of_z:?}");
                    let mut last = one.copy(&world, 4).await;
                    last.apply(&sent).await;
                    let best = if edited { 5 } else { 2 };
                    let z_there = format!("z {best} b2");
                    assert!(last.lines(rows).await.contains(&z_there), "{at}");
                    assert!(last.lines(rows).await.contains(&"w 7 own".into()), "{at}");
                    // It is back once it can be: no other row has its place.
                    last.run("UPDATE scores SET code = 'v', note = 'b3' WHERE code = 'z'")
                        .await;
                    let theirs = sent_by(&mut last).await;
                    let applied = other.replica.apply(&mut other.conn, &theirs).await.unwrap();
                    assert!(applied.held.is_empty(), "{at}: {:?}", applied.held);
                    let shown = other.lines(rows).await;
                    assert!(shown.contains(&format!("v {best} b3")), "{at}: {shown:?}");
                    ends.push(shown);
                }
                assert_eq!(ends[0], ends[1], "{takes}, edited: {edited}, {n}");
                if n > 0 && !stopped {
                    assert!(n > 20);
                    break;
                }
            }
        }
    }
}

/// So does one a trigger made that stands for no record yet: a row the user makes at the id it frees
/// is the user's whole, also in what it has alike with the one that went.
#[tokio::test]
async fn a_row_made_where_a_trigger_replaced_its_own_unseen_is_the_users_whole() {
    let registry = Registry::new(vec![
        Collection::natural("visits", "visits", &["n"]).field("n"),
        Collection::minted("scores", "scores", "id")
            .field("code")
            .field("kind")
            .field("best"),
    ])
    .unwrap();
    let schema = [
        VISITS[0],
        "CREATE TABLE scores (id INTEGER PRIMARY KEY, code TEXT, kind TEXT, best INTEGER)",
        "CREATE UNIQUE INDEX sx ON scores (code || '/' || kind)",
    ];
    let world = World::new(6);
    let mut hub = Vec::new();
    let mut one = Peer::in_world(&world, 1, &schema, registry.clone()).await;
    let mut from = Peer::in_world(&world, 2, &schema, registry).await;
    from.run(
        "CREATE TRIGGER takes AFTER INSERT ON visits BEGIN
         INSERT OR REPLACE INTO scores VALUES (50 + NEW.n, 'z', 'k', 3); END",
    )
    .await;
    one.run("INSERT INTO visits VALUES (1)").await;
    let first = one.push(&mut hub).await;
    from.replica.apply(&mut from.conn, &first).await.unwrap();
    one.run("INSERT INTO visits VALUES (2)").await;
    let second = one.push(&mut hub).await;
    for n in 0.. {
        let mut other = from.copy(&world, 3).await;
        let statements = Statements::watch(&mut other.conn).await;
        statements.stop_at(n);
        let stopped = other.replica.apply(&mut other.conn, &second).await.is_err();
        statements.stop_at(0);
        if stopped {
            other.replica.apply(&mut other.conn, &second).await.unwrap();
        }
        assert_eq!(other.int("SELECT id FROM scores").await, 52, "{n}");
        world.later(5_000);
        other
            .run("INSERT INTO scores VALUES (51, 'v', 'k', 3)")
            .await;
        let sent = sent_by(&mut other).await;
        let fields: Vec<_> = sent.iter().map(|c| c.field.as_str()).collect();
        assert_eq!(
            fields,
            ["$deleted", "code", "kind", "best"],
            "{n}: {sent:?}"
        );
        assert!(sent.iter().all(|c| c.clock.wall_ms > 0), "{n}: {sent:?}");
        if n > 0 && !stopped {
            assert!(n > 20);
            break;
        }
    }
}

/// Collecting in steps, a write a step makes may have a trigger remove the row of an edit the step
/// left for later, by an index capture cannot look in or by a column that is not synced. The edit is
/// sent, and no deletion of its row, as where one collect takes both. So too where the edit came
/// first and waits for its size, with others after it, where a value is kept in another row, and
/// where a step is stopped at any statement and made again.
#[tokio::test]
async fn an_edit_left_to_a_later_step_stays_where_a_trigger_replaces_its_row_unseen() {
    let registry = Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("isbn")
            .identity(&["isbn"]),
        Collection::minted("scores", "scores", "id")
            .field("code")
            .field("kind")
            .field("note"),
    ])
    .unwrap();
    let merges = "UPDATE books SET isbn = 'a' WHERE isbn = 'b'";
    let edits = "UPDATE scores SET note = printf('%.*c', 5000, 'n') WHERE code = 'z'";
    let unseen = "CREATE UNIQUE INDEX sx ON scores (code || '/' || kind)";
    for (index, takes) in [
        (
            unseen,
            "INSERT OR REPLACE INTO scores (id, code, kind) VALUES (50, 'z', 'k')",
        ),
        (
            unseen,
            "UPDATE OR REPLACE scores SET code = 'z' WHERE code = 'y'",
        ),
        ("CREATE UNIQUE INDEX sx ON scores (slot)", SLOT_Z),
    ] {
        let schema = [
            "CREATE TABLE books (id INTEGER PRIMARY KEY, isbn TEXT)",
            "CREATE TABLE scores (id INTEGER PRIMARY KEY, code TEXT, kind TEXT, note TEXT, slot TEXT)",
            index,
        ];
        for (waits, pinned) in [(false, false), (true, false), (false, true)] {
            let world = World::new(6);
            let mut hub = Vec::new();
            let mut one = Peer::in_world(&world, 1, &schema, registry.clone()).await;
            let mut from = Peer::in_world(&world, 2, &schema, registry.clone()).await;
            one.run(
                "INSERT INTO books (isbn) VALUES ('a'), ('b');
                 INSERT INTO scores (code, kind, note) VALUES ('y', 'k', 'b1'), ('z', 'k', 'b2')",
            )
            .await;
            let found = one.push(&mut hub).await;
            from.replica.apply(&mut from.conn, &found).await.unwrap();
            from.run(&format!(
                "CREATE TRIGGER takes AFTER DELETE ON books BEGIN {takes}; END"
            ))
            .await;
            from.run("UPDATE scores SET slot = code").await;
            let z = from.int("SELECT id FROM scores WHERE code = 'z'").await;
            let z = from.gid("scores", z).await;
            world.later(5_000);
            if pinned {
                from.replica.suspend(&mut from.conn).await.unwrap();
                from.run("UPDATE scores SET note = 'own' WHERE code = 'y'")
                    .await;
                let resumed = from.replica.resume(&mut from.conn, Resume::Baseline);
                resumed.await.unwrap();
            }
            if waits {
                limit(&mut from, Some(2_000)).await;
            }
            let more = "INSERT INTO books (isbn) VALUES ('c'), ('d'), ('e'), ('f')";
            for sql in match waits {
                true => [edits, merges, more],
                false => [merges, edits, more],
            } {
                from.run(sql).await;
                world.later(5_000);
            }
            for n in 0.. {
                let at = format!("{takes}, waits: {waits}, pinned: {pinned}, stopped at {n}");
                let mut other = from.copy(&world, 3).await;
                let statements = Statements::watch(&mut other.conn).await;
                statements.stop_at(n);
                let step = other.replica.collect_step(&mut other.conn, 1).await;
                let stopped = step.is_err();
                statements.stop_at(0);
                while other
                    .replica
                    .collect_step(&mut other.conn, 1)
                    .await
                    .unwrap()
                    .more
                {}
                if waits {
                    let held = "SELECT length(note) FROM scores WHERE code = 'z'";
                    assert_eq!(other.int(held).await, 5_000, "{at}");
                    limit(&mut other, None).await;
                }
                let sent = sent_by(&mut other).await;
                let of_z: Vec<_> = sent.iter().filter(|c| c.gid == z).collect();
                let fields: Vec<_> = of_z.iter().map(|c| c.field.as_str()).collect();
                assert_eq!(fields, ["note"], "{at}: {of_z:?}");
                let mut last = one.copy(&world, 4).await;
                last.apply(&sent).await;
                let note = "SELECT length(note) FROM scores WHERE code = 'z'";
                assert_eq!(last.int(note).await, 5_000, "{at}");
                // Stopped at each for one trigger alone.
                let whole = n > 0 && !stopped;
                assert!(!whole || n > 20, "{at}");
                if whole || pinned || !takes.starts_with("INSERT") {
                    break;
                }
            }
        }
    }
}

/// So does an edit a step left for later where a trigger reaches its row only in the write a step
/// makes, and did not as the write was tried: one that changes, clears, deletes or replaces the row,
/// whether or not it reached another both times, among many edits that wait their turn. Each is sent
/// as the user made it, and no deletion, also where a step is stopped at any statement and made
/// again. So is one that waits for its size in the row the trigger writes, and until then the marks
/// of those left, and the count of writes, are as they were.
#[tokio::test]
async fn an_edit_left_to_a_later_step_stays_where_a_trigger_reaches_its_row_only_the_second_time() {
    let registry = Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("isbn")
            .identity(&["isbn"]),
        Collection::minted("scores", "scores", "id")
            .field("code")
            .field("note"),
    ])
    .unwrap();
    let schema = [
        "CREATE TABLE books (id INTEGER PRIMARY KEY, isbn TEXT)",
        "CREATE TABLE scores (id INTEGER PRIMARY KEY, code TEXT UNIQUE, note TEXT)",
        "CREATE TABLE bound (n INTEGER)",
    ];
    let marks = "SELECT collection || key || ' ' || at || ' ' || gone || ' ' || seq || ' ' ||
                        COALESCE(cleared, '-') FROM fongo_dirty";
    let turned = "total_changes() >= (SELECT n FROM bound)";
    for takes in [
        format!("UPDATE scores SET note = 'taken' WHERE code = 'z' AND {turned}"),
        format!(
            "UPDATE scores SET note = 'x' WHERE code <> 'z';
             UPDATE scores SET note = NULL WHERE code = 'z' AND {turned}"
        ),
        format!("UPDATE scores SET note = iif({turned}, 'taken', note) WHERE code = 'z'"),
        format!("DELETE FROM scores WHERE code = 'z' AND {turned}"),
        format!("INSERT OR REPLACE INTO scores SELECT 50, 'z', 'taken' WHERE {turned}"),
    ] {
        let world = World::new(6);
        let mut hub = Vec::new();
        let mut one = Peer::in_world(&world, 1, &schema, registry.clone()).await;
        let mut from = Peer::in_world(&world, 2, &schema, registry.clone()).await;
        one.run(
            "INSERT INTO books (isbn) VALUES ('a'), ('b');
             INSERT INTO scores (code, note) VALUES ('y', 'b1'), ('z', 'b2')",
        )
        .await;
        let found = one.push(&mut hub).await;
        from.replica.apply(&mut from.conn, &found).await.unwrap();
        from.run(&format!(
            "CREATE TRIGGER takes AFTER DELETE ON books BEGIN {takes}; END"
        ))
        .await;
        let z = from.int("SELECT id FROM scores WHERE code = 'z'").await;
        let z = from.gid("scores", z).await;
        world.later(5_000);
        let y = from.int("SELECT id FROM scores WHERE code = 'y'").await;
        let y = from.gid("scores", y).await;
        limit(&mut from, Some(2_000)).await;
        for sql in [
            "UPDATE scores SET code = printf('%.*c', 5000, 'y') WHERE code = 'y'",
            "UPDATE books SET isbn = 'a' WHERE isbn = 'b'",
            "UPDATE scores SET note = 'mine' WHERE code = 'z'",
            "INSERT INTO books (isbn) VALUES ('c'), ('d'), ('e'), ('f')",
        ] {
            from.run(sql).await;
            world.later(5_000);
        }
        let (mut turned, mut beside) = (0, 0);
        for more in 0..200 {
            if turned > 3 {
                break;
            }
            for n in 0.. {
                let at = format!("{takes}, {more} more, stopped at {n}");
                let mut other = from.copy(&world, 3).await;
                other
                    .run(&format!(
                        "INSERT INTO bound SELECT total_changes() + {more}"
                    ))
                    .await;
                let edits = other.lines(marks).await;
                let mark = other.replica.mark(&mut other.conn).await.unwrap();
                let statements = Statements::watch(&mut other.conn).await;
                statements.stop_at(n);
                let step = other.replica.collect_step(&mut other.conn, 1).await;
                let stopped = step.is_err();
                let turns = statements.started("ROLLBACK TO fongo_again") > 0;
                statements.stop_at(0);
                let left = other.lines(marks).await;
                beside = beside.max(left.len());
                assert!(left.iter().all(|e| edits.contains(e)), "{at}: {left:?}");
                let now = other.replica.mark(&mut other.conn).await.unwrap();
                assert_eq!(now, mark, "{at}");
                while other
                    .replica
                    .collect_step(&mut other.conn, 1)
                    .await
                    .unwrap()
                    .more
                {}
                limit(&mut other, None).await;
                let sent = sent_by(&mut other).await;
                let of_y: Vec<_> = sent.iter().filter(|c| c.gid == y).collect();
                let fields: Vec<_> = of_y.iter().map(|c| c.field.as_str()).collect();
                assert_eq!(fields, ["code"], "{at}");
                let of_z: Vec<_> = sent.iter().filter(|c| c.gid == z).collect();
                let fields: Vec<_> = of_z.iter().map(|c| (c.field.as_str(), &c.value)).collect();
                let mine = Value::Text("mine".into());
                assert_eq!(fields, [("note", &mine)], "{at}");
                let mut last = one.copy(&world, 4).await;
                last.apply(&sent).await;
                let note = "SELECT note FROM scores WHERE code = 'z'";
                assert_eq!(last.lines(note).await, ["mine"], "{at}");
                // Stopped at each only where the two do differ, and once for each trigger.
                if n == 0 {
                    turned += u32::from(turns);
                }
                if n == 0 && (!turns || turned > 1) || n > 0 && !stopped {
                    break;
                }
            }
        }
        assert!(turned > 0 && beside > 2, "{takes}: {turned}, {beside}");
    }
}

/// Only a trigger that may replace a synced row has the writes of an apply tried first. One that sets
/// a column that is not synced and replaces nothing costs no statement, and one that would replace
/// costs one in the whole apply, where no unique index reads the column.
#[tokio::test]
async fn a_trigger_that_can_replace_no_synced_row_has_no_write_tried_first() {
    let unique = "CREATE UNIQUE INDEX sx ON scores (slot)";
    let plain = "CREATE INDEX sx ON scores (slot)";
    let sets = "UPDATE scores SET slot = NEW.n WHERE code = 'y'";
    let replaces = "UPDATE OR REPLACE scores SET slot = NEW.n WHERE code = 'y'";
    for (kind, index, answers, asked, tried) in [
        ("", unique, sets, 0, 0),
        ("", plain, replaces, 1, 0),
        ("", unique, replaces, 1, 3),
        ("TEMP", unique, replaces, 1, 3),
    ] {
        let world = World::new(6);
        let schema = [
            VISITS[0],
            "CREATE TABLE scores (id INTEGER PRIMARY KEY, code TEXT, best INTEGER, note TEXT,
             slot TEXT)",
            index,
        ];
        let mut hub = Vec::new();
        let mut one = Peer::in_world(&world, 1, &schema, visits()).await;
        let mut from = Peer::in_world(&world, 2, &schema, visits()).await;
        from.run(&format!(
            "CREATE {kind} TRIGGER answers AFTER INSERT ON visits BEGIN {answers}; END"
        ))
        .await;
        one.run("INSERT INTO scores (code, slot) VALUES ('y', 'y'), ('z', 'z')")
            .await;
        let found = one.push(&mut hub).await;
        from.replica.apply(&mut from.conn, &found).await.unwrap();
        one.run("INSERT INTO visits VALUES (1), (2), (3)").await;
        let made = one.push(&mut hub).await;
        let statements = Statements::watch(&mut from.conn).await;
        let applied = from.replica.apply(&mut from.conn, &made).await.unwrap();
        assert!(applied.held.is_empty(), "{:?}", applied.held);
        let ran = (
            statements.started("SELECT CASE WHEN NOT l.partial"),
            statements.started("SAVEPOINT fongo_rehearsal"),
        );
        assert_eq!(ran, (asked, tried), "{kind}, {index}, {answers}");
        assert_eq!(from.int("SELECT count(*) FROM visits").await, 3);
    }
}

/// Two replicas of the tables `schema` makes. The first wrote the score y, as good as `best`, if
/// anything, which the second has. There a visit of 9 made another, to which the user gives the
/// code z as the first gives it to y, so that the two are one record. Returned with what the first
/// sends then, and whether the row of y is the one kept.
async fn met(
    seed: u64,
    schema: &[&str],
    best: &str,
    hub: &mut Vec<Change>,
) -> (World, Peer, Peer, Vec<Change>, bool) {
    let world = World::new(seed);
    let mut one = Peer::in_world(&world, 1, schema, visits()).await;
    let mut other = Peer::in_world(&world, 2, schema, visits()).await;
    other
        .run(
            "CREATE TRIGGER makes AFTER INSERT ON visits WHEN NEW.n = 9 BEGIN
             INSERT INTO scores (id, best) VALUES (9, NEW.n); END",
        )
        .await;
    one.run(&format!(
        "INSERT INTO visits VALUES (9); INSERT INTO scores (code, best) VALUES ('y', {best})"
    ))
    .await;
    let first = one.push(hub).await;
    other.replica.apply(&mut other.conn, &first).await.unwrap();
    world.later(5_000);
    other.run("UPDATE scores SET code = 'z' WHERE id = 9").await;
    other.replica.collect(&mut other.conn).await.unwrap();
    assert_eq!(other.lines(KEPT).await, ["[9] best 9"]);
    let id = other.int("SELECT id FROM scores WHERE code = 'y'").await;
    let kept = other.gid("scores", id).await < other.gid("scores", 9).await;
    world.later(5_000);
    one.run("UPDATE scores SET code = 'z'").await;
    let sent = one.push(hub).await;
    world.later(5_000);
    (world, one, other, sent, kept)
}

/// Seeds of [`met`], with whether the row of y is the one kept.
const MET: [(u64, bool); 2] = [(6, true), (9, false)];

/// A trigger that puts another best in the place of a 9 written to a row but the one a trigger made.
fn answers(best: i64) -> String {
    format!(
        "CREATE TRIGGER answers AFTER UPDATE OF best ON scores WHEN NEW.best = 9 AND NEW.id <> 9
         BEGIN UPDATE scores SET best = {best} WHERE id = NEW.id; END"
    )
}

/// Where the row a trigger made and another are found to be one record, the greatest value the
/// trigger put there stays, whichever row is kept: in that row, still as this replica's own, unless
/// what is there is as great, or a trigger raises it there. Where its own row is kept, it gives way
/// to any value the record has, as to one that comes later. So too where the apply is stopped at any
/// statement and made again.
#[tokio::test]
async fn a_greatest_value_a_trigger_made_stays_as_two_rows_become_one() {
    for (seed, y) in MET {
        let raises = answers(12);
        let raises = [VISITS[0], VISITS[1], &raises];
        for (schema, best, shown, pinned) in [
            (&VISITS[..], "NULL", 9, true),
            (&VISITS, "12", 12, false),
            (&VISITS, "5", if y { 9 } else { 5 }, y),
            (&raises, "NULL", if y { 12 } else { 9 }, true),
        ] {
            let mut hub = Vec::new();
            let (world, mut one, mut from, sent, kept) = met(seed, schema, best, &mut hub).await;
            assert_eq!(kept, y, "{seed}");
            for n in 1.. {
                let at = format!("best {best}, y kept: {y}, stopped at {n}");
                let mut other = from.copy(&world, 2 + n).await;
                let statements = Statements::watch(&mut other.conn).await;
                statements.stop_at(n);
                let stopped = other.replica.apply(&mut other.conn, &sent).await.is_err();
                statements.stop_at(0);
                for _ in 0..2 {
                    let applied = other.replica.apply(&mut other.conn, &sent).await.unwrap();
                    assert!(applied.held.is_empty(), "{at}: {:?}", applied.held);
                    assert_eq!(other.lines(BESTS).await, [format!("z {shown} -")], "{at}");
                    let id = other.int("SELECT id FROM scores").await;
                    assert_eq!(id != 9, y, "{at}");
                    let pins = pinned.then(|| format!("[{id}] best {shown}"));
                    assert_eq!(other.lines(KEPT).await, Vec::from_iter(pins), "{at}");
                }
                let own = sent_by(&mut other).await;
                assert!(own.iter().all(|c| c.field != "best"), "{at}: {own:?}");
                if !stopped {
                    assert!(n > 20, "{at}");
                    // It is the trigger's still, and gives way to what another replica writes.
                    other
                        .run(
                            "CREATE TRIGGER raises AFTER INSERT ON visits BEGIN
                             UPDATE scores SET best = NEW.n WHERE NEW.n > best; END",
                        )
                        .await;
                    one.run("INSERT INTO visits VALUES (20)").await;
                    let visit = one.push(&mut hub).await;
                    let applied = other.replica.apply(&mut other.conn, &visit).await.unwrap();
                    assert!(applied.held.is_empty(), "{at}: {:?}", applied.held);
                    assert_eq!(other.lines(BESTS).await, ["z 20 -"], "{at}");
                    break;
                }
            }
        }
    }
}

/// What the user kept there on resuming is not taken to another row, and a value the row kept does
/// not take is not given up either: both rows stay, and are reported, until the user has written
/// the value or let it go.
#[tokio::test]
async fn a_row_with_a_value_nothing_else_holds_waits_as_two_become_one() {
    let unique = "CREATE TABLE scores (id INTEGER PRIMARY KEY, code TEXT UNIQUE,
                  best INTEGER UNIQUE, note TEXT UNIQUE)";
    let (seed, _) = MET[0];
    // The best and the note the user kept, if any, and what is kept then.
    let lowers = answers(5);
    for (schema, resumed, best, note, pins) in [
        (
            &VISITS[..],
            Some("best = 10"),
            10,
            "-",
            &["[9] best 10"][..],
        ),
        (
            &VISITS,
            Some("note = 'mine'"),
            9,
            "mine",
            &["[9] best 9", "[9] note mine"],
        ),
        (&[VISITS[0], unique], None, 9, "-", &["[9] best 9"]),
        (
            &[VISITS[0], VISITS[1], &lowers],
            None,
            9,
            "-",
            &["[9] best 9"],
        ),
    ] {
        let mut hub = Vec::new();
        let (world, mut one, mut from, sent, kept) = met(seed, schema, "NULL", &mut hub).await;
        assert!(kept);
        if let Some(set) = resumed {
            from.replica.suspend(&mut from.conn).await.unwrap();
            from.run(&format!("UPDATE scores SET {set} WHERE id = 9"))
                .await;
            let resumed = from.replica.resume(&mut from.conn, Resume::Baseline);
            resumed.await.unwrap();
        }
        for n in 1.. {
            let at = format!("{resumed:?}, stopped at {n}");
            let mut other = from.copy(&world, 2 + n).await;
            let statements = Statements::watch(&mut other.conn).await;
            statements.stop_at(n);
            let stopped = other.replica.apply(&mut other.conn, &sent).await.is_err();
            statements.stop_at(0);
            for _ in 0..2 {
                let applied = other.replica.apply(&mut other.conn, &sent).await.unwrap();
                assert!(!applied.held.is_empty(), "{at}");
                assert!(applied.held.iter().all(|h| h.reason.is_some()), "{at}");
                let rows = [format!("z {best} {note}"), "y - -".into()];
                assert_eq!(other.lines(BESTS).await, rows, "{at}");
                assert_eq!(other.lines(KEPT).await, pins, "{at}");
            }
            // Written by the user, it is sent, and the two become one.
            other
                .run("UPDATE scores SET best = 11, note = 'own' WHERE code = 'z'")
                .await;
            let own = sent_by(&mut other).await;
            assert!(own.iter().any(|c| c.value == Value::Int(11)), "{own:?}");
            let applied = other.replica.apply(&mut other.conn, &sent).await.unwrap();
            assert!(applied.held.is_empty(), "{at}: {:?}", applied.held);
            assert_eq!(other.lines(BESTS).await, ["z 11 own"], "{at}");
            assert!(other.lines(KEPT).await.is_empty(), "{at}");
            if !stopped {
                assert!(n > 20, "{at}");
                one.apply(&own).await;
                assert_eq!(one.lines(BESTS).await, ["z 11 own"], "{at}");
                break;
            }
        }
    }
}

/// A value the user kept there that is lower than the one of the row kept waits so too, as the user
/// may mean it: the greater does not stand for it. The very same value does. So too where the apply
/// is stopped at any statement and made again.
#[tokio::test]
async fn a_lower_value_the_user_kept_waits_as_two_rows_become_one() {
    let (seed, _) = MET[0];
    for (best, waits) in [(10, true), (12, false)] {
        let mut hub = Vec::new();
        let (world, mut one, mut from, sent, kept) = met(seed, &VISITS, "12", &mut hub).await;
        assert!(kept);
        from.replica.suspend(&mut from.conn).await.unwrap();
        from.run(&format!("UPDATE scores SET best = {best} WHERE id = 9"))
            .await;
        let resumed = from.replica.resume(&mut from.conn, Resume::Baseline);
        resumed.await.unwrap();
        for n in 1.. {
            let at = format!("{best}, stopped at {n}");
            let mut other = from.copy(&world, 2 + n).await;
            let statements = Statements::watch(&mut other.conn).await;
            statements.stop_at(n);
            let stopped = other.replica.apply(&mut other.conn, &sent).await.is_err();
            statements.stop_at(0);
            for _ in 0..2 {
                let applied = other.replica.apply(&mut other.conn, &sent).await.unwrap();
                assert_eq!(!applied.held.is_empty(), waits, "{at}: {applied:?}");
                assert!(applied.held.iter().all(|h| h.reason.is_some()), "{at}");
                let mut rows = other.lines(BESTS).await;
                rows.sort();
                let (shown, pins) = match waits {
                    true => (&["y 12 -", "z 10 -"][..], &["[9] best 10"][..]),
                    false => (&["z 12 -"][..], &[][..]),
                };
                assert_eq!(rows, shown, "{at}");
                assert_eq!(other.lines(KEPT).await, pins, "{at}");
            }
            // Writing the value it shows changes nothing; writing another ends the wait.
            other
                .run("UPDATE scores SET best = best WHERE id = 9")
                .await;
            let mut own = sent_by(&mut other).await;
            assert!(own.iter().all(|c| c.field != "best"), "{at}: {own:?}");
            let applied = other.replica.apply(&mut other.conn, &sent).await.unwrap();
            assert_eq!(!applied.held.is_empty(), waits, "{at}: {applied:?}");
            other.run("UPDATE scores SET best = 11 WHERE id = 9").await;
            own.extend(sent_by(&mut other).await);
            let applied = other.replica.apply(&mut other.conn, &sent).await.unwrap();
            assert!(applied.held.is_empty(), "{at}: {:?}", applied.held);
            assert_eq!(other.lines(BESTS).await, ["z 12 -"], "{at}");
            assert!(other.lines(KEPT).await.is_empty(), "{at}");
            if !stopped {
                assert!(n > 20, "{at}");
                one.apply(&own).await;
                assert_eq!(one.lines(BESTS).await, ["z 12 -"], "{at}");
                break;
            }
        }
    }
}

/// While one of two rows that are one record waits to be removed, the user sees both. Where the user
/// deletes the one kept, the other stays with the values it keeps, as the record, here and
/// elsewhere, however the kernel comes to know of it; where the user deletes both, the record goes.
/// So too where the apply is stopped at any statement and made again.
#[tokio::test]
async fn the_user_deleting_one_of_two_rows_that_are_one_record_keeps_the_other() {
    let (seed, _) = MET[0];
    let lowers = answers(5);
    for (schema, best) in [
        (&VISITS[..], Some(10)),
        (&[VISITS[0], VISITS[1], &lowers], None),
    ] {
        for (seen, both) in [
            (Seen::Captured, false),
            (Seen::Suspended, false),
            (Seen::Captured, true),
        ] {
            let mut hub = Vec::new();
            let (world, mut one, mut from, sent, kept) = met(seed, schema, "NULL", &mut hub).await;
            assert!(kept);
            if let Some(best) = best {
                from.replica.suspend(&mut from.conn).await.unwrap();
                from.run(&format!("UPDATE scores SET best = {best} WHERE id = 9"))
                    .await;
                let resumed = from.replica.resume(&mut from.conn, Resume::Baseline);
                resumed.await.unwrap();
            }
            let best = best.unwrap_or(9);
            let applied = from.replica.apply(&mut from.conn, &sent).await.unwrap();
            assert!(!applied.held.is_empty());
            let rows = [format!("z {best} -"), "y - -".into()];
            assert_eq!(from.lines(BESTS).await, rows);
            let own = sent_by(&mut from).await;
            one.apply(&own).await;
            assert_eq!(one.lines(BESTS).await, ["z - -"]);
            world.later(5_000);
            let deletes = if both { "" } else { " WHERE code = 'y'" };
            edits_as(&mut from, seen, &format!("DELETE FROM scores{deletes}")).await;
            if seen != Seen::Captured {
                let resumed = from.replica.resume(&mut from.conn, Resume::Send).await;
                resumed.unwrap();
            }
            for n in 1.. {
                let at = format!("{best}, {seen:?}, both: {both}, stopped at {n}");
                let mut other = from.copy(&world, 2 + n).await;
                let statements = Statements::watch(&mut other.conn).await;
                statements.stop_at(n);
                let stopped = other.replica.apply(&mut other.conn, &sent).await.is_err();
                statements.stop_at(0);
                for _ in 0..2 {
                    let applied = other.replica.apply(&mut other.conn, &sent).await.unwrap();
                    assert!(applied.held.is_empty(), "{at}: {:?}", applied.held);
                    let (row, pin) = (format!("z {best} -"), format!("[9] best {best}"));
                    let there = usize::from(!both);
                    assert_eq!(other.lines(BESTS).await, vec![row; there], "{at}");
                    assert_eq!(other.lines(KEPT).await, vec![pin; there], "{at}");
                }
                if stopped {
                    continue;
                }
                assert!(n > 20, "{at}");
                let own = sent_by(&mut other).await;
                one.apply(&own).await;
                if both {
                    assert!(one.lines(BESTS).await.is_empty(), "{at}");
                    break;
                }
                assert_eq!(one.lines(BESTS).await, ["z - -"], "{at}");
                // It is the record's row: what the user writes there is sent and shows elsewhere.
                world.later(5_000);
                other.run("UPDATE scores SET best = 11, note = 'own'").await;
                let own = sent_by(&mut other).await;
                one.apply(&own).await;
                for peer in [&mut one, &mut other] {
                    assert_eq!(peer.lines(BESTS).await, ["z 11 own"], "{at}");
                }
                // And what is written elsewhere shows here.
                world.later(5_000);
                one.run("UPDATE scores SET best = 20, note = 'm'").await;
                let theirs = one.push(&mut hub).await;
                other.replica.apply(&mut other.conn, &theirs).await.unwrap();
                assert_eq!(other.lines(BESTS).await, ["z 20 m"], "{at}");
                break;
            }
        }
    }
}

/// What the user kept there on resuming then stays in it whatever the record holds, from the row
/// deleted or from what was written elsewhere while it waited, which no row showed. As in any row,
/// it gives way to what is next written. So too where the apply is stopped at any statement and made
/// again.
#[tokio::test]
async fn a_value_the_user_kept_in_the_other_of_two_rows_stays_as_the_user_deletes_one() {
    let (seed, _) = MET[0];
    for (best, theirs) in [("NULL", Some(7)), ("NULL", Some(12)), ("12", None)] {
        for seen in [Seen::Captured, Seen::Suspended] {
            let mut hub = Vec::new();
            let (world, mut one, mut from, sent, kept) = met(seed, &VISITS, best, &mut hub).await;
            assert!(kept);
            from.replica.suspend(&mut from.conn).await.unwrap();
            from.run("UPDATE scores SET best = 10 WHERE id = 9").await;
            let resumed = from.replica.resume(&mut from.conn, Resume::Baseline);
            resumed.await.unwrap();
            let applied = from.replica.apply(&mut from.conn, &sent).await.unwrap();
            assert!(!applied.held.is_empty());
            let own = sent_by(&mut from).await;
            one.apply(&own).await;
            world.later(5_000);
            let mut last = Vec::new();
            if let Some(best) = theirs {
                one.run(&format!("UPDATE scores SET best = {best}")).await;
                last = one.push(&mut hub).await;
                let applied = from.replica.apply(&mut from.conn, &last).await.unwrap();
                assert!(!applied.held.is_empty());
            }
            // The row kept waits to be written with it.
            let shown = best.replace("NULL", "-");
            let rows = ["z 10 -".to_string(), format!("y {shown} -")];
            assert_eq!(from.lines(BESTS).await, rows);
            world.later(5_000);
            edits_as(&mut from, seen, "DELETE FROM scores WHERE id <> 9").await;
            if seen != Seen::Captured {
                let resumed = from.replica.resume(&mut from.conn, Resume::Send).await;
                resumed.unwrap();
            }
            for n in 1.. {
                let at = format!("{best}, then {theirs:?}, {seen:?}, stopped at {n}");
                let mut other = from.copy(&world, 2 + n).await;
                let statements = Statements::watch(&mut other.conn).await;
                statements.stop_at(n);
                let stopped = other.replica.apply(&mut other.conn, &last).await.is_err();
                statements.stop_at(0);
                for _ in 0..2 {
                    let applied = other.replica.apply(&mut other.conn, &last).await.unwrap();
                    assert!(applied.held.is_empty(), "{at}: {:?}", applied.held);
                    assert_eq!(other.lines(BESTS).await, ["z 10 -"], "{at}");
                    assert_eq!(other.lines(KEPT).await, ["[9] best 10"], "{at}");
                }
                if stopped {
                    continue;
                }
                assert!(n > 10, "{at}");
                let own = sent_by(&mut other).await;
                assert!(own.iter().all(|c| c.field != "best"), "{at}: {own:?}");
                one.apply(&own).await;
                world.later(5_000);
                one.run("UPDATE scores SET best = 13").await;
                let next = one.push(&mut hub).await;
                other.replica.apply(&mut other.conn, &next).await.unwrap();
                for peer in [&mut one, &mut other] {
                    assert_eq!(peer.lines(BESTS).await, ["z 13 -"], "{at}");
                }
                assert!(other.lines(KEPT).await.is_empty(), "{at}");
                break;
            }
        }
    }
}

/// Two rows that are one record, the one with a value the user kept waiting to be removed, on the
/// second replica, and what the first last sent.
async fn waiting_beside(hub: &mut Vec<Change>) -> (World, Peer, Peer, Vec<Change>) {
    let (world, mut one, mut other, sent, kept) = met(MET[0].0, &VISITS, "NULL", hub).await;
    assert!(kept);
    other.replica.suspend(&mut other.conn).await.unwrap();
    other.run("UPDATE scores SET best = 10 WHERE id = 9").await;
    let resumed = other.replica.resume(&mut other.conn, Resume::Baseline);
    resumed.await.unwrap();
    let applied = other.replica.apply(&mut other.conn, &sent).await.unwrap();
    assert!(!applied.held.is_empty());
    one.apply(&sent_by(&mut other).await).await;
    world.later(5_000);
    (world, one, other, sent)
}

/// Where the user deletes both rows, but the second only once the first deletion was sent, the
/// record goes everywhere with the second.
#[tokio::test]
async fn the_user_deleting_two_rows_that_are_one_record_one_after_the_other_deletes_it() {
    for first in ["code = 'y'", "id = 9"] {
        let mut hub = Vec::new();
        let (world, mut one, mut other, sent) = waiting_beside(&mut hub).await;
        other
            .run(&format!("DELETE FROM scores WHERE {first}"))
            .await;
        let own = sent_by(&mut other).await;
        one.apply(&own).await;
        let applied = other.replica.apply(&mut other.conn, &sent).await.unwrap();
        assert!(applied.held.is_empty(), "{first}: {:?}", applied.held);
        assert_eq!(other.int("SELECT count(*) FROM scores").await, 1, "{first}");
        assert_eq!(one.lines(BESTS).await, ["z - -"], "{first}");
        world.later(5_000);
        other.run("DELETE FROM scores").await;
        let own = sent_by(&mut other).await;
        one.apply(&own).await;
        other.replica.apply(&mut other.conn, &sent).await.unwrap();
        for peer in [&mut one, &mut other] {
            assert!(peer.lines(BESTS).await.is_empty(), "{first}");
        }
        assert!(other.lines(KEPT).await.is_empty(), "{first}");
    }
}

/// The user replacing the row kept, at its id, is an edit of it: what the user put there is sent,
/// and the other goes on waiting with what it keeps, unless the user's row took its place too, by
/// its code.
#[tokio::test]
async fn the_user_replacing_one_of_two_rows_that_are_one_record_edits_it() {
    for (code, both) in [("code", false), ("'z'", true)] {
        let mut hub = Vec::new();
        let (_, mut one, mut other, sent) = waiting_beside(&mut hub).await;
        other
            .run(&format!(
                "INSERT OR REPLACE INTO scores (id, code, best, note)
                 SELECT id, {code}, 3, 'mine' FROM scores WHERE code = 'y'"
            ))
            .await;
        let own = sent_by(&mut other).await;
        one.apply(&own).await;
        assert_eq!(one.lines(BESTS).await, ["z 3 mine"], "{code}");
        for _ in 0..2 {
            let applied = other.replica.apply(&mut other.conn, &sent).await.unwrap();
            assert_eq!(applied.held.is_empty(), both, "{code}");
            let (rows, pins) = match both {
                true => (&["z 3 mine"][..], &[][..]),
                false => (&["z 10 -", "y 3 mine"][..], &["[9] best 10"][..]),
            };
            assert_eq!(other.lines(BESTS).await, rows, "{code}");
            assert_eq!(other.lines(KEPT).await, pins, "{code}");
        }
    }
}

/// Where the row kept refuses the value by a trigger that had deleted another row first, both are
/// undone, and the row that was not deleted after all is written as it is to be, and reported so.
#[tokio::test]
async fn a_row_a_trigger_deleted_in_a_write_undone_as_two_become_one_is_still_written() {
    let refuses = "CREATE TRIGGER refuses BEFORE UPDATE OF best ON scores
                    WHEN NEW.best = 9 AND NEW.id <> 9 BEGIN
                    DELETE FROM scores WHERE code = 'w'; SELECT RAISE(IGNORE); END";
    let schema = [VISITS[0], VISITS[1], refuses];
    let mut hub = Vec::new();
    let (world, mut one, mut from, mut sent, kept) = met(MET[0].0, &schema, "NULL", &mut hub).await;
    assert!(kept);
    one.run("INSERT INTO scores (code) VALUES ('w')").await;
    let made = one.push(&mut hub).await;
    from.replica.apply(&mut from.conn, &made).await.unwrap();
    world.later(5_000);
    one.run("UPDATE scores SET note = 'n' WHERE code = 'w'")
        .await;
    sent.extend(one.push(&mut hub).await);
    let w = from.int("SELECT id FROM scores WHERE code = 'w'").await;
    let w = from.gid("scores", w).await;
    for n in 1.. {
        let mut other = from.copy(&world, 2 + n).await;
        let statements = Statements::watch(&mut other.conn).await;
        statements.stop_at(n);
        let stopped = other.replica.apply(&mut other.conn, &sent).await.is_err();
        statements.stop_at(0);
        for again in [false, true] {
            let applied = other.replica.apply(&mut other.conn, &sent).await.unwrap();
            assert!(!applied.held.is_empty(), "{n}");
            assert!(applied.held.iter().all(|h| h.gid != w), "{n}: {applied:?}");
            let of_w = applied.touched.iter().filter(|t| t.gid == w);
            let deleted: Vec<_> = of_w.map(|t| t.deleted).collect();
            let wrote = !again && stopped;
            assert_eq!(deleted, vec![false; usize::from(wrote)], "{n}: {applied:?}");
            let rows = ["z 9 -", "y - -", "w - n"];
            assert_eq!(other.lines(BESTS).await, rows, "{n}");
            assert_eq!(other.lines(KEPT).await, ["[9] best 9"], "{n}");
        }
        if !stopped {
            assert!(n > 20, "{n}");
            break;
        }
    }
}

/// Of two greatest values a trigger put in one row, a text and a real, one write's trigger may raise
/// both, or one, and where it would take either the write waits and both are as they were. A value
/// raised is still in the row, and kept, once the user edits the row besides, with capture on or
/// suspended, and only what the user edited is sent.
#[tokio::test]
async fn two_greatest_values_a_trigger_made_in_a_row_are_raised_or_stay_together() {
    let schema = [
        VISITS[0],
        "CREATE TABLE scores (id INTEGER PRIMARY KEY, code TEXT UNIQUE, grade TEXT, mark REAL,
             note TEXT)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::natural("visits", "visits", &["n"]).field("n"),
            Collection::minted("scores", "scores", "id")
                .field("code")
                .field_with("grade", Merge::Max)
                .field_with("mark", Merge::Max)
                .field("note")
                .identity(&["code"]),
        ])
        .unwrap()
    };
    let rows = "SELECT code || ' ' || grade || ' ' || mark || ' ' || COALESCE(note, '-')
                  FROM scores";
    let was = ("m", "1.5");
    for (sets, now) in [
        ("grade = 'p', mark = 2.5", Some(("p", "2.5"))),
        ("grade = 'p'", Some(("p", "1.5"))),
        ("mark = 12", Some(("m", "12.0"))),
        ("grade = 'p', mark = 0.5", None),
        ("grade = 'b', mark = 2.5", None),
        ("grade = 'M', mark = 2.5", None),
        ("grade = 'p', mark = NULL", None),
    ] {
        let world = World::new(6);
        let mut hub = Vec::new();
        let mut one = Peer::in_world(&world, 1, &schema, registry()).await;
        let mut from = Peer::in_world(&world, 2, &schema, registry()).await;
        from.run(&format!(
            "CREATE TRIGGER makes AFTER INSERT ON visits WHEN NEW.n = 9 BEGIN
             INSERT INTO scores (grade, mark) VALUES ('m', 1.5); END;
             CREATE TRIGGER sets AFTER INSERT ON visits WHEN NEW.n = 12 BEGIN
             UPDATE scores SET {sets}; END"
        ))
        .await;
        one.run("INSERT INTO visits VALUES (9)").await;
        let visit = one.push(&mut hub).await;
        from.replica.apply(&mut from.conn, &visit).await.unwrap();
        world.later(5_000);
        from.run("UPDATE scores SET code = 'z'").await;
        sent_by(&mut from).await;
        world.later(5_000);
        one.run("INSERT INTO visits VALUES (12)").await;
        let visit = one.push(&mut hub).await;
        let (grade, mark) = now.unwrap_or(was);
        let pins = [format!("[1] grade {grade}"), format!("[1] mark {mark}")];
        for n in 1.. {
            let at = format!("{sets}, stopped at {n}");
            let mut other = from.copy(&world, 2 + n).await;
            let statements = Statements::watch(&mut other.conn).await;
            statements.stop_at(n);
            let stopped = other.replica.apply(&mut other.conn, &visit).await.is_err();
            statements.stop_at(0);
            for _ in 0..2 {
                let applied = other.replica.apply(&mut other.conn, &visit).await.unwrap();
                assert_eq!(applied.held.is_empty(), now.is_some(), "{at}: {applied:?}");
                let row = format!("z {grade} {mark} -");
                assert_eq!(other.lines(rows).await, [row], "{at}");
                assert_eq!(other.lines(KEPT).await, pins, "{at}");
            }
            if stopped {
                continue;
            }
            assert!(n > 20, "{at}");
            for (note, how) in [
                ("a", None),
                ("b", Some(Resume::Send)),
                ("c", Some(Resume::Baseline)),
            ] {
                let at = format!("{sets}, {note}");
                if how.is_some() {
                    other.replica.suspend(&mut other.conn).await.unwrap();
                }
                other
                    .run(&format!("UPDATE scores SET note = '{note}'"))
                    .await;
                let kept = how == Some(Resume::Baseline);
                if let Some(how) = how {
                    other.replica.resume(&mut other.conn, how).await.unwrap();
                }
                let sent = sent_by(&mut other).await;
                let sent: Vec<_> = sent.iter().map(|c| c.field.as_str()).collect();
                assert_eq!(sent, if kept { &[][..] } else { &["note"] }, "{at}");
                let applied = other.replica.apply(&mut other.conn, &visit).await.unwrap();
                assert_eq!(applied.held.is_empty(), now.is_some(), "{at}: {applied:?}");
                let row = format!("z {grade} {mark} {note}");
                assert_eq!(other.lines(rows).await, [row], "{at}");
                let mut kept_now = other.lines(KEPT).await;
                kept_now.retain(|pin| !pin.contains("note"));
                assert_eq!(kept_now, pins, "{at}");
            }
            break;
        }
    }
}

/// How the user's edit of a row a trigger made comes to the kernel.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Seen {
    /// Capture was on.
    Captured,
    /// Capture was suspended.
    Suspended,
    /// The application's schema change took a capture trigger with it.
    Lost,
}

const SEEN: [Seen; 3] = [Seen::Suspended, Seen::Lost, Seen::Captured];

/// Two replicas of [`settings`], where an item the first adds has a trigger of the second make a
/// setting with a stamp, a greatest value and a note too long to send, so that it waits, or not.
/// Returns them with what the first sent of the setting `theme` before, if it was `chosen`, and
/// what the second sent of the one made, if it was not to wait.
async fn made_setting(
    world: &World,
    hub: &mut Vec<Change>,
    chosen: bool,
    waits: bool,
) -> ([Peer; 2], Vec<Change>, Vec<Change>) {
    let [mut one, mut other] = two(world).await;
    one.run("INSERT INTO items VALUES ('a', 0)").await;
    let item = one.push(hub).await;
    let mut red = Vec::new();
    if chosen {
        one.run(&format!(
            "INSERT INTO settings VALUES ('theme', 'red', {NOW}, 3, 'n1')"
        ))
        .await;
        red = one.push(hub).await;
    }
    world.later(5_000);
    other
        .run(&format!(
            "CREATE TRIGGER defaults AFTER INSERT ON items BEGIN
             INSERT INTO settings VALUES ('theme', 'grey', {NOW}, 9, printf('%.*c', 5000, 'x'));
             END"
        ))
        .await;
    if waits {
        limit(&mut other, Some(2_000)).await;
    }
    other.replica.apply(&mut other.conn, &item).await.unwrap();
    let sent = sent_by(&mut other).await;
    assert_eq!(sent.is_empty(), waits);
    world.later(5_000);
    ([one, other], red, sent)
}

async fn limit(peer: &mut Peer, max: Option<u64>) {
    let replica = peer.replica.clone();
    let limited = replica.record_max_envelope(&mut peer.conn, max).await;
    limited.unwrap();
}

/// Makes the edit `sql` on `peer`, whose capture sees it as `seen` says, up to the resume that is
/// then due.
async fn edits_as(peer: &mut Peer, seen: Seen, sql: &str) {
    match seen {
        Seen::Captured => {}
        Seen::Suspended => peer.replica.suspend(&mut peer.conn).await.unwrap(),
        Seen::Lost => peer.run("DROP TRIGGER fongo_settings_au").await,
    }
    peer.run(sql).await;
}

/// What the user changes in a row a trigger made is the user's edit, made then, whether the row
/// waits to be sent or was, and whether capture saw it; what the user left alone is no one's. So
/// the edit wins over an older choice, and nothing the trigger put there does, also where the
/// record is known here by the time the row is sent.
#[tokio::test]
async fn a_users_edit_of_a_row_a_trigger_made_is_sent_and_the_rest_stays_no_ones() {
    for seen in SEEN {
        for waits in [true, false] {
            for (chosen, arrives) in [(false, 0), (true, 0), (true, 1), (true, 2)] {
                let context = format!("{seen:?}, waits: {waits}, {chosen} {arrives}");
                let world = World::new(6);
                let mut hub = Vec::new();
                let ([mut one, mut other], red, mut sent) =
                    made_setting(&world, &mut hub, chosen, waits).await;
                if arrives == 1 {
                    other.replica.apply(&mut other.conn, &red).await.unwrap();
                }
                // A row that shows the other's choice holds its stamp, which the application moves.
                let stamps = match (waits, arrives) {
                    (false, 1) => format!(", updated_at = {NOW}"),
                    _ => String::new(),
                };
                let edit = format!("UPDATE settings SET value = 'blue'{stamps}");
                edits_as(&mut other, seen, &edit).await;
                if seen != Seen::Captured {
                    let resumed = other.replica.resume(&mut other.conn, Resume::Send).await;
                    resumed.unwrap();
                }
                if arrives == 2 {
                    other.replica.apply(&mut other.conn, &red).await.unwrap();
                }
                limit(&mut other, None).await;
                sent.extend(sent_by(&mut other).await);
                other.replica.apply(&mut other.conn, &red).await.unwrap();
                one.apply(&sent).await;
                one.apply(&sent).await;
                let row = "SELECT value || ' ' || COALESCE(uses, '-') || ' ' || substr(note, 1, 2)
                             FROM settings";
                let settled = if chosen { "blue 3 n1" } else { "blue - xx" };
                for peer in [&mut one, &mut other] {
                    assert_eq!(peer.lines(row).await, [settled], "{context}: {sent:?}");
                }
                let stamp = "SELECT updated_at FROM settings";
                assert_eq!(one.int(stamp).await, other.int(stamp).await, "{context}");
                // One made later on the other replica still wins over it.
                world.later(5_000);
                one.run(&format!(
                    "UPDATE settings SET value = 'green', updated_at = {NOW}"
                ))
                .await;
                let green = one.push(&mut hub).await;
                other.replica.apply(&mut other.conn, &green).await.unwrap();
                let settled = settled.replace("blue", "green");
                assert_eq!(other.lines(row).await, [settled], "{context}");
            }
        }
    }
}

/// The user's edit of a row a trigger made that waits, made while capture was suspended, is kept
/// where the resume, the change of the limit or the collect that sends it is stopped at any of its
/// statements and made again, though the record was known here first.
#[tokio::test]
async fn a_users_edit_of_a_waiting_row_a_trigger_made_outlives_a_stop_at_any_statement() {
    for seen in SEEN {
        let mut n = 0;
        loop {
            n += 1;
            let world = World::new(6);
            let mut hub = Vec::new();
            let ([mut one, mut other], red, _) = made_setting(&world, &mut hub, true, true).await;
            other.replica.apply(&mut other.conn, &red).await.unwrap();
            edits_as(&mut other, seen, "UPDATE settings SET value = 'blue'").await;
            let statements = Statements::watch(&mut other.conn).await;
            statements.stop_at(n);
            let mut stopped = false;
            for step in 0..3 {
                loop {
                    let (conn, replica) = (&mut other.conn, &other.replica);
                    let done = match step {
                        0 => replica.resume(conn, Resume::Send).await,
                        1 => replica
                            .clone()
                            .record_max_envelope(conn, None)
                            .await
                            .map(drop),
                        _ => replica.collect(conn).await.map(drop),
                    };
                    if done.is_ok() {
                        break;
                    }
                    assert!(!stopped, "{seen:?} {n}: {done:?}");
                    stopped = true;
                    statements.stop_at(0);
                }
            }
            let sent = sent_by(&mut other).await;
            one.apply(&sent).await;
            for peer in [&mut one, &mut other] {
                assert_eq!(
                    peer.lines(SETTING_ROWS).await,
                    ["theme blue 3 n1"],
                    "{seen:?}, stopped at {n}: {sent:?}"
                );
                assert_eq!(peer.int("SELECT count(*) FROM fongo_dirty").await, 0);
                assert_eq!(peer.int("SELECT count(*) FROM fongo_found").await, 0);
            }
            if !stopped {
                assert!(n > 40, "{n}");
                break;
            }
        }
    }
}

/// A row a trigger made that waits and was changed by no user but by a migration, whose resume
/// takes it for the baseline, is still no one's; one the user changes after is the user's, and one
/// removed and made again is the user's whole.
#[tokio::test]
async fn a_waiting_row_a_trigger_made_that_a_migration_changes_is_still_no_ones() {
    for (does, settled) in [
        ("SELECT 1", "theme red 3 n1"),
        ("UPDATE settings SET note = 'mine'", "theme red 3 mine"),
        (
            "DELETE FROM settings; INSERT INTO settings (name, value, updated_at, uses)
             VALUES ('theme', 'white', CAST(unixepoch('subsec') AS INTEGER) * 1000, 1)",
            "theme white 3 n1",
        ),
    ] {
        let world = World::new(6);
        let mut hub = Vec::new();
        let ([mut one, mut other], red, _) = made_setting(&world, &mut hub, true, true).await;
        other.replica.suspend(&mut other.conn).await.unwrap();
        other.run("UPDATE settings SET value = upper(value)").await;
        let resumed = other.replica.resume(&mut other.conn, Resume::Baseline);
        resumed.await.unwrap();
        for sql in does.split(';') {
            other.run(sql).await;
        }
        limit(&mut other, None).await;
        let sent = sent_by(&mut other).await;
        other.replica.apply(&mut other.conn, &red).await.unwrap();
        one.apply(&sent).await;
        for peer in [&mut one, &mut other] {
            assert_eq!(
                peer.lines(SETTING_ROWS).await,
                [settled],
                "{does}: {sent:?}"
            );
        }
    }
}

/// The user's edit of a waiting row a trigger made and an edit of the same field made meanwhile on
/// another replica: the later wins on both, and one of them is told of the two. A row that still
/// waits as the other's edit comes is dated when it is sent at last, as any row that waits is.
#[tokio::test]
async fn a_users_edit_of_a_waiting_row_a_trigger_made_meets_one_made_elsewhere_and_is_reported() {
    let registry = || {
        Registry::new(vec![
            Collection::natural("items", "items", &["name"]).field("name"),
            Collection::natural("settings", "settings", &["name"])
                .field("name")
                .field_reporting_conflicts("value")
                .field("note"),
        ])
        .unwrap()
    };
    let schema = [
        "CREATE TABLE items (name TEXT NOT NULL PRIMARY KEY)",
        "CREATE TABLE settings (name TEXT NOT NULL PRIMARY KEY, value TEXT, note TEXT)",
    ];
    for seen in SEEN {
        for later_here in [true, false] {
            for waiting in [false, true] {
                let context = format!("{seen:?}, later here: {later_here}, waiting: {waiting}");
                let world = World::new(6);
                let mut hub = Vec::new();
                let mut one = Peer::in_world(&world, 1, &schema, registry()).await;
                let mut other = Peer::in_world(&world, 2, &schema, registry()).await;
                one.run("INSERT INTO items VALUES ('a')").await;
                let item = one.push(&mut hub).await;
                other
                    .run(
                        "CREATE TRIGGER defaults AFTER INSERT ON items BEGIN
                         INSERT INTO settings VALUES ('theme', 'grey', printf('%.*c', 5000, 'x'));
                         END",
                    )
                    .await;
                limit(&mut other, Some(2_000)).await;
                other.replica.apply(&mut other.conn, &item).await.unwrap();
                world.later(5_000);
                let red = "INSERT INTO settings VALUES ('theme', 'red', 'n1')";
                if later_here {
                    one.run(red).await;
                    world.later(5_000);
                }
                edits_as(&mut other, seen, "UPDATE settings SET value = 'blue'").await;
                if seen != Seen::Captured {
                    let resumed = other.replica.resume(&mut other.conn, Resume::Send).await;
                    resumed.unwrap();
                }
                if !later_here {
                    world.later(5_000);
                    one.run(red).await;
                }
                let red = one.push(&mut hub).await;
                let mut told = Vec::new();
                if waiting {
                    let applied = other.replica.apply(&mut other.conn, &red).await.unwrap();
                    told.extend(applied.conflicts);
                }
                limit(&mut other, None).await;
                let blue = sent_by(&mut other).await;
                for _ in 0..2 {
                    let applied = other.replica.apply(&mut other.conn, &red).await.unwrap();
                    told.extend(applied.conflicts);
                }
                let applied = one.apply(&blue).await;
                one.apply(&blue).await;
                let won = if later_here || waiting {
                    "blue n1"
                } else {
                    "red n1"
                };
                for peer in [&mut one, &mut other] {
                    let rows = peer
                        .lines("SELECT value || ' ' || note FROM settings")
                        .await;
                    assert_eq!(rows, [won], "{context}: {blue:?}");
                }
                told.extend(applied.conflicts);
                let blue = Value::Text("blue".into());
                assert!(
                    told.iter()
                        .any(|c| c.field == "value" && (c.local == blue || c.remote == blue)),
                    "{context}: {told:?}"
                );
            }
        }
    }
}

/// A row a trigger made that waits follows the row it names where a merge gives that one up, which
/// is no edit of the user's: of what it holds only what the user changes is.
#[tokio::test]
async fn a_waiting_row_a_trigger_made_that_a_merge_points_elsewhere_is_still_no_ones() {
    let registry = || {
        Registry::new(vec![
            Collection::minted("shelves", "shelves", "id")
                .field("name")
                .identity(&["name"]),
            Collection::natural("labels", "labels", &["name"])
                .field("name")
                .reference("shelf", "shelves")
                .field("colour")
                .field("note"),
        ])
        .unwrap()
    };
    let schema = [
        "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE TABLE labels (name TEXT NOT NULL PRIMARY KEY, shelf INTEGER, colour TEXT, note TEXT)",
    ];
    let mut repointed = 0;
    for names in ["B", "C"] {
        for (edit, colour) in [
            ("SELECT 1", "red"),
            ("UPDATE labels SET colour = 'blue'", "blue"),
        ] {
            let world = World::new(6);
            let mut hub = Vec::new();
            let mut one = Peer::in_world(&world, 1, &schema, registry()).await;
            let mut other = Peer::in_world(&world, 2, &schema, registry()).await;
            one.run("INSERT INTO shelves VALUES (2, 'B'), (3, 'C')")
                .await;
            other.apply(&one.push(&mut hub).await).await;
            other
                .run(&format!(
                    "CREATE TRIGGER labelled AFTER INSERT ON shelves WHEN NEW.name = 'D' BEGIN
                     INSERT INTO labels SELECT 'l', id, 'grey', printf('%.*c', 5000, 'x')
                       FROM shelves WHERE name = '{names}'; END"
                ))
                .await;
            one.run("INSERT INTO shelves VALUES (4, 'D')").await;
            let shelf = one.push(&mut hub).await;
            one.run("INSERT INTO labels VALUES ('l', 4, 'red', 'n1')")
                .await;
            let chosen = one.push(&mut hub).await;
            one.run("UPDATE shelves SET name = 'B' WHERE name = 'C'")
                .await;
            let merged = one.push(&mut hub).await;
            world.later(5_000);
            limit(&mut other, Some(2_000)).await;
            other.replica.apply(&mut other.conn, &shelf).await.unwrap();
            let shelf = "SELECT shelf FROM labels";
            let named = other.int(shelf).await;
            other.replica.apply(&mut other.conn, &merged).await.unwrap();
            repointed += usize::from(other.int(shelf).await != named);
            world.later(5_000);
            other.replica.suspend(&mut other.conn).await.unwrap();
            other.run(edit).await;
            let resumed = other.replica.resume(&mut other.conn, Resume::Send);
            resumed.await.unwrap();
            limit(&mut other, None).await;
            let sent = sent_by(&mut other).await;
            other.replica.apply(&mut other.conn, &chosen).await.unwrap();
            one.apply(&sent).await;
            let rows = "SELECT s.name || ' ' || l.colour || ' ' || l.note FROM labels AS l
                          JOIN shelves AS s ON s.id = l.shelf";
            for peer in [&mut one, &mut other] {
                let settled = format!("D {colour} n1");
                assert_eq!(
                    peer.lines(rows).await,
                    [settled],
                    "{names}, {edit}: {sent:?}"
                );
            }
        }
    }
    assert!(repointed > 0, "no merge gave up the row the label names");
}

/// Of a waiting row a trigger made in a minted collection, known elsewhere by its identity, what
/// the user changes is the user's too, and the rest replaces nothing.
#[tokio::test]
async fn a_users_edit_of_a_waiting_row_known_by_an_identity_is_sent_and_the_rest_is_no_ones() {
    let registry = || {
        Registry::new(vec![
            Collection::natural("items", "items", &["name"]).field("name"),
            Collection::minted("books", "books", "id")
                .field("isbn")
                .field("title")
                .field("rating")
                .field("note")
                .identity(&["isbn"]),
        ])
        .unwrap()
    };
    let schema = [
        "CREATE TABLE items (name TEXT NOT NULL PRIMARY KEY)",
        "CREATE TABLE books (id INTEGER PRIMARY KEY, isbn TEXT, title TEXT, rating INTEGER,
                             note TEXT)",
    ];
    for seen in [Seen::Suspended, Seen::Captured] {
        for first in [true, false] {
            let world = World::new(6);
            let mut hub = Vec::new();
            let mut one = Peer::in_world(&world, 1, &schema, registry()).await;
            let mut other = Peer::in_world(&world, 2, &schema, registry()).await;
            one.run("INSERT INTO items VALUES ('a')").await;
            let item = one.push(&mut hub).await;
            one.run("INSERT INTO books VALUES (5, 'i', 'chosen', 4, 'n1')")
                .await;
            let chosen = one.push(&mut hub).await;
            world.later(5_000);
            other
                .run(
                    "CREATE TRIGGER defaults AFTER INSERT ON items BEGIN
                     INSERT INTO books VALUES (9, 'i', 'untitled', 0, printf('%.*c', 5000, 'x'));
                     END",
                )
                .await;
            limit(&mut other, Some(2_000)).await;
            other.replica.apply(&mut other.conn, &item).await.unwrap();
            if first {
                other.replica.apply(&mut other.conn, &chosen).await.unwrap();
            }
            world.later(5_000);
            edits_as(&mut other, seen, "UPDATE books SET rating = 5 WHERE id = 9").await;
            if seen == Seen::Suspended {
                let resumed = other.replica.resume(&mut other.conn, Resume::Send).await;
                resumed.unwrap();
            }
            limit(&mut other, None).await;
            let sent = sent_by(&mut other).await;
            other.replica.apply(&mut other.conn, &chosen).await.unwrap();
            one.apply(&sent).await;
            for peer in [&mut one, &mut other] {
                assert_eq!(
                    peer.lines(
                        "SELECT isbn || ' ' || title || ' ' || rating || ' ' || note FROM books"
                    )
                    .await,
                    ["i chosen 5 n1"],
                    "{seen:?}, {first}: {sent:?}"
                );
            }
        }
    }
}

/// Collects on `peer` with its limit lifted, after a resume by `how`, stopping the statement
/// numbered `n` of the whole and making again what it stopped. Says whether it stopped one.
async fn resumes_stopped_at(peer: &mut Peer, how: Resume, n: u64) -> bool {
    let statements = Statements::watch(&mut peer.conn).await;
    statements.stop_at(n);
    let mut stopped = false;
    for step in 0..3 {
        loop {
            let (conn, replica) = (&mut peer.conn, &peer.replica);
            let done = match step {
                0 => replica.resume(conn, how).await,
                1 => {
                    let limited = replica.clone().record_max_envelope(conn, None).await;
                    limited.map(drop)
                }
                _ => replica.collect(conn).await.map(drop),
            };
            if done.is_ok() {
                break;
            }
            assert!(!stopped, "{n}: {done:?}");
            stopped = true;
            statements.stop_at(0);
        }
    }
    stopped
}

/// Settings without a stamp, of which a text is told of where it gives way.
fn plain_settings() -> Registry {
    Registry::new(vec![
        Collection::natural("items", "items", &["name"]).field("name"),
        Collection::natural("settings", "settings", &["name"])
            .field("name")
            .field_reporting_conflicts("value")
            .field("note"),
    ])
    .unwrap()
}

const PLAIN_SETTINGS: [&str; 2] = [
    "CREATE TABLE items (name TEXT NOT NULL PRIMARY KEY)",
    "CREATE TABLE settings (name TEXT NOT NULL PRIMARY KEY, value TEXT, note TEXT)",
];

const PLAIN_ROWS: &str = "SELECT name || ' ' || value || ' ' || substr(note, 1, 2) FROM settings";

/// Two replicas of [`plain_settings`], where a trigger of the second made the setting `theme`,
/// which waits for its size, and the first chose 'red' for it before, which is returned.
async fn made_plain(world: &World) -> ([Peer; 2], Vec<Change>) {
    let mut hub = Vec::new();
    let mut one = Peer::in_world(world, 1, &PLAIN_SETTINGS, plain_settings()).await;
    let mut other = Peer::in_world(world, 2, &PLAIN_SETTINGS, plain_settings()).await;
    one.run("INSERT INTO items VALUES ('a')").await;
    let item = one.push(&mut hub).await;
    one.run("INSERT INTO settings VALUES ('theme', 'red', 'n1')")
        .await;
    let red = one.push(&mut hub).await;
    world.later(5_000);
    other
        .run(
            "CREATE TRIGGER defaults AFTER INSERT ON items BEGIN
             INSERT INTO settings VALUES ('theme', 'grey', printf('%.*c', 5000, 'x')); END",
        )
        .await;
    limit(&mut other, Some(2_000)).await;
    other.replica.apply(&mut other.conn, &item).await.unwrap();
    assert!(sent_by(&mut other).await.is_empty());
    world.later(5_000);
    ([one, other], red)
}

/// The application rebuilds the settings without a suspend, which drops their capture triggers.
const REBUILDS: &str = "DROP TRIGGER defaults; CREATE TABLE rebuilt (name TEXT NOT NULL PRIMARY KEY, value TEXT, note TEXT);
     INSERT INTO rebuilt SELECT * FROM settings WHERE name <> 'theme'; DROP TABLE settings;
     ALTER TABLE rebuilt RENAME TO settings";

/// A setting the user makes at the key of one a trigger made, which waited and was removed while
/// capture was lost, is the user's, though it holds what the trigger put there: it wins over an
/// older choice that arrives before it is sent. So too where the resume is stopped.
#[tokio::test]
async fn a_row_the_user_makes_like_a_waiting_one_that_was_removed_is_the_users() {
    for edit in ["UPDATE settings SET value = 'blue'", "SELECT 1"] {
        for how in [Resume::Send, Resume::Baseline] {
            for n in 0.. {
                let world = World::new(6);
                let ([mut one, mut other], red) = made_plain(&world).await;
                other.run(edit).await;
                for sql in REBUILDS.split(';') {
                    other.run(sql).await;
                }
                let statements = Statements::watch(&mut other.conn).await;
                statements.stop_at(n);
                let stopped = other.replica.resume(&mut other.conn, how).await.is_err();
                statements.stop_at(0);
                if stopped {
                    other.replica.resume(&mut other.conn, how).await.unwrap();
                }
                world.later(5_000);
                other
                    .run("INSERT INTO settings VALUES ('theme', 'grey', printf('%.*c', 5000, 'x'))")
                    .await;
                other.replica.apply(&mut other.conn, &red).await.unwrap();
                limit(&mut other, None).await;
                let sent = sent_by(&mut other).await;
                other.replica.apply(&mut other.conn, &red).await.unwrap();
                one.apply(&sent).await;
                one.apply(&sent).await;
                for peer in [&mut one, &mut other] {
                    assert_eq!(
                        peer.lines(PLAIN_ROWS).await,
                        ["theme grey xx"],
                        "{edit}, {how:?}, {n}: {sent:?}"
                    );
                    assert_eq!(peer.int("SELECT count(*) FROM fongo_found").await, 0);
                }
                let each = edit != "SELECT 1" && how == Resume::Send;
                if !each || n > 0 && !stopped {
                    assert!(!each || n > 20, "{n}");
                    break;
                }
            }
        }
    }
}

/// So is a row found at a first install that waits, as one too large to send does: its deletion
/// is the user's, made when it was, and not the oldest write its values are.
#[tokio::test]
async fn a_waiting_row_found_at_a_first_install_that_the_user_deletes_stays_deleted() {
    for seen in [Some(Seen::Captured), Some(Seen::Suspended), None] {
        for how in [Resume::Send, Resume::Baseline] {
            for n in 0.. {
                let world = World::new(6);
                let mut one = Peer::in_world(&world, 1, &PLAIN_SETTINGS, plain_settings()).await;
                one.run("INSERT INTO settings VALUES ('theme', 'red', 'n1')")
                    .await;
                let red = one.push(&mut Vec::new()).await;
                let mut other = Peer::bare(&[], plain_settings()).await;
                other.conn = world.connect(2).await;
                for sql in PLAIN_SETTINGS {
                    other.run(sql).await;
                }
                other
                    .run(
                        "INSERT INTO settings VALUES ('theme', 'grey', printf('%.*c', 5000, 'x')),
                          ('font', 'found', printf('%.*c', 5000, 'x'))",
                    )
                    .await;
                let limited = other.replica.clone().with_max_envelope(Some(2_000));
                limited.install(&mut other.conn).await.unwrap();
                other.replica.apply(&mut other.conn, &red).await.unwrap();
                world.later(5_000);
                let delete = "DELETE FROM settings WHERE name = 'theme'";
                match seen {
                    Some(seen) => edits_as(&mut other, seen, delete).await,
                    None => {
                        for sql in REBUILDS.split(';').skip(1) {
                            other.run(sql).await;
                        }
                    }
                }
                let stopped = resumes_stopped_at(&mut other, how, n).await;
                let sent = sent_by(&mut other).await;
                other.replica.apply(&mut other.conn, &red).await.unwrap();
                one.apply(&sent).await;
                one.apply(&sent).await;
                for peer in [&mut one, &mut other] {
                    assert_eq!(
                        peer.lines(PLAIN_ROWS).await,
                        ["font found xx"],
                        "{seen:?}, {how:?}, {n}: {sent:?}"
                    );
                    assert_eq!(peer.int("SELECT count(*) FROM fongo_dirty").await, 0);
                    assert_eq!(peer.int("SELECT count(*) FROM fongo_held").await, 0);
                }
                // The row that stands is still the oldest write.
                let font = sent
                    .iter()
                    .find(|ch| ch.value == Value::Text("found".into()));
                assert_eq!(font.unwrap().clock.wall_ms, 0);
                let each = how == Resume::Send && seen == Some(Seen::Suspended);
                if !each || n > 0 && !stopped {
                    assert!(!each || n > 20, "{n}");
                    break;
                }
            }
        }
    }
}

/// A waiting row a trigger made that the user deletes is deleted, whether capture saw it, was
/// suspended, or was lost with the mark of an earlier edit, and wherever the resume or the collect
/// is stopped: the record of it another replica wrote before, received and held, is not shown.
#[tokio::test]
async fn a_waiting_row_a_trigger_made_that_the_user_deletes_stays_deleted() {
    for (edit, seen) in [
        ("SELECT 1", Some(Seen::Captured)),
        ("SELECT 1", Some(Seen::Suspended)),
        ("SELECT 1", None),
        ("UPDATE settings SET value = 'blue'", Some(Seen::Suspended)),
        ("UPDATE settings SET value = 'blue'", None),
        ("DELETE FROM settings", None),
    ] {
        for how in [Resume::Send, Resume::Baseline] {
            for n in 0.. {
                let world = World::new(6);
                let ([mut one, mut other], red) = made_plain(&world).await;
                other.replica.apply(&mut other.conn, &red).await.unwrap();
                world.later(5_000);
                other.run(edit).await;
                world.later(5_000);
                match seen {
                    Some(seen) => edits_as(&mut other, seen, "DELETE FROM settings").await,
                    None => {
                        for sql in REBUILDS.split(';') {
                            other.run(sql).await;
                        }
                    }
                }
                let stopped = resumes_stopped_at(&mut other, how, n).await;
                let sent = sent_by(&mut other).await;
                other.replica.apply(&mut other.conn, &red).await.unwrap();
                one.apply(&sent).await;
                one.apply(&sent).await;
                for peer in [&mut one, &mut other] {
                    assert_eq!(
                        peer.lines(PLAIN_ROWS).await,
                        [""; 0],
                        "{edit}, {seen:?}, {how:?}, {n}: {sent:?}"
                    );
                    assert_eq!(peer.int("SELECT count(*) FROM fongo_dirty").await, 0);
                    assert_eq!(peer.int("SELECT count(*) FROM fongo_found").await, 0);
                    assert_eq!(peer.int("SELECT count(*) FROM fongo_held").await, 0);
                }
                // One written after elsewhere brings it back.
                if n == 0 {
                    world.later(5_000);
                    one.run("INSERT INTO settings VALUES ('theme', 'green', 'n2')")
                        .await;
                    let green = sent_by(&mut one).await;
                    other.replica.apply(&mut other.conn, &green).await.unwrap();
                    assert_eq!(other.lines(PLAIN_ROWS).await, ["theme green n2"]);
                }
                let each = how == Resume::Send
                    && (seen == Some(Seen::Suspended) && edit == "SELECT 1"
                        || seen.is_none() && edit != "SELECT 1");
                if !each || n > 0 && !stopped {
                    assert!(!each || n > 20, "{n}");
                    break;
                }
            }
        }
    }
}

/// A field an upgrade adds while a row a trigger made waits holds its column's default there, which
/// is no edit of the user's, though the user edited the row before: what another replica chose for
/// it stands. What the user writes in it since is the user's.
#[tokio::test]
async fn a_default_an_upgrade_adds_to_a_waiting_row_a_trigger_made_is_no_ones() {
    let upgraded = || {
        Registry::new(vec![
            Collection::natural("items", "items", &["name"]).field("name"),
            Collection::natural("settings", "settings", &["name"])
                .field("name")
                .field_reporting_conflicts("value")
                .field("note")
                .field("size")
                .field("shape"),
        ])
        .unwrap()
    };
    for suspends in [true, false] {
        for (does, size, shape) in [
            ("SELECT 1", 7, "round"),
            ("UPDATE settings SET size = 5", 5, "round"),
            ("UPDATE settings SET shape = 'Light'", 7, "Light"),
        ] {
            for n in 0.. {
                let context = format!("suspends: {suspends}, {does}, {n}");
                let world = World::new(6);
                let ([mut one, mut other], _) = made_plain(&world).await;
                let mut chosen = Vec::new();
                for peer in [&mut one, &mut other] {
                    if !chosen.is_empty() {
                        world.later(5_000);
                        peer.run("UPDATE settings SET value = 'blue'").await;
                    }
                    if suspends {
                        peer.replica.suspend(&mut peer.conn).await.unwrap();
                    }
                    peer.run("ALTER TABLE settings ADD COLUMN size INTEGER DEFAULT '3'")
                        .await;
                    peer.run(
                        "ALTER TABLE settings ADD COLUMN shape TEXT COLLATE NOCASE DEFAULT light",
                    )
                    .await;
                    peer.replica = Replica::new(upgraded());
                    if chosen.is_empty() {
                        let resumed = peer.replica.resume(&mut peer.conn, Resume::Send).await;
                        resumed.unwrap();
                        peer.run("UPDATE settings SET size = 7, shape = 'round'")
                            .await;
                        chosen = sent_by(peer).await;
                    }
                }
                world.later(5_000);
                let statements = Statements::watch(&mut other.conn).await;
                statements.stop_at(n);
                let resumed = other.replica.resume(&mut other.conn, Resume::Send).await;
                statements.stop_at(0);
                let stopped = resumed.is_err();
                if stopped {
                    let resumed = other.replica.resume(&mut other.conn, Resume::Send).await;
                    resumed.unwrap();
                }
                other.run(does).await;
                limit(&mut other, None).await;
                let sent = sent_by(&mut other).await;
                other.replica.apply(&mut other.conn, &chosen).await.unwrap();
                for _ in 0..2 {
                    one.replica.apply(&mut one.conn, &sent).await.unwrap();
                }
                for peer in [&mut one, &mut other] {
                    let rows = "SELECT value || ' ' || size || ' ' || shape FROM settings";
                    assert_eq!(
                        peer.lines(rows).await,
                        [format!("blue {size} {shape}")],
                        "{context}: {sent:?}"
                    );
                }
                if does != "SELECT 1" || n > 0 && !stopped {
                    break;
                }
            }
        }
    }
}

/// A reference that `ON DELETE SET NULL` clears in a waiting row a trigger made, as the user
/// deletes what it names, is no choice of the user's: another replica's move of the row stands. One
/// the user clears is, and so, as in any row, is one cleared so in a row the user writes besides.
#[tokio::test]
async fn a_reference_cleared_with_its_target_in_a_waiting_row_a_trigger_made_is_no_ones() {
    let registry = || {
        Registry::new(vec![
            Collection::minted("shelves", "shelves", "id").field("name"),
            Collection::natural("labels", "labels", &["name"])
                .field("name")
                .reference("shelf", "shelves")
                .field("colour")
                .field("note"),
        ])
        .unwrap()
    };
    let schema = [
        "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE TABLE labels (name TEXT NOT NULL PRIMARY KEY,
             shelf INTEGER REFERENCES shelves (id) ON DELETE SET NULL, colour TEXT, note TEXT)",
    ];
    for (does, settled) in [
        ("DELETE FROM shelves WHERE name = 'B'", "C red n1"),
        ("UPDATE labels SET shelf = NULL", "- red n1"),
        (
            "UPDATE labels SET shelf = NULL; DELETE FROM shelves WHERE name = 'B'",
            "- red n1",
        ),
        (
            "DELETE FROM shelves WHERE name = 'B'; UPDATE labels SET colour = 'blue'",
            "- blue n1",
        ),
    ] {
        for first in [true, false] {
            for n in 0.. {
                let context = format!("{does}, first: {first}, {n}");
                let world = World::new(6);
                let mut hub = Vec::new();
                let mut one = Peer::in_world(&world, 1, &schema, registry()).await;
                let mut other = Peer::in_world(&world, 2, &schema, registry()).await;
                one.run("INSERT INTO shelves VALUES (2, 'B'), (3, 'C')")
                    .await;
                other.apply(&one.push(&mut hub).await).await;
                other
                    .run(
                        "CREATE TRIGGER labelled AFTER INSERT ON shelves WHEN NEW.name = 'D' BEGIN
                         INSERT INTO labels SELECT 'l', id, 'grey', printf('%.*c', 5000, 'x')
                           FROM shelves WHERE name = 'B'; END",
                    )
                    .await;
                one.run("INSERT INTO shelves VALUES (4, 'D')").await;
                let shelf = one.push(&mut hub).await;
                one.run("INSERT INTO labels VALUES ('l', 3, 'red', 'n1')")
                    .await;
                let moved = one.push(&mut hub).await;
                world.later(5_000);
                limit(&mut other, Some(2_000)).await;
                other.replica.apply(&mut other.conn, &shelf).await.unwrap();
                if first {
                    other.replica.apply(&mut other.conn, &moved).await.unwrap();
                }
                world.later(5_000);
                for sql in does.split(';') {
                    other.run(sql).await;
                }
                let stopped = resumes_stopped_at(&mut other, Resume::Send, n).await;
                let sent = sent_by(&mut other).await;
                other.replica.apply(&mut other.conn, &moved).await.unwrap();
                one.apply(&sent).await;
                one.apply(&sent).await;
                let rows = "SELECT COALESCE(s.name, '-') || ' ' || l.colour || ' ' || l.note
                              FROM labels AS l LEFT JOIN shelves AS s ON s.id = l.shelf";
                for peer in [&mut one, &mut other] {
                    assert_eq!(peer.lines(rows).await, [settled], "{context}: {sent:?}");
                }
                let each = does.starts_with("DELETE") && !does.contains(';');
                if !each || n > 0 && !stopped {
                    assert!(!each || n > 20, "{n}");
                    break;
                }
            }
        }
    }
}
