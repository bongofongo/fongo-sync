//! Within one collect, rows are dated in the order the application last wrote them, whatever the
//! wall clock read for each write: in one millisecond, across a step back of the clock, or
//! moving on. So when rows written before one collect turn out to be one record, the later write
//! wins. Each case here writes on a clock that moves on between the writes, one that stands
//! still, one set back before each write, and one that reads exactly the epoch for every write
//! but the first, and collects them whole, in steps of one row, by
//! an install that adopts another collection's found rows (whole or in steps), or after a
//! suspend and a resume: every way shows the same rows as the clock that moves on, collected
//! whole.

mod support;

use fongo_sync_sqlite::core::{DELETED, Value};
use fongo_sync_sqlite::{Collection, Registry, Resume};
use sqlx::SqliteConnection;
use support::Counted;
use support::peer::{Peer, same_everywhere, settle};
use support::statements::Statements;
use support::world::World;

const SCHEMA: &[&str] = &[
    "CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER, v TEXT)",
    "CREATE TABLE u (id INTEGER PRIMARY KEY, w TEXT)",
];

/// Rows of `t` whose identity `k` makes them one record; with `found`, also `u`, whose rows an
/// install then finds.
fn registry(found: bool) -> Registry {
    let mut collections = vec![
        Collection::minted("t", "t", "id")
            .field("k")
            .field("v")
            .identity(&["k"]),
    ];
    if found {
        collections.push(Collection::minted("u", "u", "id").field("w"));
    }
    Registry::new(collections).unwrap()
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Clock {
    /// Moves on between two writes.
    Forward,
    /// Stands still: every write shares one millisecond.
    Frozen,
    /// Set back a second before every write but the first.
    Back,
    /// Reads exactly 0 ms, the epoch, for every write but the first.
    Epoch,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Through {
    Collect,
    /// `collect_step` of one row at a time.
    Steps,
    /// An install that adopts the rows found in `u`.
    Install,
    /// The same, `install_step` of one row, then steps of one.
    InstallSteps,
    /// A suspend and a resume, then a collect.
    Resume,
}

const CLOCKS: [Clock; 4] = [Clock::Forward, Clock::Frozen, Clock::Back, Clock::Epoch];

/// Moves `world`'s clock before a write but the first, as `clock` does.
async fn before_write(clock: Clock, world: &World, peer: &mut Peer) {
    match clock {
        Clock::Forward => world.later(5),
        Clock::Frozen => {}
        Clock::Back => world.earlier(1_000),
        Clock::Epoch => {
            let now = "SELECT CAST(unixepoch('subsec') * 1000 AS INTEGER)";
            world.hold(true);
            world.earlier(u64::try_from(peer.int(now).await).unwrap());
            assert_eq!(peer.int(now).await, 0);
        }
    }
}

/// Puts `world`'s clock back where it was before `clock` wrote, and lets it move.
fn after_writes(clock: Clock, world: &World) {
    if clock == Clock::Epoch {
        world.later(1_700_000_010_000);
    }
    world.hold(false);
}
const THROUGH: [Through; 5] = [
    Through::Collect,
    Through::Steps,
    Through::Install,
    Through::InstallSteps,
    Through::Resume,
];

/// What two replicas show of `t` once `writes`, made on one of them by `clock` after both hold
/// three rows, are collected `through` and exchanged.
async fn shown(writes: &[&str], clock: Clock, through: Through) -> Vec<String> {
    let world = World::new(7);
    let mut peers = vec![
        Peer::in_world(&world, 0, SCHEMA, registry(false)).await,
        Peer::in_world(&world, 1, SCHEMA, registry(false)).await,
    ];
    peers[0]
        .run("INSERT INTO t (id, k, v) VALUES (1, 0, 'a'), (2, 1, 'c'), (3, 2, 'e')")
        .await;
    for peer in peers.iter_mut() {
        peer.run("INSERT INTO u (id, w) VALUES (1, 'found'), (2, 'found')")
            .await;
    }
    let mut hub = Vec::new();
    settle(&mut peers, &mut hub).await;
    world.later(1_000);
    world.hold(clock == Clock::Frozen);
    for (i, sql) in writes.iter().enumerate() {
        if i > 0 {
            before_write(clock, &world, &mut peers[0]).await;
        }
        peers[0].run(sql).await;
    }
    after_writes(clock, &world);
    let p = &mut peers[0];
    match through {
        Through::Collect => {}
        Through::Steps => {
            p.writes.before(&mut p.conn, &p.replica, &p.taken).await;
            loop {
                let step = p
                    .replica
                    .collect_step(&mut p.conn, 1)
                    .await
                    .counted()
                    .unwrap();
                p.writes.touched(&step.touched);
                if !step.more {
                    p.writes.after(&mut p.conn, &p.replica).await;
                    break;
                }
                p.writes.after_step(&mut p.conn, &p.replica).await;
            }
            p.midway().await;
        }
        Through::Install => p.upgrade(registry(true)).await,
        Through::InstallSteps => p.upgrade_in_steps(registry(true), 1).await,
        Through::Resume => {
            p.suspend().await;
            p.resume(Resume::Send).await;
        }
    }
    if matches!(through, Through::Install | Through::InstallSteps) {
        peers[1].upgrade(registry(true)).await;
    }
    settle(&mut peers, &mut hub).await;
    same_everywhere(&mut peers, "SELECT k || v FROM t ORDER BY k, v").await
}

/// `writes` show `want` on a clock that moves on, collected whole, and the same on every clock
/// and every way of collecting them.
async fn in_any_order_of_clock(writes: &[&str], want: Option<&[&str]>) {
    let reference = shown(writes, Clock::Forward, Through::Collect).await;
    if let Some(want) = want {
        assert_eq!(reference, want, "{writes:?} on a clock that moves on");
    }
    let mut failures = Vec::new();
    for clock in CLOCKS {
        for through in THROUGH {
            let got = shown(writes, clock, through).await;
            if got != reference {
                failures.push(format!("{clock:?}, {through:?}: {got:?}"));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{writes:?} shows {reference:?} on a clock that moves on, but:\n{}",
        failures.join("\n")
    );
}

/// The later of two writes, to the row with the greater id, wins once the earlier makes the
/// rows one record.
#[tokio::test]
async fn the_later_write_wins_when_it_is_to_the_greater_key() {
    in_any_order_of_clock(
        &[
            "UPDATE t SET k = 0, v = 'first' WHERE id = 2",
            "UPDATE t SET v = 'second' WHERE id = 1",
        ],
        Some(&["0second", "2e"]),
    )
    .await;
}

/// The same, the later write being to the row with the smaller id.
#[tokio::test]
async fn the_later_write_wins_when_it_is_to_the_smaller_key() {
    in_any_order_of_clock(
        &[
            "UPDATE t SET k = 1, v = 'first' WHERE id = 1",
            "UPDATE t SET v = 'second' WHERE id = 2",
        ],
        Some(&["1second", "2e"]),
    )
    .await;
}

/// Three rows that become one record: the last written wins, whichever row it is.
#[tokio::test]
async fn the_last_of_three_writes_wins() {
    in_any_order_of_clock(
        &[
            "UPDATE t SET k = 0, v = 'first' WHERE id = 3",
            "UPDATE t SET k = 0, v = 'second' WHERE id = 2",
            "UPDATE t SET v = 'third' WHERE id = 1",
        ],
        Some(&["0third"]),
    )
    .await;
    in_any_order_of_clock(
        &[
            "UPDATE t SET v = 'first' WHERE id = 1",
            "UPDATE t SET k = 0, v = 'second' WHERE id = 3",
            "UPDATE t SET k = 0, v = 'third' WHERE id = 2",
        ],
        Some(&["0third"]),
    )
    .await;
}

/// A row written, another written, then the first written again: a row is dated by its last
/// write, so the first row's last write wins.
#[tokio::test]
async fn a_row_written_again_is_dated_by_its_last_write() {
    in_any_order_of_clock(
        &[
            "UPDATE t SET k = 0, v = 'first' WHERE id = 2",
            "UPDATE t SET v = 'second' WHERE id = 1",
            "UPDATE t SET v = 'third' WHERE id = 2",
        ],
        Some(&["0third", "2e"]),
    )
    .await;
    in_any_order_of_clock(
        &[
            "UPDATE t SET v = 'first' WHERE id = 1",
            "UPDATE t SET k = 0, v = 'second' WHERE id = 2",
            "UPDATE t SET v = 'third' WHERE id = 1",
        ],
        Some(&["0third", "2e"]),
    )
    .await;
}

/// A row deleted and an edit of a row that becomes one record with it, in either order.
#[tokio::test]
async fn a_deletion_and_an_edit_of_rows_that_become_one_keep_their_order() {
    in_any_order_of_clock(
        &[
            "DELETE FROM t WHERE id = 1",
            "UPDATE t SET k = 0, v = 'second' WHERE id = 2",
        ],
        None,
    )
    .await;
    in_any_order_of_clock(
        &[
            "UPDATE t SET k = 0, v = 'first' WHERE id = 2",
            "DELETE FROM t WHERE id = 1",
        ],
        None,
    )
    .await;
}

/// The marks of a database of layout 5, numbered by the upgrade a suspend makes: in the order
/// layout 5 collected them, by time, then by collection and key, marks of one time sharing a
/// number, a found row's mark (time 0) taking 0 and one before that time less; and the count of
/// writes starts past them.
#[tokio::test]
async fn marks_of_an_older_layout_are_numbered_in_the_order_they_were_collected_in() {
    let world = World::new(3);
    let mut peer = Peer::in_world(&world, 0, SCHEMA, registry(false)).await;
    support::unnumbered_marks(&mut peer.conn).await;
    for (key, at) in [
        ("[1]", 500),
        ("[2]", 300),
        ("[3]", 300),
        ("[4]", 0),
        ("[5]", -7),
        ("[6]", 0),
        ("[7]", 900),
    ] {
        peer.run(&format!(
            "INSERT INTO fongo_dirty (collection, key, at) VALUES ('t', '{key}', {at})"
        ))
        .await;
    }
    peer.replica.suspend(&mut peer.conn).await.unwrap();
    assert_eq!(
        peer.int("SELECT value FROM fongo_meta WHERE key = 'layout'")
            .await,
        9
    );
    let numbered = peer
        .lines("SELECT key || ':' || seq FROM fongo_dirty ORDER BY seq, collection, key")
        .await;
    assert_eq!(
        numbered,
        [
            "[5]:-1", "[4]:0", "[6]:0", "[2]:1", "[3]:1", "[1]:2", "[7]:3"
        ]
    );
    assert_eq!(
        peer.int("SELECT value FROM fongo_meta WHERE key = 'written'")
            .await,
        3
    );
}

/// Writes captured by layout 5 and collected after the upgrade keep the order layout 5 knew,
/// and a write after the upgrade comes after them, on a clock set back below them.
#[tokio::test]
async fn writes_captured_before_an_upgrade_keep_their_order() {
    for later_first in [false, true] {
        let world = World::new(5);
        let mut peers = vec![
            Peer::in_world(&world, 0, SCHEMA, registry(false)).await,
            Peer::in_world(&world, 1, SCHEMA, registry(false)).await,
        ];
        peers[0]
            .run("INSERT INTO t (id, k, v) VALUES (1, 0, 'a'), (2, 1, 'c'), (3, 2, 'e')")
            .await;
        let mut hub = Vec::new();
        settle(&mut peers, &mut hub).await;
        let (first, second) = if later_first {
            (
                "UPDATE t SET k = 0, v = 'first' WHERE id = 2",
                "UPDATE t SET v = 'second' WHERE id = 1",
            )
        } else {
            (
                "UPDATE t SET k = 1, v = 'first' WHERE id = 1",
                "UPDATE t SET v = 'second' WHERE id = 2",
            )
        };
        world.later(1_000);
        peers[0].run(first).await;
        world.later(5);
        peers[0].run(second).await;
        support::unnumbered_marks(&mut peers[0].conn).await;
        peers[0].install().await;
        world.earlier(60_000);
        peers[0]
            .run("UPDATE t SET k = 2, v = 'third' WHERE id = 3")
            .await;
        settle(&mut peers, &mut hub).await;
        let shown = same_everywhere(&mut peers, "SELECT k || v FROM t ORDER BY k, v").await;
        let k = if later_first { "0" } else { "1" };
        assert_eq!(shown, [format!("{k}second"), "2third".to_string()]);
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

/// The install or the suspend that upgrades layout 8, stopped at any statement, leaves the
/// database as it was; once done, what waits to be sent is indexed and as it was, and what was
/// marked is still to be collected, or is collected by the install. A few statements, such as one
/// that begins a savepoint, end before they would see that they are to stop: the upgrade is then
/// whole.
#[tokio::test]
async fn an_upgrade_from_layout_eight_stopped_anywhere_changes_nothing() {
    for suspends in [false, true] {
        let (mut n, mut stopped) = (0, 0);
        let mut all = 0;
        // At 0 nothing is stopped, which counts the statements there are.
        while n <= all {
            let world = World::new(9);
            let mut peer = Peer::in_world(&world, 0, SCHEMA, registry(false)).await;
            peer.run("INSERT INTO t (id, k, v) VALUES (1, 0, 'a'), (2, 1, 'c')")
                .await;
            peer.replica.collect(&mut peer.conn).await.unwrap();
            peer.run("UPDATE t SET v = 'b' WHERE id = 1").await;
            support::unindexed_outbox(&mut peer.conn).await;
            let waiting = "SELECT seq || field || clock FROM fongo_outbox ORDER BY seq";
            let waited = peer.lines(waiting).await;
            assert!(!waited.is_empty());
            let before = dump(&mut peer.conn).await;
            let statements = Statements::watch(&mut peer.conn).await;
            statements.stop_at(n);
            let upgraded = if suspends {
                peer.replica.suspend(&mut peer.conn).await
            } else {
                peer.replica.install(&mut peer.conn).await
            };
            let ran = statements.count();
            statements.stop_at(0);
            if n == 0 {
                upgraded.as_ref().unwrap();
                all = ran;
            }
            n += 1;
            if upgraded.is_err() {
                assert_eq!(dump(&mut peer.conn).await, before, "stopped at {}", n - 1);
                stopped += 1;
                continue;
            }
            assert_eq!(ran, all, "not stopped at {}", n - 1);
            let layout = "SELECT value FROM fongo_meta WHERE key = 'layout'";
            assert_eq!(peer.int(layout).await, 9);
            let index = "SELECT count(*) FROM sqlite_master WHERE name = 'fongo_outbox_gid'";
            assert_eq!(peer.int(index).await, 1);
            assert_eq!(peer.lines("PRAGMA integrity_check").await, ["ok"]);
            assert_eq!(peer.lines(waiting).await[..waited.len()], waited);
            let marked = peer.int("SELECT count(*) FROM fongo_dirty").await;
            assert_eq!(marked, i64::from(suspends));
        }
        eprintln!("{all} statements, {stopped} of them stopping the upgrade");
        assert!(stopped > 20 && stopped * 10 > all * 8, "{stopped} of {all}");
    }
}

/// The install that upgrades layout 5, stopped at any statement, leaves the database as it was;
/// once done, it has collected the marks it found, and numbers the next write past them.
#[tokio::test]
async fn an_upgrade_from_layout_five_stopped_anywhere_changes_nothing() {
    let mut n = 1;
    loop {
        let world = World::new(9);
        let mut peer = Peer::in_world(&world, 0, SCHEMA, registry(false)).await;
        peer.run("INSERT INTO t (id, k, v) VALUES (1, 0, 'a'), (2, 1, 'c')")
            .await;
        support::unnumbered_marks(&mut peer.conn).await;
        let before = dump(&mut peer.conn).await;
        let statements = Statements::watch(&mut peer.conn).await;
        statements.stop_at(n);
        let upgraded = peer.replica.install(&mut peer.conn).await;
        statements.stop_at(0);
        if upgraded.is_err() {
            assert_eq!(dump(&mut peer.conn).await, before, "stopped at {n}");
            n += 1;
            continue;
        }
        let layout = "SELECT value FROM fongo_meta WHERE key = 'layout'";
        assert_eq!(peer.int(layout).await, 9);
        assert_eq!(peer.int("SELECT count(*) FROM fongo_dirty").await, 0);
        let written = "SELECT value FROM fongo_meta WHERE key = 'written'";
        let numbered = peer.int(written).await;
        assert!(numbered >= 1, "{numbered}");
        peer.run("INSERT INTO t (id, k, v) VALUES (3, 2, 'e')")
            .await;
        assert_eq!(
            peer.int("SELECT seq FROM fongo_dirty WHERE key = '[3]'")
                .await,
            numbered + 1
        );
        break;
    }
}

/// Every write is dated after the one before it: an edit of one row, then another row moved to
/// an id that sorts before the first's, leaving an id that sorts before it too. The moved row
/// leaves its old id before it arrives at the new one, so its old entity's deletion is dated
/// before its new entity is made, and both after the edit.
#[tokio::test]
async fn a_row_moved_to_another_id_leaves_it_before_it_arrives() {
    for clock in CLOCKS {
        let world = World::new(11);
        let mut peer = Peer::in_world(&world, 0, SCHEMA, registry(false)).await;
        peer.run("INSERT INTO t (id, k, v) VALUES (4, 0, 'a'), (5, 1, 'c')")
            .await;
        let mut hub = Vec::new();
        peer.push(&mut hub).await;
        let (old, edited) = (peer.gid("t", 4).await, peer.gid("t", 5).await);
        world.later(1_000);
        world.hold(clock == Clock::Frozen);
        peer.run("UPDATE t SET v = 'edited' WHERE id = 5").await;
        before_write(clock, &world, &mut peer).await;
        peer.run("UPDATE t SET id = 12 WHERE id = 4").await;
        after_writes(clock, &world);
        let sent = peer.push(&mut hub).await;
        let new = peer.gid("t", 12).await;
        let at = |gid, field: &str, value: Value| {
            sent.iter()
                .find(|c| c.gid == gid && c.field == field && c.value == value)
                .unwrap_or_else(|| panic!("{clock:?}: {sent:?}"))
                .clock
        };
        let edit = at(edited, "v", Value::Text("edited".into()));
        let (left, arrived) = (
            at(old, DELETED, Value::Int(1)),
            at(new, DELETED, Value::Int(0)),
        );
        assert!(edit < left && left < arrived, "{clock:?}: {sent:?}");
    }
}

/// A row captured before a suspend, and another written while suspended that joins its record:
/// the write made while suspended is the later, and wins, whichever row it is and wherever the
/// clock stood.
#[tokio::test]
async fn a_write_made_while_suspended_wins_over_one_captured_before() {
    let mut failures = Vec::new();
    for (captured, suspended) in [(1, 2), (2, 1)] {
        for clock in CLOCKS {
            let world = World::new(5);
            let mut peers = vec![
                Peer::in_world(&world, 0, SCHEMA, registry(false)).await,
                Peer::in_world(&world, 1, SCHEMA, registry(false)).await,
            ];
            peers[0]
                .run("INSERT INTO t (id, k, v) VALUES (1, 1, 'a'), (2, 2, 'c'), (3, 3, 'e')")
                .await;
            let mut hub = Vec::new();
            settle(&mut peers, &mut hub).await;
            world.later(1_000);
            world.hold(clock == Clock::Frozen);
            peers[0]
                .run(&format!(
                    "UPDATE t SET k = 0, v = 'captured' WHERE id = {captured}"
                ))
                .await;
            peers[0].suspend().await;
            before_write(clock, &world, &mut peers[0]).await;
            peers[0]
                .run(&format!(
                    "UPDATE t SET k = 0, v = 'suspended' WHERE id = {suspended}"
                ))
                .await;
            peers[0].resume(Resume::Send).await;
            after_writes(clock, &world);
            settle(&mut peers, &mut hub).await;
            let shown = same_everywhere(&mut peers, "SELECT k || v FROM t ORDER BY k, v").await;
            if shown != ["0suspended", "3e"] {
                failures.push(format!(
                    "captured {captured}, suspended {suspended}, {clock:?}: {shown:?}"
                ));
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// The count of writes deleted, set to NULL or to text is put back past every mark by the next
/// install, whole or in steps: no write fails after it, and a write after it is dated after
/// writes before it that the install left to collect.
#[tokio::test]
async fn a_count_of_writes_lost_is_put_back_by_the_next_install() {
    let mut failures = Vec::new();
    for damage in [
        "DELETE FROM fongo_meta WHERE key = 'written'",
        "UPDATE fongo_meta SET value = NULL WHERE key = 'written'",
        "UPDATE fongo_meta SET value = 'many' WHERE key = 'written'",
    ] {
        for stepped in [false, true] {
            let world = World::new(13);
            let mut peers = vec![
                Peer::in_world(&world, 0, SCHEMA, registry(false)).await,
                Peer::in_world(&world, 1, SCHEMA, registry(false)).await,
            ];
            peers[0]
                .run("INSERT INTO t (id, k, v) VALUES (1, 0, 'a'), (2, 1, 'c'), (3, 2, 'e'), (4, 3, 'g')")
                .await;
            let mut hub = Vec::new();
            settle(&mut peers, &mut hub).await;
            peers[0].checking = false;
            world.later(1_000);
            for sql in [
                "UPDATE t SET v = 'x' WHERE id = 4",
                "UPDATE t SET v = 'y' WHERE id = 3",
                "UPDATE t SET k = 0, v = 'first' WHERE id = 2",
            ] {
                world.later(5);
                peers[0].run(sql).await;
            }
            peers[0].run(damage).await;
            let p = &mut peers[0];
            let installed = if stepped {
                p.replica.install_step(&mut p.conn, 1).await.map(drop)
            } else {
                p.replica.install(&mut p.conn).await
            };
            installed.unwrap();
            world.later(5);
            let written = sqlx::query("UPDATE t SET v = 'second' WHERE id = 1")
                .execute(&mut p.conn)
                .await;
            if let Err(e) = written {
                failures.push(format!("{damage}, stepped {stepped}: {e}"));
                continue;
            }
            settle(&mut peers, &mut hub).await;
            for peer in peers.iter_mut() {
                let shown = peer.lines("SELECT k || v FROM t ORDER BY k, v").await;
                if shown != ["0second", "2y", "3x"] {
                    failures.push(format!("{damage}, stepped {stepped}: {shown:?}"));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}
