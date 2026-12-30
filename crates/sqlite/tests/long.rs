//! Values longer than the connection stores (`SQLITE_LIMIT_LENGTH`, which an application may lower),
//! received and written: whole sets wait for one, no edit made beside one sends what the row holds
//! for want of it, and one that fits the row but not the kernel's record of it stops nothing.

use std::ffi::c_int;

use fongo_sync_core::Change;
use fongo_sync_sqlite::{Applied, Collected, Collection, HeldReason, Registry};
use libsqlite3_sys as ffi;
use sqlx::SqliteConnection;

mod support;

use support::peer::Peer;
use support::statements::Statements;
use support::world::World;

const LONG: usize = 200_000;
const LOW: c_int = 50_000;
const HIGH: c_int = 1_000_000;

const NOTES: &[&str] =
    &["CREATE TABLE notes (id INTEGER PRIMARY KEY, code TEXT, title TEXT, body TEXT, other TEXT)"];

const ROWS: &str =
    "SELECT code || ' ' || COALESCE(title, '-') || ' ' || COALESCE(length(body), '-')
       || ' ' || COALESCE(other, '-') FROM notes ORDER BY 1";

fn notes() -> Registry {
    Registry::new(vec![
        Collection::minted("notes", "notes", "id")
            .field("code")
            .field("title")
            .field("body")
            .field("other")
            .together(&["title", "body"]),
    ])
    .unwrap()
}

/// Lowers, or raises, the longest text or blob `conn` stores to `bytes`.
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

/// What a peer sends now, without its being acknowledged.
async fn to_send(peer: &mut Peer) -> Vec<Change> {
    peer.replica.collect(&mut peer.conn).await.unwrap();
    let outbox = peer.replica.outbox(&mut peer.conn, u32::MAX).await;
    outbox.unwrap().changes
}

/// Applies `changes`, unchecked: the model of the checks holds values this connection does not.
async fn apply(peer: &mut Peer, changes: &[Change]) -> Applied {
    let applied = peer.replica.apply(&mut peer.conn, changes).await;
    applied.unwrap()
}

/// Collects all there is, and says what was held back.
async fn collect(peer: &mut Peer) -> Collected {
    let step = peer.replica.collect_step(&mut peer.conn, usize::MAX).await;
    step.unwrap()
}

fn reasons(applied: &Applied) -> Vec<Option<HeldReason>> {
    applied.held.iter().map(|h| h.reason).collect()
}

const TOOBIG: [Option<HeldReason>; 1] = [Some(HeldReason::Sqlite {
    code: ffi::SQLITE_TOOBIG,
})];

/// Three replicas of one note, the second of which is yet to apply what the first wrote to its
/// title and, longer than the second stores, its body.
async fn written_long(world: &World) -> (Vec<Peer>, Vec<Change>) {
    let mut peers = Vec::new();
    for i in 0..3 {
        peers.push(Peer::in_world(world, i, NOTES, notes()).await);
    }
    peers[0]
        .run("INSERT INTO notes VALUES (1, 'a', 'old', 'short', 'o')")
        .await;
    let mut hub = Vec::new();
    let first = peers[0].push(&mut hub).await;
    apply(&mut peers[1], &first).await;
    apply(&mut peers[2], &first).await;
    world.later(5);
    peers[0]
        .run(&format!(
            "UPDATE notes SET title = 'new', body = printf('%.*c', {LONG}, 'x')"
        ))
        .await;
    let sent = peers[0].push(&mut hub).await;
    apply(&mut peers[2], &sent).await;
    limit_length(&mut peers[1].conn, LOW).await;
    (peers, sent)
}

/// A set one value of which is too long here waits whole, so the row shows the set as it was; and
/// an edit of the set made meanwhile is held back and reported, not sent with what the row holds
/// for want of that value. Once the value can be stored the edit goes with it, and every replica
/// holds both. So too where any of the steps is stopped at any of its statements and made again.
#[tokio::test]
async fn an_edit_beside_a_value_too_long_here_is_sent_once_it_can_carry_the_value() {
    // The apply that receives the value, the collect of the edit, the last apply, the last collect.
    for stopping in 0..4 {
        for n in 1.. {
            let context = format!("step {stopping} stopped at {n}");
            let world = World::new(5);
            let (mut peers, sent) = written_long(&world).await;
            let mut stopped = false;
            if stopping == 0 {
                let other = &mut peers[1];
                let statements = Statements::watch(&mut other.conn).await;
                statements.stop_at(n);
                stopped = other.replica.apply(&mut other.conn, &sent).await.is_err();
                statements.stop_at(0);
            }
            for incoming in [&sent[..], &sent[..], &sent[..1], &sent[1..], &[]] {
                let applied = apply(&mut peers[1], incoming).await;
                assert_eq!(reasons(&applied), TOOBIG, "{context}");
                assert_eq!(peers[1].lines(ROWS).await, ["a old 5 o"], "{context}");
            }
            world.later(5);
            peers[1].run("UPDATE notes SET title = 'mine'").await;
            if stopping == 1 {
                let other = &mut peers[1];
                let statements = Statements::watch(&mut other.conn).await;
                statements.stop_at(n);
                stopped = other.replica.collect(&mut other.conn).await.is_err();
                statements.stop_at(0);
            }
            let other = &mut peers[1];
            let collected = collect(other).await;
            let held: Vec<_> = collected
                .too_large
                .iter()
                .map(|t| (t.key.as_str(), t.field.as_str(), t.bytes, t.max))
                .collect();
            assert_eq!(held, [("[1]", "body", LONG, LOW as u64)], "{context}");
            assert!(to_send(other).await.is_empty(), "{context}");
            let applied = apply(other, &sent).await;
            assert_eq!(reasons(&applied), TOOBIG, "{context}");
            assert_eq!(applied.too_large.len(), 1, "{context}");
            assert_eq!(other.lines(ROWS).await, ["a mine 5 o"], "{context}");

            limit_length(&mut other.conn, HIGH).await;
            if stopping == 2 {
                let statements = Statements::watch(&mut other.conn).await;
                statements.stop_at(n);
                stopped = other.replica.apply(&mut other.conn, &[]).await.is_err();
                statements.stop_at(0);
            }
            if stopping == 3 {
                let statements = Statements::watch(&mut other.conn).await;
                statements.stop_at(n);
                stopped = other.replica.collect(&mut other.conn).await.is_err();
                statements.stop_at(0);
                // A collect alone sends the value kept, too.
                assert!(!to_send(other).await.is_empty(), "{context}");
            }
            let applied = apply(other, &[]).await;
            assert!(applied.held.is_empty(), "{context}: {:?}", applied.held);
            assert!(applied.too_large.is_empty(), "{context}");
            assert_eq!(other.int("SELECT count(*) FROM fongo_found").await, 0);
            let mine = to_send(other).await;
            for peer in &mut peers {
                apply(peer, &mine).await;
                assert_eq!(peer.lines(ROWS).await, ["a mine 200000 o"], "{context}");
            }
            if !stopped {
                assert!(n > 10, "{context}");
                break;
            }
        }
    }
}

/// While a value of a set waits, an edit of a field outside the set goes alone; and one of the
/// field the value is for goes at once, with the rest of the set as it was received.
#[tokio::test]
async fn an_edit_of_the_field_itself_or_outside_its_set_is_sent_while_a_value_too_long_waits() {
    for (edit, fields, shown) in [
        ("other = 'mine'", &["other"][..], "a new 200000 mine"),
        ("body = 'mine'", &["title", "body"][..], "a new 4 o"),
        (
            "title = 'both', body = 'mine'",
            &["title", "body"][..],
            "a both 4 o",
        ),
    ] {
        let world = World::new(5);
        let (mut peers, sent) = written_long(&world).await;
        apply(&mut peers[1], &sent).await;
        world.later(5);
        peers[1].run(&format!("UPDATE notes SET {edit}")).await;
        let mine = to_send(&mut peers[1]).await;
        let named: Vec<_> = mine.iter().map(|c| c.field.as_str()).collect();
        assert_eq!(named, fields, "{edit}");
        limit_length(&mut peers[1].conn, HIGH).await;
        for peer in &mut peers {
            let applied = apply(peer, &mine).await;
            assert!(applied.held.is_empty(), "{edit}: {:?}", applied.held);
            assert_eq!(peer.lines(ROWS).await, [shown], "{edit}");
        }
        assert_eq!(to_send(&mut peers[1]).await, mine, "{edit}");
    }
}

/// An edit made before the value comes, and not yet collected then, waits for it as one made after
/// does, and what the edit takes the place of is told of where its field reports conflicts.
#[tokio::test]
async fn an_edit_not_collected_when_a_value_too_long_comes_waits_and_reports_what_it_replaces() {
    let telling = || {
        Registry::new(vec![
            Collection::minted("notes", "notes", "id")
                .field("code")
                .field_reporting_conflicts("title")
                .field("body")
                .field("other")
                .together(&["title", "body"]),
        ])
        .unwrap()
    };
    let world = World::new(5);
    let (mut peers, sent) = written_long(&world).await;
    let other = &mut peers[1];
    other.replica = fongo_sync_sqlite::Replica::new(telling());
    other.replica.install(&mut other.conn).await.unwrap();
    world.later(5);
    other.run("UPDATE notes SET title = 'mine'").await;
    let applied = apply(other, &sent).await;
    assert_eq!(reasons(&applied), TOOBIG);
    assert_eq!(applied.too_large.len(), 1);
    assert!(applied.conflicts.is_empty() && applied.set_conflicts.is_empty());
    assert!(to_send(other).await.is_empty());
    limit_length(&mut other.conn, HIGH).await;
    let applied = apply(other, &[]).await;
    assert!(applied.held.is_empty(), "{:?}", applied.held);
    let told = applied.conflicts.len() + applied.set_conflicts.len();
    assert_eq!(told, 1, "{applied:?}");
    let mine = to_send(other).await;
    for peer in &mut peers {
        apply(peer, &mine).await;
        assert_eq!(peer.lines(ROWS).await, ["a mine 200000 o"]);
    }
}

/// An edit that replaces one long text with another is sent, though the record of what it replaced
/// has no room for both, and every other row with it.
#[tokio::test]
async fn an_edit_whose_two_texts_are_too_long_for_one_record_is_sent() {
    let telling = || {
        Registry::new(vec![
            Collection::minted("notes", "notes", "id")
                .field("code")
                .field_reporting_conflicts("body"),
        ])
        .unwrap()
    };
    let world = World::new(5);
    let mut one = Peer::in_world(&world, 1, NOTES, telling()).await;
    let mut other = Peer::in_world(&world, 2, NOTES, telling()).await;
    limit_length(&mut other.conn, LOW).await;
    one.run("INSERT INTO notes (id, code, body) VALUES (1, 'a', printf('%.*c', 40000, 'x'))")
        .await;
    let first = to_send(&mut one).await;
    apply(&mut other, &first).await;
    for text in ["y", "z"] {
        world.later(5);
        other
            .run(&format!(
                "UPDATE notes SET body = printf('%.*c', 40000, '{text}')"
            ))
            .await;
        other.replica.collect(&mut other.conn).await.unwrap();
        let mine = to_send(&mut other).await;
        apply(&mut one, &mine).await;
        let shown = "SELECT substr(body, 1, 1) || length(body) FROM notes";
        assert_eq!(one.lines(shown).await, [format!("{text}40000")]);
        assert!(apply(&mut other, &first).await.conflicts.is_empty());
    }
}

/// A row that waits for a reason of its own says that one while a value of it is kept too; and one
/// deleted meanwhile is reported no more.
#[tokio::test]
async fn a_row_with_a_value_too_long_says_what_else_it_waits_for_and_nothing_once_deleted() {
    const UNIQUE: &[&str] =
        &["CREATE TABLE items (id INTEGER PRIMARY KEY, code TEXT UNIQUE, title TEXT)"];
    let items = || {
        Registry::new(vec![
            Collection::minted("items", "items", "id")
                .field("code")
                .field("title"),
        ])
        .unwrap()
    };
    let world = World::new(5);
    let mut one = Peer::in_world(&world, 1, UNIQUE, items()).await;
    let mut other = Peer::in_world(&world, 2, UNIQUE, items()).await;
    one.run(&format!(
        "INSERT INTO items VALUES (1, 'a', printf('%.*c', {LONG}, 'x'))"
    ))
    .await;
    let mut hub = Vec::new();
    let sent = one.push(&mut hub).await;
    limit_length(&mut other.conn, LOW).await;
    other.run("INSERT INTO items VALUES (7, 'a', 'here')").await;
    let code = ffi::SQLITE_CONSTRAINT_UNIQUE;
    let taken = [Some(HeldReason::Sqlite { code })];
    assert_eq!(reasons(&apply(&mut other, &sent).await), taken);
    other.run("UPDATE items SET code = 'b'").await;
    assert_eq!(reasons(&apply(&mut other, &[]).await), TOOBIG);
    world.later(5);
    one.run("DELETE FROM items").await;
    let deleted = one.push(&mut hub).await;
    assert_eq!(reasons(&apply(&mut other, &deleted).await), []);
    limit_length(&mut other.conn, HIGH).await;
    assert_eq!(reasons(&apply(&mut other, &[]).await), []);
    assert_eq!(other.int("SELECT count(*) FROM items").await, 1);
    assert_eq!(other.int("SELECT count(*) FROM fongo_found").await, 0);
}

/// Where part of a write to a set came before the value too long, and shows, an edit of that part
/// waits for the value too.
#[tokio::test]
async fn an_edit_of_a_set_that_came_in_two_parts_waits_for_the_part_too_long() {
    let world = World::new(5);
    let (mut peers, sent) = written_long(&world).await;
    let (long, short): (Vec<_>, Vec<_>) = sent.into_iter().partition(|c| c.field == "body");
    let other = &mut peers[1];
    apply(other, &short).await;
    assert_eq!(reasons(&apply(other, &long).await), TOOBIG);
    world.later(5);
    other.run("UPDATE notes SET title = 'mine'").await;
    assert!(to_send(other).await.is_empty());
    limit_length(&mut other.conn, HIGH).await;
    apply(other, &[]).await;
    let mine = to_send(other).await;
    for peer in &mut peers {
        apply(peer, &mine).await;
        assert_eq!(peer.lines(ROWS).await, ["a mine 200000 o"]);
    }
}

/// A set written again elsewhere, short, takes the place of the one that waits, and an edit held
/// back beside it goes with the later write.
#[tokio::test]
async fn an_edit_held_beside_a_value_too_long_goes_once_a_later_write_takes_its_place() {
    let world = World::new(5);
    let (mut peers, sent) = written_long(&world).await;
    apply(&mut peers[1], &sent).await;
    world.later(5);
    peers[1].run("UPDATE notes SET title = 'mine'").await;
    assert!(to_send(&mut peers[1]).await.is_empty());
    peers[0].run("UPDATE notes SET body = 'later'").await;
    let later = peers[0].push(&mut Vec::new()).await;
    apply(&mut peers[1], &later).await;
    let mine = to_send(&mut peers[1]).await;
    assert!(!mine.is_empty());
    for peer in &mut peers {
        apply(peer, &later).await;
        apply(peer, &mine).await;
        assert_eq!(peer.lines(ROWS).await, ["a mine 5 o"]);
    }
}

/// An application that writes a row anew under its natural key, with the NULL it read where a
/// value too long here belongs, clears nothing of it elsewhere.
#[tokio::test]
async fn a_row_replaced_under_its_key_does_not_clear_a_value_too_long_here() {
    const TAGS: &[&str] =
        &["CREATE TABLE tags (name TEXT NOT NULL PRIMARY KEY, colour TEXT, note TEXT)"];
    const SHOWN: &str =
        "SELECT name || ' ' || colour || ' ' || COALESCE(length(note), '-') FROM tags";
    let tags = || {
        Registry::new(vec![
            Collection::natural("tags", "tags", &["name"])
                .field("name")
                .field("colour")
                .field("note"),
        ])
        .unwrap()
    };
    let world = World::new(5);
    let mut one = Peer::in_world(&world, 1, TAGS, tags()).await;
    let mut other = Peer::in_world(&world, 2, TAGS, tags()).await;
    one.run(&format!(
        "INSERT INTO tags VALUES ('t', 'red', printf('%.*c', {LONG}, 'x'))"
    ))
    .await;
    let sent = one.push(&mut Vec::new()).await;
    limit_length(&mut other.conn, LOW).await;
    assert_eq!(reasons(&apply(&mut other, &sent).await), TOOBIG);
    assert_eq!(other.lines(SHOWN).await, ["t red -"]);
    world.later(5);
    other.run("PRAGMA recursive_triggers = ON").await;
    other
        .run("INSERT OR REPLACE INTO tags VALUES ('t', 'blue', NULL)")
        .await;
    let mine = to_send(&mut other).await;
    apply(&mut one, &mine).await;
    assert!(mine.is_empty(), "{mine:?}");
    limit_length(&mut other.conn, HIGH).await;
    apply(&mut other, &[]).await;
    let mine = to_send(&mut other).await;
    for peer in [&mut one, &mut other] {
        apply(peer, &mine).await;
        assert_eq!(peer.lines(SHOWN).await, ["t blue 200000"]);
    }
}

/// A received value that fits a row but not the kernel's own record of it, which names the
/// field and more, waits as a longer one does; and so does a row whose values each fit where its
/// record of them all does not. Nothing else waits for them.
#[tokio::test]
async fn a_received_value_just_under_the_longest_stored_stops_nothing() {
    for (title, body) in (LOW as usize - 700..=LOW as usize + 1)
        .step_by(23)
        .chain(LOW as usize - 30..LOW as usize + 1)
        .flat_map(|n| [(0, n), (n / 2, n - n / 2)])
    {
        let context = format!("{title} and {body}");
        let world = World::new(5);
        let mut one = Peer::in_world(&world, 1, NOTES, notes()).await;
        let mut other = Peer::in_world(&world, 2, NOTES, notes()).await;
        limit_length(&mut other.conn, LOW).await;
        one.run(&format!(
            "INSERT INTO notes VALUES (1, 'a', substr(printf('%.*c', {title} + 1, 'x'), 2),
                                       printf('%.*c', {body}, 'x'), 'o'),
                                      (2, 'b', 'b', 'b', 'b')"
        ))
        .await;
        let sent = one.push(&mut Vec::new()).await;
        for incoming in [&sent[..], &[]] {
            let applied = apply(&mut other, incoming).await;
            let whole = other
                .int("SELECT count(*) FROM notes WHERE body <> 'b'")
                .await;
            let held: &[_] = if whole == 1 { &[] } else { &TOOBIG };
            assert_eq!(reasons(&applied), held, "{context}");
            assert_eq!(
                other
                    .int("SELECT count(*) FROM notes WHERE code = 'b'")
                    .await,
                1,
                "{context}"
            );
        }
        // One that stores little more.
        for more in [1, 40, 200, 1_000] {
            limit_length(&mut other.conn, LOW + more).await;
            apply(&mut other, &[]).await;
        }
        let shown = "SELECT length(title) || ' ' || length(body) FROM notes WHERE code = 'a'";
        assert_eq!(other.lines(shown).await, [format!("{title} {body}")]);
        assert!(apply(&mut other, &[]).await.held.is_empty(), "{context}");
        assert!(to_send(&mut other).await.is_empty(), "{context}");
    }
}

/// A row written here that fits its table but not the kernel's record of it is held back and
/// reported, and every other row is sent; so it is where an edit replaces one long value with
/// another, and where the table is found at the install.
#[tokio::test]
async fn a_local_row_just_under_the_longest_stored_stops_no_other() {
    for found in [false, true] {
        for (title, body) in (LOW as usize - 700..LOW as usize - 20)
            .step_by(37)
            .flat_map(|n| [(0, n), (n / 2, n - n / 2)])
        {
            let context = format!("{title} and {body}, found: {found}");
            let world = World::new(5);
            let rows = format!(
                "INSERT INTO notes VALUES (1, 'a', substr(printf('%.*c', {title} + 1, 'x'), 2),
                                           printf('%.*c', {body}, 'x'), 'o'),
                                          (2, 'b', 'b', 'b', 'b')"
            );
            let mut one = Peer::in_world(&world, 1, NOTES, notes()).await;
            let mut other = if found {
                let mut other = Peer::bare(NOTES, notes()).await;
                limit_length(&mut other.conn, LOW).await;
                other.run(&rows).await;
                let installed = other.replica.install(&mut other.conn).await;
                installed.unwrap_or_else(|e| panic!("{context}: {e}"));
                other
            } else {
                let mut other = Peer::in_world(&world, 2, NOTES, notes()).await;
                limit_length(&mut other.conn, LOW).await;
                other.run(&rows).await;
                other
            };
            let collected = other
                .replica
                .collect_step(&mut other.conn, usize::MAX)
                .await;
            let collected = collected.unwrap_or_else(|e| panic!("{context}: {e}"));
            let mine = to_send(&mut other).await;
            apply(&mut one, &mine).await;
            let held = usize::from(one.int("SELECT count(*) FROM notes").await == 1);
            assert_eq!(collected.too_large.len(), held, "{context}");
            assert_eq!(
                one.int("SELECT count(*) FROM notes WHERE code = 'b'").await,
                1
            );
            limit_length(&mut other.conn, HIGH).await;
            let mine = to_send(&mut other).await;
            apply(&mut one, &mine).await;
            let shown = "SELECT length(title) || ' ' || length(body) FROM notes WHERE code = 'a'";
            assert_eq!(one.lines(shown).await, [format!("{title} {body}")]);
        }
    }
}
