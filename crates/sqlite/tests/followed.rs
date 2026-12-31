//! Synced columns that follow another row's value by a foreign key's `ON UPDATE` action. SQLite
//! changes them as the kernel writes the value they follow, with capture paused: whatever an
//! apply does, each must end as the kernel last wrote it or as the application left it.

mod support;

use fongo_sync_sqlite::core::{Change, Value};
use fongo_sync_sqlite::{Applied, Collection, HeldReason, Registry};
use sqlx::{AssertSqlSafe, Connection, SqliteConnection};
use support::peer::{Peer, later, make, same_everywhere, settle};
use support::statements::Statements;
use support::world::World;

// A device numbers the rows it receives itself, so rows are told apart by what they say.
const SHELVES: &str = "SELECT coalesce(name, '') || ' ' || coalesce(code, 'none')
                         FROM shelves ORDER BY 1";
const LABELS: &str = "SELECT body || ' ' || coalesce(code, 'none') FROM labels ORDER BY 1";

fn labels_with(action: &str) -> [String; 2] {
    [
        "CREATE TABLE shelves (id INTEGER PRIMARY KEY, code TEXT UNIQUE, name TEXT)".into(),
        format!(
            "CREATE TABLE labels (id INTEGER PRIMARY KEY, body TEXT,
                                  code TEXT REFERENCES shelves(code) {action})"
        ),
    ]
}

fn shelves_and_labels() -> Registry {
    Registry::new(vec![
        Collection::minted("shelves", "shelves", "id")
            .field("code")
            .field("name"),
        Collection::minted("labels", "labels", "id")
            .field("body")
            .field("code"),
    ])
    .unwrap()
}

/// Two devices with shelves 1 and 2 at codes x and y, and labels p and q naming them.
async fn library(action: &str) -> (Vec<Peer>, Vec<Change>) {
    let schema = labels_with(action);
    let mut hub = Vec::new();
    let mut peers = make(
        2,
        &[schema[0].as_str(), schema[1].as_str()],
        shelves_and_labels,
    )
    .await;
    for sql in [
        "INSERT INTO shelves VALUES (1, 'x', 'one'), (2, 'y', 'two')",
        "INSERT INTO labels VALUES (1, 'p', 'x'), (2, 'q', 'y')",
    ] {
        peers[0].run(sql).await;
    }
    settle(&mut peers, &mut hub).await;
    later();
    (peers, hub)
}

/// Moves shelf 1 from x to z and shelf 2 from y to x.
async fn move_codes(peer: &mut Peer) {
    for sql in [
        "UPDATE shelves SET code = 'z' WHERE id = 1",
        "UPDATE shelves SET code = 'x' WHERE id = 2",
    ] {
        peer.run(sql).await;
    }
}

/// Every synced row holds what the kernel takes it to hold: written again as it stands, it is
/// marked, and collecting it finds no edit.
async fn unchanged_unseen(peer: &mut Peer, tables: &[(&str, &str)], at: &str) {
    let sent = peer.push(&mut Vec::new()).await;
    assert!(sent.is_empty(), "{at}: the apply sent {sent:#?}");
    for (table, column) in tables {
        peer.run(&format!("UPDATE {table} SET {column} = {column}"))
            .await;
    }
    let sent = peer.push(&mut Vec::new()).await;
    assert!(
        sent.is_empty(),
        "{at}: the apply changed what it never reported: {sent:#?}"
    );
}

const BOTH: &[(&str, &str)] = &[("shelves", "name"), ("labels", "body")];

/// The harm of a value carried along unseen: the row's next edit, of any field, would send it as
/// that device's own newer edit, and it would win everywhere.
#[tokio::test]
async fn the_next_edit_of_another_field_does_not_send_a_value_carried_along() {
    for put_back in [false, true] {
        let (mut peers, mut hub) = library("ON UPDATE CASCADE").await;
        // What the row shows is judged below, by what is sent of it.
        peers[1].checking = false;
        move_codes(&mut peers[0]).await;
        if put_back {
            peers[0]
                .run("UPDATE labels SET code = 'x' WHERE id = 1")
                .await;
        }
        peers[0].push(&mut hub).await;
        let applied = peers[1].pull(&hub).await;
        later();
        peers[1].run("UPDATE labels SET body = body || '!'").await;
        let sent = peers[1].push(&mut hub).await;
        let fields: Vec<&str> = sent.iter().map(|c| c.field.as_str()).collect();
        assert_eq!(fields, ["body", "body"], "{sent:#?} {applied:?}");
        settle(&mut peers, &mut hub).await;
        let shown = same_everywhere(&mut peers, LABELS).await;
        let first = if put_back { "p! x" } else { "p! z" };
        assert_eq!(shown, [first, "q! x"]);
        assert_eq!(applied.waiting, 0, "{applied:?}");
    }
}

/// Each action, and the value put in a label by the sender after it.
#[tokio::test]
async fn a_label_shows_what_was_sent_whatever_the_action() {
    for action in ["CASCADE", "SET NULL", "SET DEFAULT"] {
        let (mut peers, mut hub) = library(&format!("ON UPDATE {action}")).await;
        move_codes(&mut peers[0]).await;
        peers[0].run("UPDATE labels SET code = 'x'").await;
        peers[0].push(&mut hub).await;
        let applied = peers[1].pull(&hub).await;
        assert_eq!(peers[1].lines(LABELS).await, ["p x", "q x"], "{action}");
        assert_eq!(applied.waiting, 0, "{action}: {applied:?}");
        unchanged_unseen(&mut peers[1], BOTH, action).await;
        same_everywhere(&mut peers, SHELVES).await;
    }
}

/// A label edited here and not yet sent as the move arrives keeps the edit, of the code it names
/// or of another field. Where the code it names would be gone, the shelf that has it waits.
#[tokio::test]
async fn a_label_edited_here_as_the_move_arrives_keeps_its_edit() {
    let (mut peers, mut hub) = library("ON UPDATE CASCADE").await;
    move_codes(&mut peers[0]).await;
    peers[0].push(&mut hub).await;
    later();
    peers[1]
        .run("UPDATE labels SET body = 'q mine' WHERE body = 'q'")
        .await;
    peers[1].pull(&hub).await;
    assert_eq!(peers[1].lines(LABELS).await, ["p z", "q mine x"]);
    let sent = peers[1].push(&mut hub).await;
    assert_eq!(sent.len(), 1, "{sent:#?}");
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, LABELS).await,
        ["p z", "q mine x"]
    );

    let (mut peers, mut hub) = library("ON UPDATE CASCADE").await;
    move_codes(&mut peers[0]).await;
    peers[0].push(&mut hub).await;
    later();
    peers[1]
        .run("UPDATE labels SET code = 'y' WHERE body = 'p'")
        .await;
    let applied = peers[1].pull(&hub).await;
    assert_eq!(peers[1].lines(LABELS).await[0], "p y", "{applied:?}");
    let still = |h: &fongo_sync_sqlite::Held| {
        h.collection == "shelves" && h.reason == Some(HeldReason::StillReferenced)
    };
    assert!(applied.held.iter().any(still), "{applied:?}");
    let sent = peers[1].push(&mut hub).await;
    assert_eq!(sent.len(), 1, "{sent:#?}");
    assert_eq!(sent[0].value, Value::Text("y".into()));
    unchanged_unseen(&mut peers[1], BOTH, "waiting").await;
    // A code that is there lets everything go.
    later();
    peers[1]
        .run("INSERT INTO shelves VALUES (3, 'w', 'three')")
        .await;
    peers[1]
        .run("UPDATE labels SET code = 'w' WHERE body = 'p'")
        .await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(peers[1].apply(&[]).await.waiting, 0);
    assert_eq!(same_everywhere(&mut peers, LABELS).await, ["p w", "q x"]);
    same_everywhere(&mut peers, "SELECT code FROM shelves ORDER BY 1").await;
}

/// The change of the code and those of the labels that followed it arrive in two applies, in
/// either order: nothing is shown that was not sent, and in the end all is.
#[tokio::test]
async fn a_move_and_what_followed_it_may_arrive_apart() {
    for labels_first in [false, true] {
        let (mut peers, mut hub) = library("ON UPDATE CASCADE").await;
        let from = hub.len();
        move_codes(&mut peers[0]).await;
        peers[0].push(&mut hub).await;
        let (labels, shelves): (Vec<Change>, Vec<Change>) = hub[from..]
            .iter()
            .cloned()
            .partition(|c| c.collection == "labels");
        assert!(!labels.is_empty() && !shelves.is_empty());
        let parts = if labels_first {
            [labels, shelves]
        } else {
            [shelves, labels]
        };
        peers[1].apply(&parts[0]).await;
        unchanged_unseen(&mut peers[1], BOTH, &format!("{labels_first}")).await;
        let applied = peers[1].apply(&parts[1]).await;
        assert_eq!(applied.waiting, 0, "{labels_first}: {applied:?}");
        assert_eq!(peers[1].lines(LABELS).await, ["p z", "q x"]);
        assert_eq!(peers[1].lines(SHELVES).await, ["one z", "two x"]);
        unchanged_unseen(&mut peers[1], BOTH, "both").await;
    }
}

/// A chain of tables, each following the one before, synced or with an unsynced one between; and
/// rows of a table no registry names, which follow as the application asked.
#[tokio::test]
async fn followers_of_followers_show_what_was_sent() {
    for middle in [true, false] {
        for keyed in [false, true] {
            let tags = if keyed {
                "CREATE TABLE tags (word TEXT NOT NULL PRIMARY KEY,
                                    code TEXT REFERENCES labels(code) ON UPDATE CASCADE) WITHOUT ROWID"
            } else {
                "CREATE TABLE tags (id INTEGER PRIMARY KEY, word TEXT,
                                    code TEXT REFERENCES labels(code) ON UPDATE CASCADE)"
            };
            let labels = if middle {
                "CREATE TABLE labels (id INTEGER PRIMARY KEY, body TEXT,
                                      code TEXT UNIQUE REFERENCES shelves(code) ON UPDATE CASCADE)"
            } else {
                "CREATE TABLE labels (body TEXT, code TEXT NOT NULL PRIMARY KEY
                                      REFERENCES shelves(code) ON UPDATE CASCADE) WITHOUT ROWID"
            };
            let schema = [
                "CREATE TABLE shelves (id INTEGER PRIMARY KEY, code TEXT UNIQUE, name TEXT)",
                labels,
                tags,
                "CREATE TABLE jots (body TEXT, code TEXT REFERENCES shelves(code) ON UPDATE CASCADE)",
            ];
            let registry = || {
                let mut all = vec![
                    Collection::minted("shelves", "shelves", "id")
                        .field("code")
                        .field("name"),
                    if keyed {
                        Collection::natural("tags", "tags", &["word"])
                    } else {
                        Collection::minted("tags", "tags", "id")
                    }
                    .field("word")
                    .field("code"),
                ];
                if middle {
                    all.push(
                        Collection::minted("labels", "labels", "id")
                            .field("body")
                            .field("code"),
                    );
                }
                Registry::new(all).unwrap()
            };
            let at = format!("middle synced: {middle}, keyed: {keyed}");
            let mut hub = Vec::new();
            let mut peers = make(2, &schema, registry).await;
            let labels = "INSERT INTO labels (body, code) VALUES ('p', 'x'), ('q', 'y')";
            peers[0]
                .run("INSERT INTO shelves VALUES (1, 'x', 'one'), (2, 'y', 'two')")
                .await;
            peers[0].run(labels).await;
            if !middle {
                peers[1].run("PRAGMA foreign_keys = OFF").await;
                peers[1].run(labels).await;
                peers[1].run("PRAGMA foreign_keys = ON").await;
            }
            peers[0]
                .run("INSERT INTO tags (word, code) VALUES ('a', 'x'), ('b', 'y')")
                .await;
            settle(&mut peers, &mut hub).await;
            peers[1].run("INSERT INTO jots VALUES ('mine', 'x')").await;
            later();
            move_codes(&mut peers[0]).await;
            peers[0].run("UPDATE tags SET code = 'x'").await;
            peers[0].push(&mut hub).await;
            let applied = peers[1].pull(&hub).await;
            let tags = "SELECT word || ' ' || code FROM tags ORDER BY 1";
            assert_eq!(
                peers[1].lines(tags).await,
                ["a x", "b x"],
                "{at}: {applied:?}"
            );
            assert_eq!(applied.waiting, 0, "{at}: {applied:?}");
            let jots = peers[1].lines("SELECT code FROM jots").await;
            assert_eq!(jots, ["z"], "{at}: an unsynced row follows its shelf");
            let mut tables = vec![("shelves", "name"), ("tags", "code")];
            if middle {
                tables.push(("labels", "body"));
            }
            unchanged_unseen(&mut peers[1], &tables, &at).await;
        }
    }
}

/// A foreign key of two columns, one of them moving, and a table that follows itself, where a row
/// may follow the value it holds in the same write.
#[tokio::test]
async fn composite_and_self_followers_show_what_was_sent() {
    let schema = [
        "CREATE TABLE rooms (id INTEGER PRIMARY KEY, floor INTEGER, door TEXT, UNIQUE (floor, door))",
        "CREATE TABLE desks (id INTEGER PRIMARY KEY, body TEXT, floor INTEGER, door TEXT,
                             FOREIGN KEY (floor, door) REFERENCES Rooms (floor, door)
                                 ON UPDATE CASCADE)",
        "CREATE TABLE people (id INTEGER PRIMARY KEY, body TEXT, code TEXT UNIQUE,
                              boss TEXT REFERENCES people(code) ON UPDATE CASCADE)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("desks", "desks", "id")
                .field("body")
                .field("floor")
                .field("door"),
            Collection::minted("people", "people", "id")
                .field("body")
                .field("boss")
                .field("code"),
            Collection::minted("rooms", "rooms", "id")
                .field("floor")
                .field("door"),
        ])
        .unwrap()
    };
    let mut hub = Vec::new();
    let mut peers = make(2, &schema, registry).await;
    for sql in [
        "INSERT INTO rooms VALUES (1, 1, 'x'), (2, 1, 'y')",
        "INSERT INTO desks VALUES (1, 'p', 1, 'x'), (2, 'q', 1, 'y')",
        "INSERT INTO people VALUES (1, 'a', 'x', NULL), (2, 'b', 'y', NULL)",
        "UPDATE people SET boss = 'x'",
    ] {
        peers[0].run(sql).await;
    }
    settle(&mut peers, &mut hub).await;
    later();
    for sql in [
        "UPDATE rooms SET door = 'z' WHERE id = 1",
        "UPDATE rooms SET door = 'x' WHERE id = 2",
        "UPDATE desks SET door = 'x' WHERE id = 1",
        "UPDATE people SET code = 'z' WHERE id = 1",
        "UPDATE people SET code = 'x' WHERE id = 2",
        "UPDATE people SET boss = 'x'",
    ] {
        peers[0].run(sql).await;
    }
    peers[0].push(&mut hub).await;
    let applied = peers[1].pull(&hub).await;
    assert_eq!(applied.waiting, 0, "{applied:?}");
    let desks = "SELECT body || floor || door FROM desks ORDER BY 1";
    let people = "SELECT body || code || boss FROM people ORDER BY 1";
    assert_eq!(peers[1].lines(desks).await, ["p1x", "q1x"]);
    assert_eq!(peers[1].lines(people).await, ["azx", "bxx"]);
    let tables = [("rooms", "floor"), ("desks", "body"), ("people", "body")];
    unchanged_unseen(&mut peers[1], &tables, "composite").await;

    // A row that is to name, in the write that moves its own code, the code it lets go of.
    later();
    for sql in [
        "UPDATE people SET boss = NULL",
        "UPDATE people SET code = 'v' WHERE id = 2",
        "UPDATE people SET code = 'x' WHERE id = 1",
        "UPDATE people SET boss = 'v' WHERE id = 1",
    ] {
        peers[0].run(sql).await;
    }
    settle(&mut peers, &mut hub).await;
    later();
    for sql in [
        "UPDATE people SET code = 'w' WHERE id = 1",
        "UPDATE people SET code = 'x' WHERE id = 2",
        "UPDATE people SET boss = 'x' WHERE id = 1",
    ] {
        peers[0].run(sql).await;
    }
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(
            &mut peers,
            "SELECT body || code || coalesce(boss, '-') FROM people ORDER BY 1"
        )
        .await,
        ["awx", "bx-"]
    );
    unchanged_unseen(&mut peers[1], &tables, "itself").await;
}

/// A row synced by a key that follows another value would become another record: the row that has
/// the value waits until no such row names it.
#[tokio::test]
async fn a_key_is_never_carried_along() {
    let schema = [
        "CREATE TABLE shelves (id INTEGER PRIMARY KEY, code TEXT UNIQUE, name TEXT)",
        "CREATE TABLE notes (code TEXT NOT NULL PRIMARY KEY REFERENCES shelves(code)
                                 ON UPDATE CASCADE, body TEXT)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("shelves", "shelves", "id")
                .field("code")
                .field("name"),
            Collection::natural("notes", "notes", &["code"])
                .field("code")
                .field("body"),
        ])
        .unwrap()
    };
    let mut hub = Vec::new();
    let mut peers = make(2, &schema, registry).await;
    peers[0]
        .run("INSERT INTO shelves VALUES (1, 'x', 'one'), (2, 'y', 'two')")
        .await;
    peers[0].run("INSERT INTO notes VALUES ('x', 'p')").await;
    settle(&mut peers, &mut hub).await;
    later();
    let from = hub.len();
    move_codes(&mut peers[0]).await;
    peers[0].push(&mut hub).await;
    let shelves: Vec<Change> = hub[from..]
        .iter()
        .filter(|c| c.collection == "shelves")
        .cloned()
        .collect();
    peers[1].apply(&shelves).await;
    let notes = "SELECT code || ' ' || body FROM notes ORDER BY code";
    assert_eq!(peers[1].lines(notes).await, ["x p"]);
    unchanged_unseen(
        &mut peers[1],
        &[("shelves", "name"), ("notes", "body")],
        "key",
    )
    .await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(peers[1].apply(&[]).await.waiting, 0);
    assert_eq!(same_everywhere(&mut peers, notes).await, ["z p"]);
    assert_eq!(peers[1].lines(SHELVES).await, ["one z", "two x"]);
}

/// Deferred foreign keys, and none enforced, end alike.
#[tokio::test]
async fn deferred_and_unenforced_foreign_keys_carry_nothing_unseen() {
    for off in [false, true] {
        let deferred = "ON UPDATE CASCADE DEFERRABLE INITIALLY DEFERRED";
        for (sender, put) in [(true, "x"), (false, "y")] {
            let (mut peers, mut hub) = library(deferred).await;
            if off {
                peers[1].run("PRAGMA foreign_keys = OFF").await;
            }
            move_codes(&mut peers[0]).await;
            let put_in = format!("UPDATE labels SET code = '{put}' WHERE body = 'p'");
            if sender {
                peers[0].run(&put_in).await;
            }
            peers[0].push(&mut hub).await;
            later();
            if !sender {
                peers[1].run(&put_in).await;
            }
            let applied = peers[1].pull(&hub).await;
            let at = format!("off {off}, {put}: {applied:?}");
            let shown = peers[1].lines(LABELS).await;
            assert_eq!(shown[0], format!("p {put}"), "{at}");
            peers[1].push(&mut hub).await;
            unchanged_unseen(&mut peers[1], BOTH, &at).await;
        }
    }
}

/// Random moves of codes, edits of labels and of their tags on three devices, exchanged in random
/// pieces: no apply changes a row unseen, whatever waits.
#[tokio::test]
async fn no_apply_of_random_moves_changes_a_synced_row_unseen() {
    let schema = [
        "CREATE TABLE shelves (id INTEGER PRIMARY KEY, code TEXT UNIQUE, name TEXT)",
        "CREATE TABLE labels (id INTEGER PRIMARY KEY, body TEXT,
                              code TEXT UNIQUE REFERENCES shelves(code) ON UPDATE CASCADE)",
        "CREATE TABLE tags (id INTEGER PRIMARY KEY, word TEXT,
                            code TEXT REFERENCES labels(code) ON UPDATE CASCADE)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("labels", "labels", "id")
                .field("body")
                .field("code"),
            Collection::minted("shelves", "shelves", "id")
                .field("code")
                .field("name"),
            Collection::minted("tags", "tags", "id")
                .field("word")
                .field("code"),
        ])
        .unwrap()
    };
    let tables = [("shelves", "name"), ("labels", "body"), ("tags", "word")];
    let mut held = 0;
    // At 47 a row left waiting lets another go, which must not wait for the next operation.
    for seed in [0, 1, 2, 3, 47, 100u64] {
        let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        let mut next = |n: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 11) % n
        };
        let mut hub = Vec::new();
        let world = World::new(seed);
        let mut peers = Vec::new();
        for n in 0..3 {
            peers.push(Peer::in_world(&world, n, &schema, registry()).await);
        }
        for sql in [
            "INSERT INTO shelves VALUES (1, 'a', ''), (2, 'b', ''), (3, 'c', '')",
            "INSERT INTO labels VALUES (1, '', 'a'), (2, '', 'b')",
            "INSERT INTO tags VALUES (1, '', 'a'), (2, '', 'b'), (3, '', 'a')",
        ] {
            peers[0].run(sql).await;
        }
        settle(&mut peers, &mut hub).await;
        for step in 0..14 {
            let at = format!("seed {seed}, step {step}");
            let i = next(3) as usize;
            let code = ["a", "b", "c", "d", "e"][next(5) as usize];
            let id = next(3) + 1;
            let table = ["shelves", "shelves", "labels", "tags"][next(4) as usize];
            for _ in 0..=next(2) {
                let code = if next(2) == 0 {
                    code
                } else {
                    ["a", "b", "c", "d", "e"][next(5) as usize]
                };
                let sql = format!("UPDATE {table} SET code = '{code}' WHERE id = {id}");
                eprintln!("{at}: {i} runs {sql}");
                support::writes::attempt(&mut peers[i].conn, &sql).await;
            }
            world.later(5);
            if next(3) == 0 {
                peers[i].push(&mut hub).await;
            }
            let j = next(3) as usize;
            eprintln!("{at}: {j} pulls");
            let applied = if next(3) == 0 && peers[j].cursor < hub.len() {
                let some =
                    peers[j].cursor + 1 + next((hub.len() - peers[j].cursor) as u64) as usize;
                let part = hub[..some].to_vec();
                peers[j].pull(&part).await
            } else {
                peers[j].pull(&hub).await
            };
            held += applied.waiting;
            // Its own edits are collected by the apply, and are to be sent.
            peers[j].push(&mut hub).await;
            unchanged_unseen(&mut peers[j], &tables, &at).await;
        }
        settle(&mut peers, &mut hub).await;
        for peer in &mut peers {
            unchanged_unseen(peer, &tables, &format!("seed {seed}, settled")).await;
        }
    }
    eprintln!("{held} rows waited");
}

async fn text(conn: &mut SqliteConnection, sql: &str) -> Vec<String> {
    sqlx::query_scalar(AssertSqlSafe(sql.to_string()))
        .fetch_all(conn)
        .await
        .unwrap()
}

/// The apply stopped at each of its statements, by an interrupt after which the connection is
/// closed: the file opened again holds the rows as before, and the apply made again ends as one
/// not stopped. With `edited`, a label's own edit makes the apply start again to undo a move.
#[tokio::test]
async fn an_apply_stopped_at_any_statement_leaves_no_row_carried_along() {
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("followed-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let open = async |path: &std::path::Path| {
        let mut conn = SqliteConnection::connect(&format!("sqlite://{}", path.display()))
            .await
            .unwrap();
        sqlx::query("PRAGMA foreign_keys = ON")
            .execute(&mut conn)
            .await
            .unwrap();
        conn
    };
    for edited in [false, true] {
        let (mut peers, mut hub) = library("ON UPDATE CASCADE").await;
        let from = hub.len();
        move_codes(&mut peers[0]).await;
        peers[0]
            .run("UPDATE labels SET code = 'x' WHERE id = 1")
            .await;
        peers[0].push(&mut hub).await;
        let replica = fongo_sync_sqlite::Replica::new(shelves_and_labels());
        let origin = dir.join(format!("origin-{edited}.db"));
        std::fs::File::create(&origin).unwrap();
        let mut conn = open(&origin).await;
        for sql in labels_with("ON UPDATE CASCADE") {
            sqlx::query(AssertSqlSafe(sql))
                .execute(&mut conn)
                .await
                .unwrap();
        }
        replica.install(&mut conn).await.unwrap();
        replica.apply(&mut conn, &hub[..from]).await.unwrap();
        later();
        if edited {
            sqlx::query("UPDATE labels SET code = 'y' WHERE body = 'p'")
                .execute(&mut conn)
                .await
                .unwrap();
        }
        conn.close().await.unwrap();
        let mut before = None;
        let mut whole: Option<(Vec<String>, Vec<String>)> = None;
        for n in 0.. {
            let path = dir.join(format!("run-{edited}.db"));
            std::fs::copy(&origin, &path).unwrap();
            let mut conn = open(&path).await;
            let was = (
                text(&mut conn, SHELVES).await,
                text(&mut conn, LABELS).await,
            );
            let before = before.get_or_insert(was.clone());
            assert_eq!(*before, was);
            let watch = Statements::watch(&mut conn).await;
            watch.stop_at(n);
            let result: Result<Applied, _> = replica.apply(&mut conn, &hub[from..]).await;
            watch.stop_at(0);
            let count = watch.count();
            conn.close_hard().await.unwrap();
            let mut conn = open(&path).await;
            if result.is_err() {
                let now = (
                    text(&mut conn, SHELVES).await,
                    text(&mut conn, LABELS).await,
                );
                assert_eq!(now, was, "stopped at {n}");
                replica.apply(&mut conn, &hub[from..]).await.unwrap();
            }
            let now = (
                text(&mut conn, SHELVES).await,
                text(&mut conn, LABELS).await,
            );
            let whole = whole.get_or_insert(now.clone());
            assert_eq!(now, *whole, "stopped at {n}");
            assert_eq!(now.1[0], if edited { "p y" } else { "p x" }, "at {n}");
            conn.close().await.unwrap();
            if n > 0 && result.is_ok() && n > count {
                break;
            }
        }
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// What it costs: an apply that writes no followed column runs the statements it would run were
/// nothing followed.
#[tokio::test]
async fn only_an_apply_that_writes_a_followed_column_pays_for_it() {
    let mut counts = Vec::new();
    for action in ["", "ON UPDATE CASCADE"] {
        let (mut peers, mut hub) = library(action).await;
        let mut of = Vec::new();
        for writes in [
            &[
                "UPDATE shelves SET name = name || '!'",
                "UPDATE labels SET body = body || '!', code = 'y'",
                "INSERT INTO shelves VALUES (3, 'w', 'three')",
                "INSERT INTO labels VALUES (3, 'r', 'w')",
                "DELETE FROM labels WHERE id = 2",
            ][..],
            &["UPDATE shelves SET code = 'v' WHERE id = 1"],
            &["UPDATE shelves SET code = 'u' WHERE id = 3"],
        ] {
            for sql in writes {
                peers[0].run(sql).await;
            }
            peers[0].push(&mut hub).await;
            later();
            let changes = hub[peers[1].cursor..].to_vec();
            peers[1].cursor = hub.len();
            unwitnessed(&mut peers[1]).await;
            let peer = &mut peers[1];
            let watch = Statements::watch(&mut peer.conn).await;
            let applied = peer.replica.apply(&mut peer.conn, &changes).await.unwrap();
            // Where nothing follows, the last leaves a label naming no shelf.
            assert!(action.is_empty() || applied.waiting == 0, "{applied:?}");
            of.push((watch.count(), watch.texts()));
            if action.is_empty() && of.len() == 2 {
                break;
            }
        }
        counts.push(of);
    }
    let of = |action: usize, n: usize| counts[action][n].0;
    assert_eq!(of(0, 0), of(1, 0), "no followed column written");
    // The one more is the action, which SQLite counts under the write that has it run.
    assert_eq!(of(0, 1) + 1, of(1, 1), "no row follows the value");
    assert_eq!(counts[0][1].1, counts[1][1].1);
    eprintln!("a value a row follows: {} statements", of(1, 2));
}

/// Removes the tests' own triggers, which change rows of their tables at each write.
async fn unwitnessed(peer: &mut Peer) {
    let names = "SELECT name FROM sqlite_master WHERE type = 'trigger' AND name LIKE 'witness%'";
    for name in peer.lines(names).await {
        peer.run(&format!("DROP TRIGGER {name}")).await;
    }
}

/// A shelf renamed whose labels' own changes have not come waits at each apply until they do, at
/// a cost that grows as the labels do and no faster.
#[tokio::test]
async fn a_rename_waiting_for_its_followers_costs_what_they_are_at_each_try() {
    let mut costs = Vec::new();
    for labels in [200, 800] {
        let (mut peers, mut hub) = library("ON UPDATE CASCADE").await;
        peers[0]
            .run(&format!(
                "WITH RECURSIVE n(i) AS (SELECT 10 UNION ALL SELECT i + 1 FROM n WHERE i < {})
                 INSERT INTO labels SELECT i, 'l' || i, 'x' FROM n",
                labels + 9
            ))
            .await;
        settle(&mut peers, &mut hub).await;
        later();
        let from = hub.len();
        peers[0]
            .run("UPDATE shelves SET code = 'z' WHERE id = 1")
            .await;
        peers[0].push(&mut hub).await;
        let (first, rest): (Vec<Change>, Vec<Change>) = hub[from..]
            .iter()
            .cloned()
            .partition(|c| c.collection == "shelves");
        unwitnessed(&mut peers[1]).await;
        let peer = &mut peers[1];
        let watch = Statements::watch(&mut peer.conn).await;
        let mut of = Vec::new();
        for changes in [&first[..], &[], &rest[..rest.len() / 2], &[]] {
            watch.reset();
            let applied = peer.replica.apply(&mut peer.conn, changes).await.unwrap();
            of.push(watch.count());
            let held: Vec<_> = applied
                .held
                .iter()
                .filter(|h| h.collection == "shelves")
                .collect();
            assert_eq!(held.len(), 1, "{applied:?}");
            assert_eq!(held[0].reason, Some(HeldReason::StillReferenced));
        }
        let applied = peer
            .replica
            .apply(&mut peer.conn, &rest[rest.len() / 2..])
            .await
            .unwrap();
        assert_eq!(applied.waiting, 0, "{applied:?}");
        let left = "SELECT count(*) FROM labels WHERE code = 'x'";
        assert_eq!(peer.int(left).await, 0);
        costs.push(of);
    }
    eprintln!("statements while held, 200 labels and 800: {costs:?}");
    for (few, many) in costs[0].iter().zip(&costs[1]) {
        assert!(*many < few * 5, "{costs:?}");
    }
}

const PEOPLE: &str = "CREATE TABLE people (id INTEGER PRIMARY KEY, body TEXT, code TEXT UNIQUE,
                                           boss TEXT REFERENCES people(code) ON UPDATE CASCADE)";
const STAFF: &str =
    "SELECT body || ' ' || code || ' ' || coalesce(boss, '-') FROM people ORDER BY 1";

fn staff() -> Registry {
    Registry::new(vec![
        Collection::minted("people", "people", "id")
            .field("body")
            .field("boss")
            .field("code"),
    ])
    .unwrap()
}

/// A row that names itself is to name another that takes its code, which it never does, or does
/// in a later apply. It waits, reported, and each apply ends.
#[tokio::test]
async fn a_row_that_follows_itself_waits_and_every_apply_ends() {
    for boss in ["NULL", "'x'"] {
        for apart in [false, true] {
            let at = format!("boss {boss}, apart {apart}");
            let mut hub = Vec::new();
            let mut peers = make(2, &[PEOPLE], staff).await;
            peers[0]
                .run("INSERT INTO people VALUES (1, 'a', 'x', NULL), (2, 'b', 'y', NULL)")
                .await;
            peers[0]
                .run(&format!("UPDATE people SET boss = {boss}"))
                .await;
            settle(&mut peers, &mut hub).await;
            later();
            let from = hub.len();
            for sql in [
                "UPDATE people SET code = 'w' WHERE id = 1",
                "UPDATE people SET code = 'x' WHERE id = 2",
                "UPDATE people SET boss = 'x' WHERE id = 1",
            ] {
                peers[0].run(sql).await;
            }
            let one = peers[0].gid("people", 1).await;
            peers[0].push(&mut hub).await;
            later();
            let watch = Statements::watch(&mut peers[1].conn).await;
            if apart {
                let (first, rest): (Vec<Change>, Vec<Change>) =
                    hub[from..].iter().cloned().partition(|c| c.gid == one);
                let applied = peers[1].apply(&first).await;
                assert_eq!(applied.held.len(), 1, "{at}: {applied:?}");
                assert_eq!(applied.held[0].reason, Some(HeldReason::StillReferenced));
                unchanged_unseen(&mut peers[1], &[("people", "body")], &at).await;
                let applied = peers[1].apply(&rest).await;
                peers[1].cursor = hub.len();
                assert_eq!(applied.waiting, 0, "{at}: {applied:?}");
                settle(&mut peers, &mut hub).await;
                let shown = same_everywhere(&mut peers, STAFF).await;
                assert_eq!(shown[0], "a w x", "{at}");
            } else {
                peers[1]
                    .run("UPDATE people SET code = 'q' WHERE body = 'b'")
                    .await;
                watch.reset();
                let applied = peers[1].pull(&hub).await;
                assert!(watch.count() < 1_000, "{at}: {}", watch.count());
                peers[1].push(&mut hub).await;
                assert!(
                    applied
                        .held
                        .iter()
                        .any(|h| h.reason == Some(HeldReason::StillReferenced)),
                    "{at}: {applied:?}"
                );
                unchanged_unseen(&mut peers[1], &[("people", "body")], &at).await;
                settle(&mut peers, &mut hub).await;
                for peer in &mut peers {
                    assert!(peer.apply(&[]).await.waiting > 0, "{at}");
                    unchanged_unseen(peer, &[("people", "body")], &at).await;
                }
                later();
                peers[0].run("UPDATE people SET boss = NULL").await;
                settle(&mut peers, &mut hub).await;
                for peer in &mut peers {
                    assert_eq!(peer.apply(&[]).await.waiting, 0, "{at}");
                }
                let shown = same_everywhere(&mut peers, STAFF).await;
                assert_eq!(shown, ["a w -", "b q -"], "{at}");
            }
        }
    }
}

/// The value followed is computed from the field the kernel writes.
#[tokio::test]
async fn a_label_that_follows_a_computed_value_shows_what_was_sent() {
    for kept in ["STORED", "VIRTUAL"] {
        for back in [false, true] {
            let shelves = format!(
                "CREATE TABLE shelves (id INTEGER PRIMARY KEY, base TEXT, name TEXT,
                      code TEXT GENERATED ALWAYS AS (upper(base)) {kept} UNIQUE)"
            );
            let schema = [
                shelves.as_str(),
                "CREATE TABLE labels (id INTEGER PRIMARY KEY, body TEXT,
                                      code TEXT REFERENCES shelves(code) ON UPDATE CASCADE)",
            ];
            let registry = || {
                Registry::new(vec![
                    Collection::minted("shelves", "shelves", "id")
                        .field("base")
                        .field("name"),
                    Collection::minted("labels", "labels", "id")
                        .field("body")
                        .field("code"),
                ])
                .unwrap()
            };
            let mut hub = Vec::new();
            let mut peers = make(2, &schema, registry).await;
            unwitnessed(&mut peers[1]).await;
            for sql in [
                "INSERT INTO shelves (id, base, name) VALUES (1, 'x', 'one'), (2, 'y', 'two')",
                "INSERT INTO labels VALUES (1, 'p', 'X'), (2, 'q', 'Y')",
            ] {
                peers[0].run(sql).await;
            }
            settle(&mut peers, &mut hub).await;
            later();
            for sql in [
                "UPDATE shelves SET base = 'z' WHERE id = 1",
                "UPDATE shelves SET base = 'x' WHERE id = 2",
            ] {
                peers[0].run(sql).await;
            }
            if back {
                peers[0]
                    .run("UPDATE labels SET code = 'X' WHERE body = 'p'")
                    .await;
            }
            peers[0].push(&mut hub).await;
            later();
            let applied = peers[1].pull(&hub).await;
            assert_eq!(applied.waiting, 0, "{kept}, {back}: {applied:?}");
            let shown = [if back { "p X" } else { "p Z" }, "q X"];
            assert_eq!(peers[1].lines(LABELS).await, shown, "{kept}");
            peers[1].run("UPDATE labels SET body = body || '!'").await;
            let sent = peers[1].push(&mut hub).await;
            assert!(sent.iter().all(|c| c.field == "body"), "{sent:#?}");
            settle(&mut peers, &mut hub).await;
            same_everywhere(&mut peers, LABELS).await;
        }
    }
}

/// Whether SQLite, as this is built with it, carries what `labels` declares: some releases leave
/// alone a number in a column of no type that names a text spelling it.
async fn carries(labels: &str, shelves: &str) -> bool {
    let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
    for sql in [
        "PRAGMA foreign_keys = ON",
        shelves,
        labels,
        "INSERT INTO shelves VALUES (1, '1a', ''), (2, '1', '')",
        "INSERT INTO labels VALUES (1, 'p', 1)",
        "UPDATE shelves SET code = '3' WHERE id = 2",
    ] {
        sqlx::query(AssertSqlSafe(sql))
            .execute(&mut conn)
            .await
            .unwrap();
    }
    text(&mut conn, "SELECT code || '' FROM labels").await == ["3"]
}

/// A label may name a code it spells otherwise: a number in a column of no type or a blob's, or
/// letters of another case. SQLite compares the two as the column named does, and carries it.
#[tokio::test]
async fn a_label_that_spells_its_code_otherwise_shows_what_was_sent() {
    for (typed, collation, [x, y]) in [
        ("", "", ["1", "2"]),
        ("BLOB", "", ["1", "2"]),
        ("TEXT", "COLLATE NOCASE", ["'X'", "'Y'"]),
    ] {
        let labels = format!(
            "CREATE TABLE labels (id INTEGER PRIMARY KEY, body TEXT,
                                  code {typed} REFERENCES shelves(code) ON UPDATE CASCADE)"
        );
        let shelves = format!(
            "CREATE TABLE shelves (id INTEGER PRIMARY KEY, code TEXT {collation} UNIQUE, name TEXT)"
        );
        let carried = carries(&labels, &shelves).await;
        eprintln!("{typed} {collation}: carried {carried}");
        let schema = [shelves.as_str(), labels.as_str()];
        let mut hub = Vec::new();
        let mut peers = make(2, &schema, shelves_and_labels).await;
        let of = |code: &str| format!("lower({code})");
        for sql in [
            format!(
                "INSERT INTO shelves VALUES (1, {}, 'one'), (2, {}, 'two')",
                of(x),
                of(y)
            ),
            format!("INSERT INTO labels VALUES (1, 'p', {x}), (2, 'q', {y}), (3, 'r', {x})"),
        ] {
            peers[0].run(&sql).await;
        }
        settle(&mut peers, &mut hub).await;
        later();
        for sql in [
            "UPDATE shelves SET code = '3' WHERE id = 1".to_string(),
            format!("UPDATE shelves SET code = {} WHERE id = 2", of(x)),
            format!("UPDATE labels SET code = {x} WHERE body = 'p'"),
        ] {
            peers[0].run(&sql).await;
        }
        let codes = "SELECT body || ' ' || typeof(code) || ' ' || code FROM labels ORDER BY 1";
        let shown = peers[0].lines(codes).await;
        assert_eq!(shown[2] == "r text 3", carried, "{typed}: {shown:?}");
        peers[0].push(&mut hub).await;
        later();
        let applied = peers[1].pull(&hub).await;
        assert_eq!(applied.waiting, 0, "{typed}: {applied:?}");
        assert_eq!(peers[1].lines(codes).await, shown, "{typed}");
        unchanged_unseen(&mut peers[1], BOTH, typed).await;

        // Another device's label at a code that goes: the shelf waits where it would be carried.
        later();
        peers[1]
            .run(&format!("INSERT INTO labels VALUES (9, 's', {x})"))
            .await;
        peers[0]
            .run("UPDATE labels SET code = '3' WHERE body <> 'r'")
            .await;
        peers[0]
            .run("UPDATE shelves SET code = '4' WHERE id = 2")
            .await;
        peers[0].push(&mut hub).await;
        let before = peers[1]
            .lines("SELECT typeof(code) || code FROM labels WHERE body = 's'")
            .await;
        let applied = peers[1].pull(&hub).await;
        let waits: Vec<_> = applied
            .held
            .iter()
            .map(|h| (h.collection.as_str(), h.reason))
            .collect();
        let shelf = [("shelves", Some(HeldReason::StillReferenced))];
        let expected = if carried { &shelf[..] } else { &[] };
        assert_eq!(waits, expected, "{typed}: {applied:?}");
        let now = peers[1]
            .lines("SELECT typeof(code) || code FROM labels WHERE body = 's'")
            .await;
        assert_eq!(now, before, "{typed}");
        peers[1].push(&mut hub).await;
        unchanged_unseen(&mut peers[1], BOTH, typed).await;
    }
}

/// Tenants, the shelves each has, known by their tenant's code and their own, and the labels on
/// them: a code renamed anywhere is followed through two foreign keys, one of two columns.
#[tokio::test]
async fn a_tenant_or_a_shelf_renamed_takes_all_that_names_it() {
    for natural in [true, false] {
        let shelves = if natural {
            "CREATE TABLE shelves (tenant TEXT NOT NULL REFERENCES tenants(code) ON UPDATE CASCADE,
                                   code TEXT NOT NULL, body TEXT, PRIMARY KEY (tenant, code))"
        } else {
            "CREATE TABLE shelves (id INTEGER PRIMARY KEY,
                                   tenant TEXT NOT NULL REFERENCES tenants(code) ON UPDATE CASCADE,
                                   code TEXT NOT NULL, body TEXT, UNIQUE (tenant, code))"
        };
        let schema = [
            "CREATE TABLE tenants (id INTEGER PRIMARY KEY, code TEXT NOT NULL UNIQUE, name TEXT)",
            shelves,
            "CREATE TABLE labels (id INTEGER PRIMARY KEY, body TEXT, tenant TEXT, code TEXT,
                 FOREIGN KEY (tenant, code) REFERENCES shelves (tenant, code) ON UPDATE CASCADE)",
        ];
        let registry = || {
            let shelves = if natural {
                Collection::natural("shelves", "shelves", &["tenant", "code"])
            } else {
                Collection::minted("shelves", "shelves", "id")
            };
            Registry::new(vec![
                Collection::minted("labels", "labels", "id")
                    .field("body")
                    .field("tenant")
                    .field("code"),
                shelves.field("tenant").field("code").field("body"),
                Collection::minted("tenants", "tenants", "id")
                    .field("code")
                    .field("name"),
            ])
            .unwrap()
        };
        let tables = [("labels", "body"), ("shelves", "body"), ("tenants", "name")];
        let rows = "SELECT 'tenant ' || name || ' ' || code FROM tenants
              UNION ALL SELECT 'shelf ' || body || ' ' || tenant || code FROM shelves
              UNION ALL SELECT 'label ' || body || ' ' || tenant || code FROM labels ORDER BY 1";
        for (n, moves) in [
            &["UPDATE tenants SET code = 'u' WHERE id = 1"][..],
            &["UPDATE shelves SET code = 'c' WHERE tenant = 't' AND code = 'a'"],
            &[
                "UPDATE tenants SET code = 'u' WHERE id = 1",
                "UPDATE shelves SET code = 'c' WHERE tenant = 'u' AND code = 'a'",
            ],
            &[
                "UPDATE tenants SET code = 'u' WHERE id = 1",
                "UPDATE tenants SET code = 't' WHERE id = 2",
            ],
            &[
                "UPDATE shelves SET code = 'c' WHERE tenant = 't' AND code = 'a'",
                "UPDATE shelves SET code = 'a' WHERE tenant = 't' AND code = 'b'",
                "UPDATE labels SET code = 'a' WHERE body = 'p'",
            ],
        ]
        .into_iter()
        .enumerate()
        {
            for apart in [false, true] {
                let at = format!("natural {natural}, moves {n}, apart {apart}");
                eprintln!("{at}");
                let mut hub = Vec::new();
                let mut peers = make(2, &schema, registry).await;
                for sql in [
                    "INSERT INTO tenants VALUES (1, 't', 'one'), (2, 's', 'two')",
                    "INSERT INTO shelves (tenant, code, body)
                          VALUES ('t', 'a', '1'), ('t', 'b', '2'), ('s', 'a', '3')",
                    "INSERT INTO labels (body, tenant, code)
                          VALUES ('p', 't', 'a'), ('q', 't', 'b'), ('r', 's', 'a')",
                ] {
                    peers[0].run(sql).await;
                }
                settle(&mut peers, &mut hub).await;
                later();
                let from = hub.len();
                for sql in moves {
                    peers[0].run(sql).await;
                }
                peers[0].push(&mut hub).await;
                if apart {
                    for part in ["tenants", "shelves", "labels"] {
                        let part: Vec<Change> = hub[from..]
                            .iter()
                            .filter(|c| c.collection == part)
                            .cloned()
                            .collect();
                        peers[1].apply(&part).await;
                        unchanged_unseen(&mut peers[1], &tables, &at).await;
                    }
                    peers[1].cursor = hub.len();
                }
                let applied = peers[1].pull(&hub).await;
                assert_eq!(applied.waiting, 0, "{at}: {applied:?}");
                unchanged_unseen(&mut peers[1], &tables, &at).await;
                settle(&mut peers, &mut hub).await;
                same_everywhere(&mut peers, rows).await;
                assert_eq!(peers[0].apply(&[]).await.waiting, 0, "{at}");
            }
        }
    }
}

/// A label another device puts on a code as it is renamed: the shelf waits there with the code,
/// whatever the action, and the label waits where the code is gone. A code given back, or another
/// put on the label, lets both go.
#[tokio::test]
async fn a_rename_waits_for_a_label_that_wants_the_code_whatever_the_action() {
    for action in ["CASCADE", "SET NULL", "SET DEFAULT"] {
        for twice in [false, true] {
            let (mut peers, mut hub) = library(&format!("ON UPDATE {action}")).await;
            peers[0]
                .run("UPDATE shelves SET code = 'z' WHERE id = 1")
                .await;
            peers[1]
                .run("INSERT INTO labels VALUES (9, 'mine', 'x')")
                .await;
            peers[0].push(&mut hub).await;
            let mut applied = peers[1].pull(&hub).await;
            if twice {
                applied = peers[1].apply(&hub).await;
            }
            let at = format!("{action}, {twice}: {applied:?}");
            assert_eq!(peers[1].lines(LABELS).await[0], "mine x", "{at}");
            assert!(
                applied
                    .held
                    .iter()
                    .any(|h| h.collection == "shelves"
                        && h.reason == Some(HeldReason::StillReferenced)),
                "{at}"
            );
            // An edit made after the apply is sent alone.
            later();
            peers[1].push(&mut hub).await;
            peers[1]
                .run("UPDATE labels SET body = 'mine!' WHERE body = 'mine'")
                .await;
            let sent = peers[1].push(&mut hub).await;
            assert_eq!(sent.len(), 1, "{sent:#?}");
            unchanged_unseen(&mut peers[1], BOTH, &at).await;
            settle(&mut peers, &mut hub).await;
            assert_eq!(peers[0].apply(&[]).await.waiting, 1, "{at}");
            later();
            peers[1]
                .run("UPDATE labels SET code = 'y' WHERE body = 'mine!'")
                .await;
            settle(&mut peers, &mut hub).await;
            for peer in &mut peers {
                assert_eq!(peer.apply(&[]).await.waiting, 0, "{action}");
            }
            let shown = same_everywhere(&mut peers, LABELS).await;
            assert_eq!(shown[0], "mine! y", "{action}");
            same_everywhere(&mut peers, SHELVES).await;
        }
    }
}

/// A label's edit that cannot be sent yet, of the code it names, is kept as the shelf at that code
/// moves on, and is sent once it can be.
#[tokio::test]
async fn an_edit_held_back_of_a_label_keeps_its_shelf_waiting() {
    let (mut peers, mut hub) = library("ON UPDATE CASCADE").await;
    peers[1].replica = peers[1].replica.clone().with_max_envelope(Some(400));
    peers[1]
        .run(&format!(
            "UPDATE labels SET code = 'y', body = '{}' WHERE body = 'p'",
            "p".repeat(500)
        ))
        .await;
    later();
    move_codes(&mut peers[0]).await;
    peers[0].push(&mut hub).await;
    let applied = peers[1].pull(&hub).await;
    assert_eq!(applied.too_large.len(), 1, "{applied:?}");
    let codes = "SELECT substr(body, 1, 2) || ' ' || code FROM labels ORDER BY 1";
    assert_eq!(peers[1].lines(codes).await[0], "pp y", "{applied:?}");
    assert!(
        applied.held.iter().any(|h| h.collection == "shelves"),
        "{applied:?}"
    );
    later();
    peers[1]
        .run("UPDATE labels SET body = 'pp' WHERE body LIKE 'pp%'")
        .await;
    let sent = peers[1].push(&mut hub).await;
    let sent: Vec<(&str, &Value)> = sent.iter().map(|c| (c.field.as_str(), &c.value)).collect();
    assert_eq!(
        sent,
        [
            ("body", &Value::Text("pp".into())),
            ("code", &Value::Text("y".into()))
        ]
    );
    unchanged_unseen(&mut peers[1], BOTH, "sent").await;
    later();
    peers[1]
        .run("UPDATE labels SET code = NULL WHERE body = 'pp'")
        .await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, LABELS).await,
        ["pp none", "q x"]
    );
    assert_eq!(
        same_everywhere(&mut peers, SHELVES).await,
        ["one z", "two x"]
    );
}

/// Random moves of codes that keys, rows of the same table and columns of no type follow, on three
/// devices that exchange them in random pieces. No apply changes a row unseen, each ends, and
/// once nothing names a code any more nothing waits and all show the same.
#[tokio::test]
async fn random_moves_of_codes_that_keys_and_the_same_table_follow_come_to_agree() {
    let schema = [
        "CREATE TABLE people (id INTEGER PRIMARY KEY, body TEXT, code TEXT UNIQUE,
                              boss REFERENCES people(code) ON UPDATE CASCADE)",
        "CREATE TABLE rooms (code TEXT NOT NULL REFERENCES people(code) ON UPDATE CASCADE,
                             door INTEGER NOT NULL, body TEXT, PRIMARY KEY (code, door)) WITHOUT ROWID",
        "CREATE TABLE desks (id INTEGER PRIMARY KEY, body TEXT, code TEXT, door INTEGER,
                 FOREIGN KEY (code, door) REFERENCES rooms (code, door) ON UPDATE CASCADE)",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("desks", "desks", "id")
                .field("body")
                .field("code")
                .field("door"),
            Collection::minted("people", "people", "id")
                .field("body")
                .field("boss")
                .field("code"),
            Collection::natural("rooms", "rooms", &["code", "door"])
                .field("code")
                .field("door")
                .field("body"),
        ])
        .unwrap()
    };
    let tables = [("people", "body"), ("rooms", "body"), ("desks", "body")];
    let codes = ["a", "b", "c", "d", "e"];
    let (mut held, mut most) = (0, 0);
    let seeds = std::env::var("FOLLOWED_SEEDS").map_or(3, |n| n.parse().unwrap());
    let first = std::env::var("FOLLOWED_FIRST").map_or(3, |n| n.parse().unwrap());
    for seed in first..first + seeds {
        let mut state = (seed + 1u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        let mut next = |n: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 11) % n
        };
        let mut hub = Vec::new();
        let world = World::new(seed);
        let mut peers = Vec::new();
        let mut watches = Vec::new();
        for n in 0..3 {
            let mut peer = Peer::in_world(&world, n, &schema, registry()).await;
            watches.push(Statements::watch(&mut peer.conn).await);
            peers.push(peer);
        }
        for sql in [
            "INSERT INTO people VALUES (1, '1', 'a', NULL), (2, '2', 'b', 'a'), (3, '3', 'c', 'c')",
            "INSERT INTO rooms VALUES ('a', 1, 'i'), ('b', 1, 'ii'), ('b', 2, 'iii')",
            "INSERT INTO desks VALUES (1, '', 'a', 1), (2, '', 'b', 2)",
        ] {
            peers[0].run(sql).await;
        }
        settle(&mut peers, &mut hub).await;
        for step in 0..14 {
            let at = format!("seed {seed}, step {step}");
            let i = next(3) as usize;
            for _ in 0..=next(2) {
                let (code, id, door) = (codes[next(5) as usize], next(3) + 1, next(2) + 1);
                let was = codes[next(5) as usize];
                let sql = match next(7) {
                    0..3 => format!("UPDATE people SET code = '{code}' WHERE id = {id}"),
                    3 => format!("UPDATE people SET boss = '{code}' WHERE id = {id}"),
                    4 => format!("UPDATE rooms SET code = '{code}' WHERE code = '{was}'"),
                    5 => format!("INSERT INTO rooms VALUES ('{code}', {door}, '{step}')"),
                    _ => format!("UPDATE desks SET code = '{code}', door = {door} WHERE id = {id}"),
                };
                eprintln!("{at}: {i} runs {sql}");
                support::writes::attempt(&mut peers[i].conn, &sql).await;
            }
            world.later(5);
            if next(3) == 0 {
                peers[i].push(&mut hub).await;
            }
            let j = next(3) as usize;
            eprintln!("{at}: {j} pulls");
            watches[j].reset();
            let applied = if next(3) == 0 && peers[j].cursor < hub.len() {
                let some =
                    peers[j].cursor + 1 + next((hub.len() - peers[j].cursor) as u64) as usize;
                let part = hub[..some].to_vec();
                peers[j].pull(&part).await
            } else {
                peers[j].pull(&hub).await
            };
            most = most.max(watches[j].count());
            held += applied.waiting;
            peers[j].push(&mut hub).await;
            unchanged_unseen(&mut peers[j], &tables, &at).await;
        }
        settle(&mut peers, &mut hub).await;
        for peer in &mut peers {
            unchanged_unseen(peer, &tables, &format!("seed {seed}, settled")).await;
        }
        eprintln!("seed {seed}: {held} rows waited so far");
        world.later(5);
        for sql in [
            "UPDATE people SET boss = NULL",
            "UPDATE desks SET code = NULL, door = NULL",
            "DELETE FROM rooms",
        ] {
            for peer in &mut peers {
                peer.run(sql).await;
            }
        }
        settle(&mut peers, &mut hub).await;
        // Codes two devices gave two people at once still clash: a code of its own ends that.
        world.later(5);
        peers[0].run("UPDATE people SET code = 'p' || body").await;
        settle(&mut peers, &mut hub).await;
        for peer in &mut peers {
            let applied = peer.apply(&[]).await;
            assert_eq!(applied.waiting, 0, "seed {seed}: {applied:?}");
        }
        same_everywhere(&mut peers, STAFF).await;
        same_everywhere(
            &mut peers,
            "SELECT code || door || body FROM rooms ORDER BY 1",
        )
        .await;
    }
    eprintln!("{held} rows waited; at most {most} statements in an apply");
    assert!(held > 0 && most < 50_000, "{held}, {most}");
}

/// [`shelves_and_labels`], with a shelf's code and name changing together.
fn shelves_whole() -> Registry {
    let mut collections = shelves_and_labels().collections().to_vec();
    collections[0] = collections[0].clone().together(&["code", "name"]);
    Registry::new(collections).unwrap()
}

fn sent_fields(sent: &[Change]) -> Vec<(&str, &str)> {
    sent.iter()
        .map(|c| match &c.value {
            Value::Text(v) => (c.field.as_str(), v.as_str()),
            v => panic!("{v:?} was sent for {}", c.field),
        })
        .collect()
}

/// A shelf's code and name change together. The code's rename waits here, for a label that wants
/// the old code, for labels whose own changes come later, or for another shelf that has the new
/// one: an edit of the name meanwhile sends the code that was received, not the one still shown.
/// An edit of the code itself is the user's, and wins.
#[tokio::test]
async fn an_edit_beside_a_code_whose_rename_waits_does_not_undo_the_rename() {
    for waits_for in ["a shelf here", "a label here", "the labels' changes"] {
        for (edit, code) in [
            ("name = 'one!'", "z"),
            ("name = 'one!', code = 'w'", "w"),
            ("code = 'w'", "w"),
        ] {
            for twice in [false, true] {
                let at = format!("{waits_for}, {edit}, twice {twice}");
                let schema = labels_with("ON UPDATE CASCADE");
                let schema = [schema[0].as_str(), schema[1].as_str()];
                let mut hub = Vec::new();
                let mut peers = make(2, &schema, shelves_whole).await;
                peers[0]
                    .run("INSERT INTO shelves VALUES (1, 'x', 'one'), (2, 'y', 'two')")
                    .await;
                if waits_for == "the labels' changes" {
                    peers[0]
                        .run("INSERT INTO labels VALUES (1, 'p', 'x')")
                        .await;
                }
                settle(&mut peers, &mut hub).await;
                later();
                let from = hub.len();
                peers[0]
                    .run("UPDATE shelves SET code = 'z' WHERE name = 'one'")
                    .await;
                peers[0].push(&mut hub).await;
                match waits_for {
                    "a label here" => {
                        peers[1]
                            .run("INSERT INTO labels VALUES (9, 'mine', 'x')")
                            .await;
                    }
                    "a shelf here" => {
                        peers[1]
                            .run("INSERT INTO shelves VALUES (9, 'z', 'mine')")
                            .await;
                    }
                    _ => {}
                }
                let (shelves, labels): (Vec<Change>, Vec<Change>) = hub[from..]
                    .iter()
                    .cloned()
                    .partition(|c| c.collection == "shelves");
                for _ in 0..=usize::from(twice) {
                    let applied = peers[1].apply(&shelves).await;
                    assert_eq!(applied.waiting, 1, "{at}: {applied:?}");
                }
                peers[1].push(&mut hub).await;
                let shown = "SELECT code FROM shelves WHERE name = 'one'";
                assert_eq!(peers[1].lines(shown).await, ["x"], "{at}");
                unchanged_unseen(&mut peers[1], BOTH, &at).await;
                later();
                peers[1]
                    .run(&format!("UPDATE shelves SET {edit} WHERE name = 'one'"))
                    .await;
                let mut sent = peers[1].push(&mut hub).await;
                // A label here follows the user's own edit of the code.
                sent.retain(|c| c.collection == "shelves");
                let name = if edit.contains("name") { "one!" } else { "one" };
                assert_eq!(sent_fields(&sent), [("code", code), ("name", name)], "{at}");
                // A second edit, after the first was collected, tells them apart as well.
                later();
                peers[1]
                    .run(&format!(
                        "UPDATE shelves SET name = 'one?' WHERE name = '{name}'"
                    ))
                    .await;
                let sent = peers[1].push(&mut hub).await;
                assert_eq!(
                    sent_fields(&sent),
                    [("code", code), ("name", "one?")],
                    "{at}"
                );
                peers[1].apply(&labels).await;
                settle(&mut peers, &mut hub).await;
                later();
                match waits_for {
                    "a label here" => {
                        peers[1]
                            .run("UPDATE labels SET code = 'y' WHERE body = 'mine'")
                            .await;
                    }
                    "a shelf here" => {
                        peers[1]
                            .run("UPDATE shelves SET code = 'v' WHERE name = 'mine'")
                            .await;
                    }
                    _ => {}
                }
                settle(&mut peers, &mut hub).await;
                for peer in &mut peers {
                    assert_eq!(peer.apply(&[]).await.waiting, 0, "{at}");
                }
                let shown = same_everywhere(&mut peers, SHELVES).await;
                assert!(shown.contains(&format!("one? {code}")), "{at}: {shown:?}");
                same_everywhere(&mut peers, LABELS).await;
                unchanged_unseen(&mut peers[1], BOTH, &at).await;
                // Once it has gone in, the next edit sends what the row shows.
                later();
                peers[1]
                    .run("UPDATE shelves SET name = 'one' WHERE name = 'one?'")
                    .await;
                let sent = peers[1].push(&mut hub).await;
                assert_eq!(
                    sent_fields(&sent),
                    [("code", code), ("name", "one")],
                    "{at}"
                );
            }
        }
    }
}

/// A row given up by a merge, or whose record was deleted elsewhere, that a table the registry
/// does not name keeps from going: an edit of a field sends what the record holds of the fields
/// that change with it, not what the row left behind does.
#[tokio::test]
async fn an_edit_of_a_row_that_waits_to_go_sends_what_was_received_beside_it() {
    let schema = [
        "CREATE TABLE shelves (id INTEGER PRIMARY KEY, code TEXT, name TEXT)",
        "CREATE TABLE jots (body TEXT, shelf INTEGER REFERENCES shelves(id))",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("shelves", "shelves", "id")
                .field("code")
                .field("name")
                .together(&["code", "name"]),
        ])
        .unwrap()
    };
    for merged in [true, false] {
        let mut hub = Vec::new();
        let mut peers = make(2, &schema, registry).await;
        peers[1]
            .run("INSERT INTO shelves VALUES (1, 'x', 'one'), (2, 'y', 'two')")
            .await;
        settle(&mut peers, &mut hub).await;
        peers[1].run("INSERT INTO jots VALUES ('mine', 2)").await;
        later();
        if merged {
            peers[1]
                .run("UPDATE shelves SET code = 'z' WHERE id = 1")
                .await;
            peers[1].push(&mut hub).await;
            peers[1].declare("shelves", 1, 2).await.unwrap();
        } else {
            for sql in [
                "UPDATE shelves SET code = 'z' WHERE name = 'two'",
                "DELETE FROM shelves WHERE name = 'two'",
            ] {
                peers[0].run(sql).await;
                peers[0].push(&mut hub).await;
            }
        }
        let applied = peers[1].pull(&hub).await;
        assert_eq!(applied.waiting, 1, "{merged}: {applied:?}");
        peers[1].push(&mut hub).await;
        later();
        peers[1]
            .run("UPDATE shelves SET name = 'two!' WHERE id = 2")
            .await;
        let sent = peers[1].push(&mut hub).await;
        // To each member of what was merged.
        let mut sent = sent_fields(&sent);
        sent.dedup();
        assert_eq!(sent, [("code", "z"), ("name", "two!")], "merged {merged}");
    }
}

/// The apply that holds a rename, then the collect of an edit beside it, each stopped at each of
/// its statements and the connection closed: made again, what is sent is what would have been.
#[tokio::test]
async fn an_edit_beside_a_waiting_rename_stopped_at_any_statement_does_not_undo_it() {
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("followed-beside-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let open = async |path: &std::path::Path| {
        let mut conn = SqliteConnection::connect(&format!("sqlite://{}", path.display()))
            .await
            .unwrap();
        sqlx::query("PRAGMA foreign_keys = ON")
            .execute(&mut conn)
            .await
            .unwrap();
        conn
    };
    let run = async |conn: &mut SqliteConnection, sql: &str| {
        sqlx::query(AssertSqlSafe(sql.to_string()))
            .execute(conn)
            .await
            .unwrap();
    };
    let schema = labels_with("ON UPDATE CASCADE");
    let mut hub = Vec::new();
    let mut peers = make(1, &[schema[0].as_str(), schema[1].as_str()], shelves_whole).await;
    peers[0]
        .run("INSERT INTO shelves VALUES (1, 'x', 'one')")
        .await;
    peers[0].push(&mut hub).await;
    later();
    let from = hub.len();
    peers[0].run("UPDATE shelves SET code = 'z'").await;
    peers[0].push(&mut hub).await;
    let replica = fongo_sync_sqlite::Replica::new(shelves_whole());
    let origin = dir.join("origin.db");
    std::fs::File::create(&origin).unwrap();
    let mut conn = open(&origin).await;
    for sql in &schema {
        run(&mut conn, sql).await;
    }
    replica.install(&mut conn).await.unwrap();
    replica.apply(&mut conn, &hub[..from]).await.unwrap();
    run(&mut conn, "INSERT INTO labels VALUES (9, 'mine', 'x')").await;
    replica.collect(&mut conn).await.unwrap();
    let outbox = replica.outbox(&mut conn, u32::MAX).await.unwrap();
    replica
        .acknowledge(&mut conn, outbox.through, &outbox.changes)
        .await
        .unwrap();
    conn.close().await.unwrap();
    later();
    for collecting in [false, true] {
        for n in 1.. {
            let path = dir.join("run.db");
            std::fs::copy(&origin, &path).unwrap();
            let mut conn = open(&path).await;
            if collecting {
                replica.apply(&mut conn, &hub[from..]).await.unwrap();
                run(&mut conn, "UPDATE shelves SET name = 'one!'").await;
            }
            let watch = Statements::watch(&mut conn).await;
            watch.stop_at(n);
            let stopped = if collecting {
                replica.collect(&mut conn).await.is_err()
            } else {
                replica.apply(&mut conn, &hub[from..]).await.is_err()
            };
            watch.stop_at(0);
            let count = watch.count();
            conn.close_hard().await.unwrap();
            let mut conn = open(&path).await;
            if !collecting {
                let applied = replica.apply(&mut conn, &hub[from..]).await.unwrap();
                assert_eq!(applied.waiting, 1, "stopped at {n}: {applied:?}");
                run(&mut conn, "UPDATE shelves SET name = 'one!'").await;
            }
            replica.collect(&mut conn).await.unwrap();
            let sent = replica.outbox(&mut conn, u32::MAX).await.unwrap().changes;
            assert_eq!(
                sent_fields(&sent),
                [("code", "z"), ("name", "one!")],
                "collecting {collecting}, stopped at {n}"
            );
            conn.close().await.unwrap();
            if !stopped && n > count {
                assert!(n > 10, "{n}");
                break;
            }
        }
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// A note known by its shelf's code, with a column that is not synced. Elsewhere the codes move,
/// the note is put back on the code it had and another is made at the one its shelf took: the
/// rename that would carry the note's row there, to stand for the new note, waits, or what is not
/// synced would be the new note's. A table with no such column has nothing to lose.
#[tokio::test]
async fn a_column_not_synced_stays_with_its_row_where_a_new_record_takes_the_key() {
    let registry = || {
        Registry::new(vec![
            Collection::minted("shelves", "shelves", "id")
                .field("code")
                .field("name"),
            Collection::natural("notes", "notes", &["code"])
                .field("code")
                .field("body"),
        ])
        .unwrap()
    };
    let notes = "SELECT code || ' ' || body FROM notes ORDER BY code";
    for pinned in [false, true] {
        for twice in [false, true] {
            let at = format!("pinned {pinned}, twice {twice}");
            let table = format!(
                "CREATE TABLE notes (code TEXT NOT NULL PRIMARY KEY REFERENCES shelves(code)
                                         ON UPDATE CASCADE, body TEXT{})",
                if pinned {
                    ", pinned INTEGER DEFAULT 0"
                } else {
                    ""
                }
            );
            let schema = [
                "CREATE TABLE shelves (id INTEGER PRIMARY KEY, code TEXT UNIQUE, name TEXT)",
                table.as_str(),
            ];
            let mut hub = Vec::new();
            let mut peers = make(2, &schema, registry).await;
            peers[0]
                .run("INSERT INTO shelves VALUES (1, 'x', 'one'), (2, 'y', 'two')")
                .await;
            peers[0]
                .run("INSERT INTO notes (code, body) VALUES ('x', 'p')")
                .await;
            settle(&mut peers, &mut hub).await;
            if pinned {
                // They take a write to any column for one to be sent.
                unwitnessed(&mut peers[1]).await;
                peers[1].run("UPDATE notes SET pinned = 1").await;
            }
            later();
            let from = hub.len();
            move_codes(&mut peers[0]).await;
            peers[0].push(&mut hub).await;
            later();
            peers[0]
                .run("UPDATE notes SET code = 'x' WHERE code = 'z'")
                .await;
            peers[0]
                .run("INSERT INTO notes (code, body) VALUES ('z', 'new')")
                .await;
            peers[0].push(&mut hub).await;
            let mut applied = peers[1].pull(&hub).await;
            if twice {
                applied = peers[1].apply(&hub[from..]).await;
            }
            if pinned {
                let kept = "SELECT code || ' ' || body FROM notes WHERE pinned = 1";
                assert_eq!(peers[1].lines(kept).await, ["x p"], "{at}: {applied:?}");
                assert!(
                    applied.held.iter().any(|h| h.collection == "shelves"
                        && h.reason == Some(HeldReason::StillReferenced)),
                    "{at}: {applied:?}"
                );
                unchanged_unseen(
                    &mut peers[1],
                    &[("shelves", "name"), ("notes", "body")],
                    &at,
                )
                .await;
                // Put on a code that nothing moves, the note lets the rest go in, and keeps it.
                later();
                peers[1]
                    .run("INSERT INTO shelves VALUES (9, 'w', 'three')")
                    .await;
                peers[1]
                    .run("UPDATE notes SET code = 'w' WHERE code = 'x'")
                    .await;
                settle(&mut peers, &mut hub).await;
                assert_eq!(peers[1].lines(kept).await, ["w p"], "{at}");
            }
            for peer in &mut peers {
                assert_eq!(peer.apply(&[]).await.waiting, 0, "{at}");
            }
            let first = if pinned { "w p" } else { "x p" };
            assert_eq!(
                same_everywhere(&mut peers, notes).await,
                [first, "z new"],
                "{at}"
            );
            assert_eq!(peers[0].lines(SHELVES).await, peers[1].lines(SHELVES).await);
        }
    }
}

/// Two shelves exchange what the codes that rows of an unsynced table follow are computed from.
/// Written through a NULL, the exchange would leave those rows naming nothing, which nothing would
/// put right: the shelves wait, as those do whose own column is followed.
#[tokio::test]
async fn an_unsynced_row_that_follows_a_computed_value_is_never_left_without_it() {
    for kept in ["STORED", "VIRTUAL"] {
        let shelves = format!(
            "CREATE TABLE shelves (id INTEGER PRIMARY KEY, base TEXT UNIQUE, name TEXT,
                  code TEXT GENERATED ALWAYS AS (upper(base)) {kept} UNIQUE)"
        );
        let schema = [
            shelves.as_str(),
            "CREATE TABLE jots (body TEXT, code TEXT REFERENCES shelves(code) ON UPDATE CASCADE)",
        ];
        let registry = || {
            Registry::new(vec![
                Collection::minted("shelves", "shelves", "id")
                    .field("base")
                    .field("name"),
            ])
            .unwrap()
        };
        let mut hub = Vec::new();
        let mut peers = make(2, &schema, registry).await;
        unwitnessed(&mut peers[1]).await;
        peers[0]
            .run("INSERT INTO shelves (id, base, name) VALUES (1, 'x', 'one'), (2, 'y', 'two')")
            .await;
        settle(&mut peers, &mut hub).await;
        peers[1]
            .run("INSERT INTO jots VALUES ('p', 'X'), ('q', 'Y')")
            .await;
        later();
        for (id, base) in [(1, "t"), (2, "x"), (1, "y")] {
            peers[0]
                .run(&format!(
                    "UPDATE shelves SET base = '{base}' WHERE id = {id}"
                ))
                .await;
        }
        settle(&mut peers, &mut hub).await;
        let applied = peers[1].apply(&[]).await;
        let jots = "SELECT body || ' ' || coalesce(code, 'none') FROM jots ORDER BY 1";
        assert_eq!(
            peers[1].lines(jots).await,
            ["p X", "q Y"],
            "{kept}: {applied:?}"
        );
        assert_eq!(applied.held.len(), 2, "{kept}: {applied:?}");
        // A code neither has lets both go in, and each jot goes with its shelf.
        later();
        peers[0]
            .run("UPDATE shelves SET base = 'z' WHERE id = 1")
            .await;
        settle(&mut peers, &mut hub).await;
        let applied = peers[1].apply(&[]).await;
        assert_eq!(applied.waiting, 0, "{kept}: {applied:?}");
        assert_eq!(peers[1].lines(jots).await, ["p Z", "q X"], "{kept}");
        same_everywhere(&mut peers, SHELVES).await;
    }
}

/// What an earlier build kept of a row a trigger made, though it recorded the row, goes with the
/// row also where a first try of the writes had it go and is undone: a row made later at its key
/// would be taken for it.
#[tokio::test]
async fn what_was_kept_of_a_row_goes_with_it_where_a_try_that_removed_it_is_undone() {
    let registry = || {
        let plain = |name: &str| Collection::minted(name, name, "id").field("name");
        Registry::new(vec![
            Collection::minted("shelves", "shelves", "id")
                .field("code")
                .field("name"),
            Collection::minted("labels", "labels", "id")
                .field("body")
                .field("code"),
            plain("snacks"),
            plain("tins"),
        ])
        .unwrap()
    };
    let [shelves, labels] = labels_with("ON UPDATE CASCADE");
    let schema = [
        shelves.as_str(),
        labels.as_str(),
        "CREATE TABLE snacks (id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE TABLE tins (id INTEGER PRIMARY KEY, name TEXT)",
    ];
    let mut hub = Vec::new();
    let mut peers = make(2, &schema, registry).await;
    peers[0]
        .run(
            "INSERT INTO shelves VALUES (1, 'x', 'one'), (2, 'y', 'two');
             INSERT INTO labels VALUES (1, 'p', 'x');
             INSERT INTO snacks VALUES (1, 'nuts'); INSERT INTO tins VALUES (1, 'beans')",
        )
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[1]
        .run(
            "CREATE TRIGGER empties AFTER UPDATE OF code ON shelves WHEN NEW.code = 'z' BEGIN
             DELETE FROM tins; END;
             CREATE TRIGGER refuses BEFORE UPDATE OF code ON shelves WHEN NEW.code = 'x' BEGIN
             SELECT RAISE(ABORT, 'no'); END;
             INSERT INTO fongo_found (collection, key, batch, gid, seq, image)
             SELECT collection, key, -2, NULL, 0, image FROM fongo_ids WHERE collection = 'tins'",
        )
        .await;
    move_codes(&mut peers[0]).await;
    peers[0].run("DELETE FROM snacks; DELETE FROM tins").await;
    let mut sent = peers[0].push(&mut hub).await;
    sent.retain(|c| c.collection != "labels");
    let peer = &mut peers[1];
    let statements = Statements::watch(&mut peer.conn).await;
    let applied = peer.replica.apply(&mut peer.conn, &sent).await.unwrap();
    assert!(statements.started("ROLLBACK TO fongo_followed") > 0);
    let held: Vec<_> = applied.held.iter().map(|h| h.reason).collect();
    assert!(
        held.contains(&Some(HeldReason::StillReferenced)),
        "{held:?}"
    );
    assert_eq!(peer.int("SELECT count(*) FROM tins").await, 0);
    assert_eq!(peer.int("SELECT count(*) FROM fongo_found").await, 0);
}
