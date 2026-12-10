//! Rows that cannot be sent as the application wrote them: text that is not UTF-8, and a key of
//! a collection keyed by its fields that the key recorded does not find. Each is held, alone,
//! until the application rewrites it or removes it: nothing is sent altered, and every other
//! row is sent and received meanwhile.

mod support;

use fongo_sync_sqlite::core::{Change, Value};
use fongo_sync_sqlite::{Collected, Collection, Error, Refusal, Registry, Replica, Resume, Unsent};
use sqlx::SqliteConnection;
use support::Counted;
use support::peer::{Peer, later, same_everywhere, settle};
use support::world::World;

const SCHEMA: &[&str] = &[
    "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
    "CREATE TABLE tags (tag NOT NULL PRIMARY KEY, n, note TEXT)",
    "CREATE TABLE pins (id INTEGER PRIMARY KEY, note_id INTEGER REFERENCES notes(id), label TEXT)",
];

const NOTES: &str = "SELECT body FROM notes ORDER BY 1";
const TAGS: &str =
    "SELECT typeof(tag) || ' ' || tag || ' ' || n || ' ' || note FROM tags ORDER BY 1";

/// A real the key recorded finds only where SQLite's JSON keeps every digit of a real, and one
/// no key can carry to another device.
const THIRD: &str = "1.0 / 3";
const ENDLESS: &str = "9e999";

fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("notes", "notes", "id").field("body"),
        Collection::natural("tags", "tags", &["tag"])
            .field("tag")
            .field("n")
            .field("note"),
        Collection::minted("pins", "pins", "id")
            .reference("note_id", "notes")
            .field("label"),
    ])
    .unwrap()
}

/// The ways a device's writes are collected.
#[derive(Clone, Copy, Debug)]
enum How {
    Collect,
    Steps,
    Apply,
}

const HOWS: [How; 3] = [How::Collect, How::Steps, How::Apply];

struct Devices {
    replica: Replica,
    conns: Vec<SqliteConnection>,
    hub: Vec<Change>,
    cursors: Vec<usize>,
    how: How,
}

impl Devices {
    /// Two devices; the first holds what `before` writes when it is installed, in steps or whole.
    async fn new(seed: u64, how: How, before: &[&str], steps: bool) -> Devices {
        let world = World::new(seed);
        let replica = Replica::new(registry());
        let mut conns = Vec::new();
        for i in 0..2 {
            let mut conn = world.connect(i).await;
            for sql in SCHEMA.iter().chain(before.iter().filter(|_| i == 0)) {
                sqlx::query(sql).execute(&mut conn).await.unwrap();
            }
            if steps {
                while replica.install_step(&mut conn, 1).await.unwrap().more {}
            } else {
                replica.install(&mut conn).await.unwrap();
            }
            conns.push(conn);
        }
        Devices {
            replica,
            conns,
            hub: Vec::new(),
            cursors: vec![0, 0],
            how,
        }
    }

    async fn run(&mut self, i: usize, sql: &str) {
        for statement in sql.split(';').filter(|s| !s.trim().is_empty()) {
            sqlx::query(statement)
                .execute(&mut self.conns[i])
                .await
                .unwrap();
        }
    }

    /// Collects what device `i` wrote and sends it; the texts sent, in order.
    async fn send(&mut self, i: usize) -> Vec<String> {
        let conn = &mut self.conns[i];
        match self.how {
            How::Collect => {
                self.replica.collect(conn).await.unwrap();
            }
            How::Steps => {
                let mut steps = 0;
                while self
                    .replica
                    .collect_step(conn, 1)
                    .await
                    .counted()
                    .unwrap()
                    .more
                {
                    steps += 1;
                    assert!(steps < 1000, "the steps do not end");
                }
            }
            How::Apply => {
                self.replica.apply(conn, &[]).await.unwrap();
            }
        }
        let outbox = self.replica.outbox(conn, u32::MAX).await.unwrap();
        self.replica
            .acknowledge(conn, outbox.through)
            .await
            .unwrap();
        let mut texts = Vec::new();
        for change in &outbox.changes {
            if let Value::Text(text) = &change.value {
                assert!(!text.contains('\u{fffd}'), "sent altered: {change:?}");
                texts.push(text.clone());
            }
        }
        texts.sort();
        self.hub.extend(outbox.changes);
        texts
    }

    async fn receive(&mut self, i: usize) {
        self.replica
            .apply(&mut self.conns[i], &self.hub[self.cursors[i]..])
            .await
            .unwrap();
        self.cursors[i] = self.hub.len();
    }

    async fn settle(&mut self) {
        for _ in 0..4 {
            for i in 0..2 {
                self.send(i).await;
                self.receive(0).await;
                self.receive(1).await;
            }
        }
    }

    async fn lines(&mut self, i: usize, sql: &str) -> Vec<String> {
        sqlx::query_scalar(sql)
            .fetch_all(&mut self.conns[i])
            .await
            .unwrap()
    }

    async fn ints(&mut self, i: usize, sql: &str) -> Vec<i64> {
        sqlx::query_scalar(sql)
            .fetch_all(&mut self.conns[i])
            .await
            .unwrap()
    }

    async fn int(&mut self, i: usize, sql: &str) -> i64 {
        sqlx::query_scalar(sql)
            .fetch_one(&mut self.conns[i])
            .await
            .unwrap()
    }

    /// Whether a row whose key is `real` can be sent as written: the key the linked SQLite
    /// records for it finds the row, and reads as the same real anywhere. Otherwise it is held.
    async fn carried(&mut self, real: &str) -> bool {
        let sql = format!(
            "SELECT COALESCE(json_extract(json_array({real}), '$[0]') = {real}, 0)
                AND abs({real}) < 9e999"
        );
        self.int(0, &sql).await == 1
    }

    /// The key the linked SQLite records for a row whose key is `real`.
    async fn recorded(&mut self, real: &str) -> String {
        let sql = format!("SELECT json_array({real})");
        self.lines(0, &sql).await.remove(0)
    }

    async fn marks(&mut self, i: usize) -> i64 {
        self.int(i, "SELECT count(*) FROM fongo_dirty").await
    }

    /// Both devices show `rows`, and the first holds nothing still to send.
    async fn ends(&mut self, sql: &str, rows: &[&str], case: &str) {
        self.settle().await;
        for i in 0..2 {
            assert_eq!(self.lines(i, sql).await, rows, "device {i}, {case}");
        }
        assert_eq!(self.marks(0).await, 0, "{case}");
    }
}

#[tokio::test]
async fn text_that_is_not_utf8_holds_its_row_and_no_other() {
    for how in HOWS {
        let case = format!("{how:?}");
        let mut d = Devices::new(81, how, &[], false).await;
        d.run(
            0,
            "INSERT INTO notes (id, body) VALUES (1, CAST(x'ff41' AS TEXT)), (2, 'two')",
        )
        .await;
        assert_eq!(d.send(0).await, ["two"], "{case}");
        assert!(d.send(0).await.is_empty(), "{case}");
        d.run(1, "INSERT INTO notes (body) VALUES ('three')").await;
        d.send(1).await;
        for i in 0..2 {
            d.receive(i).await;
        }
        let hex = "SELECT hex(body) FROM notes ORDER BY id";
        assert_eq!(d.lines(0, hex).await[0], "FF41", "{case}");
        assert_eq!(d.int(0, "SELECT count(*) FROM notes").await, 3, "{case}");
        assert_eq!(d.lines(1, NOTES).await, ["three", "two"], "{case}");
        d.run(0, "UPDATE notes SET body = 'one' WHERE id = 1").await;
        d.ends(NOTES, &["one", "three", "two"], &case).await;
    }
}

#[tokio::test]
async fn a_key_that_is_not_utf8_holds_its_row_and_no_other() {
    let cases: [(&str, &str, &[&str]); 3] = [
        (
            "INSERT INTO tags VALUES (CAST(x'ff41' AS TEXT), 1, 'x')",
            "DELETE FROM tags WHERE n = 1",
            &["text b 2 y", "text c 3 z"],
        ),
        (
            "INSERT INTO tags VALUES (CAST(x'ff41' AS TEXT), 1, 'x')",
            "UPDATE tags SET tag = 'a' WHERE n = 1",
            &["text a 1 x", "text b 2 y", "text c 3 z"],
        ),
        (
            "UPDATE tags SET tag = CAST(x'ff41' AS TEXT), n = 1 WHERE tag = 'b'",
            "UPDATE tags SET tag = 'a' WHERE n = 1",
            &["text a 1 y", "text c 3 z"],
        ),
    ];
    for how in HOWS {
        for (write, mend, end) in cases {
            let case = format!("{how:?}: {write}; {mend}");
            let mut d = Devices::new(82, how, &[], false).await;
            d.run(0, "INSERT INTO tags VALUES ('b', 2, 'y')").await;
            assert_eq!(d.send(0).await, ["b", "y"], "{case}");
            d.run(0, write).await;
            for _ in 0..2 {
                d.send(0).await;
            }
            d.run(1, "INSERT INTO tags VALUES ('c', 3, 'z')").await;
            d.send(1).await;
            for i in 0..2 {
                d.receive(i).await;
            }
            let held = "SELECT count(*) FROM tags WHERE hex(tag) = 'FF41' AND n = 1";
            assert_eq!(d.int(0, held).await, 1, "{case}");
            let received = "SELECT count(*) FROM tags WHERE tag = 'c'";
            assert_eq!(d.int(0, received).await, 1, "{case}");
            assert!(
                d.lines(1, TAGS).await.iter().all(|l| !l.contains(" 1 ")),
                "{case}"
            );
            d.run(0, mend).await;
            d.ends(TAGS, end, &case).await;
        }
    }
}

#[tokio::test]
async fn a_key_the_key_recorded_does_not_find_holds_its_row_however_it_came() {
    for real in [THIRD, ENDLESS] {
        let mut cases: Vec<(String, &[&str], Vec<String>)> = vec![
            (
                format!("UPDATE tags SET tag = {real} WHERE tag = 'a'"),
                &[],
                vec!["text m 1 x".into()],
            ),
            (
                format!(
                    "INSERT INTO tags VALUES ({real}, 2, 'n');
                     DELETE FROM tags WHERE n = 2;
                     INSERT INTO tags VALUES ({real}, 2, 'again')"
                ),
                &["text a 1 x"],
                vec!["text a 1 x".into(), "text m 2 again".into()],
            ),
            (
                format!(
                    "INSERT INTO tags VALUES ('tmp', 2, 'n');
                     UPDATE tags SET tag = {real} WHERE n = 2"
                ),
                &["text a 1 x"],
                vec!["text a 1 x".into(), "text m 2 n".into()],
            ),
            (
                format!("INSERT INTO tags VALUES ({real}, 2, 'n')"),
                &["text a 1 x"],
                vec!["text a 1 x".into(), "text m 2 n".into()],
            ),
        ];
        if real == THIRD {
            // Beside the row the key recorded for it does find.
            cases.push((
                "INSERT INTO tags VALUES (0.333333333333333, 2, 'exact'), (1.0 / 3, 3, 'inexact')"
                    .into(),
                &["real 0.333333333333333 2 exact", "text a 1 x"],
                vec![
                    "real 0.333333333333333 2 exact".into(),
                    "text a 1 x".into(),
                    "text m 3 inexact".into(),
                ],
            ));
        }
        for how in HOWS {
            for (write, held, end) in &cases {
                let case = format!("{how:?}: {write}");
                let mut d = Devices::new(83, how, &[], false).await;
                if d.carried(real).await {
                    continue;
                }
                d.run(0, "INSERT INTO tags VALUES ('a', 1, 'x')").await;
                d.send(0).await;
                d.receive(1).await;
                d.run(0, write).await;
                for _ in 0..2 {
                    d.send(0).await;
                    d.receive(1).await;
                    assert_eq!(d.lines(1, TAGS).await, *held, "{case}");
                    assert!(d.marks(0).await > 0, "{case}");
                }
                d.run(
                    0,
                    "UPDATE tags SET tag = 'm'
                      WHERE typeof(tag) = 'real' AND tag <> 0.333333333333333",
                )
                .await;
                let end: Vec<&str> = end.iter().map(String::as_str).collect();
                d.ends(TAGS, &end, &case).await;
            }
        }
    }
}

/// Reals written to a key. The key the linked SQLite records finds some of them wherever it is
/// linked, some only where its JSON keeps every digit of a real, and some nowhere.
const REALS: &[&str] = &[
    "0.5",
    "-2.0",
    "1e15",
    "1.0 / 3",
    "0.1 + 0.2",
    "1733750000.123456",
    "4.9e-324",
    "1.7976931348623157e308",
    "-1.7976931348623157e308",
    "9e999",
    "-9e999",
];

#[tokio::test]
async fn a_real_in_a_key_is_sent_as_written_or_its_row_is_held() {
    for how in HOWS {
        for real in REALS {
            for moved in [false, true] {
                let case = format!("{how:?}: {real}, moved: {moved}");
                let mut d = Devices::new(90, how, &[], false).await;
                let carried = d.carried(real).await;
                d.run(0, "INSERT INTO tags VALUES ('a', 1, 'x'), ('b', 2, 'y')")
                    .await;
                d.send(0).await;
                d.receive(1).await;
                let write = if moved {
                    format!("UPDATE tags SET tag = {real} WHERE tag = 'a'")
                } else {
                    format!("INSERT INTO tags VALUES ({real}, 3, 'z')")
                };
                d.run(0, &write).await;
                let shown = format!(
                    "SELECT count(*) FROM tags WHERE typeof(tag) = 'real' AND tag = {real}"
                );
                for _ in 0..2 {
                    d.send(0).await;
                    let held = d.replica.collect_reported(&mut d.conns[0]).await.unwrap();
                    let why: Vec<Unsent> = held.unsendable.iter().map(|u| u.why).collect();
                    let expected: &[Unsent] = if carried { &[] } else { &[Unsent::InexactKey] };
                    assert_eq!(why, expected, "{case}");
                    d.receive(1).await;
                    assert_eq!(d.int(0, &shown).await, 1, "{case}");
                    assert_eq!(d.int(1, &shown).await, i64::from(carried), "{case}");
                    let old = "SELECT count(*) FROM tags WHERE tag = 'a'";
                    assert_eq!(d.int(1, old).await, i64::from(!moved), "{case}");
                }
                d.run(0, "UPDATE tags SET tag = 'm' WHERE typeof(tag) = 'real'")
                    .await;
                let read = "SELECT tag || ' ' || n || ' ' || note FROM tags ORDER BY 1";
                let end: &[&str] = if moved {
                    &["b 2 y", "m 1 x"]
                } else {
                    &["a 1 x", "b 2 y", "m 3 z"]
                };
                d.ends(read, end, &case).await;
            }
        }
    }
}

/// A key that reads as infinity, as SQLite that writes 15 digits records the largest real, finds
/// a row at infinity too. A row moved from the one to the other is held once, at its new key.
#[tokio::test]
async fn a_row_moved_to_the_real_its_old_key_reads_as_is_held_once() {
    moved_to_endless("'z'").await;
}

/// As [`a_row_moved_to_the_real_its_old_key_reads_as_is_held_once`], the row holding text that is
/// not UTF-8: the old key does not read it.
#[tokio::test]
async fn a_row_holding_text_not_utf8_moved_to_the_real_its_old_key_reads_as_is_held_once() {
    moved_to_endless("CAST(x'ff7a' AS TEXT)").await;
}

async fn moved_to_endless(note: &str) {
    for how in HOWS {
        let case = format!("{how:?}: {note}");
        let mut d = Devices::new(92, how, &[], false).await;
        let endless = d.recorded(ENDLESS).await;
        d.run(0, "INSERT INTO tags VALUES ('a', 1, 'x')").await;
        d.send(0).await;
        d.receive(1).await;
        d.run(
            0,
            &format!("INSERT INTO tags VALUES (1.7976931348623157e308, 2, {note})"),
        )
        .await;
        d.send(0).await;
        d.receive(1).await;
        d.run(0, "UPDATE tags SET tag = 9e999 WHERE n = 2").await;
        for _ in 0..2 {
            d.send(0).await;
            let held = d.replica.collect_reported(&mut d.conns[0]).await.unwrap();
            let keys: Vec<&str> = held.unsendable.iter().map(|u| u.key.as_str()).collect();
            assert_eq!(keys, [endless.as_str()], "{case}");
            d.receive(1).await;
            assert_eq!(d.lines(1, TAGS).await, ["text a 1 x"], "{case}");
            let endless: Vec<&Change> = d
                .hub
                .iter()
                .filter(|c| matches!(c.value, Value::Real(r) if !r.is_finite()))
                .collect();
            assert!(endless.is_empty(), "{case}: sent {endless:?}");
        }
        d.run(0, "UPDATE tags SET tag = 'm', note = 'z' WHERE n = 2")
            .await;
        d.ends(TAGS, &["text a 1 x", "text m 2 z"], &case).await;
    }
}

/// Two keys that are not UTF-8 and read alike with a replacement character for each such byte
/// are two rows held, and a row whose key is that reading itself is held by neither: it is sent,
/// and a change to it from elsewhere is applied.
#[tokio::test]
async fn a_key_that_reads_as_a_held_key_reads_is_not_taken_for_it() {
    let mut d = Devices::new(91, How::Collect, &[], false).await;
    d.run(
        0,
        "INSERT INTO tags VALUES (CAST(x'ff41' AS TEXT), 1, 'x'), (CAST(x'fe41' AS TEXT), 2, 'y'),
                                 (char(65533) || 'A', 3, 'z'), ('q', 4, 'w')",
    )
    .await;
    let collected = d.replica.collect_reported(&mut d.conns[0]).await.unwrap();
    let bytes: Vec<&[u8]> = collected
        .unsendable
        .iter()
        .map(|u| u.key_bytes.as_slice())
        .collect();
    assert_eq!(bytes, [b"[\"\xfeA\"]".as_slice(), b"[\"\xffA\"]"]);
    assert!(
        collected
            .unsendable
            .iter()
            .all(|u| u.key == "[\"\u{fffd}A\"]")
    );
    let outbox = d.replica.outbox(&mut d.conns[0], u32::MAX).await.unwrap();
    d.hub.extend(outbox.changes);
    d.receive(1).await;
    let sent = "SELECT count(*) FROM tags WHERE tag = char(65533) || 'A' AND n = 3";
    assert_eq!(d.int(1, sent).await, 1);
    d.run(1, "UPDATE tags SET note = 'theirs' WHERE n = 3")
        .await;
    d.send(1).await;
    d.receive(0).await;
    let notes = "SELECT hex(tag) || ' ' || n || ' ' || note FROM tags ORDER BY n";
    assert_eq!(
        d.lines(0, notes).await,
        ["FF41 1 x", "FE41 2 y", "EFBFBD41 3 theirs", "71 4 w"]
    );
}

/// A row whose key is the key recorded for a held row, and which that key finds, is not held
/// with it: a change from elsewhere removes, moves or edits it as any row.
#[tokio::test]
async fn a_change_from_elsewhere_to_a_row_the_key_of_a_held_row_finds_is_applied() {
    let cases: [(&str, &[&str], &[&str]); 3] = [
        ("DELETE FROM tags WHERE n = 2", &[], &["text m 3 held"]),
        (
            "UPDATE tags SET tag = 'z' WHERE n = 2",
            &["text z 2 exact"],
            &["text m 3 held", "text z 2 exact"],
        ),
        (
            "UPDATE tags SET note = 'theirs' WHERE n = 2",
            &["real 0.333333333333333 2 theirs"],
            &["real 0.333333333333333 2 theirs", "text m 3 held"],
        ),
    ];
    let other = "SELECT typeof(tag) || ' ' || tag || ' ' || n || ' ' || note FROM tags
                  WHERE n <> 3 ORDER BY 1";
    for how in HOWS {
        for (theirs, after, end) in cases {
            let case = format!("{how:?}: {theirs}");
            let mut d = Devices::new(93, how, &[], false).await;
            if d.carried(THIRD).await {
                return;
            }
            d.run(0, "INSERT INTO tags VALUES (0.333333333333333, 2, 'exact')")
                .await;
            d.send(0).await;
            d.receive(1).await;
            d.run(0, "INSERT INTO tags VALUES (1.0 / 3, 3, 'held')")
                .await;
            d.send(0).await;
            d.run(1, theirs).await;
            d.send(1).await;
            for _ in 0..2 {
                d.receive(0).await;
                assert_eq!(d.lines(0, other).await, after, "{case}");
                d.send(0).await;
            }
            d.run(0, "UPDATE tags SET tag = 'm' WHERE n = 3").await;
            d.ends(TAGS, end, &case).await;
        }
    }
}

/// Rows marked behind a held row whose key finds its twin are collected in steps as any: a step
/// that takes such a pair takes the rows behind it too, and the steps end once only the held
/// rows are left marked.
#[tokio::test]
async fn steps_go_past_a_held_row_whose_key_finds_its_twin() {
    let pairs = "INSERT INTO tags VALUES (0.333333333333333, 1, 'exact');
                 INSERT INTO tags VALUES (1.0 / 3, 2, 'held');
                 INSERT INTO tags VALUES (0.666666666666667, 3, 'exact');
                 INSERT INTO tags VALUES (2.0 / 3, 4, 'held')";
    let plain =
        "INSERT INTO tags VALUES ('a', 5, 'plain'); INSERT INTO tags VALUES ('b', 6, 'plain')";
    for rows in [1, 2, 3, 5] {
        for pairs_first in [true, false] {
            let case = format!("steps of {rows}, pairs first {pairs_first}");
            let mut d = Devices::new(94, How::Steps, &[], false).await;
            if d.carried(THIRD).await {
                return;
            }
            let (first, second) = if pairs_first {
                (pairs, plain)
            } else {
                (plain, pairs)
            };
            d.run(0, first).await;
            d.run(0, second).await;
            let marked = d.marks(0).await;
            let (replica, conn) = (d.replica.clone(), &mut d.conns[0]);
            let mut steps = 0;
            while replica
                .collect_step(conn, rows)
                .await
                .counted()
                .unwrap()
                .more
            {
                steps += 1;
                assert!(steps <= marked, "{case}: the steps do not end");
            }
            let outbox = replica.outbox(conn, u32::MAX).await.unwrap();
            let mut sent: Vec<&str> = outbox
                .changes
                .iter()
                .filter_map(|c| match &c.value {
                    Value::Text(t) if c.field == "note" => Some(t.as_str()),
                    _ => None,
                })
                .collect();
            sent.sort_unstable();
            assert_eq!(sent, ["exact", "exact", "plain", "plain"], "{case}");
            d.run(0, "UPDATE tags SET tag = 'm' || n WHERE note = 'held'")
                .await;
            d.ends(
                TAGS,
                &[
                    "real 0.333333333333333 1 exact",
                    "real 0.666666666666667 3 exact",
                    "text a 5 plain",
                    "text b 6 plain",
                    "text m2 2 held",
                    "text m4 4 held",
                ],
                &case,
            )
            .await;
        }
    }
}

/// A key of a real and text that reads as infinity, `Inf`, is sent: the text is no real.
#[tokio::test]
async fn a_key_of_a_real_and_text_reading_as_infinity_is_sent() {
    let schema = &[
        "CREATE TABLE marks (at REAL NOT NULL, label TEXT NOT NULL, note TEXT,
                             PRIMARY KEY (at, label))",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::natural("marks", "marks", &["at", "label"])
                .field("at")
                .field("label")
                .field("note"),
        ])
        .unwrap()
    };
    let mut a = Peer::new(schema, registry()).await;
    let mut b = Peer::new(schema, registry()).await;
    a.run(
        "INSERT INTO marks VALUES (1.5, 'Inf', 'one'), (2.5, '-Inf', 'two'),
                                  (3.5, 'Infinity', 'three'), (9e999, 'x', 'endless')",
    )
    .await;
    a.checking = false;
    let mut hub = Vec::new();
    for _ in 0..2 {
        a.push(&mut hub).await;
        let held = a.replica.collect_reported(&mut a.conn).await.unwrap();
        let held: Vec<(&str, Unsent)> = held
            .unsendable
            .iter()
            .map(|u| (u.key.as_str(), u.why))
            .collect();
        let endless = a.lines("SELECT json_array(9e999, 'x')").await.remove(0);
        assert_eq!(held, [(endless.as_str(), Unsent::InexactKey)]);
        b.pull(&hub).await;
        let shown = b.lines("SELECT label FROM marks ORDER BY 1").await;
        assert_eq!(shown, ["-Inf", "Inf", "Infinity"]);
    }
}

const FOUND: &[&str] = &[
    "INSERT INTO notes (id, body) VALUES (1, CAST(x'ff41' AS TEXT)), (2, 'two')",
    "INSERT INTO tags VALUES (CAST(x'ff41' AS TEXT), 1, 'x'), ('b', 2, 'y'), (1.0 / 3, 3, 'z'),
                             (9e999, 4, 'w')",
];

const MEND: &str = "UPDATE notes SET body = 'one' WHERE id = 1;
                    UPDATE tags SET tag = 'a' WHERE n = 1;
                    UPDATE tags SET tag = 'm' WHERE n = 3;
                    UPDATE tags SET tag = 'i' WHERE n = 4";

const MENDED: &[&str] = &["text a 1 x", "text b 2 y", "text i 4 w", "text m 3 z"];

#[tokio::test]
async fn rows_an_install_finds_that_cannot_be_sent_are_held() {
    for steps in [false, true] {
        for how in HOWS {
            let case = format!("{how:?}, in steps: {steps}");
            let mut d = Devices::new(84, how, FOUND, steps).await;
            d.send(0).await;
            d.receive(1).await;
            assert_eq!(d.lines(1, NOTES).await, ["two"], "{case}");
            let sent = "SELECT n FROM tags ORDER BY 1";
            let third: &[i64] = if d.carried(THIRD).await { &[3] } else { &[] };
            assert_eq!(d.ints(1, sent).await, [&[2], third].concat(), "{case}");
            d.run(0, MEND).await;
            d.ends(TAGS, MENDED, &case).await;
            assert_eq!(d.lines(1, NOTES).await, ["one", "two"], "{case}");
        }
    }
}

#[tokio::test]
async fn rows_a_resume_finds_that_cannot_be_sent_are_held() {
    for send in [Resume::Send, Resume::Baseline] {
        let case = format!("{send:?}");
        let mut d = Devices::new(85, How::Collect, &[], false).await;
        d.run(
            0,
            "INSERT INTO notes (id, body) VALUES (3, 'three');
             INSERT INTO tags VALUES ('c', 5, 'w')",
        )
        .await;
        d.send(0).await;
        d.replica.suspend(&mut d.conns[0]).await.unwrap();
        for sql in FOUND {
            d.run(0, sql).await;
        }
        d.run(
            0,
            "UPDATE notes SET body = CAST(x'ff' AS TEXT) WHERE id = 3;
             UPDATE tags SET tag = -9e999 WHERE n = 5",
        )
        .await;
        d.replica.resume(&mut d.conns[0], send).await.unwrap();
        d.send(0).await;
        d.receive(1).await;
        assert!(d.lines(1, NOTES).await.contains(&"three".to_string()));
        d.run(0, MEND).await;
        d.run(
            0,
            "UPDATE notes SET body = 'three!' WHERE id = 3;
             UPDATE tags SET tag = 'd' WHERE n = 5",
        )
        .await;
        d.settle().await;
        let (notes, tags) = (d.lines(0, NOTES).await, d.lines(0, TAGS).await);
        assert_eq!(d.lines(1, NOTES).await, notes, "{case}");
        assert_eq!(d.lines(1, TAGS).await, tags, "{case}");
        assert_eq!(d.marks(0).await, 0, "{case}");
    }
}

/// What a report lists as held, by collection, key and reason.
fn listed(rows: &[fongo_sync_sqlite::Unsendable]) -> Vec<(&str, &str, Unsent)> {
    rows.iter()
        .map(|u| (u.collection.as_str(), u.key.as_str(), u.why))
        .collect()
}

#[tokio::test]
async fn every_collect_reports_the_rows_it_holds() {
    for steps in [false, true] {
        let mut d = Devices::new(86, How::Collect, FOUND, steps).await;
        let (third, endless) = (d.recorded(THIRD).await, d.recorded(ENDLESS).await);
        let mut held = vec![
            ("notes", "[1]", Unsent::NotUtf8),
            ("tags", "[\"\u{fffd}A\"]", Unsent::KeyNotUtf8),
            ("tags", endless.as_str(), Unsent::InexactKey),
        ];
        if !d.carried(THIRD).await {
            held.insert(2, ("tags", third.as_str(), Unsent::InexactKey));
        }
        let (replica, conn) = (d.replica.clone(), &mut d.conns[0]);
        for _ in 0..2 {
            let collected: Collected = replica.collect_reported(conn).await.unwrap();
            assert_eq!(listed(&collected.unsendable), held);
            let stepped = replica.collect_step(conn, 1).await.counted().unwrap();
            assert_eq!(listed(&stepped.unsendable), held);
            assert!(!stepped.more);
            let applied = replica.apply(conn, &[]).await.unwrap();
            assert_eq!(listed(&applied.unsendable), held);
            let installed = replica.install_reported(conn).await.unwrap();
            assert_eq!(listed(&installed.unsendable), held);
        }
        sqlx::query("INSERT INTO notes (id, body) VALUES (5, 'five')")
            .execute(&mut *conn)
            .await
            .unwrap();
        let declared = replica.declare_same(conn, "notes", "[5]", "[1]").await;
        assert!(
            matches!(&declared, Err(Error::Refused(Refusal::Unsendable { key })) if key == "[1]"),
            "{declared:?}"
        );
        d.run(0, MEND).await;
        let collected = d.replica.collect_reported(&mut d.conns[0]).await.unwrap();
        assert!(collected.unsendable.is_empty(), "{collected:?}");
    }
}

#[tokio::test]
async fn a_row_naming_a_new_row_that_is_held_waits_with_it() {
    for how in HOWS {
        let case = format!("{how:?}");
        let mut d = Devices::new(87, how, &[], false).await;
        d.run(
            0,
            "INSERT INTO notes (id, body) VALUES (1, CAST(x'ff41' AS TEXT)), (2, 'two');
             INSERT INTO pins (note_id, label) VALUES (1, 'held'), (2, 'sent')",
        )
        .await;
        assert_eq!(d.send(0).await, ["sent", "two"], "{case}");
        d.receive(1).await;
        let pins =
            "SELECT p.label || ' ' || n.body FROM pins AS p JOIN notes AS n ON n.id = p.note_id
                    ORDER BY 1";
        assert_eq!(d.lines(1, pins).await, ["sent two"], "{case}");
        d.run(0, "UPDATE notes SET body = 'one' WHERE id = 1").await;
        d.ends(pins, &["held one", "sent two"], &case).await;
    }
}

#[tokio::test]
async fn a_change_from_elsewhere_to_a_held_row_is_applied_around_the_write_held() {
    let cases: [(&str, &[&str]); 2] = [
        ("UPDATE notes SET body = 'theirs'", &["mine"]),
        ("DELETE FROM notes", &[]),
    ];
    for how in HOWS {
        for (theirs, end) in cases {
            let case = format!("{how:?}: {theirs}");
            let mut d = Devices::new(88, how, &[], false).await;
            d.run(0, "INSERT INTO notes (id, body) VALUES (1, 'one')")
                .await;
            d.send(0).await;
            d.receive(1).await;
            d.run(0, "UPDATE notes SET body = CAST(x'ff41' AS TEXT)")
                .await;
            d.send(0).await;
            d.run(1, theirs).await;
            d.send(1).await;
            for _ in 0..2 {
                d.receive(0).await;
                let hex = "SELECT hex(body) FROM notes";
                assert_eq!(d.lines(0, hex).await, ["FF41"], "{case}");
            }
            d.run(0, "UPDATE notes SET body = 'mine'").await;
            d.settle().await;
            let shown = d.lines(0, NOTES).await;
            assert_eq!(d.lines(1, NOTES).await, shown, "{case}");
            assert_eq!(d.marks(0).await, 0, "{case}");
            assert_eq!(shown, end, "{case}");
        }
    }
}

/// A write to a held row stays the application's where a change from elsewhere brings the same
/// value: a later change from elsewhere, older than the write, does not replace it, and once the
/// row can be sent the write reaches every device, as it does from a row that was never held.
#[tokio::test]
async fn a_held_write_a_change_from_elsewhere_repeats_is_kept() {
    for held in [false, true] {
        let mut peers = vec![
            Peer::new(SCHEMA, registry()).await,
            Peer::new(SCHEMA, registry()).await,
        ];
        let mut hub = Vec::new();
        peers[0]
            .run("INSERT INTO tags (tag, n, note) VALUES ('a', 1, 'one')")
            .await;
        settle(&mut peers, &mut hub).await;
        peers[1].run("UPDATE tags SET n = 2").await;
        peers[1].push(&mut hub).await;
        let first = hub.len();
        later();
        peers[1].run("UPDATE tags SET n = 3").await;
        peers[1].push(&mut hub).await;
        later();
        let note = if held {
            "CAST(x'ff41' AS TEXT)"
        } else {
            "'two'"
        };
        peers[0]
            .run(&format!("UPDATE tags SET n = 2, note = {note}"))
            .await;
        peers[0].pull(&hub[..first]).await;
        peers[0].pull(&hub).await;
        peers[0].run("UPDATE tags SET note = 'mended'").await;
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, TAGS).await,
            ["text a 2 mended"],
            "held {held}"
        );
    }
}

/// A row the application makes, held, at the key of an entity from elsewhere, which an apply then
/// gives it, and then deletes or moves to another key, is sent deleted or moved as any row is,
/// collected whole or in steps of one: no collect writes the entity back.
#[tokio::test]
#[ignore = "a held row's delete or key move is lost, and a collect writes the row back"]
async fn a_held_row_given_an_entity_then_deleted_or_moved_is_sent_so() {
    let writes: [(&str, &[&str]); 2] = [
        ("DELETE FROM tags", &[]),
        (
            "UPDATE tags SET tag = 'b', note = 'mine'",
            &["text b 1 mine"],
        ),
    ];
    for (write, end) in writes {
        for steps in [false, true] {
            let case = format!("{write}, in steps {steps}");
            let mut peers = vec![
                Peer::new(SCHEMA, registry()).await,
                Peer::new(SCHEMA, registry()).await,
            ];
            let mut hub = Vec::new();
            peers[0]
                .run("INSERT INTO tags (tag, n, note) VALUES ('a', 1, 'theirs')")
                .await;
            peers[0].push(&mut hub).await;
            later();
            peers[1]
                .run("INSERT INTO tags (tag, n, note) VALUES ('a', 1, CAST(x'ff41' AS TEXT))")
                .await;
            assert!(peers[1].push(&mut hub).await.is_empty(), "{case}");
            peers[1].pull(&hub).await;
            assert_eq!(
                peers[1].lines("SELECT hex(note) FROM tags").await,
                ["FF41"],
                "{case}"
            );
            later();
            peers[1].run(write).await;
            if steps {
                peers[1].push_in_steps(&mut hub, 1).await;
            } else {
                peers[1].push(&mut hub).await;
            }
            settle(&mut peers, &mut hub).await;
            assert_eq!(same_everywhere(&mut peers, TAGS).await, end, "{case}");
        }
    }
}

/// A row made while held that a collect in steps passes over, and that a row from elsewhere
/// with the same identity then joins once it is mended, is sent as the application wrote it,
/// whichever of the two rows the merge keeps; the trials see both.
#[tokio::test]
async fn a_held_row_passed_over_in_steps_and_merged_once_mended_is_sent_as_written() {
    let schema = ["CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT, n TEXT)"];
    let registry = || {
        Registry::new(vec![
            Collection::minted("t", "t", "id")
                .field("a")
                .field("b")
                .field("n")
                .identity(&["n"]),
        ])
        .unwrap()
    };
    let mut kept = std::collections::BTreeSet::new();
    for _ in 0..24 {
        let mut peers = vec![
            Peer::new(&schema, registry()).await,
            Peer::new(&schema, registry()).await,
        ];
        let mut hub = Vec::new();
        peers[0]
            .run("INSERT INTO t (a, b, n) VALUES ('mine', CAST(x'ff41' AS TEXT), 'x')")
            .await;
        assert!(peers[0].push(&mut hub).await.is_empty());
        peers[1]
            .run("INSERT INTO t (a, b, n) VALUES ('theirs', 'theirs', 'x')")
            .await;
        peers[1].push(&mut hub).await;
        later();
        peers[0].pull(&hub).await;
        for n in 0..3 {
            peers[0]
                .run(&format!(
                    "INSERT INTO t (a, b, n) VALUES ('other', 'other', 'o{n}')"
                ))
                .await;
        }
        peers[0].push_in_steps(&mut hub, 1).await;
        peers[0]
            .run("UPDATE t SET b = 'mended' WHERE a = 'mine'")
            .await;
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(
                &mut peers,
                "SELECT a || ' ' || b || ' ' || n FROM t ORDER BY n"
            )
            .await,
            [
                "other other o0",
                "other other o1",
                "other other o2",
                "mine mended x"
            ]
        );
        kept.insert(
            peers[0]
                .lines("SELECT CAST(id AS TEXT) FROM t WHERE n = 'x'")
                .await,
        );
        if kept.len() == 2 {
            return;
        }
    }
    panic!("the merge kept the same row every time: {kept:?}");
}

/// A row held for one field the application wrote, while a change from elsewhere to another
/// field arrives, sends once mended only the field the application wrote, whether the collect
/// that held it went whole or in steps of one.
#[tokio::test]
async fn a_held_write_once_mended_sends_only_what_the_application_wrote() {
    let schema = ["CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT, n TEXT)"];
    let registry = || {
        Registry::new(vec![
            Collection::minted("t", "t", "id")
                .field("a")
                .field("b")
                .field("n")
                .identity(&["n"]),
        ])
        .unwrap()
    };
    for steps in [false, true] {
        let mut peers = vec![
            Peer::new(&schema, registry()).await,
            Peer::new(&schema, registry()).await,
        ];
        let mut hub = Vec::new();
        peers[1]
            .run("INSERT INTO t (a, b, n) VALUES ('a0', 'b0', 'x')")
            .await;
        settle(&mut peers, &mut hub).await;
        later();
        peers[0].run("UPDATE t SET a = CAST(x'ff41' AS TEXT)").await;
        assert!(peers[0].push(&mut hub).await.is_empty());
        later();
        peers[1].run("UPDATE t SET b = 'b1'").await;
        peers[1].push(&mut hub).await;
        peers[0].pull(&hub).await;
        for n in 0..3 {
            peers[0]
                .run(&format!(
                    "INSERT INTO t (a, b, n) VALUES ('o', 'o', 'o{n}')"
                ))
                .await;
        }
        if steps {
            peers[0].push_in_steps(&mut hub, 1).await;
        } else {
            peers[0].push(&mut hub).await;
        }
        later();
        peers[0]
            .run("UPDATE t SET a = 'mended' WHERE n = 'x'")
            .await;
        later();
        let sent = peers[0].push(&mut hub).await;
        let fields: Vec<&str> = sent.iter().map(|c| c.field.as_str()).collect();
        assert_eq!(fields, ["a"], "in steps {steps}");
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(
                &mut peers,
                "SELECT a || ' ' || b || ' ' || n FROM t ORDER BY n"
            )
            .await,
            ["o o o0", "o o o1", "o o o2", "mended b1 x"],
            "in steps {steps}"
        );
    }
}

/// A registry that declares a field over a column already holding text that is not UTF-8 holds
/// the row, and sends what the column holds once it is rewritten.
#[tokio::test]
async fn a_field_declared_over_text_that_is_not_utf8_holds_its_row() {
    fn narrow() -> Registry {
        Registry::new(vec![
            Collection::natural("tags", "tags", &["tag"])
                .field("tag")
                .field("n"),
        ])
        .unwrap()
    }
    let world = World::new(89);
    let mut conns = Vec::new();
    for i in 0..2 {
        let mut conn = world.connect(i).await;
        for sql in SCHEMA {
            sqlx::query(sql).execute(&mut conn).await.unwrap();
        }
        Replica::new(narrow()).install(&mut conn).await.unwrap();
        conns.push(conn);
    }
    let mut d = Devices {
        replica: Replica::new(narrow()),
        conns,
        hub: Vec::new(),
        cursors: vec![0, 0],
        how: How::Collect,
    };
    d.run(
        0,
        "INSERT INTO tags VALUES ('a', 1, CAST(x'ff41' AS TEXT)), ('b', 2, 'y')",
    )
    .await;
    d.send(0).await;
    d.receive(1).await;
    d.replica = Replica::new(registry());
    for conn in &mut d.conns {
        d.replica.install(conn).await.unwrap();
    }
    let collected = d.replica.collect_reported(&mut d.conns[0]).await.unwrap();
    assert_eq!(
        listed(&collected.unsendable),
        [("tags", "[\"a\"]", Unsent::NotUtf8)]
    );
    assert_eq!(d.send(0).await, ["y"]);
    d.run(0, "UPDATE tags SET note = 'x' WHERE tag = 'a'").await;
    d.ends(TAGS, &["text a 1 x", "text b 2 y"], "upgrade").await;
}
