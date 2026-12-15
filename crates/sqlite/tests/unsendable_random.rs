//! Three replicas writing, at random, values that can be sent and values that cannot: text that
//! is not UTF-8 in fields, in an identity column and in natural keys; and, where the SQLite linked
//! writes reals in JSON as the kernel keys rows, reals in natural keys, of every kind, beside text
//! that reads as a real. Changes are delivered in part, out of order and more than once, while
//! each replica reopens, mends some of its rows and deletes others. Nothing that cannot be sent
//! as written ever leaves; every collect reports exactly the rows the database holds that cannot
//! be sent; an apply keeps each of them as written and every other row as the model shows it;
//! and once every such value is rewritten, all converge on what the model shows.
//!
//! `FONGO_UNSENT_CASES` sets how many seeds run, `FONGO_UNSENT_SEED` the first, and
//! `FONGO_UNSENT_OPS` the operations in each.

mod support;

use std::collections::BTreeSet;

use fongo_sync_sqlite::core::{Change, Value, model};
use fongo_sync_sqlite::{Collection, Registry, Unsent};
use sqlx::{Connection, SqliteConnection};
use support::peer::{Peer, same_everywhere, settle};

const SCHEMA: &[&str] = &[
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT, n TEXT)",
    "CREATE TABLE u (k NOT NULL PRIMARY KEY, v TEXT)",
    "CREATE TABLE w (a REAL NOT NULL, b TEXT NOT NULL, v TEXT, PRIMARY KEY (a, b))",
];

/// The registry, keying `w` by a real only where `reals`.
fn registry(reals: bool) -> Registry {
    let mut collections = vec![
        Collection::minted("t", "t", "id")
            .field("a")
            .field("b")
            .field("n")
            .identity(&["n"]),
        Collection::natural("u", "u", &["k"]).field("k").field("v"),
    ];
    if reals {
        collections.push(
            Collection::natural("w", "w", &["a", "b"])
                .field("a")
                .field("b")
                .field("v"),
        );
    }
    Registry::new(collections).unwrap()
}

/// Whether the SQLite linked writes reals in JSON as the kernel keys rows: where it does not, a
/// call meeting a real in a key refuses, so no real is written to one.
async fn alike() -> bool {
    let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
    let text: String = sqlx::query_scalar("SELECT json_array(0.1 + 0.2)")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    text == "[0.30000000000000004]"
}

/// Keys written to `u`: text, and text that is not UTF-8.
const KEYS: &[&str] = &[
    "'k0'",
    "'k1'",
    "'k2'",
    "CAST(x'ff6b30' AS TEXT)",
    "CAST(x'fe6b30' AS TEXT)",
];

/// Reals written to `u` beside [`KEYS`]: some that SQLite writing 15 digits writes as they are,
/// some it does not, some it writes as the same key as two of those, and the largest and
/// endless reals.
const REAL_KEYS: &[&str] = &[
    "0.5",
    "-2.0",
    "1e15",
    "1.0 / 3",
    "0.1 + 0.2",
    "0.333333333333333",
    "0.3",
    "1.7976931348623157e308",
    "9e999",
    "-9e999",
];

/// The rows of `u` whose key cannot be sent as written.
const BAD_KEY: &str = "(hex(k) LIKE 'FF%' OR hex(k) LIKE 'FE%')";

/// The reals and texts of keys written to `w`: text that reads as a real not finite beside a
/// real.
const PLACES: &[&str] = &["0.5", "1.0 / 3", "9e999"];
const LABELS: &[&str] = &["'Inf'", "'-Inf'", "'x'"];

const BAD_TEXT: &str = "(hex(a) LIKE 'FF%' OR hex(b) LIKE 'FF%' OR hex(n) LIKE 'FF%')";

/// A xorshift generator, so a seed replays.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// What a case did, printed if it fails.
struct Log(Vec<String>);

impl Drop for Log {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("{}", self.0.join("\n"));
        }
    }
}

/// A text replica `me` writes once, as SQL: one time in `bad` hundredths not UTF-8, its first
/// byte being `ff`.
fn text(rng: &mut Rng, me: usize, seq: &mut u64, bad: u64) -> String {
    *seq += 1;
    let good = format!("r{me}:{seq}");
    if rng.below(100) < bad {
        let hex: String = good.bytes().map(|b| format!("{b:02x}")).collect();
        format!("CAST(x'ff{hex}' AS TEXT)")
    } else {
        format!("'{good}'")
    }
}

/// The rows `p` holds that cannot be sent as written: of `t` by key, of `u` and `w` by the bytes
/// of the key recorded, in hex.
async fn unsendable(p: &mut Peer) -> BTreeSet<(String, String)> {
    let mut rows = BTreeSet::new();
    let t = format!("SELECT '[' || id || ']' FROM t WHERE {BAD_TEXT}");
    for key in p.lines(&t).await {
        rows.insert(("t".to_string(), hex(key.as_bytes())));
    }
    let u = format!(
        "SELECT hex(CAST(json_array(k) AS BLOB)) FROM u WHERE {BAD_KEY} OR hex(v) LIKE 'FF%'"
    );
    for key in p.lines(&u).await {
        rows.insert(("u".to_string(), key));
    }
    let w = "SELECT hex(CAST(json_array(a, b) AS BLOB)) FROM w WHERE hex(v) LIKE 'FF%'";
    for key in p.lines(w).await {
        rows.insert(("w".to_string(), key));
    }
    rows
}

/// Where a row of `u` or `w` that can be sent is not what the model shows for its entity: an
/// apply keeps a row from a change made elsewhere only for a write it holds back.
async fn sendable_rows_differ(p: &mut Peer) -> Vec<String> {
    let seen = support::seen(&mut p.conn, &p.replica, &p.taken).await;
    let view = model::view(&p.replica.registry().model_schema(), &seen);
    let tables = [
        (
            "u",
            &["k", "v"][..],
            format!(
                "SELECT json_array(k), k, v FROM u WHERE NOT {BAD_KEY} AND hex(v) NOT LIKE 'FF%'"
            ),
        ),
        (
            "w",
            &["a", "b", "v"][..],
            "SELECT json_array(a, b), a, b, v FROM w WHERE hex(v) NOT LIKE 'FF%'".to_string(),
        ),
    ];
    let mut wrong = Vec::new();
    for (collection, fields, sql) in tables {
        for row in support::rows(&mut p.conn, &sql, &[]).await {
            let key = support::text(&row[0]);
            let gid = p
                .replica
                .gid_for_key(&mut p.conn, collection, &key)
                .await
                .unwrap();
            let shown = gid.and_then(|g| view.collections.get(collection)?.get(&g));
            let Some(shown) = shown else {
                wrong.push(format!("{collection} {key} stands; the model shows no row"));
                continue;
            };
            for (field, value) in fields.iter().zip(&row[1..]) {
                if shown.get(*field).unwrap_or(&Value::Null) != value {
                    wrong.push(format!(
                        "{collection} {key}.{field}: {value:?}, the model {:?}",
                        shown.get(*field)
                    ));
                }
            }
        }
    }
    wrong
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02X}")).collect()
}

/// Every text `p` shows that is not UTF-8, in hex.
async fn held_texts(p: &mut Peer) -> Vec<String> {
    p.lines(
        "SELECT hex(a) FROM t WHERE hex(a) LIKE 'FF%' UNION ALL
         SELECT hex(b) FROM t WHERE hex(b) LIKE 'FF%' UNION ALL
         SELECT hex(n) FROM t WHERE hex(n) LIKE 'FF%' UNION ALL
         SELECT hex(v) FROM u WHERE hex(v) LIKE 'FF%' UNION ALL
         SELECT hex(v) FROM w WHERE hex(v) LIKE 'FF%' UNION ALL
         SELECT hex(k) FROM u WHERE hex(k) LIKE 'FF%' OR hex(k) LIKE 'FE%'",
    )
    .await
}

/// Collects and sends what `p` has. Nothing sent is a value that cannot be sent, and the collect
/// reports the rows that cannot be, each once.
async fn push(p: &mut Peer, me: usize, hub: &mut Vec<Change>, log: &mut Log, steps: bool) {
    let expected = unsendable(p).await;
    // The check that everything written was sent does not know of rows held.
    p.checking = expected.is_empty();
    let sent = if steps {
        p.push_in_steps(hub, 1).await
    } else {
        p.push(hub).await
    };
    p.checking = true;
    p.midway().await;
    log.0.push(format!(
        "r{me} sent {}{}",
        sent.len(),
        if steps { " in steps of 1" } else { "" }
    ));
    for change in &sent {
        if let Value::Text(text) = &change.value {
            assert!(!text.contains('\u{fffd}'), "sent altered: {change:?}");
        }
    }
    let collected = p.replica.collect_reported(&mut p.conn).await.unwrap();
    let reported: Vec<(String, String)> = collected
        .unsendable
        .iter()
        .map(|u| (u.collection.clone(), hex(&u.key_bytes)))
        .collect();
    let once: BTreeSet<(String, String)> = reported.iter().cloned().collect();
    assert_eq!(once.len(), reported.len(), "{:?}", collected.unsendable);
    assert_eq!(once, expected, "{:?}", collected.unsendable);
    for u in &collected.unsendable {
        let fits = match u.why {
            Unsent::NotUtf8 => std::str::from_utf8(&u.key_bytes).is_ok(),
            Unsent::KeyNotUtf8 => std::str::from_utf8(&u.key_bytes).is_err(),
            _ => false,
        };
        assert!(fits, "{u:?}");
    }
}

async fn case(seed: u64, ops: usize) {
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut log = Log(vec![format!("seed {seed}")]);
    let reals = alike().await;
    let mut keys = KEYS.to_vec();
    if reals {
        keys.extend(REAL_KEYS);
    }
    let mut peers = Vec::new();
    for _ in 0..3 {
        peers.push(Peer::new(SCHEMA, registry(reals)).await);
    }
    let mut hub: Vec<Change> = Vec::new();
    let mut seq = 0u64;
    for _ in 0..ops {
        let me = rng.below(3) as usize;
        let steps = rng.below(2) == 0;
        push(&mut peers[me], me, &mut hub, &mut log, steps).await;
        let ids = peers[me].lines("SELECT CAST(id AS TEXT) FROM t").await;
        let pick = |rng: &mut Rng| ids[rng.below(ids.len() as u64) as usize].clone();
        let key = |rng: &mut Rng| keys[rng.below(keys.len() as u64) as usize];
        let place = |rng: &mut Rng| PLACES[rng.below(PLACES.len() as u64) as usize];
        let label = |rng: &mut Rng| LABELS[rng.below(LABELS.len() as u64) as usize];
        let sql = match rng.below(18) {
            0..=2 => {
                let (a, b) = (
                    text(&mut rng, me, &mut seq, 25),
                    text(&mut rng, me, &mut seq, 25),
                );
                let n = match rng.below(6) {
                    0 => "NULL".to_string(),
                    1 => text(&mut rng, me, &mut seq, 100),
                    k => format!("'n{k}'"),
                };
                format!("INSERT INTO t (a, b, n) VALUES ({a}, {b}, {n})")
            }
            3..=4 if !ids.is_empty() => {
                let id = pick(&mut rng);
                let f = ["a", "b", "n"][rng.below(3) as usize];
                let v = if f == "n" && rng.below(3) > 0 {
                    format!("'n{}'", 2 + rng.below(4))
                } else {
                    text(&mut rng, me, &mut seq, 35)
                };
                format!("UPDATE t SET {f} = {v} WHERE id = {id}")
            }
            5 if !ids.is_empty() => format!("DELETE FROM t WHERE id = {}", pick(&mut rng)),
            6..=7 => {
                let (k, v) = (key(&mut rng), text(&mut rng, me, &mut seq, 20));
                format!(
                    "INSERT INTO u (k, v) VALUES ({k}, {v})
                     ON CONFLICT (k) DO UPDATE SET v = excluded.v"
                )
            }
            8 => {
                let (from, to) = (key(&mut rng), key(&mut rng));
                format!("UPDATE OR IGNORE u SET k = {to} WHERE k = {from}")
            }
            9 => format!("DELETE FROM u WHERE k = {}", key(&mut rng)),
            // Mends what one table holds that cannot be sent.
            10 => match rng.below(3) {
                0 => {
                    let f = ["a", "b", "n"][rng.below(3) as usize];
                    format!("UPDATE t SET {f} = 'r{me}:m' || id WHERE hex({f}) LIKE 'FF%'")
                }
                1 => format!("UPDATE u SET v = 'r{me}:m' WHERE hex(v) LIKE 'FF%'"),
                _ => format!("UPDATE u SET k = 'r{me}:m' || rowid WHERE {BAD_KEY}"),
            },
            11 => {
                log.0.push(format!("r{me} reopens"));
                peers[me].install().await;
                continue;
            }
            12 => continue,
            13..=14 if !reals => continue,
            13 => {
                let (a, b, v) = (
                    place(&mut rng),
                    label(&mut rng),
                    text(&mut rng, me, &mut seq, 20),
                );
                format!(
                    "INSERT INTO w (a, b, v) VALUES ({a}, {b}, {v})
                     ON CONFLICT (a, b) DO UPDATE SET v = excluded.v"
                )
            }
            14 => match rng.below(2) {
                0 => {
                    let (a, b) = (place(&mut rng), label(&mut rng));
                    format!("UPDATE OR IGNORE w SET b = {b} WHERE a = {a}")
                }
                _ => format!("DELETE FROM w WHERE b = {}", label(&mut rng)),
            },
            _ => {
                if hub.is_empty() {
                    continue;
                }
                let n = 1 + rng.below(hub.len() as u64) as usize;
                let mut taken: Vec<Change> = (0..n)
                    .map(|_| hub[rng.below(hub.len() as u64) as usize].clone())
                    .collect();
                for i in (1..taken.len()).rev() {
                    taken.swap(i, rng.below(i as u64 + 1) as usize);
                }
                log.0.push(format!("r{me} applies {} changes", taken.len()));
                let before = held_texts(&mut peers[me]).await;
                let expected = unsendable(&mut peers[me]).await;
                let applied = peers[me].apply(&taken).await;
                let after = held_texts(&mut peers[me]).await;
                for held in &before {
                    assert!(after.contains(held), "an apply lost a held write: {held}");
                }
                let reported: BTreeSet<(String, String)> = applied
                    .unsendable
                    .iter()
                    .map(|u| (u.collection.clone(), hex(&u.key_bytes)))
                    .collect();
                assert_eq!(reported, expected, "{:?}", applied.unsendable);
                let wrong = sendable_rows_differ(&mut peers[me]).await;
                assert!(
                    wrong.is_empty(),
                    "r{me} after the apply:\n{}",
                    wrong.join("\n")
                );
                continue;
            }
        };
        log.0.push(format!("r{me} {sql}"));
        peers[me].run(&sql).await;
    }
    for (me, p) in peers.iter_mut().enumerate() {
        for f in ["a", "b", "n"] {
            p.run(&format!(
                "UPDATE t SET {f} = 'r{me}:fix-' || id WHERE hex({f}) LIKE 'FF%'"
            ))
            .await;
        }
        p.run(&format!(
            "UPDATE u SET v = 'r{me}:fixv' WHERE hex(v) LIKE 'FF%'"
        ))
        .await;
        p.run(&format!(
            "UPDATE u SET k = 'r{me}:fixk-' || rowid WHERE {BAD_KEY}"
        ))
        .await;
        p.run(&format!(
            "UPDATE w SET v = 'r{me}:fixv' WHERE hex(v) LIKE 'FF%'"
        ))
        .await;
        assert!(unsendable(p).await.is_empty());
    }
    log.0
        .push("everything that could not be sent rewritten".into());
    settle(&mut peers, &mut hub).await;
    for p in peers.iter_mut() {
        assert_eq!(
            p.replica.uncollected_rows(&mut p.conn, 100).await.unwrap(),
            0
        );
        let collected = p.replica.collect_reported(&mut p.conn).await.unwrap();
        assert!(collected.unsendable.is_empty(), "{collected:?}");
    }
    same_everywhere(
        &mut peers,
        "SELECT COALESCE(a, '-') || ' ' || COALESCE(b, '-') || ' ' || COALESCE(n, '-')
           FROM t ORDER BY 1",
    )
    .await;
    same_everywhere(
        &mut peers,
        "SELECT typeof(k) || ' ' || hex(CAST(json_array(k) AS BLOB)) || ' ' || COALESCE(v, '-')
           FROM u ORDER BY 1",
    )
    .await;
    same_everywhere(
        &mut peers,
        "SELECT hex(CAST(json_array(a, b) AS BLOB)) || ' ' || COALESCE(v, '-') FROM w ORDER BY 1",
    )
    .await;
}

/// A repair can restore exactly what was collected before a period with invalid text.
/// The row clears its mark without needing another write, even on a second repair.
#[tokio::test]
async fn repairing_text_back_to_the_recorded_value_owes_no_change() {
    for steps in [false, true] {
        let mut p = Peer::new(SCHEMA, registry(false)).await;
        let mut hub = Vec::new();
        let mut log = Log(Vec::new());
        p.run("INSERT INTO u VALUES ('k', 'old')").await;
        push(&mut p, 0, &mut hub, &mut log, steps).await;
        for (repair, sent) in [("first", 1), ("first", 0), ("second", 1)] {
            let at = hub.len();
            p.run("UPDATE u SET v = CAST(x'ff41' AS TEXT)").await;
            push(&mut p, 0, &mut hub, &mut log, steps).await;
            assert_eq!(hub.len(), at);
            p.run(&format!("UPDATE u SET v = '{repair}'")).await;
            push(&mut p, 0, &mut hub, &mut log, steps).await;
            assert_eq!(hub.len() - at, sent);
            if sent == 1 {
                assert_eq!(hub[at].field, "v");
                assert_eq!(hub[at].value, Value::Text(repair.into()));
            }
            assert_eq!(
                p.replica.uncollected_rows(&mut p.conn, 10).await.unwrap(),
                0
            );
        }
    }
}

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

#[tokio::test]
async fn nothing_that_cannot_be_sent_leaves_and_all_converge_once_it_is_rewritten() {
    let start = env("FONGO_UNSENT_SEED", 1);
    let ops = env("FONGO_UNSENT_OPS", 120) as usize;
    for seed in start..start + env("FONGO_UNSENT_CASES", 12) {
        case(seed, ops).await;
    }
}
