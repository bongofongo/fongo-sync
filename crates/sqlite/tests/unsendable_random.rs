//! Three replicas writing, at random, values that can be sent and values that cannot: text that
//! is not UTF-8 in fields, in an identity column and in natural keys, and reals in natural keys
//! that the key recorded does not carry. Changes are delivered in part, out of order and more
//! than once, while each replica reopens, mends some of its rows and deletes others. Nothing
//! that cannot be sent as written ever leaves; every collect reports exactly the rows the
//! database holds that cannot be sent; an apply keeps each of them as written; and once every
//! such value is rewritten, all converge on what the model shows.
//!
//! `FONGO_UNSENT_CASES` sets how many seeds run, `FONGO_UNSENT_SEED` the first, and
//! `FONGO_UNSENT_OPS` the operations in each.

mod support;

use std::collections::BTreeSet;

use fongo_sync_sqlite::core::{Change, Value};
use fongo_sync_sqlite::{Collection, Registry, Unsent};
use support::peer::{Peer, same_everywhere, settle};

const SCHEMA: &[&str] = &[
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT, n TEXT)",
    "CREATE TABLE u (k NOT NULL PRIMARY KEY, v TEXT)",
];

fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("t", "t", "id")
            .field("a")
            .field("b")
            .field("n")
            .identity(&["n"]),
        Collection::natural("u", "u", &["k"]).field("k").field("v"),
    ])
    .unwrap()
}

/// Keys written to `u`: text, reals every SQLite records as they are, reals some or none
/// record so, and text that is not UTF-8.
const KEYS: &[&str] = &[
    "'k0'",
    "'k1'",
    "'k2'",
    "0.5",
    "-2.0",
    "1e15",
    "1.0 / 3",
    "0.1 + 0.2",
    "1.7976931348623157e308",
    "9e999",
    "-9e999",
    "CAST(x'ff6b30' AS TEXT)",
    "CAST(x'fe6b30' AS TEXT)",
];

/// The rows of `u` whose key cannot be sent as written, whatever SQLite is linked.
const BAD_KEY: &str = "(hex(k) LIKE 'FF%' OR hex(k) LIKE 'FE%'
    OR (typeof(k) = 'real'
        AND (NOT COALESCE(json_extract(json_array(k), '$[0]') = k, 0) OR abs(k) >= 9e999)))";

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

/// The rows `p` holds that cannot be sent as written: of `t` by key, of `u` by the bytes of the
/// key recorded, in hex.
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
    rows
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
         SELECT hex(k) FROM u WHERE hex(k) LIKE 'FF%' OR hex(k) LIKE 'FE%'",
    )
    .await
}

/// Collects and sends what `p` has. Nothing sent is a value that cannot be sent, and the collect
/// reports the rows that cannot be, each once.
async fn push(p: &mut Peer, me: usize, hub: &mut Vec<Change>, log: &mut Log) {
    let expected = unsendable(p).await;
    // The check that everything written was sent does not know of rows held.
    p.checking = expected.is_empty();
    let sent = p.push(hub).await;
    p.checking = true;
    p.midway().await;
    log.0.push(format!("r{me} sent {}", sent.len()));
    for change in &sent {
        match &change.value {
            Value::Text(text) => assert!(!text.contains('\u{fffd}'), "sent altered: {change:?}"),
            Value::Real(real) => assert!(real.is_finite(), "sent: {change:?}"),
            _ => {}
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
            Unsent::InexactKey => u.collection == "u",
            _ => false,
        };
        assert!(fits, "{u:?}");
    }
}

async fn case(seed: u64, ops: usize) {
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut log = Log(vec![format!("seed {seed}")]);
    let mut peers = Vec::new();
    for _ in 0..3 {
        peers.push(Peer::new(SCHEMA, registry()).await);
    }
    let mut hub: Vec<Change> = Vec::new();
    let mut seq = 0u64;
    for _ in 0..ops {
        let me = rng.below(3) as usize;
        push(&mut peers[me], me, &mut hub, &mut log).await;
        let ids = peers[me].lines("SELECT CAST(id AS TEXT) FROM t").await;
        let pick = |rng: &mut Rng| ids[rng.below(ids.len() as u64) as usize].clone();
        let key = |rng: &mut Rng| KEYS[rng.below(KEYS.len() as u64) as usize];
        let sql = match rng.below(16) {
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
