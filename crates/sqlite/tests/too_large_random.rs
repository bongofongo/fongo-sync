//! Three replicas whose databases record one limit on envelopes, writing long and short values
//! at random, delivered in part, out of order and more than once, while each reopens (installing
//! with a replica that sets no limit of its own), declares rows the same and merges rows found one
//! by an identity. No long value and no part of a write held back for its size ever leaves; once
//! every long value is shortened, all converge on the model's view.
//!
//! `FONGO_LIMIT_CASES` sets how many seeds run, `FONGO_LIMIT_SEED` the first, and
//! `FONGO_LIMIT_OPS` the operations in each.

mod support;

use fongo_sync_sqlite::core::{Change, Gid, Value};
use fongo_sync_sqlite::{Collection, Error, Registry};
use support::peer::{Peer, same_everywhere, settle};

const SCHEMA: &[&str] = &[
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT, n TEXT)",
    "CREATE TABLE u (k TEXT PRIMARY KEY NOT NULL, v TEXT)",
];

const MAX: u64 = 400;

fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("t", "t", "id")
            .field("a")
            .field("b")
            .field("c")
            .field("n")
            .together(&["b", "c"])
            .identity(&["n"]),
        Collection::natural("u", "u", &["k"]).field("k").field("v"),
    ])
    .unwrap()
}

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

fn is_long(value: &Value) -> bool {
    matches!(value, Value::Text(t) if t.len() > 300)
}

/// A value written by replica `me`, long one time in a hundred by `long`.
fn text(rng: &mut Rng, me: usize, seq: &mut u64, long: u64) -> String {
    *seq += 1;
    if rng.below(100) < long {
        format!("r{me}:{seq}:{}", "x".repeat(450))
    } else {
        format!("r{me}:{seq}")
    }
}

/// Collects and sends what `p` has; no long value leaves, nor any value a row holding a long one
/// showed before the collect.
async fn push(p: &mut Peer, me: usize, hub: &mut Vec<Change>, log: &mut Log) {
    let held = p
        .lines(
            "SELECT a || char(9) || b || char(9) || c || char(9) || n FROM (
                SELECT COALESCE(a, '') AS a, COALESCE(b, '') AS b, COALESCE(c, '') AS c,
                       COALESCE(n, '') AS n FROM t
                 WHERE length(a) > 300 OR length(b) > 300 OR length(c) > 300 OR length(n) > 300)",
        )
        .await
        .join("\t");
    let held: Vec<&str> = held.split('\t').filter(|v| !v.is_empty()).collect();
    let sent = p.push(hub).await;
    log.0.push(format!("r{me} sent {}", sent.len()));
    for ch in &sent {
        assert!(!is_long(&ch.value), "long value sent: {}", ch.field);
        // Every value written to `a`, `b` and `c` is unique, so one a held row showed is that
        // row's own.
        if let Value::Text(t) = &ch.value
            && ch.field != "n"
        {
            assert!(
                !held.contains(&t.as_str()),
                "part of a held row sent: {ch:?}"
            );
        }
    }
}

/// Each long value `p` shows in a row of an entity collected before, with that entity.
async fn long_values(p: &mut Peer) -> Vec<(String, Gid)> {
    let mut out = Vec::new();
    for f in ["a", "b", "c"] {
        let rows = p
            .lines(&format!(
                "SELECT CAST(id AS TEXT) || char(9) || {f} FROM t WHERE length({f}) > 300"
            ))
            .await;
        for row in rows {
            let (id, value) = row.split_once('\t').unwrap();
            let gid = p
                .replica
                .gid_for_key(&mut p.conn, "t", &format!("[{id}]"))
                .await
                .unwrap();
            if let Some(gid) = gid {
                out.push((value.to_string(), gid));
            }
        }
    }
    out
}

/// Requires every long value of `before` to be shown still, unless its record is gone: a write
/// held back for its size is lost only with its record, never to a merge or a declaration.
async fn kept(p: &mut Peer, before: &[(String, Gid)], what: &str) {
    for (value, gid) in before {
        let shown = p
            .lines(&format!(
                "SELECT 'shown' FROM t WHERE a = '{value}' OR b = '{value}' OR c = '{value}'"
            ))
            .await;
        if shown.is_empty() {
            let (_, row) = p.replica.group_of(&mut p.conn, "t", *gid).await.unwrap();
            assert!(
                row.is_none(),
                "{what} lost a held write of a record still shown"
            );
        }
    }
}

async fn case(seed: u64, ops: usize) {
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut log = Log(vec![format!("seed {seed}")]);
    let mut peers = Vec::new();
    for _ in 0..3 {
        let mut p = Peer::new(SCHEMA, registry()).await;
        p.checking = false;
        p.replica
            .record_max_envelope(&mut p.conn, Some(MAX))
            .await
            .unwrap();
        peers.push(p);
    }
    let mut hub: Vec<Change> = Vec::new();
    let mut seq = 0u64;
    for _ in 0..ops {
        let me = rng.below(3) as usize;
        push(&mut peers[me], me, &mut hub, &mut log).await;
        let ids: Vec<i64> = peers[me]
            .lines("SELECT CAST(id AS TEXT) FROM t")
            .await
            .iter()
            .map(|id| id.parse().unwrap())
            .collect();
        let pick = |rng: &mut Rng| ids[rng.below(ids.len() as u64) as usize];
        match rng.below(14) {
            0..=2 => {
                let (a, b, c) = (
                    text(&mut rng, me, &mut seq, 25),
                    text(&mut rng, me, &mut seq, 25),
                    text(&mut rng, me, &mut seq, 25),
                );
                let n = match rng.below(4) {
                    0 => "NULL".to_string(),
                    k => format!("'n{k}'"),
                };
                let sql = format!("INSERT INTO t (a, b, c, n) VALUES ('{a}', '{b}', '{c}', {n})");
                log.0
                    .push(format!("r{me} {}", sql.replace(&"x".repeat(450), "<LONG>")));
                peers[me].run(&sql).await;
            }
            3..=5 if !ids.is_empty() => {
                let id = pick(&mut rng);
                let f = ["a", "b", "c", "n"][rng.below(4) as usize];
                let v = if f == "n" {
                    format!("n{}", rng.below(3))
                } else {
                    text(&mut rng, me, &mut seq, 35)
                };
                let sql = format!("UPDATE t SET {f} = '{v}' WHERE id = {id}");
                log.0
                    .push(format!("r{me} {}", sql.replace(&"x".repeat(450), "<LONG>")));
                peers[me].run(&sql).await;
            }
            6 if !ids.is_empty() => {
                let id = pick(&mut rng);
                log.0.push(format!("r{me} delete t[{id}]"));
                peers[me]
                    .run(&format!("DELETE FROM t WHERE id = {id}"))
                    .await;
            }
            7 => {
                let k = if rng.below(10) == 0 {
                    text(&mut rng, me, &mut seq, 100)
                } else {
                    format!("k{}", rng.below(4))
                };
                let v = text(&mut rng, me, &mut seq, 25);
                let sql = format!("INSERT OR REPLACE INTO u (k, v) VALUES ('{k}', '{v}')");
                log.0
                    .push(format!("r{me} {}", sql.replace(&"x".repeat(450), "<LONG>")));
                peers[me].run(&sql).await;
            }
            8 if ids.len() > 1 => {
                let (keep, fold) = (pick(&mut rng), pick(&mut rng));
                let before = long_values(&mut peers[me]).await;
                let declared = peers[me].declare("t", keep, fold).await;
                kept(&mut peers[me], &before, "a declaration").await;
                log.0.push(format!(
                    "r{me} declare t[{keep}] t[{fold}]: {:?}",
                    declared.as_ref().map(|d| d.kept.clone())
                ));
                match declared {
                    Ok(_) | Err(Error::Refused(_)) => {}
                    Err(e) => panic!("{e}"),
                }
            }
            9 => {
                log.0.push(format!("r{me} reopens"));
                peers[me].install().await;
            }
            10..=11 => {}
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
                let before = long_values(&mut peers[me]).await;
                peers[me].apply(&taken).await;
                kept(&mut peers[me], &before, "an apply").await;
            }
        }
    }
    for (me, p) in peers.iter_mut().enumerate() {
        for f in ["a", "b", "c", "n"] {
            p.run(&format!(
                "UPDATE t SET {f} = 'r{me}:fix-' || hex(randomblob(4)) WHERE length({f}) > 300"
            ))
            .await;
        }
        p.run(&format!(
            "UPDATE u SET v = 'r{me}:fixv' WHERE length(v) > 300"
        ))
        .await;
        p.run(&format!(
            "UPDATE u SET k = 'r{me}:fixk-' || rowid WHERE length(k) > 300"
        ))
        .await;
    }
    log.0.push("every long value shortened".into());
    settle(&mut peers, &mut hub).await;
    assert!(hub.iter().all(|ch| !is_long(&ch.value)));
    for p in peers.iter_mut() {
        assert_eq!(
            p.replica.uncollected_rows(&mut p.conn, 100).await.unwrap(),
            0
        );
    }
    same_everywhere(
        &mut peers,
        "SELECT COALESCE(a, '-') || ' ' || COALESCE(b, '-') || ' ' || COALESCE(c, '-')
                || ' ' || COALESCE(n, '-') FROM t ORDER BY 1",
    )
    .await;
    same_everywhere(
        &mut peers,
        "SELECT k || ' ' || COALESCE(v, '-') FROM u ORDER BY 1",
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
async fn nothing_held_for_its_size_leaves_and_all_converge_once_it_fits() {
    let start = env("FONGO_LIMIT_SEED", 1);
    let ops = env("FONGO_LIMIT_OPS", 40) as usize;
    for seed in start..start + env("FONGO_LIMIT_CASES", 60) {
        case(seed, ops).await;
    }
}
