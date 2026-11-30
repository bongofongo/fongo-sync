//! Three replicas whose databases record one limit on envelopes, writing long and short values
//! at random, delivered in part, out of order and more than once, while each reopens (installing
//! with a replica that sets no limit of its own), declares rows the same and merges rows found one
//! by an identity. Notes, with a file each, name the rows of `t` under a foreign key, and move
//! between them. No long value and no part of a write held back for its size ever leaves, and no
//! write to a note waiting behind a held row is lost to an apply; once every long value is
//! shortened, all converge.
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
    "CREATE TABLE w (
        id INTEGER PRIMARY KEY,
        t_id INTEGER REFERENCES t(id) ON DELETE CASCADE,
        body TEXT,
        f BLOB)",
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
        Collection::minted("w", "w", "id")
            .owner("t_id", "t")
            .field("body")
            .file("f"),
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
/// showed before the collect that the log does not hold already.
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
    let logged: std::collections::BTreeSet<String> = hub
        .iter()
        .filter_map(|ch| match &ch.value {
            Value::Text(t) => Some(t.clone()),
            _ => None,
        })
        .collect();
    let sent = p.push(hub).await;
    log.0.push(format!("r{me} sent {}", sent.len()));
    let mine = format!("r{me}:");
    for ch in &sent {
        assert!(!is_long(&ch.value), "long value sent: {}", ch.field);
        // Every value written to `a`, `b` and `c` is unique and names its writer, so a value
        // another peer wrote that the log holds was received, and a row of the same identity may
        // send it again with its own set; any other value a held row showed is its own write.
        if let Value::Text(t) = &ch.value
            && ch.field != "n"
            && !(logged.contains(t) && !t.starts_with(&mine))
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

/// Each note `p` shows that names a row of `t` holding a long value and never collected, so that
/// the note's write waits behind it, with the note's entity if it has one.
async fn waiting_notes(p: &mut Peer) -> Vec<(String, Option<Gid>)> {
    let rows = p
        .lines(
            "SELECT CAST(w.id AS TEXT) || char(9) || CAST(t.id AS TEXT) || char(9) || COALESCE(w.body, '')
               FROM w JOIN t ON t.id = w.t_id
              WHERE length(t.a) > 300 OR length(t.b) > 300 OR length(t.c) > 300",
        )
        .await;
    let mut out = Vec::new();
    for row in rows {
        let mut parts = row.splitn(3, '\t');
        let (w, t, body) = (
            parts.next().unwrap(),
            parts.next().unwrap(),
            parts.next().unwrap(),
        );
        let held = p
            .replica
            .gid_for_key(&mut p.conn, "t", &format!("[{t}]"))
            .await
            .unwrap()
            .is_none();
        if held && !body.is_empty() {
            let gid = p
                .replica
                .gid_for_key(&mut p.conn, "w", &format!("[{w}]"))
                .await
                .unwrap();
            out.push((body.to_string(), gid));
        }
    }
    out
}

/// Requires each note of `before` to show its write still, unless its record is gone.
async fn notes_kept(p: &mut Peer, before: &[(String, Option<Gid>)]) {
    for (body, gid) in before {
        let shown = p
            .lines(&format!("SELECT 'shown' FROM w WHERE body = '{body}'"))
            .await;
        if shown.is_empty() {
            let gone = match gid {
                Some(gid) => p
                    .replica
                    .group_of(&mut p.conn, "w", *gid)
                    .await
                    .unwrap()
                    .1
                    .is_none(),
                None => false,
            };
            assert!(
                gone,
                "an apply lost the write of a note waiting behind a held row"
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
        match rng.below(17) {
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
            14 | 15 if !ids.is_empty() => {
                // Half the time onto a row holding a long value, so that notes wait behind it.
                let long = peers[me]
                    .lines(
                        "SELECT CAST(id AS TEXT) FROM t
                          WHERE length(a) > 300 OR length(b) > 300 OR length(c) > 300",
                    )
                    .await;
                let t = if !long.is_empty() && rng.below(2) == 0 {
                    long[rng.below(long.len() as u64) as usize].parse().unwrap()
                } else {
                    pick(&mut rng)
                };
                let body = text(&mut rng, me, &mut seq, 0);
                let file: String = fongo_sync_protocol::FileRef::of(body.as_bytes())
                    .encode()
                    .iter()
                    .map(|b| format!("{b:02X}"))
                    .collect();
                let notes = peers[me].lines("SELECT CAST(id AS TEXT) FROM w").await;
                let sql = if notes.is_empty() || rng.below(2) == 0 {
                    format!("INSERT INTO w (t_id, body, f) VALUES ({t}, '{body}', X'{file}')")
                } else {
                    let w = &notes[rng.below(notes.len() as u64) as usize];
                    format!(
                        "UPDATE w SET t_id = {t}, body = '{body}', f = X'{file}' WHERE id = {w}"
                    )
                };
                log.0.push(format!("r{me} {sql}"));
                peers[me].run(&sql).await;
            }
            16 => {}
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
                let notes = waiting_notes(&mut peers[me]).await;
                peers[me].apply(&taken).await;
                kept(&mut peers[me], &before, "an apply").await;
                notes_kept(&mut peers[me], &notes).await;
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
    same_everywhere(
        &mut peers,
        "SELECT COALESCE(t.a, '-') || ' ' || w.body || ' ' || hex(w.f)
           FROM w LEFT JOIN t ON t.id = w.t_id ORDER BY 1",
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
    let ops = env("FONGO_LIMIT_OPS", 120) as usize;
    for seed in start..start + env("FONGO_LIMIT_CASES", 30) {
        case(seed, ops).await;
    }
}
