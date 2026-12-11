//! Rows of a natural collection moved among keys other rows hold, held or left, against
//! removals of those keys made elsewhere. A row the writer holds at a key it was not last
//! collected at is a new record there, and must outlast whatever another replica did to the
//! record that key named before; every replica is checked against the model on the way. The
//! cases are drawn from seeds in order, a fixed run unless `MOVED_KEYS_SEED` names the first;
//! `MOVED_KEYS_CASES` sets how many each test runs, and `make deep` runs thousands.

mod support;

use std::collections::BTreeMap;

use fongo_sync_sqlite::core::{Change, Value};
use fongo_sync_sqlite::{Collection, Registry, Resume};
use support::Counted;
use support::peer::{Peer, same_everywhere, settle};
use support::world::World;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

const SCHEMAS: [&str; 3] = [
    "CREATE TABLE t (k INTEGER NOT NULL, n INTEGER, note TEXT, UNIQUE (k))",
    "CREATE TABLE t (k INTEGER NOT NULL PRIMARY KEY, n INTEGER, note TEXT) WITHOUT ROWID",
    "CREATE TABLE t (k INTEGER NOT NULL PRIMARY KEY, n INTEGER, note TEXT)",
];

fn reg() -> Registry {
    Registry::new(vec![
        Collection::natural("t", "t", &["k"])
            .field("k")
            .field("n")
            .field("note"),
    ])
    .unwrap()
}

/// A row of the writer's: the key it was last collected at, if any, and its `n`.
#[derive(Clone, Debug)]
struct Tracked {
    home: Option<i64>,
    n: i64,
}

async fn table(p: &mut Peer) -> BTreeMap<i64, i64> {
    let rows: Vec<(i64, Option<i64>)> = sqlx::query_as("SELECT k, n FROM t ORDER BY k")
        .fetch_all(&mut p.conn)
        .await
        .unwrap();
    rows.into_iter()
        .map(|(k, n)| (k, n.unwrap_or(-1)))
        .collect()
}

async fn marked(p: &mut Peer, k: i64) -> bool {
    let c: i64 = sqlx::query_scalar("SELECT count(*) FROM fongo_dirty WHERE key = ?")
        .bind(format!("[{k}]"))
        .fetch_one(&mut p.conn)
        .await
        .unwrap();
    c > 0
}

async fn after_collect(p: &mut Peer, state: &mut BTreeMap<i64, Tracked>) {
    let keys: Vec<i64> = state.keys().copied().collect();
    for k in keys {
        if !marked(p, k).await {
            state.get_mut(&k).unwrap().home = Some(k);
        } else if let Some(h) = state[&k].home
            && h != k
            && !marked(p, h).await
        {
            state.get_mut(&k).unwrap().home = None;
        }
    }
}

async fn push(p: &mut Peer, hub: &mut Vec<Change>) {
    p.writes.before(&mut p.conn, &p.replica, &p.taken).await;
    p.replica.collect(&mut p.conn).await.unwrap();
    p.writes.after(&mut p.conn, &p.replica).await;
    let outbox = p.replica.outbox(&mut p.conn, u32::MAX).await.unwrap();
    let _ = p
        .writes
        .unwritten(&mut p.conn, &p.replica, &p.taken, &outbox.changes)
        .await;
    hub.extend(outbox.changes.iter().cloned());
    p.taken.extend(outbox.changes.iter().cloned());
    p.replica
        .acknowledge(&mut p.conn, outbox.through)
        .await
        .unwrap();
    p.midway().await;
}

async fn step(p: &mut Peer, rows: usize) {
    let seen = support::seen(&mut p.conn, &p.replica, &p.taken).await;
    p.writes.before(&mut p.conn, &p.replica, &seen).await;
    let replica = p.replica.clone();
    let step = replica
        .collect_step(&mut p.conn, rows)
        .await
        .counted()
        .unwrap();
    p.writes.touched(&step.touched);
    if step.more {
        p.writes.after_step(&mut p.conn, &p.replica).await;
    } else {
        p.writes.after(&mut p.conn, &p.replica).await;
    }
    p.midway().await;
}

const KEYS: u64 = 5;

struct Catch<F>(std::pin::Pin<Box<F>>);
impl<F: std::future::Future> std::future::Future for Catch<F> {
    type Output = Result<F::Output, Box<dyn std::any::Any + Send>>;
    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let inner = &mut self.0;
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| inner.as_mut().poll(cx))) {
            Ok(std::task::Poll::Ready(v)) => std::task::Poll::Ready(Ok(v)),
            Ok(std::task::Poll::Pending) => std::task::Poll::Pending,
            Err(e) => std::task::Poll::Ready(Err(e)),
        }
    }
}

/// One case. Three replicas hold a few rows of a table keyed by `k`; two of them delete, edit,
/// insert and move rows and send; the first then moves its rows among the keys, straight and
/// through the rowid, with edits, rollbacks, deletes, inserts, collects whole and by one row,
/// partial pulls and, with `suspend`, moves made while capture is off. Every row it holds at
/// the end at a key it was not last collected at must be on every replica once all is
/// exchanged, whatever the others removed: such a row is a new record there.
async fn one(seed: u64, schema: usize, suspend: bool, checking: bool) -> Result<(), String> {
    let dense = seed % 2 == 1;
    let mut rng = Rng(seed.wrapping_mul(0x9E3779B97F4A7C15) | 1);
    let world = World::new(seed);
    let mut hub: Vec<Change> = Vec::new();
    let schema_sql = [SCHEMAS[schema]];
    let mut peers = Vec::new();
    for i in 0..3 {
        peers.push(Peer::in_world(&world, i, &schema_sql, reg()).await);
    }
    let mut log = Vec::new();
    let mut n_next = 100;
    for k in 1..=KEYS as i64 {
        if (dense && k <= 3) || (!dense && rng.below(3) != 0) {
            peers[0]
                .run(&format!("INSERT INTO t (k, n) VALUES ({k}, {k})"))
                .await;
        }
    }
    settle(&mut peers, &mut hub).await;
    world.later(5);
    for (who, peer) in peers.iter_mut().enumerate().skip(1) {
        for _ in 0..rng.below(4) {
            let k = 1 + rng.below(KEYS) as i64;
            let sql = match if dense {
                rng.below(7) % 5
            } else {
                rng.below(5)
            } {
                0 | 1 => format!("DELETE FROM t WHERE k = {k}"),
                2 => format!("UPDATE t SET note = 'r{who}' WHERE k = {k}"),
                3 => format!("INSERT OR IGNORE INTO t (k, n) VALUES ({k}, {})", 50 + k),
                _ => {
                    let to = 1 + rng.below(KEYS) as i64;
                    format!("UPDATE OR IGNORE t SET k = {to} WHERE k = {k}")
                }
            };
            log.push(format!("peer{who}: {sql}"));
            peer.run(&sql).await;
        }
        push(peer, &mut hub).await;
        world.later(5);
    }
    world.later(5);
    peers[0].checking = checking;
    let mut state: BTreeMap<i64, Tracked> = table(&mut peers[0])
        .await
        .into_iter()
        .map(|(k, n)| (k, Tracked { home: Some(k), n }))
        .collect();
    let mut oracle = true;
    let ops = 2 + rng.below(9);
    for _ in 0..ops {
        world.later(1);
        let pick = if dense {
            let p = rng.below(30);
            if p >= 20 { p % 9 } else { p }
        } else {
            rng.below(20)
        };
        match pick {
            0..=8 => {
                let from = 1 + rng.below(KEYS) as i64;
                let to = 1 + rng.below(KEYS) as i64;
                if !state.contains_key(&from) || state.contains_key(&to) || from == to {
                    continue;
                }
                let edit = rng.below(4) == 0;
                let how = rng.below(4);
                let key = if schema == 2 && how == 0 {
                    "rowid"
                } else {
                    "k"
                };
                let sql = if edit {
                    n_next += 1;
                    format!("UPDATE t SET {key} = {to}, n = {n_next} WHERE k = {from}")
                } else {
                    format!("UPDATE t SET {key} = {to} WHERE k = {from}")
                };
                let rolled = rng.below(8) == 0;
                if rolled {
                    log.push(format!("peer0: BEGIN; {sql}; ROLLBACK"));
                    peers[0].run("BEGIN").await;
                    peers[0].run(&sql).await;
                    peers[0].run("ROLLBACK").await;
                    if edit {
                        n_next -= 1;
                    }
                    continue;
                }
                log.push(format!("peer0: {sql}"));
                peers[0].run(&sql).await;
                let mut row = state.remove(&from).unwrap();
                if edit {
                    row.n = n_next;
                }
                state.insert(to, row);
            }
            9 | 10 => {
                let k = 1 + rng.below(KEYS) as i64;
                if state.contains_key(&k) {
                    let sql = format!("DELETE FROM t WHERE k = {k}");
                    log.push(format!("peer0: {sql}"));
                    peers[0].run(&sql).await;
                    state.remove(&k);
                }
            }
            11 | 12 => {
                let k = 1 + rng.below(KEYS) as i64;
                if let std::collections::btree_map::Entry::Vacant(free) = state.entry(k) {
                    n_next += 1;
                    let sql = format!("INSERT INTO t (k, n) VALUES ({k}, {n_next})");
                    log.push(format!("peer0: {sql}"));
                    peers[0].run(&sql).await;
                    free.insert(Tracked {
                        home: None,
                        n: n_next,
                    });
                }
            }
            13 => {
                let k = 1 + rng.below(KEYS) as i64;
                if state.contains_key(&k) {
                    n_next += 1;
                    let sql = format!("UPDATE t SET n = {n_next} WHERE k = {k}");
                    log.push(format!("peer0: {sql}"));
                    peers[0].run(&sql).await;
                    state.get_mut(&k).unwrap().n = n_next;
                }
            }
            14 | 15 => {
                log.push("peer0: collect_step(1)".into());
                step(&mut peers[0], 1).await;
                after_collect(&mut peers[0], &mut state).await;
            }
            16 => {
                log.push("peer0: collect+push".into());
                push(&mut peers[0], &mut hub).await;
                after_collect(&mut peers[0], &mut state).await;
            }
            17 => {
                let cursor = peers[0].cursor;
                if cursor >= hub.len() {
                    continue;
                }
                let upto = cursor + 1 + rng.below((hub.len() - cursor) as u64) as usize;
                log.push(format!("peer0: pull {cursor}..{upto}"));
                let fresh: Vec<(i64, i64)> = state
                    .iter()
                    .filter(|(k, r)| r.home != Some(**k))
                    .map(|(k, r)| (*k, r.n))
                    .collect();
                let batch = hub[cursor..upto].to_vec();
                peers[0].apply(&batch).await;
                peers[0].cursor = upto;
                let now = table(&mut peers[0]).await;
                if oracle {
                    for (k, n) in fresh {
                        if now.get(&k) != Some(&n) {
                            return Err(format!(
                                "seed {seed} schema {schema}: after an apply the writer lost its own row {k} n={n}; has {now:?}\n{}",
                                log.join("\n")
                            ));
                        }
                    }
                }
                state = now
                    .into_iter()
                    .map(|(k, n)| (k, Tracked { home: Some(k), n }))
                    .collect();
            }
            _ => {
                if !suspend {
                    continue;
                }
                oracle = false;
                log.push("peer0: suspend".into());
                peers[0].suspend().await;
                for _ in 0..1 + rng.below(3) {
                    let from = 1 + rng.below(KEYS) as i64;
                    let to = 1 + rng.below(KEYS) as i64;
                    if !state.contains_key(&from) || state.contains_key(&to) || from == to {
                        continue;
                    }
                    let sql = format!("UPDATE t SET k = {to} WHERE k = {from}");
                    log.push(format!("peer0: {sql}"));
                    peers[0].run(&sql).await;
                    let row = state.remove(&from).unwrap();
                    state.insert(to, row);
                }
                log.push("peer0: resume".into());
                peers[0].resume(Resume::Send).await;
            }
        }
    }
    let fresh: Vec<(i64, i64)> = state
        .iter()
        .filter(|(k, r)| r.home != Some(**k))
        .map(|(k, r)| (*k, r.n))
        .collect();
    let written = table(&mut peers[0]).await;
    let expected: BTreeMap<i64, i64> = state.iter().map(|(k, r)| (*k, r.n)).collect();
    assert_eq!(
        written, expected,
        "the test lost track of the rows, seed {seed}"
    );
    push(&mut peers[0], &mut hub).await;
    // The third replica takes everything out of order and more than once.
    let mut shuffled = hub.clone();
    for i in (1..shuffled.len()).rev() {
        let j = rng.below(i as u64 + 1) as usize;
        shuffled.swap(i, j);
    }
    let half = shuffled.len() / 2;
    let first = shuffled[..half].to_vec();
    peers[2].checking = false;
    peers[2].apply(&first).await;
    peers[2].apply(&shuffled).await;
    peers[2].apply(&first).await;
    peers[2].cursor = hub.len();
    peers[2].checking = true;
    peers[0].checking = false;
    let caught = Catch(Box::pin(async {
        settle(&mut peers, &mut hub).await;
        same_everywhere(
            &mut peers,
            "SELECT k || ' ' || COALESCE(n, -1) FROM t ORDER BY 1",
        )
        .await
    }));
    let shown = match caught.await {
        Ok(s) => s,
        Err(e) => {
            let msg = e
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string()))
                .unwrap_or_default();
            return Err(format!(
                "seed {seed} schema {schema}: settle/model: {msg}\n{}",
                log.join("\n")
            ));
        }
    };
    if oracle {
        for (k, n) in &fresh {
            let line = format!("{k} {n}");
            if !shown.contains(&line) {
                return Err(format!(
                    "seed {seed} schema {schema}: LOST: the writer put {line} there (wrote {written:?}), all show {shown:?}\n{}",
                    log.join("\n")
                ));
            }
        }
    }
    Ok(())
}

async fn sweep(schema: usize, suspend: bool, checking: bool, base: u64) {
    let number = |name: &str| std::env::var(name).ok().and_then(|s| s.parse::<u64>().ok());
    let cases = number("MOVED_KEYS_CASES").unwrap_or(60);
    let first = number("MOVED_KEYS_SEED").unwrap_or(0).wrapping_add(base);
    let mut failures = Vec::new();
    for case in 0..cases {
        if let Err(e) = one(first.wrapping_add(case), schema, suspend, checking).await {
            failures.push(e);
            if failures.len() >= 4 {
                break;
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} failures:\n\n{}",
        failures.len(),
        failures.join("\n\n")
    );
}

#[tokio::test]
async fn rows_moved_under_a_unique_index_stay_where_the_writer_put_them() {
    sweep(0, false, false, 1).await;
}

#[tokio::test]
async fn rows_moved_in_a_table_without_rowid_stay_where_the_writer_put_them() {
    sweep(1, false, false, 10_001).await;
}

#[tokio::test]
async fn rows_moved_by_key_or_rowid_stay_where_the_writer_put_them() {
    sweep(2, false, false, 20_001).await;
}

#[tokio::test]
async fn rows_moved_while_capture_is_off_converge() {
    sweep(0, true, false, 30_001).await;
}

#[tokio::test]
async fn rows_moved_agree_with_the_model_after_every_step() {
    sweep(0, false, true, 40_001).await;
}

/// A row written where it stands, never moved, keeps its record under every schema: an edit
/// sends only the field it changed, and a write that changes nothing sends nothing, rather than
/// the row taken for one removed and made again.
#[tokio::test]
async fn a_row_written_where_it_stands_sends_only_what_changed() {
    for schema in SCHEMAS {
        let mut p = Peer::new(&[schema], reg()).await;
        let mut hub = Vec::new();
        p.run("INSERT INTO t (k, n, note) VALUES (1, 1, 'first'), (2, 1, 'second')")
            .await;
        p.push(&mut hub).await;
        let gid = p
            .lines("SELECT hex(gid) FROM fongo_ids WHERE key = '[1]'")
            .await;
        p.run("UPDATE t SET n = 2 WHERE k = 1").await;
        p.run("UPDATE t SET note = note WHERE k = 2").await;
        let sent = p.push(&mut hub).await;
        let sent: Vec<(&str, &Value)> = sent.iter().map(|c| (c.field.as_str(), &c.value)).collect();
        assert_eq!(sent, [("n", &Value::Int(2))], "{schema}");
        assert_eq!(
            p.lines("SELECT hex(gid) FROM fongo_ids WHERE key = '[1]'")
                .await,
            gid,
            "{schema}"
        );
    }
}
