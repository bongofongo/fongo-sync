//! Every script up to a small length, rather than a sample of long ones: replicas of a tiny
//! library write, or declare two shelves one, and send each write as a batch, and take one another's batches in any order,
//! any number of times. Then every replica sends and takes what it lacks, odd ones newest first, until no one
//! sends anything. After every apply and collect each replica must agree with the reference model,
//! and at the end each must show the model's view.
//!
//! `EXHAUSTIVE_STEPS` sets the script length (default 3) and `EXHAUSTIVE_REPLICAS` the number of
//! replicas (default 2). `EXHAUSTIVE_SEEDS` runs each script under that many worlds, which order
//! node ids differently (default 1). Each script and world collects whole or in bounded steps of
//! one or two rows, by turns, and the model is checked after every step. Each script runs with
//! every database alone with its node, where no apply may report a shared one; each in which
//! replica 1 writes runs again, collecting whole, with replicas 0 and 1 copies of one database,
//! whose writes share clocks: every third of them, or every one with `EXHAUSTIVE_COPIED_EVERY=1`,
//! as `make deep` sets. Counts must be positive. Copied scripts require at least two replicas
//! and two steps so replica 1 can write after replica 0.
//!
//! A write other than one making a shelf changes nothing on a replica that never held a row, and
//! sends an empty batch, so scripts differing only in which such write it is run alike: each
//! runs once, as the one naming [`Write::RenameShelf`], under every seed and kind of collecting
//! the others would have run under ([`canonical`]).
//!
//! A shelf names a badge file, so that merged and deleted shelves keep referring to theirs; after
//! every apply and collect the files a replica reports are checked against the protocol's
//! definition over the changes it holds (`support::files`).

mod support;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fongo_sync_sqlite::core::Change;
use fongo_sync_sqlite::{Collection, Error, Registry, Replica};
use sqlx::{AssertSqlSafe, SqliteConnection};
use support::Counted;
use support::settings;
use support::world::World;

const SCHEMA: &[&str] = &[
    "CREATE TABLE shelves (id INTEGER PRIMARY KEY, code TEXT UNIQUE, name TEXT, badge BLOB)",
    "CREATE TABLE books (
        id INTEGER PRIMARY KEY,
        shelf_id INTEGER NOT NULL REFERENCES shelves(id) ON DELETE CASCADE,
        title TEXT)",
    "CREATE TABLE tags (
        shelf_id INTEGER NOT NULL REFERENCES shelves(id) ON DELETE CASCADE,
        tag TEXT NOT NULL,
        note TEXT,
        PRIMARY KEY (shelf_id, tag))",
];

fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("shelves", "shelves", "id")
            .field("code")
            .field("name")
            .file("badge")
            .identity(&["code"]),
        Collection::minted("books", "books", "id")
            .owner("shelf_id", "shelves")
            .field("title"),
        Collection::natural("tags", "tags", &["shelf_id", "tag"])
            .owner("shelf_id", "shelves")
            .field("tag")
            .field("note"),
    ])
    .unwrap()
}

/// What one replica's application does, always to its first row of a kind. Making a shelf also
/// puts a book and a tag on it, so short scripts reach merges that carry children.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Write {
    MakeShelf,
    RenameShelf,
    Badge,
    Recode,
    DeleteShelf,
    AddBook,
    Retitle,
    DeleteBook,
    NoteTag,
    DeleteTag,
    /// Makes a shelf with no code and a book on it, then declares the first shelf and it one.
    Fold,
}

const WRITES: &[Write] = &[
    Write::MakeShelf,
    Write::RenameShelf,
    Write::Badge,
    Write::Recode,
    Write::DeleteShelf,
    Write::AddBook,
    Write::Retitle,
    Write::DeleteBook,
    Write::NoteTag,
    Write::DeleteTag,
    Write::Fold,
];

impl Write {
    fn sql(self, replica: usize) -> Vec<String> {
        let shelf = "(SELECT min(id) FROM shelves)";
        let one = match self {
            Write::MakeShelf => {
                return vec![
                    "INSERT OR IGNORE INTO shelves (code, name) VALUES ('a', 'new')".into(),
                    format!(
                        "INSERT INTO books (shelf_id, title)
                         SELECT {shelf}, 'new' WHERE {shelf} IS NOT NULL"
                    ),
                    format!(
                        "INSERT OR IGNORE INTO tags (shelf_id, tag)
                         SELECT {shelf}, 't' WHERE {shelf} IS NOT NULL"
                    ),
                ];
            }
            Write::RenameShelf => {
                format!("UPDATE shelves SET name = 'by {replica}' WHERE id = {shelf}")
            }
            Write::Badge => {
                let hex: String = fongo_sync_sqlite::FileRef::of(&[replica as u8])
                    .encode()
                    .iter()
                    .map(|b| format!("{b:02X}"))
                    .collect();
                format!("UPDATE shelves SET badge = X'{hex}' WHERE id = {shelf}")
            }
            Write::Recode => format!(
                "UPDATE OR IGNORE shelves
                    SET code = CASE code WHEN 'a' THEN 'b' ELSE 'a' END WHERE id = {shelf}"
            ),
            Write::DeleteShelf => format!("DELETE FROM shelves WHERE id = {shelf}"),
            Write::AddBook => format!(
                "INSERT INTO books (shelf_id, title) SELECT {shelf}, 'new' WHERE {shelf} IS NOT NULL"
            ),
            Write::Retitle => format!(
                "UPDATE books SET title = 'by {replica}' WHERE id = (SELECT min(id) FROM books)"
            ),
            Write::DeleteBook => "DELETE FROM books WHERE id = (SELECT min(id) FROM books)".into(),
            Write::NoteTag => format!(
                "UPDATE tags SET note = 'by {replica}'
                  WHERE rowid = (SELECT min(rowid) FROM tags)"
            ),
            Write::DeleteTag => {
                "DELETE FROM tags WHERE rowid = (SELECT min(rowid) FROM tags)".into()
            }
            Write::Fold => {
                return vec![
                    format!("INSERT INTO shelves (name) VALUES ('folded by {replica}')"),
                    "INSERT INTO books (shelf_id, title)
                     SELECT max(id), 'folded' FROM shelves"
                        .into(),
                ];
            }
        };
        vec![one]
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Op {
    /// The replica writes, then collects and sends its outbox as one batch.
    Write(usize, Write),
    /// The replica takes the batch of the `n`th write in the script, which another replica sent,
    /// again if it already has.
    Take(usize, usize),
}

/// Every script of `steps` operations among `replicas`, with replica 0 acting first, since
/// replicas are interchangeable.
fn scripts(replicas: usize, steps: usize) -> Vec<Vec<Op>> {
    fn extend(replicas: usize, steps: usize, script: &mut Vec<Op>, out: &mut Vec<Vec<Op>>) {
        if script.len() == steps {
            out.push(script.clone());
            return;
        }
        let senders: Vec<usize> = script
            .iter()
            .filter_map(|op| match op {
                Op::Write(r, _) => Some(*r),
                Op::Take(..) => None,
            })
            .collect();
        let actors = if script.is_empty() { 1 } else { replicas };
        let mut next = Vec::new();
        for r in 0..actors {
            next.extend(WRITES.iter().map(|w| Op::Write(r, *w)));
            for (n, sender) in senders.iter().enumerate() {
                if *sender != r {
                    next.push(Op::Take(r, n));
                }
            }
        }
        for op in next {
            script.push(op);
            extend(replicas, steps, script, out);
            script.pop();
        }
    }
    let mut out = Vec::new();
    extend(replicas, steps, &mut Vec::new(), &mut out);
    out
}

/// `script` with each write by a replica that has held no row, and that makes none, replaced by
/// [`Write::RenameShelf`]: on such a replica it changes nothing and sends an empty batch, whichever
/// write it is. `held` says which replicas hold rows before the script.
fn canonical(script: &[Op], mut held: Vec<bool>) -> Vec<Op> {
    let mut carries = Vec::new();
    script
        .iter()
        .map(|op| match *op {
            Op::Write(r, w) => {
                held[r] |= matches!(w, Write::MakeShelf | Write::Fold);
                carries.push(held[r]);
                if held[r] {
                    *op
                } else {
                    Op::Write(r, Write::RenameShelf)
                }
            }
            Op::Take(r, n) => {
                held[r] |= carries[n];
                *op
            }
        })
        .collect()
}

struct Peer {
    conn: SqliteConnection,
    replica: Replica,
    /// Rows a bounded step of collecting takes, or `None` to collect whole.
    step: Option<usize>,
    taken: Vec<Change>,
    /// Which batches this peer has taken.
    has: Vec<bool>,
    writes: support::writes::Writes,
}

impl Peer {
    async fn new(world: &World, n: u64, step: Option<usize>) -> Peer {
        let mut conn = world.connect(n).await;
        for sql in SCHEMA {
            sqlx::query(*sql).execute(&mut conn).await.unwrap();
        }
        let replica = Replica::new(registry());
        replica.install(&mut conn).await.unwrap();
        Peer {
            conn,
            replica,
            step,
            taken: Vec::new(),
            has: Vec::new(),
            writes: Default::default(),
        }
    }

    async fn write(&mut self, replica: usize, write: Write) -> Result<(), String> {
        for sql in write.sql(replica) {
            sqlx::query(AssertSqlSafe(sql.as_str()))
                .execute(&mut self.conn)
                .await
                .map_err(|e| format!("replica {replica} executing {sql}: {e}"))?;
        }
        if write == Write::Fold {
            self.fold().await?;
        }
        Ok(())
    }

    /// Declares the first and the last shelf one; a refusal must leave everything as it was.
    async fn fold(&mut self) -> Result<(), String> {
        let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM shelves ORDER BY id")
            .fetch_all(&mut self.conn)
            .await
            .unwrap();
        let (Some(keep), Some(fold)) = (ids.first(), ids.last()) else {
            return Ok(());
        };
        self.writes
            .before(&mut self.conn, &self.replica, &self.taken)
            .await;
        let before = self.replica.inspect(&mut self.conn).await.unwrap();
        match self
            .replica
            .declare_same(
                &mut self.conn,
                "shelves",
                &format!("[{keep}]"),
                &format!("[{fold}]"),
            )
            .await
        {
            Ok(declared) => {
                self.writes.touched(&declared.touched);
                self.writes.after(&mut self.conn, &self.replica).await;
            }
            Err(Error::Refused(why)) => {
                if self.replica.inspect(&mut self.conn).await.unwrap() != before {
                    return Err(format!("a refusal ({why}) changed what the replica holds"));
                }
            }
            Err(e) => return Err(format!("declaring: {e}")),
        }
        let outbox = self.replica.outbox(&mut self.conn, u32::MAX).await.unwrap();
        let mut seen = self.taken.clone();
        seen.extend(outbox.changes);
        support::midway(&mut self.conn, &self.replica, &seen).await
    }

    async fn send(&mut self, batches: &mut Vec<Vec<Change>>) -> Result<(), String> {
        self.writes
            .before(&mut self.conn, &self.replica, &self.taken)
            .await;
        match self.step {
            None => {
                self.replica.collect(&mut self.conn).await.unwrap();
            }
            Some(rows) => loop {
                let collected = self
                    .replica
                    .collect_step(&mut self.conn, rows)
                    .await
                    .counted()
                    .unwrap();
                self.writes.after(&mut self.conn, &self.replica).await;
                let outbox = self.replica.outbox(&mut self.conn, u32::MAX).await.unwrap();
                let mut seen = self.taken.clone();
                seen.extend(outbox.changes);
                support::midway(&mut self.conn, &self.replica, &seen).await?;
                support::files::check(&mut self.conn, &self.replica, &seen, &[]).await?;
                if !collected.more {
                    break;
                }
                self.writes
                    .before(&mut self.conn, &self.replica, &seen)
                    .await;
            },
        }
        self.writes.after(&mut self.conn, &self.replica).await;
        let outbox = self.replica.outbox(&mut self.conn, u32::MAX).await.unwrap();
        let unwritten = self
            .writes
            .unwritten(&mut self.conn, &self.replica, &self.taken, &outbox.changes)
            .await;
        if !unwritten.is_empty() {
            return Err(unwritten.join("\n"));
        }
        self.replica
            .acknowledge(&mut self.conn, outbox.through, &outbox.changes)
            .await
            .unwrap();
        self.taken.extend(outbox.changes.iter().cloned());
        batches.push(outbox.changes);
        support::midway(&mut self.conn, &self.replica, &self.taken).await?;
        support::files::check(&mut self.conn, &self.replica, &self.taken, &[]).await?;
        Ok(())
    }

    /// Takes batch `n`. With `alone`, no two databases share a node, so the apply must report
    /// none.
    async fn take(&mut self, batches: &[Vec<Change>], n: usize, alone: bool) -> Result<(), String> {
        self.has.resize(batches.len(), false);
        self.has[n] = true;
        let before = support::files::check(&mut self.conn, &self.replica, &self.taken, &[]).await?;
        self.taken.extend(batches[n].iter().cloned());
        self.writes
            .before(&mut self.conn, &self.replica, &self.taken)
            .await;
        let applied = self
            .replica
            .apply(&mut self.conn, &batches[n])
            .await
            .unwrap();
        self.writes.touched(&applied.touched);
        self.writes.after(&mut self.conn, &self.replica).await;
        if alone && !applied.shared.is_empty() {
            return Err(format!("an apply reports {:?}", applied.shared));
        }
        support::midway(&mut self.conn, &self.replica, &self.taken).await?;
        let after = support::files::check(&mut self.conn, &self.replica, &self.taken, &[]).await?;
        let brought = support::files::carried(&batches[n]);
        support::files::reported(&before, &after, &applied.files, Some(&brought))
    }
}

/// Runs `script`, returning what each replica ends holding. With `copied`, replica 0 first makes
/// a shelf and sends it, and replica 1's database is then a copy of replica 0's, which issues the
/// clocks replica 0 issues: with the clock held still from there on, the two give their writes
/// the same clocks.
async fn run(
    seed: u64,
    replicas: usize,
    script: &[Op],
    step: Option<usize>,
    copied: bool,
) -> Result<Vec<String>, String> {
    let world = World::new(seed);
    let mut peers = Vec::new();
    for n in 0..replicas {
        peers.push(Peer::new(&world, n as u64, step).await);
    }
    let mut batches: Vec<Vec<Change>> = Vec::new();
    if copied {
        peers[0].write(0, Write::MakeShelf).await?;
        peers[0].send(&mut batches).await?;
        peers[0].has = vec![true];
        world.hold(true);
        let conn = world.copy(&mut peers[0].conn, replicas as u64).await;
        let copy = Peer {
            conn,
            replica: peers[0].replica.clone(),
            step,
            taken: peers[0].taken.clone(),
            has: vec![true],
            writes: peers[0].writes.clone(),
        };
        peers[1] = copy;
    }
    let first = batches.len();
    for (step, op) in script.iter().enumerate() {
        let done = match *op {
            Op::Write(r, w) => match peers[r].write(r, w).await {
                Ok(()) => peers[r].send(&mut batches).await,
                Err(e) => Err(e),
            },
            Op::Take(r, n) => peers[r].take(&batches, first + n, !copied).await,
        };
        done.map_err(|e| format!("after step {step}, {op:?}: {e}"))?;
    }
    for round in 0..20 {
        let before = batches.iter().filter(|b| !b.is_empty()).count();
        for (r, peer) in peers.iter_mut().enumerate() {
            peer.send(&mut batches)
                .await
                .map_err(|e| format!("finishing, round {round}, replica {r} sending: {e}"))?;
        }
        for (r, peer) in peers.iter_mut().enumerate() {
            peer.has.resize(batches.len(), false);
            // Odd replicas take what they lack newest first.
            let order: Vec<usize> = if r % 2 == 1 {
                (0..batches.len()).rev().collect()
            } else {
                (0..batches.len()).collect()
            };
            for n in order {
                if !peer.has[n] {
                    peer.take(&batches, n, !copied).await.map_err(|e| {
                        format!("finishing, round {round}, replica {r} taking {n}: {e}")
                    })?;
                }
            }
        }
        let after = batches.iter().filter(|b| !b.is_empty()).count();
        if after == before {
            let everything: Vec<Change> = batches.iter().flatten().cloned().collect();
            for (r, peer) in peers.iter_mut().enumerate() {
                support::settled(&mut peer.conn, &peer.replica, &peer.taken)
                    .await
                    .map_err(|e| format!("replica {r}: {e}"))?;
                peer.writes
                    .kept(peer.replica.registry(), &everything)
                    .map_err(|e| format!("replica {r}: {e}"))?;
            }
            let mut ends = Vec::new();
            for peer in &mut peers {
                ends.push(format!(
                    "{:?}",
                    peer.replica.inspect(&mut peer.conn).await.unwrap()
                ));
            }
            return Ok(ends);
        }
    }
    Err("the replicas never stopped sending".into())
}

#[test]
fn every_short_script_agrees_with_the_model_at_every_step() {
    every_short_script(false);
}

/// The scripts in which replica 1 writes, every `EXHAUSTIVE_COPIED_EVERY`th of them (default 3,
/// all under `make deep`), where replicas 0 and 1 are copies of one database, so that their
/// writes share clocks and differ in value.
#[test]
fn every_short_script_over_a_copied_database_agrees_with_the_model_at_every_step() {
    every_short_script(true);
}

fn every_short_script(copied: bool) {
    let replicas = settings::count("EXHAUSTIVE_REPLICAS", 2);
    let steps = settings::count("EXHAUSTIVE_STEPS", 3);
    let seeds = settings::count("EXHAUSTIVE_SEEDS", 1) as u64;
    if copied {
        assert!(
            replicas >= 2 && steps >= 2,
            "copied scripts need EXHAUSTIVE_REPLICAS and EXHAUSTIVE_STEPS of at least 2"
        );
    }
    let mut all = scripts(replicas, steps);
    if copied {
        // Only a write of replica 1's can share a clock with one of replica 0's.
        all.retain(|s| s.iter().any(|op| matches!(op, Op::Write(1, _))));
        let every = settings::count("EXHAUSTIVE_COPIED_EVERY", 3);
        all = all.into_iter().step_by(every).collect();
    }
    let held: Vec<bool> = (0..replicas).map(|r| copied && r < 2).collect();
    let mut seen = std::collections::HashSet::new();
    let mut runs = Vec::new();
    for (i, script) in all.iter().enumerate() {
        for seed in 0..seeds {
            let step = match copied {
                false => [None, Some(1), Some(2)][(i + seed as usize) % 3],
                true => None,
            };
            let run = (canonical(script, held.clone()), seed, step);
            if seen.insert(run.clone()) {
                runs.push(run);
            }
        }
    }
    let runs = Arc::new(runs);
    let next = Arc::new(AtomicUsize::new(0));
    let failures = Arc::new(Mutex::new(Vec::new()));
    let started = std::time::Instant::now();
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get());
    let workers: Vec<_> = (0..threads)
        .map(|_| {
            let (runs, next, failures) = (runs.clone(), next.clone(), failures.clone());
            std::thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap();
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    let Some((script, seed, step)) = runs.get(i) else {
                        break;
                    };
                    let ran = runtime.block_on(run(*seed, replicas, script, *step, copied));
                    if let Err(e) = ran {
                        failures.lock().unwrap().push((
                            script.clone(),
                            *seed,
                            format!("steps {step:?}: {e}"),
                        ));
                    }
                }
            })
        })
        .collect();
    for worker in workers {
        worker.join().unwrap();
    }
    let failures = failures.lock().unwrap();
    eprintln!(
        "{} scripts of {steps} steps over {replicas} replicas, {seeds} seed(s) each, as {} runs, in {:?}",
        all.len(),
        runs.len(),
        started.elapsed()
    );
    if let Some((script, seed, error)) = failures.iter().min_by_key(|(s, _, _)| s.len()) {
        panic!(
            "{} of {} runs fail; one of them, seed {seed}:\n{script:?}\n{error}",
            failures.len(),
            runs.len()
        );
    }
}

#[tokio::test]
async fn a_failed_statement_cannot_pass_as_an_empty_write() {
    let world = World::new(0);
    let mut peer = Peer::new(&world, 0, None).await;
    // A valid edit on an empty shelf can affect no rows.
    peer.write(0, Write::RenameShelf).await.unwrap();
    sqlx::query(
        "CREATE TEMP TRIGGER stop_book BEFORE INSERT ON books
         BEGIN SELECT RAISE(ABORT, 'book interrupted'); END",
    )
    .execute(&mut peer.conn)
    .await
    .unwrap();
    let error = peer.write(0, Write::MakeShelf).await.unwrap_err();
    assert!(error.contains("book interrupted"), "{error}");
    assert!(error.contains("INSERT INTO books"), "{error}");
    let tags: i64 = sqlx::query_scalar("SELECT count(*) FROM tags")
        .fetch_one(&mut peer.conn)
        .await
        .unwrap();
    assert_eq!(tags, 0, "no statement after the failure should run");
}

/// What [`canonical`] rests on: a script whose first write, by a replica holding nothing, is any
/// write but one that makes a shelf ends as the one naming [`Write::RenameShelf`] does, and one
/// whose first write makes a shelf is left as it is, and ends otherwise.
#[tokio::test]
async fn writes_to_a_replica_holding_nothing_run_as_the_canonical_one() {
    let renamed = [
        Op::Write(0, Write::RenameShelf),
        Op::Write(1, Write::MakeShelf),
        Op::Take(0, 1),
    ];
    let ends = run(0, 2, &renamed, Some(1), false).await.unwrap();
    for w in WRITES {
        let script = [Op::Write(0, *w), renamed[1], renamed[2]];
        let canon = canonical(&script, vec![false, false]);
        let made = run(0, 2, &script, Some(1), false).await.unwrap();
        if matches!(w, Write::MakeShelf | Write::Fold) {
            assert_eq!(canon, script);
            assert_ne!(made, ends, "{w:?}");
        } else {
            assert_eq!(canon, renamed);
            assert_eq!(made, ends, "{w:?}");
        }
    }
    let copied = [Op::Write(0, Write::Badge), Op::Write(1, Write::Badge)];
    assert_eq!(canonical(&copied, vec![true, true]), copied);
}
