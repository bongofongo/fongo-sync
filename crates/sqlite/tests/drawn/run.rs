//! Replicas over a drawn spec, running drawn writes and exchanging changes, checked against the
//! model after every collect and apply with the existing harness (`support::midway`,
//! `support::settled` and `support::writes::Writes`). Unlike `support::peer::Peer`, every check
//! returns its failure, so proptest can shrink it, and the application's writes are counted.

use std::collections::BTreeMap;

use fongo_sync_sqlite::core::model;
use fongo_sync_sqlite::core::{Change, Gid, Hlc, Strategy, Value, wins};
use fongo_sync_sqlite::{Replica, Touched};
use sqlx::SqliteConnection;

use super::ops::{self, Op, Plan, Write};
use super::render;
use super::spec::Spec;
use super::tally::{self, Outcome, Tally};
use crate::support;
use crate::support::writes::Writes;

pub struct Node {
    pub conn: SqliteConnection,
    pub replica: Replica,
    /// Every change applied here or sent from here.
    pub taken: Vec<Change>,
    pub writes: Writes,
    /// How much of the hub this replica has taken.
    pub cursor: usize,
    pub left: ops::Left,
}

fn kernel<T>(what: &str, result: fongo_sync_sqlite::Result<T>) -> Result<T, String> {
    result.map_err(|e| format!("{what}: {e}"))
}

impl Node {
    /// A replica over `conn`, whose tables the spec's DDL makes.
    pub async fn new(mut conn: SqliteConnection, spec: &Spec) -> Result<Node, String> {
        super::execute(&mut conn, &render::ddl(spec)).await?;
        let registry = render::registry(spec).map_err(|e| e.to_string())?;
        Ok(Node {
            conn,
            replica: Replica::new(registry),
            taken: Vec::new(),
            writes: Writes::default(),
            cursor: 0,
            left: ops::Left::new(),
        })
    }

    pub async fn install(&mut self) -> Result<(), String> {
        let waiting = self
            .writes
            .installing(&mut self.conn, &self.replica, &self.taken)
            .await;
        kernel("install", self.replica.install(&mut self.conn).await)?;
        self.writes
            .installed(&mut self.conn, &self.replica, waiting)
            .await;
        self.midway().await
    }

    pub async fn midway(&mut self) -> Result<(), String> {
        support::midway(&mut self.conn, &self.replica, &self.taken).await
    }

    /// What `Replica::merged` shows of each greatest-value field of every live group is the
    /// greatest of its live members' values, as the model merges them.
    pub async fn greatest(&mut self, tally: &mut Tally) -> Result<(), String> {
        let seen = support::seen(&mut self.conn, &self.replica, &self.taken).await;
        let schema = self.replica.registry().model_schema();
        let merge = model::merge(&schema, &seen);
        let mut groups: BTreeMap<(String, Gid), Vec<Gid>> = BTreeMap::new();
        for (gid, e) in &merge.entities {
            if e.live {
                groups
                    .entry((e.collection.clone(), e.canonical))
                    .or_default()
                    .push(*gid);
            }
        }
        for ((collection, canonical), live) in groups {
            let Some(c) = schema.collection(&collection) else {
                continue;
            };
            let greatest: Vec<&str> = c
                .fields
                .iter()
                .filter(|f| f.strategy == Strategy::Max)
                .map(|f| f.name.as_str())
                .collect();
            if greatest.is_empty() {
                continue;
            }
            let shown = kernel(
                "merged",
                self.replica
                    .merged(&mut self.conn, &collection, canonical)
                    .await,
            )?;
            for field in greatest {
                let mut best: Option<(Value, Hlc)> = None;
                let mut values: Vec<&Value> = Vec::new();
                for m in &live {
                    if let Some((v, k)) = merge.entities[m].registers.get(field) {
                        if !values.iter().any(|w| w.total_cmp(v).is_eq()) {
                            values.push(v);
                        }
                        if wins(Strategy::Max, best.as_ref().map(|(v, k)| (v, k)), v, k) {
                            best = Some((v.clone(), *k));
                        }
                    }
                }
                let want = best.map(|(v, _)| v);
                let got = shown.get(field).cloned();
                let same = match (&want, &got) {
                    (Some(a), Some(b)) => a.total_cmp(b).is_eq(),
                    (None, None) => true,
                    _ => false,
                };
                if !same {
                    return Err(format!(
                        "{collection} {canonical:?}.{field}: merged shows {got:?}, the greatest of \
                         its live members {live:?} in the model is {want:?}"
                    ));
                }
                if values.len() > 1 {
                    tally.reach("a greatest-value field was read across members");
                }
            }
        }
        Ok(())
    }

    pub async fn settled(&mut self) -> Result<(), String> {
        support::settled(&mut self.conn, &self.replica, &self.taken).await
    }

    /// What the replica has taken in with its outbox, which is not yet in `taken`.
    async fn holding(&mut self) -> Result<Vec<Change>, String> {
        let outbox = kernel(
            "outbox",
            self.replica.outbox(&mut self.conn, u32::MAX).await,
        )?;
        let mut seen = self.taken.clone();
        seen.extend(outbox.changes);
        Ok(seen)
    }

    /// Collects, whole or in steps of `step` rows, and sends what it collected to `hub`.
    pub async fn push(
        &mut self,
        hub: &mut Vec<Change>,
        step: Option<usize>,
        tally: &mut Tally,
    ) -> Result<(), String> {
        self.writes
            .before(&mut self.conn, &self.replica, &self.taken)
            .await;
        match step {
            None => {
                kernel("collect", self.replica.collect(&mut self.conn).await)?;
            }
            Some(rows) => loop {
                let collected = kernel(
                    "collect_step",
                    self.replica.collect_step(&mut self.conn, rows).await,
                )?;
                self.writes.touched(&collected.touched);
                if !collected.touched.is_empty() {
                    tally.reach("a step wrote rows");
                }
                if collected.more {
                    tally.reach("a step left more");
                    self.writes.after_step(&mut self.conn, &self.replica).await;
                } else {
                    self.writes.after(&mut self.conn, &self.replica).await;
                }
                let seen = self.holding().await?;
                support::midway(&mut self.conn, &self.replica, &seen).await?;
                if !collected.more {
                    break;
                }
                let seen = self.holding().await?;
                self.writes
                    .before(&mut self.conn, &self.replica, &seen)
                    .await;
            },
        }
        self.writes.after(&mut self.conn, &self.replica).await;
        let outbox = kernel(
            "outbox",
            self.replica.outbox(&mut self.conn, u32::MAX).await,
        )?;
        self.midway().await?;
        let unwritten = self
            .writes
            .unwritten(&mut self.conn, &self.replica, &self.taken, &outbox.changes)
            .await;
        if !unwritten.is_empty() {
            return Err(unwritten.join("\n"));
        }
        if outbox.changes.iter().any(|c| c.field == "$alias") {
            tally.reach("a collect aliased");
        }
        self.left.clear();
        hub.extend(outbox.changes.iter().cloned());
        self.taken.extend(outbox.changes);
        kernel(
            "acknowledge",
            self.replica
                .acknowledge(&mut self.conn, outbox.through)
                .await,
        )?;
        self.greatest(tally).await
    }

    /// Applies `hub` past the cursor, at most `most` changes of it.
    pub async fn pull(
        &mut self,
        hub: &[Change],
        most: Option<usize>,
        tally: &mut Tally,
    ) -> Result<(), String> {
        let end = most.map_or(hub.len(), |n| (self.cursor + n).min(hub.len()));
        let batch = hub[self.cursor..end].to_vec();
        self.cursor = end;
        self.taken.extend(batch.iter().cloned());
        self.writes
            .before(&mut self.conn, &self.replica, &self.taken)
            .await;
        let applied = kernel("apply", self.replica.apply(&mut self.conn, &batch).await)?;
        self.writes.touched(&applied.touched);
        self.writes.after(&mut self.conn, &self.replica).await;
        if !applied.shared.is_empty() {
            return Err(format!(
                "no two databases share a node, yet an apply reports {:?}",
                applied.shared
            ));
        }
        if applied.waiting > 0 {
            tally.reach("an apply held a row");
        }
        if !applied.conflicts.is_empty() {
            tally.reach("an apply reported a conflict");
        }
        if applied.touched.iter().any(|t: &Touched| t.deleted) {
            tally.reach("an apply removed a row");
        }
        self.midway().await?;
        self.greatest(tally).await
    }

    /// Runs the application's statements, counting what each came to.
    async fn statements(
        &mut self,
        kind: ops::WriteKind,
        statements: &[String],
        tally: &mut Tally,
    ) -> Result<bool, String> {
        let mut any = false;
        for sql in statements {
            let result = sqlx::query(sql).execute(&mut self.conn).await;
            let outcome = tally::classify(result, sql)?;
            any |= outcome == Outcome::Done;
            tally.statement(kind, outcome);
        }
        Ok(any)
    }

    pub async fn write(&mut self, spec: &Spec, w: &Write, tally: &mut Tally) -> Result<(), String> {
        match ops::plan(&mut self.conn, spec, w, &mut self.left).await? {
            Plan::Inapplicable => {}
            Plan::Skipped => {
                let k = tally.kind(w.kind);
                k.drawn += 1;
                k.skipped += 1;
            }
            Plan::Statements(statements) => {
                tally.kind(w.kind).drawn += 1;
                if self.statements(w.kind, &statements, tally).await? {
                    tally.kind(w.kind).done += 1;
                }
            }
        }
        Ok(())
    }

    /// Writes in one transaction; a statement a constraint refuses leaves the others standing.
    pub async fn transaction(
        &mut self,
        spec: &Spec,
        writes: &[Write],
        tally: &mut Tally,
    ) -> Result<(), String> {
        let control =
            |sql: &str, r: Result<_, sqlx::Error>| r.map(|_| ()).map_err(|e| format!("{sql}: {e}"));
        control(
            "BEGIN IMMEDIATE",
            sqlx::query("BEGIN IMMEDIATE").execute(&mut self.conn).await,
        )?;
        for w in writes {
            if let Err(e) = self.write(spec, w, tally).await {
                return match sqlx::query("ROLLBACK").execute(&mut self.conn).await {
                    Ok(_) => Err(e),
                    Err(r) => Err(format!("{e}\nROLLBACK: {r}")),
                };
            }
        }
        control(
            "COMMIT",
            sqlx::query("COMMIT").execute(&mut self.conn).await,
        )?;
        tally.reach("a transaction committed");
        Ok(())
    }

    /// One op of a script, of this replica.
    pub async fn op(
        &mut self,
        spec: &Spec,
        op: &Op,
        hub: &mut Vec<Change>,
        tally: &mut Tally,
    ) -> Result<(), String> {
        match op {
            Op::Write(w) => self.write(spec, w, tally).await,
            Op::Txn(writes) => self.transaction(spec, writes, tally).await,
            Op::Push(step) => self.push(hub, *step, tally).await,
            Op::Pull(most) => self.pull(hub, *most, tally).await,
        }
    }
}
