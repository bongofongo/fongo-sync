//! Replicas over a drawn spec, running drawn writes and exchanging changes, checked against the
//! model after every collect and apply with the existing harness (`support::midway`,
//! `support::settled` and `support::writes::Writes`). Unlike `support::peer::Peer`, every check
//! returns its failure, so proptest can shrink it, and the application's writes are counted.

use std::collections::BTreeMap;

use fongo_sync_sqlite::core::model;
use fongo_sync_sqlite::core::{Change, Gid, Hlc, Strategy, Value, wins};
use fongo_sync_sqlite::{Replica, Touched};
use sqlx::SqliteConnection;

use super::ledger::{self, Book};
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
    pub book: Book,
    /// Collects and installs whole only; see [`GREATEST_VALUE_REFERENCES_IN_STEPS`].
    whole_only: bool,
    /// Whether `support::writes::Writes` judges what is sent; off for the focused shape, whose
    /// identity no index enforces is on a collection other rows refer to, and where a collection
    /// has an identity on a greatest-value field, both of which it misjudges.
    pub writes_check: bool,
    /// Moves this replica's clock on, between two writes whose order is to show.
    pub later: Option<Box<dyn Fn() + Send>>,
}

/// Collected in steps, a greatest-value reference to a row deleted and made again at its id is
/// written back to that id (`a_greatest_value_reference_to_a_row_made_again_stays_null_in_steps`):
/// a replica whose registry holds one collects and installs whole.
pub const GREATEST_VALUE_REFERENCES_IN_STEPS: bool = false;

/// A row that takes a greatest-value identity another row gave up joins that row's entity, whose
/// greatest value outlasts the NULL written over it, even where an index enforces the identity.
/// The old write check misjudges what that merge sends: a reference to the row written in the
/// same step, sent to the entity the kernel keeps
/// (`a_row_taking_a_greatest_value_identity_another_gave_up_joins_its_entity`), and the NULL
/// member of a set written together, itself an identity, that a merge sends whole
/// (`GEN_SEED=987654321`, one replica: the replica, the model and the ledger agree on it). So it
/// is off where a collection has such an identity, and the ledger alone judges those writes.
pub const GREATEST_VALUE_IDENTITIES: bool = false;

fn greatest_identity(spec: &Spec) -> bool {
    spec.collections.iter().any(|c| {
        c.identities
            .iter()
            .any(|id| id.fields.iter().any(|&j| c.fields[j].max))
    })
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
            book: Book::new(0),
            writes_check: !spec.focused && !(!GREATEST_VALUE_IDENTITIES && greatest_identity(spec)),
            later: None,
            whole_only: !GREATEST_VALUE_REFERENCES_IN_STEPS
                && spec
                    .collections
                    .iter()
                    .any(|c| c.fields.iter().any(|f| f.reference.is_some() && f.max)),
        })
    }

    pub async fn install(&mut self) -> Result<(), String> {
        self.book
            .before(&mut self.conn, &self.replica, &self.taken)
            .await?;
        let waiting = self
            .writes
            .installing(&mut self.conn, &self.replica, &self.taken)
            .await;
        kernel("install", self.replica.install(&mut self.conn).await)?;
        self.writes
            .installed(&mut self.conn, &self.replica, waiting)
            .await;
        self.midway().await?;
        self.after_install().await
    }

    async fn after_install(&mut self) -> Result<(), String> {
        let outbox = kernel(
            "outbox",
            self.replica.outbox(&mut self.conn, u32::MAX).await,
        )?;
        self.book
            .sent(&mut self.conn, &self.replica, &self.taken, &outbox.changes)
            .await
    }

    /// Installs in steps of `rows`: an install that collects one step, then steps of collecting,
    /// checking the model after each.
    pub async fn install_in_steps(&mut self, rows: usize, tally: &mut Tally) -> Result<(), String> {
        if self.whole_only {
            return self.install().await;
        }
        self.book
            .before(&mut self.conn, &self.replica, &self.taken)
            .await?;
        let waiting = self
            .writes
            .installing(&mut self.conn, &self.replica, &self.taken)
            .await;
        let first = kernel(
            "install_step",
            self.replica.install_step(&mut self.conn, rows).await,
        )?;
        self.writes.touched(&first.touched);
        let mut more = first.more;
        if more {
            tally.reach("an install in steps left rows to adopt");
            self.writes
                .installed_step(&mut self.conn, &self.replica, waiting)
                .await;
        } else {
            self.writes
                .installed(&mut self.conn, &self.replica, waiting)
                .await;
        }
        while more {
            let seen = self.holding().await?;
            self.writes
                .before(&mut self.conn, &self.replica, &seen)
                .await;
            let collected = kernel(
                "collect_step",
                self.replica.collect_step(&mut self.conn, rows).await,
            )?;
            self.writes.touched(&collected.touched);
            more = collected.more;
            if more {
                self.writes.after_step(&mut self.conn, &self.replica).await;
            } else {
                self.writes.after(&mut self.conn, &self.replica).await;
            }
            let seen = self.holding().await?;
            support::midway(&mut self.conn, &self.replica, &seen).await?;
        }
        self.midway().await?;
        self.after_install().await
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
                    if values.iter().any(|v| matches!(v, Value::Ref(_))) {
                        tally.reach("a greatest-value reference was read across members");
                    }
                }
            }
        }
        Ok(())
    }

    /// Whether the step moved a reference off a row a merge gave up to the row kept.
    async fn moved(&mut self, before: &ledger::Rows, tally: &mut Tally) -> Result<(), String> {
        let after = ledger::rows_now(&mut self.conn, &self.replica).await?;
        for c in self.replica.registry().collections() {
            for f in &c.fields {
                let fongo_sync_sqlite::Kind::Ref { collection: t, .. } = &f.kind else {
                    continue;
                };
                let row = |rows: &ledger::Rows, local: i64| {
                    rows.contains_key(&(t.clone(), format!("[{local}]")))
                };
                for (at, old) in before.iter().filter(|(at, _)| at.0 == c.name) {
                    let (Some(Value::Int(a)), Some(Value::Int(b))) =
                        (old.get(&f.name), after.get(at).and_then(|r| r.get(&f.name)))
                    else {
                        continue;
                    };
                    if a != b && row(before, *a) && !row(&after, *a) && row(&after, *b) {
                        tally.reach("a step moved a reference off a row a merge gave up");
                    }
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
        self.book
            .before(&mut self.conn, &self.replica, &self.taken)
            .await?;
        self.writes
            .before(&mut self.conn, &self.replica, &self.taken)
            .await;
        let step = if self.whole_only { None } else { step };
        let before = ledger::rows_now(&mut self.conn, &self.replica).await?;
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
        if self.writes_check && !unwritten.is_empty() {
            return Err(unwritten.join("\n"));
        }
        self.book
            .sent(&mut self.conn, &self.replica, &self.taken, &outbox.changes)
            .await?;
        self.moved(&before, tally).await?;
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
        self.book.acknowledged();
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
        self.book
            .before(&mut self.conn, &self.replica, &self.taken)
            .await?;
        self.taken.extend(batch.iter().cloned());
        self.writes
            .before(&mut self.conn, &self.replica, &self.taken)
            .await;
        let before = ledger::rows_now(&mut self.conn, &self.replica).await?;
        let applied = kernel("apply", self.replica.apply(&mut self.conn, &batch).await)?;
        self.moved(&before, tally).await?;
        self.writes.touched(&applied.touched);
        self.writes.after(&mut self.conn, &self.replica).await;
        // An apply collects what the application wrote since the last step, as a collect does.
        let outbox = kernel(
            "outbox",
            self.replica.outbox(&mut self.conn, u32::MAX).await,
        )?;
        self.book
            .sent(&mut self.conn, &self.replica, &self.taken, &outbox.changes)
            .await?;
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
        for (i, sql) in statements.iter().enumerate() {
            if kind == ops::WriteKind::Join
                && i > 0
                && let Some(later) = &self.later
            {
                later();
            }
            let result = sqlx::query(sql).execute(&mut self.conn).await;
            let outcome = tally::classify(result, sql)?;
            any |= outcome == Outcome::Done;
            tally.statement(kind, outcome);
        }
        Ok(any)
    }

    /// Runs statements of a directed case, failing on any error.
    pub async fn run(&mut self, sql: &str) {
        sqlx::raw_sql(sql).execute(&mut self.conn).await.unwrap();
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
