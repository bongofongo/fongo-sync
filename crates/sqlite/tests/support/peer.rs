//! A replica with its own in-memory database, for directed tests. It records every change it
//! takes in and checks itself against the model after every apply and collect.

use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use super::Counted;
use fongo_sync_sqlite::core::{Change, Gid};
use fongo_sync_sqlite::{Applied, Declared, Registry, Replica, Resume};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, SqliteConnection};

pub struct Peer {
    pub conn: SqliteConnection,
    pub replica: Replica,
    /// How much of a shared log this peer has taken.
    pub cursor: usize,
    /// Every change applied here or sent from here.
    pub taken: Vec<Change>,
    /// Whether every step is checked against the model; off only where the checks would cost
    /// more than the test.
    pub checking: bool,
    /// Whether the triggers are off: what the application writes meanwhile is unknown to the
    /// kernel until it resumes, so the replica is not checked against the model.
    pub suspended: bool,
    pub writes: super::writes::Writes,
}

impl Peer {
    pub async fn bare(schema: &[&str], registry: Registry) -> Peer {
        let mut conn = SqliteConnectOptions::from_str("sqlite::memory:")
            .unwrap()
            .foreign_keys(true)
            .connect()
            .await
            .unwrap();
        for sql in schema {
            sqlx::query(sqlx::AssertSqlSafe(sql.to_string()))
                .execute(&mut conn)
                .await
                .unwrap();
        }
        Peer {
            conn,
            replica: Replica::new(registry),
            cursor: 0,
            taken: Vec::new(),
            checking: true,
            suspended: false,
            writes: Default::default(),
        }
    }

    /// [`Peer::new`] over database `n` of `world`, whose clock and randomness the world gives.
    pub async fn in_world(
        world: &super::world::World,
        n: u64,
        schema: &[&str],
        registry: Registry,
    ) -> Peer {
        let mut conn = world.connect(n).await;
        for sql in schema {
            sqlx::query(sqlx::AssertSqlSafe(sql.to_string()))
                .execute(&mut conn)
                .await
                .unwrap();
        }
        let mut peer = Peer {
            conn,
            replica: Replica::new(registry),
            cursor: 0,
            taken: Vec::new(),
            checking: true,
            suspended: false,
            writes: Default::default(),
        };
        peer.install().await;
        peer
    }

    /// A copy of this peer's database as database `n` of `world`, with all it knew: a second
    /// database sharing its identity, as a copied file or a restored backup is.
    pub async fn copy(&mut self, world: &super::world::World, n: u64) -> Peer {
        Peer {
            conn: world.copy(&mut self.conn, n).await,
            replica: self.replica.clone(),
            cursor: self.cursor,
            taken: self.taken.clone(),
            checking: self.checking,
            suspended: self.suspended,
            writes: self.writes.clone(),
        }
    }

    pub async fn new(schema: &[&str], registry: Registry) -> Peer {
        let mut peer = Peer::bare(schema, registry).await;
        peer.install().await;
        peer
    }

    pub async fn install(&mut self) {
        let waiting = self
            .writes
            .installing(&mut self.conn, &self.replica, &self.taken)
            .await;
        self.replica.install(&mut self.conn).await.unwrap();
        self.writes
            .installed(&mut self.conn, &self.replica, waiting)
            .await;
        self.midway().await;
    }

    /// Installs another registry, as an application does when it upgrades.
    pub async fn upgrade(&mut self, registry: Registry) {
        self.replica = Replica::new(registry);
        self.install().await;
    }

    /// [`Peer::upgrade`] with an install that takes a bounded step of `rows` rows, then steps of
    /// collecting until none is left.
    pub async fn upgrade_in_steps(&mut self, registry: Registry, rows: usize) {
        self.replica = Replica::new(registry);
        let waiting = self
            .writes
            .installing(&mut self.conn, &self.replica, &self.taken)
            .await;
        let replica = self.replica.clone();
        let mut step = replica.install_step(&mut self.conn, rows).await.unwrap();
        let (most, mut steps) = (super::most_steps(&mut self.conn).await, 0);
        self.writes.touched(&step.touched);
        if step.more {
            self.writes
                .installed_step(&mut self.conn, &self.replica, waiting)
                .await;
        } else {
            self.writes
                .installed(&mut self.conn, &self.replica, waiting)
                .await;
        }
        self.midway().await;
        while step.more {
            let seen = super::seen(&mut self.conn, &self.replica, &self.taken).await;
            self.writes
                .before(&mut self.conn, &self.replica, &seen)
                .await;
            step = replica
                .collect_step(&mut self.conn, rows)
                .await
                .counted()
                .unwrap();
            steps += 1;
            assert!(
                steps <= most,
                "steps of {rows} rows do not end: {steps} steps"
            );
            self.writes.touched(&step.touched);
            if step.more {
                self.writes.after_step(&mut self.conn, &self.replica).await;
            } else {
                self.writes.after(&mut self.conn, &self.replica).await;
            }
            self.midway().await;
        }
    }

    pub async fn suspend(&mut self) {
        self.writes.suspending(&mut self.conn, &self.replica).await;
        self.replica.suspend(&mut self.conn).await.unwrap();
        self.suspended = true;
    }

    /// Resumes; what the application wrote while suspended stays its own, to be collected.
    pub async fn resume(&mut self, how: Resume) {
        let waiting = self
            .writes
            .installing(&mut self.conn, &self.replica, &self.taken)
            .await;
        let replica = self.replica.clone();
        replica.resume(&mut self.conn, how).await.unwrap();
        self.suspended = false;
        self.writes
            .installed(&mut self.conn, &self.replica, waiting)
            .await;
        self.midway().await;
    }

    pub async fn midway(&mut self) {
        if !self.checking || self.suspended {
            return;
        }
        if let Err(e) = super::midway(&mut self.conn, &self.replica, &self.taken).await {
            panic!("{e}");
        }
    }

    pub async fn settled(&mut self) {
        if let Err(e) = super::settled(&mut self.conn, &self.replica, &self.taken).await {
            panic!("{e}");
        }
    }

    pub async fn run(&mut self, sql: &str) {
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&mut self.conn)
            .await
            .unwrap();
    }

    pub async fn lines(&mut self, sql: &str) -> Vec<String> {
        sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .fetch_all(&mut self.conn)
            .await
            .unwrap()
    }

    pub async fn int(&mut self, sql: &str) -> i64 {
        sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .fetch_one(&mut self.conn)
            .await
            .unwrap()
    }

    pub async fn gid(&mut self, collection: &str, id: i64) -> Gid {
        let gid = self.replica.gid_of(&mut self.conn, collection, id).await;
        gid.unwrap().unwrap()
    }

    /// Collects and sends to `log`, returning what was sent.
    pub async fn push(&mut self, log: &mut Vec<Change>) -> Vec<Change> {
        self.writes
            .before(&mut self.conn, &self.replica, &self.taken)
            .await;
        let collected = self.replica.collect_reported(&mut self.conn).await.unwrap();
        // A newly made row can disappear into a merge in this same collect. Its
        // local key may have stood for a different group the last time we saw it.
        self.writes.touched(&collected.touched);
        self.after_collection(!collected.unsendable.is_empty())
            .await;
        self.send(log).await
    }

    /// [`Peer::push`] with a collect in steps of `rows`, checked midway after each, which must
    /// end within [`super::most_steps`].
    pub async fn push_in_steps(&mut self, log: &mut Vec<Change>, rows: usize) -> Vec<Change> {
        let most = super::most_steps(&mut self.conn).await;
        let replica = self.replica.clone();
        let mut steps = 0;
        loop {
            let seen = super::seen(&mut self.conn, &self.replica, &self.taken).await;
            self.writes
                .before(&mut self.conn, &self.replica, &seen)
                .await;
            let step = replica
                .collect_step(&mut self.conn, rows)
                .await
                .counted()
                .unwrap();
            steps += 1;
            self.writes.touched(&step.touched);
            if !step.more {
                self.after_collection(!step.unsendable.is_empty()).await;
                break;
            }
            assert!(
                steps < most,
                "steps of {rows} rows do not end: {steps} steps"
            );
            self.writes.after_step(&mut self.conn, &self.replica).await;
            self.midway().await;
        }
        self.send(log).await
    }

    /// Sends what the outbox holds to `log`, checking that it holds every write collected.
    async fn send(&mut self, log: &mut Vec<Change>) -> Vec<Change> {
        let outbox = self.replica.outbox(&mut self.conn, u32::MAX).await.unwrap();
        let unwritten = self
            .writes
            .unwritten(&mut self.conn, &self.replica, &self.taken, &outbox.changes)
            .await;
        if self.checking && !unwritten.is_empty() {
            panic!("{}", unwritten.join("\n"));
        }
        log.extend(outbox.changes.iter().cloned());
        self.taken.extend(outbox.changes.iter().cloned());
        self.replica
            .acknowledge(&mut self.conn, outbox.through)
            .await
            .unwrap();
        self.midway().await;
        outbox.changes
    }

    pub async fn apply(&mut self, changes: &[Change]) -> Applied {
        self.taken.extend(changes.iter().cloned());
        self.writes
            .before(&mut self.conn, &self.replica, &self.taken)
            .await;
        let applied = self.replica.apply(&mut self.conn, changes).await.unwrap();
        self.writes.touched(&applied.touched);
        self.after_collection(!applied.unsendable.is_empty()).await;
        self.midway().await;
        applied
    }

    /// A step can finish while a row still waits for valid text. Compare its next
    /// edit with the last collected values, just as between bounded steps.
    async fn after_collection(&mut self, unsendable: bool) {
        if unsendable {
            self.writes.after_step(&mut self.conn, &self.replica).await;
        } else {
            self.writes.after(&mut self.conn, &self.replica).await;
        }
    }

    /// Declares the rows `keep` and `fold` of `collection` one record. A refusal leaves what the
    /// application wrote since the last collect its own, still to be collected.
    pub async fn declare(
        &mut self,
        collection: &str,
        keep: i64,
        fold: i64,
    ) -> fongo_sync_sqlite::Result<Declared> {
        let unwritten = self.writes.clone();
        self.writes
            .before(&mut self.conn, &self.replica, &self.taken)
            .await;
        let declared = self
            .replica
            .declare_same(
                &mut self.conn,
                collection,
                &format!("[{keep}]"),
                &format!("[{fold}]"),
            )
            .await;
        match &declared {
            Ok(declared) => {
                self.writes.touched(&declared.touched);
                self.writes.after(&mut self.conn, &self.replica).await;
            }
            // What the application wrote since the last collect is still to be collected.
            Err(_) => self.writes = unwritten,
        }
        self.midway().await;
        declared
    }

    /// Takes what `hub` holds past this peer's cursor.
    pub async fn pull(&mut self, hub: &[Change]) -> Applied {
        let applied = self.apply(&hub[self.cursor..]).await;
        self.cursor = hub.len();
        applied
    }

    pub async fn sync(&mut self, hub: &mut Vec<Change>) -> Applied {
        self.push(hub).await;
        self.pull(hub).await
    }

    /// Counts the work SQLite does on this connection from now on, in thousands of virtual
    /// machine instructions.
    pub async fn count_work(&mut self) -> Arc<AtomicU64> {
        let work = Arc::new(AtomicU64::new(0));
        let counter = work.clone();
        let mut handle = super::lock(&mut self.conn).await;
        handle.set_progress_handler(1000, move || {
            counter.fetch_add(1, Ordering::Relaxed);
            true
        });
        work
    }
}

pub async fn make(n: usize, schema: &[&str], registry: impl Fn() -> Registry) -> Vec<Peer> {
    let mut all = Vec::new();
    for _ in 0..n {
        all.push(Peer::new(schema, registry()).await);
    }
    all
}

/// Every peer sends and takes everything, until a round sends nothing.
pub async fn settle(peers: &mut [Peer], hub: &mut Vec<Change>) {
    for _ in 0..20 {
        let before = hub.len();
        for peer in peers.iter_mut() {
            peer.sync(hub).await;
        }
        let mut quiet = hub.len() == before && peers.iter().all(|p| p.cursor == hub.len());
        // A change made by the last apply of a round is not sent until the next.
        for peer in peers.iter_mut() {
            peer.replica.collect(&mut peer.conn).await.unwrap();
            let left = peer.replica.outbox(&mut peer.conn, 1).await.unwrap();
            quiet &= left.changes.is_empty();
        }
        if quiet {
            return;
        }
    }
    panic!("the peers never stopped sending");
}

/// Each peer shows the model's view of what it has taken in, and all show the same rows.
pub async fn same_everywhere(peers: &mut [Peer], rows: &str) -> Vec<String> {
    for peer in peers.iter_mut() {
        peer.settled().await;
    }
    let everything: Vec<Change> = peers.iter().flat_map(|p| p.taken.iter().cloned()).collect();
    for (i, peer) in peers.iter().enumerate() {
        if let Err(e) = peer.writes.kept(peer.replica.registry(), &everything) {
            panic!("peer {i}: {e}");
        }
    }
    let first = peers[0].lines(rows).await;
    for (i, peer) in peers.iter_mut().enumerate().skip(1) {
        assert_eq!(peer.lines(rows).await, first, "peer {i} shows other rows");
    }
    first
}

pub fn later() {
    std::thread::sleep(std::time::Duration::from_millis(5));
}
