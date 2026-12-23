//! Seeded schedules: writes, syncs and delivery faults drawn from a seed, played against
//! several replicas through one [`TestServer`], then settled and checked.
//!
//! A [`Schedule`] is a function of its seed, and prints one step a line, so a seed that fails
//! can be read and played again. The application says how each replica writes and syncs, through
//! [`Replicas`]: with its own statements, and with its own sync where it has one around the
//! client's. [`Writes`] is [`Replicas`] over [`Device`]s and a closure that draws a statement.
//!
//! A sync the schedule arms a [`Fault`] for may fail; every other sync must not, nor any write. A
//! replica may go away in the middle of a sync, its sync dropped unfinished as when the program
//! is ended, and come back once the others have settled without it. Once the schedule has played, [`play`] syncs every replica in turn, with the server behaving,
//! until no replica needs another pass. [`assert_settled`] then checks that nothing is left held,
//! uncollected or unsent, that no change was sealed twice, and that the replicas converged.
//!
//! ```
//! use fongo_sync_client::sqlite::{Collection, Registry, Replica};
//! use fongo_sync_testkit::seeded::{Rng, Schedule, Writes, assert_settled, play};
//! use fongo_sync_testkit::{Device, TestServer, join, new_library};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), fongo_sync_client::Error> {
//! let schema = ["CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, year INTEGER)"];
//! let registry = Registry::new(vec![
//!     Collection::minted("books", "books", "id").field("title").field("year"),
//! ])?;
//!
//! let server = TestServer::new();
//! let first = new_library(&server).await?;
//! let second = join(&server, &first).await?;
//! let keys = first.library().clone();
//! let mut devices = vec![
//!     Device::in_memory(&schema, Replica::new(registry.clone()), first).await?,
//!     Device::in_memory(&schema, Replica::new(registry), second).await?,
//! ];
//!
//! let write = |_device: usize, rng: &mut Rng| match rng.below(2) {
//!     0 => "INSERT INTO books (title) VALUES ('Middlemarch')".to_owned(),
//!     _ => format!("UPDATE books SET year = {}", 1871 + rng.below(3)),
//! };
//! let schedule = Schedule::draw(7, devices.len(), 24);
//! play(&schedule, &server, &mut Writes { devices: &mut devices, write })
//!     .await
//!     .unwrap_or_else(|failed| panic!("{failed}\n{schedule}"));
//! assert_settled(&mut devices, &server, &keys).await;
//! # Ok(())
//! # }
//! ```

use std::fmt;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;

use fongo_sync_client::protocol::LibraryKeys;
use fongo_sync_client::sqlite::Replica;
use fongo_sync_client::{Error, SyncReport};
use sqlx::sqlite::SqliteConnection;

use crate::{Device, Endpoint, TestServer, assert_converged};

/// A stream of numbers drawn from a seed (SplitMix64): the same seed, the same stream.
#[derive(Debug, Clone)]
pub struct Rng {
    state: u64,
}

impl Rng {
    pub fn new(seed: u64) -> Rng {
        Rng { state: seed }
    }

    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A number below `n`, which must not be 0.
    pub fn below(&mut self, n: usize) -> usize {
        assert!(n > 0, "a number below 0");
        (self.next_u64() % n as u64) as usize
    }

    /// True one time in `n`, on average.
    pub fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }
}

/// A failure the server makes during one sync, then no longer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Fault {
    /// The sync's `nth` request to `endpoint` never reaches the server.
    Drop { endpoint: Endpoint, nth: usize },
    /// The sync's `nth` request to `endpoint` is carried out, but the device never learns that
    /// it was: it reads again what it read, or sends again what it sent, and the server answers
    /// an envelope it holds at its position.
    ResetAfter { endpoint: Endpoint, nth: usize },
    /// As [`Fault::ResetAfter`] on the sync's first append, and the server stores the envelope
    /// sent again a second time: every device reads it twice.
    StoredTwice,
    /// Reads see the log without its last `behind` envelopes, as from a server's replica that
    /// lags; but never less of it than the log held when the replica's last sync ended, which it
    /// may have read: the protocol has a server never show a log shorter than one it has served,
    /// and to a device that read further such a log has lost envelopes
    /// ([`TestServer::lag_reads`]). With one library on the server.
    Lag { behind: usize },
    /// The log is read in pages of one envelope.
    SmallPages,
}

impl Fault {
    fn draw(rng: &mut Rng) -> Fault {
        let nth = 1 + rng.below(2);
        let endpoint = if rng.one_in(2) {
            Endpoint::Append
        } else {
            Endpoint::Read
        };
        match rng.below(5) {
            0 => Fault::Drop { endpoint, nth },
            1 => Fault::ResetAfter { endpoint, nth },
            2 => Fault::StoredTwice,
            3 => Fault::Lag {
                behind: 1 + rng.below(4),
            },
            _ => Fault::SmallPages,
        }
    }

    fn arm(self, server: &TestServer, seen: usize) {
        match self {
            Fault::Drop { endpoint, nth } => server.drop_at(endpoint, nth),
            Fault::ResetAfter { endpoint, nth } => server.reset_after(endpoint, nth),
            Fault::StoredTwice => {
                server.store_duplicates(true);
                server.reset_after(Endpoint::Append, 1);
            }
            Fault::Lag { behind } => {
                server.lag_reads(Some(server.log_len().saturating_sub(behind).max(seen)));
            }
            Fault::SmallPages => server.page_batches(1),
        }
    }
}

fn disarm(server: &TestServer, pages: u32) {
    server.behave();
    server.store_duplicates(false);
    server.page_batches(pages);
}

/// One step of a schedule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Step {
    /// The replica writes, as the application would.
    Write(usize),
    /// The replica syncs, and must not fail.
    Sync(usize),
    /// The replica syncs while the server makes the fault, and may fail.
    Faulty(usize, Fault),
    /// The replica goes away in the middle of a sync: the sync is dropped, unfinished, when its
    /// `nth` request reaches the server, as when the program is ended. It syncs no more until
    /// [`Step::Back`], though it may still write.
    Away { replica: usize, nth: usize },
    /// The others settle, then the replica that went away syncs,
    /// and must not fail.
    Back(usize),
}

/// Writes, syncs and faults drawn from a seed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Schedule {
    pub seed: u64,
    pub steps: Vec<Step>,
}

impl Schedule {
    /// About `len` steps over `replicas` replicas: about half of them writes, one sync in three
    /// faulty, and now and then, where there are two replicas or more, one going away and coming
    /// back, which it does by the end.
    pub fn draw(seed: u64, replicas: usize, len: usize) -> Schedule {
        let mut rng = Rng::new(seed);
        let mut steps = Vec::with_capacity(len + 1);
        let mut away = None;
        for _ in 0..len {
            let mut replica = rng.below(replicas);
            if let Some(gone) = away {
                if rng.one_in(8) {
                    steps.push(Step::Back(gone));
                    away = None;
                    continue;
                }
                if replica == gone && !rng.one_in(2) {
                    steps.push(Step::Write(gone));
                    continue;
                }
                if replica == gone {
                    replica = (gone + 1 + rng.below(replicas - 1)) % replicas;
                }
            } else if replicas > 1 && rng.one_in(16) {
                steps.push(Step::Away {
                    replica,
                    nth: 1 + rng.below(4),
                });
                away = Some(replica);
                continue;
            }
            steps.push(match rng.below(6) {
                0..=2 => Step::Write(replica),
                3 | 4 => Step::Sync(replica),
                _ => Step::Faulty(replica, Fault::draw(&mut rng)),
            });
        }
        if let Some(gone) = away {
            steps.push(Step::Back(gone));
        }
        Schedule { seed, steps }
    }
}

impl fmt::Display for Schedule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "schedule of seed {}:", self.seed)?;
        for (i, step) in self.steps.iter().enumerate() {
            match step {
                Step::Write(r) => writeln!(f, "{i:4}  {r} writes")?,
                Step::Sync(r) => writeln!(f, "{i:4}  {r} syncs")?,
                Step::Faulty(r, fault) => writeln!(f, "{i:4}  {r} syncs, {fault:?}")?,
                Step::Away { replica, nth } => {
                    writeln!(f, "{i:4}  {replica} goes away at its sync's request {nth}")?;
                }
                Step::Back(r) => writeln!(f, "{i:4}  the others settle, then {r} comes back")?,
            }
        }
        Ok(())
    }
}

/// The replicas a schedule plays against, as the application writes and syncs them.
pub trait Replicas {
    type Error: fmt::Debug;

    /// How many replicas there are; a schedule names them from 0.
    fn count(&self) -> usize;

    /// Replica `replica` writes, as the application would, drawing what it writes from `rng`.
    fn write(
        &mut self,
        replica: usize,
        rng: &mut Rng,
    ) -> impl Future<Output = Result<(), Self::Error>>;

    /// Syncs replica `replica` with `server`. Return true if any changes moved
    /// or the client needs another sync. For a single client round use [`needs_another_pass`].
    fn sync(
        &mut self,
        replica: usize,
        server: &TestServer,
    ) -> impl Future<Output = Result<bool, Self::Error>>;

    /// One sync during settling. The first result is the answer of [`Replicas::sync`].
    /// Where a pull still has pages to read, return its durable log position as
    /// well, so advancing through a long backlog does not exhaust the pass limit.
    /// The default makes one ordinary sync with no position to report.
    fn settling_sync(
        &mut self,
        replica: usize,
        server: &TestServer,
    ) -> impl Future<Output = Result<(bool, Option<u64>), Self::Error>> {
        async move { Ok((self.sync(replica, server).await?, None)) }
    }
}

/// What [`play`] saw.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Played {
    /// Syncs, settling ones included.
    pub syncs: usize,
    /// The faulty syncs that failed, by step, with their errors.
    pub failed: Vec<(usize, String)>,
    /// Syncs dropped unfinished as their replica went away; the others finished first.
    pub away: usize,
    /// Passes over every replica it took to settle, the quiet one included.
    pub passes: usize,
}

/// Why [`play`] stopped.
#[derive(Debug)]
pub enum Failed<E> {
    /// A write failed.
    Write { step: usize, error: E },
    /// A sync with no fault armed failed.
    Sync { step: usize, error: E },
    /// A sync failed while settling, with the server behaving: at the end, or before a replica
    /// came back.
    Settling { pass: usize, error: E },
    /// The replicas still needed another sync after this many passes.
    NeverSettled { passes: usize },
}

impl<E: fmt::Debug> fmt::Display for Failed<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Failed::Write { step, error } => {
                write!(f, "the write of step {step} failed: {error:?}")
            }
            Failed::Sync { step, error } => write!(f, "the sync of step {step} failed: {error:?}"),
            Failed::Settling { pass, error } => {
                write!(f, "a sync of settling pass {pass} failed: {error:?}")
            }
            Failed::NeverSettled { passes } => {
                write!(f, "the replicas did not settle after {passes} passes")
            }
        }
    }
}

/// A device can spend many passes just reading pages. Credit each position
/// once per device, up to a fixed horizon so a writer that appends on every
/// pass cannot keep the test alive. Include uploads made in the first pass.
pub(crate) struct Passes {
    through: Option<u64>,
    furthest: Vec<u64>,
    advanced: bool,
    remaining: usize,
}

impl Passes {
    pub(crate) fn new(count: usize) -> Self {
        Self {
            through: None,
            furthest: vec![0; count],
            advanced: false,
            remaining: 16,
        }
    }

    pub(crate) fn observe(&mut self, replica: usize, position: Option<u64>) {
        if let Some(position) = position {
            let at = position.min(self.through.unwrap_or(u64::MAX));
            if at > self.furthest[replica] {
                self.furthest[replica] = at;
                self.advanced = true;
            }
        }
    }

    pub(crate) fn exhausted(&mut self, server: &TestServer) -> bool {
        self.through.get_or_insert_with(|| server.log_len() as u64);
        if !std::mem::take(&mut self.advanced) {
            self.remaining -= 1;
        }
        self.remaining == 0
    }
}

/// Plays `schedule` against `replicas` through `server`, then, with the server behaving, syncs
/// every replica in turn until none needs another pass. What a replica writes is drawn from a
/// stream of the schedule's seed, so a run is a function of the seed as far as the replicas'
/// own writes are.
///
/// Settling allows sixteen active passes, plus any passes where a replica
/// reports progress through the log as it stood after the first pass.
/// [`Writes`] reports this automatically. Other implementations can use
/// [`Replicas::settling_sync`] to report their positions.
pub async fn play<R: Replicas>(
    schedule: &Schedule,
    server: &TestServer,
    replicas: &mut R,
) -> Result<Played, Failed<R::Error>> {
    let mut rng = Rng::new(schedule.seed ^ 0x5EED_5EED_5EED_5EED);
    let mut played = Played::default();
    // How long the log was when each replica's last sync ended.
    let mut seen = vec![0; replicas.count()];
    for (step, &s) in schedule.steps.iter().enumerate() {
        match s {
            Step::Write(r) => replicas
                .write(r, &mut rng)
                .await
                .map_err(|error| Failed::Write { step, error })?,
            Step::Sync(r) => {
                played.syncs += 1;
                let synced = replicas.sync(r, server).await;
                seen[r] = server.log_len();
                synced.map_err(|error| Failed::Sync { step, error })?;
            }
            Step::Faulty(r, fault) => {
                played.syncs += 1;
                let pages = server.pages();
                fault.arm(server, seen[r]);
                let synced = replicas.sync(r, server).await;
                disarm(server, pages);
                seen[r] = server.log_len();
                if let Err(error) = synced {
                    played.failed.push((step, format!("{error:?}")));
                }
            }
            Step::Away { replica, nth } => {
                played.syncs += 1;
                server.hold_at(nth);
                let finished = {
                    let mut sync = pin!(replicas.sync(replica, server));
                    let mut held = pin!(server.held());
                    poll_fn(|cx| {
                        if let Poll::Ready(synced) = sync.as_mut().poll(cx) {
                            return Poll::Ready(Some(synced));
                        }
                        held.as_mut().poll(cx).map(|()| None)
                    })
                    .await
                };
                server.release();
                seen[replica] = server.log_len();
                match finished {
                    None => played.away += 1,
                    Some(Ok(_)) => {}
                    Some(Err(error)) => return Err(Failed::Sync { step, error }),
                }
            }
            Step::Back(r) => {
                settle(server, replicas, Some(r), &mut played, &mut seen).await?;
                played.syncs += 1;
                let synced = replicas.sync(r, server).await;
                seen[r] = server.log_len();
                synced.map_err(|error| Failed::Sync { step, error })?;
            }
        }
    }
    played.passes = settle(server, replicas, None, &mut played, &mut seen).await?;
    Ok(played)
}

/// Syncs every replica but `left_out` until none needs another pass.
/// Returns the number of passes, the quiet one included.
async fn settle<R: Replicas>(
    server: &TestServer,
    replicas: &mut R,
    left_out: Option<usize>,
    played: &mut Played,
    seen: &mut [usize],
) -> Result<usize, Failed<R::Error>> {
    let mut passes = Passes::new(replicas.count());
    let mut pass = 0;
    loop {
        pass += 1;
        let mut again = false;
        for r in (0..replicas.count()).filter(|&r| Some(r) != left_out) {
            played.syncs += 1;
            let synced = replicas.settling_sync(r, server).await;
            seen[r] = server.log_len();
            let (active, position) = synced.map_err(|error| Failed::Settling { pass, error })?;
            again |= active;
            passes.observe(r, position);
        }
        if !again {
            return Ok(pass);
        }
        if passes.exhausted(server) {
            return Err(Failed::NeverSettled { passes: pass });
        }
    }
}

/// [`Replicas`] over devices that write the statement `write` draws for them, and sync with
/// [`Device::sync`].
pub struct Writes<'a, F> {
    pub devices: &'a mut [Device],
    pub write: F,
}

impl<F: FnMut(usize, &mut Rng) -> String> Replicas for Writes<'_, F> {
    type Error = Error;

    fn count(&self) -> usize {
        self.devices.len()
    }

    async fn write(&mut self, replica: usize, rng: &mut Rng) -> Result<(), Error> {
        let statement = (self.write)(replica, rng);
        self.devices[replica].execute(&statement).await.map(|_| ())
    }

    async fn sync(&mut self, replica: usize, server: &TestServer) -> Result<bool, Error> {
        let report = self.devices[replica].sync(server).await?;
        Ok(needs_another_pass(&report))
    }

    async fn settling_sync(
        &mut self,
        replica: usize,
        server: &TestServer,
    ) -> Result<(bool, Option<u64>), Error> {
        self.devices[replica].settling_sync(server).await
    }
}

/// Whether a sync sent or received any change.
pub fn moved(report: &SyncReport) -> bool {
    report.sent > 0 || report.received > 0
}

/// Whether settling should continue after this sync. A pull can exhaust its
/// page budget without receiving changes, for example while rehashing an old
/// log or reading refused envelopes. A concurrent sender can defer a send.
pub fn needs_another_pass(report: &SyncReport) -> bool {
    moved(report) || report.more || report.sending_elsewhere
}

/// What a replica that has settled should not hold, one line each: entities whose rows wait,
/// rows written and not collected, and changes collected and not acknowledged.
pub async fn left_over(
    conn: &mut SqliteConnection,
    replica: &Replica,
) -> Result<Vec<String>, Error> {
    let inspection = replica.inspect(conn).await?;
    let mut left = Vec::new();
    for (collection, gid) in &inspection.held {
        left.push(format!("held: {collection} {}", gid.to_hex()));
    }
    for (collection, key) in &inspection.uncollected {
        left.push(format!("uncollected: {collection} {key}"));
    }
    if let Some((first, last)) = replica.undelivered(conn).await? {
        left.push(format!("undelivered: changes from {first} to {last} ms"));
    }
    Ok(left)
}

/// Panics unless every device has settled ([`left_over`] is empty for each), no change of the
/// library was sealed twice ([`TestServer::sealed_twice`]) and the devices converged
/// ([`assert_converged`]). The rows.
pub async fn assert_settled(
    devices: &mut [Device],
    server: &TestServer,
    keys: &LibraryKeys,
) -> Vec<String> {
    for (i, device) in devices.iter_mut().enumerate() {
        let left = left_over(&mut device.conn, &device.replica)
            .await
            .expect("what a device holds");
        assert!(left.is_empty(), "device {i} has not settled:\n{left:#?}");
    }
    let twice = server.sealed_twice(keys);
    assert!(twice.is_empty(), "changes sealed twice:\n{twice:#?}");
    assert_converged(devices).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_new_positions_in_the_initial_backlog_extend_settling() {
        let server = TestServer::new();
        crate::new_library(&server).await.unwrap();
        let mut passes = Passes::new(2);
        // The first pass uploaded the backlog. Both devices may read it,
        // even one well behind the other.
        server.append_raw(&[0; 8]);
        server.repeat_last(19);
        for device in 0..2 {
            for position in 1..=20 {
                passes.observe(device, Some(position));
                assert!(!passes.exhausted(&server));
            }
        }
        // One device rereads earlier pages, the other follows a log that
        // never stops growing. Neither can extend settling any further.
        for pass in 1..=16 {
            server.append_raw(&[0; 8]);
            passes.observe(0, Some(19 + pass % 2));
            passes.observe(1, Some(20 + pass));
            assert_eq!(passes.exhausted(&server), pass == 16);
        }
    }

    #[test]
    fn without_positions_settling_still_has_sixteen_passes() {
        let server = TestServer::new();
        let mut passes = Passes::new(1);
        for pass in 1..=16 {
            passes.observe(0, None);
            assert_eq!(passes.exhausted(&server), pass == 16);
        }
    }
}
