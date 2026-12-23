use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use fongo_sync_client::Pace;
use tokio::time::Instant;

/// How long the writers to one database may hold SQLite's write lock, summed over their
/// transactions, before they leave it free for a pause: a sync and the application's own bulk
/// writers, such as an import, count one budget, so that together they leave the lock free as
/// often as one of them alone would. A writer waiting in SQLite's busy handler, which sleeps up to
/// 100 ms between tries, then wakes inside a pause. The numbers are a sync's: [`Pace::hold`] and
/// [`Pace::pause`].
///
/// Keep one per database, shared (in an `Arc`) by every task that writes much to it. It counts
/// time; it does not keep two writers apart. Writers that run at once each take the lock in the
/// other's pause, so give them turns as well, one at a time, and have each wait for
/// [`Pacer::ready`] once it has its turn: one that waits first and then for its turn may find the
/// writer before it has spent the budget, and take the lock in the pause.
///
/// A bulk writer, in its turn, asks before each transaction and ends it when the budget is spent:
///
/// ```
/// # use fongo_sync_app::Pacer;
/// # async fn import(pacer: &Pacer, turns: &tokio::sync::Mutex<()>, rows: &[u32]) {
/// let mut left = rows;
/// while !left.is_empty() {
///     let turn = turns.lock().await;
///     pacer.ready().await;
///     // BEGIN IMMEDIATE
///     let hold = pacer.begin();
///     let mut written = 0;
///     for _row in left {
///         // write the row
///         written += 1;
///         if hold.spent() {
///             break;
///         }
///     }
///     // COMMIT
///     hold.end();
///     drop(turn);
///     left = &left[written..];
/// }
/// # }
/// ```
///
/// A sync, in its turn, waits for [`Pacer::ready`] too, takes its pace from [`Pacer::pace_for_sync`], and gives
/// [`SyncReport::held`](fongo_sync_client::SyncReport::held) to [`Pacer::synced`] when it ends.
#[derive(Debug)]
pub struct Pacer {
    hold: Duration,
    pause: Duration,
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    /// How long writers have held the lock since they last left it free for the pause.
    held: Duration,
    /// When the last of their transactions ended.
    ended: Option<Instant>,
    /// Start of the latest requested pause. Its end may be beyond the clock's range.
    pause_started: Option<Instant>,
}

impl Default for Pacer {
    /// [`Pace::default`]'s hold and pause.
    fn default() -> Pacer {
        let pace = Pace::default();
        Pacer::new(pace.hold, pace.pause)
    }
}

impl Pacer {
    /// Writers leave the lock free for `pause` once they have held it for `hold`. A zero pause
    /// never waits.
    pub fn new(hold: Duration, pause: Duration) -> Pacer {
        Pacer {
            hold,
            pause,
            state: Mutex::default(),
        }
    }

    pub fn hold(&self) -> Duration {
        self.hold
    }

    pub fn pause(&self) -> Duration {
        self.pause
    }

    /// Waits until a writer may take the lock: where writers have held it for the hold since
    /// they last left it free, until the pause has passed since the last of them ended, and after
    /// [`Pacer::after_another_writer`], until the pause has passed since that call,
    /// even if it came while this writer was waiting.
    ///
    /// Call it in the writer's turn, right before it takes the lock: what it waits for is what
    /// the writers before it held.
    pub async fn ready(&self) {
        while let Some(left) = self.remaining_pause() {
            tokio::time::sleep(left).await;
        }
    }

    /// Whether [`Pacer::ready`] would answer at once.
    pub(crate) fn is_ready(&self) -> bool {
        self.remaining_pause().is_none()
    }

    fn remaining_pause(&self) -> Option<Duration> {
        let mut state = self.state();
        if state.held >= self.hold {
            state.held = Duration::ZERO;
            state.pause_started = state.pause_started.max(state.ended);
        }
        let left = self.pause.saturating_sub(state.pause_started?.elapsed());
        (!left.is_zero()).then_some(left)
    }

    /// Starts counting a transaction that has just taken the lock, after [`Pacer::ready`]. The
    /// count starts again where the lock has been free for the pause since the last writer
    /// ended.
    pub fn begin(&self) -> Hold<'_> {
        let began = Instant::now();
        let mut state = self.state();
        if state
            .ended
            .is_none_or(|ended| began.duration_since(ended) >= self.pause)
        {
            state.held = Duration::ZERO;
        }
        Hold { pacer: self, began }
    }

    /// `pace` with this pacer's hold and pause, and with [`Pace::held`] what writers have held
    /// since they last left the lock free, so that a sync starting now pauses where they would
    /// have. Call it after [`Pacer::ready`].
    pub fn pace_for_sync(&self, pace: Pace) -> Pace {
        let state = self.state();
        let held = match state.ended {
            Some(ended) if ended.elapsed() < self.pause => state.held,
            _ => Duration::ZERO,
        };
        Pace {
            hold: self.hold,
            pause: self.pause,
            held,
            ..pace
        }
    }

    /// Counts a sync that has just ended, having held the lock for `held` since it last paused:
    /// its [`SyncReport::held`](fongo_sync_client::SyncReport::held).
    pub fn synced(&self, held: Duration) {
        let mut state = self.state();
        state.held = held;
        state.ended = Some(Instant::now());
    }

    /// Another writer, perhaps in another process, may just have held the lock for a whole hold
    /// without this pacer counting it, as when a turn was waited for: the next writer leaves the
    /// lock free for the pause first.
    pub fn after_another_writer(&self) {
        let mut state = self.state();
        state.pause_started = Some(Instant::now());
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// One transaction's hold of the lock, counted when it ends or is dropped.
#[derive(Debug)]
#[must_use = "a hold is counted when it ends"]
pub struct Hold<'a> {
    pacer: &'a Pacer,
    began: Instant,
}

impl Hold<'_> {
    /// Whether this transaction has used what is left of the hold, and should commit before it
    /// writes more.
    pub fn spent(&self) -> bool {
        self.pacer.state().held.saturating_add(self.began.elapsed()) >= self.pacer.hold
    }

    /// Ends the transaction's hold. Dropping it does the same.
    pub fn end(self) {}
}

impl Drop for Hold<'_> {
    fn drop(&mut self) {
        let mut state = self.pacer.state();
        state.held = state.held.saturating_add(self.began.elapsed());
        state.ended = Some(Instant::now());
    }
}
