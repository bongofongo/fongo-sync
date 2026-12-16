//! [`Blocking`]: this crate's calls for an application with no async code of its own.
//!
//! A [`Blocking`] owns a tokio runtime and runs any future given to it, such as
//! [`Library::open`](crate::Library::open), [`Library::sync_stored`](crate::Library::sync_stored)
//! or [`Library::notices`](crate::Library::notices), to completion on the calling thread. The
//! application names no tokio type for these.
//!
//! ```no_run
//! use fongo_sync_app::{Blocking, Config, IdentityFile, Library};
//! # fn sketch(
//! #     config: Config,
//! #     transport: impl fongo_sync_client::Transport,
//! #     store: IdentityFile,
//! #     now: impl Fn() -> u64 + Sync,
//! # ) -> Result<(), Box<dyn std::error::Error>> {
//! let blocking = Blocking::new()?;
//! let library = blocking.run(Library::open(config, (), &()))??.library;
//! blocking.run(library.settle())??;
//! let synced = blocking.run(library.sync_stored(&transport, &store, now, &mut ()))??;
//! let notices = blocking.run(library.notices())??;
//! blocking.close()?;
//! # let _ = (synced, notices);
//! # Ok(())
//! # }
//! ```
//!
//! What a call that is stopped ([`Blocking::stop`]) or panics leaves is what dropping its future
//! leaves: what its transactions committed stays, and the one under way is rolled back when its
//! connection closes. A connection a call drops rather than closes is closed by its own sqlx
//! thread, once the statement that thread is running ends, so its lock outlives the call by that
//! statement.
//!
//! The runtime runs on the threads that call [`Blocking::run`], and on its blocking pool: tasks
//! it spawned, such as an HTTP client's connections, go on only during a call. A transport whose
//! client keeps connections, as `HttpTransport` does, keeps them on this runtime: use it with
//! one [`Blocking`].

use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;

use tokio::runtime::{Builder, Handle, Runtime};
use tokio::sync::watch;

/// Why [`Blocking::run`] or [`Blocking::close`] did not do what was asked.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum BlockingError {
    /// [`Blocking::stop`] was called while the call ran; its future was dropped.
    #[error("the call was stopped")]
    Stopped,
    /// The call was made on a thread where a tokio runtime is current: nothing was run. There
    /// waiting would block the runtime, as in a task or in one of the library's hooks; or would
    /// not, as in `spawn_blocking` or after `Handle::enter`, which cannot be told apart from the
    /// first and are refused too. From [`Blocking::close`], it did not wait; see there.
    #[error("a blocking call was made inside an async runtime")]
    InsideRuntime,
}

/// A runtime of its own that runs this crate's futures to completion on the calling thread.
///
/// It is `Send` and `Sync`, and every call takes `&self`: calls from several threads run at once,
/// each on its own thread, and none waits for another's to end. What the library keeps apart,
/// such as two syncs of one library, it keeps apart as it does for async callers. A call made
/// from inside a call, as by a hook, fails with [`BlockingError::InsideRuntime`] rather than
/// wait for itself. Nothing can drop it while a call runs, since that call borrows it.
///
/// A panic in the future, as in a hook, unwinds out of [`Blocking::run`] to its caller, and
/// leaves the runtime and the library usable: the next call runs as any other would.
#[derive(Debug)]
pub struct Blocking {
    runtime: Option<Runtime>,
    stops: watch::Sender<u64>,
}

impl Blocking {
    /// A runtime of tokio's current-thread kind, with every driver the build has enabled, so that
    /// timers and an HTTP client's sockets work.
    pub fn new() -> std::io::Result<Blocking> {
        let runtime = Builder::new_current_thread().enable_all().build()?;
        Ok(Blocking {
            runtime: Some(runtime),
            stops: watch::Sender::new(0),
        })
    }

    /// Runs `future` to completion on this thread, or until [`Blocking::stop`]. Where a tokio
    /// runtime is current it runs nothing and fails with [`BlockingError::InsideRuntime`].
    ///
    /// The future is dropped inside this runtime however the call ends, so that what it drops
    /// can still hand work to the runtime, as a [`Run`](crate::Run) dropped without its end does.
    pub fn run<F: Future>(&self, future: F) -> Result<F::Output, BlockingError> {
        if Handle::try_current().is_ok() {
            return Err(BlockingError::InsideRuntime);
        }
        let Some(runtime) = &self.runtime else {
            unreachable!("the runtime is taken only by close and drop, which own the Blocking");
        };
        // Declared first, so dropped last: the future is dropped in the runtime's context, where
        // what it drops can still hand work to the runtime that close then waits for.
        let _context = runtime.enter();
        let mut stops = self.stops.subscribe();
        let mut future = pin!(future);
        let mut stopped = pin!(stops.changed());
        runtime.block_on(poll_fn(|cx| {
            if stopped.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Err(BlockingError::Stopped));
            }
            future.as_mut().poll(cx).map(Ok)
        }))
    }

    /// Stops every call of this [`Blocking`] running now, on any thread, not one: each polls its
    /// future no more, even where it would finish, drops it and returns
    /// [`BlockingError::Stopped`]. A stop made while a call polls its future stops that call too.
    /// A call that begins after it runs as usual.
    pub fn stop(&self) {
        self.stops
            .send_modify(|stops| *stops = stops.wrapping_add(1));
    }

    /// Ends the runtime: tasks it spawned are dropped, and it waits for the threads of its
    /// blocking pool to end. Work they have begun is finished; work handed to the pool and not
    /// begun may be dropped unrun, as tokio drops it, but a [`Scheduler`](crate::Scheduler)'s
    /// change, such as a run's end waiting for another process's lock, is then made by the
    /// thread that drops it. If the system refused the pool a thread, that change may be lost.
    /// Dropping does the same. Where a tokio runtime is current, it drops the tasks, leaves the
    /// pool to end on its own and fails with [`BlockingError::InsideRuntime`].
    pub fn close(mut self) -> Result<(), BlockingError> {
        self.shut_down()
    }

    fn shut_down(&mut self) -> Result<(), BlockingError> {
        let Some(runtime) = self.runtime.take() else {
            return Ok(());
        };
        if Handle::try_current().is_ok() {
            // Dropping a runtime here would panic where waiting is not allowed.
            runtime.shutdown_background();
            return Err(BlockingError::InsideRuntime);
        }
        drop(runtime);
        Ok(())
    }
}

impl Drop for Blocking {
    fn drop(&mut self) {
        let _ = self.shut_down();
    }
}
