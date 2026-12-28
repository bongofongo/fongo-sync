//! A connection whose statements are answered only between the polls of a call on it, so that the
//! call waits at each of them. sqlx runs a statement on a thread of the connection's own: on a
//! busy machine that thread has often answered before the call first looks, and the call then goes
//! on without waiting, which gives a test that drops calls where they wait nowhere to drop it.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use sqlx::{Connection, SqliteConnection};

/// Whether a poll is under way, and the word that it ended.
type Polling = Arc<(Mutex<bool>, Condvar)>;

pub struct Held(Polling);

impl Held {
    /// Has every statement on `conn` that runs during a [`Held::poll`] end only once the poll has.
    /// Each time SQLite asks whether to go on, a few times in a short statement, it waits at most
    /// `patience`: a call that waits for a statement without giving way, inside one poll, would
    /// otherwise never go on.
    pub async fn new(conn: &mut SqliteConnection, patience: Duration) -> Held {
        let polling = Polling::default();
        let seen = polling.clone();
        conn.ping().await.unwrap();
        // SQLite calls this at least once in each statement, before the statement ends.
        conn.lock_handle()
            .await
            .unwrap()
            .set_progress_handler(1, move || {
                let (under_way, ended) = &*seen;
                let under_way = under_way.lock().unwrap();
                drop(
                    ended
                        .wait_timeout_while(under_way, patience, |p| *p)
                        .unwrap(),
                );
                true
            });
        Held(polling)
    }

    /// Polls `call`, whose statements are answered only after.
    pub fn poll<F: Future>(&self, call: Pin<&mut F>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let (under_way, ended) = &*self.0;
        *under_way.lock().unwrap() = true;
        let polled = call.poll(cx);
        *under_way.lock().unwrap() = false;
        ended.notify_all();
        polled
    }
}
