//! The two ways the client begins a transaction, so that each says whether it writes. A test
//! (`tests/begins.rs`) holds every transaction in this crate to them.

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Wake};
use std::thread::{self, Thread};

use sqlx::{Connection, Sqlite, SqliteConnection, Transaction};

use crate::error::Error;
use crate::state::META;

/// Takes the write lock and changes nothing.
const TAKE_THE_LOCK: &str = "UPDATE main.fongo_client_meta SET layout = layout WHERE 0";

/// Begins a transaction that may write, taking SQLite's write lock with its first statement, so
/// that while another connection writes it waits in the busy handler: one whose first statement
/// read would fail at once at its first write, as SQLite calls no busy handler where a read would
/// turn into a write. The client's meta table, which that statement names, is made first where it
/// is missing.
///
/// Not `BEGIN IMMEDIATE`: sqlx refuses a begin of its caller's wording inside a transaction, and
/// its refusal rolls back the transaction it was called in.
///
/// Inside a transaction the connection already has open, as where an application calls the
/// client inside one of its own, this is only a savepoint of it, and its first write cannot wait
/// for the lock: the statement before it, which makes the client's meta table where it is
/// missing, has already read the schema in that transaction. To wait, the application begins its
/// transaction `BEGIN IMMEDIATE`.
pub(crate) async fn writing(conn: &mut SqliteConnection) -> Result<Transaction<'_, Sqlite>, Error> {
    sqlx::query(META).execute(&mut *conn).await?;
    let mut tx = begin(conn).await?;
    sqlx::query(TAKE_THE_LOCK).execute(&mut *tx).await?;
    Ok(tx)
}

/// Begins a transaction that only reads, so that its reads see one state of the database, and
/// that is ended with a rollback. It takes no lock until its first read. Nothing in it may write;
/// a transaction that does begins with [`writing`].
pub(crate) async fn reading(conn: &mut SqliteConnection) -> Result<Transaction<'_, Sqlite>, Error> {
    begin(conn).await
}

/// `conn.begin()`, which leaves a transaction the connection already has open as it was, wherever
/// the call is dropped.
///
/// sqlx 0.9 queues a rollback for a begin dropped before its answer came, and its worker undoes
/// that begin besides: of a savepoint, the rollback then ends the transaction around it, with what
/// the application wrote there, and the application's own commit succeeds with nothing to commit.
/// So inside a transaction the begin is polled to its end without giving way. It is one
/// `SAVEPOINT`, which waits for no lock, on a connection whose earlier commands the ping has seen
/// run.
async fn begin(conn: &mut SqliteConnection) -> Result<Transaction<'_, Sqlite>, Error> {
    if !conn.is_in_transaction() {
        return Ok(conn.begin().await?);
    }
    conn.ping().await?;
    Ok(finish(conn.begin())?)
}

/// Runs `future` to its end on this thread, which sleeps while it waits.
fn finish<T>(future: impl Future<Output = T>) -> T {
    struct Unpark(Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Arc::new(Unpark(thread::current())).into();
    let mut context = Context::from_waker(&waker);
    let mut future = pin!(future);
    loop {
        match future.as_mut().poll(&mut context) {
            Poll::Ready(out) => return out,
            Poll::Pending => thread::park(),
        }
    }
}
