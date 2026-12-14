//! The two ways the client begins a transaction, so that each says whether it writes. A test
//! (`tests/begins.rs`) holds every transaction in this crate to them.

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
/// Not `BEGIN IMMEDIATE`: sqlx checks a begin of its caller's wording after the database has run
/// it and before the transaction exists to roll it back, and a future dropped between the two
/// leaves the transaction open on the connection, holding the lock, with nothing to end it.
///
/// Inside a transaction the connection already has open, as where an application calls the
/// client inside one of its own, this is only a savepoint of it, and its first write cannot wait
/// for the lock: the statement before it, which makes the client's meta table where it is
/// missing, has already read the schema in that transaction. To wait, the application begins its
/// transaction `BEGIN IMMEDIATE`.
pub(crate) async fn writing(conn: &mut SqliteConnection) -> Result<Transaction<'_, Sqlite>, Error> {
    sqlx::query(META).execute(&mut *conn).await?;
    let mut tx = conn.begin().await?;
    sqlx::query(TAKE_THE_LOCK).execute(&mut *tx).await?;
    Ok(tx)
}

/// Begins a transaction that only reads, so that its reads see one state of the database, and
/// that is ended with a rollback. It takes no lock until its first read. Nothing in it may write;
/// a transaction that does begins with [`writing`].
pub(crate) async fn reading(conn: &mut SqliteConnection) -> Result<Transaction<'_, Sqlite>, Error> {
    Ok(conn.begin().await?)
}
