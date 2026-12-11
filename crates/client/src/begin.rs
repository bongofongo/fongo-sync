//! The two ways the client begins a transaction, so that each says whether it writes. A test
//! (`tests/begins.rs`) holds every transaction in this crate to them.

use sqlx::{Connection, Sqlite, SqliteConnection, Transaction};

use crate::error::Error;

/// Begins a transaction that may write. It takes SQLite's write lock as it begins, so that while
/// another connection writes it waits in the busy handler: one begun deferred that read first
/// would fail at once at its first write, as SQLite calls no busy handler where a read would turn
/// into a write. Inside a transaction already open it is a savepoint of that transaction.
pub(crate) async fn writing(conn: &mut SqliteConnection) -> Result<Transaction<'_, Sqlite>, Error> {
    if conn.is_in_transaction() {
        return Ok(conn.begin().await?);
    }
    Ok(conn.begin_with("BEGIN IMMEDIATE").await?)
}

/// Begins a transaction that only reads, so that its reads see one state of the database, and
/// that is ended with a rollback. It takes no lock until its first read. Nothing in it may write;
/// a transaction that does begins with [`writing`].
pub(crate) async fn reading(conn: &mut SqliteConnection) -> Result<Transaction<'_, Sqlite>, Error> {
    Ok(conn.begin().await?)
}
