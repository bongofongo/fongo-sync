//! Moving a database's replica from one library to another, keeping what it holds.

use fongo_sync_protocol::LibraryId;
use fongo_sync_sqlite::Replica;
use sqlx::{Connection, SqliteConnection};

use crate::error::Error;
use crate::losses::Checked;
use crate::state;
use crate::sync::in_transaction;

/// Moves this database from the library `checked` is of to library `to`, keeping the replica, its entity ids,
/// its node and its clock, and sends everything it holds to `to`. Returns how many changes it put
/// in the outbox, which the next syncs of `to` send besides what the outbox held already.
///
/// For a library the server deleted ([`crate::Standing::LibraryDeleted`]), or one the devices
/// leave for another, on this server or another. Uninstalling the replica and joining afresh
/// would give every row new entity ids on each device, so a row more than one device held would
/// arrive once from each; moved so, every device keeps its ids, and the merge keeps one copy of
/// each row. The order:
///
/// 1. stop every sync, transfer and fetch of `from`, the library left, on this database, and call
///    [`crate::check_move`], which refuses where only `from`'s server, or another device, has
///    something this one would give up;
/// 2. create the new library ([`crate::create_library_with`]), or join it once another device has
///    ([`crate::join_library_with`]), and keep its credentials where the application keeps
///    secrets, syncing nothing with them yet;
/// 3. call this, then switch the database to the new credentials, ideally in one transaction with
///    this call;
/// 4. sync, upload and download with the new credentials, as on any device.
///
/// The move comes before the switch: a sync of `to` sends what the outbox holds, not what `from`
/// took already, so were `to` synced and the move never made, the rows this replica sent to `from`
/// would never reach `to`. Where the application stops between the move and the switch, the
/// database refuses `from` with [`Error::MovedAway`], which names `to`, and the application
/// finishes the switch from that.
///
/// It may run inside a transaction the caller has open on `conn`, so that the switch commits with
/// the move. The caller begins it through sqlx, as with `conn.begin_with("BEGIN IMMEDIATE")`, so
/// that the move's own transaction is a savepoint of it, and `IMMEDIATE`, since a deferred one
/// that has read fails at the move's first write if another connection wrote meanwhile. The move
/// then takes effect with the caller's commit, and none of it with a rollback. Called with no
/// transaction open, it commits its own. Where sqlx counts a transaction on `conn` that SQLite
/// has already ended, as after a `COMMIT` run as a statement, the move would commit on its own,
/// out of the caller's reach: it fails with [`Error::ConnectionUnsound`] and changes nothing.
///
/// In one transaction: every change the replica keeps, its own and those it merged from other
/// devices, including changes to collections its registry lacks and which entities are one, is
/// put in its outbox, as [`Replica::resend`] does and [`crate::resend_all`] describes; the record
/// of `from` is dropped, with its position in the log, the envelope being sent, where its appends
/// landed, the files it was to claim and to retire, its upload queue, the contents the state
/// refers to as last walked and its devices' keys; its download queue moves
/// to `to`, each file from its start, as do the conflicts and the
/// refusals ([`crate::SyncReport::refused`]) no sync has returned yet, which the next sync of `to`
/// returns, each refusal with its place in `from`'s log; a record of `to` is made, its position 0, where a sync of `to` had not
/// made one already; and the database records that it moved from `from` to `to`. The first sync of
/// `to` so reads its whole log, and its applying changes that the replica already holds changes
/// nothing.
///
/// What carries over is the database's own: the node and clock, so each edit after the move is
/// dated after every edit this replica made or received before it; the ids; the changes not yet
/// collected, which the next sync collects and sends as always. Rows held back for a clash, and
/// values kept as this replica's own on resuming, stay its own, as [`Replica::resend`] says.
///
/// `checked` is taken as true but for how far `from`'s log was read and which database it is of:
/// where a sync read on since, which may have named files the check did not look for, or the check
/// was of another database, this fails with [`Error::WouldLose`], whose `unread` is `None`, and
/// changes nothing; check again. What it does not see: an envelope
/// another device appended to `from` after the check, which stays there, and a file the
/// application dropped from its store after it. For the files, run it in a transaction, and before
/// the commit open each that a row names again ([`Replica::files`]), rolling back where one is
/// gone: `fongo-sync-app` does.
///
/// Files: `to`'s server holds none of them at first. The next upload or download of `to` walks the
/// state's references into the queues and the contents it refers to, as after an upgrade of the
/// client's tables: a file the
/// store holds is queued for upload, and one it lacks for download where it is fetched
/// automatically. Each envelope sealed from the outbox also queues the files it names, as always.
/// So every file some device that moves holds reaches `to`'s server; one that only devices that do
/// not move held, or only `from`'s server, cannot: [`crate::check_move`] counts those. Since the state holds changes that came from
/// `from`'s log and not `to`'s, the device never retires a file in `to`
/// ([`crate::FilesReport::skipped`]), as after [`crate::resend_all`]; a device that joins `to`
/// afresh retires as any does.
///
/// Where `to`'s server accepts shorter envelopes than `from`'s did, a value here that is longer
/// stops the sending: each sync of `to` applies what it receives, sends the changes before that
/// one and fails with [`Error::ChangeTooLarge`], which names the row and the field, until the
/// value is shortened, on this device or on one whose write reaches it.
///
/// Every device that moves sends everything it holds, so the server keeps as many copies of each
/// change as devices move; applying one twice changes nothing. Near `to`'s storage limit the
/// server refuses part of it, and each sync then fails with
/// [`fongo_sync_protocol::api::ErrorCode::LibraryFull`], losing nothing, as with
/// [`crate::resend_all`].
///
/// From then on every sync, upload, download and fetch of `from` on this database, and
/// [`crate::may_drop`] and [`crate::note_files`] for it, fail with [`Error::MovedAway`] before they
/// reach the server or write anything, so what the outbox holds goes to `to` alone. Moving back to
/// `from` later lifts that; moving on from `to` to a third library makes the refusal name that
/// one.
///
/// Changes nothing and returns 0 where the database moved from `from` to `to` already, where the
/// client keeps no record of `from`, as on a database that never synced it, and where `to` is
/// `from`. In the second case nothing is recorded either, and syncs of `from` are not refused.
/// Where the database moved from `from` to another library, it fails with [`Error::MovedAway`]
/// naming that one, and changes nothing: the database holds no record of `to` to switch to. A
/// crash leaves the move whole or undone; while `from` is not refused, call this again.
///
/// A sync of `from` running on another connection writes nothing more once the move commits, and
/// fails with [`Error::MovedMeanwhile`]; one of `to` fails with [`Error::ResolvedMeanwhile`]. A
/// request such a sync had given to the transport may still reach the server.
pub async fn move_to_library(
    conn: &mut SqliteConnection,
    replica: &Replica,
    checked: Checked,
    to: LibraryId,
) -> Result<usize, Error> {
    let Checked { from, read } = checked;
    sound(conn).await?;
    state::move_library(conn, replica, from, to, Some(read)).await
}

/// [`move_to_library`] without a check: whatever only the server of `from` holds, or another
/// device, is given up as [`crate::check_move`] would have counted it: envelopes this device has
/// not read and files it does not hold. Once the credentials of `from` are dropped too, only its
/// recovery code, or a device still on it, reaches them. Every change here and every file the store
/// holds move all the same. Only for a user who was told so and chose it, or where the check cannot
/// be made and never will be.
pub async fn move_to_library_and_discard(
    conn: &mut SqliteConnection,
    replica: &Replica,
    from: LibraryId,
    to: LibraryId,
) -> Result<usize, Error> {
    sound(conn).await?;
    state::move_library(conn, replica, from, to, None).await
}

async fn sound(conn: &mut SqliteConnection) -> Result<(), Error> {
    // A transaction sqlx counts and SQLite ended would make the move's commit its own, out of the
    // caller's reach; the probe runs only then, as it fails inside a transaction SQLite has open.
    if conn.is_in_transaction() && !in_transaction(conn).await {
        return Err(Error::ConnectionUnsound { source: None });
    }
    Ok(())
}
