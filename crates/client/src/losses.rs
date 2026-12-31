//! What a device gives up with a library it leaves or moves from, looked for before it does.
//!
//! Nothing here writes to the server, nor to the database but to upgrade the client's tables, as
//! every call does. Neither does it end anything: what it finds is as true as when it was read, and
//! each caller says what may change after.

use std::collections::{BTreeMap, HashSet};

use fongo_sync_protocol::api::Capabilities;
use fongo_sync_protocol::{BlobId, ContentHash, LibraryId};
use fongo_sync_sqlite::Replica;
use sqlx::SqliteConnection;

use crate::credentials::Credentials;
use crate::error::Error;
use crate::queue::{self, FileRefusal};
use crate::rpc::Rpc;
use crate::standing::Standing;
use crate::state;
use crate::store::FileStore;
use crate::sync;
use crate::transfer::{Held, Run, store_error};
use crate::transport::Transport;

/// References read from the state at a time.
const PAGE: usize = 1_000;

/// Grounds for [`crate::move_to_library`]: [`check_move`] found nothing that the move would give up.
#[derive(Debug)]
#[must_use = "the check moves nothing"]
pub struct Checked {
    pub(crate) from: LibraryId,
    pub(crate) read: Read,
}

/// The record of a library a look read. What a sync reads later may name files not looked for, and
/// another database holds what nothing looked for.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Read {
    /// How far the log was read.
    pub(crate) cursor: u64,
    /// Which record it is ([`state::State::resets`]): drawn at random in each database.
    pub(crate) record: i64,
}

/// Whether this device can give up the library of `credentials` for good, uninstalling its replica
/// and dropping its credentials, without losing anything: `Ok` where it can, and otherwise
/// [`Error::WouldLose`], which counts what would be lost. It changes nothing, so after a refusal
/// sync, [`crate::upload`] and [`crate::fetch`], and ask again.
///
/// - `changes`: rows with something here that was never sent, or was received and never written
///   here ([`Replica::pending_rows`]).
/// - `files`: contents this device would lose or keep from the others. Each content the state names
///   ([`Replica::files`]) counts unless `store` holds it and the server answers that it has it
///   complete, whatever other devices hold: the server does not say which device is still in use,
///   so none is relied on. One `store` lacks is out of this device's reach once its credentials
///   are gone. A deleted row names its files until they are purged ([`Replica::purge_step`]). So do
///   an upload still queued of a file the store holds, though the state names it no more, and a
///   file named in the log that this device has yet to claim, which the server may delete. On a
///   server that offers no files, every file the state names counts.
/// - `unread`: envelopes in the log that this device has not read and did not append, those its
///   pull is stopped at included. It counts one page of the log, so there may be more; those a
///   sync refused or stepped past ([`crate::SyncReport::refused`]) are not among them.
///
/// Where the server cannot be asked, does not answer this device, as once it was removed, or holds
/// another log than this device read ([`Error::LogFault`]), nothing is known of what it holds:
/// `unread` is `None`, or, with nothing else to lose, the call fails with that error. So too where
/// the store fails or cannot serve a file now, or capture is suspended. Or where it says that it
/// has no such library ([`Standing::NoSuchLibrary`]), as a server at a wrong address does, since
/// this device was registered in one. Only a library the server says it deleted
/// ([`Standing::LibraryDeleted`]) holds nothing to give up, so only `changes` and uploads still
/// queued count then.
///
/// It holds for the moment it looks. A row written after it is found by [`Replica::pending_rows`]
/// in the transaction that uninstalls: ask again there. An envelope another device appends after
/// it stays on the server, for the devices that remain and the recovery code.
///
/// Asks for the capabilities, the envelope at the cursor and a page of the log, and which files the
/// server has complete, all the state names, so that it learns nothing of what the store holds.
/// Opens every file named. Requires a connection with no open transaction, and no sync or transfer
/// of the library running.
pub async fn check_leave<T: Transport, S: FileStore>(
    conn: &mut SqliteConnection,
    replica: &Replica,
    transport: &T,
    credentials: &Credentials,
    store: &S,
    now: impl Fn() -> u64 + Sync,
) -> Result<(), Error> {
    survey(conn, replica, transport, credentials, store, now, true)
        .await?
        .verdict()
        .map(drop)
}

/// Whether this device can move from the library of `credentials` to another without losing
/// anything, as [`check_leave`] asks it of leaving: the grounds [`crate::move_to_library`] takes, or
/// [`Error::WouldLose`].
///
/// A move carries every change here with it, sent or not, and every file `store` holds. So
/// `changes` counts only the rows that wait for a value longer than the connection it came on
/// stores ([`Replica::long_rows`]), which a sync on a connection that stores it takes in: the move
/// would not send that value. And `files` counts the contents the state names that `store` does not
/// hold: only the library's server, or another device, has those. `unread` is as there. A library
/// the server says it deleted has neither, so only `changes` counts then.
///
/// Ask before the new library is registered, so that a refusal leaves nothing behind.
pub async fn check_move<T: Transport, S: FileStore>(
    conn: &mut SqliteConnection,
    replica: &Replica,
    transport: &T,
    credentials: &Credentials,
    store: &S,
    now: impl Fn() -> u64 + Sync,
) -> Result<Checked, Error> {
    let read = survey(conn, replica, transport, credentials, store, now, false)
        .await?
        .verdict()?;
    Ok(Checked {
        from: credentials.library_id(),
        read,
    })
}

/// What a look found.
pub(crate) struct Survey {
    changes: u64,
    files: u64,
    /// The envelopes not read, or why the server's part is not known.
    pub(crate) unread: Result<u64, Error>,
    read: Read,
}

impl Survey {
    /// What was read, where nothing would be lost.
    pub(crate) fn verdict(self) -> Result<Read, Error> {
        let nothing = self.changes == 0 && self.files == 0;
        let unread = match self.unread {
            Ok(0) if nothing => return Ok(self.read),
            Ok(unread) => Some(unread),
            Err(error) if nothing => return Err(error),
            Err(_) => None,
        };
        Err(Error::WouldLose {
            changes: self.changes,
            files: self.files,
            unread,
        })
    }
}

/// What the server holds of a library this device has not.
enum Serves {
    /// It says that it deleted it.
    Nothing,
    Log {
        caps: Capabilities,
        unread: u64,
    },
}

/// Looks for what a device `leaving` its library, or moving from it, would lose.
pub(crate) async fn survey<T: Transport, S: FileStore>(
    conn: &mut SqliteConnection,
    replica: &Replica,
    transport: &T,
    credentials: &Credentials,
    store: &S,
    now: impl Fn() -> u64 + Sync,
    leaving: bool,
) -> Result<Survey, Error> {
    crate::check_connection(conn).await?;
    if !replica.installed(conn).await? {
        return Err(fongo_sync_sqlite::Error::NotInstalled.into());
    }
    if replica.suspended(conn).await? {
        return Err(fongo_sync_sqlite::Error::Suspended.into());
    }
    let library = credentials.library_id();
    // Before the files are listed, so that a sync which names more meanwhile is seen by the move.
    let state = state::existing(conn, library).await?;
    let changes = match leaving {
        true => replica.pending_rows(conn).await?,
        // What a move does not resend.
        false => replica.long_rows(conn).await?,
    };
    let rpc = Rpc {
        transport,
        now: &now,
    };
    let served = serves(&rpc, credentials, state.as_ref()).await;
    let mut lost: HashSet<BlobId> = HashSet::new();
    let key = credentials.library().file_name_key();
    let mut held: BTreeMap<ContentHash, bool> = BTreeMap::new();
    if !matches!(served, Ok(Serves::Nothing)) {
        let mut from = None;
        loop {
            let page = replica.files(conn, from.as_ref(), PAGE).await?;
            for named in &page.files {
                let here = store.open(&named.file).await.map_err(store_error)?;
                *held.entry(named.file.hash).or_default() |= here.is_some();
            }
            from = page.next;
            if from.is_none() {
                break;
            }
        }
        lost.extend(
            held.iter()
                .filter(|(_, here)| !**here)
                .map(|(h, _)| key.blob_id(h)),
        );
    }
    if leaving && state.is_some() {
        // The server is not asked about these, as what waits in the queue is not for it to know.
        let queued: Vec<(Vec<u8>, i64)> = sqlx::query_as(
            "SELECT hash, size FROM main.fongo_client_uploads WHERE library = ? AND refusal IS NOT ?",
        )
        .bind(&library.0[..])
        .bind(FileRefusal::NotOnServer.code())
        .fetch_all(&mut *conn)
        .await?;
        for (hash, size) in queued {
            let file = queue::file_of(hash, size)?;
            if !held.contains_key(&file.hash)
                && store.open(&file).await.map_err(store_error)?.is_some()
            {
                lost.insert(key.blob_id(&file.hash));
            }
        }
    }
    let unread = match served {
        Err(error) => Err(error),
        Ok(Serves::Nothing) => Ok(0),
        Ok(Serves::Log { unread, .. }) if !leaving => Ok(unread),
        Ok(Serves::Log { caps, unread }) => {
            let ids: Vec<BlobId> = held.keys().map(|hash| key.blob_id(hash)).collect();
            if caps.blobs && state.is_some() {
                let unclaimed: Vec<Vec<u8>> = sqlx::query_scalar(
                    "SELECT id FROM main.fongo_client_unclaimed WHERE library = ?",
                )
                .bind(&library.0[..])
                .fetch_all(&mut *conn)
                .await?;
                let bytes = |_| state::corrupt("a file to claim has an id of another length");
                for id in unclaimed {
                    lost.insert(BlobId(id.try_into().map_err(bytes)?));
                }
            }
            let complete = match caps.blobs && !ids.is_empty() {
                true => {
                    let run = Run {
                        rpc,
                        replica,
                        credentials,
                        library,
                        caps,
                        token: [0; 16],
                        held: Held::default(),
                    };
                    run.complete(&ids).await
                }
                false => Ok(HashSet::new()),
            };
            complete.map(|complete| {
                lost.extend(ids.into_iter().filter(|id| !complete.contains(id)));
                unread
            })
        }
    };
    Ok(Survey {
        changes,
        files: lost.len() as u64,
        unread,
        read: state.map_or_else(Read::default, |s| Read {
            cursor: s.cursor,
            record: s.resets,
        }),
    })
}

/// Asks the server what it holds of the library past what this device read.
async fn serves<T: Transport, N: Fn() -> u64 + Sync>(
    rpc: &Rpc<'_, T, N>,
    credentials: &Credentials,
    state: Option<&state::State>,
) -> Result<Serves, Error> {
    let caps = rpc.capabilities().await?;
    let unread = match sync::unread(rpc, credentials, &caps, state).await {
        Err(e) if e.standing() == Some(Standing::LibraryDeleted) => return Ok(Serves::Nothing),
        unread => unread?,
    };
    match state.and_then(|s| s.fault) {
        Some(fault) => Err(Error::LogFault(fault)),
        None => Ok(Serves::Log { caps, unread }),
    }
}
