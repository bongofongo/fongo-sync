use std::fmt;

use fongo_sync_protocol::RecoveryError;
use fongo_sync_protocol::api::ErrorCode;
use thiserror::Error;

use crate::store::StoreError;
use crate::transport::TransportError;

/// Why a call failed. None of them leaves the database or the server's log inconsistent: the
/// next call picks up where this one stopped.
///
/// `Debug` shows a row's key by its length alone, as it may hold what the user typed.
#[derive(Error)]
#[non_exhaustive]
pub enum Error {
    /// The transport had no response to give. Retry later. Whether the server acted on the
    /// request is unknown, unless [`TransportError::is_unsent`], which speaks of the request that
    /// failed, not of the call: each call that sends requests says what it means there.
    #[error("transport: {0}")]
    Transport(#[source] TransportError),
    /// The server refused the request. `code` is the one this client acts on: the code the server
    /// sent where this version knows it, otherwise the fallback the server sent with it where this
    /// version knows that, otherwise [`ErrorCode::RateLimited`] for a status of 429, as a gateway
    /// before the server answers over a limit of its own, and [`ErrorCode::Unknown`] for any other.
    #[error("server refused the request ({status}): {}", code.message())]
    Server { status: u16, code: ErrorCode },
    /// The server refused the request's timestamp: this device's clock is too far from the
    /// server's. The user has to fix the clock; [`crate::clock_offset`] says by how much.
    #[error("this device's clock is too far from the server's")]
    ClockSkew,
    /// The server answered with something the protocol does not allow. Nothing of it was applied.
    #[error("the server's response is malformed: {0}")]
    MalformedResponse(&'static str),
    /// The server serves only protocol versions newer than this client's.
    #[error("the server speaks protocol version {server}; this client speaks {client}")]
    NewerProtocol { server: u32, client: u32 },
    /// One change is too large for any envelope the server accepts, so it can never be sent. A
    /// sync holds back at collect every row with such a change (see
    /// [`SyncReport::applied`](crate::SyncReport::applied)), and records the server's limit for
    /// every collect on the database
    /// ([`Replica::record_max_envelope`](fongo_sync_sqlite::Replica::record_max_envelope)), so
    /// this comes only from a change put in the outbox without regard to the server's limit:
    /// collected before the first sync recorded it, as by a first install over rows already in
    /// the tables made without the limit [`max_envelope`](crate::max_envelope) reads; adopted
    /// during a registry upgrade by an earlier version of the adapter; collected
    /// before the server lowered it; or put there again by [`crate::resend_all`] after the
    /// server lowered it, or by [`crate::move_to_library`] to a library whose server accepts
    /// less than the one left, which resend every value the device holds, those it received
    /// included, as they were sent while the limit was higher. Such a
    /// change is already this replica's own, merged and shown, and other rows may have been
    /// collected naming its entity, so it is not taken back out of the outbox. The changes before
    /// it in the outbox were sent, those after it wait: every later sync fails so, while it
    /// still applies what it receives, until the change gives way
    /// ([`Replica::give_way`](fongo_sync_sqlite::Replica::give_way)): once a later write of the
    /// field that fits replaces it, made here or received, or once the row is deleted in a minted
    /// collection. So ask the user to shorten the value. That of a `Max` field gives way to a
    /// greater value that fits, or to the row's deletion as above; a smaller one or NULL is put
    /// back to the long one, and nothing says so. A natural key that is itself too long, and a
    /// value of a row gone with its owner where the device that deleted the owner had never
    /// received the row, do not give way, and only uninstalling clears those. `gid` is the entity
    /// the change writes, and `key` the key of the local row holding it, as
    /// [`Replica::key_for_gid`](fongo_sync_sqlite::Replica::key_for_gid) gives it, `None` if no
    /// row does. Being `#[non_exhaustive]`, it is matched with `..` and built only by this crate.
    #[error(
        "a change to `{collection}.{field}` seals to {bytes} bytes; the server accepts at most {max}"
    )]
    #[non_exhaustive]
    ChangeTooLarge {
        collection: String,
        field: String,
        gid: fongo_sync_sqlite::core::Gid,
        key: Option<String>,
        bytes: usize,
        max: u64,
    },
    /// The server's maximum envelope size is below that of any envelope carrying a change, so
    /// nothing can be sent until it is raised.
    #[error("the server accepts envelopes of at most {max} bytes, smaller than any envelope")]
    MaxBatchTooSmall { max: u64 },
    /// The key is listed in the library with a wrap key other than the one the request carried, or
    /// with a membership proof other than the one it carried (an unreadable one included):
    /// registered earlier with other credentials for the same key, or changed by the server. A
    /// listing that lacks the wrap key or proof is not this error; see [`crate::Registered`].
    ///
    /// The library or device slot exists. From [`crate::create_library`] and
    /// [`crate::join_library`], which make the credentials themselves, `credentials` holds them;
    /// from the other calls, whose caller holds them, it is `None`. The device can sync, but
    /// must not count on receiving a new library secret sealed to its wrap key. A first create or
    /// join made the library or slot; a repeat left the listing as it was.
    #[error("this device's key is registered with another wrap key or membership proof")]
    RegisteredOtherwise {
        credentials: Option<Box<crate::Credentials>>,
    },
    /// The wrap key offered for a new device is not signed by that device's key for this
    /// library. Nothing was sent.
    #[error("the new device's wrap key is not signed by its key for this library")]
    WrapKeyNotSigned,
    #[error("recovery code: {0}")]
    RecoveryCode(#[from] RecoveryError),
    #[error("the operating system's randomness source failed")]
    Randomness,
    #[error("database: {0}")]
    Database(#[from] fongo_sync_sqlite::Error),
    /// The client's own tables in the database are of a later layout than this build knows,
    /// written by a later build. Nothing was read from the server or written.
    #[error("the sync client's tables are of layout {found}; this build knows layout {known}")]
    NewerClientTables { found: i64, known: i64 },
    /// The server's log is not the one this device read or wrote. This sync stored the fault, or
    /// found it stored, and applies, seals and acknowledges nothing more; every sync fails so
    /// until the application resolves it. See [`crate::LogFault`].
    #[error("{0}")]
    LogFault(crate::LogFault),
    /// A fault was resolved, the database moved into this library with
    /// [`crate::move_to_library`], it was rebuilt, as [`crate::resend_all`] describes, or an older
    /// copy was restored into its file, on another connection, while this sync ran: it wrote nothing
    /// after that. So too where another sync found refused the envelope whose answer came to this
    /// one, whose changes are then sent again, and where one of two syncs gave up an envelope no two
    /// of its reads of which agreed while the other read past it. Sync again.
    #[error(
        "a fault was resolved, the database replaced or an envelope given up while this sync ran; sync again"
    )]
    ResolvedMeanwhile,
    /// The database moved out of this library with [`crate::move_to_library`], on another
    /// connection, while this sync ran: it wrote nothing after that. Sync the library it moved to
    /// instead, and never this one again on this database.
    #[error("the database moved to another library while this sync ran")]
    MovedMeanwhile,
    /// The database moved out of this library with [`crate::move_to_library`]: every sync,
    /// upload, download and fetch of it, [`crate::may_drop`] and [`crate::note_files`] on this
    /// database are refused, before they reach the server or write anything. `to` is the library
    /// it moved to from there, or on to since; sync that one instead.
    #[error("the database moved from this library to another")]
    MovedAway { to: fongo_sync_protocol::LibraryId },
    /// Going ahead would lose something for good, or put it out of this device's reach: this device
    /// leaving the library, removing itself from it or moving to another. Nothing was changed, here
    /// or on the server. [`crate::check_leave`] says what each count holds, and
    /// [`crate::check_move`] how a move's differ: rows with `changes` not sent or not written here,
    /// `files`, and at least `unread` envelopes, as one page of the log is looked at; `None` where
    /// the server could not say, or, from [`crate::move_to_library`], where the log was read on
    /// since the check, or the check was of another database.
    /// Sync, upload and fetch, then call again; a call whose name ends in `_and_discard` goes
    /// ahead all the same.
    #[error(
        "this would lose what only this device or the server holds: {changes} changed rows, \
         {files} files and {} envelopes not read",
        unread.map_or("an unknown number of".into(), |n| n.to_string())
    )]
    WouldLose {
        changes: u64,
        files: u64,
        unread: Option<u64>,
    },
    /// [`crate::remove_device`] was asked to remove the device asking, which may hold what no other
    /// device has: [`crate::remove_this_device`] looks first. Nothing was sent.
    #[error("a device removes itself with a call of its own, which checks what it would lose")]
    ThisDevice,
    /// [`crate::resend_all`] was called with no fault stored. Nothing changed.
    #[error("no fault in the server's log is stored to resolve")]
    NoLogFault,
    /// [`crate::step_past`] was asked to step past an envelope the pull is not stopped at, or
    /// with other bytes than it stopped at. Nothing changed.
    #[error("the pull is not stopped at envelope {seq} with those bytes")]
    NotStoppedAt { seq: u64 },
    /// The application's own step, given through [`crate::Apply`], failed.
    #[error("the application's step failed: {0}")]
    Application(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// A step given through [`crate::Apply`] returned with the client's transaction ended, as a
    /// statement SQLite answers by rolling back ends it, or rolled back to the savepoint the client
    /// made before it. Nothing in that transaction was kept and the cursor did not move.
    #[error("the transaction a sync opened ended inside the application's step")]
    TransactionEnded,
    /// SQLite has an open transaction or sqlx counts one that SQLite has ended.
    /// A sync, file transfer or [`crate::may_drop`] can detect this before it
    /// starts. A failed sync can also leave the connection in this state, in
    /// which case `source` holds the failure. [`crate::move_to_library`] refuses
    /// a transaction counted only by sqlx and changes nothing.
    ///
    /// Finish a transaction the application opened. Otherwise close the connection,
    /// await the close and open a fresh one before writing again. Detach a pooled
    /// connection before closing it.
    #[error(
        "the connection cannot be trusted: a transaction is open on it, or sqlx counts one SQLite \
         does not have; finish a transaction you opened, or else close this connection, awaiting \
         the close, and open a fresh one (from a pool, detach and close it rather than return it)"
    )]
    ConnectionUnsound { source: Option<Box<Error>> },
    /// The application's [`crate::FileStore`] failed. [`crate::upload`] and [`crate::download`]
    /// return it only where the store has no room ([`StoreError::full`]): they set a file it
    /// failed on otherwise aside and go on with the next.
    #[error("the file store failed: {0}")]
    Store(#[source] StoreError),
    /// The server's capabilities say it does not offer what the call needs. Nothing was sent but
    /// the request for them.
    #[error("the server does not offer {0:?}")]
    NotOffered(crate::Feature),
    /// The library's device list, in the documented form, lacks this device, or lists it removed
    /// (`removed`), though the server answered this device's request with it: from
    /// [`crate::list_devices`], and [`crate::remove_device`] naming another device. A server that
    /// knows the list lacks the asker refuses the request instead, so this comes from one
    /// answering across a removal or not keeping to the protocol. [`Error::standing`] reads it as
    /// those refusals: [`crate::Standing::DeviceRemoved`] where it is listed removed,
    /// [`crate::Standing::NotAMember`] where it is not listed.
    #[error("the device list lacks this device, or lists it removed")]
    NotListed { removed: bool },
}

/// A key by its length.
struct Bytes(usize);

impl fmt::Debug for Bytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "({} bytes)", self.0)
    }
}

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Transport(a) => f.debug_tuple("Transport").field(a).finish(),
            Error::Server { status, code } => f
                .debug_struct("Server")
                .field("status", status)
                .field("code", code)
                .finish(),
            Error::ClockSkew => f.write_str("ClockSkew"),
            Error::MalformedResponse(a) => f.debug_tuple("MalformedResponse").field(a).finish(),
            Error::NewerProtocol { server, client } => f
                .debug_struct("NewerProtocol")
                .field("server", server)
                .field("client", client)
                .finish(),
            Error::ChangeTooLarge {
                collection,
                field,
                gid,
                key,
                bytes,
                max,
            } => f
                .debug_struct("ChangeTooLarge")
                .field("collection", collection)
                .field("field", field)
                .field("gid", gid)
                .field("key", &key.as_ref().map(|key| Bytes(key.len())))
                .field("bytes", bytes)
                .field("max", max)
                .finish(),
            Error::MaxBatchTooSmall { max } => f
                .debug_struct("MaxBatchTooSmall")
                .field("max", max)
                .finish(),
            Error::RegisteredOtherwise { credentials } => f
                .debug_struct("RegisteredOtherwise")
                .field("credentials", credentials)
                .finish(),
            Error::WrapKeyNotSigned => f.write_str("WrapKeyNotSigned"),
            Error::RecoveryCode(a) => f.debug_tuple("RecoveryCode").field(a).finish(),
            Error::Randomness => f.write_str("Randomness"),
            Error::Database(a) => f.debug_tuple("Database").field(a).finish(),
            Error::NewerClientTables { found, known } => f
                .debug_struct("NewerClientTables")
                .field("found", found)
                .field("known", known)
                .finish(),
            Error::LogFault(a) => f.debug_tuple("LogFault").field(a).finish(),
            Error::ResolvedMeanwhile => f.write_str("ResolvedMeanwhile"),
            Error::MovedMeanwhile => f.write_str("MovedMeanwhile"),
            Error::MovedAway { to } => f.debug_struct("MovedAway").field("to", to).finish(),
            Error::WouldLose {
                changes,
                files,
                unread,
            } => f
                .debug_struct("WouldLose")
                .field("changes", changes)
                .field("files", files)
                .field("unread", unread)
                .finish(),
            Error::ThisDevice => f.write_str("ThisDevice"),
            Error::NoLogFault => f.write_str("NoLogFault"),
            Error::NotStoppedAt { seq } => {
                f.debug_struct("NotStoppedAt").field("seq", seq).finish()
            }
            Error::Application(a) => f.debug_tuple("Application").field(a).finish(),
            Error::TransactionEnded => f.write_str("TransactionEnded"),
            Error::ConnectionUnsound { source } => f
                .debug_struct("ConnectionUnsound")
                .field("source", source)
                .finish(),
            Error::Store(a) => f.debug_tuple("Store").field(a).finish(),
            Error::NotOffered(a) => f.debug_tuple("NotOffered").field(a).finish(),
            Error::NotListed { removed } => f
                .debug_struct("NotListed")
                .field("removed", removed)
                .finish(),
        }
    }
}

impl Error {
    /// Whether the call failed because the transport had no response ([`Error::Transport`]) or
    /// because the server is over one of its temporary limits ([`ErrorCode::RateLimited`]), and
    /// for no other reason. Neither says anything about the library or this device, and neither
    /// is a [`crate::Standing`]: nothing is lost; back off and call again. With a temporary limit
    /// the server may have sent a `retry-after` header, which an application whose transport
    /// keeps it may honour; the client does not read it.
    pub fn is_temporary(&self) -> bool {
        matches!(
            self,
            Error::Transport(_)
                | Error::Server {
                    code: ErrorCode::RateLimited,
                    ..
                }
        )
    }

    /// The same error, but a transport failure no longer says its request was unsent: for a call
    /// whose earlier request reached the server.
    pub(crate) fn maybe_sent(self) -> Error {
        match self {
            Error::Transport(e) => Error::Transport(e.maybe_sent()),
            other => other,
        }
    }
}

impl From<sqlx::Error> for Error {
    fn from(error: sqlx::Error) -> Error {
        Error::Database(error.into())
    }
}

#[cfg(test)]
mod tests {
    use fongo_sync_sqlite::core::{Gid, Value};

    use super::Error;
    use crate::SyncReport;

    #[test]
    fn the_debug_output_of_a_sync_hides_values_and_keys() {
        let refused = Error::ChangeTooLarge {
            collection: "books".into(),
            field: "title".into(),
            gid: Gid([1; 16]),
            key: Some("[\"s3cret-title\"]".into()),
            bytes: 900,
            max: 800,
        };
        let mut report = SyncReport::default();
        report.applied.conflicts.push(fongo_sync_sqlite::Conflict {
            collection: "books".into(),
            gid: Gid([1; 16]),
            key: None,
            field: "title".into(),
            base: None,
            local: Value::Text("s3cret-title".into()),
            remote: Value::Null,
            remote_won: false,
        });
        for text in [
            format!("{refused:?}"),
            format!("{refused:#?}"),
            refused.to_string(),
            format!("{report:?}"),
            format!("{report:#?}"),
        ] {
            assert!(!text.contains("s3cret"), "{text}");
            assert!(text.contains("books") && text.contains("title"), "{text}");
        }
        assert!(format!("{refused:?}").contains("bytes: 900"));
    }
}
