//! A device's side of a synced library: creating and joining a library, and [`sync`], one round
//! of reading what other devices sent, applying it, and sending this device's own changes.
//! [`sync_with`] lets the application do work of its own in the transaction of each apply, and
//! once a pull has read the whole log.
//!
//! What a sync cannot read it skips only when it is damaged or forged. An envelope a later version
//! of the protocol may have written stops the pull where it is, and [`SyncReport::newer`] says so,
//! so that the application can ask for an update; a build that reads it continues from there.
//! [`step_past`] gives up one such envelope, for one that no build will read.
//!
//! The crate picks no HTTP client. An application implements [`Transport`] over whatever HTTP
//! client it uses; every request and response is plain bytes and headers, and every future this
//! crate returns is `Send`. Storage goes through sqlx, which the workspace builds with its
//! `runtime-tokio` feature.
//!
//! Secrets live in [`Credentials`], which the application keeps wherever it keeps secrets and
//! passes in on each call. This crate never writes them to disk or to the database, and never
//! logs them. What it does keep in the database, in its own tables, all named `fongo_client_...`,
//! is the position in the server's log with the digest of the envelope there and the log's
//! [`Fingerprint`], an envelope waiting to be sent, which is already encrypted, where the envelopes
//! it appended landed in the log and digests of them, where its pull stopped at an envelope it
//! cannot read, a [`LogFault`] found in the log, the conflicts no sync has returned yet, what it
//! must claim and may retire of files, its queues of files to upload and download, the libraries it
//! moved from, the public keys of the library's devices, and the layout of those tables. A build refuses tables of a later layout with
//! [`Error::NewerClientTables`].
//!
//! # Files
//!
//! Files live beside the rows, encrypted on the server under a name derived from their content.
//! A sync claims, settles and retires them ([`FilesReport`]); moving their bytes is separate, so a
//! refusal about files never stops rows. The application implements [`FileStore`] over its own
//! storage and:
//!
//! 1. puts a file's bytes into the store, so that [`FileStore::open`] gives them, before it writes
//!    a reference to it into a row; one written earlier waits as [`FileRefusal::NotHeld`] until
//!    the bytes arrive;
//! 2. calls [`upload`] after each sync, or on a timer;
//! 3. calls [`download`] on a timer and after a sync whose `applied.files.automatic` is not empty,
//!    and [`fetch`] when the reader wants a file fetched on demand, or an automatic one before its
//!    turn;
//! 4. deletes a local copy only where [`may_drop`] says it may: a copy deleted otherwise, while
//!    this device is its only holder, is lost for every device. To make room it may also let go
//!    of files fetched on demand that the state still names, where `may_drop` says so; a later
//!    `fetch` brings one back. One race remains: a change naming the file, written after
//!    `may_drop` answers and before its claim reaches the server, names a file the server may
//!    delete meanwhile. And "complete on the server" is the server's word: a member of the
//!    library holding its key could complete a blob under a reference with other content, and a
//!    device that let go of its copy then cannot get the file back;
//! 5. keeps the promises [`FileStore`] states for partial files: one partial file per content and
//!    [`PartialToken`], written only through the handles given for that token, each write
//!    complete when its call returns (a buffering async file handle must flush), and
//!    [`FileStore::accept`] taking exactly that token's file, atomically and durably, such as by
//!    a rename. Partial files that no queue row names, which a crash can leave, may be deleted
//!    while no transfer runs;
//! 6. calls [`note_files`] for the operations it runs itself.
//!
//! A store that cannot serve a file now, as when the folder holding it is away, answers
//! [`StoreError::not_now`] for it: a transfer run leaves that file due as it was, with its
//! progress, sets nothing aside and starts no backoff, and takes the next file in its place. One
//! with no room to write to answers [`StoreError::full`], which ends the run in the same way.
//!
//! Whether a file is fetched as it appears or only on request is a property of its field in the
//! registry ([`fongo_sync_sqlite::Fetch`]). A file fetched on demand and never asked for has no
//! queue row and nothing in the store, but is uploaded, claimed and counted as referred to like
//! any other. [`file_status`] says what the queues say of a file, without asking the server.
//! Every byte uploaded is checked against the reference before an upload completes, and every
//! partial file is read back whole and checked against the reference just before the store
//! accepts it. A run that takes up a download another run may still be working on starts a
//! partial file of its own, and a run that finds its download taken over accepts nothing; the
//! lease a run holds on a file only spares duplicate work. A blob a device completed with other
//! content under a reference stays [`FileRefusal::Damaged`] for as long as anything refers to
//! it: this version of the protocol has no way to replace a complete blob. A local file that
//! nothing refers to and that was never uploaded is never droppable.
//!
//! The server sees a file's name, its stored size and chunk count, which device sends it and
//! when, and the claims tying envelopes to names; never its content, its true size, its content
//! hash, a key, or which row names it. Each chunk request is signed with a timestamp, so a link
//! too slow to carry a 4 MiB chunk within the server's allowed clock skew fails every chunk with
//! [`Error::ClockSkew`].
//!
//! Each sync reports how far this device's clock is from the server's
//! ([`SyncReport::clock_offset`]) and the change it received stamped furthest ahead of this
//! device's clock ([`SyncReport::ahead`]); [`clock_offset`] reads the first without a sync.
//! Nothing is held back or refused for either: an edit stamped ahead wins over later edits made
//! elsewhere until real time catches up, so the application warns the user.
//!
//! Transfers run on a connection of their own beside [`sync`]; dropping the future cancels one
//! safely at any point, at the cost of the chunk in flight. A run that ends with an error lets
//! go of its file and the next run resumes it; a dropped or crashed run holds it for ten minutes,
//! after which an online transfer starts an unmarked download afresh. A lease
//! ending more than ten minutes ahead of the clock counts as expired, so
//! correcting a fast clock cannot leave a file held for days. To recover
//! complete chunks from an expired writer, call [`finish_download`] first. Use
//! [`recoverable_downloads`] to find candidates after a restart.
//!
//! # A log that is not the one read before
//!
//! The server's log only grows, and the bytes at a position never change, so a device keeps what it
//! read of it: each sync first reads again the envelope at its cursor and compares it with the
//! digest it kept, or has a server that offers it make the comparison, checks that each envelope it
//! appended is where the server placed it, and reads back the envelope at a position the server
//! answers an append with when that position is one it has already read. A server restored from a
//! backup, or one that rewrote envelopes at the cursor or dropped ones it acknowledged, fails one
//! of these, and the sync stops with [`Error::LogFault`] before applying, sealing or settling
//! anything more, as does every sync after it until the application resolves the fault, with
//! [`resend_all`] or by rebuilding the device.
//!
//! Reading the envelope at the cursor costs that envelope's bytes in every sync, up to the largest
//! envelope the server accepts, unless the server states
//! [`Capabilities::read_have`](protocol::api::Capabilities::read_have). It takes the first place in
//! the first page, so a sync whose new envelopes fill whole pages reads one page more: with pages
//! of `p` envelopes and `n` new ones, `n` at least 1, it reads `(n + 1) / p` pages rounded up in
//! place of `n / p`; a pull stopped at a later version's envelope reads two envelopes where it read
//! one, which is a page more only where the server's pages hold one. An append answered at a
//! position the device has read costs one read of that envelope.
//!
//! A server that states `read_have` is sent the digest in place of being asked for the envelope. It
//! answers with what follows where the envelope it holds there has that digest, so that a sync
//! with nothing new reads a page of three bytes. Any other answer, unless it brings that envelope,
//! has the device ask again, in one request more, as it asks any server, and compare the envelope
//! itself: no fault rests on an answer to the digest, which one instance of a server may not know
//! while another states `read_have`. The device takes the server's word for a match: see
//! [`LogFault`] for what that leaves unfound.
//!
//! After tables of layout 2 are upgraded, the next syncs read the log from its start to the cursor,
//! every page a sync reads, 1,000, to make a fingerprint: a cursor at `c` with pages of `p`
//! envelopes takes `c / (1000 p)` syncs rounded up, however fast the log grows meanwhile. Until
//! that is done each still finds a log that ends before the cursor, but reads nothing past it,
//! sends nothing, does not settle, and reports [`SyncReport::more`]; a log rewritten at or before
//! the cursor in that window, not shortened, is not found.
//!
//! What cannot be detected this way: a rollback to a point at or after the last envelope this
//! device read or appended, which leaves it nothing to miss; an envelope rewritten behind the
//! cursor, which no sync reads again, though another device reading the log anew has another
//! fingerprint; a server withholding the newest envelopes, which looks like nothing new; a server
//! keeping separate logs for different devices, where no envelope crosses between them; and, on a
//! device that never read the lost part, the loss itself, until a device that read it syncs and
//! finds the fault. Two devices comparing their [`fingerprint`]s at one position out of band find
//! a split; no call acts on that, as [`fingerprint`] says.
//!
//! To create or join a library so that a lost response can be retried, make the credentials
//! first ([`Credentials::for_new_library`], [`Credentials::for_recovery_code`]), store them, then
//! register them with [`create_library_with`] or [`join_library_with`], repeating the call until
//! it gives an answer. Each registers the device's wrap key and a membership proof, which another
//! device checks with [`Credentials::check_member`]. [`create_library`] and [`join_library`] do
//! both steps in one call and return the credentials, which a lost response loses.
//! A device can also be added by another: the new device makes its credentials from the library's
//! keys with [`Credentials::for_new_device`], stores them and hands over
//! [`Credentials::device_offer`], which the other passes to [`add_device`].
//!
//! A server may require an entitlement to create a library, a token its operator issues for the
//! library id: make and store the credentials first, then obtain the token and pass it to
//! [`create_library_with_entitlement`]. [`Error::standing`] says what a refusal means for the
//! device, and [`Standing`] what to tell the user and do; a library that is not entitled is
//! read-only, its syncs receiving while the device's edits wait. [`library_status`] and
//! [`present_entitlement`] read the status and hand the server a renewed token, where the server
//! offers them.
//!
//! A device moves to another library, as when the server deleted this one, with
//! [`move_to_library`]: it keeps its replica and entity ids and sends everything it holds there, so
//! that rows the devices shared arrive once, and it syncs the old library no more. What it does not
//! hold cannot move, so [`check_move`] looks for that first. A device that leaves for good, its
//! replica uninstalled and its credentials dropped, asks [`check_leave`] before, or, where they are
//! gone already, [`check_leave_offline`].
//!
//! # Devices and removal
//!
//! [`list_devices`] lists the library's devices, and [`remove_device`] removes another one, such as
//! a lost phone. The server then refuses every request the removed device makes, closes its
//! notification channel ([`channel_closed`]), and no longer waits for it before deleting retired
//! files; a lost device that is not removed holds that back for good. A device that leaves calls
//! [`remove_this_device`], which refuses while that would lose what it has not sent, read or
//! fetched. What it uploaded and nothing it sent names it remembers but does not retire, so those
//! files stay on the server until the server has a grace period for them. The removed device keeps
//! its database and what it had not sent, which reaches the others if it rejoins with
//! [`join_library_with`] and its stored credentials, restoring its key into a free slot.
//!
//! That is all removal does, and it rests on the server. The removed device still holds the
//! library secret: it can derive the recovery key and add itself back, read anything sealed under
//! the secret that it obtains, and sign envelopes that the other devices apply wherever the server
//! places them in the log, as they apply those it appended before its removal. Removing a lost
//! phone protects the library only from someone who can neither use the application on it nor
//! extract its stored secrets. An application therefore offers rejoining only behind the recovery
//! code or the operating system's own lock, never repeats it by itself, and warns before removing
//! the last device, after which only the recovery code adds one.
//!
//! Native targets only: keys and nonces come from the operating system.
//!
//! # Shaped by the kernel as it stands
//!
//! The outbox reports one position for a whole page of changes, so an envelope smaller than a page
//! is cut by reading the outbox again with a smaller limit; with a position per change it can be
//! cut from one read. The kernel keeps the base of each local edit until told the edit has been
//! read back from the log, after which a change it meets may have been made knowing the edit; so
//! the client records where each envelope it appends lands, and releases the bases of its edits
//! once a pull has applied everything before that point. Envelopes carry no record of what their
//! author had seen, so of two concurrent edits only the device whose envelope lands later in the
//! log is told of the conflict; the other takes the winning value without a report.

mod begin;
mod clock;
mod conflicts;
mod credentials;
mod devices;
mod download;
mod error;
mod fault;
mod files;
mod library;
mod losses;
mod moving;
mod notify;
mod queue;
mod refused;
mod rpc;
mod standing;
mod state;
mod status;
mod store;
mod sync;
mod transfer;
mod transport;

pub use clock::{Ahead, clock_offset};
pub use credentials::{
    CREDENTIALS_FORMAT, CREDENTIALS_FORMAT_WITHOUT_WRAP, Credentials, CredentialsError,
};
pub use devices::{
    DeviceInfo, DeviceList, Removal, list_devices, remove_device, remove_this_device,
    remove_this_device_and_discard,
};
pub use download::{
    download, fetch, finish_download, may_drop, queue_missing_downloads, queued_partials,
};
pub use error::Error;
pub use fault::{Fingerprint, LogFault, fingerprint, log_fault, resend_all};
pub use files::{FilesReport, note_files};
pub use fongo_sync_protocol as protocol;
pub use fongo_sync_sqlite as sqlite;
pub use library::{
    DeviceOffer, Registered, WrapListing, add_device, create_library, create_library_with,
    create_library_with_entitlement, join_library, join_library_with,
};
pub use losses::{Checked, check_leave, check_leave_offline, check_move};
pub use moving::{move_to_library, move_to_library_and_discard};
pub use notify::{ChannelClosed, channel_closed, message_worth_syncing, worth_syncing};
pub use queue::{
    FileRefusal, FileStatus, file_status, queued_downloads_page, queued_uploads,
    queued_uploads_page, recoverable_downloads,
};
pub use standing::{Feature, Standing};
pub use state::{check as check_client_layout, cursor, step_past};
pub use status::{library_status, present_entitlement};
pub use store::{FileReader, FileStore, PartialFile, PartialToken, StoreError};
pub use sync::{
    Apply, Blocked, Newer, Pace, Refusal, Refused, SyncReport, Unknown, check_connection,
    max_envelope, merge_applied, sync, sync_with,
};
pub use transfer::{TransferReport, upload};
pub use transport::{Method, Request, Response, Transport, TransportError};
