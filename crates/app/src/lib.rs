//! What an application around a synced library would otherwise write for itself, above
//! `fongo-sync-client`:
//!
//! - [`Library`]: one value per open database, which opens it as every open of a synced library
//!   must (the application's migrations run with change capture suspended around them, capture an
//!   earlier open left suspended resumes, the registry is installed and the kernel's tables
//!   upgraded) and later takes, in paced steps, what that left to do; [`Library::sync`], which
//!   syncs it round after round, one sync of it at a time; and [`Library::create`],
//!   [`Library::join`] and [`Library::leave`], with the device's credentials kept by the
//!   application's [`CredentialStore`] and stored before the server is asked;
//!   [`Library::list_devices`] and [`Library::remove_device`], which list the library's devices
//!   and remove a lost one, and [`Library::remove_this_device`]; [`Library::remake`]
//!   and [`Library::follow`], which move a library to one made anew, as when the server deleted
//!   the one it synced with, keeping every row's identity. A leave, a move and a device's own
//!   removal are refused while they would lose something ([`MembershipError::WouldLose`]), each
//!   with a twin named `_and_discard` for a user who chose that; and [`Library::purge`], which clears
//!   the fields naming files of deleted rows in paced steps. [`Library::rescan`] recovers local
//!   writes that bypassed capture before the next sync.
//! - [`Library::upload`], [`Library::download`] and [`Library::fetch`] transfer attachments on
//!   their own database connections alongside sync. [`Library::file_status`] reads attachment
//!   queues for a list of files. After a restart, [`Library::recover_downloads`] checks partial
//!   files offline in pages.
//! - [`IdentityFile`]: a [`CredentialStore`] in one file of the library's state directory, with
//!   the secrets in a [`Keychain`] where one takes them; the system's own is
//!   `SystemKeychain`, with the feature `system-keychain`.
//! - [`Library::notices`]: what syncs of the library told, and what the application told
//!   ([`Library::tell`]), kept in the library's database until there are too many of a kind, each
//!   in the transaction that found it, with what was seen marked as it was shown; and
//!   [`Library::found`], what the last round that succeeded found standing.
//! - [`Pacer`]: the write-lock budget a library's sync shares with the application's own bulk
//!   writers.
//! - [`Scheduler`]: when a library syncs on its own, and the stream of its sync's [`Health`].
//!
//! Nothing here is held once per process: an application can have many libraries open at once,
//! each with its own database, pacer and hooks, and open each only when it is first used.
//!
//! This crate uses tokio's timer.

mod attachments;
#[cfg(unix)]
mod directory;
mod fence;
mod hosted;
mod identity;
mod keychain;
mod lapsed;
mod library;
mod membership;
mod moving;
mod notices;
mod pacer;
mod purge;
mod round;
mod schedule;
mod temporary;

pub use attachments::TRANSFER_LOCK_FILE;
#[cfg(unix)]
pub use directory::{DirectoryId, DirectoryPartial, DirectoryReader, DirectoryStore};
pub use fence::Refused;
pub use hosted::{
    Grant, HostedSite, Link, LinkAbandoned, LinkPolled, LinkSeen, LinkStage, LinkStarted,
    LinkStatus, SiteApi,
};
pub use identity::{
    IDENTITY_FILE, IdentityError, IdentityFile, KEYCHAIN_LEFT_FILE, KEYCHAIN_LOCK_FILE,
    NEXT_IDENTITY_FILE,
};
#[cfg(feature = "system-keychain")]
pub use keychain::SystemKeychain;
pub use keychain::{Keychain, KeychainError, MemoryKeychain};
pub use library::{
    BoxError, Config, Hooks, Library, Migrations, NewerSchema, OPEN_STEP_ROWS, OpenError, Opened,
    Problem, Settled,
};
pub use membership::{CredentialStore, Identity, MembershipError, Peeked, Purpose, Registration};
pub use moving::Remake;
pub use notices::{Found, NOTICES_KEPT_PER_KIND, Notice, NoticesError, Shown, Told, Unseen};
pub use pacer::{Hold, Pacer};
pub use round::{Round, Rounds, SYNC_LOCK_FILE, SyncError, SyncLock, Synced};
pub use schedule::{
    Backoff, Due, Ended, FileState, Health, IfDue, Run, SCHEDULE_FILE, SCHEDULE_LOCK_FILE,
    SCHEDULE_LOCK_WAIT, Schedule, SchedulePolicy, Scheduler, Status, Stop, SyncFailure,
};
