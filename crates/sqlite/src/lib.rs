//! fongo-sync over SQLite. Triggers notice an application's writes, [`Replica::collect`] turns
//! them into field-level changes, and [`Replica::apply`] merges changes from other replicas back
//! into the application's own tables. The application's schema is left as it is.
//!
//! Every decision is the core's (`fongo_sync_core::eval` and `plan`); this crate keeps the facts,
//! the rows' images and the mapping from local rows to entities, and does what the core says.
//!
//! A value a column's type affinity converts, such as the text `"1872"` written to an `INTEGER`
//! column, is shown as SQLite stores it (the integer 1872) while the merged state keeps the value
//! as it arrived. The conversion is not an edit: it is not sent back.
//!
//! Each call works on the connection's own SQLite handle, taken with sqlx's
//! `SqliteConnection::lock_handle` straight after a `ping`. sqlx 0.9 lends the handle by sending
//! the connection's worker thread an unlock command. When one `lock_handle` follows another with
//! no other command between them, it can find the lock free before the worker has taken it back,
//! and its unlock command is then left in the worker's queue; enough of those deadlock the
//! connection. The ping makes every earlier command run first. An application that also takes
//! the handle itself, on a connection it passes to the kernel, should do the same: send any
//! command it waits on, such as `ping` or a query, before each `lock_handle`.
//!
//! # Entry points
//!
//! Every call that reads or writes the database first reads, in one statement inside the
//! transaction or savepoint it works in (indexed reads of the kernel's meta table and one pass
//! over the schema), whether the kernel's tables are there, of which layout, and whether capture
//! is suspended; what it refuses, it refuses before changing anything.
//! [`Replica::installed_state`] reads the same and refuses nothing: the rules below are those of
//! every other call.
//!
//! - Tables of a later layout than this build's are refused by every call
//!   ([`Error::NewerLayout`]).
//! - Tables of layouts 3 to 8 are upgraded by `install`, `install_step`, `resume` and
//!   `suspend`, removed by `uninstall`, and read by `suspended`; every other call refuses them
//!   ([`Error::OlderLayout`]). [`Replica::installed`] reports an incompatible registry first.
//! - Tables of any other layout, or that record none, are removed by `uninstall` and refused by
//!   every other call ([`Error::UnknownLayout`]).
//! - Kernel tables some of which are missing, `fongo_meta` among them, are removed by
//!   `uninstall` and refused by every other call ([`Error::Corrupt`]).
//! - With no kernel tables, `install`, `install_step` and `resume` install, `suspend` does
//!   nothing, `uncollected_rows` answers 0 and both forms of [`installed`] answer false. Every other call but
//!   `uninstall` refuses ([`Error::NotInstalled`]). An install that finds no kernel tables
//!   first removes the client's own `fongo_client_` tables, which alone do not count as the
//!   kernel's and describe a state that is gone; `uninstall` removes them with the kernel's.
//!   Neither removes `fongo_client_unclaimed` while it holds a row: it lists files the device
//!   appended without claiming them, which it must still claim whatever state it goes on with.
//! - While capture is suspended (a suspend is recorded, or a collection that was installed
//!   lacks a trigger on its table; see [`Replica::resume`]), `install`, `install_step`,
//!   `collect`, `collect_step`, `apply`, `purge_step` and `uncollected_rows` refuse
//!   ([`Error::Suspended`]); the reads, `acknowledge`, `acknowledge_recorded` and `release_bases` answer as at any other
//!   time.
//! - Under a SQLite that writes a real in JSON otherwise than SQLite 3.54.1 does, `install`,
//!   `install_step` and `resume` refuse a registry keying a collection by a column of `REAL`
//!   affinity, and every call refuses where it meets a real in a natural key
//!   ([`Error::RealKeys`]). Under one that writes reals as 3.54.1 does, the first install,
//!   resume, collect or apply after tables of an earlier layout are upgraded whose registry
//!   holds a collection moves what another SQLite recorded for its rows keyed by reals to the rows
//!   it stands for, marks the rows a mark another SQLite wrote may stand for, and collects the
//!   rows and removals such a record or mark left unsent; every collect and apply marks the rows
//!   the marks made since may stand for. A build of an earlier layout refuses every call on
//!   tables this build has installed.
//!
//! Every call that writes, called with no transaction open, takes SQLite's write lock with its
//! first statement, so while another connection writes it waits in the busy handler. Called
//! inside the caller's transaction, it works in a savepoint of it and cannot take the lock
//! itself: the caller begins that transaction with `BEGIN IMMEDIATE`, since a deferred one that
//! has read fails with `SQLITE_BUSY` at its first write if another connection wrote meanwhile.
//! With `PRAGMA journal_mode=OFF`, in which SQLite cannot undo a write that fails, every such call
//! fails before it writes anything ([`Error::Sqlite`] with `SQLITE_ABORT`), leaving the caller's
//! transaction as it was.
//! Every read runs in a savepoint, so it answers from one state of the database; in
//! rollback-journal mode, another connection's commit waits for it while it lasts.
//!
//! # Reserved names
//!
//! Names beginning `fongo_`, in any case, are reserved to the kernel, its client and
//! `fongo-sync-app`, for tables, indexes and triggers; a registry naming such a table is refused. What the kernel does to
//! objects so named: `install`, `install_step`, `resume`, `suspend` and `uninstall` drop the
//! capture triggers, those named `fongo_<collection>_ai`, `_au` or `_ad`, or
//! `fongo_<collection>$moved_au` or `$leaving_ad`, whose body marks rows in
//! `fongo_dirty`; `uninstall` drops the tables any layout of the kernel made (from
//! `fongo_alias` to `fongo_shadow`, a fixed list) and those whose names begin exactly
//! `fongo_client_`; a first install drops the latter. Every call reads the kernel's objects
//! from the schema by name. Nothing else so named is touched, but an application's object
//! named as one of the kernel's would be taken for it; `install`, `install_step` and `resume`
//! refuse a trigger of the application's named as a capture trigger they would make
//! ([`Error::Reserved`]).
//!
//! Keys of `fongo_meta` that begin `app:` are left to the application and the crates built on
//! the kernel: the kernel writes none, and removes them only with the table, which `uninstall`
//! drops.
//!
//! # Files
//!
//! A field declared with [`Collection::file`] names a file with an encoded [`FileRef`]; merging
//! treats it as a plain field merged by clock. A value in it that is not a reference, written by
//! the application, adopted from rows already there or from elsewhere, is data: collected, sent
//! and shown as any value is, naming no file, and each operation that collects one reports it
//! ([`FileChanges::not_references`]) so that an application can repair it. The kernel answers, from the changes it holds, what the
//! protocol's rules for deleting files (`fongo_sync_protocol::api`, "Deleting files") ask of a
//! device. A server names a file by its content hash alone, so every answer is about a
//! [`ContentHash`]: a content is referred to while any value held names it, at any size.
//!
//! - [`Outbox::files`]: the files an outgoing batch sets, the ids to claim with it: every
//!   reference in any field but those the database recorded as naming no file, so a field or
//!   collection this registry does not declare is claimed as one naming files would be.
//! - [`Replica::refers`] and [`Replica::files`]: the contents the state may refer to, counted
//!   beyond the protocol's definition for data the registry cannot interpret, so that a replica
//!   of an older registry never reports as unreferred a content a later one's field names. A
//!   listing is read in pages and is not a snapshot: writes between its pages can keep it from
//!   naming a file referred to throughout. It is for showing files and finding candidates, never
//!   grounds for retiring one: that is decided with `refers` while `nothing_pending` holds.
//! - [`Replica::files_to_claim`]: the files rows held back and fields kept as this replica's own
//!   show, which no change it holds may set, to claim before each report that it has settled.
//!   [`Replica::settling`] reads them with whether anything is pending from one state; nothing
//!   that writes may run between that read and the report.
//! - [`Applied::files`] and [`Collected::files`]: what an operation did to the contents referred
//!   to. Every operation that can change them reports it: `apply`, `collect_step`,
//!   `install_step`, `purge_step` and `declare_same` ([`Declared::files`]) always; a whole collect, install or resume through
//!   [`Replica::collect_reported`], [`Replica::install_reported`] and
//!   [`Replica::resume_reported`], and a suspend through [`Replica::suspend_reported`]. An
//!   install that newly declares a field over values already held does not report them: read
//!   [`Replica::files`] after it.
//! - [`Replica::nothing_pending`]: whether the state is exactly what the replica has merged,
//!   with nothing of its own pending. The answers above are about what it holds now; only while
//!   this holds, and every envelope before the last one it merged is merged too, are they about
//!   the changes through that envelope.
//! - [`Replica::pending_rows`]: how many rows hold something no other replica was sent, or that was
//!   received and is not yet written here. What this registry cannot write is counted only by
//!   `kept_rows`.
//! - [`Replica::kept_rows`]: that count, and with it the rows this replica keeps something of that
//!   this registry cannot write: how many rows an uninstall would drop something of where this may
//!   be the last copy.
//! - [`Replica::long_rows`]: how many of the pending rows wait for a value a resend does not send.
//! - [`Replica::purge_step`]: clears, as local writes, the file fields of minted entities
//!   deleted long enough ago, in a way that never changes what any row shows.
//!
//! The values that may name files are indexed, so none of these reads the library whole; those
//! that ask about rows held back read every such row.
//!
//! Two rules make these answers sound, and this crate cannot enforce them:
//!
//! - a field marked as naming files is marked so in every version of the application that
//!   writes it, merged by clock, never part of a key, and never unmarked. A replica that does
//!   not know the field keeps its winner by clock and its greatest value, counting both
//!   while the field is undeclared. Every operation that reads the registry
//!   (an install, resume, suspend, collect, apply, resend, purge or declaration) refuses what it can tell breaks
//!   this, a field that a registry the database was installed under declared otherwise
//!   ([`Error::FileKind`]). An application installs its registry each time it opens the
//!   database, so that what the database records is the registry it uses.
//! - a device retires a file only with a `through` at or before which it has merged every
//!   envelope: one that skipped, refused or stepped past an envelope at or below `through`
//!   holds none of its changes, and cannot know whether they refer to the file. Nor may it
//!   have merged anything past `through`: a device whose own envelope landed past an envelope
//!   it has not merged holds the changes through no position of the log, and retires nothing
//!   until it has merged every envelope before its own. It retires only while
//!   [`Replica::nothing_pending`] holds, with `through` the last envelope it merged when every
//!   envelope before it is merged too. This crate does not know where envelopes landed; the
//!   device that sends them does.
//!
//! # What is supported and tested
//!
//! Collecting and installing in bounded steps are held to their documented bar and bounds in
//! the shape of registry and schema tested most: foreign keys enforced, minted collections with
//! owners, references, sets written together, `Max` and last-writer-wins fields and local
//! dependents, natural collections owned by minted ones, and identities each enforced by a
//! unique index. With foreign keys off, a nullable reference to a missing target can read as
//! NULL even when the table still holds its local id. Collecting that write clears the id
//! even if there is no change to send, so reusing the id cannot hide a later edit.
//! A natural key naming a missing row can make a step take the rest of its collection.
//! The tests in `steps.rs` measure SQLite's work for such keys and for rows waiting before,
//! among and after rows ready to collect.

mod adopt;
mod collect;
mod db;
mod error;
mod files;
mod follow;
mod image;
mod key_text;
mod long;
mod lost;
mod marks;
mod overwritten;
mod reconcile;
mod registry;
mod rekey;
mod replica;
mod shown;
mod store;
mod tables;

pub use error::{Error, Refusal, Result};
pub use files::{FileChanges, FilePage, FilesFrom, PurgeFrom, Purged, Referred, Settling};
pub use fongo_sync_core as core;
pub use fongo_sync_protocol::{ContentHash, FileRef};
pub use marks::{Mark, WriteTimes};
pub use registry::{Collection, Fetch, Field, Key, Kind, LocalDefault, Registry};
pub use replica::{
    Applied, COLLECT_ROWS, Collected, Conflict, Declared, Held, HeldReason, Inspection, Installed,
    Made, Outbox, ReplaceCapture, Replica, Resume, SetConflict, SetField, SharedNode, Suspension,
    TooLarge, Touched, Unsendable, Unsent, installed, installed_state,
};
