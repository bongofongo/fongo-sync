use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};
use std::time::{Duration, Instant};

use fongo_sync_protocol::api::{
    Appended, BatchPage, Capabilities, Devices, ErrorCode, ReadBatches, StoredBatch, batches_path,
    devices_path,
};
use fongo_sync_protocol::{
    BATCH_FORMAT, BlobId, DecodeError, DeviceId, ENVELOPE_FORMAT, Envelope, EnvelopeError,
    VerifyingKey, encode_batch, open, random_nonce, seal,
};
use fongo_sync_sqlite::core::{ALIAS, Change, DELETED};
use fongo_sync_sqlite::{
    Applied, COLLECT_ROWS, Collected, Conflict, Outbox, Replica, SetConflict, Touched,
};
use sqlx::{Connection, Sqlite, SqliteConnection, Transaction};

use crate::begin::writing;
use crate::clock::Ahead;
use crate::conflicts;
use crate::credentials::Credentials;
use crate::error::Error;
use crate::fault::LogFault;
use crate::files::{self, FilesReport, Unrecorded};
use crate::queue::{self, Queue};
use crate::refused;
use crate::rpc::{Body, Rpc, json};
use crate::state::{self, Digest32, Sending};
use crate::transport::{Method, Transport};

/// Envelopes asked for per page when the server states no maximum.
const DEFAULT_PAGE: u32 = 256;
/// Pages read in one call; [`SyncReport::more`] says when the log held more.
const MAX_PAGES: usize = 1_000;
/// Reads of an envelope that does not open, no two alike, after which a pull ends before it.
const READS_TO_REFUSE: usize = 3;
/// Syncs in which an envelope came to [`READS_TO_REFUSE`] such reads, after which it is refused.
/// Two could both fall within one bad spell, the second following the first within seconds; an
/// application that backs off waits longer before each one after it. A sync that fails later on, as
/// where the database is busy, has counted already, and one run again counts anew: under lock
/// contention all three can fall within one call of the app crate's `Library::sync`.
const SYNCS_TO_REFUSE: u8 = 3;
/// Envelopes read to look for a recorded envelope whose append was not answered.
const LOOK_FOR: u32 = 16;
/// Refusals listed in [`SyncReport::refused`]; [`SyncReport::refused_total`] counts them all.
pub(crate) const REFUSALS_LISTED: usize = 100;
/// The encoded size of a batch of one change with an empty collection and field and a null value.
const SMALLEST_BATCH: usize = 3 + 1 + 16 + 1 + 1 + 8 + 4 + 16;

/// How a sync shares the database with other connections that write to it. SQLite lets one
/// connection write at a time, and a sync takes that turn for each of its transactions: each step
/// of collecting local writes, each apply, `caught_up`, and the record and acknowledgment of each
/// envelope it sends. These settings keep each turn short and leave room between them.
/// [`Apply::pace`] gives them; [`sync`] uses the defaults.
///
/// With the defaults, a writer on another connection that waits in SQLite's busy handler usually
/// waits about `hold`, one apply and `pause`, and longer when several connections compete for the
/// same gap. Joining 200,000 changes on a fast laptop while two writers and a reader each used the
/// database every 20 ms, the worst wait in a run was about a second, with a pause of 150, 200 or
/// 250 ms alike; each 50 ms more pause cost about a second of sync time and did not remove that
/// tail. Readers wait too in rollback-journal mode, up to about 0.3 s there. A busy timeout near
/// 1 s is therefore marginal whatever the pause: give other connections several seconds, such as
/// sqlx's default of 5 s.
///
/// Setting `pause` to zero, without letting writers through in [`Apply::between`], makes a large
/// sync slower than one bounded by nothing and no fairer to writers in the busy handler; it suits
/// an application whose writers all wait on a gate of its own that `between` opens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pace {
    /// Most changes one apply transaction is given. Received envelopes are held until the next
    /// would take the count past this, and what is held is then applied and the cursor stored past
    /// it; an envelope is never split, so one holding more than this is applied alone. Where what
    /// is held ends inside a write to a set of fields that change together that the next envelope
    /// goes on with, as a sender of an earlier version cuts one, or any sender one longer than
    /// the server accepts, the next is held too while fewer than twice this many changes are
    /// held, so that the write is applied, and its conflict reported, whole. 0 counts as 1, one
    /// envelope per apply. Default 4,000. An apply takes longer the larger the library: on
    /// a fast laptop, the kernel's work for 4,000 changes took about 50 ms in a new library and
    /// about 180 ms in one of 200,000 changes, before an application's own [`Apply::apply`] work
    /// and on slower devices more.
    pub apply: usize,
    /// About how many rows written since the last collect one transaction collects. Before each
    /// apply, while at least this many rows wait to be collected, the sync collects them through
    /// [`Apply::collect`] in transactions of their own, paced as the others, until those steps
    /// have collected, in all, as many rows as waited when the first of them began, or one finds
    /// that only rows that cannot be collected yet are left; the apply then collects what is
    /// left, which is what was written during the steps, those rows, and fewer than this many
    /// besides. A step takes more where rows it takes depend on later ones, share a millisecond,
    /// or follow rows that wait; see [`Replica::collect_step`]. 0 counts as 1. Default
    /// [`COLLECT_ROWS`].
    ///
    /// This field is new: code that builds a `Pace` naming every field must name it too, or
    /// start from `..Pace::default()`.
    pub collect: usize,
    /// Most changes this device seals into one envelope, so a receiver's single apply of it stays
    /// short; the server's maximum envelope size can make envelopes smaller still. No envelope
    /// ends a write to a set of fields that change together midway: one this count would cut is
    /// carried whole, past it, and one the size would cut goes to the next envelope. 0 counts as 1.
    /// Default 1,000. It also bounds how long a sync holds the write lock to read and seal an
    /// envelope and record it as being sent: on the order of a millisecond for 50 changes and
    /// several milliseconds for 1,000.
    pub seal: u32,
    /// How long the sync holds the write lock, summed over its transactions, before it pauses.
    /// Default 250 ms.
    pub hold: Duration,
    /// How long it then leaves the write lock free before its next transaction, so that a writer
    /// waiting in SQLite's busy handler, which sleeps up to 100 ms between tries, wakes inside it.
    /// The pause is timed by a thread of the client's own and is taken only when another
    /// transaction follows. Zero never pauses. Default 150 ms.
    pub pause: Duration,
    /// How long syncs that ran just before this one held the write lock since they last paused:
    /// [`SyncReport::held`] of the last of them. The time a sync holds the lock starts from this,
    /// so a caller that syncs again at once, as while [`SyncReport::more`] is set, keeps the
    /// pauses it would have had in one longer sync; when it is already `hold` or more, the sync
    /// pauses before its first write. Default zero.
    pub held: Duration,
}

impl Default for Pace {
    fn default() -> Pace {
        Pace {
            apply: 4_000,
            collect: COLLECT_ROWS,
            seal: 1_000,
            hold: Duration::from_millis(250),
            pause: Duration::from_millis(150),
            held: Duration::ZERO,
        }
    }
}

/// Waits `duration`. A thread of its own sleeps and wakes the task, so a sync needs no particular
/// runtime's timer; if the thread cannot be made, it does not wait.
pub(crate) async fn pause(duration: Duration) {
    let state: Arc<Mutex<(bool, Option<Waker>)>> = Arc::default();
    let mut started = false;
    std::future::poll_fn(|cx| {
        let mut shared = state.lock().unwrap_or_else(|e| e.into_inner());
        if shared.0 {
            return Poll::Ready(());
        }
        shared.1 = Some(cx.waker().clone());
        if !started {
            started = true;
            let state = state.clone();
            let spawned = std::thread::Builder::new().spawn(move || {
                std::thread::sleep(duration);
                let mut shared = state.lock().unwrap_or_else(|e| e.into_inner());
                shared.0 = true;
                if let Some(waker) = shared.1.take() {
                    waker.wake();
                }
            });
            if spawned.is_err() {
                return Poll::Ready(());
            }
        }
        Poll::Pending
    })
    .await
}

/// Why an envelope from the server's log was skipped instead of applied. An envelope this build
/// cannot read because a later version may have written it is not skipped; see [`Newer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Refusal {
    /// It does not decode as an envelope of the format this build writes, and does not name a
    /// later format; or what it decrypts to does not decode as a batch, for a reason other than
    /// those [`Unknown`] lists. Damaged, or written by no version.
    Malformed,
    /// It names another library.
    WrongLibrary,
    /// Signed by the library's recovery key, which may add devices but never writes.
    RecoveryKey,
    /// Signed by a key the library's device list does not hold. Not reported by this version: such
    /// an envelope may become valid once the list catches up, so it blocks the pull instead (see
    /// [`SyncReport::blocked`]).
    UnknownDevice,
    /// Its signature does not verify against the key of the device it names.
    BadSignature,
    /// It does not decrypt under the library's key for its epoch, which is no later than this
    /// device's ([`Credentials::epoch`]), so whoever wrote it lacks the library secret.
    Undecryptable,
    /// The pull stopped at it, and the application chose to step past it with
    /// [`crate::step_past`]. Its changes are given up on this device.
    SteppedPast,
}

/// What an envelope the pull stopped at holds that this build does not know. Each is what a later
/// version of the protocol may write; each could also come from a writer that breaks the protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Unknown {
    /// The envelope's format is later than [`fongo_sync_protocol::ENVELOPE_FORMAT`]. Nothing
    /// after the format byte is read, so nothing vouches for the envelope: any server can write
    /// one.
    EnvelopeFormat(u8),
    /// It is sealed under a key epoch later than this device's ([`Credentials::epoch`]) and does
    /// not decrypt under the key this build derives for that epoch: the library's key may have
    /// changed. Its signature verified.
    Epoch(u32),
    /// The batch inside is of a format later than [`fongo_sync_protocol::BATCH_FORMAT`].
    BatchFormat(u8),
    /// The batch sets flags this build does not know.
    BatchFlags(u8),
    /// A value in the batch has a type tag this build does not know.
    ValueTag(u8),
}

/// An envelope the pull stopped at because it may have been written by a later version of the
/// protocol than this build speaks: skipping it could lose changes for good, so the cursor stays
/// before it, nothing from it on is applied, and every later sync stops at it again until a
/// build that reads it continues from there. Everything before it was applied, and the outbox is
/// still sent. Tell the user that the library holds data from a newer version and this one needs
/// an update.
///
/// A server can fabricate one of [`Unknown::EnvelopeFormat`], and one of [`Unknown::Epoch`] signed
/// by a key it lists as a device, so a faulty or hostile server can keep a device stopped here;
/// this report is how the application learns of it. The batch kinds are sealed under the
/// library's key, so only a holder of the library secret writes them.
///
/// While a sync reports this, change notifications past the cursor still say a sync is worth
/// running ([`crate::worth_syncing`]), but this build reads no further: a sync is then worth
/// running only to send what this device writes. A sync that has nothing to send appends
/// nothing, so syncing on each notification does not feed itself. The client records where it
/// stopped and what bytes it found there, so each later sync reads that one envelope again, to see
/// whether it can now read it or the server now holds other bytes there, and reads on if so.
///
/// An envelope no build will ever read, such as one damaged in the server's storage, stops every
/// device of the library for good. [`crate::step_past`], called with [`Newer::seq`] and
/// [`Newer::digest`], lets the next sync skip it and read on, giving up its changes on this
/// device; it is for the application to offer, and only on the user's say. It applies to a stop
/// of every [`Unknown`] kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Newer {
    pub seq: u64,
    /// The device the envelope names; `None` for [`Unknown::EnvelopeFormat`], whose layout this
    /// build cannot read.
    pub device: Option<DeviceId>,
    pub unknown: Unknown,
    /// A SHA-256 of the envelope's bytes, which [`crate::step_past`] takes.
    pub digest: [u8; 32],
}

impl Newer {
    /// A report of a stop, as an application's own tests may need one.
    pub fn new(seq: u64, device: Option<DeviceId>, unknown: Unknown, digest: [u8; 32]) -> Newer {
        Newer {
            seq,
            device,
            unknown,
            digest,
        }
    }
}

/// One envelope skipped and never applied, once two reads of it gave the same bytes, or three
/// syncs each read it three times and never the same. It does not stop the sync that skips it, and
/// the cursor moves past it, so it is not read again: its changes are missing on this device until
/// some device that holds them sends them again. Nothing this device can call asks for that. They
/// come back when the same fields are edited again on another device; when a device that holds them
/// resolves a [`LogFault`](crate::LogFault) of its own with [`crate::resend_all`], which refuses to
/// run without one; or when the devices move to a new library ([`crate::move_to_library`]), as each
/// then sends everything it holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Refused {
    /// Its place in the log it was read from.
    pub seq: u64,
    /// The device the envelope names as its author, when it could be read. Its signature vouches
    /// for the name only where `reason` is [`Refusal::Undecryptable`], [`Refusal::Malformed`] or
    /// [`Refusal::SteppedPast`]; for any other reason anyone, the server included, may have
    /// written it.
    pub device: Option<DeviceId>,
    pub reason: Refusal,
}

/// An envelope the pull stopped at: its signer is not in the library's device list, even fetched
/// afresh. An honest server stores only envelopes from listed devices, so the list is behind or
/// the server is faulty; either way the envelope may become valid, so the cursor stays before it
/// and every later sync tries it again. Change notifications keep reporting a sync worth running
/// meanwhile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Blocked {
    pub seq: u64,
    pub device: DeviceId,
}

/// What one [`sync`] did.
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct SyncReport {
    /// Changes received from other devices and applied, whether or not they won. Those this
    /// database sent and read back are not counted; those sent from another database with this
    /// device's credentials, or from this one before a backup of it was restored, are.
    pub received: usize,
    /// Changes this device sent.
    pub sent: usize,
    /// What applying them did, merged over every apply in the sync with [`merge_applied`]:
    /// changes accepted, rows touched, conflicts, one for each local edit with the latest remote
    /// change it met, a set conflict for each such edit to a set of fields that change together
    /// whose remote write an apply held whole, and entities still waiting. A conflict's, or a
    /// set conflict's, `gid` and `key` are as the sync
    /// leaves them, looked up once it is done: `gid` is the id of the entity's group, and `key`
    /// that of the row holding the entity or any entity merged with it, `None` if no row does. A
    /// later apply of the same sync may have merged the entity into a group, removed its row, or
    /// given the row's key to another entity, and a local edit an earlier apply reported under
    /// the entity's own id is reported once, under the group's. Each lookup takes about 75 µs on
    /// a fast laptop; if one fails, the conflict keeps the id and key its apply reported, and the
    /// sync still returns its report. `touched` lists keys in the order the sync
    /// first touched them, each key's entries together. Within a key it holds one entry per
    /// entity, that entity's last, in the order those entries came: the entities that left the
    /// key come before the one it was left holding. `shared` lists each node some apply found
    /// two databases writing as, such as a database restored from a backup and the one that
    /// went on without it. `too_large` lists the rows held back whole because a change to them
    /// seals to an envelope longer than the server accepts, which the sync records in the
    /// database as it begins ([`Replica::record_max_envelope`]) for every collect there, the
    /// application's own included: everything else was sent, and such a row is sent whole once
    /// the application shortens the value. `unsendable` lists the rows held back whole because
    /// they cannot be sent as they are written, each sent once the application rewrites it.
    pub applied: Applied,
    /// The first refusals, at most 100: those of earlier syncs that returned no report, as when
    /// their send failed, and then this sync's. Each is kept in the database, in the transaction
    /// that moves the cursor past the envelope, until a sync that returns `Ok` reports it; should
    /// forgetting it then fail, or another sync on this database return it at the same time, it
    /// is reported twice.
    pub refused: Vec<Refused>,
    /// Every refusal `refused` stands for, listed or not.
    pub refused_total: usize,
    /// Set when the pull stopped at an envelope from an unlisted signer. What came before it was
    /// applied and the outbox was still sent.
    pub blocked: Option<Blocked>,
    /// Set when the pull stopped at an envelope a later version of the protocol may have written.
    /// What came before it was applied and the outbox was still sent.
    pub newer: Option<Newer>,
    /// The pull stopped after the most pages one call reads, with more waiting. Everything read
    /// was applied and the outbox was sent; call again to read on.
    ///
    /// Also set while the syncs after the client's tables are upgraded from layout 2 hash the log
    /// up to the cursor: such a sync reads nothing past the cursor, sends nothing and does not
    /// call [`Apply::caught_up`] until the hash is done; call again.
    pub more: bool,
    /// Changes were left unsent because another sync on this database had an envelope recorded
    /// as being sent: this one sends nothing then, so as not to seal the same changes twice. The
    /// other sync sends them once its envelope is acknowledged, but if it has stopped or crashed,
    /// they wait for the next sync, which sends its envelope first. Sync again soon.
    pub sending_elsewhere: bool,
    /// The last sequence number this sync knows the library's log to hold.
    pub head: u64,
    /// How long this sync held the write lock since it last paused, counting [`Pace::held`] when
    /// it did not pause; give it as [`Pace::held`] to a sync that follows at once.
    pub held: Duration,
    /// What the sync did about files: claims, the settled report and retirements.
    pub files: FilesReport,
    /// This device's clock less the server's, in seconds, read from the server's answer to the
    /// sync's first request as [`clock_offset`](crate::clock_offset) reads it; `None` where that
    /// answer had no `Date` header this client reads. An application warns the user where it is
    /// more than a minute or so either way.
    pub clock_offset: Option<i64>,
    /// The change this sync received stamped furthest ahead of this device's clock, where one was
    /// ahead by more than a second. Such a change wins over every edit made before real time
    /// reaches its clock, and drags forward the clock of every device that merges it. Where this
    /// device's own clock is behind, every change looks ahead by as much, which
    /// [`SyncReport::clock_offset`] shows; an application warns the user where a change is ahead
    /// by a minute or so more than that.
    pub ahead: Option<Ahead>,
}

/// One round with the server: reads the envelopes after the stored cursor, applies what other
/// devices wrote, then seals and appends this device's outbox.
///
/// `now` gives the current unix time in seconds; every request is stamped with it.
///
/// The cursor is stored after every page read. Received changes are held, whole envelopes at a
/// time and across pages, until the next envelope would take them past [`Pace::apply`], and then
/// applied together with the cursor in one transaction, so a crash at any point leaves either both
/// or neither; re-reading changes already applied is harmless. Local writes are collected before
/// each apply, in steps of [`Pace::collect`] rows each committed on its own, and what remains by
/// the apply itself. A local edit to a field that reports conflicts is compared with every remote
/// change to it until the pull has read past the envelope that carried it, and a remote change
/// met before that point is reported in [`SyncReport::applied`].
///
/// Each apply's conflicts are kept in the database, in the transaction of that apply, until a
/// sync returns them: a sync that fails after its pull, as when its send fails, reports nothing,
/// and the next sync that returns `Ok` reports them, before its own, and then forgets them. Should
/// forgetting them fail, or another sync on this database return them at the same time, they are
/// reported twice. [`sync_with`] keeps them the same way only when its [`Apply`] says so with
/// [`Apply::keeps_conflicts`]; otherwise it keeps none of its own, as its [`Apply`] is given each
/// apply's conflicts in that apply's transaction, but reports and forgets those kept before. A
/// set conflict is kept as the conflicts of its fields that report conflicts, each on its own:
/// the sync that keeps it reports it whole, and a later sync, after this one failed, reports
/// those conflicts, from one apply, without the set's fields that report none.
///
/// Conflicts are reported on one side only. Of two concurrent edits, only the device whose
/// envelope lands later in the log is told; the device whose envelope landed first has released
/// its edit's base by the time it reads the other, and takes the other's value, when that wins,
/// without a report. Envelopes carry no record of what their author had seen, so a change read
/// after one's own envelope cannot be told apart from one made knowing it. A deletion that took
/// concurrent work is told to the device that deleted, and to the other where it can be sure; see
/// [`fongo_sync_sqlite::Conflict`].
///
/// Whatever is held is also applied before this returns an error, so a failure part-way keeps the
/// progress made.
///
/// An envelope this build cannot read is either skipped or stopped at. One that is damaged or
/// forged is read once more, in a request of its own, as only the answer may have been damaged; it
/// is then applied if it opens. Where both reads gave the same bytes it is skipped and listed in
/// [`SyncReport::refused`], by the next sync that returns `Ok` should this one fail. Where three
/// reads all differ, what the log holds there cannot be told: the pull stops before it, and the
/// sync sends the outbox and then fails with [`Error::MalformedResponse`]. The third sync in which
/// that happens skips and lists the envelope instead, and reads on. A damaged or forged envelope is
/// one that does not decode in the formats this build writes, names another library, is signed by
/// the recovery key, fails its signature, does not decrypt at an epoch no later than this device's,
/// or decrypts to a batch that does not decode for any reason but those below. One that a later version of the protocol may have
/// written stops the pull, reported in [`SyncReport::newer`]: its envelope format is later than
/// this build's; it does not decrypt at a later epoch than this device's; or the batch inside is
/// of a later format, sets unknown flags or holds a value of an unknown type. The cursor stays
/// before it, so a build that reads it continues from there and nothing is lost. Sending does not
/// depend on reading: the outbox is still sent, and this device's own envelopes then land past
/// the cursor and are read back, and the bases of its edits released, by a build that reads on.
///
/// Each envelope to send is sealed and recorded in the database in one transaction that holds the
/// write lock, and the outbox acknowledged and the record cleared in one transaction once the
/// server confirms; the write lock is not held while the server is asked. When a sync
/// stops between the two, whether or not the server stored the envelope, the next sync appends
/// the same recorded bytes again before anything new, unless it finds them in the log: by its
/// pull, or, when the pull stopped before the end of the log, among the 16 envelopes after the
/// head it knew when it recorded them, comparing bytes only. Found, they are not sent again. They
/// are also sent, and nothing new is, by a sync that fails because the server answers its pull with
/// [`ErrorCode::Internal`](fongo_sync_protocol::api::ErrorCode::Internal) while it still serves the
/// envelope at the cursor: a server that numbered the envelope and lost its bytes can serve no
/// device what follows until it has them again. For the same reason the look among those 16 ends
/// at a read answered so, and the bytes are sent.
///
/// A copy of an envelope can still reach the log: when the recorded envelope landed further on
/// than that, as when other devices appended meanwhile or the pull that preceded it stopped short
/// of the head, or lies past a read that the server failed, or from a server that stores an
/// identical envelope twice of its own accord. Every
/// device applies the copy idempotently, and this device takes the first copy it reads as where
/// its envelope landed, whichever copy the server named. That holds for envelopes this build
/// appended; an append recorded by a build whose tables were of layout 1 carries no digest, so a
/// copy such a build left in the log can still have a remote change between the copies reported
/// once as a conflict with this device's edit. Changes are not re-sealed
/// into a second, different envelope, with one exception: when the server refuses the recorded
/// envelope itself, as too large or not one it accepts, the record is dropped and its changes,
/// still in the outbox because they were never acknowledged, are sealed afresh under the server's
/// current limits. Should the server in fact hold the earlier envelope, its changes then arrive
/// twice, which every device applies idempotently; but this device knows only where the second
/// landed, so a remote change between the two that edits a field reporting conflicts is reported
/// as a conflict with this device's edit, though it may have been made knowing it.
///
/// Syncs on several connections to one database at once do not seal the same changes twice: a sync
/// that finds an envelope recorded by another sync it did not load at its start sends nothing more,
/// sets [`SyncReport::sending_elsewhere`], and leaves that envelope to the other sync or, should it
/// never be acknowledged, to the next sync. Each sync clears the record only of the bytes it found
/// or sent, and the record of where a pull stopped only once the stored cursor is past it, so
/// neither erases what another wrote. A pull that meets an envelope another sync appended meanwhile
/// knows it as this device's own. Where one gives up an envelope no two of its reads of which agreed
/// and another reads it whole, the one that stores its cursor first stands, and the other fails with
/// [`Error::ResolvedMeanwhile`], writing nothing more. What remains: a sync that finds at its start an envelope recorded
/// by another sync still sending it cannot tell it from one left by a crash, and appends the same
/// bytes again, which a server that stores an identical envelope only once answers with the first
/// copy's place, and which otherwise leaves a copy in the log as above.
///
/// Envelopes this device signed are applied like any other: applying a change already held is a
/// no-op, and a database restored from a backup, or a second database sharing these credentials,
/// may not hold them. Such a database writes as the same node as the one it was copied from, and
/// what an apply finds of that is reported in [`SyncReport::applied`] as
/// [`fongo_sync_sqlite::SharedNode`]s; nothing is refused for it. An append the server places right after the cursor moves the cursor past
/// it, so a device does not usually read back what it sent.
///
/// # Other writers
///
/// SQLite lets one connection write at a time. A sync writes in transactions of its own: steps of
/// collecting local writes and each apply, then [`Apply::caught_up`], then for each envelope it
/// sends one that seals and records it and one that acknowledges it. Each takes the write lock
/// with its first statement, waiting for it in the connection's busy handler, and holds it until
/// it commits, so the longest hold is the largest of them. What bounds each: a step of
/// collecting takes about [`Pace::collect`] rows, more where rows depend on later ones, share a
/// millisecond or follow rows that cannot be collected yet, at worst every row waiting; an
/// apply takes at most [`Pace::apply`] received changes unless one envelope holds more, and
/// collects the rows written while the steps before it ran, which nothing bounds, with fewer
/// than [`Pace::collect`] left over besides; [`Apply::caught_up`] holds what the application
/// makes it hold; sealing and recording an envelope reads and seals at most [`Pace::seal`]
/// changes, and an acknowledgment is small. Nothing here bounds what the application does outside
/// a sync: [`Replica::resume`], a first [`Replica::install`] over rows
/// already in its tables, and a plain [`Replica::install`] or [`Replica::collect`] each hold the
/// lock for everything they do. A first [`Replica::install_step`] records the rows it finds in
/// one transaction and leaves adopting them to steps, which a sync takes as steps of collecting
/// before its first apply; an apply adopts whatever is left first, whole.
///
/// Between transactions no transaction is open; once the sync has held the lock for
/// [`Pace::hold`] in all, it leaves it free for [`Pace::pause`] before the next, long enough for a
/// writer waiting in SQLite's busy handler on another connection to wake and write. A sync that
/// holds the lock for less than [`Pace::hold`] never pauses. [`sync_with`] also calls
/// [`Apply::between`] in each gap, where an application can let its own writers through.
///
/// # The connection
///
/// A sync needs a connection with no transaction open, as SQLite and sqlx both count them: it
/// commits transactions of its own, and a step given through [`Apply`] that ended its transaction
/// would end a caller's. It does not run inside a caller's transaction. It checks first, with
/// [`check_connection`], and otherwise fails with [`Error::ConnectionUnsound`] before reading or
/// writing anything.
///
/// It needs the kernel installed, of the layout this build uses, with capture running: it asks
/// [`fongo_sync_sqlite::installed`] and [`Replica::suspended`] next, before reaching the server,
/// and otherwise fails with
/// [`Error::Database`] carrying the kernel's refusal, such as
/// [`fongo_sync_sqlite::Error::Suspended`] after a suspend that no resume has ended.
///
/// A sync that returns `Ok`, or any error other than [`Error::ConnectionUnsound`], leaves the
/// connection sound. [`Error::ConnectionUnsound`] means it cannot be trusted: sqlx may count a
/// transaction SQLite has ended, or SQLite may hold one nothing will end, and what is written on
/// it then may never reach the file. Close it, awaiting the close, before writing anything more,
/// and open a fresh one: a connection only dropped, or left open, can keep its write transaction
/// on the file, and the fresh one then finds the database locked. A pooled connection is detached
/// and closed rather than given back.
///
/// A sync that panicked or was dropped can leave the connection unsound too, and returns nothing to
/// say so; the next sync reports it, before reading or writing anything.
///
/// # Refusals of this device's standing
///
/// A refusal that says something about this device's place in the library has an
/// [`Error::standing`], and [`crate::Standing`] says what to tell the user and do:
/// - [`Standing::DeviceRemoved`](crate::Standing::DeviceRemoved),
///   [`Standing::NotAMember`](crate::Standing::NotAMember) and
///   [`Standing::NoSuchLibrary`](crate::Standing::NoSuchLibrary) refuse the first signed request,
///   the read at the cursor, so the sync applies, seals and sends nothing. The outbox and an
///   envelope recorded as being sent stay as they were, and every later sync fails the same way
///   until the standing changes.
/// - [`Standing::NotEntitled`](crate::Standing::NotEntitled) leaves reading to work, so the sync
///   applies what the others sent, and is refused at its append. The envelope stays recorded, and
///   the first sync after the library is entitled again sends it; until then this device neither
///   settles nor retires files. [`Standing::LibraryFull`](crate::Standing::LibraryFull) on an
///   append is the same.
/// - The sync's [`SyncReport`] is lost with the error, though what it applied is kept, and the
///   envelopes it refused and the conflicts it found are reported by the next sync that returns
///   `Ok`. Only a [`sync_with`] whose [`Apply`] keeps no conflicts leaves none for it: they then
///   count as reported, and the application reads them as they are applied, in [`Apply::apply`].
///
/// A server over one of its temporary limits refuses with
/// [`ErrorCode::RateLimited`](fongo_sync_protocol::api::ErrorCode::RateLimited), at whichever
/// request it reaches the limit, which is no standing: the sync fails with an error whose
/// [`Error::is_temporary`] is true, keeps what it applied and sent, and a later sync goes on from
/// there. Met while claiming, settling or retiring files, after the rows went through, it is
/// noted in [`FilesReport::failed`](crate::FilesReport::failed) as a lost answer is, and the sync
/// succeeds.
///
/// # What the server is relied on for
///
/// - Numbering each library's envelopes 1, 2, 3 and so on without gaps, as the protocol states. A
///   page that skips, repeats or reorders a number is refused as malformed.
/// - Keeping what it stored, byte for byte, which is checked as far as this device can: each sync
///   reads first the envelope at the cursor again, and compares it with the digest kept of it, or
///   sends the digest to a server that compares it itself
///   ([`Capabilities::read_have`](fongo_sync_protocol::api::Capabilities::read_have)), and reads
///   it after all where that server does not say that it matched; an envelope this device appended
///   must be at the place the server named; and an append answered at a position this device has
///   read must be read back there. A sync that finds otherwise fails with [`Error::LogFault`] and
///   stores the fault; see [`crate::LogFault`]. Reading the envelope at the cursor costs its bytes
///   in every sync, and a page read more where the new envelopes fill whole pages; a pull stopped
///   at a later version's envelope reads two envelopes where it read one, a page more only where
///   the server's pages hold one. A server that compares it itself spares all of that, and is taken
///   at its word that the envelope is there. A suspect answer to an append costs one read of one
///   envelope.
/// - After the client's tables are upgraded from layout 2, which kept no fingerprint, the next
///   syncs read the log from its start to the cursor, every page one sync reads each, storing how
///   far they got after each page, to make one: a cursor at `c` with pages of `p` envelopes takes
///   `c / (1000 p)` syncs rounded up, as the cursor does not move meanwhile, however fast the log
///   grows. Until that is done each sync reads the envelope at the cursor, which must be there or
///   the sync fails with [`crate::LogFault::Behind`]; reads nothing past it, sends nothing and does
///   not call [`Apply::caught_up`], and sets [`SyncReport::more`]. In that window a log rewritten
///   at or before the cursor, but not shortened, is not found, now or later, as with any rewrite
///   behind the cursor.
/// - Nothing else about appends: storing an identical envelope only once is welcome but not
///   relied on, since a copy is applied idempotently.
///
/// An [`Error::Transport`] that [`is_unsent`](crate::TransportError::is_unsent) says only that the
/// request that failed never left this device: an earlier request of the same call may have reached
/// the server and been acted on. Treat it as any other transport failure.
pub async fn sync<T: Transport>(
    conn: &mut SqliteConnection,
    replica: &Replica,
    transport: &T,
    credentials: &Credentials,
    now: impl Fn() -> u64 + Sync,
) -> Result<SyncReport, Error> {
    let (mut resets, mut least) = (0, 0);
    let result = run(
        conn,
        replica,
        transport,
        credentials,
        now,
        &mut (),
        false,
        &mut resets,
        &mut least,
    )
    .await;
    let result = store_fault(conn, credentials.library_id(), resets, least, result).await;
    finish(conn, result).await
}

/// The longest envelope the server accepts, as it states it to anyone before any sign-in, or
/// `None` where it states no limit: the limit a sync records in the database as it begins
/// ([`Replica::record_max_envelope`]). Before the first sync has recorded it, give it to the
/// replica that first installs over rows already in the tables
/// ([`Replica::with_max_envelope`]), so that a row too long to send is held back there rather
/// than collected into the outbox, where it would stop every later sync with
/// [`Error::ChangeTooLarge`]. That install records it in the database, so a later open with a
/// replica given no limit holds the row back too. Sends one unsigned request and changes nothing.
///
/// Fails with [`Error::MaxBatchTooSmall`] where the limit is below any envelope, as a sync does.
///
/// The call changes nothing on the server, so whether an [`Error::Transport`]
/// [`is_unsent`](crate::TransportError::is_unsent) matters to no caller: call again.
pub async fn max_envelope<T: Transport>(transport: &T) -> Result<Option<u64>, Error> {
    let rpc = Rpc {
        transport,
        now: &|| 0,
    };
    match rpc.capabilities().await?.max_batch_bytes {
        Some(max) if max < envelope_len(SMALLEST_BATCH) as u64 => {
            Err(Error::MaxBatchTooSmall { max })
        }
        max => Ok(max),
    }
}

/// How [`sync_with`] applies what it receives, what it does once a pull has read the whole log,
/// what it does between transactions, and how it paces them. [`sync`] uses `()`, which keeps every
/// default.
///
/// [`Apply::apply`], [`Apply::refused`] and [`Apply::caught_up`] are given the connection inside a
/// transaction the client opened, and must neither commit nor roll it back; a savepoint of their
/// own is fine, as [`Replica::apply`] makes one. Everything they write there is the application's, and is
/// committed or rolled back with whatever the client writes in that transaction. A write to a
/// synced table is a local edit like any other, collected by the next apply.
///
/// Some statements end the transaction as a side effect: SQLite answers some failures by rolling
/// it back, as with `INSERT OR ROLLBACK`, a trigger's `RAISE(ROLLBACK)` or a full disk. When a
/// method returns with the client's transaction ended, even having caught that error, the sync
/// fails with [`Error::TransactionEnded`] and the cursor does not move; whatever the method wrote
/// after the transaction ended was committed on its own.
///
/// The savepoint `fongo_client_watch`, made before each call, and the temporary table of that
/// name are the client's: a method must not release the savepoint, roll back to it, or write the
/// table. Rolling back to it fails the sync as an ended transaction does; releasing it fails the
/// sync too, though nothing was lost.
///
/// Because a method can end the transaction it is given, a sync never runs inside a caller's
/// transaction, and one that panics can leave the connection unusable; see [`sync`].
///
/// Implement it with `async fn`; the futures must be `Send`.
pub trait Apply: Send {
    /// Applies a batch of received changes and returns what that did, which is merged into
    /// [`SyncReport::applied`]. By default, `replica.apply(conn, changes)`. An implementation
    /// passes `changes` to [`Replica::apply`] once, may apply again with no changes, and returns
    /// those applies combined with [`merge_applied`].
    ///
    /// `changes` may hold this device's own, read back from the log, and may hold changes an
    /// earlier apply was given: the log can hold a second copy of an envelope, from a server that
    /// stores an identical envelope twice or from an envelope sealed again after the server
    /// refused it. Applying a change again is a no-op, so an implementation works from what the
    /// apply did, such as [`Applied::touched`], and not from the changes it is given.
    ///
    /// It is called for every apply the client makes, including the apply with no changes a sync
    /// makes when it receives nothing: that apply collects local writes and may write rows held
    /// back before, so what it touched need not be empty. Rows written by the steps of collecting
    /// before an apply are reported by [`Apply::collect`] instead, in each step's transaction.
    ///
    /// `changes` holds whole envelopes, at most [`Pace::apply`] changes unless one envelope holds
    /// more. A pull can thus make many applies, and a field changed remotely more than once before
    /// this device's own edit of it was read back can be reported as a conflict by more than one
    /// of them, each with a later change; [`merge_applied`] keeps the last. A conflict's `gid`
    /// and `key` here are as this apply leaves them; a later apply of the same sync can merge the
    /// entity into a group, remove its row or give the row's key to another entity, so neither is
    /// kept from one apply to the next. [`SyncReport::applied`] gives them as the sync ends.
    ///
    /// In the same transaction, after this returns, the client stores the cursor past the
    /// envelopes `changes` came in, so the rows applied, everything this wrote and the cursor are
    /// committed together or not at all; once committed, those envelopes are not read again. When
    /// this or anything after it in the transaction fails, the transaction is rolled back, the
    /// cursor stays before them, and the sync returns an error, so there is no report. A failure
    /// part-way through a pull stops the reading, and, as after any failure there, the client
    /// applies what it holds once more, calling this again with the same changes and keeping what
    /// that commits, before it returns the first error. The database is rolled back before that
    /// second call; nothing this kept in `self` during the first is. The next sync reads whatever
    /// was not committed again.
    fn apply(
        &mut self,
        conn: &mut SqliteConnection,
        replica: &Replica,
        changes: &[Change],
    ) -> impl Future<Output = Result<Applied, Error>> + Send {
        async move { Ok(replica.apply(conn, changes).await?) }
    }

    /// Collects a step of about `rows` local writes, before an apply, in a transaction the client
    /// opened, as [`Apply::apply`] applies: it must neither commit nor roll it back, and what it
    /// writes is committed with the step. By default, `replica.collect_step(conn, rows)`. An
    /// implementation calls [`Replica::collect_step`] once and returns what it did.
    ///
    /// A step can write rows besides collecting them: a merge of entities its rows were found to
    /// share, or a row held back before that it can now write. It lists them in
    /// [`Collected::touched`], which is merged into [`SyncReport::applied`]; one apply of
    /// everything would have reported them itself. An application that works from what an apply
    /// touched does the same with these, here, in the step's transaction.
    ///
    /// Before each apply it is called while at least [`Pace::collect`] rows wait to be
    /// collected, until its steps have collected, in all, as many rows as waited when the first
    /// of them began, whichever rows those are, or one reports that no more are left
    /// ([`Collected::more`]); the apply collects what is left. It is not called when fewer wait.
    fn collect(
        &mut self,
        conn: &mut SqliteConnection,
        replica: &Replica,
        rows: usize,
    ) -> impl Future<Output = Result<Collected, Error>> + Send {
        async move { Ok(replica.collect_step(conn, rows).await?) }
    }

    /// Called once in a sync whose pull read to the head of the log, after its last apply and
    /// before the outbox is sent, even when nothing was received. It is not called when the pull
    /// stopped with more waiting ([`SyncReport::more`]), stopped at an envelope it is blocked at
    /// ([`SyncReport::blocked`]) or one a later version may have written ([`SyncReport::newer`]),
    /// or failed. By default it does nothing and returns `None`.
    ///
    /// It runs in a transaction of its own, begun once the transaction that stored the cursor at
    /// the end of the pull has committed, so nothing it writes is atomic with the cursor. What it
    /// returns is merged into [`SyncReport::applied`]. An apply it makes with no changes,
    /// `replica.apply(conn, &[])`, collects what it wrote to synced tables, and this sync sends
    /// that.
    ///
    /// When it fails, its transaction is rolled back and the sync returns the error without
    /// sending the outbox; what the pull applied, and the cursor, stay. Since a failure or a crash
    /// can come between the pull's commit and this one, the next sync that reads to the head
    /// calls it again: it should act on the database as it stands, not on what one pull touched.
    fn caught_up(
        &mut self,
        conn: &mut SqliteConnection,
        replica: &Replica,
    ) -> impl Future<Output = Result<Option<Applied>, Error>> + Send {
        let _ = (conn, replica);
        async { Ok(None) }
    }

    /// Given the envelopes skipped since the last apply, at most the first 100, in the transaction
    /// that moves the cursor past them, which it must neither commit nor roll back: nothing reads
    /// them again, so an application that keeps its own record of what is missing writes it here,
    /// committed with the cursor or not at all. Called only where there are some, after
    /// [`Apply::apply`] where that runs in the same transaction, and again with the same ones where
    /// the transaction fails and is tried once more. When it fails, the sync does, as with
    /// [`Apply::apply`]. By default it does nothing.
    ///
    /// Whatever it does, [`SyncReport::refused`] lists them too.
    fn refused(
        &mut self,
        conn: &mut SqliteConnection,
        refused: &[Refused],
    ) -> impl Future<Output = Result<(), Error>> + Send {
        let _ = (conn, refused);
        async { Ok(()) }
    }

    /// Called between two of the sync's write transactions: after one has committed and before
    /// the next begins, with no transaction open, so that another writer can take its turn. An
    /// application whose own writes wait on a gate of its own can let them through here, or it
    /// can yield or sleep. By default it does nothing.
    ///
    /// It is called once in each gap: before every step of collecting and every apply but the
    /// sync's first transaction, before `caught_up`, and before each record and acknowledgment of
    /// an envelope sent, whenever a transaction of this sync committed before it; and after the
    /// client's own pause, when [`Pace`] calls for one. It is never called inside a transaction,
    /// before the sync's first write, after its last, or once anything in the sync has failed.
    ///
    /// It may use the connection for statements and transactions of its own, provided it ends
    /// every transaction it begins; what it writes to a synced table is a local edit, collected by
    /// the next apply. If it returns with a transaction open on the connection, the sync writes
    /// nothing more and fails with [`Error::ConnectionUnsound`].
    ///
    /// An application that sends its own writes through a gate, such as a fair async mutex, can
    /// hold the gate for the whole sync and, here, release it and take it again: the writers
    /// queued on it go first and find the database free. The client's pause comes before this
    /// call, with the gate still held, so those writers wait out the pause too; when every writer
    /// goes through the gate, `pause` can be zero. A connection of the application must not wait
    /// on the gate inside a write transaction of its own: it then holds SQLite's lock while the
    /// sync waits for it, and the sync's next write fails when its busy timeout runs out.
    ///
    /// When it fails, the sync stops: as after any failure in a pull, it applies what it holds
    /// once more, without calling this again, and returns the error; nothing is sent. When the
    /// sync is dropped while this runs, no transaction of the client's is open, and the next
    /// sync reads again whatever was not committed.
    fn between(
        &mut self,
        conn: &mut SqliteConnection,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        let _ = conn;
        async { Ok(()) }
    }

    /// How this sync paces its transactions. By default, [`Pace::default`].
    fn pace(&self) -> Pace {
        Pace::default()
    }

    /// Whether [`sync_with`] keeps the conflicts each apply and [`Apply::caught_up`] report until
    /// a sync returns them, as [`sync`] does. By default `false`.
    ///
    /// When `true`, the conflicts each apply reports are written in that apply's transaction, and
    /// those `caught_up` reports in its. A sync that fails after its pull, as when its send fails
    /// or its answer is lost, then reports nothing, and the next sync that returns `Ok` reports
    /// every conflict kept, earlier ones first, and then forgets exactly those. Should forgetting
    /// them fail, or another sync on this database return them at the same time, they are
    /// reported twice. An application that shows conflicts from [`SyncReport::applied`] alone
    /// opts in, so that a failed sync loses none.
    ///
    /// When `false`, this sync keeps none of its own: its report lists those kept before, then
    /// its own, and a conflict it found is not reported again should it fail. The application
    /// has each apply's conflicts in [`Apply::apply`], in the transaction that applies them, and
    /// keeps them itself.
    ///
    /// It is read once, as the sync begins.
    fn keeps_conflicts(&self) -> bool {
        false
    }
}

impl Apply for () {}

/// [`sync`], with the application's own [`Apply`] in place of [`Replica::apply`] alone. Nothing
/// else changes: the order of pull and append, the cursor, the conflict bases, and the connection
/// it needs, with no transaction open, are as `sync` keeps them, but for conflicts, unless
/// [`Apply::keeps_conflicts`] says to keep them as `sync` does. By default it keeps none of its
/// own in the database, since [`Apply::apply`] is given each apply's in the transaction that
/// applies them, so a conflict a failed `sync_with` found is not reported by a later sync. Its
/// report still lists this sync's conflicts after those an earlier sync kept, which it then
/// forgets.
///
/// What the client guarantees about atomicity with its cursor: what [`Apply::apply`] writes is
/// committed in one transaction with the changes it applied and the cursor past them, and with the
/// client's other writes there; what [`Apply::caught_up`] and [`Apply::between`] write is committed
/// on its own.
///
/// An [`Error::Transport`] that [`is_unsent`](crate::TransportError::is_unsent) says only that the
/// request that failed never left this device: an earlier request of the same call may have reached
/// the server and been acted on. Treat it as any other transport failure.
pub async fn sync_with<T: Transport, A: Apply>(
    conn: &mut SqliteConnection,
    replica: &Replica,
    transport: &T,
    credentials: &Credentials,
    now: impl Fn() -> u64 + Sync,
    apply: &mut A,
) -> Result<SyncReport, Error> {
    let (mut resets, mut least) = (0, 0);
    let result = run(
        conn,
        replica,
        transport,
        credentials,
        now,
        apply,
        true,
        &mut resets,
        &mut least,
    )
    .await;
    let result = store_fault(conn, credentials.library_id(), resets, least, result).await;
    finish(conn, result).await
}

/// Stores a fault the sync found, unless one is stored already, and returns the stored one. A
/// connection left unsound is left for [`finish`] to report, and the fault is found again by the
/// next sync, which reads the log from where this one began.
async fn store_fault(
    conn: &mut SqliteConnection,
    library: fongo_sync_protocol::LibraryId,
    resets: i64,
    least: u64,
    result: Result<SyncReport, Error>,
) -> Result<SyncReport, Error> {
    let Err(Error::LogFault(found)) = result else {
        return result;
    };
    if check_connection(conn).await.is_err() {
        return Err(Error::LogFault(found));
    }
    if let Some(stored) = state::read_fault(conn, library).await? {
        return Err(Error::LogFault(stored));
    }
    Err(Error::LogFault(
        state::record_fault(conn, library, resets, least, found).await?,
    ))
}

/// Returns a sync's result, unless it is an error that left the connection unsound: a step that
/// left a savepoint of its own behind, or ended the transaction inside one. Then the connection
/// cannot be trusted, and the error says so, carrying the original as its source.
async fn finish(
    conn: &mut SqliteConnection,
    result: Result<SyncReport, Error>,
) -> Result<SyncReport, Error> {
    match result {
        Err(error)
            if !matches!(error, Error::ConnectionUnsound { .. })
                && check_connection(conn).await.is_err() =>
        {
            Err(Error::ConnectionUnsound {
                source: Some(Box::new(error)),
            })
        }
        result => result,
    }
}

/// One sync; `settles` says whether to call [`Apply::caught_up`], which `()` leaves empty. Sets
/// `resets` to the one it loaded, or stored since, and `least` to where the stored cursor was when
/// it last read or moved it.
#[allow(clippy::too_many_arguments)]
async fn run<T: Transport, A: Apply>(
    conn: &mut SqliteConnection,
    replica: &Replica,
    transport: &T,
    credentials: &Credentials,
    now: impl Fn() -> u64 + Sync,
    apply: &mut A,
    settles: bool,
    resets: &mut i64,
    least: &mut u64,
) -> Result<SyncReport, Error> {
    check_connection(conn).await?;
    if !fongo_sync_sqlite::installed(conn).await? {
        return Err(fongo_sync_sqlite::Error::NotInstalled.into());
    }
    if replica.suspended(conn).await? {
        return Err(fongo_sync_sqlite::Error::Suspended.into());
    }
    state::check(conn).await?;
    let rpc = Rpc {
        transport,
        now: &now,
    };
    let library = credentials.library_id();
    let me = credentials.device_id();
    let pace = apply.pace();
    let mut held = pace.held;
    if !pace.pause.is_zero() && !held.is_zero() && held >= pace.hold {
        pause(pace.pause).await;
        held = Duration::ZERO;
    }
    let saved = state::load(conn, library).await?;
    *resets = saved.resets;
    if let Some(fault) = saved.fault {
        return Err(Error::LogFault(fault));
    }
    let (caps, clock_offset) = rpc.capabilities_and_offset().await?;
    let started = now();
    let cursor = saved.cursor;
    *least = saved.reach.unwrap_or(cursor);
    let mut limit = caps.max_page_batches.unwrap_or(DEFAULT_PAGE).max(1);
    let mut keys = Keys::new(credentials);
    let mut report = SyncReport::default();
    report.files.offered = caps.blobs;
    report.clock_offset = clock_offset;

    let mut own: HashMap<Digest32, Vec<u64>> = HashMap::new();
    for &(seq, digest) in &saved.appended {
        if let Some(digest) = digest {
            own.entry(digest).or_default().push(seq);
        }
    }
    let (chain_seq, chain) = saved.chain;
    let mut pull = Pull {
        read: cursor,
        anchor: saved.anchor,
        read_have: caps.read_have,
        chain: (chain_seq == cursor).then_some(chain),
        rehash: (chain_seq < cursor).then_some(saved.chain),
        recorded: saved.appended.iter().copied().collect(),
        held: Vec::new(),
        ours: 0,
        applied: false,
        appended: saved.appended.iter().map(|&(seq, _)| seq).collect(),
        own,
        moved: Vec::new(),
        unrecorded: Vec::new(),
        sending: saved.sending,
        landed: None,
        stopped_at: saved.stopped,
        reach: saved.reach,
        stopped: None,
        passing: saved.passing,
        refused: Vec::new(),
        refused_total: 0,
        given_up: None,
    };
    let keeps_conflicts = !settles || apply.keeps_conflicts();
    let mut steps = Steps {
        replica,
        library,
        resets,
        least,
        pace,
        apply,
        committed: false,
        turned: false,
        named_files: false,
        unclaimed: saved.unclaimed,
        refused_claims: HashSet::new(),
        absent_claims: HashSet::new(),
        listed: None,
        failed: false,
        held,
        conflicts: Vec::new(),
        keeps_conflicts,
        kept_batches: conflicts::Batches::new(),
        now: started,
    };
    // Every collect on this database, this sync's and the application's, holds back whole a row
    // with a change no envelope the server takes can carry; a limit below any envelope fails as
    // `MaxBatchTooSmall` when sealing instead. Only when the limit changed, and not counted as
    // one of the sync's turns at writing.
    if caps
        .max_batch_bytes
        .is_none_or(|max| max >= envelope_len(SMALLEST_BATCH) as u64)
        && replica.recorded_max_envelope(conn).await? != caps.max_batch_bytes
    {
        let (mut tx, _) = steps.begin(conn).await?;
        if let Err(error) = replica
            .record_max_envelope(&mut tx, caps.max_batch_bytes)
            .await
        {
            return Err(abandon(tx, error.into()).await);
        }
        tx.commit().await?;
    }
    // An envelope recorded by an earlier layout carries no record of its claims, and may be
    // found landed, plainly, without being sent again: its ids are kept to claim first.
    if let Some(sending) = pull.sending.as_mut().filter(|s| s.claims.is_none()) {
        let claims = files::envelope_claims(credentials, &sending.envelope)?;
        let (mut tx, began) = steps.begin(conn).await?;
        let written = async {
            files::add_unclaimed(&mut tx, library, &claims).await?;
            state::record_claims(&mut tx, library, &sending.envelope, &claims).await
        }
        .await;
        if let Err(error) = written {
            return Err(abandon(tx, error).await);
        }
        tx.commit().await?;
        steps.committed(began);
        steps.unclaimed |= !claims.is_empty();
        sending.claims = Some(claims);
    }
    let pulled = read_pages(
        &rpc,
        conn,
        &mut steps,
        &mut keys,
        &mut limit,
        &mut pull,
        &mut report,
    )
    .await;
    steps.failed |= pulled.is_err();
    let collect = !pull.applied;
    let ended = |result: &Result<(), Error>| {
        matches!(
            result,
            Err(Error::ConnectionUnsound { .. }
                | Error::LogFault(_)
                | Error::ResolvedMeanwhile
                | Error::MovedMeanwhile)
        )
    };
    let committed = if ended(&pulled) {
        Ok(())
    } else {
        pull.commit(conn, &mut steps, library, &mut report, collect)
            .await
    };
    steps.failed |= committed.is_err();
    // Before anything else can fail, since the server may delete these files however long this
    // device then fails to send, or to read on.
    let claimed = if caps.blobs && steps.unclaimed && !ended(&pulled) && !ended(&committed) {
        files::claim_early(
            &rpc,
            conn,
            &mut steps,
            credentials,
            &caps,
            &mut report.files,
        )
        .await
    } else {
        Ok(())
    };
    let unreadable = matches!(
        pulled,
        Err(Error::Server {
            code: ErrorCode::Internal,
            ..
        })
    );
    if unreadable && committed.is_ok() && claimed.is_ok() {
        let files = &mut report.files;
        let sent =
            send_unanswered(&rpc, conn, &mut steps, credentials, &caps, &mut pull, files).await;
        // Otherwise the read's error says why the sync failed, whether or not this went through.
        if let Err(error @ (Error::LogFault(_) | Error::ConnectionUnsound { .. })) = sent {
            return Err(error);
        }
    }
    pulled.and(committed).and(claimed)?;
    // Until the log is hashed to the cursor, what the device read is not known whole, so it
    // neither settles nor sends.
    let hashing = pull.chain.is_none();
    report.more |= hashing;
    report.head = pull
        .read
        .max(report.blocked.map_or(0, |b| b.seq))
        .max(pull.stopped.map_or(0, |(seq, _)| seq));
    let read_all = report.blocked.is_none() && pull.stopped.is_none() && !report.more;

    if settles && read_all {
        let (mut tx, began) = steps.begin(conn).await?;
        let mut batch = None;
        let settled = async {
            begin_watch(&mut tx).await?;
            let settled = steps.apply.caught_up(&mut tx, replica).await?;
            end_watch(&mut tx).await?;
            if let Some(settled) = &settled {
                files::take(&mut tx, library, &settled.files, started).await?;
                if steps.keeps_conflicts {
                    let (found, sets) = (&settled.conflicts, &settled.set_conflicts);
                    let registry = replica.registry();
                    batch = conflicts::keep(&mut tx, library, found, sets, registry).await?;
                }
            }
            Ok(settled)
        }
        .await;
        let settled = match settled {
            Ok(settled) => settled,
            Err(error) => return Err(abandon(tx, error).await),
        };
        tx.commit().await?;
        steps.committed(began);
        if let Some(settled) = settled {
            steps.record_apply(&mut report.applied, batch, settled);
        }
    }

    if let Some(sending) = pull.sending.take().filter(|_| !hashing) {
        let ours = Envelope::decode(&sending.envelope)
            .is_ok_and(|envelope| envelope.library == library && envelope.device == me);
        if ours && !state::still_sending(conn, library, &sending.envelope).await? {
            // Another sync acknowledged it, or found it refused, since this one began.
        } else if ours {
            let changes = changes_of(credentials, &sending);
            let found = if read_all {
                None
            } else {
                let after = pull.read.max(sending.after.unwrap_or(0));
                find(&rpc, credentials, limit, after, &sending.envelope).await?
            };
            let appended = match found {
                Some(seq) => Ok(seq),
                None => {
                    steps.check(conn).await?;
                    deliver(
                        &rpc,
                        conn,
                        &mut steps,
                        credentials,
                        &caps,
                        &sending,
                        false,
                        &mut report.files,
                    )
                    .await
                }
            };
            match appended {
                Ok(seq) => {
                    let sent = (&sending, &changes[..]);
                    confirm(&rpc, credentials, conn, &mut steps, sent, seq).await?;
                    report.sent += changes.len();
                    report.head = report.head.max(seq);
                }
                Err(Error::Server { code, .. })
                    if refuses_the_envelope(code)
                        || (caps.blobs && code == ErrorCode::MalformedRequest) =>
                {
                    // Its changes are still in the outbox, and are sealed again under the
                    // server's limits, ids per request included.
                    clear_sending(conn, &mut steps, library, &sending.envelope).await?;
                }
                Err(error) => return Err(error),
            }
        } else {
            clear_sending(conn, &mut steps, library, &sending.envelope).await?;
        }
    }

    let max = caps.max_batch_bytes;
    let seal_at_most = steps.pace.seal.max(1);
    let sealing = Sealing {
        replica,
        credentials,
        library,
        max,
        seal_at_most,
        blobs: caps.blobs,
        now: started,
        max_ids: caps
            .max_query_ids
            .filter(|_| caps.blobs)
            .map(|n| usize::try_from(n).unwrap_or(usize::MAX)),
    };
    loop {
        if hashing || replica.outbox(conn, 1).await?.changes.is_empty() {
            break;
        }
        let (mut tx, began) = steps.begin(conn).await?;
        let claimed = sealing.claim(&mut tx, report.head).await;
        let claimed = match claimed {
            Ok(claimed) => claimed,
            Err(error) => return Err(abandon(tx, error).await),
        };
        tx.commit().await?;
        steps.committed(began);
        let (sending, changes) = match claimed {
            Claim::Sealed(sending, changes) => {
                // Without files on the server its ids were kept to claim as it was sealed.
                steps.unclaimed |= !caps.blobs;
                (sending, changes)
            }
            Claim::Empty => break,
            Claim::GaveWay => continue,
            Claim::Elsewhere => {
                report.sending_elsewhere = true;
                break;
            }
        };
        steps.check(conn).await?;
        let seq = deliver(
            &rpc,
            conn,
            &mut steps,
            credentials,
            &caps,
            &sending,
            !caps.blobs,
            &mut report.files,
        )
        .await?;
        let sent = (&sending, &changes[..]);
        confirm(&rpc, credentials, conn, &mut steps, sent, seq).await?;
        report.sent += changes.len();
        report.head = report.head.max(seq);
    }
    if !hashing {
        let files = files::settle_and_retire(
            &rpc,
            conn,
            &mut steps,
            credentials,
            &caps,
            cursor,
            now(),
            &mut report.files,
        )
        .await;
        // The rows went through: a failure here waits for the next sync, unless it left the
        // connection unsound.
        if let Err(error) = files {
            if matches!(error, Error::ConnectionUnsound { .. })
                || check_connection(conn).await.is_err()
            {
                return Err(error);
            }
            report.files.failed = Some(error.to_string());
        }
    }
    // Only now, so that a server that keeps this device from reading on does not keep what was
    // written here from the others. What the applies found stays kept for the next sync to report.
    if pull.unlike() {
        return Err(Error::MalformedResponse(
            "an envelope came with other bytes each time it was read",
        ));
    }
    // An identity merge can change the gid between applies. Resolve the
    // final groups first, then merge in apply order so a whole set replaces
    // only earlier field reports, never later partial writes.
    let (kept, through) =
        conflicts::pending(conn, library, std::mem::take(&mut steps.kept_batches)).await?;
    for (mut fields, mut sets) in kept
        .into_values()
        .chain(std::mem::take(&mut steps.conflicts))
    {
        for (collection, gid, key) in fields
            .iter_mut()
            .map(|c| (&c.collection, &mut c.gid, &mut c.key))
            .chain(
                sets.iter_mut()
                    .map(|c| (&c.collection, &mut c.gid, &mut c.key)),
            )
        {
            if let Ok(group) = replica.group_of(conn, collection, *gid).await {
                (*gid, *key) = group;
            }
        }
        merge_reports(&mut report.applied, fields, sets);
    }
    let mut refused_through = None;
    if saved.refused || report.refused_total > 0 {
        let (mut kept, total, last) = refused::pending(conn, library).await?;
        refused_through = last;
        // Another sync may have returned and forgotten this one's meanwhile.
        for own in std::mem::take(&mut report.refused) {
            if kept.len() < REFUSALS_LISTED && !kept.contains(&own) {
                kept.push(own);
            }
        }
        report.refused_total = report.refused_total.max(total).max(kept.len());
        report.refused = kept;
    }
    if through.is_some() || refused_through.is_some() {
        // Should this fail, they stay kept, and the next sync reports them again.
        let (mut tx, began) = match steps.begin(conn).await {
            Ok(begun) => begun,
            Err(Error::ConnectionUnsound { source }) => {
                return Err(Error::ConnectionUnsound { source });
            }
            Err(_) => {
                report.held = steps.held;
                return Ok(report);
            }
        };
        let forgotten = async {
            if let Some(through) = through {
                conflicts::forget(&mut tx, library, through).await?;
            }
            if let Some(through) = refused_through {
                refused::forget(&mut tx, library, through).await?;
            }
            Ok(())
        }
        .await;
        let forgotten = match forgotten {
            Ok(()) => tx.commit().await.map_err(Error::from),
            Err(error) => Err(abandon(tx, error).await),
        };
        match forgotten {
            Ok(()) => steps.committed(began),
            Err(error) => {
                if matches!(error, Error::ConnectionUnsound { .. })
                    || check_connection(conn).await.is_err()
                {
                    return Err(error);
                }
            }
        }
    }
    report.held = steps.held;
    Ok(report)
}

/// Forgets `envelope` as being sent, in a write of its own, which like every write of a sync is
/// made only while no fault is stored and none was resolved since the sync began.
async fn clear_sending<A: Apply>(
    conn: &mut SqliteConnection,
    steps: &mut Steps<'_, A>,
    library: fongo_sync_protocol::LibraryId,
    envelope: &[u8],
) -> Result<(), Error> {
    let (mut tx, began) = steps.begin(conn).await?;
    if let Err(error) = files::sending_refused(&mut tx, library, envelope).await {
        return Err(abandon(tx, error).await);
    }
    tx.commit().await?;
    steps.committed(began);
    Ok(())
}

/// What [`Sealing::claim`] found.
enum Claim {
    /// The envelope sealed and recorded, and the changes it holds.
    Sealed(Sending, Vec<Change>),
    /// Nothing waited to be sent.
    Empty,
    /// Another envelope was recorded as being sent.
    Elsewhere,
    /// The front of the outbox, too large to send, was taken out of it, as nothing shows it.
    GaveWay,
}

/// What the outbox is sealed with.
struct Sealing<'a> {
    replica: &'a Replica,
    credentials: &'a Credentials,
    library: fongo_sync_protocol::LibraryId,
    max: Option<u64>,
    seal_at_most: u32,
    /// The server offers files: an envelope is to be appended with its claims.
    blobs: bool,
    /// The unix time in seconds when the sync began.
    now: u64,
    /// Most ids one claiming append may name.
    max_ids: Option<usize>,
}

impl Sealing<'_> {
    /// Seals the front of the outbox and records it as being sent, inside a transaction that
    /// holds the write lock, so that no other sync seals the same changes. Seals nothing when an
    /// envelope is already recorded as being sent, by another sync that will acknowledge it or
    /// left for the next sync to find. `head` is the head of the log as the sync knows it.
    async fn claim(&self, conn: &mut SqliteConnection, head: u64) -> Result<Claim, Error> {
        if state::sending(conn, self.library).await? {
            return Ok(Claim::Elsewhere);
        }
        let mut full = self.replica.outbox(conn, self.seal_at_most).await?;
        if full.finishing() > 0 {
            let more = u32::try_from(full.finishing()).unwrap_or(u32::MAX);
            let limit = self.seal_at_most.saturating_add(more);
            full = self.replica.outbox(conn, limit).await?;
        }
        let Some(first) = full.changes.first() else {
            return Ok(Claim::Empty);
        };
        let max = self.max;
        let mut n = fitting(&full.changes, max);
        if let Some(max_ids) = self.max_ids {
            let cut = files::claim_cut(self.credentials, &full.changes, &full.files, max_ids);
            n = n.min(cut);
        }
        let n = shrink(&full, n, |n| {
            let batch = encode_batch(&full.changes[..n]).len();
            max.is_none_or(|max| envelope_len(batch) as u64 <= max)
        });
        if n == 0 {
            let max = max.unwrap_or(u64::MAX);
            let internal = first.field == DELETED || first.field == ALIAS;
            if internal || max < envelope_len(SMALLEST_BATCH) as u64 {
                return Err(Error::MaxBatchTooSmall { max });
            }
            if self.replica.give_way(conn).await? {
                return Ok(Claim::GaveWay);
            }
            let key = self
                .replica
                .key_for_gid(conn, &first.collection, first.gid)
                .await?;
            return Err(Error::ChangeTooLarge {
                collection: first.collection.clone(),
                field: first.field.clone(),
                gid: first.gid,
                key,
                bytes: envelope_len(encode_batch(std::slice::from_ref(first)).len()),
                max,
            });
        }
        let outbox = if n < full.changes.len() {
            self.replica.outbox(conn, n as u32).await?
        } else {
            full.clone()
        };
        let nonce = random_nonce().map_err(|_| Error::Randomness)?;
        let envelope = seal(
            &outbox.changes,
            self.credentials.library(),
            self.credentials.epoch(),
            self.credentials.device(),
            nonce,
        );
        let claims = files::ids_of(self.credentials, &outbox.files);
        if !self.blobs {
            files::add_unclaimed(conn, self.library, &claims).await?;
        }
        let sending = Sending {
            through: outbox.through,
            envelope,
            after: Some(head),
            claims: Some(claims),
        };
        state::record_sending(conn, self.library, &sending).await?;
        files::seal_unsent(conn, self.library, &outbox.changes, self.now).await?;
        // Every file the envelope may name, held here or not: the upload sorts them out.
        queue::add(
            conn,
            Queue::Uploads,
            self.library,
            &outbox.files,
            self.now,
            false,
        )
        .await?;
        Ok(Claim::Sealed(sending, outbox.changes))
    }
}

/// The replica received changes are applied to, how, and the turns the sync takes at writing.
pub(crate) struct Steps<'a, A> {
    pub(crate) replica: &'a Replica,
    pub(crate) library: fongo_sync_protocol::LibraryId,
    /// Which record of the library this sync loaded, as [`State::resets`](state::State::resets)
    /// tells it, or made of it by giving up an envelope ([`Pull::given_up`]).
    pub(crate) resets: &'a mut i64,
    /// Where the stored cursor was when this sync last read or moved it. It never goes back in one
    /// record of the library.
    least: &'a mut u64,
    apply: &'a mut A,
    pace: Pace,
    /// A transaction of this sync committed since the last turn was given.
    committed: bool,
    /// A turn was given, in which the application may have written, since this was last cleared.
    pub(crate) turned: bool,
    /// An envelope this sync read names a file, which the state may have given up since:
    /// recorded in the transaction that moves the cursor past it.
    named_files: bool,
    /// Files were kept to claim ([`files::claim_early`]) when the sync began, or since.
    pub(crate) unclaimed: bool,
    /// Those of them the server has refused to claim in this sync.
    pub(crate) refused_claims: HashSet<BlobId>,
    /// Those of them refused for want of room that the server does not hold complete either.
    pub(crate) absent_claims: HashSet<BlobId>,
    /// The devices of the library, as the server listed them to this one during this sync, until
    /// the next commit of the pull keeps them.
    listed: Option<(DeviceId, Vec<VerifyingKey>)>,
    /// Something in this sync failed: no turn is given after that.
    failed: bool,
    /// How long this sync held the write lock since it last paused.
    held: Duration,
    /// Applies without a persisted batch, in apply order.
    conflicts: Vec<conflicts::Batch>,
    /// Each apply's conflicts are kept in its transaction until a sync returns them: [`sync`]
    /// keeps them, and [`sync_with`] does when [`Apply::keeps_conflicts`] says so.
    keeps_conflicts: bool,
    /// This sync reports its own batches from memory, with sets intact.
    kept_batches: conflicts::Batches,
    /// The unix time in seconds when the sync began.
    now: u64,
}

impl<A: Apply> Steps<'_, A> {
    fn record_apply(&mut self, into: &mut Applied, batch: Option<i64>, mut applied: Applied) {
        if !applied.conflicts.is_empty() || !applied.set_conflicts.is_empty() {
            let reports = (
                std::mem::take(&mut applied.conflicts),
                std::mem::take(&mut applied.set_conflicts),
            );
            if let Some(id) = batch {
                self.kept_batches.insert(id, reports);
            } else {
                self.conflicts.push(reports);
            }
        }
        merge_applied(into, applied);
    }

    /// Before a write: once a transaction of this sync has committed, pauses when the pace calls
    /// for it, and then calls [`Apply::between`].
    async fn turn(&mut self, conn: &mut SqliteConnection) -> Result<(), Error> {
        if !std::mem::take(&mut self.committed) || self.failed {
            return Ok(());
        }
        if !self.pace.pause.is_zero() && self.held >= self.pace.hold {
            pause(self.pace.pause).await;
            self.held = Duration::ZERO;
        }
        self.turned = true;
        let between = async {
            self.apply.between(conn).await?;
            check_connection(conn).await
        };
        let result = between.await;
        self.failed = result.is_err();
        result
    }

    /// Takes a turn and begins a transaction that takes the write lock first ([`writing`]).
    ///
    /// Fails, writing nothing, as [`Steps::check`] does.
    pub(crate) async fn begin<'c>(
        &mut self,
        conn: &'c mut SqliteConnection,
    ) -> Result<(Transaction<'c, Sqlite>, Instant), Error> {
        self.turn(conn).await?;
        let began = Instant::now();
        let mut tx = writing(conn).await?;
        if let Err(error) = self.check(&mut tx).await {
            return Err(abandon(tx, error).await);
        }
        Ok((tx, began))
    }

    /// Fails once a fault is stored, or one was resolved, or the database rebuilt or an older copy
    /// put in its place, since this sync began.
    async fn check(&mut self, conn: &mut SqliteConnection) -> Result<(), Error> {
        *self.least = state::check_turn(conn, self.library, *self.resets, *self.least).await?;
        Ok(())
    }

    /// A write that began at `began` has committed.
    pub(crate) fn committed(&mut self, began: Instant) {
        self.committed = true;
        self.held = self.held.saturating_add(began.elapsed());
    }

    /// Collects local writes in steps of [`Pace::collect`] rows, each a transaction of its own,
    /// while at least that many wait, so the apply that follows collects fewer; but no more rows
    /// than waited when the first step began, so that writes made meanwhile cannot keep the sync
    /// from its apply.
    async fn collect(
        &mut self,
        conn: &mut SqliteConnection,
        report: &mut SyncReport,
    ) -> Result<(), Error> {
        let rows = self.pace.collect.max(1);
        let replica = self.replica;
        let mut left = replica.uncollected_rows(conn, usize::MAX).await?;
        while left >= rows && replica.uncollected_rows(conn, rows).await? >= rows {
            let (mut tx, began) = self.begin(conn).await?;
            let collected = async {
                begin_watch(&mut tx).await?;
                let collected = self.apply.collect(&mut tx, replica, rows).await?;
                end_watch(&mut tx).await?;
                files::take(&mut tx, self.library, &collected.files, self.now).await?;
                Ok(collected)
            }
            .await;
            let collected = match collected {
                Ok(collected) => collected,
                Err(error) => return Err(abandon(tx, error).await),
            };
            tx.commit().await?;
            self.committed(began);
            left = left.saturating_sub(collected.rows.max(1));
            if !collected.touched.is_empty()
                || collected.files != Default::default()
                || !collected.too_large.is_empty()
                || !collected.unsendable.is_empty()
            {
                let mut applied = Applied::default();
                applied.touched = collected.touched;
                applied.files = collected.files;
                applied.waiting = report.applied.waiting;
                applied.held = report.applied.held.clone();
                applied.too_large = report.applied.too_large.clone();
                for too in collected.too_large {
                    if !applied
                        .too_large
                        .iter()
                        .any(|t| t.collection == too.collection && t.key == too.key)
                    {
                        applied.too_large.push(too);
                    }
                }
                applied.unsendable = report.applied.unsendable.clone();
                for row in collected.unsendable {
                    if !applied
                        .unsendable
                        .iter()
                        .any(|u| u.collection == row.collection && u.key_bytes == row.key_bytes)
                    {
                        applied.unsendable.push(row);
                    }
                }
                merge_applied(&mut report.applied, applied);
            }
            if !collected.more {
                break;
            }
        }
        Ok(())
    }
}

/// Marks the client's transaction before the application's step, with a savepoint and a row
/// written inside it, so [`end_watch`] can tell whether the step ended the transaction or rolled
/// back to the savepoint.
async fn begin_watch(conn: &mut SqliteConnection) -> Result<(), Error> {
    for sql in [
        "SAVEPOINT fongo_client_watch",
        "CREATE TEMP TABLE IF NOT EXISTS fongo_client_watch (mark INTEGER NOT NULL)",
        "INSERT INTO temp.fongo_client_watch VALUES (1)",
    ] {
        sqlx::query(sql).execute(&mut *conn).await?;
    }
    Ok(())
}

/// Fails when the row [`begin_watch`] wrote is gone, or its savepoint: the transaction ended, or
/// was rolled back to the savepoint.
async fn end_watch(conn: &mut SqliteConnection) -> Result<(), Error> {
    let marks: Result<i64, _> = sqlx::query_scalar("SELECT count(*) FROM temp.fongo_client_watch")
        .fetch_one(&mut *conn)
        .await;
    if marks.ok() != Some(1) {
        return Err(Error::TransactionEnded);
    }
    for sql in [
        "DELETE FROM temp.fongo_client_watch",
        "RELEASE fongo_client_watch",
    ] {
        sqlx::query(sql)
            .execute(&mut *conn)
            .await
            .map_err(|_| Error::TransactionEnded)?;
    }
    Ok(())
}

/// Returns `error` once `tx`, which failed, is dropped with a transaction for its rollback to end.
/// A statement may have ended SQLite's transaction. Before 0.9.1, sqlx went on counting it open
/// after a rollback that found none, so that every later one on the connection was a savepoint that
/// never reached the file; 0.9.1 sets its count right, and this keeps that from resting on sqlx
/// alone. `BEGIN` opens one when SQLite has none, and fails, changing nothing, when it has.
pub(crate) async fn abandon(mut tx: Transaction<'_, Sqlite>, error: Error) -> Error {
    let _ = sqlx::query("BEGIN").execute(&mut *tx).await;
    drop(tx);
    error
}

/// Whether SQLite has a transaction open on `conn`: SQLite refuses a change of safety level inside
/// one. The statement is prepared afresh each time, and any failure counts as inside. Being a
/// statement, it runs after any rollback a dropped transaction queued.
pub(crate) async fn in_transaction(conn: &mut SqliteConnection) -> bool {
    sqlx::query("PRAGMA temp.synchronous = OFF")
        .persistent(false)
        .execute(&mut *conn)
        .await
        .is_err()
}

/// Whether `conn` can carry a sync: SQLite has no transaction open on it and sqlx counts none.
/// Fails with [`Error::ConnectionUnsound`] otherwise. [`sync`] and [`sync_with`] call it first,
/// and again before returning an error. It writes nothing to the database; its probe asks for the
/// temporary schema's `synchronous` to be OFF, which is already so unless the application changed
/// it.
pub async fn check_connection(conn: &mut SqliteConnection) -> Result<(), Error> {
    // The probe first: sqlx's count is right only once a rollback it queued has run.
    if in_transaction(conn).await || conn.is_in_transaction() {
        return Err(Error::ConnectionUnsound { source: None });
    }
    Ok(())
}

/// Where reading the log stands: envelopes through `read` are dealt with, and `held` has the
/// changes among them not yet applied. `appended` lists where this database's own appends landed
/// past `read`.
struct Pull {
    read: u64,
    /// The digest of the envelope at `read`, when known.
    anchor: Option<Digest32>,
    /// Whether the server compares the envelope at `read` with `anchor` itself.
    read_have: bool,
    /// The log's fingerprint through `read`, when known.
    chain: Option<Digest32>,
    /// A fingerprint stored short of `read`, and its position: the log is hashed on from there
    /// before the pull reads on.
    rehash: Option<(u64, Digest32)>,
    /// The digest each append the sync loaded was recorded with, by position.
    recorded: HashMap<u64, Option<Digest32>>,
    held: Vec<Change>,
    /// How many of `held` this database sent itself, which the report does not count as received.
    ours: usize,
    applied: bool,
    appended: BTreeSet<u64>,
    /// The appends past `read` by the digest of the envelope, where it was recorded.
    own: HashMap<Digest32, Vec<u64>>,
    /// Appends found at an earlier copy than the one recorded, and where, to record so.
    moved: Vec<(Digest32, u64)>,
    /// The files envelopes of this device's name that the database does not know of, as after it
    /// was rebuilt: kept to claim by the commit that moves the cursor past the envelope.
    unrecorded: Vec<Unrecorded>,
    /// The envelope recorded before an append whose answer never came, until the pull finds it.
    sending: Option<Sending>,
    /// The outbox position, bytes and changes of a recorded envelope, once found at `read`.
    landed: Option<(i64, Vec<u8>, Vec<Change>)>,
    /// Where a build that keeps no digest moved the cursor past where the pull begins: the log
    /// must reach it.
    reach: Option<u64>,
    /// Where the last sync's pull stopped at an envelope it neither applied nor refused, and the
    /// digest of that one or, where no two reads of it agreed, what [`state::unlike`] gives.
    stopped_at: Option<(u64, Digest32)>,
    /// Where this one did, likewise.
    stopped: Option<(u64, Digest32)>,
    /// An envelope the application chose to step past.
    passing: Option<(u64, Digest32)>,
    /// The first envelopes this sync refused or stepped past, at most [`REFUSALS_LISTED`], until
    /// the cursor is stored past them with the record that the device skipped them. Each is at or
    /// before `read`.
    refused: Vec<Refused>,
    /// How many `refused` stands for.
    refused_total: usize,
    /// The first envelope this sync gives up because no two reads of it agreed, until the cursor is
    /// stored past it.
    given_up: Option<u64>,
}

impl Pull {
    /// Whether the pull ended before an envelope no two reads of which agreed.
    fn unlike(&self) -> bool {
        self.stopped
            .is_some_and(|(_, digest)| state::unlike_syncs(&digest).is_some())
    }

    /// Applies what is held and stores the cursor at `read`, in one transaction. With `collect`
    /// it applies even when nothing is held, so local writes are collected. The bases of local
    /// edits sent in envelopes at or before `read` are then released.
    async fn commit<A: Apply>(
        &mut self,
        conn: &mut SqliteConnection,
        steps: &mut Steps<'_, A>,
        library: fongo_sync_protocol::LibraryId,
        report: &mut SyncReport,
        collect: bool,
    ) -> Result<(), Error> {
        let replica = steps.replica;
        if collect || !self.held.is_empty() {
            steps.collect(conn, report).await?;
        }
        let (mut tx, began) = steps.begin(conn).await?;
        // The marker an envelope given up leaves in the fingerprint is no other log. Where another
        // sync read past that envelope meanwhile, it had the bytes, and what it found stands. One
        // that has yet to store what it read finds the record another, and begins again after it.
        let gives_up = match self.given_up {
            Some(seq) => state::give_up(&mut tx, library, seq).await,
            None => Ok(true),
        };
        match gives_up {
            Ok(true) => {}
            Ok(false) => return Err(abandon(tx, Error::ResolvedMeanwhile).await),
            Err(error) => return Err(abandon(tx, error).await),
        }
        // Stored with its evidence, before anything is applied, so a crash cannot lose it.
        let diverged = state::diverges(&mut tx, library, self.read, self.anchor, self.chain).await;
        match diverged {
            Ok(None) => {}
            Ok(Some(fault)) => {
                let stored = {
                    let (resets, least) = (*steps.resets, *steps.least);
                    state::record_fault_in(&mut tx, library, resets, least, fault).await
                };
                return match stored {
                    Ok(stored) => {
                        tx.commit().await?;
                        steps.committed(began);
                        Err(stored.map_or(Error::ResolvedMeanwhile, Error::LogFault))
                    }
                    Err(error) => Err(abandon(tx, error).await),
                };
            }
            Err(error) => return Err(abandon(tx, error).await),
        }
        let mut batch = None;
        let written = async {
            let applied = if collect || !self.held.is_empty() {
                begin_watch(&mut tx).await?;
                let applied = steps.apply.apply(&mut tx, replica, &self.held).await?;
                end_watch(&mut tx).await?;
                Some(applied)
            } else {
                None
            };
            if let Some(first) = self.refused.first() {
                files::record_skipped(&mut tx, library, first.seq).await?;
                refused::keep(&mut tx, library, &self.refused, self.refused_total).await?;
                begin_watch(&mut tx).await?;
                steps.apply.refused(&mut tx, &self.refused).await?;
                end_watch(&mut tx).await?;
            }
            if let Some(applied) = &applied {
                files::take(&mut tx, library, &applied.files, steps.now).await?;
                if steps.keeps_conflicts {
                    let (found, sets) = (&applied.conflicts, &applied.set_conflicts);
                    let registry = replica.registry();
                    batch = conflicts::keep(&mut tx, library, found, sets, registry).await?;
                }
            }
            if steps.named_files {
                files::record_file(&mut tx, library).await?;
                let reported = applied.as_ref().map(|a| &a.files);
                files::keep_read(&mut tx, library, &self.held, reported, steps.now).await?;
            }
            files::keep_unrecorded(&mut tx, library, &self.unrecorded).await?;
            if let Some((device, keys)) = &steps.listed {
                state::keep_listed(&mut tx, library, *device, keys).await?;
            }
            state::advance(&mut tx, library, self.read, self.anchor, self.chain).await?;
            if let Some((through, envelope, changes)) = &self.landed {
                let digest = state::digest(envelope);
                let recorded = files::sending_landed(&mut tx, library, envelope, true).await?;
                if recorded {
                    files::unclaimed_landed(&mut tx, library).await?;
                    replica.acknowledge(&mut tx, *through, changes).await?;
                }
                // Neither recorded as being sent nor as landed, its outbox position is not of this
                // outbox: another sync found it refused, or an older copy took the database's place.
                if recorded || state::landed(&mut tx, library, digest).await? {
                    state::record_appended(&mut tx, library, self.read, *through, digest).await?;
                }
            }
            for &(digest, seq) in &self.moved {
                state::land_at(&mut tx, library, digest, seq).await?;
            }
            state::record_stop(&mut tx, library, self.stopped).await?;
            if self.passing.is_some_and(|(seq, _)| seq <= self.read) {
                state::clear_passing(&mut tx, library, self.read).await?;
            }
            if let Some(through) = state::read_past(&mut tx, library, self.read).await? {
                replica.release_bases(&mut tx, through).await?;
            }
            Ok(applied)
        }
        .await;
        let applied = match written {
            Ok(applied) => applied,
            Err(error) => return Err(abandon(tx, error).await),
        };
        tx.commit().await?;
        steps.committed(began);
        if self.given_up.take().is_some() {
            *steps.resets += 1;
        }
        *steps.least = self.read.max(*steps.least);
        steps.unclaimed |= !self.unrecorded.is_empty();
        steps.listed = None;
        self.landed = None;
        self.moved.clear();
        self.unrecorded.clear();
        if !self.refused.is_empty() {
            report.files.skipped = true;
            report.refused_total += std::mem::take(&mut self.refused_total);
            let room = REFUSALS_LISTED.saturating_sub(report.refused.len());
            report.refused.extend(self.refused.drain(..).take(room));
        }
        if self.passing.is_some_and(|(seq, _)| seq <= self.read) {
            self.passing = None;
        }
        if let Some(applied) = applied {
            self.applied = true;
            report.received += self.held.len() - self.ours;
            steps.record_apply(&mut report.applied, batch, applied);
        }
        self.held.clear();
        self.ours = 0;
        Ok(())
    }
}

/// Reads pages after `pull.read` until the log ends, an unlisted signer blocks, an envelope a later
/// version may have written stops it, or the page limit. An envelope it is to refuse is read again
/// first, and refused only once two reads gave the same bytes: another answer is read in its place.
/// Where [`READS_TO_REFUSE`] reads all differ the pull ends before it, as [`Pull::unlike`] then
/// says, or refuses it where it is the [`SYNCS_TO_REFUSE`]th sync to find so. That is at most two
/// reads of one envelope beside the pages, each only for one that did not open.
/// Stores the cursor after each page unless changes are held to be applied together. Lowers
/// `limit` as [`read_fitting`] does.
async fn read_pages<T: Transport, N: Fn() -> u64 + Sync, A: Apply>(
    rpc: &Rpc<'_, T, N>,
    conn: &mut SqliteConnection,
    steps: &mut Steps<'_, A>,
    keys: &mut Keys<'_>,
    limit: &mut u32,
    pull: &mut Pull,
    report: &mut SyncReport,
) -> Result<(), Error> {
    let library = keys.credentials.library_id();
    let me = keys.credentials.device_id();
    let mut pages = 0;
    // Without a digest of the envelope at the cursor, as before tables of an earlier layout are
    // hashed that far, the read still shows whether the log reaches the cursor.
    let mut probe = pull.read > 0;
    // A fingerprint short of the cursor, left by tables of a layout that kept none, is hashed on
    // first, with every page a sync reads. Until it reaches the cursor the pull reads nothing past
    // it, so the hash ends in the syncs the log's length then takes, however fast the log grows;
    // the envelope at the cursor is still read, to see that the log reaches it.
    if let Some((from, chain)) = pull.rehash.take() {
        let done = rehash(
            rpc,
            conn,
            steps,
            keys.credentials,
            limit,
            pull,
            from,
            chain,
            &mut pages,
        )
        .await?;
        if done {
            probe = false;
        } else {
            return check_cursor(rpc, keys.credentials, pull.read, pull.anchor).await;
        }
    }
    let mut first = true;
    let mut have = pull.anchor.filter(|_| probe && pull.read_have);
    while pages < MAX_PAGES {
        pages += 1;
        // Where the last sync stopped at an envelope, one is enough to see whether this one does.
        let stopped_next = std::mem::take(&mut first)
            && pull.stopped_at.is_some_and(|(seq, _)| seq == pull.read + 1);
        // The first page begins with the envelope at the cursor, to see that it is still there. A
        // server that compares it with its digest sends it only where it is another.
        let probing = std::mem::take(&mut probe);
        let have = have.take();
        let sent_again = probing && have.is_none();
        let mut least = if sent_again { 2 } else { 1 };
        let limit = if stopped_next {
            &mut least
        } else {
            &mut *limit
        };
        let after = if sent_again { pull.read - 1 } else { pull.read };
        let page = read_fitting(rpc, keys.credentials, after, have, limit).await?;
        // An answer to `have` alone proves nothing against the log: an instance that does not know
        // `have`, behind capabilities from one that does, passes over it and answers with what
        // follows the cursor, or with an empty page. Unless the page says that the envelope matched
        // or brings it, the pull begins again as with a server that compares nothing.
        if have.is_some()
            && !page.matched
            && !page.batches.first().is_some_and(|b| {
                b.seq == pull.read && Some(state::digest(&b.envelope)) == pull.anchor
            })
        {
            (first, probe) = (true, true);
            continue;
        }
        let mut batches = &page.batches[..];
        if probing && !page.matched {
            let Some((at_cursor, rest)) = batches.split_first() else {
                return Err(Error::LogFault(LogFault::Behind { cursor: pull.read }));
            };
            check_anchor(rpc, keys.credentials, pull.read, pull.anchor, at_cursor).await?;
            batches = rest;
        }
        for batch in batches {
            let mut batch = Cow::Borrowed(batch);
            // The digests of the reads of this envelope refused so far. One is given up for good
            // once the cursor is past it, so what the server holds is told from an answer damaged
            // on its way by a second read alike.
            let mut refused: Vec<Digest32> = Vec::new();
            let (digest, opened) = loop {
                let digest = state::digest(&batch.envelope);
                if let Some(Some(recorded)) = pull.recorded.get(&batch.seq)
                    && *recorded != digest
                    && pull.own.contains_key(recorded)
                {
                    // As at the cursor, one answer alone finds no fault.
                    if refused.contains(&digest) || refused.len() + 1 == READS_TO_REFUSE {
                        return Err(Error::LogFault(LogFault::AppendReplaced { seq: batch.seq }));
                    }
                    refused.push(digest);
                    batch = Cow::Owned(read_again(rpc, keys.credentials, batch.seq).await?);
                    continue;
                }
                let opened = keys.open(rpc, conn, &batch).await?;
                if let Some(listed) = keys.fetched.take() {
                    steps.listed = Some((me, listed));
                }
                if !matches!(opened, Opened::Refused(_)) || refused.contains(&digest) {
                    break (digest, opened);
                }
                refused.push(digest);
                if refused.len() == READS_TO_REFUSE {
                    let before = pull
                        .stopped_at
                        .filter(|&(seq, _)| seq == batch.seq)
                        .and_then(|(_, digest)| state::unlike_syncs(&digest))
                        .unwrap_or(0);
                    let unlike = state::unlike(before.saturating_add(1));
                    if before.saturating_add(1) < SYNCS_TO_REFUSE {
                        pull.stopped = Some((batch.seq, unlike));
                        return Ok(());
                    }
                    pull.given_up.get_or_insert(batch.seq);
                    break (unlike, opened);
                }
                batch = Cow::Owned(read_again(rpc, keys.credentials, batch.seq).await?);
            };
            let landed = pull
                .sending
                .take_if(|sending| sending.envelope == batch.envelope);
            let opened = match opened {
                Opened::Newer(newer) if pull.passing == Some((newer.seq, newer.digest)) => {
                    Opened::Refused(Refused {
                        seq: batch.seq,
                        device: newer.device,
                        reason: Refusal::SteppedPast,
                    })
                }
                opened => opened,
            };
            if let Opened::Changes(_, changes) = &opened
                && !pull.held.is_empty()
                && pull.held.len() + changes.len() > steps.pace.apply
                && !(pull.held.len() < held_at_most(steps.pace)
                    && steps.replica.write_goes_on(&pull.held, changes))
            {
                pull.commit(conn, steps, library, report, false).await?;
            }
            let before = pull.held.len();
            match opened {
                Opened::Changes(device, changes) => {
                    if let Some(ahead) = Ahead::of(device, &changes, (rpc.now)()) {
                        report.ahead = Some(report.ahead.map_or(ahead, |a| a.furthest(ahead)));
                    }
                    steps.named_files |= files::names_a_file(&changes);
                    pull.held.extend(changes)
                }
                Opened::Refused(refused) => {
                    pull.refused_total += 1;
                    if pull.refused.len() < REFUSALS_LISTED {
                        pull.refused.push(refused);
                    }
                }
                Opened::Unlisted(device) => {
                    report.blocked = Some(Blocked {
                        seq: batch.seq,
                        device,
                    });
                    return Ok(());
                }
                Opened::Newer(newer) => {
                    pull.stopped = Some((newer.seq, newer.digest));
                    report.newer = Some(newer);
                    return Ok(());
                }
            }
            pull.read = batch.seq;
            // Bytes the server never gave twice say nothing of whether it still holds the same log.
            pull.anchor = Some(digest).filter(|digest| state::unlike_syncs(digest).is_none());
            pull.chain = pull.chain.map(|c| state::chain_step(c, batch.seq, digest));
            // The server stored the recorded envelope although its answer was lost: it is
            // appended here, and must not be appended again.
            if let Some(sending) = landed {
                report.sent += pull.held.len() - before;
                let changes = pull.held[before..].to_vec();
                pull.landed = Some((sending.through, sending.envelope, changes));
                pull.appended.insert(batch.seq);
            }
            // Another sync on this database may have appended it since this one began.
            if pull.held.len() > before
                && !pull.appended.contains(&batch.seq)
                && Envelope::decode(&batch.envelope).is_ok_and(|e| e.device == me)
                && !pull.own.contains_key(&digest)
            {
                // Noted before the look, which may fail once the cursor is to move past them. An
                // envelope the database does not know of may have been sent without its claims
                // before the database was rebuilt, and landed since the rebuilt one claimed the
                // ids it kept: a claim made then lies below it, and is made again.
                let noted = pull.unrecorded.len();
                let named = files::unrecorded(keys.credentials, &pull.held[before..], batch.seq);
                pull.unrecorded.extend(named);
                let known = state::known(conn, library, digest, &batch.envelope).await?;
                if known.is_some() {
                    pull.unrecorded.truncate(noted);
                }
                match known {
                    Some(state::Known::Appended(recorded)) => {
                        pull.appended.insert(batch.seq);
                        if recorded != [batch.seq] {
                            pull.moved.push((digest, batch.seq));
                        }
                    }
                    Some(state::Known::Sending(through)) => {
                        let changes = pull.held[before..].to_vec();
                        pull.landed = Some((through, batch.envelope.clone(), changes));
                        pull.appended.insert(batch.seq);
                    }
                    None => {}
                }
            }
            // The first copy of an envelope this device appended is where it landed, whichever
            // copy it recorded.
            if !pull.own.is_empty()
                && let Some(recorded) = pull.own.remove(&digest)
            {
                for seq in &recorded {
                    pull.appended.remove(seq);
                }
                pull.appended.insert(batch.seq);
                if recorded != [batch.seq] {
                    pull.moved.push((digest, batch.seq));
                }
            }
            // A change after this device's own envelope may have been made knowing its edits,
            // so what came before is compared with their bases, and then the bases released.
            if pull.appended.remove(&batch.seq) {
                pull.ours = pull.held.len() - before;
                pull.commit(conn, steps, library, report, false).await?;
            }
        }
        if !page.more {
            if let Some(reach) = pull.reach.filter(|&reach| pull.read < reach) {
                return Err(Error::LogFault(LogFault::Behind { cursor: reach }));
            }
            // The log ends here: an append of this device recorded further on is not in it.
            if let Some(&seq) = pull.appended.iter().find(|&&seq| seq > pull.read) {
                return Err(Error::LogFault(LogFault::AppendMissing { seq }));
            }
            return Ok(());
        }
        if pull.held.is_empty()
            || (pull.held.len() >= steps.pace.apply
                && !(pull.held.len() < held_at_most(steps.pace)
                    && steps.replica.ends_inside_set(&pull.held)))
        {
            pull.commit(conn, steps, library, report, false).await?;
        }
    }
    report.more = true;
    Ok(())
}

/// Hashes the log on from `from`, through which `chain` is its fingerprint, toward the cursor
/// `pull.read`, in at most the pages one sync reads, counted in `pages`, storing the
/// fingerprint after each page with its position, so that a failure loses one page of the work.
/// Returns whether it reached the cursor; then `pull` holds the fingerprint and digest there.
/// Fails with [`LogFault::Behind`] when the log ends first, and with [`LogFault::Rewritten`] when
/// the envelope at the cursor is not the one recorded there.
#[allow(clippy::too_many_arguments)]
async fn rehash<T: Transport, N: Fn() -> u64 + Sync, A: Apply>(
    rpc: &Rpc<'_, T, N>,
    conn: &mut SqliteConnection,
    steps: &mut Steps<'_, A>,
    credentials: &Credentials,
    limit: &mut u32,
    pull: &mut Pull,
    from: u64,
    mut chain: Digest32,
    pages: &mut usize,
) -> Result<bool, Error> {
    let mut at = from;
    let mut last = None;
    while at < pull.read && *pages < MAX_PAGES {
        *pages += 1;
        let page = read_fitting(rpc, credentials, at, None, limit).await?;
        let before = at;
        for batch in page.batches.iter().take_while(|b| b.seq <= pull.read) {
            let digest = state::digest(&batch.envelope);
            chain = state::chain_step(chain, batch.seq, digest);
            at = batch.seq;
            last = Some(digest);
        }
        if at < pull.read && !page.more {
            return Err(Error::LogFault(LogFault::Behind { cursor: pull.read }));
        }
        let done = at == pull.read;
        if done && pull.anchor.is_some() && last != pull.anchor {
            return Err(Error::LogFault(LogFault::Rewritten { seq: pull.read }));
        }
        let anchor = if done { last } else { None };
        let (mut tx, began) = steps.begin(conn).await?;
        let stored = state::record_chain(&mut tx, steps.library, before, at, chain, anchor).await;
        if let Err(error) = stored {
            return Err(abandon(tx, error).await);
        }
        tx.commit().await?;
        steps.committed(began);
    }
    let done = at == pull.read;
    if done {
        pull.chain = Some(chain);
        pull.anchor = last.or(pull.anchor);
    }
    Ok(done)
}

/// How many envelopes the log holds past `at` that this device neither read nor appended: at least
/// this many, as it reads no further than the first page that holds one. Writes nothing, and fails
/// where the log is not the one this device read and wrote, as a sync's pull does, without storing
/// the fault.
pub(crate) async fn unread<T: Transport, N: Fn() -> u64 + Sync>(
    rpc: &Rpc<'_, T, N>,
    credentials: &Credentials,
    caps: &Capabilities,
    state: Option<&state::State>,
) -> Result<u64, Error> {
    let mut at = state.map_or(0, |s| s.cursor);
    if at > 0 {
        check_cursor(rpc, credentials, at, state.and_then(|s| s.anchor)).await?;
    }
    let mut limit = caps.max_page_batches.unwrap_or(DEFAULT_PAGE).max(1);
    let ours = |batch: &StoredBatch| {
        state.is_some_and(|s| {
            let digest = state::digest(&batch.envelope);
            s.appended
                .iter()
                .any(|&(seq, own)| seq == batch.seq && own.is_none_or(|own| own == digest))
                || (s.sending.as_ref()).is_some_and(|sending| sending.envelope == batch.envelope)
        })
    };
    loop {
        let page = read_fitting(rpc, credentials, at, None, &mut limit).await?;
        let others = page.batches.iter().filter(|b| !ours(b)).count();
        at = page.batches.last().map_or(at, |last| last.seq);
        if others > 0 {
            return Ok(others as u64);
        }
        if !page.more {
            // The log ends here: an append of this device recorded further on is not in it.
            return match state.and_then(|s| s.appended.iter().find(|(seq, _)| *seq > at)) {
                Some(&(seq, _)) => Err(Error::LogFault(LogFault::AppendMissing { seq })),
                None => Ok(0),
            };
        }
    }
}

/// Reads the envelope at `read` alone, and fails where the log ends before it or holds another than
/// `anchor` there.
async fn check_cursor<T: Transport, N: Fn() -> u64 + Sync>(
    rpc: &Rpc<'_, T, N>,
    credentials: &Credentials,
    read: u64,
    anchor: Option<Digest32>,
) -> Result<(), Error> {
    let page = read_page(rpc, credentials, read - 1, None, 1).await?;
    let Some(at_cursor) = page.batches.first() else {
        return Err(Error::LogFault(LogFault::Behind { cursor: read }));
    };
    check_anchor(rpc, credentials, read, anchor, at_cursor).await
}

/// Fails where `at_cursor`, read at `read`, is not the envelope `anchor` records there. A fault stops
/// every sync until the application resolves it, so one is found only once another read gave the
/// same other bytes, or [`READS_TO_REFUSE`] reads all gave others: one answer may have been damaged
/// on its way.
async fn check_anchor<T: Transport, N: Fn() -> u64 + Sync>(
    rpc: &Rpc<'_, T, N>,
    credentials: &Credentials,
    read: u64,
    anchor: Option<Digest32>,
    at_cursor: &StoredBatch,
) -> Result<(), Error> {
    let Some(anchor) = anchor else {
        return Ok(());
    };
    let mut others = Vec::new();
    let mut digest = state::digest(&at_cursor.envelope);
    while digest != anchor {
        if others.contains(&digest) || others.len() + 1 == READS_TO_REFUSE {
            return Err(Error::LogFault(LogFault::Rewritten { seq: read }));
        }
        others.push(digest);
        digest = state::digest(&read_again(rpc, credentials, read).await?.envelope);
    }
    Ok(())
}

/// Sends again the envelope recorded before an append whose answer never came, after the server
/// failed to read the log on from `pull.read`. It may have numbered that envelope and lost its
/// bytes, and then serves no device what follows until this one, which alone has them, gives them
/// back. Nothing new is sealed: the log is not read.
///
/// The envelope at the cursor is read first, as every sync that sends has seen it: the answer may
/// move the cursor on, past where a changed log would be found. A server that fails that read too
/// is sent nothing, so that one which stores a copy of an envelope it holds does not gain one from
/// each sync. With the cursor at 0 there is no such envelope, and this one is sent without a read.
async fn send_unanswered<T: Transport, N: Fn() -> u64 + Sync, A: Apply>(
    rpc: &Rpc<'_, T, N>,
    conn: &mut SqliteConnection,
    steps: &mut Steps<'_, A>,
    credentials: &Credentials,
    caps: &Capabilities,
    pull: &mut Pull,
    report: &mut FilesReport,
) -> Result<(), Error> {
    let library = steps.library;
    // As for any other sending, not before the log is hashed to the cursor.
    let Some(sending) = pull.sending.take().filter(|_| pull.chain.is_some()) else {
        return Ok(());
    };
    let ours = Envelope::decode(&sending.envelope).is_ok_and(|envelope| {
        envelope.library == library && envelope.device == credentials.device_id()
    });
    if !ours || !state::still_sending(conn, library, &sending.envelope).await? {
        return Ok(());
    }
    if pull.read > 0 {
        check_cursor(rpc, credentials, pull.read, pull.anchor).await?;
    }
    steps.check(conn).await?;
    let seq = deliver(rpc, conn, steps, credentials, caps, &sending, false, report).await?;
    let changes = changes_of(credentials, &sending);
    confirm(rpc, credentials, conn, steps, (&sending, &changes), seq).await
}

/// The changes `sending` holds, an envelope this device sealed; none where it does not open, so
/// that all it was sealed from stays in the outbox, to be sent again.
fn changes_of(credentials: &Credentials, sending: &Sending) -> Vec<Change> {
    open(&sending.envelope, credentials.library(), |_| {
        Some(credentials.device().verifying_key())
    })
    .map_or(Vec::new(), |opened| opened.changes)
}

/// The envelope at `seq`, which a page held before, asked for alone.
async fn read_again<T: Transport, N: Fn() -> u64 + Sync>(
    rpc: &Rpc<'_, T, N>,
    credentials: &Credentials,
    seq: u64,
) -> Result<StoredBatch, Error> {
    let page = read_page(rpc, credentials, seq - 1, None, 1).await?;
    page.batches
        .into_iter()
        .next()
        .ok_or(Error::MalformedResponse(
            "an envelope a page held is not there when read again",
        ))
}

/// The page of at most `limit` envelopes after `after`, checked to continue the log from there.
/// With `have`, which a server has to offer, it is that page and says `matched` where the envelope
/// at `after` has that digest, and otherwise the page after the number before, checked from there,
/// or, from a server that passed over `have`, the page after `after` without `matched`.
async fn read_page<T: Transport, N: Fn() -> u64 + Sync>(
    rpc: &Rpc<'_, T, N>,
    credentials: &Credentials,
    after: u64,
    have: Option<Digest32>,
    limit: u32,
) -> Result<BatchPage, Error> {
    let query = ReadBatches {
        after,
        limit: Some(limit),
        have,
    };
    let body = rpc
        .call(
            Method::Get,
            query.target(credentials.library_id()),
            Body::Empty,
            Some(credentials.device()),
        )
        .await?;
    let page = BatchPage::decode(&body)
        .map_err(|_| Error::MalformedResponse("a batch page does not decode"))?;
    if page.matched && have.is_none() {
        return Err(Error::MalformedResponse(
            "a page says that an envelope matched where none was named",
        ));
    }
    let from_before =
        have.is_some() && !page.matched && page.batches.first().is_some_and(|b| b.seq <= after);
    check_page(&page, if from_before { after - 1 } else { after }, limit)?;
    Ok(page)
}

/// [`read_page`], asked for again at half the `limit`, down to one envelope, while the transport
/// runs out of time for the answer or finds it longer than it reads. The lower limit stays for the
/// pages after it, so a link too slow for a server's pages pays for finding their size once a sync.
async fn read_fitting<T: Transport, N: Fn() -> u64 + Sync>(
    rpc: &Rpc<'_, T, N>,
    credentials: &Credentials,
    after: u64,
    have: Option<Digest32>,
    limit: &mut u32,
) -> Result<BatchPage, Error> {
    loop {
        match read_page(rpc, credentials, after, have, *limit).await {
            Err(Error::Transport(e)) if e.is_too_slow() && *limit > 1 => *limit /= 2,
            page => return page,
        }
    }
}

/// Where `envelope` is among the next [`LOOK_FOR`] envelopes in the log after `after`, comparing
/// bytes only; `None` when it is not among them. They are read in as many pages as [`read_fitting`]
/// needs, so that a link too slow for one page neither fails the look nor cuts it short.
///
/// `None` too where the server answers one of these reads `internal`. It may have lost the bytes of
/// the envelope the read would begin with, and if that is `envelope`, only this device can give
/// them back. If it is another, or the server failed for a moment, `envelope` may lie further on:
/// a server that stores it again then holds a copy, which every device applies idempotently, and
/// once the append is answered it is not looked for again.
async fn find<T: Transport, N: Fn() -> u64 + Sync>(
    rpc: &Rpc<'_, T, N>,
    credentials: &Credentials,
    mut limit: u32,
    after: u64,
    envelope: &[u8],
) -> Result<Option<u64>, Error> {
    let (mut at, last) = (after, after.saturating_add(u64::from(LOOK_FOR)));
    while at < last {
        limit = limit.min(u32::try_from(last - at).unwrap_or(LOOK_FOR));
        let page = match read_fitting(rpc, credentials, at, None, &mut limit).await {
            Err(Error::Server {
                code: ErrorCode::Internal,
                ..
            }) => break,
            page => page?,
        };
        if let Some(found) = page.batches.iter().find(|b| b.envelope == envelope) {
            return Ok(Some(found.seq));
        }
        match page.batches.last() {
            Some(read) if page.more => at = read.seq,
            _ => break,
        }
    }
    Ok(None)
}

/// Refuses a page that does not continue the log from `after` one sequence number at a time, or
/// that could keep a reader asking forever.
fn check_page(page: &BatchPage, after: u64, limit: u32) -> Result<(), Error> {
    if page.batches.len() > limit as usize {
        return Err(Error::MalformedResponse(
            "a page holds more envelopes than were asked for",
        ));
    }
    if page.batches.is_empty() && page.more {
        return Err(Error::MalformedResponse(
            "an empty page says more envelopes follow",
        ));
    }
    let mut last = after;
    for batch in &page.batches {
        if batch.seq <= last {
            return Err(Error::MalformedResponse(
                "a page repeats or reorders sequence numbers, or goes back past the cursor",
            ));
        }
        if batch.seq != last + 1 || i64::try_from(batch.seq).is_err() {
            return Err(Error::MalformedResponse("a page skips sequence numbers"));
        }
        last = batch.seq;
    }
    Ok(())
}

/// The keys envelopes may be signed with: this device's own, and those of the library's device
/// list, which the credentials keep from sync to sync, and the database through a restart, and which
/// is fetched again on meeting each device it lacks. The recovery key is known from the library's secret, never from the list's flag,
/// which only the server vouches for: a server that marked a device as recovery in some lists and
/// not in others would otherwise have devices disagree about its envelopes for good.
///
/// A list fetched before answers as well as a fresh one for a device on it: the id is the hash of
/// the key, and a server lists a device for good, marking it when it is removed. The mark decides
/// nothing here. The server keeps a removed device's appends out of the log, and what it does place
/// there is applied, by every device alike, whenever each read the list.
///
/// So neither does the age of a list kept in the database matter. It holds the keys alone, each
/// under the id its hash gives, so that no row there, whoever wrote it, passes one device's
/// envelopes off as another's; a signer it lacks waits, as before, until the server lists it; and an
/// envelope from any other must still be sealed under the library's secret.
struct Keys<'a> {
    credentials: &'a Credentials,
    recovery: DeviceId,
    looked_for: HashSet<DeviceId>,
    /// The list kept in the database was read.
    read: bool,
    /// The list fetched last, until the next commit keeps it in the database.
    fetched: Option<Vec<VerifyingKey>>,
}

enum Opened {
    /// The changes, and the device that sent them.
    Changes(DeviceId, Vec<Change>),
    Refused(Refused),
    /// Signed by a device the list lacks even fetched afresh.
    Unlisted(DeviceId),
    Newer(Newer),
}

enum Signer {
    Key(VerifyingKey),
    Refused(Refusal),
    Unlisted,
}

impl<'a> Keys<'a> {
    fn new(credentials: &'a Credentials) -> Keys<'a> {
        let recovery = credentials.library().recovery_signing_key().verifying_key();
        Keys {
            credentials,
            recovery: DeviceId::of(&recovery),
            looked_for: HashSet::new(),
            read: false,
            fetched: None,
        }
    }

    /// The changes in one stored envelope, its refusal, that its signer is unlisted, or what in it
    /// a later version may have written.
    async fn open<T: Transport, N: Fn() -> u64 + Sync>(
        &mut self,
        rpc: &Rpc<'_, T, N>,
        conn: &mut SqliteConnection,
        batch: &StoredBatch,
    ) -> Result<Opened, Error> {
        let refuse = |device, reason| {
            Ok(Opened::Refused(Refused {
                seq: batch.seq,
                device,
                reason,
            }))
        };
        let newer = |device, unknown| {
            Ok(Opened::Newer(Newer {
                seq: batch.seq,
                device,
                unknown,
                digest: state::digest(&batch.envelope),
            }))
        };
        let envelope = match Envelope::decode(&batch.envelope) {
            Ok(envelope) => envelope,
            Err(DecodeError::UnsupportedVersion(format)) if format > ENVELOPE_FORMAT => {
                return newer(None, Unknown::EnvelopeFormat(format));
            }
            Err(_) => return refuse(None, Refusal::Malformed),
        };
        let device = envelope.device;
        if envelope.library != self.credentials.library_id() {
            return refuse(Some(device), Refusal::WrongLibrary);
        }
        let key = match self.signer(rpc, conn, device).await? {
            Signer::Key(key) => key,
            Signer::Refused(reason) => return refuse(Some(device), reason),
            Signer::Unlisted => return Ok(Opened::Unlisted(device)),
        };
        match open(&batch.envelope, self.credentials.library(), |_| Some(key)) {
            Ok(opened) => Ok(Opened::Changes(device, opened.changes)),
            Err(error) => match later(&error, envelope.epoch, self.credentials.epoch()) {
                Some(unknown) => newer(Some(device), unknown),
                None => refuse(Some(device), refusal(error)),
            },
        }
    }

    async fn signer<T: Transport, N: Fn() -> u64 + Sync>(
        &mut self,
        rpc: &Rpc<'_, T, N>,
        conn: &mut SqliteConnection,
        device: DeviceId,
    ) -> Result<Signer, Error> {
        if device == self.recovery {
            return Ok(Signer::Refused(Refusal::RecoveryKey));
        }
        if device == self.credentials.device_id() {
            return Ok(Signer::Key(self.credentials.device().verifying_key()));
        }
        if let Some(key) = self.credentials.listed(device) {
            return Ok(Signer::Key(key));
        }
        if !std::mem::replace(&mut self.read, true) {
            let (library, me) = (self.credentials.library_id(), self.credentials.device_id());
            let kept = state::listed(conn, library, me).await?;
            self.credentials.keep_listed(&kept);
            if let Some(key) = self.credentials.listed(device) {
                return Ok(Signer::Key(key));
            }
        }
        if self.looked_for.insert(device) {
            // Fetched after this device's envelope was read, so it is as fresh as a second would be.
            self.fetch(rpc).await?;
        }
        Ok(self
            .credentials
            .listed(device)
            .map_or(Signer::Unlisted, Signer::Key))
    }

    async fn fetch<T: Transport, N: Fn() -> u64 + Sync>(
        &mut self,
        rpc: &Rpc<'_, T, N>,
    ) -> Result<(), Error> {
        let body = rpc
            .call(
                Method::Get,
                devices_path(self.credentials.library_id()),
                Body::Empty,
                Some(self.credentials.device()),
            )
            .await?;
        let devices: Devices = json(&body, "the device list is not the documented JSON")?;
        let keys: Vec<VerifyingKey> = devices.devices.iter().map(|d| d.public_key).collect();
        self.credentials.keep_listed(&keys);
        self.fetched = Some(keys);
        Ok(())
    }
}

/// Whether the server refused an append for what the envelope is, which sending the same bytes
/// again cannot change, rather than for the request or the moment.
fn refuses_the_envelope(code: ErrorCode) -> bool {
    matches!(
        code,
        ErrorCode::TooLarge
            | ErrorCode::MalformedEnvelope
            | ErrorCode::EnvelopeWrongLibrary
            | ErrorCode::EnvelopeWrongDevice
            | ErrorCode::EnvelopeBadSignature
    )
}

/// What in an envelope that decoded, verified and then failed to open a later version of the
/// protocol may have written, as opposed to damage or forgery. A batch is sealed under the
/// library's key, so what fails to decode in it was written by a holder of the secret; an unknown
/// version, flag or value tag there counts as later, the rest as malformed. A batch that fails to
/// decrypt counts as later only at an epoch above `mine`.
fn later(error: &EnvelopeError, epoch: u32, mine: u32) -> Option<Unknown> {
    match *error {
        EnvelopeError::Decrypt if epoch > mine => Some(Unknown::Epoch(epoch)),
        EnvelopeError::Batch(DecodeError::UnsupportedVersion(format)) if format > BATCH_FORMAT => {
            Some(Unknown::BatchFormat(format))
        }
        EnvelopeError::Batch(DecodeError::UnsupportedFlags(flags)) => {
            Some(Unknown::BatchFlags(flags))
        }
        EnvelopeError::Batch(DecodeError::UnknownValueTag(tag)) => Some(Unknown::ValueTag(tag)),
        _ => None,
    }
}

fn refusal(error: EnvelopeError) -> Refusal {
    match error {
        EnvelopeError::Decode(_) | EnvelopeError::Batch(_) => Refusal::Malformed,
        EnvelopeError::WrongLibrary => Refusal::WrongLibrary,
        EnvelopeError::UnknownDevice => Refusal::UnknownDevice,
        EnvelopeError::WrongDevice | EnvelopeError::BadSignature => Refusal::BadSignature,
        EnvelopeError::Decrypt => Refusal::Undecryptable,
    }
}

async fn append<T: Transport, N: Fn() -> u64 + Sync>(
    rpc: &Rpc<'_, T, N>,
    credentials: &Credentials,
    envelope: Vec<u8>,
) -> Result<u64, Error> {
    let body = rpc
        .call(
            Method::Post,
            batches_path(credentials.library_id()),
            Body::Binary(envelope),
            Some(credentials.device()),
        )
        .await?;
    let appended: Appended = json(&body, "an append's answer is not the documented JSON")?;
    if appended.seq == 0 || i64::try_from(appended.seq).is_err() {
        return Err(Error::MalformedResponse(
            "an append's sequence number is out of range",
        ));
    }
    Ok(appended.seq)
}

/// Appends `sending`: with its claims where the server offers files and takes that many ids at
/// once, and otherwise, or where the server refuses the claims, plainly, once its ids are recorded
/// to claim before the next settled report, unless `unclaimed` says they are already.
#[allow(clippy::too_many_arguments)]
async fn deliver<T: Transport, N: Fn() -> u64 + Sync, A: Apply>(
    rpc: &Rpc<'_, T, N>,
    conn: &mut SqliteConnection,
    steps: &mut Steps<'_, A>,
    credentials: &Credentials,
    caps: &Capabilities,
    sending: &Sending,
    unclaimed: bool,
    report: &mut FilesReport,
) -> Result<u64, Error> {
    let claims = match &sending.claims {
        Some(claims) => claims.clone(),
        None => files::envelope_claims(credentials, &sending.envelope)?,
    };
    if claims.is_empty() {
        return append(rpc, credentials, sending.envelope.clone()).await;
    }
    let fits = caps
        .max_query_ids
        .is_none_or(|max| claims.len() <= usize::try_from(max).unwrap_or(usize::MAX));
    if caps.blobs && !fits {
        // Sealed under a larger limit than the server states now: sealed again, not sent plainly.
        return Err(Error::Server {
            status: ErrorCode::MalformedRequest.status(),
            code: ErrorCode::MalformedRequest,
        });
    }
    if caps.blobs {
        let claiming =
            files::append_claiming(rpc, credentials, &claims, sending.envelope.clone()).await;
        match claiming {
            Ok(seq) => {
                report.claimed += claims.len();
                return Ok(seq);
            }
            Err(Error::Server { code, .. }) if files::refuses_the_claims(code) => {
                report.claims_refused = Some(code);
            }
            Err(error) => return Err(error),
        }
    }
    if !unclaimed {
        let (mut tx, began) = steps.begin(conn).await?;
        let library = credentials.library_id();
        if let Err(error) = files::add_unclaimed(&mut tx, library, &claims).await {
            return Err(abandon(tx, error).await);
        }
        tx.commit().await?;
        steps.committed(began);
        steps.unclaimed = true;
    }
    report.plain += 1;
    append(rpc, credentials, sending.envelope.clone()).await
}

/// Drops what the server confirmed, `changes` in the envelope `sending`, from the outbox and
/// records where the envelope landed. When it
/// landed right after the stored cursor, nothing came between, so the cursor moves past it too.
/// The bases of its edits are released at once when the cursor is past it, which is also the case
/// when the server answers with an earlier copy of the same envelope; otherwise by the pull that
/// reads past it. The record of the envelope being sent is cleared, and the outbox with it, only if
/// it still holds these bytes: another sync may have found them first and recorded the next.
///
/// Fails with [`Error::ResolvedMeanwhile`], writing nothing, where the envelope is recorded neither
/// as being sent nor as landed. Another sync then found it refused, and its changes are in the
/// outbox to be sent again; or an older copy of the database took its place, whose outbox gave the
/// same positions to other changes, and which has not read this envelope.
///
/// An answer at or before what this device read or appended, with no record that this envelope
/// is there, is not acknowledged unless `verified`: it returns the fault it would be, for the
/// caller to read the envelope back at `seq` and call again verified, or report it.
async fn acknowledge<A: Apply>(
    conn: &mut SqliteConnection,
    steps: &mut Steps<'_, A>,
    library: fongo_sync_protocol::LibraryId,
    (sending, changes): (&Sending, &[Change]),
    seq: u64,
    verified: bool,
) -> Result<Option<LogFault>, Error> {
    let replica = steps.replica;
    let through = sending.through;
    let digest = state::digest(&sending.envelope);
    let mut moved_to = 0;
    let (mut tx, began) = steps.begin(conn).await?;
    let written = async {
        if !verified && let Some(fault) = state::reused(&mut tx, library, seq, digest).await? {
            return Ok(Some(fault));
        }
        // An append follows only this build's own position, where that is the cursor too.
        let (position, cursor) = state::stored_position(&mut tx, library).await?;
        let follows = Some(seq) == cursor.checked_add(1) && position.is_none_or(|at| at == cursor);
        let named = sending.claims.as_ref().is_none_or(|ids| !ids.is_empty());
        if files::sending_landed(&mut tx, library, &sending.envelope, named).await? {
            replica.acknowledge(&mut tx, through, changes).await?;
        } else if !state::landed(&mut tx, library, digest).await? {
            return Err(Error::ResolvedMeanwhile);
        }
        // Whichever sync kept them to claim, before this one began or since.
        if named || steps.unclaimed {
            files::unclaimed_landed(&mut tx, library).await?;
        }
        state::record_appended(&mut tx, library, seq, through, digest).await?;
        if follows {
            let (chain_seq, chain) = state::stored_chain(&mut tx, library).await?;
            let chain = (chain_seq == cursor).then(|| state::chain_step(chain, seq, digest));
            state::advance(&mut tx, library, seq, Some(digest), chain).await?;
            moved_to = seq;
        }
        // What this build has read, which is short of the cursor where an older build moved it.
        let read = match follows {
            true => seq,
            false => position.map_or(cursor, |at| at.min(cursor)),
        };
        if let Some(through) = state::read_past(&mut tx, library, read).await? {
            replica.release_bases(&mut tx, through).await?;
        }
        Ok(None)
    }
    .await;
    match written {
        Err(error) => Err(abandon(tx, error).await),
        Ok(Some(unproven)) => {
            tx.rollback().await?;
            Ok(Some(unproven))
        }
        Ok(None) => {
            tx.commit().await?;
            steps.committed(began);
            *steps.least = moved_to.max(*steps.least);
            Ok(None)
        }
    }
}

/// [`acknowledge`], reading the envelope back at `seq` first when the answer is at or before what
/// this device read or appended: a server may hold a copy there. Fails with [`LogFault::Reused`]
/// when it holds other bytes or none, and with the transport's error when the read fails, leaving
/// the envelope recorded as being sent and its changes in the outbox, so the next sync appends
/// it again.
async fn confirm<T: Transport, N: Fn() -> u64 + Sync, A: Apply>(
    rpc: &Rpc<'_, T, N>,
    credentials: &Credentials,
    conn: &mut SqliteConnection,
    steps: &mut Steps<'_, A>,
    sent: (&Sending, &[Change]),
    seq: u64,
) -> Result<(), Error> {
    let library = credentials.library_id();
    let Some(suspect) = acknowledge(conn, steps, library, sent, seq, false).await? else {
        return Ok(());
    };
    let page = read_page(rpc, credentials, seq - 1, None, 1).await?;
    match page.batches.first() {
        Some(there) if there.seq == seq && there.envelope == sent.0.envelope => {
            acknowledge(conn, steps, library, sent, seq, true).await?;
            Ok(())
        }
        _ => Err(Error::LogFault(suspect)),
    }
}

/// Most changes held to be applied together while what is held ends inside a write to a set of
/// fields that change together that the next envelope goes on with: a sender of an earlier
/// version, or one whose set write alone is longer than the server accepts, cuts it between
/// envelopes.
fn held_at_most(pace: Pace) -> usize {
    pace.apply.max(1).saturating_mul(2)
}

/// The most changes from the front of `full`, at most `n`, that `fits` takes, where no write to a
/// set of fields that change together is ended midway, unless the first such write alone is
/// longer than `fits` takes: that one is cut. Collecting holds back a set write too long, so only
/// one collected before the server's limit fell, recorded again by an install, or resent can be
/// cut. 0 when not even the first change fits.
fn shrink(full: &Outbox, n: usize, mut fits: impl FnMut(usize) -> bool) -> usize {
    let whole = |n: usize| match full.whole(n) {
        0 => n,
        whole => whole,
    };
    let mut n = whole(n);
    while n > 0 && !fits(n) {
        n = whole(n - 1);
    }
    n
}

/// How many of `changes`, from the front, seal into an envelope of at most `max` bytes.
fn fitting(changes: &[Change], max: Option<u64>) -> usize {
    let Some(max) = max else {
        return changes.len();
    };
    let mut plaintext = 2;
    let mut n = 0;
    for change in changes {
        let size = encode_batch(std::slice::from_ref(change)).len() - 3;
        if envelope_len(plaintext + size + varint_len(n + 1)) as u64 > max {
            break;
        }
        plaintext += size;
        n += 1;
    }
    n
}

/// The length of an envelope around a batch of `plaintext` bytes.
fn envelope_len(plaintext: usize) -> usize {
    fongo_sync_protocol::sealed_len(plaintext)
}

fn varint_len(mut n: usize) -> usize {
    let mut len = 1;
    while n >= 0x80 {
        n >>= 7;
        len += 1;
    }
    len
}

/// Adds what a later apply did to what earlier ones did, as [`SyncReport::applied`] is built.
///
/// - `accepted` is summed.
/// - `conflicts` are appended, after dropping each earlier one that `from` reports again: the same
///   local edit, that is the same collection, entity, field, base and local value. A later apply
///   reports a local edit again only for a remote change later than the one already reported,
///   and one apply of everything would have reported only that. Each conflict in `from` replaces
///   at most one earlier one. A different local edit of the same field, such as one written
///   between two applies, is a different conflict, and both are kept.
/// - `set_conflicts` are appended likewise, after dropping each earlier one that `from` reports
///   again: the same local write to the set, the same base and local value of every field. A
///   field of a set conflict in `from` also replaces at most one earlier conflict of `conflicts`
///   on the same local edit, as a failed sync leaves the fields of its set conflicts that report
///   conflicts kept each on its own; a conflict in `from` replaces no earlier set conflict.
/// - `waiting`, `held`, `too_large` and `unsendable` are taken from `from`: each apply reports
///   every entity still held, and every row its collect held back whole, so the later report
///   replaces the earlier.
/// - `touched` lists keys in the order they were first touched, each key's entries together.
///   Within a key it holds one entry per entity, that entity's last, in the order those entries
///   came, so the entities that left a key come before the one it was left holding.
/// - `shared` holds each node either reports, once, by node, with the earlier clock.
/// - `files` is merged by net effect: a content dropped and then referred to again is not
///   dropped, and one added and then dropped is not added.
pub fn merge_applied(into: &mut Applied, from: Applied) {
    files::merge_files(&mut into.files, from.files);
    into.accepted += from.accepted;
    into.waiting = from.waiting;
    into.held = from.held;
    into.too_large = from.too_large;
    into.unsendable = from.unsendable;
    merge_reports(into, from.conflicts, from.set_conflicts);
    for shared in from.shared {
        match into.shared.iter_mut().find(|s| s.node == shared.node) {
            Some(s) => s.clock = s.clock.min(shared.clock),
            None => into.shared.push(shared),
        }
    }
    into.shared.sort_by_key(|s| s.node);
    let mut keys: Vec<(String, String)> = Vec::new();
    let mut at: HashMap<(String, String), Vec<Touched>> = HashMap::new();
    for touched in std::mem::take(&mut into.touched)
        .into_iter()
        .chain(from.touched)
    {
        let key = (touched.collection.clone(), touched.key.clone());
        let entries = at.entry(key.clone()).or_insert_with(|| {
            keys.push(key);
            Vec::new()
        });
        entries.retain(|e| e.gid != touched.gid);
        entries.push(touched);
    }
    for key in keys {
        into.touched.extend(at.remove(&key).unwrap_or_default());
    }
}

fn merge_reports(into: &mut Applied, fields: Vec<Conflict>, sets: Vec<SetConflict>) {
    if !sets.is_empty() && !into.set_conflicts.is_empty() {
        let mut groups = HashMap::new();
        for s in &sets {
            groups.entry(s.gid).or_insert_with(Vec::new).push(s);
        }
        into.set_conflicts.retain(|c| {
            let candidates = groups.get_mut(&c.gid);
            !take_match(candidates, |s| {
                s.collection == c.collection
                    && s.fields.len() == c.fields.len()
                    && s.fields
                        .iter()
                        .zip(&c.fields)
                        .all(|(a, b)| a.field == b.field && a.base == b.base && a.local == b.local)
            })
        });
    }
    if !into.conflicts.is_empty() && (!sets.is_empty() || !fields.is_empty()) {
        // Each later field, standalone or in a set, can replace one
        // earlier standalone report. Only compare values within its key.
        let mut edits = HashMap::new();
        let grouped = sets.iter().flat_map(|s| {
            s.fields.iter().map(move |f| {
                (
                    s.collection.as_str(),
                    s.gid,
                    f.field.as_str(),
                    &f.base,
                    &f.local,
                )
            })
        });
        let single = fields.iter().map(|c| {
            (
                c.collection.as_str(),
                c.gid,
                c.field.as_str(),
                &c.base,
                &c.local,
            )
        });
        for (collection, gid, field, base, local) in grouped.chain(single) {
            edits
                .entry(field)
                .or_insert_with(HashMap::new)
                .entry(gid)
                .or_insert_with(Vec::new)
                .push((collection, base, local));
        }
        into.conflicts.retain(|c| {
            let candidates = edits
                .get_mut(c.field.as_str())
                .and_then(|by_id| by_id.get_mut(&c.gid));
            !take_match(candidates, |&(collection, base, local)| {
                collection == c.collection && *base == c.base && *local == c.local
            })
        });
    }
    into.set_conflicts.extend(sets);
    into.conflicts.extend(fields);
}

/// Consume a later report only once, even when two members of a
/// merged group made identical edits. Candidate order does not affect output order.
fn take_match<T>(candidates: Option<&mut Vec<T>>, same: impl Fn(&T) -> bool) -> bool {
    let Some(candidates) = candidates else {
        return false;
    };
    let Some(index) = candidates.iter().position(same) else {
        return false;
    };
    candidates.swap_remove(index);
    true
}

#[cfg(test)]
mod tests {
    use fongo_sync_protocol::{LibraryId, LibraryKeys, SigningKey};
    use fongo_sync_sqlite::core::{Gid, Hlc, Value};
    use sqlx::AssertSqlSafe;

    use super::*;

    fn change(text: &str) -> Change {
        Change {
            collection: "notes".into(),
            gid: Gid([1; 16]),
            field: "body".into(),
            value: Value::Text(text.into()),
            clock: Hlc::zero(Gid([2; 16])),
        }
    }

    /// An outbox of replica over a table whose `note` sits between the two fields of a set, after
    /// `writes`, each collected on its own; what the first `sent` collected is acknowledged.
    async fn outbox_after(writes: &[&str], sent: usize) -> Outbox {
        use fongo_sync_sqlite::{Collection, Registry};
        let registry = Registry::new(vec![
            Collection::minted("items", "items", "id")
                .field("title")
                .field("value")
                .field("note")
                .field("source")
                .together(&["value", "source"]),
        ])
        .unwrap();
        let replica = Replica::new(registry);
        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        let table = "CREATE TABLE items (
            id INTEGER PRIMARY KEY, title TEXT, value TEXT, note TEXT, source TEXT)";
        sqlx::query(table).execute(&mut conn).await.unwrap();
        replica.install(&mut conn).await.unwrap();
        for (n, write) in writes.iter().enumerate() {
            sqlx::query(AssertSqlSafe(*write))
                .execute(&mut conn)
                .await
                .unwrap();
            replica.collect(&mut conn).await.unwrap();
            if n + 1 == sent {
                let outbox = replica.outbox(&mut conn, u32::MAX).await.unwrap();
                replica
                    .acknowledge(&mut conn, outbox.through, &outbox.changes)
                    .await
                    .unwrap();
            }
        }
        replica.outbox(&mut conn, u32::MAX).await.unwrap()
    }

    #[tokio::test]
    async fn the_cut_steps_back_over_a_set_write_and_cuts_one_only_where_nothing_shorter_fits() {
        let full = outbox_after(
            &[
                "INSERT INTO items (title, value, note, source) VALUES ('Middlemarch', 'v', 'n', 's')",
                "INSERT INTO items (title, value, note, source) VALUES ('Persuasion', 'w', 'm', 't')",
            ],
            0,
        )
        .await;
        let changes = &full.changes;
        let value = changes.iter().rposition(|c| c.field == "value").unwrap();
        let source = changes.iter().rposition(|c| c.field == "source").unwrap();
        assert_eq!(changes[value + 1].field, "note", "{changes:?}");
        assert_eq!(source, value + 2, "{changes:?}");
        // An envelope that takes the second row's `value` but not its `source` is refused: the
        // cut steps back past both, trying no cut between them.
        let mut tried = Vec::new();
        let n = shrink(&full, changes.len(), |n| {
            tried.push(n);
            n <= value + 2
        });
        assert_eq!(n, value);
        assert!(
            !tried.contains(&(value + 1)) && !tried.contains(&(value + 2)),
            "{tried:?}"
        );
        assert_eq!(shrink(&full, changes.len(), |_| true), changes.len());
        assert_eq!(shrink(&full, value + 2, |_| true), value);

        // A set write that is the front of the outbox and fits no envelope whole is cut.
        let full = outbox_after(
            &[
                "INSERT INTO items (title) VALUES ('Middlemarch')",
                "UPDATE items SET value = 'v', note = 'n', source = 's'",
            ],
            1,
        )
        .await;
        let fields: Vec<&str> = full.changes.iter().map(|c| c.field.as_str()).collect();
        assert_eq!(fields, ["value", "note", "source"]);
        assert_eq!(shrink(&full, 3, |n| n <= 2), 2);
        assert_eq!(shrink(&full, 3, |n| n <= 1), 1);
        assert_eq!(shrink(&full, 3, |_| false), 0);
        assert_eq!(shrink(&full, 2, |_| true), 2);
    }

    #[test]
    fn the_size_estimate_is_the_sealed_size() {
        let keys = LibraryKeys::new(LibraryId([1; 16]), [2; 32]);
        let device = SigningKey::from_bytes(&[3; 32]);
        for count in [0usize, 1, 2, 130] {
            for len in [0usize, 1, 100, 200] {
                let changes: Vec<Change> = (0..count).map(|_| change(&"x".repeat(len))).collect();
                let sealed = seal(&changes, &keys, 0, &device, [0; 24]).len();
                assert_eq!(envelope_len(encode_batch(&changes).len()), sealed);
                assert_eq!(fitting(&changes, Some(sealed as u64)), count);
                if count > 0 {
                    assert!(fitting(&changes, Some(sealed as u64 - 1)) < count);
                }
            }
        }
    }

    #[test]
    fn the_smallest_batch_is_one_empty_change() {
        let empty = Change {
            collection: String::new(),
            gid: Gid([1; 16]),
            field: String::new(),
            value: Value::Null,
            clock: Hlc::zero(Gid([2; 16])),
        };
        assert_eq!(encode_batch(&[empty]).len(), SMALLEST_BATCH);
    }

    fn touched(entries: &[(&str, u8, bool)]) -> Applied {
        let mut applied = Applied::default();
        applied.touched = entries
            .iter()
            .map(|&(key, gid, deleted)| Touched {
                collection: "books".into(),
                key: key.into(),
                gid: Gid([gid; 16]),
                deleted,
            })
            .collect();
        applied
    }

    #[test]
    fn merged_reports_keep_each_entity_that_left_a_key_before_the_one_it_holds() {
        let cases: [(&[_], &[_], &[_]); 3] = [
            (
                &[("[1]", 1, true), ("[1]", 2, false)],
                &[("[1]", 2, false), ("[2]", 3, false)],
                &[("[1]", 1, true), ("[1]", 2, false), ("[2]", 3, false)],
            ),
            (
                &[("[1]", 1, true), ("[1]", 2, false)],
                &[("[1]", 2, true), ("[1]", 1, false)],
                &[("[1]", 2, true), ("[1]", 1, false)],
            ),
            (
                &[("[2]", 3, false), ("[1]", 1, false)],
                &[("[1]", 1, true)],
                &[("[2]", 3, false), ("[1]", 1, true)],
            ),
        ];
        for (first, second, want) in cases {
            let mut report = Applied::default();
            merge_applied(&mut report, touched(first));
            merge_applied(&mut report, touched(second));
            assert_eq!(
                report.touched,
                touched(want).touched,
                "{first:?} then {second:?}"
            );
        }
    }

    fn conflict(gid: u8, local: &str, remote: &str) -> Conflict {
        Conflict {
            collection: "notes".into(),
            gid: Gid([gid; 16]),
            key: None,
            field: "body".into(),
            base: Some(Value::Text("base".into())),
            local: Value::Text(local.into()),
            remote: Value::Text(remote.into()),
            remote_won: true,
        }
    }

    #[test]
    fn a_conflict_reported_again_replaces_only_the_same_local_edit() {
        let cases: [(&[_], &[_], &[_]); 6] = [
            // The same edit, met by a later remote change.
            (&[(1, "m1", "t1")], &[(1, "m1", "t2")], &[(1, "m1", "t2")]),
            // Another local edit of the field, written between the two applies.
            (
                &[(1, "m1", "t1")],
                &[(1, "m2", "t2")],
                &[(1, "m1", "t1"), (1, "m2", "t2")],
            ),
            // Another entity's conflict stays.
            (
                &[(1, "m1", "t1"), (2, "m1", "t1")],
                &[(2, "m1", "t2")],
                &[(1, "m1", "t1"), (2, "m1", "t2")],
            ),
            // Two members of one group, reported under its id with different edits.
            (
                &[(1, "m1", "t1"), (1, "m2", "t1")],
                &[(1, "m1", "t2")],
                &[(1, "m2", "t1"), (1, "m1", "t2")],
            ),
            // Two members with the same edit: each report replaces one.
            (
                &[(1, "m1", "t1"), (1, "m1", "t1")],
                &[(1, "m1", "t2")],
                &[(1, "m1", "t1"), (1, "m1", "t2")],
            ),
            (
                &[(1, "m1", "t1"), (1, "m1", "t1")],
                &[(1, "m1", "t2"), (1, "m1", "t2")],
                &[(1, "m1", "t2"), (1, "m1", "t2")],
            ),
        ];
        let applied = |list: &[(u8, &str, &str)]| {
            let mut applied = Applied::default();
            applied.conflicts = list
                .iter()
                .map(|&(gid, local, remote)| conflict(gid, local, remote))
                .collect();
            applied
        };
        for (first, second, want) in cases {
            let mut report = Applied::default();
            merge_applied(&mut report, applied(first));
            merge_applied(&mut report, applied(second));
            assert_eq!(
                report.conflicts,
                applied(want).conflicts,
                "{first:?} then {second:?}"
            );
        }
    }

    #[test]
    fn a_page_must_continue_the_log_one_by_one() {
        let page = |seqs: &[u64], more| BatchPage {
            batches: seqs
                .iter()
                .map(|&seq| StoredBatch {
                    seq,
                    envelope: Vec::new(),
                })
                .collect(),
            more,
            matched: false,
        };
        assert!(check_page(&page(&[4, 5, 6], true), 3, 3).is_ok());
        assert!(check_page(&page(&[], false), 3, 3).is_ok());
        for (bad, after) in [
            (page(&[4, 5, 6, 7], false), 3),
            (page(&[], true), 3),
            (page(&[5, 4], false), 3),
            (page(&[4, 6], false), 3),
            (page(&[5], false), 3),
            (page(&[3], false), 3),
            (page(&[1], false), 3),
            (page(&[4, 4], false), 3),
            (page(&[1 << 63], false), (1 << 63) - 1),
        ] {
            assert!(check_page(&bad, after, 3).is_err(), "{bad:?}");
        }
    }
}
