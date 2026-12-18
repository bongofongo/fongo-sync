//! The public face of the kernel over SQLite. Every operation locks the connection, runs in one
//! savepoint, and asks `fongo_sync_core` every question whose answer is a decision: this module
//! and its two siblings only keep facts, rows and images, and carry out what the core decides.
//!
//! What the adapter keeps, besides the facts in [`crate::store`]: for each local row the entity
//! it stands for and its image, the values the kernel last wrote to or read from it
//! (`fongo_ids`); the rows the application wrote since the last collect (`fongo_dirty`, filled by
//! triggers); and the entities whose rows wait (`fongo_held`).

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use fongo_sync_core::eval::{Evaluator, Origin};
use fongo_sync_core::model::{Row, Schema};
use fongo_sync_core::plan::{self, FieldEdit};
use fongo_sync_core::source::{admit, well_formed};
use fongo_sync_core::unseen::{note, noted, unseen};
use fongo_sync_core::{ALIAS, Change, Clock, Gid, Hlc, Strategy, Value, wins};
use sqlx::{Connection, SqliteConnection};

use crate::adopt;
use crate::collect::{
    Edits, Minted, Place, last_adopted, marked_at, marked_past, marked_through, written_at,
};
use crate::db::{Db, as_gid, as_int, as_text, decode, loaded, main_table, quoted, stored};
use crate::error::{Error, Refusal, Result};
use crate::files::{FileChanges, FileWatch};
use crate::image;
use crate::registry::{Collection, Key, Kind, Registry};
use crate::rekey;
use crate::store::{
    EXAMINED, Facts, Kernel, LAYOUT, PINS_UNSHOWN, SUSPENDED, State, TABLES, WRITTEN, as_clock,
    read, state,
};
use crate::tables::{self, NOW, every_row, read_row};

/// What [`Replica::resume`] makes of rows changed while the triggers were suspended.
///
/// A resume sees only what the rows hold. A natural row deleted and made again at its key is the
/// row written. In a row holding back a found value too large to send ([`TooLarge`]), a field
/// still too large, alone or with its set of fields that change together, is the value found,
/// even one written in its place, which then stays found; and one that fits only because the
/// limit rose while suspended is taken for a write. Either way a removal is a removal. A natural
/// row holding back such a value, which a delete from elsewhere waits on, deleted and made again
/// at its key while suspended is taken for a write to the row the delete waits on: once its
/// values fit, the delete removes the row made again on every device, the writing one included,
/// where the same writes captured bring the row back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resume {
    /// They are the application's edits, sent like any other.
    Send,
    /// They are this replica's own baseline: not sent, and kept in the row until this replica or
    /// another next writes the field. A row whose write the triggers captured before capture
    /// stopped, and no collect took, is the application's edit instead, where its mark can be
    /// trusted (see [`Replica::resume`]): it is sent, with all it differs by, also what changed
    /// in it while capture was off.
    Baseline,
}

/// About how many rows written since the last collect one bounded step collects. On a fast laptop
/// a step of 1,000 rows that depend on no later ones took 65 to 230 ms in a library of tens of
/// thousands of changes, and up to 340 ms in rollback-journal mode and 0.6 s in WAL mode in one of
/// a million, by how wide the rows are; a step takes more rows where they depend on later ones,
/// share the number of a write, or follow rows that cannot be collected yet.
pub const COLLECT_ROWS: usize = 1_000;

/// What one bounded step of collecting did; see [`Replica::collect_step`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Collected {
    /// Changes the step produced.
    pub produced: usize,
    /// Marked rows the step collected.
    pub rows: usize,
    /// Marked rows taken by tries the step gave up and took again, larger, because rows they
    /// took depended on rows past them. Fewer than the marked rows the step took, those it
    /// collected ([`Collected::rows`]) and those among them that wait, so the tries given up cost
    /// no more than the try kept; see [`Replica::collect_step`] for what else a step costs.
    pub abandoned: usize,
    /// Rows written later than those the step took are still to be collected: call
    /// [`Replica::collect_step`] again. False once every row left marked is one the step found
    /// cannot be collected yet, so a caller looping while this holds stops.
    pub more: bool,
    /// The rows the step wrote or removed in bringing rows up to date, as [`Applied::touched`]
    /// lists them: a merge of entities its rows were found to share, a row held back before
    /// that it could write at last, and the like. A row it collected is among them when bringing
    /// rows up to date wrote or removed it, as one a merge gives up; one only collected is not.
    pub touched: Vec<Touched>,
    /// What the step did to the files this replica refers to: empty when no field names files.
    /// A first step of [`Replica::install_step`] reports what it merges, not the files a field
    /// it newly declares already held, which [`Replica::files`] lists.
    pub files: FileChanges,
    /// The rows the step held back whole because a change to them is too large to send; see
    /// [`Replica::with_max_envelope`].
    pub too_large: Vec<TooLarge>,
    /// The rows the step held back whole because they cannot be sent as they are written.
    pub unsendable: Vec<Unsendable>,
}

/// A row that collecting holds back whole, because one of the changes it would make of the
/// row's pending write seals, alone, to an envelope longer than the most
/// [`Replica::with_max_envelope`] allows, so it could never be sent. None of the row's pending
/// changes is put in the outbox: the row stays marked as written, other devices see none of
/// that write, and every later collect looks at it again. Once the application shortens the
/// value, the next collect takes the row whole. Rows that name a new row held so wait with it,
/// as rows naming a row that cannot be collected yet do, and an apply keeps what the application
/// wrote to them as it keeps the held row's write; a row naming one that was sent before is
/// collected as usual. A declaration naming the row is refused ([`Refusal::TooLarge`]), and a
/// merge or a delete from elsewhere that would give the row, or a row waiting with it, up waits,
/// reported in [`Applied::held`], until the write fits; a delete then removes the row. A value a
/// registry upgrade finds in a column it newly declares is held the same way, with the values found
/// in its set of fields that change together, which go with the write that releases it, while the
/// row's other found values are sent as the oldest writes; until the application writes the row
/// again it is sent as found, as the oldest write, once it fits. A write made while capture is
/// suspended counts, as far as the row tells it from the value found ([`Resume`]): one that
/// leaves a value still too large in its place is not told from it, and that value stays found.
/// A later upgrade that draws the value into a set of fields that change together holds the set
/// back with it. A natural row moved to another key is two
/// rows here: the removal at the old key is collected, and only the row at the new key is held.
///
/// While a row is held the database has a write not yet sent, so the device never settles: no
/// file retired anywhere in the library is deleted, and `fongo-sync-client`'s `may_drop`
/// answers no on this device, until the value is shortened.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct TooLarge {
    pub collection: String,
    /// The row's key, as [`Touched::key`] writes keys.
    pub key: String,
    /// The first field, in the registry's order, whose change is too large.
    pub field: String,
    /// The length of the envelope that change seals to alone.
    pub bytes: usize,
    /// The longest envelope allowed.
    pub max: u64,
}

/// A row that collecting holds back whole because a change would carry it otherwise than the
/// application wrote it. It is held as a row too large to send is ([`TooLarge`]): nothing of it
/// is put in the outbox, it stays marked, every later collect looks at it again and reports it,
/// rows naming it while it is new wait with it, and an apply keeps the application's write to
/// it. Every other row is collected and every other change applied as usual. It is sent by the
/// first collect after the application has rewritten the value; a row the application removes
/// instead is no longer reported.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Unsendable {
    pub collection: String,
    /// The key recorded for the row, as [`Touched::key`] writes keys. Where the key itself is
    /// not UTF-8 this shows a replacement character for each byte that is not.
    pub key: String,
    /// The bytes of the key recorded: those of `key`, unless the key is not UTF-8. Two rows
    /// held are two rows where these differ, though `key` reads the same.
    pub key_bytes: Vec<u8>,
    pub why: Unsent,
}

/// Why a row cannot be sent as it is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Unsent {
    /// A synced field of the row holds text that is not UTF-8, which a change carries as UTF-8.
    NotUtf8,
    /// The row is of a collection keyed by its fields, and its key holds text that is not UTF-8.
    KeyNotUtf8,
}

/// Local changes waiting to be sent, oldest first.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct Outbox {
    pub changes: Vec<Change>,
    /// Pass to [`Replica::acknowledge`] once `changes` are safely delivered.
    pub through: i64,
    /// The files `changes` set references to, the ids to claim with them: each value that is a
    /// [`FileRef`](fongo_sync_protocol::FileRef), once, in the order of the changes, of any
    /// field but those a registry this database was installed under declared as naming no
    /// file. Computed from `changes` and what the database recorded, not from this replica's
    /// registry, so a field this registry does not declare, or a collection it lacks, is claimed
    /// as a field naming files would be: claiming more only keeps a file longer.
    ///
    /// It is the set to claim, not a list of files to upload: a device can claim a file it never
    /// held, one a field or collection this registry does not declare names, or one a value
    /// that only looks like a reference names in a field not recorded as plain. Each id claimed
    /// counts toward the server's limit on ids per request.
    pub files: Vec<fongo_sync_protocol::FileRef>,
    /// For each count of changes from the front, from 0 through all of `changes`, whether a cut
    /// there ends a write to a set of fields that change together midway.
    splits: Vec<bool>,
    /// Distance from the end of the returned changes to the first safe cut.
    finishing: usize,
}

impl Outbox {
    /// The longest prefix of at most `n` changes that leaves no set write split, as
    /// [`Replica::continues`] judges with the rest of the outbox in view. Returns zero
    /// when the first write to a set starts at the front and cannot fit. For a shorter
    /// prefix, read again with the smaller limit to get its own `through` and `files`.
    /// Acknowledging this batch's `through` would discard the unsent tail.
    pub fn whole(&self, n: usize) -> usize {
        let n = n.min(self.changes.len());
        (1..=n)
            .rev()
            .find(|&at| !self.splits.get(at).copied().unwrap_or(false))
            .unwrap_or(0)
    }

    /// How many more changes to read to finish any set writes in progress at the end of
    /// this batch. Zero means the batch already ends between writes to sets. Read again
    /// from the same snapshot with the limit increased by this count.
    pub fn finishing(&self) -> usize {
        self.finishing
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct Applied {
    /// Incoming changes that replaced what this replica held.
    pub accepted: usize,
    /// Entities held back because a row they need has not arrived or a constraint refused them.
    /// They are retried on every later apply.
    pub waiting: usize,
    /// The rows this apply wrote or removed, by collection in registry order, then by key. A key
    /// whose entity was removed and whose local id went to another lists both, in that order. A
    /// row given up because its entity was found to be one with another's is listed removed,
    /// and the row kept for the two with it, under the same gid, whether or not the row kept
    /// changed: rows of tables outside the registry ([`Collection::local_dependent`]) and rows
    /// not yet collected that named the one now name the other.
    pub touched: Vec<Touched>,
    /// Fields flagged to report conflicts that were edited here and elsewhere concurrently. Every
    /// collect remembers the base of each local edit to such a field, and every apply compares
    /// the changes it receives with every base remembered until [`Replica::release_bases`]
    /// forgets it, whether or not the edit has been sent. A field of a set that changes together
    /// is reported here only where its set is not reported in `set_conflicts`.
    pub conflicts: Vec<Conflict>,
    /// Sets of fields that change together, one of which reports conflicts, written here and
    /// elsewhere concurrently: each reported once, with every field of the set, where a field of
    /// it would be reported in `conflicts`; see [`SetConflict`].
    pub set_conflicts: Vec<SetConflict>,
    /// The entities counted in `waiting`, by collection and id.
    pub held: Vec<Held>,
    /// Nodes this apply found evidence that two databases write as, by node. Nothing is held
    /// back or refused for it; see [`SharedNode`].
    pub shared: Vec<SharedNode>,
    /// What this apply did to the files this replica refers to, as [`Replica::refers`] counts
    /// them: empty when no field names files.
    pub files: FileChanges,
    /// The rows the collect that begins this apply held back whole because a change to them is
    /// too large to send; see [`Replica::with_max_envelope`].
    pub too_large: Vec<TooLarge>,
    /// The rows that collect held back whole because they cannot be sent as they are written.
    pub unsendable: Vec<Unsendable>,
}

/// Evidence that two databases write as one node: a copied database file, or a backup restored
/// over a database that went on without it. Each issues the clocks the other issues.
///
/// One apply finds it, and reports it once; nothing records it. It finds two kinds:
/// - a change carrying this database's own node that this database did not make: one with a
///   clock later than any this database had issued when the apply began, or one to a field whose
///   writes stay on the entity they were written to (`$deleted`, an alias, an owner field or a
///   natural key's field) that gives the facts something they could not hold had this database
///   made it: the entity's first claim in its collection, an alias, the field's first entry;
/// - two different values written to one field at exactly one clock, of any node.
///
/// A field the registry dates by a stamp ([`Collection::field_stamped`]) gives neither: its clock
/// is not a reading of a replica's clock.
///
/// Both are sound: an honest database that alone holds its node, its clocks and its facts gives
/// neither, whatever it applies again of its own, after a resume, a reinstall (which takes a new
/// node) or an adoption of found rows. A write to any other field can come back to the database
/// that made it on an entity it never wrote: as members of a group die with their owners, a
/// replica moves a write only they held to a member left live, with its value and its clock, and
/// the database that made the write may by then hold it nowhere, or not yet know that the two
/// are one record. Such a move never gives a tie: a database writes one field of two entities at
/// one clock only in an edit of a group, which writes one value to every member, or in completing
/// a set written together, which moves only to a member holding nothing of the set at or past
/// that clock. Which fields stay reads alike under every registry, so what one replica moves no
/// other counts: a field never changes its kind, nor a collection its key, from one registry to
/// the next (an install refuses either where the database recorded the earlier registry, with
/// [`Error::Registry`]), and a replica moves no field its registry does not declare and counts
/// nothing of one.
///
/// Neither is complete. A copy's write that loses to a later clock, or that the other copy's
/// facts already pass, leaves no trace, and so does its write to a field whose writes may move,
/// even to an entity the other copy has never held. A copy is still found when it makes an entity
/// the other has never held, by the entity's `$deleted`, when it writes at a clock the other has
/// not reached, and when both write one field at one clock.
///
/// What an install finds while it replays the changes kept for a collection its registry lacked
/// is not reported: an install returns no report.
///
/// While two databases share a node, the kernel still converges, but it cannot tell their
/// writes apart: both answer [`Made::Here`] and [`Replica::written_here`] for the other's
/// entities and writes, a conflict between their edits is never reported, and writes they make
/// to a set of fields that changes together at one clock can be shown mixed, each field taking
/// the greater value.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SharedNode {
    /// The node.
    pub node: Gid,
    /// Whether it is this database's own: another database writes as this one.
    pub here: bool,
    /// The earliest clock among the evidence this apply found.
    pub clock: Hlc,
}

/// An entity whose row could not be written, a row a merge gave up that another table will not
/// let go of, or a row a merge or a delete from elsewhere would give up while it holds a write
/// back whole, for its size ([`TooLarge`]) or because it cannot be sent as written
/// ([`Unsendable`]), or waits behind one that does; that last waits until the application
/// shortens or rewrites the value, and needs nothing else. When the kernel cannot resolve what
/// holds it back, such as a partial unique index another row already satisfies, the application
/// can read the entity's merged values with [`Replica::merged`], change its own rows, and call
/// [`Replica::apply`] with no changes to try again. [`Replica::made`] and
/// [`Replica::written_here`] let one replica alone make that change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Held {
    pub collection: String,
    pub gid: Gid,
    /// The key of the entity's local row, when it has one.
    pub key: Option<String>,
    /// Why its row cannot be written on this connection, where the kernel can tell; `None` for a
    /// row that waits on anything else, such as a write held back whole.
    pub reason: Option<HeldReason>,
}

/// Why a held entity's row cannot be written on the connection that reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum HeldReason {
    /// Writing a row of the entity's collection binds `needed` variables, and this connection
    /// binds at most `allowed` to a statement (`SQLITE_LIMIT_VARIABLE_NUMBER`), lowered since the
    /// install, which refuses a connection that binds too few. An apply on a connection that binds
    /// enough writes the row.
    VariableLimit { needed: usize, allowed: usize },
}

/// A local edit not yet sent and a remote edit to the same field, neither made after seeing the
/// other. The field's strategy has already chosen between them; the application may combine the
/// two, for instance by a three-way merge of text, and write the result as a new edit. A field of
/// a set that changes together is reported with the rest of its set, once, as a
/// [`SetConflict`], where the apply holds the remote write to the set whole.
///
/// The remote edit is the latest by clock of those made elsewhere that an apply brings, later
/// than the value the local edit replaced and than any reported before for that edit, whatever
/// its value. So a remote edit that sets the field back to `base` is reported, with `remote`
/// equal to `base`. So is the field written again unchanged, by a write to another field of its
/// set or by an upgrade that records a redrawn set again (see [`Collection::together`]); such a
/// report can come even where nobody else edited the field. A three-way merge of `base`,
/// `local` and a `remote` equal to `base` gives `local` back, so these reports are harmless;
/// `remote` equal to `base` is not an error.
///
/// A device that keeps conflicts until it has reported them, as the client's sync does, can
/// report one twice after a crash or a failed sync.
#[derive(Debug, Clone, PartialEq)]
pub struct Conflict {
    pub collection: String,
    pub gid: Gid,
    /// The key of the entity's local row, when it has one.
    pub key: Option<String>,
    pub field: String,
    /// The value both edits were made against, unless the field had none.
    pub base: Option<Value>,
    pub local: Value,
    pub remote: Value,
    /// Whether the field now holds the remote edit rather than the local one.
    pub remote_won: bool,
}

/// A local write to a set of fields that change together ([`Collection::together`]) and a
/// remote write to the same set, neither made after seeing the other: the [`Conflict`]s its
/// fields would report, reported once for the set, with every field of it. The newer write has
/// already won the set as a whole; the application may combine the two and write the result as
/// a new edit.
///
/// It is reported where a field of the set that reports conflicts would report one, and the
/// apply holds the remote write to the set whole, every field of it at one clock: what the
/// latest of the remote changes so paired with the set's fields wrote. Its fields are then not
/// reported in [`Applied::conflicts`]. They are reported there each on its own, as for a field
/// of no set, where the apply holds only part of that write, as where a replica of an earlier
/// version cut the write between two envelopes and they came to two applies, or a replica whose
/// registry draws the set narrower wrote it, or where the local write was collected by an
/// earlier version, which remembered nothing for a field of a set that reports no conflicts.
/// What [`Conflict`] says of a remote value equal to the base holds here too.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct SetConflict {
    pub collection: String,
    pub gid: Gid,
    /// The key of the entity's local row, when it has one.
    pub key: Option<String>,
    /// Every field of the set, in the order the registry declares them, those that report no
    /// conflicts with the rest.
    pub fields: Vec<SetField>,
    /// Whether the set now holds the remote write rather than the local one.
    pub remote_won: bool,
}

/// One field of a [`SetConflict`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct SetField {
    pub field: String,
    /// The value both writes were made against, unless the field had none.
    pub base: Option<Value>,
    pub local: Value,
    pub remote: Value,
}

/// Which replica made an entity, as [`Replica::made`] answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Made {
    /// This replica.
    Here,
    /// Another replica, or one this replica cannot name yet.
    Elsewhere,
    /// No replica: the making that counts is a row found when its collection was first
    /// installed. It is known by a clock with wall time 0, so a making whose clock reads exactly
    /// 0 is taken for one; a making stamped before the epoch may be, since its replica ticks from
    /// 0 and reads 0 only if its clock has never moved past it.
    Adopted,
}

/// What a replica holds, in a form that does not depend on how it is stored, so tests can compare
/// it with what it should hold. Every list is sorted.
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct Inspection {
    /// This replica's id: the node of every clock it issues.
    pub node: Option<Gid>,
    /// The winning entry of each field of each entity, `$deleted` included, as (collection, gid,
    /// field, value, clock).
    pub registers: Vec<(String, Gid, String, Value, Hlc)>,
    /// Each entity known to be one with others, as (collection, gid, canonical gid of its group).
    pub aliases: Vec<(String, Gid, Gid)>,
    /// The entity each row of a minted collection holds, as (collection, key, gid).
    pub ids: Vec<(String, String, Gid)>,
    /// Entities whose rows wait, as (collection, gid).
    pub held: Vec<(String, Gid)>,
    /// Rows a merge gave up that another table still holds, as (collection, key).
    pub leftover: Vec<(String, String)>,
    /// Rows written, or removed, since the last collect, and rows a first install in steps found
    /// and has not adopted yet, as (collection, key).
    pub uncollected: Vec<(String, String)>,
    /// Fields whose value the application kept as this replica's own on resuming, as
    /// (collection, key, field).
    pub pinned: Vec<(String, String, String)>,
}

/// A row an apply wrote or removed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Touched {
    pub collection: String,
    /// The row's key as the JSON array the change-capture triggers record: `[7]` for a minted
    /// row, the key fields in order for a natural one.
    pub key: String,
    pub gid: Gid,
    pub deleted: bool,
}

/// What [`Replica::declare_same`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Declared {
    /// The key of the row that now stands for both, as [`Touched::key`] writes keys: `keep`'s,
    /// unless the call's own first collect found the two one and kept `fold`'s.
    pub kept: String,
    /// The other row's key once it is removed: `fold`'s, or `keep`'s when that collect kept
    /// `fold`'s. `None` when the two were one before the call, or when the row's removal waits on
    /// a table that still holds it; its entity is then in `held`.
    pub removed: Option<String>,
    /// The rows the call wrote or removed, as [`Applied::touched`] lists them.
    pub touched: Vec<Touched>,
    /// Every entity whose rows wait, as [`Applied::held`] lists them.
    pub held: Vec<Held>,
    /// What the call, its first collect included, did to the files this replica refers to.
    pub files: FileChanges,
}

/// The most rounds of writing one operation makes; see [`Replica::step`].
pub(crate) const RETRY_ROUNDS: usize = 8;

/// One database's side of a synced library.
#[derive(Debug, Clone)]
pub struct Replica {
    pub(crate) registry: Registry,
    pub(crate) schema: Schema,
    pub(crate) max_envelope: Option<u64>,
}

/// Whether SQLite can store a change: no text or blob in it is longer than its limit. One that
/// is not is ignored, as `source::admit` ignores a change it cannot keep.
fn storable(change: &Change, limit: usize) -> bool {
    let long = match &change.value {
        Value::Text(t) => t.len(),
        Value::Blob(b) => b.len(),
        _ => 0,
    };
    long.max(change.field.len()).max(change.collection.len()) < limit
}

/// The local edit remembered for a field: what it replaced, if anything, its value and its
/// clock.
fn base_of(
    db: &Db,
    collection: &str,
    gid: Gid,
    field: &str,
) -> Result<Option<(Option<Value>, Value, Hlc)>> {
    let rows = db.query(
        "SELECT base, base_is_ref, local, local_is_ref, local_clock, base_clock
         FROM main.fongo_bases WHERE collection = ?1 AND gid = ?2 AND field = ?3",
        &[
            Value::Text(collection.to_string()),
            Value::Ref(gid),
            Value::Text(field.to_string()),
        ],
    )?;
    let Some(r) = rows.first() else {
        return Ok(None);
    };
    let base = match &r[5] {
        Value::Null => None,
        _ => Some(loaded(&r[0], &r[1])?),
    };
    Ok(Some((base, loaded(&r[2], &r[3])?, as_clock(&r[4])?)))
}

/// Consume the selected row so the change keeps its strings and payload.
fn outboxed(row: Vec<Value>) -> Result<(i64, Change)> {
    let [seq, collection, gid, field, value, kind, clock]: [Value; 7] = row
        .try_into()
        .map_err(|_| Error::Corrupt("expected seven outbox columns".into()))?;
    let (Value::Text(collection), Value::Text(field)) = (collection, field) else {
        return Err(Error::Corrupt("expected text".into()));
    };
    Ok((
        as_int(&seq)?,
        Change {
            collection,
            gid: as_gid(&gid)?,
            field,
            value: decode(Cow::Owned(value), &kind)?,
            clock: as_clock(&clock)?,
        },
    ))
}

/// Whether two changes are of one entity at one clock: of one write, where they write a set.
fn one_write(a: &Change, b: &Change) -> bool {
    a.clock == b.clock && a.gid == b.gid && a.collection == b.collection
}

pub(crate) fn same(a: &Value, b: &Value) -> bool {
    a.total_cmp(b) == Ordering::Equal
}

pub(crate) fn meta_get(db: &Db, key: &str) -> Result<Option<Value>> {
    let rows = db.query(
        "SELECT value FROM main.fongo_meta WHERE key = ?1",
        &[Value::Text(key.into())],
    )?;
    Ok(rows.into_iter().next().and_then(|mut r| r.pop()))
}

pub(crate) fn meta_set(db: &Db, key: &str, value: Value) -> Result<()> {
    debug_assert!(!key.starts_with("app:"), "{key} is left to the application");
    db.exec(
        "INSERT INTO main.fongo_meta (key, value) VALUES (?1, ?2)
         ON CONFLICT (key) DO UPDATE SET value = excluded.value",
        &[Value::Text(key.into()), value],
    )?;
    Ok(())
}

/// The `fongo_meta` key of the longest envelope the server accepts, as
/// [`Replica::record_max_envelope`] records it.
const MAX_ENVELOPE: &str = "max_envelope";

fn recorded_max_envelope(db: &Db) -> Result<Option<u64>> {
    Ok(match meta_get(db, MAX_ENVELOPE)? {
        Some(Value::Int(n)) => Some(u64::try_from(n).unwrap_or(0)),
        _ => None,
    })
}

fn node_of(db: &Db) -> Result<Gid> {
    match meta_get(db, "node")? {
        Some(node) => as_gid(&node),
        None => Err(Error::Corrupt("the replica is not installed".into())),
    }
}

fn now_ms(db: &Db) -> Result<u64> {
    let rows = db.query(&format!("SELECT {NOW}"), &[])?;
    Ok(rows
        .first()
        .and_then(|r| match r[0] {
            Value::Int(ms) => u64::try_from(ms).ok(),
            _ => None,
        })
        .unwrap_or(0))
}

/// How far past the collecting device's wall time a stamp the application writes is kept: a day,
/// which leaves room for devices whose clocks disagree by hours, and for a stamp written in local
/// time, while a stamp written wrong wins for no more than a day of real time.
pub(crate) const STAMP_AHEAD_MS: u64 = 24 * 60 * 60 * 1000;

/// The stamp a stamp field holding `value` keeps, collected at wall time `wall`: an integer from 0
/// to [`STAMP_AHEAD_MS`] past `wall` as it is, one further ahead as that bound; NULL, a negative
/// or other number, text or a blob keeps none.
pub(crate) fn kept_stamp(value: Option<&Value>, wall: u64) -> Option<u64> {
    let Some(&Value::Int(ms)) = value else {
        return None;
    };
    let ms = u64::try_from(ms)
        .ok()?
        .min(wall.saturating_add(STAMP_AHEAD_MS));
    let clock = Hlc {
        wall_ms: ms,
        ..Hlc::zero(Gid([0; 16]))
    };
    clock.encodable().then_some(ms)
}

/// Drops the marks of `collection` that a trigger left, which may stand for writes to another
/// table; those of found rows waiting to be adopted, numbered 0, are the kernel's own and stay.
fn set_aside(db: &Db, collection: &str) -> Result<()> {
    db.exec(
        "DELETE FROM main.fongo_dirty WHERE collection = ?1 AND seq <> 0",
        &[Value::Text(collection.into())],
    )?;
    Ok(())
}

/// Every table any layout of the kernel has made. Names beginning `fongo_` are reserved to the
/// kernel and its client, but only these, the client's, and the capture triggers are touched.
const EVER_MADE: &[&str] = &[
    "fongo_alias",
    "fongo_alias_pairs",
    "fongo_bases",
    "fongo_claims",
    "fongo_deviations",
    "fongo_dirty",
    "fongo_foreign",
    "fongo_found",
    "fongo_held",
    "fongo_ids",
    "fongo_leftover",
    "fongo_meta",
    "fongo_outbox",
    "fongo_pending",
    "fongo_pins",
    "fongo_shadow",
];

/// The prefix of the client's own tables, matched exactly.
const CLIENT: &str = "fongo_client_";

/// The client's table of files appended without their claims: an obligation to the server that
/// outlives the state, so it is never dropped while it holds a row.
const CLIENT_UNCLAIMED: &str = "fongo_client_unclaimed";

/// Whether an object of the schema is one the kernel made: a table of [`EVER_MADE`], one of the
/// client's (with `client`), or a capture trigger, named `fongo_<collection>_ai`, `_au` or `_ad`
/// and marking rows in `fongo_dirty`.
fn made_here(kind: &str, name: &str, sql: &str, client: bool) -> bool {
    match kind {
        "table" => EVER_MADE.contains(&name) || (client && name.starts_with(CLIENT)),
        _ => {
            name.starts_with("fongo_")
                && ["_ai", "_au", "_ad"].iter().any(|s| name.ends_with(s))
                && sql.contains("INTO fongo_dirty")
        }
    }
}

/// The fields of `collection` that registries this database was installed under declared as
/// naming files, and those they declared otherwise. Both records only grow; layouts 3 and 4,
/// which had no file fields, recorded only the last registry's fields.
fn declared_before(db: &Db, collection: &str) -> Result<(BTreeSet<String>, BTreeSet<String>)> {
    let list = |key: String| -> Result<BTreeSet<String>> {
        Ok(match meta_get(db, &key)? {
            Some(Value::Text(names)) => names
                .split(',')
                .filter(|n| !n.is_empty())
                .map(str::to_string)
                .collect(),
            _ => BTreeSet::new(),
        })
    };
    let files = list(format!("files:{collection}"))?;
    let mut other = list(format!("plain:{collection}"))?;
    other.extend(
        list(format!("fields:{collection}"))?
            .into_iter()
            .filter(|f| !files.contains(f)),
    );
    Ok((files, other))
}

/// Marks a row whose found value an upgrade could not send, unless a write marked it already.
/// The image lacks the value, so the next collect finds it as the row's edit and holds the row
/// back for its size; marked as found, the value keeps the adoption clock until the
/// application writes the row again.
fn hold_found(db: &Db, collection: &str, key: &str) -> Result<()> {
    db.exec(
        "INSERT OR IGNORE INTO main.fongo_dirty (collection, key, at, seq) VALUES (?1, ?2, 0, 0)",
        &[Value::Text(collection.into()), Value::Text(key.into())],
    )?;
    Ok(())
}

/// Where `fongo_meta` keeps how each field of `collection` merged under the registries this
/// build installed, apart from its shape: a build that knows the shape and not this reads the
/// shape as it was, and leaves this as it found it.
fn strategies_key(collection: &str) -> String {
    format!("greatest:{collection}")
}

/// The fields of `collection` recorded as merging by greatest value, and those recorded as
/// merging by clock. A field in neither was first declared by a build that records none.
fn strategies(db: &Db, collection: &str) -> Result<[BTreeSet<String>; 2]> {
    let mut out = [BTreeSet::new(), BTreeSet::new()];
    if let Some(Value::Text(lines)) = meta_get(db, &strategies_key(collection))? {
        for (names, into) in lines.split('\n').zip(&mut out) {
            into.extend(
                names
                    .split(',')
                    .filter(|n| !n.is_empty())
                    .map(str::to_string),
            );
        }
    }
    Ok(out)
}

/// Records how each field of `c` merges, keeping what is recorded of fields it lacks.
fn record_strategies(db: &Db, c: &Collection) -> Result<()> {
    let [mut greatest, mut by_clock] = strategies(db, &c.name)?;
    for f in &c.fields {
        match f.strategy {
            Strategy::Max => greatest.insert(f.name.clone()),
            _ => by_clock.insert(f.name.clone()),
        };
    }
    let list = |names: BTreeSet<String>| names.into_iter().collect::<Vec<_>>().join(",");
    meta_set(
        db,
        &strategies_key(&c.name),
        Value::Text(format!("{}\n{}", list(greatest), list(by_clock))),
    )
}

/// What a registry this database was installed under declared of a collection beyond the names
/// of its fields, as `fongo_meta` keeps it under `shape:<collection>`: its key, the kind of each
/// field, and its identities. Nothing is kept of a collection last installed by a build that
/// recorded none.
#[derive(Default, PartialEq)]
struct Shape {
    key: String,
    kinds: BTreeMap<String, String>,
    identities: BTreeSet<String>,
}

impl Shape {
    fn of(c: &Collection) -> Shape {
        let key = match &c.key {
            // A minted key's column may be renamed: its rows are known by their ids.
            Key::Minted { .. } => "M".to_string(),
            Key::Natural { fields } => format!("N\t{}", fields.join(",")),
        };
        let kinds = c
            .fields
            .iter()
            .map(|f| {
                let kind = match &f.kind {
                    Kind::Plain => "P".to_string(),
                    Kind::File => "B".to_string(),
                    Kind::Ref { collection, owned } => {
                        format!("R\t{collection}\t{}", u8::from(*owned))
                    }
                };
                (f.name.clone(), kind)
            })
            .collect();
        let identities = c.identity.iter().map(|set| set.join(",")).collect();
        Shape {
            key,
            kinds,
            identities,
        }
    }

    fn recorded(db: &Db, collection: &str) -> Result<Option<Shape>> {
        let Some(Value::Text(text)) = meta_get(db, &format!("shape:{collection}"))? else {
            return Ok(None);
        };
        let bad = || {
            Error::Corrupt(format!(
                "the recorded shape of `{collection}` does not parse"
            ))
        };
        let mut lines = text.lines();
        let mut shape = Shape {
            key: lines.next().ok_or_else(bad)?.to_string(),
            ..Shape::default()
        };
        for line in lines {
            match line.split_once('\t') {
                Some(("I", set)) => shape.identities.insert(set.to_string()),
                Some(("F", rest)) => {
                    let (name, kind) = rest.split_once('\t').ok_or_else(bad)?;
                    shape
                        .kinds
                        .insert(name.to_string(), kind.to_string())
                        .is_some()
                }
                _ => return Err(bad()),
            };
        }
        Ok(Some(shape))
    }

    fn record(&self, db: &Db, collection: &str) -> Result<()> {
        let mut lines = vec![self.key.clone()];
        lines.extend(
            self.kinds
                .iter()
                .map(|(name, kind)| format!("F\t{name}\t{kind}")),
        );
        lines.extend(self.identities.iter().map(|set| format!("I\t{set}")));
        meta_set(
            db,
            &format!("shape:{collection}"),
            Value::Text(lines.join("\n")),
        )
    }
}

/// Every field, as (collection, field), that a registry this database was installed under
/// declared as naming files.
pub(crate) fn files_ever_declared(db: &Db) -> Result<BTreeSet<(String, String)>> {
    let mut out = BTreeSet::new();
    for r in db.query(
        "SELECT key, value FROM main.fongo_meta WHERE key >= 'files:' AND key < 'files;'",
        &[],
    )? {
        let Some(collection) = as_text(&r[0])?.strip_prefix("files:") else {
            continue;
        };
        if let Value::Text(names) = &r[1] {
            for n in names.split(',').filter(|n| !n.is_empty()) {
                out.insert((collection.to_string(), n.to_string()));
            }
        }
    }
    Ok(out)
}

/// Every field, as (collection, field), that a registry this database was installed under
/// declared as a field naming no file.
fn recorded_plain(db: &Db) -> Result<BTreeSet<(String, String)>> {
    let mut collections = BTreeSet::new();
    for (from, to) in [("plain:", "plain;"), ("fields:", "fields;")] {
        for r in db.query(
            "SELECT key FROM main.fongo_meta WHERE key >= ?1 AND key < ?2",
            &[Value::Text(from.into()), Value::Text(to.into())],
        )? {
            if let Some(c) = as_text(&r[0])?.strip_prefix(from) {
                collections.insert(c.to_string());
            }
        }
    }
    let mut out = BTreeSet::new();
    for c in collections {
        let (_, plain) = declared_before(db, &c)?;
        out.extend(plain.into_iter().map(|f| (c.clone(), f)));
    }
    Ok(out)
}

/// The files that `changes` set references to, once each, in the order the changes give them:
/// every value that is a reference, of any field the database did not record as naming no file.
/// A field no registry this database was installed under declared, and every field of a
/// collection none declared, may name files under some registry, so its references are claimed.
fn files_set(
    plain: &BTreeSet<(String, String)>,
    changes: &[Change],
) -> Vec<fongo_sync_protocol::FileRef> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for change in changes {
        if let Some(file) = crate::registry::file_of(&change.value)
            && !plain.contains(&(change.collection.clone(), change.field.clone()))
            && seen.insert(file.encode())
        {
            out.push(file);
        }
    }
    out
}

/// Refuses where a trigger of the application's has the name of a capture trigger `registry`
/// needs, which creating the kernel's would fail on.
fn capture_names_free(db: &Db, registry: &Registry) -> Result<()> {
    let needed: BTreeSet<String> = registry
        .collections()
        .iter()
        .flat_map(|c| {
            ["_ai", "_au", "_ad", "$moved_au"]
                .map(|s| format!("fongo_{}{s}", c.name).to_lowercase())
        })
        .collect();
    for row in db.query(
        "SELECT name, COALESCE(sql, '') FROM sqlite_master WHERE type = 'trigger' AND name LIKE 'fongo%'",
        &[],
    )? {
        let name = as_text(&row[0])?;
        if needed.contains(&name.to_lowercase())
            && !made_here("trigger", name, as_text(&row[1])?, false)
        {
            return Err(Error::Reserved { name: name.into() });
        }
    }
    Ok(())
}

/// Drops every object of a type the kernel made, its capture triggers or its tables and the
/// client's, and nothing else.
fn drop_kernel(db: &Db, kind: &str) -> Result<()> {
    drop_made(db, kind, |name, sql| made_here(kind, name, sql, true))
}

fn drop_made(db: &Db, kind: &str, made: impl Fn(&str, &str) -> bool) -> Result<()> {
    drop_listed(db, kind, &named_fongo(db, kind)?, made)
}

/// The name and text of every object of type `kind` whose name starts with `fongo`.
fn named_fongo(db: &Db, kind: &str) -> Result<Vec<(String, String)>> {
    let rows = db.query(
        "SELECT name, COALESCE(sql, '') FROM sqlite_master WHERE type = ?1 AND name LIKE 'fongo%'",
        &[Value::Text(kind.into())],
    )?;
    rows.iter()
        .map(|row| Ok((as_text(&row[0])?.to_string(), as_text(&row[1])?.to_string())))
        .collect()
}

/// Drops those of `listed`, objects of type `kind` by name and text, that `made` picks.
fn drop_listed(
    db: &Db,
    kind: &str,
    listed: &[(String, String)],
    made: impl Fn(&str, &str) -> bool,
) -> Result<()> {
    for (name, sql) in listed {
        if name == CLIENT_UNCLAIMED
            && !db
                .query(&format!("SELECT 1 FROM main.{} LIMIT 1", quoted(name)), &[])?
                .is_empty()
        {
            continue;
        }
        if made(name, sql) {
            db.exec(&format!("DROP {kind} IF EXISTS main.{}", quoted(name)), &[])?;
        }
    }
    Ok(())
}

/// Locks the connection and runs `work` on its handle. It pings first: the worker answers only
/// once it has run every earlier command and holds the handle, which it keeps until our unlock
/// arrives, so `lock_handle` cannot find the lock free and leave that unlock behind (see the
/// crate documentation).
pub(crate) async fn with_db<T>(
    conn: &mut SqliteConnection,
    work: impl FnOnce(&Db) -> Result<T>,
) -> Result<T> {
    conn.ping().await?;
    let mut handle = conn.lock_handle().await?;
    // SAFETY: the handle is locked for as long as `db` lives, and nothing else uses it meanwhile.
    let db = unsafe { Db::new(handle.as_raw_handle()) };
    let out = work(&db);
    drop(db);
    out
}

/// Whether the kernel's tables are in the database, at the layout this build uses: `false` when
/// there are none; [`Error::NewerLayout`], [`Error::OlderLayout`] or [`Error::UnknownLayout`] when
/// they are of another layout. A read that writes nothing.
pub async fn installed(conn: &mut SqliteConnection) -> Result<bool> {
    with_db(conn, |db| {
        db.reading(|db| match state(db)? {
            State::Absent => Ok(false),
            other => other.current().map(|_| true),
        })
    })
    .await
}

/// What the kernel's tables in a database are, of whatever layout, as
/// [`Replica::installed_state`] reads them.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Installed {
    /// There are none: `install` installs.
    Absent,
    /// Of the layout this build uses, with capture running.
    Current,
    /// Of the layout this build uses or of an earlier one, with capture stopped: every call that
    /// would collect, merge or put the triggers back refuses with [`Error::Suspended`] until
    /// [`Replica::resume`], which upgrades an earlier layout as it resumes.
    Suspended(Suspension),
    /// Of an earlier layout that `install`, `install_step`, `resume` and `suspend` upgrade in
    /// place, with capture running.
    Older(i64),
    /// Of a later layout than this build knows: every call refuses them.
    Newer(i64),
    /// Of a layout this build neither uses nor upgrades, or recording none: `uninstall` removes
    /// them.
    Unknown(Option<i64>),
    /// Some of them are missing, the record of their layout perhaps among them: `uninstall`
    /// removes the rest.
    Partial,
}

/// Why capture is stopped, as [`Installed::Suspended`] gives it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Suspension {
    /// A suspend is recorded: [`Replica::suspend`] stopped it, as around an application's own
    /// migrations.
    Recorded,
    /// None is recorded, but these collections of the registry lack a capture trigger on their
    /// tables: the application rebuilt a table, or renamed it away, without suspending first, or
    /// a build that recorded no suspension dropped them. Named in name order, so both forms of
    /// `installed_state` give one list.
    CaptureLost(Vec<String>),
}

impl Replica {
    /// What the kernel's tables are, refusing no layout, and whether capture is suspended as
    /// [`Replica::suspended`] finds it: [`installed`] for an application that needs a plain
    /// answer before it installs, upgrades or resumes. A read that writes nothing.
    pub async fn installed_state(&self, conn: &mut SqliteConnection) -> Result<Installed> {
        with_db(conn, |db| {
            db.reading(|db| {
                Ok(installed_as(read(db)?, |kernel| {
                    let mut names: Vec<String> = self
                        .lost(kernel)
                        .into_iter()
                        .map(|idx| self.collection(idx).name.clone())
                        .collect();
                    names.sort();
                    names
                }))
            })
        })
        .await
    }
}

/// [`Replica::installed_state`] without a registry, for an application that asks before it holds
/// one, or often: the same answer, but that [`Suspension::CaptureLost`] names every collection
/// ever adopted that lacks a capture trigger, as the triggers left show it. So it names a
/// collection that the registry last installed leaves out, and misses one whose table was
/// renamed away with its triggers and another made in its place. A read that writes nothing.
pub async fn installed_state(conn: &mut SqliteConnection) -> Result<Installed> {
    with_db(conn, |db| {
        db.reading(|db| Ok(installed_as(read(db)?, Kernel::lost_by_triggers)))
    })
    .await
}

/// What `kernel` is, with the collections whose capture is lost as `lost` finds them while
/// capture runs.
fn installed_as(kernel: Kernel, lost: impl FnOnce(&Kernel) -> Vec<String>) -> Installed {
    let running = matches!(kernel.state, State::Current { .. } | State::Older(_));
    let lost = if running { lost(&kernel) } else { Vec::new() };
    match kernel.state {
        _ if running && kernel.flagged => Installed::Suspended(Suspension::Recorded),
        _ if !lost.is_empty() => Installed::Suspended(Suspension::CaptureLost(lost)),
        State::Absent => Installed::Absent,
        State::Current { .. } => Installed::Current,
        State::Older(found) => Installed::Older(found),
        State::Newer(found) => Installed::Newer(found),
        State::Unknown(found) => Installed::Unknown(found),
        State::Partial => Installed::Partial,
    }
}

/// A local row: what the kernel last knew of it.
pub(crate) struct Mapped {
    pub gid: Gid,
    pub image: Row,
    pub doomed: bool,
}

pub(crate) fn mapping(db: &Db, collection: &str, key: &str) -> Result<Option<Mapped>> {
    let rows = db.query(
        "SELECT gid, image, doomed FROM main.fongo_ids WHERE collection = ?1 AND key = ?2",
        &[Value::Text(collection.into()), Value::Text(key.into())],
    )?;
    let Some(r) = rows.into_iter().next() else {
        return Ok(None);
    };
    Ok(Some(Mapped {
        gid: as_gid(&r[0])?,
        image: match &r[1] {
            Value::Blob(bytes) => image::decode(bytes)?,
            _ => return Err(Error::Corrupt("an image is not a blob".into())),
        },
        doomed: r[2] == Value::Int(1),
    }))
}

/// The keys of the rows that stand for `gid`, with whether a merge gave each up.
pub(crate) fn rows_of(db: &Db, collection: &str, gid: Gid) -> Result<Vec<(String, bool)>> {
    let mut rows = db
        .query(
            "SELECT key, doomed FROM main.fongo_ids INDEXED BY fongo_ids_gid
              WHERE collection = ?1 AND gid = ?2",
            &[Value::Text(collection.into()), Value::Ref(gid)],
        )?
        .iter()
        .map(|r| Ok((as_text(&r[0])?.to_string(), r[1] == Value::Int(1))))
        .collect::<Result<Vec<_>>>()?;
    rows.sort();
    Ok(rows)
}

/// Changes recorded, and the entities whose rows they may change.
type Recorded = (Vec<Change>, BTreeSet<(String, Gid)>);

/// Each kept entry of each field of each entity, as an inspection reads them.
type Kept = BTreeMap<(String, Gid), BTreeMap<String, Vec<(Value, Hlc)>>>;

/// State of one operation.
pub(crate) struct Ctx<'d> {
    pub db: &'d Db,
    pub clock: Clock,
    pub node: Gid,
    pub wall: u64,
    pub produced: usize,
    pub accepted: usize,
    /// Rows written or removed, by collection, key and entity: when first reported, and whether
    /// last removed.
    pub touched: BTreeMap<(usize, String, Gid), (usize, bool)>,
    /// What local edits to fields that report conflicts replaced.
    pub bases: Vec<Base>,
    /// Marked rows collected.
    pub collected: usize,
    /// Marked rows taken by tries of a bounded step that were given up.
    pub abandoned: usize,
    /// While a bounded step brings rows up to date, what it reached.
    pub watch: Option<Watch>,
    /// A step adopting found rows from their records: what it writes to a row the application
    /// has written since, it writes only to fields the application left as the image holds them.
    pub adopting: bool,
    /// An install's own step: each row found at a first install takes the adoption counter of
    /// its place among them, as recording them gives it, whether or not it waits.
    pub installing: bool,
    /// The last clock this database had issued when the operation began.
    pub issued: Hlc,
    /// Nodes two databases write as, each with the earliest clock that shows it.
    pub shared: BTreeMap<Gid, Hlc>,
    /// The row, by collection and key, to keep for its entity where a merge leaves it more than
    /// one.
    pub keep: Option<(usize, String)>,
    /// What the operation does to the files referred to, when it reports that.
    pub files: Option<FileWatch>,
    /// Rows collecting held back whole for a change too large to send.
    pub too_large: Vec<TooLarge>,
    /// Rows collecting held back whole because they cannot be sent as written.
    pub unsendable: Vec<Unsendable>,
    /// Rows collecting left waiting behind a row it held back whole, by collection and key.
    pub behind: Vec<(String, String)>,
    /// Writes an install recorded for rows it adopts fields or sets of, to be merged with what
    /// its collect finds, so that each goes to a member live once that collect's deletions and
    /// moves are taken.
    pub recorded: Vec<Change>,
    /// Whether `sqlite_sequence` was there when first asked. An application's `AUTOINCREMENT`
    /// table creates it along with itself, so the answer holds for the rest of the operation.
    pub sequence: Option<bool>,
}

/// A bounded try watches the entities a merge may change and the rows settle looked at.
/// For a key used only as a written reference, only a possible change of entity matters.
#[derive(Default)]
pub(crate) struct Watch {
    pub entities: BTreeSet<(String, Gid)>,
    keys: BTreeMap<(String, String), KeyWatch>,
}

enum KeyWatch {
    AnyEdit,
    Reference(usize),
}

impl Watch {
    /// A written reference depends only on the target's identity. Never weaken a watch
    /// already taken on the row itself or on a reference in the previous image.
    pub(crate) fn reference(&mut self, idx: usize, collection: &str, key: &str) {
        self.keys
            .entry((collection.to_string(), key.to_string()))
            .or_insert(KeyWatch::Reference(idx));
    }
}

/// What a try of a bounded step changed in its [`Ctx`], to put back when the try is undone.
struct Saved {
    clock: Clock,
    produced: usize,
    collected: usize,
    accepted: usize,
    touched: BTreeMap<(usize, String, Gid), (usize, bool)>,
    bases: usize,
    too_large: usize,
    unsendable: usize,
    behind: usize,
    recorded: Vec<Change>,
}

pub(crate) struct Base {
    pub collection: String,
    pub gid: Gid,
    pub key: String,
    pub base: Option<(Value, Hlc)>,
    pub change: Change,
}

impl<'d> Ctx<'d> {
    pub(crate) fn begin(db: &'d Db) -> Result<Ctx<'d>> {
        let node = node_of(db)?;
        let clock = match meta_get(db, "clock")? {
            Some(clock) => Clock::resume(as_clock(&clock)?),
            None => Clock::new(node),
        };
        meta_set(db, "applying", Value::Int(1))?;
        Ok(Ctx {
            db,
            issued: clock.last(),
            shared: BTreeMap::new(),
            clock,
            node,
            wall: now_ms(db)?,
            produced: 0,
            accepted: 0,
            touched: BTreeMap::new(),
            bases: Vec::new(),
            collected: 0,
            abandoned: 0,
            watch: None,
            adopting: false,
            installing: false,
            keep: None,
            files: None,
            too_large: Vec::new(),
            unsendable: Vec::new(),
            behind: Vec::new(),
            recorded: Vec::new(),
            sequence: None,
        })
    }

    /// The rows held back for their size, once each, by collection and key.
    pub(crate) fn too_large(&self) -> Vec<TooLarge> {
        let mut out: Vec<TooLarge> = Vec::new();
        for t in &self.too_large {
            if !out
                .iter()
                .any(|o| o.collection == t.collection && o.key == t.key)
            {
                out.push(t.clone());
            }
        }
        out.sort_by(|a, b| (&a.collection, &a.key).cmp(&(&b.collection, &b.key)));
        out
    }

    /// The rows held back because they cannot be sent as written, once each, by collection and
    /// the bytes of the key.
    pub(crate) fn unsendable(&self) -> Vec<Unsendable> {
        let mut out: Vec<Unsendable> = Vec::new();
        for u in &self.unsendable {
            if !out
                .iter()
                .any(|o| o.collection == u.collection && o.key_bytes == u.key_bytes)
            {
                out.push(u.clone());
            }
        }
        out.sort_by(|a, b| {
            (&a.collection, &a.key, &a.key_bytes).cmp(&(&b.collection, &b.key, &b.key_bytes))
        });
        out
    }

    /// Whether collecting held back the row at `key` for its size.
    pub(crate) fn held_for_size(&self, collection: &str, key: &str) -> bool {
        self.too_large
            .iter()
            .any(|t| t.collection == collection && t.key == key)
    }

    /// Whether collecting held back the row at `key` whole.
    pub(crate) fn held_whole(&self, collection: &str, key: &str) -> bool {
        self.held_for_size(collection, key)
            || self
                .unsendable
                .iter()
                .any(|u| u.collection == collection && u.key_bytes == key.as_bytes())
    }

    /// Notes that collecting left the row at `key` waiting behind a row it held back whole.
    pub(crate) fn waits_behind(&mut self, collection: &str, key: &str) {
        self.behind.push((collection.to_string(), key.to_string()));
    }

    /// Whether the row at `key` holds a write back that an apply must keep: held back whole, or
    /// waiting behind such a row.
    pub(crate) fn keeps_write(&self, collection: &str, key: &str) -> bool {
        self.held_whole(collection, key)
            || self.behind.iter().any(|(c, k)| c == collection && k == key)
    }

    fn save(&self) -> Saved {
        Saved {
            clock: self.clock.clone(),
            produced: self.produced,
            collected: self.collected,
            accepted: self.accepted,
            touched: self.touched.clone(),
            bases: self.bases.len(),
            too_large: self.too_large.len(),
            unsendable: self.unsendable.len(),
            behind: self.behind.len(),
            recorded: self.recorded.clone(),
        }
    }

    fn restore(&mut self, saved: Saved) {
        self.clock = saved.clock;
        self.produced = saved.produced;
        self.collected = saved.collected;
        self.accepted = saved.accepted;
        self.touched = saved.touched;
        self.bases.truncate(saved.bases);
        self.too_large.truncate(saved.too_large);
        self.unsendable.truncate(saved.unsendable);
        self.behind.truncate(saved.behind);
        self.recorded = saved.recorded;
        self.watch = None;
    }

    /// Notes a row a bounded step looked at.
    pub(crate) fn looked_at(&mut self, collection: &str, key: &str) {
        if let Some(watch) = &mut self.watch {
            watch
                .keys
                .insert((collection.to_string(), key.to_string()), KeyWatch::AnyEdit);
        }
    }

    pub(crate) fn finish(&self) -> Result<()> {
        meta_set(self.db, "clock", Value::Text(self.clock.last().encode()))?;
        meta_set(self.db, "applying", Value::Int(0))
    }

    /// The clock of a write found in a row that predates the kernel: older than any a replica
    /// issues, so it fills a gap and never overwrites.
    pub(crate) fn adoption_clock(&mut self) -> Result<Hlc> {
        let seq = match meta_get(self.db, "adopted_seq")? {
            Some(Value::Int(seq)) => u32::try_from(seq).unwrap_or(u32::MAX),
            _ => 0,
        }
        .saturating_add(1);
        meta_set(self.db, "adopted_seq", Value::Int(i64::from(seq)))?;
        Ok(Hlc {
            wall_ms: 0,
            counter: seq,
            node: self.node,
        })
    }

    /// Whether this database may have issued `clock` of its own node: a reading no later than
    /// its clock's last when the operation began, or an adoption clock it has given out, which
    /// does not move its clock. Read only for a clock past the last, so an operation that meets
    /// none pays nothing.
    fn had_issued(&self, clock: &Hlc) -> Result<bool> {
        if *clock <= self.issued {
            return Ok(true);
        }
        if clock.wall_ms != 0 {
            return Ok(false);
        }
        let adopted = match meta_get(self.db, "adopted_seq")? {
            Some(Value::Int(seq)) => u32::try_from(seq).unwrap_or(u32::MAX),
            _ => 0,
        };
        Ok(clock.counter <= adopted)
    }

    /// Notes evidence that two databases write as the node of `clock`.
    fn shared_at(&mut self, clock: Hlc) {
        let earliest = self.shared.entry(clock.node).or_insert(clock);
        *earliest = (*earliest).min(clock);
    }

    /// The least reading of this replica's node later than `latest` that it may issue, which
    /// the clock then observes so that no later reading equals it. Past a write at wall 0, whose
    /// counters number adoptions, that is the first reading of wall 1, so that a counter from
    /// elsewhere never moves this replica's own numbering. `None` past the last millisecond the
    /// clock observes.
    pub(crate) fn successor(&mut self, latest: Hlc) -> Option<Hlc> {
        let (wall_ms, counter) = if latest.wall_ms == 0 {
            (1, 0)
        } else {
            match latest.counter.checked_add(1) {
                Some(counter) => (latest.wall_ms, counter),
                None => (latest.wall_ms.saturating_add(1), 0),
            }
        };
        let next = Hlc {
            wall_ms,
            counter,
            node: self.node,
        };
        let room = Hlc {
            wall_ms: wall_ms.saturating_add(1),
            ..next
        };
        if !room.encodable() {
            return None;
        }
        self.clock.observe(&next);
        Some(next)
    }

    pub(crate) fn touch(&mut self, idx: usize, key: &str, gid: Gid, deleted: bool) {
        let first = self.touched.len();
        self.touched
            .entry((idx, key.to_string(), gid))
            .or_insert((first, deleted))
            .1 = deleted;
    }
}

impl Replica {
    pub fn new(registry: Registry) -> Replica {
        let schema = registry.model_schema();
        Replica {
            registry,
            schema,
            max_envelope: None,
        }
    }

    /// This replica, with every collect it makes holding back whole each row whose pending
    /// write includes a change that seals, alone, to an envelope longer than `max` bytes, as
    /// [`fongo_sync_protocol::sealed_len`] counts it, a value a registry upgrade finds in a column
    /// it newly declares included. Every collect, by any replica, also holds
    /// rows back by the limit recorded in the database ([`Replica::record_max_envelope`]), and
    /// takes the smaller of the two. With `None`, the default, this replica sets no limit of its
    /// own. An application that knows its server's limit before it first syncs, as at a first
    /// install over rows already in its tables, gives it here. The first collect by such a
    /// replica (its install's included) on a database that records no limit yet records this
    /// one, so that a collect by a replica opened later without it, before any sync records the
    /// server's, holds rows back by it too.
    pub fn with_max_envelope(mut self, max: Option<u64>) -> Replica {
        self.max_envelope = max;
        self
    }

    /// The longest envelope a change may seal to that this replica sets; see
    /// [`Replica::with_max_envelope`].
    pub fn max_envelope(&self) -> Option<u64> {
        self.max_envelope
    }

    /// Records in the database that the server it syncs through accepts envelopes of at most
    /// `max` bytes, or, with `None`, states no limit. From then on every collect on this
    /// database, by any replica and in any operation (an install, a first install over rows
    /// already in the tables, a resume, a suspend, a collect or a step of one, an apply, a
    /// declaration), holds back whole each row whose pending write includes a change that seals,
    /// alone, to a longer envelope ([`TooLarge`]), taking the smaller of this and the replica's
    /// own [`Replica::with_max_envelope`], a value a registry upgrade finds in a column it newly
    /// declares included. Kept in the kernel's tables, it lasts across opens
    /// until recorded again; uninstalling forgets it. `fongo-sync-client`'s sync records the
    /// server's limit as it begins, before it collects anything. Returns whether the record
    /// changed; a record already right is only read, taking no write lock. Refused, changing
    /// nothing, unless the kernel is installed, of this build's layout.
    ///
    /// A change collected before the limit was recorded, or before it was lowered, is already in
    /// the outbox and stays there; see `fongo-sync-client`'s `ChangeTooLarge`.
    pub async fn record_max_envelope(
        &self,
        conn: &mut SqliteConnection,
        max: Option<u64>,
    ) -> Result<bool> {
        // Read first, so that a record already right takes no write lock.
        if self.recorded_max_envelope(conn).await? == max {
            return Ok(false);
        }
        with_db(conn, |db| {
            db.atomically_writing(|db| {
                state(db)?.current()?;
                if recorded_max_envelope(db)? == max {
                    return Ok(false);
                }
                match max {
                    Some(max) => meta_set(
                        db,
                        MAX_ENVELOPE,
                        Value::Int(i64::try_from(max).unwrap_or(i64::MAX)),
                    )?,
                    None => meta_set(db, MAX_ENVELOPE, Value::Null)?,
                }
                Ok(true)
            })
        })
        .await
    }

    /// The limit [`Replica::record_max_envelope`] recorded, `None` if none is.
    pub async fn recorded_max_envelope(&self, conn: &mut SqliteConnection) -> Result<Option<u64>> {
        with_db(conn, |db| {
            db.reading(|db| {
                state(db)?.current()?;
                recorded_max_envelope(db)
            })
        })
        .await
    }

    /// The longest envelope a collect lets a change seal to: the smaller of this replica's and
    /// the database's limits. Where the database records none yet, this replica's is recorded,
    /// so that a collect by a replica opened later without it still holds rows back by it.
    pub(crate) fn envelope_limit(&self, db: &Db) -> Result<Option<u64>> {
        if let Some(own) = self.max_envelope
            && meta_get(db, MAX_ENVELOPE)?.is_none()
        {
            meta_set(
                db,
                MAX_ENVELOPE,
                Value::Int(i64::try_from(own).unwrap_or(i64::MAX)),
            )?;
        }
        Ok(match (self.max_envelope, recorded_max_envelope(db)?) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        })
    }

    pub fn registry(&self) -> &Registry {
        &self.registry
    }

    /// Whether the changes `before` end inside one write to a set of fields that change
    /// together ([`Collection::together`]) that `after` goes on with: the last of `before` and
    /// the first of `after` are of one entity at one clock, and each side of the cut, among its
    /// changes to that entity at that clock, writes a field of one set. A write to a set records
    /// every field of it at one clock, and no stamped field is in a set, so such a write is one
    /// entity's changes at one clock. For a collection this registry lacks, whose sets this
    /// replica cannot tell, any two changes of one entity at one clock are taken for one write.
    ///
    /// `fongo-sync-client` seals no envelope that ends where this answers yes, unless one write
    /// alone is longer than the server accepts, and holds what it receives together a while
    /// longer where it does.
    pub fn continues(&self, before: &[Change], after: &[Change]) -> bool {
        let (Some(last), Some(first)) = (before.last(), after.first()) else {
            return false;
        };
        if !one_write(last, first) {
            return false;
        }
        let Some(c) = self
            .registry
            .index(&last.collection)
            .map(|i| self.collection(i))
        else {
            return true;
        };
        let behind: BTreeSet<usize> = before
            .iter()
            .rev()
            .take_while(|ch| one_write(ch, last))
            .filter_map(|ch| c.together_of(&ch.field))
            .collect();
        !behind.is_empty()
            && after
                .iter()
                .take_while(|ch| one_write(ch, first))
                .filter_map(|ch| c.together_of(&ch.field))
                .any(|s| behind.contains(&s))
    }

    /// Whether a receiver holding `held` holds `next` with it, as one write to a set goes on
    /// across them: [`Replica::continues`], or `held` ends inside a set write
    /// ([`Replica::ends_inside_set`]) and `next` begins with more of that write, though first with
    /// a field of no set, which a write to a set and to other fields interleaves. A sender that
    /// cuts every change apart puts such a field alone in an envelope between the set's parts.
    pub fn write_goes_on(&self, held: &[Change], next: &[Change]) -> bool {
        if self.continues(held, next) {
            return true;
        }
        let (Some(last), Some(first)) = (held.last(), next.first()) else {
            return false;
        };
        one_write(last, first) && self.ends_inside_set(held)
    }

    /// Whether `changes` end inside a write to a set of fields that change together as this
    /// registry draws it: their last changes of one entity at one clock write some field of a
    /// set but not every field of it. False for a collection this registry lacks.
    pub fn ends_inside_set(&self, changes: &[Change]) -> bool {
        let Some(last) = changes.last() else {
            return false;
        };
        let Some(c) = self
            .registry
            .index(&last.collection)
            .map(|i| self.collection(i))
        else {
            return false;
        };
        let run: Vec<&Change> = changes
            .iter()
            .rev()
            .take_while(|ch| one_write(ch, last))
            .collect();
        let sets: BTreeSet<usize> = run
            .iter()
            .filter_map(|ch| c.together_of(&ch.field))
            .collect();
        sets.into_iter().any(|s| {
            c.together[s].iter().any(|f| {
                !run.iter()
                    .any(|ch| ch.field == *f || noted(&ch.field) == Some(f.as_str()))
            })
        })
    }

    pub(crate) fn evaluator(&self) -> Evaluator<'_> {
        Evaluator::new(&self.schema).expect("a registry's schema passes its check")
    }

    pub(crate) fn collection(&self, idx: usize) -> &Collection {
        &self.registry.collections()[idx]
    }

    /// Whether no replica moves `change` off the entity it was written to
    /// ([`fongo_sync_core::model::Collection::stays`]).
    fn stays(&self, change: &Change) -> bool {
        self.schema
            .collection(&change.collection)
            .is_some_and(|c| c.stays(&change.field))
    }

    /// Whether the registry dates writes to `change`'s field by a stamp
    /// ([`Collection::field_stamped`]): its clock is then not a reading of any replica's clock.
    pub(crate) fn stamped(&self, change: &Change) -> bool {
        self.registry
            .index(&change.collection)
            .map(|idx| self.collection(idx))
            .and_then(|c| c.fields.iter().find(|f| f.name == change.field))
            .is_some_and(|f| f.stamp.is_some())
    }

    /// Dates each of `changes`, recorded from `row` of collection `c`, to a field `c` stamps by the
    /// stamp the row holds, keeping the counter and node of its clock; one with no stamp kept as
    /// adopted rows are, at its own clock where that is an adoption clock already. A change to a
    /// stamp itself takes the stamp kept of it, so that what the stamp holds and what it dates
    /// agree on every replica. A stamp is kept against the device's wall time at the row's last
    /// write, `written`, so that collecting the row whole, in steps or later keeps it alike; where
    /// the row has no time of writing (0), as rows an install adopts, against the wall time for
    /// the operation. Never against the clock's reading, which a change dated ahead moves on: a
    /// replica that takes a kept stamp for a reading would otherwise carry the bound a day further
    /// with each write it relays. Only where the wall time reads 0 is the reading taken; see
    /// [`kept_stamp`].
    pub(crate) fn date_by_stamps(
        &self,
        cx: &mut Ctx,
        c: &Collection,
        row: &Row,
        written: u64,
        changes: &mut [Change],
    ) -> Result<()> {
        if c.fields.iter().all(|f| f.stamp.is_none()) {
            return Ok(());
        }
        let last = cx.clock.last().wall_ms;
        let mut adopted = None;
        for change in changes.iter_mut() {
            let wall = match (written, cx.wall, change.clock.wall_ms) {
                (0, 0, 0) => last,
                (0, 0, reading) => reading,
                (0, wall, _) => wall,
                (written, ..) => written,
            };
            if c.fields
                .iter()
                .any(|f| f.stamp.as_deref() == Some(change.field.as_str()))
            {
                change.value = kept_stamp(Some(&change.value), wall)
                    .and_then(|ms| i64::try_from(ms).ok())
                    .map_or(Value::Null, Value::Int);
            }
            let Some(stamp) = c
                .fields
                .iter()
                .find(|f| f.name == change.field)
                .and_then(|f| f.stamp.as_ref())
            else {
                continue;
            };
            change.clock = match kept_stamp(row.get(stamp), wall) {
                Some(wall_ms) => Hlc {
                    wall_ms,
                    ..change.clock
                },
                None if change.clock.wall_ms == 0 => change.clock,
                None => match adopted {
                    Some(clock) => clock,
                    None => *adopted.insert(cx.adoption_clock()?),
                },
            };
        }
        Ok(())
    }

    /// The (collection, field) pairs that refer to rows of collection `idx`.
    pub(crate) fn referring(&self, idx: usize) -> Vec<(usize, String)> {
        let name = &self.collection(idx).name;
        let mut out = Vec::new();
        for (i, c) in self.registry.collections().iter().enumerate() {
            for f in &c.fields {
                if matches!(&f.kind, Kind::Ref { collection, .. } if collection == name) {
                    out.push((i, f.name.clone()));
                }
            }
        }
        out
    }

    /// The collection a reference field names, if it is one.
    pub(crate) fn target_of(&self, c: &Collection, field: &str) -> Option<usize> {
        c.fields
            .iter()
            .find(|f| f.name == field)
            .and_then(|f| match &f.kind {
                Kind::Ref { collection, .. } => self.registry.index(collection),
                Kind::Plain | Kind::File => None,
            })
    }

    /// Appends a change this replica made to the outbox.
    pub(crate) fn send(&self, cx: &mut Ctx, change: &Change) -> Result<()> {
        let (value, kind) = stored(&change.value);
        cx.db.exec(
            "INSERT INTO main.fongo_outbox (collection, gid, field, value, is_ref, clock)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            &[
                Value::Text(change.collection.clone()),
                Value::Ref(change.gid),
                Value::Text(change.field.clone()),
                value,
                kind,
                Value::Text(change.clock.encode()),
            ],
        )?;
        cx.produced += 1;
        Ok(())
    }

    /// Merges a batch into the facts: this replica's own, which it also sends, or one from
    /// elsewhere. Returns the entities whose rows may change, asked of the facts before the merge.
    pub(crate) fn merge(
        &self,
        cx: &mut Ctx,
        changes: &[Change],
        local: bool,
    ) -> Result<BTreeSet<(String, Gid)>> {
        Ok(self
            .merge_unless(cx, changes, local, None)?
            .unwrap_or_default())
    }

    /// [`Replica::merge`], unless an entity the changes affect has a row marked past `place`:
    /// then nothing is merged, and the latest such row's place is returned.
    pub(crate) fn merge_unless(
        &self,
        cx: &mut Ctx,
        changes: &[Change],
        local: bool,
        place: Option<&Place>,
    ) -> Result<std::result::Result<BTreeSet<(String, Gid)>, Place>> {
        let limit = cx.db.length_limit();
        let fits = |c: &&Change| storable(c, limit);
        let kept: Vec<Change>;
        let changes = if changes.iter().all(|c| fits(&c)) {
            changes
        } else {
            kept = changes.iter().filter(fits).cloned().collect();
            &kept
        };
        if changes.is_empty() {
            return Ok(Ok(BTreeSet::new()));
        }
        let ev = self.evaluator();
        let facts = Facts { db: cx.db };
        let affected = ev.affected(&facts, changes);
        cx.db.check()?;
        if let Some(place) = place {
            let named = Watch {
                entities: match &affected {
                    Ok(set) => set.clone(),
                    Err(_) => ev.everything(&facts),
                },
                keys: BTreeMap::new(),
            };
            if let Some(past) = self.marked_beyond(cx.db, &named, place)? {
                return Ok(Err(past));
            }
        }
        for change in changes {
            let Some(fact) = admit(&self.schema, change) else {
                continue;
            };
            self.saw_brought(cx, change)?;
            let kept = facts.keep(&fact)?;
            if let Some(replaced) = &kept.replaced {
                self.saw_replaced(cx, change, replaced);
            }
            if local {
                continue;
            }
            if kept.changed {
                cx.accepted += 1;
            }
            if (kept.tied || (kept.new && change.clock.node == cx.node && self.stays(change)))
                && !self.stamped(change)
            {
                cx.shared_at(change.clock);
            }
        }
        if local {
            for change in changes {
                self.send(cx, change)?;
            }
        }
        let set = match affected {
            Ok(set) => set,
            Err(_) => ev.everything(&facts),
        };
        cx.db.check()?;
        Ok(Ok(set))
    }

    /// Collects local edits, merges `incoming`, and brings every row the core names to its
    /// target. With `take`, collects only about that many of the rows marked, the earliest
    /// written, and returns whether later ones are still marked; see [`Replica::bounded`].
    fn step(
        &self,
        cx: &mut Ctx,
        incoming: &[Change],
        mut set: BTreeSet<(String, Gid)>,
        take: Option<usize>,
    ) -> Result<bool> {
        rekey::remark(cx.db, self)?;
        cx.collected += self.adopt_as_recorded(cx)?;
        if adopt::recorded(cx.db)? {
            // Found rows are adopted before anything written since: a step adopts the next
            // batches; a whole collect or an apply adopts every one first.
            if let Some(want) = take {
                debug_assert!(incoming.is_empty());
                if !set.is_empty() {
                    self.settle(cx, set)?;
                }
                cx.collected += self.adopt(cx, Some(want.max(1)))?;
                return Ok(adopt::recorded(cx.db)? || marked_past_start(cx.db)?);
            }
            cx.collected += self.adopt(cx, None)?;
        }
        if let Some(want) = take {
            debug_assert!(incoming.is_empty());
            return self.bounded(cx, set, want.max(1));
        }
        if let Edits::Recorded(more, rows) = self.collect_edits(cx, None, &mut Minted::new())? {
            set.extend(more);
            cx.collected += rows;
        }
        let limit = cx.db.length_limit();
        for change in incoming {
            // A stamp is the application's, not a reading of any replica's clock.
            let stamped = self.stamped(change);
            if !stamped && change.clock.node == cx.node && !cx.had_issued(&change.clock)? {
                cx.shared_at(change.clock);
            }
            if self.registry.index(&change.collection).is_none()
                && change.clock.encodable()
                && storable(change, limit)
            {
                self.keep_foreign(cx, change)?;
            }
            if !stamped && admit(&self.schema, change).is_some() {
                cx.clock.observe(&change.clock);
            }
        }
        let (moved, _) = self.rehomed(&Facts { db: cx.db }, incoming);
        set.extend(self.merge(cx, incoming, false)?);
        set.extend(self.merge(cx, &moved, true)?);
        self.settle(cx, set)?;
        Ok(false)
    }

    /// Keeps a change to a collection this registry lacks, for a registry that has it: one value
    /// at each clock of a field, the greater of two that share one, as both strategies would keep
    /// them, but never one `admit` drops in place of one it keeps. Where a registry that has the
    /// collection keeps more than one, a key field of a natural collection or `$alias`, the
    /// smaller of two well-formed values at one clock is lost until it is delivered again. Two
    /// values at one clock come from two databases writing as one node, or from a crafted change.
    fn keep_foreign(&self, cx: &mut Ctx, change: &Change) -> Result<()> {
        let (value, kind) = stored(&change.value);
        let row = [
            Value::Text(change.collection.clone()),
            Value::Ref(change.gid),
            Value::Text(change.field.clone()),
            Value::Text(change.clock.encode()),
            value,
            kind,
        ];
        if cx.db.exec(
            "INSERT OR IGNORE INTO main.fongo_foreign (collection, gid, field, clock, value, is_ref)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            &row,
        )? > 0
        {
            return Ok(());
        }
        let held = cx.db.query(
            "SELECT value, is_ref FROM main.fongo_foreign
              WHERE collection = ?1 AND gid = ?2 AND field = ?3 AND clock = ?4",
            &row[..4],
        )?;
        let Some(r) = held.first() else {
            return Ok(());
        };
        let kept = Change {
            value: loaded(&r[0], &r[1])?,
            ..change.clone()
        };
        // A value `admit` will drop must not displace one it keeps: the registry that has the
        // collection ignores the first and keeps the second.
        let order = well_formed(change)
            .cmp(&well_formed(&kept))
            .then(change.value.total_cmp(&kept.value));
        if order != Ordering::Equal && well_formed(change) && well_formed(&kept) {
            cx.shared_at(change.clock);
        }
        if order == Ordering::Greater {
            cx.db.exec(
                "UPDATE main.fongo_foreign SET value = ?5, is_ref = ?6
                  WHERE collection = ?1 AND gid = ?2 AND field = ?3 AND clock = ?4",
                &row,
            )?;
        }
        Ok(())
    }

    /// Brings every row of `set`'s entities to its target.
    pub(crate) fn settle(&self, cx: &mut Ctx, set: BTreeSet<(String, Gid)>) -> Result<()> {
        // A write a table refuses for a constraint the plan does not know of, such as a unique
        // column outside any identity, may succeed once others are written: what waits is tried
        // again while a round writes anything, up to a bound. What still waits then is tried by
        // the next operation.
        let mut wrote = self.reconcile(cx, set)?;
        for _ in 1..RETRY_ROUNDS {
            if wrote == 0
                || cx
                    .db
                    .query("SELECT 1 FROM main.fongo_held LIMIT 1", &[])?
                    .is_empty()
            {
                break;
            }
            wrote = self.reconcile(cx, BTreeSet::new())?;
        }
        Ok(())
    }

    /// A step that collects a prefix of the marked rows, in the order they were last written,
    /// of about `want` rows, as a collect made just after the prefix's last write would.
    /// Collecting the rest later must record what collecting everything at once would have, so
    /// the step leaves the rows marked past its prefix, and all that collecting them reads, as
    /// they were. That holds when no row marked past the prefix is one collecting the prefix
    /// reads and could find changed (a row it names, or one naming a row it gives a new entity),
    /// one standing for an entity the prefix's changes affect, or one standing for a member of a
    /// group the step evaluated, or that it looked at, in bringing rows up to date, or one
    /// standing for an entity whose facts decided which member of a group an edit the prefix
    /// records goes to. A prefix that
    /// breaks this is undone and grown until it holds, at worst to every marked row; one always
    /// takes every row found at a first install. Returns whether rows are still marked past it.
    fn bounded(&self, cx: &mut Ctx, set: BTreeSet<(String, Gid)>, want: usize) -> Result<bool> {
        let db = cx.db;
        // Rows found when their collection was first installed are collected together: a write
        // to one before it is collected would make it the application's edit.
        let mut through = self.closed(db, last_adopted(db)?, want)?;
        let wall = cx.wall;
        let start = cx.collected;
        let mut minted = Minted::new();
        loop {
            let Some(place) = through.clone() else {
                cx.wall = wall;
                if let Edits::Recorded(more, rows) = self.collect_edits(cx, None, &mut minted)? {
                    cx.collected += rows;
                    let mut set = set;
                    set.extend(more);
                    self.settle(cx, set)?;
                }
                return Ok(false);
            };
            let saved = cx.save();
            // As a collect made just after the prefix's last write: rows written later that it
            // leaves are stamped after anything it records, as they would be after that collect.
            // A row marked with no time of writing, as found rows are, leaves the wall time as
            // it is: stamps are kept against it.
            let last = written_at(db, &place)?.map_or(wall, |at| u64::try_from(at).unwrap_or(0));
            cx.wall = if last == 0 { wall } else { wall.min(last) };
            db.exec("SAVEPOINT fongo_step", &[])?;
            let need = match self.collect_edits(cx, Some(&place), &mut minted)? {
                Edits::Beyond(past) => Some(past),
                Edits::Recorded(more, rows) => {
                    cx.collected += rows;
                    let mut set = set.clone();
                    set.extend(more);
                    cx.watch = Some(Watch::default());
                    self.settle(cx, set)?;
                    let watch = cx.watch.take().unwrap_or_default();
                    self.marked_beyond(db, &watch, &place)?
                }
            };
            let Some(need) = need else {
                db.exec("RELEASE fongo_step", &[])?;
                cx.wall = wall;
                let taken = cx.collected - start;
                let past = marked_past(db, &place)?;
                // What the prefix left marked waits, as it would after a collect. The step goes
                // on, as a collect after this one would, until it has taken what was asked and at
                // least as many rows as wait ahead of them, so that reading those again costs no
                // more than the rows it takes.
                let waiting = usize::try_from(marked_through(db, &Some(place.clone()))?)
                    .unwrap_or(usize::MAX);
                let enough = want.max(waiting);
                if taken >= enough || !past {
                    return Ok(past);
                }
                through = self.closed(db, Some(place), waiting.saturating_add(enough - taken))?;
                continue;
            };
            db.exec("ROLLBACK TO fongo_step", &[])?;
            db.exec("RELEASE fongo_step", &[])?;
            cx.restore(saved);
            // At least twice as many rows each time, and every row once that is more than half
            // of them, so the rows of the tries given up come to fewer than the step takes.
            let rows = marked_through(db, &Some(place.clone()))?;
            cx.abandoned += usize::try_from(rows).unwrap_or(0);
            through = self.closed(
                db,
                Some(need.max(place)),
                usize::try_from(rows.saturating_mul(2)).unwrap_or(usize::MAX),
            )?;
            if through.is_some()
                && marked_through(db, &through)?.saturating_mul(2) > marked_through(db, &None)?
            {
                through = None;
            }
        }
    }

    /// The latest mark past `place` that requires the bounded try to grow.
    pub(crate) fn marked_beyond(
        &self,
        db: &Db,
        watch: &Watch,
        place: &Place,
    ) -> Result<Option<Place>> {
        let mut beyond: Option<Place> = None;
        let mut see = |found: Place| {
            if found > *place && beyond.as_ref().is_none_or(|b| *b < found) {
                beyond = Some(found);
            }
        };
        for (collection, gid) in &watch.entities {
            for r in db.query(
                "SELECT d.seq, d.key FROM main.fongo_ids AS i INDEXED BY fongo_ids_gid
                   JOIN main.fongo_dirty AS d ON d.collection = i.collection AND d.key = i.key
                  WHERE i.collection = ?1 AND i.gid = ?2",
                &[Value::Text(collection.clone()), Value::Ref(*gid)],
            )? {
                see((
                    as_int(&r[0])?,
                    collection.clone(),
                    as_text(&r[1])?.to_string(),
                ));
            }
        }
        for ((collection, key), kind) in &watch.keys {
            let Some((seq, gone)) = marked_at(db, collection, key)? else {
                continue;
            };
            let found = (seq, collection.clone(), key.clone());
            if let KeyWatch::Reference(idx) = kind
                && (found <= *place
                    || !crate::collect::may_change_entity(db, self.collection(*idx), key, gone)?)
            {
                continue;
            }
            see(found);
        }
        Ok(beyond)
    }

    /// Creates the sync tables and the triggers that notice local writes. Safe to run at every
    /// open. Rows that existed before a collection was first installed are queued as the oldest
    /// possible writes, so they fill gaps in a library but never overwrite it. Refuses a
    /// registry whose tables lack a column it names, or whose natural key columns accept NULL,
    /// and kernel tables of a layout it cannot upgrade, which [`Replica::uninstall`] removes;
    /// layouts 3 to 6 are upgraded in place. Where there are no kernel tables, the client's own
    /// tables (named `fongo_client_...`) are removed first: they describe a state that is gone.
    /// Refuses with [`Error::Suspended`] while capture is
    /// suspended: only [`Replica::resume`] puts the triggers back then, having compared the
    /// tables with what the kernel last saw of them. An install whose registry narrows a set of
    /// fields that change together, or removes one, writes every row of that collection again,
    /// which for a hundred thousand rows takes seconds with the write lock held (see
    /// [`Collection::together`]).
    ///
    /// It drops what it did to the files referred to; [`Replica::install_reported`] reports it.
    pub async fn install(&self, conn: &mut SqliteConnection) -> Result<()> {
        self.install_reported(conn).await.map(drop)
    }

    /// [`Replica::install`], reporting what it did as [`Replica::install_step`] does, with
    /// [`Collected::more`] false.
    pub async fn install_reported(&self, conn: &mut SqliteConnection) -> Result<Collected> {
        with_db(conn, |db| {
            db.atomically_writing(|db| self.install_in(db, None, None))
        })
        .await
    }

    /// [`Replica::install`] and a first step of [`Replica::collect_step`], in one transaction. What
    /// it adopts of the registry for collections installed before (new fields, sets now written
    /// together, sets narrowed, whose collections' rows are all written again), and every row that
    /// brings up to date, is done whole in this first step, as `install` does it; records an
    /// install under another registry left waiting are first adopted whole, under the registry they
    /// were recorded with, as by that install. The rows found in the tables of a collection
    /// installed for the first time are recorded, with their values as they stand, and later steps
    /// adopt them from the records; what the application writes to them meanwhile is collected once
    /// every record is adopted, as an edit made after a whole install. Recording reads every found
    /// row in this one transaction. Where rows written before this install are still to be
    /// collected, or an earlier install's records still wait, the found rows are instead adopted
    /// whole by the next step. A collect or an apply made while records wait adopts the rest first,
    /// whole: a caller that wants the lock held briefly takes steps until [`Collected::more`] is
    /// false before it applies anything. The adoptions are the changes a whole install would send,
    /// with the same gids and clocks, but in the outbox in the order of their batches rather than
    /// of their collections and keys. The design is set out with the kernel's tables, in
    /// `store.rs`.
    pub async fn install_step(
        &self,
        conn: &mut SqliteConnection,
        rows: usize,
    ) -> Result<Collected> {
        with_db(conn, |db| {
            db.atomically_writing(|db| self.install_in(db, None, Some(rows)))
        })
        .await
    }

    /// With `resuming`, marks the rows written while suspended before the step that brings rows
    /// to their targets, which would otherwise overwrite those writes unrecorded. With `take`,
    /// the step is bounded.
    fn install_in(
        &self,
        db: &Db,
        resuming: Option<Resume>,
        take: Option<usize>,
    ) -> Result<Collected> {
        // Only a resume compares the tables whose capture was off with the images; an install
        // would put the triggers back over rows written meanwhile, unrecorded.
        let kernel = read(db)?;
        let lost = self.lost(&kernel);
        let untrusted = self.untrusted(&kernel);
        let resuming = match kernel.state {
            State::Current { suspended: true } => Some((resuming.ok_or(Error::Suspended)?, None)),
            State::Current { suspended: false } | State::Older(_) if !lost.is_empty() => {
                Some((resuming.ok_or(Error::Suspended)?, Some(lost)))
            }
            State::Current { suspended: false } | State::Absent | State::Older(_) => None,
            other => {
                other.current()?;
                None
            }
        };
        capture_names_free(db, &self.registry)?;
        tables::check(db, &self.registry)?;
        if kernel.state != State::Absent {
            self.kinds_kept(db)?;
        }
        // The client's tables, left without the kernel's, describe a state that is gone.
        if kernel.state == State::Absent {
            drop_made(db, "table", |name, _| name.starts_with(CLIENT))?;
        }
        self.lay_tables(db, kernel.state)?;
        db.exec(
            "INSERT OR IGNORE INTO main.fongo_meta (key, value) VALUES ('node', randomblob(16))",
            &[],
        )?;
        tables::columns(db, &self.registry)?;
        rekey::remark(db, self)?;
        self.fill_pins(db, true)?;
        // Only the triggers this build lays refuse a blob in a natural key: under others, an
        // earlier build's, one may have been written. A resume looks at the tables it compares.
        // The triggers are read once, for this and to drop them: each read is a pass over the
        // whole schema.
        let triggers = named_fongo(db, "trigger")?;
        let texts = triggers.iter().map(|(_, sql)| sql.as_str()).collect();
        let mut unguarded = BTreeSet::new();
        for (idx, c) in self.registry.collections().iter().enumerate() {
            let compared = match &resuming {
                Some((_, None)) => true,
                Some((_, Some(only))) => only.contains(&idx),
                None => false,
            };
            if matches!(c.key, Key::Natural { .. }) && !compared && !tables::laid(&texts, c) {
                unguarded.insert(idx);
            }
        }
        drop_listed(db, "trigger", &triggers, |name, sql| {
            made_here("trigger", name, sql, true)
        })?;
        for c in self.registry.collections() {
            for sql in tables::triggers(c) {
                db.exec(&sql, &[])?;
            }
        }
        let mut cx = Ctx::begin(db)?;
        self.watch_files(&mut cx)?;
        let mut set = BTreeSet::new();
        let mut adopted = Vec::new();
        cx.collected += self.adopt_as_recorded(&mut cx)?;
        // An install in steps records the rows it finds, unless rows written before it are still
        // to be collected: a whole install collects those with what it finds.
        // Nor while an earlier install's records wait: its batches are ordered among themselves.
        let record = take.is_some()
            && db
                .query("SELECT 1 FROM main.fongo_dirty LIMIT 1", &[])?
                .is_empty()
            && !adopt::recorded(db)?;
        let mut to_record = Vec::new();
        let mut fresh = BTreeSet::new();
        for (idx, c) in self.registry.collections().iter().enumerate() {
            let names: Vec<&str> = c.fields.iter().map(|f| f.name.as_str()).collect();
            let fields = Value::Text(names.join(","));
            let together: Vec<String> = c.together.iter().map(|set| set.join("+")).collect();
            let together = Value::Text(together.join(","));
            let known = format!("fields:{}", c.name);
            let sets = format!("together:{}", c.name);
            let adoption = format!("adopted:{}", c.name);
            let (mut files, mut other) = declared_before(db, &c.name)?;
            for f in &c.fields {
                match f.kind {
                    Kind::File => files.insert(f.name.clone()),
                    _ => other.insert(f.name.clone()),
                };
            }
            for (key, names) in [("files", files), ("plain", other)] {
                let names: Vec<String> = names.into_iter().collect();
                meta_set(
                    db,
                    &format!("{key}:{}", c.name),
                    Value::Text(names.join(",")),
                )?;
            }
            let was_known = meta_get(db, &known)?;
            let was_together = meta_get(db, &sets)?;
            meta_set(db, &known, fields)?;
            meta_set(db, &sets, together.clone())?;
            let was_shape = Shape::recorded(db, &c.name)?;
            let mut shape = Shape::of(c);
            if let Some(was) = &was_shape {
                for (name, kind) in &was.kinds {
                    shape
                        .kinds
                        .entry(name.clone())
                        .or_insert_with(|| kind.clone());
                }
            }
            if was_shape.as_ref() != Some(&shape) {
                shape.record(db, &c.name)?;
            }
            record_strategies(db, c)?;
            if meta_get(db, &adoption)?.is_none() {
                tables::no_blob_in_key(db, c)?;
                fresh.insert(idx);
            } else if unguarded.contains(&idx) {
                tables::no_blob_in_key(db, c)?;
            }
            if meta_get(db, &adoption)?.is_none() && record {
                to_record.push(idx);
                meta_set(db, &adoption, Value::Int(1))?;
                continue;
            }
            if meta_get(db, &adoption)?.is_none() {
                db.exec(
                    &format!(
                        "INSERT OR IGNORE INTO main.fongo_dirty (collection, key, at, seq)
                         SELECT ?1, {}, 0, 0 FROM {}",
                        tables::key_json(c, ""),
                        main_table(&c.table)
                    ),
                    &[Value::Text(c.name.clone())],
                )?;
                meta_set(db, &adoption, Value::Int(1))?;
                continue;
            }
            let mut added = Vec::new();
            for f in &c.fields {
                let new = match &was_known {
                    Some(Value::Text(held)) => !held.split(',').any(|h| h == f.name),
                    // A database installed before fields were recorded knew those it holds
                    // values for; any other is new to it.
                    _ => db
                        .query(
                            "SELECT 1 FROM main.fongo_shadow WHERE collection = ?1 AND field = ?2 LIMIT 1",
                            &[Value::Text(c.name.clone()), Value::Text(f.name.clone())],
                        )?
                        .is_empty(),
                };
                if new {
                    added.push(f.name.clone());
                }
            }
            if !added.is_empty() {
                let (changes, more) = self.adopt_fields(&mut cx, idx, &added)?;
                adopted.extend(changes);
                set.extend(more);
            }
            let old: Option<Vec<BTreeSet<&str>>> = match &was_together {
                Some(Value::Text(was)) => Some(
                    was.split(',')
                        .filter(|s| !s.is_empty())
                        .map(|s| s.split('+').collect())
                        .collect(),
                ),
                _ => None,
            };
            let within =
                |set: &BTreeSet<&str>, of: &[String]| set.iter().all(|f| of.iter().any(|g| g == f));
            let drawn: Vec<usize> = match &old {
                Some(old) => (0..c.together.len())
                    .filter(|&s| {
                        !old.iter()
                            .any(|o| c.together[s].iter().all(|f| o.contains(f.as_str())))
                    })
                    .collect(),
                None => (0..c.together.len()).collect(),
            };
            if !drawn.is_empty() {
                let (changes, more) = self.complete_sets(&mut cx, idx, &drawn, &added)?;
                adopted.extend(changes);
                set.extend(more);
            }
            // A field that leaves a set shows its own latest write that the merge still holds,
            // where the wider set showed it NULL: the rows are written again from the merge.
            let parted = old
                .as_ref()
                .is_some_and(|old| old.iter().any(|o| !c.together.iter().any(|s| within(o, s))));
            // Rows that already share an identity declared since the last install are one
            // entity only once something reconciles them. A database that recorded no shape
            // does not say which identities it knew, so all count as declared since.
            let joined = match &was_shape {
                Some(was) => !shape.identities.is_subset(&was.identities),
                None => !shape.identities.is_empty(),
            };
            if parted || joined {
                for r in db.query(
                    "SELECT gid FROM main.fongo_ids WHERE collection = ?1",
                    &[Value::Text(c.name.clone())],
                )? {
                    set.insert((c.name.clone(), as_gid(&r[0])?));
                }
            }
        }
        cx.recorded = adopted;
        let mut foreign = Vec::new();
        for c in self.registry.collections() {
            let at = [Value::Text(c.name.clone())];
            let start = foreign.len();
            for r in db.query(
                "SELECT gid, field, value, is_ref, clock FROM main.fongo_foreign WHERE collection = ?1",
                &at,
            )? {
                foreign.push(Change {
                    collection: c.name.clone(),
                    gid: as_gid(&r[0])?,
                    field: as_text(&r[1])?.to_string(),
                    value: loaded(&r[2], &r[3])?,
                    clock: as_clock(&r[4])?,
                });
            }
            for change in &foreign[start..] {
                self.saw_brought(&mut cx, change)?;
            }
            db.exec("DELETE FROM main.fongo_foreign WHERE collection = ?1", &at)?;
        }
        for change in &foreign {
            if !self.stamped(change) && admit(&self.schema, change).is_some() {
                cx.clock.observe(&change.clock);
            }
        }
        set.extend(self.merge(&mut cx, &foreign, false)?);
        if let Some((how, only)) = resuming {
            // What was written while suspended is told apart from images, so every found row
            // gets one first.
            cx.collected += self.adopt(&mut cx, None)?;
            self.resume_in(db, how, only.as_ref(), &untrusted, &fresh)?;
            db.exec(
                "DELETE FROM main.fongo_meta WHERE key = ?1",
                &[Value::Text(SUSPENDED.into())],
            )?;
        }
        self.record_found(db, &to_record)?;
        cx.installing = true;
        let more = self.step(&mut cx, &[], set, take)?;
        cx.installing = false;
        // A step that adopted found rows collected nothing, so nothing took the recorded writes.
        if !cx.recorded.is_empty() {
            let set = self.merge_recorded(&mut cx)?;
            self.settle(&mut cx, set)?;
        }
        let files = self.file_changes(&mut cx)?;
        cx.finish()?;
        Ok(Collected {
            produced: cx.produced,
            rows: cx.collected,
            abandoned: cx.abandoned,
            more,
            too_large: cx.too_large(),
            unsendable: cx.unsendable(),
            touched: self.touched_rows(cx.touched),
            files,
        })
    }

    /// Lays the kernel's tables at [`LAYOUT`], upgrading an older layout in place.
    fn lay_tables(&self, db: &Db, state: State) -> Result<()> {
        if matches!(state, State::Older(_)) {
            self.show_pins(db)?;
            number_marks(db)?;
        }
        for sql in TABLES {
            db.exec(sql, &[])?;
        }
        if matches!(state, State::Older(_)) {
            rekey::upgraded(db)?;
        }
        count_past_marks(db)?;
        meta_set(db, "layout", Value::Int(LAYOUT))
    }

    /// Refuses a registry that declares as naming files a field a registry this database was
    /// installed under declared otherwise, or the reverse, and one that lacks a field such a
    /// registry declared for a collection it declares, unless it retires it.
    fn kinds_kept(&self, db: &Db) -> Result<()> {
        for c in self.registry.collections() {
            let (files, other) = declared_before(db, &c.name)?;
            if let Some(field) = files.iter().chain(&other).find(|name| {
                !c.fields.iter().any(|f| &f.name == *name) && !self.registry.retired(&c.name, name)
            }) {
                return Err(Error::NewerRegistry {
                    collection: c.name.clone(),
                    field: field.clone(),
                });
            }
            for f in &c.fields {
                let names_files = matches!(f.kind, Kind::File);
                let was = if names_files { &other } else { &files };
                if was.contains(&f.name) {
                    return Err(Error::FileKind {
                        collection: c.name.clone(),
                        field: f.name.clone(),
                        names_files,
                    });
                }
            }
            let [greatest, by_clock] = strategies(db, &c.name)?;
            if let Some(f) = c.fields.iter().find(|f| match f.strategy {
                Strategy::Max => by_clock.contains(&f.name),
                _ => greatest.contains(&f.name),
            }) {
                return Err(Error::Registry(format!(
                    "`{}.{}` merged otherwise, by clock or by greatest value, under a registry this database was installed under; a replica that dropped the value that lost cannot give it back, so use a new field",
                    c.name, f.name
                )));
            }
            let Some(was) = Shape::recorded(db, &c.name)? else {
                continue;
            };
            let now = Shape::of(c);
            if was.key != now.key {
                return Err(Error::Registry(format!(
                    "the key of `{}` is not the one a registry this database was installed under declared; the rows it holds are known by that key, so a collection's key never changes",
                    c.name
                )));
            }
            if let Some((field, _)) = now
                .kinds
                .iter()
                .find(|(name, kind)| was.kinds.get(*name).is_some_and(|w| w != *kind))
            {
                return Err(Error::Registry(format!(
                    "`{}.{field}` was declared otherwise by a registry this database was installed under; a field never becomes or stops being a reference, changes the collection it refers to, or starts or stops owning its row, so use a new field",
                    c.name
                )));
            }
        }
        Ok(())
    }

    /// Gives the pins of an older layout the column layout 5 added, and records that it is still
    /// to be filled from the rows.
    fn show_pins(&self, db: &Db) -> Result<()> {
        let columns = db.query(
            "SELECT name FROM main.pragma_table_info('fongo_pins', 'main')",
            &[],
        )?;
        if columns.is_empty() || columns.iter().any(|r| r[0] == Value::Text("shown".into())) {
            return Ok(());
        }
        db.exec("ALTER TABLE main.fongo_pins ADD COLUMN shown", &[])?;
        meta_set(db, PINS_UNSHOWN, Value::Int(1))
    }

    /// While an upgrade's record says the pins are still to be shown, fills each pin's `shown`
    /// with the value its field holds in its row, reading only that column, and only where the
    /// registry's table holds it and the key's columns: a suspend fills them before the
    /// application's migration, whose tables may not match the registry yet. With `whole`, the
    /// tables are known to match the registry, and the record is cleared.
    fn fill_pins(&self, db: &Db, whole: bool) -> Result<()> {
        if meta_get(db, PINS_UNSHOWN)?.is_none() {
            return Ok(());
        }
        for r in db.query("SELECT collection, key, field FROM main.fongo_pins", &[])? {
            let (name, key, field) = (as_text(&r[0])?, as_text(&r[1])?, as_text(&r[2])?);
            let Some(idx) = self.registry.index(name) else {
                continue;
            };
            let mut pinned = self.collection(idx).clone();
            pinned.fields.retain(|f| f.name == field);
            let mut present = BTreeSet::new();
            for c in db.query(
                "SELECT name FROM main.pragma_table_info(?1, 'main')",
                &[Value::Text(pinned.table.clone())],
            )? {
                present.insert(as_text(&c[0])?.to_string());
            }
            let keyed = match &pinned.key {
                Key::Minted { column } => present.contains(column),
                Key::Natural { fields } => fields.iter().all(|f| present.contains(f)),
            };
            if pinned.fields.is_empty() || !keyed || !present.contains(field) {
                continue;
            }
            if let Some(row) = read_row(db, &pinned, key)?
                && let Some(value) = row.get(field)
            {
                db.exec(
                    "UPDATE main.fongo_pins SET shown = ?4 WHERE collection = ?1 AND key = ?2 AND field = ?3",
                    &[r[0].clone(), r[1].clone(), r[2].clone(), stored(value).0],
                )?;
            }
        }
        if whole {
            db.exec(
                "DELETE FROM main.fongo_meta WHERE key = ?1",
                &[Value::Text(PINS_UNSHOWN.into())],
            )?;
        }
        Ok(())
    }

    /// Records the values rows hold for fields new to an adopted collection, as the oldest
    /// possible writes, so they fill gaps but never overwrite what any replica wrote. Entities
    /// that hold values for those fields from elsewhere are brought up to date too. A value too
    /// large to send is left out of the row's image and the row marked as found ([`hold_found`]).
    fn adopt_fields(&self, cx: &mut Ctx, idx: usize, added: &[String]) -> Result<Recorded> {
        let c = self.collection(idx);
        let db = cx.db;
        let ev = self.evaluator();
        let facts = Facts { db };
        let max = self.envelope_limit(db)?;
        let mut changes = Vec::new();
        let mut set = BTreeSet::new();
        let mapped = db.query(
            "SELECT key, gid FROM main.fongo_ids WHERE collection = ?1",
            &[Value::Text(c.name.clone())],
        )?;
        for r in mapped {
            let key = as_text(&r[0])?.to_string();
            let gid = as_gid(&r[1])?;
            let altered = db.altered();
            let (Some(row), Some(mut m)) = (read_row(db, c, &key)?, mapping(db, &c.name, &key)?)
            else {
                continue;
            };
            if db.altered() != altered {
                self.leave_marked(db, &c.name, &key)?;
                continue;
            }
            let mut found = Vec::new();
            let mut grouped = false;
            let mut held = false;
            for f in added {
                let value = row.get(f).cloned().unwrap_or(Value::Null);
                m.image.insert(f.clone(), value.clone());
                if value == Value::Null {
                    continue;
                }
                // A field in a set is recorded with its set, never alone.
                if c.together_of(f).is_some() {
                    grouped = true;
                    continue;
                }
                let edit = FieldEdit::Set(f.clone(), self.shared(db, c, f, &value)?);
                if self
                    .too_large_of(&c.name, &key, std::slice::from_ref(&edit), max)
                    .is_some()
                {
                    m.image.insert(f.clone(), Value::Null);
                    held = true;
                } else {
                    found.push(edit);
                }
            }
            self.write_image(db, &c.name, &key, &m.image)?;
            if held {
                hold_found(db, &c.name, &key)?;
            }
            if grouped {
                set.insert((c.name.clone(), gid));
            }
            if found.is_empty() {
                continue;
            }
            let Ok(target) = ev.target(&facts, &c.name, gid) else {
                continue;
            };
            let clock = cx.adoption_clock()?;
            let mut recorded =
                plan::record(&self.schema, &c.name, &found, Some(&target), None, clock);
            self.date_by_stamps(cx, c, &row, 0, &mut recorded)?;
            changes.extend(recorded);
            set.insert((c.name.clone(), gid));
        }
        for f in added {
            for r in db.query(
                "SELECT DISTINCT gid FROM main.fongo_shadow WHERE collection = ?1 AND field = ?2",
                &[Value::Text(c.name.clone()), Value::Text(f.clone())],
            )? {
                set.insert((c.name.clone(), as_gid(&r[0])?));
            }
        }
        db.check()?;
        Ok((changes, set))
    }

    /// After the sets `drawn` of fields that change together are drawn anew, writes made before
    /// hold only some fields of such a set, so it would not show whole. Each group whose set is
    /// not whole records it again with what its registers hold, and for a field the registry has
    /// just `added` that no register holds, what the row holds. The clock is the one just past
    /// the set's latest write on this replica, carrying this replica's node, so an edit made
    /// elsewhere and not yet here still wins unless it was made in that write's millisecond;
    /// a set no register holds anything of takes the adoption clock. Values a row holds back or
    /// an edit not yet collected are never sent: the edit is collected afterwards, as an edit.
    ///
    /// A field neither a register nor the row holds a value of is left out of what is recorded and
    /// noted ([`fongo_sync_core::unseen`]): an older value of it may be on its way. Where the set
    /// is otherwise whole, the note goes alone. A set taken from the row alone is the combination
    /// the row holds, its NULLs included.
    fn complete_sets(
        &self,
        cx: &mut Ctx,
        idx: usize,
        drawn: &[usize],
        added: &[String],
    ) -> Result<Recorded> {
        let c = self.collection(idx);
        let db = cx.db;
        let ev = self.evaluator();
        let facts = Facts { db };
        let max = self.envelope_limit(db)?;
        let mut changes = Vec::new();
        let mut set = BTreeSet::new();
        let mut done = BTreeSet::new();
        let mapped = db.query(
            "SELECT key, gid FROM main.fongo_ids WHERE collection = ?1 ORDER BY key",
            &[Value::Text(c.name.clone())],
        )?;
        for r in mapped {
            let key = as_text(&r[0])?.to_string();
            let gid = as_gid(&r[1])?;
            let altered = db.altered();
            let Some(row) = read_row(db, c, &key)? else {
                continue;
            };
            if db.altered() != altered {
                self.leave_marked(db, &c.name, &key)?;
                continue;
            }
            let Ok(target) = ev.target(&facts, &c.name, gid) else {
                continue;
            };
            // Two rows standing for one group would record two values at one clock.
            if !done.insert(target.canonical) {
                continue;
            }
            let members = if target.live.is_empty() {
                target.members.clone()
            } else {
                target.live.clone()
            };
            // A value an earlier upgrade holds back is still found: the set takes it from the row,
            // as a field just added, and waits with it rather than recording NULL over it.
            let waiting = match marked_at(db, &c.name, &key)? {
                Some((0, false)) => mapping(db, &c.name, &key)?.map(|m| m.image),
                _ => None,
            };
            let found_here = |f: &String| {
                added.contains(f)
                    || waiting.as_ref().is_some_and(|image| {
                        image.get(f).is_none_or(|v| *v == Value::Null)
                            && row.get(f).is_some_and(|v| *v != Value::Null)
                    })
            };
            for &s in drawn {
                let fields = &c.together[s];
                let mut found = Vec::new();
                let mut latest: Option<Hlc> = None;
                let mut whole = true;
                let mut fills = false;
                let mut from_row = Vec::new();
                let mut missing = Vec::new();
                for f in fields {
                    let held = facts.register(&self.schema, &c.name, &members, f)?;
                    let unheld = held.is_none();
                    let value = match held {
                        Some((value, clock)) => {
                            whole &= latest.is_none_or(|l| l == clock);
                            latest = Some(latest.map_or(clock, |l| l.max(clock)));
                            value
                        }
                        None if found_here(f) => {
                            let value = row.get(f).cloned().unwrap_or(Value::Null);
                            if value != Value::Null {
                                from_row.push(f.clone());
                            }
                            self.shared(db, c, f, &value)?
                        }
                        None => Value::Null,
                    };
                    fills |= unheld && value != Value::Null;
                    if unheld && value == Value::Null {
                        missing.push(f.clone());
                    }
                    found.push(FieldEdit::Set(f.clone(), value));
                }
                let empty = found
                    .iter()
                    .all(|e| matches!(e, FieldEdit::Set(_, Value::Null)));
                // A NULL recorded past writes of the set would beat an older value of the field
                // still on its way. A set taken from the row alone has no such writes.
                if latest.is_none() {
                    missing.clear();
                }
                found.retain(|e| !matches!(e, FieldEdit::Set(f, _) if missing.contains(f)));
                if (empty && (whole || missing.is_empty())) || (whole && !fills) {
                    // Nothing to record, but an older value yet to arrive would be hidden.
                    let Some(latest) = latest.filter(|_| !missing.is_empty()) else {
                        continue;
                    };
                    let said = Value::Text(latest.encode());
                    let mut lacking = Vec::new();
                    for f in &missing {
                        let held = facts.register(&self.schema, &c.name, &members, &unseen(f))?;
                        if held.is_none_or(|(v, _)| v != said) {
                            lacking.push(f);
                        }
                    }
                    if !lacking.is_empty()
                        && let Some(clock) = cx.successor(latest)
                    {
                        for f in lacking {
                            changes.extend(
                                members.iter().map(|&m| note(&c.name, m, f, latest, clock)),
                            );
                        }
                        set.insert((c.name.clone(), gid));
                    }
                    continue;
                }
                // Only a write with a found value can wait: one of values already sent is
                // recorded, as before the limit was known. The whole set waits in the row, or a
                // settle would show the set's latest write over the values sent with it.
                if !from_row.is_empty()
                    && self.too_large_of(&c.name, &key, &found, max).is_some()
                    && let Some(mut m) = mapping(db, &c.name, &key)?
                {
                    for f in fields {
                        if row.get(f).is_some_and(|v| *v != Value::Null) {
                            m.image.insert(f.clone(), Value::Null);
                        }
                    }
                    self.write_image(db, &c.name, &key, &m.image)?;
                    hold_found(db, &c.name, &key)?;
                    continue;
                }
                let clock = match latest {
                    None => cx.adoption_clock()?,
                    Some(latest) => match cx.successor(latest) {
                        Some(clock) => clock,
                        None => continue,
                    },
                };
                for f in &missing {
                    changes.extend(members.iter().map(|&m| note(&c.name, m, f, clock, clock)));
                }
                changes.extend(plan::record(
                    &self.schema,
                    &c.name,
                    &found,
                    Some(&target),
                    None,
                    clock,
                ));
                set.insert((c.name.clone(), gid));
            }
        }
        db.check()?;
        Ok((changes, set))
    }

    /// The fields of a row marked as found that hold back the value an upgrade found, as far as
    /// the row tells: each too large to send, alone or with its set of fields that change
    /// together. Nothing records the value found, so a value written in its place that is still
    /// too large counts as the one found, and one that fits by now, as after the limit rose,
    /// counts as written.
    fn held_found(
        &self,
        db: &Db,
        c: &Collection,
        key: &str,
        row: &Row,
    ) -> Result<BTreeSet<String>> {
        let max = self.envelope_limit(db)?;
        let set = |f: &str| FieldEdit::Set(f.to_string(), row[f].clone());
        let mut held = BTreeSet::new();
        for f in &c.fields {
            let name = f.name.as_str();
            if row[name] == Value::Null {
                continue;
            }
            let edits: Vec<FieldEdit> = match c.together_of(name) {
                Some(s) => c.together[s].iter().map(|g| set(g)).collect(),
                None => vec![set(name)],
            };
            if self.too_large_of(&c.name, key, &edits, max).is_some() {
                held.insert(f.name.clone());
            }
        }
        Ok(held)
    }

    /// Marks a row that holds text read altered, whose values no change may carry, for a
    /// collect to hold ([`Unsendable`]); what a field new to the registry holds in it is then
    /// sent as an edit once the application has rewritten the text.
    fn leave_marked(&self, db: &Db, collection: &str, key: &str) -> Result<()> {
        if marked_at(db, collection, key)?.is_some() {
            return Ok(());
        }
        let written = tables::next_write(db)?;
        db.exec(
            &format!(
                "INSERT INTO main.fongo_dirty (collection, key, at, seq) VALUES (?1, ?2, {NOW}, ?3)"
            ),
            &[
                Value::Text(collection.into()),
                Value::Text(key.into()),
                Value::Int(written),
            ],
        )?;
        Ok(())
    }

    pub(crate) fn write_image(
        &self,
        db: &Db,
        collection: &str,
        key: &str,
        image: &Row,
    ) -> Result<()> {
        db.exec(
            "UPDATE main.fongo_ids SET image = ?3 WHERE collection = ?1 AND key = ?2",
            &[
                Value::Text(collection.into()),
                Value::Text(key.into()),
                Value::Blob(image::encode(image)),
            ],
        )?;
        Ok(())
    }

    /// A field's local value as changes carry it: a reference as the gid of the row it names,
    /// NULL if that row stands for nothing.
    pub(crate) fn shared(
        &self,
        db: &Db,
        c: &Collection,
        field: &str,
        value: &Value,
    ) -> Result<Value> {
        let (Some(target), Value::Int(local)) = (self.target_of(c, field), value) else {
            return Ok(value.clone());
        };
        let name = &self.collection(target).name;
        Ok(mapping(db, name, &tables::minted_key(*local))?
            .map_or(Value::Null, |m| Value::Ref(m.gid)))
    }

    /// Removes the triggers that notice local writes, so an application can change its schema or
    /// rewrite its rows without each write being collected. [`Replica::resume`] puts them back
    /// and says what the rows written meanwhile mean.
    ///
    /// Rows a first install in steps found and has not adopted yet are adopted first, whole,
    /// under the registry they were recorded with, while the tables still match it: a schema
    /// changed while suspended never meets them. Suspending in the middle of such an install
    /// holds the write lock for the rest of its adoption, as long as a whole install of those
    /// rows.
    ///
    /// That capture is suspended is recorded with the triggers' removal, in the same
    /// transaction, and stays recorded until [`Replica::resume`]: meanwhile `install`,
    /// `install_step`, `collect`, `collect_step`, `apply` and `uncollected_rows` refuse with
    /// [`Error::Suspended`], so an application that ends while suspended resumes when it opens
    /// again. Suspending again changes nothing, and with no kernel tables there is nothing to
    /// suspend. Kernel tables of an earlier layout that [`Replica::install`] upgrades are
    /// upgraded first, in the same transaction, so an application can suspend before its own
    /// migration on the first open after an update. An edit captured and not collected before a
    /// suspend, to a field the registry given to the resume drops or renames, is never sent.
    ///
    /// It drops what it did to the files referred to; [`Replica::suspend_reported`] reports it.
    pub async fn suspend(&self, conn: &mut SqliteConnection) -> Result<()> {
        self.suspend_reported(conn).await.map(drop)
    }

    /// [`Replica::suspend`], reporting what adopting the rows a first install in steps found
    /// did to the files referred to.
    pub async fn suspend_reported(&self, conn: &mut SqliteConnection) -> Result<FileChanges> {
        with_db(conn, |db| {
            db.atomically_writing(|db| {
                let mut kernel = read(db)?;
                if let State::Older(_) = kernel.state {
                    self.kinds_kept(db)?;
                    self.lay_tables(db, kernel.state)?;
                    self.fill_pins(db, false)?;
                    kernel = read(db)?;
                }
                match kernel.state {
                    State::Absent => return Ok(FileChanges::default()),
                    other if other.current()? => return Ok(FileChanges::default()),
                    _ => {}
                }
                self.kinds_kept(db)?;
                let mut files = FileChanges::default();
                if adopt::recorded(db)? {
                    let mut cx = Ctx::begin(db)?;
                    self.watch_files(&mut cx)?;
                    cx.collected += self.adopt_as_recorded(&mut cx)?;
                    cx.collected += self.adopt(&mut cx, None)?;
                    files = self.file_changes(&mut cx)?;
                    cx.finish()?;
                }
                // Once recorded, the suspension vouches for every mark, so those that may stand
                // for writes to another table go now, as a resume without the record drops them.
                for idx in self.untrusted(&kernel) {
                    set_aside(db, &self.collection(idx).name)?;
                }
                drop_kernel(db, "trigger")?;
                meta_set(db, SUSPENDED, Value::Int(1))?;
                Ok(files)
            })
        })
        .await
    }

    /// Whether capture is suspended, as [`Replica::resume`] defines it: a suspend is recorded,
    /// or a collection that was installed lacks a trigger on its table. Answers too on a layout
    /// that [`Replica::resume`] upgrades, changing nothing. Fails as every other call does where
    /// the kernel's tables are missing or of a layout this build cannot upgrade.
    pub async fn suspended(&self, conn: &mut SqliteConnection) -> Result<bool> {
        with_db(conn, |db| {
            db.reading(|db| {
                let kernel = read(db)?;
                if !matches!(kernel.state, State::Older(_)) {
                    kernel.state.current()?;
                }
                Ok(kernel.flagged || !self.lost(&kernel).is_empty())
            })
        })
        .await
    }

    /// The collections of the registry whose capture is lost and whose marks
    /// [`Kernel::marks_trusted`] does not trust.
    fn untrusted(&self, kernel: &Kernel) -> BTreeSet<usize> {
        self.lost(kernel)
            .into_iter()
            .filter(|idx| {
                let c = self.collection(*idx);
                !kernel.marks_trusted(&c.name, &c.table)
            })
            .collect()
    }

    /// The collections of the registry whose capture [`Kernel::lost`] finds lost.
    fn lost(&self, kernel: &Kernel) -> BTreeSet<usize> {
        self.registry
            .collections()
            .iter()
            .enumerate()
            .filter(|(_, c)| kernel.lost(&c.name, &c.table))
            .map(|(idx, _)| idx)
            .collect()
    }

    /// Fails unless the kernel's tables are of this build's layout with capture running: not
    /// suspended, and every collection ever adopted with its triggers in place; or there are
    /// none, which it returns for the caller to decide.
    pub(crate) fn ready(&self, db: &Db) -> Result<State> {
        let kernel = read(db)?;
        if kernel.state == State::Absent {
            return Ok(kernel.state);
        }
        if kernel.state.current()? || !self.lost(&kernel).is_empty() {
            return Err(Error::Suspended);
        }
        self.kinds_kept(db)?;
        Ok(kernel.state)
    }

    /// Puts the triggers back after [`Replica::suspend`], installing again so that collections
    /// and fields the registry gained meanwhile are adopted, and compares every table with the
    /// rows' images. A row added meanwhile is a new entity and a row removed is deleted,
    /// whichever `how`; a row whose local id was reused meanwhile is the old entity changed. A
    /// row changed meanwhile is, by `how`, an edit to send, or the replica's own baseline. A row
    /// found at a first install and still waiting to be adopted that the application edits
    /// meanwhile is sent with the oldest clock, as found rows are: the kernel holds no image of a
    /// waiting row to tell the edit by. The order of writing meanwhile is not known: the rows
    /// changed meanwhile are dated after every write captured before the suspend, all as one
    /// write, and a row captured before keeps its place among the writes captured, even if it
    /// was written again meanwhile (see [`Replica::collect`]).
    ///
    /// Unlike [`Replica::install_step`], it collects every marked row before it returns, in the
    /// transaction that puts the triggers back: a row written back to its image before a later
    /// collect would otherwise lose both writes. It is as long as the rows changed meanwhile are
    /// many; collecting with [`Replica::collect_step`] before suspending leaves it only those.
    ///
    /// Capture is suspended when a suspend is recorded, or when a collection of the registry
    /// that was installed lacks any of its triggers on its table: a build that recorded no
    /// suspension left them dropped, the application rebuilt the collection's table, which drops
    /// its triggers with it, or renamed the table away, which takes them along. Without a
    /// record, only the tables of those collections are compared. Every trigger of the kernel's
    /// is laid again, on the registry's tables, so one taken along to another table captures
    /// nothing more there. When capture is intact, `resume` is [`Replica::install`]: rows
    /// written since the last collect are edits like any other, whichever `how`.
    ///
    /// The marks a collection's triggers left are trusted when one of its triggers is still on
    /// its table and none is on another, or when a suspend is recorded: [`Replica::suspend`]
    /// applies the same test as it drops the triggers. Otherwise they may stand for writes to a
    /// table renamed away, which takes its triggers along until it is dropped, and they are set
    /// aside, but for those of found rows still waiting to be adopted: the collection's table is
    /// compared with the images alone, and nothing written to the old table is sent. Setting
    /// the marks aside has two consequences, both avoided by collecting before a migration:
    ///
    /// - a row removed and made again at the same minted id, captured and not collected, is the
    ///   old entity changed, so with [`Resume::Send`] its new values are sent and the removal is
    ///   not (a natural key's row is the same entity either way);
    /// - with [`Resume::Baseline`], an edit captured before capture was lost and not collected
    ///   is kept as a baseline like any other change, as it is after an unrecorded suspend by a
    ///   build that recorded none: it cannot be told from a write to the old table.
    ///
    /// A collection the registry gained meanwhile is adopted as an install adopts it: its rows
    /// are the oldest writes, filling gaps but never overwriting.
    ///
    /// It drops what it did to the files referred to; [`Replica::resume_reported`] reports it.
    pub async fn resume(&self, conn: &mut SqliteConnection, how: Resume) -> Result<()> {
        self.resume_reported(conn, how).await.map(drop)
    }

    /// [`Replica::resume`], reporting what it did as [`Replica::install_step`] does, with
    /// [`Collected::more`] false.
    pub async fn resume_reported(
        &self,
        conn: &mut SqliteConnection,
        how: Resume,
    ) -> Result<Collected> {
        with_db(conn, |db| {
            db.atomically_writing(|db| self.install_in(db, Some(how), None))
        })
        .await
    }

    /// Compares the tables of the collections in `only`, or of every collection, with the images,
    /// but for those just adopted, `fresh`, whose rows are found rows. The marks of the
    /// collections in `untrusted` are dropped first: they may stand for writes to another table.
    fn resume_in(
        &self,
        db: &Db,
        how: Resume,
        only: Option<&BTreeSet<usize>>,
        untrusted: &BTreeSet<usize>,
        fresh: &BTreeSet<usize>,
    ) -> Result<()> {
        let ev = self.evaluator();
        let facts = Facts { db };
        let mut session = ev.session(&facts);
        // What was written while capture was off is in no known order, and after everything
        // captured: its rows share one number, past every mark. A row a trigger marked keeps
        // its place among the writes captured; a row marked as found has none to keep.
        let written = Value::Int(tables::next_write(db)?);
        let mark = |collection: &str, key: &str, removed: bool| {
            db.exec(
                &format!(
                    "INSERT INTO main.fongo_dirty (collection, key, at, gone, seq)
                     VALUES (?1, ?2, {NOW}, ?3, ?4)
                     ON CONFLICT (collection, key) DO UPDATE SET gone = max(gone, excluded.gone),
                       at = CASE seq WHEN 0 THEN excluded.at ELSE at END,
                       seq = CASE seq WHEN 0 THEN excluded.seq ELSE seq END"
                ),
                &[
                    Value::Text(collection.into()),
                    Value::Text(key.into()),
                    Value::Int(if removed { tables::REMOVED } else { 0 }),
                    written.clone(),
                ],
            )
        };
        for (idx, c) in self.registry.collections().iter().enumerate() {
            if only.is_some_and(|only| !only.contains(&idx)) || fresh.contains(&idx) {
                continue;
            }
            if untrusted.contains(&idx) {
                set_aside(db, &c.name)?;
            }
            // A mark that says which key its row left (`tables::triggers`) says so of the row
            // that was there when capture stopped; another may be there now.
            db.exec(
                "UPDATE main.fongo_dirty SET gone = 0 WHERE collection = ?1 AND gone < 0",
                &[Value::Text(c.name.clone())],
            )?;
            // A row that cannot be sent as written is marked for a collect to hold, whatever
            // was written to it.
            tables::no_blob_in_key(db, c)?;
            let scanned = every_row(db, c)?;
            let mut unsendable = BTreeSet::new();
            for raw in scanned.unsendable {
                db.exec(
                    &format!(
                        "INSERT OR IGNORE INTO main.fongo_dirty (collection, key, at, seq)
                         VALUES (?1, CAST(?2 AS TEXT), {NOW}, ?3)"
                    ),
                    &[
                        Value::Text(c.name.clone()),
                        Value::Blob(raw.clone()),
                        written.clone(),
                    ],
                )?;
                unsendable.extend(String::from_utf8(raw));
            }
            let rows: BTreeMap<String, Row> = scanned.rows.into_iter().collect();
            let mapped = db.query(
                "SELECT key, gid, image, doomed FROM main.fongo_ids WHERE collection = ?1",
                &[Value::Text(c.name.clone())],
            )?;
            let mut known = BTreeSet::new();
            for r in mapped {
                let key = as_text(&r[0])?.to_string();
                known.insert(key.clone());
                if unsendable.contains(&key) {
                    continue;
                }
                let Some(row) = rows.get(&key) else {
                    mark(&c.name, &key, true)?;
                    continue;
                };
                let doomed = r[3] == Value::Int(1);
                let mut image = match &r[2] {
                    Value::Blob(bytes) => image::decode(bytes)?,
                    _ => return Err(Error::Corrupt("an image is not a blob".into())),
                };
                let changed: Vec<&str> = c
                    .fields
                    .iter()
                    .map(|f| f.name.as_str())
                    .filter(|f| !same(&row[*f], image.get(*f).unwrap_or(&Value::Null)))
                    .collect();
                if changed.is_empty() {
                    continue;
                }
                let marked = marked_at(db, &c.name, &key)?;
                // A row marked as found holds back a value an upgrade found, which differs from
                // the image and is no write made meanwhile.
                let found = marked.is_some_and(|(seq, gone)| seq == 0 && !gone);
                // A row a delete waits on is left as it is, unless its mark would date what was
                // written to it as found.
                if doomed && !found {
                    continue;
                }
                let changed = if found {
                    let waiting = self.held_found(db, c, &key, row)?;
                    let changed: Vec<&str> = changed
                        .into_iter()
                        .filter(|f| !waiting.contains(*f))
                        .collect();
                    if changed.is_empty() {
                        continue;
                    }
                    changed
                } else {
                    changed
                };
                // A marked row holds an edit the triggers captured, which no baseline takes.
                let captured = marked.is_some() && !found;
                match how {
                    Resume::Send => {
                        mark(&c.name, &key, false)?;
                    }
                    Resume::Baseline if captured => {
                        mark(&c.name, &key, false)?;
                    }
                    Resume::Baseline => {
                        let target = session.target(&c.name, as_gid(&r[1])?).ok();
                        for f in changed {
                            let against = target
                                .as_ref()
                                .and_then(|t| t.row.as_ref())
                                .and_then(|row| row.get(f))
                                .cloned()
                                .unwrap_or(Value::Null);
                            let (against, kind) = stored(&against);
                            db.exec(
                                "INSERT OR REPLACE INTO main.fongo_pins (collection, key, field, against, is_ref, shown)
                                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                                &[
                                    Value::Text(c.name.clone()),
                                    Value::Text(key.clone()),
                                    Value::Text(f.to_string()),
                                    against,
                                    kind,
                                    stored(&row[f]).0,
                                ],
                            )?;
                            image.insert(f.to_string(), row[f].clone());
                        }
                        self.write_image(db, &c.name, &key, &image)?;
                    }
                }
            }
            // A mark already there stays as it is: a found row waiting at the oldest time keeps it.
            for key in rows.keys().filter(|k| !known.contains(*k)) {
                db.exec(
                    &format!(
                        "INSERT OR IGNORE INTO main.fongo_dirty (collection, key, at, seq)
                         VALUES (?1, ?2, {NOW}, ?3)"
                    ),
                    &[
                        Value::Text(c.name.clone()),
                        Value::Text(key.clone()),
                        written.clone(),
                    ],
                )?;
            }
        }
        db.check()
    }

    /// Removes the capture triggers, every table any layout of the kernel made and the client's
    /// tables (`fongo_client_...`), leaving the application's own, even those whose names begin
    /// `fongo_`. Installing again afterwards is a fresh join: every row becomes a new entity, so syncing
    /// with replicas that knew the old ones gives two copies of each row that has no identity.
    /// Ends a suspension with the rest. Removes tables of an earlier layout too, whatever it
    /// was, but refuses those of a later one ([`Error::NewerLayout`]), which may hold what this
    /// build does not know to remove.
    pub async fn uninstall(&self, conn: &mut SqliteConnection) -> Result<()> {
        with_db(conn, |db| {
            db.atomically_writing(|db| {
                if let State::Newer(found) = state(db)? {
                    return Err(Error::NewerLayout {
                        found,
                        known: LAYOUT,
                    });
                }
                drop_kernel(db, "trigger")?;
                drop_kernel(db, "table")
            })
        })
        .await
    }

    /// Turns the local writes made since the last call into changes in the outbox, and brings
    /// the rows they affect up to date. Returns how many changes were produced.
    ///
    /// Rows are dated in the order the application wrote them. The capture triggers number every
    /// write to a synced row, in the write's own transaction, and a collect dates the rows it
    /// takes in the order of their last writes, whatever the wall clock read for each: two writes
    /// in one millisecond, or on either side of the clock being set back, keep their order, and
    /// the clocks issued still never go back. So when rows written before one collect turn out to
    /// be one record, because an identity or a natural key makes them one, the later write wins
    /// where they disagree. A row is dated by its last write, with every value it holds: a row
    /// written, then another, then the first again, comes after the other. This holds for the
    /// writes made on this database; writes on different devices are ordered by their clocks, as
    /// every change is. It does not order rows found in a table when its collection is first
    /// installed, which are adopted as the oldest writes there are, nor writes made while capture
    /// is suspended, which [`Replica::resume`] dates after every write captured before the
    /// suspend, in no known order among themselves; a row captured before the suspend keeps its
    /// place, even if it was written again while suspended. A row that cannot be collected yet,
    /// such as one naming a row that has no entity, stays marked and is dated when it is
    /// collected at last, so it can come after rows written later.
    ///
    /// It drops what it did to the files referred to; [`Replica::collect_reported`] reports it.
    pub async fn collect(&self, conn: &mut SqliteConnection) -> Result<usize> {
        Ok(self.collect_reported(conn).await?.produced)
    }

    /// [`Replica::collect`], reporting what it did as a step of [`Replica::collect_step`] does,
    /// with [`Collected::more`] false.
    pub async fn collect_reported(&self, conn: &mut SqliteConnection) -> Result<Collected> {
        with_db(conn, |db| {
            db.atomically_writing(|db| {
                self.ready(db)?.current()?;
                let mut cx = Ctx::begin(db)?;
                self.watch_files(&mut cx)?;
                self.step(&mut cx, &[], BTreeSet::new(), None)?;
                let files = self.file_changes(&mut cx)?;
                cx.finish()?;
                Ok(Collected {
                    produced: cx.produced,
                    rows: cx.collected,
                    abandoned: cx.abandoned,
                    more: false,
                    too_large: cx.too_large(),
                    unsendable: cx.unsendable(),
                    touched: self.touched_rows(cx.touched),
                    files,
                })
            })
        })
        .await
    }

    /// [`Replica::collect`] in bounded steps: one transaction collects about `rows` of the rows
    /// written since the last collect, the earliest written, and says whether more are left. A
    /// caller that loops until none are, leaving the database free between calls, holds SQLite's
    /// write lock for one step at a time; see [`COLLECT_ROWS`] for how long one takes.
    ///
    /// Steps take the rows in the order [`Replica::collect`] dates them, the earliest written
    /// first, and date them as it would: of two rows that turn out to be one record, the later
    /// written wins, whichever step takes either. A step ends only between two writes. Rows that
    /// share a write's number are taken together: the rows a resume finds written while capture
    /// was suspended, the rows found at a first install, and rows an upgrade from an older layout
    /// found marked in one millisecond. Rows one statement writes are numbered one by one, so they
    /// may be taken by several steps.
    ///
    /// What the steps send, hold and show is what some placing of ordinary collects among the
    /// same writes gives: a step leaves the rows past it, and all that collecting them reads, as
    /// they were, and an alias it finds is stamped with the time of the last row it took, or with
    /// the wall clock where that has been set back below it. A row written again after a step
    /// is sent as last written, so ordinary collects made at those times can give other results.
    ///
    /// In the cases tested, collecting the same rows in one call gives the same changes, entities,
    /// conflict bases, rows and images. Two details can vary.
    ///
    /// - Outbox order can differ. A step that removes an owner can queue copies of its member's
    ///   writes before a later step records an unrelated deletion. One collect can queue both
    ///   deletions before the copies.
    /// - Entities found to be one across two steps can be joined by other pairs of aliases,
    ///   stamped by their steps. This can shift later clocks. A reference can name another
    ///   member of the group they join.
    ///
    /// A step takes more than `rows` where rows it takes depend on later ones: a row naming
    /// one made since, made again, or removed, and written again later; rows naming a row the
    /// step makes again; what a removed owner owned, written later; rows found to be one; and a
    /// row made again later at an id named by a row the step writes or removes; and an edit to a
    /// record several entities make one, with a later row deciding which of them is live, such as
    /// the removal of what one of them belongs to. Most of these are
    /// found by reading the rows before anything is collected, so a chain of rows each needing a
    /// later one, such as rows each naming the next, is taken as one step as long as the chain.
    /// The rest are found only once the step's changes are merged; the step then gives up what it
    /// did and tries again with at least twice the rows, or with every row once that would be
    /// more than half of them, so the rows of the tries it gives up come to fewer than those it
    /// takes ([`Collected::abandoned`]). At worst a step takes every row. Rows found in a
    /// collection's tables when it is first installed are collected by that install.
    ///
    /// A row that cannot be collected yet, such as one naming a row that has no entity, or one
    /// held back because it cannot be sent, also where the row its recorded key finds is sent,
    /// stays marked, as it does after a collect, and every later step reads it again. So a step
    /// goes on past such rows until it has collected `rows` rows and at least as many as wait
    /// ahead of them; a step that finds only rows that wait says none are left. The rows marked
    /// are indexed in the order they are collected, so a step reads only the rows it takes. In the
    /// supported shape (see the crate's documentation), in SQLite's work, steps of 100 or 1,000
    /// rows over 100,000 rows written one at a time cost 1.12 times one collect of them, and over
    /// 5,000 rows behind 999 that wait at most 1.7 times, and each step costs at most about twice
    /// what collecting its rows at once does. Two cases cost more. Every try of a step reads the
    /// rows that wait ahead of it again, so rows that wait among many others cost each step more,
    /// by how they are spread: 20,000 rows with 5,000 waiting among them cost from 2.3 to 20 times
    /// one collect in steps of 10 and 1.8 times in steps of 1,000, and 5,000 followed by 20,000
    /// waiting 15 times in steps of 1,000.
    /// And with foreign keys off, a row of a natural collection naming a row that is gone makes
    /// the step read every marked row of its collection, which can cost 12 times one collect.
    ///
    /// Each step is a transaction of its own, committed whole or not at all: after a crash or a
    /// failure between steps, the rows not yet collected are still marked, and the next step or
    /// collect takes them; nothing collected is collected again. Rows written between steps join
    /// those left, as rows written between two collects do. Called with no transaction open, a
    /// step takes the write lock with its first statement, so while another connection writes it
    /// waits in the busy handler; called inside a transaction, it is a savepoint of it.
    pub async fn collect_step(
        &self,
        conn: &mut SqliteConnection,
        rows: usize,
    ) -> Result<Collected> {
        with_db(conn, |db| {
            db.atomically_writing(|db| {
                self.ready(db)?.current()?;
                let mut cx = Ctx::begin(db)?;
                self.watch_files(&mut cx)?;
                let more = self.step(&mut cx, &[], BTreeSet::new(), Some(rows))?;
                let files = self.file_changes(&mut cx)?;
                cx.finish()?;
                Ok(Collected {
                    produced: cx.produced,
                    rows: cx.collected,
                    abandoned: cx.abandoned,
                    more,
                    too_large: cx.too_large(),
                    unsendable: cx.unsendable(),
                    touched: self.touched_rows(cx.touched),
                    files,
                })
            })
        })
        .await
    }

    /// How many rows are still to be collected, counting at most `at_most`: those marked as
    /// written since the last collect, rows that cannot be collected yet among them, and rows a
    /// first install in steps found and has not adopted yet. A read that writes nothing. 0 with
    /// no kernel tables; refused while capture is suspended, when what was written meanwhile is
    /// not known.
    pub async fn uncollected_rows(
        &self,
        conn: &mut SqliteConnection,
        at_most: usize,
    ) -> Result<usize> {
        with_db(conn, |db| {
            db.reading(|db| {
                if self.ready(db)? == State::Absent {
                    return Ok(0);
                }
                let limit = i64::try_from(at_most).unwrap_or(i64::MAX);
                let rows = db.query(
                    "SELECT count(*) FROM (SELECT 1 FROM main.fongo_dirty LIMIT ?1)",
                    &[Value::Int(limit)],
                )?;
                let marked = rows
                    .first()
                    .and_then(|r| as_int(&r[0]).ok())
                    .map_or(0, |n| usize::try_from(n).unwrap_or(0));
                let left = i64::try_from(at_most.saturating_sub(marked)).unwrap_or(i64::MAX);
                Ok(marked + adopt::recorded_rows(db, left)?)
            })
        })
        .await
    }

    /// The first `limit` changes in the outbox, oldest first. To keep sets of fields together,
    /// shorten the batch using [`Outbox::whole`] or extend it using [`Outbox::finishing`].
    /// The lookup can read metadata past the limit to locate the end of a write.
    pub async fn outbox(&self, conn: &mut SqliteConnection, limit: u32) -> Result<Outbox> {
        with_db(conn, |db| {
            db.reading(|db| {
                state(db)?.current()?;
                let rows = db.query(
                    "SELECT seq, collection, gid, field, value, is_ref, clock
                     FROM main.fongo_outbox ORDER BY seq LIMIT ?1",
                    &[Value::Int(i64::from(limit))],
                )?;
                let mut outbox = Outbox::default();
                let plain = recorded_plain(db)?;
                outbox.changes.reserve(rows.len());
                for r in rows {
                    let (through, change) = outboxed(r)?;
                    outbox.through = through;
                    outbox.changes.push(change);
                }
                outbox.files = files_set(&plain, &outbox.changes);
                self.cuts(db, &mut outbox, limit)?;
                Ok(outbox)
            })
        })
        .await
    }

    /// A cut splits a set if it falls after its first field and before or at its last,
    /// within one contiguous run of changes to an entity at one clock. Calculate the
    /// spans once per run. In particular a field between two members of a set need
    /// not itself belong to any set.
    fn cuts(&self, db: &Db, outbox: &mut Outbox, limit: u32) -> Result<()> {
        let len = outbox.changes.len();
        outbox.splits.resize(len + 1, false);
        let mut end = 0;
        for run in outbox.changes.chunk_by(one_write) {
            let first = &run[0];
            let start = end;
            end += run.len();
            let collection = self
                .registry
                .index(&first.collection)
                .map(|i| self.collection(i));
            if collection.is_some_and(|c| c.together.is_empty()) {
                continue;
            }
            // Without the collection's declaration, keep the entire run together.
            let set = |field: &str| match collection {
                Some(c) => c.together_of(field),
                None => Some(0),
            };
            let mut spans = BTreeMap::new();
            for (i, change) in run.iter().enumerate() {
                if let Some(s) = set(&change.field) {
                    let pos = start + i;
                    spans.entry(s).or_insert((pos, pos)).1 = pos;
                }
            }
            if spans.is_empty() {
                continue;
            }
            if end == len && len == limit as usize {
                // A page boundary says nothing about a write boundary. Read the rest of
                // this run, without fetching values or adding anything to the return batch.
                Self::rest_of_write(db, first, outbox.through, len, |pos, field| {
                    if let Some(s) = set(field) {
                        spans.entry(s).or_insert((pos, pos)).1 = pos;
                    }
                })?;
            }
            // In first-field order, extending a span can reach another set which starts
            // beyond the requested limit. Adjacent spans still admit a cut between them.
            let mut spans: Vec<_> = spans.into_values().collect();
            spans.sort_unstable();
            let mut finish = len;
            let mut marked = 0;
            for (first, last) in spans {
                if first >= finish {
                    break;
                }
                finish = finish.max(last + 1);
                let from = (first + 1).max(marked);
                let to = (last + 1).min(len + 1);
                if from < to {
                    outbox.splits[from..to].fill(true);
                    marked = to;
                }
            }
            outbox.finishing = finish - len;
        }
        Ok(())
    }

    fn rest_of_write(
        db: &Db,
        first: &Change,
        mut after: i64,
        mut pos: usize,
        mut visit: impl FnMut(usize, &str),
    ) -> Result<()> {
        const READ: usize = 64;
        loop {
            let rows = db.query(
                "SELECT seq, collection, gid, field, clock
                 FROM main.fongo_outbox WHERE seq > ?1 ORDER BY seq LIMIT ?2",
                &[Value::Int(after), Value::Int(READ as i64)],
            )?;
            for r in &rows {
                if as_text(&r[1])? != first.collection
                    || as_gid(&r[2])? != first.gid
                    || as_clock(&r[4])? != first.clock
                {
                    return Ok(());
                }
                after = as_int(&r[0])?;
                visit(pos, as_text(&r[3])?);
                pos += 1;
            }
            if rows.len() < READ {
                return Ok(());
            }
        }
    }

    /// Puts in the outbox again every change this replica keeps: the winning entry of every
    /// field, each kept entry of a natural key's field, every change to a collection its registry
    /// lacks, each with its own clock, and every alias, that two entities are one. Returns how
    /// many changes it put there. For a server that lost changes; `fongo-sync-client` calls it
    /// through its `resend_all`, which also reads the log again from its start.
    ///
    /// The kernel keeps no clock for an alias, so each is sent at a clock of its own, made from
    /// the earliest clock among the facts of the entity it is written on, in that collection: the
    /// same wall time and counter, or the next counter, on a node derived from the collection and
    /// the two entities, so that it is later than that earliest clock. Such a clock is:
    ///
    /// - no earlier than the entity's first fact, so a replica given only what this sends places
    ///   the entity in the same collection, at the same first clock as this one where that first
    ///   fact is sent too, as it is unless a later change to its field replaced it;
    /// - one per alias, so two aliases on one entity are two changes, which a replica that lacks
    ///   the collection keeps both of;
    /// - on a node no replica writes as, so it never meets another change at its clock and is
    ///   never taken for a second database writing as one node;
    /// - the same on every replica that holds the alias and the entity's first fact, so two that
    ///   resend one state send the same changes.
    ///
    /// The node is `Gid::derive("fongo-sync/v1/resent-alias", [collection, entity, other])`, the
    /// two entities as references: an id no device owns or issues clocks as. A replica that takes
    /// the change treats that node as any other, and its own clock reads the clock as it reads
    /// every clock it receives. A replica that already holds the alias changes nothing for it.
    /// Which entities are one does not depend on an alias's clock.
    ///
    /// What a replica that takes only what this sends can show otherwise than this one: changes
    /// that lost to later ones are not kept, so not sent. Where such a change was the earliest of
    /// an entity's facts in a collection, the entity's first clock there is later on the other
    /// replica; that decides only which collection an id belongs to when it has facts in more than
    /// one, which ids minted apart never have. Values the application kept as this replica's own
    /// when resuming, and rows held back for a clash, are this replica's alone and were never
    /// sent.
    ///
    /// Exchange changes in both directions before comparing rows. A new replica can send
    /// changes of its own as it applies the resend. For example, an older registry kept a
    /// field it did not know on a member that disappeared with its owner. A receiver that
    /// knows the field can copy its value, at its original clock, to a surviving member of
    /// the group. The sender needs that copy too, even if it has since upgraded.
    pub async fn resend(&self, conn: &mut SqliteConnection) -> Result<usize> {
        with_db(conn, |db| {
            db.atomically_writing(|db| {
                self.ready(db)?.current()?;
                let mut sent = 0;
                for table in ["fongo_shadow", "fongo_foreign"] {
                    let n = db.exec(
                        &format!(
                            "INSERT INTO main.fongo_outbox (collection, gid, field, value, is_ref, clock)
                             SELECT collection, gid, field, value, is_ref, clock FROM {table}
                             ORDER BY clock, collection, gid, field"
                        ),
                        &[],
                    )?;
                    sent += usize::try_from(n).unwrap_or(usize::MAX);
                }
                let aliases = db.query(
                    "SELECT a.collection, a.a, a.b, c.first
                       FROM main.fongo_alias a
                       JOIN main.fongo_claims c ON c.gid = a.a AND c.collection = a.collection
                      ORDER BY c.first, a.collection, a.a, a.b",
                    &[],
                )?;
                for row in &aliases {
                    let collection = as_text(&row[0])?;
                    let (from, to) = (as_gid(&row[1])?, as_gid(&row[2])?);
                    let clock = resent_alias_clock(collection, from, to, as_clock(&row[3])?);
                    db.exec(
                        "INSERT INTO main.fongo_outbox (collection, gid, field, value, is_ref, clock)
                         VALUES (?1, ?2, ?3, ?4, 1, ?5)",
                        &[
                            Value::Text(collection.into()),
                            Value::Ref(from),
                            Value::Text(ALIAS.into()),
                            Value::Ref(to),
                            Value::Text(clock.encode()),
                        ],
                    )?;
                }
                let aliases = aliases.len();
                Ok(sent + aliases)
            })
        })
        .await
    }

    /// Removes the outbox prefix ending at [`Outbox::through`]. Pass the value from the
    /// batch actually delivered, only after every change in it is safe on the server.
    /// Repeating it on the same installed database leaves later changes pending, even if
    /// the outbox emptied in between. Discard outstanding acknowledgements when replacing
    /// the database, restoring a backup or uninstalling the replica.
    ///
    /// Conflict bases have a separate lifetime. See [`Replica::release_bases`].
    pub async fn acknowledge(&self, conn: &mut SqliteConnection, through: i64) -> Result<()> {
        with_db(conn, |db| {
            db.atomically_writing(|db| {
                state(db)?.current()?;
                db.exec(
                    "DELETE FROM main.fongo_outbox WHERE seq <= ?1",
                    &[Value::Int(through)],
                )?;
                Ok(())
            })
        })
        .await
    }

    /// Merges changes from other replicas and brings the application's tables in line. Local
    /// writes are collected first, so each has a clock to be compared by.
    pub async fn apply(&self, conn: &mut SqliteConnection, changes: &[Change]) -> Result<Applied> {
        with_db(conn, |db| {
            db.atomically_writing(|db| {
                self.ready(db)?.current()?;
                self.apply_in(db, changes)
            })
        })
        .await
    }

    fn apply_in(&self, db: &Db, changes: &[Change]) -> Result<Applied> {
        let mut cx = Ctx::begin(db)?;
        self.watch_files(&mut cx)?;
        self.step(&mut cx, changes, BTreeSet::new(), None)?;
        let (conflicts, set_conflicts) = self.conflicts(&mut cx, changes)?;
        let files = self.file_changes(&mut cx)?;
        cx.finish()?;
        let held = self.held(db)?;
        let shared = cx
            .shared
            .iter()
            .map(|(&node, &clock)| SharedNode {
                node,
                here: node == cx.node,
                clock,
            })
            .collect();
        Ok(Applied {
            accepted: cx.accepted,
            waiting: held.len(),
            too_large: cx.too_large(),
            unsendable: cx.unsendable(),
            touched: self.touched_rows(cx.touched),
            conflicts,
            set_conflicts,
            held,
            shared,
            files,
        })
    }

    /// Every entity whose rows wait, by its group's id.
    fn held(&self, db: &Db) -> Result<Vec<Held>> {
        let ev = self.evaluator();
        let facts = Facts { db };
        let mut session = ev.session(&facts);
        let mut held = Vec::new();
        let allowed = db.variable_limit();
        for r in db.query(
            "SELECT collection, gid FROM main.fongo_held ORDER BY collection, gid",
            &[],
        )? {
            let collection = as_text(&r[0])?.to_string();
            let gid = as_gid(&r[1])?;
            let canonical = session
                .target(&collection, gid)
                .map_or(gid, |t| t.canonical);
            let mut key = rows_of(db, &collection, gid)?
                .into_iter()
                .next()
                .map(|(k, _)| k);
            if key.is_none() && canonical != gid {
                key = rows_of(db, &collection, canonical)?
                    .into_iter()
                    .next()
                    .map(|(k, _)| k);
            }
            let needed = self
                .registry
                .collections()
                .iter()
                .find(|c| c.name == collection)
                .map_or(0, tables::row_variables);
            let reason =
                (needed > allowed).then_some(HeldReason::VariableLimit { needed, allowed });
            let entry = Held {
                collection,
                gid: canonical,
                key,
                reason,
            };
            if !held.contains(&entry) {
                held.push(entry);
            }
        }
        db.check()?;
        Ok(held)
    }

    /// Declares that the rows `keep` and `fold` of a minted collection hold one record, as the
    /// application's user says when they merge two by hand. Keys are as [`Touched::key`] writes
    /// them: `[7]` for the row whose id is 7.
    ///
    /// In one transaction, like [`Replica::apply`]: it collects what was written since the last
    /// collect, refuses if it must (see [`Refusal`]), then records one change, an
    /// alias joining the two records, at a fresh tick of this replica's clock, and sends it like
    /// any local change. It writes no field value and deletes nothing. Every replica then holds
    /// the two as one record, with one row:
    ///
    /// - Here the row kept is `keep`'s and `fold`'s is removed. Elsewhere the row kept is the one
    ///   that stands there for the record's id, the smaller of the two, whichever was `keep`.
    /// - Rows owned by or naming either record, those that arrive later from replicas that had not
    ///   heard of this among them, belong to the one record and name its row on every replica.
    ///   Rows of tables outside the registry declared with [`Collection::local_dependent`], and
    ///   rows written here and not yet collected, that named the removed row are moved to the row
    ///   kept where their constraints allow, as when two records are found to be one by an
    ///   identity. [`Declared::touched`], and [`Applied::touched`] where the declaration arrives,
    ///   list the row removed and the row kept under one gid, and each row rewritten because it
    ///   named the one removed.
    /// - Each field shows the latest write to it on either record, by the field's strategy: a
    ///   `Max` field the greater value, and a set written together the latest write to the set,
    ///   whole. To show what its user chose, the application writes those values afterwards, as
    ///   ordinary edits; a `Max` field cannot be lowered that way.
    /// - Two rows that a unique index allows once per parent, one under each record, both now
    ///   name one row: one is written and the other waits, reported in [`Declared::held`] and
    ///   [`Applied::held`] on every replica, until the application settles it as it settles any
    ///   held row ([`Held`]).
    ///
    /// It cannot be undone: the two stay one record. A replica that deletes either record before
    /// it hears of this does not delete the one record, which stays shown, with the values of
    /// the record not deleted; its row is removed only by a delete made after hearing of it.
    ///
    /// Two rows that already hold one record, or one key given twice, succeed and record nothing.
    /// So do two rows the collect it makes first finds to be one by an identity, which keeps the
    /// row that collect keeps, `fold`'s as it may be: [`Declared::kept`] and [`Declared::removed`]
    /// say which.
    /// An unregistered collection is [`Error::Registry`].
    pub async fn declare_same(
        &self,
        conn: &mut SqliteConnection,
        collection: &str,
        keep: &str,
        fold: &str,
    ) -> Result<Declared> {
        with_db(conn, |db| {
            db.atomically_writing(|db| {
                self.ready(db)?.current()?;
                self.declare_in(db, collection, keep, fold)
            })
        })
        .await
    }

    fn declare_in(&self, db: &Db, collection: &str, keep: &str, fold: &str) -> Result<Declared> {
        let Some(idx) = self.registry.index(collection) else {
            return Err(Error::Registry(format!(
                "no collection is named {collection}"
            )));
        };
        let c = self.collection(idx);
        if !matches!(c.key, Key::Minted { .. }) {
            return Err(Refusal::Natural {
                collection: collection.into(),
            }
            .into());
        }
        let mut cx = Ctx::begin(db)?;
        self.watch_files(&mut cx)?;
        self.step(&mut cx, &[], BTreeSet::new(), None)?;
        for key in [keep, fold] {
            if cx.held_for_size(collection, key) {
                return Err(Refusal::TooLarge { key: key.into() }.into());
            }
            if cx.held_whole(collection, key) {
                return Err(Refusal::Unsendable { key: key.into() }.into());
            }
        }
        let ev = self.evaluator();
        let facts = Facts { db };
        let mut session = ev.session(&facts);
        let held: BTreeSet<Gid> = db
            .query(
                "SELECT gid FROM main.fongo_held WHERE collection = ?1",
                &[Value::Text(collection.into())],
            )?
            .iter()
            .map(|r| as_gid(&r[0]))
            .collect::<Result<_>>()?;
        // The collect may itself have found the two one, by an identity, and removed one row.
        if let (Some(a), Some(b)) = (tables::local_of(keep), tables::local_of(fold))
            && a != b
        {
            let (a, b) = (tables::minted_key(a), tables::minted_key(b));
            for (stays, went) in [(&a, &b), (&b, &a)] {
                let removed = cx
                    .touched
                    .iter()
                    .find(|((i, k, _), (_, deleted))| *i == idx && k == went && *deleted)
                    .map(|((_, _, g), _)| *g);
                let (Some(removed), Some(m)) = (removed, mapping(db, collection, stays)?) else {
                    continue;
                };
                if read_row(db, c, went)?.is_some() {
                    continue;
                }
                let one = match (
                    session.target(collection, removed),
                    session.target(collection, m.gid),
                ) {
                    (Ok(t), Ok(u)) => t.canonical == u.canonical && !u.members.is_empty(),
                    _ => false,
                };
                if one {
                    db.check()?;
                    let files = self.file_changes(&mut cx)?;
                    cx.finish()?;
                    return Ok(Declared {
                        kept: stays.clone(),
                        removed: Some(went.clone()),
                        touched: self.touched_rows(cx.touched),
                        held: self.held(db)?,
                        files,
                    });
                }
            }
        }
        let mut sides = Vec::new();
        for given in [keep, fold] {
            let key = match tables::local_of(given) {
                Some(local) if read_row(db, c, &tables::minted_key(local))?.is_some() => {
                    tables::minted_key(local)
                }
                _ => {
                    return Err(Refusal::Missing { key: given.into() }.into());
                }
            };
            let Some(m) = mapping(db, collection, &key)? else {
                return Err(Refusal::NotShown { key }.into());
            };
            let target = match session.target(collection, m.gid) {
                Ok(t) if !m.doomed && !t.members.iter().any(|g| held.contains(g)) => t,
                _ => return Err(Refusal::Held { key }.into()),
            };
            let Some(row) = target.row else {
                return Err(Refusal::NotShown { key }.into());
            };
            sides.push((key, m.gid, target.canonical, row));
        }
        db.check()?;
        let (kept, fold) = (sides[0].0.clone(), sides[1].0.clone());
        if sides[0].2 == sides[1].2 {
            let files = self.file_changes(&mut cx)?;
            cx.finish()?;
            return Ok(Declared {
                kept,
                removed: None,
                touched: self.touched_rows(cx.touched),
                held: self.held(db)?,
                files,
            });
        }
        let null = Value::Null;
        for fields in &c.identity {
            let values = |row: &Row| -> Vec<Value> {
                fields
                    .iter()
                    .map(|f| row.get(f).unwrap_or(&null).clone())
                    .collect()
            };
            let (a, b) = (values(&sides[0].3), values(&sides[1].3));
            if !a.contains(&null)
                && !b.contains(&null)
                && a.iter().zip(&b).any(|(a, b)| !same(a, b))
            {
                return Err(Refusal::Identity {
                    fields: fields.clone(),
                }
                .into());
            }
        }
        let (small, large) = (sides[0].2.min(sides[1].2), sides[0].2.max(sides[1].2));
        let alias = Change {
            collection: collection.into(),
            gid: large,
            field: ALIAS.into(),
            value: Value::Ref(small),
            clock: cx.clock.tick(cx.wall),
        };
        let mut set = self.merge(&mut cx, &[alias], true)?;
        for (_, gid, canonical, _) in &sides {
            set.insert((collection.into(), *gid));
            set.insert((collection.into(), *canonical));
        }
        cx.keep = Some((idx, kept.clone()));
        self.settle(&mut cx, set)?;
        let files = self.file_changes(&mut cx)?;
        cx.finish()?;
        let removed = (mapping(db, collection, &fold)?.is_none()
            && read_row(db, c, &fold)?.is_none())
        .then_some(fold);
        Ok(Declared {
            kept,
            removed,
            touched: self.touched_rows(cx.touched),
            held: self.held(db)?,
            files,
        })
    }

    /// Rows written or removed, by collection in registry order, then by key.
    fn touched_rows(&self, touched: BTreeMap<(usize, String, Gid), (usize, bool)>) -> Vec<Touched> {
        let collections = self.registry.collections();
        let mut rows: Vec<_> = touched.into_iter().collect();
        rows.sort_by(|((a, k, _), (s, _)), ((b, l, _), (t, _))| (a, k, s).cmp(&(b, l, t)));
        rows.into_iter()
            .map(|((idx, key, gid), (_, deleted))| Touched {
                collection: collections[idx].name.clone(),
                key,
                gid,
                deleted,
            })
            .collect()
    }

    /// Remembers what this collect's edits to fields that report conflicts, and to the other
    /// fields of their sets, replaced, until released. A later edit before then keeps the first base, since the other side has seen
    /// neither.
    pub(crate) fn remember_bases(&self, cx: &mut Ctx) -> Result<()> {
        if cx.bases.is_empty() {
            return Ok(());
        }
        let seq = cx
            .db
            .query("SELECT max(seq) FROM main.fongo_outbox", &[])?
            .first()
            .map(|r| r[0].clone())
            .unwrap_or(Value::Int(0));
        for b in std::mem::take(&mut cx.bases) {
            let (base, base_kind, base_clock) = match &b.base {
                Some((value, clock)) => {
                    let (value, kind) = stored(value);
                    (value, kind, Value::Text(clock.encode()))
                }
                None => (Value::Null, Value::Int(0), Value::Null),
            };
            let (local, local_kind) = stored(&b.change.value);
            cx.db.exec(
                "INSERT INTO main.fongo_bases (collection, gid, field, key, base, base_is_ref, base_clock,
                                          local, local_is_ref, local_clock, seq)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
                 ON CONFLICT (collection, gid, field) DO UPDATE SET
                    key = excluded.key, local = excluded.local, local_is_ref = excluded.local_is_ref,
                    local_clock = excluded.local_clock, seq = excluded.seq",
                &[
                    Value::Text(b.collection.clone()),
                    Value::Ref(b.gid),
                    Value::Text(b.change.field.clone()),
                    Value::Text(b.key.clone()),
                    base,
                    base_kind,
                    base_clock,
                    local,
                    local_kind,
                    Value::Text(b.change.clock.encode()),
                    seq.clone(),
                ],
            )?;
        }
        Ok(())
    }

    /// Pairs each remembered local edit with the latest incoming change to the same field of the
    /// same group that is later than the value the edit replaced, and was made elsewhere. Where
    /// the fields so paired are of one set that changes together, and the latest of their
    /// changes is of a write to the set that this apply holds whole, with an edit remembered for
    /// every field of the set, the set is reported once, with every field of that write.
    fn conflicts(
        &self,
        cx: &mut Ctx,
        changes: &[Change],
    ) -> Result<(Vec<Conflict>, Vec<SetConflict>)> {
        let db = cx.db;
        let ev = self.evaluator();
        let facts = Facts { db };
        let mut session = ev.session(&facts);
        let mut latest: BTreeMap<(String, Gid, String), &Change> = BTreeMap::new();
        for change in changes {
            if change.clock.node == cx.node {
                continue;
            }
            let Some(c) = self
                .registry
                .index(&change.collection)
                .map(|i| self.collection(i))
            else {
                continue;
            };
            if !c
                .fields
                .iter()
                .any(|f| f.name == change.field && f.reports_conflicts)
            {
                continue;
            }
            let members = match session.target(&c.name, change.gid) {
                Ok(t) if !t.members.is_empty() => t.members,
                _ => vec![change.gid],
            };
            for member in members {
                let rows = db.query(
                    "SELECT base_clock, local_clock, reported FROM main.fongo_bases
                     WHERE collection = ?1 AND gid = ?2 AND field = ?3",
                    &[
                        Value::Text(c.name.clone()),
                        Value::Ref(member),
                        Value::Text(change.field.clone()),
                    ],
                )?;
                let Some(r) = rows.first() else {
                    continue;
                };
                let after = |held: &Value| -> Result<bool> {
                    Ok(match held {
                        Value::Null => true,
                        clock => change.clock > as_clock(clock)?,
                    })
                };
                if !after(&r[0])? || as_clock(&r[1])? == change.clock || !after(&r[2])? {
                    continue;
                }
                let slot = (c.name.clone(), member, change.field.clone());
                if latest
                    .get(&slot)
                    .is_none_or(|held| held.clock < change.clock)
                {
                    latest.insert(slot, change);
                }
            }
        }
        let mut sets: BTreeMap<(String, Gid, usize), &Change> = BTreeMap::new();
        for ((collection, member, field), remote) in &latest {
            let Some(c) = self.registry.index(collection).map(|i| self.collection(i)) else {
                continue;
            };
            if let Some(s) = c.together_of(field) {
                let set = (collection.clone(), *member, s);
                if sets.get(&set).is_none_or(|held| held.clock < remote.clock) {
                    sets.insert(set, *remote);
                }
            }
        }
        let mut set_conflicts = Vec::new();
        for ((collection, member, s), write) in sets {
            let Some(c) = self.registry.index(&collection).map(|i| self.collection(i)) else {
                continue;
            };
            let fields = &c.together[s];
            let mut whole = Vec::new();
            for field in fields {
                let remote = changes.iter().find(|ch| {
                    one_write(ch, write) && ch.field == *field && ch.clock.node != cx.node
                });
                let edit = base_of(db, &collection, member, field)?;
                if let (Some(remote), Some(edit)) = (remote, edit) {
                    whole.push((field, remote, edit));
                }
            }
            if whole.len() < fields.len() {
                continue;
            }
            for field in fields {
                latest.remove(&(collection.clone(), member, field.clone()));
                db.exec(
                    "UPDATE main.fongo_bases SET reported = ?4
                     WHERE collection = ?1 AND gid = ?2 AND field = ?3",
                    &[
                        Value::Text(collection.clone()),
                        Value::Ref(member),
                        Value::Text(field.clone()),
                        Value::Text(write.clock.encode()),
                    ],
                )?;
            }
            let (canonical, key) = self.reported_as(db, &mut session, &collection, write.gid)?;
            let (_, first, (_, local, local_clock)) = &whole[0];
            let remote_won = wins(
                Strategy::Lww,
                Some((local, local_clock)),
                &first.value,
                &first.clock,
            );
            set_conflicts.push(SetConflict {
                collection,
                gid: canonical,
                key,
                fields: whole
                    .into_iter()
                    .map(|(field, remote, (base, local, _))| SetField {
                        field: field.clone(),
                        base,
                        local,
                        remote: remote.value.clone(),
                    })
                    .collect(),
                remote_won,
            });
        }
        let mut conflicts = Vec::new();
        for ((collection, member, field), remote) in latest {
            db.exec(
                "UPDATE main.fongo_bases SET reported = ?4 WHERE collection = ?1 AND gid = ?2 AND field = ?3",
                &[
                    Value::Text(collection.clone()),
                    Value::Ref(member),
                    Value::Text(field.clone()),
                    Value::Text(remote.clock.encode()),
                ],
            )?;
            let Some((base, local, local_clock)) = base_of(db, &collection, member, &field)? else {
                continue;
            };
            let (canonical, key) = self.reported_as(db, &mut session, &collection, remote.gid)?;
            let strategy = self
                .schema
                .collection(&collection)
                .and_then(|c| c.fields.iter().find(|f| f.name == field))
                .map_or(fongo_sync_core::Strategy::Lww, |f| f.strategy);
            conflicts.push(Conflict {
                collection,
                gid: canonical,
                key,
                base,
                remote_won: wins(
                    strategy,
                    Some((&local, &local_clock)),
                    &remote.value,
                    &remote.clock,
                ),
                field,
                local,
                remote: remote.value.clone(),
            });
        }
        db.check()?;
        Ok((conflicts, set_conflicts))
    }

    /// The id and the key of the row a conflict on `gid` is reported under: its group's
    /// canonical id, and the row holding the group, if one does.
    fn reported_as<S: fongo_sync_core::source::Source>(
        &self,
        db: &Db,
        session: &mut fongo_sync_core::eval::Session<'_, S>,
        collection: &str,
        gid: Gid,
    ) -> Result<(Gid, Option<String>)> {
        let canonical = session.target(collection, gid).map_or(gid, |t| t.canonical);
        let key = rows_of(db, collection, canonical)?
            .into_iter()
            .find(|(_, doomed)| !doomed)
            .map(|(k, _)| k);
        Ok((canonical, key))
    }

    /// Forgets the bases of local edits sent through outbox sequence `through`. An application
    /// calls it once it has read the shared log past the changes it appended, after which any
    /// change it meets was made knowing those edits, so is not a conflict with them.
    pub async fn release_bases(&self, conn: &mut SqliteConnection, through: i64) -> Result<()> {
        with_db(conn, |db| {
            db.atomically_writing(|db| {
                state(db)?.current()?;
                db.exec(
                    "DELETE FROM main.fongo_bases WHERE seq <= ?1",
                    &[Value::Int(through)],
                )?;
                Ok(())
            })
        })
        .await
    }

    /// An entity's merged field values, following its alias group, with `$deleted` among them.
    /// Empty when nothing is known of it. Each field is picked as the row picks it: a field in a
    /// set that changes together from the set's latest write, as [`Replica::written_here`] reads
    /// it, `Null` where that write's value for it has not arrived; any other field by its own
    /// strategy.
    pub async fn merged(
        &self,
        conn: &mut SqliteConnection,
        collection: &str,
        gid: Gid,
    ) -> Result<BTreeMap<String, Value>> {
        with_db(conn, |db| {
            db.reading(|db| {
                state(db)?.current()?;
                let Some(c) = self.schema.collection(collection) else {
                    return Ok(BTreeMap::new());
                };
                let ev = self.evaluator();
                let facts = Facts { db };
                let Ok(target) = ev.target(&facts, collection, gid) else {
                    return Ok(BTreeMap::new());
                };
                let members = if target.live.is_empty() {
                    target.members.clone()
                } else {
                    target.live.clone()
                };
                let mut out = BTreeMap::new();
                let in_set = |f: &str| c.together.iter().any(|s| s.iter().any(|n| n == f));
                let mut fields: Vec<&str> = c
                    .fields
                    .iter()
                    .map(|f| f.name.as_str())
                    .filter(|f| !in_set(f))
                    .collect();
                fields.push(fongo_sync_core::DELETED);
                for f in fields {
                    if let Some((value, _)) =
                        facts.register(&self.schema, collection, &members, f)?
                    {
                        out.insert(f.to_string(), value);
                    }
                }
                type Latest<'a> = (Hlc, BTreeMap<&'a str, (Value, Hlc)>);
                for set in &c.together {
                    let mut best: Option<Latest<'_>> = None;
                    for &m in &members {
                        let mut held = BTreeMap::new();
                        for f in set {
                            if let Some(entry) =
                                facts.register(&self.schema, collection, &[m], f)?
                            {
                                held.insert(f.as_str(), entry);
                            }
                        }
                        if let Some(at) = held.values().map(|(_, k)| *k).max()
                            && best.as_ref().is_none_or(|(latest, _)| at > *latest)
                        {
                            best = Some((at, held));
                        }
                    }
                    if let Some((at, held)) = best {
                        for f in set {
                            let value = match held.get(f.as_str()) {
                                Some((v, k)) if *k == at => v.clone(),
                                _ => Value::Null,
                            };
                            out.insert(f.clone(), value);
                        }
                    }
                }
                db.check()?;
                Ok(out)
            })
        })
        .await
    }

    /// Which replica made an entity, read from the facts alone, so replicas that hold the same
    /// changes agree and at most one answers [`Made::Here`]. `None` when no member of its group
    /// is live, nothing is known of it, or its group is past what the kernel evaluates.
    ///
    /// Each entity was made by the replica that last inserted a row for it, by clock. A minted
    /// entity gets a row inserted once; a natural key's entity gets one each time a replica
    /// inserts a row at the key, independently or after its removal, so a natural row found
    /// when its collection was first installed and inserted since elsewhere was made by that
    /// replica. A group of entities merged by identity or alias was made by the maker of its
    /// earliest-made live member, whichever row each replica keeps for it. Where that making is
    /// a row found when its collection was first installed, the group was made by no replica:
    /// it is [`Made::Adopted`] on every replica, and [`Replica::written_here`] is the question to
    /// ask of it. Values adopted for a field the registry gains later leave the answer as it was.
    ///
    /// While changes are in flight a replica answers from what it holds: a member whose making
    /// has not arrived makes the answer [`Made::Elsewhere`], and a replica that made a member
    /// answers [`Made::Here`] until the making of an earlier member reaches it, so two replicas
    /// can both answer it until each holds the other's.
    ///
    /// Nothing guarantees that any replica answers [`Made::Here`]. The maker may be gone, may no
    /// longer register the collection, or may have uninstalled and installed again, which gives
    /// it a new id and adopts its rows afresh, so a group with an identity becomes
    /// [`Made::Adopted`]. An application that waits for the maker to act needs its own way on
    /// for a maker that never does.
    ///
    /// Read in one savepoint, so from one state of the database. The savepoint holds a read lock
    /// while it lasts: in rollback-journal mode another connection's write waits for it, or fails
    /// at once with no busy timeout; in WAL mode writers are not blocked.
    pub async fn made(
        &self,
        conn: &mut SqliteConnection,
        collection: &str,
        gid: Gid,
    ) -> Result<Option<Made>> {
        with_db(conn, |db| {
            db.reading(|db| {
                state(db)?.current()?;
                let Some(origin) = self.origin_in(db, collection, gid)? else {
                    return Ok(None);
                };
                let node = node_of(db)?;
                Ok(Some(match origin.made {
                    Some(clock) if clock.wall_ms == 0 => Made::Adopted,
                    Some(clock) if clock.node == node => Made::Here,
                    _ => Made::Elsewhere,
                }))
            })
        })
        .await
    }

    /// Whether this replica made the latest of the writes behind the values `fields` of an
    /// entity's group show. Behind each field is its winning entry among the live members by the
    /// field's strategy, or for a field in a set that changes together, the latest write to the
    /// set; the latest of those, by clock, is the one that counts. Asked of one field, it is
    /// whether this replica wrote that field's value. Read from the facts alone, so of replicas
    /// that hold the same changes at most one answers `true`.
    ///
    /// A field no live member has written takes no part. A value adopted when a collection was
    /// first installed takes part like any other, written by the replica that adopted it. A
    /// reference counts the write that set it, whatever the entity it names has become, merged
    /// or given up. `None` when no named field has a write, no member is live, nothing is known
    /// of the entity, or its group is past what the kernel evaluates; [`Error::Registry`] when
    /// the collection declares no field of one of the names.
    ///
    /// A natural key's key fields keep only their earliest few writes
    /// ([`fongo_sync_core::model::KEY_ENTRIES`]), so for a key field the write that counts is the
    /// latest of those that holds the key, which can be an earlier maker than [`Replica::made`]
    /// names.
    ///
    /// While changes are in flight a replica answers from what it holds: two replicas that
    /// wrote named fields concurrently each answer `true` until each holds the other's write.
    ///
    /// The replica that answers `true` wrote from a row it held, but that row need not stand at
    /// the state the group's fields now show: a write it cannot make, such as one a unique index
    /// refuses, is held back, and its row stays at an older state. An application settling a
    /// clash acts on its own row of the entity that gives way, the one [`Replica::key_for_gid`]
    /// names, wherever it stands, and not only on rows it finds standing in the clash. Where a
    /// merge gives its row up, it keeps the group's row; where it removed its row while a member
    /// it had not seen lives on, its writes to the removed one no longer count; an entity whose
    /// owner goes is no longer live, so nothing answers. Beyond that, nothing guarantees the
    /// replica that answers `true` still has a row, or is still there to act.
    ///
    /// Read in one savepoint, so from one state of the database. The savepoint holds a read lock
    /// while it lasts: in rollback-journal mode another connection's write waits for it, or fails
    /// at once with no busy timeout; in WAL mode writers are not blocked.
    pub async fn written_here(
        &self,
        conn: &mut SqliteConnection,
        collection: &str,
        gid: Gid,
        fields: &[&str],
    ) -> Result<Option<bool>> {
        with_db(conn, |db| {
            db.reading(|db| {
                state(db)?.current()?;
                if let Some(c) = self.registry.index(collection).map(|i| self.collection(i))
                    && let Some(f) = fields
                        .iter()
                        .find(|f| !c.fields.iter().any(|d| d.name == **f))
                {
                    return Err(Error::Registry(format!(
                        "{collection} declares no field {f}"
                    )));
                }
                let Some(origin) = self.origin_in(db, collection, gid)? else {
                    return Ok(None);
                };
                let node = node_of(db)?;
                let latest = fields.iter().filter_map(|f| origin.fields.get(*f)).max();
                Ok(latest.map(|clock| clock.node == node))
            })
        })
        .await
    }

    fn origin_in(&self, db: &Db, collection: &str, gid: Gid) -> Result<Option<Origin>> {
        if self.registry.index(collection).is_none() {
            return Ok(None);
        }
        let ev = self.evaluator();
        let facts = Facts { db };
        let origin = ev.session(&facts).origin(collection, gid).ok().flatten();
        db.check()?;
        Ok(origin)
    }

    /// The id of the entity a local row holds, by the row's key as the change-capture triggers
    /// write it. The id is the group's own when the entity has been merged with others.
    pub async fn gid_for_key(
        &self,
        conn: &mut SqliteConnection,
        collection: &str,
        key: &str,
    ) -> Result<Option<Gid>> {
        with_db(conn, |db| {
            db.reading(|db| self.gid_for_key_in(db, collection, key))
        })
        .await
    }

    fn gid_for_key_in(&self, db: &Db, collection: &str, key: &str) -> Result<Option<Gid>> {
        state(db)?.current()?;
        if self.registry.index(collection).is_none() {
            return Ok(None);
        }
        let Some(m) = mapping(db, collection, key)? else {
            return Ok(None);
        };
        let ev = self.evaluator();
        let facts = Facts { db };
        let gid = ev
            .target(&facts, collection, m.gid)
            .map_or(m.gid, |t| t.canonical);
        db.check()?;
        Ok(Some(gid))
    }

    /// The key of the local row that holds an entity, or any entity merged with it.
    pub async fn key_for_gid(
        &self,
        conn: &mut SqliteConnection,
        collection: &str,
        gid: Gid,
    ) -> Result<Option<String>> {
        Ok(self.group_of(conn, collection, gid).await?.1)
    }

    /// The id an entity's group is known by, the entity's own when it is merged with none, as
    /// [`Conflict::gid`] gives it; and the key of the local row that holds the entity, or any
    /// entity merged with it, as [`Replica::key_for_gid`] finds it.
    pub async fn group_of(
        &self,
        conn: &mut SqliteConnection,
        collection: &str,
        gid: Gid,
    ) -> Result<(Gid, Option<String>)> {
        with_db(conn, |db| {
            db.reading(|db| {
                state(db)?.current()?;
                if self.registry.index(collection).is_none() {
                    return Ok((gid, None));
                }
                let ev = self.evaluator();
                let facts = Facts { db };
                let mut canonical = gid;
                let mut candidates = vec![gid];
                if let Ok(t) = ev.target(&facts, collection, gid) {
                    canonical = t.canonical;
                    candidates.insert(0, t.canonical);
                    candidates.extend(t.members);
                }
                db.check()?;
                for g in candidates {
                    if let Some((key, _)) =
                        rows_of(db, collection, g)?.into_iter().find(|(_, d)| !d)
                    {
                        return Ok((canonical, Some(key)));
                    }
                }
                Ok((canonical, None))
            })
        })
        .await
    }

    /// The global id of a row in a minted collection, once it has been collected or applied.
    /// A merged row names its group. For the row's own mapping see [`Replica::mapped_gids`].
    pub async fn gid_of(
        &self,
        conn: &mut SqliteConnection,
        collection: &str,
        local_id: i64,
    ) -> Result<Option<Gid>> {
        let key = tables::minted_key(local_id);
        with_db(conn, |db| {
            db.reading(|db| self.gid_for_key_in(db, collection, &key))
        })
        .await
    }

    /// [`Replica::gid_of`] of each of `local_ids`, in their order, read in one savepoint, so
    /// from one state of the database.
    pub async fn gids_of(
        &self,
        conn: &mut SqliteConnection,
        collection: &str,
        local_ids: &[i64],
    ) -> Result<Vec<Option<Gid>>> {
        with_db(conn, |db| {
            db.reading(|db| {
                state(db)?.current()?;
                if self.registry.index(collection).is_none() {
                    return Ok(vec![None; local_ids.len()]);
                }
                let ev = self.evaluator();
                let facts = Facts { db };
                let mut session = ev.session(&facts);
                let mut out = Vec::with_capacity(local_ids.len());
                for &id in local_ids {
                    let gid = match mapping(db, collection, &tables::minted_key(id))? {
                        Some(m) => Some(
                            session
                                .target(collection, m.gid)
                                .map_or(m.gid, |t| t.canonical),
                        ),
                        None => None,
                    };
                    out.push(gid);
                }
                db.check()?;
                Ok(out)
            })
        })
        .await
    }

    /// The entity recorded for each local id in a minted collection, in input order,
    /// including duplicates. Reads one snapshot within the caller's transaction, if any.
    /// Unknown collections, natural collections and ids without a mapping give `None`.
    ///
    /// Use this to remember which entity a local record referred to. A row retained after
    /// a merge can still have its own id where [`Replica::gids_of`] gives the group's id.
    /// A merge can also replace a mapping, even if both rows remain. Save any original
    /// ids you need before merging. A pending insertion can have no
    /// mapping yet, and a pending deletion or reuse of an id can still have the old one.
    /// Collect first if the caller needs those changes reflected.
    pub async fn mapped_gids(
        &self,
        conn: &mut SqliteConnection,
        collection: &str,
        local_ids: &[i64],
    ) -> Result<Vec<Option<Gid>>> {
        with_db(conn, |db| {
            db.reading(|db| {
                state(db)?.current()?;
                let minted = self.registry.collections().iter().any(|c| {
                    c.name == collection && matches!(c.key, Key::Minted { .. })
                });
                if !minted {
                    return Ok(vec![None; local_ids.len()]);
                }
                let mut params = [Value::Text(collection.into()), Value::Null];
                let mut out = Vec::with_capacity(local_ids.len());
                for &id in local_ids {
                    params[1] = Value::Int(id);
                    let rows = db.query(
                        "SELECT gid FROM main.fongo_ids WHERE collection = ?1 AND local = ?2 LIMIT 2",
                        &params,
                    )?;
                    out.push(match rows.as_slice() {
                        [] => None,
                        [row] => Some(as_gid(&row[0])?),
                        _ => return Err(Error::Corrupt("multiple mappings for one local id".into())),
                    });
                }
                Ok(out)
            })
        })
        .await
    }

    /// Every key of `collection` that [`Replica::gid_for_key`] answers for, with its answer, in
    /// key order, read at once from one state of the database: minted and natural collections
    /// alike, so that an application reads them all without reading the kernel's tables. Empty
    /// for a collection the registry lacks.
    pub async fn gids_in(
        &self,
        conn: &mut SqliteConnection,
        collection: &str,
    ) -> Result<Vec<(String, Gid)>> {
        with_db(conn, |db| {
            db.reading(|db| {
                state(db)?.current()?;
                if self.registry.index(collection).is_none() {
                    return Ok(Vec::new());
                }
                let rows = db.query(
                    "SELECT key, gid FROM main.fongo_ids WHERE collection = ?1 ORDER BY key",
                    &[Value::Text(collection.into())],
                )?;
                let ev = self.evaluator();
                let facts = Facts { db };
                let mut session = ev.session(&facts);
                let mut out = Vec::with_capacity(rows.len());
                for r in rows {
                    let gid = as_gid(&r[1])?;
                    let canonical = session.target(collection, gid).map_or(gid, |t| t.canonical);
                    out.push((as_text(&r[0])?.to_string(), canonical));
                }
                db.check()?;
                Ok(out)
            })
        })
        .await
    }

    /// Everything this replica holds that decides what its rows show; see [`Inspection`].
    pub async fn inspect(&self, conn: &mut SqliteConnection) -> Result<Inspection> {
        with_db(conn, |db| db.reading(|db| self.inspect_in(db))).await
    }

    fn inspect_in(&self, db: &Db) -> Result<Inspection> {
        state(db)?.current()?;
        let mut out = Inspection {
            node: meta_get(db, "node")?.map(|n| as_gid(&n)).transpose()?,
            ..Inspection::default()
        };
        let schema = &self.schema;
        let mut home: BTreeMap<Gid, (Hlc, String)> = BTreeMap::new();
        for r in db.query("SELECT gid, collection, first FROM main.fongo_claims", &[])? {
            let collection = as_text(&r[1])?.to_string();
            if schema.collection(&collection).is_none() {
                continue;
            }
            let claim = (as_clock(&r[2])?, collection);
            let gid = as_gid(&r[0])?;
            if home.get(&gid).is_none_or(|held| claim < *held) {
                home.insert(gid, claim);
            }
        }
        let mut entries: Kept = BTreeMap::new();
        for r in db.query(
            "SELECT collection, gid, field, value, is_ref, clock FROM main.fongo_shadow",
            &[],
        )? {
            let collection = as_text(&r[0])?.to_string();
            let gid = as_gid(&r[1])?;
            if home.get(&gid).is_none_or(|(_, c)| *c != collection) {
                continue;
            }
            entries
                .entry((collection, gid))
                .or_default()
                .entry(as_text(&r[2])?.to_string())
                .or_default()
                .push((loaded(&r[3], &r[4])?, as_clock(&r[5])?));
        }
        for ((collection, gid), fields) in &entries {
            let key: Vec<String> = match schema.collection(collection).map(|c| &c.identity) {
                Some(fongo_sync_core::model::Identity::Natural(key)) => key.clone(),
                _ => Vec::new(),
            };
            let picked = derived_key(collection, *gid, &key, fields);
            for (field, kept) in fields {
                let entry = match key.iter().position(|k| k == field) {
                    Some(i) => {
                        let value = picked
                            .as_ref()
                            .map(|p| p[i].clone())
                            .unwrap_or_else(|| kept[0].0.clone());
                        let clock = kept
                            .iter()
                            .filter(|(v, _)| same(v, &value))
                            .map(|(_, k)| *k)
                            .max()
                            .unwrap_or(kept[0].1);
                        (value, clock)
                    }
                    None => kept[0].clone(),
                };
                out.registers
                    .push((collection.clone(), *gid, field.clone(), entry.0, entry.1));
            }
        }
        let ev = self.evaluator();
        let facts = Facts { db };
        let mut session = ev.session(&facts);
        let mut grouped = BTreeSet::new();
        for (gid, (_, collection)) in &home {
            if grouped.contains(&(collection.clone(), *gid)) {
                continue;
            }
            let Ok(t) = session.target(collection, *gid) else {
                continue;
            };
            for m in &t.members {
                grouped.insert((collection.clone(), *m));
            }
            if t.members.len() > 1 {
                for m in &t.members {
                    out.aliases.push((collection.clone(), *m, t.canonical));
                }
            }
        }
        for r in db.query(
            "SELECT collection, key, gid, local, doomed FROM main.fongo_ids ORDER BY collection, key",
            &[],
        )? {
            let collection = as_text(&r[0])?.to_string();
            let key = as_text(&r[1])?.to_string();
            let gid = as_gid(&r[2])?;
            if r[4] == Value::Int(1) {
                out.leftover.push((collection.clone(), key.clone()));
            }
            if matches!(r[3], Value::Int(_)) {
                out.ids.push((collection, key, gid));
            }
        }
        for r in db.query("SELECT collection, gid FROM main.fongo_held", &[])? {
            let collection = as_text(&r[0])?.to_string();
            let gid = as_gid(&r[1])?;
            let canonical = session
                .target(&collection, gid)
                .map_or(gid, |t| t.canonical);
            out.held.push((collection, canonical));
        }
        for r in db.query(
            "SELECT collection, key FROM main.fongo_dirty
             UNION SELECT collection, key FROM main.fongo_found WHERE batch >= 0",
            &[],
        )? {
            out.uncollected
                .push((as_text(&r[0])?.to_string(), as_text(&r[1])?.to_string()));
        }
        for r in db.query("SELECT collection, key, field FROM main.fongo_pins", &[])? {
            out.pinned.push((
                as_text(&r[0])?.to_string(),
                as_text(&r[1])?.to_string(),
                as_text(&r[2])?.to_string(),
            ));
        }
        db.check()?;
        out.registers
            .sort_by(|a, b| (&a.0, a.1, &a.2).cmp(&(&b.0, b.1, &b.2)));
        out.aliases.sort();
        out.ids.sort();
        out.held.sort();
        out.held.dedup();
        out.leftover.sort();
        out.uncollected.sort();
        out.pinned.sort();
        Ok(out)
    }
}

/// The key, one kept value per key field, that derives a natural entity's gid.
fn derived_key(
    collection: &str,
    gid: Gid,
    key: &[String],
    fields: &BTreeMap<String, Vec<(Value, Hlc)>>,
) -> Option<Vec<Value>> {
    if key.is_empty() {
        return None;
    }
    let lists: Vec<Vec<Value>> = key
        .iter()
        .map(|k| {
            fields
                .get(k)
                .map(|e| e.iter().map(|(v, _)| v.clone()).collect())
                .unwrap_or_default()
        })
        .collect();
    let mut at = vec![0usize; lists.len()];
    if lists.iter().any(Vec::is_empty) {
        return None;
    }
    loop {
        let pick: Vec<Value> = lists.iter().zip(&at).map(|(l, i)| l[*i].clone()).collect();
        if Gid::derive(collection, &pick) == gid {
            return Some(pick);
        }
        let mut d = lists.len();
        loop {
            if d == 0 {
                return None;
            }
            d -= 1;
            at[d] += 1;
            if at[d] < lists[d].len() {
                break;
            }
            at[d] = 0;
        }
    }
}

pub(crate) fn key_fields(c: &Collection) -> &[String] {
    match &c.key {
        Key::Natural { fields } => fields,
        Key::Minted { .. } => &[],
    }
}

/// Gives the marks of an older layout the number of a write, in the order they were collected in
/// (by time, then by collection and key): marks of one time share a number, found rows (time 0)
/// take 0 and marks before that time less; [`count_past_marks`] then numbers the writes from now
/// on past them all.
fn number_marks(db: &Db) -> Result<()> {
    let columns = db.query(
        "SELECT name FROM main.pragma_table_info('fongo_dirty', 'main')",
        &[],
    )?;
    if columns.is_empty() || columns.iter().any(|r| r[0] == Value::Text("seq".into())) {
        return Ok(());
    }
    db.exec("DROP INDEX IF EXISTS main.fongo_dirty_order", &[])?;
    db.exec(
        "ALTER TABLE main.fongo_dirty ADD COLUMN seq INTEGER NOT NULL DEFAULT 0",
        &[],
    )?;
    db.exec(
        "UPDATE main.fongo_dirty SET seq = numbered.seq
           FROM (SELECT rowid AS id,
                        CASE WHEN at > 0
                             THEN dense_rank() OVER (PARTITION BY at > 0 ORDER BY at)
                             ELSE 1 - dense_rank() OVER (PARTITION BY at > 0 ORDER BY at DESC)
                        END AS seq
                   FROM main.fongo_dirty) AS numbered
          WHERE fongo_dirty.rowid = numbered.id",
        &[],
    )?;
    Ok(())
}

/// Puts the count of writes past every mark and past [`EXAMINED`]: the greatest of itself, the
/// highest number a mark holds and the last write collects looked through, a count that is
/// missing or not an integer taken as 0. Writes from now on are numbered past every row marked,
/// whatever became of the count, and none reads as looked at by a collect.
fn count_past_marks(db: &Db) -> Result<()> {
    db.exec(
        &format!(
            "INSERT INTO main.fongo_meta (key, value)
             SELECT '{WRITTEN}', max(0, COALESCE(max(seq), 0),
                    COALESCE((SELECT value FROM main.fongo_meta
                              WHERE key = '{EXAMINED}' AND typeof(value) = 'integer'), 0))
             FROM main.fongo_dirty WHERE true
             ON CONFLICT (key) DO UPDATE SET value = CASE
                WHEN typeof(value) = 'integer' AND value >= excluded.value THEN value
                ELSE excluded.value END"
        ),
        &[],
    )?;
    Ok(())
}

/// Whether any row is marked.
fn marked_past_start(db: &Db) -> Result<bool> {
    Ok(!db
        .query("SELECT 1 FROM main.fongo_dirty LIMIT 1", &[])?
        .is_empty())
}

/// The clock an alias from `from` to `to` is resent at, its entity's first clock in `collection`
/// being `first`: the first clock with the wall time and counter of `first`, or the next counter,
/// that is later than `first`, on a node no replica is: one derived from the alias alone.
fn resent_alias_clock(collection: &str, from: Gid, to: Gid, first: Hlc) -> Hlc {
    let node = Gid::derive(
        "fongo-sync/v1/resent-alias",
        &[
            Value::Text(collection.into()),
            Value::Ref(from),
            Value::Ref(to),
        ],
    );
    let at = |wall_ms, counter| Hlc {
        wall_ms,
        counter,
        node,
    };
    let same = at(first.wall_ms, first.counter);
    if same > first {
        return same;
    }
    match first.counter.checked_add(1) {
        Some(counter) => at(first.wall_ms, counter),
        None => at(first.wall_ms.saturating_add(1), 0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outbox_changes_keep_the_decoded_text_and_blob_buffers() {
        let clock = Hlc {
            wall_ms: 1,
            counter: 2,
            node: Gid([3; 16]),
        };
        let bytes = |v: &Value| match v {
            Value::Text(t) => t.as_ptr(),
            Value::Blob(b) => b.as_ptr(),
            _ => panic!("expected text or a blob"),
        };
        for payload in [Value::Text("a\0b".into()), Value::Blob(vec![0, 255, 0])] {
            let original = bytes(&payload);
            let (through, change) = outboxed(vec![
                Value::Int(7),
                Value::Text("items".into()),
                Value::Blob(vec![4; 16]),
                Value::Text("data".into()),
                payload,
                Value::Int(0),
                Value::Text(clock.encode()),
            ])
            .unwrap();
            assert_eq!(through, 7);
            assert_eq!(change.clock, clock);
            assert_eq!(bytes(&change.value), original);
        }
    }
}
