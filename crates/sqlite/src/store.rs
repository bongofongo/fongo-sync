//! The facts `fongo_sync_core::source` describes, kept in the kernel's tables and read back
//! through the indexed questions of [`Source`].

use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};

use fongo_sync_core::model::Schema;
use fongo_sync_core::source::{Alias, Body, Claim, Entry, Fact, Slot, Source, keep};
use fongo_sync_core::{Gid, Hlc, Value};

use crate::db::{Db, as_gid, as_text, loaded, stored};
use crate::error::{Error, Result};
use crate::registry::Registry;
use crate::tables::{KERNEL_VARIABLES, LEAVES};

/// The kernel's own tables. Layout 9: facts as `source::admit` keeps them, a row image and the
/// entity each local row stands for, the rows written since the last collect with the number of
/// each one's last write, what waits, the rows a first install found that it has not adopted
/// yet, and indexes of the values kept that may be file references and of what waits by entity.
///
/// # Adopting found rows in steps
///
/// A collection's first install adopts the rows its table already holds, as the oldest writes
/// there are. Whole, it marks them and collects them at once. In steps (`install_step`), the
/// transaction that begins the install records each found row instead, in `fongo_found`: its
/// values as they stand then, the gid a whole install would mint for it, and the counter of the
/// adoption clock a whole install would give it, both in the order a whole install takes them.
/// Later steps adopt those records, never the table, so what the application writes after the
/// install began is an ordinary edit against the record, collected once every record is adopted,
/// as it would be after a whole install made when the stepped one began.
///
/// The records are adopted in batches. A batch holds every found row that collecting could find
/// to be one entity with another (rows with equal identities or natural keys, their references
/// read as the batches they name), and every row on a cycle of references among found rows, and
/// batches are taken in an order in which a row comes after the rows it names. So no step finds
/// a row to be one with a row a later step adopts, and every reference a step records names a row
/// already adopted or adopted with it. A step takes whole batches until it has about the rows
/// asked for.
///
/// A step that adopts reads no marked row and is checked against none: in the install it stands
/// for, every write made after the install began comes after every adoption. What it writes to
/// a row the application has written since, it writes only to fields the application has left
/// as the kernel last saw them; the image takes the rest, so the later collect finds the
/// application's values as its edits, as it would have after the whole install. Until every
/// record is adopted, a collect or an apply adopts the rest first, whole, and an install made
/// meanwhile goes on with them. A found row that cannot be adopted yet is marked as a whole
/// install would leave it. A collection that already holds entities from elsewhere, which its
/// found rows may be one with, is not recorded: what is found with it is marked and adopted
/// whole by the next step, so aliases take the clocks a whole install gives them. The registry
/// the rows were recorded under is kept with them; a
/// registry that differs, at an install, a resume or any call, first adopts every record under
/// it, whole, so a change of registry meets them as it meets rows a whole install adopted.
/// Suspending adopts every record first, whole, while the tables still match that registry, so
/// a schema changed while suspended never meets a record.
///
/// # Values that may name files
///
/// `fongo_shadow_files` and `fongo_foreign_files` index, by value, every kept value and every
/// change held for a collection this registry lacks that is a blob whose first byte is a
/// [`FileRef`](fongo_sync_protocol::FileRef)'s format, whatever its collection and field, and
/// `fongo_pins_files` the values pinned fields show, so that whether anything held names a
/// content is one range lookup (the references to one content, at every size, are adjacent),
/// and the files held are read in order without reading anything else. A value that is not a
/// reference is cheap to index and skipped where it is read.
///
/// # Upgrades
///
/// Layouts 3 to 8 are upgraded in place by the next install or suspend, in its transaction.
/// Layout 3 gains the empty `fongo_found` table; layouts 3 and 4 gain the indexes of values that
/// may name files, and the column `shown` of `fongo_pins` with its index, filled from the rows by
/// that install, or by the resume after that suspend (and by the suspend itself where the tables
/// already hold the pinned column). Layouts 3, 4 and 5 gain the column `seq` of `fongo_dirty` and
/// the index of marks in collecting order on it: the rows marked then are numbered in the order
/// they were collected in before (by the time of their last write, then by collection and key),
/// rows marked with one time sharing one number, found rows (time 0) taking 0 and any marked before
/// that time less, so the upgrade changes nothing about how they are collected; [`WRITTEN`] starts
/// past the greatest number, and the install puts back every capture trigger, now numbering writes.
/// Every install also puts [`WRITTEN`] back past every mark and past [`EXAMINED`] if it was lost
/// or is not an integer.
/// Layouts 3 to 7 gain the column `cleared` of `fongo_dirty`, NULL in every mark there is: what
/// cleared a reference before the upgrade is not known, so it is sent as it was. The install puts
/// back the capture triggers, which fill it.
/// Layouts 3 to 8 gain the index of `fongo_outbox`, built from all that waits to be sent: about a
/// second and a half for a million changes on a slow laptop, once.
/// Every upgrade from before layout 7 also records, for each collection the tables hold anything
/// of, that the keys a build of the earlier layout kept, under a SQLite writing reals otherwise than the kernel, are
/// still to be moved, which the first install, resume, collect or apply under a SQLite writing
/// them as the kernel does, whose registry holds the collection, then does once (`rekey`).
/// Everything else is kept as it was. The move is one way: a build of layout
/// 3 or 4 refuses to install over layout 9, as over any layout it does not know. It must: its
/// capture triggers would mark rows without a number; besides, the registry recorded with found
/// rows (`found_registry`) may hold a field of the file kind, which a build of layout 3 or 4 cannot
/// read, and pins it would write leave `shown` empty. A build of layout 3 or 4 calling `collect` or
/// `apply` without installing first is not refused; an application installs at every open. A build
/// of layout 5 to 8 refuses every call on layout 9, changing nothing, so none keeps a store
/// under its own keys after this build has moved them, or lays triggers that leave `cleared` out.
/// This build refuses every call on a later layout, and every call but an install, a resume, a suspend, an uninstall or asking whether capture is
/// suspended on layouts 3 to 8.
pub(crate) const TABLES: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS main.fongo_meta (key TEXT PRIMARY KEY, value)",
    // The smallest clock among a gid's facts in each collection.
    "CREATE TABLE IF NOT EXISTS main.fongo_claims (
        gid BLOB NOT NULL,
        collection TEXT NOT NULL,
        first TEXT NOT NULL,
        PRIMARY KEY (gid, collection)) WITHOUT ROWID",
    "CREATE INDEX IF NOT EXISTS main.fongo_claims_collection ON fongo_claims (collection, gid)",
    // Every kept entry of every field: one for most fields, a few for a natural key's.
    "CREATE TABLE IF NOT EXISTS main.fongo_shadow (
        collection TEXT NOT NULL,
        gid BLOB NOT NULL,
        field TEXT NOT NULL,
        value,
        is_ref INTEGER NOT NULL DEFAULT 0,
        clock TEXT NOT NULL)",
    "CREATE INDEX IF NOT EXISTS main.fongo_shadow_entity ON fongo_shadow (collection, gid, field)",
    "CREATE INDEX IF NOT EXISTS main.fongo_shadow_value ON fongo_shadow (collection, field, value, is_ref, gid)",
    "CREATE INDEX IF NOT EXISTS main.fongo_shadow_files ON fongo_shadow (value, collection, field)
        WHERE is_ref = 0 AND value >= x'01' AND value < x'02'",
    "CREATE TABLE IF NOT EXISTS main.fongo_alias (
        collection TEXT NOT NULL,
        a BLOB NOT NULL,
        b BLOB NOT NULL,
        PRIMARY KEY (a, b, collection)) WITHOUT ROWID",
    "CREATE INDEX IF NOT EXISTS main.fongo_alias_b ON fongo_alias (b)",
    // Changes to collections this registry does not have, and the greatest value of an
    // undeclared field where it differs from the latest, kept for a registry that declares it.
    "CREATE TABLE IF NOT EXISTS main.fongo_foreign (
        collection TEXT NOT NULL,
        gid BLOB NOT NULL,
        field TEXT NOT NULL,
        value,
        is_ref INTEGER NOT NULL DEFAULT 0,
        clock TEXT NOT NULL,
        PRIMARY KEY (collection, gid, field, clock))",
    "CREATE INDEX IF NOT EXISTS main.fongo_foreign_files ON fongo_foreign (value, collection, field)
        WHERE is_ref = 0 AND value >= x'01' AND value < x'02'",
    // Each local row: the entity it stands for, and its image. `local` is a minted row's id.
    "CREATE TABLE IF NOT EXISTS main.fongo_ids (
        collection TEXT NOT NULL,
        key TEXT NOT NULL,
        gid BLOB NOT NULL,
        local INTEGER,
        image BLOB NOT NULL,
        doomed INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (collection, key))",
    "CREATE INDEX IF NOT EXISTS main.fongo_ids_gid ON fongo_ids (collection, gid)",
    "CREATE INDEX IF NOT EXISTS main.fongo_ids_local ON fongo_ids (collection, local)",
    // A row marked as written since the last collect: when the clock read at its last write,
    // and `seq`, the number of that write (see [`WRITTEN`]); 0 for a row found at a first install.
    // `cleared` is `seq` while every write since the last collect only cleared references whose
    // targets were gone, as `ON DELETE SET NULL` does (see `tables::triggers`): any other write
    // gives the row another number, so nothing needs to reset it. It is the number of the removal
    // of a target, negated, while that is not known to be done. In the mark of
    // a row others refer to, it is `seq` once the row is removed, until one is written there
    // again, and a number past `seq`, negated, from when a removal begins; `gone` is then, unless
    // it is more than 0, the count of removals begun and not done, negated.
    "CREATE TABLE IF NOT EXISTS main.fongo_dirty (
        collection TEXT NOT NULL,
        key TEXT NOT NULL,
        at INTEGER NOT NULL,
        gone INTEGER NOT NULL DEFAULT 0,
        seq INTEGER NOT NULL,
        cleared INTEGER,
        PRIMARY KEY (collection, key))",
    // The order rows are collected in, so a bounded step reads only the rows it takes.
    "CREATE INDEX IF NOT EXISTS main.fongo_dirty_order ON fongo_dirty (seq, collection, key)",
    "CREATE TABLE IF NOT EXISTS main.fongo_outbox (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        collection TEXT NOT NULL,
        gid BLOB NOT NULL,
        field TEXT NOT NULL,
        value,
        is_ref INTEGER NOT NULL DEFAULT 0,
        clock TEXT NOT NULL)",
    // What waits of one entity. By its id alone, which entities of two collections as good as
    // never share: every change sent pays for the index when it is put here and when it goes.
    // Simulated in SQL with 200,000 changes waiting, in WAL: collecting them wrote 14 % more pages
    // (374,000 for 328,000), acknowledging them all 44,500 pages for 6,300 (1.8 s for 0.4 s), and
    // the file was about 30 % larger while they waited. Without it each apply that deletes a row
    // written here read the whole outbox, which took 3.9 s. An upgrade builds it inside the
    // install's write transaction, at about 2 s for each million changes waiting.
    "CREATE INDEX IF NOT EXISTS main.fongo_outbox_gid ON fongo_outbox (gid)",
    "CREATE TABLE IF NOT EXISTS main.fongo_held (
        collection TEXT NOT NULL,
        gid BLOB NOT NULL,
        PRIMARY KEY (collection, gid)) WITHOUT ROWID",
    // A field the application kept as this replica's own on resuming, or that holds a greatest
    // value a trigger of the application's put there and that is not sent, and the merged value it
    // stands against.
    "CREATE TABLE IF NOT EXISTS main.fongo_pins (
        collection TEXT NOT NULL,
        key TEXT NOT NULL,
        field TEXT NOT NULL,
        against,
        is_ref INTEGER NOT NULL DEFAULT 0,
        shown,
        PRIMARY KEY (collection, key, field))",
    // What a pinned field shows, where it may be a file reference.
    "CREATE INDEX IF NOT EXISTS main.fongo_pins_files ON fongo_pins (shown, collection, field)
        WHERE shown >= x'01' AND shown < x'02'",
    // A found row a first install in steps records: its batch (-1 once adopted, kept until
    // every one is), the gid and the counter of the adoption clock a whole install would give
    // it, and its values when the install began. In batch -2, what a trigger of the
    // application's put in a row it made during an apply, while that row waits to be sent, or for
    // the user to edit it where no other replica can have its record. In batch -3, a piece of a
    // received value longer than the connection stores (`crate::long`).
    "CREATE TABLE IF NOT EXISTS main.fongo_found (
        collection TEXT NOT NULL,
        key TEXT NOT NULL,
        batch INTEGER NOT NULL,
        gid BLOB,
        seq INTEGER NOT NULL,
        image BLOB NOT NULL,
        PRIMARY KEY (collection, key))",
    "CREATE INDEX IF NOT EXISTS main.fongo_found_batch ON fongo_found (batch, collection, key)",
    "CREATE TABLE IF NOT EXISTS main.fongo_bases (
        collection TEXT NOT NULL,
        gid BLOB NOT NULL,
        field TEXT NOT NULL,
        key TEXT,
        base,
        base_is_ref INTEGER NOT NULL DEFAULT 0,
        base_clock TEXT,
        local,
        local_is_ref INTEGER NOT NULL DEFAULT 0,
        local_clock TEXT NOT NULL,
        seq INTEGER NOT NULL,
        reported TEXT,
        PRIMARY KEY (collection, gid, field))",
];

pub(crate) const LAYOUT: i64 = 9;

/// Earlier layouts the next install upgrades in place, adding what `TABLES` adds.
pub(crate) const UPGRADES: &[i64] = &[3, 4, 5, 6, 7, 8];

/// The `fongo_meta` key that counts the writes the capture triggers mark: each one adds one and
/// stamps the row it marks with the count, in the transaction of the write; an update adds two,
/// and where it moves a row to another key, marks the key it left with the first. Nothing lowers it,
/// so of two marks the later write's has the greater number, whatever the wall clock read. Lost,
/// or not an integer, the next write counts on past every mark and past [`EXAMINED`].
pub(crate) const WRITTEN: &str = "written";

/// The `fongo_meta` key holding the number of the last write through which collects have looked
/// at every mark: a row still marked with that number or a lower one was held back by the collect
/// that looked at it. Each collect raises it and nothing lowers it: a count of writes lost goes on
/// past it. Missing, or not an integer, it reads as 0.
pub(crate) const EXAMINED: &str = "marks_examined";

/// The `fongo_meta` key that has the capture triggers mark nothing while it holds 1: an
/// operation's own writes to the application's tables are no edits. Set before the first of them
/// and put back to 0 in the same transaction.
pub(crate) const APPLYING: &str = "applying";

/// What makes a kernel value one that may be a file reference: the condition of the indexes of
/// such values in [`TABLES`], word for word, or a query naming it cannot use them.
pub(crate) const MAY_NAME_A_FILE: &str = "is_ref = 0 AND value >= x'01' AND value < x'02'";

/// The `fongo_meta` key that records that an upgrade gave `fongo_pins` its column `shown` and the
/// next install or resume has still to fill it from the rows.
pub(crate) const PINS_UNSHOWN: &str = "pins_unshown";

/// The `fongo_meta` key that records that capture is suspended: set by `suspend` with dropping
/// the triggers, removed by `resume` with putting them back.
pub(crate) const SUSPENDED: &str = "suspended";

/// The `fongo_meta` key that holds which changes in the outbox are not new work, as ranges of
/// their sequences, `first-last` between commas: those [`crate::Replica::resend`] put there again,
/// which others may have seen, and those an upgrade of the registry recorded, which nobody made.
/// A range the outbox holds nothing of any more is dropped when the next is noted.
pub(crate) const NOT_WORK: &str = "outbox_not_work";

/// What the kernel's tables are, as every operation reads them before anything else.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum State {
    /// There are none.
    Absent,
    /// [`LAYOUT`], and whether suspending was recorded.
    Current { suspended: bool },
    /// An earlier layout in [`UPGRADES`].
    Older(i64),
    /// A layout later than [`LAYOUT`].
    Newer(i64),
    /// An earlier layout this build does not upgrade, or none recorded.
    Unknown(Option<i64>),
    /// Some of the tables of the layout recorded, or the record itself, are missing.
    Partial,
}

impl State {
    /// Whether suspending was recorded, for an operation that needs the tables at [`LAYOUT`].
    pub(crate) fn current(self) -> Result<bool> {
        match self {
            State::Current { suspended } => Ok(suspended),
            State::Absent => Err(Error::NotInstalled),
            State::Older(found) => Err(Error::OlderLayout {
                found,
                known: LAYOUT,
            }),
            State::Newer(found) => Err(Error::NewerLayout {
                found,
                known: LAYOUT,
            }),
            State::Unknown(found) => Err(Error::UnknownLayout {
                found,
                known: LAYOUT,
            }),
            State::Partial => Err(Error::Corrupt(
                "some of the kernel's tables are missing; uninstall them".into(),
            )),
        }
    }
}

/// The tables [`TABLES`] makes.
pub(crate) fn kernel_tables() -> impl Iterator<Item = &'static str> {
    TABLES.iter().filter_map(|sql| {
        sql.strip_prefix("CREATE TABLE IF NOT EXISTS main.")
            .and_then(|rest| rest.split([' ', '(']).next())
    })
}

/// The table layout 4 added to layout 3; layout 5 added indexes and a column of `fongo_pins`;
/// layout 6 the column `seq` of `fongo_dirty`; layout 7 nothing; layout 8 its column `cleared`;
/// layout 9 an index of `fongo_outbox`.
const ADDED: &str = "fongo_found";

/// The suffixes of the capture triggers named `fongo_<collection>_<suffix>`; the fourth, for a
/// row whose key changed, is [`MOVED`].
const CAPTURE: [&str; 3] = ["ai", "au", "ad"];

/// The suffix of the trigger that captures a row whose key an update changed.
const MOVED: &str = "$moved_au";

/// What [`read`] finds of the kernel in the database.
pub(crate) struct Kernel {
    pub state: State,
    /// Whether a suspension is recorded, whatever the layout.
    pub flagged: bool,
    /// Application tables whose constraints can silently replace another row.
    pub replacing: BTreeSet<String>,
    /// The text of each application table's definition, by its name in lower case.
    pub definitions: BTreeMap<String, String>,
    /// The collections ever adopted.
    pub adopted: BTreeSet<String>,
    /// The kernel's triggers, by name, with the table each is on.
    triggers: BTreeMap<String, String>,
    /// Triggers that rely on companion triggers for key moves or replacements.
    leaving: BTreeSet<String>,
}

impl Kernel {
    /// Whether a collection ever adopted is not in `registry`: a program of another version of
    /// the application, sharing the database, installed it, and what waits of it, a mark or a
    /// row held back, waits for a registry that has it.
    pub(crate) fn exceeds(&self, registry: &Registry) -> bool {
        self.beyond(registry).next().is_some()
    }

    /// The collections ever adopted that are not in `registry`.
    pub(crate) fn beyond<'a>(&'a self, registry: &'a Registry) -> impl Iterator<Item = &'a str> {
        let adopted = self.adopted.iter().map(String::as_str);
        adopted.filter(|c| registry.index(c).is_none())
    }

    /// The tables, in lower case, that any capture trigger of `collection` is on.
    pub(crate) fn captured(&self, collection: &str) -> BTreeSet<String> {
        CAPTURE
            .iter()
            .filter_map(|suffix| self.triggers.get(&format!("fongo_{collection}_{suffix}")))
            .map(|table| table.to_ascii_lowercase())
            .collect()
    }

    /// Whether `collection` was adopted and lacks any of its capture triggers on `table`, the
    /// trigger for rows whose key changed among them where its update trigger leaves those: a
    /// suspend dropped them, or a build that recorded none, or the application rebuilt the
    /// table, or renamed it away and took them along.
    pub(crate) fn lost(&self, collection: &str, table: &str) -> bool {
        // A build from before a moved row had its own trigger lays one for every update, which
        // leaves nothing to another: after its install none is missing.
        let moved = self.leaving.contains(&format!("fongo_{collection}_au"))
            && !self
                .triggers
                .get(&format!("fongo_{collection}{MOVED}"))
                .is_some_and(|on| on.eq_ignore_ascii_case(table));
        let replacing = self.leaving.contains(&format!("fongo_{collection}_ai"))
            && ["ai", "au"].iter().any(|suffix| {
                !self
                    .triggers
                    .get(&format!("fongo_{collection}$replace_{suffix}"))
                    .is_some_and(|on| on.eq_ignore_ascii_case(table))
            });
        self.adopted.contains(collection)
            && (moved || replacing || self.on(collection, table, false).len() < CAPTURE.len())
    }

    /// The collections ever adopted that lack any capture trigger, judged without a registry, on
    /// the table their insert trigger is on: [`Kernel::lost`] of each. A table renamed away with
    /// its triggers keeps them, so it is not found here.
    pub(crate) fn lost_by_triggers(&self) -> Vec<String> {
        self.adopted
            .iter()
            .filter(|c| {
                self.triggers
                    .get(&format!("fongo_{c}_ai"))
                    .is_none_or(|table| self.lost(c, table))
            })
            .cloned()
            .collect()
    }

    /// Whether the marks `collection`'s triggers left can be told from writes to another table:
    /// a suspend is recorded, which dropped every trigger while each was on its own table, or
    /// one of them is still on `table` and none elsewhere. Renaming a table moves its triggers
    /// with it, and dropping it drops them, so with none on `table` and none recorded,
    /// they may have marked writes to a table renamed away before it went.
    pub(crate) fn marks_trusted(&self, collection: &str, table: &str) -> bool {
        self.on(collection, table, true).is_empty()
            && (self.flagged || !self.on(collection, table, false).is_empty())
    }

    /// The capture triggers of `collection` on `table`, or with `elsewhere` on any other.
    fn on(&self, collection: &str, table: &str, elsewhere: bool) -> Vec<&'static str> {
        CAPTURE
            .into_iter()
            .filter(|suffix| {
                self.triggers
                    .get(&format!("fongo_{collection}_{suffix}"))
                    .is_some_and(|on| on.eq_ignore_ascii_case(table) != elsewhere)
            })
            .collect()
    }
}

/// Reads [`Kernel`] in one statement: indexed reads of `fongo_meta` and one pass over the
/// schema for the kernel's tables and triggers and the text of the application's tables.
pub(crate) fn read(db: &Db) -> Result<Kernel> {
    let schema = format!(
        "SELECT type, name, tbl_name,
                CASE WHEN type = 'table' THEN
                    CASE WHEN name NOT LIKE 'fongo!_%' ESCAPE '!' THEN sql END
                ELSE instr(sql, '{LEAVES}') > 0 END
           FROM main.sqlite_master
          WHERE type = 'table' OR (type = 'trigger' AND name LIKE 'fongo!_%' ESCAPE '!')"
    );
    let mut replacing = BTreeSet::new();
    let mut definitions = BTreeMap::new();
    let mut table = |name: &str, definition: &Value| {
        if let Value::Text(sql) = definition {
            let name = name.to_ascii_lowercase();
            if crate::tables::replaces_on_conflict(sql) {
                replacing.insert(name.clone());
            }
            definitions.insert(name, sql.clone());
        }
    };
    let rows = match db.query(
        &format!(
            "SELECT 'meta', key, value, 0 FROM main.fongo_meta WHERE key IN ('layout', 'suspended')
             UNION ALL
             SELECT 'meta', key, value, 0 FROM main.fongo_meta
              WHERE key > 'adopted:' AND key < 'adopted;'
             UNION ALL
             {schema}"
        ),
        &[],
    ) {
        Ok(rows) => rows,
        Err(e) => {
            let mut there = BTreeSet::new();
            for r in db.query(&schema, &[])? {
                if as_text(&r[0])? == "table" {
                    let name = as_text(&r[1])?;
                    table(name, &r[3]);
                    there.insert(name.to_string());
                }
            }
            if there.contains("fongo_meta") {
                return Err(e);
            }
            let state = if kernel_tables().any(|t| there.contains(t)) {
                State::Partial
            } else {
                State::Absent
            };
            return Ok(Kernel {
                state,
                flagged: false,
                replacing,
                definitions,
                adopted: BTreeSet::new(),
                triggers: BTreeMap::new(),
                leaving: BTreeSet::new(),
            });
        }
    };
    let (mut layout, mut flagged) = (None, false);
    let mut adopted = BTreeSet::new();
    let mut tables = BTreeSet::new();
    let mut triggers = BTreeMap::new();
    let mut leaving = BTreeSet::new();
    for r in rows {
        let name = as_text(&r[1])?;
        match as_text(&r[0])? {
            "meta" if name == "layout" => layout = Some(r[2].clone()),
            "meta" if name == SUSPENDED => flagged = true,
            "meta" => {
                if let Some(collection) = name.strip_prefix("adopted:") {
                    adopted.insert(collection.to_string());
                }
            }
            "table" => {
                table(name, &r[3]);
                tables.insert(name.to_string());
            }
            _ => {
                triggers.insert(name.to_string(), as_text(&r[2])?.to_string());
                if r[3] == Value::Int(1) {
                    leaving.insert(name.to_string());
                }
            }
        }
    }
    Ok(Kernel {
        state: laid_out(layout, flagged, &tables),
        flagged,
        replacing,
        definitions,
        adopted,
        triggers,
        leaving,
    })
}

/// SQLite's list of tables, named so that no object of its name stands in for it: a temporary one
/// is not in `main`, and a table of its name in `main` fails the statement, as it is called.
pub(crate) const TABLE_LIST: &str = "main.pragma_table_list(NULL)";

/// [`State`] in one statement: indexed reads of `fongo_meta`, and which of the kernel's tables
/// the connection's schema holds, which [`TABLE_LIST`] reads without the pass over
/// `sqlite_master` that [`read`] makes for the triggers.
pub(crate) fn state(db: &Db) -> Result<State> {
    let names: Vec<String> = kernel_tables().map(|t| format!("'{t}'")).collect();
    let rows = db.query(
        &format!(
            "SELECT 'meta', key, value FROM main.fongo_meta WHERE key IN ('layout', '{SUSPENDED}')
             UNION ALL
             SELECT 'table', name, NULL FROM {TABLE_LIST}
              WHERE schema = 'main' AND type <> 'view' AND name IN ({})",
            names.join(", ")
        ),
        &[],
    );
    // Without `fongo_meta`, or with a table named as the list, `read` answers.
    let Ok(rows) = rows else {
        return Ok(read(db)?.state);
    };
    let (mut layout, mut flagged) = (None, false);
    let mut tables = BTreeSet::new();
    for r in rows {
        let name = as_text(&r[1])?;
        match as_text(&r[0])? {
            "meta" if name == "layout" => layout = Some(r[2].clone()),
            "meta" => flagged = true,
            _ => {
                tables.insert(name.to_string());
            }
        }
    }
    Ok(laid_out(layout, flagged, &tables))
}

/// What a recorded `layout`, a recorded suspension and the kernel's tables there make.
fn laid_out(layout: Option<Value>, flagged: bool, tables: &BTreeSet<String>) -> State {
    let core = kernel_tables()
        .filter(|t| *t != ADDED)
        .all(|t| tables.contains(t));
    match layout {
        Some(Value::Int(LAYOUT)) if core && tables.contains(ADDED) => {
            State::Current { suspended: flagged }
        }
        Some(Value::Int(LAYOUT)) => State::Partial,
        Some(Value::Int(found)) if found > LAYOUT => State::Newer(found),
        Some(Value::Int(3)) if core => State::Older(3),
        Some(Value::Int(found)) if UPGRADES.contains(&found) && core && tables.contains(ADDED) => {
            State::Older(found)
        }
        Some(Value::Int(found)) if UPGRADES.contains(&found) => State::Partial,
        Some(Value::Int(found)) => State::Unknown(Some(found)),
        _ => State::Unknown(None),
    }
}

pub(crate) fn as_clock(value: &Value) -> Result<Hlc> {
    Hlc::decode(as_text(value)?).ok_or_else(|| Error::Corrupt("a clock does not parse".into()))
}

fn clock_text(clock: &Hlc) -> Value {
    Value::Text(clock.encode())
}

/// What keeping one fact did.
#[cfg_attr(test, derive(Debug))]
pub(crate) struct Kept {
    /// Whether anything kept changed.
    pub changed: bool,
    /// Whether nothing kept could have come from this fact before: it gave its entity its first
    /// claim in the collection or an earlier one, added an alias, or wrote a field that held no
    /// entry. No fact is ever removed, whatever the strategies, so a fact kept once is never new.
    pub new: bool,
    /// Whether the field held an entry at the fact's clock with another value.
    pub tied: bool,
    /// The value of a field's entry the fact replaced, if one went.
    pub replaced: Option<Value>,
}

/// What is known of the facts about some gids while a batch is kept, so that keeping it asks and
/// writes nothing the answer to which is known: that a row new to the facts holds no entry of any
/// field, and that a claim already made is no later than a change. It must hold every claim of
/// each gid it names, and nothing else may write the facts while it is used.
#[derive(Default)]
pub(crate) struct Known {
    claims: HashMap<Gid, Vec<Claim>>,
    /// The entities first claimed in a collection since, each with the fields written since:
    /// they hold no entry of any other, as every fact kept of a field is kept with a claim.
    fresh: HashMap<(String, Gid), BTreeSet<String>>,
}

/// The facts, answering the evaluator.
pub(crate) struct Facts<'a> {
    pub db: &'a Db,
}

impl Facts<'_> {
    fn entries_of(&self, collection: &str, gid: Gid, field: &str) -> Result<Vec<(Value, Hlc)>> {
        let rows = self.db.query(
            "SELECT value, is_ref, clock FROM main.fongo_shadow
              WHERE collection = ?1 AND gid = ?2 AND field = ?3",
            &[
                Value::Text(collection.into()),
                Value::Ref(gid),
                Value::Text(field.into()),
            ],
        )?;
        rows.iter()
            .map(|r| Ok((loaded(&r[0], &r[1])?, as_clock(&r[2])?)))
            .collect()
    }

    /// Claims the fact's entity for its collection at the fact's clock, unless an earlier or
    /// equal claim stands. Returns whether anything changed.
    fn claim(&self, fact: &Fact, known: &mut Known) -> Result<bool> {
        let claims = known.claims.get_mut(&fact.gid);
        let standing = claims
            .as_ref()
            .and_then(|claims| claims.iter().position(|c| c.collection == fact.collection));
        if let (Some(claims), Some(i)) = (&claims, standing)
            && claims[i].first <= fact.clock
        {
            return Ok(false);
        }
        let claimed = self.db.exec(
            "INSERT INTO main.fongo_claims (gid, collection, first) VALUES (?1, ?2, ?3)
             ON CONFLICT (gid, collection) DO UPDATE SET first = excluded.first
              WHERE excluded.first < fongo_claims.first",
            &[
                Value::Ref(fact.gid),
                Value::Text(fact.collection.clone()),
                clock_text(&fact.clock),
            ],
        )? > 0;
        match (claims, standing) {
            (Some(claims), Some(i)) => claims[i].first = fact.clock,
            (Some(claims), None) => {
                claims.push(Claim {
                    collection: fact.collection.clone(),
                    first: fact.clock,
                });
                known
                    .fresh
                    .insert((fact.collection.clone(), fact.gid), BTreeSet::new());
            }
            (None, _) => {}
        }
        Ok(claimed)
    }

    /// Keeps a fact, asking the tables everything.
    #[cfg(test)]
    fn keep(&self, fact: &Fact) -> Result<Kept> {
        self.keep_knowing(fact, &mut Known::default())
    }

    /// Keeps a fact as [`fongo_sync_core::source::Store::keep`] does, asking and writing only
    /// what `known` leaves open.
    pub(crate) fn keep_knowing(&self, fact: &Fact, known: &mut Known) -> Result<Kept> {
        let collection = Value::Text(fact.collection.clone());
        let claimed = self.claim(fact, known)?;
        let mut kept = Kept {
            changed: claimed,
            new: claimed,
            tied: false,
            replaced: None,
        };
        match &fact.body {
            Body::Alias { target } => {
                let added = self.db.exec(
                    "INSERT OR IGNORE INTO main.fongo_alias (collection, a, b) VALUES (?1, ?2, ?3)",
                    &[collection, Value::Ref(fact.gid), Value::Ref(*target)],
                )? > 0;
                kept.changed |= added;
                kept.new |= added;
            }
            Body::Field { field, value, slot } => {
                let first = known
                    .fresh
                    .get_mut(&(fact.collection.clone(), fact.gid))
                    .is_some_and(|written| written.insert(field.clone()));
                let mut entries = if first {
                    Vec::new()
                } else {
                    self.entries_of(&fact.collection, fact.gid, field)?
                };
                let held = !entries.is_empty();
                kept.new |= !held;
                kept.tied = entries
                    .iter()
                    .any(|(v, k)| *k == fact.clock && v.total_cmp(value) != Ordering::Equal);
                let (changed, gone) = keep(*slot, &mut entries, value, fact.clock);
                kept.replaced = gone;
                if changed {
                    kept.changed = true;
                    let at = [
                        collection.clone(),
                        Value::Ref(fact.gid),
                        Value::Text(field.clone()),
                    ];
                    if held {
                        self.db.exec(
                            "DELETE FROM main.fongo_shadow WHERE collection = ?1 AND gid = ?2 AND field = ?3",
                            &at,
                        )?;
                    }
                    for (value, clock) in entries {
                        let (value, kind) = stored(&value);
                        self.db.exec(
                            "INSERT INTO main.fongo_shadow (collection, gid, field, value, is_ref, clock)
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                            &[at[0].clone(), at[1].clone(), at[2].clone(), value, kind, clock_text(&clock)],
                        )?;
                    }
                }
            }
        }
        Ok(kept)
    }

    /// Every collection with a fact about `gid`, with the clock of the first.
    pub(crate) fn claims_of(&self, gid: Gid) -> Result<Vec<Claim>> {
        let rows = self.db.query(
            "SELECT collection, first FROM main.fongo_claims WHERE gid = ?1",
            &[Value::Ref(gid)],
        )?;
        rows.iter()
            .map(|r| {
                Ok(Claim {
                    collection: as_text(&r[0])?.to_string(),
                    first: as_clock(&r[1])?,
                })
            })
            .collect()
    }

    /// The winning entry of a field among `members`, as a group shows it. Of a natural key
    /// field's entries, each member offers its latest, and of those at one clock the greatest
    /// value.
    pub(crate) fn register(
        &self,
        schema: &Schema,
        collection: &str,
        members: &[Gid],
        field: &str,
    ) -> Result<Option<(Value, Hlc)>> {
        let strategy = schema
            .collection(collection)
            .and_then(|c| c.fields.iter().find(|f| f.name == field))
            .map_or(fongo_sync_core::Strategy::Lww, |f| f.strategy);
        let slot = fongo_sync_core::source::slot(schema, collection, field);
        let mut best: Option<(Value, Hlc)> = None;
        for &m in members {
            let mut entries = self.entries_of(collection, m, field)?;
            if slot == Slot::Earliest {
                entries = entries
                    .into_iter()
                    .max_by(|a, b| a.1.cmp(&b.1).then(a.0.total_cmp(&b.0)))
                    .into_iter()
                    .collect();
            }
            for (v, k) in entries {
                let strategy = if field == fongo_sync_core::DELETED {
                    fongo_sync_core::Strategy::Lww
                } else {
                    strategy
                };
                if fongo_sync_core::wins(strategy, best.as_ref().map(|(v, k)| (v, k)), &v, &k) {
                    best = Some((v, k));
                }
            }
        }
        Ok(best)
    }
}

impl Source for Facts<'_> {
    fn claims(&self, gid: Gid) -> Vec<Claim> {
        match self.claims_of(gid) {
            Ok(c) => c,
            Err(e) => {
                self.db.fail(e);
                Vec::new()
            }
        }
    }

    fn entries(&self, collection: &str, gid: Gid) -> Vec<Entry> {
        let rows = self.db.answer(
            "SELECT field, value, is_ref, clock FROM main.fongo_shadow
              WHERE collection = ?1 AND gid = ?2",
            &[Value::Text(collection.into()), Value::Ref(gid)],
        );
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            match (as_text(&r[0]), loaded(&r[1], &r[2]), as_clock(&r[3])) {
                (Ok(field), Ok(value), Ok(clock)) => out.push(Entry {
                    field: field.to_string(),
                    value,
                    clock,
                }),
                (Err(e), _, _) | (_, Err(e), _) | (_, _, Err(e)) => self.db.fail(e),
            }
        }
        out
    }

    fn aliases(&self, gid: Gid) -> Vec<Alias> {
        let rows = self.db.answer(
            "SELECT collection, a, b FROM main.fongo_alias WHERE a = ?1
             UNION SELECT collection, a, b FROM main.fongo_alias WHERE b = ?1",
            &[Value::Ref(gid)],
        );
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            match (as_text(&r[0]), as_gid(&r[1]), as_gid(&r[2])) {
                (Ok(collection), Ok(from), Ok(to)) => out.push(Alias {
                    collection: collection.to_string(),
                    from,
                    to,
                }),
                (Err(e), _, _) | (_, Err(e), _) | (_, _, Err(e)) => self.db.fail(e),
            }
        }
        out
    }

    fn holding(&self, collection: &str, fields: &[(&str, &Value)]) -> Vec<Gid> {
        let mut params = vec![Value::Text(collection.into())];
        let mut sql = String::new();
        if fields.is_empty() {
            sql.push_str("SELECT gid FROM main.fongo_claims WHERE collection = ?1");
        }
        // The rest are tested against each gid the first holds, so the first is the pair the
        // fewest entries hold, as far as a bounded count tells.
        let mut fields = fields.to_vec();
        if fields.len() > 1 {
            let mut counted: Vec<(i64, (&str, &Value))> = fields
                .iter()
                .map(|&(field, value)| {
                    let (value_, kind) = stored(value);
                    let n = self
                        .db
                        .answer(
                            "SELECT count(*) FROM (SELECT 1 FROM main.fongo_shadow INDEXED BY fongo_shadow_value
                              WHERE collection = ?1 AND field = ?2 AND value IS ?3 AND is_ref = ?4
                              LIMIT 256)",
                            &[Value::Text(collection.into()), Value::Text(field.into()), value_, kind],
                        )
                        .first()
                        .and_then(|r| match r[0] {
                            Value::Int(n) => Some(n),
                            _ => None,
                        })
                        .unwrap_or(0);
                    (n, (field, value))
                })
                .collect();
            counted.sort_by_key(|(n, _)| *n);
            fields = counted.into_iter().map(|(_, pair)| pair).collect();
        }
        for (i, (field, value)) in fields.iter().enumerate() {
            let (value, kind) = stored(value);
            let n = params.len();
            params.extend([Value::Text(field.to_string()), value, kind]);
            let test = format!(
                "s{i}.collection = ?1 AND s{i}.field = ?{} AND s{i}.value IS ?{} AND s{i}.is_ref = ?{}",
                n + 1,
                n + 2,
                n + 3
            );
            if i == 0 {
                sql.push_str(&format!(
                    "SELECT DISTINCT s0.gid FROM main.fongo_shadow s0 INDEXED BY fongo_shadow_value WHERE {test}"
                ));
            } else {
                sql.push_str(&format!(
                    " AND EXISTS (SELECT 1 FROM main.fongo_shadow s{i} INDEXED BY fongo_shadow_value
                       WHERE s{i}.gid = s0.gid AND {test})"
                ));
            }
        }
        debug_assert!(
            params.len() <= KERNEL_VARIABLES,
            "a lookup by {} fields binds {} variables, more than the {KERNEL_VARIABLES} every \
             connection is checked to allow",
            fields.len(),
            params.len()
        );
        let found: BTreeSet<Gid> = self
            .db
            .answer(&sql, &params)
            .iter()
            .filter_map(|r| as_gid(&r[0]).ok())
            .collect();
        found.into_iter().collect()
    }

    fn holders(
        &self,
        schema: &Schema,
        collection: &str,
        fields: &[(&str, &[Value])],
    ) -> (usize, Vec<Gid>) {
        // The holders of a value, kept in the collection as their claims in the declared
        // collections, bound as one value however many there are, say, and not deleted there.
        // CASE keeps SQLite from expanding the list of declared names on every lookup.
        // Only a competing claim that precedes this one needs a membership check.
        const HOLDERS: &str = "SELECT DISTINCT s.gid FROM main.fongo_shadow s INDEXED BY fongo_shadow_value
              JOIN main.fongo_claims h ON h.gid = s.gid AND h.collection = ?1
             WHERE s.collection = ?1 AND s.field = ?2 AND s.value IS ?3 AND s.is_ref = ?4
               AND NOT EXISTS (SELECT 1 FROM main.fongo_claims o
                                WHERE o.gid = s.gid
                                  AND CASE WHEN o.first < h.first OR (o.first = h.first AND o.collection < h.collection)
                                  THEN o.collection IN (
                                      WITH RECURSIVE names(i) AS (
                                          SELECT 0 UNION ALL SELECT i + 1 FROM names
                                           WHERE i + 1 < json_array_length(?5)
                                      )
                                      SELECT json_extract(?5, '$[' || i || ']') FROM names) END)
               AND NOT EXISTS (SELECT 1 FROM main.fongo_shadow d INDEXED BY fongo_shadow_entity
                                WHERE d.collection = ?1 AND d.gid = s.gid AND d.field = '$deleted'
                                  AND d.value = 1 AND d.is_ref = 0)";
        let declared = Value::Text(json_texts(
            schema.collections.iter().map(|c| c.name.as_str()),
        ));
        // The field with the fewest entries holding its values, as far as counts of index rows
        // bounded by 8, then 256, tell, ties to the first: a count reads no more rows than its
        // bound, whether they qualify or not, and a field with as many values as the bound
        // counts as reaching it without being asked about.
        let entries = |field: &str, value: &Value, limit: usize| {
            let (value, kind) = stored(value);
            self.db
                .answer(
                    "SELECT count(*) FROM (SELECT 1 FROM main.fongo_shadow INDEXED BY fongo_shadow_value
                      WHERE collection = ?1 AND field = ?2 AND value IS ?3 AND is_ref = ?4
                      LIMIT ?5)",
                    &[
                        Value::Text(collection.into()),
                        Value::Text(field.into()),
                        value,
                        kind,
                        Value::Int(limit as i64),
                    ],
                )
                .first()
                .and_then(|r| match r[0] {
                    Value::Int(n) => usize::try_from(n).ok(),
                    _ => None,
                })
                .unwrap_or(limit)
        };
        let mut chosen = 0;
        if fields.len() > 1 {
            for limit in [8, 256] {
                let mut fewest = usize::MAX;
                for (i, (field, values)) in fields.iter().enumerate() {
                    let mut n = if values.len() >= limit { limit } else { 0 };
                    for value in *values {
                        if n >= limit {
                            break;
                        }
                        n += entries(field, value, limit - n);
                    }
                    if n < fewest {
                        (chosen, fewest) = (i, n);
                    }
                }
                if fewest < limit {
                    break;
                }
            }
        }
        let Some((field, values)) = fields.get(chosen) else {
            return (chosen, Vec::new());
        };
        let found: BTreeSet<Gid> = values
            .iter()
            .flat_map(|value| {
                let (value, kind) = stored(value);
                self.db.answer(
                    HOLDERS,
                    &[
                        Value::Text(collection.into()),
                        Value::Text((*field).into()),
                        value,
                        kind,
                        declared.clone(),
                    ],
                )
            })
            .filter_map(|r| as_gid(&r[0]).ok())
            .collect();
        (chosen, found.into_iter().collect())
    }

    fn gids(&self) -> Vec<Gid> {
        self.db
            .answer(
                "SELECT DISTINCT gid FROM main.fongo_claims ORDER BY gid",
                &[],
            )
            .iter()
            .filter_map(|r| as_gid(&r[0]).ok())
            .collect()
    }
}

/// A value as a key, equal only to the same value bit for bit.
#[derive(PartialEq, Eq, Hash)]
enum Bits {
    Null,
    Int(i64),
    Real(u64),
    Text(String),
    Blob(Vec<u8>),
    Ref(Gid),
}

impl From<&Value> for Bits {
    fn from(value: &Value) -> Bits {
        match value {
            Value::Null => Bits::Null,
            Value::Int(n) => Bits::Int(*n),
            Value::Real(r) => Bits::Real(r.to_bits()),
            Value::Text(t) => Bits::Text(t.clone()),
            Value::Blob(b) => Bits::Blob(b.clone()),
            Value::Ref(g) => Bits::Ref(*g),
        }
    }
}

type HoldingKey = (String, Vec<(String, Bits)>);
type HoldersKey = (usize, String, Vec<(String, Vec<Bits>)>);

/// The facts while nothing writes them: each question is read from the tables once and answered
/// again from memory, so the passes an operation makes over one step's facts read each once. A
/// write while one is held would leave its answers stale; a debug build fails at the next question
/// or at the drop after one.
pub(crate) struct Remembered<'a> {
    pub facts: Facts<'a>,
    written: u64,
    claims: RefCell<HashMap<Gid, Vec<Claim>>>,
    entries: RefCell<HashMap<(String, Gid), Vec<Entry>>>,
    aliases: RefCell<HashMap<Gid, Vec<Alias>>>,
    holding: RefCell<HashMap<HoldingKey, Vec<Gid>>>,
    holders: RefCell<HashMap<HoldersKey, (usize, Vec<Gid>)>>,
}

impl<'a> Remembered<'a> {
    pub(crate) fn new(db: &'a Db) -> Remembered<'a> {
        Remembered {
            facts: Facts { db },
            written: db.facts_written(),
            claims: RefCell::default(),
            entries: RefCell::default(),
            aliases: RefCell::default(),
            holding: RefCell::default(),
            holders: RefCell::default(),
        }
    }

    /// Every claim of `gid`, as [`Facts::claims_of`] reads them.
    pub(crate) fn claims_of(&self, gid: Gid) -> Result<Vec<Claim>> {
        self.unchanged();
        if let Some(claims) = self.claims.borrow().get(&gid) {
            return Ok(claims.clone());
        }
        let claims = self.facts.claims_of(gid)?;
        self.claims.borrow_mut().insert(gid, claims.clone());
        Ok(claims)
    }

    /// Forgets what was read but the claims, for keeping a batch: what is known of every gid
    /// whose claims were asked about.
    pub(crate) fn known(self) -> Known {
        Known {
            claims: self.claims.take(),
            fresh: HashMap::new(),
        }
    }

    fn unchanged(&self) {
        debug_assert_eq!(
            self.facts.db.facts_written(),
            self.written,
            "a write landed on the facts while they were remembered"
        );
    }
}

impl Drop for Remembered<'_> {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            self.unchanged();
        }
    }
}

impl Source for Remembered<'_> {
    fn claims(&self, gid: Gid) -> Vec<Claim> {
        self.unchanged();
        let mut memory = self.claims.borrow_mut();
        memory
            .entry(gid)
            .or_insert_with(|| self.facts.claims(gid))
            .clone()
    }

    fn entries(&self, collection: &str, gid: Gid) -> Vec<Entry> {
        self.unchanged();
        let mut memory = self.entries.borrow_mut();
        memory
            .entry((collection.to_string(), gid))
            .or_insert_with(|| {
                // Every entry is kept with a claim, so a gid with none in the collection holds none
                // there. The evaluator asks for the claims of any gid whose entries it asks for.
                if self.claims(gid).iter().any(|c| c.collection == collection) {
                    self.facts.entries(collection, gid)
                } else {
                    Vec::new()
                }
            })
            .clone()
    }

    fn aliases(&self, gid: Gid) -> Vec<Alias> {
        self.unchanged();
        let mut memory = self.aliases.borrow_mut();
        memory
            .entry(gid)
            .or_insert_with(|| self.facts.aliases(gid))
            .clone()
    }

    fn holding(&self, collection: &str, fields: &[(&str, &Value)]) -> Vec<Gid> {
        self.unchanged();
        let key = (
            collection.to_string(),
            fields
                .iter()
                .map(|&(f, v)| (f.to_string(), Bits::from(v)))
                .collect(),
        );
        let mut memory = self.holding.borrow_mut();
        memory
            .entry(key)
            .or_insert_with(|| self.facts.holding(collection, fields))
            .clone()
    }

    fn holders(
        &self,
        schema: &Schema,
        collection: &str,
        fields: &[(&str, &[Value])],
    ) -> (usize, Vec<Gid>) {
        self.unchanged();
        let key = (
            std::ptr::from_ref(schema) as usize,
            collection.to_string(),
            fields
                .iter()
                .map(|&(f, vs)| (f.to_string(), vs.iter().map(Bits::from).collect()))
                .collect(),
        );
        let mut memory = self.holders.borrow_mut();
        memory
            .entry(key)
            .or_insert_with(|| self.facts.holders(schema, collection, fields))
            .clone()
    }

    fn gids(&self) -> Vec<Gid> {
        self.unchanged();
        self.facts.gids()
    }
}

/// `texts` as a JSON array of strings.
fn json_texts<'a>(texts: impl Iterator<Item = &'a str>) -> String {
    let mut out = String::from("[");
    for (i, text) in texts.enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push('"');
        for c in text.chars() {
            match c {
                '"' => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                c if u32::from(c) < 0x20 => out.push_str(&format!("\\u{:04x}", u32::from(c))),
                c => out.push(c),
            }
        }
        out.push('"');
    }
    out.push(']');
    out
}

#[cfg(test)]
mod tests {
    use std::ffi::CString;
    use std::ptr::{self, NonNull};
    use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

    use fongo_sync_core::model::{ALIAS, Collection};
    use fongo_sync_core::source::{Store, admit};
    use fongo_sync_core::{Change, DELETED, Strategy};
    use libsqlite3_sys as ffi;
    use proptest::prelude::*;

    use super::*;

    fn schema() -> Schema {
        Schema::new(vec![
            Collection::minted("a")
                .plain("p", Strategy::Lww)
                .reference("r", "a")
                .owner("o", "b"),
            Collection::minted("b").plain("p", Strategy::Lww),
            Collection::natural("n", &["p"]).plain("p", Strategy::Lww),
        ])
    }

    const FIELDS: [&str; 8] = ["p", "r", "o", "p", "r", DELETED, "u", ALIAS];

    fn value(n: u8) -> Value {
        const TWO_53: i64 = 1 << 53;
        match n % 14 {
            0 => Value::Int(0),
            1 => Value::Int(1),
            2 => Value::Real(1.0),
            3 => Value::Real(0.0),
            4 => Value::Real(-0.0),
            5 => Value::Real(f64::NAN),
            6 => Value::Real(-f64::NAN),
            7 => Value::Null,
            8 => Value::Text("1".into()),
            9 => Value::Blob(vec![1]),
            10 => Value::Int(TWO_53 + 1),
            11 => Value::Real(TWO_53 as f64),
            _ => Value::Ref(Gid([10 + n / 14 % 4; 16])),
        }
    }

    fn change((c, g, f, v, wall, node): (u8, u8, u8, u8, u8, u8)) -> Change {
        let field = FIELDS[usize::from(f) % FIELDS.len()];
        let value = match field {
            DELETED => Value::Int(i64::from(v % 4 == 0)),
            ALIAS => Value::Ref(Gid([10 + v % 4; 16])),
            _ => value(v),
        };
        Change {
            collection: ["a", "a", "b", "n"][usize::from(c % 4)].into(),
            gid: Gid([10 + g % 4; 16]),
            field: field.into(),
            value,
            clock: Hlc {
                wall_ms: u64::from(wall % 4),
                counter: 0,
                node: Gid([node % 2; 16]),
            },
        }
    }

    fn open() -> Db {
        open_counting().0
    }

    unsafe extern "C" fn traced(
        _: std::ffi::c_uint,
        ctx: *mut std::ffi::c_void,
        _: *mut std::ffi::c_void,
        _: *mut std::ffi::c_void,
    ) -> std::ffi::c_int {
        // SAFETY: `ctx` is the counter `open_counting` leaked for the life of the connection.
        let started = unsafe { &*ctx.cast::<AtomicU64>() };
        started.fetch_add(1, AtomicOrdering::Relaxed);
        0
    }

    /// A database with the kernel's tables, and a count of the statements started on it.
    fn open_counting() -> (Db, &'static AtomicU64) {
        let mut raw = ptr::null_mut();
        let name = CString::new(":memory:").unwrap();
        // SAFETY: a fresh in-memory connection, used by this test alone; it is never closed.
        let status = unsafe { ffi::sqlite3_open(name.as_ptr(), &mut raw) };
        assert_eq!(status, ffi::SQLITE_OK);
        let started: &'static AtomicU64 = Box::leak(Box::new(AtomicU64::new(0)));
        // SAFETY: the counter is leaked, so it outlives the connection.
        let status = unsafe {
            ffi::sqlite3_trace_v2(
                raw,
                ffi::SQLITE_TRACE_STMT as std::ffi::c_uint,
                Some(traced),
                ptr::from_ref(started).cast_mut().cast(),
            )
        };
        assert_eq!(status, ffi::SQLITE_OK);
        // SAFETY: as above.
        let db = unsafe { Db::new(NonNull::new(raw).unwrap()) };
        for sql in TABLES {
            db.exec(sql, &[]).unwrap();
        }
        (db, started)
    }

    /// A database on a connection that binds at most `variables` variables to a statement.
    fn open_limited(variables: i32) -> Db {
        let mut raw = ptr::null_mut();
        let name = CString::new(":memory:").unwrap();
        // SAFETY: a fresh in-memory connection, used by this test alone; it is never closed.
        let status = unsafe { ffi::sqlite3_open(name.as_ptr(), &mut raw) };
        assert_eq!(status, ffi::SQLITE_OK);
        // SAFETY: as above.
        unsafe { ffi::sqlite3_limit(raw, ffi::SQLITE_LIMIT_VARIABLE_NUMBER, variables) };
        // SAFETY: as above.
        let db = unsafe { Db::new(NonNull::new(raw).unwrap()) };
        for sql in TABLES {
            db.exec(sql, &[]).unwrap();
        }
        db
    }

    fn keep_all(schema: &Schema, facts: &Facts<'_>, changes: &[Change]) {
        for c in changes {
            facts.keep(&admit(schema, c).unwrap()).unwrap();
        }
    }

    fn at(gid: Gid, field: &str, value: Value) -> Change {
        Change {
            collection: "a".into(),
            gid,
            field: field.into(),
            value,
            clock: Hlc {
                wall_ms: 1,
                counter: 0,
                node: Gid([0; 16]),
            },
        }
    }

    fn numbered(k: u32) -> Gid {
        let mut bytes = [3; 16];
        bytes[12..].copy_from_slice(&k.to_be_bytes());
        Gid(bytes)
    }

    /// A field asked about with as many values as a count's bound counts as reaching it without
    /// a question about each: a reference that may name any of 2,000 gids, none of which any gid
    /// holds, beside a field one gid holds.
    #[test]
    fn holders_ask_nothing_about_each_value_of_a_long_list() {
        let schema = schema();
        let (db, started) = open_counting();
        let facts = Facts { db: &db };
        let g = Gid([10; 16]);
        keep_all(&schema, &facts, &[at(g, "p", Value::Int(1))]);
        let members: Vec<Value> = (0..2_000).map(|k| Value::Ref(numbered(k))).collect();
        let one = [Value::Int(1)];
        let before = started.load(AtomicOrdering::Relaxed);
        let found = facts.holders(&schema, "a", &[("r", &members), ("p", &one)]);
        let asked = started.load(AtomicOrdering::Relaxed) - before;
        assert!(asked <= 4, "{asked} statements");
        assert_eq!(found, (1, vec![g]));
        db.check().unwrap();
    }

    /// Fields that both reach the upper bound tie, and the first is taken however many more
    /// hold the later one: 300 gids hold the first field's value and 5,000 the second's.
    #[test]
    fn holders_take_the_first_of_fields_past_the_bound() {
        let schema = schema();
        let db = open();
        let facts = Facts { db: &db };
        let mut changes = Vec::new();
        for k in 0..5_000 {
            if k < 300 {
                changes.push(at(numbered(k), "p", Value::Int(1)));
            }
            changes.push(at(numbered(k), "r", Value::Int(2)));
        }
        keep_all(&schema, &facts, &changes);
        let (one, two) = ([Value::Int(1)], [Value::Int(2)]);
        let (i, found) = facts.holders(&schema, "a", &[("p", &one), ("r", &two)]);
        assert_eq!((i, found.len()), (0, 300));
        db.check().unwrap();
    }

    /// A schema declaring more collections than a statement may bind variables, some named with
    /// what JSON escapes, asks for holders on such a connection as on any other.
    #[test]
    fn holders_bind_the_declared_collections_as_one_value() {
        let mut names: Vec<String> = (0..40).map(|k| format!("c{k}")).collect();
        names.push("q\"b\\s\u{1}".into());
        let schema = Schema::new(
            names
                .iter()
                .map(|n| Collection::minted(n).plain("p", Strategy::Lww))
                .collect(),
        );
        let db = open_limited(8);
        let facts = Facts { db: &db };
        let one = [Value::Int(1)];
        for (k, name) in [&names[3], &names[40]].into_iter().enumerate() {
            let g = Gid([10 + k as u8; 16]);
            let c = Change {
                collection: name.clone(),
                gid: g,
                field: "p".into(),
                value: Value::Int(1),
                clock: Hlc {
                    wall_ms: 1,
                    counter: 0,
                    node: Gid([0; 16]),
                },
            };
            facts.keep(&admit(&schema, &c).unwrap()).unwrap();
            assert_eq!(facts.holders(&schema, name, &[("p", &one)]), (0, vec![g]));

            // Force the membership check even for the escaped name at the end of the list.
            let mut later = c;
            later.collection = names[0].clone();
            later.clock.wall_ms += 1;
            facts.keep(&admit(&schema, &later).unwrap()).unwrap();
            assert_eq!(
                facts.holders(&schema, &names[0], &[("p", &one)]),
                (0, vec![])
            );
            let mut fewer = schema.clone();
            fewer.collections.retain(|c| c.name == names[0]);
            let expected = (0..=k).map(|i| Gid([10 + i as u8; 16])).collect();
            assert_eq!(
                facts.holders(&fewer, &names[0], &[("p", &one)]),
                (0, expected)
            );
        }
        db.check().unwrap();
    }

    /// A gid claimed in two collections at one clock is kept in the one whose name is smaller,
    /// and only there is it a holder.
    #[test]
    fn a_gid_claimed_in_two_collections_at_one_clock_holds_only_where_it_is_kept() {
        let schema = schema();
        let db = open();
        let facts = Facts { db: &db };
        let g = Gid([10; 16]);
        for collection in ["b", "a"] {
            let c = Change {
                collection: collection.into(),
                gid: g,
                field: "p".into(),
                value: Value::Int(1),
                clock: Hlc {
                    wall_ms: 1,
                    counter: 0,
                    node: Gid([0; 16]),
                },
            };
            facts.keep(&admit(&schema, &c).unwrap()).unwrap();
        }
        let one = [Value::Int(1)];
        assert_eq!(facts.holders(&schema, "a", &[("p", &one)]), (0, vec![g]));
        assert_eq!(facts.holders(&schema, "b", &[("p", &one)]), (0, vec![]));
        db.check().unwrap();
    }

    /// Every answer `source` gives to the questions the evaluator asks about `gids` and `fields`.
    fn answers(
        source: &impl Source,
        schema: &Schema,
        gids: &[Gid],
        fields: &[(&str, Vec<Value>)],
    ) -> Vec<String> {
        let lists: Vec<(&str, &[Value])> = fields.iter().map(|(f, v)| (*f, v.as_slice())).collect();
        let pairs: Vec<(&str, &Value)> = fields.iter().map(|(f, v)| (*f, &v[0])).collect();
        let mut out = vec![format!("{:?}", source.gids())];
        for &g in gids {
            out.push(format!("{:?}", source.claims(g)));
            out.push(format!("{:?}", source.aliases(g)));
            for c in ["a", "b", "n"] {
                out.push(format!("{:?}", source.entries(c, g)));
            }
        }
        for c in ["a", "b", "n"] {
            out.push(format!("{:?}", source.holding(c, &pairs)));
            out.push(format!("{:?}", source.holders(schema, c, &lists)));
        }
        out
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "a write landed on the facts while they were remembered")]
    fn a_write_to_the_facts_while_they_are_remembered_fails_a_debug_build() {
        let schema = schema();
        let db = open();
        let remembered = Remembered::new(&db);
        let g = Gid([10; 16]);
        assert!(remembered.claims(g).is_empty());
        let fact = admit(&schema, &at(g, "p", Value::Int(1))).unwrap();
        Facts { db: &db }.keep(&fact).unwrap();
        let _ = remembered.claims(g);
    }

    #[test]
    fn a_write_beside_the_facts_leaves_them_remembered() {
        let db = open();
        let remembered = Remembered::new(&db);
        let g = Gid([10; 16]);
        assert!(remembered.claims(g).is_empty());
        db.exec(
            "INSERT INTO main.fongo_meta (key, value) VALUES ('beside', 1)",
            &[],
        )
        .unwrap();
        assert!(remembered.claims(g).is_empty());
        drop(remembered);
        db.check().unwrap();
    }

    proptest! {
        #![proptest_config(ProptestConfig {
            cases: 1024,
            rng_seed: proptest::test_runner::RngSeed::Fixed(29),
            failure_persistence: None,
            max_shrink_time: match ProptestConfig::default().max_shrink_time {
                0 => 120_000,
                set => set,
            },
            ..ProptestConfig::default()
        })]

        /// Remembered facts answer every question as the facts do, and a question asked again
        /// starts no statement. The same fields are asked about with a second list of values,
        /// each `shift` along from the first, under the same memory, so an answer kept for one
        /// value never serves another: 0.0, -0.0 and NaN share an integer part, and holders asked
        /// about other values of the same fields must not get the first values' answer.
        #[test]
        fn remembered_facts_answer_as_the_facts_and_read_each_question_once(
            raw in proptest::collection::vec(any::<(u8, u8, u8, u8, u8, u8)>(), 0..120),
            asked in proptest::collection::vec((0..4u8, any::<u8>(), 1..4u8), 1..4),
            shift in 1..14u8,
        ) {
            let schema = schema();
            let (db, started) = open_counting();
            let facts = Facts { db: &db };
            for c in raw.into_iter().map(change) {
                if let Some(fact) = admit(&schema, &c) {
                    facts.keep(&fact).unwrap();
                }
            }
            let gids: Vec<Gid> = (0..4).map(|g| Gid([10 + g; 16])).collect();
            let fields = |shift: u8| -> Vec<(&str, Vec<Value>)> {
                asked
                    .iter()
                    .map(|&(f, v, n)| {
                        let v = v.wrapping_add(shift);
                        let values = (0..n).map(|k| value(v.wrapping_add(k * 2))).collect();
                        (["p", "r", "o", DELETED][usize::from(f)], values)
                    })
                    .collect()
            };
            let (fields, others) = (fields(0), fields(shift));
            let remembered = Remembered::new(&db);
            let first = answers(&remembered, &schema, &gids, &fields);
            let second = answers(&remembered, &schema, &gids, &others);
            prop_assert_eq!(&first, &answers(&facts, &schema, &gids, &fields));
            prop_assert_eq!(&second, &answers(&facts, &schema, &gids, &others));
            let before = started.load(AtomicOrdering::Relaxed);
            prop_assert_eq!(&answers(&remembered, &schema, &gids, &fields), &first);
            prop_assert_eq!(&answers(&remembered, &schema, &gids, &others), &second);
            prop_assert_eq!(started.load(AtomicOrdering::Relaxed) - before, 2, "only gids() is read again");
            drop(remembered);
            db.check().unwrap();
        }

        /// Batches kept with what is known of the gids they name leave the tables as they are when
        /// every fact asks the tables everything, and say the same of each fact, whether a gid is
        /// new, claimed in another collection or claimed later than a fact of the batch, and
        /// whether its claims were read before the batch or not (`unread`).
        #[test]
        fn facts_kept_with_what_is_known_of_them_are_kept_as_when_nothing_is(
            batches in proptest::collection::vec(
                (proptest::collection::vec(any::<(u8, u8, u8, u8, u8, u8)>(), 0..24), any::<u8>()),
                1..6,
            ),
        ) {
            let schema = schema();
            let (knowing, asking) = (open(), open());
            let tables = |db: &Db| -> Vec<Vec<Vec<Value>>> {
                [
                    "SELECT collection, gid, first FROM main.fongo_claims ORDER BY 1, 2",
                    "SELECT collection, gid, field, clock, is_ref, quote(value)
                       FROM main.fongo_shadow ORDER BY 1, 2, 3, 4, 5, 6",
                    "SELECT collection, a, b FROM main.fongo_alias ORDER BY 1, 2, 3",
                ]
                .iter()
                .map(|sql| db.query(sql, &[]).unwrap())
                .collect()
            };
            for (raw, unread) in batches {
                let facts: Vec<Fact> = raw
                    .into_iter()
                    .filter_map(|c| admit(&schema, &change(c)))
                    .collect();
                let before = Remembered::new(&knowing);
                for fact in &facts {
                    if unread >> (fact.gid.0[0] - 10) & 1 == 0 {
                        before.claims(fact.gid);
                    }
                }
                let mut known = before.known();
                for fact in &facts {
                    // As text, for a NaN replaced is not equal to itself.
                    let kept = Facts { db: &knowing }.keep_knowing(fact, &mut known).unwrap();
                    let expected = Facts { db: &asking }.keep(fact).unwrap();
                    prop_assert_eq!(
                        format!("{kept:?}"),
                        format!("{expected:?}"),
                        "{:?}",
                        fact
                    );
                }
                prop_assert_eq!(tables(&knowing), tables(&asking));
            }
            knowing.check().unwrap();
        }

        /// The adapter's `holders` names every gid the in-memory store names for the field the
        /// adapter chose, and nothing more once filtered as the definition says, choosing the
        /// same field every time it is asked, under the schema the facts were kept under or one
        /// that no longer declares a collection they claim gids in.
        #[test]
        fn holders_name_every_gid_the_store_names_for_the_chosen_field(
            raw in proptest::collection::vec(any::<(u8, u8, u8, u8, u8, u8)>(), 0..120),
            asked in proptest::collection::vec((0..4u8, any::<u8>(), 1..4u8), 1..4),
            collection in 0..4usize,
            narrower in any::<bool>(),
        ) {
            let schema = schema();
            let db = open();
            let facts = Facts { db: &db };
            let mut store = Store::default();
            for c in raw.into_iter().map(change) {
                if let Some(fact) = admit(&schema, &c) {
                    facts.keep(&fact).unwrap();
                    store.keep(&fact);
                }
            }
            let (schema, collection) = if narrower {
                let mut fewer = schema;
                fewer.collections.retain(|c| c.name != "n");
                (fewer, ["a", "a", "b", "b"][collection])
            } else {
                (schema, ["a", "a", "b", "n"][collection])
            };
            let fields: Vec<(&str, Vec<Value>)> = asked
                .iter()
                .map(|&(f, v, n)| {
                    let values = (0..n).map(|k| value(v.wrapping_add(k * 2))).collect();
                    (["p", "r", "o", DELETED][usize::from(f)], values)
                })
                .collect();
            let fields: Vec<(&str, &[Value])> =
                fields.iter().map(|(f, v)| (*f, v.as_slice())).collect();
            let mut questions = vec![fields.clone()];
            questions.extend(fields.iter().map(|f| vec![*f]));
            for fields in &questions {
                let (i, found) = facts.holders(&schema, collection, fields);
                db.check().unwrap();
                prop_assert_eq!(facts.holders(&schema, collection, fields), (i, found.clone()));
                let found: BTreeSet<Gid> = found.into_iter().collect();
                let reference: BTreeSet<Gid> =
                    store.holders(&schema, collection, &fields[i..=i]).1.into_iter().collect();
                prop_assert!(reference.is_subset(&found), "{:?} of {:?}", reference, found);
                let (field, values) = fields[i];
                let qualifies = |g: Gid| {
                    let home = store
                        .claims(g)
                        .into_iter()
                        .filter(|c| schema.collection(&c.collection).is_some())
                        .min_by(|a, b| a.first.cmp(&b.first).then(a.collection.cmp(&b.collection)));
                    let entries = store.entries(collection, g);
                    home.is_some_and(|h| h.collection == collection)
                        && !entries
                            .iter()
                            .any(|e| e.field == DELETED && e.value == Value::Int(1))
                        && entries.iter().any(|e| {
                            e.field == field
                                && values.iter().any(|v| v.total_cmp(&e.value) == Ordering::Equal)
                        })
                };
                let qualifying: BTreeSet<Gid> =
                    found.iter().copied().filter(|&g| qualifies(g)).collect();
                prop_assert_eq!(qualifying, reference);
            }
        }
    }
}
