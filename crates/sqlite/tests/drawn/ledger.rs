//! What each application did, told from the kernel's own account, and the rows every replica
//! must end with because of it.
//!
//! Before every kernel step a replica's tables are compared with how the previous step left
//! them, and with triggers of the ledger's own that see a row made at a key: what changed is the
//! application's. It made a row (with all its values), set fields of a row (with the row as it
//! then stood), or deleted a row (with the members of its group the replica knew live). Each act
//! is named by entity once the step that sends it has run, and ordered by the clock its send
//! carried. Once everything is exchanged, [`check`] requires every replica's rows to be what those
//! acts call for. The model identifies groups and their live members at each step, including
//! which members a deletion names. Final liveness and field values are judged from the acts.

mod history;
pub use history::transfers;

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use fongo_sync_sqlite::core::model::{self, FieldKind, Merge, Schema, View};
use fongo_sync_sqlite::core::{Change, DELETED, Gid, Hlc, Strategy, Value};
use fongo_sync_sqlite::{Key, Kind, Replica};
use sqlx::SqliteConnection;

use super::ops::read;
use super::render::q;
use crate::support;

/// The last millisecond a clock's text form holds.
const WALL_MAX: u64 = 0xFFFF_FFFF_FFFF;

/// An act sent in a step, as the order of writing judges it.
struct Written {
    kind: &'static str,
    act: String,
    collection: String,
    key: String,
    /// The application's last write of the row, by the ledger's own count.
    order: Option<i64>,
    /// The ledger's own readings of the clock around the row's last write.
    mark: Option<(i64, i64)>,
    clock: Hlc,
    /// The clocks of every entity the step made alike, for a row made: which of them is this
    /// row's is not known, so the order is judged on the earliest and the latest.
    clocks: (Hlc, Hlc),
    group: Gid,
    /// The fields the act writes; `None` for a deletion, which every act of its group meets.
    fields: Option<BTreeSet<String>>,
    row: BTreeMap<String, Cell>,
}

/// Rows by collection and key, as the table holds them: references as local ids.
pub type Rows = BTreeMap<(String, String), BTreeMap<String, Value>>;

#[derive(Debug, Clone, PartialEq)]
pub enum Act {
    Made,
    /// The fields whose values changed.
    Set(BTreeSet<String>),
    /// The members of the row's group the replica knew live when the application deleted it.
    Deleted(BTreeSet<Gid>),
}

/// A field's value as written: a reference resolved to the entity its local id stood for.
#[derive(Debug, Clone, PartialEq)]
pub enum Cell {
    Plain(Value),
    Ref(Gid),
    /// A reference whose local id named no entity this replica knew.
    Unknown,
}

#[derive(Debug, Clone)]
pub struct Entry {
    pub node: usize,
    pub collection: String,
    pub key: String,
    pub gid: Gid,
    pub act: Act,
    /// The row as it stood after the act; empty for a deletion.
    pub row: BTreeMap<String, Cell>,
    pub clock: Hlc,
    /// The act's place among its replica's acts, which orders two of them at one clock.
    pub seq: usize,
    /// For a row made, whether the replica knew its entity already: then it writes every field,
    /// NULL included, as a row made again does; otherwise only those it holds non-NULL.
    pub known: bool,
}

/// An act seen before a kernel step, named by entity after the step that sends it.
#[derive(Debug, Clone)]
struct Pending {
    collection: String,
    key: String,
    act: Act,
    /// The entity the row held before this act. A natural row replaced at the
    /// same local key can derive a different gid after its parents merge.
    gid: Option<Gid>,
    row: BTreeMap<String, Value>,
    /// The latest clock the replica had taken or sent when the act was seen, that the act's own
    /// clock must pass; `None` before the replica first installed.
    floor: Option<Hlc>,
    /// The ledger's readings of the clock before and after the row's last write, between which
    /// the capture triggers read it; `None` for a write the ledger did not see.
    mark: Option<(i64, i64)>,
    /// The application's last write of the row, by the ledger's own triggers.
    order: Option<i64>,
    /// The step before which the act was seen.
    window: usize,
}

/// Counted outcomes the ledger accepts though it cannot tell them from one replica's tables.
pub type Counts = BTreeMap<&'static str, usize>;

/// One replica's side of the ledger.
#[derive(Default)]
pub struct Book {
    pub node: usize,
    rows: Rows,
    gids: BTreeMap<(String, String), Gid>,
    pending: Vec<Pending>,
    pub entries: Vec<Entry>,
    history: history::History,
    /// How many acts this replica has named.
    seq: usize,
    /// How much of the outbox earlier steps since the last acknowledgement put there.
    processed: usize,
    /// Every entity this replica had taken in or sent before the step under way.
    known: BTreeSet<Gid>,
    /// The latest clock this replica had taken or sent before the step under way, of those a
    /// clock observes (`Clock::observe` passes over the last millisecond the text form holds).
    floor: Option<Hlc>,
    /// Aliases already justified.
    aliases: BTreeSet<(String, Gid, Option<Gid>)>,
    pub counts: Counts,
    /// Kinds of pairs of acts the order check judged, by the kinds of act.
    pub reached: BTreeSet<&'static str>,
    /// How many kernel steps this replica has begun.
    window: usize,
    /// How many changes the replica had taken in before the step under way.
    taken_before: usize,
    /// The first write a step dated before it was written, reported once every step has run, so
    /// that the order of writes is judged first.
    pub early: Option<String>,
    /// The most milliseconds the replica's clock steps back by on one reading without its next
    /// reading showing it; 0 for a clock that never steps back, or only by more.
    pub jitter: i64,
    /// Whether the replica's clock never steps back, so that its readings bound the capture
    /// triggers' exactly.
    pub monotone: bool,
}

fn bump(counts: &mut Counts, what: &'static str) {
    *counts.entry(what).or_default() += 1;
}

pub async fn rows_now(conn: &mut SqliteConnection, replica: &Replica) -> Result<Rows, String> {
    let mut out = Rows::new();
    for c in replica.registry().collections() {
        let keys: Vec<String> = support::key_columns(c).iter().map(|k| q(k)).collect();
        let mut columns = vec![format!("json_array({})", keys.join(", "))];
        columns.extend(c.fields.iter().map(|f| q(&f.name)));
        let sql = format!("SELECT {} FROM {}", columns.join(", "), q(&c.table));
        for row in read(conn, &sql).await? {
            let key = support::text(&row[0]);
            let values = c
                .fields
                .iter()
                .map(|f| f.name.clone())
                .zip(row[1..].iter().cloned())
                .collect();
            out.insert((c.name.clone(), key), values);
        }
    }
    Ok(out)
}

async fn mapping(
    conn: &mut SqliteConnection,
    replica: &Replica,
    rows: &Rows,
) -> Result<BTreeMap<(String, String), Gid>, String> {
    let mut out = BTreeMap::new();
    let ids = replica
        .inspect(conn)
        .await
        .map_err(|e| format!("inspect: {e}"))?
        .ids;
    let minted: BTreeSet<&str> = replica
        .registry()
        .collections()
        .iter()
        .filter(|c| matches!(c.key, Key::Minted { .. }))
        .map(|c| c.name.as_str())
        .collect();
    for (collection, key, gid) in ids {
        if rows.contains_key(&(collection.clone(), key.clone())) {
            out.insert((collection, key), gid);
        }
    }
    for (collection, key) in rows.keys() {
        if minted.contains(collection.as_str()) {
            continue;
        }
        let gid = replica
            .gid_for_key(conn, collection, key)
            .await
            .map_err(|e| format!("gid_for_key: {e}"))?;
        if let Some(gid) = gid {
            out.insert((collection.clone(), key.clone()), gid);
        }
    }
    Ok(out)
}

/// Triggers that log each row made at a key, by an insert or by an update moving it there.
async fn witness(conn: &mut SqliteConnection, replica: &Replica) -> Result<(), String> {
    let mut sql = vec![
        "CREATE TABLE IF NOT EXISTS ledger_made (collection TEXT, key TEXT)".to_string(),
        "CREATE TABLE IF NOT EXISTS ledger_written \
         (collection TEXT, key TEXT, n INTEGER, lo INTEGER, hi INTEGER, \
          PRIMARY KEY (collection, key))"
            .to_string(),
        "CREATE TABLE IF NOT EXISTS ledger_clock (id INTEGER PRIMARY KEY, ms INTEGER)".to_string(),
        "INSERT OR IGNORE INTO ledger_clock VALUES (0, NULL)".to_string(),
    ];
    // Statements in the triggers meet no conflict: a conflict clause of the application's
    // statement, such as OR IGNORE, would override theirs.
    // The clock the capture triggers read, read before each row's write and again after the
    // capture triggers, which were made later and so fire first: the capture's reading lies
    // between the two.
    let now = "CAST(unixepoch('subsec') * 1000 AS INTEGER)";
    for c in replica.registry().collections() {
        let key = |row: &str| {
            let parts: Vec<String> = support::key_columns(c)
                .iter()
                .map(|k| format!("{row}.{}", q(k)))
                .collect();
            format!("json_array({})", parts.join(", "))
        };
        let made = format!(
            "INSERT INTO ledger_made VALUES ('{}', {});",
            c.name,
            key("NEW")
        );
        let wrote = |row: &str| {
            format!(
                "DELETE FROM ledger_written WHERE collection = '{0}' AND key = {1}; \
                 INSERT INTO ledger_written VALUES ('{0}', {1}, \
                 (SELECT ifnull(max(n), 0) + 1 FROM ledger_written), \
                 (SELECT ms FROM ledger_clock WHERE id = 0), {now});",
                c.name,
                key(row)
            )
        };
        // An update counts as a write of the row only when it sets a synced column, as for the
        // capture triggers.
        let mut synced: Vec<String> = support::key_columns(c).iter().map(|k| q(k)).collect();
        for f in &c.fields {
            if !synced.contains(&q(&f.name)) {
                synced.push(q(&f.name));
            }
        }
        let of = format!("UPDATE OF {}", synced.join(", "));
        for event in ["INSERT", of.as_str(), "DELETE"] {
            sql.push(format!(
                "CREATE TRIGGER IF NOT EXISTS ledger_{}_b{} BEFORE {event} ON {} BEGIN \
                 UPDATE ledger_clock SET ms = {now} WHERE id = 0; END",
                c.name,
                event[..1].to_lowercase(),
                q(&c.table)
            ));
        }
        sql.push(format!(
            "CREATE TRIGGER IF NOT EXISTS ledger_{}_ai AFTER INSERT ON {} BEGIN {made} {} END",
            c.name,
            q(&c.table),
            wrote("NEW")
        ));
        sql.push(format!(
            "CREATE TRIGGER IF NOT EXISTS ledger_{}_aw AFTER {of} ON {} BEGIN {} {} END",
            c.name,
            q(&c.table),
            wrote("OLD"),
            wrote("NEW")
        ));
        sql.push(format!(
            "CREATE TRIGGER IF NOT EXISTS ledger_{}_ad AFTER DELETE ON {} BEGIN {} END",
            c.name,
            q(&c.table),
            wrote("OLD")
        ));
        sql.push(format!(
            "CREATE TRIGGER IF NOT EXISTS ledger_{}_au AFTER UPDATE ON {} WHEN {} <> {} BEGIN {made} END",
            c.name,
            q(&c.table),
            key("OLD"),
            key("NEW")
        ));
    }
    super::execute(conn, &sql).await
}

impl Entry {
    /// Where the act falls among all acts: by its clock, then by its replica's own order.
    pub fn order(&self) -> (Hlc, usize) {
        (self.clock, self.seq)
    }
}

impl Book {
    /// The outbox was acknowledged: what it holds from now on is new.
    pub fn acknowledged(&mut self) {
        self.processed = 0;
    }

    pub fn new(node: usize) -> Book {
        Book {
            node,
            ..Book::default()
        }
    }

    /// Before a kernel step: what changed since the last is the application's.
    pub async fn before(
        &mut self,
        conn: &mut SqliteConnection,
        replica: &Replica,
        taken: &[Change],
    ) -> Result<(), String> {
        witness(conn, replica).await?;
        let mut seen = taken.to_vec();
        let installed = match replica.outbox(conn, u32::MAX).await {
            Ok(outbox) => {
                seen.extend(outbox.changes);
                true
            }
            Err(fongo_sync_sqlite::Error::NotInstalled) => false,
            Err(e) => return Err(format!("outbox: {e}")),
        };
        self.known = seen.iter().map(|c| c.gid).collect();
        self.window += 1;
        self.taken_before = taken.len();
        self.floor = seen
            .iter()
            .map(|c| c.clock)
            .filter(|k| k.wall_ms < WALL_MAX)
            .max();
        if !installed {
            self.floor = None;
        }
        // When the application last wrote each row, by the ledger's own readings of the clock.
        let marks: BTreeMap<(String, String), (i64, i64)> =
            read(conn, "SELECT collection, key, lo, hi FROM ledger_written")
                .await?
                .iter()
                .filter_map(|r| match (&r[2], &r[3]) {
                    (Value::Int(lo), Value::Int(hi)) => {
                        Some(((support::text(&r[0]), support::text(&r[1])), (*lo, *hi)))
                    }
                    _ => None,
                })
                .collect();
        let orders: BTreeMap<(String, String), i64> =
            read(conn, "SELECT collection, key, n FROM ledger_written")
                .await?
                .iter()
                .filter_map(|r| match &r[2] {
                    Value::Int(n) => Some(((support::text(&r[0]), support::text(&r[1])), *n)),
                    _ => None,
                })
                .collect();
        let now = rows_now(conn, replica).await?;
        let made: BTreeSet<(String, String)> =
            read(conn, "SELECT collection, key FROM ledger_made")
                .await?
                .iter()
                .map(|r| (support::text(&r[0]), support::text(&r[1])))
                .collect();
        let minted = |c: &str| {
            replica
                .registry()
                .collections()
                .iter()
                .any(|x| x.name == c && matches!(x.key, Key::Minted { .. }))
        };
        let target_of = |c: &str, f: &str| {
            replica
                .registry()
                .collections()
                .iter()
                .find(|x| x.name == c)
                .and_then(|x| x.fields.iter().find(|y| y.name == f))
                .and_then(|y| match &y.kind {
                    Kind::Ref { collection, .. } => Some(collection.clone()),
                    _ => None,
                })
        };
        let mut deleted: Vec<((String, String), Gid)> = Vec::new();
        for (at, row) in &now {
            let before = self.rows.get(at);
            let again = made.contains(at);
            match before {
                Some(old) if !again => {
                    // A reference whose local id's row was made again names another entity,
                    // though the id is the same.
                    let renamed = |f: &str, v: &Value| match (target_of(&at.0, f), v) {
                        (Some(t), Value::Int(local)) => made.contains(&(t, format!("[{local}]"))),
                        _ => false,
                    };
                    let changed: BTreeSet<String> = row
                        .iter()
                        .filter(|(f, v)| {
                            old.get(*f)
                                .is_none_or(|o| o.total_cmp(v) != Ordering::Equal)
                                || renamed(f, v)
                        })
                        .map(|(f, _)| f.clone())
                        .collect();
                    if !changed.is_empty() {
                        self.note(Pending {
                            collection: at.0.clone(),
                            key: at.1.clone(),
                            act: Act::Set(changed),
                            gid: self.gids.get(at).copied(),
                            row: row.clone(),
                            floor: self.floor,
                            mark: marks.get(at).copied(),
                            order: orders.get(at).copied(),
                            window: self.window,
                        });
                    }
                }
                _ => {
                    if before.is_some()
                        && minted(&at.0)
                        && let Some(g) = self.gids.get(at)
                    {
                        deleted.push((at.clone(), *g));
                    }
                    self.note(Pending {
                        collection: at.0.clone(),
                        key: at.1.clone(),
                        act: Act::Made,
                        gid: self.gids.get(at).copied().filter(|_| !minted(&at.0)),
                        row: row.clone(),
                        floor: self.floor,
                        mark: marks.get(at).copied(),
                        order: orders.get(at).copied(),
                        window: self.window,
                    });
                }
            }
        }
        for at in self.rows.keys() {
            if !now.contains_key(at)
                && let Some(g) = self.gids.get(at)
            {
                deleted.push((at.clone(), *g));
            }
        }
        if !deleted.is_empty() {
            let seen = support::seen(conn, replica, taken).await;
            let merge = model::merge(&replica.registry().model_schema(), &seen);
            for ((collection, key), gid) in deleted {
                let canonical = merge.entities.get(&gid).map_or(gid, |e| e.canonical);
                let mut members: BTreeSet<Gid> = merge
                    .entities
                    .iter()
                    .filter(|(_, e)| {
                        e.collection == collection && e.canonical == canonical && e.live
                    })
                    .map(|(g, _)| *g)
                    .collect();
                members.insert(gid);
                // A deletion goes first among the acts of one step, as a row deleted and made
                // again at its key was deleted first.
                self.pending.insert(
                    0,
                    Pending {
                        mark: marks.get(&(collection.clone(), key.clone())).copied(),
                        order: orders.get(&(collection.clone(), key.clone())).copied(),
                        window: self.window,
                        collection,
                        key,
                        act: Act::Deleted(members),
                        gid: Some(gid),
                        row: BTreeMap::new(),
                        floor: self.floor,
                    },
                );
            }
        }
        Ok(())
    }

    /// Adds an act seen before a step; one not yet named for the same row is folded into it, as
    /// the step that sends them sends their sum.
    fn note(&mut self, p: Pending) {
        let earlier = self.pending.iter().position(|q| {
            q.collection == p.collection && q.key == p.key && !matches!(q.act, Act::Deleted(_))
        });
        match (earlier, &p.act) {
            (Some(i), Act::Set(fields)) => {
                let q = &mut self.pending[i];
                if let Act::Set(before) = &mut q.act {
                    before.extend(fields.iter().cloned());
                }
                q.row = p.row;
                q.floor = p.floor;
                q.mark = p.mark;
                q.order = p.order;
                q.window = p.window;
            }
            (Some(i), _) => {
                self.pending.remove(i);
                self.pending.push(p);
            }
            (None, _) => self.pending.push(p),
        }
    }

    /// Replacing a natural row removes the old group except the gid created at
    /// this key. Unlike a minted replacement these acts share a clock. Require
    /// the tombstones even if the new row hides the loss.
    fn replaced(
        &mut self,
        p: &Pending,
        old: Gid,
        gid: Gid,
        clock: Hlc,
        sent: &[Change],
    ) -> Result<(), String> {
        let removed: BTreeSet<_> = self.history.group(old).filter(|g| *g != gid).collect();
        if let Some(&first) = removed.first() {
            for g in &removed {
                if !sent.iter().any(|ch| {
                    ch.collection == p.collection
                        && ch.gid == *g
                        && ch.clock == clock
                        && ch.field == DELETED
                        && ch.value == Value::Int(1)
                }) {
                    return Err(format!(
                        "ledger: replacing {} row {} with {gid:?} at {clock:?} left {g:?} without its deletion",
                        p.collection, p.key
                    ));
                }
            }
            self.seq += 1;
            self.entries.push(Entry {
                node: self.node,
                collection: p.collection.clone(),
                key: p.key.clone(),
                gid: first,
                act: Act::Deleted(removed),
                row: BTreeMap::new(),
                clock,
                seq: self.seq,
                known: true,
            });
        }
        Ok(())
    }

    /// After a step that collected everything written before it, with what it put in the
    /// outbox: names each act by entity and dates it by the clock its send carried, and requires
    /// every alias the step made to join groups an identity clash made one.
    pub async fn sent(
        &mut self,
        conn: &mut SqliteConnection,
        replica: &Replica,
        taken: &[Change],
        outbox: &[Change],
        hub_len: usize,
    ) -> Result<(), String> {
        // What this step put in the outbox, after what earlier steps left there unsent.
        let sent = &outbox[self.processed.min(outbox.len())..];
        self.processed = outbox.len();
        let now = rows_now(conn, replica).await?;
        let gids = mapping(conn, replica, &now).await?;
        // Rows the step left to collect, as a row whose entity waits: their acts are named by
        // the step that collects them.
        let waiting: BTreeSet<(String, String)> = replica
            .inspect(conn)
            .await
            .map_err(|e| format!("inspect: {e}"))?
            .uncollected
            .into_iter()
            .collect();
        let registry = replica.registry().clone();
        let schema = registry.model_schema();
        let mut seen = taken.to_vec();
        seen.extend(outbox.iter().cloned());
        self.justify(&schema, &seen, sent)?;
        let merge = model::merge(&schema, &seen);
        // State after the local sends, before any incoming changes in this step.
        let mut held = taken[..self.taken_before.min(taken.len())].to_vec();
        held.extend(outbox.iter().cloned());
        let local = model::merge(&schema, &held);
        let mut view: Option<View> = None;
        // Clocks of the bundles acts already took, and each act's place in the order of writing.
        let first_entry = self.entries.len();
        let mut bundles: BTreeSet<Hlc> = BTreeSet::new();
        // A collect dates a write no earlier than the capture triggers read the clock: no earlier
        // than the reading before it, less what a step back can hide, or, once the clock shows
        // it stepped back, than the reading after it less the readings the capture triggers take.
        let jitter = self.jitter;
        let after = |mark: Option<(i64, i64)>, k: &Hlc| {
            mark.is_none_or(|(lo, hi)| {
                let least = if lo <= hi { lo - 1 - jitter } else { hi - 4 };
                k.wall_ms >= u64::try_from(least).unwrap_or(0).min(WALL_MAX)
            })
        };

        let mut made_at: BTreeMap<(String, String), Gid> = BTreeMap::new();
        let mut ordered: Vec<Written> = Vec::new();
        let mapped: BTreeSet<Gid> = gids.values().copied().collect();
        // Entities this send makes that an act of it already names: two rows made alike in one
        // step each carry an entity of their own.
        let mut claimed: BTreeSet<Gid> = BTreeSet::new();
        // Rows made since the last step: a local id naming one of them names its new entity,
        // not the one an earlier row at that id held.
        let fresh: BTreeSet<(String, String)> = self
            .pending
            .iter()
            .filter(|p| p.act == Act::Made)
            .map(|p| (p.collection.clone(), p.key.clone()))
            .collect();
        // Rows the step removed name their entities first: each must find one this send makes,
        // where a row kept for an older entity may have none. Edits come last, in the order they
        // were written, so each takes its own bundle and not a later-written one's.
        let mut pending = std::mem::take(&mut self.pending);
        pending.sort_by_key(|p| {
            let edit = matches!(p.act, Act::Set(_));
            (
                edit,
                !edit && now.contains_key(&(p.collection.clone(), p.key.clone())),
                p.order,
            )
        });
        for p in pending {
            let at = (p.collection.clone(), p.key.clone());
            if waiting.contains(&at) {
                self.pending.push(p);
                continue;
            }
            let c = registry
                .collections()
                .iter()
                .find(|c| c.name == p.collection)
                .expect("a registered collection");
            let mut row = BTreeMap::new();
            for (f, v) in &p.row {
                let target = c
                    .fields
                    .iter()
                    .find(|x| x.name == *f)
                    .and_then(|x| match &x.kind {
                        Kind::Ref { collection, .. } => Some(collection.clone()),
                        _ => None,
                    });
                let cell = match (target, v) {
                    (Some(t), Value::Int(local)) => {
                        let at = (t.clone(), format!("[{local}]"));
                        let held = self.gids.get(&at).copied();
                        let now = gids.get(&at).copied();
                        // A row made in this window that the step merged away is named by the
                        // entity the step sent for it.
                        let named = if fresh.contains(&at) {
                            now.or_else(|| made_at.get(&at).copied())
                        } else {
                            held.or(now)
                        };
                        match named {
                            Some(g) => Cell::Ref(g),
                            None => Cell::Unknown,
                        }
                    }
                    (_, v) => Cell::Plain(v.clone()),
                };
                row.insert(f.clone(), cell);
            }
            let carries = |ch: &Change, f: &str| match row.get(f) {
                Some(cell) => same(&merge, cell, &ch.value),
                None => false,
            };
            let gid = match &p.act {
                Act::Deleted(_) => p.gid,
                // An edit is the entity's the row stood for when the application wrote it, though
                // the step that sends it may give the row to another.
                Act::Set(_) if p.gid.is_some() => p.gid,
                Act::Made | Act::Set(_) => match gids.get(&at) {
                    // A row made that a merge kept for an older entity was minted an entity of its
                    // own, the one this send makes with its values.
                    Some(g)
                        if p.act == Act::Made
                            && matches!(c.key, Key::Minted { .. })
                            && !sent.iter().any(|ch| {
                                ch.gid == *g && ch.field == DELETED && ch.value == Value::Int(0)
                            }) =>
                    {
                        let taken: BTreeSet<Gid> = mapped.union(&claimed).copied().collect();
                        let found =
                            carrier(&p.collection, &row, sent, &taken, &carries).unwrap_or(*g);
                        claimed.insert(found);
                        Some(found)
                    }
                    Some(g) => Some(*g),
                    None if now.contains_key(&at) => {
                        // Not adopted yet: named at a later step.
                        self.pending.push(p);
                        continue;
                    }
                    None => {
                        // The step removed the row: a merge gave it up into a row of its group,
                        // or a later deletion from elsewhere removed it as soon as it was sent.
                        bump(
                            &mut self.counts,
                            "a row the application wrote was merged away",
                        );
                        let found = match &p.act {
                            Act::Set(_) => p.gid,
                            _ => {
                                let taken: BTreeSet<Gid> =
                                    mapped.union(&claimed).copied().collect();
                                // Rows made alike and merged into one another share an entity.
                                let found = carrier(&p.collection, &row, sent, &taken, &carries)
                                    .or_else(|| {
                                        carrier(&p.collection, &row, sent, &mapped, &carries)
                                    })
                                    .or_else(|| {
                                        carrier(
                                            &p.collection,
                                            &row,
                                            sent,
                                            &BTreeSet::new(),
                                            &carries,
                                        )
                                    });
                                claimed.extend(found);
                                found
                            }
                        };
                        match found {
                            Some(g) => Some(g),
                            None => {
                                return Err(format!(
                                    "ledger: replica {} {} row {} the application {:?} is gone after \
                                     the step that collected it, and no entity sent carries it",
                                    self.node, p.collection, p.key, p.act
                                ));
                            }
                        }
                    }
                },
            };
            if let (Act::Made, Some(g)) = (&p.act, gid) {
                made_at.insert(at.clone(), g);
            }
            let Some(gid) = gid else {
                return Err(format!(
                    "ledger: replica {} {} row {}: the application {:?} a row no entity stood for",
                    self.node, p.collection, p.key, p.act
                ));
            };
            let of = |ch: &&Change| ch.collection == p.collection && ch.gid == gid;
            // Every change of one row a step records carries that row's clock, and no other row's:
            // an act is the bundle of changes at one clock its row caused.
            let mut found: Option<(Hlc, Vec<Gid>)> = match &p.act {
                Act::Made => sent
                    .iter()
                    .filter(of)
                    .filter(|ch| ch.field == DELETED && ch.value == Value::Int(0))
                    .map(|ch| ch.clock)
                    .min()
                    // A natural row's mapping names the canonical member. That
                    // member's tombstone cannot name the replacement.
                    .or_else(|| {
                        sent.iter()
                            .filter(of)
                            .filter(|ch| ch.field != DELETED)
                            .map(|ch| ch.clock)
                            .min()
                    })
                    .map(|k| (k, vec![gid]))
                    // A natural row whose key names a row is an entity its key derives now,
                    // of the group the mapping still names.
                    .or_else(|| {
                        let group = merge.entities.get(&gid).map_or(gid, |e| e.canonical);
                        let taken: BTreeSet<Gid> = mapped.union(&claimed).copied().collect();
                        let made =
                            carrier(&p.collection, &row, sent, &taken, &carries).filter(|g| {
                                matches!(c.key, Key::Natural { .. })
                                    && merge.entities.get(g).map_or(*g, |e| e.canonical) == group
                            })?;
                        sent.iter()
                            .find(|ch| {
                                ch.gid == made && ch.field == DELETED && ch.value == Value::Int(0)
                            })
                            .map(|ch| (ch.clock, vec![made]))
                    }),
                Act::Deleted(_) => sent
                    .iter()
                    .filter(of)
                    .filter(|ch| ch.field == DELETED && ch.value == Value::Int(1))
                    .map(|ch| ch.clock)
                    .min()
                    .map(|k| (k, vec![gid])),
                Act::Set(fields) => {
                    // The edit of a row whose group has several members is written to one of
                    // them (an owner to each): the earliest bundle no other act took that writes
                    // the act's fields to the group, each with the value the row holds.
                    let group = merge.entities.get(&gid).map_or(gid, |e| e.canonical);
                    let ours = |ch: &&Change| {
                        ch.collection == p.collection
                            && fields.contains(&ch.field)
                            && merge.entities.get(&ch.gid).map_or(ch.gid, |e| e.canonical) == group
                    };
                    let mut clocks: Vec<Hlc> = sent
                        .iter()
                        .filter(ours)
                        .map(|ch| ch.clock)
                        .filter(|k| !bundles.contains(k))
                        .collect();
                    clocks.sort();
                    clocks.dedup();
                    // An edit that moved the row off its entity's identity is sent as that
                    // entity deleted and another made, at one clock: that bundle is the row's.
                    let moved = sent
                        .iter()
                        .filter(|ch| {
                            ch.collection == p.collection
                                && ch.gid == gid
                                && ch.field == DELETED
                                && ch.value == Value::Int(1)
                                && !bundles.contains(&ch.clock)
                        })
                        .map(|ch| ch.clock)
                        .min();
                    let off = moved.and_then(|k| {
                        let at: Vec<&Change> = sent
                            .iter()
                            .filter(|ch| {
                                ch.collection == p.collection
                                    && ch.clock == k
                                    && ch.gid != gid
                                    && fields.contains(&ch.field)
                            })
                            .collect();
                        (!at.is_empty() && at.iter().all(|ch| carries(ch, &ch.field))).then(|| {
                            let mut gids: Vec<Gid> = at.iter().map(|ch| ch.gid).collect();
                            gids.sort();
                            gids.dedup();
                            (k, gids)
                        })
                    });
                    // A bundle that makes or deletes an entity is a row made's or removed's, and
                    // an edit's only when no other bundle carries it.
                    let made = |k: &Hlc| {
                        sent.iter().any(|ch| {
                            ch.collection == p.collection && ch.clock == *k && ch.field == DELETED
                        })
                    };
                    // The row's own entity is the edit's usual writer.
                    let own = |k: &Hlc| {
                        sent.iter().any(|ch| {
                            ch.collection == p.collection && ch.clock == *k && ch.gid == gid
                        })
                    };
                    clocks.sort_by_key(|k| (made(k), !own(k), !after(p.mark, k), *k));
                    off.or_else(|| {
                        clocks.into_iter().find_map(|k| {
                            let at: Vec<&Change> = sent
                                .iter()
                                .filter(ours)
                                .filter(|ch| ch.clock == k)
                                .collect();
                            at.iter().all(|ch| carries(ch, &ch.field)).then(|| {
                                let mut gids: Vec<Gid> = at.iter().map(|ch| ch.gid).collect();
                                gids.sort();
                                gids.dedup();
                                (k, gids)
                            })
                        })
                    })
                }
            };
            let Some((clock, targets)) = found.take() else {
                let k = merge.entities.get(&gid).map_or(gid, |e| e.canonical);
                let shown = view.get_or_insert_with(|| model::view(&schema, &seen));
                return Err(format!(
                    "ledger: replica {} {} row {}: the application {:?} and the step that \
                     collected it sent nothing of it for {gid:?}; the row holds {row:?}, its \
                     group {k:?} shows {:?}; claimed {claimed:?}; rows of sent entities {:?}; \
                     the step sent {:?}",
                    self.node,
                    p.collection,
                    p.key,
                    p.act,
                    shown.row(&p.collection, k),
                    gids.iter()
                        .filter(|(_, g)| sent.iter().any(|ch| ch.gid == **g))
                        .collect::<Vec<_>>(),
                    sent.iter()
                        .filter(|ch| ch.collection == p.collection)
                        .map(|ch| (ch.gid, ch.field.clone(), ch.value.clone(), ch.clock))
                        .collect::<Vec<_>>()
                ));
            };
            bundles.insert(clock);
            if self.monotone
                && matches!(p.act, Act::Set(_))
                && !after(p.mark, &clock)
                && self.early.is_none()
            {
                self.early = Some(format!(
                    "ledger: replica {} {} row {}: the application {:?} is dated {clock:?}, \
                     before the clock read before it was written, {:?}",
                    self.node, p.collection, p.key, p.act, p.mark
                ));
            }
            if let Act::Set(_) = &p.act {
                // An owner field goes to every member. Other edits go to the members live
                // when recording starts (`plan::record`). A local owner loss can leave one of
                // those targets dead. Require the same edit on a surviving peer in that case.
                let owner = |f: &str| {
                    c.fields
                        .iter()
                        .any(|x| x.name == f && matches!(x.kind, Kind::Ref { owned: true, .. }))
                };
                let live = |g: &Gid| local.entities.get(g).is_some_and(|e| e.live);
                let group = local.entities.get(&gid).map_or(gid, |e| e.canonical);
                let any_live = local
                    .entities
                    .values()
                    .any(|e| e.collection == p.collection && e.canonical == group && e.live);
                let reached_survivor = |ch: &Change| {
                    sent.iter().any(|peer| {
                        peer.collection == ch.collection
                            && peer.clock == clock
                            && peer.field == ch.field
                            && peer.value.total_cmp(&ch.value).is_eq()
                            && live(&peer.gid)
                            && self.history.were_live_together(ch.gid, peer.gid)
                    })
                };
                if let Some(dead) = targets.iter().filter(|g| any_live && !live(g)).find(|&&g| {
                    sent.iter()
                        .filter(|ch| {
                            ch.collection == p.collection && ch.clock == clock && ch.gid == g
                        })
                        .any(|ch| !owner(&ch.field) && !reached_survivor(ch))
                }) {
                    return Err(format!(
                        "ledger: replica {} {} row {}: the application {:?} is sent to {dead:?}, \
                         a member of its group that is not live",
                        self.node, p.collection, p.key, p.act
                    ));
                }
            }
            for gid in targets {
                let adopted = p.floor.is_none() || clock.wall_ms == 0 && p.act == Act::Made;
                if !adopted && p.floor.is_some_and(|f| clock <= f) {
                    return Err(format!(
                        "ledger: replica {} {} row {}: the application {:?} is dated {clock:?}, \
                         not after {:?}, a clock the replica had already taken or sent",
                        self.node, p.collection, p.key, p.act, p.floor
                    ));
                }
                if p.act == Act::Made
                    && let Some(old) = p.gid
                {
                    self.replaced(&p, old, gid, clock, sent)?;
                }
                let known = self.known.contains(&gid);
                self.seq += 1;
                // Only acts seen before this very step: one a row's wait carried over was taken
                // out of the order rows were written in.
                if let Act::Set(fields) = &p.act
                    && c.together.iter().any(|set| {
                        set.iter().any(|f| fields.contains(f))
                            && set.iter().any(|f| !fields.contains(f))
                    })
                {
                    self.reached
                        .insert("an edit of one field of a together set after a collect");
                }
                if p.window == self.window {
                    let together = |f: &String| {
                        let mut all = BTreeSet::from([f.clone()]);
                        for set in c.together.iter().filter(|s| s.contains(f)) {
                            all.extend(set.iter().cloned());
                        }
                        all
                    };
                    // What decides the group's fields is what the act's bundle sends.
                    let fields = match &p.act {
                        Act::Set(_) | Act::Made => Some(
                            sent.iter()
                                .filter(|ch| {
                                    ch.collection == p.collection
                                        && ch.gid == gid
                                        && ch.clock == clock
                                        && ch.field != DELETED
                                        && ch.field != model::ALIAS
                                })
                                .flat_map(|ch| together(&ch.field))
                                .collect(),
                        ),
                        Act::Deleted(_) => None,
                    };
                    // The greatest value wins a greatest-value field whatever the order.
                    let fields = fields.map(|all: BTreeSet<String>| {
                        all.into_iter()
                            .filter(|f| {
                                c.fields
                                    .iter()
                                    .any(|x| x.name == *f && x.strategy != Strategy::Max)
                            })
                            .collect()
                    });
                    let alike: Vec<Hlc> = match &p.act {
                        Act::Made => sent
                            .iter()
                            .filter(|ch| {
                                ch.collection == p.collection
                                    && ch.field == DELETED
                                    && ch.value == Value::Int(0)
                            })
                            .filter(|made| {
                                let of: Vec<&Change> = sent
                                    .iter()
                                    .filter(|ch| {
                                        ch.gid == made.gid
                                            && ch.field != DELETED
                                            && ch.field != model::ALIAS
                                    })
                                    .collect();
                                of.iter().all(|ch| carries(ch, &ch.field))
                                    && row.iter().all(|(f, cell)| {
                                        *cell == Cell::Plain(Value::Null)
                                            || of.iter().any(|ch| ch.field == *f)
                                    })
                            })
                            .map(|ch| ch.clock)
                            .collect(),
                        _ => Vec::new(),
                    };
                    let clocks = (
                        alike.iter().copied().chain([clock]).min().unwrap_or(clock),
                        alike.iter().copied().chain([clock]).max().unwrap_or(clock),
                    );
                    ordered.push(Written {
                        kind: match &p.act {
                            Act::Made => "made",
                            Act::Set(_) => "edit",
                            Act::Deleted(_) => "deletion",
                        },
                        clocks,
                        act: format!("{:?} of {gid:?} holding {row:?}", p.act),
                        collection: p.collection.clone(),
                        key: p.key.clone(),
                        order: p.order,
                        mark: p.mark,
                        clock,
                        group: merge.entities.get(&gid).map_or(gid, |e| e.canonical),
                        fields,
                        row: row.clone(),
                    });
                }
                self.entries.push(Entry {
                    known,
                    node: self.node,
                    collection: p.collection.clone(),
                    key: p.key.clone(),
                    gid,
                    act: p.act.clone(),
                    row: row.clone(),
                    clock,
                    seq: self.seq,
                });
            }
        }
        // Past changes and incoming writes can supply copies. Exclude every
        // new send so two copies cannot stand as evidence for one another.
        let inputs = &seen[..seen.len() - sent.len()];
        if let Some(ch) = unattributed_edit(&merge, &self.entries[first_entry..], inputs, sent) {
            return Err(format!(
                "ledger: replica {} unattributed write to an edited field: {ch:?}",
                self.node
            ));
        }
        // Of two acts of one step on one group whose order decides what it shows (fields they
        // both write, a together set counting as one, or a deletion), the one the application
        // wrote later carries the later clock.
        for a in &ordered {
            for b in &ordered {
                // Two writes of one value to a field leave the same whichever comes last.
                let meet = match (&a.fields, &b.fields) {
                    (Some(fa), Some(fb)) => {
                        fa.intersection(fb).any(|f| a.row.get(f) != b.row.get(f))
                    }
                    _ => true,
                };
                let judged = a.collection == b.collection
                    && a.group == b.group
                    && a.key != b.key
                    && meet
                    && matches!((a.order, b.order), (Some(oa), Some(ob)) if oa < ob);
                if judged {
                    self.reached.insert(match (a.kind, b.kind) {
                        ("made", "made") => "two rows made met in one group in a step",
                        ("made", "edit") | ("edit", "made") => {
                            "a row made and an edit met in one group"
                        }
                        ("edit", "edit") => "two edits met in one group in a step",
                        _ => "a deletion met another act of its group in a step",
                    });
                }
                if a.collection == b.collection
                    && a.group == b.group
                    && a.key != b.key
                    && meet
                    && let (Some(oa), Some(ob)) = (a.order, b.order)
                    && oa < ob
                    && a.clocks.0 > b.clocks.1
                {
                    if std::env::var("GEN_LEDGER_DUMP").is_ok() {
                        eprintln!("sent: {sent:#?}");
                        eprintln!(
                            "acts: {:#?}",
                            ordered
                                .iter()
                                .map(|w| (&w.key, &w.act, w.order, w.mark, w.clock))
                                .collect::<Vec<_>>()
                        );
                    }
                    return Err(format!(
                        "ledger: replica {} {} row {} ({}), written before row {} ({}), is dated \
                         {:?}, after {:?}, marked at {:?} and {:?}",
                        self.node,
                        a.collection,
                        a.key,
                        a.act,
                        b.key,
                        b.act,
                        a.clock,
                        b.clock,
                        a.mark,
                        b.mark
                    ));
                }
            }
        }
        // A pull collects local edits before taking the incoming batch. Records from
        // earlier steps that are still in the outbox belong to the initial state.
        let mut start = held.len() - sent.len();
        // Count only new local acts as inputs. A transfer with an earlier clock
        // cannot supply its own evidence.
        held.truncate(start);
        held.extend(
            sent.iter()
                .filter(|ch| bundles.contains(&ch.clock))
                .cloned(),
        );
        let incoming = &taken[self.taken_before..];
        if incoming.is_empty()
            && let Some(copy) = missing_max_copy(
                &schema,
                &self.entries[first_entry..],
                &held[..start],
                &held,
                sent,
            )
        {
            return Err(format!(
                "ledger: replica {} missing copy: {copy:?}",
                self.node
            ));
        }
        if !bundles.is_empty() && !incoming.is_empty() {
            let local = model::merge(&schema, &held);
            self.history.step(hub_len, &held[..start], local, &held);
            start = held.len();
        }
        held.extend_from_slice(incoming);
        self.history.step(hub_len, &held[..start], merge, &held);
        self.rows = now;
        self.gids = gids;
        super::execute(conn, &["DELETE FROM ledger_made".to_string()]).await
    }

    /// Every alias this step made joins two gids an identity clash makes one: in the model of
    /// what the replica holds without those aliases, the clashes the identities show, closed
    /// under the aliases they justify, join every one of them.
    fn justify(&mut self, schema: &Schema, seen: &[Change], sent: &[Change]) -> Result<(), String> {
        let new: Vec<&Change> = sent
            .iter()
            .filter(|ch| ch.field == model::ALIAS)
            .filter(|ch| {
                !self
                    .aliases
                    .contains(&(ch.collection.clone(), ch.gid, referent(&ch.value)))
            })
            .collect();
        if new.is_empty() {
            return Ok(());
        }
        let is_new = |ch: &Change| {
            ch.field == model::ALIAS
                && new.iter().any(|n| {
                    n.collection == ch.collection && n.gid == ch.gid && n.value == ch.value
                })
        };
        let mut justified: Vec<&Change> = Vec::new();
        loop {
            let held: Vec<Change> = seen
                .iter()
                .filter(|ch| {
                    !is_new(ch)
                        || justified.iter().any(|j| {
                            j.collection == ch.collection && j.gid == ch.gid && j.value == ch.value
                        })
                })
                .cloned()
                .collect();
            let merge = model::merge(schema, &held);
            let view = model::view(schema, &held);
            let canonical = |g: Gid| merge.entities.get(&g).map_or(g, |e| e.canonical);
            let mut root: BTreeMap<(String, Gid), (String, Gid)> = BTreeMap::new();
            fn find(
                root: &BTreeMap<(String, Gid), (String, Gid)>,
                mut at: (String, Gid),
            ) -> (String, Gid) {
                while let Some(up) = root.get(&at) {
                    if *up == at {
                        break;
                    }
                    at = up.clone();
                }
                at
            }
            for (c, a, b) in model::unmerged_identities(schema, &view) {
                let (ra, rb) = (find(&root, (c.clone(), a)), find(&root, (c.clone(), b)));
                if ra != rb {
                    root.insert(ra, rb);
                }
            }
            let before = justified.len();
            for n in &new {
                if justified.contains(n) {
                    continue;
                }
                let Value::Ref(to) = n.value else {
                    continue;
                };
                let (a, b) = (canonical(n.gid), canonical(to));
                let one = a == b
                    || find(&root, (n.collection.clone(), a))
                        == find(&root, (n.collection.clone(), b));
                if one {
                    justified.push(n);
                }
            }
            if justified.len() == before {
                break;
            }
        }
        if let Some(n) = new.iter().find(|n| !justified.contains(n)) {
            return Err(format!(
                "ledger: replica {} sent an alias no identity clash justifies: {n:?}",
                self.node
            ));
        }
        for n in new {
            self.aliases
                .insert((n.collection.clone(), n.gid, referent(&n.value)));
        }
        Ok(())
    }
}

/// An edited field may also travel at another clock. Once every act has
/// claimed its bundle, an extra send of that field needs a possible source
/// on another member. The transfer ledger separately predicts which copies are due.
fn unattributed_edit<'a>(
    merge: &Merge,
    acts: &[Entry],
    inputs: &[Change],
    sent: &'a [Change],
) -> Option<&'a Change> {
    if !acts.iter().any(|e| matches!(e.act, Act::Set(_))) {
        return None;
    }
    let group = |g: Gid| merge.entities.get(&g).map_or(g, |e| e.canonical);
    // An act only accounts for sends in its own group. All members of
    // a merged row can share the edit clock.
    let claims: BTreeSet<_> = acts
        .iter()
        .map(|e| (e.collection.as_str(), group(e.gid), e.clock))
        .collect();
    for ch in sent {
        let target = group(ch.gid);
        if claims.contains(&(ch.collection.as_str(), target, ch.clock)) {
            continue;
        }
        let edited = acts.iter().any(|e| {
            e.collection == ch.collection
                && matches!(&e.act, Act::Set(fields) if fields.contains(&ch.field))
                && group(e.gid) == target
        });
        if edited
            && !inputs.iter().any(|source| {
                source.clock == ch.clock
                    && source.collection == ch.collection
                    && source.field == ch.field
                    && source.value.total_cmp(&ch.value).is_eq()
                    && source.gid != ch.gid
                    && group(source.gid) == target
            })
        {
            return Some(ch);
        }
    }
    None
}

/// A local deletion can take the sole holder of an edited maximum out
/// of a group. Reconstruct both ends without any of the candidate copies.
fn missing_max_copy(
    schema: &Schema,
    acts: &[Entry],
    prior: &[Change],
    local: &[Change],
    sent: &[Change],
) -> Option<Change> {
    if !acts.iter().any(|e| matches!(e.act, Act::Deleted(_))) {
        return None;
    }
    let mut states = None;
    let mut checked = BTreeSet::new();
    for edit in acts {
        let Act::Set(fields) = &edit.act else {
            continue;
        };
        let c = schema.collection(&edit.collection).unwrap();
        for f in &c.fields {
            let field = &f.name;
            if !fields.contains(field)
                || f.strategy != Strategy::Max
                || f.kind != FieldKind::Plain
                || c.stays(field)
                || c.together.iter().any(|set| set.contains(field))
            {
                continue;
            }
            let (before, after) = states
                .get_or_insert_with(|| (model::merge(schema, prior), model::merge(schema, local)));
            let Some(old) = before.entities.get(&edit.gid).filter(|e| e.live) else {
                continue;
            };
            let group = old.canonical;
            if !checked.insert((group, field)) {
                continue;
            }
            // Restrict the check to a stable group with one owner loss.
            let members = |state: &Merge| {
                state
                    .entities
                    .iter()
                    .filter_map(|(&g, e)| (e.live && e.canonical == group).then_some(g))
                    .collect::<BTreeSet<_>>()
            };
            let was = members(before);
            let live = members(after);
            if live.is_empty() || !live.is_subset(&was) || was.len() != live.len() + 1 {
                continue;
            }
            let dead = *was.difference(&live).next().unwrap();
            let lost = &after.entities[&dead];
            if lost.canonical != group
                || matches!(lost.registers.get(DELETED), Some((Value::Int(1), _)))
            {
                continue;
            }
            let Some((value, clock)) = before.entities[&dead].registers.get(field) else {
                continue;
            };
            // A surviving holder of the same write suppresses the transfer
            // for the whole group, as does a better value or a later tie.
            if live.iter().any(|g| {
                after.entities[g]
                    .registers
                    .get(field)
                    .is_some_and(|(v, k)| v.total_cmp(value).then_with(|| k.cmp(clock)).is_ge())
            }) {
                continue;
            }
            for gid in live {
                if !sent.iter().any(|ch| {
                    ch.collection == edit.collection
                        && ch.gid == gid
                        && ch.field == *field
                        && ch.clock == *clock
                        && ch.value.total_cmp(value).is_eq()
                }) {
                    return Some(Change {
                        collection: edit.collection.clone(),
                        gid,
                        field: field.clone(),
                        clock: *clock,
                        value: value.clone(),
                    });
                }
            }
        }
    }
    None
}

fn referent(value: &Value) -> Option<Gid> {
    match value {
        Value::Ref(g) => Some(*g),
        _ => None,
    }
}

/// Whether a sent value is the cell the application wrote: a reference by the group of the
/// entity its local id named, under the aliases this replica holds.
fn same(merge: &Merge, cell: &Cell, value: &Value) -> bool {
    let canonical = |g: &Gid| merge.entities.get(g).map_or(*g, |e| e.canonical);
    match (cell, value) {
        (Cell::Plain(a), b) => a.total_cmp(b) == Ordering::Equal,
        (Cell::Ref(a), Value::Ref(b)) => canonical(a) == canonical(b),
        (Cell::Ref(_), _) => false,
        (Cell::Unknown, _) => false,
    }
}

/// What every replica must show once everything is exchanged, from acts and transfers, compared with
/// `view` (rows by canonical gid, references as canonical gids). `merge` only says which
/// entities make one group.
pub fn check(
    schema: &Schema,
    entries: &[Entry],
    merge: &Merge,
    view: &View,
    counts: &mut Counts,
) -> Vec<String> {
    let mut wrong = Vec::new();
    let canonical = |g: Gid| merge.entities.get(&g).map(|e| e.canonical);
    let mut groups: BTreeMap<(String, Gid), Vec<&Entry>> = BTreeMap::new();
    for e in entries {
        match canonical(e.gid) {
            Some(k) => groups.entry((e.collection.clone(), k)).or_default().push(e),
            None => wrong.push(format!(
                "{} row {} of replica {}: {:?} names {:?}, an entity nothing sent",
                e.collection, e.key, e.node, e.act, e.gid
            )),
        }
    }
    let target_live = |t: &str, g: Gid| canonical(g).is_some_and(|k| view.row(t, k).is_some());
    for (at, acts) in &groups {
        let (collection, group) = at;
        let Some(c) = schema.collection(collection) else {
            continue;
        };
        // A member is live by the acts when an application made it later than every deletion
        // that named it, and every owner its own acts last gave it is shown.
        let members: BTreeSet<Gid> = acts.iter().map(|e| e.gid).collect();
        let mut live_members = BTreeSet::new();
        let mut owned_away = BTreeSet::new();
        for m in &members {
            let made = acts
                .iter()
                .filter(|e| e.gid == *m && e.act == Act::Made)
                .map(|e| e.order())
                .max();
            let gone = acts
                .iter()
                .filter(|e| matches!(&e.act, Act::Deleted(ms) if ms.contains(m) || e.gid == *m))
                .map(|e| e.order())
                .max();
            let made_last = match (made, gone) {
                (Some(a), Some(b)) => a > b,
                (Some(_), None) => true,
                _ => false,
            };
            if !made_last {
                continue;
            }
            let own: Vec<&Entry> = acts.iter().copied().filter(|e| e.gid == *m).collect();
            let owners = expected_row(c, &own);
            let owner_gone = c
                .fields
                .iter()
                .any(|f| match (&f.kind, owners.get(&f.name)) {
                    (FieldKind::Owner(t), Some(Cell::Ref(g))) => !target_live(t, *g),
                    _ => false,
                });
            if owner_gone {
                owned_away.insert(*m);
            } else {
                live_members.insert(*m);
            }
        }
        let shown = view.row(collection, *group);
        if live_members.is_empty() {
            if let Some(row) = shown {
                wrong.push(format!(
                    "{collection} {group:?} shows {row:?}, but no member of its group was made by \
                     an application after its last deletion, with its owners shown: {}",
                    story(acts)
                ));
            } else if !owned_away.is_empty() {
                bump(counts, "a row made live is gone with the row that owns it");
            }
            continue;
        }
        let Some(row) = shown else {
            wrong.push(format!(
                "{collection} {group:?} is gone, but members {live_members:?} were made by an \
                 application after every deletion naming them and what owns them is shown: {}",
                story(acts)
            ));
            continue;
        };
        let live_acts: Vec<&Entry> = acts
            .iter()
            .copied()
            .filter(|e| live_members.contains(&e.gid))
            .collect();
        let expected = expected_row(c, &live_acts);
        for f in &c.fields {
            let want = expected.get(&f.name);
            let have = row.get(&f.name).unwrap_or(&Value::Null);
            let ok = match (want, &f.kind) {
                (None, _) => *have == Value::Null,
                (Some(Cell::Plain(v)), _) => v.total_cmp(have) == Ordering::Equal,
                (Some(Cell::Ref(g)), FieldKind::Reference(t) | FieldKind::Owner(t)) => {
                    if target_live(t, *g) {
                        *have == Value::Ref(canonical(*g).expect("a known entity"))
                    } else {
                        bump(counts, "a reference to a group that is gone reads NULL");
                        *have == Value::Null
                    }
                }
                (Some(Cell::Ref(_)), FieldKind::Plain) => false,
                // A local id no entity was mapped at: the row it named was gone by the step that
                // sent the reference, so nothing but NULL can show.
                (Some(Cell::Unknown), _) => *have == Value::Null,
            };
            if !ok {
                wrong.push(format!(
                    "{collection} {group:?}.{}: shows {have:?}, the applications' last write is \
                     {want:?}: {}",
                    f.name,
                    story(acts)
                ));
            }
        }
    }
    if !wrong.is_empty() && std::env::var("GEN_LEDGER_DUMP").is_ok() {
        let mut all: Vec<&Entry> = entries.iter().collect();
        all.sort_by_key(|e| e.clock);
        for e in all {
            wrong.push(format!(
                "  all: replica {} {} row {} of {:?} (group {:?}) at {}.{}: {:?} {:?}",
                e.node,
                e.collection,
                e.key,
                e.gid,
                canonical(e.gid),
                e.clock.wall_ms,
                e.clock.counter,
                e.act,
                e.row
            ));
        }
        wrong.push(format!("  counts: {counts:?}"));
        for (g, e) in &merge.entities {
            wrong.push(format!(
                "  model: {} {g:?} canonical {:?} live {} {:?}",
                e.collection, e.canonical, e.live, e.registers
            ));
        }
    }
    for (name, rows) in &view.collections {
        for gid in rows.keys() {
            if !groups.contains_key(&(name.clone(), *gid)) {
                wrong.push(format!("{name} {gid:?} shows a row no application made"));
            }
        }
    }
    wrong
}

/// Each field as the applications last wrote it in a group: the latest write, or for a
/// greatest-value field the greatest; a set written together taken whole from its latest write.
/// A row made writes the fields it holds non-NULL, and a set if any field of it is.
fn expected_row(c: &model::Collection, acts: &[&Entry]) -> BTreeMap<String, Cell> {
    winners(c, acts, |_, _| true)
        .into_iter()
        .filter_map(|(name, e)| Some((name.clone(), e.row.get(&name)?.clone())))
        .collect()
}

/// Look only at the writes that had reached the replica at the boundary being judged.
fn winners<'a>(
    c: &model::Collection,
    acts: &[&'a Entry],
    arrived: impl Fn(&Entry, &str) -> bool,
) -> BTreeMap<String, &'a Entry> {
    let writes = |e: &Entry, f: &str| match &e.act {
        Act::Made => {
            // A row made again for a known entity writes NULL to every field not merged by
            // greatest value (`plan::record`).
            let max = c
                .fields
                .iter()
                .any(|x| x.name == f && x.strategy == Strategy::Max);
            (e.known && !max) || e.row.get(f).is_some_and(|v| *v != Cell::Plain(Value::Null))
        }
        Act::Set(fields) => fields.contains(f),
        Act::Deleted(_) => false,
    };
    let mut out = BTreeMap::new();
    for f in &c.fields {
        let set: Vec<&String> = c
            .together
            .iter()
            .find(|s| s.contains(&f.name))
            .map_or_else(|| vec![&f.name], |s| s.iter().collect());
        let candidates = acts
            .iter()
            .copied()
            .filter(|e| set.iter().any(|g| arrived(e, g)) && set.iter().any(|g| writes(e, g)));
        let chosen = if f.strategy == Strategy::Max {
            candidates
                .filter_map(|e| e.row.get(&f.name).map(|v| (v, e)))
                .max_by(|a, b| cell_cmp(a.0, b.0).then(a.1.order().cmp(&b.1.order())))
                .map(|(_, e)| e)
        } else {
            // Two acts at one clock are one replica's, in its own order.
            candidates.max_by_key(|e| e.order())
        };
        if let Some(e) = chosen {
            out.insert(f.name.clone(), e);
        }
    }
    out
}

fn cell_cmp(a: &Cell, b: &Cell) -> Ordering {
    match (a, b) {
        (Cell::Plain(x), Cell::Plain(y)) => x.total_cmp(y),
        (Cell::Ref(x), Cell::Ref(y)) => x.cmp(y),
        (Cell::Plain(_), _) => Ordering::Less,
        (_, Cell::Plain(_)) => Ordering::Greater,
        (Cell::Unknown, _) => Ordering::Less,
        (_, Cell::Unknown) => Ordering::Greater,
    }
}

/// The acts on a group, for a failure's message.
fn story(acts: &[&Entry]) -> String {
    let mut acts = acts.to_vec();
    acts.sort_by_key(|e| e.clock);
    acts.iter()
        .map(|e| {
            format!(
                "\n  replica {} row {} of {:?} at {}.{}: {:?} {:?}",
                e.node, e.key, e.gid, e.clock.wall_ms, e.clock.counter, e.act, e.row
            )
        })
        .collect()
}

/// The entity this send makes, none of `exclude`, whose sent values are all the row's. A field
/// it does not send is one its group already holds at that value.
fn carrier(
    collection: &str,
    row: &BTreeMap<String, Cell>,
    sent: &[Change],
    exclude: &BTreeSet<Gid>,
    carries: &dyn Fn(&Change, &str) -> bool,
) -> Option<Gid> {
    let candidates: Vec<Gid> = sent
        .iter()
        .filter(|ch| {
            ch.collection == collection
                && ch.field == DELETED
                && ch.value == Value::Int(0)
                && !exclude.contains(&ch.gid)
        })
        .map(|ch| ch.gid)
        .filter(|g| {
            sent.iter()
                .filter(|ch| ch.gid == *g && ch.field != DELETED && ch.field != model::ALIAS)
                .all(|ch| row.contains_key(&ch.field) && carries(ch, &ch.field))
        })
        .collect();
    // One that sends every value the row holds is the row's own, before one that sends a part.
    let whole = |g: &Gid| {
        row.iter()
            .filter(|(_, cell)| **cell != Cell::Plain(Value::Null))
            .all(|(f, _)| sent.iter().any(|ch| ch.gid == *g && ch.field == *f))
    };
    candidates
        .iter()
        .find(|g| whole(g))
        .or(candidates.first())
        .copied()
}
