//! Replicas that use every feature at once, some holding rows before the kernel is installed,
//! exchange changes in any order, part by part and more than once, declare two rows one by hand,
//! and change their registry midway, agree with the reference model after every step and show exactly its view once
//! everything is exchanged. Each replica collects whole or in bounded steps of a size its world
//! picks, with the application writing between some steps; every other time it collects in steps
//! with no writes between, a copy of its database made at the start collects whole, and the two
//! must send, hold and show the same. `PROPERTY_STEP` (`whole` or a number of rows) makes every
//! replica collect one way. In a second property a replica's database can be replaced by a copy
//! of another's, or by a backup of its own, which then issues clocks already issued, so changes
//! to one field share a clock and differ. Until that first happens in a run, no apply may report
//! a shared node.
//!
//! Books name a cover file, and the upgrade marks a field of notes and a new collection as naming
//! files, so that a replica not yet upgraded holds references it cannot interpret. After every
//! step the files a replica reports are checked against the protocol's definition computed from
//! the changes it holds (`support::files`), under its registry and the upgraded one, and what each
//! apply, collect and purge reports doing to them against what it did.
//!
//! The upgrade also dates writes to a setting's value by a stamp the application writes beside it,
//! a field both registries merge by greatest value: some stamps lie before every clock's reading
//! and some years after, kept a day past the time their rows are written, and some are NULL or not
//! integers, so a write can lose at once to one made before it.

mod support;

use std::collections::BTreeSet;

use fongo_sync_sqlite::core::model::{FieldKind, Identity};
use fongo_sync_sqlite::core::{
    ALIAS, Change, DELETED, Gid, Hlc, Strategy as Merge, Value, model, wins,
};
use fongo_sync_sqlite::{
    COLLECT_ROWS, Collection, Error, LocalDefault, Made, Registry, Replica, Resume,
};
use proptest::prelude::*;
use proptest::test_runner::RngSeed;
use sqlx::SqliteConnection;
use support::Counted;
use support::world::World;

/// A shelf's name is its identity. It accepts NULL: where an identity column refuses NULL,
/// `plan::order` cannot write some sets of rows that wait on each other (see
/// `a_shelf_renamed_onto_one_its_book_moved_to`), and they wait for the application.
const SCHEMA: &[&str] = &[
    "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT UNIQUE)",
    "CREATE TABLE authors (
        id INTEGER PRIMARY KEY,
        name TEXT,
        favourite INTEGER REFERENCES books(id) ON DELETE SET NULL)",
    "CREATE TABLE books (
        id INTEGER PRIMARY KEY,
        shelf_id INTEGER NOT NULL REFERENCES shelves(id) ON DELETE CASCADE,
        title TEXT,
        isbn TEXT UNIQUE,
        author_id INTEGER REFERENCES authors(id) ON DELETE SET NULL,
        status TEXT,
        finished INTEGER,
        extra TEXT,
        rating INTEGER,
        seen INTEGER NOT NULL,
        cover BLOB)",
    "CREATE TABLE notes (
        id INTEGER PRIMARY KEY,
        book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
        body TEXT,
        scan BLOB)",
    "CREATE TABLE attachments (
        id INTEGER PRIMARY KEY,
        note_id INTEGER NOT NULL REFERENCES notes(id) ON DELETE CASCADE,
        file BLOB)",
    "CREATE TABLE marks (
        id INTEGER PRIMARY KEY,
        note_id INTEGER NOT NULL REFERENCES notes(id) ON DELETE CASCADE,
        place INTEGER,
        UNIQUE (note_id, place))",
    "CREATE TABLE tags (
        book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
        tag TEXT NOT NULL,
        note TEXT,
        PRIMARY KEY (book_id, tag))",
    "CREATE TABLE settings (key TEXT NOT NULL PRIMARY KEY, value TEXT NOT NULL, at INTEGER)",
    "CREATE TABLE covers (
        book_id INTEGER NOT NULL UNIQUE REFERENCES books(id) ON DELETE CASCADE,
        path TEXT)",
    // An identity no index enforces, so one replica can find two of its own rows to be one.
    "CREATE TABLE series (id INTEGER PRIMARY KEY, code TEXT, name TEXT)",
    "CREATE TABLE volumes (
        id INTEGER PRIMARY KEY,
        series_id INTEGER NOT NULL REFERENCES series(id) ON DELETE CASCADE,
        title TEXT)",
];

/// The registry before and after an upgrade that adds a field, widens a set with another, adds a
/// field naming files and a collection whose field names files, and dates a setting's value by
/// the stamp beside it.
fn registry(upgraded: bool) -> Registry {
    let mut books = Collection::minted("books", "books", "id")
        .owner("shelf_id", "shelves")
        .field("title")
        .field("isbn")
        .reference("author_id", "authors")
        .field("status")
        .field("finished")
        .file("cover")
        .identity(&["isbn"])
        .local_default(
            "seen",
            LocalDefault::Sql("SELECT COALESCE(max(seen), 0) + 1 FROM books".into()),
        )
        .local_dependent("covers", "book_id");
    let mut notes = Collection::minted("notes", "notes", "id")
        .owner("book_id", "books")
        .field_reporting_conflicts("body");
    let mut settings = Collection::natural("settings", "settings", &["key"]).field("key");
    let mut later = Vec::new();
    if upgraded {
        settings = settings
            .field_stamped("value", "at")
            .field_with("at", Merge::Max);
        books = books
            .field("extra")
            .field("rating")
            .together(&["status", "finished", "rating"]);
        notes = notes.file("scan");
        later.push(
            Collection::minted("attachments", "attachments", "id")
                .owner("note_id", "notes")
                .file("file"),
        );
    } else {
        books = books.together(&["status", "finished"]);
        settings = settings.field("value").field_with("at", Merge::Max);
    }
    let mut collections = vec![
        Collection::minted("shelves", "shelves", "id")
            .field("name")
            .identity(&["name"]),
        Collection::minted("authors", "authors", "id")
            .field("name")
            .reference("favourite", "books"),
        books,
        notes,
        Collection::minted("marks", "marks", "id")
            .owner("note_id", "notes")
            .field("place")
            .identity(&["note_id", "place"]),
        Collection::natural("tags", "tags", &["book_id", "tag"])
            .owner("book_id", "books")
            .field("tag")
            .field("note"),
        settings,
        Collection::minted("series", "series", "id")
            .field("code")
            .field("name")
            .identity(&["code"]),
        Collection::minted("volumes", "volumes", "id")
            .owner("series_id", "series")
            .field("title"),
    ];
    collections.extend(later);
    Registry::new(collections).unwrap()
}

/// The stamp a setting's value `v` is written with at key `k`: before every clock's reading, years
/// after them, or NULL or not an integer, each value of a key with a stamp of its own, so one
/// replica never writes two values of a key at one clock.
fn stamp_sql(k: u8, v: u8) -> &'static str {
    match (k, v) {
        (0, 0) => "NULL",
        (_, 0) => "'soon'",
        (0, 1) => "1700000000001",
        (_, 1) => "1700000000001.5",
        (0, _) => "1800000000000",
        _ => "1800000000001",
    }
}

/// A file reference as an SQL literal: the `n`th file, or NULL for 3.
fn file_sql(n: u8) -> String {
    if n == 3 {
        return "NULL".into();
    }
    let bytes = fongo_sync_sqlite::FileRef::of(&[n; 3]).encode();
    let hex: String = bytes.iter().map(|b| format!("{b:02X}")).collect();
    format!("X'{hex}'")
}

/// A blob beginning with the byte file references begin with, as an SQL literal: a reference to
/// the first file, which covers also name, one that does not decode, or the second file's hash
/// with no size.
fn lookalike_sql(v: u8) -> String {
    let bytes = match v {
        0 => fongo_sync_sqlite::FileRef::of(&[1; 3]).encode(),
        1 => vec![1, 0],
        _ => {
            let mut b = vec![1];
            b.extend_from_slice(&fongo_sync_sqlite::FileRef::of(&[2; 3]).hash.0);
            b
        }
    };
    let hex: String = bytes.iter().map(|b| format!("{b:02X}")).collect();
    format!("X'{hex}'")
}

/// What must hold on every replica once everything is exchanged, of the application's own
/// tables: a book holds a finish date exactly when it is done, except as [`excused_mixes`] allows.
const MIXED: &str = "
    SELECT 'mixed ' || id FROM books
     WHERE (COALESCE(status, '') = 'done') <> (finished IS NOT NULL)";

struct Peer {
    conn: SqliteConnection,
    replica: Replica,
    /// Rows a bounded step of collecting takes, or `None` to collect whole.
    step: Option<usize>,
    /// Picks the writes made between steps.
    seed: u64,
    steps: usize,
    upgraded: bool,
    /// What the replica held when it installed the upgraded registry.
    held_at_upgrade: Option<Vec<Change>>,
    seen: Vec<bool>,
    sent: Option<(usize, i64)>,
    /// Every change applied here or sent from here.
    taken: Vec<Change>,
    writes: support::writes::Writes,
    /// What this replica answered of who made each live group and wrote each field, and the
    /// changes and registry it answered from, as of its last step.
    origins: Option<(BTreeSet<String>, support::Origins)>,
    /// The world and number of this replica's database, to collect a copy of it whole.
    world: World,
    n: u64,
    pushes: usize,
    /// The node the replica's clocks carry, which a copy of its database shares.
    node: Gid,
    /// The files it reported at its last check.
    files: support::files::Reported,
    /// The changes its purges sent, which must never show.
    purged: Vec<Change>,
    /// The clocks of the bundles sent whose writers [`Peer::living`] has judged.
    judged: BTreeSet<Hlc>,
    /// What the replica held before the apply under way: the collect that begins it chose its
    /// writers from that, before the changes it merges.
    held_before: Option<Vec<Change>>,
    /// Whether [`Peer::judge`] looks at each step.
    judging: bool,
    /// What the replica held at the last look of [`Peer::judge`], merged.
    judged_at: Option<model::Merge>,
}

/// A copy made while merging a batch. The original must still be identifiable on a
/// member of this group lost with its owner. A fresh clock or a changed value is an edit.
fn moved_on_apply(ch: &Change, taken: &[Change], now: &model::Merge) -> bool {
    let Some(to) = now.entities.get(&ch.gid).filter(|m| m.live) else {
        return false;
    };
    taken.iter().any(|from| {
        from.collection == ch.collection
            && from.gid != ch.gid
            && from.clock == ch.clock
            && from.field == ch.field
            && from.value == ch.value
            && now.entities.get(&from.gid).is_some_and(|m| {
                m.canonical == to.canonical
                    && !m.live
                    && !matches!(m.registers.get(DELETED), Some((Value::Int(1), _)))
            })
    })
}

impl Peer {
    /// A replica whose tables hold `rows` before the kernel is installed.
    /// `step` is the rows each step collects, `None` to collect whole; left out, the world picks.
    async fn new(
        world: &World,
        n: u64,
        schema: &[&str],
        rows: &[&str],
        seed: u64,
        step: Option<Option<usize>>,
    ) -> Peer {
        Peer::new_on(world, n, schema, rows, seed, step, registry(false)).await
    }

    /// [`Peer::new`] on another registry.
    async fn new_on(
        world: &World,
        n: u64,
        schema: &[&str],
        rows: &[&str],
        seed: u64,
        step: Option<Option<usize>>,
        registry: Registry,
    ) -> Peer {
        let mut conn = world.connect(n).await;
        for sql in schema.iter().chain(rows) {
            sqlx::query(sqlx::AssertSqlSafe(sql.to_string()))
                .execute(&mut conn)
                .await
                .unwrap();
        }
        let mut peer = Peer {
            conn,
            replica: Replica::new(registry),
            step: step.unwrap_or(match std::env::var("PROPERTY_STEP").as_deref() {
                Ok("whole") => None,
                Ok(rows) => rows.parse().ok(),
                Err(_) => [None, Some(1), Some(2), Some(3), Some(COLLECT_ROWS)]
                    [(mix(seed, n as usize) % 5) as usize],
            }),
            seed: mix(seed, 1_000 + n as usize),
            steps: 0,
            world: world.clone(),
            n,
            pushes: 0,
            upgraded: false,
            held_at_upgrade: None,
            seen: Vec::new(),
            sent: None,
            taken: Vec::new(),
            writes: Default::default(),
            origins: None,
            node: Gid([0; 16]),
            files: Default::default(),
            purged: Vec::new(),
            judged: BTreeSet::new(),
            held_before: None,
            judging: false,
            judged_at: None,
        };
        peer.install().await.unwrap();
        let node = peer.replica.inspect(&mut peer.conn).await.unwrap().node;
        peer.node = node.expect("an installed replica has a node");
        peer
    }

    /// A copy of this replica's database as database `n` of its world, with everything this
    /// replica knew: a second database sharing its identity, as a copied file or a restored
    /// backup is.
    async fn copy(&mut self, n: u64) -> Peer {
        let conn = self.world.copy(&mut self.conn, n).await;
        Peer {
            conn,
            replica: self.replica.clone(),
            step: self.step,
            seed: self.seed,
            steps: self.steps,
            upgraded: self.upgraded,
            held_at_upgrade: self.held_at_upgrade.clone(),
            seen: self.seen.clone(),
            sent: self.sent,
            taken: self.taken.clone(),
            writes: self.writes.clone(),
            origins: None,
            world: self.world.clone(),
            n,
            pushes: self.pushes,
            node: self.node,
            files: self.files.clone(),
            purged: self.purged.clone(),
            judged: self.judged.clone(),
            held_before: None,
            judging: self.judging,
            judged_at: None,
        }
    }

    /// Installs whole, or in steps: an install that collects one step, then steps of collecting,
    /// checking the model after each.
    async fn install(&mut self) -> Result<(), String> {
        let waiting = self
            .writes
            .installing(&mut self.conn, &self.replica, &self.taken)
            .await;
        let Some(rows) = self.step else {
            self.replica.install(&mut self.conn).await.unwrap();
            self.writes
                .installed(&mut self.conn, &self.replica, waiting)
                .await;
            return Ok(());
        };
        let first = self
            .replica
            .install_step(&mut self.conn, rows)
            .await
            .unwrap();
        self.writes.touched(&first.touched);
        let mut more = first.more;
        if more {
            self.writes
                .installed_step(&mut self.conn, &self.replica, waiting)
                .await;
        } else {
            self.writes
                .installed(&mut self.conn, &self.replica, waiting)
                .await;
        }
        while more {
            self.between().await?;
            self.before_step().await;
            let collected = self
                .replica
                .collect_step(&mut self.conn, rows)
                .await
                .counted()
                .unwrap();
            self.writes.touched(&collected.touched);
            more = collected.more;
            if more {
                self.writes.after_step(&mut self.conn, &self.replica).await;
            } else {
                self.writes.after(&mut self.conn, &self.replica).await;
            }
            self.collected().await?;
        }
        Ok(())
    }

    /// What the replica has taken in, with its outbox, which is not yet in `taken`.
    async fn holding(&mut self) -> Vec<Change> {
        let outbox = self.replica.outbox(&mut self.conn, u32::MAX).await.unwrap();
        let mut seen = self.taken.clone();
        seen.extend(outbox.changes);
        seen
    }

    /// Checks a replica that collected part of what was written against the model of what it
    /// holds.
    async fn collected(&mut self) -> Result<(), String> {
        self.judge().await?;
        let seen = self.holding().await;
        support::midway(&mut self.conn, &self.replica, &seen).await?;
        self.files = self.files_now().await?;
        Ok(())
    }

    /// The files the replica reports, checked against the changes it holds under its registry
    /// and, before it upgrades, the upgraded one.
    async fn files_now(&mut self) -> Result<support::files::Reported, String> {
        let seen = self.holding().await;
        let later = if self.upgraded {
            Vec::new()
        } else {
            vec![registry(true)]
        };
        support::files::check(&mut self.conn, &self.replica, &seen, &later)
            .await
            .map_err(|e| format!("files: {e}"))
    }

    /// Clears the files of every deleted entity, in steps of a few, each checked: a local write
    /// the application asks for, though no row of its own changes.
    async fn purge(&mut self) -> Result<(), String> {
        let mut from = None;
        loop {
            let before = self.files_now().await?;
            let waiting = self
                .replica
                .outbox(&mut self.conn, u32::MAX)
                .await
                .unwrap()
                .changes
                .len();
            let step = self
                .replica
                .purge_step(&mut self.conn, u64::MAX, from.as_ref(), 2)
                .await
                .unwrap();
            let outbox = self.replica.outbox(&mut self.conn, u32::MAX).await.unwrap();
            let cleared = &outbox.changes[waiting..];
            if cleared.len() != step.cleared
                || cleared
                    .iter()
                    .any(|c| c.value != fongo_sync_sqlite::core::Value::Null)
            {
                return Err(format!("a purge step sent {cleared:?}, reporting {step:?}"));
            }
            self.writes.asked(cleared);
            self.purged.extend(cleared.iter().cloned());
            self.collected().await?;
            support::files::reported(&before, &self.files, &step.files, None)
                .map_err(|e| format!("purging: {e}"))?;
            match step.next {
                Some(next) => from = Some(next),
                None => return Ok(()),
            }
        }
    }

    /// Before a step of collecting that follows another.
    async fn before_step(&mut self) {
        let seen = self.holding().await;
        self.writes
            .before(&mut self.conn, &self.replica, &seen)
            .await;
    }

    /// Between two steps of collecting, now and then, a write of the application's.
    async fn between(&mut self) -> Result<(), String> {
        self.steps += 1;
        let pick = mix(self.seed, self.steps);
        if !pick.is_multiple_of(3) {
            return Ok(());
        }
        let n = (pick >> 8) % 7;
        let row = |table: &str| {
            format!(
                "(SELECT rowid FROM {table} ORDER BY rowid LIMIT 1
                  OFFSET {n} % max(1, (SELECT count(*) FROM {table})))"
            )
        };
        let sql = match (pick >> 4) % 8 {
            0 => format!(
                "UPDATE books SET title = 'between{n}' WHERE id = {}",
                row("books")
            ),
            1 => format!(
                "INSERT INTO notes (book_id, body) SELECT {}, 'between' WHERE EXISTS (SELECT 1 FROM books)",
                row("books")
            ),
            2 => format!("DELETE FROM tags WHERE rowid = {}", row("tags")),
            3 => format!("DELETE FROM books WHERE id = {}", row("books")),
            4 => format!(
                "INSERT OR IGNORE INTO shelves (name) VALUES ('shelf{}')",
                n % 3
            ),
            5 => format!(
                "INSERT OR IGNORE INTO tags (book_id, tag) SELECT {}, 'tag{}' WHERE EXISTS (SELECT 1 FROM books)",
                row("books"),
                n % 2
            ),
            6 => format!(
                "UPDATE OR IGNORE books SET isbn = 'i{}' WHERE id = {}",
                n % 2,
                row("books")
            ),
            _ => format!(
                "UPDATE notes SET body = 'between{n}' WHERE id = {}",
                row("notes")
            ),
        };
        self.living().await?;
        self.run(&sql).await;
        Ok(())
    }

    /// Every write in a bundle sent since the last look reached a member its group shows, as
    /// the replica holds things once every step of the collect that made it is in, unless none
    /// is: it went to that member, or went with its field, value and clock to members of the
    /// group of which that member is one, as an edit goes to every live member. A write to an
    /// owner field goes to every member, and one to an entity the bundle makes to it. What the
    /// application writes between two steps is collected as by a later collect, so the writes
    /// collected before it are judged before it. An apply collects local edits first, then
    /// merges its incoming batch. A write moved by that merge needs a destination live
    /// after the batch, which can revive a member or change its group.
    async fn living(&mut self) -> Result<(), String> {
        let before = self.held_before.take();
        let outbox = self.replica.outbox(&mut self.conn, u32::MAX).await.unwrap();
        let fresh: Vec<&Change> = outbox
            .changes
            .iter()
            .filter(|ch| !self.judged.contains(&ch.clock))
            .collect();
        if fresh.is_empty() {
            return Ok(());
        }
        let schema = self.replica.registry().model_schema();
        let applying = before.is_some();
        let mut held = match before {
            Some(held) => held,
            None => self.holding().await,
        };
        held.extend(fresh.iter().map(|ch| (*ch).clone()));
        let merge = model::merge(&schema, &held);
        let mut after = None;
        let owner = |ch: &Change| {
            schema.collection(&ch.collection).is_some_and(|c| {
                c.fields
                    .iter()
                    .any(|f| f.name == ch.field && matches!(f.kind, FieldKind::Owner(_)))
            })
        };
        for ch in fresh
            .iter()
            .filter(|ch| ch.field != DELETED && ch.field != ALIAS)
        {
            let made = fresh.iter().any(|m| {
                m.gid == ch.gid
                    && m.clock == ch.clock
                    && m.field == DELETED
                    && m.value == Value::Int(0)
            });
            let Some(e) = merge.entities.get(&ch.gid) else {
                continue;
            };
            let shown = merge
                .entities
                .values()
                .any(|m| m.collection == e.collection && m.canonical == e.canonical && m.live);
            let reached = fresh.iter().any(|w| {
                w.collection == ch.collection
                    && w.field == ch.field
                    && w.clock == ch.clock
                    && w.value == ch.value
                    && merge
                        .entities
                        .get(&w.gid)
                        .is_some_and(|m| m.live && m.canonical == e.canonical)
            });
            if !e.live && shown && !made && !reached && !owner(ch) {
                if applying {
                    // Require evidence of the original write on another member. A new
                    // local edit still has to reach a member live at collection time.
                    let now = after.get_or_insert_with(|| {
                        let mut seen = self.taken.clone();
                        seen.extend(outbox.changes.iter().cloned());
                        model::merge(&schema, &seen)
                    });
                    if moved_on_apply(ch, &self.taken, now) {
                        continue;
                    }
                }
                return Err(format!(
                    "{} {:?}.{} = {:?} at {:?} went to a member that is not live, where its \
                     group has one that is",
                    ch.collection, ch.gid, ch.field, ch.value, ch.clock
                ));
            }
        }
        self.judged.extend(fresh.iter().map(|ch| ch.clock));
        Ok(())
    }

    /// Since the last look, as the model merges what the replica held then and holds now, each
    /// group live now shows, to each field, a write that is or passes:
    ///
    /// - the write its members' group showed then, where a member that held it was live then and
    ///   has died since with its owner, not deleted itself;
    /// - the write that its members dead now, not deleted, that were in no live group then would
    ///   show, from what they hold now.
    ///
    /// A `together` set is judged by the latest write to it. Owner fields and natural keys are not
    /// judged.
    async fn judge(&mut self) -> Result<(), String> {
        if !self.judging {
            return Ok(());
        }
        let schema = self.replica.registry().model_schema();
        let now = model::merge(&schema, &self.holding().await);
        self.judge_snapshot(&schema, now)
    }

    fn judge_snapshot(&mut self, schema: &model::Schema, now: model::Merge) -> Result<(), String> {
        let Some(was) = self.judged_at.replace(now.clone()) else {
            return Ok(());
        };
        let live = |m: &model::Merge| {
            let mut groups: std::collections::BTreeMap<(String, Gid), Vec<Gid>> =
                std::collections::BTreeMap::new();
            for (g, e) in m.entities.iter().filter(|(_, e)| e.live) {
                groups
                    .entry((e.collection.clone(), e.canonical))
                    .or_default()
                    .push(*g);
            }
            groups
        };
        let (live_was, live_now) = (live(&was), live(&now));
        let gone = |e: &model::Entity| {
            !e.live && !matches!(e.registers.get(DELETED), Some((Value::Int(1), _)))
        };
        for ((collection, _), before) in &live_was {
            let Some(c) = schema.collection(collection) else {
                continue;
            };
            let mut dying: std::collections::BTreeMap<Gid, Vec<Gid>> =
                std::collections::BTreeMap::new();
            for d in before {
                if let Some(n) = now.entities.get(d).filter(|n| gone(n)) {
                    dying.entry(n.canonical).or_default().push(*d);
                }
            }
            for (canonical, dead) in dying {
                let Some(after) = live_now.get(&(collection.clone(), canonical)) else {
                    continue;
                };
                shows(
                    c,
                    (&was, before),
                    &dead,
                    (&now, after),
                    "died with its member",
                )?;
            }
        }
        for ((collection, canonical), after) in &live_now {
            let Some(c) = schema.collection(collection) else {
                continue;
            };
            let lending: Vec<Gid> = now
                .entities
                .iter()
                .filter(|(g, e)| {
                    &e.collection == collection
                        && e.canonical == *canonical
                        && gone(e)
                        && was.entities.get(*g).is_none_or(|w| {
                            !live_was.contains_key(&(w.collection.clone(), w.canonical))
                        })
                })
                .map(|(g, _)| *g)
                .collect();
            if !lending.is_empty() {
                shows(
                    c,
                    (&now, &lending),
                    &lending,
                    (&now, after),
                    "is held by members that were in no live group, where their group shows",
                )?;
            }
        }
        Ok(())
    }

    /// Checks the replica against the model, and records what it answers of who made each live
    /// group and wrote each field, with the changes and registry it answers from.
    async fn midway(&mut self) -> Result<(), String> {
        self.judge().await?;
        self.living().await?;
        let (seen, answers) =
            support::midway_answering(&mut self.conn, &self.replica, &self.taken).await?;
        let mut held: BTreeSet<String> = seen.iter().map(|c| format!("{c:?}")).collect();
        held.insert(format!("upgraded {}", self.upgraded));
        self.origins = Some((held, answers));
        self.files = self.files_now().await?;
        Ok(())
    }

    async fn upgrade(&mut self) -> Result<(), String> {
        if !self.upgraded {
            self.upgraded = true;
            self.judged_at = None;
            self.held_at_upgrade = Some(self.holding().await);
            self.replica = Replica::new(registry(true));
            self.install().await?;
            self.midway().await?;
        }
        Ok(())
    }

    /// Runs the application's own write, which a constraint may refuse.
    async fn run(&mut self, sql: &str) {
        let _ = sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&mut self.conn)
            .await;
    }

    async fn lines(&mut self, sql: &str) -> Vec<String> {
        sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .fetch_all(&mut self.conn)
            .await
            .unwrap()
    }

    async fn one(&mut self, sql: &str) -> Option<i64> {
        sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .fetch_optional(&mut self.conn)
            .await
            .unwrap()
            .flatten()
    }

    async fn pick(&mut self, table: &str, n: usize) -> Option<i64> {
        let ids: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT rowid FROM {table} ORDER BY 1"
        )))
        .fetch_all(&mut self.conn)
        .await
        .unwrap();
        (!ids.is_empty()).then(|| ids[n % ids.len()])
    }

    /// The rows, registers and alias groups.
    async fn state(&mut self) -> String {
        let kernel = support::read(&mut self.conn, &self.replica).await;
        let inspection = self.replica.inspect(&mut self.conn).await.unwrap();
        format!(
            "{:?}\n{:?}\n{:?}",
            kernel.view, inspection.registers, inspection.aliases
        )
    }

    /// Observe the collect inside a single apply. Facts::keep attempts one claim even for
    /// duplicates. merge_unless keeps a whole batch before sending every local change.
    /// Thus the counts balance at the end of collect. Incoming facts are never sent,
    /// so later local batches (rehomes and settle aliases) cannot restore that balance.
    /// This relies on that ordering, admitted local writes and storable property inputs.
    async fn watch_collect(&mut self) {
        sqlx::raw_sql(
            "CREATE TEMP TABLE apply_counts (kept INTEGER, sent INTEGER, prefix INTEGER);
             INSERT INTO apply_counts VALUES (0, 0, 0);
             CREATE TEMP TRIGGER count_kept BEFORE INSERT ON main.fongo_claims BEGIN
                 UPDATE apply_counts SET kept = kept + 1;
             END;
             CREATE TEMP TRIGGER count_sent AFTER INSERT ON main.fongo_outbox BEGIN
                 UPDATE apply_counts SET sent = sent + 1,
                     prefix = CASE WHEN sent + 1 = kept THEN kept ELSE prefix END;
             END;",
        )
        .execute(&mut self.conn)
        .await
        .unwrap();
    }

    async fn judge_collect(&mut self, batch: &[Change], sent: &[Change]) -> Result<(), String> {
        let (kept, appended, prefix): (i64, i64, i64) =
            sqlx::query_as("SELECT kept, sent, prefix FROM temp.apply_counts")
                .fetch_one(&mut self.conn)
                .await
                .unwrap();
        sqlx::raw_sql(
            "DROP TRIGGER temp.count_kept;
             DROP TRIGGER temp.count_sent;
             DROP TABLE temp.apply_counts;",
        )
        .execute(&mut self.conn)
        .await
        .unwrap();

        let schema = self.replica.registry().model_schema();
        let admitted = batch
            .iter()
            .filter(|ch| fongo_sync_sqlite::core::source::admit(&schema, ch).is_some())
            .count();
        assert_eq!(appended as usize, sent.len());
        assert_eq!(kept as usize, sent.len() + admitted);
        assert!((0..=appended).contains(&prefix));
        let held = self.held_before.as_ref().unwrap();
        if self.judged_at.is_none() {
            self.judged_at = Some(model::merge(&schema, held));
        }
        // With no admitted input there is no distinct incoming transition. The final
        // snapshot in midway judges the entire balanced prefix in that case.
        if admitted == 0 {
            assert_eq!(prefix, appended);
            return Ok(());
        }
        let mut held = held.clone();
        held.extend_from_slice(&sent[..prefix as usize]);
        self.judge_snapshot(&schema, model::merge(&schema, &held))
    }

    async fn apply(&mut self, batch: &[Change]) -> Result<(), String> {
        self.living().await?;
        self.held_before = Some(self.holding().await);
        let before = self.files_now().await?;
        let waiting = self
            .replica
            .outbox(&mut self.conn, u32::MAX)
            .await
            .unwrap()
            .changes
            .len();
        self.taken.extend(batch.iter().cloned());
        self.writes
            .before(&mut self.conn, &self.replica, &self.taken)
            .await;
        if self.judging {
            self.watch_collect().await;
        }
        let applied = self.replica.apply(&mut self.conn, batch).await.unwrap();
        let outbox = self.replica.outbox(&mut self.conn, u32::MAX).await.unwrap();
        if self.judging {
            self.judge_collect(batch, &outbox.changes[waiting..])
                .await?;
        }
        self.writes.touched(&applied.touched);
        self.writes.after(&mut self.conn, &self.replica).await;
        if !self.world.shared() && !applied.shared.is_empty() {
            return Err(format!(
                "no two databases share a node, yet an apply reports {:?}",
                applied.shared
            ));
        }
        self.midway().await?;
        let mut brought = support::files::carried(batch);
        brought.extend(support::files::carried(&outbox.changes[waiting..]));
        support::files::reported(&before, &self.files, &applied.files, Some(&brought))
            .map_err(|e| format!("applying: {e}"))
    }

    /// Declares two rows of a minted collection one record. A refusal must leave everything as
    /// it was, what the application wrote since the last collect still to be collected.
    /// Writes to a record that several entities make one and, before or after (`first`), leaves
    /// dead the entity the write goes to as the replica holds things, its smallest live one,
    /// where another stays live: `kind` 0 retitles a book and deletes the shelf that entity is
    /// on, 1 writes a tag's note and deletes the shelf of the book that entity is on, and 2
    /// writes a note and moves the book that entity is on to a shelf of its own, then deletes
    /// that shelf. The record is the `n`th row, or the first after it, that offers this; where
    /// none does, two rows that would are first declared one record, made here on two shelves
    /// of their own where the replica holds no such two and `apart` asks for them.
    async fn written_as_it_dies(
        &mut self,
        n: usize,
        kind: u8,
        v: u8,
        first: bool,
        apart: bool,
    ) -> Result<(), String> {
        if self.write_as_it_dies(n, kind, v, first).await? {
            return Ok(());
        }
        let (collection, pairs) = match kind {
            0 | 1 => (
                "books",
                "SELECT a.id, b.id FROM books a JOIN books b ON a.id < b.id AND a.shelf_id != b.shelf_id
                  ORDER BY 1, 2",
            ),
            _ => (
                "notes",
                "SELECT a.id, b.id FROM notes a JOIN notes b ON a.id < b.id AND a.book_id != b.book_id
                  ORDER BY 1, 2",
            ),
        };
        let mut found: Vec<(i64, i64)> = sqlx::query_as(pairs)
            .fetch_all(&mut self.conn)
            .await
            .unwrap();
        if found.is_empty() && apart {
            for side in ["a", "b"] {
                self.run(&format!(
                    "INSERT OR IGNORE INTO shelves (name) VALUES ('apart{side}')"
                ))
                .await;
                self.run(&format!(
                    "INSERT INTO books (shelf_id, title, seen)
                     SELECT id, 'apart{v}', 0 FROM shelves WHERE name = 'apart{side}'"
                ))
                .await;
                if kind == 2 {
                    self.run(&format!(
                        "INSERT INTO notes (book_id, body) SELECT max(id), 'apart{v}' FROM books"
                    ))
                    .await;
                }
            }
            found = sqlx::query_as(pairs)
                .fetch_all(&mut self.conn)
                .await
                .unwrap();
        }
        let pairs = found;
        let Some(&(a, b)) = pairs.get(n % pairs.len().max(1)) else {
            return Ok(());
        };
        if kind == 1 {
            self.run(&format!(
                "INSERT OR IGNORE INTO tags (book_id, tag) VALUES ({a}, 'tag{v}'), ({b}, 'tag{v}')"
            ))
            .await;
        }
        self.declare_rows(collection, a, b, true).await?;
        self.write_as_it_dies(n, kind, v, first).await.map(drop)
    }

    /// [`Peer::written_as_it_dies`] on a record that offers it, if any; whether one did.
    async fn write_as_it_dies(
        &mut self,
        n: usize,
        kind: u8,
        v: u8,
        first: bool,
    ) -> Result<bool, String> {
        let (collection, owner, rows) = match kind {
            0 => (
                "books",
                "shelf_id",
                "SELECT json_array(id), id FROM books ORDER BY id",
            ),
            1 => (
                "tags",
                "book_id",
                "SELECT json_array(book_id, tag), rowid FROM tags ORDER BY rowid",
            ),
            _ => (
                "notes",
                "book_id",
                "SELECT json_array(id), id FROM notes ORDER BY id",
            ),
        };
        let rows: Vec<(String, i64)> = sqlx::query_as(rows)
            .fetch_all(&mut self.conn)
            .await
            .unwrap();
        let schema = self.replica.registry().model_schema();
        let merge = model::merge(&schema, &self.holding().await);
        let names = |gid: Gid, field: &str| match merge.entities.get(&gid)?.registers.get(field) {
            Some((Value::Ref(to), _)) => Some(*to),
            _ => None,
        };
        for i in 0..rows.len() {
            let (key, row) = &rows[(n + i) % rows.len()];
            let Some(gid) = self
                .replica
                .gid_for_key(&mut self.conn, collection, key)
                .await
                .unwrap()
            else {
                continue;
            };
            let Some(canonical) = merge.entities.get(&gid).map(|e| e.canonical) else {
                continue;
            };
            let live: Vec<Gid> = merge
                .entities
                .iter()
                .filter(|(_, e)| e.collection == collection && e.canonical == canonical && e.live)
                .map(|(g, _)| *g)
                .collect();
            let Some(on) = live
                .first()
                .and_then(|w| names(*w, owner))
                .filter(|_| live.len() > 1)
            else {
                continue;
            };
            let (dies, holder) = match kind {
                0 => (Some(on), "shelves"),
                1 => (names(on, "shelf_id"), "shelves"),
                _ => (Some(on), "books"),
            };
            let Some(dies) = dies else {
                continue;
            };
            let Some(local) = self
                .replica
                .key_for_gid(&mut self.conn, holder, dies)
                .await
                .unwrap()
                .and_then(|k| k.trim_matches(['[', ']']).parse::<i64>().ok())
            else {
                continue;
            };
            let shown = match kind {
                0 => format!("SELECT shelf_id FROM books WHERE id = {row}"),
                1 => format!(
                    "SELECT b.shelf_id FROM tags t JOIN books b ON b.id = t.book_id
                      WHERE t.rowid = {row}"
                ),
                _ => format!("SELECT book_id FROM notes WHERE id = {row}"),
            };
            if self.one(&shown).await == Some(local) {
                continue;
            }
            let write = match kind {
                0 => format!("UPDATE books SET title = 'dying{v}' WHERE id = {row}"),
                1 => format!("UPDATE tags SET note = 'dying{v}' WHERE rowid = {row}"),
                _ => format!("UPDATE notes SET body = 'dying{v}' WHERE id = {row}"),
            };
            let mut writes = match kind {
                0 | 1 => vec![format!("DELETE FROM shelves WHERE id = {local}")],
                _ => {
                    self.run(&format!(
                        "INSERT OR IGNORE INTO shelves (name) VALUES ('aside{local}')"
                    ))
                    .await;
                    vec![
                        format!(
                            "UPDATE books SET shelf_id =
                               (SELECT id FROM shelves WHERE name = 'aside{local}')
                              WHERE id = {local}"
                        ),
                        format!("DELETE FROM shelves WHERE name = 'aside{local}'"),
                    ]
                }
            };
            writes.insert(if first { 0 } else { 1 }, write);
            for sql in &writes {
                self.run(sql).await;
            }
            return Ok(true);
        }
        Ok(false)
    }

    async fn declare(&mut self, which: usize, n: usize, m: usize) -> Result<(), String> {
        let collection = ["shelves", "authors", "books", "notes", "series"][which % 5];
        let ids: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT id FROM {collection} ORDER BY 1"
        )))
        .fetch_all(&mut self.conn)
        .await
        .unwrap();
        if ids.len() < 2 {
            return Ok(());
        }
        let keep = ids[n % ids.len()];
        let others: Vec<i64> = ids.into_iter().filter(|id| *id != keep).collect();
        let fold = others[m % others.len()];
        // Every other draw clears the folded row's identity first, so that more of them merge.
        self.declare_rows(collection, keep, fold, m % 2 == 1).await
    }

    /// Declares rows `keep` and `fold` of `collection` one record, first clearing the identity of
    /// `fold` if `clear`, and checks that a refusal changes nothing.
    async fn declare_rows(
        &mut self,
        collection: &str,
        keep: i64,
        fold: i64,
        clear: bool,
    ) -> Result<(), String> {
        let identity = match collection {
            "shelves" => Some("name"),
            "books" => Some("isbn"),
            "series" => Some("code"),
            _ => None,
        };
        if let Some(column) = identity.filter(|_| clear) {
            self.run(&format!(
                "UPDATE {collection} SET {column} = NULL WHERE id = {fold}"
            ))
            .await;
        }
        let unwritten = self.writes.clone();
        self.writes
            .before(&mut self.conn, &self.replica, &self.taken)
            .await;
        let before = (
            self.state().await,
            self.holding().await,
            self.replica
                .inspect(&mut self.conn)
                .await
                .unwrap()
                .uncollected,
        );
        let declared = self
            .replica
            .declare_same(
                &mut self.conn,
                collection,
                &format!("[{keep}]"),
                &format!("[{fold}]"),
            )
            .await;
        match declared {
            Ok(declared) => {
                self.writes.touched(&declared.touched);
                self.writes.after(&mut self.conn, &self.replica).await;
            }
            Err(Error::Refused(why)) => {
                self.writes = unwritten;
                let after = (
                    self.state().await,
                    self.holding().await,
                    self.replica
                        .inspect(&mut self.conn)
                        .await
                        .unwrap()
                        .uncollected,
                );
                if after != before {
                    return Err(format!(
                        "declaring {collection} {keep} and {fold} refused ({why}) and changed what the replica holds"
                    ));
                }
            }
            Err(e) => return Err(format!("declaring {collection} {keep} and {fold}: {e}")),
        }
        self.midway().await
    }

    async fn push(&mut self, hub: &mut Vec<Change>) -> Result<(), String> {
        self.writes
            .before(&mut self.conn, &self.replica, &self.taken)
            .await;
        // Every other push collects with no writes between its steps, and a copy of the database
        // collects whole: the two must send, hold and show the same.
        self.pushes += 1;
        let quiet = self.step.is_some() && mix(self.seed, 10_000 + self.pushes).is_multiple_of(2);
        let whole = if quiet {
            let (_, mut copy) = self.world.twin(self.n, &mut self.conn).await;
            let start = self
                .replica
                .outbox(&mut copy, 1_000_000)
                .await
                .unwrap()
                .changes
                .len();
            self.replica.collect(&mut copy).await.unwrap();
            Some((start, collected_whole(&mut copy, &self.replica).await))
        } else {
            None
        };
        match self.step {
            None => {
                self.replica.collect(&mut self.conn).await.unwrap();
            }
            Some(rows) => loop {
                let before = self.files_now().await?;
                let waiting = self
                    .replica
                    .outbox(&mut self.conn, u32::MAX)
                    .await
                    .unwrap()
                    .changes
                    .len();
                let collected = self
                    .replica
                    .collect_step(&mut self.conn, rows)
                    .await
                    .counted()
                    .unwrap();
                self.writes.touched(&collected.touched);
                if collected.more {
                    self.writes.after_step(&mut self.conn, &self.replica).await;
                } else {
                    self.writes.after(&mut self.conn, &self.replica).await;
                }
                self.collected().await?;
                let outbox = self.replica.outbox(&mut self.conn, u32::MAX).await.unwrap();
                let brought = support::files::carried(&outbox.changes[waiting..]);
                support::files::reported(&before, &self.files, &collected.files, Some(&brought))
                    .map_err(|e| format!("collecting a step: {e}"))?;
                if !collected.more {
                    break;
                }
                if !quiet {
                    self.between().await?;
                }
                self.before_step().await;
            },
        }
        if let Some((start, whole)) = whole {
            let stepped = collected_whole(&mut self.conn, &self.replica).await;
            same_as_whole(start, &whole, &stepped)?;
        }
        self.writes.after(&mut self.conn, &self.replica).await;
        let outbox = self
            .replica
            .outbox(&mut self.conn, 1_000_000)
            .await
            .unwrap();
        self.midway().await?;
        let unwritten = self
            .writes
            .unwritten(&mut self.conn, &self.replica, &self.taken, &outbox.changes)
            .await;
        if !unwritten.is_empty() {
            return Err(unwritten.join("\n"));
        }
        if !outbox.changes.is_empty() {
            self.taken.extend(outbox.changes.iter().cloned());
            hub.extend(outbox.changes);
            self.sent = Some((hub.len(), outbox.through));
        }
        self.replica
            .acknowledge(&mut self.conn, outbox.through)
            .await
            .unwrap();
        self.midway().await
    }

    /// Takes the changes `pick` chooses among those not yet seen, in order or reversed. `twice`
    /// takes the same batch again, which must change nothing, and then a slice of what was
    /// already seen.
    async fn deliver(
        &mut self,
        hub: &[Change],
        pick: impl Fn(usize) -> bool,
        reverse: bool,
        twice: bool,
    ) -> Result<(), String> {
        self.seen.resize(hub.len(), false);
        let mut chosen: Vec<usize> = (0..hub.len())
            .filter(|&i| !self.seen[i] && pick(i))
            .collect();
        if reverse {
            chosen.reverse();
        }
        let batch: Vec<Change> = chosen.iter().map(|&i| hub[i].clone()).collect();
        for i in chosen {
            self.seen[i] = true;
        }
        self.apply(&batch).await?;
        if let Some((end, through)) = self.sent
            && self.seen[..end].iter().all(|s| *s)
        {
            self.replica
                .release_bases(&mut self.conn, through)
                .await
                .unwrap();
            self.sent = None;
        }
        if twice {
            let before = self.state().await;
            self.replica.apply(&mut self.conn, &batch).await.unwrap();
            assert_eq!(
                before,
                self.state().await,
                "a batch applied again changed something"
            );
            let start = hub.len() / 3;
            let again: Vec<Change> = (start..hub.len())
                .filter(|&i| self.seen[i])
                .map(|i| hub[i].clone())
                .collect();
            self.apply(&again).await?;
        }
        Ok(())
    }
}

/// What a collect leaves: the outbox, the application's rows and the registers' values.
struct Left {
    outbox: Vec<Change>,
    rows: Vec<String>,
    values: Vec<String>,
    /// Each natural entity's gid as its key derives it read in group terms: see `same_as_whole`.
    natural: std::collections::BTreeMap<fongo_sync_sqlite::core::Gid, fongo_sync_sqlite::core::Gid>,
}

async fn collected_whole(conn: &mut SqliteConnection, replica: &Replica) -> Left {
    use fongo_sync_sqlite::Key;
    use fongo_sync_sqlite::core::{Gid, Value};
    use std::collections::BTreeMap;
    let mut rows = Vec::new();
    for table in [
        "shelves",
        "authors",
        "books",
        "notes",
        "marks",
        "tags",
        "settings",
        "covers",
        "series",
        "volumes",
        "attachments",
    ] {
        let sql = format!("SELECT * FROM {table} ORDER BY rowid");
        for row in support::rows(conn, &sql, &[]).await {
            rows.push(format!("{table} {row:?}"));
        }
    }
    let mut inspection = replica.inspect(conn).await.unwrap();
    // A reference is held as the group it names: see `same_as_whole`.
    let canonical: BTreeMap<Gid, _> = inspection
        .aliases
        .iter()
        .map(|(_, g, k)| (*g, *k))
        .collect();
    let in_group = |v: &Value| match v {
        Value::Ref(r) => Value::Ref(*canonical.get(r).unwrap_or(r)),
        v => v.clone(),
    };
    // Only a gid its key derives is read in group terms, so one it does not derive still shows.
    let mut natural = BTreeMap::new();
    for c in replica.registry().collections() {
        let Key::Natural { fields } = &c.key else {
            continue;
        };
        let mut held: BTreeMap<Gid, BTreeMap<&str, &Value>> = BTreeMap::new();
        for (_, g, f, v, _) in inspection.registers.iter().filter(|r| r.0 == c.name) {
            held.entry(*g).or_default().insert(f.as_str(), v);
        }
        for (g, held) in held {
            let Some(values) = fields
                .iter()
                .map(|f| held.get(f.as_str()).map(|v| (*v).clone()))
                .collect::<Option<Vec<Value>>>()
            else {
                continue;
            };
            if Gid::derive(&c.name, &values) == g {
                let read: Vec<Value> = values.iter().map(in_group).collect();
                natural.insert(g, Gid::derive(&c.name, &read));
            }
        }
    }
    // Inspection orders registers by the stored gid. Deriving a tag from another
    // member of the same book group can put it on the other side of a second tag.
    // Compare in derived order. The stable sort keeps every member's fields together
    // and preserves their order and multiplicity when several gids map to one.
    inspection
        .registers
        .sort_by_key(|(_, g, _, _, _)| *natural.get(g).unwrap_or(g));
    Left {
        outbox: replica.outbox(conn, 1_000_000).await.unwrap().changes,
        rows,
        values: inspection
            .registers
            .iter()
            .map(|(c, g, f, v, _)| {
                let g = natural.get(g).unwrap_or(g);
                format!("{c} {g:?} {f} {:?}", in_group(v))
            })
            .chain(inspection.aliases.iter().map(|a| format!("{a:?}")))
            .collect(),
        natural,
    }
}

/// Collecting in steps sent, from `start` of the outbox, what collecting whole did: the same
/// changes in clock order, aliases joining the same groups, and the same rows and values.
fn same_as_whole(start: usize, whole: &Left, stepped: &Left) -> Result<(), String> {
    use fongo_sync_sqlite::core::{ALIAS, Gid, Value};
    // A reference may name another member of a group the steps join, as it may across two
    // collects: references are compared by the group they name, each side's groups joined by
    // the aliases it sent, and a natural entity by the key it derives so read.
    let groups = |left: &Left| {
        let mut parent: std::collections::BTreeMap<Gid, Gid> = std::collections::BTreeMap::new();
        fn root(parent: &std::collections::BTreeMap<Gid, Gid>, mut g: Gid) -> Gid {
            while let Some(&p) = parent.get(&g) {
                if p == g {
                    break;
                }
                g = p;
            }
            g
        }
        for c in left.outbox[start..].iter().filter(|c| c.field == ALIAS) {
            if let Value::Ref(b) = c.value {
                let (ra, rb) = (root(&parent, c.gid), root(&parent, b));
                if ra != rb {
                    parent.insert(ra.max(rb), ra.min(rb));
                }
            }
        }
        move |g: Gid| root(&parent, g)
    };
    let plain = |left: &Left| {
        let group = groups(left);
        let mut changes: Vec<&Change> = left.outbox[start..]
            .iter()
            .filter(|c| c.field != ALIAS)
            .collect();
        changes.sort_by_key(|c| c.clock);
        changes
            .iter()
            .map(|c| {
                let value = match &c.value {
                    Value::Ref(g) => Value::Ref(group(*g)),
                    v => v.clone(),
                };
                let gid = left.natural.get(&c.gid).unwrap_or(&c.gid);
                format!("{} {gid:?} {} {value:?}", c.collection, c.field)
            })
            .collect::<Vec<_>>()
    };
    if plain(whole) != plain(stepped) {
        return Err(format!(
            "collected in steps, sent otherwise than whole:\n{:#?}\n{:#?}",
            plain(whole),
            plain(stepped)
        ));
    }
    if whole.rows != stepped.rows {
        return Err(format!(
            "collected in steps, rows differ from whole:\n{:#?}\n{:#?}",
            whole.rows, stepped.rows
        ));
    }
    if whole.values != stepped.values {
        return Err(format!(
            "collected in steps, values or groups differ from whole:\n{:#?}\n{:#?}",
            whole.values, stepped.values
        ));
    }
    Ok(())
}

fn mix(seed: u64, i: usize) -> u64 {
    let mut x = seed ^ (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    x ^= x >> 33;
    x = x.wrapping_mul(0xff51_afd7_ed55_8ccd);
    x ^ (x >> 33)
}

#[derive(Debug, Clone)]
enum Op {
    AddShelf(u8),
    RenameShelf(usize, u8),
    DeleteShelf(usize),
    AddBook(usize, u8, u8),
    SetTitle(usize, u8),
    SetIsbn(usize, u8),
    SetStatus(usize, u8),
    SetAuthor(usize, usize),
    SetExtra(usize, u8),
    SetRating(usize, u8),
    DeleteBook(usize),
    MoveBookDeleteShelf(usize, usize),
    MoveNoteDeleteShelf(usize, usize),
    MoveNoteDeleteBook(usize, usize),
    MoveMarkDeleteBook(usize, usize),
    /// See [`Peer::written_as_it_dies`].
    WrittenAsItDies(usize, u8, u8, bool, bool),
    AddAuthor(u8),
    DeleteAuthor(usize),
    SetFavourite(usize, usize),
    AddNote(usize, u8),
    SetNote(usize, u8),
    DeleteNote(usize),
    AddMark(usize, u8),
    DeleteMark(usize),
    AddTag(usize, u8),
    SetTagNote(usize, u8),
    DeleteTag(usize),
    SetSetting(u8, u8),
    DeleteSetting(u8),
    AddCover(usize),
    AddSeries(u8, u8),
    SetSeriesCode(usize, u8),
    AddVolume(usize, u8),
    /// Declares the `.1`th row of the `.0`th minted collection and the `.2`th of the others one
    /// record.
    Declare(usize, usize, usize),
    SetCover(usize, u8),
    SetScan(usize, u8),
    AddAttachment(usize, u8),
    SetAttachment(usize, u8),
    DeleteAttachment(usize),
    /// Clears the files of every deleted entity.
    Purge,
    /// A write with the triggers suspended, sent on resuming.
    Suspended(usize, u8),
    /// A title written with the triggers suspended as a blob that begins as a file reference
    /// does, kept as this replica's own on resuming.
    Pinned(usize, u8),
    Upgrade,
    Sync,
    Push,
    Deliver(u64, bool, bool),
    /// Takes everything one device has sent that this peer has not seen, as a device that reads
    /// each device's log in turn does.
    Log(usize, bool),
    /// This peer's database is replaced by a copy of the database of peer `.0`, which issues the
    /// clocks that one issues. With the clock held still, each of the two titles its `.1`th book
    /// with a title of its own and sends it, so the two changes share a clock.
    Copy(usize, usize),
    /// This peer keeps a copy of its database.
    Backup,
    /// This peer's database goes back to the copy it kept, if any, and issues again the clocks
    /// it issued since.
    Restore,
}

fn arb_op() -> impl Strategy<Value = Op> {
    let n = 0usize..6;
    let v = 0u8..3;
    prop_oneof![
        3 => v.clone().prop_map(Op::AddShelf),
        2 => (n.clone(), v.clone()).prop_map(|(a, b)| Op::RenameShelf(a, b)),
        1 => n.clone().prop_map(Op::DeleteShelf),
        8 => (n.clone(), v.clone(), 0u8..4).prop_map(|(a, b, c)| Op::AddBook(a, b, c)),
        3 => (n.clone(), v.clone()).prop_map(|(a, b)| Op::SetTitle(a, b)),
        5 => (n.clone(), 0u8..4).prop_map(|(a, b)| Op::SetIsbn(a, b)),
        3 => (n.clone(), 0u8..4).prop_map(|(a, b)| Op::SetStatus(a, b)),
        2 => (n.clone(), n.clone()).prop_map(|(a, b)| Op::SetAuthor(a, b)),
        3 => (n.clone(), v.clone()).prop_map(|(a, b)| Op::SetExtra(a, b)),
        2 => (n.clone(), v.clone()).prop_map(|(a, b)| Op::SetRating(a, b)),
        1 => n.clone().prop_map(Op::DeleteBook),
        1 => (n.clone(), n.clone()).prop_map(|(a, b)| Op::MoveBookDeleteShelf(a, b)),
        1 => (n.clone(), n.clone()).prop_map(|(a, b)| Op::MoveNoteDeleteShelf(a, b)),
        1 => (n.clone(), n.clone()).prop_map(|(a, b)| Op::MoveNoteDeleteBook(a, b)),
        1 => (n.clone(), n.clone()).prop_map(|(a, b)| Op::MoveMarkDeleteBook(a, b)),
        4 => (n.clone(), 0u8..3, v.clone(), any::<bool>(), 0u8..4)
            .prop_map(|(a, b, c, d, e)| Op::WrittenAsItDies(a, b, c, d, e == 0)),
        2 => v.clone().prop_map(Op::AddAuthor),
        1 => n.clone().prop_map(Op::DeleteAuthor),
        2 => (n.clone(), n.clone()).prop_map(|(a, b)| Op::SetFavourite(a, b)),
        5 => (n.clone(), v.clone()).prop_map(|(a, b)| Op::AddNote(a, b)),
        3 => (n.clone(), v.clone()).prop_map(|(a, b)| Op::SetNote(a, b)),
        1 => n.clone().prop_map(Op::DeleteNote),
        5 => (n.clone(), v.clone()).prop_map(|(a, b)| Op::AddMark(a, b)),
        1 => n.clone().prop_map(Op::DeleteMark),
        4 => (n.clone(), 0u8..2).prop_map(|(a, b)| Op::AddTag(a, b)),
        2 => (n.clone(), v.clone()).prop_map(|(a, b)| Op::SetTagNote(a, b)),
        1 => n.clone().prop_map(Op::DeleteTag),
        2 => (0u8..2, v.clone()).prop_map(|(a, b)| Op::SetSetting(a, b)),
        1 => (0u8..2).prop_map(Op::DeleteSetting),
        2 => n.clone().prop_map(Op::AddCover),
        3 => (0u8..2, v.clone()).prop_map(|(a, b)| Op::AddSeries(a, b)),
        2 => (n.clone(), 0u8..2).prop_map(|(a, b)| Op::SetSeriesCode(a, b)),
        2 => (n.clone(), v.clone()).prop_map(|(a, b)| Op::AddVolume(a, b)),
        3 => (0usize..5, n.clone(), n.clone()).prop_map(|(a, b, c)| Op::Declare(a, b, c)),
        4 => (n.clone(), 0u8..4).prop_map(|(a, b)| Op::SetCover(a, b)),
        3 => (n.clone(), 0u8..4).prop_map(|(a, b)| Op::SetScan(a, b)),
        3 => (n.clone(), 0u8..4).prop_map(|(a, b)| Op::AddAttachment(a, b)),
        2 => (n.clone(), 0u8..4).prop_map(|(a, b)| Op::SetAttachment(a, b)),
        1 => n.clone().prop_map(Op::DeleteAttachment),
        1 => Just(Op::Purge),
        1 => (n.clone(), v.clone()).prop_map(|(a, b)| Op::Suspended(a, b)),
        1 => (n.clone(), v.clone()).prop_map(|(a, b)| Op::Pinned(a, b)),
        1 => Just(Op::Upgrade),
        4 => Just(Op::Sync),
        2 => Just(Op::Push),
        6 => (any::<u64>(), any::<bool>(), any::<bool>()).prop_map(|(a, b, c)| Op::Deliver(a, b, c)),
        4 => (0usize..5, any::<bool>()).prop_map(|(a, b)| Op::Log(a, b)),
    ]
}

/// Whether the members `after` show, in `now`, to each field of `c` but owner fields, natural
/// keys and `together` sets, a write that is or passes the one the members `before` show in `was`,
/// where one of `held` holds it there; and for each `together` set, one at least as late.
fn shows(
    c: &model::Collection,
    (was, before): (&model::Merge, &[Gid]),
    held: &[Gid],
    (now, after): (&model::Merge, &[Gid]),
    what: &str,
) -> Result<(), String> {
    let collection = &c.name;
    let entry = |m: &model::Merge, g: &Gid, f: &str| {
        m.entities.get(g).and_then(|e| e.registers.get(f)).cloned()
    };
    for f in &c.fields {
        let key = matches!(&c.identity, Identity::Natural(k) if k.contains(&f.name));
        if matches!(f.kind, FieldKind::Owner(_))
            || key
            || c.together.iter().any(|set| set.contains(&f.name))
        {
            continue;
        }
        let best = |m: &model::Merge, members: &[Gid]| {
            let mut best: Option<(Value, Hlc)> = None;
            for g in members {
                if let Some((v, k)) = entry(m, g, &f.name)
                    && wins(f.strategy, best.as_ref().map(|(v, k)| (v, k)), &v, &k)
                {
                    best = Some((v, k));
                }
            }
            best
        };
        let Some((v, k)) = best(was, before) else {
            continue;
        };
        let holds = held
            .iter()
            .any(|d| entry(was, d, &f.name).is_some_and(|(w, at)| at == k && w == v));
        let shown = best(now, after);
        if holds && wins(f.strategy, shown.as_ref().map(|(v, k)| (v, k)), &v, &k) {
            return Err(format!(
                "{collection} {held:?}.{} = {v:?} at {k:?} {what}, where its group shows {shown:?}",
                f.name
            ));
        }
    }
    for set in &c.together {
        let latest = |m: &model::Merge, members: &[Gid]| {
            members
                .iter()
                .flat_map(|g| set.iter().filter_map(|f| entry(m, g, f)))
                .map(|(_, k)| k)
                .max()
        };
        let Some(at) = latest(was, before) else {
            continue;
        };
        let holds = held
            .iter()
            .any(|d| latest(was, std::slice::from_ref(d)) == Some(at));
        if holds && latest(now, after).is_none_or(|k| k < at) {
            return Err(format!(
                "{collection} {held:?}: the write to {set:?} at {at:?} {what}, where its group \
                 shows {:?}",
                latest(now, after)
            ));
        }
    }
    Ok(())
}

/// Writes made as their member dies, often, among the writes that make shelves, books, notes and
/// tags and the exchanges that make members one.
fn arb_op_dying() -> impl Strategy<Value = Op> {
    let n = 0usize..6;
    let v = 0u8..3;
    prop_oneof![
        3 => v.clone().prop_map(Op::AddShelf),
        8 => (n.clone(), v.clone(), 0u8..4).prop_map(|(a, b, c)| Op::AddBook(a, b, c)),
        3 => (n.clone(), 0u8..4).prop_map(|(a, b)| Op::SetIsbn(a, b)),
        2 => (n.clone(), v.clone()).prop_map(|(a, b)| Op::SetTitle(a, b)),
        3 => (n.clone(), v.clone()).prop_map(|(a, b)| Op::AddNote(a, b)),
        2 => (n.clone(), 0u8..2).prop_map(|(a, b)| Op::AddTag(a, b)),
        1 => n.clone().prop_map(Op::DeleteShelf),
        1 => n.clone().prop_map(Op::DeleteBook),
        12 => (n.clone(), 0u8..3, v.clone(), any::<bool>())
            .prop_map(|(a, b, c, d)| Op::WrittenAsItDies(a, b, c, d, true)),
        1 => Just(Op::Upgrade),
        4 => Just(Op::Sync),
        4 => Just(Op::Push),
        4 => (any::<u64>(), any::<bool>(), any::<bool>()).prop_map(|(a, b, c)| Op::Deliver(a, b, c)),
    ]
}

/// [`arb_op`], and now and then a database copied over another, backed up or restored.
fn arb_op_copying() -> impl Strategy<Value = Op> {
    prop_oneof![
        30 => arb_op(),
        1 => (0usize..5, 0usize..6).prop_map(|(a, b)| Op::Copy(a, b)),
        1 => Just(Op::Backup),
        1 => Just(Op::Restore),
    ]
}

async fn perform(peer: &mut Peer, op: Op, hub: &mut Vec<Change>) -> Result<(), String> {
    let isbn = |v: u8| {
        if v == 3 {
            "NULL".to_string()
        } else {
            format!("'i{}'", v % 2)
        }
    };
    let sql = match op {
        Op::Upgrade => return peer.upgrade().await,
        Op::Copy(..) | Op::Backup | Op::Restore => unreachable!("done by the run"),
        Op::Purge => return peer.purge().await,
        Op::Suspended(n, v) => {
            let replica = peer.replica.clone();
            peer.writes.suspending(&mut peer.conn, &replica).await;
            replica.suspend(&mut peer.conn).await.unwrap();
            if let Some(id) = peer.pick("books", n).await {
                peer.run(&format!(
                    "UPDATE books SET title = 'quiet{v}' WHERE id = {id}"
                ))
                .await;
            }
            let waiting = peer
                .writes
                .installing(&mut peer.conn, &peer.replica, &peer.taken)
                .await;
            replica.resume(&mut peer.conn, Resume::Send).await.unwrap();
            peer.writes
                .installed(&mut peer.conn, &peer.replica, waiting)
                .await;
            return peer.midway().await;
        }
        Op::Pinned(n, v) => {
            let replica = peer.replica.clone();
            peer.writes.suspending(&mut peer.conn, &replica).await;
            replica.suspend(&mut peer.conn).await.unwrap();
            if let Some(id) = peer.pick("books", n).await {
                peer.run(&format!(
                    "UPDATE books SET title = {} WHERE id = {id}",
                    lookalike_sql(v)
                ))
                .await;
            }
            let waiting = peer
                .writes
                .installing(&mut peer.conn, &peer.replica, &peer.taken)
                .await;
            replica
                .resume(&mut peer.conn, Resume::Baseline)
                .await
                .unwrap();
            peer.writes
                .installed(&mut peer.conn, &peer.replica, waiting)
                .await;
            return peer.midway().await;
        }
        Op::Sync => {
            peer.push(hub).await?;
            return peer.deliver(hub, |_| true, false, false).await;
        }
        Op::Push => return peer.push(hub).await,
        Op::Declare(which, n, m) => return peer.declare(which, n, m).await,
        Op::WrittenAsItDies(n, kind, v, first, apart) => {
            return peer.written_as_it_dies(n, kind, v, first, apart).await;
        }
        Op::Deliver(seed, reverse, twice) => {
            return peer
                .deliver(hub, |i| !mix(seed, i).is_multiple_of(3), reverse, twice)
                .await;
        }
        Op::Log(device, reverse) => {
            let mut devices = Vec::new();
            for change in hub.iter() {
                if !devices.contains(&change.clock.node) {
                    devices.push(change.clock.node);
                }
            }
            let Some(&node) = devices.get(device % devices.len().max(1)) else {
                return Ok(());
            };
            return peer
                .deliver(hub, |i| hub[i].clock.node == node, reverse, false)
                .await;
        }
        Op::AddShelf(v) => format!("INSERT OR IGNORE INTO shelves (name) VALUES ('shelf{v}')"),
        Op::RenameShelf(n, v) => match peer.pick("shelves", n).await {
            Some(id) => format!("UPDATE OR IGNORE shelves SET name = 'shelf{v}' WHERE id = {id}"),
            None => return Ok(()),
        },
        Op::DeleteShelf(n) => match peer.pick("shelves", n).await {
            Some(id) => format!("DELETE FROM shelves WHERE id = {id}"),
            None => return Ok(()),
        },
        Op::AddBook(n, v, i) => match peer.pick("shelves", n).await {
            Some(s) => format!(
                "INSERT OR IGNORE INTO books (shelf_id, title, isbn, seen)
                 VALUES ({s}, 'title{v}', {}, 0)",
                isbn(i)
            ),
            None => return Ok(()),
        },
        Op::SetTitle(n, v) => match peer.pick("books", n).await {
            Some(id) => format!("UPDATE books SET title = 'title{v}' WHERE id = {id}"),
            None => return Ok(()),
        },
        Op::SetIsbn(n, v) => match peer.pick("books", n).await {
            Some(id) => format!(
                "UPDATE OR IGNORE books SET isbn = {} WHERE id = {id}",
                isbn(v)
            ),
            None => return Ok(()),
        },
        Op::SetStatus(n, v) => match peer.pick("books", n).await {
            // A book holds a finish date exactly when it is done.
            Some(id) => {
                let set = match v {
                    0 => "status = 'reading', finished = NULL".to_string(),
                    1 => "status = NULL, finished = NULL".to_string(),
                    _ => format!("status = 'done', finished = {v}"),
                };
                format!("UPDATE books SET {set} WHERE id = {id}")
            }
            None => return Ok(()),
        },
        Op::SetAuthor(n, m) => match (peer.pick("books", n).await, peer.pick("authors", m).await) {
            (Some(b), Some(a)) => format!("UPDATE books SET author_id = {a} WHERE id = {b}"),
            _ => return Ok(()),
        },
        Op::SetExtra(n, v) => match peer.pick("books", n).await {
            Some(id) => format!("UPDATE books SET extra = 'x{v}' WHERE id = {id}"),
            None => return Ok(()),
        },
        Op::SetRating(n, v) => match peer.pick("books", n).await {
            Some(id) => format!("UPDATE books SET rating = {v} WHERE id = {id}"),
            None => return Ok(()),
        },
        Op::DeleteBook(n) => match peer.pick("books", n).await {
            Some(id) => format!("DELETE FROM books WHERE id = {id}"),
            None => return Ok(()),
        },
        Op::MoveBookDeleteShelf(n, m) => {
            let (Some(b), Some(s)) = (peer.pick("books", n).await, peer.pick("shelves", m).await)
            else {
                return Ok(());
            };
            let Some(from) = peer
                .one(&format!("SELECT shelf_id FROM books WHERE id = {b}"))
                .await
                .filter(|from| *from != s)
            else {
                return Ok(());
            };
            peer.run(&format!("UPDATE books SET shelf_id = {s} WHERE id = {b}"))
                .await;
            format!("DELETE FROM shelves WHERE id = {from}")
        }
        Op::MoveNoteDeleteShelf(n, m) => {
            let (Some(note), Some(b)) = (peer.pick("notes", n).await, peer.pick("books", m).await)
            else {
                return Ok(());
            };
            let from = peer
                .one(&format!(
                    "SELECT b.shelf_id FROM notes n JOIN books b ON b.id = n.book_id
                      WHERE n.id = {note}"
                ))
                .await;
            let to = peer
                .one(&format!("SELECT shelf_id FROM books WHERE id = {b}"))
                .await;
            let (Some(from), Some(to)) = (from, to) else {
                return Ok(());
            };
            if from == to {
                return Ok(());
            }
            peer.run(&format!("UPDATE notes SET book_id = {b} WHERE id = {note}"))
                .await;
            format!("DELETE FROM shelves WHERE id = {from}")
        }
        Op::MoveNoteDeleteBook(n, m) | Op::MoveMarkDeleteBook(n, m) => {
            let marks = matches!(op, Op::MoveMarkDeleteBook(..));
            let (child, parent, column) = if marks {
                ("marks", "notes", "note_id")
            } else {
                ("notes", "books", "book_id")
            };
            let (Some(id), Some(to)) = (peer.pick(child, n).await, peer.pick(parent, m).await)
            else {
                return Ok(());
            };
            let Some(from) = peer
                .one(&format!("SELECT {column} FROM {child} WHERE id = {id}"))
                .await
                .filter(|from| *from != to)
            else {
                return Ok(());
            };
            peer.run(&format!(
                "UPDATE OR IGNORE {child} SET {column} = {to} WHERE id = {id}"
            ))
            .await;
            let book = if marks {
                match peer
                    .one(&format!("SELECT book_id FROM notes WHERE id = {from}"))
                    .await
                {
                    Some(book) => book,
                    None => return Ok(()),
                }
            } else {
                from
            };
            format!("DELETE FROM books WHERE id = {book}")
        }
        Op::AddAuthor(v) => format!("INSERT INTO authors (name) VALUES ('author{v}')"),
        Op::DeleteAuthor(n) => match peer.pick("authors", n).await {
            Some(id) => format!("DELETE FROM authors WHERE id = {id}"),
            None => return Ok(()),
        },
        Op::SetFavourite(n, m) => {
            match (peer.pick("authors", n).await, peer.pick("books", m).await) {
                (Some(a), Some(b)) => format!("UPDATE authors SET favourite = {b} WHERE id = {a}"),
                _ => return Ok(()),
            }
        }
        Op::AddNote(n, v) => match peer.pick("books", n).await {
            Some(b) => format!("INSERT INTO notes (book_id, body) VALUES ({b}, 'body{v}')"),
            None => return Ok(()),
        },
        Op::SetNote(n, v) => match peer.pick("notes", n).await {
            Some(id) => format!("UPDATE notes SET body = 'body{v}' WHERE id = {id}"),
            None => return Ok(()),
        },
        Op::DeleteNote(n) => match peer.pick("notes", n).await {
            Some(id) => format!("DELETE FROM notes WHERE id = {id}"),
            None => return Ok(()),
        },
        Op::AddMark(n, v) => match peer.pick("notes", n).await {
            Some(id) => format!("INSERT OR IGNORE INTO marks (note_id, place) VALUES ({id}, {v})"),
            None => return Ok(()),
        },
        Op::DeleteMark(n) => match peer.pick("marks", n).await {
            Some(id) => format!("DELETE FROM marks WHERE id = {id}"),
            None => return Ok(()),
        },
        Op::AddTag(n, v) => match peer.pick("books", n).await {
            Some(b) => format!("INSERT OR IGNORE INTO tags (book_id, tag) VALUES ({b}, 'tag{v}')"),
            None => return Ok(()),
        },
        Op::SetTagNote(n, v) => match peer.pick("tags", n).await {
            Some(id) => format!("UPDATE tags SET note = 'note{v}' WHERE rowid = {id}"),
            None => return Ok(()),
        },
        Op::DeleteTag(n) => match peer.pick("tags", n).await {
            Some(id) => format!("DELETE FROM tags WHERE rowid = {id}"),
            None => return Ok(()),
        },
        Op::SetSetting(k, v) => format!(
            "INSERT INTO settings VALUES ('key{k}', 'value{v}', {})
             ON CONFLICT (key) DO UPDATE SET value = excluded.value, at = excluded.at",
            stamp_sql(k, v)
        ),
        Op::DeleteSetting(k) => format!("DELETE FROM settings WHERE key = 'key{k}'"),
        Op::AddCover(n) => match peer.pick("books", n).await {
            Some(b) => format!("INSERT OR IGNORE INTO covers (book_id, path) VALUES ({b}, 'c')"),
            None => return Ok(()),
        },
        Op::AddSeries(c, v) => {
            format!("INSERT INTO series (code, name) VALUES ('c{c}', 'name{v}')")
        }
        Op::SetSeriesCode(n, c) => match peer.pick("series", n).await {
            Some(id) => format!("UPDATE series SET code = 'c{c}' WHERE id = {id}"),
            None => return Ok(()),
        },
        Op::AddVolume(n, v) => match peer.pick("series", n).await {
            Some(id) => format!("INSERT INTO volumes (series_id, title) VALUES ({id}, 'v{v}')"),
            None => return Ok(()),
        },
        Op::SetCover(n, v) => match peer.pick("books", n).await {
            Some(id) => format!("UPDATE books SET cover = {} WHERE id = {id}", file_sql(v)),
            None => return Ok(()),
        },
        Op::SetScan(n, v) => match peer.pick("notes", n).await {
            Some(id) => format!("UPDATE notes SET scan = {} WHERE id = {id}", file_sql(v)),
            None => return Ok(()),
        },
        Op::AddAttachment(n, v) => match peer.pick("notes", n).await {
            Some(id) => format!(
                "INSERT INTO attachments (note_id, file) VALUES ({id}, {})",
                file_sql(if v == 3 { 3 } else { 4 + v })
            ),
            None => return Ok(()),
        },
        Op::SetAttachment(n, v) => match peer.pick("attachments", n).await {
            Some(id) => format!(
                "UPDATE attachments SET file = {} WHERE id = {id}",
                file_sql(if v == 3 { 3 } else { 4 + v })
            ),
            None => return Ok(()),
        },
        Op::DeleteAttachment(n) => match peer.pick("attachments", n).await {
            Some(id) => format!("DELETE FROM attachments WHERE id = {id}"),
            None => return Ok(()),
        },
    };
    peer.run(&sql).await;
    Ok(())
}

/// Upgrades every peer, then exchanges until a round sends nothing and every peer has seen
/// everything, and a last collect on each finds nothing left to send.
async fn finish(peers: &mut [Peer], hub: &mut Vec<Change>) -> Result<(), String> {
    for (i, peer) in peers.iter_mut().enumerate() {
        peer.upgrade()
            .await
            .map_err(|e| format!("peer {i}, upgrading: {e}"))?;
    }
    for _ in 0..40 {
        let before = hub.len();
        for (i, peer) in peers.iter_mut().enumerate() {
            peer.push(hub)
                .await
                .map_err(|e| format!("peer {i}, sending: {e}"))?;
            peer.deliver(hub, |_| true, false, false)
                .await
                .map_err(|e| format!("peer {i}, taking: {e}"))?;
        }
        let mut quiet = hub.len() == before
            && peers
                .iter()
                .all(|p| p.seen.len() == hub.len() && p.seen.iter().all(|s| *s));
        for peer in peers.iter_mut() {
            peer.replica.collect(&mut peer.conn).await.unwrap();
            let left = peer.replica.outbox(&mut peer.conn, 1).await.unwrap();
            quiet &= left.changes.is_empty();
        }
        if quiet {
            return Ok(());
        }
    }
    Err("the peers never stopped sending".into())
}

/// Replicas that hold the same changes under the same registry agree on who made each live
/// group and wrote each field: at most one node says it made a group, and at most one that it
/// wrote a field; databases that share a node, being copies, each say so. Returns how many pairs
/// of replicas were compared.
fn agree(peers: &[Peer], with: usize) -> Result<usize, String> {
    let Some((held, mine)) = &peers[with].origins else {
        return Ok(0);
    };
    let alike: Vec<usize> = (0..peers.len())
        .filter(|&i| peers[i].origins.as_ref().is_some_and(|(h, _)| h == held))
        .collect();
    if alike.len() < 2 {
        return Ok(0);
    }
    for (group, (_, fields, _)) in mine {
        let mut makers = BTreeSet::new();
        let mut writers: std::collections::BTreeMap<&String, BTreeSet<Gid>> = Default::default();
        for &i in &alike {
            let theirs = peers[i].origins.as_ref().map(|(_, a)| a).unwrap();
            let Some((made, written, _)) = theirs.get(group) else {
                return Err(format!(
                    "peers {with} and {i} hold the same changes; {i} has no {group:?}"
                ));
            };
            if *made == Made::Here {
                makers.insert(peers[i].node);
            }
            for (f, here) in written {
                if here.is_some() != fields[f].is_some() {
                    return Err(format!(
                        "peers {with} and {i} disagree on whether {group:?}.{f} was written"
                    ));
                }
                let nodes = writers.entry(f).or_default();
                if *here == Some(true) {
                    nodes.insert(peers[i].node);
                }
            }
        }
        if makers.len() > 1 {
            return Err(format!(
                "{} replicas holding the same changes made {group:?}",
                makers.len()
            ));
        }
        if let Some((f, n)) = writers.iter().find(|(_, n)| n.len() > 1) {
            return Err(format!(
                "{} replicas holding the same changes wrote {group:?}.{f}",
                n.len()
            ));
        }
    }
    Ok(alike.len() - 1)
}

/// `copied` says whether two databases shared an identity: their writes at one clock to a set of
/// fields that changes together can mix, so a book's status and finish date need not match.
async fn check(peers: &mut [Peer], copied: bool) -> Result<(), String> {
    for peer in peers.iter_mut() {
        peer.midway().await?;
    }
    if agree(peers, 0)? != peers.len() - 1 {
        return Err("after exchanging everything, replicas hold different changes".into());
    }
    let everything: Vec<Change> = peers.iter().flat_map(|p| p.taken.iter().cloned()).collect();
    for (i, peer) in peers.iter().enumerate() {
        peer.writes
            .kept(peer.replica.registry(), &everything)
            .map_err(|e| format!("peer {i}: {e}"))?;
    }
    let excused = if copied {
        usize::MAX
    } else {
        excused_mixes(peers, &everything)?
    };
    // A purge's clearing is written only to a member that never shows again.
    let merged = fongo_sync_sqlite::core::model::merge(&registry(true).model_schema(), &everything);
    for clearing in peers.iter().flat_map(|p| &p.purged) {
        if merged.entities.get(&clearing.gid).is_some_and(|e| e.live) {
            return Err(format!("a purge cleared a member that shows: {clearing:?}"));
        }
    }
    let mut views = Vec::new();
    for (i, peer) in peers.iter_mut().enumerate() {
        support::settled(&mut peer.conn, &peer.replica, &peer.taken)
            .await
            .map_err(|e| format!("peer {i}: {e}"))?;
        let mixed = peer.lines(MIXED).await;
        if mixed.len() > excused {
            return Err(format!("peer {i}: {mixed:#?}"));
        }
        let kernel = support::read(&mut peer.conn, &peer.replica).await;
        let pinned = support::pinned(&kernel);
        views.push((kernel.view, pinned));
    }
    // A field kept as one replica's own shows its own value there until it is next written:
    // it is left out of that replica's comparisons, and every other replica's still compare.
    for (i, (a, pinned_a)) in views.iter().enumerate() {
        for (j, (b, pinned_b)) in views.iter().enumerate().skip(i + 1) {
            let mut kept = pinned_a.clone();
            kept.extend(pinned_b.iter().cloned());
            let (mut a, mut b) = (a.clone(), b.clone());
            support::without(&mut a, &kept);
            support::without(&mut b, &kept);
            if a != b {
                return Err(format!("rows differ, {i} and {j}:\n{a:#?}\n{b:#?}"));
            }
        }
    }
    Ok(())
}

/// How many books the model shows with their status apart from their finish date, each by the
/// loss an upgrade that redraws their set is documented to cause: the set shows the record a
/// replica made on install just past a write of which a part was still on its way to it, so the
/// record holds the part that arrived and NULL for the rest. Any other such book is an error.
fn excused_mixes(peers: &[Peer], everything: &[Change]) -> Result<usize, String> {
    let schema = registry(true).model_schema();
    let merge = model::merge(&schema, everything);
    let mut excused = 0;
    for (gid, row) in model::view(&schema, everything).rows("books") {
        let done = row.get("status") == Some(&Value::Text("done".into()));
        if done != (row.get("finished").unwrap_or(&Value::Null) != &Value::Null) {
            let group: Vec<_> = merge
                .entities
                .iter()
                .filter(|(_, e)| e.collection == "books" && e.canonical == *gid)
                .collect();
            let shown = group
                .iter()
                .filter(|(_, e)| e.live)
                .flat_map(|(_, e)| {
                    ["status", "finished", "rating"]
                        .iter()
                        .filter_map(|f| e.registers.get(*f).map(|(_, k)| *k))
                })
                .max();
            let on_its_way = |at: Hlc, held: &[Change]| {
                everything.iter().any(|c| {
                    ["status", "finished"].contains(&c.field.as_str())
                        && group.iter().any(|(g, _)| **g == c.gid)
                        && c.clock < at
                        && c.clock.wall_ms == at.wall_ms
                        && !held.contains(c)
                })
            };
            let recorded = shown.is_some_and(|at| {
                peers.iter().any(|p| {
                    p.node == at.node
                        && p.held_at_upgrade
                            .as_ref()
                            .is_some_and(|held| on_its_way(at, held))
                })
            });
            if !recorded {
                return Err(format!("book {gid:?} shows its status apart: {row:?}"));
            }
            excused += 1;
        }
    }
    Ok(excused)
}

/// Rows each replica holds before the kernel is installed: the same shelf, setting and book on
/// several, so identities and natural keys join rows no replica made, and others on one.
fn found_at_install(n: u64) -> &'static [&'static str] {
    match n {
        0 | 1 => &[
            "INSERT INTO shelves (id, name) VALUES (1, 'shelf0')",
            "INSERT INTO settings VALUES ('key0', 'value0', 1800000000000)",
            "INSERT INTO books (id, shelf_id, title, isbn, seen) VALUES (1, 1, 'title0', 'i0', 1)",
        ],
        2 => &[
            "INSERT INTO shelves (id, name) VALUES (1, 'shelf0')",
            "INSERT INTO settings VALUES ('key0', 'value1', NULL)",
        ],
        3 => &[
            "INSERT INTO shelves (id, name) VALUES (1, 'shelf1')",
            "INSERT INTO books (id, shelf_id, title, isbn, seen) VALUES (1, 1, 'title1', NULL, 1)",
        ],
        _ => &[],
    }
}

/// Runs a script on five peers of a world made from `seed`. The same seed and script always do
/// the same thing.
fn run(seed: u64, script: &[(usize, Op)]) -> Result<(), String> {
    run_on(SCHEMA, false, seed, 0, script, None)
}

/// [`run`] on replicas that hold [`found_at_install`] before they install.
fn run_found(seed: u64, script: &[(usize, Op)]) -> Result<(), String> {
    run_on(SCHEMA, true, seed, 0, script, None)
}

/// [`run`] or [`run_found`] in a world whose clock moves on one reading in `every` (see
/// [`World::clustered`]), and with every peer collecting in steps of `step` rows (`Some(None)`
/// for whole) where given.
fn run_on(
    schema: &[&str],
    found: bool,
    seed: u64,
    every: u64,
    script: &[(usize, Op)],
    step: Option<Option<usize>>,
) -> Result<(), String> {
    run_back(schema, found, seed, every, 0, script, step)
}

/// [`run_on`] on a clock that also steps back `back` milliseconds now and then.
fn run_back(
    schema: &[&str],
    found: bool,
    seed: u64,
    every: u64,
    back: u64,
    script: &[(usize, Op)],
    step: Option<Option<usize>>,
) -> Result<(), String> {
    run_judging(schema, found, seed, every, back, script, step, false)
}

/// The dying property's run: [`run_back`] with every replica collecting a row at a time, and
/// judged by [`Peer::judge`].
fn run_dying(
    found: bool,
    seed: u64,
    every: u64,
    back: u64,
    script: &[(usize, Op)],
) -> Result<(), String> {
    run_judging(
        SCHEMA,
        found,
        seed,
        every,
        back,
        script,
        Some(Some(1)),
        true,
    )
}

#[allow(clippy::too_many_arguments)]
fn run_judging(
    schema: &[&str],
    found: bool,
    seed: u64,
    every: u64,
    back: u64,
    script: &[(usize, Op)],
    step: Option<Option<usize>>,
    judging: bool,
) -> Result<(), String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let outcome = runtime.block_on(async {
        let world = World::stepping_back(seed, every, back);
        let mut hub = Vec::new();
        let mut peers = Vec::new();
        for n in 0..5 {
            let rows = if found { found_at_install(n) } else { &[] };
            let mut peer = Peer::new(&world, n, schema, rows, seed, step).await;
            peer.judging = judging;
            peers.push(peer);
        }
        let mut backups: Vec<Option<Peer>> = (0..5).map(|_| None).collect();
        let mut databases = 5;
        let mut copied = false;
        for (step, (who, op)) in script.iter().cloned().enumerate() {
            let done = match op {
                Op::Copy(from, book) => {
                    copied |= from != who;
                    copy(
                        &world,
                        &mut peers,
                        &mut hub,
                        from,
                        who,
                        book,
                        &mut databases,
                    )
                    .await
                }
                Op::Backup => {
                    databases += 1;
                    backups[who] = Some(peers[who].copy(databases).await);
                    Ok(())
                }
                Op::Restore => match &mut backups[who] {
                    Some(backup) => {
                        copied = true;
                        world.share();
                        databases += 1;
                        peers[who] = backup.copy(databases).await;
                        Ok(())
                    }
                    None => Ok(()),
                },
                op => perform(&mut peers[who], op, &mut hub).await,
            };
            done.map_err(|e| format!("after step {step}, peer {who}: {e}"))?;
            agree(&peers, who).map_err(|e| format!("after step {step}, peer {who}: {e}"))?;
        }
        finish(&mut peers, &mut hub)
            .await
            .map_err(|e| format!("while exchanging everything: {e}"))?;
        check(&mut peers, copied).await
    });
    outcome.map_err(|e| {
        format!(
            "{e}\n\n{}",
            reproduction(found, seed, every, back, script, step, judging)
        )
    })
}

/// The registry of a version older than [`registry`]`(false)`: without the series and their
/// volumes, whose changes it keeps for a later version.
fn older_registry() -> Registry {
    let collections = registry(false)
        .collections()
        .iter()
        .filter(|c| c.name != "series" && c.name != "volumes")
        .cloned()
        .collect();
    Registry::new(collections).unwrap()
}

/// A replica's rows and what it holds back, by canonical gid in its own groups.
async fn shown(
    conn: &mut SqliteConnection,
    replica: &Replica,
) -> (
    fongo_sync_sqlite::core::model::View,
    BTreeSet<(String, Gid)>,
) {
    let kernel = support::read(conn, replica).await;
    let held = kernel
        .pending
        .iter()
        .map(|(c, g)| (c.clone(), kernel.canonical(c, *g)))
        .collect();
    (kernel.view, held)
}

/// Rows `got` shows as `want` does, but for entities `want` holds back; `got` holds back nothing
/// else but rows naming those, which wait on them where written afresh, and every such row it
/// shows is compared too.
fn same_rows(
    want: &(
        fongo_sync_sqlite::core::model::View,
        BTreeSet<(String, Gid)>,
    ),
    got: &(
        fongo_sync_sqlite::core::model::View,
        BTreeSet<(String, Gid)>,
    ),
    who: &str,
) -> Result<(), String> {
    // What `want` holds back, and every entity whose row there names one of those, which waits
    // on it where its row is written afresh.
    let mut held = want.1.clone();
    loop {
        let naming: Vec<(String, Gid)> = want
            .0
            .collections
            .iter()
            .flat_map(|(collection, rows)| {
                rows.iter().map(move |(gid, row)| (collection, gid, row))
            })
            .filter(|(collection, gid, row)| {
                !held.contains(&((*collection).clone(), **gid))
                    && row.values().any(|v| {
                        matches!(v, fongo_sync_sqlite::core::Value::Ref(to)
                            if held.iter().any(|(_, g)| g == to))
                    })
            })
            .map(|(collection, gid, _)| (collection.clone(), *gid))
            .collect();
        if naming.is_empty() {
            break;
        }
        held.extend(naming);
    }
    if !got.1.is_subset(&held) {
        return Err(format!(
            "{who} holds back {:?}, the sender {:?}",
            got.1, want.1
        ));
    }
    // Every row either shows is compared, but for what `want` holds back and what `got` holds
    // back of the rows naming it.
    let skip = |collection: &str, gid: &Gid| {
        let at = (collection.to_string(), *gid);
        want.1.contains(&at) || got.1.contains(&at)
    };
    let rows = |view: &fongo_sync_sqlite::core::model::View| {
        view.collections
            .iter()
            .flat_map(|(c, rows)| {
                rows.iter()
                    .map(move |(g, row)| ((c.clone(), *g), row.clone()))
            })
            .filter(|((c, g), _)| !skip(c, g))
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let (want_rows, got_rows) = (rows(&want.0), rows(&got.0));
    if want_rows != got_rows {
        let differ: Vec<_> = want_rows
            .keys()
            .chain(got_rows.keys())
            .filter(|k| want_rows.get(*k) != got_rows.get(*k))
            .map(|k| (k, want_rows.get(k), got_rows.get(k)))
            .collect();
        return Err(format!("{who} shows other rows: {differ:#?}"));
    }
    Ok(())
}

/// A copy of `peer`'s database collects what was written and resends everything it holds. Where
/// no database was copied, no two resent changes share a field and clock with different values,
/// and no replica taking them reports a shared node. A new replica given only them, one of an
/// older version given them and then upgraded, and one that held what `peer` took before taking
/// them, each show `peer`'s rows and hold back nothing it does not, but rows that name what it holds
/// back, which wait on them; the new one, when it holds back nothing, is settled. The last is
/// compared with `peer` once `peer` has what that replica wrote on finding entities to be one.
/// A fresh replica can move writes to survivors as it takes the resend. Check those copies,
/// give them back to the sender before comparing, and return them to the caller.
async fn resent_shows_the_same(
    peer: &mut Peer,
    schema: &[&str],
    seed: u64,
    copied: bool,
    aliased_twice: bool,
    databases: &mut u64,
) -> Result<Vec<Change>, String> {
    *databases += 1;
    let mut from = peer.copy(*databases).await;
    if from.replica.suspended(&mut from.conn).await.unwrap() {
        return Ok(Vec::new());
    }
    from.replica.collect(&mut from.conn).await.unwrap();
    let before = from.replica.outbox(&mut from.conn, u32::MAX).await.unwrap();
    let sent = from.replica.resend(&mut from.conn).await.unwrap();
    let outbox = from.replica.outbox(&mut from.conn, u32::MAX).await.unwrap();
    if outbox.changes.len() != before.changes.len() + sent {
        return Err(format!(
            "resend reported {sent} changes, the outbox grew by {}",
            outbox.changes.len() - before.changes.len()
        ));
    }
    let resent = &outbox.changes[before.changes.len()..];
    if aliased_twice {
        let mut aliases: std::collections::BTreeMap<(&str, Gid), usize> = Default::default();
        for c in resent.iter().filter(|c| c.field == "$alias") {
            *aliases.entry((&c.collection, c.gid)).or_default() += 1;
        }
        if !aliases.values().any(|&n| n > 1) {
            return Err("no entity resent with two aliases".into());
        }
    }
    if !copied {
        let mut at: std::collections::BTreeMap<
            (&str, Gid, &str, fongo_sync_sqlite::core::Hlc),
            &fongo_sync_sqlite::core::Value,
        > = Default::default();
        for c in resent {
            if let Some(other) = at.insert((&c.collection, c.gid, &c.field, c.clock), &c.value)
                && other.total_cmp(&c.value) != std::cmp::Ordering::Equal
            {
                return Err(format!(
                    "two resent changes share a clock: {c:?} and {other:?}"
                ));
            }
        }
    }
    // What is resent is every entry the kernel keeps, as `Replica::resend` says: for each field,
    // as many changes as it keeps entries, of collections the registry has or lacks.
    let mut kept: std::collections::BTreeMap<(String, Gid, String), i64> = Default::default();
    for table in ["fongo_shadow", "fongo_foreign"] {
        let rows: Vec<(String, Vec<u8>, String, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT collection, gid, field, count(*) FROM {table} GROUP BY collection, gid, field"
        )))
        .fetch_all(&mut from.conn)
        .await
        .unwrap();
        for (collection, gid, field, n) in rows {
            let gid = Gid::from_slice(&gid).unwrap();
            *kept.entry((collection, gid, field)).or_default() += n;
        }
    }
    // Aliases in a collection the registry has are kept apart, without a clock.
    let known: BTreeSet<String> = from
        .replica
        .registry()
        .collections()
        .iter()
        .map(|c| c.name.clone())
        .collect();
    let mut sent_of: std::collections::BTreeMap<(String, Gid, String), i64> = Default::default();
    for c in resent
        .iter()
        .filter(|c| c.field != "$alias" || !known.contains(&c.collection))
    {
        *sent_of
            .entry((c.collection.clone(), c.gid, c.field.clone()))
            .or_default() += 1;
    }
    // Each alias is resent at a clock later than the first fact of the entity it is written on.
    let firsts: Vec<(Vec<u8>, String, String)> =
        sqlx::query_as("SELECT gid, collection, first FROM fongo_claims")
            .fetch_all(&mut from.conn)
            .await
            .unwrap();
    let first_of: std::collections::BTreeMap<(Gid, String), fongo_sync_sqlite::core::Hlc> = firsts
        .into_iter()
        .map(|(gid, collection, first)| {
            let clock = fongo_sync_sqlite::core::Hlc::decode(&first).unwrap();
            ((Gid::from_slice(&gid).unwrap(), collection), clock)
        })
        .collect();
    for c in resent
        .iter()
        .filter(|c| c.field == "$alias" && known.contains(&c.collection))
    {
        let first = first_of.get(&(c.gid, c.collection.clone()));
        if first.is_none_or(|first| c.clock <= *first) {
            return Err(format!(
                "an alias is resent at {:?}, not later than its entity's first clock {first:?}",
                c.clock
            ));
        }
    }
    if kept != sent_of {
        let differ: Vec<_> = kept
            .iter()
            .filter(|(k, n)| sent_of.get(*k) != Some(n))
            .chain(sent_of.iter().filter(|(k, n)| kept.get(*k) != Some(n)))
            .collect();
        return Err(format!("resent other entries than are kept: {differ:?}"));
    }
    // A sender whose registry lacks the series keeps their changes for a later version; it and
    // every receiver are then compared on that later version.
    let older = !from
        .replica
        .registry()
        .collections()
        .iter()
        .any(|c| c.name == "series");
    let target = from.upgraded || older;
    // The upgrade writes changes of its own, such as values it adopts into a field the older
    // registry lacked; every receiver is given them with what was resent.
    let outbox = if older {
        from.replica = Replica::new(registry(true));
        from.replica.install(&mut from.conn).await.unwrap();
        from.replica.outbox(&mut from.conn, u32::MAX).await.unwrap()
    } else {
        outbox
    };
    // A field the sender keeps as its own on resuming shows its own value there and is not
    // resent: it is left out of every comparison of rows.
    let pinned = support::pinned(&support::read(&mut from.conn, &from.replica).await);
    let apart = |mut shown: (
        fongo_sync_sqlite::core::model::View,
        BTreeSet<(String, Gid)>,
    )| {
        support::without(&mut shown.0, &pinned);
        shown
    };
    let want = apart(shown(&mut from.conn, &from.replica).await);
    let registry_of = |upgraded| Replica::new(registry(upgraded));
    let no_shared = |applied: &fongo_sync_sqlite::Applied, who: &str| {
        if !copied && !applied.shared.is_empty() {
            return Err(format!("{who} reports shared nodes {:?}", applied.shared));
        }
        Ok(())
    };

    *databases += 1;
    let mut fresh = Peer::new_on(
        &from.world,
        *databases,
        schema,
        &[],
        seed,
        Some(None),
        registry(target),
    )
    .await;
    let applied = fresh
        .replica
        .apply(&mut fresh.conn, &outbox.changes)
        .await
        .unwrap();
    no_shared(&applied, "a new replica")?;
    let got = apart(shown(&mut fresh.conn, &fresh.replica).await);
    let moved = fresh
        .replica
        .outbox(&mut fresh.conn, u32::MAX)
        .await
        .unwrap()
        .changes;
    if moved.is_empty() {
        same_rows(&want, &got, "a new replica")?;
        same_facts(&mut from, &mut fresh, &want, &got).await?;
    } else {
        // A member arriving dead with its owner can lend a field the sender's old
        // registry never showed. Require its original value and clock in the resend.
        let schema = fresh.replica.registry().model_schema();
        let incoming = model::merge(&schema, &outbox.changes);
        for ch in &moved {
            if schema
                .collection(&ch.collection)
                .is_none_or(|c| c.stays(&ch.field))
                || !moved_on_apply(ch, &outbox.changes, &incoming)
            {
                return Err(format!("a new replica sent an unexplained change: {ch:?}"));
            }
        }
        *databases += 1;
        let mut sender = from.copy(*databases).await;
        sender
            .replica
            .apply(&mut sender.conn, &moved)
            .await
            .unwrap();
        let reconciled = apart(shown(&mut sender.conn, &sender.replica).await);
        same_rows(&reconciled, &got, "a new replica")?;
        same_facts(&mut sender, &mut fresh, &reconciled, &got).await?;
    }
    if got.1.is_empty() {
        support::settled(&mut fresh.conn, &fresh.replica, &outbox.changes)
            .await
            .map_err(|e| format!("a new replica given what was resent: {e}"))?;
    }

    *databases += 1;
    let mut old = from.world.connect(*databases).await;
    for sql in schema {
        sqlx::query(sqlx::AssertSqlSafe(sql.to_string()))
            .execute(&mut old)
            .await
            .unwrap();
    }
    let older = Replica::new(older_registry());
    older.install(&mut old).await.unwrap();
    let applied = older.apply(&mut old, &outbox.changes).await.unwrap();
    no_shared(&applied, "a replica of an older version")?;
    let upgraded = registry_of(target);
    upgraded.install(&mut old).await.unwrap();
    let applied = upgraded.apply(&mut old, &[]).await.unwrap();
    no_shared(&applied, "a replica of an older version, upgraded")?;
    // Its upgrade records again, from what it holds, each set it widens, which the sender's own
    // upgrade recorded before it held all it resent; it is compared with the sender once the
    // sender has that record.
    let recorded = upgraded.outbox(&mut old, u32::MAX).await.unwrap().changes;
    *databases += 1;
    let mut sender = from.copy(*databases).await;
    sender
        .replica
        .apply(&mut sender.conn, &recorded)
        .await
        .unwrap();
    same_rows(
        &apart(shown(&mut sender.conn, &sender.replica).await),
        &apart(shown(&mut old, &upgraded).await),
        "a replica of an older version, upgraded",
    )?;

    *databases += 1;
    let mut holding = Peer::new_on(
        &from.world,
        *databases,
        schema,
        &[],
        seed,
        Some(None),
        registry(target),
    )
    .await;
    holding
        .replica
        .apply(&mut holding.conn, &from.taken)
        .await
        .unwrap();
    let applied = holding
        .replica
        .apply(&mut holding.conn, &outbox.changes)
        .await
        .unwrap();
    no_shared(&applied, "a replica holding what was taken")?;
    // Holding only what was taken, it may have found entities to be one that the sender, with
    // its own writes among them, never saw alike. What it wrote of that is the sender's to take
    // before the two are compared.
    let found = holding
        .replica
        .outbox(&mut holding.conn, u32::MAX)
        .await
        .unwrap()
        .changes;
    let want = if found.is_empty() {
        want
    } else {
        *databases += 1;
        let mut sender = from.copy(*databases).await;
        sender
            .replica
            .apply(&mut sender.conn, &found)
            .await
            .unwrap();
        apart(shown(&mut sender.conn, &sender.replica).await)
    };
    same_rows(
        &want,
        &apart(shown(&mut holding.conn, &holding.replica).await),
        "a replica holding what was taken",
    )?;
    Ok(moved)
}

/// `got` keeps what `want` keeps: the winning entry of every field, the groups of entities found to
/// be one, and who made each entity it shows, but for entities either holds back.
async fn same_facts(
    want_peer: &mut Peer,
    got_peer: &mut Peer,
    want: &(
        fongo_sync_sqlite::core::model::View,
        BTreeSet<(String, Gid)>,
    ),
    got: &(
        fongo_sync_sqlite::core::model::View,
        BTreeSet<(String, Gid)>,
    ),
) -> Result<(), String> {
    let a = want_peer
        .replica
        .inspect(&mut want_peer.conn)
        .await
        .unwrap();
    let b = got_peer.replica.inspect(&mut got_peer.conn).await.unwrap();
    let registers = |i: &fongo_sync_sqlite::Inspection| {
        i.registers
            .iter()
            .map(|(c, g, f, v, k)| format!("{c} {g:?} {f} {v:?} {k:?}"))
            .collect::<BTreeSet<_>>()
    };
    let (ra, rb) = (registers(&a), registers(&b));
    if ra != rb {
        return Err(format!(
            "a new replica keeps other entries: only the sender's {:#?}, only its own {:#?}",
            ra.difference(&rb).collect::<Vec<_>>(),
            rb.difference(&ra).collect::<Vec<_>>()
        ));
    }
    let groups =
        |i: &fongo_sync_sqlite::Inspection| i.aliases.iter().cloned().collect::<BTreeSet<_>>();
    if groups(&a) != groups(&b) {
        return Err(format!(
            "a new replica groups other entities: {:?} against {:?}",
            groups(&a),
            groups(&b)
        ));
    }
    for (collection, rows) in &want.0.collections {
        for gid in rows.keys() {
            let at = (collection.clone(), *gid);
            if want.1.contains(&at) || got.1.contains(&at) {
                continue;
            }
            // Which replica made an entity differs on purpose; whether one did, or it was adopted,
            // does not.
            let kind = |m: Option<fongo_sync_sqlite::Made>| match m {
                Some(fongo_sync_sqlite::Made::Here | fongo_sync_sqlite::Made::Elsewhere) => {
                    "made".to_string()
                }
                other => format!("{other:?}"),
            };
            let x = want_peer
                .replica
                .made(&mut want_peer.conn, collection, *gid)
                .await
                .unwrap();
            let y = got_peer
                .replica
                .made(&mut got_peer.conn, collection, *gid)
                .await
                .unwrap();
            if kind(x) != kind(y) {
                return Err(format!(
                    "made differs for {collection} {gid:?}: the sender {x:?}, a new replica {y:?}"
                ));
            }
        }
    }
    Ok(())
}

/// Three replicas each make one shelf of one name; each pair of them is found to be one by a
/// replica of its own, and replica 1 takes all of it and renames the shelf. The entity with the
/// greatest id is written an alias to each of the two others, so replica 1 holds an entity with
/// two aliases.
fn two_aliases_first() -> Vec<(usize, Op)> {
    use Op::*;
    vec![
        (0, AddShelf(0)),
        (0, Push),
        (1, AddShelf(0)),
        (1, Push),
        (2, AddShelf(0)),
        (2, Push),
        (3, Log(0, false)),
        (3, Log(1, false)),
        (3, Push),
        (4, Log(1, false)),
        (4, Log(2, false)),
        (4, Push),
        (0, Log(2, false)),
        (0, Push),
        // A series, unknown to replica 1 where its registry is the older one, and a setting two
        // replicas make apart, so its key is kept with two clocks.
        (0, AddSeries(0, 0)),
        (0, SetSetting(0, 0)),
        (0, Push),
        (2, SetSetting(0, 1)),
        (2, Push),
        (1, Log(0, false)),
        (1, Log(2, false)),
        (1, Log(3, false)),
        (1, Log(4, false)),
        // The shelf found to be one is renamed, so its identity no longer joins its members.
        (1, RenameShelf(0, 1)),
    ]
}

/// Runs [`two_aliases_first`] and then `script` on five peers, and has replica 1 resend what it
/// holds, as [`resent_shows_the_same`] checks.
fn run_resending(seed: u64, every: u64, back: u64, script: &[(usize, Op)]) -> Result<(), String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime.block_on(async {
        let world = World::stepping_back(seed, every, back);
        let mut hub = Vec::new();
        let mut peers = Vec::new();
        // One script in two, replica 1 is of a version without the series.
        let older = seed.is_multiple_of(2);
        for n in 0..5 {
            let registry = match n == 1 && older {
                true => older_registry(),
                false => registry(false),
            };
            peers.push(Peer::new_on(&world, n, SCHEMA, &[], seed, None, registry).await);
        }
        let mut databases = 5;
        let steps = two_aliases_first().into_iter().chain(script.iter().cloned());
        for (step, (who, op)) in steps.enumerate() {
            // A replica of the older version writes nothing its registry lacks: its upgrade would
            // adopt such rows as its own, which no resend made before it could carry.
            let unknown = matches!(
                op,
                Op::AddSeries(..)
                    | Op::SetSeriesCode(..)
                    | Op::AddVolume(..)
                    | Op::SetExtra(..)
                    | Op::SetScan(..)
                    | Op::AddAttachment(..)
                    | Op::SetAttachment(..)
                    | Op::DeleteAttachment(..)
                    | Op::Upgrade
            );
            if older && who == 1 && unknown {
                continue;
            }
            perform(&mut peers[who], op, &mut hub)
                .await
                .map_err(|e| format!("after step {step}, peer {who}: {e}"))?;
        }
        resent_shows_the_same(&mut peers[1], SCHEMA, seed, false, true, &mut databases)
            .await
            .map(|_| ())
            .map_err(|e| format!("peer 1 resending what it holds: {e}\n\nseed {seed}, every {every}, back {back}, script {script:?}"))
    })
}

/// Replaces peer `to`'s database with a copy of peer `from`'s; then, with the clock held, each
/// titles its `book`th book with a title of its own and sends it.
async fn copy(
    world: &World,
    peers: &mut [Peer],
    hub: &mut Vec<Change>,
    from: usize,
    to: usize,
    book: usize,
    databases: &mut u64,
) -> Result<(), String> {
    if from == to {
        return Ok(());
    }
    world.share();
    world.hold(true);
    *databases += 1;
    peers[to] = peers[from].copy(*databases).await;
    let mut outcome = Ok(());
    for i in [from, to] {
        let peer = &mut peers[i];
        if let Some(id) = peer.pick("books", book).await {
            peer.run(&format!(
                "UPDATE books SET title = 'copy{i}' WHERE id = {id}"
            ))
            .await;
        }
        outcome = outcome.and(peer.push(hub).await);
    }
    world.hold(false);
    outcome
}

/// A failing case as a test to paste below.
fn reproduction(
    found: bool,
    seed: u64,
    every: u64,
    back: u64,
    script: &[(usize, Op)],
    step: Option<Option<usize>>,
    judging: bool,
) -> String {
    let run = match (found, every, back, step) {
        _ if judging => format!("run_dying({found}, {seed}, {every}, {back}, &script)"),
        (false, 0, 0, None) => format!("run({seed}, &script)"),
        (true, 0, 0, None) => format!("run_found({seed}, &script)"),
        (found, every, 0, step) => {
            format!("run_on(SCHEMA, {found}, {seed}, {every}, &script, {step:?})")
        }
        (found, every, back, step) => {
            format!("run_back(SCHEMA, {found}, {seed}, {every}, {back}, &script, {step:?})")
        }
    };
    let steps: Vec<String> = script
        .iter()
        .map(|(who, op)| format!("        ({who}, {op:?}),"))
        .collect();
    format!(
        "#[test]\nfn found() {{\n    use Op::*;\n    let script = vec![\n{}\n    ];\n    {run}.unwrap();\n}}",
        steps.join("\n")
    )
}

/// A modest number of cases unless `PROPTEST_CASES` asks for more; `make deep` does.
fn cases() -> u32 {
    std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(32)
}

/// Cases of the resend property: fewer than [`cases`] by default, as each resends and builds three
/// replicas more; `PROPTEST_CASES` sets both.
fn resend_cases() -> u32 {
    match std::env::var("PROPTEST_CASES") {
        Ok(_) => cases(),
        Err(_) => 8,
    }
}

/// Cases of the property collecting a row at a time: a quarter of [`cases`] by default;
/// `PROPTEST_CASES` sets both.
fn dying_cases() -> u32 {
    match std::env::var("PROPTEST_CASES") {
        Ok(_) => cases(),
        Err(_) => cases() / 4,
    }
}

/// Half as many cases for databases that share a node, unless `PROPTEST_CASES` asks for more.
fn sharing_cases() -> u32 {
    match std::env::var("PROPTEST_CASES") {
        Ok(_) => cases(),
        Err(_) => cases() / 2,
    }
}

/// One fixed run unless `PROPTEST_RNG_SEED` asks for another, so `make check` is repeatable;
/// `make deep` picks a new seed each time and prints it.
fn rng_seed() -> RngSeed {
    match std::env::var("PROPTEST_RNG_SEED") {
        Ok(_) => ProptestConfig::default().rng_seed,
        Err(_) => RngSeed::Fixed(17),
    }
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: cases(),
        rng_seed: rng_seed(),
        failure_persistence: None,
        max_shrink_time: support::shrink_time(),
        ..ProptestConfig::default()
    })]
    #[test]
    fn replicas_agree_with_the_model_at_every_step_and_show_its_view_at_the_end(
        seed in any::<u64>(),
        found in any::<bool>(),
        every in prop_oneof![Just(0u64), Just(1), Just(3), Just(8), Just(40)],
        back in prop_oneof![Just(0u64), Just(1), Just(2), Just(40)],
        script in proptest::collection::vec((0usize..5, arb_op()), 0..300)
    ) {
        let outcome = run_back(SCHEMA, found, seed, every, back, &script, None);
        if let Err(error) = outcome {
            prop_assert!(false, "{}", error);
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: dying_cases(),
        rng_seed: rng_seed(),
        failure_persistence: None,
        max_shrink_time: support::shrink_time(),
        ..ProptestConfig::default()
    })]
    /// The same, with every replica collecting a row at a time, the writes of two of them drawn
    /// from [`arb_op_dying`], so that a step that sends a write to a member a row past it leaves
    /// dead is met, and every step judged by [`Peer::judge`].
    #[test]
    fn replicas_collecting_a_row_at_a_time_agree_as_members_die(
        seed in any::<u64>(),
        found in any::<bool>(),
        every in prop_oneof![Just(0u64), Just(1), Just(3), Just(8), Just(40)],
        back in prop_oneof![Just(0u64), Just(1), Just(2), Just(40)],
        script in proptest::collection::vec((0usize..2, arb_op_dying()), 0..120)
    ) {
        let outcome = run_dying(found, seed, every, back, &script);
        if let Err(error) = outcome {
            prop_assert!(false, "{}", error);
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: sharing_cases(),
        rng_seed: rng_seed(),
        failure_persistence: None,
        max_shrink_time: support::shrink_time(),
        ..ProptestConfig::default()
    })]
    /// The same, with databases copied over others, backed up and restored, so that two
    /// databases write as one node and their changes share clocks.
    #[test]
    fn replicas_sharing_a_node_agree_with_the_model_at_every_step_and_show_its_view_at_the_end(
        seed in any::<u64>(),
        every in prop_oneof![Just(0u64), Just(1), Just(3), Just(8), Just(40)],
        back in prop_oneof![Just(0u64), Just(1), Just(2), Just(40)],
        script in proptest::collection::vec((0usize..5, arb_op_copying()), 0..300)
    ) {
        let outcome = run_back(SCHEMA, false, seed, every, back, &script, None);
        if let Err(error) = outcome {
            prop_assert!(false, "{}", error);
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: resend_cases(),
        rng_seed: rng_seed(),
        failure_persistence: None,
        max_shrink_time: support::shrink_time(),
        ..ProptestConfig::default()
    })]
    /// A replica that holds an entity with two aliases and whatever a script leaves it resends
    /// everything it holds: no two resent changes share a field and clock with different values,
    /// and replicas given them, new, of an older version, or holding what it took, report no
    /// shared node and show its rows.
    #[test]
    fn what_a_replica_resends_shows_its_rows_elsewhere(
        seed in any::<u64>(),
        every in prop_oneof![Just(0u64), Just(1), Just(3), Just(8), Just(40)],
        back in prop_oneof![Just(0u64), Just(1), Just(2), Just(40)],
        script in proptest::collection::vec((0usize..5, arb_op()), 0..300)
    ) {
        if let Err(error) = run_resending(seed, every, back, &script) {
            prop_assert!(false, "{}", error);
        }
    }
}

/// A book at [2] is collected with its cover, and an apply removes it. Before the next send the
/// application adds a book that takes [2] again, and the upgrade's install collects it and merges
/// it into another book's row. The cover is carried by the first book's entity, the second book's
/// title and shelf by the entity the install made: neither carries all three.
#[test]
fn a_book_given_a_removed_books_key_and_merged_away_by_the_install_owes_only_its_own_writes() {
    use Op::*;
    let script = vec![
        (3, Push),
        (2, AddSeries(0, 1)),
        (2, AddBook(3, 1, 3)),
        (2, Sync),
        (1, Deliver(1111642578832597222, false, true)),
        (4, AddShelf(2)),
        (0, AddTag(2, 1)),
        (2, DeleteShelf(1)),
        (2, AddTag(2, 1)),
        (3, SetSetting(1, 1)),
        (0, Sync),
        (1, WrittenAsItDies(0, 0, 0, true, false)),
        (0, Declare(2, 2, 4)),
        (1, AddBook(0, 0, 3)),
        (3, Push),
        (2, Sync),
        (1, SetCover(3, 1)),
        (4, Sync),
        (0, Push),
        (1, Deliver(4136010409375044651, true, true)),
        (1, Log(1, true)),
        (1, AddBook(3, 2, 3)),
    ];
    run_back(SCHEMA, true, 11315329130622221183, 0, 0, &script, None).unwrap();
}

/// Notes declared one record are merged into one row, and the application soon writes notes at
/// the keys they left. What a merged note owes is its own entity's, and its book reference may
/// name any entity the book's id has stood for, as for any reference, since books here die and
/// their ids are taken again.
#[test]
fn a_note_merged_away_before_its_key_is_taken_again_is_carried_by_its_own_entity() {
    use Op::*;
    let script = vec![
        (1, Sync),
        (1, AddNote(1, 0)),
        (1, Sync),
        (1, WrittenAsItDies(3, 2, 2, false, true)),
        (1, WrittenAsItDies(5, 0, 1, false, true)),
        (1, WrittenAsItDies(5, 0, 1, true, true)),
        (1, WrittenAsItDies(5, 2, 1, true, true)),
        (0, AddBook(3, 1, 0)),
        (1, AddBook(4, 0, 1)),
        (0, Push),
        (0, AddNote(1, 0)),
        (1, WrittenAsItDies(1, 0, 1, false, true)),
        (1, AddBook(0, 0, 3)),
        (1, Push),
        (0, AddNote(1, 0)),
        (1, Deliver(14290980368205080483, true, true)),
        (0, AddNote(2, 0)),
        (0, AddBook(4, 1, 3)),
        (0, Push),
        (0, WrittenAsItDies(3, 2, 1, false, true)),
        (1, AddTag(0, 1)),
        (1, Sync),
        (0, WrittenAsItDies(4, 1, 2, true, true)),
        (1, DeleteBook(0)),
        (0, Sync),
        (0, SetTitle(5, 2)),
        (0, WrittenAsItDies(3, 0, 2, false, true)),
        (0, Push),
        (0, SetTitle(1, 1)),
        (0, Push),
        (1, Push),
        (1, Deliver(4584907472354677974, true, true)),
        (1, AddBook(0, 2, 3)),
        (1, DeleteShelf(1)),
        (0, Push),
        (1, AddShelf(2)),
        (1, AddNote(0, 0)),
        (1, WrittenAsItDies(4, 1, 1, true, true)),
        (0, Push),
        (0, Sync),
        (1, AddBook(4, 0, 0)),
        (1, SetIsbn(3, 2)),
        (1, WrittenAsItDies(4, 2, 0, true, true)),
        (0, Upgrade),
        (0, WrittenAsItDies(5, 0, 1, false, true)),
        (1, Sync),
        (1, SetTitle(4, 1)),
        (0, AddNote(3, 1)),
        (1, Sync),
        (1, WrittenAsItDies(4, 0, 2, true, true)),
        (0, SetTitle(5, 2)),
        (1, AddShelf(1)),
        (1, WrittenAsItDies(2, 1, 1, true, true)),
        (1, AddShelf(0)),
        (1, AddTag(3, 1)),
        (0, WrittenAsItDies(2, 0, 1, true, true)),
        (0, Upgrade),
        (0, WrittenAsItDies(4, 2, 1, false, true)),
        (1, Sync),
        (0, Push),
        (1, AddBook(2, 1, 1)),
        (1, Deliver(8229804237805173805, true, true)),
        (1, WrittenAsItDies(3, 2, 0, false, true)),
        (0, WrittenAsItDies(3, 1, 0, false, true)),
        (1, AddBook(4, 0, 3)),
        (1, AddBook(2, 2, 0)),
        (1, Push),
        (1, SetTitle(2, 2)),
        (0, AddNote(0, 1)),
        (0, Deliver(11470241314745583040, false, true)),
        (1, AddShelf(0)),
        (0, WrittenAsItDies(2, 2, 2, false, true)),
        (0, Upgrade),
        (0, DeleteBook(4)),
        (0, AddTag(5, 1)),
        (1, SetTitle(5, 2)),
        (1, AddBook(4, 0, 3)),
        (0, AddShelf(2)),
        (0, AddBook(0, 2, 1)),
        (0, AddBook(4, 0, 1)),
        (0, Push),
        (1, WrittenAsItDies(2, 2, 2, true, true)),
        (0, AddNote(2, 1)),
        (0, AddBook(3, 2, 3)),
        (1, AddNote(2, 0)),
        (0, WrittenAsItDies(2, 2, 1, false, true)),
        (0, Sync),
    ];
    run_dying(true, 7240268054682464199, 1, 2, &script).unwrap();
}

/// The application's book at [6] is collected to its own entity. An apply then writes another
/// replica's book at [6], which dies, and before the next send the application adds a book that
/// takes [6]. What the first book owes is carried by its own entity, not by the one last seen at
/// the key.
#[test]
fn a_book_whose_key_an_apply_gave_to_another_owes_its_writes_to_its_own_entity() {
    use Op::*;
    let script = vec![
        (1, Push),
        (0, Deliver(11133722377689432101, false, true)),
        (1, AddNote(0, 0)),
        (0, Sync),
        (1, Sync),
        (0, Push),
        (1, Deliver(7739619695243477092, false, true)),
        (0, SetTitle(2, 2)),
        (1, AddNote(4, 2)),
        (0, Upgrade),
        (1, WrittenAsItDies(5, 1, 2, true, true)),
        (1, AddShelf(0)),
        (0, WrittenAsItDies(2, 0, 0, false, true)),
        (1, DeleteShelf(5)),
        (1, AddShelf(1)),
        (1, WrittenAsItDies(4, 1, 1, false, true)),
        (0, Push),
        (1, AddShelf(0)),
        (1, Deliver(16322746852323317693, false, false)),
        (0, Deliver(12741339103668861704, true, true)),
        (1, WrittenAsItDies(4, 1, 0, true, true)),
        (1, Deliver(7358540634516693901, true, true)),
        (1, WrittenAsItDies(3, 1, 2, true, true)),
        (1, SetIsbn(4, 3)),
        (0, AddBook(0, 1, 3)),
        (1, Sync),
        (1, AddBook(0, 0, 2)),
        (0, Push),
        (0, WrittenAsItDies(2, 1, 0, false, true)),
        (1, Push),
        (1, DeleteShelf(0)),
        (0, AddTag(0, 0)),
        (1, WrittenAsItDies(3, 0, 0, true, true)),
        (1, AddNote(0, 2)),
        (0, AddNote(2, 0)),
        (0, AddShelf(0)),
        (1, DeleteBook(2)),
        (0, WrittenAsItDies(5, 1, 2, false, true)),
        (1, Push),
        (1, Deliver(9992012194423025540, false, false)),
        (0, Sync),
        (0, AddBook(3, 2, 2)),
        (1, WrittenAsItDies(2, 0, 2, false, true)),
        (1, Sync),
        (0, Push),
        (1, WrittenAsItDies(1, 0, 1, true, true)),
        (0, Push),
        (0, WrittenAsItDies(3, 0, 0, true, true)),
        (0, WrittenAsItDies(3, 0, 2, false, true)),
        (1, WrittenAsItDies(4, 0, 1, true, true)),
        (1, Deliver(6676992209864899457, true, true)),
        (1, SetTitle(3, 0)),
        (1, WrittenAsItDies(4, 2, 2, true, true)),
        (0, Deliver(18111908056328565759, true, false)),
        (1, WrittenAsItDies(5, 0, 0, false, true)),
        (0, Upgrade),
        (0, AddBook(1, 0, 0)),
        (0, WrittenAsItDies(2, 1, 1, false, true)),
        (1, SetIsbn(3, 1)),
        (0, WrittenAsItDies(2, 0, 2, false, true)),
        (1, AddBook(1, 1, 3)),
        (1, Sync),
        (0, AddShelf(0)),
        (0, DeleteBook(3)),
        (0, Deliver(7356328854154112535, false, true)),
        (0, SetIsbn(4, 3)),
        (0, AddBook(3, 0, 3)),
        (1, AddBook(2, 1, 2)),
        (1, Sync),
        (1, AddBook(4, 2, 1)),
        (1, AddNote(2, 2)),
        (0, Push),
        (1, AddBook(0, 0, 1)),
        (0, WrittenAsItDies(3, 0, 0, true, true)),
        (0, Push),
        (0, Push),
        (1, AddNote(4, 2)),
        (1, AddBook(3, 1, 0)),
        (0, WrittenAsItDies(3, 0, 2, true, true)),
        (1, AddShelf(1)),
        (1, AddBook(5, 2, 0)),
        (1, AddBook(0, 1, 2)),
        (1, SetIsbn(2, 1)),
        (0, Sync),
        (1, SetIsbn(5, 0)),
        (0, Deliver(15394865267578511896, true, false)),
        (0, SetIsbn(1, 2)),
        (0, WrittenAsItDies(1, 1, 0, true, true)),
        (0, WrittenAsItDies(3, 0, 0, false, true)),
        (0, AddShelf(0)),
        (1, WrittenAsItDies(4, 0, 0, true, true)),
        (0, WrittenAsItDies(0, 2, 1, false, true)),
        (0, Push),
        (1, AddBook(5, 1, 1)),
        (0, WrittenAsItDies(3, 0, 2, false, true)),
    ];
    run_dying(false, 13826231655705406280, 40, 40, &script).unwrap();
}

/// Two books on one shelf both take a status, and an unrelated edit to one of them on a replica
/// that holds only half of a status write must not send the half it holds.
#[test]
fn a_half_delivered_set_is_not_sent_by_an_unrelated_edit() {
    use Op::*;
    let script = vec![
        (0, AddAuthor(2)),
        (0, Push),
        (0, AddShelf(0)),
        (2, AddShelf(2)),
        (2, AddBook(1, 1, 1)),
        (2, Sync),
        (2, SetStatus(0, 2)),
        (0, AddAuthor(1)),
        (3, AddShelf(2)),
        (3, Deliver(9312422101023782502, true, true)),
        (2, SetAuthor(0, 4)),
        (0, AddBook(2, 1, 1)),
        (3, Sync),
        (2, Sync),
        (0, Sync),
        (1, Deliver(7153892181697962845, false, false)),
        (1, SetTitle(1, 2)),
    ];
    for seed in 0..10 {
        run(seed, &script).unwrap();
    }
}

/// Found by a long run. A tag the application deletes belongs to a book whose group has a deleted
/// member and one whose tombstone has not arrived. Its owner's fate is undecided here, so the
/// kernel sends no tombstone for the tag, which comes back once the book's tombstone arrives.
#[test]
fn a_deleted_tag_whose_books_fate_is_undecided_stays_deleted() {
    use Op::*;
    let script = vec![
        (0, AddShelf(0)),
        (0, AddBook(0, 0, 1)),
        (4, AddShelf(0)),
        (0, AddBook(0, 0, 2)),
        (0, DeleteBook(0)),
        (0, AddShelf(0)),
        (0, AddBook(0, 0, 2)),
        (0, SetExtra(0, 0)),
        (0, AddShelf(1)),
        (0, Upgrade),
        (0, Sync),
        (0, SetTitle(0, 0)),
        (4, AddBook(0, 0, 2)),
        (2, AddShelf(0)),
        (0, MoveBookDeleteShelf(0, 0)),
        (0, AddShelf(0)),
        (0, MoveBookDeleteShelf(0, 0)),
        (0, MoveBookDeleteShelf(0, 0)),
        (1, Log(0, false)),
        (0, MoveBookDeleteShelf(0, 0)),
        (4, Deliver(17723131892693417154, false, false)),
        (0, AddShelf(0)),
        (0, MoveBookDeleteShelf(0, 0)),
        (1, DeleteBook(0)),
        (0, MoveBookDeleteShelf(0, 0)),
        (4, SetSetting(0, 0)),
        (0, AddTag(0, 0)),
        (4, Sync),
        (0, AddBook(0, 0, 0)),
        (0, AddShelf(0)),
        (1, Sync),
        (0, Deliver(16183820145487851227, false, false)),
        (0, DeleteTag(0)),
    ];
    run(488962404733629702, &script).unwrap();
}

/// Found by a long run with shelf names that refuse NULL. One replica renames a shelf to the name
/// of another shelf a book moved to, while elsewhere the first shelf is deleted. To write the
/// result the first shelf's row must go before the other is inserted (one name), the book must
/// leave it before it goes (a NOT NULL reference), and the other shelf must exist before the book
/// can move. That is a NOT NULL cycle, not a swap, and the same accepted limit as the swaps:
/// `plan::order` parks only by writing NULL, which no column of the cycle accepts, so the rows
/// wait for the application.
#[test]
#[ignore = "accepted limit: plan::order parks only by writing NULL; this NOT NULL cycle waits"]
fn a_shelf_renamed_onto_one_its_book_moved_to() {
    use Op::*;
    let schema: Vec<String> = SCHEMA
        .iter()
        .map(|sql| sql.replace("name TEXT UNIQUE", "name TEXT NOT NULL UNIQUE"))
        .collect();
    let schema: Vec<&str> = schema.iter().map(String::as_str).collect();
    let script = vec![
        (3, AddShelf(0)),
        (4, AddShelf(2)),
        (3, Sync),
        (1, Deliver(1279435572691482015, false, false)),
        (1, AddBook(0, 0, 0)),
        (1, Sync),
        (4, Deliver(9884803012250758789, false, false)),
        (4, MoveBookDeleteShelf(0, 0)),
        (1, RenameShelf(0, 2)),
    ];
    run_on(&schema, false, 0, 0, &script, None).unwrap();
}

/// A title written while suspended is sent on resuming, so writing it back afterwards is an edit
/// of its own.
#[test]
fn a_title_written_while_suspended_and_then_written_back_is_sent() {
    use Op::*;
    let script = vec![
        (2, AddShelf(0)),
        (2, AddBook(0, 0, 0)),
        (2, Sync),
        (1, Sync),
        (1, Suspended(0, 0)),
        (1, SetTitle(0, 0)),
    ];
    run(0, &script).unwrap();
}

/// A tag made on a book the same apply merges into another moves to the kept book's row: the
/// apply reports the row removed at its old key, so the tag is known as the application's write.
#[test]
fn a_natural_row_the_kernel_moves_to_another_key_is_reported_removed_at_the_old_one() {
    use Op::*;
    let script = vec![
        (3, AddShelf(1)),
        (3, AddBook(0, 1, 1)),
        (3, Sync),
        (3, SetIsbn(0, 0)),
        (4, AddAuthor(0)),
        (4, Sync),
        (4, AddBook(0, 0, 0)),
        (4, AddTag(1, 0)),
        (3, Sync),
        (4, Deliver(9274842016017877865, false, false)),
    ];
    run(267643275035851679, &script).unwrap();
}

/// A book whose new shelf has no row yet waits on its old shelf's row, which the plan removes: the
/// removal waits too, rather than taking the book and its tags with it by ON DELETE CASCADE.
#[test]
fn a_row_a_held_row_still_names_is_not_removed() {
    use Op::*;
    let script = vec![
        (1, AddShelf(0)),
        (4, AddShelf(0)),
        (1, Sync),
        (4, AddBook(0, 0, 3)),
        (3, Deliver(9599366878112, false, false)),
        (4, AddBook(0, 0, 1)),
        (4, AddBook(0, 0, 2)),
        (2, SetSetting(0, 0)),
        (1, AddBook(0, 0, 0)),
        (1, AddTag(0, 0)),
        (1, Sync),
        (1, DeleteShelf(0)),
        (4, Push),
        (2, Sync),
        (1, Deliver(8650076728648463482, false, false)),
        (3, AddBook(0, 0, 1)),
        (3, AddShelf(0)),
        (1, AddNote(0, 0)),
        (1, AddBook(0, 0, 0)),
        (4, DeleteShelf(0)),
        (1, AddMark(0, 0)),
        (1, AddNote(0, 0)),
        (3, Sync),
        (1, Sync),
        (4, Sync),
        (2, Deliver(3211387209849894402, false, false)),
    ];
    run(13014502829616582930, &script).unwrap();
}

/// A value an earlier collect recorded is carried by the next send, though the application has
/// since written the row again and that write waits: the value is not owed a second time.
#[test]
fn a_value_sent_while_its_row_waits_on_a_later_write_counts_as_sent() {
    use Op::*;
    let script = vec![
        (1, SetSetting(0, 0)),
        (1, AddAuthor(0)),
        (1, Sync),
        (4, AddShelf(0)),
        (2, AddShelf(1)),
        (4, AddBook(0, 0, 2)),
        (2, AddBook(0, 0, 3)),
        (2, Sync),
        (3, Deliver(1821843754366452306, false, false)),
        (3, SetIsbn(0, 2)),
        (2, DeleteShelf(0)),
        (4, Sync),
        (3, Deliver(12548034056379798152, false, false)),
        (2, Sync),
        (3, Log(1, false)),
        (3, SetTitle(0, 0)),
    ];
    run(9069292581118449834, &script).unwrap();
}

/// As `a_value_sent_while_its_row_waits_on_a_later_write_counts_as_sent`, for a reference: the
/// cell holds a local id and the change the entity that row stands for.
#[test]
fn a_reference_sent_while_its_row_waits_on_a_later_write_counts_as_sent() {
    use Op::*;
    let script = vec![
        (1, SetSetting(0, 0)),
        (3, AddShelf(0)),
        (1, AddAuthor(0)),
        (1, Sync),
        (0, AddShelf(0)),
        (4, AddShelf(0)),
        (2, AddShelf(1)),
        (4, AddBook(0, 0, 2)),
        (2, AddBook(0, 0, 3)),
        (2, Sync),
        (3, AddAuthor(0)),
        (0, AddShelf(0)),
        (0, Deliver(0, false, false)),
        (3, Deliver(1821843754366452306, false, false)),
        (0, AddShelf(0)),
        (3, SetIsbn(0, 2)),
        (0, AddShelf(0)),
        (0, AddShelf(0)),
        (0, AddShelf(0)),
        (4, Deliver(482915997399765560, false, false)),
        (3, SetAuthor(0, 0)),
        (2, DeleteShelf(0)),
        (4, Sync),
        (3, Deliver(12548007102727212835, false, false)),
        (2, Sync),
        (3, Log(1, false)),
        (3, SetTitle(0, 0)),
    ];
    run(9069292581118449834, &script).unwrap();
}

/// Collect loses holders of the winning ISBN with their shelf. Another live member
/// still holds that exact write until the incoming batch deletes it directly.
#[test]
fn a_surviving_isbn_holder_is_deleted_by_the_incoming_batch() {
    use Op::*;
    let script = vec![
        (0, Sync),
        (1, WrittenAsItDies(4, 0, 1, true, true)),
        (0, WrittenAsItDies(0, 2, 0, true, true)),
        (1, WrittenAsItDies(4, 1, 1, false, true)),
        (0, AddBook(0, 1, 3)),
        (1, WrittenAsItDies(4, 1, 1, true, true)),
        (0, AddBook(1, 0, 1)),
        (0, AddBook(4, 0, 3)),
        (0, WrittenAsItDies(2, 1, 0, true, true)),
        (1, Sync),
        (0, WrittenAsItDies(5, 2, 0, true, true)),
        (0, Push),
        (1, WrittenAsItDies(0, 0, 1, false, true)),
        (1, AddBook(1, 2, 3)),
        (1, Sync),
        (0, AddNote(4, 2)),
        (0, Sync),
        (1, AddShelf(0)),
        (1, WrittenAsItDies(1, 0, 0, true, true)),
        (1, WrittenAsItDies(1, 2, 0, true, true)),
        (1, DeleteBook(5)),
        (1, AddBook(4, 1, 2)),
        (1, WrittenAsItDies(4, 0, 0, false, true)),
        (0, WrittenAsItDies(3, 0, 1, true, true)),
        (1, AddTag(3, 1)),
        (0, Push),
        (1, Sync),
        (0, WrittenAsItDies(2, 1, 0, false, true)),
        (1, Deliver(5169893435321542547, false, true)),
        (0, Deliver(14988220302001848473, true, false)),
    ];
    run_dying(true, 3801354108219273113, 40, 0, &script).unwrap();
}

/// Only B holds the ISBN when its shelf goes away. A must receive the original
/// write during collect, even though the incoming batch deletes B directly.
#[tokio::test]
async fn the_last_isbn_holder_lends_before_its_direct_deletion() {
    let world = World::stepping_back(1, 0, 0);
    let mut peer = Peer::new(&world, 0, SCHEMA, &[], 1, Some(Some(1))).await;
    peer.judging = true;
    let [a, b, x, y] = [1, 2, 3, 4].map(|n| Gid([n; 16]));
    let change = |collection: &str, gid, field: &str, value, wall_ms| Change {
        collection: collection.into(),
        gid,
        field: field.into(),
        value,
        clock: Hlc {
            wall_ms,
            counter: 0,
            node: Gid([9; 16]),
        },
    };
    let isbn = change("books", b, "isbn", Value::Text("i0".into()), 4);
    peer.apply(&[
        change("shelves", x, DELETED, Value::Int(0), 1),
        change("shelves", y, DELETED, Value::Int(0), 2),
        change("shelves", y, "name", Value::Text("lost".into()), 2),
        change("books", a, DELETED, Value::Int(0), 5),
        change("books", a, "shelf_id", Value::Ref(x), 5),
        change("books", b, DELETED, Value::Int(0), 4),
        change("books", b, "shelf_id", Value::Ref(y), 4),
        isbn.clone(),
        change("books", b, ALIAS, Value::Ref(a), 6),
    ])
    .await
    .unwrap();

    let schema = peer.replica.registry().model_schema();
    let mut missing = peer.holding().await;
    missing.push(change("shelves", y, DELETED, Value::Int(1), 6));
    let before = peer.judged_at.clone();
    let error = peer
        .judge_snapshot(&schema, model::merge(&schema, &missing))
        .unwrap_err();
    assert!(
        error.contains(".isbn") && error.contains("died with its member"),
        "{error}"
    );
    peer.judged_at = before;

    let deleted = sqlx::query("DELETE FROM shelves WHERE name = 'lost'")
        .execute(&mut peer.conn)
        .await
        .unwrap();
    assert_eq!(deleted.rows_affected(), 1);
    peer.apply(&[change("books", b, DELETED, Value::Int(1), 7)])
        .await
        .unwrap();
    let out = peer.replica.outbox(&mut peer.conn, u32::MAX).await.unwrap();
    assert!(out.changes.contains(&Change { gid: a, ..isbn }));
}

/// A and B are one book. A's shelf is gone. One apply revives that shelf, deletes B's
/// shelf and joins C, whose shelf is also gone. C's title moves to A at its original
/// clock. A is the only live destination after the apply and was dead before it.
#[tokio::test]
async fn an_apply_moves_an_incoming_title_to_the_member_it_revives() {
    let world = World::stepping_back(1, 0, 0);
    let mut peer = Peer::new(&world, 0, SCHEMA, &[], 1, Some(Some(1))).await;
    peer.judging = true;
    let [a, b, c, x, y, z] = [1, 2, 3, 4, 5, 6].map(|n| Gid([n; 16]));
    let change = |collection: &str, gid, field: &str, value, wall_ms| Change {
        collection: collection.into(),
        gid,
        field: field.into(),
        value,
        clock: Hlc {
            wall_ms,
            counter: 0,
            node: Gid([9; 16]),
        },
    };
    peer.apply(&[
        change("shelves", x, DELETED, Value::Int(1), 1),
        change("shelves", y, DELETED, Value::Int(0), 2),
        change("books", a, DELETED, Value::Int(0), 3),
        change("books", a, "shelf_id", Value::Ref(x), 3),
        change("books", b, DELETED, Value::Int(0), 4),
        change("books", b, "shelf_id", Value::Ref(y), 4),
        change("books", b, ALIAS, Value::Ref(a), 5),
    ])
    .await
    .unwrap();
    let title = change("books", c, "title", Value::Text("new".into()), 10);
    peer.apply(&[
        change("shelves", x, DELETED, Value::Int(0), 6),
        change("shelves", y, DELETED, Value::Int(1), 7),
        change("shelves", z, DELETED, Value::Int(1), 8),
        change("books", c, DELETED, Value::Int(0), 9),
        change("books", c, "shelf_id", Value::Ref(z), 9),
        title.clone(),
        change("books", c, ALIAS, Value::Ref(a), 11),
    ])
    .await
    .unwrap();
    let out = peer.replica.outbox(&mut peer.conn, u32::MAX).await.unwrap();
    let mut copy = Change { gid: a, ..title };
    assert_eq!(out.changes, [copy.clone()]);
    let now = model::merge(
        &peer.replica.registry().model_schema(),
        &peer.holding().await,
    );
    assert!(moved_on_apply(&copy, &peer.taken, &now));
    copy.clock.counter += 1;
    assert!(!moved_on_apply(&copy, &peer.taken, &now));
    copy.clock.counter -= 1;
    copy.value = Value::Text("edited".into());
    assert!(!moved_on_apply(&copy, &peer.taken, &now));
}

/// Found at 4,000 cases with seed 20261119. The application changes a book's author while the
/// book's row names a shelf row a merge gave up, so collect leaves the row waiting; the next apply
/// rewrites the row onto the kept shelf and its author with it, and the write is lost. Refusing
/// that rewrite instead deadlocks: the row waits on the shelf, whose removal waits on the row.
/// Collect would have to record a row that names a given-up row as the entity it stood for.
#[test]
fn an_uncollected_write_to_a_row_naming_a_given_up_row_is_kept() {
    use Op::*;
    let script = vec![
        (1, SetSetting(0, 0)),
        (3, AddShelf(0)),
        (1, AddAuthor(0)),
        (1, Sync),
        (0, AddShelf(0)),
        (4, AddShelf(0)),
        (2, AddShelf(1)),
        (4, AddBook(0, 0, 2)),
        (2, AddBook(0, 0, 3)),
        (2, Sync),
        (3, AddAuthor(0)),
        (0, AddShelf(0)),
        (0, Deliver(0, false, false)),
        (3, Deliver(1821843754366452306, false, false)),
        (0, AddShelf(0)),
        (3, SetIsbn(0, 2)),
        (0, AddShelf(0)),
        (0, AddShelf(0)),
        (0, AddShelf(0)),
        (4, Deliver(482915997399765560, false, false)),
        (4, SetAuthor(5, 0)),
        (2, DeleteShelf(0)),
        (4, Sync),
        (3, Deliver(12548034056711065972, false, false)),
        (2, Sync),
        (3, Log(1, false)),
        (3, SetAuthor(0, 0)),
    ];
    run(9069292581118449834, &script).unwrap();
}

/// Found at 4,000 cases with seed 20261121: a settled replica keeps a given-up shelf row and an
/// uncollected book. Not investigated; likely the same as the case above.
#[test]
fn a_book_naming_a_given_up_shelf_settles_to_the_model() {
    use Op::*;
    let script = vec![
        (4, SetSetting(0, 0)),
        (0, AddShelf(1)),
        (3, AddAuthor(0)),
        (3, AddShelf(0)),
        (4, AddShelf(0)),
        (0, SetSetting(0, 0)),
        (4, Sync),
        (0, Sync),
        (3, Log(0, false)),
        (4, Sync),
        (0, AddCover(0)),
        (0, AddShelf(0)),
        (4, AddBook(1, 0, 3)),
        (3, AddBook(0, 1, 0)),
        (4, AddNote(0, 0)),
        (3, Sync),
        (3, SetIsbn(0, 3)),
        (3, DeleteShelf(1)),
        (3, SetAuthor(0, 0)),
        (3, AddBook(0, 0, 1)),
        (0, AddShelf(0)),
        (3, SetSetting(0, 1)),
        (0, AddShelf(0)),
        (3, AddNote(0, 0)),
        (0, AddShelf(0)),
        (0, AddShelf(0)),
        (4, AddBook(2, 0, 0)),
        (3, SetTitle(2, 0)),
        (2, Sync),
        (4, SetIsbn(5, 1)),
        (4, DeleteSetting(0)),
        (3, AddNote(2, 0)),
        (2, SetSetting(1, 0)),
        (3, Suspended(0, 0)),
        (3, SetTitle(0, 0)),
        (0, AddShelf(0)),
        (0, AddShelf(0)),
        (0, AddShelf(0)),
        (0, AddShelf(0)),
        (2, DeleteBook(0)),
        (3, SetAuthor(1, 0)),
        (0, AddShelf(0)),
        (0, AddShelf(0)),
        (0, AddShelf(0)),
        (3, Sync),
        (0, AddShelf(0)),
        (0, AddShelf(0)),
        (0, AddShelf(0)),
        (2, Sync),
        (4, Sync),
        (3, Deliver(10212369816065641680, false, false)),
        (0, AddShelf(0)),
        (2, Log(0, false)),
        (2, DeleteShelf(0)),
        (2, Sync),
        (3, Deliver(3224780953315842759, false, false)),
        (3, AddBook(0, 0, 2)),
    ];
    run(27569572497282000, &script).unwrap();
}

/// Found at 4,000 cases with seed 20261119: a book row a merge gave up, kept because a note
/// still names it, holds a value for a field an upgrade then adopts. The row stands for the
/// entity it stood for, so the adoption records the value for that entity.
#[test]
fn a_field_adopted_from_a_given_up_row_is_sent() {
    use Op::*;
    let script = vec![
        (1, AddShelf(0)),
        (1, AddBook(0, 0, 3)),
        (1, Sync),
        (1, AddTag(0, 1)),
        (4, AddShelf(1)),
        (0, Deliver(1488990945943347925, false, false)),
        (1, AddNote(0, 0)),
        (4, Sync),
        (0, AddShelf(2)),
        (0, SetStatus(0, 2)),
        (4, AddTag(0, 0)),
        (4, SetStatus(0, 2)),
        (1, SetNote(0, 2)),
        (4, Sync),
        (1, Sync),
        (0, AddAuthor(0)),
        (0, Deliver(629250560763980496, false, false)),
        (1, AddNote(0, 0)),
        (0, AddBook(0, 0, 1)),
        (1, SetNote(0, 1)),
        (0, AddBook(1, 0, 0)),
        (0, MoveNoteDeleteShelf(0, 2)),
        (1, SetExtra(0, 0)),
        (0, Sync),
        (1, Deliver(15365404531894706616, false, false)),
    ];
    run(0, &script).unwrap();
}

/// Found by a long run. A book takes an isbn that a member of another book's group once held.
/// The collect that mints the new book's entity merges it into that group and removes its row,
/// so the entity's creation, which the application wrote, is sent while the group's row names it.
#[test]
fn a_new_book_whose_collect_merges_it_into_another_row() {
    use Op::*;
    let script = vec![
        (0, AddShelf(0)),
        (3, AddShelf(1)),
        (3, Suspended(0, 0)),
        (3, AddBook(0, 0, 2)),
        (3, Sync),
        (0, AddBook(0, 0, 0)),
        (0, Deliver(10397343180266276659, false, false)),
        (0, SetIsbn(0, 1)),
        (0, Sync),
        (0, DeleteShelf(5)),
        (0, AddBook(0, 0, 0)),
        (0, Sync),
    ];
    run(2777986060137981915, &script).unwrap();
}

/// Found by a long run. Peer 1 deletes its book and makes another at the same local id on a shelf
/// row a merge gave up; the collect sends the new book's entity and the step removes its row, so
/// only the key it was made at, which the deleted book's entity also held, names the write.
#[test]
fn a_new_book_at_a_reused_id_whose_row_goes_in_the_same_step() {
    use Op::*;
    let script = vec![
        (0, AddAuthor(0)),
        (3, AddShelf(0)),
        (1, AddAuthor(0)),
        (3, Sync),
        (2, AddShelf(1)),
        (0, DeleteSetting(0)),
        (0, AddShelf(0)),
        (0, AddBook(0, 0, 2)),
        (2, Sync),
        (2, AddShelf(0)),
        (0, AddBook(0, 0, 2)),
        (0, MoveBookDeleteShelf(0, 0)),
        (0, AddNote(0, 0)),
        (1, Upgrade),
        (1, DeleteAuthor(0)),
        (4, AddAuthor(0)),
        (0, SetTitle(0, 0)),
        (4, Sync),
        (1, Deliver(2, false, false)),
        (4, AddBook(0, 0, 0)),
        (3, AddAuthor(0)),
        (1, AddBook(0, 0, 0)),
        (1, Sync),
        (0, AddAuthor(0)),
        (3, DeleteShelf(0)),
        (0, AddNote(0, 0)),
        (4, SetIsbn(0, 1)),
        (3, Sync),
        (2, AddShelf(0)),
        (0, Sync),
        (0, AddNote(0, 0)),
        (0, AddMark(0, 0)),
        (1, MoveBookDeleteShelf(0, 0)),
        (0, AddShelf(0)),
        (1, MoveBookDeleteShelf(0, 0)),
        (1, AddShelf(0)),
        (0, SetTitle(0, 0)),
        (0, SetTitle(0, 1)),
        (4, Log(3, false)),
        (1, MoveBookDeleteShelf(0, 0)),
        (1, AddShelf(0)),
        (0, SetIsbn(0, 2)),
        (4, Deliver(2034325994777331782, false, false)),
        (1, MoveBookDeleteShelf(0, 0)),
        (1, MoveBookDeleteShelf(0, 0)),
        (0, AddAuthor(0)),
        (1, MoveBookDeleteShelf(0, 0)),
        (0, SetStatus(0, 1)),
        (1, MoveBookDeleteShelf(0, 0)),
        (1, AddBook(0, 0, 0)),
        (0, AddMark(0, 0)),
        (2, AddShelf(0)),
        (0, AddNote(0, 0)),
        (0, Sync),
        (2, AddShelf(0)),
        (0, AddShelf(0)),
        (4, Sync),
        (2, AddShelf(0)),
        (1, Deliver(13447369747061139288, false, false)),
        (1, DeleteBook(0)),
        (1, AddBook(2, 0, 0)),
    ];
    run(4378100637463862824, &script).unwrap();
}

/// Found by a long run (seed 31337). Peer 4 writes a title while suspended, with a shelf deletion
/// not yet collected. Resuming must mark the title before the install's step brings the book to
/// its group's target, or the write is neither sent nor kept.
#[test]
fn a_title_written_while_suspended_as_its_book_merges() {
    use Op::*;
    let script = vec![
        (4, AddShelf(0)),
        (4, Sync),
        (2, AddShelf(0)),
        (4, AddShelf(2)),
        (1, AddShelf(2)),
        (0, AddAuthor(0)),
        (0, AddAuthor(0)),
        (2, AddShelf(2)),
        (0, AddShelf(0)),
        (3, Sync),
        (1, AddBook(0, 0, 2)),
        (4, AddBook(2, 0, 1)),
        (2, DeleteShelf(0)),
        (2, Sync),
        (2, SetTitle(0, 0)),
        (2, SetTitle(0, 0)),
        (2, SetTitle(0, 0)),
        (4, Suspended(0, 0)),
        (2, SetTitle(0, 0)),
        (2, SetTitle(0, 0)),
        (0, AddShelf(0)),
        (0, AddShelf(0)),
        (0, AddShelf(0)),
        (1, AddAuthor(0)),
        (0, AddShelf(0)),
        (0, AddShelf(0)),
        (0, Deliver(0, false, false)),
        (1, AddBook(0, 0, 1)),
        (1, AddBook(0, 0, 0)),
        (0, Deliver(0, false, false)),
        (0, AddShelf(0)),
        (0, Deliver(0, false, false)),
        (0, AddShelf(0)),
        (1, Sync),
        (0, AddShelf(0)),
        (0, AddShelf(0)),
        (4, Suspended(0, 2)),
        (0, AddShelf(0)),
        (4, Sync),
        (4, DeleteShelf(2)),
        (4, Suspended(2, 0)),
    ];
    run(0, &script).unwrap();
}

/// Found by a long run (seed 31337). A book and a tag are made again at the local ids and key of
/// ones removed; the tag's key names the new book, so it is a new entity and its NULL note is
/// not owed.
#[test]
fn a_tag_made_again_with_a_null_note_at_seed_31337() {
    use Op::*;
    let script = vec![
        (0, AddShelf(0)),
        (4, SetSetting(0, 0)),
        (0, Sync),
        (2, Deliver(1567813854110382274, false, false)),
        (2, AddBook(0, 0, 2)),
        (2, SetTagNote(0, 0)),
        (3, AddShelf(0)),
        (2, AddTag(0, 1)),
        (1, AddShelf(0)),
        (0, SetTitle(0, 0)),
        (2, SetTagNote(0, 0)),
        (1, AddBook(0, 0, 0)),
        (0, DeleteSetting(0)),
        (0, AddBook(0, 0, 0)),
        (2, MoveBookDeleteShelf(0, 0)),
        (4, Sync),
        (1, Sync),
        (0, Deliver(5598430481767046809, false, false)),
        (1, AddShelf(0)),
        (0, Sync),
        (2, Sync),
        (3, Deliver(774416090256426437, false, false)),
        (3, DeleteShelf(5)),
        (0, AddShelf(0)),
        (3, AddBook(0, 0, 0)),
        (3, AddTag(0, 1)),
    ];
    run(8729899457635566058, &script).unwrap();
}

/// Found by a long run (seed 271828). A book and a tag are made again at the local ids and key of
/// ones removed; the tag's key names the new book, so it is a new entity and its NULL note is
/// not owed.
#[test]
fn a_tag_made_again_with_a_null_note_at_seed_271828() {
    use Op::*;
    let script = vec![
        (2, AddShelf(0)),
        (2, AddBook(0, 0, 0)),
        (0, RenameShelf(0, 0)),
        (0, RenameShelf(0, 0)),
        (2, AddTag(0, 0)),
        (2, Sync),
        (0, Deliver(9791640996397213198, false, false)),
        (0, SetTagNote(0, 0)),
        (0, Suspended(0, 0)),
        (0, DeleteShelf(0)),
        (0, AddShelf(0)),
        (0, AddBook(0, 0, 0)),
        (0, AddTag(0, 0)),
    ];
    run(0, &script).unwrap();
}

/// Found by a long run (seed 99). Peer 3 collects a row at a time while its application writes
/// between steps: an author's favourite is set and, before a step reaches the author, set back
/// by removing the book. Collected together, the two writes are none, as between two collects.
#[test]
fn a_reference_written_between_steps_and_back_sends_nothing() {
    use Op::*;
    let script = vec![
        (0, AddShelf(0)),
        (1, AddCover(0)),
        (0, AddShelf(1)),
        (0, AddBook(0, 1, 1)),
        (1, Sync),
        (0, Upgrade),
        (0, AddAuthor(0)),
        (0, AddCover(0)),
        (0, SetTitle(0, 0)),
        (0, Sync),
        (1, AddBook(0, 0, 0)),
        (0, DeleteAuthor(0)),
        (1, AddTag(0, 0)),
        (0, SetTitle(0, 0)),
        (3, SetNote(0, 0)),
        (0, DeleteShelf(0)),
        (0, Deliver(0, false, false)),
        (0, DeleteShelf(0)),
        (0, RenameShelf(0, 0)),
        (0, DeleteAuthor(0)),
        (0, AddShelf(0)),
        (0, SetTitle(0, 0)),
        (1, AddAuthor(0)),
        (2, AddShelf(0)),
        (0, AddShelf(0)),
        (1, Sync),
        (0, AddAuthor(0)),
        (0, SetFavourite(0, 0)),
        (1, Sync),
        (3, Sync),
        (0, SetTitle(0, 0)),
        (0, SetTitle(0, 0)),
        (0, Sync),
        (0, Upgrade),
        (0, AddBook(2, 0, 3)),
        (1, Sync),
        (0, Sync),
        (4, Log(4, true)),
        (3, AddNote(0, 0)),
        (4, AddTag(4, 0)),
        (2, AddNote(3, 1)),
        (4, Deliver(17504071961584740370, false, true)),
        (1, SetStatus(4, 2)),
        (3, SetStatus(5, 3)),
        (1, Push),
        (4, AddTag(4, 0)),
        (3, SetTitle(3, 2)),
        (3, Sync),
        (2, DeleteAuthor(4)),
        (2, AddMark(4, 1)),
        (0, AddAuthor(2)),
        (0, SetNote(3, 0)),
        (1, DeleteShelf(4)),
        (2, Sync),
        (0, Sync),
        (4, SetNote(2, 0)),
        (0, SetFavourite(4, 4)),
        (2, AddNote(4, 2)),
        (1, Upgrade),
        (0, AddNote(1, 0)),
        (2, AddBook(2, 2, 3)),
        (4, AddNote(0, 0)),
        (0, SetSetting(0, 2)),
        (0, AddMark(0, 1)),
        (0, AddNote(4, 1)),
        (0, Push),
        (1, SetAuthor(2, 5)),
        (4, SetNote(0, 2)),
        (1, DeleteBook(0)),
        (4, Deliver(16045125935950652839, false, true)),
        (3, DeleteShelf(4)),
        (1, AddBook(2, 1, 3)),
        (3, AddBook(4, 2, 1)),
        (1, SetStatus(5, 2)),
        (4, AddNote(4, 2)),
        (1, DeleteBook(4)),
        (4, SetFavourite(2, 2)),
        (0, SetFavourite(3, 5)),
        (4, DeleteMark(3)),
        (0, AddBook(5, 0, 3)),
        (3, SetIsbn(2, 3)),
        (1, AddBook(5, 2, 2)),
        (4, Push),
        (3, Deliver(7089252144508200401, false, true)),
        (3, AddNote(2, 2)),
        (3, RenameShelf(4, 1)),
        (4, DeleteBook(2)),
        (3, SetFavourite(5, 4)),
        (3, AddBook(1, 0, 1)),
    ];
    run_found(9882191972837468972, &script).unwrap();
}

/// The case behind the next test, by itself: a replica makes two series with one code, and an
/// upgrade's install or a collect finds them to be one and removes a row; another replica's series
/// then arrives, before or after the next collect, and may take the removed row's key. Both
/// replicas end with one series of each code, holding what was written.
#[tokio::test]
async fn two_series_made_with_one_code_reach_another_replica_as_one() {
    for upgrade in [true, false] {
        for deliver_first in [true, false] {
            let world = World::new(1);
            let mut a = world.connect(2).await;
            let mut c = world.connect(0).await;
            for sql in SCHEMA {
                sqlx::query(*sql).execute(&mut a).await.unwrap();
                sqlx::query(*sql).execute(&mut c).await.unwrap();
            }
            let (before, after) = (Replica::new(registry(false)), Replica::new(registry(true)));
            before.install(&mut a).await.unwrap();
            before.install(&mut c).await.unwrap();
            for _ in 0..2 {
                world.later(10);
                sqlx::query("INSERT INTO series (code, name) VALUES ('c1', 'name1')")
                    .execute(&mut a)
                    .await
                    .unwrap();
            }
            world.later(10);
            let on_a = if upgrade {
                after.install(&mut a).await.unwrap();
                &after
            } else {
                before.collect(&mut a).await.unwrap();
                &before
            };
            world.later(10);
            sqlx::query("INSERT INTO series (code, name) VALUES ('c0', 'name1')")
                .execute(&mut c)
                .await
                .unwrap();
            before.collect(&mut c).await.unwrap();
            let from_c = before.outbox(&mut c, u32::MAX).await.unwrap().changes;
            if deliver_first {
                on_a.apply(&mut a, &from_c).await.unwrap();
            }
            on_a.collect(&mut a).await.unwrap();
            let from_a = on_a.outbox(&mut a, u32::MAX).await.unwrap().changes;
            if !deliver_first {
                on_a.apply(&mut a, &from_c).await.unwrap();
            }
            before.apply(&mut c, &from_a).await.unwrap();
            for conn in [&mut a, &mut c] {
                let held =
                    support::rows(conn, "SELECT code, name FROM series ORDER BY code", &[]).await;
                assert_eq!(
                    format!("{held:?}"),
                    r#"[[Text("c0"), Text("name1")], [Text("c1"), Text("name1")]]"#,
                    "upgrade {upgrade}, delivered first {deliver_first}"
                );
            }
        }
    }
}

/// Found by a long run once series, an identity no index enforces, joined the test. An upgrade
/// install collects two series a replica made with one code and merges them, removing one row;
/// a delivery then gives that row's key to another series. What the install sent carries the
/// application's writes; this checks the test's own account of them, with the replicas
/// collecting in the steps the world picks and with every replica collecting whole.
#[test]
fn series_found_to_be_one_on_one_replica_keep_its_writes() {
    use Op::*;
    let script = vec![
        (2, AddShelf(2)),
        (4, AddBook(3, 1, 1)),
        (3, Log(3, true)),
        (4, SetSeriesCode(5, 0)),
        (3, AddShelf(1)),
        (1, AddCover(4)),
        (1, SetIsbn(1, 3)),
        (4, SetTitle(4, 2)),
        (4, SetIsbn(4, 0)),
        (4, Log(3, true)),
        (0, DeleteShelf(4)),
        (0, AddNote(5, 2)),
        (1, AddBook(1, 2, 2)),
        (1, AddCover(3)),
        (0, SetFavourite(4, 5)),
        (2, AddSeries(1, 1)),
        (4, Deliver(12070878064311819280, false, true)),
        (2, AddMark(1, 2)),
        (2, AddTag(1, 0)),
        (3, SetNote(1, 0)),
        (2, AddSeries(1, 1)),
        (3, SetTagNote(4, 2)),
        (4, AddTag(1, 0)),
        (4, AddBook(1, 0, 1)),
        (1, RenameShelf(1, 2)),
        (4, SetSeriesCode(1, 1)),
        (4, AddBook(5, 0, 3)),
        (0, Deliver(18220861876318342081, true, false)),
        (3, Upgrade),
        (1, AddAuthor(1)),
        (0, Upgrade),
        (2, Upgrade),
        (1, Sync),
        (4, AddBook(4, 0, 3)),
        (3, AddCover(0)),
        (2, Deliver(14353264754466172533, false, false)),
        (4, Upgrade),
        (0, SetAuthor(0, 5)),
        (3, AddShelf(1)),
        (4, AddNote(2, 2)),
        (0, AddSeries(0, 1)),
        (2, SetIsbn(3, 0)),
        (1, AddCover(3)),
        (2, Deliver(14648138576390885823, false, false)),
        (3, Push),
        (4, AddMark(5, 0)),
        (3, DeleteShelf(3)),
        (3, SetNote(0, 2)),
        (2, SetStatus(5, 3)),
        (1, SetStatus(5, 2)),
        (3, DeleteNote(0)),
        (0, AddBook(4, 1, 1)),
        (4, RenameShelf(3, 2)),
        (1, AddBook(2, 1, 3)),
        (4, MoveBookDeleteShelf(1, 3)),
        (3, Sync),
        (0, Suspended(3, 2)),
        (0, DeleteTag(3)),
        (1, AddCover(1)),
        (2, AddTag(2, 0)),
        (2, Log(4, true)),
        (1, AddBook(0, 0, 2)),
        (2, AddShelf(1)),
        (2, AddBook(0, 1, 1)),
        (0, AddNote(4, 1)),
        (2, AddBook(2, 1, 3)),
        (4, SetFavourite(0, 3)),
        (4, AddTag(2, 0)),
        (2, AddMark(2, 1)),
        (1, AddSeries(1, 2)),
        (4, MoveMarkDeleteBook(2, 4)),
        (2, Log(0, true)),
        (3, Deliver(17844019385685927557, true, true)),
        (0, Push),
        (3, Deliver(9135296489156821608, false, false)),
        (1, DeleteAuthor(0)),
        (2, Deliver(14972710878109861610, false, true)),
        (3, SetExtra(0, 1)),
        (0, AddMark(1, 1)),
        (3, SetIsbn(5, 1)),
        (2, AddMark(1, 1)),
        (1, Sync),
        (0, AddSeries(1, 1)),
        (1, AddShelf(1)),
        (3, AddVolume(2, 2)),
        (1, DeleteMark(4)),
        (0, AddAuthor(1)),
        (2, MoveMarkDeleteBook(1, 2)),
        (3, MoveBookDeleteShelf(2, 0)),
        (1, SetTitle(3, 1)),
        (0, SetExtra(5, 0)),
        (0, AddNote(1, 0)),
        (1, SetAuthor(3, 5)),
        (4, AddCover(1)),
        (0, AddSeries(0, 2)),
        (4, AddShelf(1)),
        (2, RenameShelf(4, 0)),
        (4, AddSeries(0, 2)),
        (1, Log(2, false)),
        (2, MoveNoteDeleteShelf(2, 2)),
        (4, SetSetting(0, 2)),
        (4, AddNote(4, 1)),
        (2, DeleteAuthor(3)),
        (4, AddBook(4, 1, 1)),
        (1, RenameShelf(4, 2)),
        (1, AddMark(1, 2)),
        (2, AddCover(1)),
        (0, AddSeries(0, 1)),
        (3, AddMark(1, 2)),
        (1, AddTag(1, 1)),
        (4, AddTag(0, 1)),
        (0, Log(4, true)),
        (1, AddSeries(1, 1)),
        (2, AddBook(3, 0, 0)),
        (3, SetNote(3, 0)),
        (4, Deliver(15985184485851326179, true, true)),
        (3, AddBook(4, 0, 0)),
        (3, MoveNoteDeleteShelf(0, 1)),
        (3, AddCover(0)),
        (1, DeleteBook(0)),
        (1, AddBook(0, 1, 1)),
        (2, AddVolume(1, 0)),
    ];
    run(5694626446472720197, &script).unwrap();
    run_on(SCHEMA, false, 5694626446472720197, 0, &script, Some(None)).unwrap();
}
/// Found at 500 cases once series joined the test. A series the replica received is found to be
/// one with another of its own and its row is removed; two new series then share one code, the
/// first at the removed row's key, and the push's collect merges that one away too. What it wrote
/// is carried under the entity minted for it, which the test never saw at that key.
#[test]
fn a_series_made_at_a_key_a_merge_freed_and_merged_away_again_is_sent() {
    use Op::*;
    let script = vec![
        (0, AddShelf(0)),
        (0, SetTitle(0, 0)),
        (0, AddShelf(0)),
        (0, SetTitle(0, 0)),
        (0, AddShelf(0)),
        (0, AddSeries(1, 0)),
        (0, Sync),
        (0, RenameShelf(0, 0)),
        (0, AddSeries(0, 0)),
        (0, AddShelf(0)),
        (2, AddAuthor(0)),
        (0, DeleteShelf(0)),
        (0, AddShelf(0)),
        (0, Sync),
        (0, AddShelf(0)),
        (0, AddShelf(0)),
        (0, AddShelf(0)),
        (0, AddShelf(0)),
        (2, Deliver(99234427557325516, false, false)),
        (2, SetSeriesCode(2, 0)),
        (2, AddVolume(0, 0)),
        (2, AddShelf(1)),
        (2, AddVolume(0, 0)),
        (2, Suspended(0, 0)),
        (0, AddShelf(0)),
        (2, AddSeries(1, 0)),
        (2, AddSeries(1, 0)),
    ];
    run(6847074269335888592, &script).unwrap();
    run_on(SCHEMA, false, 6847074269335888592, 0, &script, Some(None)).unwrap();
}
/// Found at 400 cases with seed 424242. Two series with one code and a volume on the second;
/// resuming collects them whole and merges the second away, and a new series then takes its id.
/// The volume's reference is carried as the entity minted for the merged row, which the test
/// never saw at that id.
#[test]
fn a_volume_naming_a_series_merged_away_at_a_resume_is_sent() {
    use Op::*;
    let script = vec![
        (1, AddSeries(1, 0)),
        (1, AddShelf(2)),
        (1, AddShelf(0)),
        (1, AddSeries(1, 0)),
        (0, Deliver(0, false, true)),
        (1, AddVolume(5, 0)),
        (1, Suspended(0, 0)),
        (1, AddSeries(0, 0)),
    ];
    run(1416172913542871530, &script).unwrap();
    run_on(SCHEMA, false, 1416172913542871530, 0, &script, Some(None)).unwrap();
}
/// Found at 400 cases with seed 99. A book found to be one with a delivered book, and a note on
/// it, collected in steps: the note names the book's own entity, where one collect names the
/// entity it joins. Both name one group; the test compares references by the group they name.
#[test]
fn a_note_on_a_book_found_to_be_one_names_its_group_in_steps() {
    use Op::*;
    let script = vec![
        (1, AddShelf(1)),
        (1, Sync),
        (0, AddShelf(0)),
        (3, Deliver(0, false, false)),
        (0, AddShelf(0)),
        (0, Sync),
        (2, AddBook(0, 0, 1)),
        (2, Deliver(11898942371205919333, false, false)),
        (2, AddBook(0, 0, 0)),
        (2, MoveBookDeleteShelf(1, 0)),
        (2, AddNote(2, 0)),
        (2, Sync),
    ];
    run_found(3778721728584034636, &script).unwrap();
}

/// Found at 128 cases: rows found at a first install made in steps are adopted by the steps
/// after it, whose adoptions carry the adoption clock; the test's account took only what the
/// install call itself sent for adoptions.
#[test]
fn rows_a_first_install_in_steps_adopts_after_it_are_its_adoptions() {
    run_found(8319302663633078794, &[]).unwrap();
}

/// A partial delivery leaves a setting held without a row. The application creates and
/// deletes that key before the next step, so the deletion of the held entity is its own.
#[test]
fn a_setting_made_and_deleted_between_steps_deletes_the_held_setting() {
    use Op::*;
    let script = vec![
        (4, AddShelf(2)),
        (4, SetSetting(1, 1)),
        (4, SetSetting(0, 2)),
        (4, Sync),
        (0, Deliver(8551406365037404552, true, false)),
        (0, SetSetting(0, 0)),
        (0, DeleteSetting(0)),
        (0, Sync),
    ];
    run_back(SCHEMA, false, 16042966509073174662, 0, 0, &script, None).unwrap();
}

/// An upgrade redraws the books' set while the latest write to it, from another replica, has
/// arrived only in part: the record holds the status that arrived and NULL for the finish date
/// still on its way, which it replaces for good.
#[test]
fn a_set_recorded_again_while_part_of_its_latest_write_is_on_its_way() {
    use Op::*;
    let script = vec![
        (2, AddBook(2, 2, 1)),
        (1, DeleteShelf(2)),
        (0, SetStatus(5, 3)),
        (2, SetRating(4, 1)),
        (2, SetIsbn(3, 0)),
        (0, Push),
        (2, Deliver(13562993401052007814, true, true)),
    ];
    run_found(263561128484309, &script).unwrap();
}

/// A declaration is refused, and the application then clears a value it wrote before it: what
/// it wrote is still its own to collect, and the value cleared is owed nothing.
#[test]
fn a_value_written_before_a_refused_declaration_and_then_cleared() {
    use Op::*;
    let script = vec![
        (0, AddShelf(0)),
        (0, AddBook(0, 0, 0)),
        (0, AddBook(0, 0, 1)),
        (0, Declare(2, 0, 0)),
        (0, SetIsbn(1, 3)),
        (0, Push),
    ];
    run(0, &script).unwrap();
}

/// Found with declarations drawn four times as often, and failing as well without any: the rows
/// shown are the same, but a replica that already holds a row which must wait also keeps back the
/// rows that row names, so it holds back more than one that never made the row, until the
/// application settles the held row.
#[test]
#[ignore = "fails, on main too: a replica already holding a row that must wait also holds back the rows it names"]
fn a_replica_rebuilt_from_a_resend_holds_back_what_the_sender_holds_back() {
    use Op::*;
    let script = vec![
        (4, Log(2, false)),
        (3, AddShelf(0)),
        (0, AddVolume(5, 1)),
        (3, Upgrade),
        (4, Declare(4, 3, 5)),
        (2, Log(3, true)),
        (1, Declare(0, 4, 0)),
        (4, AddAuthor(2)),
        (3, SetFavourite(4, 2)),
        (4, SetSeriesCode(1, 0)),
        (4, SetTagNote(3, 1)),
        (1, AddAuthor(0)),
        (4, Deliver(6291829925013468779, true, false)),
        (3, AddBook(4, 1, 2)),
        (2, AddShelf(0)),
        (1, AddTag(3, 0)),
        (3, Declare(4, 4, 3)),
        (4, MoveBookDeleteShelf(3, 2)),
        (1, SetTagNote(3, 0)),
        (2, Declare(0, 1, 2)),
        (0, SetAuthor(4, 5)),
        (1, SetSeriesCode(0, 0)),
        (2, SetIsbn(3, 2)),
        (3, AddBook(1, 1, 3)),
        (1, AddShelf(0)),
        (2, AddMark(4, 0)),
        (1, DeleteBook(4)),
        (2, DeleteSetting(1)),
        (1, Log(4, true)),
        (2, SetIsbn(4, 1)),
        (2, AddNote(4, 2)),
        (0, SetStatus(2, 2)),
        (0, SetIsbn(4, 3)),
        (4, Deliver(7151907552733146077, true, false)),
        (3, Deliver(4733378602745516183, false, true)),
        (0, SetIsbn(4, 3)),
        (1, DeleteBook(1)),
        (1, SetFavourite(0, 4)),
        (0, AddAuthor(1)),
        (4, Log(0, false)),
        (0, AddBook(2, 1, 0)),
        (1, SetTitle(4, 2)),
        (3, SetStatus(0, 2)),
        (4, Declare(0, 0, 0)),
        (4, Declare(2, 1, 2)),
        (0, Sync),
        (2, DeleteNote(1)),
        (2, AddTag(3, 0)),
        (4, SetNote(4, 1)),
        (2, SetNote(4, 0)),
        (0, Deliver(15321710951784482354, false, false)),
        (3, Log(4, true)),
        (4, RenameShelf(2, 1)),
        (2, SetFavourite(5, 1)),
        (0, MoveMarkDeleteBook(0, 2)),
        (4, AddNote(5, 1)),
        (0, Declare(2, 3, 0)),
        (3, Deliver(11662388834666297287, false, false)),
        (0, AddTag(4, 0)),
        (0, Declare(4, 4, 0)),
        (3, Declare(3, 4, 3)),
        (2, Declare(1, 3, 1)),
        (0, Sync),
        (3, Log(1, true)),
        (0, DeleteNote(3)),
        (1, SetSeriesCode(1, 0)),
        (2, SetSeriesCode(5, 1)),
        (2, AddSeries(0, 0)),
        (1, SetExtra(5, 0)),
        (2, Upgrade),
        (2, SetFavourite(3, 1)),
        (1, MoveNoteDeleteShelf(0, 0)),
        (3, SetSeriesCode(3, 1)),
        (2, Declare(1, 3, 4)),
        (4, AddBook(1, 0, 0)),
        (0, Declare(1, 4, 2)),
        (1, AddNote(2, 0)),
        (0, SetTagNote(1, 1)),
        (3, AddMark(0, 2)),
        (2, AddMark(4, 1)),
        (2, AddSeries(1, 2)),
        (3, SetSetting(1, 2)),
        (1, Declare(0, 2, 5)),
        (4, Deliver(3718867300513873530, true, true)),
        (3, DeleteTag(4)),
        (3, DeleteMark(4)),
        (3, Upgrade),
        (3, Push),
        (1, DeleteShelf(3)),
        (1, Declare(0, 2, 0)),
        (2, SetTitle(3, 2)),
        (1, Declare(2, 1, 0)),
        (3, DeleteAuthor(3)),
        (1, AddSeries(0, 0)),
        (3, SetIsbn(5, 0)),
        (0, SetStatus(2, 3)),
        (3, Upgrade),
        (0, Declare(3, 3, 2)),
        (4, SetIsbn(0, 0)),
        (0, AddBook(0, 0, 3)),
        (4, AddBook(1, 1, 2)),
        (0, AddMark(4, 2)),
        (3, SetAuthor(0, 0)),
        (4, SetTitle(3, 2)),
        (0, AddTag(5, 1)),
        (0, Log(2, false)),
        (4, Sync),
        (2, Upgrade),
        (2, Declare(4, 3, 4)),
        (4, AddShelf(0)),
        (2, Log(0, true)),
        (3, SetSetting(1, 2)),
        (0, Upgrade),
        (2, SetNote(4, 1)),
        (0, SetNote(0, 0)),
        (4, SetStatus(5, 0)),
        (1, Declare(3, 0, 1)),
        (1, SetRating(5, 1)),
        (1, SetSeriesCode(3, 1)),
        (2, SetTitle(5, 2)),
        (2, DeleteMark(1)),
        (3, SetTitle(5, 1)),
        (0, AddMark(5, 0)),
        (1, Deliver(6160497210038618644, true, true)),
        (4, DeleteBook(0)),
    ];
    run_resending(3009233078926608, 3, 1, &script).unwrap();
}

/// An older registry keeps an unknown field on a member that disappears with its
/// shelf. A new receiver knows that field and moves it to the live twin on arrival.
#[tokio::test]
async fn a_resend_can_recover_a_field_the_senders_old_registry_never_showed() {
    let world = World::new(1);
    let mut peer = Peer::new_on(&world, 0, SCHEMA, &[], 1, Some(None), older_registry()).await;
    let [a, b, x, y] = [1, 2, 3, 4].map(|n| Gid([n; 16]));
    let change = |collection: &str, gid, field: &str, value, wall_ms| Change {
        collection: collection.into(),
        gid,
        field: field.into(),
        value,
        clock: Hlc {
            wall_ms,
            counter: 0,
            node: Gid([9; 16]),
        },
    };
    peer.apply(&[
        change("shelves", x, DELETED, Value::Int(0), 1),
        change("shelves", y, DELETED, Value::Int(0), 2),
        change("books", a, DELETED, Value::Int(0), 3),
        change("books", a, "shelf_id", Value::Ref(x), 3),
        change("books", a, "extra", Value::Text("kept".into()), 3),
        change("books", b, DELETED, Value::Int(0), 4),
        change("books", b, "shelf_id", Value::Ref(y), 4),
        change("books", b, ALIAS, Value::Ref(a), 5),
    ])
    .await
    .unwrap();
    peer.apply(&[change("shelves", x, DELETED, Value::Int(1), 6)])
        .await
        .unwrap();
    let mut databases = 1;
    let moved = resent_shows_the_same(&mut peer, SCHEMA, 1, false, false, &mut databases)
        .await
        .unwrap();
    assert_eq!(
        moved,
        [change("books", b, "extra", Value::Text("kept".into()), 3)]
    );
}

/// A replica of the older version rates a book, a field its registry lacks: its upgrade, made
/// after it resends, adopts the rating and sends it itself, as what it resent before cannot.
#[test]
fn an_older_replica_resends_a_book_it_rated_before_its_registry_had_ratings() {
    use Op::*;
    let script = vec![(1, AddBook(2, 1, 1)), (1, SetRating(5, 2))];
    run_resending(8532624974645185712, 0, 0, &script).unwrap();
}

/// Three titles kept as one replica's own, each a blob below every reference held: the pins fill
/// a page and must neither be listed nor keep the listing from moving on.
#[test]
fn titles_kept_as_a_replicas_own_never_stall_the_listing() {
    use Op::*;
    let script = vec![
        (0, AddShelf(0)),
        (0, AddBook(0, 0, 3)),
        (0, AddBook(0, 1, 3)),
        (0, AddBook(0, 2, 3)),
        (0, SetCover(0, 0)),
        (0, SetCover(1, 2)),
        (0, Push),
        (0, Pinned(0, 1)),
        (0, Pinned(1, 1)),
        (0, Pinned(2, 1)),
        (0, Pinned(1, 0)),
        (0, Sync),
        (1, Sync),
        (1, SetTitle(0, 1)),
        (1, Sync),
        (0, Sync),
    ];
    for seed in 0..4 {
        run(seed, &script).unwrap();
    }
}

/// Found at 32 cases: a title kept as peer 0's own is released by a write delivered later, and
/// was never owed to any send.
#[test]
fn a_title_kept_as_its_own_and_later_released_is_owed_nothing() {
    use Op::*;
    let script = vec![
        (2, Sync),
        (3, Sync),
        (2, Sync),
        (3, AddBook(4, 2, 2)),
        (0, AddTag(1, 0)),
        (4, SetStatus(5, 3)),
        (3, Deliver(4019901953634309706, false, true)),
        (2, Purge),
        (0, SetSeriesCode(0, 0)),
        (4, RenameShelf(5, 0)),
        (4, Log(4, false)),
        (3, AddMark(3, 1)),
        (4, SetNote(2, 1)),
        (4, Log(3, true)),
        (1, Purge),
        (0, Log(0, true)),
        (1, SetFavourite(1, 0)),
        (0, SetSeriesCode(1, 0)),
        (1, AddAttachment(3, 1)),
        (3, AddBook(0, 1, 2)),
        (4, AddMark(3, 2)),
        (3, SetScan(4, 0)),
        (4, SetCover(0, 0)),
        (0, DeleteMark(4)),
        (1, AddShelf(0)),
        (1, SetExtra(5, 0)),
        (1, AddVolume(5, 2)),
        (1, AddAttachment(1, 0)),
        (0, SetCover(0, 0)),
        (1, AddAuthor(2)),
        (3, Log(1, true)),
        (2, AddBook(2, 0, 2)),
        (3, SetSetting(1, 2)),
        (4, SetCover(1, 0)),
        (0, AddShelf(0)),
        (1, AddAuthor(0)),
        (0, SetTitle(0, 2)),
        (3, AddAttachment(0, 3)),
        (4, AddTag(1, 1)),
        (3, DeleteTag(5)),
        (2, AddTag(4, 0)),
        (0, Log(0, true)),
        (3, SetStatus(2, 0)),
        (4, Deliver(9893601081946180798, false, false)),
        (1, AddBook(2, 2, 2)),
        (2, SetCover(4, 2)),
        (0, AddAttachment(3, 1)),
        (0, AddNote(5, 1)),
        (3, AddMark(5, 2)),
        (1, Deliver(18138133055768263563, false, true)),
        (0, Pinned(0, 2)),
        (4, Deliver(4223627420028885671, true, false)),
        (4, AddAttachment(0, 0)),
        (0, DeleteShelf(2)),
        (0, AddTag(5, 0)),
        (1, SetNote(1, 2)),
        (4, AddVolume(3, 1)),
        (4, SetSetting(1, 1)),
        (4, SetScan(3, 0)),
        (3, AddBook(3, 2, 0)),
        (1, Deliver(15420451650328217620, false, true)),
        (0, AddAuthor(0)),
        (0, AddTag(4, 0)),
        (0, Deliver(16942152408861462063, false, true)),
        (4, SetIsbn(0, 3)),
        (0, AddAuthor(2)),
        (1, AddAttachment(3, 3)),
        (0, MoveBookDeleteShelf(4, 1)),
        (4, RenameShelf(5, 2)),
        (3, SetExtra(3, 1)),
        (4, Deliver(15089938181745806929, true, false)),
        (3, SetScan(1, 0)),
        (3, SetIsbn(5, 3)),
        (0, SetTitle(0, 1)),
        (3, AddTag(4, 0)),
        (2, SetTagNote(1, 0)),
        (0, Log(2, true)),
        (4, RenameShelf(3, 1)),
        (2, Deliver(10024521848954104531, false, false)),
        (3, AddSeries(1, 1)),
        (3, AddBook(2, 2, 1)),
        (3, SetScan(0, 1)),
        (2, SetExtra(2, 0)),
        (4, SetTitle(1, 1)),
        (2, AddVolume(5, 0)),
        (4, SetStatus(2, 3)),
        (0, Sync),
        (4, Deliver(14531169433190373776, true, false)),
        (0, AddMark(2, 2)),
        (0, Log(2, false)),
        (1, Deliver(14067599918911493962, true, false)),
        (1, AddCover(2)),
        (0, Deliver(4500746534554028341, false, false)),
        (4, SetScan(4, 2)),
        (3, SetExtra(3, 2)),
        (2, AddNote(0, 2)),
        (1, AddSeries(0, 2)),
        (4, AddMark(5, 0)),
        (0, Log(2, false)),
        (3, AddCover(5)),
    ];
    run_found(143749082451908664, &script).unwrap();
}

/// An edit captured before a suspend that a baseline resume ends is the application's, and is
/// sent: only what was written while capture was suspended is kept as the replica's own.
#[test]
fn a_baseline_resume_sends_an_edit_captured_before_it() {
    use Op::*;
    let script = vec![
        (0, AddShelf(0)),
        (0, AddBook(0, 0, 3)),
        (0, AddBook(0, 1, 3)),
        (0, Push),
        (0, SetIsbn(0, 1)),
        (0, Pinned(0, 1)),
        (0, Pinned(1, 1)),
        (0, Push),
        (1, Sync),
        (0, Sync),
    ];
    for seed in 0..4 {
        run(seed, &script).unwrap();
    }
}

/// A copied database, a field kept as one copy's own and two writes of a book's cover: taking
/// everything in, no replica reports dropped a file it still refers to.
#[test]
fn a_copy_and_two_covers_drop_only_files_no_longer_referred_to() {
    use Op::*;
    let script = vec![
        (0, AddShelf(0)),
        (0, AddShelf(0)),
        (0, AddShelf(0)),
        (4, AddShelf(0)),
        (4, Sync),
        (1, AddShelf(0)),
        (1, AddBook(0, 0, 0)),
        (1, Sync),
        (2, Deliver(2882088239095575907, false, false)),
        (2, SetCover(0, 1)),
        (0, AddShelf(0)),
        (2, Pinned(0, 0)),
        (3, Sync),
        (1, SetCover(0, 2)),
        (3, Copy(2, 0)),
    ];
    run(12009312642255426968, &script).unwrap();
}

/// The sender's upgrade widens the books' set before a write of the set by a replica not yet
/// upgraded reaches it, so it shows that write, without the rating; a replica of the older version
/// given the resend and then upgraded records the set again with the rating it holds, and the
/// sender shows that record once it has it.
#[test]
fn an_older_replica_upgraded_after_a_resend_shows_the_senders_set() {
    use Op::*;
    let script = vec![
        (2, AddBook(3, 2, 2)),
        (2, AddTag(2, 0)),
        (3, Upgrade),
        (2, Sync),
        (3, Log(2, false)),
        (3, AddAuthor(2)),
        (1, Sync),
        (3, SetRating(4, 1)),
        (3, Push),
        (1, Upgrade),
        (2, SetStatus(3, 2)),
        (2, Sync),
        (1, Deliver(5419845675064037728, true, false)),
    ];
    run_resending(5656282482561251473, 0, 0, &script).unwrap();
}

/// Found by `make deep SEED=1796793600`. A book found at an install in steps is deleted between
/// two of the steps, before any of them collected it, and the next book made takes its id: the
/// deletion then sent is the application's.
#[test]
fn a_found_book_deleted_between_install_steps_whose_id_is_taken_again_is_sent_deleted() {
    use Op::*;
    let script = vec![(0, AddBook(0, 0, 0)), (0, MoveBookDeleteShelf(0, 0))];
    run_found(15912218996237473562, &script).unwrap();
}

/// Found by `make deep SEED=1796793600`. The sender gives a series another code before it takes a
/// second series of the first code; a replica given all it took at once sees both under one code
/// and finds them to be one, which the sender learns from it.
#[test]
fn series_resent_are_shown_alike_by_a_replica_holding_what_was_taken() {
    use Op::*;
    let script = vec![
        (0, AddSeries(0, 0)),
        (2, Deliver(3378409631380093193, false, false)),
        (0, SetCover(0, 0)),
        (0, AddSeries(0, 0)),
        (0, DeleteShelf(0)),
        (4, RenameShelf(0, 1)),
        (1, Sync),
        (2, AddBook(0, 0, 1)),
        (0, AddShelf(0)),
        (0, AddShelf(0)),
        (0, AddShelf(0)),
        (0, AddShelf(0)),
        (2, DeleteShelf(0)),
        (0, SetTitle(0, 0)),
        (2, AddShelf(0)),
        (0, SetTitle(0, 0)),
        (4, AddShelf(0)),
        (1, SetSeriesCode(0, 0)),
        (0, AddShelf(0)),
        (2, AddVolume(0, 0)),
        (2, Sync),
        (1, SetSeriesCode(0, 1)),
        (0, Sync),
        (1, Deliver(11080230381020767944, false, false)),
    ];
    run_resending(4916653822197892091, 0, 0, &script).unwrap();
}

/// Only the ISBN of a remote book has arrived. The application adds a book with that
/// ISBN and then three tags. One collect derives their keys from the local book, while
/// steps use the group joined in the first step. The raw gids sort the tags differently.
/// Both paths must agree on each tag when reading its book as the group.
#[tokio::test]
async fn tags_on_a_book_found_to_be_one_agree_in_steps() {
    let world = World::new(3);
    world.hold(true);
    let replica = Replica::new(registry(false));
    let mut a = world.connect(0).await;
    let mut b = world.connect(1).await;
    for conn in [&mut a, &mut b] {
        for sql in SCHEMA {
            sqlx::query(*sql).execute(&mut *conn).await.unwrap();
        }
        replica.install(&mut *conn).await.unwrap();
    }
    for sql in [
        "INSERT INTO shelves (name) VALUES ('shelf1')",
        "INSERT INTO books (shelf_id, title, isbn, seen) VALUES (1, 'title1', 'i0', 0)",
    ] {
        sqlx::query(sql).execute(&mut b).await.unwrap();
    }
    replica.collect(&mut b).await.unwrap();
    let isbn: Vec<Change> = replica
        .outbox(&mut b, u32::MAX)
        .await
        .unwrap()
        .changes
        .into_iter()
        .filter(|c| c.collection == "books" && c.field == "isbn")
        .collect();
    world.later(1);
    replica.apply(&mut a, &isbn).await.unwrap();
    world.later(1);
    for sql in [
        "INSERT INTO shelves (name) VALUES ('shelf0')",
        "INSERT INTO books (shelf_id, title, isbn, seen) VALUES (1, 'title0', 'i0', 0)",
    ] {
        sqlx::query(sql).execute(&mut a).await.unwrap();
    }
    world.later(1);
    sqlx::query("INSERT INTO tags (book_id, tag) VALUES (1, 'tag0'), (1, 'tag1'), (1, 'tag2')")
        .execute(&mut a)
        .await
        .unwrap();
    world.later(1);
    let start = replica
        .outbox(&mut a, u32::MAX)
        .await
        .unwrap()
        .changes
        .len();
    let (_, mut copy) = world.twin(0, &mut a).await;
    replica.collect(&mut copy).await.unwrap();
    let whole = collected_whole(&mut copy, &replica).await;
    while replica.collect_step(&mut a, 1).await.unwrap().more {}
    let stepped = collected_whole(&mut a, &replica).await;
    let tags = |left: &Left| -> BTreeSet<_> {
        left.outbox[start..]
            .iter()
            .filter(|c| c.collection == "tags")
            .map(|c| c.gid)
            .collect()
    };
    assert_eq!(tags(&whole).len(), 3);
    assert_eq!(tags(&stepped).len(), 3);
    assert_ne!(
        tags(&whole),
        tags(&stepped),
        "one collect and the steps derive the tag from one member of the book's group"
    );
    same_as_whole(start, &whole, &stepped).unwrap();
}

/// Found by a long run (seed 20261127). The application removes a series and makes another at
/// its id, which a resume collects, finds to be one with an older series and removes; a delivered
/// series then takes the id. What the application wrote is carried by the entity the resume
/// minted for the removed row, which the test never saw, and not by the entities rows at that
/// id stood for before or after it.
#[test]
fn a_series_made_at_an_id_merged_away_at_a_resume_and_taken_by_a_delivery_is_sent() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime
        .block_on(async {
            let world = World::new(0);
            let mut hub = Vec::new();
            let mut peers = Vec::new();
            for n in 0..2 {
                peers.push(Peer::new(&world, n, SCHEMA, &[], 0, Some(None)).await);
            }
            let [a, b] = &mut peers[..] else {
                unreachable!()
            };
            a.run("INSERT INTO series (code, name) VALUES ('c1', 'name0')")
                .await;
            a.run("INSERT INTO series (code, name) VALUES ('c0', 'name0')")
                .await;
            a.push(&mut hub).await?;
            a.run("DELETE FROM series WHERE id = 2").await;
            a.run("INSERT INTO series (code, name) VALUES ('c1', 'name1')")
                .await;
            perform(a, Op::Suspended(0, 0), &mut hub).await?;
            assert_eq!(
                a.one("SELECT count(*) FROM series WHERE id = 2").await,
                Some(0)
            );
            b.run("INSERT INTO series (code, name) VALUES (NULL, 'name2')")
                .await;
            b.push(&mut hub).await?;
            a.deliver(&hub, |_| true, false, false).await?;
            assert_eq!(
                a.one("SELECT count(*) FROM series WHERE id = 2 AND name = 'name2'")
                    .await,
                Some(1)
            );
            finish(&mut peers, &mut hub).await?;
            check(&mut peers, false).await
        })
        .unwrap();
}

/// A replica's own write to a book's isbn, moved by another replica onto a book of its group
/// as the book holding it died with its shelf, reaches it before the alias that made the two one
/// and after a later write from elsewhere replaced its write on the book it went to: no apply
/// takes it for a second database writing as this one.
#[test]
fn a_write_moved_back_to_the_replica_that_made_it_is_no_sign_of_a_copy() {
    use Op::*;
    let script = vec![
        (1, AddBook(1, 1, 1)),
        (2, SetAuthor(3, 5)),
        (4, DeleteAuthor(4)),
        (2, Declare(1, 0, 0)),
        (3, AddSeries(1, 0)),
        (4, SetAuthor(3, 0)),
        (1, AddAttachment(1, 1)),
        (3, WrittenAsItDies(3, 0, 2, false, false)),
        (3, SetRating(4, 0)),
        (4, AddBook(5, 1, 0)),
        (1, SetNote(1, 1)),
        (4, SetSeriesCode(4, 1)),
        (2, AddNote(0, 0)),
        (1, Declare(1, 1, 2)),
        (3, SetNote(4, 0)),
        (2, AddNote(1, 0)),
        (2, AddVolume(3, 2)),
        (3, AddBook(3, 0, 2)),
        (4, SetAttachment(4, 3)),
        (2, SetAuthor(3, 3)),
        (3, AddShelf(2)),
        (2, SetFavourite(5, 0)),
        (1, DeleteBook(5)),
        (1, SetStatus(1, 1)),
        (3, RenameShelf(2, 2)),
        (0, Sync),
        (2, Sync),
        (2, DeleteMark(4)),
        (2, Log(4, true)),
        (2, AddTag(3, 0)),
        (0, RenameShelf(3, 1)),
        (1, WrittenAsItDies(3, 1, 0, false, true)),
        (4, Purge),
        (2, AddMark(3, 1)),
        (0, SetTitle(5, 2)),
        (3, SetIsbn(4, 1)),
        (0, AddAttachment(4, 1)),
        (4, Sync),
        (4, Suspended(3, 0)),
        (3, SetCover(3, 1)),
        (0, SetStatus(2, 0)),
        (0, AddNote(4, 1)),
        (0, SetScan(2, 1)),
        (2, AddShelf(1)),
        (4, Deliver(18843381193482654, true, true)),
        (3, Sync),
        (3, DeleteMark(4)),
        (2, AddNote(4, 1)),
        (2, DeleteAttachment(2)),
        (3, MoveNoteDeleteShelf(1, 4)),
        (0, AddMark(1, 1)),
        (1, SetScan(1, 2)),
        (3, SetIsbn(3, 0)),
        (2, AddBook(4, 1, 2)),
        (2, SetNote(3, 1)),
        (1, AddNote(4, 0)),
        (3, Log(1, false)),
        (1, AddNote(0, 0)),
        (0, AddNote(4, 2)),
        (1, AddMark(0, 2)),
        (0, DeleteMark(0)),
        (0, AddBook(0, 1, 3)),
        (4, SetTitle(1, 1)),
        (4, SetTitle(0, 1)),
        (2, SetStatus(2, 3)),
        (2, AddNote(2, 2)),
        (3, Deliver(10604912334325523048, false, false)),
        (1, AddSeries(0, 0)),
        (2, AddBook(5, 1, 2)),
        (0, DeleteMark(3)),
        (1, Push),
        (3, SetIsbn(5, 0)),
        (0, SetScan(2, 0)),
        (2, DeleteMark(1)),
        (0, Deliver(5546305243996063585, true, false)),
        (4, DeleteAttachment(3)),
        (0, AddVolume(2, 2)),
        (2, SetExtra(1, 1)),
        (2, SetIsbn(5, 0)),
        (1, SetAttachment(1, 0)),
        (2, SetExtra(5, 1)),
        (2, Sync),
        (3, Sync),
        (1, AddTag(4, 1)),
        (0, DeleteSetting(0)),
        (2, SetStatus(1, 3)),
        (3, SetAttachment(0, 0)),
        (0, Upgrade),
        (1, DeleteNote(2)),
        (1, AddAuthor(0)),
        (0, SetNote(3, 2)),
        (3, SetFavourite(4, 0)),
        (2, WrittenAsItDies(4, 2, 1, false, true)),
        (0, SetAuthor(2, 0)),
        (1, AddAttachment(3, 1)),
        (4, AddBook(0, 1, 0)),
        (3, MoveMarkDeleteBook(5, 5)),
        (1, AddBook(0, 1, 0)),
        (0, Upgrade),
        (0, Log(1, false)),
        (2, Deliver(5975899927110989688, false, false)),
        (4, SetFavourite(1, 5)),
        (2, AddAuthor(2)),
        (3, WrittenAsItDies(1, 2, 0, false, false)),
        (4, MoveNoteDeleteBook(1, 1)),
        (2, AddCover(5)),
        (2, AddCover(4)),
        (4, SetTitle(2, 2)),
        (0, Deliver(2312216494107569233, false, true)),
        (3, SetNote(0, 2)),
        (4, SetSetting(0, 2)),
        (1, SetSetting(1, 2)),
        (0, AddSeries(0, 0)),
        (4, SetAttachment(1, 2)),
        (3, SetTitle(0, 2)),
        (0, DeleteBook(5)),
        (0, AddCover(1)),
        (3, SetCover(2, 3)),
        (4, AddMark(1, 0)),
        (3, SetRating(3, 1)),
        (3, AddTag(5, 0)),
        (1, DeleteNote(4)),
        (0, Log(1, false)),
        (0, SetScan(3, 1)),
        (3, SetExtra(1, 1)),
        (4, AddNote(4, 1)),
        (1, AddNote(0, 0)),
        (3, AddBook(5, 0, 3)),
        (1, DeleteNote(5)),
        (3, AddBook(5, 2, 3)),
        (1, SetCover(4, 0)),
        (0, SetSetting(0, 1)),
        (0, AddVolume(3, 2)),
        (3, Push),
        (4, SetAuthor(3, 5)),
        (3, Log(3, false)),
        (3, Deliver(5962948737915455912, false, false)),
        (1, SetStatus(2, 2)),
        (4, SetAuthor(4, 3)),
        (4, SetIsbn(3, 2)),
        (3, AddShelf(2)),
        (0, SetExtra(4, 2)),
        (2, AddTag(2, 1)),
        (4, AddAttachment(3, 0)),
        (4, AddAuthor(1)),
        (2, AddSeries(1, 0)),
        (4, AddVolume(0, 1)),
        (2, Log(0, true)),
        (3, Deliver(10710636764463240296, false, true)),
        (1, MoveBookDeleteShelf(2, 3)),
        (4, SetScan(5, 1)),
        (4, SetExtra(1, 0)),
        (3, AddShelf(0)),
        (2, WrittenAsItDies(4, 1, 1, false, true)),
        (4, AddBook(5, 1, 1)),
        (2, SetIsbn(2, 2)),
        (0, SetTitle(4, 1)),
        (4, AddBook(2, 1, 1)),
        (1, AddNote(0, 1)),
        (4, AddNote(0, 2)),
        (3, AddSeries(0, 1)),
        (2, SetCover(5, 3)),
        (3, DeleteBook(3)),
        (0, WrittenAsItDies(1, 2, 0, false, true)),
        (1, AddMark(0, 1)),
        (2, RenameShelf(3, 2)),
        (2, AddAttachment(4, 2)),
        (0, Sync),
        (0, Pinned(3, 1)),
        (1, DeleteBook(2)),
        (0, Deliver(12105745679118666685, true, true)),
        (0, SetAttachment(4, 1)),
        (4, DeleteAttachment(4)),
        (2, WrittenAsItDies(4, 1, 2, false, true)),
        (1, Push),
        (3, SetRating(5, 1)),
        (2, AddTag(3, 1)),
        (2, AddAttachment(3, 0)),
        (3, AddTag(5, 0)),
        (2, AddBook(4, 2, 2)),
        (3, Purge),
        (2, WrittenAsItDies(2, 2, 0, true, false)),
        (1, AddNote(3, 0)),
        (2, WrittenAsItDies(3, 2, 1, false, false)),
        (0, AddNote(4, 1)),
        (4, Deliver(5173059940034540080, true, false)),
        (2, AddAuthor(1)),
        (0, AddAttachment(0, 2)),
        (2, SetStatus(1, 1)),
        (0, SetExtra(3, 0)),
        (2, Pinned(3, 0)),
        (1, Sync),
        (0, SetScan(5, 1)),
        (2, SetTagNote(1, 0)),
        (3, Declare(2, 0, 3)),
        (3, SetAttachment(4, 1)),
        (3, Log(4, true)),
        (3, AddBook(3, 0, 3)),
        (3, AddTag(1, 0)),
        (0, Log(0, false)),
        (3, AddMark(4, 2)),
        (0, Purge),
        (3, SetCover(3, 0)),
        (1, AddBook(5, 1, 1)),
        (3, SetIsbn(5, 3)),
        (0, SetIsbn(5, 2)),
        (1, MoveNoteDeleteBook(3, 5)),
        (1, SetIsbn(2, 3)),
        (2, SetSetting(1, 1)),
        (1, RenameShelf(1, 2)),
        (2, AddMark(1, 2)),
        (2, SetIsbn(0, 0)),
        (3, SetNote(0, 1)),
        (1, SetTagNote(3, 2)),
        (1, AddSeries(1, 2)),
        (4, Suspended(0, 1)),
        (1, AddBook(1, 0, 2)),
        (0, SetTitle(3, 1)),
        (0, AddMark(4, 2)),
        (3, WrittenAsItDies(5, 2, 0, false, false)),
        (4, Push),
        (1, AddBook(0, 2, 0)),
        (1, SetRating(2, 1)),
        (1, Push),
        (0, DeleteBook(3)),
        (1, SetIsbn(1, 3)),
        (2, SetCover(5, 0)),
        (3, AddNote(0, 2)),
        (0, Sync),
        (2, AddBook(2, 1, 2)),
        (3, WrittenAsItDies(5, 0, 0, false, false)),
        (2, DeleteTag(1)),
        (0, SetAuthor(2, 5)),
        (2, AddSeries(0, 2)),
        (2, DeleteSetting(1)),
        (1, AddAttachment(2, 2)),
        (2, AddBook(4, 0, 2)),
        (2, AddBook(0, 2, 3)),
        (1, WrittenAsItDies(0, 0, 2, true, false)),
        (1, AddCover(2)),
        (1, Deliver(7249238083594074038, true, false)),
        (1, AddSeries(1, 0)),
        (3, Declare(2, 4, 2)),
        (0, SetScan(3, 1)),
        (4, SetCover(3, 1)),
        (3, DeleteSetting(0)),
        (1, Sync),
        (0, Sync),
        (1, Purge),
        (1, SetNote(1, 2)),
        (2, SetStatus(3, 0)),
        (3, Deliver(7595546905432963086, false, true)),
        (0, Sync),
        (2, SetStatus(4, 3)),
        (3, DeleteShelf(3)),
        (2, Sync),
        (1, SetCover(5, 2)),
        (4, DeleteSetting(0)),
        (2, SetIsbn(1, 3)),
        (3, WrittenAsItDies(2, 0, 1, true, false)),
        (2, Log(2, false)),
        (0, SetExtra(0, 0)),
        (0, Purge),
        (1, Log(1, true)),
        (2, Sync),
        (2, SetSetting(0, 0)),
        (1, Declare(2, 3, 0)),
        (1, DeleteAuthor(0)),
        (4, SetSetting(0, 1)),
        (1, DeleteAttachment(0)),
        (3, DeleteBook(2)),
        (0, AddShelf(1)),
        (3, Deliver(15196027890325993287, false, true)),
        (4, WrittenAsItDies(2, 1, 0, false, false)),
        (4, Deliver(7098629843579259756, true, true)),
    ];
    run_back(SCHEMA, true, 12060076120229335664, 8, 0, &script, None).unwrap();
}

/// Found by the main property (seed 1264241086). A setting stamped years ahead, collected in steps
/// a moment after a copy of the database collected it whole, is kept by both a day past the time
/// its row was written, not a day past each collect.
#[test]
fn a_far_stamp_collected_in_steps_is_kept_as_when_collected_whole_at_seed_1264241086() {
    use Op::*;
    let script = vec![
        (4, SetFavourite(0, 4)),
        (3, Push),
        (0, DeleteMark(3)),
        (4, MoveNoteDeleteBook(4, 5)),
        (3, DeleteTag(1)),
        (4, AddSeries(1, 1)),
        (2, Deliver(9592817255252215083, false, false)),
        (2, SetExtra(2, 1)),
        (3, AddSeries(1, 1)),
        (3, AddTag(0, 0)),
        (1, SetSetting(1, 1)),
        (3, SetRating(5, 0)),
        (1, AddBook(1, 1, 2)),
        (0, Sync),
        (2, Push),
        (2, Push),
        (0, WrittenAsItDies(4, 2, 1, false, false)),
        (3, WrittenAsItDies(0, 0, 2, false, false)),
        (4, SetTitle(1, 2)),
        (2, SetIsbn(0, 1)),
        (1, AddCover(0)),
        (1, AddBook(4, 2, 0)),
        (4, AddMark(4, 1)),
        (3, AddAttachment(0, 1)),
        (3, SetStatus(4, 3)),
        (0, DeleteBook(4)),
        (1, AddTag(2, 0)),
        (4, SetTitle(3, 1)),
        (0, SetExtra(2, 0)),
        (0, SetIsbn(1, 3)),
        (4, DeleteBook(2)),
        (4, Upgrade),
        (0, AddTag(4, 0)),
        (0, RenameShelf(3, 0)),
        (2, SetAuthor(5, 0)),
        (4, SetStatus(5, 3)),
        (4, SetNote(0, 0)),
        (3, SetExtra(0, 2)),
        (2, SetIsbn(3, 0)),
        (1, AddCover(5)),
        (0, AddVolume(4, 1)),
        (1, DeleteTag(3)),
        (1, AddNote(0, 0)),
        (1, DeleteSetting(0)),
        (2, MoveBookDeleteShelf(1, 3)),
        (2, SetAttachment(0, 1)),
        (2, AddAuthor(0)),
        (0, AddBook(0, 2, 1)),
        (0, WrittenAsItDies(4, 2, 0, true, false)),
        (3, AddAttachment(1, 3)),
        (1, Push),
        (4, AddTag(4, 0)),
        (1, AddShelf(2)),
        (3, AddSeries(1, 2)),
        (0, AddMark(5, 1)),
        (2, SetSeriesCode(3, 0)),
        (3, SetAttachment(2, 2)),
        (3, SetStatus(2, 2)),
        (1, SetSeriesCode(2, 0)),
        (2, Upgrade),
        (2, SetStatus(3, 3)),
        (2, AddAuthor(0)),
        (0, Log(3, true)),
        (3, AddMark(2, 2)),
        (2, SetCover(1, 2)),
        (1, DeleteAttachment(3)),
        (4, AddBook(1, 2, 3)),
        (1, AddTag(3, 0)),
        (0, Upgrade),
        (2, Sync),
        (0, SetCover(1, 1)),
        (4, Purge),
        (4, SetStatus(0, 0)),
        (0, AddAuthor(2)),
        (1, AddTag(5, 1)),
        (2, Deliver(6931448339189810347, false, false)),
        (2, WrittenAsItDies(4, 2, 0, true, false)),
        (0, MoveMarkDeleteBook(1, 0)),
        (4, AddMark(3, 2)),
        (4, AddShelf(2)),
        (3, Push),
        (1, SetFavourite(3, 5)),
        (2, AddBook(5, 1, 2)),
        (1, AddTag(5, 1)),
        (3, AddNote(2, 1)),
        (3, DeleteBook(4)),
        (4, Deliver(15934812127150643965, false, false)),
        (2, Declare(2, 4, 0)),
        (2, SetStatus(3, 1)),
        (2, SetScan(1, 2)),
        (3, Declare(4, 5, 1)),
        (2, DeleteTag(0)),
        (4, SetAttachment(4, 2)),
        (2, Declare(4, 0, 0)),
        (3, Pinned(2, 2)),
        (2, SetAttachment(0, 3)),
        (4, AddNote(0, 0)),
        (0, SetStatus(1, 2)),
        (1, SetExtra(3, 2)),
        (3, Pinned(5, 1)),
        (4, Purge),
        (2, AddVolume(4, 0)),
        (0, AddMark(0, 0)),
        (1, SetNote(5, 2)),
        (2, SetStatus(4, 3)),
        (4, SetIsbn(2, 2)),
        (3, SetSeriesCode(4, 0)),
        (2, AddBook(3, 1, 0)),
        (3, SetSeriesCode(1, 1)),
        (2, Sync),
        (0, AddNote(1, 0)),
        (3, SetCover(5, 3)),
        (4, AddBook(5, 2, 2)),
        (4, AddBook(3, 2, 3)),
        (3, AddSeries(0, 0)),
        (2, MoveMarkDeleteBook(3, 4)),
        (0, SetRating(5, 2)),
        (4, SetAttachment(0, 3)),
        (4, SetAuthor(4, 1)),
        (1, AddAttachment(3, 3)),
        (4, AddBook(4, 2, 3)),
        (4, AddBook(3, 2, 3)),
        (2, SetAttachment(1, 3)),
        (0, SetNote(3, 1)),
        (2, AddSeries(1, 1)),
        (2, Declare(2, 5, 1)),
        (0, AddTag(1, 1)),
        (1, SetAuthor(5, 5)),
        (3, AddVolume(1, 0)),
        (4, SetCover(2, 1)),
        (4, SetStatus(2, 1)),
        (0, Deliver(14551976310194882521, true, true)),
        (0, SetFavourite(4, 4)),
        (3, Sync),
        (4, SetRating(1, 2)),
        (0, SetRating(3, 2)),
        (3, AddMark(0, 1)),
        (1, SetCover(3, 3)),
        (3, SetIsbn(4, 2)),
        (1, AddBook(2, 1, 1)),
        (3, SetIsbn(1, 3)),
        (2, MoveMarkDeleteBook(0, 4)),
        (1, Deliver(12619263185413984153, false, true)),
        (3, DeleteMark(5)),
        (0, DeleteAttachment(4)),
        (3, AddTag(2, 0)),
        (2, SetAuthor(0, 0)),
        (3, SetNote(3, 2)),
        (2, AddCover(2)),
        (4, SetExtra(0, 1)),
        (4, SetTagNote(5, 2)),
        (0, Log(1, true)),
        (1, Deliver(13546209998041569350, true, false)),
        (3, AddTag(1, 1)),
        (4, Log(4, true)),
        (4, Declare(4, 2, 3)),
        (4, SetNote(5, 0)),
        (3, Log(1, true)),
        (2, DeleteMark(2)),
        (1, AddAttachment(0, 3)),
        (0, Log(4, false)),
        (2, MoveMarkDeleteBook(2, 5)),
        (3, Sync),
        (0, SetIsbn(2, 3)),
        (4, Deliver(16979848534394468076, false, true)),
        (3, Deliver(3204605190555400965, false, true)),
        (2, Sync),
        (1, AddBook(2, 0, 0)),
        (3, Sync),
        (4, RenameShelf(4, 2)),
        (3, SetIsbn(5, 1)),
        (1, SetTitle(0, 0)),
        (1, Sync),
        (0, DeleteShelf(4)),
        (1, SetNote(1, 2)),
        (3, Log(0, false)),
        (4, Deliver(14137521092576142476, true, true)),
        (2, Declare(1, 2, 5)),
        (0, SetStatus(5, 0)),
        (1, DeleteSetting(1)),
        (2, Sync),
        (0, Sync),
        (4, Sync),
        (3, SetCover(5, 0)),
        (3, AddMark(3, 1)),
        (3, SetCover(1, 0)),
        (2, AddBook(0, 0, 2)),
        (4, Sync),
        (4, SetExtra(0, 0)),
        (1, SetCover(4, 3)),
        (1, SetRating(2, 2)),
        (1, MoveNoteDeleteBook(4, 1)),
        (3, AddMark(2, 1)),
        (1, AddSeries(1, 0)),
        (2, SetSeriesCode(0, 0)),
        (1, AddSeries(0, 2)),
        (0, SetExtra(4, 0)),
        (2, Push),
        (1, AddTag(3, 1)),
        (1, AddTag(5, 1)),
        (0, SetTagNote(1, 2)),
        (4, AddShelf(0)),
        (4, AddMark(0, 1)),
        (0, AddMark(1, 1)),
        (2, SetStatus(5, 0)),
        (3, AddMark(5, 1)),
        (4, SetTitle(2, 1)),
        (4, AddBook(2, 1, 2)),
        (2, AddCover(4)),
        (2, SetTitle(0, 2)),
        (2, AddCover(3)),
        (4, SetStatus(3, 2)),
        (1, SetRating(5, 1)),
        (4, Sync),
        (1, SetSetting(1, 2)),
        (2, SetSeriesCode(4, 1)),
        (0, Deliver(8219410410922240517, true, true)),
        (3, SetStatus(1, 3)),
        (2, AddBook(2, 1, 1)),
        (4, Log(0, false)),
        (3, SetAttachment(2, 0)),
        (3, AddShelf(1)),
        (4, WrittenAsItDies(5, 0, 0, true, false)),
        (1, SetCover(3, 1)),
        (2, SetRating(5, 2)),
        (0, MoveMarkDeleteBook(3, 0)),
        (3, SetStatus(3, 1)),
        (2, AddMark(3, 0)),
        (4, Log(3, false)),
        (4, Sync),
        (1, AddVolume(5, 0)),
        (0, AddAttachment(5, 3)),
        (0, AddMark(0, 1)),
        (4, AddBook(3, 2, 0)),
        (4, AddNote(3, 2)),
        (1, AddNote(5, 2)),
        (0, Sync),
        (0, AddShelf(0)),
        (2, Deliver(14504531442910901645, false, false)),
        (1, SetExtra(2, 1)),
        (3, Log(3, false)),
        (3, SetTitle(4, 0)),
        (0, SetAttachment(3, 3)),
        (0, SetSetting(0, 2)),
        (2, SetCover(2, 0)),
        (4, SetFavourite(3, 3)),
        (0, DeleteShelf(5)),
        (0, SetTagNote(4, 2)),
        (0, AddCover(1)),
        (0, SetTagNote(3, 2)),
        (0, RenameShelf(3, 2)),
        (0, AddMark(4, 2)),
        (1, SetIsbn(5, 0)),
        (0, Sync),
        (3, SetSeriesCode(0, 0)),
        (3, AddNote(2, 2)),
        (2, AddVolume(3, 0)),
        (3, AddMark(4, 1)),
        (0, SetStatus(1, 3)),
        (2, Deliver(6476902116622437780, true, false)),
        (3, Sync),
        (4, AddVolume(3, 1)),
        (0, AddTag(4, 1)),
        (3, SetCover(5, 2)),
        (4, Sync),
        (0, Log(4, false)),
        (1, Log(4, true)),
        (4, AddMark(0, 0)),
        (3, AddBook(4, 1, 3)),
        (3, AddBook(0, 2, 0)),
        (2, AddAuthor(2)),
        (0, Upgrade),
        (3, Deliver(10562547708646324853, false, true)),
        (0, Sync),
        (0, Sync),
        (1, AddNote(0, 1)),
        (4, AddTag(4, 0)),
        (3, AddMark(4, 2)),
        (2, SetRating(2, 2)),
        (1, MoveNoteDeleteShelf(5, 1)),
        (2, SetStatus(2, 3)),
        (0, SetTitle(1, 0)),
        (3, Declare(3, 1, 2)),
        (3, RenameShelf(5, 1)),
        (2, Deliver(2215753971295667949, true, false)),
        (0, SetCover(1, 0)),
        (3, AddMark(2, 2)),
        (2, SetAttachment(5, 2)),
        (4, AddBook(2, 1, 0)),
    ];
    run_on(SCHEMA, true, 4483363922252924428, 3, &script, None).unwrap();
}
