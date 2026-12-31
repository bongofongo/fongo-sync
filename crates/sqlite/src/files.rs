//! The files the changes a replica holds name, read from the facts by the indexes of values that
//! may be file references (see [`crate::store::TABLES`]). Nothing here decides anything a merge
//! decides: what refers to a file is read from what merging kept.
//!
//! A server stores a file under a name derived from its content hash alone, so every answer here
//! is about a content hash: a file is referred to while any value held names that hash, at any
//! size.

use std::collections::{BTreeMap, BTreeSet};

use fongo_sync_core::model::ALIAS;
use fongo_sync_core::{Change, DELETED, Gid, Strategy, Value, wins};
use fongo_sync_protocol::{ContentHash, FILE_REF_FORMAT, FileRef};
use sqlx::SqliteConnection;

use crate::db::{Db, as_gid, as_int, as_text, loaded, main_table, quoted};
use crate::error::{Error, Result};
use crate::long::PIECES;
use crate::registry::{Collection, Fetch, Key, Kind, file_of};
use crate::replica::{Ctx, Replica, files_ever_declared, rows_of, with_db};
use crate::store::{Facts, MAY_NAME_A_FILE, State, as_clock, state};
use crate::tables::{key_params, where_key};

/// What an operation did to the files this replica refers to, as [`Replica::refers`] counts them,
/// by content hash.
#[derive(Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct FileChanges {
    /// References to contents that a field declared as naming files, among the changes held or
    /// in a row held back, names after the operation and none did before it: files to fetch.
    /// Every reference the operation met to such a content is listed, in the order of their
    /// encoded bytes, so one content met at two sizes is listed twice. A content a field kept as
    /// this replica's own on resuming showed already may be among them.
    pub added: Vec<FileRef>,
    /// References to contents that a field fetched automatically ([`Fetch::Automatic`]), among
    /// the changes held or in a row held back, names after the operation and none did before it:
    /// files a device fetches as they appear. Listed as `added` lists them; a content an
    /// on-demand field named before and an automatic one names now is here and not in `added`.
    /// A content an operation met that it cannot tell was named so before may be listed though it
    /// was.
    pub automatic: Vec<FileRef>,
    /// Contents that the state referred to before the operation, at any size, and does not after
    /// it: files to consider retiring. Every such content that a field declared as naming files,
    /// a field kept as this replica's own or a row held back named before the operation is
    /// reported; one that only data this registry cannot interpret named may not be.
    ///
    /// A candidate, never a decision: a device retires one only from a settled state
    /// ([`Replica::settling`] reports nothing pending), with `through` such that it has merged
    /// every envelope at or before it and nothing past it, and after asking
    /// [`Replica::refers`] again. A content listed here may still be shown by a row written and
    /// not yet collected, or by a row found at a first install and not yet adopted.
    pub dropped: Vec<ContentHash>,
    /// Values the operation collected into a field naming files that are neither a reference
    /// nor NULL, as (collection, key, field), in that order: data, sent and shown as any value
    /// is, naming no file, which an application may want to log or repair.
    pub not_references: Vec<(String, String, String)>,
}

/// One reference of [`Replica::files`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Referred {
    pub file: FileRef,
    /// Whether a field this registry declares as naming files, among the changes held or in a
    /// row held back or kept as this replica's own, names this content at any size; otherwise
    /// only data this registry cannot interpret may.
    pub declared: bool,
}

/// Where a page of [`Replica::files`] ended, to ask for the next. Ordered as the listing goes:
/// every page's [`FilePage::next`] is greater than the cursor it was asked from.
/// It lives only in memory: after a restart a listing begins again from `None`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct FilesFrom(Run);

/// The two runs of [`Replica::files`]: values held past an encoding, then rows held back past an
/// entity. The variants' order is the listing's, which the derived order follows.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Run {
    Values(Vec<u8>),
    Held(Option<(String, Gid)>),
}

/// A page of [`Replica::files`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct FilePage {
    pub files: Vec<Referred>,
    /// Whether the page lists what rows held back show, by entity, rather than values held, in
    /// the order of their encoded bytes.
    pub held_back: bool,
    /// Where to ask for the next page; `None` once there are no more.
    pub next: Option<FilesFrom>,
}

/// Where a run of [`Replica::purge_step`] stopped, to go on from. It lives only in memory: after
/// a restart a run begins again from `None`, and looks again at what the run before had looked
/// at, clearing nothing twice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PurgeFrom {
    collection: String,
    gid: Gid,
}

/// What [`Replica::settling`] read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Settling {
    /// Whether anything of this replica's own is pending: the opposite of
    /// [`Replica::nothing_pending`].
    pub pending: bool,
    /// What [`Replica::files_to_claim`] answers.
    pub claim: Vec<FileRef>,
}

/// What one step of [`Replica::purge_step`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Purged {
    /// Deleted entities the step looked at.
    pub examined: usize,
    /// File fields it set to NULL, each a change in the outbox.
    pub cleared: usize,
    /// Where to go on from; `None` once every deleted entity has been looked at.
    pub next: Option<PurgeFrom>,
    pub files: FileChanges,
}

/// What, when an operation first met a content, referred to it: a field declared as naming files
/// or a row held back (`declared`), or anything at all (`any`); and the references to it met.
#[derive(Debug, Clone)]
struct Seen {
    declared: bool,
    /// A field fetched automatically, or a row held back in one, referred to it.
    automatic: bool,
    any: bool,
    met: BTreeSet<Vec<u8>>,
}

/// The contents an operation met, each with what referred to it before the operation touched it,
/// and the fields of the registry of the operation, which an adoption under an older registry
/// still answers to.
pub(crate) struct FileWatch {
    fields: BTreeSet<(String, String)>,
    seen: BTreeMap<ContentHash, Seen>,
    not_references: BTreeSet<(String, String, String)>,
}

impl FileWatch {
    fn names_files(&self, change: &Change) -> bool {
        self.fields
            .contains(&(change.collection.clone(), change.field.clone()))
    }
}

/// The content a value names, if it is an encoded [`FileRef`].
fn hash_of(value: &Value) -> Option<ContentHash> {
    file_of(value).map(|f| f.hash)
}

/// The encoded references to `hash`, of any size, are those from the first value to before the
/// second.
fn span(hash: &ContentHash) -> (Value, Value) {
    let mut from = Vec::with_capacity(33);
    from.push(FILE_REF_FORMAT);
    from.extend_from_slice(&hash.0);
    let mut to = from.clone();
    for b in to.iter_mut().rev() {
        let (next, carry) = b.overflowing_add(1);
        *b = next;
        if !carry {
            break;
        }
    }
    (Value::Blob(from), Value::Blob(to))
}

/// The values read of one content before the answer is taken to be yes: a value that begins
/// as a reference to it and is not one is kept only where something wrote it on purpose.
const AT_MOST: i64 = 16;

/// Whether `rows`, values that begin as references to one content, name it: one of them is a
/// reference, or there are too many to tell.
fn names(rows: &[Vec<Value>]) -> bool {
    rows.len() as i64 >= AT_MOST || rows.iter().any(|r| file_of(&r[0]).is_some())
}

/// Whether any value held, of any collection and field, names `hash`.
fn held_anywhere(db: &Db, hash: &ContentHash) -> Result<bool> {
    let (from, to) = span(hash);
    for table in [
        "main.fongo_shadow INDEXED BY fongo_shadow_files",
        "main.fongo_foreign INDEXED BY fongo_foreign_files",
    ] {
        let found = db.query(
            &format!(
                "SELECT DISTINCT value FROM {table}
                  WHERE value >= ?1 AND value < ?2 AND {MAY_NAME_A_FILE} LIMIT {AT_MOST}"
            ),
            &[from.clone(), to.clone()],
        )?;
        if names(&found) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether the entry kept of one of `fields` names `hash`, for some entity.
fn declared_holds<'f>(
    db: &Db,
    fields: impl IntoIterator<Item = (&'f str, &'f str)>,
    hash: &ContentHash,
) -> Result<bool> {
    let (from, to) = span(hash);
    for (collection, field) in fields {
        let found = db.query(
            &format!(
                "SELECT DISTINCT value FROM main.fongo_shadow INDEXED BY fongo_shadow_value
                  WHERE collection = ?1 AND field = ?2 AND value >= ?3 AND value < ?4
                    AND is_ref = 0 LIMIT {AT_MOST}"
            ),
            &[
                Value::Text(collection.into()),
                Value::Text(field.into()),
                from.clone(),
                to.clone(),
            ],
        )?;
        if names(&found) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The keys of the rows mapped to an entity held back or to any member of its group: an entity
/// is held under its group's canonical gid while its row may be mapped under another member.
fn held_keys(
    db: &Db,
    session: &mut fongo_sync_core::eval::Session<'_, Facts<'_>>,
    collection: &str,
    gid: Gid,
) -> Result<BTreeSet<String>> {
    let mut gids = vec![gid];
    if let Ok(t) = session.target(collection, gid) {
        gids.extend(t.members);
    }
    let mut keys = BTreeSet::new();
    for g in gids {
        keys.extend(rows_of(db, collection, g)?.into_iter().map(|(k, _)| k));
    }
    Ok(keys)
}

const PINNED: &str = "shown >= x'01' AND shown < x'02'";

/// The columns of `c`'s table that name files: the fields the registry declares so, and those
/// any registry the database was installed under declared so that the table still has.
fn file_columns(db: &Db, c: &Collection, ever: &BTreeSet<(String, String)>) -> Result<Vec<String>> {
    let mut out: BTreeSet<String> = c
        .fields
        .iter()
        .filter(|f| matches!(f.kind, Kind::File))
        .map(|f| f.name.clone())
        .collect();
    let recorded: Vec<&String> = ever
        .iter()
        .filter(|(name, f)| *name == c.name && !out.contains(f))
        .map(|(_, f)| f)
        .collect();
    if !recorded.is_empty() {
        let columns: BTreeSet<String> = db
            .query(
                "SELECT name FROM main.pragma_table_info(?1, 'main')",
                &[Value::Text(c.table.clone())],
            )?
            .iter()
            .map(|r| as_text(&r[0]).map(str::to_string))
            .collect::<Result<_>>()?;
        out.extend(
            recorded
                .into_iter()
                .filter(|f| columns.contains(*f))
                .cloned(),
        );
    }
    Ok(out.into_iter().collect())
}

/// Every reference the row at `key` shows in `columns`.
fn row_files(db: &Db, c: &Collection, columns: &[String], key: &str) -> Result<Vec<FileRef>> {
    if columns.is_empty() {
        return Ok(Vec::new());
    }
    let select: Vec<String> = columns.iter().map(|f| quoted(f)).collect();
    let sql = format!(
        "SELECT {} FROM {} WHERE {}",
        select.join(", "),
        main_table(&c.table),
        where_key(c)
    );
    Ok(db
        .query(&sql, &key_params(db, c, key)?)?
        .iter()
        .flatten()
        .filter_map(file_of)
        .collect())
}

impl Replica {
    /// Whether `collection.field` names files, by this registry or any registry the database
    /// was installed under.
    fn names_files_ever(
        &self,
        ever: &BTreeSet<(String, String)>,
        collection: &str,
        field: &str,
    ) -> bool {
        self.registry.is_file(collection, field)
            || ever.contains(&(collection.to_string(), field.to_string()))
    }

    fn file_set(&self) -> BTreeSet<(String, String)> {
        self.registry
            .file_fields()
            .into_iter()
            .map(|(c, f)| (c.to_string(), f.to_string()))
            .collect()
    }

    /// Whether a field kept as this replica's own on resuming, declared as naming files, shows
    /// `hash`.
    fn pinned_holds(&self, db: &Db, hash: &ContentHash) -> Result<bool> {
        let (from, to) = span(hash);
        let ever = files_ever_declared(db)?;
        let mut read = 0;
        for r in db.query(
            &format!(
                "SELECT shown, collection, field FROM main.fongo_pins INDEXED BY fongo_pins_files
                  WHERE shown >= ?1 AND shown < ?2 AND {PINNED} LIMIT {AT_MOST}"
            ),
            &[from, to],
        )? {
            read += 1;
            if file_of(&r[0]).is_some()
                && self.names_files_ever(&ever, as_text(&r[1])?, as_text(&r[2])?)
            {
                return Ok(true);
            }
        }
        Ok(read >= AT_MOST)
    }

    /// Calls `each` with every reference the rows of entities held back show in fields declared
    /// as naming files. Reads every row held back.
    fn held_back(&self, db: &Db, each: impl FnMut(Vec<u8>)) -> Result<()> {
        self.held_back_in(db, |_, _| true, each)
    }

    /// [`Replica::held_back`], reading only the columns `keep` takes, given the collection and
    /// the column.
    fn held_back_in(
        &self,
        db: &Db,
        keep: impl Fn(&str, &str) -> bool,
        mut each: impl FnMut(Vec<u8>),
    ) -> Result<()> {
        let ever = files_ever_declared(db)?;
        if self.registry.file_fields().is_empty() && ever.is_empty() {
            return Ok(());
        }
        let ev = self.evaluator();
        let facts = Facts { db };
        let mut session = ev.session(&facts);
        for r in db.query("SELECT collection, gid FROM main.fongo_held", &[])? {
            let name = as_text(&r[0])?;
            let Some(idx) = self.registry.index(name) else {
                continue;
            };
            let c = self.collection(idx);
            let mut columns = file_columns(db, c, &ever)?;
            columns.retain(|f| keep(&c.name, f));
            if columns.is_empty() {
                continue;
            }
            for key in held_keys(db, &mut session, name, as_gid(&r[1])?)? {
                for file in row_files(db, c, &columns, &key)? {
                    each(file.encode());
                }
            }
        }
        Ok(())
    }

    /// The contents rows held back show in fields fetched automatically.
    fn held_automatic(&self, db: &Db) -> Result<BTreeSet<ContentHash>> {
        let mut out = BTreeSet::new();
        self.held_back_in(
            db,
            |c, f| self.registry.is_automatic(c, f),
            |b| {
                if let Ok(f) = FileRef::decode(&b) {
                    out.insert(f.hash);
                }
            },
        )?;
        Ok(out)
    }

    fn held_hashes(&self, db: &Db) -> Result<BTreeSet<ContentHash>> {
        let mut out = BTreeSet::new();
        self.held_back(db, |b| {
            if let Ok(f) = FileRef::decode(&b) {
                out.insert(f.hash);
            }
        })?;
        Ok(out)
    }

    /// Begins watching what an operation does to the files referred to, when any field names
    /// files. Every operation that merges begins so: a local write is checked against the
    /// fields this registry declares as naming files only while it watches.
    pub(crate) fn watch_files(&self, cx: &mut Ctx) -> Result<()> {
        let fields = self.file_set();
        if fields.is_empty() {
            return Ok(());
        }
        let automatic = self.held_automatic(cx.db)?;
        let seen = self
            .held_hashes(cx.db)?
            .into_iter()
            .map(|hash| {
                let seen = Seen {
                    declared: true,
                    automatic: automatic.contains(&hash),
                    any: true,
                    met: BTreeSet::new(),
                };
                (hash, seen)
            })
            .collect();
        cx.files = Some(FileWatch {
            fields,
            seen,
            not_references: BTreeSet::new(),
        });
        Ok(())
    }

    /// Notes each change collected from the row at `key` that puts in a field naming files a
    /// value that is neither a reference nor NULL: it is data, sent as any value is.
    pub(crate) fn saw_collected(&self, cx: &mut Ctx, key: &str, changes: &[Change]) {
        let Some(watch) = &mut cx.files else {
            return;
        };
        for change in changes {
            if watch.names_files(change)
                && change.value != Value::Null
                && file_of(&change.value).is_none()
            {
                watch.not_references.insert((
                    change.collection.clone(),
                    key.to_string(),
                    change.field.clone(),
                ));
            }
        }
    }

    /// Notes, before its fact is kept, a file a change brings to any field: what referred to it
    /// is read before the first fact of the operation that names it, in whatever field, is kept.
    pub(crate) fn saw_brought(&self, cx: &mut Ctx, change: &Change) -> Result<()> {
        let Some(watch) = &cx.files else {
            return Ok(());
        };
        let Some(file) = file_of(&change.value) else {
            return Ok(());
        };
        let named = watch.names_files(change);
        self.look_before(cx, &file)?;
        if named && let Some(seen) = cx.files.as_mut().and_then(|w| w.seen.get_mut(&file.hash)) {
            seen.met.insert(file.encode());
        }
        Ok(())
    }

    /// Notes what refers to `file` before the operation changes it, unless it was noted already.
    fn look_before(&self, cx: &mut Ctx, file: &FileRef) -> Result<()> {
        if let Some(watch) = &cx.files
            && !watch.seen.contains_key(&file.hash)
        {
            let fields = watch.fields.iter().map(|(c, f)| (c.as_str(), f.as_str()));
            let declared = declared_holds(cx.db, fields, &file.hash)?;
            let automatic = declared
                && (declared_holds(cx.db, self.registry.automatic_fields(), &file.hash)?
                    || self.pinned_automatic(cx.db, &file.hash)?);
            let any = declared
                || held_anywhere(cx.db, &file.hash)?
                || self.pinned_holds(cx.db, &file.hash)?;
            let seen = Seen {
                declared,
                automatic,
                any,
                met: BTreeSet::new(),
            };
            if let Some(watch) = &mut cx.files {
                watch.seen.insert(file.hash, seen);
            }
        }
        Ok(())
    }

    /// Notes, before what is kept as this replica's own of the row at `key`, in `field` or in every
    /// field, goes or is kept anew, the files it shows: no change may ever have named them, and then
    /// nothing else tells that the state stops referring to them.
    pub(crate) fn saw_unpinned(
        &self,
        cx: &mut Ctx,
        collection: &str,
        key: &str,
        field: Option<&str>,
    ) -> Result<()> {
        if cx.files.is_none() {
            return Ok(());
        }
        for r in cx.db.query(
            "SELECT shown FROM main.fongo_pins
              WHERE collection = ?1 AND key = ?2 AND (?3 IS NULL OR field = ?3)",
            &[
                Value::Text(collection.into()),
                Value::Text(key.into()),
                field.map_or(Value::Null, |f| Value::Text(f.into())),
            ],
        )? {
            if let Some(file) = file_of(&r[0]) {
                self.look_before(cx, &file)?;
            }
        }
        Ok(())
    }

    /// The files the fields kept as this replica's own of the row at `key`, declared as naming
    /// files, show.
    pub(crate) fn pinned_at(&self, db: &Db, collection: &str, key: &str) -> Result<Vec<FileRef>> {
        let ever = files_ever_declared(db)?;
        let mut out = Vec::new();
        for r in db.query(
            "SELECT shown, field FROM main.fongo_pins WHERE collection = ?1 AND key = ?2",
            &[Value::Text(collection.into()), Value::Text(key.into())],
        )? {
            if let Some(file) = file_of(&r[0])
                && self.names_files_ever(&ever, collection, as_text(&r[1])?)
            {
                out.push(file);
            }
        }
        Ok(out)
    }

    /// Notes files that values kept as this replica's own showed, once those are gone
    /// ([`crate::rekey::remark`]): each was referred to until then.
    pub(crate) fn saw_dropped_pins(&self, cx: &mut Ctx, files: &[FileRef]) -> Result<()> {
        for file in files {
            self.look_before(cx, file)?;
            if let Some(seen) = cx.files.as_mut().and_then(|w| w.seen.get_mut(&file.hash)) {
                seen.any = true;
            }
        }
        Ok(())
    }

    /// Ends what is kept as this replica's own of the row at `key`, in `field` or in every field.
    pub(crate) fn unpin(
        &self,
        cx: &mut Ctx,
        collection: &str,
        key: &str,
        field: Option<&str>,
    ) -> Result<()> {
        self.saw_unpinned(cx, collection, key, field)?;
        cx.db.exec(
            "DELETE FROM main.fongo_pins
              WHERE collection = ?1 AND key = ?2 AND (?3 IS NULL OR field = ?3)",
            &[
                Value::Text(collection.into()),
                Value::Text(key.into()),
                field.map_or(Value::Null, |f| Value::Text(f.into())),
            ],
        )?;
        Ok(())
    }

    /// Notes a file a kept fact replaced in a field naming files: it was referred to until then.
    pub(crate) fn saw_replaced(&self, cx: &mut Ctx, change: &Change, replaced: &Value) {
        if let (Some(watch), Some(hash)) = (&mut cx.files, hash_of(replaced))
            && watch.names_files(change)
        {
            let automatic = self
                .registry
                .is_automatic(&change.collection, &change.field);
            watch.seen.entry(hash).or_insert(Seen {
                declared: true,
                automatic,
                any: true,
                met: BTreeSet::new(),
            });
        }
    }

    /// What the operation watched did to the files referred to.
    pub(crate) fn file_changes(&self, cx: &mut Ctx) -> Result<FileChanges> {
        let Some(watch) = cx.files.take() else {
            return Ok(FileChanges::default());
        };
        let db = cx.db;
        let held = self.held_hashes(db)?;
        let held_automatic = self.held_automatic(db)?;
        let fields: Vec<(&str, &str)> = self.registry.file_fields();
        let automatic_fields = self.registry.automatic_fields();
        let mut out = FileChanges::default();
        for (hash, before) in watch.seen {
            let declared = held.contains(&hash) || declared_holds(db, fields.clone(), &hash)?;
            let automatic = declared
                && (held_automatic.contains(&hash)
                    || declared_holds(db, automatic_fields.iter().copied(), &hash)?
                    || self.pinned_automatic(db, &hash)?);
            if automatic && !before.automatic {
                for b in &before.met {
                    if let Ok(file) = FileRef::decode(b) {
                        out.automatic.push(file);
                    }
                }
            }
            let any = declared || held_anywhere(db, &hash)? || self.pinned_holds(db, &hash)?;
            if declared && !before.declared {
                for b in &before.met {
                    if let Ok(file) = FileRef::decode(b) {
                        out.added.push(file);
                    }
                }
            }
            if before.any && !any {
                out.dropped.push(hash);
            }
        }
        out.added.sort_by_key(FileRef::encode);
        out.automatic.sort_by_key(FileRef::encode);
        out.not_references = watch.not_references.into_iter().collect();
        Ok(out)
    }

    /// Every reference this replica's state may refer to, in pages of at most `limit`; see
    /// [`Replica::refers`] for what counts. `from` is the [`FilePage::next`] of the page before,
    /// `None` for the first.
    ///
    /// The listing comes in two runs. First the values held and the fields kept as this
    /// replica's own, in the order of their encoded bytes, each once: one content held at two
    /// sizes is listed twice, next to each other, since whether it is referred to is a question
    /// about its hash, and [`Referred::declared`] counts a declared field or a field kept as its
    /// own. Then the references rows held back show ([`FilePage::held_back`]), by entity, all
    /// declared; a reference may be in both runs. A page of the first run reads at most `limit`
    /// values from each index of values that may name files, starting at `from`, so it costs
    /// the same wherever it starts, and looks each content it returns up in every field declared
    /// as naming files; a page of the second reads about `limit` entities held back and their
    /// rows, more where one entity's rows show more files than that. Nothing is read whole.
    /// Whatever the tables hold, every page's [`FilePage::next`] is greater than the cursor it was
    /// asked from, so a listing ends.
    ///
    /// A listing is not a snapshot: each page reflects the state when it is read, and what is
    /// written between pages may be listed or missed, even a file referred to the whole time: the
    /// values run passes a file only a row held back shows, another entity is then set to it, and
    /// the row is released and written over before the second run reaches it; the file was
    /// referred to throughout, and no page names it. A listing is for showing files and finding candidates,
    /// never grounds for retiring one: decide with [`Replica::refers`] while
    /// [`Replica::nothing_pending`] holds. A read that writes nothing. It answers while capture is
    /// suspended, when what the application wrote meanwhile is not known.
    pub async fn files(
        &self,
        conn: &mut SqliteConnection,
        from: Option<&FilesFrom>,
        limit: usize,
    ) -> Result<FilePage> {
        with_db(conn, |db| {
            db.reading(|db| {
                state(db)?.current()?;
                self.files_in(db, from, limit.max(1))
            })
        })
        .await
    }

    fn files_in(&self, db: &Db, from: Option<&FilesFrom>, limit: usize) -> Result<FilePage> {
        match from.map(|f| &f.0) {
            None => self.values_page(db, Vec::new(), limit),
            Some(Run::Values(after)) => self.values_page(db, after.clone(), limit),
            Some(Run::Held(after)) => self.held_page(db, after.as_ref(), limit),
        }
    }

    /// A page of the first run. Each source is read up to `limit` entries past `after`, and every
    /// entry read is a candidate, listed or not, so the page passes at least the first of them:
    /// its cursor moves past `after`, or the run ends. Past the least last entry of a source that
    /// had more, what the other sources hold is not read, so the page ends there.
    fn values_page(&self, db: &Db, after: Vec<u8>, limit: usize) -> Result<FilePage> {
        let n = i64::try_from(limit).unwrap_or(i64::MAX);
        let ever = files_ever_declared(db)?;
        // Each value read, with whether it is listed if it is a reference: a value held anywhere
        // is, a field kept as this replica's own only where it is declared as naming files.
        let mut candidates: BTreeMap<Vec<u8>, bool> = BTreeMap::new();
        let mut bound: Option<Vec<u8>> = None;
        let mut read = |rows: Vec<(Vec<u8>, bool)>| {
            let full = rows.len() == limit;
            let mut last = None;
            for (bytes, listed) in rows {
                *candidates.entry(bytes.clone()).or_default() |= listed;
                last = Some(bytes);
            }
            if full && let Some(last) = last {
                bound = Some(bound.take().map_or(last.clone(), |b: Vec<u8>| b.min(last)));
            }
        };
        let blob = |v: &Value| match v {
            Value::Blob(b) => Ok(b.clone()),
            _ => Err(Error::Corrupt(
                "a value that may name a file is not a blob".into(),
            )),
        };
        // The cursor comes first: SQLite bounds the range by the first lower bound it is given.
        for table in [
            "main.fongo_shadow INDEXED BY fongo_shadow_files",
            "main.fongo_foreign INDEXED BY fongo_foreign_files",
        ] {
            let rows = db.query(
                &format!(
                    "SELECT DISTINCT value FROM {table}
                      WHERE value > ?1 AND {MAY_NAME_A_FILE} ORDER BY value LIMIT ?2"
                ),
                &[Value::Blob(after.clone()), Value::Int(n)],
            )?;
            read(
                rows.iter()
                    .map(|r| Ok((blob(&r[0])?, true)))
                    .collect::<Result<_>>()?,
            );
        }
        let rows = db.query(
            &format!(
                "SELECT shown, collection, field FROM main.fongo_pins INDEXED BY fongo_pins_files
                  WHERE shown > ?1 AND {PINNED} ORDER BY shown LIMIT ?2"
            ),
            &[Value::Blob(after.clone()), Value::Int(n)],
        )?;
        read(
            rows.iter()
                .map(|r| {
                    let named = self.names_files_ever(&ever, as_text(&r[1])?, as_text(&r[2])?);
                    Ok((blob(&r[0])?, named))
                })
                .collect::<Result<_>>()?,
        );
        let mut page = FilePage::default();
        let mut last: Option<Vec<u8>> = None;
        let mut stopped = false;
        for (bytes, listed) in candidates {
            if page.files.len() == limit || bound.as_ref().is_some_and(|b| bytes > *b) {
                stopped = true;
                break;
            }
            if listed && let Ok(file) = FileRef::decode(&bytes) {
                page.files.push(Referred {
                    file,
                    declared: false,
                });
            }
            last = Some(bytes);
        }
        let fields = self.registry.file_fields();
        for r in &mut page.files {
            let hash = r.file.hash;
            r.declared =
                declared_holds(db, fields.clone(), &hash)? || self.pinned_holds(db, &hash)?;
        }
        page.next = Some(FilesFrom(match (stopped, bound) {
            (true, _) => Run::Values(last.unwrap_or(after)),
            (false, Some(bound)) => Run::Values(bound),
            (false, None) => Run::Held(None),
        }));
        Ok(page)
    }

    fn held_page(&self, db: &Db, after: Option<&(String, Gid)>, limit: usize) -> Result<FilePage> {
        let mut page = FilePage {
            held_back: true,
            ..FilePage::default()
        };
        let entities = match after {
            None => db.query(
                "SELECT collection, gid FROM main.fongo_held ORDER BY collection, gid LIMIT ?1",
                &[Value::Int(i64::try_from(limit).unwrap_or(i64::MAX))],
            )?,
            Some((collection, gid)) => db.query(
                "SELECT collection, gid FROM main.fongo_held WHERE (collection, gid) > (?1, ?2)
                  ORDER BY collection, gid LIMIT ?3",
                &[
                    Value::Text(collection.clone()),
                    Value::Ref(*gid),
                    Value::Int(i64::try_from(limit).unwrap_or(i64::MAX)),
                ],
            )?,
        };
        let ev = self.evaluator();
        let facts = Facts { db };
        let mut session = ev.session(&facts);
        let ever = files_ever_declared(db)?;
        let mut last = None;
        for r in &entities {
            let (name, gid) = (as_text(&r[0])?, as_gid(&r[1])?);
            last = Some((name.to_string(), gid));
            let Some(idx) = self.registry.index(name) else {
                continue;
            };
            let c = self.collection(idx);
            let columns = file_columns(db, c, &ever)?;
            let mut seen = BTreeSet::new();
            for key in held_keys(db, &mut session, name, gid)? {
                for file in row_files(db, c, &columns, &key)? {
                    seen.insert(file.encode());
                }
            }
            page.files.extend(seen.iter().filter_map(|b| {
                FileRef::decode(b).ok().map(|file| Referred {
                    file,
                    declared: true,
                })
            }));
        }
        page.next = (entities.len() == limit)
            .then(|| last.map(|l| FilesFrom(Run::Held(Some(l)))))
            .flatten();
        Ok(page)
    }

    /// Whether this replica's state may refer to each content of `hashes`, in their order. It
    /// may when any value it holds is a reference to the content, at any size, whatever the
    /// collection and field and whether it is a field's winner, or a row it holds back, or a
    /// field it keeps as its own on resuming, shows the content in a field declared as naming
    /// files.
    ///
    /// That is a superset of what the protocol's definition of a set of changes referring to a
    /// file gives for the changes this replica holds (`fongo_sync_protocol::api`, "Deleting
    /// files"), under this registry and under any registry a later version of the application
    /// has, given that a field once marked as naming files stays so in every version that writes
    /// it, merged by clock and never part of a key. For a field this registry declares as naming
    /// files, the entry kept is the field's winner among every change held to it. For a field
    /// it does not declare, of a collection it does, the entry kept is the winner by clock, the
    /// same as that field's winner wherever it names files. Changes to a collection it does not
    /// declare are held whole, every one counted.
    ///
    /// It answers about what this replica holds now: rows written since the last collect are
    /// not read, and while capture is suspended what the application wrote meanwhile is not
    /// known. A device retires a file only when [`Replica::nothing_pending`] holds.
    ///
    /// Each content costs a few indexed lookups; the call reads every row held back once. A read
    /// that writes nothing.
    pub async fn refers(
        &self,
        conn: &mut SqliteConnection,
        hashes: &[ContentHash],
    ) -> Result<Vec<bool>> {
        with_db(conn, |db| {
            db.reading(|db| {
                state(db)?.current()?;
                let asked: BTreeSet<ContentHash> = hashes.iter().copied().collect();
                let mut shown = BTreeSet::new();
                self.held_back(db, |b| {
                    if let Ok(f) = FileRef::decode(&b)
                        && asked.contains(&f.hash)
                    {
                        shown.insert(f.hash);
                    }
                })?;
                hashes
                    .iter()
                    .map(|hash| {
                        Ok(shown.contains(hash)
                            || held_anywhere(db, hash)?
                            || self.pinned_holds(db, hash)?)
                    })
                    .collect()
            })
        })
        .await
    }

    /// For each content of `hashes`, in their order, when this device fetches it: `None` where
    /// [`Replica::refers`] answers that the state does not refer to it; [`Fetch::Automatic`]
    /// where the entry kept of a field this registry declares as naming files fetched
    /// automatically names it, or a row held back or a field kept as this replica's own on
    /// resuming shows it in such a field; otherwise [`Fetch::OnDemand`], which is also the answer
    /// for a content only fields this registry does not declare name. It answers from the same
    /// lookups as `refers`, about what this replica holds now. A read that writes nothing.
    ///
    /// The mode is the device's choice of what to fetch; it never changes what `refers` answers,
    /// what is claimed or what is retired.
    pub async fn fetch_of(
        &self,
        conn: &mut SqliteConnection,
        hashes: &[ContentHash],
    ) -> Result<Vec<Option<Fetch>>> {
        with_db(conn, |db| {
            db.reading(|db| {
                state(db)?.current()?;
                let asked: BTreeSet<ContentHash> = hashes.iter().copied().collect();
                let mut shown = BTreeSet::new();
                self.held_back(db, |b| {
                    if let Ok(f) = FileRef::decode(&b)
                        && asked.contains(&f.hash)
                    {
                        shown.insert(f.hash);
                    }
                })?;
                let mut automatic = BTreeSet::new();
                self.held_back_in(
                    db,
                    |c, f| self.registry.is_automatic(c, f),
                    |b| {
                        if let Ok(f) = FileRef::decode(&b)
                            && asked.contains(&f.hash)
                        {
                            automatic.insert(f.hash);
                        }
                    },
                )?;
                let fields = self.registry.automatic_fields();
                hashes
                    .iter()
                    .map(|hash| {
                        let referred = shown.contains(hash)
                            || held_anywhere(db, hash)?
                            || self.pinned_holds(db, hash)?;
                        if !referred {
                            return Ok(None);
                        }
                        let auto = automatic.contains(hash)
                            || declared_holds(db, fields.iter().copied(), hash)?
                            || self.pinned_automatic(db, hash)?;
                        Ok(Some(if auto {
                            Fetch::Automatic
                        } else {
                            Fetch::OnDemand
                        }))
                    })
                    .collect()
            })
        })
        .await
    }

    /// Whether a field kept as this replica's own on resuming, declared as naming files fetched
    /// automatically, shows `hash`.
    fn pinned_automatic(&self, db: &Db, hash: &ContentHash) -> Result<bool> {
        let (from, to) = span(hash);
        let mut read = 0;
        for r in db.query(
            &format!(
                "SELECT shown, collection, field FROM main.fongo_pins INDEXED BY fongo_pins_files
                  WHERE shown >= ?1 AND shown < ?2 AND {PINNED} LIMIT {AT_MOST}"
            ),
            &[from, to],
        )? {
            read += 1;
            if file_of(&r[0]).is_some()
                && self.registry.is_automatic(as_text(&r[1])?, as_text(&r[2])?)
            {
                return Ok(true);
            }
        }
        // Too many to tell: fetching a file not needed costs less than missing one.
        Ok(read >= AT_MOST)
    }

    /// The references that rows this replica holds back, and fields it keeps as its own on
    /// resuming, show in fields declared as naming files, in the order of their encoded bytes:
    /// they name files no change this replica holds may set, and a device claims them before
    /// each report that it has settled. Reads every row held back and every field kept as this
    /// replica's own that may name a file. A read that writes nothing.
    pub async fn files_to_claim(&self, conn: &mut SqliteConnection) -> Result<Vec<FileRef>> {
        with_db(conn, |db| {
            db.reading(|db| {
                state(db)?.current()?;
                self.to_claim(db)
            })
        })
        .await
    }

    fn to_claim(&self, db: &Db) -> Result<Vec<FileRef>> {
        let ever = files_ever_declared(db)?;
        let mut out = BTreeSet::new();
        self.held_back(db, |b| {
            out.insert(b);
        })?;
        for r in db.query(
            &format!(
                "SELECT shown, collection, field FROM main.fongo_pins INDEXED BY fongo_pins_files
                  WHERE {PINNED}"
            ),
            &[],
        )? {
            if let (Value::Blob(b), true) = (
                &r[0],
                self.names_files_ever(&ever, as_text(&r[1])?, as_text(&r[2])?),
            ) && FileRef::decode(b).is_ok()
            {
                out.insert(b.clone());
            }
        }
        Ok(out.iter().filter_map(|b| FileRef::decode(b).ok()).collect())
    }

    /// Whether nothing of this replica's own is pending: capture is not suspended, no row is
    /// written and not yet collected, whether or not this registry has its collection, no row a
    /// first install in steps found waits to be adopted, and the outbox is empty. Rows held back
    /// and fields kept as this replica's own may remain: they are not changes,
    /// [`Replica::refers`] counts their files, and a device claims them
    /// ([`Replica::files_to_claim`]). But a row held back of a collection this registry lacks
    /// counts as pending, as the files it shows cannot be read. A device may retire a file only while this holds, and only
    /// with a `through` such that it has merged every envelope at or before `through` and
    /// nothing past it: never while an envelope of its own lies past an envelope it has not
    /// merged, since this replica holds that envelope's changes and not the other's, so its
    /// state is the changes through no position of the log. This replica does not know where
    /// envelopes landed; the device that sends them does. Read with [`Replica::files_to_claim`]
    /// through [`Replica::settling`]. A few indexed reads; a read that writes nothing.
    pub async fn nothing_pending(&self, conn: &mut SqliteConnection) -> Result<bool> {
        with_db(conn, |db| db.reading(|db| Ok(!self.pending(db)?))).await
    }

    fn pending(&self, db: &Db) -> Result<bool> {
        let kernel = match self.ready(db).and_then(|k| k.state.current().map(|_| k)) {
            Ok(kernel) => kernel,
            Err(Error::Suspended) => return Ok(true),
            Err(e) => return Err(e),
        };
        // This registry cannot read which files a row held back of a collection it lacks shows,
        // so it could not claim them.
        let unread = format!(
            "SELECT 1 FROM main.fongo_held WHERE NOT {} LIMIT 1",
            self.registry.among()
        );
        if kernel.exceeds(&self.registry) && !db.query(&unread, &[])?.is_empty() {
            return Ok(true);
        }
        for sql in [
            "SELECT 1 FROM main.fongo_dirty LIMIT 1",
            "SELECT 1 FROM main.fongo_found WHERE batch >= 0 LIMIT 1",
            "SELECT 1 FROM main.fongo_outbox LIMIT 1",
        ] {
            if !db.query(sql, &[])?.is_empty() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// How many rows an uninstall would drop something of that no other replica was sent, or that
    /// was received and never written here. Counted are:
    ///
    /// - rows written or deleted and not collected, those held back whole ([`crate::TooLarge`],
    ///   [`crate::Unsendable`]) among them;
    /// - rows a first install in steps found and has not adopted;
    /// - entities the outbox has changes of;
    /// - entities whose rows wait ([`Applied::held`](crate::Applied::held)), those that wait for a
    ///   value longer than the connection it came on stores among them ([`Replica::long_rows`]).
    ///
    /// Each row counts once, whichever of these it is, but for one row's entities known to be one,
    /// which count apart. Not counted are fields kept as this replica's own on resuming, which stay
    /// in their rows; a row one of the application's triggers made that is sent only once the user
    /// edits it, which stays too; and what was received that this registry cannot write, which the
    /// server it came from holds: where that one no longer does, or cannot be asked,
    /// [`Replica::kept_rows`] counts it.
    ///
    /// Refused while capture is suspended, when what was written meanwhile is not known; 0 with no
    /// kernel tables. Reads everything that waits. A read that writes nothing.
    pub async fn pending_rows(&self, conn: &mut SqliteConnection) -> Result<u64> {
        self.count_rows(conn, false).await
    }

    /// [`Replica::pending_rows`], and with them the rows of which the kernel keeps what this
    /// registry cannot write, for one that can: how many rows an uninstall would drop something of
    /// where this replica may hold the last copy. Counted besides are
    ///
    /// - entities of a collection this registry lacks that changes were received of, unless the
    ///   last says that the entity is deleted;
    /// - entities not deleted of a collection it has with a value, not NULL, of a field it does not
    ///   declare, the latest or the greatest, either of which a registry that declares it may show.
    ///   Nothing tells a value received from one written here before a registry left the field out,
    ///   so both count.
    ///
    /// Each row counts once here too. Refused, and 0, as there. Reads every value the kernel keeps.
    /// A read that writes nothing.
    pub async fn kept_rows(&self, conn: &mut SqliteConnection) -> Result<u64> {
        self.count_rows(conn, true).await
    }

    /// The count of [`Replica::pending_rows`], or, with `kept`, of [`Replica::kept_rows`].
    async fn count_rows(&self, conn: &mut SqliteConnection, kept: bool) -> Result<u64> {
        with_db(conn, |db| {
            db.reading(|db| {
                let kernel = self.ready(db)?;
                if kernel.state == State::Absent {
                    return Ok(0);
                }
                let kept = match kept {
                    true => self.kept_sql(),
                    false => String::new(),
                };
                // A row with an entity goes by its id, so that its marks meet its changes; a new
                // one has none yet and goes by its key.
                let sql = format!(
                    "WITH waiting (collection, key) AS (
                         SELECT collection, key FROM main.fongo_dirty
                         UNION SELECT collection, key FROM main.fongo_found WHERE batch >= 0)
                     SELECT count(*) FROM (
                         SELECT w.collection, coalesce(i.gid, w.key)
                           FROM waiting w LEFT JOIN main.fongo_ids i
                             ON i.collection = w.collection AND i.key = w.key
                         UNION SELECT collection, gid FROM main.fongo_outbox
                         UNION SELECT collection, gid FROM main.fongo_held
                         UNION SELECT collection, gid FROM main.fongo_found WHERE batch = {PIECES}
                         {kept})"
                );
                let rows = db.query(&sql, &[])?;
                let count = rows.first().map_or(Ok(0), |r| as_int(&r[0]))?;
                Ok(u64::try_from(count).unwrap_or(0))
            })
        })
        .await
    }

    /// The entities [`Replica::kept_rows`] counts besides the pending ones, as terms of a union.
    fn kept_sql(&self) -> String {
        // The names are identifiers, so they need no quoting.
        let undeclared: Vec<String> = (self.registry.collections().iter())
            .map(|c| {
                let key = match &c.key {
                    // The kernel keeps no value of a row's id, so one under its name is a field's.
                    Key::Minted { .. } => &[][..],
                    Key::Natural { fields } => fields,
                };
                let fields = c.fields.iter().map(|f| f.name.as_str());
                let known: Vec<String> = (fields.chain(key.iter().map(String::as_str)))
                    .chain([DELETED, ALIAS])
                    .map(|name| format!("'{name}'"))
                    .collect();
                let known = known.join(", ");
                format!("v.collection = '{}' AND v.field NOT IN ({known})", c.name)
            })
            .collect();
        let undeclared = match undeclared.is_empty() {
            true => "0".to_owned(),
            false => undeclared.join(" OR "),
        };
        format!(
            "UNION SELECT collection, gid FROM main.fongo_foreign AS f
              WHERE NOT {} AND NOT coalesce(
                    (SELECT d.value = 1 FROM main.fongo_foreign AS d
                      WHERE d.collection = f.collection AND d.gid = f.gid
                        AND d.field = '{DELETED}'
                      ORDER BY d.clock DESC LIMIT 1), 0)
             UNION SELECT collection, gid FROM (
                     SELECT collection, gid, field, value FROM main.fongo_shadow
                     UNION ALL SELECT collection, gid, field, value FROM main.fongo_foreign) AS v
              WHERE ({undeclared}) AND v.value IS NOT NULL AND NOT EXISTS (
                    SELECT 1 FROM main.fongo_shadow AS d
                     WHERE d.collection = v.collection AND d.gid = v.gid
                       AND d.field = '{DELETED}' AND d.value = 1)",
            self.registry.among()
        )
    }

    /// How many rows wait for a value longer than the connection it came on stores
    /// (`SQLITE_LIMIT_LENGTH`), as an earlier build, which did not refuse a connection the limit was
    /// lowered on ([`crate::Error::LengthLimit`]), left them. The value is kept aside until an apply
    /// on a connection that stores it takes it in, so until then [`Replica::resend`] does not send
    /// it. [`Replica::pending_rows`] counts these rows too. Refused while capture is suspended; 0
    /// with no kernel tables. A read that writes nothing.
    pub async fn long_rows(&self, conn: &mut SqliteConnection) -> Result<u64> {
        with_db(conn, |db| {
            db.reading(|db| match self.ready(db)?.state {
                State::Absent => Ok(0),
                _ => Ok(crate::long::waiting(db)?.len() as u64),
            })
        })
        .await
    }

    /// [`Replica::files_to_claim`] and whether anything is pending
    /// ([`Replica::nothing_pending`]), read from one state, for a device about to report that it
    /// has settled: it claims [`Settling::claim`] and reports only if [`Settling::pending`] is
    /// false. No apply, collect, install, resume, suspend or purge may run on the database
    /// between this read and the report; after one, read again. Reads every row held back. A
    /// read that writes nothing.
    pub async fn settling(&self, conn: &mut SqliteConnection) -> Result<Settling> {
        with_db(conn, |db| {
            db.reading(|db| {
                let pending = self.pending(db)?;
                state(db)?.current()?;
                Ok(Settling {
                    pending,
                    claim: self.to_claim(db)?,
                })
            })
        })
        .await
    }

    /// Sets to NULL, as a local write that is sent as any other, each field naming files of
    /// minted entities deleted before `before` (milliseconds since the Unix epoch, by the clock
    /// of the winning deletion), so that they no longer refer to their files. A deleted row keeps
    /// referring to its file until then: deleting does not clear it, since what is sent and
    /// merged would change.
    ///
    /// A clearing never shows: it is written only to a member whose own deletion wins, whose
    /// group shows no row and none of whose group's members has a row here, held back or given
    /// up. Such a member never shows again, so neither does its NULL: a group shows only the
    /// fields of its live members, a member whose own deletion wins is not live while that
    /// deletion wins, and no change this crate writes sets a member's deletion back to 0 but the
    /// making of a row, which for a minted collection is a new entity. A change from elsewhere
    /// that sets a cleared member's deletion back to 0 at a later clock, which no build of this
    /// crate writes, brings its row back with its file fields NULL. A row deleted only with its owner, which no change
    /// deleted itself, is not cleared. Natural collections are not cleared at all: a row made
    /// again at the same key anywhere is the same entity again, which a clearing could empty.
    /// Their deleted rows keep their files; an application that wants them gone clears a file
    /// field itself before it deletes the row.
    ///
    /// A step looks at about `rows` deleted entities, of minted collections with fields naming
    /// files, in the order of their collections' names and their ids, starting from `from` (the
    /// [`Purged::next`] of the step before, `None` for the first), and is a transaction of its
    /// own. A run of steps until `next` is `None` looks at every deleted entity once. Its writes
    /// are merged as a collect merges them, and none needs a row written. Refused while capture
    /// is suspended.
    pub async fn purge_step(
        &self,
        conn: &mut SqliteConnection,
        before: u64,
        from: Option<&PurgeFrom>,
        rows: usize,
    ) -> Result<Purged> {
        self.with_db(conn, |db| {
            db.atomically_writing(|db| {
                let kernel = self.ready(db)?;
                kernel.state.current()?;
                let mut cx = Ctx::begin(db, &kernel)?;
                // A write whatever the step finds: in a caller's deferred transaction it fails
                // for the lock always, not only where there is something to remove.
                db.pause_capture()?;
                self.watch_files(&mut cx)?;
                let mut purged = self.purge_in(&mut cx, before, from, rows.max(1))?;
                purged.files = self.file_changes(&mut cx)?;
                cx.finish()?;
                Ok(purged)
            })
        })
        .await
    }

    fn purge_in(
        &self,
        cx: &mut Ctx,
        before: u64,
        from: Option<&PurgeFrom>,
        rows: usize,
    ) -> Result<Purged> {
        let db = cx.db;
        let mut collections: Vec<&Collection> = self
            .registry
            .collections()
            .iter()
            .filter(|c| matches!(c.key, Key::Minted { .. }))
            .filter(|c| c.fields.iter().any(|f| matches!(f.kind, Kind::File)))
            .collect();
        collections.sort_by(|a, b| a.name.cmp(&b.name));
        let ev = self.evaluator();
        let facts = Facts { db };
        let mut session = ev.session(&facts);
        let mut purged = Purged::default();
        let mut changes = Vec::new();
        for c in collections {
            let after = match from {
                Some(f) if f.collection > c.name => continue,
                Some(f) if f.collection == c.name => Value::Ref(f.gid),
                _ => Value::Blob(Vec::new()),
            };
            let left = rows - purged.examined;
            let deleted = db.query(
                "SELECT gid, clock FROM main.fongo_shadow INDEXED BY fongo_shadow_value
                  WHERE collection = ?1 AND field = ?2 AND value = 1 AND is_ref = 0 AND gid > ?3
                  ORDER BY gid LIMIT ?4",
                &[
                    Value::Text(c.name.clone()),
                    Value::Text(DELETED.into()),
                    after,
                    Value::Int(i64::try_from(left).unwrap_or(i64::MAX)),
                ],
            )?;
            purged.examined += deleted.len();
            let mut last = None;
            for r in &deleted {
                let gid = as_gid(&r[0])?;
                last = Some(gid);
                if as_clock(&r[1])?.wall_ms >= before {
                    continue;
                }
                let mut held = Vec::new();
                for e in db.query(
                    "SELECT field, value, is_ref, clock FROM main.fongo_shadow INDEXED BY fongo_shadow_entity
                      WHERE collection = ?1 AND gid = ?2",
                    &[Value::Text(c.name.clone()), Value::Ref(gid)],
                )? {
                    let field = as_text(&e[0])?;
                    let value = loaded(&e[1], &e[2])?;
                    if self.registry.is_file(&c.name, field) && file_of(&value).is_some() {
                        held.push((field.to_string(), value, as_clock(&e[3])?));
                    }
                }
                if held.is_empty() {
                    continue;
                }
                let Ok(target) = session.target(&c.name, gid) else {
                    continue;
                };
                if target.row.is_some() {
                    continue;
                }
                let mut members = target.members.clone();
                members.push(gid);
                let mut has_row = false;
                for m in members {
                    has_row |= !rows_of(db, &c.name, m)?.is_empty();
                }
                if has_row {
                    continue;
                }
                let clock = cx.clock.tick(cx.wall);
                for (field, value, at) in held {
                    if wins(Strategy::Lww, Some((&value, &at)), &Value::Null, &clock) {
                        changes.push(Change {
                            collection: c.name.clone(),
                            gid,
                            field,
                            value: Value::Null,
                            clock,
                        });
                    }
                }
            }
            db.check()?;
            if deleted.len() == left {
                purged.next = last.map(|gid| PurgeFrom {
                    collection: c.name.clone(),
                    gid,
                });
                break;
            }
        }
        drop(session);
        purged.cleared = changes.len();
        // The entities cleared show no row and have none, so no row is brought up to date.
        self.merge(cx, &changes, true)?;
        Ok(purged)
    }
}
