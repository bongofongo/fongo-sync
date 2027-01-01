//! Synced values that follow another row's. A foreign key with an `ON UPDATE` action has SQLite
//! change the rows that name a value as the kernel writes it, and the rows that name those in
//! turn. What a synced row is to hold is for the facts to say, so a value carried into one is
//! written over again by what they hold, in the rounds a held row is tried again in. It may be
//! carried only for that while: where the row can have its own value back only once some other
//! row has the one it names, and none comes to, the write that carried it is undone and its row
//! waits, reported as [`HeldReason::StillReferenced`](crate::HeldReason::StillReferenced).
//!
//! What a write carries is found by its rehearsal ([`Replica::write_apart`]), whatever the
//! foreign keys compare by and through however many tables, in the registry or not. An operation
//! in which no write changes a row besides its own runs nothing of this.

use std::cell::OnceCell;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::rc::Rc;

use fongo_sync_core::model::Row;
use fongo_sync_core::{Gid, Value};

use crate::db::{Db, main_table, quoted};
use crate::error::Result;
use crate::registry::{Collection, Key};
use crate::replica::{Ctx, RETRY_ROUNDS, Replica, mapping, rows_of, same};
use crate::store::Facts;
use crate::tables::{self, Follow, local_of, where_key};

/// A row a write is made to, by its collection and the entity it is held under if refused.
pub(crate) type Writer = (usize, Gid);

/// Entities whose rows a write carried off what they are due, each with the rows written so.
pub(crate) type Astray = Vec<(Writer, BTreeSet<Writer>)>;

/// A synced row that holds what a write carried into it.
#[derive(Clone)]
struct Carried {
    gid: Gid,
    /// The fields that do, none where the row was taken to another key.
    fields: BTreeSet<String>,
    /// Whether the row is to go: it was taken to a key no record has.
    goes: bool,
    /// The rows whose writes did it.
    by: BTreeSet<Writer>,
}

/// What an operation knows of the rows that follow values it writes.
#[derive(Default)]
pub(crate) struct Followers {
    /// The foreign keys synced columns follow by, read once a write changed rows besides its own.
    keys: Option<Rc<[Follow]>>,
    /// By collection and key.
    carried: Standing,
    /// What the rows of the plan being carried out are to hold, by slot, and each slot's
    /// collection.
    planned: (Rc<HashMap<usize, Row>>, Vec<usize>),
    /// Of that, the values of fields that others follow, spelled loosely: found once asked for.
    coming: OnceCell<BTreeSet<(usize, String, String)>>,
    /// The rows whose writes may carry nothing off its value, and whether none may.
    still: BTreeSet<Writer>,
    all_still: bool,
}

/// The rows carried so far, to put back with the writes that did it.
#[derive(Clone, Default)]
pub(crate) struct Standing(BTreeMap<(usize, String), Carried>);

/// A synced row a write changes besides what it is meant to: where it is, what it holds, what the
/// write itself puts in it, and where it is then, with what it holds there.
pub(crate) struct Moved<'a> {
    pub idx: usize,
    pub key: &'a str,
    pub was: &'a Row,
    pub wrote: Option<&'a Row>,
    pub to: &'a str,
    pub now: Option<&'a Row>,
}

/// A row to be noted as carried once the write is made.
pub(crate) struct Takes {
    idx: usize,
    key: String,
    gid: Gid,
    fields: BTreeSet<String>,
    /// What the row holds, where it was taken to another key: it is to stand for the record of
    /// that key, or to go where none shows.
    stands: Option<Row>,
    goes: bool,
}

impl Followers {
    pub(crate) fn standing(&self) -> Standing {
        self.carried.clone()
    }

    /// Takes the targets of a plan's rows, by slot, and each slot's collection.
    pub(crate) fn plan(&mut self, targets: &Rc<HashMap<usize, Row>>, slots: Vec<usize>) {
        self.planned = (targets.clone(), slots);
        self.coming.take();
    }

    /// What the row in slot `i` of the plan is to hold, if it is to stay.
    pub(crate) fn target(&self, i: usize) -> Option<&Row> {
        self.planned.0.get(&i)
    }

    /// The values that rows of the plan are to hold in fields that `keys` name.
    fn coming(&self, keys: &[Follow]) -> &BTreeSet<(usize, String, String)> {
        self.coming.get_or_init(|| {
            let mut named: BTreeMap<usize, BTreeSet<&String>> = BTreeMap::new();
            for key in keys {
                if let Some(to) = key.to {
                    let fields = key.columns.iter().filter_map(|c| c.names.as_ref());
                    named.entry(to).or_default().extend(fields);
                }
            }
            let mut coming = BTreeSet::new();
            let (targets, slots) = &self.planned;
            for (&i, target) in targets.iter() {
                for f in named.get(&slots[i]).into_iter().flatten() {
                    if let Some(v) = target.get(*f) {
                        coming.insert((slots[i], f.to_string(), loosely(v)));
                    }
                }
            }
            coming
        })
    }

    pub(crate) fn put_back(&mut self, standing: Standing) {
        self.carried = standing;
    }

    /// Whether a write to `by` may carry no row off its value.
    fn stays(&self, by: Option<Writer>) -> bool {
        self.all_still || by.is_some_and(|by| self.still.contains(&by))
    }

    /// Notes that the kernel wrote `fields` of the row at `key`, which is then at `to`.
    fn wrote(&mut self, idx: usize, key: &str, to: &str, fields: &Row) {
        if let Some(mut row) = self.carried.0.remove(&(idx, key.to_string())) {
            row.fields.retain(|f| !fields.contains_key(f));
            if !row.fields.is_empty() {
                self.carried.0.insert((idx, to.to_string()), row);
            }
        }
    }
}

/// Whether a column may hold `a` where `b` was written, by its affinity alone.
pub(crate) fn alike(a: &Value, b: &Value) -> bool {
    let number = |v: &Value| match v {
        Value::Int(n) => Some(*n as f64),
        Value::Real(r) => Some(*r),
        Value::Text(t) => t.trim().parse().ok(),
        _ => None,
    };
    let both_text = matches!((a, b), (Value::Text(_), Value::Text(_)));
    same(a, b) || !both_text && number(a).is_some_and(|n| number(b) == Some(n))
}

/// A value as any that a foreign key may take for it is spelled, by affinity or by a collation
/// that passes over case or the space around it.
fn loosely(v: &Value) -> String {
    let text = |t: &str| match t.trim().parse::<f64>() {
        Ok(n) => n.to_string(),
        Err(_) => t.trim().to_lowercase(),
    };
    match v {
        Value::Int(n) => (*n as f64).to_string(),
        Value::Real(r) => r.to_string(),
        Value::Text(t) => text(t),
        Value::Blob(b) => text(&String::from_utf8_lossy(b)),
        Value::Null | Value::Ref(_) => String::new(),
    }
}

impl Replica {
    /// The foreign keys synced columns follow by.
    fn follows(&self, cx: &mut Ctx) -> Result<Rc<[Follow]>> {
        if let Some(keys) = &cx.followers.keys {
            return Ok(keys.clone());
        }
        let keys: Rc<[Follow]> = tables::follows(cx.db, &self.registry)?.into();
        Ok(cx.followers.keys.insert(keys).clone())
    }

    /// Whether field `f` holding `now` is as `due` has it.
    fn as_due(&self, db: &Db, c: &Collection, f: &str, now: &Value, due: &Row) -> Result<bool> {
        let due = due.get(f).unwrap_or(&Value::Null);
        Ok(match (self.target_of(c, f), now) {
            (Some(t), Value::Int(local)) => {
                let named = mapping(db, &self.collection(t).name, &tables::minted_key(*local))?;
                named.map_or(Value::Null, |m| Value::Ref(m.gid)) == *due
            }
            _ => alike(now, due),
        })
    }

    /// The rows that a write to `by`, found to change `moved` and to make the rows `made`, takes
    /// off what they are due, or `None` where one could not have it back, so that the write must
    /// wait. Those of `made` that such a row became are no longer among them.
    ///
    /// The last are looked at first: a value followed by many rows whose own changes come a part
    /// at a time is held at each part, and the rows that come last still want it.
    pub(crate) fn carries(
        &self,
        cx: &mut Ctx,
        by: Option<Writer>,
        moved: &[Moved],
        made: &mut Vec<(usize, String)>,
        pinning: bool,
        row_at: impl Fn(&(usize, String)) -> Option<Row>,
    ) -> Result<Option<Vec<Takes>>> {
        let before = |m: &Moved, f: &String| {
            let wrote = m.wrote.and_then(|w| w.get(f));
            wrote.unwrap_or(&m.was[f]).clone()
        };
        let as_meant = |m: &Moved| {
            let as_was = |now: &Row| now.iter().all(|(f, v)| alike(v, &before(m, f)));
            m.now.is_some_and(as_was)
        };
        if moved.iter().all(as_meant) {
            return Ok(Some(Vec::new()));
        }
        let keys = self.follows(cx)?;
        let mut takes = Vec::new();
        if keys.is_empty() {
            return Ok(Some(takes));
        }
        let db = cx.db;
        // What the facts say an entity's row is to hold, `Some(None)` where it shows none, and
        // `None` where they give no answer within limits.
        let (ev, facts) = (self.evaluator(), Facts { db });
        let mut session = ev.session(&facts);
        let mut due_of = |idx: usize, gid: Gid| {
            let target = session.target(&self.collection(idx).name, gid);
            target.ok().map(|t| t.row)
        };
        let stays = cx.followers.stays(by);
        let writer = moved.iter().find(|m| m.wrote.is_some());
        let writer = writer.map(|m| (m.idx, m.key));
        // The collections a row of which was taken to another key, with whether its record shows.
        let mut rekeyed = BTreeMap::new();
        for m in moved.iter().rev() {
            let c = self.collection(m.idx);
            let mine = || keys.iter().filter(|k| k.from == m.idx);
            if mine().next().is_none() {
                continue;
            }
            let keyed = mine().any(|k| k.keyed);
            if m.now.is_none() && keyed {
                rekeyed.entry(m.idx).or_insert(false);
            }
            // What a row given up holds is sent nowhere.
            let Some(mapped) = mapping(db, &c.name, m.key)?.filter(|m| !m.doomed) else {
                continue;
            };
            let mut away = BTreeSet::new();
            let due = match m.now {
                Some(now) => {
                    let fields = mine().flat_map(|k| &k.columns);
                    let fields: BTreeSet<&String> =
                        fields.filter_map(|c| c.field.as_ref()).collect();
                    let carried = |f: &&String| !alike(&now[*f], &before(m, f));
                    let fields: Vec<&String> = fields.into_iter().filter(carried).collect();
                    if fields.is_empty() {
                        continue;
                    }
                    let Some(due) = due_of(m.idx, mapped.gid) else {
                        return Ok(None);
                    };
                    let Some(due) = due else { continue };
                    for f in fields {
                        // What it holds is not what the facts do, and nothing else would tell.
                        if pinning
                            && !db
                                .query(
                                    "SELECT 1 FROM main.fongo_pins
                                      WHERE collection = ?1 AND key = ?2 AND field = ?3",
                                    &[
                                        Value::Text(c.name.clone()),
                                        Value::Text(m.key.into()),
                                        Value::Text(f.clone()),
                                    ],
                                )?
                                .is_empty()
                        {
                            return Ok(None);
                        }
                        if !self.as_due(db, c, f, &now[f], &due)? {
                            away.insert(f.clone());
                        }
                    }
                    if away.is_empty() {
                        continue;
                    }
                    due
                }
                None if keyed => {
                    let Some(due) = due_of(m.idx, mapped.gid) else {
                        return Ok(None);
                    };
                    let Some(due) = due else { continue };
                    if matches!(c.key, Key::Minted { .. }) {
                        return Ok(None);
                    }
                    rekeyed.insert(m.idx, true);
                    due
                }
                None => continue,
            };
            if stays {
                return Ok(None);
            }
            for key in mine() {
                let of = |c: &tables::Column| c.field.as_ref().is_some_and(|f| away.contains(f));
                let concerned = m.now.is_none() || key.columns.iter().any(of);
                if concerned && !self.may_name(cx, (&keys, key), &due, writer)? {
                    return Ok(None);
                }
            }
            takes.push(Takes {
                idx: m.idx,
                key: if m.now.is_some() { m.to } else { m.key }.to_string(),
                gid: mapped.gid,
                fields: away,
                stands: None,
                goes: false,
            });
        }
        // A row at a key it was taken to stands for the record of that key, where there is one:
        // it is no record this replica made.
        let mut others = Vec::new();
        for at in std::mem::take(made) {
            let Some(&shows) = rekeyed.get(&at.0) else {
                others.push(at);
                continue;
            };
            let c = self.collection(at.0);
            let (Key::Natural { fields }, Some(row)) = (&c.key, row_at(&at)) else {
                return Ok(None);
            };
            let values: Vec<Value> = fields.iter().map(|f| row[f].clone()).collect();
            let gid = self.key_gid(db, c, fields, &values)?;
            let Some(due) = due_of(at.0, gid) else {
                return Ok(None);
            };
            let mut away = BTreeSet::new();
            for (f, now) in &row {
                if due.is_none() || !self.as_due(db, c, f, now, due.as_ref().unwrap_or(&row))? {
                    away.insert(f.clone());
                }
            }
            // A row of a record deleted may go from the key it is taken to, as it was to go from
            // its own. One of a record that shows may have columns that are not synced, which
            // would go with it, or stay with another record where that one holds other values.
            let lost = match due {
                Some(_) => {
                    away.iter().any(|f| fields.contains(f))
                        || shows && !away.is_empty() && tables::keeps_unsynced(db, c)?
                }
                None => shows,
            };
            if lost || stays && !away.is_empty() || !rows_of(db, &c.name, gid)?.is_empty() {
                return Ok(None);
            }
            takes.push(Takes {
                idx: at.0,
                key: at.1,
                gid,
                fields: away,
                goes: due.is_none(),
                stands: Some(row),
            });
        }
        *made = others;
        db.check()?;
        Ok(Some(takes))
    }

    /// Whether a row due `due` may come to name a row by `key`, once the write to the row
    /// `writer` is made: one that holds the value, or that the plan has come to. It may say so
    /// where none will, never the reverse.
    fn may_name(
        &self,
        cx: &Ctx,
        (keys, key): (&[Follow], &Follow),
        due: &Row,
        writer: Option<(usize, &str)>,
    ) -> Result<bool> {
        let db = cx.db;
        let (c, mut params, mut on) = (self.collection(key.from), Vec::new(), Vec::new());
        if let Some((idx, at)) = writer.filter(|(idx, _)| key.to == Some(*idx)) {
            let c = self.collection(idx);
            params = tables::key_params(db, c, at)?;
            on.push(format!("NOT ({})", where_key(c)));
        }
        let mut comes = true;
        for column in &key.columns {
            let Some(f) = &column.field else {
                return Ok(true);
            };
            let value = match due.get(f) {
                None | Some(Value::Null) => return Ok(true),
                Some(Value::Ref(g)) => {
                    let Some(t) = self.target_of(c, f) else {
                        return Ok(true);
                    };
                    let rows = rows_of(db, &self.collection(t).name, *g)?;
                    let Some(local) = rows.first().and_then(|(key, _)| local_of(key)) else {
                        return Ok(true);
                    };
                    Value::Int(local)
                }
                Some(v) => {
                    if let (Some(to), Some(names)) = (key.to, &column.names) {
                        let coming = cx.followers.coming(keys);
                        comes &= coming.contains(&(to, names.clone(), loosely(v)));
                    }
                    v.clone()
                }
            };
            params.push(value);
            on.push(format!("{} = ?{}", quoted(&column.to), params.len()));
        }
        if comes {
            return Ok(true);
        }
        let sql = format!(
            "SELECT 1 FROM {} WHERE {} LIMIT 1",
            main_table(&key.parent),
            on.join(" AND ")
        );
        Ok(!db.query(&sql, &params)?.is_empty())
    }

    /// Notes that a write to `by` was made: the fields it put in its own row, taken from one key
    /// to another, and the rows it took off what they are due.
    pub(crate) fn note_carried(
        &self,
        cx: &mut Ctx,
        by: Option<Writer>,
        own: Option<(usize, &str, &str, &Row)>,
        takes: Vec<Takes>,
    ) -> Result<()> {
        if let Some((idx, from, to, fields)) = own {
            cx.followers.wrote(idx, from, to, fields);
        }
        for row in takes {
            if let Some(stands) = &row.stands {
                let mut image = stands.clone();
                for f in &row.fields {
                    crate::image::mark_stray(&mut image, f);
                }
                cx.db.exec(
                    "INSERT OR REPLACE INTO main.fongo_ids (collection, key, gid, local, image, doomed)
                     VALUES (?1, ?2, ?3, NULL, ?4, 0)",
                    &[
                        Value::Text(self.collection(row.idx).name.clone()),
                        Value::Text(row.key.clone()),
                        Value::Ref(row.gid),
                        Value::Blob(crate::image::encode(&image)),
                    ],
                )?;
                cx.touch(row.idx, &row.key, row.gid, false);
            }
            let known = cx.followers.carried.0.entry((row.idx, row.key));
            let known = known.or_insert_with(|| Carried {
                gid: row.gid,
                fields: BTreeSet::new(),
                goes: false,
                by: BTreeSet::new(),
            });
            known.gid = row.gid;
            known.goes = row.goes;
            known.fields.extend(row.fields);
            known.by.extend(by);
        }
        Ok(())
    }

    /// The rows carried off what they are due that do not have it back, each entity with the rows
    /// whose writes did it.
    pub(crate) fn astray(&self, cx: &mut Ctx) -> Result<Astray> {
        let db = cx.db;
        if cx.followers.carried.0.is_empty() {
            return Ok(Vec::new());
        }
        let (ev, facts) = (self.evaluator(), Facts { db });
        let mut session = ev.session(&facts);
        let mut astray = Vec::new();
        for ((idx, key), row) in std::mem::take(&mut cx.followers.carried.0) {
            let c = self.collection(idx);
            let there = mapping(db, &c.name, &key)?.filter(|m| m.gid == row.gid);
            if row.goes {
                if there.is_some() {
                    astray.push(((idx, row.gid), row.by.clone()));
                    cx.followers.carried.0.insert((idx, key), row);
                }
                continue;
            }
            let Some(due) = session.target(&c.name, row.gid).ok().and_then(|t| t.row) else {
                continue;
            };
            let back = match there.filter(|m| !m.doomed) {
                Some(m) => {
                    let mut back = true;
                    for f in &row.fields {
                        let now = m.image.get(f).unwrap_or(&Value::Null);
                        back &= self.as_due(db, c, f, now, &due)?;
                    }
                    back
                }
                None => !rows_of(db, &c.name, row.gid)?.is_empty(),
            };
            if !back {
                astray.push(((idx, row.gid), row.by.clone()));
                cx.followers.carried.0.insert((idx, key), row);
            }
        }
        db.check()?;
        Ok(astray)
    }

    /// Brings every row of `set`'s entities to its target.
    ///
    /// Where a write carried a synced row off the value it is due and the row does not have it
    /// back, all of it is undone and made again with the rows whose writes did so staying as they
    /// are, unless they carry nothing off. At most [`RETRY_ROUNDS`] tries end so: in the one after
    /// them no write may carry any row off its value, and none is undone for it.
    pub(crate) fn settle(&self, cx: &mut Ctx, set: BTreeSet<(String, Gid)>) -> Result<()> {
        let db = cx.db;
        if !db.watching() {
            return self.settle_once(cx, set).map(drop);
        }
        let made = cx.made.clone();
        for tried in 1.. {
            let saved = cx.save();
            db.exec("SAVEPOINT fongo_followed", &[])?;
            let astray = self.settle_once(cx, set.clone())?;
            cx.followers.carried = Standing::default();
            if astray.is_empty() || cx.followers.all_still {
                db.exec("RELEASE fongo_followed", &[])?;
                break;
            }
            db.exec("ROLLBACK TO fongo_followed", &[])?;
            db.exec("RELEASE fongo_followed", &[])?;
            // What it looked at may have decided which rows stay.
            let watch = cx.watch.take();
            cx.restore(saved);
            cx.watch = watch;
            cx.made = made.clone();
            let known = cx.followers.still.len();
            let by = astray.into_iter().flat_map(|(_, by)| by);
            cx.followers.still.extend(by);
            cx.followers.all_still = tried == RETRY_ROUNDS || cx.followers.still.len() == known;
        }
        cx.followers.still.clear();
        cx.followers.all_still = false;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_value_is_alike_only_what_affinity_makes_of_it() {
        let text = |t: &str| Value::Text(t.into());
        assert!(alike(&text("5"), &Value::Int(5)));
        assert!(alike(&Value::Real(5.0), &Value::Int(5)));
        assert!(!alike(&text("05"), &text("5")));
        assert!(!alike(&text("X"), &text("x")));
        assert!(!alike(&Value::Null, &text("")));
        assert_eq!(loosely(&text(" X")), loosely(&text("x")));
        assert_eq!(loosely(&text("05")), loosely(&Value::Int(5)));
        assert_eq!(loosely(&Value::Blob(b"x".to_vec())), loosely(&text("x")));
    }
}
