//! Where local writes stand, for an application that times its syncs by them: a [`Mark`] in the
//! count of writes, and the writes made after one that no collect has taken or held back.

use std::cmp::Ordering;

use fongo_sync_core::Value;
use sqlx::SqliteConnection;

use crate::collect::Place;
use crate::db::{Db, as_gid};
use crate::error::{Error, Result};
use crate::replica::{Replica, meta_get, with_db};
use crate::store::{EXAMINED, WRITTEN, as_clock, state};

/// A point in a database's count of local writes, from [`Replica::mark`], to ask later which
/// writes came after it ([`Replica::unsent_since`]).
///
/// It holds the database's `node`, made by its first install and gone with
/// [`Replica::uninstall`], and `written`, the number of the last write counted when it was taken,
/// which only grows. Both survive restarts, so an application may store the two and build the
/// mark again from them. Of two marks of one node, the later has the greater `written`; a mark
/// of another node, as after an uninstall and a fresh install, compares with none.
///
/// A database put back from a copy older than a mark counts from lower down, and so may one that
/// lost its count, which counts on past the rows still marked and the writes collects looked at: a
/// mark past the count is taken for none, as a mark of another node is. That holds only until the
/// count reaches the mark again. When it does, [`Replica::unsent_since`] answers a false `None`,
/// though a collect would take the writes made since the copy, and after that it leaves those
/// writes out, counting only the ones past the mark.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Mark {
    pub node: [u8; 16],
    pub written: i64,
}

/// Capture timestamps of uncollected writes, in milliseconds since the
/// Unix epoch. The clock can move backwards between writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct WriteTimes {
    /// Earliest timestamp among the writes since the starting mark.
    pub first: i64,
    /// Latest timestamp among the same writes.
    pub last: i64,
    /// Latest timestamp among those also counted after the observation mark.
    pub latest_new: Option<i64>,
}

impl PartialOrd for Mark {
    fn partial_cmp(&self, other: &Mark) -> Option<Ordering> {
        (self.node == other.node).then(|| self.written.cmp(&other.written))
    }
}

/// The number of the last write counted; 0 where none is, or the count is not an integer.
pub(crate) fn written(db: &Db) -> Result<i64> {
    Ok(match meta_get(db, WRITTEN)? {
        Some(Value::Int(n)) => n,
        _ => 0,
    })
}

/// The number of the last write through which collects have looked at every mark; 0 where it
/// is past `written`, as after the count was lost.
fn examined(db: &Db, written: i64) -> Result<i64> {
    Ok(match meta_get(db, EXAMINED)? {
        Some(Value::Int(n)) if n <= written => n,
        _ => 0,
    })
}

/// Records that a collect looks at every row marked up to `through`, or at every row marked with
/// `None`, in its transaction: before it marks any row itself, which takes a later number.
pub(crate) fn examining(db: &Db, through: Option<&Place>) -> Result<()> {
    let to = match through {
        None => written(db)?,
        // A step's place is the last of the rows that share its number (`Replica::closed`).
        Some((seq, _, _)) => *seq,
    };
    db.exec(
        "INSERT INTO main.fongo_meta (key, value) VALUES (?1, ?2)
         ON CONFLICT (key) DO UPDATE SET value = excluded.value
            WHERE NOT (typeof(value) = 'integer' AND value >= excluded.value)",
        &[Value::Text(EXAMINED.into()), Value::Int(to)],
    )?;
    Ok(())
}

impl Replica {
    /// A [`Mark`] of every local write counted so far, such as an application takes as a sync
    /// starts. A read that writes nothing; it refuses tables of another layout as every call
    /// does.
    pub async fn mark(&self, conn: &mut SqliteConnection) -> Result<Mark> {
        with_db(conn, |db| {
            db.reading(|db| {
                state(db)?.current()?;
                current_mark(db)
            })
        })
        .await
    }

    /// The last write through which collection has examined every edit,
    /// including rows held back. If this is at least the mark taken when
    /// a sync started, SQLite itself excludes all those edits from
    /// [`Self::unsent_since`] even when asked from a count of zero.
    pub async fn examined_mark(&self, conn: &mut SqliteConnection) -> Result<Mark> {
        with_db(conn, |db| {
            db.reading(|db| {
                state(db)?.current()?;
                let mut mark = current_mark(db)?;
                mark.written = examined(db, mark.written)?;
                Ok(mark)
            })
        })
        .await
    }

    /// When the capture triggers stamped the first and the last of the local writes counted after
    /// `since` that no collect has taken, in milliseconds since the Unix epoch; `None` when there
    /// are none. What a collect took and no acknowledgement has cleared yet is
    /// [`Replica::undelivered`].
    ///
    /// A row a collect held back is left out until the application writes it again, whatever
    /// the mark: a row that cannot be sent as written ([`crate::Unsendable`]) or whose change is
    /// too large to send ([`crate::TooLarge`]), a row waiting behind one of those or on a row it
    /// names, a row held beside its twin, a found row a first install could not adopt yet, and a
    /// row of a collection the registry collecting lacks, left to one that has it.
    /// Writing the row again counts as a new write. Rows a first install found are not writes
    /// until a collect takes them, and a mark of another node (an uninstall since it was taken),
    /// or past the count ([`Mark`]), counts every write since the install. A mark taken as a
    /// sync starts leaves nothing out once that sync's collect has run, which took every write
    /// counted before the mark but those held back: asked then, it answers as an earlier mark
    /// would. A read that writes nothing.
    pub async fn unsent_since(
        &self,
        conn: &mut SqliteConnection,
        since: &Mark,
    ) -> Result<Option<(i64, i64)>> {
        Ok(self.unsent_since_with_mark(conn, since).await?.1)
    }

    /// Returns the current write mark and [`Self::unsent_since`] from the same
    /// SQLite snapshot. If the current mark is less than `since`, discard the
    /// saved mark before the restored database can count back up to it. The
    /// current mark includes uncollected writes and should not replace `since`
    /// until a sync starts.
    pub async fn unsent_since_with_mark(
        &self,
        conn: &mut SqliteConnection,
        since: &Mark,
    ) -> Result<(Mark, Option<(i64, i64)>)> {
        let (mark, times) = self.unsent_since_observed(conn, since, since).await?;
        Ok((mark, times.map(|t| (t.first, t.last))))
    }

    /// Like [`Self::unsent_since_with_mark`], also identifying edits counted
    /// after `observed`, the mark from an earlier check. Read both sets of
    /// timestamps and the current mark in one snapshot. This distinguishes
    /// newer edits even when an earlier edit has the largest timestamp.
    /// A mark from another node or ahead of the current count excludes
    /// nothing. Both marks still exclude writes examined by collection.
    pub async fn unsent_since_observed(
        &self,
        conn: &mut SqliteConnection,
        since: &Mark,
        observed: &Mark,
    ) -> Result<(Mark, Option<WriteTimes>)> {
        with_db(conn, |db| {
            db.reading(|db| {
                state(db)?.current()?;
                let current = current_mark(db)?;
                let start = after(current, since).max(examined(db, current.written)?);
                let seen = after(current, observed);
                // Only compute a third aggregate if the observation splits
                // the range. Ordinary unsent_since calls keep their query.
                let rows = if start < seen && seen < current.written {
                    db.query(
                        "SELECT min(at), max(at), max(CASE WHEN seq > ?2 THEN at END)
                         FROM main.fongo_dirty WHERE seq > ?1",
                        &[Value::Int(start), Value::Int(seen)],
                    )?
                } else {
                    db.query(
                        "SELECT min(at), max(at) FROM main.fongo_dirty WHERE seq > ?1",
                        &[Value::Int(start)],
                    )?
                };
                let times = match rows.first().map(Vec::as_slice) {
                    Some([Value::Int(first), Value::Int(last), rest @ ..]) => Some(WriteTimes {
                        first: *first,
                        last: *last,
                        latest_new: match rest {
                            [Value::Int(new)] => Some(*new),
                            [] if seen <= start => Some(*last),
                            _ => None,
                        },
                    }),
                    _ => None,
                };
                Ok((current, times))
            })
        })
        .await
    }

    /// When the clock read at the first and at the last change in the outbox
    /// ([`Replica::outbox`]) not yet acknowledged ([`Replica::acknowledge`]), in milliseconds
    /// since the Unix epoch; `None` when every change is. A change's clock is no earlier than the
    /// write it took, and 0 for a row a first install found, which takes the oldest clock.
    ///
    /// A sync that succeeds may leave changes here, as while the log is still being hashed, and
    /// sends them in the syncs after it. So these count toward a sync being due only after a sync
    /// failed, under its back-off: counted after one that succeeded, they would make a sync due at
    /// once, again and again. A read that writes nothing.
    pub async fn undelivered(&self, conn: &mut SqliteConnection) -> Result<Option<(i64, i64)>> {
        with_db(conn, |db| {
            db.reading(|db| {
                state(db)?.current()?;
                let rows = db.query("SELECT min(clock), max(clock) FROM main.fongo_outbox", &[])?;
                let Some([first @ Value::Text(_), last @ Value::Text(_)]) =
                    rows.first().map(|r| [&r[0], &r[1]])
                else {
                    return Ok(None);
                };
                let wall = |clock| as_clock(clock).map(|c| c.wall_ms as i64);
                Ok(Some((wall(first)?, wall(last)?)))
            })
        })
        .await
    }

    /// Stamps every local write counted after `since` as made when the clock read `at`, in
    /// milliseconds since the Unix epoch, as a test places writes in time, and answers how many
    /// rows it stamped. The capture triggers stamp each write with the wall clock in SQL, in the
    /// application's own statement, so no clock the kernel holds can reach them. Only with the
    /// `testing` feature.
    #[cfg(feature = "testing")]
    pub async fn date_writes(
        &self,
        conn: &mut SqliteConnection,
        since: &Mark,
        at: i64,
    ) -> Result<u64> {
        self.with_db(conn, |db| {
            db.atomically_writing(|db| {
                state(db)?.current()?;
                let after = after(current_mark(db)?, since);
                db.exec(
                    "UPDATE main.fongo_dirty SET at = ?1 WHERE seq > ?2",
                    &[Value::Int(at), Value::Int(after)],
                )
            })
        })
        .await
    }
}

fn current_mark(db: &Db) -> Result<Mark> {
    let node = match meta_get(db, "node")? {
        Some(node) => as_gid(&node)?.0,
        None => return Err(Error::Corrupt("the replica records no node".into())),
    };
    Ok(Mark {
        node,
        written: written(db)?,
    })
}

/// The number writes counted after `since` are past: its own on this node, and 0 on another or
/// where it is past the count; never below 0, so that rows a first install found are not
/// counted.
fn after(current: Mark, since: &Mark) -> i64 {
    if *since <= current {
        since.written.max(0)
    } else {
        0
    }
}
