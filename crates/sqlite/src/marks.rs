//! Where local writes stand, for an application that times its syncs by them: a [`Mark`] in the
//! count of writes, and the writes made after one that no collect has taken or held back.

use std::cmp::Ordering;

use fongo_sync_core::Value;
use sqlx::SqliteConnection;

use crate::collect::Place;
use crate::db::{Db, as_gid};
use crate::error::{Error, Result};
use crate::replica::{Replica, meta_get, with_db};
use crate::store::{EXAMINED, WRITTEN, state};

/// A point in a database's count of local writes, from [`Replica::mark`], to ask later which
/// writes came after it ([`Replica::unsent_since`]).
///
/// It holds the database's `node`, made by its first install and gone with
/// [`Replica::uninstall`], and `written`, the number of the last write counted when it was taken,
/// which only grows. Both survive restarts, so an application may store the two and build the
/// mark again from them. Of two marks of one node, the later has the greater `written`; a mark
/// of another node, as after an uninstall and a fresh install, compares with none.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Mark {
    pub node: [u8; 16],
    pub written: i64,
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

/// The number of the last write through which collects have looked at every mark.
fn examined(db: &Db) -> Result<i64> {
    Ok(match meta_get(db, EXAMINED)? {
        Some(Value::Int(n)) => n,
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
        "INSERT INTO fongo_meta (key, value) VALUES (?1, ?2)
         ON CONFLICT (key) DO UPDATE SET value = CASE
            WHEN typeof(value) = 'integer' AND value >= excluded.value THEN value
            ELSE excluded.value END",
        &[Value::Text(EXAMINED.into()), Value::Int(to)],
    )?;
    Ok(())
}

/// Lowers the record of the writes collects looked at to the count of writes where it is past
/// it, so that no write counted from now on reads as looked at: for an install, after it puts
/// the count past every mark.
pub(crate) fn examined_within_count(db: &Db) -> Result<()> {
    db.exec(
        "UPDATE fongo_meta SET value = (SELECT value FROM fongo_meta WHERE key = ?2)
          WHERE key = ?1 AND typeof(value) = 'integer'
            AND value > (SELECT value FROM fongo_meta WHERE key = ?2)",
        &[Value::Text(EXAMINED.into()), Value::Text(WRITTEN.into())],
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
                Ok(Mark {
                    node: node(db)?,
                    written: written(db)?,
                })
            })
        })
        .await
    }

    /// When the clock read at the first and at the last of the local writes counted after
    /// `since` that no collect has taken, in milliseconds since the Unix epoch, as the capture
    /// triggers stamp them; `None` when there are none. A sync's collect takes them.
    ///
    /// A row a collect held back is left out until the application writes it again, whatever
    /// the mark: a row that cannot be sent as written ([`crate::Unsendable`]) or whose change is
    /// too large to send ([`crate::TooLarge`]), a row waiting behind one of those or on a row it
    /// names, a row held beside its twin, and a found row a first install could not adopt yet.
    /// Writing the row again counts as a new write. Rows a first install found are not writes,
    /// and a mark of another node (an uninstall since it was taken) counts every write since
    /// the install. A read that writes nothing.
    pub async fn unsent_since(
        &self,
        conn: &mut SqliteConnection,
        since: &Mark,
    ) -> Result<Option<(i64, i64)>> {
        with_db(conn, |db| {
            db.reading(|db| {
                state(db)?.current()?;
                let after = after(db, since)?.max(examined(db)?);
                let rows = db.query(
                    "SELECT min(at), max(at) FROM fongo_dirty WHERE seq > ?1",
                    &[Value::Int(after)],
                )?;
                match rows.first().map(|r| (&r[0], &r[1])) {
                    Some((Value::Int(first), Value::Int(last))) => Ok(Some((*first, *last))),
                    _ => Ok(None),
                }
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
        with_db(conn, |db| {
            db.atomically_writing(|db| {
                state(db)?.current()?;
                let after = after(db, since)?;
                db.exec(
                    "UPDATE fongo_dirty SET at = ?1 WHERE seq > ?2",
                    &[Value::Int(at), Value::Int(after)],
                )
            })
        })
        .await
    }
}

fn node(db: &Db) -> Result<[u8; 16]> {
    match meta_get(db, "node")? {
        Some(node) => Ok(as_gid(&node)?.0),
        None => Err(Error::Corrupt("the replica records no node".into())),
    }
}

/// The number writes counted after `since` are past: its own on this node, 0 on another, and
/// never below 0, so that rows a first install found are not counted.
fn after(db: &Db, since: &Mark) -> Result<i64> {
    let on_node = since.node == node(db)?;
    Ok(if on_node { since.written.max(0) } else { 0 })
}
