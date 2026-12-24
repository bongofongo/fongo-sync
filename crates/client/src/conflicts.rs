//! Conflicts a sync that keeps them found and no sync has returned yet: every [`crate::sync`],
//! and a [`crate::sync_with`] whose [`crate::Apply::keeps_conflicts`] says so. Each apply's
//! conflicts are written in the transaction of that apply, so a sync that fails after its pull, as
//! when its send fails, keeps them for the next sync that returns `Ok`, which reports them before
//! its own and then forgets them. A set conflict is kept as the conflicts of its fields that
//! report conflicts, each on its own; the sync that found it reports it whole, from memory.

use std::collections::BTreeMap;

use fongo_sync_protocol::LibraryId;
use fongo_sync_sqlite::core::{Gid, Value};
use fongo_sync_sqlite::{Conflict, Registry, SetConflict};
use sqlx::{Row, SqliteConnection};

use crate::error::Error;
use crate::state::corrupt;

/// A value as one tag byte and its bytes: integers and reals as eight big-endian bytes, text as
/// UTF-8, a reference as its 16-byte id.
fn encode(value: &Value) -> Vec<u8> {
    let (tag, bytes): (u8, &[u8]) = match value {
        Value::Null => (0, &[]),
        Value::Int(n) => (1, &n.to_be_bytes()),
        Value::Real(r) => (2, &r.to_bits().to_be_bytes()),
        Value::Text(t) => (3, t.as_bytes()),
        Value::Blob(b) => (4, b),
        Value::Ref(gid) => (5, &gid.0),
    };
    let mut out = Vec::with_capacity(1 + bytes.len());
    out.push(tag);
    out.extend_from_slice(bytes);
    out
}

fn decode(bytes: &[u8]) -> Result<Value, Error> {
    let bad = || corrupt("a kept conflict's value does not decode");
    let (&tag, rest) = bytes.split_first().ok_or_else(bad)?;
    let eight = || <[u8; 8]>::try_from(rest).map_err(|_| bad());
    Ok(match tag {
        0 if rest.is_empty() => Value::Null,
        1 => Value::Int(i64::from_be_bytes(eight()?)),
        2 => Value::Real(f64::from_bits(u64::from_be_bytes(eight()?))),
        3 => Value::Text(String::from_utf8(rest.to_vec()).map_err(|_| bad())?),
        4 => Value::Blob(rest.to_vec()),
        5 => Value::Ref(Gid(<[u8; 16]>::try_from(rest).map_err(|_| bad())?)),
        _ => return Err(bad()),
    })
}

/// Keeps what one apply found, after every conflict kept before, in the caller's transaction:
/// each conflict, and of each set conflict each field that reports conflicts, as a conflict of
/// its own. Returns the batch ID so the current sync can report this
/// apply from memory with its sets intact.
pub(crate) async fn keep(
    conn: &mut SqliteConnection,
    library: LibraryId,
    conflicts: &[Conflict],
    set_conflicts: &[SetConflict],
    registry: &Registry,
) -> Result<Option<i64>, Error> {
    let reports = |collection: &str, field: &str| {
        registry
            .collections()
            .iter()
            .find(|c| c.name == collection)
            .and_then(|c| c.fields.iter().find(|f| f.name == field))
            .is_some_and(|f| f.reports_conflicts)
    };
    // Borrow the values until each insert so a large set never needs a
    // second owned copy of all of its fields.
    let single = conflicts.iter().map(|c| {
        (
            &c.collection,
            &c.gid,
            &c.key,
            &c.field,
            &c.base,
            &c.local,
            &c.remote,
            c.remote_won,
        )
    });
    let grouped = set_conflicts.iter().flat_map(|s| {
        s.fields
            .iter()
            .filter(|f| reports(&s.collection, &f.field))
            .map(|f| {
                (
                    &s.collection,
                    &s.gid,
                    &s.key,
                    &f.field,
                    &f.base,
                    &f.local,
                    &f.remote,
                    s.remote_won,
                )
            })
    });
    // Finish the borrowing iterator before the first await so the sync
    // future remains Send. Only references and the winner flag are copied.
    let entries: Vec<_> = single.chain(grouped).collect();
    let mut batch: Option<i64> = None;
    for (collection, gid, key, field, base, local, remote, remote_won) in entries {
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO main.fongo_client_conflicts
                (library, batch, collection, gid, key, field, base, local, remote, remote_won)
             VALUES (?1, coalesce(?2, (SELECT coalesce(max(seq), 0) + 1 FROM main.sqlite_sequence
                                        WHERE name = 'fongo_client_conflicts'), 1),
                     ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
             RETURNING id",
        )
        .bind(&library.0[..])
        .bind(batch)
        .bind(collection)
        .bind(&gid.0[..])
        .bind(key.as_deref())
        .bind(field)
        .bind(base.as_ref().map(encode))
        .bind(encode(local))
        .bind(encode(remote))
        .bind(remote_won)
        .fetch_one(&mut *conn)
        .await?;
        batch.get_or_insert(id);
    }
    Ok(batch)
}

pub(crate) type Batch = (Vec<Conflict>, Vec<SetConflict>);
pub(crate) type Batches = BTreeMap<i64, Batch>;

/// Merge the current sync's whole batches with saved field reports in
/// commit order. Another sync can add a batch between two of ours.
pub(crate) async fn pending(
    conn: &mut SqliteConnection,
    library: LibraryId,
    mut current: Batches,
) -> Result<(Batches, Option<i64>), Error> {
    // Keep the high water mark and the reports in one SQLite snapshot.
    // The final aggregate includes skipped batches, even when all the
    // conflicts are already in memory. Stream only the remaining payloads.
    // Bind all batch IDs as one blob so neither SQL length nor variable
    // count grows with the backlog. Big-endian bytes give the same hex
    // digits as SQLite's integer formatter, including above 2^53.
    let skip: Vec<u8> = current.keys().flat_map(|id| id.to_be_bytes()).collect();
    let mut rows = sqlx::query(
        "WITH RECURSIVE offsets(i) AS (
             SELECT 1 WHERE length(?2) > 0
             UNION ALL SELECT i + 8 FROM offsets WHERE i + 8 <= length(?2)
         )
         SELECT batch, collection, gid, key, field, base, local, remote, remote_won, id
           FROM main.fongo_client_conflicts
          WHERE library = ?1 AND (
              length(?2) = 0 OR batch > id OR typeof(batch) <> 'integer'
              OR printf('%016X', batch) NOT IN (SELECT hex(substr(?2, i, 8)) FROM offsets)
          )
          UNION ALL
         SELECT NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, max(id)
           FROM main.fongo_client_conflicts WHERE library = ?1
          ORDER BY id",
    )
    .bind(&library.0[..])
    .bind(skip)
    .fetch(conn);
    let mut through = None;
    while let Some(row) = std::future::poll_fn(|cx| rows.as_mut().poll_next(cx)).await {
        let r = row?;
        let Some(batch) = r.try_get::<Option<i64>, _>(0)? else {
            through = r.try_get(9)?;
            continue;
        };
        // A batch starts with its first row. In particular, an older row
        // cannot belong to an in-memory batch that started after it.
        if batch <= 0 || batch > r.try_get::<i64, _>(9)? {
            return Err(corrupt("a kept conflict has an invalid batch id"));
        }
        let gid: &[u8] = r.try_get(2)?;
        let base: Option<&[u8]> = r.try_get(5)?;
        let conflict = Conflict {
            collection: r.try_get(1)?,
            gid: Gid(<[u8; 16]>::try_from(gid)
                .map_err(|_| corrupt("a kept conflict's gid is not 16 bytes"))?),
            key: r.try_get(3)?,
            field: r.try_get(4)?,
            base: base.map(decode).transpose()?,
            local: decode(r.try_get(6)?)?,
            remote: decode(r.try_get(7)?)?,
            remote_won: match r.try_get::<i64, _>(8)? {
                0 => false,
                1 => true,
                _ => return Err(corrupt("a kept conflict has an invalid winner")),
            },
        };
        current.entry(batch).or_default().0.push(conflict);
    }
    Ok((current, through))
}

/// Forgets the conflicts kept through the one with id `through`, which a sync has returned; those
/// kept since have greater ids and stay.
pub(crate) async fn forget(
    conn: &mut SqliteConnection,
    library: LibraryId,
    through: i64,
) -> Result<(), Error> {
    sqlx::query("DELETE FROM main.fongo_client_conflicts WHERE library = ? AND id <= ?")
        .bind(&library.0[..])
        .bind(through)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_value_comes_back_as_it_was_kept() {
        for value in [
            Value::Null,
            Value::Int(-7),
            Value::Real(-0.5),
            Value::Real(f64::INFINITY),
            Value::Text("Middlemarch".into()),
            Value::Text(String::new()),
            Value::Blob(vec![0, 1, 2]),
            Value::Ref(Gid([9; 16])),
        ] {
            assert_eq!(decode(&encode(&value)).unwrap(), value);
        }
        for bad in [&[][..], &[0, 1], &[1, 0], &[3, 0xff], &[5, 1], &[6]] {
            assert!(decode(bad).is_err(), "{bad:?}");
        }
    }

    /// Batch IDs can span the full SQLite integer range. Their count
    /// must not grow the SQL statement or consume one variable per ID.
    #[tokio::test]
    async fn many_interleaved_batches_fit_a_small_statement_limit() {
        use libsqlite3_sys as ffi;
        use sqlx::Connection;
        let mut conn = SqliteConnection::connect(":memory:").await.unwrap();
        sqlx::query(crate::state::CONFLICTS)
            .execute(&mut conn)
            .await
            .unwrap();
        let library = LibraryId([7; 16]);
        let first = i64::MAX - 4095;
        sqlx::query(
            "WITH RECURSIVE ids(i) AS (
                 VALUES(?1) UNION ALL SELECT i + 1 FROM ids WHERE i < ?2
             )
             INSERT INTO main.fongo_client_conflicts
                (id, library, batch, collection, gid, field, local, remote, remote_won)
             SELECT i, ?3, i, 'books', zeroblob(16), 'title', x'00', x'00', 0 FROM ids",
        )
        .bind(first)
        .bind(i64::MAX)
        .bind(&library.0[..])
        .execute(&mut conn)
        .await
        .unwrap();
        {
            let mut handle = conn.lock_handle().await.unwrap();
            // SAFETY: this test owns the open connection and holds its handle lock.
            unsafe {
                let db = handle.as_raw_handle().as_ptr();
                ffi::sqlite3_limit(db, ffi::SQLITE_LIMIT_SQL_LENGTH, 2048);
                ffi::sqlite3_limit(db, ffi::SQLITE_LIMIT_VARIABLE_NUMBER, 8);
            }
        }
        let current = (first..=i64::MAX)
            .filter(|id| id % 2 == 1)
            .map(|id| (id, Batch::default()))
            .collect();
        let (reports, through) = pending(&mut conn, library, current).await.unwrap();
        assert_eq!(through, Some(i64::MAX));
        assert_eq!(reports.len(), 4096);
        for (id, (fields, _)) in reports {
            assert_eq!(fields.len(), usize::from(id % 2 == 0), "{id}");
        }
    }

    /// A sync can already hold the largest batch in memory. Its last
    /// saved field still determines how far to forget this library.
    #[tokio::test]
    async fn a_large_current_batch_still_advances_the_forget_boundary() {
        use sqlx::Connection;
        let mut conn = SqliteConnection::connect(":memory:").await.unwrap();
        sqlx::query(crate::state::CONFLICTS)
            .execute(&mut conn)
            .await
            .unwrap();
        let lib = LibraryId([1; 16]);
        let insert = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < ?1)
            INSERT INTO fongo_client_conflicts
            (library, batch, collection, gid, field, local, remote, remote_won)
            SELECT ?2, ?3, 'books', zeroblob(16), 'title', x'00', ?4, 1 FROM n";
        let rows = 256;
        for (count, library, batch, size) in [
            (2, lib, 1, 0),
            (rows, lib, 3, 16384),
            (1, LibraryId([2; 16]), rows + 3, 0),
        ] {
            let blob = encode(&Value::Blob(vec![7; size]));
            sqlx::query(insert)
                .bind(count)
                .bind(&library.0[..])
                .bind(batch)
                .bind(blob)
                .execute(&mut conn)
                .await
                .unwrap();
        }
        // Damage that points to the current batch must not make the
        // older row disappear from the read and then be forgotten.
        sqlx::query("UPDATE main.fongo_client_conflicts SET batch = 3 WHERE id = 2")
            .execute(&mut conn)
            .await
            .unwrap();
        let current = Batches::from([(3, Batch::default())]);
        assert!(pending(&mut conn, lib, current.clone()).await.is_err());
        sqlx::query("UPDATE main.fongo_client_conflicts SET batch = 1 WHERE id = 2")
            .execute(&mut conn)
            .await
            .unwrap();
        let (reports, through) = pending(&mut conn, lib, current).await.unwrap();
        assert_eq!(through, Some(rows + 2));
        assert_eq!(reports.len(), 2);
        assert_eq!(reports[&1].0.len(), 2);
        assert!(reports[&3].0.is_empty());
        forget(&mut conn, lib, through.unwrap()).await.unwrap();
        let (empty, through) = pending(&mut conn, lib, Batches::new()).await.unwrap();
        assert!(empty.is_empty());
        assert_eq!(through, None);
        let (other, _) = pending(&mut conn, LibraryId([2; 16]), Batches::new())
            .await
            .unwrap();
        assert_eq!(other.len(), 1);
    }

    #[test]
    fn a_conflict_kept_after_a_forget_outlives_a_stale_forget() {
        use sqlx::Connection;
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut conn = SqliteConnection::connect(":memory:").await.unwrap();
            sqlx::query(crate::state::CONFLICTS)
                .execute(&mut conn)
                .await
                .unwrap();
            let lib = LibraryId([1; 16]);
            let c = |f: &str| Conflict {
                collection: "books".into(),
                gid: Gid([2; 16]),
                key: None,
                field: f.into(),
                base: None,
                local: Value::Int(1),
                remote: Value::Int(2),
                remote_won: true,
            };
            let registry = fongo_sync_sqlite::Registry::new(vec![
                fongo_sync_sqlite::Collection::minted("books", "books", "id").field("a"),
            ])
            .unwrap();
            // An application's auto-numbered scratch table creates a
            // separate temp.sqlite_sequence on the same connection.
            sqlx::query("CREATE TEMP TABLE scratch (id INTEGER PRIMARY KEY AUTOINCREMENT)")
                .execute(&mut conn)
                .await
                .unwrap();
            let first = keep(&mut conn, lib, &[c("a"), c("b")], &[], &registry)
                .await
                .unwrap()
                .unwrap();
            keep(&mut conn, lib, &[c("c")], &[], &registry)
                .await
                .unwrap();
            let third = keep(&mut conn, lib, &[c("d")], &[], &registry)
                .await
                .unwrap()
                .unwrap();
            let own = Batches::from([
                (first, (vec![c("a"), c("b")], vec![])),
                (third, (vec![c("d")], vec![])),
            ]);
            let (interleaved, through) = pending(&mut conn, lib, own).await.unwrap();
            assert_eq!(through, Some(third));
            assert_eq!(
                interleaved
                    .into_values()
                    .map(|(fields, _)| fields)
                    .collect::<Vec<_>>(),
                [vec![c("a"), c("b")], vec![c("c")], vec![c("d")]]
            );
            // Two syncs on this database read the same kept conflicts.
            let (_, through_x) = pending(&mut conn, lib, Batches::new()).await.unwrap();
            let (_, through_y) = pending(&mut conn, lib, Batches::new()).await.unwrap();
            // X forgets them.
            forget(&mut conn, lib, through_x.unwrap()).await.unwrap();
            // A later sync's apply keeps a new conflict.
            keep(&mut conn, lib, &[c("new")], &[], &registry)
                .await
                .unwrap();
            // Y, stalled until now, forgets through what it read.
            forget(&mut conn, lib, through_y.unwrap()).await.unwrap();
            let (left, _) = pending(&mut conn, lib, Batches::new()).await.unwrap();
            assert_eq!(
                left.len(),
                1,
                "the conflict kept after X's forget was never reported"
            );
        });
    }
}
