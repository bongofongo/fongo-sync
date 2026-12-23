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
    let (tag, bytes): (u8, Vec<u8>) = match value {
        Value::Null => (0, Vec::new()),
        Value::Int(n) => (1, n.to_be_bytes().to_vec()),
        Value::Real(r) => (2, r.to_bits().to_be_bytes().to_vec()),
        Value::Text(t) => (3, t.as_bytes().to_vec()),
        Value::Blob(b) => (4, b.clone()),
        Value::Ref(gid) => (5, gid.0.to_vec()),
    };
    let mut out = Vec::with_capacity(1 + bytes.len());
    out.push(tag);
    out.extend(bytes);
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
    let fields = set_conflicts.iter().flat_map(|s| {
        s.fields
            .iter()
            .filter(|f| reports(&s.collection, &f.field))
            .map(|f| Conflict {
                collection: s.collection.clone(),
                gid: s.gid,
                key: s.key.clone(),
                field: f.field.clone(),
                base: f.base.clone(),
                local: f.local.clone(),
                remote: f.remote.clone(),
                remote_won: s.remote_won,
            })
    });
    let mut batch: Option<i64> = None;
    let fields: Vec<_> = fields.collect();
    for c in conflicts.iter().chain(&fields) {
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO main.fongo_client_conflicts
                (library, batch, collection, gid, key, field, base, local, remote, remote_won)
             VALUES (?1, coalesce(?2, (SELECT coalesce(max(seq), 0) + 1 FROM sqlite_sequence
                                        WHERE name = 'fongo_client_conflicts'), 1),
                     ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
             RETURNING id",
        )
        .bind(&library.0[..])
        .bind(batch)
        .bind(&c.collection)
        .bind(&c.gid.0[..])
        .bind(c.key.as_deref())
        .bind(&c.field)
        .bind(c.base.as_ref().map(encode))
        .bind(encode(&c.local))
        .bind(encode(&c.remote))
        .bind(c.remote_won)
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
    let rows = sqlx::query(
        "SELECT batch, collection, gid, key, field, base, local, remote, remote_won, id
           FROM main.fongo_client_conflicts WHERE library = ? ORDER BY id",
    )
    .bind(&library.0[..])
    .fetch_all(&mut *conn)
    .await?;
    let mut saved = Batches::new();
    let mut through = None;
    for r in rows {
        let id = r.try_get::<i64, _>(9)?;
        through = Some(id);
        let batch: i64 = r.try_get(0)?;
        if current.contains_key(&batch) {
            continue;
        }
        let gid: Vec<u8> = r.try_get(2)?;
        let base: Option<Vec<u8>> = r.try_get(5)?;
        let conflict = Conflict {
            collection: r.try_get(1)?,
            gid: Gid(<[u8; 16]>::try_from(gid.as_slice())
                .map_err(|_| corrupt("a kept conflict's gid is not 16 bytes"))?),
            key: r.try_get(3)?,
            field: r.try_get(4)?,
            base: base.as_deref().map(decode).transpose()?,
            local: decode(&r.try_get::<Vec<u8>, _>(6)?)?,
            remote: decode(&r.try_get::<Vec<u8>, _>(7)?)?,
            remote_won: r.try_get(8)?,
        };
        saved.entry(batch).or_default().0.push(conflict);
    }
    current.append(&mut saved);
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
