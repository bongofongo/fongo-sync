//! Envelopes this device skipped that no sync has returned yet. Each is written in the
//! transaction that moves the cursor past it, after which nothing reads it again, so a sync that
//! fails later, as when its send fails, keeps it for the next sync that returns `Ok`, which
//! reports it before its own and then forgets it, as [`crate::conflicts`] does with conflicts.

use fongo_sync_protocol::{DeviceId, LibraryId};
use sqlx::{Row, SqliteConnection};

use crate::error::Error;
use crate::state::{as_i64, corrupt, seq_of};
use crate::sync::{REFUSALS_LISTED, Refusal, Refused};

fn code(reason: Refusal) -> i64 {
    match reason {
        Refusal::Malformed => 1,
        Refusal::WrongLibrary => 2,
        Refusal::RecoveryKey => 3,
        Refusal::UnknownDevice => 4,
        Refusal::BadSignature => 5,
        Refusal::Undecryptable => 6,
        Refusal::SteppedPast => 7,
    }
}

fn reason(code: i64) -> Result<Refusal, Error> {
    Ok(match code {
        1 => Refusal::Malformed,
        2 => Refusal::WrongLibrary,
        3 => Refusal::RecoveryKey,
        4 => Refusal::UnknownDevice,
        5 => Refusal::BadSignature,
        6 => Refusal::Undecryptable,
        7 => Refusal::SteppedPast,
        _ => return Err(corrupt("a kept refusal is of no kind this build knows")),
    })
}

/// Keeps the refusals of one transaction, `refused` being the first of `total`, in the caller's
/// transaction. No more than [`REFUSALS_LISTED`] are kept one by one, so that a server serving
/// junk to a device whose sends fail cannot fill its database; the rest are counted on the last.
/// One already kept, by another sync that read the same page, is not kept twice.
pub(crate) async fn keep(
    conn: &mut SqliteConnection,
    library: LibraryId,
    refused: &[Refused],
    total: usize,
) -> Result<(), Error> {
    let kept: i64 =
        sqlx::query_scalar("SELECT count(*) FROM main.fongo_client_refused WHERE library = ?")
            .bind(&library.0[..])
            .fetch_one(&mut *conn)
            .await?;
    let room = REFUSALS_LISTED.saturating_sub(usize::try_from(kept).unwrap_or(usize::MAX));
    let listed = refused.len().min(room);
    for one in &refused[..listed] {
        sqlx::query(
            "INSERT INTO main.fongo_client_refused (library, seq, device, reason)
             SELECT ?1, ?2, ?3, ?4 WHERE NOT EXISTS (
                SELECT 1 FROM main.fongo_client_refused
                 WHERE library = ?1 AND seq = ?2 AND device IS ?3 AND reason = ?4)",
        )
        .bind(&library.0[..])
        .bind(as_i64(one.seq)?)
        .bind(one.device.map(|d| d.0.to_vec()))
        .bind(code(one.reason))
        .execute(&mut *conn)
        .await?;
    }
    if total > listed {
        sqlx::query(
            "UPDATE main.fongo_client_refused SET more = more + ?2
             WHERE id = (SELECT max(id) FROM main.fongo_client_refused WHERE library = ?1)",
        )
        .bind(&library.0[..])
        .bind(i64::try_from(total - listed).unwrap_or(i64::MAX))
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// The refusals kept, in the order they were met, how many they stand for with those only
/// counted, and the id of the last.
pub(crate) async fn pending(
    conn: &mut SqliteConnection,
    library: LibraryId,
) -> Result<(Vec<Refused>, usize, Option<i64>), Error> {
    let rows = sqlx::query(
        "SELECT id, seq, device, reason, more FROM main.fongo_client_refused
         WHERE library = ? ORDER BY id",
    )
    .bind(&library.0[..])
    .fetch_all(&mut *conn)
    .await?;
    let (mut refused, mut total, mut through) = (Vec::with_capacity(rows.len()), 0usize, None);
    for row in rows {
        let device = row
            .try_get::<Option<Vec<u8>>, _>(2)?
            .map(|d| d.try_into().map(DeviceId))
            .transpose()
            .map_err(|_| corrupt("a kept refusal's device is not 16 bytes"))?;
        refused.push(Refused {
            seq: seq_of(row.try_get(1)?)?,
            device,
            reason: reason(row.try_get(3)?)?,
        });
        let more = usize::try_from(row.try_get::<i64, _>(4)?).unwrap_or(0);
        total = total.saturating_add(1).saturating_add(more);
        through = Some(row.try_get(0)?);
    }
    Ok((refused, total, through))
}

/// Forgets the refusals kept through the one with id `through`, which a sync has returned; those
/// kept since have greater ids and stay.
pub(crate) async fn forget(
    conn: &mut SqliteConnection,
    library: LibraryId,
    through: i64,
) -> Result<(), Error> {
    sqlx::query("DELETE FROM main.fongo_client_refused WHERE library = ? AND id <= ?")
        .bind(&library.0[..])
        .bind(through)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use sqlx::Connection;

    use super::*;

    #[tokio::test]
    async fn every_refusal_comes_back_as_kept_and_those_past_the_limit_are_counted() {
        let mut conn = SqliteConnection::connect(":memory:").await.unwrap();
        sqlx::query(crate::state::REFUSED)
            .execute(&mut conn)
            .await
            .unwrap();
        let (library, other) = (LibraryId([1; 16]), LibraryId([2; 16]));
        let refused = |seq, device: Option<u8>, reason| Refused {
            seq,
            device: device.map(|d| DeviceId([d; 16])),
            reason,
        };
        let first = [
            refused(1, None, Refusal::Malformed),
            refused(2, Some(1), Refusal::WrongLibrary),
            refused(3, Some(2), Refusal::RecoveryKey),
            refused(4, Some(3), Refusal::UnknownDevice),
            refused(5, Some(4), Refusal::BadSignature),
            refused(6, Some(5), Refusal::Undecryptable),
            refused(7, None, Refusal::SteppedPast),
        ];
        keep(&mut conn, other, &first[..1], 1).await.unwrap();
        // The second time by a sync that read the same page.
        for _ in 0..2 {
            keep(&mut conn, library, &first, 7).await.unwrap();
        }
        let (kept, total, through) = pending(&mut conn, library).await.unwrap();
        assert_eq!((&kept[..], total), (&first[..], 7));

        let junk: Vec<_> = (8..208)
            .map(|seq| refused(seq, None, Refusal::Malformed))
            .collect();
        keep(&mut conn, library, &junk[..100], 200).await.unwrap();
        keep(&mut conn, library, &junk[..1], 1).await.unwrap();
        let (kept, total, last) = pending(&mut conn, library).await.unwrap();
        assert_eq!((kept.len(), total), (REFUSALS_LISTED, 208));

        // One sync's forget leaves what was kept after it read.
        forget(&mut conn, library, through.unwrap()).await.unwrap();
        let (kept, total, _) = pending(&mut conn, library).await.unwrap();
        assert_eq!((kept[0].seq, total), (8, 201));
        forget(&mut conn, library, last.unwrap()).await.unwrap();
        assert_eq!(
            pending(&mut conn, library).await.unwrap(),
            (vec![], 0, None)
        );
        assert_eq!(pending(&mut conn, other).await.unwrap().1, 1);
    }
}
