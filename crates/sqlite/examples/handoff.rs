//! Single-process SQLite merge lab. Run with
//! `cargo run -p fongo-sync-sqlite --example handoff`.
//!
//! Both databases and all synthetic changes stay in memory. Simulated receipts
//! provide no persistence. Never send plaintext changes. For real traffic use
//! the encrypted, authenticated fongo-sync-client or an equivalent, and only
//! acknowledge a batch once every change in it is durably stored.

use fongo_sync_sqlite::{Collection, Outbox, Registry, Replica};
use sqlx::{Connection, SqliteConnection};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

async fn device() -> Result<(Replica, SqliteConnection)> {
    let mut db = SqliteConnection::connect("sqlite::memory:").await?;
    sqlx::query("CREATE TABLE pins (id INTEGER PRIMARY KEY, x INTEGER, y INTEGER)")
        .execute(&mut db)
        .await?;
    let pins = Collection::minted("pins", "pins", "id")
        .field_reporting_conflicts("x")
        .field_reporting_conflicts("y")
        .together(&["x", "y"]);
    let replica = Replica::new(Registry::new(vec![pins])?);
    replica.install(&mut db).await?;
    Ok((replica, db))
}

async fn collect(replica: &Replica, db: &mut SqliteConnection) -> Result<()> {
    let report = replica.collect_reported(db).await?;
    assert!(report.too_large.is_empty() && report.unsendable.is_empty());
    Ok(())
}

async fn merge(replica: &Replica, db: &mut SqliteConnection, batch: &Outbox) -> Result<usize> {
    let report = replica.apply(db, &batch.changes).await?;
    assert!(report.held.is_empty() && report.waiting == 0);
    assert!(report.conflicts.is_empty() && report.set_conflicts.is_empty());
    assert!(report.too_large.is_empty() && report.unsendable.is_empty());
    assert!(report.shared.is_empty());
    Ok(report.accepted)
}

async fn positions(db: &mut SqliteConnection) -> Result<Vec<(i64, i64)>> {
    Ok(sqlx::query_as("SELECT x, y FROM pins")
        .fetch_all(db)
        .await?)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let (a, mut left) = device().await?;
    let (b, mut right) = device().await?;

    // Establish the same pin on both devices before moving it.
    sqlx::query("INSERT INTO pins (x, y) VALUES (0, 0)")
        .execute(&mut left)
        .await?;
    collect(&a, &mut left).await?;
    let initial = a.outbox(&mut left, u32::MAX).await?;
    merge(&b, &mut right, &initial).await?;
    a.acknowledge(&mut left, initial.through).await?;

    sqlx::query("UPDATE pins SET x = 1, y = 2")
        .execute(&mut left)
        .await?;
    collect(&a, &mut left).await?;

    // One change cannot carry the atomic pair. Read again from the same
    // snapshot (there are no intervening writes) to get the pair's own through.
    let first = a.outbox(&mut left, 1).await?;
    assert_eq!(first.whole(1), 0);
    let limit = u32::try_from(first.changes.len() + first.finishing())?;
    let delivered = a.outbox(&mut left, limit).await?;
    assert_eq!(delivered.whole(delivered.changes.len()), 2);
    assert_eq!(merge(&b, &mut right, &delivered).await?, 2);

    // Lose the receipt. Replaying the same batch changes nothing.
    assert_eq!(merge(&b, &mut right, &delivered).await?, 0);
    assert_eq!(positions(&mut right).await?, [(1, 2)]);

    // Another move is collected before the retry's receipt arrives.
    sqlx::query("UPDATE pins SET x = 3, y = 4")
        .execute(&mut left)
        .await?;
    collect(&a, &mut left).await?;
    a.acknowledge(&mut left, delivered.through).await?;
    // A receipt alone cannot release conflict bases. Call release_bases only
    // after reading the shared log past the corresponding local appends.
    // This lab has no shared log, so we keep the bases.

    let pending = a.outbox(&mut left, u32::MAX).await?;
    assert_eq!(pending.changes.len(), 2);
    assert!(pending.through > delivered.through);
    println!("The earlier receipt left the second move pending.");

    merge(&b, &mut right, &pending).await?;
    a.acknowledge(&mut left, pending.through).await?;
    assert!(a.outbox(&mut left, 1).await?.changes.is_empty());
    assert!(b.outbox(&mut right, 1).await?.changes.is_empty());
    assert_eq!(positions(&mut left).await?, [(3, 4)]);
    assert_eq!(positions(&mut right).await?, [(3, 4)]);
    println!("Both replicas converged.");
    Ok(())
}
