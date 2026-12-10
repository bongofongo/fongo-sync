//! Checks of an application's schema against its registry, for its tests: what an install accepts
//! but the application may not mean.

use fongo_sync_client::sqlite::Registry;
use sqlx::sqlite::SqliteConnection;

/// A foreign key from a table the registry does not sync to the table of a collection it does.
///
/// The rows of such a table stay on the device that wrote them while the rows they name sync, so
/// another device sees the synced row without them; and when two entities merge, the kernel moves
/// the rows that point at the one given up only for a table declared with
/// [`Collection::local_dependent`](fongo_sync_client::sqlite::Collection::local_dependent).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct LeftOut {
    /// The table that is not synced.
    pub table: String,
    /// The columns of its foreign key, in order.
    pub columns: Vec<String>,
    /// The collection whose table the key names.
    pub collection: String,
}

/// Every foreign key from a table outside the registry to a collection's table, except one
/// declared as a local dependent of that collection; sorted. A report, not a refusal: a table may
/// be meant to stay on its device, and declaring it a local dependent says so.
///
/// Tables whose names start with `fongo_`, which are the kernel's, and SQLite's own are left out.
pub async fn left_out(
    conn: &mut SqliteConnection,
    registry: &Registry,
) -> Result<Vec<LeftOut>, sqlx::Error> {
    let collections = registry.collections();
    let synced = |table: &str| {
        collections
            .iter()
            .find(|c| c.table.eq_ignore_ascii_case(table))
    };
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT name FROM sqlite_schema WHERE type = 'table' \
         AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' AND name NOT LIKE 'fongo\\_%' ESCAPE '\\' \
         ORDER BY name",
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut found = Vec::new();
    for table in tables.iter().filter(|t| synced(t).is_none()) {
        let keys: Vec<(i64, String, String)> = sqlx::query_as(
            "SELECT id, \"table\", \"from\" FROM pragma_foreign_key_list(?1) ORDER BY id, seq",
        )
        .bind(table)
        .fetch_all(&mut *conn)
        .await?;
        let mut ids: Vec<i64> = keys.iter().map(|k| k.0).collect();
        ids.dedup();
        for id in ids {
            let key: Vec<_> = keys.iter().filter(|k| k.0 == id).collect();
            let Some(collection) = synced(&key[0].1) else {
                continue;
            };
            let columns: Vec<String> = key.iter().map(|k| k.2.clone()).collect();
            let declared = collection.local_dependents.iter().any(|(t, c)| {
                t.eq_ignore_ascii_case(table)
                    && columns.len() == 1
                    && c.eq_ignore_ascii_case(&columns[0])
            });
            if !declared {
                found.push(LeftOut {
                    table: table.clone(),
                    columns,
                    collection: collection.name.clone(),
                });
            }
        }
    }
    found.sort();
    Ok(found)
}
