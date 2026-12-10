//! Checks of an application's schema against its registry, for its tests: what an install accepts
//! but the application may not mean.

use fongo_sync_client::sqlite::{Collection, Key, Registry};
use sqlx::sqlite::SqliteConnection;

/// What [`left_out`] reports.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum LeftOut {
    /// A foreign key from a table the registry does not sync to the table of a collection it does.
    ///
    /// The rows of such a table stay on the device that wrote them while the rows they name sync,
    /// so another device sees the synced row without them; and when two entities merge, the
    /// kernel moves the rows that point at the one given up only for a table declared with
    /// [`Collection::local_dependent`](fongo_sync_client::sqlite::Collection::local_dependent).
    Unsynced {
        /// The table that is not synced.
        table: String,
        /// The columns of its foreign key, in order.
        columns: Vec<String>,
        /// The collection whose table the key names.
        collection: String,
    },
    /// A foreign key naming a table the database does not have. SQLite rewrites the keys that
    /// name a table it renames, so the usual rebuild of a table (rename it away, create it again,
    /// copy the rows, drop the old one) leaves every key that named it naming the dropped one;
    /// whether such a key meant a synced table cannot be told from the schema.
    Dangling {
        table: String,
        columns: Vec<String>,
        /// The table the key names.
        names: String,
    },
    /// A table the registry names, a collection's or a local dependent's, that the database does
    /// not have.
    Missing { table: String },
    /// A temporary table named as a table the registry names, which a statement that does not
    /// name its schema reaches instead: what the application writes to it is neither captured
    /// nor synced.
    Shadowed { table: String },
}

/// What the registry may not mean, sorted: every foreign key from a table outside the registry to
/// a collection's table, except one declared as a local dependent of that collection (a key of
/// several columns is declared by naming the column that holds the collection's key); every key
/// naming a table that is not there; every table the registry names that is not there; and every
/// temporary table hiding one it names. A report, not a refusal: a table may be meant to stay on
/// its device, and declaring it a local dependent says so.
///
/// Only the main schema's tables are read. Tables whose names start with `fongo_`, which are the
/// kernel's, and SQLite's own are left out.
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
        "SELECT name FROM main.sqlite_schema WHERE type = 'table' ORDER BY name",
    )
    .fetch_all(&mut *conn)
    .await?;
    let exists = |table: &str| tables.iter().any(|t| t.eq_ignore_ascii_case(table));
    let temporary: Vec<String> =
        sqlx::query_scalar("SELECT name FROM temp.sqlite_schema WHERE type = 'table'")
            .fetch_all(&mut *conn)
            .await?;
    let mut found = Vec::new();

    let mut named: Vec<&str> = Vec::new();
    for c in collections {
        named.push(&c.table);
        named.extend(c.local_dependents.iter().map(|(t, _)| t.as_str()));
    }
    for table in named {
        if !exists(table) {
            found.push(LeftOut::Missing {
                table: table.to_owned(),
            });
        } else if temporary.iter().any(|t| t.eq_ignore_ascii_case(table)) {
            found.push(LeftOut::Shadowed {
                table: table.to_owned(),
            });
        }
    }

    let own = tables.iter().filter(|t| {
        let lower = t.to_ascii_lowercase();
        !lower.starts_with("sqlite_") && !lower.starts_with("fongo_")
    });
    for table in own {
        let keys: Vec<(i64, String, String, Option<String>)> = sqlx::query_as(
            "SELECT id, \"table\", \"from\", \"to\" FROM pragma_foreign_key_list(?1, 'main')
              ORDER BY id, seq",
        )
        .bind(table)
        .fetch_all(&mut *conn)
        .await?;
        let mut ids: Vec<i64> = keys.iter().map(|k| k.0).collect();
        ids.dedup();
        for id in ids {
            let key: Vec<_> = keys.iter().filter(|k| k.0 == id).collect();
            let columns: Vec<String> = key.iter().map(|k| k.2.clone()).collect();
            let parent = &key[0].1;
            if !exists(parent) {
                found.push(LeftOut::Dangling {
                    table: table.clone(),
                    columns,
                    names: parent.clone(),
                });
                continue;
            }
            if synced(table).is_some() {
                continue;
            }
            let Some(collection) = synced(parent) else {
                continue;
            };
            let declared = collection.local_dependents.iter().any(|(t, c)| {
                t.eq_ignore_ascii_case(table)
                    && key.iter().any(|k| {
                        k.2.eq_ignore_ascii_case(c) && holds_the_key(collection, k.3.as_deref())
                    })
            });
            if !declared {
                found.push(LeftOut::Unsynced {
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

/// Whether a key column referring to `parent` (the primary key where SQLite gives none) refers to
/// the column that holds `collection`'s key.
fn holds_the_key(collection: &Collection, parent: Option<&str>) -> bool {
    match (&collection.key, parent) {
        (Key::Minted { column }, Some(parent)) => column.eq_ignore_ascii_case(parent),
        _ => true,
    }
}
