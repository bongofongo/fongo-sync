//! Checks of an application's schema against its registry, for its tests: what an install accepts
//! but the application may not mean.

use fongo_sync_client::sqlite::{Collection, Key, Kind, Registry};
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
    /// A temporary table or view named as a table the registry names, which a statement that
    /// does not name its schema reaches instead: what the application writes there is neither
    /// captured nor synced, and what it reads there is not the synced table's.
    Shadowed { table: String },
    /// A foreign key between the tables of two collections, naming a row by its local id, that no
    /// field declares as a reference.
    ///
    /// Each device numbers its own rows. Declared as a plain field, the id arrives on another
    /// device as it was written, and names a different row there or none; with no field, it stays
    /// on the device that wrote it. Declare the column with
    /// [`Collection::reference`](fongo_sync_client::sqlite::Collection::reference) or
    /// [`Collection::owner`](fongo_sync_client::sqlite::Collection::owner).
    Undeclared {
        /// The table that holds the key, which is synced.
        table: String,
        /// The columns of its foreign key, in order.
        columns: Vec<String>,
        /// The collection whose table the key names.
        collection: String,
    },
}

/// What the registry may not mean, sorted: every foreign key from a table outside the registry to
/// a collection's table, except one declared as a local dependent of that collection (a key of
/// several columns is declared by naming the column that holds the collection's key); every
/// foreign key from one collection's table to the local id of another's row that no field declares
/// as a reference, except one whose column has no field and is declared a local dependent or given
/// a local default; every key naming a table that is not there; every table the registry names
/// that is not there; and every temporary table or view hiding one it names. A report, not a
/// refusal: a table may be meant to stay on its device, and declaring it a local dependent says
/// so.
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
        sqlx::query_scalar("SELECT name FROM temp.sqlite_schema WHERE type IN ('table', 'view')")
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
        let keys: Vec<(i64, i64, String, String, Option<String>)> = sqlx::query_as(
            "SELECT id, seq, \"table\", \"from\", \"to\" FROM main.pragma_foreign_key_list(?1, 'main')
              ORDER BY id, seq",
        )
        .bind(table)
        .fetch_all(&mut *conn)
        .await?;
        let mut ids: Vec<i64> = keys.iter().map(|k| k.0).collect();
        ids.dedup();
        for id in ids {
            let key: Vec<_> = keys.iter().filter(|k| k.0 == id).collect();
            let columns: Vec<String> = key.iter().map(|k| k.3.clone()).collect();
            let parent = &key[0].2;
            if !exists(parent) {
                found.push(LeftOut::Dangling {
                    table: table.clone(),
                    columns,
                    names: parent.clone(),
                });
                continue;
            }
            let Some(collection) = synced(parent) else {
                continue;
            };
            // A key naming no parent columns names the parent's primary key, column by column.
            let primary: Vec<String> = sqlx::query_scalar(
                "SELECT name FROM main.pragma_table_info(?1, 'main') WHERE pk > 0 ORDER BY pk",
            )
            .bind(parent)
            .fetch_all(&mut *conn)
            .await?;
            let refers = |k: &(i64, i64, String, String, Option<String>)| {
                k.4.clone().or_else(|| {
                    usize::try_from(k.1)
                        .ok()
                        .and_then(|seq| primary.get(seq).cloned())
                })
            };
            let declared = collection.local_dependents.iter().any(|(t, c)| {
                t.eq_ignore_ascii_case(table)
                    && key.iter().any(|k| {
                        k.3.eq_ignore_ascii_case(c)
                            && holds_the_key(collection, refers(k).as_deref())
                    })
            });
            let (table, collection_name) = (table.clone(), collection.name.clone());
            let Some(child) = synced(&table) else {
                if !declared {
                    found.push(LeftOut::Unsynced {
                        table,
                        columns,
                        collection: collection_name,
                    });
                }
                continue;
            };
            // A row synced by its fields has the same key everywhere, which a plain field carries.
            let undeclared = matches!(collection.key, Key::Minted { .. })
                && key.iter().any(|k| {
                    let named = |column: &str| column.eq_ignore_ascii_case(&k.3);
                    holds_the_key(collection, refers(k).as_deref())
                        && match child.fields.iter().find(|f| named(&f.name)) {
                            Some(f) => !matches!(&f.kind, Kind::Ref { collection, .. }
                                if *collection == collection_name),
                            None => {
                                !declared && !child.local_defaults.iter().any(|(c, _)| named(c))
                            }
                        }
                });
            if undeclared {
                found.push(LeftOut::Undeclared {
                    table,
                    columns,
                    collection: collection_name,
                });
            }
        }
    }
    found.sort();
    Ok(found)
}

/// Whether a key column referring to the parent's column `parent` refers to the column that holds
/// `collection`'s key; `None` where it refers to no column the parent has.
fn holds_the_key(collection: &Collection, parent: Option<&str>) -> bool {
    match (&collection.key, parent) {
        (Key::Minted { column }, Some(parent)) => column.eq_ignore_ascii_case(parent),
        (Key::Minted { .. }, None) => false,
        _ => true,
    }
}
