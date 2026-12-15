//! The kernel's tables as an earlier layout laid them down, as fongo-sync-sqlite's own tests make
//! them.

use sqlx::sqlite::SqliteConnection;

async fn named(conn: &mut SqliteConnection, sql: &str) -> Vec<(String, String)> {
    sqlx::query_as(sqlx::AssertSqlSafe(sql))
        .fetch_all(conn)
        .await
        .unwrap()
}

async fn exec(conn: &mut SqliteConnection, sql: &str) {
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .execute(conn)
        .await
        .unwrap();
}

/// Takes the kernel's tables back to layout 5: marks without the number of their write, indexed
/// by time, capture triggers that number none, and one update trigger per collection.
pub async fn layout_5(conn: &mut SqliteConnection) {
    one_update_trigger(conn).await;
    let triggers = named(
        conn,
        "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND sql LIKE '%INTO fongo_dirty%'",
    )
    .await;
    for (name, sql) in triggers {
        let mut old = sql;
        while let Some(count) = old.find("INSERT INTO fongo_meta") {
            let end = count + old[count..].find(';').unwrap() + 1;
            old = format!("{}{}", &old[..count], &old[end..]);
        }
        let old = old
            .replace(
                ", (SELECT value FROM fongo_meta WHERE key = 'written') - 1",
                "",
            )
            .replace(", (SELECT value FROM fongo_meta WHERE key = 'written')", "")
            .replace(", seq = excluded.seq", "")
            .replace(", seq)", ")");
        assert!(!old.contains("seq") && !old.contains("written"), "{old}");
        exec(conn, &format!("DROP TRIGGER \"{name}\"")).await;
        exec(conn, &old).await;
    }
    for sql in [
        "DROP INDEX fongo_dirty_order",
        "ALTER TABLE fongo_dirty DROP COLUMN seq",
        "CREATE INDEX fongo_dirty_order ON fongo_dirty (at, collection, key)",
        "DELETE FROM fongo_meta WHERE key = 'written'",
        "UPDATE fongo_meta SET value = 5 WHERE key = 'layout'",
    ] {
        exec(conn, sql).await;
    }
}

/// Replaces each collection's two update triggers by the one that earlier layouts laid: it
/// stamps the key reached, and marks the key left where the two differ.
async fn one_update_trigger(conn: &mut SqliteConnection) {
    let moved = named(
        conn,
        "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND name LIKE '%$moved!_au' ESCAPE '!'",
    )
    .await;
    for (name, moved) in moved {
        let plain = name.replace("$moved_au", "_au");
        let update: String =
            sqlx::query_scalar("SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?")
                .bind(&plain)
                .fetch_one(&mut *conn)
                .await
                .unwrap();
        let quiet = update.find("<> 1 AND ").unwrap() + "<> 1".len();
        let begin = update.find("BEGIN").unwrap();
        let stays = update[quiet + " AND ".len()..begin].trim();
        let leave = &moved[moved.rfind("INSERT INTO fongo_dirty").unwrap()..];
        let values = leave.find("VALUES (").unwrap();
        let conflict = leave.find("ON CONFLICT").unwrap();
        let tuple = leave[values + "VALUES (".len()..conflict].trim_end();
        let leave = format!(
            "{}SELECT {} WHERE NOT ({stays}) {}",
            &leave[..values],
            tuple.strip_suffix(')').unwrap(),
            &leave[conflict..]
        );
        let body = update[begin..].trim_end().strip_suffix("END").unwrap();
        let old = format!("{} {body} {leave}", &update[..quiet]);
        exec(conn, &format!("DROP TRIGGER \"{name}\"")).await;
        exec(conn, &format!("DROP TRIGGER \"{plain}\"")).await;
        exec(conn, &old).await;
    }
}
