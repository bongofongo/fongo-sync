//! The testkit's conformance suite against this crate's own test server, the second one written to
//! the contract, so that the two servers and the suite are held to one reading of it.
//!
//! The testkit depends on this crate, so the suite is compiled in here from its source.

#[allow(dead_code)]
mod support;

// Its report is only printed here.
#[allow(dead_code)]
#[path = "../../testkit/src/conformance/mod.rs"]
mod conformance;

use std::str::FromStr;

use fongo_sync_client::sqlite::Replica;
use fongo_sync_client::{Credentials, Error};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{AssertSqlSafe, ConnectOptions, SqliteConnection};

use conformance::{Options, Report, check};
use support::Server;

/// What the suite uses of the testkit's `Device`.
pub struct Device {
    pub conn: SqliteConnection,
    pub replica: Replica,
    pub credentials: Credentials,
}

impl Device {
    pub async fn in_memory(
        schema: &[&str],
        replica: Replica,
        credentials: Credentials,
    ) -> Result<Device, Error> {
        let options = SqliteConnectOptions::from_str("sqlite::memory:").unwrap();
        let mut conn = options.foreign_keys(true).connect().await.unwrap();
        for statement in schema {
            sqlx::query(AssertSqlSafe(*statement))
                .execute(&mut conn)
                .await
                .unwrap();
        }
        replica.install(&mut conn).await?;
        Ok(Device {
            conn,
            replica,
            credentials,
        })
    }

    pub async fn execute(&mut self, statement: &str) -> Result<u64, Error> {
        let done = sqlx::query(AssertSqlSafe(statement))
            .execute(&mut self.conn)
            .await;
        Ok(done.unwrap().rows_affected())
    }

    /// The rows of the suite's own tables, in the form it looks for.
    pub async fn rows(&mut self) -> Result<Vec<String>, Error> {
        let rows = sqlx::query_scalar(
            "SELECT 'books title=' || quote(title) || ' year=' || quote(year) FROM books \
             UNION ALL \
             SELECT 'notes book=' || quote(title) || ' body=' || quote(body) \
             FROM notes JOIN books ON books.id = book_id ORDER BY 1",
        );
        Ok(rows.fetch_all(&mut self.conn).await.unwrap())
    }

    pub async fn merged(&mut self) -> Result<String, Error> {
        let inspection = self.replica.inspect(&mut self.conn).await?;
        Ok(format!(
            "{:?} {:?}",
            inspection.registers, inspection.aliases
        ))
    }
}

async fn run(server: &Server) -> Report {
    let options = Options {
        now: &|| server.time(),
        entitlement: None,
    };
    check(server, options).await
}

#[tokio::test]
async fn the_clients_own_test_server_passes_every_check() {
    let plain = Server::new();
    let full = Server::new();
    full.set_blobs(true);
    full.with(|s| {
        s.caps.device_removal = true;
        s.caps.read_have = true;
        s.caps.max_query_ids = Some(64);
        s.caps.max_page_bytes = Some(2_000);
        s.caps.max_blob_bytes = Some(8 << 20);
        s.store_again = true;
    });
    for server in [plain, full] {
        let report = run(&server).await;
        println!("{report}");
        assert!(report.passed(), "{report}");
    }
}
