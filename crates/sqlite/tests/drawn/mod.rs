//! Schemas, registries and writes drawn per case, for `generated.rs`.

pub mod clock;
pub mod ledger;
pub mod ops;
pub mod render;
pub mod run;
pub mod spec;
pub mod tally;

use std::str::FromStr;

use proptest::test_runner::{Config, RngSeed, TestRunner};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{AssertSqlSafe, ConnectOptions, SqliteConnection};

/// The seed every run starts from unless `GEN_SEED` gives another.
pub const DEFAULT_SEED: u64 = 20_261_127;

pub fn seed() -> u64 {
    std::env::var("GEN_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(DEFAULT_SEED)
}

/// `default` cases unless `GEN_CASES` asks for another number.
pub fn cases(default: u32) -> u32 {
    std::env::var("GEN_CASES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

pub fn runner(cases: u32) -> TestRunner {
    TestRunner::new(Config {
        cases,
        rng_seed: RngSeed::Fixed(seed()),
        failure_persistence: None,
        max_shrink_iters: std::env::var("GEN_SHRINK")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(512),
        max_shrink_time: crate::support::shrink_time(),
        ..Config::default()
    })
}

pub fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
}

/// Runs each statement, failing on the first error.
pub async fn execute(conn: &mut SqliteConnection, statements: &[String]) -> Result<(), String> {
    for sql in statements {
        sqlx::query(AssertSqlSafe(sql.as_str()))
            .execute(&mut *conn)
            .await
            .map_err(|e| format!("{sql}: {e}"))?;
    }
    Ok(())
}

/// An empty in-memory database.
pub async fn memory() -> SqliteConnection {
    SqliteConnectOptions::from_str("sqlite::memory:")
        .unwrap()
        .connect()
        .await
        .unwrap()
}

/// The names of the kernel's tables, indexes and triggers in the database.
pub async fn kernel_objects(conn: &mut SqliteConnection) -> Vec<String> {
    sqlx::query_scalar("SELECT name FROM sqlite_master WHERE name LIKE 'fongo!_%' ESCAPE '!'")
        .fetch_all(conn)
        .await
        .unwrap()
}
