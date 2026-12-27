//! [`Device`], [`settle`] and [`assert_converged`]: several replicas of an application's schema
//! syncing through one [`TestServer`], and the check that they ended up holding the same thing.

use std::str::FromStr;

use fongo_sync_client::sqlite::{Key, Kind, Replica};
use fongo_sync_client::{Apply, Credentials, Error, SyncReport};
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection, SqliteRow};
use sqlx::{AssertSqlSafe, ConnectOptions, Row, TypeInfo, ValueRef};

use crate::TestServer;

/// One replica: a connection to a database that holds the application's schema, the replica
/// installed over it, and the credentials of the device it stands for.
pub struct Device {
    pub conn: SqliteConnection,
    pub replica: Replica,
    pub credentials: Credentials,
}

impl Device {
    /// Installs `replica` over `conn`, which holds the application's schema already.
    pub async fn install(
        mut conn: SqliteConnection,
        replica: Replica,
        credentials: Credentials,
    ) -> Result<Device, Error> {
        replica.install(&mut conn).await?;
        Ok(Device {
            conn,
            replica,
            credentials,
        })
    }

    /// A database in memory, with foreign keys enforced, in which each statement of `schema` is
    /// run in turn before `replica` is installed over it.
    pub async fn in_memory(
        schema: &[&str],
        replica: Replica,
        credentials: Credentials,
    ) -> Result<Device, Error> {
        let mut conn = SqliteConnectOptions::from_str("sqlite::memory:")
            .map_err(sql)?
            .foreign_keys(true)
            .connect()
            .await
            .map_err(sql)?;
        for &statement in schema {
            // The test's own statements, as an application's migrations would be.
            sqlx::query(AssertSqlSafe(statement))
                .execute(&mut conn)
                .await
                .map_err(sql)?;
        }
        Device::install(conn, replica, credentials).await
    }

    /// Runs one statement, as the application would write. It runs as it is given, with nothing
    /// bound: a statement of the test's own, not one made from data.
    pub async fn execute(&mut self, statement: &str) -> Result<u64, Error> {
        let done = sqlx::query(AssertSqlSafe(statement))
            .execute(&mut self.conn)
            .await
            .map_err(sql)?;
        Ok(done.rows_affected())
    }

    /// One sync with `server`, signed by the server's clock.
    pub async fn sync(&mut self, server: &TestServer) -> Result<SyncReport, Error> {
        fongo_sync_client::sync(
            &mut self.conn,
            &self.replica,
            server,
            &self.credentials,
            || server.time(),
        )
        .await
    }

    /// A long pull or a rehash can advance without delivering a single change.
    pub(crate) async fn settling_sync(
        &mut self,
        server: &TestServer,
    ) -> Result<(bool, Option<u64>), Error> {
        let report = self.sync(server).await?;
        let position = if report.more {
            Some(
                fongo_sync_client::fingerprint(&mut self.conn, self.credentials.library_id())
                    .await?
                    .seq,
            )
        } else {
            None
        };
        Ok((crate::seeded::needs_another_pass(&report), position))
    }

    /// [`Device::sync`] with the application's own step around applying and collecting.
    pub async fn sync_with<A: Apply>(
        &mut self,
        server: &TestServer,
        apply: &mut A,
    ) -> Result<SyncReport, Error> {
        fongo_sync_client::sync_with(
            &mut self.conn,
            &self.replica,
            server,
            &self.credentials,
            || server.time(),
            apply,
        )
        .await
    }

    /// Every row of every synced table, one line each, sorted, in a form that does not depend
    /// on the replica: a minted key and every reference are shown as the id of the entity they
    /// hold or name, or `UNMAPPED` where the replica has none; other values as SQLite quotes
    /// them, which ends a text at a NUL character. Only the fields the registry declares are
    /// shown.
    pub async fn rows(&mut self) -> Result<Vec<String>, Error> {
        Ok(self.lines(false).await?.0)
    }

    /// [`Device::rows`] with each value other than a key or a reference shown as its type and
    /// its bytes in hex. Reals use their IEEE 754 bits, since SQLite's hex()
    /// first rounds a number to its text representation.
    pub async fn exact_rows(&mut self) -> Result<Vec<String>, Error> {
        Ok(self.lines(true).await?.0)
    }

    async fn lines(&mut self, exact: bool) -> Result<(Vec<String>, bool), Error> {
        let collections = self.replica.registry().collections().to_vec();
        let mut lines = Vec::new();
        let mut unmapped = false;
        for c in &collections {
            let key = match &c.key {
                Key::Minted { column } => quoted(column),
                Key::Natural { .. } => "NULL".to_owned(),
            };
            let mut columns = vec![key];
            for field in &c.fields {
                let name = quoted(&field.name);
                columns.push(match field.kind {
                    Kind::Ref { .. } => name,
                    _ if exact => format!(
                        "CASE WHEN typeof({name}) = 'real' THEN {name} ELSE typeof({name}) || ':' || hex({name}) END"
                    ),
                    _ => format!("quote({name})"),
                });
            }
            // The names are the registry's, checked to be plain ones, and quoted here besides.
            let query = format!(
                "SELECT {} FROM main.{}",
                columns.join(", "),
                quoted(&c.table)
            );
            let rows: Vec<SqliteRow> = sqlx::query(AssertSqlSafe(query))
                .fetch_all(&mut self.conn)
                .await
                .map_err(sql)?;
            for row in rows {
                let mut line = c.name.clone();
                if let Key::Minted { .. } = c.key {
                    let local: i64 = row.try_get(0).map_err(sql)?;
                    line.push(' ');
                    line.push_str(&self.gid(&c.name, Some(local), &mut unmapped).await?);
                }
                for (i, field) in c.fields.iter().enumerate() {
                    let value = match &field.kind {
                        Kind::Ref { collection, .. } => {
                            let local: Option<i64> = row.try_get(i + 1).map_err(sql)?;
                            self.gid(collection, local, &mut unmapped).await?
                        }
                        _ if exact
                            && row.try_get_raw(i + 1).map_err(sql)?.type_info().name()
                                == "REAL" =>
                        {
                            let value: f64 = row.try_get(i + 1).map_err(sql)?;
                            format!("real:{:016X}", value.to_bits())
                        }
                        _ => row.try_get(i + 1).map_err(sql)?,
                    };
                    line.push_str(&format!(" {}={value}", field.name));
                }
                lines.push(line);
            }
        }
        lines.sort();
        Ok((lines, unmapped))
    }

    async fn gid(
        &mut self,
        collection: &str,
        local: Option<i64>,
        unmapped: &mut bool,
    ) -> Result<String, Error> {
        let Some(local) = local else {
            return Ok("NULL".to_owned());
        };
        let gid = self
            .replica
            .gid_of(&mut self.conn, collection, local)
            .await?;
        *unmapped |= gid.is_none();
        Ok(gid.map_or_else(|| "UNMAPPED".to_owned(), |g| g.to_hex()))
    }

    /// The merged state: the winning write of every field, with its clock, and which entities
    /// were found to be one. Replicas that have seen the same writes hold the same. Which rows
    /// wait is not part of it: such replicas may still hold back different rows.
    pub async fn merged(&mut self) -> Result<String, Error> {
        let inspection = self.replica.inspect(&mut self.conn).await?;
        Ok(format!(
            "{:#?}\n{:#?}",
            inspection.registers, inspection.aliases
        ))
    }
}

fn quoted(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn sql(error: sqlx::Error) -> Error {
    Error::Database(error.into())
}

/// Creates a library on `server`, as a first device does: the credentials of that device.
pub async fn new_library(server: &TestServer) -> Result<Credentials, Error> {
    fongo_sync_client::create_library(server, || server.time()).await
}

/// Adds another device to the library of `credentials` with its recovery code, as a device that
/// joins does: the credentials of the new device.
pub async fn join(server: &TestServer, credentials: &Credentials) -> Result<Credentials, Error> {
    fongo_sync_client::join_library(server, &credentials.recovery_code(), || server.time()).await
}

/// Syncs every device in turn until a whole round moves no changes and no
/// device asks for another sync. Returns the number of rounds, the quiet one
/// included. Panics after sixteen rounds without progress through the backlog
/// present at the end of the first round.
pub async fn settle(devices: &mut [Device], server: &TestServer) -> Result<usize, Error> {
    let mut passes = crate::seeded::Passes::new(devices.len());
    let mut round = 0;
    loop {
        round += 1;
        let mut again = false;
        for (i, device) in devices.iter_mut().enumerate() {
            let (active, position) = device.settling_sync(server).await?;
            again |= active;
            passes.observe(i, position);
        }
        if !again {
            return Ok(round);
        }
        assert!(
            !passes.exhausted(server),
            "the devices did not settle after {round} rounds"
        );
    }
}

/// Panics unless every device holds the same rows, value for value ([`Device::rows`] and
/// [`Device::exact_rows`]), and the same merged state ([`Device::merged`]), and every row of a
/// minted collection has an id. The rows, which a test can go on to check against what it wrote.
pub async fn assert_converged(devices: &mut [Device]) -> Vec<String> {
    let (first, rest) = devices
        .split_first_mut()
        .expect("convergence needs at least one device");
    let (rows, unmapped) = first.lines(false).await.expect("the first device's rows");
    let exact = first.exact_rows().await.expect("the first device's rows");
    let merged = first
        .merged()
        .await
        .expect("the first device's merged state");
    assert!(!unmapped, "a row has no id on the first device:\n{rows:#?}");
    for (i, device) in rest.iter_mut().enumerate() {
        let (theirs, unmapped) = device.lines(false).await.expect("a device's rows");
        assert!(
            !unmapped,
            "a row has no id on device {}:\n{theirs:#?}",
            i + 1
        );
        assert_eq!(
            theirs,
            rows,
            "device {} holds other rows than device 0",
            i + 1
        );
        let theirs = device.exact_rows().await.expect("a device's rows");
        assert_eq!(
            theirs,
            exact,
            "device {} holds other values than device 0, alike as SQLite quotes them",
            i + 1
        );
        let theirs = device.merged().await.expect("a device's merged state");
        assert_eq!(
            theirs,
            merged,
            "device {} holds another merged state than device 0",
            i + 1
        );
    }
    rows
}
