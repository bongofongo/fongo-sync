//! Tools for testing an application's sync without a network.
//!
//! - [`TestServer`] is a sync server in memory. It is a [`Transport`](fongo_sync_client::Transport),
//!   so every call of the client takes it where it would take an HTTP transport, and
//!   [`TestServer::serve`] puts it on a loopback port for tests that go through the
//!   application's own HTTP client. It checks requests as a real server does, and can be told to
//!   fail in the ways a real one does: refusing, hanging, losing an answer, dropping a
//!   connection, holding a request until the test releases it, lagging behind its own log,
//!   going back to an older backup, tampering with files or losing their bytes.
//! - [`Device`], [`settle`] and [`assert_converged`] run several replicas of the application's
//!   own schema and registry through one server, and check that they end up holding the same
//!   rows and the same merged state.
//! - [`seeded`] plays writes, syncs and delivery faults drawn from a seed against such replicas,
//!   or against the application's own around them, then checks that they settled and converged.
//! - [`conformance::check`] asks a server, this one or one at a real address, whether it keeps to
//!   the contract in `docs/self-hosting.md`, for those who build one.
//! - [`http::serve`] answers HTTP on a loopback port with a closure, for the other services an
//!   application talks to, such as a site it signs in through.
//! - [`schema::left_out`] lists the tables outside the registry that name a synced table, whose
//!   rows stay on one device while the rows they name sync, and the foreign keys between synced
//!   tables that no field declares as a reference, whose local ids name other rows elsewhere.
//!
//! Nothing here opens a connection beyond loopback, but through a transport it is given, reads the
//! environment or writes a file.
//!
//! # Example
//!
//! Two devices of one library change different fields of the same book while apart; once both
//! have synced, both hold both changes.
//!
//! ```
//! use fongo_sync_client::sqlite::{Collection, Registry, Replica};
//! use fongo_sync_testkit::{Device, TestServer, assert_converged, join, new_library, settle};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), fongo_sync_client::Error> {
//! let schema = ["CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, year INTEGER)"];
//! let registry = Registry::new(vec![
//!     Collection::minted("books", "books", "id").field("title").field("year"),
//! ])?;
//!
//! let server = TestServer::new();
//! let first = new_library(&server).await?;
//! let second = join(&server, &first).await?;
//! let mut devices = [
//!     Device::in_memory(&schema, Replica::new(registry.clone()), first).await?,
//!     Device::in_memory(&schema, Replica::new(registry), second).await?,
//! ];
//!
//! devices[0].execute("INSERT INTO books (title) VALUES ('Middlemarch')").await?;
//! settle(&mut devices, &server).await?;
//! devices[0].execute("UPDATE books SET title = 'Middlemarch, a Study of Provincial Life'").await?;
//! devices[1].execute("UPDATE books SET year = 1871").await?;
//! settle(&mut devices, &server).await?;
//!
//! let rows = assert_converged(&mut devices).await;
//! assert_eq!(rows.len(), 1);
//! assert!(rows[0].ends_with("title='Middlemarch, a Study of Provincial Life' year=1871"));
//! # Ok(())
//! # }
//! ```

pub mod conformance;
mod devices;
pub mod http;
pub mod schema;
pub mod seeded;
mod server;

pub use devices::{Device, assert_converged, join, new_library, settle};
pub use http::HttpServer;
pub use server::{Endpoint, Snapshot, TestServer};
