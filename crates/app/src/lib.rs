//! What an application around a synced library would otherwise write for itself, above
//! `fongo-sync-client`:
//!
//! - [`Library`]: one value per open database, which opens it as every open of a synced library
//!   must (the application's migrations run with change capture suspended around them, capture an
//!   earlier open left suspended resumes, the registry is installed and the kernel's tables
//!   upgraded) and later takes, in paced steps, what that left to do.
//! - [`Pacer`]: the write-lock budget a library's sync shares with the application's own bulk
//!   writers.
//!
//! Nothing here is held once per process: an application can have many libraries open at once,
//! each with its own database, pacer and hooks, and open each only when it is first used.
//!
//! This crate uses tokio's timer.

mod fence;
mod library;
mod pacer;

pub use fence::Refused;
pub use library::{
    BoxError, Config, Hooks, Library, Migrations, OPEN_STEP_ROWS, OpenError, Opened, Problem,
    Settled,
};
pub use pacer::{Hold, Pacer};
