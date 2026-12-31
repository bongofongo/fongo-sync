//! The tests of `rollback.rs` against a server that compares the envelope at a device's cursor with
//! the digest the device sends, in place of sending the envelope again.

#[path = "rollback.rs"]
mod rollback;
