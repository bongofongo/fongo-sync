//! Guard library-owned transactions during migrations, bulk edits and attachment saves.
//! Refuse transaction control, incompatible settings and writes after a rollback.

use std::collections::BTreeMap;
use std::ffi::{CStr, c_char, c_int, c_void};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

use libsqlite3_sys as ffi;
use sqlx::Connection;
use sqlx::sqlite::SqliteConnection;

/// What the open refused its migrations, which it fails with as [`crate::OpenError::Migrations`],
/// keeping nothing of them.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum Refused {
    #[error(
        "a migration ran BEGIN, COMMIT or ROLLBACK, which would end the open's transaction; \
         begin a transaction with sqlx (`conn.begin()`), which takes a savepoint inside it"
    )]
    TransactionStatement,
    #[error(
        "a migration set `PRAGMA foreign_keys`, which does nothing inside the open's \
         transaction; have `Migrations::foreign_keys_off` return true instead"
    )]
    ForeignKeys,
    /// A setting SQLite does not change inside a transaction, or changes only for a `VACUUM`.
    #[error(
        "a migration set `PRAGMA {name}`, which cannot change inside the open's transaction; \
         set it before the open, as in the connection options"
    )]
    Pragma { name: String },
    #[error(
        "a migration ran VACUUM, which cannot run inside the open's transaction; run it before \
         the open"
    )]
    Vacuum,
    /// The open's transaction ended while the migrations ran: a statement's `OR ROLLBACK`, a
    /// trigger's `RAISE(ROLLBACK)` or an error such as a full disk rolled it back, and the
    /// migrations went on past it.
    #[error(
        "the open's transaction ended while the migrations ran, rolled back by a statement or \
         an error they went on past; a migration must pass every error on"
    )]
    TransactionEnded,
}

/// The pragmas refused a value: `foreign_keys` does nothing inside a transaction, the others
/// fail there or wait for a `VACUUM`, which cannot run in one.
const SETTINGS: &[&str] = &[
    "foreign_keys",
    "journal_mode",
    "synchronous",
    "page_size",
    "auto_vacuum",
];

#[derive(Default)]
struct State {
    ended: AtomicBool,
    first: OnceLock<Refused>,
}

/// SQLite's worker can outlive a cancelled callback. The authorizer gets
/// only the SQLite handle and records refusals while a guard is listening.
fn refusals() -> MutexGuard<'static, BTreeMap<usize, Arc<State>>> {
    static REFUSALS: Mutex<BTreeMap<usize, Arc<State>>> = Mutex::new(BTreeMap::new());
    REFUSALS.lock().unwrap_or_else(|e| e.into_inner())
}

pub(crate) struct Fence {
    key: usize,
    state: Arc<State>,
}

impl Drop for Fence {
    fn drop(&mut self) {
        // A later connection may already have reused the handle address.
        let mut active = refusals();
        if active
            .get(&self.key)
            .is_some_and(|s| Arc::ptr_eq(s, &self.state))
        {
            active.remove(&self.key);
        }
    }
}

/// Guard a connection in a write transaction. SQLite checks each statement
/// at preparation. The commit hook also prevents a cached statement from
/// committing a write after an unexpected rollback.
pub(crate) async fn raise(conn: &mut SqliteConnection) -> Result<Fence, sqlx::Error> {
    conn.clear_cached_statements().await?;
    // sqlx lends the handle by a command to the connection's worker: one before each lend keeps
    // the worker's queue in order (see fongo_sync_sqlite).
    conn.ping().await?;
    let mut handle = conn.lock_handle().await?;
    let raw = handle.as_raw_handle();
    let key = raw.as_ptr() as usize;
    let state = Arc::new(State::default());
    let guard = Fence {
        key,
        state: state.clone(),
    };
    refusals().insert(key, state.clone());
    let (committed, rolled_back) = (state.clone(), state);
    handle.set_commit_hook(move || {
        committed.ended.store(true, Ordering::SeqCst);
        false
    });
    handle.set_rollback_hook(move || rolled_back.ended.store(true, Ordering::SeqCst));
    // SAFETY: the handle is locked. The context is SQLite's own handle,
    // which outlives every callback even if the Rust guard is dropped.
    unsafe {
        ffi::sqlite3_set_authorizer(raw.as_ptr(), Some(authorize), raw.as_ptr().cast());
    }
    Ok(guard)
}

impl Fence {
    /// Remove the guard before commit or rollback. Report the first refusal
    /// or an unexpected end of the transaction.
    pub(crate) async fn lift(
        self,
        conn: &mut SqliteConnection,
    ) -> Result<Option<Refused>, sqlx::Error> {
        conn.ping().await?;
        let mut handle = conn.lock_handle().await?;
        let raw = handle.as_raw_handle();
        // SAFETY: the handle is locked; a null authorizer takes the fence's away.
        let outside = unsafe {
            ffi::sqlite3_set_authorizer(raw.as_ptr(), None, std::ptr::null_mut());
            ffi::sqlite3_get_autocommit(raw.as_ptr()) != 0
        };
        handle.remove_commit_hook();
        handle.remove_rollback_hook();
        let ended = outside || self.state.ended.load(Ordering::SeqCst);
        Ok(self
            .state
            .first
            .get()
            .cloned()
            .or(ended.then_some(Refused::TransactionEnded)))
    }
}

/// Whether an action only reads.
fn reads(action: c_int) -> bool {
    matches!(
        action,
        ffi::SQLITE_READ | ffi::SQLITE_SELECT | ffi::SQLITE_FUNCTION | ffi::SQLITE_RECURSIVE
    )
}

/// What the fence refuses of one action SQLite asks it of.
fn refuse(outside: bool, action: c_int, name: Option<&[u8]>, value: bool) -> Option<Refused> {
    match action {
        ffi::SQLITE_TRANSACTION => Some(Refused::TransactionStatement),
        _ if outside && !reads(action) => Some(Refused::TransactionEnded),
        ffi::SQLITE_PRAGMA if value => {
            let name = String::from_utf8_lossy(name?).to_ascii_lowercase();
            if !SETTINGS.contains(&name.as_str()) {
                None
            } else if name == "foreign_keys" {
                Some(Refused::ForeignKeys)
            } else {
                Some(Refused::Pragma { name })
            }
        }
        _ => None,
    }
}

unsafe extern "C" fn authorize(
    raw: *mut c_void,
    action: c_int,
    first: *const c_char,
    second: *const c_char,
    _database: *const c_char,
    _trigger: *const c_char,
) -> c_int {
    let raw = raw.cast::<ffi::sqlite3>();
    // SAFETY: SQLite passes back the handle `raise` gave it, of the connection preparing the
    // statement, and argument strings that are null or NUL-terminated for this call's length.
    let (outside, name) = unsafe {
        let name = (!first.is_null()).then(|| CStr::from_ptr(first).to_bytes());
        (ffi::sqlite3_get_autocommit(raw) != 0, name)
    };
    match refuse(outside, action, name, !second.is_null()) {
        Some(refused) => {
            if let Some(state) = refusals().get(&(raw as usize)) {
                let _ = state.first.set(refused);
            }
            ffi::SQLITE_DENY
        }
        None => ffi::SQLITE_OK,
    }
}

/// Whether a migration's error is the fence's refusal of a statement: SQLite's "not authorized"
/// for one prepared while the fence stood, or the commit hook's "constraint failed"
/// (`SQLITE_CONSTRAINT_COMMITHOOK`) for one prepared before the transaction ended and run again
/// after.
pub(crate) fn denied(error: &crate::BoxError) -> bool {
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(error.as_ref());
    while let Some(e) = source {
        if let Some(e) = e.downcast_ref::<sqlx::Error>()
            && matches!(
                e.as_database_error().and_then(|d| d.code()).as_deref(),
                Some("23" | "531")
            )
        {
            return true;
        }
        source = e.source();
    }
    false
}

/// What a migration's error becomes: SQLite's refusal of a `VACUUM` in a transaction says why
/// in the open's words.
pub(crate) fn vacuum_or(error: crate::BoxError) -> crate::BoxError {
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(error.as_ref());
    while let Some(e) = source {
        if e.to_string()
            .contains("cannot VACUUM from within a transaction")
        {
            return Box::new(Refused::Vacuum);
        }
        source = e.source();
    }
    error
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancellation_drops_refusals_even_if_the_worker_runs_later() {
        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        let key = conn.lock_handle().await.unwrap().as_raw_handle().as_ptr() as usize;
        let mut tx = conn.begin().await.unwrap();
        let guard = raise(&mut tx).await.unwrap();
        assert!(sqlx::query("COMMIT").execute(&mut *tx).await.is_err());
        drop(guard);
        assert!(!refusals().contains_key(&key), "retained a cancelled edit");

        // The worker can prepare a queued statement after cancellation,
        // including the rollback requested by dropping the transaction.
        assert!(sqlx::query("ROLLBACK").execute(&mut *tx).await.is_err());
        assert!(
            !refusals().contains_key(&key),
            "late refusal recreated the entry"
        );
        drop(tx);
        conn.close().await.unwrap();
    }

    #[tokio::test]
    async fn dropping_an_old_guard_preserves_the_new_guards_first_refusal() {
        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        let mut tx = conn.begin().await.unwrap();
        // Re-register on the same handle to model reuse of its address.
        let old = raise(&mut tx).await.unwrap();
        let current = raise(&mut tx).await.unwrap();
        let key = current.key;
        drop(old);
        for sql in ["PRAGMA foreign_keys = OFF", "COMMIT"] {
            assert!(sqlx::query(sql).execute(&mut *tx).await.is_err());
        }
        assert_eq!(
            current.lift(&mut tx).await.unwrap(),
            Some(Refused::ForeignKeys)
        );
        assert!(!refusals().contains_key(&key));
        tx.rollback().await.unwrap();
    }

    #[test]
    fn what_is_refused() {
        let pragma =
            |name: &str, value| refuse(false, ffi::SQLITE_PRAGMA, Some(name.as_bytes()), value);
        assert_eq!(pragma("Foreign_Keys", true), Some(Refused::ForeignKeys));
        assert_eq!(pragma("foreign_keys", false), None);
        assert_eq!(
            pragma("JOURNAL_MODE", true),
            Some(Refused::Pragma {
                name: "journal_mode".into()
            })
        );
        assert_eq!(pragma("user_version", true), None);
        assert_eq!(pragma("defer_foreign_keys", true), None);
        assert_eq!(
            refuse(false, ffi::SQLITE_TRANSACTION, Some(b"COMMIT"), false),
            Some(Refused::TransactionStatement)
        );
        assert_eq!(
            refuse(false, ffi::SQLITE_SAVEPOINT, Some(b"BEGIN"), true),
            None
        );
        assert_eq!(
            refuse(true, ffi::SQLITE_SAVEPOINT, Some(b"BEGIN"), true),
            Some(Refused::TransactionEnded)
        );
        assert_eq!(refuse(true, ffi::SQLITE_READ, Some(b"books"), true), None);
        assert_eq!(
            refuse(true, ffi::SQLITE_INSERT, Some(b"books"), false),
            Some(Refused::TransactionEnded)
        );
        assert_eq!(
            refuse(false, ffi::SQLITE_INSERT, Some(b"books"), false),
            None
        );
    }
}
