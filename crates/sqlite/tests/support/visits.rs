//! Counts what SQLite does on a connection, statement by statement: the statements it runs, the
//! steps of its virtual machine they take, the rows they step through in full scans of a table,
//! and the pages of the database they read. A row a statement visits costs steps, so steps grow
//! with the rows visited; but one step can read a whole table, as `count(*)` does, and only the
//! pages show that. Unlike times, all of them answer the same on a loaded machine.

use std::collections::BTreeMap;
use std::ffi::{CStr, c_int, c_uint, c_void};
use std::sync::{Arc, Mutex};

use libsqlite3_sys as ffi;
use sqlx::{Connection, SqliteConnection};

/// What statements cost: how many ran, the virtual machine steps they took, the rows they
/// stepped through in full scans, and the pages they read, found in SQLite's cache or not.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Cost {
    pub statements: u64,
    pub steps: u64,
    pub scanned: u64,
    pub pages: u64,
}

impl std::ops::AddAssign for Cost {
    fn add_assign(&mut self, other: Cost) {
        self.statements += other.statements;
        self.steps += other.steps;
        self.scanned += other.scanned;
        self.pages += other.pages;
    }
}

impl std::fmt::Display for Cost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} statements, {} steps, {} rows scanned, {} pages",
            self.statements, self.steps, self.scanned, self.pages
        )
    }
}

/// The cost of each statement text since counting began or was last taken.
#[derive(Debug, Clone, Default)]
pub struct Tally(pub BTreeMap<String, Cost>);

impl Tally {
    pub fn total(&self) -> Cost {
        let mut total = Cost::default();
        for cost in self.0.values() {
            total += *cost;
        }
        total
    }

    /// The statements that took the most steps, as a test's message: where the work went.
    pub fn busiest(&self, n: usize) -> String {
        let mut by_steps: Vec<(&String, &Cost)> = self.0.iter().collect();
        by_steps.sort_by_key(|(_, c)| std::cmp::Reverse(c.steps));
        by_steps
            .iter()
            .take(n)
            .map(|(text, c)| {
                let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
                let text: String = text.chars().take(160).collect();
                format!(
                    "{:>8} runs {:>10} steps {:>9} scanned {:>10} pages  {text}\n",
                    c.statements, c.steps, c.scanned, c.pages
                )
            })
            .collect()
    }
}

pub struct Visits {
    db: *mut ffi::sqlite3,
    state: Arc<Mutex<Tally>>,
}

/// Where [`Visits::take`] counts the pages read since the last statement finished: those a
/// statement still running read.
const UNFINISHED: &str = "(pages read by statements not finished)";

/// The pages `db` read since this was last asked, found in its cache or not, starting again.
///
/// # Safety
///
/// `db` is open.
unsafe fn pages(db: *mut ffi::sqlite3) -> u64 {
    let mut total = 0;
    for op in [
        ffi::SQLITE_DBSTATUS_CACHE_HIT,
        ffi::SQLITE_DBSTATUS_CACHE_MISS,
    ] {
        let (mut now, mut most) = (0, 0);
        // SAFETY: the caller's.
        unsafe { ffi::sqlite3_db_status(db, op, &mut now, &mut most, 1) };
        total += u64::try_from(now).unwrap_or(0);
    }
    total
}

/// What each statement prepared on `db` has counted since it was last read, read and started
/// again: statements a run left unfinished, or ran before counting began, count there.
///
/// # Safety
///
/// `db` is open, and runs nothing meanwhile.
unsafe fn unread(db: *mut ffi::sqlite3) -> Vec<(String, Cost)> {
    let mut found = Vec::new();
    // SAFETY: the caller's; each statement is one `db` holds, and lives until it is finalized.
    unsafe {
        let mut stmt = ffi::sqlite3_next_stmt(db, std::ptr::null_mut());
        while !stmt.is_null() {
            let steps = ffi::sqlite3_stmt_status(stmt, ffi::SQLITE_STMTSTATUS_VM_STEP, 1);
            let scanned = ffi::sqlite3_stmt_status(stmt, ffi::SQLITE_STMTSTATUS_FULLSCAN_STEP, 1);
            let text = ffi::sqlite3_sql(stmt);
            if (steps > 0 || scanned > 0) && !text.is_null() {
                found.push((
                    CStr::from_ptr(text).to_string_lossy().into_owned(),
                    Cost {
                        statements: 0,
                        steps: u64::try_from(steps).unwrap_or(0),
                        scanned: u64::try_from(scanned).unwrap_or(0),
                        pages: 0,
                    },
                ));
            }
            stmt = ffi::sqlite3_next_stmt(db, stmt);
        }
    }
    found
}

unsafe extern "C" fn profiled(
    kind: c_uint,
    ctx: *mut c_void,
    stmt: *mut c_void,
    _: *mut c_void,
) -> c_int {
    if kind != ffi::SQLITE_TRACE_PROFILE as c_uint {
        return 0;
    }
    // SAFETY: `ctx` is the tally `watch` leaked for the life of the connection, and `stmt` the
    // statement that just finished a run, whose counters and text live as long as it does.
    let state = unsafe { &*ctx.cast::<Mutex<Tally>>() };
    let stmt = stmt.cast::<ffi::sqlite3_stmt>();
    // The pages since the last statement finished are this one's: statements run one at a time.
    let (steps, scanned, pages, text) = unsafe {
        (
            ffi::sqlite3_stmt_status(stmt, ffi::SQLITE_STMTSTATUS_VM_STEP, 1),
            ffi::sqlite3_stmt_status(stmt, ffi::SQLITE_STMTSTATUS_FULLSCAN_STEP, 1),
            pages(ffi::sqlite3_db_handle(stmt)),
            ffi::sqlite3_sql(stmt),
        )
    };
    let text = if text.is_null() {
        String::new()
    } else {
        unsafe { CStr::from_ptr(text) }
            .to_string_lossy()
            .into_owned()
    };
    let mut tally = state.lock().unwrap();
    *tally.0.entry(text).or_default() += Cost {
        statements: 1,
        steps: u64::try_from(steps).unwrap_or(0),
        scanned: u64::try_from(scanned).unwrap_or(0),
        pages,
    };
    0
}

impl Visits {
    /// Starts counting on `conn`, in place of any other trace on it. What statements prepared
    /// before counted is forgotten.
    pub async fn watch(conn: &mut SqliteConnection) -> Visits {
        // Without the ping, a run of these can leave sqlx unlock commands to answer later.
        conn.ping().await.unwrap();
        let mut handle = conn.lock_handle().await.unwrap();
        let db = handle.as_raw_handle().as_ptr();
        let state = Arc::new(Mutex::new(Tally::default()));
        let ctx = Arc::into_raw(state.clone()) as *mut c_void;
        // SAFETY: the handle is locked; the tally outlives the connection, being leaked here.
        let status = unsafe {
            ffi::sqlite3_trace_v2(db, ffi::SQLITE_TRACE_PROFILE as c_uint, Some(profiled), ctx)
        };
        assert_eq!(status, ffi::SQLITE_OK);
        // SAFETY: the handle is locked.
        drop(unsafe { unread(db) });
        // SAFETY: the handle is locked.
        unsafe { pages(db) };
        Visits { db, state }
    }

    /// What every statement cost since counting began or the last `take`, starting again. Its
    /// connection must be open and running nothing.
    pub fn take(&self) -> Tally {
        let mut tally = self.state.lock().unwrap();
        // SAFETY: the caller keeps the connection open and running nothing.
        for (text, cost) in unsafe { unread(self.db) } {
            *tally.0.entry(text).or_default() += cost;
        }
        // SAFETY: as above.
        let pages = unsafe { pages(self.db) };
        if pages > 0 {
            tally.0.entry(UNFINISHED.into()).or_default().pages += pages;
        }
        std::mem::take(&mut *tally)
    }
}
