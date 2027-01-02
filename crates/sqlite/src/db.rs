//! The only place that talks to SQLite. Every operation locks the connection and works on its
//! raw handle synchronously, so that the evaluator's questions are answered by direct queries
//! inside the operation's transaction. Prepared statements are kept for the length of one
//! operation.

use std::borrow::Cow;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::ffi::{CStr, CString, c_char, c_int};
use std::ptr::{self, NonNull};

use fongo_sync_core::{Gid, Value};
use libsqlite3_sys as ffi;

use crate::error::{Error, Result};
use crate::marks;
use crate::replica::meta_set;
use crate::store::APPLYING;

/// An application statement that can safely be followed by more work.
pub(crate) enum ApplicationWrite {
    Changed(u64),
    Refused(i32),
    /// Not made: the database would carry the value it moves into a synced row that is to hold
    /// another.
    Followed,
}

/// The longest text, blob or row SQLite stores unless it is compiled otherwise, in bytes.
const LONGEST: c_int = 1_000_000_000;

/// How an operation makes its writes to the application's tables.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Writes {
    /// As they are. SQLite undoes a write it refuses, but does not always show that it did.
    Plain,
    /// As they are, and one was refused after it changed something, or left a deferred foreign
    /// key violated: the operation is undone and starts again with each write apart.
    Repeat,
    /// Each in a savepoint of its own, so that undoing one is certain.
    Apart,
}

/// Whether an operation finds out what else each of its writes to the application's tables
/// changes, through triggers of the application's and foreign keys.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Watching {
    /// It does not.
    No,
    /// A write changed more than its own rows where that may be a synced row: the operation is
    /// undone and starts again, watching.
    Wanted,
    /// Each write is rehearsed first; see [`Db::rehearse`].
    Yes,
}

/// Whether the capture triggers mark what an operation writes to the application's tables. The
/// setting that has them mark nothing is written before the operation's first such write, so an
/// operation that makes none writes nothing for it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Capture {
    /// They mark every write.
    On,
    /// They are to mark nothing, and the operation has made no write yet.
    Pausing,
    /// They mark nothing.
    Paused,
}

pub(crate) struct Db {
    raw: NonNull<ffi::sqlite3>,
    statements: RefCell<HashMap<String, NonNull<ffi::sqlite3_stmt>>>,
    /// The first failure of a read made where no error can be returned (an answer to the
    /// evaluator); every later step of the operation fails with it.
    failed: RefCell<Option<Error>>,
    /// How many texts read so far were not UTF-8, and so were read altered.
    altered: Cell<u64>,
    /// In a debug build, the rows changed by statements that may write the facts, and the
    /// rollbacks, which may undo such writes; see [`Db::facts_written`].
    facts_written: Cell<u64>,
    writes: Cell<Writes>,
    watching: Cell<Watching>,
    /// Whether the last write to an application's table changed more rows than its own.
    strayed: Cell<bool>,
    /// While application writes are made in a savepoint their maker may undo, whether it must:
    /// one was refused and may have left something. See [`Db::undoable`].
    spoiled: Cell<Option<bool>>,
    /// The kernel's settings, all `fongo_meta` holds but the application's, while nothing has
    /// written them since they were read whole; see [`Db::hold_settings`].
    settings: RefCell<Option<BTreeMap<String, Value>>>,
    capture: Cell<Capture>,
    /// The collections, by index, of which a REPLACE may remove a row that no trigger tells of: with
    /// `recursive_triggers` off it runs no delete trigger, and capture cannot look for the row in a
    /// unique index on an expression it does not read. [`crate::tables::others_write`] finds them,
    /// before any write is rehearsed.
    pub(crate) untold: RefCell<Vec<usize>>,
    /// Whether anything a write sets off may replace a row, as far as is known.
    pub(crate) replaces: Cell<bool>,
    /// Whether the database was found to have a journal; see [`Db::journaled`].
    journaled: Cell<bool>,
    /// Whether a connection that stores less than any value may write; see [`Db::stores_all`].
    #[cfg(feature = "testing")]
    pub(crate) lowered: Cell<bool>,
}

impl Db {
    /// # Safety
    /// `raw` must be an open connection that nothing else uses while this lives.
    pub(crate) unsafe fn new(raw: NonNull<ffi::sqlite3>) -> Db {
        Db {
            raw,
            statements: RefCell::new(HashMap::new()),
            failed: RefCell::new(None),
            altered: Cell::new(0),
            facts_written: Cell::new(0),
            writes: Cell::new(Writes::Plain),
            watching: Cell::new(Watching::No),
            strayed: Cell::new(false),
            spoiled: Cell::new(None),
            settings: RefCell::new(None),
            capture: Cell::new(Capture::On),
            untold: RefCell::new(Vec::new()),
            replaces: Cell::new(true),
            journaled: Cell::new(false),
            #[cfg(feature = "testing")]
            lowered: Cell::new(false),
        }
    }

    fn failure(&self) -> Error {
        // SAFETY: the handle is open and used by this thread only.
        unsafe {
            let code = ffi::sqlite3_extended_errcode(self.raw.as_ptr());
            let message = CStr::from_ptr(ffi::sqlite3_errmsg(self.raw.as_ptr()))
                .to_string_lossy()
                .into_owned();
            Error::Sqlite { code, message }
        }
    }

    fn statement(&self, sql: &str) -> Result<NonNull<ffi::sqlite3_stmt>> {
        if let Some(stmt) = self.statements.borrow().get(sql) {
            return Ok(*stmt);
        }
        let mut stmt = ptr::null_mut();
        let len =
            c_int::try_from(sql.len()).map_err(|_| Error::Corrupt("statement too long".into()))?;
        // SAFETY: `sql` outlives the call, which copies what it needs.
        let status = unsafe {
            ffi::sqlite3_prepare_v3(
                self.raw.as_ptr(),
                sql.as_ptr().cast::<c_char>(),
                len,
                ffi::SQLITE_PREPARE_PERSISTENT,
                &mut stmt,
                ptr::null_mut(),
            )
        };
        if status != ffi::SQLITE_OK {
            return Err(self.failure());
        }
        let Some(stmt) = NonNull::new(stmt) else {
            return Err(Error::Corrupt(format!("no statement in {sql}")));
        };
        self.statements.borrow_mut().insert(sql.to_string(), stmt);
        Ok(stmt)
    }

    /// Binds `params` to `stmt`, and null to the parameters past them, which may hold a number of
    /// the run before; see [`Db::unbind`].
    fn bind(&self, stmt: NonNull<ffi::sqlite3_stmt>, params: &[Value]) -> Result<()> {
        let s = stmt.as_ptr();
        // SAFETY: the statement is prepared and is not running.
        unsafe {
            for at in params.len() as c_int + 1..=ffi::sqlite3_bind_parameter_count(s) {
                ffi::sqlite3_bind_null(s, at);
            }
        }
        for (i, param) in params.iter().enumerate() {
            let at =
                c_int::try_from(i + 1).map_err(|_| Error::Corrupt("too many parameters".into()))?;
            // SAFETY: SQLite copies text and blobs bound as transient before returning.
            let status = unsafe {
                match param {
                    Value::Null => ffi::sqlite3_bind_null(s, at),
                    Value::Int(v) => ffi::sqlite3_bind_int64(s, at, *v),
                    Value::Real(v) => ffi::sqlite3_bind_double(s, at, *v),
                    Value::Text(v) => ffi::sqlite3_bind_text64(
                        s,
                        at,
                        v.as_ptr().cast::<c_char>(),
                        v.len() as u64,
                        ffi::SQLITE_TRANSIENT(),
                        ffi::SQLITE_UTF8 as u8,
                    ),
                    Value::Blob(v) if v.is_empty() => ffi::sqlite3_bind_zeroblob(s, at, 0),
                    Value::Blob(v) => ffi::sqlite3_bind_blob64(
                        s,
                        at,
                        v.as_ptr().cast(),
                        v.len() as u64,
                        ffi::SQLITE_TRANSIENT(),
                    ),
                    Value::Ref(g) => ffi::sqlite3_bind_blob64(
                        s,
                        at,
                        g.0.as_ptr().cast(),
                        16,
                        ffi::SQLITE_TRANSIENT(),
                    ),
                }
            };
            if status != ffi::SQLITE_OK {
                return Err(self.failure());
            }
        }
        Ok(())
    }

    /// Frees the texts and blobs of `params`, bound to `stmt`, which is reset.
    ///
    /// Not `sqlite3_clear_bindings`: SQLite 3.54 has a statement that compares a column with a
    /// parameter planned again where a small integer comes or goes there, and that call has it
    /// planned again whatever was bound, which doubled the time of a collect and of an apply. A
    /// number left bound holds no memory, and [`Db::bind`] replaces it.
    fn unbind(&self, stmt: NonNull<ffi::sqlite3_stmt>, params: &[Value]) {
        for (at, param) in (1..).zip(params) {
            if matches!(param, Value::Text(_) | Value::Blob(_) | Value::Ref(_)) {
                // SAFETY: the statement is prepared and reset. A parameter it does not have is
                // refused, which changes nothing.
                unsafe { ffi::sqlite3_bind_null(stmt.as_ptr(), at) };
            }
        }
    }

    fn column(&self, stmt: *mut ffi::sqlite3_stmt, i: c_int) -> Value {
        // SAFETY: `stmt` has a row, and `i` is one of its columns; text and blob pointers are
        // read before the statement moves on.
        unsafe {
            match ffi::sqlite3_column_type(stmt, i) {
                ffi::SQLITE_INTEGER => Value::Int(ffi::sqlite3_column_int64(stmt, i)),
                ffi::SQLITE_FLOAT => Value::Real(ffi::sqlite3_column_double(stmt, i)),
                ffi::SQLITE_TEXT => {
                    let text = ffi::sqlite3_column_text(stmt, i);
                    let len = ffi::sqlite3_column_bytes(stmt, i) as usize;
                    if text.is_null() {
                        Value::Text(String::new())
                    } else {
                        let bytes = std::slice::from_raw_parts(text, len);
                        let text = String::from_utf8_lossy(bytes);
                        if matches!(text, Cow::Owned(_)) {
                            self.altered.set(self.altered.get() + 1);
                        }
                        Value::Text(text.into_owned())
                    }
                }
                ffi::SQLITE_BLOB => {
                    let blob = ffi::sqlite3_column_blob(stmt, i);
                    let len = ffi::sqlite3_column_bytes(stmt, i) as usize;
                    if blob.is_null() {
                        Value::Blob(Vec::new())
                    } else {
                        Value::Blob(std::slice::from_raw_parts(blob.cast::<u8>(), len).to_vec())
                    }
                }
                _ => Value::Null,
            }
        }
    }

    fn run(&self, sql: &str, params: &[Value], mut row: impl FnMut(&[Value])) -> Result<()> {
        if let Some(e) = self.failed.borrow().as_ref() {
            return Err(Error::Corrupt(format!("an earlier read failed: {e}")));
        }
        let stmt = self.statement(sql)?;
        let s = stmt.as_ptr();
        let changes = self.total_changes();
        let outcome = self.bind(stmt, params).and_then(|()| {
            // SAFETY: the statement is prepared and bound.
            let width = unsafe { ffi::sqlite3_column_count(s) };
            let mut values = Vec::with_capacity(width as usize);
            loop {
                match unsafe { ffi::sqlite3_step(s) } {
                    ffi::SQLITE_ROW => {
                        values.clear();
                        values.extend((0..width).map(|i| self.column(s, i)));
                        row(&values);
                    }
                    ffi::SQLITE_DONE => return Ok(()),
                    _ => return Err(self.failure()),
                }
            }
        });
        if cfg!(debug_assertions) {
            self.note_facts_written(sql, s);
        }
        if rolls_back(sql) || self.total_changes() != changes && sql.contains("fongo_meta") {
            self.settings.take();
        }
        // SAFETY: resetting a statement that failed returns its error again, already read.
        unsafe {
            ffi::sqlite3_reset(s);
        }
        self.unbind(stmt, params);
        outcome
    }

    /// Reads the kernel's settings whole, unless they are held, for [`crate::replica::meta_get`] to
    /// answer from until another statement changes them, a rollback may have, or an application's
    /// table is written, whose triggers run what they like. `fongo_meta` is there. The keys left
    /// to the application are passed over, whatever they hold.
    pub(crate) fn hold_settings(&self) -> Result<()> {
        if self.settings.borrow().is_some() {
            return Ok(());
        }
        let mut settings = BTreeMap::new();
        for mut r in self.query(
            "SELECT key, value FROM main.fongo_meta WHERE key < 'app:'
             UNION ALL
             SELECT key, value FROM main.fongo_meta WHERE key >= 'app;'",
            &[],
        )? {
            let value = r.pop().unwrap_or(Value::Null);
            if let Some(Value::Text(key)) = r.pop() {
                settings.insert(key, value);
            }
        }
        self.settings.replace(Some(settings));
        Ok(())
    }

    /// The settings held, `None` where they are to be read from `fongo_meta`.
    pub(crate) fn settings(&self) -> &RefCell<Option<BTreeMap<String, Value>>> {
        &self.settings
    }

    /// Whether the capture triggers mark what the operation writes.
    pub(crate) fn capture(&self) -> Capture {
        self.capture.get()
    }

    pub(crate) fn set_capture(&self, capture: Capture) {
        self.capture.set(capture);
    }

    /// Has the capture triggers mark nothing from here on, where the operation is to.
    pub(crate) fn pause_capture(&self) -> Result<()> {
        if self.capture.get() == Capture::Pausing {
            meta_set(self, APPLYING, Value::Int(1))?;
            self.capture.set(Capture::Paused);
        }
        Ok(())
    }

    /// The rows `sql` returns.
    pub(crate) fn query(&self, sql: &str, params: &[Value]) -> Result<Vec<Vec<Value>>> {
        let mut out = Vec::new();
        self.run(sql, params, |row| out.push(row.to_vec()))?;
        Ok(out)
    }

    /// The rows `sql` returns, each with whether a text of it was read altered, not being UTF-8.
    pub(crate) fn query_noting(
        &self,
        sql: &str,
        params: &[Value],
    ) -> Result<Vec<(Vec<Value>, bool)>> {
        let mut out = Vec::new();
        let mut before = self.altered.get();
        self.run(sql, params, |row| {
            let now = self.altered.get();
            out.push((row.to_vec(), now != before));
            before = now;
        })?;
        Ok(out)
    }

    /// How many texts read so far were not UTF-8: a read between two equal counts altered none.
    pub(crate) fn altered(&self) -> u64 {
        self.altered.get()
    }

    /// How many rows `sql` changed.
    pub(crate) fn exec(&self, sql: &str, params: &[Value]) -> Result<u64> {
        self.run(sql, params, |_| {})?;
        // SAFETY: the handle is open and used by this thread only.
        Ok(unsafe { ffi::sqlite3_changes64(self.raw.as_ptr()) } as u64)
    }

    /// A read whose failure cannot be returned to the caller: it is kept, and the operation fails
    /// at its next step.
    pub(crate) fn answer(&self, sql: &str, params: &[Value]) -> Vec<Vec<Value>> {
        match self.query(sql, params) {
            Ok(rows) => rows,
            Err(e) => {
                self.fail(e);
                Vec::new()
            }
        }
    }

    pub(crate) fn fail(&self, error: Error) {
        self.failed.borrow_mut().get_or_insert(error);
    }

    /// Fails if a read made through [`Db::answer`] failed.
    pub(crate) fn check(&self) -> Result<()> {
        match self.failed.borrow().as_ref() {
            Some(e) => Err(Error::Corrupt(format!("a read failed: {e}"))),
            None => Ok(()),
        }
    }

    /// Whether `sql` prepares; the statement is not run.
    pub(crate) fn prepares(&self, sql: &str) -> Result<()> {
        let mut stmt = ptr::null_mut();
        let len =
            c_int::try_from(sql.len()).map_err(|_| Error::Corrupt("statement too long".into()))?;
        // SAFETY: `sql` outlives the call, and the statement it makes is finalized here.
        let status = unsafe {
            let status = ffi::sqlite3_prepare_v2(
                self.raw.as_ptr(),
                sql.as_ptr().cast::<c_char>(),
                len,
                &mut stmt,
                ptr::null_mut(),
            );
            ffi::sqlite3_finalize(stmt);
            status
        };
        if status != ffi::SQLITE_OK {
            return Err(self.failure());
        }
        Ok(())
    }

    /// The collating sequence of a column of a table of the main database, or `None` where the
    /// table has no such column.
    pub(crate) fn collation(&self, table: &str, column: &str) -> Result<Option<String>> {
        let name = |text: &str| {
            CString::new(text).map_err(|_| Error::Registry(format!("`{text}` holds a NUL")))
        };
        let (table, column) = (name(table)?, name(column)?);
        let mut collation: *const c_char = ptr::null();
        // SAFETY: the names are NUL-terminated and outlive the call; the name it answers with
        // is copied before anything else runs on the handle.
        unsafe {
            let status = ffi::sqlite3_table_column_metadata(
                self.raw.as_ptr(),
                c"main".as_ptr(),
                table.as_ptr(),
                column.as_ptr(),
                ptr::null_mut(),
                &mut collation,
                ptr::null_mut(),
                ptr::null_mut(),
                ptr::null_mut(),
            );
            if status != ffi::SQLITE_OK || collation.is_null() {
                return Ok(None);
            }
            Ok(Some(
                CStr::from_ptr(collation).to_string_lossy().into_owned(),
            ))
        }
    }

    /// The longest text or blob this connection stores.
    pub(crate) fn length_limit(&self) -> usize {
        // SAFETY: the handle is open; a negative value reads the limit without changing it.
        let limit = unsafe { ffi::sqlite3_limit(self.raw.as_ptr(), ffi::SQLITE_LIMIT_LENGTH, -1) };
        usize::try_from(limit).unwrap_or(0)
    }

    /// Refuses a connection that stores less than SQLite does by default, or, where the library
    /// was compiled to store less, than it can: a value from another device, or a row and what the
    /// kernel records of it, might not fit. No statement; asked at each operation, since the
    /// application can lower the limit between two.
    fn stores_all(&self) -> Result<()> {
        #[cfg(feature = "testing")]
        if self.lowered.get() {
            return Ok(());
        }
        let limit = |to: c_int| {
            // SAFETY: the handle is open and used by this thread only; a negative value reads the
            // limit without changing it.
            unsafe { ffi::sqlite3_limit(self.raw.as_ptr(), ffi::SQLITE_LIMIT_LENGTH, to) }
        };
        let allowed = limit(-1);
        if allowed >= LONGEST {
            return Ok(());
        }
        // The compiled limit is told only by a limit set past it, which SQLite brings down to it.
        limit(c_int::MAX);
        let needed = limit(allowed).min(LONGEST);
        if allowed >= needed {
            return Ok(());
        }
        Err(Error::LengthLimit {
            needed: needed.into(),
            allowed: allowed.into(),
        })
    }

    /// The most variables a statement on this connection binds.
    pub(crate) fn variable_limit(&self) -> usize {
        // SAFETY: the handle is open; a negative value reads the limit without changing it.
        let limit =
            unsafe { ffi::sqlite3_limit(self.raw.as_ptr(), ffi::SQLITE_LIMIT_VARIABLE_NUMBER, -1) };
        usize::try_from(limit).unwrap_or(0)
    }

    /// Runs `work`, which only reads, inside a savepoint, so that it reads one state of the
    /// database. Outside a transaction it begins one deferred, which takes no lock until its first
    /// read; `work` must not write, and one that does runs in [`Db::atomically_writing`].
    pub(crate) fn reading<T>(&self, work: impl FnOnce(&Db) -> Result<T>) -> Result<T> {
        self.atomically(work)
    }

    /// Runs `work` inside a savepoint: everything it does is kept, or none of it is.
    fn atomically<T>(&self, work: impl FnOnce(&Db) -> Result<T>) -> Result<T> {
        // What an operation before this one read, or left undone, is not this one's.
        self.settings.take();
        self.capture.set(Capture::On);
        self.exec("SAVEPOINT fongo", &[])?;
        let outcome = work(self).and_then(|out| {
            self.check()?;
            self.exec("RELEASE fongo", &[])?;
            Ok(out)
        });
        if outcome.is_err() {
            // An interrupted statement may already have ended the transaction, so none of these
            // is required to succeed. Work not known to be undone must not run again, nor be left
            // for a COMMIT to keep: the transaction it is in ends with it.
            if self.exec_unchecked("ROLLBACK TO fongo").is_err() {
                self.writes.set(Writes::Plain);
                self.watching.set(Watching::No);
                let _ = self.exec_unchecked("ROLLBACK");
            } else {
                let _ = self.exec_unchecked("RELEASE fongo");
            }
        }
        outcome
    }

    /// [`Db::atomically`], taking the write lock first when no transaction is open, so that while
    /// another connection writes it waits in the busy handler rather than fail at its first write.
    /// `work` may run three times, each run but the last undone; see [`Db::write_application`] and
    /// [`Db::watch`]. A database that undoes nothing, or a connection that does not store every
    /// value, is refused before `work` runs at all, leaving the caller's transaction as it was.
    pub(crate) fn atomically_writing<T>(&self, work: impl FnMut(&Db) -> Result<T>) -> Result<T> {
        self.stores_all()?;
        if self.in_transaction() {
            self.journaled()?;
            return self.repeating(work);
        }
        self.exec("BEGIN IMMEDIATE", &[])?;
        let outcome = self
            .journaled()
            .and_then(|()| self.repeating(work))
            .and_then(|out| self.exec("COMMIT", &[]).map(|_| out));
        if outcome.is_err() {
            let _ = self.exec_unchecked("ROLLBACK");
        }
        outcome
    }

    /// [`Db::atomically`], and once more, with each application write apart, if the first run
    /// was undone for a write that only that can undo alone, and once more, with each rehearsed,
    /// if a run was undone for what a write changed besides. A run that succeeded, whatever
    /// refusal it passed over, was not undone and must not run again. The mode is this call's
    /// alone: it starts with writes as they are and puts back what it found.
    fn repeating<T>(&self, mut work: impl FnMut(&Db) -> Result<T>) -> Result<T> {
        let found = self.writes.replace(Writes::Plain);
        let watched = self.watching.replace(Watching::No);
        let owing = self.owes_parents();
        // Each of the two modes is taken up once, so there are three runs at most.
        let outcome = loop {
            self.spoiled.set(None);
            let outcome = self.atomically(|db| {
                let out = work(db)?;
                if self.writes.get() != Writes::Apart && !owing && self.owes_parents() {
                    self.writes.set(Writes::Repeat);
                    return Err(Error::Sqlite {
                        code: ffi::SQLITE_CONSTRAINT_FOREIGNKEY,
                        message: "a deferred foreign key is violated".into(),
                    });
                }
                Ok(out)
            });
            let apart = self.writes.get() == Writes::Repeat;
            let watch = self.watching.get() == Watching::Wanted;
            if outcome.is_ok() || !(apart || watch) || !self.in_transaction() {
                break outcome;
            }
            if apart {
                self.writes.set(Writes::Apart);
            }
            if watch {
                self.watching.set(Watching::Yes);
            }
        };
        self.writes.set(found);
        self.watching.set(watched);
        outcome
    }

    /// Refuses a database without a journal. There `ROLLBACK TO` reports success and undoes
    /// nothing, and `ROLLBACK` only what has not reached the file, nothing in memory: an operation
    /// that failed, or one to be run again, would stand half done, the marks of edits yet to be
    /// sent gone and capture off. Every other mode undoes what a running program did; with MEMORY
    /// one that dies as it commits can leave the file malformed, as a write of the application's
    /// can. The mode is read once for as long as this has the connection to itself, since only a
    /// statement of the application's changes it.
    fn journaled(&self) -> Result<()> {
        if self.journaled.get() {
            return Ok(());
        }
        let mode = self.query("PRAGMA main.journal_mode", &[])?;
        let mode = mode.first().and_then(|r| r.first());
        if matches!(mode, Some(Value::Text(mode)) if !mode.eq_ignore_ascii_case("off")) {
            self.journaled.set(true);
            return Ok(());
        }
        Err(Error::Sqlite {
            code: ffi::SQLITE_ABORT,
            message: "the sync kernel writes nothing to a database with PRAGMA journal_mode=OFF, \
                      in which SQLite cannot undo a write that fails; use another journal mode"
                .into(),
        })
    }

    /// Whether the operation is to rehearse its writes to the application's tables.
    pub(crate) fn watching(&self) -> bool {
        self.watching.get() == Watching::Yes
    }

    /// Whether the last write to an application's table changed more rows than its own, through a
    /// trigger of the application's or a foreign key. It costs no statement.
    pub(crate) fn strayed(&self) -> bool {
        self.strayed.get()
    }

    /// The error that has the operation undone and started again with its writes rehearsed.
    pub(crate) fn watch(&self) -> Error {
        self.watching.set(Watching::Wanted);
        Error::Sqlite {
            code: ffi::SQLITE_ABORT,
            message: "a write changed rows besides its own".into(),
        }
    }

    /// Makes a write to an application's table with the capture triggers marking, has `seen` read
    /// what it did, given the number of the last write counted before it, and undoes it, which
    /// [`Db::journaled`] has made sure the database can. `None` where it refuses the write.
    ///
    /// The savepoint `fongo_rehearsal` stays open, for the write itself to be undone to where it
    /// turns out to do otherwise, and is the caller's to release.
    pub(crate) fn rehearse<T>(
        &self,
        sql: &str,
        params: &[Value],
        seen: impl FnOnce(&Db, i64) -> Result<T>,
    ) -> Result<Option<T>> {
        // Undone, the pause would be too, while the kernel takes it to stand.
        self.pause_capture()?;
        self.exec("SAVEPOINT fongo_rehearsal", &[])?;
        meta_set(self, APPLYING, Value::Int(0))?;
        let before = marks::written(self)?;
        // A REPLACE runs no delete trigger for a row it removes at another key, which only a mark
        // made before the write tells of, and none is where the row has one. So no row has.
        self.exec("DELETE FROM main.fongo_dirty", &[])?;
        self.settings.take();
        let out = match self.exec(sql, params) {
            Ok(_) => Some(seen(self, before)?),
            Err(Error::Sqlite { code, .. }) if refuses(code) && self.in_transaction() => None,
            Err(e) => return Err(e),
        };
        self.exec("ROLLBACK TO fongo_rehearsal", &[])?;
        Ok(out)
    }

    fn in_transaction(&self) -> bool {
        // SAFETY: the handle is open and used by this thread only.
        unsafe { ffi::sqlite3_get_autocommit(self.raw.as_ptr()) == 0 }
    }

    fn total_changes(&self) -> i64 {
        // SAFETY: the handle is open and used by this thread only.
        unsafe { ffi::sqlite3_total_changes64(self.raw.as_ptr()) }
    }

    /// Whether a deferred foreign key is violated, which would fail a COMMIT now. It runs no
    /// statement. SQLite says whether there is any, not how many.
    fn owes_parents(&self) -> bool {
        let (mut now, mut highest) = (0, 0);
        // SAFETY: the handle is open and used by this thread only; both numbers outlive the call.
        unsafe {
            ffi::sqlite3_db_status(
                self.raw.as_ptr(),
                ffi::SQLITE_DBSTATUS_DEFERRED_FKS,
                &mut now,
                &mut highest,
                0,
            );
        }
        now != 0
    }

    /// Writes to an application's table. A refused write leaves its row waiting, so all it did
    /// must be undone first. SQLite undoes a statement that a constraint refuses, but
    /// RAISE(FAIL) and ON CONFLICT FAIL keep what the statement wrote before them, and the count
    /// of changes takes in work that was undone. So a refusal is known to be clean only where
    /// that count stood still, or a foreign key was violated, which always aborts the statement.
    /// Otherwise the operation starts again with a savepoint around each write, which no other
    /// operation pays for.
    ///
    /// Apart, a write that leaves a deferred foreign key violated is refused too, as COMMIT
    /// would otherwise fail for it; with writes as they are, [`Db::repeating`] finds that one
    /// did once a later write has had the chance to mend it. Where one was violated before the
    /// write, nothing tells whether it added another, and it stands.
    ///
    /// A trigger that fails after changes were made still ends the operation with its error, as
    /// RAISE(ROLLBACK), which ends the transaction, always does. Between [`Db::undoable`] and
    /// [`Db::spoiled`] it is refused like any other: what it left is undone with the rest.
    pub(crate) fn write_application(
        &self,
        sql: &str,
        params: &[Value],
    ) -> Result<ApplicationWrite> {
        self.pause_capture()?;
        self.settings.take();
        self.strayed.set(false);
        let apart = self.writes.get() == Writes::Apart;
        if apart {
            self.exec("SAVEPOINT fongo_write", &[])?;
        }
        let owing = self.owes_parents();
        let before = self.total_changes();
        let written = match self.exec(sql, params) {
            Ok(_) if apart && !owing && self.owes_parents() => {
                ApplicationWrite::Refused(ffi::SQLITE_CONSTRAINT_FOREIGNKEY)
            }
            Ok(n) => {
                let all = u64::try_from(self.total_changes() - before).unwrap_or(0);
                self.strayed.set(all > n);
                ApplicationWrite::Changed(n)
            }
            Err(e) => {
                let Error::Sqlite { code, message } = &e else {
                    return Err(e);
                };
                if !refuses(*code) || !self.in_transaction() {
                    return Err(e);
                }
                let clean =
                    *code == ffi::SQLITE_CONSTRAINT_FOREIGNKEY || self.total_changes() == before;
                let undoable = self.spoiled.get().is_some();
                if !clean && !by_constraint(*code, message) {
                    if !undoable {
                        return Err(e);
                    }
                    if !apart {
                        self.spoiled.set(Some(true));
                    }
                } else if !clean && !apart {
                    self.writes.set(Writes::Repeat);
                    return Err(e);
                }
                ApplicationWrite::Refused(*code)
            }
        };
        if apart {
            if matches!(written, ApplicationWrite::Refused(_)) {
                self.exec("ROLLBACK TO fongo_write", &[])?;
            }
            self.exec("RELEASE fongo_write", &[])?;
        }
        Ok(written)
    }

    /// Says that the application writes from here on are in a savepoint that can be undone.
    pub(crate) fn undoable(&self) {
        self.spoiled.set(Some(false));
    }

    /// Whether the writes since [`Db::undoable`] must be undone, which ends what it said.
    pub(crate) fn spoiled(&self) -> bool {
        self.spoiled.take() == Some(true)
    }

    fn exec_unchecked(&self, sql: &str) -> Result<()> {
        let stmt = self.statement(sql)?;
        // SAFETY: the statement is prepared and takes no parameters.
        let done = unsafe { ffi::sqlite3_step(stmt.as_ptr()) } == ffi::SQLITE_DONE;
        let outcome = if done { Ok(()) } else { Err(self.failure()) };
        // SAFETY: resetting a statement that failed returns its error again, already read.
        unsafe {
            ffi::sqlite3_reset(stmt.as_ptr());
        }
        if cfg!(debug_assertions) {
            self.note_facts_written(sql, stmt.as_ptr());
        }
        if rolls_back(sql) {
            self.settings.take();
        }
        outcome
    }

    /// Counts what `sql`, just run as `stmt`, may have changed of the facts: the rows it changed
    /// if it writes and names a table of them, and one for a rollback.
    fn note_facts_written(&self, sql: &str, stmt: *mut ffi::sqlite3_stmt) {
        // SAFETY: the statement is prepared; reading whether it writes changes nothing.
        let writes = unsafe { ffi::sqlite3_stmt_readonly(stmt) } == 0;
        let names = ["fongo_claims", "fongo_shadow", "fongo_alias"]
            .iter()
            .any(|t| sql.contains(t));
        if rolls_back(sql) {
            self.facts_written.set(self.facts_written.get() + 1);
        } else if writes && names {
            // SAFETY: the handle is open and used by this thread only.
            let changed = unsafe { ffi::sqlite3_changes64(self.raw.as_ptr()) };
            self.facts_written
                .set(self.facts_written.get() + u64::try_from(changed).unwrap_or(0));
        }
    }

    /// In a debug build, how many rows the statements that may write the facts have changed and
    /// how many rollbacks ran, since this opened: a read between two equal counts saw the facts
    /// unchanged. Always 0 in a release build.
    pub(crate) fn facts_written(&self) -> u64 {
        self.facts_written.get()
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        for (_, stmt) in self.statements.borrow_mut().drain() {
            // SAFETY: each statement was prepared on this handle and is finalized once.
            unsafe {
                ffi::sqlite3_finalize(stmt.as_ptr());
            }
        }
    }
}

/// Whether `sql` undoes what statements before it did.
fn rolls_back(sql: &str) -> bool {
    let words = sql.trim_start().as_bytes();
    words.len() >= 8 && words[..8].eq_ignore_ascii_case(b"ROLLBACK")
}

/// Whether SQLite failed a write for what it wrote, rather than for the state of the database.
fn refuses(code: c_int) -> bool {
    matches!(
        code & 0xff,
        ffi::SQLITE_CONSTRAINT
            | ffi::SQLITE_ERROR
            | ffi::SQLITE_TOOBIG
            | ffi::SQLITE_MISMATCH
            | ffi::SQLITE_RANGE
    )
}

/// Whether a constraint of a table refused a write, rather than a trigger. SQLite makes ON DELETE
/// RESTRICT a trigger of its own, so only the message tells it from an application's RAISE. One
/// that raises that message has its write undone like any other.
fn by_constraint(code: c_int, message: &str) -> bool {
    code & 0xff == ffi::SQLITE_CONSTRAINT
        && (code != ffi::SQLITE_CONSTRAINT_TRIGGER
            || message.eq_ignore_ascii_case("FOREIGN KEY constraint failed"))
}

/// A kernel value as stored: references as their 16 bytes, NaN as its bits (SQLite would store
/// NULL), each with a kind telling them apart from plain blobs.
pub(crate) fn stored(value: &Value) -> (Value, Value) {
    match value {
        Value::Ref(gid) => (Value::Blob(gid.0.to_vec()), Value::Int(1)),
        Value::Real(v) if v.is_nan() => (
            Value::Blob(v.to_bits().to_be_bytes().to_vec()),
            Value::Int(2),
        ),
        other => (other.clone(), Value::Int(0)),
    }
}

pub(crate) fn loaded(value: &Value, kind: &Value) -> Result<Value> {
    match (kind, value) {
        (Value::Int(0), v) => Ok(v.clone()),
        (Value::Int(1), Value::Blob(bytes)) => Gid::from_slice(bytes)
            .map(Value::Ref)
            .ok_or_else(|| Error::Corrupt("a reference is not 16 bytes".into())),
        (Value::Int(2), Value::Blob(bytes)) => <[u8; 8]>::try_from(bytes.as_slice())
            .map(|b| Value::Real(f64::from_bits(u64::from_be_bytes(b))))
            .map_err(|_| Error::Corrupt("a real is not 8 bytes".into())),
        _ => Err(Error::Corrupt(format!("a stored value of kind {kind:?}"))),
    }
}

pub(crate) fn as_blob(value: &Value) -> Result<&[u8]> {
    match value {
        Value::Blob(bytes) => Ok(bytes),
        _ => Err(Error::Corrupt("expected a blob".into())),
    }
}

pub(crate) fn as_gid(value: &Value) -> Result<Gid> {
    match value {
        Value::Blob(bytes) => {
            Gid::from_slice(bytes).ok_or_else(|| Error::Corrupt("a gid is not 16 bytes".into()))
        }
        _ => Err(Error::Corrupt("a gid is not a blob".into())),
    }
}

pub(crate) fn as_text(value: &Value) -> Result<&str> {
    match value {
        Value::Text(text) => Ok(text),
        _ => Err(Error::Corrupt("expected text".into())),
    }
}

pub(crate) fn as_int(value: &Value) -> Result<i64> {
    match value {
        Value::Int(v) => Ok(*v),
        _ => Err(Error::Corrupt("expected an integer".into())),
    }
}

pub(crate) fn quoted(name: &str) -> String {
    format!("\"{name}\"")
}

/// An application table as the kernel names it in its own statements: the main database's, which
/// a temporary table of the same name would otherwise hide.
pub(crate) fn main_table(name: &str) -> String {
    format!("main.\"{name}\"")
}

#[cfg(test)]
mod tests {
    use sqlx::{Connection, SqliteConnection};

    use super::*;
    use crate::replica::{meta_get, with_db};

    /// A parent whose delete is refused only after a cascade ran, and a child whose key is
    /// checked at COMMIT.
    async fn refusing() -> SqliteConnection {
        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        for sql in [
            "CREATE TABLE items (id INTEGER PRIMARY KEY)",
            "CREATE TABLE history (item INTEGER REFERENCES items(id) ON DELETE CASCADE)",
            "CREATE TABLE loans (item INTEGER REFERENCES items(id) ON DELETE RESTRICT)",
            "CREATE TABLE seen (item INTEGER REFERENCES items(id) ON DELETE CASCADE)",
            "CREATE TABLE later (item INTEGER REFERENCES items(id) DEFERRABLE INITIALLY DEFERRED)",
            "CREATE TABLE log (n INTEGER)",
            "INSERT INTO items VALUES (1)",
            "INSERT INTO history VALUES (1)",
            "INSERT INTO loans VALUES (1)",
            "INSERT INTO seen VALUES (1)",
        ] {
            sqlx::query(sql).execute(&mut conn).await.unwrap();
        }
        conn
    }

    fn count(db: &Db, table: &str) -> i64 {
        let rows = db.query(&format!("SELECT count(*) FROM {table}"), &[]);
        as_int(&rows.unwrap()[0][0]).unwrap()
    }

    #[tokio::test]
    async fn a_statement_run_again_with_other_values_is_not_prepared_again() {
        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        for sql in [
            "CREATE TABLE facts (gid BLOB, field TEXT, value ANY, is_ref INTEGER)",
            "CREATE INDEX facts_value ON facts (field, value, is_ref, gid)",
            "CREATE INDEX facts_gid ON facts (gid)",
        ] {
            sqlx::query(sql).execute(&mut conn).await.unwrap();
        }
        with_db(&mut conn, |db| {
            let sql = "SELECT gid FROM facts INDEXED BY facts_value
                        WHERE field = ?1 AND value IS ?2 AND is_ref = ?3
                       UNION SELECT gid FROM facts WHERE gid = ?4";
            for n in 0..20u8 {
                let field = Value::Text(format!("field {n}"));
                let value = Value::Text(format!("value {n}"));
                let is_ref = Value::Int(i64::from(n % 2));
                db.query(sql, &[field, value, is_ref, Value::Blob(vec![n; 16])])?;
            }
            let stmt = db.statement(sql)?.as_ptr();
            // SAFETY: the statement is prepared; reading its counter changes nothing.
            let again =
                unsafe { ffi::sqlite3_stmt_status(stmt, ffi::SQLITE_STMTSTATUS_REPREPARE, 0) };
            // Once at most, when the first values are bound.
            assert!(again <= 1, "prepared again {again} times in 20 runs");
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_run_given_fewer_values_than_the_last_reads_null_for_the_rest() {
        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        with_db(&mut conn, |db| {
            let sql = "SELECT ?1, ?2, ?3";
            let all = [Value::Int(7), Value::Text("a".into()), Value::Int(9)];
            assert_eq!(db.query(sql, &all)?, [all.to_vec()]);
            let one = db.query(sql, &all[..1])?;
            assert_eq!(one, [[Value::Int(7), Value::Null, Value::Null]]);
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn settings_held_are_read_again_once_anything_else_may_have_written_them() {
        let mut conn = refusing().await;
        for sql in [
            "CREATE TABLE fongo_meta (key TEXT PRIMARY KEY, value)",
            "INSERT INTO fongo_meta VALUES ('app:own', 1), ('written', 1)",
            "CREATE TRIGGER counted AFTER INSERT ON log BEGIN
                 UPDATE fongo_meta SET value = value + 1 WHERE key = 'written'; END",
        ] {
            sqlx::query(sql).execute(&mut conn).await.unwrap();
        }
        with_db(&mut conn, |db| {
            db.atomically_writing(|db| {
                let holds = |db: &Db| db.settings().borrow().is_some();
                let written = |db: &Db| meta_get(db, "written").unwrap();
                db.hold_settings()?;
                assert_eq!(db.settings().borrow().as_ref().unwrap().len(), 1);
                let changes = db.total_changes();
                meta_set(db, "written", Value::Int(1))?;
                assert_eq!(db.total_changes(), changes, "the value it had");
                meta_set(db, "written", Value::Int(2))?;
                assert!(holds(db));
                assert_eq!(written(db), Some(Value::Int(2)));
                db.exec("UPDATE main.fongo_meta SET value = 3", &[])?;
                assert!(!holds(db));
                assert_eq!(written(db), Some(Value::Int(3)));
                db.hold_settings()?;
                db.exec("ROLLBACK TO fongo", &[])?;
                assert_eq!(written(db), Some(Value::Int(1)));
                db.hold_settings()?;
                db.write_application("INSERT INTO log VALUES (1)", &[])?;
                assert_eq!(written(db), Some(Value::Int(2)));
                db.hold_settings()
            })?;
            db.exec("UPDATE main.fongo_meta SET value = 9", &[])?;
            db.reading(|db| {
                assert!(db.settings().borrow().is_none(), "another operation's");
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn an_operation_that_kept_its_work_despite_a_refusal_does_not_run_again() {
        let mut conn = refusing().await;
        with_db(&mut conn, |db| {
            db.atomically_writing(|db| {
                db.exec("INSERT INTO log VALUES (1)", &[])?;
                let _ = db.write_application("DELETE FROM items", &[]);
                Ok(())
            })?;
            assert_eq!(count(db, "log"), 1, "applied once");
            Ok(())
        })
        .await
        .unwrap();
    }

    /// What an operation did and could not undo is never left for a COMMIT to keep.
    #[tokio::test]
    async fn an_operation_that_cannot_be_undone_takes_its_whole_transaction_with_it() {
        unsafe extern "C" fn denies(
            _: *mut std::ffi::c_void,
            _: c_int,
            does: *const c_char,
            to: *const c_char,
            _: *const c_char,
            _: *const c_char,
        ) -> c_int {
            // SAFETY: SQLite gives NUL-terminated text or a null pointer.
            let is = |text: *const c_char, name: &CStr| unsafe {
                !text.is_null() && CStr::from_ptr(text) == name
            };
            if is(does, c"ROLLBACK") && is(to, c"fongo") {
                ffi::SQLITE_DENY
            } else {
                ffi::SQLITE_OK
            }
        }
        let mut conn = refusing().await;
        with_db(&mut conn, |db| {
            // SAFETY: the handle is open, and the callback needs nothing of its own.
            unsafe {
                ffi::sqlite3_set_authorizer(db.raw.as_ptr(), Some(denies), ptr::null_mut());
            }
            let kept = db.atomically_writing(|db| {
                let failed: Result<()> = db.atomically_writing(|db| {
                    db.exec("INSERT INTO log VALUES (1)", &[])?;
                    Err(Error::Corrupt("stopped".into()))
                });
                assert!(matches!(failed, Err(Error::Corrupt(_))), "{failed:?}");
                Ok(())
            });
            assert_eq!(count(db, "log"), 0, "{kept:?}");
            assert!(kept.is_err());
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn an_operation_after_one_that_ran_again_makes_its_writes_as_they_are() {
        let mut conn = refusing().await;
        with_db(&mut conn, |db| {
            let mut runs = 0;
            let refused = db.atomically_writing(|db| {
                runs += 1;
                db.write_application("DELETE FROM items", &[])
            })?;
            assert!(matches!(refused, ApplicationWrite::Refused(_)));
            assert_eq!(runs, 2);
            // The first write leaves a deferred key violated, which the second mends.
            db.atomically_writing(|db| {
                for sql in [
                    "INSERT INTO later VALUES (2)",
                    "INSERT INTO items VALUES (2)",
                ] {
                    let written = db.write_application(sql, &[])?;
                    assert!(matches!(written, ApplicationWrite::Changed(1)), "{sql}");
                }
                Ok(())
            })
        })
        .await
        .unwrap();
    }
}
