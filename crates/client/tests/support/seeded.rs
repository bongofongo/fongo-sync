//! A database's clock and random bytes drawn from a seed. The kernel reads the time only through
//! `unixepoch` and draws node ids and sync ids only through `randomblob`; a connection handed to
//! [`control`] reads both from the seed, so a run on it is a function of that seed.

use std::ffi::{CString, c_int, c_void};
use std::sync::{Arc, Mutex};

use libsqlite3_sys as ffi;
use sqlx::SqliteConnection;

pub fn splitmix(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// A wall clock shared by every database of a run: it moves a millisecond one reading in eight,
/// up to a second one reading in sixty-four, and one reading in thirty-two steps back up to three
/// milliseconds; so clocks advance both by their counter and by their wall time.
pub struct Wall {
    pub ms: u64,
    pub rng: u64,
}

struct Source {
    wall: Arc<Mutex<Wall>>,
    rng: Mutex<u64>,
}

/// Replaces `unixepoch` and `randomblob` on `conn` with the run's clock and a stream of its own.
pub async fn control(conn: &mut SqliteConnection, wall: &Arc<Mutex<Wall>>, stream: u64) {
    let mut handle = conn.lock_handle().await.unwrap();
    let db = handle.as_raw_handle().as_ptr();
    type Call =
        unsafe extern "C" fn(*mut ffi::sqlite3_context, c_int, *mut *mut ffi::sqlite3_value);
    for (name, call) in [
        ("unixepoch", unixepoch as Call),
        ("randomblob", randomblob as Call),
    ] {
        let source = Box::new(Source {
            wall: wall.clone(),
            rng: Mutex::new(stream ^ name.len() as u64),
        });
        let name = CString::new(name).unwrap();
        // SAFETY: `db` is the open connection's handle, locked for this call; SQLite owns the
        // source from here and frees it with `drop_source`.
        let status = unsafe {
            ffi::sqlite3_create_function_v2(
                db,
                name.as_ptr(),
                1,
                ffi::SQLITE_UTF8 | ffi::SQLITE_INNOCUOUS,
                Box::into_raw(source).cast::<c_void>(),
                Some(call),
                None,
                None,
                Some(drop_source),
            )
        };
        assert_eq!(status, ffi::SQLITE_OK);
    }
}

unsafe extern "C" fn drop_source(source: *mut c_void) {
    // SAFETY: SQLite passes back the pointer `control` gave it, once.
    drop(unsafe { Box::from_raw(source.cast::<Source>()) });
}

/// # Safety
/// Called by SQLite with a context whose user data is a `Source`.
unsafe fn source<'a>(ctx: *mut ffi::sqlite3_context) -> &'a Source {
    unsafe { &*ffi::sqlite3_user_data(ctx).cast::<Source>() }
}

unsafe extern "C" fn unixepoch(
    ctx: *mut ffi::sqlite3_context,
    _: c_int,
    _: *mut *mut ffi::sqlite3_value,
) {
    // SAFETY: registered with a `Source`.
    let source = unsafe { source(ctx) };
    let mut wall = source.wall.lock().unwrap();
    let roll = splitmix(&mut wall.rng);
    if roll.is_multiple_of(8) {
        wall.ms += 1;
    }
    if roll % 64 == 2 {
        wall.ms += 1 + (roll >> 8) % 1000;
    }
    if roll % 32 == 1 {
        wall.ms -= 1 + (roll >> 8) % 3;
    }
    // Half a millisecond on, so `CAST(x * 1000 AS INTEGER)` reads back the same millisecond.
    let seconds = (wall.ms as f64 + 0.5) / 1000.0;
    // SAFETY: `ctx` is the context SQLite called this with.
    unsafe { ffi::sqlite3_result_double(ctx, seconds) };
}

unsafe extern "C" fn randomblob(
    ctx: *mut ffi::sqlite3_context,
    _: c_int,
    argv: *mut *mut ffi::sqlite3_value,
) {
    // SAFETY: SQLite calls this with one argument, as registered, and a `Source`.
    let n = unsafe { ffi::sqlite3_value_int64(*argv) }.clamp(1, 1 << 20) as usize;
    let source = unsafe { source(ctx) };
    let mut rng = source.rng.lock().unwrap();
    let bytes: Vec<u8> = (0..n.div_ceil(8))
        .flat_map(|_| splitmix(&mut rng).to_le_bytes())
        .take(n)
        .collect();
    // SAFETY: SQLite copies the bytes before this returns.
    unsafe {
        ffi::sqlite3_result_blob(
            ctx,
            bytes.as_ptr().cast::<c_void>(),
            n as c_int,
            ffi::SQLITE_TRANSIENT(),
        );
    }
}
