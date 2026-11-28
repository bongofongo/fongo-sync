//! A wall clock per replica, each with a behaviour of its own and skewed from the others, with
//! randomness from one seed. The kernel reads time only through `unixepoch('subsec')`, and mints
//! ids with `randomblob` and stands in with `random`, so each connection replaces those three
//! built-ins, as `support::world` does for a clock every connection shares.

use std::ffi::{CString, c_int, c_void};
use std::sync::{Arc, Mutex};

use libsqlite3_sys as ffi;
use proptest::prelude::*;
use proptest::sample::select;
use sqlx::SqliteConnection;

/// The last millisecond a clock's text form holds.
pub const WALL_MAX: i64 = 0xFFFF_FFFF_FFFF;

/// Where the clocks start, before skew.
const BASE_MS: i64 = 1_700_000_000_000;

/// A wall that reads at or before the epoch makes application writes look like adoptions,
/// which are marked by wall time 0 (`a_write_on_a_clock_at_the_epoch_wins_over_an_older_one`):
/// gated until the kernel tells the two apart.
pub const BEFORE_EPOCH: bool = false;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Behaviour {
    /// Moves on one reading in `every`, on average.
    Steady { every: u64 },
    /// Stays still for `runs` readings, then moves one millisecond: many writes share one.
    Frozen { runs: u64 },
    /// Moves on every reading and steps back `back` ms on one reading in `one_in`.
    Backward { back: i64, one_in: u64 },
    /// Moves on every reading; now and then jumps `ahead` ms on for `readings` readings, then
    /// comes back.
    Jump { ahead: i64, readings: u64 },
    /// Starts 10 ms before the last millisecond the text form holds and runs past it, so that a short
    /// script gets past it too.
    NearEnd,
    /// Starts before the epoch and runs past it.
    BeforeEpoch,
}

/// One replica's clock as drawn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Setup {
    pub behaviour: Behaviour,
    /// Milliseconds added to every reading.
    pub skew: i64,
}

const SKEWS: [i64; 8] = [0, 1, -1, 40, -40, 86_400_000, -86_400_000, 320_000_000_000];

/// A write in the last millisecond outlasts a later write from a replica that saw it, since a
/// clock skips readings in that millisecond (the edge of the clock's range): beside a clock that
/// reaches it, a replica writes nothing once it has taken anything in. That holds for a replica
/// at the end of the range itself too: its counter in the last millisecond does not pass the
/// other's, which it skips, so its later write can lose as well.
pub const WRITES_AFTER_TAKING_BESIDE_THE_LAST_MILLISECOND: bool = false;

/// How far a join moves its replica's clock between its two writes, so that the ledger sees
/// their order on a clock that would not have moved.
pub const LATER_MS: u64 = 1;

/// Whether a clock never steps back.
pub fn monotone(behaviour: Behaviour) -> bool {
    !matches!(
        behaviour,
        Behaviour::Backward { .. } | Behaviour::Jump { .. }
    )
}

/// The most a clock steps back by on one reading without its next reading showing it.
pub fn jitter(behaviour: Behaviour) -> i64 {
    match behaviour {
        Behaviour::Backward { back, .. } if back <= 2 => back,
        // A jump back can fall between two readings that both jumped ahead.
        Behaviour::Jump { ahead, .. } => ahead,
        _ => 0,
    }
}

fn arb_behaviour() -> impl Strategy<Value = Behaviour> {
    let before = if BEFORE_EPOCH { 1 } else { 0 };
    prop_oneof![
        5 => select(vec![1u64, 3, 8, 40]).prop_map(|every| Behaviour::Steady { every }),
        4 => (2..200u64).prop_map(|runs| Behaviour::Frozen { runs }),
        4 => (select(vec![1i64, 2, 40, 5_000]), select(vec![4u64, 16]))
            .prop_map(|(back, one_in)| Behaviour::Backward { back, one_in }),
        3 => (select(vec![1_000i64, 86_400_000]), 1..30u64)
            .prop_map(|(ahead, readings)| Behaviour::Jump { ahead, readings }),
        4 => Just(Behaviour::NearEnd),
        before => Just(Behaviour::BeforeEpoch),
    ]
}

/// The clocks of `n` replicas: in a third of cases all alike and unskewed, otherwise each its own.
pub fn arb_setups(n: usize) -> impl Strategy<Value = Vec<Setup>> {
    prop_oneof![
        1 => arb_behaviour().prop_map(move |behaviour| vec![Setup { behaviour, skew: 0 }; n]),
        2 => prop::collection::vec(
            (arb_behaviour(), select(SKEWS.to_vec()))
                .prop_map(|(behaviour, skew)| Setup { behaviour, skew }),
            n,
        ),
    ]
}

fn splitmix(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

#[derive(Debug, Clone)]
pub struct Wall {
    ms: i64,
    rng: u64,
    setup: Setup,
    readings: u64,
    /// Readings left before a jump ahead comes back.
    away: u64,
    /// Readings at or past the last millisecond, and before the epoch.
    pub at_end: u64,
    pub before_epoch: u64,
}

impl Wall {
    fn new(seed: u64, setup: Setup) -> Wall {
        let ms = match setup.behaviour {
            Behaviour::NearEnd => WALL_MAX - 10,
            Behaviour::BeforeEpoch => -20,
            _ => BASE_MS + setup.skew,
        };
        Wall {
            ms,
            rng: seed | 1,
            setup,
            readings: 0,
            away: 0,
            at_end: 0,
            before_epoch: 0,
        }
    }

    /// The next reading, in milliseconds.
    fn read(&mut self) -> i64 {
        self.readings += 1;
        let r = splitmix(&mut self.rng);
        match self.setup.behaviour {
            Behaviour::Steady { every } => {
                if r.is_multiple_of(every) {
                    self.ms += 1;
                }
            }
            Behaviour::Frozen { runs } => {
                if self.readings.is_multiple_of(runs) {
                    self.ms += 1;
                }
            }
            Behaviour::Backward { back, one_in } => {
                self.ms += 1;
                if r.is_multiple_of(one_in) {
                    self.ms -= back;
                }
            }
            Behaviour::Jump { ahead, readings } => {
                self.ms += 1;
                if self.away > 0 {
                    self.away -= 1;
                    if self.away == 0 {
                        self.ms -= ahead;
                    }
                } else if r.is_multiple_of(32) {
                    self.ms += ahead;
                    self.away = readings;
                }
            }
            Behaviour::NearEnd | Behaviour::BeforeEpoch => self.ms += 1,
        }
        if self.ms >= WALL_MAX {
            self.at_end += 1;
        }
        if self.ms <= 0 {
            self.before_epoch += 1;
        }
        self.ms
    }
}

struct Source {
    rng: Mutex<u64>,
    wall: Arc<Mutex<Wall>>,
}

/// The replicas' clocks, by replica number.
pub struct Clocks {
    seed: u64,
    pub walls: Vec<Arc<Mutex<Wall>>>,
}

impl Clocks {
    pub fn new(seed: u64, setups: &[Setup]) -> Clocks {
        let walls = setups
            .iter()
            .enumerate()
            .map(|(n, setup)| {
                let mut s = seed ^ (n as u64).wrapping_mul(0xA24B_AED4_963E_E407);
                Arc::new(Mutex::new(Wall::new(splitmix(&mut s), *setup)))
            })
            .collect();
        Clocks { seed, walls }
    }

    /// Moves replica `n`'s clock on by `LATER_MS`.
    pub fn later(&self, n: usize) -> Box<dyn Fn() + Send> {
        let wall = self.walls[n].clone();
        Box::new(move || wall.lock().unwrap().ms += LATER_MS as i64)
    }

    /// Sets replica `n`'s clock so that its next reading on a steady clock is `ms`.
    pub fn set(&self, n: usize, ms: i64) {
        self.walls[n].lock().unwrap().ms = ms - 1;
    }

    /// Sets replica `n`'s clock back by `ms`, as a wall clock set back is.
    pub fn back(&self, n: usize, ms: i64) {
        self.walls[n].lock().unwrap().ms -= ms;
    }

    /// Readings past the last millisecond and before the epoch, over every clock.
    pub fn extremes(&self) -> (u64, u64) {
        self.walls.iter().fold((0, 0), |(e, b), w| {
            let w = w.lock().unwrap();
            (e + w.at_end, b + w.before_epoch)
        })
    }

    /// An empty in-memory database for replica `n`, on its clock, with randomness of its own.
    pub async fn connect(&self, n: usize) -> SqliteConnection {
        let mut conn = super::memory().await;
        let mut handle = crate::support::lock(&mut conn).await;
        let db = handle.as_raw_handle().as_ptr();
        let mut state = self.seed ^ (n as u64 + 1).wrapping_mul(0xD1B5_4A32_D192_ED03);
        for (name, args, call) in [
            ("randomblob", 1, randomblob as Call),
            ("random", 0, random as Call),
            ("unixepoch", 1, unixepoch as Call),
        ] {
            let source = Box::new(Source {
                rng: Mutex::new(splitmix(&mut state)),
                wall: self.walls[n].clone(),
            });
            let name = CString::new(name).unwrap();
            // SAFETY: `db` is the open connection's handle, locked for this call; SQLite owns the
            // source from here and frees it with `drop_source`.
            let status = unsafe {
                ffi::sqlite3_create_function_v2(
                    db,
                    name.as_ptr(),
                    args,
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
        drop(handle);
        conn
    }
}

type Call = unsafe extern "C" fn(*mut ffi::sqlite3_context, c_int, *mut *mut ffi::sqlite3_value);

unsafe extern "C" fn drop_source(source: *mut c_void) {
    // SAFETY: SQLite passes back the pointer `connect` gave it, once.
    drop(unsafe { Box::from_raw(source.cast::<Source>()) });
}

/// # Safety
/// Called by SQLite with a context whose user data is a `Source`.
unsafe fn source<'a>(ctx: *mut ffi::sqlite3_context) -> &'a Source {
    unsafe { &*ffi::sqlite3_user_data(ctx).cast::<Source>() }
}

unsafe extern "C" fn randomblob(
    ctx: *mut ffi::sqlite3_context,
    _: c_int,
    argv: *mut *mut ffi::sqlite3_value,
) {
    // SAFETY: SQLite calls this with one argument, as registered.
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

unsafe extern "C" fn random(
    ctx: *mut ffi::sqlite3_context,
    _: c_int,
    _: *mut *mut ffi::sqlite3_value,
) {
    let source = unsafe { source(ctx) };
    let value = splitmix(&mut source.rng.lock().unwrap()) as i64;
    unsafe { ffi::sqlite3_result_int64(ctx, value) };
}

/// Seconds, as `unixepoch('subsec')` gives them, read off this replica's clock.
unsafe extern "C" fn unixepoch(
    ctx: *mut ffi::sqlite3_context,
    _: c_int,
    _: *mut *mut ffi::sqlite3_value,
) {
    let source = unsafe { source(ctx) };
    let ms = source.wall.lock().unwrap().read();
    // Half a millisecond on, so `CAST(x * 1000 AS INTEGER)` reads back the same millisecond;
    // before the epoch, where the cast rounds towards zero, half a millisecond back.
    let half = if ms < 0 { -0.5 } else { 0.5 };
    let seconds = (ms as f64 + half) / 1000.0;
    unsafe { ffi::sqlite3_result_double(ctx, seconds) };
}
