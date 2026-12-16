//! `Blocking`: the managed library driven from threads with no async code of their own, whose
//! application writes through a plain SQLite connection, as one using rusqlite would.

use std::ffi::{CStr, CString};
use std::fs::File;
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use fongo_sync_app::{
    Blocking, BlockingError, BoxError, Config, Hooks, Library, Run, SCHEDULE_LOCK_FILE, Scheduler,
    Status, SyncError, Synced,
};
use fongo_sync_client::Credentials;
use fongo_sync_client::sqlite::{Collected, Collection, Registry, Replica};
use fongo_sync_testkit::{Endpoint, TestServer, join, new_library};
use libsqlite3_sys as ffi;
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};
use sqlx::{ConnectOptions, Connection};
use tokio::sync::Notify;

const SCHEMA: [&str; 2] = [
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)",
    "CREATE TABLE derived (n INTEGER)",
];

const LONG: Duration = Duration::from_secs(60);

fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id").field("title"),
    ])
    .unwrap()
}

/// A directory of its own for one call's files, even where tests running at once in one process
/// give the same name.
fn scratch() -> PathBuf {
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    let call = CALLS.fetch_add(1, Ordering::Relaxed);
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("blocking-{}-{call}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.canonicalize().unwrap()
}

fn options(path: &Path) -> SqliteConnectOptions {
    SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
}

/// A connection of the application's own, through SQLite's C interface with no runtime.
struct Raw(*mut ffi::sqlite3);

impl Raw {
    fn open(path: &Path, busy: Duration) -> Raw {
        let name = CString::new(path.to_str().unwrap()).unwrap();
        let mut db = std::ptr::null_mut();
        // SAFETY: `name` is a path, and `db` receives the handle.
        let rc = unsafe {
            ffi::sqlite3_open_v2(
                name.as_ptr(),
                &mut db,
                ffi::SQLITE_OPEN_READWRITE | ffi::SQLITE_OPEN_CREATE,
                std::ptr::null(),
            )
        };
        assert_eq!(rc, ffi::SQLITE_OK);
        // SAFETY: `db` is open.
        unsafe { ffi::sqlite3_busy_timeout(db, i32::try_from(busy.as_millis()).unwrap()) };
        Raw(db)
    }

    /// `SQLITE_OK`, or the primary code of why `sql` failed.
    fn exec(&self, sql: &str) -> i32 {
        let sql = CString::new(sql).unwrap();
        // SAFETY: the handle is open, and `sql` is statements without a callback.
        let rc = unsafe {
            ffi::sqlite3_exec(
                self.0,
                sql.as_ptr(),
                None,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
        };
        rc & 0xff
    }

    fn texts(&self, sql: &str) -> Vec<String> {
        let sql = CString::new(sql).unwrap();
        let mut stmt = std::ptr::null_mut();
        // SAFETY: the handle is open, and `stmt` receives the statement.
        let rc = unsafe {
            ffi::sqlite3_prepare_v2(self.0, sql.as_ptr(), -1, &mut stmt, std::ptr::null_mut())
        };
        assert_eq!(rc, ffi::SQLITE_OK);
        let mut texts = Vec::new();
        // SAFETY: `stmt` is prepared, read only while it has a row, and finalized once.
        let rc = unsafe {
            let rc = loop {
                let rc = ffi::sqlite3_step(stmt);
                if rc != ffi::SQLITE_ROW {
                    break rc;
                }
                let text = ffi::sqlite3_column_text(stmt, 0);
                texts.push(CStr::from_ptr(text.cast()).to_string_lossy().into_owned());
            };
            ffi::sqlite3_finalize(stmt);
            rc
        };
        assert_eq!(rc, ffi::SQLITE_DONE);
        texts
    }
}

impl Drop for Raw {
    fn drop(&mut self) {
        // SAFETY: the handle is open, and its one statement at a time is finalized.
        unsafe { ffi::sqlite3_close(self.0) };
    }
}

/// One device: its directory, which holds the database and the sync lock, its library and its
/// credentials.
struct Device<H: Hooks = ()> {
    dir: PathBuf,
    library: Library<H>,
    credentials: Credentials,
}

impl<H: Hooks> Clone for Device<H> {
    fn clone(&self) -> Device<H> {
        Device {
            dir: self.dir.clone(),
            library: self.library.clone(),
            credentials: self.credentials.clone(),
        }
    }
}

/// A device whose database the application made, with the kernel installed, opened through
/// `blocking`.
fn device<H: Hooks>(blocking: &Blocking, credentials: Credentials, hooks: H) -> Device<H> {
    let dir = scratch();
    let database = dir.join("library.db");
    let raw = Raw::open(&database, LONG);
    for sql in SCHEMA {
        assert_eq!(raw.exec(sql), ffi::SQLITE_OK);
    }
    drop(raw);
    let mut config = Config::new(options(&database), registry());
    config.state_dir = Some(dir.clone());
    let library = blocking
        .run(async {
            let mut conn = options(&database).connect().await.unwrap();
            Replica::new(registry()).install(&mut conn).await.unwrap();
            conn.close().await.unwrap();
            Library::open(config, hooks, &()).await.unwrap().library
        })
        .unwrap();
    Device {
        dir,
        library,
        credentials,
    }
}

impl<H: Hooks> Device<H> {
    fn database(&self) -> PathBuf {
        self.dir.join("library.db")
    }

    fn raw(&self, busy: Duration) -> Raw {
        Raw::open(&self.database(), busy)
    }

    fn write(&self, title: &str) {
        let sql = format!("INSERT INTO books (title) VALUES ('{title}')");
        assert_eq!(self.raw(LONG).exec(&sql), ffi::SQLITE_OK);
    }

    fn titles(&self) -> Vec<String> {
        self.raw(LONG)
            .texts("SELECT title FROM books ORDER BY title")
    }

    fn derived(&self) -> Vec<String> {
        self.raw(LONG).texts("SELECT n FROM derived")
    }

    fn sync(
        &self,
        blocking: &Blocking,
        server: &TestServer,
    ) -> Result<Result<Synced, SyncError>, BlockingError> {
        blocking.run(
            self.library
                .sync(server, &self.credentials, || server.time(), &mut ()),
        )
    }

    fn synced(&self, blocking: &Blocking, server: &TestServer) {
        self.sync(blocking, server).unwrap().unwrap();
    }
}

/// A library created on `server` and a second device joined to it, both through `blocking`.
fn two(blocking: &Blocking, server: &TestServer) -> (Credentials, Credentials) {
    let first = blocking.run(new_library(server)).unwrap().unwrap();
    let second = blocking.run(join(server, &first)).unwrap().unwrap();
    (first, second)
}

fn titles(list: &[&str]) -> Vec<String> {
    let mut list: Vec<String> = list.iter().map(|s| s.to_string()).collect();
    list.sort();
    list
}

/// `f` on a thread of its own, its answer awaited with [`answer`], so that a call that never
/// ends fails the test rather than hold it.
fn on_thread<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> Receiver<T> {
    let (send, answer) = channel();
    std::thread::spawn(move || {
        let _ = send.send(f());
    });
    answer
}

fn answer<T>(answer: &Receiver<T>, what: &str) -> T {
    answer
        .recv_timeout(LONG)
        .unwrap_or_else(|_| panic!("{what} did not end within {LONG:?}"))
}

/// Once armed, on its next step after the kernel wrote: writes a derived row, says so, and waits
/// for `gate`, or forever.
struct Hang {
    reached: Mutex<Option<Sender<()>>>,
    gate: Option<Arc<Notify>>,
}

impl Hang {
    fn new(gate: Option<Arc<Notify>>) -> Hang {
        Hang {
            reached: Mutex::default(),
            gate,
        }
    }

    /// Arms it, after the open, whose steps it would otherwise hang: the message of its waiting.
    fn arm(&self) -> Receiver<()> {
        let (send, reached) = channel();
        *self.reached.lock().unwrap() = Some(send);
        reached
    }
}

impl Hooks for Hang {
    async fn after(&self, conn: &mut SqliteConnection, _: &Collected) -> Result<(), BoxError> {
        let Some(reached) = self.reached.lock().unwrap().take() else {
            return Ok(());
        };
        sqlx::query("INSERT INTO derived VALUES (1)")
            .execute(&mut *conn)
            .await?;
        reached.send(()).unwrap();
        match &self.gate {
            Some(gate) => gate.notified().await,
            None => std::future::pending().await,
        }
        Ok(())
    }
}

#[test]
fn two_devices_driven_only_through_blocking_calls_converge() {
    let blocking = Blocking::new().unwrap();
    let server = TestServer::new();
    let (first, second) = two(&blocking, &server);
    let a = device(&blocking, first, ());
    let b = device(&blocking, second, ());
    a.write("Middlemarch");
    b.write("Romola");
    for device in [&a, &b, &a] {
        device.synced(&blocking, &server);
    }
    assert_eq!(a.titles(), titles(&["Middlemarch", "Romola"]));
    assert_eq!(b.titles(), a.titles());
    blocking.run(a.library.settle()).unwrap().unwrap();
    blocking.run(b.library.notices()).unwrap().unwrap();
    blocking.close().unwrap();
}

/// Stopped while its append waits on the server, a sync keeps the pages it pulled and committed,
/// as a dropped one does; the envelope it recorded is sent by the next. The application's own
/// connection writes meanwhile, with a busy timeout far shorter than the sync.
#[test]
fn a_sync_stopped_from_another_thread_keeps_what_it_committed_and_the_next_converges() {
    let blocking = Arc::new(Blocking::new().unwrap());
    let server = TestServer::new();
    let (first, second) = two(&blocking, &server);
    let a = device(&blocking, first, ());
    let b = device(&blocking, second, ());
    for title in ["Middlemarch", "Romola", "Silas Marner"] {
        a.write(title);
    }
    a.synced(&blocking, &server);
    b.write("Adam Bede");

    server.hold_on(Endpoint::Append);
    let stopped = on_thread({
        let (blocking, server, b) = (blocking.clone(), server.clone(), b.clone());
        move || b.sync(&blocking, &server).map(drop)
    });
    Blocking::new().unwrap().run(server.held()).unwrap();
    let busy = Duration::from_millis(200);
    assert_eq!(
        b.raw(busy)
            .exec("INSERT INTO books (title) VALUES ('Felix Holt')"),
        ffi::SQLITE_OK
    );
    blocking.stop();
    assert_eq!(
        answer(&stopped, "the stopped sync"),
        Err(BlockingError::Stopped)
    );
    server.release();

    let pulled = [
        "Middlemarch",
        "Romola",
        "Silas Marner",
        "Adam Bede",
        "Felix Holt",
    ];
    assert_eq!(b.titles(), titles(&pulled));
    a.synced(&blocking, &server);
    assert_eq!(a.titles(), titles(&pulled[..3]));
    let next = on_thread({
        let (blocking, server, b) = (blocking.clone(), server.clone(), b.clone());
        move || b.sync(&blocking, &server).map(|synced| synced.map(drop))
    });
    answer(&next, "the next sync").unwrap().unwrap();
    a.synced(&blocking, &server);
    assert_eq!(a.titles(), titles(&pulled));
    assert_eq!(b.titles(), a.titles());
}

/// Stopped inside a transaction, a sync's connection rolls it back and lets the write lock go, so
/// the application's own connection writes; a stopped call whose future lived on would hold it.
#[test]
fn a_sync_stopped_inside_a_transaction_rolls_it_back_and_lets_the_lock_go() {
    let blocking = Arc::new(Blocking::new().unwrap());
    let server = TestServer::new();
    let (first, second) = two(&blocking, &server);
    let a = device(&blocking, first, Hang::new(None));
    let reached = a.library.hooks().arm();
    let b = device(&blocking, second, ());
    a.write("Middlemarch");

    let stopped = on_thread({
        let (blocking, server, a) = (blocking.clone(), server.clone(), a.clone());
        move || a.sync(&blocking, &server).map(drop)
    });
    answer(&reached, "the hook");
    let raw = a.raw(Duration::from_millis(100));
    assert_eq!(
        raw.exec("INSERT INTO books (title) VALUES ('Romola')"),
        ffi::SQLITE_BUSY,
        "the sync holds the write lock while its hook waits"
    );
    blocking.stop();
    assert_eq!(
        answer(&stopped, "the stopped sync"),
        Err(BlockingError::Stopped)
    );
    drop(raw);
    assert_eq!(
        a.raw(Duration::from_secs(10))
            .exec("INSERT INTO books (title) VALUES ('Romola')"),
        ffi::SQLITE_OK
    );
    assert_eq!(a.derived(), Vec::<String>::new());

    a.synced(&blocking, &server);
    b.synced(&blocking, &server);
    assert_eq!(b.titles(), titles(&["Middlemarch", "Romola"]));
}

#[test]
fn inside_a_runtime_a_call_fails_and_close_and_drop_do_not_panic() {
    let used = Blocking::new().unwrap();
    used.run(async {
        drop(tokio::spawn(std::future::pending::<()>()));
        drop(tokio::task::spawn_blocking(|| {
            std::thread::sleep(Duration::from_millis(50));
        }));
    })
    .unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime.block_on(async move {
        let blocking = Blocking::new().unwrap();
        assert_eq!(blocking.run(async { 1 }), Err(BlockingError::InsideRuntime));
        assert_eq!(blocking.close(), Err(BlockingError::InsideRuntime));
        drop(used);
    });
}

/// Asks its [`Blocking`] to run something from inside a call of it.
struct CallsBack {
    blocking: Arc<Blocking>,
    answers: Mutex<Vec<Result<(), BlockingError>>>,
}

impl Hooks for CallsBack {
    async fn before(&self, _: &mut SqliteConnection) -> Result<(), BoxError> {
        let answer = self.blocking.run(async {});
        self.answers.lock().unwrap().push(answer);
        Ok(())
    }
}

#[test]
fn a_hook_that_calls_back_in_is_refused_and_the_sync_goes_on() {
    let blocking = Arc::new(Blocking::new().unwrap());
    let server = TestServer::new();
    let (first, _) = two(&blocking, &server);
    let hooks = CallsBack {
        blocking: blocking.clone(),
        answers: Mutex::default(),
    };
    let a = device(&blocking, first, hooks);
    a.write("Middlemarch");
    a.synced(&blocking, &server);
    let answers = a.library.hooks().answers.lock().unwrap().clone();
    assert!(!answers.is_empty());
    assert!(
        answers
            .iter()
            .all(|answer| *answer == Err(BlockingError::InsideRuntime)),
        "{answers:?}"
    );
}

/// One thread's sync waits in a hook for what another thread's call does: neither call waits
/// for the other to end.
#[test]
fn calls_from_two_threads_run_at_once() {
    fn shared<T: Send + Sync>() {}
    shared::<Blocking>();

    let blocking = Arc::new(Blocking::new().unwrap());
    let server = TestServer::new();
    let (first, second) = two(&blocking, &server);
    let gate = Arc::new(Notify::new());
    let a = device(&blocking, first, Hang::new(Some(gate.clone())));
    let reached = a.library.hooks().arm();
    let b = device(&blocking, second, ());
    a.write("Middlemarch");
    b.write("Romola");

    let waiting = on_thread({
        let (blocking, server, a) = (blocking.clone(), server.clone(), a.clone());
        move || a.sync(&blocking, &server).map(|synced| synced.map(drop))
    });
    answer(&reached, "the hook");
    let other = on_thread({
        let (blocking, server, b) = (blocking.clone(), server.clone(), b.clone());
        move || b.sync(&blocking, &server).map(|synced| synced.map(drop))
    });
    answer(&other, "the second thread's sync").unwrap().unwrap();
    gate.notify_one();
    answer(&waiting, "the first thread's sync")
        .unwrap()
        .unwrap();

    a.synced(&blocking, &server);
    b.synced(&blocking, &server);
    assert_eq!(a.titles(), titles(&["Middlemarch", "Romola"]));
    assert_eq!(b.titles(), a.titles());
}

/// Once armed, panics in its next step after the kernel wrote.
#[derive(Default)]
struct Panics {
    armed: AtomicBool,
}

impl Hooks for Panics {
    async fn after(&self, _: &mut SqliteConnection, _: &Collected) -> Result<(), BoxError> {
        if self.armed.swap(false, Ordering::SeqCst) {
            panic!("the application's hook panicked");
        }
        Ok(())
    }
}

#[test]
fn a_panic_in_a_hook_reaches_the_caller_and_the_next_call_works() {
    let blocking = Blocking::new().unwrap();
    let server = TestServer::new();
    let (first, second) = two(&blocking, &server);
    let a = device(&blocking, first, Panics::default());
    let b = device(&blocking, second, ());
    a.write("Middlemarch");
    a.library.hooks().armed.store(true, Ordering::SeqCst);

    let panicked = std::panic::catch_unwind(AssertUnwindSafe(|| a.sync(&blocking, &server)));
    assert!(panicked.is_err());
    a.write("Romola");
    a.synced(&blocking, &server);
    b.synced(&blocking, &server);
    assert_eq!(b.titles(), titles(&["Middlemarch", "Romola"]));
}

/// The files of this process open under `dir`.
#[cfg(target_os = "linux")]
fn open_under(dir: &Path) -> Vec<PathBuf> {
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|fd| std::fs::read_link(fd.ok()?.path()).ok())
        .filter(|file| file.starts_with(dir))
        .collect()
}

/// Close drops what the runtime spawned, among it a connection to the database, and waits for
/// the work its blocking pool began; then nothing holds the database, which can be removed and made anew.
#[test]
fn close_ends_the_runtimes_work_and_lets_the_database_go() {
    let blocking = Blocking::new().unwrap();
    let server = TestServer::new();
    let (first, _) = two(&blocking, &server);
    let a = device(&blocking, first, ());
    a.write("Middlemarch");
    a.synced(&blocking, &server);

    let done = Arc::new(AtomicBool::new(false));
    let database = a.database();
    blocking
        .run(async {
            let done = done.clone();
            let (began, beginning) = tokio::sync::oneshot::channel();
            drop(tokio::task::spawn_blocking(move || {
                began.send(()).unwrap();
                std::thread::sleep(Duration::from_millis(300));
                done.store(true, Ordering::SeqCst);
            }));
            beginning.await.unwrap();
            let (connected, open) = tokio::sync::oneshot::channel();
            drop(tokio::spawn(async move {
                let conn = options(&database).connect().await.unwrap();
                connected.send(()).unwrap();
                std::future::pending::<()>().await;
                drop(conn);
            }));
            open.await.unwrap();
        })
        .unwrap();
    blocking.close().unwrap();
    let waited = done.load(Ordering::SeqCst);

    #[cfg(target_os = "linux")]
    {
        // A dropped connection is closed by its own thread, a moment after.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !open_under(&a.dir).is_empty() {
            assert!(
                std::time::Instant::now() < deadline,
                "still open after close: {:?}",
                open_under(&a.dir)
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    assert!(
        waited,
        "close returned before its blocking pool's work ended"
    );

    std::fs::remove_dir_all(&a.dir).unwrap();
    std::fs::create_dir_all(&a.dir).unwrap();
    let raw = a.raw(Duration::ZERO);
    assert_eq!(raw.exec(SCHEMA[0]), ffi::SQLITE_OK);
    assert_eq!(
        raw.exec("INSERT INTO books (title) VALUES ('Romola')"),
        ffi::SQLITE_OK
    );
}

#[test]
fn a_stop_made_while_the_future_is_polled_stops_it_before_it_is_polled_again() {
    let blocking = Arc::new(Blocking::new().unwrap());
    let polled = Arc::new(AtomicUsize::new(0));
    let (stopper, count) = (blocking.clone(), polled.clone());
    let answered = blocking.run(std::future::poll_fn(move |cx| {
        if count.fetch_add(1, Ordering::SeqCst) == 0 {
            stopper.stop();
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        Poll::Ready(())
    }));
    assert_eq!(answered, Err(BlockingError::Stopped));
    assert_eq!(polled.load(Ordering::SeqCst), 1);
}

/// The future becomes ready and the call is stopped between two polls: it is not polled again.
/// The stop comes from another thread a moment after the first poll, which a stop only checked
/// after polling the future would miss unless that thread is held up as long.
#[test]
fn a_call_stopped_when_its_future_could_finish_is_stopped() {
    let blocking = Arc::new(Blocking::new().unwrap());
    let polled = Arc::new(AtomicUsize::new(0));
    let ready = Arc::new(AtomicBool::new(false));
    let (stopper, count, done) = (blocking.clone(), polled.clone(), ready.clone());
    let answered = blocking.run(std::future::poll_fn(move |_| {
        if count.fetch_add(1, Ordering::SeqCst) == 0 {
            let (stopper, done) = (stopper.clone(), done.clone());
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(50));
                done.store(true, Ordering::SeqCst);
                stopper.stop();
            });
            return Poll::Pending;
        }
        if done.load(Ordering::SeqCst) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }));
    assert_eq!(answered, Err(BlockingError::Stopped));
    assert_eq!(polled.load(Ordering::SeqCst), 1);
}

/// Says, when dropped, whether a tokio runtime was current.
struct DroppedInside(Arc<AtomicBool>);

impl Drop for DroppedInside {
    fn drop(&mut self) {
        let inside = tokio::runtime::Handle::try_current().is_ok();
        self.0.store(inside, Ordering::SeqCst);
    }
}

#[test]
fn a_stopped_future_is_dropped_inside_the_runtime() {
    let blocking = Arc::new(Blocking::new().unwrap());
    let inside = Arc::new(AtomicBool::new(false));
    let (held, stopper) = (DroppedInside(inside.clone()), blocking.clone());
    let answered = blocking.run(async move {
        let _held = held;
        stopper.stop();
        std::future::pending::<()>().await;
    });
    assert_eq!(answered, Err(BlockingError::Stopped));
    assert!(inside.load(Ordering::SeqCst));
}

#[test]
fn timers_and_sockets_work_in_a_call() {
    let blocking = Blocking::new().unwrap();
    blocking
        .run(async {
            tokio::time::sleep(Duration::from_millis(1)).await;
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let at = listener.local_addr().unwrap();
            let (accepted, connected) =
                tokio::join!(listener.accept(), tokio::net::TcpStream::connect(at));
            accepted.unwrap();
            connected.unwrap();
        })
        .unwrap();
}

/// A device's scheduler, in a directory of its own beside the database, which waits briefly for
/// a lock another process holds.
fn scheduler(device: &Device) -> Scheduler {
    let dir = device.dir.join("schedule");
    std::fs::create_dir_all(&dir).unwrap();
    Scheduler::new(dir, device.credentials.library_id(), "1")
        .with_lock_wait(Duration::from_millis(100))
}

/// The schedule's lock, held as by another process.
fn hold_schedule_lock(device: &Device) -> File {
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(device.dir.join("schedule").join(SCHEDULE_LOCK_FILE))
        .unwrap();
    file.lock().unwrap();
    file
}

async fn begun(device: &Device, scheduler: &Scheduler) -> Run {
    let mut conn = device.library.connect().await.unwrap();
    let run = scheduler
        .begin(&mut conn, device.library.replica())
        .await
        .unwrap();
    conn.close().await.unwrap();
    run
}

/// Polls a run's end once, as a caller that then drops it does.
fn end_once(run: Run) {
    let result: Result<(), SyncError> = Ok(());
    let _ = std::panic::catch_unwind(AssertUnwindSafe(|| {
        let mut end = pin!(run.end(&result));
        let _ = end.as_mut().poll(&mut Context::from_waker(Waker::noop()));
    }));
}

/// Two runs begun on a runtime that then ended, one dropped and one ended where that runtime is
/// still current, while another process holds their schedules' lock: the blocking pool takes no
/// more work, as it drops work it has not begun when the runtime ends, and each end is still
/// recorded, so neither scheduler goes on answering that a sync runs.
fn ends_after_the_runtime(
    handle: tokio::runtime::Handle,
    ended: impl FnOnce(),
    runs: [(Run, &Scheduler); 2],
    devices: [&Device; 2],
) {
    let held = devices.map(hold_schedule_lock);
    ended();
    let [(dropped, first), (ending, second)] = runs;
    {
        let _context = handle.enter();
        drop(dropped);
        end_once(ending);
    }
    for (scheduler, run) in [(first, "dropped"), (second, "ended")] {
        assert_ne!(
            scheduler.health().borrow().status,
            Status::Syncing,
            "the end of the run {run} was lost"
        );
    }
    drop(held);
    let blocking = Blocking::new().unwrap();
    for (device, scheduler) in devices.into_iter().zip([first, second]) {
        let run = blocking.run(begun(device, scheduler)).unwrap();
        blocking.run(run.end(&Ok::<(), SyncError>(()))).unwrap();
    }
}

#[test]
fn a_runs_end_left_to_a_closed_blocking_is_recorded() {
    let blocking = Blocking::new().unwrap();
    let server = TestServer::new();
    let (first, second) = two(&blocking, &server);
    let a = device(&blocking, first, ());
    let b = device(&blocking, second, ());
    let (sa, sb) = (scheduler(&a), scheduler(&b));
    let ra = blocking.run(begun(&a, &sa)).unwrap();
    let rb = blocking.run(begun(&b, &sb)).unwrap();
    let handle = blocking
        .run(async { tokio::runtime::Handle::current() })
        .unwrap();
    ends_after_the_runtime(
        handle,
        move || blocking.close().unwrap(),
        [(ra, &sa), (rb, &sb)],
        [&a, &b],
    );
}

#[test]
fn a_runs_end_left_to_an_ended_async_runtime_is_recorded() {
    let setup = Blocking::new().unwrap();
    let server = TestServer::new();
    let (first, second) = two(&setup, &server);
    let a = device(&setup, first, ());
    let b = device(&setup, second, ());
    let (sa, sb) = (scheduler(&a), scheduler(&b));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let ra = runtime.block_on(begun(&a, &sa));
    let rb = runtime.block_on(begun(&b, &sb));
    let handle = runtime.handle().clone();
    ends_after_the_runtime(
        handle,
        move || drop(runtime),
        [(ra, &sa), (rb, &sb)],
        [&a, &b],
    );
}
