//! When a library syncs on its own, with real replicas syncing through the testkit's server and
//! the scheduler's clock set by the test, so nothing sleeps.

use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

use fongo_sync_app::{
    Due, Ended, FileState, IfDue, SCHEDULE_FILE, SCHEDULE_LOCK_FILE, SchedulePolicy, Scheduler,
    Status, Stop, SyncFailure,
};
use fongo_sync_client::protocol::LibraryId;
use fongo_sync_client::protocol::api::ErrorCode;
use fongo_sync_client::sqlite::{Collection, Registry, Replica};
use fongo_sync_client::{Credentials, Error, SyncReport, TransportError};
use fongo_sync_testkit::{Device, Endpoint, TestServer, join, new_library};
use sqlx::ConnectOptions;
use sqlx::sqlite::SqliteConnectOptions;

const SCHEMA: &[&str] = &["CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)"];

fn replica() -> Replica {
    Replica::new(
        Registry::new(vec![
            Collection::minted("books", "books", "id").field("title"),
        ])
        .unwrap(),
    )
}

fn state_dir(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("schedule-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Far enough ahead of the real clock that no write this test makes for real looks newer than a
/// time it sets.
fn base() -> i64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    i64::try_from(now.as_millis()).unwrap() + 3_600_000
}

fn ms(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap()
}

/// A library's device, its scheduler, and the scheduler's clock.
struct Synced {
    device: Device,
    scheduler: Scheduler,
    clock: Arc<AtomicI64>,
    dir: PathBuf,
}

impl Synced {
    fn set_clock(&self, at: i64) {
        self.clock.store(at, Ordering::SeqCst);
    }

    /// A scheduler made again on the same state directory, as when the library opens again in
    /// another process: the one before is dropped first, so that the new one reads the file.
    fn reopen(&mut self, version: &str) {
        let library = self.library();
        self.scheduler = scheduler(&self.dir.join("elsewhere"), &self.clock, library, version);
        self.scheduler = scheduler(&self.dir, &self.clock, library, version);
    }

    fn library(&self) -> LibraryId {
        self.device.credentials.library_id()
    }

    async fn if_due(&mut self, server: &TestServer) -> Result<IfDue<SyncReport>, Error> {
        let Device {
            conn,
            replica,
            credentials,
        } = &mut self.device;
        let (replica, credentials) = (&*replica, &*credentials);
        self.scheduler
            .sync_if_due(conn, replica, async |conn| {
                fongo_sync_client::sync(conn, replica, server, credentials, || server.time()).await
            })
            .await
    }

    async fn ran(&mut self, server: &TestServer) -> bool {
        matches!(self.if_due(server).await.unwrap(), IfDue::Ran(_))
    }

    async fn not_due(&mut self, server: &TestServer) -> (Option<i64>, Due) {
        match self.if_due(server).await.unwrap() {
            IfDue::NotDue { next_at, why } => (next_at, why),
            other => panic!("expected not due, got {other:?}"),
        }
    }

    /// A sync that cannot reach the server, run if due.
    async fn unreachable(&mut self) -> Result<IfDue<SyncReport>, Error> {
        self.failing(|| Error::Transport(TransportError::new("unreachable")))
            .await
    }

    async fn failing(&mut self, error: impl Fn() -> Error) -> Result<IfDue<SyncReport>, Error> {
        let Device { conn, replica, .. } = &mut self.device;
        self.scheduler
            .sync_if_due(conn, replica, async |_| Err(error()))
            .await
    }

    /// A sync the application asks for, whatever the schedule.
    async fn asked(&mut self, server: &TestServer) -> Result<SyncReport, Error> {
        let Device {
            conn,
            replica,
            credentials,
        } = &mut self.device;
        let run = self.scheduler.begin(conn, replica).await.unwrap();
        let result =
            fongo_sync_client::sync(conn, replica, server, credentials, || server.time()).await;
        run.end(&result).await;
        result
    }

    /// A local write the kernel dates at `at`, in milliseconds since the Unix epoch.
    async fn write_at(&mut self, statement: &str, at: i64) {
        let d = &mut self.device;
        let mark = d.replica.mark(&mut d.conn).await.unwrap();
        d.execute(statement).await.unwrap();
        d.replica.date_writes(&mut d.conn, &mark, at).await.unwrap();
    }

    fn status(&self) -> Status {
        self.scheduler.health().borrow().status
    }
}

fn scheduler(dir: &Path, clock: &Arc<AtomicI64>, library: LibraryId, version: &str) -> Scheduler {
    let clock = clock.clone();
    Scheduler::new(dir, library, version).with_clock(move || clock.load(Ordering::SeqCst))
}

/// A device of a new library holding Middlemarch, whose scheduler's clock reads `at`.
async fn device(server: &TestServer, name: &str, at: i64) -> Synced {
    let credentials = new_library(server).await.unwrap();
    with(name, at, credentials).await
}

/// A device of the library of `credentials` holding Middlemarch, whose scheduler's clock reads
/// `at`.
async fn with(name: &str, at: i64, credentials: Credentials) -> Synced {
    let mut device = Device::in_memory(SCHEMA, replica(), credentials)
        .await
        .unwrap();
    device
        .execute("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await
        .unwrap();
    let dir = state_dir(name);
    let clock = Arc::new(AtomicI64::new(at));
    Synced {
        scheduler: scheduler(&dir, &clock, credentials_library(&device), "1.0"),
        device,
        clock,
        dir,
    }
}

fn credentials_library(device: &Device) -> LibraryId {
    device.credentials.library_id()
}

/// A device that has synced once, automatically, at `at`.
async fn opened_and_synced(server: &TestServer, name: &str, at: i64) -> Synced {
    let mut d = device(server, name, at).await;
    assert!(d.ran(server).await, "a sync is due at open");
    d
}

#[tokio::test]
async fn a_sync_is_due_at_open_and_not_again_while_nothing_waits() {
    let server = TestServer::new();
    let t = base();
    let mut d = device(&server, "open", t).await;
    let IfDue::Ran(report) = d.if_due(&server).await.unwrap() else {
        panic!("a sync is due at open");
    };
    assert!(report.sent > 0);
    let (next, why) = d.not_due(&server).await;
    assert_eq!(why, Due::Idle, "the sync itself left nothing to deliver");
    assert_eq!(next, Some(t + ms(SchedulePolicy::default().interval)));
    let schedule = d
        .scheduler
        .schedule(&mut d.device.conn, &d.device.replica)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(schedule.next_at, next);
    assert!(schedule.automatic && !schedule.running);

    d.reopen("1.0");
    assert!(d.ran(&server).await, "due again at the next open");
    assert_eq!(d.not_due(&server).await.1, Due::Idle);
}

#[tokio::test]
async fn local_changes_are_due_once_they_settle() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "settle", t).await;
    let settle = ms(SchedulePolicy::default().settle);

    let edit = t + 1_000;
    d.write_at("INSERT INTO books (title) VALUES ('Romola')", edit)
        .await;
    d.set_clock(edit + settle - 1_000);
    assert_eq!(
        d.not_due(&server).await,
        (Some(edit + settle), Due::LocalChanges)
    );
    d.set_clock(edit + settle);
    let IfDue::Ran(report) = d.if_due(&server).await.unwrap() else {
        panic!("due once the edit settled");
    };
    assert!(report.sent > 0);
    assert_eq!(d.not_due(&server).await.1, Due::Idle);
}

/// Changes a sync that succeeded left in the outbox, as one leaves them while the log is still
/// being hashed, make no sync due: they go with the next, on the schedule.
#[tokio::test]
async fn changes_a_sync_that_succeeded_left_in_the_outbox_make_none_due() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "left", t).await;
    let settle = ms(SchedulePolicy::default().settle);
    d.write_at("INSERT INTO books (title) VALUES ('Romola')", t + 1_000)
        .await;
    d.set_clock(t + 1_000 + settle);
    let Device { conn, replica, .. } = &mut d.device;
    let replica = &*replica;
    let collected = d
        .scheduler
        .sync_if_due(conn, replica, async |conn| {
            replica.collect(conn).await.map_err(Error::from)
        })
        .await
        .unwrap();
    assert!(matches!(collected, IfDue::Ran(_)), "{collected:?}");
    let left = d.device.replica.undelivered(&mut d.device.conn).await;
    assert!(left.unwrap().is_some());
    assert_eq!(
        d.not_due(&server).await,
        (
            Some(t + 1_000 + settle + ms(SchedulePolicy::default().interval)),
            Due::Idle
        )
    );
}

/// A row written again and again is dated by its last write, and still waits no longer than the
/// longest wait from the first the scheduler saw.
#[tokio::test]
async fn edits_that_go_on_are_sent_after_the_longest_wait() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "longest", t).await;
    let policy = SchedulePolicy::default();
    let first = t + 1_000;
    let mut at = first;
    d.write_at("UPDATE books SET title = 'Romola 0'", at).await;
    d.set_clock(at);
    assert_eq!(
        d.not_due(&server).await,
        (Some(at + ms(policy.settle)), Due::LocalChanges)
    );
    let mut edits = 0;
    while at + ms(Duration::from_secs(20)) < first + ms(policy.max_wait) {
        at += ms(Duration::from_secs(20));
        edits += 1;
        d.write_at(&format!("UPDATE books SET title = 'Romola {edits}'"), at)
            .await;
        d.set_clock(at);
        assert_eq!(
            d.not_due(&server).await,
            (
                Some((at + ms(policy.settle)).min(first + ms(policy.max_wait))),
                Due::LocalChanges
            ),
            "after {edits} edits"
        );
    }
    d.set_clock(first + ms(policy.max_wait));
    assert!(d.ran(&server).await, "due at the longest wait");
}

#[tokio::test]
async fn an_idle_library_syncs_on_the_interval() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "idle", t).await;
    let interval = ms(SchedulePolicy::default().interval);
    d.set_clock(t + interval - 1);
    assert_eq!(d.not_due(&server).await, (Some(t + interval), Due::Idle));
    d.set_clock(t + interval);
    assert!(d.ran(&server).await);
}

#[tokio::test]
async fn failures_back_off_doubling_to_a_cap_and_a_success_resets() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "backoff", t).await;
    let mut now = t + ms(SchedulePolicy::default().interval);
    let mut delays = Vec::new();
    for failures in 1..=8 {
        d.set_clock(now);
        assert!(
            d.unreachable().await.is_err(),
            "due after {failures} failures"
        );
        let schedule = d
            .scheduler
            .schedule(&mut d.device.conn, &d.device.replica)
            .await
            .unwrap()
            .unwrap();
        let backoff = schedule.backoff.unwrap();
        assert_eq!(backoff.failures, failures);
        assert_eq!(schedule.why, Some(Due::Retry));
        assert_eq!(schedule.next_at, Some(now + ms(backoff.delay)));
        assert_eq!(d.status(), Status::Failing(backoff));
        d.set_clock(now + ms(backoff.delay) - 1);
        assert_eq!(d.not_due(&server).await.1, Due::Retry);
        delays.push(backoff.delay.as_secs());
        now += ms(backoff.delay);
    }
    assert_eq!(delays, [30, 60, 120, 240, 480, 960, 1800, 1800]);
    d.set_clock(now);
    assert!(d.ran(&server).await);
    assert_eq!(d.status(), Status::Idle);
    assert_eq!(d.not_due(&server).await.1, Due::Idle);
}

/// Over a link that drops every sync, each still reads some of a long log and applies it as it
/// fails, whether the application then records the failure or drops the run first. Only syncs that
/// got no further lengthen the wait.
#[tokio::test]
async fn a_failed_sync_that_got_further_in_the_log_waits_as_after_a_first_failure() {
    async fn position(d: &mut Synced) -> u64 {
        let library = d.library();
        fongo_sync_client::cursor(&mut d.device.conn, library)
            .await
            .unwrap()
    }
    for dropped in [false, true] {
        let server = TestServer::new();
        let t = base();
        let mut d = opened_and_synced(&server, "further", t).await;
        let joined = join(&server, &d.device.credentials).await.unwrap();
        let mut other = Device::in_memory(SCHEMA, replica(), joined).await.unwrap();
        for n in 0..12 {
            other
                .execute(&format!("INSERT INTO books (title) VALUES ('Volume {n}')"))
                .await
                .unwrap();
            other.sync(&server).await.unwrap();
        }
        server.page_batches(1);
        let mut now = t + ms(SchedulePolicy::default().interval);
        // Whether each sync gets further, and the wait after it.
        let syncs = [
            (true, 30),
            (true, 30),
            (true, 30),
            (false, 60),
            (false, 120),
            (true, 30),
            (false, 60),
            (true, 30),
        ];
        for (n, (further, wait)) in syncs.into_iter().enumerate() {
            d.set_clock(now);
            let before = position(&mut d).await;
            let Device {
                conn,
                replica,
                credentials,
            } = &mut d.device;
            let (replica, credentials) = (&*replica, &*credentials);
            let failed = tokio::sync::Notify::new();
            let sync = d.scheduler.sync_if_due(conn, replica, async |conn| {
                server.drop_at(Endpoint::Read, if further { 3 } else { 1 });
                let result =
                    fongo_sync_client::sync(conn, replica, &server, credentials, || server.time())
                        .await;
                failed.notify_one();
                if dropped {
                    std::future::pending::<()>().await;
                }
                result
            });
            tokio::select! {
                biased;
                result = sync => assert!(!dropped && result.is_err(), "{result:?}"),
                () = failed.notified(), if dropped => {}
            }
            assert_eq!(position(&mut d).await > before, further, "sync {n}");
            if n % 2 == 1 {
                d.reopen("1.0");
            }
            let due = Some(now + wait * 1000);
            let schedule = d.schedule().await;
            assert_eq!(
                (schedule.next_at, schedule.why),
                (due, Some(Due::Retry)),
                "sync {n}, dropped after it failed: {dropped}"
            );
            assert_eq!(d.not_due(&server).await, (due, Due::Retry));
            assert_eq!(d.status(), Status::Failing(schedule.backoff.unwrap()));
            now += wait * 1000;
        }
    }
}

/// What a sync sent before it failed is further in the log too.
#[tokio::test]
async fn a_failed_sync_that_sent_an_envelope_waits_as_after_a_first_failure() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "sent-some", t).await;
    server.max_batch_bytes(1_000);
    for n in 0..60 {
        let title = "Middlemarch ".repeat(5);
        d.device
            .execute(&format!("INSERT INTO books (title) VALUES ('{title}{n}')"))
            .await
            .unwrap();
    }
    let mut now = t + ms(SchedulePolicy::default().interval);
    // Whether each sync has an envelope accepted, and the wait after it.
    for (further, wait) in [
        (false, 30),
        (false, 60),
        (true, 30),
        (true, 30),
        (false, 60),
    ] {
        d.set_clock(now);
        let held = server.log_len();
        server.drop_at(Endpoint::Append, if further { 2 } else { 1 });
        assert!(d.if_due(&server).await.is_err());
        assert_eq!(server.log_len() > held, further);
        now += wait * 1000;
        assert_eq!(d.not_due(&server).await, (Some(now), Due::Retry));
    }
}

/// An uplink too slow for the envelope that waits, or a proxy that refuses it, while another device
/// goes on writing: each sync reads what is new and sends the whole envelope in vain. What it read
/// must not bring the next try forward, or the envelope goes up again every half minute.
#[tokio::test]
async fn syncs_that_read_on_but_never_send_wait_longer_each_time() {
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Append {
        Lost,
        Refused,
        CutOff,
    }
    const DAY: i64 = 24 * 60 * 60 * 1000;
    for append in [Append::Lost, Append::Refused, Append::CutOff] {
        let server = TestServer::new();
        let t = base();
        let mut d = opened_and_synced(&server, "never-sent", t).await;
        let joined = join(&server, &d.device.credentials).await.unwrap();
        let mut other = Device::in_memory(SCHEMA, replica(), joined).await.unwrap();
        d.device
            .execute("INSERT INTO books (title) VALUES ('Middlemarch')")
            .await
            .unwrap();
        let mut now = t + ms(SchedulePolicy::default().interval);
        let (end, mut write_at) = (now + DAY, now);
        let mut waits = Vec::new();
        while now < end {
            while write_at <= now {
                other
                    .execute("INSERT INTO books (title) VALUES ('Romola')")
                    .await
                    .unwrap();
                other.sync(&server).await.unwrap();
                write_at += 5 * 60 * 1000;
            }
            d.set_clock(now);
            let sent = server.count(Endpoint::Append);
            match append {
                Append::Lost => {
                    server.drop_at(Endpoint::Append, 1);
                    assert!(d.if_due(&server).await.is_err());
                }
                Append::Refused => {
                    server.refuse_appends(Some(ErrorCode::TooLarge));
                    assert!(d.if_due(&server).await.is_err());
                    server.refuse_appends(None);
                }
                Append::CutOff => {
                    server.hold_nth_on(Endpoint::Append, 1);
                    tokio::select! {
                        result = d.if_due(&server) => panic!("{result:?}"),
                        () = server.held() => {}
                    }
                    server.release();
                }
            }
            // One held never reaches the count: that it was held says that it was sent.
            assert!(append == Append::CutOff || server.count(Endpoint::Append) > sent);
            let (next, why) = d.not_due(&server).await;
            assert_eq!(why, Due::Retry);
            waits.push((next.unwrap() - now) / 1000);
            now = next.unwrap();
        }
        let doubled = waits.iter().zip([30, 60, 120, 240, 480, 960]);
        assert!(
            doubled.clone().all(|(wait, doubled)| *wait == doubled)
                && waits[6..].iter().all(|&wait| wait == 1800),
            "{append:?}: {} tries in a day, waiting {:?}",
            waits.len(),
            &waits[..10]
        );
        assert_eq!(waits.len(), 53, "{append:?}");
    }
}

/// What a sync read and had not applied yet is lost where it is cut off, so nothing was got done.
#[tokio::test]
async fn a_sync_cut_off_with_what_it_read_not_yet_applied_lengthens_the_wait() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "cut-off", t).await;
    let joined = join(&server, &d.device.credentials).await.unwrap();
    let mut other = Device::in_memory(SCHEMA, replica(), joined).await.unwrap();
    for n in 0..6 {
        other
            .execute(&format!("INSERT INTO books (title) VALUES ('Volume {n}')"))
            .await
            .unwrap();
        other.sync(&server).await.unwrap();
    }
    server.page_batches(1);
    let library = d.library();
    let before = fongo_sync_client::cursor(&mut d.device.conn, library)
        .await
        .unwrap();
    let mut now = t + ms(SchedulePolicy::default().interval);
    for wait in [30, 60, 120] {
        d.set_clock(now);
        server.hold_nth_on(Endpoint::Read, 4);
        tokio::select! {
            result = d.if_due(&server) => panic!("{result:?}"),
            () = server.held() => {}
        }
        server.release();
        let after = fongo_sync_client::cursor(&mut d.device.conn, library)
            .await
            .unwrap();
        assert_eq!(after, before);
        now += wait * 1000;
        assert_eq!(d.not_due(&server).await, (Some(now), Due::Retry));
    }
}

#[tokio::test]
async fn a_temporary_refusal_backs_off() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "rate", t).await;
    d.write_at("INSERT INTO books (title) VALUES ('Romola')", t + 1_000)
        .await;
    server.refuse_appends(Some(ErrorCode::RateLimited));
    let settled = t + 1_000 + ms(SchedulePolicy::default().settle);
    d.set_clock(settled);
    assert!(d.if_due(&server).await.is_err());
    let (next, why) = d.not_due(&server).await;
    assert_eq!((next, why), (Some(settled + 30_000), Due::Retry));
    server.refuse_appends(None);
    d.set_clock(settled + 30_000);
    assert!(d.ran(&server).await);
}

#[tokio::test]
async fn a_refusal_of_standing_stops_automatic_sync_until_one_asked_for_succeeds() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "removed", t).await;
    d.write_at("INSERT INTO books (title) VALUES ('Romola')", t + 1_000)
        .await;
    server.refuse_appends(Some(ErrorCode::DeviceRemoved));
    d.set_clock(t + 1_000 + ms(SchedulePolicy::default().settle));
    assert!(d.if_due(&server).await.is_err());
    let schedule = d
        .scheduler
        .schedule(&mut d.device.conn, &d.device.replica)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(schedule.stopped_by, Some(Stop::DeviceRemoved));
    assert_eq!((schedule.next_at, schedule.why), (None, Some(Due::Stopped)));
    assert_eq!(schedule.backoff, None);
    assert_eq!(d.status(), Status::Stopped(Stop::DeviceRemoved));
    d.set_clock(t + 365 * 86_400_000);
    assert_eq!(d.not_due(&server).await, (None, Due::Stopped));

    server.refuse_appends(None);
    d.asked(&server).await.unwrap();
    assert_eq!(d.status(), Status::Idle);
    assert_eq!(d.not_due(&server).await.1, Due::Idle);
}

#[tokio::test]
async fn a_due_renewal_check_waits_a_full_interval_after_a_clock_adjustment() {
    let server = TestServer::new();
    let t = base();
    let interval = ms(SchedulePolicy::default().interval);
    let mut d = opened_and_synced(&server, "renewal-clock", t).await;
    d.scheduler.stop(Stop::LibraryLapsed).await;
    d.set_clock(t + interval);
    let clock = d.clock.clone();
    let ended = t + interval / 2;
    let result = d
        .failing(|| {
            clock.store(ended, Ordering::SeqCst);
            Error::Transport(TransportError::new("disconnected"))
        })
        .await;
    assert!(matches!(result, Err(Error::Transport(_))));
    d.reopen("1.0");
    let next = ended + interval;
    d.set_clock(next - 1);
    assert_eq!(d.not_due(&server).await, (Some(next), Due::Stopped));
    d.set_clock(next);
    assert!(d.ran(&server).await);
}

#[tokio::test]
async fn a_disconnected_renewal_check_waits_another_interval_even_after_reopen() {
    let server = TestServer::new();
    let t = base();
    let interval = ms(SchedulePolicy::default().interval);
    let mut d = opened_and_synced(&server, "lapse-disconnected", t).await;
    for stop in [Stop::LibraryLapsed, Stop::NotEntitled] {
        let start = d.clock.load(Ordering::SeqCst);
        d.scheduler.stop(stop).await;
        d.set_clock(start + interval / 2);
        server.drop_at(fongo_sync_testkit::Endpoint::Read, 1);
        assert!(matches!(d.asked(&server).await, Err(Error::Transport(_))));
        assert_eq!(d.schedule().await.next_at, Some(start + interval));
        d.set_clock(start + interval);
        server.drop_at(fongo_sync_testkit::Endpoint::Read, 1);
        assert!(matches!(d.if_due(&server).await, Err(Error::Transport(_))));
        let next = start + 2 * interval;
        assert_eq!(d.schedule().await.next_at, Some(next));
        assert_eq!(d.status(), Status::Stopped(stop));
        d.reopen("1.0");
        d.set_clock(next - interval / 2);
        server.drop_at(fongo_sync_testkit::Endpoint::Read, 1);
        assert!(matches!(d.asked(&server).await, Err(Error::Transport(_))));
        assert_eq!(d.schedule().await.next_at, Some(next));
        let requests = server.requests();
        d.reopen("1.0");
        d.scheduler.notified();
        d.set_clock(next - 1);
        assert_eq!(d.not_due(&server).await, (Some(next), Due::Stopped));
        assert_eq!(server.requests(), requests);
        d.set_clock(next);
        assert!(d.ran(&server).await);
        assert_eq!(d.status(), Status::Idle);
    }
}

/// A lapse can be put right from another device, so a sync checks again on the interval, and
/// the first that succeeds ends the stop.
#[tokio::test]
async fn a_lapse_is_checked_again_on_the_interval_until_it_is_renewed() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "lapse", t).await;
    server.offer_files(true);
    server.require_entitlement("renewal");
    server.lapse();
    let interval = ms(SchedulePolicy::default().interval);
    d.write_at("INSERT INTO books (title) VALUES ('Romola')", t + 1_000)
        .await;
    let settled = t + 1_000 + ms(SchedulePolicy::default().settle);
    d.set_clock(settled);
    assert!(d.if_due(&server).await.is_err());
    assert_eq!(d.status(), Status::Stopped(Stop::NotEntitled));
    assert_eq!(
        d.not_due(&server).await,
        (Some(settled + interval), Due::Stopped)
    );
    d.set_clock(settled + interval);
    assert!(
        d.if_due(&server).await.is_err(),
        "checked again, still lapsed"
    );
    assert_eq!(
        d.not_due(&server).await,
        (Some(settled + 2 * interval), Due::Stopped)
    );

    fongo_sync_client::present_entitlement(&server, &d.device.credentials, "renewal", || {
        server.time()
    })
    .await
    .unwrap();
    d.set_clock(settled + 2 * interval);
    let IfDue::Ran(report) = d.if_due(&server).await.unwrap() else {
        panic!("checked again once renewed elsewhere");
    };
    assert!(report.sent > 0);
    assert_eq!(d.status(), Status::Idle);
}

#[tokio::test]
async fn never_two_at_once() {
    let server = TestServer::new();
    let t = base();
    let mut d = device(&server, "two", t).await;
    let other = scheduler(&d.dir, &d.clock, d.library(), "1.0");
    let run = d
        .scheduler
        .begin(&mut d.device.conn, &d.device.replica)
        .await
        .unwrap();
    assert!(
        d.scheduler
            .begin(&mut d.device.conn, &d.device.replica)
            .await
            .is_none()
    );
    let Device { conn, replica, .. } = &mut d.device;
    assert_eq!(
        d.scheduler
            .sync_if_due(conn, replica, async |_| Ok::<_, Error>(()))
            .await
            .unwrap(),
        IfDue::Running
    );
    let schedule = d.scheduler.schedule(conn, replica).await.unwrap().unwrap();
    assert!(schedule.running);
    assert_eq!(d.scheduler.health().borrow().status, Status::Syncing);
    assert!(
        other
            .schedule(conn, replica)
            .await
            .unwrap()
            .unwrap()
            .running,
        "another scheduler of the directory shares the runs"
    );
    assert!(other.begin(conn, replica).await.is_none());
    run.end(&Ok::<_, Error>(())).await;
    assert!(
        !d.scheduler
            .schedule(conn, replica)
            .await
            .unwrap()
            .unwrap()
            .running
    );
    assert_eq!(d.status(), Status::Idle);
}

#[tokio::test]
async fn off_means_never_due_and_the_setting_outlives_a_reopen_but_not_forgetting() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "off", t).await;
    d.scheduler.set_automatic(false).await.unwrap();
    assert!(!d.scheduler.health().borrow().automatic);
    d.set_clock(t + 86_400_000);
    assert_eq!(d.if_due(&server).await.unwrap(), IfDue::Off);
    let schedule = d
        .scheduler
        .schedule(&mut d.device.conn, &d.device.replica)
        .await
        .unwrap()
        .unwrap();
    assert!(!schedule.automatic);
    assert_eq!((schedule.next_at, schedule.why), (None, None));

    d.reopen("1.0");
    assert_eq!(d.if_due(&server).await.unwrap(), IfDue::Off);
    d.asked(&server).await.unwrap();
    assert_eq!(
        d.if_due(&server).await.unwrap(),
        IfDue::Off,
        "asked for, still off"
    );

    d.scheduler.forget().await.unwrap();
    assert!(d.scheduler.health().borrow().automatic);
    assert!(d.ran(&server).await, "forgotten: due as at open");
}

/// A sync dropped part-way, as by a timeout around it, counts as failed: automatic syncs back
/// off, so that a server that hangs is not asked again at every ask.
#[tokio::test]
async fn a_sync_dropped_part_way_counts_as_failed() {
    let server = TestServer::new();
    let t = base();
    let mut d = device(&server, "dropped", t).await;
    {
        let Device { conn, replica, .. } = &mut d.device;
        let started = Arc::new(tokio::sync::Notify::new());
        let starting = started.clone();
        let never = d.scheduler.sync_if_due(conn, replica, async move |_| {
            starting.notify_one();
            std::future::pending::<()>().await;
            Ok::<_, Error>(())
        });
        tokio::select! {
            _ = never => panic!("the sync never ends"),
            () = started.notified() => {}
        }
    }
    let schedule = d
        .scheduler
        .schedule(&mut d.device.conn, &d.device.replica)
        .await
        .unwrap()
        .unwrap();
    assert!(!schedule.running);
    assert_eq!(schedule.why, Some(Due::Retry));
    assert_eq!(schedule.backoff.map(|b| b.failures), Some(1));
    assert!(matches!(d.status(), Status::Failing(_)));
    assert!(d.dir.join(SCHEDULE_FILE).exists());
    assert_eq!(d.not_due(&server).await, (Some(t + 30_000), Due::Retry));
    d.set_clock(t + 30_000);
    assert!(d.ran(&server).await);
}

#[tokio::test]
async fn what_arrives_from_another_device_leaves_nothing_due() {
    let server = TestServer::new();
    let t = base();
    let mut a = opened_and_synced(&server, "arrives-a", t).await;
    let credentials = join(&server, &a.device.credentials).await.unwrap();
    let mut b = with("arrives-b", t, credentials).await;
    b.device.execute("DELETE FROM books").await.unwrap();
    assert!(b.ran(&server).await);

    a.write_at("INSERT INTO books (title) VALUES ('Romola')", t + 1_000)
        .await;
    a.set_clock(t + 1_000 + ms(SchedulePolicy::default().settle));
    assert!(a.ran(&server).await);
    let report = b.asked(&server).await.unwrap();
    assert!(report.received > 0);
    b.set_clock(t + 1_000 + ms(SchedulePolicy::default().settle));
    assert_eq!(b.not_due(&server).await.1, Due::Idle);
}

#[test]
fn the_defaults_are_as_decided() {
    let policy = SchedulePolicy::default();
    assert_eq!(policy.settle, Duration::from_secs(30));
    assert_eq!(policy.max_wait, Duration::from_secs(5 * 60));
    assert_eq!(policy.interval, Duration::from_secs(15 * 60));
    assert_eq!(policy.first_backoff, Duration::from_secs(30));
    assert_eq!(policy.max_backoff, Duration::from_secs(30 * 60));
    assert_eq!(policy.backoff(0), Duration::from_secs(30));
    assert_eq!(policy.backoff(u32::MAX), Duration::from_secs(30 * 60));
}

/// Times recorded after the clock reads now count as now: the next sync is not put off by the
/// gap, and a write made after the clock went back is counted by number, not time.
#[tokio::test]
async fn a_clock_set_back_neither_delays_the_next_sync_nor_hides_edits() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "back", t).await;
    let policy = SchedulePolicy::default();
    let back = t - 86_400_000;
    d.set_clock(back);
    assert_eq!(
        d.not_due(&server).await,
        (Some(back + ms(policy.interval)), Due::Idle)
    );
    d.write_at("INSERT INTO books (title) VALUES ('Romola')", back + 1_000)
        .await;
    d.set_clock(back + 1_000);
    assert_eq!(
        d.not_due(&server).await,
        (Some(back + 1_000 + ms(policy.settle)), Due::LocalChanges)
    );
}

#[tokio::test]
async fn a_stop_for_an_update_ends_with_the_update() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "update", t).await;
    d.set_clock(t + ms(SchedulePolicy::default().interval));
    assert!(
        d.failing(|| Error::NewerProtocol {
            server: 9,
            client: 1
        })
        .await
        .is_err()
    );
    assert_eq!(d.status(), Status::Stopped(Stop::NeedsUpdate));
    assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
    d.reopen("1.0");
    assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
    assert_eq!(d.status(), Status::Stopped(Stop::NeedsUpdate));
    d.reopen("1.1");
    assert_eq!(d.schedule().await.why, Some(Due::Open));
    assert_eq!(d.status(), Status::Idle);
    assert!(d.ran(&server).await, "updated: due as at open");
}

#[tokio::test]
async fn a_back_off_with_no_end_is_due_now() {
    let server = TestServer::new();
    let t = base();
    let mut d = device(&server, "no-end", t).await;
    std::fs::write(d.dir.join(SCHEDULE_FILE), r#"{"layout":1,"failures":2}"#).unwrap();
    d.reopen("1.0");
    let schedule = d
        .scheduler
        .schedule(&mut d.device.conn, &d.device.replica)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (schedule.next_at, schedule.why),
        (Some(t), Some(Due::Retry))
    );
    assert!(d.ran(&server).await);
}

#[tokio::test]
async fn a_notification_makes_a_sync_due_at_once_but_not_through_a_back_off() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "notified", t).await;
    d.set_clock(t + 1_000);
    assert_eq!(d.not_due(&server).await.1, Due::Idle);
    d.scheduler.notified();
    let schedule = d
        .scheduler
        .schedule(&mut d.device.conn, &d.device.replica)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (schedule.next_at, schedule.why),
        (Some(t + 1_000), Some(Due::Notified))
    );
    assert!(d.ran(&server).await);
    assert_eq!(d.not_due(&server).await.1, Due::Idle, "the sync ended it");

    d.set_clock(t + ms(SchedulePolicy::default().interval) + 1_000);
    assert!(d.unreachable().await.is_err());
    d.scheduler.notified();
    assert_eq!(d.not_due(&server).await.1, Due::Retry);
}

/// The server's log rolled back behind what this device read stops automatic syncs; the
/// application, once it has resolved the fault, starts them again.
#[tokio::test]
async fn a_log_fault_stops_until_the_application_says_it_was_resolved() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "fault", t).await;
    server.roll_back_to(0);
    d.set_clock(t + ms(SchedulePolicy::default().interval));
    assert!(d.if_due(&server).await.is_err());
    let Status::Stopped(stop @ Stop::LogFault { .. }) = d.status() else {
        panic!("stopped by the fault, not {:?}", d.status());
    };
    assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
    d.scheduler.resume(|s| s == Stop::DeviceRemoved).await;
    assert_eq!(d.status(), Status::Stopped(stop), "not what was put right");
    d.scheduler
        .resume(|s| matches!(s, Stop::LogFault { .. }))
        .await;
    assert_eq!(d.status(), Status::Idle);
    let schedule = d
        .scheduler
        .schedule(&mut d.device.conn, &d.device.replica)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(schedule.why, Some(Due::Open));
}

#[tokio::test]
async fn a_database_without_the_kernel_is_off() {
    let mut conn = SqliteConnectOptions::from_str("sqlite::memory:")
        .unwrap()
        .connect()
        .await
        .unwrap();
    sqlx::query(SCHEMA[0]).execute(&mut conn).await.unwrap();
    let dir = state_dir("off-kernel");
    let scheduler = Scheduler::new(&dir, LibraryId([7; 16]), "1.0");
    assert_eq!(scheduler.health().borrow().status, Status::Unknown);
    let replica = replica();
    assert_eq!(scheduler.schedule(&mut conn, &replica).await.unwrap(), None);
    assert_eq!(
        scheduler
            .sync_if_due(&mut conn, &replica, async |_| Ok::<_, Error>(()))
            .await
            .unwrap(),
        IfDue::Off
    );
    assert_eq!(scheduler.health().borrow().status, Status::Off);
}

/// What the scheduler keeps is the file's first layout: one an application ships, and so one
/// later builds read.
#[tokio::test]
async fn the_kept_schedule_is_layout_one() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "layout", t).await;
    d.scheduler.set_automatic(false).await.unwrap();
    d.scheduler.stop(Stop::NeedsUpdate).await;
    let kept: serde_json::Value =
        serde_json::from_slice(&std::fs::read(d.dir.join(SCHEDULE_FILE)).unwrap()).unwrap();
    let mark = d.device.replica.mark(&mut d.device.conn).await.unwrap();
    let node: String = mark.node.iter().map(|b| format!("{b:02x}")).collect();
    assert_eq!(
        kept,
        serde_json::json!({
            "layout": 1,
            "library": d.library().to_hex(),
            "generation": 3,
            "only_when_asked": true,
            "started": { "node": node, "written": mark.written, "examined": mark.written },
            "ended_at": t,
            "failures": 0,
            "stopped": { "stop": "needs_update", "version": "1.0" },
            "stopped_at": t,
            "success_generation": 1,
            "stop_generation": 3,
        })
    );

    // Earlier layout-one writers recorded only the reason and time.
    let mut earlier = kept;
    earlier.as_object_mut().unwrap().remove("stop_generation");
    earlier
        .as_object_mut()
        .unwrap()
        .remove("success_generation");
    earlier["started"]
        .as_object_mut()
        .unwrap()
        .remove("examined");
    std::fs::write(
        d.dir.join(SCHEDULE_FILE),
        serde_json::to_vec(&earlier).unwrap(),
    )
    .unwrap();
    d.reopen("1.0");
    let schedule = d.schedule().await;
    assert!(!schedule.automatic);
    assert_eq!(schedule.stopped_by, Some(Stop::NeedsUpdate));
    assert_eq!(d.scheduler.health().borrow().file, FileState::Written);
    d.scheduler.resume(|s| s == Stop::NeedsUpdate).await;
    d.scheduler.set_automatic(true).await.unwrap();
    assert!(d.ran(&server).await);
}

/// Health follows what the scheduler sees: syncing while a sync it began runs, and what the last
/// one found after.
#[tokio::test]
async fn health_says_syncing_while_a_sync_runs() {
    let server = TestServer::new();
    let t = base();
    let mut d = device(&server, "health", t).await;
    let mut health = d.scheduler.health();
    assert_eq!(health.borrow_and_update().status, Status::Unknown);
    let seen = health.clone();
    let Device { conn, replica, .. } = &mut d.device;
    d.scheduler
        .sync_if_due(conn, replica, async |_| {
            assert_eq!(seen.borrow().status, Status::Syncing);
            Ok::<_, Error>(())
        })
        .await
        .unwrap();
    assert!(health.has_changed().unwrap());
    let now = health.borrow_and_update().clone();
    assert_eq!((now.status, now.ended_at), (Status::Idle, Some(t)));
}

/// A write the capture triggers date with the wall clock, not one a test dated.
#[tokio::test]
async fn a_write_dated_by_the_triggers_is_due_once_it_settles() {
    let server = TestServer::new();
    let wall = || {
        i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap()
    };
    let mut d = opened_and_synced(&server, "wall", wall()).await;
    let settle = ms(SchedulePolicy::default().settle);
    let before = wall();
    d.device
        .execute("INSERT INTO books (title) VALUES ('Romola')")
        .await
        .unwrap();
    let after = wall();
    d.set_clock(after);
    let (next, why) = d.not_due(&server).await;
    assert_eq!(why, Due::LocalChanges);
    let next = next.unwrap();
    assert!(
        before + settle <= next && next <= after + settle,
        "{before} {next} {after}"
    );
    d.set_clock(next);
    assert!(d.ran(&server).await);
}

/// What stopped automatic syncs, once put right, leaves no back-off of the failures before it.
#[tokio::test]
async fn a_stop_put_right_leaves_no_back_off_behind() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "put-right", t).await;
    let interval = ms(SchedulePolicy::default().interval);
    d.set_clock(t + interval);
    assert!(d.unreachable().await.is_err());
    d.set_clock(t + interval + 30_000);
    assert!(d.unreachable().await.is_err());
    d.scheduler.stop(Stop::LibraryLapsed).await;
    assert_eq!(d.status(), Status::Stopped(Stop::LibraryLapsed));
    d.scheduler.resume(|s| s == Stop::LibraryLapsed).await;
    assert_eq!(d.status(), Status::Idle);
    let schedule = d
        .scheduler
        .schedule(&mut d.device.conn, &d.device.replica)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(schedule.backoff, None);
    assert_eq!(schedule.why, Some(Due::Open));
}

const DAY: i64 = 86_400_000;

/// A failure the test chooses the meaning of.
#[derive(Debug)]
struct Chosen(Ended);

impl SyncFailure for Chosen {
    fn ended(&self) -> Ended {
        self.0
    }
}

impl From<fongo_sync_client::sqlite::Error> for Chosen {
    fn from(error: fongo_sync_client::sqlite::Error) -> Chosen {
        panic!("{error}")
    }
}

impl Synced {
    async fn schedule(&mut self) -> fongo_sync_app::Schedule {
        self.scheduler
            .schedule(&mut self.device.conn, &self.device.replica)
            .await
            .unwrap()
            .unwrap()
    }

    /// A sync, run if due, that ends as `ended` says.
    async fn ending(&mut self, ended: Ended) -> Result<IfDue<()>, Chosen> {
        let Device { conn, replica, .. } = &mut self.device;
        self.scheduler
            .sync_if_due(conn, replica, async |_| Err::<(), _>(Chosen(ended)))
            .await
    }

    /// A sync, run if due, that succeeds without collecting or sending anything.
    async fn idle_sync(&mut self) -> IfDue<()> {
        let Device { conn, replica, .. } = &mut self.device;
        self.scheduler
            .sync_if_due(conn, replica, async |_| Ok::<_, Error>(()))
            .await
            .unwrap()
    }

    fn file(&self) -> Option<Vec<u8>> {
        std::fs::read(self.dir.join(SCHEDULE_FILE)).ok()
    }
}

/// After a sync with the clock far ahead, and an edit made then, a clock put back right lets
/// automatic syncs through on their usual times, every day after as on the first: what was
/// recorded later than the clock counts from when the scheduler first saw it so.
#[tokio::test]
async fn a_clock_put_back_from_far_ahead_stalls_nothing() {
    let policy = SchedulePolicy::default();
    let (interval, settle) = (ms(policy.interval), ms(policy.settle));
    let server = TestServer::new();
    let t = base();
    let ahead = t + 365 * DAY;

    let mut idle = opened_and_synced(&server, "ahead-idle", ahead).await;
    idle.set_clock(t);
    assert_eq!(idle.not_due(&server).await, (Some(t + interval), Due::Idle));
    idle.set_clock(t + interval);
    assert!(
        idle.ran(&server).await,
        "due on the interval from when it was put back"
    );

    let mut edits = opened_and_synced(&server, "ahead-edits", ahead).await;
    edits
        .write_at("INSERT INTO books (title) VALUES ('Romola')", ahead + 1_000)
        .await;
    edits.set_clock(t);
    assert_eq!(
        edits.not_due(&server).await,
        (Some(t + settle), Due::LocalChanges)
    );
    edits.set_clock(t + settle);
    let IfDue::Ran(report) = edits.if_due(&server).await.unwrap() else {
        panic!("the edit made ahead is due once it settles");
    };
    assert!(report.sent > 0);

    let mut retry = opened_and_synced(&server, "ahead-retry", ahead).await;
    retry.set_clock(ahead + interval);
    assert!(retry.unreachable().await.is_err());
    retry.set_clock(t);
    assert_eq!(retry.not_due(&server).await, (Some(t + 30_000), Due::Retry));
    retry.set_clock(t + 30_000);
    assert!(retry.ran(&server).await);

    let mut lapsed = opened_and_synced(&server, "ahead-lapsed", ahead).await;
    lapsed.set_clock(ahead + interval);
    assert!(
        lapsed
            .ending(Ended::Stopped(Stop::LibraryLapsed))
            .await
            .is_err()
    );
    lapsed.set_clock(t);
    assert_eq!(
        lapsed.not_due(&server).await,
        (Some(t + interval), Due::Stopped)
    );
    lapsed.set_clock(t + interval);
    assert!(lapsed.ran(&server).await, "checked again on the interval");

    for d in [&mut idle, &mut edits, &mut retry, &mut lapsed] {
        let mut ran_at = d.schedule().await.next_at.unwrap();
        for day in [1, 2, 7, 30] {
            let ask = t + day * DAY;
            d.set_clock(ask);
            assert!(ask >= ran_at && d.ran(&server).await, "day {day}");
            ran_at = ask + interval;
            assert_eq!(d.not_due(&server).await, (Some(ran_at), Due::Idle));
        }
    }
}

/// A stop that checks again does so on the interval from when it was recorded, though no sync
/// had ended: in a fresh schedule, and in one started anew.
#[tokio::test]
async fn a_lapse_recorded_before_any_sync_ended_is_checked_again() {
    let server = TestServer::new();
    let t = base();
    let interval = ms(SchedulePolicy::default().interval);
    let mut d = device(&server, "lapse-fresh", t).await;
    d.scheduler.stop(Stop::LibraryLapsed).await;
    assert_eq!(d.not_due(&server).await, (Some(t + interval), Due::Stopped));
    d.set_clock(t + interval);
    assert!(d.ran(&server).await);

    d.scheduler.anew(d.library()).await;
    d.set_clock(t + 2 * interval);
    d.scheduler.stop(Stop::LibraryLapsed).await;
    assert_eq!(
        d.not_due(&server).await,
        (Some(t + 3 * interval), Due::Stopped)
    );
    d.set_clock(t + 3 * interval);
    assert!(d.ran(&server).await);
    assert!(Stop::LibraryLapsed.rechecks() && Stop::NotEntitled.rechecks());
    assert!(!Stop::DeviceRemoved.rechecks());
}

/// Cancel at the first suspension after the automatic callback returns
/// success. The collection check and schedule write are both bookkeeping.
#[tokio::test]
async fn cancellation_after_the_sync_returns_success_does_not_back_off() {
    let server = TestServer::new();
    let t = base();
    for busy in [false, true] {
        let mut d = opened_and_synced(&server, &format!("cancel-success-{busy}"), t).await;
        d.scheduler.notified();
        d.set_clock(t + 1000);
        let lock = std::fs::File::create(d.dir.join(SCHEDULE_LOCK_FILE)).unwrap();
        let returned = std::cell::Cell::new(false);
        {
            let Device { conn, replica, .. } = &mut d.device;
            let mut sync = Box::pin(d.scheduler.sync_if_due(conn, replica, async |_| {
                if busy {
                    lock.lock().unwrap();
                }
                returned.set(true);
                Ok::<_, Error>(())
            }));
            std::future::poll_fn(|cx| {
                let result = sync.as_mut().poll(cx);
                if returned.get() {
                    std::task::Poll::Ready(())
                } else {
                    assert!(result.is_pending(), "sync did not run");
                    std::task::Poll::Pending
                }
            })
            .await;
        }
        if busy {
            lock.unlock().unwrap();
        }
        eventually(|| d.status() != Status::Syncing).await;
        assert_eq!(d.status(), Status::Idle);
        assert_eq!(kept(&d)["failures"], 0);
        assert_eq!(kept(&d)["ended_at"], t + 1000);
        assert_eq!(d.schedule().await.why, Some(Due::Idle));
    }
}

/// A manual sync has renewed the library. Cancelling the bookkeeping
/// must not leave it waiting for another renewal check.
#[tokio::test]
async fn cancelling_manual_completion_keeps_a_successful_renewal() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "cancel-manual-renewal", t).await;
    d.scheduler.stop(Stop::LibraryLapsed).await;
    d.set_clock(t + 1_000);
    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    let result = Ok::<(), Error>(());
    let lock = std::fs::File::create(d.dir.join(SCHEDULE_LOCK_FILE)).unwrap();
    lock.lock().unwrap();
    {
        let mut completion = Box::pin(run.end_with_collection(&result, conn, replica));
        std::future::poll_fn(|cx| {
            assert!(completion.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
    }
    lock.unlock().unwrap();
    eventually(|| d.status() != Status::Syncing).await;
    assert_eq!(d.status(), Status::Idle);
    assert_eq!(kept(&d)["ended_at"], t + 1_000);
    assert_eq!(d.schedule().await.why, Some(Due::Idle));
}

#[tokio::test]
async fn manual_completion_respects_refusals_and_skipped_attempts() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "manual-outcomes", base()).await;
    let before = d.file();
    for outcome in [Ended::NoAttempt, Ended::Stopped(Stop::DeviceRemoved)] {
        let Device { conn, replica, .. } = &mut d.device;
        let run = d.scheduler.begin(conn, replica).await.unwrap();
        run.end_with_collection(&Err::<(), _>(Chosen(outcome)), conn, replica)
            .await;
        if outcome == Ended::NoAttempt {
            assert_eq!(d.file(), before);
            assert_eq!(d.status(), Status::Idle);
        }
    }
    assert_eq!(d.status(), Status::Stopped(Stop::DeviceRemoved));
    assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
}

/// Syncs a timeout drops count as failed, so a server that hangs is asked again only once the
/// back-off has passed.
#[tokio::test]
async fn syncs_a_timeout_drops_back_off() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "timeouts", t).await;
    let interval = ms(SchedulePolicy::default().interval);
    let begun = std::sync::atomic::AtomicUsize::new(0);
    for i in 0..6 {
        d.set_clock(t + interval + i * 1_000);
        let Device { conn, replica, .. } = &mut d.device;
        let begun = &begun;
        let hang = d.scheduler.sync_if_due(conn, replica, async |_| {
            begun.fetch_add(1, Ordering::SeqCst);
            std::future::pending::<()>().await;
            Ok::<_, Error>(())
        });
        let _ = tokio::time::timeout(Duration::from_millis(20), hang).await;
    }
    assert_eq!(begun.load(Ordering::SeqCst), 1);
    assert_eq!(
        d.status(),
        Status::Failing(fongo_sync_app::Backoff {
            failures: 1,
            delay: Duration::from_secs(30),
        })
    );
}

/// A directory made read-only until dropped, so that a failing test leaves none behind that
/// cannot be cleaned away.
struct ReadOnly(PathBuf);

impl ReadOnly {
    fn new(dir: &Path) -> ReadOnly {
        set_read_only(dir, true).unwrap();
        ReadOnly(dir.to_owned())
    }
}

impl Drop for ReadOnly {
    fn drop(&mut self) {
        let _ = set_read_only(&self.0, false);
    }
}

fn set_read_only(dir: &Path, read_only: bool) -> std::io::Result<()> {
    let mut permissions = std::fs::metadata(dir)?.permissions();
    permissions.set_readonly(read_only);
    std::fs::set_permissions(dir, permissions)
}

/// A state directory that cannot be written loses nothing the scheduler knows: failures back
/// off and a stop stands, health says the file is behind, and once the directory can be written
/// again the next ask writes it.
#[tokio::test]
async fn a_schedule_that_cannot_be_written_is_kept_in_memory() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "read-only", t).await;
    let interval = ms(SchedulePolicy::default().interval);
    let read_only = ReadOnly::new(&d.dir);
    let mut ran = 0;
    for i in 0..5 {
        d.set_clock(t + interval + i * 1_000);
        if d.unreachable().await.is_err() {
            ran += 1;
        }
    }
    assert_eq!(
        ran, 1,
        "the failure backs off though it could not be written"
    );
    assert_eq!(d.scheduler.health().borrow().file, FileState::NotWritten);
    d.scheduler.stop(Stop::DeviceRemoved).await;
    assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
    assert!(d.scheduler.set_automatic(false).await.is_err());
    assert!(
        !d.scheduler.health().borrow().automatic,
        "the setting holds"
    );

    drop(read_only);
    assert_eq!(d.if_due(&server).await.unwrap(), IfDue::Off);
    assert_eq!(d.scheduler.health().borrow().file, FileState::Written);
    let kept: serde_json::Value = serde_json::from_slice(&d.file().unwrap()).unwrap();
    assert_eq!(kept["stopped"]["stop"], "device_removed");
    assert_eq!(kept["only_when_asked"], true);
    assert_eq!(kept["failures"], 0);
}

/// Temporary files that writes left behind neither stop a later write that would take the same
/// name, nor stay once they are old.
#[tokio::test]
async fn temporary_files_left_behind_stop_nothing() {
    let server = TestServer::new();
    let t = base();
    let dir = state_dir("temporaries");
    let left = |n: usize| dir.join(format!(".{SCHEDULE_FILE}.{}.{n}", std::process::id()));
    for n in 0..256 {
        std::fs::write(left(n), b"{").unwrap();
    }
    let old = dir.join(format!(".{SCHEDULE_FILE}.1.300"));
    std::fs::write(&old, b"{").unwrap();
    let file = std::fs::File::options().write(true).open(&old).unwrap();
    file.set_modified(std::time::SystemTime::now() - Duration::from_secs(2 * 3600))
        .unwrap();
    drop(file);

    let credentials = new_library(&server).await.unwrap();
    let mut device = Device::in_memory(SCHEMA, replica(), credentials)
        .await
        .unwrap();
    let clock = Arc::new(AtomicI64::new(t));
    let scheduler = scheduler(&dir, &clock, device.credentials.library_id(), "1.0");
    assert!(!old.exists(), "an old one is removed");
    let Device {
        conn,
        replica,
        credentials,
    } = &mut device;
    let ran = scheduler
        .sync_if_due(conn, replica, async |conn| {
            fongo_sync_client::sync(conn, replica, &server, credentials, || server.time()).await
        })
        .await
        .unwrap();
    assert!(matches!(ran, IfDue::Ran(_)));
    for n in 0..256 {
        assert_eq!(std::fs::read(left(n)).unwrap(), b"{", "occupied name {n}");
    }
    assert_eq!(scheduler.health().borrow().file, FileState::Written);
}

/// A schedule kept for another library is not this one's, but for the setting: put back over a
/// new library's file, it stops nothing.
#[tokio::test]
async fn another_librarys_schedule_is_not_this_ones() {
    let server = TestServer::new();
    let t = base();
    let mut a = opened_and_synced(&server, "other-library", t).await;
    a.scheduler.set_automatic(false).await.unwrap();
    a.scheduler.stop(Stop::LibraryDeleted).await;
    let a_file = a.file().unwrap();

    let b = new_library(&server).await.unwrap();
    a.device.credentials = b.clone();
    a.scheduler.anew(b.library_id()).await;
    assert_eq!(a.status(), Status::Idle);
    std::fs::write(a.dir.join(SCHEDULE_FILE), &a_file).unwrap();
    a.reopen("1.0");
    assert_eq!(a.status(), Status::Unknown);
    let schedule = a.schedule().await;
    assert_eq!(schedule.stopped_by, None);
    assert!(!schedule.automatic, "the setting is the device's");

    a.scheduler.stop(Stop::LibraryDeleted).await;
    let c = scheduler(&a.dir, &a.clock, LibraryId([9; 16]), "1.0");
    let schedule = a.schedule().await;
    assert_eq!(
        schedule.stopped_by, None,
        "made for another library beside it"
    );
    drop(c);
}

#[tokio::test]
async fn a_cancelled_switched_run_starts_the_destination_backoff_from_one() {
    let server = TestServer::new();
    let t = base();
    let mut d = device(&server, "switch-cancel", t).await;
    assert!(d.unreachable().await.is_err());
    let joined = LibraryId([5; 16]);
    let Device { conn, replica, .. } = &mut d.device;
    let mut run = d.scheduler.begin(conn, replica).await.unwrap();
    run.switched_to(joined);
    drop(run);
    assert_eq!(kept(&d)["library"], joined.to_hex());
    let schedule = d.schedule().await;
    assert_eq!(schedule.why, Some(Due::Retry));
    assert_eq!(schedule.backoff.unwrap().failures, 1);
    assert_eq!(
        schedule.next_at,
        Some(t + ms(SchedulePolicy::default().first_backoff))
    );
}

#[tokio::test]
async fn a_cancelled_switched_run_keeps_its_destination_while_waiting_for_the_lock() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "switch-locked", base()).await;
    let joined = LibraryId([5; 16]);
    let Device { conn, replica, .. } = &mut d.device;
    let mut run = d.scheduler.begin(conn, replica).await.unwrap();
    run.switched_to(joined);
    let lock = std::fs::File::create(d.dir.join(SCHEDULE_LOCK_FILE)).unwrap();
    lock.try_lock().unwrap();
    drop(run);
    drop(lock);
    eventually(|| matches!(d.status(), Status::Failing(_))).await;
    assert_eq!(kept(&d)["library"], joined.to_hex());
    assert_eq!(kept(&d)["failures"], 1);
}

/// An explicit stop after the identity switch is already the new library's,
/// even if its first sync is still in flight when the app shuts down.
#[tokio::test]
async fn a_stop_after_the_switch_is_saved_immediately_and_survives_the_run() {
    let server = TestServer::new();
    for cancel in [false, true] {
        let mut d = opened_and_synced(&server, "switch-stop", base()).await;
        let joined = LibraryId([5; 16]);
        let Device { conn, replica, .. } = &mut d.device;
        let mut run = d.scheduler.begin(conn, replica).await.unwrap();
        run.switched_to(joined);
        d.scheduler.stop(Stop::DeviceRemoved).await;
        let saved = kept(&d);
        if cancel {
            drop(run);
        } else {
            run.end(&Ok::<_, Error>(())).await;
        }
        assert_eq!(d.schedule().await.stopped_by, Some(Stop::DeviceRemoved));
        assert_eq!(saved["library"], joined.to_hex());
        assert_eq!(saved["stopped"]["stop"], "device_removed");
        assert_eq!(kept(&d), saved);
    }
}

#[tokio::test]
async fn forgetting_after_the_switch_names_the_destination_and_outlives_the_run() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "switch-forget", base()).await;
    let joined = LibraryId([5; 16]);
    let Device { conn, replica, .. } = &mut d.device;
    let mut run = d.scheduler.begin(conn, replica).await.unwrap();
    run.switched_to(joined);
    d.scheduler.forget().await.unwrap();
    let saved = kept(&d);
    assert_eq!(saved["library"], joined.to_hex());
    assert_eq!(saved["forgotten"], true);
    drop(run);
    assert_eq!(kept(&d), saved);
}

#[tokio::test]
async fn resuming_an_old_stop_after_the_switch_cannot_lose_the_destination() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "switch-resume", base()).await;
    let joined = LibraryId([5; 16]);
    d.scheduler.stop(Stop::LibraryDeleted).await;
    let Device { conn, replica, .. } = &mut d.device;
    let mut run = d.scheduler.begin(conn, replica).await.unwrap();
    run.switched_to(joined);
    d.scheduler.resume(|_| true).await;
    run.end(&Err::<(), _>(Chosen(Ended::Stopped(Stop::DeviceRemoved))))
        .await;
    assert_eq!(kept(&d)["library"], joined.to_hex());
    assert_eq!(d.schedule().await.stopped_by, Some(Stop::DeviceRemoved));
}

#[tokio::test]
async fn a_successful_switched_run_preserves_the_setting_and_opens_the_destination() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "switch-success", base()).await;
    let joined = LibraryId([5; 16]);
    let Device { conn, replica, .. } = &mut d.device;
    let mut run = d.scheduler.begin(conn, replica).await.unwrap();
    run.switched_to(joined);
    d.scheduler.set_automatic(false).await.unwrap();
    run.end(&Ok::<_, Error>(())).await;
    assert_eq!(kept(&d)["library"], joined.to_hex());
    assert!(!d.schedule().await.automatic);
    d.scheduler.set_automatic(true).await.unwrap();
    assert_eq!(d.schedule().await.why, Some(Due::Open));
}

#[tokio::test]
async fn a_switched_run_respects_a_later_join_in_another_process() {
    let server = TestServer::new();
    for same in [true, false] {
        let mut d = opened_and_synced(&server, "switch-beside", base()).await;
        let mut other = Other::start(&d);
        let joined = LibraryId([5; 16]);
        let Device { conn, replica, .. } = &mut d.device;
        let mut run = d.scheduler.begin(conn, replica).await.unwrap();
        run.switched_to(joined);
        let later = if same { joined } else { LibraryId([7; 16]) };
        other.tell(&format!("anew {}", later.to_hex()));
        other.tell("stop");
        let saved = kept(&d);
        run.end(&Err::<(), _>(Chosen(Ended::Failed))).await;
        assert_eq!(kept(&d), saved);
        if same {
            assert_eq!(d.schedule().await.stopped_by, Some(Stop::DeviceRemoved));
        } else {
            assert_eq!(d.scheduler.health().borrow().file, FileState::LeftBehind);
        }
    }
}

/// A sync of the library the device left, ending after the schedule started anew or was
/// forgotten, records nothing in it.
#[tokio::test]
async fn a_sync_of_the_library_left_ends_without_effect() {
    let server = TestServer::new();
    let t = base();
    for forget in [false, true] {
        let mut d = opened_and_synced(&server, &format!("left-{forget}"), t).await;
        let Device { conn, replica, .. } = &mut d.device;
        let run = d.scheduler.begin(conn, replica).await.unwrap();
        if forget {
            d.scheduler.forget().await.unwrap();
        } else {
            d.scheduler.anew(LibraryId([9; 16])).await;
        }
        run.end(&Err::<(), _>(Chosen(Ended::Stopped(Stop::LibraryDeleted))))
            .await;
        let schedule = d.schedule().await;
        assert_eq!(schedule.stopped_by, None, "forget {forget}");
        assert_eq!(schedule.why, Some(Due::Open));
        assert_eq!(d.status(), Status::Idle);
    }
}

/// Starting anew forgets the schedule but keeps the setting.
#[tokio::test]
async fn starting_anew_forgets_the_schedule_but_not_the_setting() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "anew", t).await;
    d.set_clock(t + ms(SchedulePolicy::default().interval));
    assert!(d.unreachable().await.is_err());
    d.scheduler.set_automatic(false).await.unwrap();
    d.scheduler.anew(LibraryId([9; 16])).await;
    let schedule = d.schedule().await;
    assert!(!schedule.automatic);
    d.scheduler.set_automatic(true).await.unwrap();
    let schedule = d.schedule().await;
    assert_eq!((schedule.why, schedule.backoff), (Some(Due::Open), None));
    let kept: serde_json::Value = serde_json::from_slice(&d.file().unwrap()).unwrap();
    assert_eq!(kept["library"], LibraryId([9; 16]).to_hex());
}

/// A file a newer build wrote is left as it is, and automatic sync is off while it stands.
#[tokio::test]
async fn a_newer_builds_schedule_is_left_as_it_is() {
    let server = TestServer::new();
    let t = base();
    let mut d = device(&server, "newer", t).await;
    let newer = br#"{"layout":2,"only_when_asked":false,"cadence":"weekly"}"#;
    std::fs::write(d.dir.join(SCHEDULE_FILE), newer).unwrap();
    d.reopen("1.0");
    let health = d.scheduler.health().borrow().clone();
    assert_eq!((health.automatic, health.file), (false, FileState::Newer));
    assert_eq!(d.if_due(&server).await.unwrap(), IfDue::Off);
    assert!(d.scheduler.set_automatic(true).await.is_err());
    d.scheduler.stop(Stop::DeviceRemoved).await;
    d.asked(&server).await.unwrap();
    d.scheduler.forget().await.unwrap();
    assert!(!d.scheduler.health().borrow().automatic);
    assert_eq!(d.file().unwrap(), newer);
}

/// A file that cannot be read whole reads as automatic sync off, with what can be read kept, and
/// health says so until a write replaces it.
#[tokio::test]
async fn an_unreadable_schedule_reads_as_automatic_off() {
    let server = TestServer::new();
    let t = base();
    let cases: [(&str, &[u8], bool, FileState); 6] = [
        (
            "truncated",
            br#"{"layout":1,"only_wh"#,
            false,
            FileState::Unreadable,
        ),
        (
            "no-layout",
            br#"{"only_when_asked":false}"#,
            false,
            FileState::Unreadable,
        ),
        (
            "setting",
            br#"{"layout":1,"only_when_asked":"no"}"#,
            false,
            FileState::Unreadable,
        ),
        (
            "failures",
            br#"{"layout":1,"only_when_asked":false,"failures":"x"}"#,
            true,
            FileState::Unreadable,
        ),
        (
            "unknown-stop",
            br#"{"layout":1,"only_when_asked":false,"stopped":{"stop":"gone"}}"#,
            true,
            FileState::Unreadable,
        ),
        (
            "older-field",
            br#"{"layout":1,"failures":0}"#,
            true,
            FileState::Written,
        ),
    ];
    for (name, bytes, automatic, file) in cases {
        let mut d = device(&server, &format!("unreadable-{name}"), t).await;
        std::fs::write(d.dir.join(SCHEDULE_FILE), bytes).unwrap();
        d.reopen("1.0");
        let health = d.scheduler.health().borrow().clone();
        assert_eq!((health.automatic, health.file), (automatic, file), "{name}");
        let schedule = d.schedule().await;
        assert_eq!(schedule.stopped_by, None, "{name}");
        assert_eq!(schedule.backoff, None, "{name}");
    }
    let mut d = device(&server, "unreadable-replaced", t).await;
    std::fs::write(d.dir.join(SCHEDULE_FILE), b"{").unwrap();
    d.reopen("1.0");
    d.scheduler.set_automatic(true).await.unwrap();
    assert_eq!(d.scheduler.health().borrow().file, FileState::Written);
    assert!(d.ran(&server).await);
}

/// A notification is taken only by a sync that begins after it and ends as an attempt: not by
/// one that was no attempt, nor by one already running when it came.
#[tokio::test]
async fn a_notification_waits_for_a_sync_that_takes_it() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "notice", t).await;
    d.set_clock(t + 1_000);
    d.scheduler.notified();
    assert!(d.ending(Ended::NoAttempt).await.is_err());
    assert_eq!(d.schedule().await.why, Some(Due::Notified));

    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    d.scheduler.notified();
    run.end(&Ok::<_, Error>(())).await;
    assert_eq!(d.schedule().await.why, Some(Due::Notified));
    assert!(d.ran(&server).await);
    assert_eq!(d.not_due(&server).await.1, Due::Idle);
}

/// Reading the schedule while a sync runs changes nothing an ask decides by: an edit after the
/// sync waits to settle as any other.
#[tokio::test]
async fn reading_the_schedule_while_a_sync_runs_changes_nothing() {
    let policy = SchedulePolicy::default();
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "read-while", t).await;
    d.write_at("INSERT INTO books (title) VALUES ('Romola')", t + 1_000)
        .await;
    d.set_clock(t + 1_000 + ms(policy.max_wait));
    {
        let Synced {
            device, scheduler, ..
        } = &mut d;
        let Device {
            conn,
            replica,
            credentials,
        } = device;
        let run = scheduler.begin(conn, replica).await.unwrap();
        let schedule = scheduler.schedule(conn, replica).await.unwrap().unwrap();
        assert!(schedule.running);
        assert_eq!(
            schedule.why,
            Some(Due::Idle),
            "what the sync sends is not shown as waiting"
        );
        let result =
            fongo_sync_client::sync(conn, replica, &server, credentials, || server.time()).await;
        run.end(&result).await;
    }
    let edit = t + 305_000;
    d.write_at("INSERT INTO books (title) VALUES ('Daniel Deronda')", edit)
        .await;
    d.set_clock(edit + 1_000);
    assert_eq!(
        d.not_due(&server).await,
        (Some(edit + ms(policy.settle)), Due::LocalChanges)
    );
}

/// Two schedulers of one state directory in a process share one schedule: one's run is the
/// other's, and neither writes over what the other recorded.
#[tokio::test]
async fn two_schedulers_of_one_directory_share_one_schedule() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "shared", t).await;
    let other = scheduler(&d.dir, &d.clock, d.library(), "1.0");
    d.set_clock(t + ms(SchedulePolicy::default().interval));
    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    assert!(other.begin(conn, replica).await.is_none());
    assert_eq!(
        other
            .sync_if_due(conn, replica, async |_| Ok::<_, Error>(()))
            .await
            .unwrap(),
        IfDue::Running
    );
    run.end(&Err::<(), _>(Chosen(Ended::Failed))).await;
    let schedule = other.schedule(conn, replica).await.unwrap().unwrap();
    assert_eq!(schedule.why, Some(Due::Retry));
    assert!(matches!(other.health().borrow().status, Status::Failing(_)));
}

/// A stop recorded while a sync runs stands though the sync succeeds.
#[tokio::test]
async fn a_stop_recorded_during_a_sync_that_succeeds_stands() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "stop-during", t).await;
    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    d.scheduler.stop(Stop::DeviceRemoved).await;
    run.end(&Ok::<_, Error>(())).await;
    assert_eq!(d.status(), Status::Stopped(Stop::DeviceRemoved));

    d.scheduler.resume(|_| true).await;
    d.scheduler.stop(Stop::NotAMember).await;
    d.asked(&server).await.unwrap();
    assert_eq!(
        d.status(),
        Status::Idle,
        "one recorded before the sync began ends"
    );
    let kept: serde_json::Value = serde_json::from_slice(&d.file().unwrap()).unwrap();
    assert!(kept["stopped"].is_null() && kept["stopped_at"].is_null());
}

/// Edits whose settling ends exactly at the interval are local changes; past it, the interval
/// comes first.
#[tokio::test]
async fn local_changes_come_first_only_up_to_the_interval() {
    let server = TestServer::new();
    let t = base();
    for (settle, why) in [(60_000, Due::LocalChanges), (60_001, Due::Idle)] {
        let mut d = opened_and_synced(&server, &format!("order-{settle}"), t).await;
        let policy = SchedulePolicy {
            settle: Duration::from_millis(settle),
            max_wait: Duration::from_secs(3600),
            interval: Duration::from_secs(61),
            ..SchedulePolicy::default()
        };
        d.scheduler = scheduler(&d.dir, &d.clock, d.library(), "1.0").with_policy(policy);
        d.set_clock(t + 1_000);
        d.write_at("INSERT INTO books (title) VALUES ('Romola')", t + 1_000)
            .await;
        assert_eq!(d.not_due(&server).await, (Some(t + 61_000), why));
    }
}

#[test]
fn the_back_off_doubles_sixteen_times_at_most() {
    let policy = SchedulePolicy {
        first_backoff: Duration::from_millis(1),
        max_backoff: Duration::from_secs(86_400),
        ..SchedulePolicy::default()
    };
    assert_eq!(policy.backoff(1), Duration::from_millis(1));
    assert_eq!(policy.backoff(17), Duration::from_millis(1 << 16));
    assert_eq!(policy.backoff(40), Duration::from_millis(1 << 16));
}

/// Each refusal that stands stops automatic sync as what it says.
#[test]
fn every_refusal_that_stands_stops_as_it_says() {
    let refused = |code: ErrorCode| Error::Server {
        status: code.status(),
        code,
    };
    for (code, stop) in [
        (ErrorCode::DeviceRemoved, Stop::DeviceRemoved),
        (ErrorCode::UnknownDevice, Stop::NotAMember),
        (ErrorCode::LibraryNotFound, Stop::NoSuchLibrary),
        (ErrorCode::LibraryDeleted, Stop::LibraryDeleted),
        (ErrorCode::NotEntitled, Stop::NotEntitled),
        (ErrorCode::LibraryLapsed, Stop::LibraryLapsed),
    ] {
        assert_eq!(Stop::of(&refused(code)), Some(stop), "{code:?}");
        assert_eq!(refused(code).ended(), Ended::Stopped(stop));
    }
    for code in [
        ErrorCode::LibraryFull,
        ErrorCode::RateLimited,
        ErrorCode::Internal,
    ] {
        assert_eq!(Stop::of(&refused(code)), None, "{code:?}");
        assert_eq!(refused(code).ended(), Ended::Failed);
    }
    use fongo_sync_client::sqlite::Error as Kernel;
    for newer in [
        Error::NewerProtocol {
            server: 9,
            client: 1,
        },
        Error::NewerClientTables { found: 9, known: 1 },
        Error::Database(Kernel::NewerLayout { found: 9, known: 1 }),
        Error::Database(Kernel::NewerRegistry {
            collection: "books".into(),
            field: "subtitle".into(),
        }),
    ] {
        assert_eq!(Stop::of(&newer), Some(Stop::NeedsUpdate), "{newer:?}");
    }
    let fault = Error::LogFault(fongo_sync_client::LogFault::Rewritten { seq: 42 });
    assert_eq!(Stop::of(&fault), Some(Stop::LogFault { at: 42 }));
}

/// A stop ends the count of failures before it: once it no longer stands, a sync is due as at
/// open, not after a back-off.
#[tokio::test]
async fn a_stop_ends_the_count_of_failures() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "stop-count", t).await;
    let interval = ms(SchedulePolicy::default().interval);
    d.set_clock(t + interval);
    assert!(d.unreachable().await.is_err());
    d.set_clock(t + interval + 30_000);
    assert!(d.unreachable().await.is_err());
    d.set_clock(t + interval + 90_000);
    assert!(d.ending(Ended::Stopped(Stop::NeedsUpdate)).await.is_err());
    d.reopen("1.1");
    let schedule = d.schedule().await;
    assert_eq!((schedule.why, schedule.backoff), (Some(Due::Open), None));
}

/// A sync that was no attempt changes nothing: no back-off, and the next sync due for the same
/// reason, but a few seconds later, so that asking again when one is due does not spin.
#[tokio::test]
async fn a_sync_that_was_no_attempt_changes_nothing() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "no-attempt", t).await;
    let interval = ms(SchedulePolicy::default().interval);
    let before = d.file();
    d.set_clock(t + interval);
    assert!(d.ending(Ended::NoAttempt).await.is_err());
    assert_eq!(d.file(), before);
    assert_eq!(d.status(), Status::Idle);
    let schedule = d.schedule().await;
    assert_eq!(
        (schedule.next_at, schedule.why),
        (Some(t + interval + 5_000), Some(Due::Idle))
    );
}

/// A policy given after the scheduler was made is the one health shows the back-off by.
#[tokio::test]
async fn health_shows_the_back_off_of_the_policy_given() {
    let dir = state_dir("policy");
    std::fs::write(dir.join(SCHEDULE_FILE), br#"{"layout":1,"failures":1}"#).unwrap();
    let policy = SchedulePolicy {
        first_backoff: Duration::from_secs(7),
        ..SchedulePolicy::default()
    };
    let scheduler = Scheduler::new(&dir, LibraryId([7; 16]), "1.0").with_policy(policy);
    let health = scheduler.health().borrow().clone();
    assert_eq!(health.status, Status::Unknown);
    let mut conn = SqliteConnectOptions::from_str("sqlite::memory:")
        .unwrap()
        .connect()
        .await
        .unwrap();
    sqlx::query(SCHEMA[0]).execute(&mut conn).await.unwrap();
    let replica = replica();
    replica.install(&mut conn).await.unwrap();
    scheduler.schedule(&mut conn, &replica).await.unwrap();
    assert_eq!(
        scheduler.health().borrow().status,
        Status::Failing(fongo_sync_app::Backoff {
            failures: 1,
            delay: Duration::from_secs(7),
        })
    );
    let beside = Scheduler::new(&dir, LibraryId([7; 16]), "1.0").with_policy(SchedulePolicy {
        first_backoff: Duration::from_secs(9),
        ..SchedulePolicy::default()
    });
    assert_eq!(
        beside.health().borrow().status,
        Status::Failing(fongo_sync_app::Backoff {
            failures: 1,
            delay: Duration::from_secs(9),
        })
    );
    assert!(scheduler.forget().await.is_ok());
    assert!(scheduler.forget().await.is_ok(), "nothing to forget");
}

/// A backup predating the last collection can reuse its count before the
/// scheduler gets a chance to see the lower count.
#[tokio::test]
async fn a_restored_edit_reusing_a_collected_count_is_due_without_an_intermediate_check() {
    let server = TestServer::new();
    let t = base();
    for manual in [false, true] {
        let name = if manual {
            "manual-equal"
        } else {
            "restored-equal"
        };
        let mut d = opened_and_synced(&server, name, t).await;
        d.device.execute("SAVEPOINT backup").await.unwrap();
        d.write_at("INSERT INTO books (title) VALUES ('Romola')", t)
            .await;
        let settle = ms(d.scheduler.policy().settle);
        d.set_clock(t + settle);
        let Device { conn, replica, .. } = &mut d.device;
        let replica = &*replica;
        let before = replica.mark(conn).await.unwrap();
        if manual {
            let run = d.scheduler.begin(conn, replica).await.unwrap();
            let result = replica.collect(conn).await.map_err(Error::from);
            result.as_ref().unwrap();
            run.end_with_collection(&result, conn, replica).await;
        } else {
            let collected = d
                .scheduler
                .sync_if_due(conn, replica, async |conn| {
                    replica.collect(conn).await.map_err(Error::from)
                })
                .await
                .unwrap();
            assert!(matches!(collected, IfDue::Ran(_)));
        }
        d.device.execute("ROLLBACK TO backup").await.unwrap();
        d.device.execute("RELEASE backup").await.unwrap();

        let at = t + settle + 1_000;
        d.set_clock(at);
        d.write_at("INSERT INTO books (title) VALUES ('Silas Marner')", at)
            .await;
        assert_eq!(
            d.device.replica.mark(&mut d.device.conn).await.unwrap(),
            before
        );
        assert_eq!(d.schedule().await.why, Some(Due::LocalChanges));
        assert_eq!(
            d.not_due(&server).await,
            (Some(at + settle), Due::LocalChanges)
        );
        d.set_clock(at + settle);
        assert!(d.ran(&server).await);
        assert_eq!(d.schedule().await.why, Some(Due::Idle));
    }
}

/// Rolling the database back leaves the schedule file at the later count.
#[tokio::test]
async fn edits_after_a_detected_restore_stay_due_when_the_count_catches_up() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "restored-count", t).await;
    d.device.execute("SAVEPOINT backup").await.unwrap();
    d.write_at(
        "INSERT INTO books (title) VALUES ('Romola'), ('Adam Bede')",
        t,
    )
    .await;
    let settle = ms(SchedulePolicy::default().settle);
    d.set_clock(t + settle);
    assert_eq!(d.idle_sync().await, IfDue::Ran(()));
    d.device.execute("ROLLBACK TO backup").await.unwrap();
    d.device.execute("RELEASE backup").await.unwrap();

    let first = t + settle + 1_000;
    d.set_clock(first);
    d.write_at("INSERT INTO books (title) VALUES ('Silas Marner')", first)
        .await;
    let before = d.file().unwrap();
    assert_eq!(d.schedule().await.why, Some(Due::LocalChanges));
    assert_eq!(
        d.file().unwrap(),
        before,
        "preview must not rewrite the schedule"
    );
    assert_eq!(
        d.not_due(&server).await,
        (Some(first + settle), Due::LocalChanges)
    );

    let last = first + 1_000;
    d.set_clock(last);
    d.write_at("INSERT INTO books (title) VALUES ('Felix Holt')", last)
        .await;
    assert_eq!(
        d.not_due(&server).await,
        (Some(last + settle), Due::LocalChanges)
    );
    d.set_clock(last + settle);
    let IfDue::Ran(report) = d.if_due(&server).await.unwrap() else {
        panic!("the two restored edits should be due");
    };
    assert!(report.sent > 0);
    assert_eq!(d.schedule().await.why, Some(Due::Idle));
}

#[tokio::test]
async fn a_clean_restore_discards_the_stale_mark_on_disk() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "clean-restore", t).await;
    d.device.execute("SAVEPOINT backup").await.unwrap();
    d.write_at("INSERT INTO books (title) VALUES ('Romola')", t)
        .await;
    let settle = ms(SchedulePolicy::default().settle);
    d.set_clock(t + settle);
    assert_eq!(d.idle_sync().await, IfDue::Ran(()));
    d.device.execute("ROLLBACK TO backup").await.unwrap();
    d.device.execute("RELEASE backup").await.unwrap();

    assert_eq!(d.not_due(&server).await.1, Due::Idle);
    let kept: serde_json::Value = serde_json::from_slice(&d.file().unwrap()).unwrap();
    assert!(kept["started"].is_null());
    let at = t + settle + 1_000;
    d.set_clock(at);
    d.write_at("INSERT INTO books (title) VALUES ('Silas Marner')", at)
        .await;
    assert_eq!(
        d.not_due(&server).await,
        (Some(at + settle), Due::LocalChanges)
    );
}

/// A restored copy can be newer than the last sync, yet older than the
/// edits the running scheduler has already seen and started timing.
#[tokio::test]
async fn restored_edits_do_not_inherit_deadlines_from_discarded_writes() {
    let server = TestServer::new();
    let t = base();
    for future in [false, true] {
        let name = if future {
            "restore-future"
        } else {
            "restore-wait"
        };
        let mut d = opened_and_synced(&server, name, t).await;
        let settle = ms(d.scheduler.policy().settle);
        let now = t + if future {
            settle
        } else {
            ms(d.scheduler.policy().max_wait)
        };
        let date = if future { now + 1_000 } else { t };
        d.device.execute("SAVEPOINT backup").await.unwrap();
        d.write_at(
            "INSERT INTO books (title) VALUES ('Romola'), ('Adam Bede')",
            date,
        )
        .await;
        assert_eq!(
            d.not_due(&server).await,
            (Some(t + settle), Due::LocalChanges)
        );
        d.device.execute("ROLLBACK TO backup").await.unwrap();
        d.device.execute("RELEASE backup").await.unwrap();

        d.set_clock(now);
        d.write_at(
            "INSERT INTO books (title) VALUES ('Silas Marner')",
            date.max(now),
        )
        .await;
        let expected = now + settle;
        assert_eq!(
            d.schedule().await.next_at,
            Some(expected),
            "future={future}"
        );
        assert_eq!(
            d.not_due(&server).await,
            (Some(expected), Due::LocalChanges)
        );
        d.set_clock(expected);
        assert!(d.ran(&server).await);
    }
}

/// A replacement database with the same write count has its own node.
#[tokio::test]
async fn a_replacement_node_starts_its_own_settle_delay() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "original-node", t).await;
    let settle = ms(d.scheduler.policy().settle);
    let at = t + settle;
    d.write_at("UPDATE books SET title = 'Romola'", at).await;
    assert_eq!(d.not_due(&server).await, (Some(at), Due::LocalChanges));
    let previous = d.device.replica.mark(&mut d.device.conn).await.unwrap();

    let mut replacement = with("replacement-node", t, d.device.credentials.clone()).await;
    replacement.asked(&server).await.unwrap();
    replacement
        .write_at("UPDATE books SET title = 'Felix Holt' WHERE id = 1", at)
        .await;
    d.device = replacement.device;
    let current = d.device.replica.mark(&mut d.device.conn).await.unwrap();
    assert_ne!(previous.node, current.node);
    assert_eq!(previous.written, current.written);
    d.set_clock(at);
    assert_eq!(d.schedule().await.next_at, Some(at + settle));
    assert_eq!(
        d.not_due(&server).await,
        (Some(at + settle), Due::LocalChanges)
    );
}

/// Writes made before the last sync began, and still not collected, are not local changes: a
/// sync that collected nothing leaves them to the next sync on the interval.
#[tokio::test]
async fn writes_from_before_the_last_sync_began_are_not_local_changes() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "before-began", t).await;
    d.write_at("INSERT INTO books (title) VALUES ('Romola')", t + 1_000)
        .await;
    let settled = t + 1_000 + ms(SchedulePolicy::default().settle);
    d.set_clock(settled);
    assert_eq!(d.idle_sync().await, IfDue::Ran(()));
    assert_eq!(
        d.idle_sync().await,
        IfDue::NotDue {
            next_at: Some(settled + ms(SchedulePolicy::default().interval)),
            why: Due::Idle
        }
    );
}

/// A notification makes no sync due through a stop.
#[tokio::test]
async fn a_notification_does_not_cut_through_a_stop() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "notice-stop", t).await;
    d.scheduler.stop(Stop::DeviceRemoved).await;
    d.scheduler.notified();
    assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
}

/// What a scheduler in another process wrote is taken in at the next ask where it differs from
/// what this one last wrote or read, whatever its generation; another library's leaves this one
/// behind.
#[tokio::test]
async fn a_schedule_another_process_wrote_later_is_taken_in() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "elsewhere", t).await;
    let mut kept: serde_json::Value = serde_json::from_slice(&d.file().unwrap()).unwrap();
    let generation = kept["generation"].as_u64().unwrap();
    let file = d.dir.join(SCHEDULE_FILE);
    let mut write = |generation: u64, failures: u32, library: String| {
        kept["generation"] = generation.into();
        kept["failures"] = failures.into();
        kept["library"] = library.into();
        std::fs::write(&file, kept.to_string()).unwrap();
    };

    write(generation + 5, 2, d.library().to_hex());
    assert_eq!(d.not_due(&server).await, (Some(t + 60_000), Due::Retry));
    write(generation + 5, 0, d.library().to_hex());
    assert_eq!(
        d.not_due(&server).await.1,
        Due::Idle,
        "at the same generation"
    );
    write(generation + 2, 2, d.library().to_hex());
    assert_eq!(d.not_due(&server).await.1, Due::Retry, "at an earlier one");
    write(generation + 9, 0, LibraryId([9; 16]).to_hex());
    assert_eq!(
        d.if_due(&server).await.unwrap(),
        IfDue::Off,
        "another library's"
    );
    assert_eq!(d.scheduler.health().borrow().file, FileState::LeftBehind);
}

/// A write dated after the clock counts from when an ask first saw it, and from the clock where
/// that is put back further: for the longest wait as for settling.
#[tokio::test]
async fn a_write_dated_ahead_counts_from_when_it_was_seen() {
    let server = TestServer::new();
    let t = base();
    let (minute, hour) = (60_000, 3_600_000);
    let c = t + 1_000;

    let mut longest = opened_and_synced(&server, "dated-ahead-longest", t).await;
    longest.scheduler = scheduler(&longest.dir, &longest.clock, longest.library(), "1.0")
        .with_policy(SchedulePolicy {
            settle: Duration::from_secs(600),
            max_wait: Duration::from_secs(300),
            ..SchedulePolicy::default()
        });
    longest.set_clock(c);
    longest
        .write_at("INSERT INTO books (title) VALUES ('Romola')", c + hour)
        .await;
    assert_eq!(
        longest.not_due(&server).await,
        (Some(c + 5 * minute), Due::LocalChanges)
    );

    let mut settles = opened_and_synced(&server, "dated-ahead-settles", t).await;
    settles.set_clock(c);
    settles
        .write_at("INSERT INTO books (title) VALUES ('Romola')", c + hour)
        .await;
    assert_eq!(
        settles.not_due(&server).await,
        (Some(c + 30_000), Due::LocalChanges)
    );
    let back = c - 10 * minute;
    settles.set_clock(back);
    assert_eq!(
        settles.not_due(&server).await,
        (Some(back + 30_000), Due::LocalChanges)
    );
}

/// Writes another process's sync took in are no longer counted from when this one saw them.
#[tokio::test]
async fn writes_another_process_synced_are_counted_no_more() {
    let server = TestServer::new();
    let t = base();
    let minute = 60_000;
    let c = t + 1_000;
    let mut d = opened_and_synced(&server, "synced-elsewhere", t).await;
    d.set_clock(c);
    d.write_at("INSERT INTO books (title) VALUES ('Romola')", c)
        .await;
    assert_eq!(
        d.not_due(&server).await,
        (Some(c + 30_000), Due::LocalChanges)
    );

    let mark = d.device.replica.mark(&mut d.device.conn).await.unwrap();
    let mut kept: serde_json::Value = serde_json::from_slice(&d.file().unwrap()).unwrap();
    let node: String = mark.node.iter().map(|b| format!("{b:02x}")).collect();
    kept["generation"] = (kept["generation"].as_u64().unwrap() + 5).into();
    kept["started"] = serde_json::json!({ "node": node, "written": mark.written });
    kept["ended_at"] = c.into();
    std::fs::write(d.dir.join(SCHEDULE_FILE), kept.to_string()).unwrap();

    let later = c + 6 * minute;
    d.set_clock(later);
    d.write_at("INSERT INTO books (title) VALUES ('Daniel Deronda')", later)
        .await;
    let preview = d.schedule().await;
    assert_eq!(preview.next_at, Some(later + 30_000));
    assert_eq!(preview.why, Some(Due::LocalChanges));
    assert_eq!(
        d.not_due(&server).await,
        (Some(later + 30_000), Due::LocalChanges)
    );
}

/// A sync asked for while an ask is reading what waits to be sent runs, and the ask then finds
/// it running rather than starting another.
#[tokio::test]
async fn an_ask_reading_what_waits_finds_a_sync_begun_meanwhile() {
    use std::future::Future;
    use std::task::Poll;
    let server = TestServer::new();
    let t = base();
    let credentials = new_library(&server).await.unwrap();
    let mut a = with("meanwhile", t, credentials.clone()).await;
    let mut b = Device::in_memory(SCHEMA, replica(), credentials)
        .await
        .unwrap();
    let beside = scheduler(&a.dir, &a.clock, a.library(), "1.0");
    let health = a.scheduler.health();
    let Device { conn, replica, .. } = &mut a.device;
    let mut ask = std::pin::pin!(
        a.scheduler
            .sync_if_due(conn, replica, async |_| Ok::<_, Error>(()))
    );
    loop {
        let polled = std::future::poll_fn(|cx| Poll::Ready(ask.as_mut().poll(cx))).await;
        assert!(polled.is_pending(), "the ask waits on the database");
        if health.borrow().status != Status::Unknown {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let run = beside.begin(&mut b.conn, &b.replica).await.unwrap();
    assert_eq!(ask.await.unwrap(), IfDue::Running);
    run.end(&Err::<(), _>(Chosen(Ended::NoAttempt))).await;
}

/// Not a test of its own: the other process the tests below run, a scheduler of the directory
/// its environment names, which does what each line of its input says and answers each with a
/// line.
#[tokio::test]
async fn another_process() {
    use std::io::BufRead;
    let Ok(dir) = std::env::var("FONGO_SCHEDULE_OTHER_DIR") else {
        return;
    };
    let library = std::env::var("FONGO_SCHEDULE_OTHER_LIBRARY").unwrap();
    let library = LibraryId::from_hex(&library).unwrap();
    let at: i64 = std::env::var("FONGO_SCHEDULE_OTHER_CLOCK")
        .unwrap()
        .parse()
        .unwrap();
    let scheduler = Scheduler::new(&dir, library, "1.0").with_clock(move || at);
    for line in std::io::stdin().lock().lines() {
        let line = line.unwrap();
        match line.split(' ').collect::<Vec<_>>()[..] {
            ["off"] => scheduler.set_automatic(false).await.unwrap(),
            ["on"] => scheduler.set_automatic(true).await.unwrap(),
            ["stop"] => scheduler.stop(Stop::DeviceRemoved).await,
            ["resume"] => scheduler.resume(|_| true).await,
            ["forget"] => scheduler.forget().await.unwrap(),
            ["anew", library] => scheduler.anew(LibraryId::from_hex(library).unwrap()).await,
            ["success" | "failed" | "lapsed" | "removed" | "update"] => {
                let mut db = SqliteConnectOptions::new()
                    .in_memory(true)
                    .connect()
                    .await
                    .unwrap();
                sqlx::query(SCHEMA[0]).execute(&mut db).await.unwrap();
                let replica = replica();
                replica.install(&mut db).await.unwrap();
                // This database only stands in for the one the test's device has, so how far in
                // the log it is must not be read: a later build's client tables prevent it.
                for sql in [
                    "CREATE TABLE fongo_client_meta (layout INTEGER NOT NULL)",
                    "INSERT INTO fongo_client_meta VALUES (1000)",
                ] {
                    sqlx::query(sql).execute(&mut db).await.unwrap();
                }
                let run = scheduler.begin(&mut db, &replica).await.unwrap();
                let result = match line.as_str() {
                    "failed" => Err(Chosen(Ended::Failed)),
                    "lapsed" => Err(Chosen(Ended::Stopped(Stop::LibraryLapsed))),
                    "removed" => Err(Chosen(Ended::Stopped(Stop::DeviceRemoved))),
                    "update" => Err(Chosen(Ended::Stopped(Stop::NeedsUpdate))),
                    _ => Ok(()),
                };
                run.end(&result).await;
            }
            ["look"] => scheduler.resume(|_| false).await,
            ["quit"] => return,
            _ => panic!("{line}"),
        }
        println!("done {line}");
    }
}

/// A scheduler of the same directory in another process: this test binary, running
/// [`another_process`].
struct Other {
    child: std::process::Child,
    input: std::process::ChildStdin,
    output: std::io::BufReader<std::process::ChildStdout>,
}

impl Other {
    fn start(d: &Synced) -> Other {
        use std::process::{Command, Stdio};
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "another_process",
                "--exact",
                "--nocapture",
                "--test-threads",
                "1",
            ])
            .env("FONGO_SCHEDULE_OTHER_DIR", &d.dir)
            .env("FONGO_SCHEDULE_OTHER_LIBRARY", d.library().to_hex())
            .env(
                "FONGO_SCHEDULE_OTHER_CLOCK",
                d.clock.load(Ordering::SeqCst).to_string(),
            )
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        Other {
            input: child.stdin.take().unwrap(),
            output: std::io::BufReader::new(child.stdout.take().unwrap()),
            child,
        }
    }

    /// Has the other process do `command`, and waits until it has.
    fn tell(&mut self, command: &str) {
        use std::io::{BufRead, Write};
        writeln!(self.input, "{command}").unwrap();
        self.input.flush().unwrap();
        let done = format!("done {command}");
        loop {
            let mut line = String::new();
            assert_ne!(self.output.read_line(&mut line).unwrap(), 0, "it ended");
            if line.trim_end().ends_with(&done) {
                return;
            }
        }
    }
}

impl Drop for Other {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn kept(d: &Synced) -> serde_json::Value {
    serde_json::from_slice(&d.file().unwrap()).unwrap()
}

/// A setting another process changed while a sync ran here outlives the sync's end, and a
/// restart.
#[tokio::test]
async fn a_setting_another_process_changed_during_a_run_outlives_it() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "other-setting", t).await;
    let mut other = Other::start(&d);
    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    other.tell("off");
    run.end(&Ok::<_, Error>(())).await;
    assert!(!d.scheduler.health().borrow().automatic);
    assert_eq!(kept(&d)["only_when_asked"], true);
    d.reopen("1.0");
    assert!(!d.scheduler.health().borrow().automatic);
}

/// A change made here takes in first what another process wrote, and writes past it.
#[tokio::test]
async fn a_change_takes_in_what_another_process_wrote_first() {
    let server = TestServer::new();
    let t = base();
    let d = opened_and_synced(&server, "other-first", t).await;
    let before = kept(&d)["generation"].as_u64().unwrap();
    let mut other = Other::start(&d);
    other.tell("stop");
    d.scheduler.set_automatic(false).await.unwrap();
    let after = kept(&d);
    assert_eq!(after["generation"].as_u64().unwrap(), before + 2);
    assert_eq!(after["stopped"]["stop"], "device_removed");
    assert_eq!(after["only_when_asked"], true);
    assert_eq!(d.status(), Status::Stopped(Stop::DeviceRemoved));

    other.tell("on");
    d.scheduler.stop(Stop::NotEntitled).await;
    let after = kept(&d);
    assert_eq!(after["stopped"]["stop"], "not_entitled");
    assert_eq!(after["only_when_asked"], false);
    other.tell("off");
    d.scheduler.anew(d.library()).await;
    assert_eq!(kept(&d)["only_when_asked"], true);
}

/// The clock is corrected during the first check. A second process
/// has already retried on the corrected clock when the first times out.
#[tokio::test]
async fn a_late_timeout_respects_the_renewal_deadline_set_after_clock_correction() {
    let server = TestServer::new();
    let t = base();
    let interval = ms(SchedulePolicy::default().interval);
    let mut d = opened_and_synced(&server, "renewal-adjusted", t).await;
    d.scheduler.stop(Stop::LibraryLapsed).await;
    d.set_clock(t + DAY);
    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    d.set_clock(t + interval);
    let mut other = Other::start(&d);
    other.tell("failed");
    let next = t + 2 * interval;
    assert_eq!(d.schedule().await.next_at, Some(next));
    d.set_clock(next - 1);
    run.end(&Err::<(), _>(Chosen(Ended::Failed))).await;
    d.reopen("1.0");
    assert_eq!(d.not_due(&server).await, (Some(next), Due::Stopped));
    d.set_clock(next);
    assert!(d.ran(&server).await);
}

/// A transient failure in another process is not a new refusal.
#[tokio::test]
async fn a_success_clears_a_lapse_even_if_another_process_failed_its_renewal_check() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "other-renewal", t).await;
    d.scheduler.stop(Stop::LibraryLapsed).await;
    let interval = ms(SchedulePolicy::default().interval);
    d.set_clock(t + interval);
    let mut other = Other::start(&d);
    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    other.tell("failed");
    assert_eq!(d.schedule().await.next_at, Some(t + 2 * interval));
    run.end(&Ok::<_, Error>(())).await;
    assert_eq!(d.status(), Status::Idle);
    d.reopen("1.0");
    assert_eq!(d.schedule().await.stopped_by, None);
}

/// Two processes checked the same lapse. The failed check may finish
/// recording its reply after the successful one cleared the stop.
#[tokio::test]
async fn a_delayed_renewal_refusal_cannot_restore_a_lapse_cleared_elsewhere() {
    let server = TestServer::new();
    for stop in [Stop::LibraryLapsed, Stop::NotEntitled, Stop::DeviceRemoved] {
        let mut d = opened_and_synced(&server, &format!("renewed-{stop:?}"), base()).await;
        d.scheduler.stop(Stop::LibraryLapsed).await;
        let mut other = Other::start(&d);
        let Device { conn, replica, .. } = &mut d.device;
        let run = d.scheduler.begin(conn, replica).await.unwrap();
        other.tell("success");
        other.tell("off");
        let saved = kept(&d);
        run.end(&Err::<(), _>(Chosen(Ended::Stopped(stop)))).await;
        if stop.rechecks() {
            assert_eq!(d.status(), Status::Idle);
            assert_eq!(kept(&d), saved);
        } else {
            assert_eq!(d.status(), Status::Stopped(stop));
        }
        d.reopen("1.0");
        let schedule = d.schedule().await;
        assert!(!schedule.automatic);
        assert_eq!(schedule.stopped_by, (!stop.rechecks()).then_some(stop));
    }
}

/// Both processes can finish at the same clock reading. Even after a
/// setting change, a late timeout must not replace the other run's mark.
#[tokio::test]
async fn an_overlapping_failure_keeps_the_success_saved_by_another_process() {
    let server = TestServer::new();
    for cancelled in [false, true] {
        let mut d = opened_and_synced(&server, &format!("other-success-{cancelled}"), base()).await;
        let mut other = Other::start(&d);
        let Device { conn, replica, .. } = &mut d.device;
        let run = d.scheduler.begin(conn, replica).await.unwrap();
        other.tell("success");
        other.tell("off");
        other.tell("on");
        let saved = kept(&d);
        d.scheduler.notified();
        if cancelled {
            drop(run);
        } else {
            run.end(&Err::<(), _>(Chosen(Ended::Failed))).await;
        }
        assert_eq!(d.status(), Status::Idle);
        assert_eq!(kept(&d), saved);
        assert_eq!(d.schedule().await.why, Some(Due::Notified));
        assert!(d.unreachable().await.is_err());
        assert_eq!(d.schedule().await.backoff.unwrap().failures, 1);
    }
}

#[tokio::test]
async fn a_setting_change_does_not_suppress_a_real_failure() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "settings-failure", base()).await;
    let mut other = Other::start(&d);
    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    other.tell("off");
    other.tell("on");
    run.end(&Err::<(), _>(Chosen(Ended::Failed))).await;
    assert_eq!(d.schedule().await.backoff.unwrap().failures, 1);
}

#[tokio::test]
async fn a_late_timeout_preserves_a_retry_started_after_an_overlapping_success() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "success-then-retry", base()).await;
    let mut other = Other::start(&d);
    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    other.tell("success");
    other.tell("failed");
    let saved = kept(&d);
    drop(run);
    assert_eq!(kept(&d), saved);
    assert_eq!(d.schedule().await.backoff.unwrap().failures, 1);
}

/// A process finishes one sync and starts another before the first
/// window saves its result. That old result cannot cover the later attempt.
#[tokio::test]
async fn a_late_success_preserves_a_retry_started_after_an_overlapping_success() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "late-success-retry", t).await;
    let mut other = Other::start(&d);
    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    other.tell("success");
    other.tell("failed");
    other.tell("off");
    other.tell("on");
    let saved = kept(&d);
    let deadline = t + ms(d.scheduler.policy().first_backoff);
    d.set_clock(deadline - 1);
    run.end(&Ok::<_, Error>(())).await;
    assert_eq!(d.not_due(&server).await, (Some(deadline), Due::Retry));
    assert_eq!(kept(&d), saved);
    d.reopen("1.0");
    assert_eq!(d.not_due(&server).await, (Some(deadline), Due::Retry));
    d.set_clock(deadline);
    assert!(d.ran(&server).await);
    assert_eq!(d.schedule().await.backoff, None);
}

/// With no intervening success, an overlapping success still resolves
/// the failure of the same round of attempts.
#[tokio::test]
async fn a_success_clears_an_overlapping_failure_without_an_intervening_success() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "same-round-success", base()).await;
    let mut other = Other::start(&d);
    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    other.tell("failed");
    other.tell("off");
    other.tell("on");
    run.end(&Ok::<_, Error>(())).await;
    assert_eq!(d.status(), Status::Idle);
    assert_eq!(d.schedule().await.why, Some(Due::Idle));
    assert_eq!(kept(&d)["failures"], 0);
}

#[tokio::test]
async fn a_device_removal_still_stops_sync_after_an_overlapping_success() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "success-then-removal", base()).await;
    let mut other = Other::start(&d);
    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    other.tell("success");
    run.end(&Err::<(), _>(Chosen(Ended::Stopped(Stop::DeviceRemoved))))
        .await;
    assert_eq!(d.status(), Status::Stopped(Stop::DeviceRemoved));
    assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
}

/// An overlapping renewal check can time out after another process
/// confirmed renewal. It must not delay the next requested sync.
#[tokio::test]
async fn a_late_renewal_timeout_keeps_the_success_recorded_elsewhere() {
    let server = TestServer::new();
    for cancelled in [false, true] {
        let t = base();
        let mut d = opened_and_synced(&server, &format!("renewal-timeout-{cancelled}"), t).await;
        d.scheduler.stop(Stop::NotEntitled).await;
        let mut other = Other::start(&d);
        let Device { conn, replica, .. } = &mut d.device;
        let run = d.scheduler.begin(conn, replica).await.unwrap();
        other.tell("success");
        let saved = kept(&d);
        d.set_clock(t + 1000);
        d.scheduler.notified();
        if cancelled {
            drop(run);
        } else {
            run.end(&Err::<(), _>(Error::Transport(TransportError::new(
                "timeout",
            ))))
            .await;
        }
        assert_eq!(d.status(), Status::Idle);
        assert_eq!(kept(&d), saved);
        assert_eq!(d.schedule().await.why, Some(Due::Notified));

        // A fresh attempt after renewal still backs off normally.
        assert!(d.unreachable().await.is_err());
        d.reopen("1.0");
        assert_eq!(d.schedule().await.backoff.unwrap().failures, 1);
    }
}

/// Two checks of the same subscription can finish in either order.
/// A removed device must stop polling even if the lapse was recorded first.
#[tokio::test]
async fn overlapping_renewal_checks_keep_device_removal_in_either_order() {
    let server = TestServer::new();
    for (first, last) in [
        ("lapsed", Stop::DeviceRemoved),
        ("removed", Stop::LibraryLapsed),
    ] {
        let t = base();
        let mut d = opened_and_synced(&server, &format!("overlap-{first}"), t).await;
        d.scheduler.stop(Stop::NotEntitled).await;
        let interval = ms(d.scheduler.policy().interval);
        d.set_clock(t + interval);
        let mut other = Other::start(&d);
        let Device { conn, replica, .. } = &mut d.device;
        let run = d.scheduler.begin(conn, replica).await.unwrap();
        other.tell(first);
        run.end(&Err::<(), _>(Chosen(Ended::Stopped(last)))).await;
        assert_eq!(d.status(), Status::Stopped(Stop::DeviceRemoved), "{first}");
        d.reopen("1.0");
        d.set_clock(t + 3 * interval);
        d.scheduler.notified();
        assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
        assert_eq!(d.schedule().await.stopped_by, Some(Stop::DeviceRemoved));
        d.scheduler.resume(|s| s == Stop::DeviceRemoved).await;
        assert!(d.ran(&server).await);
    }
}

/// The scheduler may have seen a lapse that another process has since
/// cleared. Remembering that stop must not hide a device removal.
#[tokio::test]
async fn an_observed_then_cleared_lapse_does_not_mask_device_removal() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "lapse-cleared-removal", base()).await;
    let mut other = Other::start(&d);
    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    other.tell("lapsed");
    d.scheduler.set_automatic(true).await.unwrap();
    assert_eq!(d.schedule().await.stopped_by, Some(Stop::LibraryLapsed));
    other.tell("success");
    run.end(&Err::<(), _>(Chosen(Ended::Stopped(Stop::DeviceRemoved))))
        .await;
    assert_eq!(d.status(), Status::Stopped(Stop::DeviceRemoved));
    d.reopen("1.0");
    d.scheduler.notified();
    assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
    assert_eq!(d.schedule().await.stopped_by, Some(Stop::DeviceRemoved));
}

/// A superseded run must not replace the write mark saved with a newer
/// refusal, even when the reason for the refusal is preserved.
#[tokio::test]
async fn a_newer_refusal_keeps_its_saved_write_mark() {
    let server = TestServer::new();
    for outcome in [
        Ok(()),
        Err(Ended::Failed),
        Err(Ended::Stopped(Stop::LibraryLapsed)),
    ] {
        let t = base();
        let mut d = opened_and_synced(&server, &format!("saved-stop-{outcome:?}"), t).await;
        let mut other = Other::start(&d);
        let Device { conn, replica, .. } = &mut d.device;
        let run = d.scheduler.begin(conn, replica).await.unwrap();
        other.tell("removed");
        let saved = kept(&d);
        d.set_clock(t + 1_000);
        run.end(&outcome.map_err(Chosen)).await;
        assert_eq!(d.status(), Status::Stopped(Stop::DeviceRemoved));
        assert_eq!(kept(&d), saved);
    }
}

#[tokio::test]
async fn a_success_on_another_version_keeps_the_refused_versions_update_stop() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "version-specific-success", base()).await;
    let mut old = Other::start(&d);
    old.tell("update");
    d.reopen("2.0");
    assert!(d.ran(&server).await);
    assert_eq!(d.schedule().await.why, Some(Due::Idle));
    d.reopen("1.0");
    assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
    assert_eq!(d.status(), Status::Stopped(Stop::NeedsUpdate));

    // A successful manual retry on the refused version still clears it.
    d.asked(&server).await.unwrap();
    assert_eq!(d.schedule().await.stopped_by, None);
    assert_eq!(kept(&d)["stopped"], serde_json::Value::Null);
}

#[tokio::test]
async fn an_overlapping_update_stop_for_another_version_keeps_this_runs_result() {
    let server = TestServer::new();
    for success in [false, true] {
        let mut d = opened_and_synced(&server, "version-specific-overlap", base()).await;
        let mut old = Other::start(&d);
        d.reopen("2.0");
        let Device { conn, replica, .. } = &mut d.device;
        let run = d.scheduler.begin(conn, replica).await.unwrap();
        old.tell("update");
        let saved = kept(&d);
        let result = if success {
            Ok(())
        } else {
            Err(Chosen(Ended::Failed))
        };
        run.end(&result).await;
        let after = kept(&d);
        assert_eq!(after["stopped"], saved["stopped"]);
        assert_eq!(after["stop_generation"], saved["stop_generation"]);
        if success {
            assert_eq!(d.schedule().await.why, Some(Due::Idle));
            assert_eq!(after["success_generation"], after["generation"]);
        } else {
            assert_eq!(d.schedule().await.why, Some(Due::Retry));
            assert_eq!(after["failures"], 1);
        }
        d.reopen("1.0");
        assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
    }
}

/// The older build finishes last. Its update warning belongs to that
/// version, while the other process already saved a result for this library.
#[tokio::test]
async fn a_late_update_warning_keeps_an_overlapping_success_or_retry() {
    let server = TestServer::new();
    for outcome in ["failed", "success"] {
        let t = base();
        let mut d = opened_and_synced(&server, "late-update", t).await;
        let mut current = Other::start(&d);
        d.reopen("0.9");
        d.write_at("INSERT INTO books (title) VALUES ('Romola')", t)
            .await;
        let Device { conn, replica, .. } = &mut d.device;
        let run = d.scheduler.begin(conn, replica).await.unwrap();
        current.tell(outcome);
        current.tell("off");
        current.tell("on");
        let saved = kept(&d);
        d.set_clock(t + 1000);
        run.end(&Err::<(), _>(Chosen(Ended::Stopped(Stop::NeedsUpdate))))
            .await;
        assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
        let after = kept(&d);
        assert_eq!(after["stopped"]["version"], "0.9");
        assert_eq!(after["stopped_at"], t + 1000);
        for field in ["failures", "ended_at", "started", "success_generation"] {
            assert_eq!(after[field], saved[field], "{outcome}: {field}");
        }

        d.reopen("1.0");
        if outcome == "failed" {
            let deadline = t + ms(d.scheduler.policy().first_backoff);
            assert_eq!(d.not_due(&server).await, (Some(deadline), Due::Retry));
        } else {
            assert_eq!(d.schedule().await.why, Some(Due::Open));
        }
    }
}

#[tokio::test]
async fn a_settings_change_alone_does_not_preserve_failures_before_an_update_warning() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "update-after-setting", base()).await;
    d.scheduler.notified();
    d.ending(Ended::Failed).await.unwrap_err();
    let mut current = Other::start(&d);
    d.reopen("0.9");
    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    current.tell("off");
    current.tell("on");
    run.end(&Err::<(), _>(Chosen(Ended::Stopped(Stop::NeedsUpdate))))
        .await;
    assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
    d.reopen("1.0");
    assert_eq!(d.schedule().await.why, Some(Due::Open));
}

#[cfg(unix)]
#[tokio::test]
async fn an_update_warning_before_the_first_read_keeps_the_saved_retry() {
    use std::os::unix::fs::PermissionsExt;

    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "update-before-read", t).await;
    d.scheduler.notified();
    d.ending(Ended::Failed).await.unwrap_err();
    let saved = kept(&d);
    let path = d.dir.join(SCHEDULE_FILE);
    let original = std::fs::metadata(&path).unwrap().permissions();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
    d.reopen("0.9");
    d.set_clock(t + 1000);
    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    run.end(&Err::<(), _>(Chosen(Ended::Stopped(Stop::NeedsUpdate))))
        .await;
    std::fs::set_permissions(&path, original).unwrap();
    assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
    let after = kept(&d);
    assert_eq!(after["stopped"]["version"], "0.9");
    assert_eq!(after["started"], saved["started"]);
    assert_eq!(after["ended_at"], saved["ended_at"]);
    d.reopen("1.0");
    let deadline = t + ms(d.scheduler.policy().first_backoff);
    assert_eq!(d.not_due(&server).await, (Some(deadline), Due::Retry));
}

#[cfg(unix)]
#[tokio::test]
async fn a_success_before_the_first_read_preserves_another_versions_update_stop() {
    use std::os::unix::fs::PermissionsExt;

    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "version-specific-recovery", t).await;
    d.scheduler.stop(Stop::NeedsUpdate).await;
    let path = d.dir.join(SCHEDULE_FILE);
    let original = std::fs::metadata(&path).unwrap().permissions();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
    d.reopen("2.0");
    d.set_clock(t + 1000);
    d.asked(&server).await.unwrap();
    std::fs::set_permissions(&path, original).unwrap();

    assert_eq!(d.not_due(&server).await.1, Due::Idle);
    let saved = kept(&d);
    assert_eq!(saved["ended_at"], t + 1000);
    assert_eq!(saved["stopped"]["version"], "1.0");
    d.reopen("1.0");
    assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
}

/// Updating the app cannot reinstate a device removed by the server.
#[tokio::test]
async fn overlapping_update_and_removal_stay_stopped_across_versions() {
    let server = TestServer::new();
    for (first, last) in [
        ("update", Stop::DeviceRemoved),
        ("removed", Stop::NeedsUpdate),
    ] {
        let mut d = opened_and_synced(&server, &format!("update-overlap-{first}"), base()).await;
        let mut other = Other::start(&d);
        let Device { conn, replica, .. } = &mut d.device;
        let run = d.scheduler.begin(conn, replica).await.unwrap();
        other.tell(first);
        run.end(&Err::<(), _>(Chosen(Ended::Stopped(last)))).await;
        d.reopen("1.1");
        d.scheduler.notified();
        assert_eq!(
            d.schedule().await.stopped_by,
            Some(Stop::DeviceRemoved),
            "{first}"
        );
        assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
    }
}

#[tokio::test]
async fn a_partial_update_warning_cannot_replace_a_known_device_removal() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "partial-update-warning", base()).await;
    d.scheduler.stop(Stop::DeviceRemoved).await;
    let mut damaged = kept(&d);
    damaged["generation"] = (damaged["generation"].as_u64().unwrap() + 1).into();
    damaged["stopped"] = serde_json::json!({"stop":"needs_update", "version":"1.0"});
    damaged["started"] = "unknown".into();
    std::fs::write(d.dir.join(SCHEDULE_FILE), damaged.to_string()).unwrap();
    assert_eq!(d.schedule().await.stopped_by, Some(Stop::DeviceRemoved));
    d.scheduler.set_automatic(false).await.unwrap();
    d.reopen("1.1");
    d.scheduler.set_automatic(true).await.unwrap();
    assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
}

#[tokio::test]
async fn a_failed_manual_retry_cannot_downgrade_device_removal() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "manual-removal-update", base()).await;
    d.scheduler.stop(Stop::DeviceRemoved).await;
    for refusal in [Stop::LibraryLapsed, Stop::NeedsUpdate] {
        let Device { conn, replica, .. } = &mut d.device;
        let run = d.scheduler.begin(conn, replica).await.unwrap();
        run.end(&Err::<(), _>(Chosen(Ended::Stopped(refusal))))
            .await;
        assert_eq!(d.status(), Status::Stopped(Stop::DeviceRemoved));
    }
    d.reopen("1.1");
    assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
    d.asked(&server).await.unwrap();
    assert_eq!(d.status(), Status::Idle);
}

/// A stop another process recorded while a sync ran here outlives the sync's success.
#[tokio::test]
async fn a_stop_another_process_recorded_during_a_run_outlives_its_success() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "other-stop", t).await;
    let mut other = Other::start(&d);
    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    other.tell("stop");
    run.end(&Ok::<_, Error>(())).await;
    assert_eq!(d.status(), Status::Stopped(Stop::DeviceRemoved));
    assert_eq!(kept(&d)["stopped"]["stop"], "device_removed");
}

/// A late answer about the subscription must not make a removed device poll again.
#[tokio::test]
async fn a_late_refusal_keeps_a_stop_recorded_during_the_run() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "late-refusal", base()).await;
    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    d.scheduler.stop(Stop::DeviceRemoved).await;
    run.end(&Err::<(), _>(Chosen(Ended::Stopped(Stop::LibraryLapsed))))
        .await;
    assert_eq!(d.status(), Status::Stopped(Stop::DeviceRemoved));
    d.reopen("1.0");
    assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
}

/// The same refusal can be reported again in the same millisecond. An unrelated
/// setting change must still let a success clear a stop it began with.
#[tokio::test]
async fn a_late_success_keeps_a_stop_repeated_elsewhere_at_the_same_time() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "late-success", base()).await;
    d.scheduler.stop(Stop::DeviceRemoved).await;
    let mut other = Other::start(&d);
    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    other.tell("stop");
    run.end(&Ok::<_, Error>(())).await;
    assert_eq!(d.status(), Status::Stopped(Stop::DeviceRemoved));
    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    other.tell("off");
    run.end(&Ok::<_, Error>(())).await;
    assert_eq!(d.status(), Status::Idle);
    assert_eq!(kept(&d)["only_when_asked"], true);
}

/// A renewal makes a sync due immediately even if an older attempt times out.
#[tokio::test]
async fn a_late_cancellation_does_not_delay_a_resumed_sync() {
    let server = TestServer::new();
    for elsewhere in [false, true] {
        let mut d = opened_and_synced(&server, &format!("late-cancel-{elsewhere}"), base()).await;
        let Device { conn, replica, .. } = &mut d.device;
        let run = d.scheduler.begin(conn, replica).await.unwrap();
        if elsewhere {
            let mut other = Other::start(&d);
            other.tell("stop");
            other.tell("resume");
        } else {
            d.scheduler.stop(Stop::LibraryLapsed).await;
            d.scheduler.resume(|_| true).await;
        }
        drop(run);
        assert_eq!(d.schedule().await.why, Some(Due::Open));
        assert_eq!(kept(&d)["failures"], 0);
        assert!(d.ran(&server).await);
    }
}

/// An older run may first see the schedule several writes after its reset.
#[tokio::test]
async fn a_late_cancellation_cannot_overwrite_a_success_after_resume() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "late-after-resume", base()).await;
    let mut other = Other::start(&d);
    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    other.tell("stop");
    other.tell("resume");
    other.tell("success");
    let saved = kept(&d);
    drop(run);
    assert_eq!(kept(&d), saved);
    assert_eq!(d.status(), Status::Idle);
}

#[tokio::test]
async fn a_late_cancellation_cannot_restore_a_forgotten_schedule_after_a_setting_change() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "late-after-forget", base()).await;
    let mut other = Other::start(&d);
    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    other.tell("forget");
    other.tell("off");
    let saved = kept(&d);
    drop(run);
    assert_eq!(kept(&d), saved);
    assert!(!d.scheduler.health().borrow().automatic);
}

/// A device can leave and rejoin the same library under a new identity.
#[tokio::test]
async fn a_late_refusal_cannot_stop_a_fresh_schedule_of_the_same_library() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "late-after-rejoin", base()).await;
    let mut other = Other::start(&d);
    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    other.tell(&format!("anew {}", d.library().to_hex()));
    other.tell("success");
    let saved = kept(&d);
    run.end(&Err::<(), _>(Chosen(Ended::Stopped(Stop::DeviceRemoved))))
        .await;
    assert_eq!(kept(&d), saved);
    assert_eq!(d.status(), Status::Idle);
}

/// Forgetting writes the library's forgotten schedule past every generation, which a scheduler
/// in another process holding the old one takes in rather than write back what it held.
#[tokio::test]
async fn forgetting_is_taken_in_by_another_process_rather_than_written_back() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "other-forget", t).await;
    d.scheduler.set_automatic(false).await.unwrap();
    d.scheduler.stop(Stop::LibraryDeleted).await;
    let mut other = Other::start(&d);
    other.tell("on");
    let before = kept(&d)["generation"].as_u64().unwrap();
    d.scheduler.forget().await.unwrap();
    let forgotten = kept(&d);
    assert_eq!(forgotten["library"], d.library().to_hex());
    assert_eq!(forgotten["forgotten"], true);
    assert!(forgotten["stopped"].is_null());
    assert_eq!(forgotten["generation"].as_u64().unwrap(), before + 1);
    other.tell("off");
    assert!(kept(&d)["stopped"].is_null(), "taken in elsewhere");
    other.tell("on");
    other.tell("stop");
    assert_eq!(kept(&d)["only_when_asked"], false);
    d.scheduler.resume(|_| true).await;
    drop(other);
    assert!(d.ran(&server).await, "forgotten: due as at open");
}

/// A sync running here when another process forgets the schedule ends without changing it.
#[tokio::test]
async fn a_run_here_ends_without_effect_when_another_process_forgets() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "other-forgets", t).await;
    let mut other = Other::start(&d);
    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    other.tell("forget");
    run.end(&Err::<(), _>(Chosen(Ended::Failed))).await;
    let kept = kept(&d);
    assert_eq!(
        (kept["failures"].as_u64(), kept["started"].is_null()),
        (Some(0), true)
    );
    assert_eq!(d.status(), Status::Idle);
}

/// A newer build's file written after the scheduler was made is left as it is, and turns
/// automatic sync off.
#[tokio::test]
async fn a_newer_builds_file_written_after_the_open_is_left_as_it_is() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "newer-later", t).await;
    let mut readable = kept(&d);
    let newer = br#"{"layout":2,"only_when_asked":false}"#;
    std::fs::write(d.dir.join(SCHEDULE_FILE), newer).unwrap();
    assert_eq!(d.if_due(&server).await.unwrap(), IfDue::Off);
    let health = d.scheduler.health().borrow().clone();
    assert_eq!((health.automatic, health.file), (false, FileState::Newer));
    d.scheduler.stop(Stop::DeviceRemoved).await;
    d.asked(&server).await.unwrap();
    assert_eq!(d.file().unwrap(), newer);

    readable["generation"] = (readable["generation"].as_u64().unwrap() + 50).into();
    std::fs::write(d.dir.join(SCHEDULE_FILE), readable.to_string()).unwrap();
    assert_eq!(
        d.if_due(&server).await.unwrap(),
        IfDue::Off,
        "a newer build is about until a restart"
    );
    assert_eq!(d.scheduler.health().borrow().file, FileState::Newer);
}

/// A generation at the top reads as unreadable, at open and after it, and the next change
/// writes past what was read before it, adding nowhere near an overflow.
#[tokio::test]
async fn a_generation_at_the_top_reads_as_unreadable() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "top", t).await;
    let mut top = kept(&d);
    let generation = top["generation"].as_u64().unwrap();
    top["generation"] = u64::MAX.into();
    top["failures"] = 5.into();
    std::fs::write(d.dir.join(SCHEDULE_FILE), top.to_string()).unwrap();
    assert_eq!(d.not_due(&server).await.1, Due::Idle, "not taken in");
    assert_eq!(d.scheduler.health().borrow().file, FileState::Unreadable);
    d.scheduler.stop(Stop::DeviceRemoved).await;
    let written = kept(&d);
    assert_eq!(written["generation"].as_u64().unwrap(), generation + 1);
    assert_eq!(written["stopped"]["stop"], "device_removed");
    assert_eq!(d.scheduler.health().borrow().file, FileState::Written);

    std::fs::write(d.dir.join(SCHEDULE_FILE), top.to_string()).unwrap();
    d.reopen("1.0");
    assert_eq!(d.scheduler.health().borrow().file, FileState::Unreadable);
    d.scheduler.set_automatic(false).await.unwrap();
    assert_eq!(kept(&d)["generation"].as_u64().unwrap(), 1);
    assert_eq!(d.scheduler.health().borrow().file, FileState::Written);
}

/// A change waits for another process holding the lock beside the file, then writes.
#[tokio::test]
async fn a_change_waits_for_the_lock_another_process_holds() {
    let server = TestServer::new();
    let t = base();
    let d = opened_and_synced(&server, "locked", t).await;
    let lock = std::fs::File::create(d.dir.join(SCHEDULE_LOCK_FILE)).unwrap();
    lock.lock().unwrap();
    let stopping = d.scheduler.stop(Stop::DeviceRemoved);
    tokio::pin!(stopping);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut stopping)
            .await
            .is_err(),
        "it waits for the lock"
    );
    assert!(kept(&d)["stopped"].is_null());
    lock.unlock().unwrap();
    stopping.await;
    assert_eq!(kept(&d)["stopped"]["stop"], "device_removed");
}

/// A scheduler opened on another library's schedule, as when the device joined this one and
/// nothing wrote its schedule yet, writes its first change past that library's written later.
#[tokio::test]
async fn a_change_is_written_past_another_librarys_schedule_found_later() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "past-other", t).await;
    let mut other = kept(&d);
    other["library"] = LibraryId([9; 16]).to_hex().into();
    std::fs::write(d.dir.join(SCHEDULE_FILE), other.to_string()).unwrap();
    d.reopen("1.0");
    let generation = other["generation"].as_u64().unwrap() + 5;
    other["generation"] = generation.into();
    std::fs::write(d.dir.join(SCHEDULE_FILE), other.to_string()).unwrap();
    d.scheduler.stop(Stop::DeviceRemoved).await;
    let written = kept(&d);
    assert_eq!(written["generation"].as_u64().unwrap(), generation + 1);
    assert_eq!(written["library"], d.library().to_hex());
    assert_eq!(d.scheduler.health().borrow().file, FileState::Written);

    let joined = LibraryId([5; 16]);
    let beside = scheduler(&d.dir, &d.clock, joined, "1.0");
    let mut left = kept(&d);
    left["generation"] = (generation + 7).into();
    std::fs::write(d.dir.join(SCHEDULE_FILE), left.to_string()).unwrap();
    beside.stop(Stop::NotEntitled).await;
    assert_eq!(
        kept(&d)["library"],
        joined.to_hex(),
        "started anew in this process"
    );
    assert_eq!(beside.health().borrow().file, FileState::Written);
}

/// A forget that could not be written holds, and is written as one once it can be.
#[tokio::test]
async fn a_forget_that_could_not_be_written_holds() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "forget-read-only", t).await;
    d.scheduler.stop(Stop::DeviceRemoved).await;
    let read_only = ReadOnly::new(&d.dir);
    assert!(d.scheduler.forget().await.is_err());
    assert_eq!(d.schedule().await.stopped_by, None);
    assert!(matches!(d.if_due(&server).await.unwrap(), IfDue::Ran(_)));
    assert_eq!(d.schedule().await.stopped_by, None);
    drop(read_only);
    d.scheduler.stop(Stop::NotEntitled).await;
    let written = kept(&d);
    assert_eq!(written["forgotten"], true);
    assert_eq!(written["stopped"]["stop"], "not_entitled");
    d.scheduler.set_automatic(false).await.unwrap();
    assert!(kept(&d)["forgotten"].is_null());
}

/// A process still on a library another process left for another one is left behind: it turns
/// automatic sync off, writes nothing, not even when it forgets, and says so, until it starts
/// anew with the library joined, whose schedule it then takes in.
#[tokio::test]
async fn a_process_left_on_a_library_another_process_left_writes_nothing() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "left-behind", t).await;
    d.reopen("1.0");
    let joined = LibraryId([5; 16]);
    let mut other = Other::start(&d);
    other.tell("forget");
    other.tell(&format!("anew {}", joined.to_hex()));
    other.tell("stop");
    let theirs = d.file().unwrap();

    d.scheduler.stop(Stop::NotEntitled).await;
    let health = d.scheduler.health().borrow().clone();
    assert_eq!(
        (health.automatic, health.file),
        (false, FileState::LeftBehind)
    );
    assert_eq!(d.if_due(&server).await.unwrap(), IfDue::Off);
    assert!(d.scheduler.set_automatic(true).await.is_err());
    d.scheduler.forget().await.unwrap();
    d.asked(&server).await.unwrap();
    assert_eq!(
        d.file().unwrap(),
        theirs,
        "nothing written over the joined library's"
    );
    assert_eq!(d.scheduler.health().borrow().file, FileState::LeftBehind);

    d.scheduler.anew(joined).await;
    assert_eq!(d.file().unwrap(), theirs, "taken in as it was");
    let health = d.scheduler.health().borrow().clone();
    assert_eq!((health.automatic, health.file), (true, FileState::Written));
    assert_eq!(d.schedule().await.stopped_by, Some(Stop::DeviceRemoved));
}

/// A process on the joined library passes by the forgotten schedule of the library left, as one
/// left behind without the lock might write, and writes past it.
#[tokio::test]
async fn another_librarys_forgotten_schedule_is_passed_by() {
    let server = TestServer::new();
    let t = base();
    let d = opened_and_synced(&server, "forgotten-other", t).await;
    let joined = LibraryId([5; 16]);
    let mut other = Other::start(&d);
    other.tell(&format!("anew {}", joined.to_hex()));
    other.tell("stop");
    drop(other);
    d.scheduler.forget().await.unwrap();
    assert_eq!(kept(&d)["library"], joined.to_hex());
    assert_eq!(kept(&d)["stopped"]["stop"], "device_removed");

    d.scheduler.anew(joined).await;
    let mut forgotten = kept(&d);
    let generation = forgotten["generation"].as_u64().unwrap() + 3;
    forgotten["generation"] = generation.into();
    forgotten["library"] = d.library().to_hex().into();
    forgotten["forgotten"] = true.into();
    std::fs::write(d.dir.join(SCHEDULE_FILE), forgotten.to_string()).unwrap();
    d.scheduler.stop(Stop::NotEntitled).await;
    let written = kept(&d);
    assert_eq!(written["library"], joined.to_hex());
    assert_eq!(written["stopped"]["stop"], "not_entitled");
    assert_eq!(written["generation"].as_u64().unwrap(), generation + 1);
    assert_eq!(d.scheduler.health().borrow().file, FileState::Written);
}

/// A schedule of this library that differs from what this scheduler last wrote or read is taken
/// in, though its generation is lower: written by a process that opened after the file was
/// removed, or put back from a backup.
#[tokio::test]
async fn a_schedule_written_at_a_lower_generation_is_taken_in() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "lower", t).await;
    d.scheduler.set_automatic(false).await.unwrap();
    let backup = d.file().unwrap();
    d.scheduler.set_automatic(true).await.unwrap();
    for _ in 0..3 {
        d.scheduler.stop(Stop::NotEntitled).await;
        d.scheduler.resume(|_| true).await;
    }
    let high = kept(&d)["generation"].as_u64().unwrap();
    std::fs::remove_file(d.dir.join(SCHEDULE_FILE)).unwrap();
    let mut other = Other::start(&d);
    other.tell("off");
    assert_eq!(kept(&d)["generation"], 1);
    d.scheduler.stop(Stop::NotEntitled).await;
    let written = kept(&d);
    assert_eq!(written["only_when_asked"], true, "the setting taken in");
    assert_eq!(written["stopped"]["stop"], "not_entitled");
    assert_eq!(written["generation"].as_u64().unwrap(), high + 1);
    drop(other);

    d.scheduler.set_automatic(true).await.unwrap();
    std::fs::write(d.dir.join(SCHEDULE_FILE), &backup).unwrap();
    assert_eq!(d.if_due(&server).await.unwrap(), IfDue::Off);
    assert!(!d.scheduler.health().borrow().automatic);
}

/// A change waits a bounded time for a lock held too long, then goes on without it and says so,
/// until a change takes it again.
#[tokio::test]
async fn a_change_goes_on_without_a_lock_held_too_long() {
    let server = TestServer::new();
    let t = base();
    let d = opened_and_synced(&server, "lock-held", t).await;
    let waiting =
        scheduler(&d.dir, &d.clock, d.library(), "1.0").with_lock_wait(Duration::from_millis(200));
    let lock = std::fs::File::create(d.dir.join(SCHEDULE_LOCK_FILE)).unwrap();
    lock.lock().unwrap();
    let started = std::time::Instant::now();
    waiting.stop(Stop::DeviceRemoved).await;
    let waited = started.elapsed();
    assert!(
        waited >= Duration::from_millis(200) && waited < Duration::from_secs(2),
        "{waited:?}"
    );
    assert_eq!(kept(&d)["stopped"]["stop"], "device_removed");
    assert_eq!(waiting.health().borrow().file, FileState::Unlocked);
    lock.unlock().unwrap();
    waiting.set_automatic(false).await.unwrap();
    assert_eq!(waiting.health().borrow().file, FileState::Written);
}

/// An ask waits for a busy lock off the runtime's threads, so that a timeout around it ends it
/// on time.
#[tokio::test]
async fn an_ask_waits_for_a_busy_lock_off_the_runtime() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "lock-ask", t).await;
    let lock = std::fs::File::create(d.dir.join(SCHEDULE_LOCK_FILE)).unwrap();
    lock.lock().unwrap();
    let release = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(1500));
        drop(lock);
    });
    let started = std::time::Instant::now();
    let asked = tokio::time::timeout(Duration::from_millis(100), d.if_due(&server)).await;
    assert!(asked.is_err());
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "{:?}",
        started.elapsed()
    );
    release.join().unwrap();
    assert!(matches!(
        d.if_due(&server).await.unwrap(),
        IfDue::NotDue { .. }
    ));
}

/// Holds the lock beside the schedule, as another process does, from now until `hold` has passed.
fn hold_lock(dir: &Path, hold: Duration) -> std::thread::JoinHandle<()> {
    let lock = std::fs::File::create(dir.join(SCHEDULE_LOCK_FILE)).unwrap();
    lock.lock().unwrap();
    std::thread::spawn(move || {
        std::thread::sleep(hold);
        drop(lock);
    })
}

/// A task that ticks every 10 ms for `run`, and answers the longest gap between two ticks.
fn ticker(run: Duration) -> tokio::task::JoinHandle<Duration> {
    tokio::spawn(async move {
        let end = Instant::now() + run;
        let (mut last, mut longest) = (Instant::now(), Duration::ZERO);
        while Instant::now() < end {
            tokio::time::sleep(Duration::from_millis(10)).await;
            longest = longest.max(last.elapsed());
            last = Instant::now();
        }
        longest
    })
}

/// Waits, a few seconds at most, for `done`.
async fn eventually(done: impl Fn() -> bool) {
    let end = Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(Instant::now() < end, "it never happened");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A change waiting for the lock another process holds holds up no other task of the runtime,
/// and is written once the lock is let go.
async fn a_change_waiting_for_the_lock_holds_up_no_task(name: &str) {
    let server = TestServer::new();
    let t = base();
    let d = opened_and_synced(&server, name, t).await;
    let holder = hold_lock(&d.dir, Duration::from_millis(1200));
    let ticks = ticker(Duration::from_millis(1000));
    tokio::time::sleep(Duration::from_millis(50)).await;
    let started = Instant::now();
    d.scheduler.set_automatic(false).await.unwrap();
    assert!(started.elapsed() >= Duration::from_millis(900), "it waited");
    assert!(ticks.await.unwrap() < Duration::from_millis(600));
    holder.join().unwrap();
    assert_eq!(d.scheduler.health().borrow().file, FileState::Written);
    assert_eq!(kept(&d)["only_when_asked"], true);
}

#[tokio::test]
async fn a_change_waiting_for_the_lock_holds_up_no_task_on_one_thread() {
    a_change_waiting_for_the_lock_holds_up_no_task("waiting-one").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_waiting_for_the_lock_holds_up_no_task_on_many() {
    a_change_waiting_for_the_lock_holds_up_no_task("waiting-many").await;
}

/// A sync begun while another process holds the lock, and a change made beside it on the same
/// runtime, both go on once the lock is let go: the lock the begin waited for is not kept from
/// the change while the begin's future waits to be polled.
async fn a_begin_and_a_change_beside_it_both_take_the_lock(name: &str) {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, name, t).await;
    for _ in 0..3 {
        let holder = hold_lock(&d.dir, Duration::from_millis(300));
        let Synced {
            device, scheduler, ..
        } = &mut d;
        let scheduler = &*scheduler;
        let (run, (set, took)) = tokio::join!(
            async {
                let Device { conn, replica, .. } = device;
                scheduler.begin(conn, replica).await
            },
            async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                let started = Instant::now();
                (scheduler.set_automatic(false).await, started.elapsed())
            }
        );
        holder.join().unwrap();
        set.unwrap();
        assert!(took < Duration::from_secs(2), "{took:?}");
        assert_eq!(scheduler.health().borrow().file, FileState::Written);
        run.unwrap().end(&Ok::<_, Error>(())).await;
        scheduler.set_automatic(true).await.unwrap();
    }
}

#[tokio::test]
async fn a_begin_and_a_change_beside_it_both_take_the_lock_on_one_thread() {
    a_begin_and_a_change_beside_it_both_take_the_lock("beside-one").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_begin_and_a_change_beside_it_both_take_the_lock_on_many() {
    a_begin_and_a_change_beside_it_both_take_the_lock("beside-many").await;
}

/// A run dropped while another process holds the lock returns at once, and is recorded as a
/// failure once the lock is let go.
async fn a_run_dropped_while_the_lock_is_held_is_recorded_after(name: &str) {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, name, t).await;
    let run = {
        let Device { conn, replica, .. } = &mut d.device;
        d.scheduler.begin(conn, replica).await.unwrap()
    };
    let holder = hold_lock(&d.dir, Duration::from_millis(600));
    let started = Instant::now();
    drop(run);
    assert!(started.elapsed() < Duration::from_millis(300));
    assert_eq!(d.status(), Status::Syncing, "until it is recorded");
    holder.join().unwrap();
    eventually(|| matches!(d.status(), Status::Failing(_))).await;
    assert_eq!(d.schedule().await.backoff.map(|b| b.failures), Some(1));
    assert_eq!(kept(&d)["failures"], 1);
    assert_eq!(d.scheduler.health().borrow().file, FileState::Written);
}

#[tokio::test]
async fn a_run_dropped_while_the_lock_is_held_is_recorded_after_on_one_thread() {
    a_run_dropped_while_the_lock_is_held_is_recorded_after("dropped-run-one").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_dropped_while_the_lock_is_held_is_recorded_after_on_many() {
    a_run_dropped_while_the_lock_is_held_is_recorded_after("dropped-run-many").await;
}

/// A change whose future is dropped while it waits for the lock is made all the same once the
/// lock is let go, and lets go of the lock in turn.
async fn a_change_dropped_while_it_waits_is_made_and_lets_go(name: &str) {
    let server = TestServer::new();
    let t = base();
    let d = opened_and_synced(&server, name, t).await;
    let holder = hold_lock(&d.dir, Duration::from_millis(300));
    assert!(
        tokio::time::timeout(
            Duration::from_millis(50),
            d.scheduler.stop(Stop::DeviceRemoved)
        )
        .await
        .is_err()
    );
    holder.join().unwrap();
    eventually(|| kept(&d)["stopped"]["stop"] == "device_removed").await;
    let lock = std::fs::File::create(d.dir.join(SCHEDULE_LOCK_FILE)).unwrap();
    eventually(|| lock.try_lock().is_ok()).await;
}

#[tokio::test]
async fn a_change_dropped_while_it_waits_is_made_and_lets_go_on_one_thread() {
    a_change_dropped_while_it_waits_is_made_and_lets_go("dropped-change-one").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_dropped_while_it_waits_is_made_and_lets_go_on_many() {
    a_change_dropped_while_it_waits_is_made_and_lets_go("dropped-change-many").await;
}

/// A process that opened on no schedule file, or on one it could not read, holds its library's
/// schedule: once another process has left that library and joined another, it writes nothing
/// over the joined library's schedule, neither a stop nor a forget, and the joined library keeps
/// its stop.
#[tokio::test]
async fn a_process_opened_on_no_file_is_left_behind_by_a_join_elsewhere() {
    for unreadable in [false, true] {
        opened_on_no_file_then_joined_elsewhere(unreadable).await;
    }
}

async fn opened_on_no_file_then_joined_elsewhere(unreadable: bool) {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, &format!("no-file-left-{unreadable}"), t).await;
    let joined = LibraryId([5; 16]);
    if unreadable {
        std::fs::write(d.dir.join(SCHEDULE_FILE), b"{").unwrap();
    } else {
        std::fs::remove_file(d.dir.join(SCHEDULE_FILE)).unwrap();
    }
    d.reopen("1.0");
    let mut other = Other::start(&d);
    other.tell("look");
    d.scheduler.forget().await.unwrap();
    d.scheduler.anew(joined).await;
    d.scheduler.stop(Stop::NotEntitled).await;
    let written = kept(&d);
    assert_eq!(written["library"], joined.to_hex());
    other.tell("stop");
    other.tell("forget");
    assert_eq!(kept(&d), written, "the process left behind wrote nothing");
    drop(other);
    d.scheduler = scheduler(&d.dir.join("elsewhere"), &d.clock, joined, "1.0");
    let restarted = scheduler(&d.dir, &d.clock, joined, "1.0");
    restarted.set_automatic(false).await.unwrap();
    assert_eq!(kept(&d)["stopped"]["stop"], "not_entitled");
    assert_eq!(kept(&d)["library"], joined.to_hex());
}

/// A setting written by another window does not start a fresh wait for
/// a row that has been edited since the last sync.
#[tokio::test]
async fn a_setting_change_elsewhere_preserves_the_first_edit_deadline() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "setting-deadline", t).await;
    let mut other = Other::start(&d);
    let first = t + 1000;
    let deadline = first + ms(d.scheduler.policy().max_wait);
    d.write_at("UPDATE books SET title = 'Romola'", first).await;
    d.set_clock(first);
    assert_eq!(d.not_due(&server).await.1, Due::LocalChanges);
    d.write_at("UPDATE books SET title = 'Adam Bede'", deadline - 1)
        .await;
    other.tell("off");
    other.tell("on");
    d.set_clock(deadline);
    assert!(
        d.ran(&server).await,
        "the first edit has waited the maximum"
    );
}

/// Another process finishes a sync between reading the waiting writes
/// and taking the schedule lock. Only writes after its mark still count.
#[tokio::test]
async fn a_new_mark_during_an_ask_invalidates_the_waiting_writes() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "mark-during-ask", t).await;
    d.write_at("UPDATE books SET title = 'Romola'", t + 1000)
        .await;
    let mark = d.device.replica.mark(&mut d.device.conn).await.unwrap();
    let now = t + 60_000;
    let mut saved = kept(&d);
    saved["generation"] = (saved["generation"].as_u64().unwrap() + 1).into();
    saved["started"]["written"] = mark.written.into();
    saved["ended_at"] = now.into();
    let path = d.dir.join(SCHEDULE_FILE);
    let once = std::sync::Once::new();
    d.scheduler = d.scheduler.with_clock(move || {
        once.call_once(|| std::fs::write(&path, saved.to_string()).unwrap());
        now
    });
    let interval = ms(d.scheduler.policy().interval);
    assert_eq!(d.not_due(&server).await, (Some(now + interval), Due::Idle));
}

/// The service records a failure between reading SQLite and reading the
/// schedule. Its later end time is ordinary elapsed time, not a clock reset.
#[tokio::test]
async fn waiting_for_a_schedule_cannot_shorten_a_new_retry() {
    let server = TestServer::new();
    let t = base();
    for preview in [false, true] {
        let mut d = opened_and_synced(&server, &format!("retry-during-ask-{preview}"), t).await;
        let ended = t + 2_000;
        let deadline = ended + ms(d.scheduler.policy().first_backoff);
        let mut saved = kept(&d);
        saved["generation"] = (saved["generation"].as_u64().unwrap() + 1).into();
        saved["ended_at"] = ended.into();
        saved["failures"] = 1.into();
        let path = d.dir.join(SCHEDULE_FILE);
        let clock = d.clock.clone();
        let bytes = saved.to_string();
        let once = std::sync::Once::new();
        d.scheduler = d.scheduler.with_clock(move || {
            let at = clock.load(Ordering::SeqCst);
            once.call_once(|| {
                std::fs::write(&path, &bytes).unwrap();
                clock.store(ended + 100, Ordering::SeqCst);
            });
            at
        });
        if preview {
            let shown = d.schedule().await;
            assert_eq!(
                (shown.next_at, shown.why),
                (Some(deadline), Some(Due::Retry))
            );
        }
        assert_eq!(d.not_due(&server).await, (Some(deadline), Due::Retry));
        assert_eq!(kept(&d), saved);
        d.set_clock(deadline - 1);
        assert_eq!(d.not_due(&server).await, (Some(deadline), Due::Retry));
        d.set_clock(deadline);
        assert!(d.ran(&server).await);
    }
}

/// A future-dated edit starts settling at the SQLite read. The deadline
/// can pass while the scheduler waits for the schedule lock.
#[tokio::test]
async fn an_edit_that_settled_during_the_schedule_wait_runs_now() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "settled-during-wait", t).await;
    let deadline = t + ms(d.scheduler.policy().settle);
    d.write_at("UPDATE books SET title = 'Romola'", deadline + 1000)
        .await;
    let clock = d.clock.clone();
    d.scheduler = d
        .scheduler
        .with_clock(move || clock.swap(deadline, Ordering::SeqCst));
    assert!(d.ran(&server).await);
    assert_eq!(d.not_due(&server).await.1, Due::Idle);
}

/// The clock catches up to the edit during the settling period. The
/// deadline already shown to the window must stay put.
#[tokio::test]
async fn catching_up_to_a_future_edit_does_not_restart_the_settle_delay() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "clock-catches-up", t).await;
    let settled = t + ms(d.scheduler.policy().settle);
    let dated = t + 10_000;
    d.write_at("UPDATE books SET title = 'Romola'", dated).await;
    assert_eq!(d.not_due(&server).await, (Some(settled), Due::LocalChanges));
    d.set_clock(dated);
    assert_eq!(d.schedule().await.next_at, Some(settled));
    assert_eq!(d.not_due(&server).await, (Some(settled), Due::LocalChanges));
    d.set_clock(settled);
    assert!(d.ran(&server).await);
}

/// After the clock moves back, the largest timestamp can still belong
/// to an earlier edit. A new row needs its own settling period.
#[tokio::test]
async fn a_future_edit_does_not_hide_later_writes_to_other_rows() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "ahead-then-local", t).await;
    let settle = ms(d.scheduler.policy().settle);
    d.write_at("UPDATE books SET title = 'Romola'", t + DAY)
        .await;
    assert_eq!(
        d.not_due(&server).await,
        (Some(t + settle), Due::LocalChanges)
    );

    let edit = t + settle - 1_000;
    d.write_at("INSERT INTO books (title) VALUES ('Daniel Deronda')", edit)
        .await;
    // The app asks a few seconds after the second edit. Count from
    // the actual edit, even though the first date still sorts last.
    d.set_clock(edit + 5_000);
    let deadline = edit + settle;
    assert_eq!(d.schedule().await.next_at, Some(deadline));
    assert_eq!(
        d.not_due(&server).await,
        (Some(deadline), Due::LocalChanges)
    );
    d.set_clock(deadline - 1);
    assert_eq!(
        d.not_due(&server).await,
        (Some(deadline), Due::LocalChanges)
    );
    d.set_clock(deadline);
    let IfDue::Ran(report) = d.if_due(&server).await.unwrap() else {
        panic!("the later edit has settled");
    };
    assert!(report.sent > 0);
    assert_eq!(d.not_due(&server).await.1, Due::Idle);
}

/// Replacing the furthest-ahead timestamp exposes an older future
/// timestamp. Both rows were already seen before the new edit.
#[tokio::test]
async fn overwriting_one_future_edit_does_not_restart_the_other_rows_wait() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "overwritten-future", t).await;
    let settle = ms(d.scheduler.policy().settle);
    d.write_at("UPDATE books SET title = 'Romola'", t + DAY)
        .await;
    d.write_at(
        "INSERT INTO books (title) VALUES ('Adam Bede')",
        t + 2 * DAY,
    )
    .await;
    assert_eq!(
        d.not_due(&server).await,
        (Some(t + settle), Due::LocalChanges)
    );

    let edit = t + 5_000;
    d.write_at(
        "UPDATE books SET title = 'Silas Marner' WHERE title = 'Adam Bede'",
        edit,
    )
    .await;
    let deadline = edit + settle;
    d.set_clock(deadline - 1);
    assert_eq!(d.schedule().await.next_at, Some(deadline));
    assert_eq!(
        d.not_due(&server).await,
        (Some(deadline), Due::LocalChanges)
    );
    d.set_clock(deadline);
    assert!(d.ran(&server).await);
    assert_eq!(d.not_due(&server).await.1, Due::Idle);
}

#[tokio::test]
async fn repeated_future_dates_keep_the_first_deadline_and_retry_after_reopen() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "future-retry", t).await;
    d.scheduler = d.scheduler.with_policy(SchedulePolicy {
        max_wait: Duration::from_secs(45),
        ..SchedulePolicy::default()
    });
    let dated = t + DAY;
    d.write_at("UPDATE books SET title = 'Romola'", dated).await;
    assert_eq!(
        d.not_due(&server).await,
        (Some(t + 30_000), Due::LocalChanges)
    );
    d.set_clock(t + 20_000);
    d.write_at("UPDATE books SET title = 'Daniel Deronda'", dated)
        .await;
    // A second write with the same future date restarts settling, but
    // the first edit still bounds the wait.
    assert_eq!(
        d.not_due(&server).await,
        (Some(t + 45_000), Due::LocalChanges)
    );
    d.set_clock(t + 45_000);
    assert!(matches!(d.unreachable().await, Err(Error::Transport(_))));
    d.reopen("1.0");
    let retry = t + 45_000 + ms(d.scheduler.policy().first_backoff);
    d.set_clock(retry - 1);
    assert_eq!(d.not_due(&server).await, (Some(retry), Due::Retry));
    d.set_clock(retry);
    let IfDue::Ran(report) = d.if_due(&server).await.unwrap() else {
        panic!("the retry is due");
    };
    assert!(report.sent > 0);
    assert_eq!(d.not_due(&server).await.1, Due::Idle);
}

/// A window can show the background service's decisions without starting
/// a sync, rewriting its schedule, or consuming a notification.
#[tokio::test]
async fn a_preview_reads_settings_from_another_process_without_recording_an_attempt() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "preview-settings", base()).await;
    let mut other = Other::start(&d);
    d.scheduler.notified();
    other.tell("off");
    let off = d.file();
    let shown = d.schedule().await;
    assert!(!shown.automatic);
    assert_eq!(shown.next_at, None);
    assert_eq!(d.file(), off);

    other.tell("on");
    other.tell("stop");
    let stopped = d.file();
    let shown = d.schedule().await;
    assert_eq!(shown.stopped_by, Some(Stop::DeviceRemoved));
    assert_eq!(shown.why, Some(Due::Stopped));
    assert_eq!(d.file(), stopped);
    assert_eq!(
        d.status(),
        Status::Idle,
        "a preview leaves local state alone"
    );
    assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
    assert_eq!(d.status(), Status::Stopped(Stop::DeviceRemoved));
    other.tell("resume");
    assert_eq!(d.schedule().await.why, Some(Due::Open));
    assert!(d.ran(&server).await);
    assert_eq!(d.schedule().await.why, Some(Due::Idle));
}

/// A setting lost while the scheduler is running is as uncertain as
/// one missing at open. Repair can restore exactly the previous bytes.
#[tokio::test]
async fn an_unreadable_setting_stops_automatic_sync_until_repaired() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "lost-setting", base()).await;
    let path = d.dir.join(SCHEDULE_FILE);
    for damaged in [
        r#"{"layout":1,"only_wh"#,
        r#"{"layout":1,"only_when_asked":"unknown"}"#,
        r#"{"layout":1,"only_when_asked":true,"failures":"unknown"}"#,
    ] {
        let original = d.file().unwrap();
        d.scheduler.notified();
        std::fs::write(&path, damaged).unwrap();
        assert_eq!(d.idle_sync().await, IfDue::Off, "{damaged}");
        let health = d.scheduler.health().borrow().clone();
        assert_eq!(
            (health.automatic, health.file),
            (false, FileState::Unreadable)
        );
        assert!(!d.schedule().await.automatic);
        assert_eq!(d.file().unwrap(), damaged.as_bytes());

        std::fs::write(&path, &original).unwrap();
        assert_eq!(d.schedule().await.why, Some(Due::Notified));
        assert_eq!(d.idle_sync().await, IfDue::Ran(()));
        assert_eq!(d.scheduler.health().borrow().file, FileState::Written);
        assert_eq!(d.not_due(&server).await.1, Due::Idle);
    }
}

/// A schedule damaged before the application opened, and one sync the user asks for: the write
/// after it must not record as the user's choice that automatic sync is off, which is only how
/// the damaged file was read.
#[tokio::test]
async fn a_sync_asked_for_over_a_damaged_schedule_does_not_turn_automatic_sync_off_for_good() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "damaged-then-asked", base()).await;
    std::fs::write(d.dir.join(SCHEDULE_FILE), br#"{"layout":1,"only_wh"#).unwrap();
    d.reopen("1.0");
    assert_eq!(
        d.scheduler.health().borrow().file,
        FileState::Unreadable,
        "the damage is told at open"
    );
    d.asked(&server).await.unwrap();
    d.reopen("1.0");
    let health = d.scheduler.health().borrow().clone();
    assert!(
        health.automatic,
        "automatic sync is off and nothing says why: {health:?}, {}",
        String::from_utf8_lossy(&d.file().unwrap())
    );
}

/// Ways a schedule can be damaged so that the setting in it cannot be read.
const SETTING_LOST: [&[u8]; 5] = [
    b"",
    br#"{"layout":1,"only_wh"#,
    &[0; 64],
    br#"{"layout":1,"only_when_asked":null}"#,
    br#"{"layout":"one"}"#,
];

/// Whatever first replaces a schedule damaged before the open, however it was damaged, saves
/// automatic sync on, as with no file, and the edits made since then go out on their own.
#[tokio::test]
async fn whatever_replaces_a_damaged_schedule_leaves_automatic_sync_on() {
    let server = TestServer::new();
    let t = base();
    let interval = ms(SchedulePolicy::default().interval);
    for damaged in SETTING_LOST {
        for change in ["synced", "failed", "dropped", "stopped", "anew"] {
            let case = format!("{change} over {:?}", String::from_utf8_lossy(damaged));
            let mut d = opened_and_synced(&server, "damaged-replaced", t).await;
            std::fs::write(d.dir.join(SCHEDULE_FILE), damaged).unwrap();
            d.reopen("1.0");
            assert_eq!(d.idle_sync().await, IfDue::Off, "{case}");
            let health = d.scheduler.health().borrow().clone();
            assert_eq!(
                (health.automatic, health.file),
                (false, FileState::Unreadable),
                "{case}"
            );
            let library = d.library();
            let Device { conn, replica, .. } = &mut d.device;
            match change {
                "stopped" => d.scheduler.stop(Stop::LibraryLapsed).await,
                "anew" => d.scheduler.anew(library).await,
                _ => {
                    let run = d.scheduler.begin(conn, replica).await.unwrap();
                    match change {
                        "synced" => run.end(&Ok::<_, Error>(())).await,
                        "failed" => run.end(&Err::<(), _>(Chosen(Ended::Failed))).await,
                        _ => drop(run),
                    }
                }
            }
            assert_eq!(kept(&d)["only_when_asked"], false, "{case}");
            d.write_at("INSERT INTO books (title) VALUES ('Romola')", t + 1)
                .await;
            for reopened in [false, true] {
                if reopened {
                    d.reopen("1.0");
                }
                let health = d.scheduler.health().borrow().clone();
                assert_eq!(
                    (health.automatic, health.file),
                    (true, FileState::Written),
                    "{case}"
                );
            }
            d.set_clock(t + interval);
            let IfDue::Ran(report) = d.if_due(&server).await.unwrap() else {
                panic!("{case}: the edit was never sent");
            };
            assert!(report.sent > 0, "{case}");
        }
    }
}

/// A scheduler that read the setting before the file was damaged saves that one, on or off.
#[tokio::test]
async fn a_schedule_damaged_while_the_scheduler_runs_keeps_the_setting_known() {
    let server = TestServer::new();
    for damaged in SETTING_LOST {
        for on in [true, false] {
            let mut d = opened_and_synced(&server, "damaged-running", base()).await;
            d.scheduler.set_automatic(on).await.unwrap();
            std::fs::write(d.dir.join(SCHEDULE_FILE), damaged).unwrap();
            assert_eq!(d.idle_sync().await, IfDue::Off);
            assert_eq!(
                d.scheduler.health().borrow().file,
                FileState::Unreadable,
                "the damage is told"
            );
            d.asked(&server).await.unwrap();
            assert_eq!(kept(&d)["only_when_asked"], !on);
            assert_eq!(d.scheduler.health().borrow().automatic, on);
            d.reopen("1.0");
            assert_eq!(d.scheduler.health().borrow().automatic, on);
        }
    }
}

/// An opt-out that can still be read is the user's, whatever else in the file is damaged.
#[tokio::test]
async fn an_opt_out_read_from_a_damaged_schedule_outlives_a_sync_asked_for() {
    let server = TestServer::new();
    for (field, value) in [
        ("failures", serde_json::json!("x")),
        ("library", serde_json::json!("1234")),
        ("layout", serde_json::json!("one")),
    ] {
        let mut d = opened_and_synced(&server, "damaged-opt-out", base()).await;
        d.scheduler.set_automatic(false).await.unwrap();
        let mut damaged = kept(&d);
        damaged[field] = value;
        std::fs::write(d.dir.join(SCHEDULE_FILE), damaged.to_string()).unwrap();
        d.reopen("1.0");
        assert_eq!(d.scheduler.health().borrow().file, FileState::Unreadable);
        d.asked(&server).await.unwrap();
        assert_eq!(kept(&d)["only_when_asked"], true, "{field}");
        d.reopen("1.0");
        assert_eq!(d.idle_sync().await, IfDue::Off, "{field}");
    }
}

/// While the sync asked for over a damaged schedule runs, the user turns automatic sync off in
/// another process: the end of the sync takes that in.
#[tokio::test]
async fn an_opt_out_saved_elsewhere_during_a_sync_over_a_damaged_schedule_stands() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "damaged-off-elsewhere", base()).await;
    std::fs::write(d.dir.join(SCHEDULE_FILE), b"").unwrap();
    d.reopen("1.0");
    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    Other::start(&d).tell("off");
    run.end(&Ok::<_, Error>(())).await;
    assert_eq!(kept(&d)["only_when_asked"], true);
    assert_eq!(d.idle_sync().await, IfDue::Off);
}

/// A process killed before the rename leaves the damaged file and a cut temporary one: the next
/// open still tells of the damage, and the next sync asked for replaces it. A write that fails
/// is made again at the next ask.
#[tokio::test]
async fn a_damaged_schedule_not_replaced_is_told_again_and_replaced_later() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "damaged-killed", t).await;
    let damaged = br#"{"layout":1,"only_wh"#;
    std::fs::write(d.dir.join(SCHEDULE_FILE), damaged).unwrap();
    std::fs::write(d.dir.join(format!(".{SCHEDULE_FILE}.1.0")), b"{\"ended").unwrap();
    d.reopen("1.0");
    {
        let _read_only = ReadOnly::new(&d.dir);
        d.asked(&server).await.unwrap();
        assert_eq!(d.file().unwrap(), damaged);
        let health = d.scheduler.health().borrow().clone();
        assert_eq!(
            (health.automatic, health.file),
            (true, FileState::NotWritten)
        );
        d.reopen("1.0");
        let health = d.scheduler.health().borrow().clone();
        assert_eq!(
            (health.automatic, health.file),
            (false, FileState::Unreadable)
        );
        d.asked(&server).await.unwrap();
    }
    assert_eq!(d.not_due(&server).await.1, Due::Idle);
    assert_eq!(kept(&d)["only_when_asked"], false);
    assert_eq!(d.scheduler.health().borrow().file, FileState::Written);
}

/// Values no scheduler would write, in a schedule that reads whole or in part, put an edit off
/// by no more than the longest wait.
#[tokio::test]
async fn absurd_values_in_a_schedule_never_hold_an_edit_for_good() {
    let server = TestServer::new();
    let t = base();
    let lapsed = serde_json::json!({"stop":"library_lapsed"});
    let cases = [
        serde_json::json!({"ended_at": i64::MAX}),
        serde_json::json!({"ended_at": i64::MIN}),
        serde_json::json!({"failures": u32::MAX, "ended_at": i64::MAX, "failed_from": u64::MAX}),
        serde_json::json!({"failures": u32::MAX, "ended_at": null}),
        serde_json::json!({"failures": -1}),
        serde_json::json!({"started": {"node": "0".repeat(32), "written": i64::MAX}}),
        serde_json::json!({"started": {"node": "f".repeat(32), "written": i64::MAX,
            "examined": i64::MAX}}),
        serde_json::json!({"stopped": lapsed, "stopped_at": i64::MAX}),
        serde_json::json!({"stopped": lapsed, "stopped_at": i64::MIN}),
        serde_json::json!({"generation": (1_u64 << 62) - 1}),
        serde_json::json!({"generation": u64::MAX}),
        serde_json::json!({"cadence": "weekly", "next_at": i64::MAX}),
    ];
    for case in cases {
        for reopened in [false, true] {
            let mut d = opened_and_synced(&server, "absurd", t).await;
            let mut absurd = kept(&d);
            for (field, value) in case.as_object().unwrap() {
                absurd[field] = value.clone();
            }
            std::fs::write(d.dir.join(SCHEDULE_FILE), absurd.to_string()).unwrap();
            if reopened {
                d.reopen("1.0");
            }
            d.write_at("INSERT INTO books (title) VALUES ('Romola')", t + 1)
                .await;
            let mut sent = 0;
            for at in [t + 2, t + 2 + ms(SchedulePolicy::default().max_backoff)] {
                d.set_clock(at);
                if let IfDue::Ran(report) = d.if_due(&server).await.unwrap() {
                    sent += report.sent;
                }
            }
            assert!(sent > 0, "{case}, reopened: {reopened}");
        }
    }
}

/// A partial file can advance the highest generation seen without ever
/// recording the device removal that this process could not save.
#[tokio::test]
async fn an_unsaved_removal_survives_a_partial_schedule_before_repair() {
    let server = TestServer::new();
    for (resumed, from_run) in [(false, false), (false, true), (true, false), (true, true)] {
        let mut d = opened_and_synced(&server, "repair-pending-stop", base()).await;
        let path = d.dir.join(SCHEDULE_FILE);
        let original = d.file().unwrap();
        let backup = d.dir.join("saved-schedule");
        std::fs::rename(&path, &backup).unwrap();
        std::fs::create_dir(&path).unwrap();
        if from_run {
            let Device { conn, replica, .. } = &mut d.device;
            let run = d.scheduler.begin(conn, replica).await.unwrap();
            run.end(&Err::<(), _>(Chosen(Ended::Stopped(Stop::DeviceRemoved))))
                .await;
        } else {
            d.scheduler.stop(Stop::DeviceRemoved).await;
        }
        std::fs::remove_dir(&path).unwrap();
        std::fs::rename(backup, &path).unwrap();
        assert_eq!(d.file().unwrap(), original);

        let mut other = Other::start(&d);
        other.tell("success");
        if resumed {
            other.tell("stop");
            other.tell("resume");
        }
        let repaired = d.file().unwrap();
        let mut damaged = kept(&d);
        damaged["started"] = "unknown".into();
        let bytes = serde_json::to_vec(&damaged).unwrap();
        std::fs::write(&path, &bytes).unwrap();
        assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
        assert_eq!(d.file().unwrap(), bytes);

        std::fs::write(&path, &repaired).unwrap();
        let expected = (!resumed).then_some(Stop::DeviceRemoved);
        assert_eq!(d.schedule().await.stopped_by, expected);
        assert_eq!(d.file().unwrap(), repaired);
        if resumed {
            assert_eq!(d.idle_sync().await, IfDue::Ran(()));
        } else {
            assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
        }
        d.reopen("1.0");
        assert_eq!(d.schedule().await.stopped_by, expected);
    }
}

/// A damaged write mark does not invalidate a later stop or retry
/// saved by the service for the same library.
#[tokio::test]
async fn a_partial_schedule_keeps_a_newer_stop_or_retry_from_another_process() {
    let server = TestServer::new();
    for command in ["stop", "failed"] {
        let t = base();
        let mut d = opened_and_synced(&server, &format!("partial-{command}"), t).await;
        let mut other = Other::start(&d);
        other.tell(command);
        let mut damaged = kept(&d);
        damaged["started"] = "unknown".into();
        let bytes = serde_json::to_vec(&damaged).unwrap();
        std::fs::write(d.dir.join(SCHEDULE_FILE), &bytes).unwrap();
        d.scheduler.notified();
        let expected = if command == "stop" {
            (None, Due::Stopped)
        } else {
            (
                Some(t + ms(SchedulePolicy::default().first_backoff)),
                Due::Retry,
            )
        };
        let preview = d.schedule().await;
        assert_eq!(
            (preview.next_at, preview.why),
            (expected.0, Some(expected.1))
        );
        assert_eq!(d.not_due(&server).await, expected);
        assert_eq!(d.scheduler.health().borrow().file, FileState::Unreadable);
        assert_eq!(d.file().unwrap(), bytes);
        d.scheduler.set_automatic(false).await.unwrap();
        d.reopen("1.0");
        d.scheduler.set_automatic(true).await.unwrap();
        assert_eq!(d.not_due(&server).await, expected);
    }
}

#[tokio::test]
async fn a_partial_schedule_keeps_a_device_removal_during_a_sync() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "partial-removal", base()).await;
    let mut other = Other::start(&d);
    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    other.tell("stop");
    let mut damaged = kept(&d);
    damaged["failures"] = "unknown".into();
    std::fs::write(d.dir.join(SCHEDULE_FILE), damaged.to_string()).unwrap();
    run.end(&Ok::<_, Error>(())).await;
    assert_eq!(d.status(), Status::Stopped(Stop::DeviceRemoved));
    d.reopen("1.0");
    assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
}

#[tokio::test]
async fn a_partial_schedule_cannot_restart_polling_on_a_removed_device() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "partial-no-poll", base()).await;
    d.scheduler.stop(Stop::DeviceRemoved).await;
    d.scheduler.set_automatic(false).await.unwrap();
    let mut other = Other::start(&d);
    other.tell("on");
    other.tell("resume");
    other.tell("failed");
    let mut damaged = kept(&d);
    damaged["started"] = "unknown".into();
    std::fs::write(d.dir.join(SCHEDULE_FILE), damaged.to_string()).unwrap();
    assert_eq!(d.idle_sync().await, IfDue::Off);
    assert_eq!(d.schedule().await.stopped_by, Some(Stop::DeviceRemoved));
    d.scheduler.set_automatic(true).await.unwrap();
    assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
}

/// The joined library is identifiable even if one of the other fields
/// cannot be decoded. The previous library has no right to replace it.
#[tokio::test]
async fn a_partial_schedule_of_the_joined_library_survives_an_old_run() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "partial-join", base()).await;
    let mut other = Other::start(&d);
    let joined = LibraryId([5; 16]);
    let Device { conn, replica, .. } = &mut d.device;
    let run = d.scheduler.begin(conn, replica).await.unwrap();
    other.tell(&format!("anew {}", joined.to_hex()));
    other.tell("stop");
    let mut partial = kept(&d);
    partial["failures"] = "unknown".into();
    let bytes = serde_json::to_vec(&partial).unwrap();
    std::fs::write(d.dir.join(SCHEDULE_FILE), &bytes).unwrap();

    drop(run);
    assert_eq!(d.scheduler.health().borrow().file, FileState::LeftBehind);
    assert_eq!(d.if_due(&server).await.unwrap(), IfDue::Off);
    d.scheduler.forget().await.unwrap();
    assert_eq!(d.file().unwrap(), bytes);

    d.scheduler.anew(joined).await;
    assert_eq!(d.file().unwrap(), bytes);
    assert_eq!(d.scheduler.health().borrow().file, FileState::Unreadable);
    assert_eq!(d.schedule().await.stopped_by, Some(Stop::DeviceRemoved));
}

/// Opening before the application learns of a join can cache the exact
/// bytes it must take in when the application switches to that library.
#[tokio::test]
async fn switching_to_a_schedule_seen_before_the_join_keeps_its_stop() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "cached-join", base()).await;
    let joined = LibraryId([6; 16]);
    let mut other = Other::start(&d);
    other.tell(&format!("anew {}", joined.to_hex()));
    other.tell("stop");
    let theirs = d.file();
    d.reopen("1.0");
    d.scheduler.anew(joined).await;
    assert_eq!(d.schedule().await.stopped_by, Some(Stop::DeviceRemoved));
    assert_eq!(d.file(), theirs);
}

/// Legacy schedules may omit the library. A damaged identifier does
/// not establish which library's sync stopped, or when it last ran.
#[tokio::test]
async fn a_damaged_library_identifier_pauses_sync_until_repaired() {
    let server = TestServer::new();
    for (case, value) in [
        ("short", serde_json::json!("1234")),
        (
            "invalid",
            serde_json::json!("zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz"),
        ),
        ("number", serde_json::json!(1234)),
    ] {
        let mut d = opened_and_synced(&server, &format!("bad-id-{case}"), base()).await;
        let path = d.dir.join(SCHEDULE_FILE);
        let original = d.file().unwrap();
        let mut damaged = kept(&d);
        damaged["library"] = value;
        damaged["stopped"] = serde_json::json!({"stop":"device_removed"});
        let bytes = serde_json::to_vec(&damaged).unwrap();
        std::fs::write(&path, &bytes).unwrap();
        d.scheduler.notified();
        assert_eq!(d.idle_sync().await, IfDue::Off, "{case}");
        assert_eq!(
            d.scheduler.health().borrow().file,
            FileState::Unreadable,
            "{case}"
        );
        std::fs::write(&path, &original).unwrap();
        assert_eq!(d.idle_sync().await, IfDue::Ran(()), "{case}");

        std::fs::write(&path, &bytes).unwrap();
        d.reopen("1.0");
        let health = d.scheduler.health().borrow().clone();
        assert_eq!(
            (health.file, health.automatic),
            (FileState::Unreadable, false),
            "{case}"
        );
        assert_eq!(health.ended_at, None, "{case}");
        assert_eq!(d.schedule().await.stopped_by, None, "{case}");
        assert_eq!(d.idle_sync().await, IfDue::Off, "{case}");
        assert_eq!(d.file().unwrap(), bytes);
        std::fs::write(&path, &original).unwrap();
        assert_eq!(d.idle_sync().await, IfDue::Ran(()), "{case}");
    }
}

/// A stop, reset or success can only refer to an actual generation of
/// this schedule. A damaged reference must not bypass a standing wait.
#[tokio::test]
async fn impossible_generations_cannot_clear_a_retry_or_a_stop() {
    let server = TestServer::new();
    for stopped in [false, true] {
        let t = base();
        let mut d = opened_and_synced(&server, &format!("generation-{stopped}"), t).await;
        let mut repaired = kept(&d);
        let expected = if stopped {
            d.scheduler.stop(Stop::DeviceRemoved).await;
            (None, Due::Stopped)
        } else {
            d.scheduler.notified();
            d.ending(Ended::Failed).await.unwrap_err();
            (
                Some(t + ms(SchedulePolicy::default().first_backoff)),
                Due::Retry,
            )
        };
        let generation = kept(&d)["generation"].as_u64().unwrap() + 1;
        repaired["generation"] = generation.into();
        repaired["success_generation"] = generation.into();
        let path = d.dir.join(SCHEDULE_FILE);
        d.scheduler.notified();
        for field in [
            "stop_generation",
            "reset_generation",
            "success_generation",
            "forget_generation",
        ] {
            for stamp in [0, generation + 1] {
                let mut damaged = repaired.clone();
                damaged[field] = stamp.into();
                let bytes = serde_json::to_vec(&damaged).unwrap();
                std::fs::write(&path, &bytes).unwrap();
                let preview = d.schedule().await;
                assert_eq!(
                    (preview.next_at, preview.why),
                    (expected.0, Some(expected.1)),
                    "{field}={stamp}"
                );
                assert_eq!(d.not_due(&server).await, expected);
                assert_eq!(d.scheduler.health().borrow().file, FileState::Unreadable);
                assert_eq!(d.file().unwrap(), bytes);
            }
        }
        std::fs::write(&path, repaired.to_string()).unwrap();
        assert_eq!(d.schedule().await.why, Some(Due::Notified));
        assert_eq!(d.idle_sync().await, IfDue::Ran(()));
    }
}

/// A write mark can have the right JSON types but still be unusable.
/// Only an intact schedule may restart automatic sync after device removal.
#[tokio::test]
async fn an_invalid_write_mark_cannot_clear_a_stop_or_enable_automatic_sync() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "invalid-write-mark", base()).await;
    d.scheduler.stop(Stop::DeviceRemoved).await;
    d.scheduler.set_automatic(false).await.unwrap();
    let mut other = Other::start(&d);
    other.tell("on");
    other.tell("resume");
    other.tell("success");
    let repaired = kept(&d);
    let path = d.dir.join(SCHEDULE_FILE);
    d.scheduler.notified();
    for (node, written, examined) in [
        ("abc".to_owned(), 0, None),
        ("zz".repeat(16), 0, None),
        ("+1".repeat(16), 0, None),
        ("é".repeat(16), 0, None),
        ("ab".repeat(16), -1, None),
        ("ab".repeat(16), 1, Some(-1)),
        ("ab".repeat(16), 1, Some(2)),
    ] {
        let mut damaged = repaired.clone();
        damaged["started"] =
            serde_json::json!({ "node": node, "written": written, "examined": examined });
        let bytes = serde_json::to_vec(&damaged).unwrap();
        std::fs::write(&path, &bytes).unwrap();
        let preview = d.schedule().await;
        assert_eq!(preview.stopped_by, Some(Stop::DeviceRemoved), "{node}");
        assert!(!preview.automatic);
        assert_eq!(d.idle_sync().await, IfDue::Off);
        assert_eq!(d.scheduler.health().borrow().file, FileState::Unreadable);
        assert_eq!(d.file().unwrap(), bytes);
    }
    std::fs::write(&path, repaired.to_string()).unwrap();
    assert_eq!(d.schedule().await.why, Some(Due::Notified));
    assert_eq!(d.idle_sync().await, IfDue::Ran(()));
    assert_eq!(d.scheduler.health().borrow().file, FileState::Written);
}

/// The first schedule read succeeds. The final decision waits on the
/// file lock and finishes after its caller has already gone away.
#[tokio::test]
async fn cancelling_the_final_schedule_wait_keeps_the_notification_due() {
    let server = TestServer::new();
    let t = base();
    let mut d = opened_and_synced(&server, "cancel-before-start", t).await;
    d.scheduler.notified();
    let before = d.file();
    let lock = Arc::new(std::fs::File::create(d.dir.join(SCHEDULE_LOCK_FILE)).unwrap());
    let holder = lock.clone();
    let waiting = Arc::new(tokio::sync::Notify::new());
    let signal = waiting.clone();
    let once = std::sync::Once::new();
    d.scheduler = d.scheduler.with_clock(move || {
        once.call_once(|| {
            holder.lock().unwrap();
            signal.notify_one();
        });
        t
    });
    let mut health = d.scheduler.health();
    tokio::select! {
        result = d.idle_sync() => panic!("ran before the lock was released: {result:?}"),
        () = waiting.notified() => {}
    }
    lock.unlock().unwrap();
    // The background decision can publish Syncing and then Idle before
    // this task wakes. Wait for a change before checking the final state.
    tokio::time::timeout(Duration::from_secs(10), health.changed())
        .await
        .unwrap()
        .unwrap();
    eventually(|| d.status() == Status::Idle).await;
    assert_eq!(d.file(), before);
    assert_eq!(d.schedule().await.why, Some(Due::Notified));
    assert_eq!(d.idle_sync().await, IfDue::Ran(()));
    assert_eq!(d.schedule().await.why, Some(Due::Idle));
}

#[test]
fn opening_a_scheduler_preserves_old_files_with_similar_names() {
    let dir = state_dir("scheduler-backups");
    let backups = [
        ".schedule.json.backup",
        ".schedule.json.1.2.old",
        ".schedule.json.01.2",
    ];
    for name in backups {
        let file = std::fs::File::create(dir.join(name)).unwrap();
        file.set_modified(std::time::SystemTime::now() - Duration::from_secs(7200))
            .unwrap();
    }
    let _scheduler = Scheduler::new(&dir, LibraryId([7; 16]), "1.0");
    for name in backups {
        assert!(dir.join(name).exists(), "{name}");
    }
}

/// The directory can allow a rename but deny the open for its final sync.
/// Seeing our own renamed file again must not count as a successful retry.
#[cfg(unix)]
#[tokio::test]
async fn a_visible_schedule_still_needs_its_directory_sync() {
    use std::os::unix::fs::PermissionsExt;

    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "directory-sync", base()).await;
    d.scheduler.notified();
    let original = std::fs::metadata(&d.dir).unwrap().permissions();
    std::fs::set_permissions(&d.dir, std::fs::Permissions::from_mode(0o300)).unwrap();
    let saved = d.scheduler.set_automatic(false).await;
    let visible = kept(&d);
    let first = d.scheduler.health().borrow().file;
    let off = d.idle_sync().await;
    let second = d.scheduler.health().borrow().file;
    let retried = kept(&d);
    std::fs::set_permissions(&d.dir, original).unwrap();

    assert_eq!(visible["only_when_asked"], true);
    assert_eq!(
        saved.unwrap_err().kind(),
        std::io::ErrorKind::PermissionDenied
    );
    assert_eq!(first, FileState::NotWritten);
    assert_eq!(off, IfDue::Off);
    assert_eq!(second, FileState::NotWritten);
    assert!(retried["generation"].as_u64().unwrap() > visible["generation"].as_u64().unwrap());
    assert_eq!(d.idle_sync().await, IfDue::Off);
    assert_eq!(d.scheduler.health().borrow().file, FileState::Written);
    assert!(kept(&d)["generation"].as_u64().unwrap() > retried["generation"].as_u64().unwrap());
    d.scheduler.set_automatic(true).await.unwrap();
    assert_eq!(d.schedule().await.why, Some(Due::Notified));
    assert_eq!(d.idle_sync().await, IfDue::Ran(()));
}

/// An app may retry a failed preference save before the next sync check.
#[tokio::test]
async fn repeating_an_unsaved_setting_retries_the_write() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "retry-preference", base()).await;
    let read_only = ReadOnly::new(&d.dir);
    assert!(d.scheduler.set_automatic(false).await.is_err());
    assert!(d.scheduler.set_automatic(false).await.is_err());
    drop(read_only);
    d.scheduler.set_automatic(false).await.unwrap();
    assert_eq!(d.scheduler.health().borrow().file, FileState::Written);
    assert_eq!(kept(&d)["only_when_asked"], true);
    let written = d.file();
    d.scheduler.set_automatic(false).await.unwrap();
    assert_eq!(d.file(), written);
    d.reopen("1.0");
    assert_eq!(d.idle_sync().await, IfDue::Off);
}

/// Disabling sync again is an explicit save even if an earlier choice
/// still holds in memory. A restart has only the file to go by.
#[tokio::test]
async fn repeating_off_repairs_a_partial_or_missing_schedule() {
    let server = TestServer::new();
    for missing in [false, true] {
        let mut d = opened_and_synced(&server, &format!("save-off-{missing}"), base()).await;
        d.scheduler.stop(Stop::DeviceRemoved).await;
        d.scheduler.set_automatic(false).await.unwrap();
        let path = d.dir.join(SCHEDULE_FILE);
        if missing {
            std::fs::remove_file(&path).unwrap();
        } else {
            let mut damaged = kept(&d);
            damaged["only_when_asked"] = false.into();
            damaged["started"] = "invalid".into();
            std::fs::write(&path, damaged.to_string()).unwrap();
        }
        assert_eq!(d.idle_sync().await, IfDue::Off);
        d.scheduler.set_automatic(false).await.unwrap();
        d.reopen("1.0");
        assert_eq!(d.idle_sync().await, IfDue::Off, "missing={missing}");
        assert_eq!(d.scheduler.health().borrow().file, FileState::Written);
        assert_eq!(d.schedule().await.stopped_by, Some(Stop::DeviceRemoved));
        let saved = d.file().unwrap();
        d.scheduler.set_automatic(false).await.unwrap();
        assert_eq!(d.file().unwrap(), saved);
    }
}

/// A directory can allow atomic replacement even when its schedule
/// cannot be read. A temporary read failure must not authorize a write.
#[cfg(unix)]
#[tokio::test]
async fn a_schedule_hidden_by_permissions_is_never_replaced() {
    use std::os::unix::fs::PermissionsExt;

    let server = TestServer::new();
    for reopen in [false, true] {
        let mut d = opened_and_synced(&server, &format!("hidden-{reopen}"), base()).await;
        let path = d.dir.join(SCHEDULE_FILE);
        let newer = br#"{"layout":2,"only_when_asked":false}"#;
        std::fs::write(&path, newer).unwrap();
        let original = std::fs::metadata(&path).unwrap().permissions();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
        if reopen {
            d.reopen("1.0");
        }
        d.scheduler.notified();
        assert_eq!(d.idle_sync().await, IfDue::Off);
        assert_eq!(d.scheduler.health().borrow().file, FileState::Unreadable);
        let saved = d.scheduler.set_automatic(true).await;
        let pending = d.idle_sync().await;
        d.scheduler.stop(Stop::DeviceRemoved).await;
        let forgotten = d.scheduler.forget().await;
        std::fs::set_permissions(&path, original).unwrap();
        assert_eq!(d.file().unwrap(), newer);
        assert_eq!(
            saved.unwrap_err().kind(),
            std::io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            forgotten.unwrap_err().kind(),
            std::io::ErrorKind::PermissionDenied
        );
        assert_eq!(pending, IfDue::Off);
        assert_eq!(d.idle_sync().await, IfDue::Off);
        assert_eq!(d.scheduler.health().borrow().file, FileState::Newer);
        assert_eq!(d.file().unwrap(), newer);
    }
}

/// A failed read must not discard the last known bytes or consume the
/// notification. On recovery, retry a pending save against the same file.
#[cfg(unix)]
#[tokio::test]
async fn a_readable_schedule_again_retries_pending_settings() {
    use std::os::unix::fs::PermissionsExt;

    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "read-again", base()).await;
    let path = d.dir.join(SCHEDULE_FILE);
    let original = std::fs::metadata(&path).unwrap().permissions();
    let before = d.file().unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
    d.scheduler.notified();
    assert!(!d.schedule().await.automatic);
    let saved = d.scheduler.set_automatic(false).await;
    assert_eq!(d.idle_sync().await, IfDue::Off);
    std::fs::set_permissions(&path, original).unwrap();
    assert_eq!(
        saved.unwrap_err().kind(),
        std::io::ErrorKind::PermissionDenied
    );
    assert_eq!(d.file().unwrap(), before);
    assert_eq!(d.idle_sync().await, IfDue::Off);
    assert_eq!(d.scheduler.health().borrow().file, FileState::Written);
    assert_eq!(kept(&d)["only_when_asked"], true);
    d.scheduler.set_automatic(true).await.unwrap();
    assert_eq!(d.schedule().await.why, Some(Due::Notified));
    assert_eq!(d.idle_sync().await, IfDue::Ran(()));
}

/// A restored file can describe a forget from before the unsaved opt-out.
/// A new forget after restoring the backup still takes effect.
#[tokio::test]
async fn a_restored_forget_does_not_cancel_a_later_pending_opt_out() {
    let server = TestServer::new();
    for (synced, restore_first) in [(true, false), (false, false), (true, true)] {
        let mut d = opened_and_synced(&server, "restored-forget", base()).await;
        d.scheduler.forget().await.unwrap();
        if synced {
            assert_eq!(d.idle_sync().await, IfDue::Ran(()));
        }
        let backup = d.file().unwrap();
        d.scheduler.forget().await.unwrap();
        assert_eq!(d.idle_sync().await, IfDue::Ran(()));
        let high = kept(&d)["generation"].as_u64().unwrap();
        let path = d.dir.join(SCHEDULE_FILE);
        if restore_first {
            std::fs::write(&path, &backup).unwrap();
        }
        {
            let _read_only = ReadOnly::new(&d.dir);
            assert!(d.scheduler.set_automatic(false).await.is_err());
        }
        if restore_first {
            let mut other = Other::start(&d);
            other.tell("forget");
            other.tell("success");
            assert!(kept(&d)["forget_generation"].as_u64().unwrap() < high);
        } else {
            std::fs::write(&path, &backup).unwrap();
        }
        let saved = d.file().unwrap();
        assert_eq!(d.schedule().await.automatic, restore_first);
        assert_eq!(d.file().unwrap(), saved);
        if restore_first {
            assert!(matches!(d.idle_sync().await, IfDue::NotDue { .. }));
            assert_eq!(d.file().unwrap(), saved);
        } else {
            assert_eq!(d.idle_sync().await, IfDue::Off);
            assert!(kept(&d)["generation"].as_u64().unwrap() > high);
        }
        d.reopen("1.0");
        assert_eq!(d.schedule().await.automatic, restore_first);
    }
}

/// Resuming after a refusal clears the stop. Only forgetting the schedule
/// clears the user's pending preference, even across subsequent writes.
#[tokio::test]
async fn a_pending_opt_out_distinguishes_resume_from_forget() {
    let server = TestServer::new();
    for (forget, stopped_again) in [(false, false), (false, true), (true, false), (true, true)] {
        let mut d = opened_and_synced(&server, "resume-off", base()).await;
        if stopped_again {
            d.scheduler.forget().await.unwrap();
        }
        d.scheduler.stop(Stop::LibraryLapsed).await;
        {
            let _read_only = ReadOnly::new(&d.dir);
            assert!(d.scheduler.set_automatic(false).await.is_err());
        }
        let mut other = Other::start(&d);
        if forget {
            other.tell("forget");
            other.tell("stop");
        }
        other.tell("resume");
        other.tell("success");
        if stopped_again {
            other.tell("removed");
        }
        let saved = kept(&d);
        let preview = d.schedule().await;
        assert_eq!(preview.automatic, forget);
        assert_eq!(
            preview.stopped_by,
            stopped_again.then_some(Stop::DeviceRemoved)
        );
        assert_eq!(kept(&d), saved);
        if forget {
            assert!(matches!(d.idle_sync().await, IfDue::NotDue { .. }));
            assert_eq!(kept(&d), saved);
        } else {
            assert_eq!(d.idle_sync().await, IfDue::Off);
            let after = kept(&d);
            assert_eq!(after["only_when_asked"], true);
            assert_eq!(after["success_generation"], saved["success_generation"]);
            assert_eq!(after["stopped"], saved["stopped"]);
        }
        d.reopen("1.0");
        assert_eq!(d.schedule().await.automatic, forget);
    }
}

/// A scheduler opened on the library to be joined, while the file still held the one left, starts
/// with the setting as it stands at the join, on or off, not as it found it when it opened.
#[tokio::test]
async fn a_setting_changed_elsewhere_before_a_join_outlives_it() {
    let server = TestServer::new();
    for off in [false, true] {
        let mut d = opened_and_synced(&server, &format!("join-setting-{off}"), base()).await;
        d.scheduler.set_automatic(off).await.unwrap();
        let mut other = Other::start(&d);
        other.tell("look");
        let joined = LibraryId([5; 16]);
        d.scheduler = scheduler(&d.dir.join("elsewhere"), &d.clock, joined, "1.0");
        d.scheduler = scheduler(&d.dir, &d.clock, joined, "1.0");
        assert_eq!(d.scheduler.health().borrow().automatic, off);
        other.tell(if off { "off" } else { "on" });
        d.scheduler.anew(joined).await;
        assert_eq!(kept(&d)["library"], joined.to_hex());
        assert_eq!(
            kept(&d)["only_when_asked"],
            off,
            "turned off elsewhere: {off}"
        );
        assert_eq!(d.scheduler.health().borrow().automatic, !off);
    }
}

/// So does one left behind on a library, that then joins a third.
#[tokio::test]
async fn a_process_left_behind_joins_a_third_library_with_the_setting_as_it_stands() {
    let server = TestServer::new();
    for off in [false, true] {
        let d = opened_and_synced(&server, &format!("third-setting-{off}"), base()).await;
        d.scheduler.set_automatic(off).await.unwrap();
        let mut other = Other::start(&d);
        other.tell(&format!("anew {}", LibraryId([5; 16]).to_hex()));
        other.tell(if off { "off" } else { "on" });
        let third = LibraryId([6; 16]);
        d.scheduler.anew(third).await;
        assert_eq!(kept(&d)["library"], third.to_hex());
        assert_eq!(
            kept(&d)["only_when_asked"],
            off,
            "turned off elsewhere: {off}"
        );
        assert_eq!(d.scheduler.health().borrow().automatic, !off);
    }
}

/// A setting made here that could not be written is the one the library joined starts with, though
/// another process wrote the schedule of the library left meanwhile.
#[tokio::test]
async fn an_unsaved_setting_is_the_one_a_join_starts_with() {
    let server = TestServer::new();
    for off in [false, true] {
        let mut d = opened_and_synced(&server, &format!("join-unsaved-{off}"), base()).await;
        d.scheduler.set_automatic(off).await.unwrap();
        let mut other = Other::start(&d);
        let joined = LibraryId([5; 16]);
        d.scheduler = scheduler(&d.dir.join("elsewhere"), &d.clock, joined, "1.0");
        d.scheduler = scheduler(&d.dir, &d.clock, joined, "1.0");
        {
            let _read_only = ReadOnly::new(&d.dir);
            assert!(d.scheduler.set_automatic(!off).await.is_err());
        }
        other.tell("success");
        d.scheduler.anew(joined).await;
        assert_eq!(kept(&d)["library"], joined.to_hex());
        assert_eq!(kept(&d)["only_when_asked"], off);
    }
}

/// Automatic sync turned on again stays on where that could not be written and another process,
/// which never learned of it, then wrote the setting it held: devices would stop syncing with
/// nothing said. Once written, one turned off elsewhere stands.
#[tokio::test]
async fn an_unsaved_opt_in_survives_another_process_recording_a_sync() {
    let server = TestServer::new();
    for command in ["success", "failed", "stop"] {
        let mut d = opened_and_synced(&server, &format!("unsaved-on-{command}"), base()).await;
        d.scheduler.set_automatic(false).await.unwrap();
        let mut other = Other::start(&d);
        {
            let _read_only = ReadOnly::new(&d.dir);
            assert!(d.scheduler.set_automatic(true).await.is_err());
        }
        other.tell(command);
        assert_eq!(kept(&d)["only_when_asked"], true);
        let theirs = kept(&d);
        {
            let _read_only = ReadOnly::new(&d.dir);
            d.scheduler.resume(|_| false).await;
            assert!(d.scheduler.health().borrow().automatic, "{command}");
        }
        other.tell(command);
        let _ = d.idle_sync().await;
        assert!(d.scheduler.health().borrow().automatic, "{command}");
        assert_eq!(kept(&d)["only_when_asked"], false, "{command}");
        assert_eq!(kept(&d)["stopped"], theirs["stopped"], "{command}");
        other.tell("off");
        assert_eq!(d.idle_sync().await, IfDue::Off);
        d.reopen("1.0");
        assert_eq!(d.idle_sync().await, IfDue::Off);
    }
}

/// A process stopped while it holds the lock, as by a debugger or a sleeping machine, writes what it
/// had read once it goes on. A setting written meanwhile without the lock outlives that, and is
/// written again; a change made by one that had read it stands, whatever it is.
#[tokio::test]
async fn a_setting_written_without_the_lock_outlives_a_write_that_never_saw_it() {
    let server = TestServer::new();
    for (off, first) in [(false, false), (false, true), (true, false), (true, true)] {
        let mut d = opened_and_synced(&server, &format!("unlocked-{off}-{first}"), base()).await;
        d.scheduler.set_automatic(off).await.unwrap();
        d.scheduler = d.scheduler.with_lock_wait(Duration::from_millis(50));
        let mut stale = kept(&d);
        stale["generation"] = (stale["generation"].as_u64().unwrap() + 1).into();
        stale["failures"] = 1.into();
        let lock = std::fs::File::create(d.dir.join(SCHEDULE_LOCK_FILE)).unwrap();
        lock.lock().unwrap();
        d.scheduler.set_automatic(!off).await.unwrap();
        assert_eq!(d.scheduler.health().borrow().file, FileState::Unlocked);
        assert_eq!(kept(&d)["only_when_asked"], off);
        if first {
            // Looked at before that write lands, still without the lock.
            d.scheduler.resume(|_| false).await;
        }
        std::fs::write(d.dir.join(SCHEDULE_FILE), stale.to_string()).unwrap();
        lock.unlock().unwrap();
        let _ = d.idle_sync().await;
        assert_eq!(d.scheduler.health().borrow().automatic, !off);
        assert_eq!(kept(&d)["only_when_asked"], off, "{off} {first}");
        assert!(kept(&d)["generation"].as_u64() > stale["generation"].as_u64());

        let mut other = Other::start(&d);
        other.tell(if off { "off" } else { "on" });
        d.scheduler.stop(Stop::NotEntitled).await;
        assert_eq!(kept(&d)["only_when_asked"], off);
        d.scheduler.set_automatic(!off).await.unwrap();
        other.tell("success");
        d.reopen("1.0");
        assert_eq!(d.scheduler.health().borrow().automatic, !off);
    }
}

/// Automatic sync turned off in another process stays off, though it was turned on here before that
/// and the write of it failed: the later choice is the user's.
#[tokio::test]
#[ignore = "known loss: an opt-out made elsewhere after a failed opt-in here is taken for the one that was there before; see production-readiness ledger"]
async fn an_opt_out_made_elsewhere_after_an_unsaved_opt_in_stands() {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "off-after-unsaved-on", base()).await;
    d.scheduler.set_automatic(false).await.unwrap();
    let mut other = Other::start(&d);
    {
        let _read_only = ReadOnly::new(&d.dir);
        assert!(d.scheduler.set_automatic(true).await.is_err());
    }
    other.tell("on");
    other.tell("off");
    assert_eq!(kept(&d)["only_when_asked"], true);
    d.scheduler.notified();
    let ran = d.idle_sync().await;
    assert_eq!(
        (ran, &kept(&d)["only_when_asked"]),
        (IfDue::Off, &true.into()),
        "the device syncs on its own though the user turned that off last"
    );
}

/// A process that wrote a setting without the lock, and was told that it is written, may end before
/// it looks again. The one that held the lock meanwhile then writes what it had read before: the
/// setting chosen holds after a restart all the same.
async fn a_setting_written_without_the_lock_outlives_its_process(on: bool) {
    let server = TestServer::new();
    let mut d = opened_and_synced(&server, &format!("unlocked-exit-{on}"), base()).await;
    d.scheduler.set_automatic(!on).await.unwrap();
    d.scheduler = d.scheduler.with_lock_wait(Duration::from_millis(50));
    let mut stale = kept(&d);
    stale["generation"] = (stale["generation"].as_u64().unwrap() + 1).into();
    let lock = std::fs::File::create(d.dir.join(SCHEDULE_LOCK_FILE)).unwrap();
    lock.lock().unwrap();
    d.scheduler.set_automatic(on).await.unwrap();
    assert_eq!(d.scheduler.health().borrow().file, FileState::Unlocked);
    assert_eq!(kept(&d)["only_when_asked"], !on);
    // The scheduler ends without another look, and the next has only the file to go by.
    std::fs::write(d.dir.join(SCHEDULE_FILE), stale.to_string()).unwrap();
    lock.unlock().unwrap();
    d.reopen("1.0");
    let _ = d.idle_sync().await;
    let health = d.scheduler.health().borrow().clone();
    assert_eq!(
        (health.automatic, health.file),
        (on, FileState::Written),
        "the setting chosen last is gone, and nothing says so"
    );
}

#[tokio::test]
#[ignore = "known loss: an opt-out written without the lock is overwritten once its process has ended; see production-readiness ledger"]
async fn an_opt_out_written_without_the_lock_outlives_its_process() {
    a_setting_written_without_the_lock_outlives_its_process(false).await;
}

#[tokio::test]
#[ignore = "known loss: an opt-in written without the lock is overwritten once its process has ended; see production-readiness ledger"]
async fn an_opt_in_written_without_the_lock_outlives_its_process() {
    a_setting_written_without_the_lock_outlives_its_process(true).await;
}

/// A scheduler that found the file damaged, and waits for a repair, takes in the setting another
/// process repaired it with, on or off, before it writes anything of its own.
#[tokio::test]
async fn a_setting_a_damaged_schedule_was_repaired_with_elsewhere_stands() {
    let server = TestServer::new();
    for off in [false, true] {
        let mut d = opened_and_synced(&server, &format!("repaired-{off}"), base()).await;
        d.scheduler.set_automatic(off).await.unwrap();
        let mut other = Other::start(&d);
        other.tell("look");
        std::fs::write(d.dir.join(SCHEDULE_FILE), "{").unwrap();
        assert_eq!(d.idle_sync().await, IfDue::Off);
        assert_eq!(d.scheduler.health().borrow().file, FileState::Unreadable);
        other.tell(if off { "off" } else { "on" });
        d.scheduler.stop(Stop::NotEntitled).await;
        assert_eq!(kept(&d)["only_when_asked"], off);
        assert_eq!(d.scheduler.health().borrow().automatic, !off);
    }
}

/// An opt-out can fail after reading the schedule, before the rename.
/// A concurrent success must not let a notification start an automatic run.
#[tokio::test]
async fn an_opt_out_in_a_read_only_directory_survives_a_concurrent_success() {
    let server = TestServer::new();
    let t = base();
    for cancel in [false, true] {
        let mut d = opened_and_synced(&server, "read-only-off", t).await;
        {
            let _read_only = ReadOnly::new(&d.dir);
            assert!(d.scheduler.set_automatic(false).await.is_err());
            if cancel {
                assert!(d.scheduler.set_automatic(true).await.is_err());
            }
        }
        d.set_clock(t + 1000);
        Other::start(&d).tell("success");
        let saved = kept(&d);
        d.scheduler.notified();
        assert_eq!(d.schedule().await.automatic, cancel);
        assert_eq!(kept(&d), saved);
        if cancel {
            assert_eq!(d.idle_sync().await, IfDue::Ran(()));
        } else {
            assert_eq!(d.idle_sync().await, IfDue::Off);
            let after = kept(&d);
            assert_eq!(after["ended_at"], t + 1000);
            assert_eq!(after["success_generation"], saved["success_generation"]);
            assert_eq!(after["only_when_asked"], true);
            d.reopen("1.0");
            assert_eq!(d.idle_sync().await, IfDue::Off);
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn a_pending_opt_out_survives_another_process_recording_a_retry() {
    use std::os::unix::fs::PermissionsExt;

    let server = TestServer::new();
    let mut d = opened_and_synced(&server, "pending-off", base()).await;
    let path = d.dir.join(SCHEDULE_FILE);
    let original = std::fs::metadata(&path).unwrap().permissions();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
    let saved = d.scheduler.set_automatic(false).await;
    std::fs::set_permissions(&path, original).unwrap();
    assert_eq!(
        saved.unwrap_err().kind(),
        std::io::ErrorKind::PermissionDenied
    );

    let mut other = Other::start(&d);
    other.tell("failed");
    let before = kept(&d);
    assert!(!d.schedule().await.automatic);
    assert_eq!(kept(&d), before);
    assert_eq!(d.idle_sync().await, IfDue::Off);
    let after = kept(&d);
    assert_eq!(after["only_when_asked"], true);
    assert_eq!(after["failures"], 1);
    assert_eq!(after["ended_at"], before["ended_at"]);
    d.reopen("1.0");
    assert_eq!(d.idle_sync().await, IfDue::Off);
    other.tell("on");
    assert_eq!(d.schedule().await.why, Some(Due::Retry));
}

/// On a cold open there are no cached bytes to compare with the first
/// successful read. An opt-out on either side wins without disturbing
/// the saved stop or retry deadline.
#[cfg(unix)]
#[tokio::test]
async fn an_opt_out_on_either_side_of_the_first_read_survives_recovery() {
    use std::os::unix::fs::PermissionsExt;

    let server = TestServer::new();
    let t = base();
    for (stopped, enable) in [(false, false), (true, false), (false, true), (true, true)] {
        let mut d = opened_and_synced(&server, &format!("first-read-{stopped}-{enable}"), t).await;
        let stop = stopped.then_some(Stop::DeviceRemoved);
        if let Some(stop) = stop {
            d.scheduler.stop(stop).await;
        } else {
            d.scheduler.notified();
            d.ending(Ended::Failed).await.unwrap_err();
        }
        if enable {
            d.scheduler.set_automatic(false).await.unwrap();
        }
        let path = d.dir.join(SCHEDULE_FILE);
        let original = std::fs::metadata(&path).unwrap().permissions();
        let before = d.file().unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
        d.reopen("1.0");
        let saved = d.scheduler.set_automatic(enable).await;
        std::fs::set_permissions(&path, original).unwrap();
        assert_eq!(
            saved.unwrap_err().kind(),
            std::io::ErrorKind::PermissionDenied
        );
        let preview = d.schedule().await;
        assert!(!preview.automatic);
        assert_eq!(preview.stopped_by, stop);
        assert_eq!(d.file().unwrap(), before);
        assert_eq!(d.idle_sync().await, IfDue::Off);
        assert_eq!(kept(&d)["only_when_asked"], true);
        d.reopen("1.0");
        assert_eq!(d.idle_sync().await, IfDue::Off);
        assert_eq!(d.schedule().await.stopped_by, stop);
        if enable {
            assert_eq!(d.file().unwrap(), before);
        }
        d.scheduler.set_automatic(true).await.unwrap();
        let expected = if stopped {
            (None, Due::Stopped)
        } else {
            (
                Some(t + ms(SchedulePolicy::default().first_backoff)),
                Due::Retry,
            )
        };
        assert_eq!(d.not_due(&server).await, expected);
    }
}

/// Before the first sync, both an ordinary settings change and an explicit
/// resume leave the end time empty. Only the resume clears a pending stop.
#[cfg(unix)]
#[tokio::test]
async fn enabling_sync_before_the_first_run_does_not_resolve_an_unsaved_removal() {
    use std::os::unix::fs::PermissionsExt;

    let server = TestServer::new();
    for (existing, resumed) in [(true, false), (true, true), (false, false), (false, true)] {
        let mut d = device(&server, "before-first-run", base()).await;
        if existing {
            d.scheduler.set_automatic(false).await.unwrap();
            let path = d.dir.join(SCHEDULE_FILE);
            let original = std::fs::metadata(&path).unwrap().permissions();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
            d.scheduler.stop(Stop::DeviceRemoved).await;
            std::fs::set_permissions(&path, original).unwrap();
        } else {
            let _read_only = ReadOnly::new(&d.dir);
            d.scheduler.stop(Stop::DeviceRemoved).await;
            assert!(d.file().is_none());
        }

        let mut other = Other::start(&d);
        if !existing {
            other.tell("off");
        }
        if resumed {
            other.tell("stop");
            other.tell("resume");
        }
        other.tell("on");
        let before = d.file().unwrap();
        let preview = d.schedule().await;
        assert!(preview.automatic);
        assert_eq!(
            preview.stopped_by,
            (!resumed).then_some(Stop::DeviceRemoved)
        );
        assert_eq!(d.file().unwrap(), before);
        if resumed {
            assert_eq!(d.idle_sync().await, IfDue::Ran(()));
        } else {
            assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
            d.reopen("1.0");
            assert_eq!(d.schedule().await.stopped_by, Some(Stop::DeviceRemoved));
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn an_unsaved_refusal_survives_a_concurrent_result_after_a_read_error() {
    use std::os::unix::fs::PermissionsExt;

    let server = TestServer::new();
    for (pending, other_result, expected) in [
        (Stop::DeviceRemoved, "success", Stop::DeviceRemoved),
        (Stop::DeviceRemoved, "lapsed", Stop::DeviceRemoved),
        (Stop::NeedsUpdate, "failed", Stop::NeedsUpdate),
        (Stop::NeedsUpdate, "removed", Stop::DeviceRemoved),
    ] {
        let mut d = opened_and_synced(&server, "unsaved-refusal", base()).await;
        let path = d.dir.join(SCHEDULE_FILE);
        let original = std::fs::metadata(&path).unwrap().permissions();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
        d.scheduler.stop(pending).await;
        std::fs::set_permissions(&path, original).unwrap();
        Other::start(&d).tell(other_result);
        let before = kept(&d);
        assert_eq!(d.schedule().await.stopped_by, Some(expected));
        assert_eq!(kept(&d), before);
        assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
        let after = kept(&d);
        if pending == expected {
            assert_eq!(after["stop_generation"], after["generation"]);
            assert!(after["generation"].as_u64().unwrap() > before["generation"].as_u64().unwrap());
            assert_eq!(after["ended_at"], before["ended_at"]);
        } else {
            assert_eq!(after, before);
        }
        d.reopen("2.0");
        if expected == Stop::NeedsUpdate {
            assert_eq!(d.schedule().await.why, Some(Due::Retry));
        } else {
            assert_eq!(d.schedule().await.stopped_by, Some(expected));
        }
    }
}

/// A refusal can reach the app before it can read the schedule at all.
/// The first successful read must reconcile both sources of stops.
#[cfg(unix)]
#[tokio::test]
async fn device_removal_on_either_side_of_the_first_read_survives_recovery() {
    use std::os::unix::fs::PermissionsExt;

    let server = TestServer::new();
    for (saved, pending) in [
        (None, Stop::DeviceRemoved),
        (Some(Stop::LibraryLapsed), Stop::DeviceRemoved),
        (Some(Stop::NeedsUpdate), Stop::DeviceRemoved),
        (Some(Stop::DeviceRemoved), Stop::LibraryLapsed),
        (Some(Stop::DeviceRemoved), Stop::NeedsUpdate),
    ] {
        let mut d = opened_and_synced(&server, "first-read-stop", base()).await;
        if let Some(stop) = saved {
            d.scheduler.stop(stop).await;
        }
        let path = d.dir.join(SCHEDULE_FILE);
        let original = std::fs::metadata(&path).unwrap().permissions();
        let before = d.file().unwrap();
        let prior = kept(&d);
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
        d.reopen("1.0");
        d.scheduler.stop(pending).await;
        std::fs::set_permissions(&path, original).unwrap();

        let preview = d.schedule().await;
        assert_eq!(
            preview.stopped_by,
            Some(Stop::DeviceRemoved),
            "{saved:?} {pending:?}"
        );
        assert_eq!(preview.next_at, None);
        assert_eq!(d.file().unwrap(), before);
        assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
        if pending == Stop::DeviceRemoved {
            let after = kept(&d);
            assert_eq!(after["started"], prior["started"]);
            assert_eq!(after["stop_generation"], after["generation"]);
            assert!(after["generation"].as_u64().unwrap() > prior["generation"].as_u64().unwrap());
        } else {
            assert_eq!(d.file().unwrap(), before);
        }
        d.reopen("2.0");
        assert_eq!(d.schedule().await.stopped_by, Some(Stop::DeviceRemoved));
        assert_eq!(d.not_due(&server).await, (None, Due::Stopped));
    }
}

/// A damaged file encountered between an I/O error and a repair is
/// insufficient to reconcile a manual sync with the saved retry streak.
#[tokio::test]
async fn a_partial_read_before_repair_preserves_the_manual_sync_result() {
    let server = TestServer::new();
    let t = base();
    for (succeeded, newer) in [(false, false), (true, false), (false, true), (true, true)] {
        let mut d = opened_and_synced(&server, "first-read-partial", t).await;
        d.scheduler.notified();
        d.ending(Ended::Failed).await.unwrap_err();
        let path = d.dir.join(SCHEDULE_FILE);
        let saved = d.file().unwrap();
        let backup = d.dir.join("saved-schedule");
        std::fs::rename(&path, &backup).unwrap();
        std::fs::create_dir(&path).unwrap();
        d.reopen("1.0");
        let finished = t + 1000;
        d.set_clock(finished);
        if succeeded {
            d.asked(&server).await.unwrap();
        } else {
            let Device { conn, replica, .. } = &mut d.device;
            let run = d.scheduler.begin(conn, replica).await.unwrap();
            run.end(&Err::<(), _>(Chosen(Ended::Failed))).await;
        }
        std::fs::remove_dir(&path).unwrap();

        let mut partial: serde_json::Value = serde_json::from_slice(&saved).unwrap();
        partial["started"] = "unknown".into();
        partial["only_when_asked"] = "unknown".into();
        std::fs::write(&path, partial.to_string()).unwrap();
        assert_eq!(d.idle_sync().await, IfDue::Off);
        assert_eq!(d.scheduler.health().borrow().file, FileState::Unreadable);
        std::fs::write(&path, &saved).unwrap();
        if newer {
            d.set_clock(finished + 1000);
            let (command, expected) = if succeeded {
                ("failed", Due::Retry)
            } else {
                ("success", Due::Idle)
            };
            Other::start(&d).tell(command);
            let replacement = d.file().unwrap();
            assert_eq!(d.not_due(&server).await.1, expected);
            assert_eq!(d.file().unwrap(), replacement);
            continue;
        }

        let policy = SchedulePolicy::default();
        let (delay, why) = if succeeded {
            (policy.interval, Due::Idle)
        } else {
            (policy.backoff(2), Due::Retry)
        };
        let deadline = finished + ms(delay);
        let preview = d.schedule().await;
        assert_eq!((preview.next_at, preview.why), (Some(deadline), Some(why)));
        assert_eq!(d.file().unwrap(), saved);
        assert_eq!(d.not_due(&server).await, (Some(deadline), why));
        assert_eq!(kept(&d)["ended_at"], finished);
        assert_eq!(kept(&d)["failures"], if succeeded { 0 } else { 2 });
        d.reopen("1.0");
        assert!(d.schedule().await.automatic);
        if !succeeded {
            assert_eq!(d.not_due(&server).await, (Some(deadline), why));
        }
    }
}

/// A reset already in the file predates the manual attempt. A later
/// reset supersedes it even if the other process has an earlier clock.
#[tokio::test]
async fn a_repaired_reset_generation_distinguishes_old_and_new_resumes() {
    let server = TestServer::new();
    let t = base();
    for (newer, intermediate) in [(false, false), (true, false), (true, true)] {
        let mut d = opened_and_synced(&server, "first-read-reset", t).await;
        d.scheduler.stop(Stop::DeviceRemoved).await;
        d.scheduler.resume(|_| true).await;
        d.ending(Ended::Failed).await.unwrap_err();
        let path = d.dir.join(SCHEDULE_FILE);
        let saved = d.file().unwrap();
        let mut partial = kept(&d);
        let backup = d.dir.join("saved-schedule");
        std::fs::rename(&path, &backup).unwrap();
        std::fs::create_dir(&path).unwrap();
        d.reopen("1.0");
        let finished = t + 1000;
        d.set_clock(finished);
        let Device { conn, replica, .. } = &mut d.device;
        let run = d.scheduler.begin(conn, replica).await.unwrap();
        run.end(&Err::<(), _>(Chosen(Ended::Failed))).await;
        std::fs::remove_dir(&path).unwrap();

        partial["reset_generation"] = "unknown".into();
        partial["only_when_asked"] = "unknown".into();
        std::fs::write(&path, partial.to_string()).unwrap();
        assert_eq!(d.idle_sync().await, IfDue::Off);
        std::fs::write(&path, &saved).unwrap();
        if newer {
            d.set_clock(t);
            let mut other = Other::start(&d);
            other.tell("stop");
            other.tell("resume");
            other.tell("failed");
            d.set_clock(finished);
        }
        if intermediate {
            // Read the new reset once before the rest of the file is repaired.
            let replacement = d.file().unwrap();
            let mut partial = kept(&d);
            partial["only_when_asked"] = "unknown".into();
            std::fs::write(&path, partial.to_string()).unwrap();
            assert_eq!(d.idle_sync().await, IfDue::Off);
            std::fs::write(&path, replacement).unwrap();
        }
        let (at, failures) = if newer { (t, 1) } else { (finished, 2) };
        let deadline = at + ms(SchedulePolicy::default().backoff(failures));
        assert_eq!(d.not_due(&server).await, (Some(deadline), Due::Retry));
        d.reopen("1.0");
        assert_eq!(d.schedule().await.backoff.unwrap().failures, failures);
        assert_eq!(d.not_due(&server).await, (Some(deadline), Due::Retry));
    }
}

/// A manual sync can fail while the existing schedule is inaccessible.
/// Its retry must survive both the first read and a subsequent restart.
#[cfg(unix)]
#[tokio::test]
async fn a_failure_before_the_first_read_keeps_its_retry() {
    use std::os::unix::fs::PermissionsExt;

    let server = TestServer::new();
    let t = base();
    for (previous, recovered, failures) in [(false, false, 1), (true, false, 2), (true, true, 1)] {
        let mut d = opened_and_synced(&server, "first-read-failure", t).await;
        if previous {
            d.scheduler.notified();
            d.ending(Ended::Failed).await.unwrap_err();
        }
        let path = d.dir.join(SCHEDULE_FILE);
        let original = std::fs::metadata(&path).unwrap().permissions();
        let before = d.file().unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
        d.reopen("1.0");
        d.set_clock(t + 1000);
        if recovered {
            d.asked(&server).await.unwrap();
        }
        let failed_at = t + 2000;
        d.set_clock(failed_at);
        let Device { conn, replica, .. } = &mut d.device;
        let run = d.scheduler.begin(conn, replica).await.unwrap();
        run.end(&Err::<(), _>(Chosen(Ended::Failed))).await;
        std::fs::set_permissions(&path, original).unwrap();
        d.scheduler.notified();
        let deadline = failed_at + ms(SchedulePolicy::default().backoff(failures));
        let preview = d.schedule().await;
        assert_eq!(preview.why, Some(Due::Retry));
        assert_eq!(preview.next_at, Some(deadline));
        assert_eq!(preview.backoff.unwrap().failures, failures);
        assert_eq!(d.file().unwrap(), before);
        assert_eq!(d.not_due(&server).await, (Some(deadline), Due::Retry));
        d.reopen("1.0");
        d.set_clock(deadline - 1);
        assert_eq!(d.not_due(&server).await, (Some(deadline), Due::Retry));
        d.set_clock(deadline);
        assert!(d.ran(&server).await);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn a_failure_before_the_first_read_yields_to_a_later_result_or_stop() {
    use std::os::unix::fs::PermissionsExt;

    let server = TestServer::new();
    let t = base();
    for (command, reason) in [
        ("success", Due::Idle),
        ("failed", Due::Retry),
        ("removed", Due::Stopped),
    ] {
        let mut d = opened_and_synced(&server, "first-read-other", t).await;
        let path = d.dir.join(SCHEDULE_FILE);
        let original = std::fs::metadata(&path).unwrap().permissions();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
        d.reopen("1.0");
        let Device { conn, replica, .. } = &mut d.device;
        let run = d.scheduler.begin(conn, replica).await.unwrap();
        run.end(&Err::<(), _>(Chosen(Ended::Failed))).await;
        std::fs::set_permissions(&path, original).unwrap();

        d.set_clock(t + 1000);
        Other::start(&d).tell(command);
        let saved = d.file().unwrap();
        assert_eq!(d.not_due(&server).await.1, reason, "{command}");
        assert_eq!(d.file().unwrap(), saved);
    }
}

/// The manual sync completed before the first successful schedule read.
/// Its write mark and idle interval must replace an older retry together.
#[cfg(unix)]
#[tokio::test]
async fn a_success_before_the_first_read_clears_only_an_older_retry() {
    use std::os::unix::fs::PermissionsExt;

    let server = TestServer::new();
    let t = base();
    let finished = t + 1000;
    for other in [
        None,
        Some(("failed", 0)),
        Some(("failed", 1)),
        Some(("removed", 1)),
    ] {
        let mut d = opened_and_synced(&server, "first-read-success", t).await;
        d.scheduler.notified();
        d.ending(Ended::Failed).await.unwrap_err();
        let path = d.dir.join(SCHEDULE_FILE);
        let original = std::fs::metadata(&path).unwrap().permissions();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
        d.reopen("1.0");
        d.set_clock(finished);
        d.write_at("INSERT INTO books (title) VALUES ('Romola')", finished)
            .await;
        let mark = d.device.replica.mark(&mut d.device.conn).await.unwrap();
        d.asked(&server).await.unwrap();
        std::fs::set_permissions(&path, original).unwrap();
        if let Some((command, offset)) = other {
            d.set_clock(finished + offset);
            Other::start(&d).tell(command);
        }

        let before = d.file().unwrap();
        let preview = d.schedule().await;
        assert_eq!(d.file().unwrap(), before);
        if let Some((command, _)) = other {
            let reason = if command == "failed" {
                Due::Retry
            } else {
                Due::Stopped
            };
            assert_eq!(preview.why, Some(reason));
            assert_eq!(d.not_due(&server).await.1, reason);
            assert_eq!(d.file().unwrap(), before);
            continue;
        }
        let idle = finished + ms(SchedulePolicy::default().interval);
        assert_eq!(preview.why, Some(Due::Idle));
        assert_eq!(d.not_due(&server).await, (Some(idle), Due::Idle));
        let saved = kept(&d);
        assert_eq!(saved["started"]["written"], mark.written);
        assert_eq!(saved["success_generation"], saved["generation"]);
        assert_eq!(saved["failures"], 0);
        d.write_at(
            "INSERT INTO books (title) VALUES ('Silas Marner')",
            finished,
        )
        .await;
        assert_eq!(d.schedule().await.why, Some(Due::LocalChanges));
    }
}

/// Finish a leave from a second connection after pending writes have
/// been read but before the scheduler takes the run's starting mark.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_leave_after_reading_writes_skips_the_automatic_callback() {
    use std::sync::atomic::AtomicBool;

    let dir = state_dir("leave-before-mark");
    let db = SqliteConnectOptions::new()
        .filename(dir.join("library.db"))
        .create_if_missing(true);
    let mut conn = db.connect().await.unwrap();
    sqlx::query(SCHEMA[0]).execute(&mut conn).await.unwrap();
    let kernel = replica();
    kernel.install(&mut conn).await.unwrap();
    let left = AtomicBool::new(false);
    let scheduler = Scheduler::new(&dir, LibraryId([7; 16]), "1.0").with_clock(move || {
        if !left.swap(true, Ordering::SeqCst) {
            tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current().block_on(async {
                    replica()
                        .uninstall(&mut db.connect().await.unwrap())
                        .await
                        .unwrap();
                });
            });
        }
        1_000
    });
    let outcome = scheduler
        .sync_if_due(&mut conn, &kernel, async |_| Ok::<_, Error>(()))
        .await
        .unwrap();
    assert_eq!(outcome, IfDue::Off);
    let health = scheduler.health();
    assert_eq!(health.borrow().status, Status::Off);
    assert_eq!(health.borrow().ended_at, None);
    kernel.install(&mut conn).await.unwrap();
    let next = scheduler
        .schedule(&mut conn, &kernel)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.why, Some(Due::Open));
}
