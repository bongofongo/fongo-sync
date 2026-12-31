//! Two or three syncs at once on one database, each on a connection of its own, against one
//! server: each change reaches the log once, the records of what is in flight and of where a pull
//! stopped survive the other syncs, and every device converges.

#[allow(dead_code)]
mod support;

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use fongo_sync_client::protocol::api::{
    CAPABILITIES_PATH, ErrorBody, ErrorCode, ReadBatches, Route,
};
use fongo_sync_client::protocol::{ENVELOPE_FORMAT, encode_batch, random_nonce};
use fongo_sync_client::sqlite::core::{Change, Gid, Hlc, Value};
use fongo_sync_client::sqlite::{Applied, Replica};
use fongo_sync_client::{
    Apply, Error, Pace, Refusal, Request, Response, SyncReport, create_library, join_library,
    step_past, sync, sync_with,
};
use sqlx::SqliteConnection;
use support::{
    Peer, Server, assert_converged, assert_no_change_sent_twice, is_append, is_read, now, scratch,
    seal_as, settle,
};
use tokio::sync::oneshot;

/// One device's database opened on two connections, and a second device.
async fn devices(dir: &Path, server: &Server) -> (Peer, Peer, Peer) {
    let made = create_library(server, now).await.unwrap();
    let joined = join_library(server, &made.recovery_code(), now)
        .await
        .unwrap();
    let path = dir.join("x.db");
    let first = Peer::new_at(&path, made.clone()).await;
    let second = Peer::open(&path, made).await;
    (first, second, Peer::new(joined).await)
}

async fn write_some(peer: &mut Peer) {
    for sql in [
        "INSERT INTO books (title, year) VALUES ('Middlemarch', 1871)",
        "INSERT INTO books (title, year) VALUES ('Persuasion', 1817)",
        "INSERT INTO notes (book_id, body) VALUES (1, 'slow start')",
        "INSERT INTO settings VALUES ('theme', 'dark')",
    ] {
        peer.run(sql).await;
    }
}

/// The envelope a connection's database records as in flight, if any.
async fn in_flight(peer: &mut Peer) -> Option<Vec<u8>> {
    sqlx::query_scalar("SELECT sending_envelope FROM fongo_client_state")
        .fetch_one(&mut peer.conn)
        .await
        .unwrap()
}

async fn outbox_len(peer: &mut Peer) -> usize {
    peer.replica
        .outbox(&mut peer.conn, u32::MAX)
        .await
        .unwrap()
        .changes
        .len()
}

/// Waits, once a pull has caught up, at the next gap before sending, until told to go on.
struct Park {
    armed: bool,
    parked: Option<oneshot::Sender<()>>,
    go: Option<oneshot::Receiver<()>>,
}

impl Park {
    fn new() -> (Park, oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (parked, on_parked) = oneshot::channel();
        let (go, on_go) = oneshot::channel();
        let park = Park {
            armed: false,
            parked: Some(parked),
            go: Some(on_go),
        };
        (park, on_parked, go)
    }
}

impl Apply for Park {
    async fn caught_up(
        &mut self,
        _: &mut SqliteConnection,
        _: &Replica,
    ) -> Result<Option<Applied>, Error> {
        self.armed = true;
        Ok(None)
    }

    async fn between(&mut self, _: &mut SqliteConnection) -> Result<(), Error> {
        if self.armed
            && let Some(parked) = self.parked.take()
        {
            parked.send(()).unwrap();
            self.go.take().unwrap().await.unwrap();
        }
        Ok(())
    }
}

/// After both connections have synced: each change is in the log once, both connections read the
/// whole log and hold nothing unsent, and the other device converges with them.
async fn check_after(server: &Server, a: &mut Peer, b: &mut Peer, z: Peer, changes: usize) {
    let keys = a.credentials.library().clone();
    assert_no_change_sent_twice(server, &keys);
    assert_eq!(server.changes(&keys).len(), changes);
    let log = server.log(keys.id).len() as u64;
    for peer in [&mut *a, &mut *b] {
        assert_eq!(in_flight(peer).await, None);
        assert_eq!(outbox_len(peer).await, 0);
    }
    let mut peers = [z];
    settle(&mut peers, server).await;
    let [mut z] = peers;
    assert_eq!(z.cursor().await, log);
    let b_report = b.sync(server).await.unwrap();
    assert_eq!((b_report.sent, b_report.received), (0, 0));
    assert_eq!(a.cursor().await, log);
    assert_eq!(b.cursor().await, log);
    assert_eq!(a.dump().await, z.dump().await);
    assert_eq!(a.merged().await, z.merged().await);
}

/// The number of changes `write_some` makes, counted on a database of its own.
async fn some_changes() -> usize {
    let server = Server::new();
    let made = create_library(&server, now).await.unwrap();
    let mut peer = Peer::new(made).await;
    write_some(&mut peer).await;
    peer.sync(&server).await.unwrap().sent
}

/// One sync waits after reading the outbox and before sending it; the other runs to the end.
#[tokio::test]
async fn a_sync_paused_before_sending_does_not_send_what_another_sent_meanwhile() {
    let n = some_changes().await;
    let dir = scratch("paused-before-sending");
    let server = Server::new();
    let (mut a, mut b, z) = devices(&dir, &server).await;
    write_some(&mut a).await;
    let (mut park, parked, go) = Park::new();
    let first = sync_with(
        &mut a.conn,
        &a.replica,
        &server,
        &a.credentials,
        now,
        &mut park,
    );
    let second = async {
        parked.await.unwrap();
        let report = sync(&mut b.conn, &b.replica, &server, &b.credentials, now).await;
        go.send(()).unwrap();
        report
    };
    let (first, second) = tokio::join!(first, second);
    let (first, second) = (first.unwrap(), second.unwrap());
    assert_no_change_sent_twice(&server, a.credentials.library());
    assert_eq!((second.sent, second.received), (n, 0));
    assert_eq!((first.sent, first.received), (0, 0));
    check_after(&server, &mut a, &mut b, z, n).await;
}

/// One sync waits before sending; the other claims the outbox and its append is held, before the
/// server stores it or after, while the first goes on to the end.
#[tokio::test]
async fn a_sync_that_finds_another_sending_sends_nothing() {
    let n = some_changes().await;
    for handled in [false, true] {
        let dir = scratch(&format!("finds-another-sending-{handled}"));
        let server = Server::new();
        let (mut a, mut b, z) = devices(&dir, &server).await;
        write_some(&mut a).await;
        let (mut park, parked, go) = Park::new();
        let (done, on_done) = oneshot::channel();
        let waiting = async {
            let report = sync_with(
                &mut b.conn,
                &b.replica,
                &server,
                &b.credentials,
                now,
                &mut park,
            )
            .await;
            done.send(()).unwrap();
            report
        };
        let sending = async {
            parked.await.unwrap();
            let hold = server.hold_if(is_append, handled);
            let mut first = Box::pin(sync(&mut a.conn, &a.replica, &server, &a.credentials, now));
            tokio::select! {
                _ = &mut first => panic!("the append was never held"),
                () = hold.reached() => {}
            }
            go.send(()).unwrap();
            on_done.await.unwrap();
            hold.release();
            first.await
        };
        let (waited, sent) = tokio::join!(waiting, sending);
        let (waited, sent) = (waited.unwrap(), sent.unwrap());
        assert_no_change_sent_twice(&server, a.credentials.library());
        assert_eq!((waited.sent, waited.received), (0, 0), "handled: {handled}");
        assert!(waited.sending_elsewhere, "handled: {handled}");
        assert!(!sent.sending_elsewhere, "handled: {handled}");
        assert_eq!((sent.sent, sent.received), (n, 0), "handled: {handled}");
        check_after(&server, &mut a, &mut b, z, n).await;
    }
}

/// One sync is held at each of its requests in turn, before the server handles it and after; the
/// other runs to the end meanwhile.
#[tokio::test]
async fn a_sync_held_at_any_request_while_another_runs_sends_each_change_once() {
    let n = some_changes().await;
    for at in 1..12 {
        for handled in [false, true] {
            let dir = scratch(&format!("held-at-{at}-{handled}"));
            let server = Server::new();
            let (mut a, mut b, z) = devices(&dir, &server).await;
            write_some(&mut a).await;
            let mut seen = 0;
            let hold = server.hold_if(
                move |_| {
                    seen += 1;
                    seen == at
                },
                handled,
            );
            let mut first = Box::pin(sync(&mut a.conn, &a.replica, &server, &a.credentials, now));
            let held = tokio::select! {
                report = &mut first => Some(report),
                () = hold.reached() => None,
            };
            server.behave();
            let second = sync(&mut b.conn, &b.replica, &server, &b.credentials, now).await;
            hold.release();
            let first = match held {
                Some(report) => {
                    drop(first);
                    report
                }
                None => first.await,
            };
            let (first, second) = (first.unwrap(), second.unwrap());
            assert_no_change_sent_twice(&server, a.credentials.library());
            let case = format!("held at request {at}, handled: {handled}");
            for sent in [first.sent, second.sent] {
                assert!(sent == 0 || sent == n, "{case}: {first:?} {second:?}");
            }
            assert!(first.sent + second.sent >= n, "{case}");
            for report in [&first, &second] {
                assert!(report.received == 0 || report.received == n, "{case}");
                assert!(report.applied.conflicts.is_empty(), "{case}");
            }
            check_after(&server, &mut a, &mut b, z, n).await;
        }
    }
}

/// A sync whose pull began before another sync on the same database appended an envelope reads
/// that envelope as this device's own: it releases the bases of its edits there, so a change made
/// after it, knowing those edits, is not taken for a conflict.
#[tokio::test]
async fn a_pull_knows_an_envelope_another_sync_appended_as_its_own() {
    let dir = scratch("knows-own");
    let server = Server::new();
    let (mut a, mut b, mut z) = devices(&dir, &server).await;
    a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.run("INSERT INTO notes (book_id, body) VALUES (1, 'first')")
        .await;
    a.sync(&server).await.unwrap();
    z.sync(&server).await.unwrap();
    a.run("UPDATE notes SET body = 'edited here'").await;
    z.run("INSERT INTO settings VALUES ('theme', 'dark')").await;
    z.sync(&server).await.unwrap();

    let reading = server.hold_if(is_read, false);
    let mut first = Box::pin(sync(&mut a.conn, &a.replica, &server, &a.credentials, now));
    tokio::select! {
        _ = &mut first => panic!("the read was never held"),
        () = reading.reached() => {}
    }
    let appending = server.hold_if(is_append, false);
    let mut second = Box::pin(sync(&mut b.conn, &b.replica, &server, &b.credentials, now));
    tokio::select! {
        _ = &mut second => panic!("the append was never held"),
        () = appending.reached() => {}
    }
    z.run("INSERT INTO settings VALUES ('size', 'large')").await;
    z.sync(&server).await.unwrap();
    appending.release();
    let sent = second.await.unwrap();
    assert_eq!(sent.sent, 1);
    z.sync(&server).await.unwrap();
    z.run("UPDATE notes SET body = 'edited there'").await;
    z.sync(&server).await.unwrap();

    reading.release();
    let report = first.await.unwrap();
    assert_eq!(report.sent, 0);
    assert!(
        report.applied.conflicts.is_empty(),
        "{:#?}",
        report.applied.conflicts
    );
    assert_no_change_sent_twice(&server, a.credentials.library());
    let mut peers = [a, z];
    settle(&mut peers, &server).await;
    assert_converged(&mut peers).await;
}

/// Fails the second gap it is called in once armed: past the acknowledgment of what it sent, and
/// before what it would send next.
struct StopAfterAcknowledging {
    armed: Arc<AtomicBool>,
    seen: usize,
}

impl Apply for StopAfterAcknowledging {
    async fn between(&mut self, _: &mut SqliteConnection) -> Result<(), Error> {
        if self.armed.load(Ordering::SeqCst) {
            self.seen += 1;
            if self.seen == 2 {
                return Err(Error::Application("stopped".into()));
            }
        }
        Ok(())
    }
}

/// A sync acknowledges an envelope left recorded by an earlier failure while another sync, which
/// recorded the next envelope and whose append the server stored, crashes before its answer. The
/// next sync on a fresh connection must find that envelope where it landed: not send its changes
/// again, and not take a change made after it as a conflict with them.
#[tokio::test]
async fn a_record_in_flight_survives_another_syncs_acknowledgment_and_a_crash() {
    let dir = scratch("record-survives");
    let server = Server::new();
    let (mut a, mut b, mut z) = devices(&dir, &server).await;
    let path = dir.join("x.db");
    let credentials = a.credentials.clone();
    a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.run("INSERT INTO notes (book_id, body) VALUES (1, 'first')")
        .await;
    a.sync(&server).await.unwrap();
    z.sync(&server).await.unwrap();

    a.run("INSERT INTO books (title) VALUES ('Persuasion')")
        .await;
    server.fail_if(is_append);
    assert!(a.sync(&server).await.is_err());
    server.behave();
    let left = in_flight(&mut a).await.unwrap();
    a.run("UPDATE notes SET body = 'edited here'").await;

    let armed = Arc::new(AtomicBool::new(false));
    let mut stop = StopAfterAcknowledging {
        armed: armed.clone(),
        seen: 0,
    };
    let recovering = server.hold_if(is_append, false);
    let mut second = Box::pin(sync_with(
        &mut b.conn,
        &b.replica,
        &server,
        &b.credentials,
        now,
        &mut stop,
    ));
    tokio::select! {
        _ = &mut second => panic!("the append was never held"),
        () = recovering.reached() => {}
    }
    let mut appends = 0;
    let crashing = server.hold_if(
        move |request| {
            appends += usize::from(is_append(request));
            appends == 2
        },
        true,
    );
    {
        let mut first = Box::pin(sync(&mut a.conn, &a.replica, &server, &a.credentials, now));
        tokio::select! {
            _ = &mut first => panic!("the second append was never held"),
            () = crashing.reached() => {}
        }
    }
    let crashed = in_flight(&mut a).await.unwrap();
    assert_ne!(crashed, left);
    drop(a);
    server.behave();

    armed.store(true, Ordering::SeqCst);
    recovering.release();
    let stopped = second.await;
    assert!(matches!(stopped, Err(Error::Application(_))), "{stopped:?}");
    assert_eq!(
        in_flight(&mut b).await.as_deref(),
        Some(&crashed[..]),
        "another sync's acknowledgment erased the record of the envelope in flight"
    );

    z.sync(&server).await.unwrap();
    z.run("UPDATE notes SET body = 'edited there'").await;
    z.sync(&server).await.unwrap();

    drop(b);
    let mut restarted = Peer::open(&path, credentials).await;
    let report = restarted.sync(&server).await.unwrap();
    assert_no_change_sent_twice(&server, restarted.credentials.library());
    assert!(
        report.applied.conflicts.is_empty(),
        "{:#?}",
        report.applied.conflicts
    );
    assert_eq!(report.sent, 1);
    let log = server.log(restarted.credentials.library_id()).len() as u64;
    assert_eq!(restarted.cursor().await, log);
    let mut peers = [restarted, z];
    settle(&mut peers, &server).await;
    assert_converged(&mut peers).await;
}

/// The changes of one setting, as a later version's envelope carries them.
fn setting(name: &str) -> Vec<Change> {
    let gid = Gid::derive("settings", &[Value::Text(name.into())]);
    let clock = Hlc {
        wall_ms: 1,
        counter: 0,
        node: Gid([9; 16]),
    };
    ["key", "value"]
        .into_iter()
        .map(|field| Change {
            collection: "settings".into(),
            gid,
            field: field.into(),
            value: Value::Text(name.into()),
            clock,
        })
        .collect()
}

fn reads_after(request: &Request, after: u64) -> bool {
    is_read(request)
        && Route::parse(&request.target)
            .and_then(|(_, query)| ReadBatches::parse_query(query.unwrap_or("")).ok())
            .is_some_and(|read| read.after == after)
}

/// A sync that fails part-way through its pull, before it reaches the envelope another sync
/// stopped at meanwhile, keeps that sync's record of the stop, so the application can still step
/// past it.
#[tokio::test]
async fn a_failed_pull_keeps_the_stop_another_sync_recorded() {
    let dir = scratch("stop-survives");
    let server = Server::new();
    let (mut a, mut b, mut z) = devices(&dir, &server).await;
    for year in 0..4 {
        z.run(&format!(
            "INSERT INTO books (title, year) VALUES ('Middlemarch', {year})"
        ))
        .await;
        z.sync(&server).await.unwrap();
    }
    let library = z.credentials.library().clone();
    let later = seal_as(
        ENVELOPE_FORMAT + 1,
        &encode_batch(&setting("theme")),
        &library,
        0,
        z.credentials.device(),
        random_nonce().unwrap(),
    );
    server.inject(library.id, later);
    assert_eq!(server.log(library.id).len(), 5);

    let hold = server.hold_if(|request| reads_after(request, 4), false);
    let mut failing = Box::pin(sync(&mut b.conn, &b.replica, &server, &b.credentials, now));
    tokio::select! {
        _ = &mut failing => panic!("the second page was never held"),
        () = hold.reached() => {}
    }
    let stopped = sync(&mut a.conn, &a.replica, &server, &a.credentials, now)
        .await
        .unwrap();
    let newer = stopped.newer.unwrap();
    assert_eq!(newer.seq, 5);
    server.fail_if(|request| reads_after(request, 4));
    hold.release();
    assert!(failing.await.is_err());
    server.behave();
    assert_eq!(a.cursor().await, 4);

    step_past(&mut a.conn, library.id, newer.seq, newer.digest)
        .await
        .unwrap();
    let past: SyncReport = a.sync(&server).await.unwrap();
    assert_eq!(past.newer, None);
    assert_eq!(past.refused.len(), 1);
    assert_eq!(past.refused[0].reason, Refusal::SteppedPast);
    assert_eq!(a.cursor().await, 5);
    assert_eq!(b.cursor().await, 5);
}

/// Seals envelopes of one change each, without pausing.
struct OneByOne;

impl Apply for OneByOne {
    fn pace(&self) -> Pace {
        Pace {
            seal: 1,
            pause: Duration::ZERO,
            ..Pace::default()
        }
    }
}

/// Three syncs really at once, each on a thread and a connection of its own to one database file:
/// every one succeeds, and no change is sealed into two envelopes, however their statements fall.
#[test]
fn syncs_on_threads_of_their_own_seal_each_change_once() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    for round in 0..10 {
        let dir = scratch(&format!("threads-{round}"));
        let path = dir.join("x.db");
        let server = Server::new();
        let (made, mut peers) = runtime().block_on(async {
            let made = create_library(&server, now).await.unwrap();
            let mut first = Peer::new_at(&path, made.clone()).await;
            // Opening installs the registry and needs the write lock. Finish it on
            // every connection before any sync can start taking that lock.
            let second = Peer::open(&path, made.clone()).await;
            let third = Peer::open(&path, made.clone()).await;
            for k in 0..30 {
                first
                    .run(&format!(
                        "INSERT INTO books (title, year) VALUES ('b{k}', {k})"
                    ))
                    .await;
            }
            // OneByOne leaves no pause for the other writers. A thread may wait for
            // a whole sync on a busy machine. This test checks delivery, not latency.
            let mut peers = [first, second, third];
            for peer in &mut peers {
                peer.run("PRAGMA busy_timeout = 30000").await;
            }
            (made, peers)
        });
        let start = std::sync::Barrier::new(peers.len());
        std::thread::scope(|scope| {
            let syncs: Vec<_> = peers
                .iter_mut()
                .map(|peer| {
                    scope.spawn(|| {
                        runtime().block_on(async {
                            start.wait();
                            for _ in 0..3 {
                                sync_with(
                                    &mut peer.conn,
                                    &peer.replica,
                                    &server,
                                    &peer.credentials,
                                    now,
                                    &mut OneByOne,
                                )
                                .await
                                .unwrap();
                            }
                        })
                    })
                })
                .collect();
            for sync in syncs {
                sync.join().unwrap();
            }
        });
        assert_no_change_sent_twice(&server, made.library());
        // A live marker, title and year for each book.
        assert_eq!(server.changes_once(made.library()).len(), 3 * 30);
    }
}

/// A sync whose pull began while one envelope was to be stepped past steps past it; the
/// application then steps past a later one, which another sync stopped at; the first sync, which
/// did not see that second step, stops at the later envelope. The second step must stay for the
/// next sync.
#[tokio::test]
async fn a_pull_keeps_a_step_past_recorded_after_it_began() {
    let dir = scratch("passing-survives");
    let server = Server::new();
    let (mut a, mut b, mut z) = devices(&dir, &server).await;
    let library = z.credentials.library().clone();
    let device = z.credentials.device().clone();
    let later = |name: &str| {
        seal_as(
            ENVELOPE_FORMAT + 1,
            &encode_batch(&setting(name)),
            &library,
            0,
            &device,
            random_nonce().unwrap(),
        )
    };
    for year in 0..2 {
        z.run(&format!(
            "INSERT INTO books (title, year) VALUES ('Middlemarch', {year})"
        ))
        .await;
        z.sync(&server).await.unwrap();
    }
    server.inject(library.id, later("theme"));
    z.run("INSERT INTO books (title, year) VALUES ('Persuasion', 1817)")
        .await;
    z.sync(&server).await.unwrap();
    server.inject(library.id, later("font"));
    assert_eq!(server.log(library.id).len(), 5);

    let first = a.sync(&server).await.unwrap().newer.unwrap();
    assert_eq!(first.seq, 3);
    step_past(&mut a.conn, library.id, first.seq, first.digest)
        .await
        .unwrap();
    // The pull's first read begins at the envelope at its cursor, 2.
    let hold = server.hold_if(|request| reads_after(request, 1), false);
    let mut held = Box::pin(sync(&mut b.conn, &b.replica, &server, &b.credentials, now));
    tokio::select! {
        _ = &mut held => panic!("the read was never held"),
        () = hold.reached() => {}
    }
    let second = a.sync(&server).await.unwrap().newer.unwrap();
    assert_eq!(second.seq, 5);
    step_past(&mut a.conn, library.id, second.seq, second.digest)
        .await
        .unwrap();
    hold.release();
    let report = held.await.unwrap();
    assert_eq!(report.newer.map(|n| n.seq), Some(5));
    let past = a.sync(&server).await.unwrap();
    assert_eq!(
        past.newer, None,
        "the step past the later envelope was lost"
    );
    assert_eq!(a.cursor().await, 5);
}

/// Waits at the first gap between transactions until told to go on.
struct ParkFirst {
    parked: Option<oneshot::Sender<()>>,
    go: Option<oneshot::Receiver<()>>,
}

impl Apply for ParkFirst {
    async fn between(&mut self, _: &mut SqliteConnection) -> Result<(), Error> {
        if let Some(parked) = self.parked.take() {
            parked.send(()).unwrap();
            self.go.take().unwrap().await.unwrap();
        }
        Ok(())
    }
}

/// A sync loads the envelope another sync is sending, and its pull ends before that envelope is
/// stored; the other sync then appends it and is acknowledged. The first must not append the same
/// bytes again: on a server that stores an identical envelope again, that would be a copy.
#[tokio::test]
async fn a_sync_does_not_append_again_an_envelope_another_acknowledged_meanwhile() {
    let dir = scratch("loaded-acknowledged");
    let server = Server::new();
    server.with(|s| s.store_again = true);
    let (mut a, mut b, _z) = devices(&dir, &server).await;
    write_some(&mut a).await;
    let library = a.credentials.library().id;
    let before = server.log(library).len();

    let hold = server.hold_if(is_append, false);
    let mut sending = Box::pin(sync(&mut a.conn, &a.replica, &server, &a.credentials, now));
    tokio::select! {
        _ = &mut sending => panic!("the append was never held"),
        () = hold.reached() => {}
    }
    let (parked, on_parked) = oneshot::channel();
    let (go, on_go) = oneshot::channel();
    let mut park = ParkFirst {
        parked: Some(parked),
        go: Some(on_go),
    };
    let mut loaded = Box::pin(sync_with(
        &mut b.conn,
        &b.replica,
        &server,
        &b.credentials,
        now,
        &mut park,
    ));
    tokio::select! {
        _ = &mut loaded => panic!("the second sync never parked"),
        _ = on_parked => {}
    }
    hold.release();
    sending.await.unwrap();
    go.send(()).unwrap();
    let report = loaded.await.unwrap();
    assert_eq!(
        server.log(library).len(),
        before + 1,
        "the envelope was appended twice"
    );
    assert_eq!(report.sent, 0);
}

/// A sync that finds another sync's envelope in flight sends nothing and says so; when that other
/// sync dies, the next sync sends the envelope and the rest.
#[tokio::test]
async fn a_sync_that_leaves_its_changes_to_another_says_so() {
    let n = some_changes().await;
    let dir = scratch("left-to-another");
    let server = Server::new();
    let (mut a, mut b, _z) = devices(&dir, &server).await;
    write_some(&mut a).await;
    let (mut park, parked, go) = Park::new();
    let mut waiting = Box::pin(sync_with(
        &mut b.conn,
        &b.replica,
        &server,
        &b.credentials,
        now,
        &mut park,
    ));
    tokio::select! {
        _ = &mut waiting => panic!("the sync never parked"),
        _ = parked => {}
    }
    let hold = server.hold_if(is_append, false);
    {
        let mut dying = Box::pin(sync(&mut a.conn, &a.replica, &server, &a.credentials, now));
        tokio::select! {
            _ = &mut dying => panic!("the append was never held"),
            () = hold.reached() => {}
        }
    }
    drop(a);
    server.behave();
    go.send(()).unwrap();
    let left = waiting.await.unwrap();
    assert_eq!(left.sent, 0);
    assert!(left.sending_elsewhere);
    let again = b.sync(&server).await.unwrap();
    assert_eq!(again.sent, n);
    assert!(!again.sending_elsewhere);
    assert_no_change_sent_twice(&server, b.credentials.library());
}

/// The application rebuilds the device from the server, as [`fongo_sync_client::resend_all`]
/// tells it can, while a sync's append is outstanding. The answer that then comes is of an outbox
/// that is gone: the edits made since, collected but not yet sent, have taken its numbers.
#[tokio::test]
async fn an_answer_that_comes_after_a_rebuild_leaves_the_edits_made_since_to_be_sent() {
    let mut lost = Vec::new();
    for handled in [false, true] {
        let dir = scratch(&format!("rebuilt-while-sending-{handled}"));
        let server = Server::new();
        let (mut a, mut b, _z) = devices(&dir, &server).await;
        write_some(&mut a).await;
        let hold = server.hold_if(is_append, handled);
        let mut old = Box::pin(sync(&mut a.conn, &a.replica, &server, &a.credentials, now));
        tokio::select! {
            _ = &mut old => panic!("the append was never held"),
            () = hold.reached() => {}
        }

        rebuild(&mut b).await;
        b.run("INSERT INTO books (title, year) VALUES ('Romola', 1863)")
            .await;

        // The first sync since collects the new book, and is cut off before it sends it.
        {
            let (mut park, parked, _go) = Park::new();
            let mut cut = Box::pin(sync_with(
                &mut b.conn,
                &b.replica,
                &server,
                &b.credentials,
                now,
                &mut park,
            ));
            tokio::select! {
                _ = &mut cut => panic!("the sync never parked"),
                _ = parked => {}
            }
        }
        let waiting = outbox_len(&mut b).await;
        assert!(waiting > 0, "handled: {handled}");

        // Whether the old sync then succeeds or says it was overtaken is not asked here.
        hold.release();
        let _ = old.await;
        let left = outbox_len(&mut b).await;
        b.sync(&server).await.unwrap();
        let sent = server.changes(b.credentials.library());
        let romola = Value::Text("Romola".into());
        if left != waiting || !sent.iter().any(|c| c.value == romola) {
            lost.push(format!(
                "answered after handling: {handled}; {left} of {waiting} changes still waited"
            ));
        }
    }
    assert!(lost.is_empty(), "the new book was never sent: {lost:#?}");
}

/// Applies each envelope alone and seals few changes into one, so that a sync has many gaps, and
/// waits at gap `at`, counted from 1, until told to go on.
struct ParkAt {
    at: usize,
    seen: usize,
    parked: Option<oneshot::Sender<()>>,
    go: Option<oneshot::Receiver<()>>,
}

impl ParkAt {
    fn new(at: usize) -> (ParkAt, oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (parked, on_parked) = oneshot::channel();
        let (go, on_go) = oneshot::channel();
        let park = ParkAt {
            at,
            seen: 0,
            parked: Some(parked),
            go: Some(on_go),
        };
        (park, on_parked, go)
    }
}

impl Apply for ParkAt {
    async fn between(&mut self, _: &mut SqliteConnection) -> Result<(), Error> {
        self.seen += 1;
        if self.seen == self.at {
            self.parked.take().unwrap().send(()).unwrap();
            self.go.take().unwrap().await.unwrap();
        }
        Ok(())
    }

    fn pace(&self) -> Pace {
        Pace {
            apply: 1,
            seal: 3,
            ..Pace::default()
        }
    }
}

/// Where the sync that began before the rebuild waits while the database is rebuilt.
#[derive(Clone, Copy, Debug)]
enum Waits {
    /// At its n-th request, before the server handles it or after.
    Request(usize, bool),
    /// At its n-th gap between two transactions.
    Gap(usize),
}

/// What the rebuilt database has done before that sync goes on.
#[derive(Clone, Copy, Debug)]
enum Since {
    /// No sync began, so the client has no tables.
    Nothing,
    /// A sync began and was cut off before it read the log.
    Began,
    /// A sync read the log and collected the edits made since, and was cut off before it sent
    /// them.
    Collected,
}

/// What the sync that began before the rebuild meets.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Meets {
    /// Envelopes to read and edits to send.
    Edits,
    /// The same, in a record an earlier build made, which began every count of resolved faults
    /// at 0.
    EarlierRecord,
    /// No fingerprint of the log as far as the cursor, so that it hashes the log again.
    NoFingerprint,
    /// An envelope a sync cut off recorded as being sent, which it sends again.
    Recorded,
    /// That envelope, which the server now refuses for its size.
    Refused,
    /// An append answered with a place this device has read, which it reads back.
    Misplaced,
}

/// The application rebuilds the device from the server, as [`fongo_sync_client::resend_all`]
/// tells it can.
async fn rebuild(peer: &mut Peer) {
    peer.replica.uninstall(&mut peer.conn).await.unwrap();
    for table in ["notes", "books", "settings"] {
        peer.run(&format!("DELETE FROM {table}")).await;
    }
    peer.replica.install(&mut peer.conn).await.unwrap();
}

/// Changes when another connection commits a change to the database, and only then.
async fn data_version(peer: &mut Peer) -> i64 {
    sqlx::query_scalar("PRAGMA main.data_version")
        .fetch_one(&mut peer.conn)
        .await
        .unwrap()
}

/// A sync with envelopes to read and changes to send waits at `waits` while the database is
/// rebuilt, a book is added and `since` happens; then it goes on to its end. It must have written
/// nothing. The connection it ran on then syncs again: the book is sent, once, and the database
/// holds all the log does. Returns false, having checked nothing, where the sync ended before it
/// came to wait.
async fn rebuilt_while_waiting(waits: Waits, since: Since, meets: Meets) -> bool {
    let case = format!("{waits:?}, {since:?}, {meets:?}");
    let dir = scratch("rebuilt-while-waiting");
    let server = Server::new();
    server.with(|s| s.caps.max_page_batches = Some(2));
    let (mut a, mut b, mut z) = devices(&dir, &server).await;
    for peer in [&mut a, &mut b] {
        peer.run("PRAGMA synchronous = OFF").await;
    }
    write_some(&mut a).await;
    a.sync(&server).await.unwrap();
    for year in 1860..1863 {
        z.run(&format!(
            "INSERT INTO books (title, year) VALUES ('Of {year}', {year})"
        ))
        .await;
        z.sync(&server).await.unwrap();
    }
    for title in ["Emma", "Lodore"] {
        a.run(&format!("INSERT INTO books (title) VALUES ('{title}')"))
            .await;
    }
    match meets {
        Meets::Edits | Meets::Misplaced => {}
        Meets::EarlierRecord => a.run("UPDATE fongo_client_state SET resets = 0").await,
        Meets::NoFingerprint => {
            a.run("UPDATE fongo_client_state SET chain_seq = 0, chain = NULL")
                .await;
        }
        Meets::Recorded | Meets::Refused => {
            let hold = server.hold_if(is_append, false);
            {
                let mut cut = Box::pin(a.sync(&server));
                tokio::select! {
                    _ = &mut cut => panic!("the append was never held"),
                    () = hold.reached() => {}
                }
            }
            server.behave();
            a.run("INSERT INTO books (title) VALUES ('Shirley')").await;
        }
    }
    let answer = match meets {
        Meets::Refused => Some((
            ErrorCode::TooLarge.status(),
            serde_json::to_vec(&ErrorBody::new(ErrorCode::TooLarge)).unwrap(),
        )),
        Meets::Misplaced => Some((200, br#"{"seq":1}"#.to_vec())),
        _ => None,
    };
    if let Some((status, body)) = answer {
        let mut first = true;
        server.respond(move |r| {
            (is_append(r) && std::mem::take(&mut first)).then(|| Response {
                status,
                headers: vec![("content-type".into(), "application/json".into())],
                body: body.clone(),
            })
        });
    }

    let (at_gap, at_request) = match waits {
        Waits::Request(n, handled) => (usize::MAX, Some((n, handled))),
        Waits::Gap(n) => (n, None),
    };
    let (mut park, parked, go) = ParkAt::new(at_gap);
    let hold = at_request.map(|(n, handled)| {
        let mut seen = 0;
        let nth = move |_: &Request| {
            seen += 1;
            seen == n
        };
        server.hold_if(nth, handled)
    });
    let mut old = Box::pin(sync_with(
        &mut a.conn,
        &a.replica,
        &server,
        &a.credentials,
        now,
        &mut park,
    ));
    let waiting = async {
        match &hold {
            Some(hold) => hold.reached().await,
            None => parked.await.unwrap(),
        }
    };
    tokio::select! {
        biased;
        ended = &mut old => {
            assert!(ended.is_ok() || meets == Meets::Misplaced, "{case}: {ended:?}");
            return false;
        }
        () = waiting => {}
    }
    server.behave();

    rebuild(&mut b).await;
    b.run("INSERT INTO books (title, year) VALUES ('Romola', 1863)")
        .await;
    match since {
        Since::Nothing => {}
        Since::Began => {
            let reading = server.hold_if(is_read, false);
            let mut cut = Box::pin(sync(&mut b.conn, &b.replica, &server, &b.credentials, now));
            tokio::select! {
                _ = &mut cut => panic!("the read was never held"),
                () = reading.reached() => {}
            }
        }
        Since::Collected => {
            let (mut park, parked, _go) = Park::new();
            let mut cut = Box::pin(sync_with(
                &mut b.conn,
                &b.replica,
                &server,
                &b.credentials,
                now,
                &mut park,
            ));
            tokio::select! {
                _ = &mut cut => panic!("the sync never parked"),
                _ = parked => {}
            }
        }
    }
    server.behave();
    let (cursor, waiting) = (b.cursor().await, outbox_len(&mut b).await);
    let version = data_version(&mut b).await;

    match &hold {
        Some(hold) => hold.release(),
        None => go.send(()).unwrap(),
    }
    let ended = old.await;
    let written = data_version(&mut b).await != version;
    let after = (b.cursor().await, outbox_len(&mut b).await);

    let again = a.sync(&server).await.unwrap();
    let rest = b.sync(&server).await.unwrap();
    let keys = b.credentials.library().clone();
    assert_no_change_sent_twice(&server, &keys);
    let romola = Value::Text("Romola".into());
    let sent = server.changes(&keys);
    let copies = sent.iter().filter(|c| c.value == romola).count();
    assert_eq!(copies, 1, "{case}: Romola in the log");
    settle(std::slice::from_mut(&mut z), &server).await;
    let rows = b.dump().await;
    for title in ["Middlemarch", "Of 1860", "Of 1861", "Of 1862", "Romola"] {
        let copies = rows.iter().filter(|r| r.contains(title)).count();
        assert_eq!(copies, 1, "{case}: {title} in {rows:#?}");
    }
    assert_converged(&mut [b, z]).await;
    assert!(again.sent > 0 && rest.sent == 0, "{case}");
    assert_eq!(after, (cursor, waiting), "{case}");
    match since {
        // Its next look at the client's tables fails, as they are gone.
        Since::Nothing => assert!(ended.is_err(), "{case}: {ended:?}"),
        Since::Began | Since::Collected => {
            assert!(!written, "{case}");
            assert!(
                matches!(ended, Err(Error::ResolvedMeanwhile)),
                "{case}: {ended:?}"
            );
        }
    }
    true
}

/// How many places in a row, counted from 1, a sync came to wait at.
async fn at_each(waits: impl Fn(usize) -> Waits, since: &[Since], meets: Meets) -> usize {
    for n in 1.. {
        for &since in since {
            if !rebuilt_while_waiting(waits(n), since, meets).await {
                return n - 1;
            }
        }
    }
    unreachable!()
}

/// A page read before the rebuild lands after it: the rebuilt database, which has read nothing,
/// must not take the place in the log that page ends at for its own, or it never reads what came
/// before.
#[tokio::test]
async fn a_page_that_comes_after_a_rebuild_does_not_move_the_rebuilt_cursor() {
    // The capabilities are the first request and the first page the second.
    for handled in [false, true] {
        assert!(
            rebuilt_while_waiting(Waits::Request(2, handled), Since::Began, Meets::Edits).await
        );
    }
}

/// Whichever request of a sync the rebuild comes during, nothing the sync does after it reaches
/// the rebuilt database.
#[tokio::test]
async fn a_rebuild_during_any_request_of_a_sync_is_left_alone_by_it() {
    for handled in [false, true] {
        let since = [Since::Began, Since::Collected];
        let requests = at_each(|n| Waits::Request(n, handled), &since, Meets::Edits).await;
        // The capabilities, two pages and two appends at the least.
        assert!(requests >= 5, "{requests}");
    }
}

/// Nor whichever gap between two of its transactions, in which the application may write.
#[tokio::test]
async fn a_rebuild_between_any_two_transactions_of_a_sync_is_left_alone_by_it() {
    let gaps = at_each(Waits::Gap, &[Since::Began, Since::Collected], Meets::Edits).await;
    assert!(gaps >= 5, "{gaps}");
}

/// Nor where no sync has begun since, so that the client's tables are gone.
#[tokio::test]
async fn a_rebuild_no_sync_has_followed_is_left_alone_by_one_that_began_before() {
    let since = [Since::Nothing];
    let requests = at_each(|n| Waits::Request(n, true), &since, Meets::Edits).await;
    assert!(requests >= 5, "{requests}");
    let gaps = at_each(Waits::Gap, &since, Meets::Edits).await;
    assert!(gaps >= 5, "{gaps}");
}

/// Nor whatever that sync has to do besides: hash the log again, send again an envelope recorded
/// before, seal afresh the edits of one the server refuses, or read back one the server says is
/// where the device has read already.
#[tokio::test]
async fn a_rebuild_is_left_alone_by_a_sync_that_hashes_resends_or_reads_back() {
    for (meets, at_least) in [
        // The capabilities, two pages hashed and those read, and an append.
        (Meets::NoFingerprint, 5),
        // The capabilities, a page for the log's end, and two appends.
        (Meets::Recorded, 4),
        // One append more.
        (Meets::Refused, 5),
        // The capabilities, two pages, the append and the page it is looked for in.
        (Meets::Misplaced, 5),
    ] {
        let since = [Since::Collected];
        let requests = at_each(|n| Waits::Request(n, true), &since, meets).await;
        assert!(requests >= at_least, "{meets:?}: {requests}");
    }
}

/// A database whose record an earlier build made, which began every count of resolved faults at
/// 0, syncs on, and once rebuilt is left alone by a sync that began before.
#[tokio::test]
async fn a_database_of_an_earlier_build_is_left_alone_once_rebuilt() {
    for since in [Since::Began, Since::Collected] {
        for n in 1..=5 {
            assert!(
                rebuilt_while_waiting(Waits::Request(n, true), since, Meets::EarlierRecord).await
            );
        }
    }

    let server = Server::new();
    let made = create_library(&server, now).await.unwrap();
    let joined = join_library(&server, &made.recovery_code(), now)
        .await
        .unwrap();
    let mut peers = [Peer::new(made).await, Peer::new(joined).await];
    write_some(&mut peers[0]).await;
    peers[0].sync(&server).await.unwrap();
    peers[0]
        .run("UPDATE fongo_client_state SET resets = 0")
        .await;
    support::as_layout_eight(&mut peers[0].conn).await;
    peers[0]
        .run("UPDATE books SET year = 1872 WHERE year = 1871")
        .await;
    peers[1]
        .run("INSERT INTO books (title) VALUES ('Emma')")
        .await;
    settle(&mut peers, &server).await;
    assert_eq!(assert_converged(&mut peers).await.len(), 5);
}

/// How many libraries the client's tables in the database at `path` have a record of, as another
/// connection reads them now, or `None` where there are no such tables.
fn records(path: &std::ffi::CStr) -> Option<i64> {
    use libsqlite3_sys as ffi;
    let sql = c"SELECT count(*) FROM fongo_client_state";
    let mut found = None;
    // SAFETY: the connection and the statement are opened, used and closed here alone; a statement
    // that did not prepare is null, which `sqlite3_finalize` takes.
    unsafe {
        let mut conn = std::ptr::null_mut();
        assert_eq!(ffi::sqlite3_open(path.as_ptr(), &mut conn), ffi::SQLITE_OK);
        let mut read = std::ptr::null_mut();
        let none = std::ptr::null_mut();
        match ffi::sqlite3_prepare_v2(conn, sql.as_ptr(), -1, &mut read, none) {
            ffi::SQLITE_OK => {
                assert_eq!(ffi::sqlite3_step(read), ffi::SQLITE_ROW);
                found = Some(ffi::sqlite3_column_int64(read, 0));
            }
            no_table => assert_eq!(no_table, ffi::SQLITE_ERROR),
        }
        ffi::sqlite3_finalize(read);
        assert_eq!(ffi::sqlite3_close(conn), ffi::SQLITE_OK);
    }
    found
}

/// The first sync of a rebuilt database makes the client's tables with its record in them at once.
/// One that began before the rebuild would take tables without it for those of a database moved
/// out of the library, whose application is told never to sync it again.
#[tokio::test]
async fn no_other_connection_sees_the_clients_tables_without_the_librarys_record() {
    let path = scratch("tables-with-their-record").join("x.db");
    let server = Server::new();
    let made = create_library(&server, now).await.unwrap();
    let mut a = Peer::new_at(&path, made).await;
    // So that a commit under way keeps no reader out.
    a.run("PRAGMA journal_mode = WAL").await;
    let path = std::ffi::CString::new(path.to_str().unwrap()).unwrap();
    // What the commit before each left, read as the next begins.
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (reads, of) = (seen.clone(), path.clone());
    a.conn
        .lock_handle()
        .await
        .unwrap()
        .set_commit_hook(move || {
            reads.lock().unwrap().push(records(&of));
            true
        });
    a.sync(&server).await.unwrap();
    a.conn.lock_handle().await.unwrap().remove_commit_hook();
    let mut seen = std::mem::take(&mut *seen.lock().unwrap());
    seen.push(records(&path));
    assert_eq!((seen.first(), seen.last()), (Some(&None), Some(&Some(1))));
    assert!(!seen.contains(&Some(0)), "{seen:?}");
}

/// What takes the place of the database a sync began on, whose record counts as many resolved
/// faults as the one that sync loaded.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Replaced {
    /// A backup made before it read what others sent, and before the edits now being sent.
    Behind,
    /// A backup made once it had read all the log held, and before the edits now being sent.
    Level,
    /// A backup made while an envelope of its edits was recorded as being sent, which this
    /// sync sends again.
    Sending,
    /// A backup as [`Replaced::Level`], where an envelope of the edits made since is in the log,
    /// its answer lost, and this sync finds it there.
    Landed,
    /// What a build that began every count at 0 rebuilt, after such a build had made the first.
    EarlierBuild,
}

/// What the database has done since it was replaced, before that sync goes on.
#[derive(Clone, Copy, Debug)]
enum Meanwhile {
    /// The application collected the edit made since.
    Edited,
    /// A sync began and was cut off before it read the log.
    Began,
    /// A sync read the log, and was cut off before it sent the edit made since.
    Read,
    /// A sync sent the edit made since, and was cut off before the answer came.
    Sent,
}

/// Puts the pages of the database at `backup` in the place of those of the live one, as SQLite's
/// backup interface does, which every connection to it then reads.
async fn restore(peer: &mut Peer, backup: &Path) {
    use libsqlite3_sys as ffi;
    let path = std::ffi::CString::new(backup.to_str().unwrap()).unwrap();
    let mut live = peer.conn.lock_handle().await.unwrap();
    let live = live.as_raw_handle().as_ptr();
    // SAFETY: `live` is an open connection, locked for as long as it is used here; the other is
    // opened and closed here, after the backup that reads it is finished.
    unsafe {
        let mut from = std::ptr::null_mut();
        assert_eq!(ffi::sqlite3_open(path.as_ptr(), &mut from), ffi::SQLITE_OK);
        let main = c"main".as_ptr();
        let copy = ffi::sqlite3_backup_init(live, main, from, main);
        assert!(!copy.is_null());
        assert_eq!(ffi::sqlite3_backup_step(copy, -1), ffi::SQLITE_DONE);
        assert_eq!(ffi::sqlite3_backup_finish(copy), ffi::SQLITE_OK);
        assert_eq!(ffi::sqlite3_close(from), ffi::SQLITE_OK);
    }
}

/// A sync with envelopes to read and edits to send waits at `waits` while the database is
/// `replaced`, a book is added and `meanwhile` happens; then it goes on to its end. The book is
/// sent, once, and the database holds all the log does. Returns what the sync ended with, or
/// `None`, having checked nothing, where it ended before it came to wait.
async fn replaced_while_waiting(
    waits: Waits,
    replaced: Replaced,
    meanwhile: Meanwhile,
) -> Option<Result<SyncReport, Error>> {
    let case = format!("{waits:?}, {replaced:?}, {meanwhile:?}");
    let dir = scratch("replaced-while-waiting");
    let backup = dir.join("backup.db");
    let server = Server::new();
    server.with(|s| s.caps.max_page_batches = Some(2));
    let (mut a, mut b, mut z) = devices(&dir, &server).await;
    for peer in [&mut a, &mut b] {
        peer.run("PRAGMA synchronous = OFF").await;
    }
    write_some(&mut a).await;
    a.sync(&server).await.unwrap();
    if replaced == Replaced::EarlierBuild {
        a.run("UPDATE fongo_client_state SET resets = 0").await;
    }
    if replaced == Replaced::Behind {
        a.back_up(&backup).await;
    }
    for year in 1860..1863 {
        z.run(&format!(
            "INSERT INTO books (title, year) VALUES ('Of {year}', {year})"
        ))
        .await;
        z.sync(&server).await.unwrap();
    }
    if matches!(replaced, Replaced::Level | Replaced::Landed) {
        a.sync(&server).await.unwrap();
        a.back_up(&backup).await;
    }
    for title in ["Emma", "Lodore"] {
        a.run(&format!("INSERT INTO books (title) VALUES ('{title}')"))
            .await;
    }
    if matches!(replaced, Replaced::Sending | Replaced::Landed) {
        let hold = server.hold_if(is_append, replaced == Replaced::Landed);
        {
            let mut cut = Box::pin(a.sync(&server));
            tokio::select! {
                _ = &mut cut => panic!("the append was never held"),
                () = hold.reached() => {}
            }
        }
        server.behave();
        if replaced == Replaced::Sending {
            a.back_up(&backup).await;
        }
    }

    let (at_gap, at_request) = match waits {
        Waits::Request(n, handled) => (usize::MAX, Some((n, handled))),
        Waits::Gap(n) => (n, None),
    };
    let (mut park, parked, go) = ParkAt::new(at_gap);
    let hold = at_request.map(|(n, handled)| {
        let mut seen = 0;
        let nth = move |_: &Request| {
            seen += 1;
            seen == n
        };
        server.hold_if(nth, handled)
    });
    let mut old = Box::pin(sync_with(
        &mut a.conn,
        &a.replica,
        &server,
        &a.credentials,
        now,
        &mut park,
    ));
    let waiting = async {
        match &hold {
            Some(hold) => hold.reached().await,
            None => parked.await.unwrap(),
        }
    };
    tokio::select! {
        biased;
        ended = &mut old => {
            ended.unwrap();
            return None;
        }
        () = waiting => {}
    }
    server.behave();

    if replaced == Replaced::EarlierBuild {
        rebuild(&mut b).await;
    } else {
        restore(&mut b, &backup).await;
    }
    b.run("INSERT INTO books (title, year) VALUES ('Romola', 1863)")
        .await;
    b.replica.collect(&mut b.conn).await.unwrap();
    let cut_at = match meanwhile {
        Meanwhile::Edited => None,
        Meanwhile::Began => Some(server.hold_if(is_read, false)),
        Meanwhile::Read => Some(server.hold_if(is_append, false)),
        Meanwhile::Sent => Some(server.hold_if(is_append, true)),
    };
    if let Some(reached) = &cut_at {
        let mut cut = Box::pin(sync(&mut b.conn, &b.replica, &server, &b.credentials, now));
        tokio::select! {
            ended = &mut cut => panic!("{case}: the sync since was never held: {ended:?}"),
            () = reached.reached() => {}
        }
    }
    if replaced == Replaced::EarlierBuild && cut_at.is_some() {
        b.run("UPDATE fongo_client_state SET resets = 0").await;
    }
    server.behave();

    match &hold {
        Some(hold) => hold.release(),
        None => go.send(()).unwrap(),
    }
    let ended = old.await;

    // On the connection that sync ran on, and then on the other.
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    let keys = b.credentials.library().clone();
    assert_no_change_sent_twice(&server, &keys);
    let romola = Value::Text("Romola".into());
    let sent = server.changes(&keys);
    let copies = sent.iter().filter(|c| c.value == romola).count();
    assert_eq!(copies, 1, "{case}: Romola in the log, after {ended:?}");
    assert_eq!(outbox_len(&mut b).await, 0, "{case}");
    settle(std::slice::from_mut(&mut z), &server).await;
    let rows = b.dump().await;
    for title in ["Middlemarch", "Of 1860", "Of 1861", "Of 1862", "Romola"] {
        let copies = rows.iter().filter(|r| r.contains(title)).count();
        assert_eq!(copies, 1, "{case}: {title} in {rows:#?}");
    }
    assert_eq!(rows, z.dump().await, "{case}: after {ended:?}");
    Some(ended)
}

/// Every request of a sync, held before the server handles it and after, and every gap between
/// its transactions, with the database `replaced` there. Returns how many places that was.
async fn replaced_at_each(replaced: Replaced) -> usize {
    let mut places = 0;
    let since = [
        Meanwhile::Edited,
        Meanwhile::Began,
        Meanwhile::Read,
        Meanwhile::Sent,
    ];
    let waits: [fn(usize) -> Waits; 3] = [
        |n| Waits::Request(n, false),
        |n| Waits::Request(n, true),
        Waits::Gap,
    ];
    for wait in waits {
        'places: for n in 1.. {
            for meanwhile in since {
                if replaced_while_waiting(wait(n), replaced, meanwhile)
                    .await
                    .is_none()
                {
                    break 'places;
                }
            }
            places += 1;
        }
    }
    places
}

/// A backup put in the place of the live database while a sync is under way brings back the count
/// of resolved faults that sync loaded, with an older cursor and older outbox numbers. The answers
/// that come then are of edits and envelopes the restored database never knew: they delete no edit
/// made since, and move the cursor past nothing it has not read.
#[tokio::test]
async fn a_backup_behind_restored_during_a_sync_keeps_its_edits_and_reads_the_whole_log() {
    assert!(replaced_at_each(Replaced::Behind).await >= 15);
}

/// So where the cursor alone would tell nothing, as the backup's is the one the sync began at.
#[tokio::test]
async fn a_level_backup_restored_during_a_sync_keeps_its_edits_and_reads_the_whole_log() {
    assert!(replaced_at_each(Replaced::Level).await >= 9);
}

/// So where that sync reads in the log the envelope whose answer never came: the position it covers
/// is of the outbox it was sealed from, which only its record in the database shows is still there.
#[tokio::test]
async fn an_envelope_found_landed_as_a_backup_is_restored_takes_no_edit_made_since() {
    assert!(replaced_at_each(Replaced::Landed).await >= 5);
}

/// A backup that records the envelope being sent holds the edits it covers, and an answer to that
/// envelope ends it there as in the database it was made of.
#[tokio::test]
async fn a_backup_recording_an_envelope_restored_as_it_is_sent_again_takes_its_answer() {
    // The capabilities, a page for the log's end, and the append, each before and after.
    assert!(replaced_at_each(Replaced::Sending).await >= 6);
    for meanwhile in [Meanwhile::Edited, Meanwhile::Began] {
        let waits = Waits::Request(3, true);
        let ended = replaced_while_waiting(waits, Replaced::Sending, meanwhile).await;
        assert!(matches!(ended, Some(Ok(_))), "{ended:?}");
    }
}

/// A fault a sync finds in the log as the database it began on had read it says nothing of a backup
/// put in its place since, which has read less: it is not stored there, and the backup syncs.
#[tokio::test]
async fn a_fault_found_as_a_backup_is_restored_is_not_stored_in_it() {
    let dir = scratch("fault-in-a-backup");
    let backup = dir.join("backup.db");
    let server = Server::new();
    let (mut a, mut b, mut z) = devices(&dir, &server).await;
    write_some(&mut a).await;
    a.sync(&server).await.unwrap();
    a.back_up(&backup).await;
    for title in ["Emma", "Lodore"] {
        z.run(&format!("INSERT INTO books (title) VALUES ('{title}')"))
            .await;
        z.sync(&server).await.unwrap();
    }
    a.sync(&server).await.unwrap();
    let library = a.credentials.library_id();
    let log = server.log(library);
    server.replace(library, log.len() as u64, log[log.len() - 2].clone());
    let hold = server.hold_if(is_read, true);
    let mut old = Box::pin(a.sync(&server));
    tokio::select! {
        ended = &mut old => panic!("the read was never held: {ended:?}"),
        () = hold.reached() => {}
    }
    restore(&mut b, &backup).await;
    hold.release();
    let ended = old.await;
    assert!(matches!(ended, Err(Error::ResolvedMeanwhile)), "{ended:?}");
    let stored = fongo_sync_client::log_fault(&mut b.conn, library).await;
    assert_eq!(stored.unwrap(), None);
    b.sync(&server).await.unwrap();
}

/// Nor does an answer reach a database an earlier build made and one rebuilt since, both counting
/// from 0.
#[tokio::test]
async fn a_rebuild_by_an_earlier_build_during_a_sync_keeps_its_edits_and_reads_the_whole_log() {
    assert!(replaced_at_each(Replaced::EarlierBuild).await >= 15);
}

/// An envelope one sync is sending, that another sends again and finds refused, is accepted after
/// all. Its changes went back to the outbox at the refusal, with what was written since behind
/// them: the late answer takes nothing out of it, and the next sync sends what still waits.
#[tokio::test]
async fn an_answer_to_an_envelope_another_sync_found_refused_leaves_the_outbox_alone() {
    let dir = scratch("accepted-once-refused");
    let server = Server::new();
    let (mut a, mut b, z) = devices(&dir, &server).await;
    write_some(&mut a).await;
    let hold = server.hold_if(is_append, false);
    let mut old = Box::pin(a.sync(&server));
    tokio::select! {
        _ = &mut old => panic!("the append was never held"),
        () = hold.reached() => {}
    }
    server.behave();
    b.run("INSERT INTO books (title, year) VALUES ('Romola', 1863)")
        .await;
    let mut appends = 0;
    server.respond(move |r| {
        appends += usize::from(is_append(r));
        (is_append(r) && appends == 1).then(|| Response {
            status: ErrorCode::TooLarge.status(),
            headers: vec![("content-type".into(), "application/json".into())],
            body: serde_json::to_vec(&ErrorBody::new(ErrorCode::TooLarge)).unwrap(),
        })
    });
    let mut second = 0;
    let sealed_again = server.hold_if(
        move |r| {
            second += usize::from(is_append(r));
            second == 2
        },
        false,
    );
    {
        let mut cut = Box::pin(b.sync(&server));
        tokio::select! {
            ended = &mut cut => panic!("the second append was never held: {ended:?}"),
            () = sealed_again.reached() => {}
        }
    }
    server.behave();
    let waiting = outbox_len(&mut b).await;
    hold.release();
    let ended = old.await;
    assert!(matches!(ended, Err(Error::ResolvedMeanwhile)), "{ended:?}");
    assert_eq!(outbox_len(&mut b).await, waiting);

    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    assert_eq!(outbox_len(&mut b).await, 0);
    let mut peers = [b, z];
    settle(&mut peers, &server).await;
    let rows = assert_converged(&mut peers).await;
    assert_eq!(rows.iter().filter(|r| r.contains("Romola")).count(), 1);
    assert_eq!(rows.len(), 5);
}

/// [`Park`], keeping its conflicts as `sync` does.
struct ParkKeeping(Park);

impl Apply for ParkKeeping {
    async fn caught_up(
        &mut self,
        conn: &mut SqliteConnection,
        replica: &Replica,
    ) -> Result<Option<Applied>, Error> {
        self.0.caught_up(conn, replica).await
    }

    async fn between(&mut self, conn: &mut SqliteConnection) -> Result<(), Error> {
        self.0.between(conn).await
    }

    fn keeps_conflicts(&self) -> bool {
        true
    }
}

/// Applies as `sync` does, and keeps its conflicts as `sync` does.
struct KeepsConflicts;

impl Apply for KeepsConflicts {
    fn keeps_conflicts(&self) -> bool {
        true
    }
}

/// One sync finds a conflict and waits before sending; meanwhile another on the same database
/// finds a second and fails to send. The first reports both, and no later sync reports either.
#[tokio::test]
async fn a_conflict_kept_by_one_sync_with_is_reported_by_another_running_at_once() {
    let dir = scratch("kept-conflicts-at-once");
    let server = Server::new();
    let (mut a, mut b, mut z) = devices(&dir, &server).await;
    a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.run("INSERT INTO notes (book_id, body) VALUES (1, 'first'), (1, 'second')")
        .await;
    a.sync(&server).await.unwrap();
    z.sync(&server).await.unwrap();
    z.run("UPDATE notes SET body = 'theirs' WHERE body = 'first'")
        .await;
    z.sync(&server).await.unwrap();
    std::thread::sleep(Duration::from_millis(5));
    a.run("UPDATE notes SET body = 'ours'").await;

    let (park, parked, go) = Park::new();
    let mut park = ParkKeeping(park);
    let mut waiting = Box::pin(sync_with(
        &mut a.conn,
        &a.replica,
        &server,
        &a.credentials,
        now,
        &mut park,
    ));
    tokio::select! {
        _ = &mut waiting => panic!("the sync never parked"),
        _ = parked => {}
    }
    z.run("UPDATE notes SET body = 'theirs too' WHERE body = 'second'")
        .await;
    z.sync(&server).await.unwrap();
    server.fail_if(is_append);
    let failed = sync_with(
        &mut b.conn,
        &b.replica,
        &server,
        &b.credentials,
        now,
        &mut KeepsConflicts,
    )
    .await;
    assert!(matches!(failed, Err(Error::Transport(_))), "{failed:?}");
    server.behave();
    go.send(()).unwrap();
    let report = waiting.await.unwrap();
    let mut found: Vec<_> = report
        .applied
        .conflicts
        .iter()
        .map(|c| (c.key.clone(), c.local.clone(), c.remote.clone()))
        .collect();
    found.sort_by(|x, y| x.0.cmp(&y.0));
    assert_eq!(
        found,
        [
            (
                Some("[1]".into()),
                Value::Text("ours".into()),
                Value::Text("theirs".into())
            ),
            (
                Some("[2]".into()),
                Value::Text("ours".into()),
                Value::Text("theirs too".into())
            ),
        ],
        "{report:#?}"
    );
    let report = b.sync(&server).await.unwrap();
    assert!(report.applied.conflicts.is_empty(), "{report:#?}");
    assert_no_change_sent_twice(&server, a.credentials.library());
}

/// Another connection holds the write lock when a sync, having read the server's limit on
/// envelopes, records it in the database: the sync waits for the lock, as its other writes do,
/// rather than failing with the database locked.
#[tokio::test]
async fn a_sync_recording_the_server_limit_waits_for_another_writer() {
    let dir = scratch("limit-waits");
    let path = dir.join("x.db");
    let server = Server::new();
    let made = create_library(&server, now).await.unwrap();
    let mut a = Peer::new_at(&path, made.clone()).await;
    a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    let mut other = Peer::open(&path, made.clone()).await;
    let hold = server.hold_if(|request| request.target == CAPABILITIES_PATH, true);
    let writer = async {
        hold.reached().await;
        other.run("BEGIN IMMEDIATE").await;
        other
            .run("INSERT INTO books (title) VALUES ('Romola')")
            .await;
        hold.release();
        tokio::time::sleep(Duration::from_millis(300)).await;
        other.run("COMMIT").await;
    };
    let (synced, ()) = tokio::join!(a.sync(&server), writer);
    synced.unwrap();
    assert_eq!(
        a.replica.recorded_max_envelope(&mut a.conn).await.unwrap(),
        Some(1 << 20)
    );
}
