#[allow(dead_code)]
mod support;

use std::future::Future;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use fongo_sync_client::protocol::api::{
    BatchPage, CAPABILITIES_PATH, ErrorBody, ErrorCode, Notification, ReadBatches, Route,
    StoredBatch, batches_path, devices_path,
};
use fongo_sync_client::protocol::{
    DeviceId, Envelope, LibraryId, LibraryKeys, SigningKey, generate_signing_key, random_nonce,
    seal,
};
use fongo_sync_client::sqlite::core::{Change, Gid, Hlc, Value};
use fongo_sync_client::sqlite::{Applied, Conflict, Held, HeldReason, Replica};
use fongo_sync_client::{
    Apply, Blocked, Credentials, Error, LogFault, Method, Refusal, Refused, Request, Response,
    Standing, SyncReport, Transport, TransportError, add_device, clock_offset, create_library,
    join_library, log_fault, max_envelope, move_to_library_and_discard, sync, sync_with,
    worth_syncing,
};
use sha2::{Digest, Sha256};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, SqliteConnection};
use support::{
    NOW, Peer, Server, assert_converged, assert_no_change_sent_twice, is_append, now, registry,
    scratch, settle,
};

/// A library made on one device and joined from its recovery code on another.
async fn pair(server: &Server) -> [Peer; 2] {
    let made = create_library(server, now).await.unwrap();
    let code = made.recovery_code();
    let joined = join_library(server, &code, now).await.unwrap();
    assert_eq!(joined.library_id(), made.library_id());
    assert_ne!(joined.device_id(), made.device_id());
    [Peer::new(made).await, Peer::new(joined).await]
}

fn later() {
    std::thread::sleep(std::time::Duration::from_millis(5));
}

#[tokio::test]
async fn a_library_made_on_one_device_is_joined_from_its_recovery_code_and_syncs_both_ways() {
    let server = Server::new();
    let mut peers = pair(&server).await;
    peers[0]
        .run("INSERT INTO books (title, year) VALUES ('Middlemarch', 1871)")
        .await;
    peers[0]
        .run("INSERT INTO notes (book_id, body) VALUES (1, 'slow start')")
        .await;
    let sent = peers[0].sync(&server).await.unwrap();
    assert!(sent.sent > 0);
    assert_eq!(sent.received, 0);

    let got = peers[1].sync(&server).await.unwrap();
    assert_eq!(got.received, sent.sent);
    assert_eq!(got.applied.touched.len(), 2, "{got:#?}");
    assert!(got.refused.is_empty());
    peers[1]
        .run("INSERT INTO settings VALUES ('theme', 'dark')")
        .await;
    peers[1].run("UPDATE books SET year = 1872").await;
    peers[1].sync(&server).await.unwrap();
    let back = peers[0].sync(&server).await.unwrap();
    assert!(back.received > 0);
    assert_eq!(back.head, 2);

    let state = assert_converged(&mut peers).await;
    assert_eq!(state.len(), 3, "{state:#?}");
    assert!(state[0].ends_with("Middlemarch y=1872"), "{state:#?}");
}

#[tokio::test]
async fn two_replicas_converge_through_interleaved_edits() {
    let server = Server::new();
    let mut peers = pair(&server).await;
    peers[0]
        .run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    peers[0].sync(&server).await.unwrap();
    peers[1].sync(&server).await.unwrap();
    for round in 0..4 {
        peers[0]
            .run(&format!("UPDATE books SET year = {}", 1870 + round))
            .await;
        peers[1]
            .run(&format!("UPDATE books SET title = 'title{round}'"))
            .await;
        peers[1]
            .run(&format!(
                "INSERT INTO notes (book_id, body) SELECT id, 'note{round}' FROM books"
            ))
            .await;
        peers[0]
            .run(&format!(
                "INSERT INTO settings VALUES ('k{}', 'v{round}')
                 ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                round % 2
            ))
            .await;
        let (first, second) = peers.split_at_mut(1);
        if round % 2 == 0 {
            first[0].sync(&server).await.unwrap();
            second[0].sync(&server).await.unwrap();
        } else {
            second[0].sync(&server).await.unwrap();
            first[0].sync(&server).await.unwrap();
        }
    }
    settle(&mut peers, &server).await;
    let state = assert_converged(&mut peers).await;
    assert!(state[0].ends_with("title3 y=1873"), "{state:#?}");
    assert_eq!(state.len(), 1 + 4 + 2, "{state:#?}");
}

#[tokio::test]
async fn three_replicas_converge_one_of_them_added_by_another_device() {
    let server = Server::new();
    let [a, b] = pair(&server).await;
    let added = Credentials::for_new_device(a.credentials.library().clone()).unwrap();
    add_device(&server, &a.credentials, &added.device_offer().unwrap(), now)
        .await
        .unwrap();
    let c = Peer::new(added).await;
    let mut peers = [a, b, c];

    for (who, sql) in [
        (0, "INSERT INTO books (title) VALUES ('Middlemarch')"),
        (2, "INSERT INTO books (title) VALUES ('Persuasion')"),
        (1, "INSERT INTO settings VALUES ('theme', 'dark')"),
        (2, "INSERT INTO settings VALUES ('theme', 'light')"),
        (0, "UPDATE books SET year = 1871"),
    ] {
        peers[who].run(sql).await;
        peers[(who + 1) % 3].sync(&server).await.unwrap();
        peers[who].sync(&server).await.unwrap();
    }
    peers[1]
        .run("INSERT INTO notes (book_id, body) SELECT id, 'shared' FROM books")
        .await;
    peers[2]
        .run("DELETE FROM books WHERE title = 'Persuasion'")
        .await;
    settle(&mut peers, &server).await;

    let state = assert_converged(&mut peers).await;
    let books = state.iter().filter(|l| l.starts_with("book ")).count();
    let settings = state.iter().filter(|l| l.starts_with("setting ")).count();
    assert_eq!((books, settings), (1, 1), "{state:#?}");
    assert!(
        state
            .iter()
            .all(|l| !l.starts_with("note ") || l.contains("shared")),
        "{state:#?}"
    );
}

#[tokio::test]
async fn credentials_stored_and_read_back_still_sync() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    a.run("INSERT INTO settings VALUES ('theme', 'dark')").await;
    a.sync(&server).await.unwrap();
    let stored = b.credentials.to_bytes();
    b.credentials = Credentials::from_bytes(&stored[..]).unwrap();
    b.sync(&server).await.unwrap();
    assert_eq!(b.settings().await, ["theme=dark"]);
}

#[tokio::test]
async fn a_new_database_with_old_credentials_takes_back_what_the_device_sent() {
    let server = Server::new();
    let [mut a, _] = pair(&server).await;
    a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.sync(&server).await.unwrap();
    a.sync(&server).await.unwrap();

    let mut again = Peer::new(a.credentials.clone()).await;
    let report = again.sync(&server).await.unwrap();
    assert!(report.received > 0);
    assert!(report.refused.is_empty());
    assert_converged(&mut [a, again]).await;
}

#[tokio::test]
async fn a_database_restored_from_a_backup_takes_back_what_the_device_sent_since() {
    let dir = scratch("restore");
    let backup = dir.join("backup.db");
    let server = Server::new();
    let [made, mut b] = pair(&server).await;
    let mut a = Peer::new_at(&dir.join("live.db"), made.credentials).await;
    a.run("INSERT INTO settings VALUES ('early', 'x')").await;
    a.sync(&server).await.unwrap();
    a.back_up(&backup).await;
    a.run("INSERT INTO settings VALUES ('later', 'x')").await;
    a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.sync(&server).await.unwrap();
    b.run("INSERT INTO settings VALUES ('theirs', 'x')").await;
    b.sync(&server).await.unwrap();

    let mut restored = Peer::open(&backup, a.credentials.clone()).await;
    let node = restored
        .replica
        .inspect(&mut restored.conn)
        .await
        .unwrap()
        .node;
    let report = restored.sync(&server).await.unwrap();
    assert!(report.refused.is_empty(), "{report:#?}");
    let shared: Vec<_> = report
        .applied
        .shared
        .iter()
        .map(|s| (Some(s.node), s.here))
        .collect();
    assert_eq!(shared, [(node, true)], "{report:#?}");
    assert_eq!(
        restored.settings().await,
        ["early=x", "later=x", "theirs=x"]
    );
    let mut peers = [a, b, restored];
    settle(&mut peers, &server).await;
    assert_converged(&mut peers).await;
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn two_databases_sharing_one_set_of_credentials_converge() {
    let server = Server::new();
    let [a, b] = pair(&server).await;
    let twin = Peer::new(a.credentials.clone()).await;
    let mut peers = [a, b, twin];
    for (who, sql) in [
        (0, "INSERT INTO settings VALUES ('one', 'x')"),
        (2, "INSERT INTO settings VALUES ('two', 'x')"),
        (1, "INSERT INTO books (title) VALUES ('Middlemarch')"),
        (2, "UPDATE settings SET value = 'y' WHERE key = 'one'"),
        (0, "INSERT INTO settings VALUES ('three', 'x')"),
    ] {
        peers[who].run(sql).await;
        for at in [who, (who + 2) % 3] {
            let report = peers[at].sync(&server).await.unwrap();
            // Each database has a node of its own, whatever credentials it shares.
            assert!(report.applied.shared.is_empty(), "{report:#?}");
        }
    }
    settle(&mut peers, &server).await;
    let state = assert_converged(&mut peers).await;
    assert_eq!(state.len(), 4, "{state:#?}");
}

fn setting(name: &str, clock: u64) -> Vec<Change> {
    let gid = Gid::derive("settings", &[Value::Text(name.into())]);
    let clock = Hlc {
        wall_ms: clock,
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

fn sealed_by(changes: &[Change], keys: &LibraryKeys, key: &SigningKey) -> Vec<u8> {
    seal(changes, keys, 0, key, random_nonce().unwrap())
}

#[tokio::test]
async fn the_recovery_keys_envelope_is_refused_and_an_unlisted_signer_blocks_the_pull() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    let keys = a.credentials.library().clone();
    let id = keys.id;
    b.run("INSERT INTO settings VALUES ('before', 'x')").await;
    b.sync(&server).await.unwrap();
    server.inject(
        id,
        sealed_by(&setting("recovery", 1), &keys, &keys.recovery_signing_key()),
    );
    let stranger = generate_signing_key().unwrap();
    server.inject(id, sealed_by(&setting("stranger", 1), &keys, &stranger));
    b.run("INSERT INTO settings VALUES ('after', 'x')").await;
    b.sync(&server).await.unwrap();
    a.run("INSERT INTO settings VALUES ('mine', 'x')").await;

    let lists = || server.count(Method::Get, &devices_path(id));
    let listed = lists();
    let report = a.sync(&server).await.unwrap();
    let refused: Vec<(u64, Refusal)> = report.refused.iter().map(|r| (r.seq, r.reason)).collect();
    assert_eq!(refused, [(2, Refusal::RecoveryKey)]);
    let blocked = Some(Blocked {
        seq: 3,
        device: DeviceId::of(&stranger.verifying_key()),
    });
    assert_eq!(report.blocked, blocked);
    // Nothing from the blocked envelope on is applied, but what is before it is, and the
    // outbox still went out.
    assert_eq!(a.settings().await, ["before=x", "mine=x"]);
    assert_eq!(a.cursor().await, 2);
    assert!(report.sent > 0);
    // The unlisted signer made the client fetch the list once more, and only once.
    assert_eq!(lists() - listed, 2);

    let listed = lists();
    let again = a.sync(&server).await.unwrap();
    assert_eq!((again.blocked, again.received), (blocked, 0));
    assert_eq!(a.cursor().await, 2);
    // The first list this sync fetched was for that signer, so it asks for no other.
    assert_eq!(lists() - listed, 1);

    server.register(id, stranger.verifying_key());
    let unblocked = a.sync(&server).await.unwrap();
    assert_eq!(unblocked.blocked, None);
    assert_eq!(
        a.settings().await,
        ["after=x", "before=x", "mine=x", "stranger=stranger"]
    );
    b.sync(&server).await.unwrap();
    assert_converged(&mut [a, b]).await;
}

/// Only the relay vouches for the device list, so a signer's being the recovery key is read from
/// the library's secret, never from the list: a relay that marks a device as a recovery key in
/// some lists and not in others cannot make devices disagree about its envelopes.
#[tokio::test]
async fn a_device_the_relay_marks_as_a_recovery_key_is_still_applied() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    a.run("INSERT INTO settings VALUES ('theme', 'dark')").await;
    a.sync(&server).await.unwrap();
    let key = a.credentials.device().verifying_key();
    server.with(|s| s.marked_recovery = vec![key]);
    let report = b.sync(&server).await.unwrap();
    server.with(|s| s.marked_recovery.clear());
    assert!(report.refused.is_empty(), "{:?}", report.refused);
    assert_eq!(b.settings().await, ["theme=dark"]);
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    assert_converged(&mut [a, b]).await;
}

#[tokio::test]
async fn a_server_that_keeps_leaving_a_device_out_blocks_at_its_envelope_every_time() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    let keys = a.credentials.library().clone();
    let added = Credentials::for_new_device(keys.clone()).unwrap();
    let hidden = added.device().clone();
    add_device(&server, &b.credentials, &added.device_offer().unwrap(), now)
        .await
        .unwrap();
    let mut c = Peer::new(added).await;
    server.with(|s| s.hidden.push(hidden.verifying_key()));
    b.run("INSERT INTO settings VALUES ('b1', 'x')").await;
    b.sync(&server).await.unwrap();
    c.run("INSERT INTO settings VALUES ('c', 'x')").await;
    c.sync(&server).await.unwrap();
    b.run("INSERT INTO settings VALUES ('b2', 'x')").await;
    b.sync(&server).await.unwrap();

    for _ in 0..3 {
        let report = a.sync(&server).await.unwrap();
        assert_eq!(report.blocked.map(|b| b.seq), Some(2));
        assert_eq!(a.settings().await, ["b1=x"]);
        assert_eq!(a.cursor().await, 1);
    }
    server.with(|s| s.hidden.clear());
    let mut peers = [a, b, c];
    settle(&mut peers, &server).await;
    assert_converged(&mut peers).await;
}

/// Lets a new device join and write, and a listed device write after it, each time the client
/// fetches the device list.
struct JoinsWhileListing<'a> {
    server: &'a Server,
    keys: LibraryKeys,
    joiners: Mutex<Vec<SigningKey>>,
    listed: SigningKey,
}

impl Transport for JoinsWhileListing<'_> {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        let listing = request.method == Method::Get && request.target.ends_with("/devices");
        let response = self.server.send(request).await;
        let joiner = listing.then(|| self.joiners.lock().unwrap().pop());
        if let Some(Some(key)) = joiner {
            let id = self.keys.id;
            self.server.register(id, key.verifying_key());
            let name = DeviceId::of(&key.verifying_key()).to_hex();
            let changes = setting(&name, 5);
            self.server
                .inject(id, sealed_by(&changes, &self.keys, &key));
            let changes = setting(&format!("after-{name}"), 5);
            self.server
                .inject(id, sealed_by(&changes, &self.keys, &self.listed));
        }
        response
    }
}

#[tokio::test]
async fn devices_that_join_during_a_sync_are_found_by_that_sync() {
    let server = Server::new();
    server.with(|s| s.caps.max_page_batches = Some(1));
    let [mut a, mut b] = pair(&server).await;
    for n in 0..2 {
        b.run(&format!("INSERT INTO settings VALUES ('b{n}', 'x')"))
            .await;
        b.sync(&server).await.unwrap();
    }
    let keys = a.credentials.library().clone();
    let joining = JoinsWhileListing {
        server: &server,
        keys,
        joiners: Mutex::new(vec![
            generate_signing_key().unwrap(),
            generate_signing_key().unwrap(),
        ]),
        listed: b.credentials.device().clone(),
    };
    let report = sync(&mut a.conn, &a.replica, &joining, &a.credentials, now)
        .await
        .unwrap();
    assert!(report.refused.is_empty(), "{report:#?}");
    assert_eq!(report.blocked, None);
    assert_eq!(a.settings().await.len(), 6);
    b.sync(&server).await.unwrap();
    assert_converged(&mut [a, b]).await;
}

#[tokio::test]
async fn an_envelope_for_another_library_garbage_or_a_forgery_is_skipped_and_counted() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    let keys = a.credentials.library().clone();
    let elsewhere = LibraryKeys::new(LibraryId([7; 16]), [8; 32]);
    server.inject(
        keys.id,
        sealed_by(&setting("elsewhere", 1), &elsewhere, b.credentials.device()),
    );
    // Of the current format: junk of a later one stops the pull.
    server.inject(keys.id, b"\x01not an envelope".to_vec());
    // A listed key whose holder lacks the library secret.
    let forger = generate_signing_key().unwrap();
    server.register(keys.id, forger.verifying_key());
    let wrong_secret = LibraryKeys::new(keys.id, [0; 32]);
    server.inject(
        keys.id,
        sealed_by(&setting("forged", 1), &wrong_secret, &forger),
    );
    b.run("INSERT INTO settings VALUES ('real', 'x')").await;
    b.sync(&server).await.unwrap();

    let report = a.sync(&server).await.unwrap();
    let reasons: Vec<Refusal> = report.refused.iter().map(|r| r.reason).collect();
    assert_eq!(
        reasons,
        [
            Refusal::WrongLibrary,
            Refusal::Malformed,
            Refusal::Undecryptable
        ]
    );
    assert_eq!(report.refused[1].device, None);
    assert_eq!(a.settings().await, ["real=x"]);
    assert_eq!(a.cursor().await, 4);
}

#[tokio::test]
async fn an_envelope_forged_in_this_devices_name_is_refused_and_counted() {
    let server = Server::new();
    let [mut a, _b] = pair(&server).await;
    let keys = a.credentials.library().clone();
    a.run("INSERT INTO settings VALUES ('mine', 'x')").await;
    a.sync(&server).await.unwrap();
    let forger = generate_signing_key().unwrap();
    let mut forged = sealed_by(&setting("forged", 1), &keys, &forger);
    // Format byte, then the library id, then the device id.
    forged[17..33].copy_from_slice(&a.credentials.device_id().0);
    server.inject(keys.id, forged);

    let report = a.sync(&server).await.unwrap();
    let refused: Vec<_> = report
        .refused
        .iter()
        .map(|r| (r.seq, r.device, r.reason))
        .collect();
    assert_eq!(
        refused,
        [(2, Some(a.credentials.device_id()), Refusal::BadSignature)]
    );
    assert_eq!(report.refused_total, 1);
    assert_eq!(a.settings().await, ["mine=x"]);
    assert_eq!(a.cursor().await, 2);
}

/// `b` sends one envelope, which the server serves damaged, and `a` has a row to send.
async fn damaged_for(server: &Server) -> [Peer; 2] {
    let [mut a, mut b] = pair(server).await;
    let id = a.credentials.library_id();
    b.run("INSERT INTO settings VALUES ('theirs', 'x')").await;
    b.sync(server).await.unwrap();
    let mut damaged = server.log(id)[0].clone();
    let last = damaged.len() - 1;
    damaged[last] ^= 1;
    server.replace(id, 1, damaged);
    a.run("INSERT INTO settings VALUES ('mine', 'x')").await;
    [a, b]
}

/// The cursor moves past a damaged envelope, so no later sync reads it: one whose send fails
/// keeps what it refused for the next that returns, whichever way each is made, and that one
/// forgets it.
#[tokio::test]
async fn a_refusal_by_a_sync_whose_send_fails_is_reported_by_the_next_that_succeeds() {
    for with in [false, true] {
        let server = Server::new();
        let [mut a, b] = damaged_for(&server).await;
        server.fail_if(is_append);
        for _ in 0..2 {
            let failed = match with {
                true => sync_keeping(&mut a, &server).await,
                false => a.sync(&server).await,
            };
            assert!(matches!(failed, Err(Error::Transport(_))), "{failed:?}");
            assert_eq!(a.cursor().await, 1);
        }
        server.behave();
        let report = a.sync(&server).await.unwrap();
        let refused: Vec<_> = report
            .refused
            .iter()
            .map(|r| (r.seq, r.device, r.reason))
            .collect();
        let device = b.credentials.device_id();
        assert_eq!(refused, [(1, Some(device), Refusal::BadSignature)]);
        assert_eq!(report.refused_total, 1);
        // Returned once, it is forgotten.
        let report = a.sync(&server).await.unwrap();
        assert_eq!((report.refused.len(), report.refused_total), (0, 0));
    }
}

/// Writes each refusal it is given to a table of the application, and then fails if told to.
struct Noting {
    fails: bool,
}

impl Apply for Noting {
    async fn refused(
        &mut self,
        conn: &mut SqliteConnection,
        refused: &[Refused],
    ) -> Result<(), Error> {
        for one in refused {
            sqlx::query("INSERT INTO missing VALUES (?)")
                .bind(one.seq as i64)
                .execute(&mut *conn)
                .await
                .unwrap();
        }
        match self.fails {
            true => Err(Error::Application("told to".into())),
            false => Ok(()),
        }
    }
}

/// What an application writes of a refusal is committed with the cursor past it or not at all, so
/// it is written once, though the send then fails.
#[tokio::test]
async fn an_application_records_a_refusal_in_the_transaction_that_moves_the_cursor_past_it() {
    let server = Server::new();
    let [mut a, _b] = damaged_for(&server).await;
    a.run("CREATE TABLE missing (seq INTEGER)").await;
    server.fail_if(is_append);
    for (fails, cursor, missing) in [(true, 0, &[][..]), (false, 1, &["1"]), (true, 1, &["1"])] {
        let mut noting = Noting { fails };
        let failed = sync_with(
            &mut a.conn,
            &a.replica,
            &server,
            &a.credentials,
            now,
            &mut noting,
        )
        .await;
        assert!(failed.is_err(), "{failed:?}");
        assert_eq!(a.cursor().await, cursor);
        let noted = a.lines("SELECT CAST(seq AS TEXT) FROM missing").await;
        assert_eq!(noted, missing);
    }
    server.behave();
    assert_eq!(a.sync(&server).await.unwrap().refused_total, 1);
}

#[tokio::test]
async fn a_device_missing_from_a_stale_list_is_found_on_the_one_refresh() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    let added = Credentials::for_new_device(a.credentials.library().clone()).unwrap();
    let offer = added.device_offer().unwrap();
    add_device(&server, &b.credentials, &offer, now)
        .await
        .unwrap();
    let mut c = Peer::new(added).await;
    b.run("INSERT INTO settings VALUES ('theme', 'dark')").await;
    b.sync(&server).await.unwrap();
    c.run("INSERT INTO settings VALUES ('font', 'serif')").await;
    c.sync(&server).await.unwrap();
    // The list fetched for the second device's envelope lacks the third, whose envelope follows.
    server.with(|s| s.stale_devices = true);
    let report = a.sync(&server).await.unwrap();
    assert!(report.refused.is_empty(), "{report:#?}");
    assert_eq!(report.blocked, None);
    assert_eq!(a.settings().await, ["font=serif", "theme=dark"]);
}

/// A device's key follows from its id and a server lists it for good, so a list fetched once
/// answers for every later envelope of the devices on it. Another device's first envelope has the
/// list fetched again, once.
#[tokio::test]
async fn the_device_list_is_fetched_only_for_a_signer_the_last_one_lacks() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    let id = a.credentials.library_id();
    let lists = || server.count(Method::Get, &devices_path(id));
    let requests = || server.with(|s| s.requests.len());

    b.run("INSERT INTO settings VALUES ('theme', 'dark')").await;
    b.sync(&server).await.unwrap();
    let listed = lists();
    a.sync(&server).await.unwrap();
    assert_eq!(lists() - listed, 1);

    b.run("INSERT INTO settings VALUES ('font', 'serif')").await;
    b.sync(&server).await.unwrap();
    let (listed, sent) = (lists(), requests());
    assert!(a.sync(&server).await.unwrap().received > 0);
    assert_eq!(lists() - listed, 0);
    // The capabilities and a page of the log.
    assert_eq!(requests() - sent, 2);

    let added = Credentials::for_new_device(a.credentials.library().clone()).unwrap();
    let offer = added.device_offer().unwrap();
    add_device(&server, &b.credentials, &offer, now)
        .await
        .unwrap();
    let mut c = Peer::new(added).await;
    c.run("INSERT INTO settings VALUES ('size', 'large')").await;
    c.sync(&server).await.unwrap();
    b.run("INSERT INTO settings VALUES ('width', 'wide')").await;
    b.sync(&server).await.unwrap();
    let listed = lists();
    let report = a.sync(&server).await.unwrap();
    assert_eq!((report.blocked, report.refused_total), (None, 0));
    assert_eq!(lists() - listed, 1);
    assert_eq!(
        a.settings().await,
        ["font=serif", "size=large", "theme=dark", "width=wide"]
    );

    // Credentials read back from storage, as after a restart, know no list; the database does.
    restart(&mut a);
    b.run("INSERT INTO settings VALUES ('zoom', 'far')").await;
    b.sync(&server).await.unwrap();
    let (listed, sent) = (lists(), requests());
    assert!(a.sync(&server).await.unwrap().received > 0);
    assert_eq!(lists() - listed, 0);
    assert_eq!(requests() - sent, 2);

    // And it is asked for again for a signer that one lacks, after a restart too.
    let added = Credentials::for_new_device(a.credentials.library().clone()).unwrap();
    let offer = added.device_offer().unwrap();
    add_device(&server, &b.credentials, &offer, now)
        .await
        .unwrap();
    let mut d = Peer::new(added).await;
    d.run("INSERT INTO settings VALUES ('pages', 'two')").await;
    d.sync(&server).await.unwrap();
    for fetched in [1, 0] {
        restart(&mut a);
        let listed = lists();
        assert!(a.sync(&server).await.unwrap().received > 0);
        assert_eq!(lists() - listed, fetched);
        d.run("UPDATE settings SET value = 'one' WHERE key = 'pages'")
            .await;
        d.sync(&server).await.unwrap();
    }
}

/// What a restart leaves `peer`: its credentials as the application stored them, and its database.
fn restart(peer: &mut Peer) {
    peer.credentials = Credentials::from_bytes(&peer.credentials.to_bytes()).unwrap();
}

/// The device lists `peer` asks for, after a restart, to receive what `other` writes now.
async fn lists_after_a_restart(peer: &mut Peer, other: &mut Peer, server: &Server) -> usize {
    static WRITTEN: AtomicUsize = AtomicUsize::new(0);
    let n = WRITTEN.fetch_add(1, Ordering::Relaxed);
    other
        .run(&format!("INSERT INTO settings VALUES ('written {n}', 'x')"))
        .await;
    other.sync(server).await.unwrap();
    restart(peer);
    let path = devices_path(peer.credentials.library_id());
    let listed = server.count(Method::Get, &path);
    let report = peer.sync(server).await.unwrap();
    assert!(report.received > 0, "{report:?}");
    server.count(Method::Get, &path) - listed
}

/// The list kept in the database is of the library and the device it was fetched for: another
/// device's credentials over the same database learn the library's devices themselves, and a
/// database moved to another library keeps nothing of the one it left.
#[tokio::test]
async fn a_kept_device_list_is_forgotten_with_the_device_and_the_library_it_was_for() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    assert_eq!(lists_after_a_restart(&mut a, &mut b, &server).await, 1);
    assert_eq!(lists_after_a_restart(&mut a, &mut b, &server).await, 0);
    let kept = "SELECT hex(library) || ' ' || hex(device) || ' ' || count(*)
                  FROM fongo_client_listed GROUP BY library, device";
    let of = |c: &Credentials| -> [String; 1] {
        let (library, device) = (c.library_id(), c.device_id());
        let hex = |bytes: &[u8]| bytes.iter().map(|b| format!("{b:02X}")).collect::<String>();
        // The two devices and the recovery key.
        [format!("{} {} 3", hex(&library.0), hex(&device.0))]
    };
    assert_eq!(a.lines(kept).await, of(&a.credentials));

    let first = a.credentials.clone();
    a.credentials = join_library(&server, &first.recovery_code(), now)
        .await
        .unwrap();
    assert_eq!(lists_after_a_restart(&mut a, &mut b, &server).await, 1);
    let replaced = a.lines(kept).await;
    assert_eq!(replaced.len(), 1, "{replaced:?}");
    assert!(replaced[0].ends_with(" 4") && replaced != of(&first));
    assert_eq!(lists_after_a_restart(&mut a, &mut b, &server).await, 0);

    let made = create_library(&server, now).await.unwrap();
    for peer in [&mut a, &mut b] {
        let from = peer.credentials.library_id();
        let to = join_library(&server, &made.recovery_code(), now)
            .await
            .unwrap();
        move_to_library_and_discard(&mut peer.conn, &peer.replica, from, to.library_id())
            .await
            .unwrap();
        peer.credentials = to;
    }
    assert_eq!(a.lines(kept).await, [""; 0]);
    assert_eq!(lists_after_a_restart(&mut a, &mut b, &server).await, 1);
    assert_eq!(lists_after_a_restart(&mut a, &mut b, &server).await, 0);
}

/// A list kept in the database, however old, lets in nothing a fetched one would not: the envelope
/// of a signer it lacks waits until the server lists that signer, a forgery in the name of a device
/// it holds is refused, and a removed device's envelope is applied where the server placed it, as
/// by a device that fetches the list. What the row of a damaged database holds in a key's place is
/// passed over, and the list fetched again.
#[tokio::test]
async fn a_device_list_kept_through_a_restart_lets_in_nothing_a_fetched_one_would_not() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    let keys = a.credentials.library().clone();
    assert_eq!(lists_after_a_restart(&mut a, &mut b, &server).await, 1);

    let stranger = generate_signing_key().unwrap();
    server.inject(
        keys.id,
        sealed_by(&setting("stranger", 1), &keys, &stranger),
    );
    for _ in 0..2 {
        restart(&mut a);
        let report = a.sync(&server).await.unwrap();
        let device = DeviceId::of(&stranger.verifying_key());
        assert_eq!(report.blocked, Some(Blocked { seq: 2, device }));
    }
    server.register(keys.id, stranger.verifying_key());
    restart(&mut a);
    assert_eq!(a.sync(&server).await.unwrap().received, 2);

    // Signed by the stranger, naming b.
    let sealed = sealed_by(&setting("forged", 2), &keys, &stranger);
    let mut forged = Envelope::decode(&sealed).unwrap();
    forged.device = b.credentials.device_id();
    server.inject(keys.id, forged.encode());
    restart(&mut a);
    let report = a.sync(&server).await.unwrap();
    let refused: Vec<Refusal> = report.refused.iter().map(|r| r.reason).collect();
    assert_eq!(refused, [Refusal::BadSignature]);

    server.mark_removed(keys.id, b.credentials.device().verifying_key());
    let late = sealed_by(&setting("late", 3), &keys, b.credentials.device());
    server.inject(keys.id, late);
    let mut fetching = Peer::new(
        join_library(&server, &a.credentials.recovery_code(), now)
            .await
            .unwrap(),
    )
    .await;
    restart(&mut a);
    a.sync(&server).await.unwrap();
    fetching.sync(&server).await.unwrap();
    assert!(a.settings().await.contains(&"late=late".to_string()));
    assert_eq!(a.settings().await, fetching.settings().await);

    let path = devices_path(keys.id);
    for damaged in ["x'00'", "zeroblob(32)", "randomblob(32)", "'text'"] {
        // One key's place, and the others gone.
        a.run("DELETE FROM fongo_client_listed WHERE key <> (SELECT min(key) FROM fongo_client_listed)")
            .await;
        a.run(&format!("UPDATE fongo_client_listed SET key = {damaged}"))
            .await;
        fetching
            .run(&format!(
                "INSERT INTO settings VALUES (hex({damaged}), 'x')"
            ))
            .await;
        fetching.sync(&server).await.unwrap();
        restart(&mut a);
        let listed = server.count(Method::Get, &path);
        let report = a.sync(&server).await.unwrap();
        assert_eq!((report.blocked, report.refused_total), (None, 0));
        assert_eq!(server.count(Method::Get, &path) - listed, 1, "{damaged}");
    }
}

/// The server alone keeps a removed device out. What its key signed, before or after, is applied
/// where the server places it in the log, by a device that fetches the list, which marks the key
/// removed, as by one that knows the key already, so that the two hold the same.
#[tokio::test]
async fn a_removed_devices_envelope_is_treated_alike_with_its_key_known_or_fetched() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    let keys = a.credentials.library().clone();
    let added = Credentials::for_new_device(keys.clone()).unwrap();
    let offer = added.device_offer().unwrap();
    add_device(&server, &a.credentials, &offer, now)
        .await
        .unwrap();
    let mut fetching = Peer::new(added).await;
    b.run("INSERT INTO settings VALUES ('theme', 'dark')").await;
    b.sync(&server).await.unwrap();
    a.sync(&server).await.unwrap();

    let removed = b.credentials.device().clone();
    server.mark_removed(keys.id, removed.verifying_key());
    b.run("INSERT INTO settings VALUES ('font', 'serif')").await;
    let refused = b.sync(&server).await;
    assert!(
        matches!(
            refused,
            Err(Error::Server {
                code: ErrorCode::DeviceRemoved,
                ..
            })
        ),
        "{refused:?}"
    );
    a.sync(&server).await.unwrap();
    assert_eq!(a.settings().await, ["theme=dark"]);

    server.inject(keys.id, sealed_by(&setting("late", 5), &keys, &removed));
    for peer in [&mut a, &mut fetching] {
        let report = peer.sync(&server).await.unwrap();
        assert_eq!((report.blocked, report.refused_total), (None, 0));
        assert_eq!(peer.settings().await, ["late=late", "theme=dark"]);
    }
}

/// A known key vouches only for what it signed: an envelope under a known device's id that
/// another key signed is refused.
#[tokio::test]
async fn an_envelope_forged_under_a_known_devices_id_is_refused() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    let keys = a.credentials.library().clone();
    b.run("INSERT INTO settings VALUES ('theme', 'dark')").await;
    b.sync(&server).await.unwrap();
    a.sync(&server).await.unwrap();
    let mut forged = Envelope::decode(&sealed_by(
        &setting("forged", 5),
        &keys,
        &generate_signing_key().unwrap(),
    ))
    .unwrap();
    forged.device = b.credentials.device_id();
    server.inject(keys.id, forged.encode());
    let report = a.sync(&server).await.unwrap();
    let refused: Vec<Refusal> = report.refused.iter().map(|r| r.reason).collect();
    assert_eq!(refused, [Refusal::BadSignature]);
    assert_eq!(a.settings().await, ["theme=dark"]);
}

/// Three envelopes from the second device follow one the first device has already read.
async fn behind(server: &Server) -> [Peer; 2] {
    let [mut a, mut b] = pair(server).await;
    b.run("INSERT INTO settings VALUES ('s0', 'x')").await;
    b.sync(server).await.unwrap();
    a.sync(server).await.unwrap();
    for n in 1..4 {
        b.run(&format!("INSERT INTO settings VALUES ('s{n}', 'x')"))
            .await;
        b.sync(server).await.unwrap();
    }
    assert_eq!(a.cursor().await, 1);
    [a, b]
}

type PageTamper = fn(BatchPage) -> Vec<u8>;

fn swap(mut page: BatchPage) -> Vec<u8> {
    page.batches.swap(0, 1);
    page.encode()
}

fn gap(mut page: BatchPage) -> Vec<u8> {
    page.batches.remove(1);
    page.encode()
}

fn repeat(mut page: BatchPage) -> Vec<u8> {
    let first = page.batches[0].clone();
    page.batches.insert(1, first);
    page.batches.truncate(3);
    page.encode()
}

fn back_past_the_cursor(mut page: BatchPage) -> Vec<u8> {
    let old = StoredBatch {
        seq: 1,
        envelope: page.batches[0].envelope.clone(),
    };
    page.batches.insert(0, old);
    page.batches.truncate(3);
    page.encode()
}

fn empty_but_more(_: BatchPage) -> Vec<u8> {
    BatchPage {
        batches: Vec::new(),
        more: true,
        matched: false,
    }
    .encode()
}

fn garbage(_: BatchPage) -> Vec<u8> {
    b"\x01\x00\xff\xff\xff\xff\x0f".to_vec()
}

#[tokio::test]
async fn a_page_that_does_not_continue_the_log_is_an_error_and_moves_nothing() {
    let tampers: [(&str, PageTamper); 6] = [
        ("reordered", swap),
        ("gapped", gap),
        ("repeated", repeat),
        ("at or below the cursor", back_past_the_cursor),
        ("empty but more", empty_but_more),
        ("garbage", garbage),
    ];
    for (what, tamper) in tampers {
        let server = Server::new();
        let [mut a, mut b] = behind(&server).await;
        server.tamper(tamper);
        let result = a.sync(&server).await;
        assert!(
            matches!(result, Err(Error::MalformedResponse(_))),
            "{what}: {result:?}"
        );
        assert_eq!(a.cursor().await, 1, "{what}");
        assert_eq!(a.settings().await, ["s0=x"], "{what}");

        server.behave();
        a.sync(&server).await.unwrap();
        b.sync(&server).await.unwrap();
        assert_converged(&mut [a, b]).await;
    }
}

#[tokio::test]
async fn a_page_longer_than_asked_for_is_an_error() {
    let server = Server::new();
    let [mut a, _b] = behind(&server).await;
    server.with(|s| s.caps.max_page_batches = Some(2));
    server.tamper(|mut page| {
        page.batches.push(StoredBatch {
            seq: page.batches.last().unwrap().seq + 1,
            envelope: Vec::new(),
        });
        page.encode()
    });
    assert!(matches!(
        a.sync(&server).await,
        Err(Error::MalformedResponse(_))
    ));
    assert_eq!(a.cursor().await, 1);
}

/// The targets of the reads of the log among the requests from number `from` on.
fn reads(server: &Server, from: usize) -> Vec<String> {
    server.with(|s| {
        s.requests[from..]
            .iter()
            .filter(|(m, t)| *m == Method::Get && t.contains("/batches"))
            .map(|(_, t)| t.clone())
            .collect()
    })
}

/// A device names the envelope at its cursor only to a server that states that it compares it, for
/// as long as it does, and only once it has read one. Any other server gets the requests it always
/// did.
#[tokio::test]
async fn the_envelope_held_is_named_only_to_a_server_that_compares_it() {
    let server = Server::new();
    let [mut a, _b] = behind(&server).await;
    let id = a.credentials.library_id();
    let plain = |after: u64| format!("{}?after={after}&limit=4", batches_path(id));
    let from = server.with(|s| s.requests.len());
    a.sync(&server).await.unwrap();
    assert_eq!(reads(&server, from), [plain(0)]);

    let head = server.log(id).len() as u64;
    assert_eq!(a.cursor().await, head);
    let hash: String = Sha256::digest(server.log(id).last().unwrap())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let conditional = format!("{}&have={hash}", plain(head));
    for (offered, expected) in [(true, conditional), (false, plain(head - 1))] {
        server.with(|s| s.caps.read_have = offered);
        let from = server.with(|s| s.requests.len());
        a.sync(&server).await.unwrap();
        assert_eq!(reads(&server, from), [expected]);
    }

    server.with(|s| s.caps.read_have = true);
    let recovery = a.credentials.library().recovery_code();
    let joined = join_library(&server, &recovery, now).await.unwrap();
    let mut new = Peer::new(joined).await;
    let from = server.with(|s| s.requests.len());
    new.sync(&server).await.unwrap();
    assert_eq!(reads(&server, from), [plain(0)]);
}

/// A page that says that the envelope at the cursor matched, where the request named none, is
/// malformed, from a server that offers the comparison as from one that does not.
#[tokio::test]
async fn a_page_that_matched_what_was_not_asked_is_an_error() {
    for offered in [false, true] {
        let server = Server::new();
        server.with(|s| s.caps.read_have = offered);
        let [mut a, _b] = pair(&server).await;
        a.run("INSERT INTO settings VALUES ('a', 'x')").await;
        if !offered {
            // Past the first envelope, where a server that offers it would be asked.
            a.sync(&server).await.unwrap();
        }
        let cursor = a.cursor().await;
        server.tamper(|mut page| {
            page.matched = true;
            page.encode()
        });
        let result = a.sync(&server).await;
        assert!(
            matches!(result, Err(Error::MalformedResponse(_))),
            "offered={offered}: {result:?}"
        );
        assert_eq!(a.cursor().await, cursor);
        server.behave();
        a.sync(&server).await.unwrap();
    }
}

/// An answer that says that the envelope at the cursor matched and sends it all the same, or skips
/// the one after it, is refused as malformed.
#[tokio::test]
async fn a_conditional_read_answered_in_another_form_applies_nothing() {
    let cases: [(&str, PageTamper); 2] = [
        ("sent although it matched", |mut page| {
            let seq = page.batches[0].seq - 1;
            let envelope = page.batches[0].envelope.clone();
            page.batches.insert(0, StoredBatch { seq, envelope });
            page.batches.truncate(3);
            page.encode()
        }),
        ("gapped", |mut page| {
            page.batches.remove(0);
            page.encode()
        }),
    ];
    for (what, tamper) in cases {
        let server = Server::new();
        server.with(|s| s.caps.read_have = true);
        let [mut a, _b] = behind(&server).await;
        server.tamper(tamper);
        let result = a.sync(&server).await;
        assert!(
            matches!(result, Err(Error::MalformedResponse(_))),
            "{what}: {result:?}"
        );
        assert_eq!(a.cursor().await, 1, "{what}");
        assert_eq!(a.settings().await, ["s0=x"], "{what}");
        server.behave();
        a.sync(&server).await.unwrap();
    }
}

/// While a deployment is replaced, one instance may state `read_have` and another, which does not
/// know `have`, answer the read with the page after the cursor. An empty page then says nothing of
/// the log, and envelopes after the cursor do not say that the one at it is there: the device asks
/// again as it asks a server that compares nothing, and only that answer can store a fault.
#[tokio::test]
async fn a_server_that_passes_over_the_envelope_named_costs_one_request_and_stores_no_fault() {
    let server = Server::new();
    let [mut a, b] = behind(&server).await;
    server.with(|s| {
        s.caps.read_have = true;
        s.ignores_have = true;
    });
    let id = a.credentials.library_id();
    let read = |after: u64, have: Option<&Vec<u8>>| {
        let have = have.map(|envelope| Sha256::digest(envelope).into());
        ReadBatches {
            after,
            limit: Some(4),
            have,
        }
        .target(id)
    };

    // Three envelopes follow the one at the cursor, then nothing does.
    for (cursor, received) in [(1, 9), (4, 0)] {
        assert_eq!(a.cursor().await, cursor);
        let from = server.with(|s| s.requests.len());
        let report = a.sync(&server).await.unwrap();
        assert_eq!(report.received, received);
        let held = &server.log(id)[cursor as usize - 1];
        assert_eq!(
            reads(&server, from),
            [read(cursor, Some(held)), read(cursor - 1, None)]
        );
        assert_eq!(a.cursor().await, 4);
        assert_eq!(log_fault(&mut a.conn, id).await.unwrap(), None);
    }
    assert_converged(&mut [a, b]).await;
}

/// What a plain read shows is a fault from such a server as from any other.
#[tokio::test]
async fn a_server_that_passes_over_the_envelope_named_is_still_found_to_have_lost_it() {
    for ignores_have in [false, true] {
        let server = Server::new();
        server.with(|s| s.caps.read_have = true);
        let [mut a, _b] = behind(&server).await;
        let id = a.credentials.library_id();
        a.sync(&server).await.unwrap();
        server.with(|s| s.ignores_have = ignores_have);
        server.roll_back(id, 3);
        let found = a.sync(&server).await;
        let due = LogFault::Behind { cursor: 4 };
        assert!(
            matches!(found, Err(Error::LogFault(fault)) if fault == due),
            "ignores_have={ignores_have}: {found:?}"
        );
        assert_eq!(log_fault(&mut a.conn, id).await.unwrap(), Some(due));

        let server = Server::new();
        server.with(|s| s.caps.read_have = true);
        let [mut a, _b] = behind(&server).await;
        let id = a.credentials.library_id();
        a.sync(&server).await.unwrap();
        server.with(|s| s.ignores_have = ignores_have);
        let other = server.log(id)[0].clone();
        server.replace(id, 4, other);
        let found = a.sync(&server).await;
        let due = LogFault::Rewritten { seq: 4 };
        assert!(
            matches!(found, Err(Error::LogFault(fault)) if fault == due),
            "ignores_have={ignores_have}: {found:?}"
        );
    }
}

/// The limit of the comparison: a server that says that the envelope matched when it did not is
/// taken at its word, as one that sends the bytes the device read before is.
#[tokio::test]
async fn a_server_that_lies_about_a_match_is_believed() {
    let server = Server::new();
    server.with(|s| s.caps.read_have = true);
    let [mut a, _b] = behind(&server).await;
    let id = a.credentials.library_id();
    let other = server.log(id)[1].clone();
    server.replace(id, 1, other);
    server.tamper(|mut page| {
        page.batches.remove(0);
        page.matched = true;
        page.encode()
    });
    let report = a.sync(&server).await.unwrap();
    assert!(report.received > 0);
    assert_eq!(a.cursor().await, server.log(id).len() as u64);
}

/// A link that carries no page of more than `at_most` envelopes in the time a request has, noting
/// the size of each page asked for.
struct SlowLink<'a> {
    server: &'a Server,
    at_most: usize,
    asked: Mutex<Vec<u32>>,
}

impl Transport for SlowLink<'_> {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        if let (Method::Get, Some((Route::Batches(_), Some(query)))) =
            (request.method, Route::parse(&request.target))
        {
            let read = ReadBatches::parse_query(query).unwrap();
            self.asked.lock().unwrap().push(read.limit.unwrap());
            let response = self.server.send(request).await?;
            let page = BatchPage::decode(&response.body).unwrap();
            if page.batches.len() > self.at_most {
                return Err(TransportError::too_slow("timed out"));
            }
            return Ok(response);
        }
        self.server.send(request).await
    }
}

/// A page too large for the link is asked for again at half the size, down to a single envelope,
/// and the rest of the sync keeps to the size that arrived.
#[tokio::test]
async fn a_page_too_slow_to_arrive_is_asked_for_again_smaller() {
    let server = Server::new();
    server.with(|s| s.caps.max_page_batches = None);
    let [mut a, mut b] = pair(&server).await;
    for n in 0..20 {
        a.run(&format!("INSERT INTO settings VALUES ('k{n}', 'x')"))
            .await;
        a.sync(&server).await.unwrap();
    }
    let link = |at_most| SlowLink {
        server: &server,
        at_most,
        asked: Mutex::default(),
    };

    // Not even one envelope arrives: the sync fails once it has asked for one.
    let none = link(0);
    let error = sync(&mut b.conn, &b.replica, &none, &b.credentials, now).await;
    assert!(matches!(error, Err(Error::Transport(_))), "{error:?}");
    let asked = none.asked.into_inner().unwrap();
    assert_eq!(asked, [256, 128, 64, 32, 16, 8, 4, 2, 1]);

    let slow = link(9);
    let report = sync(&mut b.conn, &b.replica, &slow, &b.credentials, now)
        .await
        .unwrap();
    assert_eq!((report.head, report.more), (20, false));
    let asked = slow.asked.into_inner().unwrap();
    assert_eq!(asked, [256, 128, 64, 32, 16, 8, 8, 8]);
    assert_converged(&mut [a, b]).await;
}

/// The look for an unanswered append past where the pull stops asks for smaller pages too, and
/// reads as many envelopes in all, so that one that landed is found rather than sent again.
#[tokio::test]
async fn an_unanswered_append_is_found_past_a_stop_over_a_link_too_slow_for_one_page() {
    let server = Server::new();
    let [mut a, _] = pair(&server).await;
    let keys = a.credentials.library().clone();
    let writer = generate_signing_key().unwrap();
    server.register(keys.id, writer.verifying_key());
    let later = LibraryKeys::new(keys.id, [0x77; 32]);
    let nonce = || random_nonce().unwrap();
    server.inject(keys.id, seal(&[], &later, 1, &writer, nonce()));
    assert!(a.sync(&server).await.unwrap().newer.is_some());

    for _ in 0..3 {
        server.inject(keys.id, seal(&[], &keys, 0, &writer, nonce()));
    }
    a.run("INSERT INTO settings VALUES ('theme', 'dark')").await;
    server.lose_if(is_append);
    a.sync(&server).await.unwrap_err();
    server.behave();
    server.with(|s| s.store_again = true);
    assert_eq!(server.log(keys.id).len(), 5);

    let slow = SlowLink {
        server: &server,
        at_most: 2,
        asked: Mutex::default(),
    };
    let report = sync(&mut a.conn, &a.replica, &slow, &a.credentials, now)
        .await
        .unwrap();
    assert!(report.newer.is_some() && report.sent > 0, "{report:?}");
    assert_eq!(slow.asked.into_inner().unwrap(), [1, 4, 2, 2]);
    assert_eq!(server.log(keys.id).len(), 5);
}

/// Two devices stopped at an envelope of a device no list names, then `others` envelopes of the
/// second device, then the first device's setting, whose append was never answered. The key
/// returned lets both read on once it is registered.
async fn unanswered_past_a_stop(server: &Server, others: usize) -> ([Peer; 2], SigningKey) {
    let [mut a, mut b] = pair(server).await;
    let keys = a.credentials.library().clone();
    let unlisted = generate_signing_key().unwrap();
    server.inject(
        keys.id,
        seal(&[], &keys, 0, &unlisted, random_nonce().unwrap()),
    );
    assert!(a.sync(server).await.unwrap().blocked.is_some());
    for n in 0..others {
        b.run(&format!("INSERT INTO settings VALUES ('b{n}', 'x')"))
            .await;
        b.sync(server).await.unwrap();
    }
    a.run("INSERT INTO settings VALUES ('theme', 'dark')").await;
    server.lose_if(is_append);
    assert!(matches!(a.sync(server).await, Err(Error::Transport(_))));
    server.behave();
    assert_eq!(server.log(keys.id).len(), others + 2);
    ([a, b], unlisted)
}

/// A device stopped before its unanswered envelope cannot tell by a read that the server lost the
/// bytes: the look for it is refused where it comes to them. They are sent again, since no other
/// device has them and none could read on past them.
#[tokio::test]
async fn an_unanswered_envelope_past_a_stop_is_sent_again_where_the_server_lost_its_bytes() {
    for others in [0, 1, 3] {
        let server = Server::new();
        let ([mut a, b], unlisted) = unanswered_past_a_stop(&server, others).await;
        let keys = a.credentials.library().clone();
        server.lose_body(keys.id, others as u64 + 2);

        let report = a.sync(&server).await;
        assert!(
            server.with(|s| s.lost.is_empty()),
            "others={others}: the bytes were not sent again: {report:?}"
        );
        let report = report.unwrap();
        assert!(report.blocked.is_some() && report.sent > 0, "{report:?}");
        assert_eq!(server.log(keys.id).len(), others + 2);
        assert_eq!(log_fault(&mut a.conn, keys.id).await.unwrap(), None);

        server.register(keys.id, unlisted.verifying_key());
        let mut peers = [a, b];
        settle(&mut peers, &server).await;
        assert_eq!(assert_converged(&mut peers).await.len(), others + 1);
        assert_no_change_sent_twice(&server, &keys);
    }
}

/// A server that only failed for a moment holds the envelope, and one that stores copies gains a
/// second from the look it failed. It gains no more, and the copy changes nothing on any device.
#[tokio::test]
async fn a_look_past_a_stop_that_fails_for_a_moment_leaves_at_most_one_copy() {
    let server = Server::new();
    let ([mut a, b], unlisted) = unanswered_past_a_stop(&server, 1).await;
    let keys = a.credentials.library().clone();
    server.with(|s| s.store_again = true);
    server.respond(|r| {
        let internal = serde_json::to_vec(&ErrorBody::new(ErrorCode::Internal)).unwrap();
        answer_if(r.target.contains("after=1"), 500, &internal)
    });
    assert!(a.sync(&server).await.unwrap().sent > 0);
    server.behave();
    server.with(|s| s.store_again = true);
    for _ in 0..3 {
        assert_eq!(a.sync(&server).await.unwrap().sent, 0);
    }
    assert_eq!(server.log(keys.id).len(), 4);

    server.register(keys.id, unlisted.verifying_key());
    let mut peers = [a, b];
    for peer in &mut peers {
        let report = peer.sync(&server).await.unwrap();
        assert_eq!(report.applied.conflicts, [], "{report:?}");
    }
    settle(&mut peers, &server).await;
    assert_eq!(assert_converged(&mut peers).await.len(), 2);
    assert_eq!(server.log(keys.id).len(), 4);
}

/// Answers every page read with one envelope that is not an envelope, and says more follow.
struct EndlessJunk<'a> {
    server: &'a Server,
}

impl Transport for EndlessJunk<'_> {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        if let (Method::Get, Some((Route::Batches(_), Some(query)))) =
            (request.method, Route::parse(&request.target))
        {
            let read = ReadBatches::parse_query(query).unwrap();
            let page = BatchPage {
                batches: vec![StoredBatch {
                    seq: read.after + 1,
                    envelope: vec![0; 64],
                }],
                more: true,
                matched: false,
            };
            return Ok(Response {
                status: 200,
                headers: Vec::new(),
                body: page.encode(),
            });
        }
        self.server.send(request).await
    }
}

#[tokio::test]
async fn endless_junk_pages_end_the_call_with_progress_kept_and_more_reported() {
    let server = Server::new();
    let [mut a, _] = pair(&server).await;
    let junk = EndlessJunk { server: &server };
    let mut cursor = 0;
    for _ in 0..2 {
        let report = sync(&mut a.conn, &a.replica, &junk, &a.credentials, now)
            .await
            .unwrap();
        assert!(report.more);
        assert!(report.refused_total > 100);
        assert_eq!(report.refused.len(), 100);
        assert!(
            report
                .refused
                .iter()
                .all(|r| r.reason == Refusal::Malformed)
        );
        assert_eq!(a.cursor().await, cursor + report.refused_total as u64);
        cursor = a.cursor().await;
    }
    // The server then places this device's append at 1, a position it served other bytes at.
    a.run("INSERT INTO settings VALUES ('mine', 'x')").await;
    let found = sync(&mut a.conn, &a.replica, &junk, &a.credentials, now).await;
    assert!(
        matches!(
            found,
            Err(Error::LogFault(LogFault::Reused { seq: 1, furthest })) if furthest > cursor
        ),
        "{found:?}"
    );
    assert_eq!(server.log(a.credentials.library_id()).len(), 1);
}

#[tokio::test]
async fn pages_read_before_a_failure_stay_applied() {
    let server = Server::new();
    server.with(|s| s.caps.max_page_batches = Some(1));
    let [mut a, mut b] = pair(&server).await;
    for n in 0..3 {
        b.run(&format!("INSERT INTO settings VALUES ('b{n}', 'x')"))
            .await;
        b.sync(&server).await.unwrap();
    }
    // Capabilities, the first page, the device list, the second page, then the third fails.
    server.fail_at(5);
    assert!(matches!(a.sync(&server).await, Err(Error::Transport(_))));
    assert_eq!(a.cursor().await, 2);
    assert_eq!(a.settings().await, ["b0=x", "b1=x"]);
    server.behave();
    a.sync(&server).await.unwrap();
    assert_converged(&mut [a, b]).await;
}

/// The pages a server sends of a log, each as the lengths of its envelopes, from `tamper`.
type Pages = std::sync::Arc<Mutex<Vec<(Vec<u64>, bool)>>>;

/// A server may end a page by its bytes, anywhere in the log: before an envelope that does not fit in
/// what is left, after one that fits to the byte, and around one longer than a page may be, which
/// comes alone, also where it is the one at the cursor. A device that starts from any position, with
/// an edit of its own, reads all of it in order and sends its edit once, though any request fails or
/// loses its answer.
#[tokio::test]
async fn a_log_in_pages_cut_by_bytes_is_read_whole_though_any_request_fails() {
    let (mut cuts, mut alone, mut exact) = (0, 0, 0);
    for read_have in [false, true] {
        let server = Server::new();
        server.with(|s| {
            s.caps.max_page_batches = None;
            s.caps.read_have = read_have;
        });
        let [mut b, a] = pair(&server).await;
        let id = b.credentials.library_id();
        let lens = [10, 4_000, 10, 600, 9_000, 10, 10];
        for (n, len) in lens.into_iter().enumerate() {
            let value = "x".repeat(len);
            b.run(&format!("INSERT INTO settings VALUES ('k{n}', '{value}')"))
                .await;
            b.sync(&server).await.unwrap();
        }
        let sizes: Vec<u64> = server.log(id).iter().map(|e| e.len() as u64).collect();
        assert_eq!(sizes.len(), lens.len());
        let whole = server.snapshot();
        let mut all = b.settings().await;
        all.push("mine=x".into());

        let two = sizes[0] + sizes[1];
        for most in [1, two - 1, two, sizes[4]] {
            server.with(|s| s.caps.max_page_bytes = Some(most));
            // At the start, before the longest envelope and with that one at the cursor.
            for from in [0, 4, 5] {
                for lose in [false, true] {
                    // Every cut once two envelopes fit to the byte, and once the longest does.
                    let cuts_at = if most == two || most == sizes[4] {
                        usize::MAX
                    } else {
                        1
                    };
                    for cut in 0..cuts_at {
                        let case = format!("{most} from {from}, {cut}, {lose}, {read_have}");
                        let mut a = Peer::new(a.credentials.clone()).await;
                        server.roll_back(id, from);
                        while a.cursor().await < from as u64 {
                            a.sync(&server).await.unwrap();
                        }
                        server.restore(&whole);
                        a.run("INSERT INTO settings VALUES ('mine', 'x')").await;

                        let pages = Pages::default();
                        let sent = pages.clone();
                        server.tamper(move |page| {
                            let sizes = page.batches.iter().map(|b| b.envelope.len() as u64);
                            sent.lock().unwrap().push((sizes.collect(), page.more));
                            page.encode()
                        });
                        // The run numbered 0 is not cut.
                        let at = if cut == 0 { usize::MAX } else { cut };
                        if lose {
                            server.lose_at(at);
                        } else {
                            server.fail_at(at);
                        }
                        let first = a.sync(&server).await;
                        let asked = server.with(|s| s.counted);
                        server.behave();
                        if cut > asked {
                            break;
                        }
                        cuts += usize::from(cut > 0);
                        assert_eq!(first.is_ok(), cut == 0, "{case}: {first:?}");
                        // What was read is the start of the log, with no gap.
                        let read = a.cursor().await as usize;
                        assert!(read >= from, "{case}");
                        let held = a.settings().await;
                        assert_eq!(held[..read], all[..read], "{case}");

                        for _ in 0..3 {
                            let report = a.sync(&server).await.unwrap();
                            assert!(report.refused.is_empty(), "{case}: {report:?}");
                        }
                        assert_eq!(a.settings().await, all, "{case}");
                        assert_eq!(a.cursor().await, lens.len() as u64 + 1, "{case}");
                        assert_eq!(server.log(id).len(), lens.len() + 1, "{case}");
                        assert_no_change_sent_twice(&server, b.credentials.library());

                        for (sizes, more) in pages.lock().unwrap().iter() {
                            let bytes: u64 = sizes.iter().sum();
                            assert!(sizes.len() <= 1 || bytes <= most, "{case}: {sizes:?}");
                            assert!(!more || !sizes.is_empty(), "{case}");
                            alone += usize::from(sizes.len() == 1 && bytes > most);
                            exact += usize::from(sizes.len() == 2 && bytes == most);
                        }
                    }
                }
            }
        }
    }
    assert!(
        cuts > 100 && alone > 0 && exact > 0,
        "{cuts}, {alone}, {exact}"
    );
}

type Respond = fn(&fongo_sync_client::Request) -> Option<Response>;

fn answer_if(when: bool, status: u16, body: &[u8]) -> Option<Response> {
    when.then(|| Response {
        status,
        headers: Vec::new(),
        body: body.to_vec(),
    })
}

#[tokio::test]
async fn garbage_and_refusals_from_the_server_are_typed_errors() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    b.run("INSERT INTO settings VALUES ('theme', 'dark')").await;
    b.sync(&server).await.unwrap();
    a.run("INSERT INTO settings VALUES ('font', 'serif')").await;

    let cases: [(&str, Respond); 5] = [
        ("garbage capabilities", |r| {
            answer_if(r.target.ends_with("capabilities"), 200, b"{")
        }),
        ("garbage device list", |r| {
            answer_if(r.target.ends_with("/devices"), 200, b"[]")
        }),
        ("garbage append answer", |r| {
            answer_if(r.method == Method::Post, 200, br#"{"seq":"one"}"#)
        }),
        ("append at sequence zero", |r| {
            answer_if(r.method == Method::Post, 200, br#"{"seq":0}"#)
        }),
        ("an html error page", |r| {
            answer_if(r.target.contains("/batches?"), 502, b"<html>")
        }),
    ];
    for (what, respond) in cases {
        server.respond(respond);
        let result = a.sync(&server).await;
        match what {
            "an html error page" => assert!(
                matches!(
                    result,
                    Err(Error::Server {
                        status: 502,
                        code: ErrorCode::Unknown
                    })
                ),
                "{what}: {result:?}"
            ),
            _ => assert!(
                matches!(result, Err(Error::MalformedResponse(_))),
                "{what}: {result:?}"
            ),
        }
        server.behave();
    }
    server.respond(|r| {
        let full = serde_json::to_vec(&ErrorBody::new(ErrorCode::LibraryFull)).unwrap();
        answer_if(r.method == Method::Post, 507, &full)
    });
    assert!(matches!(
        a.sync(&server).await,
        Err(Error::Server {
            status: 507,
            code: ErrorCode::LibraryFull
        })
    ));
    server.behave();
    settle(&mut [a, b], &server).await;
}

/// An error body a later version of the protocol writes is a refusal, never a malformed answer:
/// read by its code where this client knows it, otherwise by its fallback where it knows that,
/// otherwise as a refusal it does not know, whatever other fields the body holds.
#[tokio::test]
async fn an_error_body_from_a_later_version_is_read_by_its_fallback() {
    let server = Server::new();
    let [mut a, b] = pair(&server).await;
    a.run("INSERT INTO settings VALUES ('font', 'serif')").await;
    let cases: [(&str, u16, ErrorCode, Option<Standing>); 9] = [
        (
            r#"{"code":"not_entitled","message":null}"#,
            402,
            ErrorCode::NotEntitled,
            Some(Standing::NotEntitled),
        ),
        (
            r#"{"code":"library_lapsed","message":3,"fallback":7}"#,
            402,
            ErrorCode::LibraryLapsed,
            Some(Standing::LibraryLapsed),
        ),
        (
            r#"{"code":7,"message":"m","fallback":"library_not_found"}"#,
            404,
            ErrorCode::LibraryNotFound,
            Some(Standing::NoSuchLibrary),
        ),
        (r#"{"message":null}"#, 500, ErrorCode::Unknown, None),
        (
            r#"{"code":"library_frozen","message":"m","fallback":"not_entitled","detail":{"until":3}}"#,
            451,
            ErrorCode::NotEntitled,
            Some(Standing::NotEntitled),
        ),
        (
            r#"{"code":"library_frozen","message":"m","detail":{"until":3}}"#,
            451,
            ErrorCode::Unknown,
            None,
        ),
        (
            r#"{"code":"library_frozen","fallback":"library_thawing"}"#,
            451,
            ErrorCode::Unknown,
            None,
        ),
        (
            r#"{"code":"library_lapsed","message":"m","fallback":"not_entitled"}"#,
            402,
            ErrorCode::LibraryLapsed,
            Some(Standing::LibraryLapsed),
        ),
        (
            r#"{"code":"library_deleted","message":"m","fallback":"library_not_found","since":7}"#,
            410,
            ErrorCode::LibraryDeleted,
            Some(Standing::LibraryDeleted),
        ),
    ];
    for (body, status, code, standing) in cases {
        server.respond(move |r| answer_if(r.method == Method::Post, status, body.as_bytes()));
        let error = a.sync(&server).await.unwrap_err();
        assert!(
            matches!(error, Error::Server { status: s, code: c } if s == status && c == code),
            "{body}: {error:?}"
        );
        assert_eq!(error.standing(), standing, "{body}");
        server.behave();
    }
    settle(&mut [a, b], &server).await;
}

/// A server over a temporary limit fails the sync with an error that reads as temporary and as no
/// standing; nothing is lost, as the outbox stays and the next sync sends it. Any refusal of a read
/// or an append already failed the sync; this pins how the error reads.
#[tokio::test]
async fn a_rate_limited_sync_fails_as_temporary_and_the_next_sends_everything() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    a.run("INSERT INTO settings VALUES ('font', 'serif')").await;
    let stated = serde_json::to_vec(&ErrorBody::new(ErrorCode::RateLimited)).unwrap();
    // A gateway before the server answers its own limit in a body that is not the protocol's.
    let bodies = [&stated[..], b"<h1>Too many requests</h1>", b"", b"{}"];
    let limits = [is_append as fn(&Request) -> bool, |r| {
        r.method == Method::Get
    }];
    for (limited, body) in limits.iter().flat_map(|l| bodies.map(|b| (*l, b.to_vec()))) {
        server.respond(move |r| answer_if(limited(r), 429, &body));
        let error = a.sync(&server).await.unwrap_err();
        assert!(
            matches!(
                error,
                Error::Server {
                    status: 429,
                    code: ErrorCode::RateLimited
                }
            ),
            "{error:?}"
        );
        assert!(error.is_temporary());
        assert_eq!(error.standing(), None);
        server.behave();
    }
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    assert_eq!(b.settings().await, ["font=serif"]);
    settle(&mut [a, b], &server).await;
}

#[tokio::test]
async fn a_server_speaking_a_newer_protocol_or_a_wrong_clock_is_named() {
    let server = Server::new();
    let [mut a, _] = pair(&server).await;
    server.with(|s| s.caps.protocol_version += 1);
    assert!(matches!(
        a.sync(&server).await,
        Err(Error::NewerProtocol {
            server: 2,
            client: 1
        })
    ));
    assert!(matches!(
        create_library(&server, now).await,
        Err(Error::NewerProtocol { .. })
    ));
    server.with(|s| s.caps.protocol_version -= 1);

    // A server that also serves later versions serves this client; one that serves only later
    // ones, or none this client speaks and an older one, does not.
    server.with(|s| (s.caps.protocol_version, s.caps.protocol_versions) = (3, vec![1, 2, 3]));
    a.sync(&server).await.unwrap();
    server.with(|s| s.caps.protocol_versions = vec![2, 3]);
    assert!(matches!(
        a.sync(&server).await,
        Err(Error::NewerProtocol {
            server: 3,
            client: 1
        })
    ));
    server.with(|s| s.caps.protocol_versions = vec![0, 3]);
    assert!(matches!(
        a.sync(&server).await,
        Err(Error::MalformedResponse(_))
    ));
    server.with(|s| (s.caps.protocol_version, s.caps.protocol_versions) = (1, vec![2]));
    assert!(matches!(
        a.sync(&server).await,
        Err(Error::MalformedResponse(_))
    ));
    server.with(|s| (s.caps.protocol_version, s.caps.protocol_versions) = (1, Vec::new()));
    // A list written as `null`, as some encoders write an empty one, names the newest alone.
    server.respond(|r| {
        let caps = r#"{"protocol_version":1,"protocol_versions":null,"blobs":true,"notifications":false,"skew_secs":300}"#;
        answer_if(r.target == CAPABILITIES_PATH, 200, caps.as_bytes())
    });
    a.sync(&server).await.unwrap();
    server.behave();

    server.with(|s| s.now += 3600);
    assert!(matches!(a.sync(&server).await, Err(Error::ClockSkew)));
    server.with(|s| s.now -= 3600);
    a.sync(&server).await.unwrap();
}

/// Each sync reports this device's clock less the server's, read from the `Date` header of its
/// first answer, and `clock_offset` reads it without a sync, as where the clock is too far off for
/// any signed request to pass; an answer without the header reports none.
#[tokio::test]
async fn a_sync_reports_how_far_this_clock_is_from_the_servers() {
    let server = Server::new();
    let [mut a, _] = pair(&server).await;
    assert_eq!(a.sync(&server).await.unwrap().clock_offset, Some(0));
    server.advance(120);
    assert_eq!(a.sync(&server).await.unwrap().clock_offset, Some(-120));
    server.advance(3600);
    assert!(matches!(a.sync(&server).await, Err(Error::ClockSkew)));
    assert_eq!(clock_offset(&server, now).await.unwrap(), Some(-3720));
    assert_eq!(
        clock_offset(&server, || NOW + 3720 + 5).await.unwrap(),
        Some(5)
    );
    // A date header that does not read, here for its weekday, is passed over for one that does.
    let caps = server.with(|s| serde_json::to_vec(&s.caps).unwrap());
    server.respond(move |r| {
        (r.target == CAPABILITIES_PATH).then(|| Response {
            status: 200,
            headers: vec![
                ("date".into(), "Mon, 06 Nov 1994 08:49:37 GMT".into()),
                ("Date".into(), support::http_date(NOW + 3713)),
            ],
            body: caps.clone(),
        })
    });
    assert_eq!(clock_offset(&server, now).await.unwrap(), Some(-3713));
    server.behave();
    server.with(|s| s.dates = false);
    assert_eq!(clock_offset(&server, now).await.unwrap(), None);
    server.with(|s| s.now = NOW);
    assert_eq!(a.sync(&server).await.unwrap().clock_offset, None);
}

/// A sync reports the change it received stamped furthest ahead of this device's clock, with the
/// device that sent it; a change stamped behind this device's clock reports none.
#[tokio::test]
async fn a_sync_reports_a_change_stamped_ahead_of_this_clock() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    let real = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    // The replica stamps a's edit by real time; b reads it on a clock an hour behind.
    a.run("INSERT INTO settings VALUES ('theme', 'dark')").await;
    a.sync(&server).await.unwrap();
    let behind = real - 3600;
    server.with(|s| s.now = behind);
    let report = sync(&mut b.conn, &b.replica, &server, &b.credentials, || behind)
        .await
        .unwrap();
    let ahead = report.ahead.expect("a change ahead");
    assert_eq!(ahead.device, a.credentials.device_id());
    assert!(
        (3_600_000..3_600_000 + 300_000).contains(&ahead.by_ms),
        "{ahead:?}"
    );
    assert_eq!(report.clock_offset, Some(0));

    a.run("INSERT INTO settings VALUES ('font', 'serif')").await;
    server.with(|s| s.now = NOW);
    a.sync(&server).await.unwrap();
    let later = real + 600;
    server.with(|s| s.now = later);
    let report = sync(&mut b.conn, &b.replica, &server, &b.credentials, || later)
        .await
        .unwrap();
    assert!(report.received > 0);
    assert_eq!(report.ahead, None);
    assert_eq!(b.settings().await, ["font=serif", "theme=dark"]);
}

/// A write the application stamped far ahead of the clock, to a field dated by its stamp, is dated
/// a day past the time the device that collected it read, and reported as a change stamped ahead
/// is, with the device that sent it; applying it leaves this device's clock where it was, so its
/// own next edit is dated by its clock.
#[tokio::test]
async fn a_sync_reports_a_write_stamped_far_ahead_and_keeps_its_clock() {
    use fongo_sync_client::sqlite::core::Strategy;
    use fongo_sync_client::sqlite::{Collection, Registry};
    let stamped = || {
        Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field("title")
                .field("year"),
            Collection::minted("notes", "notes", "id")
                .owner("book_id", "books")
                .field_reporting_conflicts("body"),
            Collection::natural("settings", "settings", &["key"])
                .field("key")
                .field("value"),
            Collection::natural("choices", "choices", &["provider"])
                .field("provider")
                .field_stamped("enabled", "at")
                .field_with("at", Strategy::Max),
        ])
        .unwrap()
    };
    let table =
        ["CREATE TABLE choices (provider TEXT NOT NULL PRIMARY KEY, enabled INTEGER, at INTEGER)"];
    let server = Server::new();
    let made = create_library(&server, now).await.unwrap();
    let joined = join_library(&server, &made.recovery_code(), now)
        .await
        .unwrap();
    let mut a = Peer::new_over(made, &table, Replica::new(stamped())).await;
    let mut b = Peer::new_over(joined, &table, Replica::new(stamped())).await;
    let real = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    server.with(|s| s.now = real);
    let day = 86_400_000;
    let far = real * 1000 + 30 * day;
    a.run(&format!(
        "INSERT INTO choices VALUES ('crossref', 1, {far})"
    ))
    .await;
    sync(&mut a.conn, &a.replica, &server, &a.credentials, || real)
        .await
        .unwrap();
    let report = sync(&mut b.conn, &b.replica, &server, &b.credentials, || real)
        .await
        .unwrap();
    let ahead = report.ahead.expect("a write stamped ahead");
    assert_eq!(ahead.device, a.credentials.device_id());
    assert!(
        (day - 300_000..day + 300_000).contains(&ahead.by_ms),
        "{ahead:?}"
    );
    b.run("INSERT INTO settings VALUES ('theme', 'dark')").await;
    b.replica.collect(&mut b.conn).await.unwrap();
    let outbox = b.replica.outbox(&mut b.conn, 100).await.unwrap();
    let theme: Vec<&Change> = outbox
        .changes
        .iter()
        .filter(|c| c.collection == "settings")
        .collect();
    assert!(!theme.is_empty());
    for change in theme {
        assert!(change.clock.wall_ms < real * 1000 + 300_000, "{change:?}");
    }
}

#[tokio::test]
async fn a_mistyped_recovery_code_is_refused_before_anything_is_sent() {
    let server = Server::new();
    let made = create_library(&server, now).await.unwrap();
    let mut code = made.recovery_code();
    code.replace_range(0..1, if code.starts_with('0') { "1" } else { "0" });
    let before = server.with(|s| s.requests.len());
    assert!(matches!(
        join_library(&server, &code, now).await,
        Err(Error::RecoveryCode(_))
    ));
    assert_eq!(server.with(|s| s.requests.len()), before);
}

/// The first device has a book and a note to send and the second device's setting to read; its
/// sync makes four requests: capabilities, a page, the device list and one append.
async fn crash_scene(server: &Server) -> [Peer; 2] {
    let [mut a, mut b] = pair(server).await;
    a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.run("INSERT INTO notes (book_id, body) VALUES (1, 'slow start')")
        .await;
    b.run("INSERT INTO settings VALUES ('theme', 'dark')").await;
    b.sync(server).await.unwrap();
    [a, b]
}

#[tokio::test]
async fn a_sync_cut_short_at_any_request_loses_and_repeats_nothing() {
    for lose in [false, true] {
        for n in 1..=5 {
            let server = Server::new();
            let [mut a, b] = crash_scene(&server).await;
            if lose {
                server.lose_at(n);
            } else {
                server.fail_at(n);
            }
            let result = a.sync(&server).await;
            assert_eq!(result.is_ok(), n == 5, "lose={lose} n={n}: {result:?}");
            // The page is applied with the cursor or not at all.
            let applied = a.settings().await == ["theme=dark"];
            assert_eq!(applied, a.cursor().await >= 1, "lose={lose} n={n}");
            assert_eq!(applied, n >= 4, "lose={lose} n={n}");

            server.behave();
            let mut peers = [a, b];
            settle(&mut peers, &server).await;
            let state = assert_converged(&mut peers).await;
            assert_eq!(state.len(), 3, "lose={lose} n={n}: {state:#?}");
            let keys = peers[0].credentials.library().clone();
            assert_eq!(server.log(keys.id).len(), 2, "lose={lose} n={n}");
            assert_no_change_sent_twice(&server, &keys);
        }
    }
}

#[tokio::test]
async fn a_lost_append_found_in_the_log_is_not_sent_again() {
    let server = Server::new();
    let [mut a, mut b] = crash_scene(&server).await;
    let keys = a.credentials.library().clone();
    let theirs = server.changes(&keys).len();
    server.lose_at(4);
    assert!(matches!(a.sync(&server).await, Err(Error::Transport(_))));
    server.behave();
    a.run("INSERT INTO settings VALUES ('font', 'serif')").await;
    let appends = || server.count(Method::Post, &batches_path(keys.id));
    let before = appends();
    let report = a.sync(&server).await.unwrap();
    // Only the new envelope is appended: the lost one was found where the server stored it.
    assert_eq!(appends() - before, 1);
    assert_eq!(server.log(keys.id).len(), 3);
    assert_no_change_sent_twice(&server, &keys);
    assert_eq!(report.sent, server.changes(&keys).len() - theirs);
    b.sync(&server).await.unwrap();
    assert_converged(&mut [a, b]).await;
}

#[tokio::test]
async fn a_recorded_envelope_the_server_now_refuses_as_too_large_is_sealed_again_to_fit() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    for n in 0..10 {
        a.run(&format!(
            "INSERT INTO settings VALUES ('key{n}', 'value{n}')"
        ))
        .await;
    }
    // Capabilities, a page, then the append never arrives: the envelope stays recorded.
    server.fail_at(3);
    assert!(matches!(a.sync(&server).await, Err(Error::Transport(_))));
    // A passing failure keeps the record for next time.
    server.behave();
    server.respond(|r| {
        let internal = serde_json::to_vec(&ErrorBody::new(ErrorCode::Internal)).unwrap();
        answer_if(r.method == Method::Post, 500, &internal)
    });
    assert!(matches!(
        a.sync(&server).await,
        Err(Error::Server { status: 500, .. })
    ));
    server.behave();
    server.with(|s| s.caps.max_batch_bytes = Some(400));

    let report = a.sync(&server).await.unwrap();
    let keys = a.credentials.library().clone();
    let log = server.log(keys.id);
    assert!(log.len() > 1 && log.iter().all(|e| e.len() <= 400));
    assert_eq!(report.sent, server.changes(&keys).len());
    assert_no_change_sent_twice(&server, &keys);
    b.sync(&server).await.unwrap();
    assert_eq!(b.settings().await.len(), 10);
    assert_converged(&mut [a, b]).await;
}

#[tokio::test]
async fn a_large_outbox_is_split_to_fit_the_servers_limit() {
    let server = Server::new();
    server.with(|s| s.caps.max_batch_bytes = Some(400));
    let [mut a, mut b] = pair(&server).await;
    for n in 0..20 {
        a.run(&format!(
            "INSERT INTO settings VALUES ('key{n:02}', 'value{n}')"
        ))
        .await;
    }
    let report = a.sync(&server).await.unwrap();
    assert_eq!(report.sent, server.changes(a.credentials.library()).len());
    let log = server.log(a.credentials.library_id());
    assert!(log.len() > 5, "{}", log.len());
    assert!(log.iter().all(|envelope| envelope.len() <= 400));
    assert_eq!(report.head, log.len() as u64);
    assert_eq!(a.cursor().await, log.len() as u64);
    b.sync(&server).await.unwrap();
    assert_eq!(b.settings().await.len(), 20);
    assert_converged(&mut [a, b]).await;
}

/// A change too large for the server, put in the outbox by a collect that knew no limit.
#[tokio::test]
async fn a_change_too_large_for_any_envelope_is_an_error_naming_it() {
    let server = Server::new();
    server.with(|s| s.caps.max_batch_bytes = Some(400));
    let [mut a, mut b] = pair(&server).await;
    a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.run(&format!(
        "INSERT INTO notes (book_id, body) VALUES (1, '{}')",
        "x".repeat(500)
    ))
    .await;
    assert_eq!(a.replica.max_envelope(), None);
    a.replica.collect(&mut a.conn).await.unwrap();
    for _ in 0..2 {
        match a.sync(&server).await {
            Err(Error::ChangeTooLarge {
                collection,
                field,
                gid,
                key,
                bytes,
                max,
                ..
            }) => {
                assert_eq!(
                    (collection.as_str(), field.as_str(), max),
                    ("notes", "body", 400)
                );
                assert_eq!(key.as_deref(), Some("[1]"));
                let note = a.replica.gid_of(&mut a.conn, "notes", 1).await.unwrap();
                assert_eq!(Some(gid), note);
                assert!(bytes > 400);
            }
            other => panic!("{other:?}"),
        }
    }
    b.sync(&server).await.unwrap();
    assert_eq!(b.lines("SELECT title FROM books").await, ["Middlemarch"]);

    // Shortened, it is sent as it is now, with what waited behind it.
    a.run("INSERT INTO settings VALUES ('theme', 'dark')").await;
    a.run("UPDATE notes SET body = 'short'").await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    assert_eq!(b.lines("SELECT body FROM notes").await, ["short"]);
    assert_eq!(b.settings().await, ["theme=dark"]);
    assert_converged(&mut [a, b]).await;
}

/// Requires `report` to name the one row held back for its size: note 1's body.
#[track_caller]
fn holds_the_note(report: &fongo_sync_client::SyncReport) {
    let held: Vec<_> = report
        .applied
        .too_large
        .iter()
        .map(|t| {
            (
                t.collection.as_str(),
                t.key.as_str(),
                t.field.as_str(),
                t.max,
            )
        })
        .collect();
    assert_eq!(held, [("notes", "[1]", "body", 400)], "{report:#?}");
    assert!(report.applied.too_large[0].bytes > 400);
}

#[tokio::test]
async fn shortening_a_field_too_large_to_send_lets_later_edits_leave() {
    let server = Server::new();
    server.with(|s| s.caps.max_batch_bytes = Some(400));
    let [mut a, mut b] = pair(&server).await;
    a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    a.run(&format!(
        "INSERT INTO notes (id, book_id, body) VALUES (1, 1, '{}')",
        "x".repeat(500)
    ))
    .await;
    holds_the_note(&a.sync(&server).await.unwrap());
    a.run("UPDATE books SET year = 1871").await;
    a.run("INSERT INTO settings VALUES ('theme', 'dark')").await;
    b.run("INSERT INTO settings VALUES ('font', 'serif')").await;
    b.sync(&server).await.unwrap();
    for _ in 0..3 {
        holds_the_note(&a.sync(&server).await.unwrap());
    }
    assert_eq!(a.settings().await.len(), 2);
    b.sync(&server).await.unwrap();
    assert_eq!(
        b.lines("SELECT title FROM books WHERE year = 1871").await,
        ["Middlemarch"]
    );
    assert_eq!(b.settings().await.len(), 2);
    assert!(b.lines("SELECT body FROM notes").await.is_empty());

    a.run("UPDATE notes SET body = 'short' WHERE id = 1").await;
    let report = a.sync(&server).await.unwrap();
    assert!(report.applied.too_large.is_empty(), "{report:#?}");
    b.sync(&server).await.unwrap();
    assert_eq!(b.lines("SELECT body FROM notes").await, ["short"]);
    assert_eq!(b.settings().await.len(), 2);
    assert_converged(&mut [a, b]).await;
}

#[tokio::test]
async fn a_maximum_below_any_envelope_is_named_as_such() {
    let server = Server::new();
    server.with(|s| s.caps.max_batch_bytes = Some(100));
    let [mut a, _] = pair(&server).await;
    a.run("INSERT INTO settings VALUES ('theme', 'dark')").await;
    assert!(matches!(
        a.sync(&server).await,
        Err(Error::MaxBatchTooSmall { max: 100 })
    ));
}

#[tokio::test]
async fn a_concurrent_edit_to_a_field_that_reports_conflicts_reaches_the_report() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.run("INSERT INTO notes (book_id, body) VALUES (1, 'base')")
        .await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();

    a.run("UPDATE notes SET body = 'one'").await;
    later();
    b.run("UPDATE notes SET body = 'two'").await;
    assert!(a.sync(&server).await.unwrap().applied.conflicts.is_empty());
    let report = b.sync(&server).await.unwrap();
    let note = b.replica.gid_of(&mut b.conn, "notes", 1).await.unwrap();
    assert_eq!(
        report.applied.conflicts,
        [Conflict {
            collection: "notes".into(),
            gid: note.unwrap(),
            key: Some("[1]".into()),
            field: "body".into(),
            base: Some(Value::Text("base".into())),
            local: Value::Text("two".into()),
            remote: Value::Text("one".into()),
            remote_won: false,
        }]
    );
    // Only the device whose envelope lands later is told: a's edit is replaced without a report.
    b.sync(&server).await.unwrap();
    let report = a.sync(&server).await.unwrap();
    assert!(report.applied.conflicts.is_empty(), "{report:#?}");
    assert_eq!(a.lines("SELECT body FROM notes").await, ["two"]);
    settle(&mut [a, b], &server).await;
}

/// `b` holds an unsent edit to a note that `a` edited too, and `a`'s edit lands first.
async fn conflicting(server: &Server) -> [Peer; 2] {
    let [mut a, mut b] = pair(server).await;
    conflict(server, &mut a, &mut b).await;
    [a, b]
}

async fn conflict(server: &Server, a: &mut Peer, b: &mut Peer) {
    a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.run("INSERT INTO notes (book_id, body) VALUES (1, 'base')")
        .await;
    a.sync(server).await.unwrap();
    b.sync(server).await.unwrap();
    a.run("UPDATE notes SET body = 'one'").await;
    later();
    b.run("UPDATE notes SET body = 'two'").await;
    a.sync(server).await.unwrap();
}

#[tokio::test]
async fn a_conflict_found_by_a_sync_whose_send_fails_is_reported() {
    let server = Server::new();
    let [_, mut b] = conflicting(&server).await;
    server.fail_if(is_append);
    assert!(matches!(b.sync(&server).await, Err(Error::Transport(_))));
    assert_eq!(b.lines("SELECT body FROM notes").await, ["two"]);
    assert!(matches!(b.sync(&server).await, Err(Error::Transport(_))));
    server.behave();
    let report = b.sync(&server).await.unwrap();
    assert_eq!(report.sent, 1);
    assert_eq!(report.applied.conflicts.len(), 1, "{report:#?}");
    let c = &report.applied.conflicts[0];
    assert_eq!(
        (c.local.clone(), c.remote.clone(), c.key.as_deref()),
        (
            Value::Text("two".into()),
            Value::Text("one".into()),
            Some("[1]")
        )
    );
    // Returned once, it is forgotten.
    let report = b.sync(&server).await.unwrap();
    assert!(report.applied.conflicts.is_empty(), "{report:#?}");
}

/// An edit too long for the server, that gave way to another device's, is met by none of the edits
/// that follow: the one that replaced it is reported, and those made knowing that one are not.
#[tokio::test]
async fn an_edit_that_gave_way_conflicts_with_no_later_edit() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.run("INSERT INTO notes (book_id, body) VALUES (1, 'base')")
        .await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    let long = "x".repeat(500);
    a.run(&format!("UPDATE notes SET body = '{long}'")).await;
    a.replica.collect(&mut a.conn).await.unwrap();
    server.with(|s| s.caps.max_batch_bytes = Some(400));
    let error = a.sync(&server).await.unwrap_err();
    assert!(matches!(error, Error::ChangeTooLarge { .. }), "{error:?}");

    for (body, met) in [("two", 1), ("three", 0), ("four", 0)] {
        later();
        b.run(&format!("UPDATE notes SET body = '{body}'")).await;
        b.sync(&server).await.unwrap();
        let report = a.sync(&server).await.unwrap();
        let conflicts = &report.applied.conflicts;
        assert_eq!(conflicts.len(), met, "{body}: {conflicts:#?}");
        for c in conflicts {
            assert_eq!(c.local, Value::Text(long.clone()));
            assert_eq!(c.remote, Value::Text("two".into()));
        }
        assert_eq!(a.lines("SELECT body FROM notes").await, [body]);
    }

    // An edit made since is remembered with what it replaced.
    a.run("UPDATE notes SET body = 'five'").await;
    later();
    b.run("UPDATE notes SET body = 'six'").await;
    b.sync(&server).await.unwrap();
    let report = a.sync(&server).await.unwrap();
    let met = report.applied.conflicts.iter();
    let met: Vec<_> = met.map(|c| (c.base.clone(), c.local.clone())).collect();
    let text = |s: &str| Value::Text(s.into());
    assert_eq!(met, [(Some(text("four")), text("five"))], "{report:#?}");
    let mut peers = [a, b];
    settle(&mut peers, &server).await;
    assert_converged(&mut peers).await;
}

/// A failed send leaves two reports in one batch. A bad second row must
/// fail the whole read, even after the first row has already decoded.
#[tokio::test]
async fn damaged_saved_conflicts_survive_until_the_batch_can_be_read() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.run("INSERT INTO notes (book_id, body) VALUES (1, 'a'), (1, 'b')")
        .await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    a.run("UPDATE notes SET body = body || ' remote'").await;
    a.sync(&server).await.unwrap();
    b.run("UPDATE notes SET body = body || ' local'").await;
    server.fail_if(is_append);
    assert!(matches!(b.sync(&server).await, Err(Error::Transport(_))));
    server.behave();

    b.run("CREATE TEMP TABLE intact AS SELECT * FROM main.fongo_client_conflicts")
        .await;
    let last: i64 = sqlx::query_scalar("SELECT max(id) FROM intact")
        .fetch_one(&mut b.conn)
        .await
        .unwrap();
    for damage in [
        "remote_won = 2",
        "batch = id + 1",
        "batch = 0",
        "remote = x'FF'",
    ] {
        b.run(&format!(
            "UPDATE main.fongo_client_conflicts SET {damage} WHERE id = {last}"
        ))
        .await;
        let result = b.sync(&server).await;
        assert!(
            matches!(
                result,
                Err(Error::Database(fongo_sync_client::sqlite::Error::Corrupt(
                    _
                )))
            ),
            "{damage}: {result:?}"
        );
        let remaining: i64 = sqlx::query_scalar("SELECT count(*) FROM main.fongo_client_conflicts")
            .fetch_one(&mut b.conn)
            .await
            .unwrap();
        assert_eq!(remaining, 2);
        b.run(&format!(
            "UPDATE main.fongo_client_conflicts SET (batch, remote_won, remote) =
            (SELECT batch, remote_won, remote FROM intact WHERE id = {last}) WHERE id = {last}"
        ))
        .await;
    }
    let report = b.sync(&server).await.unwrap();
    let mut edits: Vec<_> = report
        .applied
        .conflicts
        .into_iter()
        .map(|c| (c.local, c.remote))
        .collect();
    edits.sort_by(|a, b| a.0.total_cmp(&b.0));
    assert_eq!(
        edits,
        [
            (
                Value::Text("a local".into()),
                Value::Text("a remote".into())
            ),
            (
                Value::Text("b local".into()),
                Value::Text("b remote".into())
            ),
        ]
    );
    assert!(b.sync(&server).await.unwrap().applied.conflicts.is_empty());
    assert_no_change_sent_twice(&server, b.credentials.library());
}

/// Work a deletion took is reported by one sync on each device, also after a sync that found it
/// failed to send, and the row's values can still be read.
#[tokio::test]
async fn work_lost_to_a_deletion_is_reported_once_on_each_device() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    a.run("INSERT INTO books (title) VALUES ('Middlemarch'), ('Romola')")
        .await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    let book = b.replica.gid_of(&mut b.conn, "books", 1).await.unwrap();
    let lost = |remote_won: bool| Conflict {
        collection: "books".into(),
        gid: book.unwrap(),
        key: None,
        field: "$deleted".into(),
        base: Some(Value::Int(0)),
        local: Value::Int(i64::from(!remote_won)),
        remote: Value::Int(i64::from(remote_won)),
        remote_won,
    };

    b.run("UPDATE books SET year = 1871 WHERE id = 1").await;
    later();
    a.run("DELETE FROM books").await;
    assert_eq!(a.sync(&server).await.unwrap().applied.conflicts, []);
    server.fail_if(is_append);
    assert!(b.sync(&server).await.is_err());
    server.behave();
    let report = b.sync(&server).await.unwrap();
    assert_eq!(report.applied.conflicts, [lost(true)]);
    let merged = b.replica.merged(&mut b.conn, "books", book.unwrap()).await;
    assert_eq!(merged.unwrap()["year"], Value::Int(1871));
    let report = a.sync(&server).await.unwrap();
    assert_eq!(report.applied.conflicts, [lost(false)]);
    for peer in [&mut a, &mut b] {
        let report = peer.sync(&server).await.unwrap();
        assert_eq!(report.applied.conflicts, [], "{report:#?}");
    }
    assert_converged(&mut [a, b]).await;
}

/// Keeps its conflicts, and once caught up begins to read on a second connection at its next turn.
struct ReadsOnceCaughtUp {
    reader: SqliteConnection,
    caught_up: bool,
}

impl Apply for ReadsOnceCaughtUp {
    async fn caught_up(
        &mut self,
        _: &mut SqliteConnection,
        _: &Replica,
    ) -> Result<Option<Applied>, Error> {
        self.caught_up = true;
        Ok(None)
    }

    async fn between(&mut self, _: &mut SqliteConnection) -> Result<(), Error> {
        if std::mem::take(&mut self.caught_up) {
            for sql in ["BEGIN", "SELECT count(*) FROM books"] {
                sqlx::query(sql).execute(&mut self.reader).await?;
            }
        }
        Ok(())
    }

    fn keeps_conflicts(&self) -> bool {
        true
    }
}

/// A sync whose rows went through reports, though the last thing it does, forgetting the conflicts
/// it reports, cannot commit: they stay kept, and the next sync reports them again.
#[tokio::test]
async fn a_sync_whose_last_forgetting_cannot_commit_still_reports() {
    let dir = scratch("forgetting-cannot-commit");
    let path = dir.join("b.db");
    let server = Server::new();
    let [mut a, b] = pair(&server).await;
    let mut b = Peer::new_at(&path, b.credentials).await;
    conflict(&server, &mut a, &mut b).await;
    b.run("PRAGMA busy_timeout = 50").await;
    assert_eq!(b.lines("PRAGMA journal_mode").await, ["delete"]);
    // Leaves the next sync with nothing to write once caught up but the forgetting.
    b.run(
        "CREATE TEMP TRIGGER keeps BEFORE DELETE ON main.fongo_client_conflicts
         BEGIN SELECT RAISE(ABORT, 'kept'); END",
    )
    .await;
    let report = b.sync(&server).await.unwrap();
    assert_eq!((report.sent, report.applied.conflicts.len()), (1, 1));
    b.run("DROP TRIGGER temp.keeps").await;

    // In a rollback journal, a commit waits for every reader to end.
    let reader = SqliteConnectOptions::new()
        .filename(&path)
        .connect()
        .await
        .unwrap();
    let mut reads = ReadsOnceCaughtUp {
        reader,
        caught_up: false,
    };
    let report = sync_with(
        &mut b.conn,
        &b.replica,
        &server,
        &b.credentials,
        now,
        &mut reads,
    )
    .await
    .unwrap();
    assert_eq!(report.applied.conflicts.len(), 1, "{report:#?}");
    // The read began, or this fails, and so the forgetting did not commit.
    sqlx::query("ROLLBACK")
        .execute(&mut reads.reader)
        .await
        .unwrap();

    let report = b.sync(&server).await.unwrap();
    assert_eq!(report.applied.conflicts.len(), 1, "{report:#?}");
    let report = b.sync(&server).await.unwrap();
    assert!(report.applied.conflicts.is_empty(), "{report:#?}");
    let _ = std::fs::remove_dir_all(dir);
}

/// Keeps every conflict its applies report.
#[derive(Default)]
struct Keeping(Vec<Conflict>);

impl Apply for Keeping {
    async fn apply(
        &mut self,
        conn: &mut SqliteConnection,
        replica: &Replica,
        changes: &[Change],
    ) -> Result<Applied, Error> {
        let applied = replica.apply(conn, changes).await?;
        self.0.extend(applied.conflicts.iter().cloned());
        Ok(applied)
    }
}

/// An application that takes conflicts as each apply reports them has them, whatever the send
/// does after.
#[tokio::test]
async fn a_conflict_an_apply_reports_is_kept_by_the_application_when_the_send_fails() {
    let server = Server::new();
    let [_, mut b] = conflicting(&server).await;
    server.fail_if(is_append);
    let mut keeping = Keeping::default();
    let synced = sync_with(
        &mut b.conn,
        &b.replica,
        &server,
        &b.credentials,
        now,
        &mut keeping,
    )
    .await;
    assert!(matches!(synced, Err(Error::Transport(_))), "{synced:?}");
    assert_eq!(keeping.0.len(), 1);
    assert_eq!(
        (keeping.0[0].local.clone(), keeping.0[0].remote.clone()),
        (Value::Text("two".into()), Value::Text("one".into()))
    );
    // The application has it, so no later sync reports it again.
    server.behave();
    let report = b.sync(&server).await.unwrap();
    assert_eq!(report.sent, 1);
    assert!(report.applied.conflicts.is_empty(), "{report:#?}");
}

/// Applies as `sync` does, and keeps its conflicts as `sync` does.
struct KeepsConflicts;

impl Apply for KeepsConflicts {
    fn keeps_conflicts(&self) -> bool {
        true
    }
}

async fn sync_keeping(peer: &mut Peer, server: &Server) -> Result<SyncReport, Error> {
    sync_with(
        &mut peer.conn,
        &peer.replica,
        server,
        &peer.credentials,
        now,
        &mut KeepsConflicts,
    )
    .await
}

#[tokio::test]
async fn a_conflict_found_by_a_sync_with_whose_send_fails_is_reported_when_it_keeps_them() {
    let server = Server::new();
    let [_, mut b] = conflicting(&server).await;
    server.fail_if(is_append);
    let synced = sync_keeping(&mut b, &server).await;
    assert!(matches!(synced, Err(Error::Transport(_))), "{synced:?}");
    assert!(matches!(
        sync_keeping(&mut b, &server).await,
        Err(Error::Transport(_))
    ));
    server.behave();
    let report = sync_keeping(&mut b, &server).await.unwrap();
    assert_eq!(report.sent, 1);
    assert_eq!(report.applied.conflicts.len(), 1, "{report:#?}");
    let c = &report.applied.conflicts[0];
    assert_eq!(
        (c.local.clone(), c.remote.clone(), c.key.as_deref()),
        (
            Value::Text("two".into()),
            Value::Text("one".into()),
            Some("[1]")
        )
    );
    // Returned once, it is forgotten.
    let report = sync_keeping(&mut b, &server).await.unwrap();
    assert!(report.applied.conflicts.is_empty(), "{report:#?}");
}

/// Keeps its conflicts, and reports one of its own once caught up.
struct CaughtUpWithAConflict;

impl Apply for CaughtUpWithAConflict {
    async fn caught_up(
        &mut self,
        _: &mut SqliteConnection,
        _: &Replica,
    ) -> Result<Option<Applied>, Error> {
        let mut applied = Applied::default();
        applied.conflicts.push(Conflict {
            collection: "books".into(),
            gid: Gid([7; 16]),
            key: None,
            field: "title".into(),
            base: None,
            local: Value::Text("Middlemarch".into()),
            remote: Value::Text("Persuasion".into()),
            remote_won: true,
        });
        Ok(Some(applied))
    }

    fn keeps_conflicts(&self) -> bool {
        true
    }
}

#[tokio::test]
async fn a_conflict_caught_up_reports_is_kept_when_the_send_fails() {
    let server = Server::new();
    let [_, mut b] = conflicting(&server).await;
    server.fail_if(is_append);
    let synced = sync_with(
        &mut b.conn,
        &b.replica,
        &server,
        &b.credentials,
        now,
        &mut CaughtUpWithAConflict,
    )
    .await;
    assert!(matches!(synced, Err(Error::Transport(_))), "{synced:?}");
    server.behave();
    let report = sync_keeping(&mut b, &server).await.unwrap();
    let fields: Vec<_> = report
        .applied
        .conflicts
        .iter()
        .map(|c| c.field.as_str())
        .collect();
    assert_eq!(fields, ["body", "title"], "{report:#?}");
    let report = sync_keeping(&mut b, &server).await.unwrap();
    assert!(report.applied.conflicts.is_empty(), "{report:#?}");
}

/// A conflict kept by a failed `sync_with` is reported once by whichever sync next returns `Ok`.
#[tokio::test]
async fn a_conflict_a_failed_sync_with_kept_is_reported_once_by_any_sync() {
    for reporter in ["sync", "sync_with", "sync_with keeping"] {
        let server = Server::new();
        let [_, mut b] = conflicting(&server).await;
        server.fail_if(is_append);
        assert!(sync_keeping(&mut b, &server).await.is_err(), "{reporter}");
        server.behave();
        let report = match reporter {
            "sync" => b.sync(&server).await,
            "sync_with" => {
                sync_with(
                    &mut b.conn,
                    &b.replica,
                    &server,
                    &b.credentials,
                    now,
                    &mut (),
                )
                .await
            }
            _ => sync_keeping(&mut b, &server).await,
        }
        .unwrap();
        assert_eq!(report.applied.conflicts.len(), 1, "{reporter}: {report:#?}");
        let later = [
            b.sync(&server).await.unwrap(),
            sync_with(
                &mut b.conn,
                &b.replica,
                &server,
                &b.credentials,
                now,
                &mut (),
            )
            .await
            .unwrap(),
            sync_keeping(&mut b, &server).await.unwrap(),
        ];
        for report in later {
            assert!(
                report.applied.conflicts.is_empty(),
                "{reporter}: {report:#?}"
            );
        }
    }
}

/// Runs a sync until it ends or a request hangs, then drops it. Whether it ended.
async fn sync_or_drop(peer: &mut Peer, server: &Server) -> bool {
    tokio::select! {
        result = peer.sync(server) => {
            result.unwrap();
            true
        }
        () = server.hung() => false,
    }
}

#[tokio::test]
async fn an_append_whose_answer_never_came_is_found_and_its_edits_released() {
    for dropped in [false, true] {
        let server = Server::new();
        let [mut a, mut b] = pair(&server).await;
        let id = a.credentials.library_id();
        a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
            .await;
        a.run("INSERT INTO notes (book_id, body) VALUES (1, 'base')")
            .await;
        a.sync(&server).await.unwrap();
        b.sync(&server).await.unwrap();

        // Capabilities, an empty page, then the append: stored, and its answer lost, or the
        // sync dropped before it could record where the envelope landed.
        a.run("UPDATE notes SET body = 'one'").await;
        if dropped {
            server.hang_at(3, true);
            assert!(!sync_or_drop(&mut a, &server).await);
        } else {
            server.lose_at(3);
            assert!(matches!(a.sync(&server).await, Err(Error::Transport(_))));
        }
        server.behave();
        assert_eq!(server.log(id).len(), 2);

        b.sync(&server).await.unwrap();
        later();
        b.run("UPDATE notes SET body = 'two'").await;
        b.sync(&server).await.unwrap();
        let appends = || server.count(Method::Post, &batches_path(id));
        let before = appends();
        let report = a.sync(&server).await.unwrap();
        assert!(
            report.applied.conflicts.is_empty(),
            "dropped={dropped}: {report:#?}"
        );
        assert_eq!(appends(), before, "dropped={dropped}");
        assert_eq!(server.log(id).len(), 3, "dropped={dropped}");

        let mut peers = [a, b];
        settle(&mut peers, &server).await;
        let state = assert_converged(&mut peers).await;
        assert!(state.iter().any(|l| l.contains(" two b=")), "{state:#?}");
        assert_no_change_sent_twice(&server, peers[0].credentials.library());
    }
}

/// The device's own changes, read back where an append was never answered, count as sent and not as
/// received, and tell the application nothing; another device's read with them count as received.
#[tokio::test]
async fn changes_whose_append_was_never_answered_are_not_counted_as_received() {
    for theirs in [false, true] {
        let server = Server::new();
        let [mut a, mut b] = pair(&server).await;
        a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
            .await;
        a.run("INSERT INTO notes (book_id, body) VALUES (1, 'base')")
            .await;
        a.sync(&server).await.unwrap();
        b.sync(&server).await.unwrap();

        a.run("UPDATE notes SET body = 'one'").await;
        server.lose_if(is_append);
        a.sync(&server).await.unwrap_err();
        server.behave();
        let mut received = 0;
        if theirs {
            b.run("INSERT INTO settings VALUES ('theme', 'dark')").await;
            received = b.sync(&server).await.unwrap().sent;
            assert!(received > 0);
        }

        let report = a.sync(&server).await.unwrap();
        assert_eq!((report.sent, report.received), (1, received), "{report:#?}");
        assert_eq!(report.applied.conflicts, [], "{report:#?}");
        assert_eq!(report.applied.accepted, received, "{report:#?}");
        let touched = report.applied.touched.iter();
        let touched: Vec<_> = touched.map(|t| t.collection.as_str()).collect();
        let expected: &[&str] = if theirs { &["settings"] } else { &[] };
        assert_eq!(touched, expected, "{report:#?}");
    }
}

#[tokio::test]
async fn a_sync_dropped_at_any_request_loses_and_repeats_nothing() {
    for handled in [false, true] {
        for n in 1.. {
            assert!(n < 100, "the sync never ended");
            let server = Server::new();
            server.with(|s| s.caps.max_page_batches = Some(1));
            let [mut a, mut b] = pair(&server).await;
            for i in 0..3 {
                b.run(&format!("INSERT INTO books (title) VALUES ('theirs {i}')"))
                    .await;
                b.sync(&server).await.unwrap();
            }
            a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
                .await;
            for i in 0..3 {
                a.run(&format!(
                    "INSERT INTO settings VALUES ('key{i}', 'value{i}')"
                ))
                .await;
            }
            // Each setting needs an envelope of its own.
            server.with(|s| s.caps.max_batch_bytes = Some(400));
            server.hang_at(n, handled);
            let ended = sync_or_drop(&mut a, &server).await;

            server.behave();
            let keys = a.credentials.library().clone();
            let mut peers = [a, b];
            settle(&mut peers, &server).await;
            let state = assert_converged(&mut peers).await;
            assert_eq!(state.len(), 7, "handled={handled} n={n}: {state:#?}");
            assert_no_change_sent_twice(&server, &keys);
            if ended {
                break;
            }
        }
    }
}

#[tokio::test]
async fn an_edit_made_after_reading_this_devices_edit_is_not_a_conflict() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.run("INSERT INTO notes (book_id, body) VALUES (1, 'base')")
        .await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();

    a.run("UPDATE notes SET body = 'one'").await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    later();
    b.run("UPDATE notes SET body = 'two'").await;
    b.sync(&server).await.unwrap();
    let report = a.sync(&server).await.unwrap();
    assert!(report.applied.conflicts.is_empty(), "{report:#?}");
    let mut peers = [a, b];
    settle(&mut peers, &server).await;
    let state = assert_converged(&mut peers).await;
    assert!(state.iter().any(|l| l.contains(" two b=")), "{state:#?}");
}

#[tokio::test]
async fn edits_before_this_devices_envelope_in_the_log_conflict_and_edits_after_it_do_not() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    let keys = a.credentials.library().clone();
    a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.run("INSERT INTO notes (book_id, body) VALUES (1, 'base')")
        .await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    let note = a.replica.gid_of(&mut a.conn, "notes", 1).await.unwrap();

    // An edit made without seeing a's, from a device a does not list yet: a's pull stops before
    // it and a's own envelope lands after it.
    later();
    let stranger = generate_signing_key().unwrap();
    let wall_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let concurrent = Change {
        collection: "notes".into(),
        gid: note.unwrap(),
        field: "body".into(),
        value: Value::Text("stranger".into()),
        clock: Hlc {
            wall_ms,
            counter: 0,
            node: Gid([9; 16]),
        },
    };
    server.inject(keys.id, sealed_by(&[concurrent], &keys, &stranger));
    later();
    a.run("UPDATE notes SET body = 'one'").await;
    let report = a.sync(&server).await.unwrap();
    assert!(report.blocked.is_some());
    assert_eq!((a.cursor().await, report.head), (1, 3));

    server.register(keys.id, stranger.verifying_key());
    b.sync(&server).await.unwrap();
    later();
    b.run("UPDATE notes SET body = 'two'").await;
    b.sync(&server).await.unwrap();

    // a reads the stranger's edit, its own envelope and b's edit in one pull.
    let report = a.sync(&server).await.unwrap();
    let remote: Vec<&Value> = report.applied.conflicts.iter().map(|c| &c.remote).collect();
    assert_eq!(remote, [&Value::Text("stranger".into())], "{report:#?}");
    // Its own is not counted.
    assert_eq!(report.received, 2);
    let mut peers = [a, b];
    settle(&mut peers, &server).await;
    assert_converged(&mut peers).await;
}

#[tokio::test]
async fn a_local_id_another_entity_takes_in_a_sync_reports_both_entities() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    for peer in [&mut a, &mut b] {
        peer.run("CREATE UNIQUE INDEX books_title ON books (title)")
            .await;
    }
    a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    let old = b.replica.gid_of(&mut b.conn, "books", 1).await.unwrap();

    // b can write the new row only once the old one is gone, and it then takes its local id.
    a.run("DELETE FROM books").await;
    a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.sync(&server).await.unwrap();
    let new = a.replica.gid_of(&mut a.conn, "books", 1).await.unwrap();
    let report = b.sync(&server).await.unwrap();
    let touched: Vec<_> = report
        .applied
        .touched
        .iter()
        .map(|t| {
            (
                t.collection.as_str(),
                t.key.as_str(),
                Some(t.gid),
                t.deleted,
            )
        })
        .collect();
    assert_eq!(
        touched,
        [("books", "[1]", old, true), ("books", "[1]", new, false)]
    );
    assert_ne!(old, new);
    let mut peers = [a, b];
    assert_converged(&mut peers).await;
}

#[tokio::test]
async fn a_row_this_database_refuses_is_reported_held_until_a_sync_can_write_it() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    b.run(
        "CREATE TRIGGER no_drafts BEFORE INSERT ON books WHEN NEW.title = 'draft'
         BEGIN SELECT RAISE(ABORT, 'no drafts'); END",
    )
    .await;
    a.run("INSERT INTO books (title) VALUES ('draft')").await;
    a.sync(&server).await.unwrap();
    let book = a.replica.gid_of(&mut a.conn, "books", 1).await.unwrap();

    let report = b.sync(&server).await.unwrap();
    assert_eq!(report.received, 2);
    assert_eq!(report.applied.waiting, 1);
    assert_eq!(
        report.applied.held,
        [Held {
            collection: "books".into(),
            gid: book.unwrap(),
            key: None,
            reason: Some(HeldReason::Sqlite {
                code: libsqlite3_sys::SQLITE_CONSTRAINT_TRIGGER
            }),
        }]
    );
    assert!(b.dump().await.is_empty());

    b.run("DROP TRIGGER no_drafts").await;
    let report = b.sync(&server).await.unwrap();
    assert_eq!(report.received, 0);
    assert_eq!(report.applied.waiting, 0);
    assert!(report.applied.held.is_empty());
    let mut peers = [a, b];
    assert_converged(&mut peers).await;
}

#[tokio::test]
async fn a_trigger_failure_after_inserting_keeps_the_cursor_and_retries_once() {
    for action in ["FAIL", "ROLLBACK"] {
        let server = Server::new();
        let [mut a, mut b] = pair(&server).await;
        a.run("INSERT INTO books (title) VALUES ('draft')").await;
        a.sync(&server).await.unwrap();
        b.run(&format!(
            "CREATE TRIGGER refuse_draft AFTER INSERT ON books
             BEGIN SELECT RAISE({action}, 'no drafts'); END"
        ))
        .await;

        let result = b.sync(&server).await;
        assert!(
            matches!(
                result,
                Err(Error::Database(fongo_sync_client::sqlite::Error::Sqlite {
                    code: libsqlite3_sys::SQLITE_CONSTRAINT_TRIGGER,
                    ..
                }))
            ),
            "{action}: {result:?}"
        );
        assert_eq!(b.cursor().await, 0);
        assert!(b.dump().await.is_empty());
        b.run("DROP TRIGGER refuse_draft").await;
        let retry = b.sync(&server).await.unwrap();
        assert_eq!((retry.received, retry.sent), (2, 0));
        assert_eq!(b.cursor().await, 1);
        assert_eq!(b.lines("SELECT title FROM books").await, ["draft"]);
        let next = b.sync(&server).await.unwrap();
        assert_eq!((next.received, next.sent), (0, 0));
        assert_converged(&mut [a, b]).await;
    }
}

#[tokio::test]
async fn a_notification_is_worth_a_sync_only_when_it_is_past_the_cursor() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    a.run("INSERT INTO settings VALUES ('theme', 'dark')").await;
    let mine = a.sync(&server).await.unwrap();
    // Nothing came between, so the cursor is already past this device's own envelope.
    assert_eq!(a.cursor().await, mine.head);
    assert!(!worth_syncing(
        &Notification { seq: mine.head },
        a.cursor().await
    ));

    b.run("INSERT INTO settings VALUES ('font', 'serif')").await;
    let theirs = b.sync(&server).await.unwrap();
    let ping = Notification { seq: theirs.head };
    assert!(worth_syncing(&ping, a.cursor().await));
    a.sync(&server).await.unwrap();
    assert!(!worth_syncing(&ping, a.cursor().await));
}

fn assert_send<F: Future + Send>(_: F) {}

#[allow(dead_code)]
fn every_future_is_send(
    conn: &mut SqliteConnection,
    replica: &Replica,
    server: &Server,
    credentials: &Credentials,
) {
    let offer = credentials.device_offer().unwrap();
    assert_send(sync(conn, replica, server, credentials, now));
    assert_send(create_library(server, now));
    assert_send(join_library(server, "", now));
    assert_send(add_device(server, credentials, &offer, now));
}

/// A sync refuses a database whose capture is suspended, or whose kernel tables are of a later
/// layout, before it reaches the server or changes the file; the cursor refuses the later layout
/// too, and is read as usual while capture is suspended.
#[tokio::test]
async fn a_sync_refuses_a_suspended_or_newer_kernel_before_reaching_the_server() {
    use fongo_sync_client::sqlite::{Error as Kernel, Resume};
    let server = Server::new();
    let made = create_library(&server, now).await.unwrap();
    let dir = scratch("refused");
    let path = dir.join("peer.db");
    let mut peer = Peer::new_at(&path, made).await;
    peer.run("INSERT INTO books (title, year) VALUES ('Middlemarch', 1871)")
        .await;
    peer.sync(&server).await.unwrap();
    let cursor = peer.cursor().await;
    peer.replica.suspend(&mut peer.conn).await.unwrap();
    peer.run("UPDATE books SET year = 1872").await;
    let requests = server.with(|s| s.requests.len());
    let file = std::fs::read(&path).unwrap();
    let refused = peer.sync(&server).await;
    assert!(
        matches!(refused, Err(Error::Database(Kernel::Suspended))),
        "{refused:?}"
    );
    assert_eq!(server.with(|s| s.requests.len()), requests);
    assert_eq!(std::fs::read(&path).unwrap(), file);
    assert_eq!(peer.cursor().await, cursor);
    peer.replica
        .resume(&mut peer.conn, Resume::Send)
        .await
        .unwrap();
    assert!(peer.sync(&server).await.unwrap().sent > 0);

    peer.run("UPDATE fongo_meta SET value = 10 WHERE key = 'layout'")
        .await;
    let requests = server.with(|s| s.requests.len());
    let file = std::fs::read(&path).unwrap();
    let refused = peer.sync(&server).await;
    assert!(
        matches!(
            refused,
            Err(Error::Database(Kernel::NewerLayout {
                found: 10,
                known: 9
            }))
        ),
        "{refused:?}"
    );
    let read = fongo_sync_client::cursor(&mut peer.conn, peer.credentials.library_id()).await;
    assert!(
        matches!(
            read,
            Err(Error::Database(Kernel::NewerLayout {
                found: 10,
                known: 9
            }))
        ),
        "{read:?}"
    );
    assert_eq!(server.with(|s| s.requests.len()), requests);
    assert_eq!(std::fs::read(&path).unwrap(), file);
    let _ = std::fs::remove_dir_all(dir);
}

/// A sync refuses a database the kernel is not installed in, or whose tables are of layout 3
/// until an install upgrades them, before it reaches the server or changes the file.
#[tokio::test]
async fn a_sync_refuses_a_database_not_installed_or_of_layout_three() {
    let server = Server::new();
    let made = create_library(&server, now).await.unwrap();
    let dir = scratch("uninstalled");
    let path = dir.join("peer.db");
    let mut peer = Peer::new_at(&path, made).await;
    peer.run("INSERT INTO books (title, year) VALUES ('Middlemarch', 1871)")
        .await;
    peer.sync(&server).await.unwrap();
    for (setup, refusal) in [
        (
            &[
                "DROP TABLE fongo_found",
                "DROP INDEX fongo_shadow_files",
                "DROP INDEX fongo_foreign_files",
                "DROP INDEX fongo_pins_files",
                "ALTER TABLE fongo_pins DROP COLUMN shown",
                "UPDATE fongo_meta SET value = 3 WHERE key = 'layout'",
            ][..],
            "OlderLayout { found: 3, known: 9 }",
        ),
        (&[][..], "NotInstalled"),
    ] {
        if setup.is_empty() {
            peer.replica.uninstall(&mut peer.conn).await.unwrap();
        }
        for sql in setup {
            peer.run(sql).await;
        }
        let requests = server.with(|s| s.requests.len());
        let file = std::fs::read(&path).unwrap();
        let refused = peer.sync(&server).await;
        match &refused {
            Err(Error::Database(e)) => assert_eq!(format!("{e:?}"), refusal),
            other => panic!("{refusal}: {other:?}"),
        }
        assert_eq!(server.with(|s| s.requests.len()), requests, "{refusal}");
        assert_eq!(std::fs::read(&path).unwrap(), file, "{refusal}");
        peer.replica.install(&mut peer.conn).await.unwrap();
        peer.sync(&server).await.unwrap();
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// Uninstalling removes the client's tables with the kernel's, so no cursor says the log was
/// merged through a point the kernel's state no longer holds: after installing again, the
/// cursor is 0 and the next sync reads the whole log again.
#[tokio::test]
async fn an_uninstall_leaves_no_cursor_past_what_the_kernel_holds() {
    let server = Server::new();
    let made = create_library(&server, now).await.unwrap();
    let dir = scratch("reinstalled");
    let mut peer = Peer::new_at(&dir.join("peer.db"), made).await;
    peer.run("INSERT INTO books (title, year) VALUES ('Middlemarch', 1871)")
        .await;
    peer.sync(&server).await.unwrap();
    assert!(peer.cursor().await > 0);
    peer.replica.uninstall(&mut peer.conn).await.unwrap();
    assert!(
        peer.lines("SELECT name FROM sqlite_master WHERE name LIKE 'fongo%'")
            .await
            .is_empty()
    );
    assert_eq!(peer.cursor().await, 0);
    peer.replica.install(&mut peer.conn).await.unwrap();
    assert_eq!(peer.cursor().await, 0);
    let report = peer.sync(&server).await.unwrap();
    assert!(report.received > 0, "{report:?}");
    let _ = std::fs::remove_dir_all(dir);
}

/// Kernel tables dropped by hand leave the client's behind; the install that lays the kernel's
/// down afresh removes them too, so their cursor does not outlive the state it stood for.
#[tokio::test]
async fn a_fresh_install_removes_client_tables_left_without_the_kernel() {
    let server = Server::new();
    let made = create_library(&server, now).await.unwrap();
    let dir = scratch("kernel-dropped");
    let mut peer = Peer::new_at(&dir.join("peer.db"), made).await;
    peer.run("INSERT INTO books (title, year) VALUES ('Middlemarch', 1871)")
        .await;
    peer.sync(&server).await.unwrap();
    assert!(peer.cursor().await > 0);
    for table in peer
        .lines(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'fongo%'
              AND name NOT LIKE 'fongo_client%'",
        )
        .await
    {
        peer.run(&format!("DROP TABLE \"{table}\"")).await;
    }
    peer.replica.install(&mut peer.conn).await.unwrap();
    assert_eq!(peer.cursor().await, 0);
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn a_row_with_a_change_too_large_to_send_is_not_shown_in_part() {
    let server = Server::new();
    server.with(|s| s.caps.max_batch_bytes = Some(400));
    let [mut a, mut b] = pair(&server).await;
    a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.sync(&server).await.unwrap();
    a.run(&format!(
        "INSERT INTO notes (book_id, body) VALUES (1, '{}')",
        "x".repeat(500)
    ))
    .await;
    holds_the_note(&a.sync(&server).await.unwrap());
    b.sync(&server).await.unwrap();
    assert_eq!(b.lines("SELECT title FROM books").await, ["Middlemarch"]);
    assert!(
        b.lines("SELECT 'note' FROM notes").await.is_empty(),
        "{:?}",
        b.dump().await
    );
}

#[tokio::test]
async fn a_note_waits_until_the_server_accepts_its_reference() {
    use fongo_sync_client::protocol::{encode_batch, sealed_len};

    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    let reference = Change {
        collection: "notes".into(),
        gid: Gid([0; 16]),
        field: "book_id".into(),
        value: Value::Ref(Gid([0; 16])),
        clock: Hlc::zero(Gid([0; 16])),
    };
    let bytes = sealed_len(encode_batch(&[reference]).len());
    server.with(|s| s.caps.max_batch_bytes = Some(bytes as u64 - 1));
    a.run("INSERT INTO books (title) VALUES ('Emma')").await;
    a.run("INSERT INTO notes (book_id, body) VALUES (1, 'note')")
        .await;
    for _ in 0..2 {
        let report = a.sync(&server).await.unwrap();
        let held = &report.applied.too_large;
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].field, "book_id");
        assert_eq!(held[0].bytes, bytes);
        b.sync(&server).await.unwrap();
        assert_eq!(b.lines("SELECT title FROM books").await, ["Emma"]);
        assert!(b.lines("SELECT body FROM notes").await.is_empty());
    }
    server.with(|s| s.caps.max_batch_bytes = Some(bytes as u64));
    assert!(a.sync(&server).await.unwrap().applied.too_large.is_empty());
    b.sync(&server).await.unwrap();
    assert_eq!(
        b.lines("SELECT title || ' ' || body FROM notes JOIN books ON books.id = book_id")
            .await,
        ["Emma note"]
    );
    assert_converged(&mut [a, b]).await;
}

/// A row that cannot be sent as written is named in the report of every sync until the
/// application rewrites it, and everything else is sent meanwhile.
#[tokio::test]
async fn a_row_that_cannot_be_sent_as_written_is_reported_by_every_sync() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    a.run("INSERT INTO books (title) VALUES (CAST(x'ff41' AS TEXT)), ('Middlemarch')")
        .await;
    for _ in 0..2 {
        let report = a.sync(&server).await.unwrap();
        let held: Vec<(&str, &[u8])> = report
            .applied
            .unsendable
            .iter()
            .map(|u| (u.collection.as_str(), u.key_bytes.as_slice()))
            .collect();
        assert_eq!(held, [("books", b"[1]".as_slice())], "{report:#?}");
    }
    b.sync(&server).await.unwrap();
    let titles = "SELECT title FROM books ORDER BY 1";
    assert_eq!(b.lines(titles).await, ["Middlemarch"]);
    a.run("UPDATE books SET title = 'Felix Holt' WHERE id = 1")
        .await;
    let report = a.sync(&server).await.unwrap();
    assert!(report.applied.unsendable.is_empty(), "{report:#?}");
    b.sync(&server).await.unwrap();
    assert_eq!(b.lines(titles).await, ["Felix Holt", "Middlemarch"]);
}

/// A mark taken before a row the sync then holds back, kept as its node and number, leaves that
/// row out, before a restart and after it; a new write counts.
#[tokio::test]
async fn unsent_since_leaves_a_held_row_out_across_a_restart() {
    let server = Server::new();
    let dir = scratch("unsent");
    let path = dir.join("a.db");
    let made = create_library(&server, now).await.unwrap();
    let mut a = Peer::new_at(&path, made.clone()).await;
    a.sync(&server).await.unwrap();
    let mark = a.replica.mark(&mut a.conn).await.unwrap();
    let kept = (mark.node, mark.written);
    a.run("INSERT INTO books (title) VALUES (CAST(x'ff41' AS TEXT)), ('Middlemarch')")
        .await;
    assert!(
        a.replica
            .unsent_since(&mut a.conn, &mark)
            .await
            .unwrap()
            .is_some()
    );
    let report = a.sync(&server).await.unwrap();
    assert_eq!(report.applied.unsendable.len(), 1, "{report:#?}");
    assert_eq!(
        a.replica.unsent_since(&mut a.conn, &mark).await.unwrap(),
        None
    );
    drop(a);

    let mut a = Peer::open(&path, made).await;
    let mark = fongo_sync_client::sqlite::Mark {
        node: kept.0,
        written: kept.1,
    };
    assert_eq!(
        a.replica.unsent_since(&mut a.conn, &mark).await.unwrap(),
        None
    );
    assert_eq!(
        a.replica.uncollected_rows(&mut a.conn, 10).await.unwrap(),
        1
    );
    let before = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    a.run("INSERT INTO books (title) VALUES ('Felix Holt')")
        .await;
    let (first, last) = a
        .replica
        .unsent_since(&mut a.conn, &mark)
        .await
        .unwrap()
        .unwrap();
    assert!(before <= first && first == last, "{before} {first} {last}");
    a.sync(&server).await.unwrap();
    assert_eq!(
        a.replica.unsent_since(&mut a.conn, &mark).await.unwrap(),
        None
    );
}

#[tokio::test]
async fn a_row_with_a_change_too_large_to_send_is_not_held_elsewhere() {
    let server = Server::new();
    server.with(|s| s.caps.max_batch_bytes = Some(400));
    let [mut a, mut b] = pair(&server).await;
    a.run(&format!(
        "INSERT INTO books (title, year) VALUES ('{}', 1871)",
        "x".repeat(500)
    ))
    .await;
    let report = a.sync(&server).await.unwrap();
    assert_eq!(report.applied.too_large.len(), 1, "{report:#?}");
    assert_eq!(report.sent, 0);
    let report = b.sync(&server).await.unwrap();
    assert!(report.applied.held.is_empty(), "{report:#?}");
    assert!(b.lines("SELECT title FROM books").await.is_empty());
}

/// The limit a sync learns lasts across opens: the application opens again and installs with
/// its own replica, which sets no limit, and the row stays held; once shortened it is sent.
#[tokio::test]
async fn a_row_held_for_its_size_stays_held_when_the_application_opens_again() {
    let server = Server::new();
    server.with(|s| s.caps.max_batch_bytes = Some(400));
    let [mut a, mut b] = pair(&server).await;
    a.run(&format!(
        "INSERT INTO books (title) VALUES ('{}')",
        "x".repeat(500)
    ))
    .await;
    let report = a.sync(&server).await.unwrap();
    assert_eq!(report.applied.too_large.len(), 1, "{report:#?}");
    assert_eq!(
        a.replica.recorded_max_envelope(&mut a.conn).await.unwrap(),
        Some(400)
    );
    for _ in 0..2 {
        assert_eq!(a.replica.max_envelope(), None);
        let installed = a.replica.install_reported(&mut a.conn).await.unwrap();
        assert_eq!(installed.too_large.len(), 1);
        a.run("INSERT OR REPLACE INTO settings VALUES ('theme', 'dark')")
            .await;
        let report = a.sync(&server).await.unwrap();
        assert_eq!(report.applied.too_large.len(), 1, "{report:#?}");
    }
    b.sync(&server).await.unwrap();
    assert_eq!(b.settings().await, ["theme=dark"]);
    assert!(b.lines("SELECT title FROM books").await.is_empty());
    a.run("UPDATE books SET title = 'Middlemarch'").await;
    let report = a.sync(&server).await.unwrap();
    assert!(report.applied.too_large.is_empty(), "{report:#?}");
    b.sync(&server).await.unwrap();
    assert_eq!(b.lines("SELECT title FROM books").await, ["Middlemarch"]);
    // The server lifting its limit lifts the record.
    server.with(|s| s.caps.max_batch_bytes = None);
    a.sync(&server).await.unwrap();
    assert_eq!(
        a.replica.recorded_max_envelope(&mut a.conn).await.unwrap(),
        None
    );
    assert_converged(&mut [a, b]).await;
}

/// The notes of a new book held back for its size wait with it, so no device holds them for a
/// book it lacks; a note added to a book sent before leaves at once, and the book's held edit
/// keeps a remote edit to its other field. Shortened, everything arrives.
#[tokio::test]
async fn rows_naming_a_row_held_for_its_size() {
    let server = Server::new();
    server.with(|s| s.caps.max_batch_bytes = Some(400));
    let [mut a, mut b] = pair(&server).await;
    a.run("INSERT INTO books (id, title) VALUES (1, 'Middlemarch')")
        .await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    let long = "x".repeat(500);
    a.run(&format!(
        "INSERT INTO books (id, title) VALUES (2, '{long}')"
    ))
    .await;
    a.run("INSERT INTO notes (book_id, body) VALUES (2, 'on the new one')")
        .await;
    a.run(&format!("UPDATE books SET title = '{long}' WHERE id = 1"))
        .await;
    a.run("INSERT INTO notes (book_id, body) VALUES (1, 'on the old one')")
        .await;
    b.run("UPDATE books SET year = 1871 WHERE id = 1").await;
    b.sync(&server).await.unwrap();
    let report = a.sync(&server).await.unwrap();
    let held: Vec<_> = report
        .applied
        .too_large
        .iter()
        .map(|t| (t.collection.as_str(), t.key.as_str(), t.field.as_str()))
        .collect();
    assert_eq!(
        held,
        [("books", "[1]", "title"), ("books", "[2]", "title")],
        "{report:#?}"
    );
    assert_eq!(
        a.lines("SELECT length(title) || ' ' || COALESCE(year, '-') FROM books WHERE id = 1")
            .await,
        ["500 1871"]
    );
    let report = b.sync(&server).await.unwrap();
    assert!(report.applied.held.is_empty(), "{report:#?}");
    assert_eq!(
        b.lines("SELECT b.title || ': ' || n.body FROM notes n JOIN books b ON b.id = n.book_id")
            .await,
        ["Middlemarch: on the old one"]
    );
    assert_eq!(b.lines("SELECT title FROM books").await, ["Middlemarch"]);

    a.run("UPDATE books SET title = 'Romola' WHERE id = 2")
        .await;
    a.run("UPDATE books SET title = 'Middlemarch, revised' WHERE id = 1")
        .await;
    let report = a.sync(&server).await.unwrap();
    assert!(report.applied.too_large.is_empty(), "{report:#?}");
    b.sync(&server).await.unwrap();
    assert_eq!(
        b.lines(
            "SELECT b.title || ' ' || COALESCE(b.year, '-') || ': ' || n.body
               FROM notes n JOIN books b ON b.id = n.book_id ORDER BY 1"
        )
        .await,
        [
            "Middlemarch, revised 1871: on the old one",
            "Romola -: on the new one"
        ]
    );
    assert_converged(&mut [a, b]).await;
}

/// A row held back for its size and then deleted sends nothing of it, and a setting, keyed by
/// its fields, is held back as any row is.
#[tokio::test]
async fn a_row_held_for_its_size_then_deleted_leaves_nothing() {
    let server = Server::new();
    server.with(|s| s.caps.max_batch_bytes = Some(400));
    let [mut a, mut b] = pair(&server).await;
    let long = "x".repeat(500);
    a.run(&format!("INSERT INTO books (title) VALUES ('{long}')"))
        .await;
    a.run(&format!("INSERT INTO settings VALUES ('theme', '{long}')"))
        .await;
    a.run(&format!("INSERT INTO settings VALUES ('{long}', 'dark')"))
        .await;
    let report = a.sync(&server).await.unwrap();
    assert_eq!(report.applied.too_large.len(), 3, "{report:#?}");
    a.run("DELETE FROM books").await;
    a.run("DELETE FROM settings").await;
    let report = a.sync(&server).await.unwrap();
    assert!(report.applied.too_large.is_empty(), "{report:#?}");
    assert_eq!(report.sent, 0);
    assert_eq!(
        a.replica.uncollected_rows(&mut a.conn, 10).await.unwrap(),
        0
    );
    b.sync(&server).await.unwrap();
    assert!(b.lines("SELECT title FROM books").await.is_empty());
    assert!(b.settings().await.is_empty());
    assert_converged(&mut [a, b]).await;
}

/// A first install over rows already in the tables, before any sync has recorded the server's
/// limit. Given the limit the server states, the long row is held back there and everything else
/// is sent; once shortened it is sent too. Without it the long value is collected into the
/// outbox, and every sync fails.
#[tokio::test]
async fn a_first_install_given_the_limit_the_server_states_holds_a_long_row_back() {
    let server = Server::new();
    server.with(|s| s.caps.max_batch_bytes = Some(400));
    let long = format!("INSERT INTO books (title) VALUES ('{}')", "x".repeat(500));
    let rows = [
        long.as_str(),
        "INSERT INTO books (title) VALUES ('Middlemarch')",
        "INSERT INTO settings VALUES ('theme', 'dark')",
    ];

    let made = create_library(&server, now).await.unwrap();
    let mut bare = Peer::new_over(made, &rows, Replica::new(registry())).await;
    for _ in 0..2 {
        assert!(matches!(
            bare.sync(&server).await,
            Err(Error::ChangeTooLarge { .. })
        ));
    }

    let limit = max_envelope(&server).await.unwrap();
    assert_eq!(limit, Some(400));
    let made = create_library(&server, now).await.unwrap();
    let joined = join_library(&server, &made.recovery_code(), now)
        .await
        .unwrap();
    let mut a = Peer::new_over(
        made,
        &rows,
        Replica::new(registry()).with_max_envelope(limit),
    )
    .await;
    let mut b = Peer::new(joined).await;
    let report = a.sync(&server).await.unwrap();
    let held: Vec<_> = report
        .applied
        .too_large
        .iter()
        .map(|t| (t.collection.as_str(), t.field.as_str()))
        .collect();
    assert_eq!(held, [("books", "title")], "{report:#?}");
    b.sync(&server).await.unwrap();
    assert_eq!(b.lines("SELECT title FROM books").await, ["Middlemarch"]);
    assert_eq!(b.settings().await, ["theme=dark"]);

    a.run("UPDATE books SET title = 'Romola' WHERE length(title) > 400")
        .await;
    let report = a.sync(&server).await.unwrap();
    assert!(report.applied.too_large.is_empty(), "{report:#?}");
    b.sync(&server).await.unwrap();
    assert_converged(&mut [a, b]).await;
}

#[tokio::test]
async fn the_limit_the_server_states_is_read_before_any_sync() {
    let server = Server::new();
    assert_eq!(max_envelope(&server).await.unwrap(), Some(1 << 20));
    server.with(|s| s.caps.max_batch_bytes = None);
    assert_eq!(max_envelope(&server).await.unwrap(), None);
    server.with(|s| s.caps.max_batch_bytes = Some(10));
    assert!(matches!(
        max_envelope(&server).await,
        Err(Error::MaxBatchTooSmall { max: 10 })
    ));
}

/// The application gives the limit the server states to its first install over a long row, and
/// opens again, installing with a replica given no limit, before its first sync: the row stays
/// held, and the first sync sends everything else.
#[tokio::test]
async fn a_first_install_given_the_limit_holds_a_long_row_back_through_a_reopen() {
    let server = Server::new();
    server.with(|s| s.caps.max_batch_bytes = Some(400));
    let long = format!("INSERT INTO books (title) VALUES ('{}')", "x".repeat(500));
    let rows = [
        long.as_str(),
        "INSERT INTO books (title) VALUES ('Middlemarch')",
    ];
    let limit = max_envelope(&server).await.unwrap();
    let made = create_library(&server, now).await.unwrap();
    let joined = join_library(&server, &made.recovery_code(), now)
        .await
        .unwrap();
    let mut a = Peer::new_over(
        made,
        &rows,
        Replica::new(registry()).with_max_envelope(limit),
    )
    .await;
    a.replica = Replica::new(registry());
    let installed = a.replica.install_reported(&mut a.conn).await.unwrap();
    assert_eq!(installed.too_large.len(), 1);
    let report = a.sync(&server).await.unwrap();
    assert_eq!(report.applied.too_large.len(), 1, "{report:#?}");
    let mut b = Peer::new(joined).await;
    b.sync(&server).await.unwrap();
    assert_eq!(b.lines("SELECT title FROM books").await, ["Middlemarch"]);
}

/// An upgrade discovers a long body in a previously local column. The device can
/// continue syncing in both directions while that note waits for a shorter body.
#[tokio::test]
async fn an_upgrade_declaring_a_field_over_a_long_value_keeps_syncing() {
    use fongo_sync_client::sqlite::{Collection, Registry};
    let without_body = || {
        Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field("title")
                .field("year"),
            Collection::minted("notes", "notes", "id").owner("book_id", "books"),
            Collection::natural("settings", "settings", &["key"])
                .field("key")
                .field("value"),
        ])
        .unwrap()
    };
    let server = Server::new();
    server.with(|s| s.caps.max_batch_bytes = Some(400));
    let made = create_library(&server, now).await.unwrap();
    let joined = join_library(&server, &made.recovery_code(), now)
        .await
        .unwrap();
    let mut a = Peer::new_over(made, &[], Replica::new(without_body())).await;
    let mut b = Peer::new_over(joined, &[], Replica::new(registry())).await;
    a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.run(&format!(
        "INSERT INTO notes (book_id, body) VALUES (1, '{}')",
        "x".repeat(500)
    ))
    .await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    a.replica = Replica::new(registry());
    let installed = a.replica.install_reported(&mut a.conn).await.unwrap();
    assert_eq!(installed.too_large.len(), 1);
    assert_eq!(installed.too_large[0].field, "body");
    for _ in 0..2 {
        holds_the_note(&a.sync(&server).await.unwrap());
    }
    a.run("INSERT INTO settings VALUES ('theme', 'dark')").await;
    b.run("UPDATE books SET year = 1871").await;
    b.sync(&server).await.unwrap();
    holds_the_note(&a.sync(&server).await.unwrap());
    assert_eq!(
        a.lines("SELECT title || ' ' || year || ' ' || length(n.body) FROM books JOIN notes n")
            .await,
        ["Middlemarch 1871 500"]
    );
    b.sync(&server).await.unwrap();
    assert_eq!(b.settings().await, ["theme=dark"]);
    assert_eq!(
        b.lines("SELECT COALESCE(body, '-') FROM notes").await,
        ["-"]
    );
    a.run("UPDATE notes SET body = 'short'").await;
    assert!(a.sync(&server).await.unwrap().applied.too_large.is_empty());
    b.sync(&server).await.unwrap();
    assert_eq!(b.lines("SELECT body FROM notes").await, ["short"]);
    assert_converged(&mut [a, b]).await;
}

/// A change stamped one millisecond short of the last the clock's text form holds, with its
/// counter full, is applied and reported; every device that receives it stamps its later edits in
/// that last millisecond, so a report then names such a device. A device whose clock has issued
/// every reading there stamps each further edit with its last one: it goes on writing and
/// syncing, and the replicas converge, the greater value winning between its own edits.
#[tokio::test]
async fn a_change_at_the_end_of_the_clock_is_reported_and_devices_go_on_writing() {
    const LAST_MS: u64 = 0xFFFF_FFFF_FFFF;
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    let keys = a.credentials.library().clone();
    let mut far = setting("far", LAST_MS - 1);
    for change in &mut far {
        change.clock.counter = u32::MAX;
    }
    server.inject(keys.id, sealed_by(&far, &keys, a.credentials.device()));
    let t = server.with(|s| s.now);
    let report = sync(&mut b.conn, &b.replica, &server, &b.credentials, || t)
        .await
        .unwrap();
    let ahead = report.ahead.map(|x| (x.device, x.by_ms));
    assert_eq!(
        ahead,
        Some((a.credentials.device_id(), LAST_MS - 1 - t * 1000))
    );
    b.run("INSERT INTO settings VALUES ('theme', 'dark')").await;
    sync(&mut b.conn, &b.replica, &server, &b.credentials, || t)
        .await
        .unwrap();
    let report = sync(&mut a.conn, &a.replica, &server, &a.credentials, || t)
        .await
        .unwrap();
    let ahead = report.ahead.map(|x| (x.device, x.by_ms));
    assert_eq!(ahead, Some((b.credentials.device_id(), LAST_MS - t * 1000)));

    // b's clock has issued every reading of the last millisecond.
    b.run(
        "UPDATE fongo_meta SET value = 'ffffffffffffffffffff' || substr(value, 21)
          WHERE key = 'clock'",
    )
    .await;
    for value in ["light", "amber"] {
        b.run(&format!(
            "UPDATE settings SET value = '{value}' WHERE key = 'theme'"
        ))
        .await;
        let report = sync(&mut b.conn, &b.replica, &server, &b.credentials, || t)
            .await
            .unwrap();
        assert_eq!(report.sent, 1, "{value}");
    }
    for _ in 0..2 {
        for peer in [&mut a, &mut b] {
            sync(
                &mut peer.conn,
                &peer.replica,
                &server,
                &peer.credentials,
                || t,
            )
            .await
            .unwrap();
        }
    }
    assert_eq!(b.settings().await, ["far=far", "theme=light"]);
    assert_converged(&mut [a, b]).await;
}
