//! A library's devices: what the server does with a removed key, listing the devices, and
//! removing one.

#[allow(dead_code)]
mod support;

use fongo_sync_client::protocol::api::{
    CAPABILITIES_PATH, DeviceRecord, Devices, ErrorBody, ErrorCode, RetireBlobs, Route, Settled,
    devices_path,
};
use fongo_sync_client::protocol::{
    BlobId, DeviceId, MemberCheck, SigningKey, random_request_nonce, sign_request,
};
use fongo_sync_client::{
    Credentials, DeviceList, Error, Feature, Method, Removal, Request, Response, Standing,
    Transport, create_library_with, join_library_with, list_devices, remove_device,
    remove_this_device_and_discard,
};
use support::{NOW, Peer, Server, now};

/// A request to `target` signed by `key`, with the device header naming `as_device`'s key.
fn signed(
    key: &SigningKey,
    as_device: &SigningKey,
    method: Method,
    target: String,
    nonce: u8,
) -> Request {
    let mut auth = sign_request(key, method.as_str(), &target, &[], NOW, [nonce; 16]);
    auth.device = fongo_sync_client::protocol::DeviceId::of(&as_device.verifying_key());
    Request {
        method,
        target,
        headers: auth.headers().to_vec(),
        body: Vec::new(),
    }
}

/// The code a request is refused with, or `None` for a 2xx.
async fn refusal(server: &Server, request: Request) -> Option<ErrorCode> {
    let response = server.send(request).await.unwrap();
    if (200..300).contains(&response.status) {
        return None;
    }
    let body: ErrorBody = serde_json::from_slice(&response.body).unwrap();
    Some(body.code)
}

fn record(server: &Server, credentials: &Credentials) -> DeviceRecord {
    let key = credentials.device().verifying_key();
    server.with(|s| {
        s.libraries[&credentials.library_id()]
            .devices
            .iter()
            .find(|d| d.public_key == key)
            .cloned()
            .expect("the device is listed")
    })
}

/// Creates a library and joins a second device to it.
async fn two_devices(server: &Server) -> (Credentials, Credentials) {
    let made = Credentials::for_new_library().unwrap();
    create_library_with(server, &made, now).await.unwrap();
    let joined = Credentials::for_recovery_code(&made.recovery_code()).unwrap();
    join_library_with(server, &joined, now).await.unwrap();
    (made, joined)
}

fn assert_standing(result: Result<impl std::fmt::Debug, Error>, code: ErrorCode) {
    match result {
        Err(Error::Server { code: got, .. }) if got == code => {}
        other => panic!("expected {code:?}, got {other:?}"),
    }
}

/// The in-memory server refuses a removed key on every route, reads and the device list included,
/// but only once its request authenticates; a request it serves moves `last_seen`, a refused one
/// does not.
#[tokio::test]
async fn the_server_refuses_a_removed_key_once_its_request_authenticates() {
    let server = Server::new();
    let (made, joined) = two_devices(&server).await;
    let mut peer = Peer::new(joined.clone()).await;
    peer.sync(&server).await.unwrap();
    server.mark_removed(made.library_id(), joined.device().verifying_key());
    server.with(|s| {
        let library = s.libraries.get_mut(&made.library_id()).unwrap();
        for d in &mut library.devices {
            d.last_seen = None;
        }
    });

    // Signed by another key under the removed device's id: refused for the signature, and not
    // seen.
    let other = SigningKey::from_bytes(&[7; 32]);
    let forged = signed(
        &other,
        joined.device(),
        Method::Get,
        devices_path(made.library_id()),
        1,
    );
    let code = refusal(&server, forged).await;
    assert!(code.is_some() && code != Some(ErrorCode::DeviceRemoved));
    assert_eq!(record(&server, &joined).last_seen, None);

    let genuine = signed(
        joined.device(),
        joined.device(),
        Method::Get,
        devices_path(made.library_id()),
        2,
    );
    assert_eq!(
        refusal(&server, genuine).await,
        Some(ErrorCode::DeviceRemoved)
    );
    assert_eq!(record(&server, &joined).last_seen, None);
    let served = signed(
        made.device(),
        made.device(),
        Method::Get,
        devices_path(made.library_id()),
        3,
    );
    assert_eq!(refusal(&server, served).await, None);
    assert_eq!(record(&server, &made).last_seen, Some(NOW - NOW % 3600));

    assert_standing(peer.sync(&server).await, ErrorCode::DeviceRemoved);
    peer.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    assert_standing(peer.sync(&server).await, ErrorCode::DeviceRemoved);
    assert!(server.log(made.library_id()).is_empty());
}

/// A server that bounds its device records refuses a new key once the library has that many,
/// removed ones included, while a removed key is restored without a new record.
#[tokio::test]
async fn a_bound_on_device_records_refuses_a_new_key_but_not_a_restore() {
    let server = Server::new();
    server.with(|s| s.max_device_records = Some(2));
    let (made, joined) = two_devices(&server).await;
    server.mark_removed(made.library_id(), joined.device().verifying_key());

    let third = Credentials::for_recovery_code(&made.recovery_code()).unwrap();
    assert_standing(
        join_library_with(&server, &third, now).await,
        ErrorCode::DeviceLimit,
    );
    join_library_with(&server, &joined, now).await.unwrap();
    assert!(!record(&server, &joined).removed);
    let count = server.with(|s| s.libraries[&made.library_id()].devices.len());
    assert_eq!(count, 3);
}

fn hour(at: u64) -> Option<u64> {
    Some(at - at % 3600)
}

/// The list holds every device but the recovery key, in the order they were added, says which
/// is this one, which are removed and when each was last seen, checks each membership proof,
/// and carries the server's bound on devices.
#[tokio::test]
async fn the_list_leaves_out_the_recovery_key_and_marks_this_device() {
    let server = Server::new();
    server.with(|s| s.caps.max_devices = Some(5));
    let clock = || server.time();
    let (made, joined) = two_devices(&server).await;
    let third = Credentials::for_recovery_code(&made.recovery_code()).unwrap();
    join_library_with(&server, &third, now).await.unwrap();
    list_devices(&server, &third, now).await.unwrap();
    server.mark_removed(made.library_id(), third.device().verifying_key());
    server.advance(3 * 3600);

    let list = list_devices(&server, &made, clock).await.unwrap();
    let ids: Vec<_> = list.devices.iter().map(|d| d.id).collect();
    assert_eq!(
        ids,
        [made.device_id(), joined.device_id(), third.device_id()]
    );
    let flags: Vec<_> = list
        .devices
        .iter()
        .map(|d| (d.this_device, d.removed, d.last_seen, d.member))
        .collect();
    assert_eq!(
        flags,
        [
            (true, false, hour(server.time()), MemberCheck::Valid),
            (false, false, None, MemberCheck::Valid),
            (false, true, hour(NOW), MemberCheck::Valid),
        ]
    );
    assert_eq!(list.live().count(), 2);
    assert_eq!(list.max_devices, Some(5));
}

#[tokio::test]
async fn a_server_that_keeps_no_proofs_lists_every_member_absent() {
    let server = Server::new();
    server.with(|s| s.stored_proof = Some(None));
    let (made, _) = two_devices(&server).await;
    let list = list_devices(&server, &made, now).await.unwrap();
    assert_eq!(list.devices.len(), 2);
    assert!(list.devices.iter().all(|d| d.member == MemberCheck::Absent));
}

#[tokio::test]
async fn a_list_without_the_recovery_key_is_malformed() {
    let server = Server::new();
    let (made, _) = two_devices(&server).await;
    let recovery = made.library().recovery_signing_key().verifying_key();
    server.with(|s| s.hidden = vec![recovery]);
    assert!(matches!(
        list_devices(&server, &made, now).await,
        Err(Error::MalformedResponse(_))
    ));
}

/// A list that lacks this device, or lists it removed, though the server answered this device,
/// is told apart from other malformed lists, and read as the refusal a server that knew would
/// have sent.
#[tokio::test]
async fn a_list_without_this_device_or_listing_it_removed_says_so() {
    let server = Server::new();
    let (made, _) = two_devices(&server).await;
    server.with(|s| s.hidden = vec![made.device().verifying_key()]);
    let error = list_devices(&server, &made, now).await.unwrap_err();
    assert!(
        matches!(error, Error::NotListed { removed: false }),
        "{error:?}"
    );
    assert_eq!(error.standing(), Some(Standing::NotAMember));
    server.with(|s| s.hidden.clear());
    let mut listed = devices_of(&server, &made);
    mark(&mut listed, made.device_id());
    server.respond(move |request| {
        (request.method == Method::Get && request.target.ends_with("/devices")).then(|| Response {
            status: 200,
            headers: Vec::new(),
            body: serde_json::to_vec(&listed).unwrap(),
        })
    });
    let error = list_devices(&server, &made, now).await.unwrap_err();
    assert!(
        matches!(error, Error::NotListed { removed: true }),
        "{error:?}"
    );
    assert_eq!(error.standing(), Some(Standing::DeviceRemoved));
}

/// A server that offers removal.
fn removing() -> Server {
    let server = Server::new();
    server.with(|s| s.caps.device_removal = true);
    server
}

fn removed(result: Result<Removal, Error>) -> DeviceList {
    match result {
        Ok(Removal::Removed(list)) => list,
        other => panic!("expected another device removed, got {other:?}"),
    }
}

fn holds(peer_dump: &[String], title: &str) -> bool {
    peer_dump.iter().any(|line| line.contains(title))
}

/// A removed device can neither read nor send, keeps what it had not sent, and sends it once it
/// rejoins with its stored credentials; a device that joins while it is removed still applies
/// the envelopes it appended before.
#[tokio::test]
async fn a_removed_device_can_do_nothing_and_loses_nothing() {
    let server = removing();
    let (made, joined) = two_devices(&server).await;
    let third = Credentials::for_recovery_code(&made.recovery_code()).unwrap();
    join_library_with(&server, &third, now).await.unwrap();
    let id = made.library_id();
    let mut a = Peer::new(made.clone()).await;
    let mut b = Peer::new(joined.clone()).await;
    let mut c = Peer::new(third).await;
    b.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    for peer in [&mut a, &mut b, &mut c] {
        peer.sync(&server).await.unwrap();
    }
    b.run("INSERT INTO books (title) VALUES ('Persuasion')")
        .await;

    let list = removed(remove_device(&server, &made, joined.device_id(), now).await);
    let b_listed = list.devices.iter().find(|d| d.id == joined.device_id());
    assert!(b_listed.unwrap().removed);
    assert_eq!(
        server.with(|s| s.closed.clone()),
        [(id, joined.device_id())]
    );
    c.run("INSERT INTO books (title) VALUES ('Emma')").await;
    c.sync(&server).await.unwrap();

    let log = server.log(id);
    let error = b.sync(&server).await.unwrap_err();
    assert_eq!(error.standing(), Some(Standing::DeviceRemoved));
    assert_eq!(server.log(id), log);
    assert!(!b.replica.nothing_pending(&mut b.conn).await.unwrap());
    let dump = b.dump().await;
    assert!(holds(&dump, "Persuasion") && !holds(&dump, "Emma"));

    let late = Credentials::for_recovery_code(&made.recovery_code()).unwrap();
    join_library_with(&server, &late, now).await.unwrap();
    let mut d = Peer::new(late).await;
    d.sync(&server).await.unwrap();
    let dump = d.dump().await;
    assert!(holds(&dump, "Middlemarch") && holds(&dump, "Emma"));

    join_library_with(&server, &joined, now).await.unwrap();
    let report = b.sync(&server).await.unwrap();
    assert!(report.sent > 0);
    let mut peers = [a, b, c, d];
    support::settle(&mut peers, &server).await;
    let rows = support::assert_converged(&mut peers).await;
    assert_eq!(rows.len(), 3);
}

/// A removal whose response was lost is repeated with the same answer; an id the library never
/// listed changes nothing; the recovery key cannot be removed; an answer that still lists the
/// device is refused.
#[tokio::test]
async fn removing_another_device_is_idempotent_and_checked() {
    let server = removing();
    let (made, joined) = two_devices(&server).await;
    let third = Credentials::for_recovery_code(&made.recovery_code()).unwrap();
    join_library_with(&server, &third, now).await.unwrap();

    // A device names itself only by a call of its own, which can look for what it would lose.
    let named = remove_device(&server, &third, third.device_id(), now).await;
    assert!(matches!(named, Err(Error::ThisDevice)), "{named:?}");
    assert!(!record(&server, &third).removed);

    server.lose_at(2);
    assert!(matches!(
        remove_device(&server, &made, joined.device_id(), now).await,
        Err(Error::Transport(_))
    ));
    server.behave();
    let first = removed(remove_device(&server, &made, joined.device_id(), now).await);
    let again = removed(remove_device(&server, &made, joined.device_id(), now).await);
    assert_eq!(first, again);
    assert_eq!(first.live().count(), 2);

    let unknown = DeviceId::of(&SigningKey::from_bytes(&[9; 32]).verifying_key());
    match remove_device(&server, &made, unknown, now).await {
        Ok(Removal::NotListed(list)) => assert_eq!(list, first),
        other => panic!("expected the id to be reported as not listed, got {other:?}"),
    }

    let recovery = DeviceId::of(&made.library().recovery_signing_key().verifying_key());
    assert_standing(
        remove_device(&server, &made, recovery, now).await,
        ErrorCode::Forbidden,
    );

    answer_removal_with(&server, devices_of(&server, &made), |_| {});
    assert!(matches!(
        remove_device(&server, &made, third.device_id(), now).await,
        Err(Error::MalformedResponse(_))
    ));
}

fn devices_of(server: &Server, credentials: &Credentials) -> Devices {
    server.with(|s| Devices {
        devices: s.libraries[&credentials.library_id()].devices.clone(),
    })
}

/// Answers every removal with `devices`, changed by `change`, in place of the server.
fn answer_removal_with(server: &Server, mut devices: Devices, change: impl FnOnce(&mut Devices)) {
    change(&mut devices);
    server.respond(move |request| {
        request
            .target
            .ends_with("/devices/remove")
            .then(|| Response {
                status: 200,
                headers: Vec::new(),
                body: serde_json::to_vec(&devices).unwrap(),
            })
    });
}

fn mark(devices: &mut Devices, id: DeviceId) {
    for d in &mut devices.devices {
        if DeviceId::of(&d.public_key) == id {
            d.removed = true;
        }
    }
}

/// An answer that leaves out a device the library listed reports it not listed, never removed:
/// a server keeps removed records, so the device was not removed.
#[tokio::test]
async fn an_answer_that_leaves_out_the_device_does_not_report_it_removed() {
    let server = removing();
    let (made, joined) = two_devices(&server).await;
    answer_removal_with(&server, devices_of(&server, &made), |list| {
        list.devices
            .retain(|d| DeviceId::of(&d.public_key) != joined.device_id())
    });
    match remove_device(&server, &made, joined.device_id(), now).await {
        Ok(Removal::NotListed(list)) => assert!(list.devices.iter().all(|d| !d.removed)),
        other => panic!("expected the device reported not listed, got {other:?}"),
    }
}

/// Removing this device, an answer is refused unless it lists this device removed and the
/// library's recovery key.
#[tokio::test]
async fn an_answer_to_removing_this_device_is_checked() {
    let server = removing();
    let (made, joined) = two_devices(&server).await;
    let me = joined.device_id();
    let answers: [fn(&mut Devices, DeviceId); 3] = [
        |_, _| {},
        |list, me| list.devices.retain(|d| DeviceId::of(&d.public_key) != me),
        |list, me| {
            list.devices.retain(|d| !d.recovery);
            mark(list, me);
        },
    ];
    for change in answers {
        answer_removal_with(&server, devices_of(&server, &made), |list| change(list, me));
        let got = remove_this_device_and_discard(&server, &joined, now).await;
        assert!(matches!(got, Err(Error::MalformedResponse(_))), "{got:?}");
    }
    assert!(!record(&server, &joined).removed);
}

/// Removing another device, an answer that lists this device removed, or a refusal saying so,
/// is not a removal.
#[tokio::test]
async fn removing_another_device_fails_when_the_answer_says_this_one_is_removed() {
    let server = removing();
    let (made, joined) = two_devices(&server).await;
    answer_removal_with(&server, devices_of(&server, &made), |list| {
        mark(list, made.device_id());
        mark(list, joined.device_id());
    });
    let error = remove_device(&server, &made, joined.device_id(), now)
        .await
        .unwrap_err();
    assert!(
        matches!(error, Error::NotListed { removed: true }),
        "{error:?}"
    );
    assert_eq!(error.standing(), Some(Standing::DeviceRemoved));
    answer_removal_with(&server, devices_of(&server, &made), |list| {
        list.devices
            .retain(|d| DeviceId::of(&d.public_key) != made.device_id());
        mark(list, joined.device_id());
    });
    let error = remove_device(&server, &made, joined.device_id(), now)
        .await
        .unwrap_err();
    assert!(
        matches!(error, Error::NotListed { removed: false }),
        "{error:?}"
    );
    assert_eq!(error.standing(), Some(Standing::NotAMember));
    server.respond(|request| {
        request
            .target
            .ends_with("/devices/remove")
            .then(|| Response {
                status: 401,
                headers: Vec::new(),
                body: serde_json::to_vec(&ErrorBody::new(ErrorCode::DeviceRemoved)).unwrap(),
            })
    });
    let error = remove_device(&server, &made, joined.device_id(), now)
        .await
        .unwrap_err();
    assert_eq!(error.standing(), Some(Standing::DeviceRemoved));
}

/// A device may remove itself, and a repeat after a lost response says the same; a device that
/// another removed is refused when it tries to remove a third.
#[tokio::test]
async fn removing_this_device_counts_as_done_once_the_server_refuses_it() {
    let server = removing();
    let (made, joined) = two_devices(&server).await;
    let third = Credentials::for_recovery_code(&made.recovery_code()).unwrap();
    join_library_with(&server, &third, now).await.unwrap();

    // A device names itself only by a call of its own, which can look for what it would lose.
    let named = remove_device(&server, &third, third.device_id(), now).await;
    assert!(matches!(named, Err(Error::ThisDevice)), "{named:?}");
    assert!(!record(&server, &third).removed);

    server.lose_at(2);
    assert!(matches!(
        remove_this_device_and_discard(&server, &third, now).await,
        Err(Error::Transport(_))
    ));
    server.behave();
    assert_eq!(
        remove_this_device_and_discard(&server, &third, now)
            .await
            .unwrap(),
        Removal::ThisDevice
    );
    assert!(record(&server, &third).removed);

    removed(remove_device(&server, &joined, made.device_id(), now).await);
    assert_standing(
        remove_device(&server, &made, joined.device_id(), now).await,
        ErrorCode::DeviceRemoved,
    );
    assert!(!record(&server, &joined).removed);

    assert_eq!(
        remove_this_device_and_discard(&server, &joined, now)
            .await
            .unwrap(),
        Removal::ThisDevice
    );
    assert_eq!(
        server.with(|s| s.closed.len()),
        3,
        "each removal closes the removed device's channel once"
    );
}

/// A removed device is restored only into a free slot, and keeps its record: a bound on records
/// refuses a new key while the restore succeeds.
#[tokio::test]
async fn rejoining_needs_a_free_slot_and_no_new_record() {
    let server = removing();
    server.with(|s| s.caps.max_devices = Some(2));
    let (made, joined) = two_devices(&server).await;
    removed(remove_device(&server, &made, joined.device_id(), now).await);
    let third = Credentials::for_recovery_code(&made.recovery_code()).unwrap();
    join_library_with(&server, &third, now).await.unwrap();
    let error = join_library_with(&server, &joined, now).await.unwrap_err();
    assert_eq!(error.standing(), Some(Standing::DeviceLimit));
    assert!(record(&server, &joined).removed);

    let server = removing();
    server.with(|s| s.max_device_records = Some(2));
    let (made, joined) = two_devices(&server).await;
    removed(remove_device(&server, &made, joined.device_id(), now).await);
    let third = Credentials::for_recovery_code(&made.recovery_code()).unwrap();
    let error = join_library_with(&server, &third, now).await.unwrap_err();
    assert_eq!(error.standing(), Some(Standing::DeviceLimit));
    join_library_with(&server, &joined, now).await.unwrap();
    assert!(!record(&server, &joined).removed);
}

#[tokio::test]
async fn removal_is_not_asked_of_a_server_that_does_not_offer_it() {
    let server = Server::new();
    let (made, joined) = two_devices(&server).await;
    let before = server.with(|s| s.requests.len());
    assert!(matches!(
        remove_device(&server, &made, joined.device_id(), now).await,
        Err(Error::NotOffered(Feature::DeviceRemoval))
    ));
    let sent = server.with(|s| s.requests[before..].to_vec());
    assert_eq!(sent, [(Method::Get, CAPABILITIES_PATH.to_owned())]);
    assert!(!record(&server, &joined).removed);
}

/// Two databases on one set of credentials, as a phone restored from a backup of another, are
/// one device to the server: removing it stops both, and rejoining from either restores both.
#[tokio::test]
async fn a_backup_twin_is_removed_and_restored_with_its_original() {
    let server = removing();
    let (made, joined) = two_devices(&server).await;
    let mut original = Peer::new(joined.clone()).await;
    let mut twin = Peer::new(joined.clone()).await;
    original.sync(&server).await.unwrap();
    twin.sync(&server).await.unwrap();

    removed(remove_device(&server, &made, joined.device_id(), now).await);
    for peer in [&mut original, &mut twin] {
        let error = peer.sync(&server).await.unwrap_err();
        assert_eq!(error.standing(), Some(Standing::DeviceRemoved));
    }
    join_library_with(&server, &twin.credentials, now)
        .await
        .unwrap();
    original.sync(&server).await.unwrap();
    twin.sync(&server).await.unwrap();
}

/// Retires `blob` through `through`, signed by `credentials`' device at the server's time.
async fn retire(server: &Server, credentials: &Credentials, blob: BlobId, through: u64) {
    let retire = RetireBlobs {
        through,
        ids: vec![blob],
    };
    let route = Route::BlobsRetire(credentials.library_id());
    post(server, credentials, route, &retire).await;
}

/// Posts `body` to `route`, signed by `credentials`' device at the server's time.
async fn post<B: serde::Serialize>(
    server: &Server,
    credentials: &Credentials,
    route: Route,
    body: &B,
) {
    let target = route.path();
    let body = serde_json::to_vec(body).unwrap();
    let nonce = random_request_nonce().unwrap();
    let auth = sign_request(
        credentials.device(),
        "POST",
        &target,
        &body,
        server.time(),
        nonce,
    );
    let mut headers = vec![("content-type", "application/json".to_owned())];
    headers.extend(auth.headers());
    let request = Request {
        method: Method::Post,
        target,
        headers,
        body,
    };
    assert_eq!(refusal(server, request).await, None);
}

/// A device that never settles holds back deleting a retired file for good; once it is removed it
/// no longer does, and once it is restored the server waits for it again.
#[tokio::test]
async fn a_removed_device_no_longer_holds_back_deleting_files() {
    let server = removing();
    server.set_blobs(true);
    let clock = || server.time();
    let wait = 8 * 86_400;
    let (made, joined) = two_devices(&server).await;
    let id = made.library_id();
    let mut a = Peer::new(made.clone()).await;
    a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.sync(&server).await.unwrap();
    let head = server.log(id).len() as u64;
    // The rows name no file, so the sync did not report, as it would had they named these.
    let settled = Settled { seq: head };
    post(&server, &made, Route::Settled(id), &settled).await;

    let first = BlobId([1; 32]);
    server.complete_directly(id, first);
    retire(&server, &made, first, head).await;
    server.advance(wait);
    assert!(server.sweep(id).is_empty());

    removed(remove_device(&server, &made, joined.device_id(), clock).await);
    let deleted: Vec<_> = server.sweep(id).iter().map(|d| d.id).collect();
    assert_eq!(deleted, [first]);

    let second = BlobId([2; 32]);
    server.complete_directly(id, second);
    retire(&server, &made, second, head).await;
    join_library_with(&server, &joined, clock).await.unwrap();
    server.advance(wait);
    assert!(server.sweep(id).is_empty());
}
