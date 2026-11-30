//! A library's devices: what the server does with a removed key, listing the devices, and
//! removing one.

#[allow(dead_code)]
mod support;

use fongo_sync_client::protocol::api::{DeviceRecord, ErrorBody, ErrorCode, devices_path};
use fongo_sync_client::protocol::{MemberCheck, SigningKey, sign_request};
use fongo_sync_client::{
    Credentials, Error, Method, Request, Transport, create_library_with, join_library_with,
    list_devices,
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
async fn a_list_without_this_device_or_the_recovery_key_is_malformed() {
    let server = Server::new();
    let (made, _) = two_devices(&server).await;
    let recovery = made.library().recovery_signing_key().verifying_key();
    for hidden in [made.device().verifying_key(), recovery] {
        server.with(|s| s.hidden = vec![hidden]);
        assert!(matches!(
            list_devices(&server, &made, now).await,
            Err(Error::MalformedResponse(_))
        ));
    }
}
