//! A server that requires an entitlement: creating a library with one, repeating a create whose
//! response was lost whatever order the server checks in, and a library whose entitlement lapses.

#[allow(dead_code)]
mod support;

use std::sync::{Arc, Mutex};

use fongo_sync_client::protocol::api::{
    Appended, BINARY_CONTENT_TYPE, CAPABILITIES_PATH, ErrorCode, LIBRARIES_PATH, batches_path,
};
use fongo_sync_client::protocol::{random_request_nonce, sign_request};
use fongo_sync_client::{
    Credentials, Error, Feature, Method, Registered, Request, Standing, SyncReport, Transport,
    create_library_with, create_library_with_entitlement, join_library_with, library_status,
    present_entitlement, sync,
};
use support::{NOW, Peer, Server, now};

const HOUR: u64 = 3600;
const DAY: u64 = 86_400;

fn is_create(request: &Request) -> bool {
    request.method == Method::Post && request.target == LIBRARIES_PATH
}

/// A server that requires an entitlement to create a library.
fn requiring() -> Server {
    let server = Server::new();
    server.with(|s| s.requires_entitlement = true);
    server
}

fn holds(server: &Server, credentials: &Credentials) -> bool {
    server.with(|s| s.libraries.contains_key(&credentials.library_id()))
}

fn assert_refused(result: Result<Registered, Error>, code: ErrorCode) {
    match result {
        Err(Error::Server { code: got, .. }) if got == code => {}
        other => panic!("expected {code:?}, got {other:?}"),
    }
}

/// The JSON body of every create the server receives.
fn record_creates(server: &Server) -> Arc<Mutex<Vec<serde_json::Value>>> {
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let seen = bodies.clone();
    server.respond(move |request| {
        if is_create(request) {
            seen.lock()
                .unwrap()
                .push(serde_json::from_slice(&request.body).unwrap());
        }
        None
    });
    bodies
}

#[tokio::test]
async fn a_create_without_a_valid_token_is_refused_and_creates_nothing() {
    for policy_first in [false, true] {
        let server = requiring();
        server.with(|s| s.policy_first = policy_first);
        let clock = || server.time();
        let made = Credentials::for_new_library().unwrap();

        assert_refused(
            create_library_with(&server, &made, clock).await,
            ErrorCode::NotEntitled,
        );
        let other = Credentials::for_new_library().unwrap();
        let theirs = server.issue(other.library_id(), NOW + 30 * DAY, NOW, NOW + HOUR);
        assert_refused(
            create_library_with_entitlement(&server, &made, &theirs, clock).await,
            ErrorCode::NotEntitled,
        );
        assert_refused(
            create_library_with_entitlement(&server, &made, "not a token", clock).await,
            ErrorCode::NotEntitled,
        );
        let expired = server.issue(made.library_id(), NOW + 30 * DAY, NOW, NOW + HOUR);
        server.advance(HOUR);
        assert_refused(
            create_library_with_entitlement(&server, &made, &expired, clock).await,
            ErrorCode::NotEntitled,
        );
        assert!(!holds(&server, &made));
    }
}

#[tokio::test]
async fn a_valid_token_creates_the_library_and_is_sent_only_when_given() {
    let server = requiring();
    let bodies = record_creates(&server);
    let made = Credentials::for_new_library().unwrap();
    let token = server.issue(made.library_id(), NOW + 30 * DAY, NOW, NOW + HOUR);
    create_library_with_entitlement(&server, &made, &token, || server.time())
        .await
        .unwrap();
    assert!(holds(&server, &made));
    assert_eq!(bodies.lock().unwrap()[0]["entitlement"], token.as_str());

    // A server that requires none takes a create without one, which carries no such key.
    let server = Server::new();
    let bodies = record_creates(&server);
    let made = Credentials::for_new_library().unwrap();
    create_library_with(&server, &made, || server.time())
        .await
        .unwrap();
    assert!(bodies.lock().unwrap()[0].get("entitlement").is_none());
}

/// A create whose response was lost is repeated after its token expired, and succeeds with one
/// library whether the server checks the library's existence or the token first.
#[tokio::test]
async fn a_lost_create_is_repeated_with_an_expired_token_in_either_order() {
    for policy_first in [false, true] {
        let server = requiring();
        server.with(|s| s.policy_first = policy_first);
        let clock = || server.time();
        let made = Credentials::for_new_library().unwrap();
        let token = server.issue(made.library_id(), NOW + 30 * DAY, NOW, NOW + HOUR);
        server.lose_at(2);
        match create_library_with_entitlement(&server, &made, &token, clock).await {
            Err(Error::Transport(_)) => {}
            other => panic!("expected the response to be lost, got {other:?}"),
        }
        assert!(holds(&server, &made));
        server.behave();
        server.advance(2 * HOUR);
        let first = server.count(Method::Post, LIBRARIES_PATH);
        create_library_with_entitlement(&server, &made, &token, clock)
            .await
            .unwrap();
        create_library_with(&server, &made, clock).await.unwrap();
        assert_eq!(server.count(Method::Post, LIBRARIES_PATH), first + 2);
        assert_eq!(server.with(|s| s.libraries.len()), 1);
    }
}

/// The repeat counts as a success only when the device list holds both this device and the
/// recovery key, as for a library that exists.
#[tokio::test]
async fn a_refused_repeat_needs_the_recovery_key_listed() {
    let server = requiring();
    server.with(|s| s.policy_first = true);
    let clock = || server.time();
    let made = Credentials::for_new_library().unwrap();
    let token = server.issue(made.library_id(), NOW + 30 * DAY, NOW, NOW + HOUR);
    server.lose_at(2);
    assert!(
        create_library_with_entitlement(&server, &made, &token, clock)
            .await
            .is_err()
    );
    server.behave();
    server.advance(2 * HOUR);
    let recovery = made.library().recovery_signing_key().verifying_key();
    server.with(|s| s.hidden.push(recovery));
    assert_refused(
        create_library_with_entitlement(&server, &made, &token, clock).await,
        ErrorCode::NotEntitled,
    );
}

async fn sync_now(peer: &mut Peer, server: &Server) -> Result<SyncReport, Error> {
    sync(
        &mut peer.conn,
        &peer.replica,
        server,
        &peer.credentials,
        || server.time(),
    )
    .await
}

/// Once the entitlement lapses the library is read-only: a sync still receives, and keeps this
/// device's envelope until a newer token is presented, while a stale or unverifiable one changes
/// nothing.
#[tokio::test]
async fn a_lapsed_library_receives_and_keeps_its_edits_until_renewed() {
    let server = requiring();
    server.set_blobs(true);
    let clock = || server.time();
    let made = Credentials::for_new_library().unwrap();
    let id = made.library_id();
    let token = server.issue(id, NOW + DAY, NOW, NOW + HOUR);
    create_library_with_entitlement(&server, &made, &token, clock)
        .await
        .unwrap();
    assert!(
        library_status(&server, &made, clock)
            .await
            .unwrap()
            .entitled
    );
    let joined = Credentials::for_recovery_code(&made.recovery_code()).unwrap();
    join_library_with(&server, &joined, clock).await.unwrap();
    let mut a = Peer::new(made.clone()).await;
    let mut b = Peer::new(joined).await;
    sync_now(&mut a, &server).await.unwrap();
    b.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    sync_now(&mut b, &server).await.unwrap();
    a.run("INSERT INTO books (title) VALUES ('Persuasion')")
        .await;

    server.advance(DAY + 1);
    let lapsed = library_status(&server, &made, clock).await.unwrap();
    assert!(!lapsed.entitled);
    let held = server.log(id).len();
    b.run("INSERT INTO books (title) VALUES ('Emma')").await;
    let error = sync_now(&mut b, &server).await.unwrap_err();
    assert_eq!(error.standing(), Some(Standing::NotEntitled));
    let error = sync_now(&mut a, &server).await.unwrap_err();
    assert_eq!(error.standing(), Some(Standing::NotEntitled));
    assert_eq!(server.log(id).len(), held);
    assert!(a.dump().await.iter().any(|l| l.contains("Middlemarch")));

    // An envelope the log holds, appended again, is recognised and answered with its place; a
    // library both lapsed and full is refused for being full.
    let first = server.log(id)[0].clone();
    let again = append(&server, &b.credentials, first).await;
    assert_eq!(again.status, 200);
    let appended: Appended = serde_json::from_slice(&again.body).unwrap();
    assert_eq!((appended.seq, server.log(id).len()), (1, held));
    let bytes: usize = server.log(id).iter().map(Vec::len).sum();
    server.with(|s| s.caps.max_library_bytes = Some(bytes as u64));
    let error = sync_now(&mut a, &server).await.unwrap_err();
    assert_eq!(error.standing(), Some(Standing::LibraryFull));
    server.with(|s| s.caps.max_library_bytes = None);

    // A token issued before the one held changes nothing, even with a later date; one the server
    // cannot verify is refused.
    let now = server.time();
    let older = server.issue(id, now + 30 * DAY, NOW - 1, now + HOUR);
    let status = present_entitlement(&server, &made, &older, clock)
        .await
        .unwrap();
    assert_eq!(status, lapsed);
    let error = present_entitlement(&server, &made, "not a token", clock)
        .await
        .unwrap_err();
    assert_eq!(error.standing(), Some(Standing::NotEntitled));
    assert!(
        !library_status(&server, &made, clock)
            .await
            .unwrap()
            .entitled
    );

    let renewed = server.issue(id, now + 30 * DAY, now, now + HOUR);
    let status = present_entitlement(&server, &made, &renewed, clock)
        .await
        .unwrap();
    assert!(status.entitled);
    let report = sync_now(&mut a, &server).await.unwrap();
    assert!(report.sent > 0);
    assert_eq!(server.log(id).len(), held + 1);
    sync_now(&mut b, &server).await.unwrap();
    sync_now(&mut a, &server).await.unwrap();
    let dump = a.dump().await;
    assert_eq!(dump.len(), 3);
    assert_eq!(dump, b.dump().await);
}

/// On a server that does not offer files, the status and presenting an entitlement are not
/// asked for: only the capabilities are read.
#[tokio::test]
async fn status_is_not_asked_of_a_server_that_does_not_offer_it() {
    let server = Server::new();
    let made = Credentials::for_new_library().unwrap();
    create_library_with(&server, &made, now).await.unwrap();
    let before = server.with(|s| s.requests.len());
    assert!(matches!(
        library_status(&server, &made, now).await,
        Err(Error::NotOffered(Feature::LibraryStatus))
    ));
    assert!(matches!(
        present_entitlement(&server, &made, "token", now).await,
        Err(Error::NotOffered(Feature::LibraryStatus))
    ));
    let sent = server.with(|s| s.requests[before..].to_vec());
    assert_eq!(sent, vec![(Method::Get, CAPABILITIES_PATH.to_owned()); 2]);
}

/// A plain append of `envelope`, signed by `credentials`' device at the server's time.
async fn append(
    server: &Server,
    credentials: &Credentials,
    envelope: Vec<u8>,
) -> fongo_sync_client::Response {
    let target = batches_path(credentials.library_id());
    let auth = sign_request(
        credentials.device(),
        "POST",
        &target,
        &envelope,
        server.time(),
        random_request_nonce().unwrap(),
    );
    let mut headers = vec![("content-type", BINARY_CONTENT_TYPE.to_owned())];
    headers.extend(auth.headers());
    server
        .send(Request {
            method: Method::Post,
            target,
            headers,
            body: envelope,
        })
        .await
        .unwrap()
}
