//! A server that requires an entitlement: creating a library with one, repeating a create whose
//! response was lost whatever order the server checks in, and a library whose entitlement lapses.

#[allow(dead_code)]
mod support;

use std::sync::{Arc, Mutex};

use fongo_sync_client::protocol::api::{ErrorCode, LIBRARIES_PATH};
use fongo_sync_client::{
    Credentials, Error, Method, Registered, Request, create_library_with,
    create_library_with_entitlement,
};
use support::{NOW, Server};

const HOUR: u64 = 3600;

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
        let theirs = server.issue(other.library_id(), NOW + 30 * 86_400, NOW, NOW + HOUR);
        assert_refused(
            create_library_with_entitlement(&server, &made, &theirs, clock).await,
            ErrorCode::NotEntitled,
        );
        assert_refused(
            create_library_with_entitlement(&server, &made, "not a token", clock).await,
            ErrorCode::NotEntitled,
        );
        let expired = server.issue(made.library_id(), NOW + 30 * 86_400, NOW, NOW + HOUR);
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
    let token = server.issue(made.library_id(), NOW + 30 * 86_400, NOW, NOW + HOUR);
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
        let token = server.issue(made.library_id(), NOW + 30 * 86_400, NOW, NOW + HOUR);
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
    let token = server.issue(made.library_id(), NOW + 30 * 86_400, NOW, NOW + HOUR);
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
