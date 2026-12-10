use std::io::{Read, Write};
use std::net::TcpStream;

use fongo_sync_client::protocol::api::{Capabilities, ErrorBody, ErrorCode, devices_path};
use fongo_sync_client::protocol::sign_request;
use fongo_sync_client::sqlite::core::Value;
use fongo_sync_client::sqlite::{Collection, Registry, Replica};
use fongo_sync_client::{Credentials, Error, Method, Request, Response, Transport};
use fongo_sync_testkit::http::{self, HttpResponse};
use fongo_sync_testkit::{
    Device, Endpoint, TestServer, assert_converged, join, new_library, settle,
};

const SCHEMA: [&str; 3] = [
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, year INTEGER)",
    "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, \
     book_id INTEGER REFERENCES books(id) ON DELETE CASCADE)",
    "CREATE TABLE settings (key TEXT NOT NULL PRIMARY KEY, value TEXT)",
];

fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("year"),
        Collection::minted("notes", "notes", "id")
            .owner("book_id", "books")
            .field("body"),
        Collection::natural("settings", "settings", &["key"])
            .field("key")
            .field("value"),
    ])
    .unwrap()
}

async fn devices(server: &TestServer, n: usize) -> Vec<Device> {
    let first = new_library(server).await.unwrap();
    let mut credentials = vec![];
    for _ in 1..n {
        credentials.push(join(server, &first).await.unwrap());
    }
    let mut devices = vec![];
    for c in std::iter::once(first).chain(credentials) {
        devices.push(
            Device::in_memory(&SCHEMA, Replica::new(registry()), c)
                .await
                .unwrap(),
        );
    }
    devices
}

fn refused(result: Result<impl std::fmt::Debug, Error>) -> ErrorCode {
    match result {
        Err(Error::Server { code, .. }) => code,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

#[tokio::test]
async fn three_devices_converge_on_rows_references_and_natural_keys() {
    let server = TestServer::new();
    let mut devices = devices(&server, 3).await;
    devices[0]
        .execute("INSERT INTO books (title, year) VALUES ('Middlemarch', 1871)")
        .await
        .unwrap();
    devices[1]
        .execute("INSERT INTO settings VALUES ('theme', 'dark')")
        .await
        .unwrap();
    settle(&mut devices, &server).await.unwrap();
    devices[2]
        .execute("INSERT INTO notes (body, book_id) SELECT 'Dorothea', id FROM books")
        .await
        .unwrap();
    devices[0]
        .execute("UPDATE settings SET value = 'light'")
        .await
        .unwrap();
    settle(&mut devices, &server).await.unwrap();

    let rows = assert_converged(&mut devices).await;
    assert_eq!(rows.len(), 3, "{rows:#?}");
    let book = rows.iter().find(|r| r.starts_with("books ")).unwrap();
    let gid = book.split(' ').nth(1).unwrap();
    assert!(book.ends_with("title='Middlemarch' year=1871"));
    assert!(rows.contains(&"settings key='theme' value='light'".to_owned()));
    let note = rows.iter().find(|r| r.starts_with("notes ")).unwrap();
    assert!(
        note.ends_with(&format!("book_id={gid} body='Dorothea'")),
        "{note}"
    );

    let changes = server.changes(devices[0].credentials.library());
    assert!(
        changes.iter().any(|c| c.collection == "books"
            && c.field == "title"
            && c.value == Value::Text("Middlemarch".into())),
        "the server's log opens with the library keys: {changes:#?}"
    );
    assert!(
        server
            .changes(Credentials::for_new_library().unwrap().library())
            .is_empty()
    );
}

#[tokio::test]
async fn an_envelope_sent_again_is_answered_at_its_position_unless_told_to_store_it() {
    for (store, expected) in [(false, 1), (true, 2)] {
        let server = TestServer::new();
        server.store_duplicates(store);
        let mut devices = devices(&server, 1).await;
        devices[0]
            .execute("INSERT INTO books (title) VALUES ('Middlemarch')")
            .await
            .unwrap();
        server.reset_after(Endpoint::Append, 1);
        assert!(matches!(
            devices[0].sync(&server).await,
            Err(Error::Transport(_))
        ));
        assert_eq!(server.log_len(), 1);
        // Reads that do not reach it yet, so the device sends the same envelope again.
        server.lag_reads(Some(0));
        let _ = devices[0].sync(&server).await;
        assert_eq!(server.count(Endpoint::Append), 2);
        assert_eq!(server.log_len(), expected, "storing duplicates: {store}");
        server.lag_reads(None);
        devices[0].sync(&server).await.unwrap();
        assert_eq!(server.count(Endpoint::Append), 2);
    }
}

#[tokio::test]
async fn a_lapsed_library_refuses_appends_and_still_serves_reads() {
    let server = TestServer::new();
    server.require_entitlement("token");
    let first = Credentials::for_new_library().unwrap();
    fongo_sync_client::create_library_with_entitlement(&server, &first, "token", || server.time())
        .await
        .unwrap();
    assert_eq!(
        refused(new_library(&server).await),
        ErrorCode::NotEntitled,
        "a library without the token"
    );
    let second = join(&server, &first).await.unwrap();
    let mut devices = vec![
        Device::in_memory(&SCHEMA, Replica::new(registry()), first)
            .await
            .unwrap(),
        Device::in_memory(&SCHEMA, Replica::new(registry()), second)
            .await
            .unwrap(),
    ];
    devices[0]
        .execute("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await
        .unwrap();
    settle(&mut devices, &server).await.unwrap();

    server.lapse();
    devices[0]
        .execute("UPDATE books SET year = 1871")
        .await
        .unwrap();
    assert_eq!(
        refused(devices[0].sync(&server).await),
        ErrorCode::NotEntitled
    );
    devices[1].sync(&server).await.unwrap();
    assert_eq!(server.log_len(), 1);

    fongo_sync_client::present_entitlement(&server, &devices[0].credentials, "token", || {
        server.time()
    })
    .await
    .unwrap_err();
    server.offer_files(true);
    let status =
        fongo_sync_client::present_entitlement(&server, &devices[0].credentials, "token", || {
            server.time()
        })
        .await
        .unwrap();
    assert!(status.entitled);
    settle(&mut devices, &server).await.unwrap();
    assert_converged(&mut devices).await;
}

/// A request to the device list, signed by `credentials` at the server's time with `nonce`.
fn signed(server: &TestServer, credentials: &Credentials, nonce: [u8; 16]) -> Request {
    let target = devices_path(credentials.library_id());
    let auth = sign_request(
        credentials.device(),
        "GET",
        &target,
        b"",
        server.time(),
        nonce,
    );
    Request {
        method: Method::Get,
        target,
        headers: auth.headers().into(),
        body: Vec::new(),
    }
}

/// The error code a refusal carries.
fn code(response: &Response) -> ErrorCode {
    let body: ErrorBody = serde_json::from_slice(&response.body).unwrap();
    body.code
}

#[tokio::test]
async fn a_request_is_served_once_and_only_within_the_skew() {
    let server = TestServer::new();
    server.set_time(Some(1_700_000_000));
    let credentials = new_library(&server).await.unwrap();
    let request = signed(&server, &credentials, [7; 16]);
    assert_eq!(server.send(request.clone()).await.unwrap().status, 200);
    let again = server.send(request).await.unwrap();
    assert_eq!(code(&again), ErrorCode::ReplayedRequest);

    let late = signed(&server, &credentials, [8; 16]);
    server.advance(301);
    let late = server.send(late).await.unwrap();
    assert_eq!(code(&late), ErrorCode::StaleRequest);
    let other = Credentials::for_new_library().unwrap();
    let unknown = server.send(signed(&server, &other, [9; 16])).await.unwrap();
    assert_eq!(code(&unknown), ErrorCode::LibraryNotFound);
}

#[tokio::test]
async fn failures_are_counted_by_endpoint_and_end_on_behave() {
    let server = TestServer::new();
    let mut devices = devices(&server, 2).await;
    devices[0]
        .execute("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await
        .unwrap();
    server.drop_at(Endpoint::Read, 1);
    assert!(matches!(
        devices[0].sync(&server).await,
        Err(Error::Transport(_))
    ));
    server.refuse_appends(Some(ErrorCode::Internal));
    assert_eq!(refused(devices[0].sync(&server).await), ErrorCode::Internal);
    assert_eq!(server.log_len(), 0);
    server.behave();
    settle(&mut devices, &server).await.unwrap();
    assert_converged(&mut devices).await;
    let endpoints = server.endpoints();
    assert_eq!(server.requests(), endpoints.len());
    assert_eq!(server.arrived(), endpoints.len());
    assert!(endpoints.contains(&Endpoint::Create));
    assert!(endpoints.contains(&Endpoint::AddDevice));
    assert_eq!(server.count(Endpoint::Other), 0);
}

#[tokio::test]
async fn a_held_request_waits_for_release() {
    let server = TestServer::new();
    let mut devices = devices(&server, 1).await;
    devices[0]
        .execute("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await
        .unwrap();
    server.hold_on(Endpoint::Append);
    let mut device = devices.pop().unwrap();
    let syncing = {
        let server = server.clone();
        tokio::spawn(async move { device.sync(&server).await.map(|r| r.sent) })
    };
    server.held().await;
    assert_eq!(server.log_len(), 0);
    assert_eq!(server.arrived(), server.requests() + 1);
    server.release();
    assert!(syncing.await.unwrap().unwrap() > 0);
    assert_eq!(server.log_len(), 1);
}

#[tokio::test]
async fn a_hung_request_is_never_answered() {
    let server = TestServer::new();
    let mut devices = devices(&server, 1).await;
    server.hang_at(Some(1));
    let sync = devices[0].sync(&server);
    let timed_out = tokio::time::timeout(std::time::Duration::from_millis(200), sync).await;
    assert!(timed_out.is_err());
    server.hang_at(None);
    devices[0].sync(&server).await.unwrap();
}

#[test]
fn endpoints_are_named_by_route_and_method() {
    let request = |method, target: &str| Request {
        method,
        target: target.to_owned(),
        headers: vec![],
        body: vec![],
    };
    let library = "/v1/libraries/0123456789abcdef0123456789abcdef";
    let cases = [
        (
            Method::Get,
            "/v1/capabilities".to_owned(),
            Endpoint::Capabilities,
        ),
        (Method::Post, "/v1/libraries".to_owned(), Endpoint::Create),
        (
            Method::Get,
            format!("{library}/batches?after=0"),
            Endpoint::Read,
        ),
        (Method::Post, format!("{library}/batches"), Endpoint::Append),
        (
            Method::Post,
            format!("{library}/devices"),
            Endpoint::AddDevice,
        ),
        (Method::Get, format!("{library}/devices"), Endpoint::Devices),
        (Method::Get, "/v1/elsewhere".to_owned(), Endpoint::Other),
    ];
    for (method, target, endpoint) in cases {
        assert_eq!(
            Endpoint::of(&request(method, &target)),
            endpoint,
            "{target}"
        );
    }
    assert_eq!(Endpoint::ClaimingAppend.to_string(), "claiming append");
}

/// Sends `raw` to `addr` and reads until the server closes the connection.
fn exchange(addr: std::net::SocketAddr, raw: &[u8]) -> String {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream.write_all(raw).unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    answer
}

#[test]
fn the_server_answers_over_http_on_loopback() {
    let server = TestServer::new();
    let http = server.serve().unwrap();
    assert!(http.url().starts_with("http://127.0.0.1:"));
    let answer = exchange(
        http.addr(),
        b"GET /v1/capabilities HTTP/1.1\r\nhost: x\r\n\r\n",
    );
    assert!(answer.starts_with("HTTP/1.1 200 "), "{answer}");
    let body = answer.split_once("\r\n\r\n").unwrap().1;
    let capabilities: Capabilities = serde_json::from_str(body).unwrap();
    assert!(!capabilities.blobs);
    assert_eq!(server.count(Endpoint::Capabilities), 1);

    let answer = exchange(
        http.addr(),
        b"POST /v1/libraries HTTP/1.1\r\ncontent-length: 2\r\n\r\n{}",
    );
    assert!(answer.starts_with("HTTP/1.1 400 "), "{answer}");
}

#[test]
fn a_closure_answers_over_http_and_none_closes_the_connection() {
    let http = http::serve(|request| {
        (request.target != "/lost").then(|| {
            HttpResponse::json(201, &serde_json::json!({ "echo": request.body.len() }))
                .with_header("retry-after", "5")
        })
    })
    .unwrap();
    let answer = exchange(
        http.addr(),
        b"POST /here HTTP/1.1\r\nContent-Length: 3\r\n\r\nabc",
    );
    assert!(answer.starts_with("HTTP/1.1 201 "), "{answer}");
    assert!(answer.contains("retry-after: 5\r\n"), "{answer}");
    assert!(answer.ends_with(r#"{"echo":3}"#), "{answer}");
    assert_eq!(exchange(http.addr(), b"GET /lost HTTP/1.1\r\n\r\n"), "");
}
