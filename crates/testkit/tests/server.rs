use std::io::{Read, Write};
use std::net::TcpStream;

use fongo_sync_client::protocol::api::{
    BATCHES_CLAIMING_PATH, BATCHES_PATH, BLOB_CHUNK_PATH, BLOB_COMPLETE_PATH, BLOB_PATH,
    BLOB_WHOLE_PATH, BLOBS_CLAIM_PATH, BLOBS_QUERY_PATH, BLOBS_RETIRE_PATH, BatchPage, BlobIds,
    Capabilities, CreateLibrary, DEVICES_PATH, Devices, ENTITLEMENT_PATH, ErrorBody, ErrorCode,
    LIBRARIES_PATH, NOTIFICATIONS_PATH, REMOVE_DEVICE_PATH, ReadBatches, RetireBlobs, SETTLED_PATH,
    STATUS_PATH, devices_path,
};
use fongo_sync_client::protocol::{BlobId, ContentHash, LibraryId, SigningKey, sign_request};
use fongo_sync_client::sqlite::core::Value;
use fongo_sync_client::sqlite::{Collection, Registry, Replica};
use fongo_sync_client::{
    Credentials, Error, Method, Request, Response, Standing, Transport, create_library_with,
};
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
async fn holding_an_endpoint_counts_only_future_matching_arrivals() {
    let server = TestServer::new();
    let mut devices = devices(&server, 1).await;
    let device = &mut devices[0];
    for title in ["before", "first", "second", "after"] {
        device
            .execute(&format!("INSERT INTO books (title) VALUES ('{title}')"))
            .await
            .unwrap();
        if title == "first" {
            server.hold_nth_on(Endpoint::Append, 2);
        }
        let mut sync = Box::pin(device.sync(&server));
        tokio::select! {
            result = &mut sync => {
                assert_ne!(title, "second");
                assert!(result.unwrap().sent > 0);
            }
            () = server.held() => {
                assert_eq!(title, "second");
                assert_eq!(server.log_len(), 2);
                server.release();
                assert!(sync.await.unwrap().sent > 0);
            }
        }
    }
    assert_eq!(server.log_len(), 4);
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

#[tokio::test]
async fn a_cut_http_body_keeps_its_length_and_counts_only_matching_responses() {
    let server = TestServer::new();
    let http = server.serve().unwrap();
    let get = || {
        exchange(
            http.addr(),
            b"GET /v1/capabilities HTTP/1.1\r\nhost: x\r\n\r\n",
        )
    };
    let full = get();
    let (head, body) = full.split_once("\r\n\r\n").unwrap();
    assert!(body.len() > 7);
    server.cut_http_body(Endpoint::Capabilities, 2, 7);
    let direct = server
        .send(Request {
            method: Method::Get,
            target: fongo_sync_client::protocol::api::CAPABILITIES_PATH.to_owned(),
            headers: vec![],
            body: vec![],
        })
        .await
        .unwrap();
    assert_eq!(direct.body, body.as_bytes());
    exchange(http.addr(), b"GET /other HTTP/1.1\r\nhost: x\r\n\r\n");
    assert_eq!(get(), full);
    assert_eq!(get(), format!("{head}\r\n\r\n{}", &body[..7]));
    assert_eq!(get(), full);
    server.cut_http_body(Endpoint::Capabilities, 1, 0);
    server.behave();
    assert_eq!(get(), full);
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

/// Whether `assert_converged` panics on `devices`.
async fn converged(mut devices: Vec<Device>) -> bool {
    tokio::spawn(async move {
        assert_converged(&mut devices).await;
    })
    .await
    .is_ok()
}

/// Texts that SQLite quotes alike, cut at a NUL, still differ.
#[tokio::test]
async fn devices_whose_values_differ_past_a_nul_have_not_converged() {
    let server = TestServer::new();
    let mut devices = devices(&server, 2).await;
    devices[0]
        .execute("INSERT INTO books (title) VALUES ('Middlemarch' || char(0) || 'I')")
        .await
        .unwrap();
    settle(&mut devices, &server).await.unwrap();
    devices[0]
        .execute("UPDATE books SET title = 'Middlemarch' || char(0) || 'II'")
        .await
        .unwrap();
    assert_eq!(
        devices[0].rows().await.unwrap(),
        devices[1].rows().await.unwrap()
    );
    assert!(!converged(devices).await);
}

/// A request signed by `credentials` at the server's time.
fn signed_to(
    server: &TestServer,
    credentials: &Credentials,
    method: Method,
    template: &str,
    body: Vec<u8>,
    nonce: u8,
) -> Request {
    let target = template.replace("{library}", &credentials.library_id().to_hex());
    let auth = sign_request(
        credentials.device(),
        method.as_str(),
        &target,
        &body,
        server.time(),
        [nonce; 16],
    );
    Request {
        method,
        target,
        headers: auth.headers().into(),
        body,
    }
}

/// A server that offers it compares the envelope a reader names with the one it stores: where they
/// are the same it leaves it out and says so, and otherwise answers as a read from one before does.
/// One that does not offer it refuses the read, as a server from before it does.
#[tokio::test]
async fn a_read_that_names_the_envelope_it_holds_is_answered_without_it_where_offered() {
    let server = TestServer::new();
    let mut devices = devices(&server, 1).await;
    for title in ["Middlemarch", "Romola", "Silas Marner"] {
        devices[0]
            .execute(&format!("INSERT INTO books (title) VALUES ('{title}')"))
            .await
            .unwrap();
        devices[0].sync(&server).await.unwrap();
    }
    let credentials = &devices[0].credentials;
    let log = server.log(credentials.library_id());
    let mut nonce = 0;
    let mut read = |after: u64, have: Option<&[u8]>| {
        nonce += 1;
        let read = ReadBatches {
            after,
            limit: Some(1),
            have: have.map(|envelope| ContentHash::of(envelope).0),
        };
        let path = format!("{BATCHES_PATH}?{}", read.to_query());
        let request = signed_to(&server, credentials, Method::Get, &path, vec![], nonce);
        server.send(request)
    };
    let refusal = read(3, Some(&log[2])).await.unwrap();
    assert_eq!(refusal.status, ErrorCode::MalformedRequest.status());

    server.offer_read_have(true);
    // Nothing new: a page of three bytes in place of the envelope.
    assert_eq!(read(3, Some(&log[2])).await.unwrap().body, [1, 2, 0]);
    let next = BatchPage::decode(&read(1, Some(&log[0])).await.unwrap().body).unwrap();
    assert!(next.matched && next.more);
    assert_eq!(next.batches[0].seq, 2);
    assert_eq!(next.batches[0].envelope, log[1]);
    // Another envelope there, or none.
    for after in [3, 4] {
        let plain = read(after - 1, None).await.unwrap().body;
        assert_eq!(read(after, Some(&log[0])).await.unwrap().body, plain);
    }
    // A read without `have`, as every client before it sends, is as it was.
    let plain = BatchPage::decode(&read(2, None).await.unwrap().body).unwrap();
    assert!(!plain.matched);
    assert_eq!(plain.batches[0].envelope, log[2]);
}

/// A retirement through a position past the log's head is malformed, which is answered before
/// the library's lapse.
#[tokio::test]
async fn a_malformed_retirement_is_refused_as_that_before_a_lapse() {
    let server = TestServer::new();
    server.offer_files(true);
    let credentials = new_library(&server).await.unwrap();
    server.lapse();
    let retire = |through: u64, nonce: u8| {
        let body = serde_json::to_vec(&RetireBlobs {
            through,
            ids: vec![BlobId([7; 32])],
        })
        .unwrap();
        signed_to(
            &server,
            &credentials,
            Method::Post,
            BLOBS_RETIRE_PATH,
            body,
            nonce,
        )
    };
    let past = server.send(retire(99, 1)).await.unwrap();
    assert_eq!(code(&past), ErrorCode::MalformedRequest);
    let within = server.send(retire(0, 2)).await.unwrap();
    assert_eq!(code(&within), ErrorCode::NotEntitled);
}

/// An id repeated in one list counts once, and the body bounds how many a list can repeat.
#[tokio::test]
async fn a_list_of_ids_counts_each_once_within_a_bounded_body() {
    let server = TestServer::new();
    server.offer_files(true);
    let credentials = new_library(&server).await.unwrap();
    let query = |ids: Vec<BlobId>, nonce: u8| {
        let body = serde_json::to_vec(&BlobIds { ids }).unwrap();
        signed_to(
            &server,
            &credentials,
            Method::Post,
            BLOBS_QUERY_PATH,
            body,
            nonce,
        )
    };
    let distinct = |n: u8| (0..n).map(|i| BlobId([i; 32])).collect::<Vec<_>>();
    assert_eq!(
        server.send(query(distinct(64), 1)).await.unwrap().status,
        200
    );
    let over = server.send(query(distinct(65), 2)).await.unwrap();
    assert_eq!(code(&over), ErrorCode::MalformedRequest);
    let repeated = vec![BlobId([1; 32]); 64];
    assert_eq!(server.send(query(repeated, 3)).await.unwrap().status, 200);
    let long = vec![BlobId([1; 32]); 100];
    let long = server.send(query(long, 4)).await.unwrap();
    assert_eq!(code(&long), ErrorCode::TooLarge);
}

/// The first device is seen at the library's creation; a creation whose device key is its
/// recovery key is malformed.
#[tokio::test]
async fn a_library_is_created_with_its_first_device_seen_and_two_keys() {
    let server = TestServer::new();
    server.set_time(Some(1_700_000_000));
    let first = new_library(&server).await.unwrap();
    let second = join(&server, &first).await.unwrap();
    let listed = server
        .send(signed_to(
            &server,
            &second,
            Method::Get,
            "/v1/libraries/{library}/devices",
            Vec::new(),
            1,
        ))
        .await
        .unwrap();
    let listed: Devices = serde_json::from_slice(&listed.body).unwrap();
    let creator = listed
        .devices
        .iter()
        .find(|d| d.public_key == first.device().verifying_key())
        .unwrap();
    assert_eq!(
        creator.last_seen,
        Some(1_700_000_000 - 1_700_000_000 % 3600)
    );

    let device = SigningKey::from_bytes(&[5; 32]);
    let create = CreateLibrary::new(LibraryId([6; 16]), &device, device.verifying_key());
    let body = serde_json::to_vec(&create).unwrap();
    let auth = sign_request(
        &device,
        "POST",
        LIBRARIES_PATH,
        &body,
        server.time(),
        [2; 16],
    );
    let refused = server
        .send(Request {
            method: Method::Post,
            target: LIBRARIES_PATH.to_owned(),
            headers: auth.headers().into(),
            body,
        })
        .await
        .unwrap();
    assert_eq!(code(&refused), ErrorCode::MalformedRequest);
}

#[test]
fn a_request_that_cannot_be_read_is_answered_400_and_a_panic_500() {
    let http = http::serve(|request| {
        assert_ne!(request.target, "/panic", "a test's answer that fails");
        Some(HttpResponse::new(200, "fine"))
    })
    .unwrap();
    for garbled in [
        &b"GET\r\n\r\n"[..],
        b"GET / HTTP/1.1\r\nno colon\r\n\r\n",
        b"POST / HTTP/1.1\r\ncontent-length: x\r\n\r\n",
        b"POST / HTTP/1.1\r\ncontent-length: 1\r\ncontent-length: 2\r\n\r\nxy",
        b"POST / HTTP/1.1\r\ntransfer-encoding: chunked\r\n\r\nffffffffffffffff\r\n",
    ] {
        let answer = exchange(http.addr(), garbled);
        assert!(answer.starts_with("HTTP/1.1 400 "), "{answer}");
    }
    let answer = exchange(http.addr(), b"GET /panic HTTP/1.1\r\n\r\n");
    assert!(answer.starts_with("HTTP/1.1 500 "), "{answer}");
    let answer = exchange(
        http.addr(),
        b"POST / HTTP/1.1\r\ncontent-length: 2\r\ncontent-length: 2\r\n\r\nxy",
    );
    assert!(answer.starts_with("HTTP/1.1 200 "), "{answer}");
}

#[test]
fn a_body_sent_in_chunks_or_after_100_continue_is_read() {
    let http = http::serve(|request| Some(HttpResponse::new(200, request.body))).unwrap();
    let answer = exchange(
        http.addr(),
        b"POST / HTTP/1.1\r\ntransfer-encoding: chunked\r\n\r\n\
          b\r\nMiddlemarch\r\n3;ext=1\r\n, a\r\n0\r\ntrailer: x\r\n\r\n",
    );
    assert!(answer.starts_with("HTTP/1.1 200 "), "{answer}");
    assert!(answer.ends_with("\r\n\r\nMiddlemarch, a"), "{answer}");

    let mut stream = TcpStream::connect(http.addr()).unwrap();
    stream
        .write_all(b"POST / HTTP/1.1\r\ncontent-length: 11\r\nexpect: 100-continue\r\n\r\n")
        .unwrap();
    let mut interim = [0u8; 25];
    stream.read_exact(&mut interim).unwrap();
    assert_eq!(&interim, b"HTTP/1.1 100 Continue\r\n\r\n");
    stream.write_all(b"Middlemarch").unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    assert!(answer.ends_with("\r\n\r\nMiddlemarch"), "{answer}");

    let answer = exchange(
        http.addr(),
        b"POST / HTTP/1.1\r\ncontent-length: 1\r\nexpect: something-else\r\n\r\nx",
    );
    assert!(answer.starts_with("HTTP/1.1 417 "), "{answer}");
}

#[test]
fn a_head_too_long_a_coding_not_read_or_a_body_framed_wrongly_is_refused() {
    let http = http::serve(|_| Some(HttpResponse::new(200, "fine"))).unwrap();
    // A head past 64 KiB with no end, sent whole so that nothing is left unread.
    let mut long = b"GET / HTTP/1.1\r\nx-long: ".to_vec();
    long.resize((64 << 10) + 1, b'a');
    let answer = exchange(http.addr(), &long);
    assert!(answer.starts_with("HTTP/1.1 431 "), "{answer}");
    let answer = exchange(
        http.addr(),
        b"POST / HTTP/1.1\r\ntransfer-encoding: gzip\r\n\r\n",
    );
    assert!(answer.starts_with("HTTP/1.1 501 "), "{answer}");
    // A length beside chunks, and a chunk longer than its size.
    for framed_wrongly in [
        &b"POST / HTTP/1.1\r\ncontent-length: 3\r\ntransfer-encoding: chunked\r\n\r\n0\r\n\r\n"[..],
        b"POST / HTTP/1.1\r\ntransfer-encoding: chunked\r\n\r\n3\r\nabcd\r\n0\r\n\r\n",
    ] {
        let answer = exchange(http.addr(), framed_wrongly);
        assert!(answer.starts_with("HTTP/1.1 400 "), "{answer}");
    }
}

#[test]
fn a_request_arrives_with_header_names_in_lowercase_and_found_in_any_case() {
    let http = http::serve(|request| {
        let names: Vec<&str> = request.headers.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(names, ["x-title", "content-length"]);
        assert_eq!(request.header("X-TITLE"), Some("Middlemarch"));
        assert_eq!(request.header("x-year"), None);
        Some(HttpResponse::new(200, request.body))
    })
    .unwrap();
    let answer = exchange(
        http.addr(),
        b"POST / HTTP/1.1\r\nX-Title:  Middlemarch \r\nContent-LENGTH: 4\r\n\r\n1871",
    );
    assert!(answer.starts_with("HTTP/1.1 200 "), "{answer}");
    assert!(answer.ends_with("\r\n\r\n1871"), "{answer}");
}

#[test]
fn a_dropped_server_takes_no_more_connections() {
    let http = http::serve(|_| Some(HttpResponse::new(200, "fine"))).unwrap();
    let (addr, url) = (http.addr(), http.url());
    assert_eq!(url, format!("http://{addr}"));
    assert!(exchange(addr, b"GET / HTTP/1.1\r\n\r\n").starts_with("HTTP/1.1 200 "));
    drop(http);
    assert!(TcpStream::connect(addr).is_err());
}

/// A create whose answer was lost, then the library deleted, then the create repeated: the
/// server refuses the id, and the device list the repeat reads answers `library_deleted`, which
/// the repeat reports.
#[tokio::test]
async fn a_create_repeated_after_its_library_was_deleted_reports_it_deleted() {
    let server = TestServer::new();
    let made = Credentials::for_new_library().unwrap();
    server.reset_after(Endpoint::Create, 1);
    let lost = create_library_with(&server, &made, || server.time()).await;
    assert!(matches!(lost, Err(Error::Transport(_))), "{lost:?}");
    assert_eq!(server.libraries(), [made.library_id()]);
    server.delete_library(made.library_id());
    let error = create_library_with(&server, &made, || server.time())
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            Error::Server {
                code: ErrorCode::LibraryDeleted,
                ..
            }
        ),
        "{error:?}"
    );
    assert_eq!(error.standing(), Some(Standing::LibraryDeleted));
    assert!(server.libraries().is_empty());
}

/// Every route under a deleted library's path answers `library_deleted`, served or not, signed
/// by a key it listed or not signed at all; a create of its id answers `library_exists`.
#[tokio::test]
async fn every_route_of_a_deleted_library_answers_library_deleted() {
    let server = TestServer::new();
    let made = new_library(&server).await.unwrap();
    server.delete_library(made.library_id());
    let blob = "0".repeat(64);
    let mut nonce = 10;
    for template in [
        DEVICES_PATH,
        BATCHES_PATH,
        BATCHES_CLAIMING_PATH,
        NOTIFICATIONS_PATH,
        BLOB_PATH,
        BLOB_CHUNK_PATH,
        BLOB_COMPLETE_PATH,
        BLOB_WHOLE_PATH,
        BLOBS_QUERY_PATH,
        BLOBS_CLAIM_PATH,
        BLOBS_RETIRE_PATH,
        SETTLED_PATH,
        STATUS_PATH,
        ENTITLEMENT_PATH,
        REMOVE_DEVICE_PATH,
    ] {
        let template = template.replace("{id}", &blob).replace("{n}", "0");
        for method in [Method::Get, Method::Post] {
            nonce += 1;
            let signed = signed_to(&server, &made, method, &template, Vec::new(), nonce);
            let unsigned = Request {
                headers: Vec::new(),
                ..signed.clone()
            };
            for request in [signed, unsigned] {
                let target = request.target.clone();
                let answer = server.send(request).await.unwrap();
                assert_eq!(
                    (answer.status, code(&answer)),
                    (410, ErrorCode::LibraryDeleted),
                    "{method:?} {target}"
                );
            }
        }
    }

    let device = made.device();
    let recovery = made.library().recovery_signing_key().verifying_key();
    let body =
        serde_json::to_vec(&CreateLibrary::new(made.library_id(), device, recovery)).unwrap();
    let auth = sign_request(
        device,
        "POST",
        LIBRARIES_PATH,
        &body,
        server.time(),
        [2; 16],
    );
    let create = server
        .send(Request {
            method: Method::Post,
            target: LIBRARIES_PATH.to_owned(),
            headers: auth.headers().into(),
            body,
        })
        .await
        .unwrap();
    assert_eq!(code(&create), ErrorCode::LibraryExists);
}

/// Deleting one library leaves the others served, and a fresh id still creates.
#[tokio::test]
async fn a_fresh_id_still_creates_once_another_library_is_deleted() {
    let server = TestServer::new();
    let gone = new_library(&server).await.unwrap();
    let kept = new_library(&server).await.unwrap();
    server.delete_library(gone.library_id());
    let fresh = new_library(&server).await.unwrap();
    let mut listed = server.libraries();
    listed.sort();
    let mut expected = vec![kept.library_id(), fresh.library_id()];
    expected.sort();
    assert_eq!(listed, expected);
    let answer = server.send(signed(&server, &kept, [3; 16])).await.unwrap();
    assert_eq!(answer.status, 200);
}

#[tokio::test]
async fn convergence_allows_unmapped_in_a_title_but_requires_actual_ids() {
    let server = TestServer::new();
    let mut pair = devices(&server, 2).await;
    pair[0]
        .execute("INSERT INTO books (title) VALUES ('UNMAPPED roads')")
        .await
        .unwrap();
    settle(&mut pair, &server).await.unwrap();
    assert_converged(&mut pair).await;
    for device in &mut pair {
        device
            .execute("INSERT INTO books (title) VALUES ('new')")
            .await
            .unwrap();
    }
    assert!(!converged(pair).await);
}

#[tokio::test]
async fn convergence_reads_the_synced_table_even_with_a_temporary_namesake() {
    let server = TestServer::new();
    let mut pair = devices(&server, 2).await;
    pair[0]
        .execute("INSERT INTO books (title) VALUES ('Emma')")
        .await
        .unwrap();
    settle(&mut pair, &server).await.unwrap();
    for device in &mut pair {
        device
            .execute("CREATE TEMP TABLE books AS SELECT * FROM main.books")
            .await
            .unwrap();
    }
    pair[0]
        .execute("UPDATE main.books SET title = 'Persuasion'")
        .await
        .unwrap();
    assert!(!converged(pair).await);
}

#[tokio::test]
async fn convergence_distinguishes_adjacent_real_values() {
    let server = TestServer::new();
    let mut pair = devices(&server, 2).await;
    pair[0]
        .execute("INSERT INTO books (year) VALUES (0.1)")
        .await
        .unwrap();
    settle(&mut pair, &server).await.unwrap();
    assert_converged(&mut pair).await;
    sqlx::query("UPDATE books SET year = ?")
        .bind(0.1_f64.next_up())
        .execute(&mut pair[0].conn)
        .await
        .unwrap();
    let left = pair[0].exact_rows().await.unwrap();
    let right = pair[1].exact_rows().await.unwrap();
    assert_ne!(left, right);
    assert!(!converged(pair).await);
}

/// Cancelled holds count as arrivals only. Failed sends count toward
/// later faults, and clearing faults preserves the request history.
#[tokio::test]
async fn endpoint_counts_follow_the_log_through_cancellation_and_failures() {
    let server = TestServer::new();
    let send = |path: &str| {
        server.send(Request {
            method: Method::Get,
            target: path.to_owned(),
            headers: vec![],
            body: vec![],
        })
    };
    let path = fongo_sync_client::protocol::api::CAPABILITIES_PATH;
    let endpoint = Endpoint::Capabilities;
    assert_eq!(server.count(endpoint), 0);
    send(path).await.unwrap();
    server.hold_on(endpoint);
    server.unreachable_at(endpoint, 2);
    tokio::select! {
        result = send(path) => panic!("hold missed: {result:?}"),
        () = server.held() => {}
    }
    server.release();
    send("/unknown").await.unwrap();
    send(path).await.unwrap();
    assert!(send(path).await.unwrap_err().is_unsent());
    server.behave();
    server.drop_at(endpoint, 1);
    server.reset_after(endpoint, 2);
    for _ in 0..2 {
        assert!(!send(path).await.unwrap_err().is_unsent());
    }
    send(path).await.unwrap();
    assert_eq!(server.arrived(), 8);
    assert_eq!(server.requests(), 7);
    assert_eq!(server.count(endpoint), 6);
    assert_eq!(server.count(Endpoint::Other), 1);
    let mut expected = vec![endpoint; 7];
    expected[1] = Endpoint::Other;
    assert_eq!(server.endpoints(), expected);
}

/// A chunk whose bytes are lost is refused to a reader alone: the file stays complete, and a holder
/// that sends it again is answered as though it were there. A snapshot taken before brings the bytes
/// back, with the devices, the log and the nonces of that time.
#[tokio::test]
async fn a_lost_chunk_leaves_its_file_complete_and_a_snapshot_brings_everything_back() {
    let server = TestServer::new();
    server.offer_files(true);
    let credentials = new_library(&server).await.unwrap();
    let blob = BlobId([7; 32]);
    let request = |method, path: &str, body: Vec<u8>, nonce| {
        let path = path.replace("{id}", &blob.to_hex()).replace("{n}", "0");
        server.send(signed_to(&server, &credentials, method, &path, body, nonce))
    };
    let body = vec![1; 100];
    let whole = request(Method::Post, BLOB_WHOLE_PATH, body.clone(), 1);
    assert_eq!(whole.await.unwrap().status, 200);
    let before = server.snapshot();
    join(&server, &credentials).await.unwrap();
    server.append_raw(b"an envelope");
    server.lose_chunk(blob, 0);

    let read = request(Method::Get, BLOB_CHUNK_PATH, Vec::new(), 2).await;
    assert_eq!(code(&read.unwrap()), ErrorCode::Internal);
    for nonce in [3, 4] {
        let asked = serde_json::to_vec(&BlobIds { ids: vec![blob] }).unwrap();
        let query = request(Method::Post, BLOBS_QUERY_PATH, asked, nonce).await;
        let complete: serde_json::Value = serde_json::from_slice(&query.unwrap().body).unwrap();
        assert_eq!(complete["complete"][0], blob.to_hex());
        let again = request(Method::Post, BLOB_WHOLE_PATH, body.clone(), nonce + 10);
        assert_eq!(again.await.unwrap().status, 200);
    }
    let read = request(Method::Get, BLOB_CHUNK_PATH, Vec::new(), 5).await;
    assert_eq!(code(&read.unwrap()), ErrorCode::Internal);

    server.restore(&before);
    assert_eq!((server.devices(), server.log_len()), (1, 0));
    // The nonce was used after the snapshot, so it is not known as used any more.
    let read = request(Method::Get, BLOB_CHUNK_PATH, Vec::new(), 5).await;
    assert_eq!(read.unwrap().body, body);
}
