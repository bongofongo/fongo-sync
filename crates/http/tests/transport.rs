//! The transport against a server on a loopback port that answers each request with bytes the test
//! wrote, whatever they say.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use fongo_sync_client::protocol::SEALED_CHUNK_LEN;
use fongo_sync_client::{Method, Request, Response, Transport, TransportError};
use fongo_sync_http::{Failure, HttpTransport, JSON_LIMIT, Origin, Settings};
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

const LIBRARY: &str = "0123456789abcdef0123456789abcdef";
const BLOB: &str = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";

/// A request as the server read it.
#[derive(Debug, Clone)]
struct Seen {
    method: String,
    target: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Seen {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }
}

enum Answer {
    Bytes(Vec<u8>),
    /// Sends these bytes, then holds the connection open and sends no more.
    Stall(Vec<u8>),
}

/// A server on a loopback port, alive for the rest of the test.
struct Server {
    origin: Origin,
    seen: Arc<Mutex<Vec<Seen>>>,
}

impl Server {
    fn start(answer: impl Fn(&Seen) -> Answer + Send + Sync + 'static) -> Server {
        Server::reading_slowly(Duration::ZERO, answer)
    }

    /// One that waits `pause` before each read of a request's body, 8 KiB at most, as a request
    /// arrives over a slow link.
    fn reading_slowly(
        pause: Duration,
        answer: impl Fn(&Seen) -> Answer + Send + Sync + 'static,
    ) -> Server {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let origin = Origin::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let answer = Arc::new(answer);
        let log = seen.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let (answer, log) = (answer.clone(), log.clone());
                std::thread::spawn(move || serve(stream, pause, &*answer, &log));
            }
        });
        Server { origin, seen }
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }
}

fn serve(
    mut stream: TcpStream,
    pause: Duration,
    answer: &dyn Fn(&Seen) -> Answer,
    log: &Mutex<Vec<Seen>>,
) {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 8192];
    let head_end = loop {
        if let Some(at) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break at;
        }
        match stream.read(&mut chunk) {
            Ok(0) | Err(_) => return,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
        }
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
    let mut lines = head.split("\r\n");
    let mut first = lines.next().unwrap_or_default().split(' ');
    let (method, target) = (
        first.next().unwrap_or_default(),
        first.next().unwrap_or_default(),
    );
    let headers: Vec<(String, String)> = lines
        .filter_map(|line| line.split_once(':'))
        .map(|(n, v)| (n.trim().to_ascii_lowercase(), v.trim().to_owned()))
        .collect();
    let length = headers
        .iter()
        .find(|(n, _)| n == "content-length")
        .and_then(|(_, v)| v.parse().ok())
        .unwrap_or(0);
    let mut body = buf[head_end + 4..].to_vec();
    while body.len() < length {
        std::thread::sleep(pause);
        match stream.read(&mut chunk) {
            Ok(0) | Err(_) => return,
            Ok(n) => body.extend_from_slice(&chunk[..n]),
        }
    }
    let seen = Seen {
        method: method.to_owned(),
        target: target.to_owned(),
        headers,
        body,
    };
    log.lock().unwrap().push(seen.clone());
    match answer(&seen) {
        Answer::Bytes(bytes) => {
            let _ = stream.write_all(&bytes);
        }
        Answer::Stall(bytes) => {
            let _ = stream.write_all(&bytes);
            std::thread::sleep(Duration::from_secs(30));
        }
    }
}

/// A complete answer with its length, on a connection closed after it.
fn http(status: u16, headers: &[(&str, &str)], body: &[u8]) -> Vec<u8> {
    let mut out = format!(
        "HTTP/1.1 {status} -\r\ncontent-length: {}\r\nconnection: close\r\n",
        body.len()
    );
    for (name, value) in headers {
        out.push_str(&format!("{name}: {value}\r\n"));
    }
    out.push_str("\r\n");
    let mut out = out.into_bytes();
    out.extend_from_slice(body);
    out
}

/// An answer of `total` bytes sent in chunks, with no length given.
fn chunked(total: usize) -> Vec<u8> {
    let mut out =
        b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n".to_vec();
    let mut left = total;
    while left > 0 {
        let n = left.min(1000);
        out.extend_from_slice(format!("{n:x}\r\n").as_bytes());
        out.extend(std::iter::repeat_n(b'x', n));
        out.extend_from_slice(b"\r\n");
        left -= n;
    }
    out.extend_from_slice(b"0\r\n\r\n");
    out
}

const PAGE: usize = 64 << 10;
const CHUNK: usize = 16 << 10;
const JSON: usize = 1 << 10;

fn settings(timeout: Duration) -> Settings {
    Settings {
        user_agent: "test-app/1".into(),
        connect_timeout: timeout,
        read_timeout: timeout,
        request_timeout: timeout,
        page_limit: PAGE,
        chunk_limit: CHUNK,
        json_limit: JSON,
    }
}

fn transport(origin: &Origin) -> HttpTransport {
    HttpTransport::with_settings(origin.clone(), &settings(Duration::from_secs(5))).unwrap()
}

fn get(target: String) -> Request {
    Request {
        method: Method::Get,
        target,
        headers: vec![
            ("x-fongo-device", "d1".into()),
            ("x-fongo-signature", "c2lnbmVk".into()),
        ],
        body: Vec::new(),
    }
}

fn post(target: String, body: Vec<u8>) -> Request {
    Request {
        method: Method::Post,
        target,
        headers: vec![("content-type", "application/octet-stream".into())],
        body,
    }
}

fn read(after: u64) -> Request {
    get(format!(
        "/v1/libraries/{LIBRARY}/batches?after={after}&limit=4"
    ))
}

fn chunk(n: u64) -> Request {
    get(format!("/v1/libraries/{LIBRARY}/blobs/{BLOB}/chunks/{n}"))
}

fn capabilities() -> Request {
    get("/v1/capabilities".into())
}

fn failure(result: Result<Response, TransportError>) -> Option<Failure> {
    let error = result.err()?;
    let text = error.to_string();
    assert!(
        !text.contains("after=") && !text.contains(LIBRARY) && !text.contains("xxxx"),
        "{text}"
    );
    error.into_inner().downcast_ref::<Failure>().copied()
}

#[tokio::test]
async fn a_request_reaches_the_server_as_the_client_wrote_it() {
    let server = Server::start(|seen| match seen.method.as_str() {
        "GET" => Answer::Bytes(http(
            200,
            &[("content-type", "application/octet-stream")],
            &[1, 2, 3],
        )),
        _ => Answer::Bytes(http(200, &[], br#"{"seq":5}"#)),
    });
    let t = transport(&server.origin);
    let got = t.send(read(3)).await.unwrap();
    assert_eq!(got.status, 200);
    assert_eq!(got.body, [1, 2, 3]);
    assert!(
        got.headers
            .contains(&("content-type".into(), "application/octet-stream".into()))
    );
    let target = format!("/v1/libraries/{LIBRARY}/batches");
    let posted = t.send(post(target.clone(), vec![9, 8, 7])).await.unwrap();
    assert_eq!(posted.body, br#"{"seq":5}"#);
    HttpTransport::new(server.origin.clone())
        .unwrap()
        .send(capabilities())
        .await
        .unwrap();

    let seen = server.seen();
    assert_eq!(seen.len(), 3);
    assert_eq!(seen[0].method, "GET");
    assert_eq!(
        seen[0].target,
        format!("/v1/libraries/{LIBRARY}/batches?after=3&limit=4")
    );
    assert_eq!(seen[0].header("x-fongo-device"), Some("d1"));
    assert_eq!(seen[0].header("x-fongo-signature"), Some("c2lnbmVk"));
    assert!(seen[0].body.is_empty());
    assert_eq!(seen[1].method, "POST");
    assert_eq!(seen[1].target, target);
    assert_eq!(
        seen[1].header("content-type"),
        Some("application/octet-stream")
    );
    assert_eq!(seen[1].body, [9, 8, 7]);
    assert_eq!(seen[0].header("user-agent"), Some("test-app/1"));
    assert_eq!(
        seen[2].header("user-agent"),
        Some(concat!("fongo-sync/", env!("CARGO_PKG_VERSION")))
    );
    for request in &seen {
        assert_eq!(request.header("cookie"), None);
        assert_eq!(request.header("authorization"), None);
        assert_eq!(request.header("accept-encoding"), None);
    }
}

#[tokio::test]
async fn a_refusal_is_a_response_and_a_redirect_is_not_followed() {
    let server = Server::start(|seen| {
        if seen.target == "/v1/capabilities" {
            Answer::Bytes(http(409, &[], br#"{"code":"library_exists"}"#))
        } else {
            Answer::Bytes(http(307, &[("location", "https://elsewhere.test/")], b""))
        }
    });
    let t = transport(&server.origin);
    let refused = t.send(capabilities()).await.unwrap();
    assert_eq!(refused.status, 409);
    assert_eq!(refused.body, br#"{"code":"library_exists"}"#);
    assert_eq!(t.send(read(0)).await.unwrap().status, 307);
    assert_eq!(server.seen().len(), 2);
}

/// The transport asks for no compression and hands over a compressed answer as it came, though
/// reqwest's decompression is built in here: an answer's size on the wire is the size it is
/// bounded by.
#[tokio::test]
async fn an_answer_is_never_decompressed() {
    const GZIP: &[u8] = b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\xab\x56\x2a\xc9\x2c\xc9\x49\x55\xb2\x52\xf2\xcd\x4c\x49\xc9\x49\xcd\x4d\x2c\x4a\xce\x50\xaa\x05\x00\xfd\x9c\x8d\xaa\x17\x00\x00\x00";
    let server = Server::start(|_| Answer::Bytes(http(200, &[("content-encoding", "gzip")], GZIP)));
    let t = transport(&server.origin);
    let answer = t.send(capabilities()).await.unwrap();
    assert_eq!(answer.body, GZIP);
    assert_eq!(server.seen()[0].header("accept-encoding"), None);
}

/// A read of the log is bounded by the page limit, a read of a file chunk by the chunk limit, and
/// every other answer, an append's among them, by the JSON limit.
#[tokio::test]
async fn an_answer_at_its_limit_is_read_and_one_past_it_is_refused() {
    let server = Server::start(|seen| {
        let size = |at: &str| -> usize {
            match at {
                "after=1&limit=4" => PAGE,
                "after=2&limit=4" => PAGE + 1,
                _ => 0,
            }
        };
        let body = match seen.target.split_once('?') {
            Some((_, query)) => vec![b'x'; size(query)],
            None if seen.target.ends_with("/chunks/1") => vec![b'x'; CHUNK],
            None if seen.target.ends_with("/chunks/2") => vec![b'x'; CHUNK + 1],
            None if seen.target.ends_with("/whole") => vec![b'x'; JSON + 1],
            None if seen.method == "POST" => vec![b'x'; JSON],
            None => vec![b'x'; JSON + 1],
        };
        Answer::Bytes(http(200, &[], &body))
    });
    let t = transport(&server.origin);
    assert_eq!(t.send(read(1)).await.unwrap().body.len(), PAGE);
    assert_eq!(failure(t.send(read(2)).await), Some(Failure::TooLarge));
    // Fewer envelopes may fit.
    assert!(t.send(read(2)).await.unwrap_err().is_too_slow());
    assert_eq!(t.send(chunk(1)).await.unwrap().body.len(), CHUNK);
    assert_eq!(failure(t.send(chunk(2)).await), Some(Failure::TooLarge));
    assert_eq!(
        failure(t.send(capabilities()).await),
        Some(Failure::TooLarge)
    );
    let appended = t
        .send(post(format!("/v1/libraries/{LIBRARY}/batches"), vec![1]))
        .await
        .unwrap();
    assert_eq!(appended.body.len(), JSON);
    let whole = post(
        format!("/v1/libraries/{LIBRARY}/blobs/{BLOB}/whole"),
        vec![1],
    );
    assert_eq!(failure(t.send(whole).await), Some(Failure::TooLarge));
}

/// With the defaults, a whole sealed chunk is read, where small JSON's bound would refuse it.
#[tokio::test]
async fn by_default_a_whole_file_chunk_is_read_and_json_stays_small() {
    let server = Server::start(|seen| {
        let len = if seen.target.contains("/chunks/") {
            SEALED_CHUNK_LEN
        } else {
            JSON_LIMIT + 1
        };
        Answer::Bytes(http(200, &[], &vec![b'x'; len]))
    });
    let t = HttpTransport::new(server.origin.clone()).unwrap();
    assert_eq!(t.send(chunk(0)).await.unwrap().body.len(), SEALED_CHUNK_LEN);
    assert_eq!(
        failure(t.send(capabilities()).await),
        Some(Failure::TooLarge)
    );
}

/// A sealed chunk includes a small overhead beyond four MiB. Growing a
/// response buffer to the next power of two can almost double its footprint.
#[tokio::test]
async fn full_chunks_do_not_grow_the_response_buffer_past_the_limit() {
    let server = Server::start(|seen| {
        Answer::Bytes(if seen.target.ends_with("/chunks/0") {
            http(200, &[], &vec![b'x'; SEALED_CHUNK_LEN])
        } else {
            chunked(SEALED_CHUNK_LEN)
        })
    });
    let t = HttpTransport::new(server.origin.clone()).unwrap();
    for n in [0, 1] {
        let body = t.send(chunk(n)).await.unwrap().body;
        assert_eq!(body.len(), SEALED_CHUNK_LEN);
        assert_eq!(body.capacity(), SEALED_CHUNK_LEN, "chunk {n}");
    }
}

#[tokio::test]
async fn an_answer_with_no_length_is_refused_once_it_passes_its_limit() {
    let server = Server::start(|seen| {
        Answer::Bytes(chunked(match seen.target.as_str() {
            "/v1/capabilities" => JSON + 1,
            t if t.contains("after=0") => PAGE + 1,
            _ => PAGE,
        }))
    });
    let t = transport(&server.origin);
    assert_eq!(failure(t.send(read(0)).await), Some(Failure::TooLarge));
    assert_eq!(
        failure(t.send(capabilities()).await),
        Some(Failure::TooLarge)
    );
    assert_eq!(t.send(read(1)).await.unwrap().body.len(), PAGE);
}

/// A response can end after all payload bytes but before the terminal
/// HTTP chunk, or while a fixed-length body still has bytes outstanding.
#[tokio::test]
async fn truncated_bodies_are_transport_failures_after_send() {
    let server = Server::start(|seen| {
        let mut bytes = if seen.target.ends_with("/chunks/0") {
            http(200, &[], &vec![7; CHUNK])
        } else {
            chunked(CHUNK)
        };
        bytes.pop();
        Answer::Bytes(bytes)
    });
    let t = transport(&server.origin);
    for n in [0, 1] {
        let err = t.send(chunk(n)).await.unwrap_err();
        assert!(!err.is_unsent());
        assert_eq!(failure(Err(err)), Some(Failure::Body));
    }
}

#[tokio::test]
async fn an_answer_whose_length_understates_is_read_no_further_than_it_says() {
    let server = Server::start(|seen| {
        let mut bytes = if seen.target.contains("after=0") {
            b"HTTP/1.1 200 OK\r\ncontent-length: 10\r\nconnection: close\r\n\r\n".to_vec()
        } else {
            b"HTTP/1.1 200 OK\r\ncontent-length: 1000000000\r\nconnection: close\r\n\r\n".to_vec()
        };
        bytes.extend(std::iter::repeat_n(b'x', PAGE * 4));
        Answer::Bytes(bytes)
    });
    let t = transport(&server.origin);
    assert_eq!(t.send(read(0)).await.unwrap().body.len(), 10);
    assert_eq!(failure(t.send(read(1)).await), Some(Failure::TooLarge));
}

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<String>>>);

struct Collector<'a>(&'a Captured, &'a str);

impl Visit for Collector<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        let line = format!("{} {}={value:?}", self.1, field.name());
        self.0.0.lock().unwrap().push(line);
    }
}

impl<S: tracing::Subscriber> Layer<S> for Captured {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        event.record(&mut Collector(self, event.metadata().target()));
    }
}

#[test]
fn a_failed_request_names_no_address_or_query_in_its_error_or_log() {
    let captured = Captured::default();
    let subscriber = tracing_subscriber::registry().with(captured.clone());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    // With one dispatcher alive, a request's event first met on another test's thread is asked of
    // that thread's subscriber alone, none, and never reaches this one; with two, of every one.
    let _second = tracing::Dispatch::new(tracing_subscriber::registry());
    let text = tracing::subscriber::with_default(subscriber, || runtime.block_on(fail_twice()));
    let lines = captured.0.lock().unwrap().clone();
    assert!(lines.len() >= 2, "{lines:?}");
    for line in lines.iter().chain(&text) {
        for secret in ["after=", LIBRARY, "c2lnbmVk"] {
            assert!(!line.contains(secret), "{secret} in {line}");
        }
    }
    let ours: Vec<&String> = lines
        .iter()
        .filter(|l| l.starts_with("fongo_sync_http"))
        .collect();
    for line in ours.iter().copied().chain(&text) {
        assert!(!line.contains("127.0.0.1"), "{line}");
    }
    assert!(ours.iter().any(|l| l.contains("batches")), "{lines:?}");
}

/// A request that times out and one with no server to reach; their errors' text.
async fn fail_twice() -> Vec<String> {
    let slow = Server::start(|_| Answer::Stall(Vec::new()));
    let timed_out =
        HttpTransport::with_settings(slow.origin, &settings(Duration::from_millis(100)))
            .unwrap()
            .send(read(41))
            .await
            .unwrap_err();
    let timed_out_text = timed_out.to_string();
    assert_eq!(
        timed_out.into_inner().downcast_ref::<Failure>(),
        Some(&Failure::Timeout)
    );

    let closed = TcpListener::bind("127.0.0.1:0").unwrap();
    let origin = Origin::parse(&format!("http://{}", closed.local_addr().unwrap())).unwrap();
    drop(closed);
    let refused = transport(&origin).send(read(42)).await.unwrap_err();
    let text = refused.to_string();
    assert_eq!(
        refused.into_inner().downcast_ref::<Failure>(),
        Some(&Failure::Connect)
    );

    vec![timed_out_text, text]
}

/// An origin on a loopback port nothing listens on, so a connection to it is refused.
fn refusing() -> Origin {
    let closed = TcpListener::bind("127.0.0.1:0").unwrap();
    let origin = Origin::parse(&format!("http://{}", closed.local_addr().unwrap())).unwrap();
    drop(closed);
    origin
}

fn create() -> Request {
    post("/v1/libraries".into(), br#"{"library":"x"}"#.to_vec())
}

#[tokio::test]
async fn a_request_no_connection_was_made_for_is_unsent() {
    let refused = transport(&refusing()).send(create()).await.unwrap_err();
    assert!(refused.is_unsent());
    assert_eq!(failure(Err(refused)), Some(Failure::Connect));

    let plain = TcpListener::bind("127.0.0.1:0").unwrap();
    let origin = Origin::parse(&format!("https://{}", plain.local_addr().unwrap())).unwrap();
    let reading = std::thread::spawn(move || {
        let (mut stream, _) = plain.accept().unwrap();
        stream
            .write_all(b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\n\r\n")
            .unwrap();
        let mut read = Vec::new();
        let _ = stream.read_to_end(&mut read);
        read
    });
    let handshake = transport(&origin).send(create()).await.unwrap_err();
    assert!(handshake.is_unsent());
    let read = reading.join().unwrap();
    assert!(!read.is_empty());
    assert!(!read.windows(9).any(|w| w == b"libraries"));

    let mut unbuildable = get("/v1/capabilities".into());
    unbuildable
        .headers
        .push(("x-fongo-device", "d1\r\nx-other: 1".into()));
    let server = Server::start(|_| Answer::Bytes(http(200, &[], b"{}")));
    let unbuilt = transport(&server.origin)
        .send(unbuildable)
        .await
        .unwrap_err();
    assert!(unbuilt.is_unsent());
    assert!(server.seen().is_empty());
}

#[tokio::test]
async fn a_request_the_server_read_is_never_unsent() {
    let closing = Server::start(|_| Answer::Bytes(Vec::new()));
    let lost = transport(&closing.origin).send(create()).await.unwrap_err();
    assert!(!lost.is_unsent());
    assert_eq!(closing.seen().len(), 1);

    let truncated = Server::start(|_| Answer::Bytes(b"HTTP/1.1 200 OK\r\ncontent-le".to_vec()));
    let cut = transport(&truncated.origin)
        .send(create())
        .await
        .unwrap_err();
    assert!(!cut.is_unsent());

    let slow = Server::start(|_| Answer::Stall(Vec::new()));
    let timed_out =
        HttpTransport::with_settings(slow.origin.clone(), &settings(Duration::from_millis(100)))
            .unwrap()
            .send(create())
            .await
            .unwrap_err();
    assert!(!timed_out.is_unsent());
    assert_eq!(slow.seen().len(), 1);
}

/// Limits a slow send passes and a stalled answer does not reach in full: 100 ms without a byte,
/// 20 s in all.
fn impatient(origin: &Origin) -> HttpTransport {
    let settings = Settings {
        read_timeout: Duration::from_millis(100),
        ..settings(Duration::from_secs(20))
    };
    HttpTransport::with_settings(origin.clone(), &settings).unwrap()
}

/// The read timeout is for a server that has gone silent, not for a request still being sent: a
/// chunk that takes many times that long to send is answered.
#[tokio::test]
async fn a_request_sent_slower_than_the_read_timeout_is_answered() {
    let server = Server::reading_slowly(Duration::from_millis(1), |_| {
        Answer::Bytes(http(200, &[], b"{}"))
    });
    let body = vec![7; SEALED_CHUNK_LEN];
    let target = format!("/v1/libraries/{LIBRARY}/blobs/{BLOB}/chunks/0");
    let started = Instant::now();
    let answer = impatient(&server.origin).send(post(target, body)).await;
    assert_eq!(answer.map(|a| a.status).map_err(|e| e.to_string()), Ok(200));
    assert!(started.elapsed() > Duration::from_millis(300));
    assert_eq!(server.seen()[0].body.len(), SEALED_CHUNK_LEN);
}

/// Before its answer, to a request with no body or a short one, and in the middle of it, where
/// alone a smaller answer may be worth asking for.
#[tokio::test]
async fn a_server_gone_silent_is_given_up_on_long_before_the_request_timeout() {
    let server = Server::start(|seen| {
        Answer::Stall(if seen.target.ends_with("/chunks/1") {
            b"HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\nsome of it".to_vec()
        } else {
            Vec::new()
        })
    });
    let t = impatient(&server.origin);
    for (request, began) in [(capabilities(), false), (create(), false), (chunk(1), true)] {
        let started = Instant::now();
        let error = t.send(request).await.unwrap_err();
        assert_eq!(error.is_too_slow(), began);
        assert_eq!(failure(Err(error)), Some(Failure::Timeout));
        assert!(started.elapsed() < Duration::from_secs(5));
    }
    assert_eq!(server.seen().len(), 3);
}

/// `Origin::configure` drops a proxy the application's builder names for plain `http://`, and
/// keeps it for `https://`; without it, the same builder sends the request through the proxy.
#[tokio::test]
async fn plain_http_never_goes_through_a_proxy() {
    let proxy = Server::start(|_| Answer::Bytes(http(502, &[], b"")));
    let server = Server::start(|_| Answer::Bytes(http(200, &[], b"{}")));
    let builder = || {
        let timeout = Duration::from_secs(5);
        fongo_sync_http::client_builder("test-app/1", timeout, timeout, timeout)
            .proxy(fongo_sync_http::reqwest::Proxy::all(proxy.origin.as_str()).unwrap())
    };
    let url = format!("{}/v1/capabilities", server.origin.as_str());

    let direct = server.origin.configure(builder()).build().unwrap();
    let answer = direct.get(&url).send().await.unwrap();
    assert_eq!(answer.status().as_u16(), 200);
    assert_eq!(server.seen().len(), 1);
    assert!(proxy.seen().is_empty());

    let proxied = builder().build().unwrap();
    let answer = proxied.get(&url).send().await.unwrap();
    assert_eq!(answer.status().as_u16(), 502);
    assert_eq!(server.seen().len(), 1);
    let seen = proxy.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].target, url);

    let secure = Origin::parse("https://sync.example.test").unwrap();
    let tunnelled = secure.configure(builder()).build().unwrap();
    let url = format!("{}/v1/capabilities", secure.as_str());
    assert!(tunnelled.get(&url).send().await.is_err());
    let seen = proxy.seen();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[1].method, "CONNECT");
    assert_eq!(seen[1].target, "sync.example.test:443");
}

/// A server on a loopback port that keeps each connection open and answers every request on it
/// with `{}`, counting the requests each connection carried. The requests sent to it have no body.
struct KeepAlive {
    origin: Origin,
    per_connection: Arc<Mutex<Vec<usize>>>,
}

impl KeepAlive {
    fn start() -> KeepAlive {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let origin = Origin::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let per_connection = Arc::new(Mutex::new(Vec::new()));
        let counts = per_connection.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let at = {
                    let mut counts = counts.lock().unwrap();
                    counts.push(0);
                    counts.len() - 1
                };
                let counts = counts.clone();
                std::thread::spawn(move || answer_each(stream, &counts, at));
            }
        });
        KeepAlive {
            origin,
            per_connection,
        }
    }

    fn per_connection(&self) -> Vec<usize> {
        self.per_connection.lock().unwrap().clone()
    }
}

/// Answers each request read on `stream`, connection `at`, until the client closes it.
fn answer_each(mut stream: TcpStream, counts: &Mutex<Vec<usize>>, at: usize) {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 8192];
    loop {
        while let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            buf.drain(..end + 4);
            counts.lock().unwrap()[at] += 1;
            let answer = b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\n{}";
            if stream.write_all(answer).is_err() {
                return;
            }
        }
        match stream.read(&mut chunk) {
            Ok(0) | Err(_) => return,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
        }
    }
}

/// A clone sends over the connection the original opened, and the original over one the clone
/// used; a transport built anew for the same server opens its own. Connections opened and left
/// unused are allowed: what is asserted is which connection carried each request.
#[tokio::test]
async fn a_clone_shares_its_connections_and_a_new_transport_does_not() {
    let server = KeepAlive::start();
    let t = transport(&server.origin);
    let clone = t.clone();
    t.send(capabilities()).await.unwrap();
    clone.send(capabilities()).await.unwrap();
    t.send(capabilities()).await.unwrap();
    let shared = server.per_connection();
    assert_eq!(shared.iter().max(), Some(&3), "{shared:?}");

    transport(&server.origin)
        .send(capabilities())
        .await
        .unwrap();
    let after = server.per_connection();
    assert_eq!(after.iter().sum::<usize>(), 4, "{after:?}");
    assert_eq!(after.iter().max(), Some(&3), "{after:?}");
}

/// A connection left unused for as long as a silent server is waited for is not used again: what
/// lies between may have dropped it without a word, as while the device slept.
#[tokio::test]
async fn a_connection_unused_for_the_read_timeout_is_not_used_again() {
    let server = KeepAlive::start();
    // Room for a loaded machine: each request must be answered within it.
    let read_timeout = Duration::from_secs(1);
    let settings = Settings {
        read_timeout,
        ..settings(Duration::from_secs(20))
    };
    let t = HttpTransport::with_settings(server.origin.clone(), &settings).unwrap();
    t.send(capabilities()).await.unwrap();
    tokio::time::sleep(read_timeout + Duration::from_millis(200)).await;
    t.send(capabilities()).await.unwrap();
    let carried = server.per_connection();
    assert_eq!(carried.iter().max(), Some(&1), "{carried:?}");
}

/// A server on a loopback port that speaks HTTP/2 without TLS and answers each request with the
/// frame `answer` builds from the request's stream and how many its connection carried before it.
/// Counts the requests, over all connections.
fn http2(answer: fn(usize, [u8; 4]) -> Vec<u8>) -> (String, Arc<Mutex<usize>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(0));
    let count = requests.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { return };
            let count = count.clone();
            std::thread::spawn(move || answer_streams(stream, &count, answer));
        }
    });
    (url, requests)
}

/// Reads frames off `stream` until the client closes it: a length of three bytes, a kind, flags
/// and the stream's number, then that many bytes.
fn answer_streams(
    mut stream: TcpStream,
    count: &Mutex<usize>,
    answer: fn(usize, [u8; 4]) -> Vec<u8>,
) -> Option<()> {
    const HEADERS: u8 = 1;
    const SETTINGS: u8 = 4;
    const ACK: u8 = 1;
    let mut preface = [0; 24];
    stream.read_exact(&mut preface).ok()?;
    assert_eq!(&preface, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
    stream.write_all(&[0, 0, 0, SETTINGS, 0, 0, 0, 0, 0]).ok()?;
    let mut carried = 0;
    loop {
        let mut head = [0; 9];
        stream.read_exact(&mut head).ok()?;
        let [a, b, c, kind, flags, id @ ..] = head;
        let mut payload = vec![0; u32::from_be_bytes([0, a, b, c]) as usize];
        stream.read_exact(&mut payload).ok()?;
        if kind == SETTINGS && flags & ACK == 0 {
            stream
                .write_all(&[0, 0, 0, SETTINGS, ACK, 0, 0, 0, 0])
                .ok()?;
        }
        if kind == HEADERS {
            *count.lock().unwrap() += 1;
            stream.write_all(&answer(carried, id)).ok()?;
            carried += 1;
        }
    }
}

/// A server that turns an HTTP/2 request away, saying it did nothing with it, is sent it once.
#[tokio::test]
async fn a_request_turned_away_over_http2_is_not_sent_again() {
    // RST_STREAM with REFUSED_STREAM.
    let refused_stream = |_, id: [u8; 4]| [&[0, 0, 4, 3, 0], &id[..], &[0, 0, 0, 7]].concat();
    // GOAWAY with NO_ERROR, naming no stream as handled.
    let go_away = |_, _| [&[0, 0, 8, 7, 0, 0, 0, 0, 0], &[0u8; 8][..]].concat();
    for refusal in [refused_stream as fn(usize, [u8; 4]) -> Vec<u8>, go_away] {
        let (url, requests) = http2(refusal);
        let timeout = Duration::from_secs(5);
        let client = fongo_sync_http::client_builder("test-app/1", timeout, timeout, timeout)
            .http2_prior_knowledge()
            .no_proxy()
            .build()
            .unwrap();
        let error = client.get(&url).send().await.unwrap_err();
        assert_eq!(Failure::of(&error), Failure::Request);
        assert!(!fongo_sync_http::unsent(&error));
        assert_eq!(*requests.lock().unwrap(), 1);
    }
}

/// HTTP/2 keeps a connection open after a request on it went unanswered, and every later request
/// would share it: one that has gone silent, as a connection lost while the device slept, fails
/// the request that finds it so and no more, whichever of the two timeouts that request ran into.
#[tokio::test]
async fn a_request_after_an_unanswered_one_over_http2_goes_out_on_a_new_connection() {
    let long = Duration::from_secs(20);
    // Room for a loaded machine: the first and third requests must be answered within it.
    let short = Duration::from_secs(1);
    for (read, request) in [(short, long), (long, short)] {
        // HEADERS with `:status: 200`, ending the stream and its headers, for the first request a
        // connection carries, and nothing after.
        let (url, requests) = http2(|carried, id| match carried {
            0 => [&[0, 0, 1, 1, 5], &id[..], &[0x88]].concat(),
            _ => Vec::new(),
        });
        let client = fongo_sync_http::client_builder("t/1", long, read, request)
            .http2_prior_knowledge()
            .no_proxy()
            .build()
            .unwrap();
        let send = async || client.get(&url).send().await.map_err(|e| Failure::of(&e));
        let at = format!("read {read:?}, request {request:?}");
        assert_eq!(send().await.unwrap().status().as_u16(), 200, "{at}");
        assert_eq!(send().await.unwrap_err(), Failure::Timeout, "{at}");
        // Past the timer's own rounding: a sync asks again after seconds at least.
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(send().await.map(|a| a.status().as_u16()), Ok(200), "{at}");
        assert_eq!(*requests.lock().unwrap(), 3, "{at}");
    }
}
