//! A small HTTP/1.1 server on a loopback port, for tests that go through an application's real
//! HTTP client: [`TestServer::serve`](crate::TestServer::serve) puts the sync server on one, and
//! [`serve`] puts any other service a test fakes there, such as a site the application signs in
//! through.
//!
//! Each connection carries one request and is closed after its answer, on a thread of its own.
//! It is meant for a test's few requests, not for load. A request that cannot be read is answered
//! 400; a closure that panics, 500. A body is read by its `content-length` or, sent in chunks, by
//! its chunks; `expect: 100-continue` is answered before the body is read, and any other
//! expectation 417. A connection that sends nothing for thirty seconds is closed.

use std::future::Future;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

/// A request as it arrived: header names in lowercase, the body as long as `content-length`
/// said.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpRequest {
    pub method: String,
    /// The path and query, as sent.
    pub target: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl HttpRequest {
    /// The value of the first header named `name`, in any case.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

/// An answer to send. `content-length` and `connection: close` are added.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl HttpResponse {
    pub fn new(status: u16, body: impl Into<Vec<u8>>) -> HttpResponse {
        HttpResponse {
            status,
            headers: Vec::new(),
            body: body.into(),
        }
    }

    /// `value` as a JSON body, with its content type.
    pub fn json<T: serde::Serialize + ?Sized>(status: u16, value: &T) -> HttpResponse {
        let body = serde_json::to_vec(value).expect("a value a test answers with serialises");
        HttpResponse::new(status, body).with_header("content-type", "application/json")
    }

    pub fn with_header(mut self, name: &str, value: &str) -> HttpResponse {
        self.headers.push((name.to_owned(), value.to_owned()));
        self
    }
}

/// Serves `answer` on a loopback port until the returned handle is dropped. Where `answer`
/// gives `None`, the connection is closed with no answer, as a connection lost on the way back
/// would be.
pub fn serve<F>(answer: F) -> std::io::Result<HttpServer>
where
    F: Fn(HttpRequest) -> Option<HttpResponse> + Send + Sync + 'static,
{
    serve_limited(move |request| answer(request).map(|response| (response, usize::MAX)))
}

/// Write at most the given number of body bytes while announcing the full length.
pub(crate) fn serve_limited<F>(answer: F) -> std::io::Result<HttpServer>
where
    F: Fn(HttpRequest) -> Option<(HttpResponse, usize)> + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let stop = Arc::new(AtomicBool::new(false));
    let stopping = stop.clone();
    let answer = Arc::new(answer);
    let accepting = std::thread::spawn(move || {
        for stream in listener.incoming() {
            if stopping.load(Ordering::SeqCst) {
                break;
            }
            if let Ok(stream) = stream {
                let answer = answer.clone();
                std::thread::spawn(move || answer_on(stream, &*answer));
            }
        }
    });
    Ok(HttpServer {
        addr,
        stop,
        accepting: Some(accepting),
    })
}

/// A service on a loopback port. Dropping it stops accepting connections; a request still being
/// answered, such as one a [`TestServer`](crate::TestServer) hangs, is left to its thread.
#[derive(Debug)]
pub struct HttpServer {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    accepting: Option<std::thread::JoinHandle<()>>,
}

impl HttpServer {
    /// The origin, `http://127.0.0.1:<port>`, with no trailing slash.
    pub fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }
}

impl Drop for HttpServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        // Wakes the accept loop so it sees the stop.
        let _ = TcpStream::connect(self.addr);
        if let Some(accepting) = self.accepting.take() {
            let _ = accepting.join();
        }
    }
}

const HEAD_LIMIT: usize = 64 << 10;
const IDLE: Duration = Duration::from_secs(30);

fn answer_on(mut stream: TcpStream, answer: &dyn Fn(HttpRequest) -> Option<(HttpResponse, usize)>) {
    let _ = stream.set_read_timeout(Some(IDLE));
    let _ = stream.set_write_timeout(Some(IDLE));
    let (response, limit) = match read_request(&mut stream) {
        Ok(request) => {
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| answer(request))) {
                Ok(Some(response)) => response,
                Ok(None) => return,
                Err(_) => (
                    HttpResponse::new(500, "the test's answer panicked"),
                    usize::MAX,
                ),
            }
        }
        Err(Unread::Closed) => return,
        Err(Unread::Refused(response)) => (response, usize::MAX),
    };
    write_response(&mut stream, &response, limit);
}

fn write_response(stream: &mut TcpStream, response: &HttpResponse, limit: usize) {
    let mut head = format!(
        "HTTP/1.1 {} -\r\ncontent-length: {}\r\nconnection: close\r\n",
        response.status,
        response.body.len()
    );
    for (name, value) in &response.headers {
        head.push_str(name);
        head.push_str(": ");
        head.push_str(value);
        head.push_str("\r\n");
    }
    head.push_str("\r\n");
    let _ = stream.write_all(head.as_bytes());
    let _ = stream.write_all(&response.body[..limit.min(response.body.len())]);
}

/// Why no request was read: the connection ended or went quiet, or what to answer instead.
enum Unread {
    Closed,
    Refused(HttpResponse),
}

fn bad(why: &str) -> Unread {
    Unread::Refused(HttpResponse::new(400, why))
}

/// Reads from `stream` into `seen` until it holds `at_least` bytes.
fn fill(stream: &mut TcpStream, seen: &mut Vec<u8>, at_least: usize) -> Result<(), Unread> {
    let mut buf = [0u8; 8192];
    while seen.len() < at_least {
        match stream.read(&mut buf) {
            Ok(0) | Err(_) => return Err(Unread::Closed),
            Ok(n) => seen.extend_from_slice(&buf[..n]),
        }
    }
    Ok(())
}

fn read_request(stream: &mut TcpStream) -> Result<HttpRequest, Unread> {
    let mut seen = Vec::new();
    let head_end = loop {
        if let Some(at) = seen.windows(4).position(|w| w == b"\r\n\r\n") {
            break at;
        }
        if seen.len() > HEAD_LIMIT {
            return Err(Unread::Refused(HttpResponse::new(
                431,
                "the head is too long",
            )));
        }
        let had = seen.len();
        fill(stream, &mut seen, had + 1)?;
    };
    let head = std::str::from_utf8(&seen[..head_end]).map_err(|_| bad("the head is not UTF-8"))?;
    let mut lines = head.split("\r\n");
    let mut first = lines.next().unwrap_or_default().split(' ');
    let (Some(method), Some(target), Some(_version)) = (first.next(), first.next(), first.next())
    else {
        return Err(bad(
            "the request line is not a method, a target and a version",
        ));
    };
    let (method, target) = (method.to_owned(), target.to_owned());
    let mut headers = Vec::new();
    for line in lines {
        let (name, value) = line
            .split_once(':')
            .ok_or_else(|| bad("a header line has no colon"))?;
        headers.push((name.trim().to_ascii_lowercase(), value.trim().to_owned()));
    }
    let value = |name: &str| {
        headers
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    };
    let chunked = match value("transfer-encoding") {
        None => false,
        Some(coding) if coding.eq_ignore_ascii_case("chunked") => true,
        Some(_) => {
            return Err(Unread::Refused(HttpResponse::new(
                501,
                "no transfer coding but chunked is read",
            )));
        }
    };
    let mut lengths = headers
        .iter()
        .filter(|(n, _)| n == "content-length")
        .map(|(_, v)| v.as_str());
    let length = match lengths.next() {
        Some(_) if chunked => return Err(bad("both a length and chunks")),
        Some(length) if lengths.any(|other| other != length) => {
            return Err(bad("two lengths that differ"));
        }
        Some(length) => length
            .parse()
            .map_err(|_| bad("the length is not a number"))?,
        None => 0usize,
    };
    match value("expect") {
        None => {}
        Some(expect) if expect.eq_ignore_ascii_case("100-continue") => {
            stream
                .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
                .map_err(|_| Unread::Closed)?;
        }
        Some(_) => {
            return Err(Unread::Refused(HttpResponse::new(
                417,
                "no expectation but 100-continue is met",
            )));
        }
    }
    let mut rest = seen.split_off(head_end + 4);
    let body = if chunked {
        read_chunks(stream, rest)?
    } else {
        fill(stream, &mut rest, length)?;
        rest.truncate(length);
        rest
    };
    Ok(HttpRequest {
        method,
        target,
        headers,
        body,
    })
}

/// A body sent in chunks, `seen` its start: each chunk's size in hex on a line of its own, then
/// its bytes and a line end, until a chunk of size 0 and the trailer's end.
fn read_chunks(stream: &mut TcpStream, mut seen: Vec<u8>) -> Result<Vec<u8>, Unread> {
    let mut body = Vec::new();
    let mut at = 0;
    loop {
        let line_end = loop {
            if let Some(end) = seen[at..].windows(2).position(|w| w == b"\r\n") {
                break at + end;
            }
            if seen.len() - at > HEAD_LIMIT {
                return Err(bad("a chunk's size line is too long"));
            }
            let had = seen.len();
            fill(stream, &mut seen, had + 1)?;
        };
        let line = std::str::from_utf8(&seen[at..line_end]).map_err(|_| bad("a chunk size"))?;
        let size = line.split(';').next().unwrap_or_default().trim();
        let size = usize::from_str_radix(size, 16).map_err(|_| bad("a chunk's size is not hex"))?;
        at = line_end + 2;
        if size == 0 {
            // The trailer, if any, ends with an empty line.
            loop {
                if let Some(end) = seen[at..].windows(2).position(|w| w == b"\r\n") {
                    if end == 0 {
                        return Ok(body);
                    }
                    at += end + 2;
                    continue;
                }
                let had = seen.len();
                fill(stream, &mut seen, had + 1)?;
            }
        }
        let end = at
            .checked_add(size)
            .and_then(|end| end.checked_add(2))
            .ok_or_else(|| bad("a chunk's size is past any length"))?;
        fill(stream, &mut seen, end)?;
        if &seen[end - 2..end] != b"\r\n" {
            return Err(bad("a chunk is longer than its size"));
        }
        body.extend_from_slice(&seen[at..end - 2]);
        at = end;
    }
}

/// Runs `future` to completion on this thread, parking it while the future waits, or gives up
/// after `limit`.
pub(crate) fn block_on_for<F: Future>(future: F, limit: Duration) -> Option<F::Output> {
    struct Unpark(std::thread::Thread);

    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }

    let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    let until = std::time::Instant::now() + limit;
    loop {
        match future.as_mut().poll(&mut cx) {
            Poll::Ready(output) => return Some(output),
            Poll::Pending => {
                let left = until.saturating_duration_since(std::time::Instant::now());
                if left.is_zero() {
                    return None;
                }
                std::thread::park_timeout(left);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    #[test]
    fn a_future_that_never_ends_is_given_up_on() {
        let never = std::future::pending::<()>();
        assert_eq!(super::block_on_for(never, Duration::from_millis(20)), None);
        assert_eq!(super::block_on_for(async { 7 }, Duration::ZERO), Some(7));
    }
}
