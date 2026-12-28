//! [`HttpTransport`]: the client's [`Transport`] over HTTP, for an application that has no HTTP
//! client of its own to carry the requests. It uses reqwest with rustls and the web PKI's root
//! certificates alone, whatever features of reqwest another crate turns on, so it needs no system
//! TLS library and trusts no certificate added to the system's.
//!
//! ```
//! use fongo_sync_http::{HttpTransport, Origin, Settings};
//!
//! let origin = Origin::parse("https://sync.example.org")?;
//! let settings = Settings {
//!     user_agent: "my-app/1.0".into(),
//!     ..Settings::default()
//! };
//! let transport = HttpTransport::with_settings(origin, &settings)?;
//! // `&transport` is what `fongo_sync_client::sync` and the client's other calls take.
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! What it does on its own account:
//!
//! - **Only a server's root.** Requests are signed over their target exactly as written, so a
//!   server under a further path could not verify them; [`Origin::parse`] accepts an address with
//!   nothing after the host but an optional `/`, and no user name or password.
//! - **`https://`, except nearby.** Plain `http://` is accepted only for this computer and private
//!   networks ([`Origin::require_secure`]), and never through a proxy. `https://` goes through the
//!   HTTP proxy that `HTTPS_PROXY` names in the process's environment, or else `ALL_PROXY`, but for
//!   the hosts in `NO_PROXY` (each also in lower case); where another crate turns on reqwest's
//!   `system-proxy` feature, macOS's and Windows's own setting counts too. The proxy carries the
//!   TLS connection to the server and learns the server's name and port, not what is sent.
//! - **No redirects.** A redirect would carry the signed headers to a target they were not signed
//!   for, perhaps on another host, so a 3xx is handed to the client as the answer.
//! - **No retries.** The client decides what a failed request means, and its next sync tries again.
//!   A request a server turned away over HTTP/2 without acting on it is not sent again either. Only
//!   one that a kept connection closed on before any of it was written goes out over another.
//!   An unused connection is kept only as long as a silent server is waited for, so where one was
//!   lost without a word, as while the device slept, the next try goes out over a new one.
//!   A request that never left, because no connection was made for it, fails
//!   [unsent](fongo_sync_client::TransportError::unsent) ([`unsent`]).
//! - **Bounded answers.** A read of the log may be large; a file chunk is at most
//!   [`SEALED_CHUNK_LEN`]; anything else is small JSON. An answer over its bound fails with
//!   [`Failure::TooLarge`], whatever its `Content-Length` said, rather than exhaust memory; a sync asks
//!   again for a page of the log over it, with fewer envelopes. Answers are never decompressed.
//! - **Nothing of a request in an error or in this crate's log lines.** A target carries the
//!   library's id and the log position being read, and the headers a signature, so neither
//!   appears: errors say what failed ([`Failure`]) and this crate's `debug` lines name the
//!   endpoint only. Nor does anything of a response's body. reqwest's, hyper-util's and rustls's
//!   own `debug` and `trace` lines do name the server's host and port; an application that keeps
//!   the address out of its logs filters them out, as with
//!   `reqwest=info,hyper_util=info,rustls=info`.
//!
//! [`client_builder`], [`Origin::configure`] and [`read_limited`] build another client the same
//! way, for an application's own service beside the sync server.

use std::time::Duration;

use fongo_sync_client::protocol::SEALED_CHUNK_LEN;
use fongo_sync_client::protocol::api::Route;
use fongo_sync_client::{Method, Request, Response, Transport, TransportError};
use tokio::time::timeout;

mod origin;

pub use origin::{AddressError, NeedsHttps, Origin};
/// The reqwest this crate builds on, for [`client_builder`] and [`read_limited`].
pub use reqwest;

/// How long a connection may take to open.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// A server that has gone silent is given up on after this long without a byte of its answer. The
/// wait for the first byte is longer by what sending the request's body may take, as nothing here
/// tells when the last byte of it has left: a body of a megabyte or more is bounded by
/// [`REQUEST_TIMEOUT`] alone.
pub const READ_TIMEOUT: Duration = Duration::from_secs(30);
/// A whole request, answer included: short enough that a server trickling bytes cannot hold a
/// request for ever. It does not bound a sync: a server that gives its log one envelope a page, each
/// just in time, holds the sync and the library's turn for as many requests as it has envelopes to
/// give. An application that bounds the whole drops the sync's future, which keeps what was
/// committed. A page at [`PAGE_LIMIT`] takes a link of some 3.6 Mbit/s to arrive within it; over a
/// slower one the sync asks for smaller pages ([`TransportError::too_slow`]). It bounds sending too:
/// a file chunk of 4 MiB takes a link that carries some 115 kbit/s of it, and below that no chunk
/// is ever sent; an application for slower links sets a longer one in [`Settings`].
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(300);

/// The largest answer to a read of the log. A page's size is bounded only by capabilities a
/// server may leave out (`max_page_batches`, `max_batch_bytes`, `max_page_bytes`; absent means
/// unlimited), so no legitimate maximum is knowable here: this is a fixed ceiling, far above what
/// a page of a real library reaches. The sync asks for smaller pages where one does
/// ([`TransportError::too_slow`]), and fails where one envelope alone is over it.
pub const PAGE_LIMIT: usize = 128 << 20;
/// The largest answer to a read of a file chunk: a sealed chunk, which is never longer.
pub const CHUNK_LIMIT: usize = SEALED_CHUNK_LEN;
/// The largest answer to anything else: capabilities, a device list, an append's position, an
/// error. All are small JSON.
pub const JSON_LIMIT: usize = 1 << 20;

/// Bytes a second a request's body is allowed for before the server's silence counts against it. A
/// link much slower carries no body of note within [`REQUEST_TIMEOUT`].
const SLOWEST_SEND: u64 = 4 << 10;

/// The longest an unused connection is kept, however long a request may take: reqwest's own
/// default.
const LONGEST_IDLE: Duration = Duration::from_secs(90);

/// What a transport is built with. [`Settings::default`] holds the constants of this crate and
/// a user agent naming it; an application names itself instead.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings {
    pub user_agent: String,
    pub connect_timeout: Duration,
    /// How long the server may send nothing, once the request's body has had time to be sent. See
    /// [`READ_TIMEOUT`].
    pub read_timeout: Duration,
    /// The whole request, sending its body and reading its answer included.
    pub request_timeout: Duration,
    pub page_limit: usize,
    pub chunk_limit: usize,
    pub json_limit: usize,
}

impl Default for Settings {
    fn default() -> Settings {
        Settings {
            user_agent: concat!("fongo-sync/", env!("CARGO_PKG_VERSION")).to_owned(),
            connect_timeout: CONNECT_TIMEOUT,
            read_timeout: READ_TIMEOUT,
            request_timeout: REQUEST_TIMEOUT,
            page_limit: PAGE_LIMIT,
            chunk_limit: CHUNK_LIMIT,
            json_limit: JSON_LIMIT,
        }
    }
}

/// Why a transport could not be built.
#[derive(Debug, thiserror::Error)]
pub enum BuildError {
    #[error(transparent)]
    NeedsHttps(#[from] NeedsHttps),
    /// reqwest could not set up its client, such as its TLS configuration.
    #[error("the HTTP client could not be set up")]
    Client(#[source] reqwest::Error),
}

/// Carries the client's requests to one server. Cloning it shares its connections.
#[derive(Debug, Clone)]
pub struct HttpTransport {
    client: reqwest::Client,
    origin: Origin,
    read_timeout: Duration,
    page_limit: usize,
    chunk_limit: usize,
    json_limit: usize,
}

impl HttpTransport {
    /// [`HttpTransport::with_settings`] with [`Settings::default`].
    pub fn new(origin: Origin) -> Result<HttpTransport, BuildError> {
        HttpTransport::with_settings(origin, &Settings::default())
    }

    /// Refuses an origin [`Origin::require_secure`] refuses.
    pub fn with_settings(origin: Origin, settings: &Settings) -> Result<HttpTransport, BuildError> {
        origin.require_secure()?;
        // Without reqwest's read timeout, which runs while a body is still being sent.
        let builder = builder(
            &settings.user_agent,
            settings.connect_timeout,
            settings.read_timeout,
            settings.request_timeout,
        );
        let client = origin
            .configure(builder)
            .build()
            .map_err(BuildError::Client)?;
        Ok(HttpTransport {
            client,
            origin,
            read_timeout: settings.read_timeout,
            page_limit: settings.page_limit,
            chunk_limit: settings.chunk_limit,
            json_limit: settings.json_limit,
        })
    }

    pub fn origin(&self) -> &Origin {
        &self.origin
    }

    fn limit(&self, request: &Request) -> usize {
        match (request.method, Route::parse(&request.target)) {
            (Method::Get, Some((Route::Batches(_), _))) => self.page_limit,
            (Method::Get, Some((Route::BlobChunk(..), _))) => self.chunk_limit,
            _ => self.json_limit,
        }
    }
}

/// A reqwest client builder as this crate's transport is built: the user agent and timeouts
/// given, rustls trusting the web PKI's root certificates alone, no redirect followed (a 3xx is the
/// answer), no request sent again, no decompression, and no connection used again once it was left
/// for `read`, `request` or 90 seconds, whichever is shortest. Unlike the transport's, `read` is
/// reqwest's own read timeout, which also runs while a request's body is being sent: a body that
/// takes longer to send fails.
pub fn client_builder(
    user_agent: &str,
    connect: Duration,
    read: Duration,
    request: Duration,
) -> reqwest::ClientBuilder {
    builder(user_agent, connect, read, request).read_timeout(read)
}

/// `read` bounds only how long an unused connection is kept.
fn builder(
    user_agent: &str,
    connect: Duration,
    read: Duration,
    request: Duration,
) -> reqwest::ClientBuilder {
    // Another crate in an application's build may turn on features of the same reqwest: its default
    // ones make the system's TLS library the backend, and `rustls-tls-native-roots` adds the
    // system's root certificates, where a user or a company may have put one that can read the
    // traffic. So the backend and its roots are named, not left to the defaults. The second call
    // turns off every built-in root, the web PKI's among them, as no call for the system's alone
    // exists without that feature; the third turns the web PKI's on again.
    reqwest::Client::builder()
        .use_rustls_tls()
        .tls_built_in_root_certs(false)
        .tls_built_in_webpki_certs(true)
        .user_agent(user_agent)
        .connect_timeout(connect)
        .timeout(request)
        // An HTTP/2 connection stays open after a request on it went unanswered, and every later
        // request would share it. Kept no longer than that wait, counted from the start of its
        // last request, it is not used again. HTTP/2's own pings would find it out too, but over
        // a slow link one waits behind the body being sent, and would end a send that is going
        // well.
        .pool_idle_timeout(read.min(request).min(LONGEST_IDLE))
        .redirect(reqwest::redirect::Policy::none())
        // reqwest would send a request again, twice at most, where the server refused its HTTP/2
        // stream or was closing the connection.
        .retry(reqwest::retry::never())
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .no_zstd()
}

/// Why a request got no response, or its answer was not read. Says nothing of where it was going.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Failure {
    #[error("the sync server did not answer in time")]
    Timeout,
    #[error("could not connect to the sync server")]
    Connect,
    #[error("the request to the sync server failed")]
    Request,
    #[error("the sync server's answer could not be read")]
    Body,
    #[error("the sync server's answer is larger than any it should send")]
    TooLarge,
}

impl Failure {
    pub fn of(e: &reqwest::Error) -> Failure {
        if e.is_timeout() {
            Failure::Timeout
        } else if e.is_connect() {
            Failure::Connect
        } else if e.is_body() || e.is_decode() {
            Failure::Body
        } else {
            Failure::Request
        }
    }
}

/// Whether `e` came before any byte of the request was written: the request could not be built,
/// or no connection was made for it (the name did not resolve, the port refused, the TLS
/// handshake or a proxy's tunnel failed, or connecting timed out). A request is handed to a
/// connection only once it is made, so a failure after that may follow a partial write and is
/// never counted here, nor is the whole request's timeout, which may fire after the write.
pub fn unsent(e: &reqwest::Error) -> bool {
    e.is_builder() || e.is_connect()
}

/// The body, refused once it passes `limit` bytes whatever its `Content-Length` said.
pub async fn read_limited(response: reqwest::Response, limit: usize) -> Result<Vec<u8>, Failure> {
    read_body(response, limit, Duration::MAX).await
}

/// [`read_limited`], given up on after `idle` without a byte.
async fn read_body(
    mut response: reqwest::Response,
    limit: usize,
    idle: Duration,
) -> Result<Vec<u8>, Failure> {
    let ceiling = match response.content_length() {
        Some(len) if len > limit as u64 => return Err(Failure::TooLarge),
        Some(len) => len as usize,
        None => limit,
    };
    let mut body = Vec::new();
    while let Some(chunk) = timeout(idle, response.chunk())
        .await
        .map_err(|_| Failure::Timeout)?
        .map_err(|e| Failure::of(&e))?
    {
        if chunk.len() > limit - body.len() {
            return Err(Failure::TooLarge);
        }
        let needed = body.len() + chunk.len();
        if needed > body.capacity() {
            // Grow only as bytes arrive. Cap geometric growth so the tag
            // on a full file chunk doesn't nearly double the allocation.
            let next = body.capacity().saturating_mul(2).min(ceiling).max(needed);
            body.reserve_exact(next - body.len());
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// The endpoint a target names, for logs: never its library id, blob id or query.
fn endpoint(target: &str) -> &'static str {
    match Route::parse(target) {
        Some((route, _)) => match route {
            Route::Capabilities => "capabilities",
            Route::Libraries => "libraries",
            Route::Devices(_) => "devices",
            Route::RemoveDevice(_) => "remove device",
            Route::Batches(_) => "batches",
            Route::BatchesClaiming(_) => "batches claiming",
            Route::Notifications(_) => "notifications",
            Route::Settled(_) => "settled",
            Route::Status(_) => "status",
            Route::Entitlement(_) => "entitlement",
            Route::Blob(..) => "blob",
            Route::BlobChunk(..) => "blob chunk",
            Route::BlobComplete(..) => "blob complete",
            Route::BlobWhole(..) => "blob whole",
            Route::BlobsQuery(_) => "blobs query",
            Route::BlobsClaim(_) => "blobs claim",
            Route::BlobsRetire(_) => "blobs retire",
        },
        None => "unknown",
    }
}

impl Transport for HttpTransport {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        let endpoint = endpoint(&request.target);
        let limit = self.limit(&request);
        let method = match request.method {
            Method::Get => reqwest::Method::GET,
            Method::Post => reqwest::Method::POST,
        };
        let sending = Duration::from_secs(request.body.len() as u64 / SLOWEST_SEND);
        let mut builder = self.client.request(
            method,
            format!("{}{}", self.origin.as_str(), request.target),
        );
        for (name, value) in &request.headers {
            builder = builder.header(*name, value);
        }
        if request.method == Method::Post {
            builder = builder.body(request.body);
        }
        let response = timeout(self.read_timeout.saturating_add(sending), builder.send())
            .await
            .map_err(|_| (Failure::Timeout, false))
            .and_then(|sent| sent.map_err(|e| (Failure::of(&e), unsent(&e))))
            .map_err(|(failure, unsent)| {
                tracing::debug!(endpoint, %failure, "sync request got no response");
                if unsent {
                    TransportError::unsent(failure)
                } else {
                    TransportError::new(failure)
                }
            })?;
        let status = response.status().as_u16();
        let headers = response
            .headers()
            .iter()
            .filter_map(|(name, value)| {
                Some((name.as_str().to_owned(), value.to_str().ok()?.to_owned()))
            })
            .collect();
        let body = read_body(response, limit, self.read_timeout)
            .await
            .map_err(|failure| {
                tracing::debug!(endpoint, status, %failure, "sync server's answer was not read");
                match failure {
                    // A page with fewer envelopes may arrive in time, or within the limit.
                    Failure::Timeout | Failure::TooLarge => TransportError::too_slow(failure),
                    _ => TransportError::new(failure),
                }
            })?;
        if !(200..300).contains(&status) {
            tracing::debug!(endpoint, status, "sync server refused a request");
        }
        Ok(Response {
            status,
            headers,
            body,
        })
    }
}
