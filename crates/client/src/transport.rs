use std::fmt;
use std::future::Future;

use fongo_sync_protocol::{HEADER_DEVICE, HEADER_TIMESTAMP};

/// The HTTP methods the protocol uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    Get,
    Post,
}

impl Method {
    pub fn as_str(self) -> &'static str {
        match self {
            Method::Get => "GET",
            Method::Post => "POST",
        }
    }
}

/// One request to the server. `target` is the path and query, which the transport appends to the
/// server's origin unchanged: requests are signed over the target exactly as written, so a
/// transport that rewrites it, or a server mounted under a further path prefix, fails to verify.
///
/// `Debug` shows the size of the body, and the value of a header only where it is known to
/// authorise nothing.
#[derive(Clone, PartialEq, Eq)]
pub struct Request {
    pub method: Method,
    pub target: String,
    pub headers: Vec<(&'static str, String)>,
    pub body: Vec<u8>,
}

/// The server's answer, whatever its status. `Debug` shows as little of it as of a [`Request`].
#[derive(Clone, PartialEq, Eq)]
pub struct Response {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

/// The headers whose values `Debug` shows. Any other may hold a credential, as a hosted site's
/// grant, a request's nonce and signature or a cookie do, so only its name is shown.
const SHOWN_HEADERS: [&str; 6] = [
    "content-type",
    "content-length",
    "date",
    "retry-after",
    HEADER_DEVICE,
    HEADER_TIMESTAMP,
];

/// `headers` for `Debug`, by [`SHOWN_HEADERS`].
fn shown<N: AsRef<str>>(headers: &[(N, String)]) -> Vec<(&str, &str)> {
    headers
        .iter()
        .map(|(name, value)| {
            let name = name.as_ref();
            let known = SHOWN_HEADERS.iter().any(|h| name.eq_ignore_ascii_case(h));
            (name, if known { value } else { ".." })
        })
        .collect()
}

impl fmt::Debug for Request {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Request")
            .field("method", &self.method)
            .field("target", &self.target)
            .field("headers", &shown(&self.headers))
            .field("body", &format_args!("{} bytes", self.body.len()))
            .finish()
    }
}

impl fmt::Debug for Response {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Response")
            .field("status", &self.status)
            .field("headers", &shown(&self.headers))
            .field("body", &format_args!("{} bytes", self.body.len()))
            .finish()
    }
}

/// The request did not complete: no connection, a timeout, a reset. Whether the server acted on
/// it is unknown, unless the transport made it with [`TransportError::unsent`].
pub struct TransportError {
    error: Box<dyn std::error::Error + Send + Sync>,
    unsent: bool,
    too_slow: bool,
}

impl TransportError {
    /// A request that may have reached the server.
    pub fn new(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> TransportError {
        TransportError {
            error: error.into(),
            unsent: false,
            too_slow: false,
        }
    }

    /// A request of which no byte left this device, as when the server's name did not resolve,
    /// its port refused the connection, or the TLS handshake failed before the request was
    /// written. Once any byte of a request has been written, part of it may have reached the
    /// server, and the failure is [`TransportError::new`]: a caller that takes `unsent` for a
    /// request the server acted on may act on that server twice.
    pub fn unsent(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> TransportError {
        TransportError {
            error: error.into(),
            unsent: true,
            too_slow: false,
        }
    }

    /// A request whose answer had begun to arrive, and had not arrived whole when the transport's
    /// time for it ran out, or is longer than the transport reads of one. A sync asks again at once
    /// for a smaller page of the log where that is what was being read; a transport that never says
    /// so has the same page asked for by every sync. A server that did not begin to answer is
    /// [`TransportError::new`]: a smaller page would only be waited for again.
    pub fn too_slow(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> TransportError {
        TransportError {
            error: error.into(),
            unsent: false,
            too_slow: true,
        }
    }

    /// Whether the transport ran out of time for an answer that was arriving, or gave up on one
    /// longer than it reads ([`TransportError::too_slow`]).
    pub fn is_too_slow(&self) -> bool {
        self.too_slow
    }

    /// Whether the transport knows that the request never left this device
    /// ([`TransportError::unsent`]). `false` says only that it may have.
    pub fn is_unsent(&self) -> bool {
        self.unsent
    }

    /// The same failure, no longer saying the request was unsent: for a call that reports it
    /// after an earlier request of its own reached the server.
    pub(crate) fn maybe_sent(self) -> TransportError {
        TransportError {
            unsent: false,
            ..self
        }
    }

    pub fn into_inner(self) -> Box<dyn std::error::Error + Send + Sync> {
        self.error
    }
}

impl fmt::Debug for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransportError")
            .field("error", &self.error)
            .field("unsent", &self.unsent)
            .field("too_slow", &self.too_slow)
            .finish()
    }
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error.fmt(f)
    }
}

impl std::error::Error for TransportError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&*self.error)
    }
}

/// Carries requests to a sync server. An application implements it over its own HTTP client.
///
/// Implement it with `async fn send(&self, request: Request) -> Result<Response, TransportError>`;
/// the future must be `Send`. Any status is a response, not an error: a transport returns
/// `TransportError` only when it has no response to give, [`TransportError::unsent`] only when it
/// knows no byte of the request was written, and [`TransportError::too_slow`] where a timeout or
/// a size limit of its own cut an answer short.
pub trait Transport: Send + Sync {
    fn send(
        &self,
        request: Request,
    ) -> impl Future<Output = Result<Response, TransportError>> + Send;
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Fails if either form of `value`'s debug output holds one of `secrets`, as text or as the
    /// numbers its bytes print as, or lacks one of `shown`.
    fn check(value: &impl fmt::Debug, secrets: &[&str], shown: &[&str]) {
        for text in [format!("{value:?}"), format!("{value:#?}")] {
            let numbers: String = text.split_whitespace().collect();
            for secret in secrets {
                let bytes = format!("{:?}", secret.as_bytes()).replace(' ', "");
                assert!(!text.contains(secret), "{secret} in {text}");
                assert!(!numbers.contains(&bytes[1..bytes.len() - 1]), "{text}");
            }
            for part in shown {
                assert!(text.contains(part), "no {part} in {text}");
            }
        }
    }

    #[test]
    fn a_requests_debug_output_hides_what_authorises_it_and_its_body() {
        let request = Request {
            method: Method::Post,
            target: "/v1/libraries/0a/entitlement".to_owned(),
            headers: vec![
                ("content-type", "application/json".to_owned()),
                ("authorization", "Bearer grant-secret".to_owned()),
                ("x-fongo-device", "0b0c".to_owned()),
                ("x-fongo-timestamp", "1700000000".to_owned()),
                ("x-fongo-nonce", "nonce-secret".to_owned()),
                ("x-fongo-signature", "signature-secret".to_owned()),
            ],
            body: b"body-secret".to_vec(),
        };
        check(
            &request,
            &[
                "grant-secret",
                "nonce-secret",
                "signature-secret",
                "body-secret",
            ],
            &[
                "Post",
                "/v1/libraries/0a/entitlement",
                "application/json",
                "authorization",
                "0b0c",
                "1700000000",
                "x-fongo-nonce",
                "x-fongo-signature",
                "11 bytes",
            ],
        );
    }

    #[test]
    fn a_responses_debug_output_hides_its_body_and_the_headers_it_does_not_know() {
        let response = Response {
            status: 418,
            headers: vec![
                (
                    "Date".to_owned(),
                    "Sun, 06 Nov 1994 08:49:37 GMT".to_owned(),
                ),
                ("retry-after".to_owned(), "30".to_owned()),
                ("set-cookie".to_owned(), "session=cookie-secret".to_owned()),
            ],
            body: b"token-secret".to_vec(),
        };
        check(
            &response,
            &["cookie-secret", "token-secret"],
            &[
                "418",
                "Sun, 06 Nov 1994 08:49:37 GMT",
                "retry-after",
                "30",
                "set-cookie",
                "12 bytes",
            ],
        );
    }
}
