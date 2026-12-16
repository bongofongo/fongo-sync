use std::fmt;
use std::future::Future;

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
#[derive(Clone, PartialEq, Eq)]
pub struct Request {
    pub method: Method,
    pub target: String,
    pub headers: Vec<(&'static str, String)>,
    pub body: Vec<u8>,
}

impl fmt::Debug for Request {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Request")
            .field("method", &self.method)
            .finish()
    }
}

/// The server's answer, whatever its status.
#[derive(Clone, PartialEq, Eq)]
pub struct Response {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl fmt::Debug for Response {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Response")
            .field("status", &self.status)
            .finish()
    }
}

/// The request did not complete: no connection, a timeout, a reset. Whether the server acted on
/// it is unknown, unless the transport made it with [`TransportError::unsent`].
pub struct TransportError {
    error: Box<dyn std::error::Error + Send + Sync>,
    unsent: bool,
}

impl TransportError {
    /// A request that may have reached the server.
    pub fn new(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> TransportError {
        TransportError {
            error: error.into(),
            unsent: false,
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
        }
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
/// `TransportError` only when it has no response to give, and [`TransportError::unsent`] only
/// when it knows no byte of the request was written.
///
/// Request and response `Debug` output shows only the method or status. Custom transports
/// must keep targets, headers and bodies out of logs, including HTTP tracing. Sanitize
/// errors before wrapping or logging them. [`TransportError`] exposes the underlying
/// error through `Debug`, `Display` and the error source chain.
pub trait Transport: Send + Sync {
    fn send(
        &self,
        request: Request,
    ) -> impl Future<Output = Result<Response, TransportError>> + Send;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_shows_only_method_or_status() {
        for (target, name, value, bytes) in [
            ("/one?q=1", "x-one", "first", [0, 17, 255]),
            ("/two?q=2", "x-two", "other", [1, 23, 254]),
        ] {
            let request = Request {
                method: Method::Post,
                target: target.into(),
                headers: vec![(name, value.into())],
                body: bytes.to_vec(),
            };
            let response = Response {
                status: 403,
                headers: vec![(name.into(), value.into())],
                body: bytes.to_vec(),
            };
            assert!(format!("{request:?}") == "Request { method: Post }");
            assert!(format!("{request:#?}") == "Request {\n    method: Post,\n}");
            assert!(format!("{response:?}") == "Response { status: 403 }");
            assert!(format!("{response:#?}") == "Response {\n    status: 403,\n}");
            assert!(request.target == target && request.body == bytes);
            assert!(request.headers == [(name, value.into())]);
            assert!(response.headers == [(name.into(), value.into())] && response.body == bytes);
        }
    }
}
