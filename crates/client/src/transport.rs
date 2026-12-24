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
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    pub method: Method,
    pub target: String,
    pub headers: Vec<(&'static str, String)>,
    pub body: Vec<u8>,
}

/// The server's answer, whatever its status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Response {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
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
    /// time for it ran out. A sync asks again at once for a smaller page of the log where that is
    /// what was being read; a transport that never says so has the same page asked for by every
    /// sync. A server that did not begin to answer is [`TransportError::new`]: a smaller page would
    /// only be waited for again.
    pub fn too_slow(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> TransportError {
        TransportError {
            error: error.into(),
            unsent: false,
            too_slow: true,
        }
    }

    /// Whether the transport ran out of time for an answer that was arriving
    /// ([`TransportError::too_slow`]).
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
/// knows no byte of the request was written, and [`TransportError::too_slow`] where a timeout of
/// its own cut an answer short.
pub trait Transport: Send + Sync {
    fn send(
        &self,
        request: Request,
    ) -> impl Future<Output = Result<Response, TransportError>> + Send;
}
