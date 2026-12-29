//! Asking whether a library is entitled again before sending what was refused for want of it.

use std::sync::atomic::{AtomicBool, Ordering};

use fongo_sync_client::protocol::api::{ErrorBody, ErrorCode, Route};
use fongo_sync_client::{
    Credentials, Error as ClientError, Method, Request, Response, Transport, TransportError,
    library_status,
};

/// The transport of a sync, which while `refused` is set asks for the library's status before an
/// append. Where the server says that the library is still not entitled, the append is answered
/// `not_entitled` here, as the server would, without its envelope being sent: a sync that checks
/// on a lapsed library over and over then costs two small requests, not the envelope each time.
/// While the status cannot be read for now, the append fails as that did, and the next sync asks
/// again: the envelope went up in vain once, and nothing says yet that it would not now.
/// Everything else goes as it is, so the sync still receives what others sent.
pub(crate) struct Asking<'a, T, N> {
    pub(crate) transport: &'a T,
    pub(crate) credentials: &'a Credentials,
    pub(crate) now: &'a N,
    /// The library was last found not entitled. Cleared once the server says it is, or takes an
    /// append, so that the envelopes after go without asking.
    pub(crate) refused: &'a AtomicBool,
}

impl<T: Transport, N: Fn() -> u64 + Sync> Transport for Asking<'_, T, N> {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        let asks = self.refused.load(Ordering::Relaxed) && appends(&request);
        if asks {
            match library_status(self.transport, self.credentials, self.now).await {
                Ok(status) if !status.entitled => {
                    let code = ErrorCode::NotEntitled;
                    return Ok(refusal(code.status(), code));
                }
                Ok(_) => self.refused.store(false, Ordering::Relaxed),
                Err(ClientError::Transport(error)) => return Err(error),
                // Refused for now: too many requests, or a failure of the server's own.
                Err(ClientError::Server { status, code }) if status == 429 || status >= 500 => {
                    return Ok(refusal(status, code));
                }
                // A server without files offers no status, and any other answer may be the one it
                // gives every time: only the append can tell.
                Err(_) => {}
            }
        }
        let response = self.transport.send(request).await?;
        if asks && (200..300).contains(&response.status) {
            self.refused.store(false, Ordering::Relaxed);
        }
        Ok(response)
    }
}

fn appends(request: &Request) -> bool {
    request.method == Method::Post
        && matches!(
            Route::parse(&request.target),
            Some((Route::Batches(_) | Route::BatchesClaiming(_), _))
        )
}

/// The answer of a server that refuses a request with `status` and `code`.
fn refusal(status: u16, code: ErrorCode) -> Response {
    Response {
        status,
        headers: Vec::new(),
        body: serde_json::to_vec(&ErrorBody::new(code)).expect("protocol messages serialise"),
    }
}
