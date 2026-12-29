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
                Ok(status) if !status.entitled => return Ok(not_entitled()),
                Ok(_) => self.refused.store(false, Ordering::Relaxed),
                Err(ClientError::Transport(error)) => return Err(error),
                // A server without files offers no status: only the append can tell.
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

fn not_entitled() -> Response {
    let code = ErrorCode::NotEntitled;
    let body = ErrorBody {
        code,
        message: code.message().to_owned(),
        fallback: None,
    };
    Response {
        status: code.status(),
        headers: Vec::new(),
        body: serde_json::to_vec(&body).expect("protocol messages serialise"),
    }
}
