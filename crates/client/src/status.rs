//! A library's status on the server, and presenting an entitlement for a library that exists.

use fongo_sync_protocol::api::{Entitlement, LibraryStatus, Route};

use crate::credentials::Credentials;
use crate::error::Error;
use crate::rpc::{Body, Rpc, json};
use crate::standing::Feature;
use crate::transport::{Method, Transport};

/// Reads whether the library is entitled to the service and the file storage counted against it.
/// `used_bytes` and `allowance_bytes` count stored file bytes only, not envelopes.
///
/// Fails with [`Error::NotOffered`]`(`[`Feature::LibraryStatus`]`)`, having sent nothing but the
/// request for the server's capabilities, when the server does not offer files, with which it
/// offers the status. The application then shows no status, and learns of a lapse from a sync
/// refused with [`crate::Standing::NotEntitled`].
///
/// Signed by this device: refused [`crate::Standing::DeviceRemoved`] once it was removed. It
/// changes nothing on the server, so it may be repeated freely.
///
/// The call changes nothing on the server, so whether an [`Error::Transport`]
/// [`is_unsent`](crate::TransportError::is_unsent) matters to no caller: call again.
pub async fn library_status<T: Transport>(
    transport: &T,
    credentials: &Credentials,
    now: impl Fn() -> u64 + Sync,
) -> Result<LibraryStatus, Error> {
    let rpc = Rpc {
        transport,
        now: &now,
    };
    offered(&rpc).await?;
    status(&rpc, credentials).await
}

/// [`library_status`] of a server known to offer it.
pub(crate) async fn status<T: Transport, N: Fn() -> u64 + Sync>(
    rpc: &Rpc<'_, T, N>,
    credentials: &Credentials,
) -> Result<LibraryStatus, Error> {
    let body = rpc
        .call(
            Method::Get,
            Route::Status(credentials.library_id()).path(),
            Body::Empty,
            Some(credentials.device()),
        )
        .await?;
    json(&body, "the library's status is not the documented JSON")
}

/// Presents `entitlement`, a token the server's operator issued for this library, as when the
/// user renews a lapsed subscription, and returns the library's status after the server took it
/// into account. A server without an entitlement policy ignores the token and answers the status.
///
/// A token the server reads but no longer acts on, such as one older than the one it holds,
/// leaves the status as it was and is answered with it: compare `entitled` with what it was. One
/// the server cannot verify is refused with [`crate::Standing::NotEntitled`]: tell the user that
/// the purchase could not be confirmed.
///
/// Presenting a token twice changes nothing the first did not. After a lost response, read
/// [`library_status`] rather than presenting a token again that may have expired meanwhile.
///
/// The token is a bearer secret: this crate sends it only in this request and never puts it in
/// an [`Error`]; the application must not log it either.
///
/// Fails with [`Error::NotOffered`]`(`[`Feature::LibraryStatus`]`)` as [`library_status`] does;
/// a server that does not offer it takes a renewal only through its operator.
///
/// An [`Error::Transport`] that [`is_unsent`](crate::TransportError::is_unsent) means that the
/// request to present the token never left this device, as the transport reports it: the call
/// reports it unsent only for that request, or a read before it, never once that request was sent.
pub async fn present_entitlement<T: Transport>(
    transport: &T,
    credentials: &Credentials,
    entitlement: &str,
    now: impl Fn() -> u64 + Sync,
) -> Result<LibraryStatus, Error> {
    let rpc = Rpc {
        transport,
        now: &now,
    };
    offered(&rpc).await?;
    let request = Entitlement {
        entitlement: entitlement.to_owned(),
    };
    let body = serde_json::to_vec(&request).expect("protocol messages serialise");
    let body = rpc
        .call(
            Method::Post,
            Route::Entitlement(credentials.library_id()).path(),
            Body::Json(body),
            Some(credentials.device()),
        )
        .await?;
    json(&body, "the library's status is not the documented JSON")
}

async fn offered<T: Transport, N: Fn() -> u64 + Sync>(rpc: &Rpc<'_, T, N>) -> Result<(), Error> {
    if rpc.capabilities().await?.blobs {
        Ok(())
    } else {
        Err(Error::NotOffered(Feature::LibraryStatus))
    }
}
