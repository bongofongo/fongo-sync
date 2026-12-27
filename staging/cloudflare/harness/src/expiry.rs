//! Entitlements that run out, and libraries whose time is up. A library lives a day at least, so
//! its end is asked after by a command of its own: [`ended`].

use std::time::Duration;

use fongo_sync_app::MembershipError;
use fongo_sync_client::protocol::api::{ErrorCode, Route};
use fongo_sync_client::protocol::{HEADER_DEVICE, LibraryId};
use fongo_sync_client::{Error, Method, Request, Transport, present_entitlement};

use crate::device::{Device, Place, ensure};
use crate::phases::Phases;
use crate::{Failure, TOKEN_SECS, token};

/// How long the token lives that is used once in time and once late, and how long it is waited
/// for: a little more, since the server's time is known only to within a second or two.
const SHORT_SECS: u64 = 5;
const LATE: Duration = Duration::from_secs(SHORT_SECS + 3);
const DAY: u64 = 86_400;

/// Whether the server refused with `not_entitled`.
fn is_not_entitled(error: &Error) -> bool {
    let Error::Server { status, code } = error else {
        return false;
    };
    (*status, *code) == (402, ErrorCode::NotEntitled)
}

/// Fails unless a create with a token that `expires` then is refused for it. Gives what the
/// application is told.
async fn refused(device: &Device, expires: u64) -> Result<String, Failure> {
    let Err(error) = device.create_until(expires).await else {
        return Err("the library was created".into());
    };
    match error.downcast_ref() {
        Some(MembershipError::EntitlementRefused(cause)) if is_not_entitled(cause) => {
            Ok(format!("refused: \"{error}\""))
        }
        _ => Err(error),
    }
}

pub async fn scenario(phases: &mut Phases, place: &Place) -> Result<(), Failure> {
    let a = Device::open("A", place).await?;
    let b = Device::open("B", place).await?;
    phases
        .run("A creates with a token that ran out", async || {
            refused(&a, a.now() - 60).await
        })
        .await?;
    phases
        .run("A creates with one good for over a day", async || {
            refused(&a, a.now() + DAY + 60).await
        })
        .await?;
    phases
        .run("A creates with one that ran out meanwhile", async || {
            let expires = a.now() + SHORT_SECS;
            tokio::time::sleep(LATE).await;
            refused(&a, expires).await
        })
        .await?;
    let mut expires = 0;
    phases
        .run("A creates with one good for 5 s", async || {
            expires = a.now() + SHORT_SECS;
            let library = a.create_until(expires).await?;
            Ok(format!("library {}", library.to_hex()))
        })
        .await?;
    phases
        .run("A syncs and B joins once it ran out", async || {
            tokio::time::sleep(LATE).await;
            a.edit(
                "INSERT INTO notes (title, body) VALUES (?, ?)",
                &["note", ""],
            )
            .await?;
            a.sync().await?;
            b.join(&a).await?;
            b.sync().await?;
            ensure!(a.rows().await? == b.rows().await?, "the rows differ");
            Ok("served as before: a token is for creating alone".to_owned())
        })
        .await?;
    phases
        .run("A presents it, and then a new one", async || {
            let (credentials, now) = (a.credentials().await?, || a.now());
            let library = credentials.library_id();
            let old = token(&place.key, library, expires);
            let new = token(&place.key, library, a.now() + TOKEN_SECS);
            match present_entitlement(&a.server, &credentials, &old, now).await {
                Err(error) if is_not_entitled(&error) => {}
                Err(error) => return Err(error.into()),
                Ok(status) => return Err(format!("the old one was taken: {status:?}").into()),
            }
            let status = present_entitlement(&a.server, &credentials, &new, now).await?;
            ensure!(status.entitled, "the new one was taken for nothing");
            Ok("the first refused, the second taken".to_owned())
        })
        .await
}

/// Asks after a library as a device it does not list, and prints what the server answers. Whether
/// it is over. That needs no key of the library's, and is found out before any signature.
pub async fn ended(server: &impl Transport, library: LibraryId) -> Result<bool, Failure> {
    let request = Request {
        method: Method::Get,
        target: Route::Devices(library).path(),
        headers: vec![(HEADER_DEVICE, "0".repeat(32))],
        body: Vec::new(),
    };
    let answer = server.send(request).await?;
    let body = String::from_utf8_lossy(&answer.body);
    println!("{}: {} {body}", library.to_hex(), answer.status);
    let says = |code: ErrorCode| {
        let quoted = format!("\"{}\"", code.as_str());
        answer.status == code.status() && body.contains(&quoted)
    };
    ensure!(
        says(ErrorCode::LibraryDeleted) || says(ErrorCode::UnknownDevice),
        "that says neither that the library lives nor that it is over"
    );
    Ok(says(ErrorCode::LibraryDeleted))
}
