//! Listing a library's devices and removing one.

use fongo_sync_protocol::api::{
    Capabilities, Devices, ErrorCode, RemoveDevice, Route, devices_path,
};
use fongo_sync_protocol::{DeviceId, MemberCheck};
use fongo_sync_sqlite::Replica;
use sqlx::SqliteConnection;

use crate::credentials::Credentials;
use crate::error::Error;
use crate::losses;
use crate::rpc::{Body, Rpc, json};
use crate::standing::{Feature, Standing};
use crate::store::FileStore;
use crate::transport::{Method, Transport};

/// One device of the library as the server lists it.
///
/// The protocol carries no device names: an application that shows names keeps them in its own
/// synced data, keyed by [`DeviceInfo::id`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct DeviceInfo {
    pub id: DeviceId,
    /// Whether it is the device these credentials hold.
    pub this_device: bool,
    /// Removed from the library: the server refuses its requests, and the envelopes it sent
    /// before stay in the log.
    pub removed: bool,
    /// The start of the hour, in unix seconds, of its last request the server authenticated. A
    /// removed device's refused requests may still move it, so on a removed device it says the
    /// device is still trying, not that it is served.
    pub last_seen: Option<u64>,
    /// Its membership proof, checked with these credentials: [`Credentials::check_member`] on its
    /// record. A server that does not keep proofs lists every device [`MemberCheck::Absent`], so
    /// that alone is no reason to warn the user; but it is also what a key the server added
    /// itself looks like, so it never vouches for a device. [`MemberCheck::Invalid`] is a proof
    /// that does not check.
    pub member: MemberCheck,
}

/// A library's devices, as [`list_devices`] reads them.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct DeviceList {
    /// Every key the library lists but its recovery key, removed ones included, in the server's
    /// order, the order they were added.
    pub devices: Vec<DeviceInfo>,
    /// How many devices that are not removed the server allows a library, from its
    /// capabilities: [`crate::Standing::DeviceLimit`] refuses one more. `None` when the server
    /// does not say.
    pub max_devices: Option<u32>,
}

impl DeviceList {
    /// The devices that are not removed.
    pub fn live(&self) -> impl Iterator<Item = &DeviceInfo> {
        self.devices.iter().filter(|d| !d.removed)
    }
}

/// Reads the library's devices, signed by this device.
///
/// Fails with [`Error::NotListed`] when the list does not hold this device, not removed, and with
/// [`Error::MalformedResponse`] when it lacks the library's recovery key: neither can be true of a
/// server that keeps to the protocol and answers this device at all. Refused
/// [`crate::Standing::DeviceRemoved`] once this device was removed.
///
/// The call changes nothing on the server, so whether an [`Error::Transport`]
/// [`is_unsent`](crate::TransportError::is_unsent) matters to no caller: call again.
pub async fn list_devices<T: Transport>(
    transport: &T,
    credentials: &Credentials,
    now: impl Fn() -> u64 + Sync,
) -> Result<DeviceList, Error> {
    let rpc = Rpc {
        transport,
        now: &now,
    };
    let caps = rpc.capabilities().await?;
    let body = rpc
        .call(
            Method::Get,
            devices_path(credentials.library_id()),
            Body::Empty,
            Some(credentials.device()),
        )
        .await?;
    let devices: Devices = json(&body, "the device list is not the documented JSON")?;
    device_list(&devices, credentials, caps.max_devices)
}

/// The list a device shows of `devices`, which must hold this device, not removed, and the
/// library's recovery key.
pub(crate) fn device_list(
    devices: &Devices,
    credentials: &Credentials,
    max_devices: Option<u32>,
) -> Result<DeviceList, Error> {
    let me = credentials.device().verifying_key();
    let recovery = credentials.library().recovery_signing_key().verifying_key();
    let mine = || {
        devices
            .devices
            .iter()
            .filter(|d| d.public_key == me && !d.recovery)
    };
    if !mine().any(|d| !d.removed) {
        return Err(Error::NotListed {
            removed: mine().next().is_some(),
        });
    }
    if !devices
        .devices
        .iter()
        .any(|d| d.public_key == recovery && d.recovery)
    {
        return Err(Error::MalformedResponse(
            "the device list lacks the library's recovery key",
        ));
    }
    let devices = devices
        .devices
        .iter()
        .filter(|d| !d.recovery)
        .map(|d| DeviceInfo {
            id: DeviceId::of(&d.public_key),
            this_device: d.public_key == me,
            removed: d.removed,
            last_seen: d.last_seen,
            member: credentials.check_member(d),
        })
        .collect();
    Ok(DeviceList {
        devices,
        max_devices,
    })
}

/// What [`remove_device`] or [`remove_this_device`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Removal {
    /// The device named, another than this one, is removed; the list as the server answered it.
    Removed(DeviceList),
    /// The device named is not one the library lists, so nothing was removed; the list as the
    /// server answered it. A server keeps a removed device's record for good, so this is an id
    /// that was never a device of this library, as one taken from another library or mistyped:
    /// tell the user that no such device was found. If the id came from [`list_devices`] on this
    /// server, the server misbehaved: nothing was removed and that device may still have access,
    /// so treat it as an error, neither telling the user the device is gone nor forgetting its
    /// name.
    NotListed(DeviceList),
    /// This device removed itself: the server refuses every request it makes from now on with
    /// [`crate::Standing::DeviceRemoved`].
    ThisDevice,
}

/// Removes `device`, another than this one, from the library, signed by this device. Naming this
/// one fails with [`Error::ThisDevice`], having sent nothing: [`remove_this_device`] looks for what
/// that would lose.
///
/// From then on the server refuses every request the removed device makes, reads included, and
/// closes its notification channel ([`crate::ChannelClosed::DeviceRemoved`]); it no longer waits
/// for that device before deleting retired files. The removed device keeps its database, its
/// outbox and the envelope it was sending; what it had not sent reaches the others only if it
/// rejoins, which it can do with [`join_library_with`](crate::join_library_with) and its stored
/// credentials, keeping its key, or with the recovery code under a new key. Tell the user that
/// anything the removed device had not synced will not arrive, and that it can come back with
/// the recovery code. [`DeviceInfo::last_seen`] is the only hint of whether it had anything left
/// to send.
///
/// Removal is all the protection the protocol gives today, and it rests on the server: a removed
/// device still holds the library secret, so it can derive the recovery key and add itself back,
/// read anything sealed under the secret that it obtains, and sign envelopes the others still
/// apply wherever the server places them, as they apply every envelope the removed key appended
/// before. Removing a lost phone protects the library from someone who can neither use the
/// application on it nor extract its stored secrets, and from no one else. Where the secrets of a
/// lost or stolen device may have been extracted, move the other devices to a new library, which
/// has a new secret: in `fongo-sync-app`, a forced `Library::remake` on one and `Library::follow`
/// on the rest. `docs/security.md` in the repository gives the steps and what they do not undo.
///
/// A device that is lost and not removed never settles, and holds back the deletion of retired
/// files in the whole library for good: suggest removing it. Removing the last device that is
/// not removed is allowed; the library stays on the server, and only the recovery code adds a
/// device to it again: warn the user so.
///
/// Repeat the call after a lost response: removing a removed device changes nothing. Once this
/// device was removed the call fails with [`crate::Standing::DeviceRemoved`].
///
/// Fails with [`Error::NotOffered`]`(`[`Feature::DeviceRemoval`]`)`, having sent nothing but the
/// request for the server's capabilities, when the server does not offer removal: tell the user
/// that this server cannot remove devices. Naming the recovery key, which [`list_devices`] never
/// lists, is refused [`ErrorCode::Forbidden`]. An answer that lists `device` not removed or as
/// the recovery key, or that lacks the library's recovery key, is [`Error::MalformedResponse`];
/// one that does not list this device not removed is [`Error::NotListed`].
///
/// An [`Error::Transport`] that [`is_unsent`](crate::TransportError::is_unsent) means that the
/// request to remove the device never left this device, as the transport reports it: the call
/// reports it unsent only for that request, or a read before it, never once that request was sent.
pub async fn remove_device<T: Transport>(
    transport: &T,
    credentials: &Credentials,
    device: DeviceId,
    now: impl Fn() -> u64 + Sync,
) -> Result<Removal, Error> {
    if device == credentials.device_id() {
        return Err(Error::ThisDevice);
    }
    let rpc = Rpc {
        transport,
        now: &now,
    };
    let caps = removing(&rpc).await?;
    remove(&rpc, &caps, credentials, device).await
}

/// Removes this device from the library, as [`remove_device`] removes another: the server refuses
/// every request it makes from then on. Refuses with [`Error::WouldLose`], removing nothing, where
/// this device holds what it has not sent, or the server what this device has not, as
/// [`crate::check_leave`] counts it, and with that call's error where that cannot be told: once
/// removed, the device can neither send nor fetch. What is written here after that look, or while
/// the server is asked, stays in the database and is sent only if the device rejoins; it is found
/// by another [`crate::check_leave`] or [`Replica::pending_rows`] before the replica is uninstalled.
///
/// Repeat the call after a lost response: the removal, repeated, is refused
/// [`crate::Standing::DeviceRemoved`], which counts as [`Removal::ThisDevice`]. An answer that does
/// not list this device removed is [`Error::MalformedResponse`].
///
/// A file it uploaded
/// that nothing it sent names, such as one of a photo whose row was never synced, stays on the
/// server: this device remembers it in its own database and no other device knows of it, but it does
/// not retire it, since that record cannot rule out that the log of a server restored from a backup
/// comes to name the file. Such a file only takes room, until the server has a grace period after
/// which it deletes files no device ever claimed.
///
/// Call it with the database of `credentials`, while no sync or transfer of it runs.
pub async fn remove_this_device<T: Transport, S: FileStore>(
    conn: &mut SqliteConnection,
    replica: &Replica,
    transport: &T,
    credentials: &Credentials,
    store: &S,
    now: impl Fn() -> u64 + Sync,
) -> Result<Removal, Error> {
    let rpc = Rpc {
        transport,
        now: &now,
    };
    // The files only this device remembers stay on the server: retiring them on its record alone
    // could delete one that a restored log names.
    let caps = removing(&rpc).await?;
    let found = losses::survey(conn, replica, transport, credentials, store, &now, true).await?;
    // Removed already, as by an earlier call whose answer was lost.
    if matches!(&found.unread, Err(e) if e.standing() == Some(Standing::DeviceRemoved)) {
        return Ok(Removal::ThisDevice);
    }
    found.verdict()?;
    remove(&rpc, &caps, credentials, credentials.device_id()).await
}

/// [`remove_this_device`] without looking at what this device holds: what it has not sent reaches
/// the others only if it rejoins, and what it has not read or fetched, this device. Only for a user
/// who was told so and chose it.
pub async fn remove_this_device_and_discard<T: Transport>(
    transport: &T,
    credentials: &Credentials,
    now: impl Fn() -> u64 + Sync,
) -> Result<Removal, Error> {
    let rpc = Rpc {
        transport,
        now: &now,
    };
    let caps = removing(&rpc).await?;
    remove(&rpc, &caps, credentials, credentials.device_id()).await
}

/// The server's capabilities, where it removes devices.
async fn removing<T: Transport, N: Fn() -> u64 + Sync>(
    rpc: &Rpc<'_, T, N>,
) -> Result<Capabilities, Error> {
    let caps = rpc.capabilities().await?;
    if !caps.device_removal {
        return Err(Error::NotOffered(Feature::DeviceRemoval));
    }
    Ok(caps)
}

async fn remove<T: Transport, N: Fn() -> u64 + Sync>(
    rpc: &Rpc<'_, T, N>,
    caps: &Capabilities,
    credentials: &Credentials,
    device: DeviceId,
) -> Result<Removal, Error> {
    let this = device == credentials.device_id();
    let body = serde_json::to_vec(&RemoveDevice { device }).expect("protocol messages serialise");
    let answer = rpc
        .call(
            Method::Post,
            Route::RemoveDevice(credentials.library_id()).path(),
            Body::Json(body),
            Some(credentials.device()),
        )
        .await;
    let body = match answer {
        Ok(body) => body,
        Err(Error::Server {
            code: ErrorCode::DeviceRemoved,
            ..
        }) if this => return Ok(Removal::ThisDevice),
        Err(error) => return Err(error),
    };
    let devices: Devices = json(&body, "the device list is not the documented JSON")?;
    let named: Vec<_> = devices
        .devices
        .iter()
        .filter(|d| DeviceId::of(&d.public_key) == device)
        .collect();
    if named.iter().any(|d| d.recovery || !d.removed) {
        return Err(Error::MalformedResponse(
            "the device list still lists the removed device",
        ));
    }
    if this {
        if named.is_empty() {
            return Err(Error::MalformedResponse(
                "the device list lacks this device, which removed itself",
            ));
        }
        if !lists_recovery(&devices, credentials) {
            return Err(Error::MalformedResponse(
                "the device list lacks the library's recovery key",
            ));
        }
        return Ok(Removal::ThisDevice);
    }
    let list = device_list(&devices, credentials, caps.max_devices)?;
    Ok(if named.is_empty() {
        Removal::NotListed(list)
    } else {
        Removal::Removed(list)
    })
}

/// Whether `devices` lists the recovery key of these credentials' library as its recovery key.
fn lists_recovery(devices: &Devices, credentials: &Credentials) -> bool {
    let recovery = credentials.library().recovery_signing_key().verifying_key();
    devices
        .devices
        .iter()
        .any(|d| d.public_key == recovery && d.recovery)
}
