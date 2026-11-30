//! Listing a library's devices.

use fongo_sync_protocol::api::{Devices, devices_path};
use fongo_sync_protocol::{DeviceId, MemberCheck};

use crate::credentials::Credentials;
use crate::error::Error;
use crate::rpc::{Body, Rpc, json};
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
/// Fails with [`Error::MalformedResponse`] when the list does not hold this device, not removed,
/// or the library's recovery key: neither can be true of a server that answers this device at
/// all. Refused [`crate::Standing::DeviceRemoved`] once this device was removed.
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
    if !devices
        .devices
        .iter()
        .any(|d| d.public_key == me && !d.recovery && !d.removed)
    {
        return Err(Error::MalformedResponse(
            "the device list lacks this device, or lists it removed",
        ));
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
