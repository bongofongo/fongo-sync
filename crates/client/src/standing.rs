//! What a server's refusal says about this device's place in the library.

use fongo_sync_protocol::api::ErrorCode;

use crate::error::Error;

/// What a refusal says about this device's place in the library, read from
/// [`Error::standing`]. Each lasts until something outside the refused call changes it, so an
/// application acts on it rather than retrying at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Standing {
    /// [`ErrorCode::DeviceRemoved`]: a device of the library removed this one. Tell the user that
    /// this device was removed from the library; stop syncing and close its notification
    /// channel. Never retry by itself: offer to rejoin with
    /// [`join_library_with`](crate::join_library_with) and the stored credentials, which restores
    /// the device with its unsent changes, behind the recovery code or the operating system's own
    /// lock rather than a single tap, and offer to forget the library on this device.
    DeviceRemoved,
    /// [`ErrorCode::UnknownDevice`]: the server does not list this device's key. For a device
    /// made with [`Credentials::for_new_device`](crate::Credentials::for_new_device) whose offer
    /// another device has not added yet, wait until it has. Otherwise the server lost the record,
    /// or the library under this id is not the one these credentials were made for: tell the user
    /// that this device is not part of the library on this server. The stored credentials can add
    /// the key again with [`join_library_with`](crate::join_library_with), behind the recovery
    /// code as for any rejoin; new credentials are not needed. Where the library under this id is
    /// another one, that is refused too.
    NotAMember,
    /// [`ErrorCode::LibraryNotFound`]: the server holds no such library. The address is wrong, a
    /// create never took effect, or the server deleted its copy and does not say so with
    /// [`ErrorCode::LibraryDeleted`]. Stop syncing and tell the user so.
    NoSuchLibrary,
    /// [`ErrorCode::LibraryLapsed`]: the library's subscription lapsed past the read-only stage of
    /// [`Standing::NotEntitled`], and the server serves nothing of the library until it is
    /// renewed; it keeps its copy meanwhile. Tell the user that the library is unavailable on this
    /// server until the subscription is renewed. Keep everything on this device, and sync on a
    /// slow timer: once the subscription is renewed the library is served as before. A create
    /// refused so keeps its credentials pending and is called again after the renewal: the
    /// library may be the one it made.
    LibraryLapsed,
    /// [`ErrorCode::LibraryDeleted`]: the server deleted its copy of the library, as a hosted
    /// service may after a subscription lapses, and never creates its id again, so a create with
    /// its credentials gets this too. What this device holds stays. Stop syncing and
    /// tell the user that the server no longer holds the library. To carry on in a new library
    /// with what the devices hold, each moves there with
    /// [`move_to_library`](crate::move_to_library).
    LibraryDeleted,
    /// [`ErrorCode::NotEntitled`]: the server wants a valid entitlement for this request. It
    /// comes in three situations:
    /// - On a sync, or another write to a library that exists: the library's entitlement lapsed,
    ///   and the server takes nothing new while it still serves what it holds. Tell the user that
    ///   the library is read-only on this server until the subscription is renewed. Keep syncing
    ///   on a slow timer: a sync still receives what others sent, and this device's edits wait in
    ///   its outbox until the library is entitled again.
    /// - On a create: the token was missing, expired, for another library or not one the server
    ///   can verify; see [`create_library_with_entitlement`](crate::create_library_with_entitlement).
    /// - On presenting an entitlement for a library that exists: the server could not verify the
    ///   token, whether or not the library is entitled now. Tell the user that the purchase could
    ///   not be confirmed, and read the library's status to know whether it is still entitled.
    NotEntitled,
    /// [`ErrorCode::LibraryFull`]: the library has reached the server's storage limit. Nothing is
    /// lost; back off and tell the user.
    LibraryFull,
    /// [`ErrorCode::QuotaExceeded`]: the library's file storage is over its allowance. Nothing is
    /// lost; back off and tell the user.
    OverAllowance,
    /// [`ErrorCode::DeviceLimit`]: the server will not list another device in this library. Where
    /// the limit is on devices that are not removed,
    /// [`Capabilities::max_devices`](fongo_sync_protocol::api::Capabilities::max_devices),
    /// removing one frees a slot. A server may also bound the records a library keeps, removed
    /// devices included, a bound no capability states; there removing a device does not help, a
    /// removed device rejoining with its stored credentials takes no new record while a new key
    /// does, and nothing frees a record. Tell the user that the library has as many devices as
    /// this server allows, and that a removed device can come back with its stored credentials
    /// rather than as a new one.
    DeviceLimit,
}

/// A server feature a call needs and the server's capabilities say it does not offer, carried by
/// [`Error::NotOffered`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Feature {
    /// Removing a device: [`crate::remove_device`].
    DeviceRemoval,
    /// The library's status and presenting an entitlement: [`crate::library_status`] and
    /// [`crate::present_entitlement`]. A server offers them together with files.
    LibraryStatus,
}

impl Error {
    /// What this error says about the device's place in the library, when the server refused a
    /// request for one of the reasons [`Standing`] lists, or answered with a device list that
    /// lacks this device ([`Error::NotListed`]); `None` for every other error. The error itself is
    /// unchanged: it is still [`Error::Server`] with the code the server sent.
    pub fn standing(&self) -> Option<Standing> {
        let code = match self {
            Error::Server { code, .. } => code,
            Error::NotListed { removed: true } => return Some(Standing::DeviceRemoved),
            Error::NotListed { removed: false } => return Some(Standing::NotAMember),
            _ => return None,
        };
        Some(match code {
            ErrorCode::DeviceRemoved => Standing::DeviceRemoved,
            ErrorCode::UnknownDevice => Standing::NotAMember,
            ErrorCode::LibraryNotFound => Standing::NoSuchLibrary,
            ErrorCode::LibraryLapsed => Standing::LibraryLapsed,
            ErrorCode::LibraryDeleted => Standing::LibraryDeleted,
            ErrorCode::NotEntitled => Standing::NotEntitled,
            ErrorCode::LibraryFull => Standing::LibraryFull,
            ErrorCode::QuotaExceeded => Standing::OverAllowance,
            ErrorCode::DeviceLimit => Standing::DeviceLimit,
            _ => return None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refused(code: ErrorCode) -> Error {
        Error::Server {
            status: code.status(),
            code,
        }
    }

    #[test]
    fn each_refusal_of_standing_is_read_and_nothing_else_is() {
        let cases = [
            (ErrorCode::DeviceRemoved, Standing::DeviceRemoved),
            (ErrorCode::UnknownDevice, Standing::NotAMember),
            (ErrorCode::LibraryNotFound, Standing::NoSuchLibrary),
            (ErrorCode::LibraryLapsed, Standing::LibraryLapsed),
            (ErrorCode::LibraryDeleted, Standing::LibraryDeleted),
            (ErrorCode::NotEntitled, Standing::NotEntitled),
            (ErrorCode::LibraryFull, Standing::LibraryFull),
            (ErrorCode::QuotaExceeded, Standing::OverAllowance),
            (ErrorCode::DeviceLimit, Standing::DeviceLimit),
        ];
        assert!(!refused(ErrorCode::QuotaExceeded).is_temporary());
        let listed = |removed| Error::NotListed { removed }.standing();
        assert_eq!(listed(true), Some(Standing::DeviceRemoved));
        assert_eq!(listed(false), Some(Standing::NotAMember));
        for (code, standing) in cases {
            assert_eq!(refused(code).standing(), Some(standing), "{code:?}");
        }
        for code in [
            ErrorCode::Forbidden,
            ErrorCode::NotFound,
            ErrorCode::LibraryExists,
            ErrorCode::Unknown,
            ErrorCode::Unauthenticated,
            ErrorCode::RateLimited,
        ] {
            assert_eq!(refused(code).standing(), None, "{code:?}");
        }
        assert!(refused(ErrorCode::RateLimited).is_temporary());
        assert_eq!(Error::ClockSkew.standing(), None);
        assert_eq!(Error::MalformedResponse("x").standing(), None);
    }
}
