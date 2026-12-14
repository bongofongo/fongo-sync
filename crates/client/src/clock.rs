//! How far this device's clock is from the server's, and from the clocks of the changes it
//! receives.

use fongo_sync_protocol::DeviceId;

use crate::error::Error;
use crate::rpc::Rpc;
use crate::transport::Transport;

/// This device's clock less the server's, in seconds: positive where this device's clock is
/// ahead. Read from the `Date` header of the server's answer to a request for its capabilities,
/// which needs no signature, so it works where every signed request fails with
/// [`Error::ClockSkew`]; the application can then tell the user by how much the clock is off.
/// `None` where the answer has no `Date` header in the form servers send, as when the transport
/// does not pass the header on.
///
/// The header counts whole seconds, and the answer takes time to arrive, so the offset is right
/// to within a second or two plus the time the request was in flight. A device whose clock is
/// ahead stamps its edits ahead too, and they win over later edits made elsewhere until real time
/// catches up; past the server's allowed skew every signed request is refused.
/// [`SyncReport::clock_offset`](crate::SyncReport::clock_offset) gives the same reading from each
/// sync's first request.
///
/// The call changes nothing on the server, so whether an [`Error::Transport`]
/// [`is_unsent`](crate::TransportError::is_unsent) matters to no caller: call again.
pub async fn clock_offset<T: Transport>(
    transport: &T,
    now: impl Fn() -> u64 + Sync,
) -> Result<Option<i64>, Error> {
    let rpc = Rpc {
        transport,
        now: &now,
    };
    Ok(rpc.capabilities_and_offset().await?.1)
}

/// A change a sync received stamped later than this device's clock read as the sync opened its
/// envelope: see [`SyncReport::ahead`](crate::SyncReport::ahead).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Ahead {
    /// The device whose envelope held the change. A device that merged a change from a clock
    /// ahead stamps its own later edits as far ahead until real time catches up, so this may be a
    /// device that passed the clock on rather than the one whose clock is wrong.
    pub device: DeviceId,
    /// How far the change's clock was ahead of this device's, in milliseconds, to within a
    /// second.
    pub by_ms: u64,
}

impl Ahead {
    /// The change of `changes`, sent by `device`, that is furthest ahead of `now` (unix seconds)
    /// by more than the second `now` leaves open.
    pub(crate) fn of(
        device: DeviceId,
        changes: &[fongo_sync_sqlite::core::Change],
        now: u64,
    ) -> Option<Ahead> {
        let now_ms = now.saturating_mul(1000);
        changes
            .iter()
            .map(|c| c.clock.wall_ms)
            .max()
            .filter(|&wall| wall > now_ms.saturating_add(1000))
            .map(|wall| Ahead {
                device,
                by_ms: wall - now_ms,
            })
    }

    /// The further ahead of `self` and `other`, `self` on a tie.
    pub(crate) fn furthest(self, other: Ahead) -> Ahead {
        if other.by_ms > self.by_ms {
            other
        } else {
            self
        }
    }
}
