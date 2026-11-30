use fongo_sync_protocol::api::{CLOSE_DEVICE_REMOVED, CLOSE_SUPERSEDED, Notification};

/// Whether a change notification says the log holds something past `cursor`, the position
/// [`crate::cursor`] reports. A notification is only a hint; syncing anyway is always safe.
///
/// While a sync reports [`crate::SyncReport::newer`], this build reads no further than that
/// envelope, so a notification past it says nothing this build can read: a sync is worth running
/// then only to send what this device writes.
pub fn worth_syncing(notification: &Notification, cursor: u64) -> bool {
    notification.seq > cursor
}

/// [`worth_syncing`] for a notification message as received. One that does not decode is a
/// reason to sync, as the protocol asks.
pub fn message_worth_syncing(message: &[u8], cursor: u64) -> bool {
    Notification::decode(message)
        .ok()
        .is_none_or(|n| worth_syncing(&n, cursor))
}

/// Why the server closed this device's notification channel, read from the WebSocket close code
/// by [`channel_closed`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ChannelClosed {
    /// [`CLOSE_SUPERSEDED`]: the same device opened newer channels, which carry the
    /// notifications. Do not reconnect this one.
    Superseded,
    /// [`CLOSE_DEVICE_REMOVED`]: this device was removed from the library, as
    /// [`crate::Standing::DeviceRemoved`] says on any other request. Do not reconnect, and stop
    /// syncing.
    DeviceRemoved,
    /// Any other close. The channel may be opened again, after a pause.
    Other,
}

impl ChannelClosed {
    /// Whether the channel may be opened again: only after a close that is neither
    /// [`ChannelClosed::Superseded`] nor [`ChannelClosed::DeviceRemoved`].
    pub fn reconnect(self) -> bool {
        self == ChannelClosed::Other
    }
}

/// What a WebSocket close `code` on the notification channel means.
pub fn channel_closed(code: u16) -> ChannelClosed {
    match code {
        CLOSE_SUPERSEDED => ChannelClosed::Superseded,
        CLOSE_DEVICE_REMOVED => ChannelClosed::DeviceRemoved,
        _ => ChannelClosed::Other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_close_for_no_stated_reason_is_reconnected() {
        let cases = [
            (4000, ChannelClosed::Superseded, false),
            (4001, ChannelClosed::DeviceRemoved, false),
            (1000, ChannelClosed::Other, true),
            (4002, ChannelClosed::Other, true),
        ];
        for (code, closed, reconnect) in cases {
            assert_eq!(channel_closed(code), closed, "{code}");
            assert_eq!(closed.reconnect(), reconnect, "{code}");
        }
    }

    #[test]
    fn only_a_later_head_or_an_unreadable_message_is_worth_a_sync() {
        let at = |seq| Notification { seq };
        assert!(worth_syncing(&at(5), 4));
        assert!(!worth_syncing(&at(4), 4));
        assert!(!worth_syncing(&at(3), 4));
        assert!(message_worth_syncing(&at(5).encode(), 4));
        assert!(!message_worth_syncing(&at(4).encode(), 4));
        assert!(message_worth_syncing(b"", 4));
        assert!(message_worth_syncing(&[2, 0, 0, 0, 0, 0, 0, 0, 1], 4));
    }
}
