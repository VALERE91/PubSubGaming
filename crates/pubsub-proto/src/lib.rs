//! Sans-IO wire protocol for the gaming PubSub: framing, codec and session state machines.
//!
//! This crate performs no I/O and depends on no async runtime. It turns bytes into events and
//! events into bytes; transports (quinn) live in `pubsub-server` and `pubsub-client`.

/// Protocol version carried in the handshake. Peers with a different version are rejected.
pub const PROTOCOL_VERSION: u16 = 1;

#[cfg(test)]
mod tests {
    #[test]
    fn protocol_version_is_set() {
        assert_eq!(super::PROTOCOL_VERSION, 1);
    }
}
