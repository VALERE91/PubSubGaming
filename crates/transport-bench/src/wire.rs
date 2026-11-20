//! The benchmark's application messages, identical for every transport.
//!
//! `[channel: u8][sender: u32][seq: u64][sent_us: u64]` then zero padding up to the payload
//! size. `sent_us` is the sender's clock (microseconds since the client process started):
//! reflected messages give an RTT, fanned-out ones a one-way delay, since every client lives
//! in the same process.

use bytes::{Buf, BufMut, Bytes, BytesMut};

/// Header bytes; payloads are padded to at least this.
pub(crate) const HEADER: usize = 21;

/// Which traffic class a message belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Channel {
    /// High-rate disposable state (positions, inputs): datagrams, unreliable messages.
    Unreliable = 0,
    /// Ordered must-arrive events (inventory, kill feed): streams, reliable messages.
    Reliable = 1,
}

impl Channel {
    pub(crate) const ALL: [Self; 2] = [Self::Unreliable, Self::Reliable];

    pub(crate) fn index(self) -> usize {
        self as usize
    }
}

/// A decoded header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Header {
    pub(crate) channel: Channel,
    pub(crate) sender: u32,
    pub(crate) seq: u64,
    pub(crate) sent_us: u64,
}

/// Encodes a message of `size` bytes (at least [`HEADER`]).
pub(crate) fn encode(h: Header, size: usize) -> Bytes {
    let mut b = BytesMut::with_capacity(size.max(HEADER));
    b.put_u8(h.channel as u8);
    b.put_u32(h.sender);
    b.put_u64(h.seq);
    b.put_u64(h.sent_us);
    b.resize(size.max(HEADER), 0);
    b.freeze()
}

/// Decodes a header; `None` if the message is too short or the channel unknown.
pub(crate) fn decode(mut m: &[u8]) -> Option<Header> {
    if m.len() < HEADER {
        return None;
    }
    let channel = match m.get_u8() {
        0 => Channel::Unreliable,
        1 => Channel::Reliable,
        _ => return None,
    };
    Some(Header {
        channel,
        sender: m.get_u32(),
        seq: m.get_u64(),
        sent_us: m.get_u64(),
    })
}

/// Stream framing for TCP and QUIC streams: `[len: u32]` then the message.
pub(crate) fn frame(m: &Bytes) -> [Bytes; 2] {
    let len = u32::try_from(m.len()).unwrap_or(u32::MAX);
    [Bytes::copy_from_slice(&len.to_be_bytes()), m.clone()]
}

/// Splits complete frames off the front of `buf`.
pub(crate) fn next_frame(buf: &mut BytesMut) -> Option<Bytes> {
    if buf.len() < 4 {
        return None;
    }
    let len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    if buf.len() < 4 + len {
        return None;
    }
    buf.advance(4);
    Some(buf.split_to(len).freeze())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_round_trips_and_pads() {
        let h = Header {
            channel: Channel::Reliable,
            sender: 7,
            seq: 42,
            sent_us: 123_456,
        };
        let m = encode(h, 1000);
        assert_eq!(m.len(), 1000);
        assert_eq!(decode(&m), Some(h));
        assert_eq!(encode(h, 3).len(), HEADER);
        assert_eq!(decode(&m[..HEADER - 1]), None);
    }

    #[test]
    fn frames_split_across_reads() {
        let m = encode(
            Header {
                channel: Channel::Unreliable,
                sender: 1,
                seq: 2,
                sent_us: 3,
            },
            64,
        );
        let mut buf = BytesMut::new();
        for part in frame(&m) {
            buf.extend_from_slice(&part);
        }
        let tail = buf.split_off(10);
        assert_eq!(next_frame(&mut buf), None);
        buf.unsplit(tail);
        assert_eq!(next_frame(&mut buf), Some(m));
        assert!(buf.is_empty());
    }
}
