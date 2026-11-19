//! Incremental readers for length-prefixed frames on QUIC streams. Bytes arrive in arbitrary
//! chunks; these readers buffer them and hand out complete frames as zero-copy [`Bytes`].

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::{DecodeError, TopicAlias, varint};

/// Reads `[len: varint][len bytes]` frames from a byte stream.
#[derive(Debug)]
pub struct FrameReader {
    buf: BytesMut,
    max_len: usize,
}

/// Decodes a varint from the front of `buf` without consuming it.
/// `Ok(None)` means more bytes are needed. Returns `(value, encoded length)`.
fn peek_varint(buf: &[u8]) -> Option<(u64, usize)> {
    let n = 1usize << (buf.first()? >> 6);
    let mut b = buf.get(..n)?;
    // Cannot fail: `b` holds exactly the `n` bytes the prefix announced.
    varint::get(&mut b).ok().map(|v| (v, n))
}

impl FrameReader {
    /// Creates a reader that rejects frames longer than `max_len`.
    #[must_use]
    pub fn new(max_len: usize) -> Self {
        Self {
            buf: BytesMut::new(),
            max_len,
        }
    }

    /// Appends received bytes.
    pub fn push(&mut self, data: &[u8]) {
        self.buf.extend_from_slice(data);
    }

    /// Direct access to the receive buffer, so a transport can read into it without an extra
    /// copy (e.g. quinn's `RecvStream::read_buf`). Only append to it.
    pub fn buffer_mut(&mut self) -> &mut BytesMut {
        &mut self.buf
    }

    /// Returns the next complete frame body, or `Ok(None)` if more bytes are needed.
    ///
    /// # Errors
    /// [`DecodeError::TooLarge`] as soon as a length prefix exceeds the limit, without waiting
    /// for (or buffering) the body.
    pub fn next_frame(&mut self) -> Result<Option<Bytes>, DecodeError> {
        let Some((len, hdr)) = peek_varint(&self.buf) else {
            return Ok(None);
        };
        let len = usize::try_from(len)
            .ok()
            .filter(|&l| l <= self.max_len)
            .ok_or(DecodeError::TooLarge {
                len,
                max: self.max_len,
            })?;
        if self.buf.len() < hdr + len {
            self.buf.reserve(hdr + len - self.buf.len());
            return Ok(None);
        }
        self.buf.advance(hdr);
        Ok(Some(self.buf.split_to(len).freeze()))
    }

    /// Bytes buffered but not yet returned as a frame. Non-zero at end of stream means the
    /// peer closed mid-frame.
    #[must_use]
    pub fn buffered(&self) -> usize {
        self.buf.len()
    }
}

/// Reads a reliable topic stream: `[topic alias: varint]` then `[len: varint][payload]` frames.
#[derive(Debug)]
pub struct TopicStreamReader {
    frames: FrameReader,
    topic: Option<TopicAlias>,
}

impl TopicStreamReader {
    /// Creates a reader that rejects payloads longer than `max_payload_len`.
    #[must_use]
    pub fn new(max_payload_len: usize) -> Self {
        Self {
            frames: FrameReader::new(max_payload_len),
            topic: None,
        }
    }

    /// Appends received bytes.
    pub fn push(&mut self, data: &[u8]) {
        self.frames.push(data);
    }

    /// See [`FrameReader::buffer_mut`].
    pub fn buffer_mut(&mut self) -> &mut BytesMut {
        self.frames.buffer_mut()
    }

    /// The stream's topic, once its header has been read.
    #[must_use]
    pub fn topic(&self) -> Option<TopicAlias> {
        self.topic
    }

    /// Returns the next complete payload with its topic, or `Ok(None)` if more bytes are needed.
    ///
    /// # Errors
    /// If the header is not a valid alias or a payload exceeds the limit.
    pub fn next_message(&mut self) -> Result<Option<(TopicAlias, Bytes)>, DecodeError> {
        let topic = if let Some(t) = self.topic {
            t
        } else {
            let Some((v, n)) = peek_varint(&self.frames.buf) else {
                return Ok(None);
            };
            let t = TopicAlias(u32::try_from(v).map_err(|_| DecodeError::InvalidValue {
                what: "topic alias",
                value: v,
            })?);
            self.frames.buf.advance(n);
            *self.topic.insert(t)
        };
        Ok(self.frames.next_frame()?.map(|p| (topic, p)))
    }

    /// See [`FrameReader::buffered`].
    #[must_use]
    pub fn buffered(&self) -> usize {
        self.frames.buffered()
    }
}

/// Writes the header that opens a reliable topic stream.
pub fn put_stream_header(buf: &mut impl BufMut, topic: TopicAlias) {
    varint::put(buf, topic.0.into());
}

/// Writes the length prefix of one stream frame. Send it followed by the payload itself (e.g.
/// with quinn's `write_chunks`), so the payload is never copied.
pub fn put_frame_len(buf: &mut impl BufMut, len: usize) {
    varint::put(buf, len as u64);
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn stream_bytes(topic: u32, payloads: &[Vec<u8>]) -> Vec<u8> {
        let mut out = Vec::new();
        put_stream_header(&mut out, TopicAlias(topic));
        for p in payloads {
            put_frame_len(&mut out, p.len());
            out.extend_from_slice(p);
        }
        out
    }

    #[test]
    fn rejects_oversized_frame_before_body_arrives() {
        let mut r = FrameReader::new(10);
        let mut hdr = Vec::new();
        varint::put(&mut hdr, 1_000_000);
        r.push(&hdr);
        assert_eq!(
            r.next_frame(),
            Err(DecodeError::TooLarge {
                len: 1_000_000,
                max: 10
            })
        );
    }

    #[test]
    fn empty_frames_are_allowed() {
        let mut r = TopicStreamReader::new(10);
        r.push(&stream_bytes(3, &[vec![], vec![1]]));
        assert_eq!(r.next_message(), Ok(Some((TopicAlias(3), Bytes::new()))));
        assert_eq!(
            r.next_message(),
            Ok(Some((TopicAlias(3), Bytes::from_static(&[1]))))
        );
        assert_eq!(r.next_message(), Ok(None));
        assert_eq!(r.buffered(), 0);
    }

    proptest! {
        /// Any chunking of the stream yields the same messages.
        #[test]
        fn chunking_is_transparent(
            topic in any::<u32>(),
            payloads in proptest::collection::vec(proptest::collection::vec(any::<u8>(), 0..300), 0..20),
            chunk in 1usize..64,
        ) {
            let bytes = stream_bytes(topic, &payloads);
            let mut r = TopicStreamReader::new(300);
            let mut got = Vec::new();
            for c in bytes.chunks(chunk) {
                r.push(c);
                while let Some((t, p)) = r.next_message()? {
                    prop_assert_eq!(t, TopicAlias(topic));
                    got.push(p.to_vec());
                }
            }
            prop_assert_eq!(got, payloads);
            prop_assert_eq!(r.buffered(), 0);
        }
    }
}
