//! Unreliable topic messages packed into QUIC datagrams:
//! `([topic alias: varint][len: varint][payload])*` until the end of the datagram.

use bytes::{BufMut, Bytes, BytesMut};

use crate::{DecodeError, EncodeError, TopicAlias, varint};

/// Packs as many messages as fit into one datagram.
#[derive(Debug)]
pub struct DatagramWriter {
    buf: BytesMut,
    max: usize,
}

impl DatagramWriter {
    /// Creates a writer for datagrams of at most `max` bytes (quinn's `max_datagram_size`).
    #[must_use]
    pub fn new(max: usize) -> Self {
        Self {
            buf: BytesMut::with_capacity(max),
            max,
        }
    }

    /// Appends one message.
    ///
    /// Returns `Ok(false)` if it does not fit in what is left of the current datagram: send
    /// [`take`](Self::take) and push again.
    ///
    /// # Errors
    /// [`EncodeError::PayloadTooLarge`] if the message would not fit even in an empty datagram.
    pub fn push(&mut self, topic: TopicAlias, payload: &[u8]) -> Result<bool, EncodeError> {
        let overhead = varint::len(topic.0.into()) + varint::len(payload.len() as u64);
        let entry = overhead + payload.len();
        if entry > self.max {
            return Err(EncodeError::PayloadTooLarge {
                len: payload.len(),
                max: self.max.saturating_sub(overhead),
            });
        }
        if self.buf.len() + entry > self.max {
            return Ok(false);
        }
        varint::put(&mut self.buf, topic.0.into());
        varint::put(&mut self.buf, payload.len() as u64);
        self.buf.put_slice(payload);
        Ok(true)
    }

    /// Takes the packed datagram, or `None` if nothing was pushed since the last take.
    pub fn take(&mut self) -> Option<Bytes> {
        if self.buf.is_empty() {
            return None;
        }
        let out = self.buf.split().freeze();
        self.buf.reserve(self.max);
        Some(out)
    }

    /// True if no message is pending.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }
}

/// Iterates over the messages of a received datagram. Payloads are zero-copy slices of it.
/// After the first error, the iterator ends.
pub fn read_datagram(datagram: Bytes) -> DatagramReader {
    DatagramReader { buf: datagram }
}

/// Iterator returned by [`read_datagram`].
#[derive(Debug)]
pub struct DatagramReader {
    buf: Bytes,
}

impl DatagramReader {
    fn next_entry(&mut self) -> Result<(TopicAlias, Bytes), DecodeError> {
        let topic = TopicAlias::decode(&mut self.buf)?;
        // No cap needed: a datagram is bounded by the QUIC max size, and get_len checks availability.
        let len = varint::get_len(&mut self.buf, usize::MAX)?;
        Ok((topic, self.buf.split_to(len)))
    }
}

impl Iterator for DatagramReader {
    type Item = Result<(TopicAlias, Bytes), DecodeError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.buf.is_empty() {
            return None;
        }
        let item = self.next_entry();
        if item.is_err() {
            self.buf.clear();
        }
        Some(item)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn packs_until_full_then_asks_for_flush() {
        let mut w = DatagramWriter::new(10);
        assert_eq!(w.push(TopicAlias(1), &[0; 4]), Ok(true)); // 6 bytes
        assert_eq!(w.push(TopicAlias(2), &[0; 4]), Ok(false)); // would be 12
        let d = w.take().unwrap();
        assert_eq!(d.len(), 6);
        assert!(w.take().is_none());
        assert_eq!(w.push(TopicAlias(2), &[0; 4]), Ok(true));
    }

    #[test]
    fn rejects_payload_that_never_fits() {
        let mut w = DatagramWriter::new(10);
        assert_eq!(
            w.push(TopicAlias(1), &[0; 9]),
            Err(EncodeError::PayloadTooLarge { len: 9, max: 8 })
        );
        assert!(w.is_empty());
    }

    #[test]
    fn truncated_datagram_yields_one_error_then_ends() {
        // topic 1, len 5, only 2 bytes of payload
        let mut it = read_datagram(Bytes::from_static(&[1, 5, 0, 0]));
        assert_eq!(it.next(), Some(Err(DecodeError::UnexpectedEnd)));
        assert_eq!(it.next(), None);
    }

    proptest! {
        #[test]
        fn roundtrip_across_datagrams(
            msgs in proptest::collection::vec(
                (any::<u32>(), proptest::collection::vec(any::<u8>(), 0..400)), 0..40),
        ) {
            let mut w = DatagramWriter::new(1200);
            let mut datagrams = Vec::new();
            for (t, p) in &msgs {
                if !w.push(TopicAlias(*t), p)? {
                    datagrams.push(w.take().unwrap());
                    prop_assert!(w.push(TopicAlias(*t), p)?);
                }
            }
            datagrams.extend(w.take());
            let mut got = Vec::new();
            for d in datagrams {
                prop_assert!(d.len() <= 1200);
                for m in read_datagram(d) {
                    let (t, p) = m?;
                    got.push((t.0, p.to_vec()));
                }
            }
            prop_assert_eq!(got, msgs);
        }
    }
}
