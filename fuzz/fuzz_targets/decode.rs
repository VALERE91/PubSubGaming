//! Feeds arbitrary bytes to every decoder. Decoders must return errors, never panic or hang.
#![no_main]

use bytes::Bytes;
use libfuzzer_sys::fuzz_target;
use pubsub_proto::{
    ClientMessage, FrameReader, Limits, ServerMessage, TopicStreamReader, read_datagram,
};

fuzz_target!(|data: &[u8]| {
    let limits = Limits::default();
    let bytes = Bytes::copy_from_slice(data);

    let _ = ClientMessage::decode(bytes.clone(), &limits);
    let _ = ServerMessage::decode(bytes.clone());
    for _ in read_datagram(bytes) {}

    // Stream readers, fed in chunks whose size comes from the first byte.
    let chunk = usize::from(data.first().copied().unwrap_or(1)).max(1);
    let mut control = FrameReader::new(limits.max_control_frame_len());
    let mut topic = TopicStreamReader::new(limits.max_payload_len);
    for c in data.chunks(chunk) {
        control.push(c);
        while let Ok(Some(body)) = control.next_frame() {
            let _ = ClientMessage::decode(body, &limits);
        }
        topic.push(c);
        while let Ok(Some(_)) = topic.next_message() {}
    }
});
