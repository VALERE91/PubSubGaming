//! Control messages, carried on the per-connection bidirectional stream.
//!
//! Frame layout: `[body len: varint][type: varint][fields...]`. Messages are split by direction
//! ([`ClientMessage`] goes to the broker, [`ServerMessage`] comes from it), so a peer can never
//! decode a message it is not supposed to receive.

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::types::{get_str, get_u8, put_str};
use crate::{
    ClientId, DecodeError, Limits, Position, Reliability, Role, TopicAlias, TopicFilter, TopicName,
    WorldPlacement, varint,
};

/// Broker error code. The code table is defined with the session state machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ErrorCode(pub u32);

/// Messages a client (player or dedicated server) sends to the broker.
#[derive(Debug, Clone, PartialEq)]
pub enum ClientMessage {
    /// First message on a connection.
    Hello {
        /// Must equal [`crate::PROTOCOL_VERSION`].
        version: u16,
        /// Claimed role, checked against `token`.
        role: Role,
        /// Credential. At most [`Limits::max_token_len`] bytes.
        token: Bytes,
    },
    /// Create a topic (dedicated servers only). Answered by [`ServerMessage::TopicCreated`].
    CreateTopic {
        /// Topic name.
        name: TopicName,
        /// Immutable delivery mode.
        reliability: Reliability,
        /// `Some` for world-based topics.
        world: Option<WorldPlacement>,
    },
    /// Delete a topic (dedicated servers only).
    DeleteTopic {
        /// Topic to delete.
        topic: TopicAlias,
    },
    /// Move a world-based topic or change its radius (dedicated servers only).
    MoveTopic {
        /// Topic to move.
        topic: TopicAlias,
        /// New placement.
        placement: WorldPlacement,
    },
    /// Set a player's position, used by relevancy (dedicated servers only).
    SetClientPosition {
        /// Player to move.
        client: ClientId,
        /// New position.
        position: Position,
    },
    /// Subscribe a player to a topic (dedicated servers only).
    SubscribeClient {
        /// Player to subscribe.
        client: ClientId,
        /// Topic.
        topic: TopicAlias,
    },
    /// Unsubscribe a player from a topic (dedicated servers only).
    UnsubscribeClient {
        /// Player to unsubscribe.
        client: ClientId,
        /// Topic.
        topic: TopicAlias,
    },
    /// Subscribe the sender to every current and future topic matching `filter`
    /// (dedicated servers only).
    Subscribe {
        /// Topic filter, may contain wildcards.
        filter: TopicFilter,
    },
    /// Remove a subscription previously made with the same `filter`.
    Unsubscribe {
        /// The exact filter used to subscribe.
        filter: TopicFilter,
    },
}

/// Messages the broker sends to a client.
#[derive(Debug, Clone, PartialEq)]
pub enum ServerMessage {
    /// Handshake accepted.
    Welcome {
        /// Identifier assigned to this connection.
        client: ClientId,
    },
    /// A topic was created by this client.
    TopicCreated {
        /// Name from the request, to correlate.
        name: TopicName,
        /// Assigned alias.
        topic: TopicAlias,
    },
    /// The client is now subscribed to a topic (by relevancy, a dedicated server or a filter).
    TopicDiscovered {
        /// Alias used on datagrams and streams.
        topic: TopicAlias,
        /// Topic name.
        name: TopicName,
        /// Delivery mode.
        reliability: Reliability,
    },
    /// The client is no longer subscribed to a topic, or the topic was deleted.
    TopicLost {
        /// Topic alias.
        topic: TopicAlias,
    },
    /// A request failed, or the connection is about to be closed.
    Error {
        /// Error code.
        code: ErrorCode,
        /// Human-readable detail, for logs.
        reason: String,
    },
}

// Type ids. Each direction has its own number space.
mod id {
    pub(super) const HELLO: u64 = 0;
    pub(super) const CREATE_TOPIC: u64 = 1;
    pub(super) const DELETE_TOPIC: u64 = 2;
    pub(super) const MOVE_TOPIC: u64 = 3;
    pub(super) const SET_CLIENT_POSITION: u64 = 4;
    pub(super) const SUBSCRIBE_CLIENT: u64 = 5;
    pub(super) const UNSUBSCRIBE_CLIENT: u64 = 6;
    pub(super) const SUBSCRIBE: u64 = 7;
    pub(super) const UNSUBSCRIBE: u64 = 8;

    pub(super) const WELCOME: u64 = 0;
    pub(super) const TOPIC_CREATED: u64 = 1;
    pub(super) const TOPIC_DISCOVERED: u64 = 2;
    pub(super) const TOPIC_LOST: u64 = 3;
    pub(super) const ERROR: u64 = 4;
}

/// Max length of [`ServerMessage::Error`] reasons. Longer reasons are truncated on encode.
pub const MAX_REASON_LEN: usize = 255;

/// Writes one frame: reserves a 4-byte length, lets `body` write, then back-patches the length.
fn frame(buf: &mut BytesMut, ty: u64, body: impl FnOnce(&mut BytesMut)) {
    let start = buf.len();
    buf.put_u32(0);
    varint::put(buf, ty);
    body(buf);
    let len = buf.len() - start - 4;
    varint::put_4(&mut buf[start..start + 4], len);
}

fn put_alias(buf: &mut BytesMut, a: TopicAlias) {
    varint::put(buf, a.0.into());
}

fn put_client(buf: &mut BytesMut, c: ClientId) {
    varint::put(buf, c.0.into());
}

fn finish<T>(body: &Bytes, msg: T) -> Result<T, DecodeError> {
    match body.remaining() {
        0 => Ok(msg),
        n => Err(DecodeError::TrailingBytes(n)),
    }
}

impl ClientMessage {
    /// Appends this message as a complete frame.
    pub fn encode(&self, buf: &mut BytesMut) {
        match self {
            Self::Hello {
                version,
                role,
                token,
            } => frame(buf, id::HELLO, |b| {
                varint::put(b, (*version).into());
                role.encode(b);
                varint::put(b, token.len() as u64);
                b.put_slice(token);
            }),
            Self::CreateTopic {
                name,
                reliability,
                world,
            } => frame(buf, id::CREATE_TOPIC, |b| {
                put_str(b, name.as_str());
                reliability.encode(b);
                match world {
                    None => b.put_u8(0),
                    Some(w) => {
                        b.put_u8(1);
                        w.encode(b);
                    }
                }
            }),
            Self::DeleteTopic { topic } => frame(buf, id::DELETE_TOPIC, |b| put_alias(b, *topic)),
            Self::MoveTopic { topic, placement } => frame(buf, id::MOVE_TOPIC, |b| {
                put_alias(b, *topic);
                placement.encode(b);
            }),
            Self::SetClientPosition { client, position } => {
                frame(buf, id::SET_CLIENT_POSITION, |b| {
                    put_client(b, *client);
                    position.encode(b);
                });
            }
            Self::SubscribeClient { client, topic } => frame(buf, id::SUBSCRIBE_CLIENT, |b| {
                put_client(b, *client);
                put_alias(b, *topic);
            }),
            Self::UnsubscribeClient { client, topic } => {
                frame(buf, id::UNSUBSCRIBE_CLIENT, |b| {
                    put_client(b, *client);
                    put_alias(b, *topic);
                });
            }
            Self::Subscribe { filter } => {
                frame(buf, id::SUBSCRIBE, |b| put_str(b, filter.as_str()));
            }
            Self::Unsubscribe { filter } => {
                frame(buf, id::UNSUBSCRIBE, |b| put_str(b, filter.as_str()));
            }
        }
    }

    /// Decodes a frame body (as returned by [`crate::FrameReader`]).
    ///
    /// # Errors
    /// If the body is malformed, exceeds `limits`, or has trailing bytes.
    pub fn decode(mut body: Bytes, limits: &Limits) -> Result<Self, DecodeError> {
        let b = &mut body;
        let msg = match varint::get(b)? {
            id::HELLO => {
                let version = varint::get(b)?;
                let version = u16::try_from(version).map_err(|_| DecodeError::InvalidValue {
                    what: "version",
                    value: version,
                })?;
                let role = Role::decode(b)?;
                let len = varint::get_len(b, limits.max_token_len)?;
                Self::Hello {
                    version,
                    role,
                    token: b.split_to(len),
                }
            }
            id::CREATE_TOPIC => Self::CreateTopic {
                name: TopicName::decode(b)?,
                reliability: Reliability::decode(b)?,
                world: match get_u8(b)? {
                    0 => None,
                    1 => Some(WorldPlacement::decode(b)?),
                    v => {
                        return Err(DecodeError::InvalidValue {
                            what: "world flag",
                            value: v.into(),
                        });
                    }
                },
            },
            id::DELETE_TOPIC => Self::DeleteTopic {
                topic: TopicAlias::decode(b)?,
            },
            id::MOVE_TOPIC => Self::MoveTopic {
                topic: TopicAlias::decode(b)?,
                placement: WorldPlacement::decode(b)?,
            },
            id::SET_CLIENT_POSITION => Self::SetClientPosition {
                client: ClientId::decode(b)?,
                position: Position::decode(b)?,
            },
            id::SUBSCRIBE_CLIENT => Self::SubscribeClient {
                client: ClientId::decode(b)?,
                topic: TopicAlias::decode(b)?,
            },
            id::UNSUBSCRIBE_CLIENT => Self::UnsubscribeClient {
                client: ClientId::decode(b)?,
                topic: TopicAlias::decode(b)?,
            },
            id::SUBSCRIBE => Self::Subscribe {
                filter: TopicFilter::decode(b)?,
            },
            id::UNSUBSCRIBE => Self::Unsubscribe {
                filter: TopicFilter::decode(b)?,
            },
            ty => return Err(DecodeError::UnknownMessageType(ty)),
        };
        finish(&body, msg)
    }
}

impl ServerMessage {
    /// Appends this message as a complete frame.
    pub fn encode(&self, buf: &mut BytesMut) {
        match self {
            Self::Welcome { client } => frame(buf, id::WELCOME, |b| put_client(b, *client)),
            Self::TopicCreated { name, topic } => frame(buf, id::TOPIC_CREATED, |b| {
                put_str(b, name.as_str());
                put_alias(b, *topic);
            }),
            Self::TopicDiscovered {
                topic,
                name,
                reliability,
            } => frame(buf, id::TOPIC_DISCOVERED, |b| {
                put_alias(b, *topic);
                put_str(b, name.as_str());
                reliability.encode(b);
            }),
            Self::TopicLost { topic } => frame(buf, id::TOPIC_LOST, |b| put_alias(b, *topic)),
            Self::Error { code, reason } => frame(buf, id::ERROR, |b| {
                varint::put(b, code.0.into());
                put_str(b, truncate(reason, MAX_REASON_LEN));
            }),
        }
    }

    /// Decodes a frame body (as returned by [`crate::FrameReader`]).
    ///
    /// # Errors
    /// If the body is malformed or has trailing bytes.
    pub fn decode(mut body: Bytes) -> Result<Self, DecodeError> {
        let b = &mut body;
        let msg = match varint::get(b)? {
            id::WELCOME => Self::Welcome {
                client: ClientId::decode(b)?,
            },
            id::TOPIC_CREATED => Self::TopicCreated {
                name: TopicName::decode(b)?,
                topic: TopicAlias::decode(b)?,
            },
            id::TOPIC_DISCOVERED => Self::TopicDiscovered {
                topic: TopicAlias::decode(b)?,
                name: TopicName::decode(b)?,
                reliability: Reliability::decode(b)?,
            },
            id::TOPIC_LOST => Self::TopicLost {
                topic: TopicAlias::decode(b)?,
            },
            id::ERROR => Self::Error {
                code: ErrorCode(varint::get_u32(b, "error code")?),
                reason: get_str(b, MAX_REASON_LEN)?,
            },
            ty => return Err(DecodeError::UnknownMessageType(ty)),
        };
        finish(&body, msg)
    }
}

/// Truncates to at most `max` bytes on a char boundary.
fn truncate(s: &str, max: usize) -> &str {
    if s.len() <= max {
        return s;
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FrameReader;

    fn body(buf: &BytesMut, limits: &Limits) -> Bytes {
        let mut r = FrameReader::new(limits.max_control_frame_len());
        r.push(buf);
        let frame = r.next_frame().unwrap().unwrap();
        assert!(r.next_frame().unwrap().is_none(), "exactly one frame");
        frame
    }

    #[test]
    fn rejects_unknown_type_and_trailing_bytes() {
        let l = Limits::default();
        assert_eq!(
            ClientMessage::decode(Bytes::from_static(&[42]), &l),
            Err(DecodeError::UnknownMessageType(42))
        );
        // DeleteTopic(5) followed by a stray byte.
        assert_eq!(
            ClientMessage::decode(Bytes::from_static(&[2, 5, 0]), &l),
            Err(DecodeError::TrailingBytes(1))
        );
    }

    #[test]
    fn token_over_limit_is_rejected() {
        let l = Limits {
            max_token_len: 4,
            ..Limits::default()
        };
        let mut buf = BytesMut::new();
        ClientMessage::Hello {
            version: 1,
            role: Role::Player,
            token: Bytes::from_static(b"12345"),
        }
        .encode(&mut buf);
        assert!(matches!(
            ClientMessage::decode(body(&buf, &Limits::default()), &l),
            Err(DecodeError::TooLarge { len: 5, max: 4 })
        ));
    }

    #[test]
    fn error_reason_truncated_on_char_boundary() {
        let mut buf = BytesMut::new();
        ServerMessage::Error {
            code: ErrorCode(7),
            reason: "é".repeat(200),
        }
        .encode(&mut buf);
        let ServerMessage::Error { reason, .. } =
            ServerMessage::decode(body(&buf, &Limits::default())).unwrap()
        else {
            panic!("wrong message");
        };
        assert_eq!(reason.len(), 254);
    }

    pub(crate) mod strategies {
        use super::*;
        use proptest::prelude::*;

        fn name() -> impl Strategy<Value = TopicName> {
            "[a-z0-9_]{1,8}(/[a-z0-9_]{1,8}){0,4}".prop_map(|s| TopicName::new(s).unwrap())
        }

        fn filter() -> impl Strategy<Value = TopicFilter> {
            ("([a-z]{1,4}|\\+)(/([a-z]{1,4}|\\+)){0,3}", any::<bool>()).prop_map(|(s, hash)| {
                TopicFilter::new(if hash { format!("{s}/#") } else { s }).unwrap()
            })
        }

        fn alias() -> impl Strategy<Value = TopicAlias> {
            any::<u32>().prop_map(TopicAlias)
        }

        fn client() -> impl Strategy<Value = ClientId> {
            any::<u32>().prop_map(ClientId)
        }

        fn coord() -> impl Strategy<Value = f32> {
            -1.0e6f32..1.0e6
        }

        fn position() -> impl Strategy<Value = Position> {
            (any::<u32>(), coord(), coord(), coord()).prop_map(|(world, x, y, z)| Position {
                world,
                x,
                y,
                z,
            })
        }

        fn placement() -> impl Strategy<Value = WorldPlacement> {
            (position(), 0.001f32..1.0e5)
                .prop_map(|(position, radius)| WorldPlacement { position, radius })
        }

        fn reliability() -> impl Strategy<Value = Reliability> {
            prop_oneof![Just(Reliability::Unreliable), Just(Reliability::Reliable)]
        }

        pub(crate) fn client_message() -> impl Strategy<Value = ClientMessage> {
            prop_oneof![
                (
                    any::<u16>(),
                    prop_oneof![Just(Role::Player), Just(Role::DedicatedServer)],
                    proptest::collection::vec(any::<u8>(), 0..64),
                )
                    .prop_map(|(version, role, token)| ClientMessage::Hello {
                        version,
                        role,
                        token: token.into()
                    }),
                (name(), reliability(), proptest::option::of(placement())).prop_map(
                    |(name, reliability, world)| ClientMessage::CreateTopic {
                        name,
                        reliability,
                        world
                    }
                ),
                alias().prop_map(|topic| ClientMessage::DeleteTopic { topic }),
                (alias(), placement())
                    .prop_map(|(topic, placement)| ClientMessage::MoveTopic { topic, placement }),
                (client(), position()).prop_map(|(client, position)| {
                    ClientMessage::SetClientPosition { client, position }
                }),
                (client(), alias())
                    .prop_map(|(client, topic)| ClientMessage::SubscribeClient { client, topic }),
                (client(), alias())
                    .prop_map(|(client, topic)| ClientMessage::UnsubscribeClient { client, topic }),
                filter().prop_map(|filter| ClientMessage::Subscribe { filter }),
                filter().prop_map(|filter| ClientMessage::Unsubscribe { filter }),
            ]
        }

        pub(crate) fn server_message() -> impl Strategy<Value = ServerMessage> {
            prop_oneof![
                client().prop_map(|client| ServerMessage::Welcome { client }),
                (name(), alias())
                    .prop_map(|(name, topic)| ServerMessage::TopicCreated { name, topic }),
                (alias(), name(), reliability()).prop_map(|(topic, name, reliability)| {
                    ServerMessage::TopicDiscovered {
                        topic,
                        name,
                        reliability,
                    }
                }),
                alias().prop_map(|topic| ServerMessage::TopicLost { topic }),
                (any::<u32>(), "[ -~]{0,64}").prop_map(|(code, reason)| ServerMessage::Error {
                    code: ErrorCode(code),
                    reason
                }),
            ]
        }
    }

    mod props {
        use super::strategies::{client_message, server_message};
        use super::*;
        use proptest::prelude::*;

        proptest! {
            #[test]
            fn client_roundtrip(msg in client_message()) {
                let l = Limits::default();
                let mut buf = BytesMut::new();
                msg.encode(&mut buf);
                prop_assert_eq!(ClientMessage::decode(body(&buf, &l), &l)?, msg);
            }

            #[test]
            fn server_roundtrip(msg in server_message()) {
                let mut buf = BytesMut::new();
                msg.encode(&mut buf);
                prop_assert_eq!(ServerMessage::decode(body(&buf, &Limits::default()))?, msg);
            }

            #[test]
            fn truncated_body_never_panics(msg in client_message(), cut in 0usize..64) {
                let l = Limits::default();
                let mut buf = BytesMut::new();
                msg.encode(&mut buf);
                let full = body(&buf, &l);
                let cut = cut.min(full.len().saturating_sub(1));
                prop_assert!(ClientMessage::decode(full.slice(..cut), &l).is_err());
            }
        }
    }
}
