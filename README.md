# pubsub

A PubSub broker for games, built on QUIC ([quinn](https://github.com/quinn-rs/quinn)).

- Each topic is either reliable (QUIC uni stream) or unreliable (QUIC datagram).
- Clients register as **players** or **dedicated servers**.
- A built-in relevancy service subscribes players to world-based topics by squared distance.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT), at your option.
