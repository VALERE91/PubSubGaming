# Vendored dependencies

## game-networking-sockets-sys 0.3.0 (GameNetworkingSockets 1.6.0)

Copied from crates.io, with one fix in
`thirdparty/GameNetworkingSockets/src/steamnetworkingsockets/clientlib/steamnetworkingsockets_snp.cpp`
(search for "PubSubTest patch").

**Bug.** For lane numbers >= 8 the sender encodes the lane-select frame as `0x8f` followed by
the lane number as a varint, but computes the header length from `m_hdr[1]` instead of
`m_hdr[0]`. The serializer therefore copies only the `0x8f` byte and drops the lane number;
the receiver reads the first byte of the next frame as the lane, loses frame alignment and
closes the connection, typically with `SNP decode unreliable msgnum underflow`. Lanes 1-7 use a
one-byte header and are unaffected, which is why connections with up to 8 lanes work.

**Fix.** `m_cbHdr = p - &m_hdr[0]` (the header is the `0x8f` byte plus the varint). This also
corrects the space accounting (`m_cbRemainingForSegments`), which subtracts `m_cbHdr`.

Present in upstream `master` as of 2026-11-22 (the vendored file is identical to it apart from
the copyright header). To be reported upstream.

Licenses: the crate is MIT / Apache-2.0; GameNetworkingSockets is BSD-3-Clause (its LICENSE
file is kept in `thirdparty/GameNetworkingSockets/`).

Second, cosmetic change: `src/lib.rs` allows `unpredictable_function_pointer_comparisons`
(bindgen output); Cargo reports warnings for path dependencies, not for registry crates.
