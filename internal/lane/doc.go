// Package lane is bflow's payment lane (pay-per-flow DESIGN "Identity &
// session", bflow design 3.15): the transport every pay-per-flow message
// rides between a payer and a payee.
//
//   - Framing: a 4-byte big-endian length, then that many bytes. The length is
//     checked against the frame bound (default 1 MiB) before anything is
//     allocated (ReadFrame).
//   - Envelope: canonical JSON {body, channel_id, lane_seq, nonce, sender,
//     sig, ts, type, v}. Every message is signed by the sender's identity key
//     over SHA-256("bflow-lane-v1" || canonical envelope without sig), key id
//     "<channel_id> lane", counterparty anyone (core/keys, frozen triple), so
//     a verify-only edge agent, a claim service and a third-party auditor can
//     all check it from the sender's identity key alone. Signed summaries and
//     contract signatures outlive the session as dispute evidence.
//   - Replay protection: lane_seq strictly increasing per (channel, sender),
//     advanced only by a message whose signature verified (Replay.Commit);
//     a 16-byte random nonce remembered in a bounded per-(channel, sender)
//     window; and a freshness window on ts.
//   - Connections: loopback only (Listen and Dial refuse anything else), with
//     per-connection limits: the frame bound, an idle deadline, a bounded
//     outbox, and a bad-message budget after which the connection is closed.
//   - Descriptors: the signed LegDescriptor and KeyWindow documents a key
//     holder pushes to a verify-only agent (design 3.8), domain
//     "bflow-desc-v1", with a monotonic push counter per channel.
//
// # The BRC-103/104 seam
//
// DESIGN adopts BRC-103/104 mutual authentication for sovereign sessions.
// This PoC lane does not use it at the wire (design 3.15): bound mode needs
// no handshake (the consumer's tunnel is the session and every message is
// signed regardless), and go-sdk's auth message parses identity keys
// without the strict gate (through v1.7.6 its parser accepted non-canonical
// keys), so a BRC-103 wire needs a transport that gates the raw key through
// keys.ParsePubKey first. Session is
// the seam: a BRC-103 transport implements it, the envelope body becomes the
// general-message payload, lane_seq stays inside it, and BRC-103's nonces
// replace the lane nonce window. The framing, the ts member and the message
// names are PoC choices and are not frozen; the signature triple is.
//
// PoC additions to design 3.15, each named in docs/protocol.md: the ts member
// and its freshness window (the task asks for replay protection by seq, nonce
// and freshness), and the METER_SUMMARY and descriptor document types defined
// here.
package lane
