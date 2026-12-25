// Package lane is bflow's payment lane (pay-per-flow DESIGN "Identity &
// session", bflow design 3.15): the transport every pay-per-flow message
// rides between a payer and a payee.
//
//   - Framing: a 4-byte big-endian length, then that many bytes. The length is
//     checked against the frame bound (default 1 MiB) before anything is
//     allocated (ReadFrame).
//   - Envelope: canonical JSON {body, channel_id, lane_seq, nonce, sender,
//     sig, ts, type, v}. Every message is signed by the sender's identity key
//     over SHA-256("channel-lane-v1" || canonical envelope without sig), key id
//     "<channel_id> lane", counterparty anyone (core/keys, frozen triple), so
//     a verify-only edge agent, a claim service and a third-party auditor can
//     all check it from the sender's identity key alone. Signed summaries and
//     contract signatures outlive the session as dispute evidence.
//   - Replay protection: lane_seq strictly increasing per (channel, sender),
//     advanced only by a message whose signature verified (Replay.Commit);
//     a freshness window on ts; and, on the plain lane, a 16-byte random
//     nonce remembered in a bounded per-(channel, sender) window. On a
//     BRC-103 session the session's message nonces replace that window
//     (ReplayConfig.SessionNonces).
//   - Sessions (CheckSession): SessionBRC103, the default between stations,
//     carries each envelope as the payload of a BRC-103 general message on a
//     mutually authenticated session (go-sdk's auth.Peer, auth.go); the
//     dialer names the peer key it accepts, every identity key passes the
//     strict gate before go-sdk parses it, a listener holds the dialer's
//     key as a claim until a general message verifies under it (PeerKey),
//     handshake frames are bound small, and an envelope whose sender is
//     not the session's peer is refused. SessionPlain is the bare lane.
//   - Connections: loopback only (Listen and Dial refuse anything else),
//     with per-connection limits: the frame bound, an idle deadline, a
//     bounded outbox, and a bad-message budget after which the connection
//     is closed.
//   - Descriptors: the signed LegDescriptor and KeyWindow documents a key
//     holder pushes to a verify-only agent (design 3.8), domain
//     "bflow-desc-v1", with a monotonic push counter per channel.
//
// # BRC-103
//
// DESIGN adopts BRC-103/104 mutual authentication for sovereign sessions.
// The envelopes stay signed on a session (non-repudiation must survive
// outside it): the session authenticates who is on the connection and
// stops a session message from being replayed; the envelope signature is
// the evidence. The frame is one BRC-103 AuthMessage in go-sdk's JSON form
// (the form its WebSocket transport sends), within a bound four times the
// envelope bound plus 4 KiB (go-sdk writes a payload as a JSON array of
// numbers). Certificates are carried, not required: a peer that asks gets
// Auth.Certificates, and what a peer presents is kept (PeerCertificates).
// The framing, the ts member and the message names are PoC choices and are
// not frozen; the signature triple is.
//
// PoC additions to design 3.15, each named in docs/protocol.md: the ts member
// and its freshness window (the task asks for replay protection by seq, nonce
// and freshness), and the METER_SUMMARY and descriptor document types defined
// here.
package lane
