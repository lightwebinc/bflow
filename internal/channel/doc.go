// Package channel is bflow's half-channel (docs/protocol.md "Channels",
// "Commitments" and "Close"): channel id uniqueness per counterparty, the
// bare 2-of-2 funding output, the refund the payee counter-signs before the
// payer broadcasts, cumulative commitments (a settled floor plus bounded
// prepaid headroom) built identically on both sides, the payee's
// cheap-checks-first verification and ban budget, completion, rolling legs,
// close, and the refund path.
//
// Roles. Payer holds the payer's Deriver and signs funding, refunds and
// commitments. Payee verifies; with a signer it also counter-signs refunds
// and completes settlements (claim in bound mode, the station in sovereign
// mode), and without one it is verify-only (the bound-mode agent, which gets
// its legs and settlement keys from signed descriptors; those descriptors are
// internal/lane's and bflow-agent's business, InstallLeg and KeySource are the seam).
//
// Leg lifetime. A leg ends when the payee freezes it: Freeze with leg k+1
// funded, SettleLeg without one, or CompleteBest (broadcasting spends the
// funding output). After that its best is fixed and later commitments on it
// are refused leg_frozen; the successor starts from that best's cumulative
// on both sides. Accept also refuses a leg inside its refund window
// (PayeePolicy.SafetyBlocks, leg_refund_window), so nothing the payer can
// reclaim is counted as funding. A bare "nothing settled" (LEG_SETTLED seq
// 0) on a leg the payer signed on is taken provisionally and resolved by
// ResolveLeg against what actually spent the funding output (PoC reading;
// the payer's exposure meanwhile is Provisional's).
//
// Proof of concept. What this package does not decide, and where a
// commercial implementation adds value: deposit sizing and
// Benford value shaping (OpenParams takes the numbers), fee policy
// (settle_fee_sat and the refund fee are inputs), custody of the keys
// (keys.Deriver), persistence and replication of channel state (in memory
// here), and the return of prepaid headroom left at close.
package channel
