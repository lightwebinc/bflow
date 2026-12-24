// Package enforce turns channel state into service state (pay-per-flow
// docs/enforcement.md, bflow design 3.14): the funded predicate, the
// fast-path gate, the Escalator seam for the durable path, and the
// funded-state feed other projects consume.
//
// The predicate:
//
//	funded := best_commitment.cumulative_sat >= owed(delivered_cumulative) + lookahead_sat
//	lookahead_sat := lookahead_periods * expected_period_spend
//	expected_period_spend := max owed delta over the last 3 periods (PoC parameter)
//	credit_window := max(lookahead_periods, 1) * interval_sec
//
// owed is the payee's rating of its OWN meter, the period in progress
// included (the caller computes it with summary.RateUnits); settlement uses
// the reconciled lower value, and the commitment's prepaid headroom covers
// the difference (design 3.4, 3.12 R9).
//
// The gate, one per channel:
//
//	funded     --predicate fails--> lapsed      action = lapse_action (throttled or dropped)
//	lapsed     --a verified commitment makes the predicate true--> funded (at once)
//	lapsed     --lapse lasts max_unsettled_periods periods--> delinquent (the Escalator decides)
//	any        --close--> closed (dropped)
//
// The gate never escalates a throttle contract to a drop by itself (design
// 3.12 R12): that is the durable path's decision, taken by the Escalator from
// the contract's delinquency_action. The PoC Escalator writes an evidence
// record and maps "notify" to the lapse action and "suspend" and "close" to
// dropped; the broker's suspend primitive, the notifier and channel close
// are the commercial seam (design section 7).
//
// Fail functional (docs/enforcement.md): a silent meter means no new
// delivery, so owed freezes and nothing tightens. A stale control input (the
// source of the gate's commitment state, for a verify-only agent the payee
// key holder's feed) never changes the state by itself: the gate keeps the
// last known state for stale_windows credit windows (contract v4; one for
// v3), then throttles a funded subject,
// and never drops on an outage alone. A drop that the payer's own behavior
// caused before the outage is kept.
//
// The feed is served over loopback HTTP (GET /v1/funded, GET
// /v1/funded?payer=<key>, GET /v1/funded?subject=<id>) and written
// atomically to a file for consumers that poll a path. Its per-subject map
// uses the vocabulary of design 5.1, funded|throttled|dropped, and its
// "publishers" map is the bgateway router's input (R1.4).
package enforce
