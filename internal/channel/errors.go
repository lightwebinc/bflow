package channel

import (
	"errors"
)

// refusal is a commitment refusal with its reason code (the
// COMMITMENT_RESULT reason).
type refusal struct{ code string }

func (r *refusal) Error() string { return "channel: refused: " + r.code }

// Commitment refusals, in the order the payee checks them.
// Test with errors.Is; Reason gives the code.
var (
	ErrClosed       error = &refusal{"channel_closed"}
	ErrBanned       error = &refusal{"ban_budget_exhausted"}
	ErrUnknown      error = &refusal{"unknown_channel"}
	ErrLegInactive  error = &refusal{"leg_inactive"}
	ErrLegNotFunded error = &refusal{"leg_not_funded"}
	ErrLegFrozen    error = &refusal{"leg_frozen"}
	// ErrLegRefundWindow: the leg is inside its refund-safety window
	// (PayeePolicy.SafetyBlocks); the payer re-signs on its next leg.
	ErrLegRefundWindow error = &refusal{"leg_refund_window"}
	ErrSeq             error = &refusal{"seq_not_increasing"}
	ErrCumulative      error = &refusal{"cumulative_decreased"}
	ErrOut0            error = &refusal{"output0_not_positive"}
	ErrAboveDeposit    error = &refusal{"above_deposit"}
	ErrSigEncoding     error = &refusal{"sig_encoding"}
	ErrSummary         error = &refusal{"summary_mismatch"}
	ErrBelowFloor      error = &refusal{"below_floor"}
	// ErrCloseNotFinal: a close over a summary older than the payee's
	// latest reconciled one; the close pays the final settled floor, so the
	// payer closes again over the latest period. Not counted: the
	// two sides reconcile a period at slightly different moments.
	ErrCloseNotFinal error = &refusal{"close_not_final"}
	ErrAboveCap      error = &refusal{"above_prepay_cap"}
	ErrKeyUnknown    error = &refusal{"settlement_key_unavailable"}
	ErrSignature     error = &refusal{"bad_signature"}
)

// Reason returns a refusal's code, or "" when err is not a refusal.
func Reason(err error) string {
	var r *refusal
	if errors.As(err, &r) {
		return r.code
	}
	return ""
}

// countable reports whether a refusal counts towards the ban budget.
// leg_frozen is a race the payer cannot see coming,
// leg_refund_window depends on the payee's view of the tip,
// channel_closed and ban_budget_exhausted are states, and a missing
// settlement key is the payee's own condition.
func countable(err error) bool {
	switch {
	case errors.Is(err, ErrLegFrozen), errors.Is(err, ErrLegRefundWindow), errors.Is(err, ErrClosed), errors.Is(err, ErrBanned), errors.Is(err, ErrKeyUnknown), errors.Is(err, ErrCloseNotFinal):
		return false
	}
	return Reason(err) != ""
}

// Other errors, testable with errors.Is.
var (
	// ErrReused refuses a channel id already used with this counterparty.
	ErrReused = errors.New("channel: channel id already used with this counterparty")
	// ErrOpen refuses a CHANNEL_OPEN or a payer's open parameters.
	ErrOpen = errors.New("channel: invalid open")
	// ErrRefund refuses a refund transaction or a refund signature.
	ErrRefund = errors.New("channel: invalid refund")
	// ErrFunding refuses funding evidence.
	ErrFunding = errors.New("channel: invalid funding")
	// ErrState refuses a call the channel's state does not allow.
	ErrState = errors.New("channel: not allowed in this state")
	// ErrSettlement refuses a LEG_SETTLED the payer cannot verify.
	ErrSettlement = errors.New("channel: invalid settlement")
	// ErrReanchor refuses a re-anchor step: a proposal, a signature or a
	// completion that does not fit the settlement both sides rebuild.
	ErrReanchor = errors.New("channel: invalid re-anchor")
	// ErrReanchorAboveCap refuses a re-anchor that would carry more than
	// the contract's reanchor_cap_bp of the leg's deposit into the next leg
	// (REANCHOR_REFUSED, ReasonReanchorAboveCap).
	ErrReanchorAboveCap = errors.New("channel: re-anchor above the cap")
	// ErrWire refuses a malformed message body.
	ErrWire = errors.New("channel: invalid message body")
)
