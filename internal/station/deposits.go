package station

import (
	"fmt"

	"github.com/lightwebinc/bflow/core/contract"
)

// DepositOut is a payer's leg whose deposit is neither settled nor back.
type DepositOut struct {
	Leg            uint32
	State          string
	DepositSat     uint64
	RefundLockTime uint32 // the refund can be mined from this height on
	RefundTxid     string // the refund sent, not at depth yet ("" for none)
}

// depositOut reports whether a payer's leg may still hold its deposit: it
// was, or may have been, funded, and neither a settlement nor this side's
// refund, mined to depth, has ended it. A leg settled with nothing on it
// (seq 0) is one: its deposit comes back by the refund alone. One whose
// deposit the chain shows spent by another transaction, to depth
// (RefundLost), is not: its refund can never be mined.
func (l *legInfo) depositOut() bool {
	if l.RefundLost != "" {
		return false
	}
	if l.RefundTxid != "" && (l.State == "refunded" || l.SettledSeq == 0) {
		return !l.RefundDeep
	}
	switch l.State {
	case "broadcast", "funded", "reanchored", "refund_failed":
		return true
	case "acked":
		return l.FundingTried && l.ReanchorOf == 0
	case "settled":
		return l.SettledSeq == 0 && l.SettleTxid == ""
	}
	return false
}

func depositsOut(sn *snapshot) (n int) {
	for _, l := range sn.Legs {
		if l.depositOut() {
			n++
		}
	}
	return n
}

// DepositsOut are the payer's legs that may still hold their deposit, in
// order. A payer's closed channel is not done while there is one: only a
// payer that steps sends the refund.
func (s *Station) DepositsOut() []DepositOut {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.role != contract.RolePayer {
		return nil
	}
	var out []DepositOut
	for _, l := range s.sortedLegs() {
		if l.depositOut() {
			out = append(out, DepositOut{Leg: l.Index, State: l.State, DepositSat: l.DepositSat, RefundLockTime: l.RefundLockTime, RefundTxid: l.RefundTxid})
		}
	}
	return out
}

// noVerdictLocked says, once a leg, that the chain has not answered yet to
// its funding or refund (what).
func (s *Station) noVerdictLocked(what string, leg uint32) {
	s.logOnceLocked(fmt.Sprintf("no verdict %s %d", what, leg), what+"_unanswered", "leg %d: no answer from the chain yet to its %s; it is asked again at every step", leg, what)
}
