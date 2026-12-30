package station

import (
	"bytes"
	"fmt"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/settle"
)

// Sovereign is one station of a sovereign link (docs/protocol.md "Sovereign
// mode"): identical software on both ends, both directions metered by both
// parties, each station self-custodial. The station is the payer of one prepay
// half-channel (Pays: for the carriage it receives from the peer) and the
// payee of the other (Paid: the peer pays it), so both directions are
// metered by both parties and each station's own wallet funds its own
// deposits.
//
// Net settlement (docs/protocol.md "Net settlement (sovereign)"): each period
// both stations compute the protocol's SettlementSummary from the two
// half-channels' reconciled summaries (Net): amounts owed each way, the net
// payer and the net amount. Both stations hold identical reconciled summaries
// of both half-channels, so they reach identical values. Under a version 3
// contract (discipline prepay) the on-chain settlement stays on the two
// prepay half-channels, each settling its own leg. Under a version 4 contract
// with discipline net-settle the halves are not funded and the net payer pays
// the change in the net position every period in one net transaction from its
// own wallet (Step, net.go).
type Sovereign struct {
	Pays *Station // this station is the payer
	Paid *Station // this station is the payee
}

// Check verifies the two halves form one link: each is the other's mirror
// (payer and payee swapped), sovereign mode, and this station plays payer
// in Pays and payee in Paid.
func (sv Sovereign) Check() error {
	if sv.Pays == nil || sv.Paid == nil {
		return fmt.Errorf("%w: a sovereign station needs both halves", ErrConfig)
	}
	a, b := sv.Pays.Contract(), sv.Paid.Contract()
	if a.Arrangement.Mode != contract.ModeSovereign || b.Arrangement.Mode != contract.ModeSovereign {
		return fmt.Errorf("%w: both halves must be sovereign mode", ErrConfig)
	}
	if a.Parties.Payer.IdentityKey != b.Parties.Payee.IdentityKey || a.Parties.Payee.IdentityKey != b.Parties.Payer.IdentityKey {
		return fmt.Errorf("%w: the halves are not mirror images", ErrConfig)
	}
	if sv.Pays.role != contract.RolePayer || sv.Paid.role != contract.RolePayee {
		return fmt.Errorf("%w: roles", ErrConfig)
	}
	if why := periodTermsDiffer(a, b); why != "" {
		return fmt.Errorf("%w: the halves' period terms differ: %s", ErrConfig, why)
	}
	return nil
}

// periodTermsDiffer names the first period term two halves of one link do
// not share, or is "". Both stations number, close and net the periods of
// both halves together, so the halves must agree on the periods, the
// credit window, the stale hold, the confirmation depth, the settlement
// minimum and the discipline. Both halves carry the same contract version,
// and under version 5 the same party limits: one set of limits for the
// link.
func periodTermsDiffer(a, b *contract.Contract) string {
	la, _ := contract.PartyLimitsOf(a)
	lb, _ := contract.PartyLimitsOf(b)
	switch {
	case a.Version != b.Version:
		return "version"
	case la != lb:
		return "the party limits"
	case a.Arrangement.Discipline != b.Arrangement.Discipline:
		return "arrangement.discipline"
	case a.Settlement.IntervalSec != b.Settlement.IntervalSec:
		return "settlement.interval_sec"
	case a.EffectiveFrom != b.EffectiveFrom:
		return "effective_from"
	case a.ExpiresAt != b.ExpiresAt:
		return "expires_at"
	case a.Settlement.LookaheadPeriods != b.Settlement.LookaheadPeriods:
		return "settlement.lookahead_periods"
	case contract.StaleWindowsOf(a) != contract.StaleWindowsOf(b):
		return "enforcement.stale_windows"
	case contract.SettleBlocksOf(a) != contract.SettleBlocksOf(b):
		return "enforcement.settle_blocks"
	case a.Settlement.ConfirmationDepth != b.Settlement.ConfirmationDepth:
		return "settlement.confirmation_depth"
	case a.Pricing.MinimumSettlementSat != b.Pricing.MinimumSettlementSat:
		return "pricing.minimum_settlement_sat"
	}
	return ""
}

// FloorAt is rate(summary) of reconciled period n, if kept.
func (s *Station) FloorAt(n uint64) (uint64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	res := s.results[n]
	if res == nil {
		return 0, false
	}
	f, err := s.rateLocked(res.Summary)
	return f, err == nil
}

// Net is the protocol's SettlementSummary over periods 1..n: the reconciled
// cumulative owed each way, the net payer and the net amount. Side A is the
// station whose identity key sorts first (settle.Side).
func (sv Sovereign) Net(n uint64) (settle.NetSummary, error) {
	if err := sv.Check(); err != nil {
		return settle.NetSummary{}, err
	}
	out, ok1 := sv.Pays.FloorAt(n) // what this station owes the peer
	in, ok2 := sv.Paid.FloorAt(n)  // what the peer owes this station
	if !ok1 || !ok2 {
		return settle.NetSummary{}, fmt.Errorf("%w: period %d is not reconciled on both halves", ErrNotYet, n)
	}
	self, peer := sv.Pays.self.Compressed(), sv.Pays.peer.Compressed()
	if bytes.Compare(self, peer) < 0 {
		return settle.Net(out, in), nil // this station is A
	}
	return settle.Net(in, out), nil
}
