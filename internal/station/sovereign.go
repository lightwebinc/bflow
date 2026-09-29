package station

import (
	"bytes"
	"fmt"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/settle"
)

// Sovereign is one station of a sovereign link (DESIGN "Sovereign mode"):
// identical software on both ends, both directions metered by both parties,
// each station self-custodial. The station is the payer of one prepay
// half-channel (Pays: for the carriage it receives from the peer) and the
// payee of the other (Paid: the peer pays it), so both directions are
// metered by both parties and each station's own wallet funds its own
// deposits.
//
// Net settlement (DESIGN "Net settlement (sovereign)"): each period both
// stations compute DESIGN's SettlementSummary from the two half-channels'
// reconciled summaries (Net): amounts owed each way, the net payer and the
// net amount. Both stations hold identical reconciled summaries of both
// half-channels, so they reach identical values, which the simulation
// checks. PoC reading: the on-chain settlement stays on the two prepay
// half-channels (each settles its own leg on its own triggers); replacing
// them with one net transaction per period from the net payer's UTXOs
// (settle.BuildNetTx, CheckNetTx) is the net-settle discipline, DESIGN phase 6
// and bflow design lever 8.2, which the contract (discipline "prepay" only)
// does not yet express. The net amount is the input that discipline needs.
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
	return nil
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

// Net is DESIGN's SettlementSummary over periods 1..n: the reconciled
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
