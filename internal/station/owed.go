package station

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/settle"
)

// Owed credit (R308: no credit is ever kept for good). A settlement that
// could not return all its credit (a token unreadable at the last block, a
// refund the chain refused until the rebuilds ran out, a close that could
// wait no longer) records the rest as owed (CreditRec.OwedSat). A later leg
// that carries it as its base returns it with its own settlement or the
// close (addCreditLocked). Otherwise, closed channel included, the payee
// returns it on its own once the tokens holding it can be read: one
// transaction per leg, from settlement tokens only, to the payer's
// "<channel_id> credit-owed <leg>" key, the leg's net moved down by it
// (Rebase, journaled) before it is built, then CREDIT_RETURNED, sent again
// on every new connection. The payer verifies it on chain like a credit
// refund, bounded by the shortfall it recorded, and moves its net down too.

// stepOwedLocked is the payee's owed-credit work, every step.
func (s *Station) stepOwedLocked(ctx context.Context) {
	if s.role != contract.RolePayee || !s.onFileLocked() {
		return
	}
	for i := range s.snap.Owed {
		if !s.snap.Owed[i].Sent {
			s.sendOwedLocked(ctx, i)
		}
	}
	for i := range s.snap.Credits {
		r := &s.snap.Credits[i]
		if r.OwedSat == 0 || s.snap.Legs[r.Leg+1] != nil || s.owedOfLegLocked(r.Leg) {
			continue // nothing owed, carried by a later leg, or on its way
		}
		s.returnOwedLocked(ctx, i)
	}
}

// owedOfLegLocked reports whether leg has an owed return on file.
func (s *Station) owedOfLegLocked(leg uint32) bool {
	for _, o := range s.snap.Owed {
		if o.Leg == leg {
			return true
		}
	}
	return false
}

// returnOwedLocked builds the owed return of Credits[i] and sends it.
func (s *Station) returnOwedLocked(ctx context.Context, i int) {
	r := &s.snap.Credits[i]
	skip := map[string]bool{}
	for _, id := range r.OwedTried {
		skip[id] = true
	}
	c := s.creditFromLocked(ctx, s.settledFloorLocked(), r.OwedSat, 0, 0, skip)
	site := fmt.Sprintf("owed %d", r.Leg)
	if c.wait {
		s.logOnceLocked(site, "credit", "leg %d: %d sat of credit owed back waits for a token holding it to be read", r.Leg, r.OwedSat)
		return
	}
	s.forgetLocked(site)
	if c.inputs == 0 || !c.ok {
		why := fmt.Sprintf("below %d sat after the fee", channel.DustSat)
		if c.inputs == 0 {
			why = "no settlement token on file holds it"
			r.UnreturnedSat += r.OwedSat
		}
		r.Why = joinWhy(r.Why, fmt.Sprintf("%d sat owed not returned: %s", r.OwedSat, why))
		s.logLocked("credit_unsent", "leg %d: %d sat of credit owed back is not returned (%s)", r.Leg, r.OwedSat, why)
		r.OwedSat = 0
		return
	}
	tx, err := s.buildReturnLocked(r.Leg, true, c, c.extra)
	if err != nil {
		s.logOnceLocked(site, "error", "leg %d: owed credit return not built: %v", r.Leg, err)
		return
	}
	if !s.moveNetLocked(r, -int64(c.refund)) {
		return
	}
	o := OwedReturn{
		Leg: r.Leg, RefundSat: c.refund, ChangeSat: c.change, Txid: tx.TxID().String(), Raw: hex.EncodeToString(tx.Bytes()),
		At: fmtTime(s.now()), Rec: i, Short: r.OwedSat - min(r.OwedSat, c.in),
	}
	for _, t := range c.extra {
		o.Inputs = append(o.Inputs, t.Tx.TxID().String())
	}
	r.UnreturnedSat += o.Short
	r.OwedSat = 0
	s.snap.Owed = append(s.snap.Owed, o)
	s.logLocked("credit", "leg %d: %d sat of credit owed back is returned to the payer's %q key, txid %s", o.Leg, o.RefundSat, keys.CreditOwedKeyID(s.ch, o.Leg), o.Txid)
	if err := s.durableLocked(); err != nil {
		return // sent by the next step once on file
	}
	s.sendOwedLocked(ctx, len(s.snap.Owed)-1)
}

// moveNetLocked moves the net of r's leg (what the payee kept, the base a
// later leg would start from) by delta, in the core (journaled) and the
// state file. The close's leg moves in the state file only.
func (s *Station) moveNetLocked(r *CreditRec, delta int64) bool {
	li := s.snap.Legs[r.Leg]
	if li == nil {
		return false
	}
	net := li.BaseAfter
	if delta < 0 {
		net -= min(uint64(-delta), net)
	} else {
		net += uint64(delta)
	}
	if r.Seq != settle.SeqClose {
		if err := s.payee.Rebase(r.Leg, net); err != nil {
			s.logOnceLocked(fmt.Sprintf("owed %d", r.Leg), "error", "leg %d: owed credit return: the net not moved to %d: %v", r.Leg, net, err)
			return false
		}
		s.journal(op{K: opRebase, Leg: r.Leg, Cum: net})
	}
	li.BaseAfter = net
	return true
}

// sendOwedLocked broadcasts the owed return Owed[i] and, once the chain has
// it, announces it (CREDIT_RETURNED).
func (s *Station) sendOwedLocked(ctx context.Context, i int) {
	o := &s.snap.Owed[i]
	raw, err := hex.DecodeString(o.Raw)
	if err != nil {
		return
	}
	tx, err := transaction.NewTransactionFromBytes(raw)
	if err != nil {
		return
	}
	site := fmt.Sprintf("owed send %d", o.Leg)
	if err := s.broadcastLocked(ctx, tx); err != nil && !chainHolds(err) && !strings.Contains(err.Error(), labchain.ErrKnown.Error()) {
		if chainRefuses(err) {
			s.owedRefusedLocked(ctx, i, tx, err)
			return
		}
		s.logOnceLocked(site, "error", "owed credit return of leg %d (%d sat) failed, kept for retry: %v", o.Leg, o.RefundSat, err)
		return
	}
	s.forgetLocked(site)
	o.Sent, o.Raw = true, ""
	s.logLocked("credit_returned", "leg %d: %d sat of credit owed back returned to the payer's %q key, txid %s", o.Leg, o.RefundSat, keys.CreditOwedKeyID(s.ch, o.Leg), o.Txid)
	s.announceOwedLocked(*o)
}

// owedRefusedLocked answers the chain's definite refusal of Owed[i]: it is
// dropped, the net moved back, its earlier tokens left out of the next try
// (at most maxCreditRebuilds); past that the credit is recorded as not
// returned.
func (s *Station) owedRefusedLocked(ctx context.Context, i int, refused *transaction.Transaction, why error) {
	o := s.snap.Owed[i]
	s.snap.Owed = append(s.snap.Owed[:i:i], s.snap.Owed[i+1:]...)
	if o.Rec < 0 || o.Rec >= len(s.snap.Credits) {
		return
	}
	r := &s.snap.Credits[o.Rec]
	s.moveNetLocked(r, int64(o.RefundSat))
	r.UnreturnedSat -= min(o.Short, r.UnreturnedSat)
	r.OwedSat = o.RefundSat + o.Short
	skip := map[string]bool{}
	for _, id := range r.OwedTried {
		skip[id] = true
	}
	for id := range s.refusedTokensLocked(ctx, refused, nil) {
		skip[id] = true
	}
	r.OwedTried = r.OwedTried[:0]
	for id := range skip {
		r.OwedTried = append(r.OwedTried, id)
	}
	sort.Strings(r.OwedTried)
	r.OwedRebuilds++
	s.logLocked("credit", "leg %d: the owed credit return %s was refused (%v)", o.Leg, o.Txid, why)
	if r.OwedRebuilds >= maxCreditRebuilds {
		r.UnreturnedSat += r.OwedSat
		r.Why = joinWhy(r.Why, fmt.Sprintf("%d sat owed not returned: refused by the chain %d times", r.OwedSat, r.OwedRebuilds))
		r.OwedSat = 0
	}
}

// announceOwedLocked sends CREDIT_RETURNED for o.
func (s *Station) announceOwedLocked(o OwedReturn) {
	id, err := chainhash.NewHashFromHex(o.Txid)
	if err != nil {
		return
	}
	if b, err := (&channel.CreditReturned{Leg: o.Leg, RefundTxid: *id, RefundSat: o.RefundSat}).Encode(); err == nil {
		_ = s.sendLocked(channel.TypeCreditReturned, b)
	}
}

func joinWhy(a, b string) string {
	if a == "" {
		return b
	}
	return a + "; " + b
}

// --- payer ---

// onCreditReturnedLocked takes CREDIT_RETURNED: once its transaction is on
// chain to depth it is verified (channel.Payer.CreditReturned) and the leg
// ends that much lower; until then it waits (PendingReturned), and no
// commitment is signed meanwhile (the next leg's base may move).
func (s *Station) onCreditReturnedLocked(ctx context.Context, body []byte) {
	m, err := channel.DecodeCreditReturned(body)
	if err != nil {
		return
	}
	for _, cr := range s.snap.Credits {
		if cr.Txid == m.RefundTxid.String() {
			s.unpendReturnedLocked(body)
			return // a resend
		}
	}
	li := s.snap.Legs[m.Leg]
	if li == nil || li.State != "settled" {
		// Its LEG_SETTLED is not verified yet: this waits with it while
		// one waits for depth; with none, it is not taken.
		if li != nil && s.settledPendingLocked(m.Leg) {
			s.pendReturnedLocked(body)
			return
		}
		s.unpendReturnedLocked(body)
		s.logOnceLocked("credit returned "+m.RefundTxid.String(), "credit_return_refused", "leg %d: CREDIT_RETURNED %s names a leg not settled", m.Leg, m.RefundTxid)
		return
	}
	beef, err := s.cfg.Chain.AtomicBEEF(ctx, m.RefundTxid)
	if err != nil {
		s.pendReturnedLocked(body)
		return
	}
	rt := s.recTrackerLocked()
	if err := s.payer.CreditReturned(ctx, m, beef, rt, li.ShortSat); err != nil {
		if settle.Retryable(err) {
			s.pendReturnedLocked(body)
			return
		}
		s.unpendReturnedLocked(body)
		s.snap.Results["credit_return_refused"]++
		s.logOnceLocked("credit returned "+m.RefundTxid.String(), "credit_return_refused", "leg %d: CREDIT_RETURNED %s refused: %v", m.Leg, m.RefundTxid, err)
		return
	}
	s.journal(op{K: opCreditReturned, A: append(json.RawMessage(nil), body...), Y: hex.EncodeToString(beef), N: li.ShortSat, P: rt.proof()})
	s.unpendReturnedLocked(body)
	s.creditReturnedLocked(m)
}

// creditReturnedLocked records a verified CREDIT_RETURNED in the payer's
// state: the leg's net and the next leg's base lower, the shortfall less.
func (s *Station) creditReturnedLocked(m *channel.CreditReturned) {
	li := s.snap.Legs[m.Leg]
	old := li.BaseAfter
	li.BaseAfter -= min(m.RefundSat, li.BaseAfter)
	li.ShortSat -= min(m.RefundSat, li.ShortSat)
	if next := s.snap.Legs[m.Leg+1]; next != nil && next.Base == old {
		next.Base = li.BaseAfter
	}
	for i := range s.snap.Credits {
		if e := &s.snap.Credits[i]; e.Leg == m.Leg && e.OwedSat > 0 {
			e.OwedSat -= min(m.RefundSat, e.OwedSat)
			if e.OwedSat <= channel.DustSat+channel.CreditFee(1, 2, channel.MaxCreditFeePerKB) {
				e.OwedSat = 0 // what is left is the refund's fee and dust
			}
			if e.OwedSat == 0 && s.snap.Results["credit_short"] > 0 {
				s.snap.Results["credit_short"]--
			}
		}
	}
	s.snap.Credits = append(s.snap.Credits, CreditRec{
		Leg: m.Leg, RefundSat: m.RefundSat, Txid: m.RefundTxid.String(), Sent: true, Why: "owed credit returned", At: fmtTime(s.now()),
	})
	s.logLocked("credit_returned", "leg %d: the payee returned %d sat of credit it owed, txid %s, to the payer's %q key: SPV verified to depth %d", m.Leg, m.RefundSat, m.RefundTxid, keys.CreditOwedKeyID(s.ch, m.Leg), s.c.Settlement.ConfirmationDepth)
}

// settledPendingLocked reports whether a LEG_SETTLED of leg waits for depth.
func (s *Station) settledPendingLocked(leg uint32) bool {
	list := append([]json.RawMessage{s.snap.PendingSettled, s.snap.PendingSettledNext}, s.snap.PendingSettledLater...)
	for _, b := range list {
		if m, err := channel.DecodeLegSettled(b); len(b) > 0 && err == nil && m.Leg == leg {
			return true
		}
	}
	return false
}

func (s *Station) pendReturnedLocked(body []byte) {
	for _, b := range s.snap.PendingReturned {
		if string(b) == string(body) {
			return
		}
	}
	s.snap.PendingReturned = append(s.snap.PendingReturned, append(json.RawMessage(nil), body...))
}

func (s *Station) unpendReturnedLocked(body []byte) {
	kept := s.snap.PendingReturned[:0]
	for _, b := range s.snap.PendingReturned {
		if string(b) != string(body) {
			kept = append(kept, b)
		}
	}
	s.snap.PendingReturned = kept
}

// stepReturnedLocked retries the CREDIT_RETURNED that wait for the chain.
func (s *Station) stepReturnedLocked(ctx context.Context) {
	for _, b := range append([]json.RawMessage(nil), s.snap.PendingReturned...) {
		s.onCreditReturnedLocked(ctx, b)
	}
}
