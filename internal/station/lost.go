package station

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/settle"
)

// A settlement that can never be mined. The payee was away while its leg's
// refund lock time passed, or the network dropped the settlement and mined
// the payer's refund instead: the refund has the leg's whole deposit, and
// the settlement paid nothing. Waiting for it would hold back every credit
// refund behind it, and with them the next leg and the close.
//
// It is given up only on proof: the chain shows the leg's funding output
// spent by the payer's refund (the one transaction the payee signed with the
// leg's refund lock time), SPV-verified to the contract's confirmation
// depth. No status, text or count of steps does, for the reason "One credit
// is paid once" (credit.go) gives. Where no proof can be had, the operator
// decides (WriteOffSettlement).
//
// What follows depends on whether the payer may already count on it:
//
//   - not announced, or no next leg agreed: the payer cannot have moved on,
//     so the leg ends with nothing settled (LEG_SETTLED seq 0). Its base is
//     the next leg's, and what the settlement would have paid is paid there;
//   - announced, with a next leg: commitments may be signed on the base it
//     made, so that base stands. The cumulative counts what was never paid
//     (Snap.LostSat), and the credit due back is that much less.

// stepLostLocked looks at every settlement not yet at depth whose leg's
// refund may have been mined.
func (s *Station) stepLostLocked(ctx context.Context) {
	if s.role != contract.RolePayee || !s.onFileLocked() {
		return
	}
	for _, p := range append([]pendingTx(nil), s.snap.Unbroadcast...) {
		if id, ok := p.txid(); ok {
			if by := s.refundTookLocked(ctx, p.Leg, id); by != "" {
				s.lostUnannouncedLocked(ctx, p, by)
			}
		}
	}
	for i := range s.snap.Settlements {
		if st := s.snap.Settlements[i]; st.open() {
			if by := s.refundTookLocked(ctx, st.Leg, st.Txid); by != "" {
				s.lostAnnouncedLocked(ctx, i, by)
			}
		}
	}
}

// txid is the settlement p carries.
func (q pendingTx) txid() (string, bool) {
	if q.Raw == "" {
		return "", false
	}
	tx, err := transaction.NewTransactionFromHex(q.Raw)
	if err != nil {
		return "", false
	}
	return tx.TxID().String(), true
}

// open reports whether st is neither at depth nor given up.
func (st Settlement) open() bool { return st.DepthAt == "" && !st.Verified && st.Lost == "" }

// lostTokenLocked reports whether txid is a settlement given up as lost.
func (s *Station) lostTokenLocked(txid string) bool {
	return slices.ContainsFunc(s.snap.Settlements, func(st Settlement) bool { return st.Lost != "" && st.Txid == txid })
}

// refundTookLocked is the payer's refund of leg when the chain proves it
// spent the leg's funding output, to depth, in place of the settlement
// txid; "" when it does not. A leg that a lost settlement's re-anchor made
// was never there: nothing on it is mined either.
func (s *Station) refundTookLocked(ctx context.Context, leg uint32, txid string) string {
	li := s.snap.Legs[leg]
	if li == nil {
		return ""
	}
	if li.ReanchorOf != 0 {
		for _, st := range s.snap.Settlements {
			if st.Lost != "" && st.Leg == li.ReanchorOf && st.Txid == li.FundingTxid {
				return st.Lost
			}
		}
	}
	sv, ok := s.cfg.Chain.(SpendView)
	if h, err := s.cfg.Chain.CurrentHeight(ctx); !ok || err != nil || h < li.RefundLockTime {
		return "" // the refund cannot be mined yet
	}
	id, err := chainhash.NewHashFromHex(li.FundingTxid)
	if err != nil {
		return ""
	}
	by, err := sv.SpentBy(ctx, transaction.Outpoint{Txid: *id, Index: li.FundingVout})
	if err != nil || by == nil || len(by.Inputs) != 1 {
		return ""
	}
	in := by.Inputs[0]
	got := by.TxID().String()
	if got == txid || in.SourceTXID == nil || *in.SourceTXID != *id || in.SourceTxOutIndex != li.FundingVout ||
		in.SequenceNumber != channel.RefundSequence || by.LockTime != li.RefundLockTime || !s.atDepthLocked(ctx, got) {
		return ""
	}
	return got
}

// lostUnannouncedLocked gives up p, a settlement LEG_SETTLED never named.
func (s *Station) lostUnannouncedLocked(ctx context.Context, p pendingTx, by string) bool {
	id, _ := p.txid()
	if p.Reason != "reanchor" && p.Reason != "reanchor_by_payer" &&
		s.endLostLocked(ctx, p.Leg, p.Seq, id, by, func() { s.dropUnbroadcastLocked(p) }) {
		return true
	}
	s.logOnceLocked("lost "+id, "settlement_lost", "leg %d: the settlement of seq %d (%s, %d sat) can never be mined (%s took the leg), and the leg cannot be ended without it: the channel needs the operator (close it and propose a new one)", p.Leg, p.Seq, id, p.Out0, by)
	return false
}

// lostAnnouncedLocked gives up Settlements[i], which LEG_SETTLED named.
func (s *Station) lostAnnouncedLocked(ctx context.Context, i int, by string) {
	st := &s.snap.Settlements[i]
	id := st.Txid
	if s.snap.Legs[st.Leg] != nil && s.snap.Legs[st.Leg+1] == nil && st.Reason != "reanchor" && st.Reason != "reanchor_by_payer" &&
		s.endLostLocked(ctx, st.Leg, st.Seq, id, by, func() { st.Lost, st.Raw = by, "" }) {
		return
	}
	s.keepLostLocked(st, by)
}

// endLostLocked ends leg with nothing settled on it: its settlement id is
// lost (by), and the payer has not moved on from it. What the channel
// counted for it is undone: its credit refund spends its token and dies
// with it, credit owed on it was never paid, and the net goes back to the
// leg's base, less the credit an earlier roll carried in that base, which is
// returned now. drop takes the settlement off the books. It reports false,
// with nothing changed, when that cannot be done, true when it is done or
// waits for a token to be read.
func (s *Station) endLostLocked(ctx context.Context, leg, seq uint32, id, by string, drop func()) bool {
	li, next := s.snap.Legs[leg], s.snap.Legs[leg+1]
	if li == nil || (next != nil && next.State == "settled") ||
		slices.ContainsFunc(s.snap.Owed, func(o OwedReturn) bool { return o.Leg == leg }) {
		return false
	}
	credits, pending := append([]CreditRec(nil), s.snap.Credits...), append([]pendingTx(nil), s.snap.Unbroadcast...)
	undo := func() { s.snap.Credits, s.snap.Unbroadcast = credits, pending }
	kept := s.snap.Credits[:0:0]
	for _, r := range credits {
		if r.Leg == leg {
			if (r.Txid != "" && !slices.Contains(r.Inputs, id)) || (r.Open != nil && !slices.Contains(r.Open.Inputs, id)) {
				return false // a refund of the leg that does not depend on it: it may be mined
			}
			r.voidLocked(fmt.Sprintf("the settlement %.12s was never mined", id))
			r.UnreturnedSat = 0 // written off, of credit that was never paid
		}
		kept = append(kept, r)
	}
	s.snap.Credits = kept
	s.snap.Unbroadcast = slices.DeleteFunc(append([]pendingTx(nil), pending...), func(p pendingTx) bool {
		got, ok := p.txid()
		return ok && got == id
	})
	c := s.creditOfBaseLocked(ctx, leg, map[string]bool{id: true})
	if c.wait {
		undo()
		s.logOnceLocked("lost wait "+id, "credit", "leg %d: the settlement %s can never be mined; ending the leg waits for a token holding prepaid credit to be read", leg, id)
		return true
	}
	o, err := s.planOwnLocked(leg, nil, c, "settlement_lost")
	if err != nil {
		undo()
		return false
	}
	net := li.Base - min(o.refund(), li.Base)
	if err := s.payee.Rebase(leg, net); err != nil {
		undo()
		s.logOnceLocked("lost rebase "+id, "error", "leg %d: the settlement %s can never be mined, and the leg's net cannot go back to %d: %v", leg, id, net, err)
		return false
	}
	s.journal(op{K: opRebase, Leg: leg, Cum: net})
	drop()
	li.SettledSeq, li.SettleTxid = 0, ""
	then := "what it would have paid is owed on the next leg"
	if seq == settle.SeqClose {
		then = "the channel is closed, so what it would have paid is not paid"
	}
	s.logLocked("settlement_lost", "leg %d: the settlement of seq %d (%s) can never be mined: %s took the leg's deposit. The leg ends with nothing settled, at %d sat; %s", leg, seq, id, by, net, then)
	s.finishOwnLocked(ctx, leg, o, "settlement_lost")
	return true
}

// keepLostLocked gives up st where the next leg is agreed: the net stands.
func (s *Station) keepLostLocked(st *Settlement, by string) {
	lost, over := st.Out0Sat, uint64(0)
	why := fmt.Sprintf("the settlement %.12s was never mined", st.Txid)
	st.Lost, st.Raw = by, ""
	for i := range s.snap.Credits {
		r := &s.snap.Credits[i]
		if r.Leg != st.Leg || r.Txid == "" || !slices.Contains(r.Inputs, st.Txid) {
			continue
		}
		// The refund spends the lost token: the net is down by it, and it
		// never left.
		over = r.RefundSat - min(lost, r.RefundSat)
		lost -= min(lost, r.RefundSat)
		r.voidLocked(why)
		if over > 0 {
			r.UnreturnedSat = over // credit an earlier roll carried, in a net the next leg rests on
			s.logLocked("credit_unsent", "leg %d: %d sat of credit an earlier leg carried was in a refund that can never be mined, and the next leg rests on it: it is recorded as not returned; settle it with the payer's operator", st.Leg, over)
		}
	}
	s.snap.LostSat += lost
	s.logLocked("settlement_lost", "leg %d: the settlement of seq %d (%s) can never be mined: %s took the leg's deposit. The next leg was agreed on it, so its %d sat count as settled and are not paid; the credit due back is that much less", st.Leg, st.Seq, st.Txid, by, lost)
	for i := range s.snap.Credits {
		r := &s.snap.Credits[i]
		switch {
		case r.Sent && r.Raw != "" && slices.Contains(r.Inputs, st.Txid):
			s.refundLostLocked(r, lost, why)
		case r.OwedSat > 0 && r.Leg >= st.Leg:
			r.OwedSat -= min(lost, r.OwedSat)
		}
	}
	_ = s.durableLocked()
}

// refundLostLocked answers a credit refund of a later leg, named in its
// LEG_SETTLED, that spends a lost settlement's token: it can never be mined,
// and the payer waits for it. Its leg's settlement stands. The credit, less
// what was lost, is owed again (the owed return pays it), and LEG_SETTLED
// goes out without the refund.
func (s *Station) refundLostLocked(r *CreditRec, lost uint64, why string) {
	li := s.snap.Legs[r.Leg]
	if li == nil {
		return
	}
	if r.Seq != settle.SeqClose {
		net := li.BaseAfter + r.RefundSat
		if err := s.payee.Rebase(r.Leg, net); err != nil {
			s.logOnceLocked("lost refund "+r.Txid, "error", "leg %d: the credit refund %s can never be mined, and the net cannot go back to %d: %v", r.Leg, r.Txid, net, err)
			return
		}
		s.journal(op{K: opRebase, Leg: r.Leg, Cum: net})
		li.BaseAfter = net
		if next := s.snap.Legs[r.Leg+1]; next != nil {
			next.Base = net
		}
	}
	due, old := r.DueSat-min(lost, r.DueSat), r.Txid
	r.voidLocked(why)
	r.OwedSat, r.LostSat = due, s.snap.LostSat
	s.logLocked("credit", "leg %d: the credit refund %s spends a settlement that was never mined: it is dropped, and %d sat is owed back", r.Leg, old, due)
	if m, err := channel.DecodeLegSettled(s.snap.LastSettled); err == nil && m.Leg == r.Leg && m.RefundTxid.String() == old {
		m.RefundTxid, m.RefundSat = chainhash.Hash{}, 0
		s.announceSettledLocked(m)
	}
}

// voidLocked takes r's refund, and the credit it says is owed, off r.
func (r *CreditRec) voidLocked(why string) {
	r.Raw, r.Txid, r.RefundSat, r.ChangeSat, r.Sent, r.Inputs, r.Open, r.OwedSat = "", "", 0, 0, false, nil, nil, 0
	r.Why = joinWhy(r.Why, why)
}

// lowerCreditLocked builds p's credit refund again for what is due since a
// settlement was found lost (Snap.LostSat grew). The one it replaces was
// never sent: it waited for that settlement (settledDeepLocked). It reports
// whether p goes on without a refund; a new one is sent by the next step.
func (s *Station) lowerCreditLocked(ctx context.Context, p *pendingTx) bool {
	r := p.Refund
	due := r.DueSat - min(r.DueSat, s.snap.LostSat-min(r.LostSat, s.snap.LostSat))
	skip := map[string]bool{}
	for _, id := range r.Tried {
		skip[id] = true
	}
	s.setRefundLocked(p, nil) // its tokens are free to choose again
	own := s.ownTokenLocked(p)
	var ownSat uint64
	var tokens []settle.WalletInput
	if own != nil {
		ownSat, tokens = own.Tx.Outputs[0].Satoshis, []settle.WalletInput{*own}
	}
	floor := s.settledFloorLocked()
	if p.Close {
		floor = p.Floor
	}
	c := s.creditFromLocked(ctx, floor, due, ownSat, len(tokens), skip)
	if c.wait {
		s.setRefundLocked(p, r)
		return false
	}
	again := s.creditRecLocked(r.Leg, r.Seq, c, append(tokens, c.extra...))
	again.Tried, again.Rebuilds = r.Tried, r.Rebuilds
	s.rebaseCreditLocked(p, again.RefundSat)
	s.logLocked("credit", "leg %d: the credit refund %s is built again: %d sat is due, %d sat goes back", p.Leg, r.Txid, due, again.RefundSat)
	if again.Raw == "" {
		s.noteCreditLocked(again)
		return true
	}
	s.setRefundLocked(p, again)
	return false
}

// WriteOffSettlement is the operator's word that the settlement of leg can
// never be mined (bflow-claim -write-off-settlement), for one the chain view
// cannot prove so: a view that does not say what spent an output, or a state
// file of an earlier version whose record of the leg is short. It goes on as
// with proof. It is refused while the chain may still have the settlement,
// or can still take it: at depth, seen by the chain view, or before the
// leg's refund lock time. It returns what the settlement would have paid.
func (s *Station) WriteOffSettlement(ctx context.Context, leg uint32, why string) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.finishLocked()
	if s.role != contract.RolePayee {
		return 0, fmt.Errorf("%w: only a payee writes a settlement off", ErrPolicy)
	}
	if why == "" {
		return 0, fmt.Errorf("%w: a write-off needs a reason", ErrPolicy)
	}
	check := func(id string) error {
		if li := s.snap.Legs[leg]; li != nil {
			if h, err := s.cfg.Chain.CurrentHeight(ctx); err != nil || h < li.RefundLockTime {
				return fmt.Errorf("%w: leg %d: the payer's refund cannot be mined before height %d (tip %d): the settlement may still be", ErrPolicy, leg, li.RefundLockTime, h)
			}
			if sv, ok := s.cfg.Chain.(SpendView); ok {
				if f, err := chainhash.NewHashFromHex(li.FundingTxid); err == nil {
					if by, err := sv.SpentBy(ctx, transaction.Outpoint{Txid: *f, Index: li.FundingVout}); err == nil && by != nil && by.TxID().String() == id {
						return fmt.Errorf("%w: leg %d: the chain view says the settlement %s spent the leg; it may still be mined", ErrPolicy, leg, id)
					}
				}
			}
		}
		h, err := chainhash.NewHashFromHex(id)
		if err != nil {
			return fmt.Errorf("%w: %v", ErrState, err)
		}
		switch _, err := s.cfg.Chain.AtomicBEEF(ctx, *h); {
		case err == nil:
			return fmt.Errorf("%w: leg %d: the chain view has the settlement %s; it may still be mined", ErrPolicy, leg, id)
		case errors.Is(err, ErrNotAnswered):
			return fmt.Errorf("%w: leg %d: the chain view has not answered for %s", ErrRetry, leg, id)
		}
		return nil
	}
	by := "written off by the operator: " + why
	for _, p := range append([]pendingTx(nil), s.snap.Unbroadcast...) {
		id, ok := p.txid()
		if !ok || p.Leg != leg {
			continue
		}
		if err := check(id); err != nil {
			return 0, err
		}
		if !s.lostUnannouncedLocked(ctx, p, by) {
			return 0, fmt.Errorf("%w: leg %d cannot be ended without its settlement", ErrPolicy, leg)
		}
		return p.Out0, s.durableLocked()
	}
	for i := range s.snap.Settlements {
		st := s.snap.Settlements[i]
		if st.Leg != leg || !st.open() {
			continue
		}
		if err := check(st.Txid); err != nil {
			return 0, err
		}
		s.lostAnnouncedLocked(ctx, i, by)
		return st.Out0Sat, s.durableLocked()
	}
	return 0, fmt.Errorf("%w: no settlement of leg %d waits for the chain", ErrPolicy, leg)
}
