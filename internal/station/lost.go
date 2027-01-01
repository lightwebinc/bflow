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
	"github.com/lightwebinc/bflow/internal/labchain"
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
//   - not announced, no next leg agreed, or announced with a credit refund
//     that is lost with it: the payer cannot have moved on (it moves early
//     only on a settlement that names no refund, channel.Payer.LeaveLeg), so
//     the leg ends with nothing settled (LEG_SETTLED seq 0). Its base is the
//     next leg's, and what the settlement would have paid is paid there;
//   - announced with no refund, with a next leg: commitments may be signed on the base it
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
	if err != nil || by == nil {
		return ""
	}
	got := by.TxID().String()
	if got == txid || !isRefundOf(li, by) || !s.atDepthLocked(ctx, got) {
		return ""
	}
	return got
}

// isRefundOf reports whether tx is the payer's refund of li: the one
// transaction the payee signed with the leg's refund lock time.
func isRefundOf(li *legInfo, tx *transaction.Transaction) bool {
	if len(tx.Inputs) != 1 || tx.Inputs[0].SourceTXID == nil {
		return false
	}
	in := tx.Inputs[0]
	return in.SourceTXID.String() == li.FundingTxid && in.SourceTxOutIndex == li.FundingVout &&
		in.SequenceNumber == channel.RefundSequence && tx.LockTime == li.RefundLockTime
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
	// A refund that spends the lost settlement was named with it: a refund
	// is sent, and named, before LEG_SETTLED goes out, or given up (Open).
	named := slices.ContainsFunc(s.snap.Credits, func(r CreditRec) bool {
		return r.Leg == st.Leg && r.Sent && r.Txid != "" && r.Open == nil && slices.Contains(r.Inputs, id)
	})
	if s.snap.Legs[st.Leg] != nil && (named || s.snap.Legs[st.Leg+1] == nil) && st.Reason != "reanchor" && st.Reason != "reanchor_by_payer" &&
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
	li := s.snap.Legs[leg]
	// Legs after it that ended with nothing settled go with it.
	last := leg
	for n := s.snap.Legs[leg+1]; n != nil && n.State == "settled"; n = s.snap.Legs[last+1] {
		if n.SettledSeq != 0 || n.SettleTxid != "" || n.ReanchorOf != 0 || slices.ContainsFunc(s.snap.Unbroadcast, func(p pendingTx) bool { return p.Leg == n.Index }) {
			return false
		}
		last = n.Index
	}
	if li == nil ||
		slices.ContainsFunc(s.snap.Owed, func(o OwedReturn) bool {
			return o.Leg >= leg && o.Leg <= last && (o.Announced || !slices.Contains(o.Inputs, id))
		}) {
		return false // an owed return that does not spend it may be mined
	}
	credits, pending := append([]CreditRec(nil), s.snap.Credits...), append([]pendingTx(nil), s.snap.Unbroadcast...)
	undo := func() { s.snap.Credits, s.snap.Unbroadcast = credits, pending }
	kept := s.snap.Credits[:0:0]
	for _, r := range credits {
		if r.Leg >= leg && r.Leg <= last {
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
	net := s.baseOfLocked(leg)
	net -= min(o.refund(), net)
	if err := s.payee.RebaseOver(leg, net); err != nil {
		undo()
		s.logOnceLocked("lost rebase "+id, "error", "leg %d: the settlement %s can never be mined, and the leg's net cannot go back to %d: %v", leg, id, net, err)
		return false
	}
	s.journal(op{K: opRebaseOver, Leg: leg, Cum: net})
	drop()
	s.snap.Owed = slices.DeleteFunc(s.snap.Owed, func(o OwedReturn) bool { return o.Leg >= leg && o.Leg <= last })
	for i := range s.snap.Credits {
		if r := &s.snap.Credits[i]; r.Leg >= leg && r.Leg <= last && r.OwedCoin != nil {
			s.strandedLocked(r.OwedCoin, fmt.Sprintf("leg %d: no credit is owed on it", r.Leg))
			r.OwedCoin = nil
		}
	}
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

// WriteOff is what an operator gives for a settlement the payee cannot prove
// lost by itself (WriteOffSettlement).
type WriteOff struct {
	Why string // kept in the state file
	// RefundTxid is the payer's refund of the leg, checked on the chain: for
	// a chain view that does not say what spent an output.
	RefundTxid string
	// Force writes the settlement off without proof. If it is mined after
	// all, the payer pays the same use twice.
	Force bool
}

// WriteOffSettlement is the operator's word that the settlement of leg can
// never be mined (bflow-claim -write-off-settlement), for one the chain view
// does not prove so. It goes on as with proof. It needs the payer's refund,
// at depth: seen as the spender of the leg, or named by the operator and read
// from the chain. Anything less is refused, an unspent leg and a view that
// does not answer included, unless the operator forces it. Before the leg's
// refund lock time, and while the chain view shows the settlement, it is
// refused in any case; forced, the view must answer that the settlement is
// not mined. It returns what the settlement would have paid.
func (s *Station) WriteOffSettlement(ctx context.Context, leg uint32, w WriteOff) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.finishLocked()
	if s.role != contract.RolePayee {
		return 0, fmt.Errorf("%w: only a payee writes a settlement off", ErrPolicy)
	}
	if w.Why == "" {
		return 0, fmt.Errorf("%w: a write-off needs a reason", ErrPolicy)
	}
	by := "written off by the operator: " + w.Why
	for _, p := range append([]pendingTx(nil), s.snap.Unbroadcast...) {
		id, ok := p.txid()
		if !ok || p.Leg != leg {
			continue
		}
		if err := s.writeOffCheckLocked(ctx, leg, id, w); err != nil {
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
		if err := s.writeOffCheckLocked(ctx, leg, st.Txid, w); err != nil {
			return 0, err
		}
		s.lostAnnouncedLocked(ctx, i, by)
		return st.Out0Sat, s.durableLocked()
	}
	return 0, fmt.Errorf("%w: no settlement of leg %d waits for the chain", ErrPolicy, leg)
}

// writeOffCheckLocked is why the settlement id of leg may not be written off
// on w, or nil.
func (s *Station) writeOffCheckLocked(ctx context.Context, leg uint32, id string, w WriteOff) error {
	li := s.snap.Legs[leg]
	if li == nil {
		return fmt.Errorf("%w: leg %d is not on file", ErrPolicy, leg)
	}
	if h, err := s.cfg.Chain.CurrentHeight(ctx); err != nil || h < li.RefundLockTime {
		return fmt.Errorf("%w: leg %d: the payer's refund cannot be mined before height %d (tip %d): the settlement may still be", ErrPolicy, leg, li.RefundLockTime, h)
	}
	txid, err := chainhash.NewHashFromHex(id)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrState, err)
	}
	_, unmined := s.cfg.Chain.AtomicBEEF(ctx, *txid)
	if unmined == nil {
		return fmt.Errorf("%w: leg %d: the chain view has the settlement %s", ErrPolicy, leg, id)
	}
	fund, err := chainhash.NewHashFromHex(li.FundingTxid)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrState, err)
	}
	doubt := "the chain view does not say what spent the leg"
	if sv, ok := s.cfg.Chain.(SpendView); ok {
		by, err := sv.SpentBy(ctx, transaction.Outpoint{Txid: *fund, Index: li.FundingVout})
		switch {
		case err != nil:
			doubt = fmt.Sprintf("the chain view did not say what spent the leg: %v", err)
		case by == nil:
			doubt = "the chain view shows the leg unspent, so the settlement can still be mined"
		case by.TxID().String() == id:
			return fmt.Errorf("%w: leg %d: the chain view says the settlement %s spent the leg", ErrPolicy, leg, id)
		case !isRefundOf(li, by):
			doubt = fmt.Sprintf("%s spent the leg, and it is not the payer's refund", by.TxID())
		case !s.atDepthLocked(ctx, by.TxID().String()):
			doubt = fmt.Sprintf("the payer's refund %s is not at depth yet", by.TxID())
		default:
			return nil
		}
	}
	if w.RefundTxid != "" {
		err := s.refundNamedLocked(ctx, li, w.RefundTxid)
		if err == nil {
			return nil
		}
		doubt = err.Error()
	}
	if w.Force {
		// Without the refund's proof, the view must at least say that the
		// settlement is not mined: no answer is not that.
		if !errors.Is(unmined, ErrNotMined) && !errors.Is(unmined, labchain.ErrNotFound) {
			return fmt.Errorf("%w: leg %d: the chain view does not say whether the settlement %s is mined: %w; ask again when it answers, or use another chain view", ErrPolicy, leg, id, unmined)
		}
		s.logLocked("settlement_lost", "leg %d: the settlement %s is written off without proof, on the operator's word (%s): %s", leg, id, w.Why, doubt)
		return nil
	}
	return fmt.Errorf("%w: leg %d: %s; written off and mined after all, the settlement is paid twice. Name the payer's mined refund, or force it", ErrPolicy, leg, doubt)
}

// refundNamedLocked checks that txid is the payer's refund of li, at depth.
func (s *Station) refundNamedLocked(ctx context.Context, li *legInfo, txid string) error {
	id, err := chainhash.NewHashFromHex(txid)
	if err != nil || len(txid) != 2*chainhash.HashSize {
		return fmt.Errorf("the refund %q is not a transaction id", txid)
	}
	beef, err := s.cfg.Chain.AtomicBEEF(ctx, *id)
	if err != nil {
		return fmt.Errorf("the chain view does not show the refund %s: %v", id, err)
	}
	proof, err := settle.VerifyAtomicBEEF(ctx, beef, id, s.cfg.Chain, uint32(s.c.Settlement.ConfirmationDepth))
	if err != nil {
		return fmt.Errorf("the refund %s is not proven to depth: %v", id, err)
	}
	if !isRefundOf(li, proof.Tx) {
		return fmt.Errorf("%s is not the payer's refund of leg %d", id, li.Index)
	}
	return nil
}
