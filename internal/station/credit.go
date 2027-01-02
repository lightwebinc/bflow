package station

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sort"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/settle"
)

// Prepaid credit, payee side. Commitments are the settled floor plus
// prepaid credit; settlement pays the settled floor and unused credit
// returns to the payer:
//
//   - a settlement the payee makes on its own (the refund-safety trigger, a
//     claim, a re-anchor given up) takes the smallest commitment at or above
//     the settled floor and returns what it pays above the floor from its own
//     token (creditChoiceLocked); LEG_SETTLED names the refund and the next
//     leg starts from what the payee kept;
//   - a roll (Freeze) settles the best and carries the credit to the next
//     leg as its base, which the next leg's commitments count on;
//   - the close pays the final settled floor, and credit earlier settlements
//     carried is returned from their tokens (closeCreditLocked).
//
// The refund is built before the core settles the leg (planOwnLocked), so
// the net the core keeps is the one LEG_SETTLED names; any later change to
// it (the chain refuses the refund) moves the net with a journaled Rebase
// before LEG_SETTLED is sent. Tokens spent elsewhere are passed over; a
// token that cannot be read makes the settlement wait while it can, and
// what it holds is recorded as owed (CreditRec.OwedSat) when it cannot.

// credit is what a settlement returns: due above the settled floor, of
// which refund goes to the payer and change stays the payee's.
type credit struct {
	due, refund, change uint64
	ok                  bool // refund is at least dust after the fee
	inputs              int
	in                  uint64 // what the tokens spent hold
	// extra are earlier settlement tokens the refund spends besides the
	// settlement's own: the credit a roll carried.
	extra []settle.WalletInput
	// wait: a token that may hold the credit could not be read (the chain
	// view failed): the credit found is short of what may be returned, and
	// the settlement waits for it while it can.
	wait bool
	// short: the tokens found hold less than due (wait, or the input limit).
	short bool
	// late: what was taken off due for late owed returns (Snap.LateSat):
	// the cumulative still counts them and the payer has them back.
	late uint64
}

// lessLateLocked splits gross, a settlement's credit above the floor, into
// what is due back and what late owed returns already paid (Snap.LateSat:
// the settlement is at the floor plus them). What lost settlements never
// paid (Snap.LostSat) is not due back either.
func (s *Station) lessLateLocked(gross uint64) (due, late uint64) {
	late = min(gross, s.snap.LateSat)
	due = gross - late
	return due - min(due, s.snap.LostSat), late
}

// noteLateLocked says that a settlement took late off its credit due.
func (s *Station) noteLateLocked(leg uint32, late uint64) {
	if late == 0 {
		return
	}
	s.logLocked("credit", "leg %d: %d sat of late owed returns taken off the credit due back (the payer has them back already)", leg, late)
}

// owed is the credit c leaves owed back: all it does not return, for want
// of a token (spent elsewhere, unreadable, past the input limit) or of
// value above the fee (the fee of a short refund included: the payer does
// not bear it). No credit is kept for good: the owed return pays it later.
func (c credit) owed() uint64 {
	back := uint64(0)
	if c.ok {
		back = c.refund
	}
	return c.due - min(back, c.due)
}

// settledFloorLocked is the payee's settled floor: the latest reconciled
// summary, rated (the lower count). It is kept in the snapshot for Tokens.
func (s *Station) settledFloorLocked() uint64 {
	lat, _ := s.latestLocked()
	f, err := s.rateLocked(lat)
	if err != nil {
		return s.snap.FloorSat
	}
	s.snap.FloorSat = max(s.snap.FloorSat, f)
	return s.snap.FloorSat
}

// creditChoiceLocked is the commitment a payee-initiated settlement of leg
// takes (the smallest at or above the settled floor, plus the late owed
// returns not yet taken off a credit due: the payer has them back already)
// and the credit it returns from its own token: what it pays above the
// floor, less those late returns.
func (s *Station) creditChoiceLocked(ctx context.Context, leg uint32) (*channel.Accepted, credit) {
	a := s.payee.SettleChoice(leg, s.settledFloorLocked()+s.snap.LateSat)
	if a == nil {
		return nil, s.creditOfBaseLocked(ctx, leg, nil)
	}
	return a, s.creditForLocked(ctx, a, nil)
}

// creditOfBaseLocked is the credit a leg frozen with nothing settled on it
// returns: its base above the settled floor, the credit an earlier roll
// carried (a payer gone before it signed on the leg), paid from the earlier
// settlement tokens that hold it, none of skip.
func (s *Station) creditOfBaseLocked(ctx context.Context, leg uint32, skip map[string]bool) credit {
	floor := s.settledFloorLocked()
	base := s.baseOfLocked(leg)
	if base <= floor {
		return credit{}
	}
	due, late := s.lessLateLocked(base - floor)
	if due == 0 {
		return credit{late: late}
	}
	c := s.creditFromLocked(ctx, floor, due, 0, 0, skip)
	c.late = late
	return c
}

// creditForLocked is the credit a settlement at a returns: what the channel
// has paid in all, a's cumulative, above the settled floor. Its own token
// pays it, and earlier settlement tokens that carried credit forward when
// its own falls short (a payer gone after a roll), none of skip.
func (s *Station) creditForLocked(ctx context.Context, a *channel.Accepted, skip map[string]bool) credit {
	floor := s.settledFloorLocked()
	if a == nil || a.Commitment.CumulativeSat <= floor {
		return credit{}
	}
	due, late := s.lessLateLocked(a.Commitment.CumulativeSat - floor)
	if due == 0 {
		return credit{late: late}
	}
	c := s.creditFromLocked(ctx, floor, due, a.Out0Sat(), 1, skip)
	c.late = late
	return c
}

// creditFromLocked is the credit due back from the settlement's own token
// (have 1, holding own sat; 0 for none) and, newest first, the earlier
// tokens that carried it.
func (s *Station) creditFromLocked(ctx context.Context, floor, due, own uint64, have int, skip map[string]bool) credit {
	c := credit{due: due}
	var limit bool
	c.extra, c.in, c.wait, limit = s.earlierTokensLocked(ctx, floor, own, due, have, skip)
	c.short = c.in < due && (c.wait || limit)
	c.inputs = have + len(c.extra)
	if c.inputs == 0 {
		return c // nothing to spend it from: recorded, not sent
	}
	c.refund, c.change, c.ok = channel.CreditSplit(c.in, c.due, c.inputs, s.cfg.Policy.CreditFeePerKB)
	if !c.ok {
		c.refund, c.change, c.extra = 0, 0, nil
	}
	return c
}

// earlierTokensLocked adds to have inputs holding in sat, newest first, the
// earlier settlement tokens that paid above floor, unspent (no credit
// refund of ours spends them and the chain shows none), until they cover
// due plus the fee and dust. It returns them, the total in, whether a token
// could not be read (wait: it is not skipped as gone, the chain view
// failed) and whether the input limit stopped it.
func (s *Station) earlierTokensLocked(ctx context.Context, floor, in, due uint64, have int, skip map[string]bool) (out []settle.WalletInput, total uint64, wait, limit bool) {
	st := append([]Settlement(nil), s.snap.Settlements...)
	sort.SliceStable(st, func(i, j int) bool { return st[i].Cumulative > st[j].Cumulative })
	sv, spends := s.cfg.Chain.(SpendView)
	for _, e := range st {
		n := have + len(out)
		if in >= due+channel.CreditFee(n, 2, s.cfg.Policy.CreditFeePerKB)+channel.DustSat {
			break
		}
		if e.Seq == settle.SeqClose || e.Out0Sat == 0 || e.Lost != "" || e.Cumulative <= floor || skip[e.Txid] || s.creditSpentLocked(e.Txid) {
			continue
		}
		if n >= settle.MaxWalletInputs {
			limit = true
			break
		}
		id, err := chainhash.NewHashFromHex(e.Txid)
		if err != nil {
			continue
		}
		beef, err := s.cfg.Chain.AtomicBEEF(ctx, *id)
		if err != nil {
			wait = true
			s.logOnceLocked("credit token "+e.Txid, "error", "the settlement token %s holding prepaid credit could not be read; the credit refund waits for it: %v", e.Txid, err)
			continue
		}
		_, tx, _, err := transaction.ParseBeef(beef)
		if err != nil || tx == nil || *tx.TxID() != *id || len(tx.Outputs) < 1 {
			wait = true
			s.logOnceLocked("credit token "+e.Txid, "error", "the settlement token %s holding prepaid credit came back unreadable; the credit refund waits for it", e.Txid)
			continue
		}
		if spends {
			by, err := sv.SpentBy(ctx, transaction.Outpoint{Txid: *id, Index: 0})
			if err != nil {
				wait = true
				s.logOnceLocked("credit token "+e.Txid, "error", "whether the settlement token %s is spent could not be read; the credit refund waits for it: %v", e.Txid, err)
				continue
			}
			if by != nil {
				// Spent elsewhere (swept by hand): it holds nothing to return.
				s.logOnceLocked("credit spent "+e.Txid, "credit", "the settlement token %s was spent by %s outside a credit refund; its credit cannot be returned from it", e.Txid, by.TxID())
				continue
			}
		}
		s.forgetLocked("credit token " + e.Txid)
		out = append(out, s.tokenIn(tx, e.Seq))
		in += tx.Outputs[0].Satoshis
	}
	return out, in, wait, limit
}

// pendingForLocked completes a, the commitment leg is settled with, as a
// settlement to publish, with the credit refund c built when it returns
// credit; a credit that is not sent comes back as unsent, to note once the
// leg is settled. The refund is final before the leg is: the core settles
// with its amount.
func (s *Station) pendingForLocked(leg uint32, a *channel.Accepted, reason string, c *credit) (p pendingTx, unsent *CreditRec, err error) {
	tx, err := channel.Complete(a, s.cfg.Deriver)
	if err != nil {
		return pendingTx{}, nil, err
	}
	p = pendingTx{
		Leg: leg, Seq: a.Commitment.Seq, Raw: hex.EncodeToString(tx.Bytes()), Reason: reason,
		Cum: a.Commitment.CumulativeSat, Out0: a.Out0Sat(), Period: s.acceptedPeriodLocked(a.Commitment.Seq),
		SummaryHash: hex.EncodeToString(a.Summary.Hash[:]),
	}
	if c != nil && c.due > 0 {
		r := s.creditRecLocked(leg, a.Commitment.Seq, *c, append([]settle.WalletInput{s.tokenIn(tx, a.Commitment.Seq)}, c.extra...))
		if r.Raw != "" {
			p.Refund = r
		} else {
			unsent = r
		}
	}
	return p, unsent, nil
}

// pendingNothingLocked is the credit refund of leg, frozen with nothing
// settled on it, as an entry to publish (no settlement transaction: Raw is
// empty, Seq 0), or nil when no refund is sent (unsent, to note).
func (s *Station) pendingNothingLocked(leg uint32, reason string, c *credit) (p *pendingTx, unsent *CreditRec) {
	if c == nil || c.due == 0 {
		return nil, nil
	}
	r := s.creditRecLocked(leg, 0, *c, c.extra)
	if r.Raw == "" {
		return nil, r
	}
	return &pendingTx{Leg: leg, Reason: reason, Cum: s.baseOfLocked(leg), Refund: r}, nil
}

// baseOfLocked is the cumulative leg starts from, by the payee's core. The
// state file's (legInfo.Base) follows only when the settlement of the leg
// before is announced: while that one waits for the chain, it is behind.
func (s *Station) baseOfLocked(leg uint32) uint64 {
	if b, ok := s.payee.Base(leg); ok {
		return b
	}
	if li := s.snap.Legs[leg]; li != nil {
		return li.Base
	}
	return 0
}

// ownSettle is a settlement the payee makes on its own, decided in full
// before the channel core fixes the leg: the commitment, the credit
// and its refund built, or the credit recorded as not sent. The core then
// settles with exactly the refund the payer will be told of.
type ownSettle struct {
	a      *channel.Accepted
	c      credit
	p      *pendingTx // what to publish; nil: nothing settled and no refund
	unsent *CreditRec
}

// refund is what o returns to the payer.
func (o *ownSettle) refund() uint64 {
	if o.p != nil && o.p.Refund != nil {
		return o.p.Refund.RefundSat
	}
	return 0
}

// planOwnLocked decides the settlement of leg at a (nil: nothing on the
// leg) with the credit c.
func (s *Station) planOwnLocked(leg uint32, a *channel.Accepted, c credit, reason string) (*ownSettle, error) {
	o := &ownSettle{a: a, c: c}
	if a == nil {
		o.p, o.unsent = s.pendingNothingLocked(leg, reason, &c)
		if o.p != nil {
			o.p.LateSat = c.late
		}
		return o, nil
	}
	p, unsent, err := s.pendingForLocked(leg, a, reason, &c)
	if err != nil {
		return nil, err
	}
	p.LateSat = c.late
	o.p, o.unsent = &p, unsent
	return o, nil
}

// finishOwnLocked publishes the planned settlement of leg once the core has
// settled it.
func (s *Station) finishOwnLocked(ctx context.Context, leg uint32, o *ownSettle, reason string) {
	s.noteLateLocked(leg, o.c.late)
	s.snap.IntentLeg = 0
	if li := s.snap.Legs[leg]; li != nil {
		li.State = "settled"
	}
	s.noteCreditLocked(o.unsent)
	switch {
	case o.a == nil && o.p == nil:
		s.logLocked("settlement", "leg %d frozen with nothing to settle (%s)", leg, reason)
		s.settledNothingLocked(pendingTx{Leg: leg, Reason: reason, LateSat: o.c.late})
	case o.a == nil:
		// The credit an earlier roll carried as the leg's base goes back;
		// LEG_SETTLED seq 0 names it once the chain has it.
		s.logLocked("settlement", "leg %d frozen with nothing to settle (%s)", leg, reason)
		s.publishDurableLocked(ctx, *o.p)
	default:
		s.publishDurableLocked(ctx, *o.p)
	}
}

// seqOf is a's seq, 0 for none.
func seqOf(a *channel.Accepted) uint32 {
	if a == nil {
		return 0
	}
	return a.Commitment.Seq
}

// tokenIn is output 0 of the settlement tx of seq as a token input of the
// payee's.
func (s *Station) tokenIn(tx *transaction.Transaction, seq uint32) settle.WalletInput {
	id := keys.SettlementKeyID(s.ch, seq)
	if seq == settle.SeqClose {
		id = keys.CloseKeyID(s.ch)
	}
	return settle.WalletInput{Tx: tx, Vout: 0, KeyID: id, Counterparty: keys.Other(s.peer)}
}

// creditRecLocked builds and signs the credit refund of c on leg, spending
// tokens, and returns its record. With c not ok the record says why
// nothing is sent.
func (s *Station) creditRecLocked(leg, seq uint32, c credit, tokens []settle.WalletInput) *CreditRec {
	r := &CreditRec{Leg: leg, Seq: seq, DueSat: c.due, OwedSat: c.owed(), LostSat: s.snap.LostSat, At: fmtTime(s.now())}
	if len(tokens) == 0 {
		// The tokens that held it were spent elsewhere (or none is on
		// file): it is owed, for the owed return.
		r.Why = "no settlement token on file holds it"
		return r
	}
	if !c.ok {
		r.Why = fmt.Sprintf("below %d sat after the fee at %d sat/kB", channel.DustSat, s.cfg.Policy.CreditFeePerKB)
		return r
	}
	tx, err := s.buildRefundLocked(leg, c, tokens)
	if err != nil {
		r.Why = err.Error()
		r.OwedSat = c.due
		return r
	}
	r.RefundSat, r.ChangeSat, r.Txid, r.Raw = c.refund, c.change, tx.TxID().String(), hex.EncodeToString(tx.Bytes())
	for _, t := range tokens {
		r.Inputs = append(r.Inputs, t.Tx.TxID().String())
	}
	return r
}

// buildRefundLocked builds and signs the credit refund of a settlement of
// leg from tokens: to the payer's "credit-refund" key with the payee's
// change at "credit". The key pays this one transaction only.
func (s *Station) buildRefundLocked(leg uint32, c credit, tokens []settle.WalletInput) (*transaction.Transaction, error) {
	lk, err := keys.PayeeLegKeys(s.cfg.Deriver, s.peer, s.ch, leg)
	if err != nil {
		return nil, err
	}
	pay, change := lk.PayerCredit, keys.CreditKeyID(s.ch, leg)
	cr := channel.CreditRefund{Tokens: tokens, PayerKey: pay, RefundSat: c.refund, ChangeSat: c.change}
	if c.change > 0 {
		if cr.ChangeKey, err = s.cfg.Deriver.DerivePublicKey(change, keys.Other(s.peer), true); err != nil {
			return nil, err
		}
	}
	return channel.BuildCreditRefund(s.cfg.Deriver, cr)
}

// noteCreditLocked records a credit that is not sent (below dust, or the
// refund could not be built) and says so.
func (s *Station) noteCreditLocked(r *CreditRec) {
	if r == nil || r.DueSat == 0 || r.Raw != "" {
		return
	}
	s.addCreditLocked(*r)
	s.logLocked("credit_unsent", "leg %d: %d sat of unused prepaid credit above the settled floor is not returned on chain (%s); it is recorded here", r.Leg, r.DueSat, r.Why)
}

// addCreditLocked records the payee's credit r.
func (s *Station) addCreditLocked(r CreditRec) {
	s.snap.Credits = append(s.snap.Credits, r)
}

// reckonOwedLocked is called once leg is settled other than by a roll (its
// own settlement, the close, a re-anchor, a leg ended with nothing on it).
// When that leaves nothing owed on the leg it settled, in full, what the
// channel paid above the floor (its credit counts every earlier leg's net,
// carried as a base): returned in full, or used up (nothing above the
// floor to return), or, for a re-anchor, carried in its output 1 to the
// payer's next 2-of-2. Credit still owed on an earlier leg is reckoned
// with it, unless the chain took a return of it.
func (s *Station) reckonOwedLocked(leg uint32) {
	for _, r := range s.snap.Credits {
		if r.Leg == leg && r.OwedSat > 0 {
			return
		}
	}
	for i := range s.snap.Credits {
		e := &s.snap.Credits[i]
		if e.Leg >= leg || e.OwedSat == 0 || s.owedSentLocked(e.Leg) {
			continue
		}
		s.logLocked("credit", "leg %d: the %d sat of credit owed back is reckoned with leg %d's settlement", e.Leg, e.OwedSat, leg)
		e.Why = joinWhy(e.Why, fmt.Sprintf("reckoned with leg %d", leg))
		e.OwedSat = 0
	}
}

// sendCreditLocked broadcasts p's credit refund after its settlement and
// reports whether the chain has it.
func (s *Station) sendCreditLocked(ctx context.Context, p *pendingTx) bool {
	r := p.Refund
	if r == nil || r.Raw == "" || r.Sent {
		return true
	}
	if r.LostSat != s.snap.LostSat {
		return s.lowerCreditLocked(ctx, p) // built before a settlement was found lost
	}
	raw, err := hex.DecodeString(r.Raw)
	if err != nil {
		return false
	}
	tx, err := transaction.NewTransactionFromBytes(raw)
	if err != nil {
		return false
	}
	deep := s.settledDeepLocked(ctx, p.Leg, r.Inputs)
	if st, err := transaction.NewTransactionFromHex(p.Raw); deep && p.Raw != "" {
		deep = err == nil && (slices.Contains(r.Inputs, st.TxID().String()) || s.atDepthLocked(ctx, st.TxID().String()))
	}
	if !deep {
		s.logOnceLocked(fmt.Sprintf("credit %d %d", p.Leg, p.Seq), "credit", "leg %d: the credit refund of %d sat waits until the settlements that pay for it are at depth", p.Leg, r.RefundSat)
		return false
	}
	err = s.broadcastLocked(ctx, tx)
	if err != nil && !chainHolds(err) {
		held, gone := s.fateLocked(ctx, tx, err)
		switch {
		case len(gone) > 0:
			return s.creditDeadLocked(ctx, p, gone, err)
		case !held && !s.atDepthLocked(ctx, r.Txid):
			if s.giveUpRefundLocked(ctx, p, err) {
				return true
			}
			s.logOnceLocked(fmt.Sprintf("credit %d %d", p.Leg, p.Seq), "error", "credit refund of leg %d seq %d (%d sat) not taken by the chain, kept and sent again: %v", p.Leg, p.Seq, r.RefundSat, err)
			return false
		}
	}
	s.forgetLocked(fmt.Sprintf("credit %d %d", p.Leg, p.Seq))
	r.Sent = true
	return true
}

// stepSentRefundsLocked sends again every credit refund LEG_SETTLED named
// that is not mined to depth yet: one the network dropped would leave the
// payer with a settlement it can never verify.
func (s *Station) stepSentRefundsLocked(ctx context.Context) {
	for i := range s.snap.Credits {
		r := &s.snap.Credits[i]
		if !r.Sent || r.Raw == "" {
			continue
		}
		if s.atDepthLocked(ctx, r.Txid) {
			r.Raw = ""
			continue
		}
		raw, err := hex.DecodeString(r.Raw)
		if err != nil {
			continue
		}
		tx, err := transaction.NewTransactionFromBytes(raw)
		if err != nil {
			continue
		}
		if err := s.broadcastLocked(ctx, tx); err != nil && !chainHolds(err) {
			s.logOnceLocked("credit again "+r.Txid, "error", "credit refund %s of leg %d is not mined yet and the broadcaster did not take it again; it is sent at every step until it is mined", r.Txid, r.Leg)
		}
	}
}

// One credit is paid once. A transaction that pays a credit back (a credit
// refund, an owed return) and that a broadcaster refused may still be with
// the network: a broadcaster answers an error of its own for a transaction it
// took. So another transaction for the same credit is built only when
//
//   - the chain view shows an input of the earlier one spent by a different
//     transaction, mined to the contract's confirmation depth: the earlier
//     one is dead (fateLocked); or
//   - it spends an input of the earlier one, so that the chain takes only
//     one of the two (openTokensLocked).
//
// No status, no text and no count of failed reads frees an input. Until then
// the earlier one is kept and sent again at every step.

// fateLocked is what the chain view shows of tx, which the broadcaster did
// not take (why): held, an input is spent by tx itself, so the network has
// it; gone, the transactions whose outputs it spends and a different
// transaction, mined to depth, spent: tx never mines. Neither, when the view
// does not say.
func (s *Station) fateLocked(ctx context.Context, tx *transaction.Transaction, why error) (held bool, gone map[string]bool) {
	sv, ok := s.cfg.Chain.(SpendView)
	if errors.Is(why, ErrNotAnswered) {
		return false, nil
	}
	for _, in := range tx.Inputs {
		if in.SourceTXID == nil {
			continue
		}
		if s.lostTokenLocked(in.SourceTXID.String()) {
			if gone == nil {
				gone = map[string]bool{}
			}
			gone[in.SourceTXID.String()] = true // an output of a settlement that can never be mined
			continue
		}
		if !ok {
			continue
		}
		by, err := sv.SpentBy(ctx, transaction.Outpoint{Txid: *in.SourceTXID, Index: in.SourceTxOutIndex})
		switch {
		case err != nil || by == nil:
		case *by.TxID() == *tx.TxID():
			return true, nil
		case s.atDepthLocked(ctx, by.TxID().String()):
			if gone == nil {
				gone = map[string]bool{}
			}
			gone[in.SourceTXID.String()] = true
		}
	}
	return false, gone
}

// giveUpRefundLocked stops waiting for p's credit refund, which the chain
// has not taken maxReturnWaitBlocks after it was first sent: the settlement
// is announced without it, and the whole credit is owed. The refund may still
// be mined: it stays on the credit's record (CreditRec.Open). While a live
// next leg rests on the leg it is not given up: that leg's base counts on the
// refund.
func (s *Station) giveUpRefundLocked(ctx context.Context, p *pendingTx, why error) bool {
	r := p.Refund
	h, err := s.cfg.Chain.CurrentHeight(ctx)
	if err != nil || h == 0 {
		return false
	}
	if r.TriedHeight == 0 {
		r.TriedHeight = h
	}
	if h < r.TriedHeight+maxReturnWaitBlocks || (!p.Close && s.carriedLocked(p.Leg, h)) {
		return false
	}
	rec := *r
	rec.Open = &OpenRefund{Txid: r.Txid, Raw: r.Raw, RefundSat: r.RefundSat, ChangeSat: r.ChangeSat, Inputs: r.Inputs}
	rec.Raw, rec.Txid, rec.RefundSat, rec.ChangeSat, rec.Inputs = "", "", 0, 0, nil
	rec.OwedSat = rec.DueSat
	rec.Why = fmt.Sprintf("the refund %s was not taken by the chain in %d blocks: %v", r.Txid, maxReturnWaitBlocks, why)
	s.logLocked("credit", "leg %d: the credit refund %s was not taken by the chain in %d blocks (%v); the settlement is announced without it and %d sat is owed back", p.Leg, r.Txid, maxReturnWaitBlocks, why, rec.OwedSat)
	s.forgetLocked(fmt.Sprintf("credit %d %d", p.Leg, p.Seq))
	s.rebaseCreditLocked(p, 0)
	s.setRefundLocked(p, nil)
	s.addCreditLocked(rec)
	return true
}

// creditOutLocked reports whether a transaction that pays credit of leg back
// may still be mined and the payer was not told of it: an owed return, sent
// or not, lapsed or not, or a given up refund. Until it is mined to depth
// (and announced) or dead, no later leg is taken on that leg's net: a leg
// that carried the credit would pay it a second time, with its settlement or
// the close.
func (s *Station) creditOutLocked(leg uint32) bool {
	return s.owedPendingLocked(leg) || slices.ContainsFunc(s.snap.Credits, func(r CreditRec) bool { return r.Leg == leg && r.Open != nil })
}

// creditOutSatLocked is what is on its way back to the payer while no leg is
// active: the net still counts it, and it pays for no service.
func (s *Station) creditOutSatLocked() (sat uint64) {
	if s.payee.ActiveLeg() != 0 {
		return 0
	}
	for _, o := range s.snap.Owed {
		if !o.Announced {
			sat += o.RefundSat
		}
	}
	for _, r := range s.snap.Credits {
		if r.Open != nil && !s.owedPendingLocked(r.Leg) {
			sat += r.Open.RefundSat
		}
	}
	return sat
}

// progressOpenLocked follows the given up refund of the credit r. Mined to
// depth after all, it returned the credit: the net moves down by it and the
// payer is told (refundToldLocked). Dead, it is dropped. Else it is sent
// again while no owed return takes its place, and wait is true when the
// network has it, or may: then no owed return is built.
func (s *Station) progressOpenLocked(ctx context.Context, r *CreditRec) (wait bool) {
	o := r.Open
	if o == nil {
		return false
	}
	raw, err := hex.DecodeString(o.Raw)
	if err != nil {
		return true
	}
	tx, err := transaction.NewTransactionFromBytes(raw)
	if err != nil {
		return true
	}
	if s.atDepthLocked(ctx, o.Txid) {
		if !s.moveNetLocked(r, o.RefundSat) {
			return true
		}
		took := min(o.RefundSat, r.OwedSat)
		r.OwedSat -= took
		r.UnreturnedSat -= min(o.RefundSat-took, r.UnreturnedSat)
		r.Txid, r.RefundSat, r.ChangeSat, r.Inputs, r.Sent = o.Txid, o.RefundSat, o.ChangeSat, o.Inputs, true
		r.Why = joinWhy(r.Why, "mined after all")
		r.Open = nil
		s.logLocked("credit_returned", "leg %d: the credit refund %s, given up before, is mined: %d sat is with the payer's %q key (%d sat still owed)", r.Leg, r.Txid, r.RefundSat, keys.CreditRefundKeyID(s.ch, r.Leg), r.OwedSat)
		s.refundToldLocked(r)
		return false
	}
	held, gone := s.fateLocked(ctx, tx, nil)
	switch {
	case held:
		return true
	case len(gone) > 0:
		s.logLocked("credit", "leg %d: the credit refund %s, given up before, is dead: an input of it is spent", r.Leg, o.Txid)
		r.Open = nil
		_ = s.durableLocked()
		return false
	case r.OwedSat == 0 || s.owedPendingLocked(r.Leg):
		return false
	}
	err = s.broadcastLocked(ctx, tx)
	return chainHolds(err) || errors.Is(err, ErrNotAnswered)
}

// refundToldLocked tells the payer of the credit refund r, mined after
// LEG_SETTLED went out without it: the same LEG_SETTLED again, now naming
// the refund. No later leg is settled meanwhile (creditOutLocked), so it is
// the last one sent.
func (s *Station) refundToldLocked(r *CreditRec) {
	m, err := channel.DecodeLegSettled(s.snap.LastSettled)
	if err == nil && m.Leg == r.Leg && m.Seq == r.Seq && m.RefundSat == 0 {
		if id, err := chainhash.NewHashFromHex(r.Txid); err == nil {
			m.RefundTxid, m.RefundSat = *id, r.RefundSat
			if b, err := m.Encode(); err == nil {
				s.snap.LastSettled = b
			}
		}
	}
	if s.durableLocked() == nil && len(s.snap.LastSettled) > 0 {
		_ = s.sendLocked(channel.TypeLegSettled, s.snap.LastSettled)
	}
}

// openTokensLocked is the tokens the given up refund of r spends, for an owed
// return of the same credit: it spends at least one, so the chain takes only
// one of the two. ok is false when none can be read now.
func (s *Station) openTokensLocked(ctx context.Context, r *CreditRec) (out []settle.WalletInput, in uint64, ok bool) {
	if r.Open == nil {
		return nil, 0, true
	}
	for _, e := range s.snap.Settlements {
		if len(out) >= settle.MaxWalletInputs/2 || !slices.Contains(r.Open.Inputs, e.Txid) {
			continue
		}
		if tx, _ := s.readOutputLocked(ctx, e.Txid, 0); tx != nil {
			out = append(out, s.tokenIn(tx, e.Seq))
			in += tx.Outputs[0].Satoshis
		}
	}
	return out, in, len(out) > 0
}

// creditDeadLocked answers a credit refund that never mines: the chain shows
// the tokens gone spent by another transaction mined to depth (an earlier
// token swept by hand, say). So a refund never holds a settlement back for
// good. The refund is built again without those tokens, every token left out
// so far kept on the record (Tried) so no rebuild tries one again, at most
// maxCreditRebuilds times and one per step (the next step sends it: no
// recursion). The leg's net, what the payee keeps, is moved to match
// (Rebase, journaled) before LEG_SETTLED names the refund: the payee core,
// the state file and the payer agree on it. With no refund left to send the
// credit is recorded as owed back (OwedSat: the owed return sends it later,
// unless a later leg carries it) and the net is the settlement's whole
// cumulative (with nothing settled, the leg's base).
func (s *Station) creditDeadLocked(ctx context.Context, p *pendingTx, gone map[string]bool, why error) bool {
	r := p.Refund
	s.forgetLocked(fmt.Sprintf("credit %d %d", p.Leg, p.Seq))
	s.setRefundLocked(p, nil) // its tokens are free to choose again
	own := s.ownTokenLocked(p)
	skip := map[string]bool{}
	for _, id := range r.Tried {
		skip[id] = true
	}
	for id := range gone {
		if own != nil && id == own.Tx.TxID().String() {
			continue
		}
		skip[id] = true
	}
	tried := make([]string, 0, len(skip))
	for id := range skip {
		tried = append(tried, id)
	}
	sort.Strings(tried)
	if r.Rebuilds < maxCreditRebuilds && len(tried) > len(r.Tried) {
		var ownSat uint64
		have := 0
		if own != nil {
			ownSat, have = own.Tx.Outputs[0].Satoshis, 1
		}
		floor := s.settledFloorLocked()
		if p.Close {
			floor = p.Floor
		}
		c := s.creditFromLocked(ctx, floor, r.DueSat, ownSat, have, skip)
		if c.wait {
			// Which tokens are left cannot be read now: the refused refund
			// stays on file and the next step tries again.
			s.setRefundLocked(p, r)
			s.logOnceLocked(fmt.Sprintf("credit %d %d", p.Leg, p.Seq), "error", "credit refund of leg %d seq %d was refused (%v) and cannot be built again yet", p.Leg, p.Seq, why)
			return false
		}
		tokens := c.extra
		if own != nil {
			tokens = append([]settle.WalletInput{*own}, c.extra...)
		}
		again := s.creditRecLocked(r.Leg, r.Seq, c, tokens)
		again.Tried, again.Rebuilds = tried, r.Rebuilds+1
		if again.Raw != "" {
			s.logLocked("credit", "leg %d: the credit refund %s was refused (%v); built again without the tokens tried: %d sat", p.Leg, r.Txid, why, again.RefundSat)
			s.rebaseCreditLocked(p, again.RefundSat)
			s.setRefundLocked(p, again)
			return false // sent by the next step
		}
		s.logLocked("credit", "leg %d: the credit refund %s was refused (%v); no refund is left to build without the tokens tried", p.Leg, r.Txid, why)
		s.rebaseCreditLocked(p, 0)
		s.noteCreditLocked(again)
		return true
	}
	rec := *r
	rec.Raw, rec.Txid, rec.RefundSat, rec.ChangeSat, rec.Sent, rec.Inputs = "", "", 0, 0, false, nil
	rec.Tried, rec.Rebuilds = tried, r.Rebuilds
	rec.Why = "refused by the chain: " + why.Error()
	rec.OwedSat = rec.DueSat
	s.rebaseCreditLocked(p, 0)
	s.noteCreditLocked(&rec)
	return true
}

// ownTokenLocked is output 0 of p's settlement as a token input, nil when p
// carries no settlement.
func (s *Station) ownTokenLocked(p *pendingTx) *settle.WalletInput {
	if p.Raw == "" {
		return nil
	}
	tx, err := transaction.NewTransactionFromHex(p.Raw)
	if err != nil || len(tx.Outputs) == 0 {
		return nil
	}
	in := s.tokenIn(tx, p.Seq)
	return &in
}

// setRefundLocked sets p's credit refund to r, in p and in its entry on
// file.
func (s *Station) setRefundLocked(p *pendingTx, r *CreditRec) {
	for i, q := range s.snap.Unbroadcast {
		if q.same(*p) {
			s.snap.Unbroadcast[i].Refund = r
		}
	}
	p.Refund = r
}

// rebaseCreditLocked moves the net of p's leg (what the payee keeps, which
// the next leg starts from) to its cumulative less refund, journaled, when
// the refund that goes with it changes before LEG_SETTLED names it. The
// close moves no leg.
func (s *Station) rebaseCreditLocked(p *pendingTx, refund uint64) {
	if p.Close {
		return
	}
	net := p.Cum
	if p.Seq == 0 {
		net = s.baseOfLocked(p.Leg) // p may be on file with a base since changed
	}
	net -= min(refund, net)
	if s.payee.RebaseOver(p.Leg, net) == nil {
		s.journal(op{K: opRebaseOver, Leg: p.Leg, Cum: net})
		return
	}
	if err := s.payee.Rebase(p.Leg, net); err != nil { // a later leg rests on its own commitments
		s.logLocked("error", "leg %d: the credit refund changed to %d sat, the net not moved to %d: %v", p.Leg, refund, net, err)
		return
	}
	s.journal(op{K: opRebase, Leg: p.Leg, Cum: net})
}

// closeCreditLocked is the credit the close returns: what the channel paid
// in all (cum, the close's cumulative, out0 of it to the close token) above
// the final settled floor, the close token excepted when the close is the
// zero-owed one. It spends the close token and, newest first, the
// earlier settlement tokens that carried credit forward, as many as it
// needs. wait: a token could not be read, and the refund is not built yet;
// with force it is built all the same, what it cannot carry owed.
func (s *Station) closeCreditLocked(ctx context.Context, leg uint32, floor, cum, out0 uint64, closeTx *transaction.Transaction, force bool) (r *CreditRec, wait bool, late uint64) {
	// Late owed returns (Snap.LateSat) are settled on top of the floor.
	keep := floor + s.snap.LateSat
	if channel.ZeroOwedClose(settle.SeqClose, cum, cum-out0, keep) {
		keep = min(cum, keep+channel.CloseTokenSat)
	}
	keep = satAdd(keep, s.snap.LostSat) // counted, and never paid
	late = min(s.snap.LateSat, cum-min(floor, cum))
	if cum <= keep {
		s.noteLateLocked(leg, late)
		return nil, false, late
	}
	c := s.creditFromLocked(ctx, floor, cum-keep, out0, 1, nil)
	if c.wait && !force {
		return nil, true, 0
	}
	s.noteLateLocked(leg, late)
	if c.ok && c.refund < c.due {
		s.logLocked("credit", "leg %d: %d sat of credit is due back at the close; the tokens found hold %d sat, %d sat is returned", leg, c.due, c.in, c.refund)
	}
	return s.creditRecLocked(leg, settle.SeqClose, c, append([]settle.WalletInput{s.tokenIn(closeTx, settle.SeqClose)}, c.extra...)), false, late
}

// creditSpentLocked reports whether a credit refund built (and kept) spends
// the token of the settlement txid.
func (s *Station) creditSpentLocked(txid string) bool {
	for _, r := range s.snap.Credits {
		if (r.Txid != "" && slices.Contains(r.Inputs, txid)) || (r.Open != nil && slices.Contains(r.Open.Inputs, txid)) {
			return true
		}
	}
	for _, p := range s.snap.Unbroadcast {
		if p.Refund != nil && p.Refund.Txid != "" && slices.Contains(p.Refund.Inputs, txid) {
			return true
		}
	}
	for _, o := range s.snap.Owed {
		if slices.Contains(o.Inputs, txid) {
			return true
		}
	}
	return false
}
