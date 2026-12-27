package station

import (
	"context"
	"encoding/hex"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/settle"
)

// Prepaid credit, payee side (R308). Commitments are the settled floor plus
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

// credit is what a settlement returns: due above the settled floor, of
// which refund goes to the payer and change stays the payee's.
type credit struct {
	due, refund, change uint64
	ok                  bool // refund is at least dust after the fee
	inputs              int
	// extra are earlier settlement tokens the refund spends besides the
	// settlement's own: the credit a roll carried (R308).
	extra []settle.WalletInput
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
// takes (the smallest at or above the settled floor) and the credit it
// returns from its own token: what it pays above the floor.
func (s *Station) creditChoiceLocked(ctx context.Context, leg uint32) (*channel.Accepted, credit) {
	a := s.payee.SettleChoice(leg, s.settledFloorLocked())
	if a == nil {
		return nil, s.creditOfBaseLocked(ctx, leg)
	}
	return a, s.creditForLocked(ctx, a)
}

// creditOfBaseLocked is the credit a leg frozen with nothing settled on it
// returns: its base above the settled floor, the credit an earlier roll
// carried (a payer gone before it signed on the leg), paid from the earlier
// settlement tokens that hold it.
func (s *Station) creditOfBaseLocked(ctx context.Context, leg uint32) credit {
	floor := s.settledFloorLocked()
	li := s.snap.Legs[leg]
	if li == nil || li.Base <= floor {
		return credit{}
	}
	c := credit{due: li.Base - floor}
	var in uint64
	c.extra, in = s.earlierTokensLocked(ctx, floor, 0, c.due, 0)
	c.inputs = len(c.extra)
	if c.inputs == 0 {
		return c // nothing to spend it from: recorded, not sent
	}
	c.refund, c.change, c.ok = channel.CreditSplit(in, c.due, c.inputs, s.cfg.Policy.CreditFeePerKB)
	if !c.ok {
		c.refund, c.change, c.extra = 0, 0, nil
	}
	return c
}

// creditForLocked is the credit a settlement at a returns: what the channel
// has paid in all, a's cumulative, above the settled floor. Its own token
// pays it, and earlier settlement tokens that carried credit forward when
// its own falls short (a payer gone after a roll).
func (s *Station) creditForLocked(ctx context.Context, a *channel.Accepted) credit {
	floor := s.settledFloorLocked()
	if a == nil || a.Commitment.CumulativeSat <= floor {
		return credit{}
	}
	c := credit{due: a.Commitment.CumulativeSat - floor}
	var in uint64
	c.extra, in = s.earlierTokensLocked(ctx, floor, a.Out0Sat(), c.due, 1)
	c.inputs = 1 + len(c.extra)
	c.refund, c.change, c.ok = channel.CreditSplit(in, c.due, c.inputs, s.cfg.Policy.CreditFeePerKB)
	if !c.ok {
		c.refund, c.change, c.extra = 0, 0, nil
	}
	return c
}

// earlierTokensLocked adds to have inputs holding in sat, newest first, the
// earlier settlement tokens that paid above floor and that no credit refund
// spent yet, until they cover due plus the fee and dust (or the input
// limit). It returns them and the total in.
func (s *Station) earlierTokensLocked(ctx context.Context, floor, in, due uint64, have int) ([]settle.WalletInput, uint64) {
	var out []settle.WalletInput
	st := append([]Settlement(nil), s.snap.Settlements...)
	sort.SliceStable(st, func(i, j int) bool { return st[i].Cumulative > st[j].Cumulative })
	for _, e := range st {
		n := have + len(out)
		fee := channel.CreditFee(n, 2, s.cfg.Policy.CreditFeePerKB)
		if in >= due+fee+channel.DustSat || n >= settle.MaxWalletInputs {
			break
		}
		if e.Seq == settle.SeqClose || e.Out0Sat == 0 || e.Cumulative <= floor || s.creditSpentLocked(e.Txid) {
			continue
		}
		id, err := chainhash.NewHashFromHex(e.Txid)
		if err != nil {
			continue
		}
		beef, err := s.cfg.Chain.AtomicBEEF(ctx, *id)
		if err != nil {
			continue
		}
		_, tx, _, err := transaction.ParseBeef(beef)
		if err != nil || tx == nil || *tx.TxID() != *id || len(tx.Outputs) < 1 {
			continue
		}
		out = append(out, s.tokenIn(tx, e.Seq))
		in += tx.Outputs[0].Satoshis
	}
	return out, in
}

// pendingForLocked completes a, the commitment leg is settled with, as a
// settlement to publish, with the credit refund c when it returns credit.
func (s *Station) pendingForLocked(leg uint32, a *channel.Accepted, reason string, c *credit) (pendingTx, error) {
	tx, err := channel.Complete(a, s.cfg.Deriver)
	if err != nil {
		return pendingTx{}, err
	}
	p := pendingTx{
		Leg: leg, Seq: a.Commitment.Seq, Raw: hex.EncodeToString(tx.Bytes()), Reason: reason,
		Cum: a.Commitment.CumulativeSat, Out0: a.Out0Sat(), Period: s.snap.SeqPeriod[a.Commitment.Seq],
		SummaryHash: hex.EncodeToString(a.Summary.Hash[:]),
	}
	if c != nil && c.due > 0 {
		r := s.creditRecLocked(leg, a.Commitment.Seq, *c, append([]settle.WalletInput{s.tokenIn(tx, a.Commitment.Seq)}, c.extra...))
		if r.Raw != "" {
			p.Refund = r
		} else {
			s.noteCreditLocked(r)
		}
	}
	return p, nil
}

// pendingNothingLocked is the credit refund of leg, frozen with nothing
// settled on it, as an entry to publish (no settlement transaction: Raw is
// empty, Seq 0), or nil when no refund is sent (noted instead).
func (s *Station) pendingNothingLocked(leg uint32, reason string, c *credit) *pendingTx {
	if c == nil || c.due == 0 {
		return nil
	}
	r := s.creditRecLocked(leg, 0, *c, c.extra)
	if r.Raw == "" {
		s.noteCreditLocked(r)
		return nil
	}
	base := uint64(0)
	if li := s.snap.Legs[leg]; li != nil {
		base = li.Base
	}
	return &pendingTx{Leg: leg, Reason: reason, Cum: base, Refund: r}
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
	r := &CreditRec{Leg: leg, Seq: seq, DueSat: c.due, At: fmtTime(s.now())}
	if len(tokens) == 0 {
		r.Why = "no settlement token on file holds it"
		return r
	}
	if !c.ok {
		r.Why = fmt.Sprintf("below %d sat after the fee at %d sat/kB", channel.DustSat, s.cfg.Policy.CreditFeePerKB)
		return r
	}
	lk, err := keys.PayeeLegKeys(s.cfg.Deriver, s.peer, s.ch, leg)
	if err != nil {
		r.Why = err.Error()
		return r
	}
	cr := channel.CreditRefund{Tokens: tokens, PayerKey: lk.PayerRefund, RefundSat: c.refund, ChangeSat: c.change}
	if c.change > 0 {
		if cr.ChangeKey, err = s.cfg.Deriver.DerivePublicKey(keys.CreditKeyID(s.ch, leg), keys.Other(s.peer), true); err != nil {
			r.Why = err.Error()
			return r
		}
	}
	tx, err := channel.BuildCreditRefund(s.cfg.Deriver, cr)
	if err != nil {
		r.Why = err.Error()
		return r
	}
	r.RefundSat, r.ChangeSat, r.Txid, r.Raw = c.refund, c.change, tx.TxID().String(), hex.EncodeToString(tx.Bytes())
	for _, t := range tokens {
		r.Inputs = append(r.Inputs, t.Tx.TxID().String())
	}
	return r
}

// noteCreditLocked records a credit that is not sent (below dust, or the
// refund could not be built) and says so.
func (s *Station) noteCreditLocked(r *CreditRec) {
	if r == nil || r.DueSat == 0 || r.Raw != "" {
		return
	}
	s.snap.Credits = append(s.snap.Credits, *r)
	s.logLocked("credit_unsent", "leg %d: %d sat of unused prepaid credit above the settled floor is not returned on chain (%s); it is recorded here", r.Leg, r.DueSat, r.Why)
}

// sendCreditLocked broadcasts p's credit refund after its settlement and
// reports whether the chain has it.
func (s *Station) sendCreditLocked(ctx context.Context, p *pendingTx) bool {
	r := p.Refund
	if r == nil || r.Raw == "" || r.Sent {
		return true
	}
	raw, err := hex.DecodeString(r.Raw)
	if err != nil {
		return false
	}
	tx, err := transaction.NewTransactionFromBytes(raw)
	if err != nil {
		return false
	}
	err = s.broadcastLocked(ctx, tx)
	if err != nil && !chainHolds(err) && !strings.Contains(err.Error(), labchain.ErrKnown.Error()) {
		if chainRefuses(err) {
			return s.creditRefusedLocked(ctx, p, tx, err)
		}
		s.logOnceLocked(fmt.Sprintf("credit %d %d", p.Leg, p.Seq), "error", "credit refund of leg %d seq %d (%d sat) failed, kept for retry: %v", p.Leg, p.Seq, r.RefundSat, err)
		return false
	}
	s.forgetLocked(fmt.Sprintf("credit %d %d", p.Leg, p.Seq))
	r.Sent = true
	return true
}

// creditRefusedLocked answers the chain's definite refusal of p's credit
// refund tx (an input spent elsewhere: an earlier token swept by hand, say),
// so a refund never holds a settlement back for good. A refund that also
// spends earlier tokens is built again from the settlement's own token
// alone and sent; otherwise the credit is recorded as not returned, the
// settlement stands at its whole cumulative, and the next leg's base with
// it.
func (s *Station) creditRefusedLocked(ctx context.Context, p *pendingTx, refused *transaction.Transaction, why error) bool {
	r := p.Refund
	s.forgetLocked(fmt.Sprintf("credit %d %d", p.Leg, p.Seq))
	settled, err := hex.DecodeString(p.Raw)
	var stx *transaction.Transaction
	if err == nil {
		stx, err = transaction.NewTransactionFromBytes(settled)
	}
	if len(refused.Inputs) > 1 && err == nil && len(stx.Outputs) > 0 {
		own := s.tokenIn(stx, p.Seq)
		c := credit{due: r.DueSat, inputs: 1}
		c.refund, c.change, c.ok = channel.CreditSplit(own.Tx.Outputs[0].Satoshis, c.due, 1, s.cfg.Policy.CreditFeePerKB)
		if again := s.creditRecLocked(r.Leg, r.Seq, c, []settle.WalletInput{own}); again.Raw != "" {
			s.logLocked("credit", "leg %d: the credit refund %s was refused (%v); built again from the settlement's own token: %d sat", p.Leg, r.Txid, why, again.RefundSat)
			p.Refund = again
			return s.sendCreditLocked(ctx, p)
		}
	}
	rec := *r
	rec.Raw, rec.Txid, rec.RefundSat, rec.ChangeSat, rec.Sent = "", "", 0, 0, false
	rec.Why = "refused by the chain: " + why.Error()
	p.Refund = nil
	if !p.Close {
		if err := s.payee.Rebase(p.Leg, p.Cum); err != nil {
			s.logLocked("error", "leg %d: credit refund refused, base kept at the net: %v", p.Leg, err)
		} else {
			s.journal(op{K: opRebase, Leg: p.Leg, Cum: p.Cum})
		}
	}
	s.noteCreditLocked(&rec)
	return true
}

// closeCreditLocked is the credit the close returns: what the channel paid
// in all (the close's cumulative) above the final settled floor, the close
// token excepted when the close is the zero-owed one (R277). It spends the
// close token and, newest first, the earlier settlement tokens that carried
// credit forward, as many as it needs.
func (s *Station) closeCreditLocked(ctx context.Context, best *channel.Accepted, closeTx *transaction.Transaction) *CreditRec {
	floor := best.Summary.FloorSat
	cum := best.Commitment.CumulativeSat
	base := cum - best.Out0Sat()
	keep := floor
	if channel.ZeroOwedClose(settle.SeqClose, cum, base, floor) {
		keep = min(cum, floor+channel.CloseTokenSat)
	}
	if cum <= keep {
		return nil
	}
	due := cum - keep
	extra, in := s.earlierTokensLocked(ctx, floor, best.Out0Sat(), due, 1)
	tokens := append([]settle.WalletInput{s.tokenIn(closeTx, settle.SeqClose)}, extra...)
	c := credit{due: due, inputs: len(tokens)}
	c.refund, c.change, c.ok = channel.CreditSplit(in, due, len(tokens), s.cfg.Policy.CreditFeePerKB)
	if c.ok && c.refund < due {
		s.logLocked("credit", "leg %d: %d sat of credit is due back at the close; the tokens found hold %d sat, %d sat is returned", best.Commitment.Leg, due, in, c.refund)
	}
	return s.creditRecLocked(best.Commitment.Leg, settle.SeqClose, c, tokens)
}

// creditSpentLocked reports whether a credit refund built (and kept) spends
// the token of the settlement txid.
func (s *Station) creditSpentLocked(txid string) bool {
	for _, r := range s.snap.Credits {
		if r.Txid != "" && slices.Contains(r.Inputs, txid) {
			return true
		}
	}
	for _, p := range s.snap.Unbroadcast {
		if p.Refund != nil && p.Refund.Txid != "" && slices.Contains(p.Refund.Inputs, txid) {
			return true
		}
	}
	return false
}
