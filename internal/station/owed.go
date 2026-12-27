package station

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strconv"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/settle"
)

// Owed credit (R308: no credit is ever kept for good). A settlement that
// could not return all its credit (no token left to return it from, a
// token unreadable at the last block, a refund the chain refused until the
// rebuilds ran out, a close that could wait no longer, a refund below dust
// after its fee) records the rest as owed (CreditRec.OwedSat). A later leg
// that carries it as its base reckons it with its own settlement or the
// close (reckonOwedLocked). Otherwise, closed channel included, the payee
// returns it on its own, in as many returns as it takes:
//
//   - each return is numbered on its leg (n from 1) and pays the payer's
//     "<channel_id> credit-owed <leg> <n>" key, which nothing else pays, so
//     its inputs may be any coin of the payee's: settlement tokens first,
//     then its own credit change, then a wallet coin (Config.Wallet) for
//     what is short; the payee pays the fee;
//   - it is put on file, then broadcast every step until the chain has it
//     to the contract's confirmation depth (an evicted return goes back in;
//     one the chain refuses is dropped and built again without the inputs
//     the chain shows spent elsewhere);
//   - only then is the leg's net (what the payee kept, the base a later leg
//     would start from) moved down by it, journaled, and CREDIT_RETURNED
//     sent, and again on every new connection. The payer verifies it on its
//     own chain and moves its net down by the same amount.
//
// While a return of a leg is built and not announced the payee
// counter-signs no CHANNEL_OPEN of the next leg: that leg's base would move
// under it. Credit owed below dust is recorded, not returned (DustSat).
// Only an operator writes owed credit off (WriteOffOwed: UnreturnedSat).

// stepOwedLocked is the payee's owed-credit work, every step.
func (s *Station) stepOwedLocked(ctx context.Context) {
	if s.role != contract.RolePayee || !s.onFileLocked() {
		return
	}
	for i := 0; i < len(s.snap.Owed); {
		if s.snap.Owed[i].Announced || !s.progressOwedLocked(ctx, i) {
			i++
		}
	}
	h, _ := s.cfg.Chain.CurrentHeight(ctx)
	for i := range s.snap.Credits {
		r := &s.snap.Credits[i]
		if r.OwedSat == 0 || s.owedInFlightLocked(r.Leg) || s.carriedLocked(r.Leg, h) {
			continue // nothing owed, on its way, or carried by a later leg
		}
		s.returnOwedLocked(ctx, i)
	}
}

// owedInFlightLocked reports whether an owed return of leg is built and not
// yet announced.
func (s *Station) owedInFlightLocked(leg uint32) bool {
	for _, o := range s.snap.Owed {
		if o.Leg == leg && !o.Announced {
			return true
		}
	}
	return false
}

// carriedLocked reports whether a later leg carries leg's net as its base:
// one counter-signed and not dead (an acked leg past its refund lock time is
// never funded: the payee takes no funding evidence for it).
func (s *Station) carriedLocked(leg uint32, h uint32) bool {
	next := s.snap.Legs[leg+1]
	if next == nil {
		return false
	}
	return next.State != "acked" || h == 0 || h < next.RefundLockTime
}

// nextOwedNLocked numbers the next owed return of leg.
func (s *Station) nextOwedNLocked(leg uint32) uint32 {
	var n uint32
	for _, r := range s.snap.Credits {
		if r.Leg == leg {
			n = max(n, r.OwedN)
		}
	}
	for _, o := range s.snap.Owed {
		if o.Leg == leg {
			n = max(n, o.N)
		}
	}
	return n + 1
}

// returnOwedLocked builds an owed return of Credits[i] and sends it.
func (s *Station) returnOwedLocked(ctx context.Context, i int) {
	r := &s.snap.Credits[i]
	site := fmt.Sprintf("owed %d", r.Leg)
	owed := r.OwedSat
	if owed < channel.DustSat {
		r.DustSat += owed
		r.Why = joinWhy(r.Why, fmt.Sprintf("%d sat owed is below dust (%d sat): recorded, not returned", owed, channel.DustSat))
		s.logLocked("credit_unsent", "leg %d: %d sat of credit owed back is below dust (%d sat): recorded here, not returned", r.Leg, owed, channel.DustSat)
		r.OwedSat = 0
		return
	}
	perKB := s.cfg.Policy.CreditFeePerKB
	skip := map[string]bool{}
	for _, id := range r.OwedTried {
		skip[id] = true
	}
	target := owed + channel.ReturnFee(4, 2, 2, perKB) + channel.DustSat
	tokens, in := s.owedTokensLocked(ctx, target, skip)
	coins, cin := s.owedChangeLocked(ctx, target-min(target, in), skip)
	in += cin
	var wallet []settle.WalletInput
	if r.OwedCoin != nil {
		o, err := r.OwedCoin.params()
		if err != nil {
			s.logOnceLocked(site, "error", "leg %d: the wallet coin on file for the owed credit is unreadable: %v", r.Leg, err)
			return
		}
		wallet = o.Inputs
	} else if fee := channel.ReturnFee(len(tokens), len(coins)+1, 2, perKB); in < owed+fee+channel.DustSat {
		switch {
		case s.cfg.Wallet == nil:
		case r.OwedCoins >= maxCreditRebuilds:
			s.logOnceLocked(site+" wallet", "credit", "leg %d: the wallet was asked %d times for the owed credit; it is not asked again (the operator writes the credit off, or looks into the refusals)", r.Leg, r.OwedCoins)
		default:
			ask := owed + fee + channel.DustSat - in
			ins, _, err := s.cfg.Wallet.Inputs(ctx, ask)
			if err != nil {
				s.logOnceLocked(site+" wallet", "error", "leg %d: the wallet did not fund %d sat of the owed credit return: %v", r.Leg, ask, err)
				break
			}
			r.OwedCoin, r.OwedCoins = openRecOf(channel.OpenParams{Inputs: ins}), r.OwedCoins+1
			s.rememberLocked(r.OwedCoin)
			s.logLocked("wallet_coin", "leg %d: the wallet handed over %d sat for the owed credit return (key id %q)", r.Leg, ask, coinKeyID(ins))
			if err := s.durableLocked(); err != nil {
				return // the coin is on file before anything spends it
			}
			wallet = ins
		}
	}
	for _, w := range wallet {
		if int(w.Vout) < len(w.Tx.Outputs) {
			in += w.Tx.Outputs[w.Vout].Satoshis
		}
	}
	allCoins := append(append([]settle.WalletInput(nil), wallet...), coins...)
	nt, nc := len(tokens), len(allCoins)
	if nt+nc == 0 {
		s.logOnceLocked(site, "credit", "leg %d: %d sat of credit owed back waits: no token, credit change or wallet coin is there to return it from", r.Leg, owed)
		return
	}
	var refund, change uint64
	fee1, fee2 := channel.ReturnFee(nt, nc, 1, perKB), channel.ReturnFee(nt, nc, 2, perKB)
	switch {
	case in >= owed+fee2+channel.DustSat:
		refund, change = owed, in-owed-fee2
	case in >= owed+fee1:
		refund = owed
	case in > fee1:
		// A part now, the rest by a later return: never a rest below dust.
		refund = in - fee1
		if owed-refund < channel.DustSat {
			refund = owed - min(owed, channel.DustSat)
		}
	}
	if refund < channel.DustSat {
		s.logOnceLocked(site, "credit", "leg %d: %d sat of credit owed back waits: the inputs found hold %d sat, not enough above the fee", r.Leg, owed, in)
		return
	}
	n := s.nextOwedNLocked(r.Leg)
	tx, err := s.buildOwedLocked(r.Leg, n, refund, change, tokens, allCoins)
	if err != nil {
		s.logOnceLocked(site, "error", "leg %d: owed credit return not built: %v", r.Leg, err)
		return
	}
	s.forgetLocked(site)
	r.OwedN = n
	o := OwedReturn{
		Leg: r.Leg, N: n, RefundSat: refund, ChangeSat: change, Txid: tx.TxID().String(), Raw: hex.EncodeToString(tx.Bytes()),
		At: fmtTime(s.now()), Rec: i,
	}
	for _, t := range tokens {
		o.Inputs = append(o.Inputs, t.Tx.TxID().String())
	}
	for _, c := range allCoins {
		o.Coins = append(o.Coins, c.Tx.TxID().String()+":"+strconv.FormatUint(uint64(c.Vout), 10))
	}
	s.snap.Owed = append(s.snap.Owed, o)
	s.logLocked("credit", "leg %d: owed credit return %d built: %d sat of the %d sat owed back to the payer's %q key, txid %s (%d tokens, %d coins)", o.Leg, n, refund, owed, keys.CreditOwedKeyID(s.ch, o.Leg, n), o.Txid, nt, nc)
	if err := s.durableLocked(); err != nil {
		return // sent by the next step once on file
	}
	s.progressOwedLocked(ctx, len(s.snap.Owed)-1)
}

// buildOwedLocked builds and signs owed return n of leg.
func (s *Station) buildOwedLocked(leg, n uint32, refund, change uint64, tokens, coins []settle.WalletInput) (*transaction.Transaction, error) {
	pay, err := keys.PayerOwedKeyByPayee(s.cfg.Deriver, s.peer, s.ch, leg, n)
	if err != nil {
		return nil, err
	}
	cr := channel.CreditRefund{Coins: coins, Tokens: tokens, PayerKey: pay, RefundSat: refund, ChangeSat: change}
	if change > 0 {
		if cr.ChangeKey, err = s.cfg.Deriver.DerivePublicKey(keys.CreditOwedChangeKeyID(s.ch, leg, n), keys.Other(s.peer), true); err != nil {
			return nil, err
		}
	}
	return channel.BuildCreditRefund(s.cfg.Deriver, cr)
}

// readOutputLocked reads output vout of txid from the chain: nil when it
// cannot be read or the chain shows it spent.
func (s *Station) readOutputLocked(ctx context.Context, txid string, vout uint32) *transaction.Transaction {
	id, err := chainhash.NewHashFromHex(txid)
	if err != nil {
		return nil
	}
	beef, err := s.cfg.Chain.AtomicBEEF(ctx, *id)
	if err != nil {
		s.logOnceLocked("owed input "+txid, "error", "output %d of %s could not be read for an owed credit return: %v", vout, txid, err)
		return nil
	}
	_, tx, _, err := transaction.ParseBeef(beef)
	if err != nil || tx == nil || *tx.TxID() != *id || int(vout) >= len(tx.Outputs) {
		return nil
	}
	if sv, ok := s.cfg.Chain.(SpendView); ok {
		by, err := sv.SpentBy(ctx, transaction.Outpoint{Txid: *id, Index: vout})
		if err != nil || by != nil {
			return nil
		}
	}
	s.forgetLocked("owed input " + txid)
	return tx
}

// owedTokensLocked is settlement tokens of the channel an owed return may
// spend, newest first, until they hold need: above the settled floor (they
// hold the credit) or the close's, spent by no credit refund or return of
// ours, none of skip, unspent on chain.
func (s *Station) owedTokensLocked(ctx context.Context, need uint64, skip map[string]bool) (out []settle.WalletInput, in uint64) {
	floor := s.settledFloorLocked()
	st := append([]Settlement(nil), s.snap.Settlements...)
	sort.SliceStable(st, func(i, j int) bool { return st[i].Cumulative > st[j].Cumulative })
	for _, e := range st {
		if in >= need || len(out) >= settle.MaxWalletInputs/2 {
			break
		}
		if e.Out0Sat == 0 || skip[e.Txid] || s.creditSpentLocked(e.Txid) || (e.Seq != settle.SeqClose && e.Cumulative <= floor) {
			continue
		}
		tx := s.readOutputLocked(ctx, e.Txid, 0)
		if tx == nil {
			continue
		}
		out = append(out, s.tokenIn(tx, e.Seq))
		in += tx.Outputs[0].Satoshis
	}
	return out, in
}

// owedChangeLocked is the payee's own credit change (output 1 of its credit
// refunds and announced owed returns) an owed return may spend, until it
// holds need.
func (s *Station) owedChangeLocked(ctx context.Context, need uint64, skip map[string]bool) (out []settle.WalletInput, in uint64) {
	type cand struct {
		txid, keyID string
	}
	var cs []cand
	for _, r := range s.snap.Credits {
		if r.Sent && r.Txid != "" && r.ChangeSat > 0 {
			cs = append(cs, cand{r.Txid, keys.CreditKeyID(s.ch, r.Leg)})
		}
	}
	for _, o := range s.snap.Owed {
		if o.Announced && o.ChangeSat > 0 {
			cs = append(cs, cand{o.Txid, keys.CreditOwedChangeKeyID(s.ch, o.Leg, o.N)})
		}
	}
	for _, c := range cs {
		if in >= need || len(out) >= settle.MaxWalletInputs/4 {
			break
		}
		if skip[c.txid] || s.coinSpentLocked(c.txid+":1") {
			continue
		}
		tx := s.readOutputLocked(ctx, c.txid, 1)
		if tx == nil {
			continue
		}
		out = append(out, settle.WalletInput{Tx: tx, Vout: 1, KeyID: c.keyID, Counterparty: keys.Other(s.peer)})
		in += tx.Outputs[1].Satoshis
	}
	return out, in
}

// coinSpentLocked reports whether an owed return on file spends the coin
// op ("txid:vout").
func (s *Station) coinSpentLocked(op string) bool {
	for _, o := range s.snap.Owed {
		if slices.Contains(o.Coins, op) {
			return true
		}
	}
	return false
}

// atDepthLocked reports whether the chain has txid to the contract's
// confirmation depth, SPV-verified.
func (s *Station) atDepthLocked(ctx context.Context, txid string) bool {
	id, err := chainhash.NewHashFromHex(txid)
	if err != nil {
		return false
	}
	beef, err := s.cfg.Chain.AtomicBEEF(ctx, *id)
	if err != nil {
		return false
	}
	_, err = settle.VerifyAtomicBEEF(ctx, beef, id, s.recTrackerLocked(), uint32(s.c.Settlement.ConfirmationDepth))
	return err == nil
}

// progressOwedLocked moves the owed return Owed[i] on: announced once the
// chain has it to depth, else broadcast (again: an evicted return goes back
// in). It reports whether the chain refused it for good and it was dropped.
func (s *Station) progressOwedLocked(ctx context.Context, i int) bool {
	o := &s.snap.Owed[i]
	if o.Sent && s.atDepthLocked(ctx, o.Txid) {
		s.announceOwedLocked(i)
		return false
	}
	raw, err := hex.DecodeString(o.Raw)
	if err != nil {
		return false
	}
	tx, err := transaction.NewTransactionFromBytes(raw)
	if err != nil {
		return false
	}
	site := fmt.Sprintf("owed send %d %d", o.Leg, o.N)
	if err := s.broadcastLocked(ctx, tx); err != nil && !chainHolds(err) {
		_, known := s.cfg.Chain.AtomicBEEF(ctx, *tx.TxID())
		if chainRefuses(err) && known != nil {
			s.owedRefusedLocked(ctx, i, tx, err)
			return true
		}
		s.logOnceLocked(site, "error", "owed credit return %d of leg %d (%d sat) not taken by the chain, kept and sent again: %v", o.N, o.Leg, o.RefundSat, err)
		return false
	}
	s.forgetLocked(site)
	if !o.Sent {
		o.Sent = true
		o.SentHeight, _ = s.cfg.Chain.CurrentHeight(ctx)
		s.logLocked("credit_return_sent", "leg %d: owed credit return %d (%d sat) is with the chain, txid %s; announced once mined to depth %d", o.Leg, o.N, o.RefundSat, o.Txid, s.c.Settlement.ConfirmationDepth)
	}
	if s.atDepthLocked(ctx, o.Txid) {
		s.announceOwedLocked(i)
	}
	return false
}

// owedRefusedLocked answers the chain's definite refusal of Owed[i]: it is
// dropped (the net never moved for it), and the inputs the chain shows
// spent elsewhere (all of them, with no view of spends) are left out of the
// next return; a wallet coin among them is given up.
func (s *Station) owedRefusedLocked(ctx context.Context, i int, refused *transaction.Transaction, why error) {
	o := s.snap.Owed[i]
	s.snap.Owed = append(s.snap.Owed[:i:i], s.snap.Owed[i+1:]...)
	s.logLocked("credit", "leg %d: owed credit return %d (%s) was refused by the chain (%v); it is built again without the inputs found spent", o.Leg, o.N, o.Txid, why)
	if o.Rec < 0 || o.Rec >= len(s.snap.Credits) {
		return
	}
	r := &s.snap.Credits[o.Rec]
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
	if r.OwedCoin != nil {
		if c, err := r.OwedCoin.params(); err == nil && len(c.Inputs) > 0 && skip[c.Inputs[0].Tx.TxID().String()] {
			r.OwedCoin = nil
		}
	}
	_ = s.durableLocked()
}

// announceOwedLocked takes the owed return Owed[i], on chain to depth: the
// leg's net moves down by it (journaled), the credit owed is that much
// less, and CREDIT_RETURNED goes to the payer.
func (s *Station) announceOwedLocked(i int) {
	o := &s.snap.Owed[i]
	if o.Rec < 0 || o.Rec >= len(s.snap.Credits) {
		return
	}
	r := &s.snap.Credits[o.Rec]
	if !s.moveNetLocked(r, o.RefundSat) {
		return
	}
	r.OwedSat -= min(o.RefundSat, r.OwedSat)
	if r.OwedCoin != nil {
		if c, err := r.OwedCoin.params(); err == nil && len(c.Inputs) > 0 &&
			slices.Contains(o.Coins, c.Inputs[0].Tx.TxID().String()+":"+strconv.FormatUint(uint64(c.Inputs[0].Vout), 10)) {
			r.OwedCoin = nil // spent by this return
		}
	}
	o.Announced, o.Raw = true, ""
	s.logLocked("credit_returned", "leg %d: owed credit return %d, %d sat to the payer's %q key, txid %s, is mined to depth %d; the leg ends that much lower (%d sat still owed)", o.Leg, o.N, o.RefundSat, keys.CreditOwedKeyID(s.ch, o.Leg, o.N), o.Txid, s.c.Settlement.ConfirmationDepth, r.OwedSat)
	_ = s.durableLocked()
	s.sendReturnedLocked(*o)
}

// moveNetLocked moves the net of r's leg (what the payee kept, the base a
// later leg would start from) down by sat, in the core (journaled) and the
// state file. The close's leg moves in the state file only.
func (s *Station) moveNetLocked(r *CreditRec, sat uint64) bool {
	li := s.snap.Legs[r.Leg]
	if li == nil {
		return false
	}
	net := li.BaseAfter - min(sat, li.BaseAfter)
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

// sendReturnedLocked sends CREDIT_RETURNED for the announced return o.
func (s *Station) sendReturnedLocked(o OwedReturn) {
	id, err := chainhash.NewHashFromHex(o.Txid)
	if err != nil {
		return
	}
	if b, err := (&channel.CreditReturned{Leg: o.Leg, N: o.N, RefundTxid: *id, RefundSat: o.RefundSat}).Encode(); err == nil {
		_ = s.sendLocked(channel.TypeCreditReturned, b)
	}
}

// WriteOffOwed is the operator's choice to stop returning the credit owed
// back on leg (bflow-claim -write-off-owed): it is recorded as not returned
// (UnreturnedSat, an audit finding) with why, and its tokens are released.
// Refused while a return of the leg is on its way. It returns the amount
// written off.
func (s *Station) WriteOffOwed(leg uint32, why string) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.finishLocked()
	if s.role != contract.RolePayee {
		return 0, fmt.Errorf("%w: only a payee owes credit back", ErrPolicy)
	}
	if why == "" {
		return 0, fmt.Errorf("%w: a write-off needs a reason", ErrPolicy)
	}
	if s.owedInFlightLocked(leg) {
		return 0, fmt.Errorf("%w: an owed credit return of leg %d is on its way; let it be mined first", ErrPolicy, leg)
	}
	var total uint64
	for i := range s.snap.Credits {
		r := &s.snap.Credits[i]
		if r.Leg != leg || r.OwedSat == 0 {
			continue
		}
		total += r.OwedSat
		r.UnreturnedSat += r.OwedSat
		r.Why = joinWhy(r.Why, fmt.Sprintf("%d sat written off by the operator: %s", r.OwedSat, why))
		r.OwedSat = 0
	}
	if total == 0 {
		return 0, fmt.Errorf("%w: no credit is owed back on leg %d", ErrPolicy, leg)
	}
	s.logLocked("credit_written_off", "leg %d: %d sat of credit owed back written off by the operator (%s); it is not returned", leg, total, why)
	if err := s.durableLocked(); err != nil {
		return 0, err
	}
	return total, nil
}

func joinWhy(a, b string) string {
	if a == "" {
		return b
	}
	return a + "; " + b
}

// --- payer ---

// onCreditReturnedLocked takes CREDIT_RETURNED: once its transaction is on
// the payer's chain to depth it is verified (channel.Payer.CreditReturned)
// and the leg ends that much lower; until then it waits (PendingReturned),
// at most maxReturnWaitBlocks, and no commitment is signed meanwhile on the
// next leg when it holds none yet (its base may move).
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
			s.pendReturnedLocked(ctx, body)
			return
		}
		s.unpendReturnedLocked(body)
		s.logOnceLocked("credit returned "+m.RefundTxid.String(), "credit_return_refused", "leg %d: CREDIT_RETURNED %s names a leg not settled", m.Leg, m.RefundTxid)
		return
	}
	beef, err := s.cfg.Chain.AtomicBEEF(ctx, m.RefundTxid)
	if err != nil {
		s.pendReturnedLocked(ctx, body)
		return
	}
	rt := s.recTrackerLocked()
	if err := s.payer.CreditReturned(ctx, m, beef, rt); err != nil {
		if settle.Retryable(err) {
			s.pendReturnedLocked(ctx, body)
			return
		}
		s.unpendReturnedLocked(body)
		s.snap.Results["credit_return_refused"]++
		s.logOnceLocked("credit returned "+m.RefundTxid.String(), "credit_return_refused", "leg %d: CREDIT_RETURNED %s refused: %v", m.Leg, m.RefundTxid, err)
		return
	}
	s.journal(op{K: opCreditReturned, A: append(json.RawMessage(nil), body...), Y: hex.EncodeToString(beef), P: rt.proof()})
	s.unpendReturnedLocked(body)
	s.creditReturnedLocked(m)
}

// creditReturnedLocked records a verified CREDIT_RETURNED in the payer's
// state: the leg's net and the next leg's base lower, the shortfall less.
// A return above the shortfall this payer recorded is taken (it pays the
// payer's own key) and logged as evidence.
func (s *Station) creditReturnedLocked(m *channel.CreditReturned) {
	li := s.snap.Legs[m.Leg]
	old := li.BaseAfter
	li.BaseAfter -= min(m.RefundSat, li.BaseAfter)
	if m.RefundSat > li.ShortSat {
		s.logLocked("credit_return_above_short", "leg %d: the payee returned %d sat, %d above the shortfall this payer recorded (%d): taken, kept as evidence", m.Leg, m.RefundSat, m.RefundSat-li.ShortSat, li.ShortSat)
	}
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
		Leg: m.Leg, RefundSat: m.RefundSat, Txid: m.RefundTxid.String(), Sent: true, Why: fmt.Sprintf("owed credit returned (%d)", m.N), At: fmtTime(s.now()),
	})
	s.logLocked("credit_returned", "leg %d: the payee returned %d sat of credit it owed, txid %s, to the payer's %q key: SPV verified to depth %d", m.Leg, m.RefundSat, m.RefundTxid, keys.CreditOwedKeyID(s.ch, m.Leg, m.N), s.c.Settlement.ConfirmationDepth)
}

// returnHoldsLocked reports whether a CREDIT_RETURNED waiting for the chain
// holds the payer's commitments: its leg has a next leg the payer signed
// nothing on yet, whose base it will move.
func (s *Station) returnHoldsLocked() bool {
	for _, p := range s.snap.PendingReturned {
		m, err := channel.DecodeCreditReturned(p.Body)
		if err != nil {
			continue
		}
		if s.snap.Legs[m.Leg+1] != nil && !s.payer.SignedOn(m.Leg+1) {
			return true
		}
	}
	return false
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

func (s *Station) pendReturnedLocked(ctx context.Context, body []byte) {
	for _, p := range s.snap.PendingReturned {
		if string(p.Body) == string(body) {
			return
		}
	}
	h, _ := s.cfg.Chain.CurrentHeight(ctx)
	s.snap.PendingReturned = append(s.snap.PendingReturned, pendingReturn{Body: append(json.RawMessage(nil), body...), Height: h})
}

func (s *Station) unpendReturnedLocked(body []byte) {
	kept := s.snap.PendingReturned[:0]
	for _, p := range s.snap.PendingReturned {
		if string(p.Body) != string(body) {
			kept = append(kept, p)
		}
	}
	s.snap.PendingReturned = kept
}

// stepReturnedLocked retries the CREDIT_RETURNED that wait for the chain,
// and drops one held maxReturnWaitBlocks blocks (evicted, or refused: the
// payee sends it again on the next connection, and it is taken then if the
// chain has it).
func (s *Station) stepReturnedLocked(ctx context.Context) {
	h, _ := s.cfg.Chain.CurrentHeight(ctx)
	for _, p := range append([]pendingReturn(nil), s.snap.PendingReturned...) {
		if h != 0 && p.Height != 0 && h >= p.Height+maxReturnWaitBlocks {
			s.unpendReturnedLocked(p.Body)
			if m, err := channel.DecodeCreditReturned(p.Body); err == nil {
				s.logLocked("credit_return_dropped", "leg %d: CREDIT_RETURNED %s not proven on chain in %d blocks; dropped (the payee names it again on the next connection)", m.Leg, m.RefundTxid, maxReturnWaitBlocks)
			}
			continue
		}
		s.onCreditReturnedLocked(ctx, p.Body)
	}
}
