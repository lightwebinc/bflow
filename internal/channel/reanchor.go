package channel

import (
	"bytes"
	"context"
	"fmt"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/settle"
)

// Cooperative re-anchor (docs/protocol.md "Cooperative re-anchor"). A
// settlement of leg k's commitment whose output 1 is leg k+1's 2-of-2, so the
// channel continues on the coin it already holds:
//
//  1. the payer names the commitment (REANCHOR_PROPOSE); the payee signs
//     the settlement first and returns its signature (REANCHOR_SIGNED).
//     From its signature on, the payee counts nothing more on leg k.
//  2. the payer signs, completing the settlement: its txid, and so leg
//     k+1's outpoint, is fixed. The payer keeps the completed settlement
//     to itself. (It could broadcast it from here on; before step 3 is
//     answered it would hold no refund of output 1.)
//  3. the payer sends the unsigned refund of output 1 with its signature
//     (CHANNEL_OPEN, reanchor_of = k); the payee counter-signs it
//     (CHANNEL_OPEN_ACK). The payee never counter-signs a second refund of
//     an output, whatever became of the first leg on it (Payee.acked).
//  4. only then does the payer release its signature on the settlement
//     (ReleaseReanchor, REANCHOR_COMPLETE). A station broadcasts the
//     completed settlement itself before it sends that message. The payee
//     completes and broadcasts it too, and commitments continue on leg k+1
//     at once.
//
// Either side gives an unfinished re-anchor up (AbandonReanchor): the payee
// then settles leg k with the commitment it holds, as it would without a
// re-anchor, and the payer funds its next leg with new coin. A payee that
// finds the re-anchor on chain instead reads the payer's signature there
// (ReanchorOnChain).
//
// What the order does not cover: the payee can sign its half again, which
// gives the settlement another txid and leaves the payer's refund of output
// 2 pointing at nothing. The payer's remaining deposit then moves only with
// the payee's signature: a hostage position (and every commitment the payee
// holds on leg k+1 is void with it). A payer that sees that refuses the
// settlement (LegSettled) and signs nothing more; a station bounds what a
// re-anchor carries and broadcasts first (docs/protocol.md, "What a
// re-anchor puts at risk").

// Lane message types of the re-anchor (names are not frozen).
const (
	TypeReanchorPropose  = "REANCHOR_PROPOSE"
	TypeReanchorSigned   = "REANCHOR_SIGNED"
	TypeReanchorComplete = "REANCHOR_COMPLETE"
	TypeReanchorRefused  = "REANCHOR_REFUSED"
)

// ReasonReanchorAboveCap is REANCHOR_REFUSED's reason for a re-anchor that
// would carry more than the contract's reanchor_cap_bp of the leg's
// deposit into the next leg.
const ReasonReanchorAboveCap = "reanchor_above_cap"

// ReanchorCapSat is the most a re-anchor of a leg with deposit sat may
// carry into the next leg under a cap of bp basis points.
func ReanchorCapSat(deposit, bp uint64) uint64 {
	if bp >= 10_000 {
		return deposit
	}
	// deposit is at most the money supply, so this does not overflow.
	return deposit/10_000*bp + deposit%10_000*bp/10_000
}

// ReanchorRefused is REANCHOR_REFUSED (payee to payer): the payee does not
// sign the re-anchor of leg at seq, for reason. The payer settles the leg
// and funds the next one with new coin.
type ReanchorRefused struct {
	Leg    uint32
	Seq    uint32
	Reason string
}

// ReanchorPropose is REANCHOR_PROPOSE (payer to payee): settle leg by its
// commitment seq, and carry the rest of the deposit into leg+1.
type ReanchorPropose struct {
	Leg uint32
	Seq uint32
}

// ReanchorSigned is REANCHOR_SIGNED (payee to payer): the payee's signature
// over the re-anchor settlement of leg at seq.
type ReanchorSigned struct {
	Leg      uint32
	Seq      uint32
	PayeeSig []byte // strict DER, low S, no sighash byte
}

// ReanchorComplete is REANCHOR_COMPLETE (payer to payee): the payer's
// signature over the same settlement, released once the payer holds the
// counter-signed refund of its output 1.
type ReanchorComplete struct {
	Leg      uint32
	PayerSig []byte
}

// ReanchorParams are the payer's numbers for the leg a re-anchor creates.
// Its deposit is not a choice: it is the settlement's output 1.
type ReanchorParams struct {
	SettleFeeSat   uint64
	RefundFeeSat   uint64
	RefundLockTime uint32
}

// payerReanchor is the payer's record of a re-anchor of one leg.
type payerReanchor struct {
	seq      uint32
	cum      uint64
	sum      Summary
	tx       *transaction.Transaction // completed (both signatures) once signed
	payerSig []byte
	released bool
}

// payeeReanchor is the payee's record of a re-anchor of one leg.
type payeeReanchor struct {
	seq  uint32
	tx   *transaction.Transaction // unsigned
	sig  []byte                   // the payee's
	out1 uint64
}

// --- payer ---

// reanchorOpenLocked reports whether a re-anchor is under way that the
// chain has not settled yet (proposed, signed or released).
func (p *Payer) reanchorOpenLocked() bool {
	for _, l := range p.legs {
		if l.re != nil && !l.settled {
			return true
		}
	}
	return false
}

// ProposeReanchor starts a re-anchor of the active leg at the last
// commitment the payer signed on it. The payer signs nothing more on the
// leg until the re-anchor is released or given up.
func (p *Payer) ProposeReanchor() (*ReanchorPropose, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.legs[p.active]
	switch {
	case p.closed:
		return nil, fmt.Errorf("%w: channel closed", ErrState)
	case l == nil || !l.funded || l.settled:
		return nil, fmt.Errorf("%w: no funded leg", ErrState)
	case p.reanchorOpenLocked():
		return nil, fmt.Errorf("%w: a re-anchor is under way", ErrState)
	case p.next != l.Index+1:
		return nil, fmt.Errorf("%w: leg %d is already opened", ErrState, l.Index+1)
	case l.lastSeq == 0 || l.lastSeq != p.bestSeq || l.lastSeq > settle.MaxSeq:
		return nil, fmt.Errorf("%w: no commitment on leg %d to settle", ErrReanchor, l.Index)
	}
	cum, ok := ReanchorCumulative(l.SettledBase, l.lastSum.FloorSat, l.lastCum)
	if !ok || l.maxOut0() <= cum-l.SettledBase {
		return nil, fmt.Errorf("%w: nothing left of leg %d's deposit to carry on", ErrReanchor, l.Index)
	}
	l.re = &payerReanchor{seq: l.lastSeq, cum: cum, sum: l.lastSum}
	return &ReanchorPropose{Leg: l.Index, Seq: l.lastSeq}, nil
}

// ReanchorCumulative is what a re-anchor of the active leg would settle it
// at now, or the one proposed on leg: the settled floor of the last
// commitment's summary (ReanchorCumulative). ok is false when there
// is none to make.
func (p *Payer) ReanchorCumulative(leg uint32) (cum uint64, ok bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.legs[leg]
	switch {
	case l == nil:
		return 0, false
	case l.re != nil:
		return l.re.cum, true
	case l.lastSeq == 0 || l.lastSeq > settle.MaxSeq:
		return 0, false
	}
	return ReanchorCumulative(l.SettledBase, l.lastSum.FloorSat, l.lastCum)
}

// reanchorTxLocked rebuilds leg l's unsigned re-anchor settlement.
func (p *Payer) reanchorTxLocked(l *payerLeg) (*transaction.Transaction, keys.LegKeys, error) {
	next, err := keys.PayerLegKeys(p.d, p.t.Payee, p.t.Channel, l.Index+1)
	if err != nil {
		return nil, next, err
	}
	key, err := p.payeeKey(l.re.seq)
	if err != nil {
		return nil, next, err
	}
	tx, err := BuildReanchorTx(&p.t, &l.Leg, l.re.seq, l.re.cum, l.re.sum, key, next)
	return tx, next, err
}

// HandleReanchorSigned takes the payee's signature (step 1), verifies it
// over the settlement this side rebuilds, signs and so completes the
// settlement (step 2), and returns CHANNEL_OPEN for leg+1: the unsigned
// refund of the settlement's output 1 with the payer's signature (step 3).
// The completed settlement stays here until ReleaseReanchor.
func (p *Payer) HandleReanchorSigned(m *ReanchorSigned, o ReanchorParams) (*Open, error) {
	if m == nil {
		return nil, fmt.Errorf("%w: nil message", ErrReanchor)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.legs[m.Leg]
	if l == nil || l.re == nil || l.re.tx != nil || m.Leg != p.active || p.closed {
		return nil, fmt.Errorf("%w: leg %d has no re-anchor awaiting the payee's signature", ErrState, m.Leg)
	}
	if m.Seq != l.re.seq {
		return nil, fmt.Errorf("%w: signed for seq %d, proposed %d", ErrReanchor, m.Seq, l.re.seq)
	}
	tx, nextKeys, err := p.reanchorTxLocked(l)
	if err != nil {
		return nil, err
	}
	deposit := tx.Outputs[ReanchorVout].Satoshis
	switch {
	case o.SettleFeeSat >= deposit:
		return nil, fmt.Errorf("%w: settle fee %d not below the %d carried on", ErrReanchor, o.SettleFeeSat, deposit)
	case o.RefundFeeSat > o.SettleFeeSat:
		return nil, fmt.Errorf("%w: refund fee %d above settle fee %d", ErrOpen, o.RefundFeeSat, o.SettleFeeSat)
	case o.RefundLockTime == 0 || o.RefundLockTime >= labchain.LockTimeThreshold:
		return nil, fmt.Errorf("%w: refund lock time %d is not a height", ErrOpen, o.RefundLockTime)
	}
	if err := verifyFund(l.Keys.PayeeFund, tx, m.PayeeSig); err != nil {
		return nil, fmt.Errorf("%w: payee signature: %w", ErrReanchor, err)
	}
	payerSig, err := signFund(p.d, p.t.Payee, p.t.Channel, l.Index, tx)
	if err != nil {
		return nil, err
	}
	u, err := multisigUnlock(payerSig, m.PayeeSig)
	if err != nil {
		return nil, err
	}
	tx.Inputs[0].UnlockingScript = u
	idx := l.Index + 1
	leg := &payerLeg{Leg: Leg{
		Index: idx, Keys: nextKeys, Outpoint: transaction.Outpoint{Txid: *tx.TxID(), Index: ReanchorVout},
		DepositSat: deposit, SettleFeeSat: o.SettleFeeSat, RefundLockTime: o.RefundLockTime,
		SettledBase: l.re.cum, FundingTx: tx,
	}, refundSat: deposit - o.RefundFeeSat, reanchorOf: l.Index}
	refund, err := BuildRefundTx(&leg.Leg, leg.refundSat)
	if err != nil {
		return nil, err
	}
	if leg.payerRefund, err = signFund(p.d, p.t.Payee, p.t.Channel, idx, refund); err != nil {
		return nil, err
	}
	l.re.tx, l.re.payerSig = tx, payerSig
	p.legs[idx] = leg
	p.next = idx + 1
	return &Open{
		ContractHash: p.t.ContractHash, Leg: idx, FundingOutpoint: leg.Outpoint, DepositSat: deposit,
		RefundLockTime: o.RefundLockTime, RefundTx: refund.Bytes(), PayerRefundSig: append([]byte(nil), leg.payerRefund...),
		SettleFeeSat: o.SettleFeeSat, ReanchorOf: l.Index,
	}, nil
}

// ReleaseReanchor is step 4: with the payee's signature on the refund of
// output 1 verified (HandleOpenAck), it hands out the payer's signature on
// the settlement and moves commitments to leg+1, which starts from the
// settled cumulative. It is refused until that refund is held.
func (p *Payer) ReleaseReanchor(leg uint32) (*ReanchorComplete, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	l, next := p.legs[leg], p.legs[leg+1]
	switch {
	case l == nil || l.re == nil || l.re.tx == nil || l.re.released || leg != p.active || p.closed:
		return nil, fmt.Errorf("%w: leg %d has no completed re-anchor to release", ErrState, leg)
	case next == nil || next.reanchorOf != leg || !next.acked:
		return nil, fmt.Errorf("%w: leg %d has no counter-signed refund", ErrState, leg+1)
	}
	l.re.released = true
	next.funded = true
	p.active = leg + 1
	return &ReanchorComplete{Leg: leg, PayerSig: append([]byte(nil), l.re.payerSig...)}, nil
}

// AbandonReanchor gives up a re-anchor the payer has not released: the leg
// it would have created is dropped and commitments stay on leg. Once
// released it cannot be given up: the payee may broadcast it.
func (p *Payer) AbandonReanchor(leg uint32) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.legs[leg]
	if l == nil || l.re == nil || l.re.released {
		return fmt.Errorf("%w: leg %d has no unreleased re-anchor", ErrState, leg)
	}
	p.dropReanchorLocked(l)
	return nil
}

// dropReanchorLocked forgets leg l's re-anchor and the leg it created.
func (p *Payer) dropReanchorLocked(l *payerLeg) {
	if next := p.legs[l.Index+1]; next != nil && next.reanchorOf == l.Index {
		delete(p.legs, l.Index+1)
		p.next = l.Index + 1
		if p.active == l.Index+1 {
			p.active = 0
		}
	}
	l.re = nil
}

// ReanchorTx is leg's completed re-anchor settlement, once the payer has
// signed it (HandleReanchorSigned).
func (p *Payer) ReanchorTx(leg uint32) (*transaction.Transaction, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.legs[leg]
	if l == nil || l.re == nil || l.re.tx == nil {
		return nil, false
	}
	return l.re.tx, true
}

// reanchorSettledLocked handles LEG_SETTLED for a leg whose re-anchor the
// payer released. The transaction named is the re-anchor itself, verified by
// SPV to depth, or a commitment on the leg: the payee gave the re-anchor up
// and settled with what it held, so the leg the re-anchor created never
// existed and is dropped (the next leg is funded anew and starts from this
// settlement). Anything else that spent the funding output is refused, and
// that includes the re-anchor under another txid.
func (p *Payer) reanchorSettledLocked(ctx context.Context, l *payerLeg, m *LegSettled, beef, refundBEEF []byte, tracker chaintracker.ChainTracker) error {
	if m.Seq == 0 {
		return fmt.Errorf("%w: a re-anchored leg is not settled with nothing", ErrSettlement)
	}
	if m.Txid == *l.re.tx.TxID() {
		if m.Seq != l.re.seq {
			return fmt.Errorf("%w: the re-anchor settles seq %d, not %d", ErrSettlement, l.re.seq, m.Seq)
		}
		if m.RefundSat != 0 {
			return fmt.Errorf("%w: a re-anchor pays the settled floor and returns nothing", ErrSettlement)
		}
		if _, err := settle.VerifyAtomicBEEF(ctx, beef, &m.Txid, tracker, p.t.Depth); err != nil {
			return fmt.Errorf("%w: %w", ErrSettlement, err)
		}
		// Its output 0 is the payee's commitment token: credit a roll
		// carried may come back from it.
		p.tokens[m.Txid] = true
		l.settled, l.baseAfter = true, l.re.cum
		return nil
	}
	if m.Seq == settle.SeqClose {
		return fmt.Errorf("%w: no close was signed on leg %d", ErrSettlement, l.Index)
	}
	out0, tx, err := p.checkSettlement(ctx, l, m, beef, tracker)
	if err != nil {
		return err
	}
	if err := commitmentShape(l, tx); err != nil {
		return err
	}
	back, err := p.checkCreditRefund(ctx, l, m, out0, refundBEEF, tracker)
	if err != nil {
		return err
	}
	l.settled, l.refundNamed, l.baseAfter = true, back != 0, l.SettledBase+out0-back
	p.dropReanchorLocked(l)
	return nil
}

// commitmentShape refuses a settlement whose output 1 is not the leg's
// change to the payer: a re-anchor mined under a txid the payer did not
// build, whose output 1 no refund of the payer covers.
func commitmentShape(l *payerLeg, tx *transaction.Transaction) error {
	if len(tx.Outputs) < 2 {
		return nil
	}
	want, err := settle.P2PKH(l.Keys.PayerChange)
	if err != nil {
		return err
	}
	if tx.Outputs[1].LockingScript == nil || !bytes.Equal(*tx.Outputs[1].LockingScript, *want) {
		return fmt.Errorf("%w: output 1 does not pay the payer's change key (a re-anchor under another txid: its output 1 is not covered by the refund held)", ErrSettlement)
	}
	return nil
}

// --- payee ---

// reanchorLocked is the re-anchor the payee has signed on its active leg
// and not completed, or nil.
func (p *Payee) reanchorLocked() *payeeLeg {
	if l := p.legs[p.active]; l != nil && l.re != nil {
		return l
	}
	return nil
}

// SignReanchor is the payee's step 1 at chain height: it checks that the
// proposal names the active leg and the best commitment on it, that no
// later leg is opened, that the leg is outside its refund window and that
// something is left to carry on, then signs the re-anchor settlement. From
// here the leg is frozen at that commitment: the payer may complete and
// broadcast the settlement whenever it likes, so nothing more is counted on
// the leg (leg_frozen). It needs the payee's signer.
func (p *Payee) SignReanchor(m *ReanchorPropose, height uint32) (*ReanchorSigned, error) {
	if m == nil {
		return nil, fmt.Errorf("%w: nil message", ErrReanchor)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.legs[m.Leg]
	switch {
	case p.signer == nil:
		return nil, fmt.Errorf("%w: verify-only payee cannot sign", ErrState)
	case p.closed:
		return nil, fmt.Errorf("%w: channel closed", ErrState)
	case l == nil || m.Leg != p.active || !l.funded || l.frozen:
		return nil, fmt.Errorf("%w: leg %d is not the active open leg", ErrState, m.Leg)
	case p.next != m.Leg+1:
		return nil, fmt.Errorf("%w: leg %d is already opened", ErrState, m.Leg+1)
	case l.best == nil || l.best.Commitment.Seq != m.Seq || m.Seq > settle.MaxSeq:
		return nil, fmt.Errorf("%w: seq %d is not the best commitment on leg %d", ErrReanchor, m.Seq, m.Leg)
	}
	p.observeLocked(height)
	// A re-anchor has to be completed, broadcast and mined to depth before
	// the leg's refund can be: the leg must have as many blocks left as a
	// newly opened leg is asked for (MinRefundBlocks), not just the safety
	// margin a commitment needs.
	if h := p.heightLocked(); uint64(h)+uint64(p.reanchorMarginLocked()) > uint64(l.RefundLockTime) {
		return nil, fmt.Errorf("%w: leg %d at tip %d, refund lock time %d: too few blocks left for a re-anchor", ErrLegRefundWindow, m.Leg, h, l.RefundLockTime)
	}
	next, err := keys.PayeeLegKeys(p.signer, p.t.Payer, p.t.Channel, m.Leg+1)
	if err != nil {
		return nil, err
	}
	b := l.best
	cum, ok := ReanchorCumulative(l.SettledBase, b.Summary.FloorSat, b.Commitment.CumulativeSat)
	if !ok {
		return nil, fmt.Errorf("%w: leg %d's base %d", ErrReanchor, m.Leg, l.SettledBase)
	}
	tx, err := BuildReanchorTx(&p.t, &l.Leg, b.Commitment.Seq, cum, b.Summary, b.key, next)
	if err != nil {
		return nil, err
	}
	// Above the contract's cap nothing is signed.
	if bp := p.pol.ReanchorCapBp; bp != nil {
		if out1, limit := tx.Outputs[ReanchorVout].Satoshis, ReanchorCapSat(l.DepositSat, *bp); out1 > limit {
			return nil, fmt.Errorf("%w: leg %d: the re-anchor carries %d sat, above the cap of %d sat (%d bp of the deposit)", ErrReanchorAboveCap, m.Leg, out1, limit, *bp)
		}
	}
	sig, err := signFund(p.signer, p.t.Payer, p.t.Channel, m.Leg, tx)
	if err != nil {
		return nil, err
	}
	// Frozen at the re-anchor: the settled floor of the commitment's
	// summary is what it pays, and the next leg starts from it.
	l.frozen, l.baseAfter = true, cum
	l.re = &payeeReanchor{seq: m.Seq, tx: tx, sig: sig, out1: tx.Outputs[ReanchorVout].Satoshis}
	return &ReanchorSigned{Leg: m.Leg, Seq: m.Seq, PayeeSig: append([]byte(nil), sig...)}, nil
}

// reanchorMarginLocked is how many blocks a leg must have left before its
// refund lock time for the payee to sign a re-anchor of it.
func (p *Payee) reanchorMarginLocked() uint32 {
	if m := p.pol.SafetyBlocks + 1; m > p.pol.MinRefundBlocks {
		return m
	}
	return p.pol.MinRefundBlocks
}

// SpendSigned checks that tx is a spend of leg l's funding output that the
// chain can take: one input, on that output, unlocked by the payer's and the
// payee's signatures over tx in the leg's 2-of-2 form. It returns the
// payer's signature (strict DER, no sighash byte). A chain view's word that
// a transaction spent the leg is worth nothing without this: only a
// transaction both keys signed can settle the leg.
func SpendSigned(l *Leg, tx *transaction.Transaction) ([]byte, error) {
	if l == nil || tx == nil || len(tx.Inputs) != 1 || tx.Inputs[0].SourceTXID == nil || tx.Inputs[0].UnlockingScript == nil {
		return nil, fmt.Errorf("%w: not a spend of one funding output", ErrSettlement)
	}
	if *tx.Inputs[0].SourceTXID != l.Outpoint.Txid || tx.Inputs[0].SourceTxOutIndex != l.Outpoint.Index {
		return nil, fmt.Errorf("%w: does not spend leg %d's funding output", ErrSettlement, l.Index)
	}
	chunks, err := tx.Inputs[0].UnlockingScript.Chunks()
	if err != nil || len(chunks) != 3 || chunks[0].Op != script.Op0 {
		return nil, fmt.Errorf("%w: unlocking script is not the leg's 2-of-2 form", ErrSettlement)
	}
	lock, err := FundingLock(l.Keys)
	if err != nil {
		return nil, err
	}
	// The digest is counted here, over the leg's own output: nothing the
	// transaction says about the coin it spends is taken.
	c := tx.ShallowClone()
	c.Inputs[0].SourceTransaction = nil
	c.Inputs[0].SetSourceTxOutput(&transaction.TransactionOutput{Satoshis: l.DepositSat, LockingScript: lock})
	var sigs [2][]byte
	for i, key := range []*ec.PublicKey{l.Keys.PayerFund, l.Keys.PayeeFund} {
		d := chunks[i+1].Data
		if len(d) < 2 || len(d) > MaxSigBytes+1 || d[len(d)-1] != byte(settle.SigHash) {
			return nil, fmt.Errorf("%w: signature %d is not in the leg's form", ErrSettlement, i+1)
		}
		sigs[i] = d[:len(d)-1]
		if err := verifyFund(key, c, sigs[i]); err != nil {
			return nil, fmt.Errorf("%w: signature %d: %w", ErrSettlement, i+1, err)
		}
	}
	return append([]byte(nil), sigs[0]...), nil
}

// ReanchorOnChain looks at a transaction said to have spent the funding
// output of the leg being re-anchored. When it is the re-anchor settlement
// this payee signed (the same transaction but for its unlocking script) and
// both signatures on it verify (SpendSigned), it returns the
// REANCHOR_COMPLETE the payer never sent, read from the chain: the payer
// completed and broadcast the settlement itself, which it can do from the
// moment it holds the payee's signature. Anything else is not the re-anchor.
func (p *Payee) ReanchorOnChain(leg uint32, spender *transaction.Transaction) (*ReanchorComplete, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.reanchorLocked()
	if l == nil || l.Index != leg || spender == nil || len(spender.Inputs) != 1 || spender.Inputs[0].UnlockingScript == nil {
		return nil, false
	}
	bare := spender.ShallowClone()
	bare.Inputs[0].UnlockingScript = nil
	want := l.re.tx.ShallowClone()
	want.Inputs[0].UnlockingScript = nil
	if !bytes.Equal(bare.Bytes(), want.Bytes()) {
		return nil, false
	}
	sig, err := SpendSigned(&l.Leg, spender)
	if err != nil {
		return nil, false
	}
	return &ReanchorComplete{Leg: leg, PayerSig: sig}, true
}

// checkReanchorOpenLocked holds a CHANNEL_OPEN to the re-anchor the payee
// signed: a re-anchor's open must name the leg being re-anchored, output 1
// and exactly the coin that output carries; while a re-anchor is under way
// no other leg is opened.
func (p *Payee) checkReanchorOpenLocked(o *Open) error {
	l := p.reanchorLocked()
	switch {
	case o.ReanchorOf == 0 && l == nil:
		return nil
	case o.ReanchorOf == 0:
		return fmt.Errorf("%w: leg %d is being re-anchored", ErrOpen, l.Index)
	case l == nil || o.ReanchorOf != l.Index || o.Leg != l.Index+1:
		return fmt.Errorf("%w: no re-anchor of leg %d is signed", ErrOpen, o.ReanchorOf)
	case o.FundingOutpoint.Index != ReanchorVout || o.DepositSat != l.re.out1:
		return fmt.Errorf("%w: a re-anchor's leg is output %d with %d sat", ErrOpen, ReanchorVout, l.re.out1)
	}
	return nil
}

// CompleteReanchor is the payee's step 4: the payer's signature must verify
// over the settlement the payee signed, and the completed settlement must
// be the transaction whose output 1 the payee counter-signed the refund of.
// Leg+1 then counts as funded and becomes the active leg, starting from the
// settled cumulative; the returned settlement is ready to broadcast, with
// the commitment it settles.
func (p *Payee) CompleteReanchor(m *ReanchorComplete) (*transaction.Transaction, *Accepted, error) {
	if m == nil {
		return nil, nil, fmt.Errorf("%w: nil message", ErrReanchor)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.reanchorLocked()
	if l == nil || l.Index != m.Leg || p.closed {
		return nil, nil, fmt.Errorf("%w: no re-anchor of leg %d is signed", ErrState, m.Leg)
	}
	next := p.legs[m.Leg+1]
	if next == nil || next.reanchorOf != m.Leg || next.funded {
		return nil, nil, fmt.Errorf("%w: the refund of leg %d is not counter-signed", ErrState, m.Leg+1)
	}
	if err := verifyFund(l.Keys.PayerFund, l.re.tx, m.PayerSig); err != nil {
		return nil, nil, fmt.Errorf("%w: payer signature: %w", ErrReanchor, err)
	}
	u, err := multisigUnlock(m.PayerSig, l.re.sig)
	if err != nil {
		return nil, nil, err
	}
	tx := l.re.tx.ShallowClone()
	tx.Inputs[0].UnlockingScript = u
	if *tx.TxID() != next.Outpoint.Txid {
		return nil, nil, fmt.Errorf("%w: the refund counter-signed for leg %d spends another transaction", ErrReanchor, m.Leg+1)
	}
	l.re = nil
	next.FundingTx = tx
	next.funded = true
	p.activateLocked(m.Leg + 1)
	return tx, l.best, nil
}

// AbandonReanchor gives up a re-anchor the payee signed and never saw
// completed: the leg it would have created is dropped, and leg ends as
// SettleLeg ends one, at its best commitment (the one the payee may already
// have broadcast in the re-anchor's place), with refundSat of it returned to
// the payer as credit it did not use. The returned commitment is the
// one to complete and broadcast: the payee's signature on the re-anchor is
// out, so the leg cannot be used again.
//
// byReanchor says the re-anchor itself settled the leg after all (the payer
// broadcast it before its output 1's refund was counter-signed): the leg
// then ends at the re-anchor's cumulative, the settled floor, and nothing
// is returned.
func (p *Payee) AbandonReanchor(leg uint32, byReanchor bool, refundSat uint64) (*Accepted, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.reanchorLocked()
	if l == nil || l.Index != leg {
		return nil, fmt.Errorf("%w: no re-anchor of leg %d is signed", ErrState, leg)
	}
	var seq uint32
	if l.best != nil {
		seq = l.best.Commitment.Seq
	}
	if byReanchor && refundSat != 0 {
		return nil, fmt.Errorf("%w: a re-anchor pays the settled floor and returns nothing", ErrState)
	}
	a, err := l.settleAtLocked(seq, refundSat)
	if err != nil {
		return nil, err
	}
	if next := p.legs[leg+1]; next != nil && next.reanchorOf == leg {
		delete(p.legs, leg+1)
		p.next = leg + 1
	}
	l.re = nil
	if !byReanchor {
		l.freezeAtLocked(a, refundSat)
	}
	p.leaveFrozenLocked(l)
	return a, nil
}

// Reanchoring is the leg whose re-anchor the payee has signed and not yet
// completed or given up (0: none).
func (p *Payee) Reanchoring() uint32 {
	p.mu.Lock()
	defer p.mu.Unlock()
	if l := p.reanchorLocked(); l != nil {
		return l.Index
	}
	return 0
}

// --- wire ---

type reanchorProposeWire struct {
	Leg uint32 `json:"leg"`
	Seq uint32 `json:"seq"`
}

// Encode writes REANCHOR_PROPOSE's canonical body.
func (m *ReanchorPropose) Encode() ([]byte, error) {
	return canon.Marshal(reanchorProposeWire{Leg: m.Leg, Seq: m.Seq})
}

// DecodeReanchorPropose reads a canonical REANCHOR_PROPOSE body.
func DecodeReanchorPropose(b []byte) (*ReanchorPropose, error) {
	var w reanchorProposeWire
	if err := canon.Unmarshal(b, smallLimits, &w); err != nil {
		return nil, wireErr("reanchor propose: %v", err)
	}
	if w.Leg == 0 || w.Seq == 0 || w.Seq > settle.MaxSeq {
		return nil, wireErr("reanchor propose: leg %d seq %d", w.Leg, w.Seq)
	}
	return &ReanchorPropose{Leg: w.Leg, Seq: w.Seq}, nil
}

type reanchorSignedWire struct {
	Leg      uint32 `json:"leg"`
	PayeeSig string `json:"payee_sig"`
	Seq      uint32 `json:"seq"`
}

// Encode writes REANCHOR_SIGNED's canonical body.
func (m *ReanchorSigned) Encode() ([]byte, error) {
	if len(m.PayeeSig) > MaxSigBytes {
		return nil, wireErr("signature above its bound")
	}
	return canon.Marshal(reanchorSignedWire{Leg: m.Leg, PayeeSig: fmt.Sprintf("%x", m.PayeeSig), Seq: m.Seq})
}

// DecodeReanchorSigned reads a canonical REANCHOR_SIGNED body.
func DecodeReanchorSigned(b []byte) (*ReanchorSigned, error) {
	var w reanchorSignedWire
	if err := canon.Unmarshal(b, smallLimits, &w); err != nil {
		return nil, wireErr("reanchor signed: %v", err)
	}
	if w.Leg == 0 || w.Seq == 0 || w.Seq > settle.MaxSeq {
		return nil, wireErr("reanchor signed: leg %d seq %d", w.Leg, w.Seq)
	}
	sig, err := sigField("payee_sig", w.PayeeSig)
	if err != nil {
		return nil, err
	}
	return &ReanchorSigned{Leg: w.Leg, Seq: w.Seq, PayeeSig: sig}, nil
}

type reanchorCompleteWire struct {
	Leg      uint32 `json:"leg"`
	PayerSig string `json:"payer_sig"`
}

// Encode writes REANCHOR_COMPLETE's canonical body.
func (m *ReanchorComplete) Encode() ([]byte, error) {
	if len(m.PayerSig) > MaxSigBytes {
		return nil, wireErr("signature above its bound")
	}
	return canon.Marshal(reanchorCompleteWire{Leg: m.Leg, PayerSig: fmt.Sprintf("%x", m.PayerSig)})
}

// DecodeReanchorComplete reads a canonical REANCHOR_COMPLETE body.
func DecodeReanchorComplete(b []byte) (*ReanchorComplete, error) {
	var w reanchorCompleteWire
	if err := canon.Unmarshal(b, smallLimits, &w); err != nil {
		return nil, wireErr("reanchor complete: %v", err)
	}
	if w.Leg == 0 {
		return nil, wireErr("reanchor complete: leg 0")
	}
	sig, err := sigField("payer_sig", w.PayerSig)
	if err != nil {
		return nil, err
	}
	return &ReanchorComplete{Leg: w.Leg, PayerSig: sig}, nil
}

type reanchorRefusedWire struct {
	Leg    uint32 `json:"leg"`
	Reason string `json:"reason"`
	Seq    uint32 `json:"seq"`
}

// Encode writes REANCHOR_REFUSED's canonical body.
func (m *ReanchorRefused) Encode() ([]byte, error) {
	if m.Leg == 0 || m.Seq == 0 || m.Seq > settle.MaxSeq || !validReason(m.Reason) {
		return nil, wireErr("reanchor refused: leg %d seq %d reason %q", m.Leg, m.Seq, m.Reason)
	}
	return canon.Marshal(reanchorRefusedWire{Leg: m.Leg, Reason: m.Reason, Seq: m.Seq})
}

// DecodeReanchorRefused reads a canonical REANCHOR_REFUSED body.
func DecodeReanchorRefused(b []byte) (*ReanchorRefused, error) {
	var w reanchorRefusedWire
	if err := canon.Unmarshal(b, smallLimits, &w); err != nil {
		return nil, wireErr("reanchor refused: %v", err)
	}
	m := &ReanchorRefused{Leg: w.Leg, Seq: w.Seq, Reason: w.Reason}
	if m.Leg == 0 || m.Seq == 0 || m.Seq > settle.MaxSeq || !validReason(m.Reason) {
		return nil, wireErr("reanchor refused: leg %d seq %d reason %q", m.Leg, m.Seq, m.Reason)
	}
	return m, nil
}
