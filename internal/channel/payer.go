package channel

import (
	"bytes"
	"context"
	"fmt"
	"sync"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/settle"
)

// OpenParams are the payer's numbers for one funding leg. Choosing them
// (deposit sizing through the treasury's value-shaping sampler, the fee
// policy, which wallet UTXOs to spend) is left to the operator; bflow
// passes example values.
type OpenParams struct {
	DepositSat uint64
	// SettleFeeSat is the miner fee every commitment on the leg leaves
	// unassigned, out of the payer's change.
	SettleFeeSat uint64
	// RefundFeeSat is the refund's miner fee, at most SettleFeeSat (the
	// payee refuses more: bflow's reading of "checks ... fee").
	RefundFeeSat uint64
	// FundingFeeSat is the funding transaction's miner fee.
	FundingFeeSat uint64
	// RefundLockTime is a lab chain height (below 500,000,000).
	RefundLockTime uint32
	// Inputs are the payer's wallet UTXOs spent into the funding output.
	Inputs []settle.WalletInput
	// ChangeLock receives the funding transaction's change; required when
	// there is change.
	ChangeLock *script.Script
	// FundingLockTime is the funding transaction's nLockTime: 0 on a first
	// open; a replacement (ReopenLeg) sets the tip it is built at, a height
	// already reached, so the same inputs make a funding transaction of
	// another txid that is valid at once.
	FundingLockTime uint32
}

type payerLeg struct {
	Leg
	refundSat                uint64
	payerRefund, payeeRefund []byte
	acked, funded, settled   bool
	signed                   bool   // the payer signed at least one commitment on this leg
	maxSignedOut0            uint64 // the largest output 0 the payer signed on this leg
	// provisional: the leg was settled on a bare "nothing settled" (seq 0)
	// although the payer signed on it; ResolveLeg ends it.
	provisional bool
	// left: the payee announced the leg settled by the last commitment the
	// payer signed on it, and commitments moved to the funded successor
	// before the settlement was verified on chain (LeaveLeg); LegSettled
	// ends it.
	left bool
	// baseAfter is what the successor leg starts from once this leg is
	// settled.
	baseAfter uint64
	// refundNamed: the LEG_SETTLED taken for the leg named its credit refund.
	refundNamed bool
	// lastSeq, lastCum and lastSum are the last commitment the payer signed
	// on this leg: what a re-anchor of the leg settles.
	lastSeq uint32
	lastCum uint64
	lastSum Summary
	// re is the leg's re-anchor, from the proposal until the leg is settled
	// or the re-anchor given up.
	re *payerReanchor
	// reanchorOf, when not 0, says this leg is output 1 of that leg's
	// re-anchor settlement.
	reanchorOf uint32
}

// Payer is the payer's side of one channel: it funds legs, holds refunds,
// and signs commitments. Safe for concurrent use; one lock per channel.
type Payer struct {
	mu      sync.Mutex
	t       Terms
	d       keys.Deriver
	legs    map[uint32]*payerLeg
	next    uint32
	active  uint32
	bestSeq uint32
	bestCum uint64
	// openSeq, openCum are the best before the close was signed: signing goes
	// on from them when the payee settled the leg without the close.
	openSeq uint32
	openCum uint64
	closed  bool
	// tokens are the settlements of this channel the payer has verified
	// (each output 0 a commitment token of the payee's): the only outputs
	// a credit refund may spend.
	tokens map[chainhash.Hash]bool
	// late is the total of late owed returns this payer verified:
	// commitments may carry that much more above the floor (SetLate).
	late uint64
}

// SetLate raises the total of late owed returns to sat (never
// lowered): commitments may then be up to the floor plus sat plus the
// prepay cap.
func (p *Payer) SetLate(sat uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.late = max(p.late, sat)
}

// NewPayer starts the payer's side of c with the payer's deriver.
func NewPayer(c *contract.Contract, d keys.Deriver) (*Payer, error) {
	t, err := TermsOf(c)
	if err != nil {
		return nil, err
	}
	if d == nil || !d.IdentityKey().IsEqual(t.Payer) {
		return nil, fmt.Errorf("%w: deriver is not the contract's payer", ErrState)
	}
	return &Payer{t: t, d: d, legs: map[uint32]*payerLeg{}, next: 1, tokens: map[chainhash.Hash]bool{}}, nil
}

// Terms returns the channel's terms.
func (p *Payer) Terms() Terms { return p.t }

// Check is the part of OpenLeg's refusals that needs no coin: a caller
// whose coins cost something to get checks the numbers first.
func (o OpenParams) Check() error {
	switch {
	case o.DepositSat < 1 || o.DepositSat > contract.MaxMoneySat:
		return fmt.Errorf("%w: deposit %d", ErrOpen, o.DepositSat)
	case o.SettleFeeSat >= o.DepositSat:
		return fmt.Errorf("%w: settle fee %d not below deposit %d", ErrOpen, o.SettleFeeSat, o.DepositSat)
	case o.RefundFeeSat > o.SettleFeeSat:
		return fmt.Errorf("%w: refund fee %d above settle fee %d", ErrOpen, o.RefundFeeSat, o.SettleFeeSat)
	case o.FundingFeeSat > contract.MaxMoneySat:
		return fmt.Errorf("%w: funding fee", ErrOpen)
	case o.RefundLockTime == 0 || o.RefundLockTime >= labchain.LockTimeThreshold:
		return fmt.Errorf("%w: refund lock time %d is not a height", ErrOpen, o.RefundLockTime)
	}
	return nil
}

// OpenLeg builds and signs the next leg's funding transaction (held, not
// broadcast), builds the refund and signs the payer's half of it, and
// returns CHANNEL_OPEN. The funding transaction is released by FundingTx
// only once HandleOpenAck has verified the payee's refund signature.
//
// The funding transaction's txid is fixed once it is signed, which is what
// lets the refund spend it before broadcast. Third-party signature
// malleation after broadcast would change the txid and orphan the refund; the
// lab chain has no such relay, and a production payer relies on low-S
// standardness or a trusted broadcast path.
func (p *Payer) OpenLeg(o OpenParams) (*Open, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, fmt.Errorf("%w: channel closed", ErrState)
	}
	if p.reanchorOpenLocked() {
		// A re-anchor may still be given up, which takes its leg number
		// back: no other leg is opened beside it.
		return nil, fmt.Errorf("%w: a re-anchor is under way", ErrState)
	}
	if err := o.Check(); err != nil {
		return nil, err
	}
	if o.FundingLockTime != 0 {
		return nil, fmt.Errorf("%w: a first open has no funding lock time", ErrOpen)
	}
	return p.openLocked(p.next, o)
}

// ReopenLeg replaces the last leg while its open is unacknowledged:
// an open whose refund lock time came too near the tip before the payee
// counter-signed it can never be funded. The leg was never released (its
// funding transaction is held until the payee's refund signature verifies),
// so nothing of it is on chain; the replacement keeps its index, spends the
// same inputs (so at most one of the two fundings can ever be mined), sets
// o.FundingLockTime to the tip so its funding outpoint differs (the payee
// never counter-signs two refunds of one output), and carries a fresh
// refund lock time.
func (p *Payer) ReopenLeg(o OpenParams) (*Open, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, fmt.Errorf("%w: channel closed", ErrState)
	}
	idx := p.next - 1
	l := p.legs[idx]
	switch {
	case l == nil || p.next == 1:
		return nil, fmt.Errorf("%w: no leg to reopen", ErrState)
	case l.acked || l.funded || l.reanchorOf != 0:
		return nil, fmt.Errorf("%w: leg %d is acknowledged, funded or a re-anchor's", ErrState, idx)
	case o.FundingLockTime == 0:
		return nil, fmt.Errorf("%w: a reopen needs a funding lock time", ErrOpen)
	case o.RefundLockTime <= l.RefundLockTime:
		return nil, fmt.Errorf("%w: refund lock time %d is not past the open's %d", ErrOpen, o.RefundLockTime, l.RefundLockTime)
	}
	if err := o.Check(); err != nil {
		return nil, err
	}
	old := l.Outpoint
	open, err := p.openLocked(idx, o)
	if err != nil {
		p.legs[idx] = l
		return nil, err
	}
	if open.FundingOutpoint == old {
		p.legs[idx] = l
		return nil, fmt.Errorf("%w: the replacement funds the same output", ErrOpen)
	}
	p.next = idx + 1
	return open, nil
}

// openLocked builds leg idx from o and puts it on file at idx (p.next moves
// past it).
func (p *Payer) openLocked(idx uint32, o OpenParams) (*Open, error) {
	lk, err := keys.PayerLegKeys(p.d, p.t.Payee, p.t.Channel, idx)
	if err != nil {
		return nil, err
	}
	lock, err := FundingLock(lk)
	if err != nil {
		return nil, err
	}
	funding := transaction.NewTransaction()
	funding.LockTime = o.FundingLockTime
	total, pubs, err := settle.AddWalletInputs(funding, p.d, o.Inputs)
	if err != nil {
		return nil, err
	}
	if total < o.DepositSat || total-o.DepositSat < o.FundingFeeSat {
		return nil, fmt.Errorf("%w: inputs %d below deposit %d plus fee %d", ErrOpen, total, o.DepositSat, o.FundingFeeSat)
	}
	funding.AddOutput(&transaction.TransactionOutput{Satoshis: o.DepositSat, LockingScript: lock})
	if change := total - o.DepositSat - o.FundingFeeSat; change > 0 {
		if o.ChangeLock == nil {
			return nil, fmt.Errorf("%w: %d change and no change lock", ErrOpen, change)
		}
		funding.AddOutput(&transaction.TransactionOutput{Satoshis: change, LockingScript: o.ChangeLock})
	}
	if err := settle.SignWalletInputs(funding, p.d, o.Inputs, pubs); err != nil {
		return nil, err
	}
	leg := &payerLeg{Leg: Leg{
		Index: idx, Keys: lk, Outpoint: transaction.Outpoint{Txid: *funding.TxID(), Index: 0},
		DepositSat: o.DepositSat, SettleFeeSat: o.SettleFeeSat, RefundLockTime: o.RefundLockTime,
		FundingTx: funding,
	}, refundSat: o.DepositSat - o.RefundFeeSat}
	refund, err := BuildRefundTx(&leg.Leg, leg.refundSat)
	if err != nil {
		return nil, err
	}
	if leg.payerRefund, err = signFund(p.d, p.t.Payee, p.t.Channel, idx, refund); err != nil {
		return nil, err
	}
	p.legs[idx] = leg
	p.next = idx + 1
	return &Open{
		ContractHash: p.t.ContractHash, Leg: idx, FundingOutpoint: leg.Outpoint,
		DepositSat: o.DepositSat, RefundLockTime: o.RefundLockTime, RefundTx: refund.Bytes(),
		PayerRefundSig: append([]byte(nil), leg.payerRefund...), SettleFeeSat: o.SettleFeeSat,
	}, nil
}

// HandleOpenAck verifies the payee's refund signature under the payee's
// funding key. Only then is the leg's funding transaction released.
func (p *Payer) HandleOpenAck(a *OpenAck) error {
	if a == nil {
		return fmt.Errorf("%w: nil ack", ErrRefund)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	leg := p.legs[a.Leg]
	if leg == nil || leg.acked {
		return fmt.Errorf("%w: leg %d not awaiting an ack", ErrState, a.Leg)
	}
	refund, err := BuildRefundTx(&leg.Leg, leg.refundSat)
	if err != nil {
		return err
	}
	if err := verifyFund(leg.Keys.PayeeFund, refund, a.PayeeRefundSig); err != nil {
		return fmt.Errorf("%w: payee refund signature: %w", ErrRefund, err)
	}
	leg.payeeRefund = append([]byte(nil), a.PayeeRefundSig...)
	leg.acked = true
	return nil
}

// FundingTx returns the leg's signed funding transaction for broadcast. It
// is refused until the payee's refund signature has verified.
func (p *Payer) FundingTx(leg uint32) (*transaction.Transaction, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.legs[leg]
	if l == nil || !l.acked {
		return nil, fmt.Errorf("%w: leg %d has no counter-signed refund", ErrState, leg)
	}
	if l.reanchorOf != 0 {
		return nil, fmt.Errorf("%w: leg %d is funded by a re-anchor, which the payee broadcasts", ErrState, leg)
	}
	return l.FundingTx, nil
}

// MarkFunded SPV-verifies the mined funding transaction to the contract's
// confirmation depth and returns CHANNEL_FUNDED for the payee. The first
// funded leg becomes the active leg; a later one waits for LegSettled.
func (p *Payer) MarkFunded(ctx context.Context, leg uint32, beef []byte, tracker chaintracker.ChainTracker) (*Funded, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.legs[leg]
	if l == nil || !l.acked || l.funded || l.reanchorOf != 0 {
		return nil, fmt.Errorf("%w: leg %d is not acked and unfunded", ErrState, leg)
	}
	tx, err := verifyFunding(ctx, &l.Leg, beef, tracker, p.t.Depth)
	if err != nil {
		return nil, err
	}
	l.FundingTx = tx
	l.funded = true
	if p.active == 0 && !p.closed {
		// The first leg, or the successor of a leg settled with nothing
		// funded behind it (LegSettled): it starts from that settlement.
		switch prev := p.legs[leg-1]; {
		case prev == nil:
			p.active = leg
		case prev.settled:
			l.SettledBase = prev.baseAfter
			p.active = leg
		}
	}
	return &Funded{Leg: leg, AtomicBEEF: append([]byte(nil), beef...)}, nil
}

// verifyFunding checks funding evidence: Atomic BEEF of the outpoint's
// transaction, SPV-verified to depth, whose output is the leg's 2-of-2 for
// exactly the deposit.
func verifyFunding(ctx context.Context, l *Leg, beef []byte, tracker chaintracker.ChainTracker, depth uint32) (*transaction.Transaction, error) {
	proof, err := settle.VerifyAtomicBEEF(ctx, beef, &l.Outpoint.Txid, tracker, depth)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrFunding, err)
	}
	if int(l.Outpoint.Index) >= len(proof.Tx.Outputs) {
		return nil, fmt.Errorf("%w: no output %d", ErrFunding, l.Outpoint.Index)
	}
	out := proof.Tx.Outputs[l.Outpoint.Index]
	lock, err := FundingLock(l.Keys)
	if err != nil {
		return nil, err
	}
	if out.LockingScript == nil || !bytes.Equal(*out.LockingScript, *lock) || out.Satoshis != l.DepositSat {
		return nil, fmt.Errorf("%w: output is not the leg's 2-of-2 for %d", ErrFunding, l.DepositSat)
	}
	return proof.Tx, nil
}

// Refund returns the leg's fully signed refund. The lab chain refuses it
// before refund_locktime (non-final) and as a double spend once a commitment
// on the leg is mined.
func (p *Payer) Refund(leg uint32) (*transaction.Transaction, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.refundLocked(p.legs[leg])
}

func (p *Payer) refundLocked(l *payerLeg) (*transaction.Transaction, error) {
	if l == nil || !l.acked {
		return nil, fmt.Errorf("%w: leg has no counter-signed refund", ErrState)
	}
	tx, err := BuildRefundTx(&l.Leg, l.refundSat)
	if err != nil {
		return nil, err
	}
	u, err := multisigUnlock(l.payerRefund, l.payeeRefund)
	if err != nil {
		return nil, err
	}
	tx.Inputs[0].UnlockingScript = u
	return tx, nil
}

// ActiveLeg is the leg commitments are signed on (0 before any is funded).
func (p *Payer) ActiveLeg() uint32 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.active
}

// Best is the payer's best signed seq and cumulative.
func (p *Payer) Best() (seq uint32, cumulativeSat uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.bestSeq, p.bestCum
}

// Base is the settled base leg's commitments are signed on. started is false
// for a leg commitments have not moved to yet: its base is not fixed.
func (p *Payer) Base(leg uint32) (sat uint64, started bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.legs[leg]
	if l == nil || (!l.settled && !l.left && leg != p.active) {
		return 0, false
	}
	return l.SettledBase, true
}

// BaseAfter is what the channel has paid in all once leg is settled, net of
// the credit returned: what the leg after it starts from. settled is false
// for a leg that is not.
func (p *Payer) BaseAfter(leg uint32) (sat uint64, settled bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.legs[leg]
	if l == nil || !l.settled {
		return 0, false
	}
	return l.baseAfter, true
}

// Commit signs the next commitment on the active leg: cumulativeSat owed in
// total, over the reconciled summary s. The payer holds itself to the
// payee's bounds: never below the best, never outside
// [floor, floor + prepay_cap_sat], never above what the leg holds. How much
// headroom to add within the cap is the payer's policy (internal/station, cmd/bflow-payer).
func (p *Payer) Commit(cumulativeSat uint64, s Summary) (*Commitment, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.bestSeq >= settle.MaxSeq {
		return nil, fmt.Errorf("%w: seq exhausted, close the channel", ErrState)
	}
	return p.signLocked(p.bestSeq+1, cumulativeSat, s)
}

// Close signs the close commitment (seq 0xFFFFFFFF) over the final summary,
// output 0 to the payee's derived "<channel_id> close" key. It pays what was
// used: its cumulative is the final summary's settled floor
// (SettledCumulative), not the best signed, whose headroom is prepaid credit.
// It is the one commitment that may be below the best; it is never below the
// summary's floor.
//
// The payer signs no other commitment after it. The close itself may be
// signed again, over a later summary, while the leg is not settled: a payee
// that has reconciled a later period than the one closed over refuses the
// close (close_not_final), and the payer closes again over that period. The
// cumulative never goes down from one close to the next.
func (p *Payer) Close(cumulativeSat uint64, s Summary) (*Commitment, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed && p.bestSeq == settle.SeqClose {
		if l := p.legs[p.active]; l == nil || l.settled {
			return nil, fmt.Errorf("%w: channel closed", ErrState)
		}
		if cumulativeSat < p.bestCum {
			return nil, fmt.Errorf("%w: %d below the close already signed (%d)", ErrCumulative, cumulativeSat, p.bestCum)
		}
		p.closed = false
	}
	seq, cum := p.bestSeq, p.bestCum
	cm, err := p.signLocked(settle.SeqClose, cumulativeSat, s)
	if err != nil {
		if p.bestSeq == settle.SeqClose {
			p.closed = true
		}
		return nil, err
	}
	if seq != settle.SeqClose {
		p.openSeq, p.openCum = seq, cum
	}
	p.closed = true
	return cm, nil
}

// payeeKey is the payee key a commitment of seq pays, as the payer derives
// it: "<channel_id> <seq>", or "<channel_id> close" for the close.
func (p *Payer) payeeKey(seq uint32) (*ec.PublicKey, error) {
	if seq == settle.SeqClose {
		return keys.PayeeCloseKeyByPayer(p.d, p.t.Payee, p.t.Channel)
	}
	return keys.PayeeSettlementKeyByPayer(p.d, p.t.Payee, p.t.Channel, seq)
}

func (p *Payer) signLocked(seq uint32, cum uint64, s Summary) (*Commitment, error) {
	if p.closed {
		return nil, fmt.Errorf("%w: channel closed", ErrState)
	}
	l := p.legs[p.active]
	if l == nil || !l.funded {
		return nil, fmt.Errorf("%w: no funded leg", ErrState)
	}
	if l.re != nil {
		// The payee may already have signed the re-anchor, after which it
		// counts nothing more on this leg.
		return nil, fmt.Errorf("%w: leg %d is being re-anchored", ErrState, l.Index)
	}
	if cum < p.bestCum && seq != settle.SeqClose {
		// The close pays the settled floor, not the credit signed before it.
		return nil, fmt.Errorf("%w: %d below best %d", ErrCumulative, cum, p.bestCum)
	}
	if cum < s.FloorSat {
		return nil, fmt.Errorf("%w: %d below floor %d", ErrBelowFloor, cum, s.FloorSat)
	}
	if cum-s.FloorSat > p.t.PrepayCapSat+p.late && !ZeroOwedClose(seq, cum, l.SettledBase, s.FloorSat) {
		return nil, fmt.Errorf("%w: %d above floor %d plus cap %d (and %d late)", ErrAboveCap, cum, s.FloorSat, p.t.PrepayCapSat, p.late)
	}
	key, err := p.payeeKey(seq)
	if err != nil {
		return nil, err
	}
	tx, err := BuildCommitmentTx(&p.t, &l.Leg, seq, cum, s, key)
	if err != nil {
		return nil, err
	}
	sig, err := signFund(p.d, p.t.Payee, p.t.Channel, l.Index, tx)
	if err != nil {
		return nil, err
	}
	p.bestSeq, p.bestCum = seq, cum
	l.signed = true
	l.lastSeq, l.lastCum, l.lastSum = seq, cum, s
	if out0 := cum - l.SettledBase; cum > l.SettledBase && out0 > l.maxSignedOut0 {
		l.maxSignedOut0 = out0
	}
	return &Commitment{
		Channel: p.t.Channel, Leg: l.Index, Seq: seq, CumulativeSat: cum, SummaryHash: s.Hash, PayerSig: sig,
	}, nil
}

// LegSettled handles LEG_SETTLED: it SPV-verifies the
// settlement to depth, checks it spends the leg's funding output with the
// payload and payee key of the named seq, sets the next leg's settled base to
// what was settled, and moves commitments to the next leg. A settlement of
// an older commitment than the best (the payee's choice) only lowers the
// base, so the next leg's commitments pay the difference: the payer's
// cumulative debt is unchanged. A close settlement (seq 0xFFFFFFFF) ends the
// channel.
//
// With leg k+1 not yet funded (the payee settled without a successor,
// Payee.SettleLeg), leg k is settled and no leg is active: the payer is
// lapsed until MarkFunded activates k+1 from this settlement's base.
//
// Seq 0 says the leg was frozen with nothing to settle. When the payer
// signed nothing on the leg that is certain. When it did sign (a commitment
// lost in transit or refused by the payee), the payer cannot prove the
// funding output unspent, and refusing would wedge an honest pair (the
// payee's active leg is k+1, the payer's k, forever). So it is taken
// provisionally: commitments move to leg k+1 on the leg's own base, and the
// payer's exposure is at most the largest leg k output 0 it signed
// (Provisional), paid twice only if a dishonest payee completes a leg k
// commitment after all. The payer broadcasts its leg k refund at maturity
// and reports what spent the funding output with ResolveLeg: the refund ends
// the question, a commitment raises the successor's base by what it paid. A
// payer unwilling to carry the exposure waits for ResolveLeg before it signs
// on leg k+1 (payer policy).
//
// A LEG_SETTLED that names a credit refund (RefundSat) is taken only
// with the refund's Atomic BEEF (refundBEEF) verified to depth too, paying
// exactly that to the leg's refund key: the leg's settled base after it is
// then the settlement less the refund, what the payee kept. The same message
// again, for a leg settled already without a refund, may name one mined since
// (refundLaterLocked).
func (p *Payer) LegSettled(ctx context.Context, m *LegSettled, beef, refundBEEF []byte, tracker chaintracker.ChainTracker) error {
	if m == nil {
		return fmt.Errorf("%w: nil message", ErrSettlement)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.legs[m.Leg]
	if l != nil && !l.settled && l.re != nil && l.re.released {
		return p.reanchorSettledLocked(ctx, l, m, beef, refundBEEF, tracker)
	}
	if l != nil && l.left && !l.settled {
		// Commitments already moved on (LeaveLeg), on the word that the
		// last commitment signed settled the leg: the chain now has to
		// show a settlement of the leg. It may be an older commitment than
		// the one named (the payee's word was wrong, to its own cost: an
		// older commitment pays it less, and the successor's base, which
		// its commitments were signed on, stays). baseAfter is what the
		// chain shows was paid.
		if m.Seq == 0 || m.Seq > l.lastSeq || m.RefundSat != 0 {
			return fmt.Errorf("%w: leg %d was announced settled by seq %d with nothing returned, not %d", ErrSettlement, m.Leg, l.lastSeq, m.Seq)
		}
		out0, _, err := p.checkSettlement(ctx, l, m, beef, tracker)
		if err != nil {
			return err
		}
		if l.SettledBase+out0 > l.lastCum || (m.Seq == l.lastSeq && l.SettledBase+out0 != l.lastCum) {
			return fmt.Errorf("%w: seq %d pays %d on leg %d, the last commitment signed pays %d", ErrSettlement, m.Seq, out0, m.Leg, l.lastCum-l.SettledBase)
		}
		l.settled, l.left, l.baseAfter = true, false, l.SettledBase+out0
		return nil
	}
	if l != nil && l.settled && m.RefundSat != 0 && !l.refundNamed {
		return p.refundLaterLocked(ctx, l, m, beef, refundBEEF, tracker)
	}
	if l == nil || l.settled || m.Leg != p.active {
		return fmt.Errorf("%w: leg %d is not the active leg", ErrState, m.Leg)
	}
	if m.Seq == 0 && m.Txid != (chainhash.Hash{}) {
		return fmt.Errorf("%w: seq 0 names a transaction", ErrSettlement)
	}
	base := l.SettledBase
	if m.Seq == 0 && m.RefundSat != 0 {
		// Nothing settled on the leg, but the credit an earlier roll
		// carried as its base is returned: the leg ends at its base
		// less the refund.
		back, err := p.checkCreditRefund(ctx, l, m, 0, refundBEEF, tracker)
		if err != nil {
			return err
		}
		base -= min(back, base)
	}
	if m.Seq != 0 {
		out0, _, err := p.checkSettlement(ctx, l, m, beef, tracker)
		if err != nil {
			return err
		}
		back, err := p.checkCreditRefund(ctx, l, m, out0, refundBEEF, tracker)
		if err != nil {
			return err
		}
		// What the payee kept; at the close the refund may also return
		// credit earlier legs paid, below this leg's base.
		base = base + out0 - min(back, base+out0)
	}
	if l.re != nil {
		// The payee settled the leg while a re-anchor of it was not yet
		// released: the re-anchor ends here, with the leg it had created.
		p.dropReanchorLocked(l)
	}
	next := p.legs[m.Leg+1]
	l.settled, l.refundNamed = true, m.RefundSat != 0
	l.provisional = m.Seq == 0 && l.signed
	l.baseAfter = base
	if m.Seq == settle.SeqClose {
		p.closed = true
		p.active = 0
		return nil
	}
	if p.bestSeq == settle.SeqClose {
		// The close was signed on a leg the payee settled without it: it can
		// never be taken, and the channel goes on.
		p.closed, p.bestSeq, p.bestCum = false, p.openSeq, p.openCum
	}
	if next == nil || !next.funded {
		p.active = 0
		return nil
	}
	next.SettledBase = base
	p.active = m.Leg + 1
	return nil
}

// refundLaterLocked takes a LEG_SETTLED of the settled leg l that names a
// credit refund its first one did not (the payee had given the refund up, and
// it was mined after all): the same settlement, with the refund verified as
// ever. The leg ends that much lower, and so does the base of the next leg,
// which must hold no commitment the payer signed.
func (p *Payer) refundLaterLocked(ctx context.Context, l *payerLeg, m *LegSettled, beef, refundBEEF []byte, tracker chaintracker.ChainTracker) error {
	next := p.legs[m.Leg+1]
	if next != nil && next.signed {
		return fmt.Errorf("%w: leg %d holds commitments signed on the old base", ErrState, m.Leg+1)
	}
	var out0 uint64
	if m.Seq != 0 {
		var err error
		if out0, _, err = p.checkSettlement(ctx, l, m, beef, tracker); err != nil {
			return err
		}
	} else if m.Txid != (chainhash.Hash{}) {
		return fmt.Errorf("%w: seq 0 names a transaction", ErrSettlement)
	}
	back, err := p.checkCreditRefund(ctx, l, m, out0, refundBEEF, tracker)
	if err != nil {
		return err
	}
	l.refundNamed = true
	l.baseAfter -= min(back, l.baseAfter)
	if next != nil && next.funded && p.active == m.Leg+1 {
		next.SettledBase = l.baseAfter
	}
	return nil
}

// LeaveLeg moves commitments from the active leg to its funded successor on
// the payee's word (LEG_SETTLED) that it settled the leg, before the
// settlement is verified on chain: the payee counts nothing more on a leg it
// has settled, so a payer that waits for the settlement to be mined pays
// nothing meanwhile and its sender runs out of credit.
//
// It is taken only when it costs the payer nothing if the word is false: the
// commitment named must be the last one the payer signed on the leg. That
// one pays the payee the most any commitment on the leg pays, so the
// successor, which starts from its cumulative, can never pay any of it a
// second time, whichever commitment of the leg is mined in the end, or none
// (the leg's refund then returns the whole deposit). The successor is funded
// to depth and its refund is held, as for any leg the payer signs on. A
// payee that names an older commitment gets no early move: the payer then
// waits for the chain (LegSettled), as before.
//
// It is not taken while a leg before this one is settled only provisionally
// (ResolveLeg has a base to raise on the leg after it).
//
// LegSettled still has to follow, with the settlement SPV-verified to depth:
// until then the leg is not settled.
func (p *Payer) LeaveLeg(m *LegSettled) error {
	if m == nil {
		return fmt.Errorf("%w: nil message", ErrSettlement)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	l, next := p.legs[m.Leg], p.legs[m.Leg+1]
	switch {
	case p.closed || l == nil || l.settled || l.left || m.Leg != p.active:
		return fmt.Errorf("%w: leg %d is not the active leg", ErrState, m.Leg)
	case l.re != nil:
		return fmt.Errorf("%w: leg %d is being re-anchored", ErrState, m.Leg)
	case p.provisionalBeforeLocked(m.Leg):
		// ResolveLeg raises the base of the leg after a provisional one by
		// what that leg turns out to have paid; a leg already left could not
		// pass that on to the leg signed on now.
		return fmt.Errorf("%w: a leg before leg %d is settled only provisionally", ErrState, m.Leg)
	case next == nil || !next.funded || next.reanchorOf != 0:
		return fmt.Errorf("%w: leg %d is not funded", ErrState, m.Leg+1)
	case m.Seq == 0 || m.Seq > settle.MaxSeq || m.Txid == (chainhash.Hash{}):
		return fmt.Errorf("%w: leg %d: no commitment named", ErrSettlement, m.Leg)
	case m.RefundSat != 0:
		// The successor starts from what the payee kept, which the refund
		// decides: it waits for the refund on chain (LegSettled).
		return fmt.Errorf("%w: leg %d: the settlement returns %d sat of credit; the move waits for it on chain", ErrSettlement, m.Leg, m.RefundSat)
	case m.Seq != l.lastSeq || l.lastCum != p.bestCum || l.lastCum <= l.SettledBase || l.lastCum-l.SettledBase < l.maxSignedOut0:
		return fmt.Errorf("%w: seq %d is not the last commitment signed on leg %d (seq %d)", ErrSettlement, m.Seq, m.Leg, l.lastSeq)
	}
	l.left = true
	next.SettledBase = l.lastCum
	p.active = m.Leg + 1
	return nil
}

// TookBack ends leg on the payer's own refund of it, proven on chain to
// depth (beef): the settlement m (LEG_SETTLED) names can then never be mined.
// The payee counted it, and the successor's commitments may have been signed
// on it already (LeaveLeg), so the payee's word stands: the leg ends at cum,
// the cumulative signed at m.Seq, which is above the leg's base, and the
// payer pays none of it again. That costs the payer nothing: its refund
// returned the leg's whole deposit. The successor must be funded.
//
// The payee's word may only raise what the payer counts as paid. A credit
// refund m names lowers it, so it is taken only as LegSettled takes it: with
// its Atomic BEEF (refundBEEF), verified to depth.
func (p *Payer) TookBack(ctx context.Context, m *LegSettled, cum uint64, beef, refundBEEF []byte, tracker chaintracker.ChainTracker) error {
	if m == nil {
		return fmt.Errorf("%w: nil message", ErrSettlement)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	l, next := p.legs[m.Leg], p.legs[m.Leg+1]
	switch {
	case l == nil || l.settled || (!l.left && m.Leg != p.active):
		return fmt.Errorf("%w: leg %d is not the active leg", ErrState, m.Leg)
	case l.re != nil:
		return fmt.Errorf("%w: leg %d is being re-anchored", ErrState, m.Leg)
	case next == nil || !next.funded:
		return fmt.Errorf("%w: leg %d is not funded", ErrState, m.Leg+1)
	case m.Seq == 0 || m.Seq > settle.MaxSeq || m.Seq > l.lastSeq:
		return fmt.Errorf("%w: leg %d: seq %d was not signed on it", ErrSettlement, m.Leg, m.Seq)
	case cum <= l.SettledBase || cum-l.SettledBase > l.maxSignedOut0 || (m.Seq == l.lastSeq && cum != l.lastCum):
		return fmt.Errorf("%w: leg %d: cumulative %d at seq %d, the last signed is %d", ErrCumulative, m.Leg, cum, m.Seq, l.lastCum)
	case l.left && (m.Seq != l.lastSeq || m.RefundSat != 0):
		return fmt.Errorf("%w: leg %d was announced settled by seq %d with nothing returned, not %d", ErrSettlement, m.Leg, l.lastSeq, m.Seq)
	}
	refund, err := p.refundLocked(l)
	if err != nil {
		return err
	}
	if _, err := settle.VerifyAtomicBEEF(ctx, beef, refund.TxID(), tracker, p.t.Depth); err != nil {
		return fmt.Errorf("%w: %w", ErrSettlement, err)
	}
	back, err := p.checkCreditRefund(ctx, l, m, cum-l.SettledBase, refundBEEF, tracker)
	if err != nil {
		return err
	}
	l.settled, l.refundNamed, l.baseAfter = true, true, cum-back
	if l.left {
		l.left = false
		return nil
	}
	if p.bestSeq == settle.SeqClose {
		// As in LegSettled: a close signed on the leg can never be taken.
		p.closed, p.bestSeq, p.bestCum = false, p.openSeq, p.openCum
	}
	next.SettledBase, p.active = l.baseAfter, m.Leg+1
	return nil
}

// provisionalBeforeLocked reports whether a leg before leg is settled only
// provisionally (LegSettled seq 0, not yet ended by ResolveLeg).
func (p *Payer) provisionalBeforeLocked(leg uint32) bool {
	for _, l := range p.legs {
		if l.provisional && l.Index < leg {
			return true
		}
	}
	return false
}

// Provisional reports whether leg was settled on a bare seq 0 although the
// payer signed on it, and the payer's exposure until ResolveLeg: the largest
// output 0 it signed on the leg.
func (p *Payer) Provisional(leg uint32) (exposureSat uint64, ok bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.legs[leg]
	if l == nil || !l.provisional {
		return 0, false
	}
	return l.maxSignedOut0, true
}

// ResolveLeg ends a provisional leg (LegSettled seq 0) with SPV evidence, to
// depth, of the transaction that spent its funding output: the payer's own
// refund (nothing was settled; returns 0), or a commitment on the leg (the
// payee settled after announcing nothing). A commitment's output 0 is added
// to the successor's settled base so the payer never pays it twice; if that
// successor is already settled, the overpayment is returned with
// ErrSettlement for the dispute path.
func (p *Payer) ResolveLeg(ctx context.Context, leg uint32, txid chainhash.Hash, beef []byte, tracker chaintracker.ChainTracker) (paidSat uint64, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.legs[leg]
	if l == nil || !l.provisional {
		return 0, fmt.Errorf("%w: leg %d is not provisional", ErrState, leg)
	}
	refund, err := p.refundLocked(l)
	if err != nil {
		return 0, err
	}
	if txid == *refund.TxID() {
		if _, err := settle.VerifyAtomicBEEF(ctx, beef, &txid, tracker, p.t.Depth); err != nil {
			return 0, fmt.Errorf("%w: %w", ErrSettlement, err)
		}
		l.provisional = false
		return 0, nil
	}
	// Anything else spending the output carries the payer's signature over
	// a commitment: learn its seq from the payload in output 0, then check
	// it as a settlement (SPV to depth, input, payload, payee key, output 0).
	proof, err := settle.VerifyAtomicBEEF(ctx, beef, &txid, tracker, p.t.Depth)
	if err != nil {
		return 0, fmt.Errorf("%w: %w", ErrSettlement, err)
	}
	if len(proof.Tx.Outputs) < 1 || proof.Tx.Outputs[0].LockingScript == nil {
		return 0, fmt.Errorf("%w: output shape", ErrSettlement)
	}
	_, pl, err := settle.DecodeTokenLock(*proof.Tx.Outputs[0].LockingScript)
	if err != nil {
		return 0, fmt.Errorf("%w: %w", ErrSettlement, err)
	}
	if pl.Seq == 0 {
		return 0, fmt.Errorf("%w: payload seq 0", ErrSettlement)
	}
	out0, _, err := p.checkSettlement(ctx, l, &LegSettled{Leg: leg, Seq: pl.Seq, Txid: txid}, beef, tracker)
	if err != nil {
		return 0, err
	}
	l.provisional = false
	l.baseAfter += out0
	next := p.legs[leg+1]
	switch {
	case next == nil || !next.funded:
		// Not yet active: MarkFunded starts it from baseAfter.
	case next.settled:
		return out0, fmt.Errorf("%w: leg %d paid %d after announcing nothing, and leg %d is already settled", ErrSettlement, leg, out0, leg+1)
	default:
		next.SettledBase += out0
	}
	return out0, nil
}

func (p *Payer) checkSettlement(ctx context.Context, l *payerLeg, m *LegSettled, beef []byte, tracker chaintracker.ChainTracker) (uint64, *transaction.Transaction, error) {
	proof, err := settle.VerifyAtomicBEEF(ctx, beef, &m.Txid, tracker, p.t.Depth)
	if err != nil {
		return 0, nil, fmt.Errorf("%w: %w", ErrSettlement, err)
	}
	tx := proof.Tx
	if len(tx.Inputs) != 1 || tx.Inputs[0].SourceTXID == nil || *tx.Inputs[0].SourceTXID != l.Outpoint.Txid || tx.Inputs[0].SourceTxOutIndex != l.Outpoint.Index {
		return 0, nil, fmt.Errorf("%w: does not spend leg %d's funding output", ErrSettlement, l.Index)
	}
	if len(tx.Outputs) < 1 || len(tx.Outputs) > 2 || tx.Outputs[0].LockingScript == nil {
		return 0, nil, fmt.Errorf("%w: output shape", ErrSettlement)
	}
	_, pl, err := settle.DecodeTokenLock(*tx.Outputs[0].LockingScript)
	if err != nil {
		return 0, nil, fmt.Errorf("%w: %w", ErrSettlement, err)
	}
	if pl.ContractHash != p.t.ContractHash || pl.Seq != m.Seq {
		return 0, nil, fmt.Errorf("%w: payload names another contract or seq", ErrSettlement)
	}
	key, err := p.payeeKey(m.Seq)
	if err != nil {
		return 0, nil, err
	}
	want, err := settle.TokenLock(key, pl)
	if err != nil {
		return 0, nil, err
	}
	if !bytes.Equal(*tx.Outputs[0].LockingScript, *want) {
		return 0, nil, fmt.Errorf("%w: output 0 does not pay seq %d's key", ErrSettlement, m.Seq)
	}
	out0 := tx.Outputs[0].Satoshis
	if out0 < 1 || out0 > l.maxOut0() {
		return 0, nil, fmt.Errorf("%w: output 0 %d outside the leg", ErrSettlement, out0)
	}
	p.tokens[m.Txid] = true
	return out0, tx, nil
}
