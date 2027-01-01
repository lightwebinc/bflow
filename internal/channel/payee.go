package channel

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/settle"
)

// KeySource yields the payee's settlement key for a seq and its close key.
// A payee holding its key derives them (DeriverKeys); a verify-only agent
// reads them from the signed key windows claim pushes, each of which carries
// the close key.
type KeySource interface {
	// SettlementKey is the payee's "<channel_id> <seq>" key, seq 1 to
	// 0xFFFFFFFE.
	SettlementKey(seq uint32) (*ec.PublicKey, error)
	// CloseKey is the payee's "<channel_id> close" key, what the close
	// commitment (seq 0xFFFFFFFF) pays.
	CloseKey() (*ec.PublicKey, error)
}

// DeriverKeys derives settlement keys with the payee's deriver.
type DeriverKeys struct {
	Payee   keys.Deriver
	Payer   *ec.PublicKey
	Channel keys.ChannelID
}

// SettlementKey implements KeySource.
func (k DeriverKeys) SettlementKey(seq uint32) (*ec.PublicKey, error) {
	return keys.PayeeSettlementKey(k.Payee, k.Payer, k.Channel, seq)
}

// CloseKey implements KeySource.
func (k DeriverKeys) CloseKey() (*ec.PublicKey, error) {
	return keys.PayeeCloseKey(k.Payee, k.Payer, k.Channel)
}

// PayeePolicy holds the payee's parameters. Under a version 5 contract
// MinRefundBlocks, SafetyBlocks, BanBudget and ReanchorCapBp are the
// contract's party limits (contract.PartyLimitsOf), the same for both
// parties; under versions 3 and 4 they are the payee's own policy.
type PayeePolicy struct {
	// MinRefundBlocks: a leg's refund lock time must be at least this many
	// blocks above the tip when the payee counter-signs, so the payee has
	// time to settle before the refund matures. It must be at least
	// confirmation_depth + SafetyBlocks + 2, so a leg funded to depth has at
	// least one block in which commitments are accepted; NewPayee refuses
	// less. Default the larger of 6 and that bound.
	MinRefundBlocks uint32
	// SafetyBlocks: Accept refuses commitments on a leg (leg_refund_window,
	// not counted) once tip + 1 + SafetyBlocks reaches the leg's
	// refund_locktime, the height at which settle.Trigger's refund-safety
	// trigger with the same SafetyBlocks fires. Past it the payer can reclaim
	// the deposit before a settlement is mined, so nothing more is counted
	// as funding on that leg. At least 1; default 1. Set it equal to the
	// trigger's SafetyBlocks.
	SafetyBlocks uint32
	// Height is the chain tip source Accept reads for the refund window.
	// Optional: without it the payee uses the highest height it was told
	// (AckOpen, Progress, SetHeight), which a verify-only payee must keep
	// current with SetHeight.
	Height func() uint32
	// BanBudget: refusals attributable to the payer per period before the
	// channel's commitments are refused for the rest of the period. Default 3.
	BanBudget uint32
	// ReanchorCapBp, when set, is the most a re-anchor may carry into the
	// next leg, in basis points of the leg's deposit: SignReanchor refuses
	// one above it (ErrReanchorAboveCap). A version 5 contract's
	// settlement.reanchor_cap_bp; nil signs any (versions 3 and 4).
	ReanchorCapBp *uint64
	// Now is the clock; default time.Now.
	Now func() time.Time
}

// EnvelopeCheck verifies the lane envelope a commitment arrived in under the
// payer's identity key. Accept calls it lazily, only when a refusal is to be
// counted: an honest commitment rests on payer_sig and pays one ECDSA
// (docs/protocol.md "Commitments", the ban budget).
type EnvelopeCheck func() bool

// Attribution says where a refusal was counted.
type Attribution uint8

// Attributions.
const (
	// AttrNone: accepted, or a refusal that counts nowhere.
	AttrNone Attribution = iota
	// AttrChannel: the envelope verified under the payer's identity; the
	// channel's ban budget moved.
	AttrChannel
	// AttrConnection: the envelope did not verify (or there was none to
	// check); not attributable to the payer, so it counts against the
	// connection, never the channel.
	AttrConnection
)

// Accepted is an accepted commitment with what is needed to rebuild and
// complete its transaction.
type Accepted struct {
	Commitment Commitment
	Summary    Summary
	At         time.Time
	terms      Terms
	leg        Leg
	key        *ec.PublicKey
}

// Out0Sat is what the commitment pays the payee on its leg.
func (a *Accepted) Out0Sat() uint64 { return a.Commitment.CumulativeSat - a.leg.SettledBase }

// Tx rebuilds the commitment's unsigned transaction.
func (a *Accepted) Tx() (*transaction.Transaction, error) {
	return BuildCommitmentTx(&a.terms, &a.leg, a.Commitment.Seq, a.Commitment.CumulativeSat, a.Summary, a.key)
}

// Complete adds the payee's signature to an accepted commitment and returns
// the transaction, ready to broadcast (the payee may do this at any time;
// an honest payee broadcasts only its best). signer holds the payee's key:
// claim in bound mode, the station in sovereign mode.
func Complete(a *Accepted, signer keys.Deriver) (*transaction.Transaction, error) {
	if a == nil || signer == nil {
		return nil, fmt.Errorf("%w: nil commitment or signer", ErrState)
	}
	if !signer.IdentityKey().IsEqual(a.terms.Payee) {
		return nil, fmt.Errorf("%w: signer is not the contract's payee", ErrState)
	}
	tx, err := a.Tx()
	if err != nil {
		return nil, err
	}
	payeeSig, err := signFund(signer, a.terms.Payer, a.terms.Channel, a.leg.Index, tx)
	if err != nil {
		return nil, err
	}
	u, err := multisigUnlock(a.Commitment.PayerSig, payeeSig)
	if err != nil {
		return nil, err
	}
	tx.Inputs[0].UnlockingScript = u
	return tx, nil
}

type payeeLeg struct {
	Leg
	funded, frozen bool
	best           *Accepted
	// held are the commitments accepted on the leg that a settlement at the
	// settled floor may still take, in seq order (so in cumulative order):
	// the smallest whose cumulative is at least the floor (SettleChoice).
	// One below a summary floor already accepted can never be that one
	// again (floors only rise) and is dropped; the best is always held.
	held  []*Accepted
	first time.Time
	// baseAfter is the settled base the successor leg starts from, fixed
	// when the leg is frozen: the cumulative of the commitment the payee
	// settles it with, less the credit it returns to the payer with it
	// (SettleLeg), or the leg's own base when it had none. A re-anchor
	// signed on the leg fixes it at the re-anchor's cumulative.
	baseAfter uint64
	// seen is the cumulative of a settlement this side could not verify
	// (SettleUnseen), 0 otherwise.
	seen uint64
	// re is the re-anchor of this leg the payee has signed and not yet
	// completed or given up.
	re *payeeReanchor
	// reanchorOf, when not 0, says this leg is output 1 of that leg's
	// re-anchor settlement: it is funded by CompleteReanchor, never by
	// funding evidence.
	reanchorOf uint32
}

// Payee is the payee's side of one channel: it counter-signs refunds (with a
// signer), checks funding, verifies commitments cheapest first, keeps the
// best, rolls legs and completes settlements. Safe for concurrent use; one
// lock per channel.
type Payee struct {
	mu      sync.Mutex
	t       Terms
	ks      KeySource
	signer  keys.Deriver
	pol     PayeePolicy
	legs    map[uint32]*payeeLeg
	next    uint32
	active  uint32
	bestSeq uint32
	bestCum uint64
	best    *Accepted
	closed  bool
	bad     uint32
	ecdsa   uint64
	tip     uint32
	// acked is every funding outpoint whose refund this payee ever
	// counter-signed, kept for the life of the channel, legs given up
	// included: a second refund of the same output (another lock time, the
	// same leg keys) is never counter-signed.
	acked map[transaction.Outpoint]uint32
	// late is the total of late owed returns: the payer has them
	// back while the cumulative still counts them, so every commitment may
	// carry that much more above the floor (SetLate).
	late uint64
}

// SetLate raises the total of late owed returns to sat (never
// lowered): commitments may then be up to the floor plus sat plus the
// prepay cap.
func (p *Payee) SetLate(sat uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.late = max(p.late, sat)
}

// NewPayee starts the payee's side of c. signer may be nil (verify-only);
// ks may be nil only with a signer, when settlement keys are derived.
func NewPayee(c *contract.Contract, ks KeySource, signer keys.Deriver, pol PayeePolicy) (*Payee, error) {
	t, err := TermsOf(c)
	if err != nil {
		return nil, err
	}
	if signer != nil && !signer.IdentityKey().IsEqual(t.Payee) {
		return nil, fmt.Errorf("%w: signer is not the contract's payee", ErrState)
	}
	if ks == nil {
		if signer == nil {
			return nil, fmt.Errorf("%w: a verify-only payee needs a key source", ErrState)
		}
		ks = DeriverKeys{Payee: signer, Payer: t.Payer, Channel: t.Channel}
	}
	if pol.SafetyBlocks == 0 {
		pol.SafetyBlocks = 1
	}
	// A leg funded to depth must still have a block to serve in before the
	// refund window: open at tip h, funded to depth at h + depth, accepted
	// while tip + 1 + SafetyBlocks < refund_locktime.
	floor := uint64(t.Depth) + uint64(pol.SafetyBlocks) + 2
	if floor >= labchain.LockTimeThreshold {
		return nil, fmt.Errorf("%w: safety blocks %d with depth %d", ErrState, pol.SafetyBlocks, t.Depth)
	}
	switch {
	case pol.MinRefundBlocks == 0:
		pol.MinRefundBlocks = DefaultMinRefundBlocks(t.Depth, pol.SafetyBlocks)
	case uint64(pol.MinRefundBlocks) < floor:
		return nil, fmt.Errorf("%w: min refund blocks %d below depth %d + safety %d + 2", ErrState, pol.MinRefundBlocks, t.Depth, pol.SafetyBlocks)
	}
	if pol.BanBudget == 0 {
		pol.BanBudget = 3
	}
	if pol.Now == nil {
		pol.Now = time.Now
	}
	return &Payee{t: t, ks: ks, signer: signer, pol: pol, legs: map[uint32]*payeeLeg{}, next: 1}, nil
}

// DefaultMinRefundBlocks is a payee's MinRefundBlocks when none is
// configured: an open whose refund lock time is less than this above the
// tip is refused.
func DefaultMinRefundBlocks(depth, safetyBlocks uint32) uint32 {
	return uint32(max(6, uint64(depth)+uint64(safetyBlocks)+2))
}

// Terms returns the channel's terms.
func (p *Payee) Terms() Terms { return p.t }

// MinRefundBlocks is how far above the tip a CHANNEL_OPEN's refund lock
// time must be for AckOpen to take it (PayeePolicy.MinRefundBlocks with
// its default).
func (p *Payee) MinRefundBlocks() uint32 { return p.pol.MinRefundBlocks }

// AckOpen checks CHANNEL_OPEN at lab height and counter-signs the refund:
// the contract, the leg number, the deposit and fee, a
// height lock time far enough ahead, and a refund byte-identical to the one
// this side rebuilds (one input on the funding outpoint with nSequence
// 0xFFFFFFFE, nLockTime = refund_locktime, one P2PKH output to the payer's
// refund key, fee at most settle_fee_sat), carrying the payer's valid
// signature. It needs the payee's signer.
func (p *Payee) AckOpen(o *Open, height uint32) (*OpenAck, error) {
	if o == nil {
		return nil, fmt.Errorf("%w: nil open", ErrOpen)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	replace := p.replaceableLocked(o, height)
	switch {
	case p.signer == nil:
		return nil, fmt.Errorf("%w: verify-only payee cannot counter-sign", ErrState)
	case p.closed:
		return nil, fmt.Errorf("%w: channel closed", ErrState)
	case o.ContractHash != p.t.ContractHash:
		return nil, fmt.Errorf("%w: contract hash", ErrOpen)
	case o.Leg != p.next && !replace:
		return nil, fmt.Errorf("%w: leg %d, want %d", ErrOpen, o.Leg, p.next)
	case p.pendingLocked() && !replace:
		// At most one acked, unfunded leg at a time: each open costs an
		// ECDSA verify, a signature and state, and a funded leg k+2 beside
		// an unfunded k+1 would wedge Freeze(k). A payer that never funds
		// its pending leg cannot open another on this channel (bflow; a
		// commercial build may expire and replace it).
		return nil, fmt.Errorf("%w: leg %d is awaiting funding", ErrOpen, p.next-1)
	case o.DepositSat < 1 || o.DepositSat > contract.MaxMoneySat || o.SettleFeeSat >= o.DepositSat:
		return nil, fmt.Errorf("%w: deposit %d with fee %d", ErrOpen, o.DepositSat, o.SettleFeeSat)
	case o.RefundLockTime >= labchain.LockTimeThreshold:
		return nil, fmt.Errorf("%w: refund lock time %d is not a height", ErrOpen, o.RefundLockTime)
	case uint64(o.RefundLockTime) < uint64(height)+uint64(p.pol.MinRefundBlocks):
		return nil, fmt.Errorf("%w: refund lock time %d, want at least %d", ErrOpen, o.RefundLockTime, uint64(height)+uint64(p.pol.MinRefundBlocks))
	case len(o.RefundTx) > MaxRefundTxBytes:
		return nil, fmt.Errorf("%w: refund is %d bytes", ErrRefund, len(o.RefundTx))
	}
	if err := p.checkReanchorOpenLocked(o); err != nil {
		return nil, err
	}
	for _, l := range p.legs {
		if l.Outpoint == o.FundingOutpoint {
			return nil, fmt.Errorf("%w: funding outpoint already used by leg %d", ErrOpen, l.Index)
		}
	}
	if was, ok := p.acked[o.FundingOutpoint]; ok {
		// A leg given up (a re-anchor not completed) left a counter-signed
		// refund of this output with the payer. A second one, at another
		// lock time, would let the payer take the deposit back at the
		// earlier of the two while this side counts on the later.
		return nil, fmt.Errorf("%w: a refund of this funding outpoint was already counter-signed (leg %d)", ErrOpen, was)
	}
	lk, err := keys.PayeeLegKeys(p.signer, p.t.Payer, p.t.Channel, o.Leg)
	if err != nil {
		return nil, err
	}
	leg := Leg{
		Index: o.Leg, Keys: lk, Outpoint: o.FundingOutpoint, DepositSat: o.DepositSat,
		SettleFeeSat: o.SettleFeeSat, RefundLockTime: o.RefundLockTime,
	}
	got, err := transaction.NewTransactionFromBytes(o.RefundTx)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrRefund, err)
	}
	if len(got.Outputs) != 1 {
		return nil, fmt.Errorf("%w: %d outputs", ErrRefund, len(got.Outputs))
	}
	refundSat := got.Outputs[0].Satoshis
	if refundSat < 1 || refundSat > o.DepositSat || o.DepositSat-refundSat > o.SettleFeeSat {
		return nil, fmt.Errorf("%w: refunds %d of %d with fee at most %d", ErrRefund, refundSat, o.DepositSat, o.SettleFeeSat)
	}
	want, err := BuildRefundTx(&leg, refundSat)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(want.Bytes(), o.RefundTx) {
		return nil, fmt.Errorf("%w: not the leg's refund (input, sequence, lock time or destination)", ErrRefund)
	}
	if err := verifyFund(lk.PayerFund, want, o.PayerRefundSig); err != nil {
		return nil, fmt.Errorf("%w: payer refund signature: %w", ErrRefund, err)
	}
	sig, err := signFund(p.signer, p.t.Payer, p.t.Channel, o.Leg, want)
	if err != nil {
		return nil, err
	}
	p.legs[o.Leg] = &payeeLeg{Leg: leg, reanchorOf: o.ReanchorOf}
	if p.acked == nil {
		p.acked = map[transaction.Outpoint]uint32{}
	}
	p.acked[o.FundingOutpoint] = o.Leg
	p.next = o.Leg + 1
	p.observeLocked(height)
	return &OpenAck{Leg: o.Leg, PayeeRefundSig: sig}, nil
}

// replaceableLocked reports whether o replaces the pending leg: the
// last leg is counter-signed and unfunded, its refund lock time is now too
// near the tip for this side to counter-sign it (so it can never be
// funded safely), and o is a plain open of the same index on another
// funding output. The old output stays in acked: no second refund of it is
// ever counter-signed. The replacement's own refund lock time must be at
// least twice MinRefundBlocks above the tip, so a payer cannot make the leg
// replaceable again a block later and have a refund signed every block.
// Whatever happens to the old leg is the payer's own:
// this side counts only the output it holds, and the old refund returns
// the old deposit, if it is ever funded, to the payer alone.
func (p *Payee) replaceableLocked(o *Open, height uint32) bool {
	if p.next < 2 || o.Leg != p.next-1 || o.ReanchorOf != 0 {
		return false
	}
	l := p.legs[o.Leg]
	return l != nil && !l.funded && l.reanchorOf == 0 && l.Outpoint != o.FundingOutpoint &&
		uint64(l.RefundLockTime) < uint64(height)+uint64(p.pol.MinRefundBlocks) &&
		uint64(o.RefundLockTime) >= uint64(height)+2*uint64(p.pol.MinRefundBlocks)
}

// Funded checks CHANNEL_FUNDED: the funding transaction
// SPV-verified to confirmation_depth, its output the leg's 2-of-2 for the
// deposit. A shallow proof is refused with a retryable error
// (settle.Retryable). The first funded leg becomes active; a later one
// waits for Freeze.
func (p *Payee) Funded(ctx context.Context, f *Funded, tracker chaintracker.ChainTracker) error {
	if f == nil {
		return fmt.Errorf("%w: nil message", ErrFunding)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.legs[f.Leg]
	if l == nil || l.funded || l.reanchorOf != 0 {
		return fmt.Errorf("%w: leg %d is not awaiting funding", ErrState, f.Leg)
	}
	tx, err := verifyFunding(ctx, &l.Leg, f.AtomicBEEF, tracker, p.t.Depth)
	if err != nil {
		return err
	}
	l.FundingTx = tx
	l.funded = true
	p.maybeActivateLocked(f.Leg)
	return nil
}

// pendingLocked reports whether the last opened leg is still unfunded.
func (p *Payee) pendingLocked() bool {
	l := p.legs[p.next-1]
	return l != nil && !l.funded
}

// maybeActivateLocked makes a newly funded leg active when no leg is: the
// first leg, or the successor of a leg settled with none funded behind it
// (SettleLeg). A later leg otherwise waits for Freeze.
func (p *Payee) maybeActivateLocked(idx uint32) {
	if p.active != 0 || p.closed {
		return
	}
	if prev := p.legs[idx-1]; prev != nil && !prev.frozen {
		return
	}
	p.activateLocked(idx)
}

// activateLocked makes idx active, starting it from its frozen
// predecessor's settled base.
func (p *Payee) activateLocked(idx uint32) {
	if prev := p.legs[idx-1]; prev != nil && prev.frozen {
		p.legs[idx].SettledBase = prev.baseAfter
	}
	p.active = idx
}

// freezeLocked ends l at its best: Accept refuses it from here on
// (leg_frozen), so the commitment settled is the one recorded.
func (p *Payee) freezeLocked(l *payeeLeg) {
	l.frozen = true
	l.baseAfter = l.SettledBase
	if l.best != nil {
		l.baseAfter = l.best.Commitment.CumulativeSat
	}
}

// holdLocked keeps a just accepted on the leg for SettleChoice and drops
// what can no longer be chosen: a commitment below the floor of a summary
// accepted since (floors only rise), and past MaxHeld the oldest.
func (l *payeeLeg) holdLocked(a *Accepted) {
	floor := a.Summary.FloorSat
	kept := l.held[:0]
	for _, h := range l.held {
		if h.Commitment.CumulativeSat >= floor {
			kept = append(kept, h)
		}
	}
	l.held = append(kept, a)
	if n := len(l.held); n > MaxHeld {
		l.held = append([]*Accepted(nil), l.held[n-MaxHeld:]...)
	}
}

// MaxHeld bounds the commitments a payee holds per leg for a settlement at
// the settled floor: a payer signs one per period at most, and one whose
// cumulative is below a later summary's floor is dropped, so at most about
// prepay_cap_sat over one period's spend are ever held.
const MaxHeld = 256

// SettleChoice is the commitment a payee-initiated settlement of leg takes
// at the settled floor floorSat: the smallest held whose cumulative
// is at least the floor, so the least unused credit is paid; when none
// reaches the floor (the payer fell behind), the best. Nil when the leg
// holds none. It changes nothing: SettleLeg does.
func (p *Payee) SettleChoice(leg uint32, floorSat uint64) *Accepted {
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.legs[leg]
	if l == nil {
		return nil
	}
	for _, h := range l.held {
		if h.Commitment.CumulativeSat >= floorSat {
			return h
		}
	}
	return l.best
}

// heldLocked is leg l's held commitment of seq, or nil.
func (l *payeeLeg) heldLocked(seq uint32) *Accepted {
	for _, h := range l.held {
		if h.Commitment.Seq == seq {
			return h
		}
	}
	if l.best != nil && l.best.Commitment.Seq == seq {
		return l.best
	}
	return nil
}

// Enforceable is what the payee can take on chain without the payer: the
// active leg's best commitment, or, with none on it, the settled base it
// starts from (what the settlements before it paid, net of credit
// returned). While a re-anchor of the active leg is signed the best still
// counts, prepaid credit included: until the re-anchor is mined the
// payee can settle the leg with the best, and if the payer completes the
// re-anchor instead, which pays the settled floor, the credit above it
// stays the payer's in the leg it makes. The gate's funded predicate reads
// it (BestSat): credit a settlement returned, or did not take, no longer
// funds service.
func (p *Payee) Enforceable() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	if l := p.legs[p.active]; l != nil {
		switch {
		case l.re != nil && l.best != nil:
			return max(l.baseAfter, l.best.Commitment.CumulativeSat)
		case l.re != nil:
			return l.baseAfter
		case l.best != nil:
			return l.best.Commitment.CumulativeSat
		}
		return l.SettledBase
	}
	// No active leg: the net of the last one settled. An earlier leg's may be
	// higher: a roll's credit, returned since.
	var last *payeeLeg
	for _, l := range p.legs {
		if l.frozen && (last == nil || l.Index > last.Index) {
			last = l
		}
	}
	if last == nil {
		return 0
	}
	return last.baseAfter
}

// observeLocked raises the payee's view of the tip.
func (p *Payee) observeLocked(h uint32) {
	if h > p.tip {
		p.tip = h
	}
}

// heightLocked is the tip the refund window is measured against.
func (p *Payee) heightLocked() uint32 {
	if p.pol.Height != nil {
		p.observeLocked(p.pol.Height())
	}
	return p.tip
}

// Tip is the highest chain tip the payee has been told or has read.
func (p *Payee) Tip() uint32 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.tip
}

// SetHeight tells the payee the chain tip (it only ever rises). A payee
// without PayeePolicy.Height calls it as blocks arrive.
func (p *Payee) SetHeight(h uint32) {
	p.mu.Lock()
	p.observeLocked(h)
	p.mu.Unlock()
}

// InstallLeg installs a funded leg vouched for by the key holder (the
// verify-only agent's LegDescriptor): the caller has verified the
// descriptor's signature under the pinned payee identity.
func (p *Payee) InstallLeg(l Leg) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case p.closed:
		return fmt.Errorf("%w: channel closed", ErrState)
	case l.Index != p.next:
		return fmt.Errorf("%w: leg %d, want %d", ErrOpen, l.Index, p.next)
	case l.Keys.PayerFund == nil || l.Keys.PayeeFund == nil || l.Keys.PayerChange == nil || l.Keys.PayerRefund == nil:
		return fmt.Errorf("%w: missing leg key", ErrOpen)
	case l.DepositSat < 1 || l.DepositSat > contract.MaxMoneySat || l.SettleFeeSat >= l.DepositSat:
		return fmt.Errorf("%w: deposit %d with fee %d", ErrOpen, l.DepositSat, l.SettleFeeSat)
	case l.RefundLockTime == 0 || l.RefundLockTime >= labchain.LockTimeThreshold:
		return fmt.Errorf("%w: refund lock time %d is not a height", ErrOpen, l.RefundLockTime)
	}
	p.legs[l.Index] = &payeeLeg{Leg: l, funded: true}
	p.next++
	p.maybeActivateLocked(l.Index)
	return nil
}

// Accept verifies a commitment against the payee's cached reconciled summary
// s for it, cheapest check first, and keeps it as the best:
//
//  1. channel open, ban budget not exhausted;
//  2. channel id, leg active, funded and not frozen;
//  3. seq above the best, cumulative at least the best;
//  4. output 0 positive and at most deposit - settle_fee_sat;
//  5. payer_sig strict DER with low S;
//  6. usage_summary_hash equals s.Hash (a compare, never a rebuild);
//  7. s.FloorSat <= cumulative <= s.FloorSat + prepay_cap_sat;
//  8. ECDSA over the rebuilt sighash under the payer's funding key.
//
// (Frame bounds, canonical parse and the lane replay window come before, in
// internal/lane.) A refusal is counted against the channel only if env reports
// the lane envelope verifies under the payer's identity; otherwise against
// the connection. A close (seq 0xFFFFFFFF) passes the same checks and closes
// the channel.
func (p *Payee) Accept(cm *Commitment, s Summary, env EnvelopeCheck) (Attribution, error) {
	if cm == nil {
		return AttrNone, fmt.Errorf("%w: nil commitment", ErrUnknown)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	// An exact retransmission of the leg's best (its COMMITMENT_RESULT was
	// lost) is answered accepted again, without ECDSA and without counting:
	// a fresh, validly signed envelope passes the lane replay window, so
	// this is the only place it can be recognized.
	if l := p.legs[cm.Leg]; l != nil && l.best != nil && sameCommitment(&l.best.Commitment, cm) {
		return AttrNone, nil
	}
	if p.closed {
		return AttrNone, ErrClosed
	}
	if p.bad >= p.pol.BanBudget {
		return AttrNone, ErrBanned
	}
	a, err := p.checkLocked(cm, s)
	if err != nil {
		if !countable(err) {
			return AttrNone, err
		}
		if env != nil && env() {
			p.bad++
			return AttrChannel, err
		}
		return AttrConnection, err
	}
	l := p.legs[cm.Leg]
	if l.first.IsZero() {
		l.first = a.At
	}
	l.best = a
	l.holdLocked(a)
	p.best = a
	p.bestSeq, p.bestCum = cm.Seq, cm.CumulativeSat
	if cm.Seq == settle.SeqClose {
		p.closed = true
	}
	return AttrNone, nil
}

func (p *Payee) checkLocked(cm *Commitment, s Summary) (*Accepted, error) {
	// 2. channel, leg.
	if cm.Channel != p.t.Channel {
		return nil, ErrUnknown
	}
	l := p.legs[cm.Leg]
	switch {
	case l == nil:
		return nil, fmt.Errorf("%w: leg %d unknown", ErrLegInactive, cm.Leg)
	case l.frozen:
		return nil, fmt.Errorf("%w: leg %d", ErrLegFrozen, cm.Leg)
	case !l.funded:
		return nil, fmt.Errorf("%w: leg %d", ErrLegNotFunded, cm.Leg)
	case cm.Leg != p.active:
		return nil, fmt.Errorf("%w: leg %d, active %d", ErrLegInactive, cm.Leg, p.active)
	}
	// 2b. the refund window: past it the payer can reclaim the deposit
	// before a settlement is mined, so nothing more counts as funding here.
	if h := p.heightLocked(); uint64(h)+1+uint64(p.pol.SafetyBlocks) >= uint64(l.RefundLockTime) {
		return nil, fmt.Errorf("%w: leg %d at tip %d, refund lock time %d", ErrLegRefundWindow, cm.Leg, h, l.RefundLockTime)
	}
	// 3. monotonicity.
	if cm.Seq == 0 || cm.Seq <= p.bestSeq {
		return nil, fmt.Errorf("%w: %d, best %d", ErrSeq, cm.Seq, p.bestSeq)
	}
	if cm.CumulativeSat < p.bestCum && cm.Seq != settle.SeqClose {
		// The close pays the settled floor, not the credit signed before it:
		// it may be below the best, never below its summary's floor.
		return nil, fmt.Errorf("%w: %d, best %d", ErrCumulative, cm.CumulativeSat, p.bestCum)
	}
	// 4. the leg's bounds.
	if cm.CumulativeSat <= l.SettledBase {
		return nil, fmt.Errorf("%w: cumulative %d, settled base %d", ErrOut0, cm.CumulativeSat, l.SettledBase)
	}
	if cm.CumulativeSat-l.SettledBase > l.maxOut0() {
		return nil, fmt.Errorf("%w: output 0 %d, at most %d", ErrAboveDeposit, cm.CumulativeSat-l.SettledBase, l.maxOut0())
	}
	// 5. signature encoding.
	sig, err := keys.ParseSignature(cm.PayerSig)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrSigEncoding, err)
	}
	// 6. summary.
	if cm.SummaryHash != s.Hash {
		return nil, ErrSummary
	}
	// 7. floor and headroom.
	if cm.CumulativeSat < s.FloorSat {
		return nil, fmt.Errorf("%w: %d below %d", ErrBelowFloor, cm.CumulativeSat, s.FloorSat)
	}
	if cm.CumulativeSat-s.FloorSat > p.t.PrepayCapSat+p.late && !ZeroOwedClose(cm.Seq, cm.CumulativeSat, l.SettledBase, s.FloorSat) {
		return nil, fmt.Errorf("%w: %d above %d plus %d (and %d late)", ErrAboveCap, cm.CumulativeSat, s.FloorSat, p.t.PrepayCapSat, p.late)
	}
	// 8. the signature, over the transaction paying the payee's key for the
	// seq: "<channel_id> <seq>", or "<channel_id> close" for the close.
	var key *ec.PublicKey
	if cm.Seq == settle.SeqClose {
		key, err = p.ks.CloseKey()
	} else {
		key, err = p.ks.SettlementKey(cm.Seq)
	}
	if err != nil || key == nil {
		return nil, fmt.Errorf("%w: seq %d: %v", ErrKeyUnknown, cm.Seq, err)
	}
	a := &Accepted{Commitment: *cm, Summary: s, terms: p.t, leg: l.Leg, key: key}
	a.Commitment.PayerSig = append([]byte(nil), cm.PayerSig...)
	tx, err := a.Tx()
	if err != nil {
		return nil, err
	}
	sh, err := sighash0(tx)
	if err != nil {
		return nil, err
	}
	p.ecdsa++
	if !sig.Verify(sh, l.Keys.PayerFund) {
		return nil, ErrSignature
	}
	a.At = p.pol.Now()
	return a, nil
}

// sameCommitment reports whether b is byte for byte the commitment a.
func sameCommitment(a, b *Commitment) bool {
	return a.Channel == b.Channel && a.Leg == b.Leg && a.Seq == b.Seq && a.CumulativeSat == b.CumulativeSat &&
		a.SummaryHash == b.SummaryHash && bytes.Equal(a.PayerSig, b.PayerSig)
}

// ResetPeriod starts a new ban-budget period.
func (p *Payee) ResetPeriod() {
	p.mu.Lock()
	p.bad = 0
	p.mu.Unlock()
}

// Best is the best accepted commitment across legs (what the funded
// predicate reads), or nil.
func (p *Payee) Best() *Accepted {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.best
}

// BestOnLeg is leg's best accepted commitment, or nil.
func (p *Payee) BestOnLeg(leg uint32) *Accepted {
	p.mu.Lock()
	defer p.mu.Unlock()
	if l := p.legs[leg]; l != nil {
		return l.best
	}
	return nil
}

// ActiveLeg is the leg commitments are accepted on (0 before any is funded).
func (p *Payee) ActiveLeg() uint32 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.active
}

// Closed reports whether a close commitment has been accepted.
func (p *Payee) Closed() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.closed
}

// ECDSAVerifies counts step-8 signature verifications (for the
// cheap-checks-first tests and for metrics).
func (p *Payee) ECDSAVerifies() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.ecdsa
}

// CompleteBest completes the best commitment with the payee's signer, for
// broadcast. Broadcasting a commitment spends its leg's funding output, so
// CompleteBest ends that leg first when it is still open (as SettleLeg):
// no later commitment on it is accepted or counted as funding. Use Complete
// on an Accepted to build a transaction without settling.
func (p *Payee) CompleteBest() (*transaction.Transaction, error) {
	p.mu.Lock()
	best, signer := p.best, p.signer
	if best != nil && signer != nil {
		if l := p.legs[best.leg.Index]; l != nil && !l.frozen && l.best == best && best.leg.Index == p.active {
			p.settleLocked(l)
		}
	}
	p.mu.Unlock()
	if best == nil {
		return nil, fmt.Errorf("%w: no commitment", ErrState)
	}
	return Complete(best, signer)
}

// SettleLeg ends the active leg without requiring a funded successor
// (a payer that never opens leg k+1 is settled at the
// refund-safety trigger at the latest). Like Freeze it fixes the leg and
// refuses later commitments on it (leg_frozen, not counted), so Best stops
// moving; the returned commitment is the one to complete and broadcast (nil
// when the leg had none). If leg k+1 is already funded it becomes active;
// otherwise no leg is active until one is funded, and that leg starts from
// this settlement's net (the same base the payer derives from the mined
// settlement and refund in LegSettled).
//
// It settles at seq, a commitment held on the leg (SettleChoice: the
// smallest at or above the settled floor), or 0 when the leg holds none,
// and returns refundSat of it to the payer as credit it did not use:
// the successor starts from the commitment's cumulative less refundSat, the
// net the payee keeps. refundSat is at most the commitment's cumulative
// (credit an earlier roll carried is returned from that roll's token too);
// the payee must then send it (CreditRefund) and name it in
// LEG_SETTLED, which the payer verifies on chain before it moves on.
func (p *Payee) SettleLeg(leg, seq uint32, refundSat uint64) (*Accepted, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.legs[leg]
	if l == nil || leg != p.active || l.frozen {
		return nil, fmt.Errorf("%w: leg %d is not the active open leg", ErrState, leg)
	}
	a, err := l.settleAtLocked(seq, refundSat)
	if err != nil {
		return nil, err
	}
	l.freezeAtLocked(a, refundSat)
	p.leaveFrozenLocked(l)
	return a, nil
}

// SettleUnseen ends the active leg of a verify-only payee at a commitment it
// could not verify: the key holder no longer has the summary the commitment
// is over, and names it settled in a signed LEG_SETTLED. cumulativeSat is
// what the payer signed, net what the key holder keeps of it, the base the
// leg after starts from: a wrong one fails that leg's first commitment. The
// key holder took the commitment, so seq and cumulativeSat are the best seen.
func (p *Payee) SettleUnseen(leg, seq uint32, cumulativeSat, net uint64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.legs[leg]
	switch {
	case p.signer != nil:
		return fmt.Errorf("%w: a payee with its key verifies what it settles", ErrState)
	case l == nil || leg != p.active || l.frozen || p.closed:
		return fmt.Errorf("%w: leg %d is not the active open leg", ErrState, leg)
	case cumulativeSat <= l.SettledBase || cumulativeSat-l.SettledBase > l.maxOut0() || net > cumulativeSat:
		return fmt.Errorf("%w: leg %d settled at %d, net %d, from base %d", ErrState, leg, cumulativeSat, net, l.SettledBase)
	}
	l.frozen, l.seen, l.baseAfter = true, cumulativeSat, net
	p.bestSeq, p.bestCum = max(p.bestSeq, seq), max(p.bestCum, cumulativeSat)
	p.leaveFrozenLocked(l)
	return nil
}

// settleAtLocked checks a settlement of l at seq returning refundSat.
func (l *payeeLeg) settleAtLocked(seq uint32, refundSat uint64) (*Accepted, error) {
	if seq == 0 {
		// Nothing settled on the leg; credit an earlier roll carried as its
		// base may still be returned.
		if refundSat > l.SettledBase {
			return nil, fmt.Errorf("%w: returning %d of leg %d's base %d", ErrState, refundSat, l.Index, l.SettledBase)
		}
		return nil, nil
	}
	a := l.heldLocked(seq)
	switch {
	case a == nil:
		return nil, fmt.Errorf("%w: leg %d holds no commitment of seq %d", ErrState, l.Index, seq)
	case refundSat > a.Commitment.CumulativeSat:
		return nil, fmt.Errorf("%w: returning %d of the %d seq %d has paid in all", ErrState, refundSat, a.Commitment.CumulativeSat, seq)
	}
	return a, nil
}

// freezeAtLocked fixes the frozen leg l's settlement at a, refundSat of it
// returned.
func (l *payeeLeg) freezeAtLocked(a *Accepted, refundSat uint64) {
	l.frozen = true
	l.baseAfter = l.SettledBase - refundSat
	if a != nil {
		l.baseAfter = a.Commitment.CumulativeSat - refundSat
	}
}

func (p *Payee) settleLocked(l *payeeLeg) {
	p.freezeLocked(l)
	p.leaveFrozenLocked(l)
}

// Net is what the payee keeps of the frozen leg, the base the leg after it
// starts from: its settlement's cumulative less the credit returned.
// ok is false for a leg not frozen.
func (p *Payee) Net(leg uint32) (uint64, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if l := p.legs[leg]; l != nil && l.frozen {
		return l.baseAfter, true
	}
	return 0, false
}

// Base is the cumulative leg started from, when the leg is known.
func (p *Payee) Base(leg uint32) (uint64, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if l := p.legs[leg]; l != nil {
		return l.SettledBase, true
	}
	return 0, false
}

// FundingTxid is the txid of leg's funding outpoint, when the leg is known:
// for a leg a re-anchor made, the re-anchor settlement of the leg before.
func (p *Payee) FundingTxid(leg uint32) (chainhash.Hash, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if l := p.legs[leg]; l != nil {
		return l.Outpoint.Txid, true
	}
	return chainhash.Hash{}, false
}

// Rebase records that the frozen leg's net, what the payee keeps of it and
// the leg after it starts from, is cumulativeSat: settled on chain by
// another spend than the one the payee chose (the re-anchor it had signed,
// which pays the settled floor, mined in place of the commitment it settled
// the leg with after giving the re-anchor up), or settled with a credit
// refund that changed before LEG_SETTLED named it (the chain refused
// it and it was built again, or nothing was sent). The net may be below
// the leg's base (credit an earlier roll carried, returned) and is at most
// what the leg holds in all. It is refused once the leg after it holds a
// commitment, which was signed on the old base.
func (p *Payee) Rebase(leg uint32, cumulativeSat uint64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.rebaseLocked(leg, cumulativeSat)
}

func (p *Payee) rebaseLocked(leg uint32, cumulativeSat uint64) error {
	l := p.legs[leg]
	if l == nil || !l.frozen {
		return fmt.Errorf("%w: leg %d is not settled", ErrState, leg)
	}
	top := max(l.SettledBase, l.seen)
	if l.best != nil {
		top = max(top, l.best.Commitment.CumulativeSat)
	}
	if cumulativeSat > top {
		return fmt.Errorf("%w: leg %d net %d above the %d it holds", ErrState, leg, cumulativeSat, top)
	}
	if next := p.legs[leg+1]; next != nil && p.active == leg+1 {
		if next.best != nil {
			return fmt.Errorf("%w: leg %d holds commitments on the old base", ErrState, leg+1)
		}
		next.SettledBase = cumulativeSat
	}
	l.baseAfter = cumulativeSat
	return nil
}

// RebaseOver is Rebase where legs after leg may be ended already, each with
// nothing settled and nothing returned: each then ends where it starts, at
// the new net, and so does the base of the leg after them.
func (p *Payee) RebaseOver(leg uint32, cumulativeSat uint64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	last, empty := leg, []*payeeLeg(nil)
	for l := p.legs[leg+1]; l != nil && l.frozen; l = p.legs[last+1] {
		if l.best != nil || l.reanchorOf != 0 || l.baseAfter != l.SettledBase {
			return fmt.Errorf("%w: leg %d was settled on the old base", ErrState, l.Index)
		}
		empty, last = append(empty, l), l.Index
	}
	next := p.legs[last+1]
	if next != nil && p.active == last+1 && next.best != nil {
		return fmt.Errorf("%w: leg %d holds commitments on the old base", ErrState, last+1)
	}
	if err := p.rebaseLocked(leg, cumulativeSat); err != nil || len(empty) == 0 {
		return err
	}
	for _, l := range empty {
		l.SettledBase, l.baseAfter = cumulativeSat, cumulativeSat
	}
	if next != nil && p.active == last+1 {
		next.SettledBase = cumulativeSat
	}
	return nil
}

// leaveFrozenLocked moves on from the frozen active leg l: to its funded
// successor, or to no active leg.
func (p *Payee) leaveFrozenLocked(l *payeeLeg) {
	if next := p.legs[l.Index+1]; next != nil && next.funded && !p.closed {
		p.activateLocked(l.Index + 1)
		return
	}
	p.active = 0
}

// Freeze ends leg: it requires the next leg funded to
// depth, freezes leg at its best commitment (later commitments on it are
// refused leg_frozen and not counted), sets the next leg's settled base to
// that commitment's cumulative (prepaid credit included: it carries forward
// as credit the next leg's commitments count on, and what is left of it at
// the end is returned, CreditDue), and makes the next leg active. The payer
// moves to the next leg on this settlement before it is mined only because
// it is the best (Payer.LeaveLeg). SettleLeg is the same without a
// funded successor. It returns the best commitment to
// complete and broadcast, or nil when the leg had none (the payer's refund
// then recovers its deposit).
func (p *Payee) Freeze(leg uint32) (*Accepted, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.legs[leg]
	if l == nil || leg != p.active || l.frozen || p.closed {
		return nil, fmt.Errorf("%w: leg %d is not the active open leg", ErrState, leg)
	}
	next := p.legs[leg+1]
	if next == nil || !next.funded {
		return nil, fmt.Errorf("%w: leg %d is not funded to depth", ErrState, leg+1)
	}
	p.freezeLocked(l)
	p.activateLocked(leg + 1)
	return l.best, nil
}

// Progress reports leg's state for the settlement triggers
// (settle.Trigger.Evaluate) at lab height, with the units since the last
// settlement, which the meter side supplies.
func (p *Payee) Progress(leg uint32, height uint32, unitsSinceSettle uint64) (settle.Progress, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.legs[leg]
	if l == nil {
		return settle.Progress{}, fmt.Errorf("%w: no leg %d", ErrState, leg)
	}
	p.observeLocked(height)
	var out0 uint64
	if l.best != nil {
		out0 = l.best.Commitment.CumulativeSat - l.SettledBase
	}
	return settle.Progress{
		LegStart: l.first, Now: p.pol.Now(), OwedSinceSettleSat: out0, UnitsSinceSettle: unitsSinceSettle,
		Height: height, RefundLockTime: l.RefundLockTime, RemainingDepositSat: l.maxOut0() - out0,
	}, nil
}
