package channel

import (
	"bytes"
	"context"
	"fmt"
	"math"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"

	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/settle"
)

// Prepaid credit (R308, design decision F9). A commitment is the settled
// floor plus prepaid credit; settlement pays the floor, and credit the payee
// took on chain without using it goes back to the payer. A payee settles
// what it initiates (a refund-safety settlement, a re-anchor given up) at
// the smallest commitment at or above its settled floor and returns the
// excess in a credit refund: one transaction spending the settlement's
// commitment token (and, at the close, earlier tokens of the channel) to
// the payer's "<channel_id> credit-refund <leg>" key, with the payee's change to
// its own "<channel_id> credit <leg>" key. LEG_SETTLED names it, and the
// payer verifies it on chain before it counts the leg as settled: the leg
// after it starts from what the payee kept.

// Credit refund sizes, rounded up: a token input with its PushDrop unlock
// (one signature) and a P2PKH output, over a base of version, counts and
// lock time.
const (
	creditInputBytes  = 115
	creditOutputBytes = 34
	creditBaseBytes   = 11
)

// MaxCreditFeePerKB bounds a credit refund's fee rate: the fee comes out of
// the payer's refund when the payee's own share does not cover it, so a
// payee's rate above it is not honored (stations clamp to it) and a payer
// counts the fee at most at it when it checks what came back.
const MaxCreditFeePerKB = 1000

// CreditFee is the fee of a credit refund spending inputs tokens to outputs
// P2PKH outputs at perKB sat per 1000 bytes, rounded up.
func CreditFee(inputs, outputs int, perKB uint64) uint64 {
	size := uint64(creditBaseBytes + creditInputBytes*inputs + creditOutputBytes*outputs)
	if perKB > math.MaxUint64/size {
		return math.MaxUint64
	}
	return (size*perKB + 999) / 1000
}

// CreditSplit divides inSat of tokens, spent by inputs inputs, between the
// payer and the payee when dueSat of it is the payer's unused credit, at
// perKB: the payer gets dueSat (at most inSat) and the payee pays the fee
// from what is its own, with its change when that is at least DustSat (a
// smaller rest goes to the fee). When what is the payee's does not cover
// the fee, the payer's refund carries the rest of it. ok is false when the
// refund would be below DustSat: the credit is then not sent (the caller
// records it).
func CreditSplit(inSat, dueSat uint64, inputs int, perKB uint64) (refundSat, changeSat uint64, ok bool) {
	due := min(dueSat, inSat)
	fee1, fee2 := CreditFee(inputs, 1, perKB), CreditFee(inputs, 2, perKB)
	own := inSat - due
	switch {
	case fee2 <= math.MaxUint64-DustSat && own >= fee2+DustSat:
		refundSat, changeSat = due, own-fee2
	case own >= fee1:
		refundSat = due
	case inSat > fee1:
		refundSat = inSat - fee1
	}
	return refundSat, changeSat, refundSat >= DustSat
}

// CreditRefund is a credit refund to build: the tokens it spends (each a
// commitment token of the payee's, output 0 of a settlement, with its key
// id and the payer as counterparty) and its two outputs.
type CreditRefund struct {
	Tokens    []settle.WalletInput
	PayerKey  *ec.PublicKey // the payer's "<channel_id> credit-refund <leg>" key
	RefundSat uint64
	ChangeKey *ec.PublicKey // the payee's "<channel_id> credit <leg>" key; nil with no change
	ChangeSat uint64
}

// BuildCreditRefund builds and signs a credit refund with the payee's
// deriver: output 0 pays the payer RefundSat, output 1, when ChangeSat is
// not 0, the payee's change. Each input is checked to be a token locked to
// the deriver's key under its key id (settle.AddTokenInput).
func BuildCreditRefund(d keys.Deriver, r CreditRefund) (*transaction.Transaction, error) {
	if d == nil || r.PayerKey == nil || len(r.Tokens) == 0 || len(r.Tokens) > settle.MaxWalletInputs || r.RefundSat < DustSat {
		return nil, fmt.Errorf("%w: credit refund of %d sat from %d tokens", ErrState, r.RefundSat, len(r.Tokens))
	}
	tx := transaction.NewTransaction()
	var in uint64
	idx := make([]int, len(r.Tokens))
	for i, t := range r.Tokens {
		sat, k, err := settle.AddTokenInput(tx, d, t)
		if err != nil {
			return nil, err
		}
		if in > math.MaxUint64-sat {
			return nil, fmt.Errorf("%w: credit refund inputs overflow", ErrState)
		}
		in, idx[i] = in+sat, k
	}
	if r.RefundSat > in || in-r.RefundSat < r.ChangeSat {
		return nil, fmt.Errorf("%w: %d in, refund %d and change %d", ErrState, in, r.RefundSat, r.ChangeSat)
	}
	lock, err := settle.P2PKH(r.PayerKey)
	if err != nil {
		return nil, err
	}
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: r.RefundSat, LockingScript: lock})
	if r.ChangeSat > 0 {
		if r.ChangeKey == nil {
			return nil, fmt.Errorf("%w: change without a key", ErrState)
		}
		cl, err := settle.P2PKH(r.ChangeKey)
		if err != nil {
			return nil, err
		}
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: r.ChangeSat, LockingScript: cl})
	}
	for i, t := range r.Tokens {
		if err := settle.SignTokenInput(tx, d, idx[i], t); err != nil {
			return nil, err
		}
	}
	return tx, nil
}

// checkCreditRefund verifies the credit refund m names for leg l, whose
// settlement paid out0: the refund transaction, SPV-verified to depth,
// spends only output 0 of settlements of this channel the payer verified
// (the one m names included), and pays exactly m.RefundSat to the payer's
// credit refund key of the leg, a key no other transaction pays. It returns
// what the payer got back (0 when m names none).
func (p *Payer) checkCreditRefund(ctx context.Context, l *payerLeg, m *LegSettled, out0 uint64, beef []byte, tracker chaintracker.ChainTracker) (uint64, error) {
	if m.RefundSat == 0 {
		return 0, nil
	}
	if m.RefundSat > l.SettledBase+out0 {
		return 0, fmt.Errorf("%w: a credit refund of %d on leg %d, whose settlement paid %d", ErrSettlement, m.RefundSat, l.Index, out0)
	}
	if l.Keys.PayerCredit == nil {
		return 0, fmt.Errorf("%w: leg %d has no credit refund key", ErrState, l.Index)
	}
	if err := p.checkReturnTx(ctx, m.RefundTxid, beef, tracker, l.Keys.PayerCredit, m.RefundSat, "credit refund"); err != nil {
		return 0, fmt.Errorf("%w (leg %d)", err, l.Index)
	}
	return m.RefundSat, nil
}

// checkReturnTx verifies a transaction that returns credit to the payer:
// SPV-verified to depth, spending only output 0 of settlements of this
// channel the payer verified, and paying exactly sat to key.
func (p *Payer) checkReturnTx(ctx context.Context, txid chainhash.Hash, beef []byte, tracker chaintracker.ChainTracker, key *ec.PublicKey, sat uint64, what string) error {
	proof, err := settle.VerifyAtomicBEEF(ctx, beef, &txid, tracker, p.t.Depth)
	if err != nil {
		return fmt.Errorf("%w: %s: %w", ErrSettlement, what, err)
	}
	if len(proof.Tx.Inputs) == 0 {
		return fmt.Errorf("%w: the %s %s spends nothing", ErrSettlement, what, txid)
	}
	for i, in := range proof.Tx.Inputs {
		if in.SourceTXID == nil || in.SourceTxOutIndex != 0 || !p.tokens[*in.SourceTXID] {
			return fmt.Errorf("%w: the %s %s input %d is not a settlement token of this channel", ErrSettlement, what, txid, i)
		}
	}
	lock, err := settle.P2PKH(key)
	if err != nil {
		return err
	}
	var got uint64
	for _, o := range proof.Tx.Outputs {
		if o.LockingScript != nil && bytes.Equal(*o.LockingScript, *lock) {
			got += o.Satoshis
		}
	}
	if got != sat {
		return fmt.Errorf("%w: the %s %s pays %d to its key, %d named", ErrSettlement, what, txid, got, sat)
	}
	return nil
}

// CreditReturned verifies a later return of owed credit (CREDIT_RETURNED,
// R308) with its Atomic BEEF: the leg is settled, refund_sat is at most
// boundSat (what the payer recorded as not returned on it, net of earlier
// returns), and the transaction is a credit return of this channel
// (checkReturnTx) paying refund_sat to the leg's "credit-owed" key. The leg
// then ends refund_sat lower, and so does the base of the leg after it,
// which must hold no commitment the payer signed (the payer signs none on
// it while a CREDIT_RETURNED waits for the chain).
func (p *Payer) CreditReturned(ctx context.Context, m *CreditReturned, beef []byte, tracker chaintracker.ChainTracker, boundSat uint64) error {
	if m == nil {
		return fmt.Errorf("%w: nil message", ErrSettlement)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.legs[m.Leg]
	switch {
	case l == nil || !l.settled:
		return fmt.Errorf("%w: leg %d is not settled", ErrState, m.Leg)
	case m.RefundSat > boundSat || m.RefundSat > l.baseAfter:
		return fmt.Errorf("%w: %d sat returned on leg %d, %d recorded as owed", ErrSettlement, m.RefundSat, m.Leg, boundSat)
	case l.Keys.PayerOwed == nil:
		return fmt.Errorf("%w: leg %d has no owed credit key", ErrState, m.Leg)
	}
	next := p.legs[m.Leg+1]
	if next != nil && next.signed {
		return fmt.Errorf("%w: leg %d holds commitments signed on the old base", ErrState, m.Leg+1)
	}
	if err := p.checkReturnTx(ctx, m.RefundTxid, beef, tracker, l.Keys.PayerOwed, m.RefundSat, "owed credit return"); err != nil {
		return err
	}
	l.baseAfter -= m.RefundSat
	if next != nil && next.funded && p.active == m.Leg+1 {
		next.SettledBase = l.baseAfter
	}
	return nil
}
