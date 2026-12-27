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
	// coinInputBytes is a P2PKH input (signature and public key): a coin
	// the payee adds to an owed credit return (its credit change, a wallet
	// coin).
	coinInputBytes = 150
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

// ReturnFee is the fee of an owed credit return spending tokens token
// inputs and coins P2PKH inputs to outputs P2PKH outputs at perKB, rounded
// up.
func ReturnFee(tokens, coins, outputs int, perKB uint64) uint64 {
	size := uint64(creditBaseBytes + creditInputBytes*tokens + coinInputBytes*coins + creditOutputBytes*outputs)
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
// id and the payer as counterparty), the payee's own P2PKH coins it also
// spends (an owed credit return only: its credit change, a wallet coin),
// and its two outputs.
type CreditRefund struct {
	Coins     []settle.WalletInput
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
	if d == nil || r.PayerKey == nil || len(r.Tokens)+len(r.Coins) == 0 || len(r.Tokens)+len(r.Coins) > settle.MaxWalletInputs || r.RefundSat < DustSat {
		return nil, fmt.Errorf("%w: credit refund of %d sat from %d tokens and %d coins", ErrState, r.RefundSat, len(r.Tokens), len(r.Coins))
	}
	tx := transaction.NewTransaction()
	var in uint64
	var pubs []*ec.PublicKey
	if len(r.Coins) > 0 {
		// The coins go first: SignWalletInputs signs the first inputs.
		sat, p, err := settle.AddWalletInputs(tx, d, r.Coins)
		if err != nil {
			return nil, err
		}
		in, pubs = sat, p
	}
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
	if len(r.Coins) > 0 {
		if err := settle.SignWalletInputs(tx, d, r.Coins, pubs); err != nil {
			return nil, err
		}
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
	if err := p.checkReturnTx(ctx, m.RefundTxid, beef, tracker, l.Keys.PayerCredit, m.RefundSat, "credit refund", true); err != nil {
		return 0, fmt.Errorf("%w (leg %d)", err, l.Index)
	}
	return m.RefundSat, nil
}

// checkReturnTx verifies a transaction that returns credit to the payer:
// SPV-verified to depth, paying exactly sat to key and, with tokensOnly,
// spending only output 0 of settlements of this channel the payer verified.
func (p *Payer) checkReturnTx(ctx context.Context, txid chainhash.Hash, beef []byte, tracker chaintracker.ChainTracker, key *ec.PublicKey, sat uint64, what string, tokensOnly bool) error {
	proof, err := settle.VerifyAtomicBEEF(ctx, beef, &txid, tracker, p.t.Depth)
	if err != nil {
		return fmt.Errorf("%w: %s: %w", ErrSettlement, what, err)
	}
	if len(proof.Tx.Inputs) == 0 {
		return fmt.Errorf("%w: the %s %s spends nothing", ErrSettlement, what, txid)
	}
	for i, in := range proof.Tx.Inputs {
		if !tokensOnly {
			break
		}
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
// what the leg ends at, and the transaction, SPV-verified to depth, pays
// exactly refund_sat to the payer's "<channel_id> credit-owed <leg> <n>"
// key. Its inputs may be any coin: only an owed credit return of the payee
// ever pays that key, so whatever pays it is the payer's (the credit refund
// rule that its inputs are settlement tokens kept a return from passing off
// a payment to another key of the payer's; this key has no other payment).
// The leg then ends refund_sat lower, and so does the base of the leg after
// it, which must hold no commitment the payer signed (the payee opens no
// next leg while a return of this one is not announced, and the payer signs
// none on it while a CREDIT_RETURNED waits for the chain). A late return
// (m.Late: mined only after the payee counter-signed the next leg on the
// old base) is verified the same way and moves no net: the payee takes it
// off the next credit due back (the payer expects that much less). The caller keeps each txid once.
func (p *Payer) CreditReturned(ctx context.Context, m *CreditReturned, beef []byte, tracker chaintracker.ChainTracker) error {
	if m == nil || m.N == 0 {
		return fmt.Errorf("%w: no return", ErrSettlement)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.legs[m.Leg]
	switch {
	case l == nil || !l.settled:
		return fmt.Errorf("%w: leg %d is not settled", ErrState, m.Leg)
	case m.RefundSat > l.baseAfter:
		return fmt.Errorf("%w: %d sat returned on leg %d, which ends at %d", ErrSettlement, m.RefundSat, m.Leg, l.baseAfter)
	}
	next := p.legs[m.Leg+1]
	if next != nil && next.signed && !m.Late {
		return fmt.Errorf("%w: leg %d holds commitments signed on the old base", ErrState, m.Leg+1)
	}
	key, err := keys.PayerOwedKey(p.d, p.t.Payee, p.t.Channel, m.Leg, m.N)
	if err != nil {
		return err
	}
	if err := p.checkReturnTx(ctx, m.RefundTxid, beef, tracker, key, m.RefundSat, "owed credit return", false); err != nil {
		return err
	}
	if m.Late {
		// Mined after the payee counter-signed the next leg on the old
		// base: the net stays where both sides have it.
		return nil
	}
	l.baseAfter -= m.RefundSat
	if next != nil && next.funded && p.active == m.Leg+1 {
		next.SettledBase = l.baseAfter
	}
	return nil
}

// SignedOn reports whether the payer signed a commitment on leg.
func (p *Payer) SignedOn(leg uint32) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.legs[leg]
	return l != nil && l.signed
}
