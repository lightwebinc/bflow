package channel

import (
	"errors"
	"fmt"
	"math"
	"sync"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/settle"
)

// RefundSequence is the refund input's nSequence: not final, so nLockTime
// applies (frozen, design section 10 item 10).
const RefundSequence uint32 = 0xFFFFFFFE

// Terms are the contract terms the channel core reads, with every key
// already through the strict gate.
type Terms struct {
	Channel      keys.ChannelID
	ContractHash [32]byte
	Payer        *ec.PublicKey // identity
	Payee        *ec.PublicKey // identity
	PrepayCapSat uint64
	Depth        uint32 // settlement.confirmation_depth
}

// TermsOf validates c and extracts its terms.
func TermsOf(c *contract.Contract) (Terms, error) {
	if c == nil {
		return Terms{}, errors.New("channel: nil contract")
	}
	h, err := c.Hash() // validates
	if err != nil {
		return Terms{}, err
	}
	id, err := c.Channel()
	if err != nil {
		return Terms{}, err
	}
	payer, err := c.PayerKey()
	if err != nil {
		return Terms{}, err
	}
	payee, err := c.PayeeKey()
	if err != nil {
		return Terms{}, err
	}
	// Close pays the payee's derived "<channel_id> close" key (design decision F9);
	// the contract carries no close output.
	return Terms{
		Channel: id, ContractHash: h, Payer: payer, Payee: payee,
		PrepayCapSat: c.Settlement.PrepayCapSat, Depth: uint32(c.Settlement.ConfirmationDepth),
	}, nil
}

// Registry enforces channel id uniqueness per counterparty (design 3.2):
// every key id and lane counter is scoped by the channel id, so a reused id
// with the same counterparty would reuse keys. PoC: in memory.
type Registry struct {
	mu   sync.Mutex
	seen map[[keys.PubKeyLen]byte]map[keys.ChannelID]struct{}
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry {
	return &Registry{seen: map[[keys.PubKeyLen]byte]map[keys.ChannelID]struct{}{}}
}

// Claim records id for counterparty, refusing a repeat with ErrReused. The
// same id with another counterparty is a different channel.
func (r *Registry) Claim(counterparty *ec.PublicKey, id keys.ChannelID) error {
	if counterparty == nil {
		return errors.New("channel: nil counterparty")
	}
	var k [keys.PubKeyLen]byte
	copy(k[:], counterparty.Compressed())
	r.mu.Lock()
	defer r.mu.Unlock()
	ids := r.seen[k]
	if ids == nil {
		ids = map[keys.ChannelID]struct{}{}
		r.seen[k] = ids
	}
	if _, ok := ids[id]; ok {
		return fmt.Errorf("%w: %s", ErrReused, id)
	}
	ids[id] = struct{}{}
	return nil
}

// FundingLock is the bare 2-of-2, OP_2 <payer_fund> <payee_fund> OP_2
// OP_CHECKMULTISIG (DESIGN order, payer first; frozen, design section 10
// item 10).
func FundingLock(k keys.LegKeys) (*script.Script, error) {
	if k.PayerFund == nil || k.PayeeFund == nil {
		return nil, errors.New("channel: nil funding key")
	}
	s := &script.Script{}
	if err := s.AppendOpcodes(script.Op2); err != nil {
		return nil, err
	}
	if err := s.AppendPushData(k.PayerFund.Compressed()); err != nil {
		return nil, err
	}
	if err := s.AppendPushData(k.PayeeFund.Compressed()); err != nil {
		return nil, err
	}
	if err := s.AppendOpcodes(script.Op2, script.OpCHECKMULTISIG); err != nil {
		return nil, err
	}
	return s, nil
}

// Leg is one funding leg (design 3.3): a 2-of-2 output, its deposit and
// per-leg fee, its refund lock time, and the settled base carried from the
// previous leg (design 3.9 step 5).
type Leg struct {
	Index          uint32
	Keys           keys.LegKeys
	Outpoint       transaction.Outpoint
	DepositSat     uint64
	SettleFeeSat   uint64
	RefundLockTime uint32
	SettledBase    uint64
	// FundingTx, when known, is attached as every spend's source
	// transaction, so a completed commitment carries its proven parent for
	// SPV and Atomic BEEF.
	FundingTx *transaction.Transaction
}

// maxOut0 is what output 0 may pay on this leg: the deposit less the fee.
func (l *Leg) maxOut0() uint64 { return l.DepositSat - l.SettleFeeSat }

// spendInput is an input spending the leg's funding output with the source
// output attached for the sighash.
func (l *Leg) spendInput(seq uint32) (*transaction.TransactionInput, error) {
	lock, err := FundingLock(l.Keys)
	if err != nil {
		return nil, err
	}
	txid := l.Outpoint.Txid
	in := &transaction.TransactionInput{
		SourceTXID: &txid, SourceTxOutIndex: l.Outpoint.Index, SequenceNumber: seq,
	}
	if l.FundingTx != nil {
		in.SourceTransaction = l.FundingTx
	} else {
		in.SetSourceTxOutput(&transaction.TransactionOutput{Satoshis: l.DepositSat, LockingScript: lock})
	}
	return in, nil
}

// Summary is what a commitment commits to, as the caller computed it from
// the reconciled usage summary (internal/summary builds and rates it;
// both are computed once per summary and cached, design 3.4 steps 6 and 7).
type Summary struct {
	Hash      [32]byte // SHA-256 of the canonical usage summary
	UsageRoot [32]byte // the usage root (design 3.5)
	FloorSat  uint64   // rate(summary): the settled floor
}

// BuildCommitmentTx reconstructs a commitment deterministically (design
// 3.4), on either side:
//
//	input 0 : leg funding outpoint, nSequence 0xFFFFFFFF, nLockTime 0
//	out 0   : cumulative - settled_base -> the commitment token: payeeKey
//	          and the MCH payload (settle.TokenLock)
//	out 1   : deposit - out0 - settle_fee -> P2PKH(payer change), omitted when 0
//
// payeeKey is the payee's "<channel_id> <seq>" key, or its "<channel_id>
// close" key when seq is settle.SeqClose (design decision F9: close pays a
// freshly derived key, never a reused output).
func BuildCommitmentTx(t *Terms, l *Leg, seq uint32, cumulative uint64, s Summary, payeeKey *ec.PublicKey) (*transaction.Transaction, error) {
	tx, rest, err := settlementHead(t, l, seq, cumulative, s, payeeKey)
	if err != nil {
		return nil, err
	}
	if rest > 0 {
		lock1, err := settle.P2PKH(l.Keys.PayerChange)
		if err != nil {
			return nil, err
		}
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: rest, LockingScript: lock1})
	}
	return tx, nil
}

// settlementHead builds what a commitment and a re-anchor settlement share:
// the input on the leg's funding output and output 0, the commitment token.
// rest is what output 1 carries: the deposit less output 0 and the settle fee.
func settlementHead(t *Terms, l *Leg, seq uint32, cumulative uint64, s Summary, payeeKey *ec.PublicKey) (tx *transaction.Transaction, rest uint64, err error) {
	if cumulative <= l.SettledBase {
		return nil, 0, fmt.Errorf("%w: cumulative %d, settled base %d", ErrOut0, cumulative, l.SettledBase)
	}
	out0 := cumulative - l.SettledBase
	if l.SettleFeeSat > l.DepositSat || out0 > l.maxOut0() {
		return nil, 0, fmt.Errorf("%w: output 0 %d, at most %d", ErrAboveDeposit, out0, l.DepositSat-min(l.SettleFeeSat, l.DepositSat))
	}
	payload := settle.Payload{ContractHash: t.ContractHash, Seq: seq, UsageRoot: s.UsageRoot, SummaryHash: s.Hash}
	lock0, err := settle.TokenLock(payeeKey, payload)
	if err != nil {
		return nil, 0, err
	}
	in, err := l.spendInput(transaction.DefaultSequenceNumber)
	if err != nil {
		return nil, 0, err
	}
	tx = transaction.NewTransaction()
	tx.AddInput(in)
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: out0, LockingScript: lock0})
	return tx, l.maxOut0() - out0, nil
}

// ReanchorVout is the output of a re-anchor settlement that carries the
// channel's next 2-of-2 (DESIGN "Settlement and re-anchor").
const ReanchorVout = 1

// BuildReanchorTx reconstructs a re-anchor settlement deterministically, on
// either side (DESIGN "Settlement and re-anchor"): the commitment of seq,
// with output 1 paying the next leg's 2-of-2 in place of the payer's change:
//
//	input 0 : leg funding outpoint, nSequence 0xFFFFFFFF, nLockTime 0
//	out 0   : cumulative - settled_base -> the commitment token of seq
//	out 1   : deposit - out0 - settle_fee -> the 2-of-2 of next's funding keys
//
// A settlement that would leave nothing for output 1 cannot re-anchor: the
// channel then needs a newly funded leg. seq is never the close: a close
// does not re-anchor.
func BuildReanchorTx(t *Terms, l *Leg, seq uint32, cumulative uint64, s Summary, payeeKey *ec.PublicKey, next keys.LegKeys) (*transaction.Transaction, error) {
	if seq == 0 || seq > settle.MaxSeq {
		return nil, fmt.Errorf("%w: seq %d does not re-anchor", ErrReanchor, seq)
	}
	tx, rest, err := settlementHead(t, l, seq, cumulative, s, payeeKey)
	if err != nil {
		return nil, err
	}
	if rest == 0 {
		return nil, fmt.Errorf("%w: nothing left of the deposit to carry on", ErrReanchor)
	}
	lock1, err := FundingLock(next)
	if err != nil {
		return nil, err
	}
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: rest, LockingScript: lock1})
	return tx, nil
}

// BuildRefundTx is the leg's unsigned refund: one input spending the funding
// output with nSequence 0xFFFFFFFE, nLockTime = refund_locktime, one P2PKH
// output of refundSat to the payer's refund key.
func BuildRefundTx(l *Leg, refundSat uint64) (*transaction.Transaction, error) {
	in, err := l.spendInput(RefundSequence)
	if err != nil {
		return nil, err
	}
	lock, err := settle.P2PKH(l.Keys.PayerRefund)
	if err != nil {
		return nil, err
	}
	tx := transaction.NewTransaction()
	tx.LockTime = l.RefundLockTime
	tx.AddInput(in)
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: refundSat, LockingScript: lock})
	return tx, nil
}

// sighash0 is input 0's SIGHASH_ALL|FORKID digest.
func sighash0(tx *transaction.Transaction) ([]byte, error) {
	return tx.CalcInputSignatureHash(0, settle.SigHash)
}

// signFund signs input 0 of tx with d's funding key for leg, returning
// strict DER without the sighash byte.
func signFund(d keys.Deriver, other *ec.PublicKey, c keys.ChannelID, leg uint32, tx *transaction.Transaction) ([]byte, error) {
	sh, err := sighash0(tx)
	if err != nil {
		return nil, err
	}
	sig, err := d.SignDigest(keys.FundKeyID(c, leg), keys.Other(other), sh)
	if err != nil {
		return nil, err
	}
	return sig.ToDER()
}

// verifyFund checks a strict-DER, low-S signature over input 0 of tx under
// pub.
func verifyFund(pub *ec.PublicKey, tx *transaction.Transaction, der []byte) error {
	sig, err := keys.ParseSignature(der)
	if err != nil {
		return err
	}
	sh, err := sighash0(tx)
	if err != nil {
		return err
	}
	if !sig.Verify(sh, pub) {
		return keys.ErrSigInvalid
	}
	return nil
}

// multisigUnlock is OP_0 <payer_sig||0x41> <payee_sig||0x41>: signatures in
// key order.
func multisigUnlock(payerDER, payeeDER []byte) (*script.Script, error) {
	s := &script.Script{}
	if err := s.AppendOpcodes(script.Op0); err != nil {
		return nil, err
	}
	for _, der := range [][]byte{payerDER, payeeDER} {
		b := make([]byte, 0, len(der)+1)
		b = append(append(b, der...), byte(settle.SigHash))
		if err := s.AppendPushData(b); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// CloseTokenSat is output 0 of a zero-owed close: a leg with nothing owed
// above its settled base still closes cooperatively, paying the payee this
// minimal commitment token, one satoshi above the 20 sat dust floor
// (DustSat), and the rest of the deposit less the settle fee to the payer's
// change (R277). It is signed and verified as any close.
const CloseTokenSat = 21

// DustSat is the least an output the channel builds on its own carries: a
// credit refund or its change below it is not made (internal/sweep.Dust is
// the same floor).
const DustSat = 20

// SettledCumulative is what a settlement that pays the settled floor
// carries, on a leg whose settled base is base: the floor itself, or, when
// the floor is not above the base by more than the token, the base plus
// CloseTokenSat (output 0 must carry something). The close and the
// re-anchor settle at it: commitments are the settled floor plus prepaid
// credit, and settlement pays the floor (design decision F9). It returns
// false when the base is so large the token overflows.
func SettledCumulative(base, floor uint64) (uint64, bool) {
	if base > math.MaxUint64-CloseTokenSat {
		return 0, false
	}
	return max(floor, base+CloseTokenSat), true
}

// ReanchorCumulative is what a re-anchor settlement of a commitment at
// cumulative, over a summary whose floor is floor, carries on a leg whose
// settled base is base: SettledCumulative, never more than the commitment
// itself. A re-anchor settles the leg at the settled floor; the credit the
// commitment prepaid above it stays in the 2-of-2 that output 1 carries on
// (R308).
func ReanchorCumulative(base, floor, cumulative uint64) (uint64, bool) {
	c, ok := SettledCumulative(base, floor)
	if !ok || cumulative <= base {
		return 0, false
	}
	return min(c, cumulative), true
}

// ZeroOwedClose reports whether a commitment of seq at cumulative is the
// zero-owed close: the close, with nothing owed above the leg's settled base
// beyond the token (the floor at most the base plus the token), paying
// exactly CloseTokenSat. Only this case may exceed the prepay cap above the
// floor, and only by the token. What the payer signed before (its best) does
// not count: the close pays the settled floor, never unused credit (R308).
func ZeroOwedClose(seq uint32, cumulative, base, floor uint64) bool {
	return seq == settle.SeqClose && base <= math.MaxUint64-CloseTokenSat &&
		cumulative == base+CloseTokenSat && floor <= cumulative
}
