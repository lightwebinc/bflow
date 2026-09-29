package channel

import (
	"errors"
	"fmt"
	"sync"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/canon"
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
	Channel        keys.ChannelID
	ContractHash   [32]byte
	Payer          *ec.PublicKey // identity
	Payee          *ec.PublicKey // identity
	OperatorOutput []byte        // the close output's locking script
	PrepayCapSat   uint64
	Depth          uint32 // settlement.confirmation_depth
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
	op, err := canon.DecodeHex(c.Parties.Payee.OperatorOutput, -1)
	if err != nil {
		return Terms{}, err
	}
	return Terms{
		Channel: id, ContractHash: h, Payer: payer, Payee: payee, OperatorOutput: op,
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
// the reconciled usage summary (core/usage builds it, core/rates rates it;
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
//	out 0   : cumulative - settled_base -> P2PKH(settleKey), or the
//	          contract's operator output when seq is settle.SeqClose
//	out 1   : 0 sat, the PPF payload
//	out 2   : deposit - out0 - settle_fee -> P2PKH(payer change), omitted when 0
//
// settleKey is ignored for a close.
func BuildCommitmentTx(t *Terms, l *Leg, seq uint32, cumulative uint64, s Summary, settleKey *ec.PublicKey) (*transaction.Transaction, error) {
	if cumulative <= l.SettledBase {
		return nil, fmt.Errorf("%w: cumulative %d, settled base %d", ErrOut0, cumulative, l.SettledBase)
	}
	out0 := cumulative - l.SettledBase
	if l.SettleFeeSat > l.DepositSat || out0 > l.maxOut0() {
		return nil, fmt.Errorf("%w: output 0 %d, at most %d", ErrAboveDeposit, out0, l.DepositSat-min(l.SettleFeeSat, l.DepositSat))
	}
	var lock0 *script.Script
	if seq == settle.SeqClose {
		lock0 = script.NewFromBytes(t.OperatorOutput)
	} else {
		var err error
		if lock0, err = settle.P2PKH(settleKey); err != nil {
			return nil, err
		}
	}
	in, err := l.spendInput(transaction.DefaultSequenceNumber)
	if err != nil {
		return nil, err
	}
	tx := transaction.NewTransaction()
	tx.AddInput(in)
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: out0, LockingScript: lock0})
	payload := settle.Payload{ContractHash: t.ContractHash, Seq: seq, UsageRoot: s.UsageRoot, SummaryHash: s.Hash}
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 0, LockingScript: payload.Script()})
	if change := l.maxOut0() - out0; change > 0 {
		lock2, err := settle.P2PKH(l.Keys.PayerChange)
		if err != nil {
			return nil, err
		}
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: change, LockingScript: lock2})
	}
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
