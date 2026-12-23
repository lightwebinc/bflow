package settle

import (
	"bytes"
	"errors"
	"fmt"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	sighash "github.com/bsv-blockchain/go-sdk/transaction/sighash"
	"github.com/bsv-blockchain/go-sdk/transaction/template/p2pkh"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
)

// SigHash is the only sighash type bflow signs: SIGHASH_ALL | FORKID
// (frozen, design section 10 item 10).
const SigHash = sighash.AllForkID

// P2PKH is the pay-to-public-key-hash lock for pub.
func P2PKH(pub *ec.PublicKey) (*script.Script, error) {
	if pub == nil {
		return nil, errors.New("settle: nil key")
	}
	addr, err := script.NewAddressFromPublicKey(pub, true)
	if err != nil {
		return nil, err
	}
	return p2pkh.Lock(addr)
}

// Side names a station in a sovereign link: A and B are the two parties of
// the pair of half-channels, in an order both stations agree (the PoC uses
// the byte order of their identity keys).
type Side uint8

// The two sides. SideNone is an even link.
const (
	SideNone Side = 0
	SideA    Side = 1
	SideB    Side = 2
)

// NetSummary is DESIGN's SettlementSummary: amounts owed each way over the
// same period, the net payer and the net amount. Both stations compute it
// from their reconciled summaries and must reach identical values.
type NetSummary struct {
	OwedAToBSat uint64
	OwedBToASat uint64
	Payer       Side
	NetSat      uint64
}

// Net nets two reconciled amounts. The larger debtor pays the difference.
func Net(owedAToB, owedBToA uint64) NetSummary {
	s := NetSummary{OwedAToBSat: owedAToB, OwedBToASat: owedBToA}
	switch {
	case owedAToB > owedBToA:
		s.Payer, s.NetSat = SideA, owedAToB-owedBToA
	case owedBToA > owedAToB:
		s.Payer, s.NetSat = SideB, owedBToA-owedAToB
	}
	return s
}

// NetParams builds the net settlement transaction (DESIGN "Transaction
// structure": inputs are the net payer's UTXOs). The net transaction is
// labeled with the net payer's own half-channel: Channel and the Payload's
// contract hash are that half-channel's, and the recipient's key is
// "<channel_id> net <period>" there (keys.NetKeyID), a key id no channel
// settlement uses, new every period.
type NetParams struct {
	Payer     keys.Deriver
	Recipient *ec.PublicKey // recipient identity key, already through keys.ParsePubKey
	Channel   keys.ChannelID
	Period    uint64  // 1 to MaxSeq
	Payload   Payload // Payload.Seq must equal Period
	NetSat    uint64
	FeeSat    uint64
	Inputs    []WalletInput
	// ChangeLock is output 2's lock, the payer wallet's change (required
	// when the inputs exceed the net amount and the fee).
	ChangeLock *script.Script
}

// Net settlement refusals.
var ErrNet = errors.New("settle: invalid net settlement")

// BuildNetTx builds and signs the net payer's settlement transaction:
// out 0 P2PKH NetSat to the recipient's derived net key, out 1 the PPF
// payload, out 2 change to ChangeLock (omitted when 0).
func BuildNetTx(p NetParams) (*transaction.Transaction, error) {
	switch {
	case p.Payer == nil || p.Recipient == nil:
		return nil, fmt.Errorf("%w: nil party", ErrNet)
	case p.Period < 1 || p.Period > uint64(MaxSeq):
		return nil, fmt.Errorf("%w: period %d", ErrNet, p.Period)
	case uint64(p.Payload.Seq) != p.Period:
		return nil, fmt.Errorf("%w: payload seq %d, want period %d", ErrNet, p.Payload.Seq, p.Period)
	case p.NetSat < 1 || p.NetSat > contract.MaxMoneySat || p.FeeSat > contract.MaxMoneySat:
		return nil, fmt.Errorf("%w: amount", ErrNet)
	}
	recipKey, err := keys.PayeeNetKeyByPayer(p.Payer, p.Recipient, p.Channel, p.Period)
	if err != nil {
		return nil, err
	}
	tx := transaction.NewTransaction()
	in, pubs, err := AddWalletInputs(tx, p.Payer, p.Inputs)
	if err != nil {
		return nil, err
	}
	if in < p.NetSat || in-p.NetSat < p.FeeSat {
		return nil, fmt.Errorf("%w: inputs %d below net %d plus fee %d", ErrNet, in, p.NetSat, p.FeeSat)
	}
	change := in - p.NetSat - p.FeeSat
	if change > 0 && p.ChangeLock == nil {
		return nil, fmt.Errorf("%w: change %d and no change lock", ErrNet, change)
	}
	out0, err := P2PKH(recipKey)
	if err != nil {
		return nil, err
	}
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: p.NetSat, LockingScript: out0})
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 0, LockingScript: p.Payload.Script()})
	if change > 0 {
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: change, LockingScript: p.ChangeLock})
	}
	if err := SignWalletInputs(tx, p.Payer, p.Inputs, pubs); err != nil {
		return nil, err
	}
	return tx, nil
}

// CheckNetTx is the recipient's shape check of a net settlement before it
// SPV-verifies it (VerifyTx): output 0 pays exactly netSat to recipientKey
// (the recipient's own derived "<channel_id> net <period>" key), output 1
// is exactly the expected payload, and at most one change output follows.
// Paying less is refused, and so is paying more: both stations must see
// the same net payments, summing to the reconciled difference.
//
// It must also be final and pay a fee: every input's sequence must be
// final (0xffffffff, the strict standard rule, so nLockTime has no
// effect), and when minFeePerKB is not 0 the fee (inputs less outputs,
// which needs every input's source output) must be at least minFeePerKB
// satoshis per 1000 bytes of the transaction. A transaction that cannot
// mine yet, or is unlikely to mine, is no payment.
func CheckNetTx(tx *transaction.Transaction, recipientKey *ec.PublicKey, netSat uint64, want Payload, minFeePerKB uint64) error {
	if tx == nil {
		return ErrNilTx
	}
	if len(tx.Inputs) == 0 {
		return fmt.Errorf("%w: no inputs", ErrNet)
	}
	for i, in := range tx.Inputs {
		if in.SequenceNumber != transaction.DefaultSequenceNumber {
			return fmt.Errorf("%w: input %d is not final (sequence %#x)", ErrNet, i, in.SequenceNumber)
		}
	}
	if minFeePerKB > 0 {
		var in, out uint64
		for i, x := range tx.Inputs {
			src := x.SourceTxOutput()
			if src == nil {
				return fmt.Errorf("%w: input %d without its source output: the fee is unknown", ErrNet, i)
			}
			in += src.Satoshis
		}
		for _, o := range tx.Outputs {
			out += o.Satoshis
		}
		size := uint64(len(tx.Bytes()))
		if in < out || (in-out)*1000 < minFeePerKB*size {
			return fmt.Errorf("%w: fee rate below %d sat per 1000 bytes", ErrNet, minFeePerKB)
		}
	}
	if len(tx.Outputs) < 2 || len(tx.Outputs) > 3 {
		return fmt.Errorf("%w: %d outputs", ErrNet, len(tx.Outputs))
	}
	lock, err := P2PKH(recipientKey)
	if err != nil {
		return err
	}
	o0 := tx.Outputs[0]
	if o0.LockingScript == nil || !bytes.Equal(*o0.LockingScript, *lock) {
		return fmt.Errorf("%w: output 0 does not pay the recipient's derived key", ErrNet)
	}
	if o0.Satoshis != netSat {
		return fmt.Errorf("%w: output 0 pays %d, want %d", ErrNet, o0.Satoshis, netSat)
	}
	o1 := tx.Outputs[1]
	if o1.LockingScript == nil || o1.Satoshis != 0 {
		return fmt.Errorf("%w: output 1 is not the payload", ErrNet)
	}
	got, err := DecodePayloadScript(*o1.LockingScript)
	if err != nil {
		return err
	}
	if got != want {
		return fmt.Errorf("%w: payload differs", ErrNet)
	}
	return nil
}

// NetPeriodSchema names the net period document.
const NetPeriodSchema = "bflow-net-v1"

// NetHalf is one half-channel's part of a net period: its channel, its
// reconciled cumulative floor through the period (rate(summary)), and the
// hash and usage root of its reconciled summary of the period.
type NetHalf struct {
	ChannelID   string `json:"channel_id"`
	OwedSat     uint64 `json:"owed_sat"`
	SummaryHash string `json:"summary_hash"`
	UsageRoot   string `json:"usage_root"`
}

// NetPeriod is the document a net settlement commits to: the period's
// SettlementSummary over both half-channels (DESIGN "Net settlement
// (sovereign)"), with side A the station whose identity key sorts first.
// Both stations build it from byte-identical reconciled summaries, so its
// hash, the payload's summary_hash, is identical on both. NetSat is this
// period's payment: the change in the cumulative position A over B
// (OwedSat of a_to_b less OwedSat of b_to_a) since the previous period,
// paid by Payer ("a" or "b"; "none" when zero).
type NetPeriod struct {
	A      string  `json:"a"` // side A's identity key
	AToB   NetHalf `json:"a_to_b"`
	B      string  `json:"b"`
	BToA   NetHalf `json:"b_to_a"`
	NetSat uint64  `json:"net_sat"`
	Payer  string  `json:"payer"`
	Period uint64  `json:"period"`
	Schema string  `json:"schema"`
}

// Encode is the document's canonical bytes.
func (n *NetPeriod) Encode() ([]byte, error) { return canon.Marshal(n) }

// Hash is SHA-256 of the canonical bytes.
func (n *NetPeriod) Hash() ([32]byte, error) {
	b, err := n.Encode()
	if err != nil {
		return [32]byte{}, err
	}
	return canon.Hash(b), nil
}

// NetDue is a period's net payment from the cumulative position A over B
// at the period (pos) and at the one before (prev): who pays and how much.
func NetDue(prev, pos int64) (Side, uint64) {
	switch d := pos - prev; {
	case d > 0:
		return SideA, uint64(d)
	case d < 0:
		return SideB, uint64(-d)
	}
	return SideNone, 0
}
