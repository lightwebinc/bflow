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
// structure": inputs are the net payer's UTXOs). PoC reading: the net
// transaction is labelled with the net payer's own half-channel (Channel,
// Seq, ChangeLeg, and the Payload's contract hash are that half-channel's),
// so the recipient's key is "<channel_id> <seq>" there and no new key id is
// minted.
type NetParams struct {
	Payer     keys.Deriver
	Recipient *ec.PublicKey // recipient identity key, already through keys.ParsePubKey
	Channel   keys.ChannelID
	Seq       uint32 // 1 to MaxSeq
	ChangeLeg uint32
	Payload   Payload // Payload.Seq must equal Seq
	NetSat    uint64
	FeeSat    uint64
	Inputs    []WalletInput
}

// Net settlement refusals.
var ErrNet = errors.New("settle: invalid net settlement")

// BuildNetTx builds and signs the net payer's settlement transaction:
// out 0 P2PKH NetSat to the recipient's derived key, out 1 the PPF payload,
// out 2 change to the payer's derived change key (omitted when 0).
func BuildNetTx(p NetParams) (*transaction.Transaction, error) {
	switch {
	case p.Payer == nil || p.Recipient == nil:
		return nil, fmt.Errorf("%w: nil party", ErrNet)
	case p.Seq < 1 || p.Seq > MaxSeq:
		return nil, fmt.Errorf("%w: seq %d", ErrNet, p.Seq)
	case p.Payload.Seq != p.Seq:
		return nil, fmt.Errorf("%w: payload seq %d, want %d", ErrNet, p.Payload.Seq, p.Seq)
	case p.NetSat < 1 || p.NetSat > contract.MaxMoneySat || p.FeeSat > contract.MaxMoneySat:
		return nil, fmt.Errorf("%w: amount", ErrNet)
	}
	recipKey, err := keys.PayeeSettlementKeyByPayer(p.Payer, p.Recipient, p.Channel, p.Seq)
	if err != nil {
		return nil, err
	}
	changeKey, err := p.Payer.DerivePublicKey(keys.ChangeKeyID(p.Channel, p.ChangeLeg), keys.Other(p.Recipient), true)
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
	out0, err := P2PKH(recipKey)
	if err != nil {
		return nil, err
	}
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: p.NetSat, LockingScript: out0})
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 0, LockingScript: p.Payload.Script()})
	if change > 0 {
		out2, err := P2PKH(changeKey)
		if err != nil {
			return nil, err
		}
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: change, LockingScript: out2})
	}
	if err := SignWalletInputs(tx, p.Payer, p.Inputs, pubs); err != nil {
		return nil, err
	}
	return tx, nil
}

// CheckNetTx is the recipient's shape check of a net settlement before it
// SPV-verifies it (VerifyTx): output 0 pays at least netSat to recipientKey
// (the recipient's own derived "<channel_id> <seq>" key) and output 1 is
// exactly the expected payload.
func CheckNetTx(tx *transaction.Transaction, recipientKey *ec.PublicKey, netSat uint64, want Payload) error {
	if tx == nil {
		return ErrNilTx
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
	if o0.Satoshis < netSat {
		return fmt.Errorf("%w: output 0 pays %d, want %d", ErrNet, o0.Satoshis, netSat)
	}
	o1 := tx.Outputs[1]
	if o1.LockingScript == nil {
		return fmt.Errorf("%w: output 1 is empty", ErrNet)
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
