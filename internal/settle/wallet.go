package settle

import (
	"bytes"
	"errors"
	"fmt"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
)

// MaxWalletInputs bounds the wallet inputs of one transaction (PoC bound).
const MaxWalletInputs = 64

// ErrWalletInput refuses a wallet input that is missing, overflows, or is not
// locked to the key the deriver says it is.
var ErrWalletInput = errors.New("settle: invalid wallet input")

// WalletInput is one of a party's own P2PKH outputs, locked to its key
// derived under KeyID and Counterparty: a wallet UTXO spent into a funding
// transaction or a net settlement. Which UTXOs to spend, and under which key
// ids, is the treasury or station wallet's business (design section 7); the
// PoC's lab wallets mint them from the lab chain.
type WalletInput struct {
	Tx           *transaction.Transaction
	Vout         uint32
	KeyID        string
	Counterparty wallet.Counterparty
}

// AddWalletInputs appends ins to tx (nSequence 0xFFFFFFFF, source output
// attached), checking each is locked to d's derived key, and returns their
// total and the keys for SignWalletInputs.
func AddWalletInputs(tx *transaction.Transaction, d keys.Deriver, ins []WalletInput) (uint64, []*ec.PublicKey, error) {
	if tx == nil || d == nil {
		return 0, nil, fmt.Errorf("%w: nil transaction or deriver", ErrWalletInput)
	}
	if len(ins) < 1 || len(ins) > MaxWalletInputs {
		return 0, nil, fmt.Errorf("%w: %d inputs, want 1 to %d", ErrWalletInput, len(ins), MaxWalletInputs)
	}
	var total uint64
	pubs := make([]*ec.PublicKey, len(ins))
	for i, in := range ins {
		if in.Tx == nil || int(in.Vout) >= len(in.Tx.Outputs) {
			return 0, nil, fmt.Errorf("%w: input %d has no source output", ErrWalletInput, i)
		}
		src := in.Tx.Outputs[in.Vout]
		pub, err := d.DerivePublicKey(in.KeyID, in.Counterparty, true)
		if err != nil {
			return 0, nil, err
		}
		lock, err := P2PKH(pub)
		if err != nil {
			return 0, nil, err
		}
		if src.LockingScript == nil || !bytes.Equal(*src.LockingScript, *lock) {
			return 0, nil, fmt.Errorf("%w: input %d is not locked to key %q", ErrWalletInput, i, in.KeyID)
		}
		if src.Satoshis > contract.MaxMoneySat || total+src.Satoshis > contract.MaxMoneySat {
			return 0, nil, fmt.Errorf("%w: inputs above the money supply", ErrWalletInput)
		}
		total += src.Satoshis
		pubs[i] = pub
		tx.AddInput(&transaction.TransactionInput{
			SourceTXID: in.Tx.TxID(), SourceTxOutIndex: in.Vout, SourceTransaction: in.Tx,
			SequenceNumber: transaction.DefaultSequenceNumber,
		})
	}
	return total, pubs, nil
}

// SignWalletInputs signs the first len(ins) inputs of the finished tx,
// SIGHASH_ALL|FORKID, with d's keys: <sig||0x41> <pubkey>.
func SignWalletInputs(tx *transaction.Transaction, d keys.Deriver, ins []WalletInput, pubs []*ec.PublicKey) error {
	if len(pubs) != len(ins) || len(tx.Inputs) < len(ins) {
		return fmt.Errorf("%w: input count", ErrWalletInput)
	}
	for i, in := range ins {
		sh, err := tx.CalcInputSignatureHash(uint32(i), SigHash)
		if err != nil {
			return err
		}
		sig, err := d.SignDigest(in.KeyID, in.Counterparty, sh)
		if err != nil {
			return err
		}
		der, err := sig.ToDER()
		if err != nil {
			return err
		}
		u := &script.Script{}
		if err := u.AppendPushData(append(der, byte(SigHash))); err != nil {
			return err
		}
		if err := u.AppendPushData(pubs[i].Compressed()); err != nil {
			return err
		}
		tx.Inputs[i].UnlockingScript = u
	}
	return nil
}
