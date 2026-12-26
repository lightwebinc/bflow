// Package sweep collects settlement commitment tokens into the payee's
// wallet: one transaction spends every token named that its chain still
// shows unspent, each with the PushDrop unlock (settle.AddTokenInput,
// settle.SignTokenInput), to one P2PKH output of the payee's. That spend
// retires the tokens.
package sweep

import (
	"context"
	"errors"
	"fmt"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/station"
)

// Chain is what a sweep asks of the chain.
type Chain interface {
	// TxStatus is a transaction's status (its confirmations).
	TxStatus(ctx context.Context, txid chainhash.Hash) (labchain.Status, error)
	// AtomicBEEF is a transaction as Atomic BEEF.
	AtomicBEEF(ctx context.Context, txid chainhash.Hash) ([]byte, error)
	// SpentBy is the transaction spending op, mined or not, or nil.
	SpentBy(ctx context.Context, op transaction.Outpoint) (*transaction.Transaction, error)
	Submit(ctx context.Context, raw []byte) (chainhash.Hash, error)
}

// Dust is the least a sweep output carries; tokens worth less after the fee
// are left for a later sweep.
const Dust = 20

// ErrNothing: no token named can be swept now.
var ErrNothing = errors.New("sweep: nothing to sweep")

// Params is one sweep.
type Params struct {
	Deriver  keys.Deriver // the payee: the tokens' holder
	Tokens   []station.TokenRef
	To       *script.Script // the output's lock, the payee's wallet
	FeePerKB uint64         // sat per 1000 bytes of the signed transaction
	DryRun   bool           // build and sign, do not submit
}

// Skip is a token left out, and why.
type Skip struct {
	Txid   string `json:"txid"`
	KeyID  string `json:"key_id"`
	Reason string `json:"reason"`
}

// Result is what a sweep did.
type Result struct {
	Txid   string   `json:"txid,omitempty"`
	Raw    []byte   `json:"-"`
	Inputs int      `json:"inputs"`
	InSat  uint64   `json:"in_sat"`
	FeeSat uint64   `json:"fee_sat"`
	OutSat uint64   `json:"out_sat"`
	Sent   bool     `json:"sent"`
	Skips  []Skip   `json:"skips,omitempty"`
	Swept  []string `json:"swept,omitempty"` // "<txid>:0" of each token spent
}

// Run sweeps p.Tokens: each is fetched (mined, at least one
// confirmation), checked unspent and
// locked to the deriver's key under its key id (anything else is skipped
// with its reason, never spent), and every one that passes is spent, at
// most settle.MaxWalletInputs, to one output of the total less the fee.
// The same token named twice is spent once. Running it again is safe: a
// token already spent, by an earlier sweep or anyone, is skipped.
func Run(ctx context.Context, ch Chain, p Params) (Result, error) {
	var res Result
	if p.Deriver == nil || ch == nil || p.To == nil || len(*p.To) == 0 {
		return res, errors.New("sweep: deriver, chain and destination are required")
	}
	tx := transaction.NewTransaction()
	var ins []settle.WalletInput
	idx := []int{}
	seen := map[string]bool{}
	skip := func(t station.TokenRef, why string) {
		res.Skips = append(res.Skips, Skip{Txid: t.Txid, KeyID: t.KeyID, Reason: why})
	}
	for _, t := range p.Tokens {
		if seen[t.Txid] {
			continue
		}
		seen[t.Txid] = true
		if len(ins) == settle.MaxWalletInputs {
			skip(t, "batch full: run again")
			continue
		}
		id, err := chainhash.NewHashFromHex(t.Txid)
		if err != nil {
			skip(t, "bad txid")
			continue
		}
		payer, err := keys.ParsePubKeyHex(t.Payer)
		if err != nil {
			skip(t, "bad payer key")
			continue
		}
		if st, err := ch.TxStatus(ctx, *id); err != nil || !st.Known || st.Confirmations == 0 {
			skip(t, "not mined")
			continue
		}
		beef, err := ch.AtomicBEEF(ctx, *id)
		if err != nil {
			skip(t, "fetch: "+err.Error())
			continue
		}
		_, src, _, err := transaction.ParseBeef(beef)
		if err != nil || src == nil || src.TxID().String() != t.Txid {
			skip(t, "the chain's BEEF is not this transaction")
			continue
		}
		spender, err := ch.SpentBy(ctx, transaction.Outpoint{Txid: *id, Index: 0})
		if err != nil {
			skip(t, "spent check: "+err.Error())
			continue
		}
		if spender != nil {
			skip(t, "spent by "+spender.TxID().String())
			continue
		}
		in := settle.WalletInput{Tx: src, Vout: 0, KeyID: t.KeyID, Counterparty: keys.Other(payer)}
		sat, i, err := settle.AddTokenInput(tx, p.Deriver, in)
		if err != nil {
			skip(t, err.Error())
			continue
		}
		if res.InSat+sat > contract.MaxMoneySat {
			return Result{}, errors.New("sweep: inputs above the money supply")
		}
		res.InSat += sat
		ins, idx = append(ins, in), append(idx, i)
		res.Swept = append(res.Swept, t.Txid+":0")
	}
	res.Inputs = len(ins)
	if len(ins) == 0 {
		return res, ErrNothing
	}
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 0, LockingScript: p.To})
	// The fee is on the signed size; a signature is at most 73 bytes with
	// its sighash byte, so sign once for the size, then again at the fee.
	for range 2 {
		if err := sign(tx, p.Deriver, ins, idx); err != nil {
			return Result{}, err
		}
		size := uint64(len(tx.Bytes())) + uint64(len(ins)) // a DER signature can grow by a byte
		res.FeeSat = (size*p.FeePerKB + 999) / 1000
		if res.InSat < res.FeeSat+Dust {
			res.Swept = nil
			return res, fmt.Errorf("%w: %d sat in, fee %d, dust %d", ErrNothing, res.InSat, res.FeeSat, Dust)
		}
		res.OutSat = res.InSat - res.FeeSat
		tx.Outputs[0].Satoshis = res.OutSat
	}
	if err := sign(tx, p.Deriver, ins, idx); err != nil {
		return Result{}, err
	}
	res.Raw, res.Txid = tx.Bytes(), tx.TxID().String()
	if p.DryRun {
		return res, nil
	}
	got, err := ch.Submit(ctx, res.Raw)
	if err != nil {
		return res, fmt.Errorf("sweep: submit: %w", err)
	}
	if got.String() != res.Txid {
		return res, fmt.Errorf("sweep: the chain took %s, built %s", got, res.Txid)
	}
	res.Sent = true
	return res, nil
}

func sign(tx *transaction.Transaction, d keys.Deriver, ins []settle.WalletInput, idx []int) error {
	for k, in := range ins {
		if err := settle.SignTokenInput(tx, d, idx[k], in); err != nil {
			return err
		}
	}
	return nil
}
