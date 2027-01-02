// Package sweep collects settlement commitment tokens into the payee's
// wallet: one transaction spends every token named that its chain still
// shows unspent, each with the PushDrop unlock (settle.AddTokenInput,
// settle.SignTokenInput), to one P2PKH output of the payee's. That spend
// retires the tokens.
package sweep

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bcommon/headers"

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

// InputBytes is the most a token input adds to a signed sweep (measured:
// 112 to 114 bytes, the PushDrop unlock with one signature), rounded up.
const InputBytes = 115

// BaseBytes is the rest of a signed sweep (version, counts, the one P2PKH
// output, lock time): a one-input sweep measures 159 bytes.
const BaseBytes = 45

// inputFee is the fee one token input adds at perKB, rounded up.
func inputFee(perKB uint64) uint64 { return (InputBytes*perKB + 999) / 1000 }

// ErrNothing: no token named can be swept now.
var ErrNothing = errors.New("sweep: nothing to sweep")

// Params is one sweep.
type Params struct {
	Deriver keys.Deriver // the payee: the tokens' holder
	Tokens  []station.TokenRef
	// To is the output's lock, the payee's wallet. Nil pays the deriver's
	// own key under DefaultKeyID of the first token spent, counterparty
	// anyone: deterministic, so the key is found again from the sweep.
	To       *script.Script
	FeePerKB uint64 // sat per 1000 bytes of the signed transaction, at least MinFeePerKB
	MinConf  uint32 // confirmations a token needs (0 is taken as 1)
	DryRun   bool   // build and sign, do not submit
	// Log, when set, records the sweep before it is submitted; an error
	// stops the sweep unsent. bflow-sweep appends it to its sweep log and
	// syncs the file.
	Log func(Result) error
}

// MinFeePerKB is the least fee rate a sweep takes.
const MinFeePerKB = 1

// feeFor is the fee on size bytes at perKB sat per 1000 bytes, rounded up,
// refused when it overflows.
func feeFor(size, perKB uint64) (uint64, error) {
	hi, lo := bits.Mul64(size, perKB)
	if hi != 0 || lo > math.MaxUint64-999 {
		return 0, fmt.Errorf("sweep: fee on %d bytes at %d sat/kB overflows", size, perKB)
	}
	return (lo + 999) / 1000, nil
}

// MaxFeePerKB is the most: a thousand times the default rate, far above
// any rate a miner asks, so a mistyped rate cannot spend the tokens on fee.
const MaxFeePerKB = 100_000

// DefaultKeyID is the key id of a sweep's own output when no destination
// is given: "bflow sweep <txid>:<vout>" of its first input.
func DefaultKeyID(firstTxid string, vout uint32) string {
	return fmt.Sprintf("bflow sweep %s:%d", firstTxid, vout)
}

// Skip is a token left out, and why.
type Skip struct {
	Txid   string `json:"txid"`
	KeyID  string `json:"key_id"`
	Reason string `json:"reason"`
	// Unchecked: the chain view or the header source gave no usable answer
	// on the token, so nothing is known of it.
	Unchecked bool `json:"unchecked,omitempty"`
}

// Result is what a sweep did.
type Result struct {
	Txid   string   `json:"txid,omitempty"`
	KeyID  string   `json:"key_id,omitempty"` // the output's key id, when the default`
	Raw    []byte   `json:"-"`
	Inputs int      `json:"inputs"`
	InSat  uint64   `json:"in_sat"`
	FeeSat uint64   `json:"fee_sat"`
	OutSat uint64   `json:"out_sat"`
	Sent   bool     `json:"sent"`
	Skips  []Skip   `json:"skips,omitempty"`
	Swept  []string `json:"swept,omitempty"` // "<txid>:0" of each token spent
	// Unchecked counts the skips that are so for want of an answer.
	Unchecked int `json:"unchecked,omitempty"`
	// MaxFeePerKB, when the inputs do not cover the fee and dust, is the
	// highest rate at which they would sweep alone (0: none).
	MaxFeePerKB uint64 `json:"max_fee_per_kb,omitempty"`
}

// maxRate is the highest perKB at which size bytes spending in sat leave
// at least Dust (0 when none).
func maxRate(in, size uint64) uint64 {
	if in < Dust || size == 0 {
		return 0
	}
	r := (in - Dust) * 1000 / size // fee (size*r+999)/1000 <= in-Dust
	if r > MaxFeePerKB {
		r = MaxFeePerKB
	}
	return r
}

// maxSilence bounds what a sweep waits for answers that do not come: once
// the calls since the last answer have taken this long together, the rest of
// the tokens are not asked about. Each call ends by its own timeout (up to
// 20 s), so a service that hangs would otherwise hold a sweep of many tokens
// for hours.
const maxSilence = 2 * time.Minute

// answered reports whether err, of a question about a token, is an answer
// (not mined, not deep enough, a proof that does not check) and not the want
// of one.
func answered(err error) bool {
	switch {
	case errors.Is(err, station.ErrNotAnswered), errors.Is(err, settle.ErrUnread):
		return false
	case errors.Is(err, station.ErrNotMined), errors.Is(err, headers.ErrNotReached),
		errors.Is(err, settle.ErrUnmined), errors.Is(err, settle.ErrDepth), errors.Is(err, settle.ErrSPV):
		return true
	}
	return false
}

// Run sweeps p.Tokens: each is fetched (mined, at least one
// confirmation), checked unspent and
// locked to the deriver's key under its key id (anything else is skipped
// with its reason, never spent), and every one that passes is spent, at
// most settle.MaxWalletInputs, to one output of the total less the fee.
// The same token named twice is spent once; a token named under several
// key ids is spent under the one its lock matches. Running it again is safe: a
// token already spent, by an earlier sweep or anyone, is skipped.
func Run(ctx context.Context, ch Chain, p Params) (Result, error) {
	var res Result
	if p.Deriver == nil || ch == nil {
		return res, errors.New("sweep: deriver and chain are required")
	}
	if p.FeePerKB < MinFeePerKB || p.FeePerKB > MaxFeePerKB {
		return res, fmt.Errorf("sweep: fee rate %d sat/kB, want %d to %d", p.FeePerKB, MinFeePerKB, MaxFeePerKB)
	}
	minConf := max(p.MinConf, 1)
	tx := transaction.NewTransaction()
	var ins []settle.WalletInput
	var credit []bool
	idx := []int{}
	seen := map[string]bool{}
	var heldSat, held uint64
	skip := func(t station.TokenRef, why string) {
		res.Skips = append(res.Skips, Skip{Txid: t.Txid, KeyID: t.KeyID, Reason: why})
	}
	var silent time.Duration // spent on calls with no answer since the last one
	unchecked := func(t station.TokenRef, since time.Time, why string) {
		silent += time.Since(since)
		res.Unchecked++
		res.Skips = append(res.Skips, Skip{Txid: t.Txid, KeyID: t.KeyID, Reason: why, Unchecked: true})
	}
	for _, t := range p.Tokens {
		if t.Held != "" {
			skip(t, "held: "+t.Held)
			continue
		}
		at := fmt.Sprintf("%s:%d", t.Txid, t.Vout)
		if seen[at] {
			continue // spent already in this sweep (another key id may name it: recovery)
		}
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
		from := time.Now()
		if silent >= maxSilence || ctx.Err() != nil {
			unchecked(t, from, "not asked: the chain gives no answer, or the sweep was stopped")
			continue
		}
		st, err := ch.TxStatus(ctx, *id)
		if err != nil {
			why := fmt.Sprintf("fewer than %d confirmations known: %v", minConf, err)
			if answered(err) {
				silent = 0
				skip(t, why)
			} else {
				unchecked(t, from, why)
			}
			continue
		}
		if !st.Known || st.Confirmations < minConf {
			silent = 0
			skip(t, fmt.Sprintf("fewer than %d confirmations", minConf))
			continue
		}
		beef, err := ch.AtomicBEEF(ctx, *id)
		if err != nil {
			unchecked(t, from, "fetch: "+err.Error())
			continue
		}
		_, src, _, err := transaction.ParseBeef(beef)
		if err != nil || src == nil || src.TxID().String() != t.Txid {
			unchecked(t, from, "the chain's BEEF is not this transaction")
			continue
		}
		spender, err := ch.SpentBy(ctx, transaction.Outpoint{Txid: *id, Index: t.Vout})
		if err != nil {
			unchecked(t, from, "spent check: "+err.Error())
			continue
		}
		silent = 0
		if spender != nil {
			skip(t, "spent by "+spender.TxID().String())
			continue
		}
		in := settle.WalletInput{Tx: src, Vout: t.Vout, KeyID: t.KeyID, Counterparty: keys.Other(payer)}
		var sat uint64
		var i int
		if t.Kind == "credit" {
			sat, i, err = addCreditInput(tx, p.Deriver, in)
		} else {
			sat, i, err = settle.AddTokenInput(tx, p.Deriver, in)
		}
		if err != nil {
			skip(t, err.Error())
			continue
		}
		if res.InSat+sat > contract.MaxMoneySat {
			return Result{}, errors.New("sweep: inputs above the money supply")
		}
		if sat <= inputFee(p.FeePerKB) {
			heldSat, held = heldSat+sat, held+1
			// Spending it would lower the output: keep it, unspent and the
			// payee's, for a sweep at a lower rate. A zero-owed close
			// token (21 sat) is held only from 174 sat/kB.
			tx.Inputs = tx.Inputs[:len(tx.Inputs)-1]
			skip(t, fmt.Sprintf("held: %d sat is not above its input fee at %d sat/kB; sweep at a lower rate", sat, p.FeePerKB))
			continue
		}
		res.InSat += sat
		seen[at] = true
		ins, idx, credit = append(ins, in), append(idx, i), append(credit, t.Kind == "credit")
		res.Swept = append(res.Swept, at)
	}
	res.Inputs = len(ins)
	if len(ins) == 0 {
		if held > 0 {
			res.MaxFeePerKB = maxRate(heldSat, BaseBytes+held*InputBytes)
			return res, fmt.Errorf("%w: %d tokens held, %d sat; they sweep at up to %d sat/kB", ErrNothing, held, heldSat, res.MaxFeePerKB)
		}
		return res, ErrNothing
	}
	to := p.To
	if to == nil || len(*to) == 0 {
		res.KeyID = DefaultKeyID(ins[0].Tx.TxID().String(), ins[0].Vout)
		pub, err := p.Deriver.DerivePublicKey(res.KeyID, keys.Anyone(), true)
		if err != nil {
			return Result{}, err
		}
		if to, err = settle.P2PKH(pub); err != nil {
			return Result{}, err
		}
	}
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 0, LockingScript: to})
	// The fee is on the signed size; a signature is at most 73 bytes with
	// its sighash byte, so sign once for the size, then again at the fee.
	for range 2 {
		if err := sign(tx, p.Deriver, ins, idx, credit); err != nil {
			return Result{}, err
		}
		size := uint64(len(tx.Bytes())) + uint64(len(ins)) // a DER signature can grow by a byte
		fee, err := feeFor(size, p.FeePerKB)
		if err != nil {
			return Result{}, err
		}
		res.FeeSat = fee
		if res.FeeSat > math.MaxUint64-Dust || res.InSat < res.FeeSat+Dust {
			res.Swept = nil
			res.MaxFeePerKB = maxRate(res.InSat, size)
			return res, fmt.Errorf("%w: %d sat in, fee %d, dust %d; these sweep at up to %d sat/kB, or with later tokens", ErrNothing, res.InSat, res.FeeSat, Dust, res.MaxFeePerKB)
		}
		res.OutSat = res.InSat - res.FeeSat
		tx.Outputs[0].Satoshis = res.OutSat
	}
	if err := sign(tx, p.Deriver, ins, idx, credit); err != nil {
		return Result{}, err
	}
	res.Raw, res.Txid = tx.Bytes(), tx.TxID().String()
	if p.DryRun {
		return res, nil
	}
	if p.Log != nil {
		if err := p.Log(res); err != nil {
			return res, fmt.Errorf("sweep: log: %w", err)
		}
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

// sign signs the inputs: a credit change (credit[k]: output 1 of a credit
// refund or owed return, or output 0 of an owed return's bump) as P2PKH,
// a token by its PushDrop lock.
func sign(tx *transaction.Transaction, d keys.Deriver, ins []settle.WalletInput, idx []int, credit []bool) error {
	for k, in := range ins {
		if credit[k] {
			if err := signCreditInput(tx, d, idx[k], in); err != nil {
				return err
			}
			continue
		}
		if err := settle.SignTokenInput(tx, d, idx[k], in); err != nil {
			return err
		}
	}
	return nil
}

// addCreditInput appends the payee's change of a credit refund:
// output in.Vout of in.Tx, a P2PKH to d's key under in.KeyID.
func addCreditInput(tx *transaction.Transaction, d keys.Deriver, in settle.WalletInput) (uint64, int, error) {
	if in.Tx == nil || int(in.Vout) >= len(in.Tx.Outputs) {
		return 0, 0, errors.New("sweep: no credit change output")
	}
	pub, err := d.DerivePublicKey(in.KeyID, in.Counterparty, true)
	if err != nil {
		return 0, 0, err
	}
	lock, err := settle.P2PKH(pub)
	if err != nil {
		return 0, 0, err
	}
	src := in.Tx.Outputs[in.Vout]
	if src.LockingScript == nil || !bytes.Equal(*src.LockingScript, *lock) {
		return 0, 0, fmt.Errorf("sweep: the credit change is not locked to key %q", in.KeyID)
	}
	if src.Satoshis > contract.MaxMoneySat {
		return 0, 0, errors.New("sweep: value above the money supply")
	}
	tx.AddInput(&transaction.TransactionInput{
		SourceTXID: in.Tx.TxID(), SourceTxOutIndex: in.Vout, SourceTransaction: in.Tx,
		SequenceNumber: transaction.DefaultSequenceNumber,
	})
	return src.Satoshis, len(tx.Inputs) - 1, nil
}

// signCreditInput signs input index, a credit change added by
// addCreditInput: <sig||0x41> <pubkey>.
func signCreditInput(tx *transaction.Transaction, d keys.Deriver, index int, in settle.WalletInput) error {
	sh, err := tx.CalcInputSignatureHash(uint32(index), settle.SigHash)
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
	pub, err := d.DerivePublicKey(in.KeyID, in.Counterparty, true)
	if err != nil {
		return err
	}
	u := &script.Script{}
	if err := u.AppendPushData(append(der, byte(settle.SigHash))); err != nil {
		return err
	}
	if err := u.AppendPushData(pub.Compressed()); err != nil {
		return err
	}
	tx.Inputs[index].UnlockingScript = u
	return nil
}
