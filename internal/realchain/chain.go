// Package realchain is bflow's chain seam on a real chain: a broadcaster with
// the ARC interface to submit, a chain view for transactions and proofs, a
// header source whose every header carries its work for SPV, and a BRC-100
// wallet that funds a payer's legs.
//
// Everything that checks or talks to a service is bcommon's: headers (the
// header source and its proof-of-work check), publish (the broadcaster),
// nodeapi (the chain view, its proofs checked against the headers),
// producer.Proofs (who is asked whether a transaction mined), walletfund and
// jsonwallet (the wallet), guard (bytes from a service). This package only
// fits them to station.Chain and station.Wallet. The SPV check itself stays
// where it was, settle.VerifyTx.
//
// Fail closed: a transaction counts as submitted only once the network took
// it, evidence is handed out only once it has a proof at a height the header
// source has reached, and nothing here mines.
package realchain

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"

	"github.com/lightwebinc/bcommon/guard"
	"github.com/lightwebinc/bcommon/headers"
	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/bcommon/producer"
	"github.com/lightwebinc/bcommon/publish"

	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/station"
)

// MaxTxBytes bounds one transaction this package submits or reads from the
// chain view (a funding, settlement or refund transaction is a few hundred
// bytes; a wallet's payment may have many inputs).
const MaxTxBytes = 1 << 20

// maxKept bounds the transactions kept in memory for the next spend.
const maxKept = 1024

// DefaultSubmitTimeout bounds one Submit, the network's verdict included.
const DefaultSubmitTimeout = 30 * time.Second

// DefaultReadTimeout bounds one AtomicBEEF.
const DefaultReadTimeout = 20 * time.Second

// Refusals, testable with errors.Is.
var (
	// ErrConfig is a chain that is missing a part.
	ErrConfig = errors.New("realchain: not configured")
	// ErrNoMining refuses Mine: only the local test chain mines on demand.
	ErrNoMining = errors.New("realchain: a real chain is not mined on demand")
	// ErrTx is a transaction that does not parse, is over the bound, or is
	// not the one asked for.
	ErrTx = errors.New("realchain: bad transaction")
	// ErrParent is an input whose parent transaction could not be read, so
	// the transaction cannot be sent in Extended Format.
	ErrParent = errors.New("realchain: parent transaction not available")
	// ErrRefused is a transaction the network will not mine.
	ErrRefused = errors.New("realchain: the network refused the transaction")
	// ErrNoVerdict is a transaction the broadcaster holds that the network
	// has neither taken nor refused yet. It is not submitted; ask again.
	ErrNoVerdict = errors.New("realchain: no network verdict yet")
	// ErrNotMined is a transaction with no proof yet. Ask again.
	ErrNotMined = errors.New("realchain: not mined yet")
)

// StatusSource is the broadcaster's own record of a transaction it was
// sent: *publish.Arcade. An unknown transaction is publish.ErrArcadeUnknown.
type StatusSource interface {
	Status(ctx context.Context, txid string) (*publish.ArcadeStatus, error)
}

// ProofSource says whether a transaction mined and gives its proof:
// producer.Proofs. Not mined yet is nodeapi.ErrNotMined, refused is
// producer.ErrRefused.
type ProofSource interface {
	Of(ctx context.Context, txid string) (*transaction.MerklePath, uint32, error)
}

// Chain is station.Chain on a real chain.
type Chain struct {
	// Headers is the SPV header source (never nil). It must check the work
	// of what it answers: headers.Client does, a native source being a
	// header daemon or bridge that received the headers itself.
	Headers chaintracker.ChainTracker
	// Settler takes a transaction for mining and answers with the network's
	// verdict: a broadcaster with the ARC interface.
	Settler publish.Settler
	// Status is the broadcaster's record, asked before a transaction is
	// sent again.
	Status StatusSource
	// Proofs answers whether a transaction mined.
	Proofs ProofSource
	// Txs reads a transaction by txid: the parents of what is submitted and
	// a counterparty's settlement.
	Txs nodeapi.TxSource
	// Spends says what spent an output. A transaction the broadcaster holds
	// as taken is still refused when it shows an input spent by another
	// transaction, as bcommon's Arcade.Submit refuses one it sends.
	Spends nodeapi.SpendSource
	// SubmitTimeout and ReadTimeout bound one call (defaults above).
	SubmitTimeout, ReadTimeout time.Duration
	// Note receives a line an operator should see (optional): a refusal
	// found while waiting for a proof.
	Note func(format string, args ...any)

	// ReadOnly is a chain that only reads (OpenReader): it has no
	// broadcaster and Submit refuses.
	ReadOnly bool

	mu   sync.Mutex
	kept map[chainhash.Hash][]byte
}

func (c *Chain) check() error {
	switch {
	case c == nil:
		return fmt.Errorf("%w: nil chain", ErrConfig)
	case isNilTracker(c.Headers):
		return fmt.Errorf("%w: no header source", ErrConfig)
	case !c.ReadOnly && (c.Settler == nil || c.Status == nil):
		return fmt.Errorf("%w: no broadcaster", ErrConfig)
	case c.Proofs == nil || c.Txs == nil || c.Spends == nil:
		return fmt.Errorf("%w: no chain view", ErrConfig)
	}
	return nil
}

func isNilTracker(t chaintracker.ChainTracker) bool {
	if t == nil {
		return true
	}
	v := reflect.ValueOf(t)
	return v.Kind() == reflect.Pointer && v.IsNil()
}

func (c *Chain) note(format string, args ...any) {
	if c.Note != nil {
		c.Note(format, args...)
	}
}

// IsValidRootForHeight implements chaintracker.ChainTracker over Headers.
func (c *Chain) IsValidRootForHeight(ctx context.Context, root *chainhash.Hash, height uint32) (bool, error) {
	if c == nil || isNilTracker(c.Headers) {
		return false, fmt.Errorf("%w: no header source", ErrConfig)
	}
	return c.Headers.IsValidRootForHeight(ctx, root, height)
}

// HeaderTime implements station.HeaderTimer over Headers, when they give
// header times; otherwise station.ErrNoHeaderTime.
func (c *Chain) HeaderTime(ctx context.Context, height uint32) (time.Time, error) {
	if c == nil || isNilTracker(c.Headers) {
		return time.Time{}, fmt.Errorf("%w: no header source", ErrConfig)
	}
	ht, ok := c.Headers.(station.HeaderTimer)
	if !ok {
		return time.Time{}, station.ErrNoHeaderTime
	}
	return ht.HeaderTime(ctx, height)
}

// CurrentHeight implements chaintracker.ChainTracker over Headers.
func (c *Chain) CurrentHeight(ctx context.Context) (uint32, error) {
	if c == nil || isNilTracker(c.Headers) {
		return 0, fmt.Errorf("%w: no header source", ErrConfig)
	}
	return c.Headers.CurrentHeight(ctx)
}

// Mine refuses: nothing here mines.
func (c *Chain) Mine(context.Context, int) (uint32, error) { return 0, ErrNoMining }

// Remember keeps a transaction this process made or was handed (a wallet's
// payment), so that its spender can be sent in Extended Format without
// asking the chain view for it.
func (c *Chain) Remember(tx *transaction.Transaction) {
	if c == nil || tx == nil {
		return
	}
	c.keep(*tx.TxID(), tx.Bytes())
}

func (c *Chain) keep(id chainhash.Hash, raw []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.kept == nil {
		c.kept = map[chainhash.Hash][]byte{}
	}
	if _, ok := c.kept[id]; !ok && len(c.kept) >= maxKept {
		for k := range c.kept { // any one: the chain view still has it
			delete(c.kept, k)
			break
		}
	}
	c.kept[id] = raw
}

// ProveDepth passes a depth proof to the header source when it can give one
// (Headers); a source that cannot is taken at its tip.
func (c *Chain) ProveDepth(ctx context.Context, height, depth uint32, root chainhash.Hash) error {
	if c == nil || isNilTracker(c.Headers) {
		return fmt.Errorf("%w: no header source", ErrConfig)
	}
	if p, ok := c.Headers.(settle.DepthProver); ok {
		return p.ProveDepth(ctx, height, depth, root)
	}
	return nil
}

// Kept is the copy of a transaction this process made or was handed, by
// txid in hex: producer.Proofs asks it so that an unmined transaction is
// held to the chain view's word on its inputs.
func (c *Chain) Kept(txid string) (*transaction.Transaction, error) {
	id, err := chainhash.NewHashFromHex(txid)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrTx, err)
	}
	c.mu.Lock()
	raw, ok := c.kept[*id]
	c.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("%w: %s is not kept", ErrTx, txid)
	}
	return guard.ParseTransaction(raw, MaxTxBytes)
}

// tx is a fresh copy of the transaction txid names: the kept one, else the
// chain view's, which must hash to txid.
func (c *Chain) tx(ctx context.Context, id chainhash.Hash) (*transaction.Transaction, error) {
	c.mu.Lock()
	raw, ok := c.kept[id]
	c.mu.Unlock()
	if !ok {
		var err error
		if raw, err = c.Txs.TxRaw(ctx, id.String()); err != nil {
			return nil, err
		}
	}
	tx, err := guard.ParseTransaction(raw, MaxTxBytes)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrTx, err)
	}
	if *tx.TxID() != id {
		return nil, fmt.Errorf("%w: the chain view answered %s for %s", ErrTx, tx.TxID(), id)
	}
	if !ok {
		c.keep(id, raw)
	}
	return tx, nil
}

// SpentBy is the transaction the chain view shows spending op, mined or not,
// or nil when the view shows the output unspent. A view that cannot say is
// an error: nil is the view's word that nothing spent it.
func (c *Chain) SpentBy(ctx context.Context, op transaction.Outpoint) (*transaction.Transaction, error) {
	if err := c.check(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, orDefault(c.ReadTimeout, DefaultReadTimeout))
	defer cancel()
	by, err := c.Spends.Spender(ctx, op.Txid.String(), op.Index)
	if err != nil || by == "" {
		return nil, err
	}
	id, err := chainhash.NewHashFromHex(by)
	if err != nil || len(by) != 64 {
		return nil, fmt.Errorf("%w: the chain view named spender %.80q", ErrTx, by)
	}
	return c.tx(ctx, *id)
}

// Submit sends a signed transaction for mining and returns nil only once the
// network has taken it. It may be called again with the same transaction:
// the broadcaster is asked first what became of it, so a transaction already
// taken is not an error and one the network refused stays refused.
//
// The broadcaster wants Extended Format, so each input's parent is read from
// what this process kept or from the chain view.
func (c *Chain) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	if err := c.check(); err != nil {
		return chainhash.Hash{}, err
	}
	if c.ReadOnly {
		return chainhash.Hash{}, fmt.Errorf("%w: this chain only reads", ErrConfig)
	}
	if len(raw) > MaxTxBytes {
		return chainhash.Hash{}, fmt.Errorf("%w: %d bytes", ErrTx, len(raw))
	}
	tx, err := guard.ParseTransaction(raw, MaxTxBytes)
	if err != nil {
		return chainhash.Hash{}, fmt.Errorf("%w: %v", ErrTx, err)
	}
	id := *tx.TxID()
	ctx, cancel := context.WithTimeout(ctx, orDefault(c.SubmitTimeout, DefaultSubmitTimeout))
	defer cancel()

	st, err := c.Status.Status(ctx, id.String())
	switch {
	case err == nil && st == nil:
		return id, fmt.Errorf("realchain: the broadcaster answered nothing for %s", id)
	case err == nil && st.Refused():
		return id, fmt.Errorf("%w: %s: %s", ErrRefused, id, st.Why())
	case err == nil && st.Accepted():
		// Taken, by the broadcaster's record. That record has been wrong
		// about a transaction whose input was already spent, so it is held
		// to the chain view as a fresh submission is.
		if serr := nodeapi.SpentElsewhereIn(ctx, c.Spends, tx); serr != nil {
			return id, fmt.Errorf("%w: %s: %w", ErrRefused, id, serr)
		}
		c.keep(id, raw)
		return id, nil
	case err != nil && !errors.Is(err, publish.ErrArcadeUnknown):
		return id, fmt.Errorf("realchain: broadcaster status of %s: %w", id, err)
	}
	// Unknown to the broadcaster, or held with no verdict: send it.
	for i, in := range tx.Inputs {
		if in.SourceTXID == nil {
			return id, fmt.Errorf("%w: input %d names no parent", ErrTx, i)
		}
		parent, err := c.tx(ctx, *in.SourceTXID)
		if err != nil {
			return id, fmt.Errorf("%w: input %d spends %s: %v", ErrParent, i, in.SourceTXID, err)
		}
		if int(in.SourceTxOutIndex) >= len(parent.Outputs) {
			return id, fmt.Errorf("%w: input %d spends output %d of %s, which has %d", ErrTx, i, in.SourceTxOutIndex, in.SourceTXID, len(parent.Outputs))
		}
		in.SourceTransaction = parent
	}
	c.keep(id, raw)
	if err := c.Settler.Submit(ctx, tx); err != nil {
		switch {
		case errors.Is(err, publish.ErrUnresolved):
			return id, fmt.Errorf("%w: %w", ErrNoVerdict, err)
		case errors.Is(err, nodeapi.ErrDoubleSpent):
			return id, fmt.Errorf("%w: %w", ErrRefused, err)
		}
		return id, fmt.Errorf("realchain: submit %s: %w", id, err)
	}
	return id, nil
}

// AtomicBEEF is the Atomic BEEF (BRC-95) of a mined transaction: the
// transaction and its merkle path. It is an error while the transaction has
// no proof, and while the header source has not reached the proof's block:
// a proof handed on then would be refused by a header source that is only
// behind, and the caller asks again at its next step.
//
// The proof is not judged here. The caller's SPV check (settle.VerifyTx)
// holds its root to the header source and its depth to the contract.
func (c *Chain) AtomicBEEF(ctx context.Context, txid chainhash.Hash) ([]byte, error) {
	if err := c.check(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, orDefault(c.ReadTimeout, DefaultReadTimeout))
	defer cancel()
	mp, height, err := c.Proofs.Of(ctx, txid.String())
	switch {
	case errors.Is(err, nodeapi.ErrNotMined):
		return nil, fmt.Errorf("%w: %s: %w", ErrNotMined, txid, station.ErrNotMined)
	case errors.Is(err, producer.ErrRefused):
		c.note("transaction %s will not mine: %v", txid, err)
		return nil, fmt.Errorf("%w: %s: %w: %w", ErrRefused, txid, station.ErrNotMined, err)
	case err != nil:
		return nil, fmt.Errorf("realchain: proof of %s: %w", txid, err)
	case mp == nil || mp.BlockHeight != height:
		return nil, fmt.Errorf("realchain: proof of %s names no single height", txid)
	}
	reached, err := headers.Reached(ctx, c.Headers, height)
	if err != nil {
		return nil, fmt.Errorf("realchain: header source tip: %w", err)
	}
	if !reached {
		return nil, fmt.Errorf("%w: %s is in block %d: %w", ErrNotMined, txid, height, headers.ErrNotReached)
	}
	tx, err := c.tx(ctx, txid)
	if err != nil {
		return nil, fmt.Errorf("realchain: transaction %s: %w", txid, err)
	}
	tx.MerklePath = mp
	beef, err := tx.AtomicBEEF(false)
	if err != nil {
		return nil, fmt.Errorf("realchain: BEEF of %s: %w", txid, err)
	}
	return beef, nil
}

func orDefault(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}

var (
	_ station.HeaderTimer = (*Chain)(nil)
	_ station.HeaderTimer = (*Headers)(nil)
)
