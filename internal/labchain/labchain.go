// Package labchain is bflow's synthetic lab chain: a UTXO set, script
// verification through go-sdk's interpreter, lock-time finality, blocks with
// real Merkle trees over their transactions, headers ground to a small proof
// of work, BUMPs for every mined transaction, a header store go-sdk's SPV
// accepts as a chain tracker, and a loopback-only HTTP API for daemons in
// separate processes. It mines on demand. Nothing here touches a network
// beyond loopback, and nothing here is a real chain: no reorgs, no fees
// policy, no coinbase maturity, no difficulty rules.
//
// Every coin on it is minted by the lab chain itself: a lab coinbase (Mine,
// MineEmpty, POST /v1/mine) or a lab faucet transaction (Fund, FundKey).
// Coinbase and faucet: only on the synthetic lab chain (development and
// tests).
package labchain

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"sync"

	"github.com/bsv-blockchain/go-sdk/block"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/script/interpreter"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
	"github.com/bsv-blockchain/go-sdk/transaction/template/p2pkh"
	"github.com/lightwebinc/bcommon/headerwork"
)

// Submission refusals, testable with errors.Is.
var (
	ErrNilTx        = errors.New("labchain: nil transaction")
	ErrNoInputs     = errors.New("labchain: transaction has no inputs or no outputs")
	ErrCoinbase     = errors.New("labchain: only the lab chain mints (null outpoint input)")
	ErrMissingInput = errors.New("labchain: input spends an unknown output")
	ErrDoubleSpend  = errors.New("labchain: input spends an output already spent")
	ErrNonFinal     = errors.New("labchain: transaction is not final at the next block")
	ErrScript       = errors.New("labchain: script verification failed")
	ErrValue        = errors.New("labchain: outputs exceed inputs")
	ErrKnown        = errors.New("labchain: transaction already known")
	ErrNotFound     = errors.New("labchain: transaction not found")
	ErrTooLarge     = errors.New("labchain: transaction above the size bound")
)

// MaxTxBytes bounds a submitted transaction (PoC bound).
const MaxTxBytes = 1 << 20

// LockTimeThreshold separates height lock times from time lock times.
const LockTimeThreshold = 500_000_000

// Options configures a chain. Zero values take the defaults.
type Options struct {
	Seed          uint64 // distinguishes coinbases of separate chains
	StartHeight   uint32 // tip height before the first block (default 1000)
	StartTime     uint32 // tip time before the first block (default 1_790_000_000)
	BlockInterval uint32 // seconds between block timestamps (default 600)
	GrindBits     int    // leading zero bits each header is ground to (default 8, max 24)
}

// MaxGrindBits bounds proof-of-work grinding so a test cannot ask for a
// search that never ends in practice.
const MaxGrindBits = 24

// Block is a mined block.
type Block struct {
	Height uint32
	Header block.Header
	Txids  []chainhash.Hash // in block order; index 0 is the lab coinbase
}

type txEntry struct {
	raw      []byte
	height   uint32 // 0 while pending
	path     *transaction.MerklePath
	parents  []chainhash.Hash
	coinbase bool
}

// Chain is a synthetic chain. It is safe for concurrent use.
type Chain struct {
	store *HeaderStore
	opts  Options

	mu      sync.Mutex
	height  uint32
	prev    chainhash.Hash
	time    uint32
	mints   uint64
	txs     map[chainhash.Hash]*txEntry
	utxos   map[transaction.Outpoint]*transaction.TransactionOutput
	spent   map[transaction.Outpoint]chainhash.Hash
	pending []chainhash.Hash
}

// New starts a chain.
func New(o Options) (*Chain, error) {
	if o.StartHeight == 0 {
		o.StartHeight = 1000
	}
	if o.StartTime == 0 {
		o.StartTime = 1_790_000_000
	}
	if o.BlockInterval == 0 {
		o.BlockInterval = 600
	}
	if o.GrindBits == 0 {
		o.GrindBits = 8
	}
	if o.GrindBits < 0 || o.GrindBits > MaxGrindBits {
		return nil, fmt.Errorf("labchain: grind bits %d outside [0, %d]", o.GrindBits, MaxGrindBits)
	}
	store := NewHeaderStore()
	store.tip = o.StartHeight
	return &Chain{
		store:  store,
		opts:   o,
		height: o.StartHeight,
		time:   o.StartTime,
		txs:    map[chainhash.Hash]*txEntry{},
		utxos:  map[transaction.Outpoint]*transaction.TransactionOutput{},
		spent:  map[transaction.Outpoint]chainhash.Hash{},
	}, nil
}

// Tracker is the chain's header store, a go-sdk chaintracker.ChainTracker.
func (c *Chain) Tracker() *HeaderStore { return c.store }

var _ chaintracker.ChainTracker = (*HeaderStore)(nil)

// Height is the tip height.
func (c *Chain) Height() uint32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.height
}

// Time is the tip's timestamp.
func (c *Chain) Time() uint32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.time
}

// IsFinal reports whether tx may be mined in a block at blockHeight whose
// lock-time clock reads blockTime (Bitcoin's IsFinalTx; the lab uses the tip
// time, not a median time past).
func IsFinal(tx *transaction.Transaction, blockHeight, blockTime uint32) bool {
	if tx.LockTime == 0 {
		return true
	}
	cmp := blockHeight
	if tx.LockTime >= LockTimeThreshold {
		cmp = blockTime
	}
	if tx.LockTime < cmp {
		return true
	}
	for _, in := range tx.Inputs {
		if in.SequenceNumber != transaction.DefaultSequenceNumber {
			return false
		}
	}
	return true
}

// Submit validates tx against the UTXO set (confirmed outputs and outputs of
// pending transactions), finality at the next block, every input script, and
// value, then holds it for the next Mine. The caller's transaction is not
// modified.
func (c *Chain) Submit(tx *transaction.Transaction) (chainhash.Hash, error) {
	if tx == nil {
		return chainhash.Hash{}, ErrNilTx
	}
	raw := tx.Bytes()
	if len(raw) > MaxTxBytes {
		return chainhash.Hash{}, ErrTooLarge
	}
	return c.submitRaw(raw)
}

// SubmitRaw is Submit over serialized bytes (the loopback API's path). The
// size bound is checked before parsing.
func (c *Chain) SubmitRaw(raw []byte) (chainhash.Hash, error) {
	if len(raw) > MaxTxBytes {
		return chainhash.Hash{}, ErrTooLarge
	}
	return c.submitRaw(raw)
}

func (c *Chain) submitRaw(raw []byte) (chainhash.Hash, error) {
	tx, err := transaction.NewTransactionFromBytes(raw)
	if err != nil {
		return chainhash.Hash{}, fmt.Errorf("labchain: parse: %w", err)
	}
	if len(tx.Inputs) == 0 || len(tx.Outputs) == 0 {
		return chainhash.Hash{}, ErrNoInputs
	}
	txid := *tx.TxID()

	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.txs[txid]; ok {
		return txid, ErrKnown
	}
	seen := map[transaction.Outpoint]bool{}
	var in uint64
	parents := map[chainhash.Hash]bool{}
	var parentList []chainhash.Hash
	for i, input := range tx.Inputs {
		if input.SourceTXID == nil {
			return chainhash.Hash{}, fmt.Errorf("%w: input %d has no source txid", ErrMissingInput, i)
		}
		op := transaction.Outpoint{Txid: *input.SourceTXID, Index: input.SourceTxOutIndex}
		if op.Txid == (chainhash.Hash{}) {
			return chainhash.Hash{}, ErrCoinbase
		}
		if seen[op] {
			return chainhash.Hash{}, fmt.Errorf("%w: input %d repeats an outpoint", ErrDoubleSpend, i)
		}
		seen[op] = true
		if by, ok := c.spent[op]; ok {
			return chainhash.Hash{}, fmt.Errorf("%w: %s:%d spent by %s", ErrDoubleSpend, op.Txid, op.Index, by)
		}
		prev, ok := c.utxos[op]
		if !ok {
			return chainhash.Hash{}, fmt.Errorf("%w: %s:%d", ErrMissingInput, op.Txid, op.Index)
		}
		if in+prev.Satoshis < in {
			return chainhash.Hash{}, ErrValue
		}
		in += prev.Satoshis
		if !parents[op.Txid] {
			parents[op.Txid] = true
			parentList = append(parentList, op.Txid)
		}
	}
	var out uint64
	for _, o := range tx.Outputs {
		if out+o.Satoshis < out {
			return chainhash.Hash{}, ErrValue
		}
		out += o.Satoshis
	}
	if out > in {
		return chainhash.Hash{}, fmt.Errorf("%w: %d > %d", ErrValue, out, in)
	}
	if !IsFinal(tx, c.height+1, c.time) {
		return chainhash.Hash{}, fmt.Errorf("%w: lock time %d, next height %d", ErrNonFinal, tx.LockTime, c.height+1)
	}
	for i, input := range tx.Inputs {
		prev := c.utxos[transaction.Outpoint{Txid: *input.SourceTXID, Index: input.SourceTxOutIndex}]
		if err := interpreter.NewEngine().Execute(
			interpreter.WithTx(tx, i, prev),
			interpreter.WithForkID(),
			interpreter.WithAfterGenesis(),
			interpreter.WithAfterChronicle(),
		); err != nil {
			return chainhash.Hash{}, fmt.Errorf("%w: input %d: %v", ErrScript, i, err)
		}
	}
	for op := range seen {
		c.spent[op] = txid
		delete(c.utxos, op)
	}
	c.addOutputs(txid, tx)
	c.txs[txid] = &txEntry{raw: append([]byte(nil), raw...), parents: parentList}
	c.pending = append(c.pending, txid)
	return txid, nil
}

func (c *Chain) addOutputs(txid chainhash.Hash, tx *transaction.Transaction) {
	for i, o := range tx.Outputs {
		c.utxos[transaction.Outpoint{Txid: txid, Index: uint32(i)}] = &transaction.TransactionOutput{
			Satoshis:      o.Satoshis,
			LockingScript: script.NewFromBytes(append([]byte(nil), *o.LockingScript...)),
		}
	}
}

// Mine mines the pending transactions into the next block, after a lab
// coinbase. Coinbase: only on the synthetic lab chain (development and
// tests).
func (c *Chain) Mine() (Block, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.mineLocked(nil)
}

// MineEmpty mines n blocks holding only their coinbase (after any pending
// transactions, which go into the first). Coinbase: only on the synthetic
// lab chain (development and tests).
func (c *Chain) MineEmpty(n int) error {
	for i := 0; i < n; i++ {
		if _, err := c.Mine(); err != nil {
			return err
		}
	}
	return nil
}

// SubmitAndMine submits tx and mines it.
func (c *Chain) SubmitAndMine(tx *transaction.Transaction) (Block, error) {
	if _, err := c.Submit(tx); err != nil {
		return Block{}, err
	}
	return c.Mine()
}

// labCoinbase builds a lab coinbase: a null-outpoint input whose script
// carries the height, a counter and the chain seed, so every one is unique.
// Coinbase: only on the synthetic lab chain (development and tests).
func (c *Chain) labCoinbase(height uint32, tag string, outs ...*transaction.TransactionOutput) *transaction.Transaction {
	c.mints++
	var b [20]byte
	binary.LittleEndian.PutUint32(b[0:], height)
	binary.LittleEndian.PutUint64(b[4:], c.mints)
	binary.LittleEndian.PutUint64(b[12:], c.opts.Seed)
	unlock := &script.Script{}
	_ = unlock.AppendPushData(b[:])
	_ = unlock.AppendPushData([]byte("bflow lab " + tag))
	tx := transaction.NewTransaction()
	tx.AddInput(&transaction.TransactionInput{
		SourceTXID:       &chainhash.Hash{},
		SourceTxOutIndex: 0xffffffff,
		UnlockingScript:  unlock,
		SequenceNumber:   transaction.DefaultSequenceNumber,
	})
	if len(outs) == 0 {
		s := &script.Script{}
		_ = s.AppendOpcodes(script.OpFALSE, script.OpRETURN)
		outs = []*transaction.TransactionOutput{{Satoshis: 0, LockingScript: s}}
	}
	for _, o := range outs {
		tx.AddOutput(o)
	}
	return tx
}

// faucetSource is the outpoint every lab faucet transaction names as its
// input. No transaction has this id; the faucet's coin exists because the
// lab chain mines it, as a coinbase's does.
var faucetSource = chainhash.Hash(sha256.Sum256([]byte("bflow lab faucet")))

// labFaucet is a lab coinbase that is not a coinbase: the same unlocking
// data, spending faucetSource instead of the null outpoint. Fund mines it in
// its own block, so it is a proven parent whose coin is spendable at once.
// go-sdk's spv.Verify (from v1.7.2) refuses a coinbase spent before it is
// 100 blocks deep, as a node does; the lab chain has no maturity rule, and
// a faucet coin keeps every height a test or the simulator counts on.
// Faucet: only on the synthetic lab chain (development and tests).
func (c *Chain) labFaucet(height uint32, outs ...*transaction.TransactionOutput) *transaction.Transaction {
	tx := c.labCoinbase(height, "fund", outs...)
	tx.Inputs[0].SourceTXID = &faucetSource
	tx.Inputs[0].SourceTxOutIndex = 0
	return tx
}

// mineLocked mines pending transactions plus extra (already registered)
// into the next block.
func (c *Chain) mineLocked(extra []chainhash.Hash) (Block, error) {
	height := c.height + 1
	cb := c.labCoinbase(height, "coinbase")
	cbid := *cb.TxID()
	c.txs[cbid] = &txEntry{raw: cb.Bytes(), coinbase: true}
	txids := append([]chainhash.Hash{cbid}, c.pending...)
	txids = append(txids, extra...)
	paths, root, err := blockPaths(height, txids)
	if err != nil {
		return Block{}, err
	}
	h := &block.Header{
		Version:    0x20000000,
		PrevHash:   c.prev,
		MerkleRoot: root,
		Timestamp:  c.time + c.opts.BlockInterval,
		Bits:       0x207fffff, // regtest's minimum difficulty; the lab does not check it
	}
	if _, err := headerwork.Grind(h, c.opts.GrindBits); err != nil {
		return Block{}, err
	}
	for i, id := range txids {
		e := c.txs[id]
		e.height = height
		e.path = paths[i]
	}
	c.store.add(height, h)
	c.height, c.prev, c.time = height, h.Hash(), h.Timestamp
	c.pending = nil
	return Block{Height: height, Header: *h, Txids: txids}, nil
}

// ErrReorg refuses a Reorg or an Evict the chain cannot do.
var ErrReorg = errors.New("labchain: reorg")

// Reorg undoes the top n blocks, as a reorganization to a chain that does
// not have them yet: their transactions other than the coinbases go back
// to the pending set in block order, their headers leave the header store,
// and the tip moves back n blocks; the next Mine builds other blocks at
// those heights, so a proof into an undone block no longer checks. Lab
// chain only (tests).
func (c *Chain) Reorg(n int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if n < 1 || uint32(n) > c.height-c.opts.StartHeight {
		return fmt.Errorf("%w: %d blocks of %d", ErrReorg, n, c.height-c.opts.StartHeight)
	}
	from := c.height - uint32(n) + 1
	type back struct {
		h   uint32
		off uint64
		id  chainhash.Hash
	}
	var backs []back
	for id, e := range c.txs {
		switch {
		case e.height < from:
		case e.coinbase:
			delete(c.txs, id)
		default:
			off := uint64(0)
			for _, el := range e.path.Path[0] {
				if el.Txid != nil && *el.Txid {
					off = el.Offset
				}
			}
			backs = append(backs, back{e.height, off, id})
		}
	}
	sort.Slice(backs, func(i, j int) bool {
		if backs[i].h != backs[j].h {
			return backs[i].h < backs[j].h
		}
		return backs[i].off < backs[j].off
	})
	ids := make([]chainhash.Hash, 0, len(backs)+len(c.pending))
	for _, b := range backs {
		e := c.txs[b.id]
		e.height, e.path = 0, nil
		ids = append(ids, b.id)
	}
	c.pending = append(ids, c.pending...)
	c.store.cut(from)
	c.height = from - 1
	c.prev, c.time = chainhash.Hash{}, c.opts.StartTime
	if h, ok := c.store.Header(c.height); ok {
		c.prev, c.time = h.Hash(), h.Timestamp
	}
	return nil
}

// Evict drops a pending transaction, as a node's mempool does for one a
// conflicting transaction replaced: its inputs are unspent again and its
// outputs are gone. A transaction that is mined, or whose outputs a
// pending transaction spends, is refused. Lab chain only (tests).
func (c *Chain) Evict(txid chainhash.Hash) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.txs[txid]
	if !ok || e.height != 0 {
		return fmt.Errorf("%w: %s is not pending", ErrReorg, txid)
	}
	for op := range c.spent {
		if op.Txid == txid {
			return fmt.Errorf("%w: an output of %s is spent", ErrReorg, txid)
		}
	}
	tx, err := transaction.NewTransactionFromBytes(e.raw)
	if err != nil {
		return err
	}
	for _, in := range tx.Inputs {
		op := transaction.Outpoint{Txid: *in.SourceTXID, Index: in.SourceTxOutIndex}
		pe, ok := c.txs[op.Txid]
		if !ok {
			return fmt.Errorf("%w: parent %s unknown", ErrReorg, op.Txid)
		}
		parent, err := transaction.NewTransactionFromBytes(pe.raw)
		if err != nil || int(op.Index) >= len(parent.Outputs) {
			return fmt.Errorf("%w: parent output %s:%d", ErrReorg, op.Txid, op.Index)
		}
		o := parent.Outputs[op.Index]
		c.utxos[op] = &transaction.TransactionOutput{Satoshis: o.Satoshis, LockingScript: script.NewFromBytes(append([]byte(nil), *o.LockingScript...))}
		delete(c.spent, op)
	}
	for i := range tx.Outputs {
		delete(c.utxos, transaction.Outpoint{Txid: txid, Index: uint32(i)})
	}
	delete(c.txs, txid)
	for i, id := range c.pending {
		if id == txid {
			c.pending = append(c.pending[:i:i], c.pending[i+1:]...)
			break
		}
	}
	return nil
}

// Fund mints a transaction paying sats to lock and mines it in its own block
// (after that block's coinbase), so it is a proven parent: the returned copy
// carries its BUMP. The coin is a lab faucet's (labFaucet). Faucet: only on
// the synthetic lab chain (development and tests).
func (c *Chain) Fund(lock *script.Script, sats uint64) (*transaction.Transaction, error) {
	if lock == nil {
		return nil, errors.New("labchain: nil locking script")
	}
	c.mu.Lock()
	tx := c.labFaucet(c.height+1, &transaction.TransactionOutput{Satoshis: sats, LockingScript: lock})
	txid := *tx.TxID()
	c.txs[txid] = &txEntry{raw: tx.Bytes()}
	c.addOutputs(txid, tx)
	_, err := c.mineLocked([]chainhash.Hash{txid})
	c.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return c.Transaction(txid)
}

// FundKey is Fund to pub's P2PKH. Coinbase: only on the synthetic lab chain
// (development and tests).
func (c *Chain) FundKey(pub *ec.PublicKey, sats uint64) (*transaction.Transaction, error) {
	lock, err := P2PKH(pub)
	if err != nil {
		return nil, err
	}
	return c.Fund(lock, sats)
}

// Transaction returns a fresh copy of a known transaction: with its BUMP if
// it is mined, otherwise with every input's SourceTransaction wired back to
// mined ancestors, so AtomicBEEF can be built from it.
func (c *Chain) Transaction(txid chainhash.Hash) (*transaction.Transaction, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.copyLocked(txid, map[chainhash.Hash]*transaction.Transaction{})
}

func (c *Chain) copyLocked(txid chainhash.Hash, memo map[chainhash.Hash]*transaction.Transaction) (*transaction.Transaction, error) {
	if t, ok := memo[txid]; ok {
		return t, nil
	}
	e, ok := c.txs[txid]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNotFound, txid)
	}
	tx, err := transaction.NewTransactionFromBytes(e.raw)
	if err != nil {
		return nil, err
	}
	memo[txid] = tx
	if e.height != 0 {
		tx.MerklePath = e.path.Clone()
		return tx, nil
	}
	for _, in := range tx.Inputs {
		parent, err := c.copyLocked(*in.SourceTXID, memo)
		if err != nil {
			return nil, err
		}
		in.SourceTransaction = parent
	}
	return tx, nil
}

// AtomicBEEF returns a known transaction as Atomic BEEF (BRC-95).
func (c *Chain) AtomicBEEF(txid chainhash.Hash) ([]byte, error) {
	tx, err := c.Transaction(txid)
	if err != nil {
		return nil, err
	}
	return tx.AtomicBEEF(false)
}

// Status reports a transaction's height (0 while pending) and confirmations.
type Status struct {
	Known         bool   `json:"known"`
	Height        uint32 `json:"height"`
	Confirmations uint32 `json:"confirmations"`
}

// TxStatus reports txid's status.
func (c *Chain) TxStatus(txid chainhash.Hash) Status {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.txs[txid]
	if !ok {
		return Status{}
	}
	if e.height == 0 {
		return Status{Known: true}
	}
	return Status{Known: true, Height: e.height, Confirmations: c.height - e.height + 1}
}

// UTXO returns an unspent output (confirmed or created by a pending
// transaction).
func (c *Chain) UTXO(op transaction.Outpoint) (*transaction.TransactionOutput, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	o, ok := c.utxos[op]
	if !ok {
		return nil, false
	}
	return &transaction.TransactionOutput{Satoshis: o.Satoshis, LockingScript: script.NewFromBytes(append([]byte(nil), *o.LockingScript...))}, true
}

// SpentBy returns the transaction that spent op, if any.
func (c *Chain) SpentBy(op transaction.Outpoint) (chainhash.Hash, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	h, ok := c.spent[op]
	return h, ok
}

// P2PKH returns the pay-to-public-key-hash lock for pub.
func P2PKH(pub *ec.PublicKey) (*script.Script, error) {
	if pub == nil {
		return nil, errors.New("labchain: nil key")
	}
	addr, err := script.NewAddressFromPublicKey(pub, true)
	if err != nil {
		return nil, err
	}
	return p2pkh.Lock(addr)
}

// blockPaths builds the block's Merkle tree (Bitcoin's: an odd level pairs
// its last node with itself) and one BUMP per transaction.
func blockPaths(height uint32, txids []chainhash.Hash) ([]*transaction.MerklePath, chainhash.Hash, error) {
	n := len(txids)
	if n == 0 {
		return nil, chainhash.Hash{}, errors.New("labchain: empty block")
	}
	if n == 1 {
		mp, err := transaction.NewMerklePathFromCoinbaseTxid(&txids[0], height)
		return []*transaction.MerklePath{mp}, txids[0], err
	}
	levels := [][]chainhash.Hash{append([]chainhash.Hash(nil), txids...)}
	for len(levels[len(levels)-1]) > 1 {
		cur := levels[len(levels)-1]
		next := make([]chainhash.Hash, (len(cur)+1)/2)
		for i := range next {
			l := cur[2*i]
			r := l
			if 2*i+1 < len(cur) {
				r = cur[2*i+1]
			}
			next[i] = *transaction.MerkleTreeParent(&l, &r)
		}
		levels = append(levels, next)
	}
	root := levels[len(levels)-1][0]
	yes := true
	paths := make([]*transaction.MerklePath, n)
	for idx := range txids {
		path := make([][]*transaction.PathElement, len(levels)-1)
		pos := uint64(idx)
		for h := 0; h < len(levels)-1; h++ {
			level := levels[h]
			sib := pos ^ 1
			var el *transaction.PathElement
			if sib >= uint64(len(level)) {
				el = &transaction.PathElement{Offset: sib, Duplicate: &yes}
			} else {
				hh := level[sib]
				el = &transaction.PathElement{Offset: sib, Hash: &hh}
			}
			if h == 0 {
				leaf := txids[idx]
				self := &transaction.PathElement{Offset: pos, Hash: &leaf, Txid: &yes}
				if sib < pos {
					path[0] = []*transaction.PathElement{el, self}
				} else {
					path[0] = []*transaction.PathElement{self, el}
				}
			} else {
				path[h] = []*transaction.PathElement{el}
			}
			pos >>= 1
		}
		mp := transaction.NewMerklePath(height, path)
		got, err := mp.ComputeRoot(&txids[idx])
		if err != nil || *got != root {
			return nil, chainhash.Hash{}, fmt.Errorf("labchain: BUMP for index %d does not reach the root", idx)
		}
		paths[idx] = mp
	}
	return paths, root, nil
}

// HeaderStore maps heights to headers and their Merkle roots. It implements
// go-sdk's chaintracker.ChainTracker.
type HeaderStore struct {
	mu      sync.RWMutex
	headers map[uint32]block.Header
	tip     uint32
}

// NewHeaderStore returns an empty store.
func NewHeaderStore() *HeaderStore { return &HeaderStore{headers: map[uint32]block.Header{}} }

func (s *HeaderStore) add(height uint32, h *block.Header) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.headers[height] = *h
	if height > s.tip {
		s.tip = height
	}
}

// cut drops the headers from height on; the tip is the height before.
func (s *HeaderStore) cut(from uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for h := range s.headers {
		if h >= from {
			delete(s.headers, h)
		}
	}
	s.tip = from - 1
}

// Header returns the header at height.
func (s *HeaderStore) Header(height uint32) (block.Header, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	h, ok := s.headers[height]
	return h, ok
}

// IsValidRootForHeight reports whether root is the Merkle root of the block
// at height.
func (s *HeaderStore) IsValidRootForHeight(_ context.Context, root *chainhash.Hash, height uint32) (bool, error) {
	if root == nil {
		return false, nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	h, ok := s.headers[height]
	return ok && h.MerkleRoot == *root, nil
}

// CurrentHeight is the tip height (0 before the first block).
func (s *HeaderStore) CurrentHeight(context.Context) (uint32, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.tip, nil
}
