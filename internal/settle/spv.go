package settle

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"reflect"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/spv"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
)

// MaxBEEFBytes bounds settlement or funding evidence, checked before it is
// parsed (not frozen; a lane frame is at most 1 MiB).
const MaxBEEFBytes = 512 << 10

// atomicBEEFMagic is BRC-95's version word, little-endian 0x01010101.
const atomicBEEFMagic = 0x01010101

// SPV wrapper refusals, testable with errors.Is. ErrUnmined, ErrDepth and
// ErrUnread are retryable (Retryable): the evidence may pass once the chain
// moves on, or its headers can be read.
var (
	ErrNilTracker = errors.New("settle: nil chain tracker (go-sdk would substitute a network tracker)")
	ErrNilTx      = errors.New("settle: nil transaction")
	ErrBEEF       = errors.New("settle: evidence is not Atomic BEEF")
	ErrTooLarge   = errors.New("settle: evidence above its byte bound")
	ErrSubject    = errors.New("settle: evidence is for another transaction")
	ErrSPV        = errors.New("settle: SPV verification failed")
	ErrUnmined    = errors.New("settle: transaction is not mined yet")
	ErrDepth      = errors.New("settle: transaction is below the confirmation depth")
	// ErrAhead comes with ErrSPV: the block is more than MaxProofAhead above
	// the tracker's tip. Evidence read from a station's own chain (not a
	// counterparty's) may wait for its header source all the same.
	ErrAhead = errors.New("settle: block is above the tracker tip")
	// ErrUnread comes with ErrSPV: the tracker gave no answer, so nothing
	// is known of the evidence.
	ErrUnread = errors.New("settle: the headers could not be read")
)

// MaxProofAhead is how far above the tracker's tip a proof's block may be
// and still wait for the tracker to catch up: a header source a block or
// two behind is ordinary, and that evidence is retryable. Evidence naming a
// block further above the tip is refused for good (ErrSPV): a counterparty
// could otherwise park evidence for a block that will not exist for years
// and have it checked again on every step.
const MaxProofAhead = 2

// ErrDepthRefuted is a DepthProver's final "no": the headers above the
// block do not exist as the tip made them look. A DepthProver wraps it.
var ErrDepthRefuted = errors.New("settle: the blocks on top of the transaction's block do not check")

// DepthProver is an optional part of a chain tracker. The tip a tracker
// reports is its word; a tracker that can show the blocks counted on top
// of a transaction's block implements ProveDepth, and VerifyTx asks it
// after the count passes, with the merkle root the transaction's own proof
// computes: the block at height must be the one that commits to that root,
// by the prover's own reading of the header and not by a root it kept. An
// error wrapping ErrDepthRefuted is final; any other error is retryable
// (the tracker could not show it yet, or its block at height changed
// between two reads, in which case the next check of the proof decides).
type DepthProver interface {
	ProveDepth(ctx context.Context, height, depth uint32, root chainhash.Hash) error
}

// ahead is the refusal for evidence whose block is above the tracker's tip.
func ahead(tip, block uint32) error {
	if block-tip > MaxProofAhead {
		return fmt.Errorf("%w: %w: block %d is %d above tip %d (at most %d waits)", ErrSPV, ErrAhead, block, block-tip, tip, MaxProofAhead)
	}
	return fmt.Errorf("%w: tracker tip %d below block %d", ErrDepth, tip, block)
}

// Retryable reports whether err may clear as the chain grows, or once its
// headers can be read.
func Retryable(err error) bool {
	return errors.Is(err, ErrUnmined) || errors.Is(err, ErrDepth) || errors.Is(err, ErrUnread)
}

// noting is a tracker that keeps the error it last gave: spv.Verify does not
// tell a tracker that could not answer from one that said no.
type noting struct {
	chaintracker.ChainTracker
	err error
}

func (n *noting) IsValidRootForHeight(ctx context.Context, root *chainhash.Hash, height uint32) (bool, error) {
	ok, err := n.ChainTracker.IsValidRootForHeight(ctx, root, height)
	n.note(err)
	return ok, err
}

func (n *noting) CurrentHeight(ctx context.Context) (uint32, error) {
	h, err := n.ChainTracker.CurrentHeight(ctx)
	n.note(err)
	return h, err
}

func (n *noting) note(err error) {
	if err != nil {
		n.err = err
	}
}

// Proof is what the wrapper verified.
type Proof struct {
	Tx            *transaction.Transaction
	Txid          chainhash.Hash
	BlockHeight   uint32 // 0 when depth 0 was asked of an unmined transaction
	Confirmations uint32
}

// VerifyAtomicBEEF parses Atomic BEEF (BRC-95) within MaxBEEFBytes, checks
// its subject is want (when want is non-nil), and verifies it with VerifyTx.
func VerifyAtomicBEEF(ctx context.Context, beef []byte, want *chainhash.Hash, tracker chaintracker.ChainTracker, depth uint32) (*Proof, error) {
	if isNil(tracker) {
		return nil, ErrNilTracker
	}
	if len(beef) > MaxBEEFBytes {
		return nil, fmt.Errorf("%w: %d bytes", ErrTooLarge, len(beef))
	}
	if len(beef) < 36 || binary.LittleEndian.Uint32(beef[:4]) != atomicBEEFMagic {
		return nil, ErrBEEF
	}
	if want != nil && !bytes.Equal(beef[4:36], want[:]) {
		return nil, ErrSubject
	}
	tx, err := transaction.NewTransactionFromBEEF(beef)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrBEEF, err)
	}
	return VerifyTx(ctx, tx, tracker, depth)
}

// VerifyTx runs go-sdk's spv.Verify (Merkle roots against the tracker,
// scripts of every unproven ancestor, and a node's rules for a payment:
// finality, coinbase maturity, no unmined transaction without inputs), then
// checks depth, which go-sdk does not: with depth >= 1
// the transaction itself must carry a BUMP and tracker.CurrentHeight() -
// height + 1 must reach depth. A tracker that is a DepthProver is then
// asked to show those blocks. Evidence whose block is above the tracker's
// tip waits (ErrDepth) within MaxProofAhead blocks and is refused beyond.
//
// Funding and settlement are payments, so this is spv.Verify itself and not
// bcommon's verify.Check, which from bcommon v0.35.0 is the overlay plane's
// SPV with no finality rule (a carrier is not final by design). A
// settlement accepted unmined at depth 0 must be final, or it could be
// replaced before it is mined.
//
// A nil tracker is refused: go-sdk's spv.Verify substitutes a WhatsOnChain
// mainnet tracker for nil, which would reach the network, and would
// dereference a typed nil pointer.
func VerifyTx(ctx context.Context, tx *transaction.Transaction, tracker chaintracker.ChainTracker, depth uint32) (*Proof, error) {
	if isNil(tracker) {
		return nil, ErrNilTracker
	}
	if tx == nil {
		return nil, ErrNilTx
	}
	// Every refusal (a proof or script, missing ancestry, finality, maturity)
	// is ErrSPV here, and a tracker that could not answer ErrUnread too.
	seen := &noting{ChainTracker: tracker}
	if ok, err := spv.Verify(ctx, tx, seen, nil); err != nil || !ok {
		if seen.err != nil {
			return nil, fmt.Errorf("%w: %w: %w", ErrSPV, ErrUnread, seen.err)
		}
		// A header source answers "no" both for a root that differs and for
		// a height it does not hold yet. When the transaction's own proof
		// names a block above the tracker's tip, the "no" was no verdict:
		// that is the same shallow evidence as below, retryable, and it is
		// still not accepted.
		if tx.MerklePath != nil {
			if tip, rerr := tracker.CurrentHeight(ctx); rerr == nil && tip < tx.MerklePath.BlockHeight {
				return nil, ahead(tip, tx.MerklePath.BlockHeight)
			}
		}
		return nil, fmt.Errorf("%w: %v", ErrSPV, err)
	}
	p := &Proof{Tx: tx, Txid: *tx.TxID()}
	if tx.MerklePath == nil {
		if depth == 0 {
			return p, nil
		}
		return nil, ErrUnmined
	}
	tip, err := tracker.CurrentHeight(ctx)
	if err != nil {
		return nil, fmt.Errorf("%w: %w: current height: %w", ErrSPV, ErrUnread, err)
	}
	p.BlockHeight = tx.MerklePath.BlockHeight
	if tip < p.BlockHeight {
		return nil, ahead(tip, p.BlockHeight)
	}
	p.Confirmations = tip - p.BlockHeight + 1
	if p.Confirmations < depth {
		return nil, fmt.Errorf("%w: %d of %d", ErrDepth, p.Confirmations, depth)
	}
	if dp, ok := tracker.(DepthProver); ok && depth > 0 {
		root, err := tx.MerklePath.ComputeRoot(&p.Txid)
		if err != nil || root == nil {
			return nil, fmt.Errorf("%w: merkle root of the proof: %v", ErrSPV, err)
		}
		if err := dp.ProveDepth(ctx, p.BlockHeight, depth, *root); err != nil {
			if errors.Is(err, ErrDepthRefuted) {
				return nil, fmt.Errorf("%w: depth: %v", ErrSPV, err)
			}
			return nil, fmt.Errorf("%w: the %d blocks from %d are not shown yet: %w", ErrDepth, depth, p.BlockHeight, err)
		}
	}
	return p, nil
}

// MaxRootAhead is how far above the tracker's tip a Merkle proof's block may
// be and still wait for a verdict (CheckRoot): a header source a day behind
// catches up; a proof further ahead is refused, not kept.
const MaxRootAhead = 144

// ErrNoVerdict: the header source gave no answer on a Merkle proof yet (it
// could not be read, or its tip is below the proof's block). Retry later;
// it is no refusal.
var ErrNoVerdict = errors.New("settle: the headers give no verdict on the proof yet")

// MinedProof reads Atomic BEEF (BRC-95, within MaxBEEFBytes) whose subject
// is want (when non-nil) and that carries the subject's own Merkle proof,
// and checks the proof's root against the tracker's header at the proof's
// height. It returns the transaction, the height and the root. Evidence
// that is not Atomic BEEF of want is ErrBEEF or ErrSubject, one without a
// proof ErrUnmined; a root the tracker's header at a height it holds does
// not match is ErrSPV; no answer from the tracker is ErrNoVerdict.
func MinedProof(ctx context.Context, beef []byte, want *chainhash.Hash, tracker chaintracker.ChainTracker) (*transaction.Transaction, uint32, chainhash.Hash, error) {
	var root chainhash.Hash
	if isNil(tracker) {
		return nil, 0, root, ErrNilTracker
	}
	if len(beef) > MaxBEEFBytes {
		return nil, 0, root, fmt.Errorf("%w: %d bytes", ErrTooLarge, len(beef))
	}
	if len(beef) < 36 || binary.LittleEndian.Uint32(beef[:4]) != atomicBEEFMagic {
		return nil, 0, root, ErrBEEF
	}
	if want != nil && !bytes.Equal(beef[4:36], want[:]) {
		return nil, 0, root, ErrSubject
	}
	tx, err := transaction.NewTransactionFromBEEF(beef)
	if err != nil {
		return nil, 0, root, fmt.Errorf("%w: %v", ErrBEEF, err)
	}
	if !bytes.Equal(tx.TxID()[:], beef[4:36]) {
		return nil, 0, root, ErrSubject
	}
	if tx.MerklePath == nil {
		return nil, 0, root, ErrUnmined
	}
	r, err := tx.MerklePath.ComputeRoot(tx.TxID())
	if err != nil || r == nil {
		return nil, 0, root, fmt.Errorf("%w: merkle root of the proof: %v", ErrSPV, err)
	}
	h := tx.MerklePath.BlockHeight
	if err := CheckRoot(ctx, tracker, *r, h); err != nil {
		return nil, 0, root, err
	}
	return tx, h, *r, nil
}

// CheckRoot checks root is the Merkle root of the tracker's block at
// height: nil when it is, ErrSPV when the tracker holds that height with
// another root, ErrNoVerdict when it cannot answer or its tip is below
// height.
func CheckRoot(ctx context.Context, tracker chaintracker.ChainTracker, root chainhash.Hash, height uint32) error {
	ok, err := tracker.IsValidRootForHeight(ctx, &root, height)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrNoVerdict, err)
	}
	if ok {
		return nil
	}
	tip, err := tracker.CurrentHeight(ctx)
	if err != nil {
		return fmt.Errorf("%w: current height: %v", ErrNoVerdict, err)
	}
	if tip < height {
		if height-tip > MaxRootAhead {
			return fmt.Errorf("%w: block %d is %d above the tip %d (at most %d waits)", ErrSPV, height, height-tip, tip, MaxRootAhead)
		}
		return fmt.Errorf("%w: tip %d below block %d", ErrNoVerdict, tip, height)
	}
	return fmt.Errorf("%w: block %d has another Merkle root", ErrSPV, height)
}

// isNil also catches a typed nil pointer in the interface, which go-sdk's
// own nil check would miss and then dereference.
func isNil(t chaintracker.ChainTracker) bool {
	if t == nil {
		return true
	}
	v := reflect.ValueOf(t)
	return v.Kind() == reflect.Pointer && v.IsNil()
}
