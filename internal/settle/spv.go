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

	"github.com/lightwebinc/bcommon/headers"
)

// MaxBEEFBytes bounds settlement or funding evidence, checked before it is
// parsed (PoC bound; a lane frame is at most 1 MiB, design 3.15).
const MaxBEEFBytes = 512 << 10

// atomicBEEFMagic is BRC-95's version word, little-endian 0x01010101.
const atomicBEEFMagic = 0x01010101

// SPV wrapper refusals, testable with errors.Is. ErrUnmined and ErrDepth are
// retryable (Retryable): the evidence may pass once the chain moves on.
var (
	ErrNilTracker = errors.New("settle: nil chain tracker (go-sdk would substitute a network tracker)")
	ErrNilTx      = errors.New("settle: nil transaction")
	ErrBEEF       = errors.New("settle: evidence is not Atomic BEEF")
	ErrTooLarge   = errors.New("settle: evidence above its byte bound")
	ErrSubject    = errors.New("settle: evidence is for another transaction")
	ErrSPV        = errors.New("settle: SPV verification failed")
	ErrUnmined    = errors.New("settle: transaction is not mined yet")
	ErrDepth      = errors.New("settle: transaction is below the confirmation depth")
)

// Retryable reports whether err may clear as the chain grows.
func Retryable(err error) bool { return errors.Is(err, ErrUnmined) || errors.Is(err, ErrDepth) }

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
// checks depth, which go-sdk does not (design 1.8 fact 5): with depth >= 1
// the transaction itself must carry a BUMP and tracker.CurrentHeight() -
// height + 1 must reach depth.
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
	// Every refusal (a proof or script, missing ancestry, finality, maturity,
	// or a tracker that could not answer) is ErrSPV here, as before.
	if ok, err := spv.Verify(ctx, tx, tracker, nil); err != nil || !ok {
		// A header source answers "no" both for a root that differs and for
		// a height it does not hold yet. When the transaction's own proof
		// names a block above the tracker's tip, the "no" was no verdict:
		// that is the same shallow evidence as below, retryable, and it is
		// still not accepted.
		if tx.MerklePath != nil {
			if reached, rerr := headers.Reached(ctx, tracker, tx.MerklePath.BlockHeight); rerr == nil && !reached {
				return nil, fmt.Errorf("%w: tracker tip below block %d", ErrDepth, tx.MerklePath.BlockHeight)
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
		return nil, fmt.Errorf("%w: current height: %v", ErrSPV, err)
	}
	p.BlockHeight = tx.MerklePath.BlockHeight
	if tip < p.BlockHeight {
		return nil, fmt.Errorf("%w: tracker tip %d below block %d", ErrDepth, tip, p.BlockHeight)
	}
	p.Confirmations = tip - p.BlockHeight + 1
	if p.Confirmations < depth {
		return nil, fmt.Errorf("%w: %d of %d", ErrDepth, p.Confirmations, depth)
	}
	return p, nil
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
