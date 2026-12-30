package realchain

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/bcommon/headers"

	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/station"
)

// ErrChainBroken is a header source whose headers above a block do not link
// back to it: it is lying or on another chain.
var ErrChainBroken = fmt.Errorf("%w: realchain: the header source's headers do not link", settle.ErrDepthRefuted)

// Headers is a real chain's header source: bcommon's client, plus the proof
// that a block is as deep as the source's tip makes it look.
//
// A header source's tip is its word. Where the source serves header fields
// (every kind but a native one), ProveDepth does not take it: it reads the
// header of the block and of each block counted on top of it, every one
// hashed and held to its work by bcommon, and requires each to name the one
// below as its parent. A native source (the host's own header daemon,
// loopback only) serves no header fields, so there its tip is trusted.
type Headers struct {
	*headers.Client
}

// ErrBaseChanged is a header at the proof's height that does not commit to
// the proof's merkle root, although the same source held that root a moment
// before: the block was reorganized between the two reads, or the source
// answers two ways. Nothing is counted on it; it is not final, because the
// next check of the proof against the source decides.
var ErrBaseChanged = errors.New("realchain: the header at the proof's height does not commit to the proof's root")

// ProveDepth shows depth blocks at and above height: the header at height,
// read here and held to its work, commits to root (the merkle root the
// transaction's own proof computes; no root the client kept is consulted),
// and each of the depth-1 headers above links to the one below. A header
// the source does not hold yet is headers.ErrUnknownHeight and a base
// header with another root is ErrBaseChanged (both: ask again); a header
// that does not link is ErrChainBroken and a header that fails its work is
// headers.ErrProofOfWork, both final (settle.ErrDepthRefuted).
func (h *Headers) ProveDepth(ctx context.Context, height, depth uint32, root chainhash.Hash) error {
	if h == nil || h.Client == nil {
		return fmt.Errorf("%w: no header source", ErrConfig)
	}
	if h.Kind == headers.Native || depth == 0 {
		return nil
	}
	var below chainhash.Hash
	for i := uint32(0); i < depth; i++ {
		at := height + i
		if at < height {
			return fmt.Errorf("%w: height overflow", ErrChainBroken)
		}
		hd, err := h.HeaderAt(ctx, at)
		if errors.Is(err, headers.ErrProofOfWork) {
			return fmt.Errorf("%w: header %d: %w", settle.ErrDepthRefuted, at, err)
		}
		if err != nil {
			return fmt.Errorf("header %d: %w", at, err)
		}
		if hd == nil {
			return fmt.Errorf("header %d: %w", at, headers.ErrUnknownHeight)
		}
		if i == 0 {
			if hd.MerkleRoot != root {
				return fmt.Errorf("%w: header %d has root %s, the proof %s", ErrBaseChanged, at, hd.MerkleRoot, root)
			}
		} else if hd.Prev != below {
			return fmt.Errorf("%w: header %d names parent %s, the header below is %s", ErrChainBroken, at, hd.Prev, below)
		}
		below = hd.Hash
	}
	return nil
}

// HeaderTime implements station.HeaderTimer: the time the header at height
// carries, read and held to its work as ProveDepth reads it. A native
// source serves no header fields: station.ErrNoHeaderTime, and the
// station measures how long its tip has gone without moving instead.
func (h *Headers) HeaderTime(ctx context.Context, height uint32) (time.Time, error) {
	if h == nil || h.Client == nil {
		return time.Time{}, fmt.Errorf("%w: no header source", ErrConfig)
	}
	if h.Kind == headers.Native {
		return time.Time{}, station.ErrNoHeaderTime
	}
	hd, err := h.HeaderAt(ctx, height)
	if err != nil {
		return time.Time{}, err
	}
	if hd == nil {
		return time.Time{}, fmt.Errorf("header %d: %w", height, headers.ErrUnknownHeight)
	}
	return time.Unix(int64(hd.Time), 0).UTC(), nil
}
