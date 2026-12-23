package realchain

import (
	"context"
	"errors"
	"fmt"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/bcommon/headers"

	"github.com/lightwebinc/bflow/internal/settle"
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

// ProveDepth shows depth blocks at and above height: the header at height
// commits to a merkle root the client holds for that height, and each of the
// depth-1 headers above links to the one below. A header the source does
// not hold yet is headers.ErrUnknownHeight (ask again); a header that does
// not link is ErrChainBroken and a header that fails its work is
// headers.ErrProofOfWork, both final (settle.ErrDepthRefuted).
func (h *Headers) ProveDepth(ctx context.Context, height, depth uint32) error {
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
			ok, err := h.IsValidRootForHeight(ctx, &hd.MerkleRoot, at)
			if err != nil {
				return fmt.Errorf("header %d: %w", at, err)
			}
			if !ok {
				return fmt.Errorf("%w: the header at %d changed between two reads", ErrChainBroken, at)
			}
		} else if hd.Prev != below {
			return fmt.Errorf("%w: header %d names parent %s, the header below is %s", ErrChainBroken, at, hd.Prev, below)
		}
		below = hd.Hash
	}
	return nil
}
