package realchain

import (
	"context"
	"errors"
	"fmt"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/bcommon/headers"

	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/station"
)

// Sweepable is a Chain as bflow-sweep reads it. A token's transaction is
// confirmed only by its own merkle proof, checked against the header source
// with the blocks on top of it, at Depth confirmations at least: never by
// what the chain view or the broadcaster says of it.
type Sweepable struct {
	*Chain
	Depth uint32 // at least 1
}

// depthShown is a Chain that notes when its header source gave no answer on
// the blocks on top of a proof. VerifyTx reports that as too few of them.
type depthShown struct {
	*Chain
	silent bool
}

// ProveDepth is the Chain's. A header the source does not hold yet, one of a
// block since reorganized and blocks that do not link are answers.
func (d *depthShown) ProveDepth(ctx context.Context, height, depth uint32, root chainhash.Hash) error {
	err := d.Chain.ProveDepth(ctx, height, depth, root)
	d.silent = err != nil && !errors.Is(err, settle.ErrDepthRefuted) && !errors.Is(err, headers.ErrUnknownHeight) && !errors.Is(err, ErrBaseChanged)
	return err
}

// TxStatus is txid's status once its proof verifies at Depth; anything else,
// not mined yet included, is an error that says why.
func (c *Sweepable) TxStatus(ctx context.Context, txid chainhash.Hash) (labchain.Status, error) {
	beef, err := c.AtomicBEEF(ctx, txid)
	if err != nil {
		return labchain.Status{}, err
	}
	shown := &depthShown{Chain: c.Chain}
	p, err := settle.VerifyAtomicBEEF(ctx, beef, &txid, shown, max(c.Depth, 1))
	if err != nil {
		if shown.silent {
			return labchain.Status{}, fmt.Errorf("proof of %s: %w: %w", txid, err, station.ErrNotAnswered)
		}
		return labchain.Status{}, fmt.Errorf("proof of %s: %w", txid, err)
	}
	return labchain.Status{Known: true, Height: p.BlockHeight, Confirmations: p.Confirmations}, nil
}
