package realchain

import (
	"context"
	"fmt"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/settle"
)

// Sweepable is a Chain as bflow-sweep reads it. A token's transaction is
// confirmed only by its own merkle proof, checked against the header source
// with the blocks on top of it, at Depth confirmations at least: never by
// what the chain view or the broadcaster says of it.
type Sweepable struct {
	*Chain
	Depth uint32 // at least 1
}

// TxStatus is txid's status once its proof verifies at Depth; anything else,
// not mined yet included, is an error that says why.
func (c *Sweepable) TxStatus(ctx context.Context, txid chainhash.Hash) (labchain.Status, error) {
	beef, err := c.AtomicBEEF(ctx, txid)
	if err != nil {
		return labchain.Status{}, err
	}
	p, err := settle.VerifyAtomicBEEF(ctx, beef, &txid, c.Chain, max(c.Depth, 1))
	if err != nil {
		return labchain.Status{}, fmt.Errorf("proof of %s: %w", txid, err)
	}
	return labchain.Status{Known: true, Height: p.BlockHeight, Confirmations: p.Confirmations}, nil
}
