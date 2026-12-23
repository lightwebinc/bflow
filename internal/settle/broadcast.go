package settle

import (
	"context"
	"errors"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/internal/labchain"
)

// Broadcaster submits a completed transaction. It is the seam where ARC
// (status callbacks and BUMP receipts) or the operator's fabric-native
// transaction ingress lane attach (DESIGN "Broadcast & proofs", design
// section 7). This package ships the lab chain's, in process and over
// loopback; the stations submit through station.Chain, which realchain
// implements for a real chain.
type Broadcaster interface {
	Broadcast(ctx context.Context, tx *transaction.Transaction) (chainhash.Hash, error)
}

// ChainBroadcaster submits to an in-process lab chain.
type ChainBroadcaster struct{ Chain *labchain.Chain }

// Broadcast implements Broadcaster.
func (b ChainBroadcaster) Broadcast(_ context.Context, tx *transaction.Transaction) (chainhash.Hash, error) {
	if b.Chain == nil {
		return chainhash.Hash{}, errors.New("settle: nil lab chain")
	}
	return b.Chain.Submit(tx)
}

// ClientBroadcaster submits to a lab chain over its loopback API (the client
// refuses any non-loopback address).
type ClientBroadcaster struct{ Client *labchain.Client }

// Broadcast implements Broadcaster.
func (b ClientBroadcaster) Broadcast(ctx context.Context, tx *transaction.Transaction) (chainhash.Hash, error) {
	if b.Client == nil {
		return chainhash.Hash{}, errors.New("settle: nil lab chain client")
	}
	if tx == nil {
		return chainhash.Hash{}, ErrNilTx
	}
	return b.Client.Submit(ctx, tx.Bytes())
}
