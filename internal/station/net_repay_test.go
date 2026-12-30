package station

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
)

// holdSubmit takes the first net transaction while on, and every later
// one that spends its coin, and puts none on the chain: the network
// accepted it and it is never mined (until the test submits it itself).
type holdSubmit struct {
	Chain
	on   *atomic.Bool
	mu   *sync.Mutex
	held *[][]byte
	coin *string
}

func (c holdSubmit) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	tx, err := transaction.NewTransactionFromBytes(raw)
	if err != nil || len(tx.Inputs) == 0 {
		return c.Chain.Submit(ctx, raw)
	}
	in := tx.Inputs[0]
	op := in.SourceTXID.String() + ":" + strconv.FormatUint(uint64(in.SourceTxOutIndex), 10)
	c.mu.Lock()
	defer c.mu.Unlock()
	if *c.coin == "" && c.on.Load() {
		*c.coin = op
	}
	if op != *c.coin {
		return c.Chain.Submit(ctx, raw)
	}
	*c.held = append(*c.held, raw)
	return *tx.TxID(), nil
}

// TestNetRepayCreditsLateMine: A's first net transaction is accepted and
// never mined. Past settle_blocks blocks A pays the period again from a
// fresh coin (try 2, its own key), which mines and pays the period. Then
// the first try mines late: B credits it once final and says so (NET_ACK
// credit_sat), and A's next payment pays net_sat less that credit (at
// least 1 sat), which B checks against its own credit.
func TestNetRepayCreditsLateMine(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	var on atomic.Bool
	on.Store(true)
	var mu sync.Mutex
	var held [][]byte
	var coin string
	setChain(l.stA.Pays, func(c Chain) Chain { return holdSubmit{c, &on, &mu, &held, &coin} })
	l.next(900_000, 300_000) // A pays 600; try 1 is held
	for i := 0; i < 20 && tryOf(netRecOf(t, l.stA, 1).Try) < 2; i++ {
		l.mine(1)
	}
	l.mine(netBury)
	va, vb := l.view(l.stA, 1), l.view(l.stB, 1)
	if va.Try != 2 || vb.Try != 2 || va.State != netSettled || vb.State != netSettled || va.Txid != vb.Txid || va.Sat != 600 {
		t.Fatalf("re-paid: A %+v B %+v", va, vb)
	}
	if countEvents(l.stA.Pays, "net_repay", "try 2") != 1 {
		t.Fatal("re-pay not logged")
	}
	if tx := l.mined(va.Txid); tx.Outputs[0].Satoshis != 600 {
		t.Fatalf("try 2 pays %d", tx.Outputs[0].Satoshis)
	}
	// The first try mines late.
	mu.Lock()
	if len(held) == 0 {
		mu.Unlock()
		t.Fatal("no first try held")
	}
	first, err := transaction.NewTransactionFromBytes(held[0])
	mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.chain.Submit(first); err != nil {
		t.Fatal(err)
	}
	l.mine(1)
	l.mine(netBury)
	l.step()
	credit := func(s *Station) (own, peer uint64) {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.snap.NetCreditOwn, s.snap.NetCreditPeer
	}
	if own, _ := credit(l.stA.Pays); own != 600 {
		t.Fatalf("A's credit at B: %d", own)
	}
	if _, peer := credit(l.stB.Pays); peer != 600 {
		t.Fatalf("B's credit of A: %d", peer)
	}
	if countEvents(l.stB.Pays, "net_credit", "is credit of the peer: 600 sat") != 1 || countEvents(l.stA.Pays, "net_credit", "with 600 sat") != 1 {
		t.Fatal("credit not logged once on each side")
	}
	// The next period A pays uses the credit: output 0 pays 1 sat.
	l.next(900_000, 300_000)
	l.mine(netBury)
	va, vb = l.view(l.stA, 2), l.view(l.stB, 2)
	if va.Sat != 600 || va.Used != 599 || vb.Used != 599 || va.State != netSettled || vb.State != netSettled || va.Txid != vb.Txid {
		t.Fatalf("credit used: A %+v B %+v", va, vb)
	}
	if tx := l.mined(va.Txid); tx.Outputs[0].Satoshis != 1 {
		t.Fatalf("period 2 pays %d at output 0", tx.Outputs[0].Satoshis)
	}
	if own, _ := credit(l.stA.Pays); own != 1 {
		t.Fatalf("A's credit left: %d", own)
	}
	if _, peer := credit(l.stB.Pays); peer != 1 {
		t.Fatalf("B's credit of A left: %d", peer)
	}
}
