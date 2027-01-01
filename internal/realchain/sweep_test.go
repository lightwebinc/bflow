package realchain

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/station"
	"github.com/lightwebinc/bflow/internal/sweep"
)

// TestSweepOverRealChain: on a real chain a token is spent only once its own
// proof verifies against the header source at the depth asked. A proof the
// headers do not show, a header source that is down or a view that says the
// token is spent leaves it alone. The sweep goes out once, through the
// broadcaster, and a second one finds nothing.
func TestSweepOverRealChain(t *testing.T) {
	ctx := context.Background()
	n := newNetwork(t, 71)
	hs := &lagging{t: n.c.Tracker()}
	payer, payee := keys.LabDeriver("payer"), keys.LabDeriver("payee")
	var ch keys.ChannelID
	copy(ch[:], "real sweep test")
	coinKey, _ := payer.DerivePublicKey("coin", keys.Anyone(), true)
	coin, err := n.c.FundKey(coinKey, 20_000)
	if err != nil {
		t.Fatal(err)
	}
	change, _ := settle.P2PKH(payer.IdentityKey())
	tx, err := settle.BuildNetTx(settle.NetParams{Payer: payer, Recipient: payee.IdentityKey(), Channel: ch, Period: 1,
		Payload: settle.Payload{Seq: 1}, NetSat: 5_000, FeeSat: 200, ChangeLock: change,
		Inputs: []settle.WalletInput{{Tx: coin, Vout: 0, KeyID: "coin", Counterparty: keys.Anyone()}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := n.c.SubmitRaw(tx.Bytes()); err != nil {
		t.Fatal(err)
	}
	id := tx.TxID().String()
	mine := func() {
		if _, err := n.c.Mine(); err != nil {
			t.Fatal(err)
		}
	}
	run := func(depth uint32, dry bool) (sweep.Result, error) {
		// A chain of its own each time: nothing is remembered.
		return sweep.Run(ctx, &Sweepable{Chain: chainOver(n, hs), Depth: depth}, sweep.Params{Deriver: payee, FeePerKB: 100, MinConf: depth, DryRun: dry,
			Tokens: []station.TokenRef{{Txid: id, KeyID: keys.NetKeyID(ch, 1), Payer: keys.PubKeyHex(payer.IdentityKey()), Sat: 5_000, Kind: "net"}}})
	}
	left := func(what, why string, depth uint32) {
		t.Helper()
		res, err := run(depth, false)
		if !errors.Is(err, sweep.ErrNothing) || res.Sent || len(res.Skips) != 1 || !strings.Contains(res.Skips[0].Reason, why) {
			t.Fatalf("%s: %+v, %v", what, res, err)
		}
	}
	left("not mined", "fewer than 1 confirmations", 1)
	mine()
	left("one block deep", "fewer than 2 confirmations", 2)
	hs.set(func() { hs.err = errors.New("header source down") })
	left("no headers", "header source down", 1)
	hs.set(func() { hs.err = nil })
	mine()
	n.set(func() { n.skew = 1 })
	left("a proof at two heights", "names no single height", 1)
	n.set(func() { n.skew = 0 })
	hs.set(func() { hs.depth = errors.New("the blocks on top do not link") })
	left("blocks that do not link", "do not link", 2)
	hs.set(func() { hs.depth = nil })
	n.set(func() { n.spentBy[id+".0"] = coin.TxID().String() })
	left("spent, by the view", "spent by "+coin.TxID().String(), 1)
	n.set(func() { delete(n.spentBy, id+".0") })

	dry, err := run(2, true)
	if err != nil || dry.Sent || dry.Inputs != 1 || n.sentCount(dry.Txid) != 0 {
		t.Fatalf("dry run: %+v, %v", dry, err)
	}
	res, err := run(2, false)
	if err != nil || !res.Sent || res.InSat != 5_000 || n.sentCount(res.Txid) != 1 {
		t.Fatalf("sweep: %+v, %v", res, err)
	}
	left("swept", "spent by "+res.Txid, 1)
	mine()
	left("swept and mined", "spent by "+res.Txid, 1)
}
