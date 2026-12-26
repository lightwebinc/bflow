package sweep

import (
	"bytes"
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/station"
)

type rig struct {
	t            *testing.T
	chain        *labchain.Chain
	client       *labchain.Client
	payer, payee *keys.LocalDeriver
	ch           keys.ChannelID
}

func newRig(t *testing.T) *rig {
	t.Helper()
	c, err := labchain.New(labchain.Options{Seed: 5})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(station.LabChainHandler(c))
	t.Cleanup(ts.Close)
	cl, err := labchain.NewClient(strings.TrimPrefix(ts.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	var id [32]byte
	copy(id[:], "sweep test channel")
	return &rig{t: t, chain: c, client: cl, payer: keys.LabDeriver("sweep payer"), payee: keys.LabDeriver("sweep payee"), ch: keys.ChannelID(id)}
}

// net puts a net settlement for period on the chain (mined when mine): its
// output 0 is a token of sat to the payee's net key.
func (r *rig) net(period, sat uint64, mine bool) station.TokenRef {
	r.t.Helper()
	keyID := "sweep wallet " + string(rune('a'+period))
	pub, _ := r.payer.DerivePublicKey(keyID, keys.Anyone(), true)
	fund, err := r.chain.FundKey(pub, sat+10_000)
	if err != nil {
		r.t.Fatal(err)
	}
	change, _ := settle.P2PKH(r.payer.IdentityKey())
	tx, err := settle.BuildNetTx(settle.NetParams{
		Payer: r.payer, Recipient: r.payee.IdentityKey(), Channel: r.ch, Period: period,
		Payload: settle.Payload{Seq: uint32(period)}, NetSat: sat, FeeSat: 200, ChangeLock: change,
		Inputs: []settle.WalletInput{{Tx: fund, Vout: 0, KeyID: keyID, Counterparty: keys.Anyone()}},
	})
	if err != nil {
		r.t.Fatal(err)
	}
	if _, err := r.client.Submit(context.Background(), tx.Bytes()); err != nil {
		r.t.Fatal(err)
	}
	if mine {
		if _, err := r.client.Mine(context.Background(), 1); err != nil {
			r.t.Fatal(err)
		}
	}
	return station.TokenRef{Txid: tx.TxID().String(), KeyID: keys.NetKeyID(r.ch, period), Payer: keys.PubKeyHex(r.payer.IdentityKey()), Sat: sat, Kind: "net"}
}

// TestSweep: three mined tokens are spent in one transaction the chain
// takes, to the destination, less the fee. A token not mined, one named
// under the wrong key id and one named twice are left out (not spent); a
// second sweep finds the three spent and sweeps nothing; a stranger's key
// sweeps nothing.
func TestSweep(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	a, b, c := r.net(1, 5_000, true), r.net(2, 7_000, true), r.net(3, 1_000, true)
	wrong := r.net(5, 3_000, true)
	wrong.KeyID = keys.NetKeyID(r.ch, 6)
	unmined := r.net(4, 9_000, false) // last: the mines above would take it
	pub, _ := r.payee.DerivePublicKey("bflow sweep test", keys.Anyone(), true)
	to, _ := settle.P2PKH(pub)

	// A stranger holds none of the keys.
	if _, err := Run(ctx, r.client, Params{Deriver: keys.LabDeriver("stranger"), Tokens: []station.TokenRef{a, b}, To: to, FeePerKB: 100}); !errors.Is(err, ErrNothing) {
		t.Fatalf("stranger: %v", err)
	}
	refs := []station.TokenRef{a, b, a, unmined, wrong, c}
	dry, err := Run(ctx, r.client, Params{Deriver: r.payee, Tokens: refs, To: to, FeePerKB: 100, DryRun: true})
	if err != nil || dry.Sent || dry.Inputs != 3 {
		t.Fatalf("dry run: %+v %v", dry, err)
	}
	res, err := Run(ctx, r.client, Params{Deriver: r.payee, Tokens: refs, To: to, FeePerKB: 100})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Sent || res.Inputs != 3 || res.InSat != 13_000 || res.OutSat+res.FeeSat != res.InSat || res.FeeSat == 0 || res.FeeSat > 100 {
		t.Fatalf("sweep: %+v", res)
	}
	if len(res.Skips) != 2 {
		t.Fatalf("skips: %+v", res.Skips)
	}
	tx, err := transaction.NewTransactionFromBytes(res.Raw)
	if err != nil || len(tx.Outputs) != 1 || !bytes.Equal(*tx.Outputs[0].LockingScript, *to) || tx.Outputs[0].Satoshis != res.OutSat {
		t.Fatalf("sweep transaction: %v", err)
	}
	if _, err := r.client.Mine(ctx, 1); err != nil {
		t.Fatal(err)
	}
	id, _ := chainhash.NewHashFromHex(res.Txid)
	if _, err := r.client.AtomicBEEF(ctx, *id); err != nil {
		t.Fatalf("the sweep is not mined: %v", err)
	}
	again, err := Run(ctx, r.client, Params{Deriver: r.payee, Tokens: []station.TokenRef{a, b, c}, To: to, FeePerKB: 100})
	if !errors.Is(err, ErrNothing) || len(again.Skips) != 3 || !strings.HasPrefix(again.Skips[0].Reason, "spent by "+res.Txid) {
		t.Fatalf("second sweep: %+v %v", again, err)
	}
}

// TestSweepDust: tokens worth less than the fee and the dust floor are
// left for a later sweep.
func TestSweepDust(t *testing.T) {
	r := newRig(t)
	a := r.net(1, 30, true)
	to, _ := settle.P2PKH(r.payee.IdentityKey())
	if _, err := Run(context.Background(), r.client, Params{Deriver: r.payee, Tokens: []station.TokenRef{a}, To: to, FeePerKB: 100}); !errors.Is(err, ErrNothing) {
		t.Fatalf("dust: %v", err)
	}
}
