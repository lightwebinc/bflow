package sweep

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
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

// TestSweepFloorConfLog: a fee rate below the floor is refused; a token
// with fewer confirmations than MinConf waits; with no destination the
// output pays the payee's key under DefaultKeyID of the first input; the
// log runs before the submit, and a log that fails leaves the sweep unsent
// (the chain does not hold it).
func TestSweepFloorConfLog(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	a := r.net(1, 5_000, true)
	if _, err := Run(ctx, r.client, Params{Deriver: r.payee, Tokens: []station.TokenRef{a}, FeePerKB: 0}); err == nil || errors.Is(err, ErrNothing) {
		t.Fatalf("fee 0: %v", err)
	}
	if _, err := Run(ctx, r.client, Params{Deriver: r.payee, Tokens: []station.TokenRef{a}, FeePerKB: MaxFeePerKB + 1}); err == nil || errors.Is(err, ErrNothing) {
		t.Fatalf("fee above the bound: %v", err)
	}
	if _, err := Run(ctx, r.client, Params{Deriver: r.payee, Tokens: []station.TokenRef{a}, FeePerKB: 1, MinConf: 2}); !errors.Is(err, ErrNothing) {
		t.Fatalf("one confirmation, two wanted: %v", err)
	}
	if _, err := r.client.Mine(ctx, 1); err != nil {
		t.Fatal(err)
	}
	var logged *Result
	failing := func(res Result) error { logged = &res; return errors.New("disk full") }
	res, err := Run(ctx, r.client, Params{Deriver: r.payee, Tokens: []station.TokenRef{a}, FeePerKB: 1, MinConf: 2, Log: failing})
	if err == nil || res.Sent || logged == nil || logged.Txid != res.Txid {
		t.Fatalf("failed log: %+v %v", res, err)
	}
	id, _ := chainhash.NewHashFromHex(res.Txid)
	if st, _ := r.client.TxStatus(ctx, *id); st.Known {
		t.Fatal("submitted after the log failed")
	}
	logged = nil
	res, err = Run(ctx, r.client, Params{Deriver: r.payee, Tokens: []station.TokenRef{a}, FeePerKB: 1, MinConf: 2,
		Log: func(res Result) error { logged = &res; return nil }})
	if err != nil || !res.Sent || logged == nil || logged.Txid != res.Txid {
		t.Fatalf("sweep: %+v %v", res, err)
	}
	if res.KeyID != DefaultKeyID(a.Txid, 0) {
		t.Fatalf("key id %q", res.KeyID)
	}
	pub, _ := r.payee.DerivePublicKey(res.KeyID, keys.Anyone(), true)
	want, _ := settle.P2PKH(pub)
	tx, _ := transaction.NewTransactionFromBytes(res.Raw)
	if !bytes.Equal(*tx.Outputs[0].LockingScript, *want) {
		t.Fatal("the output is not at the default key")
	}
}

// TestSweepRecovery: a token named under several candidate key ids (the
// -periods recovery) is spent once, under the one its lock matches.
func TestSweepRecovery(t *testing.T) {
	r := newRig(t)
	a := r.net(7, 4_000, true)
	var refs []station.TokenRef
	for p := uint64(5); p <= 9; p++ {
		x := a
		x.KeyID = keys.NetKeyID(r.ch, p)
		refs = append(refs, x)
	}
	res, err := Run(context.Background(), r.client, Params{Deriver: r.payee, Tokens: refs, FeePerKB: 1})
	if err != nil || res.Inputs != 1 || res.InSat != 4_000 || !res.Sent {
		t.Fatalf("recovery: %+v %v", res, err)
	}
}

// TestFeeForOverflow: the fee's multiply is checked.
func TestFeeForOverflow(t *testing.T) {
	if f, err := feeFor(250, 100); err != nil || f != 25 {
		t.Fatalf("250 bytes at 100: %d %v", f, err)
	}
	if f, err := feeFor(1, 1); err != nil || f != 1 {
		t.Fatalf("rounds up: %d %v", f, err)
	}
	for _, c := range [][2]uint64{{1 << 40, 1 << 30}, {^uint64(0), 1}, {^uint64(0) - 500, 1}} {
		if _, err := feeFor(c[0], c[1]); err == nil {
			t.Errorf("%d bytes at %d: no overflow error", c[0], c[1])
		}
	}
}

// TestSweepCloseToken: a lone 21 sat zero-owed close token does not
// cover fee plus dust at 100 sat/kB, and the error names the rate at which
// it does; it sweeps alone at that rate, and with a paying token at 100.
// Above its input fee it is held, never spent at a loss.
func TestSweepCloseToken(t *testing.T) {
	ctx := context.Background()
	r := newRig(t)
	tok := r.net(1, 21, true)
	to, _ := settle.P2PKH(r.payee.IdentityKey())
	res, err := Run(ctx, r.client, Params{Deriver: r.payee, Tokens: []station.TokenRef{tok}, To: to, FeePerKB: 100, DryRun: true})
	if !errors.Is(err, ErrNothing) || res.MaxFeePerKB == 0 || res.MaxFeePerKB >= 100 {
		t.Fatalf("lone token at 100 sat/kB: %+v %v", res, err)
	}
	alone, err := Run(ctx, r.client, Params{Deriver: r.payee, Tokens: []station.TokenRef{tok}, To: to, FeePerKB: res.MaxFeePerKB, DryRun: true})
	if err != nil || alone.InSat != 21 || alone.OutSat < Dust {
		t.Fatalf("lone token at %d sat/kB: %+v %v", res.MaxFeePerKB, alone, err)
	}
	pay := r.net(2, 5_000, true)
	both, err := Run(ctx, r.client, Params{Deriver: r.payee, Tokens: []station.TokenRef{tok, pay}, To: to, FeePerKB: 100, DryRun: true})
	if err != nil || both.Inputs != 2 || both.InSat != 5_021 {
		t.Fatalf("with a paying token: %+v %v", both, err)
	}
	high, err := Run(ctx, r.client, Params{Deriver: r.payee, Tokens: []station.TokenRef{tok, pay}, To: to, FeePerKB: 174, DryRun: true})
	if err != nil || high.Inputs != 1 || high.InSat != 5_000 || len(high.Skips) != 1 || !strings.HasPrefix(high.Skips[0].Reason, "held:") {
		t.Fatalf("at 174 sat/kB the close token is not held: %+v %v", high, err)
	}
	only, err := Run(ctx, r.client, Params{Deriver: r.payee, Tokens: []station.TokenRef{tok}, To: to, FeePerKB: 174, DryRun: true})
	if !errors.Is(err, ErrNothing) || only.MaxFeePerKB != res.MaxFeePerKB || len(only.Skips) != 1 {
		t.Fatalf("all held: want the %d sat/kB hint: %+v %v", res.MaxFeePerKB, only, err)
	}
}

// TestSweepCreditChange: the payee's change of a credit refund,
// output 1, a P2PKH to its "<channel_id> credit <leg>" key, sweeps with a
// token in one transaction; a token marked held is left out with its reason.
func TestSweepCreditChange(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	tok := r.net(1, 5_000, true)
	id, _ := chainhash.NewHashFromHex(tok.Txid)
	src, err := r.chain.Transaction(*id)
	if err != nil {
		t.Fatal(err)
	}
	other := keys.Other(r.payer.IdentityKey())
	changeKey, _ := r.payee.DerivePublicKey(keys.CreditKeyID(r.ch, 1), other, true)
	refund, err := channel.BuildCreditRefund(r.payee, channel.CreditRefund{
		Tokens:   []settle.WalletInput{{Tx: src, Vout: 0, KeyID: tok.KeyID, Counterparty: other}},
		PayerKey: r.payer.IdentityKey(), RefundSat: 1_000, ChangeKey: changeKey, ChangeSat: 3_900,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.client.Submit(ctx, refund.Bytes()); err != nil {
		t.Fatal(err)
	}
	held := r.net(2, 4_000, false)
	if _, err := r.client.Mine(ctx, 1); err != nil {
		t.Fatal(err)
	}
	held.Held = "it carries prepaid credit"
	credit := station.TokenRef{Txid: refund.TxID().String(), Vout: 1, KeyID: keys.CreditKeyID(r.ch, 1), Payer: tok.Payer, Sat: 3_900, Kind: "credit"}
	other2 := r.net(3, 2_000, true)
	to, _ := settle.P2PKH(r.payee.IdentityKey())
	// Named under another key, the change is not spent.
	wrong := credit
	wrong.KeyID = keys.CreditKeyID(r.ch, 2)
	if _, err := Run(ctx, r.client, Params{Deriver: r.payee, Tokens: []station.TokenRef{wrong}, To: to, FeePerKB: 100}); !errors.Is(err, ErrNothing) {
		t.Fatalf("wrong key: %v", err)
	}
	res, err := Run(ctx, r.client, Params{Deriver: r.payee, Tokens: []station.TokenRef{credit, held, other2}, To: to, FeePerKB: 100})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Sent || res.Inputs != 2 || res.InSat != 5_900 || len(res.Skips) != 1 || !strings.HasPrefix(res.Skips[0].Reason, "held: ") ||
		res.Swept[0] != credit.Txid+":1" {
		t.Fatalf("sweep %+v", res)
	}
}

// TestSweepBumpedChange: the payee's change of an owed credit return that a
// child bumped is output 0 of that child, a P2PKH to its
// "<channel_id> credit-owed-bump <leg> <n>" key: it sweeps as a credit
// change, not as a token, though it is output 0.
func TestSweepBumpedChange(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	tok := r.net(1, 5_000, true)
	id, _ := chainhash.NewHashFromHex(tok.Txid)
	src, err := r.chain.Transaction(*id)
	if err != nil {
		t.Fatal(err)
	}
	other := keys.Other(r.payer.IdentityKey())
	keyID := keys.CreditOwedChangeKeyID(r.ch, 1, 1)
	changeKey, _ := r.payee.DerivePublicKey(keyID, other, true)
	ret, err := channel.BuildCreditRefund(r.payee, channel.CreditRefund{
		Tokens:   []settle.WalletInput{{Tx: src, Vout: 0, KeyID: tok.KeyID, Counterparty: other}},
		PayerKey: r.payer.IdentityKey(), RefundSat: 1_000, ChangeKey: changeKey, ChangeSat: 3_900,
	})
	if err != nil {
		t.Fatal(err)
	}
	in := []settle.WalletInput{{Tx: ret, Vout: 1, KeyID: keyID, Counterparty: other}}
	bump := transaction.NewTransaction()
	_, pubs, err := settle.AddWalletInputs(bump, r.payee, in)
	if err != nil {
		t.Fatal(err)
	}
	bumpID := keys.CreditOwedBumpKeyID(r.ch, 1, 1)
	bumpKey, _ := r.payee.DerivePublicKey(bumpID, other, true)
	lock, _ := settle.P2PKH(bumpKey)
	bump.AddOutput(&transaction.TransactionOutput{Satoshis: 3_600, LockingScript: lock})
	if err := settle.SignWalletInputs(bump, r.payee, in, pubs); err != nil {
		t.Fatal(err)
	}
	for _, tx := range []*transaction.Transaction{ret, bump} {
		if _, err := r.client.Submit(ctx, tx.Bytes()); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := r.client.Mine(ctx, 1); err != nil {
		t.Fatal(err)
	}
	change := station.TokenRef{Txid: bump.TxID().String(), Vout: 0, KeyID: bumpID, Payer: tok.Payer, Sat: 3_600, Kind: "credit"}
	to, _ := settle.P2PKH(r.payee.IdentityKey())
	res, err := Run(ctx, r.client, Params{Deriver: r.payee, Tokens: []station.TokenRef{change}, To: to, FeePerKB: 100})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Sent || res.Inputs != 1 || res.InSat != 3_600 || res.Swept[0] != change.Txid+":0" {
		t.Fatalf("sweep %+v", res)
	}
}

// quiet is a Chain whose view answers on nothing but the tokens it knows:
// any other call ends by its timeout.
type quiet struct {
	Chain
	knows map[string]bool
	asked int
}

func (q *quiet) TxStatus(ctx context.Context, txid chainhash.Hash) (labchain.Status, error) {
	q.asked++
	if q.knows[txid.String()] {
		return labchain.Status{Known: true}, nil // not mined
	}
	time.Sleep(20 * time.Second)
	return labchain.Status{}, context.DeadlineExceeded
}

// TestSweepUnchecked: a token the chain gives no answer on is counted as
// unchecked, one it says is not mined is not. A service that hangs holds the
// sweep for two minutes and a call, not for every token's timeout; an answer
// in between starts the count again.
func TestSweepUnchecked(t *testing.T) {
	refs := make([]station.TokenRef, 500)
	payer := keys.PubKeyHex(keys.LabDeriver("sweep payer").IdentityKey())
	for i := range refs {
		refs[i] = station.TokenRef{Txid: fmt.Sprintf("%064x", i+1), KeyID: "k", Payer: payer}
	}
	for _, tc := range []struct {
		name             string
		knows            []int
		asked, unchecked int
	}{
		{"no answer at all", nil, 6, 500},
		{"an answer in between", []int{4}, 11, 499},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				q := &quiet{knows: map[string]bool{}}
				for _, i := range tc.knows {
					q.knows[refs[i].Txid] = true
				}
				from := time.Now()
				res, err := Run(t.Context(), q, Params{Deriver: keys.LabDeriver("sweep payee"), Tokens: refs, FeePerKB: 100})
				if !errors.Is(err, ErrNothing) || len(res.Skips) != len(refs) || res.Unchecked != tc.unchecked || q.asked != tc.asked {
					t.Fatalf("asked %d, unchecked %d of %d: %v", q.asked, res.Unchecked, len(res.Skips), err)
				}
				if took := time.Since(from); took > 4*time.Minute {
					t.Fatalf("took %v", took)
				}
			})
		})
	}
}
