package realchain

import (
	"context"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/settle"
)

// TestZeroOwedCloseOverRealChain (R277): the payer withholds once leg 2 is
// opened, so after the payee settles leg 1 nothing is owed on leg 2 above
// its base. The close still settles cooperatively through the real-chain
// seam: output 0 the minimal close token to the payee, output 1 the deposit
// less the token and the settle fee to the payer; both audits pass and the
// payee's key spends the token.
func TestZeroOwedCloseOverRealChain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	n := newNetwork(t, 37)
	payerD, payeeD := keys.LabDeriver("payer"), keys.LabDeriver("payee")
	payerChain := chainOver(n, &lagging{t: n.c.Tracker()})
	payeeChain := chainOver(n, &lagging{t: n.c.Tracker()})
	fw := &fakeWallet{c: n.c}
	w := &Wallet{D: payerD, W: fw, Budget: 2 * testNeed, Keep: payerChain.Remember}
	r := newRig(t, ctx, payerD, payeeD, payerChain, payeeChain, w, rolling)
	block := func() {
		if _, err := n.c.Mine(); err != nil {
			t.Fatal(err)
		}
	}
	wait := time.Minute
	r.until("leg 1 funded on both sides", wait, func() bool {
		return legState(r.payer.Info(), 1) == "funded" && len(r.sv.Stations()) == 1 && legState(r.payee().Info(), 1) == "funded"
	}, block)
	var p uint64
	for len(r.payer.Info().Legs) < 2 {
		if p++; p > 6 {
			t.Fatalf("no second leg: %+v", r.payer.Info())
		}
		r.period(p, 400_000)
	}
	r.payer.SetWithhold(ctx, true)
	r.until("leg 1 settled and verified, leg 2 funded", wait, func() bool {
		pi := r.payer.Info()
		return pi.ActiveLeg == 2 && legState(pi, 2) == "funded" && legState(pi, 1) == "settled" && len(pi.Settlements) == 1 && !pi.Pending
	}, block)
	pi := r.payer.Info()
	l2 := pi.Legs[1]
	if pi.BestCum > l2.Base {
		t.Fatalf("something owed on leg 2: best %d, base %d", pi.BestCum, l2.Base)
	}
	if err := r.payer.Close(ctx, "test"); err != nil {
		t.Fatal(err)
	}
	r.until("the close settlement verified by the payer", wait, func() bool {
		in := r.payer.Info()
		return in.Closed && len(in.Settlements) == 2 && legState(in, 2) == "settled" && !in.Pending
	}, block)
	if got := refused(r.payer); got != 0 {
		t.Fatalf("%d commitments refused", got)
	}
	st := r.payer.Info().Settlements[1]
	id, _ := chainhash.NewHashFromHex(st.Txid)
	reader := chainOver(n, &lagging{t: n.c.Tracker()})
	reader.ReadOnly, reader.Settler, reader.Status = true, nil, nil
	beef, err := reader.AtomicBEEF(ctx, *id)
	if err != nil {
		t.Fatal(err)
	}
	set, err := settle.VerifyAtomicBEEF(ctx, beef, id, reader, 1)
	if err != nil {
		t.Fatalf("SPV of the close: %v", err)
	}
	if in := set.Tx.Inputs[0]; in.SourceTXID.String() != l2.FundingTxid {
		t.Fatal("the close does not spend leg 2's funding")
	}
	const fee = 300
	if len(set.Tx.Outputs) != 2 || set.Tx.Outputs[0].Satoshis != channel.CloseTokenSat ||
		set.Tx.Outputs[1].Satoshis != l2.DepositSat-fee-channel.CloseTokenSat || st.Cumulative != l2.Base+channel.CloseTokenSat {
		t.Fatalf("close outputs %d/%d sat, cumulative %d over base %d, deposit %d", set.Tx.Outputs[0].Satoshis, set.Tx.Outputs[len(set.Tx.Outputs)-1].Satoshis, st.Cumulative, l2.Base, l2.DepositSat)
	}
	r.auditChannel(reader, r.payeeState(), "commitment", "close")
	r.auditChannel(reader, r.pcfg.StatePath, "commitment", "close")
}
