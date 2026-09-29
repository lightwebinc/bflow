package channel

import (
	"context"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/settle"
)

// sovereignContract is one direction of a sovereign link: from pays to.
// Every number is a labelled example.
func sovereignContract(label string, from, to *keys.LocalDeriver) *contract.Contract {
	c := exampleContract(label, 1)
	c.Arrangement.Mode = contract.ModeSovereign
	c.Arrangement.LeafSchema = contract.SchemaFlow5V1
	c.Arrangement.Subjects = []string{"link-a-b"}
	c.Parties.Payer = contract.Party{IdentityKey: keys.PubKeyHex(from.IdentityKey()), Role: "station"}
	c.Parties.Payee = contract.Party{IdentityKey: keys.PubKeyHex(to.IdentityKey()), Role: "station",
		OperatorOutput: "76a914000000000000000000000000000000000000000088ac"}
	return c
}

// TestSovereignNet runs the two half-channels of a sovereign link, then nets
// one period (DESIGN "Net settlement"): both stations compute the same
// summary from the reconciled amounts, and the net payer builds the net
// transaction from its own UTXOs, labelled with its own half-channel.
func TestSovereignNet(t *testing.T) {
	chain, err := labchain.New(labchain.Options{Seed: 11})
	if err != nil {
		t.Fatal(err)
	}
	a, b := keys.LabDeriver("station a"), keys.LabDeriver("station b")
	half := func(label string, from, to *keys.LocalDeriver) *lab {
		l := &lab{
			t: t, ctx: context.Background(), chain: chain, c: sovereignContract(label, from, to), payerD: from, payeeD: to,
			clock: time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC),
		}
		var err error
		if l.payer, err = NewPayer(l.c, from); err != nil {
			t.Fatal(err)
		}
		if l.payee, err = NewPayee(l.c, nil, to, PayeePolicy{Now: l.now, Height: l.chain.Height}); err != nil {
			t.Fatal(err)
		}
		return l
	}
	ab, ba := half("a to b", a, b), half("b to a", b, a)
	ab.open(50)
	ba.open(50)
	// One period each way: A owes B 12,000, B owes A 4,500 (example rated
	// floors), each with headroom within the cap.
	ab.commit(3_000, emptySummary())
	ab.commit(14_000, summary(1, 12_000))
	ba.commit(3_000, emptySummary())
	ba.commit(6_000, summary(2, 4_500))

	sumA := settle.Net(12_000, 4_500) // as station A computes it
	sumB := settle.Net(12_000, 4_500) // as station B computes it
	if sumA != sumB || sumA.Payer != settle.SideA || sumA.NetSat != 7_500 {
		t.Fatalf("net summaries %+v %+v", sumA, sumB)
	}
	seq, err := ab.payer.ReserveSeq()
	if err != nil {
		t.Fatal(err)
	}
	tAB := ab.payer.Terms()
	s := summary(1, 12_000)
	payload := settle.Payload{ContractHash: tAB.ContractHash, Seq: seq, UsageRoot: s.UsageRoot, SummaryHash: s.Hash}
	tx, err := settle.BuildNetTx(settle.NetParams{
		Payer: a, Recipient: b.IdentityKey(), Channel: tAB.Channel, Seq: seq, ChangeLeg: 1,
		Payload: payload, NetSat: sumA.NetSat, FeeSat: 200, Inputs: []settle.WalletInput{ab.wallet(10_000)},
	})
	if err != nil {
		t.Fatal(err)
	}
	bKey, _ := keys.PayeeSettlementKey(b, a.IdentityKey(), tAB.Channel, seq)
	if err := settle.CheckNetTx(tx, bKey, sumA.NetSat, payload); err != nil {
		t.Fatal(err)
	}
	if _, err := chain.SubmitAndMine(tx); err != nil {
		t.Fatal(err)
	}
	beef, _ := chain.AtomicBEEF(*tx.TxID())
	if _, err := settle.VerifyAtomicBEEF(ab.ctx, beef, tx.TxID(), chain.Tracker(), 1); err != nil {
		t.Fatal(err)
	}
	// The reserved seq is never reused by a commitment on A's half-channel.
	cm := ab.commit(15_000, summary(3, 12_000))
	if cm.Seq <= seq {
		t.Fatalf("commitment seq %d reuses the net seq %d", cm.Seq, seq)
	}
}
