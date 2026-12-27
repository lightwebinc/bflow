package channel

import (
	"bytes"
	"errors"
	"reflect"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction"
	secp "github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/decred/dcrd/dcrec/secp256k1/v4/ecdsa"

	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/settle"
)

func (l *lab) reParams(lockAhead uint32) ReanchorParams {
	return ReanchorParams{SettleFeeSat: exSettleFee, RefundFeeSat: exRefundFee, RefundLockTime: l.chain.Height() + lockAhead}
}

// reanchorTo runs steps 1 to 3 of a re-anchor of the active leg and returns
// what step 4 needs: the payer holds the completed settlement and the
// counter-signed refund of its output 1, and has released nothing.
func (l *lab) reanchorTo(lockAhead uint32) (leg uint32) {
	l.t.Helper()
	prop, err := l.payer.ProposeReanchor()
	if err != nil {
		l.t.Fatalf("propose: %v", err)
	}
	signed, err := l.payee.SignReanchor(prop, l.chain.Height())
	if err != nil {
		l.t.Fatalf("sign: %v", err)
	}
	o, err := l.payer.HandleReanchorSigned(signed, l.reParams(lockAhead))
	if err != nil {
		l.t.Fatalf("signed: %v", err)
	}
	ack, err := l.payee.AckOpen(o, l.chain.Height())
	if err != nil {
		l.t.Fatalf("ack: %v", err)
	}
	if err := l.payer.HandleOpenAck(ack); err != nil {
		l.t.Fatalf("open ack: %v", err)
	}
	return prop.Leg
}

// reanchor runs a whole re-anchor and returns the completed settlement, not
// yet broadcast.
func (l *lab) reanchor(lockAhead uint32) *transaction.Transaction {
	l.t.Helper()
	leg := l.reanchorTo(lockAhead)
	rel, err := l.payer.ReleaseReanchor(leg)
	if err != nil {
		l.t.Fatalf("release: %v", err)
	}
	tx, _, err := l.payee.CompleteReanchor(rel)
	if err != nil {
		l.t.Fatalf("complete: %v", err)
	}
	return tx
}

func (l *lab) settled(leg, seq uint32, txid chainhash.Hash) error {
	l.t.Helper()
	beef, err := l.chain.AtomicBEEF(txid)
	if err != nil {
		l.t.Fatal(err)
	}
	return l.payer.LegSettled(l.ctx, &LegSettled{Leg: leg, Seq: seq, Txid: txid}, beef, nil, l.chain.Tracker())
}

// TestReanchorTwice re-anchors a channel twice and closes it: three legs on
// one funded coin, the second and third never returned to a wallet. Each
// settlement pays the settled floor of its commitment's summary, the
// prepaid credit above it staying in the coin carried on (R308); together
// they pay the final floor, each pays a key of its own, and a refund of a
// leg whose coin moved on is refused.
func TestReanchorTwice(t *testing.T) {
	l := newLab(t, 1)
	l.open(40)
	l.commit(2_000, emptySummary())
	cm2 := l.commit(5_000, summary(1, 3_000))

	re1 := l.reanchor(40)
	if got := len(re1.Outputs); got != 2 {
		t.Fatalf("outputs %d", got)
	}
	want2 := uint64(exDeposit - exSettleFee - 3_000)
	if re1.Outputs[0].Satoshis != 3_000 || re1.Outputs[1].Satoshis != want2 {
		t.Fatalf("re-anchor pays %d and carries %d, want 3000 (the floor) and %d", re1.Outputs[0].Satoshis, re1.Outputs[1].Satoshis, want2)
	}
	_, pl, err := settle.DecodeTokenLock(*re1.Outputs[0].LockingScript)
	if err != nil || pl.Seq != cm2.Seq {
		t.Fatalf("payload %+v %v", pl, err)
	}
	if l.payer.ActiveLeg() != 2 || l.payee.ActiveLeg() != 2 {
		t.Fatalf("active legs %d %d", l.payer.ActiveLeg(), l.payee.ActiveLeg())
	}
	// Commitments continue on leg 2 at once, before the settlement is mined.
	cm3 := l.commit(9_000, summary(2, 7_000))
	if cm3.Leg != 2 {
		t.Fatalf("commitment on leg %d", cm3.Leg)
	}
	l.mine(re1)
	if err := l.settled(1, cm2.Seq, *re1.TxID()); err != nil {
		t.Fatalf("leg settled: %v", err)
	}

	re2 := l.reanchor(40)
	if re2.Outputs[0].Satoshis != 4_000 || re2.Outputs[1].Satoshis != want2-exSettleFee-4_000 {
		t.Fatalf("second re-anchor pays %d and carries %d", re2.Outputs[0].Satoshis, re2.Outputs[1].Satoshis)
	}
	if *re2.Inputs[0].SourceTXID != *re1.TxID() || re2.Inputs[0].SourceTxOutIndex != ReanchorVout {
		t.Fatal("the second re-anchor does not spend the first's output 1")
	}
	l.commit(12_000, summary(3, 10_000))
	l.mine(re2)
	if err := l.settled(2, cm3.Seq, *re2.TxID()); err != nil {
		t.Fatalf("leg 2 settled: %v", err)
	}

	cl, err := l.payer.Close(12_000, summary(4, 12_000))
	if err != nil {
		t.Fatal(err)
	}
	if cl.Leg != 3 {
		t.Fatalf("close on leg %d", cl.Leg)
	}
	if _, err := l.payee.Accept(cl, summary(4, 12_000), nil); err != nil {
		t.Fatal(err)
	}
	ctx, err := l.payee.CompleteBest()
	if err != nil {
		t.Fatal(err)
	}
	l.mine(ctx)
	if err := l.settled(3, settle.SeqClose, *ctx.TxID()); err != nil {
		t.Fatalf("close settled: %v", err)
	}
	if sum := re1.Outputs[0].Satoshis + re2.Outputs[0].Satoshis + ctx.Outputs[0].Satoshis; sum != 12_000 {
		t.Fatalf("settlements pay %d, the final floor is 12000", sum)
	}
	seen := map[string]bool{}
	for _, tx := range []*transaction.Transaction{re1, re2, ctx} {
		pk, _, err := settle.DecodeTokenLock(*tx.Outputs[0].LockingScript)
		if err != nil {
			t.Fatal(err)
		}
		k := string(pk.Compressed())
		if seen[k] {
			t.Fatal("a payee key is paid twice")
		}
		seen[k] = true
	}
	// What is left went back to the payer's change key of leg 3.
	if got, want := ctx.Outputs[1].Satoshis, uint64(exDeposit-3*exSettleFee-12_000); got != want {
		t.Fatalf("change %d, want %d", got, want)
	}
	// Leg 1's coin moved into leg 2: its refund is spent for good.
	r1, _ := l.payer.Refund(1)
	_ = l.chain.MineEmpty(45)
	if _, err := l.chain.Submit(r1); !errors.Is(err, labchain.ErrDoubleSpend) {
		t.Fatalf("leg 1 refund after the re-anchor: %v", err)
	}
}

// TestReanchorRefundHeld: once the settlement is released, the payer's
// refund of output 1 is valid from its lock time on, and not before.
func TestReanchorRefundHeld(t *testing.T) {
	l := newLab(t, 1)
	l.open(40)
	l.commit(5_000, emptySummary())
	re := l.reanchor(12)
	l.mine(re)
	r2, err := l.payer.Refund(2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.chain.Submit(r2); !errors.Is(err, labchain.ErrNonFinal) {
		t.Fatalf("refund before its lock time: %v", err)
	}
	_ = l.chain.MineEmpty(12)
	if _, err := l.chain.Submit(r2); err != nil {
		t.Fatalf("refund at its lock time: %v", err)
	}
	// Nothing is owed over the empty summary: the re-anchor pays the token,
	// and the 5000 prepaid stays the payer's in leg 2 (R308).
	if got, want := r2.Outputs[0].Satoshis, uint64(exDeposit-exSettleFee-CloseTokenSat-exRefundFee); got != want {
		t.Fatalf("refund returns %d, want %d", got, want)
	}
}

// TestReanchorNeverMined: a released re-anchor that never reaches the chain
// leaves the deposit where it was, under the old refund; once that refund
// is mined the re-anchor is a double spend.
func TestReanchorNeverMined(t *testing.T) {
	l := newLab(t, 1)
	l.open(10)
	l.commit(5_000, emptySummary())
	re := l.reanchor(40)
	r1, err := l.payer.Refund(1)
	if err != nil {
		t.Fatal(err)
	}
	_ = l.chain.MineEmpty(10)
	l.mine(r1)
	if _, err := l.chain.Submit(re); !errors.Is(err, labchain.ErrDoubleSpend) {
		t.Fatalf("re-anchor after the old refund: %v", err)
	}
	r2, _ := l.payer.Refund(2)
	_ = l.chain.MineEmpty(40)
	if _, err := l.chain.Submit(r2); !errors.Is(err, labchain.ErrMissingInput) {
		t.Fatalf("refund of a leg that never existed: %v", err)
	}
}

// TestReanchorDoubleSpend: the re-anchor and the commitment it settles
// spend the same output; whichever is mined, the other is refused. Both pay
// the same key and payload; the re-anchor pays the settled floor, the
// commitment the floor plus the credit prepaid on it (R308).
func TestReanchorDoubleSpend(t *testing.T) {
	l := newLab(t, 1)
	l.open(40)
	l.commit(5_000, emptySummary())
	best := l.payee.Best()
	re := l.reanchor(40)
	ctx, err := Complete(best, l.payeeD)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(*ctx.Outputs[0].LockingScript, *re.Outputs[0].LockingScript) || ctx.Outputs[0].Satoshis != 5_000 || re.Outputs[0].Satoshis != CloseTokenSat {
		t.Fatalf("the commitment pays %d, the re-anchor %d", ctx.Outputs[0].Satoshis, re.Outputs[0].Satoshis)
	}
	l.mine(re)
	if _, err := l.chain.Submit(ctx); !errors.Is(err, labchain.ErrDoubleSpend) {
		t.Fatalf("commitment after the re-anchor: %v", err)
	}
}

// TestReanchorAbandoned gives a re-anchor up at each step before the
// release. The payee settles the leg with the commitment it holds, the
// payer funds a new leg with the same number, and the channel carries on
// from the settled cumulative with nothing paid twice.
func TestReanchorAbandoned(t *testing.T) {
	for _, step := range []string{"proposed", "signed", "opened", "acked"} {
		t.Run(step, func(t *testing.T) {
			l := newLab(t, 1)
			l.open(40)
			cm := l.commit(5_000, emptySummary())
			prop, err := l.payer.ProposeReanchor()
			if err != nil {
				t.Fatal(err)
			}
			// The payer signs nothing on the leg while the re-anchor is open.
			if _, err := l.payer.Commit(6_000, emptySummary()); !errors.Is(err, ErrState) {
				t.Fatalf("commit during a re-anchor: %v", err)
			}
			payeeSigned := false
			if step != "proposed" {
				signed, err := l.payee.SignReanchor(prop, l.chain.Height())
				if err != nil {
					t.Fatal(err)
				}
				payeeSigned = true
				// From its signature on the payee counts nothing more on the leg.
				forged := l.forge(l.payerLegCopy(1), cm.Seq+1, 6_000, emptySummary())
				if _, err := l.payee.Accept(forged, emptySummary(), nil); !errors.Is(err, ErrLegFrozen) {
					t.Fatalf("accept after signing a re-anchor: %v", err)
				}
				if step != "signed" {
					o, err := l.payer.HandleReanchorSigned(signed, l.reParams(40))
					if err != nil {
						t.Fatal(err)
					}
					if step == "acked" {
						ack, err := l.payee.AckOpen(o, l.chain.Height())
						if err != nil {
							t.Fatal(err)
						}
						if err := l.payer.HandleOpenAck(ack); err != nil {
							t.Fatal(err)
						}
					}
				}
			}
			if err := l.payer.AbandonReanchor(1); err != nil {
				t.Fatalf("payer abandon: %v", err)
			}
			if l.payer.ActiveLeg() != 1 {
				t.Fatalf("payer active leg %d", l.payer.ActiveLeg())
			}
			var best *Accepted
			if payeeSigned {
				// While its re-anchor is open the payee opens no other leg.
				o, err := l.payer.OpenLeg(l.openParams(40))
				if err != nil {
					t.Fatal(err)
				}
				if _, err := l.payee.AckOpen(o, l.chain.Height()); !errors.Is(err, ErrOpen) {
					t.Fatalf("open beside a re-anchor: %v", err)
				}
				if best, err = l.payee.AbandonReanchor(1, false, 0); err != nil {
					t.Fatalf("payee abandon: %v", err)
				}
				ack, err := l.payee.AckOpen(o, l.chain.Height())
				if err != nil {
					t.Fatalf("open after the abandon: %v", err)
				}
				if err := l.payer.HandleOpenAck(ack); err != nil {
					t.Fatal(err)
				}
			} else {
				var err error
				if best, err = settleAtBest(l.payee, 1); err != nil {
					t.Fatal(err)
				}
				l.clock = l.clock.Add(0)
				o, err := l.payer.OpenLeg(l.openParams(40))
				if err != nil {
					t.Fatal(err)
				}
				ack, err := l.payee.AckOpen(o, l.chain.Height())
				if err != nil {
					t.Fatal(err)
				}
				if err := l.payer.HandleOpenAck(ack); err != nil {
					t.Fatal(err)
				}
			}
			ctx, err := Complete(best, l.payeeD)
			if err != nil {
				t.Fatal(err)
			}
			l.mine(ctx)
			if err := l.settled(1, cm.Seq, *ctx.TxID()); err != nil {
				t.Fatalf("settled by the commitment: %v", err)
			}
			l.fund(2)
			if l.payer.ActiveLeg() != 2 || l.payee.ActiveLeg() != 2 {
				t.Fatalf("active legs %d %d", l.payer.ActiveLeg(), l.payee.ActiveLeg())
			}
			next := l.commit(8_000, summary(1, 6_000))
			a := l.payee.Best()
			if next.Leg != 2 || a.Out0Sat() != 3_000 {
				t.Fatalf("leg %d pays %d, want leg 2 paying 3000", next.Leg, a.Out0Sat())
			}
		})
	}
}

// TestReanchorPayeeFallsBackAfterRelease: the payer released, signed on the
// new leg, and the payee settled the old leg with its commitment instead.
// The payer drops the leg that never existed; what it signed on it binds
// nothing, and the next funded leg starts from the commitment's cumulative.
func TestReanchorPayeeFallsBackAfterRelease(t *testing.T) {
	l := newLab(t, 1)
	l.open(40)
	cm := l.commit(5_000, emptySummary())
	leg := l.reanchorTo(40)
	if _, err := l.payer.ReleaseReanchor(leg); err != nil {
		t.Fatal(err)
	}
	if err := l.payer.AbandonReanchor(leg); !errors.Is(err, ErrState) {
		t.Fatalf("abandon after release: %v", err)
	}
	if _, err := l.payer.Commit(7_000, emptySummary()); err != nil {
		t.Fatalf("commit on the re-anchored leg: %v", err)
	}
	// No leg is opened beside a re-anchor the chain has not settled.
	if _, err := l.payer.OpenLeg(l.openParams(40)); !errors.Is(err, ErrState) {
		t.Fatalf("open beside an unsettled re-anchor: %v", err)
	}
	best, err := l.payee.AbandonReanchor(leg, false, 0)
	if err != nil {
		t.Fatal(err)
	}
	ctx, _ := Complete(best, l.payeeD)
	l.mine(ctx)
	if err := l.settled(1, cm.Seq, *ctx.TxID()); err != nil {
		t.Fatalf("settled by the commitment: %v", err)
	}
	if l.payer.ActiveLeg() != 0 {
		t.Fatalf("active leg %d after the leg was dropped", l.payer.ActiveLeg())
	}
	l.open(40)
	next, err := l.payer.Commit(7_500, emptySummary())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.payee.Accept(next, emptySummary(), nil); err != nil {
		t.Fatal(err)
	}
	if got := l.payee.Best().Out0Sat(); next.Leg != 2 || got != 2_500 {
		t.Fatalf("leg %d pays %d, want leg 2 paying 2500", next.Leg, got)
	}
}

// TestReanchorRefusals: what each side refuses of a wrong re-anchor.
func TestReanchorRefusals(t *testing.T) {
	setup := func(t *testing.T) (*lab, *ReanchorPropose, *Commitment) {
		l := newLab(t, 1)
		l.open(40)
		l.commit(2_000, emptySummary())
		cm := l.commit(5_000, emptySummary())
		prop, err := l.payer.ProposeReanchor()
		if err != nil {
			t.Fatal(err)
		}
		return l, prop, cm
	}
	t.Run("payee: seq is not the best", func(t *testing.T) {
		l, prop, _ := setup(t)
		for _, seq := range []uint32{prop.Seq - 1, prop.Seq + 1} {
			if _, err := l.payee.SignReanchor(&ReanchorPropose{Leg: 1, Seq: seq}, l.chain.Height()); !errors.Is(err, ErrReanchor) {
				t.Fatalf("seq %d: %v", seq, err)
			}
		}
		if _, err := l.payee.SignReanchor(&ReanchorPropose{Leg: 2, Seq: prop.Seq}, l.chain.Height()); !errors.Is(err, ErrState) {
			t.Fatalf("another leg: %v", err)
		}
		if l.payee.Reanchoring() != 0 {
			t.Fatal("a refused proposal froze the leg")
		}
	})
	t.Run("payee: inside the refund window", func(t *testing.T) {
		l, prop, _ := setup(t)
		_ = l.chain.MineEmpty(38)
		if _, err := l.payee.SignReanchor(prop, l.chain.Height()); !errors.Is(err, ErrLegRefundWindow) {
			t.Fatalf("got %v", err)
		}
	})
	t.Run("payee: signed twice", func(t *testing.T) {
		l, prop, _ := setup(t)
		if _, err := l.payee.SignReanchor(prop, l.chain.Height()); err != nil {
			t.Fatal(err)
		}
		if _, err := l.payee.SignReanchor(prop, l.chain.Height()); !errors.Is(err, ErrState) {
			t.Fatalf("got %v", err)
		}
	})
	t.Run("payer: signature over another settlement", func(t *testing.T) {
		l, prop, cm := setup(t)
		good, err := l.payee.SignReanchor(prop, l.chain.Height())
		if err != nil {
			t.Fatal(err)
		}
		// Signatures by the payee's real key over settlements that differ in
		// one thing each: the amount, the seq, the keys of the next leg, and
		// the commitment itself (change to the payer, no next leg).
		tm, _ := TermsOf(l.c)
		leg := l.payerLegCopy(1)
		key, _ := keys.PayeeSettlementKeyByPayer(l.payerD, tm.Payee, tm.Channel, cm.Seq)
		next, _ := keys.PayerLegKeys(l.payerD, tm.Payee, tm.Channel, 2)
		other, _ := keys.PayerLegKeys(l.payerD, tm.Payee, tm.Channel, 3)
		amount, _ := BuildReanchorTx(&tm, &leg, cm.Seq, 4_999, emptySummary(), key, next)
		prevKey, _ := keys.PayeeSettlementKeyByPayer(l.payerD, tm.Payee, tm.Channel, cm.Seq-1)
		seq, _ := BuildReanchorTx(&tm, &leg, cm.Seq-1, 5_000, emptySummary(), prevKey, next)
		wrongKeys, _ := BuildReanchorTx(&tm, &leg, cm.Seq, 5_000, emptySummary(), key, other)
		commitment, _ := BuildCommitmentTx(&tm, &leg, cm.Seq, 5_000, emptySummary(), key)
		for name, tx := range map[string]*transaction.Transaction{"amount": amount, "seq": seq, "keys": wrongKeys, "commitment": commitment} {
			sig, err := signFund(l.payeeD, tm.Payer, tm.Channel, 1, tx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := l.payer.HandleReanchorSigned(&ReanchorSigned{Leg: 1, Seq: prop.Seq, PayeeSig: sig}, l.reParams(40)); !errors.Is(err, ErrReanchor) {
				t.Fatalf("%s: %v", name, err)
			}
		}
		if _, err := l.payer.HandleReanchorSigned(&ReanchorSigned{Leg: 1, Seq: prop.Seq + 1, PayeeSig: good.PayeeSig}, l.reParams(40)); !errors.Is(err, ErrReanchor) {
			t.Fatalf("another seq: %v", err)
		}
		if _, ok := l.payer.ReanchorTx(1); ok {
			t.Fatal("a refused signature completed the settlement")
		}
		if _, err := l.payer.ReleaseReanchor(1); !errors.Is(err, ErrState) {
			t.Fatalf("release with nothing signed: %v", err)
		}
		if _, err := l.payer.HandleReanchorSigned(good, l.reParams(40)); err != nil {
			t.Fatalf("the payee's real signature: %v", err)
		}
		// The payer does not release before it holds the refund.
		if _, err := l.payer.ReleaseReanchor(1); !errors.Is(err, ErrState) {
			t.Fatalf("release before the refund is counter-signed: %v", err)
		}
	})
	t.Run("payee: wrong open", func(t *testing.T) {
		l, prop, _ := setup(t)
		signed, _ := l.payee.SignReanchor(prop, l.chain.Height())
		o, err := l.payer.HandleReanchorSigned(signed, l.reParams(40))
		if err != nil {
			t.Fatal(err)
		}
		h := l.chain.Height()
		mut := func(f func(*Open)) *Open {
			c := *o
			c.RefundTx = append([]byte(nil), o.RefundTx...)
			f(&c)
			return &c
		}
		resign := func(c *Open, f func(*transaction.Transaction)) {
			tx, _ := transaction.NewTransactionFromBytes(c.RefundTx)
			f(tx)
			c.RefundTx = tx.Bytes()
		}
		cases := map[string]*Open{
			"deposit above output 1":  mut(func(c *Open) { c.DepositSat++ }),
			"deposit below output 1":  mut(func(c *Open) { c.DepositSat-- }),
			"another output":          mut(func(c *Open) { c.FundingOutpoint.Index = 0 }),
			"another leg re-anchored": mut(func(c *Open) { c.ReanchorOf = 2 }),
			"not marked a re-anchor":  mut(func(c *Open) { c.ReanchorOf = 0 }),
			"lock time too near":      mut(func(c *Open) { c.RefundLockTime = h + 1 }),
			"refund sequence final": mut(func(c *Open) {
				resign(c, func(tx *transaction.Transaction) { tx.Inputs[0].SequenceNumber = 0xFFFFFFFF })
			}),
			"refund lock time differs": mut(func(c *Open) { resign(c, func(tx *transaction.Transaction) { tx.LockTime++ }) }),
			"refund to another key": mut(func(c *Open) {
				resign(c, func(tx *transaction.Transaction) {
					tx.Outputs[0].LockingScript, _ = settle.P2PKH(keys.LabKey("thief").PubKey())
				})
			}),
			"refund fee above the settle fee": mut(func(c *Open) {
				resign(c, func(tx *transaction.Transaction) { tx.Outputs[0].Satoshis -= exSettleFee + 1 })
			}),
			"refund signature of another refund": mut(func(c *Open) { c.PayerRefundSig = signed.PayeeSig }),
		}
		for name, c := range cases {
			_, err := l.payee.AckOpen(c, h)
			if !errors.Is(err, ErrOpen) && !errors.Is(err, ErrRefund) {
				t.Fatalf("%s: %v", name, err)
			}
		}
		if _, err := l.payee.AckOpen(o, h); err != nil {
			t.Fatalf("the payer's real open: %v", err)
		}
	})
	t.Run("payee: wrong completion", func(t *testing.T) {
		l, _, cm := setup(t)
		// Back out the proposal of setup and run the steps by hand.
		if err := l.payer.AbandonReanchor(1); err != nil {
			t.Fatal(err)
		}
		leg := l.reanchorTo(40)
		tm, _ := TermsOf(l.c)
		pl := l.payerLegCopy(1)
		key, _ := keys.PayeeSettlementKeyByPayer(l.payerD, tm.Payee, tm.Channel, cm.Seq)
		commitment, _ := BuildCommitmentTx(&tm, &pl, cm.Seq, 5_000, emptySummary(), key)
		over, _ := signFund(l.payerD, tm.Payee, tm.Channel, 1, commitment)
		for name, sig := range map[string][]byte{"the commitment's signature": cm.PayerSig, "a signature over the commitment": over, "not a signature": {0x30, 0x00}} {
			if _, _, err := l.payee.CompleteReanchor(&ReanchorComplete{Leg: leg, PayerSig: sig}); !errors.Is(err, ErrReanchor) {
				t.Fatalf("%s: %v", name, err)
			}
		}
		// Nothing was counted on the new leg, and nothing is before completion.
		forged := l.forge(l.payerLegCopy(2), cm.Seq+1, 6_000, emptySummary())
		if _, err := l.payee.Accept(forged, emptySummary(), nil); !errors.Is(err, ErrLegNotFunded) {
			t.Fatalf("accept on a leg not completed: %v", err)
		}
		rel, err := l.payer.ReleaseReanchor(leg)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := l.payee.CompleteReanchor(&ReanchorComplete{Leg: leg + 1, PayerSig: rel.PayerSig}); !errors.Is(err, ErrState) {
			t.Fatalf("another leg: %v", err)
		}
		if _, _, err := l.payee.CompleteReanchor(rel); err != nil {
			t.Fatalf("the payer's real release: %v", err)
		}
		if _, _, err := l.payee.CompleteReanchor(rel); !errors.Is(err, ErrState) {
			t.Fatalf("completed twice: %v", err)
		}
	})
	t.Run("payee: refund of another transaction", func(t *testing.T) {
		l, prop, _ := setup(t)
		signed, _ := l.payee.SignReanchor(prop, l.chain.Height())
		o, _ := l.payer.HandleReanchorSigned(signed, l.reParams(40))
		// A refund the payee can counter-sign, of an outpoint that is not
		// the settlement's: the payee finds out when it completes.
		tm, _ := TermsOf(l.c)
		fake := l.payerLegCopy(2)
		fake.Outpoint.Txid = chainhash.Hash(h32("another transaction"))
		fake.FundingTx = nil
		refund, _ := BuildRefundTx(&fake, fake.DepositSat-exRefundFee)
		sig, _ := signFund(l.payerD, tm.Payee, tm.Channel, 2, refund)
		bad := *o
		bad.FundingOutpoint, bad.RefundTx, bad.PayerRefundSig = fake.Outpoint, refund.Bytes(), sig
		if _, err := l.payee.AckOpen(&bad, l.chain.Height()); err != nil {
			t.Fatalf("ack: %v", err)
		}
		// The payer's own records are untouched: hand the payee the real
		// signature over the settlement.
		l.payer.mu.Lock()
		real := append([]byte(nil), l.payer.legs[1].re.payerSig...)
		l.payer.mu.Unlock()
		if _, _, err := l.payee.CompleteReanchor(&ReanchorComplete{Leg: 1, PayerSig: real}); !errors.Is(err, ErrReanchor) {
			t.Fatalf("got %v", err)
		}
		if l.payee.ActiveLeg() != 1 || l.payee.Reanchoring() != 1 {
			t.Fatal("a refused completion moved the payee")
		}
	})
	t.Run("payer: nothing to carry on", func(t *testing.T) {
		l := newLab(t, 1)
		l.open(40)
		// The re-anchor pays the settled floor (R308): with the floor at the
		// whole deposit nothing is left to carry on.
		l.commit(exDeposit-exSettleFee, Summary{Hash: h32("s"), UsageRoot: h32("r"), FloorSat: exDeposit - exSettleFee})
		if _, err := l.payer.ProposeReanchor(); !errors.Is(err, ErrReanchor) {
			t.Fatalf("got %v", err)
		}
	})
	t.Run("payer: nothing signed on the leg", func(t *testing.T) {
		l := newLab(t, 1)
		l.open(40)
		if _, err := l.payer.ProposeReanchor(); !errors.Is(err, ErrReanchor) {
			t.Fatalf("got %v", err)
		}
	})
}

// TestReanchorAnotherTxid: a settlement that spends the leg and pays the
// payee the same, whose output 1 is the next 2-of-2 under a txid the payer
// did not build, is not taken as the re-anchor nor as a commitment: the
// refund the payer holds does not cover its output 1.
func TestReanchorAnotherTxid(t *testing.T) {
	l := newLab(t, 1)
	l.open(40)
	cm := l.commit(5_000, emptySummary())
	leg := l.reanchorTo(40)
	rel, err := l.payer.ReleaseReanchor(leg)
	if err != nil {
		t.Fatal(err)
	}
	mine, _ := l.payer.ReanchorTx(leg)
	// The payee's half signed again with another nonce: same outputs,
	// another txid.
	tm, _ := TermsOf(l.c)
	priv, err := l.payeeD.DerivePrivateKey(keys.FundKeyID(tm.Channel, 1), keys.Other(tm.Payer))
	if err != nil {
		t.Fatal(err)
	}
	sh, _ := sighash0(mine)
	der := signWithNonce(t, priv, sh, 7)
	u, _ := multisigUnlock(rel.PayerSig, der)
	other := mine.ShallowClone()
	other.Inputs[0].UnlockingScript = u
	if *other.TxID() == *mine.TxID() {
		t.Fatal("the second signature gave the same txid")
	}
	l.mine(other)
	err = l.settled(1, cm.Seq, *other.TxID())
	if !errors.Is(err, ErrSettlement) {
		t.Fatalf("a re-anchor under another txid: %v", err)
	}
	if l.payer.ActiveLeg() != 2 {
		t.Fatalf("active leg %d", l.payer.ActiveLeg())
	}
}

func TestReanchorWire(t *testing.T) {
	p, s, c := &ReanchorPropose{Leg: 3, Seq: 41}, &ReanchorSigned{Leg: 3, Seq: 41, PayeeSig: []byte{0x30, 0x06}}, &ReanchorComplete{Leg: 3, PayerSig: []byte{0x30, 0x07}}
	pb, _ := p.Encode()
	sb, _ := s.Encode()
	cb, _ := c.Encode()
	// The bytes, written by hand: canonical JSON, keys in byte order.
	for got, want := range map[string]string{
		string(pb): `{"leg":3,"seq":41}`,
		string(sb): `{"leg":3,"payee_sig":"3006","seq":41}`,
		string(cb): `{"leg":3,"payer_sig":"3007"}`,
	} {
		if got != want {
			t.Fatalf("body %s, want %s", got, want)
		}
	}
	if got, err := DecodeReanchorPropose(pb); err != nil || !reflect.DeepEqual(got, p) {
		t.Fatalf("propose %+v %v", got, err)
	}
	if got, err := DecodeReanchorSigned(sb); err != nil || !reflect.DeepEqual(got, s) {
		t.Fatalf("signed %+v %v", got, err)
	}
	if got, err := DecodeReanchorComplete(cb); err != nil || !reflect.DeepEqual(got, c) {
		t.Fatalf("complete %+v %v", got, err)
	}
	for _, bad := range []string{`{"leg":0,"seq":41}`, `{"leg":3,"seq":0}`, `{"leg":3,"seq":4294967295}`, `{"leg":3,"seq":41,"x":1}`, `{"seq":41,"leg":3}`} {
		if _, err := DecodeReanchorPropose([]byte(bad)); !errors.Is(err, ErrWire) {
			t.Fatalf("%s: %v", bad, err)
		}
	}
	if _, err := DecodeReanchorSigned([]byte(`{"leg":3,"payee_sig":"","seq":41}`)); !errors.Is(err, ErrWire) {
		t.Fatalf("empty signature: %v", err)
	}
	if _, err := DecodeReanchorComplete([]byte(`{"leg":3,"payer_sig":"` + string(bytes.Repeat([]byte("30"), MaxSigBytes+1)) + `"}`)); !errors.Is(err, ErrWire) {
		t.Fatalf("long signature: %v", err)
	}
	// CHANNEL_OPEN's reanchor_of goes with the next leg and output 1 only.
	o := sampleOpen()
	o.Leg, o.ReanchorOf, o.FundingOutpoint.Index = 4, 3, ReanchorVout
	ob, _ := o.Encode()
	if got, err := DecodeOpen(ob); err != nil || !reflect.DeepEqual(got, o) {
		t.Fatalf("open %+v %v", got, err)
	}
	o.FundingOutpoint.Index = 0
	ob, _ = o.Encode()
	if _, err := DecodeOpen(ob); !errors.Is(err, ErrWire) {
		t.Fatalf("reanchor_of with output 0: %v", err)
	}
}

// signWithNonce is an ECDSA signature of digest by priv with the nonce k
// chosen by the caller (low S, strict DER): a second valid signature of the
// same digest, which a deterministic signer never gives.
func signWithNonce(t *testing.T, priv *ec.PrivateKey, digest []byte, nonce uint32) []byte {
	t.Helper()
	var k, d, z, r, s secp.ModNScalar
	k.SetInt(nonce)
	d.SetByteSlice(priv.Serialize())
	z.SetByteSlice(digest)
	var R secp.JacobianPoint
	secp.ScalarBaseMultNonConst(&k, &R)
	R.ToAffine()
	x := R.X.Bytes()
	r.SetByteSlice(x[:])
	s.Mul2(&r, &d).Add(&z)
	s.Mul(new(secp.ModNScalar).InverseValNonConst(&k))
	if s.IsOverHalfOrder() {
		s.Negate()
	}
	der := ecdsa.NewSignature(&r, &s).Serialize()
	return der
}
