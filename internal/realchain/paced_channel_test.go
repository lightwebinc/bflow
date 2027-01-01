package realchain

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/station"
)

// passing is a Paced chain whose reader's steps are counted by the test.
func passing(r *rig, chains ...*Paced) func() {
	return func() {
		r.t.Helper()
		if _, err := chains[0].c.Txs.(*network).c.Mine(); err != nil {
			r.t.Fatal(err)
		}
		for _, c := range chains {
			c.Pass()
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestPacedPrepayChannel: a payer and a payee over a paced chain and a wallet
// with a life of its own, as bflow-payer and bflow-payee run, with every
// service slower than a step waits: the channel is funded once, pays, closes
// and is verified, and no step waits for a service.
func TestPacedPrepayChannel(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	n := newNetwork(t, 81)
	n.slow = callWait + 50*time.Millisecond
	payerD, payeeD := keys.LabDeriver("payer"), keys.LabDeriver("payee")
	hs := &lagging{t: n.c.Tracker(), slow: n.slow}
	a, b := Pace(ctx, chainOver(n, hs)), Pace(ctx, chainOver(n, hs))
	fw := &fakeWallet{c: n.c}
	w := &Wallet{D: payerD, W: fw, Budget: testNeed, Keep: a.Remember, Life: ctx}
	r := newRig(t, ctx, payerD, payeeD, a, b, w)
	var worst time.Duration
	pass := passing(r, a, b)
	funding, settlement := r.run(3*time.Minute, func() {
		pass()
		from := time.Now()
		r.payer.Step(ctx)
		worst = max(worst, time.Since(from))
	})
	if worst > 2*time.Second {
		t.Errorf("a step of the payer took %s", worst)
	}
	if fw.callCount() != 1 || w.Asked() != testNeed || w.Held() != nil {
		t.Fatalf("wallet asked %d times for %d sat, hold %+v", fw.callCount(), w.Asked(), w.Held())
	}
	if n.sentCount(funding.String()) != 1 || n.sentCount(settlement.String()) != 1 {
		t.Fatalf("broadcasts: funding %d, settlement %d", n.sentCount(funding.String()), n.sentCount(settlement.String()))
	}
}

// TestPacedRefundNotGivenUp: a broadcaster that has not answered yet when a
// leg's refund matures has refused nothing: the payer asks again at its next
// step and takes the deposit back.
func TestPacedRefundNotGivenUp(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	n := newNetwork(t, 82)
	payerD, payeeD := keys.LabDeriver("payer"), keys.LabDeriver("payee")
	hs := &lagging{t: n.c.Tracker()}
	a, b := Pace(ctx, chainOver(n, hs)), Pace(ctx, chainOver(n, hs))
	w := &Wallet{D: payerD, W: &fakeWallet{c: n.c}, Budget: testNeed, Keep: a.Remember, Life: ctx}
	r := newRig(t, ctx, payerD, payeeD, a, b, w)
	pass := passing(r, a, b)
	r.until("leg 1 funded", time.Minute, func() bool { return legState(r.payer.Info(), 1) == "funded" }, pass)
	r.sv.Close() // the payee is gone
	hang := make(chan struct{})
	n.set(func() { n.hangSubmit = hang })
	if err := n.c.MineEmpty(200); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		pass()
		r.payer.Step(ctx)
	}
	if got := legState(r.payer.Info(), 1); got != "funded" {
		t.Fatalf("leg 1 is %q while the broadcaster has said nothing", got)
	}
	if got := eventsOf(r.payer, "refund_unanswered"); got != 1 {
		t.Fatalf("%d lines on a refund the chain has not answered to, want 1", got)
	}
	n.set(func() { n.hangSubmit = nil })
	close(hang)
	for end := time.Now().Add(time.Minute); legState(r.payer.Info(), 1) != "refunded"; {
		if time.Now().After(end) {
			t.Fatalf("not refunded: %+v", r.payer.Info().Legs)
		}
		pass()
		r.payer.Step(ctx)
	}
}

func eventsOf(st *station.Station, kind string) (n int) {
	for _, e := range st.Events() {
		if e.Kind == kind {
			n++
		}
	}
	return n
}

// TestPacedFundingWaitsSaid: a funding the broadcaster has not answered to is
// named once, and sent when it answers.
func TestPacedFundingWaitsSaid(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	n := newNetwork(t, 86)
	payerD, payeeD := keys.LabDeriver("payer"), keys.LabDeriver("payee")
	hs := &lagging{t: n.c.Tracker()}
	a, b := Pace(ctx, chainOver(n, hs)), Pace(ctx, chainOver(n, hs))
	w := &Wallet{D: payerD, W: &fakeWallet{c: n.c}, Budget: testNeed, Keep: a.Remember, Life: ctx}
	hang := make(chan struct{})
	n.set(func() { n.hangSubmit = hang })
	r := newRig(t, ctx, payerD, payeeD, a, b, w)
	pass := passing(r, a, b)
	r.until("the funding waits", time.Minute, func() bool { return eventsOf(r.payer, "funding_unanswered") > 0 }, pass)
	for i := 0; i < 5; i++ {
		pass()
		r.step()
	}
	if got := eventsOf(r.payer, "funding_unanswered"); got != 1 {
		t.Fatalf("%d lines on a funding the chain has not answered to, want 1", got)
	}
	n.set(func() { n.hangSubmit = nil })
	close(hang)
	r.until("leg 1 funded", time.Minute, func() bool { return legState(r.payer.Info(), 1) == "funded" }, pass)
}

// TestPacedClosedKeepsDeposit: a payer started again on a channel that closed
// while leg 2's funding was out has that deposit still out after its first
// step (the broadcaster has not answered), so bflow-payer runs on, until the
// refund is at depth.
func TestPacedClosedKeepsDeposit(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	n := newNetwork(t, 87)
	payerD, payeeD := keys.LabDeriver("payer"), keys.LabDeriver("payee")
	hs := &lagging{t: n.c.Tracker()}
	a, b := chainOver(n, hs), chainOver(n, hs)
	w := &Wallet{D: payerD, W: &fakeWallet{c: n.c}, Budget: 3 * testNeed, Keep: a.Remember}
	r := newRig(t, ctx, payerD, payeeD, a, b, w, rolling)
	mine := func() { _, _ = n.c.Mine() }
	r.until("leg 1 funded", time.Minute, func() bool {
		return legState(r.payer.Info(), 1) == "funded" && len(r.sv.Stations()) == 1 && legState(r.payee().Info(), 1) == "funded"
	}, mine)
	for k := uint64(1); legState(r.payer.Info(), 2) != "broadcast"; k++ {
		if k > 8 {
			t.Fatalf("no leg 2 out: %+v", r.payer.Info().Legs)
		}
		r.period(k, 400_000)
	}
	if err := r.payer.Close(ctx, "payer_close"); err != nil {
		t.Fatal(err)
	}
	r.until("closed", time.Minute, func() bool { return r.payer.Info().Closed }, mine)
	r.link.Close()
	if err := n.c.MineEmpty(300); err != nil {
		t.Fatal(err)
	}
	hang := make(chan struct{})
	n.set(func() { n.hangSubmit = hang })
	p := Pace(ctx, chainOver(n, hs))
	cfg := r.pcfg
	cfg.Contract, cfg.Chain = nil, p
	cfg.Wallet = &Wallet{D: payerD, W: &fakeWallet{c: n.c}, Budget: 3 * testNeed, Life: ctx}
	st, err := station.Restore(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	p.Pass()
	st.Step(ctx)
	out := st.DepositsOut()
	if in := st.Info(); !in.Closed || len(out) != 1 || out[0].Leg != 2 || out[0].DepositSat != testDeposit || out[0].RefundLockTime == 0 {
		t.Fatalf("after the first step: closed %v, deposits out %+v", in.Closed, out)
	}
	n.set(func() { n.hangSubmit = nil })
	close(hang)
	for end := time.Now().Add(time.Minute); len(st.DepositsOut()) > 0; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("still out: %+v", st.DepositsOut())
		}
		mine()
		p.Pass()
		st.Step(ctx)
	}
	if got := legState(st.Info(), 2); got != "refunded" {
		t.Fatalf("leg 2 is %q", got)
	}
}

// TestWalletAnswerOnFileAtOnce: what the wallet answers after the step that
// asked it is on file when it comes, not at the next step: a daemon killed
// in between comes back with the coin, or with the denied amount given back,
// and no hold.
func TestWalletAnswerOnFileAtOnce(t *testing.T) {
	t.Parallel()
	for i, denied := range []bool{false, true} {
		t.Run(fmt.Sprintf("denied=%v", denied), func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			n := newNetwork(t, 83+uint64(i)) //nolint:gosec // small
			payerD, payeeD := keys.LabDeriver("payer"), keys.LabDeriver("payee")
			hs := &lagging{t: n.c.Tracker()}
			a := chainOver(n, hs)
			hang := make(chan struct{})
			fw := &fakeWallet{c: n.c, hang: hang}
			w := &Wallet{D: payerD, W: fw, Budget: testNeed, Keep: a.Remember, Life: ctx}
			r := newRig(t, ctx, payerD, payeeD, a, chainOver(n, hs), w)
			for end := time.Now().Add(time.Minute); fw.callCount() == 0; r.step() {
				if time.Now().After(end) {
					t.Fatal("the wallet was never asked")
				}
			}
			h := w.Held()
			if h == nil || !station.HoldsWalletHold(r.pcfg.StatePath, h.KeyID) {
				t.Fatalf("no hold on file while the wallet is out: %+v", h)
			}
			if denied {
				// fakeWallet holds its lock while it waits only between the
				// two reads of hang and err.
				fw.set(func() { fw.err = errDenied })
			}
			close(hang) // the answer; no step follows
			for end := time.Now().Add(20 * time.Second); station.HoldsWalletHold(r.pcfg.StatePath, h.KeyID); time.Sleep(5 * time.Millisecond) {
				if time.Now().After(end) {
					t.Fatal("the wallet answered and the hold is still on file")
				}
			}
			// Killed here: another process starts from the file as it is.
			b, err := os.ReadFile(r.pcfg.StatePath)
			if err != nil {
				t.Fatal(err)
			}
			w2 := &Wallet{D: payerD, W: &fakeWallet{c: n.c}, Budget: testNeed, Life: ctx}
			cfg := r.pcfg
			cfg.Wallet, cfg.Contract, cfg.StatePath = w2, nil, filepath.Join(t.TempDir(), "payer.json")
			if err := os.WriteFile(cfg.StatePath, b, 0o600); err != nil {
				t.Fatal(err)
			}
			st, err := station.Restore(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			want := uint64(testNeed)
			if denied {
				want = 0
			}
			if w2.Held() != nil || w2.Asked() != want || st.Contract().Parties.Payer.Role != r.c.Parties.Payer.Role {
				t.Fatalf("after the restart: hold %+v, %d sat asked, want %d", w2.Held(), w2.Asked(), want)
			}
			ins, _, err := w2.Inputs(ctx, testNeed)
			if err != nil || len(ins) != 1 {
				t.Fatalf("the next payment: %v", err)
			}
			if got := w2.W.(*fakeWallet).callCount(); (got == 1) != denied {
				t.Fatalf("the wallet was asked %d times more", got)
			}
		})
	}
}
