package realchain

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/station"
)

func (w *fakeWallet) set(f func()) { w.mu.Lock(); defer w.mu.Unlock(); f() }
func (l *lagging) set(f func())    { l.mu.Lock(); defer l.mu.Unlock(); f() }

var errDenied = errors.New("user denied the request")

// owing is a paired link on which a owes b 600 for period 1 and has not
// been able to pay: its wallet's user said no. The time after which the
// wallet may be asked again has passed.
func owing(t *testing.T, ctx context.Context, seed uint64) (*hostPair, [2]*network, [2]*lagging, [2]*fakeWallet) {
	t.Helper()
	p, nets, lags, fws := fakeHosts(t, ctx, seed, false)
	fws[0].set(func() { fws[0].err = errDenied })
	p.until("the pairing", time.Minute, func() {}, func() bool {
		_, x := p.s[0].h.Link("b")
		_, y := p.s[1].h.Link("a")
		return x && y
	})
	p.meter(1, 900_000, 300_000)
	p.until("the first ask", time.Minute, func() {}, func() bool { return fws[0].callCount() == 1 })
	p.clock.Set(p.clock.Now().Add(DefaultWalletRetry + time.Second))
	return p, nets, lags, fws
}

// TestCloseAsksNoWallet: a close asked for over a short-lived request, with
// a payment due and a user who takes longer than the request to approve,
// asks the wallet nothing. The station's own step does, once; the late
// answer pays the period, and the link closes with one coin taken.
func TestCloseAsksNoWallet(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)
	p, nets, _, fws := owing(t, ctx, 51)
	a, b := p.s[0], p.s[1]
	hang := make(chan struct{})
	fws[0].set(func() { fws[0].err, fws[0].hang = nil, hang })
	req, done := context.WithTimeout(ctx, 200*time.Millisecond)
	err := a.h.CloseNeighbor(req, "b", "test")
	<-req.Done()
	done()
	if err != nil || fws[0].callCount() != 1 || a.w.Held() != nil {
		t.Fatalf("the close: %v; %d wallet calls, want the one before it; hold %+v", err, fws[0].callCount(), a.w.Held())
	}
	p.step()
	p.step()
	if h := a.w.Held(); fws[0].callCount() != 2 || h == nil {
		t.Fatalf("the steps after the close: %d wallet calls, want one more; hold %+v", fws[0].callCount(), h)
	}
	close(hang) // the user approves
	p.meter(2, 0, 0)
	p.until("both stations closed", time.Minute, func() { _, _ = nets[0].c.Mine() }, func() bool {
		return a.pays.Info().Closed && b.pays.Info().Closed
	})
	if v := p.view(0, 1); v.Sat != 600 || v.Try != 1 || len(fws[0].paidTxids()) != 1 || a.w.Held() != nil {
		t.Fatalf("period 1: %+v; %d coins paid, want 1; hold %+v", v, len(fws[0].paidTxids()), a.w.Held())
	}
}

// TestStoppedStepAsksNoWallet: a step whose context has ended, and one that
// cannot read the chain's tip, build nothing: no wallet is called, nothing
// is counted and no hold is left.
func TestStoppedStepAsksNoWallet(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)
	p, nets, lags, fws := owing(t, ctx, 52)
	a := p.s[0]
	fws[0].set(func() { fws[0].err = nil })
	clean := func(what string) {
		t.Helper()
		if fws[0].callCount() != 1 || a.w.Asked() != 0 || a.w.Held() != nil {
			t.Fatalf("%s: %d wallet calls, want the one before; %d sat asked, hold %+v", what, fws[0].callCount(), a.w.Asked(), a.w.Held())
		}
	}
	dead, stop := context.WithCancel(ctx)
	stop()
	if err := a.h.Step(dead); !errors.Is(err, context.Canceled) {
		t.Fatalf("a stopped step: %v", err)
	}
	clean("a stopped step")
	lags[0].set(func() { lags[0].err = errors.New("connection refused") })
	_ = a.h.Step(ctx)
	clean("a step with no tip")
	lags[0].set(func() { lags[0].err = nil })
	p.until("period 1 proven", time.Minute, func() { _, _ = nets[0].c.Mine() }, func() bool { return p.agreed(1) })
}

// TestHungServicesDoNotStopAStation: whatever service of station a takes
// calls and never answers, a's steps, its meters and its answers to other
// callers go on at their pace, and it closes the gate of b, which stops
// paying meanwhile. Once the service answers, every period is paid once.
func TestHungServicesDoNotStopAStation(t *testing.T) {
	for i, tc := range []struct {
		name string
		hang func(*network, *lagging, *fakeWallet, chan struct{})
	}{
		{"wallet", func(_ *network, _ *lagging, w *fakeWallet, c chan struct{}) { w.set(func() { w.err, w.hang = nil, c }) }},
		{"broadcaster", func(n *network, _ *lagging, w *fakeWallet, c chan struct{}) {
			n.set(func() { n.hangSubmit = c })
			w.set(func() { w.err = nil })
		}},
		{"chain view", func(n *network, _ *lagging, w *fakeWallet, c chan struct{}) {
			n.set(func() { n.hangView = c })
			w.set(func() { w.err = nil })
		}},
		{"header source", func(_ *network, l *lagging, w *fakeWallet, c chan struct{}) {
			l.set(func() { l.hang = c })
			w.set(func() { w.err = nil })
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			t.Cleanup(cancel)
			p, nets, lags, fws := owing(t, ctx, 60+uint64(i)) //nolint:gosec // small
			a, b := p.s[0], p.s[1]
			gate := func() string {
				q := a.h.Server().Station(b.c.ChannelID)
				return string(q.Info().Gate.Action)
			}
			hang := make(chan struct{})
			tc.hang(nets[0], lags[0], fws[0], hang)
			fws[1].set(func() { fws[1].err = errDenied }) // b does not pay period 2
			p.meter(2, 0, 2_000_000)
			if g := gate(); g != "funded" {
				t.Fatalf("b's gate at the start: %s", g)
			}
			// Another caller of the host, all the time.
			stop, slowest := make(chan struct{}), make(chan time.Duration)
			go func() {
				var most time.Duration
				for {
					select {
					case <-stop:
						slowest <- most
						return
					case <-time.After(5 * time.Millisecond):
					}
					from := time.Now()
					a.h.Neighbors()
					most = max(most, time.Since(from))
				}
			}()
			const steps = 30
			var total, worst time.Duration
			for i := 0; i < steps; i++ {
				from := time.Now()
				_ = a.h.Step(ctx)
				took := time.Since(from)
				total, worst = total+took, max(worst, took)
				_ = b.h.Step(ctx)
				_, _ = nets[0].c.Mine()
				time.Sleep(10 * time.Millisecond)
			}
			close(stop)
			if most := <-slowest; worst > 2*time.Second || total > 20*time.Second || most > 2*time.Second {
				t.Errorf("%d steps took %s, the slowest %s; another caller waited %s", steps, total, worst, most)
			}
			// With no tip nothing counted in blocks moves: the gate stays
			// as it was until the contract's header_stale_sec.
			if g := gate(); (g == "funded") != (tc.name == "header source") {
				t.Errorf("b's gate after %d blocks without its payment: %s", steps, g)
			}
			close(hang)
			fws[1].set(func() { fws[1].err = nil })
			p.clock.Set(p.clock.Now().Add(DefaultWalletRetry + time.Second))
			p.until("both periods proven", time.Minute, func() { _, _ = nets[0].c.Mine() }, func() bool {
				return p.agreed(1) && p.agreed(2)
			})
			if x, y := len(fws[0].paidTxids()), len(fws[1].paidTxids()); x != 1 || y != 1 {
				t.Fatalf("the wallets paid %d and %d coins, want 1 and 1", x, y)
			}
		})
	}
}

// gateOf is the gate x holds for what y pays it on.
func gateOf(x, y *hostSide) string {
	return string(x.h.Server().Station(y.c.ChannelID).Info().Gate.Action)
}

// TestSlowHeadersLongSteps: with a header source slower than a step waits
// and more than a minute between steps, the tip is still read: the gate of
// a neighbor that does not pay closes.
func TestSlowHeadersLongSteps(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)
	p, nets, lags, fws := owing(t, ctx, 93)
	a, b := p.s[0], p.s[1]
	fws[1].set(func() { fws[1].err = errDenied })
	p.meter(2, 0, 2_000_000)
	lags[0].set(func() { lags[0].slow = slowAnswer })
	for i := 0; i < 40; i++ {
		_ = a.h.Step(ctx)
		_ = b.h.Step(ctx)
		_, _ = nets[0].c.Mine()
		time.Sleep(slowAnswer + 50*time.Millisecond)
		age(a.chain.(*Paced), answerKeep+time.Second)
		if gateOf(a, b) != "funded" {
			return
		}
	}
	t.Fatal("the gate of a neighbor that does not pay stays funded")
}

// TestFalseTipOnce: a header source that names a tip far too high once,
// while a period ends, delays the deadline of that period only: the next one
// gets its own.
func TestFalseTipOnce(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)
	p, nets, lags, fws := owing(t, ctx, 94)
	a, b := p.s[0], p.s[1]
	fws[1].set(func() { fws[1].err = errDenied })
	lags[0].set(func() { lags[0].above = 1_000_000 })
	p.meter(2, 0, 2_000_000)
	p.step()
	lags[0].set(func() { lags[0].above = 0 })
	p.meter(3, 0, 2_000_000)
	for i := 0; i < 30; i++ {
		_, _ = nets[0].c.Mine()
		p.step()
	}
	if g := gateOf(a, b); g == "funded" {
		t.Fatal("the next period is never overdue")
	}
}

// TestNetFinalNeedsHeaders: a header source that names a tip and does not
// show the blocks up to it makes no net payment final, on either side.
func TestNetFinalNeedsHeaders(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)
	p, nets, lags, _ := fakeHosts(t, ctx, 53, false)
	for _, l := range lags {
		l.set(func() { l.depth = ErrBaseChanged })
	}
	p.step()
	p.meter(1, 900_000, 300_000)
	mine := func() { _, _ = nets[0].c.Mine() }
	p.until("period 1 proven", time.Minute, mine, func() bool { return p.agreed(1) })
	for i := 0; i < 10; i++ {
		mine()
		p.step()
	}
	for i := range p.s {
		if v := p.view(i, 1); v.State != "mined" {
			t.Fatalf("station %d: period 1 is %s on the tip's word alone", i, v.State)
		}
	}
	for _, l := range lags {
		l.set(func() {
			if l.depths == 0 {
				t.Error("the source was never asked for the headers")
			}
			l.depth = nil
		})
	}
	p.until("period 1 final", time.Minute, mine, func() bool {
		return p.view(0, 1).State == "settled" && p.view(1, 1).State == "settled"
	})
}

// TestWalletStoppedCaller: a caller that is stopping asks nothing.
func TestWalletStoppedCaller(t *testing.T) {
	ctx, stop := context.WithCancel(context.Background())
	stop()
	fw := &fakeWallet{c: newNetwork(t, 54).c}
	w := &Wallet{D: keys.LabDeriver("payer"), W: fw, Budget: 20_000}
	kept := 0
	w.Record(station.WalletRecord{}, func(station.WalletRecord, bool) error { kept++; return nil })
	if _, _, err := w.Inputs(ctx, 7_000); !errors.Is(err, context.Canceled) {
		t.Fatalf("a stopped caller: %v", err)
	}
	if fw.callCount() != 0 || kept != 0 || w.Asked() != 0 || w.Held() != nil {
		t.Fatalf("%d calls, %d records kept, %d sat asked, hold %+v", fw.callCount(), kept, w.Asked(), w.Held())
	}
}

// TestWalletAnswersLate: with Life set a user who takes his time holds no
// caller; the hold is on file meanwhile, one payment is out at most, and
// the coin is used by the payment that needs it or kept for the next one it
// covers, also across a restart.
func TestWalletAnswersLate(t *testing.T) {
	life, stop := context.WithCancel(context.Background())
	defer stop()
	n := newNetwork(t, 55)
	hang := make(chan struct{})
	fw := &fakeWallet{c: n.c, hang: hang}
	d := keys.LabDeriver("payer")
	w := &Wallet{D: d, W: fw, Budget: 50_000, Life: life}
	var file station.WalletRecord // the last record saved
	var last station.WalletRecord
	keep := func(rec station.WalletRecord, durable bool) error {
		if last = rec; durable {
			file = rec
		}
		return nil
	}
	w.Record(station.WalletRecord{}, keep)
	req, done := context.WithCancel(life)
	from := time.Now()
	if _, _, err := w.Inputs(req, 7_000); !errors.Is(err, ErrWalletAsked) || time.Since(from) > 5*time.Second {
		t.Fatalf("a slow wallet: %v after %s", err, time.Since(from))
	}
	done() // the caller goes away; the user still has his time
	for i := 0; i < 3; i++ {
		if _, _, err := w.Inputs(life, 9_000); !errors.Is(err, ErrWalletAsked) {
			t.Fatalf("asked again: %v", err)
		}
	}
	if fw.callCount() != 1 || file.Hold == nil || file.AskedSat != 7_000 || !w.Collect(0) {
		t.Fatalf("while the wallet is out: %d calls, on file %+v", fw.callCount(), file)
	}
	close(hang)
	if w.Collect(10*time.Second) || file.Hold != nil || len(file.Coins) != 1 {
		t.Fatalf("the late answer on file: %+v", file)
	}
	// More is needed than the coin holds: another payment, the coin stays.
	ins, _, err := w.Inputs(life, 9_000)
	for errors.Is(err, ErrWalletAsked) {
		w.Collect(time.Second)
		ins, _, err = w.Inputs(life, 9_000)
	}
	if err != nil || ins[0].Tx.Outputs[0].Satoshis != 9_000 || len(last.Coins) != 1 || fw.callCount() != 2 {
		t.Fatalf("a larger payment: %v, coins %d, %d calls", err, len(last.Coins), fw.callCount())
	}
	// A new process takes it for a payment it covers, and asks nothing.
	w2 := &Wallet{D: d, W: fw, Budget: 50_000, Life: life}
	w2.Record(file, keep)
	if ins, change, err := w2.Inputs(life, 6_500); err != nil || ins[0].Tx.Outputs[0].Satoshis != 7_000 || change == nil || fw.callCount() != 2 || len(last.Coins) != 0 {
		t.Fatalf("the coin on file: %v, %d calls, record %+v", err, fw.callCount(), last)
	}
}

// TestWalletStopLeavesTheHold: a stop while the wallet is out leaves its
// hold on file, with the reason.
func TestWalletStopLeavesTheHold(t *testing.T) {
	life, stop := context.WithCancel(context.Background())
	fw := &fakeWallet{c: newNetwork(t, 56).c, hang: make(chan struct{})}
	w := &Wallet{D: keys.LabDeriver("payer"), W: fw, Budget: 50_000, Life: life}
	var file station.WalletRecord
	w.Record(station.WalletRecord{}, func(rec station.WalletRecord, durable bool) error {
		if durable {
			file = rec
		}
		return nil
	})
	if _, _, err := w.Inputs(life, 7_000); !errors.Is(err, ErrWalletAsked) {
		t.Fatal(err)
	}
	stop()
	if w.Collect(10*time.Second) || file.Hold == nil || file.AskedSat != 7_000 || len(file.Coins) != 0 {
		t.Fatalf("on file after a stop: %+v", file)
	}
}
