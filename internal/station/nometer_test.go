package station

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/meter"
)

// feedAction is what the board's feed lists for the rig's channel.
func (r *rig) feedAction() (enforce.Action, string) {
	g := r.board.Gate(r.c.ChannelID)
	if g == nil {
		return "", ""
	}
	st := g.Status()
	return st.Action, st.Reason
}

// TestNoMeterClosesTheGate: a payee restored with a meter that cannot serve
// its channel carries nothing for it. The gate is closed from the first
// feed on, commitments over the periods nobody counted are not taken, no new
// leg is counter-signed, and the payer's close still settles on chain. Once
// the meter is back the channel goes on, the held commitment taken.
func TestNoMeterClosesTheGate(t *testing.T) {
	t.Parallel()
	for _, back := range []bool{true, false} {
		r := newRig(t, nil)
		r.start()
		for n := uint64(1); n <= 2; n++ {
			r.period(n, 2_000_000, 10_000)
		}
		if a, _ := r.feedAction(); a != enforce.ActionFunded {
			t.Fatalf("gate %s before", a)
		}
		best := r.payee().Info().BestCum
		r.link.Close()
		r.sv.Close()
		r.qcfg.Policy.MeterServes = func(*contract.Contract) error { return errors.New("wrong meter") }
		r.board = enforce.NewBoard(enforce.Throttle{BytesPerSecond: 1000}, r.clock.Now)
		r.qcfg.Board = r.board
		r.start()
		q := r.payee()
		closed := func(when string) {
			t.Helper()
			if a, why := r.feedAction(); a != enforce.ActionDropped || why != enforce.ReasonNoMeter {
				t.Fatalf("%s: gate %s (%s)", when, a, why)
			}
		}
		closed("restored")
		if in := q.Info(); in.NoMeter != "wrong meter" || countEvents(q, "no_meter", "wrong meter") != 1 {
			t.Fatalf("not said: %+v", in)
		}
		// The payer goes on counting and committing.
		for n := uint64(3); n <= 8; n++ {
			r.period(n, 2_000_000, 10_000)
			closed("a period on")
		}
		if got := q.Info().BestCum; got != best {
			t.Fatalf("commitment over an unmetered period taken: %d, was %d", got, best)
		}
		if r.payer.Info().BestCum <= best || countEvents(q, "commitment_deferred", "") == 0 {
			t.Fatalf("no commitment was held back: payer %+v; %+v", r.payer.Info(), q.Events())
		}
		// A new leg.
		r.payer.mu.Lock()
		r.payer.openLegLocked(r.ctx, "test")
		r.payer.mu.Unlock()
		r.step()
		q.mu.Lock()
		acked := q.snap.Acks[2] != nil || q.snap.Legs[2] != nil
		q.mu.Unlock()
		if acked || countEvents(q, "open_deferred", "the configured meter cannot serve") != 1 {
			t.Fatalf("leg 2 counter-signed %v: %+v", acked, q.Events())
		}
		if back {
			q.SetNoMeter("")
			r.period(9, 2_000_000, 10_000)
			in := q.Info()
			if a, _ := r.feedAction(); a != enforce.ActionFunded || in.BestCum <= best || in.BestCum != r.payer.Info().BestCum || in.NoMeter != "" {
				t.Fatalf("with its meter back: gate %s, %+v", a, in)
			}
			continue
		}
		if err := r.payer.Close(r.ctx, "done"); err != nil {
			t.Fatal(err)
		}
		r.step()
		r.step()
		if in := q.Info(); !in.Closed || len(in.Settlements) != 1 {
			t.Fatalf("what was signed is not settled: %+v", in)
		}
	}
}

// TestNoMeterNetStillPays: a net-settle link whose meter cannot serve it has
// its gate closed, and the periods metered before are still paid.
func TestNoMeterNetStillPays(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	for _, st := range []*Station{l.stB.Pays, l.stA.Pays} {
		st.mu.Lock()
		st.cfg.Policy.MineOnBroadcast = false
		st.mu.Unlock()
	}
	l.next(900_000, 300_000)
	l.stB.Paid.SetNoMeter("wrong meter")
	l.stB.Pays.SetNoMeter("wrong meter")
	if st := l.stB.Paid.Info(); st.Gate.Action != enforce.ActionDropped || st.Gate.Reason != enforce.ReasonNoMeter {
		t.Fatalf("gate %+v", st.Gate)
	}
	l.mine(netBury + 1)
	l.step()
	l.step()
	if v := l.view(l.stB, 1); v.State != netSettled {
		t.Fatalf("period 1 is %s", v.State)
	}
}

// TestNothingSignedBeforeCounterRead: a payer restarted with a receive
// counter it cannot read signs nothing, whichever way a commitment is asked
// for, the funding of the leg in flight included.
func TestNothingSignedBeforeCounterRead(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.MineOnBroadcast, r.qcfg.Policy.MineOnBroadcast = false, false
	r.start()
	r.step()
	if in := r.payer.Info(); in.BestSeq != 0 || in.Legs[0].State == "funded" {
		t.Fatalf("leg 1 is not in flight: %+v", in)
	}
	r.link.Close()
	p, err := Restore(r.ctx, r.pcfg)
	if err != nil {
		t.Fatal(err)
	}
	tee, err := meter.NewUsageTee(meter.UsageTeeConfig{UsageRecordConfig: meter.UsageRecordConfig{Contract: p.Contract()}, URL: "http://127.0.0.1:1/v1/usage/tee"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(r.ctx, time.Minute)
	defer cancel()
	if err := p.GateMeter(ctx, tee); err == nil {
		t.Fatal("the counter was read")
	}
	r.mineN(12)
	for range 3 {
		p.Step(r.ctx)
	}
	in := p.Info()
	if in.Legs[0].State != "funded" || in.BestSeq != 0 || len(p.snap.Pending) != 0 {
		t.Fatalf("leg 1 %s, signed seq %d of %d sat", in.Legs[0].State, in.BestSeq, in.BestCum)
	}
	p.mu.Lock()
	p.commitLocked(r.ctx, "re-anchor") // as a re-anchor made the leg
	p.gateWait = false
	signed, _ := p.payer.Best()
	p.commitLocked(r.ctx, "counter read")
	after, _ := p.payer.Best()
	p.mu.Unlock()
	if signed != 0 || after != 1 {
		t.Fatalf("seq %d before the counter was read, %d after", signed, after)
	}
}
