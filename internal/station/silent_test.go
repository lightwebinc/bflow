package station

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/meter"
)

// gauge is a meter that answers with nothing new, or with err.
type gauge struct{ err error }

func (g *gauge) Poll(context.Context) ([]meter.Reading, error) { return nil, g.err }

// TestMeterSilentThrottles: a prepaid payee whose meter was made and does
// not answer serves on for the stale hold, then throttles, and never drops,
// also across a restart. An answer with no new record is an answer: an idle
// payer is not throttled, and one throttled recovers.
func TestMeterSilentThrottles(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	r.period(1, 2_000_000, 10_000)
	g := &gauge{}
	p := NewPoller(g)
	hold := enforce.TermsOf(r.c).StaleHold()
	feed := func() { _ = p.FeedStation(r.ctx, r.payee()) }
	// run passes d, a tenth of the hold a step.
	run := func(d time.Duration, want enforce.Action, why string) {
		t.Helper()
		for end := r.clock.Now().Add(d); r.clock.Now().Before(end); {
			r.clock.Set(r.clock.Now().Add(hold / 10))
			feed()
			r.step()
			if a, got := r.feedAction(); a != want || got != why {
				t.Fatalf("gate %s (%s), want %s (%s)", a, got, want, why)
			}
		}
	}
	feed()
	run(3*hold, enforce.ActionFunded, enforce.ReasonFunded) // idle
	if in := r.payee().Info(); in.MeterSilent != "" {
		t.Fatalf("an idle meter is silent: %+v", in)
	}
	g.err = errors.New("connection refused")
	run(hold, enforce.ActionFunded, enforce.ReasonFunded)
	r.clock.Set(r.clock.Now().Add(hold / 10))
	feed()
	run(5*hold, enforce.ActionThrottled, enforce.ReasonMeterSilent)
	q := r.payee()
	if in := q.Info(); in.MeterSilent == "" || in.Gate.State != enforce.StateFunded || countEvents(q, "meter_silent", "connection refused") != 1 {
		t.Fatalf("not said, or not only throttled: %+v; %+v", in, q.Events())
	}
	// A restart gives no new hold.
	r.restart()
	if a, why := r.feedAction(); a != enforce.ActionThrottled || why != enforce.ReasonMeterSilent {
		t.Fatalf("restarted: gate %s (%s)", a, why)
	}
	run(hold/2, enforce.ActionThrottled, enforce.ReasonMeterSilent)
	g.err = nil
	feed()
	r.step()
	run(hold, enforce.ActionFunded, enforce.ReasonFunded)
	if in := r.payee().Info(); in.MeterSilent != "" || countEvents(r.payee(), "meter", "answers again") != 1 {
		t.Fatalf("%+v; %+v", in, r.payee().Events())
	}
}

// TestMeterSilentNet: the same on a net-settle link, whose gate follows the
// chain: blocks go on and the payments are on time.
func TestMeterSilentNet(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	l.next(900_000, 300_000)
	g := &gauge{}
	paid, pays := NewPoller(g), NewPoller(g)
	hold := enforce.TermsOf(l.ab.c).StaleHold()
	run := func(d time.Duration, want enforce.Action) {
		t.Helper()
		for end := l.clock.Now().Add(d); l.clock.Now().Before(end); {
			l.clock.Set(l.clock.Now().Add(hold / 10))
			_ = paid.FeedStation(l.ctx, l.stB.Paid)
			_ = pays.FeedStation(l.ctx, l.stB.Pays)
			l.step()
			if st := l.stB.Paid.Info().Gate; st.Action != want {
				t.Fatalf("gate %s (%s), want %s", st.Action, st.Reason, want)
			}
		}
	}
	run(2*hold, enforce.ActionFunded)
	g.err = errors.New("connection refused")
	run(hold, enforce.ActionFunded)
	l.clock.Set(l.clock.Now().Add(hold / 10))
	_ = paid.FeedStation(l.ctx, l.stB.Paid)
	_ = pays.FeedStation(l.ctx, l.stB.Pays)
	run(3*hold, enforce.ActionThrottled)
	for _, st := range []*Station{l.stB.Paid, l.stB.Pays} {
		if in := st.Info(); in.MeterSilent == "" || countEvents(st, "meter_silent", "") != 1 {
			t.Fatalf("not said: %+v", in)
		}
	}
	g.err = nil
	_ = paid.FeedStation(l.ctx, l.stB.Paid)
	_ = pays.FeedStation(l.ctx, l.stB.Pays)
	l.step()
	run(hold, enforce.ActionFunded)
}

// TestMeterNeverAnswers: a poll that stays out is no answer.
func TestMeterNeverAnswers(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	r.period(1, 2_000_000, 10_000)
	ctx, cancel := context.WithCancel(r.ctx)
	defer cancel()
	p := NewPoller(&slowMeter{gate: make(chan struct{})})
	hold := enforce.TermsOf(r.c).StaleHold()
	for _, d := range []time.Duration{0, hold, time.Second} {
		if a, _ := r.feedAction(); a != enforce.ActionFunded {
			t.Fatalf("gate %s within the hold", a)
		}
		r.clock.Set(r.clock.Now().Add(d))
		if err := p.FeedStation(ctx, r.payee()); err != nil {
			t.Fatal(err)
		}
	}
	if a, why := r.feedAction(); a != enforce.ActionThrottled || why != enforce.ReasonMeterSilent {
		t.Fatalf("gate %s (%s)", a, why)
	}
}
