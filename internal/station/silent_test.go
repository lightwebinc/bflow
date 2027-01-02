package station

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/summary"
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
	hold := SilentHold(r.c)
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

// TestMeterTakenOut: a payee restarted with no meter does not stay throttled
// for the silence of the one it had.
func TestMeterTakenOut(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	r.period(1, 2_000_000, 10_000)
	p := NewPoller(&gauge{err: errors.New("connection refused")})
	hold := SilentHold(r.c)
	for i := 0; i < 12; i++ {
		r.clock.Set(r.clock.Now().Add(hold / 10))
		_ = p.FeedStation(r.ctx, r.payee())
		r.step()
	}
	r.restart()
	if a, why := r.feedAction(); a != enforce.ActionThrottled || why != enforce.ReasonMeterSilent {
		t.Fatalf("with the meter: gate %s (%s)", a, why)
	}
	none, err := MeterSpec("none", r.c, r.clock.Now)
	if err != nil {
		t.Fatal(err)
	}
	p = NewPoller(none)
	for i := 0; i < 3; i++ {
		r.clock.Set(r.clock.Now().Add(hold / 10))
		_ = p.FeedStation(r.ctx, r.payee())
		r.step()
		if a, why := r.feedAction(); a != enforce.ActionFunded {
			t.Fatalf("with none: gate %s (%s)", a, why)
		}
	}
	r.restart()
	if in := r.payee().Info(); in.MeterSilent != "" || in.MeterSilentCause != "" || countEvents(r.payee(), "meter", "no meter is configured") != 1 {
		t.Fatalf("%+v; %+v", in, r.payee().Events())
	}
}

// TestMeterNotAsked: a host suspended for longer than the hold, or a clock
// set forward or back, is no silence of the meter: the failed polls after it
// have to add up to the hold.
func TestMeterNotAsked(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	r.period(1, 2_000_000, 10_000)
	g := &gauge{}
	p := NewPoller(g)
	hold := SilentHold(r.c)
	tick := func(d time.Duration, err error, want enforce.Action) {
		t.Helper()
		g.err = err
		r.clock.Set(r.clock.Now().Add(d))
		_ = p.FeedStation(r.ctx, r.payee())
		r.step()
		if a, why := r.feedAction(); a != want {
			t.Fatalf("gate %s (%s), want %s", a, why, want)
		}
	}
	down := errors.New("connection refused")
	tick(0, nil, enforce.ActionFunded)
	tick(3*hold, down, enforce.ActionFunded)
	tick(time.Second, nil, enforce.ActionFunded)
	tick(-hold, down, enforce.ActionFunded)
	tick(3*hold, down, enforce.ActionFunded)
	for i := 0; i < 6; i++ { // with the quarter before it, the hold
		tick(hold/8, down, enforce.ActionFunded)
	}
	tick(time.Second, down, enforce.ActionThrottled)
}

// TestSilentHold: with short periods the hold is longer than a poll may
// take, and than two periods; else it is the stale hold.
func TestSilentHold(t *testing.T) {
	t.Parallel()
	c := *newRig(t, nil).c
	c.Settlement.LookaheadPeriods = 1
	c.Enforcement.StaleWindows = 1
	for sec, want := range map[uint64]time.Duration{1: 3 * meter.DefaultTapTimeout, 60: 2 * time.Minute} {
		c.Settlement.IntervalSec = sec
		if got := SilentHold(&c); got != want {
			t.Errorf("interval %d: hold %s, want %s", sec, got, want)
		}
	}
	c.Settlement.IntervalSec, c.Settlement.LookaheadPeriods = 60, 4
	if got := SilentHold(&c); got != enforce.TermsOf(&c).StaleHold() || got != 4*time.Minute {
		t.Errorf("hold %s", got)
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
	hold := SilentHold(l.ab.c)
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
	hold := SilentHold(r.c)
	for _, d := range []time.Duration{0, hold / 4, hold / 4, hold / 4, hold / 4, time.Second} {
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

// shapedTee is a usage tee that answers every read: with the records of a
// contract's channel in next, once, or none.
type shapedTee struct{ next []map[string]any }

func (f *shapedTee) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	recs := f.next
	if f.next = nil; recs == nil {
		recs = []map[string]any{}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"cursor": 0, "generation": 1, "usage": recs})
}

// shaped is a record of c's channel for period n, sec seconds late, with or
// without the channel's own totals, or stamped for another channel.
func shaped(c *contract.Contract, n, bytes, total uint64, sec int, totals bool, channel string) map[string]any {
	start, end, _ := summary.PeriodBounds(c, n)
	late := time.Duration(sec) * time.Second
	m := map[string]any{"consumer_id": subject, "edge_id": "lab-edge-1", "epoch": 1, "bytes": bytes, "bytes_total": total,
		"record_id": fmt.Sprintf("r-%d-%d-%v", n, sec, totals), "channel_id": channel,
		"period_start": start.Add(late).Format(time.RFC3339), "period_end": end.Add(late).Format(time.RFC3339),
		"classes": map[string]any{"tx": map[string]any{"bytes": bytes}}}
	if totals {
		m["channel_series"], m["channel_bytes_total"], m["channel_packets_total"], m["channel_txs_total"] = 1, total, 0, 0
	}
	return m
}

// TestMeterRefusedThrottles: a tee that answers every read, with records of
// this channel the payee cannot use, is no meter: the gate is held, then
// throttled, and says why. Records of another channel do not end it; the
// first one that can be used does, and the idle time after it counts as
// answered.
func TestMeterRefusedThrottles(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		sec    int
		totals bool
		why    string
	}{"period": {15, true, "not aligned"}, "channel totals": {0, false, "no channel-local totals"}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, nil)
			r.start()
			r.period(1, 2_000_000, 10_000)
			f := &shapedTee{}
			srv := httptest.NewServer(f)
			t.Cleanup(srv.Close)
			q := r.payee()
			tee, err := meter.NewUsageTee(meter.UsageTeeConfig{UsageRecordConfig: meter.UsageRecordConfig{Contract: q.Contract()}, URL: srv.URL + "/v1/usage/tee", Now: r.clock.Now})
			if err != nil {
				t.Fatal(err)
			}
			hold, period := SilentHold(r.c), r.c.Period()
			p := NewPoller(tee)
			feed := func() { // until the answer of this read was taken
				for p.read = false; !p.read; {
					_ = p.FeedStation(r.ctx, q)
				}
			}
			n := uint64(1)
			// run passes d, with next sent at the end of each period.
			run := func(d time.Duration, next func(n uint64) map[string]any) {
				t.Helper()
				for end := r.clock.Now().Add(d); r.clock.Now().Before(end); {
					r.clock.Set(r.clock.Now().Add(period / 4))
					if _, e, _ := summary.PeriodBounds(r.c, n+1); !r.clock.Now().Before(e) {
						n++
						if next != nil {
							f.next = []map[string]any{next(n)}
						}
					}
					feed()
					r.step()
				}
			}
			bad := func(n uint64) map[string]any {
				return shaped(r.c, n, 2_000_000, n*2_000_000, tc.sec, tc.totals, r.c.ChannelID)
			}
			feed()
			run(3*hold, nil) // idle
			if a, why := r.feedAction(); a != enforce.ActionFunded {
				t.Fatalf("idle: gate %s (%s)", a, why)
			}
			other := r.c.ChannelID[:len(r.c.ChannelID)-4] + "0000"
			turn := false
			run(4*hold+2*period, func(n uint64) map[string]any {
				if turn = !turn; turn {
					return bad(n)
				}
				return shaped(r.c, n, 1, n, 0, true, other)
			})
			in := q.Info()
			if a, why := r.feedAction(); a != enforce.ActionThrottled || why != enforce.ReasonMeterSilent {
				t.Fatalf("refused: gate %s (%s); %+v", a, why, q.Events())
			}
			if in.MeterSilent == "" || in.MeterSilentCause != SilentRefused || countEvents(q, "meter_silent", tc.why) != 1 {
				t.Fatalf("not said: %+v; %+v", in, q.Events())
			}
			run(period+period/4, func(n uint64) map[string]any {
				return shaped(r.c, n, 1000, 1000, 0, true, r.c.ChannelID)
			})
			run(3*hold, nil)
			if in := q.Info(); in.MeterSilent != "" || in.MeterSilentCause != "" || countEvents(q, "meter", "answers again") != 1 {
				t.Fatalf("after a good record: %+v; %+v", in, q.Events())
			}
			if a, why := r.feedAction(); why == enforce.ReasonMeterSilent {
				t.Fatalf("after a good record: gate %s (%s)", a, why)
			}
		})
	}
}

// TestMeterStrayRecord: one refused record does not throttle a payer, active
// or idle after it, nor does an old one in a journal that a payee reads after
// its start with good ones behind it. One every period, or every other, does.
func TestMeterStrayRecord(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		first  string // the records of periods 2 on, in one read: b(ad), g(ood)
		after  string // of the periods after it, in turn, one read each; . is none
		silent bool
	}{
		"idle after it":   {"b", ".", false},
		"active after it": {"b", "g", false},
		"old in journal":  {"bggg", ".", false},
		"every period":    {"b", "b", true},
		"every other":     {"b", ".b", true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, nil)
			r.start()
			r.period(1, 2_000_000, 10_000)
			f := &shapedTee{}
			srv := httptest.NewServer(f)
			t.Cleanup(srv.Close)
			tee, err := meter.NewUsageTee(meter.UsageTeeConfig{UsageRecordConfig: meter.UsageRecordConfig{Contract: r.c}, URL: srv.URL + "/v1/usage/tee", Now: r.clock.Now})
			if err != nil {
				t.Fatal(err)
			}
			n := uint64(1)
			put := func(kind byte) {
				switch n++; kind {
				case 'b':
					f.next = append(f.next, shaped(r.c, n, 1000, n*1000, 15, true, r.c.ChannelID))
				case 'g':
					f.next = append(f.next, shaped(r.c, n, 1000, n*1000, 0, true, r.c.ChannelID))
				}
			}
			for i := range tc.first {
				put(tc.first[i])
			}
			_, end, _ := summary.PeriodBounds(r.c, n)
			r.clock.Set(end)
			p := NewPoller(tee)
			silent := false
			for i := 0; i < 8*int(SilentHold(r.c)/r.c.Period()); i++ {
				for q := 0; q < 4; q++ {
					for p.read = false; !p.read; {
						_ = p.FeedStation(r.ctx, r.payee())
					}
					r.step()
					_, why := r.feedAction()
					silent = silent || why == enforce.ReasonMeterSilent
					r.clock.Set(r.clock.Now().Add(r.c.Period() / 4))
				}
				put(tc.after[i%len(tc.after)])
			}
			if _, why := r.feedAction(); silent != tc.silent || (why == enforce.ReasonMeterSilent) != tc.silent {
				t.Fatalf("throttled %v, at the end %s; %+v", silent, why, r.payee().Events())
			}
		})
	}
}

// heldGauge answers every poll with nothing new and no error, and holds an
// alarm.
type heldGauge struct{ held error }

func (g *heldGauge) Poll(context.Context) ([]meter.Reading, error) { return nil, nil }
func (g *heldGauge) Held() error                                   { return g.held }

// TestMeterRefusedNet: the same on both halves of a net-settle link.
func TestMeterRefusedNet(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	l.next(900_000, 300_000)
	g := &heldGauge{}
	paid, pays := NewPoller(g), NewPoller(g)
	hold := SilentHold(l.ab.c)
	run := func(d time.Duration) enforce.Action {
		t.Helper()
		for end := l.clock.Now().Add(d); l.clock.Now().Before(end); {
			l.clock.Set(l.clock.Now().Add(hold / 10))
			_ = paid.FeedStation(l.ctx, l.stB.Paid)
			_ = pays.FeedStation(l.ctx, l.stB.Pays)
			l.step()
		}
		return l.stB.Paid.Info().Gate.Action
	}
	if a := run(2 * hold); a != enforce.ActionFunded {
		t.Fatalf("idle: gate %s", a)
	}
	g.held = meter.ErrTeePeriod
	if a := run(hold); a != enforce.ActionFunded {
		t.Fatalf("within the hold: gate %s", a)
	}
	if a := run(hold); a != enforce.ActionThrottled {
		t.Fatalf("past the hold: gate %s", a)
	}
	for _, st := range []*Station{l.stB.Paid, l.stB.Pays} {
		if in := st.Info(); in.MeterSilentCause != SilentRefused || countEvents(st, "meter_silent", SilentRefused) != 1 {
			t.Fatalf("not said: %+v", in)
		}
	}
	g.held = nil
	if a := run(hold); a != enforce.ActionFunded {
		t.Fatalf("with good records: gate %s", a)
	}
}

// TestMeterPipe: a live pipe of records is counted as the records come. Its
// payer is not throttled, idle or not, until nobody writes the pipe.
func TestMeterPipe(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	path := filepath.Join(t.TempDir(), "records")
	if err := syscall.Mkfifo(path, 0o600); err != nil {
		t.Fatal(err)
	}
	w, err := os.OpenFile(path, os.O_RDWR, 0) // does not wait for a reader
	if err != nil {
		t.Fatal(err)
	}
	a, err := MeterSpec("usagerecord:"+path+":lab-edge-1", r.c, r.clock.Now)
	if err != nil {
		t.Fatal(err)
	}
	p := NewPoller(a)
	hold := SilentHold(r.c)
	n := uint64(0)
	// run passes periods, with a record in each or none.
	run := func(periods int, records bool) {
		t.Helper()
		for i := 0; i < periods; i++ {
			n++
			if records {
				if err := json.NewEncoder(w).Encode(shaped(r.c, n, 1000, n*1000, 0, false, "")); err != nil {
					t.Fatal(err)
				}
			}
			_, end, _ := summary.PeriodBounds(r.c, n)
			r.clock.Set(end.Add(time.Second))
			p.read = false
			for try := 0; try < 200 && !p.read; try++ { // a loaded host may take longer than meterWait
				_ = p.FeedStation(r.ctx, r.payee())
				if !p.read {
					time.Sleep(time.Millisecond)
				}
			}
			r.step()
		}
	}
	funded := func(what string) {
		t.Helper()
		if a, why := r.feedAction(); a != enforce.ActionFunded {
			t.Fatalf("%s: gate %s (%s); %+v", what, a, why, r.payee().Events())
		}
	}
	for i := 0; i < 12; i++ {
		run(1, true)
		funded("with records")
	}
	r.payee().mu.Lock()
	counted := r.payee().m.Units()
	r.payee().mu.Unlock()
	if counted["egress.bytes"] != 12_000 {
		t.Fatalf("counted %v", counted)
	}
	idle := int(3*hold/r.c.Period()) + 1
	run(idle, false)
	funded("idle")
	_ = w.Close()
	run(idle, false)
	if a, why := r.feedAction(); a != enforce.ActionThrottled || why != enforce.ReasonMeterSilent {
		t.Fatalf("no writer: gate %s (%s)", a, why)
	}
	if w, err = os.OpenFile(path, os.O_RDWR, 0); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	run(1, true)
	funded("written again")
}

// refusedTee is a payee whose records come from a usage tee that the test
// fills period by period.
type refusedTee struct {
	*rig
	f   *shapedTee
	p   *Poller
	n   uint64
	cum uint64
}

func newRefusedTee(t *testing.T, mutate func(*contract.Contract)) *refusedTee {
	t.Helper()
	r := &refusedTee{rig: newRig(t, mutate), f: &shapedTee{}, n: 1}
	r.start()
	r.period(1, 2_000_000, 10_000)
	srv := httptest.NewServer(r.f)
	t.Cleanup(srv.Close)
	tee, err := meter.NewUsageTee(meter.UsageTeeConfig{UsageRecordConfig: meter.UsageRecordConfig{Contract: r.c}, URL: srv.URL + "/v1/usage/tee", Now: r.clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	r.p = NewPoller(tee)
	_, end, _ := summary.PeriodBounds(r.c, 1)
	r.clock.Set(end)
	return r
}

// next passes a period and puts its record in the tee: b(ad), one that does
// not decode (x), g(ood), a bad one of no use (0), or none (.). served is for
// how many quarters of it the gate was open.
func (r *refusedTee) next(kind byte) (served int) {
	r.t.Helper()
	r.n++
	for range 4 {
		if a, _ := r.feedAction(); a == enforce.ActionFunded {
			served++
		}
		r.clock.Set(r.clock.Now().Add(r.c.Period() / 4))
		if _, end, _ := summary.PeriodBounds(r.c, r.n); !r.clock.Now().Before(end) && kind != '.' {
			rec := shaped(r.c, r.n, 1000, r.cum+1000, 0, kind == 'g', r.c.ChannelID)
			r.cum += 1000
			switch kind {
			case '0':
				rec["bytes"], rec["classes"] = 0, map[string]any{}
			case 'x':
				rec["bytes"] = "1000"
			}
			r.f.next = append(r.f.next, rec)
		}
		for r.p.read = false; !r.p.read; {
			_ = r.p.FeedStation(r.ctx, r.payee())
		}
		r.step()
	}
	return served
}

// TestRefusedBursts: use sent only now and then, whose records are refused
// every time, is given away for a few periods, and then for no more of the
// time than the contract's tolerance. A payer whose refused records a good one
// makes up for, or that had a stray one now and then, is never throttled.
func TestRefusedBursts(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		turn   string
		honest bool
	}{{"b..", false}, {"b.", false}, {"x..", false}, {"b.........", false}, {"bggg", true}, {"xg", true}, {"b.......................................", true}} {
		t.Run(tc.turn, func(t *testing.T) {
			if raceOn && tc.turn != "b.." && tc.turn != "bggg" {
				t.Skip("covered without the race detector")
			}
			t.Parallel()
			const periods, bp = 80, 250
			r := newRefusedTee(t, func(c *contract.Contract) { c.Settlement.ReconciliationToleranceBp = bp })
			free := 0
			for i := range periods {
				k := tc.turn[i%len(tc.turn)]
				served := r.next(k)
				if tc.honest {
					if _, why := r.feedAction(); why == enforce.ReasonMeterSilent {
						t.Fatalf("period %d throttled; %+v", r.n, r.payee().Events())
					}
				} else if k != '.' {
					free += served
				}
			}
			if most := 4 * (3 + periods*bp/10_000); free > most {
				t.Fatalf("%d of %d quarters of a period free, want at most %d", free, 4*periods, most)
			}
			t.Logf("%d quarters free", free)
		})
	}
}
