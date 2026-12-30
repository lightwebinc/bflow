package station

import (
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/lane"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/summary"
)

// ingestSide meters period n on one side ("payer" or "payee") only.
func (r *rig) ingestSide(name string, n, bytes uint64) {
	r.t.Helper()
	c := r.payer.Contract()
	ps, pe, _ := summary.PeriodBounds(c, n)
	st := r.payer
	if name == "payee" {
		st = r.payee()
	}
	r.cum[name] += bytes
	w := &meter.UsageWire{
		ConsumerID: subject, EdgeID: "lab-edge-1", Bytes: bytes, BytesTotal: r.cum[name], Epoch: 1,
		RecordID: fmt.Sprintf("%s-%d", name, n), PeriodStart: canon.FormatTime(ps), PeriodEnd: canon.FormatTime(pe),
		Classes: map[string]meter.ClassVolume{"tx": {Bytes: bytes}},
	}
	rd, ok, err := meter.UsageRecordConfig{Contract: c, EdgeID: "lab-edge-1"}.Map(w, 0)
	if err != nil || !ok {
		r.t.Fatalf("map: %v", err)
	}
	if _, err := st.Ingest(rd); err != nil {
		r.t.Fatal(err)
	}
}

// latePeriod meters period n on the payer at once and on the payee lag
// after the period's end (the edge's record through a scraped aggregator),
// stepping at end+3 s and again once the payee's record is in.
func (r *rig) latePeriod(n, bytes uint64, lag time.Duration) {
	r.t.Helper()
	_, pe, _ := summary.PeriodBounds(r.payer.Contract(), n)
	r.ingestSide("payer", n, bytes)
	r.clock.Set(pe.Add(3 * time.Second))
	r.step()
	r.clock.Set(pe.Add(lag))
	r.ingestSide("payee", n, bytes)
	r.clock.Set(pe.Add(lag + time.Second))
	r.step()
}

// the payee's meter is fed through a site aggregator scraped every
// 15 s, so the edge's record for a period lands up to 15 s after its end.
// Closed 2 s after the end, the payee's period misses it and every period
// is flagged; with a settle delay the payee waits for the record.
func TestSettleDelayWaitsForTheRecord(t *testing.T) {
	t.Parallel()
	const lag = 15 * time.Second

	t.Run("no delay flags every period", func(t *testing.T) {
		t.Parallel()
		r := newRig(t, nil)
		r.start()
		for n := uint64(1); n <= 3; n++ {
			r.latePeriod(n, 2_000_000, lag)
		}
		if qi := r.payee().Info(); qi.Reconciled < 2 || qi.Flagged == 0 {
			t.Fatalf("expected the lagging record to be flagged without a settle delay: %+v", qi)
		}
	})

	t.Run("late within the delay", func(t *testing.T) {
		t.Parallel()
		r := newRig(t, nil)
		r.qcfg.Policy.SettleDelay = 30 * time.Second
		r.start()
		for n := uint64(1); n <= 4; n++ {
			_, pe, _ := summary.PeriodBounds(r.payer.Contract(), n)
			r.ingestSide("payer", n, 2_000_000)
			r.clock.Set(pe.Add(3 * time.Second))
			r.step()
			if got := r.payee().Info().Reconciled; got != n-1 {
				t.Fatalf("period %d: the payee closed before its record was in (reconciled %d)", n, got)
			}
			if a := r.payee().Info().Gate.Action; a != enforce.ActionFunded {
				t.Fatalf("period %d: gate %s while the payee waits", n, a)
			}
			r.clock.Set(pe.Add(lag))
			r.ingestSide("payee", n, 2_000_000)
			r.clock.Set(pe.Add(lag + time.Second))
			r.step()
		}
		pi, qi := r.payer.Info(), r.payee().Info()
		if qi.Reconciled != 4 || pi.Reconciled != 4 || qi.Flagged != 0 || qi.Disputes != 0 || pi.Flagged != 0 {
			t.Fatalf("late records within the delay: payer %+v payee %+v", pi, qi)
		}
		if pi.BestCum != qi.BestCum || qi.Gate.Action != enforce.ActionFunded {
			t.Fatalf("after 4 periods: payer %+v payee %+v", pi, qi)
		}
	})

	// the payee's record for period n+1 lands before its record for
	// n. The n+1 reading reports past n's end, but it is not n's record, so
	// it must not end the settle wait for n.
	t.Run("next period does not end the wait", func(t *testing.T) {
		t.Parallel()
		r := newRig(t, nil)
		r.qcfg.Policy.SettleDelay = 30 * time.Second
		r.start()
		r.latePeriod(1, 2_000_000, lag)
		_, pe, _ := summary.PeriodBounds(r.payer.Contract(), 2)
		r.ingestSide("payer", 2, 2_000_000)
		r.clock.Set(pe.Add(3 * time.Second))
		r.ingestSide("payee", 3, 1_000_000)
		r.step()
		if got := r.payee().Info().Reconciled; got != 1 {
			t.Fatalf("a period 3 reading ended the wait for period 2 (reconciled %d)", got)
		}
		r.clock.Set(pe.Add(lag))
		r.ingestSide("payee", 2, 2_000_000)
		r.clock.Set(pe.Add(lag + time.Second))
		r.step()
		if qi := r.payee().Info(); qi.Reconciled != 2 {
			t.Fatalf("period 2 with its record in: %+v", qi)
		}
	})

	t.Run("missing past the delay", func(t *testing.T) {
		t.Parallel()
		r := newRig(t, nil)
		r.qcfg.Policy.SettleDelay = 30 * time.Second
		r.start()
		r.latePeriod(1, 2_000_000, lag)
		// Periods 2 to 4: the payee's record never comes in. Each closes 30 s
		// after its end without it, and is flagged; the third raises a dispute.
		for n := uint64(2); n <= 4; n++ {
			_, pe, _ := summary.PeriodBounds(r.payer.Contract(), n)
			r.ingestSide("payer", n, 2_000_000)
			r.clock.Set(pe.Add(3 * time.Second))
			r.step()
			r.clock.Set(pe.Add(29 * time.Second))
			r.step()
			if got := r.payee().Info().Reconciled; got != n-1 {
				t.Fatalf("period %d: closed before the settle delay (reconciled %d)", n, got)
			}
			r.clock.Set(pe.Add(31 * time.Second))
			r.step()
			if got := r.payee().Info().Reconciled; got != n {
				t.Fatalf("period %d: not closed past the settle delay (reconciled %d)", n, got)
			}
		}
		qi := r.payee().Info()
		if !slices.Equal(qi.FlaggedN, []uint64{2, 3, 4}) || qi.Disputes != 1 {
			t.Fatalf("missing records: flagged %v, disputes %d", qi.FlaggedN, qi.Disputes)
		}
	})
}

// A payer's own summaries for periods 3 to 6 are lost with a connection
// that dies after the payee's own for them came in: the payer reconciles
// through 6 and the payee stays at 2. After a reconnect the payee gets
// every own summary it lacks (kept below the payer's reconciled period)
// and both sides reconcile through 6 and beyond, to the same summaries.
func TestLostSummaryBelowReconciledHeals(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	for n := uint64(1); n <= 2; n++ {
		r.period(n, 2_000_000, 10_000)
	}
	var dying atomic.Bool
	dying.Store(true)
	r.payer.mu.Lock()
	r.payer.sendDrop = func(typ string) bool { return dying.Load() && typ == lane.TypeMeterSummary }
	r.payer.closeDrop = dying.Load
	r.payer.mu.Unlock()
	for n := uint64(3); n <= 6; n++ {
		r.period(n, 2_000_000, 10_000)
	}
	if pi, qi := r.payer.Info(), r.payee().Info(); pi.Reconciled != 6 || qi.Reconciled != 2 {
		t.Fatalf("before the reconnect: payer reconciled %d, payee %d", pi.Reconciled, qi.Reconciled)
	}
	// The connection dies; a new one.
	r.link.Close()
	dying.Store(false)
	var err error
	if r.link, err = r.payer.Connect(r.ctx, r.sv.Addr()); err != nil {
		t.Fatal(err)
	}
	r.t.Cleanup(r.link.Close)
	for i := 0; i < 3; i++ {
		r.step()
	}
	if pi, qi := r.payer.Info(), r.payee().Info(); pi.Reconciled != 6 || qi.Reconciled != 6 {
		t.Fatalf("after the reconnect: payer reconciled %d, payee %d", pi.Reconciled, qi.Reconciled)
	}
	r.period(7, 2_000_000, 10_000)
	pi, qi := r.payer.Info(), r.payee().Info()
	if pi.Reconciled != 7 || qi.Reconciled != 7 || qi.Flagged != 0 || pi.BestCum != qi.BestCum {
		t.Fatalf("after period 7: payer %+v payee %+v", pi, qi)
	}
	for n := uint64(3); n <= 7; n++ {
		ph, _ := r.payer.Reconciled(n)
		qh, _ := r.payee().Reconciled(n)
		if ph != qh {
			t.Fatalf("period %d: the two sides reconciled different summaries", n)
		}
	}
}

// Lagged edge records (channel mode on the lab edge): the 1BSV listener in
// channel mode ships each period's record at the next period's end (lagged
// mode), so the edge's record for period n reaches the payee a whole period
// after n ended, past any settle delay under the period. Without
// MeterLagPeriods the payee closes n without it and books it into n+1: its
// period n holds the edge's n-1, every steady period is flagged at 5,000 bp
// and a dispute is raised every third period. With MeterLagPeriods 1 the
// payee waits for n's own record and both sides agree on every period.
//
// The lagged payee's cumulative trails the payer's by one period's use, a
// steady gap where the payer counted more: the reconciliation flags the
// period it opens and no later one (no dispute), and the payee says each
// record it books late.
func TestLaggedEdgeRecord(t *testing.T) {
	t.Parallel()
	const periods = 9
	// run returns both sides' Info and how many own summaries the payer
	// sent again (resendAheadLocked; the first send is not counted).
	var lateSaid atomic.Int64
	run := func(t *testing.T, lag, peerLag uint64) (Info, Info, int) {
		r := newRig(t, nil)
		r.qcfg.Policy.SettleDelay = 30 * time.Second
		r.qcfg.Policy.MeterLagPeriods = lag
		r.pcfg.Policy.PeerLagPeriods = peerLag
		r.start()
		var resends atomic.Int64
		r.payer.mu.Lock()
		r.payer.sendDrop = func(typ string) bool {
			if typ == lane.TypeMeterSummary {
				resends.Add(1)
			}
			return false
		}
		r.payer.mu.Unlock()
		p := r.payer.Contract().Period()
		for n := uint64(1); n <= periods; n++ {
			_, pe, _ := summary.PeriodBounds(r.payer.Contract(), n)
			r.clock.Set(pe)
			// The payer's own meter is prompt; the edge's record for n-1
			// arrives now, at n's end.
			r.ingestSide("payer", n, 2_000_000)
			if n > 1 {
				r.ingestSide("payee", n-1, 2_000_000)
			}
			r.clock.Set(pe.Add(3 * time.Second))
			r.step()
			r.clock.Set(pe.Add(31 * time.Second))
			r.step()
		}
		_, pe, _ := summary.PeriodBounds(r.payer.Contract(), periods)
		r.clock.Set(pe.Add(p))
		r.ingestSide("payee", periods, 2_000_000)
		r.clock.Set(pe.Add(p + 3*time.Second))
		r.step()
		r.step()
		if lag == 0 {
			for _, e := range r.payee().Events() {
				if e.Kind == "late_record" {
					lateSaid.Add(1)
				}
			}
		}
		return r.payer.Info(), r.payee().Info(), int(resends.Load())
	}

	t.Run("no lag: one period behind", func(t *testing.T) {
		t.Parallel()
		pi, qi, _ := run(t, 0, 0)
		if qi.Flagged != 1 || qi.Disputes != 0 || pi.Flagged != 1 || pi.Disputes != 0 {
			t.Fatalf("expected the one-period lag to flag the first period only: payer flagged %v disputes %d, payee flagged %v disputes %d",
				pi.FlaggedN, pi.Disputes, qi.FlaggedN, qi.Disputes)
		}
		if got := lateSaid.Load(); got < periods-1 {
			t.Fatalf("payee said %d late records, want one per period from 2", got)
		}
	})

	t.Run("lag of one period", func(t *testing.T) {
		t.Parallel()
		pi, qi, resends := run(t, 1, 0)
		t.Logf("payer resends without -payee-lag: %d", resends)
		if qi.Reconciled != periods || pi.Reconciled != periods {
			t.Fatalf("not reconciled through %d: payer %+v payee %+v", periods, pi, qi)
		}
		if qi.Flagged != 0 || pi.Flagged != 0 || qi.Disputes != 0 || pi.Disputes != 0 {
			t.Fatalf("lagged records flagged: payer flagged %v disputes %d, payee flagged %v disputes %d", pi.FlaggedN, pi.Disputes, qi.FlaggedN, qi.Disputes)
		}
		if pi.BestCum != qi.BestCum || qi.Gate.Action != enforce.ActionFunded {
			t.Fatalf("after %d periods: payer %+v payee %+v", periods, pi, qi)
		}
	})

	// The payer told the payee's lag sends each summary once: within the
	// lag the waiting own summary is not "behind", so resendAheadLocked
	// does not send it again every second step while the payee's is
	// expected late.
	t.Run("lag of one period, payer knows it", func(t *testing.T) {
		t.Parallel()
		_, _, without := run(t, 1, 0)
		pi, qi, with := run(t, 1, 1)
		if qi.Reconciled != periods || pi.Reconciled != periods || qi.Flagged != 0 || pi.Flagged != 0 || pi.BestCum != qi.BestCum {
			t.Fatalf("payer with the payee's lag: payer %+v payee %+v", pi, qi)
		}
		if without == 0 {
			t.Fatalf("expected resends while the payer does not know the lag")
		}
		if with != 0 {
			t.Fatalf("%d own summaries sent again within the payee's lag (%d without the lag)", with, without)
		}
	})

	t.Run("lag of one period, record missing", func(t *testing.T) {
		t.Parallel()
		r := newRig(t, nil)
		r.qcfg.Policy.SettleDelay = 30 * time.Second
		r.qcfg.Policy.MeterLagPeriods = 1
		r.start()
		p := r.payer.Contract().Period()
		_, pe, _ := summary.PeriodBounds(r.payer.Contract(), 1)
		r.clock.Set(pe)
		r.ingestSide("payer", 1, 2_000_000)
		r.clock.Set(pe.Add(p + 29*time.Second))
		r.step()
		if got := r.payee().Info().Reconciled; got != 0 {
			t.Fatalf("period 1 closed before a period plus the settle delay (reconciled %d)", got)
		}
		r.clock.Set(pe.Add(p + 31*time.Second))
		r.step()
		if got := r.payee().Info().Reconciled; got != 1 {
			t.Fatalf("period 1 not closed past a period plus the settle delay (reconciled %d)", got)
		}
	})
}

func TestMeterLagBound(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.MeterLagPeriods = MaxMeterLagPeriods + 1
	if _, err := NewPayer(r.pcfg); !errors.Is(err, ErrConfig) {
		t.Fatalf("a meter lag of %d periods: %v", MaxMeterLagPeriods+1, err)
	}
	r.pcfg.Policy.MeterLagPeriods = MaxMeterLagPeriods
	if _, err := NewPayer(r.pcfg); err != nil {
		t.Fatalf("a meter lag of %d periods: %v", MaxMeterLagPeriods, err)
	}
}

// behindLocked with PeerLagPeriods: an own summary waiting for the payee's
// is not behind until the payee's is due (the period's end plus the lag,
// the grace and peerLagSlack), and is behind after that. Without the lag
// it is behind at once (the hold before the lag was counted).
func TestBehindAccountsForPeerLag(t *testing.T) {
	t.Parallel()
	for _, lag := range []uint64{0, 1} {
		t.Run(fmt.Sprintf("peer lag %d", lag), func(t *testing.T) {
			t.Parallel()
			r := newRig(t, nil)
			r.pcfg.Policy.PeerLagPeriods = lag
			r.start()
			c := r.payer.Contract()
			_, pe, _ := summary.PeriodBounds(c, 1)
			r.clock.Set(pe)
			r.ingestSide("payer", 1, 2_000_000)
			r.clock.Set(pe.Add(3 * time.Second))
			r.payer.Step(r.ctx)
			r.quiesce()
			behind := func() bool {
				r.payer.mu.Lock()
				defer r.payer.mu.Unlock()
				return r.payer.behindLocked()
			}
			if r.payer.Info().Reconciled != 0 {
				t.Fatal("period 1 reconciled without the payee's summary")
			}
			if got, want := behind(), lag == 0; got != want {
				t.Fatalf("3 s after period 1: behind %v, want %v", got, want)
			}
			due := time.Duration(lag)*c.Period() + 2*time.Second + peerLagSlack
			r.clock.Set(pe.Add(due - time.Second))
			if got, want := behind(), lag == 0; got != want {
				t.Fatalf("just before the payee's summary is due: behind %v, want %v", got, want)
			}
			r.clock.Set(pe.Add(due))
			if !behind() {
				t.Fatal("not behind once the payee's summary is due")
			}
		})
	}
}

// TestCappedDelay: a default settle delay is capped at half the period; a
// chosen one is kept as it is (and refused if not under the period).
func TestCappedDelay(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		d, period, want time.Duration
		capped          bool
	}{
		{30 * time.Second, 5 * time.Second, 2500 * time.Millisecond, true},
		{30 * time.Second, 60 * time.Second, 30 * time.Second, true},
		{30 * time.Second, 300 * time.Second, 30 * time.Second, true},
		{30 * time.Second, time.Second, 500 * time.Millisecond, true},
		{30 * time.Second, 5 * time.Second, 30 * time.Second, false},
		{0, 5 * time.Second, 0, true},
	} {
		if got := CappedDelay(tc.d, tc.capped, tc.period); got != tc.want {
			t.Errorf("CappedDelay(%s, %v, %s) = %s, want %s", tc.d, tc.capped, tc.period, got, tc.want)
		}
	}
}

// TestDefaultSettleDelayFollowsShortPeriod: with a 5 s period the 30 s
// default delays (the payee's settle delay, the payer's view of it) are
// capped at 2.5 s and the channel opens and reconciles; the same 30 s set
// by hand is refused on both sides as before.
func TestDefaultSettleDelayFollowsShortPeriod(t *testing.T) {
	t.Parallel()
	short := func(c *contract.Contract) { c.Settlement.IntervalSec = 5 }

	t.Run("chosen delays refused", func(t *testing.T) {
		t.Parallel()
		r := newRig(t, short)
		r.pcfg.Policy.PeerSettleDelay = 30 * time.Second
		if _, err := NewPayer(r.pcfg); !errors.Is(err, ErrConfig) {
			t.Fatalf("payer with a chosen 30 s peer settle delay and a 5 s period: %v", err)
		}
		r.pcfg.Policy.PeerSettleDelay = 0
		r.qcfg.Policy.SettleDelay = 30 * time.Second
		sv, err := NewServer(r.ctx, r.qcfg, filepath.Join(r.dir, "payee"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(sv.Close)
		if err := sv.Listen("127.0.0.1:0"); err != nil {
			t.Fatal(err)
		}
		p, err := NewPayer(r.pcfg)
		if err != nil {
			t.Fatal(err)
		}
		if l, err := p.Connect(r.ctx, sv.Addr()); err == nil {
			t.Cleanup(l.Close)
			quiesceLanes(t, lanePair{l, sv})
		}
		if n := len(sv.Stations()); n != 0 {
			t.Fatalf("payee took a 5 s channel with a chosen 30 s settle delay: %d stations", n)
		}
	})

	t.Run("defaults capped", func(t *testing.T) {
		t.Parallel()
		r := newRig(t, short)
		r.pcfg.Policy.PeerSettleDelay, r.pcfg.Policy.PeerSettleDelayCapped = 30*time.Second, true
		r.qcfg.Policy.SettleDelay, r.qcfg.Policy.SettleDelayCapped = 30*time.Second, true
		r.start()
		if d := r.payer.peerSettleDelay(); d != 2500*time.Millisecond {
			t.Fatalf("payer's peer settle delay %s", d)
		}
		if d := r.payee().settleDelay(); d != 2500*time.Millisecond {
			t.Fatalf("payee's settle delay %s", d)
		}
		for n := uint64(1); n <= 3; n++ {
			r.period(n, 2_000_000, 10_000)
		}
		if pi := r.payer.Info(); pi.Reconciled < 2 {
			t.Fatalf("payer reconciled through %d", pi.Reconciled)
		}
	})
}
