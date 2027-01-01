package station

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/summary"
)

// source is what a station's meter reads over HTTP: it keeps every record,
// and hands over at most page of them a read.
type source struct {
	mu   sync.Mutex
	recs []any
	page int
	down bool
	hang chan struct{} // reads wait for it
}

func (s *source) add(r any) {
	s.mu.Lock()
	s.recs = append(s.recs, r)
	s.mu.Unlock()
}

func (s *source) set(f func()) { s.mu.Lock(); f(); s.mu.Unlock() }

func (s *source) ServeHTTP(w http.ResponseWriter, q *http.Request) {
	s.mu.Lock()
	hang := s.hang
	s.mu.Unlock()
	if hang != nil {
		select {
		case <-hang:
		case <-q.Context().Done():
			return
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.down {
		http.Error(w, "down", http.StatusServiceUnavailable)
		return
	}
	since, _ := strconv.Atoi(q.URL.Query().Get("since"))
	from := min(since, len(s.recs))
	to := min(from+s.page, len(s.recs))
	if q.URL.Path == meter.TapPath {
		_ = json.NewEncoder(w).Encode(map[string]any{"epoch": 1, "cursor": to, "records": append([]any{}, s.recs[from:to]...)})
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"generation": 1, "cursor": to, "usage": append([]any{}, s.recs[from:to]...)})
}

// catchRig is a prepaid channel whose two meters read a source each, at a
// constant use a period.
type catchRig struct {
	*rig
	payeeSrc, payerSrc *source
	payeeURL, payerURL string
	pq, pp             *Poller
	n                  uint64 // periods metered
	use                uint64
	lossBp             uint64 // of each period, missed by the payer's meter
	off                bool   // the payee is down
	payerOff           bool
}

func newCatchRig(t *testing.T, use uint64) *catchRig {
	t.Helper()
	return newCatchRigWith(t, use, 1)
}

func newCatchRigWith(t *testing.T, use, lookahead uint64) *catchRig {
	t.Helper()
	r := &catchRig{rig: newRig(t, func(c *contract.Contract) {
		c.Settlement.LookaheadPeriods = lookahead
		c.Enforcement.LapseAction = contract.LapseDrop
	}), use: use, payeeSrc: &source{page: 1000}, payerSrc: &source{page: 1000}}
	for src, url := range map[*source]*string{r.payeeSrc: &r.payeeURL, r.payerSrc: &r.payerURL} {
		srv := httptest.NewServer(src)
		t.Cleanup(srv.Close)
		*url = srv.URL + "/v1/usage/tee"
	}
	r.start()
	r.pq, r.pp = r.poller(r.payeeURL), r.poller(r.payerURL)
	return r
}

func (r *catchRig) poller(url string) *Poller {
	r.t.Helper()
	tee, err := meter.NewUsageTee(meter.UsageTeeConfig{UsageRecordConfig: meter.UsageRecordConfig{Contract: r.payer.Contract()}, URL: url, Now: r.clock.Now})
	if err != nil {
		r.t.Fatal(err)
	}
	return NewPoller(tee)
}

// tick passes d and runs both daemons' pass once. A period that ends has its
// record at once.
func (r *catchRig) tick(d time.Duration) {
	r.t.Helper()
	r.clock.Set(r.clock.Now().Add(d))
	for {
		_, end, _ := summary.PeriodBounds(r.c, r.n+1)
		if r.clock.Now().Before(end) {
			break
		}
		r.n++
		c, counted := r.payer.Contract(), r.use-r.use*r.lossBp/10_000
		r.payeeSrc.add(shaped(c, r.n, r.use, r.n*r.use, 0, true, c.ChannelID))
		r.payerSrc.add(shaped(c, r.n, counted, r.n*counted, 0, true, c.ChannelID))
	}
	r.pass()
}

// answer runs one FeedStation whose first answer is in.
func answer(r *rig, p *Poller, st *Station) {
	for p.read = false; ; {
		if err := p.FeedStation(r.ctx, st); err != nil || p.read {
			return
		}
	}
}

func (r *catchRig) pass() {
	r.t.Helper()
	if !r.off {
		answer(r.rig, r.pq, r.payee())
		r.sv.Step(r.ctx)
		r.settle()
	}
	if !r.payerOff {
		answer(r.rig, r.pp, r.payer)
		r.payer.Step(r.ctx)
		r.settle()
	}
}

// settle waits for the link, when there is one.
func (r *catchRig) settle() {
	if !r.off && !r.payerOff {
		r.quiesce()
	}
}

// run passes d in steps of 2 s (the outages in steps of a quarter period)
// and checks each.
func (r *catchRig) run(d, step time.Duration, check func()) {
	r.t.Helper()
	for end := r.clock.Now().Add(d); r.clock.Now().Before(end); {
		r.tick(step)
		if check != nil {
			check()
		}
	}
}

func (r *catchRig) kill() {
	r.link.Close()
	r.sv.Close()
	r.off = true
}

// back starts the payee again and connects the payer, if it is up.
func (r *catchRig) back() {
	r.t.Helper()
	var err error
	if r.sv, err = NewServer(r.ctx, r.qcfg, filepath.Join(r.dir, "payee")); err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(r.sv.Close)
	if err := r.sv.Listen("127.0.0.1:0"); err != nil {
		r.t.Fatal(err)
	}
	r.off, r.pq = false, r.poller(r.payeeURL)
	if !r.payerOff {
		r.connect()
	}
}

func (r *catchRig) connect() {
	r.t.Helper()
	var err error
	if r.link, err = r.payer.Connect(r.ctx, r.sv.Addr()); err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(r.link.Close)
}

// honest fails when the payer, which pays for everything, is cut off, held
// to a wrong count or asked for more lookahead than one period's use.
func (r *catchRig) honest() {
	r.t.Helper()
	q := r.payee()
	if a, why := r.feedAction(); a != enforce.ActionFunded {
		r.t.Fatalf("%s: gate %s (%s): %+v", r.clock.Now().Format(time.TimeOnly), a, why, q.Info().Gate.Inputs)
	}
	for _, st := range []*Station{q, r.payer} {
		if countEvents(st, "flagged", "") != 0 || countEvents(st, "dispute", "") != 0 {
			r.t.Fatalf("flagged: %+v", st.Events())
		}
	}
	if la := q.Info().Gate.Inputs.LookaheadSat; la > r.sat(1) {
		r.t.Fatalf("lookahead %d, want at most %d", la, r.sat(1))
	}
}

// sat is what n periods cost.
func (r *catchRig) sat(n uint64) uint64 { return n * r.use / 1000 }

// exact checks that every period is reconciled, at exactly what was used.
func (r *catchRig) exact() {
	r.t.Helper()
	for _, st := range []*Station{r.payee(), r.payer} {
		st.mu.Lock()
		last, floor := st.rec.Last(), uint64(0)
		if lat := st.rec.Latest(); lat != nil {
			floor, _ = st.rateLocked(lat)
		}
		st.mu.Unlock()
		if last != r.n || floor != r.sat(r.n) {
			r.t.Fatalf("%s: reconciled through %d, floor %d; want %d, %d", st.role, last, floor, r.n, r.sat(r.n))
		}
	}
}

const tickEvery = 5 * time.Second

// TestPayeeComesBack: a payee that was down for some periods, its meter
// source handing the records over a few a read, closes none of them before
// its meter has read them, and cuts nobody off.
func TestPayeeComesBack(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		use    uint64
		out    int // periods down
		page   int
		again  bool // killed once more in the middle of the catch-up
		bounds int  // periods closed a step; 0 the default
	}{
		"4 periods":                       {2_400_000, 4, 1, false, 0},
		"4 periods, restarted in between": {2_400_000, 4, 1, true, 1},
		"70 periods":                      {100_000, 70, 7, false, 0},
		"70 periods, restarted":           {100_000, 70, 7, true, 0},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newCatchRig(t, tc.use)
			r.qcfg.Policy.CatchUpPeriods = tc.bounds
			r.run(4*r.c.Period()+30*time.Second, tickEvery, r.honest)
			r.kill()
			r.payeeSrc.set(func() { r.payeeSrc.page = tc.page })
			r.run(time.Duration(tc.out)*r.c.Period(), r.c.Period()/4, nil)
			r.back()
			r.pass()
			r.honest()
			if tc.again {
				r.kill()
				r.back()
				r.pass()
				r.honest()
			}
			r.run(4*r.c.Period(), tickEvery, r.honest)
			r.exact()
		})
	}
}

// TestPayeeComesBackToASlowMeter: the meter's first answer comes after the
// payee's first steps. Nothing is closed before it.
func TestPayeeComesBackToASlowMeter(t *testing.T) {
	t.Parallel()
	r := newCatchRig(t, 2_400_000)
	r.run(4*r.c.Period()+30*time.Second, tickEvery, r.honest)
	r.kill()
	r.run(4*r.c.Period(), r.c.Period()/4, nil)
	hang := make(chan struct{})
	r.payeeSrc.set(func() { r.payeeSrc.hang = hang })
	r.back()
	for i := 0; i < 3; i++ {
		_ = r.pq.FeedStation(r.ctx, r.payee())
		r.sv.Step(r.ctx)
		r.settle()
		r.clock.Set(r.clock.Now().Add(2 * time.Second))
		if n := r.payee().m.Closed(); n != 4 {
			t.Fatalf("closed through %d with no answer", n)
		}
		r.honest()
	}
	close(hang)
	r.pass()
	r.honest()
	r.run(3*r.c.Period(), tickEvery, r.honest)
	r.exact()
}

// heldMeter has read its source, and moved its position, before it hands the
// readings over: that waits for hang. It notes when its position is asked for
// meanwhile.
type heldMeter struct {
	meter.Adapter
	hang chan struct{}
	mu   sync.Mutex // the adapter's position
	out  bool
	read int // polls that have read and wait
	both int // positions asked for meanwhile
}

func (h *heldMeter) Poll(ctx context.Context) ([]meter.Reading, error) {
	h.mu.Lock()
	rs, err := h.Adapter.Poll(ctx)
	h.out = true
	h.read++
	h.mu.Unlock()
	<-h.hang
	h.mu.Lock()
	h.out = false
	h.mu.Unlock()
	return rs, err
}

func (h *heldMeter) Position() (meter.Position, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.out {
		h.both++
	}
	return h.Adapter.(meter.Positioned).Position()
}

func (h *heldMeter) counts() (read, both int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.read, h.both
}

// TestPositionComesWithTheReadings: no period closes on a position whose
// readings the station does not have yet, and nobody asks a meter for it
// while a poll is out.
func TestPositionComesWithTheReadings(t *testing.T) {
	t.Parallel()
	r := newCatchRig(t, 2_400_000)
	r.run(4*r.c.Period()+30*time.Second, tickEvery, r.honest)
	r.kill()
	r.run(4*r.c.Period(), r.c.Period()/4, nil)
	r.back()
	h := &heldMeter{Adapter: r.pq.a, hang: make(chan struct{})}
	r.pq = NewPoller(h)
	feeds := 0
	for read := 0; read == 0 || feeds < 3; feeds++ {
		if err := r.pq.FeedStation(r.ctx, r.payee()); err != nil {
			t.Fatal(err)
		}
		read, _ = h.counts()
		r.sv.Step(r.ctx)
		r.settle()
		q := r.payee()
		q.mu.Lock()
		at, closed := q.meterAt, q.m.Closed()
		q.mu.Unlock()
		if !at.all.IsZero() || !at.through.IsZero() || closed != 4 {
			t.Fatalf("closed through %d, position %v %v, with no reading handed over", closed, at.all, at.through)
		}
	}
	if _, both := h.counts(); both != 0 {
		t.Fatalf("asked for its position %d times with a poll out", both)
	}
	close(h.hang)
	r.pass()
	r.honest()
	r.run(2*r.c.Period(), tickEvery, r.honest)
	r.exact()
}

// TestPayeeBacklogEnds: what a payee reports late is not held against a payer
// that is not there either, or does not sign, for SilentHold and no longer.
func TestPayeeBacklogEnds(t *testing.T) {
	t.Parallel()
	r := newCatchRig(t, 2_400_000)
	r.run(4*r.c.Period()+30*time.Second, tickEvery, r.honest)
	r.kill()
	r.payerOff = true
	r.run(4*r.c.Period(), r.c.Period()/4, nil)
	r.back()
	r.pass()
	r.honest()
	for left := SilentHold(r.c); left > tickEvery; left -= tickEvery {
		r.tick(tickEvery)
		if a, why := r.feedAction(); a != enforce.ActionFunded {
			t.Fatalf("%s of the hold left: gate %s (%s)", left, a, why)
		}
	}
	r.tick(2 * tickEvery)
	r.tick(tickEvery)
	if a, why := r.feedAction(); a != enforce.ActionDropped || why != enforce.ReasonLapse {
		t.Fatalf("after the hold: gate %s (%s)", a, why)
	}
	// Lapsed, it gains nothing by another restart.
	r.sv.Close()
	r.back()
	r.pass()
	if a, why := r.feedAction(); a != enforce.ActionDropped {
		t.Fatalf("restarted: gate %s (%s)", a, why)
	}
	// Once the payer is back and signs, all is as before.
	r.payerOff = false
	r.connect()
	r.run(r.c.Period(), tickEvery, nil)
	r.run(2*r.c.Period(), tickEvery, r.honest)
	r.exact()
}

// TestMeterOutage: a meter that cannot be read for less than SilentHold holds
// its periods open. One that stays away does not for longer, and the records
// that come after all raise no lookahead and cut nobody off.
func TestMeterOutage(t *testing.T) {
	t.Parallel()
	for name, long := range map[string]bool{"short": false, "long": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newCatchRig(t, 2_400_000)
			r.run(2*r.c.Period()+30*time.Second, tickEvery, r.honest)
			r.payeeSrc.set(func() { r.payeeSrc.down = true })
			out := SilentHold(r.c) - 10*time.Second
			if long {
				out = 2 * SilentHold(r.c)
			}
			r.run(out, tickEvery, nil)
			if closed := r.payee().m.Closed(); (closed > 2) != long {
				t.Fatalf("closed through %d", closed)
			}
			r.payeeSrc.set(func() { r.payeeSrc.down = false })
			r.pass()
			check := r.honest
			if long {
				check = func() {
					if a, why := r.feedAction(); a != enforce.ActionFunded {
						t.Fatalf("gate %s (%s): %+v", a, why, r.payee().Info().Gate.Inputs)
					}
					if la := r.payee().Info().Gate.Inputs.LookaheadSat; la > r.sat(1) {
						t.Fatalf("lookahead %d", la)
					}
				}
			}
			r.run(5*r.c.Period(), tickEvery, check)
			r.exact()
		})
	}
}

// TestLongMeterOutage: after 8 periods with no meter, far past SilentHold, an
// honest payer is served as soon as the meter is back, and through the
// periods in which the backlog is settled, whether the two meters agree or
// one misses a little of every period.
func TestLongMeterOutage(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ lossBp, lookahead uint64 }{"no loss": {0, 1}, "50 bp": {50, 1}, "50 bp, lookahead 3": {50, 3}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newCatchRigWith(t, 2_000_000, tc.lookahead)
			r.lossBp = tc.lossBp
			funded := func() {
				if a, why := r.feedAction(); a != enforce.ActionFunded {
					t.Fatalf("%s: gate %s (%s): %+v", r.clock.Now().Format(time.TimeOnly), a, why, r.payee().Info().Gate.Inputs)
				}
			}
			r.run(3*r.c.Period()+30*time.Second, tickEvery, funded)
			r.payeeSrc.set(func() { r.payeeSrc.down = true })
			r.run(8*r.c.Period(), tickEvery, func() {
				if a, _ := r.feedAction(); a == enforce.ActionDropped {
					t.Fatal("dropped in the outage")
				}
			})
			r.payeeSrc.set(func() { r.payeeSrc.down = false })
			r.pass()
			funded()
			r.run(8*r.c.Period(), tickEvery, funded)
		})
	}
}

// TestPayerComesBack: the same for a payer that was down: it reports every
// period as its meter has it.
func TestPayerComesBack(t *testing.T) {
	t.Parallel()
	for _, out := range []int{4, 70} {
		t.Run(strconv.Itoa(out), func(t *testing.T) {
			t.Parallel()
			r := newCatchRig(t, 100_000)
			r.run(4*r.c.Period()+30*time.Second, tickEvery, r.honest)
			r.link.Close()
			r.payerOff = true
			r.payerSrc.set(func() { r.payerSrc.page = 1 + out/10 })
			r.run(time.Duration(out)*r.c.Period(), r.c.Period()/4, nil)
			var err error
			if r.payer, err = Restore(r.ctx, r.pcfg); err != nil {
				t.Fatal(err)
			}
			r.payerOff, r.pp = false, r.poller(r.payerURL)
			r.connect()
			r.pass()
			r.run(3*r.c.Period(), tickEvery, nil)
			r.honest()
			r.exact()
		})
	}
}

// TestNetComesBack: the same on a net-settle link, both halves of one station
// down at once. What the two bill each other is exact, and nothing is flagged.
func TestNetComesBack(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	srcs := [2]*source{{page: 1000}, {page: 1000}}
	halves := [2]*netHalf{l.ab, l.ba}
	use := [2]uint64{900_000, 300_000}
	var urls [2]string
	for i, src := range srcs {
		srv := httptest.NewServer(src)
		t.Cleanup(srv.Close)
		urls[i] = srv.URL
	}
	poller := func(i int) *Poller {
		tap, err := meter.NewBgwTapHTTP(meter.BgwTapConfig{Contract: halves[i].c, URL: urls[i]})
		if err != nil {
			t.Fatal(err)
		}
		return NewPoller(tap)
	}
	var paid, pays [2]*Poller
	for i := range halves {
		paid[i], pays[i] = poller(i), poller(i)
	}
	n := uint64(0)
	tick := func(d time.Duration, up bool) {
		t.Helper()
		l.clock.Set(l.clock.Now().Add(d))
		for {
			start, end, _ := summary.PeriodBounds(l.ab.c, n+1)
			if l.clock.Now().Before(end) {
				break
			}
			n++
			for i, src := range srcs {
				rd := netReading(halves[i].c, n, n*use[i], use[i])
				src.add(map[string]any{"seq": n, "period_start": start.Format(time.RFC3339), "period_end": end.Format(time.RFC3339),
					"leaves": []json.RawMessage{rd.Leaves[0].Leaf.Encode()}})
			}
		}
		if !up {
			return
		}
		rg := &rig{ctx: l.ctx}
		for i, h := range halves {
			answer(rg, paid[i], h.payee(t))
			answer(rg, pays[i], h.payer)
		}
		l.step()
	}
	check := func() {
		t.Helper()
		for i, h := range halves {
			q := h.payee(t)
			if g := q.Info().Gate; g.Action != enforce.ActionFunded {
				t.Fatalf("half %d: gate %s (%s)", i, g.Action, g.Reason)
			}
			for _, st := range []*Station{q, h.payer} {
				if countEvents(st, "flagged", "") != 0 || countEvents(st, "late_record", "") != 0 || countEvents(st, "net_short", "") != 0 {
					t.Fatalf("half %d: %+v", i, st.Events())
				}
			}
		}
	}
	for i := 0; i < 12; i++ {
		tick(15*time.Second, true)
		check()
	}
	for i := 0; i < 20; i++ {
		tick(15*time.Second, false)
	}
	for i := range srcs {
		srcs[i].set(func() { srcs[i].page = 1 })
		halves[i].link.Close()
	}
	l.restartBoth()
	for i, h := range halves {
		paid[i], pays[i] = poller(i), poller(i)
		var err error
		if h.link, err = h.payer.Connect(l.ctx, h.sv.Addr()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(h.link.Close)
	}
	for i := 0; i < 20; i++ {
		tick(15*time.Second, true)
		check()
	}
	tick(3*time.Second, true) // the grace of the last one
	for i, h := range halves {
		for _, st := range []*Station{h.payee(t), h.payer} {
			st.mu.Lock()
			last, units := st.rec.Last(), st.m.ClosedUnits()
			st.mu.Unlock()
			if last != n || units["egress.bytes"] != n*use[i] {
				t.Fatalf("half %d %s: reconciled through %d of %d, %v", i, st.role, last, n, units)
			}
		}
	}
}
