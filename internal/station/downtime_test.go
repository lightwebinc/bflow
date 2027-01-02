package station

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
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
	closing            bool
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
	r.closeAtEnd()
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
	r.closeAtEnd()
}

// closeAtEnd is netLink.closeAtEnd.
func (r *catchRig) closeAtEnd() {
	if r.closing {
		return
	}
	r.closing = true
	r.t.Cleanup(func() {
		r.link.Close()
		r.sv.Close()
	})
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
	r.run(3*r.c.Period(), tickEvery, nil)
	if n := r.backlogs(); n != 1 {
		t.Fatalf("backlog logged %d times: %v", n, r.payee().Events())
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

func (r *catchRig) backlogs() (n int) {
	for _, e := range r.payee().Events() {
		if e.Kind == "backlog" {
			n++
		}
	}
	return n
}

// TestCoveredBacklogIsQuiet: late use that the payer's last commitment covers
// is no backlog, however long the payer has no need to sign again.
func TestCoveredBacklogIsQuiet(t *testing.T) {
	t.Parallel()
	r := newCatchRig(t, 100_000)
	r.run(4*r.c.Period()+30*time.Second, tickEvery, r.honest)
	r.kill()
	r.payerOff = true
	r.run(4*r.c.Period(), r.c.Period()/4, nil)
	r.back()
	r.run(SilentHold(r.c)+2*r.c.Period(), tickEvery, r.honest)
	q := r.payee()
	q.mu.Lock()
	used := q.snap.LateUsed
	q.mu.Unlock()
	if used <= SilentHold(r.c) {
		t.Fatalf("the hold of %s did not end: %s used", SilentHold(r.c), used)
	}
	if n := r.backlogs(); n != 0 {
		t.Fatalf("backlog logged %d times: %v", n, q.Events())
	}
}

// TestUnsignedServiceIsBounded: a payer that has stopped signing gets one
// hold more than without a restart, however often the payee starts again.
func TestUnsignedServiceIsBounded(t *testing.T) {
	t.Parallel()
	const long = 15
	served := func(t *testing.T, every int) time.Duration {
		r := newCatchRig(t, 2_400_000)
		r.run(4*r.c.Period()+30*time.Second, tickEvery, r.honest)
		r.link.Close()
		r.payerOff = true
		funded := time.Duration(0)
		for i := 1; time.Duration(i)*tickEvery <= long*r.c.Period(); i++ {
			r.tick(tickEvery)
			if a, _ := r.feedAction(); a == enforce.ActionFunded {
				funded += tickEvery
			}
			if every > 0 && i%every == 0 {
				r.sv.Close()
				r.back()
				if every > 1 {
					r.pass()
				}
			}
		}
		if a, _ := r.feedAction(); a == enforce.ActionFunded {
			t.Fatalf("funded after %d periods", long)
		}
		return funded
	}
	var never time.Duration
	t.Run("never", func(t *testing.T) { never = served(t, 0) })
	// Ticks of 5 s: 1 is a process that steps once.
	for _, every := range []int{1, 2, 6, 12, 20, 60} {
		t.Run((time.Duration(every) * tickEvery).String(), func(t *testing.T) {
			if every == 1 {
				sizeTest(t) // 180 restarts
			}
			t.Parallel()
			hold := SilentHold(newRig(t, nil).c)
			if got := served(t, every); got > never+hold+2*tickEvery {
				t.Fatalf("served %s unsigned, %s with no restart, the hold is %s", got, never, hold)
			}
		})
	}
}

// TestHoldSkipsDowntime: the payee's time down uses up nothing of the hold
// of a payer that could not answer yet.
func TestHoldSkipsDowntime(t *testing.T) {
	t.Parallel()
	r := newCatchRig(t, 2_400_000)
	r.run(4*r.c.Period()+30*time.Second, tickEvery, r.honest)
	r.kill()
	r.payerOff = true
	r.run(4*r.c.Period(), r.c.Period()/4, nil)
	r.back()
	r.run(SilentHold(r.c)/4, tickEvery, r.honest)
	r.sv.Close()
	r.off = true
	r.run(3*SilentHold(r.c), r.c.Period()/4, nil)
	r.back()
	r.pass()
	r.run(SilentHold(r.c)/4, tickEvery, r.honest)
	r.payerOff = false
	r.connect()
	r.run(3*r.c.Period(), tickEvery, r.honest)
	r.exact()
	q := r.payee()
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.snap.LateUsed != 0 {
		t.Fatalf("%s of the hold still used after a commitment", q.snap.LateUsed)
	}
}

// TestOnePageAPassIsNoSilence: a meter that answers each pass once, and then
// fails, is not silent.
func TestOnePageAPassIsNoSilence(t *testing.T) {
	t.Parallel()
	r := newCatchRig(t, 2_400_000)
	o := &onePage{Adapter: r.pq.a}
	r.pq = NewPoller(o)
	for from := r.clock.Now(); r.clock.Now().Sub(from) < 3*SilentHold(r.c); {
		r.payeeSrc.add(shaped(r.c, 1, 1, 1, 0, true, "other")) // never the last page
		o.left = 1
		r.tick(tickEvery)
		if a, why := r.feedAction(); a != enforce.ActionFunded {
			t.Fatalf("gate %s (%s)", a, why)
		}
	}
}

// restless is a meter that always has more, of others, whose ends go to and
// fro (or back).
type restless struct {
	from time.Time
	back bool
	n    int
}

func (m *restless) Poll(context.Context) ([]meter.Reading, error) {
	m.n++
	if m.n%2 == 0 {
		return nil, errNoAnswer // ends the feed: one page a pass
	}
	return nil, nil
}

func (m *restless) Position() (meter.Position, bool) {
	at := m.from.Add(-time.Duration(m.n/2%2) * time.Minute)
	if m.back {
		at = m.from.Add(-time.Duration(m.n) * time.Second)
	}
	return meter.Position{Through: at}, true
}

// TestRestlessMeter: a position that goes to and fro, or back, is no progress:
// the periods close.
func TestRestlessMeter(t *testing.T) {
	t.Parallel()
	for name, back := range map[string]bool{"to and fro": false, "back": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newCatchRig(t, 2_400_000)
			r.run(4*r.c.Period()+30*time.Second, tickEvery, r.honest)
			r.pq = NewPoller(&restless{from: r.clock.Now().Add(-r.c.Period()), back: back})
			r.run(10*r.c.Period(), tickEvery, nil)
			if got := r.payee().m.Closed(); got < 13 {
				t.Fatalf("closed through %d of 14", got)
			}
		})
	}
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

// answerAll runs FeedStation until an answer had nothing new.
func answerAll(ctx context.Context, p *Poller, st *Station) {
	for p.read, p.pos = false, (meter.Position{}); !p.read || !p.pos.All; {
		if err := p.FeedStation(ctx, st); err != nil {
			return
		}
	}
}

// onePage lets an adapter read one page for each feedPage, and then does not
// answer.
type onePage struct {
	meter.Adapter
	left int
}

func (o *onePage) Poll(ctx context.Context) ([]meter.Reading, error) {
	if o.left == 0 {
		return nil, errNoAnswer
	}
	o.left--
	return o.Adapter.Poll(ctx)
}

func (o *onePage) Position() (meter.Position, bool) { return o.Adapter.(meter.Positioned).Position() }

// feedPage feeds st the next page of p, a Poller of a onePage, however long
// the answer takes.
func feedPage(ctx context.Context, p *Poller, st *Station) {
	o := p.a.(*onePage)
	for o.left = 1; p.out != nil || o.left > 0; {
		_ = p.FeedStation(ctx, st) // no answer, past the page
	}
}

// pacedMeter hands over the first let of its readings, one a poll, and then
// does not answer. With all of them out it answers that it has no more.
// One that creeps answers in between too, with a record of somebody else that
// is a second newer each time.
type pacedMeter struct {
	rs     []meter.Reading
	n, let int
	all    bool
	creep  time.Time
	crept  bool // the next poll does
	// pages of others to read first, one for each step, up to the present.
	pages, read int
}

// step lets the next page, or creep, out; now is the time.
func (p *pacedMeter) step(start, now time.Time) {
	if p.pages == 0 {
		p.crept = !p.creep.IsZero()
		return
	}
	if p.read++; p.read > p.pages {
		p.let, p.creep = 1<<20, time.Time{}
		return
	}
	p.creep, p.crept = start.Add(now.Sub(start)*time.Duration(p.read)/time.Duration(p.pages+1)), true
}

func (p *pacedMeter) Poll(context.Context) ([]meter.Reading, error) {
	p.all = p.n == len(p.rs)
	switch {
	case p.all:
		return nil, nil
	case p.n == p.let && p.crept:
		p.crept = false
		p.creep = p.creep.Add(time.Second)
		return nil, nil
	case p.n == p.let:
		return nil, errNoAnswer
	}
	p.n++
	return p.rs[p.n-1 : p.n], nil
}

func (p *pacedMeter) Position() (meter.Position, bool) {
	if p.all || p.n == 0 {
		return meter.Position{All: p.all, Through: p.creep}, true
	}
	return meter.Position{Through: p.rs[p.n-1].PeriodEnd}, true
}

// TestMeterHoldIsBounded: a meter that creeps on is waited for no longer than
// its first lag and one hold, whatever its pace, and never longer than
// maxWaitHolds, and restarts do not begin the wait again. One that catches up
// is not given up.
func TestMeterHoldIsBounded(t *testing.T) {
	t.Parallel()
	const hold, lag, step = 2 * time.Minute, 10 * time.Minute, 5 * time.Second
	start, _ := time.Parse(time.RFC3339, "2026-09-28T00:00:00Z")
	for name, tc := range map[string]struct {
		lag    time.Duration
		pace   time.Duration // how far it gets in each hold less a step
		starts time.Duration // the process starts again this often
		gaveUp bool
	}{
		"a second a hold":            {lag, time.Second, 0, true},
		"half the clock":             {lag, hold / 2, 0, true},
		"as the clock":               {lag, hold - step, 0, true},
		"just over":                  {lag, hold - step + time.Second, 0, false},
		"twice the clock":            {lag, 2 * hold, 0, false},
		"all in one piece":           {lag, lag, 0, false},
		"backwards":                  {lag, -time.Second, 0, true},
		"to and fro":                 {lag, 0, 0, true},
		"a second, restarts":         {lag, time.Second, 30 * time.Second, true},
		"to and fro, restarts":       {lag, 0, 60 * time.Second, true},
		"all at once, restarts":      {lag, lag, 60 * time.Second, false},
		"an old journal, just over":  {1000 * lag, hold, 0, true},
		"an old journal, real speed": {1000 * lag, 400 * lag, 0, false},
		"only the future":            {-lag, 0, 0, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var m meterAt
			var w *ownWait
			// It was away for lag, and the period ends as it comes back.
			end, through := start, start.Add(-tc.lag)
			for at := time.Duration(0); ; at += step {
				now := start.Add(at)
				if tc.starts > 0 && at%tc.starts == 0 {
					m = meterAt{}
				}
				answers := at%(hold-step) == 0 // just before the hold is over
				if answers && at > 0 {
					through = through.Add(tc.pace)
					if through.After(now) && tc.lag > 0 {
						through = now
					}
				}
				pos := meter.Position{Through: through}
				if tc.pace == 0 && at/(hold-step)%2 == 1 {
					pos.Through = through.Add(-time.Minute)
				}
				w = m.took(w, pollAt{answered: answers, asked: now, now: now, pos: pos, ended: end, hold: hold, period: time.Minute})
				if ok, gaveUp := m.past(end, end, false); ok || w == nil {
					if gaveUp != tc.gaveUp {
						t.Fatalf("after %s: gave up %v", at, gaveUp)
					}
					return
				}
				if at > min(max(tc.lag, 0), maxWaitHolds*hold)+hold {
					t.Fatalf("still waited for after %s: %+v", at, w)
				}
			}
		})
	}
}

// busyMeter reads a journal in order, 30 s of it a step. Every page holds a
// record of somebody else, so it never says that it has read everything. The
// records of a period come late after its end.
type busyMeter struct {
	rs   *[]meter.Reading // this channel's
	n    int
	at   time.Time
	late time.Duration
	now  func() time.Time
	out  bool
}

func (m *busyMeter) Poll(context.Context) ([]meter.Reading, error) {
	if m.out = !m.out; !m.out {
		return nil, errNoAnswer // one page a step
	}
	m.at = m.at.Add(30 * time.Second)
	if top := m.now().Add(-m.late).Truncate(time.Minute); m.at.After(top) {
		m.at = top
	}
	from := m.n
	for m.n < len(*m.rs) && !(*m.rs)[m.n].PeriodEnd.After(m.at) {
		m.n++
	}
	return slices.Clone((*m.rs)[from:m.n]), nil
}

func (m *busyMeter) Position() (meter.Position, bool) {
	return meter.Position{Through: m.at.Truncate(time.Minute)}, true
}

// TestIdleOnABusyMeter: a channel idles for 30 periods while its meter reads
// only records of others, each some time after its period's end. That uses up
// nothing of the wait for the meter: when the channel is used again no record
// comes too late, and after an outage of the payee its honest payer is not
// cut off.
func TestIdleOnABusyMeter(t *testing.T) {
	t.Parallel()
	for _, late := range []time.Duration{0, 5 * time.Second, 10 * time.Second, 20 * time.Second} {
		t.Run(late.String(), func(t *testing.T) {
			if late != 10*time.Second {
				sizeTest(t)
			}
			t.Parallel()
			r := newCatchRig(t, 300_000)
			var js []meter.Reading
			total := uint64(0)
			busy := func(at time.Time) {
				r.pq = NewPoller(&busyMeter{rs: &js, at: at, late: late, now: r.clock.Now})
			}
			run := func(periods int, used bool, check func()) {
				for range periods * int(time.Minute/tickEvery) {
					r.clock.Set(r.clock.Now().Add(tickEvery))
					for !r.clock.Now().Before(r.c.Start().Add(time.Duration(r.n+1) * time.Minute)) {
						r.n++
						if !used {
							continue
						}
						total += r.use
						r.payerSrc.add(shaped(r.c, r.n, r.use, total, 0, true, r.c.ChannelID))
						ps, pe, _ := summary.PeriodBounds(r.c, r.n)
						w := &meter.UsageWire{ConsumerID: subject, EdgeID: "lab-edge-1", Bytes: r.use, BytesTotal: total, Epoch: 1, RecordID: fmt.Sprint(r.n),
							PeriodStart: canon.FormatTime(ps), PeriodEnd: canon.FormatTime(pe), Classes: map[string]meter.ClassVolume{"tx": {Bytes: r.use}}}
						rd, ok, err := meter.UsageRecordConfig{Contract: r.payer.Contract(), EdgeID: "lab-edge-1"}.Map(w, 0)
						if err != nil || !ok {
							t.Fatal(ok, err)
						}
						js = append(js, rd)
					}
					r.pass()
					if check != nil {
						check()
					}
				}
			}
			steady := func() {
				r.honest()
				if q := r.payee(); q.meterAt.over || countEvents(q, "late_record", "") != 0 {
					t.Fatalf("%s: over %v, %d late records, wait %+v", r.clock.Now().Format(time.TimeOnly), q.meterAt.over, countEvents(q, "late_record", ""), q.snap.MeterWait)
				}
			}
			busy(r.c.Start())
			run(5, true, steady)
			run(30, false, steady)
			run(5, true, steady)
			r.kill()
			run(10, true, nil)
			r.back()
			busy(r.clock.Now().Add(-12 * time.Minute)) // the source's pages begin there
			run(30, true, r.honest)
			if got := r.payee().Info().Floor; got+2*r.use/1000 < total/1000 {
				t.Fatalf("reconciled %d of %d used", got, total/1000)
			}
		})
	}
}

// TestNetWaitOverRestarts: a station whose own meter is dead, slow or creeps
// starts again and again, and its peer does not pay, or is gone. The peer is
// cut off as soon as with a good meter and no restart, plus one hold.
func TestNetWaitOverRestarts(t *testing.T) {
	t.Parallel()
	served := func(t *testing.T, kind string, both, gone bool, every int) time.Duration {
		l := newNetLink(t, nil)
		l.next(900_000, 300_000)
		l.next(900_000, 300_000)
		l.step()
		l.noPaymentBlocks()
		halves, use, n := []*netHalf{l.ab, l.ba}, []uint64{900_000, 300_000}, uint64(2)
		src := [2]*pacedMeter{{let: 1 << 20}, {let: 1 << 20}}
		var ps [2]*Poller
		start := func() { // a new process reads its source from the start
			for i := range src {
				m := &pacedMeter{rs: src[i].rs, let: src[i].let}
				if kind != "good" && (both || i == 1) {
					m.let = 0
					switch kind {
					case "creeps":
						m.creep = l.ab.c.Start()
					case "slow":
						m.pages = 15
					}
				}
				src[i], ps[i] = m, NewPoller(m)
			}
		}
		start()
		if gone {
			l.ab.link.Close()
			l.ba.link.Close()
		}
		funded := time.Duration(0)
		for k := 1; k <= 20*12; k++ {
			l.clock.Set(l.clock.Now().Add(tickEvery))
			if _, end, _ := summary.PeriodBounds(l.ab.c, n+1); !l.clock.Now().Before(end) {
				n++
				if err := l.chain.MineEmpty(1); err != nil {
					t.Fatal(err)
				}
				for i, h := range halves {
					src[i].rs = append(src[i].rs, netReading(h.c, n, n*use[i], use[i]))
				}
				if !gone {
					_, _ = l.ab.payer.Ingest(src[0].rs[len(src[0].rs)-1])
					_, _ = l.ba.payee(t).Ingest(src[1].rs[len(src[1].rs)-1])
				}
			}
			for i, st := range []*Station{l.stB.Paid, l.stB.Pays} {
				src[i].step(l.ab.c.Start(), l.clock.Now())
				if kind == "good" || !both && i == 0 {
					answerAll(l.ctx, ps[i], st)
				} else {
					_ = ps[i].FeedStation(l.ctx, st)
				}
			}
			l.ab.sv.Step(l.ctx)
			l.ba.payer.Step(l.ctx)
			if !gone { // the peer reports, and its station never pays
				l.ab.payer.Step(l.ctx)
				l.ba.sv.Step(l.ctx)
				l.quiesce()
			}
			if err := l.stB.Step(l.ctx); err != nil {
				t.Fatal(err)
			}
			if !gone {
				l.quiesce()
			}
			if l.stB.Paid.Info().Gate.Action == enforce.ActionFunded {
				funded += tickEvery
			}
			if every > 0 && k%every == 0 {
				l.ab.link.Close()
				l.ba.link.Close()
				l.restartB()
				if !gone {
					l.connect()
				}
				start()
			}
		}
		for _, st := range []*Station{l.stB.Paid, l.stB.Pays} {
			if got := st.m.Closed(); got+2 < n {
				t.Errorf("%s closed through %d of %d", st.role, got, n)
			}
		}
		if both && !gone {
			return 0 // it counts nothing and the peer's summaries are in: nothing is owed
		}
		if l.stB.Paid.Info().Gate.Action == enforce.ActionFunded {
			t.Errorf("funded after 20 minutes")
		}
		return funded
	}
	base := map[bool]time.Duration{}
	t.Run("good", func(t *testing.T) {
		for _, gone := range []bool{false, true} {
			base[gone] = served(t, "good", false, gone, 0)
		}
	})
	// Under the race detector one row for each kind of meter, none of those
	// with 240 restarts: a row steps two stations through 20 minutes.
	raced := []string{"slow, both false, gone false, every 1m0s", "dead, both false, gone true, every 30s", "creeps, both true, gone true, every 1m0s"}
	for _, kind := range []string{"dead", "slow", "creeps"} {
		for _, both := range []bool{false, true} {
			for _, gone := range []bool{false, true} {
				for _, every := range []int{1, 6, 12} {
					name := fmt.Sprintf("%s, both %v, gone %v, every %s", kind, both, gone, time.Duration(every)*tickEvery)
					t.Run(name, func(t *testing.T) {
						if !slices.Contains(raced, name) {
							sizeTest(t)
						}
						t.Parallel()
						got := served(t, kind, both, gone, every)
						if limit := base[gone] + 2*time.Minute + 2*tickEvery; got > limit {
							t.Errorf("served %s unpaid; %s with a good meter", got, base[gone])
						}
					})
				}
			}
		}
	}
}

// TestCloseOverRestarts: a station closes alone after its peer is gone, with
// meters that are dead or creep, starting again each minute. It has waited
// for them long before the contract ends.
func TestCloseOverRestarts(t *testing.T) {
	t.Parallel()
	for _, creeps := range []bool{false, true} {
		t.Run(fmt.Sprintf("creeps %v", creeps), func(t *testing.T) {
			t.Parallel()
			l := newNetLink(t, endsAfter(20))
			l.next(900_000, 300_000)
			l.next(900_000, 300_000)
			l.ab.link.Close()
			l.ba.link.Close()
			l.clock.Set(l.ab.c.End().Add(-10 * time.Minute))
			if err := l.stB.Close(l.ctx, "gone"); err != nil {
				t.Fatal(err)
			}
			var ms [2]*pacedMeter
			var ps [2]*Poller
			for k := 0; l.clock.Now().Before(l.ab.c.End().Add(2 * tickEvery)); k++ {
				if k%12 == 0 {
					if k > 0 {
						l.restartB()
					}
					for i := range ms {
						ms[i] = &pacedMeter{rs: make([]meter.Reading, 1)}
						if creeps {
							ms[i].creep = l.ab.c.Start()
						}
						ps[i] = NewPoller(ms[i])
					}
					if err := l.chain.MineEmpty(1); err != nil {
						t.Fatal(err)
					}
				}
				l.clock.Set(l.clock.Now().Add(tickEvery))
				for i, st := range []*Station{l.stB.Paid, l.stB.Pays} {
					ms[i].step(l.ab.c.Start(), l.clock.Now())
					_ = ps[i].FeedStation(l.ctx, st)
				}
				l.ab.sv.Step(l.ctx)
				l.ba.payer.Step(l.ctx)
				if err := l.stB.Step(l.ctx); err != nil {
					t.Fatal(err)
				}
			}
			if !l.stB.Pays.Info().Closed || !l.stB.Paid.Info().Closed {
				t.Fatalf("open after the contract's end; closed through %d and %d", l.stB.Paid.m.Closed(), l.stB.Pays.m.Closed())
			}
		})
	}
}

// noPaymentBlocks ends the mining of a block for each payment.
func (l *netLink) noPaymentBlocks() {
	for _, st := range []*Station{l.stA.Pays, l.stA.Paid, l.stB.Pays, l.stB.Paid} {
		st.mu.Lock()
		st.cfg.Policy.MineOnBroadcast = false
		st.mu.Unlock()
	}
	for _, h := range []*netHalf{l.ab, l.ba} {
		h.pcfg.Policy.MineOnBroadcast, h.sv.cfg.Policy.MineOnBroadcast = false, false
	}
}

// restartB restores station B alone, its lanes down.
func (l *netLink) restartB() {
	l.t.Helper()
	l.ab.sv.Close()
	var err error
	if l.ab.sv, err = NewServer(l.ctx, l.ab.sv.cfg, filepath.Join(filepath.Dir(l.ab.pcfg.StatePath), "a-b-payee")); err != nil {
		l.t.Fatal(err)
	}
	l.closeAtEnd()
	if err := l.ab.sv.Listen("127.0.0.1:0"); err != nil {
		l.t.Fatal(err)
	}
	if l.ba.payer, err = Restore(l.ctx, l.ba.pcfg); err != nil {
		l.t.Fatal(err)
	}
	l.stB = Sovereign{Pays: l.ba.payer, Paid: l.ab.payee(l.t)}
}

// connect brings both lanes up.
func (l *netLink) connect() {
	l.t.Helper()
	for _, h := range []*netHalf{l.ab, l.ba} {
		var err error
		if h.link, err = h.payer.Connect(l.ctx, h.sv.Addr()); err != nil {
			l.t.Fatal(err)
		}
	}
	l.closeAtEnd()
}

// closeAtEnd closes what runs when the test ends. It is registered once, not
// for each start: the list would keep every station there was in memory.
func (l *netLink) closeAtEnd() {
	if l.closing {
		return
	}
	l.closing = true
	l.t.Cleanup(func() {
		l.ab.link.Close()
		l.ba.link.Close()
		l.ab.sv.Close()
	})
}

// TestNetMeterBehind: both stations of a net-settle link come back to five
// periods, and some meters do not answer while the chain passes the
// deadline. A station whose own meter it is does not hold that against its
// peer, also when it starts again meanwhile. It waits for SilentHold: then a
// meter that stays away throttles its gate (meter_silent), and one that creeps
// counts nothing, so that nothing is owed. A peer that does not report is late by the
// contract's blocks, as ever.
func TestNetMeterBehind(t *testing.T) {
	t.Parallel()
	const first, last = 3, 7
	for name, tc := range map[string]struct {
		paid, pays bool // of station B, held; else station A's both
		long       bool // for longer than SilentHold
		creeps     bool // the held ones
		restart    bool // both stations, in the middle of the wait
		all        bool // every meter, and none is held: each hands over one page a pass
		funded     bool // B's gate, all the time
	}{
		"own, the peer's use":             {paid: true, funded: true},
		"own, its own use":                {pays: true, funded: true},
		"own, both":                       {paid: true, pays: true, funded: true},
		"own, both, restarted":            {paid: true, pays: true, restart: true, funded: true},
		"own, both, creeping":             {paid: true, pays: true, creeps: true, funded: true},
		"own, both, for long":             {paid: true, pays: true, long: true},
		"own, both, creeping for long":    {paid: true, pays: true, long: true, creeps: true, funded: true},
		"own, both, restarted, then long": {paid: true, pays: true, long: true, restart: true},
		"all, a page a pass":              {all: true, funded: true},
		"the peer's, not ours":            {},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			l := newNetLink(t, nil)
			l.next(900_000, 300_000)
			l.next(900_000, 300_000)
			l.clock.Set(l.ab.c.Start().Add(last*l.ab.c.Period() + 5*time.Second))
			peer := !tc.paid && !tc.pays
			held := []bool{tc.paid || tc.all, tc.pays || tc.all, peer, peer}
			use := []uint64{900_000, 300_000, 300_000, 900_000}
			ms, ps := make([]*pacedMeter, len(held)), make([]*Poller, len(held))
			var sts []*Station
			back := func() {
				t.Helper()
				l.ab.link.Close()
				l.ba.link.Close()
				l.restartBoth()
				l.connect()
				sts = []*Station{l.stB.Paid, l.stB.Pays, l.stA.Paid, l.stA.Pays}
				for i := range ms {
					if ms[i] != nil {
						ps[i] = NewPoller(ms[i])
					}
				}
			}
			back()
			for i, st := range sts {
				ms[i] = &pacedMeter{let: last}
				if held[i] {
					ms[i].let = 0
					if tc.creeps {
						ms[i].creep = l.ab.c.Start()
					}
				}
				for n := uint64(first); n <= last; n++ {
					ms[i].rs = append(ms[i].rs, netReading(st.c, n, n*use[i], use[i]))
				}
				ps[i] = NewPoller(ms[i])
			}
			cut := false
			pass := func(d time.Duration) {
				t.Helper()
				l.clock.Set(l.clock.Now().Add(d))
				for i, st := range sts {
					if ms[i].let == last {
						answerAll(l.ctx, ps[i], st)
						continue
					}
					ms[i].crept = !ms[i].creep.IsZero()
					_ = ps[i].FeedStation(l.ctx, st) // held: no answer in the end
				}
				l.step()
				g := l.stB.Paid.Info().Gate
				cut = cut || g.Action != enforce.ActionFunded
				if cut && tc.funded {
					t.Fatalf("tip %d, closed through %d: gate %s (%s)", l.chain.Height(), l.stB.Paid.m.Closed(), g.Action, g.Reason)
				}
			}
			deadline := func() {
				t.Helper()
				if err := l.chain.MineEmpty(int(contract.SettleBlocksOf(l.ab.c) * (1 + contract.StaleWindowsOf(l.ab.c)))); err != nil {
					t.Fatal(err)
				}
				pass(time.Second)
			}
			d := time.Second
			if tc.long {
				d = SilentHold(l.ab.c) / 4
			}
			for i := 0; i < 3 && !tc.all; i++ {
				pass(d)
			}
			if tc.restart {
				// The chain passes the deadline once on either side of it.
				deadline()
				if cut {
					t.Fatal("cut off within the hold")
				}
				for i := 0; i < 3; i++ {
					back()
					pass(0)
				}
			}
			for i := 0; i < 6 && !tc.all; i++ {
				pass(d)
			}
			// The chain passes the deadline, and the meters come back. With
			// all of them reading, the payments alone take it past.
			if !tc.all {
				deadline()
			}
			if cut == tc.funded {
				t.Fatalf("at the deadline: cut off %v", cut)
			}
			// The wait for a meter of its own ends with the hold: the periods
			// close, and have their deadlines.
			for i, st := range sts[:2] {
				if !held[i] || tc.all {
					continue
				}
				if over := st.m.Closed() >= last; over != tc.long {
					t.Fatalf("%s closed through %d", st.role, st.m.Closed())
				}
			}
			for n := 0; n <= last-first; n++ {
				for i := range ms {
					if held[i] {
						ms[i].let, ms[i].creep = n+1, time.Time{}
					}
				}
				pass(time.Second)
			}
			for i := 0; i < 20; i++ {
				pass(2 * time.Second)
			}
			if g := l.stB.Paid.Info().Gate; g.Action != enforce.ActionFunded {
				t.Fatalf("in the end: gate %s (%s)", g.Action, g.Reason)
			}
			for _, st := range sts {
				st.mu.Lock()
				got := st.rec.Last()
				st.mu.Unlock()
				if got < last || got > last && !tc.long {
					t.Fatalf("%s reconciled through %d", st.role, got)
				}
			}
		})
	}
}

// TestNetComesBack: the same on a net-settle link, both halves of one station
// down at once. What the two bill each other is exact, nothing is flagged and no
// gate moves, though each meter reads one page a pass. A block comes each
// minute of the test's clock, and none for a payment.
func TestNetComesBack(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	srcs := [2]*source{{page: 1000}, {page: 1000}}
	halves := [2]*netHalf{l.ab, l.ba}
	l.noPaymentBlocks()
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
		return NewPoller(&onePage{Adapter: tap})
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
			if err := l.chain.MineEmpty(1); err != nil {
				t.Fatal(err)
			}
			for i, src := range srcs {
				rd := netReading(halves[i].c, n, n*use[i], use[i])
				src.add(map[string]any{"seq": n, "period_start": start.Format(time.RFC3339), "period_end": end.Format(time.RFC3339),
					"leaves": []json.RawMessage{rd.Leaves[0].Leaf.Encode()}})
			}
		}
		if !up {
			return
		}
		for i, h := range halves {
			feedPage(l.ctx, paid[i], h.payee(t))
			feedPage(l.ctx, pays[i], h.payer)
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
