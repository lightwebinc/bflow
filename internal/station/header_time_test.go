package station

import (
	"context"
	"sync"
	"testing"
	"time"
)

// timedChain is a chain whose header source gives header times: each
// header carries the time at (a source that keeps feeding old headers
// keeps it old).
type timedChain struct {
	Chain
	mu sync.Mutex
	at time.Time
}

func (c *timedChain) set(t time.Time) {
	c.mu.Lock()
	c.at = t
	c.mu.Unlock()
}

func (c *timedChain) HeaderTime(context.Context, uint32) (time.Time, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.at, nil
}

func headerStaleOf(st *Station) time.Time {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.gate.HeaderStale()
}

// TestHeaderStaleByHeaderTime: with a header source that gives header
// times, header_stale_sec is measured from the newest header's time, as the
// protocol says: a source that keeps feeding old headers is stale although
// its tip moves, and a header of recent time lifts it.
func TestHeaderStaleByHeaderTime(t *testing.T) {
	t.Parallel()
	r := v5Rig(t, true, true)
	tc := &timedChain{Chain: r.client}
	tc.set(r.clock.Now())
	r.qcfg.Chain = tc
	r.start()
	r.period(1, 2_000_000, 9_990)
	q := r.payee()
	if !headerStaleOf(q).IsZero() {
		t.Fatal("stale at the start")
	}
	old := r.clock.Now().Add(-3 * time.Hour) // header_stale_sec is 2 h
	tc.set(old)
	if _, err := r.chain.Mine(); err != nil { // the tip moves; its header is old
		t.Fatal(err)
	}
	r.sv.Step(r.ctx)
	if got := headerStaleOf(q); !got.Equal(old.Add(2 * time.Hour)) {
		t.Fatalf("old headers on a moving tip: stale since %s, want %s", got, old.Add(2*time.Hour))
	}
	if !sawEvent(q, "header_stale", "carries the time") {
		t.Fatalf("no header_stale event naming the header time: %+v", q.Events())
	}
	tc.set(r.clock.Now())
	if _, err := r.chain.Mine(); err != nil {
		t.Fatal(err)
	}
	r.sv.Step(r.ctx)
	if got := headerStaleOf(q); !got.IsZero() {
		t.Fatalf("a recent header: stale since %s", got)
	}
}

// TestHeaderMovedAtSurvivesRestart: where the header source gives no times,
// the moment the tip last moved is kept in the state: a restart does not
// make headers that stopped look fresh.
func TestHeaderMovedAtSurvivesRestart(t *testing.T) {
	t.Parallel()
	r := v5Rig(t, true, true)
	r.start()
	r.period(1, 2_000_000, 9_990)
	q := r.payee()
	r.clock.Set(r.clock.Now().Add(30 * time.Minute))
	r.sv.Step(r.ctx) // reads the tip, and saves
	q.mu.Lock()
	moved, tip, path := q.hdr.movedAt, q.hdr.tip, q.cfg.StatePath
	q.mu.Unlock()
	r.link.Close()
	r.sv.Close()
	cfg := r.qcfg
	cfg.StatePath = path
	q, err := Restore(r.ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	q.mu.Lock()
	got, gotTip := q.hdr.movedAt, q.hdr.tip
	q.mu.Unlock()
	if gotTip != tip || !got.Equal(moved) {
		t.Fatalf("after restart: tip %d moved %s, want tip %d moved %s", gotTip, got, tip, moved)
	}
	r.clock.Set(moved.Add(2*time.Hour + time.Minute))
	q.Step(r.ctx)
	if got := headerStaleOf(q); !got.Equal(moved.Add(2 * time.Hour)) {
		t.Fatalf("headers stopped before the restart: stale since %s", got)
	}
}

// TestAgentIdleHeaderNotStale: a verify-only agent reads the header tip at
// every Follow, not only at its first and at commitments, so an idle
// channel does not look as if its headers stopped while the chain moves;
// headers that do stop are stale after header_stale_sec.
func TestAgentIdleHeaderNotStale(t *testing.T) {
	t.Parallel()
	r := v5Rig(t, true, true)
	r.start()
	r.period(1, 2_000_000, 9_990)
	ag := r.newTestAgent(stationTee{st: r.payee()})
	if err := ag.Follow(r.ctx); err != nil {
		t.Fatal(err)
	}
	stale := func() time.Time {
		ag.mu.Lock()
		defer ag.mu.Unlock()
		return ag.gate.HeaderStale()
	}
	start := r.clock.Now()
	// Three hours, no commitment: a block every 90 minutes.
	for i := 1; i <= 2; i++ {
		r.clock.Set(start.Add(time.Duration(i) * 90 * time.Minute))
		if _, err := r.chain.Mine(); err != nil {
			t.Fatal(err)
		}
		if err := ag.Follow(r.ctx); err != nil {
			t.Fatal(err)
		}
		if got := stale(); !got.IsZero() {
			t.Fatalf("idle %s with the chain moving: headers stale since %s", time.Duration(i)*90*time.Minute, got)
		}
	}
	// No block for more than header_stale_sec (2 h): stale.
	r.clock.Set(start.Add(3*time.Hour + 2*time.Hour + time.Minute))
	if err := ag.Follow(r.ctx); err != nil {
		t.Fatal(err)
	}
	if got := stale(); !got.Equal(start.Add(3*time.Hour + 2*time.Hour)) {
		t.Fatalf("no block for 2 h 1 min: stale since %s", got)
	}
}
