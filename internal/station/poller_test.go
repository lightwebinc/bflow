package station

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/internal/meter"
)

// slowMeter answers reading n at poll n, once gate lets it.
type slowMeter struct {
	gate  chan struct{}
	polls atomic.Int32
	out   atomic.Int32
}

func (m *slowMeter) Poll(ctx context.Context) ([]meter.Reading, error) {
	if m.out.Add(1) > 1 {
		return nil, errors.New("two polls at once")
	}
	defer m.out.Add(-1)
	n := m.polls.Add(1)
	select {
	case <-m.gate:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return []meter.Reading{{UnitsCum: uint64(n)}}, nil
}

// TestPollerSlowMeter: a meter that does not answer costs its caller one
// short wait, has one poll out, and loses no reading; one that answers in
// time is read in the same call.
func TestPollerSlowMeter(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := &slowMeter{gate: make(chan struct{})}
	p := NewPoller(m)
	var got []uint64
	feed := func() {
		if _, err := p.Feed(ctx, func(r meter.Reading) error { got = append(got, r.UnitsCum); return nil }); err != nil {
			t.Fatal(err)
		}
	}
	from := time.Now()
	for i := 0; i < 50; i++ {
		feed()
	}
	if took := time.Since(from); took > 10*meterWait || m.polls.Load() != 1 || len(got) != 0 {
		t.Fatalf("50 calls took %s, %d polls, read %v", took, m.polls.Load(), got)
	}
	// The poll is out (counted above), and takes longer than the wait by its
	// own clock, however late it was started.
	time.Sleep(2 * meterWait)
	close(m.gate)
	for end := time.Now().Add(20 * time.Second); len(got) == 0 && time.Now().Before(end); time.Sleep(time.Millisecond) {
		feed()
	}
	// The next poll is out as soon as a late answer was taken, not a call
	// later: a meter slower than the wait is read at every call.
	for end := time.Now().Add(20 * time.Second); m.polls.Load() != 2; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("%d polls after a late answer was taken, want 2", m.polls.Load())
		}
	}
	for len(got) < 3 && time.Since(from) < time.Minute {
		feed()
	}
	if len(got) < 3 || got[0] != 1 || got[1] != 2 || got[2] != 3 {
		t.Fatalf("read %v, want 1, 2, 3", got)
	}
	if n, err := NewPoller(nil).Feed(ctx, nil); n != 0 || err != nil {
		t.Fatal("no meter")
	}
}
