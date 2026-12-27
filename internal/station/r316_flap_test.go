package station

import (
	"net"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/internal/lane"
	"github.com/lightwebinc/bflow/internal/summary"
)

// TestFlappingLinkOverdue (R316): on a link that never stays up
// peerLagSlack, the payer finds the payee's summary overdue once the link
// has been up that long in all since it fell due, not only at the
// read-ahead bound.
func TestFlappingLinkOverdue(t *testing.T) {
	t.Parallel()
	o := newOCRig(t, 1, 10*time.Second)
	o.period(1, 2*mb, true)
	_, pe2, _ := summary.PeriodBounds(o.c, 2)
	s := o.payer
	due := pe2.Add(o.c.Period() + 20*time.Second)
	flap := func() *lane.Conn {
		a, b := net.Pipe()
		t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
		return lane.NewConn(a, lane.Limits{})
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// The link flaps: up 3 s, down 1 s, sampled each second.
	var c *lane.Conn
	for i := 0; i < 12; i++ {
		at := due.Add(time.Duration(i) * time.Second)
		o.clock.Set(at)
		switch i % 4 {
		case 0:
			c = flap()
			s.attachLocked(c)
		case 3:
			_ = c.Close()
			<-c.Done()
		}
		over := s.payeeOverdueLocked(2)
		// Each link adds 1 s at its second and third samples (the first
		// counts from its attach): 2 s by i 2, 4 s by i 6, 5 s at i 9.
		if want := i >= 9; over != want && i%4 != 3 {
			t.Fatalf("step %d: overdue %v, link up %v since due", i, over, s.linkUp-s.dueUp)
		}
		if i < 4 && over {
			t.Fatalf("step %d: overdue before the link was up %v", i, peerLagSlack)
		}
	}
}
