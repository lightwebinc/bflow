package station

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/enforce"
)

// TestRev7SecondBlipAnswered: the payee's headers leave the paying block
// twice inside half a credit window (the payer's never move). The second
// NET_REFUSED follows an acknowledgment, so the payer answers it at once.
func TestRev7SecondBlipAnswered(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) {
		c.Enforcement.LapseAction = contract.LapseDrop
		c.Enforcement.StaleWindows = 1
		c.Enforcement.SettleBlocks = 2
	})
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	cw := enforce.TermsOf(l.ab.c).CreditWindow()
	noMining(l.stA.Pays)
	l.next(900_000, 300_000) // A owes B
	if _, err := l.chain.Mine(); err != nil {
		t.Fatal(err)
	}
	l.step()
	on := new(atomic.Bool)
	setChain(l.stB.Paid, func(c Chain) Chain { return forkView{Chain: c, on: on} })
	blip := func() {
		on.Store(true)
		if err := l.stB.Step(l.ctx); err != nil {
			t.Fatal(err)
		}
		on.Store(false)
		l.quiesce()
	}
	blip()
	l.step()
	va, vb := l.view(l.stA, 1), l.view(l.stB, 1)
	t.Logf("after blip 1: A %s acked %v, B %s (credit window %s)", va.State, va.Acked, vb.State, cw)
	if vb.State != netMined || !va.Acked {
		t.Fatalf("blip 1 did not recover")
	}
	blip()
	t0 := l.clock.Now()
	lapsedAt, back := time.Duration(-1), time.Duration(-1)
	for i := 0; i < 400 && back < 0; i++ {
		l.clock.Set(l.clock.Now().Add(cw / 64))
		l.mine(1)
		st := l.stB.Paid.Gate().Status()
		vb = l.view(l.stB, 1)
		if st.Action == enforce.ActionDropped && lapsedAt < 0 {
			lapsedAt = l.clock.Now().Sub(t0)
		}
		if vb.State != netAwait {
			back = l.clock.Now().Sub(t0)
		}
	}
	l.stA.Pays.mu.Lock()
	ign := l.stA.Pays.netRefusedIgnored
	l.stA.Pays.mu.Unlock()
	t.Logf("second blip: honest payer dropped after %s (%d blocks), proof held again after %s = %.2f credit windows; %d refusals ignored; gate now %+v",
		lapsedAt, int(lapsedAt/(cw/64)), back, float64(back)/float64(cw), ign, l.stB.Paid.Gate().Status().Action)
	if lapsedAt >= 0 {
		t.Errorf("an honest payer whose proof the payee had acknowledged was dropped for %s", back-lapsedAt)
	}
}
