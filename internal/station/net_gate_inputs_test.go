package station

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/summary"
)

// TestNetUnratedPeriodThrottles: the payee cannot rate its own meter of the
// peer's use at a period's close (here it does not hold the schedule at
// that moment). Nothing else is wrong: both summaries are built and
// reconciled and the period nets to nothing, so no period is unpaid and no
// shortfall stands. The gate throttles all the same, because the funded
// predicate had nothing to compare for that period, and is funded again
// once a later period rates and reconciles.
func TestNetUnratedPeriodThrottles(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) { c.Enforcement.LapseAction = contract.LapseDrop })
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	q := l.stB.Paid // B meters A's use
	l.meterBoth(1, 500_000, 500_000)
	l.period = 1
	_, end, _ := summary.PeriodBounds(l.ab.c, 1)
	l.clock.Set(end.Add(3 * time.Second))
	q.mu.Lock()
	held := q.sched
	q.sched = map[string]*summary.Schedule{}
	q.mu.Unlock()
	l.ab.sv.Step(l.ctx) // closes period 1 on the payee: its own meter is not rated
	q.mu.Lock()
	q.sched = held
	unrated := q.snap.NetUnrated[1]
	_, own := q.snap.NetOwn[1]
	q.mu.Unlock()
	if !unrated || own {
		t.Fatalf("period 1 at its close: unrated %v, own meter kept %v", unrated, own)
	}
	l.step()
	if v := l.view(l.stB, 1); v.Payer != "none" || v.Sat != 0 {
		t.Fatalf("period 1: %+v", v)
	}
	q.mu.Lock()
	unrated, stale, lapse, short := q.snap.NetUnrated[1], q.snap.NetStale, q.snap.NetLapse, q.snap.NetShort
	q.mu.Unlock()
	if !unrated || !stale || lapse || short != nil {
		t.Fatalf("after period 1: unrated %v stale %v lapse %v short %v", unrated, stale, lapse, short)
	}
	if st := q.Gate().Status(); st.State != enforce.StateFunded || st.Action != enforce.ActionThrottled {
		t.Fatalf("an unrated period does not throttle: %+v", st)
	}
	if n := countEvents(q, "error", "cannot be rated"); n != 1 {
		t.Fatalf("%d unrated events", n)
	}
	// The other station rated its own meter: its gate is untouched.
	if st := l.stA.Paid.Gate().Status(); st.State != enforce.StateFunded || st.Action != enforce.ActionFunded {
		t.Fatalf("the other gate: %+v", st)
	}
	l.next(500_000, 500_000) // period 2 rates and reconciles
	q.mu.Lock()
	left, stale := len(q.snap.NetUnrated), q.snap.NetStale
	q.mu.Unlock()
	if left != 0 || stale {
		t.Fatalf("after period 2: %d unrated, stale %v", left, stale)
	}
	if st := q.Gate().Status(); st.State != enforce.StateFunded || st.Action != enforce.ActionFunded {
		t.Fatalf("a later rated period does not fund the gate again: %+v", st)
	}
}

// tipFails is a header view whose tip read fails while fail is above zero
// (each failure counts it down); roots are answered throughout.
type tipFails struct {
	Chain
	fail *atomic.Int32
}

func (v tipFails) CurrentHeight(ctx context.Context) (uint32, error) {
	if v.fail.Load() > 0 {
		v.fail.Add(-1)
		return 0, errors.New("header source: connection reset")
	}
	return v.Chain.CurrentHeight(ctx)
}

// TestNetConfirmNoTipChangesNothing: the block holding the peer's net
// transaction has left the payee's headers, and the payee's header source
// gives no tip at the step that would see it (the read fails once; its
// answers about roots do not). That step changes nothing: the period is
// not returned to awaiting with a deadline base of tip 0, which would lapse
// the gate at once. The next step, with a tip, returns it to awaiting from
// the current tip.
func TestNetConfirmNoTipChangesNothing(t *testing.T) {
	t.Parallel()
	const sb, sw = 2, 1
	l := newNetLink(t, func(c *contract.Contract) {
		c.Enforcement.LapseAction = contract.LapseDrop
		c.Enforcement.StaleWindows = sw
		c.Enforcement.SettleBlocks = sb
	})
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	noMining(l.stA.Pays)
	l.next(900_000, 300_000)
	if _, err := l.chain.Mine(); err != nil {
		t.Fatal(err)
	}
	l.step()
	va, vb := l.view(l.stA, 1), l.view(l.stB, 1)
	if va.State != netMined || vb.State != netMined {
		t.Fatalf("setup: A %+v B %+v", va, vb)
	}
	l.stB.Pays.mu.Lock()
	base := l.stB.Pays.snap.NetTips[1]
	l.stB.Pays.mu.Unlock()
	v := tipFails{fail: new(atomic.Int32)}
	setChain(l.stB.Paid, func(c Chain) Chain { v.Chain = c; return v })
	id, _ := chainhash.NewHashFromHex(va.Txid)
	if err := l.chain.Reorg(1); err != nil {
		t.Fatal(err)
	}
	if err := l.chain.Evict(*id); err != nil {
		t.Fatal(err)
	}
	if err := l.chain.MineEmpty(1); err != nil {
		t.Fatal(err)
	}
	v.fail.Store(1)
	l.stB.confirm(l.ctx)
	if v.fail.Load() != 0 {
		t.Fatal("the step did not read the tip")
	}
	l.stB.Pays.mu.Lock()
	now := l.stB.Pays.snap.NetTips[1]
	l.stB.Pays.mu.Unlock()
	if vb := l.view(l.stB, 1); vb.State != netMined || vb.Txid != va.Txid || now != base || countEvents(l.stB.Pays, "net_reorg", "") != 0 {
		t.Fatalf("a step with no tip changed the period: %+v, deadline base %d (was %d)", vb, now, base)
	}
	l.step()
	l.stB.Pays.mu.Lock()
	now = l.stB.Pays.snap.NetTips[1]
	l.stB.Pays.mu.Unlock()
	if vb := l.view(l.stB, 1); vb.State != netAwait || now != l.netTip() || countEvents(l.stB.Pays, "net_reorg", "") != 1 {
		t.Fatalf("with a tip: %+v, deadline base %d, tip %d", vb, now, l.netTip())
	}
	if st := l.stB.Paid.Gate().Status(); st.State != enforce.StateFunded {
		t.Fatalf("the gate: %+v", st)
	}
}
