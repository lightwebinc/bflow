package station

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/summary"
)

// forkView is a header view that, while on, holds another block at every
// height (a header source that follows a losing fork for a moment).
type forkView struct {
	Chain
	on *atomic.Bool
}

func (v forkView) IsValidRootForHeight(ctx context.Context, root *chainhash.Hash, h uint32) (bool, error) {
	if v.on.Load() {
		return false, nil
	}
	return v.Chain.IsValidRootForHeight(ctx, root, h)
}

// TestRev5LostRefusedRecovers: the payee's headers leave the paying block
// for one step (only the payee's view; the payer's never moves) and the
// first NET_REFUSED is lost. The payee repeats NET_REFUSED for the period
// it held as paid; the payer, holding it acknowledged and final, sends its
// proof again; the payee holds it paid and its gate is funded.
func TestRev5LostRefusedRecovers(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) {
		c.Enforcement.LapseAction = contract.LapseDrop
		c.Enforcement.StaleWindows = 1
		c.Enforcement.SettleBlocks = 2
	})
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	noMining(l.stA.Pays)
	l.next(900_000, 300_000) // A owes B
	if _, err := l.chain.Mine(); err != nil {
		t.Fatal(err)
	}
	l.step()
	va, vb := l.view(l.stA, 1), l.view(l.stB, 1)
	if va.State != netMined || vb.State != netMined || !va.Acked {
		t.Fatalf("setup: A %+v B %+v", va, vb)
	}
	on := new(atomic.Bool)
	setChain(l.stB.Paid, func(c Chain) Chain { return forkView{Chain: c, on: on} })
	l.stB.Paid.mu.Lock()
	l.stB.Paid.sendDrop = func(typ string) bool { return typ == channel.TypeNetRefused }
	l.stB.Paid.mu.Unlock()
	on.Store(true)
	if err := l.stB.Step(l.ctx); err != nil { // one step on the losing fork
		t.Fatal(err)
	}
	on.Store(false)
	l.stB.Paid.mu.Lock()
	l.stB.Paid.sendDrop = nil // the lane is fine again from here on
	l.stB.Paid.mu.Unlock()
	l.quiesce()
	if vb = l.view(l.stB, 1); vb.State != netAwait {
		t.Fatalf("the blip did not return the period to awaiting: %+v", vb)
	}
	for i := 0; i < 12; i++ {
		l.clock.Set(l.clock.Now().Add(10 * time.Second)) // past the refusal's backoff
		l.mine(1)
	}
	va, vb = l.view(l.stA, 1), l.view(l.stB, 1)
	if va.State != netSettled || !va.Acked {
		t.Fatalf("payer: %+v", va)
	}
	if vb.State != netSettled || vb.Txid != va.Txid {
		t.Fatalf("the payee never held it paid again: %+v", vb)
	}
	if st := l.stB.Paid.Gate().Status(); st.State != enforce.StateFunded || st.Action != enforce.ActionFunded {
		t.Fatalf("gate %+v", st)
	}
	if countEvents(l.stA.Pays, "net_peer_refused", "") == 0 {
		t.Fatal("the payer never took a refusal")
	}
}

// TestRev5PayerResendsOnRefusal: NET_REFUSED for a period the payer holds
// mined and acknowledged makes it send the proof again.
func TestRev5PayerResendsOnRefusal(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	noMining(l.stA.Pays)
	l.next(900_000, 300_000)
	if _, err := l.chain.Mine(); err != nil {
		t.Fatal(err)
	}
	l.step()
	va := l.view(l.stA, 1)
	if va.State != netMined || !va.Acked {
		t.Fatalf("setup: %+v", va)
	}
	m, ok := netRefusedMsg(1, va.Txid, "test")
	if !ok {
		t.Fatal("refused message")
	}
	a := l.stA.Pays
	a.mu.Lock()
	a.onNetRefusedLocked(m.body)
	a.mu.Unlock()
	if v := l.view(l.stA, 1); v.Acked {
		t.Fatalf("still acknowledged: %+v", v)
	}
	var sent atomic.Int32
	a.mu.Lock()
	a.sendDrop = func(typ string) bool {
		if typ == channel.TypeNetSettlement {
			sent.Add(1)
		}
		return false
	}
	a.mu.Unlock()
	l.step()
	if sent.Load() == 0 {
		t.Fatal("the proof was not sent again")
	}
	if v := l.view(l.stA, 1); !v.Acked {
		t.Fatalf("not acknowledged again: %+v", v)
	}
}

// TestRev5WithheldSummaryLapses: a peer whose paying half never sends its
// METER_SUMMARY is never recorded as owing, and the period is late like an
// unpaid one: throttled at h_p+settle_blocks, and lapse_action (drop) at
// h_p+settle_blocks*(1+stale_windows).
func TestRev5WithheldSummaryLapses(t *testing.T) {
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
	step := func() enforce.Status { // every station steps but A's paying half, which closes no period
		for i := 0; i < 3; i++ {
			l.ab.sv.Step(l.ctx)
			l.ba.sv.Step(l.ctx)
			l.ba.payer.Step(l.ctx)
			l.quiesce()
			for _, s := range []Sovereign{l.stA, l.stB} {
				if err := s.Step(l.ctx); err != nil {
					t.Fatal(err)
				}
			}
			l.quiesce()
		}
		return l.stB.Paid.Gate().Status()
	}
	l.ab.cum += 900_000 // A uses B's carriage; B meters it
	if _, err := l.ab.payee(t).Ingest(netReading(l.ab.c, 1, l.ab.cum, 900_000)); err != nil {
		t.Fatal(err)
	}
	for _, st := range []*Station{l.ba.payer, l.ba.payee(t)} {
		if _, err := st.Ingest(netReading(l.ba.c, 1, 0, 0)); err != nil {
			t.Fatal(err)
		}
	}
	_, end, _ := summary.PeriodBounds(l.ab.c, 1)
	l.clock.Set(end.Add(3 * time.Second))
	if st := step(); st.Action != enforce.ActionFunded {
		t.Fatalf("at the end: %+v", st)
	}
	mine := func(n int) enforce.Status {
		if err := l.chain.MineEmpty(n); err != nil {
			t.Fatal(err)
		}
		return step()
	}
	if st := mine(sb); st.State != enforce.StateFunded || st.Action != enforce.ActionThrottled {
		t.Fatalf("settle_blocks late: %+v", st)
	}
	if st := mine(sb*sw - 1); st.State != enforce.StateFunded || st.Action != enforce.ActionThrottled {
		t.Fatalf("one block before the lapse: %+v", st)
	}
	if st := mine(1); st.State != enforce.StateLapsed || st.Action != enforce.ActionDropped {
		t.Fatalf("past the lapse distance: %+v", st)
	}
	if n := len(l.stB.Ledger()); n != 0 {
		t.Fatalf("%d periods recorded", n)
	}
}

// TestRev5ShortSummaryLapses: a peer whose paying half reports no usage
// owes nothing on the net ledger (the lower meter settles), but what the
// reconciled summaries bill falls short of the payee's own meter beyond
// reconciliation_tolerance_bp: the payee's gate takes lapse_action (drop),
// as under prepay, once the shortfall has stood the lapse distance of an
// unpaid period (settle_blocks*(1+stale_windows) blocks from the tip it
// was first seen at), never at once. A report short within tolerance stays
// funded.
func TestRev5ShortSummaryLapses(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		report func(cum uint64) uint64
		lapsed bool
		early  bool // the payee meters the next period's use before this one closes
	}{
		{"zero", func(uint64) uint64 { return 0 }, true, false},
		{"two percent low", func(cum uint64) uint64 { return cum / 100 * 98 }, true, false},
		{"within tolerance", func(cum uint64) uint64 { return cum / 1000 * 995 }, false, false},
		{"exact, next period metered early", func(cum uint64) uint64 { return cum }, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			l := newNetLink(t, func(c *contract.Contract) {
				c.Enforcement.LapseAction = contract.LapseDrop
				c.Enforcement.StaleWindows = 1
				c.Enforcement.SettleBlocks = 2
			})
			if !l.stA.SideA() {
				t.Skip("lab keys")
			}
			var prev uint64
			for n := uint64(1); n <= 3; n++ {
				l.ab.cum += 900_000
				if !tc.early || n == 1 {
					if _, err := l.ab.payee(t).Ingest(netReading(l.ab.c, n, l.ab.cum, 900_000)); err != nil { // B meters A's use
						t.Fatal(err)
					}
				}
				rep := tc.report(l.ab.cum)
				if _, err := l.ab.payer.Ingest(netReading(l.ab.c, n, rep, rep-prev)); err != nil { // A's own report
					t.Fatal(err)
				}
				prev = rep
				if tc.early { // the next period's use, metered before this period closes
					if _, err := l.ab.payee(t).Ingest(netReading(l.ab.c, n+1, l.ab.cum+900_000, 900_000)); err != nil {
						t.Fatal(err)
					}
				}
				for _, st := range []*Station{l.ba.payer, l.ba.payee(t)} {
					if _, err := st.Ingest(netReading(l.ba.c, n, 0, 0)); err != nil {
						t.Fatal(err)
					}
				}
				_, end, _ := summary.PeriodBounds(l.ab.c, n)
				l.clock.Set(end.Add(3 * time.Second))
				l.period = n
				l.step()
				st := l.stB.Paid.Gate().Status()
				if n == 1 && st.Action == enforce.ActionDropped {
					t.Fatalf("dropped at once: %+v", st)
				}
				l.mine(1)
			}
			for i := 0; i < 2*(2*(1+1)); i++ { // twice the lapse distance
				l.mine(1)
			}
			st := l.stB.Paid.Gate().Status()
			lapsed := st.State == enforce.StateLapsed && st.Action == enforce.ActionDropped
			if lapsed != tc.lapsed {
				t.Fatalf("gate %+v, ledger %+v", st, l.view(l.stB, 3))
			}
		})
	}
}

// TestRev5OwnCloseAfterPeerNotice: a peer's close notice naming the
// contract's last period is adopted; the station's own Close still names
// its own final period (the one holding the close time).
func TestRev5OwnCloseAfterPeerNotice(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	l.next(900_000, 300_000)
	last := lastPeriod(l.ab.c)
	l.stA.Paid.mu.Lock()
	l.stA.Paid.onCloseNoticeLocked(&channel.Close{Reason: "hostile", FinalPeriod: last})
	l.stA.Paid.mu.Unlock()
	l.step()
	if closing, final := l.stA.Closing(); !closing || final != last {
		t.Fatalf("the notice was not adopted: %v %d", closing, final)
	}
	if err := l.stA.Close(l.ctx, "operator"); err != nil {
		t.Fatal(err)
	}
	want, _ := summary.PeriodOf(l.ab.c, l.clock.Now())
	if closing, final := l.stA.Closing(); !closing || final != want || final >= last {
		t.Fatalf("closing %v final %d, want %d (contract last %d)", closing, final, want, last)
	}
}

// TestRev5FarProofRefused: a proof for a block more than MaxRootAhead
// above the payee's header tip is refused (NET_REFUSED), not kept.
func TestRev5FarProofRefused(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	hv := newHeaderView(nil)
	setChain(l.stB.Paid, func(c Chain) Chain { hv.Chain = c; return hv })
	hv.cap.Store(0) // B's headers stop at the genesis block
	l.next(900_000, 300_000)
	if countEvents(l.stB.Pays, "net_refused", "above the tip") == 0 {
		t.Fatalf("not refused: %+v", l.view(l.stB, 1))
	}
	l.stB.Paid.mu.Lock()
	n := len(l.stB.Paid.snap.NetInbox)
	l.stB.Paid.mu.Unlock()
	if n != 0 {
		t.Fatalf("%d proofs kept", n)
	}
}

// TestRev5RemineSendsAtOnce: a period mined again (after a reorg) sends its
// proof at once, not after the backoff of the first one.
func TestRev5RemineSendsAtOnce(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	noMining(l.stA.Pays)
	l.next(900_000, 300_000)
	if _, err := l.chain.Mine(); err != nil {
		t.Fatal(err)
	}
	l.step()
	a := l.stA.Pays
	a.mu.Lock()
	r := a.snap.Net[1]
	if r == nil || r.State != netMined {
		a.mu.Unlock()
		t.Fatalf("setup: %+v", r)
	}
	// As after a reorg seen by the payer: followed again, unacknowledged,
	// and the last send's backoff an hour away.
	r.State, r.Acked, r.Height, r.Block = netSent, false, 0, ""
	a.netBackoff[1] = &netBack{txid: r.Txid, next: l.clock.Now().Add(time.Hour), n: 3}
	a.mu.Unlock()
	l.step()
	if v := l.view(l.stA, 1); v.State != netMined || !v.Acked {
		t.Fatalf("not sent at once: %+v", v)
	}
}

// TestRev5ProofAfterFinal: a payer that pays only after the final period
// has ended (its tip short of giving the period up) still sends the proof;
// the payee holds the period paid, its gate closed for good.
func TestRev5ProofAfterFinal(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) { c.ExpiresAt = "2026-09-28T00:02:00Z" })
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.stA.Pays.SetWithhold(l.ctx, true)
	l.next(900_000, 300_000)
	l.next(0, 0)
	_, end, _ := summary.PeriodBounds(l.ab.c, 2)
	l.clock.Set(end.Add(time.Hour))
	l.step()
	if st := l.stB.Paid.Gate().Status(); st.State != enforce.StateClosed {
		t.Fatalf("payee gate %+v", st)
	}
	if v := l.view(l.stB, 1); v.State != netAwait {
		t.Fatalf("payee: %+v", v)
	}
	l.stA.Pays.SetWithhold(l.ctx, false)
	l.step()
	l.mine(netBury)
	va, vb := l.view(l.stA, 1), l.view(l.stB, 1)
	if va.State != netSettled || !va.Acked || vb.State != netSettled || vb.Txid != va.Txid {
		t.Fatalf("A %+v B %+v", va, vb)
	}
	if st := l.stB.Paid.Gate().Status(); st.State != enforce.StateClosed {
		t.Fatalf("payee gate reopened: %+v", st)
	}
}
