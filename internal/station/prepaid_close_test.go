package station

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/settle"
)

// offChain is a node's chain whose broadcaster refuses, while off is set,
// every transaction, or only those with no lock time (a payee's).
type offChain struct {
	ppChain
	off *atomic.Bool
	all bool
}

func (c offChain) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	refund := raw[len(raw)-4]|raw[len(raw)-3]|raw[len(raw)-2]|raw[len(raw)-1] != 0
	if c.off.Load() && (c.all || !refund) {
		return chainhash.Hash{}, errors.New("the broadcaster is down")
	}
	return c.ppChain.Submit(ctx, raw)
}

func lastErrOf(h *Host, name string) string {
	for _, v := range h.Neighbors() {
		if v.Name == name {
			return v.LastErr
		}
	}
	return ""
}

// x's broadcaster takes nothing when the link closes: the settlement of what
// p1 owes is not on the chain. The link is not over, x says why, and asking
// to close again is no error, over a restart of x too. With the broadcaster
// back the settlement is mined, and only then is the link over. Were it never
// back, p1's refund takes the deposit: x reports the whole loss.
func TestPrepaidClosedWaitsForSettlement(t *testing.T) {
	for _, back := range []bool{true, false} {
		t.Run(fmt.Sprint("back ", back), func(t *testing.T) {
			t.Parallel()
			l := newPrepaidNet(t, prepaidOpts{refund: 40, blockEvery: 3})
			x, in := l.nodes["x"], l.half("p1", "x")
			var off atomic.Bool
			c := offChain{x.cfg.Payee.Chain.(ppChain), &off, true}
			x.cfg.Payee.Chain, l.half("x", "p1").pcfg.Chain = c, c
			l.start()
			l.run(40, map[string]uint64{"link-x-p1": 1_000_000, "link-p1-x": 1_000_000})
			off.Store(true)
			l.closeAll("x")
			l.until("x's halves closed", 20, func() bool {
				return in.paid().Info().Closed && l.half("x", "p1").payer.Info().Closed
			})
			for i := 0; i < 3; i++ {
				if i == 1 {
					l.down(x)
					l.up(x)
				}
				l.mine(2)
				if x.h.PrepaidClosed("p1") {
					t.Fatalf("closed with its settlement not on the chain\n%s", ppDump(in.paid()))
				}
				for _, why := range []string{x.h.PrepaidWaits("p1"), lastErrOf(x.h, "p1")} {
					if !strings.Contains(why, "this station's settlement of leg ") || strings.HasSuffix(why, "; ") {
						t.Fatalf("the reason is %q", why)
					}
				}
				l.closeAll("x")
			}
			if back {
				off.Store(false)
				l.step()
				if w := x.h.PrepaidWaits("p1"); !strings.Contains(w, "not mined to depth") {
					t.Fatalf("sent, not mined: %q", w)
				}
				l.mine(1)
				l.mine(1)
				if !x.h.PrepaidClosed("p1") || lastErrOf(x.h, "p1") != "" {
					t.Fatalf("not over: %q %q", x.h.PrepaidWaits("p1"), lastErrOf(x.h, "p1"))
				}
				if err := x.h.CloseNeighbor(l.ctx, "p1", "operator"); !errors.Is(err, ErrNotYet) {
					t.Fatalf("closed again: %v", err)
				}
				l.mine(60)
				for _, hf := range l.halves {
					l.audit(hf, true)
				}
				return
			}
			for i := 0; i < 80 && !x.h.PrepaidClosed("p1"); i++ {
				l.mine(1)
			}
			if !x.h.PrepaidClosed("p1") {
				t.Fatalf("never over: %q\n%s", x.h.PrepaidWaits("p1"), ppDump(in.paid()))
			}
			if !hasEvent(in.paid().Events(), "settlement_lost", "can never be mined") || !hasEvent(in.paid().Events(), "close_unpaid", "40000 sat reconciled") {
				t.Fatalf("the loss is not reported\n%s", ppDump(in.paid()))
			}
		})
	}
}

// p1 stays connected, settles nothing and says nothing of it. x's deposit
// comes back by the refund, and its half ends a bounded time after: its
// state file can then be replaced.
func TestPrepaidPayeeSilentWhileConnected(t *testing.T) {
	t.Parallel()
	l := newPrepaidNet(t, prepaidOpts{refund: 40, blockEvery: 3})
	p1 := l.nodes["p1"]
	var off atomic.Bool
	p1.cfg.Payee.Chain = offChain{p1.cfg.Payee.Chain.(ppChain), &off, false}
	l.start()
	l.run(20, map[string]uint64{"link-x-p1": 1_000_000})
	off.Store(true)
	hf := l.half("x", "p1")
	drop(hf.paid(), channel.TypeLegSettled, channel.TypeCreditReturned)
	l.closeAll("x")
	l.until("x's side is over", 90*3, func() bool { return l.nodes["x"].h.PrepaidClosed("p1") })
	if hf.conn == nil {
		t.Fatal("p1 was not connected: the test proves nothing")
	}
	ns, err := StateNet(hf.pcfg.StatePath)
	if err != nil || !ns.Closed || ns.DepositsOut != 0 {
		t.Fatalf("the file cannot be replaced: %+v %v", ns, err)
	}
	l.audit(hf, false)
}

// p1 settles leg 1 on its own, and x hears of it only after the contract has
// expired and x has signed its close on that leg, which p1 refused. No later
// period makes x close again: the close is signed again on the leg that pays
// the rest, and does not wait for that leg's refund lock time.
func TestPrepaidCloseSignedOnSettledLeg(t *testing.T) {
	t.Parallel()
	const last = 110 // after p1 settles, before the refund lock time
	l := newPrepaidNet(t, prepaidOpts{refund: 40, blockEvery: 3, mutate: func(c *contract.Contract) {
		c.ExpiresAt = canon.FormatTime(c.Start().Add(last * time.Minute))
	}})
	l.start()
	hf := l.half("x", "p1")
	use := map[string]uint64{"link-x-p1": 1_000_000}
	l.run(6, use)
	hf.w.set(true) // no next leg for now
	l.run(3, use)
	var heard atomic.Bool
	q := hf.paid()
	q.mu.Lock()
	was := q.sendDrop
	q.sendDrop = func(typ string) bool { return was(typ) || (typ == channel.TypeLegSettled && !heard.Load()) }
	q.mu.Unlock()
	for l.period < last {
		l.next(use)
	}
	if q.Info().Legs[0].SettleTxid == "" {
		t.Fatal("p1 has not settled leg 1: the test proves nothing")
	}
	// wait steps past the expiry, a block every third time.
	wait := func(what string, blocks int, cond func() bool) {
		t.Helper()
		for i := 0; !cond(); i++ {
			if i == 3*blocks {
				t.Fatalf("not within %d blocks: %s\n%s\n%s", blocks, what, ppDump(hf.payer), ppDump(q))
			}
			l.clock.Set(l.clock.Now().Add(time.Minute))
			l.step()
			if i%3 == 2 {
				l.mine(1)
			}
		}
	}
	wait("x's close is signed and refused", 5, func() bool {
		hf.payer.mu.Lock()
		defer hf.payer.mu.Unlock()
		seq, _ := hf.payer.payer.Best()
		return hf.payer.snap.Closing != "" && seq == settle.SeqClose && len(hf.payer.snap.Pending) == 0
	})
	heard.Store(true)
	hf.w.set(false)
	hf.conn.Close()
	hf.conn = nil
	l.connect()
	wait("leg 2 funded", 10, func() bool {
		g := hf.payer.Info().Legs
		return len(g) == 2 && (g[1].State == "funded" || g[1].State == "settled")
	})
	wait("the half closed", 5, func() bool { return l.closed(hf) })
	l.mine(60)
	for _, hf := range l.halves {
		l.audit(hf, true)
	}
}

// p1 is gone for good. What the chain has made final ends a half at once:
// x's deposit back by its refund, and p1's half with nothing unpaid. With
// service unpaid, x's half waits for p1 to come back and pay it.
func TestPrepaidGoneEndsWhenFinal(t *testing.T) {
	for _, unpaid := range []bool{false, true} {
		t.Run(fmt.Sprint("unpaid ", unpaid), func(t *testing.T) {
			t.Parallel()
			l := newPrepaidNet(t, prepaidOpts{refund: 40, blockEvery: 3})
			l.start()
			l.run(30, map[string]uint64{"link-x-p1": 1_000_000, "link-p1-x": 1_000_000})
			x, in, out := l.nodes["x"], l.half("p1", "x"), l.half("x", "p1").payer
			q := in.paid()
			if unpaid {
				in.cum += 90_000_000 // far above what p1 committed
				if _, err := q.Ingest(linkReading(in.link, in.c, l.period+1, in.cum, 90_000_000)); err != nil {
					t.Fatal(err)
				}
			}
			l.down(l.nodes["p1"])
			l.closeAll("x")
			l.until("the refund is at depth", 200, func() bool { return depositsOut(&out.snap) == 0 })
			l.step()
			if !out.Info().Closed {
				t.Fatalf("the refunded half waits\n%s", ppDump(out))
			}
			if got := q.Info().Closed; got == unpaid {
				t.Fatalf("x's paid half closed %v, want %v\n%s", got, !unpaid, ppDump(q))
			}
			l.until("the link is over", 3*(giveUpBlocks+5), func() bool { return x.h.PrepaidClosed("p1") })
			l.audit(l.half("x", "p1"), false)
		})
	}
}

// A half whose link is over steps on and writes nothing between blocks (the
// header tip is on file).
func TestPrepaidOverWritesNothing(t *testing.T) {
	t.Parallel()
	l := newPrepaidNet(t, prepaidOpts{refund: 40, blockEvery: 3})
	l.start()
	l.run(20, map[string]uint64{"link-x-p1": 1_000_000})
	l.closeAll("x")
	x := l.nodes["x"]
	l.until("the link is over", 60, func() bool { return x.h.PrepaidClosed("p1") && l.nodes["p1"].h.PrepaidClosed("x") })
	l.run(6, nil)
	for l.period%l.blockEvery != 0 {
		l.next(nil)
	}
	files := []string{l.halves[0].payer.cfg.StatePath, l.halves[0].paid().cfg.StatePath}
	stat := func() (out []os.FileInfo) {
		for _, f := range files {
			fi, err := os.Stat(f)
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, fi)
		}
		return out
	}
	was := stat()
	l.run(int(l.blockEvery)-1, nil)
	for i, fi := range stat() {
		if !os.SameFile(was[i], fi) {
			t.Fatalf("%s was written again", filepath.Base(files[i]))
		}
	}
}

// Values no leg can open with, or that replace a leg at every block, are
// refused at start; the smallest deposit taken does not.
func TestPrepaidStartValues(t *testing.T) {
	t.Parallel()
	l := newPrepaidNet(t, prepaidOpts{})
	x, hf := l.nodes["x"], l.half("x", "p1")
	h, err := NewHost(l.ctx, x.cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	if hf.c.Settlement.PrepayCapSat != 10_000 {
		t.Fatalf("prepay cap %d", hf.c.Settlement.PrepayCapSat)
	}
	for _, c := range []struct {
		deposit uint64
		refund  uint32
		want    string
	}{
		{1, 144, "can never open a leg"},
		{250, 144, "can never open a leg"},
		{contract.MaxMoneySat + 1, 144, "can never open a leg"},
		{200_000, 600_000_000, "can never open a leg"},
		{200_000, 4_294_967_295, "can never open a leg"},
		{20_000, 144, "too small for a prepaid link"},
		{20_300, 144, "too small for a prepaid link"},
		{30_500, 52_560, ""},
	} {
		pc := hf.pcfg
		pc.StatePath = filepath.Join(t.TempDir(), "v.json")
		pc.Contract = renewed(t, hf.c)
		pc.Policy.DepositSat, pc.Policy.RefundBlocks = c.deposit, c.refund
		st, err := NewPayer(pc)
		if err != nil {
			t.Fatal(err)
		}
		err = h.Attach("p1", st)
		if (c.want == "") != (err == nil) || (err != nil && (!errors.Is(err, ErrConfig) || !strings.Contains(err.Error(), c.want))) {
			t.Errorf("deposit %d, refund blocks %d: %v, want %q", c.deposit, c.refund, err, c.want)
		}
	}
}
