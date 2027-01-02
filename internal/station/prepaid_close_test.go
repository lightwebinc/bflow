package station

import (
	"context"
	"errors"
	"fmt"
	"math"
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
			for _, st := range []*Station{in.payer, in.paid()} {
				if rep := l.auditState(st); len(rep.Findings) != 1 || !strings.Contains(rep.Findings[0], "the channel is closed with 0 sat paid of the 40000 sat metered") {
					t.Fatalf("%s: paid %d, floor %d, findings %q", rep.Role, rep.PaidSat, rep.FloorSat, rep.Findings)
				}
			}
		})
	}
}

// p1 stays connected, settles nothing and says nothing of it. x's deposit
// comes back by the refund, and its half ends a bounded time after: its
// state file can then be replaced.
func TestPrepaidPayeeSilentWhileConnected(t *testing.T) {
	t.Parallel()
	l := newPrepaidNet(t, prepaidOpts{refund: 24, blockEvery: 2})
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
// x may die at the save that holds the new close, before it is written or after.
func TestPrepaidCloseSignedOnSettledLeg(t *testing.T) {
	for _, die := range []string{"", "before", "after"} {
		t.Run("die "+die, func(t *testing.T) { closeSignedOnSettledLeg(t, die) })
	}
}

func closeSignedOnSettledLeg(t *testing.T, die string) {
	t.Parallel()
	const last = 42 // after p1 settles, before the refund lock time
	l := newPrepaidNet(t, prepaidOpts{refund: 24, blockEvery: 2, mutate: func(c *contract.Contract) {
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
	var died atomic.Bool
	if die != "" {
		l.nodes["x"].dieAfter = die == "after"
		l.nodes["x"].dieWhen = func(st *Station) bool {
			return st.role == contract.RolePayer && st.snap.Closing != "" && st.snap.Legs[2] != nil && st.snap.Legs[2].State == "funded" && died.CompareAndSwap(false, true)
		}
	}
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
	if die != "" && !died.Load() {
		t.Fatal("x did not die: the test proves nothing")
	}
	l.mine(60)
	for _, hf := range l.halves {
		l.audit(hf, true)
	}
}

// p1 is gone for good. With nothing unpaid each half of x ends as soon as its
// last leg is final on the chain: x's refund, and x's settlement. With service
// unpaid both wait giveUpBlocks for p1 to come back, and no longer.
func TestPrepaidGoneEndsWhenFinal(t *testing.T) {
	for _, unpaid := range []bool{false, true} {
		t.Run(fmt.Sprint("unpaid ", unpaid), func(t *testing.T) {
			t.Parallel()
			l := newPrepaidNet(t, prepaidOpts{refund: 24, blockEvery: 2})
			l.start()
			use := map[string]uint64{"link-p1-x": 1_000_000}
			if unpaid {
				use["link-x-p1"] = 1_000_000
			}
			l.run(20, use)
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
			l.until("the refund and the settlement are at depth", 150, func() bool { return depositsOut(&out.snap) == 0 && q.leftLocked() == "" && !q.openLegsLocked() })
			l.step()
			if a, b := out.Info().Closed, q.Info().Closed; a == unpaid || b == unpaid {
				t.Fatalf("paying half closed %v, paid half closed %v\n%s\n%s", a, b, ppDump(out), ppDump(q))
			}
			l.until("the link is over", 2*(giveUpBlocks+3), func() bool { return x.h.PrepaidClosed("p1") })
			l.audit(l.half("x", "p1"), false)
		})
	}
}

// x dies at the save that ends a half early, before it is written or after:
// the half ends all the same, and p1, back later, loses nothing.
func TestPrepaidCrashAtEarlyEnd(t *testing.T) {
	for _, role := range []contract.Role{contract.RolePayer, contract.RolePayee} {
		for _, after := range []bool{false, true} {
			t.Run(fmt.Sprint(role, " after ", after), func(t *testing.T) {
				if after != (role == contract.RolePayee) {
					alikeTest(t)
				}
				t.Parallel()
				l := newPrepaidNet(t, prepaidOpts{refund: 24, blockEvery: 2})
				x := l.nodes["x"]
				l.start()
				l.run(12, map[string]uint64{"link-p1-x": 1_000_000})
				l.down(l.nodes["p1"])
				l.closeAll("x")
				var died atomic.Bool
				x.dieAfter = after
				x.dieWhen = func(st *Station) bool {
					return st.role == role && st.snap.Closed && died.CompareAndSwap(false, true)
				}
				l.until("the link is over", 100, func() bool { return x.h.PrepaidClosed("p1") })
				if !died.Load() {
					t.Fatal("x did not die: the test proves nothing")
				}
				l.up(l.nodes["p1"])
				l.until("p1's side is over", 200, func() bool { return l.nodes["p1"].h.PrepaidClosed("x") })
				l.mine(40)
				for _, hf := range l.halves {
					l.audit(hf, false)
					got, want := ppPaid(hf.payer.Info()), hf.cum/1_000
					if got != want || ppPaid(hf.paid().Info()) != got {
						t.Fatalf("%s: paid %d of %d metered\n%s\n%s", hf.link, got, want, ppDump(hf.payer), ppDump(hf.paid()))
					}
				}
			})
		}
	}
}

// x's deposit is back by its refund, to depth, and service is unpaid. p1
// comes back within giveUpBlocks: x pays it with a next leg, to the satoshi.
func TestPrepaidPaysAfterRefund(t *testing.T) {
	for _, late := range []int{0, 5, 30} {
		t.Run(fmt.Sprint("blocks after ", late), func(t *testing.T) {
			if late > 5 {
				sizeTest(t)
			}
			t.Parallel()
			l := newPrepaidNet(t, prepaidOpts{refund: 24, blockEvery: 2})
			l.start()
			l.run(20, map[string]uint64{"link-x-p1": 1_000_000})
			hf := l.half("x", "p1")
			l.down(l.nodes["p1"])
			l.closeAll("x")
			l.until("the refund is at depth", 150, func() bool { return hf.payer.snap.Legs[1].RefundDeep })
			l.run(2*late, nil)
			if hf.payer.Info().Closed {
				t.Fatalf("x's half ended with service unpaid\n%s", ppDump(hf.payer))
			}
			l.up(l.nodes["p1"])
			l.until("both halves closed", 200, func() bool { return l.closed(l.halves[0]) && l.closed(l.halves[1]) })
			l.mine(40)
			for _, hf := range l.halves {
				l.audit(hf, true)
			}
		})
	}
}

// x settles p1's leg with p1 gone; the network drops the settlement, takes it
// no more, and p1's refund is mined. p1 is back and pays with a next leg: x's
// half has not ended on a settlement that was only sent.
func TestPrepaidPaidAfterDroppedSettlement(t *testing.T) {
	t.Parallel()
	l := newPrepaidNet(t, prepaidOpts{refund: 40, blockEvery: 3})
	x := l.nodes["x"]
	var off atomic.Bool
	x.cfg.Payee.Chain = offChain{x.cfg.Payee.Chain.(ppChain), &off, false}
	l.start()
	l.run(25, map[string]uint64{"link-p1-x": 1_000_000})
	hf := l.half("p1", "x")
	l.down(l.nodes["p1"])
	l.closeAll("x")
	q := hf.paid()
	for i := 0; i < 300 && len(q.snap.Settlements) == 0; i++ {
		l.next(nil)
	}
	if len(q.snap.Settlements) == 0 {
		t.Fatal("x settled nothing")
	}
	if err := l.chain.Reorg(1); err != nil {
		t.Fatal(err)
	}
	ids := []string{q.snap.Settlements[0].Txid}
	for _, c := range q.snap.Credits {
		if c.Txid != "" {
			ids = append([]string{c.Txid}, ids...) // it spends the settlement
		}
	}
	for _, v := range ids {
		id, err := chainhash.NewHashFromHex(v)
		if err != nil {
			t.Fatal(err)
		}
		_ = l.chain.Evict(*id) // false for one that was never sent
	}
	off.Store(true)
	l.run(36, nil)
	if q.Info().Closed {
		t.Fatalf("x's half ended on a settlement the chain does not have\n%s", ppDump(q))
	}
	l.up(l.nodes["p1"])
	l.run(6, nil)
	off.Store(false)
	l.until("both halves closed", 200, func() bool { return l.closed(l.halves[0]) && l.closed(l.halves[1]) })
	l.mine(60)
	if g := hf.payer.Info().Legs[0]; g.RefundTxid == "" {
		t.Fatalf("leg 1 was not refunded: the test proves nothing\n%s", ppDump(hf.payer))
	}
	l.audit(hf, true)
}

// The close needs a leg and x's own wallet refuses it, or x may not open it
// (openHeldLocked): x says so, and goes on once it can. It does not end with
// the service unpaid.
func TestPrepaidCloseLegRefused(t *testing.T) {
	wallet := "the close needs a leg of 201100 sat and the wallet refuses: the wallet does not pay"
	set := func(p *Policy) { p.DepositSat, p.RefundBlocks = 200_000, 24 }
	for _, c := range []struct {
		name, want string
		bad        func(p *Policy)
	}{
		{"wallet", wallet, nil},
		// a deposit that cannot hold what x has signed
		{"held", "the close needs a leg and none is opened: leg 1 ends at ", func(p *Policy) { p.DepositSat = 400 }},
		{"refund blocks", "the close needs a leg and none can open with the values set: ", func(p *Policy) { p.RefundBlocks = 600_000_000 }},
		{"overflow", "the close needs a leg and none can open: 4294967295 refund blocks overflow", func(p *Policy) { p.RefundBlocks = math.MaxUint32 }},
	} {
		t.Run(c.name, func(t *testing.T) {
			if c.name != "wallet" && c.name != "held" {
				alikeTest(t)
			}
			closeLegRefused(t, c.want, c.bad, set)
		})
	}
}

func closeLegRefused(t *testing.T, want string, bad, good func(p *Policy)) {
	t.Parallel()
	l := newPrepaidNet(t, prepaidOpts{refund: 24, blockEvery: 2})
	x, hf := l.nodes["x"], l.half("x", "p1")
	l.start()
	use := map[string]uint64{"link-x-p1": 1_000_000}
	l.run(4, use)
	hf.w.set(true)
	for i := 0; i < 100 && hf.payer.Info().Legs[0].State != "settled"; i++ {
		l.next(use)
	}
	l.run(4, use)
	l.closeAll("x")
	policy := func(change func(p *Policy)) {
		hf.payer.mu.Lock()
		change(&hf.payer.cfg.Policy)
		hf.payer.mu.Unlock()
	}
	if bad != nil {
		policy(bad)
		hf.w.set(false)
	}
	says := func() bool {
		return strings.Contains(x.h.PrepaidWaits("p1"), want) && strings.Contains(lastErrOf(x.h, "p1"), want)
	}
	l.until("x says that its wallet refuses", 10, says)
	l.run(2*(giveUpBlocks+5), nil)
	if !says() || hf.payer.Info().Closed {
		t.Fatalf("waits %q, error %q, closed %v", x.h.PrepaidWaits("p1"), lastErrOf(x.h, "p1"), hf.payer.Info().Closed)
	}
	policy(good)
	hf.w.set(false)
	l.until("the link is over", 60, func() bool { return x.h.PrepaidClosed("p1") })
	if w, e := x.h.PrepaidWaits("p1"), lastErrOf(x.h, "p1"); w != "" || e != "" {
		t.Fatalf("still says %q, %q", w, e)
	}
	l.mine(40)
	for _, hf := range l.halves {
		l.audit(hf, true)
	}
}

// The contract ends with x's wallet refusing the leg the close needs, and p1
// connected: p1's half ends giveUpBlocks later, and so does x's, with what is
// unpaid in the log. Before that x waits for its wallet.
func TestPrepaidCloseLegRefusedExpired(t *testing.T) {
	t.Parallel()
	l := newPrepaidNet(t, prepaidOpts{refund: 24, blockEvery: 2, mutate: func(c *contract.Contract) {
		c.ExpiresAt = canon.FormatTime(c.Start().Add(80 * time.Minute))
	}})
	after := func(blocks int, done func() bool) { // the contract is over: no more periods
		t.Helper()
		for i := 0; !done(); i++ {
			if i > blocks {
				t.Fatalf("not within %d blocks\n%s\n%s", blocks, ppDump(l.halves[0].payer), ppDump(l.halves[0].paid()))
			}
			l.clock.Set(l.clock.Now().Add(time.Minute))
			l.step()
			l.mine(1)
		}
	}
	x, hf := l.nodes["x"], l.half("x", "p1")
	l.start()
	use := map[string]uint64{"link-x-p1": 1_000_000}
	l.run(4, use)
	hf.w.set(true)
	l.until("leg 1 is settled", 60, func() bool { return hf.payer.Info().Legs[0].State == "settled" })
	l.run(4, use)
	l.closeAll("x")
	l.run(80-int(l.period), nil)
	n := 0
	after(10, func() bool { n++; return n > 10 })
	if hf.payer.Info().Closed || !strings.Contains(x.h.PrepaidWaits("p1"), "the wallet refuses") {
		t.Fatalf("x gave up at once, or does not say what it waits for: %q\n%s", x.h.PrepaidWaits("p1"), ppDump(hf.payer))
	}
	after(giveUpBlocks+10, func() bool { return hf.paid().Info().Closed })
	if hf.payer.Info().Closed {
		t.Fatal("x ended first: p1 could still have been paid")
	}
	after(20, func() bool { return x.h.PrepaidClosed("p1") })
	if !hasEvent(hf.payer.Events(), "close_unpaid", "sat reconciled") {
		t.Fatalf("what is unpaid is not logged\n%s", ppDump(hf.payer))
	}
	ns, err := StateNet(hf.pcfg.StatePath)
	if err != nil || !ns.Closed || ns.DepositsOut != 0 {
		t.Fatalf("the file cannot be replaced: %+v %v", ns, err)
	}
	l.audit(hf, false)
}

// A closed half that owes credit back says how much, and how its operator can
// end the wait.
func TestPrepaidWaitsForOwedCredit(t *testing.T) {
	t.Parallel()
	s := &Station{role: contract.RolePayee, snap: snapshot{Credits: []CreditRec{{Leg: 3, OwedSat: 900}}}}
	if got := s.leftLocked(); !strings.Contains(got, "900 sat of credit of leg 3") || !strings.Contains(got, "-write-off-owed 3") {
		t.Fatalf("waits for %q", got)
	}
	s.snap.Credits[0].OwedSat, s.snap.Credits[0].UnreturnedSat = 0, 900 // written off
	if got := s.leftLocked(); got != "" {
		t.Fatalf("still waits for %q", got)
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

// An open channel whose state file was made with a smaller deposit, or with
// one set too small since, is not refused: x warns, runs on, and the channel
// closes with every deposit back.
func TestPrepaidSmallDepositOnFile(t *testing.T) {
	t.Parallel()
	l := newPrepaidNet(t, prepaidOpts{refund: 24, blockEvery: 2})
	l.start()
	use := map[string]uint64{"link-x-p1": 1_000_000}
	l.run(6, use)
	x, hf := l.nodes["x"], l.half("x", "p1")
	l.down(x)
	hf.pcfg.Policy.DepositSat = 20_000
	l.up(x) // fails the test when Attach refuses
	if !hasEvent(hf.payer.Events(), "policy_warning", "The smallest accepted is 30300 sat") {
		t.Fatalf("no warning\n%s", ppDump(hf.payer))
	}
	l.run(4, use)
	l.closeAll("x")
	l.until("the link is over", 120, func() bool { return x.h.PrepaidClosed("p1") })
	l.mine(40)
	for _, hf := range l.halves {
		l.audit(hf, true)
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
		{20_301, 144, "The smallest accepted is 30300 sat"},
		{30_299, 144, "The smallest accepted is 30300 sat"},
		{30_300, 52_560, ""},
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

// headroomSettled is a link whose p1 has settled x's only leg by an older
// commitment that covers the service used since, and returned the rest: all
// is paid, and x's wallet refuses.
func headroomSettled(t *testing.T) (*prepaidNet, *ppHalf) {
	l := newPrepaidNet(t, prepaidOpts{refund: 24, blockEvery: 2})
	l.start()
	hf := l.half("x", "p1")
	l.run(12, map[string]uint64{"link-x-p1": 1_000_000})
	hf.w.set(true)
	for i := 0; i < 100 && hf.payer.Info().Legs[0].State != "settled"; i++ {
		l.next(nil)
	}
	leg := hf.payer.snap.Legs[1]
	if metered := hf.cum / 1000; leg.State != "settled" || leg.FloorSat+1_000 >= metered || ppPaid(hf.payer.Info()) != metered || len(hf.payer.Info().Legs) != 1 {
		t.Fatalf("metered %d, leg 1 %+v", metered, leg)
	}
	return l, hf
}

// A half that owes nothing closes without a leg, though its wallet refuses
// and the payee settled by a commitment older than the last periods.
func TestPrepaidCloseOwesNothing(t *testing.T) {
	t.Parallel()
	l, hf := headroomSettled(t)
	x := l.nodes["x"]
	l.closeAll("x")
	l.until("the link is over", 60, func() bool { return x.h.PrepaidClosed("p1") })
	if in := hf.payer.Info(); len(in.Legs) != 1 || in.CreditDueSat != 0 || x.h.PrepaidWaits("p1") != "" {
		t.Fatalf("legs %d, credit due %d, waits %q", len(in.Legs), in.CreditDueSat, x.h.PrepaidWaits("p1"))
	}
	l.mine(40)
	l.audit(hf, true)
}

// A close asked inside a period with service, by either side, and nothing
// owed before it: the half waits for the period, the payee there or gone and
// back later, the wallet willing or not for a while, and pays for it.
func TestPrepaidCloseInRunningPeriod(t *testing.T) {
	t.Parallel()
	for _, by := range []string{"x", "p1"} {
		for _, refuse := range []bool{false, true} {
			for _, gone := range []bool{false, true} {
				for _, refunded := range []bool{false, true} {
					if by == "p1" && gone {
						continue
					}
					t.Run(fmt.Sprintf("by %s refuse %v gone %v refunded %v", by, refuse, gone, refunded), func(t *testing.T) {
						if refuse != refunded || (by == "x" && gone != refuse) {
							alikeTest(t)
						}
						closeInRunningPeriod(t, by, refuse, gone, refunded)
					})
				}
			}
		}
	}
}

func closeInRunningPeriod(t *testing.T, by string, refuse, gone, refunded bool) {
	t.Parallel()
	l, hf := headroomSettled(t)
	if refunded { // the next leg came back by its refund
		hf.w.set(false)
		l.until("leg 2 is funded", 60, func() bool {
			in := hf.payer.Info()
			return len(in.Legs) == 2 && in.Legs[1].State == "funded"
		})
		hf.w.set(true)
		l.down(l.nodes["p1"])
		l.until("leg 2 is refunded", 200, func() bool { return hf.payer.snap.Legs[2].RefundDeep })
		l.up(l.nodes["p1"])
		l.run(2, nil)
	}
	hf.w.set(refuse)
	o := l.half("p1", "x")
	l.period++
	hf.cum += 3_000_000
	hf.readings = append(hf.readings, ppReading{l.period, hf.cum, 3_000_000})
	o.readings = append(o.readings, ppReading{l.period, o.cum, 0})
	l.ingest()
	if gone {
		l.down(l.nodes["p1"])
	}
	l.closeAll(by)
	l.step()
	l.step()
	if hf.payer.Info().Closed {
		t.Fatal("closed before the period was over")
	}
	l.run(10, nil)
	if gone {
		l.up(l.nodes["p1"])
	}
	l.run(5, nil)
	hf.w.set(false)
	l.until("the half is closed", 2*60, func() bool { return hf.payer.Info().Closed && hf.paid().Info().Closed })
	if metered, paid := hf.cum/1000, ppPaid(hf.payer.Info()); paid != metered {
		t.Fatalf("paid %d of %d\n%s", paid, metered, ppDump(hf.payer))
	}
}

// The next leg comes back by its refund, the payee gone: the half ends alone
// and claims no credit of the leg settled before.
func TestPrepaidEndsAloneClaimsNothing(t *testing.T) {
	t.Parallel()
	l, hf := headroomSettled(t)
	hf.w.set(false)
	l.until("leg 2 is funded", 60, func() bool {
		in := hf.payer.Info()
		return len(in.Legs) == 2 && in.Legs[1].State == "funded"
	})
	l.down(l.nodes["p1"])
	l.closeAll("x")
	l.until("the half ended", 200, func() bool { return hf.payer.Info().Closed })
	if in := hf.payer.Info(); in.Legs[1].State != "refunded" || in.CreditDueSat != 0 || ppPaid(in) != hf.cum/1000 {
		t.Fatalf("leg 2 %s, credit due %d, paid %d of %d\n%s", in.Legs[1].State, in.CreditDueSat, ppPaid(in), hf.cum/1000, ppDump(hf.payer))
	}
}
