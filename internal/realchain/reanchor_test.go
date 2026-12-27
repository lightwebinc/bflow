package realchain

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/station"
)

// reanchoring makes the rig's payer settle by cooperative re-anchor, and
// the payee ask for a settlement every two periods.
func reanchoring(c *contract.Contract, payer *station.Policy) {
	c.Settlement.MaxUnsettledPeriods = 2
	c.Settlement.IntervalJitterPct = 0
	payer.Reanchor, payer.ReanchorCapPct = true, 100
}

func (r *rig) payeeState() string { return filepath.Join(r.dir, "payee", r.c.ChannelID+".json") }

// runReanchor opens a prepaid channel, funds leg 1 from the wallet, pays,
// settles twice by cooperative re-anchor (legs 2 and 3 are output 1 of the
// settlement before), pays one more period on leg 3 and, with closeIt,
// closes. It returns once the payer has verified every settlement by SPV.
func (r *rig) runReanchor(wait time.Duration, block func(), closeIt bool) {
	r.t.Helper()
	r.until("leg 1 funded on both sides", wait, func() bool {
		return legState(r.payer.Info(), 1) == "funded" && len(r.sv.Stations()) == 1 && legState(r.payee().Info(), 1) == "funded"
	}, block)
	var n uint64
	for want := 1; want <= 2; want++ {
		for i := 0; len(r.payee().Info().Settlements) < want; i++ {
			if i == 6 {
				r.t.Fatalf("no settlement %d after period %d: payer %+v payee %+v", want, n, r.payer.Info(), r.payee().Info())
			}
			n++
			r.period(n, 400_000) // 400 sat a period at the example rate
		}
		qi := r.payee().Info()
		if got := qi.Settlements[want-1]; got.Reason != "reanchor" || qi.ActiveLeg != uint32(want+1) {
			r.t.Fatalf("settlement %d: %+v, payee leg %d", want, got, qi.ActiveLeg)
		}
		// The next leg serves at once, before its settlement is mined.
		if pi := r.payer.Info(); pi.ActiveLeg != uint32(want+1) || pi.BestCum != qi.BestCum {
			r.t.Fatalf("after re-anchor %d: payer leg %d best %d, payee best %d", want, pi.ActiveLeg, pi.BestCum, qi.BestCum)
		}
		r.until("the payer to verify the re-anchor settlement", wait, func() bool {
			pi := r.payer.Info()
			return len(pi.Settlements) >= want && pi.Settlements[want-1].Verified && !pi.Pending
		}, block)
	}
	n++
	r.period(n, 400_000)
	pi, qi := r.payer.Info(), r.payee().Info()
	if len(pi.Legs) != 3 || pi.ActiveLeg != 3 || qi.BestCum != pi.BestCum || pi.Legs[1].ReanchorOf != 1 || pi.Legs[2].ReanchorOf != 2 {
		r.t.Fatalf("before the close: payer %+v payee %+v", pi, qi)
	}
	if !closeIt {
		return
	}
	if err := r.payer.Close(r.ctx, "test"); err != nil {
		r.t.Fatal(err)
	}
	r.until("the close settlement verified by the payer", wait, func() bool {
		in := r.payer.Info()
		return in.Closed && len(in.Settlements) == 3 && legState(in, 3) == "settled" && !in.Pending
	}, block)
}

// auditChannel audits the channel with no key, from a state file and a
// chain that only reads, and proves one leaf against a re-anchor.
func (r *rig) auditChannel(c station.AuditChain, path string, kinds ...string) *station.AuditReport {
	r.t.Helper()
	rep, err := station.Audit(r.ctx, station.AuditConfig{StatePath: path, Schedules: r.qcfg.Schedules, Chain: c})
	if err != nil {
		r.t.Fatal(err)
	}
	if !rep.OK() || len(rep.Settlements) != len(kinds) {
		r.t.Fatalf("audit of %s: %d settlements, findings %v", path, len(rep.Settlements), rep.Findings)
	}
	for i, l := range rep.Settlements {
		if l.Kind != kinds[i] || l.FeeSat != 300 || l.Confirmations < 1 {
			r.t.Fatalf("audit line %d: %+v, want a %s", i, l, kinds[i])
		}
		r.t.Logf("audit: leg %d seq %d %s %s: height %d, %d confirmation(s), input %d sat, paid %d sat, next leg %d sat, fee %d sat; cumulative %d sat against %d sat metered through period %d",
			l.Leg, l.Seq, l.Kind, l.Txid, l.BlockHeight, l.Confirmations, l.InputSat, l.Out0Sat, l.NextLegSat, l.FeeSat, l.PaidSat, l.FloorSat, l.Period)
	}
	for _, l := range rep.Settlements {
		if l.Kind != "reanchor" || l.Period == 0 {
			continue
		}
		proof, err := station.AuditProve(path, r.qcfg.Schedules, l.Period, leaf.DirEgress)
		if err != nil {
			r.t.Fatal(err)
		}
		la, err := station.AuditLeaf(r.ctx, c, r.c, l.Txid, proof)
		if err != nil || la.UsageRoot != l.UsageRoot {
			r.t.Fatalf("leaf against %s: %+v, %v", l.Txid, la, err)
		}
		r.t.Logf("audit: one %s leaf of period %d proven against the usage root of %s alone", la.Direction, l.Period, l.Txid)
		break
	}
	return rep
}

// claim stops the payee's server and claims from its state file, as
// bflow-claim does, until the claim is proven to depth.
func (r *rig) claim(chain station.Chain, wait time.Duration, block func()) (*station.Station, station.Settlement) {
	r.t.Helper()
	r.link.Close()
	r.sv.Close()
	cfg := r.qcfg
	cfg.Chain, cfg.StatePath = chain, r.payeeState()
	st, err := station.Restore(r.ctx, cfg)
	if err != nil {
		r.t.Fatal(err)
	}
	deadline := time.Now().Add(wait)
	for {
		cl, err := st.Claim(r.ctx)
		if err != nil {
			r.t.Fatal(err)
		}
		if cl.Settlement != nil && !cl.Waiting {
			if pr, err := st.VerifySettlement(r.ctx, cl.Settlement.Txid); err == nil {
				r.t.Logf("claim: leg %d seq %d (%s) %s: height %d, %d confirmation(s), %d sat to the payee key", cl.Settlement.Leg, cl.Settlement.Seq,
					cl.Settlement.Reason, cl.Settlement.Txid, pr.BlockHeight, pr.Confirmations, cl.Settlement.Out0Sat)
				return st, *cl.Settlement
			}
		}
		if time.Now().After(deadline) || r.ctx.Err() != nil {
			r.t.Fatalf("the claim was not proven: %+v", cl)
		}
		block()
	}
}

// TestReanchorOverRealChain runs a channel through two cooperative
// re-anchors and a close on the real-chain seam, every service faked over a
// synthetic lab chain: the wallet pays once, each re-anchor goes out through
// the broadcaster in Extended Format and its leg serves before it is mined,
// the claim finds nothing left to do, and the audit follows the legs on a
// chain that only reads.
func TestReanchorOverRealChain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	n := newNetwork(t, 33)
	payerD, payeeD := keys.LabDeriver("payer"), keys.LabDeriver("payee")
	payerChain, payeeChain := chainOver(n, &lagging{t: n.c.Tracker()}), chainOver(n, &lagging{t: n.c.Tracker()})
	fw := &fakeWallet{c: n.c}
	w := &Wallet{D: payerD, W: fw, Budget: testNeed, Keep: payerChain.Remember}
	r := newRig(t, ctx, payerD, payeeD, payerChain, payeeChain, w, reanchoring)
	block := func() {
		if _, err := n.c.Mine(); err != nil {
			t.Fatal(err)
		}
	}
	r.runReanchor(time.Minute, block, true)
	if fw.callCount() != 1 || w.Asked() != testNeed {
		t.Fatalf("wallet asked %d times for %d sat", fw.callCount(), w.Asked())
	}
	pi := r.payer.Info()
	for _, s := range pi.Settlements {
		if n.sentCount(s.Txid) != 1 {
			t.Fatalf("settlement %s was sent %d times", s.Txid, n.sentCount(s.Txid))
		}
	}
	reader := chainOver(n, &lagging{t: n.c.Tracker()})
	reader.ReadOnly, reader.Settler, reader.Status = true, nil, nil
	if _, err := reader.Submit(ctx, []byte{1}); err == nil {
		t.Fatal("a chain that only reads took a transaction")
	}
	rep := r.auditChannel(reader, r.payeeState(), "reanchor", "reanchor", "close")
	r.auditChannel(reader, r.pcfg.StatePath, "reanchor", "reanchor", "close")
	if rep.Settlements[0].InputSat != testDeposit || rep.PaidSat != pi.Settlements[2].Cumulative {
		t.Fatalf("report %+v", rep)
	}
	// A claim on the closed channel does nothing new.
	_, st := r.claim(chainOver(n, &lagging{t: n.c.Tracker()}), time.Minute, block)
	if st.Txid != pi.Settlements[2].Txid || n.sentCount(st.Txid) != 1 {
		t.Fatalf("claim %+v", st)
	}
}

// TestClaimOverRealChain: after two re-anchors the payer goes silent on leg
// 3 and the payee's daemon is stopped. The claim, from the state file and
// on a chain of its own, settles leg 3 with the smallest commitment held
// that covers the settled floor, returns the rest to the payer and waits
// for the block; the audit follows.
func TestClaimOverRealChain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	n := newNetwork(t, 34)
	payerD, payeeD := keys.LabDeriver("payer"), keys.LabDeriver("payee")
	payerChain, payeeChain := chainOver(n, &lagging{t: n.c.Tracker()}), chainOver(n, &lagging{t: n.c.Tracker()})
	w := &Wallet{D: payerD, W: &fakeWallet{c: n.c}, Budget: testNeed, Keep: payerChain.Remember}
	r := newRig(t, ctx, payerD, payeeD, payerChain, payeeChain, w, reanchoring)
	block := func() {
		if _, err := n.c.Mine(); err != nil {
			t.Fatal(err)
		}
	}
	r.runReanchor(time.Minute, block, false)
	best := r.payee().Info()
	_, st := r.claim(chainOver(n, &lagging{t: n.c.Tracker()}), time.Minute, block)
	// R308: the claim takes the smallest commitment held that covers the
	// settled floor, not the best, and returns the rest to the payer.
	if st.Leg != 3 || st.Reason != "claim" || st.Cumulative < best.Floor || st.Cumulative >= best.BestCum || n.sentCount(st.Txid) != 1 {
		t.Fatalf("claim %+v, best %d, floor %d", st, best.BestCum, best.Floor)
	}
	reader := chainOver(n, &lagging{t: n.c.Tracker()})
	reader.ReadOnly, reader.Settler, reader.Status = true, nil, nil
	rep := r.auditChannel(reader, r.payeeState(), "reanchor", "reanchor", "commitment")
	if rep.PaidSat != best.Floor || rep.ReturnedSat != st.Cumulative-best.Floor {
		t.Fatalf("audit paid %d returned %d, floor %d, claimed %d", rep.PaidSat, rep.ReturnedSat, best.Floor, st.Cumulative)
	}
}

// TestReanchorWaitsForDepth: with a confirmation depth of three, a
// re-anchor mined in one block is not settled yet for the payer. Leg 2
// serves meanwhile, a payer whose header source is behind the block waits,
// and the next re-anchor is not proposed until the one before has its
// depth.
func TestReanchorWaitsForDepth(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	n := newNetwork(t, 35)
	payerD, payeeD := keys.LabDeriver("payer"), keys.LabDeriver("payee")
	payerHS := &lagging{t: n.c.Tracker()}
	payerChain, payeeChain := chainOver(n, payerHS), chainOver(n, &lagging{t: n.c.Tracker()})
	w := &Wallet{D: payerD, W: &fakeWallet{c: n.c}, Budget: testNeed, Keep: payerChain.Remember}
	r := newRig(t, ctx, payerD, payeeD, payerChain, payeeChain, w, reanchoring, func(c *contract.Contract, _ *station.Policy) {
		c.Settlement.ConfirmationDepth = 3
	})
	block := func() {
		if _, err := n.c.Mine(); err != nil {
			t.Fatal(err)
		}
	}
	r.until("leg 1 funded on both sides", time.Minute, func() bool {
		return legState(r.payer.Info(), 1) == "funded" && len(r.sv.Stations()) == 1 && legState(r.payee().Info(), 1) == "funded"
	}, block)
	var p uint64
	for len(r.payee().Info().Settlements) < 1 {
		if p == 6 {
			t.Fatalf("no re-anchor: payee %+v", r.payee().Info())
		}
		p++
		r.period(p, 400_000)
	}
	// One block: the re-anchor is mined, one deep.
	block()
	r.step()
	pi := r.payer.Info()
	if len(pi.Settlements) != 0 || !pi.Pending || legState(pi, 1) != "reanchored" || pi.ActiveLeg != 2 {
		t.Fatalf("one block deep: payer %+v", pi)
	}
	// Leg 2 serves, and the payee asks to settle it, while leg 1's
	// settlement is still short of depth: no second re-anchor yet.
	for i := 0; i < 2; i++ {
		p++
		r.period(p, 400_000)
	}
	pi, qi := r.payer.Info(), r.payee().Info()
	if pi.BestCum != qi.BestCum || qi.ActiveLeg != 2 || len(qi.Settlements) != 1 || len(pi.Settlements) != 0 || qi.Reanchor != "" || len(pi.Legs) != 2 {
		t.Fatalf("short of depth: payer %+v payee %+v", pi, qi)
	}
	// Two more blocks, but the payer's header source has not seen them.
	payerHS.setCap(n.c.Height())
	block()
	block()
	r.step()
	if pi = r.payer.Info(); len(pi.Settlements) != 0 || !pi.Pending {
		t.Fatalf("header source behind: payer %+v", pi)
	}
	payerHS.setCap(0)
	r.until("the second re-anchor", time.Minute, func() bool {
		return len(r.payer.Info().Settlements) >= 1 && len(r.payee().Info().Settlements) == 2
	}, func() {})
	pi, qi = r.payer.Info(), r.payee().Info()
	if !pi.Settlements[0].Verified || qi.Settlements[1].Reason != "reanchor" || qi.ActiveLeg != 3 || pi.ActiveLeg != 3 {
		t.Fatalf("after depth: payer %+v payee %+v", pi, qi)
	}
}
