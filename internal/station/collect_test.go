package station

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/reconcile"
	"github.com/lightwebinc/bflow/internal/summary"
)

func TestParseRetention(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]Retention{
		"0": {}, "": {}, "forever": {Forever: true}, "144b": {Blocks: 144}, "12blocks": {Blocks: 12},
		"720h": {For: 720 * time.Hour}, "30d": {For: 30 * 24 * time.Hour},
	} {
		got, err := ParseRetention(in)
		if err != nil || got != want {
			t.Errorf("%q: %+v %v", in, got, err)
		}
	}
	for _, in := range []string{"-1h", "xb", "soon"} {
		if _, err := ParseRetention(in); err == nil {
			t.Errorf("%q accepted", in)
		}
	}
}

// collectRig is a channel run until its first settlement is buried below
// several later reconciled periods, the stations collecting only when
// asked.
func collectRig(t *testing.T, mutate func(*contract.Contract)) (*rig, uint64) {
	t.Helper()
	r := newRig(t, func(c *contract.Contract) {
		c.Enforcement.DisputeWindowSec = 60
		if mutate != nil {
			mutate(c)
		}
	})
	r.qcfg.Policy.CollectEvery, r.pcfg.Policy.CollectEvery = -1, -1
	r.start()
	var n uint64
	r.run(&n, func() bool {
		st := r.payee().Info().Settlements
		return len(st) >= 1 && r.payee().Info().Reconciled >= st[0].Period+collectKeepRecent+2
	})
	return r, r.payee().Info().Settlements[0].Period
}

// floor reports whether period n of s is past the floor at now.
func floor(s *Station, ctx context.Context, n uint64, now time.Time) (bool, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pastFloorLocked(&floorCheck{ctx: ctx, now: now, buried: map[string]bool{}}, n)
}

// TestFloorConditions: each condition of the floor holds a period back on
// its own, and the period is collectable once none does.
func TestFloorConditions(t *testing.T) {
	t.Parallel()
	r, n := collectRig(t, nil)
	q := r.payee()
	later := r.clock.Now().Add(24 * time.Hour)
	expect := func(name string, want bool) {
		t.Helper()
		if ok, why := floor(q, r.ctx, n, later); ok != want {
			t.Fatalf("%s: period %d past the floor %v (%s), want %v", name, n, ok, why, want)
		}
	}
	// A slow chain: a day passes on the clock, no block comes. The
	// settlement sits at confirmation_depth, short of the reorg margin.
	expect("slow chain", false)
	if ok, _ := floor(q, r.ctx, n, r.clock.Now()); ok {
		t.Fatal("inside the dispute window")
	}
	if err := r.chain.MineEmpty(int(DefaultReorgMargin)); err != nil {
		t.Fatal(err)
	}
	expect("buried", true)
	// Inside the dispute window, buried or not.
	q.mu.Lock()
	depthAt, _ := time.Parse(time.RFC3339, q.snap.Settlements[0].DepthAt)
	q.mu.Unlock()
	if ok, _ := floor(q, r.ctx, n, depthAt.Add(30*time.Second)); ok {
		t.Fatal("past the floor inside its dispute window")
	}
	if ok, _ := floor(q, r.ctx, n, depthAt.Add(-time.Second)); ok {
		t.Fatal("past the floor before its dispute window opened")
	}
	// A reorganization deeper than the settlement takes it off the chain:
	// the count starts again once it is mined again.
	if err := r.chain.Reorg(int(DefaultReorgMargin) + int(q.c.Settlement.ConfirmationDepth) + 1); err != nil {
		t.Fatal(err)
	}
	expect("reorganized", false)
	if err := r.chain.MineEmpty(1); err != nil {
		t.Fatal(err)
	}
	expect("mined again, shallow", false)
	if err := r.chain.MineEmpty(int(DefaultReorgMargin) + int(q.c.Settlement.ConfirmationDepth)); err != nil {
		t.Fatal(err)
	}
	expect("buried again", true)
	with := func(name string, edit func(), undo func()) {
		t.Helper()
		q.mu.Lock()
		edit()
		q.mu.Unlock()
		expect(name, false)
		q.mu.Lock()
		undo()
		q.mu.Unlock()
		expect(name+" cleared", true)
	}
	st := q.Info().Settlements[0]
	with("credit not returned", func() {
		q.snap.Credits = append(q.snap.Credits, CreditRec{Leg: st.Leg, Seq: st.Seq, OwedSat: 500})
	}, func() { q.snap.Credits = q.snap.Credits[:len(q.snap.Credits)-1] })
	with("owed return not announced", func() {
		q.snap.Credits = append(q.snap.Credits, CreditRec{Leg: st.Leg, Seq: st.Seq})
		q.snap.Owed = append(q.snap.Owed, OwedReturn{Leg: st.Leg, Rec: len(q.snap.Credits) - 1})
	}, func() {
		q.snap.Credits, q.snap.Owed = q.snap.Credits[:len(q.snap.Credits)-1], q.snap.Owed[:len(q.snap.Owed)-1]
	})
	last := q.Info().Reconciled
	open, _ := json.Marshal(map[string]any{"flagged_periods": []uint64{n, last}})
	with("open dispute", func() { q.snap.Disputes = append(q.snap.Disputes, open) },
		func() { q.snap.Disputes = q.snap.Disputes[:len(q.snap.Disputes)-1] })
	with("open flag", func() { q.snap.FlaggedN = append(q.snap.FlaggedN, n, last) },
		func() { q.snap.FlaggedN = q.snap.FlaggedN[:len(q.snap.FlaggedN)-2] })
	closed, _ := json.Marshal(map[string]any{"flagged_periods": []uint64{n}})
	q.mu.Lock()
	q.snap.Disputes = append(q.snap.Disputes, closed)
	q.mu.Unlock()
	expect("a dispute whose window has passed", true)
	with("re-anchor pending", func() { q.snap.ReanchorWatch = &reWatch{Leg: 1} }, func() { q.snap.ReanchorWatch = nil })
	with("retention blocks", func() { q.cfg.Policy.Retain.Blocks = 1_000 }, func() { q.cfg.Policy.Retain.Blocks = 0 })
	with("retention time", func() { q.cfg.Policy.Retain.For = 48 * time.Hour }, func() { q.cfg.Policy.Retain.For = 0 })

	// Net settlement: the same station read as a net-settle payer half.
	p := r.payer
	p.mu.Lock()
	orig := p.c
	nc := *orig
	nc.Arrangement.Discipline = contract.DisciplineNetSettle
	p.c = &nc
	p.snap.NetNext = last + 1
	p.snap.NetSettled = map[uint64]string{st.Period: st.Txid}
	p.mu.Unlock()
	defer func() { p.mu.Lock(); p.c = orig; p.mu.Unlock() }()
	// Not linked to a paid half yet: nothing is collected.
	if ok, why := floor(p, r.ctx, n, later); ok || why != "the paid half is not linked yet" {
		t.Fatalf("net, unlinked: %v %q", ok, why)
	}
	// The payee station stands in for the paid half, whose inbox the
	// payer half reads.
	p.mu.Lock()
	p.peerInbox = &q.inboxFrom
	p.mu.Unlock()
	pexpect := func(name string, want bool) {
		t.Helper()
		if ok, why := floor(p, r.ctx, n, later); ok != want {
			t.Fatalf("net %s: period %d past the floor %v (%s), want %v", name, n, ok, why, want)
		}
	}
	pexpect("final and buried", true)
	pwith := func(name string, edit, undo func()) {
		t.Helper()
		p.mu.Lock()
		edit()
		p.mu.Unlock()
		pexpect(name, false)
		p.mu.Lock()
		undo()
		p.mu.Unlock()
		pexpect(name+" cleared", true)
	}
	pwith("late try", func() { p.snap.NetLate = append(p.snap.NetLate, &netLate{Period: n, Try: 2}) },
		func() { p.snap.NetLate = nil })
	pwith("unmined try", func() {
		if p.snap.Net == nil {
			p.snap.Net = map[uint64]*netRec{}
		}
		p.snap.Net[n] = &netRec{Period: n, State: "sent"}
	}, func() { delete(p.snap.Net, n) })
	pwith("ledger behind", func() { p.snap.NetNext = n }, func() { p.snap.NetNext = last + 1 })
	pwith("credit open", func() {
		p.snap.NetCreditOwn = 700
		p.snap.NetCreditTaken = append(p.snap.NetCreditTaken, netCredit{Period: n, Sat: 700, Try: 2})
	}, func() { p.snap.NetCreditOwn, p.snap.NetCreditTaken = 0, nil })
	// A proof waits in the paid half's inbox (planted there, not on the
	// payer half).
	pwith("proof not judged", func() {
		q.mu.Lock()
		q.snap.NetInbox = map[string]string{netInboxKey(n, st.Txid): "00"}
		q.noteInboxLocked()
		q.mu.Unlock()
	}, func() {
		q.mu.Lock()
		q.snap.NetInbox = nil
		q.noteInboxLocked()
		q.mu.Unlock()
	})
	pwith("credited try not buried", func() {
		p.snap.NetCredited = append(p.snap.NetCredited, netCredit{Period: n, Sat: 700, Try: 2, Txid: strings.Repeat("ab", 32)})
	}, func() { p.snap.NetCredited = nil })
	pwith("dust credit not written off", func() { p.snap.NetCreditPeer = 10 }, func() { p.snap.NetCreditPeer = 0 })
	pwith("credit return not announced", func() { p.snap.NetReturns = []netReturn{{N: 1, Sat: 700, Txid: st.Txid}} },
		func() { p.snap.NetReturns = nil })
	pwith("no net transaction", func() { p.snap.NetSettled = nil },
		func() { p.snap.NetSettled = map[uint64]string{st.Period: st.Txid} })
	// No settling transaction at all: past expires_at plus the dispute
	// window, nothing can settle the period any more.
	p.mu.Lock()
	p.snap.NetSettled = nil
	end := p.c.End().Add(time.Duration(p.c.Enforcement.DisputeWindowSec) * time.Second)
	p.mu.Unlock()
	if ok, why := floor(p, r.ctx, n, end.Add(-time.Second)); ok {
		t.Fatalf("net, no settling transaction, before expiry: past the floor (%s)", why)
	}
	if ok, why := floor(p, r.ctx, n, end); !ok {
		t.Fatalf("net, no settling transaction, past expiry: %s", why)
	}
}

// TestCollectKeepsRecent: the last collectKeepRecent reconciled periods
// are never collected, whatever the floor says: with a dispute window of
// 0 and every period past the floor, collection stops short of them.
func TestCollectKeepsRecent(t *testing.T) {
	t.Parallel()
	r, _ := collectRig(t, func(c *contract.Contract) { c.Enforcement.DisputeWindowSec = 0 })
	if err := r.chain.MineEmpty(int(DefaultReorgMargin)); err != nil {
		t.Fatal(err)
	}
	q := r.payee()
	q.mu.Lock()
	far := q.c.End().Add(time.Hour)
	q.cfg.Now = func() time.Time { return far }
	q.mu.Unlock()
	through, err := q.Collect(r.ctx)
	last := q.Info().Reconciled
	const keep = 4 // the rule, not the constant: a changed constant fails here
	if err != nil || through == 0 || through+keep > last {
		t.Fatalf("collected through %d of %d (keep %d): %v", through, last, keep, err)
	}
	for n := through + 1; n <= last; n++ {
		if ok, why := floor(q, r.ctx, n, far); !ok {
			t.Fatalf("period %d is not past the floor (%s): the test does not isolate the rule", n, why)
		}
	}
}

// tamperCkptSeqs copies the state at path with its checkpoint's
// recorded summary hashes changed, signed again with d, and returns the
// copy's path.
func tamperCkptSeqs(t *testing.T, path string, d keys.Deriver, ch keys.ChannelID) string {
	t.Helper()
	sf, err := readState(path)
	if err != nil || sf.Snap.Ckpt == nil {
		t.Fatalf("state: %v", err)
	}
	b, err := os.ReadFile(filepath.Join(sumDir(path), sf.Snap.Ckpt.Hash))
	if err != nil {
		t.Fatal(err)
	}
	var f ckptFile
	var body ckptBody
	if json.Unmarshal(b, &f) != nil || json.Unmarshal(f.Body, &body) != nil {
		t.Fatal("checkpoint")
	}
	n := 0
	for i := range body.Periods {
		for k := range body.Periods[i].Seqs {
			body.Periods[i].Seqs[k] = strings.Repeat("00", 32)
			n++
		}
	}
	if n == 0 {
		t.Fatal("the checkpoint records no summary hash")
	}
	bb, _ := json.Marshal(body)
	bs := sha256.Sum256(bb)
	var head ckptHead
	if json.Unmarshal(f.Head, &head) != nil {
		t.Fatal("head")
	}
	head.BodyBytes, head.BodySHA256 = len(bb), hex.EncodeToString(bs[:])
	hb, err := canon.Marshal(head)
	if err != nil {
		t.Fatal(err)
	}
	sig, err := keys.SignCheckpoint(d, ch, hb)
	if err != nil {
		t.Fatal(err)
	}
	fb, _ := json.Marshal(ckptFile{Head: hb, Sig: hex.EncodeToString(sig), Body: bb})
	fs := sha256.Sum256(fb)
	ref := map[string]any{"hash": hex.EncodeToString(fs[:]), "bytes": len(fb), "through": sf.Snap.Ckpt.Through}
	out := editState(t, path, func(m map[string]any) { m["snap"].(map[string]any)["ckpt"] = ref })
	if err := os.MkdirAll(sumDir(out), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sumDir(out), ref["hash"].(string)), fb, 0o600); err != nil {
		t.Fatal(err)
	}
	return out
}

// stateOps is the journal of a state file.
func stateOps(t *testing.T, path string) []op {
	t.Helper()
	sf, err := readState(path)
	if err != nil {
		t.Fatal(err)
	}
	return sf.Ops
}

// TestCollectRestoreAuditAgent: both stations collect, restart from the
// checkpoint, carry on, and audit; an agent reading the compacted tee
// from its first record follows the channel.
func TestCollectRestoreAuditAgent(t *testing.T) {
	t.Parallel()
	for _, v := range []struct {
		name   string
		mutate func(*contract.Contract)
	}{
		{"v3", nil},
		{"v4", func(c *contract.Contract) { c.Version = contract.Version4; c.Enforcement.StaleWindows = 1 }},
		{"v5", func(c *contract.Contract) { netV5(c); c.Enforcement.StaleWindows = 1 }},
	} {
		t.Run(v.name, func(t *testing.T) {
			t.Parallel()
			collectRestoreAuditAgent(t, v.mutate)
		})
	}
}

func collectRestoreAuditAgent(t *testing.T, mutate func(*contract.Contract)) {
	r, _ := collectRig(t, mutate)
	if err := r.chain.MineEmpty(int(DefaultReorgMargin)); err != nil {
		t.Fatal(err)
	}
	r.wait(10 * time.Minute)
	q := r.payee()
	before := len(stateOps(t, r.payeeState()))
	qt, err := q.Collect(r.ctx)
	if err != nil || qt == 0 {
		t.Fatalf("payee collected through %d: %v", qt, err)
	}
	pt, err := r.payer.Collect(r.ctx)
	if err != nil || pt == 0 {
		t.Fatalf("payer collected through %d: %v", pt, err)
	}
	ops := stateOps(t, r.payeeState())
	for _, o := range ops {
		if o.K == opIngest || o.K == opMeterClose || (o.K == opReconcile && o.N <= qt) {
			t.Fatalf("journal still holds %s %d after collecting through %d", o.K, o.N, qt)
		}
	}
	if len(ops) >= before {
		t.Fatalf("journal %d entries, %d before", len(ops), before)
	}
	// A second run with nothing new keeps the same checkpoint.
	if again, err := q.Collect(r.ctx); err != nil || again != qt {
		t.Fatalf("again: %d %v", again, err)
	}
	ph, _ := r.payer.Reconciled(r.payer.Info().Reconciled)
	r.restart()
	if got := r.payee().Collected(); got != qt {
		t.Fatalf("payee restored collected through %d, want %d", got, qt)
	}
	if h, _ := r.payer.Reconciled(r.payer.Info().Reconciled); h != ph {
		t.Fatal("the payer restored another reconciled summary")
	}
	seq := r.payer.Info().BestSeq
	n := r.payer.Info().Reconciled
	for i := 0; i < 3; i++ {
		n++
		r.period(n, 2_000_000, 10_000)
	}
	pi, qi := r.payer.Info(), r.payee().Info()
	if pi.Reconciled != n || qi.Reconciled != n || pi.BestSeq <= seq || pi.BestCum != qi.BestCum {
		t.Fatalf("after restore: payer %+v payee %+v", pi, qi)
	}
	a, _ := r.payer.Reconciled(n)
	b, _ := r.payee().Reconciled(n)
	if a != b {
		t.Fatal("the two sides reconciled different summaries after collection")
	}
	for name, path := range map[string]string{"payee": r.payeeState(), "payer": r.pcfg.StatePath} {
		rep := r.audit(path)
		if !rep.OK() || rep.CollectedThrough == 0 || rep.Periods+rep.CollectedThrough != n {
			t.Fatalf("%s audit: collected %d periods %d findings %v", name, rep.CollectedThrough, rep.Periods, rep.Findings)
		}
	}
	// A checkpoint whose recorded summary hash is not what a settlement's
	// payload names is found, though the usage root still matches.
	if rep := r.audit(tamperCkptSeqs(t, r.payeeState(), r.qcfg.Deriver, r.payee().Channel())); rep.OK() ||
		!strings.Contains(strings.Join(rep.Findings, " "), "summary hash") || strings.Contains(strings.Join(rep.Findings, " "), "usage root is not collected") {
		t.Fatalf("a tampered checkpoint audits clean: %v", rep.Findings)
	}
	if _, err := AuditProve(r.payeeState(), r.qcfg.Schedules, 1, "egress"); err == nil {
		t.Fatal("a proof of a collected period")
	}
	// An agent from the first record of the compacted tee.
	q = r.payee()
	kinds := map[string]int{}
	for since := uint64(0); ; {
		recs := q.Tee(since, 0).Records
		if len(recs) == 0 {
			break
		}
		for _, rc := range recs {
			kinds[rc.Kind]++
		}
		since = recs[len(recs)-1].I
	}
	if kinds[teeGone] == 0 || kinds[teeCkpt] == 0 {
		t.Fatalf("the tee was not compacted: %v", kinds)
	}
	ag := newTestAgent(t, r, q)
	if err := ag.Follow(r.ctx); err != nil {
		t.Fatal(err)
	}
	h, ok := ag.Reconciled(n)
	if !ok || h != b || ag.Info().Since != q.Tee(0, 1).Last {
		t.Fatalf("agent: reconciled %v, since %d of %d", ok, ag.Info().Since, q.Tee(0, 1).Last)
	}
	if ag.Info().Refused["checkpoint"] != 0 {
		t.Fatalf("agent refused the checkpoint: %v", ag.Info().Refused)
	}
}

// TestCollectCrashBetween: a crash after the checkpoint is written and
// before the state naming it is saved restores from the old state, and
// the next collection sweeps the unnamed checkpoint.
func TestCollectCrashBetween(t *testing.T) {
	t.Parallel()
	r, _ := collectRig(t, nil)
	if err := r.chain.MineEmpty(int(DefaultReorgMargin)); err != nil {
		t.Fatal(err)
	}
	r.wait(10 * time.Minute)
	p := r.payer
	crash := errors.New("crash")
	p.mu.Lock()
	p.collectHook = func() error { return crash }
	p.mu.Unlock()
	if _, err := p.Collect(r.ctx); !errors.Is(err, crash) {
		t.Fatalf("collect: %v", err)
	}
	dir := sumDir(r.pcfg.StatePath)
	files := func() int {
		es, _ := os.ReadDir(dir)
		return len(es)
	}
	if files() != 1 {
		t.Fatalf("%d files after the crash, want the unnamed checkpoint", files())
	}
	sf, err := readState(r.pcfg.StatePath)
	if err != nil || sf.Snap.Ckpt != nil {
		t.Fatalf("the state names a checkpoint after the crash: %v", err)
	}
	r.restart()
	if files() != 0 {
		t.Fatalf("%d files after the restore, want the unnamed checkpoint swept", files())
	}
	through, err := r.payer.Collect(r.ctx)
	if err != nil || through == 0 || files() != 1 {
		t.Fatalf("collect after the crash: %d %v, %d files", through, err, files())
	}
	r.restart()
	if r.payer.Collected() != through {
		t.Fatal("not restored from the checkpoint")
	}
	// A save that fails leaves the old state and journal in memory.
	n := r.payer.Info().Reconciled
	for i := 0; i < 3; i++ {
		n++
		r.period(n, 2_000_000, 10_000)
	}
	if err := r.chain.MineEmpty(int(DefaultReorgMargin) + 4); err != nil {
		t.Fatal(err)
	}
	r.wait(10 * time.Minute)
	p = r.payer
	p.mu.Lock()
	opsBefore := len(p.ops)
	p.saveFail = func() bool { return true }
	p.mu.Unlock()
	if _, err := p.Collect(r.ctx); err == nil {
		t.Skip("nothing new to collect")
	}
	p.mu.Lock()
	kept, ref := len(p.ops), p.snap.Ckpt
	p.saveFail = nil
	p.mu.Unlock()
	if kept != opsBefore || ref == nil || ref.Through != through {
		t.Fatalf("a failed save changed the station: %d ops (was %d), checkpoint %+v", kept, opsBefore, ref)
	}
}

// TestCollectSaveFailLeavesTee: the payee's tee is compacted only after
// the state naming the checkpoint is saved, so a failed save leaves the
// tee whole.
func TestCollectSaveFailLeavesTee(t *testing.T) {
	t.Parallel()
	r, _ := collectRig(t, nil)
	if err := r.chain.MineEmpty(int(DefaultReorgMargin)); err != nil {
		t.Fatal(err)
	}
	r.wait(10 * time.Minute)
	q := r.payee()
	q.mu.Lock()
	q.saveFail = func() bool { return true }
	q.mu.Unlock()
	if _, err := q.Collect(r.ctx); err == nil {
		t.Fatal("collected with a failing save")
	}
	q.mu.Lock()
	q.saveFail = nil
	q.mu.Unlock()
	for _, rc := range q.Tee(0, 0).Records {
		if rc.Kind == teeCkpt || rc.Kind == teeGone {
			t.Fatalf("the tee was compacted (%s) by a collection whose save failed", rc.Kind)
		}
	}
	if got, err := q.Collect(r.ctx); err != nil || got == 0 {
		t.Fatalf("collected through %d after the save works: %v", got, err)
	}
}

// TestCollectForever: retention forever never collects.
func TestCollectForever(t *testing.T) {
	t.Parallel()
	r, _ := collectRig(t, nil)
	_ = r.chain.MineEmpty(int(DefaultReorgMargin))
	r.wait(10 * time.Minute)
	r.payer.mu.Lock()
	r.payer.cfg.Policy.Retain = Retention{Forever: true}
	r.payer.mu.Unlock()
	if got, err := r.payer.Collect(r.ctx); err != nil || got != 0 {
		t.Fatalf("forever collected through %d: %v", got, err)
	}
}

// TestReconcilerStateRoundTrip: a reconciler imported from another's
// export reconciles the next period to the same result.
func TestReconcilerStateRoundTrip(t *testing.T) {
	t.Parallel()
	r, _ := collectRig(t, nil)
	q := r.payee()
	q.mu.Lock()
	defer q.mu.Unlock()
	st, err := q.rec.Export()
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(st)
	var back reconcile.State
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatal(err)
	}
	other, err := reconcile.New(q.recCfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := other.Import(&back); err != nil {
		t.Fatal(err)
	}
	st2, _ := other.Export()
	b2, _ := json.Marshal(st2)
	if string(b) != string(b2) {
		t.Fatal("export, import, export differ")
	}
	ms := q.m.Export()
	mb, _ := json.Marshal(ms)
	if err := q.m.Import(ms); err != nil {
		t.Fatal(err)
	}
	mb2, _ := json.Marshal(q.m.Export())
	if string(mb) != string(mb2) {
		t.Fatal("meter export, import, export differ")
	}
	_ = filepath.Join
}

func newTestAgent(t *testing.T, r *rig, q *Station) *Agent {
	t.Helper()
	ag, err := NewAgent(AgentConfig{Payee: keys.LabKey("payee").PubKey(), Channel: q.Channel(), Schedules: r.qcfg.Schedules,
		Tee: stationTee{st: q}, Now: r.clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	return ag
}

// dirBytes is the bytes of a station's state file and everything beside it
// (pages, checkpoint, tee).
func dirBytes(t *testing.T, statePath string) int64 {
	t.Helper()
	var total int64
	for _, p := range []string{statePath, teePath(statePath)} {
		if fi, err := os.Stat(p); err == nil {
			total += fi.Size()
		}
	}
	es, _ := os.ReadDir(sumDir(statePath))
	for _, e := range es {
		if fi, err := e.Info(); err == nil {
			total += fi.Size()
		}
	}
	return total
}

// TestCollectDiskBounded: a version 5 channel of paged periods, collected
// by the stations' own steps at retention 0, holds about the same disk
// at its last period as half way. BFLOW_COLLECT_FLOWS and
// BFLOW_COLLECT_PERIODS set the size (defaults 1,500 flows, 16 periods);
// the disk per period is logged.
func TestCollectDiskBounded(t *testing.T) {
	sizeTest(t)
	t.Parallel()
	flows, periods := 1_500, uint64(16)
	if v := os.Getenv("BFLOW_COLLECT_FLOWS"); v != "" {
		flows, _ = strconv.Atoi(v)
	}
	if v := os.Getenv("BFLOW_COLLECT_PERIODS"); v != "" {
		periods, _ = strconv.ParseUint(v, 10, 64)
	}
	r := newRig(t, func(c *contract.Contract) {
		*c = *summary.ExampleContract("collect "+t.Name(), contract.SchemaFlow5V1, []string{netLinkID}, []string{contract.DirEgress})
		c.Enforcement.StaleWindows = 1
		c.Enforcement.DisputeWindowSec = 60
		netV5(c)
	})
	r.qcfg.Policy.CollectEvery, r.pcfg.Policy.CollectEvery = time.Second, time.Second
	r.start()
	c := r.payer.Contract()
	var at10 int64
	var peak int64
	start := time.Now()
	for n := uint64(1); n <= periods; n++ {
		for _, st := range []*Station{r.payer, r.payee()} {
			if _, err := st.Ingest(flowsReading(c, netLinkID, n, flows, 1000)); err != nil {
				t.Fatal(err)
			}
		}
		_, end, _ := summary.PeriodBounds(c, n)
		r.clock.Set(end.Add(3 * time.Second))
		r.step()
		if err := r.chain.MineEmpty(int(DefaultReorgMargin)); err != nil {
			t.Fatal(err)
		}
		r.step()
		disk := dirBytes(t, r.pcfg.StatePath) + dirBytes(t, r.payeeState())
		peak = max(peak, disk)
		if n == periods/2 {
			at10 = disk
		}
		t.Logf("period %d: %d flows, disk %.1f MB (payer collected through %d, payee %d)", n, flows, float64(disk)/1e6, r.payer.Collected(), r.payee().Collected())
	}
	end := dirBytes(t, r.pcfg.StatePath) + dirBytes(t, r.payeeState())
	t.Logf("%d periods of %d flows in %s: disk %.1f MB at period %d, %.1f MB at the end, peak %.1f MB", periods, flows, time.Since(start).Round(time.Second), float64(at10)/1e6, periods/2, float64(end)/1e6, float64(peak)/1e6)
	if r.payer.Collected() == 0 || r.payee().Collected() == 0 {
		t.Fatalf("nothing collected: payer %d payee %d", r.payer.Collected(), r.payee().Collected())
	}
	if end > at10*13/10 {
		t.Fatalf("disk grew from %d to %d bytes between period %d and %d", at10, end, periods/2, periods)
	}
	// And the channel restarts and audits from what is left.
	ph, _ := r.payer.Reconciled(periods)
	r.restart()
	if h, _ := r.payer.Reconciled(periods); h != ph {
		t.Fatal("restored another reconciled summary")
	}
	r.payerClean()
	if rep := r.audit(r.payeeState()); !rep.OK() || rep.CollectedThrough == 0 {
		t.Fatalf("audit: %+v", rep.Findings)
	}
}
