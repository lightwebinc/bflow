package station

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/summary"
)

// stripProof is a chain that, while on, hands back a transaction's BEEF
// without its Merkle path (a chain that un-mined it before these headers
// noticed).
type stripProof struct {
	Chain
	on *atomic.Bool
}

func (c stripProof) AtomicBEEF(ctx context.Context, id chainhash.Hash) ([]byte, error) {
	b, err := c.Chain.AtomicBEEF(ctx, id)
	if err != nil || !c.on.Load() {
		return b, err
	}
	tx, err := transaction.NewTransactionFromBEEF(b)
	if err != nil {
		return nil, err
	}
	tx.MerklePath = nil
	return tx.AtomicBEEF(true)
}

// countSends counts the messages of type typ station st sends, and drops
// them when drop is set.
func countSends(st *Station, typ string, drop bool) *atomic.Int64 {
	n := new(atomic.Int64)
	st.mu.Lock()
	st.sendDrop = func(t string) bool {
		if t == typ {
			n.Add(1)
			return drop
		}
		return false
	}
	st.mu.Unlock()
	return n
}

// stepNoPayerAB steps every station but A's paying half of the a-b
// channel, which then closes no period (its METER_SUMMARY is missing).
func (l *netLink) stepNoPayerAB() {
	l.t.Helper()
	for i := 0; i < 3; i++ {
		l.ab.sv.Step(l.ctx)
		l.ba.sv.Step(l.ctx)
		l.ba.payer.Step(l.ctx)
		l.quiesce()
		for _, s := range []Sovereign{l.stA, l.stB} {
			if err := s.Step(l.ctx); err != nil {
				l.t.Fatal(err)
			}
		}
		l.quiesce()
	}
}

// TestRev6OwnSummaryUnbuildable: the peer's use spans more flows in one
// period than a METER_SUMMARY may carry (MaxMeterLeaves 2048; the meter
// takes 4096 keys). The payee's own summary of the period is never built:
// it says so once, naming the cause, and the period, never recorded, lapses
// the gate at its deadline (fail closed).
func TestRev6OwnSummaryUnbuildable(t *testing.T) {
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
	q := l.ab.payee(t) // B meters A's use
	var cum uint64
	for i := 0; i < summary.MaxMeterLeaves+1; i++ {
		cum += 1000
		r := netReading(l.ab.c, 1, 1000, 1000)
		lf := r.Leaves[0].Leaf.(leaf.Flow5V1)
		lf.Sport = uint16(10000 + i) //nolint:gosec // a test port
		r.Leaves[0].Leaf = lf
		r.UnitsCum, r.RecordID = cum, fmt.Sprintf("%s/1/%d", netLinkID, i)
		if _, err := q.Ingest(r); err != nil {
			t.Fatalf("ingest %d: %v", i, err)
		}
	}
	if _, err := l.ab.payer.Ingest(netReading(l.ab.c, 1, cum, cum)); err != nil {
		t.Fatal(err)
	}
	for _, st := range []*Station{l.ba.payer, l.ba.payee(t)} {
		if _, err := st.Ingest(netReading(l.ba.c, 1, 0, 0)); err != nil {
			t.Fatal(err)
		}
	}
	_, end, _ := summary.PeriodBounds(l.ab.c, 1)
	l.clock.Set(end.Add(3 * time.Second))
	l.period = 1
	l.step()
	for i := 0; i < sb*(1+sw)+1; i++ {
		l.mine(1)
	}
	st := l.stB.Paid.Gate().Status()
	if st.State != enforce.StateLapsed || st.Action != enforce.ActionDropped {
		t.Fatalf("not lapsed: %+v", st)
	}
	if n := countEvents(q, "summary_failed", "METER_SUMMARY cannot be built"); n != 1 {
		t.Fatalf("%d summary_failed events", n)
	}
	if n := len(l.stB.Ledger()); n != 0 {
		t.Fatalf("%d periods recorded", n)
	}
}

// TestRev6ReorgAfterGiveCount: the payer's transaction mines late (the
// give-up count already reached at the step that sees it mined), then a
// one-block reorg un-mines it. The payer puts it back to its chain (which
// holds it), never gives it up, and it mines again: final on both.
func TestRev6ReorgAfterGiveCount(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) { c.ExpiresAt = "2026-09-28T00:02:00Z" })
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	noMining(l.stA.Pays, l.stA.Paid, l.stB.Pays, l.stB.Paid)
	l.stA.Pays.SetWithhold(l.ctx, true)
	l.next(900_000, 300_000)
	l.next(0, 0)
	_, end, _ := summary.PeriodBounds(l.ab.c, 2)
	l.clock.Set(end.Add(time.Hour))
	l.step()
	l.mineToGive(2) // the lab wallet mines one block as it hands over the coin
	l.stA.Pays.SetWithhold(l.ctx, false)
	l.step() // built and put to the chain, not mined
	if v := l.view(l.stA, 1); v.State != netSent {
		t.Fatalf("setup sent: %+v", v)
	}
	if _, err := l.chain.Mine(); err != nil {
		t.Fatal(err)
	}
	l.step()
	va := l.view(l.stA, 1)
	if va.State != netMined {
		t.Fatalf("mined: %+v", va)
	}
	txid := va.Txid
	if err := l.chain.Reorg(1); err != nil {
		t.Fatal(err)
	}
	if id, err := chainhash.NewHashFromHex(txid); err != nil || l.chain.Evict(*id) != nil {
		t.Fatal("evict")
	}
	if err := l.chain.MineEmpty(1); err != nil {
		t.Fatal(err)
	}
	l.step()
	if v := l.view(l.stA, 1); v.State == netUnsettled {
		t.Fatalf("given up after the reorg: %+v", v)
	}
	if _, err := l.chain.Mine(); err != nil {
		t.Fatal(err)
	}
	l.mine(netBury)
	va, vb := l.view(l.stA, 1), l.view(l.stB, 1)
	l.mined(txid)
	if va.State != netSettled || vb.State != netSettled {
		t.Fatalf("payer %+v payee %+v", va, vb)
	}
}

// TestRev6HonestBoundaryJitter: an honest payer whose own meter puts 5% of
// period 1's bytes in period 2 (clock skew at the boundary), exact from
// period 2 on. The shortfall of period 1 is cured before it has stood the
// lapse distance: the payee's gate is never lapsed or dropped.
func TestRev6HonestBoundaryJitter(t *testing.T) {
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
		if _, err := l.ab.payee(t).Ingest(netReading(l.ab.c, n, l.ab.cum, 900_000)); err != nil {
			t.Fatal(err)
		}
		rep := l.ab.cum
		if n == 1 {
			rep = l.ab.cum / 100 * 95
		}
		if _, err := l.ab.payer.Ingest(netReading(l.ab.c, n, rep, rep-prev)); err != nil {
			t.Fatal(err)
		}
		prev = rep
		for _, st := range []*Station{l.ba.payer, l.ba.payee(t)} {
			if _, err := st.Ingest(netReading(l.ba.c, n, 0, 0)); err != nil {
				t.Fatal(err)
			}
		}
		_, end, _ := summary.PeriodBounds(l.ab.c, n)
		l.clock.Set(end.Add(3 * time.Second))
		l.period = n
		l.step()
		l.mine(1)
		st := l.stB.Paid.Gate().Status()
		if st.State == enforce.StateLapsed || st.Action == enforce.ActionDropped {
			t.Fatalf("period %d: gate %+v", n, st)
		}
	}
	if st := l.stB.Paid.Gate().Status(); st.State != enforce.StateFunded || st.Action != enforce.ActionFunded {
		t.Fatalf("not funded again: %+v", st)
	}
	if countEvents(l.stB.Paid, "net_short", "within tolerance") == 0 {
		t.Fatal("the shortfall was never seen and cured")
	}
}

// TestRev6RefusalDefeatsBackoff: a payee that refuses every proof each
// second draws at most one proof per half credit window for the refusals
// (the rest are counted and ignored), besides the proofs' own backoff.
func TestRev6RefusalDefeatsBackoff(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.next(900_000, 300_000)
	l.mine(netBury)
	va := l.view(l.stA, 1)
	if va.State != netSettled || !va.Acked {
		t.Fatalf("setup: %+v", va)
	}
	m, ok := netRefusedMsg(1, va.Txid, "test")
	if !ok {
		t.Fatal("refused message")
	}
	a := l.stA.Pays
	sent := countSends(a, channel.TypeNetSettlement, true) // never reaches the payee: no ack
	cw := enforce.TermsOf(l.ab.c).CreditWindow()
	steps := int(cw / time.Second) // a credit window of refusals, one a second
	for i := 0; i < steps; i++ {
		a.mu.Lock()
		a.onNetRefusedLocked(m.body)
		a.mu.Unlock()
		l.clock.Set(l.clock.Now().Add(time.Second))
		if err := l.stA.Step(l.ctx); err != nil {
			t.Fatal(err)
		}
	}
	// Two honored refusals (one per half window) and the backoff's own
	// sends after each: cw/16, cw/8, cw/4 apart, so at most four each.
	if n := sent.Load(); n > 8 {
		t.Fatalf("%d refusals in a credit window drew %d proofs", steps, n)
	}
	a.mu.Lock()
	ignored := a.netRefusedIgnored
	a.mu.Unlock()
	if ignored < uint64(steps-3) { //nolint:gosec // a test count
		t.Fatalf("%d of %d refusals ignored", ignored, steps)
	}
}

// TestRev6RefusalAfterIntervalSendsAtOnce: a refusal past half a credit
// window after the last honored one sends the proof at once, ahead of the
// proofs' own backoff.
func TestRev6RefusalAfterIntervalSendsAtOnce(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.next(900_000, 300_000)
	l.mine(netBury)
	va := l.view(l.stA, 1)
	m, ok := netRefusedMsg(1, va.Txid, "test")
	if !ok {
		t.Fatal("refused message")
	}
	a := l.stA.Pays
	sent := countSends(a, channel.TypeNetSettlement, true)
	cw := enforce.TermsOf(l.ab.c).CreditWindow()
	t0 := l.clock.Now()
	refuse := func() {
		a.mu.Lock()
		a.onNetRefusedLocked(m.body)
		a.mu.Unlock()
	}
	stepAt := func(d time.Duration) {
		l.clock.Set(t0.Add(d))
		if err := l.stA.Step(l.ctx); err != nil {
			t.Fatal(err)
		}
	}
	refuse()
	for _, d := range []time.Duration{0, cw / 16, 3 * cw / 16, 7 * cw / 16} { // the backoff's sends: the next is due at 15cw/16
		stepAt(d)
	}
	before := sent.Load()
	if before != 4 {
		t.Fatalf("setup: %d sends", before)
	}
	stepAt(cw/2 + time.Second)
	if n := sent.Load(); n != before {
		t.Fatalf("sent before its backoff without a refusal: %d", n)
	}
	refuse()
	stepAt(cw/2 + 2*time.Second)
	if n := sent.Load(); n != before+1 {
		t.Fatalf("a refusal past the interval: %d sends, want %d", n, before+1)
	}
}

// TestRev6RefuseAgainBounded: the payee repeats NET_REFUSED for at most
// netSendsPerStep periods a step, each with backoff.
func TestRev6RefuseAgainBounded(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	b := l.stB.Pays
	b.mu.Lock()
	defer b.mu.Unlock()
	const n = netSendsPerStep + 2
	if b.snap.Net == nil {
		b.snap.Net = map[uint64]*netRec{}
	}
	for p := uint64(1); p <= n; p++ {
		b.snap.Net[p] = &netRec{Period: p, State: netAwait, Refused: strings.Repeat("ab", 32), Payer: "a"}
	}
	now := l.clock.Now()
	if got := len(b.refuseAgainLocked(now)); got != netSendsPerStep {
		t.Fatalf("first step: %d refusals", got)
	}
	if got := len(b.refuseAgainLocked(now)); got != n-netSendsPerStep {
		t.Fatalf("second step: %d refusals", got)
	}
	if got := len(b.refuseAgainLocked(now)); got != 0 {
		t.Fatalf("third step, inside the backoff: %d refusals", got)
	}
}

// withheldOwe sets up a link whose payer A owes period 1 and withholds it,
// past the contract's last period (2).
func withheldOwe(t *testing.T) *netLink {
	t.Helper()
	l := newNetLink(t, func(c *contract.Contract) { c.ExpiresAt = "2026-09-28T00:02:00Z" })
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.stA.Pays.SetWithhold(l.ctx, true)
	return l
}

// TestRev6StalledTipGivesNothingUp: past the final period, a tip that
// does not move counts nothing, however many steps and however long.
func TestRev6StalledTipGivesNothingUp(t *testing.T) {
	t.Parallel()
	l := withheldOwe(t)
	l.next(900_000, 300_000)
	l.next(0, 0)
	_, end, _ := summary.PeriodBounds(l.ab.c, 2)
	l.clock.Set(end.Add(time.Hour))
	for i := 0; i < 3*payerGive(l.ab.c); i++ {
		l.clock.Set(l.clock.Now().Add(time.Hour))
		l.step()
	}
	if v := l.view(l.stA, 1); v.State != netOwe {
		t.Fatalf("given up on a stalled tip: %+v", v)
	}
}

// TestRev6CountStartsAtFinalEnd: blocks before the final period's end
// count nothing toward giving up.
func TestRev6CountStartsAtFinalEnd(t *testing.T) {
	t.Parallel()
	l := withheldOwe(t)
	l.next(900_000, 300_000)
	for i := 0; i < payerGive(l.ab.c)+2; i++ { // period 2 runs
		l.mine(1)
	}
	l.next(0, 0)
	l.clock.Set(l.clock.Now().Add(time.Hour))
	l.mine(1)
	if v := l.view(l.stA, 1); v.State != netOwe {
		t.Fatalf("counted before the final end: %+v", v)
	}
	l.mineToGive(1)
	if v := l.view(l.stA, 1); v.State != netOwe {
		t.Fatalf("one block before the bound: %+v", v)
	}
	l.mine(1)
	if v := l.view(l.stA, 1); v.State != netUnsettled {
		t.Fatalf("past the bound: %+v", v)
	}
}

// TestRev6CloseCompletesUnrecordedFinal: the final period is never
// recorded (the peer's summary of it never comes); the payer still counts
// from the final period's end and gives its unmined period up.
func TestRev6CloseCompletesUnrecordedFinal(t *testing.T) {
	t.Parallel()
	l := withheldOwe(t)
	l.next(900_000, 300_000)
	l.period = 2
	for _, h := range []*netHalf{l.ab, l.ba} {
		for _, st := range []*Station{h.payer, h.payee(t)} {
			if _, err := st.Ingest(netReading(h.c, 2, h.cum, 0)); err != nil {
				t.Fatal(err)
			}
		}
	}
	_, end, _ := summary.PeriodBounds(l.ab.c, 2)
	l.clock.Set(end.Add(time.Hour))
	l.stepNoPayerAB()
	for i := 0; i < payerGive(l.ab.c)+1; i++ {
		if err := l.chain.MineEmpty(1); err != nil {
			t.Fatal(err)
		}
		l.stepNoPayerAB()
	}
	if through, _ := l.stA.NetThrough(); through != 1 {
		t.Fatalf("payer through %d", through)
	}
	if v := l.view(l.stA, 1); v.State != netUnsettled {
		t.Fatalf("never given up: %+v", v)
	}
}

// TestRev6TipDropKeepsCount: a tip that drops (a reorg) neither counts nor
// resets the count: only tips higher than any read before count.
func TestRev6TipDropKeepsCount(t *testing.T) {
	t.Parallel()
	l := withheldOwe(t)
	l.next(900_000, 300_000)
	l.next(0, 0)
	_, end, _ := summary.PeriodBounds(l.ab.c, 2)
	l.clock.Set(end.Add(time.Hour))
	l.step()
	l.mineToGive(3)
	if err := l.chain.Reorg(1); err != nil {
		t.Fatal(err)
	}
	l.step()
	l.mine(1) // back to the highest tip: no count
	l.mine(1)
	l.mine(1)
	if v := l.view(l.stA, 1); v.State != netOwe {
		t.Fatalf("one block before the bound: %+v", v)
	}
	l.mine(1)
	if v := l.view(l.stA, 1); v.State != netUnsettled {
		t.Fatalf("past the bound: %+v", v)
	}
}

// TestRev6ResendPastGiveCount: a mined period the peer has not
// acknowledged is still sent once the give-up count has passed.
func TestRev6ResendPastGiveCount(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) { c.ExpiresAt = "2026-09-28T00:02:00Z" })
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	sent := countSends(l.stA.Pays, channel.TypeNetSettlement, true) // never acknowledged
	l.next(900_000, 300_000)
	l.next(0, 0)
	_, end, _ := summary.PeriodBounds(l.ab.c, 2)
	l.clock.Set(end.Add(time.Hour))
	l.step()
	l.mineToGive(0)
	l.mine(2)
	if v := l.view(l.stA, 1); v.State != netSettled || v.Acked {
		t.Fatalf("setup: %+v", v)
	}
	before := sent.Load()
	l.clock.Set(l.clock.Now().Add(enforce.TermsOf(l.ab.c).CreditWindow()))
	l.step()
	if sent.Load() == before {
		t.Fatal("no proof sent past the give-up count")
	}
}

// TestRev6NoProofNoSend: a BEEF its chain hands back without a proof never
// leaves (it would push a good proof out of the payee's inbox).
func TestRev6NoProofNoSend(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.next(900_000, 300_000)
	l.mine(1)
	va := l.view(l.stA, 1)
	if va.State != netMined && va.State != netSettled {
		t.Fatalf("setup: %+v", va)
	}
	on := new(atomic.Bool)
	setChain(l.stA.Pays, func(c Chain) Chain { return stripProof{Chain: c, on: on} })
	sent := countSends(l.stA.Pays, channel.TypeNetSettlement, true)
	m, _ := netRefusedMsg(1, va.Txid, "test")
	a := l.stA.Pays
	on.Store(true)
	a.mu.Lock()
	a.onNetRefusedLocked(m.body)
	a.mu.Unlock()
	if err := l.stA.Step(l.ctx); err != nil {
		t.Fatal(err)
	}
	if n := sent.Load(); n != 0 {
		t.Fatalf("%d BEEFs without a proof sent", n)
	}
	on.Store(false)
	if err := l.stA.Step(l.ctx); err != nil {
		t.Fatal(err)
	}
	if n := sent.Load(); n != 1 {
		t.Fatalf("%d proofs sent once the chain gives one", n)
	}
}

// TestRev6DeadlineBaseEveryPeriod: every ended period gets its deadline
// base, recorded or not.
func TestRev6DeadlineBaseEveryPeriod(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	for n := uint64(1); n <= 3; n++ {
		_, end, _ := summary.PeriodBounds(l.ab.c, n)
		l.clock.Set(end.Add(3 * time.Second))
		l.stepNoPayerAB()
		if err := l.chain.MineEmpty(1); err != nil {
			t.Fatal(err)
		}
	}
	l.stepNoPayerAB()
	b := l.stB.Pays
	b.mu.Lock()
	defer b.mu.Unlock()
	for n := uint64(1); n <= 3; n++ {
		if _, ok := b.snap.NetTips[n]; !ok {
			t.Fatalf("period %d has no deadline base: %v", n, b.snap.NetTips)
		}
		if b.snap.Net[n] != nil {
			t.Fatalf("period %d recorded", n)
		}
	}
}

// TestRev6LateSummaryRecovers: the missing-summary lapse lifts once the
// summary arrives and the period is paid.
func TestRev6LateSummaryRecovers(t *testing.T) {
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
	l.ab.cum += 900_000
	for _, st := range []*Station{l.ab.payee(t), l.ab.payer} {
		if _, err := st.Ingest(netReading(l.ab.c, 1, l.ab.cum, 900_000)); err != nil {
			t.Fatal(err)
		}
	}
	for _, st := range []*Station{l.ba.payer, l.ba.payee(t)} {
		if _, err := st.Ingest(netReading(l.ba.c, 1, 0, 0)); err != nil {
			t.Fatal(err)
		}
	}
	_, end, _ := summary.PeriodBounds(l.ab.c, 1)
	l.clock.Set(end.Add(3 * time.Second))
	l.stepNoPayerAB()
	if err := l.chain.MineEmpty(sb * (1 + sw)); err != nil {
		t.Fatal(err)
	}
	l.stepNoPayerAB()
	if st := l.stB.Paid.Gate().Status(); st.State != enforce.StateLapsed {
		t.Fatalf("not lapsed: %+v", st)
	}
	l.period = 1
	l.step() // A's paying half closes the period at last
	l.mine(1)
	if st := l.stB.Paid.Gate().Status(); st.State != enforce.StateFunded || st.Action != enforce.ActionFunded {
		t.Fatalf("no recovery: %+v", st)
	}
}

// failSubmit is a chain whose broadcasts fail, while on, with no verdict.
type failSubmit struct {
	Chain
	on *atomic.Bool
}

func (c failSubmit) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	if c.on.Load() {
		return chainhash.Hash{}, errors.New("broadcaster: connection reset")
	}
	return c.Chain.Submit(ctx, raw)
}

// fakeHold is a chain that, while on, says it holds every transaction put
// to it and passes none on (so none mines).
type fakeHold struct {
	Chain
	on *atomic.Bool
}

func (c fakeHold) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	if c.on.Load() {
		return chainhash.Hash{}, labchain.ErrKnown
	}
	return c.Chain.Submit(ctx, raw)
}

// TestRev6HeldNotGivenUp: a version its chain took (and does not mine) is
// never given up, however far the count goes.
func TestRev6HeldNotGivenUp(t *testing.T) {
	t.Parallel()
	l := withheldOwe(t)
	noMining(l.stA.Pays, l.stA.Paid, l.stB.Pays, l.stB.Paid)
	l.next(900_000, 300_000)
	l.next(0, 0)
	_, end, _ := summary.PeriodBounds(l.ab.c, 2)
	l.clock.Set(end.Add(time.Hour))
	l.step()
	l.mineToGive(2)
	on := new(atomic.Bool)
	on.Store(true)
	setChain(l.stA.Pays, func(c Chain) Chain { return fakeHold{Chain: c, on: on} })
	l.stA.Pays.SetWithhold(l.ctx, false)
	l.step()
	if v := l.view(l.stA, 1); v.State != netSent {
		t.Fatalf("setup: %+v", v)
	}
	for i := 0; i < 2*payerGive(l.ab.c); i++ {
		if err := l.chain.MineEmpty(1); err != nil {
			t.Fatal(err)
		}
		l.step()
	}
	if v := l.view(l.stA, 1); v.State != netSent {
		t.Fatalf("a version its chain holds was given up: %+v", v)
	}
}

// TestRev6LeftMinedCountsAgain: a period that leaves mined past the count,
// whose chain then does not take it back at once (broadcasts fail), starts
// its own count again: it is not given up at the next step, and it mines.
func TestRev6LeftMinedCountsAgain(t *testing.T) {
	t.Parallel()
	l := withheldOwe(t)
	noMining(l.stA.Pays, l.stA.Paid, l.stB.Pays, l.stB.Paid)
	l.next(900_000, 300_000)
	l.next(0, 0)
	_, end, _ := summary.PeriodBounds(l.ab.c, 2)
	l.clock.Set(end.Add(time.Hour))
	l.step()
	l.mineToGive(2)
	l.stA.Pays.SetWithhold(l.ctx, false)
	l.step()
	if _, err := l.chain.Mine(); err != nil {
		t.Fatal(err)
	}
	l.step()
	l.mine(2) // the count is past the bound now
	va := l.view(l.stA, 1)
	if va.State != netMined {
		t.Fatalf("setup: %+v", va)
	}
	on := new(atomic.Bool)
	on.Store(true)
	setChain(l.stA.Pays, func(c Chain) Chain { return failSubmit{Chain: c, on: on} })
	if err := l.chain.Reorg(int(l.netTip() - va.Height + 1)); err != nil {
		t.Fatal(err)
	}
	if id, err := chainhash.NewHashFromHex(va.Txid); err != nil || l.chain.Evict(*id) != nil {
		t.Fatal("evict")
	}
	if err := l.chain.MineEmpty(1); err != nil { // another block at its height
		t.Fatal(err)
	}
	l.step()
	l.step()
	if v := l.view(l.stA, 1); v.State != netSent {
		t.Fatalf("after leaving mined: %+v", v)
	}
	on.Store(false)
	l.step()
	if _, err := l.chain.Mine(); err != nil {
		t.Fatal(err)
	}
	l.mine(netBury)
	if v := l.view(l.stA, 1); v.State != netSettled {
		t.Fatalf("never mined again: %+v", v)
	}
}

// TestRev6RecordedLateCountsOwn: a period recorded only after the count
// has passed the bound (its summary came late) is built and put to the
// chain, not given up at once.
func TestRev6RecordedLateCountsOwn(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) { c.ExpiresAt = "2026-09-28T00:02:00Z" })
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	for n, b := range map[uint64][2]uint64{1: {900_000, 300_000}, 2: {0, 0}} {
		for i, h := range []*netHalf{l.ab, l.ba} {
			cum := h.cum + b[i]
			if n == 2 {
				cum = h.cum + 900_000*map[int]uint64{0: 1, 1: 0}[i] + 300_000*map[int]uint64{0: 0, 1: 1}[i]
			}
			for _, st := range []*Station{h.payer, h.payee(t)} {
				if _, err := st.Ingest(netReading(h.c, n, cum, b[i])); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	l.ab.cum, l.ba.cum = 900_000, 300_000
	l.period = 2
	_, end, _ := summary.PeriodBounds(l.ab.c, 2)
	l.clock.Set(end.Add(time.Hour))
	for i := 0; i < payerGive(l.ab.c)+2; i++ {
		if err := l.chain.MineEmpty(1); err != nil {
			t.Fatal(err)
		}
		l.stepNoPayerAB()
	}
	if n := len(l.stA.Ledger()); n != 0 {
		t.Fatalf("setup: %d periods recorded", n)
	}
	l.step()
	if v := l.view(l.stA, 1); v.State == netUnsettled || v.State == netOwe {
		t.Fatalf("recorded late and given up: %+v", v)
	}
}

// TestRev6ShortfallThrottlesThenLapses: a shortfall is stale settle_blocks
// above the tip it was first seen at (throttled) and lapses
// settle_blocks*(1+stale_windows) above it.
func TestRev6ShortfallThrottlesThenLapses(t *testing.T) {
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
	l.ab.cum += 900_000
	if _, err := l.ab.payee(t).Ingest(netReading(l.ab.c, 1, l.ab.cum, 900_000)); err != nil {
		t.Fatal(err)
	}
	if _, err := l.ab.payer.Ingest(netReading(l.ab.c, 1, 0, 0)); err != nil { // reports nothing
		t.Fatal(err)
	}
	for _, st := range []*Station{l.ba.payer, l.ba.payee(t)} {
		if _, err := st.Ingest(netReading(l.ba.c, 1, 0, 0)); err != nil {
			t.Fatal(err)
		}
	}
	_, end, _ := summary.PeriodBounds(l.ab.c, 1)
	l.clock.Set(end.Add(3 * time.Second))
	l.period = 1
	l.step()
	q := l.stB.Paid
	q.mu.Lock()
	at := q.snap.NetShortAt
	q.mu.Unlock()
	if at == nil {
		t.Fatal("no shortfall seen")
	}
	for {
		tip := l.netTip()
		st := q.Gate().Status()
		switch d := tip - *at; {
		case d < sb:
			if st.State != enforce.StateFunded || st.Action != enforce.ActionFunded {
				t.Fatalf("%d blocks on: %+v", d, st)
			}
		case d < sb*(1+sw):
			if st.State != enforce.StateFunded || st.Action != enforce.ActionThrottled {
				t.Fatalf("%d blocks on: %+v", d, st)
			}
		default:
			if st.State != enforce.StateLapsed || st.Action != enforce.ActionDropped {
				t.Fatalf("%d blocks on: %+v", d, st)
			}
			return
		}
		l.mine(1)
	}
}

// TestRev6NewShortfallCountsAgain: a shortfall cured clears its mark; a new
// one later counts from its own first tip, not the old one.
func TestRev6NewShortfallCountsAgain(t *testing.T) {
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
	for n := uint64(1); n <= 4; n++ {
		l.ab.cum += 900_000
		if _, err := l.ab.payee(t).Ingest(netReading(l.ab.c, n, l.ab.cum, 900_000)); err != nil {
			t.Fatal(err)
		}
		rep := l.ab.cum
		if n == 1 || n == 3 {
			rep = l.ab.cum - 90_000 // short beyond tolerance, cured the next period
		}
		if _, err := l.ab.payer.Ingest(netReading(l.ab.c, n, rep, rep-prev)); err != nil {
			t.Fatal(err)
		}
		prev = rep
		for _, st := range []*Station{l.ba.payer, l.ba.payee(t)} {
			if _, err := st.Ingest(netReading(l.ba.c, n, 0, 0)); err != nil {
				t.Fatal(err)
			}
		}
		_, end, _ := summary.PeriodBounds(l.ab.c, n)
		l.clock.Set(end.Add(3 * time.Second))
		l.period = n
		l.step()
		l.mine(1)
		if st := l.stB.Paid.Gate().Status(); st.State == enforce.StateLapsed || st.Action == enforce.ActionDropped {
			t.Fatalf("period %d: %+v", n, st)
		}
		if n == 2 {
			for i := 0; i < 10; i++ {
				l.mine(1)
			}
		}
	}
	if countEvents(l.stB.Paid, "net_short", "short beyond") != 2 {
		t.Fatalf("%d shortfalls seen", countEvents(l.stB.Paid, "net_short", "short beyond"))
	}
}

// TestRev6EitherHalfClosedLapses: an unrecorded period lapses once either
// half's meter is closed through it.
func TestRev6EitherHalfClosedLapses(t *testing.T) {
	t.Parallel()
	for _, skipPaid := range []bool{true, false} {
		t.Run(fmt.Sprintf("paid half closed %v", !skipPaid), func(t *testing.T) {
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
			step := func() {
				for i := 0; i < 3; i++ {
					if skipPaid {
						l.ba.payer.Step(l.ctx) // B's paying half closes its periods
					} else {
						l.ab.sv.Step(l.ctx) // B's paid half closes its periods
					}
					l.ba.sv.Step(l.ctx)
					l.quiesce()
					for _, s := range []Sovereign{l.stA, l.stB} {
						if err := s.Step(l.ctx); err != nil {
							t.Fatal(err)
						}
					}
					l.quiesce()
				}
			}
			_, end, _ := summary.PeriodBounds(l.ab.c, 1)
			l.clock.Set(end.Add(3 * time.Second))
			step()
			if err := l.chain.MineEmpty(sb * (1 + sw)); err != nil {
				t.Fatal(err)
			}
			step()
			if st := l.stB.Paid.Gate().Status(); st.State != enforce.StateLapsed {
				t.Fatalf("not lapsed: %+v", st)
			}
		})
	}
}
