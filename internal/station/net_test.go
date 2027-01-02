package station

import (
	"context"
	"encoding/hex"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/summary"
)

const netLinkID = "link-a-b"

// netHalf is one half-channel of a net-settle link: from pays to.
type netHalf struct {
	c     *contract.Contract
	sv    *Server
	payer *Station
	pcfg  Config
	link  *Link
	cum   uint64
}

func (h *netHalf) payee(t *testing.T) *Station {
	t.Helper()
	sts := h.sv.Stations()
	if len(sts) != 1 {
		t.Fatalf("%d payee stations", len(sts))
	}
	return sts[0]
}

// netLink is a sovereign link of two stations on one lab chain whose two
// half-channels net-settle (contract v4).
type netLink struct {
	t        *testing.T
	ctx      context.Context
	clock    *clock
	chain    *labchain.Chain
	ab, ba   *netHalf
	stA, stB Sovereign
	period   uint64
	closing  bool // closeAtEnd
}

// netV5 makes c a version 5 contract, its party limits the ones the
// stations recommend themselves and its terms an empty list.
func netV5(c *contract.Contract) {
	c.Version = contract.Version5
	l, _ := ownLimits(Policy{}, 0, c.Settlement.ConfirmationDepth)
	contract.SetPartyLimits(c, l)
	c.Terms = &[]contract.Term{}
}

// netV4 makes c a version 4 contract again (netV5 undone): one summary
// message and one net payment a period, a carry never written off.
func netV4(c *contract.Contract) {
	c.Version = contract.Version4
	contract.SetPartyLimits(c, contract.PartyLimits{})
	c.Settlement.ReanchorCapBp = nil
	c.Terms = nil
}

func newNetLink(t *testing.T, mutate func(*contract.Contract)) *netLink {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	chain, err := labchain.New(labchain.Options{Seed: 5})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(LabChainHandler(chain))
	t.Cleanup(ts.Close)
	addr := strings.TrimPrefix(ts.URL, "http://")
	client, err := labchain.NewClient(addr)
	if err != nil {
		t.Fatal(err)
	}
	faucet, err := NewFaucetClient(addr)
	if err != nil {
		t.Fatal(err)
	}
	start, _ := canon.ParseTime("2026-09-28T00:00:00Z")
	l := &netLink{t: t, ctx: ctx, clock: &clock{t: start}, chain: chain}
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	sch := map[string]*summary.Schedule{ref: ex}
	pol := Policy{SettleFeeSat: 300, MineOnBroadcast: true}
	a, b := keys.LabDeriver("station a"), keys.LabDeriver("station b")
	dir := t.TempDir()
	half := func(label string, from, to *keys.LocalDeriver) *netHalf {
		c := summary.ExampleContractV4("net "+label+" "+t.Name(), contract.SchemaFlow5V1, []string{netLinkID}, []string{contract.DirEgress})
		c.Arrangement.Discipline = contract.DisciplineNetSettle
		c.Parties.Payer = contract.Party{IdentityKey: keys.PubKeyHex(from.IdentityKey()), Role: "station"}
		c.Parties.Payee = contract.Party{IdentityKey: keys.PubKeyHex(to.IdentityKey()), Role: "station"}
		netV5(c) // the version with pages, re-pay and credit; netV4 undoes it
		if mutate != nil {
			mutate(c)
		}
		qcfg := Config{Role: contract.RolePayee, Deriver: to, Schedules: sch, Chain: client, Now: l.clock.Now, Policy: pol,
			Board: enforce.NewBoard(enforce.Throttle{BytesPerSecond: 1000}, l.clock.Now), NetSettle: true, Lane: testLane}
		pcfg := Config{Role: contract.RolePayer, Deriver: from, Schedules: sch, Chain: client, Now: l.clock.Now, Policy: pol,
			Contract: c, StatePath: filepath.Join(dir, label+"-payer.json"), Wallet: &LabWallet{D: from, F: faucet}, NetSettle: true, Lane: testLane}
		h := &netHalf{c: c, pcfg: pcfg}
		var err error
		if h.sv, err = NewServer(ctx, qcfg, filepath.Join(dir, label+"-payee")); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { h.sv.Close() }) // the one there is then
		if err := h.sv.Listen("127.0.0.1:0"); err != nil {
			t.Fatal(err)
		}
		if h.payer, err = NewPayer(pcfg); err != nil {
			t.Fatal(err)
		}
		if h.link, err = h.payer.Connect(ctx, h.sv.Addr()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { h.link.Close() })
		return h
	}
	l.ab, l.ba = half("a-b", a, b), half("b-a", b, a)
	l.step()
	l.stA = Sovereign{Pays: l.ab.payer, Paid: l.ba.payee(t)}
	l.stB = Sovereign{Pays: l.ba.payer, Paid: l.ab.payee(t)}
	for _, s := range []Sovereign{l.stA, l.stB} {
		if err := s.Check(); err != nil {
			t.Fatal(err)
		}
	}
	return l
}

// quiesce returns once nothing is in flight on either half's lane, both at
// one instant (quiesceLanes).
func (l *netLink) quiesce() {
	l.t.Helper()
	quiesceLanes(l.t, lanePair{l.ab.link, l.ab.sv}, lanePair{l.ba.link, l.ba.sv})
}

// step runs both halves' steps and, once both stations are paired, both
// stations' net steps (netSteps), three times. Each station's net step ends
// with the lanes quiet, so what it sent (a close notice, a proof, an answer to one)
// is with the peer before the peer's own net step: the outcome is the same
// on every run. Two stations stepping back to back would leave it to the
// scheduler whether the peer acts on a message at this step or the next,
// and a close notice taken one step late names a later final period.
func (l *netLink) step() {
	l.t.Helper()
	for i := 0; i < 3; i++ {
		for _, h := range []*netHalf{l.ab, l.ba} {
			h.sv.Step(l.ctx)
			h.payer.Step(l.ctx)
		}
		l.quiesce()
		l.netSteps()
	}
}

// netSteps runs both stations' net steps, A's then B's, each followed to
// quiet lanes.
func (l *netLink) netSteps() {
	l.t.Helper()
	for _, s := range []Sovereign{l.stA, l.stB} {
		if s.Pays == nil {
			continue // newNetLink: not paired yet
		}
		if err := s.Step(l.ctx); err != nil {
			l.t.Fatal(err)
		}
		l.quiesce()
	}
}

// reading is a flow5-v1 reading of one link-wide flow at a cumulative.
func netReading(c *contract.Contract, n, cum, delta uint64) meter.Reading {
	start, end, _ := summary.PeriodBounds(c, n)
	lf := leaf.Flow5V1{BytesAB: delta, BytesABCumulative: cum, Dst: "2001:db8::b:1", Src: "2001:db8::a:1", Link: netLinkID,
		Proto: 6, Sport: 40000, Dport: 9000, FirstSeen: uint64(c.Start().Unix()), LastSeen: uint64(end.Unix()), SchemaID: leaf.SchemaFlow5V1}
	return meter.Reading{Subject: netLinkID, Direction: leaf.DirEgress, PeriodStart: start, PeriodEnd: end, Units: delta, UnitsCum: cum,
		Epoch: 1, RecordID: fmt.Sprintf("%s/%d", netLinkID, n), Leaves: []meter.Sample{{Leaf: lf, Cumulative: true}}}
}

// next meters the next period: ab bytes of carriage A pays B for, ba bytes
// B pays A for, the same on both stations of each half; then closes it.
func (l *netLink) next(ab, ba uint64) {
	l.t.Helper()
	l.period++
	n := l.period
	for _, x := range []struct {
		h *netHalf
		b uint64
	}{{l.ab, ab}, {l.ba, ba}} {
		x.h.cum += x.b
		for _, st := range []*Station{x.h.payer, x.h.payee(l.t)} {
			if _, err := st.Ingest(netReading(x.h.c, n, x.h.cum, x.b)); err != nil {
				l.t.Fatal(err)
			}
		}
	}
	_, end, _ := summary.PeriodBounds(l.ab.c, n)
	l.clock.Set(end.Add(3 * time.Second))
	l.step()
}

func (l *netLink) view(s Sovereign, n uint64) NetView {
	l.t.Helper()
	for _, v := range s.Ledger() {
		if v.Period == n {
			return v
		}
	}
	l.t.Fatalf("period %d not in the ledger", n)
	return NetView{}
}

// payerOf names the station that pays a ledger period.
func (l *netLink) payerOf(v NetView) string {
	aIsA := l.stA.SideA()
	switch {
	case v.Payer == "none":
		return "none"
	case (v.Payer == "a") == aIsA:
		return "A"
	}
	return "B"
}

// mined is a mined transaction from the lab chain.
func (l *netLink) mined(txid string) *transaction.Transaction {
	l.t.Helper()
	id, err := chainhash.NewHashFromHex(txid)
	if err != nil {
		l.t.Fatal(err)
	}
	tx, err := l.chain.Transaction(*id)
	if err != nil || tx.MerklePath == nil {
		l.t.Fatalf("%s is not mined: %v", txid, err)
	}
	return tx
}

// mine mines n empty blocks and steps.
func (l *netLink) mine(n int) {
	l.t.Helper()
	if err := l.chain.MineEmpty(n); err != nil {
		l.t.Fatal(err)
	}
	l.step()
}

// TestNetSettle runs a net-settle link through a net payment from A, a
// period that nets to zero (no transaction), a reversal (B pays), and A
// paying again: both stations agree on every period's document and on
// every net transaction, each is mined, proven to the payee and final on
// both, to a fresh key, and the payments sum to the reconciled difference.
func TestNetSettle(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if in := l.ab.payer.Info(); len(in.Legs) != 0 || in.Status != StatusAccepted {
		t.Fatalf("a net-settle half opened a leg: %+v", in)
	}
	l.next(900_000, 300_000) // A pays
	l.next(100_000, 100_000) // the net position is unchanged: nothing to pay
	l.next(0, 900_000)       // reversal: B pays
	l.next(700_000, 0)       // A pays again
	want := []string{"A", "none", "B", "A"}
	var signed int64
	keysSeen := map[string]bool{}
	for n := uint64(1); n <= 4; n++ {
		va, vb := l.view(l.stA, n), l.view(l.stB, n)
		if va.Doc != vb.Doc || va.Pos != vb.Pos || va.Sat != vb.Sat || va.Payer != vb.Payer {
			t.Fatalf("period %d: the stations disagree: %+v %+v", n, va, vb)
		}
		if got := l.payerOf(va); got != want[n-1] {
			t.Fatalf("period %d: payer %s, want %s", n, got, want[n-1])
		}
		if va.Payer == "none" {
			if va.Sat != 0 || va.Txid != "" || vb.Txid != "" || va.State != netNone {
				t.Fatalf("period %d: a zero net made a transaction: %+v", n, va)
			}
			continue
		}
		if va.State != netSettled || vb.State != netSettled || va.Txid == "" || va.Txid != vb.Txid || va.Height == 0 || va.Height != vb.Height {
			t.Fatalf("period %d: net transactions differ or are not final:\n%+v\n%+v", n, va, vb)
		}
		payer := va
		if l.payerOf(va) == "B" {
			payer = vb
		}
		if !payer.Acked {
			t.Fatalf("period %d: not acknowledged: %+v", n, payer)
		}
		tx := l.mined(va.Txid)
		if tx.Outputs[0].Satoshis != va.Sat {
			t.Fatalf("period %d pays %d, the ledger says %d", n, tx.Outputs[0].Satoshis, va.Sat)
		}
		pk, p, err := settle.DecodeTokenLock(*tx.Outputs[0].LockingScript)
		if err != nil {
			t.Fatalf("period %d: output 0 is not a commitment token: %v", n, err)
		}
		k := keys.PubKeyHex(pk)
		if keysSeen[k] {
			t.Fatalf("period %d reuses a key", n)
		}
		keysSeen[k] = true
		if uint64(p.Seq) != n || hex.EncodeToString(p.SummaryHash[:]) != va.Doc {
			t.Fatalf("period %d payload %+v: %v", n, p, err)
		}
		if l.payerOf(va) == "A" {
			signed += int64(va.Sat)
		} else {
			signed -= int64(va.Sat)
		}
	}
	through, pos := l.stA.NetThrough()
	if through != 4 {
		t.Fatalf("final through %d", through)
	}
	if !l.stA.SideA() {
		pos = -pos
	}
	if signed != pos {
		t.Fatalf("net payments sum to %d, the reconciled difference is %d", signed, pos)
	}
	// Both payee gates stayed funded throughout.
	for _, s := range []Sovereign{l.stA, l.stB} {
		if g := s.Paid.Gate().Status(); g.Action != enforce.ActionFunded || g.Stale {
			t.Fatalf("gate %+v", g)
		}
	}
	// Close: each station closes both its halves once the period holding
	// the close time is reconciled, recorded and paid.
	for _, s := range []Sovereign{l.stA, l.stB} {
		if err := s.Close(l.ctx, "link_end"); err != nil {
			t.Fatal(err)
		}
		if closing, final := s.Closing(); !closing || final != 5 || s.Pays.Info().Closed {
			t.Fatalf("closing %v through %d", closing, final)
		}
	}
	l.next(0, 0)
	for _, s := range []Sovereign{l.stA, l.stB} {
		if !s.Pays.Info().Closed || !s.Paid.Info().Closed || s.Paid.Gate().Status().State != enforce.StateClosed {
			t.Fatalf("not closed: %+v", s.Paid.Info())
		}
	}
}

// forgeNet builds a net transaction of period 1 from payer A's wallet with
// f applied to its parameters.
func (l *netLink) forgeNet(f func(p *settle.NetParams)) *transaction.Transaction {
	l.t.Helper()
	payerA := l.stA.Pays
	v := l.view(l.stA, 1)
	doc, _ := hash32Hex(v.Doc)
	root, _, _ := l.ab.payer.reconciledRoot(1)
	ins, change, err := payerA.cfg.Wallet.Inputs(l.ctx, v.Sat+1_000)
	if err != nil {
		l.t.Fatal(err)
	}
	p := settle.NetParams{Payer: payerA.cfg.Deriver, Recipient: payerA.peer, Channel: payerA.ch, Period: 1,
		Payload: settle.Payload{ContractHash: payerA.hash, Seq: 1, UsageRoot: root, SummaryHash: doc},
		NetSat:  v.Sat, FeeSat: 300, Inputs: ins, ChangeLock: change}
	if f != nil {
		f(&p)
	}
	tx, err := settle.BuildNetTx(p)
	if err != nil {
		l.t.Fatal(err)
	}
	return tx
}

// sendNet sends a NET_SETTLEMENT of period p from A as it is.
func (l *netLink) sendNet(p uint64, beef []byte) {
	l.t.Helper()
	body, err := (&channel.NetSettlement{Period: p, Beef: beef}).Encode()
	if err != nil {
		l.t.Fatal(err)
	}
	payerA := l.stA.Pays
	payerA.mu.Lock()
	_ = payerA.sendLocked(channel.TypeNetSettlement, body)
	payerA.mu.Unlock()
	l.quiesce()
}

// mineBEEF puts tx on the lab chain, mines it and returns its Atomic BEEF.
func (l *netLink) mineBEEF(tx *transaction.Transaction) []byte {
	l.t.Helper()
	if _, err := l.chain.SubmitAndMine(tx); err != nil {
		l.t.Fatal(err)
	}
	beef, err := l.chain.AtomicBEEF(*tx.TxID())
	if err != nil {
		l.t.Fatal(err)
	}
	return beef
}

// TestNetSettleRefusals: a mined net transaction that underpays, commits to another net summary, usage root, period or
// contract, or evidence that is no Atomic BEEF, is refused by the net
// payee (NET_REFUSED) and never acknowledged; an unmined transaction is
// no payment and is dropped without a word; the honest one then settles.
func TestNetSettleRefusals(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	payerA := l.stA.Pays
	if !l.stA.SideA() {
		t.Skip("lab keys: station a sorts second") // the forgeries below assume A pays first
	}
	payerA.SetWithhold(l.ctx, true)
	l.next(900_000, 300_000)
	if v := l.view(l.stA, 1); v.State != netOwe || v.Sat == 0 {
		t.Fatalf("period 1: %+v", v)
	}
	forged := map[string]func(p *settle.NetParams){
		"underpays":        func(p *settle.NetParams) { p.NetSat-- },
		"another summary":  func(p *settle.NetParams) { p.Payload.SummaryHash[0] ^= 1 },
		"another usage":    func(p *settle.NetParams) { p.Payload.UsageRoot[0] ^= 1 },
		"another period":   func(p *settle.NetParams) { p.Period, p.Payload.Seq = 2, 2 },
		"another contract": func(p *settle.NetParams) { p.Payload.ContractHash[0] ^= 1 },
	}
	for name, f := range forged {
		l.sendNet(1, l.mineBEEF(l.forgeNet(f)))
		l.step()
		if vb := l.view(l.stB, 1); vb.State != netAwait || vb.Txid != "" {
			t.Fatalf("%s accepted: %+v", name, vb)
		}
	}
	l.sendNet(1, []byte{1, 2, 3})
	l.step()
	// An honest transaction not mined yet: dropped, not refused.
	unmined := l.forgeNet(nil)
	if _, err := l.chain.Submit(unmined); err != nil {
		t.Fatal(err)
	}
	beef, _ := l.chain.AtomicBEEF(*unmined.TxID())
	l.sendNet(1, beef)
	l.step()
	if n := countEvents(l.stB.Pays, "net_refused", ""); n != len(forged)+1 {
		t.Fatalf("%d refusals logged, want %d", n, len(forged)+1)
	}
	q := l.stB.Paid
	q.mu.Lock()
	inbox := len(q.snap.NetInbox)
	q.mu.Unlock()
	if vb := l.view(l.stB, 1); vb.State != netAwait || inbox != 0 {
		t.Fatalf("an unmined transaction: %+v, inbox %d", vb, inbox)
	}
	payerA.SetWithhold(l.ctx, false)
	l.step()
	if va, vb := l.view(l.stA, 1), l.view(l.stB, 1); va.State != netSettled || vb.State != netSettled || va.Txid != vb.Txid {
		t.Fatalf("honest net transaction: %+v %+v", va, vb)
	}
}

// reconciledRoot is period n's reconciled usage root (tests).
func (s *Station) reconciledRoot(n uint64) ([32]byte, [32]byte, bool) {
	_, h, r, ok := s.reconciledAt(n)
	return r, h, ok
}

// netTip is the lab chain's tip.
func (l *netLink) netTip() uint32 { return l.chain.Height() }

// TestNetSettleUnpaid: the deadline is counted in blocks of the payee's
// headers from h_p, its tip at the first step after the period's end. A
// payer that does not pay leaves the payee's gate funded until tip
// h_p+settle_blocks, throttled from there, and lapsed with the contract's
// lapse_action (drop here) from h_p+settle_blocks*(1+stale_windows), owing
// the period; the clock does not count. The payment restores funded at
// once.
func TestNetSettleUnpaid(t *testing.T) {
	t.Parallel()
	const windows, sb = 2, 3
	l := newNetLink(t, func(c *contract.Contract) {
		c.Enforcement.StaleWindows = windows
		c.Enforcement.SettleBlocks = sb
		c.Enforcement.LapseAction = contract.LapseDrop
	})
	if !l.stA.SideA() {
		t.Skip("lab keys: station a sorts second")
	}
	l.stA.Pays.SetWithhold(l.ctx, true)
	l.next(900_000, 300_000) // A owes
	gate := l.stB.Paid.Gate()
	l.stB.Pays.mu.Lock()
	hp := l.stB.Pays.snap.NetTips[1]
	l.stB.Pays.mu.Unlock()
	if hp == 0 || hp != l.netTip() {
		t.Fatalf("h_p %d, tip %d", hp, l.netTip())
	}
	at := func(tip uint32) enforce.Status {
		t.Helper()
		if n := int(tip) - int(l.netTip()); n > 0 {
			l.mine(n)
		}
		l.step()
		return gate.Status()
	}
	// The clock alone changes nothing: to the last second of period 2 (no
	// later period ends, so none is left unrecorded), with no block.
	_, end2, _ := summary.PeriodBounds(l.ab.c, 2)
	l.clock.Set(end2.Add(-time.Second))
	l.step()
	if st := gate.Status(); st.Action != enforce.ActionFunded {
		t.Fatalf("a period later, no block: %+v", st)
	}
	if st := at(hp + sb - 1); st.Action != enforce.ActionFunded {
		t.Fatalf("before the deadline: %+v", st)
	}
	if st := at(hp + sb); st.State != enforce.StateFunded || st.Action != enforce.ActionThrottled {
		t.Fatalf("settle_blocks late: %+v", st)
	}
	if st := at(hp + sb*(1+windows) - 1); st.State != enforce.StateFunded || st.Action != enforce.ActionThrottled {
		t.Fatalf("end of the hold: %+v", st)
	}
	st := at(hp + sb*(1+windows))
	if st.State != enforce.StateLapsed || st.Action != enforce.ActionDropped || st.Reason != enforce.ReasonLapse || st.Inputs.OwedSat != l.view(l.stB, 1).Sat {
		t.Fatalf("past the hold, unpaid: %+v", st)
	}
	// Lapsed max_unsettled_periods: escalated, delinquent. A net-settle
	// gate holds no stop floor (it commits nothing ahead).
	terms := enforce.TermsOf(l.ab.c)
	l.clock.Set(l.clock.Now().Add(terms.DelinquentAfter() + time.Second))
	l.step()
	st = gate.Status()
	if st.State != enforce.StateDelinquent || !st.Escalated {
		t.Fatalf("lapsed past max_unsettled_periods: %+v", st)
	}
	snap := gate.Snapshot()
	// The payer pays: funded once the proof checks.
	l.stA.Pays.SetWithhold(l.ctx, false)
	l.step()
	// The clock moved a period past the last net tip, so the control input
	// may read stale (throttled); the stop is lifted either way.
	st = gate.Status()
	if st.State != enforce.StateFunded || st.Action == enforce.ActionDropped {
		t.Fatalf("after the payment: %+v", st)
	}
	// A gate restored from the delinquent snapshot, as the station makes
	// it for this contract, recovers on the same settled inputs.
	re, err := newGateFor(l.ab.c, nil, l.clock.Now)
	if err != nil {
		t.Fatal(err)
	}
	if re.Config().HoldStop || gate.Config().HoldStop {
		t.Fatal("a net-settle gate holds a stop")
	}
	if err := re.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if rs := re.Evaluate(l.clock.Now(), st.Inputs); rs.State != enforce.StateFunded {
		t.Fatalf("restored after the payment: %+v (inputs %+v)", rs, st.Inputs)
	}
}

// TestNetSettleUnreconciledLapses: the peer cannot be reached, so no
// period is reconciled (its METER_SUMMARY is missing on both halves). The
// net payee's gate throttles once its headers are settle_blocks past h_p
// and takes lapse_action (drop) at settle_blocks*(1+stale_windows), as for
// an unpaid period, with the period still unrecorded.
func TestNetSettleUnreconciledLapses(t *testing.T) {
	t.Parallel()
	const sb = contract.DefaultSettleBlocks
	l := newNetLink(t, func(c *contract.Contract) {
		c.Enforcement.StaleWindows = 1
		c.Enforcement.LapseAction = contract.LapseDrop
	})
	gate := l.stB.Paid.Gate()
	_, end, _ := summary.PeriodBounds(l.ab.c, 1)
	// Only station B runs: A's payer, A's payee server and A's sovereign
	// step are down.
	stepB := func() enforce.Status {
		for i := 0; i < 2; i++ {
			l.ab.sv.Step(l.ctx)
			l.ba.payer.Step(l.ctx)
			l.quiesce()
			if err := l.stB.Step(l.ctx); err != nil {
				t.Fatal(err)
			}
			l.quiesce()
		}
		return gate.Status()
	}
	l.clock.Set(end.Add(3 * time.Second))
	if st := stepB(); st.Action != enforce.ActionFunded {
		t.Fatalf("at the period's end: %+v", st)
	}
	_ = l.chain.MineEmpty(sb - 1)
	if st := stepB(); st.Action != enforce.ActionFunded {
		t.Fatalf("one block before settle_blocks: %+v", st)
	}
	_ = l.chain.MineEmpty(1)
	st := stepB()
	if st.Action != enforce.ActionThrottled || st.Reason != enforce.ReasonControlStale {
		t.Fatalf("settle_blocks later: %+v", st)
	}
	_ = l.chain.MineEmpty(sb - 1)
	if st = stepB(); st.Action != enforce.ActionThrottled || st.State != enforce.StateFunded {
		t.Fatalf("one block before the lapse: %+v", st)
	}
	_ = l.chain.MineEmpty(1)
	if st = stepB(); st.State != enforce.StateLapsed || st.Action != enforce.ActionDropped {
		t.Fatalf("an unreconciled period past the lapse distance: %+v", st)
	}
	if len(l.stB.Ledger()) != 0 {
		t.Fatalf("a period was recorded with the peer down: %+v", l.stB.Ledger())
	}
}

// TestNetSettleV3Unchanged: a version 3 sovereign prepay link opens legs
// as before; Sovereign.Step refuses it.
func TestNetSettleV3Unchanged(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	if r.c.Version != contract.Version3 || len(r.payer.Info().Legs) == 0 {
		t.Fatalf("v3 channel: %+v", r.payer.Info())
	}
	if err := (Sovereign{Pays: r.payer, Paid: r.payee()}).Step(r.ctx); err == nil {
		t.Fatal("a sovereign step on a bound prepay pair")
	}
}
