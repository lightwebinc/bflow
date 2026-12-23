package station

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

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
		if mutate != nil {
			mutate(c)
		}
		qcfg := Config{Role: contract.RolePayee, Deriver: to, Schedules: sch, Chain: client, Now: l.clock.Now, Policy: pol,
			Board: enforce.NewBoard(enforce.Throttle{BytesPerSecond: 1000}, l.clock.Now), NetSettle: true}
		pcfg := Config{Role: contract.RolePayer, Deriver: from, Schedules: sch, Chain: client, Now: l.clock.Now, Policy: pol,
			Contract: c, StatePath: filepath.Join(dir, label+"-payer.json"), Wallet: &LabWallet{D: from, F: faucet}, NetSettle: true}
		h := &netHalf{c: c, pcfg: pcfg}
		var err error
		if h.sv, err = NewServer(ctx, qcfg, filepath.Join(dir, label+"-payee")); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(h.sv.Close)
		if err := h.sv.Listen("127.0.0.1:0"); err != nil {
			t.Fatal(err)
		}
		if h.payer, err = NewPayer(pcfg); err != nil {
			t.Fatal(err)
		}
		if h.link, err = h.payer.Connect(ctx, h.sv.Addr()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(h.link.Close)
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

func (l *netLink) quiesce() {
	l.t.Helper()
	for _, h := range []*netHalf{l.ab, l.ba} {
		deadline := time.Now().Add(30 * time.Second)
		for stable := 0; stable < 3; time.Sleep(3 * time.Millisecond) {
			if time.Now().After(deadline) {
				l.t.Fatal("not quiescent")
			}
			p, q := h.link.Stats(), h.sv.ConnStats()
			if p.Queued == p.Written && q.Queued == q.Written && p.Written == q.Handled && q.Written == p.Handled {
				stable++
			} else {
				stable = 0
			}
		}
	}
}

// step runs both halves' steps and, once both stations are paired, both
// stations' net steps, twice.
func (l *netLink) step() {
	l.t.Helper()
	for i := 0; i < 3; i++ {
		for _, h := range []*netHalf{l.ab, l.ba} {
			h.sv.Step(l.ctx)
			h.payer.Step(l.ctx)
		}
		l.quiesce()
		for _, s := range []Sovereign{l.stA, l.stB} {
			if s.Pays != nil {
				if err := s.Step(l.ctx); err != nil {
					l.t.Fatal(err)
				}
			}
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

// TestNetSettle runs a net-settle link through a net payment from A, a
// period that nets to zero (no transaction), a reversal (B pays), and A
// paying again: both stations agree on every period's document and byte
// for byte on every net transaction, each is settled on chain to a fresh
// key, and the payments sum to the reconciled difference.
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
		if va.State != netSettled || vb.State != netSettled || !bytes.Equal(va.Raw, vb.Raw) || va.Txid != vb.Txid {
			t.Fatalf("period %d: net transactions differ or are not settled:\n%+v\n%+v", n, va, vb)
		}
		tx, err := transaction.NewTransactionFromBytes(va.Raw)
		if err != nil {
			t.Fatal(err)
		}
		if tx.Outputs[0].Satoshis != va.Sat {
			t.Fatalf("period %d pays %d, the ledger says %d", n, tx.Outputs[0].Satoshis, va.Sat)
		}
		k := hex.EncodeToString(*tx.Outputs[0].LockingScript)
		if keysSeen[k] {
			t.Fatalf("period %d reuses an address", n)
		}
		keysSeen[k] = true
		p, err := settle.DecodePayloadScript(*tx.Outputs[1].LockingScript)
		if err != nil || uint64(p.Seq) != n || hex.EncodeToString(p.SummaryHash[:]) != va.Doc {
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
	// Close: each station ends its paying half once the period holding the
	// close time is reconciled, recorded and paid; the peer's payee half
	// then closes its gate.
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

// TestNetSettleRefusals: a net transaction that underpays or overpays,
// commits to another net summary, usage root, period or contract, or is no
// transaction at all, is refused by the net payee (CheckNetTx) and never
// acknowledged; the honest one then settles.
func TestNetSettleRefusals(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	// A withholds so that only forged transactions arrive first.
	payerA := l.stA.Pays
	if !l.stA.SideA() {
		t.Skip("lab keys: station a sorts second") // the forgeries below assume A pays first
	}
	payerA.SetWithhold(l.ctx, true)
	l.next(900_000, 300_000)
	v := l.view(l.stA, 1)
	if v.State != netOwe || v.Sat == 0 {
		t.Fatalf("period 1: %+v", v)
	}
	doc, _ := hash32Hex(v.Doc)
	root, _, _ := l.ab.payer.reconciledRoot(1)
	good := settle.Payload{ContractHash: payerA.hash, Seq: 1, UsageRoot: root, SummaryHash: doc}
	forged := map[string]func(p *settle.NetParams){
		"underpays":        func(p *settle.NetParams) { p.NetSat-- },
		"overpays":         func(p *settle.NetParams) { p.NetSat++ },
		"another summary":  func(p *settle.NetParams) { p.Payload.SummaryHash[0] ^= 1 },
		"another usage":    func(p *settle.NetParams) { p.Payload.UsageRoot[0] ^= 1 },
		"another period":   func(p *settle.NetParams) { p.Period, p.Payload.Seq = 2, 2 },
		"another contract": func(p *settle.NetParams) { p.Payload.ContractHash[0] ^= 1 },
	}
	for name, f := range forged {
		ins, change, err := payerA.cfg.Wallet.Inputs(l.ctx, v.Sat+1_000)
		if err != nil {
			t.Fatal(err)
		}
		p := settle.NetParams{Payer: payerA.cfg.Deriver, Recipient: payerA.peer, Channel: payerA.ch, Period: 1, Payload: good,
			NetSat: v.Sat, FeeSat: 300, Inputs: ins, ChangeLock: change}
		f(&p)
		tx, err := settle.BuildNetTx(p)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		body, _ := (&channel.NetSettlement{Period: 1, Tx: tx.Bytes()}).Encode()
		payerA.mu.Lock()
		_ = payerA.sendLocked(channel.TypeNetSettlement, body)
		payerA.mu.Unlock()
		l.step()
		if vb := l.view(l.stB, 1); vb.State != netAwait || vb.Txid != "" {
			t.Fatalf("%s accepted: %+v", name, vb)
		}
		if va := l.view(l.stA, 1); va.State != netOwe {
			t.Fatalf("%s acknowledged: %+v", name, va)
		}
	}
	// Bytes that are no transaction are refused the same way.
	body, _ := (&channel.NetSettlement{Period: 1, Tx: []byte{1, 2, 3}}).Encode()
	payerA.mu.Lock()
	_ = payerA.sendLocked(channel.TypeNetSettlement, body)
	payerA.mu.Unlock()
	l.step()
	refused := 0
	for _, e := range l.stB.Pays.Events() {
		if e.Kind == "net_refused" {
			refused++
		}
	}
	if refused != len(forged)+1 {
		t.Fatalf("%d refusals logged, want %d", refused, len(forged)+1)
	}
	payerA.SetWithhold(l.ctx, false)
	l.step()
	if va, vb := l.view(l.stA, 1), l.view(l.stB, 1); va.State != netSettled || vb.State != netSettled || !bytes.Equal(va.Raw, vb.Raw) {
		t.Fatalf("honest net transaction: %+v %+v", va, vb)
	}
}

// reconciledRoot is period n's reconciled usage root (tests).
func (s *Station) reconciledRoot(n uint64) ([32]byte, [32]byte, bool) {
	_, h, r, ok := s.reconciledAt(n)
	return r, h, ok
}

// TestNetSettleUnpaid: a net payer that does not pay leaves the net payee's
// control input stale at the period's end plus grace plus one credit
// window, which is also when the period is overdue. The gate holds
// stale_windows credit windows, then lapses on the overdue amount with the
// contract's lapse_action (drop here): non-payment is not an outage. The
// payment restores funded at once. Run with lookahead_periods 1 and 2 (a
// credit window of one and of two periods).
func TestNetSettleUnpaid(t *testing.T) {
	t.Parallel()
	for _, lookahead := range []uint64{1, 2} {
		t.Run(fmt.Sprintf("lookahead %d", lookahead), func(t *testing.T) {
			const windows = 2
			l := newNetLink(t, func(c *contract.Contract) {
				c.Enforcement.StaleWindows = windows
				c.Enforcement.LapseAction = contract.LapseDrop
				c.Settlement.LookaheadPeriods = lookahead
			})
			if !l.stA.SideA() {
				t.Skip("lab keys: station a sorts second")
			}
			l.stA.Pays.SetWithhold(l.ctx, true)
			l.next(900_000, 300_000) // A owes
			gate := l.stB.Paid.Gate()
			c := l.ab.c
			_, end, _ := summary.PeriodBounds(c, 1)
			grace := l.stB.Paid.cfg.Policy.Grace
			window := enforce.TermsOf(c).CreditWindow()
			if window != time.Duration(lookahead)*c.Period() {
				t.Fatalf("credit window %s", window)
			}
			due := end.Add(grace + window)
			at := func(t0 time.Time) enforce.Status {
				l.clock.Set(t0)
				l.step()
				return gate.Status()
			}
			if st := at(due.Add(-time.Second)); st.Stale || st.Action != enforce.ActionFunded {
				t.Fatalf("before the net is due: %+v", st)
			}
			if st := at(due.Add(time.Second)); !st.Stale || st.Action != enforce.ActionFunded {
				t.Fatalf("stale, within the hold: %+v", st)
			}
			if st := at(due.Add(windows*window - time.Second)); !st.Stale || st.Action != enforce.ActionFunded {
				t.Fatalf("end of the hold: %+v", st)
			}
			st := at(due.Add(windows*window + time.Second))
			if st.State != enforce.StateLapsed || st.Action != enforce.ActionDropped || st.Reason != enforce.ReasonLapse || st.Inputs.OwedSat != l.view(l.stB, 1).Sat {
				t.Fatalf("past the hold, unpaid: %+v", st)
			}
			// The payer pays (and the periods since net to nothing): funded at once.
			l.stA.Pays.SetWithhold(l.ctx, false)
			l.step()
			if st := gate.Status(); st.Action != enforce.ActionFunded {
				t.Fatalf("after the payment: %+v", st)
			}
		})
	}
}

// TestNetSettleStaleOnly: the peer cannot be reached, so no period is
// reconciled and nothing is overdue. The net payee's gate holds
// stale_windows credit windows, then throttles, and never drops or
// escalates, even under lapse_action drop.
func TestNetSettleStaleOnly(t *testing.T) {
	t.Parallel()
	const windows = 2
	l := newNetLink(t, func(c *contract.Contract) {
		c.Enforcement.StaleWindows = windows
		c.Enforcement.LapseAction = contract.LapseDrop
	})
	gate := l.stB.Paid.Gate()
	c := l.ab.c
	_, end, _ := summary.PeriodBounds(c, 1)
	grace := l.stB.Paid.cfg.Policy.Grace
	window := enforce.TermsOf(c).CreditWindow()
	stale := end.Add(grace + window)
	// Only station B runs: A's payer, A's payee server and A's sovereign
	// step are down.
	at := func(t0 time.Time) enforce.Status {
		l.clock.Set(t0)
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
	if st := at(stale.Add(-time.Second)); st.Stale || st.Action != enforce.ActionFunded {
		t.Fatalf("before stale: %+v", st)
	}
	if st := at(stale.Add(windows*window - time.Second)); !st.Stale || st.Action != enforce.ActionFunded {
		t.Fatalf("end of the hold: %+v", st)
	}
	st := at(stale.Add(windows*window + time.Second))
	if st.Action != enforce.ActionThrottled || st.Reason != enforce.ReasonControlStale || st.Inputs.OwedSat != 0 {
		t.Fatalf("past the hold: %+v", st)
	}
	for i := 0; i < 10; i++ {
		if st = at(l.clock.Now().Add(window)); st.Action != enforce.ActionThrottled || st.State != enforce.StateFunded {
			t.Fatalf("staleness dropped, lapsed or escalated: %+v", st)
		}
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
