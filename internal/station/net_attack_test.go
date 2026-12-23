package station

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/summary"
)

// TestNetUnmineableNotAcked: the net payer sends a correctly shaped net
// transaction whose inputs it has already spent elsewhere. The payee
// checks it, its own chain refuses it, so it is never acknowledged and the
// period stays awaiting: it falls overdue and, past the stale hold, the
// gate lapses on it.
func TestNetUnmineableNotAcked(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) { c.Enforcement.StaleWindows = 1 })
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	payerA := l.stA.Pays
	payerA.SetWithhold(l.ctx, true)
	l.next(900_000, 300_000)
	v := l.view(l.stA, 1)
	doc, _ := hash32Hex(v.Doc)
	root, _, _ := l.ab.payer.reconciledRoot(1)
	good := settle.Payload{ContractHash: payerA.hash, Seq: 1, UsageRoot: root, SummaryHash: doc}
	ins, change, err := payerA.cfg.Wallet.Inputs(l.ctx, v.Sat+1_000)
	if err != nil {
		t.Fatal(err)
	}
	p := settle.NetParams{Payer: payerA.cfg.Deriver, Recipient: payerA.peer, Channel: payerA.ch, Period: 1, Payload: good,
		NetSat: v.Sat, FeeSat: 300, Inputs: ins, ChangeLock: change}
	honest, err := settle.BuildNetTx(p)
	if err != nil {
		t.Fatal(err)
	}
	// Spend the same inputs first: everything back to the payer's change.
	p2 := p
	p2.NetSat = 1
	p2.Payload.UsageRoot[0] ^= 1
	conflict, err := settle.BuildNetTx(p2)
	if err != nil {
		t.Fatal(err)
	}
	payerA.mu.Lock()
	if err := payerA.broadcastLocked(l.ctx, conflict); err != nil {
		t.Fatal(err)
	}
	body, _ := (&channel.NetSettlement{Period: 1, Tx: honest.Bytes()}).Encode()
	_ = payerA.sendLocked(channel.TypeNetSettlement, body)
	payerA.mu.Unlock()
	l.step()
	if vb := l.view(l.stB, 1); vb.State != netAwait || vb.Txid != "" {
		t.Fatalf("a transaction the chain refuses was taken: %+v", vb)
	}
	if va := l.view(l.stA, 1); va.Acked {
		t.Fatalf("a transaction the chain refuses was acknowledged: %+v", va)
	}
	gate := l.stB.Paid.Gate()
	_, end, _ := summary.PeriodBounds(l.ab.c, 1)
	window := enforce.TermsOf(l.ab.c).CreditWindow()
	for i := 0; i < 20; i++ {
		l.clock.Set(end.Add(time.Duration(i+1) * window))
		l.step()
	}
	st := gate.Status()
	if vb := l.view(l.stB, 1); vb.State != netAwait {
		t.Fatalf("payee ledger %+v", vb)
	}
	if (st.State != enforce.StateLapsed && st.State != enforce.StateDelinquent) || st.Action == enforce.ActionFunded || st.Inputs.OwedSat != v.Sat {
		t.Fatalf("an unmineable net transaction left the gate %+v", st)
	}
}

// TestNetLagRecovers: the stations' net steps do not run for more than 32
// periods while both half-channels keep reconciling (each half keeps only
// 32 results of its own); when the net steps return, the ledger records
// every period, because results the ledger still needs are kept.
//
// (A half-channel whose lane is down that long is another matter: summaries
// sent more than meter.DefaultMaxAhead+4 periods ahead of the peer's
// reconciliation are refused and only sent again on a new connection.)
func TestNetLagRecovers(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	const lag = 36
	for i := 0; i < lag; i++ {
		l.period++
		n := l.period
		for _, x := range []struct {
			h *netHalf
			b uint64
		}{{l.ab, 1000}, {l.ba, 0}} {
			x.h.cum += x.b
			for _, st := range []*Station{x.h.payer, x.h.payee(t)} {
				if _, err := st.Ingest(netReading(x.h.c, n, x.h.cum, x.b)); err != nil {
					t.Fatal(err)
				}
			}
		}
		_, end, _ := summary.PeriodBounds(l.ab.c, n)
		l.clock.Set(end.Add(3 * time.Second))
		// The halves step; the sovereign net steps are down.
		for _, h := range []*netHalf{l.ab, l.ba} {
			h.sv.Step(l.ctx)
			h.payer.Step(l.ctx)
		}
		l.quiesce()
	}
	for _, st := range []*Station{l.ab.payer, l.ab.payee(t), l.ba.payer, l.ba.payee(t)} {
		if _, _, _, ok := st.reconciledAt(1); !ok {
			t.Fatalf("%s: period 1 pruned while the ledger still needs it", st.role)
		}
		if _, _, _, ok := st.reconciledAt(lag); !ok {
			t.Fatalf("%s: period %d not reconciled", st.role, lag)
		}
	}
	l.step()
	for _, s := range []Sovereign{l.stA, l.stB} {
		through, _ := s.NetThrough()
		if through != lag {
			t.Fatalf("after the lag: through %d, want %d (%d ledger rows)", through, lag, len(s.Ledger()))
		}
	}
	// Recorded now: the next reconciled period prunes the old results.
	l.next(1000, 0)
	if _, _, _, ok := l.ab.payer.reconciledAt(1); ok {
		t.Fatal("period 1 kept after the ledger recorded it")
	}
}

// TestNetLostMessageResent: the payer's net transaction confirms before the
// payee ever holds its NET_SETTLEMENT (one lost message). The payer keeps
// sending it until the payee acknowledges that transaction, so the payee
// settles the period and its gate stays funded.
func TestNetLostMessageResent(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	payerA := l.stA.Pays
	payerA.SetWithhold(l.ctx, true)
	l.next(900_000, 300_000)
	payerA.SetWithhold(l.ctx, false)
	if err := l.stA.Step(l.ctx); err != nil {
		t.Fatal(err)
	}
	l.quiesce()
	q := l.stB.Paid
	q.mu.Lock()
	lost := len(q.snap.NetInbox)
	q.snap.NetInbox = nil // the message is lost
	q.mu.Unlock()
	if lost != 1 || l.view(l.stA, 1).State != netSettled || l.view(l.stA, 1).Acked {
		t.Fatalf("setup: inbox %d, A %+v", lost, l.view(l.stA, 1))
	}
	_, end, _ := summary.PeriodBounds(l.ab.c, 1)
	window := enforce.TermsOf(l.ab.c).CreditWindow()
	for i := 0; i < 10; i++ {
		l.clock.Set(end.Add(time.Duration(i+1) * window))
		l.step()
	}
	st := q.Gate().Status()
	va, vb := l.view(l.stA, 1), l.view(l.stB, 1)
	if va.State != netSettled || !va.Acked || vb.State != netSettled || va.Txid != vb.Txid || st.Action != enforce.ActionFunded {
		t.Fatalf("A %+v, B %+v, B's gate %+v", va, vb, st)
	}
	for _, s := range []Sovereign{l.stA, l.stB} {
		if through, _ := s.NetThrough(); through < 1 {
			t.Fatalf("through %d", through)
		}
	}
}

// TestNetAckAfterSave: the payee acknowledges a period only once its seen
// state is on file. With its state file failing, nothing is acknowledged
// and the payer keeps sending; an ack naming another transaction is
// refused; once the file saves, the payee acknowledges and the file holds
// the period with that transaction.
func TestNetAckAfterSave(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	b := l.stB.Pays
	b.mu.Lock()
	path := b.cfg.StatePath
	b.cfg.StatePath = filepath.Join(t.TempDir(), "missing", "b.json")
	b.mu.Unlock()
	l.next(900_000, 300_000)
	va := l.view(l.stA, 1)
	if va.State != netSettled || va.Acked {
		t.Fatalf("acknowledged with the payee's state failing to save: %+v", va)
	}
	// An ack naming another transaction changes nothing.
	q := l.stB.Paid
	q.mu.Lock()
	ack, _ := (&channel.NetAck{Period: 1, Txid: chainhash.Hash{1}}).Encode()
	_ = q.sendLocked(channel.TypeNetAck, ack)
	q.mu.Unlock()
	l.quiesce()
	refused := false
	for _, e := range l.stA.Pays.Events() {
		refused = refused || e.Kind == "net_ack_refused"
	}
	if va := l.view(l.stA, 1); va.Acked || !refused {
		t.Fatalf("an ack for another transaction: %+v (refusal logged %v)", va, refused)
	}
	b.mu.Lock()
	b.cfg.StatePath = path
	b.mu.Unlock()
	l.step()
	if va := l.view(l.stA, 1); !va.Acked {
		t.Fatalf("not acknowledged after the save: %+v", va)
	}
	// What a restart would read: the period, with that transaction.
	sf, err := readState(path)
	if err != nil {
		t.Fatal(err)
	}
	var onFile *netRec
	for _, r := range sf.Snap.NetDone {
		if r.Period == 1 {
			onFile = r
		}
	}
	if r := sf.Snap.Net[1]; r != nil {
		onFile = r
	}
	if onFile == nil || onFile.Txid != va.Txid || (onFile.State != netSeen && onFile.State != netSettled) {
		t.Fatalf("the payee's file: %+v", onFile)
	}
}

// TestNetNonCanonicalRefused: a net transaction whose bytes are not its
// canonical serialization (a varint not in its shortest form) is refused
// and never acknowledged.
func TestNetNonCanonicalRefused(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	payerA := l.stA.Pays
	payerA.SetWithhold(l.ctx, true)
	l.next(900_000, 300_000)
	v := l.view(l.stA, 1)
	doc, _ := hash32Hex(v.Doc)
	root, _, _ := l.ab.payer.reconciledRoot(1)
	ins, change, err := payerA.cfg.Wallet.Inputs(l.ctx, v.Sat+1_000)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := settle.BuildNetTx(settle.NetParams{Payer: payerA.cfg.Deriver, Recipient: payerA.peer, Channel: payerA.ch, Period: 1,
		Payload: settle.Payload{ContractHash: payerA.hash, Seq: 1, UsageRoot: root, SummaryHash: doc},
		NetSat:  v.Sat, FeeSat: 300, Inputs: ins, ChangeLock: change})
	if err != nil {
		t.Fatal(err)
	}
	// The input count as a three-byte varint: the same transaction, not
	// its canonical bytes.
	canonical := tx.Bytes()
	if canonical[4] != 1 {
		t.Fatalf("%d inputs", canonical[4])
	}
	raw := append(append(append([]byte{}, canonical[:4]...), 0xfd, 1, 0), canonical[5:]...)
	body, _ := (&channel.NetSettlement{Period: 1, Tx: raw}).Encode()
	payerA.mu.Lock()
	_ = payerA.sendLocked(channel.TypeNetSettlement, body)
	payerA.mu.Unlock()
	l.step()
	why := ""
	for _, e := range l.stB.Pays.Events() {
		if e.Kind == "net_refused" {
			why = e.Detail
		}
	}
	if vb := l.view(l.stB, 1); vb.State != netAwait || !strings.Contains(why, "canonical") {
		t.Fatalf("non-canonical bytes: %+v (%q)", vb, why)
	}
}

// badBEEFChain serves Atomic BEEF that does not parse: SPV fails for good.
type badBEEFChain struct{ Chain }

func (badBEEFChain) AtomicBEEF(context.Context, chainhash.Hash) ([]byte, error) {
	return make([]byte, 40), nil
}

// TestNetSPVFailureKeepsSeen: a seen net transaction whose SPV check fails
// (here the chain view serves Atomic BEEF that does not parse) is no
// verdict on the transaction: the period stays seen with its transaction,
// is tried again every step, and settles once the chain view serves good
// evidence.
func TestNetSPVFailureKeepsSeen(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	b := l.stB.Pays
	b.mu.Lock()
	good := b.cfg.Chain
	b.cfg.Chain = badBEEFChain{good}
	b.mu.Unlock()
	l.next(900_000, 300_000)
	vb := l.view(l.stB, 1)
	failed := false
	for _, e := range b.Events() {
		failed = failed || (e.Kind == "error" && strings.Contains(e.Detail, "does not verify"))
	}
	if vb.State != netSeen || vb.Txid == "" || len(vb.Raw) == 0 || !failed {
		t.Fatalf("after an SPV failure: %+v (logged %v)", vb, failed)
	}
	b.mu.Lock()
	b.cfg.Chain = good
	b.mu.Unlock()
	l.step()
	if vb2 := l.view(l.stB, 1); vb2.State != netSettled || vb2.Txid != vb.Txid {
		t.Fatalf("after the chain view recovers: %+v", vb2)
	}
}

// TestNetInboxBound: a NET_SETTLEMENT for a period far past the ledger's
// next period is refused; one within lookahead_periods plus two is kept.
func TestNetInboxBound(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	l.step() // the sovereign steps set the ledger's next period
	q := l.stB.Paid
	q.mu.Lock()
	next := q.snap.NetNext
	q.mu.Unlock()
	limit := max(next, 1) + l.ab.c.Settlement.LookaheadPeriods + netInboxAhead
	payerA := l.stA.Pays
	for _, p := range []uint64{limit, limit + 1, 1 << 20} {
		body, _ := (&channel.NetSettlement{Period: p, Tx: []byte{1, 2, 3}}).Encode()
		payerA.mu.Lock()
		_ = payerA.sendLocked(channel.TypeNetSettlement, body)
		payerA.mu.Unlock()
	}
	l.quiesce()
	q.mu.Lock()
	_, kept := q.snap.NetInbox[limit]
	n := len(q.snap.NetInbox)
	q.mu.Unlock()
	if next != 1 || !kept || n != 1 {
		t.Fatalf("next %d; inbox: period %d kept %v, %d held", next, limit, kept, n)
	}
}

// TestNetMinimumCarry: a period whose net change is below
// minimum_settlement_sat pays nothing and carries the change; a later
// period pays it once the change carried reaches the minimum.
func TestNetMinimumCarry(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if minSat := l.ab.c.Pricing.MinimumSettlementSat; minSat != 546 {
		t.Fatalf("minimum %d", minSat)
	}
	l.next(900_000, 300_000) // A pays 600
	l.next(300_000, 0)       // +300: carried
	l.next(300_000, 0)       // +300: 600 carried, paid
	l.next(0, 100_000)       // -100: carried
	want := []struct {
		who string
		sat uint64
	}{{"A", 600}, {"none", 0}, {"A", 600}, {"none", 0}}
	for n := uint64(1); n <= 4; n++ {
		va, vb := l.view(l.stA, n), l.view(l.stB, n)
		if va.Doc != vb.Doc || l.payerOf(va) != want[n-1].who || va.Sat != want[n-1].sat {
			t.Fatalf("period %d: %+v %+v", n, va, vb)
		}
	}
	through, pos := l.stA.NetThrough()
	if !l.stA.SideA() {
		pos = -pos
	}
	if through != 4 || pos != 1100 {
		t.Fatalf("through %d, position %d", through, pos)
	}
}

// TestNetClosePaysPending: a close before the last period is reconciled
// waits for the final period (the one holding the close time), pays every
// pending period, the change carried below the minimum included, and only
// then closes the halves. A closed paying half still sends its net
// transaction until the peer acknowledges it.
func TestNetClosePaysPending(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.next(900_000, 300_000) // A pays 600
	// Period 2 is metered, and the close comes before it ends.
	l.period++
	for _, x := range []struct {
		h *netHalf
		b uint64
	}{{l.ab, 200_000}, {l.ba, 0}} {
		x.h.cum += x.b
		for _, st := range []*Station{x.h.payer, x.h.payee(t)} {
			if _, err := st.Ingest(netReading(x.h.c, 2, x.h.cum, x.b)); err != nil {
				t.Fatal(err)
			}
		}
	}
	_, end, _ := summary.PeriodBounds(l.ab.c, 2)
	l.clock.Set(end.Add(-30 * time.Second))
	for _, s := range []Sovereign{l.stA, l.stB} {
		if err := s.Close(l.ctx, "link_end"); err != nil {
			t.Fatal(err)
		}
		if closing, final := s.Closing(); !closing || final != 2 {
			t.Fatalf("closing %v through %d", closing, final)
		}
	}
	l.step()
	if l.stA.Pays.Info().Closed {
		t.Fatal("closed before the final period was paid")
	}
	// The payee cannot save, so it acknowledges nothing: A pays the final
	// period and closes with it unacknowledged.
	b := l.stB.Pays
	b.mu.Lock()
	path := b.cfg.StatePath
	b.cfg.StatePath = filepath.Join(t.TempDir(), "missing", "b.json")
	b.mu.Unlock()
	l.clock.Set(end.Add(3 * time.Second))
	l.step()
	va := l.view(l.stA, 2)
	if !l.stA.Pays.Info().Closed || va.Sat != 200 || l.payerOf(va) != "A" || va.Acked {
		t.Fatalf("A after the final period: closed %v, %+v", l.stA.Pays.Info().Closed, va)
	}
	b.mu.Lock()
	b.cfg.StatePath = path
	b.mu.Unlock()
	l.step()
	va, vb := l.view(l.stA, 2), l.view(l.stB, 2)
	if !va.Acked || va.State != netSettled || vb.State != netSettled || va.Txid != vb.Txid {
		t.Fatalf("after close: A %+v B %+v", va, vb)
	}
	for _, s := range []Sovereign{l.stA, l.stB} {
		if through, _ := s.NetThrough(); through != 2 || !s.Pays.Info().Closed || !s.Paid.Info().Closed {
			t.Fatalf("through %d, closed %v %v", through, s.Pays.Info().Closed, s.Paid.Info().Closed)
		}
	}
	// A net-settle half does not close around the sovereign close.
	l2 := newNetLink(t, nil)
	if err := l2.stA.Pays.Close(l2.ctx, "direct"); !errors.Is(err, ErrNotYet) {
		t.Fatalf("a direct close: %v", err)
	}
}

// TestSovereignCheckTerms: Check refuses two halves that do not share the
// period terms.
func TestSovereignCheckTerms(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	for name, f := range map[string]func(c *contract.Contract){
		"interval":   func(c *contract.Contract) { c.Settlement.IntervalSec = 120 },
		"start":      func(c *contract.Contract) { c.EffectiveFrom = "2026-09-28T00:00:30Z" },
		"end":        func(c *contract.Contract) { c.ExpiresAt = "2026-10-29T00:00:00Z" },
		"lookahead":  func(c *contract.Contract) { c.Settlement.LookaheadPeriods = 2 },
		"stale":      func(c *contract.Contract) { c.Enforcement.StaleWindows = 2 },
		"depth":      func(c *contract.Contract) { c.Settlement.ConfirmationDepth = 2 },
		"minimum":    func(c *contract.Contract) { c.Pricing.MinimumSettlementSat = 1000 },
		"discipline": func(c *contract.Contract) { c.Arrangement.Discipline = contract.DisciplinePrepay },
	} {
		q := l.stA.Paid
		q.mu.Lock()
		orig := q.c
		cp := *orig
		f(&cp)
		q.c = &cp
		q.mu.Unlock()
		err := l.stA.Check()
		q.mu.Lock()
		q.c = orig
		q.mu.Unlock()
		if !errors.Is(err, ErrConfig) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := l.stA.Check(); err != nil {
		t.Fatal(err)
	}
}

// TestNetSettleNeedsSovereign: a station not declared to run the sovereign
// net step refuses a net-settle contract, payer and payee alike.
func TestNetSettleNeedsSovereign(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	for _, st := range []*Station{l.ab.payer, l.ab.payee(t)} {
		cfg := st.cfg
		cfg.NetSettle, cfg.StatePath = false, ""
		if _, err := newStation(cfg, st.Contract()); !errors.Is(err, ErrConfig) || !errors.Is(err, ErrNetSettleDaemon) {
			t.Fatalf("%s: %v", st.role, err)
		}
	}
}

// TestNetSeenUnminedStale: a net transaction the payee checked and its
// chain holds, but that is not mined, is a stale control input and never
// owed (mining is not a payment deadline): the gate holds stale_windows
// credit windows, then throttles, and never lapses, drops or escalates on
// it, even under lapse_action drop. Once it is mined to depth the period
// settles and the gate is funded again.
func TestNetSeenUnminedStale(t *testing.T) {
	t.Parallel()
	const windows = 2
	l := newNetLink(t, func(c *contract.Contract) {
		c.Enforcement.StaleWindows = windows
		c.Enforcement.LapseAction = contract.LapseDrop
	})
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	for _, st := range []*Station{l.stA.Pays, l.stB.Paid} {
		st.mu.Lock()
		st.cfg.Policy.MineOnBroadcast = false
		st.mu.Unlock()
	}
	l.next(900_000, 300_000)
	va, vb := l.view(l.stA, 1), l.view(l.stB, 1)
	if vb.State != netSeen || !va.Acked || va.State != netAcked {
		t.Fatalf("A %s acked %v, B %s", va.State, va.Acked, vb.State)
	}
	gate := l.stB.Paid.Gate()
	terms := enforce.TermsOf(l.ab.c)
	_, end, _ := summary.PeriodBounds(l.ab.c, 1)
	stale := end.Add(l.stB.Paid.cfg.Policy.Grace + terms.CreditWindow())
	l.clock.Set(stale.Add(terms.StaleHold() - time.Second))
	l.step()
	if st := gate.Status(); st.Action != enforce.ActionFunded || !st.Stale {
		t.Fatalf("within the hold: %+v", st)
	}
	for i := 0; i < 4; i++ {
		l.clock.Set(stale.Add(terms.StaleHold() + time.Duration(i)*terms.CreditWindow() + time.Second))
		l.step()
		st := gate.Status()
		if st.State != enforce.StateFunded || st.Action != enforce.ActionThrottled || st.Reason != enforce.ReasonControlStale || st.Inputs.OwedSat != 0 || st.Escalated {
			t.Fatalf("seen, unmined, %d windows past the hold: %+v", i, st)
		}
		if v := l.view(l.stB, 1); v.State != netSeen || v.Txid != vb.Txid {
			t.Fatalf("the seen period changed: %+v", v)
		}
	}
	if _, err := l.chain.Mine(); err != nil {
		t.Fatal(err)
	}
	l.step()
	if st := gate.Status(); st.Action != enforce.ActionFunded || l.view(l.stB, 1).State != netSettled || l.view(l.stA, 1).State != netSettled {
		t.Fatalf("mined: %+v", st)
	}
}
