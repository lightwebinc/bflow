package station

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/lane"
	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/summary"
)

// pagedFlows is a period's flow count past one message's MaxMeterLeaves.
const pagedFlows = summary.MaxMeterLeaves + 476

// flowsReading is a flow5-v1 reading of period n on link: flows flows,
// each per bytes a period (cumulative n x per).
func flowsReading(c *contract.Contract, link string, n uint64, flows int, per uint64) meter.Reading {
	start, end, _ := summary.PeriodBounds(c, n)
	r := meter.Reading{Subject: link, Direction: leaf.DirEgress, PeriodStart: start, PeriodEnd: end, Epoch: 1,
		RecordID: fmt.Sprintf("%s/%d/flows", link, n)}
	for i := 0; i < flows; i++ {
		lf := leaf.Flow5V1{BytesAB: per, BytesABCumulative: n * per, Dst: "2001:db8::b:1", Src: fmt.Sprintf("2001:db8::a:%x", i+1),
			Link: link, Proto: 6, Sport: 40000, Dport: 9000, FirstSeen: uint64(c.Start().Unix()), LastSeen: uint64(end.Unix()),
			SchemaID: leaf.SchemaFlow5V1}
		r.Leaves = append(r.Leaves, meter.Sample{Leaf: lf, Cumulative: true})
		r.Units += per
		r.UnitsCum += n * per
	}
	return r
}

// leafCount is the egress leaf count of a station's reconciled period n.
func leafCount(t *testing.T, st *Station, n uint64) uint64 {
	t.Helper()
	st.mu.Lock()
	defer st.mu.Unlock()
	res := st.results[n]
	if res == nil {
		t.Fatalf("period %d not reconciled", n)
	}
	return res.Summary.Directions[leaf.DirEgress].LeafCount
}

// TestPagedSummaryPrepay: a prepaid channel whose periods carry more flows
// than one METER_SUMMARY holds. Each side sends its summary in pages; both
// reconcile every flow, commit and settle on it, restart from their state
// files (the journal holds the pages), and carry on.
func TestPagedSummaryPrepay(t *testing.T) {
	t.Parallel()
	r := newRig(t, func(c *contract.Contract) {
		*c = *summary.ExampleContract("paged "+t.Name(), contract.SchemaFlow5V1, []string{netLinkID}, []string{contract.DirEgress})
	})
	r.start()
	c := r.payer.Contract()
	period := func(n uint64) {
		for _, st := range []*Station{r.payer, r.payee()} {
			if _, err := st.Ingest(flowsReading(c, netLinkID, n, pagedFlows, 1000)); err != nil {
				t.Fatal(err)
			}
		}
		_, end, _ := summary.PeriodBounds(c, n)
		r.clock.Set(end.Add(3 * time.Second))
		r.step()
	}
	period(1)
	period(2)
	pi, qi := r.payer.Info(), r.payee().Info()
	if pi.Reconciled != 2 || qi.Reconciled != 2 {
		t.Fatalf("reconciled: payer %d payee %d", pi.Reconciled, qi.Reconciled)
	}
	for _, st := range []*Station{r.payer, r.payee()} {
		if got := leafCount(t, st, 2); got != pagedFlows {
			t.Fatalf("period 2 reconciled %d leaves, want %d", got, pagedFlows)
		}
		if n := countEvents(st, "meter_summary", fmt.Sprintf("%d leaves in 2 pages", pagedFlows)); n != 2 {
			t.Fatalf("%d paged meter_summary events", n)
		}
		if n := countEvents(st, "peer_fault", ""); n != 0 {
			t.Fatalf("%d peer faults", n)
		}
	}
	ph, _ := r.payer.Reconciled(2)
	qh, _ := r.payee().Reconciled(2)
	if ph != qh {
		t.Fatal("the two sides reconciled different summaries")
	}
	// The floor is every flow's bytes: rating the reconciled summary of
	// period 2 gives what a single message's summary of the same leaves
	// would.
	r.payer.mu.Lock()
	floor, err := r.payer.rateLocked(r.payer.results[2].Summary)
	r.payer.mu.Unlock()
	if err != nil || floor == 0 || pi.BestCum < floor || qi.Gate.Action != enforce.ActionFunded {
		t.Fatalf("floor %d (%v), best %d, gate %s", floor, err, pi.BestCum, qi.Gate.Action)
	}
	// Restart both from their state files: the paged summaries replay.
	r.link.Close()
	r.sv.Close()
	if r.payer, err = Restore(r.ctx, r.pcfg); err != nil {
		t.Fatal(err)
	}
	r.start()
	if got := r.payer.Info(); got.Reconciled != 2 || got.BestCum != pi.BestCum {
		t.Fatalf("after restart: %+v", got)
	}
	period(3)
	if got, q := r.payer.Info(), r.payee().Info(); got.Reconciled != 3 || q.Reconciled != 3 || got.BestCum <= pi.BestCum {
		t.Fatalf("after period 3: payer %+v payee %+v", got, q)
	}
	if err := r.payer.Close(r.ctx, "test"); err != nil {
		t.Fatal(err)
	}
	r.quiesce()
	if !r.payer.Info().Closed || !r.payee().Info().Closed {
		t.Fatal("not closed")
	}
}

// TestNetPagedSummary: a net-settle link whose a-b half carries more flows
// a period than one METER_SUMMARY holds. Both stations reconcile every
// flow from the pages and the net payment of each period is the rated
// difference, mined and final on both.
func TestNetPagedSummary(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	for n := uint64(1); n <= 2; n++ {
		l.period++
		for _, st := range []*Station{l.ab.payer, l.ab.payee(t)} {
			if _, err := st.Ingest(flowsReading(l.ab.c, netLinkID, n, pagedFlows, 1000)); err != nil {
				t.Fatal(err)
			}
		}
		for _, st := range []*Station{l.ba.payer, l.ba.payee(t)} {
			if _, err := st.Ingest(netReading(l.ba.c, n, n*1000, 1000)); err != nil {
				t.Fatal(err)
			}
		}
		_, end, _ := summary.PeriodBounds(l.ab.c, n)
		l.clock.Set(end.Add(3 * time.Second))
		l.step()
	}
	l.mine(netBury)
	for n := uint64(1); n <= 2; n++ {
		for _, st := range []*Station{l.ab.payer, l.ab.payee(t)} {
			if got := leafCount(t, st, n); got != pagedFlows {
				t.Fatalf("period %d reconciled %d leaves, want %d", n, got, pagedFlows)
			}
		}
		va, vb := l.view(l.stA, n), l.view(l.stB, n)
		owedAB, _, _, _ := l.ab.payer.reconciledAt(n)
		owedBA, _, _, _ := l.ba.payer.reconciledAt(n)
		if va.Doc != vb.Doc || va.State != netSettled || vb.State != netSettled || l.payerOf(va) != "A" || va.Pos != int64(owedAB)-int64(owedBA) {
			t.Fatalf("period %d: A %+v B %+v (owed a-b %d, b-a %d)", n, va, vb, owedAB, owedBA)
		}
	}
}

// TestPageCollector: pages are held until all are in, a byte-identical
// repeat is ignored, and a page that disagrees drops the period's pages.
func TestPageCollector(t *testing.T) {
	c := summary.ExampleContract("pages", contract.SchemaFlow5V1, []string{netLinkID}, []string{contract.DirEgress})
	var leaves []leaf.Leaf
	_, end, _ := summary.PeriodBounds(c, 1)
	for i := 0; i < pagedFlows; i++ {
		leaves = append(leaves, leaf.Flow5V1{BytesAB: 1, BytesABCumulative: 1, Dst: "2001:db8::b:1", Src: fmt.Sprintf("2001:db8::a:%x", i+1),
			Link: netLinkID, Proto: 6, Sport: 1, Dport: 2, FirstSeen: uint64(c.Start().Unix()), LastSeen: uint64(end.Unix()),
			SchemaID: leaf.SchemaFlow5V1})
	}
	ms, err := summary.BuildMeterSummary(c, 1, leaves)
	if err != nil {
		t.Fatal(err)
	}
	pages := ms.Paginate()
	if len(pages) != 2 || len(pages[0].Leaves) != summary.MaxMeterLeaves || len(pages[1].Leaves) != pagedFlows-summary.MaxMeterLeaves {
		t.Fatalf("%d pages", len(pages))
	}
	ch, _ := c.Channel()
	d := keys.LabDeriver("pages")
	seal := func(p *summary.MeterSummary, seq uint64) (json.RawMessage, []byte) {
		body, err := p.Encode()
		if err != nil {
			t.Fatal(err)
		}
		e, err := lane.Seal(lane.DeriverSigner{D: d}, ch, lane.TypeMeterSummary, seq, c.Start(), body)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := e.Encode()
		return raw, body
	}
	var pc pageCollector
	r1, b1 := seal(pages[0], 1)
	if whole, _, err := pc.add(r1, b1, pages[0]); whole != nil || err != nil {
		t.Fatalf("page 1 alone: %v", err)
	}
	r1b, _ := seal(pages[0], 2) // the same page again, re-sealed
	if whole, _, err := pc.add(r1b, b1, pages[0]); whole != nil || err != nil {
		t.Fatalf("page 1 repeated: %v", err)
	}
	r2, b2 := seal(pages[1], 3)
	whole, joined, err := pc.add(r2, b2, pages[1])
	if err != nil || whole == nil || len(joined.Leaves) != pagedFlows {
		t.Fatalf("both pages: %v", err)
	}
	got, err := storedSummary(whole, nil)
	if err != nil || len(got.Leaves) != pagedFlows || got.Pages != 0 {
		t.Fatalf("stored: %v", err)
	}
	if envs, _ := pageEnvs(whole); len(envs) != 2 || string(envs[0]) != string(r1) {
		t.Fatal("the first copy of page 1 is kept")
	}
	// A page 2 whose totals differ from page 1's drops both.
	bad := *pages[1]
	bad.Directions = map[string]summary.MeterDirection{leaf.DirEgress: {LeafCount: 1, LeafRoot: pages[1].Directions[leaf.DirEgress].LeafRoot}}
	rb, bb := seal(&bad, 4)
	if _, _, err := pc.add(r1, b1, pages[0]); err != nil {
		t.Fatal(err)
	}
	if _, _, err := pc.add(rb, bb, &bad); err == nil {
		t.Fatal("a disagreeing page was taken")
	}
	if len(pc.sets) != 0 {
		t.Fatal("pages kept after a disagreement")
	}
	// A second, different copy of one page drops the period too.
	other := *pages[0]
	other.Leaves = append([]json.RawMessage(nil), pages[0].Leaves...)
	other.Leaves[0], other.Leaves[1] = other.Leaves[1], other.Leaves[0]
	ro, bo := seal(&other, 5)
	_, _, _ = pc.add(r1, b1, pages[0])
	if _, _, err := pc.add(ro, bo, &other); err == nil {
		t.Fatal("a second, different page 1 was taken")
	}
	// At most maxPagedPeriods periods open at once.
	for n := uint64(1); n <= maxPagedPeriods+1; n++ {
		p := *pages[0]
		p.Seq = n
		raw, body := seal(&p, 10+n)
		_, _, err := pc.add(raw, body, &p)
		if n <= maxPagedPeriods && err != nil || n > maxPagedPeriods && err != errPagesFull {
			t.Fatalf("period %d: %v", n, err)
		}
	}
	pc.forget(maxPagedPeriods)
	if len(pc.sets) != 0 {
		t.Fatal("forget kept periods")
	}
}
