package reconcile

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/summary"
)

var update = flag.Bool("update", false, "rewrite golden files")

const (
	cu1  = "cu_lab000000001"
	cu2  = "cu_lab000000002"
	edge = "lab-edge-1"
)

var both = []string{contract.DirEgress, contract.DirIngress}

func usageContract() *contract.Contract {
	return summary.ExampleContract("reconcile", contract.SchemaUsageV1, []string{cu1, cu2}, both)
}

func schedules(ss ...*summary.Schedule) map[string]*summary.Schedule {
	out := map[string]*summary.Schedule{}
	for _, s := range ss {
		ref, err := s.Ref()
		if err != nil {
			panic(err)
		}
		out[ref] = s
	}
	return out
}

func newRec(t *testing.T, c *contract.Contract, ss ...*summary.Schedule) *Reconciler {
	t.Helper()
	if len(ss) == 0 {
		ss = []*summary.Schedule{summary.ExampleSchedule()}
	}
	r, err := New(Config{Contract: c, Schedules: schedules(ss...)})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// u is a usage-v1 leaf of period n with bytes cumulative b (packets and txs
// follow bytes so every field reconciles).
func u(c *contract.Contract, n uint64, consumer, class, dir string, b uint64) leaf.Leaf {
	s, e, _ := summary.PeriodBounds(c, n)
	d := min(b, 100)
	return leaf.UsageV1{
		Bytes: d, BytesCumulative: b, Class: class, ConsumerID: consumer, Dir: dir, EdgeID: edge,
		Packets: d / 10, PacketsCumulative: b / 10, PeriodEnd: canon.FormatTime(e), PeriodStart: canon.FormatTime(s),
		SchemaID: leaf.SchemaUsageV1, Txs: d / 100, TxsCumulative: b / 100,
	}
}

// side builds a party's METER_SUMMARY, sends it through its wire encoding,
// and wraps it in a stand-in signed envelope (the lane's format is not this
// package's; any canonical JSON is carried as evidence).
func side(t *testing.T, c *contract.Contract, n uint64, party string, ls ...leaf.Leaf) Side {
	t.Helper()
	m, err := summary.BuildMeterSummary(c, n, ls)
	if err != nil {
		t.Fatal(err)
	}
	b, err := m.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := summary.DecodeMeterSummary(b)
	if err != nil {
		t.Fatal(err)
	}
	env := fmt.Sprintf(`{"body":%s,"sender":%q,"sig":"00","type":"METER_SUMMARY"}`, b, party)
	return Side{Summary: got, Signed: json.RawMessage(env)}
}

func egressAll(r *Result) uint64 {
	return r.Summary.Directions[leaf.DirEgress].Dims["egress.bytes"]
}

func TestEqualMetersSettle(t *testing.T) {
	c := usageContract()
	r := newRec(t, c)
	res, err := r.Reconcile(1, 2,
		side(t, c, 1, Payer, u(c, 1, cu1, leaf.ClassAll, leaf.DirEgress, 5000), u(c, 1, cu1, "tx", leaf.DirEgress, 5000)),
		side(t, c, 1, Payee, u(c, 1, cu1, leaf.ClassAll, leaf.DirEgress, 5000), u(c, 1, cu1, "tx", leaf.DirEgress, 5000)))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Flags) != 0 || len(res.Faults) != 0 {
		t.Fatalf("flags %v faults %v", res.Flags, res.Faults)
	}
	if egressAll(res) != 5000 || res.Summary.Seq != 2 {
		t.Fatalf("summary %+v", res.Summary)
	}
	sat, err := summary.Rate(res.Summary, summary.ExampleSchedule())
	if err != nil || sat != 5 {
		t.Fatalf("rate %d %v (example: 1 sat per 1000 egress bytes)", sat, err)
	}
	if res.Summary.Directions[leaf.DirIngress].LeafCount != 0 {
		t.Fatal("ingress leaves from nowhere")
	}
	h, _ := res.Summary.Hash()
	if h != res.Hash || !bytes.Equal(res.Encoded, mustEncode(t, res.Summary)) {
		t.Fatal("hash is not SHA-256 of the canonical bytes")
	}
}

func mustEncode(t *testing.T, s *summary.Summary) []byte {
	b, err := s.Encode()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestLowerSettles: the conservative lower cumulative settles, never the
// average, and a settled cumulative never falls.
func TestLowerSettles(t *testing.T) {
	c := usageContract()
	r := newRec(t, c)
	steps := []struct {
		payer, payee, want uint64
		flagged            bool
	}{
		{990, 1000, 990, false},   // payer lower, 1 percent: within tolerance
		{2000, 1500, 1500, true},  // payee lower, beyond tolerance: still settles lower
		{1400, 3000, 1500, true},  // a payer meter below the settled value cannot pull it down
		{4000, 4010, 4000, false}, // back within tolerance
	}
	for i, s := range steps {
		n := uint64(i + 1)
		res, err := r.Reconcile(n, uint32(n+1),
			side(t, c, n, Payer, u(c, n, cu1, leaf.ClassAll, leaf.DirEgress, s.payer)),
			side(t, c, n, Payee, u(c, n, cu1, leaf.ClassAll, leaf.DirEgress, s.payee)))
		if err != nil {
			t.Fatal(err)
		}
		if got := egressAll(res); got != s.want {
			t.Fatalf("period %d settled %d, want %d", n, got, s.want)
		}
		if (len(res.Flags) > 0) != s.flagged {
			t.Fatalf("period %d flags %v", n, res.Flags)
		}
	}
}

// TestLostPayeeRecordHeals: the payee loses period 2's record; its meter
// carries the volume into period 3's cumulative, and the lower cumulative
// settles the gap (the lower of two deltas would lose it for good).
func TestLostPayeeRecordHeals(t *testing.T) {
	c := usageContract()
	r := newRec(t, c)
	res1, _ := r.Reconcile(1, 2,
		side(t, c, 1, Payer, u(c, 1, cu1, leaf.ClassAll, leaf.DirEgress, 1000)),
		side(t, c, 1, Payee, u(c, 1, cu1, leaf.ClassAll, leaf.DirEgress, 1000)))
	res2, err := r.Reconcile(2, 3, side(t, c, 2, Payer, u(c, 2, cu1, leaf.ClassAll, leaf.DirEgress, 2000)), Side{})
	if err != nil {
		t.Fatal(err)
	}
	if egressAll(res2) != 1000 || len(res2.Flags) != 1 || res2.Summary.Directions[leaf.DirEgress].LeafCount != 0 {
		t.Fatalf("period 2 without the payee: %+v flags %v", res2.Summary.Directions, res2.Flags)
	}
	if len(res2.Faults) != 1 || res2.Faults[0].Party != Payee || res2.Faults[0].Index != -1 {
		t.Fatalf("faults %v", res2.Faults)
	}
	res3, _ := r.Reconcile(3, 4,
		side(t, c, 3, Payer, u(c, 3, cu1, leaf.ClassAll, leaf.DirEgress, 3000)),
		side(t, c, 3, Payee, u(c, 3, cu1, leaf.ClassAll, leaf.DirEgress, 3000)))
	if egressAll(res3) != 3000 || res3.Summary.Directions[leaf.DirEgress].UnitsDelta != 2000 || len(res3.Flags) != 0 {
		t.Fatalf("period 3 did not heal: %+v", res3.Summary.Directions[leaf.DirEgress])
	}
	s1, _ := summary.Rate(res1.Summary, summary.ExampleSchedule())
	s3, _ := summary.Rate(res3.Summary, summary.ExampleSchedule())
	if s1 != 1 || s3 != 3 {
		t.Fatalf("ratings %d %d", s1, s3)
	}
}

// TestOneTimeGapFlagsOnce: a payer that once counts more than the payee (a
// record the payee dropped, an off mark taken back too late) leaves a
// constant gap. That period is flagged and no later one: measured only from
// the lower settled cumulative, every later payer delta carries the gap
// and three periods raise a dispute. A payer that takes volume back is not
// flagged for it, one that keeps reading high still is every period, and
// so is one that once read low: the payee is short until the cumulatives
// realign.
func TestOneTimeGapFlagsOnce(t *testing.T) {
	c := usageContract()
	for _, tc := range []struct {
		name         string
		payer, payee []uint64
		flagged      []bool
	}{
		{"payer once higher",
			[]uint64{1000, 2500, 3500, 4500, 5500}, []uint64{1000, 2000, 3000, 4000, 5000},
			[]bool{false, true, false, false, false}},
		{"payer once low",
			[]uint64{1000, 1500, 2500, 3500, 4500}, []uint64{1000, 2000, 3000, 4000, 5000},
			[]bool{false, true, true, true, true}},
		{"payer takes back",
			[]uint64{1000, 2500, 3000, 4000, 5000}, []uint64{1000, 2000, 3000, 4000, 5000},
			[]bool{false, true, false, false, false}},
		{"payer keeps reading high",
			[]uint64{1000, 2500, 4000, 5500, 7000}, []uint64{1000, 2000, 3000, 4000, 5000},
			[]bool{false, true, true, true, true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRec(t, c)
			disputes := 0
			for i := range tc.payer {
				n := uint64(i + 1)
				res, err := r.Reconcile(n, uint32(n+1),
					side(t, c, n, Payer, u(c, n, cu1, leaf.ClassAll, leaf.DirEgress, tc.payer[i])),
					side(t, c, n, Payee, u(c, n, cu1, leaf.ClassAll, leaf.DirEgress, tc.payee[i])))
				if err != nil {
					t.Fatal(err)
				}
				if (len(res.Flags) > 0) != tc.flagged[i] {
					t.Fatalf("period %d flags %v", n, res.Flags)
				}
				if res.Dispute != nil {
					disputes++
				}
				if want := min(tc.payer[i], tc.payee[i]); i > 0 && egressAll(res) < want && tc.payer[i] >= tc.payee[i] {
					t.Fatalf("period %d settled %d below the payee's %d", n, egressAll(res), want)
				}
			}
			if want := tc.name == "payer keeps reading high" || tc.name == "payer once low"; (disputes > 0) != want {
				t.Fatalf("%d disputes", disputes)
			}
		})
	}
}

// TestShaveBehindOneTimeExcess: a payer that once reports a huge
// cumulative on another key (one the payee never reports, or a real one
// that settles at the payee's count) and then shaves a real key by under
// the tolerance each period is still flagged once the shaved gap passes
// it, and disputes follow. Padding the other key by the growing gap every
// period, to keep the totals level, is caught by the per-key shortfall.
func TestShaveBehindOneTimeExcess(t *testing.T) {
	c := usageContract()
	for _, tc := range []struct{ payeeReportsDecoy, pace bool }{{false, false}, {true, false}, {false, true}, {true, true}} {
		payeeReportsDecoy := tc.payeeReportsDecoy
		t.Run(fmt.Sprintf("decoy reported %v, padding keeps pace %v", tc.payeeReportsDecoy, tc.pace), func(t *testing.T) {
			r := newRec(t, c)
			flags, disputes := 0, 0
			const periods = 30
			for n := uint64(1); n <= periods; n++ {
				truth := n * 100_000
				shaved := truth - n*500 // 0.5 percent a period, under the 1 percent tolerance
				decoyPayer, decoyPayee := n*1000, n*1000
				switch {
				case tc.pace:
					decoyPayer += 250 * n * (n + 1) // grows each period by the gap, so the totals stay level
				case n >= 2:
					decoyPayer += 1_000_000_000
				}
				payer := []leaf.Leaf{u(c, n, cu1, leaf.ClassAll, leaf.DirEgress, shaved), u(c, n, cu2, leaf.ClassAll, leaf.DirEgress, decoyPayer)}
				payee := []leaf.Leaf{u(c, n, cu1, leaf.ClassAll, leaf.DirEgress, truth)}
				if payeeReportsDecoy {
					payee = append(payee, u(c, n, cu2, leaf.ClassAll, leaf.DirEgress, decoyPayee))
				}
				res, err := r.Reconcile(n, uint32(n+1), side(t, c, n, Payer, payer...), side(t, c, n, Payee, payee...))
				if err != nil {
					t.Fatal(err)
				}
				if len(res.Flags) > 0 {
					flags++
				}
				if res.Dispute != nil {
					disputes++
				}
			}
			if flags < periods/2 || disputes == 0 {
				t.Fatalf("shaving hidden: %d of %d periods flagged, %d disputes", flags, periods, disputes)
			}
		})
	}
}

// TestOneSidedKeys: a key only one party reports settles nothing and does
// not enter the tree; volume reaches settlement only through a key both
// report.
func TestOneSidedKeys(t *testing.T) {
	c := usageContract()
	r := newRec(t, c)
	res, _ := r.Reconcile(1, 2,
		side(t, c, 1, Payer, u(c, 1, cu1, leaf.ClassAll, leaf.DirEgress, 1000), u(c, 1, cu1, "block", leaf.DirEgress, 900)),
		side(t, c, 1, Payee, u(c, 1, cu1, leaf.ClassAll, leaf.DirEgress, 1000), u(c, 1, cu1, "tx", leaf.DirEgress, 800)))
	d := res.Summary.Directions[leaf.DirEgress]
	if _, ok := d.Dims["egress.bytes.block"]; ok {
		t.Fatal("a payer-only key settled")
	}
	if _, ok := d.Dims["egress.bytes.tx"]; ok {
		t.Fatal("a payee-only key settled")
	}
	// all (1000) minus no settled class: the aggregate's volume is unattributed.
	if d.Dims["egress.bytes"] != 1000 || d.Dims["egress.bytes.unattributed"] != 1000 || d.LeafCount != 2 {
		t.Fatalf("dims %v count %d", d.Dims, d.LeafCount)
	}
}

// TestUnattributed: the payee's listener lost a record's per-class detail;
// its aggregate cumulative carries the volume, the per-class key settles the
// lower per-class cumulative, and the derived leaf carries the difference.
func TestUnattributed(t *testing.T) {
	c := usageContract()
	r := newRec(t, c)
	res, _ := r.Reconcile(1, 2,
		side(t, c, 1, Payer, u(c, 1, cu1, leaf.ClassAll, leaf.DirEgress, 3000), u(c, 1, cu1, "tx", leaf.DirEgress, 3000)),
		side(t, c, 1, Payee, u(c, 1, cu1, leaf.ClassAll, leaf.DirEgress, 3000), u(c, 1, cu1, "tx", leaf.DirEgress, 1000)))
	d := res.Summary.Directions[leaf.DirEgress]
	if d.Dims["egress.bytes.tx"] != 1000 || d.Dims["egress.bytes.unattributed"] != 2000 || d.Dims["egress.bytes"] != 3000 {
		t.Fatalf("dims %v", d.Dims)
	}
	key := leaf.UsageV1{Class: leaf.ClassUnattributed, ConsumerID: cu1, Dir: leaf.DirEgress, EdgeID: edge}.Key()
	p, err := res.Prove(leaf.DirEgress, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Verify(res.UsageRoot, leaf.SchemaUsageV1); err != nil {
		t.Fatal(err)
	}
	// Next period: the classes catch up in step, so unattributed holds (it
	// never falls) and is re-emitted with a zero delta.
	res2, _ := r.Reconcile(2, 3,
		side(t, c, 2, Payer, u(c, 2, cu1, leaf.ClassAll, leaf.DirEgress, 4000), u(c, 2, cu1, "tx", leaf.DirEgress, 4000)),
		side(t, c, 2, Payee, u(c, 2, cu1, leaf.ClassAll, leaf.DirEgress, 4000), u(c, 2, cu1, "tx", leaf.DirEgress, 2000)))
	d2 := res2.Summary.Directions[leaf.DirEgress]
	if d2.Dims["egress.bytes.unattributed"] != 2000 || d2.Dims["egress.bytes.tx"] != 2000 || d2.LeafCount != 3 {
		t.Fatalf("period 2 dims %v count %d", d2.Dims, d2.LeafCount)
	}
	// A meter that sends a derived leaf commits a peer fault.
	bad := u(c, 3, cu1, leaf.ClassUnattributed, leaf.DirEgress, 1)
	payer := side(t, c, 3, Payer, u(c, 3, cu1, leaf.ClassAll, leaf.DirEgress, 5000), bad)
	res3, err := r.Reconcile(3, 4, payer, side(t, c, 3, Payee, u(c, 3, cu1, leaf.ClassAll, leaf.DirEgress, 5000)))
	if err != nil {
		t.Fatal(err)
	}
	if !hasFault(res3, Payer, "derived") {
		t.Fatalf("faults %v", res3.Faults)
	}
}

func hasFault(r *Result, party, substr string) bool {
	for _, f := range r.Faults {
		if f.Party == party && strings.Contains(f.Reason, substr) {
			return true
		}
	}
	return false
}

// TestPeerFaults: one bad leaf is flagged and treated as absent; the rest
// of the summary still reconciles.
func TestPeerFaults(t *testing.T) {
	c := usageContract()
	r := newRec(t, c)
	payer := side(t, c, 1, Payer, u(c, 1, cu1, leaf.ClassAll, leaf.DirEgress, 1000), u(c, 1, cu2, leaf.ClassAll, leaf.DirEgress, 700))
	// A leaf with an unknown member under the pinned schema id.
	payer.Summary.Leaves[1] = json.RawMessage(bytes.Replace(payer.Summary.Leaves[1], []byte(`{"bytes"`), []byte(`{"a":1,"bytes"`), 1))
	// A duplicate key, and a leaf of a stranger.
	payer.Summary.Leaves = append(payer.Summary.Leaves, payer.Summary.Leaves[0],
		u(c, 1, "cu_stranger", leaf.ClassAll, leaf.DirEgress, 5).Encode())
	payee := side(t, c, 1, Payee, u(c, 1, cu1, leaf.ClassAll, leaf.DirEgress, 1000), u(c, 1, cu2, leaf.ClassAll, leaf.DirEgress, 700))
	res, err := r.Reconcile(1, 2, payer, payee)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"round-trip", "duplicate", "subject", "declared roots"} {
		if !hasFault(res, Payer, want) {
			t.Errorf("no %q fault in %v", want, res.Faults)
		}
	}
	// cu1's key appeared twice, so it is absent from the payer; cu2's
	// leaf was malformed: nothing settles for either, and nothing breaks.
	if res.Summary.Directions[leaf.DirEgress].LeafCount != 0 {
		t.Fatalf("faulted keys settled: %+v", res.Summary.Directions[leaf.DirEgress])
	}
	// A whole summary for another channel is absent.
	other := summary.ExampleContract("other", contract.SchemaUsageV1, []string{cu1}, both)
	res2, err := r.Reconcile(2, 3, side(t, other, 2, Payer, u(other, 2, cu1, leaf.ClassAll, leaf.DirEgress, 1)), Side{})
	if err != nil || !hasFault(res2, Payer, "channel_id") {
		t.Fatalf("other channel: %v %v", err, res2)
	}
}

// TestDispute: persistent divergence beyond tolerance raises a dispute
// after three consecutive flagged periods, with both signed summaries and
// proofs that verify against each party's own usage root.
func TestDispute(t *testing.T) {
	c := usageContract()
	r := newRec(t, c)
	var disputes []*Dispute
	for n := uint64(1); n <= 7; n++ {
		payee := n * 1000
		payer := payee / 2 // the payer's meter reads half: beyond any tolerance
		if n == 4 {
			payer = payee // a clean period resets the streak
		}
		res, err := r.Reconcile(n, uint32(n+1),
			side(t, c, n, Payer, u(c, n, cu1, leaf.ClassAll, leaf.DirEgress, payer), u(c, n, cu2, leaf.ClassAll, leaf.DirEgress, 10*n)),
			side(t, c, n, Payee, u(c, n, cu1, leaf.ClassAll, leaf.DirEgress, payee), u(c, n, cu2, leaf.ClassAll, leaf.DirEgress, 10*n)))
		if err != nil {
			t.Fatal(err)
		}
		if res.Dispute != nil {
			disputes = append(disputes, res.Dispute)
		}
		if n == 3 && res.Dispute == nil {
			t.Fatal("no dispute after three flagged periods")
		}
	}
	if len(disputes) != 2 || fmt.Sprint(disputes[1].FlaggedPeriods) != "[5 6 7]" {
		t.Fatalf("disputes %d, second over %v", len(disputes), disputes[len(disputes)-1].FlaggedPeriods)
	}
	d := disputes[0]
	b, err := d.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := canon.Parse(b, canon.Limits{MaxBytes: 1 << 20, MaxDepth: 8, MaxMembers: 1 << 16}); err != nil {
		t.Fatalf("dispute is not canonical: %v", err)
	}
	for _, s := range []DisputeSide{d.Payer, d.Payee} {
		if len(s.Signed) == 0 || len(s.Proofs) != 1 {
			t.Fatalf("side evidence: signed %d bytes, %d proofs", len(s.Signed), len(s.Proofs))
		}
		root, _ := summary.RefBytes(s.UsageRoot)
		l, err := s.Proofs[0].Verify(root, leaf.SchemaUsageV1)
		if err != nil {
			t.Fatal(err)
		}
		if l.Subject() != cu1 {
			t.Fatalf("proved the wrong leaf: %s (the divergent one is %s)", l.Subject(), cu1)
		}
	}
	if d.Payer.Proofs[0].Leaf == nil || bytes.Equal(d.Payer.Proofs[0].Leaf, d.Payee.Proofs[0].Leaf) {
		t.Fatal("the two parties' proofs should prove their own, differing leaves")
	}
}

// TestSegmentCrossing is the rating golden across a segment boundary: usage
// before the segment keeps its old price (segment_base), usage after it is
// rated under the new schedule. Every rate is a LABELED EXAMPLE.
func TestSegmentCrossing(t *testing.T) {
	s1 := summary.ExampleSchedule() // example: 1 sat per 1,000 egress bytes
	s2 := &summary.Schedule{        // example: 5 sat per 1,000 egress bytes
		Prices:   map[string]summary.Price{"egress.bytes": {Per: 1000, Sat: 5}},
		Rounding: summary.RoundingCeil, Schema: summary.SchemaRates,
	}
	ref2, _ := s2.Ref()
	c := usageContract()
	r := newRec(t, c, s1, s2)
	var docs []string
	var rates []uint64
	for n := uint64(1); n <= 4; n++ {
		if n == 3 {
			next := *c
			next.Segments = []contract.Segment{{EffectiveFrom: "2026-09-28T00:02:00Z", RateScheduleRef: ref2}}
			bad := *c
			bad.Segments = []contract.Segment{{EffectiveFrom: "2026-09-28T00:01:00Z", RateScheduleRef: ref2}}
			if err := r.UpdateContract(&bad); !errors.Is(err, ErrContract) {
				t.Fatal("a segment repricing reconciled usage was accepted")
			}
			if err := r.UpdateContract(&next); err != nil {
				t.Fatal(err)
			}
			c = &next
		}
		b := n * 2500
		res, err := r.Reconcile(n, uint32(n+1),
			side(t, c, n, Payer, u(c, n, cu1, leaf.ClassAll, leaf.DirEgress, b)),
			side(t, c, n, Payee, u(c, n, cu1, leaf.ClassAll, leaf.DirEgress, b)))
		if err != nil {
			t.Fatal(err)
		}
		sched := s1
		if n >= 3 {
			sched = s2
		}
		sat, err := summary.Rate(res.Summary, sched)
		if err != nil {
			t.Fatal(err)
		}
		rates = append(rates, sat)
		docs = append(docs, string(res.Encoded))
		if err := res.Summary.CheckContract(c); err != nil {
			t.Fatal(err)
		}
	}
	// 2,500 bytes a period. Periods 1-2 under s1: ceil(2.5)=3, ceil(5)=5.
	// Period 3 base = {sat 5, 5,000 bytes}; +2,500 at 5/1000 = 12.5 -> 13: 18.
	// Period 4: 5 + ceil(5,000 * 5 / 1000) = 30. Usage before the segment is
	// never repriced at 5/1000 (that would be 50 at period 4).
	if fmt.Sprint(rates) != "[3 5 18 30]" {
		t.Fatalf("rates %v", rates)
	}
	golden := strings.Join(docs, "\n") + "\n" + fmt.Sprint(rates) + "\n"
	path := filepath.Join("testdata", "segment-crossing.txt")
	if *update {
		if err := os.WriteFile(path, []byte(golden), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if golden != string(want) {
		t.Fatalf("segment golden differs:\n%s", golden)
	}
}

// TestNothingChangesOnError: a schedule the reconciler does not hold stops
// the period cleanly; state is untouched and the period can be retried.
func TestNothingChangesOnError(t *testing.T) {
	s2 := &summary.Schedule{Prices: map[string]summary.Price{"egress.bytes": {Per: 1000, Sat: 5}}, Rounding: summary.RoundingCeil, Schema: summary.SchemaRates}
	ref2, _ := s2.Ref()
	c := usageContract()
	c.Segments = []contract.Segment{{EffectiveFrom: "2026-09-28T00:01:00Z", RateScheduleRef: ref2}}
	r, _ := New(Config{Contract: c, Schedules: map[string]*summary.Schedule{}})
	mk := func(n uint64) (Side, Side) {
		return side(t, c, n, Payer, u(c, n, cu1, leaf.ClassAll, leaf.DirEgress, 1000*n)),
			side(t, c, n, Payee, u(c, n, cu1, leaf.ClassAll, leaf.DirEgress, 1000*n))
	}
	a, b := mk(1)
	if _, err := r.Reconcile(1, 2, a, b); err != nil {
		t.Fatal(err)
	}
	a, b = mk(2)
	if _, err := r.Reconcile(2, 3, a, b); !errors.Is(err, ErrSchedule) {
		t.Fatalf("missing schedule: %v", err)
	}
	if r.Last() != 1 {
		t.Fatal("a failed period advanced the reconciler")
	}
	if _, err := r.Reconcile(3, 4, a, b); !errors.Is(err, ErrOrder) {
		t.Fatal("period skipped")
	}
	r.cfg.Schedules = schedules(summary.ExampleSchedule(), s2)
	res, err := r.Reconcile(2, 3, a, b)
	if err != nil || res.Summary.SegmentBase.Sat != 1 {
		t.Fatalf("retry: %v %+v", err, res)
	}
}

// TestBothPartiesAgree: payer and payee each run a reconciler over the same
// two summaries and compute identical bytes, so one hash.
func TestBothPartiesAgree(t *testing.T) {
	c := usageContract()
	a, b := newRec(t, c), newRec(t, c)
	for n := uint64(1); n <= 3; n++ {
		p := side(t, c, n, Payer, u(c, n, cu1, leaf.ClassAll, leaf.DirEgress, 1000*n), u(c, n, cu1, "tx", leaf.DirEgress, 900*n),
			u(c, n, cu2, leaf.ClassAll, leaf.DirEgress, 10*n), u(c, n, cu1, leaf.ClassAll, leaf.DirIngress, 5*n))
		q := side(t, c, n, Payee, u(c, n, cu1, leaf.ClassAll, leaf.DirEgress, 1001*n), u(c, n, cu1, "tx", leaf.DirEgress, 880*n),
			u(c, n, cu2, leaf.ClassAll, leaf.DirEgress, 10*n), u(c, n, cu1, leaf.ClassAll, leaf.DirIngress, 5*n))
		ra, err := a.Reconcile(n, uint32(n+1), p, q)
		if err != nil {
			t.Fatal(err)
		}
		rb, _ := b.Reconcile(n, uint32(n+1), p, q)
		if ra.Hash != rb.Hash {
			t.Fatalf("period %d: the parties disagree", n)
		}
		root, _ := ra.Summary.UsageRoot()
		if root != ra.UsageRoot {
			t.Fatal("result usage root is not the summary's")
		}
		for _, d := range both {
			tr := ra.Trees[d]
			for i := 0; i < tr.Count(); i++ {
				pr, err := ra.Prove(d, tr.Leaf(i).Key())
				if err != nil {
					t.Fatal(err)
				}
				if _, err := pr.Verify(ra.UsageRoot, leaf.SchemaUsageV1); err != nil {
					t.Fatalf("%s leaf %d: %v", d, i, err)
				}
			}
		}
	}
	if a.Latest().Directions[leaf.DirIngress].Dims["ingress.bytes"] != 15 {
		t.Fatalf("ingress %v", a.Latest().Directions[leaf.DirIngress].Dims)
	}
}

func TestFlow5AndBgwChannels(t *testing.T) {
	c := summary.ExampleContract("flow", contract.SchemaFlow5V1, []string{"link-a"}, []string{contract.DirEgress})
	r := newRec(t, c)
	mk := func(first, last, bab uint64) leaf.Leaf {
		return leaf.Flow5V1{
			BytesAB: bab, BytesABCumulative: bab, Dport: 443, Dst: "2001:db8::b:1", FirstSeen: first, LastSeen: last,
			Link: "link-a", PacketsAB: 1, PacketsABCumulative: 1, Proto: 6, SchemaID: leaf.SchemaFlow5V1, Sport: 40000, Src: "2001:db8::a:1",
		}
	}
	res, err := r.Reconcile(1, 2, side(t, c, 1, Payer, mk(100, 150, 995)), side(t, c, 1, Payee, mk(90, 160, 1000)))
	if err != nil {
		t.Fatal(err)
	}
	f := res.Trees[leaf.DirEgress].Leaf(0).(leaf.Flow5V1)
	if f.FirstSeen != 90 || f.LastSeen != 160 || f.BytesABCumulative != 995 || len(res.Flags) != 0 {
		t.Fatalf("flow %+v flags %v", f, res.Flags)
	}
}

// pricedContract pins sched (a labeled example schedule) in a usage-v1
// contract.
func pricedContract(t *testing.T, sched *summary.Schedule) *contract.Contract {
	t.Helper()
	c := usageContract()
	ref, err := sched.Ref()
	if err != nil {
		t.Fatal(err)
	}
	c.Pricing.RateScheduleRef = ref
	return c
}

func exampleRates(prices map[string]summary.Price) *summary.Schedule {
	return &summary.Schedule{Prices: prices, Rounding: summary.RoundingCeil, Schema: summary.SchemaRates}
}

// TestOmittedPricedClassFlagged: the payer reports the aggregate honestly
// but omits its priced class leaves. The priced class dimension is checked
// on its own, so every period is flagged and the third raises a dispute.
func TestOmittedPricedClassFlagged(t *testing.T) {
	sched := exampleRates(map[string]summary.Price{"egress.bytes.tx": {Per: 1, Sat: 1}}) // example rate
	c := pricedContract(t, sched)
	r := newRec(t, c, sched)
	for n := uint64(1); n <= 3; n++ {
		b := 1000 * n
		res, err := r.Reconcile(n, uint32(n+1),
			side(t, c, n, Payer, u(c, n, cu1, leaf.ClassAll, leaf.DirEgress, b)),
			side(t, c, n, Payee, u(c, n, cu1, leaf.ClassAll, leaf.DirEgress, b), u(c, n, cu1, "tx", leaf.DirEgress, b)))
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Flags) != 1 || res.Flags[0].Dim != "egress.bytes.tx" || res.Flags[0].PayerDelta != 0 || res.Flags[0].PayeeDelta != b {
			t.Fatalf("period %d flags %+v", n, res.Flags)
		}
		if (res.Dispute != nil) != (n == 3) {
			t.Fatalf("period %d dispute %v", n, res.Dispute != nil)
		}
	}
}

// TestZeroedPricedFieldFlagged: a payer zeroing a priced field (packets) on
// otherwise honest aggregate leaves is flagged.
func TestZeroedPricedFieldFlagged(t *testing.T) {
	sched := exampleRates(map[string]summary.Price{"egress.bytes": {Per: 1000, Sat: 1}, "egress.packets": {Per: 10, Sat: 1}}) // example rates
	c := pricedContract(t, sched)
	r := newRec(t, c, sched)
	zero := u(c, 1, cu1, leaf.ClassAll, leaf.DirEgress, 1000).(leaf.UsageV1)
	zero.Packets, zero.PacketsCumulative = 0, 0
	res, err := r.Reconcile(1, 2,
		side(t, c, 1, Payer, zero),
		side(t, c, 1, Payee, u(c, 1, cu1, leaf.ClassAll, leaf.DirEgress, 1000)))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Flags) != 1 || res.Flags[0].Dim != "egress.packets" || res.Flags[0].PayeeDelta != 100 {
		t.Fatalf("flags %+v", res.Flags)
	}
}

// TestLateClassDetailNotBilledTwice: class detail lagging in period 1 moves
// volume into unattributed; when it arrives in period 2 the class may not
// take it back (unattributed never falls), so the class increase is capped
// at the aggregate's headroom and classes plus unattributed never exceed
// the settled aggregate.
func TestLateClassDetailNotBilledTwice(t *testing.T) {
	sched := exampleRates(map[string]summary.Price{"egress.bytes.tx": {Per: 1, Sat: 1}, "egress.bytes.unattributed": {Per: 1, Sat: 1}}) // example rates
	c := pricedContract(t, sched)
	r := newRec(t, c, sched)
	steps := []struct {
		all, payerTx, payeeTx, wantSat uint64
	}{
		{1000, 1000, 600, 1000},  // payee's tx lags: 600 tx + 400 unattributed
		{1000, 1000, 1000, 1000}, // late tx detail, no new traffic: nothing billed twice
		{1100, 1100, 1100, 1100}, // new traffic: tx settles within the new headroom
	}
	for i, s := range steps {
		n := uint64(i + 1)
		res, err := r.Reconcile(n, uint32(n+1),
			side(t, c, n, Payer, u(c, n, cu1, leaf.ClassAll, leaf.DirEgress, s.all), u(c, n, cu1, "tx", leaf.DirEgress, s.payerTx)),
			side(t, c, n, Payee, u(c, n, cu1, leaf.ClassAll, leaf.DirEgress, s.all), u(c, n, cu1, "tx", leaf.DirEgress, s.payeeTx)))
		if err != nil {
			t.Fatal(err)
		}
		d := res.Summary.Directions[leaf.DirEgress].Dims
		for _, f := range []string{"bytes", "packets", "txs"} {
			if got := d["egress."+f+".tx"] + d["egress."+f+".unattributed"]; got > d["egress."+f] {
				t.Fatalf("period %d %s: classes + unattributed %d exceed the aggregate %d", n, f, got, d["egress."+f])
			}
		}
		sat, err := summary.Rate(res.Summary, sched)
		if err != nil || sat != s.wantSat {
			t.Fatalf("period %d rated %d (%v), want %d; dims %v", n, sat, err, s.wantSat, d)
		}
	}
}

// TestClassesCappedWithoutAggregate: class keys settling in a period whose
// aggregate did not reconcile cannot pass the last settled aggregate.
func TestClassesCappedWithoutAggregate(t *testing.T) {
	c := usageContract()
	r := newRec(t, c)
	res, err := r.Reconcile(1, 2,
		side(t, c, 1, Payer, u(c, 1, cu1, "tx", leaf.DirEgress, 700)),
		side(t, c, 1, Payee, u(c, 1, cu1, "tx", leaf.DirEgress, 700)))
	if err != nil {
		t.Fatal(err)
	}
	if got := res.Summary.Directions[leaf.DirEgress].Dims["egress.bytes.tx"]; got != 0 {
		t.Fatalf("class settled %d with no settled aggregate", got)
	}
}

// TestSignedEnvelopeMustBindSummary: an envelope whose body is not the
// summary reconciled is dropped from the dispute evidence and faulted.
func TestSignedEnvelopeMustBindSummary(t *testing.T) {
	c := usageContract()
	r := newRec(t, c)
	stale := side(t, c, 1, Payee, u(c, 1, cu1, leaf.ClassAll, leaf.DirEgress, 99))
	var res *Result
	for n := uint64(1); n <= 3; n++ {
		q := side(t, c, n, Payee, u(c, n, cu1, leaf.ClassAll, leaf.DirEgress, 2000*n))
		q.Signed = stale.Signed // canonical JSON, another summary's body
		var err error
		res, err = r.Reconcile(n, uint32(n+1), side(t, c, n, Payer, u(c, n, cu1, leaf.ClassAll, leaf.DirEgress, 1000*n)), q)
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, f := range res.Faults {
			found = found || (f.Party == Payee && f.Index == -1 && strings.Contains(f.Reason, "not the summary"))
		}
		if !found {
			t.Fatalf("period %d faults %v", n, res.Faults)
		}
	}
	if res.Dispute == nil || res.Dispute.Payee.Signed != nil || res.Dispute.Payer.Signed == nil {
		t.Fatalf("dispute %+v", res.Dispute)
	}
	if res.Dispute.Payee.UsageRoot == "" || len(res.Dispute.Payee.Proofs) == 0 {
		t.Fatal("payee proofs dropped with its envelope")
	}
	if _, why := bindSigned(json.RawMessage(`{"sig":"00"}`), stale.Summary); why == "" {
		t.Fatal("envelope without body accepted")
	}
}
