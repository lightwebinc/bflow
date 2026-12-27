package reconcile

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/summary"
)

// resend re-encodes a side's summary after a test changed it, so the
// stand-in envelope binds what is reconciled and only the change is judged.
func resend(t *testing.T, s Side, party string) Side {
	t.Helper()
	b, err := s.Summary.Encode()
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

func declaredFaults(r *Result) []Fault {
	var out []Fault
	for _, f := range r.Faults {
		if strings.HasPrefix(f.Reason, "declared") || strings.HasPrefix(f.Reason, "leaves are not") {
			out = append(out, f)
		}
	}
	return out
}

// period3 is a payee's view of one period: two subjects on egress and one
// on ingress, so order is judged within and across directions.
func period3(c *contract.Contract, n, base uint64) []leaf.Leaf {
	return []leaf.Leaf{
		u(c, n, cu1, leaf.ClassAll, leaf.DirEgress, base+1000),
		u(c, n, cu2, leaf.ClassAll, leaf.DirEgress, base+700),
		u(c, n, cu1, leaf.ClassAll, leaf.DirIngress, base+300),
	}
}

// TestDeclaredTotalsAndOrder: a peer whose units_delta, units_cumulative or
// leaf order is not what its leaves give is inconsistent. Its leaves still
// reconcile (the totals decide nothing), but no proof is drawn from it.
func TestDeclaredTotalsAndOrder(t *testing.T) {
	c := usageContract()
	clean := func() (*Result, Side, Side) {
		r := newRec(t, c)
		ps := side(t, c, 1, Payer, period3(c, 1, 0)...)
		qs := side(t, c, 1, Payee, period3(c, 1, 0)...)
		res, err := r.Reconcile(1, 2, ps, qs)
		if err != nil {
			t.Fatal(err)
		}
		return res, ps, qs
	}
	want, _, _ := clean()
	if len(want.Faults) != 0 {
		t.Fatalf("clean summaries faulted: %v", want.Faults)
	}
	cases := []struct {
		name, reason string
		edit         func(m *summary.MeterSummary)
	}{
		{"wrong delta", "units_delta", func(m *summary.MeterSummary) {
			d := m.Directions[leaf.DirEgress]
			d.UnitsDelta--
			m.Directions[leaf.DirEgress] = d
		}},
		{"wrong cumulative", "units_cumulative", func(m *summary.MeterSummary) {
			d := m.Directions[leaf.DirIngress]
			d.UnitsCumulative++
			m.Directions[leaf.DirIngress] = d
		}},
		{"prev cumulative plus delta", "units_cumulative", func(m *summary.MeterSummary) {
			// The sum of the leaves is the rule, not a running total.
			d := m.Directions[leaf.DirEgress]
			d.UnitsCumulative += 1700
			m.Directions[leaf.DirEgress] = d
		}},
		{"order within a direction", "tree order", func(m *summary.MeterSummary) {
			m.Leaves[0], m.Leaves[1] = m.Leaves[1], m.Leaves[0]
		}},
		{"ingress before egress", "tree order", func(m *summary.MeterSummary) {
			m.Leaves = append(m.Leaves[2:3:3], m.Leaves[:2]...)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, party := range []string{Payer, Payee} {
				r := newRec(t, c)
				ps := side(t, c, 1, Payer, period3(c, 1, 0)...)
				qs := side(t, c, 1, Payee, period3(c, 1, 0)...)
				if party == Payer {
					tc.edit(ps.Summary)
					ps = resend(t, ps, Payer)
				} else {
					tc.edit(qs.Summary)
					qs = resend(t, qs, Payee)
				}
				res, err := r.Reconcile(1, 2, ps, qs)
				if err != nil {
					t.Fatal(err)
				}
				fs := declaredFaults(res)
				if len(fs) != 1 || fs[0].Party != party || fs[0].Index != -1 || !strings.Contains(fs[0].Reason, tc.reason) {
					t.Fatalf("%s: faults %v", party, res.Faults)
				}
				if egressAll(res) != egressAll(want) || res.Summary.Directions[leaf.DirIngress].LeafCount != 1 {
					t.Fatalf("%s: the leaves did not reconcile as before: %+v", party, res.Summary.Directions)
				}
			}
		})
	}
}

// TestDeclaredAcrossPeriods: the rule is per period, with no history, so it
// holds the same in the first period, after a restart or restore (a fresh
// reconciler that has not seen earlier periods), in zero-volume periods and
// at a cap.
func TestDeclaredAcrossPeriods(t *testing.T) {
	c := usageContract()
	r := newRec(t, c)
	for n := uint64(1); n <= 4; n++ {
		ls := period3(c, n, n*1000)
		if n == 3 {
			ls = nil // a zero-volume period: no leaves, zero totals
		}
		res, err := r.Reconcile(n, uint32(n+1), side(t, c, n, Payer, ls...), side(t, c, n, Payee, ls...))
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Faults) != 0 {
			t.Fatalf("period %d: %v", n, res.Faults)
		}
	}
	// A fresh reconciler whose first period carries cumulatives a meter
	// kept across a restart: the totals are still the leaves' sums, with no
	// earlier period to add to.
	r2 := newRec(t, c)
	ls := period3(c, 1, 9000)
	res, err := r2.Reconcile(1, 2, side(t, c, 1, Payer, ls...), side(t, c, 1, Payee, ls...))
	if err != nil || len(res.Faults) != 0 {
		t.Fatalf("restored: %v %v", err, res)
	}
	// A summary whose leaves carry no units at all declares zero totals.
	zs := side(t, c, 2, Payee)
	if d := zs.Summary.Directions[leaf.DirEgress]; d.UnitsDelta != 0 || d.UnitsCumulative != 0 {
		t.Fatalf("empty summary totals %+v", d)
	}
	// A zero-volume period with nonzero declared totals is refused.
	bad := side(t, c, 2, Payee)
	d := bad.Summary.Directions[leaf.DirEgress]
	d.UnitsCumulative = 1
	bad.Summary.Directions[leaf.DirEgress] = d
	res, err = r2.Reconcile(2, 3, side(t, c, 2, Payer), resend(t, bad, Payee))
	if err != nil || len(declaredFaults(res)) != 1 {
		t.Fatalf("zero-volume period with totals: %v %v", err, res.Faults)
	}
}

// TestDeclaredAtCap: a peer whose meter stands at the largest cumulative
// declares it exactly; one more than the leaves give cannot be declared.
func TestDeclaredAtCap(t *testing.T) {
	c := usageContract()
	r := newRec(t, c)
	top := uint64(math.MaxUint64 - 10)
	ls := []leaf.Leaf{u(c, 1, cu1, leaf.ClassAll, leaf.DirEgress, top)}
	ps, qs := side(t, c, 1, Payer, ls...), side(t, c, 1, Payee, ls...)
	if d := qs.Summary.Directions[leaf.DirEgress]; d.UnitsCumulative != top {
		t.Fatalf("declared %d, leaves %d", d.UnitsCumulative, top)
	}
	res, err := r.Reconcile(1, 2, ps, qs)
	if err != nil || len(res.Faults) != 0 {
		t.Fatalf("at cap: %v %v", err, res.Faults)
	}
}
