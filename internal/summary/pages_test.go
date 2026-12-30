package summary

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/leaf"
)

// flowLeaves is n distinct flow5 leaves of period p on link.
func flowLeaves(c *contract.Contract, p uint64, link string, n int) []leaf.Leaf {
	_, end, _ := PeriodBounds(c, p)
	out := make([]leaf.Leaf, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, leaf.Flow5V1{BytesAB: 10, BytesABCumulative: 10 * p, Dst: "2001:db8::b:1", Src: fmt.Sprintf("2001:db8::a:%x", i+1),
			Link: link, Proto: 6, Sport: 40000, Dport: 9000, FirstSeen: uint64(c.Start().Unix()), LastSeen: uint64(end.Unix()),
			SchemaID: leaf.SchemaFlow5V1})
	}
	return out
}

// reencode is m through its canonical bytes and back.
func reencode(t *testing.T, m *MeterSummary) *MeterSummary {
	t.Helper()
	b, err := m.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeMeterSummary(b)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// TestMeterSummaryPages: a period of more leaves than one message carries
// goes in pages of MaxMeterLeaves (the last holds the rest), each its own
// valid message with the period's totals; joined, they give back the whole
// summary, byte for byte. A period that fits one message is one message
// with neither member. Pages that are missing, repeated, out of order or
// disagree are refused, as is a page that breaks the page rules.
func TestMeterSummaryPages(t *testing.T) {
	const link = "lnk_lab000000001"
	c := ExampleContract("pages", contract.SchemaFlow5V1, []string{link}, both)
	one, err := BuildMeterSummary(c, 2, flowLeaves(c, 2, link, MaxMeterLeaves))
	if err != nil {
		t.Fatal(err)
	}
	if p := one.Paginate(); len(p) != 1 || p[0] != one {
		t.Fatalf("a full single message: %d pages", len(p))
	}
	if b, _ := one.Encode(); strings.Contains(string(b), `"page"`) || strings.Contains(string(b), `"pages"`) {
		t.Fatal("a one-page period names page or pages")
	}
	m, err := BuildMeterSummary(c, 2, flowLeaves(c, 2, link, 2*MaxMeterLeaves+1))
	if err != nil {
		t.Fatal(err)
	}
	m.OffChannel = []OffMark{{Period: 2, Subject: link}}
	whole, err := m.Encode()
	if err != nil {
		t.Fatal(err)
	}
	pages := m.Paginate()
	if len(pages) != 3 || len(pages[0].Leaves) != MaxMeterLeaves || len(pages[2].Leaves) != 1 {
		t.Fatalf("%d pages", len(pages))
	}
	var got []*MeterSummary
	for i, p := range pages {
		b, err := p.Encode()
		if err != nil {
			t.Fatalf("page %d: %v", i+1, err)
		}
		if len(b) > MaxMeterBytes {
			t.Fatalf("page %d: %d bytes", i+1, len(b))
		}
		q := reencode(t, p)
		if q.Page != uint64(i+1) || q.Pages != 3 || q.Directions[leaf.DirEgress].LeafCount != 2*MaxMeterLeaves+1 || (i > 0) != (len(q.OffChannel) == 0) {
			t.Fatalf("page %d: %+v", i+1, q.Directions)
		}
		got = append(got, q)
	}
	joined, err := JoinPages(got)
	if err != nil {
		t.Fatal(err)
	}
	if b, _ := joined.Encode(); string(b) != string(whole) {
		t.Fatal("the joined pages are not the whole summary")
	}
	if _, err := DecodeMeterSummary(whole); err == nil {
		t.Fatalf("a whole paged summary read as one message: %v", err)
	}
	for name, set := range map[string][]*MeterSummary{
		"missing":      got[:2],
		"repeated":     {got[0], got[0], got[2]},
		"out of order": {got[0], got[2], got[1]},
		"other totals": {got[0], withTotal(got[1]), got[2]},
	} {
		if _, err := JoinPages(set); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
	for name, f := range map[string]func(p *MeterSummary){
		"page 0":             func(p *MeterSummary) { p.Page = 0 },
		"page past pages":    func(p *MeterSummary) { p.Page = 4 },
		"one page":           func(p *MeterSummary) { p.Pages, p.Page = 1, 1 },
		"too many pages":     func(p *MeterSummary) { p.Pages = MaxPages + 1 },
		"short middle page":  func(p *MeterSummary) { p.Leaves = p.Leaves[:10] },
		"off_channel page 2": func(p *MeterSummary) { p.OffChannel = []OffMark{{Period: 2, Subject: link}} },
	} {
		p := *got[1]
		f(&p)
		if _, err := p.Encode(); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := BuildMeterSummary(c, 2, flowLeaves(c, 2, link, MaxPeriodLeaves+1)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("past the period bound: %v", err)
	}
	if MaxPages*MaxMeterLeaves != MaxPeriodLeaves || MaxPeriodLeaves != leaf.MaxTreeLeaves {
		t.Fatal("bounds")
	}
}

// withTotal is a copy of p whose egress units differ.
func withTotal(p *MeterSummary) *MeterSummary {
	q := *p
	q.Directions = map[string]MeterDirection{}
	for k, v := range p.Directions {
		q.Directions[k] = v
	}
	d := q.Directions[leaf.DirEgress]
	d.UnitsDelta++
	q.Directions[leaf.DirEgress] = d
	return &q
}
