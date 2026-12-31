package summary

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/leaf"
)

// frozenUnpaged are the SHA-256 of one-message summaries as built before
// pages existed: n leaves, with or without an off_channel mark.
var frozenUnpaged = []struct {
	n    int
	off  bool
	hash string
}{
	{0, false, "9c6663d719643ea6a2742aceb9a688409427a763b5aa2a32e00ebbe031a1940b"},
	{0, true, "4b78e511618609d717e03902d1a9fcdb79c9f9cb08106f6cb30ed5a80386096c"},
	{1, false, "07877891cb78badd1a5638f6e7215174adb7780e5c8525a1a4672dcd52e9c419"},
	{1, true, "4ea39579ecd9dfa6196a1bee3b5629780944a4d3de7854761d7de7adc68860bb"},
	{7, false, "3b7995175a7fefba40baeef2fae0cd36f4791e6afaece83cdaa346abfa343352"},
	{7, true, "9acf73acf07c469221e88b769cc11414ce6e52ac684d3874e7c0280922ee78fd"},
	{1024, false, "150809673a9b75d3d432a296d3e3dc706a2b389fe638b1f0e1a70eb70fa5fd70"},
	{1024, true, "8097c23aa02ef7668b067f8d4540fd22bc405f735313d8fb4529658e46ffaff4"},
}

// TestUnpagedSummaryFrozen: a period that fits one message is encoded
// byte for byte as before pages existed (frozen vectors).
func TestUnpagedSummaryFrozen(t *testing.T) {
	const link = "lnk_lab000000001"
	c := ExampleContract("frozen", contract.SchemaFlow5V1, []string{link}, both)
	for _, v := range frozenUnpaged {
		n, off := v.n, v.off
		{
			_, end, _ := PeriodBounds(c, 2)
			var ls []leaf.Leaf
			for i := 0; i < n; i++ {
				ls = append(ls, leaf.Flow5V1{BytesAB: 10, BytesABCumulative: 20, Dst: "2001:db8::b:1", Src: fmt.Sprintf("2001:db8::a:%x", i+1),
					Link: link, Proto: 6, Sport: 40000, Dport: 9000, FirstSeen: uint64(c.Start().Unix()), LastSeen: uint64(end.Unix()),
					SchemaID: leaf.SchemaFlow5V1})
			}
			m, err := BuildMeterSummary(c, 2, ls)
			if err != nil {
				t.Fatal(err)
			}
			if off {
				m.OffChannel = []OffMark{{Period: 2, Subject: link}}
			}
			b, err := m.Encode()
			if err != nil {
				t.Fatal(err)
			}
			h := sha256.Sum256(b)
			if got := hex.EncodeToString(h[:]); got != v.hash {
				t.Errorf("%d leaves, off_channel %v: %s, frozen %s", n, off, got, v.hash)
			}
		}
	}
}

// TestPagesLeastNumber: pages is the least number that holds the leaves:
// 2,048 leaves sent as three pages, the last empty, do not join; and the
// declared leaf counts over the directions are at most MaxPeriodLeaves.
func TestPagesLeastNumber(t *testing.T) {
	const link = "lnk_lab000000001"
	c := ExampleContract("least", contract.SchemaFlow5V1, []string{link}, both)
	m, err := BuildMeterSummary(c, 2, flowLeaves(c, 2, link, 2*MaxMeterLeaves))
	if err != nil {
		t.Fatal(err)
	}
	pages := m.Paginate()
	if len(pages) != 2 {
		t.Fatalf("%d pages", len(pages))
	}
	var three []*MeterSummary
	for _, p := range pages {
		q := *p
		q.Pages = 3
		three = append(three, &q)
	}
	empty := *three[0]
	empty.Page, empty.Leaves, empty.OffChannel = 3, []json.RawMessage{}, nil
	three = append(three, &empty)
	if err := empty.Validate(); err == nil {
		t.Fatal("an empty last page is valid")
	}
	if _, err := JoinPages(three); err == nil {
		t.Fatal("2,048 leaves in three pages join")
	}
	over := *pages[0]
	over.Directions = map[string]MeterDirection{}
	for k, d := range pages[0].Directions {
		d.LeafCount = MaxPeriodLeaves
		over.Directions[k] = d
	}
	if len(over.Directions) > 1 {
		if err := over.Validate(); err == nil {
			t.Fatal("declared leaf counts above the bound over the directions are valid")
		}
	}
}
