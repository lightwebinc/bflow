package reconcile

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/summary"
)

// TestBindPages: the evidence of a paged summary is the JSON array of its
// page envelopes, in page order; it binds to the summary reconciled only
// when the pages' bodies join to it. A missing, reordered or foreign page
// is refused.
func TestBindPages(t *testing.T) {
	const link = "lnk_lab000000001"
	c := summary.ExampleContract("pages", contract.SchemaFlow5V1, []string{link}, []string{contract.DirEgress, contract.DirIngress})
	_, end, _ := summary.PeriodBounds(c, 1)
	var ls []leaf.Leaf
	for i := 0; i < summary.MaxMeterLeaves+5; i++ {
		ls = append(ls, leaf.Flow5V1{BytesAB: 10, BytesABCumulative: 10, Dst: "2001:db8::b:1", Src: fmt.Sprintf("2001:db8::a:%x", i+1),
			Link: link, Proto: 6, Sport: 40000, Dport: 9000, FirstSeen: uint64(c.Start().Unix()), LastSeen: uint64(end.Unix()),
			SchemaID: leaf.SchemaFlow5V1})
	}
	m, err := summary.BuildMeterSummary(c, 1, ls)
	if err != nil {
		t.Fatal(err)
	}
	other, err := summary.BuildMeterSummary(c, 1, ls[1:])
	if err != nil {
		t.Fatal(err)
	}
	envs := func(m *summary.MeterSummary) []string {
		var out []string
		for _, p := range m.Paginate() {
			b, err := p.Encode()
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, fmt.Sprintf(`{"body":%s,"sender":"a","sig":"00","type":"METER_SUMMARY"}`, b))
		}
		return out
	}
	join := func(e ...string) json.RawMessage { return json.RawMessage("[" + strings.Join(e, ",") + "]") }
	pages, foreign := envs(m), envs(other)
	if len(pages) != 2 {
		t.Fatalf("%d pages", len(pages))
	}
	if got, why := bindSigned(join(pages...), m); why != "" || string(got) != string(join(pages...)) {
		t.Fatalf("the pages do not bind: %s", why)
	}
	for name, env := range map[string]json.RawMessage{
		"one page":   join(pages[0]),
		"reordered":  join(pages[1], pages[0]),
		"foreign":    join(pages[0], foreign[1]),
		"repeated":   join(pages[0], pages[0]),
		"not pages":  json.RawMessage(`[1,2]`),
		"other body": join(foreign...),
	} {
		if _, why := bindSigned(env, m); why == "" {
			t.Errorf("%s: bound", name)
		}
	}
}
