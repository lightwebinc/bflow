package leaf

import (
	"bytes"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/keys"
)

var update = flag.Bool("update", false, "rewrite golden files")

const (
	ps = "2026-09-28T00:00:00Z"
	pe = "2026-09-28T00:01:00Z"
)

var (
	labPublisher = keys.PubKeyHex(keys.LabKey("publisher").PubKey())
	labPolicy    = strings.Repeat("ab", 32)
)

func usage(consumer, edge, class, dir string, b uint64) UsageV1 {
	return UsageV1{
		Bytes: b, BytesCumulative: b * 3, Class: class, ConsumerID: consumer, Dir: dir, EdgeID: edge,
		Packets: b / 100, PacketsCumulative: b / 100 * 3, PeriodEnd: pe, PeriodStart: ps,
		SchemaID: SchemaUsageV1, Txs: b / 200, TxsCumulative: b / 200 * 3,
	}
}

func flow(link string, i int) Flow5V1 {
	return Flow5V1{
		BytesAB: 1000, BytesABCumulative: 5000, BytesBA: 200, BytesBACumulative: 900,
		Dport: 443, Dst: "2001:db8::b:1", FirstSeen: 1790553600, LastSeen: 1790553660, Link: link,
		PacketsAB: 10, PacketsABCumulative: 50, PacketsBA: 2, PacketsBACumulative: 9,
		Proto: 6, SchemaID: SchemaFlow5V1, Sport: uint16(40000 + i), Src: "::ffff:192.0.2.1",
	}
}

func bgw(topic, dst string) BgwV1 {
	return BgwV1{
		Batches: 2, BatchesCumulative: 7, Bytes: 2560, BytesCumulative: 9000, DstClass: dst,
		Packets: 2, PacketsCumulative: 7, PeriodEnd: pe, PeriodStart: ps, Policy: labPolicy,
		Publisher: labPublisher, SchemaID: SchemaBgwV1, Topic: topic,
	}
}

func samples() map[string]Leaf {
	return map[string]Leaf{
		"usage-v1":   usage("cu_lab000000001", "edge-a", "tx", DirEgress, 12345),
		"flow5-v1":   flow("link-a", 0),
		"gateway-v1": bgw("tm_bgw_lab", "ff3e::/16"),
	}
}

func TestRoundTrip(t *testing.T) {
	for name, l := range samples() {
		b := l.Encode()
		got, err := Decode(b, l.Schema())
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if !bytes.Equal(got.Encode(), b) {
			t.Fatalf("%s: round trip changed bytes", name)
		}
		if _, err := Decode(b, "other-v1"); !errors.Is(err, ErrSchema) {
			t.Fatalf("%s: pinned schema mismatch accepted: %v", name, err)
		}
	}
}

// TestGoldens pins the canonical bytes of one leaf of each schema (design
// section 10 item 8: frozen at first publish). Regenerate with -update and
// review the diff.
func TestGoldens(t *testing.T) {
	for name, l := range samples() {
		path := filepath.Join("testdata", name+".json")
		b := append(l.Encode(), '\n')
		if *update {
			if err := os.WriteFile(path, b, 0o644); err != nil {
				t.Fatal(err)
			}
			continue
		}
		want, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(b, want) {
			t.Fatalf("%s golden differs:\n got %s\nwant %s", name, b, want)
		}
	}
}

func mutate(t *testing.T, l Leaf, from, to string) []byte {
	t.Helper()
	b := l.Encode()
	if !bytes.Contains(b, []byte(from)) {
		t.Fatalf("mutation %q not found in %s", from, b)
	}
	return bytes.Replace(b, []byte(from), []byte(to), 1)
}

func TestRefusals(t *testing.T) {
	u := usage("cu_lab000000001", "edge-a", "tx", DirEgress, 1000)
	f := flow("link-a", 0)
	g := bgw("tm_bgw_lab", "ff3e::/16")
	cases := []struct {
		name string
		doc  []byte
	}{
		{"whitespace", mutate(t, u, `{"bytes"`, `{ "bytes"`)},
		{"unknown key", mutate(t, u, `{"bytes"`, `{"a":1,"bytes"`)},
		{"missing key", mutate(t, u, `"txs":5,`, ``)},
		{"float", mutate(t, u, `"bytes":1000,`, `"bytes":1000.5,`)},
		{"delta above cumulative", mutate(t, u, `"bytes":1000,`, `"bytes":9999,`)},
		{"ingress by class", mutate(t, u, `"direction":"egress"`, `"direction":"ingress"`)},
		{"bad direction", mutate(t, u, `"direction":"egress"`, `"direction":"sideways"`)},
		{"class with capital", mutate(t, u, `"class":"tx"`, `"class":"Tx"`)},
		{"consumer with space", mutate(t, u, `"cu_lab000000001"`, `"cu lab"`)},
		{"period reversed", mutate(t, u, `"period_start":"2026-09-28T00:00:00Z"`, `"period_start":"2026-09-28T00:02:00Z"`)},
		{"period not canonical", mutate(t, u, `"period_end":"2026-09-28T00:01:00Z"`, `"period_end":"2026-09-28T00:01:00+00:00"`)},
		{"unknown schema", mutate(t, u, `"usage-v1"`, `"usage-v2"`)},
		{"ipv4 not mapped", mutate(t, f, `"::ffff:192.0.2.1"`, `"192.0.2.1"`)},
		{"ipv6 not RFC 5952", mutate(t, f, `"2001:db8::b:1"`, `"2001:0db8::b:1"`)},
		{"ipv6 zone", mutate(t, f, `"2001:db8::b:1"`, `"fe80::1%eth0"`)},
		{"port out of range", mutate(t, f, `"dport":443`, `"dport":70000`)},
		{"seen reversed", mutate(t, f, `"first_seen":1790553600`, `"first_seen":1790553999`)},
		{"prefix not masked", mutate(t, g, `"ff3e::/16"`, `"ff3e::1/16"`)},
		{"unknown coarse class", mutate(t, g, `"ff3e::/16"`, `"ipv7_unicast"`)},
		{"topic control char", mutate(t, g, `"tm_bgw_lab"`, `"tm\u0007"`)},
		{"topic empty", mutate(t, g, `"tm_bgw_lab"`, `""`)},
		{"topic too long", mutate(t, g, `"tm_bgw_lab"`, `"`+strings.Repeat("t", 65)+`"`)},
		{"policy uppercase", mutate(t, g, labPolicy, strings.ToUpper(labPolicy))},
		{"publisher x >= p", mutate(t, g, labPublisher, "02"+strings.Repeat("ff", 32))},
		{"publisher bad prefix", mutate(t, g, labPublisher, "05"+labPublisher[2:])},
		{"oversized", append(u.Encode(), bytes.Repeat([]byte(" "), MaxLeafBytes)...)},
		{"not an object", []byte(`[1]`)},
	}
	for _, c := range cases {
		if _, err := DecodeAny(c.doc); err == nil {
			t.Errorf("%s: accepted %s", c.name, c.doc)
		}
	}
	// v4-mapped addresses, coarse classes and IPv4 prefixes are accepted.
	for _, l := range []Leaf{bgw("t", "unparsed"), bgw("t", "10.0.0.0/8"), bgw("t", "ipv6_multicast")} {
		if _, err := DecodeAny(l.Encode()); err != nil {
			t.Errorf("refused %s: %v", l.Encode(), err)
		}
	}
}

func TestKeysCarrySubject(t *testing.T) {
	a := usage("cu_lab000000001", "edge-a", "tx", DirEgress, 1)
	b := usage("cu_lab000000002", "edge-a", "tx", DirEgress, 1)
	if bytes.Equal(a.Key(), b.Key()) {
		t.Fatal("two subjects share a key")
	}
	c := a
	c.Bytes, c.BytesCumulative = 7, 70
	if !bytes.Equal(a.Key(), c.Key()) {
		t.Fatal("units changed the key")
	}
	if _, err := Build(DirEgress, []Leaf{a, b}); err != nil {
		t.Fatal(err)
	}
	if _, err := Build(DirEgress, []Leaf{a, c}); !errors.Is(err, ErrDuplicateKey) {
		t.Fatalf("duplicate key accepted: %v", err)
	}
}

func TestDims(t *testing.T) {
	all := usage("c", "e", ClassAll, DirEgress, 100)
	tx := usage("c", "e", "tx", DirEgress, 100)
	in := usage("c", "e", ClassAll, DirIngress, 100)
	if all.Dims()[0].Name != "egress.bytes" || tx.Dims()[0].Name != "egress.bytes.tx" || in.Dims()[2].Name != "ingress.txs" {
		t.Fatalf("dims: %v %v %v", all.Dims(), tx.Dims(), in.Dims())
	}
	if _, _, ok := tx.Primary(); ok {
		t.Fatal("a class leaf counted as primary")
	}
	if _, c, ok := all.Primary(); !ok || c != 300 {
		t.Fatal("all leaf is not primary")
	}
	f := flow("l", 0)
	if d := f.Dims(); d[0].Cum != 5900 || d[1].Cum != 59 {
		t.Fatalf("flow dims %v", d)
	}
	g := bgw("t", "unparsed")
	if d := g.Dims(); d[0].Name != "egress.batches" || d[0].Cum != 7 {
		t.Fatalf("bgw dims %v", d)
	}
}

func TestWithMergesFlowSeen(t *testing.T) {
	a, b := flow("l", 0), flow("l", 0)
	b.FirstSeen, b.LastSeen = a.FirstSeen-10, a.LastSeen+10
	m, err := a.With(b, "", "", a.Units())
	if err != nil {
		t.Fatal(err)
	}
	got := m.(Flow5V1)
	if got.FirstSeen != b.FirstSeen || got.LastSeen != b.LastSeen {
		t.Fatalf("seen not merged: %d %d", got.FirstSeen, got.LastSeen)
	}
	if _, err := a.With(nil, "", "", a.Units()[:2]); !errors.Is(err, ErrUnits) {
		t.Fatal("short units accepted")
	}
	bad := a.Units()
	bad[0].Delta = bad[0].Cum + 1
	if _, err := a.With(nil, "", "", bad); !errors.Is(err, ErrUnits) {
		t.Fatal("delta above cumulative accepted")
	}
}

func TestCanonicalLimits(t *testing.T) {
	// A leaf nested deeper than a flat object is refused by the guard.
	if _, err := DecodeAny([]byte(`{"a":{"b":{"c":1}}}`)); !errors.Is(err, canon.ErrTooDeep) {
		t.Fatalf("deep leaf: %v", err)
	}
}
