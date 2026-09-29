package leaf

import (
	"bytes"
	"testing"
)

func addLeafSeeds(f *testing.F) {
	for _, l := range samples() {
		f.Add(l.Encode())
	}
	f.Add([]byte(`{}`))
	f.Add([]byte(`{"schema":"usage-v1"}`))
	f.Add([]byte(`{"schema":"bgw-v1","topic":"\u0000"}`))
	f.Add([]byte(`[{"schema":"flow5-v1"}]`))
}

// FuzzDecode proves leaf parsing is a guard: whatever DecodeAny accepts is
// its own canonical encoding, validates, and has a stable key, and nothing
// panics on hostile input.
func FuzzDecode(f *testing.F) {
	addLeafSeeds(f)
	f.Fuzz(func(t *testing.T, in []byte) {
		l, err := DecodeAny(in)
		if err != nil {
			return
		}
		if !bytes.Equal(l.Encode(), in) {
			t.Fatalf("accepted non-canonical leaf %q", in)
		}
		if err := l.Validate(); err != nil {
			t.Fatalf("accepted an invalid leaf: %v", err)
		}
		again, err := Decode(l.Encode(), l.Schema())
		if err != nil || !bytes.Equal(again.Key(), l.Key()) {
			t.Fatalf("re-decode: %v", err)
		}
		for _, u := range l.Units() {
			if u.Delta > u.Cum {
				t.Fatal("delta above cumulative accepted")
			}
		}
		_ = l.Dims()
	})
}

// FuzzProof proves proof decoding and verification never panic and never
// verify against a root the tree did not produce.
func FuzzProof(f *testing.F) {
	tr, _ := Build(DirEgress, egressLeaves(3))
	p, _ := tr.Prove(1, nil)
	b, _ := p.Encode()
	f.Add(b)
	f.Add([]byte(`{"count":1,"direction":"egress","index":0,"leaf":{},"others":{},"path":[]}`))
	root, _ := UsageRoot(map[string][32]byte{DirEgress: tr.DirectionRoot()})
	f.Fuzz(func(t *testing.T, in []byte) {
		q, err := DecodeProof(in)
		if err != nil {
			return
		}
		l, err := q.Verify(root, SchemaUsageV1)
		if err != nil {
			return
		}
		if _, ok := tr.Find(l.Key()); !ok {
			t.Fatalf("verified a leaf the tree does not hold: %s", l.Encode())
		}
	})
}
