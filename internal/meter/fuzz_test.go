package meter

import (
	"bufio"
	"bytes"
	"os"
	"testing"
)

// FuzzDecodeUsageWire: listener input never panics the guard or the mapping.
func FuzzDecodeUsageWire(f *testing.F) {
	if raw, err := os.ReadFile("testdata/usage-records.jsonl"); err == nil {
		sc := bufio.NewScanner(bytes.NewReader(raw))
		for sc.Scan() {
			f.Add(append([]byte(nil), sc.Bytes()...))
		}
	}
	cfg := UsageRecordConfig{Contract: usageContract(), EdgeID: "lab-edge-cfg"}
	f.Fuzz(func(t *testing.T, in []byte) {
		w, err := DecodeUsageWire(in)
		if err != nil {
			return
		}
		r, ok, err := cfg.Map(w, 0)
		if err != nil || !ok {
			return
		}
		for _, s := range r.Leaves {
			if err := s.Leaf.Validate(); err != nil {
				t.Fatalf("mapped an invalid leaf: %v", err)
			}
		}
	})
}

// FuzzDecodeTapResponse: tap input never panics the guard or the mapping.
func FuzzDecodeTapResponse(f *testing.F) {
	if raw, err := os.ReadFile("testdata/bgw-tap.jsonl"); err == nil {
		f.Add(bytes.TrimSpace(raw))
	}
	f.Add([]byte(`{"records":[{"leaves":[{}],"seq":1}]}`))
	f.Fuzz(func(t *testing.T, in []byte) {
		resp, err := DecodeTapResponse(in)
		if err != nil {
			return
		}
		tap, err := newBgwTap(BgwTapConfig{Contract: bgwContract()})
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range tap.Map(resp) {
			for _, s := range r.Leaves {
				if err := s.Leaf.Validate(); err != nil {
					t.Fatalf("mapped an invalid leaf: %v", err)
				}
			}
		}
	})
}
