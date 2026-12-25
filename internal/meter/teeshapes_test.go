package meter

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"
)

// TestTeeShapeVectors runs the shared shape vectors through misaligned.
// testdata/tee-shapes.json has an identical copy in 1bsv-ops
// services/rating/usage/testdata, whose rating port must give the same
// verdicts: the two repos cannot drift without one of these tests failing.
func TestTeeShapeVectors(t *testing.T) {
	b, err := os.ReadFile("testdata/tee-shapes.json")
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		Vectors []struct {
			Name        string    `json:"name"`
			Start       time.Time `json:"start"`
			End         time.Time `json:"end"`
			IntervalSec int64     `json:"interval_sec"`
			Fresh       bool      `json:"fresh"`
			Accept      bool      `json:"accept"`
			Reason      string    `json:"reason"`
		} `json:"vectors"`
	}
	if err := json.Unmarshal(b, &f); err != nil {
		t.Fatal(err)
	}
	if len(f.Vectors) == 0 {
		t.Fatal("no vectors")
	}
	for _, v := range f.Vectors {
		got := misaligned(v.Start, v.End, time.Duration(v.IntervalSec)*time.Second, v.Fresh)
		if v.Accept && got != "" {
			t.Errorf("%s: refused (%s), want accepted", v.Name, got)
		}
		if !v.Accept && (got == "" || !strings.Contains(got, v.Reason)) {
			t.Errorf("%s: got %q, want a refusal containing %q", v.Name, got, v.Reason)
		}
	}
}
