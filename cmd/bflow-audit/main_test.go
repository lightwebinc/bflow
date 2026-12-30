package main

import (
	"strings"
	"testing"

	"github.com/lightwebinc/bflow/internal/station"
)

// TestOKLineShowsReturnedCredit: a claim settles a commitment above the
// settled floor and the credit above the floor goes back to the payer. The
// pass line shows the settlements' total, the credit returned and the net,
// so a total below the claim's cumulative is explained on the line itself.
func TestOKLineShowsReturnedCredit(t *testing.T) {
	rep := &station.AuditReport{Depth: 1, PaidSat: 16630, ReturnedSat: 3630, Settlements: make([]station.AuditLine, 3)}
	got := okLine(rep)
	for _, want := range []string{"pay 20260 sat", "less 3630 sat of unused prepaid credit returned to the payer", "16630 sat net, as metered"} {
		if !strings.Contains(got, want) {
			t.Errorf("%q does not say %q", got, want)
		}
	}
	rep.ReturnedSat = 0
	if got, want := okLine(rep), "ok: 3 settlements on chain to depth 1 pay 16630 sat, as metered"; got != want {
		t.Errorf("no credit returned: %q, want %q", got, want)
	}
	l := station.AuditLine{Leg: 3, Seq: 5, Kind: "commitment", PaidSat: 20260, FloorSat: 11975, Period: 5, ReturnedSat: 3630}
	if got := settlementLine(l); !strings.HasSuffix(got, "cumulative 20260 against 11975 metered through period 5; 3630 sat of unused prepaid credit returned to the payer") {
		t.Errorf("settlement line %q", got)
	}
	l.ReturnedSat = 0
	if got := settlementLine(l); !strings.HasSuffix(got, "metered through period 5") {
		t.Errorf("settlement line with nothing returned %q", got)
	}
}
