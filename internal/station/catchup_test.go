package station

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/summary"
)

// TestCatchUpCommitsOnce: a payer that falls many periods behind (stopped,
// then restarted) reconciles them in one pass and signs one commitment
// after the catch-up. A commitment per period would re-issue summaries the
// payee has already moved past (summary_mismatch).
func TestCatchUpCommitsOnce(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	r.period(1, 2_000_000, 10_000)
	c := r.payer.Contract()
	r.link.Close() // the payer is away: it meters and closes periods offline
	for n := uint64(2); n <= 9; n++ {
		ps, pe, _ := summary.PeriodBounds(c, n)
		for _, side := range []struct {
			name string
			st   *Station
		}{{"payee", r.payee()}, {"payer", r.payer}} {
			r.cum[side.name] += 2_000_000
			w := &meter.UsageWire{ConsumerID: subject, EdgeID: "lab-edge-1", Bytes: 2_000_000, BytesTotal: r.cum[side.name], Epoch: 1,
				RecordID: fmt.Sprintf("%s-%d", side.name, n), PeriodStart: canon.FormatTime(ps), PeriodEnd: canon.FormatTime(pe)}
			rd, ok, err := meter.UsageRecordConfig{Contract: c, EdgeID: "lab-edge-1"}.Map(w, 0)
			if err != nil || !ok {
				t.Fatalf("map: %v", err)
			}
			if _, err := side.st.Ingest(rd); err != nil {
				t.Fatal(err)
			}
		}
		r.clock.Set(pe.Add(3 * time.Second))
		r.sv.Step(r.ctx)
		r.payer.Step(r.ctx)
	}
	before := r.payer.Info().BestSeq
	var err error
	if r.link, err = r.payer.Connect(r.ctx, r.sv.Addr()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.link.Close)
	r.step()
	r.step()
	pi, qi := r.payer.Info(), r.payee().Info()
	if pi.Reconciled != 9 || qi.Reconciled != 9 {
		t.Fatalf("reconciled payer %d payee %d", pi.Reconciled, qi.Reconciled)
	}
	for _, e := range r.payer.Events() {
		if e.Kind == "commitment_refused" || strings.Contains(e.Detail, "summary_mismatch") {
			t.Errorf("payer: %s %s", e.Kind, e.Detail)
		}
	}
	if n := qi.Results[channel.ErrSummary.Error()]; n != 0 {
		t.Errorf("payee refused %d commitments: %v", n, qi.Results)
	}
	if pi.BestSeq != before+1 {
		t.Errorf("best seq %d -> %d, want one commitment after catch-up", before, pi.BestSeq)
	}
}
