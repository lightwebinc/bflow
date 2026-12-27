package station

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/summary"
)

// recTee serves listener records on the usage tee wire.
type recTee struct {
	mu   sync.Mutex
	recs []map[string]any
}

func (f *recTee) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	_ = json.NewEncoder(w).Encode(map[string]any{"usage": f.recs, "cursor": len(f.recs), "generation": 1})
}

// TestOffChannelReplay (R312): a consumer that goes channel, free, channel
// in one listener epoch is billed its channel periods only, on both sides,
// and a restart of both stations replays the journal to the same meter,
// with nothing flagged.
func TestOffChannelReplay(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	c := r.payer.Contract()
	type side struct {
		tee      *recTee
		srv      *httptest.Server
		cum, chn uint64
	}
	sides := map[string]*side{}
	for _, name := range []string{"payee", "payer"} {
		s := &side{tee: &recTee{}}
		s.srv = httptest.NewServer(s.tee)
		t.Cleanup(s.srv.Close)
		sides[name] = s
	}
	feed := func(n, bytes uint64, stamped bool) {
		t.Helper()
		ps, pe, _ := summary.PeriodBounds(c, n)
		for _, name := range []string{"payee", "payer"} {
			s := sides[name]
			s.cum += bytes
			rec := map[string]any{"consumer_id": subject, "edge_id": "lab-edge-1", "bytes": bytes, "packets": 0, "txs": 0,
				"bytes_total": s.cum, "packets_total": 0, "txs_total": 0, "epoch": 1,
				"record_id": fmt.Sprintf("%s-%d", name, n), "period_start": canon.FormatTime(ps), "period_end": canon.FormatTime(pe)}
			if stamped {
				s.chn += bytes
				rec["channel_id"] = c.ChannelID
				rec["channel_bytes_total"], rec["channel_packets_total"], rec["channel_txs_total"] = s.chn, 0, 0
			}
			s.tee.mu.Lock()
			s.tee.recs = append(s.tee.recs, rec)
			s.tee.mu.Unlock()
			// A fresh tee each time reads the journal from its start, as
			// after a restart: record ids dedup what was read before.
			tee, err := meter.NewUsageTee(meter.UsageTeeConfig{UsageRecordConfig: meter.UsageRecordConfig{Contract: c}, URL: s.srv.URL + "/v1/usage/tee"})
			if err != nil {
				t.Fatal(err)
			}
			st := r.payer
			if name == "payee" {
				st = r.payee()
			}
			rs, err := tee.Poll(r.ctx)
			if err != nil {
				t.Fatal(err)
			}
			for _, rd := range rs {
				_, _ = st.Ingest(rd)
			}
		}
		r.clock.Set(pe.Add(3e9))
		r.step()
	}
	bytes := func(st *Station) uint64 {
		st.mu.Lock()
		defer st.mu.Unlock()
		return st.m.ClosedUnits()["egress.bytes"]
	}
	const mb = 1_000_000
	feed(1, 2*mb, true)
	feed(2, 50*mb, false)
	feed(3, 50*mb, false)
	feed(4, 2*mb, true)
	feed(5, 2*mb, true)
	if p, q := bytes(r.payer), bytes(r.payee()); p != 6*mb || q != 6*mb {
		t.Fatalf("metered payer %d payee %d, want %d", p, q, 6*mb)
	}
	r.restart()
	if p, q := bytes(r.payer), bytes(r.payee()); p != 6*mb || q != 6*mb {
		t.Fatalf("after restart: payer %d payee %d, want %d", p, q, 6*mb)
	}
	feed(6, 50*mb, false)
	feed(7, 2*mb, true)
	pi, qi := r.payer.Info(), r.payee().Info()
	if p, q := bytes(r.payer), bytes(r.payee()); p != 8*mb || q != 8*mb {
		t.Fatalf("after re-entry: payer %d payee %d, want %d", p, q, 8*mb)
	}
	if pi.Flagged != 0 || qi.Flagged != 0 || pi.Disputes != 0 || qi.Disputes != 0 || pi.Reconciled != 7 || qi.Reconciled != 7 {
		t.Fatalf("payer %+v payee %+v", pi, qi)
	}
}
