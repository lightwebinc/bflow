package station

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/summary"
	"github.com/lightwebinc/bflow/rxmeter"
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

// TestOffChannelReplay (R312): a consumer goes channel, free, free, seven
// times over, then back on the channel, in one listener epoch. The payee
// reads the edge's records (stamped on channel periods only, with
// channel-local totals); the payer reads its own rxmeter, which stamps
// every period. The payee's summaries mark the free periods off, the payer
// drops its own volume there, and both bill the channel periods only, with
// nothing flagged and no dispute. Restoring both stations replays to the
// same meters, and the channel carries on after.
// With lag the payee reads each edge record one period late (the edge's
// lagged shipping, R307), so the payer's close waits for it.
func TestOffChannelReplay(t *testing.T) {
	t.Parallel()
	for _, lag := range []bool{false, true} {
		t.Run(fmt.Sprintf("lag %v", lag), func(t *testing.T) {
			t.Parallel()
			offChannelReplay(t, lag)
		})
	}
}

func offChannelReplay(t *testing.T, lag bool) {
	r := newRig(t, nil)
	if lag {
		r.qcfg.Policy.MeterLagPeriods = 1
	}
	r.pcfg.Policy.PeerLagPeriods = 1
	r.pcfg.Policy.AwaitPayeeOff = true
	c := r.c
	ps1, _, _ := summary.PeriodBounds(c, 1)
	r.clock.Set(ps1)
	r.start()
	rx, err := rxmeter.New(rxmeter.Config{ConsumerID: subject, EdgeID: "lab-edge-1", ChannelID: c.ChannelID,
		Interval: c.Period(), Now: r.clock.Now, Counts: rxmeter.AllCounts})
	if err != nil {
		t.Fatal(err)
	}
	rxSrv := httptest.NewServer(rx)
	t.Cleanup(rxSrv.Close)
	edge := &recTee{}
	edgeSrv := httptest.NewServer(edge)
	t.Cleanup(edgeSrv.Close)
	var cum, chn, chp uint64
	var held map[string]any // the edge record not yet shipped (lag)
	// pull reads a tee from its start (as after a restart: record ids
	// dedup what was read before) into st.
	pull := func(url string, st *Station) {
		t.Helper()
		tee, err := meter.NewUsageTee(meter.UsageTeeConfig{UsageRecordConfig: meter.UsageRecordConfig{Contract: c}, URL: url + "/v1/usage/tee"})
		if err != nil {
			t.Fatal(err)
		}
		rs, err := tee.Poll(r.ctx)
		if err != nil {
			t.Fatal(err)
		}
		if s := tee.Stats(); s.Refused != 0 {
			t.Fatalf("tee refused records: %+v", s)
		}
		for _, rd := range rs {
			_, _ = st.Ingest(rd)
		}
	}
	feed := func(n, bytes uint64, on bool) {
		t.Helper()
		ps, pe, _ := summary.PeriodBounds(c, n)
		r.clock.Set(ps.Add(c.Period() / 2))
		rx.Add(int(bytes), 1, 1)
		r.clock.Set(pe)
		rx.Tick()
		cum += bytes
		rec := map[string]any{"consumer_id": subject, "edge_id": "lab-edge-1", "bytes": bytes, "packets": 1, "txs": 1,
			"bytes_total": cum, "packets_total": n, "txs_total": n, "epoch": 1,
			"record_id": fmt.Sprintf("edge-%d", n), "period_start": canon.FormatTime(ps), "period_end": canon.FormatTime(pe)}
		if on {
			chn += bytes
			chp++
			rec["channel_id"] = c.ChannelID
			rec["channel_bytes_total"], rec["channel_packets_total"], rec["channel_txs_total"] = chn, chp, chp
			rec["channel_series"] = 7
		}
		if lag {
			rec, held = held, rec
		}
		if rec != nil {
			edge.mu.Lock()
			edge.recs = append(edge.recs, rec)
			edge.mu.Unlock()
		}
		pull(rxSrv.URL, r.payer)
		pull(edgeSrv.URL, r.payee())
		r.clock.Set(pe.Add(3 * time.Second))
		r.step()
	}
	billed := func(st *Station) uint64 {
		st.mu.Lock()
		defer st.mu.Unlock()
		return st.m.ClosedUnits()["egress.bytes"]
	}
	check := func(when string, periods, want uint64) {
		t.Helper()
		if held != nil {
			// Ship the last record and let both close its period.
			_, pe, _ := summary.PeriodBounds(c, periods)
			edge.mu.Lock()
			edge.recs = append(edge.recs, held)
			edge.mu.Unlock()
			held = nil
			pull(edgeSrv.URL, r.payee())
			r.clock.Set(pe.Add(c.Period() / 2))
			r.step()
		}
		pi, qi := r.payer.Info(), r.payee().Info()
		if p, q := billed(r.payer), billed(r.payee()); p != want || q != want {
			t.Fatalf("%s: billed payer %d payee %d, want %d", when, p, q, want)
		}
		if pi.Flagged != 0 || qi.Flagged != 0 || pi.Disputes != 0 || qi.Disputes != 0 || pi.Reconciled != periods || qi.Reconciled != periods {
			t.Fatalf("%s: payer %+v\npayee %+v", when, pi, qi)
		}
	}
	const mb = 1_000_000
	n := uint64(0)
	for range 7 {
		n++
		feed(n, 2*mb, true)
		n++
		feed(n, 50*mb, false)
		n++
		feed(n, 50*mb, false)
	}
	n++
	feed(n, 2*mb, true)
	check(fmt.Sprintf("after %d periods", n), n, 16*mb)

	r.restart()
	if p, q := billed(r.payer), billed(r.payee()); p != 16*mb || q != 16*mb {
		t.Fatalf("after restoring both: payer %d payee %d", p, q)
	}
	n++
	feed(n, 50*mb, false)
	n++
	feed(n, 2*mb, true)
	check("after the restart", n, 18*mb)
}
