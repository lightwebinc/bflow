package station

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/summary"
	"github.com/lightwebinc/bflow/rxmeter"
)

var relayCounts = []string{rxmeter.CountBytes, rxmeter.CountPackets}

func TestCheckCounts(t *testing.T) {
	for _, tc := range []struct {
		priced, counts []string
		declared, ok   bool
	}{
		{[]string{"egress.bytes"}, relayCounts, true, true},
		{[]string{"egress.bytes", "egress.packets"}, relayCounts, true, true},
		{[]string{"egress.bytes", "egress.txs"}, relayCounts, true, false},
		{[]string{"egress.txs"}, rxmeter.AllCounts, true, true},
		{[]string{"egress.bytes.tx"}, relayCounts, true, false},
		{[]string{"egress.bytes.tx"}, []string{"bytes", "packets", "txs"}, true, false},
		{[]string{"egress.txs.tx"}, rxmeter.AllCounts, true, true},
		{[]string{"ingress.bytes"}, rxmeter.AllCounts, true, false},
		{[]string{"egress.bytes", "ingress.packets"}, rxmeter.AllCounts, true, false},
		{[]string{"egress.bytes"}, nil, false, false},
		{[]string{"egress.bytes"}, relayCounts, false, false},
	} {
		err := checkCounts(tc.priced, tc.counts, tc.declared)
		if tc.ok != (err == nil) || (err != nil && !errors.Is(err, ErrMeterCounts)) {
			t.Errorf("%v vs %v (declared %v): %v", tc.priced, tc.counts, tc.declared, err)
		}
	}
}

// TestMissingScheduleRefused: a contract whose schedule the station does
// not hold is refused by the station itself (and by pricedDims).
func TestMissingScheduleRefused(t *testing.T) {
	r := newRig(t, nil)
	other := &summary.Schedule{Prices: map[string]summary.Price{"egress.packets": {Per: 1, Sat: 1}}, Rounding: summary.RoundingCeil, Schema: summary.SchemaRates}
	oref, err := other.Ref()
	if err != nil {
		t.Fatal(err)
	}
	r.pcfg.Schedules = map[string]*summary.Schedule{oref: other}
	if _, err := NewPayer(r.pcfg); !errors.Is(err, ErrPolicy) || !strings.Contains(err.Error(), "not held") {
		t.Fatalf("NewPayer without the schedule: %v", err)
	}
	c := summary.ExampleContract("x", "usage-v1", []string{subject}, []string{"egress"})
	if _, err := pricedDims(c, nil); !errors.Is(err, ErrPolicy) {
		t.Fatalf("pricedDims: %v", err)
	}
}

// TestGateMeter: the payer reads its receive counter's counts before
// anything is committed; a counter short of a priced dimension is refused,
// and the check stays on every later read.
func TestGateMeter(t *testing.T) {
	r := newRig(t, nil)
	p, err := NewPayer(r.pcfg)
	if err != nil {
		t.Fatal(err)
	}
	c := p.Contract()
	ctr, err := rxmeter.New(rxmeter.Config{ConsumerID: subject, EdgeID: "lab-edge-1", ChannelID: c.ChannelID,
		Interval: c.Period(), Counts: relayCounts})
	if err != nil {
		t.Fatal(err)
	}
	var full atomic.Bool
	fullCtr, _ := rxmeter.New(rxmeter.Config{ConsumerID: subject, Interval: c.Period(), Counts: rxmeter.AllCounts})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		if full.Load() {
			fullCtr.ServeHTTP(w, q)
			return
		}
		ctr.ServeHTTP(w, q)
	}))
	defer srv.Close()
	newTee := func() *meter.UsageTee {
		tee, err := meter.NewUsageTee(meter.UsageTeeConfig{UsageRecordConfig: meter.UsageRecordConfig{Contract: c}, URL: srv.URL + "/v1/usage/tee"})
		if err != nil {
			t.Fatal(err)
		}
		return tee
	}
	ctx := context.Background()
	// The example schedule prices egress.bytes: the relay counts it.
	tee := newTee()
	if err := p.GateMeter(ctx, tee); err != nil {
		t.Fatalf("bytes-priced contract, relay counter: %v", err)
	}
	if _, err := tee.Poll(ctx); err != nil {
		t.Fatalf("poll: %v", err)
	}
	// A schedule pricing egress.txs: refused by the relay, passed by a
	// library counter counting everything.
	ref := c.Pricing.RateScheduleRef
	orig := p.cfg.Schedules[ref]
	p.cfg.Schedules = map[string]*summary.Schedule{ref: {Prices: map[string]summary.Price{"egress.bytes": {Per: 1000, Sat: 1}, "egress.txs": {Per: 1, Sat: 1}},
		Rounding: orig.Rounding, Schema: orig.Schema}}
	if err := p.GateMeter(ctx, newTee()); !errors.Is(err, ErrMeterCounts) {
		t.Fatalf("txs-priced contract, relay counter: %v", err)
	}
	full.Store(true)
	tee = newTee()
	if err := p.GateMeter(ctx, tee); err != nil {
		t.Fatalf("txs-priced contract, full counter: %v", err)
	}
	// The counter is replaced by a lesser one: the next read is refused.
	full.Store(false)
	if _, err := tee.Poll(ctx); !errors.Is(err, ErrMeterCounts) {
		t.Fatalf("poll after the counter lost txs: %v", err)
	}
	// Other adapters and an unreachable tee.
	if err := p.GateMeter(ctx, meter.NewUsageRecordLines(nil, meter.UsageRecordConfig{Contract: c})); err != nil {
		t.Errorf("non-tee adapter: %v", err)
	}
	srv.Close()
	cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := p.GateMeter(cctx, newTee()); err == nil || errors.Is(err, ErrMeterCounts) {
		t.Errorf("unreachable tee: %v", err)
	}
}

// TestPricedDimsSegments: a segment's schedule counts as priced.
func TestPricedDimsSegments(t *testing.T) {
	c := summary.ExampleContract("x", "usage-v1", []string{subject}, []string{"egress"})
	base := summary.ExampleSchedule()
	bref, _ := base.Ref()
	seg := &summary.Schedule{Prices: map[string]summary.Price{"egress.txs": {Per: 1, Sat: 1}}, Rounding: summary.RoundingCeil, Schema: summary.SchemaRates}
	sref, _ := seg.Ref()
	cc := *c
	cc.Pricing.RateScheduleRef = bref
	cc.Segments = []contract.Segment{{EffectiveFrom: c.EffectiveFrom, RateScheduleRef: sref}}
	got, err := pricedDims(&cc, map[string]*summary.Schedule{bref: base, sref: seg})
	if err != nil || strings.Join(got, ",") != "egress.bytes,egress.txs" {
		t.Fatalf("%v %v", got, err)
	}
}

// TestGateMeterPayeePasses: only the payer gates; the payee and agent read
// the site aggregator's tee, which declares no counts.
func TestGateMeterPayeePasses(t *testing.T) {
	r := newRig(t, nil)
	r.start()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"usage":[],"cursor":0,"generation":1}`))
	}))
	defer srv.Close()
	q := r.payee()
	tee, err := meter.NewUsageTee(meter.UsageTeeConfig{UsageRecordConfig: meter.UsageRecordConfig{Contract: q.Contract()}, URL: srv.URL + "/v1/usage/tee"})
	if err != nil {
		t.Fatal(err)
	}
	if err := q.GateMeter(context.Background(), tee); err != nil {
		t.Fatal(err)
	}
	if err := r.payer.GateMeter(context.Background(), tee); !errors.Is(err, ErrMeterCounts) {
		t.Fatalf("payer on an undeclared tee: %v", err)
	}
}

// TestGateMeterTCPRelay: a TCP relay counts bytes only. A bytes-priced
// contract passes; a contract that prices egress packets is refused
// (ErrMeterCounts) before anything is committed.
func TestGateMeterTCPRelay(t *testing.T) {
	r := newRig(t, nil)
	p, err := NewPayer(r.pcfg)
	if err != nil {
		t.Fatal(err)
	}
	c := p.Contract()
	ctr, err := rxmeter.New(rxmeter.Config{ConsumerID: subject, EdgeID: "lab-edge-1", ChannelID: c.ChannelID,
		Interval: c.Period(), Counts: []string{rxmeter.CountBytes}})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(ctr)
	defer srv.Close()
	newTee := func() *meter.UsageTee {
		tee, err := meter.NewUsageTee(meter.UsageTeeConfig{UsageRecordConfig: meter.UsageRecordConfig{Contract: c}, URL: srv.URL + "/v1/usage/tee"})
		if err != nil {
			t.Fatal(err)
		}
		return tee
	}
	ctx := context.Background()
	if err := p.GateMeter(ctx, newTee()); err != nil {
		t.Fatalf("bytes-priced contract, TCP relay: %v", err)
	}
	ref := c.Pricing.RateScheduleRef
	orig := p.cfg.Schedules[ref]
	p.cfg.Schedules = map[string]*summary.Schedule{ref: {Prices: map[string]summary.Price{"egress.bytes": {Per: 1000, Sat: 1}, "egress.packets": {Per: 1, Sat: 1}},
		Rounding: orig.Rounding, Schema: orig.Schema}}
	if err := p.GateMeter(ctx, newTee()); !errors.Is(err, ErrMeterCounts) {
		t.Fatalf("packets-priced contract, TCP relay: %v", err)
	}
}
