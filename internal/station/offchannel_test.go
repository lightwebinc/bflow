package station

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/internal/lane"
	"github.com/lightwebinc/bflow/internal/leaf"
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

func (f *recTee) add(recs ...map[string]any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recs = append(f.recs, recs...)
}

// ocRig is a payer on its own rxmeter (stamped every period) and a payee on
// the edge's records (stamped on channel periods only), for R312.
type ocRig struct {
	*rig
	t              *testing.T
	rx             *rxmeter.Counter
	edge           *recTee
	rxURL, edgeURL string
	// the edge's counters for consumer subject: lifetime, and channel-local
	// of the current series
	cum, chn, chp uint64
	epoch, series int
}

const mb = 1_000_000

// newOCRig starts both stations at period 1 with the payee's meter lag
// (0 or 1 periods) and settle delay, and the payer awaiting its off marks.
func newOCRig(t *testing.T, lag uint64, settle time.Duration) *ocRig {
	r := newRig(t, nil)
	r.qcfg.Policy.MeterLagPeriods, r.qcfg.Policy.SettleDelay = lag, settle
	r.pcfg.Policy.PeerLagPeriods, r.pcfg.Policy.PeerSettleDelay = max(lag, 1), settle
	r.pcfg.Policy.AwaitPayeeOff = true
	ps1, _, _ := summary.PeriodBounds(r.c, 1)
	r.clock.Set(ps1)
	r.start()
	rx, err := rxmeter.New(rxmeter.Config{ConsumerID: subject, EdgeID: "lab-edge-1", ChannelID: r.c.ChannelID,
		Interval: r.c.Period(), Now: r.clock.Now, Counts: rxmeter.AllCounts})
	if err != nil {
		t.Fatal(err)
	}
	rxSrv := httptest.NewServer(rx)
	t.Cleanup(rxSrv.Close)
	o := &ocRig{rig: r, t: t, rx: rx, edge: &recTee{}, rxURL: rxSrv.URL, epoch: 1, series: 1}
	edgeSrv := httptest.NewServer(o.edge)
	t.Cleanup(edgeSrv.Close)
	o.edgeURL = edgeSrv.URL
	return o
}

// pull reads a tee from its start (record ids dedup what was read before)
// into st.
func (o *ocRig) pull(url string, st *Station) {
	o.t.Helper()
	tee, err := meter.NewUsageTee(meter.UsageTeeConfig{UsageRecordConfig: meter.UsageRecordConfig{Contract: o.c}, URL: url + "/v1/usage/tee"})
	if err != nil {
		o.t.Fatal(err)
	}
	rs, err := tee.Poll(o.ctx)
	if err != nil {
		o.t.Fatal(err)
	}
	if s := tee.Stats(); s.Refused != 0 {
		o.t.Fatalf("tee refused records: %+v", s)
	}
	for _, rd := range rs {
		_, _ = st.Ingest(rd)
	}
}

// record is the edge's record of [ps+from, ps+to) of period n, bytes
// delivered, stamped when on.
func (o *ocRig) record(n uint64, from, to time.Duration, bytes uint64, on, fresh bool) map[string]any {
	ps, _, _ := summary.PeriodBounds(o.c, n)
	o.cum += bytes
	rec := map[string]any{"consumer_id": subject, "edge_id": "lab-edge-1", "bytes": bytes, "packets": 1, "txs": 1,
		"bytes_total": o.cum, "packets_total": 1, "txs_total": 1, "epoch": o.epoch,
		"record_id": fmt.Sprintf("edge-%d-%d-%d", n, from, o.epoch), "period_start": canon.FormatTime(ps.Add(from)),
		"period_end": canon.FormatTime(ps.Add(to)), "fresh": fresh}
	if on {
		o.chn += bytes
		o.chp++
		rec["channel_id"] = o.c.ChannelID
		rec["channel_bytes_total"], rec["channel_packets_total"], rec["channel_txs_total"] = o.chn, o.chp, o.chp
		rec["channel_series"] = o.series
	}
	return rec
}

// traffic delivers bytes in period n (the payer's rxmeter counts it all)
// and returns the edge's whole-period record of it.
func (o *ocRig) traffic(n, bytes uint64, on bool) map[string]any {
	ps, pe, _ := summary.PeriodBounds(o.c, n)
	o.clock.Set(ps.Add(o.c.Period() / 2))
	o.rx.Add(int(bytes), 1, 1)
	o.clock.Set(pe)
	o.rx.Tick()
	return o.record(n, 0, o.c.Period(), bytes, on, false)
}

// period runs period n on time: traffic, both reads, a step past its end.
func (o *ocRig) period(n, bytes uint64, on bool) {
	o.t.Helper()
	o.edge.add(o.traffic(n, bytes, on))
	o.pull(o.rxURL, o.payer)
	o.pull(o.edgeURL, o.payee())
	_, pe, _ := summary.PeriodBounds(o.c, n)
	o.at(pe.Add(3 * time.Second))
}

// at sets the clock and steps both stations.
func (o *ocRig) at(t time.Time) {
	o.clock.Set(t)
	o.step()
}

func (o *ocRig) billed(st *Station) uint64 {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.m.ClosedUnits()["egress.bytes"]
}

// check: both reconciled through periods, both bill want, flagged at most
// maxFlagged periods, no dispute.
func (o *ocRig) check(when string, periods, want, maxFlagged uint64) {
	o.t.Helper()
	pi, qi := o.payer.Info(), o.payee().Info()
	o.t.Logf("%s: billed %d, reconciled %d, flagged %v, disputes %d", when, o.billed(o.payer), pi.Reconciled, pi.FlaggedN, pi.Disputes)
	if p, q := o.billed(o.payer), o.billed(o.payee()); p != want || q != want {
		o.t.Fatalf("%s: billed payer %d payee %d, want %d (flagged %v)", when, p, q, want, pi.FlaggedN)
	}
	if pi.Flagged > maxFlagged || qi.Flagged != pi.Flagged || pi.Disputes != 0 || qi.Disputes != 0 || pi.Reconciled != periods || qi.Reconciled != periods {
		o.t.Fatalf("%s: payer reconciled %d flagged %v disputes %d; payee reconciled %d flagged %v disputes %d",
			when, pi.Reconciled, pi.FlaggedN, pi.Disputes, qi.Reconciled, qi.FlaggedN, qi.Disputes)
	}
}

// TestOffChannelReplay (R312): channel, free, free seven times over, then
// the channel. The payee's summaries mark the free periods; the payer takes
// its own volume of them back; both bill the channel periods only, nothing
// flagged. Restoring both stations replays to the same meters. With lag the
// edge ships each record one period late (R307) and the payer's close waits
// for the payee's summary.
func TestOffChannelReplay(t *testing.T) {
	t.Parallel()
	for _, lag := range []uint64{0, 1} {
		t.Run(fmt.Sprintf("lag %d", lag), func(t *testing.T) {
			t.Parallel()
			o := newOCRig(t, lag, 20*time.Second)
			var held map[string]any
			run := func(n, bytes uint64, on bool) {
				rec := o.traffic(n, bytes, on)
				if lag > 0 {
					rec, held = held, rec
				}
				if rec != nil {
					o.edge.add(rec)
				}
				o.pull(o.rxURL, o.payer)
				o.pull(o.edgeURL, o.payee())
				_, pe, _ := summary.PeriodBounds(o.c, n)
				o.at(pe.Add(3 * time.Second))
			}
			flush := func(n uint64) {
				if held != nil {
					o.edge.add(held)
					held = nil
					o.pull(o.edgeURL, o.payee())
				}
				_, pe, _ := summary.PeriodBounds(o.c, n)
				o.at(pe.Add(o.c.Period() / 2))
			}
			n := uint64(0)
			for range 7 {
				n++
				run(n, 2*mb, true)
				n++
				run(n, 50*mb, false)
				n++
				run(n, 50*mb, false)
			}
			n++
			run(n, 2*mb, true)
			flush(n)
			o.check(fmt.Sprintf("after %d periods", n), n, 16*mb, 0)

			o.restart()
			if p, q := o.billed(o.payer), o.billed(o.payee()); p != 16*mb || q != 16*mb {
				t.Fatalf("after restoring both: payer %d payee %d", p, q)
			}
			n++
			run(n, 50*mb, false)
			n++
			run(n, 2*mb, true)
			flush(n)
			o.check("after the restart", n, 18*mb, 0)
		})
	}
}

// TestOffChannelLateMark: the edge's record of a free period reaches the
// payee after it closed that period without it (past its lag and settle
// delay). The mark rides on the payee's next summary; the payer takes the
// period back at its next close. One period is flagged, no dispute, and a
// replay of both stations gives the same meters.
func TestOffChannelLateMark(t *testing.T) {
	t.Parallel()
	o := newOCRig(t, 1, 10*time.Second)
	o.period(1, 2*mb, true)
	o.period(2, 2*mb, true)
	// Period 3 is free; its record is held back.
	late := o.traffic(3, 50*mb, false)
	o.pull(o.rxURL, o.payer)
	_, pe3, _ := summary.PeriodBounds(o.c, 3)
	o.at(pe3.Add(3 * time.Second))
	// Period 4's traffic; then both close 3 once the payee's wait is over.
	rec4 := o.traffic(4, 2*mb, true)
	o.pull(o.rxURL, o.payer)
	o.at(pe3.Add(o.c.Period() + 20*time.Second))
	if pi := o.payer.Info(); pi.Reconciled != 3 {
		t.Fatalf("period 3 not reconciled: %+v", pi)
	}
	// The record of 3 arrives now, after the payee closed 3; then 4's.
	o.edge.add(late, rec4)
	o.pull(o.edgeURL, o.payee())
	_, pe4, _ := summary.PeriodBounds(o.c, 4)
	o.at(pe4.Add(o.c.Period() / 2))
	o.period(5, 2*mb, true)
	o.period(6, 2*mb, true)
	o.check("late mark", 6, 10*mb, 1)
	o.restart()
	o.period(7, 2*mb, true)
	o.check("late mark, restored", 7, 12*mb, 1)
}

// TestOffChannelOverdue: the payee stalls past the time its summary of a
// free period is due; the payer closes the period as on the channel, and
// takes it back once the payee's summary with the mark comes in.
func TestOffChannelOverdue(t *testing.T) {
	t.Parallel()
	o := newOCRig(t, 1, 10*time.Second)
	o.period(1, 2*mb, true)
	o.edge.add(o.traffic(2, 50*mb, false))
	o.pull(o.rxURL, o.payer)
	o.pull(o.edgeURL, o.payee())
	_, pe2, _ := summary.PeriodBounds(o.c, 2)
	// Only the payer steps, past the payee's due time (lag 1 period, settle
	// 10 s, grace, slack): it closes 2 as on the channel.
	o.clock.Set(pe2.Add(o.c.Period() + 20*time.Second))
	o.payer.Step(o.ctx)
	o.quiesce()
	if c := o.payer.m.Closed(); c != 2 {
		t.Fatalf("payer closed %d, want 2", c)
	}
	o.step()
	o.period(3, 2*mb, true)
	o.period(4, 2*mb, true)
	o.check("overdue", 4, 6*mb, 1)
}

// TestOffChannelCatchUp: the payer is down for several periods, free ones
// among them. Restored, it closes its backlog only with the payee's
// summaries, which the payee resends on the new link: nothing flagged.
func TestOffChannelCatchUp(t *testing.T) {
	t.Parallel()
	o := newOCRig(t, 0, 10*time.Second)
	o.period(1, 2*mb, true)
	o.link.Close()
	for _, p := range []struct {
		n  uint64
		on bool
	}{{2, false}, {3, false}, {4, true}, {5, false}} {
		b := uint64(2 * mb)
		if !p.on {
			b = 50 * mb
		}
		o.edge.add(o.traffic(p.n, b, p.on))
		o.pull(o.edgeURL, o.payee())
		_, pe, _ := summary.PeriodBounds(o.c, p.n)
		o.clock.Set(pe.Add(3 * time.Second))
		o.sv.Step(o.ctx)
	}
	// The payer comes back.
	p, err := Restore(o.ctx, o.pcfg)
	if err != nil {
		t.Fatal(err)
	}
	o.payer = p
	if o.link, err = o.payer.Connect(o.ctx, o.sv.Addr()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(o.link.Close)
	o.pull(o.rxURL, o.payer)
	o.step()
	o.period(6, 2*mb, true)
	o.check("catch-up", 6, 6*mb, 0)
}

// TestOffChannelPartial: a listener restart inside a channel period gives
// it a stamped part and an unstamped part. The payee marks the subject and
// carries leaves for it; the payer caps its own volume of the period at the
// payee's leaves, not at nothing: both bill the stamped part, nothing
// flagged.
func TestOffChannelPartial(t *testing.T) {
	t.Parallel()
	o := newOCRig(t, 0, 10*time.Second)
	o.period(1, 2*mb, true)
	// Period 2: 3 MB in all at the consumer; the edge stamps the first 1 MB
	// (before its restart), not the 2 MB after.
	ps2, pe2, _ := summary.PeriodBounds(o.c, 2)
	o.clock.Set(ps2.Add(10 * time.Second))
	o.rx.Add(3*mb, 1, 1)
	o.clock.Set(pe2)
	o.rx.Tick()
	before := o.record(2, 0, 20*time.Second, 1*mb, true, false)
	o.epoch, o.series, o.chn, o.chp = 2, 2, 0, 0
	after := o.record(2, 20*time.Second, o.c.Period(), 2*mb, false, true)
	o.edge.add(before, after)
	o.pull(o.rxURL, o.payer)
	o.pull(o.edgeURL, o.payee())
	o.at(pe2.Add(3 * time.Second))
	o.period(3, 2*mb, true)
	o.period(4, 2*mb, true)
	o.check("partial", 4, 7*mb, 0)
}

// TestOffChannelNeedsLag: a payer awaiting the payee's off marks with no
// peer lag is refused: every mark would come after its close.
func TestOffChannelNeedsLag(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.AwaitPayeeOff = true
	if _, err := NewPayer(r.pcfg); !errors.Is(err, ErrConfig) {
		t.Fatalf("lag 0: %v", err)
	}
	r.pcfg.Policy.PeerLagPeriods = 1
	if _, err := NewPayer(r.pcfg); err != nil {
		t.Fatalf("lag 1: %v", err)
	}
}

// forgePayee is the payee's summary for period q as a payee could sign it:
// its own leaves of period from with every cumulative risen by rise
// (bytes; packets and txs by one when rise is not zero), each egress
// leaf's delta set to delta, and the mark (q, subject).
func (o *ocRig) forgePayee(from, q, rise, delta uint64) json.RawMessage {
	o.t.Helper()
	sv := o.payee()
	sv.mu.Lock()
	raw := sv.snap.Own[from]
	sv.mu.Unlock()
	env, err := lane.Decode(raw, 0)
	if err != nil {
		o.t.Fatal(err)
	}
	ms, err := summary.DecodeMeterSummary(env.Body)
	if err != nil {
		o.t.Fatal(err)
	}
	ps, pe, _ := summary.PeriodBounds(o.c, q)
	var ls []leaf.Leaf
	for _, b := range ms.Leaves {
		l, err := leaf.Decode(b, o.c.Arrangement.LeafSchema)
		if err != nil {
			o.t.Fatal(err)
		}
		u := l.(leaf.UsageV1)
		one := uint64(0)
		if rise > 0 {
			one = 1
		}
		u.BytesCumulative += rise
		u.PacketsCumulative += one
		u.TxsCumulative += one
		d := delta
		if u.Dir != leaf.DirEgress {
			d = 0 // the ingress leaves stay flat
		}
		u.Bytes, u.Packets, u.Txs = d, min(d, 1), min(d, 1)
		u.PeriodStart, u.PeriodEnd = canon.FormatTime(ps), canon.FormatTime(pe)
		ls = append(ls, u)
	}
	fm, err := summary.BuildMeterSummary(o.c, q, ls)
	if err != nil {
		o.t.Fatal(err)
	}
	fm.OffChannel = []summary.OffMark{{Period: q, Subject: subject}}
	if env.Body, err = fm.Encode(); err != nil {
		o.t.Fatal(err)
	}
	out, err := env.Encode()
	if err != nil {
		o.t.Fatal(err)
	}
	return out
}

// TestOffChannelPayeeDelta (fourth review, A): a payee signing honest
// cumulatives with zero deltas and a mark does not make the payer take its
// volume back: the payee's volume comes from its cumulatives, which is what
// reconcile settles on. A payee whose cumulatives did not rise (the period
// really off) still takes all of it back.
func TestOffChannelPayeeDelta(t *testing.T) {
	t.Parallel()
	o := newOCRig(t, 1, 10*time.Second)
	o.period(1, 2*mb, true)
	o.period(2, 2*mb, true)
	o.traffic(3, 2*mb, true)
	o.pull(o.rxURL, o.payer)
	_, pe3, _ := summary.PeriodBounds(o.c, 3)
	o.at(pe3.Add(15 * time.Second))
	o.at(pe3.Add(16 * time.Second))
	for _, c := range []struct {
		name         string
		rise, delta  uint64
		wantTakeBack uint64
	}{
		{"cumulative rose, delta zero", 2 * mb, 0, 0},
		{"cumulative rose, delta honest", 2 * mb, 2 * mb, 0},
		{"cumulative flat, delta claims all", 0, 2 * mb, 2 * mb},
		{"cumulative flat", 0, 0, 2 * mb},
	} {
		forged := o.forgePayee(2, 3, c.rise, c.delta)
		p := o.payer
		p.mu.Lock()
		if p.rec.Last() != 2 || p.m.Closed() != 2 {
			p.mu.Unlock()
			t.Fatalf("payer reconciled %d closed %d, want 2 and 2", p.rec.Last(), p.m.Closed())
		}
		p.snap.Peer[3] = forged
		adj, marks, wait := p.payeeAdjustLocked(3)
		delete(p.snap.Peer, 3)
		p.mu.Unlock()
		var took uint64
		for _, a := range adj {
			// The payer's tx class has no payee leaf, so it goes in every
			// case (never settled either); the egress total is what counts.
			if strings.Contains(a.Key, `"class":"all"`) && strings.Contains(a.Key, `"direction":"egress"`) {
				took += a.Sub[0]
			}
		}
		t.Logf("%s: %d marks, took back %d bytes", c.name, len(marks), took)
		if wait || len(marks) != 1 || took != c.wantTakeBack {
			t.Fatalf("%s: wait %v marks %v took %d, want %d", c.name, wait, marks, took, c.wantTakeBack)
		}
	}
}

// TestEncodeFitting (fourth review, B): a summary whose off marks push it
// over summary.MaxMeterBytes leaves out its oldest marks until it fits.
func TestEncodeFitting(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	n := uint64(summary.OffWindow)
	ms, err := summary.BuildMeterSummary(r.c, n, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Leaves near their bound take most of the body; the encoder does not
	// look inside them.
	pad := json.RawMessage(`{"pad":"` + strings.Repeat("x", 790) + `"}`)
	for range summary.MaxMeterLeaves {
		ms.Leaves = append(ms.Leaves, pad)
	}
	long := strings.Repeat("s", 250)
	for q := uint64(1); q <= n; q++ {
		for i := range 16 {
			ms.OffChannel = append(ms.OffChannel, summary.OffMark{Period: q, Subject: fmt.Sprintf("%s%03d", long, i)})
		}
	}
	all := len(ms.OffChannel)
	body, dropped, err := encodeFitting(ms)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%d marks, %d left out, %d bytes", all, dropped, len(body))
	if dropped == 0 || len(body) > summary.MaxMeterBytes || len(ms.OffChannel) != all-dropped {
		t.Fatalf("left out %d, body %d bytes, %d marks kept", dropped, len(body), len(ms.OffChannel))
	}
	if got := ms.OffChannel[len(ms.OffChannel)-1]; got.Period != n {
		t.Fatalf("newest mark lost: %+v", got)
	}
	dec, err := summary.DecodeMeterSummary(body)
	if err != nil {
		t.Fatalf("trimmed body: %v", err)
	}
	if len(dec.OffChannel) != all-dropped || dec.OffChannel[0].Period == 1 {
		t.Fatalf("decoded %d marks from period %d", len(dec.OffChannel), dec.OffChannel[0].Period)
	}
	small, _ := summary.BuildMeterSummary(r.c, n, nil)
	small.OffChannel = []summary.OffMark{{Period: n, Subject: subject}}
	if _, dropped, err := encodeFitting(small); err != nil || dropped != 0 {
		t.Fatalf("small summary: dropped %d, %v", dropped, err)
	}
}
