package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/rxmeter"
)

func freePort(t *testing.T, network string) string {
	t.Helper()
	if network == "tcp" {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = l.Close() }()
		return l.Addr().String()
	}
	c, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	return c.LocalAddr().String()
}

type harness struct {
	r      *relay
	recv   net.PacketConn
	cancel context.CancelFunc
	errc   chan error
}

func startRelay(t *testing.T, from []string, grace time.Duration) *harness {
	t.Helper()
	recv, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = recv.Close() })
	ctr, err := rxmeter.New(rxmeter.Config{ConsumerID: "paid", EdgeID: "e1", ChannelID: "ch", Interval: time.Second, ScaleBP: 5000})
	if err != nil {
		t.Fatal(err)
	}
	r := &relay{ctr: ctr, listen: freePort(t, "udp"), forward: recv.LocalAddr().String(), tee: freePort(t, "tcp"),
		interval: time.Second, grace: grace, ready: make(chan struct{})}
	for _, f := range from {
		if err := r.from.Set(f); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	h := &harness{r: r, recv: recv, cancel: cancel, errc: make(chan error, 1)}
	go func() { h.errc <- r.serve(ctx) }()
	select {
	case <-r.ready:
	case err := <-h.errc:
		t.Fatal(err)
	case <-time.After(5 * time.Second):
		t.Fatal("relay not ready")
	}
	return h
}

func (h *harness) get(t *testing.T, path string) string {
	t.Helper()
	resp, err := http.Get("http://" + h.r.tee + path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	return string(b)
}

func TestRelay(t *testing.T) {
	h := startRelay(t, nil, 300*time.Millisecond)
	snd, err := net.Dial("udp", h.r.listen)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 2000)
	for i := 0; i < 5; i++ {
		if _, err := snd.Write(make([]byte, 1000)); err != nil {
			t.Fatal(err)
		}
		_ = h.recv.SetReadDeadline(time.Now().Add(2 * time.Second))
		n, _, err := h.recv.ReadFrom(buf)
		if err != nil || n != 1000 {
			t.Fatalf("forward %d: %d %v", i, n, err)
		}
	}
	time.Sleep(1200 * time.Millisecond)
	var d struct {
		Usage []rxmeter.Record `json:"usage"`
	}
	if err := json.Unmarshal([]byte(h.get(t, "/v1/usage/tee?since=0")), &d); err != nil || len(d.Usage) == 0 {
		t.Fatalf("tee: %v %+v", err, d)
	}
	if m := h.get(t, "/metrics"); !strings.Contains(m, "bflow_rxmeter_forwarded_total 5") {
		t.Errorf("metrics:\n%s", m)
	}
	if _, err := snd.Write(make([]byte, 100)); err != nil { // the open period: only the flush emits it
		t.Fatal(err)
	}
	_ = h.recv.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, _, err := h.recv.ReadFrom(buf); err != nil {
		t.Fatal(err)
	}
	h.cancel()
	// Grace: the tee still serves after the flush.
	time.Sleep(100 * time.Millisecond)
	if body := h.get(t, "/v1/usage/tee?since=0"); !strings.Contains(body, `"usage"`) {
		t.Errorf("tee during grace: %s", body)
	}
	select {
	case err := <-h.errc:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no shutdown after grace")
	}
	recs, _ := h.r.ctr.Records(0, 1000, "")
	last := recs[len(recs)-1]
	if last.BytesTotal != 2550 || last.PacketsTotal != 6 || last.TxsTotal != 0 || last.ChannelID != "ch" {
		t.Errorf("last %+v", last)
	}
	if end, _ := time.Parse(time.RFC3339Nano, last.PeriodEnd); end.UnixNano()%int64(time.Second) == 0 {
		t.Errorf("last record %s is not the flush partial", last.PeriodEnd)
	}
	for _, r := range recs {
		if r.Txs != 0 || r.Classes != nil {
			t.Errorf("record carries txs or classes: %+v", r)
		}
	}
}

// TestRelayFrom: datagrams from a source outside -from are dropped, not
// counted, not forwarded, and show on /metrics.
func TestRelayFrom(t *testing.T) {
	h := startRelay(t, []string{"192.0.2.0/24", "::1"}, 0)
	defer h.cancel()
	snd, err := net.Dial("udp", h.r.listen) // from 127.0.0.1: not listed
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		_, _ = snd.Write(make([]byte, 100))
	}
	time.Sleep(200 * time.Millisecond)
	_ = h.recv.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	if n, _, err := h.recv.ReadFrom(make([]byte, 200)); err == nil {
		t.Errorf("forwarded %d bytes from an unlisted source", n)
	}
	m := h.get(t, "/metrics")
	if !strings.Contains(m, "bflow_rxmeter_dropped_total 3") || !strings.Contains(m, "bflow_rxmeter_forwarded_total 0") {
		t.Errorf("metrics:\n%s", m)
	}
	h.r.ctr.Flush()
	if recs, _ := h.r.ctr.Records(0, 100, ""); len(recs) > 0 && recs[len(recs)-1].BytesTotal != 0 {
		t.Errorf("counted: %+v", recs)
	}
}

func TestPrefixes(t *testing.T) {
	var p prefixes
	for _, v := range []string{"192.0.2.7", "2001:db8::/32", "::ffff:198.51.100.0/120"} {
		if err := p.Set(v); err != nil {
			t.Fatal(err)
		}
	}
	for a, want := range map[string]bool{
		"192.0.2.7": true, "192.0.2.8": false, "::ffff:192.0.2.7": true, "2001:db8:1::5": true,
		"2001:db9::1": false, "198.51.100.9": true, "198.51.101.9": false,
	} {
		if got := p.allows(netip.MustParseAddr(a)); got != want {
			t.Errorf("%s: %v", a, got)
		}
	}
	if err := p.Set("nonsense"); err == nil {
		t.Error("accepted nonsense")
	}
}

func TestFlags(t *testing.T) {
	base := []string{"-forward", "127.0.0.1:2", "-consumer", "c", "-edge", "e", "-interval", "5s"}
	for _, a := range [][]string{
		{},
		append([]string{"-listen", "127.0.0.1:1", "-scale-bp", "0"}, base...),
		{"-listen", "127.0.0.1:1", "-forward", "127.0.0.1:2", "-consumer", "c", "-edge", "e"}, // no interval
		append([]string{"-listen", "[::]:0"}, base...),                                        // not loopback, no -from
		append([]string{"-listen", "127.0.0.1:0", "-tee", "0.0.0.0:0"}, base...),              // tee not loopback
		append([]string{"-listen", "127.0.0.1:0", "-from", "x"}, base...),
	} {
		if err := run(a); err == nil {
			t.Errorf("accepted %v", a)
		}
	}
}

func TestParseGrace(t *testing.T) {
	base := []string{"-listen", "127.0.0.1:1", "-forward", "127.0.0.1:2", "-consumer", "c", "-edge", "e", "-interval", "5s"}
	r, err := parse(base)
	if err != nil || r.grace != 10*time.Second {
		t.Fatalf("default grace: %v %v", r, err)
	}
	if r, err = parse(append(base, "-grace", "1s")); err != nil || r.grace != time.Second {
		t.Fatalf("grace: %v %v", r, err)
	}
	if got := r.ctr.Counts(); strings.Join(got, ",") != "bytes,packets" {
		t.Errorf("relay counts %v", got)
	}
}
