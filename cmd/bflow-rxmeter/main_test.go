package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/rxmeter"
)

// bind binds the relay's input (network) and tee on loopback port 0 and
// hands the open sockets to serve, so no other test can take a port
// between choosing and binding it.
func bind(t *testing.T, r *relay, network string) {
	t.Helper()
	if network == "tcp" {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		r.inLn, r.listen = l, l.Addr().String()
	} else {
		c, err := net.ListenPacket("udp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		r.inPC, r.listen = c, c.LocalAddr().String()
	}
	tl, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	r.teeLn, r.tee = tl, tl.Addr().String()
	t.Cleanup(func() {
		_ = tl.Close()
		if r.inLn != nil {
			_ = r.inLn.Close()
		}
		if r.inPC != nil {
			_ = r.inPC.Close()
		}
	})
}

// deadAddr is a loopback TCP address nothing listens on (bound, then
// closed): a receiver that is down.
func deadAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	return l.Addr().String()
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
	r := &relay{ctr: ctr, forward: recv.LocalAddr().String(),
		interval: time.Second, grace: grace, ready: make(chan struct{})}
	bind(t, r, "udp")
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

// tcpRelay starts a -proto tcp relay in front of a TCP receiver that echoes
// "ack" for each read and keeps everything it received.
func tcpRelay(t *testing.T, from []string, forward string, opts ...func(*relay)) (*relay, *tcpSink, context.CancelFunc, chan error) {
	t.Helper()
	sink := newTCPSink(t)
	if forward == "" {
		forward = sink.addr
	}
	ctr, err := rxmeter.New(rxmeter.Config{ConsumerID: "paid", EdgeID: "e1", ChannelID: "ch", Interval: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	r := &relay{ctr: ctr, proto: "tcp", forward: forward,
		interval: time.Second, grace: 100 * time.Millisecond, maxConns: 64, ready: make(chan struct{})}
	bind(t, r, "tcp")
	for _, f := range from {
		if err := r.from.Set(f); err != nil {
			t.Fatal(err)
		}
	}
	for _, o := range opts {
		o(r)
	}
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- r.serve(ctx) }()
	select {
	case <-r.ready:
	case err := <-errc:
		t.Fatal(err)
	case <-time.After(5 * time.Second):
		t.Fatal("relay not ready")
	}
	return r, sink, cancel, errc
}

type tcpSink struct {
	addr string
	got  chan int
}

func newTCPSink(t *testing.T) *tcpSink {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	s := &tcpSink{addr: l.Addr().String(), got: make(chan int, 16)}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = c.Close() }()
				n, _ := io.Copy(io.Discard, io.TeeReader(c, writerFunc(func(p []byte) (int, error) {
					_, _ = c.Write([]byte("ack"))
					return len(p), nil
				})))
				s.got <- int(n)
			}()
		}
	}()
	return s
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// TestRelayTCP: a TCP relay forwards the edge's byte stream to the receiver,
// counts exactly the bytes from the edge (not the receiver's replies), and
// relays the replies back.
func TestRelayTCP(t *testing.T) {
	r, sink, cancel, errc := tcpRelay(t, nil, "")
	// Into the first aligned period, so the shutdown flush emits a record
	// (a first period that never reached an aligned end is not emitted).
	time.Sleep(time.Until(time.Now().Truncate(time.Second).Add(time.Second + 50*time.Millisecond)))
	c, err := net.Dial("tcp", r.listen)
	if err != nil {
		t.Fatal(err)
	}
	payload := make([]byte, 300_000)
	if _, err := c.Write(payload); err != nil {
		t.Fatal(err)
	}
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	if n, err := c.Read(make([]byte, 16)); err != nil || n == 0 {
		t.Fatalf("no reply relayed back: %d %v", n, err)
	}
	_ = c.(*net.TCPConn).CloseWrite()
	select {
	case n := <-sink.got:
		if n != len(payload) {
			t.Fatalf("receiver got %d bytes, want %d", n, len(payload))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("receiver got nothing")
	}
	_ = c.Close()
	cancel()
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	recs, _ := r.ctr.Records(0, 1000, "")
	if len(recs) == 0 {
		t.Fatal("no records")
	}
	last := recs[len(recs)-1]
	if last.BytesTotal != uint64(len(payload)) || last.PacketsTotal != 0 || last.TxsTotal != 0 {
		t.Errorf("counted %+v, want %d bytes from the edge only", last, len(payload))
	}
	if r.conns.Load() != 1 {
		t.Errorf("connections %d", r.conns.Load())
	}
}

// TestRelayTCPFrom: a peer outside -from is closed unread and not counted.
func TestRelayTCPFrom(t *testing.T) {
	r, sink, cancel, _ := tcpRelay(t, []string{"192.0.2.0/24"}, "")
	defer cancel()
	c, err := net.Dial("tcp", r.listen)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = c.Write(make([]byte, 1000))
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := c.Read(make([]byte, 16)); err == nil {
		t.Error("an unlisted peer's connection stayed open")
	}
	select {
	case n := <-sink.got:
		t.Fatalf("forwarded %d bytes from an unlisted peer", n)
	case <-time.After(200 * time.Millisecond):
	}
	if r.dropped.Load() != 1 || r.conns.Load() != 0 {
		t.Errorf("dropped %d conns %d", r.dropped.Load(), r.conns.Load())
	}
	r.ctr.Flush()
	if recs, _ := r.ctr.Records(0, 100, ""); len(recs) > 0 && recs[len(recs)-1].BytesTotal != 0 {
		t.Errorf("counted: %+v", recs)
	}
}

// TestRelayTCPNoReceiver: with the receiver down the edge's connection is
// closed unread and nothing is counted.
func TestRelayTCPNoReceiver(t *testing.T) {
	r, _, cancel, _ := tcpRelay(t, nil, deadAddr(t)) // nothing listens there
	defer cancel()
	c, err := net.Dial("tcp", r.listen)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = c.Write(make([]byte, 500))
	_ = c.SetReadDeadline(time.Now().Add(6 * time.Second))
	if _, err := c.Read(make([]byte, 16)); err == nil {
		t.Error("connection stayed open with no receiver")
	}
	if r.forwardErrs.Load() != 1 {
		t.Errorf("forward errors %d", r.forwardErrs.Load())
	}
	r.ctr.Flush()
	if recs, _ := r.ctr.Records(0, 100, ""); len(recs) > 0 && recs[len(recs)-1].BytesTotal != 0 {
		t.Errorf("counted with no receiver: %+v", recs)
	}
}

func TestFlagsProto(t *testing.T) {
	base := []string{"-listen", "127.0.0.1:1", "-forward", "127.0.0.1:2", "-consumer", "c", "-edge", "e", "-interval", "5s"}
	if _, err := parse(append(base, "-proto", "sctp")); err == nil {
		t.Error("accepted -proto sctp")
	}
	r, err := parse(append(base, "-proto", "tcp"))
	if err != nil || r.proto != "tcp" {
		t.Fatalf("tcp: %v %v", r, err)
	}
	if r, _ := parse(base); r.proto != "udp" {
		t.Errorf("default proto %q", r.proto)
	}
	if err := run(append([]string{"-proto", "tcp", "-listen", "[::]:0"}, base[2:]...)); err == nil {
		t.Error("tcp on a non-loopback listen without -from was accepted")
	}
}

// TestRelayTCPFromListed: a peer inside -from is relayed.
func TestRelayTCPFromListed(t *testing.T) {
	r, sink, cancel, _ := tcpRelay(t, []string{"127.0.0.1"}, "")
	defer cancel()
	c, err := net.Dial("tcp", r.listen)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = c.Write(make([]byte, 700))
	_ = c.(*net.TCPConn).CloseWrite()
	select {
	case n := <-sink.got:
		if n != 700 {
			t.Fatalf("forwarded %d", n)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("a listed peer was not relayed")
	}
	_ = c.Close()
}

// TestRelayTCPCountsBytesOnly: a TCP relay declares and counts bytes only.
func TestRelayTCPCountsBytesOnly(t *testing.T) {
	base := []string{"-proto", "tcp", "-listen", "127.0.0.1:1", "-forward", "127.0.0.1:2", "-consumer", "c", "-edge", "e", "-interval", "5s"}
	r, err := parse(base)
	if err != nil {
		t.Fatal(err)
	}
	if got := r.ctr.Counts(); strings.Join(got, ",") != "bytes" {
		t.Errorf("tcp relay counts %v, want [bytes]", got)
	}
	if r.maxConns != 64 {
		t.Errorf("default -max-conns %d", r.maxConns)
	}
	if _, err := parse(append(base, "-max-conns", "0")); err == nil {
		t.Error("accepted -max-conns 0")
	}
}

// TestRelayTCPHalfClose: the edge half-closes; the receiver answers after
// the EOF, and the answer still reaches the edge before the pipe ends.
func TestRelayTCPHalfClose(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	go func() {
		c, err := l.Accept()
		if err != nil {
			return
		}
		defer func() { _ = c.Close() }()
		n, _ := io.Copy(io.Discard, c) // until the edge's EOF
		time.Sleep(100 * time.Millisecond)
		_, _ = fmt.Fprintf(c, "done %d", n)
	}()
	r, _, cancel, _ := tcpRelay(t, nil, l.Addr().String())
	defer cancel()
	c, err := net.Dial("tcp", r.listen)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	_, _ = c.Write(make([]byte, 1234))
	_ = c.(*net.TCPConn).CloseWrite()
	_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
	got, _ := io.ReadAll(c)
	if string(got) != "done 1234" {
		t.Fatalf("after the half-close the edge read %q", got)
	}
}

// TestRelayTCPMaxConns: past -max-conns a connection is closed unread and
// counted refused; a slot frees when a pipe ends.
func TestRelayTCPMaxConns(t *testing.T) {
	r, _, cancel, _ := tcpRelay(t, nil, "")
	defer cancel()
	r.mu.Lock()
	r.maxConns = 1
	r.mu.Unlock()
	a, err := net.Dial("tcp", r.listen)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return r.conns.Load() == 1 })
	b, err := net.Dial("tcp", r.listen)
	if err != nil {
		t.Fatal(err)
	}
	_ = b.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := b.Read(make([]byte, 1)); err == nil {
		t.Error("a connection past -max-conns stayed open")
	}
	waitFor(t, func() bool { return r.refused.Load() == 1 })
	_ = a.Close()
	waitFor(t, func() bool { r.mu.Lock(); defer r.mu.Unlock(); return r.edges == 0 })
	c, err := net.Dial("tcp", r.listen)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	waitFor(t, func() bool { return r.conns.Load() == 2 })
}

// TestRelayTCPShutdownClosesLive: shutdown closes a live connection, the
// serve returns, and nothing stays tracked.
func TestRelayTCPShutdownClosesLive(t *testing.T) {
	r, _, cancel, errc := tcpRelay(t, nil, "")
	c, err := net.Dial("tcp", r.listen)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	waitFor(t, func() bool { return r.conns.Load() == 1 })
	cancel()
	_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
	for {
		if _, err := c.Read(make([]byte, 64)); err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				t.Fatal("the live connection was not closed at shutdown")
			}
			break
		}
	}
	select {
	case err := <-errc:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.live) != 0 || r.edges != 0 {
		t.Errorf("still tracked: %d conns, %d edges", len(r.live), r.edges)
	}
}

// TestRelayTCPShutdownWaitsForAccept holds a just-accepted connection
// before track while shutdown starts: serve must wait for the accept loop,
// so the connection is closed and nothing stays tracked.
func TestRelayTCPShutdownWaitsForAccept(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	r, _, cancel, errc := tcpRelay(t, nil, "", func(r *relay) {
		r.afterAccept = func() { close(entered); <-release }
	})
	c, err := net.Dial("tcp", r.listen)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	<-entered
	cancel()
	select {
	case <-errc:
		t.Fatal("serve returned while the accept loop still held a connection")
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-errc:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return")
	}
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := c.Read(make([]byte, 64)); err != nil {
		if ne, ok := err.(net.Error); ok && ne.Timeout() {
			t.Fatal("the late connection was left open after shutdown")
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.live) != 0 || r.edges != 0 {
		t.Errorf("still tracked: %d conns, %d edges", len(r.live), r.edges)
	}
}

// TestRelayTCPShutdownDuringDial finishes the dial to -forward only after
// closeLive ran: the new connection must be closed at once, never tracked
// or relayed.
func TestRelayTCPShutdownDuringDial(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	r, _, cancel, errc := tcpRelay(t, nil, "", func(r *relay) {
		r.afterDial = func() { close(entered); <-release }
	})
	c, err := net.Dial("tcp", r.listen)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	<-entered
	cancel()
	waitFor(t, func() bool { r.mu.Lock(); defer r.mu.Unlock(); return r.closing })
	close(release)
	select {
	case err := <-errc:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return")
	}
	if n := r.conns.Load(); n != 0 {
		t.Errorf("relayed %d connections after shutdown began", n)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.live) != 0 || r.edges != 0 {
		t.Errorf("still tracked: %d conns, %d edges", len(r.live), r.edges)
	}
}

// TestTrackAfterCloseLive: once shutdown began nothing more is tracked.
func TestTrackAfterCloseLive(t *testing.T) {
	r := &relay{maxConns: 64}
	r.closeLive()
	a, b := net.Pipe()
	defer func() { _ = a.Close(); _ = b.Close() }()
	if r.track(a) {
		t.Fatal("tracked a connection after closeLive")
	}
}

func waitFor(t *testing.T, ok func() bool) {
	t.Helper()
	for i := 0; i < 200; i++ {
		if ok() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition not met")
}

// fakeIdle is an injectable clock and tick source for -idle. check hands the
// watchdog one tick and returns once it was handled (an ack from the
// idleChecked hook) or the watchdog has exited (its ticker cancel ran): no
// timing-based waits.
type fakeIdle struct {
	mu   sync.Mutex
	t    time.Time
	tick chan time.Time
	ack  chan struct{}
	gone chan struct{}
	once sync.Once
}

func newFakeIdle() *fakeIdle {
	return &fakeIdle{t: time.Unix(1_000_000, 0), tick: make(chan time.Time),
		ack: make(chan struct{}), gone: make(chan struct{})}
}

// install wires f into r with -idle d (one watched connection per test).
func (f *fakeIdle) install(r *relay, d time.Duration) {
	r.idle = d
	r.now = func() time.Time { f.mu.Lock(); defer f.mu.Unlock(); return f.t }
	r.idleTicks = func(time.Duration) (<-chan time.Time, func()) {
		return f.tick, func() { f.once.Do(func() { close(f.gone) }) }
	}
	r.idleChecked = func() { f.ack <- struct{}{} }
}

func idleRelay(t *testing.T, idle time.Duration) (*relay, *tcpSink, *fakeIdle, context.CancelFunc, chan error) {
	t.Helper()
	f := newFakeIdle()
	r, sink, cancel, errc := tcpRelay(t, nil, "", func(r *relay) { f.install(r, idle) })
	return r, sink, f, cancel, errc
}

func (f *fakeIdle) advance(d time.Duration) { f.mu.Lock(); f.t = f.t.Add(d); f.mu.Unlock() }

// check delivers one tick and waits until the watchdog handled it, or
// returns at once if the watchdog has already exited.
func (f *fakeIdle) check() {
	select {
	case f.tick <- time.Time{}:
		<-f.ack
	case <-f.gone:
	}
}

// TestRelayTCPIdle: a connection quiet both ways for -idle is closed, the
// bytes it sent before are counted and forwarded, the receiver sees an EOF,
// and the slot frees.
func TestRelayTCPIdle(t *testing.T) {
	r, sink, f, cancel, errc := idleRelay(t, time.Minute)
	// Into the first aligned period, so the shutdown flush emits a record.
	time.Sleep(time.Until(time.Now().Truncate(time.Second).Add(time.Second + 50*time.Millisecond)))
	c, err := net.Dial("tcp", r.listen)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	if _, err := c.Write(make([]byte, 1000)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return r.forwarded.Load() >= 1 })
	f.advance(time.Minute - time.Nanosecond)
	f.check()
	if r.idleClosed.Load() != 0 {
		t.Fatal("closed before -idle passed")
	}
	f.advance(time.Nanosecond)
	f.check()
	select {
	case n := <-sink.got:
		if n != 1000 {
			t.Fatalf("receiver got %d bytes, want 1000", n)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the idle connection was not closed toward the receiver")
	}
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadAll(c); err != nil {
		t.Fatalf("edge side not closed: %v", err)
	}
	waitFor(t, func() bool { r.mu.Lock(); defer r.mu.Unlock(); return r.edges == 0 && len(r.live) == 0 })
	if r.idleClosed.Load() != 1 {
		t.Errorf("idle closed %d", r.idleClosed.Load())
	}
	cancel()
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	r.ctr.Flush()
	recs, _ := r.ctr.Records(0, 1000, "")
	if len(recs) == 0 || recs[len(recs)-1].BytesTotal != 1000 {
		t.Errorf("counted %+v, want 1000 bytes", recs)
	}
}

// TestRelayTCPIdleActivity: a byte from the edge restarts the -idle wait
// (the receiver never answers, so only the edge's bytes count as activity).
func TestRelayTCPIdleActivity(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	got := make(chan int, 1)
	go func() {
		c, err := l.Accept()
		if err != nil {
			return
		}
		defer func() { _ = c.Close() }()
		n, _ := io.Copy(io.Discard, c)
		got <- int(n)
	}()
	f := newFakeIdle()
	r, _, cancel, _ := tcpRelay(t, nil, l.Addr().String(), func(r *relay) { f.install(r, time.Minute) })
	defer cancel()
	c, err := net.Dial("tcp", r.listen)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	waitFor(t, func() bool { return r.conns.Load() == 1 })
	f.advance(50 * time.Second)
	if _, err := c.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return r.forwarded.Load() == 1 })
	f.advance(50 * time.Second)
	f.check()
	if r.idleClosed.Load() != 0 {
		t.Fatal("closed although bytes moved within -idle")
	}
	f.advance(10 * time.Second)
	f.check()
	waitFor(t, func() bool { return r.idleClosed.Load() == 1 })
	select {
	case n := <-got:
		if n != 1 {
			t.Fatalf("receiver got %d bytes", n)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("receiver not closed")
	}
}

// TestRelayTCPIdleReply: bytes from the receiver alone keep a connection.
func TestRelayTCPIdleReply(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	speak := make(chan struct{})
	go func() {
		c, err := l.Accept()
		if err != nil {
			return
		}
		defer func() { _ = c.Close() }()
		<-speak
		_, _ = c.Write([]byte("hi"))
		_, _ = io.Copy(io.Discard, c)
	}()
	f := newFakeIdle()
	r, _, cancel, _ := tcpRelay(t, nil, l.Addr().String(), func(r *relay) { f.install(r, time.Minute) })
	defer cancel()
	c, err := net.Dial("tcp", r.listen)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	waitFor(t, func() bool { return r.conns.Load() == 1 })
	f.advance(50 * time.Second)
	close(speak)
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.ReadFull(c, make([]byte, 2)); err != nil {
		t.Fatal(err)
	}
	f.advance(50 * time.Second)
	f.check()
	if r.idleClosed.Load() != 0 {
		t.Fatal("closed although the receiver sent within -idle")
	}
}

// TestRelayTCPIdleShutdown: shutdown with a watched connection open returns
// and leaves nothing tracked (the watchdog ends with its pipe).
func TestRelayTCPIdleShutdown(t *testing.T) {
	r, _, _, cancel, errc := idleRelay(t, time.Minute)
	c, err := net.Dial("tcp", r.listen)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	waitFor(t, func() bool { return r.conns.Load() == 1 })
	cancel()
	select {
	case err := <-errc:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return")
	}
	if len(r.live) != 0 || r.edges != 0 || r.idleClosed.Load() != 0 {
		t.Errorf("live %d edges %d idle %d", len(r.live), r.edges, r.idleClosed.Load())
	}
}

func TestFlagsIdle(t *testing.T) {
	base := []string{"-proto", "tcp", "-listen", "127.0.0.1:1", "-forward", "127.0.0.1:2", "-consumer", "c", "-edge", "e", "-interval", "5s"}
	if r, err := parse(base); err != nil || r.idle != 0 {
		t.Fatalf("default -idle %v %v", r, err)
	}
	if r, err := parse(append(base, "-idle", "90s")); err != nil || r.idle != 90*time.Second {
		t.Fatalf("-idle 90s: %v %v", r, err)
	}
	if _, err := parse(append(base, "-idle", "-1s")); err == nil {
		t.Error("accepted a negative -idle")
	}
}
