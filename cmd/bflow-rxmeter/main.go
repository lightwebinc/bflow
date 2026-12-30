// Command bflow-rxmeter is a channel-mode consumer's receive counter as a
// relay: run it in front of the receiver, without changing the receiver's
// software. It listens on -listen, counts what arrives from an allowed source
// into an rxmeter Counter (bytes and packets, one aggregate: no txs, no
// classes), forwards it to -forward, and serves the usage tee on -tee for
// bflow-payer (-meter usage-tee:http://<tee>/v1/usage/tee:<edge>).
//
// -proto udp (default) relays datagrams: a packet is a datagram. -proto tcp
// accepts connections (at most -max-conns at once; -idle closes one quiet
// both ways that long) and relays each one to its
// own connection to -forward, as a byte stream in both directions, honouring a
// half-close either way. Only bytes from the edge toward the receiver are
// counted, and only bytes: a byte stream has no packets the contract would
// mean, so the tee declares "counts": ["bytes"] and bflow-payer refuses a
// contract that prices packets. -from applies to the connecting peer.
//
// It counts bytes and packets only. A contract that prices transactions or
// classes needs the counting done in the receiver's own software with the
// rxmeter library. The tee declares "counts": ["bytes","packets"], and
// bflow-payer stops before any commitment when the contract prices a
// dimension the counter does not count.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lightwebinc/bflow/rxmeter"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatalf("bflow-rxmeter: %v", err)
	}
}

// prefixes is a repeatable -from flag: addresses or prefixes.
type prefixes []netip.Prefix

func (p *prefixes) String() string {
	var s []string
	for _, x := range *p {
		s = append(s, x.String())
	}
	return strings.Join(s, ",")
}

func (p *prefixes) Set(v string) error {
	if a, err := netip.ParseAddr(v); err == nil {
		a = a.Unmap()
		*p = append(*p, netip.PrefixFrom(a, a.BitLen()))
		return nil
	}
	pf, err := netip.ParsePrefix(v)
	if err != nil {
		return fmt.Errorf("%q is not an address or prefix", v)
	}
	if pf.Addr().Is4In6() {
		if pf.Bits() < 96 {
			return fmt.Errorf("%q: a v4-mapped prefix shorter than /96", v)
		}
		pf = netip.PrefixFrom(pf.Addr().Unmap(), pf.Bits()-96)
	}
	*p = append(*p, pf.Masked())
	return nil
}

func (p prefixes) allows(a netip.Addr) bool {
	a = a.Unmap()
	for _, x := range p {
		if x.Contains(a) {
			return true
		}
	}
	return false
}

// relay is one bflow-rxmeter.
type relay struct {
	ctr                  *rxmeter.Counter
	listen, forward, tee string
	proto                string   // udp | tcp
	maxConns             int      // tcp: live edge connections at most
	from                 prefixes // empty: every source (loopback -listen only)
	interval, grace      time.Duration
	forwarded, dropped   atomic.Uint64
	forwardErrs          atomic.Uint64
	conns                atomic.Uint64                                  // tcp: connections relayed
	refused              atomic.Uint64                                  // tcp: connections refused at -max-conns
	idleClosed           atomic.Uint64                                  // tcp: connections closed after -idle with no bytes
	idle                 time.Duration                                  // tcp: close a connection quiet both ways this long (0: never)
	now                  func() time.Time                               // clock for -idle (tests); nil: time.Now
	idleTicks            func(time.Duration) (<-chan time.Time, func()) // -idle check ticks (tests); nil: a time.Ticker
	idleChecked          func()                                         // test hook: after each -idle tick is handled
	mu                   sync.Mutex
	live                 map[net.Conn]struct{} // tcp: open connections, both sides
	pipes                sync.WaitGroup
	edges                int           // tcp: live edge connections (under mu)
	closing              bool          // tcp: shutdown began, nothing more is tracked (under mu)
	afterAccept          func()        // test hook: after an admitted accept, before track
	afterDial            func()        // test hook: after the dial to -forward, before it is tracked
	ready                chan struct{} // closed once the tee serves (tests)
	// Bound sockets serve uses in place of -listen and -tee (tests: bound
	// on :0 and kept open, so no other test can take the port between).
	inLn  net.Listener
	inPC  net.PacketConn
	teeLn net.Listener
}

func run(args []string) error {
	r, err := parse(args)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	return r.serve(ctx)
}

// parse builds a relay from the command line.
func parse(args []string) (*relay, error) {
	fs := flag.NewFlagSet("bflow-rxmeter", flag.ContinueOnError)
	r := &relay{}
	fs.StringVar(&r.proto, "proto", "udp", "udp (datagram relay) or tcp (accept-and-forward byte relay)")
	fs.IntVar(&r.maxConns, "max-conns", 64, "tcp: live connections at most; more are closed unread (bflow_rxmeter_refused_total); see -idle")
	fs.DurationVar(&r.idle, "idle", 0, "tcp: close a connection with no bytes in either direction for this long, freeing its -max-conns slot (bytes already read are forwarded first; a write stalled that long, a peer not reading, counts as idle too; bflow_rxmeter_idle_closed_total); 0 = never")
	fs.StringVar(&r.listen, "listen", "", "address the edge delivers to (host:port)")
	fs.StringVar(&r.forward, "forward", "", "address of the real receiver (host:port)")
	fs.StringVar(&r.tee, "tee", "127.0.0.1:9710", "HTTP address of the usage tee and /metrics (loopback)")
	fs.Var(&r.from, "from", "source address or prefix whose datagrams are counted and forwarded (repeatable); required when -listen is not loopback; others are dropped (bflow_rxmeter_dropped_total on /metrics)")
	channel := fs.String("channel", "", "the consumer's contract channel_id (64 hex)")
	consumer := fs.String("consumer", "", "consumer id (the contract subject)")
	edge := fs.String("edge", "", "edge id")
	fs.DurationVar(&r.interval, "interval", 0, "contract interval_sec as a duration (e.g. 5s)")
	fs.DurationVar(&r.grace, "grace", 0, "how long the tee keeps serving after the shutdown flush, so the payer reads the final partial (default 2x -interval)")
	scaleBP := fs.Uint64("scale-bp", 10000, "testing only: scale counted bytes in basis points (10000 = exact), to reproduce a meter disagreement")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if r.listen == "" || r.forward == "" || *consumer == "" || *edge == "" {
		return nil, errors.New("-listen, -forward, -consumer and -edge are required")
	}
	if r.proto != "udp" && r.proto != "tcp" {
		return nil, fmt.Errorf("-proto %q: udp or tcp", r.proto)
	}
	if r.proto == "tcp" && r.maxConns < 1 {
		return nil, errors.New("-max-conns must be positive")
	}
	if r.idle < 0 {
		return nil, errors.New("-idle must not be negative")
	}
	if *scaleBP == 0 {
		return nil, errors.New("-scale-bp must be positive")
	}
	if r.grace == 0 {
		r.grace = 2 * r.interval
	}
	var err error
	counts := []string{rxmeter.CountBytes, rxmeter.CountPackets} // a datagram is a packet
	if r.proto == "tcp" {
		counts = []string{rxmeter.CountBytes} // a byte stream has no packets to count
	}
	r.ctr, err = rxmeter.New(rxmeter.Config{ConsumerID: *consumer, EdgeID: *edge, ChannelID: *channel,
		Interval: r.interval, ScaleBP: *scaleBP, Counts: counts})
	if err != nil {
		return nil, err
	}
	return r, nil
}

// loopbackHost reports whether hostport's host is a loopback address (an
// empty host, every address, is not).
func loopbackHost(hostport string) (bool, error) {
	h, _, err := net.SplitHostPort(hostport)
	if err != nil {
		return false, err
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback(), nil
}

// serve runs the relay and the tee until ctx ends, then flushes the counter
// (the open period as a final partial), keeps the tee serving for grace so
// the payer reads that partial, and shuts the tee down.
func (r *relay) serve(ctx context.Context) error {
	if lb, err := loopbackHost(r.tee); err != nil {
		return fmt.Errorf("-tee: %v", err)
	} else if !lb {
		return fmt.Errorf("-tee %s is not a loopback address", r.tee)
	}
	if lb, err := loopbackHost(r.listen); err != nil {
		return fmt.Errorf("-listen: %v", err)
	} else if !lb && len(r.from) == 0 {
		return fmt.Errorf("-listen %s is not loopback: -from is required (the edge's source addresses)", r.listen)
	}
	var in io.Closer
	var loop func(chan<- error)
	var inAddr, dstAddr string
	if r.proto == "tcp" {
		ln := r.inLn
		if ln == nil {
			var err error
			if ln, err = net.Listen("tcp", r.listen); err != nil {
				return err
			}
		}
		in, inAddr, dstAddr = ln, ln.Addr().String(), r.forward
		loop = func(done chan<- error) { r.acceptLoop(ln, done) }
	} else {
		pc := r.inPC
		if pc == nil {
			var err error
			if pc, err = net.ListenPacket("udp", r.listen); err != nil {
				return err
			}
		}
		dst, err := net.ResolveUDPAddr("udp", r.forward)
		if err != nil {
			_ = pc.Close()
			return err
		}
		out, err := net.DialUDP("udp", nil, dst)
		if err != nil {
			_ = pc.Close()
			return err
		}
		defer func() { _ = out.Close() }()
		in, inAddr, dstAddr = pc, pc.LocalAddr().String(), dst.String()
		loop = func(done chan<- error) { r.datagramLoop(pc, out, done) }
	}
	defer func() { _ = in.Close() }()
	tl := r.teeLn
	if tl == nil {
		var err error
		if tl, err = net.Listen("tcp", r.tee); err != nil {
			return err
		}
	}
	mux := http.NewServeMux()
	mux.Handle("/v1/usage/tee", r.ctr)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	mux.HandleFunc("/metrics", r.metrics)
	hs := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = hs.Serve(tl) }()
	if r.ready != nil {
		close(r.ready)
	}
	log.Printf("bflow-rxmeter: %s relay %s -> %s, from %s, tee http://%s/v1/usage/tee", r.proto, inAddr, dstAddr, r.fromString(), tl.Addr())

	go func() {
		tk := time.NewTicker(min(r.interval/4, time.Second))
		defer tk.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tk.C:
				r.ctr.Tick()
			}
		}
	}()
	done := make(chan error, 1)
	go loop(done)
	select {
	case <-ctx.Done():
		_ = in.Close()
		<-done // the accept loop has returned: no connection is tracked after closeLive
	case err := <-done:
		log.Printf("bflow-rxmeter: listen: %v", err)
	}
	_ = in.Close()
	// tcp: close every live connection and wait for its pipe, so nothing is
	// counted after the flush. closeLive also refuses any later registration.
	r.closeLive()
	r.pipes.Wait()
	r.ctr.Flush()
	log.Printf("bflow-rxmeter: flushed; the tee serves %s more (dropped %d from unlisted sources)", r.grace, r.dropped.Load())
	time.Sleep(r.grace)
	sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return hs.Shutdown(sctx)
}

// datagramLoop relays datagrams until the listener closes.
func (r *relay) datagramLoop(in net.PacketConn, out *net.UDPConn, done chan<- error) {
	buf := make([]byte, 65535)
	for {
		n, src, err := in.ReadFrom(buf)
		if err != nil {
			done <- err
			return
		}
		if !r.admit(src) {
			r.dropped.Add(1)
			continue
		}
		r.ctr.AddBytes(n, 1)
		if _, err := out.Write(buf[:n]); err != nil {
			r.forwardErrs.Add(1)
			continue
		}
		r.forwarded.Add(1)
	}
}

// acceptLoop accepts the edge's connections until the listener closes. A
// peer outside -from is closed at once, nothing read, and counted dropped; a
// connection past -max-conns is closed unread and counted refused.
func (r *relay) acceptLoop(ln net.Listener, done chan<- error) {
	for {
		c, err := ln.Accept()
		if err != nil {
			done <- err
			return
		}
		if !r.admit(c.RemoteAddr()) {
			r.dropped.Add(1)
			_ = c.Close()
			continue
		}
		if r.afterAccept != nil {
			r.afterAccept()
		}
		if !r.track(c) {
			r.refused.Add(1)
			_ = c.Close()
			continue
		}
		r.pipes.Add(1)
		go r.pipe(c)
	}
}

// track registers an accepted edge connection; false at -max-conns or once
// shutdown began (the caller closes it).
func (r *relay) track(c net.Conn) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.live == nil {
		r.live = map[net.Conn]struct{}{}
	}
	if r.closing || r.edges >= r.maxConns {
		return false
	}
	r.edges++
	r.live[c] = struct{}{}
	return true
}

// untrack forgets a connection; edge marks an accepted edge connection.
func (r *relay) untrack(c net.Conn, edge bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.live[c]; !ok {
		return
	}
	delete(r.live, c)
	if edge {
		r.edges--
	}
}

// closeLive closes every live connection, both sides, and refuses every
// later registration (shutdown).
func (r *relay) closeLive() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closing = true
	for c := range r.live {
		_ = c.Close()
	}
}

// pipe relays one accepted connection to its own connection to -forward.
// When the receiver cannot be reached the edge's connection is closed
// unread, so nothing is counted that was not received for forwarding. A
// half-close is honoured both ways: the edge's EOF becomes a CloseWrite
// toward the receiver, the receiver's EOF a CloseWrite toward the edge, and
// the pipe ends only when both directions are done.
func (r *relay) pipe(c net.Conn) {
	defer r.pipes.Done()
	defer func() {
		_ = c.Close()
		r.untrack(c, true)
	}()
	out, err := net.DialTimeout("tcp", r.forward, 5*time.Second)
	if err != nil {
		r.forwardErrs.Add(1)
		return
	}
	if r.afterDial != nil {
		r.afterDial()
	}
	r.mu.Lock()
	if r.closing { // shutdown began during the dial: close it, never tracked
		r.mu.Unlock()
		_ = out.Close()
		return
	}
	r.live[out] = struct{}{}
	r.mu.Unlock()
	defer func() {
		_ = out.Close()
		r.untrack(out, false)
	}()
	r.conns.Add(1)
	var from io.Reader = out // a bare *net.TCPConn keeps io.Copy's splice
	var act *activity
	if r.idle > 0 {
		act = &activity{}
		act.touch(r.clock())
		from = &touchReader{rd: out, act: act, now: r.clock}
		stop := make(chan struct{})
		watched := make(chan struct{})
		go func() { defer close(watched); r.watchIdle(c, out, act, stop) }()
		defer func() { close(stop); <-watched }() // runs before c and out close
	}
	back := make(chan struct{})
	go func() {
		defer close(back)
		_, _ = io.Copy(c, from) // the receiver's replies, uncounted
		if tc, ok := c.(*net.TCPConn); ok {
			_ = tc.CloseWrite()
		}
	}()
	buf := make([]byte, 64<<10)
	for {
		n, err := c.Read(buf)
		if n > 0 {
			if act != nil {
				act.touch(r.clock())
			}
			// Counted on receipt, before the forward, as a datagram is: these
			// bytes reached the consumer's host. A forward that then fails is
			// counted in forward errors and ends the pipe, so at most one read
			// is counted that the receiver did not take.
			r.ctr.AddBytes(n, 0)
			if _, werr := out.Write(buf[:n]); werr != nil {
				r.forwardErrs.Add(1)
				_ = c.Close()
				_ = out.Close()
				<-back
				return
			}
			r.forwarded.Add(1)
		}
		if err != nil {
			if tc, ok := out.(*net.TCPConn); ok {
				_ = tc.CloseWrite()
			}
			<-back // the receiver finishes its side
			return
		}
	}
}

// activity is the clock time of a connection's last byte, either way.
type activity struct{ last atomic.Int64 }

func (a *activity) touch(t time.Time) { a.last.Store(t.UnixNano()) }

// touchReader marks activity on every read that returns bytes.
type touchReader struct {
	rd  io.Reader
	act *activity
	now func() time.Time
}

func (t *touchReader) Read(p []byte) (int, error) {
	n, err := t.rd.Read(p)
	if n > 0 {
		t.act.touch(t.now())
	}
	return n, err
}

func (r *relay) clock() time.Time {
	if r.now != nil {
		return r.now()
	}
	return time.Now()
}

// watchIdle ends a pipe whose connection moved no bytes either way for
// -idle. It interrupts only the reads (a read deadline in the past): a read
// that already returned bytes is still counted and forwarded, then the pipe
// takes its ordinary EOF path (CloseWrite both ways). Writes get -idle more to
// drain, so a peer that also stopped reading cannot hold the pipe. It returns
// at the first idle close or when stop closes.
func (r *relay) watchIdle(c, out net.Conn, act *activity, stop <-chan struct{}) {
	var tc <-chan time.Time
	if r.idleTicks != nil {
		var cancel func()
		tc, cancel = r.idleTicks(r.idle)
		defer cancel()
	} else {
		tk := time.NewTicker(max(r.idle/4, 10*time.Millisecond))
		defer tk.Stop()
		tc = tk.C
	}
	for {
		select {
		case <-stop:
			return
		case <-tc:
			quiet := r.clock().UnixNano()-act.last.Load() >= int64(r.idle)
			if quiet {
				r.idleClosed.Add(1)
				past, drain := time.Unix(1, 0), time.Now().Add(r.idle)
				for _, x := range []net.Conn{c, out} {
					_ = x.SetReadDeadline(past)
					_ = x.SetWriteDeadline(drain)
				}
			}
			if r.idleChecked != nil {
				r.idleChecked()
			}
			if quiet {
				return
			}
		}
	}
}

// admit reports whether traffic from src is counted and forwarded.
func (r *relay) admit(src net.Addr) bool {
	if len(r.from) == 0 {
		return true
	}
	var ip net.IP
	switch a := src.(type) {
	case *net.UDPAddr:
		if a != nil {
			ip = a.IP
		}
	case *net.TCPAddr:
		if a != nil {
			ip = a.IP
		}
	}
	a, ok := netip.AddrFromSlice(ip)
	return ok && r.from.allows(a)
}

func (r *relay) fromString() string {
	if len(r.from) == 0 {
		return "any (loopback listen)"
	}
	return r.from.String()
}

// metrics serves the relay's counters in the Prometheus text format.
func (r *relay) metrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	for _, m := range []struct {
		name, help string
		v          uint64
	}{
		{"bflow_rxmeter_forwarded_total", "Datagrams (udp) or reads (tcp) counted and forwarded.", r.forwarded.Load()},
		{"bflow_rxmeter_dropped_total", "Datagrams (udp) or connections (tcp) from sources outside -from, dropped and not counted.", r.dropped.Load()},
		{"bflow_rxmeter_forward_errors_total", "Forwards that failed (udp: datagrams counted; tcp: dials or writes).", r.forwardErrs.Load()},
		{"bflow_rxmeter_connections_total", "Connections relayed (tcp).", r.conns.Load()},
		{"bflow_rxmeter_refused_total", "Connections closed unread at -max-conns (tcp).", r.refused.Load()},
		{"bflow_rxmeter_idle_closed_total", "Connections closed after -idle with no bytes either way (tcp).", r.idleClosed.Load()},
	} {
		_, _ = fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", m.name, m.help, m.name, m.name, m.v)
	}
}
