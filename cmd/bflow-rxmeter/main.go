// Command bflow-rxmeter is a channel-mode consumer's receive counter as a UDP
// relay: run it in front of the receiver, without changing the receiver's
// software. It listens on -listen, counts each datagram from an allowed
// source into an rxmeter Counter (bytes and packets, one aggregate: no txs,
// no classes), forwards it to -forward, and serves the usage tee on -tee for
// bflow-payer (-meter usage-tee:http://<tee>/v1/usage/tee:<edge>).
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
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"strings"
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
	from                 prefixes // empty: every source (loopback -listen only)
	interval, grace      time.Duration
	forwarded, dropped   atomic.Uint64
	forwardErrs          atomic.Uint64
	ready                chan struct{} // closed once the tee serves (tests)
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
	fs.StringVar(&r.listen, "listen", "", "UDP address the edge delivers to (host:port)")
	fs.StringVar(&r.forward, "forward", "", "UDP address of the real receiver (host:port)")
	fs.StringVar(&r.tee, "tee", "127.0.0.1:9710", "HTTP address of the usage tee and /metrics (loopback)")
	fs.Var(&r.from, "from", "source address or prefix whose datagrams are counted and forwarded (repeatable); required when -listen is not loopback; others are dropped (bflow_rxmeter_dropped_total on /metrics)")
	channel := fs.String("channel", "", "the consumer's contract channel_id (64 hex)")
	consumer := fs.String("consumer", "", "consumer id (the contract subject)")
	edge := fs.String("edge", "", "edge id")
	fs.DurationVar(&r.interval, "interval", 0, "contract interval_sec as a duration (e.g. 5s)")
	fs.DurationVar(&r.grace, "grace", 0, "how long the tee keeps serving after the shutdown flush, so the payer reads the final partial (default 2x -interval)")
	scaleBP := fs.Uint64("scale-bp", 10000, "LAB ONLY: scale counted bytes in basis points (10000 = exact), to reproduce a meter disagreement")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if r.listen == "" || r.forward == "" || *consumer == "" || *edge == "" {
		return nil, errors.New("-listen, -forward, -consumer and -edge are required")
	}
	if *scaleBP == 0 {
		return nil, errors.New("-scale-bp must be positive")
	}
	if r.grace == 0 {
		r.grace = 2 * r.interval
	}
	var err error
	r.ctr, err = rxmeter.New(rxmeter.Config{ConsumerID: *consumer, EdgeID: *edge, ChannelID: *channel,
		Interval: r.interval, ScaleBP: *scaleBP, Counts: []string{rxmeter.CountBytes, rxmeter.CountPackets}})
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
	in, err := net.ListenPacket("udp", r.listen)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	dst, err := net.ResolveUDPAddr("udp", r.forward)
	if err != nil {
		return err
	}
	out, err := net.DialUDP("udp", nil, dst)
	if err != nil {
		return err
	}
	defer func() { _ = out.Close() }()
	tl, err := net.Listen("tcp", r.tee)
	if err != nil {
		return err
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
	log.Printf("bflow-rxmeter: relay %s -> %s, from %s, tee http://%s/v1/usage/tee", in.LocalAddr(), dst, r.fromString(), tl.Addr())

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
	go func() {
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
	}()
	select {
	case <-ctx.Done():
	case err := <-done:
		log.Printf("bflow-rxmeter: listen: %v", err)
	}
	_ = in.Close()
	r.ctr.Flush()
	log.Printf("bflow-rxmeter: flushed; the tee serves %s more (dropped %d from unlisted sources)", r.grace, r.dropped.Load())
	time.Sleep(r.grace)
	sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return hs.Shutdown(sctx)
}

// admit reports whether a datagram from src is counted and forwarded.
func (r *relay) admit(src net.Addr) bool {
	if len(r.from) == 0 {
		return true
	}
	ua, ok := src.(*net.UDPAddr)
	if !ok || ua == nil {
		return false
	}
	a, ok := netip.AddrFromSlice(ua.IP)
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
		{"bflow_rxmeter_forwarded_total", "Datagrams counted and forwarded.", r.forwarded.Load()},
		{"bflow_rxmeter_dropped_total", "Datagrams from sources outside -from, dropped and not counted.", r.dropped.Load()},
		{"bflow_rxmeter_forward_errors_total", "Datagrams counted whose forward failed.", r.forwardErrs.Load()},
	} {
		_, _ = fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", m.name, m.help, m.name, m.name, m.v)
	}
}
