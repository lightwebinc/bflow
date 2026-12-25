// Command bflow-rxmeter is a channel-mode consumer's receive counter as a UDP
// relay: run it in front of the receiver, without changing the receiver's
// software. It listens on -listen, counts each datagram into an rxmeter
// Counter, forwards it to -forward, and serves the usage tee on -tee for
// bflow-payer (-meter usage-tee:http://<tee>/v1/usage/tee:<edge>).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/lightwebinc/bflow/rxmeter"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatalf("bflow-rxmeter: %v", err)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("bflow-rxmeter", flag.ContinueOnError)
	listen := fs.String("listen", "", "UDP address the edge delivers to (host:port)")
	forward := fs.String("forward", "", "UDP address of the real receiver (host:port)")
	tee := fs.String("tee", "127.0.0.1:9710", "HTTP address of the usage tee (loopback)")
	channel := fs.String("channel", "", "the consumer's contract channel_id (64 hex)")
	consumer := fs.String("consumer", "", "consumer id (the contract subject)")
	edge := fs.String("edge", "", "edge id")
	interval := fs.Duration("interval", 0, "contract interval_sec as a duration (e.g. 5s)")
	scaleBP := fs.Uint64("scale-bp", 10000, "LAB ONLY: scale counted bytes in basis points (10000 = exact), to reproduce a meter disagreement")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *listen == "" || *forward == "" || *consumer == "" || *edge == "" {
		return errors.New("-listen, -forward, -consumer and -edge are required")
	}
	if *scaleBP == 0 {
		return errors.New("-scale-bp must be positive")
	}
	ctr, err := rxmeter.New(rxmeter.Config{ConsumerID: *consumer, EdgeID: *edge, ChannelID: *channel,
		Interval: *interval, ScaleBP: *scaleBP})
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	return serve(ctx, ctr, *listen, *forward, *tee, *interval)
}

// serve runs the relay and the tee until ctx ends, then flushes the counter
// (the open period as a final partial) and shuts the tee down.
func serve(ctx context.Context, ctr *rxmeter.Counter, listen, forward, tee string, interval time.Duration) error {
	if h, _, err := net.SplitHostPort(tee); err != nil {
		return fmt.Errorf("-tee: %v", err)
	} else if ip := net.ParseIP(h); ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("-tee %s is not a loopback address", tee)
	}
	in, err := net.ListenPacket("udp", listen)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	dst, err := net.ResolveUDPAddr("udp", forward)
	if err != nil {
		return err
	}
	out, err := net.DialUDP("udp", nil, dst)
	if err != nil {
		return err
	}
	defer func() { _ = out.Close() }()
	tl, err := net.Listen("tcp", tee)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.Handle("/v1/usage/tee", ctr)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	hs := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = hs.Serve(tl) }()
	log.Printf("bflow-rxmeter: relay %s -> %s, tee http://%s/v1/usage/tee", in.LocalAddr(), dst, tl.Addr())

	go func() {
		tk := time.NewTicker(min(interval/4, time.Second))
		defer tk.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tk.C:
				ctr.Tick()
			}
		}
	}()
	done := make(chan error, 1)
	go func() {
		buf := make([]byte, 65535)
		for {
			n, _, err := in.ReadFrom(buf)
			if err != nil {
				done <- err
				return
			}
			ctr.Add(n, 1, 1)
			if _, err := out.Write(buf[:n]); err != nil {
				log.Printf("bflow-rxmeter: forward: %v", err)
			}
		}
	}()
	select {
	case <-ctx.Done():
	case err := <-done:
		log.Printf("bflow-rxmeter: listen: %v", err)
	}
	_ = in.Close()
	ctr.Flush()
	log.Printf("bflow-rxmeter: flushed")
	sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return hs.Shutdown(sctx)
}
