// Command bflow-agent is bound mode's verify-only edge agent (DESIGN "Bound
// mode", bflow design 3.8, 3.14): it reads its own meter adapter, follows
// the channel through the payee key holder's tee (every record signed by the
// payer or the pinned payee), verifies envelopes, leg descriptors, key
// windows and commitments with public keys only, reconciles the two signed
// METER_SUMMARY streams itself, and exposes its gate as the funded-state
// feed (GET /v1/funded, GET /v1/funded?payer=<key>, and a file). It holds no
// private key and has no flag to load one.
//
//	bflow-agent -payee-key <33-byte hex> -channel <id> -tee 127.0.0.1:9601 \
//	    -http 127.0.0.1:9602 -meter usagerecord:records.jsonl
//
// Fail functional: a tee it cannot read changes nothing at once; the gate
// holds its last state for the contract's stale_windows credit windows (one
// for contract v3), then throttles a funded payer,
// and never drops on an outage alone. Its listener and the tee are loopback
// only. With -header-source the header source for the refund window is a
// real chain's (a header daemon, or a service whose headers are checked for
// their work) in place of the lab chain's.
package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"time"

	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"

	"github.com/lightwebinc/bcommon/sigbackend"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/realchain"
	"github.com/lightwebinc/bflow/internal/station"
)

func main() { os.Exit(run(os.Args[1:])) }

func run(args []string) int {
	fs := flag.NewFlagSet("bflow-agent", flag.ExitOnError)
	payeeKey := fs.String("payee-key", "", "the operator's payee identity key, 33-byte compressed hex (pinned; strict gate)")
	channelID := fs.String("channel", "", "channel id, 64 hex")
	teeAddr := fs.String("tee", "127.0.0.1:9601", "the payee's tee (loopback)")
	chainAddr := fs.String("chain", "", "header source for the refund window (lab chain, loopback; optional). Not with -header-source")
	httpAddr := fs.String("http", "127.0.0.1:9602", "funded-state feed (loopback)")
	feedFile := fs.String("feed-file", "", "also write the funded-state feed atomically to this file every tick")
	meterSpec := fs.String("meter", "none", "meter adapter: usagerecord:<file>[:<edge>] | usage-tee:<url>[:<edge>] | bgw-tap:<url> | flow5-tap:<url> | flow5:<link>:<seed>[:<scale_bp>]")
	var schedules station.Strings
	fs.Var(&schedules, "schedule", "rate schedule file (repeatable; default: the labeled example)")
	tick := fs.Duration("tick", time.Second, "follow interval")
	staleAfter := fs.Duration("stale-after", 0, "tee silence before the gate holds (default: one period)")
	backend := fs.String("sig-backend", "", "native or go (default: native when compiled in)")
	throttleBps := fs.Uint64("throttle-bps", 8_333, "LABELED EXAMPLE: the feed's throttle bytes per second")
	escalations := fs.String("escalations", "", "append escalation records (the durable-path seam) to this file")
	closedGrace := fs.Duration("closed-grace", enforce.DefaultClosedGrace, "LABELED EXAMPLE: how long a closed channel stays listed in the feed (0: the default)")
	var real realchain.Flags
	real.Register(fs, false, false)
	_ = fs.Parse(args)

	if err := install(*backend); err != nil {
		fmt.Fprintln(os.Stderr, "bflow-agent:", err)
		return 2
	}
	if err := real.Check(fs, false, false, ""); err != nil {
		fmt.Fprintln(os.Stderr, "bflow-agent:", err)
		return 2
	}
	payee, err := keys.ParsePubKeyHex(*payeeKey)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bflow-agent: -payee-key:", err)
		return 2
	}
	ch, err := keys.ParseChannelID(*channelID)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bflow-agent: -channel:", err)
		return 2
	}
	sch, err := station.LoadSchedules(schedules)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bflow-agent:", err)
		return 2
	}
	tee, err := station.NewTeeClient(*teeAddr)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bflow-agent:", err)
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	var tracker chaintracker.ChainTracker
	if real.Real() {
		hc, err := realchain.OpenHeaders(ctx, real.HeaderSource, real.Regtest)
		if err != nil {
			fmt.Fprintln(os.Stderr, "bflow-agent:", err)
			return 2
		}
		tracker = hc
	} else if *chainAddr != "" {
		cl, err := labchain.NewClient(*chainAddr)
		if err != nil {
			fmt.Fprintln(os.Stderr, "bflow-agent:", err)
			return 2
		}
		tracker = cl
	}
	board := enforce.NewBoard(enforce.Throttle{BytesPerSecond: *throttleBps, PacketsPerSecond: 10}, nil)
	board.SetClosedGrace(*closedGrace)
	// No feed until the agent has read the payee's tee to its end: an empty
	// feed would read as every channel unfunded.
	board.Hold()
	ag, err := station.NewAgent(station.AgentConfig{
		Payee: payee, Channel: ch, Schedules: sch, Tee: tee, Board: board, Tracker: tracker,
		Escalator: &enforce.RecordEscalator{Path: *escalations}, StaleAfter: *staleAfter,
		Log: func(e station.Event) { fmt.Fprintf(os.Stderr, "%s agent %.8s %-20s %s\n", e.At, ch, e.Kind, e.Detail) },
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "bflow-agent:", err)
		return 2
	}
	ln, err := labchain.Listen(*httpAddr)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bflow-agent:", err)
		return 1
	}
	srv := &http.Server{Handler: board.Handler(), ReadHeaderTimeout: 5 * time.Second}
	defer srv.Close()
	go func() { _ = srv.Serve(ln) }()
	fmt.Fprintf(os.Stderr, "bflow-agent: channel %s, pinned payee %s, feed http://%s/v1/funded, signature backend %s (no private key held)\n",
		ch, keys.PubKeyHex(payee), ln.Addr(), sigbackend.Name())
	var am meter.Adapter
	t := time.NewTicker(*tick)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return 0
		case <-t.C:
		}
		if err := ag.Follow(ctx); err != nil {
			fmt.Fprintln(os.Stderr, "bflow-agent: tee:", err)
		}
		if ag.CaughtUp() {
			board.Ready()
		}
		if am == nil && *meterSpec != "none" {
			if c := agentContract(ag); c != nil {
				if am, err = station.MeterSpec(*meterSpec, c, time.Now); err != nil {
					fmt.Fprintln(os.Stderr, "bflow-agent: meter:", err)
					return 2
				}
			}
		}
		if _, err := station.Feed(ctx, am, ag.Ingest); err != nil {
			fmt.Fprintln(os.Stderr, "bflow-agent: meter:", err)
		}
		if *feedFile != "" && ag.CaughtUp() {
			if err := board.WriteFile(*feedFile); err != nil {
				fmt.Fprintln(os.Stderr, "bflow-agent: feed file:", err)
			}
		}
	}
}

// agentContract is the contract the agent follows, once the tee has shown
// it.
func agentContract(ag *station.Agent) *contract.Contract { return ag.Contract() }

func install(name string) error {
	if name == "" {
		sigbackend.InstallBest()
		return nil
	}
	b, err := sigbackend.Parse(name)
	if err != nil {
		return err
	}
	return sigbackend.Install(b)
}
