// Command bflow-agent is bound mode's verify-only edge agent
// (docs/protocol.md "Bound mode"): it reads its own meter adapter, follows
// each of its channels through the payee key holder's tee (every record
// signed by the payer or the pinned payee), verifies envelopes, leg
// descriptors, key windows and commitments with public keys only, reconciles
// the two signed METER_SUMMARY streams itself, and exposes its gate as the
// funded-state feed (GET /v1/funded, GET /v1/funded?payer=<key>, and a file).
// It holds no private key and has no flag to load one.
//
//	bflow-agent -payee-key <33-byte hex> -channel <id> [-channel <id> ...] \
//	    -tee 127.0.0.1:9601 -http 127.0.0.1:9602 -meter usagerecord:records.jsonl
//
// -channel repeats: one process follows every channel that pays this edge
// (one per channel consumer) and serves them all in one feed, so an edge
// keeps one feed URL. Each channel has its own verifier, gate and meter
// adapter (the adapter keeps only its own channel's records). The feed is
// held until every channel has settled once: read the tee to its end, or
// found unknown to the tee (listed nowhere, so the edge refuses it, and
// asked again every tick), or found with records missing from the tee (held throttled). A
// channel whose meter cannot be built is held throttled. Channels are
// followed one after another each tick, each bounded by -follow-timeout.
//
// Fail functional: a tee it cannot read changes nothing at once; the gate
// holds its last state for the contract's stale_windows credit windows (one
// for contract v3), then throttles a funded payer,
// and never drops on an outage alone. Its listener is loopback only. The
// tee is loopback over plain http, or any host over https (TLS 1.3, the
// server verified against BFLOW_PAYEE_TEE_CA, the agent authenticated by a
// client certificate, BFLOW_PAYEE_TEE_CERT and BFLOW_PAYEE_TEE_KEY, and/or a
// bearer token, BFLOW_PAYEE_TEE_TOKEN). With -header-source the header
// source for the refund window is a real chain's (a header daemon, or a
// service whose headers are checked for their work) in place of the lab
// chain's.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"time"

	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"

	"github.com/lightwebinc/bcommon/sigbackend"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/realchain"
	"github.com/lightwebinc/bflow/internal/station"
)

func main() { os.Exit(run(os.Args[1:])) }

func run(args []string) int {
	fs := flag.NewFlagSet("bflow-agent", flag.ExitOnError)
	payeeKey := fs.String("payee-key", "", "the operator's payee identity key, 33-byte compressed hex (pinned; strict gate)")
	var channelIDs station.Strings
	fs.Var(&channelIDs, "channel", "channel id, 64 hex (repeatable: one per channel consumer on this edge)")
	teeAddr := fs.String("tee", "127.0.0.1:9601", "the payee's tee: a loopback host:port (plain http), or an https://host[:port][/prefix] URL to any host (TLS 1.3; client certificate or token from BFLOW_PAYEE_TEE_CERT, BFLOW_PAYEE_TEE_KEY, BFLOW_PAYEE_TEE_CA, BFLOW_PAYEE_TEE_TOKEN)")
	chainAddr := fs.String("chain", "", "header source for the refund window (a local test chain, loopback; optional). Not with -header-source")
	httpAddr := fs.String("http", "127.0.0.1:9602", "funded-state feed (loopback)")
	feedFile := fs.String("feed-file", "", "also write the funded-state feed atomically to this file every tick")
	meterSpec := fs.String("meter", "", "REQUIRED meter adapter (none: no meter, nothing owed is verified): usagerecord:<file>[:<edge>] | usage-tee:<url>[:<edge>] | bgw-tap:<url> | flow5-tap:<url> | flow5:<link>:<seed>[:<scale_bp>]")
	var schedules station.Strings
	fs.Var(&schedules, "schedule", "rate schedule file (repeatable; default: the example schedule)")
	tick := fs.Duration("tick", time.Second, "follow interval")
	followTimeout := fs.Duration("follow-timeout", 5*time.Second, "bound on one channel's tee read and meter poll per tick, so a slow one cannot stall the others")
	staleAfter := fs.Duration("stale-after", 0, "tee silence before the gate holds (default: one period)")
	backend := fs.String("sig-backend", "", "native or go (default: native when compiled in)")
	throttleBps := fs.Uint64("throttle-bps", 8_333, "the feed's throttle, bytes per second (an example default)")
	escalations := fs.String("escalations", "", "append escalation records (the durable-path seam) to this file")
	closedGrace := fs.Duration("closed-grace", enforce.DefaultClosedGrace, "how long a closed channel stays listed in the feed (0: the default)")
	var real realchain.Flags
	real.Register(fs, false, false)
	_ = fs.Parse(args)
	if err := checkMeter(*meterSpec); err != nil {
		fmt.Fprintln(os.Stderr, "bflow-agent:", err)
		return 2
	}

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
	chs, err := parseChannels(channelIDs)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bflow-agent: -channel:", err)
		return 2
	}
	sch, err := station.LoadSchedules(schedules)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bflow-agent:", err)
		return 2
	}
	tee, err := station.PayeeTeeClient(*teeAddr, os.Getenv)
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
		if w := hc.RegtestWarning(real.Regtest); w != "" {
			fmt.Fprintln(os.Stderr, "bflow-agent:", w)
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
	esc := &enforce.RecordEscalator{Path: *escalations}
	fws := make([]*follower, 0, len(chs))
	for _, ch := range chs {
		ag, err := station.NewAgent(station.AgentConfig{
			Payee: payee, Channel: ch, Schedules: sch, Tee: tee, Board: board, Tracker: tracker,
			Escalator: esc, StaleAfter: *staleAfter, Metered: *meterSpec != "none",
			Log: func(e station.Event) { fmt.Fprintf(os.Stderr, "%s agent %.8s %-20s %s\n", e.At, ch, e.Kind, e.Detail) },
		})
		if err != nil {
			fmt.Fprintln(os.Stderr, "bflow-agent:", err)
			return 2
		}
		fws = append(fws, &follower{ch: ch, ag: ag})
	}
	ln, err := labchain.Listen(*httpAddr)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bflow-agent:", err)
		return 1
	}
	srv := &http.Server{Handler: board.Handler(), ReadHeaderTimeout: 5 * time.Second}
	defer srv.Close()
	go func() { _ = srv.Serve(ln) }()
	fmt.Fprintf(os.Stderr, "bflow-agent: %d channel(s) %s, pinned payee %s, feed http://%s/v1/funded, signature backend %s (no private key held)\n",
		len(chs), channelIDs.String(), keys.PubKeyHex(payee), ln.Addr(), sigbackend.Name())
	ready := false
	t := time.NewTicker(*tick)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return 0
		case <-t.C:
		}
		all := true
		for _, f := range fws {
			f.step(ctx, *followTimeout, *meterSpec)
			all = all && f.ag.Settled()
		}
		// Ready once every channel has settled: read the tee to its end, or
		// found unknown to it (listed nowhere: refused), or found missing
		// records (ErrTeeGap: its gate, if any, held). A partial feed would refuse the channels
		// still loading; a tee that is down keeps the feed held.
		if all && !ready {
			ready = true
			board.Ready()
		}
		if *feedFile != "" && ready {
			if err := board.WriteFile(*feedFile); err != nil {
				fmt.Fprintln(os.Stderr, "bflow-agent: feed file:", err)
			}
		}
	}
}

// checkMeter refuses an agent started without -meter: with no meter it
// verifies nothing owed, so a gated channel would read funded for free.
// -meter none stays possible, but only when asked for.
func checkMeter(spec string) error {
	if spec == "" {
		return errors.New("-meter is required (an adapter, or none to verify nothing owed)")
	}
	if spec == "none" {
		fmt.Fprintln(os.Stderr, "bflow-agent: WARNING -meter none: nothing owed is verified; do not gate delivery on this feed")
	}
	return nil
}

// maxChannels bounds the channels one agent follows.
const maxChannels = 256

// follower is one channel's verifier and its own meter adapter.
type follower struct {
	ch       keys.ChannelID
	ag       *station.Agent
	am       *station.Poller
	teeErr   string // last tee error logged
	meterErr string // last meter error logged
}

// step follows one channel once, its tee reads bounded by timeout; its meter
// is polled on its own (station.Poller). A meter that cannot be
// built for the channel's contract holds that channel throttled (never
// funded: nothing owed could be verified) and is retried every tick; it
// does not stop the agent or touch the other channels. Errors are logged
// when they change.
func (f *follower) step(ctx context.Context, timeout time.Duration, spec string) {
	fctx, cancel := context.WithTimeout(ctx, timeout)
	err := f.ag.Follow(fctx)
	cancel()
	f.teeErr = logChange("tee", f.ch, f.teeErr, err)
	if f.am == nil && spec != "none" {
		if c := f.ag.Contract(); c != nil {
			am, err := station.MeterSpec(spec, c, time.Now)
			if err == nil && am == nil {
				err = errors.New("no meter adapter")
			}
			if err != nil {
				f.ag.SetHold(enforce.ReasonNoMeter)
				f.meterErr = logChange("meter (channel held throttled)", f.ch, f.meterErr, err)
				return
			}
			f.am = station.NewPoller(am)
			f.ag.SetHold("")
		}
	}
	if f.am == nil {
		return
	}
	err = f.am.FeedAgent(ctx, f.ag)
	// An alarm the adapter reports once and still holds (records of this
	// channel it cannot read): not "ok again" until it clears.
	if held := f.am.Held(); held != nil {
		err = held
	}
	if err != nil || f.meterErr != "" {
		f.meterErr = logChange("meter", f.ch, f.meterErr, err)
	}
}

// logChange logs err for channel ch when it differs from the last one
// logged, and returns what is now the last.
func logChange(what string, ch keys.ChannelID, last string, err error) string {
	cur := ""
	if err != nil {
		cur = err.Error()
	}
	if cur != last {
		if cur == "" {
			fmt.Fprintf(os.Stderr, "bflow-agent: %s %.8s: ok again\n", what, ch)
		} else {
			fmt.Fprintf(os.Stderr, "bflow-agent: %s %.8s: %s\n", what, ch, cur)
		}
	}
	return cur
}

// parseChannels parses the -channel values: at least one, each a channel
// id, no repeats, at most maxChannels.
func parseChannels(ids []string) ([]keys.ChannelID, error) {
	if len(ids) == 0 {
		return nil, fmt.Errorf("at least one channel id is required")
	}
	if len(ids) > maxChannels {
		return nil, fmt.Errorf("%d channels, at most %d", len(ids), maxChannels)
	}
	seen := map[keys.ChannelID]bool{}
	out := make([]keys.ChannelID, 0, len(ids))
	for _, id := range ids {
		ch, err := keys.ParseChannelID(id)
		if err != nil {
			return nil, err
		}
		if seen[ch] {
			return nil, fmt.Errorf("channel %s given twice", ch)
		}
		seen[ch] = true
		out = append(out, ch)
	}
	return out, nil
}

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
