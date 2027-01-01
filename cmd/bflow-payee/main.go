// Command bflow-payee runs a payee: the payment lane listener, one station
// per channel (contract acceptance, refund counter-signing, funding checks,
// commitment verification, reconciliation, the gate, jittered settlement
// triggers, completion and broadcast), the funded-state feed and the tee a
// verify-only agent follows.
//
// In bound mode this is the operator's channel service and key holder: the
// claim and treasury stand-in, labeled as such. In sovereign mode it is a
// station's payee half. State is one JSON file per channel under -state-dir,
// written atomically after every step and message and resumed on restart.
//
//	bflow-payee -lab-key payee -chain 127.0.0.1:18332 -listen 127.0.0.1:9600 \
//	    -http 127.0.0.1:9601 -state-dir /var/lib/bflow/payee -meter usagerecord:records.jsonl
//
// Every listener binds to loopback only. By default the chain is the
// local test chain (bflow-sim chain). With -header-source the payee runs
// on a real chain instead: it submits settlements through a broadcaster with
// the ARC interface (-settle), reads transactions and proofs from a chain
// view (-chain-view), and checks funding against the header source:
//
//	bflow-payee -key-file payee.key -state-dir /var/lib/bflow/payee \
//	    -header-source http://127.0.0.1:8090 -settle arcade:http://192.0.2.10:8080 \
//	    -chain-view asset:http://192.0.2.11:8090
//
// Prepaid credit the payee could not return when it settled is owed back
// and returned later, from the channel's tokens and the payee's
// credit change, and from a wallet for what they do not cover: on the lab
// chain the lab faucet, on a real chain the BRC-100 wallet named by -wallet
// (optional; without it such a return waits, logged, and the audit reports
// the credit still owed).
//
// With -subject-owners the payee refuses a proposal that names a subject its
// payer does not own (subject_not_owned), as the operator's owners document
// lists them; SIGHUP reloads it.
package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/lightwebinc/bcommon/sigbackend"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/lane"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/realchain"
	"github.com/lightwebinc/bflow/internal/station"
)

func main() { os.Exit(run(context.Background(), os.Args[1:])) }

func run(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("bflow-payee", flag.ExitOnError)
	keyFile := fs.String("key-file", "", "identity private key, 32 bytes as hex")
	labKey := fs.String("lab-key", "", "test chain only: a fixed test identity, by label")
	chainAddr := fs.String("chain", "127.0.0.1:18332", "local test chain API (loopback). Not with -header-source")
	listen := fs.String("listen", "127.0.0.1:9600", "payment lane (loopback)")
	session := fs.String("session", lane.SessionBRC103, "payment lane session: brc103 (BRC-103 mutual authentication, the peer key must be the contract's counterparty) or plain")
	httpAddr := fs.String("http", "127.0.0.1:9601", "funded-state feed and tee, GET /v1/funded, /v1/tee and /metrics (loopback; empty disables)")
	feedFile := fs.String("feed-file", "", "also write the funded-state feed atomically to this file every tick")
	stateDir := fs.String("state-dir", "", "one state file per channel; resumed on restart (empty: memory only)")
	termsDir := fs.String("terms-dir", "", "directory of the agreement documents this payee holds (any file names; each is named by the SHA-256 of its bytes). A version 5 proposal naming a document not held is rejected (terms_not_held)")
	meterSpec := fs.String("meter", "none", "meter adapter: none | usagerecord:<file>[:<edge>] | usage-tee:<url>[:<edge>] | bgw-tap:<url> | flow5-tap:<url> | flow5:<link>:<seed>[:<scale_bp>]")
	var schedules station.Strings
	fs.Var(&schedules, "schedule", "rate schedule file (canonical bflow-rates-v1; repeatable; default: the example schedule)")
	tick := fs.Duration("tick", time.Second, "step interval")
	backend := fs.String("sig-backend", "", "native or go (default: native when compiled in)")
	mine := fs.Bool("lab-mine", true, "test chain only: mine confirmation_depth blocks after each broadcast")
	throttleBps := fs.Uint64("throttle-bps", 8_333, "the feed's throttle, bytes per second (an example default)")
	noReanchor := fs.Bool("no-reanchor", false, "sign no cooperative re-anchor: every leg is settled once the payer funds the next one with new coin")
	escalations := fs.String("escalations", "", "append escalation records (the durable-path seam) to this file")
	settleDelay := fs.Duration("settle-delay", 30*time.Second, "how long after its end (plus -meter-lag periods) a period waits for the meter's record before it closes without it; above the meter path's delay (an aggregator tee scraped every 15 s). With the record in, the period closes 2 s after its end. The gate is not delayed. Unset, a channel whose period (settlement.interval_sec) is under 60 s gets half its period. Set, it must be under the contract's period; a channel whose period is not longer is refused")
	meterLag := fs.Int("meter-lag", -1, "whole periods after its end the meter's source ships a period's record; a period waits this many periods plus -settle-delay for it. -1: 1 for usage-tee, else 0. The 1BSV listener in channel mode ships each period's record at its end plus its -meter-grace (10 s); releases before that ship it at the next period's end. 1 is safe for both: the wait ends as soon as the record is in")
	closedGrace := fs.Duration("closed-grace", enforce.DefaultClosedGrace, "how long a closed channel stays listed in the feed (0: the default)")
	var real realchain.Flags
	real.Register(fs, true, false)
	fs.StringVar(&real.WalletURL, "wallet", "", "with -header-source, optional: the BRC-100 wallet that funds an owed credit return the channel's tokens do not cover, json+http://127.0.0.1:3321 or http://127.0.0.1:PORT (this host only)")
	fs.Uint64Var(&real.WalletBudget, "wallet-budget", 0, "with -wallet: the most satoshis each channel may take from the wallet for owed credit returns, counted in its state file across restarts (required with -wallet)")
	fs.StringVar(&real.WalletClearHold, "wallet-clear-hold", "", "with -wallet and -state-dir: the key id of a wallet hold to drop, as the wallet_held log line names it; cleared in the one channel whose state file holds it. The hold was left by a payment the wallet may have made and this payee does not hold; look into that payment first. Refused when no channel's state file holds it. What was asked so far stays counted against the budget")
	ownersSrc := fs.String("subject-owners", "", "the subject owners document: a file, or an https URL (token, CA and client certificate from BFLOW_OWNERS_TOKEN, BFLOW_OWNERS_CA, BFLOW_OWNERS_CERT, BFLOW_OWNERS_KEY). A proposal naming a subject not listed for its payer is refused (subject_not_owned). Reloaded on SIGHUP; a file also when it changes, a URL every -subject-owners-refresh. Empty: first come, first held")
	ownersRefresh := fs.Duration("subject-owners-refresh", station.DefaultOwnersRefresh, "with an https -subject-owners: how often it is fetched again")
	retention := station.RetentionFlags(fs)
	_ = fs.Parse(args)
	settleDelaySet := flagSet(fs, "settle-delay")

	if *settleDelay < 0 {
		fmt.Fprintf(os.Stderr, "bflow-payee: -settle-delay %s is negative\n", *settleDelay)
		return 2
	}
	if *meterLag < -1 || *meterLag > station.MaxMeterLagPeriods {
		fmt.Fprintf(os.Stderr, "bflow-payee: -meter-lag %d is not -1 or 0 to %d\n", *meterLag, station.MaxMeterLagPeriods)
		return 2
	}
	lag := uint64(max(*meterLag, 0))
	if *meterLag < 0 && strings.HasPrefix(*meterSpec, "usage-tee:") {
		lag = 1
	}
	if err := install(*backend); err != nil {
		fmt.Fprintln(os.Stderr, "bflow-payee:", err)
		return 2
	}
	if err := real.Check(fs, true, false, *labKey); err != nil {
		fmt.Fprintln(os.Stderr, "bflow-payee:", err)
		return 2
	}
	if _, err := lane.CheckSession(*session); err != nil {
		fmt.Fprintln(os.Stderr, "bflow-payee:", err)
		return 2
	}
	d, err := station.LoadDeriver(*keyFile, *labKey)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bflow-payee:", err)
		return 2
	}
	sch, err := station.LoadSchedules(schedules)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bflow-payee:", err)
		return 2
	}
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	var owners *station.Owners
	if *ownersSrc != "" {
		if *ownersRefresh <= 0 {
			fmt.Fprintf(os.Stderr, "bflow-payee: -subject-owners-refresh %s is not positive\n", *ownersRefresh)
			return 2
		}
		if owners, err = station.OpenOwners(ctx, *ownersSrc); err != nil {
			fmt.Fprintln(os.Stderr, "bflow-payee:", err)
			return 2
		}
		owners.Note = func(format string, a ...any) { fmt.Fprintf(os.Stderr, "bflow-payee: "+format+"\n", a...) }
		fmt.Fprintf(os.Stderr, "bflow-payee: subject owners from %s\n", *ownersSrc)
		// Notify before the first proposal: an unhandled SIGHUP ends the process.
		hup := make(chan os.Signal, 1)
		signal.Notify(hup, syscall.SIGHUP)
		defer signal.Stop(hup)
		go reloadOwners(ctx, owners, hup, *ownersRefresh)
	}
	var chain station.Chain
	var labWallet station.Wallet
	var newWallet func() station.Wallet
	pass := func() {} // a step begins
	if real.Real() {
		real.Note = func(format string, a ...any) { fmt.Fprintf(os.Stderr, "bflow-payee: "+format+"\n", a...) }
		rc, err := realchain.Open(ctx, real.Config)
		if err != nil {
			fmt.Fprintln(os.Stderr, "bflow-payee:", err)
			return 2
		}
		// Neither the chain nor a wallet makes a step wait: their calls are
		// the daemon's own.
		paced := realchain.Pace(ctx, rc)
		chain, pass, *mine = paced, paced.Pass, false
		if real.WalletURL != "" {
			rw, err := realchain.OpenWallet(real.WalletURL, real.Regtest, d, real.WalletBudget, rc, real.Note)
			if err == nil {
				err = rw.CheckNetwork(ctx)
			}
			if err != nil {
				fmt.Fprintln(os.Stderr, "bflow-payee:", err)
				return 2
			}
			rw.Life = ctx
			newWallet = func() station.Wallet { return rw.ForChannel() }
		}
	} else {
		client, err := labchain.NewClient(*chainAddr)
		if err != nil {
			fmt.Fprintln(os.Stderr, "bflow-payee:", err)
			return 2
		}
		chain = client
		faucet, err := station.NewFaucetClient(*chainAddr)
		if err != nil {
			fmt.Fprintln(os.Stderr, "bflow-payee:", err)
			return 2
		}
		labWallet = &station.LabWallet{D: d, F: faucet}
	}
	board := enforce.NewBoard(enforce.Throttle{BytesPerSecond: *throttleBps, PacketsPerSecond: 10}, nil)
	board.SetClosedGrace(*closedGrace)
	// No feed until every channel's state file is restored (or held on its
	// snapshot): a feed served before would read restored channels as
	// unfunded.
	board.Hold()
	if real.WalletClearHold != "" && (real.WalletURL == "" || *stateDir == "") {
		fmt.Fprintln(os.Stderr, "bflow-payee: -wallet-clear-hold names a hold in a channel's state file: it needs -wallet and -state-dir")
		return 2
	}
	terms, err := station.LoadTerms(*termsDir)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bflow-payee:", err)
		return 2
	}
	pol := station.Policy{MineOnBroadcast: *mine, RefuseReanchor: *noReanchor, SettleDelay: *settleDelay, SettleDelayCapped: !settleDelaySet, MeterLagPeriods: lag}
	if owners != nil {
		pol.SubjectAllowed = owners.Allowed
	}
	pol.MeterServes = func(c *contract.Contract) error { return station.MeterServes(*meterSpec, c) }
	pol.AcceptContract = func(c *contract.Contract) (string, *contract.Contract) {
		if err := station.MeterServes(*meterSpec, c); err != nil {
			fmt.Fprintf(os.Stderr, "bflow-payee: refused the proposal of channel %.8s: %v\n", c.ChannelID, err)
			return station.RefuseNoMeter, nil
		}
		return "", nil
	}
	if err := retention(&pol); err != nil {
		fmt.Fprintln(os.Stderr, "bflow-payee:", err)
		return 2
	}
	cfg := station.Config{
		Role: contract.RolePayee, Deriver: d, Schedules: sch, Chain: chain, Board: board, Session: *session, Wallet: labWallet, NewWallet: newWallet, Terms: terms,
		ClearWalletHold: real.WalletClearHold,
		Escalator:       &enforce.RecordEscalator{Path: *escalations},
		Policy:          pol,
		Log: func(role contract.Role, ch string, e station.Event) {
			fmt.Fprintf(os.Stderr, "%s %s %.8s %-20s %s\n", e.At, role, ch, e.Kind, e.Detail)
		},
	}
	unlock, err := station.LockStateDir(*stateDir)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bflow-payee:", err)
		return 2
	}
	defer unlock()
	sv, err := station.NewServer(ctx, cfg, *stateDir)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bflow-payee:", err)
		return 1
	}
	board.Ready()
	for ch, why := range sv.Failed() {
		// Never delete such a file: it holds the payee's best commitment.
		fmt.Fprintf(os.Stderr, "bflow-payee: channel %.8s not restored (state file kept; retried by the server): %s\n", ch, why)
	}
	defer sv.Close()
	if err := sv.Listen(*listen); err != nil {
		fmt.Fprintln(os.Stderr, "bflow-payee:", err)
		return 1
	}
	if *httpAddr != "" {
		ln, err := labchain.Listen(*httpAddr)
		if err != nil {
			fmt.Fprintln(os.Stderr, "bflow-payee:", err)
			return 1
		}
		mux := http.NewServeMux()
		mux.Handle("/v1/funded", board.Handler())
		mux.Handle("/v1/tee", sv.TeeHandler())
		mux.Handle("GET /metrics", metrics(sv))
		srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		defer srv.Close()
		go func() { _ = srv.Serve(ln) }()
	}
	fmt.Fprintf(os.Stderr, "bflow-payee: lane %s, identity %x, signature backend %s\n", sv.Addr(), d.IdentityKey().Compressed(), sigbackend.Name())
	meters := map[string]*station.Poller{}
	t := time.NewTicker(*tick)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
		case <-t.C:
		}
		if ctx.Err() != nil { // the select may take a tick after the end
			sv.CollectWallets(station.StopWait)
			return 0
		}
		pass()
		sv.Sweep(ctx)
		for _, st := range sv.Stations() {
			id := st.Channel().String()
			a, ok := meters[id]
			if !ok {
				am, err := station.MeterSpec(*meterSpec, st.Contract(), time.Now)
				if err != nil {
					st.SetNoMeter(err.Error()) // its gate is closed; tried again next step
				} else {
					st.SetNoMeter("")
					meters[id] = station.NewPoller(am)
				}
				a = meters[id]
			}
			if a == nil {
				st.Step(ctx)
				continue
			}
			if _, err := a.Feed(ctx, func(r meter.Reading) error { _, err := st.Ingest(r); return err }); err != nil {
				fmt.Fprintf(os.Stderr, "bflow-payee: meter %.8s: %v\n", id, err)
			}
			st.Step(ctx)
		}
		if *feedFile != "" {
			if err := board.WriteFile(*feedFile); err != nil {
				fmt.Fprintln(os.Stderr, "bflow-payee: feed file:", err)
			}
		}
	}
}

// reloadOwners reloads the subject owners on SIGHUP, and a URL source every
// refresh. A failed reload keeps the last good table (Owners.Reload logs it).
func reloadOwners(ctx context.Context, o *station.Owners, hup <-chan os.Signal, refresh time.Duration) {
	var tick <-chan time.Time
	if o.Remote() {
		t := time.NewTicker(refresh)
		defer t.Stop()
		tick = t.C
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-hup:
		case <-tick:
		}
		_ = o.Reload(ctx)
	}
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

// flagSet reports whether name was given on the command line.
func flagSet(fs *flag.FlagSet, name string) bool {
	set := false
	fs.Visit(func(f *flag.Flag) { set = set || f.Name == name })
	return set
}
