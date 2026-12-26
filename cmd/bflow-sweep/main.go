// Command bflow-sweep collects the settlement commitment tokens a station's
// state files record as paid to it into its wallet: one transaction spends
// every token still unspent (a payee's settlements and close, a net-settle
// payer half's net periods the peer paid) to one P2PKH output of the
// station's. Lab chain only.
//
//	bflow-sweep -lab-key payee -chain 127.0.0.1:18332 \
//	    -state /var/lib/bflow/payee/<channel_id>.json [-state ...] \
//	    [-to <33-byte hex key>] [-fee-per-kb 100] [-dry-run] [-every 10m]
//
// The output goes to -to's key, or by default to the station's own key
// derived under key id "bflow sweep <UTC time>", counterparty anyone, a new
// key each sweep (the key id is printed, so the wallet can take it). State files are read, never
// written, so a running daemon may own them. Running it again is safe: a
// token already spent is skipped. With -every it runs until stopped,
// sweeping each interval (a net-settle payer half keeps only its recent
// final periods, so sweep it at least that often).
//
// Exit status: 0 swept, or nothing to sweep; 1 the chain refused the sweep
// or a state file could not be read; 2 bad flags.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/bsv-blockchain/go-sdk/script"

	"github.com/lightwebinc/bcommon/sigbackend"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/station"
	"github.com/lightwebinc/bflow/internal/sweep"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, out, log io.Writer) int {
	say := func(format string, a ...any) { _, _ = fmt.Fprintf(log, "bflow-sweep: "+format+"\n", a...) }
	fs := flag.NewFlagSet("bflow-sweep", flag.ContinueOnError)
	fs.SetOutput(log)
	keyFile := fs.String("key-file", "", "the station's identity private key, 32 bytes as hex")
	labKey := fs.String("lab-key", "", "LAB ONLY: a deterministic lab identity by label")
	chainAddr := fs.String("chain", "127.0.0.1:18332", "lab chain API (loopback)")
	var states station.Strings
	fs.Var(&states, "state", "a state file of the station's (repeatable): a payee's channel or a net-settle payer half")
	to := fs.String("to", "", "the output's key, 33-byte hex (default: the station's key under a new \"bflow sweep <UTC time>\" key id, printed)")
	feePerKB := fs.Uint64("fee-per-kb", 100, "fee, sat per 1000 bytes")
	dry := fs.Bool("dry-run", false, "build and sign, print, do not submit")
	every := fs.Duration("every", 0, "sweep again at this interval until stopped (0: once)")
	mine := fs.Bool("lab-mine", false, "LAB ONLY: mine a block after the sweep (synthetic lab chain only)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if len(states) == 0 {
		say("-state is required")
		return 2
	}
	d, err := station.LoadDeriver(*keyFile, *labKey)
	if err != nil {
		say("%v", err)
		return 2
	}
	var toLock *script.Script
	if *to != "" {
		k, err := keys.ParsePubKeyHex(*to)
		if err != nil {
			say("-to: %v", err)
			return 2
		}
		if toLock, err = settle.P2PKH(k); err != nil {
			say("-to: %v", err)
			return 2
		}
	}
	client, err := labchain.NewClient(*chainAddr)
	if err != nil {
		say("%v", err)
		return 2
	}
	sigbackend.InstallBest()
	once := func() int {
		var refs []station.TokenRef
		for _, p := range states {
			r, err := station.Tokens(p)
			if err != nil {
				say("%s: %v", p, err)
				return 1
			}
			refs = append(refs, r...)
		}
		if len(refs) == 0 {
			say("no token on file")
			return 0
		}
		lock, keyID := toLock, ""
		if lock == nil {
			keyID = "bflow sweep " + time.Now().UTC().Format(time.RFC3339Nano)
			pub, err := d.DerivePublicKey(keyID, keys.Anyone(), true)
			if err != nil {
				say("%v", err)
				return 1
			}
			if lock, err = settle.P2PKH(pub); err != nil {
				say("%v", err)
				return 1
			}
		}
		res, err := sweep.Run(ctx, client, sweep.Params{Deriver: d, Tokens: refs, To: lock, FeePerKB: *feePerKB, DryRun: *dry})
		report := struct {
			sweep.Result
			KeyID string `json:"key_id,omitempty"`
		}{res, keyID}
		b, _ := json.Marshal(report)
		_, _ = fmt.Fprintf(out, "%s\n", b)
		switch {
		case errors.Is(err, sweep.ErrNothing):
			say("nothing to sweep: %v", err)
			return 0
		case err != nil:
			say("%v", err)
			return 1
		}
		if res.Sent && *mine {
			if _, err := client.Mine(ctx, 1); err != nil {
				say("mine: %v", err)
			}
		}
		say("swept %d tokens, %d sat in, %d fee, %d sat to %s (%s)", res.Inputs, res.InSat, res.FeeSat, res.OutSat, res.Txid, map[bool]string{true: "sent", false: "dry run"}[res.Sent])
		return 0
	}
	if *every <= 0 {
		return once()
	}
	t := time.NewTicker(*every)
	defer t.Stop()
	for {
		_ = once()
		select {
		case <-ctx.Done():
			return 0
		case <-t.C:
		}
	}
}
