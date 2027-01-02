// Command bflow-sweep collects the settlement commitment tokens a station's
// state files record as paid to it into its wallet: one transaction spends
// every token still unspent (a payee's settlements and close, a net-settle
// payer half's net periods the peer paid) to one P2PKH output of the
// station's.
//
//	bflow-sweep -lab-key payee -chain 127.0.0.1:18332 \
//	    -state /var/lib/bflow/payee/<channel_id>.json [-state ...] \
//	    [-to <33-byte hex key>] [-fee-per-kb 100] [-min-conf 1] [-dry-run] [-every 10m]
//
// On a real chain it takes the flags bflow-claim does; each token's proof is
// then checked against the header source before it is spent:
//
//	bflow-sweep -key-file payee.key -state /var/lib/bflow/payee/<channel_id>.json \
//	    -header-source http://127.0.0.1:8090 -settle arcade:http://192.0.2.10:8080 \
//	    -chain-view asset:http://192.0.2.11:8090 -dry-run
//
// The output goes to -to's key, or by default to the station's own key
// derived under key id "bflow sweep <txid>:<vout>" of the sweep's first
// input, counterparty anyone: deterministic, so the key is found again from
// the sweep transaction. Before a sweep is submitted it is appended to the
// sweep log (-log, mode 0600, one JSON line: key id, txid, amounts, tokens)
// and the file is synced.
//
// Recovery: -periods a-b with one -state (a net-settle payer half) and
// -txid (repeatable) sweeps net tokens the state file no longer lists, the
// key id of each period in a-b tried against output 0 of each txid. Without
// -txid it prints each period's token key, to find the transactions by. State files are read, never
// written, so a running daemon may own them. Running it again is safe: a
// token already spent is skipped. With -every it runs until stopped and
// waits the interval after each sweep, however long that one took.
//
// Exit status: 0 every token was looked at: swept, held, or nothing to
// sweep; 1 the sweep was not taken, its log not written or a state file not
// read; 2 bad flags, or a chain service that does not check at the start; 3
// the chain gave no usable answer on some tokens (unchecked in the output),
// whatever was swept besides: run it again. With -every each sweep says in
// the log what it would have exited with, and the status is 0 once stopped.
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
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/bsv-blockchain/go-sdk/script"

	"github.com/lightwebinc/bcommon/sigbackend"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/realchain"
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
	labKey := fs.String("lab-key", "", "test chain only: a fixed test identity, by label")
	chainAddr := fs.String("chain", "127.0.0.1:18332", "local test chain API (loopback). Not with -header-source")
	var states, txids station.Strings
	fs.Var(&states, "state", "a state file of the station's (repeatable): a payee's channel or a net-settle payer half")
	fs.Var(&txids, "txid", "with -periods: a transaction whose output 0 may be a net token of those periods (repeatable)")
	periods := fs.String("periods", "", "recovery: a-b, net periods of the one -state payer half no longer listed in it")
	to := fs.String("to", "", "the output's key, 33-byte hex (default: the station's key under \"bflow sweep <first input>\")")
	feePerKB := fs.Uint64("fee-per-kb", 100, "fee, sat per 1000 bytes (1 to 100000)")
	minConf := fs.Uint("min-conf", 1, "confirmations a token needs (at least 1)")
	logPath := fs.String("log", "", "the sweep log, appended and synced before each submit (default: bflow-sweep.log beside the first -state)")
	dry := fs.Bool("dry-run", false, "build and sign, print, do not submit")
	every := fs.Duration("every", 0, "sweep again, this long after the last sweep ended, until stopped (0: once)")
	mine := fs.Bool("lab-mine", false, "test chain only: mine a block after the sweep")
	var real realchain.Flags
	real.Register(fs, true, false)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if err := real.Check(fs, true, false, *labKey); err != nil {
		say("%v", err)
		return 2
	}
	switch {
	case len(states) == 0:
		say("-state is required")
		return 2
	case *feePerKB < sweep.MinFeePerKB || *feePerKB > sweep.MaxFeePerKB:
		say("-fee-per-kb is %d to %d", sweep.MinFeePerKB, sweep.MaxFeePerKB)
		return 2
	case *every < 0:
		say("-every is not negative")
		return 2
	case *minConf < 1 || *minConf > 1<<20:
		say("-min-conf is at least 1")
		return 2
	case *periods != "" && len(states) != 1:
		say("-periods takes one -state")
		return 2
	case *periods == "" && len(txids) > 0:
		say("-txid needs -periods")
		return 2
	}
	var pa, pb uint64
	if *periods != "" {
		a, b, ok := strings.Cut(*periods, "-")
		var e1, e2 error
		pa, e1 = strconv.ParseUint(a, 10, 64)
		pb, e2 = strconv.ParseUint(b, 10, 64)
		if !ok || e1 != nil || e2 != nil || pa == 0 || pb < pa || pb-pa >= 4096 {
			say("-periods a-b: 1 <= a <= b, at most 4096 periods")
			return 2
		}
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
	if *logPath == "" {
		*logPath = filepath.Join(filepath.Dir(states[0]), "bflow-sweep.log")
	}
	sigbackend.InstallBest()
	if *periods != "" && len(txids) == 0 {
		for n := pa; n <= pb; n++ {
			for t := 1; t <= keys.MaxNetTries; t++ {
				keyID, payer, err := station.NetTokenKey(states[0], n, t)
				if err != nil {
					say("%v", err)
					return 1
				}
				pk, _ := keys.ParsePubKeyHex(payer)
				pub, err := d.DerivePublicKey(keyID, keys.Other(pk), true)
				if err != nil {
					say("%v", err)
					return 1
				}
				_, _ = fmt.Fprintf(out, "%d %s %s\n", n, keyID, keys.PubKeyHex(pub))
			}
		}
		return 0
	}
	var chain sweep.Chain
	if real.Real() {
		real.Note = say
		rc, err := realchain.Open(ctx, real.Config)
		if err != nil {
			say("%v", err)
			return 2
		}
		chain = &realchain.Sweepable{Chain: rc, Depth: uint32(*minConf)}
	} else {
		client, err := labchain.NewClient(*chainAddr)
		if err != nil {
			say("%v", err)
			return 2
		}
		chain = client
	}
	once := func() int {
		var refs []station.TokenRef
		if *periods != "" {
			for n := pa; n <= pb; n++ {
				for t := 1; t <= keys.MaxNetTries; t++ {
					// Every try's key: the sweep spends a token under the
					// one its lock matches.
					keyID, payer, err := station.NetTokenKey(states[0], n, t)
					if err != nil {
						say("%v", err)
						return 1
					}
					for _, id := range txids {
						refs = append(refs, station.TokenRef{Txid: id, KeyID: keyID, Payer: payer, Kind: "net", Period: n})
					}
				}
			}
		} else {
			for _, p := range states {
				r, err := station.Tokens(p)
				if err != nil {
					say("%s: %v", p, err)
					return 1
				}
				refs = append(refs, r...)
			}
		}
		if len(refs) == 0 {
			say("no token on file")
			return 0
		}
		res, err := sweep.Run(ctx, chain, sweep.Params{Deriver: d, Tokens: refs, To: toLock, FeePerKB: *feePerKB,
			MinConf: uint32(*minConf), DryRun: *dry, Log: func(r sweep.Result) error { return appendLog(*logPath, r) }})
		b, _ := json.Marshal(res)
		_, _ = fmt.Fprintf(out, "%s\n", b)
		code := 0
		if res.Unchecked > 0 {
			say("%d of %d tokens could not be checked: the chain gave no usable answer (see skips)", res.Unchecked, len(refs))
			code = 3
		}
		switch {
		case errors.Is(err, sweep.ErrNothing):
			say("nothing to sweep: %v", err)
			return code
		case err != nil:
			say("%v", err)
			return 1
		}
		if client, ok := chain.(*labchain.Client); ok && res.Sent && *mine {
			if _, err := client.Mine(ctx, 1); err != nil {
				say("mine: %v", err)
			}
		}
		say("swept %d tokens, %d sat in, %d fee, %d sat to %s (%s)", res.Inputs, res.InSat, res.FeeSat, res.OutSat, res.Txid, map[bool]string{true: "sent", false: "dry run"}[res.Sent])
		return code
	}
	if *every == 0 {
		return once()
	}
	repeat(ctx, *every, func() {
		if code := once(); code != 0 && ctx.Err() == nil {
			say("this sweep ends with status %d; the next one is in %s", code, *every)
		}
	})
	return 0
}

// repeat runs f until ctx ends, each time every after the last one ended: a
// sweep that took longer than every is not followed by another at once.
func repeat(ctx context.Context, every time.Duration, f func()) {
	for {
		f()
		t := time.NewTimer(every)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
	}
}

// logLine is one sweep log entry.
type logLine struct {
	At     string   `json:"at"`
	Txid   string   `json:"txid"`
	KeyID  string   `json:"key_id,omitempty"`
	InSat  uint64   `json:"in_sat"`
	FeeSat uint64   `json:"fee_sat"`
	OutSat uint64   `json:"out_sat"`
	Raw    string   `json:"raw"`
	Swept  []string `json:"swept"`
}

// appendLog appends r to the sweep log (made 0600; append only) and syncs
// it, so the output's key id is on disk before the sweep is submitted.
func appendLog(path string, r sweep.Result) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		return err
	}
	fi, err := f.Stat()
	if err == nil && fi.Mode().Perm()&0o077 != 0 {
		err = fmt.Errorf("%s: mode %v, want 0600 or tighter", path, fi.Mode().Perm())
	}
	if err == nil {
		b, _ := json.Marshal(logLine{At: time.Now().UTC().Format(time.RFC3339), Txid: r.Txid, KeyID: r.KeyID, InSat: r.InSat,
			FeeSat: r.FeeSat, OutSat: r.OutSat, Raw: fmt.Sprintf("%x", r.Raw), Swept: r.Swept})
		if _, err = f.Write(append(b, '\n')); err == nil {
			err = f.Sync()
		}
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}
