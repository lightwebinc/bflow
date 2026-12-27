// Command bflow-claim claims a channel for the payee: it completes the best
// commitment the payee holds on the open leg, broadcasts it, and waits until
// the chain proves it to the contract's confirmation depth. It is the act an
// operator runs when a payer is gone and its channel should be settled now,
// not at the refund-safety trigger: a payer that does not re-anchor, does
// not fund a next leg, or does not close.
//
// It holds the payee key, as bflow-payee does (the labeled stand-in for
// treasury custody, docs/seams.md), and works on that payee's state file for
// the channel. Stop bflow-payee first: one process at a time owns a state
// file. Running it again is safe: a leg already claimed is not claimed
// twice, and a claim the chain has not taken yet is sent again.
//
//	bflow-claim -lab-key payee -chain 127.0.0.1:18332 \
//	    -state /var/lib/bflow/payee/<channel_id>.json
//
// On a real chain it takes the flags bflow-payee does:
//
//	bflow-claim -key-file payee.key -state /var/lib/bflow/payee/<channel_id>.json \
//	    -header-source http://127.0.0.1:8090 -settle arcade:http://192.0.2.10:8080 \
//	    -chain-view asset:http://192.0.2.11:8090 -wait 30m
//
// With -write-off-owed it claims nothing: it records the prepaid credit the
// payee still owes back on that leg (R308) as written off, not returned,
// with the -why given. The payee returns owed credit on its own; this is
// the operator's choice to stop, for credit it cannot return (no wallet,
// every return refused). The audit reports what is written off.
//
//	bflow-claim -lab-key payee -state <file> -write-off-owed 2 -why "payer asked"
//
// Exit status: 0 claimed and proven to depth (or nothing was owed, or the
// credit written off), 3 claimed but not proven within -wait (run it
// again), 1 or 2 on an error.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"time"

	"github.com/lightwebinc/bcommon/sigbackend"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/realchain"
	"github.com/lightwebinc/bflow/internal/station"
)

func main() { os.Exit(run(os.Args[1:])) }

func run(args []string) int {
	fs := flag.NewFlagSet("bflow-claim", flag.ExitOnError)
	keyFile := fs.String("key-file", "", "the payee's identity private key, 32 bytes as hex")
	labKey := fs.String("lab-key", "", "LAB ONLY: a deterministic lab identity by label")
	statePath := fs.String("state", "", "the payee's state file of the channel (required); refused while bflow-payee is running on its directory")
	chainAddr := fs.String("chain", "127.0.0.1:18332", "lab chain API (loopback). Not with -header-source")
	var schedules station.Strings
	fs.Var(&schedules, "schedule", "rate schedule file (repeatable; default: the labeled example)")
	wait := fs.Duration("wait", 0, "how long to wait for the claim to be proven to the contract's confirmation depth (0: do not wait)")
	poll := fs.Duration("poll", 5*time.Second, "how often to ask the chain while waiting")
	mine := fs.Bool("lab-mine", false, "LAB ONLY: mine confirmation_depth blocks after the broadcast; coinbase: only on the synthetic lab chain (development and tests)")
	writeOff := fs.Uint("write-off-owed", 0, "write off the credit owed back on this leg (not returned; an audit finding) instead of claiming")
	why := fs.String("why", "", "with -write-off-owed: the reason, kept in the state file (required)")
	var real realchain.Flags
	real.Register(fs, true, false)
	_ = fs.Parse(args)

	fail := func(code int, err error) int {
		fmt.Fprintln(os.Stderr, "bflow-claim:", err)
		return code
	}
	sigbackend.InstallBest()
	if err := real.Check(fs, true, false, *labKey); err != nil {
		return fail(2, err)
	}
	if *statePath == "" {
		return fail(2, fmt.Errorf("-state is required"))
	}
	// One writer per state file: refused while bflow-payee serves the
	// directory, or another claim works on the file.
	unlock, err := station.LockState(*statePath)
	if err != nil {
		return fail(2, err)
	}
	defer unlock()
	d, err := station.LoadDeriver(*keyFile, *labKey)
	if err != nil {
		return fail(2, err)
	}
	sch, err := station.LoadSchedules(schedules)
	if err != nil {
		return fail(2, err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	var chain station.Chain
	if real.Real() {
		real.Note = func(format string, a ...any) { fmt.Fprintf(os.Stderr, "bflow-claim: "+format+"\n", a...) }
		rc, err := realchain.Open(ctx, real.Config)
		if err != nil {
			return fail(2, err)
		}
		chain, *mine = rc, false
	} else {
		client, err := labchain.NewClient(*chainAddr)
		if err != nil {
			return fail(2, err)
		}
		chain = client
	}
	st, err := station.Restore(ctx, station.Config{
		Role: contract.RolePayee, Deriver: d, Schedules: sch, Chain: chain, StatePath: *statePath,
		Board:  enforce.NewBoard(enforce.Throttle{BytesPerSecond: 1, PacketsPerSecond: 1}, nil),
		Policy: station.Policy{MineOnBroadcast: *mine},
		Log: func(role contract.Role, ch string, e station.Event) {
			fmt.Fprintf(os.Stderr, "%s %s %.8s %-20s %s\n", e.At, role, ch, e.Kind, e.Detail)
		},
	})
	if err != nil {
		return fail(1, err)
	}
	if *writeOff != 0 {
		if *writeOff > 1<<32-1 {
			return fail(2, fmt.Errorf("-write-off-owed %d is not a leg", *writeOff))
		}
		sat, err := st.WriteOffOwed(uint32(*writeOff), *why)
		if err != nil {
			return fail(1, err)
		}
		fmt.Printf("leg %d: %d sat of credit owed back written off (%s)\n", *writeOff, sat, *why)
		return 0
	}
	deadline := time.Now().Add(*wait)
	claimed := false
	for {
		cl, err := st.Claim(ctx)
		if err != nil {
			return fail(1, err)
		}
		claimed = claimed || cl.Open
		switch {
		case cl.Leg == 0:
			fmt.Println("nothing to claim: no leg is open and no settlement is on file")
			return 0
		case cl.Settlement == nil && !cl.Waiting && claimed:
			fmt.Printf("leg %d: no commitment held, nothing is owed on it; the payer's refund recovers its deposit\n", cl.Leg)
			return 0
		case cl.Settlement == nil && !cl.Waiting:
			fmt.Println("nothing to claim: no leg is open and no settlement is on file")
			return 0
		case cl.Waiting:
			fmt.Fprintf(os.Stderr, "bflow-claim: leg %d: the chain has not taken the claim yet\n", cl.Leg)
		default:
			s := cl.Settlement
			pr, err := st.VerifySettlement(ctx, s.Txid)
			if err == nil {
				if !claimed {
					fmt.Print("no leg is open; the last settlement on file: ")
				}
				fmt.Printf("leg %d settled by seq %d (%s): %d sat to the payee key, cumulative %d sat, txid %s, block %d, %d confirmations\n",
					s.Leg, s.Seq, s.Reason, s.Out0Sat, s.Cumulative, s.Txid, pr.BlockHeight, pr.Confirmations)
				return 0
			}
			fmt.Fprintf(os.Stderr, "bflow-claim: leg %d: txid %s broadcast, not proven to depth yet: %v\n", s.Leg, s.Txid, err)
		}
		if !time.Now().Before(deadline) {
			return 3
		}
		select {
		case <-ctx.Done():
			return 3
		case <-time.After(*poll):
		}
	}
}
