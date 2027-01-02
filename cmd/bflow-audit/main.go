// Command bflow-audit checks, from the chain and from the summaries both
// parties signed, that a channel's settlements match what was metered. It
// holds no key, never writes a state file and never submits a transaction.
//
// Audit a channel from a payer's or a payee's state file:
//
//	bflow-audit -state /var/lib/bflow/payee/<channel_id>.json -chain 127.0.0.1:18332
//
// Every settlement on file is read from the chain and SPV-verified to the
// contract's confirmation depth; its payload must name the contract; each
// leg must spend the funding or the re-anchor before it; the amounts must
// add up to the cumulative; and the summary each payload hashes must be a
// period rebuilt from the two signed METER_SUMMARY messages, whose rating
// the amount paid must cover by no more than the prepay cap. It prints the
// report (-json for JSON) and exits 0 with no finding, 1 with findings, and
// 3 when the state file records no settlement: nothing was checked.
//
// Prove one usage leaf from a state file, then verify it against the usage
// root of a mined settlement alone, with the contract and no state file:
//
//	bflow-audit -state payee.json -prove 3:egress -out leaf.json
//	bflow-audit -contract contract.json -txid <txid> -proof leaf.json -chain 127.0.0.1:18332
//
// On a real chain give -header-source and -chain-view in place of -chain:
//
//	bflow-audit -state payee.json -header-source http://127.0.0.1:8090 \
//	    -chain-view asset:http://192.0.2.11:8090
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"

	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/realchain"
	"github.com/lightwebinc/bflow/internal/station"
)

// maxProofFile bounds a leaf proof file.
const maxProofFile = 1 << 20

func main() { os.Exit(run(os.Args[1:])) }

func run(args []string) int {
	fs := flag.NewFlagSet("bflow-audit", flag.ExitOnError)
	statePath := fs.String("state", "", "a payer's or a payee's state file of the channel; read, never written")
	chainAddr := fs.String("chain", "127.0.0.1:18332", "local test chain API (loopback). Not with -header-source")
	headerSource := fs.String("header-source", "", "audit on a real chain: its SPV header source, as bflow-payee takes it")
	regtest := fs.Bool("regtest", false, "with -header-source: the chain is a test chain with no work floor")
	view := fs.String("chain-view", "", "with -header-source: where transactions and proofs are read, for example asset:http://node.example.com:8090")
	var schedules station.Strings
	fs.Var(&schedules, "schedule", "rate schedule file (repeatable; default: the example schedule)")
	asJSON := fs.Bool("json", false, "print the report as JSON")
	prove := fs.String("prove", "", "with -state: write the proof of one leaf, <period>:<egress|ingress>, and stop (no chain is asked)")
	out := fs.String("out", "", "with -prove: the file to write (default: standard output)")
	contractFile := fs.String("contract", "", "with -txid and -proof: the contract, for its hash and leaf schema")
	txid := fs.String("txid", "", "with -proof: the mined settlement whose usage root the leaf is proven against")
	proofFile := fs.String("proof", "", "a leaf proof file (as -prove writes) to verify against -txid")
	_ = fs.Parse(args)

	fail := func(code int, err error) int {
		fmt.Fprintln(os.Stderr, "bflow-audit:", err)
		return code
	}
	sch, err := station.LoadSchedules(schedules)
	if err != nil {
		return fail(2, err)
	}
	if *prove != "" {
		ns, dir, ok := strings.Cut(*prove, ":")
		n, err := strconv.ParseUint(ns, 10, 64)
		if !ok || err != nil || *statePath == "" {
			return fail(2, errors.New("-prove takes <period>:<egress|ingress> and needs -state"))
		}
		b, err := station.AuditProve(*statePath, sch, n, dir)
		if err != nil {
			return fail(1, err)
		}
		if *out == "" {
			fmt.Println(string(b))
			return 0
		}
		if err := os.WriteFile(*out, append(b, '\n'), 0o600); err != nil {
			return fail(1, err)
		}
		return 0
	}
	leafMode := *proofFile != "" || *txid != "" || *contractFile != ""
	switch {
	case leafMode && (*proofFile == "" || *txid == "" || *contractFile == "" || *statePath != ""):
		return fail(2, errors.New("a leaf is verified with -contract, -txid and -proof together, and without -state"))
	case !leafMode && *statePath == "":
		return fail(2, errors.New("-state is required"))
	case *headerSource == "" && (*view != "" || *regtest):
		return fail(2, errors.New("-chain-view and -regtest need -header-source"))
	case *headerSource != "" && *view == "":
		return fail(2, errors.New("-header-source needs -chain-view"))
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	var chain station.AuditChain
	if *headerSource != "" {
		set := false
		fs.Visit(func(f *flag.Flag) { set = set || f.Name == "chain" })
		if set {
			return fail(2, errors.New("-chain is a local test chain; give it or -header-source, not both"))
		}
		rc, err := realchain.OpenReader(ctx, realchain.Config{HeaderSource: *headerSource, Regtest: *regtest, View: *view,
			Note: func(format string, a ...any) { fmt.Fprintf(os.Stderr, "bflow-audit: "+format+"\n", a...) }})
		if err != nil {
			return fail(2, err)
		}
		chain = rc
	} else {
		client, err := labchain.NewClient(*chainAddr)
		if err != nil {
			return fail(2, err)
		}
		chain = client
	}
	if leafMode {
		c, err := station.LoadContract(*contractFile)
		if err != nil {
			return fail(2, err)
		}
		fi, err := os.Stat(*proofFile)
		if err != nil {
			return fail(2, err)
		}
		if fi.Size() > maxProofFile {
			return fail(2, fmt.Errorf("%s: %d bytes, bound %d", *proofFile, fi.Size(), maxProofFile))
		}
		b, err := os.ReadFile(*proofFile)
		if err != nil {
			return fail(2, err)
		}
		la, err := station.AuditLeaf(ctx, chain, c, *txid, []byte(strings.TrimSpace(string(b))))
		if err != nil {
			return fail(1, err)
		}
		if *asJSON {
			return printJSON(la)
		}
		fmt.Printf("leaf proven against the usage root of settlement %s (seq %d, block %d, %d confirmations)\n  usage root %s\n  %s leaf %s\n",
			la.Txid, la.Seq, la.BlockHeight, la.Confirmations, la.UsageRoot, la.Direction, la.Leaf)
		return 0
	}
	rep, err := station.Audit(ctx, station.AuditConfig{StatePath: *statePath, Schedules: sch, Chain: chain})
	if err != nil {
		return fail(2, err)
	}
	if *asJSON {
		if code := printJSON(rep); code != 0 {
			return code
		}
	} else {
		fmt.Printf("channel %s (%s state file), contract %s\n", rep.Channel, rep.Role, rep.ContractHash)
		if rep.CollectedThrough > 0 {
			fmt.Printf("periods 1 to %d collected by the station: their evidence is discarded; their roots and floors are checked against its signed checkpoint\n", rep.CollectedThrough)
		}
		fmt.Printf("%d periods rebuilt from the signed summaries (%d flagged), metered floor %d sat, prepay cap %d sat\n", rep.Periods, rep.Flagged, rep.FloorSat, rep.PrepayCapSat)
		for _, l := range rep.Settlements {
			fmt.Println(settlementLine(l))
		}
		for _, k := range rep.UnsettledLegs {
			fmt.Printf("leg %d: on file as ended with nothing settled; no transaction of it is followed\n", k)
		}
		for _, f := range rep.Findings {
			fmt.Println("FINDING:", f)
		}
		for _, n := range rep.Notes {
			fmt.Println("note:", n)
		}
		switch {
		case rep.Empty():
			fmt.Println("nothing checked: the state file records no settlement, so nothing was proven on chain")
		case rep.OK():
			fmt.Println(okLine(rep))
		}
	}
	switch {
	case !rep.OK():
		return 1
	case rep.Empty():
		if *asJSON {
			fmt.Fprintln(os.Stderr, "bflow-audit: nothing checked: the state file records no settlement")
		}
		return 3
	}
	return 0
}

// settlementLine is one settlement as the audit prints it. A settlement
// that returned unused prepaid credit says so: its cumulative counts the
// credit, which went back to the payer in a credit refund.
func settlementLine(l station.AuditLine) string {
	s := fmt.Sprintf("leg %d seq %d %-10s %s block %d (%d conf): input %d, paid %d, next leg %d, fee %d; cumulative %d against %d metered through period %d",
		l.Leg, l.Seq, l.Kind, l.Txid, l.BlockHeight, l.Confirmations, l.InputSat, l.Out0Sat, l.NextLegSat, l.FeeSat, l.PaidSat, l.FloorSat, l.Period)
	if l.ReturnedSat > 0 {
		s += fmt.Sprintf("; %d sat of unused prepaid credit returned to the payer", l.ReturnedSat)
	}
	return s
}

// okLine is the audit's pass line. The settlements pay their cumulative;
// when prepaid credit above the floor was returned, the net (what the
// channel paid) is the cumulative less that credit, and the line shows
// both.
func okLine(rep *station.AuditReport) string {
	if rep.ReturnedSat == 0 {
		return fmt.Sprintf("ok: %d settlements on chain to depth %d pay %d sat, as metered", len(rep.Settlements), rep.Depth, rep.PaidSat)
	}
	return fmt.Sprintf("ok: %d settlements on chain to depth %d pay %d sat, less %d sat of unused prepaid credit returned to the payer: %d sat net, as metered",
		len(rep.Settlements), rep.Depth, rep.PaidSat+rep.ReturnedSat, rep.ReturnedSat, rep.PaidSat)
}

func printJSON(v any) int {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		fmt.Fprintln(os.Stderr, "bflow-audit:", err)
		return 1
	}
	fmt.Println(string(b))
	return 0
}
