// Command bflow-sim runs pay-per-flow end to end in one process over
// loopback, on a local test chain, and checks every invariant it can see
// (docs/protocol.md "The simulation's invariants"). It prints a report and
// exits non-zero on any failed invariant.
//
//	bflow-sim [-periods 14] [-state-dir DIR] [-sig-backend native|go] [-v]
//	bflow-sim chain -listen 127.0.0.1:18332   serve a lab chain and faucet for the daemons
//	                                           (coinbase: only on the local test chain, development and tests)
//	bflow-sim contract [flags]                 print an example contract proposal for bflow-payer
//
// Nothing leaves the host: the payment lane, the lab chain API, the faucet,
// the funded-state feed and the payee tee are all loopback, and the chain is
// a local test chain. Every rate, deposit, fee and cap below is an example,
// never a commercial term.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strings"
	"time"

	"github.com/lightwebinc/bcommon/sigbackend"
	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/station"
	"github.com/lightwebinc/bflow/internal/summary"
)

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "chain":
			os.Exit(serveChain(os.Args[2:]))
		case "contract":
			os.Exit(exampleContract(os.Args[2:], os.Stdout))
		}
	}
	os.Exit(runMain(os.Args[1:]))
}

func runMain(args []string) int {
	fs := flag.NewFlagSet("bflow-sim", flag.ExitOnError)
	periods := fs.Int("periods", 14, "metered periods on the main channel (at least 14)")
	stateDir := fs.String("state-dir", "", "directory for station state files (default: a temporary directory, removed after)")
	backend := fs.String("sig-backend", "", "signature backend: native or go (default: native when compiled in)")
	verbose := fs.Bool("v", false, "print every station event")
	_ = fs.Parse(args)
	if err := installBackend(*backend); err != nil {
		fmt.Fprintln(os.Stderr, "bflow-sim:", err)
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	dir := *stateDir
	if dir == "" {
		d, err := os.MkdirTemp("", "bflow-sim-")
		if err != nil {
			fmt.Fprintln(os.Stderr, "bflow-sim:", err)
			return 2
		}
		defer os.RemoveAll(d)
		dir = d
	}
	rep, err := Run(ctx, Options{Periods: *periods, Dir: dir, Verbose: *verbose, Out: os.Stdout})
	if rep != nil {
		rep.Print(os.Stdout)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "bflow-sim:", err)
		return 1
	}
	if rep == nil || len(rep.Failures) > 0 {
		return 1
	}
	return 0
}

func installBackend(name string) error {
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

// serveChain runs a lab chain with its faucet on a loopback address, for the
// bflow-payer, bflow-payee and bflow-agent daemons. The faucet mints lab
// faucet transactions and POST /v1/mine mines lab coinbases. Coinbase and
// faucet: only on the local test chain (development and tests).
func serveChain(args []string) int {
	fs := flag.NewFlagSet("bflow-sim chain", flag.ExitOnError)
	listen := fs.String("listen", "127.0.0.1:18332", "loopback address for the local test chain API and faucet")
	seed := fs.Uint64("seed", 1, "test chain seed")
	_ = fs.Parse(args)
	chain, err := labchain.New(labchain.Options{Seed: *seed})
	if err != nil {
		fmt.Fprintln(os.Stderr, "bflow-sim chain:", err)
		return 2
	}
	ln, err := labchain.Listen(*listen)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bflow-sim chain:", err)
		return 2
	}
	srv := &http.Server{Handler: station.LabChainHandler(chain), ReadHeaderTimeout: 5 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	go func() {
		<-ctx.Done()
		_ = srv.Close()
	}()
	fmt.Fprintf(os.Stderr, "bflow-sim chain: local test chain and faucet on %s (nothing leaves the host)\n", ln.Addr())
	if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintln(os.Stderr, "bflow-sim chain:", err)
		return 1
	}
	return 0
}

// exampleContract prints a canonical example contract proposal for
// the bflow-payer daemon: lab keys by label, the example schedule, a fresh
// channel id, effective from the next whole minute and expiring 30 days
// later. -version 5 writes a version 5 contract with the recommended party
// limits, naming each -term document by the SHA-256 of its file.
func exampleContract(args []string, out io.Writer) int {
	fs := flag.NewFlagSet("bflow-sim contract", flag.ExitOnError)
	payer := fs.String("payer-lab-key", "payer", "payer lab key label")
	payee := fs.String("payee-lab-key", "payee", "payee lab key label")
	schema := fs.String("schema", contract.SchemaUsageV1, "leaf schema: usage-v1, flow5-v1 or gateway-v1")
	subject := fs.String("subject", "cu_lab000000001", "the metered subject")
	interval := fs.Uint64("interval", 60, "period in seconds")
	in := fs.Duration("in", 0, "effective this long from now, in whole seconds (default: the next whole minute)")
	version := fs.Uint64("version", contract.Version3, "contract version: 3, 4 or 5 (5: agreement documents and the party limits, at their recommended values)")
	var termFlags station.Strings
	fs.Var(&termFlags, "term", "with -version 5: an agreement document as kind=file (repeatable); the contract names it by the SHA-256 of the file's bytes. None: the contract names no document")
	_ = fs.Parse(args)
	if *version < contract.Version3 || *version > contract.Version5 {
		fmt.Fprintln(os.Stderr, "bflow-sim contract: -version is 3, 4 or 5")
		return 2
	}
	if len(termFlags) > 0 && *version != contract.Version5 {
		fmt.Fprintln(os.Stderr, "bflow-sim contract: -term needs -version 5")
		return 2
	}
	metered := []string{contract.DirEgress}
	if *schema == contract.SchemaUsageV1 {
		metered = append(metered, contract.DirIngress)
	}
	c := summary.ExampleContract("daemon", *schema, []string{*subject}, metered)
	if *version >= contract.Version4 {
		c = summary.ExampleContractV4("daemon", *schema, []string{*subject}, metered)
	}
	if *version == contract.Version5 {
		c.Version = contract.Version5
		contract.SetDefaultPartyLimits(c)
		terms := []contract.Term{}
		for _, tf := range termFlags {
			kind, path, ok := strings.Cut(tf, "=")
			if !ok {
				fmt.Fprintf(os.Stderr, "bflow-sim contract: -term %q is not kind=file\n", tf)
				return 2
			}
			b, err := os.ReadFile(path)
			if err != nil {
				fmt.Fprintln(os.Stderr, "bflow-sim contract:", err)
				return 2
			}
			h := sha256.Sum256(b)
			terms = append(terms, contract.Term{Kind: kind, Ref: hex.EncodeToString(h[:])})
		}
		sort.Slice(terms, func(i, j int) bool {
			if terms[i].Kind != terms[j].Kind {
				return terms[i].Kind < terms[j].Kind
			}
			return terms[i].Ref < terms[j].Ref
		})
		c.Terms = &terms
	}
	ch, err := keys.NewChannelID()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	c.ChannelID = ch.String()
	c.Parties.Payer.IdentityKey = keys.PubKeyHex(keys.LabKey(*payer).PubKey())
	c.Parties.Payee.IdentityKey = keys.PubKeyHex(keys.LabKey(*payee).PubKey())
	c.Settlement.IntervalSec = *interval
	start := time.Now().UTC().Truncate(time.Minute).Add(time.Minute)
	if *in > 0 {
		start = time.Now().UTC().Add(*in).Truncate(time.Second)
	}
	c.EffectiveFrom = canon.FormatTime(start)
	// The example's fixed expiry would fall behind a start drawn from the
	// clock; keep its 30-day term relative to the start instead.
	c.ExpiresAt = canon.FormatTime(start.Add(30 * 24 * time.Hour))
	b, err := c.Encode()
	if err == nil {
		err = c.Validate()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "bflow-sim contract:", err)
		return 1
	}
	fmt.Fprintln(out, string(b))
	return 0
}
