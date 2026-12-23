package realchain

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"time"

	"github.com/lightwebinc/bcommon/headers"
	"github.com/lightwebinc/bcommon/jsonwallet"
	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/bcommon/producer"
	"github.com/lightwebinc/bcommon/publish"

	"github.com/lightwebinc/bflow/core/keys"
)

// Config names a real chain's services, each in the form bcommon reads.
type Config struct {
	// HeaderSource is the SPV header source (headers.Parse): a header
	// daemon's native routes, or a service that serves header fields, whose
	// every header is then checked for its work.
	HeaderSource string
	// Regtest says the chain is a private test chain: a header is held to
	// its own target, not to mainnet's floor. Without it a source that
	// serves header fields is held to the floor of the network it implies.
	Regtest bool
	// Settle is the broadcaster (publish.ParseSettler): arcade:URL or
	// arc:URL.
	Settle string
	// View is the chain view (nodeapi.ParseChain): asset:URL, woc:main ...
	View string
	// Note receives lines an operator should see (optional).
	Note func(format string, args ...any)
}

// OpenHeaders is the header source spec names, with a first read of its tip
// (and, from a source that serves header fields, of the tip's header and
// its work) so that a source that is down or misnamed fails at start.
func OpenHeaders(ctx context.Context, spec string, regtest bool) (*headers.Client, error) {
	if spec == "" {
		return nil, fmt.Errorf("%w: no header source", ErrConfig)
	}
	hc, err := headers.NewSource(spec)
	if err != nil {
		return nil, fmt.Errorf("header source: %w", err)
	}
	if regtest {
		if hc.Kind == headers.WhatsOnChain {
			return nil, errors.New("header source: a private test chain's headers come from that chain, not from a public chain's API")
		}
		if hc.Kind != headers.Native {
			hc.Network = headers.Regtest
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	tip, err := hc.CurrentHeight(ctx)
	if err != nil {
		return nil, fmt.Errorf("header source %s: %w", spec, err)
	}
	if tip == 0 {
		return nil, fmt.Errorf("header source %s reports height 0: it has not started", spec)
	}
	if hc.Kind != headers.Native {
		// Its tip header must carry the work its network asks for, so that
		// a test chain's source named without regtest, or a source of
		// another chain, fails here and not at the first proof.
		if _, err := hc.HeaderAt(ctx, tip); err != nil {
			return nil, fmt.Errorf("header source %s: tip header %d: %w", spec, tip, err)
		}
	}
	return hc, nil
}

// Open builds a Chain from cfg. The settlement leg must be one that answers
// (arcade or arc): a leg with no answer cannot say a transaction was taken.
// The chain follows its header source's tip until ctx ends.
func Open(ctx context.Context, cfg Config) (*Chain, error) {
	hc, err := OpenHeaders(ctx, cfg.HeaderSource, cfg.Regtest)
	if err != nil {
		return nil, err
	}
	if cfg.View == "" {
		return nil, fmt.Errorf("%w: no chain view", ErrConfig)
	}
	view, err := nodeapi.ParseChain(cfg.View, nodeapi.ChainOptions{Headers: hc})
	if err != nil {
		return nil, fmt.Errorf("chain view: %w", err)
	}
	if cfg.Settle == "" {
		return nil, fmt.Errorf("%w: no broadcaster", ErrConfig)
	}
	settler, arcade, err := publish.ParseSettler(cfg.Settle, publish.SettleOptions{Spends: view, Note: cfg.Note})
	if err != nil {
		return nil, fmt.Errorf("broadcaster: %w", err)
	}
	if arcade == nil {
		return nil, errors.New("broadcaster: arcade:URL or arc:URL only (a leg that gives no answer cannot say a transaction was taken)")
	}
	// Follow the tip until ctx ends: the header client drops the roots it
	// kept on any sign that blocks were reorganized away, so a proof of a
	// block that is gone is not taken on a remembered root.
	go func() { _ = hc.Follow(ctx, 0, func(headers.Tip) {}) }()
	return &Chain{
		Headers: hc, Settler: settler, Status: arcade, Txs: view, Note: cfg.Note,
		Proofs: producer.Proofs{Arcade: arcade, Source: view, Spends: view},
	}, nil
}

// OpenWallet is a Wallet over the BRC-100 wallet at url (jsonwallet.Open:
// json+http://127.0.0.1:PORT for a desktop wallet's JSON interface,
// http://127.0.0.1:PORT for the wallet wire).
func OpenWallet(url string, d keys.Deriver, budget uint64, c *Chain, note func(string, ...any)) (*Wallet, error) {
	if url == "" || d == nil {
		return nil, fmt.Errorf("%w: wallet", ErrConfig)
	}
	if budget == 0 {
		return nil, fmt.Errorf("%w: a wallet needs a budget above zero", ErrConfig)
	}
	w, err := jsonwallet.Open(Originator, url, DefaultWalletTimeout)
	if err != nil {
		return nil, fmt.Errorf("wallet: %w", err)
	}
	out := &Wallet{D: d, W: w, Budget: budget, Note: note}
	if c != nil {
		out.Keep = c.Remember
	}
	return out, nil
}

// Flags are the daemons' real-chain flags. A daemon is on a real chain when
// -header-source is given.
type Flags struct {
	Config
	WalletURL    string
	WalletBudget uint64
}

// Register adds the flags a role takes: every role the header source, a
// payer and a payee the broadcaster and the chain view, a payer the wallet.
func (f *Flags) Register(fs *flag.FlagSet, submits, pays bool) {
	fs.StringVar(&f.HeaderSource, "header-source", "", "run on a real chain: its SPV header source, for example a header daemon http://127.0.0.1:8090 or chaintracks:http://127.0.0.1:8090/chaintracks/v2 (replaces -chain)")
	fs.BoolVar(&f.Regtest, "regtest", false, "with -header-source: the chain is a private test chain; headers are held to their own target, not to mainnet's floor")
	if submits {
		fs.StringVar(&f.Settle, "settle", "", "with -header-source: the broadcaster, arcade:URL or arc:URL")
		fs.StringVar(&f.View, "chain-view", "", "with -header-source: where transactions and proofs are read, for example asset:http://node.example.com:8090")
	}
	if pays {
		fs.StringVar(&f.WalletURL, "wallet", "", "with -header-source: the BRC-100 wallet that funds each leg, json+http://127.0.0.1:3321 or http://127.0.0.1:PORT (this host only)")
		fs.Uint64Var(&f.WalletBudget, "wallet-budget", 0, "with -wallet: the most satoshis this run may take from the wallet (required; each leg takes the deposit, the funding fee and 1000)")
	}
}

// Real reports whether the flags select a real chain.
func (f *Flags) Real() bool { return f.HeaderSource != "" }

// Check refuses flag combinations before anything is dialed: a real-chain
// flag without -header-source, a lab-chain flag with it, a missing part, and
// a lab key on a chain that is not a private test chain.
func (f *Flags) Check(fs *flag.FlagSet, submits, pays bool, labKey string) error {
	set := map[string]bool{}
	fs.Visit(func(fl *flag.Flag) { set[fl.Name] = true })
	if !f.Real() {
		for _, name := range []string{"regtest", "settle", "chain-view", "wallet", "wallet-budget"} {
			if set[name] {
				return fmt.Errorf("-%s needs -header-source", name)
			}
		}
		return nil
	}
	if set["chain"] {
		return errors.New("-chain is the synthetic lab chain; give it or -header-source, not both")
	}
	if fl := fs.Lookup("lab-mine"); fl != nil && set["lab-mine"] && fl.Value.String() == "true" {
		return errors.New("-lab-mine is for the synthetic lab chain; a real chain is not mined on demand")
	}
	if labKey != "" && !f.Regtest {
		return errors.New("-lab-key is a key anyone can derive; on a real chain it is allowed only with -regtest")
	}
	if submits && (f.Settle == "" || f.View == "") {
		return errors.New("-header-source needs -settle and -chain-view")
	}
	if pays && (f.WalletURL == "" || f.WalletBudget == 0) {
		return errors.New("-header-source needs -wallet and -wallet-budget")
	}
	return nil
}
