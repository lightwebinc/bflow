package realchain

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math"
	"net"
	"net/url"
	"strings"
	"time"

	sdkwallet "github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/headers"
	"github.com/lightwebinc/bcommon/jsonwallet"
	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/bcommon/producer"
	"github.com/lightwebinc/bcommon/publish"

	"github.com/lightwebinc/bflow/core/keys"
)

// Config names a real chain's services, each in the form bcommon reads.
type Config struct {
	// HeaderSource is the SPV header source (headers.Parse): this host's
	// own header daemon by its bare loopback URL, which is trusted, or a
	// service that serves header fields, whose every header is checked for
	// its work (OpenHeaders).
	HeaderSource string
	// Regtest says the chain is a test chain with no work floor: a header
	// is held to its own target, not to mainnet's floor. Without it only a
	// mainnet source is taken.
	Regtest bool
	// Settle is the broadcaster (publish.ParseSettler): arcade:URL or
	// arc:URL.
	Settle string
	// View is the chain view (nodeapi.ParseChain): asset:URL, woc:main ...
	View string
	// Note receives lines an operator should see (optional).
	Note func(format string, args ...any)
}

// loopbackURL reports whether raw is an http(s) URL whose host is a loopback
// IP literal (a name, localhost included, is not).
func loopbackURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return false
	}
	ip := net.ParseIP(u.Hostname())
	return ip != nil && ip.IsLoopback()
}

// OpenHeaders is the header source spec names, with a first read of its tip
// (and, from a source that serves header fields, of the tip's header and
// its work) so that a source that is down or misnamed fails at start.
//
// Two kinds of source are taken. A native one (a bare URL: the routes of a
// header daemon or bridge) serves no header fields, so nothing it says can
// be checked: it is trusted, and for that reason it must be on this host, a
// loopback IP literal. Every other kind serves header fields, each hashed
// and held to its work, and may be anywhere. A source of a network with no
// work floor (anything but mainnet) is refused unless regtest says that is
// meant. With regtest, a source whose tip carries mainnet's work is refused
// too: that is no test chain, and its proofs would be held to nothing. A
// native source cannot show it (RegtestWarning).
func OpenHeaders(ctx context.Context, spec string, regtest bool) (*Headers, error) {
	return openHeaders(ctx, spec, regtest, headers.MainnetMinDifficulty)
}

// RegtestWarning is the line for an operator who runs regtest on a native
// header source, or "": nothing the source serves shows which chain it is.
func (h *Headers) RegtestWarning(regtest bool) string {
	if !regtest || h.Kind != headers.Native {
		return ""
	}
	return "WARNING: regtest is set and this host's header source serves no header fields, so it cannot be checked that the chain is a test chain. On a chain with real money, stop and remove regtest: it allows a key anyone can derive"
}

func openHeaders(ctx context.Context, spec string, regtest bool, realWork float64) (*Headers, error) {
	if spec == "" {
		return nil, fmt.Errorf("%w: no header source", ErrConfig)
	}
	hc, err := headers.NewSource(spec)
	if err != nil {
		return nil, fmt.Errorf("header source: %w", err)
	}
	switch {
	case hc.Kind == headers.Native && !loopbackURL(hc.Base):
		return nil, errors.New("header source: a bare URL is a header daemon's own routes, which carry nothing to check, so it is trusted and must be on this host (a loopback IP literal, such as http://127.0.0.1:8090); name a source on another host by a kind whose headers are checked (chaintracks:URL, bhs:URL, arcade:URL)")
	case hc.Kind == headers.Native:
	case regtest && hc.Network == headers.Mainnet && hc.Kind == headers.WhatsOnChain:
		return nil, errors.New("header source: a test chain's headers do not come from the public mainnet API")
	case regtest && hc.Kind != headers.WhatsOnChain:
		hc.Network = headers.Regtest
	case !regtest && hc.Network != headers.Mainnet:
		return nil, fmt.Errorf("header source: network %q has no work floor (a header is held only to its own target); give -regtest to say that is meant", hc.Network)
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
		hd, err := hc.HeaderAt(ctx, tip)
		if err != nil {
			return nil, fmt.Errorf("header source %s: tip header %d: %w", spec, tip, err)
		}
		// Not a public test network: its headers may carry any work, and
		// it is taken with regtest only.
		if regtest && hc.Kind != headers.WhatsOnChain && difficulty(hd.Bits) >= realWork {
			return nil, fmt.Errorf("header source %s: regtest is set and tip header %d carries mainnet's work: this is no test chain; remove regtest", spec, tip)
		}
	}
	return &Headers{Client: hc}, nil
}

// difficulty is how many times harder than the easiest mainnet target (bits
// 0x1d00ffff) the target in bits is.
func difficulty(bits uint32) float64 {
	return 0xffff / float64(bits&0x7fffff) * math.Pow(256, 0x1d-float64(bits>>24))
}

// Open builds a Chain from cfg. The settlement leg must be one that answers
// (arcade or arc): a leg with no answer cannot say a transaction was taken.
// The chain follows its header source's tip until ctx ends.
func Open(ctx context.Context, cfg Config) (*Chain, error) {
	hs, err := OpenHeaders(ctx, cfg.HeaderSource, cfg.Regtest)
	if err != nil {
		return nil, err
	}
	if w := hs.RegtestWarning(cfg.Regtest); w != "" && cfg.Note != nil {
		cfg.Note("%s", w)
	}
	if cfg.View == "" {
		return nil, fmt.Errorf("%w: no chain view", ErrConfig)
	}
	view, err := nodeapi.ParseChain(cfg.View, nodeapi.ChainOptions{Headers: hs.Client})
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
	go func() { _ = hs.Follow(ctx, 0, func(headers.Tip) {}) }()
	c := &Chain{Headers: hs, Settler: settler, Status: arcade, Txs: view, Spends: view, Note: cfg.Note}
	// Proofs holds an unmined transaction this process kept to the chain
	// view's word on its inputs: one whose input another transaction spent
	// never mines, whatever the broadcaster says.
	c.Proofs = producer.Proofs{Arcade: arcade, Source: view, Spends: view, Tx: c.Kept}
	return c, nil
}

// OpenReader is Open without a broadcaster: the header source and the chain
// view only, for a program that reads and never submits (bflow-audit). Its
// Submit refuses.
func OpenReader(ctx context.Context, cfg Config) (*Chain, error) {
	hs, err := OpenHeaders(ctx, cfg.HeaderSource, cfg.Regtest)
	if err != nil {
		return nil, err
	}
	if w := hs.RegtestWarning(cfg.Regtest); w != "" && cfg.Note != nil {
		cfg.Note("%s", w)
	}
	if cfg.View == "" {
		return nil, fmt.Errorf("%w: no chain view", ErrConfig)
	}
	view, err := nodeapi.ParseChain(cfg.View, nodeapi.ChainOptions{Headers: hs.Client})
	if err != nil {
		return nil, fmt.Errorf("chain view: %w", err)
	}
	go func() { _ = hs.Follow(ctx, 0, func(headers.Tip) {}) }()
	return &Chain{
		Headers: hs, Txs: view, Spends: view, Note: cfg.Note, ReadOnly: true,
		Proofs: producer.Proofs{Source: view, Spends: view},
	}, nil
}

// OpenWallet is a Wallet over the BRC-100 wallet at raw (jsonwallet.Open:
// json+http://127.0.0.1:PORT for a desktop wallet's JSON interface,
// http://127.0.0.1:PORT for the wallet wire). The wallet must be on this
// host: a wallet on another machine behind a gate (auth+https) is not
// taken. Nothing is asked of it here: CheckNetwork is the first question.
func OpenWallet(raw string, d keys.Deriver, budget uint64, c *Chain, note func(string, ...any)) (*Wallet, error) {
	if raw == "" || d == nil {
		return nil, fmt.Errorf("%w: wallet", ErrConfig)
	}
	if !loopbackURL(strings.TrimPrefix(raw, jsonwallet.Scheme)) {
		return nil, errors.New("wallet: this host only, json+http://127.0.0.1:PORT or http://127.0.0.1:PORT (a loopback IP literal)")
	}
	if budget == 0 {
		return nil, fmt.Errorf("%w: a wallet needs a budget above zero", ErrConfig)
	}
	w, err := jsonwallet.Open(Originator, raw, DefaultWalletTimeout)
	if err != nil {
		return nil, fmt.Errorf("wallet: %w", err)
	}
	out := &Wallet{D: d, W: w, Budget: budget, Note: note}
	if c != nil {
		out.Keep = c.Remember
	}
	return out, nil
}

// walletCheck is how long a wallet has to name its network.
const walletCheck = 15 * time.Second

// CheckNetwork asks the wallet for its network and refuses one that is not
// this chain's: a wallet knows two, the main one and any other, so with
// regtest (a test chain) it must say testnet, and mainnet without it. A
// wallet that does not answer is refused too.
func (w *Wallet) CheckNetwork(ctx context.Context, regtest bool) error {
	ctx, cancel := context.WithTimeout(ctx, walletCheck)
	defer cancel()
	r, err := w.W.GetNetwork(ctx, nil, Originator)
	want := sdkwallet.NetworkMainnet
	if regtest {
		want = sdkwallet.NetworkTestnet
	}
	switch {
	case err != nil:
		return fmt.Errorf("wallet: it does not say which network it is on (start it, and unlock it if it is locked): %w", err)
	case r == nil || r.Network == "":
		return errors.New("wallet: it does not say which network it is on")
	case r.Network != want && regtest:
		return fmt.Errorf("wallet: it is on %s, and regtest is set: a test chain is paid from a testnet wallet only", r.Network)
	case r.Network != want:
		return fmt.Errorf("wallet: it is on %s, and this chain is the main network", r.Network)
	}
	return nil
}

// ForChannel is another Wallet over the same wallet and budget, with a
// record of its own: each channel keeps its own.
func (w *Wallet) ForChannel() *Wallet {
	return &Wallet{D: w.D, W: w.W, Budget: w.Budget, Keep: w.Keep, Note: w.Note, Life: w.Life}
}

// Flags are the daemons' real-chain flags. A daemon is on a real chain when
// -header-source is given.
type Flags struct {
	Config
	WalletURL    string
	WalletBudget uint64
	// WalletClearHold is the key id of the wallet hold to drop from the
	// state file.
	WalletClearHold string
}

// Register adds the flags a role takes: every role the header source, a
// payer and a payee the broadcaster and the chain view, a payer the wallet.
func (f *Flags) Register(fs *flag.FlagSet, submits, pays bool) {
	fs.StringVar(&f.HeaderSource, "header-source", "", "run on a real chain: its SPV header source. This host's own header daemon, http://127.0.0.1:8090, is trusted (loopback only); a source on any host whose headers are checked for their work: chaintracks:URL, bhs:URL, arcade:URL (replaces -chain)")
	fs.BoolVar(&f.Regtest, "regtest", false, "with -header-source: the chain is a test chain with no work floor; headers are held to their own target, not to mainnet's floor")
	if submits {
		fs.StringVar(&f.Settle, "settle", "", "with -header-source: the broadcaster, arcade:URL or arc:URL")
		fs.StringVar(&f.View, "chain-view", "", "with -header-source: where transactions and proofs are read, for example asset:http://node.example.com:8090")
	}
	if pays {
		fs.StringVar(&f.WalletURL, "wallet", "", "with -header-source: the BRC-100 wallet that funds each leg, json+http://127.0.0.1:3321 or http://127.0.0.1:PORT (this host only)")
		fs.StringVar(&f.WalletClearHold, "wallet-clear-hold", "", "with -wallet, when resuming a state file: the key id of the hold to drop, as the wallet_held log line names it. The hold was left by a payment the wallet may have made and this payer does not hold; look into that payment first. Refused when it is not the key id of the hold on file, or when no hold is on file. What was asked so far stays counted against the budget")
		fs.Uint64Var(&f.WalletBudget, "wallet-budget", 0, "with -wallet: the most satoshis this channel may take from the wallet, counted in its state file across restarts (required; each leg takes the deposit, the funding fee and 1000)")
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
	if fl := fs.Lookup("lab-mine"); fl == nil || fl.Value.String() != "true" {
		delete(set, "lab-mine")
	}
	return f.check(set, submits, pays, labKey, func(name string) string { return "-" + name })
}

// CheckConfig is Check for a daemon that takes the same settings in a config
// file, each named as its flag with underscores (header_source): chain is
// the file's test chain, labMine its lab_mine.
func (f *Flags) CheckConfig(submits, pays bool, labKey, chain string, labMine bool) error {
	set := map[string]bool{
		"regtest": f.Regtest, "settle": f.Settle != "", "chain-view": f.View != "",
		"wallet": f.WalletURL != "", "wallet-budget": f.WalletBudget != 0, "wallet-clear-hold": f.WalletClearHold != "",
		"chain": chain != "", "lab-mine": labMine,
	}
	return f.check(set, submits, pays, labKey, func(name string) string { return strings.ReplaceAll(name, "-", "_") })
}

// check is Check over the names of the flags set; say spells a flag's name
// as the operator gave it.
func (f *Flags) check(set map[string]bool, submits, pays bool, labKey string, say func(string) string) error {
	if !f.Real() {
		for _, name := range []string{"regtest", "settle", "chain-view", "wallet", "wallet-budget", "wallet-clear-hold"} {
			if set[name] {
				return fmt.Errorf("%s needs %s", say(name), say("header-source"))
			}
		}
		return nil
	}
	if set["chain"] {
		return fmt.Errorf("%s is a local test chain; give it or %s, not both", say("chain"), say("header-source"))
	}
	if set["lab-mine"] {
		return fmt.Errorf("%s is for a local test chain; a real chain is not mined on demand", say("lab-mine"))
	}
	if labKey != "" && !f.Regtest {
		return fmt.Errorf("%s is a key anyone can derive; on a real chain it is allowed only with %s", say("lab-key"), say("regtest"))
	}
	if submits && (f.Settle == "" || f.View == "") {
		return fmt.Errorf("%s needs %s and %s", say("header-source"), say("settle"), say("chain-view"))
	}
	if set["wallet-budget"] && f.WalletURL == "" {
		return fmt.Errorf("%s needs %s: without a wallet nothing is paid and the budget means nothing", say("wallet-budget"), say("wallet"))
	}
	if pays && (f.WalletURL == "" || f.WalletBudget == 0) {
		return fmt.Errorf("%s needs %s and %s", say("header-source"), say("wallet"), say("wallet-budget"))
	}
	return nil
}
