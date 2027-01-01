// Command bflow-station runs a station with many channels (station.Host):
// one payee lane for every channel its neighbors pay it on, its own payer
// half for each neighbor it pays, and the net settlement step of every
// net-settle link each period. A neighbor whose discipline is set to prepay
// is paid, and pays, on a prepay channel each way.
//
// The host config file (JSON) names the station's key, the chain, the lane
// address, the state directory and the neighbors; a net-settle
// neighbor names the payer half: its contract (proposed when there is no
// state file yet), its state file and the neighbor's lane address. A
// neighbor's meter, when named, feeds every channel with that neighbor; the
// funded-state feed of the channels it is paid on is served on http.
//
// The chain is a local test chain (chain), or a real one (header_source):
// then the station submits through a broadcaster with an answer (settle),
// reads transactions and proofs from a chain view (chain_view), checks
// every proof against the header source, and pays each neighbor
// from a BRC-100 wallet on this host (wallet, wallet_budget). The settings
// are the flags of bflow-payer and bflow-payee under the same names.
package main

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/lightwebinc/bcommon/sigbackend"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/realchain"
	"github.com/lightwebinc/bflow/internal/station"
)

// Config is the host config file.
type Config struct {
	LabKey  string `json:"lab_key"`  // tests only: a deterministic lab identity by label
	KeyFile string `json:"key_file"` // or a 32-byte private key as hex
	Chain   string `json:"chain"`    // local test chain API and faucet (loopback)
	Listen  string `json:"listen"`   // the station's payment lane
	// HeaderSource and the settings after it run the station on a real
	// chain instead of Chain (internal/realchain.Flags, under the flags'
	// names). WalletBudget is the most satoshis each channel may take from
	// the wallet, counted in the channel's state file.
	HeaderSource string `json:"header_source"`
	Regtest      bool   `json:"regtest"`
	Settle       string `json:"settle"`
	ChainView    string `json:"chain_view"`
	Wallet       string `json:"wallet"`
	WalletBudget uint64 `json:"wallet_budget"`

	StateDir  string   `json:"state_dir"`
	Step      string   `json:"step"` // step interval (default 1s)
	Session   string   `json:"session"`
	Schedules []string `json:"schedules"`
	// TermsDir holds the agreement documents the station has (each named
	// by the SHA-256 of its bytes): a version 5 contract naming one it
	// lacks is neither proposed nor accepted.
	TermsDir string `json:"terms_dir"`
	LabMine  bool   `json:"lab_mine"`
	// HTTP serves GET /v1/funded (the channels the neighbors pay this
	// station on), GET /v1/tee, GET /metrics and POST /v1/close (the
	// operator closes a neighbor's link: bflow-station close), on a loopback
	// IP literal; empty serves none of them.
	HTTP string `json:"http"`
	// Throttle is the feed's bucket for a throttled payer (LABELED
	// EXAMPLE values; zero passes nothing while throttled).
	Throttle enforce.Throttle `json:"throttle"`
	// Escalations, when set, records a delinquent channel's escalation
	// (enforce.RecordEscalator), which applies the contract's
	// delinquency_action. Without it a channel lapsed past
	// max_unsettled_periods still goes delinquent, recorded nowhere, and
	// keeps its lapse_action (for example throttled), never the
	// delinquency_action; a prepay channel then stays there until a new
	// commitment, as with it.
	Escalations string `json:"escalations"`
	// EvidenceRetain is how long a period's evidence is kept past the
	// floor of the channel's specification (station.ParseRetention: "0"
	// or empty collects at the floor, "144b" adds blocks of burial, "720h"
	// or "30d" time after the dispute window, "forever" keeps everything).
	// EvidenceCollectEvery is how often the collector runs (a duration;
	// empty: 1h; negative: never). ReorgMargin is the blocks past
	// confirmation_depth a settling transaction is buried first (0: 6; at
	// least 6).
	EvidenceRetain       string     `json:"evidence_retain"`
	EvidenceCollectEvery string     `json:"evidence_collect_every"`
	ReorgMargin          uint32     `json:"reorg_margin"`
	Neighbors            []Neighbor `json:"neighbors"`
}

// Neighbor is one neighbor in the host config file.
type Neighbor struct {
	Name     string `json:"name"`
	Key      string `json:"key"`
	Relation string `json:"relation"`
	Standing bool   `json:"standing"`
	// Discipline is how the link settles: "prepay" (each station pays the
	// other ahead on a channel of its own) or "net-settle". Empty keeps the
	// relation's own: a customer without standing prepays and is not paid,
	// every other neighbor net-settles. Both stations set the same.
	Discipline  string `json:"discipline"`
	ScheduleRef string `json:"schedule_ref"`
	Pays        *Pays  `json:"pays"`
	// Meter is the meter of every channel with this neighbor, in
	// station.MeterSpec's forms (bgw-tap:<url> or flow5-tap:<url> for a
	// bgateway tap); a tap's reader keeps only the contract's subjects.
	Meter string `json:"meter"`
	// MaxBytesPerSecond is the most of the neighbor's traffic this station
	// carries in each billed direction (a port's speed, a shaper's rate).
	// It is enforced nowhere here: it gives a net-settle neighbor's worst
	// unpaid debt in satoshis (the start-up line and /metrics).
	MaxBytesPerSecond uint64 `json:"max_bytes_per_second"`
}

// prepays reports whether the link is set to prepay both ways.
func (n Neighbor) prepays() bool { return n.Discipline == contract.DisciplinePrepay }

// Pays is this station's payer half to a neighbor it pays.
type Pays struct {
	Contract string `json:"contract"` // proposed when State does not exist yet
	State    string `json:"state"`
	Addr     string `json:"addr"` // the neighbor's payment lane
	// Deposit, RefundBlocks and WalletBudget are for a neighbor whose
	// discipline is set to prepay: the satoshis of each leg and the blocks
	// until its refund, as bflow-payer's flags (0: the defaults there), and
	// the most this channel may take from the wallet (0: wallet_budget).
	Deposit      uint64 `json:"deposit"`
	RefundBlocks uint32 `json:"refund_blocks"`
	WalletBudget uint64 `json:"wallet_budget"`
}

// holds reports whether the neighbor's payer half has the wallet hold at
// keyID in its state file.
func (n Neighbor) holds(keyID string) bool {
	return keyID != "" && n.Pays != nil && station.HoldsWalletHold(n.Pays.State, keyID)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if len(os.Args) > 1 && os.Args[1] == "close" {
		os.Exit(closeCmd(ctx, os.Args[2:], os.Stdout, os.Stderr))
	}
	fs := flag.NewFlagSet("bflow-station", flag.ExitOnError)
	path := fs.String("config", "", "host config file (JSON)")
	clearHold := fs.String("wallet-clear-hold", "", "for one start, on a real chain: the key id of a wallet hold to drop, as the wallet_held log line names it, from the one channel whose state file holds it. The hold was left by a payment the wallet may have made and this station does not hold; look into that payment first. Refused when no state file holds it. What was asked so far stays counted against the budget")
	_ = fs.Parse(os.Args[1:])
	os.Exit(run(ctx, *path, *clearHold, os.Stderr))
}

// half is an attached payer half and its lane.
type half struct {
	name string
	addr string
	st   *station.Station
	link *station.Link
	dial chan dialed // the dial out; nil for none
}

type dialed struct {
	link *station.Link
	err  error
}

// redial keeps the half's lane up without waiting for the neighbor: a dial
// runs on its own, one at a time, and a later call takes its result.
func (x *half) redial(ctx context.Context, say func(string, ...any)) {
	if x.link != nil {
		select {
		case <-x.link.Done():
			x.link.Close()
			x.link = nil
			say("neighbor %s: lane closed, redialing", x.name)
		default:
			return
		}
	}
	if x.dial != nil {
		select {
		case d := <-x.dial:
			x.dial = nil
			if d.err == nil {
				x.link = d.link
				say("neighbor %s: connected to %s", x.name, x.addr)
				return
			}
			say("neighbor %s: connect: %v", x.name, d.err)
		default:
			return
		}
	}
	x.dial = make(chan dialed, 1)
	go func(out chan<- dialed) {
		l, err := x.st.Connect(ctx, x.addr)
		out <- dialed{l, err}
	}(x.dial)
}

// close ends the half's lane, and a dial still out (its context has ended).
func (x *half) close() {
	if x.dial != nil {
		if d := <-x.dial; d.err == nil {
			d.link.Close()
		}
		x.dial = nil
	}
	if x.link != nil {
		x.link.Close()
	}
}

// chainOf is the station's chain and the wallet each channel gets, one a
// channel (nil for none): on a real chain each keeps its own record of
// what it was asked, in that channel's state file. Neither a real chain nor
// a wallet makes a step wait (realchain.Paced, Wallet.Life): their calls
// are the daemon's own and end with ctx. wallet takes the channel's budget
// (0: wallet_budget).
func chainOf(ctx context.Context, cfg *Config, real *realchain.Flags, d keys.Deriver, say func(string, ...any)) (chain station.Chain, wallet func(budget uint64) station.Wallet, err error) {
	if !real.Real() {
		client, err := labchain.NewClient(cfg.Chain)
		if err != nil {
			return nil, nil, err
		}
		faucet, err := station.NewFaucetClient(cfg.Chain)
		if err != nil {
			return nil, nil, err
		}
		return client, func(uint64) station.Wallet { return &station.LabWallet{D: d, F: faucet} }, nil
	}
	real.Note = say
	rc, err := realchain.Open(ctx, real.Config)
	if err != nil {
		return nil, nil, err
	}
	paced := realchain.Pace(ctx, rc)
	if real.WalletURL == "" {
		return paced, nil, nil
	}
	w, err := realchain.OpenWallet(real.WalletURL, real.Regtest, d, real.WalletBudget, rc, say)
	if err != nil {
		return nil, nil, err
	}
	if err := w.CheckNetwork(ctx); err != nil {
		return nil, nil, err
	}
	w.Life = ctx
	return paced, func(budget uint64) station.Wallet {
		if budget == 0 {
			return w.ForChannel()
		}
		return w.WithBudget(budget)
	}, nil
}

func run(ctx context.Context, path, clearHold string, log io.Writer) int {
	say := func(format string, a ...any) { _, _ = fmt.Fprintf(log, "bflow-station: "+format+"\n", a...) }
	cfg, err := load(path)
	if err != nil {
		say("%v", err)
		return 2
	}
	real := realchain.Flags{
		Config:    realchain.Config{HeaderSource: cfg.HeaderSource, Regtest: cfg.Regtest, Settle: cfg.Settle, View: cfg.ChainView},
		WalletURL: cfg.Wallet, WalletBudget: cfg.WalletBudget, WalletClearHold: clearHold,
	}
	if clearHold != "" && !real.Real() {
		say("-wallet-clear-hold is for a wallet on a real chain (header_source); this config is on a local test chain, whose wallet keeps no hold")
		return 2
	}
	pays := slices.ContainsFunc(cfg.Neighbors, func(n Neighbor) bool { return n.Pays != nil })
	if err := real.CheckConfig(true, pays, cfg.LabKey, cfg.Chain, cfg.LabMine); err != nil {
		say("config: %v", err)
		return 2
	}
	if clearHold != "" && cfg.Wallet == "" {
		say("-wallet-clear-hold names a hold of the config's wallet, and it names none")
		return 2
	}
	sigbackend.InstallBest()
	every := time.Second
	if cfg.Step != "" {
		if every, err = time.ParseDuration(cfg.Step); err != nil || every <= 0 {
			say("step %q", cfg.Step)
			return 2
		}
	}
	if real.Real() && every > maxStep {
		say("step %s: at most %s on a real chain: a neighbor's payments and the header tip are read once a step", every, maxStep)
		return 2
	}
	payeeDir := filepath.Join(cfg.StateDir, "payee")
	for _, n := range cfg.Neighbors {
		if n.Pays == nil {
			continue
		}
		if inside(payeeDir, n.Pays.State) {
			say("neighbor %s: %s is inside %s, the payee channels' directory", n.Name, n.Pays.State, payeeDir)
			return 2
		}
	}
	unlock, err := station.LockStateDir(payeeDir)
	if err != nil {
		say("%v", err)
		return 2
	}
	defer unlock()
	d, err := station.LoadDeriver(cfg.KeyFile, cfg.LabKey)
	if err != nil {
		say("%v", err)
		return 2
	}
	sch, err := station.LoadSchedules(cfg.Schedules)
	if err != nil {
		say("%v", err)
		return 2
	}
	chain, wallet, err := chainOf(ctx, cfg, &real, d, say)
	if err != nil {
		say("%v", err)
		return 2
	}
	logEv := func(role contract.Role, ch string, e station.Event) {
		say("%s %s %.8s %-20s %s", e.At, role, ch, e.Kind, e.Detail)
	}
	terms, err := station.LoadTerms(cfg.TermsDir)
	if err != nil {
		say("%v", err)
		return 2
	}
	pol := station.Policy{MineOnBroadcast: cfg.LabMine, StepInterval: every, ReorgMargin: cfg.ReorgMargin}
	if pol.Retain, err = station.ParseRetention(cfg.EvidenceRetain); err != nil {
		say("evidence_retain: %v", err)
		return 2
	}
	if cfg.EvidenceCollectEvery != "" {
		if pol.CollectEvery, err = time.ParseDuration(cfg.EvidenceCollectEvery); err != nil {
			say("evidence_collect_every: %v", err)
			return 2
		}
	}
	if m := cfg.ReorgMargin; m != 0 && (m < station.MinReorgMargin || m > 1_000) {
		say("reorg_margin %d: want 6 to 1000", m)
		return 2
	}
	base := station.Config{Deriver: d, Schedules: sch, Chain: chain, Session: cfg.Session, Terms: terms,
		Policy: pol, Log: logEv}
	hc := station.HostConfig{StateDir: payeeDir, Payee: base}
	if real.Real() {
		if wallet != nil { // owed credit returns, as bflow-payee
			hc.Payee.NewWallet = func() station.Wallet { return wallet(0) }
		}
		// The hold to clear is one channel's: a payer half's, or else one
		// the payee server must find (it refuses a hold no channel has).
		if !slices.ContainsFunc(cfg.Neighbors, func(n Neighbor) bool { return n.holds(clearHold) }) {
			hc.Payee.ClearWalletHold = clearHold
		}
	}
	mt := newMeters(cfg.Neighbors, say)
	hc.Payee.Policy.AcceptContract, hc.Payee.Policy.MeterServes = mt.accept, mt.serves
	board := enforce.NewBoard(cfg.Throttle, time.Now)
	// No feed until every channel is restored: a feed served before would
	// read restored channels as unfunded.
	board.Hold()
	hc.Payee.Board = board
	if cfg.Escalations != "" {
		hc.Payee.Escalator = &enforce.RecordEscalator{Path: cfg.Escalations}
	}
	for _, n := range cfg.Neighbors {
		k, err := keys.ParsePubKeyHex(n.Key)
		if err != nil {
			say("neighbor %s: %v", n.Name, err)
			return 2
		}
		hc.Neighbors = append(hc.Neighbors, station.Neighbor{Name: n.Name, Key: k, Relation: n.Relation, Standing: n.Standing, Prepay: n.prepays(), ScheduleRef: n.ScheduleRef})
	}
	h, err := station.NewHost(ctx, hc)
	if err != nil {
		say("%v", err)
		return 2
	}
	defer h.Close()
	board.Ready()
	var halves []*half
	ctx, stop := context.WithCancel(ctx)
	defer func() {
		stop() // a dial still out ends
		for _, x := range halves {
			x.close()
		}
	}()
	for _, n := range cfg.Neighbors {
		if n.Pays == nil {
			warnLeft(cfg, path, n, say)
			continue
		}
		pc := base
		pc.Role, pc.NetSettle = contract.RolePayer, !n.prepays()
		pc.Policy.MeterServes = func(c *contract.Contract) error { return station.MeterServes(n.Meter, c) }
		pc.Wallet = wallet(n.Pays.WalletBudget)
		if n.prepays() {
			pc.Policy.PrepaidLink = true
			pc.Policy.DepositSat, pc.Policy.RefundBlocks = n.Pays.Deposit, n.Pays.RefundBlocks
			if real.Real() {
				pc.WalletBudgetSat = cmp.Or(n.Pays.WalletBudget, cfg.WalletBudget)
			}
		}
		if n.holds(clearHold) {
			pc.ClearWalletHold = clearHold
		}
		pc.StatePath = n.Pays.State
		// The payer half's state file is this process's alone while it
		// runs (as for bflow-payer and bflow-claim): two processes on one
		// file would each fund and sign over the other.
		release, err := station.LockState(n.Pays.State)
		if err != nil {
			say("neighbor %s: %s: %v", n.Name, n.Pays.State, err)
			return 2
		}
		defer release()
		if code := unsettled(h, n, say); code != 0 {
			return code
		}
		var st *station.Station
		_, serr := os.Stat(n.Pays.State)
		switch {
		case serr == nil:
			if st, err = station.Restore(ctx, pc); err != nil {
				say("neighbor %s: resume: %v", n.Name, err)
				return 1
			}
			say("neighbor %s: resumed channel %s", n.Name, st.Channel())
		case !errors.Is(serr, fs.ErrNotExist):
			say("neighbor %s: state: %v", n.Name, serr)
			return 1
		default:
			if pc.Contract, err = station.LoadContract(n.Pays.Contract); err != nil {
				say("neighbor %s: contract: %v", n.Name, err)
				return 2
			}
			if pc.Contract.NetSettle() == n.prepays() {
				want := contract.DisciplineNetSettle
				if n.prepays() {
					want = contract.DisciplinePrepay
				}
				say("neighbor %s: the link is set to %s and pays.contract is %s: both must have one discipline", n.Name, want, pc.Contract.Arrangement.Discipline)
				return 2
			}
			if err := station.MeterServes(n.Meter, pc.Contract); err != nil {
				say("neighbor %s: contract: %v", n.Name, err)
				return 2
			}
			if st, err = station.NewPayer(pc); err != nil {
				say("neighbor %s: %v", n.Name, err)
				return 2
			}
			say("neighbor %s: proposing channel %s", n.Name, st.Channel())
		}
		if err := h.Attach(n.Name, st); err != nil {
			say("%v", err)
			return 2
		}
		if n.prepays() {
			need, line := st.LegNeedSat(), ""
			if b := pc.WalletBudgetSat; b != 0 {
				if asked := st.WalletAskedSat(); asked == 0 {
					line = fmt.Sprintf("; the wallet budget of %d sat covers %d legs over the channel's life", b, b/need)
				} else {
					line = fmt.Sprintf("; of the wallet budget of %d sat, %d sat is taken already, and the rest covers %d more legs over the channel's life", b, asked, (b-min(asked, b))/need)
				}
			}
			say("neighbor %s (%s, both ways): each leg takes %d sat from the wallet%s", n.Name, contract.DisciplinePrepay, need, line)
		}
		halves = append(halves, &half{name: n.Name, addr: n.Pays.Addr, st: st})
	}
	if err := h.Server().Listen(cfg.Listen); err != nil {
		say("%v", err)
		return 2
	}
	debts := &debts{h: h, ns: cfg.Neighbors, throttle: cfg.Throttle, escalates: cfg.Escalations != "", say: say, said: map[string]string{}}
	debts.report(true)
	if cfg.HTTP != "" {
		ln, err := labchain.Listen(cfg.HTTP)
		if err != nil {
			say("http: %v", err)
			return 2
		}
		mux := http.NewServeMux()
		mux.Handle("/v1/funded", board.Handler())
		mux.Handle("/v1/tee", h.Server().TeeHandler())
		token, err := closeToken(path, true)
		if err != nil {
			say("close token: %v", err)
			return 2
		}
		mux.Handle("/v1/close", closeHandler(h, token, say))
		mux.Handle("GET /metrics", metrics(h, debts))
		srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		defer func() { _ = srv.Close() }()
		go func() { _ = srv.Serve(ln) }()
		say("funded-state feed at http://%s/v1/funded", ln.Addr())
	}
	say("listening on %s, %d neighbors, step %s, signature backend %s", h.Server().Addr(), len(cfg.Neighbors), every, sigbackend.Name())
	t := time.NewTicker(every)
	defer t.Stop()
	lastErr := map[string]string{}
	for {
		// Looked at before each pass: the select below may take a tick
		// although the context has ended too.
		if ctx.Err() != nil {
			h.CollectWallets(station.StopWait)
			say("stopped")
			return 0
		}
		mt.feed(ctx, h.Server().Stations(), halves)
		for _, x := range halves {
			x.redial(ctx, say)
		}
		if err := h.Step(ctx); err != nil && ctx.Err() == nil {
			say("%v", err)
		}
		debts.report(false)
		for _, v := range h.Neighbors() {
			if v.LastErr != lastErr[v.Name] {
				if v.LastErr == "" {
					say("neighbor %s: recovered", v.Name)
				} else {
					say("neighbor %s: %s", v.Name, v.LastErr)
				}
				lastErr[v.Name] = v.LastErr
			}
		}
		select {
		case <-ctx.Done():
		case <-t.C:
		}
	}
}

// maxStep is the longest step interval on a real chain. A service that is
// slow is read by the step after the one that asked it, and the gate, the
// header tip and every payment follow the steps.
const maxStep = 30 * time.Second

// unsettled refuses to start while a payer state file to this neighbor
// other than pays.state still has a period not final: the daemon steps
// one channel per neighbor, so that file's period would never finish.
// Changing channels is: close the link, run on the old pays.state until
// its ledger is final, then point pays.state at a new path. It scans only
// the directory pays.state is in (a file elsewhere is not seen), comparing
// paths with symbolic links resolved, so a link to pays.state is
// pays.state.
func unsettled(h *station.Host, n Neighbor, say func(string, ...any)) int {
	k, err := keys.ParsePubKeyHex(n.Key)
	if err != nil {
		say("neighbor %s: %v", n.Name, err)
		return 2
	}
	key := keys.PubKeyHex(k)
	listed := map[string]bool{}
	if a, err := resolve(n.Pays.State); err == nil {
		listed[a] = true
	}
	dir := filepath.Dir(n.Pays.State)
	ents, err := os.ReadDir(dir)
	if err != nil {
		say("neighbor %s: %v", n.Name, err)
		return 1
	}
	for _, e := range ents {
		f := filepath.Join(dir, e.Name())
		r, err := resolve(f)
		if e.IsDir() || !strings.HasSuffix(f, ".json") || err != nil || listed[r] {
			continue
		}
		ns, err := station.StateNet(f)
		if err != nil || ns.Role != contract.RolePayer || ns.Payee != key {
			continue
		}
		if n.Discipline != "" && (n.prepays() || ns.Discipline == contract.DisciplinePrepay) {
			if code := prepaidLeft(n, f, ns, say); code != 0 {
				return code
			}
			continue
		}
		if ns.Open > 0 {
			say("neighbor %s: %s pays this neighbor and has %d periods not final: wait until that channel settles (run with it as pays.state) before starting another", n.Name, f, ns.Open)
			return 2
		}
		if !ns.Closed {
			say("neighbor %s: %s pays this neighbor and is not closed: close that channel and wait until it settles (run with it as pays.state) before starting another", n.Name, f)
			return 2
		}
		if ns.DepositsOut > 0 {
			say("neighbor %s: WARNING: %s has closed and may still have a deposit out on %d legs, which comes back only while it runs", n.Name, f, ns.DepositsOut)
		}
		// Closed and final, but a crash between the two halves' close
		// saves can leave its paid half open: finish that close.
		if h.ClosePaidOf(ns.Channel) {
			say("neighbor %s: closed the paid half paired with %s (its payer half closed)", n.Name, f)
		}
	}
	return 0
}

// prepaidLeft is unsettled for a payer file of a prepay channel, or a file
// of either kind beside a prepaid link's: 2 while deposits may be out in it,
// or while it is open and another discipline's.
func prepaidLeft(n Neighbor, f string, ns station.NetState, say func(string, ...any)) int {
	switch {
	case ns.DepositsOut > 0:
		say("neighbor %s: %s pays this neighbor and may still have a deposit out on %d legs: run with it as pays.state (and the discipline it has) until each is settled or refunded, before starting another", n.Name, f, ns.DepositsOut)
		return 2
	case ns.Open > 0 || (!ns.Closed && !ns.Unstarted):
		say("neighbor %s: %s pays this neighbor and is not closed: close that channel and wait until it has ended (run with it as pays.state, and the discipline it has) before starting another", n.Name, f)
		return 2
	case ns.CreditDue > 0:
		say("neighbor %s: WARNING: %s has closed and the neighbor still owes it %d sat of credit, which comes back only while it runs", n.Name, f, ns.CreditDue)
	}
	return 0
}

// warnLeft names the payer files to n, a neighbor with no pays, that still
// have a deposit out or an open channel: nothing here runs them. It looks
// where such a file would be: in state_dir, beside the config and beside the
// other neighbors' pays.state.
func warnLeft(cfg *Config, path string, n Neighbor, say func(string, ...any)) {
	k, err := keys.ParsePubKeyHex(n.Key)
	if err != nil {
		return // refused before
	}
	dirs := []string{cfg.StateDir, filepath.Dir(path)}
	for _, o := range cfg.Neighbors {
		if o.Pays != nil {
			dirs = append(dirs, filepath.Dir(o.Pays.State))
		}
	}
	seen := map[string]bool{}
	for _, dir := range dirs {
		files, err := filepath.Glob(filepath.Join(dir, "*.json"))
		if err != nil || dir == "" {
			continue
		}
		for _, f := range files {
			r, err := resolve(f)
			if err != nil || seen[r] {
				continue
			}
			seen[r] = true
			ns, err := station.StateNet(f)
			if err != nil || ns.Role != contract.RolePayer || ns.Payee != keys.PubKeyHex(k) {
				continue
			}
			switch {
			case ns.DepositsOut > 0:
				say("neighbor %s: WARNING: this config has no pays for it, and %s may still have a deposit out on %d legs, which comes back only while that file is run: put pays back until each is settled or refunded", n.Name, f, ns.DepositsOut)
			case !ns.Closed && !ns.Unstarted:
				say("neighbor %s: WARNING: this config has no pays for it, and the channel in %s is not closed: put pays back and close it", n.Name, f)
			}
		}
	}
}

// resolve is path with its directory's symbolic links resolved (the file
// itself may not exist yet).
func resolve(path string) (string, error) {
	a, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	if r, err := filepath.EvalSymlinks(a); err == nil {
		return r, nil
	}
	dir, err := resolve(filepath.Dir(a)) // ends at the root, which resolves
	if err != nil {
		return a, err
	}
	return filepath.Join(dir, filepath.Base(a)), nil
}

// inside reports whether path lies in dir, symbolic links resolved.
func inside(dir, path string) bool {
	a, err1 := resolve(dir)
	b, err2 := resolve(path)
	if err1 != nil || err2 != nil {
		return false
	}
	rel, err := filepath.Rel(a, b)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// load reads and checks the host config file.
func load(path string) (*Config, error) {
	if path == "" {
		return nil, errors.New("-config is required")
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var cfg Config
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	switch {
	case cfg.Chain == "" && cfg.HeaderSource == "":
		return nil, errors.New("config: chain (a local test chain) or header_source (a real chain) is required")
	case cfg.Listen == "":
		return nil, errors.New("config: listen is required")
	case cfg.StateDir == "":
		return nil, errors.New("config: state_dir is required")
	}
	for _, n := range cfg.Neighbors {
		if p := n.Pays; p != nil && (p.State == "" || p.Addr == "") {
			return nil, fmt.Errorf("config: neighbor %s: pays needs state and addr", n.Name)
		}
		if err := n.checkDiscipline(cfg.HeaderSource != ""); err != nil {
			return nil, fmt.Errorf("config: neighbor %s: %w", n.Name, err)
		}
		// The meter's kind is checked here; the rest against each
		// channel's contract when the channel is first seen.
		switch kind, _, _ := strings.Cut(n.Meter, ":"); kind {
		case "", "none", "usagerecord", "bgw-tap", "flow5-tap", "flow5":
		default:
			return nil, fmt.Errorf("config: neighbor %s: unknown meter %q", n.Name, kind)
		}
	}
	return &cfg, nil
}

// checkDiscipline refuses a discipline that is unknown or contradicts the
// relation, and prepay settings on a link that does not prepay.
func (n Neighbor) checkDiscipline(real bool) error {
	switch n.Discipline {
	case "":
	case contract.DisciplinePrepay:
		if n.Standing {
			return errors.New("discipline prepay: a customer with standing net-settles; leave standing out")
		}
		if n.MaxBytesPerSecond != 0 {
			return errors.New("max_bytes_per_second is for a neighbor that net-settles: one that prepays runs up no debt")
		}
	case contract.DisciplineNetSettle:
		if n.Relation == station.RelationCustomer && !n.Standing {
			return errors.New("discipline net-settle: a customer net-settles only with standing")
		}
	default:
		return fmt.Errorf("discipline %q: want %s or %s", n.Discipline, contract.DisciplinePrepay, contract.DisciplineNetSettle)
	}
	p := n.Pays
	switch {
	case p == nil:
		return nil
	case !n.prepays() && (p.Deposit != 0 || p.RefundBlocks != 0 || p.WalletBudget != 0):
		return errors.New("pays: deposit, refund_blocks and wallet_budget need discipline prepay")
	case p.WalletBudget != 0 && !real:
		return errors.New("pays: wallet_budget needs header_source")
	}
	return nil
}

// meters feeds each channel with a neighbor from that neighbor's meter: one
// adapter per channel, made when the channel is first seen. One that cannot
// be made is tried again every step; until it is made the channel has no
// meter (station.SetNoMeter: its gate is closed).
type meters struct {
	spec map[string]string // neighbor key: meter spec
	name map[string]string // neighbor key: name
	by   map[string]*station.Poller
	say  func(string, ...any)
}

func newMeters(ns []Neighbor, say func(string, ...any)) *meters {
	m := &meters{spec: map[string]string{}, name: map[string]string{}, by: map[string]*station.Poller{}, say: say}
	for _, n := range ns {
		k, err := keys.ParsePubKeyHex(n.Key)
		if err != nil || n.Meter == "" {
			continue
		}
		m.spec[keys.PubKeyHex(k)], m.name[keys.PubKeyHex(k)] = n.Meter, n.Name
	}
	return m
}

// accept is the payee's contract policy: a contract the neighbor's meter
// cannot serve is refused, as it would never be counted.
func (m *meters) accept(c *contract.Contract) (string, *contract.Contract) {
	payer := c.Parties.Payer.IdentityKey
	if err := station.MeterServes(m.spec[payer], c); err != nil {
		m.say("neighbor %s: refused the proposal of channel %.8s: %v", m.name[payer], c.ChannelID, err)
		return station.RefuseNoMeter, nil
	}
	return "", nil
}

// serves reports why the meter of the neighbor that pays on c cannot serve c.
func (m *meters) serves(c *contract.Contract) error {
	return station.MeterServes(m.spec[c.Parties.Payer.IdentityKey], c)
}

// feed polls the meter of every channel a neighbor pays this station on
// (keyed by its payer) and of every payer half (keyed by its payee). A meter
// that does not answer holds up nothing (station.Poller).
func (m *meters) feed(ctx context.Context, paid []*station.Station, halves []*half) {
	if len(m.spec) == 0 {
		return
	}
	for _, st := range paid {
		m.one(ctx, st, st.Contract().Parties.Payer.IdentityKey)
	}
	for _, x := range halves {
		m.one(ctx, x.st, x.st.Contract().Parties.Payee.IdentityKey)
	}
}

func (m *meters) one(ctx context.Context, st *station.Station, neighbor string) {
	spec, ok := m.spec[neighbor]
	if !ok {
		return
	}
	id := st.Channel().String()
	if m.by[id] == nil {
		a, err := station.MeterSpec(spec, st.Contract(), time.Now)
		if err != nil {
			st.SetNoMeter(err.Error())
			return
		}
		m.by[id] = station.NewPoller(a)
		st.SetNoMeter("")
	}
	if _, err := m.by[id].Feed(ctx, func(r meter.Reading) error { _, err := st.Ingest(r); return err }); err != nil {
		m.say("neighbor %s: meter %.8s: %v", m.name[neighbor], id, err)
	}
}

// closeRequest is the body of POST /v1/close.
type closeRequest struct {
	Neighbor string `json:"neighbor"`
	Reason   string `json:"reason"`
}

// closeReply is its answer.
type closeReply struct {
	Neighbor string `json:"neighbor"`
	Channel  string `json:"channel,omitempty"` // this station's payer half
	// Closed: the payer half has closed; on a link prepaid both ways, both
	// halves, and nothing of this station waits for the chain any more.
	Closed bool `json:"closed"`
	// Waiting is what such a link, its halves closed, still waits for: the
	// station must go on running until it is empty and Closed is true.
	Waiting string `json:"waiting,omitempty"`
	// Unpaid is what a closed link holds that is not paid yet.
	Unpaid string `json:"unpaid,omitempty"`
	Error  string `json:"error,omitempty"`
}

// closeHandler serves POST /v1/close: the host closes the named
// neighbor's link (station.Host.CloseNeighbor), which names the final
// period and settles the net position through it; the link closes once
// that period is recorded and paid, in the daemon's later steps. On a link
// that prepays both ways each half closes on its own, and one the neighbor
// has not accepted yet ends with nothing signed. 404 for an unknown
// neighbor, 409 for one that cannot close (a customer that prepays, a
// net-settle payer half the neighbor has not accepted yet, a link already
// closed).
//
// Only the operator may close: the request must carry the token in the
// 0600 file next to the config (<config>.token) as a bearer, compared in
// constant time; a body other than application/json, a Host that is not a
// loopback IP literal and any Origin header are refused before it is
// read, so a web page cannot fire it (cross-site request forgery). The
// request only puts the close on file and tells the neighbor: it pays
// nothing and asks no wallet, so closeTimeout bounds no more than its wait
// for a step to end.
func closeHandler(h *station.Host, token string, say func(string, ...any)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		if why := refuseControl(req, token); why != "" {
			code := http.StatusForbidden
			if why == "token" {
				code = http.StatusUnauthorized
			}
			http.Error(w, why, code)
			return
		}
		ctx, cancel := context.WithTimeout(req.Context(), closeTimeout)
		defer cancel()
		var cr closeRequest
		dec := json.NewDecoder(io.LimitReader(req.Body, 4096))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&cr); err != nil || cr.Neighbor == "" {
			http.Error(w, "body: {\"neighbor\": name, \"reason\": text}", http.StatusBadRequest)
			return
		}
		rep := closeReply{Neighbor: cr.Neighbor}
		code := http.StatusOK
		known := false
		for _, v := range h.Neighbors() {
			if v.Name == cr.Neighbor {
				known, rep.Channel = true, v.Pays
			}
		}
		if !known {
			code, rep.Error = http.StatusNotFound, "no neighbor "+cr.Neighbor
		} else if err := h.CloseNeighbor(ctx, cr.Neighbor, cr.Reason); err != nil {
			code, rep.Error = http.StatusConflict, err.Error()
			if !errors.Is(err, station.ErrConfig) && !errors.Is(err, station.ErrNotYet) {
				code = http.StatusInternalServerError
			}
		}
		if sv, ok := h.Link(cr.Neighbor); ok {
			in := sv.Pays.Info()
			rep.Channel, rep.Closed = in.Channel, in.Closed
			if in.Closed {
				rep.Unpaid = in.Unpaid()
			}
		} else {
			rep.Closed, rep.Waiting = h.PrepaidClosed(cr.Neighbor), h.PrepaidWaits(cr.Neighbor)
		}
		if rep.Error == "" {
			say("neighbor %s: close requested (%s): the link closes once its final period is recorded and paid", cr.Neighbor, cr.Reason)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(rep)
	})
}

// closeTimeout bounds one close request.
const closeTimeout = 30 * time.Second

// refuseControl is why a control request is refused, or "".
func refuseControl(req *http.Request, token string) string {
	if req.Header.Get("Origin") != "" {
		return "origin"
	}
	if mt, _, _ := strings.Cut(req.Header.Get("Content-Type"), ";"); strings.TrimSpace(strings.ToLower(mt)) != "application/json" {
		return "content type"
	}
	host, _, err := net.SplitHostPort(req.Host)
	if err != nil {
		host = req.Host
	}
	if ip, err := netip.ParseAddr(strings.Trim(host, "[]")); err != nil || !ip.IsLoopback() {
		return "host"
	}
	got, ok := strings.CutPrefix(req.Header.Get("Authorization"), "Bearer ")
	if !ok || subtle.ConstantTimeCompare([]byte(got), []byte(token)) != 1 {
		return "token"
	}
	return ""
}

// closeToken is the control token in <config>.token: made (32 random
// bytes, hex, mode 0600) when create is set and the file does not exist;
// refused when it is a symbolic link or not a regular file, readable by
// group or others, or owned by another user.
func closeToken(config string, create bool) (string, error) {
	path := config + ".token"
	if create {
		var b [32]byte
		if _, err := rand.Read(b[:]); err != nil {
			return "", err
		}
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0o600)
		if err == nil {
			_, werr := f.WriteString(hex.EncodeToString(b[:]) + "\n")
			if cerr := f.Close(); werr == nil {
				werr = cerr
			}
			if werr != nil {
				return "", werr
			}
		} else if !errors.Is(err, fs.ErrExist) {
			return "", err
		}
	}
	// The checks are on the file opened, never on the path: a link is not
	// followed, and the file read is the one whose mode and owner passed.
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil {
		return "", err
	}
	if !fi.Mode().IsRegular() {
		return "", fmt.Errorf("%s: not a regular file", path)
	}
	if fi.Mode().Perm()&0o077 != 0 {
		return "", fmt.Errorf("%s: mode %v, want 0600 or tighter", path, fi.Mode().Perm())
	}
	if st, ok := fi.Sys().(*syscall.Stat_t); !ok || int(st.Uid) != os.Getuid() {
		return "", fmt.Errorf("%s: not owned by this user (uid %d)", path, os.Getuid())
	}
	b, err := io.ReadAll(io.LimitReader(f, 4096))
	if err != nil {
		return "", err
	}
	t := strings.TrimSpace(string(b))
	if len(t) < 32 {
		return "", fmt.Errorf("%s: token too short", path)
	}
	return t, nil
}

// closeCmd is bflow-station close: it asks a running station (its http
// address) to close a neighbor's link.
func closeCmd(ctx context.Context, args []string, out, log io.Writer) int {
	fs := flag.NewFlagSet("bflow-station close", flag.ContinueOnError)
	fs.SetOutput(log)
	addr := fs.String("http", "", "the running station's http address (its config's http)")
	config := fs.String("config", "", "the running station's host config (its control token is <config>.token)")
	name := fs.String("neighbor", "", "the neighbor whose link closes")
	reason := fs.String("reason", "operator", "the close reason, recorded on the channel")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *addr == "" || *name == "" || *config == "" {
		_, _ = fmt.Fprintln(log, "bflow-station close: -http, -config and -neighbor are required")
		return 2
	}
	token, err := closeToken(*config, false)
	if err != nil {
		_, _ = fmt.Fprintf(log, "bflow-station close: %v\n", err)
		return 2
	}
	body, _ := json.Marshal(closeRequest{Neighbor: *name, Reason: *reason})
	cctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	req, err := http.NewRequestWithContext(cctx, http.MethodPost, "http://"+*addr+"/v1/close", bytes.NewReader(body))
	if err != nil {
		_, _ = fmt.Fprintf(log, "bflow-station close: %v\n", err)
		return 2
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		_, _ = fmt.Fprintf(log, "bflow-station close: %v\n", err)
		return 1
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode != http.StatusOK {
		_, _ = fmt.Fprintf(log, "bflow-station close: %s: %s", resp.Status, b)
		return 1
	}
	_, _ = out.Write(b)
	return 0
}
