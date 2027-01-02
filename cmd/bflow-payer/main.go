// Command bflow-payer runs a payer station: it proposes a contract, funds
// legs from its wallet (the refund counter-signed first), meters what it
// receives, reconciles with the payee, signs cumulative commitments (the
// reconciled floor plus bounded headroom: payment leads service),
// SPV-verifies every settlement, refunds a leg whose payee vanished, and
// closes. In bound mode the payer is the consumer (or a publisher); in
// sovereign mode it is a station paying for the carriage it receives.
//
//	bflow-payer -lab-key payer -contract proposal.json -payee 127.0.0.1:9600 \
//	    -chain 127.0.0.1:18332 -state payer.json -meter usagerecord:received.jsonl
//
// The state file is written atomically after every step and message; with
// an existing state file the payer resumes (the -contract flag is then
// ignored). A state file whose channel is closed is refused with
// -contract: a new contract needs a new state file. Without -contract it
// resumes, sees the channel closed and exits. While a leg may still hold
// its deposit it runs on after the close, or starts on the closed file
// again, until the refund is mined to depth. While the payee has yet to
// return credit it does the same, for at most -credit-wait. Exit status: 0
// closed, 3 closed with credit still due, 1 or 2 on an error.
//
// By default the chain is the local test chain and the wallet is its
// faucet, which mints each deposit in a lab faucet transaction.
// Faucet: only on the local test chain (development and tests).
//
// With -header-source the payer runs on a real chain instead: it submits
// through a broadcaster with the ARC interface (-settle), reads transactions
// and proofs from a chain view (-chain-view), checks every proof against the
// header source, and funds each leg from a BRC-100 wallet (-wallet) within
// -wallet-budget:
//
//	bflow-payer -key-file payer.key -contract proposal.json -state payer.json \
//	    -header-source http://127.0.0.1:8090 -settle arcade:http://192.0.2.10:8080 \
//	    -chain-view asset:http://192.0.2.11:8090 \
//	    -wallet json+http://127.0.0.1:3321 -wallet-budget 500000
//
// Every deposit and fee default is an example. The payment lane is
// loopback only.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/lightwebinc/bcommon/sigbackend"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/lane"
	"github.com/lightwebinc/bflow/internal/realchain"
	"github.com/lightwebinc/bflow/internal/station"
)

func main() { os.Exit(run(context.Background(), os.Args[1:])) }

func run(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("bflow-payer", flag.ExitOnError)
	keyFile := fs.String("key-file", "", "identity private key, 32 bytes as hex")
	labKey := fs.String("lab-key", "", "test chain only: a fixed test identity, by label")
	contractFile := fs.String("contract", "", "the proposal: a canonical contract file, version 3, 4 or 5 (channel_id of 64 zeros draws a fresh one)")
	termsDir := fs.String("terms-dir", "", "directory of the agreement documents this payer holds (any file names; each is named by the SHA-256 of its bytes). A version 5 contract naming a document not held is not proposed, and a counter-proposal naming one is not taken")
	payeeAddr := fs.String("payee", "127.0.0.1:9600", "the payee's payment lane (loopback)")
	session := fs.String("session", lane.SessionBRC103, "payment lane session: brc103 (BRC-103 mutual authentication, the peer key must be the contract's counterparty) or plain")
	chainAddr := fs.String("chain", "127.0.0.1:18332", "local test chain API and faucet (loopback); the faucet funds each deposit. Not with -header-source")
	statePath := fs.String("state", "", "state file (required: the payer's deposits depend on it)")
	meterSpec := fs.String("meter", "none", "meter adapter: none | usagerecord:<file>[:<edge>] | usage-tee:<loopback url>[:<edge>] (its own receive counter) | bgw-tap:<url> | flow5-tap:<url> | flow5:<link>:<seed>[:<scale_bp>]")
	var schedules station.Strings
	fs.Var(&schedules, "schedule", "rate schedule file (repeatable; default: the example schedule)")
	tick := fs.Duration("tick", time.Second, "step interval")
	deposit := fs.Uint64("deposit", 100_000, "deposit per leg, in satoshis (an example default)")
	refundBlocks := fs.Uint("refund-blocks", 144, "refund lock time above the tip, in blocks")
	reanchor := fs.Bool("reanchor", false, "settle by cooperative re-anchor: when the payee asks to settle, the rest of the leg's deposit becomes the next leg in the settlement itself, with no new coin; a re-anchor the payee does not take falls back to a newly funded leg")
	reanchorCap := fs.Uint64("reanchor-cap", station.DefaultReanchorCapPct, "with -reanchor: the most a re-anchor may carry into the next leg, as a percentage of -deposit (1 to 100). What is carried can be held up by a payee that signs the settlement twice; above the cap the leg is settled and a new leg is funded. A version 5 contract's settlement.reanchor_cap_bp replaces it")
	payeeLag := fs.Int("payee-lag", -1, "whole periods after its end the payee's summary for a period is expected (its -meter-lag): until then an own summary waiting for it holds no commitment and is not sent again. -1: 1 with a usage-tee meter (a 1BSV channel, whose payee reads the edge's lagged records), else 0")
	payeeSettle := fs.Duration("payee-settle-delay", 30*time.Second, "the payee's -settle-delay: its summary of a period whose record is late comes that much later, so this side waits that much longer for it. Unset, a contract whose period is under 60 s gets half its period, as the payee's default does. Set, it must be under the contract's period. If the payee sets -settle-delay, set the same value here")
	closeAfter := fs.Duration("close-after", 0, "close the channel after this long (0: run until interrupted)")
	creditWait := fs.Duration("credit-wait", 72*time.Hour, "how long to run on after the channel closed while the payee has yet to return unused credit; then exit with status 3 (0: do not wait). The payee's operator may have written the credit off, which the payee does not tell this side")
	backend := fs.String("sig-backend", "", "native or go (default: native when compiled in)")
	mine := fs.Bool("lab-mine", true, "test chain only: mine confirmation_depth blocks after each broadcast")
	var counterRefs station.Strings
	fs.Var(&counterRefs, "accept-counter-schedule", "take a counter-proposal that only switches to this rate schedule ref (repeatable; default: refuse counters that change pricing, segments or enforcement)")
	var real realchain.Flags
	real.Register(fs, true, true)
	retention := station.RetentionFlags(fs)
	_ = fs.Parse(args)
	payeeSettleSet := flagSet(fs, "payee-settle-delay")

	if err := install(*backend); err != nil {
		fmt.Fprintln(os.Stderr, "bflow-payer:", err)
		return 2
	}
	if err := real.Check(fs, true, true, *labKey); err != nil {
		fmt.Fprintln(os.Stderr, "bflow-payer:", err)
		return 2
	}
	if _, err := lane.CheckSession(*session); err != nil {
		fmt.Fprintln(os.Stderr, "bflow-payer:", err)
		return 2
	}
	if *statePath == "" {
		fmt.Fprintln(os.Stderr, "bflow-payer: -state is required")
		return 2
	}
	if *creditWait < 0 {
		fmt.Fprintln(os.Stderr, "bflow-payer: -credit-wait must be 0 or more")
		return 2
	}
	if *reanchorCap < 1 || *reanchorCap > 100 {
		fmt.Fprintln(os.Stderr, "bflow-payer: -reanchor-cap is a percentage of the deposit, 1 to 100")
		return 2
	}
	unlock, err := station.LockState(*statePath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bflow-payer:", err)
		return 2
	}
	defer unlock()
	if *contractFile != "" {
		if err := station.RefuseClosedState(*statePath); errors.Is(err, station.ErrChannelClosed) {
			fmt.Fprintln(os.Stderr, "bflow-payer:", err)
			return 2
		}
		if line := contractUnused(*contractFile, *statePath); line != "" {
			fmt.Fprintln(os.Stderr, line)
		}
	}
	d, err := station.LoadDeriver(*keyFile, *labKey)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bflow-payer:", err)
		return 2
	}
	sch, err := station.LoadSchedules(schedules)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bflow-payer:", err)
		return 2
	}
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	var chain station.Chain
	var wallet station.Wallet
	pass := func() {} // a step begins
	if real.Real() {
		real.Note = func(format string, a ...any) { fmt.Fprintf(os.Stderr, "bflow-payer: "+format+"\n", a...) }
		rc, err := realchain.Open(ctx, real.Config)
		if err != nil {
			fmt.Fprintln(os.Stderr, "bflow-payer:", err)
			return 2
		}
		rw, err := realchain.OpenWallet(real.WalletURL, real.Regtest, d, real.WalletBudget, rc, real.Note)
		if err == nil {
			err = rw.CheckNetwork(ctx)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, "bflow-payer:", err)
			return 2
		}
		// Neither makes a step wait: their calls are the daemon's own.
		rw.Life = ctx
		paced := realchain.Pace(ctx, rc)
		chain, wallet, pass, *mine = paced, rw, paced.Pass, false
	} else {
		client, err := labchain.NewClient(*chainAddr)
		if err != nil {
			fmt.Fprintln(os.Stderr, "bflow-payer:", err)
			return 2
		}
		faucet, err := station.NewFaucetClient(*chainAddr)
		if err != nil {
			fmt.Fprintln(os.Stderr, "bflow-payer:", err)
			return 2
		}
		chain, wallet = client, &station.LabWallet{D: d, F: faucet}
	}
	if *payeeLag < -1 || *payeeLag > station.MaxMeterLagPeriods {
		fmt.Fprintf(os.Stderr, "bflow-payer: -payee-lag %d is not -1 or 0 to %d\n", *payeeLag, station.MaxMeterLagPeriods)
		return 2
	}
	peerLag := uint64(max(*payeeLag, 0))
	if *payeeLag < 0 && strings.HasPrefix(*meterSpec, "usage-tee:") {
		peerLag = 1
	}
	// The payer's own receive counter stamps every period; only the payee's
	// edge records say which periods were off the channel.
	awaitOff := strings.HasPrefix(*meterSpec, "usage-tee:")
	if awaitOff && peerLag == 0 {
		fmt.Fprintln(os.Stderr, "bflow-payer: -payee-lag 0 with a usage-tee meter: the payee's off marks would always come after the close; use 1 or more")
		return 2
	}
	terms, err := station.LoadTerms(*termsDir)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bflow-payer:", err)
		return 2
	}
	cfg := station.Config{
		Role: contract.RolePayer, Deriver: d, Schedules: sch, Chain: chain, Terms: terms,
		Wallet: wallet, StatePath: *statePath, Session: *session,
		Policy: station.Policy{DepositSat: *deposit, RefundBlocks: uint32(*refundBlocks), MineOnBroadcast: *mine, Reanchor: *reanchor, ReanchorCapPct: *reanchorCap, PeerLagPeriods: peerLag, PeerSettleDelay: *payeeSettle, PeerSettleDelayCapped: !payeeSettleSet, AwaitPayeeOff: awaitOff},
		Log: func(role contract.Role, ch string, e station.Event) {
			fmt.Fprintf(os.Stderr, "%s %s %.8s %-20s %s\n", e.At, role, ch, e.Kind, e.Detail)
		},
	}
	if err := retention(&cfg.Policy); err != nil {
		fmt.Fprintln(os.Stderr, "bflow-payer:", err)
		return 2
	}
	if len(counterRefs) > 0 {
		cfg.Policy.AcceptCounter = station.AcceptScheduleCounter(counterRefs...)
	}
	if real.Real() {
		cfg.WalletBudgetSat = real.WalletBudget
		cfg.ClearWalletHold = real.WalletClearHold
	}
	var st *station.Station
	if _, err := os.Stat(*statePath); err == nil {
		if st, err = station.Restore(ctx, cfg); err != nil {
			fmt.Fprintln(os.Stderr, "bflow-payer: resume:", err)
			if errors.Is(err, station.ErrConfig) {
				return 2
			}
			return 1
		}
		if err := st.CheckDeposit(); err != nil && !st.Info().Closed {
			// Refused, the channel on file could neither close nor take
			// back its deposits.
			fmt.Fprintf(os.Stderr, "bflow-payer: WARNING: %v. The channel on file runs on with it; start again with a larger -deposit, or close the channel\n", err)
		}
	} else if errors.Is(err, os.ErrNotExist) {
		if cfg.ClearWalletHold != "" {
			fmt.Fprintln(os.Stderr, "bflow-payer: -wallet-clear-hold names a hold in a state file, and there is no state file")
			return 2
		}
		if *contractFile == "" {
			fmt.Fprintln(os.Stderr, "bflow-payer: no state file and no -contract to propose")
			return 2
		}
		if cfg.Contract, err = station.LoadContract(*contractFile); err != nil {
			fmt.Fprintln(os.Stderr, "bflow-payer: contract:", err)
			return 2
		}
		if cfg.Contract.NetSettle() {
			fmt.Fprintln(os.Stderr, "bflow-payer: contract:", station.ErrNetSettleDaemon)
			return 2
		}
		if st, err = station.NewPayer(cfg); err != nil {
			fmt.Fprintln(os.Stderr, "bflow-payer:", err)
			return 1
		}
		if err := st.CheckDeposit(); err != nil {
			fmt.Fprintln(os.Stderr, "bflow-payer:", err)
			return 2
		}
	} else {
		fmt.Fprintln(os.Stderr, "bflow-payer:", err)
		return 1
	}
	// The payer meters what it received, never the edge's own records. Its
	// usage-tee is the consumer's own receive counter on its own host (plain
	// http, loopback); https is the operator's mTLS seam to the aggregator,
	// which it refuses.
	if strings.HasPrefix(*meterSpec, "usage-tee:https:") {
		fmt.Fprintln(os.Stderr, "bflow-payer: meter: usage-tee over https is the operator's seam; a payer meters what it received, on loopback")
		return 2
	}
	defer st.CollectWallet(station.StopWait)
	am, err := station.MeterSpec(*meterSpec, st.Contract(), time.Now)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bflow-payer: meter:", err)
		return 2
	}
	fmt.Fprintf(os.Stderr, "bflow-payer: channel %s, payee lane %s, signature backend %s\n", st.Channel(), *payeeAddr, sigbackend.Name())
	up := &uplink{st: st, addr: *payeeAddr}
	defer up.close()
	started, poller := time.Now(), station.NewPoller(am)
	closing, credit := closer{}, creditWaiter{limit: *creditWait}
	out := deposits{}
	// The meter is checked before the payee is reached, so before any
	// commitment: a receive counter that does not count what the contract
	// prices stops the payer here. Until it is checked nothing is metered and
	// the payee is not reached; the station steps all the same, as it does
	// while the payee is away: a refund goes out at its lock time.
	gated, gateWaiting := false, false
	t := time.NewTicker(*tick)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
		case <-t.C:
		}
		if ctx.Err() != nil { // the select may take a tick after the end
			return 0
		}
		closed := st.Info().Closed
		if !gated && !closed {
			err := st.GateMeter(ctx, am)
			switch {
			case errors.Is(err, station.ErrMeterCounts) || errors.Is(err, station.ErrPolicy):
				fmt.Fprintln(os.Stderr, "bflow-payer: meter:", err)
				return 2
			case err != nil:
				if !gateWaiting {
					fmt.Fprintln(os.Stderr, "bflow-payer: meter: waiting for the receive counter:", err)
					gateWaiting = true
				}
			default:
				gated = true
			}
		}
		if gated || closed {
			up.keep(ctx)
		}
		if gated && !closed {
			if err := poller.FeedStation(ctx, st); err != nil {
				fmt.Fprintln(os.Stderr, "bflow-payer: meter:", err)
			}
		}
		pass()
		st.Step(ctx)
		if up.link != nil && *closeAfter > 0 && time.Since(started) > *closeAfter {
			closing.ask(ctx, st)
		}
		if in := st.Info(); in.Closed && !out.wait(st.DepositsOut()) {
			line, code, done := credit.closed(in, time.Now())
			if line != "" {
				fmt.Fprintln(os.Stderr, line)
			}
			if done {
				return code
			}
		}
	}
}

// contractUnused says that the contract file is not used: the state file at
// path holds a closed channel, resumed only for the credit its payee has yet
// to return or a deposit still out. "" when that is not so.
func contractUnused(file, path string) string {
	ns, err := station.StateNet(path)
	if err != nil || !ns.Closed || (ns.CreditDue == 0 && ns.DepositsOut == 0) {
		return ""
	}
	return fmt.Sprintf("bflow-payer: -contract %s is not used: the state file %s holds channel %s, which is closed. It is resumed only to take back what is due: %d sat of unused credit its payee has yet to return, and the deposits of %d legs. To open a channel on the contract, run another bflow-payer with a new -state path", file, path, ns.Channel, ns.CreditDue, ns.DepositsOut)
}

// exitCreditDue is the exit status of a channel closed with credit the payee
// did not return within -credit-wait.
const exitCreditDue = 3

// creditWaiter bounds how long the payer runs on after the channel closed
// for credit the payee has yet to return. The payer cannot tell a payee that
// will return it from one whose operator wrote it off: there is no message
// for that.
type creditWaiter struct {
	limit time.Duration
	since time.Time
}

// closed is asked at every step once the channel is closed: a line to print
// ("" for none), and whether to exit, with what status.
func (w *creditWaiter) closed(in station.Info, now time.Time) (line string, code int, done bool) {
	if in.CreditDueSat == 0 {
		return "bflow-payer: channel closed", 0, true
	}
	if w.since.IsZero() {
		w.since = now
		if w.limit > 0 {
			line = fmt.Sprintf("bflow-payer: channel closed; the payee has yet to return %d sat of unused credit. Running until it has (credit_returned names the txid and the key id), for at most %s (-credit-wait)", in.CreditDueSat, w.limit)
		}
	}
	if now.Sub(w.since) < w.limit {
		return line, 0, false
	}
	return fmt.Sprintf("bflow-payer: channel closed; the payee has not returned %d sat of unused credit, and -credit-wait %s is over. Its operator may have written it off: ask them. The state file is the record of what is due (bflow-audit); start again with the same -state to wait on", in.CreditDueSat, w.limit), exitCreditDue, true
}

// payerChannel is the part of a payer station a close needs.
type payerChannel interface {
	Close(ctx context.Context, reason string) error
	Info() station.Info
}

// closer closes the channel for -close-after.
type closer struct{ said string }

// ask closes the channel unless it is closed or a close is under way. It is
// called at every step: a close can be too early (a leg that has just
// rolled), and one signed on a leg the payee had settled itself is dropped
// and must be made again on the next leg. Each reason is logged once.
func (c *closer) ask(ctx context.Context, st payerChannel) {
	if in := st.Info(); in.Closed || in.Closing {
		return
	}
	err := st.Close(ctx, "payer_close")
	if err == nil || err.Error() == c.said {
		return
	}
	c.said = err.Error()
	if errors.Is(err, station.ErrNotYet) {
		fmt.Fprintln(os.Stderr, "bflow-payer: close deferred:", err)
		return
	}
	fmt.Fprintln(os.Stderr, "bflow-payer: close, tried again at the next step:", err)
}

// uplink keeps the lane to the payee up without making a step wait for it:
// a dial runs on its own, one at a time, and a later step takes its result.
type uplink struct {
	st   *station.Station
	addr string
	link *station.Link // nil while there is none
	dial chan dialed   // the dial out; nil for none
	stop func()        // ends the context of the last dial, and of its link
}

type dialed struct {
	link *station.Link
	err  error
}

// dialWait is how long a step waits for a dial it started: one to a payee
// that is there is done within it.
const dialWait = 250 * time.Millisecond

func (u *uplink) keep(ctx context.Context) {
	if u.link != nil {
		select {
		case <-u.link.Done():
			u.link.Close()
			u.link = nil
		default:
			return
		}
	}
	wait := time.Duration(0)
	if u.dial == nil {
		if u.stop != nil {
			u.stop() // the one before is over
		}
		ctx, u.stop = context.WithCancel(ctx)
		u.dial, wait = make(chan dialed, 1), dialWait
		go func(out chan<- dialed) {
			l, err := u.st.Connect(ctx, u.addr)
			out <- dialed{l, err}
		}(u.dial)
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case d := <-u.dial:
		u.dial = nil
		if d.err != nil {
			fmt.Fprintln(os.Stderr, "bflow-payer: connect:", d.err)
			return
		}
		u.link = d.link
	case <-t.C:
	}
}

// close ends the lane. A dial still out is canceled, not waited for: an
// address that answers nothing would hold an exit for the dial's own limit.
func (u *uplink) close() {
	if u.stop != nil {
		defer u.stop()
	}
	if u.dial != nil {
		u.stop()
		if d := <-u.dial; d.err == nil {
			d.link.Close()
		}
	}
	if u.link != nil {
		u.link.Close()
	}
}

// deposits says which deposits a closed channel still waits for.
type deposits struct{ said map[uint32]bool }

// wait reports whether the payer of a closed channel has to run on: a leg
// may still hold its deposit, and the refund goes out, and again until it is
// mined to depth, only while the payer steps. Each leg is named once.
func (w *deposits) wait(legs []station.DepositOut) bool {
	for _, l := range legs {
		if w.said[l.Leg] {
			continue
		}
		if w.said == nil {
			w.said = map[uint32]bool{}
		}
		w.said[l.Leg] = true
		fmt.Fprintf(os.Stderr, "bflow-payer: channel closed; leg %d (%s) may still hold its deposit of %d sat, and the refund can be mined from block %d on. Running until it is back; if stopped, start again with the same -state\n", l.Leg, l.State, l.DepositSat, l.RefundLockTime)
	}
	return len(legs) > 0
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
