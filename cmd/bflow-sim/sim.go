package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/bcommon/sigbackend"
	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/station"
	"github.com/lightwebinc/bflow/internal/summary"
)

// Lab example values. None is a commercial term (design section 7): bflow
// picks no prices, deposits, fees, caps or throttle rates.
const (
	exConsumer       = "cu_sim0000000001"
	exConsumer2      = "cu_sim0000000002"
	exEdge           = "lab-edge-1"
	exDeposit        = 100_000
	exCap            = 10_000
	exTxBytes        = 1_200_000 // per period, class tx
	exBlockBytes     = 600_000   // per period, class block
	exSubtreeBytes   = 200_000   // per period, class subtree
	exIngressBytes   = 20_000    // per period, metered at rate zero
	exThrottleBps    = 8_333     // the feed's example throttle: a quarter of the example rate
	exInsideOddBp    = 40        // in-flight at the boundary, 0.4 percent: inside the 1 percent tolerance
	exInsideEvenBp   = 10        // 0.1 percent
	exOutsideStepBp  = 300       // the payer's application falls 3 percent of a period further behind: outside it
	exRefundBlocks   = 8         // the refund channel's short example lock
	exGrace          = 2 * time.Second
	quiesceTimeout   = 60 * time.Second
	exMainRefundLock = 144
)

// Options configure a run.
type Options struct {
	Periods int
	Dir     string
	Verbose bool
	Out     io.Writer
}

// Report is what a run found.
type Report struct {
	Lines    []string
	Rows     []Row
	Checks   []Check
	Failures []string
}

// Row is one period of the main channel.
type Row struct {
	N                    uint64
	PayeeBytes           uint64
	PayerBytes           uint64
	DivergenceBp         uint64
	Flagged              bool
	Floor, Best, Owed    uint64
	GateAtEnd, GateAfter string
	Leg                  uint32
	Settlements          int
}

// Check is one invariant.
type Check struct {
	OK     bool
	Name   string
	Detail string
}

func (r *Report) line(format string, args ...any) {
	r.Lines = append(r.Lines, fmt.Sprintf(format, args...))
}

func (r *Report) check(ok bool, name, format string, args ...any) bool {
	c := Check{OK: ok, Name: name, Detail: fmt.Sprintf(format, args...)}
	r.Checks = append(r.Checks, c)
	if !ok {
		r.Failures = append(r.Failures, name+": "+c.Detail)
	}
	return ok
}

// Print writes the report.
func (r *Report) Print(w io.Writer) {
	for _, l := range r.Lines {
		fmt.Fprintln(w, l)
	}
	if len(r.Rows) > 0 {
		fmt.Fprintln(w)
		fmt.Fprintln(w, "main channel, per period (bytes are delivered egress; sat at the LABELED EXAMPLE rate of 1 sat per 1,000 egress bytes)")
		fmt.Fprintf(w, "%3s %10s %10s %6s %4s %8s %8s %8s %-10s %-10s %3s %3s\n", "n", "payee", "payer", "div bp", "flag", "floor", "best", "owed", "gate@end", "gate@after", "leg", "stl")
		for _, x := range r.Rows {
			flag := ""
			if x.Flagged {
				flag = "yes"
			}
			fmt.Fprintf(w, "%3d %10d %10d %6d %4s %8d %8d %8d %-10s %-10s %3d %3d\n", x.N, x.PayeeBytes, x.PayerBytes, x.DivergenceBp, flag, x.Floor, x.Best, x.Owed, x.GateAtEnd, x.GateAfter, x.Leg, x.Settlements)
		}
	}
	fmt.Fprintln(w)
	fmt.Fprintln(w, "invariants")
	pass := 0
	for _, c := range r.Checks {
		mark := "FAIL"
		if c.OK {
			mark = "ok  "
			pass++
		}
		fmt.Fprintf(w, "  %s %-34s %s\n", mark, c.Name, c.Detail)
	}
	fmt.Fprintln(w)
	if len(r.Failures) == 0 {
		fmt.Fprintf(w, "RESULT: PASS (%d of %d invariants held)\n", pass, len(r.Checks))
	} else {
		fmt.Fprintf(w, "RESULT: FAIL (%d of %d invariants failed)\n", len(r.Failures), len(r.Checks))
	}
}

// vclock is the simulation's virtual clock: every station, the lane replay
// windows and the feed read it.
type vclock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *vclock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *vclock) Set(t time.Time) {
	c.mu.Lock()
	if t.After(c.t) {
		c.t = t
	}
	c.mu.Unlock()
}

type sim struct {
	ctx      context.Context
	opt      Options
	rep      *Report
	clock    *vclock
	chain    *labchain.Chain
	client   *labchain.Client
	faucet   *station.FaucetClient
	board    *enforce.Board
	feedURL  string
	teeURL   string
	payeeCfg station.Config
	payerCfg station.Config
	payee    *station.Server
	payer    *station.Station
	link     *station.Link
	servers  []*http.Server
	agent    *agentRun

	exRef, altRef string
	payerCum      map[string]uint64 // the payer meter's own lifetime totals
	payeeCum      map[string]uint64
	backlog       uint64 // bytes the payer's socket took that its meter has not counted yet
}

// Run executes the scenario.
func Run(ctx context.Context, opt Options) (*Report, error) {
	if opt.Periods < 14 {
		opt.Periods = 14
	}
	if opt.Out == nil {
		opt.Out = io.Discard
	}
	s := &sim{ctx: ctx, opt: opt, rep: &Report{}, payerCum: map[string]uint64{}, payeeCum: map[string]uint64{}}
	defer s.shutdown()
	if err := s.setup(); err != nil {
		return s.rep, err
	}
	if err := s.mainChannel(); err != nil {
		s.rep.check(false, "main channel ran", "%v", err)
		return s.rep, nil
	}
	if err := s.refundChannel(); err != nil {
		s.rep.check(false, "refund channel ran", "%v", err)
	}
	if err := s.reanchorChannel(); err != nil {
		s.rep.check(false, "re-anchor channel ran", "%v", err)
	}
	if err := s.sovereignLink(); err != nil {
		s.rep.check(false, "sovereign link ran", "%v", err)
	}
	return s.rep, nil
}

func (s *sim) shutdown() {
	if s.agent != nil {
		s.agent.stop()
	}
	if s.link != nil {
		s.link.Close()
	}
	if s.payee != nil {
		s.payee.Close()
	}
	for _, srv := range s.servers {
		_ = srv.Close()
	}
}

func (s *sim) serve(h http.Handler) (string, error) {
	ln, err := labchain.Listen("127.0.0.1:0")
	if err != nil {
		return "", err
	}
	srv := &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second}
	s.servers = append(s.servers, srv)
	go func() { _ = srv.Serve(ln) }()
	return ln.Addr().String(), nil
}

func (s *sim) log(role contract.Role, ch string, e station.Event) {
	if s.opt.Verbose {
		fmt.Fprintf(s.opt.Out, "  [%s %s %s] %-20s %s\n", e.At, role, ch[:8], e.Kind, e.Detail)
	}
}

func (s *sim) setup() error {
	start, _ := canon.ParseTime("2026-09-28T00:00:00Z")
	s.clock = &vclock{t: start}
	var err error
	if s.chain, err = labchain.New(labchain.Options{Seed: 42}); err != nil {
		return err
	}
	addr, err := s.serve(station.LabChainHandler(s.chain))
	if err != nil {
		return err
	}
	if s.client, err = labchain.NewClient(addr); err != nil {
		return err
	}
	if s.faucet, err = station.NewFaucetClient(addr); err != nil {
		return err
	}
	s.board = enforce.NewBoard(enforce.Throttle{BytesPerSecond: exThrottleBps, PacketsPerSecond: 10}, s.clock.Now)
	fa, err := s.serve(s.board.Handler())
	if err != nil {
		return err
	}
	s.feedURL = "http://" + fa + "/v1/funded"

	ex := summary.ExampleSchedule()
	alt := &summary.Schedule{Prices: map[string]summary.Price{"egress.bytes": {Per: 1000, Sat: 2}}, Rounding: summary.RoundingCeil, Schema: summary.SchemaRates}
	if s.exRef, err = ex.Ref(); err != nil {
		return err
	}
	if s.altRef, err = alt.Ref(); err != nil {
		return err
	}
	common := station.Config{
		Chain: s.client, Now: s.clock.Now, Log: s.log,
		Policy: station.Policy{
			DepositSat: exDeposit, SettleFeeSat: 300, RefundFeeSat: 200, FundingFeeSat: 100,
			RefundBlocks: exMainRefundLock, InitialSpendSat: 2_000, MineOnBroadcast: true, Grace: exGrace,
		},
	}
	s.payeeCfg = common
	s.payeeCfg.Role = contract.RolePayee
	s.payeeCfg.Deriver = keys.LabDeriver("payee")
	s.payeeCfg.Schedules = map[string]*summary.Schedule{s.exRef: ex}
	s.payeeCfg.Board = s.board
	s.payeeCfg.Escalator = &enforce.RecordEscalator{Path: filepath.Join(s.opt.Dir, "escalations.jsonl")}
	s.payeeCfg.Policy.AcceptContract = func(c *contract.Contract) (string, *contract.Contract) {
		if c.Pricing.RateScheduleRef == s.exRef {
			return "", nil
		}
		counter := *c
		counter.Pricing.RateScheduleRef = s.exRef
		return "rate_schedule_not_held", &counter
	}
	s.payerCfg = common
	s.payerCfg.Role = contract.RolePayer
	s.payerCfg.Deriver = keys.LabDeriver("payer")
	s.payerCfg.Schedules = map[string]*summary.Schedule{s.exRef: ex, s.altRef: alt}
	s.payerCfg.Wallet = &station.LabWallet{D: s.payerCfg.Deriver, F: s.faucet}
	// The payer's operator agrees in advance to pay under the payee's
	// example schedule if countered (the pricing seam: a counter that
	// changes anything else is refused).
	s.payerCfg.Policy.AcceptCounter = station.AcceptScheduleCounter(s.exRef)
	s.payerCfg.StatePath = filepath.Join(s.opt.Dir, "payer-main.json")
	s.rep.line("bflow-sim: pay-per-flow proof of concept, end to end over loopback on a synthetic lab chain")
	s.rep.line("  signature backend %s; state in %s; every rate, deposit, fee, cap and throttle is a LABELED EXAMPLE", sigbackend.Name(), s.opt.Dir)
	return nil
}

// quiesce waits until every message either end sent has been handled.
func (s *sim) quiesce(link *station.Link, sv *station.Server) error {
	ctx, cancel := context.WithTimeout(s.ctx, quiesceTimeout)
	defer cancel()
	stable := 0
	for {
		p, q := link.Stats(), sv.ConnStats()
		if p.Queued == p.Written && q.Queued == q.Written && p.Written == q.Handled && q.Written == p.Handled {
			stable++
			if stable >= 3 {
				return nil
			}
		} else {
			stable = 0
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("quiesce: payer %+v payee %+v: %w", p, q, ctx.Err())
		case <-time.After(3 * time.Millisecond):
		}
	}
}

// stepAll steps the payee then the payer, then waits, twice (a step's
// answers can make the next step's work).
func (s *sim) stepAll() error {
	for i := 0; i < 2; i++ {
		s.payee.Step(s.ctx)
		if err := s.quiesce(s.link, s.payee); err != nil {
			return err
		}
		s.payer.Step(s.ctx)
		if err := s.quiesce(s.link, s.payee); err != nil {
			return err
		}
	}
	return nil
}

// feedAction asks the funded-state feed about the payer, as a consumer of
// the feed would (loopback HTTP).
func (s *sim) feedAction(payer string) (enforce.Action, enforce.State, error) {
	resp, err := http.Get(s.feedURL + "?payer=" + payer)
	if err != nil {
		return "", "", err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", "", fmt.Errorf("feed: %d %s", resp.StatusCode, b)
	}
	var ps enforce.PayerStatus
	if err := json.Unmarshal(b, &ps); err != nil {
		return "", "", err
	}
	return ps.Action, ps.Gate, nil
}

// usage builds one side's listener-shaped record for period n: the payee's
// is the listener's own meter; the payer's is the consumer's count of what
// it received, in the same record shape (synthetic: the consumer-side meter
// is the payer's own business).
func (s *sim) usage(c *contract.Contract, side string, n uint64, bytes map[string]uint64, ingress uint64, cum map[string]uint64) (*meter.UsageWire, error) {
	ps, pe, err := summary.PeriodBounds(c, n)
	if err != nil {
		return nil, err
	}
	w := &meter.UsageWire{
		ConsumerID: c.Arrangement.Subjects[0], EdgeID: exEdge, Epoch: 1, RecordID: fmt.Sprintf("%s-%d", side, n),
		PeriodStart: canon.FormatTime(ps), PeriodEnd: canon.FormatTime(pe), Classes: map[string]meter.ClassVolume{},
	}
	for _, cl := range []string{"tx", "block", "subtree"} {
		b := bytes[cl]
		v := meter.ClassVolume{Bytes: b, Packets: b / 1000}
		if cl == "tx" {
			v.Txs = b / 400
		}
		w.Classes[cl] = v
		w.Bytes += v.Bytes
		w.Packets += v.Packets
		w.Txs += v.Txs
	}
	cum["bytes"] += w.Bytes
	cum["packets"] += w.Packets
	cum["txs"] += w.Txs
	cum["ingress"] += ingress
	w.BytesTotal, w.PacketsTotal, w.TxsTotal = cum["bytes"], cum["packets"], cum["txs"]
	w.IngressBytes, w.IngressBytesTotal = ingress, cum["ingress"]
	w.IngressPackets, w.IngressPacketsTotal = ingress/1000, cum["ingress"]/1000
	return w, nil
}

func (s *sim) ingest(st *station.Station, c *contract.Contract, w *meter.UsageWire) error {
	r, ok, err := meter.UsageRecordConfig{Contract: c, EdgeID: exEdge}.Map(w, 0)
	if err != nil || !ok {
		return fmt.Errorf("map record %s: ok %v: %v", w.RecordID, ok, err)
	}
	_, err = st.Ingest(r)
	return err
}

func scale(v, bp uint64) uint64 { return v * bp / 10_000 }

func (s *sim) mainChannel() error {
	r := s.rep
	ctx := s.ctx
	c := summary.ExampleContract("sim main", contract.SchemaUsageV1, []string{exConsumer}, []string{contract.DirEgress, contract.DirIngress})
	ch, err := keys.NewChannelID()
	if err != nil {
		return err
	}
	c.ChannelID = ch.String()
	c.Settlement.PrepayCapSat = exCap
	// The first proposal pins a schedule the payee does not hold: it rejects
	// with a counter-proposal pinning its own, which the payer takes.
	c.Pricing.RateScheduleRef = s.altRef
	s.payerCfg.Contract = c
	s.payee, err = station.NewServer(ctx, s.payeeCfg, filepath.Join(s.opt.Dir, "payee"))
	if err != nil {
		return err
	}
	if err := s.payee.Listen("127.0.0.1:0"); err != nil {
		return err
	}
	ta, err := s.serve(s.payee.TeeHandler())
	if err != nil {
		return err
	}
	s.teeURL = "http://" + ta
	if s.payer, err = station.NewPayer(s.payerCfg); err != nil {
		return err
	}
	if s.link, err = s.payer.Connect(ctx, s.payee.Addr()); err != nil {
		return err
	}
	if err := s.quiesce(s.link, s.payee); err != nil {
		return err
	}
	if err := s.stepAll(); err != nil {
		return err
	}
	pi := s.payer.Info()
	c = s.payer.Contract()
	hash, _ := c.HashHex()
	r.line("")
	r.line("main channel %s (bound mode, usage-v1, prepay; payer %s, payee %s)", c.ChannelID[:16], short(c.Parties.Payer.IdentityKey), short(c.Parties.Payee.IdentityKey))
	r.line("  contract %s pins schedule %s (1 sat per 1,000 egress bytes, ingress metered at zero), prepay cap %d, lookahead %d, tolerance %d bp",
		hash[:16], c.Pricing.RateScheduleRef[:16], c.Settlement.PrepayCapSat, c.Settlement.LookaheadPeriods, c.Settlement.ReconciliationToleranceBp)
	r.check(pi.Results != nil && hasEvent(s.payer, "contract", "rejected") && c.Pricing.RateScheduleRef == s.exRef && pi.Status == station.StatusAccepted,
		"contract propose/reject/accept", "first proposal rejected with a counter pinning the payee's schedule; counter accepted")
	r.check(eventBefore(s.payer, "refund_held", "funding"), "refund counter-signed first", "the payee's refund signature verified before the funding transaction was broadcast")
	r.check(pi.ActiveLeg == 1 && pi.BestSeq == 1 && pi.BestCum > 0 && pi.Floor == 0, "opening commitment is pure headroom",
		"seq 1 commits %d sat over the empty summary (floor 0) before any service", pi.BestCum)

	if s.agent, err = startAgent(s, c); err != nil {
		return err
	}

	// The payer withholds commitments from period 8 until one period has
	// been delivered throttled, then resumes.
	withholdFrom, resumeAt, restartAfter := uint64(8), uint64(0), uint64(6)
	outside := map[uint64]bool{4: true, 5: true, 6: true}
	payerKey := c.Parties.Payer.IdentityKey
	var throttledDelivery bool
	lapseSeen, resumed := false, false
	for n := uint64(1); n <= uint64(s.opt.Periods); n++ {
		if n == withholdFrom {
			s.payer.SetWithhold(ctx, true)
		}
		if resumeAt == 0 && throttledDelivery {
			resumeAt = n
		}
		if n == resumeAt {
			s.payer.SetWithhold(ctx, false)
			if err := s.quiesce(s.link, s.payee); err != nil {
				return err
			}
			act, _, _ := s.feedAction(payerKey)
			resumed = lapseSeen && act == enforce.ActionFunded
			r.check(resumed, "lapse resumes on a top-up", "after the payer resumed, the feed says %s", act)
		}
		act, _, err := s.feedAction(payerKey)
		if err != nil {
			return err
		}
		// The datapath honors the gate: a throttled subject gets the feed's
		// token bucket (the listener admission input is a network seam; the
		// simulation stands in for it).
		b := map[string]uint64{"tx": exTxBytes, "block": exBlockBytes, "subtree": exSubtreeBytes}
		if act == enforce.ActionThrottled {
			throttledDelivery = true
			budget := uint64(exThrottleBps) * uint64(c.Settlement.IntervalSec)
			total := uint64(exTxBytes + exBlockBytes + exSubtreeBytes)
			for k, v := range b {
				b[k] = v * budget / total
			}
		}
		// The payer's meter: what its application has read, which trails
		// what the socket took by a backlog. Inside tolerance the backlog is
		// the in-flight bytes at the period boundary (0.1 to 0.4 percent,
		// both ways across periods, design 3.7's known skews); in periods
		// 4 to 6 the application falls behind by 3 percent of a period each
		// period (outside tolerance), and in period 7 it drains the
		// backlog, so the cumulatives realign.
		truth := b["tx"] + b["block"] + b["subtree"]
		backlog := scale(truth, exInsideOddBp)
		if n%2 == 0 {
			backlog = scale(truth, exInsideEvenBp)
		}
		if outside[n] {
			backlog = s.backlog + scale(truth, exOutsideStepBp)
		}
		payerDelta := truth + s.backlog - backlog
		s.backlog = backlog
		pb := map[string]uint64{}
		for k, v := range b {
			pb[k] = v * payerDelta / truth
		}
		qw, err := s.usage(c, "payee", n, b, exIngressBytes, s.payeeCum)
		if err != nil {
			return err
		}
		pw, err := s.usage(c, "payer", n, pb, exIngressBytes, s.payerCum)
		if err != nil {
			return err
		}
		if err := s.ingest(s.payer, c, pw); err != nil {
			return err
		}
		if err := s.ingestPayee(c, qw); err != nil {
			return err
		}
		_, end, _ := summary.PeriodBounds(c, n)
		s.clock.Set(end.Add(exGrace + time.Second))
		s.payee.Step(ctx)
		if err := s.quiesce(s.link, s.payee); err != nil {
			return err
		}
		atEnd, _, _ := s.feedAction(payerKey)
		if err := s.stepAll(); err != nil {
			return err
		}
		after, _, _ := s.feedAction(payerKey)
		if n >= withholdFrom && (resumeAt == 0 || n < resumeAt) && after == enforce.ActionThrottled {
			lapseSeen = true
		}
		pi, qi := s.payer.Info(), s.payeeInfo()
		row := Row{
			N: n, PayeeBytes: qw.Bytes, PayerBytes: pw.Bytes, Floor: qi.Floor, Best: qi.BestCum, Owed: qi.Owed,
			GateAtEnd: string(atEnd), GateAfter: string(after), Leg: qi.ActiveLeg, Settlements: len(qi.Settlements),
		}
		if qw.Bytes > 0 && qw.Bytes > pw.Bytes {
			row.DivergenceBp = (qw.Bytes - pw.Bytes) * 10_000 / qw.Bytes
		}
		row.Flagged = len(qi.FlaggedN) > 0 && qi.FlaggedN[len(qi.FlaggedN)-1] == n
		r.Rows = append(r.Rows, row)
		if pi.Reconciled != n || qi.Reconciled != n {
			r.check(false, fmt.Sprintf("period %d reconciled", n), "payer %d payee %d", pi.Reconciled, qi.Reconciled)
		}
		ph, ok1 := s.payer.Reconciled(n)
		qh, ok2 := s.payeeStation().Reconciled(n)
		if !ok1 || !ok2 || ph != qh {
			r.check(false, fmt.Sprintf("period %d same summary", n), "payer %x payee %x", ph[:6], qh[:6])
		}
		if err := s.agent.follow(); err != nil {
			r.check(false, fmt.Sprintf("agent follows period %d", n), "%v", err)
		}
		if n == restartAfter {
			if err := s.restart(); err != nil {
				return err
			}
		}
	}
	r.check(true, "periods reconciled both sides", "%d periods, identical reconciled summary hashes on both sides every period", s.opt.Periods)
	qi := s.payeeInfo()
	var flagged []uint64
	for _, x := range r.Rows {
		if x.Flagged {
			flagged = append(flagged, x.N)
		}
	}
	r.check(fmt.Sprint(flagged) == "[4 5 6]", "tolerance flags", "flagged periods %v: boundary skew of 0.1 to 0.4%% is inside the 1%% tolerance; a payer 3%% further behind each period is outside; its drained backlog realigns period 7", flagged)
	r.check(qi.Disputes == 1 && s.payer.Info().Disputes == 1, "dispute after 3 flagged periods",
		"both sides raised one dispute record (period 6) carrying both signed summaries and Merkle proofs of the most divergent leaves")
	fundedBeforeLapse := true
	for _, x := range r.Rows {
		if x.N < withholdFrom+1 && (x.GateAtEnd != string(enforce.ActionFunded) || x.GateAfter != string(enforce.ActionFunded)) {
			fundedBeforeLapse = false
		}
	}
	r.check(fundedBeforeLapse, "FUNDED while the payer meter reads low", "periods 1 to %d: funded at every period end although the payer's meter reads below the payee's (lookahead 1)", withholdFrom)
	r.check(lapseSeen && throttledDelivery, "lapse throttles", "commitments withheld from period %d: the gate throttled and the next period's delivery was cut to the feed's token bucket", withholdFrom)
	r.check(resumed, "throttle is reversible", "a top-up commitment restored funded at once")
	endFunded := r.Rows[len(r.Rows)-1].GateAfter == string(enforce.ActionFunded)
	r.check(endFunded, "funded at the last period", "gate %s", r.Rows[len(r.Rows)-1].GateAfter)
	if err := s.auditSettlement(c); err != nil {
		r.check(false, "settlement audited", "%v", err)
	}
	if err := s.agent.compare(); err != nil {
		r.check(false, "agent agrees", "%v", err)
	}
	return s.closeMain(c)
}

func (s *sim) payeeStation() *station.Station {
	sts := s.payee.Stations()
	if len(sts) == 0 {
		return nil
	}
	return sts[0]
}

func (s *sim) payeeInfo() station.Info {
	if st := s.payeeStation(); st != nil {
		return st.Info()
	}
	return station.Info{}
}

func (s *sim) ingestPayee(c *contract.Contract, w *meter.UsageWire) error {
	st := s.payeeStation()
	if st == nil {
		return errors.New("no payee station")
	}
	if err := s.ingest(st, c, w); err != nil {
		return err
	}
	return s.agent.ingest(c, w)
}

// restart stops both stations and resumes them from their state files.
func (s *sim) restart() error {
	r := s.rep
	before, qbefore := s.payer.Info(), s.payeeInfo()
	s.link.Close()
	s.payee.Close()
	var err error
	if s.payee, err = station.NewServer(s.ctx, s.payeeCfg, filepath.Join(s.opt.Dir, "payee")); err != nil {
		return fmt.Errorf("restore payee: %w", err)
	}
	if f := s.payee.Failed(); len(f) > 0 {
		return fmt.Errorf("restore payee: channels not restored: %v", f)
	}
	if err := s.payee.Listen("127.0.0.1:0"); err != nil {
		return err
	}
	cfg := s.payerCfg
	if s.payer, err = station.Restore(s.ctx, cfg); err != nil {
		return fmt.Errorf("restore payer: %w", err)
	}
	if s.link, err = s.payer.Connect(s.ctx, s.payee.Addr()); err != nil {
		return err
	}
	if err := s.quiesce(s.link, s.payee); err != nil {
		return err
	}
	s.agent.retarget(s.payee)
	after, qafter := s.payer.Info(), s.payeeInfo()
	ok := before.Reconciled == after.Reconciled && before.BestSeq == after.BestSeq && before.BestCum == after.BestCum &&
		before.ActiveLeg == after.ActiveLeg && qbefore.BestCum == qafter.BestCum && qbefore.Reconciled == qafter.Reconciled &&
		len(qbefore.Settlements) == len(qafter.Settlements) && qbefore.Gate.Action == qafter.Gate.Action
	r.check(ok, "restart resumes from state files", "after period %d both stations restarted from their JSON state files: reconciled %d, best seq %d cumulative %d, leg %d, %d settlements, gate %s",
		before.Reconciled, after.Reconciled, after.BestSeq, after.BestCum, after.ActiveLeg, len(qafter.Settlements), qafter.Gate.Action)
	return nil
}

// auditSettlement plays a third-party auditor: it takes the first mined
// periodic settlement, SPV-verifies it to depth against the lab chain's
// headers, reads the PPF payload from the commitment token (output 0), and verifies one usage leaf
// by its Merkle path against the on-chain usage root alone.
func (s *sim) auditSettlement(c *contract.Contract) error {
	r := s.rep
	qi := s.payeeInfo()
	pi := s.payer.Info()
	var st *station.Settlement
	for i := range qi.Settlements {
		if qi.Settlements[i].Period > 0 && qi.Settlements[i].Seq != settle.SeqClose {
			st = &qi.Settlements[i]
			break
		}
	}
	r.check(len(qi.Settlements) >= 2, "periodic settlements", "%d settlements broadcast by the payee on its jittered triggers (legs roll: leg k settles once leg k+1 is funded)", len(qi.Settlements))
	verified := 0
	for _, ps := range pi.Settlements {
		for _, qs := range qi.Settlements {
			if ps.Txid == qs.Txid && ps.Verified {
				verified++
			}
		}
	}
	r.check(verified == len(qi.Settlements) && verified > 0, "payer SPV-verifies every settlement", "%d of %d settlements verified by the payer with SPV to depth %d", verified, len(qi.Settlements), c.Settlement.ConfirmationDepth)
	if st == nil {
		return errors.New("no periodic settlement over a reconciled period")
	}
	txid, err := chainhash.NewHashFromHex(st.Txid)
	if err != nil {
		return err
	}
	beef, err := s.client.AtomicBEEF(s.ctx, *txid)
	if err != nil {
		return err
	}
	proof, err := settle.VerifyAtomicBEEF(s.ctx, beef, txid, s.client, uint32(c.Settlement.ConfirmationDepth))
	if err != nil {
		return err
	}
	if len(proof.Tx.Outputs) < 1 || proof.Tx.Outputs[0].LockingScript == nil {
		return errors.New("settlement has no commitment token")
	}
	_, p, err := settle.DecodeTokenLock(*proof.Tx.Outputs[0].LockingScript)
	if err != nil {
		return err
	}
	chash, _ := c.Hash()
	r.check(p.ContractHash == chash && p.Seq == st.Seq && hex.EncodeToString(p.SummaryHash[:]) == st.SummaryHash,
		"settlement mined with PPF payload", "txid %s at height %d (%d confirmations): 104-byte payload, contract %x, seq %d, usage root %x",
		short(st.Txid), proof.BlockHeight, proof.Confirmations, chash[:6], p.Seq, p.UsageRoot[:6])
	lp, err := s.payeeStation().Prove(st.Period, leaf.DirEgress)
	if err != nil {
		return err
	}
	b, err := lp.Proof.Encode()
	if err != nil {
		return err
	}
	// The auditor receives only the proof bytes and reads the root from the
	// chain: it needs neither the summary nor any other leaf.
	got, err := leaf.DecodeProof(b)
	if err != nil {
		return err
	}
	l, err := got.Verify(p.UsageRoot, c.Arrangement.LeafSchema)
	if err != nil {
		return err
	}
	r.check(true, "one leaf proven to an auditor", "%s against the on-chain usage root alone (%d-leaf direction, path of %d, %d bytes of proof)",
		string(l.Key()), got.Count, len(got.Path), len(b))
	// A tampered leaf is refused.
	bad := *got
	bad.Leaf = []byte(strings.Replace(string(got.Leaf), `"bytes":`, `"bytes":1`, 1))
	_, err = bad.Verify(p.UsageRoot, c.Arrangement.LeafSchema)
	r.check(err != nil, "a tampered leaf is refused", "%v", err)
	return nil
}

func (s *sim) closeMain(c *contract.Contract) error {
	r := s.rep
	if err := s.payer.Close(s.ctx, "contract_end"); err != nil {
		r.check(false, "close", "%v", err)
		return nil
	}
	if err := s.quiesce(s.link, s.payee); err != nil {
		return err
	}
	s.payer.Step(s.ctx)
	if err := s.quiesce(s.link, s.payee); err != nil {
		return err
	}
	pi, qi := s.payer.Info(), s.payeeInfo()
	var closeTx *station.Settlement
	for i := range qi.Settlements {
		if qi.Settlements[i].Seq == settle.SeqClose {
			closeTx = &qi.Settlements[i]
		}
	}
	if !r.check(pi.Closed && qi.Closed && closeTx != nil, "close", "payer closed %v, payee closed %v", pi.Closed, qi.Closed) {
		return nil
	}
	txid, _ := chainhash.NewHashFromHex(closeTx.Txid)
	beef, err := s.client.AtomicBEEF(s.ctx, *txid)
	if err != nil {
		return err
	}
	proof, err := settle.VerifyAtomicBEEF(s.ctx, beef, txid, s.client, 1)
	if err != nil {
		return err
	}
	if len(proof.Tx.Outputs) < 1 || proof.Tx.Outputs[0].LockingScript == nil {
		return errors.New("close settlement has no commitment token")
	}
	closeKey, p, err := settle.DecodeTokenLock(*proof.Tx.Outputs[0].LockingScript)
	if err != nil {
		return err
	}
	// Design decision F9: close pays the payee's freshly derived "<channel_id>
	// close" key (as the payer derives it), and no settlement's output 0
	// reuses another's.
	paysClose, distinct := false, true
	if ch, err := c.Channel(); err == nil {
		payeeID, _ := c.PayeeKey()
		if ck, err := keys.PayeeCloseKeyByPayer(s.payerCfg.Deriver, payeeID, ch); err == nil {
			paysClose = closeKey.IsEqual(ck)
		}
	}
	seen := map[string]bool{}
	for _, x := range qi.Settlements {
		id, _ := chainhash.NewHashFromHex(x.Txid)
		b, err := s.client.AtomicBEEF(s.ctx, *id)
		if err != nil {
			return err
		}
		pr, err := settle.VerifyAtomicBEEF(s.ctx, b, id, s.client, 1)
		if err != nil {
			return err
		}
		pk, _, err := settle.DecodeTokenLock(*pr.Tx.Outputs[0].LockingScript)
		if err != nil {
			return err
		}
		k := keys.PubKeyHex(pk)
		distinct = distinct && !seen[k]
		seen[k] = true
	}
	r.check(p.Seq == settle.SeqClose && paysClose && distinct, "close settlement", "seq 0xFFFFFFFF, output 0 %d sat to the payee's derived close key, txid %s, SPV verified; %d settlements, no output 0 key reused",
		closeTx.Out0Sat, short(closeTx.Txid), len(seen))
	var paid uint64
	for _, x := range qi.Settlements {
		paid += x.Out0Sat
	}
	r.check(paid == closeTx.Cumulative, "settlements conserve the cumulative", "sum of output 0 over %d settlements = %d = the close commitment's cumulative %d",
		len(qi.Settlements), paid, closeTx.Cumulative)
	act, gate, _ := s.feedAction(c.Parties.Payer.IdentityKey)
	// The verify-only agent verifies the close itself, from the close key
	// in the payee's signed key windows, and closes its own gate.
	agentGate := "none"
	if err := s.agent.ag.Follow(s.ctx); err == nil {
		ai := s.agent.ag.Info()
		refused := uint64(0)
		for _, v := range ai.Refused {
			refused += v
		}
		if ai.Gate != nil && ai.BestSeq == settle.SeqClose && refused == 0 {
			agentGate = gateOf(ai.Gate)
		}
	}
	r.check(gate == enforce.StateClosed && act == enforce.ActionDropped && agentGate == "closed/dropped", "gate closed",
		"feed: %s/%s; the verify-only agent verified the close commitment and reads %s", gate, act, agentGate)
	lastFloor := r.Rows[len(r.Rows)-1].Floor
	r.line("  paid %d sat in %d on-chain settlements for a reconciled floor of %d sat; prepaid headroom left at close: %d sat (at most prepay_cap_sat %d; its return is a commercial accounting matter)",
		paid, len(qi.Settlements), lastFloor, paid-min(paid, lastFloor), c.Settlement.PrepayCapSat)
	if len(pi.LastErr)+len(qi.LastErr) > 0 {
		r.check(false, "no station errors", "payer %q payee %q", pi.LastErr, qi.LastErr)
	}
	return nil
}

// refundChannel runs a second channel whose payee vanishes after funding:
// the refund, counter-signed before funding, is refused by the chain before
// its lock time and accepted after it.
func (s *sim) refundChannel() error {
	r := s.rep
	ctx := s.ctx
	payeeD := keys.LabDeriver("payee two")
	c := summary.ExampleContract("sim refund", contract.SchemaUsageV1, []string{exConsumer2}, []string{contract.DirEgress, contract.DirIngress})
	ch, err := keys.NewChannelID()
	if err != nil {
		return err
	}
	c.ChannelID = ch.String()
	c.EffectiveFrom = canon.FormatTime(s.clock.Now().Truncate(time.Minute))
	c.Pricing.RateScheduleRef = s.exRef
	c.Parties.Payee.IdentityKey = keys.PubKeyHex(payeeD.IdentityKey())
	pcfg := s.payeeCfg
	pcfg.Deriver = payeeD
	pcfg.Board = nil
	pcfg.Policy.AcceptContract = nil
	sv, err := station.NewServer(ctx, pcfg, "")
	if err != nil {
		return err
	}
	if err := sv.Listen("127.0.0.1:0"); err != nil {
		return err
	}
	cfg := s.payerCfg
	cfg.Contract = c
	cfg.StatePath = filepath.Join(s.opt.Dir, "payer-refund.json")
	cfg.Policy.RefundBlocks = exRefundBlocks
	payer, err := station.NewPayer(cfg)
	if err != nil {
		return err
	}
	link, err := payer.Connect(ctx, sv.Addr())
	if err != nil {
		return err
	}
	defer link.Close()
	for i := 0; i < 2; i++ {
		payer.Step(ctx)
		if err := s.quiesce(link, sv); err != nil {
			return err
		}
	}
	pi := payer.Info()
	r.line("")
	r.line("refund channel %s: the payee vanishes after the leg is funded and seq %d committed", c.ChannelID[:16], pi.BestSeq)
	if !r.check(pi.ActiveLeg == 1 && pi.BestSeq == 1, "refund channel funded", "leg %d, best seq %d", pi.ActiveLeg, pi.BestSeq) {
		return nil
	}
	sv.Close() // the payee vanishes
	tip, _ := s.client.CurrentHeight(ctx)
	_, early := payer.Refund(ctx, 1)
	r.check(early != nil, "refund refused before its lock time", "at tip %d: %v", tip, early)
	lock := payer.Info().Legs[0].RefundLockTime
	for tip < lock {
		if tip, err = s.client.Mine(ctx, 1); err != nil {
			return err
		}
	}
	txid, err := payer.Refund(ctx, 1)
	if !r.check(err == nil, "refund accepted after its lock time", "at tip %d (lock time %d): %v", tip, lock, err) {
		return nil
	}
	beef, err := s.client.AtomicBEEF(ctx, txid)
	if err != nil {
		return err
	}
	proof, err := settle.VerifyAtomicBEEF(ctx, beef, &txid, s.client, 1)
	if err != nil {
		return err
	}
	r.check(proof.Tx.Outputs[0].Satoshis == exDeposit-200, "refund mined and SPV-verified", "txid %s returns %d of the %d deposit (the rest is the refund's miner fee)",
		short(txid.String()), proof.Tx.Outputs[0].Satoshis, exDeposit)
	return nil
}

func short(s string) string {
	if len(s) > 16 {
		return s[:16]
	}
	return s
}

func hasEvent(st *station.Station, kind, sub string) bool {
	for _, e := range st.Events() {
		if e.Kind == kind && strings.Contains(e.Detail, sub) {
			return true
		}
	}
	return false
}

// eventBefore reports whether an event of kind a precedes one of kind b.
func eventBefore(st *station.Station, a, b string) bool {
	ia, ib := -1, -1
	for i, e := range st.Events() {
		if e.Kind == a && ia < 0 {
			ia = i
		}
		if e.Kind == b && ib < 0 {
			ib = i
		}
	}
	return ia >= 0 && ib > ia
}
