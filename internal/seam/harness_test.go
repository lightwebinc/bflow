package seam

import (
	"context"
	"fmt"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/sigbackend"
	"github.com/lightwebinc/bflow/internal/station"
	"github.com/lightwebinc/bflow/internal/summary"
)

// Lab example values. None is a commercial term: bflow picks no prices,
// deposits, fees, caps or throttle rates (docs/seams.md).
const (
	exDeposit      = 100_000
	exSettleFee    = 300
	exRefundFee    = 200
	exFundingFee   = 100
	exRefundBlocks = 144
	exInitialSpend = 2_000
)

func init() { sigbackend.InstallDefault() }

// vclock is a settable clock (the 1BSV proof runs on virtual time).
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

// rig is one bound channel over loopback: a lab chain with its faucet, a
// payee server (the operator's key holder) and a payer station connected
// to it.
type rig struct {
	t      *testing.T
	ctx    context.Context
	chain  *labchain.Chain
	client *labchain.Client
	payee  *station.Server
	payer  *station.Station
	link   *station.Link
	board  *enforce.Board // the payee's gate board
	sched  map[string]*summary.Schedule
	tee    string // the payee's tee, host:port
}

// serve runs h on a loopback listener until the test ends.
func serve(t *testing.T, h http.Handler) string {
	t.Helper()
	ln, err := labchain.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	return ln.Addr().String()
}

// newRig starts the chain and the payee, and connects a payer proposing c.
// tweak, when set, changes the example policy both stations start from.
func newRig(t *testing.T, ctx context.Context, now func() time.Time, c *contract.Contract, payer keys.Deriver, grace time.Duration, th enforce.Throttle, tweak func(*station.Policy)) *rig {
	t.Helper()
	dir := t.TempDir()
	chain, err := labchain.New(labchain.Options{Seed: 7})
	if err != nil {
		t.Fatal(err)
	}
	addr := serve(t, station.LabChainHandler(chain))
	client, err := labchain.NewClient(addr)
	if err != nil {
		t.Fatal(err)
	}
	faucet, err := station.NewFaucetClient(addr)
	if err != nil {
		t.Fatal(err)
	}
	ex := summary.ExampleSchedule()
	ref, err := ex.Ref()
	if err != nil {
		t.Fatal(err)
	}
	r := &rig{t: t, ctx: ctx, chain: chain, client: client, sched: map[string]*summary.Schedule{ref: ex}}
	r.board = enforce.NewBoard(th, now)
	common := station.Config{
		Chain: client, Now: now, Schedules: r.sched,
		Policy: station.Policy{
			DepositSat: exDeposit, SettleFeeSat: exSettleFee, RefundFeeSat: exRefundFee, FundingFeeSat: exFundingFee,
			RefundBlocks: exRefundBlocks, InitialSpendSat: exInitialSpend, MineOnBroadcast: true, Grace: grace,
		},
	}
	if tweak != nil {
		tweak(&common.Policy)
	}
	pc := common
	pc.Role = contract.RolePayee
	pc.Deriver = keys.LabDeriver("payee")
	pc.Board = r.board
	pc.Escalator = &enforce.RecordEscalator{Path: filepath.Join(dir, "escalations.jsonl")}
	if r.payee, err = station.NewServer(ctx, pc, filepath.Join(dir, "payee")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.payee.Close)
	if err := r.payee.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	r.tee = serve(t, r.payee.TeeHandler())
	yc := common
	yc.Role = contract.RolePayer
	yc.Deriver = payer
	yc.Contract = c
	yc.Wallet = &station.LabWallet{D: payer, F: faucet}
	yc.StatePath = filepath.Join(dir, "payer.json")
	if r.payer, err = station.NewPayer(yc); err != nil {
		t.Fatal(err)
	}
	if r.link, err = r.payer.Connect(ctx, r.payee.Addr()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.link.Close)
	return r
}

// payeeStation is the payee server's station for the channel (nil before
// the contract is accepted).
func (r *rig) payeeStation() *station.Station {
	if sts := r.payee.Stations(); len(sts) > 0 {
		return sts[0]
	}
	return nil
}

// quiesce waits until every message either end sent has been handled.
func (r *rig) quiesce() error {
	ctx, cancel := context.WithTimeout(r.ctx, 60*time.Second)
	defer cancel()
	stable := 0
	for {
		p, q := r.link.Stats(), r.payee.ConnStats()
		if p.Queued == p.Written && q.Queued == q.Written && p.Written == q.Handled && q.Written == p.Handled {
			if stable++; stable >= 3 {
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

// stepAll steps the payee then the payer, waiting after each, twice (a
// step's answers can make the next step's work).
func (r *rig) stepAll() {
	r.t.Helper()
	for i := 0; i < 2; i++ {
		r.payee.Step(r.ctx)
		if err := r.quiesce(); err != nil {
			r.t.Fatal(err)
		}
		r.payer.Step(r.ctx)
		if err := r.quiesce(); err != nil {
			r.t.Fatal(err)
		}
	}
}

// waitFor polls cond until it holds or the deadline passes.
func waitFor(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", d, what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// pinnedPayee is the operator's payee identity as an agent is configured
// with it: hex, through the strict gate.
func pinnedPayee(t *testing.T) *ec.PublicKey {
	t.Helper()
	pub, err := keys.ParsePubKeyHex(keys.PubKeyHex(keys.LabKey("payee").PubKey()))
	if err != nil {
		t.Fatal(err)
	}
	return pub
}
