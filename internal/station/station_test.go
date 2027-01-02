package station

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"

	"github.com/lightwebinc/bcommon/sigbackend"
	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/lane"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/summary"
)

// TestMain keeps the stations' files in memory where it can (modelTmp): every
// station syncs its state at each step, and the tests would wait for the disk.
func TestMain(m *testing.M) {
	if split {
		fmt.Println("station: nothing run here (built with the stationsplit tag)")
		os.Exit(0)
	}
	sigbackend.InstallBest()
	_ = os.Setenv("TMPDIR", modelTmp())
	os.Exit(m.Run())
}

const subject = "cu_lab000000001"

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) Set(t time.Time) {
	c.mu.Lock()
	c.t = t
	c.mu.Unlock()
}

// rig is a payer station and a payee server on loopback over a lab chain.
type rig struct {
	t      *testing.T
	ctx    context.Context
	clock  *clock
	chain  *labchain.Chain
	client *labchain.Client
	board  *enforce.Board
	c      *contract.Contract
	qcfg   Config
	pcfg   Config
	dir    string
	sv     *Server
	payer  *Station
	link   *Link
	cum    map[string]uint64
	// reads: the payee's meter readings, in order (for an agent's own meter).
	reads []meter.Reading
	// closing: what runs is closed when the test ends.
	closing bool
}

func newRig(t *testing.T, mutate func(*contract.Contract)) *rig {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	chain, err := labchain.New(labchain.Options{Seed: 3})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(LabChainHandler(chain))
	t.Cleanup(ts.Close)
	addr := strings.TrimPrefix(ts.URL, "http://")
	client, err := labchain.NewClient(addr)
	if err != nil {
		t.Fatal(err)
	}
	faucet, err := NewFaucetClient(addr)
	if err != nil {
		t.Fatal(err)
	}
	start, _ := canon.ParseTime("2026-09-28T00:00:00Z")
	r := &rig{t: t, ctx: ctx, clock: &clock{t: start}, chain: chain, client: client, dir: t.TempDir(), cum: map[string]uint64{}}
	r.board = enforce.NewBoard(enforce.Throttle{BytesPerSecond: 1000}, r.clock.Now)
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	sch := map[string]*summary.Schedule{ref: ex}
	r.c = summary.ExampleContract("station test "+t.Name(), contract.SchemaUsageV1, []string{subject}, []string{contract.DirEgress, contract.DirIngress})
	if mutate != nil {
		mutate(r.c)
	}
	pol := Policy{DepositSat: 100_000, SettleFeeSat: 300, RefundFeeSat: 200, FundingFeeSat: 100, InitialSpendSat: 2_000, MineOnBroadcast: true}
	r.qcfg = Config{Role: contract.RolePayee, Deriver: keys.LabDeriver("payee"), Schedules: sch, Chain: client, Now: r.clock.Now, Board: r.board, Policy: pol, Lane: testLane}
	r.pcfg = Config{Role: contract.RolePayer, Deriver: keys.LabDeriver("payer"), Schedules: sch, Chain: client, Now: r.clock.Now, Policy: pol,
		Contract: r.c, StatePath: filepath.Join(r.dir, "payer.json"), Lane: testLane}
	r.pcfg.Wallet = &LabWallet{D: r.pcfg.Deriver, F: faucet}
	return r
}

// plain puts both stations on the plain lane, where the station's own
// checks are the only ones a forged envelope meets.
func (r *rig) plain() {
	r.qcfg.Session, r.pcfg.Session = lane.SessionPlain, lane.SessionPlain
}

func (r *rig) start() {
	r.t.Helper()
	var err error
	if r.sv, err = NewServer(r.ctx, r.qcfg, filepath.Join(r.dir, "payee")); err != nil {
		r.t.Fatal(err)
	}
	if err := r.sv.Listen("127.0.0.1:0"); err != nil {
		r.t.Fatal(err)
	}
	if r.payer == nil {
		if r.payer, err = NewPayer(r.pcfg); err != nil {
			r.t.Fatal(err)
		}
	}
	if r.link, err = r.payer.Connect(r.ctx, r.sv.Addr()); err != nil {
		r.t.Fatal(err)
	}
	if !r.closing { // once, or the list keeps every start's stations
		r.closing = true
		r.t.Cleanup(func() {
			r.link.Close()
			r.sv.Close()
		})
	}
	r.step()
}

// quiesceMargin is how long before the test binary's own deadline
// (go test -timeout) a quiesce gives up, so its counters are reported
// before the binary panics.
//
// A quiesce has no limit of its own: no span of wall-clock time tells a
// lane that never settles from one that is slow. A handler derives a
// leg's key window under its station's lock, seconds of processor time
// under the race detector, and with many tests in parallel on few
// processors (go test -cpu 2 on a large host still runs GOMAXPROCS-at-start
// tests at once) one handler has taken more than three minutes. The only
// budget is the run's.
const quiesceMargin = 20 * time.Second

// testLane is the lane limits of the stations under test: no idle limit to
// speak of. The lane's idle limit is a real-time read deadline (ten
// minutes by default), while the tests run on their own clock: a test
// whose lane carries nothing for a while (every proof acknowledged, the
// close notices past their bound) loses its connections once the run is
// slow enough, and a closed lane never balances its counters.
var testLane = lane.Limits{Idle: 24 * time.Hour}

// liveConns is the number of lane connections the server holds.
func (sv *Server) liveConns() int {
	sv.mu.Lock()
	defer sv.mu.Unlock()
	return len(sv.conns)
}

// lanePair is the two ends of one lane: the payer's link and the payee's
// server.
type lanePair struct {
	link *Link
	sv   *Server
}

// laneCounters reads every frame counter of the lanes, one after another.
func laneCounters(lanes []lanePair) []lane.Stats {
	out := make([]lane.Stats, 0, 2*len(lanes))
	for _, x := range lanes {
		out = append(out, x.link.Stats(), x.sv.ConnStats())
	}
	return out
}

// quiesceLanes returns once nothing is in flight on any of the lanes: no
// frame queued and unwritten, none written and unhandled, on all of them
// at one instant. A handler queues its replies before its frame counts as
// handled (on its own lane or, for a station of two halves, on another of
// these lanes), so at such an instant nothing more will move until the
// test acts. A lane both of whose ends are closed fails at once.
//
// The counters are read one after another, not at one instant, so one
// balanced reading proves nothing: a reply queued, written and handled
// between two of its reads can look balanced with a frame in flight. Two
// readings that are equal do: a counter only rises, so each kept its value
// from its first read to its second, and all of them held those values at
// the instant between the two readings. The sleep is only the poll
// interval.
func quiesceLanes(t *testing.T, lanes ...lanePair) {
	t.Helper()
	balanced := func(c []lane.Stats) bool {
		for i := 0; i < len(c); i += 2 {
			p, q := c[i], c[i+1]
			if p.Queued != p.Written || q.Queued != q.Written || p.Written != q.Handled || q.Written != p.Handled {
				return false
			}
		}
		return true
	}
	deadline, limited := t.Deadline()
	deadline = deadline.Add(-quiesceMargin)
	var prev []lane.Stats
	for {
		cur := laneCounters(lanes)
		if balanced(cur) && slices.Equal(prev, cur) {
			return
		}
		for i, x := range lanes {
			select {
			case <-x.link.Done():
				// The server's side is gone too and the link counted
				// frames: the two ends can never balance.
				if x.sv.liveConns() == 0 && cur[2*i] != (lane.Stats{}) {
					t.Fatalf("lane %d is closed with frames counted, it cannot quiesce (link, server per lane): %+v", i, cur)
				}
			default:
			}
		}
		if limited && time.Now().After(deadline) {
			t.Fatalf("not quiescent %s before the run's deadline (link, server per lane): %+v", quiesceMargin, cur)
		}
		prev = cur
		time.Sleep(time.Millisecond)
	}
}

func (r *rig) quiesce() {
	r.t.Helper()
	quiesceLanes(r.t, lanePair{r.link, r.sv})
}

func (r *rig) step() {
	r.t.Helper()
	for i := 0; i < 2; i++ {
		r.sv.Step(r.ctx)
		r.quiesce()
		r.payer.Step(r.ctx)
		r.quiesce()
	}
}

func (r *rig) payee() *Station {
	r.t.Helper()
	sts := r.sv.Stations()
	if len(sts) != 1 {
		r.t.Fatalf("%d payee stations", len(sts))
	}
	return sts[0]
}

// reading is name's meter reading of period n: bytes of traffic, the
// cumulative r.cum has.
func (r *rig) reading(name string, n, bytes uint64) meter.Reading {
	r.t.Helper()
	c := r.payer.Contract()
	ps, pe, _ := summary.PeriodBounds(c, n)
	w := &meter.UsageWire{
		ConsumerID: subject, EdgeID: "lab-edge-1", Bytes: bytes, BytesTotal: r.cum[name], Epoch: 1,
		RecordID: fmt.Sprintf("%s-%d", name, n), PeriodStart: canon.FormatTime(ps), PeriodEnd: canon.FormatTime(pe),
		Classes: map[string]meter.ClassVolume{"tx": {Bytes: bytes}},
	}
	rd, ok, err := meter.UsageRecordConfig{Contract: c, EdgeID: "lab-edge-1"}.Map(w, 0)
	if err != nil || !ok {
		r.t.Fatalf("map: %v", err)
	}
	return rd
}

// period meters one period of traffic on both sides (payer bytes scaled by
// bp) and closes it.
func (r *rig) period(n uint64, bytes, bp uint64) {
	r.t.Helper()
	c := r.payer.Contract()
	_, pe, _ := summary.PeriodBounds(c, n)
	for _, side := range []struct {
		name string
		st   *Station
		b    uint64
	}{{"payee", r.payee(), bytes}, {"payer", r.payer, bytes * bp / 10_000}} {
		r.cum[side.name] += side.b
		rd := r.reading(side.name, n, side.b)
		if _, err := side.st.Ingest(rd); err != nil {
			r.t.Fatal(err)
		}
		if side.name == "payee" {
			r.reads = append(r.reads, rd)
		}
	}
	r.clock.Set(pe.Add(3 * time.Second))
	r.step()
}

func TestChannelRunsAndResumes(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	pi := r.payer.Info()
	if pi.Status != StatusAccepted || pi.ActiveLeg != 1 || pi.BestSeq != 1 {
		t.Fatalf("opening: %+v", pi)
	}
	for n := uint64(1); n <= 4; n++ {
		r.period(n, 2_000_000, 9_990)
	}
	pi, qi := r.payer.Info(), r.payee().Info()
	if pi.Reconciled != 4 || qi.Reconciled != 4 || pi.BestCum != qi.BestCum || qi.Gate.Action != enforce.ActionFunded {
		t.Fatalf("after 4 periods: payer %+v payee %+v", pi, qi)
	}
	ph, _ := r.payer.Reconciled(4)
	qh, _ := r.payee().Reconciled(4)
	if ph != qh {
		t.Fatal("the two sides reconciled different summaries")
	}
	// Restart both from their state files.
	r.link.Close()
	r.sv.Close()
	var err error
	if r.payer, err = Restore(r.ctx, r.pcfg); err != nil {
		t.Fatal(err)
	}
	r.start()
	pa, qa := r.payer.Info(), r.payee().Info()
	if pa.BestSeq != pi.BestSeq || pa.BestCum != pi.BestCum || pa.Reconciled != 4 || qa.BestCum != qi.BestCum || qa.ActiveLeg != qi.ActiveLeg ||
		len(qa.Settlements) != len(qi.Settlements) {
		t.Fatalf("resume: payer %+v -> %+v, payee %+v -> %+v", pi, pa, qi, qa)
	}
	// And the channel carries on.
	r.period(5, 2_000_000, 9_990)
	if got := r.payer.Info(); got.Reconciled != 5 || got.BestSeq <= pi.BestSeq {
		t.Fatalf("after resume: %+v", got)
	}
	// Close.
	if err := r.payer.Close(r.ctx, "test"); err != nil {
		t.Fatal(err)
	}
	r.quiesce()
	if !r.payer.Info().Closed || !r.payee().Info().Closed {
		t.Fatal("not closed")
	}
}

func TestContractRejected(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.qcfg.Policy.AcceptContract = func(*contract.Contract) (string, *contract.Contract) { return "not_today", nil }
	r.start()
	if pi := r.payer.Info(); pi.Status != StatusRejected || len(r.sv.Stations()) != 0 {
		t.Fatalf("rejected: %+v, %d stations", pi, len(r.sv.Stations()))
	}
}

// TestUnattributableRefusal: a COMMITMENT whose envelope claims the payer
// but is signed by someone else, carrying a bad payer_sig, is refused
// against the connection, never against the channel's ban budget, and gets
// no reply; the honest payer carries on.
//
// It runs on the plain lane: on BRC-103 the lane refuses such an envelope
// before the station sees it (TestSessionForgeryStopsAtLane).
func TestUnattributableRefusal(t *testing.T) {
	r := newRig(t, nil)
	r.plain()
	r.start()
	q := r.payee()
	ch := q.Channel()
	c, err := lane.Dial(r.ctx, r.sv.Addr(), lane.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for i := 0; i < 5; i++ {
		cm := &channel.Commitment{Channel: ch, Leg: 1, Seq: uint32(100 + i), CumulativeSat: 50_000, PayerSig: []byte{0x30, 0x06, 0x02, 0x01, 0x01, 0x02, 0x01, 0x01}}
		body, _ := cm.Encode()
		e, err := lane.Seal(lane.DeriverSigner{D: keys.LabDeriver("mallory")}, ch, channel.TypeCommitment, uint64(1000+i), r.clock.Now(), body)
		if err != nil {
			t.Fatal(err)
		}
		e.Sender = keys.PubKeyHex(keys.LabKey("payer").PubKey()) // claims to be the payer
		if err := c.Send(e); err != nil {
			t.Fatal(err)
		}
	}
	// Wait for the server to handle all five (a fixed sleep flaked under a
	// loaded full-suite run), bounded.
	unverified := 0
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		unverified = 0
		for _, e := range q.Events() {
			if e.Kind == "lane_refused" && strings.Contains(e.Detail, "envelope unverified") {
				unverified++
			}
		}
		if unverified >= 5 || time.Now().After(deadline) {
			break
		}
	}
	c.Close()
	time.Sleep(100 * time.Millisecond) // the server drops the connection from its counters
	if unverified != 5 {
		t.Fatalf("%d of 5 forged commitments refused against the connection", unverified)
	}
	qi := q.Info()
	for reason, n := range qi.Results {
		if reason != channel.ResultAccepted && n > 0 {
			t.Fatalf("an unattributable refusal was counted: %v", qi.Results)
		}
	}
	// The payer's commitments are still accepted (the ban budget did not move).
	r.period(1, 2_000_000, 10_000)
	if got := r.payer.Info(); got.BestSeq < 2 || got.Results[channel.ResultAccepted] < 2 {
		t.Fatalf("payer after the flood: %+v", got)
	}
}

func TestStateFileGuards(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	path := filepath.Join(t.TempDir(), "s.json")
	cfg := r.pcfg
	cfg.StatePath = path
	for name, body := range map[string]string{
		"not json":      "{",
		"float":         `{"v":1.5}`,
		"wrong version": `{"v":9,"role":"payer","contract":{},"ops":[],"snap":{}}`,
		"wrong role":    `{"v":2,"role":"payee","contract":{},"ops":[],"snap":{}}`,
	} {
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Restore(r.ctx, cfg); err == nil {
			t.Errorf("%s: restored", name)
		}
	}
	// A file of the version before the commitment token is refused, and the
	// refusal names both versions.
	if StateVersion != 2 {
		t.Fatalf("state version %d", StateVersion)
	}
	if err := os.WriteFile(path, []byte(`{"v":1,"role":"payer","contract":{},"ops":[],"snap":{}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Restore(r.ctx, cfg); !errors.Is(err, ErrState) || !strings.Contains(err.Error(), "version 1") || !strings.Contains(err.Error(), "version 2") {
		t.Errorf("version 1 state: %v", err)
	}
	big, _ := os.Create(path)
	if err := big.Truncate(MaxStateBytes + 1); err != nil {
		t.Fatal(err)
	}
	big.Close()
	if _, err := Restore(r.ctx, cfg); !errors.Is(err, ErrState) {
		t.Errorf("oversized state: %v", err)
	}
}

func TestLoopbackClients(t *testing.T) {
	t.Parallel()
	for _, a := range []string{"192.0.2.1:80", "localhost:80", "0.0.0.0:80"} {
		if _, err := NewFaucetClient(a); !errors.Is(err, labchain.ErrNotLoopback) {
			t.Errorf("faucet %s: %v", a, err)
		}
		if _, err := NewTeeClient(a); !errors.Is(err, labchain.ErrNotLoopback) {
			t.Errorf("tee %s: %v", a, err)
		}
	}
}

// fakeTee serves recorded tee records with forged ones spliced in.
type fakeTee struct{ recs []TeeRecord }

func (f *fakeTee) Tee(_ context.Context, ch string, since uint64) (*TeeResponse, error) {
	out := &TeeResponse{Channel: ch, Next: since, Records: []TeeRecord{}}
	if len(f.recs) > 0 {
		out.First, out.Last = f.recs[0].I, f.recs[len(f.recs)-1].I
	}
	for _, r := range f.recs {
		if r.I > since {
			out.Records = append(out.Records, r)
			out.Next = r.I
		}
	}
	return out, nil
}

func TestAgentVerifiesAndRefusesForgeries(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	for n := uint64(1); n <= 3; n++ {
		r.period(n, 2_000_000, 9_990)
	}
	q := r.payee()
	ch := q.Channel()
	real := q.Tee(0, 0).Records
	// Splice in, right after the first genuine leg descriptor: the same
	// descriptor replayed, one signed by the payer, and one for another
	// channel, each under a fresh tee index.
	var recs []TeeRecord
	idx := uint64(0)
	add := func(kind string, data []byte) {
		idx++
		recs = append(recs, TeeRecord{I: idx, Kind: kind, Data: data})
	}
	spliced := false
	for _, rec := range real {
		add(rec.Kind, rec.Data)
		if rec.Kind == teeDesc && !spliced && strings.Contains(string(rec.Data), lane.TypeLegDescriptor) {
			spliced = true
			add(teeDesc, rec.Data) // replayed
			lk, _ := keys.PayeeLegKeys(keys.LabDeriver("payee"), keys.LabKey("payer").PubKey(), ch, 2)
			forged, _ := lane.SignDoc(keys.LabDeriver("payer"), ch, lane.NewLegDescriptor(ch, 99, channel.Leg{Index: 2, Keys: lk, DepositSat: 1, RefundLockTime: 9}))
			b, _ := json.Marshal(forged)
			add(teeDesc, b) // signed by the payer
			other, _ := keys.ParseChannelID(strings.Repeat("cd", 32))
			wrong, _ := lane.SignDoc(keys.LabDeriver("payee"), other, lane.NewLegDescriptor(other, 100, channel.Leg{Index: 2, Keys: lk, DepositSat: 1, RefundLockTime: 9}))
			b, _ = json.Marshal(wrong)
			add(teeDesc, b) // another channel
		}
	}
	if !spliced {
		t.Fatal("no leg descriptor on the tee")
	}
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	ag, err := NewAgent(AgentConfig{Payee: keys.LabKey("payee").PubKey(), Channel: ch, Schedules: map[string]*summary.Schedule{ref: ex},
		Tee: &fakeTee{recs: recs}, Now: r.clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	if err := ag.Follow(r.ctx); err != nil {
		t.Fatal(err)
	}
	ai, qi := ag.Info(), q.Info()
	if ai.Refused["descriptor"] != 3 {
		t.Fatalf("refused %v, want 3 descriptors", ai.Refused)
	}
	if ai.BestCum != qi.BestCum || ai.BestSeq != qi.BestSeq || ai.Reconciled != qi.Reconciled || ai.ActiveLeg != qi.ActiveLeg {
		t.Fatalf("agent %+v, payee %+v", ai, qi)
	}
	// Commitment-backed gates hold a stop until a new commitment: the
	// agent's, the payee station's, and the payee's gate rebuilt from its
	// state file.
	if ag.gate == nil || !ag.gate.Config().HoldStop {
		t.Fatal("the agent's prepay gate does not hold a stop")
	}
	if !q.Gate().Config().HoldStop {
		t.Fatal("the payee's prepay gate does not hold a stop")
	}
	if q.cfg.StatePath == "" {
		t.Fatal("the payee keeps no state file")
	}
	if g, _ := heldGate(q.cfg, q.cfg.StatePath); g == nil || !g.Config().HoldStop {
		t.Fatal("the payee's restored prepay gate does not hold a stop")
	}
	// An agent pinned to another payee follows nothing.
	ag2, _ := NewAgent(AgentConfig{Payee: keys.LabKey("someone else").PubKey(), Channel: ch, Schedules: map[string]*summary.Schedule{ref: ex},
		Tee: &fakeTee{recs: recs}, Now: r.clock.Now})
	_ = ag2.Follow(r.ctx)
	if ag2.Info().Following {
		t.Fatal("an agent followed a contract naming another payee")
	}
}

// TestAgentHoldsNoPrivateKey: nothing reachable from an Agent's own fields
// is a private key or anything that can sign.
func TestAgentHoldsNoPrivateKey(t *testing.T) {
	t.Parallel()
	bad := []reflect.Type{reflect.TypeOf(&ec.PrivateKey{}), reflect.TypeOf(&keys.LocalDeriver{})}
	derIface := reflect.TypeOf((*keys.Deriver)(nil)).Elem()
	signer := reflect.TypeOf((*lane.Signer)(nil)).Elem()
	for _, typ := range []reflect.Type{reflect.TypeOf(Agent{}), reflect.TypeOf(AgentConfig{})} {
		for i := 0; i < typ.NumField(); i++ {
			f := typ.Field(i)
			if f.Type == bad[0] || f.Type == bad[1] || f.Type == derIface || f.Type == signer {
				t.Fatalf("%s field %s can hold a key or sign", typ.Name(), f.Name)
			}
		}
	}
	// And its channel core is verify-only: it cannot counter-sign.
	r := newRig(t, nil)
	r.start()
	q := r.payee()
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	ag, err := NewAgent(AgentConfig{Payee: keys.LabKey("payee").PubKey(), Channel: q.Channel(), Schedules: map[string]*summary.Schedule{ref: ex},
		Tee: &fakeTee{recs: q.Tee(0, 0).Records}, Now: r.clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	if err := ag.Follow(r.ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := ag.payee.AckOpen(&channel.Open{ContractHash: ag.hash, Leg: 2}, 0); err == nil || !strings.Contains(err.Error(), "verify-only") {
		t.Fatalf("the agent's payee counter-signed or failed otherwise: %v", err)
	}
}

// flakyChain fails the first n submissions.
type flakyChain struct {
	Chain
	mu sync.Mutex
	n  int
}

func (f *flakyChain) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	f.mu.Lock()
	fail := f.n > 0
	if fail {
		f.n--
	}
	f.mu.Unlock()
	if fail {
		return chainhash.Hash{}, errors.New("lab: broadcast refused (injected)")
	}
	return f.Chain.Submit(ctx, raw)
}

// TestSettlementBroadcastRetried: a settlement whose broadcast fails is
// kept and retried on the next step, never dropped.
func TestSettlementBroadcastRetried(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	flaky := &flakyChain{Chain: r.client}
	r.qcfg.Chain = flaky
	r.start()
	r.period(1, 2_000_000, 10_000)
	flaky.mu.Lock()
	flaky.n = 1
	flaky.mu.Unlock()
	if err := r.payer.Close(r.ctx, "test"); err != nil {
		t.Fatal(err)
	}
	r.quiesce()
	if qi := r.payee().Info(); !qi.Pending || r.payer.Info().Closed {
		t.Fatalf("after a failed broadcast: payee pending %v, payer closed %v", qi.Pending, r.payer.Info().Closed)
	}
	r.step()
	if qi := r.payee().Info(); qi.Pending || !qi.Closed || !r.payer.Info().Closed {
		t.Fatalf("after the retry: payee %+v, payer closed %v", qi, r.payer.Info().Closed)
	}
}

// TestRefundSafetySettlesAndChannelContinues: with no successor leg, the
// payee settles at the refund-safety trigger, on its own: at the smallest
// commitment at or above its settled floor, returning what it paid above
// the floor in a credit refund to the payer's leg 1 refund key. The
// payer verifies both on chain, opens the next leg from what the payee
// kept, and the channel carries on.
func TestRefundSafetySettlesAndChannelContinues(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 8
	r.start()
	r.period(1, 2_000_000, 10_000)
	legs := r.payer.Info().Legs
	if len(legs) != 1 {
		t.Fatalf("legs %+v", legs)
	}
	lock := legs[0].RefundLockTime
	for {
		h, err := r.client.CurrentHeight(r.ctx)
		if err != nil {
			t.Fatal(err)
		}
		if h+2 >= lock {
			break
		}
		if _, err := r.client.Mine(r.ctx, 1); err != nil {
			t.Fatal(err)
		}
	}
	r.step()
	qi := r.payee().Info()
	if len(qi.Settlements) != 1 || qi.Settlements[0].Reason != "refund_safety" {
		t.Fatalf("settlements %+v", qi.Settlements)
	}
	st := qi.Settlements[0]
	if len(qi.Credits) != 1 || !qi.Credits[0].Sent || qi.Credits[0].Leg != 1 || qi.Credits[0].Seq != st.Seq {
		t.Fatalf("credits %+v", qi.Credits)
	}
	cr := qi.Credits[0]
	// Settled at the floor: the commitment less the credit due is the
	// floor, and the payer got all of it back (the payee's share paid the
	// fee).
	if st.Cumulative-cr.DueSat != qi.Floor || cr.RefundSat != cr.DueSat || st.Cumulative >= qi.BestCum {
		t.Fatalf("settled %+v, credit %+v, floor %d, best %d", st, cr, qi.Floor, qi.BestCum)
	}
	settled := st.Cumulative - cr.RefundSat
	r.period(2, 2_000_000, 10_000)
	pi, qi := r.payer.Info(), r.payee().Info()
	if pi.ActiveLeg != 2 || qi.ActiveLeg != 2 || qi.BestSeq <= 2 || qi.BestCum <= settled {
		t.Fatalf("after the refund-safety settlement: payer %+v payee %+v", pi, qi)
	}
	if pi.Legs[1].Base != settled || qi.Legs[1].Base != settled {
		t.Fatalf("leg 2 base %d (payee %d), settled net %d", pi.Legs[1].Base, qi.Legs[1].Base, settled)
	}
	if len(pi.Credits) != 1 || pi.Credits[0].Txid != cr.Txid || pi.Credits[0].RefundSat != cr.RefundSat {
		t.Fatalf("payer credits %+v", pi.Credits)
	}
	id, _ := chainhash.NewHashFromHex(cr.Txid)
	if st := r.chain.TxStatus(*id); !st.Known || st.Confirmations < 1 {
		t.Fatalf("credit refund %s not mined", cr.Txid)
	}
	// The refund of leg 1 can never be mined now: its funding is spent.
	if _, err := r.payer.Refund(r.ctx, 1); err == nil {
		t.Fatal("refund of a settled leg accepted")
	}
	// The sweeper's list: the payee's change of the credit refund, output
	// 1 under its credit key; the settlement token it spent is not held.
	refs, err := Tokens(r.payeeState())
	if err != nil {
		t.Fatal(err)
	}
	var change bool
	for _, ref := range refs {
		if ref.Held != "" {
			t.Fatalf("token held after its credit was returned: %+v", ref)
		}
		change = change || (ref.Kind == "credit" && ref.Txid == cr.Txid && ref.Vout == 1 && ref.Sat == cr.ChangeSat)
	}
	if cr.ChangeSat == 0 || !change {
		t.Fatalf("credit change not listed: %+v, credit %+v", refs, cr)
	}
	// Journal replay: both sides restore the settlement net of the credit
	// refund, and the credit record with it.
	pi, qi = r.payer.Info(), r.payee().Info()
	p2, q2 := r.replayed()
	sameMoney(t, "payer", pi, p2)
	sameMoney(t, "payee", qi, q2)
}

type downTee struct{}

func (downTee) Tee(context.Context, string, uint64) (*TeeResponse, error) {
	return nil, errors.New("down")
}

// TestAgentCaughtUp: an agent is caught up only once a Follow has read the
// tee to its end; until then its process holds the feed.
func TestAgentCaughtUp(t *testing.T) {
	t.Parallel()
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	var ch keys.ChannelID
	ch[0] = 1
	down, err := NewAgent(AgentConfig{Payee: keys.LabKey("payee").PubKey(), Channel: ch,
		Schedules: map[string]*summary.Schedule{ref: ex}, Tee: downTee{}})
	if err != nil {
		t.Fatal(err)
	}
	if err := down.Follow(context.Background()); err == nil || down.CaughtUp() {
		t.Fatalf("a tee that is down: caught up %v", down.CaughtUp())
	}
	up, err := NewAgent(AgentConfig{Payee: keys.LabKey("payee").PubKey(), Channel: ch,
		Schedules: map[string]*summary.Schedule{ref: ex}, Tee: &fakeTee{}})
	if err != nil {
		t.Fatal(err)
	}
	if up.CaughtUp() {
		t.Fatal("caught up before any Follow")
	}
	if err := up.Follow(context.Background()); err != nil || !up.CaughtUp() {
		t.Fatalf("follow: %v, caught up %v", err, up.CaughtUp())
	}
}

// chanTee routes a tee read to the channel's own records, as one payee tee
// serves every channel.
type chanTee map[string]*fakeTee

func (c chanTee) Tee(ctx context.Context, ch string, since uint64) (*TeeResponse, error) {
	if f := c[ch]; f != nil {
		return f.Tee(ctx, ch, since)
	}
	return (&fakeTee{}).Tee(ctx, ch, since)
}

// TestAgentsShareOneBoard: several channel agents on one board (bflow-agent
// with repeated -channel) serve every channel in one feed, each under its own
// id, and the feed's credit window is the smallest of theirs.
func TestAgentsShareOneBoard(t *testing.T) {
	t.Parallel()
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	board := enforce.NewBoard(enforce.Throttle{BytesPerSecond: 1, PacketsPerSecond: 1}, nil)
	tee := chanTee{}
	var ags []*Agent
	var ids []string
	for _, name := range []string{"a", "b"} {
		// A subtest each: the rig names its contract (and so its channel)
		// after the test.
		t.Run(name, func(t *testing.T) {
			r := newRig(t, nil)
			r.start()
			r.period(1, 2_000_000, 10_000)
			q := r.payee()
			id := q.Channel().String()
			if tee[id] != nil {
				t.Fatal("two rigs share a channel id")
			}
			tee[id] = &fakeTee{recs: q.Tee(0, 0).Records}
			ag, err := NewAgent(AgentConfig{Payee: keys.LabKey("payee").PubKey(), Channel: q.Channel(),
				Schedules: map[string]*summary.Schedule{ref: ex}, Tee: tee, Board: board, Now: r.clock.Now})
			if err != nil {
				t.Fatal(err)
			}
			ags, ids = append(ags, ag), append(ids, id)
		})
	}
	if len(ags) != 2 {
		t.Fatal("rigs failed")
	}
	for _, ag := range ags {
		if err := ag.Follow(context.Background()); err != nil || !ag.CaughtUp() {
			t.Fatalf("follow: %v, caught up %v", err, ag.CaughtUp())
		}
	}
	// The second channel's meter fails once its contract is known: held
	// throttled at once, the first unaffected.
	ags[1].SetHold(enforce.ReasonNoMeter)
	f := board.Feed()
	if len(f.Channels) != 2 {
		t.Fatalf("feed lists %d channels, want 2", len(f.Channels))
	}
	for _, id := range ids {
		e, ok := f.Channels[id]
		if !ok || len(e.Subjects) == 0 {
			t.Errorf("channel %.8s: listed %v, entry %+v", id, ok, e)
		}
	}
	if f.CreditWindowMS == 0 {
		t.Error("no credit window")
	}
	if e := f.Channels[ids[0]]; e.State != enforce.ActionFunded {
		t.Errorf("first channel %q, want funded", e.State)
	}
	if e := f.Channels[ids[1]]; e.State != enforce.ActionThrottled {
		t.Errorf("channel with no meter %q, want throttled", e.State)
	}
	if st := board.Gate(ids[1]).Status(); st.Reason != enforce.ReasonNoMeter {
		t.Errorf("reason %q", st.Reason)
	}
}

// unknownTee answers as a payee's tee for a channel it does not know.
type unknownTee struct{}

func (unknownTee) Tee(context.Context, string, uint64) (*TeeResponse, error) {
	return nil, fmt.Errorf("%w: unknown channel", ErrTeeUnknown)
}

// TestAgentUnknownChannelSettles: a channel the payee's tee does not know
// settles (it does not hold the feed for the others), lists nothing, and is
// followed again once the tee knows it.
func TestAgentUnknownChannelSettles(t *testing.T) {
	t.Parallel()
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	var ch keys.ChannelID
	ch[0] = 7
	board := enforce.NewBoard(enforce.Throttle{}, nil)
	sw := &switchTee{cur: unknownTee{}}
	ag, err := NewAgent(AgentConfig{Payee: keys.LabKey("payee").PubKey(), Channel: ch,
		Schedules: map[string]*summary.Schedule{ref: ex}, Tee: sw, Board: board})
	if err != nil {
		t.Fatal(err)
	}
	if ag.Settled() {
		t.Fatal("settled before any Follow")
	}
	if err := ag.Follow(context.Background()); !errors.Is(err, ErrTeeUnknown) || !ag.Settled() || ag.CaughtUp() {
		t.Fatalf("unknown: %v, settled %v", err, ag.Settled())
	}
	if len(board.Feed().Channels) != 0 {
		t.Fatal("an unknown channel is listed")
	}
	sw.cur = downTee{}
	if err := ag.Follow(context.Background()); err == nil || ag.Settled() {
		t.Fatalf("a tee that is down settles: %v", err)
	}
	sw.cur = &fakeTee{}
	if err := ag.Follow(context.Background()); err != nil || !ag.CaughtUp() {
		t.Fatalf("known again: %v", err)
	}
}

type switchTee struct{ cur TeeSource }

func (s *switchTee) Tee(ctx context.Context, ch string, since uint64) (*TeeResponse, error) {
	return s.cur.Tee(ctx, ch, since)
}

// TestTeeClientUnknown: the tee client reads a 404 as ErrTeeUnknown and
// any other failure as not.
func TestTeeClientUnknown(t *testing.T) {
	t.Parallel()
	code := http.StatusNotFound
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "unknown channel", code) }))
	defer ts.Close()
	cl, err := NewTeeClient(strings.TrimPrefix(ts.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cl.Tee(context.Background(), "c", 0); !errors.Is(err, ErrTeeUnknown) {
		t.Fatalf("404: %v", err)
	}
	code = http.StatusServiceUnavailable
	if _, err := cl.Tee(context.Background(), "c", 0); err == nil || errors.Is(err, ErrTeeUnknown) {
		t.Fatalf("503: %v", err)
	}
}

// returnedOn is the credit a station's info records returned with leg's
// settlement.
func returnedOn(i Info, leg uint32) uint64 {
	var n uint64
	for _, c := range i.Credits {
		if c.Leg == leg && c.Sent {
			n += c.RefundSat
		}
	}
	return n
}
