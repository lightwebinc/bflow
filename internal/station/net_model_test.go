package station

// TestNetModel is a seeded, deterministic fault-injection model of a
// net-settle sovereign link (contract v4): two stations, each with its own
// chain view over one shared ground-truth lab chain, joined by a model
// lane, driven through ~40 periods of random traffic with faults, then a
// quiet tail. It checks safety at every step and liveness at the end of
// the tail. BFLOW_MODEL_SEEDS=n runs n seeds (default 300);
// BFLOW_MODEL_SEED=s runs one seed with its trace.
//
// What the model stands in for: the half-channels' METER_SUMMARY exchange
// and reconciliation (each station learns each period's reconciled floors
// after its own random lag, through Station.netReconciled); the lane (the
// stations' net messages are taken by Station.sendTap and delivered by the
// model, so envelopes, signatures and replay windows, tested elsewhere, are
// not in the loop); the wallet (a pool of lab coins funded at the start).
//
// Faults, during the fault phase: chain view errors with no verdict
// (submit, BEEF, height, root check); wrong definite verdicts from a view
// while the truth holds the transaction (a policy refusal; a conflict),
// and a view that says it holds a transaction it never passed on (the
// truth does not have it); mining held back; lane messages dropped,
// duplicated, delayed and reordered, and the lane down; a station
// restarted from its state files (Restore) before its step, or crashed
// in the middle of it: at a broadcast (what it saved by then survives,
// the broadcast and everything after it do not) or as it sends an
// acknowledgment; state saves failing; Close called by either station or
// both at random times, before period 1 ends and after the contract's end
// included. Traffic both ways, zero periods, reversals, changes below the
// minimum; expires_at on and off a period boundary; lookahead 1..3,
// stale_windows 1..4, confirmation depth 1..3.
//
// Where the scheduler is restricted, and why (each is by design, not a
// weakened invariant):
//
//   - A wrong conflict verdict is given only for a transaction the view's
//     own station does not pay. A payer whose chain says that every
//     version of its payment conflicts is told by the chain that its coin
//     is spent elsewhere, and replaces it from a fresh coin (ruling H1):
//     a chain that lies about that can make it pay twice.
//   - Every fault stretch (lane down, a view's wrong or missing answers,
//     saves failing) is shorter than half a credit window, and is followed
//     by at least half a credit window without one of its kind, and the
//     lane takes at least one message each half credit window. The payee
//     learns of a payment only from NET_SETTLEMENT and its own chain view:
//     a stretch longer than its credit window plus the stale hold makes an
//     honest payment owed by design.
//   - Faults stop when the final period (the contract's last, or a
//     close's) ends: past the resend bound (that end plus stale_windows
//     plus one credit windows) a period still unsettled is final unsettled
//     by design (ruling L2), so liveness is checked on a quiet drain.

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/summary"
)

// modelRegressions are seeds the model once failed on, kept as named
// cases (run first, every time). The model has changed since (its
// scheduler restrictions), so a seed no longer replays the exact failing
// schedule; each still runs the faults around it.
var modelRegressions = map[string]uint64{
	// The peer recorded the final period and closed; this station's notice
	// had been lost and the peer sent no more: the close never completed.
	"close notice lost after the peer closed": 89,
	// A version was built and sent while saves failed; a restart lost it
	// and paid the period again from a fresh coin: two payments mined.
	"paid while the state file could not be saved": 172,
	// Both closed; each answered the other's CLOSE with its own, forever.
	"closes answered forever": 407,
}

func TestNetModel(t *testing.T) {
	if one := os.Getenv("BFLOW_MODEL_SEED"); one != "" {
		s, err := strconv.ParseUint(one, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		if err := runModel(t, s, true); err != nil {
			t.Fatal(err)
		}
		return
	}
	names := make([]string, 0, len(modelRegressions))
	for n := range modelRegressions {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		if err := runModel(t, modelRegressions[n], false); err != nil {
			t.Fatalf("regression %s: %v", n, err)
		}
	}
	seeds := 300
	if testing.Short() || raceOn {
		seeds = 40
	}
	if v := os.Getenv("BFLOW_MODEL_SEEDS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			t.Fatal(err)
		}
		seeds = n
	}
	base := uint64(1)
	if v := os.Getenv("BFLOW_MODEL_BASE"); v != "" {
		b, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		base = b
	}
	failed := 0
	for s := base; s < base+uint64(seeds); s++ {
		if err := runModel(t, s, false); err != nil {
			failed++
			t.Errorf("seed %d: %v", s, err)
			if failed >= 5 {
				t.FailNow()
			}
		}
	}
}

// --- the model ---

type mFaults struct {
	submit, beef, height, root bool            // no verdict
	policy, conflict, fakeHold map[string]bool // wrong answers by txid
	saveFail                   bool
}

// mView is one station's chain view over the truth.
type mView struct {
	m    *model
	p    *mProc
	f    mFaults
	nSub int
}

var errModelDown = errors.New("model view: connection reset")

func (v *mView) Submit(_ context.Context, raw []byte) (chainhash.Hash, error) {
	tx, err := transaction.NewTransactionFromBytes(raw)
	if err != nil {
		return chainhash.Hash{}, err
	}
	id := *tx.TxID()
	v.m.track(tx)
	v.m.submits++
	if v.p.crashed {
		return id, errModelDown
	}
	if v.p.crashAt == crashSubmit {
		v.p.crashAt = 0
		v.p.crash()
		v.m.tracef("%s crashes at a broadcast of %s", v.p.name, short(id.String()))
		return id, errModelDown
	}
	s := id.String()
	switch {
	case v.f.submit:
		return id, errModelDown
	case v.f.policy[s]:
		return id, errors.New("realchain: the network refused the transaction: " + s + ": REJECTED: policy")
	case v.f.conflict[s]:
		return id, fmt.Errorf("model view: %w", labchain.ErrDoubleSpend)
	case v.f.fakeHold[s] && !v.m.truth.TxStatus(id).Known:
		return id, nil
	}
	return v.m.truth.SubmitRaw(raw)
}

func (v *mView) AtomicBEEF(_ context.Context, txid chainhash.Hash) ([]byte, error) {
	if v.f.beef || v.p.crashed {
		return nil, errModelDown
	}
	if v.f.conflict[txid.String()] || v.f.policy[txid.String()] {
		return nil, labchain.ErrNotFound
	}
	return v.m.truth.AtomicBEEF(txid)
}

func (v *mView) IsValidRootForHeight(ctx context.Context, root *chainhash.Hash, h uint32) (bool, error) {
	if v.f.root {
		return false, errModelDown
	}
	return v.m.truth.Tracker().IsValidRootForHeight(ctx, root, h)
}

func (v *mView) CurrentHeight(ctx context.Context) (uint32, error) {
	if v.f.height {
		return 0, errModelDown
	}
	return v.m.truth.Tracker().CurrentHeight(ctx)
}

func (v *mView) Mine(context.Context, int) (uint32, error) {
	return 0, errors.New("model view: the model mines")
}

// mWallet hands out lab coins funded at the start, in order.
type mWallet struct {
	d    keys.Deriver
	pool []*transaction.Transaction
	ids  []string
	next int
}

func (w *mWallet) Inputs(_ context.Context, sats uint64) ([]settle.WalletInput, *script.Script, error) {
	if w.next >= len(w.pool) {
		return nil, nil, errors.New("model wallet: empty")
	}
	tx, id := w.pool[w.next], w.ids[w.next]
	w.next++
	if tx.Outputs[0].Satoshis < sats {
		return nil, nil, fmt.Errorf("model wallet: coin of %d below %d", tx.Outputs[0].Satoshis, sats)
	}
	cpub, err := w.d.DerivePublicKey(id+" change", keys.Anyone(), true)
	if err != nil {
		return nil, nil, err
	}
	change, err := settle.P2PKH(cpub)
	if err != nil {
		return nil, nil, err
	}
	return []settle.WalletInput{{Tx: tx, Vout: 0, KeyID: id, Counterparty: keys.Anyone()}}, change, nil
}

const (
	crashSubmit = 1
	crashAck    = 2
)

// mProc is one station process: its paying and its paid half.
type mProc struct {
	m          *model
	name       string
	d          *keys.LocalDeriver
	pays, paid *Station
	pcfg, qcfg Config
	view       *mView
	wallet     *mWallet
	peer       *mProc
	// readiness: when each half's period n is reconciled here.
	lag          map[[2]uint64]time.Time
	crashAt      int
	crashed      bool
	snaps        map[string][]byte
	closeAsked   bool
	closeAskedAt time.Time
}

func (p *mProc) sv() Sovereign { return Sovereign{Pays: p.pays, Paid: p.paid} }

// crash keeps the state files as they are now: what is saved after this
// moment is lost when the process restarts.
func (p *mProc) crash() {
	p.crashed = true
	p.snaps = map[string][]byte{}
	for _, path := range []string{p.pcfg.StatePath, p.qcfg.StatePath} {
		if b, err := os.ReadFile(path); err == nil {
			p.snaps[path] = b
		}
	}
}

// restart restores both halves from the state files (as they were at the
// crash, if any).
func (p *mProc) restart() error {
	for path, b := range p.snaps {
		if err := os.WriteFile(path, b, 0o600); err != nil {
			return err
		}
	}
	p.snaps, p.crashed = nil, false
	pays, err := Restore(p.m.ctx, p.pcfg)
	if err != nil {
		return fmt.Errorf("%s restore pays: %w", p.name, err)
	}
	paid, err := Restore(p.m.ctx, p.qcfg)
	if err != nil {
		return fmt.Errorf("%s restore paid: %w", p.name, err)
	}
	p.pays, p.paid = pays, paid
	p.hook()
	return nil
}

// hook installs the model's lane, reconciliation and save fault.
func (p *mProc) hook() {
	for _, st := range []*Station{p.pays, p.paid} {
		st := st
		st.mu.Lock()
		st.sendTap = func(typ string, body []byte) bool { p.m.sent(p, st, typ, body); return true }
		st.saveFail = func() bool { return p.view.f.saveFail }
		half := p.m.halfOf(st)
		st.netReconciled = func(n uint64) (uint64, [32]byte, [32]byte, bool) { return p.m.reconciled(p, half, n) }
		st.mu.Unlock()
	}
}

type mMsg struct {
	from   *mProc
	to     *Station
	toP    *mProc
	toPaid bool
	typ    string
	body   []byte
	at     int // the step it is delivered at
}

type mTx struct {
	dir    int // 0: A pays B (contract a-b); 1: B pays A
	period uint64
	sat    uint64
	id     chainhash.Hash
}

type model struct {
	t       *testing.T
	seed    uint64
	r       *rand.Rand
	ctx     context.Context
	clock   *clock
	truth   *labchain.Chain
	cAB     *contract.Contract
	cBA     *contract.Contract
	hashAB  [32]byte
	a, b    *mProc
	last    uint64
	floors  [2][]uint64 // cumulative reconciled floor per half (0: a-b), by period
	queue   []mMsg
	stepN   int
	quiet   bool
	txs     map[chainhash.Hash]mTx
	trace   []string
	verbose bool
	submits int
	msgs    int
	// lane faults per direction (0: from A, 1: from B)
	down   [2]int
	drop   [2]float64
	dup    [2]float64
	delay  [2]int
	mineP  float64
	cw     time.Duration
	hold   time.Duration
	minSat uint64
	ackErr error
	// fault stretches: remaining steps per proc, and when the next may
	// start (per proc, and per lane direction)
	stretch map[*mProc]int
	calmTo  map[*mProc]time.Time
	laneTo  [2]time.Time
	laneOK  [2]time.Time // when the lane last took a message
}

func (m *model) tracef(format string, args ...any) {
	line := fmt.Sprintf("[%d %s] ", m.stepN, m.clock.Now().Format("15:04:05")) + fmt.Sprintf(format, args...)
	m.trace = append(m.trace, line)
	if len(m.trace) > 3000 {
		m.trace = m.trace[len(m.trace)-3000:]
	}
	if m.verbose {
		m.t.Log(line)
	}
}

func (m *model) fail(format string, args ...any) error {
	return fmt.Errorf("seed %d step %d: %s\ntrace (last %d):\n%s", m.seed, m.stepN, fmt.Sprintf(format, args...), len(m.trace), strings.Join(m.trace, "\n"))
}

// halfOf: 0 for a station of contract a-b, 1 for b-a.
func (m *model) halfOf(st *Station) int {
	if st.hash == m.hashAB {
		return 0
	}
	return 1
}

func modelHash(parts ...uint64) [32]byte {
	var b []byte
	for _, p := range parts {
		b = binary.BigEndian.AppendUint64(b, p)
	}
	return sha256.Sum256(b)
}

func (m *model) reconciled(p *mProc, half int, n uint64) (uint64, [32]byte, [32]byte, bool) {
	if n == 0 || n >= uint64(len(m.floors[half])) {
		return 0, [32]byte{}, [32]byte{}, false
	}
	at, ok := p.lag[[2]uint64{uint64(half), n}]
	if !ok || m.clock.Now().Before(at) {
		return 0, [32]byte{}, [32]byte{}, false
	}
	f := m.floors[half][n]
	return f, modelHash(m.seed, uint64(half), n, f, 1), modelHash(m.seed, uint64(half), n, f, 2), true
}

// track notes a net transaction seen on its way to a chain.
func (m *model) track(tx *transaction.Transaction) {
	id := *tx.TxID()
	if _, ok := m.txs[id]; ok || len(tx.Outputs) < 2 || tx.Outputs[1].LockingScript == nil {
		return
	}
	pl, err := settle.DecodePayloadScript(*tx.Outputs[1].LockingScript)
	if err != nil {
		return
	}
	dir := 1
	if pl.ContractHash == m.hashAB {
		dir = 0
	}
	m.txs[id] = mTx{dir: dir, period: uint64(pl.Seq), sat: tx.Outputs[0].Satoshis, id: id}
}

// sent takes a message a station sends.
func (m *model) sent(p *mProc, st *Station, typ string, body []byte) {
	m.msgs++
	m.tracef("%s sends %s %s", p.name, typ, body)
	if typ == channel.TypeNetAck {
		if err := m.checkAckOnFile(p, body); err != nil && m.ackErr == nil {
			m.ackErr = err
		}
		if p.crashAt == crashAck && !p.crashed {
			p.crashAt = 0
			p.crash()
			m.tracef("%s crashes as it sends an ack", p.name)
		}
	}
	if p.crashed {
		return
	}
	dir := 0
	if p == m.b {
		dir = 1
	}
	to, toPaid := p.peer.paid, true
	if st == p.paid {
		to, toPaid = p.peer.pays, false
	}
	// The lane loses messages, but delivers at least one each half credit
	// window (see the header).
	if !m.quiet && m.clock.Now().Before(m.laneOK[dir].Add(m.cw/2)) {
		if m.down[dir] > 0 || m.r.Float64() < m.drop[dir] {
			m.tracef("lane %s: %s dropped", p.name, typ)
			return
		}
	}
	m.laneOK[dir] = m.clock.Now()
	at := m.stepN
	if !m.quiet && m.delay[dir] > 0 {
		at += m.r.IntN(m.delay[dir] + 1)
	}
	msg := mMsg{from: p, to: to, toP: p.peer, toPaid: toPaid, typ: typ, body: append([]byte(nil), body...), at: at}
	m.queue = append(m.queue, msg)
	if !m.quiet && m.r.Float64() < m.dup[dir] {
		msg.at += m.r.IntN(3)
		m.queue = append(m.queue, msg)
	}
}

// deliver hands over every message due by now, in a shuffled order while
// faults run.
func (m *model) deliver() {
	var due, keep []mMsg
	for _, x := range m.queue {
		if x.at <= m.stepN {
			due = append(due, x)
		} else {
			keep = append(keep, x)
		}
	}
	m.queue = keep
	if !m.quiet {
		m.r.Shuffle(len(due), func(i, j int) { due[i], due[j] = due[j], due[i] })
	}
	for _, x := range due {
		st := x.toP.paid
		if !x.toPaid {
			st = x.toP.pays
		}
		if x.toP.crashed {
			continue
		}
		modelDeliver(st, x.typ, x.body)
	}
}

// modelDeliver is what Station.Handle does with a net-settle message once
// the lane has admitted it.
func modelDeliver(st *Station, typ string, body []byte) {
	st.mu.Lock()
	defer st.mu.Unlock()
	defer st.finishLocked()
	netMsg := typ == channel.TypeNetSettlement || typ == channel.TypeNetAck || typ == channel.TypeNetRefused || typ == channel.TypeClose
	if st.snap.Closed && !netMsg {
		return
	}
	switch typ {
	case channel.TypeNetSettlement:
		st.onNetSettlementLocked(body)
	case channel.TypeNetAck:
		st.onNetAckLocked(body)
	case channel.TypeNetRefused:
		st.onNetRefusedLocked(body)
	case channel.TypeClose:
		cl, err := channel.DecodeClose(body)
		if err != nil || st.role != contract.RolePayee {
			return
		}
		if cl.FinalPeriod != 0 {
			st.onCloseNoticeLocked(cl)
			return
		}
		if st.snap.Closed {
			return
		}
		st.snap.Closed = true
		st.gate.Close(st.now())
	}
}

func (m *model) checkAckOnFile(p *mProc, body []byte) error {
	a, err := channel.DecodeNetAck(body)
	if err != nil {
		return m.fail("%s sent a bad NET_ACK", p.name)
	}
	sf, err := readState(p.pcfg.StatePath)
	if err != nil {
		return m.fail("%s acks period %d but its ledger file does not read: %v", p.name, a.Period, err)
	}
	id := a.Txid.String()
	if r := sf.Snap.Net[a.Period]; r != nil && (r.Txid == id || r.hasVer(id)) {
		return nil
	}
	for _, r := range sf.Snap.NetDone {
		if r.Period == a.Period && r.Txid == id {
			return nil
		}
	}
	return m.fail("%s acks period %d tx %s that is not on its state file", p.name, a.Period, short(id))
}

func runModel(t *testing.T, seed uint64, verbose bool) (err error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := &model{t: t, seed: seed, r: rand.New(rand.NewPCG(seed, 0x6e6574)), ctx: ctx, verbose: verbose,
		txs: map[chainhash.Hash]mTx{}, stretch: map[*mProc]int{}, calmTo: map[*mProc]time.Time{}}
	dir, derr := os.MkdirTemp(modelTmp(), "bflow-model-")
	if derr != nil {
		return derr
	}
	defer func() { _ = os.RemoveAll(dir) }()
	if err := m.setup(dir); err != nil {
		return err
	}
	return m.run()
}

// modelTmp is a memory-backed directory when there is one: the model
// saves state files thousands of times.
func modelTmp() string {
	if fi, err := os.Stat("/dev/shm"); err == nil && fi.IsDir() {
		return "/dev/shm"
	}
	return os.TempDir()
}

func (m *model) setup(dir string) error {
	r := m.r
	start, _ := canon.ParseTime("2026-09-28T00:00:00Z")
	m.clock = &clock{t: start.Add(-10 * time.Second)}
	truth, err := labchain.New(labchain.Options{Seed: m.seed, GrindBits: 1})
	if err != nil {
		return err
	}
	m.truth = truth
	periods := 20 + r.IntN(21)
	lookahead := uint64(1 + r.IntN(3))
	stale := 1 + r.IntN(4)
	depth := 1 + r.IntN(3)
	expires := start.Add(time.Duration(periods) * time.Minute)
	if r.IntN(2) == 0 {
		expires = expires.Add(time.Duration(10+r.IntN(40)) * time.Second)
	}
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	sch := map[string]*summary.Schedule{ref: ex}
	da, db := keys.LabDeriver("station a"), keys.LabDeriver("station b")
	mk := func(label string, from, to *keys.LocalDeriver) *contract.Contract {
		c := summary.ExampleContractV4("model "+label, contract.SchemaFlow5V1, []string{netLinkID}, []string{contract.DirEgress})
		c.Arrangement.Discipline = contract.DisciplineNetSettle
		c.Parties.Payer = contract.Party{IdentityKey: keys.PubKeyHex(from.IdentityKey()), Role: "station"}
		c.Parties.Payee = contract.Party{IdentityKey: keys.PubKeyHex(to.IdentityKey()), Role: "station"}
		c.ExpiresAt = canon.FormatTime(expires)
		c.Settlement.LookaheadPeriods = lookahead
		c.Settlement.ConfirmationDepth = uint64(depth)
		c.Enforcement.StaleWindows = uint64(stale)
		if r.IntN(2) == 0 {
			c.Enforcement.LapseAction = contract.LapseDrop
		}
		return c
	}
	m.cAB, m.cBA = mk("a-b", da, db), mk("b-a", db, da)
	m.cBA.Enforcement.LapseAction = m.cAB.Enforcement.LapseAction
	m.hashAB, _ = m.cAB.Hash()
	m.last = lastPeriod(m.cAB)
	terms := enforce.TermsOf(m.cAB)
	m.cw, m.hold, m.minSat = terms.CreditWindow(), terms.StaleHold(), m.cAB.Pricing.MinimumSettlementSat
	// Traffic: cumulative floors per half, one period past the last.
	for h := 0; h < 2; h++ {
		m.floors[h] = make([]uint64, m.last+2)
		for n := uint64(1); n <= m.last+1; n++ {
			var d uint64
			switch r.IntN(5) {
			case 0: // nothing
			case 1:
				d = uint64(1 + r.IntN(int(m.minSat))) // below the minimum
			default:
				d = uint64(r.IntN(5000))
			}
			m.floors[h][n] = m.floors[h][n-1] + d
		}
	}
	m.mineP = 0.2 + 0.8*r.Float64()
	for i := 0; i < 2; i++ {
		m.drop[i] = 0.3 * r.Float64()
		m.dup[i] = 0.3 * r.Float64()
		m.delay[i] = r.IntN(3)
	}
	pol := Policy{SettleFeeSat: 300, Grace: 2 * time.Second}
	mkProc := func(name string, d *keys.LocalDeriver, pays, paid *contract.Contract) (*mProc, error) {
		p := &mProc{m: m, name: name, d: d, lag: map[[2]uint64]time.Time{}}
		p.view = &mView{m: m, p: p}
		p.wallet = &mWallet{d: d}
		for i := 0; i < 2*periods+8; i++ {
			id := fmt.Sprintf("model %s coin %d", name, i)
			pub, err := d.DerivePublicKey(id, keys.Anyone(), true)
			if err != nil {
				return nil, err
			}
			tx, err := truth.FundKey(pub, 10_000_000)
			if err != nil {
				return nil, err
			}
			p.wallet.pool, p.wallet.ids = append(p.wallet.pool, tx), append(p.wallet.ids, id)
		}
		p.pcfg = Config{Role: contract.RolePayer, Deriver: d, Schedules: sch, Chain: p.view, Now: m.clock.Now, Policy: pol,
			Contract: pays, StatePath: filepath.Join(dir, name+"-pays.json"), Wallet: p.wallet, NetSettle: true}
		p.qcfg = Config{Role: contract.RolePayee, Deriver: d, Schedules: sch, Chain: p.view, Now: m.clock.Now, Policy: pol,
			StatePath: filepath.Join(dir, name+"-paid.json"), NetSettle: true}
		logf := func(half string) func(contract.Role, string, Event) {
			return func(_ contract.Role, _ string, e Event) {
				switch e.Kind {
				case "contract", "restore":
					return
				}
				m.tracef("%s %s %s: %s", name, half, e.Kind, e.Detail)
			}
		}
		p.pcfg.Log, p.qcfg.Log = logf("pays"), logf("paid")
		var err error
		if p.pays, err = newStation(p.pcfg, pays); err != nil {
			return nil, err
		}
		if p.paid, err = newStation(p.qcfg, paid); err != nil {
			return nil, err
		}
		for _, st := range []*Station{p.pays, p.paid} {
			st.mu.Lock()
			st.snap.Status, st.snap.AcceptedAt = StatusAccepted, canon.FormatTime(m.clock.Now())
			err := st.durableLocked()
			st.mu.Unlock()
			if err != nil {
				return nil, err
			}
		}
		for h := uint64(0); h < 2; h++ {
			for n := uint64(1); n <= m.last+1; n++ {
				_, end, _ := summary.PeriodBounds(m.cAB, n)
				p.lag[[2]uint64{h, n}] = end.Add(2*time.Second + time.Duration(r.IntN(40))*time.Second)
			}
		}
		return p, nil
	}
	if m.a, err = mkProc("A", da, m.cAB, m.cBA); err != nil {
		return err
	}
	if m.b, err = mkProc("B", db, m.cBA, m.cAB); err != nil {
		return err
	}
	m.a.peer, m.b.peer = m.b, m.a
	m.a.hook()
	m.b.hook()
	m.tracef("seed %d: last period %d, expires %s, lookahead %d, stale %d, depth %d, lapse %s, mine %.2f, drop %.2f/%.2f dup %.2f/%.2f delay %d/%d",
		m.seed, m.last, m.cAB.ExpiresAt, lookahead, stale, depth, m.cAB.Enforcement.LapseAction, m.mineP, m.drop[0], m.drop[1], m.dup[0], m.dup[1], m.delay[0], m.delay[1])
	return nil
}

// finalEnd is the end of the earliest final period: the contract's last,
// or a close's.
func (m *model) finalEnd() time.Time {
	n := m.last
	for _, p := range []*mProc{m.a, m.b} {
		p.pays.mu.Lock()
		if cl := p.pays.snap.NetClose; cl != nil && cl.Period < n {
			n = cl.Period
		}
		p.pays.mu.Unlock()
	}
	_, end, _ := summary.PeriodBounds(m.cAB, max(n, 1))
	return end
}

// pickTx is a random net transaction the model has seen of direction dir
// (or any, dir < 0), or "".
func (m *model) pickTx(dir int) string {
	var ids []string
	for id, x := range m.txs {
		if dir < 0 || x.dir == dir {
			ids = append(ids, id.String())
		}
	}
	if len(ids) == 0 {
		return ""
	}
	sort.Strings(ids)
	return ids[m.r.IntN(len(ids))]
}

// faults draws this step's faults.
func (m *model) faults() {
	r := m.r
	maxStretch := max(1, int(m.cw/(2*20*time.Second))) // steps, at the longest step
	for i, p := range []*mProc{m.a, m.b} {
		v := p.view
		now := m.clock.Now()
		if m.stretch[p] > 0 {
			m.stretch[p]--
			if m.stretch[p] == 0 {
				m.calmTo[p] = now.Add(m.cw / 2)
			}
		} else {
			v.f = mFaults{}
			if now.After(m.calmTo[p]) && r.Float64() < 0.35 {
				m.stretch[p] = r.IntN(maxStretch)
				f := &v.f
				f.submit, f.beef = r.Float64() < 0.3, r.Float64() < 0.3
				f.height, f.root = r.Float64() < 0.2, r.Float64() < 0.2
				f.saveFail = r.Float64() < 0.15
				f.policy, f.conflict, f.fakeHold = map[string]bool{}, map[string]bool{}, map[string]bool{}
				if r.Float64() < 0.4 {
					if id := m.pickTx(-1); id != "" {
						f.policy[id] = true
					}
				}
				if r.Float64() < 0.4 {
					// Only for what the peer pays (see the header).
					if id := m.pickTx(1 - i); id != "" {
						f.conflict[id] = true
					}
				}
				if r.Float64() < 0.3 {
					if id := m.pickTx(-1); id != "" {
						f.fakeHold[id] = true
					}
				}
				m.tracef("%s view faults %+v (for %d steps)", p.name, *f, m.stretch[p]+1)
				if m.stretch[p] == 0 {
					m.calmTo[p] = now.Add(m.cw / 2)
				}
			}
		}
		if m.down[i] > 0 {
			m.down[i]--
			if m.down[i] == 0 {
				m.laneTo[i] = now.Add(m.cw / 2)
			}
		} else if now.After(m.laneTo[i]) && r.Float64() < 0.05 {
			m.down[i] = 1 + r.IntN(maxStretch)
			m.tracef("lane from %s down for %d steps", p.name, m.down[i])
		}
	}
}

func (m *model) calm() {
	for i, p := range []*mProc{m.a, m.b} {
		p.view.f = mFaults{}
		m.down[i] = 0
		m.stretch[p] = 0
	}
}

func (m *model) run() error {
	r := m.r
	end := m.cAB.End()
	for {
		m.stepN++
		if m.stepN > 5000 {
			return m.fail("no end")
		}
		now := m.clock.Now()
		if !m.quiet && !now.Before(m.finalEnd()) {
			m.quiet = true
			m.calm()
			m.tracef("quiet from here")
		}
		if m.quiet {
			m.clock.Set(now.Add(5 * time.Second))
		} else {
			m.clock.Set(now.Add(time.Duration(5+r.IntN(16)) * time.Second))
			m.faults()
		}
		mine := m.quiet || r.Float64() < m.mineP
		if mine {
			if _, err := m.truth.Mine(); err != nil {
				return err
			}
		}
		// Closes: either station, at random, fault phase or not (before the
		// drain is checked).
		for _, p := range []*mProc{m.a, m.b} {
			if p.closeAsked || r.Float64() > 0.006 || m.clock.Now().After(end.Add(m.cw)) {
				continue
			}
			p.closeAsked, p.closeAskedAt = true, m.clock.Now()
			m.tracef("%s closes", p.name)
			m.deliver()
			if err := p.sv().Close(m.ctx, "link_end"); err != nil && !errors.Is(err, ErrNotYet) {
				return m.fail("%s close: %v", p.name, err)
			}
		}
		order := []*mProc{m.a, m.b}
		if r.IntN(2) == 0 {
			order[0], order[1] = order[1], order[0]
		}
		for _, p := range order {
			if !m.quiet && r.Float64() < 0.03 {
				m.tracef("%s restarts", p.name)
				if err := p.restart(); err != nil {
					return m.fail("%v", err)
				}
			}
			if !m.quiet && r.Float64() < 0.04 {
				p.crashAt = 1 + r.IntN(2)
			}
			m.deliver()
			if err := p.sv().Step(m.ctx); err != nil {
				return m.fail("%s step: %v", p.name, err)
			}
			p.crashAt = 0
			if p.crashed {
				if err := p.restart(); err != nil {
					return m.fail("%v", err)
				}
			}
		}
		if err := m.safety(); err != nil {
			return err
		}
		if m.quiet && m.clock.Now().After(m.finalEnd().Add(m.hold)) {
			break
		}
	}
	// One more step with nothing to do.
	m.deliver()
	subs, msgs := m.submits, m.msgs
	for _, p := range []*mProc{m.a, m.b} {
		if err := p.sv().Step(m.ctx); err != nil {
			return m.fail("%s step: %v", p.name, err)
		}
	}
	m.deliver()
	return m.liveness(m.submits-subs, m.msgs-msgs)
}

// minedBy is every mined net transaction by direction and period.
func (m *model) minedBy() map[[2]uint64][]mTx {
	out := map[[2]uint64][]mTx{}
	for id, x := range m.txs {
		if m.truth.TxStatus(id).Height > 0 {
			k := [2]uint64{uint64(x.dir), x.period}
			out[k] = append(out[k], x)
		}
	}
	return out
}

// recOf is period n's record on a station process.
func recOf(p *mProc, n uint64) *netRec {
	p.pays.mu.Lock()
	defer p.pays.mu.Unlock()
	if r := p.pays.netRecAtLocked(n); r != nil {
		c := *r
		return &c
	}
	return nil
}

func (m *model) safety() error {
	if m.ackErr != nil {
		return m.ackErr
	}
	for k, xs := range m.minedBy() {
		if len(xs) > 1 {
			return m.fail("DOUBLE PAYMENT: period %d direction %d: %d transactions mined", k[1], k[0], len(xs))
		}
		payer := m.a
		if k[0] == 1 {
			payer = m.b
		}
		if r := recOf(payer, k[1]); r != nil && r.Sat != xs[0].sat {
			return m.fail("period %d direction %d: mined %d sat, the document says %d", k[1], k[0], xs[0].sat, r.Sat)
		}
	}
	// Documents agree wherever both have recorded a period.
	la, lb := m.a.sv().Ledger(), m.b.sv().Ledger()
	docs := map[uint64]string{}
	for _, v := range la {
		docs[v.Period] = v.Doc
	}
	for _, v := range lb {
		if d, ok := docs[v.Period]; ok && d != v.Doc {
			return m.fail("DIVERGENT documents for period %d", v.Period)
		}
	}
	for _, p := range []*mProc{m.a, m.b} {
		p.pays.mu.Lock()
		nNet, nDone := len(p.pays.snap.Net), len(p.pays.snap.NetDone)
		maxVers := 0
		for _, r := range p.pays.snap.Net {
			maxVers = max(maxVers, len(r.Vers))
		}
		p.pays.mu.Unlock()
		p.paid.mu.Lock()
		nIn := len(p.paid.snap.NetInbox)
		lapse := p.paid.snap.NetLapse
		p.paid.mu.Unlock()
		if nNet > int(m.last)+2 || nDone > maxNetDone || maxVers > maxNetVers || nIn > maxNetInbox {
			return m.fail("%s state grows: net %d done %d vers %d inbox %d", p.name, nNet, nDone, maxVers, nIn)
		}
		if lapse {
			if err := m.lapseJustified(p); err != nil {
				return err
			}
		}
	}
	return nil
}

// lapseJustified: a lapsed gate needs an owed period with no payment the
// truth knows of.
func (m *model) lapseJustified(p *mProc) error {
	dir := 1 // p is paid by its peer
	if p == m.b {
		dir = 0
	}
	known := map[uint64]bool{}
	for id, x := range m.txs {
		if x.dir == dir && m.truth.TxStatus(id).Known {
			known[x.period] = true
		}
	}
	now := m.clock.Now()
	var owed []uint64
	for _, r := range p.pays.netRecsLockedCopy() {
		if r.Self || r.State != netAwait {
			continue
		}
		if at, err := canon.ParseTime(r.Due); err == nil && now.After(at) {
			owed = append(owed, r.Period)
			if !known[r.Period] {
				return nil
			}
		}
	}
	// Periods not recorded yet count as owed with nothing on chain.
	if len(owed) == 0 {
		return nil
	}
	return m.fail("%s's gate lapsed though every owed period %v has its payment on chain", p.name, owed)
}

func (s *Station) netRecsLockedCopy() []netRec {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.netRecsLocked()
}

func (m *model) liveness(subs, msgs int) error {
	la, lb := m.a.sv().Ledger(), m.b.sv().Ledger()
	if len(la) != len(lb) {
		return m.fail("ledgers differ in length: A %d B %d", len(la), len(lb))
	}
	final := m.last
	for _, p := range []*mProc{m.a, m.b} {
		p.pays.mu.Lock()
		if cl := p.pays.snap.NetClose; cl != nil && cl.Period < final {
			final = cl.Period
		}
		p.pays.mu.Unlock()
	}
	var pos int64
	for i := range la {
		a, b := la[i], lb[i]
		if a.Period != b.Period || a.Doc != b.Doc {
			return m.fail("period %d/%d: documents differ", a.Period, b.Period)
		}
		for _, v := range []NetView{a, b} {
			if v.State != netNone && v.State != netSettled {
				return m.fail("period %d is %s at the end", v.Period, v.State)
			}
		}
		pos = a.Pos
	}
	for _, p := range []*mProc{m.a, m.b} {
		through, _ := p.sv().NetThrough()
		if through != final {
			return m.fail("%s through %d, want %d", p.name, through, final)
		}
		p.pays.mu.Lock()
		nNet := len(p.pays.snap.Net)
		closed := p.pays.snap.Closed
		cl := p.pays.snap.NetClose
		p.pays.mu.Unlock()
		if nNet != 0 {
			return m.fail("%s has %d periods not final", p.name, nNet)
		}
		if cl != nil && !closed {
			return m.fail("%s's close through %d did not complete", p.name, cl.Period)
		}
		st := p.paid.Gate().Status()
		if st.State != enforce.StateClosed && (st.State != enforce.StateFunded || st.Action != enforce.ActionFunded) {
			return m.fail("%s's gate %s/%s at the end", p.name, st.State, st.Action)
		}
	}
	var paid int64
	for _, xs := range m.minedBy() {
		if xs[0].dir == 0 {
			paid += int64(xs[0].sat) //nolint:gosec // lab amounts
		} else {
			paid -= int64(xs[0].sat) //nolint:gosec // lab amounts
		}
	}
	want := int64(m.floors[0][final]) - int64(m.floors[1][final]) //nolint:gosec // lab amounts
	if pos != want || paid != want {
		return m.fail("position %d, mined %d, reconciled %d through period %d", pos, paid, want, final)
	}
	if subs != 0 || msgs != 0 {
		return m.fail("still busy at the end: %d submits, %d messages", subs, msgs)
	}
	m.tracef("ok: through %d, paid %d", final, paid)
	return nil
}
