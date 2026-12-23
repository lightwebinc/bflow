package station

// TestNetModel is a seeded, deterministic fault-injection model of a
// net-settle sovereign link (contract v4): two stations, each with its own
// chain and header view over one shared ground-truth lab chain, joined by
// a model lane, driven through 20..40 periods of random traffic with
// faults, then a quiet drain. It checks safety at every step and, when
// both stations are honest, liveness at the end. BFLOW_MODEL_SEEDS=n runs
// n seeds (default 100, 40 under the race detector), from
// BFLOW_MODEL_BASE (default 1); BFLOW_MODEL_SEED=s runs one seed with its
// trace.
//
// What the model stands in for: the half-channels' METER_SUMMARY exchange
// and reconciliation (each station learns each period's reconciled floors
// after its own random lag, through Station.netReconciled); the lane (the
// stations' messages are taken by Station.sendTap and delivered by the
// model, so envelopes, signatures and replay windows, tested elsewhere,
// are not in the loop); the wallet (a pool of lab coins funded at the
// start).
//
// Faults, during the fault phase: chain view errors with no verdict
// (submit, BEEF); wrong definite verdicts from a view while the truth
// holds the transaction (a policy refusal; a conflict, the station's own
// transactions included), and a view that says it holds a transaction it
// never passed on; header views that are down, lag a few blocks, or stall
// at a height for any length of time; the truth reorganizing up to 3
// blocks, a transaction it un-mines evicted and, when there is one, a
// same-coin version of it put in its place, mined later; mining held
// back; lane messages dropped, duplicated, delayed and reordered, and the
// lane down; a station restarted from its state files (Restore) before
// its step, or crashed in the middle of it: at a broadcast (what it saved
// by then survives, the broadcast and everything after it do not) or as
// it sends an acknowledgment; state saves failing; Close called by either
// station or both at random times. Traffic both ways, zero periods,
// reversals, changes below the minimum; expires_at on and off a period
// boundary; lookahead 1..3, stale_windows 1..4, settle_blocks 1..6.
//
// A third of the seeds make one station hostile, with a random set of:
// withholding its payments; sending a close notice and then nothing at
// all; never acknowledging; sending NET_REFUSED for the honest station's
// transactions at random; sending its own valid proofs for the wrong
// periods. Liveness is then not checked; safety is, on the honest station.
//
// Invariants, at every step:
//   - No period is paid by two transactions on the truth.
//   - The documents of every period both stations recorded agree, and a
//     mined honest payment pays its document's amount.
//   - The payee holds a period paid only with a transaction the truth
//     mined, and a period final only with one the truth holds mined now.
//   - A payee's gate is not funded while a period it is owed is past its
//     stale deadline (h_p+settle_blocks on its own header tip) and no
//     transaction of it was ever mined on the truth.
//   - A payee's gate is not funded once its final period has ended.
//   - An honest payer is never lapsed for a period whose proof the payee
//     holds on file, still mined on the truth in a block its headers have
//     (whatever the payee's header stalls before).
//   - Acknowledgments leave only for what is on file.
//   - Every station's state (open periods, final periods kept, deadline
//     bases, versions per period, inbox) and the messages it sends in one
//     step stay under fixed bounds.
//
// Where the scheduler is restricted, and why:
//   - The lane delivers at least one message each half credit window
//     while faults run. A close is agreed within two credit windows: a
//     peer whose notices are lost for longer records its final period on
//     its own, and the two final periods may differ.
//   - A restarted station is held to the gate invariants once it has
//     stepped (the final period) and read a header tip (the deadlines):
//     until then its gate is the one on file, as it was when it last
//     saved.
//   - Faults stop when the final period (the contract's last, or a
//     close's) ends: past the payer's resend bound a period not mined is
//     final unsettled on the payer by design, so liveness is checked on a
//     quiet drain.
//   - The truth never reorganizes deeper than 3 blocks below its best
//     tip so far, fewer than netBury: a deeper one would undo what both
//     stations hold final.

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
// cases (run first, every time). The model has changed since, so a seed
// no longer replays the exact failing schedule; each still runs the
// faults around it.
var modelRegressions = map[string]uint64{
	"close notice lost after the peer closed":      89,
	"paid while the state file could not be saved": 172,
	"closes answered forever":                      407,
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
	seeds := 100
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
	submit, beef               bool            // no verdict
	policy, conflict, fakeHold map[string]bool // wrong answers by txid
	saveFail                   bool
}

// mHeaders is a station's header view: down, lagging lag blocks, or
// stalled at a height (stall >= 0).
type mHeaders struct {
	down  bool
	lag   uint32
	stall int64
	until int // the step the fault ends at
}

// mView is one station's chain and header view over the truth.
type mView struct {
	m       *model
	p       *mProc
	f       mFaults
	h       mHeaders
	tip     uint32 // the last tip it gave, at step tipStep
	tipStep int
	seen    bool
}

var errModelDown = errors.New("model view: connection reset")

func (v *mView) Submit(_ context.Context, raw []byte) (chainhash.Hash, error) {
	tx, err := transaction.NewTransactionFromBytes(raw)
	if err != nil {
		return chainhash.Hash{}, err
	}
	id := *tx.TxID()
	v.m.submits++
	if v.p.crashed {
		return id, errModelDown // the process is gone: nothing leaves it
	}
	if v.p.crashAt == crashSubmit {
		v.p.crashAt = 0
		v.p.crash()
		v.m.tracef("%s crashes at a broadcast of %s", v.p.name, short(id.String()))
		return id, errModelDown
	}
	v.m.track(tx, raw)
	s := id.String()
	switch {
	case v.f.submit:
		return id, errModelDown
	case v.f.policy[s]:
		return id, errors.New("realchain: the network refused the transaction: " + s + ": REJECTED: policy")
	case v.f.conflict[s]:
		return id, errors.New("realchain: the network refused the transaction: an input is spent by another transaction")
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

// capTip is the header view's tip.
func (v *mView) capTip() uint32 {
	h := v.m.truth.Height()
	switch {
	case v.h.stall >= 0 && int64(h) > v.h.stall:
		h = uint32(v.h.stall)
	case v.h.lag > 0 && h > v.h.lag:
		h -= v.h.lag
	}
	return h
}

func (v *mView) IsValidRootForHeight(ctx context.Context, root *chainhash.Hash, h uint32) (bool, error) {
	if v.h.down {
		return false, errModelDown
	}
	if h > v.capTip() {
		return false, nil
	}
	return v.m.truth.Tracker().IsValidRootForHeight(ctx, root, h)
}

func (v *mView) CurrentHeight(context.Context) (uint32, error) {
	if v.h.down {
		return 0, errModelDown
	}
	v.tip, v.tipStep, v.seen = v.capTip(), v.m.stepN, true
	return v.tip, nil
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

// mHostile is what a hostile station does.
type mHostile struct {
	withhold, silent, noAck, spamRefused, wrongPeriod bool
	silentFrom                                        int // the step it went silent at (0: not yet)
}

func (h *mHostile) String() string {
	var s []string
	for name, on := range map[string]bool{"withhold": h.withhold, "silent": h.silent, "noAck": h.noAck, "spamRefused": h.spamRefused, "wrongPeriod": h.wrongPeriod} {
		if on {
			s = append(s, name)
		}
	}
	sort.Strings(s)
	return strings.Join(s, ",")
}

// mProc is one station process: its paying and its paid half.
type mProc struct {
	m          *model
	name       string
	dir        int // the direction it pays: 0 for A, 1 for B
	d          *keys.LocalDeriver
	pays, paid *Station
	pcfg, qcfg Config
	view       *mView
	wallet     *mWallet
	peer       *mProc
	hostile    *mHostile
	// readiness: when each half's period n is reconciled here.
	lag        map[[2]uint64]time.Time
	crashAt    int
	crashed    bool
	snaps      map[string][]byte
	closeAsked bool
	handed     []mProof       // proofs handed to it, not yet on file
	stepped    bool           // stepped since it was last restarted
	sends      map[string]int // this step's messages by type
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
	p.snaps, p.crashed, p.handed = nil, false, nil
	p.view.seen = false // the process knows no header tip until it reads one
	p.stepped = false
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
	raw    []byte
}

// mProof is a NET_SETTLEMENT handed to the payee with a proof that
// checks on the truth: its transaction and proof height, and the step by
// which the payee held it on file (it stepped and saved since).
type mProof struct {
	period uint64
	id     chainhash.Hash
	height uint32
	root   chainhash.Hash
	step   int
}

type model struct {
	t        *testing.T
	seed     uint64
	r        *rand.Rand
	ctx      context.Context
	clock    *clock
	truth    *labchain.Chain
	base     uint32 // the truth's height after the setup: never reorganized
	top      uint32 // the truth's best tip so far
	cAB, cBA *contract.Contract
	hashAB   [32]byte
	a, b     *mProc
	last     uint64
	floors   [2][]uint64 // cumulative reconciled floor per half (0: a-b), by period
	queue    []mMsg
	stepN    int
	quiet    bool
	txs      map[chainhash.Hash]mTx
	ever     map[chainhash.Hash]bool // mined on the truth at some point
	proofs   map[[2]uint64][]mProof  // handed to the payee, by direction and period
	own      [2][]channel.NetSettlement
	trace    []string
	verbose  bool
	submits  int
	msgs     int
	// lane faults per direction (0: from A, 1: from B)
	down   [2]int
	drop   [2]float64
	dup    [2]float64
	delay  [2]int
	mineP  float64
	cw     time.Duration
	hold   time.Duration
	sb, sw uint64
	minSat uint64
	ackErr error
	// fault stretches: remaining steps per proc, and per lane direction
	stretch map[*mProc]int
	laneOK  [2]time.Time // when the lane last took a message
}

func (m *model) tracef(format string, args ...any) {
	line := fmt.Sprintf("[%d %s h%d] ", m.stepN, m.clock.Now().Format("15:04:05"), m.truth.Height()) + fmt.Sprintf(format, args...)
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
func (m *model) track(tx *transaction.Transaction, raw []byte) {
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
	m.txs[id] = mTx{dir: dir, period: uint64(pl.Seq), sat: tx.Outputs[0].Satoshis, id: id, raw: append([]byte(nil), raw...)}
}

// sent takes a message a station sends.
func (m *model) sent(p *mProc, st *Station, typ string, body []byte) {
	m.msgs++
	if p.sends != nil {
		p.sends[typ]++
	}
	m.tracef("%s sends %s %s", p.name, typ, shortBody(body))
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
	if h := p.hostile; h != nil {
		if h.noAck && typ == channel.TypeNetAck {
			return
		}
		if h.silentFrom > 0 && m.stepN > h.silentFrom {
			return
		}
		if h.silent && typ == channel.TypeClose && h.silentFrom == 0 {
			h.silentFrom = m.stepN
		}
	}
	dir := p.dir
	if typ == channel.TypeNetSettlement {
		if ns, err := channel.DecodeNetSettlement(body); err == nil && len(m.own[dir]) < 256 {
			m.own[dir] = append(m.own[dir], *ns)
		}
	}
	toPaid := st == p.pays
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
	msg := mMsg{from: p, toP: p.peer, toPaid: toPaid, typ: typ, body: append([]byte(nil), body...), at: at}
	m.queue = append(m.queue, msg)
	if !m.quiet && m.r.Float64() < m.dup[dir] {
		msg.at += m.r.IntN(3)
		m.queue = append(m.queue, msg)
	}
}

func shortBody(b []byte) string {
	if len(b) > 160 {
		return string(b[:160]) + "..."
	}
	return string(b)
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
		if x.toP.crashed {
			continue
		}
		st := x.toP.pays
		if x.toPaid {
			st = x.toP.paid
			if x.typ == channel.TypeNetSettlement {
				m.handed(x.toP, x.body)
			}
		}
		modelDeliver(st, x.typ, x.body)
	}
}

// handed notes a NET_SETTLEMENT handed to payee p whose proof checks on
// the truth now.
func (m *model) handed(p *mProc, body []byte) {
	ns, err := channel.DecodeNetSettlement(body)
	if err != nil || len(ns.Beef) < 36 {
		return
	}
	id, _ := chainhash.NewHash(ns.Beef[4:36])
	tx, h, root, err := settle.MinedProof(m.ctx, ns.Beef, id, m.truth.Tracker())
	if err != nil || tx == nil {
		return
	}
	k := 0
	_ = k
	if len(p.handed) < 256 {
		p.handed = append(p.handed, mProof{period: ns.Period, id: *id, height: h, root: root})
		m.tracef("%s handed the proof of period %d: %s at %d", p.name, ns.Period, short(id.String()), h)
	}
}

// modelDeliver is what Station.Handle does with a net-settle message once
// the lane has admitted it.
func modelDeliver(st *Station, typ string, body []byte) {
	st.mu.Lock()
	defer st.mu.Unlock()
	defer st.finishLocked()
	switch typ {
	case channel.TypeNetSettlement:
		st.onNetSettlementLocked(body)
	case channel.TypeNetAck:
		st.onNetAckLocked(body)
	case channel.TypeNetRefused:
		st.onNetRefusedLocked(body)
	case channel.TypeClose:
		cl, err := channel.DecodeClose(body)
		if err != nil || st.role != contract.RolePayee || cl.FinalPeriod == 0 {
			return
		}
		st.onCloseNoticeLocked(cl)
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
	paid := func(r *netRec) bool { return r.Txid == id && (r.State == netMined || r.State == netSettled) }
	if r := sf.Snap.Net[a.Period]; r != nil && paid(r) {
		return nil
	}
	for _, r := range sf.Snap.NetDone {
		if r.Period == a.Period && paid(r) {
			return nil
		}
	}
	return m.fail("%s acks period %d tx %s that is not paid on its state file", p.name, a.Period, short(id))
}

func runModel(t *testing.T, seed uint64, verbose bool) (err error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := &model{t: t, seed: seed, r: rand.New(rand.NewPCG(seed, 0x6e6574)), ctx: ctx, verbose: verbose,
		txs: map[chainhash.Hash]mTx{}, ever: map[chainhash.Hash]bool{}, proofs: map[[2]uint64][]mProof{}, stretch: map[*mProc]int{}}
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
	m.sw = uint64(1 + r.IntN(4))
	m.sb = uint64(1 + r.IntN(6))
	expires := start.Add(time.Duration(periods) * time.Minute)
	if r.IntN(2) == 0 {
		expires = expires.Add(time.Duration(10+r.IntN(40)) * time.Second)
	}
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	sch := map[string]*summary.Schedule{ref: ex}
	da, db := keys.LabDeriver("station a"), keys.LabDeriver("station b")
	drop := r.IntN(2) == 0
	mk := func(label string, from, to *keys.LocalDeriver) *contract.Contract {
		c := summary.ExampleContractV4("model "+label, contract.SchemaFlow5V1, []string{netLinkID}, []string{contract.DirEgress})
		c.Arrangement.Discipline = contract.DisciplineNetSettle
		c.Parties.Payer = contract.Party{IdentityKey: keys.PubKeyHex(from.IdentityKey()), Role: "station"}
		c.Parties.Payee = contract.Party{IdentityKey: keys.PubKeyHex(to.IdentityKey()), Role: "station"}
		c.ExpiresAt = canon.FormatTime(expires)
		c.Settlement.LookaheadPeriods = lookahead
		c.Enforcement.StaleWindows = m.sw
		c.Enforcement.SettleBlocks = m.sb
		if drop {
			c.Enforcement.LapseAction = contract.LapseDrop
		}
		return c
	}
	m.cAB, m.cBA = mk("a-b", da, db), mk("b-a", db, da)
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
	var hostile *mHostile
	hostileB := r.IntN(2) == 0
	if r.IntN(3) == 0 {
		hostile = &mHostile{}
		for hostile.String() == "" {
			hostile.withhold, hostile.silent, hostile.noAck = r.IntN(3) == 0, r.IntN(4) == 0, r.IntN(3) == 0
			hostile.spamRefused, hostile.wrongPeriod = r.IntN(3) == 0, r.IntN(3) == 0
		}
	}
	pol := Policy{SettleFeeSat: 300, Grace: 2 * time.Second}
	var skew time.Duration // station B's clock, off the model's
	if r.IntN(2) == 0 {
		skew = time.Duration(r.IntN(31)-15) * time.Second
	}
	mkProc := func(name string, dirn int, d *keys.LocalDeriver, pays, paid *contract.Contract) (*mProc, error) {
		p := &mProc{m: m, name: name, dir: dirn, d: d, lag: map[[2]uint64]time.Time{}}
		now := m.clock.Now
		if name == "B" && skew != 0 {
			now = func() time.Time { return m.clock.Now().Add(skew) }
		}
		p.view = &mView{m: m, p: p, h: mHeaders{stall: -1}}
		p.wallet = &mWallet{d: d}
		for i := 0; i < periods+8; i++ {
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
		p.pcfg = Config{Role: contract.RolePayer, Deriver: d, Schedules: sch, Chain: p.view, Now: now, Policy: pol,
			Contract: pays, StatePath: filepath.Join(dir, name+"-pays.json"), Wallet: p.wallet, NetSettle: true}
		p.qcfg = Config{Role: contract.RolePayee, Deriver: d, Schedules: sch, Chain: p.view, Now: now, Policy: pol,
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
	if m.a, err = mkProc("A", 0, da, m.cAB, m.cBA); err != nil {
		return err
	}
	if m.b, err = mkProc("B", 1, db, m.cBA, m.cAB); err != nil {
		return err
	}
	m.a.peer, m.b.peer = m.b, m.a
	if hostile != nil {
		h := m.a
		if hostileB {
			h = m.b
		}
		h.hostile = hostile
		if hostile.withhold {
			h.pays.mu.Lock()
			h.pays.snap.Withhold = true
			_ = h.pays.durableLocked()
			h.pays.mu.Unlock()
		}
	}
	m.a.hook()
	m.b.hook()
	m.base = truth.Height()
	hs := "none"
	for _, p := range []*mProc{m.a, m.b} {
		if p.hostile != nil {
			hs = p.name + " " + p.hostile.String()
		}
	}
	m.tracef("seed %d: last period %d, expires %s, lookahead %d, stale %d, settle_blocks %d, lapse %s, mine %.2f, drop %.2f/%.2f dup %.2f/%.2f delay %d/%d, B's clock %s, hostile %s",
		m.seed, m.last, m.cAB.ExpiresAt, lookahead, m.sw, m.sb, m.cAB.Enforcement.LapseAction, m.mineP, m.drop[0], m.drop[1], m.dup[0], m.dup[1], m.delay[0], m.delay[1], skew, hs)
	return nil
}

func (m *model) honest() bool { return m.a.hostile == nil && m.b.hostile == nil }

// finalOf is a station's final period: the contract's last, or its
// close's.
func (m *model) finalOf(p *mProc) uint64 {
	p.pays.mu.Lock()
	defer p.pays.mu.Unlock()
	return p.pays.finalPeriodLocked()
}

// finalEnd is the end of the latest final period of the two stations.
func (m *model) finalEnd() time.Time {
	n := max(m.finalOf(m.a), m.finalOf(m.b))
	_, end, _ := summary.PeriodBounds(m.cAB, max(n, 1))
	return end
}

// pickTx is a random net transaction the model has seen, or "".
func (m *model) pickTx() string {
	ids := make([]string, 0, len(m.txs))
	for id := range m.txs {
		ids = append(ids, id.String())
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
		if m.stretch[p] > 0 {
			m.stretch[p]--
		} else {
			v.f = mFaults{}
			if r.Float64() < 0.35 {
				m.stretch[p] = r.IntN(maxStretch)
				f := &v.f
				f.submit, f.beef = r.Float64() < 0.3, r.Float64() < 0.3
				f.saveFail = r.Float64() < 0.15
				f.policy, f.conflict, f.fakeHold = map[string]bool{}, map[string]bool{}, map[string]bool{}
				for _, x := range []map[string]bool{f.policy, f.conflict, f.fakeHold} {
					if r.Float64() < 0.4 {
						if id := m.pickTx(); id != "" {
							x[id] = true
						}
					}
				}
				m.tracef("%s view faults %+v (for %d steps)", p.name, *f, m.stretch[p]+1)
			}
		}
		// Header view: down, lagging or stalled, for any length of time.
		if v.h != (mHeaders{stall: -1}) && m.stepN >= v.h.until {
			v.h = mHeaders{stall: -1}
			m.tracef("%s headers back", p.name)
		}
		if v.h == (mHeaders{stall: -1}) && r.Float64() < 0.05 {
			v.h.until = m.stepN + 1 + r.IntN(1+r.IntN(80))
			switch r.IntN(3) {
			case 0:
				v.h.down = true
			case 1:
				v.h.lag = uint32(1 + r.IntN(3))
			default:
				v.h.stall = int64(v.capTip())
			}
			m.tracef("%s headers %+v", p.name, v.h)
		}
		if m.down[i] > 0 {
			m.down[i]--
		} else if r.Float64() < 0.05 {
			m.down[i] = 1 + r.IntN(maxStretch)
			m.tracef("lane from %s down for %d steps", p.name, m.down[i])
		}
	}
}

// reorg undoes 1..3 blocks of the truth; a net transaction it un-mines may
// be evicted, with another version of its period put in its place.
func (m *model) reorg() error {
	n := 1 + m.r.IntN(3)
	if h := m.truth.Height(); h < m.base+uint32(n) || h-uint32(n) < m.top-3 {
		return nil // never deeper than 3 blocks below the best tip so far
	}
	var mined []mTx
	for id, x := range m.txs {
		if h := m.truth.TxStatus(id).Height; h > m.truth.Height()-uint32(n) {
			mined = append(mined, x)
		}
	}
	if err := m.truth.Reorg(n); err != nil {
		return m.fail("reorg: %v", err)
	}
	m.tracef("truth: reorg of %d blocks", n)
	sort.Slice(mined, func(i, j int) bool { return mined[i].id.String() < mined[j].id.String() })
	for _, x := range mined {
		if m.r.IntN(2) != 0 {
			continue
		}
		if err := m.truth.Evict(x.id); err != nil {
			continue
		}
		m.tracef("truth: %s evicted", short(x.id.String()))
		for _, y := range m.txs {
			if y.dir == x.dir && y.period == x.period && y.id != x.id {
				if _, err := m.truth.SubmitRaw(y.raw); err == nil {
					m.tracef("truth: %s in its place", short(y.id.String()))
					break
				}
			}
		}
	}
	return nil
}

func (m *model) calm() {
	for i, p := range []*mProc{m.a, m.b} {
		p.view.f = mFaults{}
		p.view.h = mHeaders{stall: -1}
		m.down[i] = 0
		m.stretch[p] = 0
	}
}

// hostileStep: what a hostile station sends on its own.
func (m *model) hostileStep(p *mProc) {
	h := p.hostile
	if h == nil || m.quiet || p.crashed {
		return
	}
	r := m.r
	honest := p.peer
	if h.spamRefused && r.Float64() < 0.5 {
		var ids []mTx
		for _, x := range m.txs {
			if x.dir == honest.dir {
				ids = append(ids, x)
			}
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i].id.String() < ids[j].id.String() })
		if len(ids) > 0 {
			x := ids[r.IntN(len(ids))]
			per := x.period
			if r.IntN(4) == 0 {
				per = uint64(1 + r.IntN(int(m.last)))
			}
			if b, err := (&channel.NetRefused{Period: per, Txid: x.id, Reason: "hostile"}).Encode(); err == nil {
				m.tracef("hostile %s: NET_REFUSED period %d %s", p.name, per, short(x.id.String()))
				modelDeliver(honest.pays, channel.TypeNetRefused, b)
			}
		}
	}
	if h.wrongPeriod && r.Float64() < 0.5 && len(m.own[p.dir]) > 0 {
		x := m.own[p.dir][r.IntN(len(m.own[p.dir]))]
		per := uint64(1 + r.IntN(int(m.last)))
		if b, err := (&channel.NetSettlement{Period: per, Beef: x.Beef}).Encode(); err == nil && per != x.Period {
			m.tracef("hostile %s: NET_SETTLEMENT period %d carrying the proof of period %d", p.name, per, x.Period)
			m.handed(honest, b)
			modelDeliver(honest.paid, channel.TypeNetSettlement, b)
		}
	}
}

func (m *model) run() error {
	r := m.r
	end := m.cAB.End()
	drain := 0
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
			drain++
			m.clock.Set(now.Add(5 * time.Second))
		} else {
			m.clock.Set(now.Add(time.Duration(5+r.IntN(16)) * time.Second))
			m.faults()
			if r.Float64() < 0.02 {
				if err := m.reorg(); err != nil {
					return err
				}
			}
		}
		if m.quiet || r.Float64() < m.mineP {
			if _, err := m.truth.Mine(); err != nil {
				return err
			}
		}
		m.top = max(m.top, m.truth.Height())
		for id := range m.txs {
			if m.truth.TxStatus(id).Height > 0 {
				m.ever[id] = true
			}
		}
		for _, p := range []*mProc{m.a, m.b} {
			if p.closeAsked || r.Float64() > 0.006 || m.clock.Now().After(end.Add(m.cw)) {
				continue
			}
			if p.hostile != nil && !p.hostile.silent && r.IntN(2) == 0 {
				continue
			}
			p.closeAsked = true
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
			m.hostileStep(p)
			m.deliver()
			p.sends = map[string]int{}
			if err := p.sv().Step(m.ctx); err != nil {
				return m.fail("%s step: %v", p.name, err)
			}
			if err := m.bounded(p); err != nil {
				return err
			}
			p.sends = nil
			p.crashAt = 0
			p.stepped = !p.crashed
			if !p.crashed && !p.view.f.saveFail {
				for _, x := range p.handed {
					x.step = m.stepN
					k := [2]uint64{uint64(p.peer.dir), x.period}
					if len(m.proofs[k]) < 64 {
						m.proofs[k] = append(m.proofs[k], x)
					}
				}
				p.handed = nil
			}
			if p.crashed {
				if err := p.restart(); err != nil {
					return m.fail("%v", err)
				}
			}
		}
		if err := m.safety(); err != nil {
			return err
		}
		if m.quiet && (drain > 400 || (m.pastBounds() && m.settled())) {
			break
		}
	}
	if !m.honest() {
		return nil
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

// pastBounds: both stations are past their resend bounds, on their own
// clocks.
func (m *model) pastBounds() bool {
	for _, p := range []*mProc{m.a, m.b} {
		p.pays.mu.Lock()
		bound, ok := p.pays.netResendBoundLocked()
		now := p.pays.now()
		p.pays.mu.Unlock()
		if !ok || !now.After(bound) {
			return false
		}
	}
	return true
}

// settled: every period on both stations is final.
func (m *model) settled() bool {
	for _, p := range []*mProc{m.a, m.b} {
		p.pays.mu.Lock()
		n := len(p.pays.snap.Net)
		p.pays.mu.Unlock()
		if n != 0 {
			return false
		}
	}
	return true
}

// bounded: a station's state and this step's messages stay under fixed
// bounds whatever the peer does.
func (m *model) bounded(p *mProc) error {
	s := p.sends
	if s[channel.TypeNetSettlement] > netSendsPerStep || s[channel.TypeClose] > 1 || s[channel.TypeNetAck]+s[channel.TypeNetRefused] > maxNetInbox+netSendsPerStep {
		return m.fail("%s sent %v in one step", p.name, s)
	}
	p.pays.mu.Lock()
	nNet, nDone, nTips := len(p.pays.snap.Net), len(p.pays.snap.NetDone), len(p.pays.snap.NetTips)
	maxVers := 0
	for _, r := range p.pays.snap.Net {
		maxVers = max(maxVers, len(r.Vers))
	}
	p.pays.mu.Unlock()
	p.paid.mu.Lock()
	nIn := len(p.paid.snap.NetInbox)
	p.paid.mu.Unlock()
	if nNet > int(m.last)+2 || nDone > maxNetDone || nTips > int(m.last)+2 || maxVers > 1+netMaxBumps || nIn > maxNetInbox {
		return m.fail("%s state grows: net %d done %d tips %d vers %d inbox %d", p.name, nNet, nDone, nTips, maxVers, nIn)
	}
	return nil
}

// minedBy is every net transaction mined on the truth now, by direction
// and period.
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

// everMined reports whether any transaction of direction dir and period n
// was mined on the truth at some point.
func (m *model) everMined(dir int, n uint64) bool {
	for id, x := range m.txs {
		if x.dir == dir && x.period == n && m.ever[id] {
			return true
		}
	}
	return false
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
		if payer.hostile != nil {
			continue
		}
		if r := recOf(payer, k[1]); r != nil && r.Sat != xs[0].sat {
			return m.fail("period %d direction %d: mined %d sat, the document says %d", k[1], k[0], xs[0].sat, r.Sat)
		}
	}
	docs := map[uint64]string{}
	for _, v := range m.a.sv().Ledger() {
		docs[v.Period] = v.Doc
	}
	// A silent peer's notices may never arrive: each station then records
	// its own final period, and the document of a final period says so.
	skip := map[uint64]bool{}
	for _, p := range []*mProc{m.a, m.b} {
		if p.hostile != nil && p.hostile.silent {
			skip[m.finalOf(m.a)], skip[m.finalOf(m.b)] = true, true
		}
	}
	for _, v := range m.b.sv().Ledger() {
		if d, ok := docs[v.Period]; ok && d != v.Doc && !skip[v.Period] {
			return m.fail("DIVERGENT documents for period %d", v.Period)
		}
	}
	for _, p := range []*mProc{m.a, m.b} {
		if p.hostile != nil {
			continue
		}
		if err := m.payeeSafe(p); err != nil {
			return err
		}
	}
	return nil
}

// payeeSafe checks honest station p as the payee of its peer.
func (m *model) payeeSafe(p *mProc) error {
	dir := p.peer.dir
	st := p.paid.Gate().Status()
	funded := st.State != enforce.StateClosed && st.Action == enforce.ActionFunded
	tip, tipOK := p.view.tip, p.view.seen
	p.pays.mu.Lock()
	recs := p.pays.netRecsLocked()
	var done []netRec
	for _, r := range p.pays.snap.NetDone {
		done = append(done, *r)
	}
	tips := map[uint64]uint32{}
	for n, h := range p.pays.snap.NetTips {
		tips[n] = h
	}
	final := p.pays.finalPeriodLocked()
	p.pays.mu.Unlock()
	_, finalEnd, _ := summary.PeriodBounds(m.cAB, max(final, 1))
	if funded && p.stepped && final > 0 && !p.paid.now().Before(finalEnd) { // its own clock
		return m.fail("%s's gate is funded after its final period %d ended", p.name, final)
	}
	for _, r := range append(done, recs...) {
		if r.Self || r.State == netNone || r.State == netAwait {
			continue
		}
		id, _ := chainhash.NewHashFromHex(r.Txid)
		if id == nil || !m.ever[*id] {
			return m.fail("%s holds period %d paid (%s) by %s, never mined on the truth", p.name, r.Period, r.State, short(r.Txid))
		}
		if r.State == netSettled && m.truth.TxStatus(*id).Height == 0 {
			return m.fail("%s holds period %d final by %s, not mined on the truth now", p.name, r.Period, short(r.Txid))
		}
	}
	if !tipOK {
		return nil
	}
	p.paid.mu.Lock()
	lapsed := p.paid.snap.NetLapse && st.State != enforce.StateClosed
	p.paid.mu.Unlock()
	justified := false
	for _, r := range recs {
		h, ok := tips[r.Period]
		if r.Self || r.State != netAwait || !ok {
			continue
		}
		if funded && uint64(tip) >= uint64(h)+m.sb && !m.everMined(dir, r.Period) {
			return m.fail("%s's gate is funded with period %d past its deadline (h_p %d, tip %d) and never paid on the truth", p.name, r.Period, h, tip)
		}
		if lapsed && uint64(tip) >= uint64(h)+m.sb*(1+m.sw) && !m.onTime(dir, r.Period, tip, p.view.tipStep) {
			justified = true
		}
	}
	if lapsed && p.peer.hostile == nil && !justified {
		return m.fail("%s lapses its peer, holding a proof of every overdue period that checks", p.name)
	}
	return nil
}

// onTime reports whether the payee held on file, by the step its gate
// input was last set at (with header tip tip), a proof of period n
// (direction dir) still mined on the truth at its height, a height its
// headers had: it checks the inbox before it sets the gate input.
func (m *model) onTime(dir int, n uint64, tip uint32, step int) bool {
	for _, x := range m.proofs[[2]uint64{uint64(dir), n}] {
		if x.step > step || x.height > tip {
			continue
		}
		if ok, err := m.truth.Tracker().IsValidRootForHeight(m.ctx, &x.root, x.height); err == nil && ok {
			return true
		}
	}
	return false
}

func (m *model) liveness(subs, msgs int) error {
	la, lb := m.a.sv().Ledger(), m.b.sv().Ledger()
	if len(la) != len(lb) {
		return m.fail("ledgers differ in length: A %d B %d", len(la), len(lb))
	}
	fa, fb := m.finalOf(m.a), m.finalOf(m.b)
	if fa != fb {
		return m.fail("final periods differ: A %d B %d", fa, fb)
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
		if through != fa {
			return m.fail("%s through %d, want %d", p.name, through, fa)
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
		if st := p.paid.Gate().Status(); st.State != enforce.StateClosed {
			return m.fail("%s's gate %s/%s after the final period", p.name, st.State, st.Action)
		}
	}
	var paid int64
	for _, xs := range m.minedBy() {
		if xs[0].period > fa {
			return m.fail("a payment for period %d past the final %d", xs[0].period, fa)
		}
		if xs[0].dir == 0 {
			paid += int64(xs[0].sat) //nolint:gosec // lab amounts
		} else {
			paid -= int64(xs[0].sat) //nolint:gosec // lab amounts
		}
	}
	want := int64(m.floors[0][fa]) - int64(m.floors[1][fa]) //nolint:gosec // lab amounts
	if pos != want || paid != want {
		return m.fail("position %d, mined %d, reconciled %d through period %d", pos, paid, want, fa)
	}
	if subs != 0 || msgs != 0 {
		return m.fail("still busy at the end: %d submits, %d messages", subs, msgs)
	}
	m.tracef("ok: through %d, paid %d", fa, paid)
	return nil
}
