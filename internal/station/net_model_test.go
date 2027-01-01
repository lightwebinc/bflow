package station

// TestNetModel is a seeded, deterministic fault-injection model of a
// net-settle sovereign link (contract v4): two stations, each with its own
// chain and header view over one shared ground-truth lab chain, joined by
// a model lane, driven through 20..40 periods of random traffic with
// faults, then a quiet drain. It checks safety at every step and, when
// both stations are honest, liveness at the end. BFLOW_MODEL_SEEDS=n runs
// n seeds (default 100; 8 under the race detector or -short, and CI runs
// the 100 in a job of their own without it), from BFLOW_MODEL_BASE
// (default 1); BFLOW_MODEL_SEED=s runs one seed with its trace.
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
// never passed on; header views that are down, lag up to 12 blocks
// (catching up a block a step at the end), or stall at a height for any
// length of time, and a blip: one station's view holds another block at
// the top two heights for a step or a few; the truth reorganizing up to 3
// blocks, a transaction it un-mines evicted and, when there is one, a
// same-coin version of it put in its place, mined later; mining held
// back; lane messages dropped, duplicated, delayed and reordered, and the
// lane down; a station restarted from its state files (Restore) before
// its step, or crashed in the middle of it: at a broadcast (what it saved
// by then survives, the broadcast and everything after it do not), as it
// sends an acknowledgment, or as it sends NET_REFUSED (after the save);
// state saves failing; Close called by either station or both at any time.
// Traffic both ways, zero periods, reversals, changes below the minimum;
// a wallet that denies for some steps (a quarter of the seeds); an outage
// of the whole lane, close notices and reconciliation included, for 70 to
// 130 periods, more than a station keeps final, with a close asked for
// inside it or just before it in half of them (a tenth of the seeds, whose
// contracts run 20 to 60 periods past it), or for one to four credit
// windows around a close (a tenth); a close in the first period (a tenth);
// one station's close notices lost for up to 1.25 credit windows at a time
// while the rest passes (a quarter); expires_at on and off a period boundary; lookahead 1..3, stale_windows
// 1..4, settle_blocks 1..6.
//
// In three tenths of the seeds some payments are parked: a chain view takes
// the first try of a period and passes it on only once a further try is
// mined, so it mines late and is credit. A tenth has both stations close
// around the same time, their notices held up, so the final period moves
// while credit is open. A tenth has one station's broadcaster, or its
// wallet, down from shortly before the final period ends until past the
// distance at which a payment is given up: nothing is given up, and all is
// paid once it is back. A tenth has a hostile peer whose close notices name
// one period after another, on both sides of the honest station's.
//
// A third of the seeds make one station hostile, with a random set of:
// withholding its payments; sending a close notice and then nothing at
// all; never acknowledging; sending NET_REFUSED for the honest station's
// transactions at random; sending its own valid proofs for the wrong
// periods; reporting its use low or as zero (the documents bill the lower
// meter); withholding its METER_SUMMARY on one half from some period on,
// for minutes or for good. Liveness is then not checked; safety is, on
// the honest station.
//
// Invariants, at every step:
//   - No period is paid by two transactions on the truth.
//   - The documents of every period both stations recorded agree, and a
//     mined honest payment pays its document's amount.
//   - The payee holds a period paid only with a transaction the truth
//     mined that pays that period's key of the payee at least the
//     document's amount, and a period final only with one the truth holds
//     mined now.
//   - Deadlines are counted from the truth's tip at the first saved step
//     the payee read a header tip in after a period ended (again when a
//     reorg returned it to awaiting), never from the bases it keeps. A
//     payee's gate is not funded while a period it is owed, recorded or
//     not, is unproven past that base plus settle_blocks on the payee's own
//     tip, nor while what the documents bill falls short of its own meter
//     beyond tolerance past the lapse distance from the truth's tip when
//     the shortfall was first seen; nor once its final period has ended.
//   - Fail closed: a period not recorded past that base plus the lapse
//     distance on the payee's own tip has the payee lapsed, whatever keeps
//     it unrecorded (a lapse it justifies too).
//   - An honest payer is never lapsed for a period whose proof the payee
//     holds on file, still mined on the truth in a block its own headers
//     hold (whatever the payee's header stalls before), and an honest peer
//     is never held short of the payee's meter.
//   - Acknowledgments leave only for what is on file.
//   - Credit an honest station returned on chain, with the credit it
//     counts used by the peer's payments, never exceeds the credit it
//     counted.
//   - An honest station gives no payment up in a step in which its
//     broadcaster or wallet was down.
//   - Every station's state (open periods, final periods kept, with the
//     unacknowledged ones past them bounded with the open ones, deadline
//     bases, versions per period, inbox) and the messages it sends in one
//     step stay under fixed bounds.
// At the end, with both stations honest: every period settled on both
// (proofs that a blip refused are sent and proven again), the same final
// period, documents, position and payments.
//
// Where the scheduler is restricted, and why:
//   - The lane delivers a close notice at least once each half credit
//     window, or one station's at least once each 1.25 windows, unless the
//     whole lane is out (other messages it may lose for any length of
//     time). A close records its final period on the peer's matching
//     notice, or on its own two credit windows after the peer was told: notices lost for longer let
//     one station record that period final (paying the change carried below
//     the minimum) while the other recorded it as an ordinary period, and
//     their documents differ (seed 11918).
//   - In a quarter of the seeds the broadcaster takes a transaction and
//     answers an error, or nothing (tookBut).
//   - A restarted station is held to the gate invariants once it has
//     stepped (the final period) and read a header tip (the deadlines):
//     until then its gate is the one on file, as it was when it last
//     saved.
//   - Faults stop when the final period (the contract's last, or a
//     close's) ends, so liveness is checked on a quiet drain: a payer whose
//     chain view keeps failing it past the final period gives its period
//     up by design (unsettled), and the books then differ. A tenth of the
//     seeds keep reorgs (up to 3 blocks) and stalled header tips going for
//     20..80 steps past the end first (no other fault: those are the ones
//     a payer that gives up must survive).
//   - The truth never reorganizes deeper than 3 blocks below its best
//     tip so far, fewer than netBury: a deeper one would undo what both
//     stations hold final.
//   - View fault stretches are short (at most a credit window over 40 s
//     steps); header faults are not.

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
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
	"credit acked after the peer's statement":      344,
	"credit return announced into an outage":       50011,
	"credit returned while the close could move":   155,
	"given up with the broadcaster down":           239,
	"proof refused after the payer let it go":      60177,
	"paid while the state file could not be saved": 172,
	"closes answered forever":                      407,
	"payer gave up at a stalled tip":               21,
	"reorg below a deadline base":                  1241,
	"payer's headers caught up at once":            4284,
	"close after the contract ended":               4558,
	"a proof dropped in the step it arrived":       17990,
	"a BEEF without a proof pushed out a proof":    13013,
	"a late stale proof pushed out a good one":     16640,
	"dust written off was returned":                950069,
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
	// Every seed is its own model (its own chain, clock, stations and
	// state directory), so the seeds run side by side.
	t.Parallel()
	names := make([]string, 0, len(modelRegressions))
	for n := range modelRegressions {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		t.Run("regression "+n, func(t *testing.T) {
			t.Parallel()
			if err := runModel(t, modelRegressions[n], false); err != nil {
				t.Fatalf("regression %s: %v", n, err)
			}
		})
	}
	seeds := 100
	if testing.Short() || raceOn {
		seeds = 8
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
	var failed atomic.Int32
	for s := base; s < base+uint64(seeds); s++ {
		t.Run(fmt.Sprintf("seed %d", s), func(t *testing.T) {
			t.Parallel()
			if failed.Load() >= 5 {
				t.Skip("five seeds have failed: the rest are not run")
			}
			if err := runModel(t, s, false); err != nil {
				failed.Add(1)
				t.Errorf("seed %d: %v", s, err)
			}
		})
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
	// blipTo: through this step the view holds another block at the top
	// two heights (a header source on a losing fork for a moment).
	blipTo int
}

var errModelDown = errors.New("model view: connection reset")

// modelDead is what a broadcaster that is down gives: never a verdict.
var modelDead = []error{
	&net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED},
	&net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET},
	errors.New("broadcaster: HTTP 503"),
	errors.New("broadcaster: HTTP 429"),
	ErrNotAnswered,
}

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
	if v.p.dead == deadChain && v.m.isDead(v.p) {
		return id, modelDead[v.m.submits%len(modelDead)]
	}
	switch {
	case v.f.submit:
		return id, errModelDown
	case v.f.policy[s]:
		return id, errors.New("realchain: the network refused the transaction: " + s + ": REJECTED: policy")
	case v.f.conflict[s]:
		return id, errors.New("realchain: the network refused the transaction: an input is spent by another transaction")
	case v.f.fakeHold[s] && !v.m.truth.TxStatus(id).Known:
		return id, nil
	case v.m.parks(id):
		return id, nil
	}
	got, err := v.m.truth.SubmitRaw(raw)
	if err == nil && v.m.seed%4 == 2 && v.m.w.IntN(4) == 0 {
		v.m.tracef("%s's broadcaster takes %s and answers an error", v.p.name, short(s))
		return got, tookBut[v.m.w.IntN(len(tookBut))]
	}
	return got, err
}

// tookBut is what a broadcaster answers for a transaction it took: an ARC
// answers 409 for any error behind it, and an answer may be lost.
var tookBut = []error{
	errors.New("realchain: submit x: publish: arcade answered 409: Transaction could not be processed"),
	errors.New("realchain: submit x: publish: arcade answered 400: bad request"),
	errors.New("realchain: submit x: publish: arcade answered 500: internal"),
	ErrNotAnswered,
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
	if v.m.stepN <= v.blipTo && h+2 > v.capTip() {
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
	deny func() bool // no coin now
	dead func() bool // not reached now
}

func (w *mWallet) Inputs(_ context.Context, sats uint64) ([]settle.WalletInput, *script.Script, error) {
	if w.dead() {
		return nil, nil, fmt.Errorf("model wallet: connection refused: %w", ErrNotAnswered)
	}
	if w.deny != nil && w.deny() {
		return nil, nil, errors.New("model wallet: denied")
	}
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
	crashSubmit  = 1
	crashAck     = 2
	crashRefused = 3 // after the save, as NET_REFUSED leaves
)

const (
	deadChain  = 1 // its broadcaster
	deadWallet = 2
)

// mHostile is what a hostile station does.
type mHostile struct {
	withhold, silent, noAck, spamRefused, wrongPeriod bool
	silentFrom                                        int // the step it went silent at (0: not yet)
	// lowReport: as the payer of its own half, it reports its use at
	// lowFactor of what the honest payee meters (0: none at all).
	lowReport bool
	lowFactor float64
	// withholdSum: it withholds its METER_SUMMARY on half sumHalf from
	// period sumFrom on, until sumUntil (zero: for good).
	withholdSum bool
	sumHalf     int
	sumFrom     uint64
	sumUntil    time.Time
	// flap: its close notices name one period after another (flapTo, until
	// flapAt), and it takes none.
	flap   bool
	flapTo uint64
	flapAt time.Time
}

func (h *mHostile) String() string {
	var s []string
	for name, on := range map[string]bool{"withhold": h.withhold, "silent": h.silent, "noAck": h.noAck, "spamRefused": h.spamRefused, "wrongPeriod": h.wrongPeriod,
		"lowReport": h.lowReport, "withholdSummary": h.withholdSum, "flap": h.flap} {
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
	// dead: the service that is down across the final end, once deadAt has
	// come within deadLead, through height deadTo (0: not yet).
	dead     int
	deadLead time.Duration
	deadTo   uint32
	used     map[uint64]uint64 // the peer's credit each period used, as last held here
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
	pays.attaches, paid.attaches = 1, 1 // both connect again
	p.pays, p.paid = pays, paid
	p.hook()
	ls := map[uint64]string{} // what the restored station holds
	for n, r := range pays.snap.Net {
		ls[n] = r.State
	}
	p.m.lastSt[p] = ls
	return nil
}

// hook installs the model's lane, reconciliation and save fault.
func (p *mProc) hook() {
	for _, st := range []*Station{p.pays, p.paid} {
		st := st
		st.mu.Lock()
		st.sendTap = func(typ string, body []byte) bool {
			if p.m.out() {
				return false // no connection either: the send fails
			}
			p.m.sent(p, st, typ, body)
			return true
		}
		st.saveFail = func() bool { return p.view.f.saveFail }
		half := p.m.halfOf(st)
		st.netReconciled = func(n uint64) (uint64, [32]byte, [32]byte, bool) { return p.m.reconciled(p, half, n) }
		st.netClosedHook = func() uint64 { return p.m.closedThrough(st) }
		st.netMeterHook = func() *netMeter { return p.m.meter(p, half) }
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

type mPark struct {
	id   chainhash.Hash
	hold bool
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
	floors   [2][]uint64                  // cumulative reconciled floor per half (0: a-b), by period: what the documents bill
	metered  [2][]uint64                  // what the payee of each half meters: floors, unless its payer reports low
	endTip   map[*mProc]map[uint64]uint32 // the truth's tip when each period's deadline base was first on a station
	shortTip map[*mProc]uint32            // the truth's tip when a station's current shortfall was first seen
	lastSt   map[*mProc]map[uint64]string // each period's state on a station at the last step
	queue    []mMsg
	stepN    int
	quiet    bool
	tail     int // steps after the final end that still reorganize and stall tips
	lateOn   bool
	late     bool // this step is one of the tail's
	txs      map[chainhash.Hash]mTx
	ever     map[chainhash.Hash]bool // mined on the truth at some point
	proofs   map[[2]uint64][]mProof  // handed to the payee, by direction and period
	own      [2][]channel.NetSettlement
	trace    []string
	verbose  bool
	submits  int
	tryKeys  map[mTry]string   // keys derived (tryKey)
	outKeys  map[string]string // keys read, by raw transaction (outKey)
	msgs     int
	// lane faults per direction (0: from A, 1: from B)
	down    [2]int
	closeOK [2]time.Time // when the lane last took a close notice, by direction
	drop    [2]float64
	dup     [2]float64
	delay   [2]int
	mineP   float64
	cw      time.Duration
	hold    time.Duration
	sb, sw  uint64
	// v4: the seed runs version 4 contracts (one payment a period, no
	// write-off), else version 5.
	v4     bool
	minSat uint64
	ackErr error
	// The whole lane is out from outFrom to outTo (zero: never).
	// walletDown: per proc, the step its wallet answers again at. x draws
	// these, apart from r's schedule.
	x              *rand.Rand
	outFrom, outTo time.Time
	asks           map[*mProc]time.Time // when a station closes
	// over: the outage has ended. through, when not zero, is the final
	// period of a station that closed in it: that station sends no
	// METER_SUMMARY of a later period, so none is reconciled.
	over       bool
	through    uint64
	denials    bool
	walletDown map[*mProc]int
	// closeGap, when set: every close notice in a direction is lost but one
	// each so long, more than a credit window.
	closeGap [2]time.Duration
	// parked: by direction and period, the first try a chain view took and
	// passed on to nobody yet; parkAll ends it (the drain). z draws these
	// and the seeds' other late additions.
	z      *rand.Rand
	w      *rand.Rand // the answers of a broadcaster that took a transaction
	parkP  float64
	parked map[[2]uint64]*mPark
	// fault stretches: remaining steps per proc
	stretch map[*mProc]int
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

// withheld reports whether the honest station p does not hold the
// peer's METER_SUMMARY of half's period n now (and so of no later one:
// periods reconcile in order).
func (m *model) withheld(p *mProc, half int, n uint64) bool {
	h := p.peer.hostile
	if p.hostile != nil || h == nil || !h.withholdSum || h.sumHalf != half || n < h.sumFrom {
		return false
	}
	return h.sumUntil.IsZero() || m.clock.Now().Before(h.sumUntil)
}

// closedThrough is the period a station's meter is closed through: the
// last one ended by its clock (the model's meters close at the end).
func (m *model) closedThrough(st *Station) uint64 {
	n, ok := summary.PeriodOf(m.cAB, st.now())
	if !ok || n == 0 {
		return 0
	}
	return n - 1
}

// meter is what the payee station p of half has metered against what the
// latest period it reconciled bills (NetMeter).
func (m *model) meter(p *mProc, half int) *netMeter {
	var nm *netMeter
	for n := uint64(1); ; n++ {
		if _, _, _, ok := m.reconciled(p, half, n); !ok {
			return nm
		}
		nm = &netMeter{Period: n, Own: m.metered[half][n], Billed: m.floors[half][n]}
	}
}

func (m *model) reconciled(p *mProc, half int, n uint64) (uint64, [32]byte, [32]byte, bool) {
	if n == 0 || n >= uint64(len(m.floors[half])) || m.withheld(p, half, n) || (m.through > 0 && n > m.through) {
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
	if _, ok := m.txs[id]; ok || len(tx.Outputs) < 1 || tx.Outputs[0].LockingScript == nil {
		return
	}
	_, pl, err := settle.DecodeTokenLock(*tx.Outputs[0].LockingScript)
	if err != nil {
		return
	}
	dir := 1
	if pl.ContractHash == m.hashAB {
		dir = 0
	}
	m.txs[id] = mTx{dir: dir, period: uint64(pl.Seq), sat: tx.Outputs[0].Satoshis, id: id, raw: append([]byte(nil), raw...)}
}

// out reports whether the whole lane is out now.
func (m *model) out() bool {
	now := m.clock.Now()
	return !m.outFrom.IsZero() && !now.Before(m.outFrom) && now.Before(m.outTo)
}

// setupOutage draws the seed's outage or early close (setup's end).
func (m *model) setupOutage(start time.Time, periods int) {
	m.denials = m.x.IntN(4) == 0
	pick := func() *mProc { return []*mProc{m.a, m.b}[m.x.IntN(2)] }
	switch {
	case m.outage():
		from := 1 + m.x.IntN(periods-modelOutage-15)
		m.outFrom = start.Add(time.Duration(from)*time.Minute + time.Duration(m.x.IntN(60))*time.Second)
		m.outTo = m.outFrom.Add(time.Duration(70+m.x.IntN(modelOutage-69)) * time.Minute)
		if m.x.IntN(2) == 0 {
			p := pick()
			m.asks[p] = m.outFrom.Add(time.Duration(m.x.IntN(modelOutage*60)-120) * time.Second)
		}
		m.holdLags()
		m.tracef("lane out from %s to %s", m.outFrom.Format("15:04:05"), m.outTo.Format("15:04:05"))
	case m.seed%10 == 1:
		// A short one around a close: longer than the stations wait for
		// each other's notice, up to four credit windows.
		m.outFrom = start.Add(time.Duration(60+m.x.IntN((periods-15)*60)) * time.Second)
		m.outTo = m.outFrom.Add(m.cw + time.Duration(m.x.Int64N(int64(3*m.cw))))
		p := pick()
		m.asks[p] = m.outFrom.Add(time.Duration(m.x.Int64N(int64(2*m.cw))) - m.cw)
		m.holdLags()
		m.tracef("lane out from %s to %s", m.outFrom.Format("15:04:05"), m.outTo.Format("15:04:05"))
	case m.seed%10 == 3:
		p := pick()
		m.asks[p] = start.Add(time.Duration(m.x.IntN(60)) * time.Second)
	}
}

// setupLate draws parked payments, closes from both sides, and a service
// that is down across the final end.
func (m *model) setupLate(start time.Time, periods int) {
	switch m.seed % 10 {
	case 2:
		at := start.Add(time.Duration(180+m.z.IntN((periods-8)*60)) * time.Second)
		m.asks[m.a] = at
		m.asks[m.b] = at.Add(time.Duration(m.z.Int64N(int64(2*m.cw))) - m.cw)
		m.closeGap[m.z.IntN(2)] = m.cw * 5 / 4
	case 5: // a hostile peer's notices (setup)
	case 9:
		p := []*mProc{m.a, m.b}[m.z.IntN(2)]
		p.dead, p.deadLead = deadChain+m.z.IntN(2), time.Duration(m.z.IntN(180))*time.Second
		m.tracef("%s's service %d goes down %s before the final end", p.name, p.dead, p.deadLead)
	default:
		return
	}
	m.parkP = 0.3 + 0.5*m.z.Float64()
}

// isDead reports whether p's service is down now.
func (m *model) isDead(p *mProc) bool {
	return p.dead != 0 && p.deadTo != 0 && m.truth.Height() < p.deadTo
}

// kill takes p's service down once the final end is near.
func (m *model) kill(p *mProc) {
	if p.dead == 0 || p.deadTo != 0 || m.clock.Now().Before(m.finalEnd().Add(-p.deadLead)) {
		return
	}
	give := uint32(m.sb*(1+m.sw)) + netBury                     //nolint:gosec // lab
	p.deadTo = m.truth.Height() + 2*give + uint32(m.z.IntN(10)) //nolint:gosec // lab
	m.tracef("%s's service %d is down to height %d", p.name, p.dead, p.deadTo)
}

// parks reports whether a view takes transaction id and passes it on to
// nobody: the first try of a period drawn to be, until another is mined.
func (m *model) parks(id chainhash.Hash) bool {
	x, ok := m.txs[id]
	if !ok || m.parkP == 0 || m.quiet {
		return false
	}
	k := [2]uint64{uint64(x.dir), x.period} //nolint:gosec // 0 or 1
	pk := m.parked[k]
	if pk == nil {
		pk = &mPark{id: id, hold: m.z.Float64() < m.parkP}
		m.parked[k] = pk
	}
	return pk.hold && m.outKey(m.txs[pk.id]) == m.outKey(x)
}

// unpark passes a parked transaction on once another try of its period is
// mined, and every one in the drain.
func (m *model) unpark() {
	mined := m.minedBy()
	for k, pk := range m.parked {
		if pk.hold && (m.quiet || len(mined[k]) > 0) {
			pk.hold = false
			if _, err := m.truth.SubmitRaw(m.txs[pk.id].raw); err == nil {
				m.tracef("truth: %s, parked, is passed on", short(pk.id.String()))
			}
		}
	}
}

// holdLags: what would reconcile in the outage does once it is over.
func (m *model) holdLags() {
	for _, p := range []*mProc{m.a, m.b} {
		for k, at := range p.lag {
			if !at.Before(m.outFrom) && at.Before(m.outTo) {
				p.lag[k] = m.outTo.Add(time.Duration(m.x.IntN(40)) * time.Second)
			}
		}
	}
}

// modelOutage is the longest outage, in periods.
const modelOutage = 130

// outage reports whether the seed has one.
func (m *model) outage() bool { return m.seed%10 == 7 }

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
	if typ == channel.TypeNetRefused && p.crashAt == crashRefused && !p.crashed {
		p.crashAt = 0
		p.crash()
		m.tracef("%s crashes as it sends a refusal", p.name)
	}
	if p.crashed {
		return
	}
	if h := p.hostile; h != nil {
		if h.flap && typ == channel.TypeClose {
			return // it says others (hostileStep)
		}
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
	// The lane loses anything, but a close notice gets through at least
	// once each half credit window (see the header), or each closeGap.
	lose, gap := true, false
	if typ == channel.TypeClose {
		now := m.clock.Now()
		if m.closeOK[dir].IsZero() {
			m.closeOK[dir] = now
		}
		lose = now.Before(m.closeOK[dir].Add(max(m.cw/2, m.closeGap[dir])))
		gap = lose && m.closeGap[dir] > 0
	}
	if !m.calmNow() && lose && (gap || m.down[dir] > 0 || m.r.Float64() < m.drop[dir]) {
		m.tracef("lane %s: %s dropped", p.name, typ)
		return
	}
	if typ == channel.TypeClose {
		m.closeOK[dir] = m.clock.Now()
	}
	at := m.stepN
	if !m.calmNow() && m.delay[dir] > 0 {
		at += m.r.IntN(m.delay[dir] + 1)
	}
	msg := mMsg{from: p, toP: p.peer, toPaid: toPaid, typ: typ, body: append([]byte(nil), body...), at: at}
	m.queue = append(m.queue, msg)
	if !m.calmNow() && m.r.Float64() < m.dup[dir] {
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
	if !m.calmNow() {
		m.r.Shuffle(len(due), func(i, j int) { due[i], due[j] = due[j], due[i] })
	}
	for _, x := range due {
		if x.toP.crashed || (x.typ == channel.TypeClose && x.toP.hostile != nil && x.toP.hostile.flap) {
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
// the truth now. The payee keeps the newest message of a period, so one
// that does not check (a proof into a block a reorg took away, sent before
// and delivered late) pushes out the proofs handed before it.
func (m *model) handed(p *mProc, body []byte) {
	ns, err := channel.DecodeNetSettlement(body)
	if err != nil || len(ns.Beef) < 36 {
		return
	}
	id, _ := chainhash.NewHash(ns.Beef[4:36])
	tx, h, root, err := settle.MinedProof(m.ctx, ns.Beef, id, m.truth.Tracker())
	if err != nil || tx == nil {
		m.forgetProofs(p, ns.Period) // above the truth's tip too: a block gone
		return
	}
	if m.viewRefuses(p, root, h) {
		m.tracef("%s handed the proof of period %d, which its headers refuse (a blip)", p.name, ns.Period)
		m.forgetProofs(p, ns.Period) // refused: none of the period is kept
		return
	}
	if len(p.handed) < 256 {
		p.handed = append(p.handed, mProof{period: ns.Period, id: *id, height: h, root: root})
		m.tracef("%s handed the proof of period %d: %s at %d", p.name, ns.Period, short(id.String()), h)
	}
}

// viewRefuses reports whether p's header view holds another block at
// height h than the one root is the Merkle root of (a blip): p refuses a
// proof into it for good.
func (m *model) viewRefuses(p *mProc, root chainhash.Hash, h uint32) bool {
	ok, err := p.view.IsValidRootForHeight(m.ctx, &root, h)
	return err == nil && !ok && h <= p.view.capTip()
}

// forgetProofs forgets every proof of period n payee p was handed.
func (m *model) forgetProofs(p *mProc, n uint64) {
	delete(m.proofs, [2]uint64{uint64(p.peer.dir), n})
	kept := p.handed[:0]
	for _, x := range p.handed {
		if x.period != n {
			kept = append(kept, x)
		}
	}
	p.handed = kept
}

// dropRefused forgets, before p steps, the proofs p holds of periods whose
// newest proof its header view now refuses: p drops that proof (and kept
// only the newest of the period).
func (m *model) dropRefused(p *mProc) {
	for k, xs := range m.proofs {
		if int(k[0]) == p.peer.dir && len(xs) > 0 && m.viewRefuses(p, xs[len(xs)-1].root, xs[len(xs)-1].height) {
			delete(m.proofs, k)
		}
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
	case channel.TypeNetCreditOwed:
		st.onNetCreditOwedLocked(body, body)
	case channel.TypeNetCreditReturned:
		st.onNetCreditReturnedLocked(context.Background(), body)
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
	if a.CreditSat > 0 {
		// A credit acknowledgment names a further try this station
		// credited, at its output 0 value.
		for _, c := range sf.Snap.NetCredited {
			if c.Txid == id && c.Period == a.Period && c.Sat == a.CreditSat {
				return nil
			}
		}
		return m.fail("%s credits period %d tx %s with %d sat, not credited on its state file", p.name, a.Period, short(id), a.CreditSat)
	}
	paid := func(r *netRec) bool { return r.Txid == id && (r.State == netMined || r.State == netSettled) }
	if r := sf.Snap.Net[a.Period]; r != nil && paid(r) {
		return nil
	}
	for _, r := range sf.Snap.NetDone {
		if r.Period == a.Period && paid(r) {
			return nil
		}
	}
	if sf.Snap.NetSettled[a.Period] == id {
		return nil // final, and past the final periods kept
	}
	return m.fail("%s acks period %d tx %s that is not paid on its state file", p.name, a.Period, short(id))
}

func runModel(t *testing.T, seed uint64, verbose bool) (err error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := &model{t: t, seed: seed, asks: map[*mProc]time.Time{}, parked: map[[2]uint64]*mPark{}, z: rand.New(rand.NewPCG(seed, 0x6c617465)), w: rand.New(rand.NewPCG(seed, 0x746f6f6b)), x: rand.New(rand.NewPCG(seed, 0x6f7574)), walletDown: map[*mProc]int{}, r: rand.New(rand.NewPCG(seed, 0x6e6574)), ctx: ctx, verbose: verbose,
		txs: map[chainhash.Hash]mTx{}, ever: map[chainhash.Hash]bool{}, proofs: map[[2]uint64][]mProof{}, stretch: map[*mProc]int{},
		endTip: map[*mProc]map[uint64]uint32{}, lastSt: map[*mProc]map[uint64]string{}, shortTip: map[*mProc]uint32{}}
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
	if m.outage() {
		periods += modelOutage + 20
	}
	lookahead := uint64(1 + r.IntN(3))
	m.sw = uint64(1 + r.IntN(4))
	m.v4 = m.seed%3 == 0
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
		if !m.v4 {
			netV5(c)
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
		m.metered[h] = append([]uint64(nil), m.floors[h]...)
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
			hostile.lowReport, hostile.withholdSum = r.IntN(4) == 0, r.IntN(4) == 0
		}
		if hostile.lowReport && r.IntN(2) == 0 {
			hostile.lowFactor = 0.5 + 0.48*r.Float64()
		}
		if hostile.withholdSum {
			hostile.sumHalf, hostile.sumFrom = r.IntN(2), uint64(1+r.IntN(int(m.last)))
			if r.IntN(2) == 0 { // for one period: it comes minutes late
				_, end, _ := summary.PeriodBounds(m.cAB, hostile.sumFrom)
				hostile.sumUntil = end.Add(time.Duration(1+r.IntN(10)) * time.Minute)
			}
		}
	}
	pol := Policy{SettleFeeSat: 300, Grace: 2 * time.Second}
	var skew time.Duration // station B's clock, off the model's
	if r.IntN(2) == 0 {
		skew = time.Duration(r.IntN(31)-15) * time.Second
	}
	mkProc := func(name string, dirn int, d *keys.LocalDeriver, pays, paid *contract.Contract) (*mProc, error) {
		p := &mProc{m: m, name: name, dir: dirn, d: d, lag: map[[2]uint64]time.Time{}, used: map[uint64]uint64{}}
		now := m.clock.Now
		if name == "B" && skew != 0 {
			now = func() time.Time { return m.clock.Now().Add(skew) }
		}
		p.view = &mView{m: m, p: p, h: mHeaders{stall: -1}}
		p.wallet = &mWallet{d: d, deny: func() bool { return m.stepN < m.walletDown[p] },
			dead: func() bool { return p.dead == deadWallet && m.isDead(p) }}
		for i := 0; i < periods*keys.MaxNetTries+8; i++ { // a coin per try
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
	m.setupOutage(start, periods)
	if m.x.IntN(4) == 0 {
		// Both ways together stay within the two windows a station waits
		// before it closes alone (record).
		i := m.x.IntN(2)
		m.closeGap[i] = m.cw/2 + time.Duration(m.x.Int64N(int64(m.cw*3/4)))
		m.tracef("close notices of %s get through once in %s", []string{"A", "B"}[i], m.closeGap[i])
	}
	m.setupLate(start, periods)
	if m.seed%10 == 5 {
		if hostile == nil {
			hostile = &mHostile{}
		}
		hostile.flap = true
	}
	if hostile != nil {
		h := m.a
		if hostileB {
			h = m.b
		}
		h.hostile = hostile
		if hostile.lowReport { // the documents bill the payer's low report (the lower meter)
			for n := range m.floors[h.dir] {
				m.floors[h.dir][n] = uint64(float64(m.metered[h.dir][n]) * hostile.lowFactor)
			}
		}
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
	if m.r.Float64() < 0.1 {
		m.tail = 20 + m.r.IntN(60) // steps of reorgs and stalled tips after the final end
	}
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
		if m.denials && m.stepN >= m.walletDown[p] && m.x.Float64() < 0.05 {
			m.walletDown[p] = m.stepN + 1 + m.x.IntN(20)
			m.tracef("%s's wallet denies until step %d", p.name, m.walletDown[p])
		}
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
		// Header view: down, lagging (catching up a block a step at the
		// end) or stalled, for any length of time; or for one step or a
		// few, another block at the top two heights.
		if v.h.lag > 1 && m.stepN >= v.h.until {
			v.h.lag--
			v.h.until = m.stepN + 1
		}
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
				v.h.lag = uint32(1 + r.IntN(12))
			default:
				v.h.stall = int64(v.capTip())
			}
			m.tracef("%s headers %+v", p.name, v.h)
		}
		if m.stepN > v.blipTo && r.Float64() < 0.03 {
			v.blipTo = m.stepN + r.IntN(3)
			m.tracef("%s headers blip through step %d", p.name, v.blipTo)
		}
		if m.down[i] > 0 {
			m.down[i]--
		} else if r.Float64() < 0.05 {
			m.down[i] = 1 + r.IntN(maxStretch)
			m.tracef("lane from %s down for %d steps", p.name, m.down[i])
		}
	}
}

// calmNow: no lane, view, restart or crash faults this step.
func (m *model) calmNow() bool { return m.quiet || m.late }

// lateFaults: after the final end, a share of the seeds keeps stalling
// the stations' header tips for a while (no other fault).
func (m *model) lateFaults() {
	for _, p := range []*mProc{m.a, m.b} {
		v := p.view
		if v.h != (mHeaders{stall: -1}) && m.stepN >= v.h.until {
			v.h = mHeaders{stall: -1}
			m.tracef("%s headers back", p.name)
		}
		if v.h == (mHeaders{stall: -1}) && m.r.Float64() < 0.1 {
			v.h.until = m.stepN + 1 + m.r.IntN(15)
			v.h.stall = int64(v.capTip())
			m.tracef("%s headers %+v", p.name, v.h)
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
		p.view.blipTo = 0
		m.down[i] = 0
		m.stretch[p] = 0
		m.walletDown[p] = 0
	}
}

// hostileStep: what a hostile station sends on its own.
func (m *model) hostileStep(p *mProc) {
	h := p.hostile
	if h == nil || m.calmNow() || p.crashed {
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
	if h.flap {
		if now := m.clock.Now(); !now.Before(h.flapAt) {
			honest.pays.mu.Lock()
			next, _, _ := honest.pays.netNextLocked()
			cl, credit := honest.pays.snap.NetClose, honest.pays.snap.NetCreditPeer
			honest.pays.mu.Unlock()
			// Once it owes credit: the last period recorded there, while it
			// closes through a later one; then the later one again.
			switch {
			case next <= 2, cl == nil && credit == 0:
				h.flapTo = 0 // nothing yet
			case m.z.IntN(8) == 0:
				h.flapTo = next - 1 + uint64(m.z.IntN(3)) //nolint:gosec // 0..2
			case cl == nil:
				h.flapTo = next + 1
			case cl.Period >= next:
				h.flapTo = next - 1
			default:
				h.flapTo = next
			}
			h.flapTo = min(h.flapTo, m.last)
			h.flapAt = now.Add(time.Duration(m.z.Int64N(int64(2 * m.cw))))
			if h.flapTo == 0 {
				h.flapAt = now
			}
			if h.flapTo > 0 {
				m.tracef("hostile %s: its close notices name period %d", p.name, h.flapTo)
			}
		}
		if h.flapTo > 0 {
			b, _ := (&channel.Close{Reason: "hostile", FinalPeriod: h.flapTo}).Encode()
			modelDeliver(honest.paid, channel.TypeClose, b)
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
	drain := 0
	for {
		m.stepN++
		if m.stepN > 5000 {
			return m.fail("no end")
		}
		now := m.clock.Now()
		m.late = false
		late := false
		if !m.quiet && !now.Before(m.finalEnd()) {
			if m.tail > 0 {
				if !m.lateOn {
					m.lateOn = true
					m.calm()
					m.tracef("late faults for %d steps: reorgs and stalled tips", m.tail)
				}
				m.tail--
				late, m.late = true, true
			} else {
				m.quiet = true
				m.calm()
				m.tracef("quiet from here")
			}
		}
		switch {
		case late:
			m.clock.Set(now.Add(time.Duration(5+r.IntN(16)) * time.Second))
			m.lateFaults()
			if r.Float64() < 0.05 {
				if err := m.reorg(); err != nil {
					return err
				}
			}
		case m.quiet:
			if !m.out() {
				drain++ // a drain needs the lane
			}
			m.clock.Set(now.Add(5 * time.Second))
		default:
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
		if !m.over && !m.outTo.IsZero() && !m.clock.Now().Before(m.outTo) {
			m.over = true // both connect again
			for _, p := range []*mProc{m.a, m.b} {
				p.pays.mu.Lock()
				p.pays.attaches++
				if cl := p.pays.snap.NetClose; cl != nil && p.pays.snap.Closed {
					m.through = max(m.through, cl.Period)
				}
				p.pays.mu.Unlock()
				p.paid.mu.Lock()
				p.paid.attaches++
				p.paid.mu.Unlock()
			}
		}
		m.unpark()
		m.top = max(m.top, m.truth.Height())
		for id := range m.txs {
			if m.truth.TxStatus(id).Height > 0 {
				m.ever[id] = true
			}
		}
		for _, p := range []*mProc{m.a, m.b} {
			m.kill(p)
			at, asks := m.asks[p]
			asks = asks && !m.clock.Now().Before(at)
			chance := 0.006
			if m.outage() {
				chance = 0 // a close of its own, drawn (setupOutage)
			}
			if p.closeAsked || (r.Float64() > chance && !asks) {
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
			if !m.calmNow() && r.Float64() < 0.03 {
				m.tracef("%s restarts", p.name)
				if err := p.restart(); err != nil {
					return m.fail("%v", err)
				}
			}
			if !m.calmNow() && r.Float64() < 0.04 {
				p.crashAt = 1 + r.IntN(3)
			}
			m.hostileStep(p)
			m.deliver()
			p.sends = map[string]int{}
			m.dropRefused(p)
			gave := p.gaveUp()
			if err := p.sv().Step(m.ctx); err != nil {
				return m.fail("%s step: %v", p.name, err)
			}
			if p.hostile == nil && m.isDead(p) && !p.crashed && p.gaveUp() > gave {
				return m.fail("%s gave a payment up with its service %d down", p.name, p.dead)
			}
			if err := m.bounded(p); err != nil {
				return err
			}
			p.sends = nil
			p.crashAt = 0
			p.stepped = !p.crashed
			if !p.crashed && !p.view.f.saveFail {
				for _, x := range p.handed {
					if m.viewRefuses(p, x.root, x.height) {
						continue // refused (a blip) in this very step, and dropped
					}
					x.step = m.stepN
					k := [2]uint64{uint64(p.peer.dir), x.period}
					if len(m.proofs[k]) < 64 {
						m.proofs[k] = append(m.proofs[k], x)
					}
				}
				p.handed = nil
			}
			m.observe(p, !p.crashed && !p.view.f.saveFail)
			if p.crashed {
				if err := p.restart(); err != nil {
					return m.fail("%v", err)
				}
			}
		}
		if err := m.safety(); err != nil {
			return err
		}
		if m.quiet && !m.out() && (drain > 400 || (m.pastBounds() && m.settled())) {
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

// observe notes, after p stepped, the truth's best tip when a period's deadline
// base is on p's state file for the first time (saved), and again when p
// holds a period awaiting payment after holding it paid (a reorg restarts
// the deadline). The invariants count deadlines from these, not from the
// bases p keeps; both are at or above p's own (its headers are never ahead
// of the truth).
func (m *model) observe(p *mProc, saved bool) {
	p.pays.mu.Lock()
	base := uint64(0)
	if b := p.pays.snap.NetBase; b != nil {
		base = b.Period
	}
	final := p.pays.finalPeriodLocked()
	states := map[uint64]string{}
	for n, r := range p.pays.snap.Net {
		states[n] = r.State
	}
	p.pays.mu.Unlock()
	// Every period that has ended by p's clock gets its deadline base at
	// the first saved step p read a header tip in, whatever p keeps; a
	// shortfall too, from the first such step that sees it.
	var tips []uint64
	if p.view.seen && p.view.tipStep == m.stepN && saved {
		nm := m.meter(p, m.halfOf(p.paid))
		_, on := m.shortTip[p]
		switch {
		case nm == nil || enforce.Funded(enforce.Inputs{BestSat: satAdd(nm.Billed, satMul(nm.Own, m.cAB.Settlement.ReconciliationToleranceBp)/10_000), OwedSat: nm.Own}):
			delete(m.shortTip, p)
		case !on:
			m.shortTip[p] = m.top
		}
	}
	if p.view.seen && p.view.tipStep == m.stepN {
		for n := base + 1; n <= final; n++ {
			if _, end, err := summary.PeriodBounds(m.cAB, n); err != nil || p.paid.now().Before(end) {
				break
			}
			tips = append(tips, n)
		}
	}
	if m.endTip[p] == nil {
		m.endTip[p] = map[uint64]uint32{}
	}
	if m.lastSt[p] == nil {
		m.lastSt[p] = map[uint64]string{}
	}
	et, ls, h := m.endTip[p], m.lastSt[p], m.top // the best tip so far: p read its tip before any reorg since
	for _, n := range tips {
		if _, ok := et[n]; !ok && saved {
			et[n] = h
		}
	}
	for n, st := range states {
		if st == netAwait && (ls[n] == netMined || ls[n] == netSettled) {
			et[n] = h
		}
		ls[n] = st
	}
}

// settled: every period on both stations is final, and no transaction that
// ends an earlier try, and no credit return, is on its way.
func (m *model) settled() bool {
	for _, p := range []*mProc{m.a, m.b} {
		p.pays.mu.Lock()
		n := len(p.pays.snap.Net)
		for _, l := range p.pays.snap.NetLate {
			if l.End != "" {
				n++
			}
		}
		for _, r := range p.pays.snap.NetReturns {
			if !r.Announced {
				n++ // a credit return on its way
			}
		}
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
	if s[channel.TypeNetSettlement] > netSendsPerStep || s[channel.TypeClose] > 1 || s[channel.TypeNetAck]+s[channel.TypeNetRefused] > maxNetInbox+2*netSendsPerStep {
		return m.fail("%s sent %v in one step", p.name, s)
	}
	p.pays.mu.Lock()
	nNet, nDone, nTips := len(p.pays.snap.Net), len(p.pays.snap.NetDone), len(p.pays.snap.NetTips)
	nSettled := len(p.pays.snap.NetSettled)
	nUnacked := p.pays.netUnackedLocked()
	nLate, nCredited := len(p.pays.snap.NetLate), len(p.pays.snap.NetCredited)
	perTry := map[[2]uint64]int{}
	for _, c := range append(append([]netCredit(nil), p.pays.snap.NetCredited...), p.pays.snap.NetCreditTaken...) {
		if c.Try > 0 {
			perTry[[2]uint64{c.Period, uint64(c.Try)}]++
		}
	}
	twice := 0
	for _, n := range perTry {
		twice = max(twice, n)
	}
	maxVers := 0
	for _, r := range p.pays.snap.Net {
		maxVers = max(maxVers, len(r.Vers))
	}
	p.pays.mu.Unlock()
	p.paid.mu.Lock()
	nIn := len(p.paid.snap.NetInbox)
	p.paid.mu.Unlock()
	if nLate > maxNetLate || nCredited > (nNet+nDone+nSettled)*(keys.MaxNetTries-1) || twice > 2 {
		return m.fail("%s state grows: late %d credited %d (a try credited %d times)", p.name, nLate, nCredited, twice)
	}
	if nNet > int(m.last)+2 || nDone > maxNetDone+min(nUnacked, maxNetOpen) || nTips > int(m.last)+2 || maxVers > keys.MaxNetTries*(1+netMaxBumps) || nIn > maxNetInbox {
		return m.fail("%s state grows: net %d done %d tips %d vers %d inbox %d", p.name, nNet, nDone, nTips, maxVers, nIn)
	}
	return nil
}

// outKey is the key output 0 of x pays, in hex ("" when it does not
// parse), read once a transaction.
func (m *model) outKey(x mTx) string {
	if k, ok := m.outKeys[string(x.raw)]; ok {
		return k
	}
	if m.outKeys == nil {
		m.outKeys = map[string]string{}
	}
	k := ""
	if tx, err := transaction.NewTransactionFromBytes(x.raw); err == nil && len(tx.Outputs) > 0 && tx.Outputs[0].LockingScript != nil {
		if pk, _, err := settle.DecodeTokenLock(*tx.Outputs[0].LockingScript); err == nil {
			k = keys.PubKeyHex(pk)
		}
	}
	m.outKeys[string(x.raw)] = k
	return k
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
		// More than one mined is a re-pay whose earlier try mined late:
		// each must be a try of its own (its own key), the excess credit.
		keysSeen := map[string]bool{}
		for _, x := range xs {
			k0 := m.outKey(x)
			if keysSeen[k0] {
				return m.fail("DOUBLE PAYMENT: period %d direction %d: %d transactions of one try mined", k[1], k[0], len(xs))
			}
			keysSeen[k0] = true
		}
		payer := m.a
		if k[0] == 1 {
			payer = m.b
		}
		if payer.hostile != nil {
			continue
		}
		if r := recOf(payer, k[1]); r != nil && r.State != netUnsettled {
			for _, x := range xs {
				if x.sat != r.out0() {
					return m.fail("period %d direction %d: mined %d sat, the document says %d less %d credit", k[1], k[0], x.sat, r.Sat, r.Used)
				}
			}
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
		if err := m.creditOnce(p); err != nil {
			return err
		}
	}
	return nil
}

// gaveUp is how many periods p has given up, of those it holds.
func (p *mProc) gaveUp() int {
	p.pays.mu.Lock()
	defer p.pays.mu.Unlock()
	n := 0
	for _, r := range append(p.pays.netRecsLocked(), derefRecs(p.pays.snap.NetDone)...) {
		if r.State == netUnsettled {
			n++
		}
	}
	return n
}

func derefRecs(rs []*netRec) []netRec {
	out := make([]netRec, 0, len(rs))
	for _, r := range rs {
		out = append(out, *r)
	}
	return out
}

// creditOnce: what honest station p returned, announced or not, with what
// the peer's payments used, is no more than the credit it counted.
func (m *model) creditOnce(p *mProc) error {
	p.pays.mu.Lock()
	defer p.pays.mu.Unlock()
	for _, r := range append(p.pays.netRecsLocked(), derefRecs(p.pays.snap.NetDone)...) {
		if !r.Self {
			p.used[r.Period] = r.Used
		}
	}
	var used, returned uint64
	for _, n := range p.used {
		used += n
	}
	for _, r := range p.pays.snap.NetReturns {
		returned += r.Sat
	}
	if total := p.pays.snap.NetCreditTotal; used+returned > total {
		return m.fail("CREDIT TWICE: %s returned %d sat, and the peer used %d, of %d counted", p.name, returned, used, total)
	}
	return nil
}

// payeeSafe checks honest station p as the payee of its peer.
func (m *model) payeeSafe(p *mProc) error {
	dir := p.peer.dir
	half := m.halfOf(p.paid)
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
	base := uint64(0)
	if b := p.pays.snap.NetBase; b != nil {
		base = b.Period
	}
	p.pays.mu.Unlock()
	_, finalEnd, _ := summary.PeriodBounds(m.cAB, max(final, 1))
	if funded && p.stepped && final > 0 && !p.paid.now().Before(finalEnd) { // its own clock
		return m.fail("%s's gate is funded after its final period %d ended", p.name, final)
	}
	// Paid only by a transaction the truth mined that pays this period's
	// key of this station at least the document's amount.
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
		if why := m.paysPeriod(p, *id, dir, r); why != "" {
			return m.fail("%s holds period %d paid by %s, which %s", p.name, r.Period, short(r.Txid), why)
		}
	}
	if !tipOK {
		return nil
	}
	recAt := map[uint64]netRec{}
	for _, r := range recs {
		recAt[r.Period] = r
	}
	// Not funded while a period is unproven past its stale deadline, its
	// base the truth's tip when the station first held one (recorded and
	// awaiting, or not recorded at all).
	for n := base + 1; n <= final; n++ {
		if _, end, _ := summary.PeriodBounds(m.cAB, n); p.paid.now().Before(end) {
			break
		}
		if r, ok := recAt[n]; ok && (r.Self || r.State != netAwait) {
			continue
		}
		e, ok := m.endTip[p][n]
		if ok && funded && uint64(tip) >= uint64(e)+m.sb {
			return m.fail("%s's gate is funded with period %d unproven past its deadline (truth base %d, tip %d)", p.name, n, e, tip)
		}
	}
	// Not funded while what the documents bill falls short of its own meter
	// beyond tolerance, past the lapse distance of the short period.
	if nm := m.meter(p, half); nm != nil && funded {
		in := enforce.Inputs{BestSat: satAdd(nm.Billed, satMul(nm.Own, m.cAB.Settlement.ReconciliationToleranceBp)/10_000), OwedSat: nm.Own}
		if e, ok := m.shortTip[p]; !enforce.Funded(in) && ok && uint64(tip) >= uint64(e)+m.sb*(1+m.sw) {
			return m.fail("%s's gate is funded with period %d billed %d sat of %d metered", p.name, nm.Period, nm.Billed, nm.Own)
		}
	}
	p.paid.mu.Lock()
	lapsed := p.paid.snap.NetLapse && st.State != enforce.StateClosed
	short := p.paid.snap.NetShort != nil && st.State != enforce.StateClosed
	p.paid.mu.Unlock()
	if short && p.peer.hostile == nil {
		return m.fail("%s holds an honest peer's documents short of its own meter", p.name)
	}
	justified := false
	for _, r := range recs {
		h, ok := tips[r.Period]
		if r.Self || r.State != netAwait || !ok {
			continue
		}
		if lapsed && uint64(tip) >= uint64(h)+m.sb*(1+m.sw) && !m.onTime(p, dir, r.Period, tip, p.view.tipStep) {
			justified = true
		}
	}
	// An ended period not recorded past its lapse distance (its meter is
	// closed through it): lapsed, whatever keeps it unrecorded (fail
	// closed); and such a period justifies a lapse.
	ended := final > 0 && !p.paid.now().Before(finalEnd)
	for n := base + 1; n <= final; n++ {
		if _, end, _ := summary.PeriodBounds(m.cAB, n); p.paid.now().Before(end) {
			break
		}
		if _, ok := recAt[n]; ok {
			continue
		}
		if h, ok := tips[n]; ok && uint64(tip) >= uint64(h)+m.sb*(1+m.sw) {
			justified = true
		}
		e, ok := m.endTip[p][n]
		if ok && p.stepped && !ended && p.view.tipStep == m.stepN && uint64(tip) >= uint64(e)+m.sb*(1+m.sw) && !lapsed {
			return m.fail("%s does not lapse with period %d unrecorded past its lapse distance (truth base %d, tip %d)", p.name, n, e, tip)
		}
	}
	// With no tip read this step the station keeps the input it set at its
	// last tip (a period recorded since may no longer show why).
	if lapsed && p.peer.hostile == nil && !justified && p.view.tipStep == m.stepN {
		return m.fail("%s lapses its peer, holding a proof of every overdue period that checks", p.name)
	}
	return nil
}

// mTry names a key of a half's payee: try t of a period.
type mTry struct {
	p      *mProc
	period uint64
	try    int
}

// tryKey is p's key of try t of a period it is paid for, in hex. An identity
// never changes in a run, and the checks ask for the same keys at every step,
// so each is derived once.
func (m *model) tryKey(p *mProc, period uint64, t int) (string, error) {
	k := mTry{p, period, t}
	if key, ok := m.tryKeys[k]; ok {
		return key, nil
	}
	key, err := keys.PayeeNetTryKey(p.paid.cfg.Deriver, p.paid.peer, p.paid.ch, period, t)
	if err != nil {
		return "", err
	}
	if m.tryKeys == nil {
		m.tryKeys = map[mTry]string{}
	}
	m.tryKeys[k] = keys.PubKeyHex(key)
	return m.tryKeys[k], nil
}

// paysPeriod is why transaction id does not pay period r of the payee p
// (direction dir) at least r's amount to p's key of the period, or "".
func (m *model) paysPeriod(p *mProc, id chainhash.Hash, dir int, r netRec) string {
	x, ok := m.txs[id]
	if !ok {
		return "the model never saw"
	}
	tx, err := transaction.NewTransactionFromBytes(x.raw)
	if err != nil || len(tx.Outputs) == 0 || tx.Outputs[0].LockingScript == nil {
		return "does not parse"
	}
	got := m.outKey(x)
	if got == "" {
		return "output 0 is not a token"
	}
	ofPeriod := false
	for t := 1; t <= keys.MaxNetTries; t++ {
		key, err := m.tryKey(p, r.Period, t)
		if err != nil {
			return err.Error()
		}
		ofPeriod = ofPeriod || got == key
	}
	switch {
	case x.dir != dir:
		return "pays the other way"
	case !ofPeriod:
		return fmt.Sprintf("pays another key (it is period %d's)", x.period)
	case tx.Outputs[0].Satoshis < r.out0():
		return fmt.Sprintf("pays %d sat, the document says %d less %d credit", tx.Outputs[0].Satoshis, r.Sat, r.Used)
	}
	return ""
}

// onTime reports whether the payee p held on file, by the step its gate
// input was last set at (with header tip tip), a proof of period n
// (direction dir) still mined on the truth at its height, in a block its
// own headers hold (a blip or an outage of its header view makes it no
// proof there): it checks the inbox before it sets the gate input.
func (m *model) onTime(p *mProc, dir int, n uint64, tip uint32, step int) bool {
	for _, x := range m.proofs[[2]uint64{uint64(dir), n}] {
		if x.step > step || x.height > tip {
			continue
		}
		ok, err := m.truth.Tracker().IsValidRootForHeight(m.ctx, &x.root, x.height)
		if err != nil || !ok {
			continue
		}
		if ok, err := p.view.IsValidRootForHeight(m.ctx, &x.root, x.height); err == nil && ok {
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
	var pos, off int64
	for i := range la {
		a, b := la[i], lb[i]
		if a.Period != b.Period || a.Doc != b.Doc {
			return m.fail("period %d/%d: documents differ", a.Period, b.Period)
		}
		off += a.WrittenOff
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
		for _, x := range xs {
			if x.period > fa {
				return m.fail("a payment for period %d past the final %d", x.period, fa)
			}
			if x.dir == 0 {
				paid += int64(x.sat) //nolint:gosec // lab amounts
			} else {
				paid -= int64(x.sat) //nolint:gosec // lab amounts
			}
		}
	}
	// What was paid above the position is credit still open: A's at B
	// (B holds it) less B's at A, credit below dust written off at the
	// close included; the final period's change below the minimum is
	// written off (in the frame of the position).
	credit := func(p *mProc) int64 {
		p.pays.mu.Lock()
		defer p.pays.mu.Unlock()
		return int64(p.pays.snap.NetCreditPeer + p.pays.snap.NetWrittenOffPeer) //nolint:gosec // lab amounts
	}
	open := credit(m.b) - credit(m.a)
	// Credit returned on chain after the final period goes back to its
	// payer: B's returns to A take from what A paid, A's to B from B's.
	returned := func(p *mProc) int64 {
		p.pays.mu.Lock()
		defer p.pays.mu.Unlock()
		return int64(p.pays.snap.NetReturnedSat) //nolint:gosec // lab amounts
	}
	paid -= returned(m.b) - returned(m.a)
	// Both ledgers of the credit agree: what one counts open at the peer
	// the peer counts open for it, and so with what was returned.
	for _, pq := range [][2]*mProc{{m.a, m.b}, {m.b, m.a}} {
		o, h := pq[0].pays, pq[1].pays
		o.mu.Lock()
		own, got := o.snap.NetCreditOwn, o.snap.NetCreditReturned
		o.mu.Unlock()
		h.mu.Lock()
		peer, ret := h.snap.NetCreditPeer, h.snap.NetReturnedSat
		h.mu.Unlock()
		if own != peer || got != ret {
			return m.fail("%s counts %d sat open at %s (%d returned), %s counts %d open (%d returned)", pq[0].name, own, pq[1].name, got, pq[1].name, peer, ret)
		}
	}
	want := int64(m.floors[0][fa]) - int64(m.floors[1][fa]) //nolint:gosec // lab amounts
	if m.v4 {
		// Version 4: no re-pay and no credit, and the final period's
		// change below the minimum is carried, not written off: what was
		// paid is the position paid through.
		m.a.pays.mu.Lock()
		var paidPos int64
		if b := m.a.pays.snap.NetBase; b != nil {
			paidPos = b.PaidPos
		}
		m.a.pays.mu.Unlock()
		if pos != want || off != 0 || open != 0 || paid != paidPos {
			return m.fail("version 4: position %d, mined %d, paid through %d, reconciled %d, written off %d, credit open %d through period %d", pos, paid, paidPos, want, off, open, fa)
		}
		return nil
	}
	if pos != want || paid != want-off+open {
		return m.fail("position %d, mined %d (less returns), reconciled %d, written off %d, credit open %d through period %d", pos, paid, want, off, open, fa)
	}
	if subs != 0 || msgs != 0 {
		return m.fail("still busy at the end: %d submits, %d messages", subs, msgs)
	}
	m.tracef("ok: through %d, paid %d", fa, paid)
	return nil
}
