package station

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/lane"
	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/settle"
)

// State file bounds (not frozen). The file is checked against
// MaxStateBytes before it is read, and parsed under stateLimits before it is
// decoded.
//
// StateVersion names the form of everything the file holds, the settlement
// transactions among them: version 2 holds settlements whose output 0 is
// the commitment token. A file of another version is refused at load.
const (
	StateVersion  = 2
	MaxStateBytes = 256 << 20
	maxEvents     = 512
	maxResults    = 32
	// maxCloseAgain bounds how often a payer signs its close again over a
	// later period after close_not_final: a payee that keeps
	// refusing gets no more closes, and the deposit comes back by the
	// refund.
	maxCloseAgain = 16
	// maxCreditRebuilds bounds how often a refused credit refund is built
	// again (past it the credit is recorded as owed, for the owed return),
	// and how many wallet coins one credit's owed returns ask for (past it
	// the credit stays owed, an audit finding, until an operator acts).
	maxCreditRebuilds = 4
	// maxReturnWaitBlocks bounds how many blocks a payer holds a
	// CREDIT_RETURNED its chain does not prove yet when it holds no
	// commitment for it (the payee sends it again on the next connection),
	// and how many blocks after it went to the chain a payee's owed return
	// not yet mined defers the next leg's CHANNEL_OPEN and an operator's
	// write-off (OwedReturn.Lapsed).
	maxReturnWaitBlocks = 144
	// owedBumpBlocks is how many blocks after it went to the chain an owed
	// return not yet mined is bumped, once, by a child spending its change
	// (OwedReturn.Bump).
	owedBumpBlocks = 6
	// maxCreditWaitSteps bounds how many steps the close's credit refund
	// waits for a token that cannot be read; past it the close is
	// announced and that credit is recorded as owed, for the owed return.
	maxCreditWaitSteps = 60
	maxSigned          = 256
)

var stateLimits = canon.Limits{MaxBytes: MaxStateBytes, MaxDepth: 16, MaxMembers: 1 << 24}

// ErrState refuses a state file: too large, malformed, of another version,
// role or channel, or one whose journal does not replay.
var ErrState = errors.New("station: invalid state file")

// ErrRetry is a restore that needed the chain, which did not confirm what
// the journal recorded (unreachable, or not yet caught up): the state file
// is not known to be bad; keep it and retry.
var ErrRetry = errors.New("station: restore needs the chain; retry later")

// The persistence model. The core packages (channel, meter, reconcile) keep
// their state in memory and export none of it, by design (their persistence
// is an operations seam). A station therefore journals
// every mutating call it makes on them, with the inputs that call needs, and
// on restart replays the journal into fresh objects in the same order: the
// cores are deterministic in their inputs (the clock, the chain tip and the
// chain's SPV answers are journalled with the calls that read them, so a
// restart needs no chain; an older entry without recorded answers
// re-verifies against the chain, and failing that the restore is retryable,
// ErrRetry, never ErrState). Everything the station itself owns (lane
// counters, the replay window, the gate, pending messages, trigger seeds,
// settlement records) is plain data in the snapshot. The whole file is
// rewritten atomically (temporary file, fsync, rename) after every step and
// every handled message; an accepted commitment is answered only once the
// file holding it is written. The evidence collector (collect.go) bounds
// the journal: it folds what the collected periods built into a signed
// checkpoint and drops them. Replication and HA are the operations seam.

// op is one journalled core call.
type op struct {
	K   string          `json:"k"`
	At  string          `json:"at,omitempty"`
	H   uint32          `json:"h,omitempty"`
	N   uint64          `json:"n,omitempty"`
	Leg uint32          `json:"leg,omitempty"`
	Cum uint64          `json:"cum,omitempty"`
	S   *sumRef         `json:"s,omitempty"`
	A   json.RawMessage `json:"a,omitempty"`
	B   json.RawMessage `json:"b,omitempty"`
	X   string          `json:"x,omitempty"`
	// Y: opLegSettled, the credit refund's Atomic BEEF (hex); opCreditReturned,
	// the owed return's.
	Y    string      `json:"y,omitempty"`
	Open *openRec    `json:"open,omitempty"`
	Read *readingRec `json:"read,omitempty"`
	// Adj and Marks are what an opMeterClose applied first: volume taken
	// back per key and period, and the payee's off marks applied (payer,
	// AwaitPayeeOff).
	Adj   []adjRec  `json:"adj,omitempty"`
	Marks []markRec `json:"marks,omitempty"`
	// P is what the chain answered while a funding or settlement proof was
	// SPV-verified live (opFunded, opMarkFunded, opLegSettled): restore
	// replays the check against these answers, not the chain, so a station
	// restarts during a chain or header-source outage. An entry without P
	// (an older journal, or an answer too large to record) replays against
	// the live chain.
	P *proofRec `json:"p,omitempty"`
}

// maxProofRoots bounds the roots one journalled SPV check records (and a
// state file may carry for one entry).
const maxProofRoots = 64

// proofRec is the chain's answers to one SPV check: the tip it reported and
// every (height, merkle root) it confirmed.
type proofRec struct {
	Tip   uint32    `json:"tip"`
	Roots []rootRec `json:"roots"`
}

type rootRec struct {
	H    uint32 `json:"h"`
	Root string `json:"root"`
}

// recTracker passes SPV lookups to the live chain and records what it
// confirmed.
type recTracker struct {
	t        chaintracker.ChainTracker
	rec      proofRec
	overflow bool
}

func (r *recTracker) IsValidRootForHeight(ctx context.Context, root *chainhash.Hash, h uint32) (bool, error) {
	ok, err := r.t.IsValidRootForHeight(ctx, root, h)
	if err == nil && ok && root != nil {
		if len(r.rec.Roots) >= maxProofRoots {
			r.overflow = true
		} else {
			r.rec.Roots = append(r.rec.Roots, rootRec{H: h, Root: root.String()})
		}
	}
	return ok, err
}

// ProveDepth passes a depth proof to the live chain when it can give one
// (settle.DepthProver). Nothing is recorded: a replay takes the recorded
// roots and tip, as it does for a chain that cannot.
func (r *recTracker) ProveDepth(ctx context.Context, height, depth uint32, root chainhash.Hash) error {
	if p, ok := r.t.(settle.DepthProver); ok {
		return p.ProveDepth(ctx, height, depth, root)
	}
	return nil
}

func (r *recTracker) CurrentHeight(ctx context.Context) (uint32, error) {
	h, err := r.t.CurrentHeight(ctx)
	if err == nil && h > r.rec.Tip {
		r.rec.Tip = h
	}
	return h, err
}

// proof is the record to journal (nil when it overflowed: that entry then
// replays live).
func (r *recTracker) proof() *proofRec {
	if r.overflow {
		return nil
	}
	p := r.rec
	return &p
}

// playTracker answers from a proofRec: only the recorded roots are valid,
// and the tip is the recorded tip.
type playTracker struct {
	tip   uint32
	roots map[rootRec]bool
}

func (p *proofRec) tracker() (*playTracker, error) {
	if len(p.Roots) > maxProofRoots {
		return nil, fmt.Errorf("%w: %d recorded roots", ErrState, len(p.Roots))
	}
	t := &playTracker{tip: p.Tip, roots: make(map[rootRec]bool, len(p.Roots))}
	for _, r := range p.Roots {
		h, err := chainhash.NewHashFromHex(r.Root)
		if err != nil || len(r.Root) != 64 {
			return nil, fmt.Errorf("%w: recorded root %.64q", ErrState, r.Root)
		}
		t.roots[rootRec{H: r.H, Root: h.String()}] = true
	}
	return t, nil
}

func (t *playTracker) IsValidRootForHeight(_ context.Context, root *chainhash.Hash, h uint32) (bool, error) {
	return root != nil && t.roots[rootRec{H: h, Root: root.String()}], nil
}

func (t *playTracker) CurrentHeight(context.Context) (uint32, error) { return t.tip, nil }

// Journal kinds.
const (
	opOpen        = "open"      // payer OpenLeg
	opReopen      = "reopen"    // payer ReopenLeg
	opOpenAck     = "open_ack"  // payer HandleOpenAck
	opMarkFunded  = "funded"    // payer MarkFunded
	opCommit      = "commit"    // payer Commit
	opCloseCommit = "close"     // payer Close
	opLegSettled  = "settled"   // payer LegSettled
	opLegLeft     = "left"      // payer LeaveLeg
	opAckOpen     = "ack_open"  // payee AckOpen
	opFunded      = "p_funded"  // payee Funded
	opAccept      = "accept"    // payee Accept (accepted only)
	opFreeze      = "freeze"    // payee Freeze
	opSettleLeg   = "settle"    // payee SettleLeg
	opComplete    = "complete"  // payee CompleteBest
	opInstall     = "install"   // verify-only payee InstallLeg
	opIngest      = "ingest"    // meter Ingest
	opMeterClose  = "m_close"   // meter Close
	opReconcile   = "reconcile" // reconciler Reconcile
	// The re-anchor (docs/protocol.md "Cooperative re-anchor").
	opReProp         = "re_prop"         // payer ProposeReanchor
	opReSigned       = "re_signed"       // payer HandleReanchorSigned
	opReRelease      = "re_release"      // payer ReleaseReanchor
	opReAbandon      = "re_abandon"      // payer AbandonReanchor
	opPReSign        = "p_re_sign"       // payee SignReanchor
	opPReComplete    = "p_re_complete"   // payee CompleteReanchor
	opPReAbandon     = "p_re_abandon"    // payee AbandonReanchor
	opRebaseOver     = "rebase_over"     // payee RebaseOver: the same, over legs ended empty after it
	opRebase         = "rebase"          // payee Rebase: a leg settled on chain by its re-anchor
	opCreditReturned = "credit_returned" // payer CreditReturned: owed credit returned later
	opTookBack       = "took_back"       // payer TookBack: a settlement named on a leg its own refund ended
	opResolved       = "resolved"        // payer ResolveLeg: a leg ended with seq 0 that its own refund took
)

// Re-anchor states of a station's record (reanchorRec.State).
const (
	reProposed = "proposed" // payer: REANCHOR_PROPOSE sent
	reSigned   = "signed"   // payer: settlement completed and held, CHANNEL_OPEN sent; payee: its signature is out
	reReleased = "released" // payer: REANCHOR_COMPLETE sent, commitments run on the new leg
)

// reanchorRec is a station's record of the re-anchor under way: at most one
// per channel. The payer keeps it until the settlement is verified on chain
// or the re-anchor is given up; the payee until it has completed the
// settlement or given it up.
type reanchorRec struct {
	Leg   uint32 `json:"leg"` // the leg being settled
	Seq   uint32 `json:"seq"`
	Cum   uint64 `json:"cum,omitempty"`
	State string `json:"state"`
	At    string `json:"at"` // when it started: the wait is counted from here
	// Txid is the completed settlement's (payer, from reSigned on).
	Txid string `json:"txid,omitempty"`
	// Body is the message to send again: the payer's REANCHOR_PROPOSE, then
	// its REANCHOR_COMPLETE; the payee's REANCHOR_SIGNED.
	Body json.RawMessage `json:"body,omitempty"`
	// Broadcast: payer, the chain took the completed settlement from this
	// side. REANCHOR_COMPLETE leaves only after that.
	Broadcast bool `json:"broadcast,omitempty"`
}

// reWatch is a payee's record of a re-anchor settlement it completed, or
// that the payer broadcast and this side took as a leg's settlement (Next
// 0), and that is not yet on chain to the confirmation depth. Until it is, the leg
// it made rests on a transaction the payer's refund of the old leg can
// still replace from that leg's refund lock time.
type reWatch struct {
	Leg      uint32 `json:"leg"`       // the leg settled
	Next     uint32 `json:"next"`      // the leg its output 1 carries (0: none here)
	Txid     string `json:"txid"`      // the settlement
	Raw      string `json:"raw"`       // sent again until it is mined
	LockTime uint32 `json:"lock_time"` // the settled leg's refund lock time
	// Held: the settlement was still not on chain to depth when the old
	// leg's refund window opened; nothing is counted on Next until it is.
	Held bool `json:"held,omitempty"`
}

// sumRef is a channel.Summary as journalled.
type sumRef struct {
	Hash  string `json:"hash"`
	Root  string `json:"root"`
	Floor uint64 `json:"floor"`
}

func refOf(s channel.Summary) *sumRef {
	return &sumRef{Hash: hex.EncodeToString(s.Hash[:]), Root: hex.EncodeToString(s.UsageRoot[:]), Floor: s.FloorSat}
}

func (r *sumRef) summary() (channel.Summary, error) {
	var s channel.Summary
	if r == nil {
		return s, fmt.Errorf("%w: missing summary", ErrState)
	}
	h, err := canon.DecodeHex(r.Hash, 32)
	if err != nil {
		return s, fmt.Errorf("%w: %v", ErrState, err)
	}
	u, err := canon.DecodeHex(r.Root, 32)
	if err != nil {
		return s, fmt.Errorf("%w: %v", ErrState, err)
	}
	copy(s.Hash[:], h)
	copy(s.UsageRoot[:], u)
	s.FloorSat = r.Floor
	return s, nil
}

type inputRec struct {
	Tx    string `json:"tx"`
	Vout  uint32 `json:"vout"`
	KeyID string `json:"key_id"`
}

type openRec struct {
	Deposit    uint64     `json:"deposit"`
	SettleFee  uint64     `json:"settle_fee"`
	RefundFee  uint64     `json:"refund_fee"`
	FundingFee uint64     `json:"funding_fee"`
	LockTime   uint32     `json:"lock_time"`
	Inputs     []inputRec `json:"inputs"`
	Change     string     `json:"change,omitempty"`
	// FundingLock is a replacement's funding nLockTime.
	FundingLock uint32 `json:"funding_lock,omitempty"`
}

func openRecOf(o channel.OpenParams) *openRec {
	r := &openRec{Deposit: o.DepositSat, SettleFee: o.SettleFeeSat, RefundFee: o.RefundFeeSat, FundingFee: o.FundingFeeSat, LockTime: o.RefundLockTime, FundingLock: o.FundingLockTime}
	for _, in := range o.Inputs {
		r.Inputs = append(r.Inputs, inputRec{Tx: hex.EncodeToString(in.Tx.Bytes()), Vout: in.Vout, KeyID: in.KeyID})
	}
	if o.ChangeLock != nil {
		r.Change = hex.EncodeToString(*o.ChangeLock)
	}
	return r
}

func (r *openRec) params() (channel.OpenParams, error) {
	o := channel.OpenParams{DepositSat: r.Deposit, SettleFeeSat: r.SettleFee, RefundFeeSat: r.RefundFee, FundingFeeSat: r.FundingFee, RefundLockTime: r.LockTime, FundingLockTime: r.FundingLock}
	if len(r.Inputs) > settle.MaxWalletInputs {
		return o, fmt.Errorf("%w: %d inputs", ErrState, len(r.Inputs))
	}
	for _, in := range r.Inputs {
		raw, err := canon.DecodeHex(in.Tx, -1)
		if err != nil {
			return o, fmt.Errorf("%w: %v", ErrState, err)
		}
		tx, err := transaction.NewTransactionFromBytes(raw)
		if err != nil {
			return o, fmt.Errorf("%w: %v", ErrState, err)
		}
		// Lab wallet coins are keyed to counterparty anyone (LabWallet).
		o.Inputs = append(o.Inputs, settle.WalletInput{Tx: tx, Vout: in.Vout, KeyID: in.KeyID, Counterparty: keys.Anyone()})
	}
	if r.Change != "" {
		b, err := canon.DecodeHex(r.Change, -1)
		if err != nil {
			return o, fmt.Errorf("%w: %v", ErrState, err)
		}
		s := script.Script(b)
		o.ChangeLock = &s
	}
	return o, nil
}

// adjRec is volume a payer took back from what period Q added to a key.
type adjRec struct {
	Q   uint64   `json:"q"`
	Key string   `json:"key"`
	Sub []uint64 `json:"sub"`
}

// markRec is one payee off mark a payer applied.
type markRec struct {
	Q uint64 `json:"q"`
	S string `json:"s"`
}

type sampleRec struct {
	Leaf       json.RawMessage `json:"leaf"`
	Cumulative bool            `json:"cumulative"`
}

type readingRec struct {
	Subject     string      `json:"subject"`
	Direction   string      `json:"direction"`
	PeriodStart string      `json:"period_start"`
	PeriodEnd   string      `json:"period_end"`
	Units       uint64      `json:"units"`
	UnitsCum    uint64      `json:"units_cum"`
	Epoch       uint64      `json:"epoch"`
	RecordID    string      `json:"record_id"`
	Leaves      []sampleRec `json:"leaves"`
	Off         bool        `json:"off,omitempty"`
	// LeavesRef: a reading of more than summary.MaxMeterLeaves leaves keeps
	// them beside the state file, as paged summaries are (pages.go), and
	// this names them; Leaves is then empty.
	LeavesRef json.RawMessage `json:"leaves_ref,omitempty"`
}

func readingRecOf(r meter.Reading) *readingRec {
	rr := &readingRec{
		Subject: r.Subject, Direction: r.Direction, PeriodStart: canon.FormatTime(r.PeriodStart), PeriodEnd: canon.FormatTime(r.PeriodEnd),
		Units: r.Units, UnitsCum: r.UnitsCum, Epoch: r.Epoch, RecordID: r.RecordID, Off: r.Off,
	}
	for _, s := range r.Leaves {
		rr.Leaves = append(rr.Leaves, sampleRec{Leaf: s.Leaf.Encode(), Cumulative: s.Cumulative})
	}
	return rr
}

func (rr *readingRec) reading() (meter.Reading, error) {
	r := meter.Reading{Subject: rr.Subject, Direction: rr.Direction, Units: rr.Units, UnitsCum: rr.UnitsCum, Epoch: rr.Epoch, RecordID: rr.RecordID, Off: rr.Off}
	var err error
	if r.PeriodStart, err = canon.ParseTime(rr.PeriodStart); err != nil {
		return r, fmt.Errorf("%w: %v", ErrState, err)
	}
	if r.PeriodEnd, err = canon.ParseTime(rr.PeriodEnd); err != nil {
		return r, fmt.Errorf("%w: %v", ErrState, err)
	}
	for _, s := range rr.Leaves {
		l, err := leaf.DecodeAny(s.Leaf)
		if err != nil {
			return r, fmt.Errorf("%w: %v", ErrState, err)
		}
		r.Leaves = append(r.Leaves, meter.Sample{Leaf: l, Cumulative: s.Cumulative})
	}
	return r, nil
}

// baseAfterPrev is the settled base a new leg starts from: its
// predecessor's settlement when that is known, else the predecessor's base
// (set again when the predecessor settles).
func baseAfterPrev(legs map[uint32]*legInfo, idx uint32) uint64 {
	prev := legs[idx-1]
	switch {
	case prev == nil:
		return 0
	case prev.State == "settled":
		return prev.BaseAfter
	}
	return prev.Base
}

// legInfo is a station's own record of a leg (the channel core keeps its
// own; this is what the station needs for policy and reports).
type legInfo struct {
	Index          uint32 `json:"index"`
	DepositSat     uint64 `json:"deposit_sat"`
	SettleFeeSat   uint64 `json:"settle_fee_sat"`
	RefundLockTime uint32 `json:"refund_locktime"`
	Base           uint64 `json:"base"`
	FundingTxid    string `json:"funding_txid"`
	// FundingVout is the funding output's index: 0 for a funded leg, 1 for
	// the leg a re-anchor settlement carries.
	FundingVout uint32 `json:"funding_vout,omitempty"`
	// ReanchorOf, when not 0, says the leg is output 1 of that leg's
	// re-anchor settlement.
	ReanchorOf uint32 `json:"reanchor_of,omitempty"`
	// State: opened, acked, broadcast, funded, settled, refunded; and, on a
	// payer, reanchored: its re-anchor is released and not yet verified on
	// chain, so its deposit is either still here or in the next leg.
	State      string `json:"state"`
	SettledSeq uint32 `json:"settled_seq,omitempty"`
	// BaseAfter is the cumulative the leg was settled at: the next leg's
	// settled base.
	BaseAfter  uint64 `json:"base_after,omitempty"`
	SettleTxid string `json:"settle_txid,omitempty"`
	// Left: payer, the payee announced the leg settled and commitments
	// moved to the next leg; the settlement is not yet verified on chain
	// (the leg stays "funded" until it is).
	Left bool `json:"left,omitempty"`
	// FundingTried: payer, the leg's funding was given to the chain at least
	// once (written before the first attempt). Whatever the answer was, the
	// funding may be on chain: such a leg is never treated as unsent.
	FundingTried bool   `json:"funding_tried,omitempty"`
	RefundTxid   string `json:"refund_txid,omitempty"`
	// RefundDeep: payer, the refund is mined to depth; until then it is sent
	// again at every step.
	RefundDeep bool `json:"refund_deep,omitempty"`
	// RefundLost: payer, the transaction that spent the leg's deposit in
	// place of the refund, mined to depth: the refund is not sent again.
	RefundLost string `json:"refund_lost,omitempty"`
	// ShortSat: payer, what the payee kept of the settled leg above the
	// payer's own settled floor where the credit is not carried to a next
	// leg, less what later CREDIT_RETURNED gave back: evidence only
	// (a return above it is taken and logged).
	ShortSat uint64 `json:"short_sat,omitempty"`
	// FloorSat is, on the payer, the settled floor of the period the leg
	// settled at: what is paid for service whatever credit comes back later.
	FloorSat uint64 `json:"floor_sat,omitempty"`
	// AllBack: payer, the payee returned all the credit it counted on the
	// settled leg (allCreditBack): what it kept is its own settled floor,
	// which may be a later one than FloorSat.
	AllBack bool `json:"all_back,omitempty"`
	// Taken: payer, the payee accepted a commitment on the leg.
	Taken bool `json:"taken,omitempty"`
	// OpenBody and FundedBody are the payer's CHANNEL_OPEN and
	// CHANNEL_FUNDED bodies, kept for resends.
	OpenBody   json.RawMessage `json:"open_body,omitempty"`
	FundedBody json.RawMessage `json:"funded_body,omitempty"`
}

// Settlement is one settlement as a station recorded it.
type Settlement struct {
	Leg         uint32 `json:"leg"`
	Seq         uint32 `json:"seq"`
	Txid        string `json:"txid"`
	Cumulative  uint64 `json:"cumulative"`
	Out0Sat     uint64 `json:"out0_sat"`
	Period      uint64 `json:"period"` // reconciled period whose summary the commitment hashed (0: the empty opening summary)
	SummaryHash string `json:"summary_hash"`
	Reason      string `json:"reason"`
	At          string `json:"at"`
	Verified    bool   `json:"verified"` // SPV-verified to depth (payer: when recorded; payee: once DepthAt is set)
	// DepthAt is when this station saw the settlement at the contract's
	// confirmation depth, SPV-verified (by its clock): the payer records a
	// settlement only then (At), the payee at broadcast and DepthAt later.
	// A dispute window opens from it (disputeWindowLocked).
	DepthAt string `json:"depth_at,omitempty"`
	// Raw: payee, the settlement's transaction until it is at depth: sent
	// again at every step, so that one the network dropped is mined before
	// the payer's refund of the leg can be. State written before this field
	// has none: such a settlement is only watched.
	Raw string `json:"raw,omitempty"`
	// SeenTip: payee, the chain tip when the settlement was first found not
	// at depth, and Unmined how far its settlement_unmined warnings went
	// (unminedLate, unminedRefund): each is logged once, also over restarts.
	SeenTip uint32 `json:"seen_tip,omitempty"`
	Unmined uint8  `json:"unmined,omitempty"`
	// Lost: payee, why the settlement can never be mined: the txid of the
	// payer's refund, which took the leg's deposit and is mined to depth, or
	// the operator's reason (WriteOffSettlement). It paid nothing and holds
	// no credit.
	Lost string `json:"lost,omitempty"`
}

// OwedReturn is a later return of credit owed back on Leg: what a
// settlement could not return (CreditRec.OwedSat), when no later leg
// carries it. N numbers the leg's returns from 1; each pays the payer's
// "<channel_id> credit-owed <leg> <n>" key. Its inputs are settlement
// tokens (Inputs, output 0 each) and the payee's own coins (Coins,
// "txid:vout": its credit change, a wallet coin). It is broadcast until
// the chain has it to the contract's confirmation depth; only then is the
// leg's net moved down by RefundSat (journaled) and CREDIT_RETURNED sent
// (Announced), and again on every new connection.
type OwedReturn struct {
	Leg       uint32   `json:"leg"`
	N         uint32   `json:"n"`
	RefundSat uint64   `json:"refund_sat"`
	ChangeSat uint64   `json:"change_sat,omitempty"`
	Txid      string   `json:"txid"`
	Inputs    []string `json:"inputs,omitempty"`
	Coins     []string `json:"coins,omitempty"`
	Raw       string   `json:"raw,omitempty"` // until it is announced
	// Sent: the chain took it at least once (SentHeight the tip then).
	Sent       bool   `json:"sent,omitempty"`
	SentHeight uint32 `json:"sent_height,omitempty"`
	Announced  bool   `json:"announced,omitempty"`
	At         string `json:"at"`
	// Rec is the index of the credit record (Credits) it returns.
	Rec int `json:"rec"`
	// BuiltHeight is the tip when it was built; FeeSat its fee.
	BuiltHeight uint32 `json:"built_height,omitempty"`
	FeeSat      uint64 `json:"fee_sat,omitempty"`
	// Bump is the child that pays for it, from its change, at a higher
	// fee rate: built once, owedBumpBlocks after it went to the chain
	// unmined.
	Bump *OwedBump `json:"bump,omitempty"`
	// Lapsed: not mined maxReturnWaitBlocks after it went to the chain.
	// It no longer defers the next leg's CHANNEL_OPEN or a write-off, and
	// is still sent until mined.
	Lapsed bool `json:"lapsed,omitempty"`
	// Late: mined only after the payee counter-signed the next leg on the
	// old base. The leg's net was not moved for it: the payee bore it.
	Late bool `json:"late,omitempty"`
}

// OwedBump is a child-pays-for-parent of an owed return: it spends the
// return's change (output 1, the payee's "<channel_id> credit-owed-change
// <leg> <n>" key) to output 0 at its "<channel_id> credit-owed-bump <leg>
// <n>" key, its fee raising the pair's rate to channel.MaxCreditFeePerKB.
// Sent until mined to depth (Mined); then output 0 is the payee's change
// in place of the return's output 1.
type OwedBump struct {
	Txid   string `json:"txid"`
	Sat    uint64 `json:"sat"`
	FeeSat uint64 `json:"fee_sat"`
	Raw    string `json:"raw,omitempty"`
	Mined  bool   `json:"mined,omitempty"`
	// Dropped: the chain refused it for good; the return's output 1 is
	// the change again.
	Dropped bool `json:"dropped,omitempty"`
}

// pendingReturn is a CREDIT_RETURNED the payer waits on (its transaction
// not yet proven to depth on its own chain), with the tip it was first
// held at: it is dropped maxReturnWaitBlocks later (the payee sends it
// again on the next connection), unless it holds the payer's commitments
// (returnHoldsLocked): then it is kept and asked for until proven.
type pendingReturn struct {
	Body   json.RawMessage `json:"body"`
	Height uint32          `json:"height"`
}

// CreditRec is a credit refund: unused prepaid credit a settlement
// returned to the payer, to the payer's "<channel_id> credit-refund <leg>" key,
// with the payee's change to its "<channel_id> credit <leg>" key.
type CreditRec struct {
	Leg       uint32 `json:"leg"`
	Seq       uint32 `json:"seq"`        // the settlement it goes with
	DueSat    uint64 `json:"due_sat"`    // the credit above the settled floor
	RefundSat uint64 `json:"refund_sat"` // what the payer gets (0: not sent)
	ChangeSat uint64 `json:"change_sat,omitempty"`
	Txid      string `json:"txid,omitempty"`
	// Inputs: payee, the settlements whose tokens the refund spends (its
	// own first, then earlier ones that carried credit).
	Inputs []string `json:"inputs,omitempty"`
	Raw    string   `json:"raw,omitempty"` // payee: the signed refund, until the chain has it
	Sent   bool     `json:"sent,omitempty"`
	Why    string   `json:"why,omitempty"` // why it was not sent
	// OwedSat: credit still owed back that the refund does not carry (a
	// token holding it could not be read when the settlement could wait no
	// longer); the tokens above the floor are held while any is owed.
	OwedSat uint64 `json:"owed_sat,omitempty"`
	// UnreturnedSat: payee, credit an operator wrote off (bflow-claim
	// -write-off-owed), never set on its own; the audit reports it.
	UnreturnedSat uint64 `json:"unreturned_sat,omitempty"`
	// DustSat: payee, credit owed below dust (channel.DustSat), not worth an
	// output of its own: recorded, not returned (the dust rule).
	DustSat uint64 `json:"dust_sat,omitempty"`
	// Tried and Rebuilds: payee, the settlements whose tokens dead refunds
	// spent and the chain shows spent elsewhere, left out of the next build,
	// and how many times the refund was built again (at most
	// maxCreditRebuilds).
	Tried    []string `json:"tried,omitempty"`
	Rebuilds int      `json:"rebuilds,omitempty"`
	// OwedTried and OwedRebuilds: payee, the inputs of dead owed returns of
	// this credit that the chain shows spent elsewhere, left out of the next
	// return, and how many were dead.
	OwedTried    []string `json:"owed_tried,omitempty"`
	OwedRebuilds int      `json:"owed_rebuilds,omitempty"`
	// OwedN: payee, the owed returns of this leg numbered so far (each its
	// own key); OwedCoin the wallet coin asked for to fund a return, kept
	// on file before any return spends it and until one is announced;
	// OwedCoins how many coins the wallet was asked for (at most
	// maxCreditRebuilds).
	OwedN     uint32   `json:"owed_n,omitempty"`
	OwedCoin  *openRec `json:"owed_coin,omitempty"`
	OwedCoins int      `json:"owed_coins,omitempty"`
	// TriedHeight: payee, the tip when the refund was first not taken by the
	// chain. Open: a refund given up maxReturnWaitBlocks later
	// (giveUpRefundLocked).
	TriedHeight uint32      `json:"tried_height,omitempty"`
	Open        *OpenRefund `json:"open_refund,omitempty"`
	// LostSat: payee, Snap.LostSat when the refund was built.
	LostSat uint64 `json:"lost_sat,omitempty"`
	At      string `json:"at"`
}

// OpenRefund is a credit refund LEG_SETTLED does not name, that may still be
// mined.
type OpenRefund struct {
	Txid      string   `json:"txid"`
	Raw       string   `json:"raw,omitempty"`
	RefundSat uint64   `json:"refund_sat"`
	ChangeSat uint64   `json:"change_sat,omitempty"`
	Inputs    []string `json:"inputs,omitempty"`
}

// same reports whether q and p are one entry: the same settlement, or the
// credit refund of the same leg frozen with nothing settled.
func (q pendingTx) same(p pendingTx) bool {
	return q.Raw == p.Raw && (q.Raw != "" || q.Leg == p.Leg)
}

// nothing reports whether p carries no settlement: only the credit refund
// of a leg frozen with nothing settled on it.
func (q pendingTx) nothing() bool { return q.Raw == "" && q.Seq == 0 && q.Refund != nil }

// pendingTx is a completed settlement waiting for a successful broadcast.
type pendingTx struct {
	Leg         uint32 `json:"leg"`
	Seq         uint32 `json:"seq"`
	Raw         string `json:"raw"`
	Reason      string `json:"reason"`
	Cum         uint64 `json:"cum"`
	Out0        uint64 `json:"out0"`
	Period      uint64 `json:"period"`
	SummaryHash string `json:"summary_hash"`
	Close       bool   `json:"close,omitempty"`
	// Refund: the credit refund that goes with the settlement,
	// broadcast after it; LEG_SETTLED names it.
	Refund *CreditRec `json:"refund,omitempty"`
	// CreditWait: the close's credit refund is not built yet (a token it
	// may spend could not be read); it is built when it can be, and
	// LEG_SETTLED waits for it.
	CreditWait bool `json:"credit_wait,omitempty"`
	// CreditWaits counts the steps the close's credit refund has waited.
	CreditWaits int `json:"credit_waits,omitempty"`
	// Floor: the close's final settled floor, which its credit counts from.
	Floor uint64 `json:"floor,omitempty"`
	// LateSat: what the settlement took off its credit due for late owed
	// returns (Snap.LateSat); LEG_SETTLED names it.
	LateSat uint64 `json:"late_sat,omitempty"`
}

// Event is one line of a station's report log.
type Event struct {
	At     string `json:"at"`
	Kind   string `json:"kind"`
	Detail string `json:"detail"`
}

// snapshot is the station's own state.
type snapshot struct {
	Status       string `json:"status"` // proposed, accepted, rejected, closed
	RejectReason string `json:"reject_reason,omitempty"`
	AcceptedAt   string `json:"accepted_at,omitempty"` // when the contract was accepted (payee: unfunded expiry; payer: the first leg's window)
	// AcceptSigned is the signed CONTRACT_ACCEPT envelope (payer: as
	// received; payee: as sent): evidence of the agreement, kept with the
	// contract for the channel's life.
	AcceptSigned json.RawMessage             `json:"accept_signed,omitempty"`
	OutSeq       uint64                      `json:"out_seq"`
	Replay       map[string]lane.ReplayState `json:"replay"`
	Own          map[uint64]json.RawMessage  `json:"own"`  // own signed METER_SUMMARY envelopes by period
	Peer         map[uint64]json.RawMessage  `json:"peer"` // the peer's, awaiting reconciliation
	// SumOrphans: paged summaries (side files, by hash) that Own or Peer
	// named and no longer name, with their period: removed once nothing
	// names them and the period's dispute window has passed (pruneSums).
	SumOrphans map[string]uint64 `json:"sum_orphans,omitempty"`
	// Ckpt names the journal checkpoint (collect.go): the periods through
	// Ckpt.Through are collected, and the journal holds nothing of them.
	Ckpt *ckptRef `json:"ckpt,omitempty"`
	// NetSettled: a net-settle payer half, the mined net transaction of
	// each final period not yet collected (the transaction that settled
	// it, for the floor's burial check).
	NetSettled map[uint64]string `json:"net_settled,omitempty"`
	// NetSettledAt: when this station first saw each NetSettled
	// transaction at confirmation_depth (RFC 3339): the dispute window of
	// every period at or before it opens no earlier (dispute.go).
	NetSettledAt map[uint64]string `json:"net_settled_at,omitempty"`
	// NetWrittenOffPeer and NetWrittenOffOwn: open credit below dust after
	// the final period, stated once and written off by both stations
	// (owing: for the peer; owed: for this station).
	NetWrittenOffPeer uint64        `json:"net_written_off_peer,omitempty"`
	NetWrittenOffOwn  uint64        `json:"net_written_off_own,omitempty"`
	Spend             enforce.Spend `json:"spend"`
	// SpendLate is the use Spend leaves out, counted in later periods than
	// its own. Paid is what the payer last signed over.
	SpendLate      uint64              `json:"spend_late,omitempty"`
	Paid           *paidMark           `json:"paid,omitempty"`
	LateUsed       time.Duration       `json:"late_used,omitempty"` // of the hold, without a commitment (backlogLocked)
	Legs           map[uint32]*legInfo `json:"legs"`
	Signed         map[uint32]uint64   `json:"signed"`                    // payer: recent seq -> cumulative signed (all of them: signedAtLocked)
	SeqPeriod      map[uint32]uint64   `json:"seq_period"`                // recent seq -> reconciled period hashed
	Pending        json.RawMessage     `json:"pending,omitempty"`         // payer: COMMITMENT body awaiting its result
	PendingSettled json.RawMessage     `json:"pending_settled,omitempty"` // payer: LEG_SETTLED awaiting depth
	// PendingSettledNext: payer, a LEG_SETTLED of a later leg that arrived
	// while PendingSettled waits (a re-anchored leg's settlement still short
	// of depth when the next leg is settled or closed).
	PendingSettledNext json.RawMessage `json:"pending_settled_next,omitempty"`
	// PendingSettledLater: payer, those of the legs after that, in leg
	// order (at most maxPendingSettled wait in all).
	PendingSettledLater []json.RawMessage `json:"pending_settled_later,omitempty"`
	// Reanchor is the re-anchor under way.
	Reanchor *reanchorRec `json:"reanchor,omitempty"`
	// ReanchorWatch: payee, the re-anchor settlement completed and not yet
	// on chain to depth.
	ReanchorWatch *reWatch `json:"reanchor_watch,omitempty"`
	// ReanchorRefused: payer, the leg whose released re-anchor the payee
	// answered with a settlement this side refused (the re-anchor under
	// another txid, say). The leg after it rests on nothing the payer holds
	// a refund for: no commitment is signed while this is set.
	ReanchorRefused uint32 `json:"reanchor_refused,omitempty"`
	// SettleAsked: payer, the leg the payee asked to settle and that is not
	// answered yet (a commitment was in flight).
	SettleAsked uint32 `json:"settle_asked,omitempty"`
	// ReanchorGivenUp: payer, the leg whose re-anchor was given up: it is
	// settled by a newly funded leg, not tried again.
	ReanchorGivenUp uint32                     `json:"reanchor_given_up,omitempty"`
	PendingFunded   map[uint32]json.RawMessage `json:"pending_funded,omitempty"` // CHANNEL_FUNDED awaiting depth
	// WalletCoin: payer, the coin the wallet handed over for the next leg
	// (its inputs and change lock; no other field is set), saved before the
	// leg is built and until the leg is journalled. A leg that could not be
	// built, or a restart in between, uses this coin again: the wallet is
	// not asked to pay twice for one leg.
	WalletCoin *openRec `json:"wallet_coin,omitempty"`
	// Wallet: payer, the record of a RecordedWallet (what was asked of it,
	// and a hold). It outlives a restart.
	Wallet        WalletRecord               `json:"wallet,omitempty"`
	Acks          map[uint32]json.RawMessage `json:"acks,omitempty"`         // payee: OPEN_ACK bodies, for resend
	LastSettled   json.RawMessage            `json:"last_settled,omitempty"` // payee: last LEG_SETTLED body, for resend
	IntentLeg     uint32                     `json:"intent_leg"`
	Seeds         map[uint32]uint64          `json:"seeds"`
	UnitsAtSettle uint64                     `json:"units_at_settle"`
	Settlements   []Settlement               `json:"settlements"`
	// HeaderTip and HeaderMovedAt: the header tip last read and when it
	// moved, by this station's clock (header_stale_sec where the header
	// source gives no header times), kept so a restart does not reset it.
	HeaderTip     uint32            `json:"header_tip,omitempty"`
	HeaderMovedAt string            `json:"header_moved_at,omitempty"`
	Unbroadcast   []pendingTx       `json:"unbroadcast,omitempty"`
	Gate          *enforce.Snapshot `json:"gate,omitempty"`
	Flagged       uint64            `json:"flagged"`
	FlaggedN      []uint64          `json:"flagged_periods,omitempty"`
	Disputes      []json.RawMessage `json:"disputes,omitempty"`
	Results       map[string]uint64 `json:"results"` // COMMITMENT_RESULT reasons received or sent
	Withhold      bool              `json:"withhold"`
	Closed        bool              `json:"closed"`
	// Closing: payer, the reason of the close signed and not yet settled,
	// and ClosePeriod the reconciled period it was signed over. A payee
	// that reconciled a later period refuses it (close_not_final), and the
	// payer closes again over that one, at most maxCloseAgain times
	// (CloseAgain counts them). CloseLateSat is the late owed returns total
	// (LateSat) the close was signed with: a payee that has more refuses it
	// (close_not_final), and the payer closes again once its own LateSat has
	// grown past it.
	Closing      string `json:"closing,omitempty"`
	ClosePeriod  uint64 `json:"close_period,omitempty"`
	CloseAgain   int    `json:"close_again,omitempty"`
	CloseLateSat uint64 `json:"close_late_sat,omitempty"`
	// CloseAccepted: payer, the payee answered that it took the close signed.
	CloseAccepted bool `json:"close_accepted,omitempty"`
	// ClosedIdle: payer, the channel was closed with no funded leg, by a
	// CLOSE alone.
	ClosedIdle bool `json:"closed_idle,omitempty"`
	// CloseAsk: a half of a prepaid link, the reason it is to close (an
	// operator, the contract's expiry, the other side), kept until it has;
	// CloseAskPeriod the period the close should cover, and CloseAskTip the
	// first tip with no leg left open (stepLink). EndedAlone: payee, it
	// closed without the payer's close.
	CloseAsk       string `json:"close_ask,omitempty"`
	CloseAskPeriod uint64 `json:"close_ask_period,omitempty"`
	CloseAskTip    uint32 `json:"close_ask_tip,omitempty"`
	// CloseWait: the time waited for that period (prepaid.go).
	CloseWait  *closeWait `json:"close_wait,omitempty"`
	EndedAlone bool       `json:"ended_alone,omitempty"`
	// FloorSat: payee, the settled floor, the rated latest reconciled
	// summary (the lower count). Credit is what settlements paid above it;
	// the tokens that hold it are kept from the sweeper (Tokens) until the
	// credit is used or returned.
	FloorSat uint64 `json:"floor_sat,omitempty"`
	// Credits: the credit refunds of the channel: payee, those it built and
	// sent or left unsent (below dust); payer, those it verified on chain.
	Credits []CreditRec `json:"credits,omitempty"`
	// Owed: payee, the later returns of credit still owed back
	// (CREDIT_RETURNED), each to the payer's "<channel_id>
	// credit-owed <leg> <n>" key.
	Owed []OwedReturn `json:"owed,omitempty"`
	// PendingReturned: payer, CREDIT_RETURNED bodies whose transaction is
	// not yet on chain to depth; no commitment is signed on the next leg
	// while one of its leg waits.
	PendingReturned []pendingReturn `json:"pending_returned,omitempty"`
	// LateSat is the total of late owed returns: mined after the
	// payee counter-signed the next leg on the old base, so the cumulative
	// the channel's commitments count still holds them, though the payer
	// has them back. Every settlement but a roll (which settles the best
	// and carries the credit on) therefore settles at the settled floor
	// plus LateSat: the credit due back is that much less and the close
	// pays that much more, so the payer pays the floor in all and nothing
	// is returned twice. While it is not 0 the payee signs no re-anchor.
	LateSat uint64 `json:"late_sat,omitempty"`
	// LostSat: payee, what settlements that can never be mined
	// (Settlement.Lost) would have paid, where the next leg had opened on
	// them: the cumulative still counts it, the payee never had it, and the
	// credit due back is that much less. TakenSat: payer, the same seen from
	// its side, what its own refunds took back of settlements the payee
	// named.
	LostSat  uint64 `json:"lost_sat,omitempty"`
	TakenSat uint64 `json:"taken_sat,omitempty"`
	// SettledLog: payee, the LEG_SETTLED of the legs before the last one,
	// oldest first (maxSettledLog): a payer that was away gets each.
	SettledLog  []json.RawMessage `json:"settled_log,omitempty"`
	DescCounter uint64            `json:"desc_counter"`
	KeysThrough uint32            `json:"keys_through"`
	// TeeCount: a payee, the records of its tee log this state covers;
	// the log is cut back to it at restore.
	TeeCount uint64  `json:"tee_count"`
	Events   []Event `json:"events"`
	// Net: a net-settle payer half, the sovereign station's net ledger
	// (periods not yet final) and its base (net.go). NetTips: each ended
	// period's deadline base h_p, this station's header tip at the first
	// step at or after the period's end, its own meters having read it
	// (until the period is final).
	Net     map[uint64]*netRec `json:"net,omitempty"`
	NetBase *netBase           `json:"net_base,omitempty"`
	NetDone []*netRec          `json:"net_done,omitempty"` // the recent final periods
	// NetTokens: a net-settle payer half's periods the peer paid that left
	// NetDone, kept for the sweeper (bflow-sweep) up to maxNetTokens.
	NetTokens []netToken `json:"net_tokens,omitempty"`
	// NetCreditOwn (paying station): credit the peer told this station of
	// (NET_ACK credit_sat for a further try of its own that mined) and that
	// no payment of this station has used yet. NetCreditPeer: the peer's
	// credit this station holds, from the further tries it proved. NetLate
	// (paying station): earlier tries of paid periods, watched for a late
	// mine. NetCredited (holding station): the tries credited, at most one
	// per try of a period, kept while the period is held.
	NetCreditOwn uint64 `json:"net_credit_own,omitempty"`
	// NetCreditGrantSeen is the count of blocks seen after the final
	// period was final (netEnd.Seen) when credit for this station was last
	// granted: a return is due that many blocks plus the deadline.
	NetCreditGrantSeen uint64      `json:"net_credit_grant_seen,omitempty"`
	NetCreditPeer      uint64      `json:"net_credit_peer,omitempty"`
	NetLate            []*netLate  `json:"net_late,omitempty"`
	NetCredited        []netCredit `json:"net_credited,omitempty"`
	// NetCreditTaken (paying station): the tries whose credit it took, at
	// most one per try of a period, kept while the period is held.
	NetCreditTaken []netCredit `json:"net_credit_taken,omitempty"`
	// NetCreditTotal (holding station): all the credit counted for the
	// peer. NetReturns: its returns of credit still open after the final
	// period (netcredit.go), NetReturnedSat what they returned once mined,
	// NetOwedSent the last NET_CREDIT_OWED body sent (hex).
	NetCreditTotal uint64      `json:"net_credit_total,omitempty"`
	NetReturns     []netReturn `json:"net_returns,omitempty"`
	NetReturnedSat uint64      `json:"net_returned_sat,omitempty"`
	NetOwedSent    string      `json:"net_owed_sent,omitempty"`
	// NetStatement (paying station): the peer's latest signed
	// NET_CREDIT_OWED envelope, evidence of what it owes this station.
	// NetReturnsTaken: the peer's returns verified on chain, and
	// NetCreditReturned what they returned.
	NetStatement json.RawMessage `json:"net_statement,omitempty"`
	// NetCreditAdopted (paying station): credit taken from the peer's
	// statement whose NET_ACK has not come yet.
	NetCreditAdopted  uint64           `json:"net_credit_adopted,omitempty"`
	NetReturnsTaken   []netReturnTaken `json:"net_returns_taken,omitempty"`
	NetCreditReturned uint64           `json:"net_credit_returned,omitempty"`
	// NetReturnsWait: NET_CREDIT_RETURNED bodies (hex) checked again each
	// step until they verify or are refused.
	NetReturnsWait []string          `json:"net_returns_wait,omitempty"`
	NetTips        map[uint64]uint32 `json:"net_tips,omitempty"`
	// NoMeterFrom: the first period that closed, or is to close, while the
	// configured meter could not serve the channel (0: it can).
	NoMeterFrom uint64 `json:"no_meter_from,omitempty"`
	// MeterSilent: when the meter last answered, while it is silent for too
	// long (MeterAnswered): a restart gives it no new hold.
	MeterSilent      string `json:"meter_silent,omitempty"`
	MeterSilentCause string `json:"meter_silent_cause,omitempty"`
	// MeterWait: the time the station has waited for its own meter to read
	// the periods that ended (downtime.go); nil: it has.
	MeterWait *ownWait `json:"meter_wait,omitempty"`
	// NetUnpaidSaid: what this closed paying half last said is not paid yet.
	NetUnpaidSaid string `json:"net_unpaid_said,omitempty"`
	// NetClose: the sovereign close under way (net.go).
	NetClose *netClose `json:"net_close,omitempty"`
	// NetCloseNotice: a net-settle payee half, the peer's close notice (a
	// CLOSE naming its final period), for the sovereign step to adopt.
	NetCloseNotice *netClose `json:"net_close_notice,omitempty"`
	// NetNext: both halves of a net-settle link, the ledger's next period
	// to record (set by the sovereign step). Reconciled results from it on
	// are never pruned, and a NET_SETTLEMENT far past it is refused.
	NetNext uint64 `json:"net_next,omitempty"`
	// NetInbox: a net-settle payee half, NET_SETTLEMENT Atomic BEEF (hex)
	// by "<period> <txid>" (netInboxKey), not yet checked. NetFresh (the last sovereign step),
	// NetStale, NetOverdue and NetLapse are its gate's net control input,
	// set by the sovereign step.
	NetInbox map[string]string `json:"net_inbox,omitempty"`
	NetFresh string            `json:"net_fresh,omitempty"`
	// NetStart: when a process first started on this file after NetFresh
	// (restoreNetClockLocked).
	NetStart   string `json:"net_start,omitempty"`
	NetStale   bool   `json:"net_stale,omitempty"`
	NetOverdue uint64 `json:"net_overdue,omitempty"`
	NetLapse   bool   `json:"net_lapse,omitempty"`
	// NetOwn: a net-settle payee half, its own meter of the peer's use,
	// rated, at the close of each period not yet reconciled. NetMeter: the
	// latest reconciled period's own meter against what the reconciled
	// summary bills. NetShort: the gate input when that falls short of the
	// own meter beyond the contract's tolerance (set by the sovereign step).
	NetOwn   map[uint64]uint64 `json:"net_own,omitempty"`
	NetMeter *netMeter         `json:"net_meter,omitempty"`
	NetShort *enforce.Inputs   `json:"net_short,omitempty"`
	// NetShortAt: the header tip when the current shortfall was first seen
	// (stale settle_blocks above it, NetShort from
	// settle_blocks*(1+stale_windows) above it). NetUnrated: periods whose
	// own meter could not be rated (stale until a later period rates).
	NetShortAt *uint32         `json:"net_short_at,omitempty"`
	NetUnrated map[uint64]bool `json:"net_unrated,omitempty"`
	// NetEnd: a net-settle payer half, the final period, the highest header
	// tip read since its end and how many steps found the tip higher (Seen).
	// A period not mined, and not held by its chain, once Seen is
	// settle_blocks*(1+stale_windows)+netBury above its own start (netRec
	// GiveFrom) is final unsettled.
	NetEnd *netEnd `json:"net_end,omitempty"`
	// NetPaid: a net-settle payer half run by a Host, the channel id of the
	// paid half it is paired with. Set once, at the first pairing, and kept:
	// after a restart the half pairs with that channel only.
	NetPaid string `json:"net_paid,omitempty"`
	// NetPays: a net-settle paid half run by a Host, the channel id of the
	// payer half it is paired with. Saved at the first pairing, before the
	// payer half records it and before any period is netted, and kept: the
	// paid half pairs with that payer half only, forever.
	NetPays string `json:"net_pays,omitempty"`
	// Forgiven: the payee's gate (prepay), what it does not hold against the
	// payer of the difference between the two meters.
	Forgiven forgiveness `json:"forgiven,omitzero"`
}

func newSnapshot() snapshot {
	return snapshot{
		Replay: map[string]lane.ReplayState{}, Own: map[uint64]json.RawMessage{}, Peer: map[uint64]json.RawMessage{},
		Spend: *enforce.NewSpend(enforce.DefaultSpendPeriods), Legs: map[uint32]*legInfo{}, Signed: map[uint32]uint64{},
		SeqPeriod: map[uint32]uint64{}, PendingFunded: map[uint32]json.RawMessage{}, Acks: map[uint32]json.RawMessage{},
		Seeds: map[uint32]uint64{}, Results: map[string]uint64{},
	}
}

// fillMaps replaces nil maps after a decode.
func (s *snapshot) fillMaps() {
	d := newSnapshot()
	if s.Replay == nil {
		s.Replay = d.Replay
	}
	if s.Own == nil {
		s.Own = d.Own
	}
	if s.Peer == nil {
		s.Peer = d.Peer
	}
	if s.Legs == nil {
		s.Legs = d.Legs
	}
	if s.Signed == nil {
		s.Signed = d.Signed
	}
	if s.SeqPeriod == nil {
		s.SeqPeriod = d.SeqPeriod
	}
	if s.PendingFunded == nil {
		s.PendingFunded = d.PendingFunded
	}
	if s.Acks == nil {
		s.Acks = d.Acks
	}
	if s.Seeds == nil {
		s.Seeds = d.Seeds
	}
	if s.Results == nil {
		s.Results = d.Results
	}
	if s.Spend.Periods == 0 {
		s.Spend.Periods = enforce.DefaultSpendPeriods
	}
}

// stateFile is the persisted station.
type stateFile struct {
	V        int             `json:"v"`
	Role     string          `json:"role"`
	Contract json.RawMessage `json:"contract"`
	Ops      []op            `json:"ops"`
	Snap     snapshot        `json:"snap"`
}

// readState reads and bounds a state file.
func readState(path string) (*stateFile, error) {
	fi, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if fi.Size() > MaxStateBytes {
		return nil, fmt.Errorf("%w: %d bytes", ErrState, fi.Size())
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if len(b) > MaxStateBytes {
		return nil, fmt.Errorf("%w: %d bytes", ErrState, len(b))
	}
	if _, err := canon.ParseLoose(b, stateLimits); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrState, err)
	}
	var sf stateFile
	if err := json.Unmarshal(b, &sf); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrState, err)
	}
	if sf.V != StateVersion {
		return nil, fmt.Errorf("%w: the file is version %d and this build reads only version %d: its settlements are in another form, and it is not converted", ErrState, sf.V, StateVersion)
	}
	sf.Snap.fillMaps()
	return &sf, nil
}

func fmtTime(t time.Time) string { return canon.FormatTime(t) }
