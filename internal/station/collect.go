package station

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/reconcile"
	"github.com/lightwebinc/bflow/internal/settle"
)

// Evidence retention and collection (docs/protocol.md "Disputes and what
// each party keeps"). The specification sets a floor: a party does not
// discard a period's evidence until (1) its dispute window has passed,
// (2) the transaction that settled it is buried at confirmation_depth plus
// a reorg margin, counted in blocks of the party's own headers, and (3)
// nothing still depends on it. Above the floor how long evidence is kept is
// the operator's (Policy.Retain).
//
// The collector runs every Policy.CollectEvery. It finds the longest run
// of periods after the last checkpoint that are past the floor plus the
// retention, then, in this order:
//
//  1. writes a signed checkpoint beside the state file (in its pages
//     directory, named by the SHA-256 of its bytes): the reconciler's
//     state as of the last collected period, the meter's state now, what
//     each collected period settled (its usage root and floor), and the
//     net ledger's base and credit counts;
//  2. saves the state naming the checkpoint, with the journal's meter
//     entries and the collected periods' reconcile entries dropped;
//  3. on a payee, rewrites its tee with the collected periods' summaries
//     cut (teeCompactLocked);
//  4. removes every file of the pages directory the state does not name.
//
// A crash or failed save before 2 leaves the old state, which names the old
// checkpoint (or none) and the whole journal, and a whole tee: it restores
// as before, and the new checkpoint is an unnamed file that step 4 of the
// next run, or the next restore, removes. A crash after 2 leaves files
// nothing names, removed the same way, and possibly a tee not yet
// compacted, which holds more than the checkpoint, never less.

// Collection defaults.
const (
	DefaultCollectEvery = time.Hour
	DefaultReorgMargin  = 6
	MinReorgMargin      = 6
	// maxCollectPerRun bounds the periods one run collects (each costs a
	// reconcile of its summaries and, at most, one SPV check).
	maxCollectPerRun = 256
	ckptType         = "bflow-checkpoint"
	// collectKeepRecent: the last periods reconciled are never collected
	// whatever the floor says: a commitment re-issues one of the last
	// three reconciled summaries, and a restart rebuilds them from the
	// journal.
	collectKeepRecent = 4
)

// Retention is how long evidence is kept above the floor. Blocks adds to
// the burial the floor asks of a period's settling transaction; For adds
// to the time since its dispute window closed. Both hold when both are
// set. Forever keeps everything.
type Retention struct {
	Forever bool
	Blocks  uint32
	For     time.Duration
}

// ParseRetention reads "forever", "0", a block count ("144b", "144blocks"),
// or a duration ("720h", "30d").
func ParseRetention(v string) (Retention, error) {
	v = strings.TrimSpace(v)
	switch {
	case v == "forever":
		return Retention{Forever: true}, nil
	case v == "0" || v == "":
		return Retention{}, nil
	case strings.HasSuffix(v, "blocks") || strings.HasSuffix(v, "b"):
		n, err := strconv.ParseUint(strings.TrimSuffix(strings.TrimSuffix(v, "blocks"), "b"), 10, 32)
		if err != nil {
			return Retention{}, fmt.Errorf("retention %q: %w", v, err)
		}
		return Retention{Blocks: uint32(n)}, nil
	case strings.HasSuffix(v, "d"):
		n, err := strconv.ParseUint(strings.TrimSuffix(v, "d"), 10, 16)
		if err != nil {
			return Retention{}, fmt.Errorf("retention %q: %w", v, err)
		}
		return Retention{For: time.Duration(n) * 24 * time.Hour}, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < 0 {
		return Retention{}, fmt.Errorf("retention %q: want forever, 0, a block count such as 144b, or a duration such as 720h or 30d", v)
	}
	return Retention{For: d}, nil
}

func (r Retention) String() string {
	switch {
	case r.Forever:
		return "forever"
	case r.Blocks > 0 && r.For > 0:
		return fmt.Sprintf("%db+%s", r.Blocks, r.For)
	case r.Blocks > 0:
		return fmt.Sprintf("%db", r.Blocks)
	case r.For > 0:
		return r.For.String()
	}
	return "0"
}

// ckptRef is the state's reference to its checkpoint.
type ckptRef struct {
	Hash    string `json:"hash"`
	Bytes   int    `json:"bytes"`
	Through uint64 `json:"through"`
}

// ckptHead is what the station signs: the checkpoint's body by hash.
type ckptHead struct {
	BodyBytes  int    `json:"body_bytes"`
	BodySHA256 string `json:"body_sha256"`
	ChannelID  string `json:"channel_id"`
	Role       string `json:"role"`
	Through    uint64 `json:"through"`
	Type       string `json:"type"`
}

// ckptPeriod is what a collected period settled: the reconciled summary's
// hash (under its own period number as seq), usage root and rated floor.
type ckptPeriod struct {
	N     uint64 `json:"n"`
	Hash  string `json:"hash"`
	Root  string `json:"root"`
	Floor uint64 `json:"floor"`
	// Seqs: for each settlement on file for the period, by seq, the hash
	// of the reconciled summary under that seq, as its payload names it
	// (the audit compares it once the summary is gone).
	Seqs map[uint32]string `json:"seqs,omitempty"`
}

// ckptBody is the checkpoint itself.
type ckptBody struct {
	Through uint64           `json:"through"`
	At      string           `json:"at"`
	Rec     *reconcile.State `json:"rec"`
	Meter   *meter.State     `json:"meter,omitempty"`
	Periods []ckptPeriod     `json:"periods"`
	// The net ledger's base and the credit counts at collection: kept in
	// the state too (not journalled); here as the record of what was
	// counted when the periods were discarded.
	NetBase           *netBase `json:"net_base,omitempty"`
	NetCreditOwn      uint64   `json:"net_credit_own,omitempty"`
	NetCreditPeer     uint64   `json:"net_credit_peer,omitempty"`
	NetCreditTotal    uint64   `json:"net_credit_total,omitempty"`
	NetReturnedSat    uint64   `json:"net_returned_sat,omitempty"`
	NetCreditReturned uint64   `json:"net_credit_returned,omitempty"`
	FloorSat          uint64   `json:"floor_sat,omitempty"`
	LateSat           uint64   `json:"late_sat,omitempty"`
	ForgivenSat       uint64   `json:"forgiven_sat,omitempty"`
}

// ckptFile is the file: the signed head and the body.
type ckptFile struct {
	Head json.RawMessage `json:"head"`
	Sig  string          `json:"sig"`
	Body json.RawMessage `json:"body"`
}

// maxCkptBytes bounds a checkpoint file read back.
const maxCkptBytes = MaxStateBytes

// readCkpt reads and checks the checkpoint ref names in dir: its hash, the
// signer's signature (signer nil: not checked) and the head against the
// body.
func readCkpt(dir string, ref *ckptRef, ch keys.ChannelID, signer *ec.PublicKey) (*ckptBody, error) {
	if len(ref.Hash) != 64 {
		return nil, fmt.Errorf("checkpoint reference %.64q", ref.Hash)
	}
	if _, err := hex.DecodeString(ref.Hash); err != nil {
		return nil, fmt.Errorf("checkpoint reference %.64q", ref.Hash)
	}
	path := filepath.Join(dir, ref.Hash)
	fi, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("checkpoint %s: %w", ref.Hash[:16], err)
	}
	if fi.Size() > maxCkptBytes {
		return nil, fmt.Errorf("checkpoint %s: %d bytes", ref.Hash[:16], fi.Size())
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(b)
	if len(b) != ref.Bytes || hex.EncodeToString(sum[:]) != ref.Hash {
		return nil, fmt.Errorf("checkpoint %s: missing or changed", ref.Hash[:16])
	}
	var f ckptFile
	if err := json.Unmarshal(b, &f); err != nil {
		return nil, fmt.Errorf("checkpoint: %w", err)
	}
	var head ckptHead
	if err := json.Unmarshal(f.Head, &head); err != nil {
		return nil, fmt.Errorf("checkpoint head: %w", err)
	}
	bs := sha256.Sum256(f.Body)
	if head.Type != ckptType || head.ChannelID != ch.String() || head.Through != ref.Through ||
		head.BodySHA256 != hex.EncodeToString(bs[:]) || head.BodyBytes != len(f.Body) {
		return nil, fmt.Errorf("checkpoint head does not match its body or channel")
	}
	if signer != nil {
		sig, err := hex.DecodeString(f.Sig)
		if err != nil {
			return nil, fmt.Errorf("checkpoint signature: %w", err)
		}
		if err := keys.VerifyCheckpoint(signer, ch, f.Head, sig); err != nil {
			return nil, fmt.Errorf("checkpoint signature: %w", err)
		}
	}
	var body ckptBody
	if err := json.Unmarshal(f.Body, &body); err != nil {
		return nil, fmt.Errorf("checkpoint body: %w", err)
	}
	if body.Through != ref.Through || body.Rec == nil || body.Rec.Last != body.Through {
		return nil, fmt.Errorf("checkpoint body: through %d", body.Through)
	}
	return &body, nil
}

// signerKey is the identity key a role's checkpoint is signed with.
func signerKey(c *contract.Contract, role string) (*ec.PublicKey, error) {
	if role == string(contract.RolePayer) {
		return c.PayerKey()
	}
	return c.PayeeKey()
}

// ckptThroughLocked is the last collected period (0: none).
func (s *Station) ckptThroughLocked() uint64 {
	if s.snap.Ckpt == nil {
		return 0
	}
	return s.snap.Ckpt.Through
}

// reorgMargin is the margin in force.
func (s *Station) reorgMargin() uint32 {
	m := s.cfg.Policy.ReorgMargin
	if m == 0 {
		m = DefaultReorgMargin
	}
	return max(m, MinReorgMargin)
}

// collectDueLocked reports whether the collector should run now.
func (s *Station) collectDueLocked(now time.Time) bool {
	every := s.cfg.Policy.CollectEvery
	if every == 0 {
		every = DefaultCollectEvery
	}
	if every < 0 || s.cfg.Policy.Retain.Forever || s.cfg.StatePath == "" {
		return false
	}
	return s.lastCollect.IsZero() || !now.Before(s.lastCollect.Add(every))
}

// stepCollectLocked runs the collector when it is due.
func (s *Station) stepCollectLocked(ctx context.Context) {
	now := s.now()
	if !s.collectDueLocked(now) {
		return
	}
	s.lastCollect = now
	if _, err := s.collectLocked(ctx); err != nil {
		s.logOnceLocked("collect", "error", "evidence collection: %v", err)
	}
}

// Collect runs the evidence collector now, whatever its interval, and
// returns the periods collected through. Retention forever collects
// nothing.
func (s *Station) Collect(ctx context.Context) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.finishLocked()
	if s.cfg.Policy.Retain.Forever || s.cfg.StatePath == "" {
		return s.ckptThroughLocked(), nil
	}
	s.lastCollect = s.now()
	return s.collectLocked(ctx)
}

// Collected is the last collected period (0: none).
func (s *Station) Collected() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ckptThroughLocked()
}

// floorCheck carries one collection run's chain answers.
type floorCheck struct {
	ctx    context.Context
	now    time.Time
	buried map[string]bool
}

// pastFloorLocked reports whether period n is past the floor plus the
// retention, and if not, why.
func (s *Station) pastFloorLocked(fc *floorCheck, n uint64) (bool, string) {
	if n == 0 || n > s.rec.Last() {
		return false, "not reconciled"
	}
	// (1) The dispute window, and the retention's time past it.
	// A window not yet opened closes later still.
	at, _ := s.disputeWindowLocked(n, fc.now)
	closes := at.Add(time.Duration(s.c.Enforcement.DisputeWindowSec) * time.Second)
	if fc.now.Before(closes) {
		return false, "dispute window open"
	}
	if r := s.cfg.Policy.Retain.For; r > 0 && fc.now.Before(closes.Add(r)) {
		return false, "retention"
	}
	// (3) Nothing depends on it.
	if why := s.dependsLocked(fc, n); why != "" {
		return false, why
	}
	// (2) Buried, by blocks of this station's own headers. A net-settle
	// paid half has no ledger: its payer half checked it (netThrough).
	if s.c.NetSettle() && s.role == contract.RolePayee {
		return true, ""
	}
	// A period with no settling transaction on file (a carried change, a
	// write-off, no later payment): past expires_at plus the dispute
	// window, nothing can settle it any more (spec 4.6 "Buried").
	txid := s.settlingTxLocked(n)
	if txid == "" {
		if !fc.now.Before(s.c.End().Add(time.Duration(s.c.Enforcement.DisputeWindowSec) * time.Second)) {
			return true, ""
		}
		return false, "not buried"
	}
	// A net payment the peer has not acknowledged says nothing of what the
	// peer holds: after an outage it may still need this side's summaries
	// through it. Kept until nothing can settle any more.
	if s.c.NetSettle() && fc.now.Before(s.c.End().Add(time.Duration(s.c.Enforcement.DisputeWindowSec)*time.Second)) &&
		slices.ContainsFunc(s.snap.NetDone, func(r *netRec) bool { return r.Txid == txid && r.unacked() }) {
		return false, "the peer has not acknowledged the net payment"
	}
	if !s.buriedLocked(fc, txid) {
		return false, "not buried"
	}
	return true, ""
}

// noteNetDepthLocked records when this station first sees each NetSettled
// transaction at confirmation_depth (payer half): it opens the dispute
// windows of the periods at or before it.
func (s *Station) noteNetDepthLocked(ctx context.Context) {
	for p, txid := range s.snap.NetSettled {
		if _, ok := s.snap.NetSettledAt[p]; ok || !s.atDepthLocked(ctx, txid) {
			continue
		}
		if s.snap.NetSettledAt == nil {
			s.snap.NetSettledAt = map[uint64]string{}
		}
		s.snap.NetSettledAt[p] = fmtTime(s.now())
	}
}

// dependsLocked is why something still depends on period n ("" when
// nothing does).
func (s *Station) dependsLocked(fc *floorCheck, n uint64) string {
	sn := &s.snap
	// A re-anchor, a refund or a settlement on its way to the chain.
	if sn.Reanchor != nil || sn.ReanchorWatch != nil || len(sn.Unbroadcast) > 0 ||
		len(sn.PendingSettled) > 0 || len(sn.PendingSettledNext) > 0 || len(sn.PendingSettledLater) > 0 || len(sn.PendingReturned) > 0 {
		return "a re-anchor, refund or settlement is pending"
	}
	// Prepaid credit of a settlement at or before n not yet returned.
	for _, cr := range sn.Credits {
		if cr.OwedSat > 0 || (cr.Raw != "" && !cr.Sent) {
			if n >= s.settlementPeriodLocked(cr.Leg, cr.Seq) {
				return "credit not yet returned"
			}
		}
	}
	for _, o := range sn.Owed {
		if !o.Announced {
			p := uint64(0)
			if o.Rec >= 0 && o.Rec < len(sn.Credits) {
				p = s.settlementPeriodLocked(sn.Credits[o.Rec].Leg, sn.Credits[o.Rec].Seq)
			}
			if n >= p {
				return "an owed return is not yet announced"
			}
		}
	}
	// A flag or dispute that cites it and is still open.
	if s.citedOpenLocked(fc.now, n) {
		return "an open dispute or flag cites it"
	}
	// Net settlement.
	if s.c.NetSettle() {
		if s.role == contract.RolePayee {
			if n > s.netThrough {
				return "the payer half has not found it past the floor"
			}
			return ""
		}
		if n >= max(sn.NetNext, 1) || sn.Net[n] != nil {
			return "a try is not final"
		}
		for _, l := range sn.NetLate {
			if l.Period == n {
				return "a late try is watched"
			}
		}
		// Proofs wait in the paid half's inbox (the slow-block case).
		if s.peerInbox == nil {
			return "the paid half is not linked yet"
		}
		if from := s.peerInbox.Load(); from > 0 && from <= n {
			return "a proof is not yet judged"
		}
		// Every try of the peer's this station counted (the payment is
		// the settling transaction, below) is buried: spec 4.6.
		for _, c := range sn.NetCredited {
			if c.Period == n && !s.buriedLocked(fc, c.Txid) {
				return "a credited try is not buried"
			}
		}
		if sn.NetCreditOwn > 0 || sn.NetCreditPeer > 0 || len(sn.NetReturnsWait) > 0 {
			from := uint64(0)
			for _, l := range [][]netCredit{sn.NetCredited, sn.NetCreditTaken} {
				for _, c := range l {
					if from == 0 || c.Period < from {
						from = c.Period
					}
				}
			}
			if n >= from {
				return "credit not yet granted, returned or stated"
			}
		}
		for _, r := range sn.NetReturns {
			if !r.Announced {
				return "a credit return is not yet announced"
			}
		}
	}
	return ""
}

// citedOpenLocked reports whether a flag or dispute cites period n and is
// still open: some period it cites is still in its dispute window, or n is
// the last reconciled period (a flag of the next could still make it a
// dispute).
func (s *Station) citedOpenLocked(now time.Time, n uint64) bool {
	var cited []uint64
	cites := false
	add := func(ps []uint64) {
		has := false
		for _, p := range ps {
			if p == n {
				has = true
			}
		}
		if has {
			cites = true
			cited = append(cited, ps...)
		}
	}
	add(s.snap.FlaggedN)
	for _, d := range s.snap.Disputes {
		var head struct {
			FlaggedPeriods []uint64 `json:"flagged_periods"`
		}
		if json.Unmarshal(d, &head) == nil {
			add(head.FlaggedPeriods)
		}
	}
	if !cites {
		return false
	}
	if n >= s.rec.Last() {
		return true
	}
	for _, p := range cited {
		if p >= n && s.disputeOpenLocked(p, now) {
			return true
		}
	}
	return false
}

// settlementPeriodLocked is the reconciled period of the settlement of leg
// at seq (0 when none is on file: everything depends on it).
func (s *Station) settlementPeriodLocked(leg, seq uint32) uint64 {
	for _, st := range s.snap.Settlements {
		if st.Leg == leg && st.Seq == seq {
			return st.Period
		}
	}
	return 0
}

// settlingTxLocked is the transaction that settled period n ("" when none
// is known at depth): under net-settle, the mined net transaction of the
// first final period from n on; else the first settlement on file at
// confirmation depth that pays for n or a later period.
func (s *Station) settlingTxLocked(n uint64) string {
	if s.c.NetSettle() {
		if s.role == contract.RolePayee {
			return "" // the payer half checks it (netThrough)
		}
		best := uint64(0)
		txid := ""
		for p, t := range s.snap.NetSettled {
			if p >= n && (best == 0 || p < best) {
				best, txid = p, t
			}
		}
		return txid
	}
	for _, st := range s.snap.Settlements {
		if st.Period >= n && (st.DepthAt != "" || st.Verified) && st.Txid != "" {
			return st.Txid
		}
	}
	return ""
}

// buriedLocked reports whether txid is buried at confirmation_depth plus
// the reorg margin plus the retention's blocks, by an SPV check against
// this station's headers now: a reorganization that removed it, or a chain
// that has not moved, fails it, whatever the clock says.
func (s *Station) buriedLocked(fc *floorCheck, txid string) bool {
	if ok, seen := fc.buried[txid]; seen {
		return ok
	}
	ok := s.buriedNowLocked(fc.ctx, txid)
	fc.buried[txid] = ok
	return ok
}

func (s *Station) buriedNowLocked(ctx context.Context, txid string) bool {
	if s.c.NetSettle() && s.role == contract.RolePayee {
		return true
	}
	id, err := chainhash.NewHashFromHex(txid)
	if err != nil {
		return false
	}
	beef, err := s.cfg.Chain.AtomicBEEF(ctx, *id)
	if err != nil {
		return false
	}
	depth := uint32(s.c.Settlement.ConfirmationDepth) + s.reorgMargin() + s.cfg.Policy.Retain.Blocks
	_, err = settle.VerifyAtomicBEEF(ctx, beef, id, s.cfg.Chain, depth)
	return err == nil
}

// collectLocked runs one collection.
func (s *Station) collectLocked(ctx context.Context) (uint64, error) {
	if s.c.NetSettle() && s.role == contract.RolePayer {
		s.noteNetDepthLocked(ctx)
	}
	old := s.ckptThroughLocked()
	fc := &floorCheck{ctx: ctx, now: s.now(), buried: map[string]bool{}}
	through := old
	for n := old + 1; n+collectKeepRecent <= s.rec.Last() && n-old <= maxCollectPerRun; n++ {
		ok, _ := s.pastFloorLocked(fc, n)
		if !ok {
			break
		}
		through = n
	}
	if s.c.NetSettle() && s.role == contract.RolePayer {
		s.netThrough = through // the paid half reads it (Sovereign)
	}
	if through == old {
		s.sweepLocked()
		return old, nil
	}
	if err := s.checkpointLocked(through); err != nil {
		return old, err
	}
	s.logLocked("collected", "evidence of periods %d to %d collected (retention %s, reorg margin %d blocks)", old+1, through, s.cfg.Policy.Retain, s.reorgMargin())
	return through, nil
}

// checkpointLocked collects the periods through: checkpoint, state, tee,
// sweep (in that order).
func (s *Station) checkpointLocked(through uint64) error {
	prevRef := s.snap.Ckpt
	var prev *ckptBody
	rec, err := reconcile.New(s.recCfg)
	if err != nil {
		return err
	}
	if prevRef != nil {
		if prev, err = readCkpt(sumDir(s.cfg.StatePath), prevRef, s.ch, nil); err != nil {
			return err
		}
		if err := rec.Import(prev.Rec); err != nil {
			return err
		}
	}
	body := ckptBody{Through: through, At: fmtTime(s.now())}
	if prev != nil {
		body.Periods = append(body.Periods, prev.Periods...)
	}
	for i := range s.ops {
		o := &s.ops[i]
		if o.K != opReconcile || o.N <= rec.Last() || o.N > through {
			continue
		}
		if o.N != rec.Last()+1 {
			return fmt.Errorf("checkpoint: period %d journalled after %d", o.N, rec.Last())
		}
		pe, err := s.sums.get(o.A)
		if err != nil {
			return err
		}
		qe, err := s.sums.get(o.B)
		if err != nil {
			return err
		}
		ps, err := storedSide(pe, nil)
		if err != nil {
			return err
		}
		qs, err := storedSide(qe, nil)
		if err != nil {
			return err
		}
		res, err := rec.Reconcile(o.N, uint32(o.H), ps, qs)
		if err != nil {
			return fmt.Errorf("checkpoint: period %d: %w", o.N, err)
		}
		floor, _ := s.rateLocked(res.Summary)
		cp := ckptPeriod{N: o.N, Hash: hex.EncodeToString(res.Hash[:]), Root: hex.EncodeToString(res.UsageRoot[:]), Floor: floor}
		for _, st := range s.snap.Settlements {
			if st.Period != o.N {
				continue
			}
			if h, err := res.Summary.WithSeq(st.Seq).Hash(); err == nil {
				if cp.Seqs == nil {
					cp.Seqs = map[uint32]string{}
				}
				cp.Seqs[st.Seq] = hex.EncodeToString(h[:])
			}
		}
		body.Periods = append(body.Periods, cp)
	}
	if rec.Last() != through {
		return fmt.Errorf("checkpoint: the journal reconciles through %d, not %d", rec.Last(), through)
	}
	if body.Rec, err = rec.Export(); err != nil {
		return err
	}
	body.Meter = s.m.Export()
	sn := &s.snap
	body.NetBase, body.NetCreditOwn, body.NetCreditPeer, body.NetCreditTotal = sn.NetBase, sn.NetCreditOwn, sn.NetCreditPeer, sn.NetCreditTotal
	body.NetReturnedSat, body.NetCreditReturned, body.FloorSat, body.LateSat = sn.NetReturnedSat, sn.NetCreditReturned, sn.FloorSat, sn.LateSat
	body.ForgivenSat = sn.Forgiven.Sat
	bb, err := json.Marshal(body)
	if err != nil {
		return err
	}
	bs := sha256.Sum256(bb)
	head, err := canon.Marshal(ckptHead{BodyBytes: len(bb), BodySHA256: hex.EncodeToString(bs[:]), ChannelID: s.ch.String(), Role: string(s.role), Through: through, Type: ckptType})
	if err != nil {
		return err
	}
	sig, err := keys.SignCheckpoint(s.cfg.Deriver, s.ch, head)
	if err != nil {
		return err
	}
	fb, err := json.Marshal(ckptFile{Head: head, Sig: hex.EncodeToString(sig), Body: bb})
	if err != nil {
		return err
	}
	fs := sha256.Sum256(fb)
	ref := &ckptRef{Hash: hex.EncodeToString(fs[:]), Bytes: len(fb), Through: through}
	dir := sumDir(s.cfg.StatePath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	if err := enforce.AtomicWrite(filepath.Join(dir, ref.Hash), fb, 0o600); err != nil {
		return err
	}
	if s.collectHook != nil {
		if err := s.collectHook(); err != nil {
			return err
		}
	}
	// The journal without what the checkpoint holds: every meter entry (the
	// meter's state is in it, as of now) and the collected periods'
	// reconciliations.
	oldOps := s.ops
	kept := make([]op, 0, len(s.ops))
	for _, o := range s.ops {
		switch {
		case o.K == opIngest || o.K == opMeterClose:
		case o.K == opReconcile && o.N <= through:
		default:
			kept = append(kept, o)
		}
	}
	oldNet, oldNetAt := s.snap.NetSettled, s.snap.NetSettledAt
	// Own summaries of collected periods: kept to send again to a peer
	// that has not reconciled them (ownKeep), and a settlement at depth
	// for a later period says the peer has.
	oldOwn := s.snap.Own
	s.snap.Own = make(map[uint64]json.RawMessage, len(oldOwn))
	for k, v := range oldOwn {
		if k > through {
			s.snap.Own[k] = v
		}
	}
	s.ops, s.snap.Ckpt = kept, ref
	if len(oldNet) > 0 {
		s.snap.NetSettled = map[uint64]string{}
		for p, t := range oldNet {
			if p > through {
				s.snap.NetSettled[p] = t
			}
		}
	}
	if len(oldNetAt) > 0 {
		s.snap.NetSettledAt = map[uint64]string{}
		for p, t := range oldNetAt {
			if p > through {
				s.snap.NetSettledAt[p] = t
			}
		}
	}
	if err := s.durableLocked(); err != nil {
		s.ops, s.snap.Ckpt, s.snap.NetSettled, s.snap.NetSettledAt, s.snap.Own = oldOps, prevRef, oldNet, oldNetAt, oldOwn
		return err
	}
	// The tee is compacted only once the state names the checkpoint: a
	// failed save leaves the tee whole. A failed compaction (or a crash
	// before it) leaves the tee holding more than the checkpoint, never
	// less; the next collection compacts it.
	if s.tee != nil {
		if err := s.teeCompactLocked(through, body.Rec); err != nil {
			s.logOnceLocked("tee compact", "error", "tee compaction through period %d: %v (the tee keeps the periods until the next collection)", through, err)
		}
	}
	for p := range s.results {
		if p < through {
			delete(s.results, p)
		}
	}
	s.sweepLocked()
	return nil
}

// sweepLocked removes every file of the pages directory the saved state
// does not name: summaries and readings of collected periods, an older
// checkpoint, and whatever a crash left between a write and the save that
// would have named it. Run only after a save (or at restore): the state on
// file then names what the state in memory names.
func (s *Station) sweepLocked() {
	if s.cfg.StatePath == "" {
		return
	}
	dir := sumDir(s.cfg.StatePath)
	ents, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	keep := s.sumRefsLocked()
	for h := range s.snap.SumOrphans {
		keep[h] = true
	}
	if s.snap.Ckpt != nil {
		keep[s.snap.Ckpt.Hash] = true
	}
	for _, e := range ents {
		name := e.Name()
		if keep[name] || e.IsDir() {
			continue
		}
		if len(name) != 64 && !strings.HasPrefix(name, ".") {
			continue // not ours
		}
		if err := os.Remove(filepath.Join(dir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			s.logOnceLocked("sweep", "error", "remove %s: %v", name, err)
		}
	}
}

// restoreCkptLocked puts a checkpoint's cores in place before the journal
// replays.
func (s *Station) restoreCkptLocked(ref *ckptRef) error {
	if ref == nil {
		return nil
	}
	pub := s.cfg.Deriver.IdentityKey()
	body, err := readCkpt(sumDir(s.cfg.StatePath), ref, s.ch, pub)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrState, err)
	}
	if err := s.rec.Import(body.Rec); err != nil {
		return fmt.Errorf("%w: %v", ErrState, err)
	}
	if body.Meter != nil {
		if err := s.m.Import(body.Meter); err != nil {
			return fmt.Errorf("%w: %v", ErrState, err)
		}
	}
	return nil
}

// RetentionFlags registers the evidence retention flags (bflow-payer,
// bflow-payee) on fs; apply reads them into a Policy after fs.Parse.
func RetentionFlags(fs *flag.FlagSet) (apply func(*Policy) error) {
	retain := fs.String("evidence-retain", "0", "how long a period's evidence (both signed summaries, every page, the readings behind them) is kept past the floor of the channel's specification (dispute window passed, settling transaction buried at confirmation_depth plus -reorg-margin blocks of this station's headers, nothing open that cites it): 0 collects at the floor; a block count such as 144b adds burial; a duration such as 720h or 30d adds time after the dispute window; forever keeps everything")
	every := fs.Duration("evidence-collect-every", DefaultCollectEvery, "how often the evidence collector runs (0: the default; negative: never)")
	margin := fs.Uint("reorg-margin", DefaultReorgMargin, "blocks past confirmation_depth a period's settling transaction must be buried before its evidence is collected (at least 6)")
	return func(p *Policy) error {
		r, err := ParseRetention(*retain)
		if err != nil {
			return err
		}
		if *margin < MinReorgMargin || *margin > 1_000 {
			return fmt.Errorf("-reorg-margin %d: want 6 to 1000", *margin)
		}
		p.Retain, p.CollectEvery, p.ReorgMargin = r, *every, uint32(*margin)
		return nil
	}
}
