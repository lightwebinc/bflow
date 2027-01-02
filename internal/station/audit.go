package station

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/lane"
	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/reconcile"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/summary"
)

// The audit: a reader that holds no key checks, from
// the chain and from the summaries both parties signed, that what a channel
// settled is what it metered. It reads a station's state file and never
// writes it, and it asks the chain only for transactions and proofs.
//
// What it takes from the state file is a claim, checked as follows:
//
//   - the contract: every settlement's payload must carry its hash;
//   - the two signed METER_SUMMARY envelopes of each reconciled period: each
//     signature is verified under the contract's payer or payee key, and the
//     periods are reconciled again from them, in order;
//   - the settlement txids: each transaction is read from the chain and
//     SPV-verified to the contract's confirmation depth.
//
// Amounts, the chain of legs and the usage roots are then read from the
// mined transactions alone.

// ErrAudit is an audit that could not be run (a bad state file, a schedule
// not held, a chain that does not answer). What an audit finds wrong is not
// an error: it is a finding in the report.
var ErrAudit = errors.New("station: audit")

// AuditChain is what an audit asks of a chain: headers and proofs. It never
// submits.
type AuditChain interface {
	chaintracker.ChainTracker
	AtomicBEEF(ctx context.Context, txid chainhash.Hash) ([]byte, error)
}

// AuditConfig configures Audit.
type AuditConfig struct {
	// StatePath is a payer's or a payee's state file. It is read once and
	// never written.
	StatePath string
	// Schedules are the rate schedules the contract names.
	Schedules map[string]*summary.Schedule
	Chain     AuditChain
}

// AuditLine is one settlement as the chain shows it.
type AuditLine struct {
	Leg  uint32 `json:"leg"`
	Seq  uint32 `json:"seq"`
	Txid string `json:"txid"`
	// Kind: commitment (the leg ended here and the rest went to the payer),
	// reanchor (the rest is the next leg, output 1) or close.
	Kind          string `json:"kind"`
	BlockHeight   uint32 `json:"block_height"`
	Confirmations uint32 `json:"confirmations"`
	// InputSat is the leg's deposit: the value of the output the settlement
	// spends, read from a verified transaction.
	InputSat uint64 `json:"input_sat"`
	Out0Sat  uint64 `json:"out0_sat"`
	// NextLegSat is output 1 of a re-anchor: the next leg's deposit.
	NextLegSat uint64 `json:"next_leg_sat,omitempty"`
	FeeSat     uint64 `json:"fee_sat"`
	// PaidSat is every out0 through this settlement less the credit
	// returned before it: the cumulative paid, which the commitment
	// settled carries.
	PaidSat uint64 `json:"paid_sat"`
	// ReturnedSat is the unused prepaid credit returned with this
	// settlement: a credit refund proven on chain that spends its
	// output 0.
	ReturnedSat uint64 `json:"returned_sat,omitempty"`
	// Period is the reconciled period whose summary the payload hashes (0:
	// the empty opening summary), and FloorSat that summary's rating.
	Period    uint64 `json:"period"`
	FloorSat  uint64 `json:"floor_sat"`
	UsageRoot string `json:"usage_root"`
	// Collected: the period was collected; its root and floor were checked
	// against the station's signed checkpoint.
	Collected bool `json:"collected,omitempty"`
}

// AuditReport is the result of Audit.
type AuditReport struct {
	Channel      string `json:"channel"`
	Role         string `json:"role"` // whose state file was read
	ContractHash string `json:"contract_hash"`
	Depth        uint32 `json:"confirmation_depth"`
	// Periods is the count of periods reconciled again from the signed
	// summaries, and Flagged how many of them diverged beyond tolerance.
	// CollectedThrough: the periods 1 to it were collected by the station
	// (their evidence discarded past the floor of section 4.6): they are
	// not reconciled again; their usage roots and floors come from the
	// station's signed checkpoint, and the reconciliation of the later
	// periods starts from its state.
	CollectedThrough uint64      `json:"collected_through,omitempty"`
	Periods          uint64      `json:"periods"`
	Flagged          uint64      `json:"flagged"`
	Settlements      []AuditLine `json:"settlements"`
	// PaidSat is what the settlements paid, net of the credit returned
	// (ReturnedSat).
	PaidSat     uint64 `json:"paid_sat"`
	ReturnedSat uint64 `json:"returned_sat,omitempty"`
	// FloorSat is the rating of the latest reconciled summary: what the
	// meters say is owed. PrepayCapSat is how far above the floor a
	// commitment may go.
	FloorSat     uint64 `json:"floor_sat"`
	PrepayCapSat uint64 `json:"prepay_cap_sat"`
	// UnsettledLegs are legs the state file records as ended with nothing
	// settled, between two settlements: no transaction of theirs is on
	// file, so the audit follows none (their deposit went back to the payer
	// by refund, which the audit does not look for).
	UnsettledLegs []uint32 `json:"unsettled_legs,omitempty"`
	// Net credit (a net-settle paying half's state file): the credit open
	// at the peer and what it returned, and the peer's credit open here
	// and what was returned of it.
	NetCreditOpenSat         uint64 `json:"net_credit_open_sat,omitempty"`
	NetCreditReturnedSat     uint64 `json:"net_credit_returned_sat,omitempty"`
	NetCreditOwedSat         uint64 `json:"net_credit_owed_sat,omitempty"`
	NetCreditReturnedPeerSat uint64 `json:"net_credit_returned_peer_sat,omitempty"`
	// Findings is everything that did not check. Empty: the settlements
	// match what was metered.
	Findings []string `json:"findings"`
	// Notes is what the state file cannot tell. A note is no fault, and OK
	// does not count it.
	Notes []string `json:"notes,omitempty"`
}

// OK reports an audit with no finding. An audit that found no settlement to
// check also has none: see Empty.
func (r *AuditReport) OK() bool { return len(r.Findings) == 0 }

// Empty reports an audit that checked no settlement and found nothing: the
// state file records none. Nothing was proven on chain, and that is not a pass.
func (r *AuditReport) Empty() bool { return len(r.Settlements) == 0 && len(r.Findings) == 0 }

func (r *AuditReport) find(format string, a ...any) {
	r.Findings = append(r.Findings, fmt.Sprintf(format, a...))
}

// auditState is a state file's contract and its reconciled periods, rebuilt
// from the signed summaries with every signature verified.
type auditState struct {
	sf      *stateFile
	c       *contract.Contract
	hash    [32]byte
	sched   map[string]*summary.Schedule
	results map[uint64]*reconcile.Result
	last    uint64
	flagged uint64
	// collected: periods 1 to it were collected; ckpt what the station's
	// checkpoint says each settled.
	collected uint64
	ckpt      map[uint64]ckptPeriod
	ckptFloor uint64
	// owed are the returns of owed credit: the payee's records, or what the
	// payer's journal holds (payerReturns).
	owed []OwedReturn
	// refundIn counts the inputs of each leg's proven credit refund.
	refundIn map[uint32]int
}

func loadAudit(path string, schedules map[string]*summary.Schedule) (*auditState, error) {
	sf, err := readState(path)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrAudit, err)
	}
	c, err := contract.Decode(sf.Contract)
	if err != nil {
		return nil, fmt.Errorf("%w: contract: %w", ErrAudit, err)
	}
	if err := c.Validate(); err != nil {
		return nil, fmt.Errorf("%w: contract: %w", ErrAudit, err)
	}
	hash, err := c.Hash()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrAudit, err)
	}
	payerKey, err := c.PayerKey()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrAudit, err)
	}
	payeeKey, err := c.PayeeKey()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrAudit, err)
	}
	sched := map[string]*summary.Schedule{}
	refs := []string{c.Pricing.RateScheduleRef}
	for _, sg := range c.Segments {
		refs = append(refs, sg.RateScheduleRef)
	}
	for _, r := range refs {
		sc, ok := schedules[r]
		if !ok {
			return nil, fmt.Errorf("%w: rate schedule %s not held", ErrAudit, r)
		}
		if err := sc.CheckContract(c); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrAudit, err)
		}
		sched[r] = sc
	}
	rec, err := reconcile.New(reconcile.Config{Contract: c, Schedules: sched})
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrAudit, err)
	}
	a := &auditState{sf: sf, c: c, hash: hash, sched: sched, results: map[uint64]*reconcile.Result{}, owed: sf.Snap.Owed}
	if sf.Role == string(contract.RolePayer) {
		a.owed = payerReturns(sf)
	}
	if ref := sf.Snap.Ckpt; ref != nil {
		signer, err := signerKey(c, sf.Role)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrAudit, err)
		}
		ch, err := c.Channel()
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrAudit, err)
		}
		body, err := readCkpt(sumDir(path), ref, ch, signer)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrAudit, err)
		}
		if err := rec.Import(body.Rec); err != nil {
			return nil, fmt.Errorf("%w: checkpoint: %w", ErrAudit, err)
		}
		a.collected, a.last, a.ckpt = body.Through, body.Through, map[uint64]ckptPeriod{}
		for _, p := range body.Periods {
			a.ckpt[p.N] = p
		}
		if p, ok := a.ckpt[body.Through]; ok {
			a.ckptFloor = p.Floor
		}
	}
	var v lane.Verifier
	// Every page of a summary that came in pages is checked the same way.
	sums := sumStore{dir: sumDir(path)}
	side := func(env json.RawMessage, who string, key []byte) (reconcile.Side, error) {
		env, err := sums.get(env)
		if err != nil {
			return reconcile.Side{}, fmt.Errorf("the %s's summary: %w", who, err)
		}
		return storedSide(env, func(e *lane.Envelope) error {
			pub, err := v.Verify(e)
			if err != nil {
				return fmt.Errorf("the %s's summary: %w", who, err)
			}
			if e.Type != lane.TypeMeterSummary || e.ChannelID != c.ChannelID || hex.EncodeToString(pub.Compressed()) != hex.EncodeToString(key) {
				return fmt.Errorf("the %s's summary is not a METER_SUMMARY of this channel signed by the %s", who, who)
			}
			return nil
		})
	}
	for _, o := range sf.Ops {
		if o.K != opReconcile {
			continue
		}
		if o.N != a.last+1 {
			return nil, fmt.Errorf("%w: period %d reconciled after period %d", ErrAudit, o.N, a.last)
		}
		ps, err := side(o.A, "payer", payerKey.Compressed())
		if err != nil {
			return nil, fmt.Errorf("%w: period %d: %w", ErrAudit, o.N, err)
		}
		qs, err := side(o.B, "payee", payeeKey.Compressed())
		if err != nil {
			return nil, fmt.Errorf("%w: period %d: %w", ErrAudit, o.N, err)
		}
		res, err := rec.Reconcile(o.N, o.H, ps, qs)
		if err != nil {
			return nil, fmt.Errorf("%w: period %d: %w", ErrAudit, o.N, err)
		}
		a.results[o.N] = res
		a.last = o.N
		if len(res.Flags) > 0 {
			a.flagged++
		}
	}
	return a, nil
}

// summaryOf is the summary a commitment of seq hashed when its hash is want:
// a reconciled period's, or the empty opening summary (period 0).
func (a *auditState) summaryOf(seq uint32, want [32]byte) (*summary.Summary, uint64, bool) {
	try := func(sm *summary.Summary) (*summary.Summary, bool) {
		w := sm.WithSeq(seq)
		h, err := w.Hash()
		return w, err == nil && h == want
	}
	for n := a.last; n > a.collected; n-- {
		if w, ok := try(a.results[n].Summary); ok {
			return w, n, true
		}
	}
	if w, ok := try(summary.Empty(a.c, 1)); ok {
		return w, 0, true
	}
	return nil, 0, false
}

func (a *auditState) rate(sm *summary.Summary) (uint64, error) {
	sc, ok := a.sched[sm.RateScheduleRef]
	if !ok {
		return 0, fmt.Errorf("rate schedule %s not held", sm.RateScheduleRef)
	}
	return summary.Rate(sm, sc)
}

// Audit checks a channel's settlements against the chain and the signed
// summaries. It returns an error only when it could not run; what it finds
// wrong is in the report.
func Audit(ctx context.Context, cfg AuditConfig) (*AuditReport, error) {
	if cfg.Chain == nil {
		return nil, fmt.Errorf("%w: no chain", ErrAudit)
	}
	a, err := loadAudit(cfg.StatePath, cfg.Schedules)
	if err != nil {
		return nil, err
	}
	depth := uint32(a.c.Settlement.ConfirmationDepth)
	r := &AuditReport{
		Channel: a.c.ChannelID, Role: a.sf.Role, ContractHash: hex.EncodeToString(a.hash[:]), Depth: depth,
		Periods: a.last - a.collected, CollectedThrough: a.collected, Flagged: a.flagged, PrepayCapSat: a.c.Settlement.PrepayCapSat, Findings: []string{},
		NetCreditOpenSat: a.sf.Snap.NetCreditOwn, NetCreditReturnedSat: a.sf.Snap.NetCreditReturned,
		NetCreditOwedSat: a.sf.Snap.NetCreditPeer, NetCreditReturnedPeerSat: a.sf.Snap.NetReturnedSat,
	}
	if a.last > 0 && a.last == a.collected {
		r.FloorSat = a.ckptFloor
	} else if a.last > 0 {
		if r.FloorSat, err = a.rate(a.results[a.last].Summary); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrAudit, err)
		}
	}
	verified := func(id chainhash.Hash) (*settle.Proof, error) {
		beef, err := cfg.Chain.AtomicBEEF(ctx, id)
		if err != nil {
			return nil, err
		}
		return settle.VerifyAtomicBEEF(ctx, beef, &id, cfg.Chain, depth)
	}
	var (
		prev     *transaction.Transaction // the settlement before, when it was a re-anchor
		prevLeg  uint32
		prevSeq  uint32
		closed   bool
		allBack  uint32 // the last leg that ended with no unused credit kept
		unread   bool   // a settlement on file could not be read: already a finding
		seenTxid = map[string]bool{}
	)
	// Credit refunds of legs that ended with nothing settled (seq 0): the
	// credit an earlier roll carried, returned before the next leg's
	// settlements count on the lower base.
	applied := map[int]bool{}
	nothing := func(before uint32) {
		for k, cr := range a.sf.Snap.Credits {
			if cr.Seq != 0 || !cr.Sent || cr.Txid == "" || applied[k] || cr.Leg >= before || a.isReturn(cr) {
				continue
			}
			applied[k] = true
			back := a.creditOfNothing(r, cr, verified)
			r.PaidSat -= min(back, r.PaidSat)
			r.ReturnedSat += back
		}
	}
	// Credit owed back and returned later (CREDIT_RETURNED): proven to depth
	// and paying its refund in output 0. Its inputs may be any coin of the
	// payee's (the payer's key it pays has no other payment). One that is not
	// late lowered the base the next leg's settlements count on.
	ownBack := map[int]bool{}
	owedBack := func(before uint32) {
		for k, o := range a.owed {
			if ownBack[k] || o.Leg >= before || (o.Late && before != math.MaxUint32) {
				continue
			}
			if !o.Announced {
				if before == math.MaxUint32 {
					r.find("leg %d: the owed credit return %d (%.12s) is not mined to depth and announced yet", o.Leg, o.N, o.Txid)
				}
				continue
			}
			ownBack[k] = true
			back := a.owedReturned(r, o, verified)
			r.PaidSat -= min(back, r.PaidSat)
			r.ReturnedSat += back
		}
	}
	payer := a.sf.Role == string(contract.RolePayer)
	for _, cr := range a.sf.Snap.Credits {
		if cr.UnreturnedSat > 0 {
			r.find("leg %d: %d sat of unused prepaid credit was written off, not returned to the payer (%s)", cr.Leg, cr.UnreturnedSat, cr.Why)
		}
	}
	for i, st := range a.sf.Snap.Settlements {
		if st.Lost != "" {
			if id, err := chainhash.NewHashFromHex(st.Lost); err != nil {
				r.find("leg %d: its settlement of seq %d (%.12s, %d sat) is recorded as never mined without proof: %s", st.Leg, st.Seq, st.Txid, st.Out0Sat, st.Lost)
			} else if _, err := verified(*id); err != nil {
				r.find("leg %d: the refund %.12s said to have taken the leg is not proven on chain to depth %d: %v", st.Leg, st.Lost, depth, err)
			}
			prev = nil
			continue
		}
		nothing(st.Leg)
		owedBack(st.Leg)
		name := fmt.Sprintf("settlement %d (leg %d seq %d, %.12s)", i+1, st.Leg, st.Seq, st.Txid)
		if closed {
			r.find("%s: recorded after the close", name)
		}
		if seenTxid[st.Txid] {
			r.find("%s: the same transaction is recorded twice", name)
			continue
		}
		seenTxid[st.Txid] = true
		if i > 0 && (st.Leg < prevLeg || (st.Leg == prevLeg)) {
			r.find("%s: leg %d does not follow leg %d", name, st.Leg, prevLeg)
		}
		id, err := chainhash.NewHashFromHex(st.Txid)
		if err != nil {
			r.find("%s: bad txid", name)
			prev, unread = nil, true
			continue
		}
		proof, err := verified(*id)
		if err != nil {
			r.find("%s: not proven on chain to depth %d: %v", name, depth, err)
			prev, unread = nil, true
			prevLeg, prevSeq = st.Leg, st.Seq
			continue
		}
		tx := proof.Tx
		line := AuditLine{Leg: st.Leg, Seq: st.Seq, Txid: st.Txid, Kind: "commitment", BlockHeight: proof.BlockHeight, Confirmations: proof.Confirmations}
		if len(tx.Inputs) != 1 || len(tx.Outputs) < 1 || len(tx.Outputs) > 2 || tx.Inputs[0].SourceTXID == nil || tx.Outputs[0].LockingScript == nil {
			r.find("%s: not a settlement: %d inputs, %d outputs", name, len(tx.Inputs), len(tx.Outputs))
			prev, unread = nil, true
			prevLeg, prevSeq = st.Leg, st.Seq
			continue
		}
		_, p, err := settle.DecodeTokenLock(*tx.Outputs[0].LockingScript)
		if err != nil {
			r.find("%s: output 0 is not a commitment token: %v", name, err)
			prev, unread = nil, true
			prevLeg, prevSeq = st.Leg, st.Seq
			continue
		}
		if p.ContractHash != a.hash {
			r.find("%s: the payload names contract %x, not this one", name, p.ContractHash[:6])
		}
		if p.Seq != st.Seq {
			r.find("%s: the payload carries seq %d", name, p.Seq)
		}
		if i > 0 && p.Seq != settle.SeqClose && p.Seq <= prevSeq {
			r.find("%s: seq %d does not follow seq %d", name, p.Seq, prevSeq)
		}
		// The input: output 1 of the re-anchor before, or a funding
		// transaction proven on its own.
		in := tx.Inputs[0]
		spendsPrev := prev != nil && *in.SourceTXID == *prev.TxID() && in.SourceTxOutIndex == channel.ReanchorVout
		// The legs between the re-anchor before and this settlement that
		// the file records as ended with nothing settled: the leg the
		// re-anchor made was frozen with no commitment on it, and this
		// settlement is of a leg funded anew.
		var unsettled []uint32
		if prev != nil && !spendsPrev {
			for k := prevLeg + 1; k < st.Leg; k++ {
				li := a.sf.Snap.Legs[k]
				if li == nil || li.SettledSeq != 0 || li.SettleTxid != "" || (li.State != "settled" && li.State != "refunded") {
					unsettled = nil
					break
				}
				unsettled = append(unsettled, k)
			}
		}
		switch {
		case spendsPrev:
			line.InputSat = prev.Outputs[channel.ReanchorVout].Satoshis
			if st.Leg != prevLeg+1 {
				r.find("%s: leg %d after the re-anchor of leg %d", name, st.Leg, prevLeg)
			}
		case prev != nil && len(unsettled) == 0:
			r.find("%s: does not spend output %d of the re-anchor before it (%.12s)", name, channel.ReanchorVout, prev.TxID().String())
			if st.Leg != prevLeg+1 {
				r.find("%s: leg %d after the re-anchor of leg %d", name, st.Leg, prevLeg)
			}
		default:
			r.UnsettledLegs = append(r.UnsettledLegs, unsettled...)
			fp, err := verified(*in.SourceTXID)
			switch {
			case err != nil:
				r.find("%s: its funding %.12s is not proven on chain to depth %d: %v", name, in.SourceTXID.String(), depth, err)
			case int(in.SourceTxOutIndex) >= len(fp.Tx.Outputs):
				r.find("%s: its funding %.12s has no output %d", name, in.SourceTXID.String(), in.SourceTxOutIndex)
			default:
				line.InputSat = fp.Tx.Outputs[in.SourceTxOutIndex].Satoshis
			}
		}
		line.Out0Sat = tx.Outputs[0].Satoshis
		out := line.Out0Sat
		prev = nil
		switch {
		case p.Seq == settle.SeqClose:
			line.Kind, closed = "close", true
			if len(tx.Outputs) == 2 {
				out += tx.Outputs[1].Satoshis
			}
		case len(tx.Outputs) == 2:
			// Output 1 of a commitment pays the rest to the payer's change
			// key (P2PKH); of a re-anchor it is the next leg's 2-of-2.
			out += tx.Outputs[1].Satoshis
			if !tx.Outputs[1].LockingScript.IsP2PKH() {
				line.Kind, line.NextLegSat, prev = "reanchor", tx.Outputs[1].Satoshis, tx
			}
		}
		if line.InputSat != 0 {
			if out > line.InputSat {
				r.find("%s: pays out %d sat of a %d sat input", name, out, line.InputSat)
			} else {
				line.FeeSat = line.InputSat - out
			}
		}
		if line.Out0Sat != st.Out0Sat {
			r.find("%s: output 0 is %d sat on chain, %d sat on file", name, line.Out0Sat, st.Out0Sat)
		}
		r.PaidSat += line.Out0Sat
		line.PaidSat = r.PaidSat
		// What a lost settlement would have paid is counted by the
		// cumulative, and was never paid.
		counted := satAdd(r.PaidSat, a.lostBefore(st.Leg))
		if counted != st.Cumulative {
			r.find("%s: %d sat paid on chain through it, cumulative %d sat on file", name, counted, st.Cumulative)
		}
		returned := a.creditReturned(r, name, st, verified)
		// The payload against the signed summaries.
		line.UsageRoot = hex.EncodeToString(p.UsageRoot[:])
		sm, period, ok := a.summaryOf(p.Seq, p.SummaryHash)
		if cp, held := a.ckpt[st.Period]; !ok && held && st.Period <= a.collected {
			// A collected period: its summaries are gone; the checkpoint
			// says what it settled.
			line.Period, line.FloorSat, line.Collected = st.Period, cp.Floor, true
			if hex.EncodeToString(p.UsageRoot[:]) != cp.Root {
				r.find("%s: the payload's usage root is not collected period %d's", name, st.Period)
			}
			if h, ok := cp.Seqs[p.Seq]; !ok || h != hex.EncodeToString(p.SummaryHash[:]) {
				r.find("%s: the payload's summary hash %x is not collected period %d's under seq %d", name, p.SummaryHash[:6], st.Period, p.Seq)
			}
			switch {
			case counted < cp.Floor:
				r.find("%s: %d sat paid through it, below the %d sat metered through period %d", name, counted, cp.Floor, st.Period)
			case counted-cp.Floor > a.c.Settlement.PrepayCapSat+a.lateBefore(st.Leg) && !zeroOwedCloseLine(p.Seq, counted, line.Out0Sat, cp.Floor):
				r.find("%s: %d sat paid through it, more than the %d sat metered through period %d plus the prepay cap %d and %d sat of late owed returns", name, r.PaidSat, cp.Floor, st.Period, a.c.Settlement.PrepayCapSat, a.lateBefore(st.Leg))
			}
		} else if !ok {
			r.find("%s: the payload's summary hash %x is no reconciled period's", name, p.SummaryHash[:6])
		} else {
			line.Period = period
			root, err := sm.UsageRoot()
			if err != nil || root != p.UsageRoot {
				r.find("%s: the payload's usage root is not period %d's", name, period)
			}
			floor, err := a.rate(sm)
			if err != nil {
				return nil, fmt.Errorf("%w: %w", ErrAudit, err)
			}
			line.FloorSat = floor
			switch {
			case counted < floor:
				r.find("%s: %d sat paid through it, below the %d sat metered through period %d", name, counted, floor, period)
			case counted-floor > a.c.Settlement.PrepayCapSat+a.lateBefore(st.Leg) && !zeroOwedCloseLine(p.Seq, counted, line.Out0Sat, floor):
				r.find("%s: %d sat paid through it, more than the %d sat metered through period %d plus the prepay cap %d and %d sat of late owed returns", name, r.PaidSat, floor, period, a.c.Settlement.PrepayCapSat, a.lateBefore(st.Leg))
			}
		}
		line.ReturnedSat = returned
		r.PaidSat -= min(returned, r.PaidSat)
		r.ReturnedSat += returned
		r.Settlements = append(r.Settlements, line)
		if payer && r.PaidSat <= satAdd(line.FloorSat, a.keepsAtMost(st.Leg, st.Seq)+a.lateBefore(st.Leg)) {
			allBack = st.Leg
		}
		prevLeg, prevSeq = st.Leg, st.Seq
	}
	nothing(math.MaxUint32)
	owedBack(math.MaxUint32)
	a.creditUnsent(r)
	a.creditOwed(r, allBack, unread)
	late := a.lateNotTaken(r)
	lost := a.lostCounted(r, unread)
	if !unread {
		a.unpaidAtEnd(r, satAdd(lost, late))
	}
	return r, nil
}

// lostCounted reports what lost settlements would have paid where the
// cumulative still counts it, and returns it: a finding, or a note when the
// channel has paid all that was metered even so.
func (a *auditState) lostCounted(r *AuditReport, unread bool) uint64 {
	lost := a.lostBefore(math.MaxUint32)
	if lost > 0 && !unread && r.PaidSat >= r.FloorSat {
		r.Notes = append(r.Notes, fmt.Sprintf("a settlement of %d sat was never mined, and the payer's refund took its deposit; credit kept since has made it up: %d sat are paid of the %d sat metered", lost, r.PaidSat, r.FloorSat))
	} else if lost > 0 {
		r.find("%d sat counts as settled and was never paid: the payer's refund took the deposit of a leg whose settlement was never mined", lost)
	}
	return lost
}

// creditOwed finds the unused prepaid credit still owed back to the payer: the
// credits on file as owed, the newest first, and together no more than what
// was paid above the metered floor. Service since a credit was recorded uses
// it up. allBack is the last leg that ended with no unused credit kept;
// unread says that not every settlement could be read, and the records stand
// as they are.
func (a *auditState) creditOwed(r *AuditReport, allBack uint32, unread bool) {
	payer := a.sf.Role == string(contract.RolePayer)
	above := r.PaidSat - min(r.PaidSat, r.FloorSat)
	if n := len(r.Settlements); n > 0 {
		l := r.Settlements[n-1]
		if zeroOwedCloseLine(l.Seq, satAdd(l.PaidSat, a.lostBefore(l.Leg)), l.Out0Sat, l.FloorSat) {
			above -= min(above, channel.CloseTokenSat) // the payee's own
		}
	}
	left := above
	if payer {
		left = r.PaidSat - min(r.PaidSat, r.FloorSat) // keepsAtMost allows for the token
	}
	var found uint64
	for _, cr := range slices.Backward(a.sf.Snap.Credits) {
		owed := cr.OwedSat
		if owed == 0 {
			continue
		}
		if !unread {
			// What the payer found short: the payee returns it with a later
			// settlement too, and no message names the earlier leg. What was
			// paid in all says whether it is still out.
			if payer && (cr.Leg < allBack || left <= a.keepsAtMost(cr.Leg, cr.Seq)) {
				continue
			}
			owed = min(owed, left)
			left -= owed
		}
		if owed == 0 {
			r.Notes = append(r.Notes, fmt.Sprintf("leg %d: %d sat on file as credit owed back are counted with a later leg, or have been used up by later service", cr.Leg, cr.OwedSat))
			continue
		}
		found = satAdd(found, owed)
		r.find("leg %d: %d sat of unused prepaid credit is still owed back to the payer", cr.Leg, owed)
	}
	if above -= min(above, found); above == 0 || unread || len(r.Settlements) == 0 {
		return
	}
	// The rest is small, and each side's file says something else of it: the
	// payee's what it is, the payer's only that it is not too much.
	last := r.Settlements[len(r.Settlements)-1]
	switch {
	case payer && found == 0 && allBack == last.Leg:
		r.Notes = append(r.Notes, fmt.Sprintf("leg %d: the payee kept %d sat above what was metered. It may keep up to %d sat of a credit it returned (the refund's fee and dust), so this file cannot tell whether it still owes them: the payee's file can", last.Leg, above, a.keepsAtMost(last.Leg, 0)))
	case !payer:
		if n := len(a.sf.Snap.Credits); n > 0 && a.sf.Snap.Credits[n-1].DustSat > 0 {
			cr := a.sf.Snap.Credits[n-1]
			r.Notes = append(r.Notes, fmt.Sprintf("leg %d: the payee kept %d sat of unused prepaid credit, too little to send back (below %d sat)", cr.Leg, min(above, cr.DustSat), channel.DustSat))
		}
	}
}

// creditUnsent names the settlements on a payee's file whose credit refund
// the chain has not taken yet. Such a settlement is not among the ones
// checked. On a closed channel that is a finding: the payer is still owed the
// credit. On an open one it is a note: the payee is at it.
func (a *auditState) creditUnsent(r *AuditReport) {
	for _, p := range a.sf.Snap.Unbroadcast {
		what := ""
		switch {
		case p.CreditWait:
			what = "a refund of unused prepaid credit is not built yet (a token it may spend could not be read), so its amount is not known"
		case p.Refund != nil && !p.Refund.Sent:
			what = fmt.Sprintf("its refund of %d sat of unused prepaid credit to the payer is not recorded as taken by the chain yet", p.Refund.RefundSat)
		default:
			continue
		}
		what = fmt.Sprintf("leg %d: its settlement is not checked here: %s. Keep the payee running, and audit again", p.Leg, what)
		if a.sf.Snap.Closed {
			r.find("%s", what)
		} else {
			r.Notes = append(r.Notes, what)
		}
	}
}

// payerReturns is the owed credit returned to the payer whose state file sf
// is (CREDIT_RETURNED): each was verified to the payer's own key and depth
// when it was taken, and its message is in the journal. The credit record
// alone looks like the refund of a leg that ended with nothing settled, and
// does not say whether the return was late.
func payerReturns(sf *stateFile) []OwedReturn {
	var out []OwedReturn
	for _, o := range sf.Ops {
		if o.K != opCreditReturned {
			continue
		}
		if m, err := channel.DecodeCreditReturned(o.A); err == nil {
			out = append(out, OwedReturn{Leg: m.Leg, N: m.N, RefundSat: m.RefundSat, Txid: m.RefundTxid.String(), Late: m.Late, Sent: true, Announced: true})
		}
	}
	return out
}

// isReturn reports whether the credit record cr is one of the returns of owed
// credit.
func (a *auditState) isReturn(cr CreditRec) bool {
	return slices.ContainsFunc(a.owed, func(o OwedReturn) bool { return o.Leg == cr.Leg && o.Txid == cr.Txid })
}

// keepsAtMost is what a payee that returned all the credit may still keep
// above the floor: dust, the refund's fee and the token of a close.
func (a *auditState) keepsAtMost(leg, seq uint32) uint64 {
	n := channel.DustSat + channel.CreditFee(max(1, a.refundIn[leg]), 2, channel.MaxCreditFeePerKB)
	if seq == settle.SeqClose {
		n += channel.CloseTokenSat
	}
	return n
}

// returnInputs looks at what the owed credit return o, read from the payer's
// state file, spends. Any coin of the payee's may fund it (protocol.md
// "Prepaid credit"). Spending the payer's own coin returns nothing: a
// finding. A coin the file does not know is a note.
func (a *auditState) returnInputs(r *AuditReport, name string, tx *transaction.Transaction) bool {
	mine, theirs := map[string]bool{}, map[string]bool{}
	for _, st := range a.sf.Snap.Settlements {
		mine[st.Txid], theirs[st.Txid+":0"] = true, true // output 1: the payer's change or next leg
	}
	for _, li := range a.sf.Snap.Legs {
		if li.ReanchorOf == 0 {
			mine[li.FundingTxid] = true
		}
		mine[li.RefundTxid] = true
	}
	for _, cr := range a.sf.Snap.Credits {
		mine[cr.Txid], theirs[cr.Txid+":1"] = true, true // output 1: the payee's change
	}
	unknown := 0
	for _, in := range tx.Inputs {
		if in.SourceTXID == nil {
			continue
		}
		id := in.SourceTXID.String()
		switch {
		case theirs[fmt.Sprintf("%s:%d", id, in.SourceTxOutIndex)]:
		case mine[id]:
			r.find("%s: spends output %d of %.12s, the payer's own coin: it returns nothing", name, in.SourceTxOutIndex, id)
			return false
		default:
			unknown++
		}
	}
	if unknown > 0 {
		r.Notes = append(r.Notes, fmt.Sprintf("%s: spends %d coin(s) this state file does not know; a payee may fund a return from its own wallet", name, unknown))
	}
	return true
}

// unpaidAtEnd finds a channel that ended with less paid than was metered,
// beyond what other findings say (told): the close's settlement was lost or
// never taken, and the payer's refund took the deposit. A channel has ended
// when it is closed, or when its last settlement was lost and no leg is left
// to pay it (a claim). A net-settle channel is paid outside it, and has no
// settlements to compare.
func (a *auditState) unpaidAtEnd(r *AuditReport, told uint64) {
	if a.c.NetSettle() || satAdd(r.PaidSat, told) >= r.FloorSat {
		return
	}
	sn := &a.sf.Snap
	if !sn.Closed {
		// Only the last settlement says so: a later one that is not lost has
		// paid for what the lost one would have, and one not yet taken by the
		// chain still may.
		n := len(sn.Settlements)
		gone := n > 0 && sn.Settlements[n-1].Lost != "" && len(sn.Unbroadcast) == 0
		for _, li := range sn.Legs {
			gone = gone && (li.State == "settled" || li.State == "refunded")
		}
		if gone {
			r.find("%d sat paid of the %d sat metered: a settlement was lost, and no leg is open to pay what it would have", r.PaidSat, r.FloorSat)
		}
		return
	}
	if len(sn.Unbroadcast) > 0 {
		r.find("the channel is closed with %d sat paid of the %d sat metered: the settlement of leg %d is not recorded as taken by the chain yet", r.PaidSat, r.FloorSat, sn.Unbroadcast[0].Leg)
		return
	}
	r.find("the channel is closed with %d sat paid of the %d sat metered", r.PaidSat, r.FloorSat)
}

// lostBefore is what settlements that were never mined would have paid on
// legs before leg, where the cumulative still counts it: the payer's refund
// took the leg, and the next one had been agreed on the settlement.
func (a *auditState) lostBefore(leg uint32) (sat uint64) {
	lost := map[uint32]uint32{}
	for _, st := range a.sf.Snap.Settlements {
		if st.Lost != "" {
			lost[st.Leg] = st.Seq
		}
	}
	for k, li := range a.sf.Snap.Legs {
		payee := lost[k] != 0 && lost[k] == li.SettledSeq
		payer := li.State == "settled" && li.SettledSeq != 0 && li.SettleTxid == "" && li.RefundTxid != ""
		if k < leg && (payee || payer) {
			sat += li.BaseAfter - min(li.Base, li.BaseAfter)
		}
	}
	return sat
}

// lateNotTaken finds late owed returns no settlement took off: the last one
// pays the metered floor plus the late returns known to it, so one mined
// after it (the channel closed, or no leg left to settle) leaves the payer
// having paid less than was metered. It returns how much of that the late
// returns are.
func (a *auditState) lateNotTaken(r *AuditReport) uint64 {
	late := a.lateBefore(math.MaxUint32)
	if late == 0 || len(r.Settlements) == 0 {
		return 0
	}
	if !a.sf.Snap.Closed {
		for _, li := range a.sf.Snap.Legs {
			if li.State != "settled" && li.State != "refunded" {
				return 0 // a later settlement takes them off
			}
		}
	}
	if floor := r.Settlements[len(r.Settlements)-1].FloorSat; r.PaidSat < floor {
		late = min(late, floor-r.PaidSat)
		r.find("%d sat of credit was returned late and no settlement took it off: the payer paid %d sat in all of the %d sat metered", late, r.PaidSat, floor)
		return late
	}
	return 0
}

// lateBefore is the total of late owed returns of legs before leg:
// mined after the next leg opened, they are paid back while the cumulative
// still counts them, so a settlement of a later leg carries them above the
// floor. Each is checked on chain with the other owed returns.
func (a *auditState) lateBefore(leg uint32) uint64 {
	var sat uint64
	for _, o := range a.owed {
		if o.Late && o.Announced && o.Leg < leg {
			sat += o.RefundSat
		}
	}
	return sat
}

// creditOfNothing is the credit refund of a leg that ended with nothing
// settled (seq 0), checked on chain: proven to depth, spending output
// 0 of a settlement on file, paying the refund recorded in its output 0.
// 0 when it does not check (a finding).
func (a *auditState) creditOfNothing(r *AuditReport, cr CreditRec, verified func(chainhash.Hash) (*settle.Proof, error)) uint64 {
	name := fmt.Sprintf("leg %d's credit refund %.12s", cr.Leg, cr.Txid)
	id, err := chainhash.NewHashFromHex(cr.Txid)
	if err != nil {
		r.find("%s: bad txid", name)
		return 0
	}
	proof, err := verified(*id)
	if err != nil {
		r.find("%s: not proven on chain to depth %d: %v", name, r.Depth, err)
		return 0
	}
	ours := map[string]bool{}
	for _, st := range a.sf.Snap.Settlements {
		ours[st.Txid] = true
	}
	spends := len(proof.Tx.Inputs) > 0
	for _, in := range proof.Tx.Inputs {
		spends = spends && in.SourceTXID != nil && ours[in.SourceTXID.String()] && in.SourceTxOutIndex == 0
	}
	if !spends || len(proof.Tx.Outputs) < 1 || proof.Tx.Outputs[0].Satoshis != cr.RefundSat {
		r.find("%s: does not spend settlement tokens on file and return %d sat", name, cr.RefundSat)
		return 0
	}
	return cr.RefundSat
}

// owedReturned is the owed credit return o, checked on chain: proven to
// depth, paying the refund recorded in its output 0. 0 when it does not
// check (a finding).
func (a *auditState) owedReturned(r *AuditReport, o OwedReturn, verified func(chainhash.Hash) (*settle.Proof, error)) uint64 {
	name := fmt.Sprintf("leg %d's owed credit return %d (%.12s)", o.Leg, o.N, o.Txid)
	id, err := chainhash.NewHashFromHex(o.Txid)
	if err != nil {
		r.find("%s: bad txid", name)
		return 0
	}
	proof, err := verified(*id)
	if err != nil {
		r.find("%s: not proven on chain to depth %d: %v", name, r.Depth, err)
		return 0
	}
	if len(proof.Tx.Outputs) < 1 || proof.Tx.Outputs[0].Satoshis != o.RefundSat {
		r.find("%s: does not return %d sat in its output 0", name, o.RefundSat)
		return 0
	}
	if a.sf.Role == string(contract.RolePayer) && !a.returnInputs(r, name, proof.Tx) {
		return 0
	}
	return o.RefundSat
}

// creditReturned is the credit refund the state file records with st,
// checked on chain: proven to depth, spending st's output 0, paying
// the refund recorded in its output 0. 0 when there is none, or it does not
// check (a finding).
func (a *auditState) creditReturned(r *AuditReport, name string, st Settlement, verified func(chainhash.Hash) (*settle.Proof, error)) uint64 {
	for _, cr := range a.sf.Snap.Credits {
		if cr.Leg != st.Leg || cr.Seq != st.Seq || cr.Txid == "" || !cr.Sent {
			continue
		}
		id, err := chainhash.NewHashFromHex(cr.Txid)
		if err != nil {
			r.find("%s: credit refund: bad txid", name)
			return 0
		}
		proof, err := verified(*id)
		if err != nil {
			r.find("%s: its credit refund %.12s is not proven on chain to depth %d: %v", name, cr.Txid, r.Depth, err)
			return 0
		}
		spends := false
		for _, in := range proof.Tx.Inputs {
			spends = spends || (in.SourceTXID != nil && in.SourceTXID.String() == st.Txid && in.SourceTxOutIndex == 0)
		}
		if !spends || len(proof.Tx.Outputs) < 1 || proof.Tx.Outputs[0].Satoshis != cr.RefundSat {
			r.find("%s: its credit refund %.12s does not spend its output 0 and return %d sat", name, cr.Txid, cr.RefundSat)
			return 0
		}
		if a.refundIn == nil {
			a.refundIn = map[uint32]int{}
		}
		a.refundIn[cr.Leg] = len(proof.Tx.Inputs)
		return cr.RefundSat
	}
	return 0
}

// AuditProve builds, from a state file and with no key, the disclosure proof
// of one leaf of dir in reconciled period n: the first leaf that discloses
// one class of one subject, else the first leaf.
func AuditProve(statePath string, schedules map[string]*summary.Schedule, n uint64, dir string) ([]byte, error) {
	a, err := loadAudit(statePath, schedules)
	if err != nil {
		return nil, err
	}
	res := a.results[n]
	if res == nil && n <= a.collected {
		return nil, fmt.Errorf("%w: period %d was collected: its evidence is no longer held", ErrAudit, n)
	}
	if res == nil {
		return nil, fmt.Errorf("%w: period %d is not reconciled", ErrAudit, n)
	}
	t := res.Trees[dir]
	if t == nil || t.Count() == 0 {
		return nil, fmt.Errorf("%w: no %s leaves in period %d", ErrAudit, dir, n)
	}
	idx := 0
	for i := 0; i < t.Count(); i++ {
		if !json.Valid(t.Leaf(i).Encode()) {
			continue
		}
		var m struct {
			Class string `json:"class"`
		}
		if json.Unmarshal(t.Leaf(i).Encode(), &m) == nil && m.Class != "all" {
			idx = i
			break
		}
	}
	p, err := res.Prove(dir, t.Leaf(idx).Key())
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrAudit, err)
	}
	return p.Encode()
}

// LeafAudit is one leaf proven against a mined settlement.
type LeafAudit struct {
	Txid          string `json:"txid"`
	BlockHeight   uint32 `json:"block_height"`
	Confirmations uint32 `json:"confirmations"`
	Seq           uint32 `json:"seq"`
	UsageRoot     string `json:"usage_root"`
	Direction     string `json:"direction"`
	Leaf          string `json:"leaf"`
}

// AuditLeaf verifies a disclosure proof against the usage root of a mined
// settlement alone: the settlement is read from the chain and
// SPV-verified to depth, its payload must name the contract, and the proof
// must reach the payload's usage root. It needs the contract only for its
// hash and its leaf schema.
func AuditLeaf(ctx context.Context, chain AuditChain, c *contract.Contract, txid string, proof []byte) (*LeafAudit, error) {
	if chain == nil || c == nil {
		return nil, fmt.Errorf("%w: no chain or no contract", ErrAudit)
	}
	id, err := chainhash.NewHashFromHex(txid)
	if err != nil {
		return nil, fmt.Errorf("%w: txid: %w", ErrAudit, err)
	}
	hash, err := c.Hash()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrAudit, err)
	}
	beef, err := chain.AtomicBEEF(ctx, *id)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrAudit, err)
	}
	pr, err := settle.VerifyAtomicBEEF(ctx, beef, id, chain, uint32(c.Settlement.ConfirmationDepth))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrAudit, err)
	}
	if len(pr.Tx.Outputs) < 1 || pr.Tx.Outputs[0].LockingScript == nil {
		return nil, fmt.Errorf("%w: %s has no commitment token", ErrAudit, txid)
	}
	_, p, err := settle.DecodeTokenLock(*pr.Tx.Outputs[0].LockingScript)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrAudit, err)
	}
	if p.ContractHash != hash {
		return nil, fmt.Errorf("%w: %s settles another contract", ErrAudit, txid)
	}
	lp, err := leaf.DecodeProof(proof)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrAudit, err)
	}
	l, err := lp.Verify(p.UsageRoot, c.Arrangement.LeafSchema)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrAudit, err)
	}
	return &LeafAudit{
		Txid: txid, BlockHeight: pr.BlockHeight, Confirmations: pr.Confirmations, Seq: p.Seq,
		UsageRoot: hex.EncodeToString(p.UsageRoot[:]), Direction: l.Direction(), Leaf: string(l.Encode()),
	}, nil
}

// zeroOwedCloseLine reports whether a settlement paying out0 and bringing
// the total paid to paid is the zero-owed close: nothing metered
// above what was paid before it, and output 0 the close token alone. It
// may exceed the prepay cap by that token, and only it.
func zeroOwedCloseLine(seq uint32, paid, out0, floor uint64) bool {
	if out0 > paid {
		return false
	}
	base := paid - out0
	return channel.ZeroOwedClose(seq, paid, base, floor)
}
