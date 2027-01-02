package station

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/bits"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/lane"
	"github.com/lightwebinc/bflow/internal/settle"
)

// NewPayer returns a payer station for cfg.Contract (its proposal). With a
// state path whose file exists, use Restore instead.
func NewPayer(cfg Config) (*Station, error) {
	cfg.Role = contract.RolePayer
	if cfg.Contract == nil {
		return nil, fmt.Errorf("%w: a payer needs its proposal", ErrConfig)
	}
	if cfg.Wallet == nil {
		return nil, fmt.Errorf("%w: a payer needs a wallet", ErrConfig)
	}
	if err := cfg.assent(cfg.Contract, contract.RolePayer, false); err != nil {
		return nil, err
	}
	s, err := newStation(cfg, cfg.Contract)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.recordWalletLocked()
	s.mu.Unlock()
	return s, nil
}

// Link is a payer's connection to its payee: a dialed lane connection and
// its read loop.
type Link struct {
	conn *lane.Conn
	wg   sync.WaitGroup
}

// Close closes the connection and waits for the read loop.
func (l *Link) Close() {
	_ = l.conn.Close()
	l.wg.Wait()
}

// Done is closed when the connection is.
func (l *Link) Done() <-chan struct{} { return l.conn.Done() }

// Stats is the connection's frame counters.
func (l *Link) Stats() lane.Stats { return l.conn.Stats() }

// Connect dials the payee's lane (loopback only), starts the read loop, and
// sends what the payee may have missed (the proposal, a pending open,
// funding, summaries and commitment). On BRC-103 (Config.Session) the
// session is authenticated first and bound to the contract's payee key: a
// listener with any other identity is refused (lane.ErrPeerKey).
func (s *Station) Connect(ctx context.Context, addr string) (*Link, error) {
	var c *lane.Conn
	var err error
	if s.cfg.Session == lane.SessionBRC103 {
		var a lane.Auth
		if a, err = s.cfg.laneAuth(s.peer); err != nil {
			return nil, err
		}
		c, err = lane.DialAuth(ctx, addr, s.cfg.Lane, a)
	} else {
		c, err = lane.Dial(ctx, addr, s.cfg.Lane)
	}
	if err != nil {
		return nil, err
	}
	l := &Link{conn: c}
	s.mu.Lock()
	s.attachLocked(c)
	s.resendPayerLocked(ctx)
	s.finishLocked()
	s.mu.Unlock()
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		for {
			e, raw, err := c.Recv()
			if err != nil {
				if errors.Is(err, lane.ErrEnvelope) {
					continue
				}
				return
			}
			s.Handle(ctx, c, e, raw)
			c.MarkHandled()
		}
	}()
	return l, nil
}

// Close asks the payee to close the channel and signs the close commitment
// (seq 0xFFFFFFFF) over the final reconciled summary.
func (s *Station) Close(ctx context.Context, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.finishLocked()
	return s.closeLocked(ctx, reason)
}

// SetWithhold makes the payer stop (true) or resume (false) signing
// commitments: the lab's lapse injection. Resuming tops up at once.
func (s *Station) SetWithhold(ctx context.Context, on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.finishLocked()
	s.snap.Withhold = on
	if on {
		s.logLocked("withhold", "payer stops committing")
		return
	}
	s.logLocked("withhold", "payer resumes committing")
	s.commitLocked(ctx, "resume")
}

// Refund broadcasts leg's refund now (the lab chain refuses it before the
// lock time, and as a double spend once a commitment on the leg is mined).
func (s *Station) Refund(ctx context.Context, leg uint32) (chainhash.Hash, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.finishLocked()
	return s.refundLocked(ctx, leg)
}

func (s *Station) refundLocked(ctx context.Context, leg uint32) (chainhash.Hash, error) {
	tx, err := s.payer.Refund(leg)
	if err != nil {
		return chainhash.Hash{}, err
	}
	if err := s.broadcastLocked(ctx, tx); err != nil && !s.refundHeldLocked(ctx, leg, tx, err) {
		return chainhash.Hash{}, err
	}
	if li := s.snap.Legs[leg]; li != nil {
		li.State, li.RefundTxid, li.RefundDeep = "refunded", tx.TxID().String(), false
	}
	s.logLocked("refund", "leg %d refunded: %d sat back to the payer refund key, txid %s", leg, tx.Outputs[0].Satoshis, tx.TxID())
	return *tx.TxID(), nil
}

// refundHeldLocked reports whether the chain has leg's refund tx though its
// broadcast failed with err: an earlier try was taken and its answer lost.
// No error ends the tries (a broadcaster refuses what it would take a minute
// later). They end when the chain proves another transaction spent the leg's
// funding output, mined to depth (legInfo.RefundLost).
func (s *Station) refundHeldLocked(ctx context.Context, leg uint32, tx *transaction.Transaction, err error) bool {
	if chainHolds(err) {
		return true
	}
	li, in := s.snap.Legs[leg], tx.Inputs[0]
	sv, ok := s.cfg.Chain.(SpendView)
	if li == nil || !ok {
		return false
	}
	by, err := sv.SpentBy(ctx, transaction.Outpoint{Txid: *in.SourceTXID, Index: in.SourceTxOutIndex})
	if err != nil || by == nil {
		return false
	}
	if *by.TxID() == *tx.TxID() {
		return true
	}
	if id := by.TxID().String(); s.atDepthLocked(ctx, id) {
		li.RefundLost = id
		s.logLocked("refund_lost", "leg %d: its refund can never be mined: %s spent the deposit, to depth; the refund is not sent again", leg, id)
	}
	return false
}

// counterRefusal decides a counter-proposal (the pricing seam, docs/seams.md)
// and returns why it is refused, or "". Never negotiable: the channel id,
// the parties (identity keys and roles) and the arrangement
// (mode, schema, directions, subjects) must be the proposal's, and every
// rate schedule it pins must be held. Beyond that a counter that changes
// pricing, segments, enforcement or settlement terms or the dates is refused unless
// Policy.AcceptCounter accepts it: bflow never takes a commercial term it
// did not propose on its own.
func (s *Station) counterRefusal(c *contract.Contract) string {
	p := s.c
	switch {
	case c.ChannelID != p.ChannelID:
		return "channel id changed"
	case !reflect.DeepEqual(c.Parties, p.Parties):
		return "parties changed"
	case !reflect.DeepEqual(c.Arrangement, p.Arrangement):
		return "arrangement changed"
	}
	refs := []string{c.Pricing.RateScheduleRef}
	for _, sg := range c.Segments {
		refs = append(refs, sg.RateScheduleRef)
	}
	for _, r := range refs {
		if _, ok := s.cfg.Schedules[r]; !ok {
			return "rate schedule " + r + " not held"
		}
	}
	if c.Version != p.Version {
		return "contract version changed"
	}
	if miss := s.cfg.Terms.Missing(c); len(miss) > 0 {
		return "agreement document not held: " + strings.Join(miss, ", ")
	}
	if err := checkRefundBlocks(s.cfg.Policy.RefundBlocks, c); err != nil {
		return err.Error()
	}
	// A counter may tighten a party limit, never loosen one past both the
	// payer's own setting (or the recommended value where it has none) and
	// what the payer proposed.
	if loose := looserCounter(s.own, s.cfg.Freshness, p, c); len(loose) > 0 {
		return RefusePartyLimits + ": " + strings.Join(loose, ", ")
	}
	// Under version 5 the party limits and the agreement documents are
	// terms too: a counter that changes them needs the counter policy.
	pl, _ := contract.PartyLimitsOf(p)
	cl, _ := contract.PartyLimitsOf(c)
	same := reflect.DeepEqual(c.Pricing, p.Pricing) && reflect.DeepEqual(c.Segments, p.Segments) && reflect.DeepEqual(c.Enforcement, p.Enforcement) &&
		pl == cl && reflect.DeepEqual(contract.TermsOf(c), contract.TermsOf(p)) && sameSettlementAndDates(p, c)
	if s.cfg.Policy.AcceptCounter != nil {
		if !s.cfg.Policy.AcceptCounter(p, c) {
			return "refused by the payer's counter policy"
		}
		return ""
	}
	if !same {
		return "pricing, segments, enforcement, settlement, dates, party limits or agreement documents changed (needs an explicit counter policy)"
	}
	return ""
}

// AcceptScheduleCounter is a counter policy (Policy.AcceptCounter) that
// takes a counter-proposal whose only change is its rate_schedule_ref, to
// one of refs: the payer's operator lists the schedules it agrees to pay
// under. Segments, enforcement, settlement, the dates, the party limits,
// the agreement documents and every other pricing member must be the
// proposal's.
func AcceptScheduleCounter(refs ...string) func(proposal, counter *contract.Contract) bool {
	return func(p, c *contract.Contract) bool {
		if !slices.Contains(refs, c.Pricing.RateScheduleRef) {
			return false
		}
		pr := c.Pricing
		pr.RateScheduleRef = p.Pricing.RateScheduleRef
		pl, _ := contract.PartyLimitsOf(p)
		cl, _ := contract.PartyLimitsOf(c)
		return reflect.DeepEqual(pr, p.Pricing) && reflect.DeepEqual(c.Segments, p.Segments) && reflect.DeepEqual(c.Enforcement, p.Enforcement) &&
			pl == cl && reflect.DeepEqual(contract.TermsOf(c), contract.TermsOf(p)) && sameSettlementAndDates(p, c)
	}
}

// sameSettlementAndDates reports whether a counter keeps the proposal's
// settlement terms (deposit cap, confirmation depth and the rest) and its
// effective and expiry times: terms too, never taken unasked.
func sameSettlementAndDates(p, c *contract.Contract) bool {
	return reflect.DeepEqual(c.Settlement, p.Settlement) && c.EffectiveFrom == p.EffectiveFrom && c.ExpiresAt == p.ExpiresAt
}

func (s *Station) proposeLocked() {
	pb, err := contract.Propose(s.c)
	if err != nil {
		s.logLocked("error", "propose: %v", err)
		return
	}
	b, err := pb.Encode()
	if err != nil {
		return
	}
	// On file first, its lane_seq with it: a payer that stops here proposes
	// again with a higher one, which the payee does not take for a replay.
	was := s.snap.Status
	s.snap.Status = StatusProposed
	s.snap.OutSeq++
	err = s.durableLocked()
	s.snap.OutSeq--
	if err != nil {
		s.snap.Status = was
		return
	}
	_ = s.sendLocked(contract.TypePropose, b)
	s.logLocked("contract", "proposed contract %x", s.hash[:6])
}

func (s *Station) handlePayerLocked(ctx context.Context, e *lane.Envelope, raw []byte) {
	if !s.admitLocked(e, false) {
		return
	}
	if s.snap.Status == StatusDead {
		return // nothing more is done on a dead contract
	}
	switch e.Type {
	case contract.TypeAccept:
		ab, err := contract.DecodeAccept(e.Body)
		if err != nil || ab.Accepts(s.c) != nil || s.snap.Status != StatusProposed {
			return
		}
		s.snap.Status = StatusAccepted
		s.snap.AcceptedAt = fmtTime(s.now())
		s.snap.AcceptSigned = append(json.RawMessage(nil), raw...)
		s.logLocked("contract", "payee accepted contract %x", s.hash[:6])
		if s.netSettleLocked() {
			s.logLocked("contract", "net-settle: no leg is funded, the link settles by net transactions")
			return
		}
		s.openLegLocked(ctx, "first leg")
	case contract.TypeReject:
		rb, err := contract.DecodeReject(e.Body)
		if err != nil || s.snap.Status != StatusProposed {
			return
		}
		s.logLocked("contract", "payee rejected: %s", rb.Reason)
		if rb.Counter != nil && len(s.snap.Legs) == 0 {
			if why := s.counterRefusal(rb.Counter); why != "" {
				s.logLocked("contract", "counter-proposal refused: %s", why)
				rb.Counter = nil
			}
		}
		if rb.Counter != nil && len(s.snap.Legs) == 0 {
			if err := s.setContract(rb.Counter); err != nil {
				s.logLocked("error", "counter-proposal: %v", err)
				s.snap.Status, s.snap.RejectReason = StatusRejected, rb.Reason
				return
			}
			s.logLocked("contract", "taking the payee's counter-proposal %x", s.hash[:6])
			s.proposeLocked()
			return
		}
		s.snap.Status, s.snap.RejectReason = StatusRejected, rb.Reason
	case channel.TypeOpenAck:
		a, err := channel.DecodeOpenAck(e.Body)
		if err != nil {
			return
		}
		li := s.snap.Legs[a.Leg]
		if li == nil || li.State != "opened" {
			return
		}
		if err := s.payer.HandleOpenAck(a); err != nil {
			// Once per leg: an ack of an open since replaced, delayed
			// on the way, no longer verifies.
			s.logOnceLocked(fmt.Sprintf("open ack %d", a.Leg), "error", "open ack leg %d: %v", a.Leg, err)
			return
		}
		s.journal(op{K: opOpenAck, A: e.Body})
		li.State = "acked"
		if li.ReanchorOf != 0 {
			s.logLocked("refund_held", "leg %d: payee's signature on the refund of the re-anchor's output 1 verified", a.Leg)
			s.releaseReanchorLocked(ctx, a.Leg)
			return
		}
		s.logLocked("refund_held", "leg %d: payee's refund signature verified; funding released", a.Leg)
		s.fundLocked(ctx, a.Leg)
	case channel.TypeCommitmentResult:
		r, err := channel.DecodeCommitmentResult(e.Body)
		if err != nil {
			return
		}
		s.snap.Results[r.Reason]++
		if len(s.snap.Pending) > 0 {
			if cm, err := channel.DecodeCommitment(s.snap.Pending); err == nil && cm.Seq == r.Seq {
				s.snap.Pending = nil
				if li := s.snap.Legs[cm.Leg]; li != nil && r.Reason == channel.ResultAccepted {
					li.Taken = true
				}
			}
		}
		if r.Seq == settle.SeqClose && r.Reason == channel.ResultAccepted && s.snap.Closing != "" {
			s.snap.CloseAccepted = true
		}
		if r.Reason != channel.ResultAccepted {
			s.logLocked("commitment_refused", "seq %d refused: %s", r.Seq, r.Reason)
		}
		if r.Seq == settle.SeqClose && r.Reason == channel.Reason(channel.ErrCloseNotFinal) {
			// The payee reconciled a later period: the close is signed again
			// over it once this side has it too.
			s.closeAgainLocked(ctx)
		}
		switch r.Reason {
		case "leg_inactive", "leg_not_funded":
			// The payee may have missed CHANNEL_FUNDED: send it again.
			if li := s.snap.Legs[s.payer.ActiveLeg()]; li != nil && len(li.FundedBody) > 0 {
				_ = s.sendLocked(channel.TypeFunded, li.FundedBody)
			}
			// Or the release of the re-anchor that made the leg.
			if re := s.snap.Reanchor; re != nil && re.State == reReleased && re.Broadcast && len(re.Body) > 0 {
				s.reSent = s.now()
				_ = s.sendLocked(channel.TypeReanchorComplete, re.Body)
			}
		}
		s.settleAskedLocked(ctx)
	case channel.TypeSettleIntent:
		si, err := channel.DecodeSettleIntent(e.Body)
		if err != nil {
			return
		}
		// A request that arrives while the re-anchor before it is still
		// short of depth is kept and answered once that one is verified.
		if re := s.snap.Reanchor; si.Leg == s.payer.ActiveLeg() && s.snap.Legs[si.Leg+1] == nil && (re == nil || re.Leg != si.Leg) && s.snap.SettleAsked != si.Leg {
			s.logLocked("settle_intent", "payee asks to settle leg %d", si.Leg)
			s.snap.SettleAsked = si.Leg
			s.settleAskedLocked(ctx)
		}
	case channel.TypeReanchorSigned:
		s.onReanchorSignedLocked(ctx, e.Body, raw)
	case channel.TypeReanchorRefused:
		s.onReanchorRefusedLocked(ctx, e.Body)
	case channel.TypeCreditReturned:
		s.onCreditReturnedLocked(ctx, e.Body)
	case channel.TypeLegSettled:
		s.onLegSettledLocked(ctx, e.Body)
	case lane.TypeMeterSummary:
		s.onPeerSummaryLocked(ctx, e, raw)
	case channel.TypeClose:
		cl, err := channel.DecodeClose(e.Body)
		if err == nil {
			s.logLocked("close_requested", "payee requested close: %s", cl.Reason)
			if s.cfg.Policy.PrepaidLink && !s.snap.Closed {
				_ = s.askCloseLocked("the payee asked: " + cl.Reason) // stepLink signs it
				return
			}
			_ = s.closeLocked(ctx, "payee_requested")
		}
	case channel.TypeNetAck:
		s.onNetAckLocked(e.Body)
	case channel.TypeNetRefused:
		s.onNetRefusedLocked(e.Body)
	case channel.TypeNetCreditOwed:
		s.onNetCreditOwedLocked(e.Body, raw)
	case channel.TypeNetCreditReturned:
		s.onNetCreditReturnedLocked(ctx, e.Body)
	default:
		s.logLocked("lane_refused", "unexpected %s from the payee", e.Type)
	}
}

// openLegLocked opens the next funding leg: a refund lock time
// RefundBlocks above the tip, the wallet's coin, CHANNEL_OPEN. The funding
// transaction is held until the payee's refund signature verifies.
//
// The wallet's coin costs something and cannot be handed back, so the
// order is: read the tip and check the leg's numbers, only then ask the
// wallet, put its coin on file (snapshot.WalletCoin), and build the leg
// from the coin on file. An attempt that stops after the wallet paid, and
// a restart, find the coin there and do not ask again.
func (s *Station) openLegLocked(ctx context.Context, why string) {
	if s.snap.Closed || s.snap.Status != StatusAccepted {
		return
	}
	if s.snap.CloseAsk != "" && why != whyCloseOwes && s.closeDueLocked() {
		return // closing: only what is owed is worth a leg
	}
	if s.snap.Reanchor != nil {
		// A re-anchor may still be given up, which takes its leg number
		// back: no leg is opened beside it, and the wallet is not asked.
		return
	}
	for _, l := range s.snap.Legs {
		if l.State == "opened" || l.State == "acked" || l.State == "broadcast" {
			return // one leg in flight at a time (the payee refuses more)
		}
	}
	if s.firstLegLateLocked() {
		return
	}
	if held := s.openHeldLocked(); held != "" {
		s.logOnceLocked("open held", "open_held", "no further leg is opened: %s", held)
		if why == whyCloseOwes {
			s.closeNoLeg = "the close needs a leg and none is opened: " + held
		}
		return
	}
	// Everything that can be refused without the wallet is checked before
	// the wallet is asked: a wallet's payment cannot be taken back.
	p := s.cfg.Policy
	tip, ok := s.heightOKLocked(ctx)
	if !ok || tip == 0 {
		// A refund lock time counted from an unknown tip is one the payee
		// refuses, after the coin is paid.
		s.logOnceLocked("open tip", "open_deferred", "chain tip unknown: the wallet is not asked for a leg yet")
		return
	}
	params := channel.OpenParams{
		DepositSat: p.DepositSat, SettleFeeSat: p.SettleFeeSat, RefundFeeSat: p.RefundFeeSat, FundingFeeSat: p.FundingFeeSat,
		RefundLockTime: tip + p.RefundBlocks,
	}
	if params.RefundLockTime < tip {
		s.logOnceLocked("open policy", "error", "open leg: refund lock time overflows")
		if why == whyCloseOwes {
			s.closeNoLeg = fmt.Sprintf("the close needs a leg and none can open: %d refund blocks overflow the refund lock time", p.RefundBlocks)
		}
		return
	}
	if err := params.Check(); err != nil {
		s.logOnceLocked("open policy", "error", "open leg: %v", err)
		if why == whyCloseOwes {
			s.closeNoLeg = fmt.Sprintf("the close needs a leg and none can open with the values set: %v", err)
		}
		return
	}
	if s.snap.WalletCoin == nil {
		if !s.connLiveLocked() {
			// A coin paid while the payee cannot be reached may be paid into
			// a channel the payee no longer holds.
			s.logOnceLocked("open conn", "open_deferred", "no connection to the payee: the wallet is not asked for a leg yet")
			return
		}
		ins, change, err := s.cfg.Wallet.Inputs(ctx, p.LegNeedSat())
		if err != nil {
			s.logOnceLocked("open wallet", "error", "wallet: %v", err)
			if why == whyCloseOwes {
				s.closeNoLeg = fmt.Sprintf("the close needs a leg of %d sat and the wallet refuses: %v", p.LegNeedSat(), err)
			}
			return
		}
		// The coin is on file before anything is built from it. Should the
		// save fail, the coin stays in memory and the next attempt saves it.
		s.snap.WalletCoin = openRecOf(channel.OpenParams{Inputs: ins, ChangeLock: change})
		s.logLocked("wallet_coin", "the wallet handed over a coin for the next leg (key id %q)", coinKeyID(ins))
	}
	if err := s.durableLocked(); err != nil {
		return // logged; no leg is built from a coin that is not on file
	}
	coin, err := s.snap.WalletCoin.params()
	if err != nil {
		s.logOnceLocked("open coin", "error", "wallet coin on file: %v", err)
		return
	}
	params.Inputs, params.ChangeLock = coin.Inputs, coin.ChangeLock
	o, err := s.payer.OpenLeg(params)
	if err != nil {
		// The coin is kept: the next attempt builds from it again. A coin
		// that can never build a leg (the policy changed under it) stays on
		// file and needs the operator.
		s.logOnceLocked("open build", "error", "open leg (the wallet's coin is kept for the next attempt: %s): %v", coinLine(s.snap.WalletCoin), err)
		return
	}
	s.journal(op{K: opOpen, Open: openRecOf(params)})
	s.snap.WalletCoin = nil
	s.forgetLocked("open ")
	base := baseAfterPrev(s.snap.Legs, o.Leg)
	s.snap.Legs[o.Leg] = &legInfo{
		Index: o.Leg, DepositSat: o.DepositSat, SettleFeeSat: o.SettleFeeSat, RefundLockTime: o.RefundLockTime,
		FundingTxid: o.FundingOutpoint.Txid.String(), State: "opened", Base: base,
	}
	b, err := o.Encode()
	if err != nil {
		return
	}
	s.snap.Legs[o.Leg].OpenBody = b
	s.logLocked("open", "leg %d opened (%s): deposit %d, refund lock time %d (tip %d), funding held until the refund is counter-signed", o.Leg, why, o.DepositSat, o.RefundLockTime, tip)
	// The leg is on file before the payee hears of it: a payee must never
	// hold a counter-signed refund for a leg (and a refund lock time) this
	// station would not find again after a crash. If the save fails, the
	// step's resend sends CHANNEL_OPEN once a save has succeeded.
	if err := s.durableLocked(); err != nil {
		return
	}
	_ = s.sendLocked(channel.TypeOpen, b)
}

// reopenSlack is the blocks a replacement's refund lock time keeps above the
// payee's bound for a payee whose tip is ahead of this side's.
const reopenSlack = 3

// reopenStaleLocked replaces the open leg whose CHANNEL_OPEN is still
// unacknowledged once the payee would refuse it: its refund lock
// time is less than the payee's MinRefundBlocks above the tip (this
// policy's, or the payee core's default for the channel), after the payer
// was away, or the payee unreachable, that long. The leg could never be
// funded and no other leg opens beside it. Not sooner: a payee holds an
// open back on purpose (a credit return not yet mined) and counter-signs it
// as it stands once that is over. Nothing of the
// leg is on chain (its funding is held until the payee's refund signature
// verifies), so the replacement spends the same wallet inputs, at a funding
// nLockTime of the tip (another funding output) and a fresh refund lock
// time. A payee that counter-signed the old open and whose answer was lost
// takes the replacement once it would refuse the old one itself.
func (s *Station) reopenStaleLocked(ctx context.Context, h uint32) {
	if s.snap.Closed || s.snap.Status != StatusAccepted || h == 0 || s.saveErr != nil {
		return
	}
	var li *legInfo
	for _, l := range s.snap.Legs {
		if l.State == "opened" && l.ReanchorOf == 0 && len(l.OpenBody) > 0 {
			li = l
		}
	}
	p := s.cfg.Policy
	minRefund := p.MinRefundBlocks
	if minRefund == 0 {
		minRefund = channel.DefaultMinRefundBlocks(uint32(s.c.Settlement.ConfirmationDepth), p.SafetyBlocks)
	}
	if li == nil || uint64(li.RefundLockTime) >= uint64(h)+uint64(minRefund) || h+p.RefundBlocks < h {
		return
	}
	if uint64(p.RefundBlocks) < 2*uint64(minRefund)+reopenSlack {
		// The payee takes a replacement only with twice its minimum refund
		// window of room, at its own tip, which may be ahead.
		s.logOnceLocked("reopen", "error", "leg %d: the open is stale, and a replacement needs RefundBlocks of at least %d (twice the payee's minimum refund window plus %d); it is %d", li.Index, 2*uint64(minRefund)+reopenSlack, reopenSlack, p.RefundBlocks)
		return
	}
	if !s.connLiveLocked() {
		// Replaced only toward a payee that can answer: a replacement made
		// while away would be stale again by the time it is heard.
		return
	}
	var rec *openRec
	for i := len(s.ops) - 1; i >= 0 && rec == nil; i-- {
		if s.ops[i].K == opOpen || s.ops[i].K == opReopen {
			rec = s.ops[i].Open
		}
	}
	if rec == nil {
		return
	}
	params, err := rec.params()
	if err != nil {
		s.logOnceLocked("reopen", "error", "reopen leg %d: %v", li.Index, err)
		return
	}
	params.RefundLockTime, params.FundingLockTime = h+p.RefundBlocks, h
	o, err := s.payer.ReopenLeg(params)
	if err != nil {
		s.logOnceLocked("reopen", "error", "reopen leg %d: %v", li.Index, err)
		return
	}
	s.journal(op{K: opReopen, Open: openRecOf(params)})
	b, err := o.Encode()
	if err != nil {
		return
	}
	old := li.RefundLockTime
	li.RefundLockTime, li.FundingTxid, li.OpenBody = o.RefundLockTime, o.FundingOutpoint.Txid.String(), b
	delete(s.openSeen, li.Index)
	s.logLocked("open_replaced", "leg %d: the open was never acknowledged and its refund lock time %d is near the tip %d: replaced from the same coin, refund lock time %d", li.Index, old, h, o.RefundLockTime)
	if err := s.durableLocked(); err != nil {
		return // the step's resend sends it once a save succeeds
	}
	_ = s.sendLocked(channel.TypeOpen, b)
}

// firstLegLateLocked reports whether the contract's first leg can no longer
// be started, and marks the contract dead when so. A payee drops an
// accepted contract with no funded leg after its unfunded TTL; a coin paid,
// or a funding sent, after that goes to a channel nobody holds. The window
// is counted from this station's own record of the acceptance.
func (s *Station) firstLegLateLocked() bool {
	if s.snap.Status == StatusDead {
		return true
	}
	if s.snap.Status != StatusAccepted || s.snap.Closed {
		return false
	}
	for _, l := range s.snap.Legs {
		if l.State != "opened" && (l.State != "acked" || l.FundingTried) {
			// A leg's funding went out, or may have (an attempt with no
			// verdict can be on chain): the contract stays alive so that
			// the funding is followed up and the refund path runs.
			return false
		}
	}
	at, err := canon.ParseTime(s.snap.AcceptedAt)
	if err != nil || s.now().Sub(at) < s.cfg.Policy.FirstLegWindow {
		return false
	}
	s.snap.Status = StatusDead
	s.logLocked("contract_dead", "no first leg under way within %s of acceptance: the payee drops such a contract, so nothing more is paid into it; propose a new channel", s.cfg.Policy.FirstLegWindow)
	s.strandedLocked(s.snap.WalletCoin, "contract dead")
	for i := len(s.ops) - 1; i >= 0; i-- {
		if s.ops[i].K == opOpen || s.ops[i].K == opReopen {
			// Its funding was built and never given to the chain (a leg
			// with a send attempted keeps the contract alive).
			s.strandedLocked(s.ops[i].Open, "contract dead, funding never sent")
			break
		}
	}
	return true
}

// fundLocked broadcasts an acked leg's funding transaction (once), then
// sends CHANNEL_FUNDED with SPV evidence once it has confirmation_depth.
func (s *Station) fundLocked(ctx context.Context, leg uint32) {
	li := s.snap.Legs[leg]
	if li == nil {
		return
	}
	if li.ReanchorOf != 0 {
		// Nothing to broadcast: the leg is funded by the re-anchor, which
		// the payee sends once this side has released it.
		s.releaseReanchorLocked(ctx, leg)
		return
	}
	if li.State == "acked" {
		if s.snap.Closed && !li.FundingTried {
			return // nothing is paid into a closed channel
		}
		ftx, err := s.payer.FundingTx(leg)
		if err != nil {
			s.logOnceLocked(fmt.Sprintf("fund %d", leg), "error", "funding tx leg %d: %v", leg, err)
			return
		}
		// That a send is attempted, and the payee's counter-signature on
		// the refund (journalled with the ack), are on file before the
		// funding leaves: from here on the funding may be on chain,
		// whatever the chain answers, and only the refund takes it back.
		if !li.FundingTried {
			li.FundingTried = true
			if err := s.durableLocked(); err != nil {
				li.FundingTried = false
				return // logged; nothing is sent that is not on file
			}
		}
		// An attempt that failed, or got no verdict, is made again at each
		// step: the chain is asked first what became of the transaction. One
		// it already holds is sent (a crash came before that was on file).
		if err := s.broadcastLocked(ctx, ftx); errors.Is(err, ErrNotAnswered) {
			s.noVerdictLocked("funding", leg)
			return // no verdict: asked again at the next step
		} else if !chainHolds(err) {
			s.logOnceLocked(fmt.Sprintf("fund %d", leg), "error", "broadcast funding leg %d (tried again at each step; it may be on chain): %v", leg, err)
			return
		}
		s.forgetLocked(fmt.Sprintf("fund %d", leg))
		li.State = "broadcast"
		s.snap.PendingFunded[leg] = json.RawMessage(`{}`)
		s.logLocked("funding", "leg %d funding broadcast, txid %s", leg, ftx.TxID())
	}
	if li.State != "broadcast" {
		return
	}
	txid, err := chainhash.NewHashFromHex(li.FundingTxid)
	if err != nil {
		return
	}
	beef, err := s.cfg.Chain.AtomicBEEF(ctx, *txid)
	if err != nil {
		return // not mined yet: retried on the next step
	}
	rt := s.recTrackerLocked()
	f, err := s.payer.MarkFunded(ctx, leg, beef, rt)
	if err != nil {
		if !settle.Retryable(err) {
			s.logLocked("error", "funding leg %d: %v", leg, err)
		}
		return
	}
	s.journal(op{K: opMarkFunded, Leg: leg, X: hex.EncodeToString(beef), P: rt.proof()})
	delete(s.snap.PendingFunded, leg)
	li.State = "funded"
	b, err := f.Encode()
	if err != nil {
		return
	}
	li.OpenBody, li.FundedBody = nil, b
	if s.fundedAt == nil {
		s.fundedAt = map[uint32]time.Time{}
	}
	s.fundedAt[leg] = s.now()
	s.sentFundedLocked(leg, b)
	s.logLocked("funded", "leg %d funded to depth, SPV verified; CHANNEL_FUNDED sent", leg)
	if s.payer.ActiveLeg() == leg {
		s.commitLocked(ctx, "leg funded")
	}
}

// FundedResend is how often a payer sends CHANNEL_FUNDED again for a funded
// successor leg the payee has not acted on (it settles the leg before once
// it has taken the funding). A payee whose header source was too far behind
// refused the evidence for good; it takes it once it has caught up.
const FundedResend = 30 * time.Second

// sentFundedLocked sends CHANNEL_FUNDED and notes when.
func (s *Station) sentFundedLocked(leg uint32, body []byte) {
	if s.fundedSent == nil {
		s.fundedSent = map[uint32]time.Time{}
	}
	s.fundedSent[leg] = s.now()
	_ = s.sendLocked(channel.TypeFunded, body)
}

// resendFundedLocked sends CHANNEL_FUNDED again, at most once per
// FundedResend, for each funded leg whose predecessor is still unsettled,
// and for one this side's refund has taken since while the next leg's open is
// not answered: a payee that never heard of its funding refuses that open.
func (s *Station) resendFundedLocked() {
	for _, l := range s.sortedLegs() {
		if len(l.FundedBody) == 0 {
			continue
		}
		prev, next := s.snap.Legs[l.Index-1], s.snap.Legs[l.Index+1]
		waits := l.State == "funded" && prev != nil && prev.State != "settled" && prev.State != "refunded"
		if !waits && (l.State != "refunded" || next == nil || next.State != "opened") {
			continue
		}
		if at, ok := s.fundedSent[l.Index]; ok && s.now().Sub(at) < FundedResend {
			continue
		}
		s.sentFundedLocked(l.Index, l.FundedBody)
	}
}

// onLegSettledLocked verifies a settlement with SPV to depth and moves
// commitments to the next leg.
func (s *Station) onLegSettledLocked(ctx context.Context, body []byte) {
	m, err := channel.DecodeLegSettled(body)
	if err != nil {
		return
	}
	li := s.snap.Legs[m.Leg]
	if li == nil {
		return
	}
	if li.State == "settled" {
		s.onRefundToldLocked(ctx, m, body) // a resend, or one that names a refund mined since
		return
	}
	// One settlement waits for depth at a time, the oldest leg's first: a
	// later leg's (a close on the leg a re-anchor made, or the next roll's)
	// waits behind it.
	if w := s.pendingSettledLegLocked(); w != 0 && w < m.Leg {
		s.pendSettledLocked(m.Leg, body)
		s.leaveLegLocked(ctx, m, body)
		return
	}
	if s.tookBackLocked(ctx, m, body) {
		return
	}
	keep := func() { s.pendSettledLocked(m.Leg, body) }
	done := func() { s.unpendSettledLocked(m.Leg) }
	var beef, refundBEEF []byte
	if m.Seq != 0 {
		if beef, err = s.cfg.Chain.AtomicBEEF(ctx, m.Txid); err != nil {
			keep()
			s.leaveLegLocked(ctx, m, body)
			return
		}
	}
	if m.RefundSat != 0 {
		// The credit the payee returns with the settlement: the leg
		// is settled at what the payee kept, once the refund is on chain.
		if refundBEEF, err = s.cfg.Chain.AtomicBEEF(ctx, m.RefundTxid); err != nil {
			keep()
			return
		}
	}
	rt := s.recTrackerLocked()
	if err := s.payer.LegSettled(ctx, m, beef, refundBEEF, rt); err != nil {
		if settle.Retryable(err) {
			keep()
			s.leaveLegLocked(ctx, m, body)
			return
		}
		done()
		s.logLocked("settlement_refused", "leg %d seq %d: %v", m.Leg, m.Seq, err)
		if re := s.snap.Reanchor; re != nil && re.Leg == m.Leg && re.State == reReleased && s.snap.ReanchorRefused != m.Leg {
			// The leg was spent by something that is neither the re-anchor
			// this side built nor a commitment it signed. The leg the
			// re-anchor made may rest on an output no refund held here
			// covers: nothing more is paid into it.
			s.snap.ReanchorRefused = m.Leg
			s.logLocked("reanchor_refused", "leg %d: the payee names a settlement that is not the re-anchor released to it (%s); no commitment is signed on leg %d from here. The payee's signed REANCHOR_SIGNED is in the journal", m.Leg, re.Txid, m.Leg+1)
		}
		return
	}
	s.journal(op{K: opLegSettled, A: body, X: hex.EncodeToString(beef), Y: hex.EncodeToString(refundBEEF), P: rt.proof()})
	done()
	if s.snap.ReanchorRefused == m.Leg {
		s.snap.ReanchorRefused = 0
	}
	li.State, li.SettledSeq = "settled", m.Seq
	if m.Seq != 0 {
		li.SettleTxid = m.Txid.String()
	}
	reason := "leg_settled"
	if re := s.snap.Reanchor; re != nil && re.Leg == m.Leg {
		s.snap.Reanchor = nil
		if re.State == reReleased && m.Txid.String() == re.Txid {
			reason = "reanchor"
		} else {
			// The payee settled the leg with a commitment: the re-anchor is
			// over and the leg it made never existed.
			if nx := s.snap.Legs[m.Leg+1]; nx != nil && nx.ReanchorOf == m.Leg {
				delete(s.snap.Legs, m.Leg+1)
				delete(s.openSeen, m.Leg+1)
			}
			s.snap.ReanchorGivenUp = m.Leg
			s.logLocked("reanchor_abandoned", "leg %d: the payee settled it with a commitment, not the re-anchor; the next leg is funded with new coin", m.Leg)
		}
	}
	next := s.snap.Legs[m.Leg+1]
	wasLeft := li.Left
	li.Left = false
	// What the leg ended at is the channel core's word: the payee may settle
	// by a commitment older than the seqs the snapshot keeps (Signed).
	cum, _ := s.payer.BaseAfter(m.Leg)
	gross := cum + m.RefundSat
	if m.RefundSat != 0 {
		s.snap.Credits = append(s.snap.Credits, CreditRec{
			Leg: m.Leg, Seq: m.Seq, RefundSat: m.RefundSat, Txid: m.RefundTxid.String(), Sent: true, At: fmtTime(s.now()),
		})
		s.logLocked("credit_returned", "leg %d: the payee returned %d sat of unused prepaid credit with seq %d, txid %s, to the payer's %q key: SPV verified to depth %d", m.Leg, m.RefundSat, m.Seq, m.RefundTxid, keys.CreditRefundKeyID(s.ch, m.Leg), s.c.Settlement.ConfirmationDepth)
		if m.Seq == settle.SeqClose {
			cum = gross
		}
	}
	if m.Seq == settle.SeqClose || m.Seq == 0 || (next == nil && reason != "reanchor") {
		// Not carried to a next leg: what the payee kept above the floor
		// is credit it did not return.
		s.creditCheckLocked(m, gross, li.Base, refundBEEF)
	}
	li.BaseAfter = cum
	li.AllBack = m.RefundSat != 0 && allCreditBack(refundBEEF)
	if prev := s.snap.Legs[m.Leg-1]; prev != nil {
		li.FloorSat = prev.FloorSat
		if m.Seq == 0 && m.RefundSat == 0 && cum == prev.BaseAfter {
			li.AllBack = prev.AllBack // it ended where the leg before did
		}
	}
	signed, ok := s.signedAtLocked(m.Seq)
	if ok {
		li.FloorSat = signed.floor
	}
	if m.Seq == settle.SeqClose || (m.Seq == 0 && s.snap.CloseAccepted) {
		// Seq 0 after the payee took the close: the close can never be
		// mined, and the payee's channel is closed.
		s.snap.Closed, s.snap.Status = true, StatusClosed
		s.strandedLocked(s.snap.WalletCoin, "channel closed")
	}
	switch {
	case next == nil || m.Seq == settle.SeqClose:
	case !wasLeft:
		next.Base = cum
	case next.Base != cum:
		// Commitments moved to the next leg on the payee's word that the
		// last commitment settled this one, and the chain shows an older
		// one. The next leg keeps the base it was signed on: the payee took
		// less on this leg than it could have.
		s.logLocked("leg_roll", "leg %d: settled on chain by seq %d, an older commitment than the one the payee named; it paid the payee %d sat less on this leg, and leg %d keeps the base its commitments were signed on (%d)", m.Leg, m.Seq, next.Base-min(cum, next.Base), m.Leg+1, next.Base)
	}
	if m.Seq != 0 {
		s.snap.Settlements = append(s.snap.Settlements, Settlement{
			Leg: m.Leg, Seq: m.Seq, Txid: m.Txid.String(), Cumulative: gross, Out0Sat: gross - min(li.Base, gross),
			Period: signed.period, Reason: reason, At: fmtTime(s.now()), Verified: true, DepthAt: fmtTime(s.now()),
		})
		s.logLocked("settlement_verified", "leg %d settled by seq %d, txid %s: SPV verified to depth %d", m.Leg, m.Seq, m.Txid, s.c.Settlement.ConfirmationDepth)
	} else {
		s.logLocked("settlement_verified", "leg %d frozen with nothing to settle", m.Leg)
	}
	if s.snap.Closed {
		s.logLocked("close", "channel closed on-chain")
		return
	}
	closing := s.snap.Closing
	if cm, err := channel.DecodeCommitment(s.snap.Pending); closing != "" && err == nil && cm.Leg == m.Leg {
		// The payee settled the leg itself before it had the close signed on
		// it: that close can never be taken.
		s.snap.Pending, s.snap.Closing = nil, ""
	} else {
		closing = ""
	}
	if next == nil {
		if closing != "" {
			err := s.closeIdlePayerLocked(closing)
			if err == nil {
				return
			}
			s.logLocked("close_refused", "the payee settled leg %d before it had the close; close again on the next leg: %v", m.Leg, err)
		}
		s.openLegLocked(ctx, "settled without a successor")
		return
	}
	s.commitLocked(ctx, "new leg")
}

// onRefundToldLocked takes a LEG_SETTLED of a leg settled already that now
// names a credit refund: the payee had given the refund up, and it was mined
// after all. Verified as with the settlement, the leg ends that much lower.
// Until the chain has it, it is kept and no commitment is signed on a next
// leg that holds none yet (returnHoldsLocked).
func (s *Station) onRefundToldLocked(ctx context.Context, m *channel.LegSettled, body []byte) {
	li := s.snap.Legs[m.Leg]
	if m.RefundSat == 0 || m.Seq != li.SettledSeq || slices.ContainsFunc(s.snap.Credits, func(r CreditRec) bool { return r.Leg == m.Leg && r.Txid == m.RefundTxid.String() }) {
		return // a resend
	}
	var beef []byte
	var err error
	if m.Seq != 0 {
		if beef, err = s.cfg.Chain.AtomicBEEF(ctx, m.Txid); err != nil {
			s.pendSettledLocked(m.Leg, body)
			return
		}
	}
	refundBEEF, err := s.cfg.Chain.AtomicBEEF(ctx, m.RefundTxid)
	if err != nil {
		s.pendSettledLocked(m.Leg, body)
		return
	}
	rt := s.recTrackerLocked()
	if err := s.payer.LegSettled(ctx, m, beef, refundBEEF, rt); err != nil {
		if settle.Retryable(err) {
			s.pendSettledLocked(m.Leg, body)
			return
		}
		s.unpendSettledLocked(m.Leg)
		s.logOnceLocked("refund told "+m.RefundTxid.String(), "credit_return_refused", "leg %d: the credit refund %s, named after the leg was settled, is refused: %v", m.Leg, m.RefundTxid, err)
		return
	}
	s.journal(op{K: opLegSettled, A: body, X: hex.EncodeToString(beef), Y: hex.EncodeToString(refundBEEF), P: rt.proof()})
	s.unpendSettledLocked(m.Leg)
	s.creditBackLocked(&channel.CreditReturned{Leg: m.Leg, RefundTxid: m.RefundTxid, RefundSat: m.RefundSat}, m.Seq, "credit refund named after the settlement", keys.CreditRefundKeyID(s.ch, m.Leg))
	li.AllBack = allCreditBack(refundBEEF)
}

// creditCheckLocked compares what the payee kept of the leg m settles
// (gross, what the leg paid in all over base, less the refund m names) with
// what the payer expects it to keep: its own settled floor, the close token
// with it at a zero-owed close. A payee that kept more, beyond dust
// and the refund's fee at the highest rate, returned less credit than it
// owed: the shortfall is logged (credit_short), counted in results and
// recorded in credits with OwedSat, the payer's evidence for a dispute.
func (s *Station) creditCheckLocked(m *channel.LegSettled, gross, base uint64, refundBEEF []byte) {
	lat, _ := s.latestLocked()
	floor, err := s.rateLocked(lat)
	if err != nil {
		return
	}
	// Late owed returns are settled on top of the floor: the payer
	// has them back already.
	// What this side's own refunds took back of settlements the payee
	// counted (Snap.TakenSat) is in the cumulative, and the payee never had
	// it: no credit either.
	expect := floor + s.snap.LateSat + s.snap.TakenSat
	if m.Seq == settle.SeqClose && channel.ZeroOwedClose(settle.SeqClose, gross, base, expect) {
		expect = min(gross, expect+channel.CloseTokenSat)
	}
	inputs := 1
	if len(refundBEEF) > 0 {
		if _, tx, _, err := transaction.ParseBeef(refundBEEF); err == nil && tx != nil {
			inputs = max(1, len(tx.Inputs))
		}
	}
	kept := gross - min(m.RefundSat, gross)
	if li := s.snap.Legs[m.Leg]; li != nil && kept > expect {
		li.ShortSat = kept - expect // evidence: a later CREDIT_RETURNED above it is taken and logged
	}
	if kept <= expect+channel.DustSat+channel.CreditFee(inputs, 2, channel.MaxCreditFeePerKB) {
		// The cumulative counts every earlier leg: what an earlier one was
		// short is returned with this one, or used up.
		for i := range s.snap.Credits {
			if e := &s.snap.Credits[i]; e.Leg < m.Leg && e.OwedSat > 0 {
				s.logLocked("credit", "leg %d: the %d sat of credit found short are settled with leg %d", e.Leg, e.OwedSat, m.Leg)
				e.Why, e.OwedSat = joinWhy(e.Why, fmt.Sprintf("settled with leg %d", m.Leg)), 0
				if s.snap.Results["credit_short"] > 0 {
					s.snap.Results["credit_short"]--
				}
			}
		}
		return
	}
	short := kept - expect
	s.snap.Results["credit_short"]++
	rec := CreditRec{
		Leg: m.Leg, Seq: m.Seq, DueSat: gross - min(expect, gross), RefundSat: m.RefundSat, OwedSat: short, At: fmtTime(s.now()),
		Why: fmt.Sprintf("the payee kept %d sat of %d paid in all; the settled floor is %d", kept, gross, expect),
	}
	if m.RefundSat != 0 {
		rec.Txid = m.RefundTxid.String()
	}
	s.snap.Credits = append(s.snap.Credits, rec)
	s.logLocked("credit_short", "leg %d seq %d: the payee kept %d sat, %d sat above the settled floor %d, and returned %d sat: %d sat of unused prepaid credit was not returned", m.Leg, m.Seq, kept, short, expect, m.RefundSat, short)
}

// leaveLegLocked moves commitments to the next leg on the payee's
// LEG_SETTLED, while the settlement it names is not yet on chain to depth.
// The payee counts nothing more on the leg from the moment it settles it, so
// a payer that waited for the block would pay nothing in between and its
// sender would run out of prepaid credit. The move is made only when it
// cannot cost the payer anything (channel.Payer.LeaveLeg): the next leg is
// funded to depth with its refund held, and the commitment named is the last
// one signed on the leg. Otherwise the payer waits for the chain. Either way
// the settlement is still verified by SPV when it is mined
// (onLegSettledLocked), and the leg is "settled" only then.
func (s *Station) leaveLegLocked(ctx context.Context, m *channel.LegSettled, body []byte) {
	li, next := s.snap.Legs[m.Leg], s.snap.Legs[m.Leg+1]
	if li == nil || li.Left || li.State != "funded" || next == nil || next.State != "funded" || s.snap.Closed || s.snap.Reanchor != nil || m.Seq == 0 || m.Seq == settle.SeqClose {
		return
	}
	if err := s.payer.LeaveLeg(m); err != nil {
		if errors.Is(err, channel.ErrSettlement) {
			s.logOnceLocked(fmt.Sprintf("leave %d", m.Leg), "leg_roll", "leg %d: the payee says it settled the leg; commitments stay on it until the settlement is verified on chain: %v", m.Leg, err)
		}
		return
	}
	s.journal(op{K: opLegLeft, A: append(json.RawMessage(nil), body...)})
	_, cum := s.payer.Best()
	li.Left, next.Base = true, cum
	s.logLocked("leg_roll", "leg %d: the payee settled it by seq %d (%s, not yet verified on chain), the last commitment signed on it; commitments continue on leg %d at once", m.Leg, m.Seq, m.Txid, m.Leg+1)
	s.commitLocked(ctx, "leg rolled")
}

// maxPendingSettled bounds the LEG_SETTLED messages a payer keeps while
// their settlements wait for depth.
const maxPendingSettled = 8

// pendingSettledLocked lists the LEG_SETTLED bodies that wait for depth,
// oldest leg first.
func (s *Station) pendingSettledLocked() []json.RawMessage {
	var out []json.RawMessage
	for _, b := range append([]json.RawMessage{s.snap.PendingSettled, s.snap.PendingSettledNext}, s.snap.PendingSettledLater...) {
		if len(b) > 0 {
			out = append(out, b)
		}
	}
	return out
}

// pendingSettledLegLocked is the oldest leg whose LEG_SETTLED waits for
// depth (0: none). One of a leg settled already, which names a credit refund
// (onRefundToldLocked), is not counted: nothing waits behind a refund that
// may never be mined.
func (s *Station) pendingSettledLegLocked() uint32 {
	for _, b := range s.pendingSettledLocked() {
		if w, err := channel.DecodeLegSettled(b); err == nil {
			if li := s.snap.Legs[w.Leg]; li == nil || li.State != "settled" {
				return w.Leg
			}
		}
	}
	return 0
}

// setPendingSettledLocked stores the waiting LEG_SETTLED bodies: the oldest
// leg's is the one tried at each step.
func (s *Station) setPendingSettledLocked(list []json.RawMessage) {
	s.snap.PendingSettled, s.snap.PendingSettledNext, s.snap.PendingSettledLater = nil, nil, nil
	if len(list) > 0 {
		s.snap.PendingSettled = list[0]
	}
	if len(list) > 1 {
		s.snap.PendingSettledNext = list[1]
	}
	if len(list) > 2 {
		s.snap.PendingSettledLater = list[2:]
	}
}

// pendSettledLocked keeps a LEG_SETTLED until its settlement is at depth.
// One is kept per leg (the latest word on that leg), in leg order, and one
// leg's never displaces another's; beyond maxPendingSettled legs the newest
// leg's is not kept (the payee sends its last one again on a new
// connection).
func (s *Station) pendSettledLocked(leg uint32, body []byte) {
	var list []json.RawMessage
	placed := false
	b := append(json.RawMessage(nil), body...)
	for _, q := range s.pendingSettledLocked() {
		w, err := channel.DecodeLegSettled(q)
		switch {
		case err != nil:
			continue
		case w.Leg == leg:
			q, placed = b, true
		case w.Leg > leg && !placed:
			list, placed = append(list, b), true
		}
		list = append(list, q)
	}
	if !placed {
		if len(list) >= maxPendingSettled {
			s.logOnceLocked("pending settled", "error", "LEG_SETTLED of leg %d not kept: %d settlements already wait for depth", leg, len(list))
			return
		}
		list = append(list, b)
	}
	s.setPendingSettledLocked(list)
}

// unpendSettledLocked drops the LEG_SETTLED kept for leg.
func (s *Station) unpendSettledLocked(leg uint32) {
	var list []json.RawMessage
	for _, q := range s.pendingSettledLocked() {
		if w, err := channel.DecodeLegSettled(q); err == nil && w.Leg != leg {
			list = append(list, q)
		}
	}
	s.setPendingSettledLocked(list)
}

// commitLocked signs the next commitment when it would raise the best: the
// rated reconciled floor plus the late owed returns it verified
// (Snap.LateSat) plus headroom (the HeadroomPolicy seam:
// HeadroomPeriods periods of recent spend plus the tolerance on the floor,
// within prepay_cap_sat), clamped to what the active leg holds. It opens the
// next leg early when the active one is near its deposit (the DepositPolicy
// seam).
func (s *Station) commitLocked(ctx context.Context, why string) {
	if s.netSettleLocked() {
		return // net-settle: no commitments
	}
	if s.gateWait {
		return // the payer's receive counter was never read: nothing is signed on it
	}
	if s.snap.Withhold || s.snap.Closed || s.snap.Status != StatusAccepted || len(s.snap.Pending) > 0 {
		return
	}
	if re := s.snap.Reanchor; re != nil && (re.State != reReleased || !re.Broadcast) {
		return // the leg is being re-anchored: the payee counts nothing more on it
	}
	if s.snap.ReanchorRefused != 0 {
		return // the active leg rests on a settlement this side refused: nothing more is signed
	}
	if s.returnHoldsLocked() {
		return // a CREDIT_RETURNED waits for the chain: the next leg's base may move
	}
	leg := s.payer.ActiveLeg()
	li := s.snap.Legs[leg]
	if leg == 0 || li == nil || li.State != "funded" {
		return
	}
	if next := s.snap.Legs[leg+1]; next != nil && next.State == "funded" && next.ReanchorOf == 0 {
		// The next leg is funded: the payee is settling this one and counts
		// nothing more on it. A commitment signed here now would be refused,
		// and would stand in the way of the move to the next leg.
		if at, ok := s.fundedAt[leg+1]; ok && s.now().Sub(at) < s.cfg.Policy.RollHold {
			return
		}
	}
	lat, period := s.latestLocked()
	floor, err := s.rateLocked(lat)
	if err != nil {
		return
	}
	spend := s.snap.Spend.Expected()
	if spend == 0 {
		spend = s.cfg.Policy.InitialSpendSat
	}
	head := satMul(s.cfg.Policy.HeadroomPeriods, spend)
	head = satAdd(head, satMul(floor, s.c.Settlement.ReconciliationToleranceBp)/10_000)
	head = min(head, s.c.Settlement.PrepayCapSat)
	// Late owed returns are settled on top of the floor: the
	// commitments target floor + late total + headroom, so the payee's own
	// settlement finds one at or above floor + late.
	want := satAdd(satAdd(floor, s.snap.LateSat), head)
	seq, best := s.payer.Best()
	limit := li.Base + li.DepositSat - li.SettleFeeSat
	if want > limit {
		want = limit
	}
	if want <= best && !s.payer.SignedOn(leg) {
		// Credit came back with the leg before, so the best signed is above
		// what this leg needs, and a commitment below it is refused. With
		// nothing signed the leg could neither pay nor settle: sign the best
		// again, on this leg. It was within the prepay cap when first signed,
		// and the floor has only risen since.
		if best > limit {
			s.logOnceLocked(fmt.Sprintf("best %d", leg), "error", "leg %d: its deposit of %d sat cannot hold the best commitment signed, %d sat over the leg's base: nothing is signed on it", leg, li.DepositSat, best-min(li.Base, best))
		} else {
			want = best
		}
	}
	if limit-min(want, limit) < s.rollMarginLocked(li) && s.snap.Legs[leg+1] == nil {
		s.openLegLocked(ctx, "deposit near its end")
	}
	if want < best || (want == best && s.payer.SignedOn(leg)) || want <= li.Base {
		return
	}
	if seq+1 > settle.MaxSeq {
		return
	}
	sum, err := s.commitSummaryLocked(lat, seq+1)
	if err != nil {
		return
	}
	cm, err := s.payer.Commit(want, sum)
	if err != nil {
		s.logLocked("error", "commit: %v", err)
		return
	}
	s.journal(op{K: opCommit, Cum: want, S: refOf(sum)})
	s.recordSignedLocked(cm.Seq, want, period)
	b, err := cm.Encode()
	if err != nil {
		return
	}
	s.snap.Pending = b
	_ = s.sendLocked(channel.TypeCommitment, b)
	s.logLocked("commitment", "signed seq %d leg %d cumulative %d (floor %d + headroom %d, period %d, %s)", cm.Seq, leg, want, floor, want-floor, period, why)
}

func (s *Station) recordSignedLocked(seq uint32, cum, period uint64) {
	s.snap.Signed[seq] = cum
	s.snap.SeqPeriod[seq] = period
	if len(s.snap.Signed) > maxSigned {
		ks := make([]uint32, 0, len(s.snap.Signed))
		for k := range s.snap.Signed {
			ks = append(ks, k)
		}
		sort.Slice(ks, func(i, j int) bool { return ks[i] < ks[j] })
		for _, k := range ks[:len(ks)-maxSigned] {
			delete(s.snap.Signed, k)
			delete(s.snap.SeqPeriod, k)
		}
	}
}

// closeLocked sends CLOSE and the close commitment, output 0 to the payee's
// derived "<channel_id> close" key. It pays what was
// used: its cumulative is the final reconciled summary's settled
// floor, or the leg's base plus the close token when nothing is owed above
// the base, never the best signed, whose headroom is prepaid credit
// (channel.SettledCumulative). A payee that has reconciled a later period
// refuses it (close_not_final); the payer then closes again over that
// period (closeAgainLocked).
func (s *Station) closeLocked(ctx context.Context, reason string) error {
	if s.snap.Closed || s.snap.Status != StatusAccepted {
		return fmt.Errorf("%w: channel is %s", ErrNotYet, s.snap.Status)
	}
	if s.snap.Closing != "" && s.rec.Last() <= s.snap.ClosePeriod && s.snap.LateSat <= s.snap.CloseLateSat && len(s.snap.Pending) > 0 {
		return s.sendLocked(channel.TypeCommitment, s.snap.Pending) // signed already over the latest period
	}
	if s.netSettleLocked() {
		return s.netClosePayerLocked(reason)
	}
	if s.snap.Closing != "" && s.snap.CloseAccepted {
		return nil // the payee has it: its LEG_SETTLED ends the channel
	}
	leg := s.payer.ActiveLeg()
	li := s.snap.Legs[leg]
	if li == nil || li.State != "funded" {
		return s.closeIdlePayerLocked(reason)
	}
	lat, period := s.latestLocked()
	floor, err := s.rateLocked(lat)
	if err != nil {
		return err
	}
	// Late owed returns are paid on top of the floor: the payer has
	// them back already, and the cumulative still counts them.
	cum, ok := channel.SettledCumulative(li.Base, floor+s.snap.LateSat)
	if !ok {
		return fmt.Errorf("%w: leg %d's base %d", ErrNotYet, leg, li.Base)
	}
	// Nothing owed above the leg's base: the close still settles
	// cooperatively, paying the payee the minimal commitment token and the
	// payer the rest less the settle fee.
	zero := channel.ZeroOwedClose(settle.SeqClose, cum, li.Base, floor+s.snap.LateSat)
	if b, err := (&channel.Close{Reason: channel.ReasonToken(reason)}).Encode(); err == nil {
		_ = s.sendLocked(channel.TypeClose, b)
	}
	sum, err := s.commitSummaryLocked(lat, settle.SeqClose)
	if err != nil {
		return err
	}
	cm, err := s.payer.Close(cum, sum)
	if err != nil {
		return err
	}
	s.journal(op{K: opCloseCommit, Cum: cum, S: refOf(sum)})
	s.recordSignedLocked(cm.Seq, cum, period)
	s.snap.Closing, s.snap.ClosePeriod, s.snap.CloseLateSat, s.snap.CloseAccepted = reason, period, s.snap.LateSat, false
	b, err := cm.Encode()
	if err != nil {
		return err
	}
	s.snap.Pending = b
	if zero {
		s.logLocked("close", "close commitment signed: nothing owed on leg %d, cumulative %d pays the %d sat close token over period %d (%s)", leg, cum, channel.CloseTokenSat, period, reason)
	} else {
		s.logLocked("close", "close commitment signed: cumulative %d, the settled floor over period %d (%s); prepaid credit above it is not paid", cum, period, reason)
	}
	return s.sendLocked(channel.TypeCommitment, b)
}

// upgradeCloseLocked finds that the payee took the close of a file of an
// earlier version, which did not record it (Snap.CloseAccepted): the close is
// signed and no longer waits for an answer, and the last answer logged was no
// refusal of it.
func (s *Station) upgradeCloseLocked() {
	if s.snap.Closing == "" || s.snap.Closed || s.snap.CloseAccepted || len(s.snap.Pending) > 0 || s.netSettleLocked() {
		return
	}
	refusal := fmt.Sprintf("seq %d refused", settle.SeqClose)
	for i := len(s.snap.Events) - 1; i >= 0; i-- {
		switch e := s.snap.Events[i]; {
		case e.Kind == "commitment_refused" && strings.HasPrefix(e.Detail, refusal):
			return
		case e.Kind == "close" && strings.HasPrefix(e.Detail, "close commitment signed"):
			s.snap.CloseAccepted = true
			s.logLocked("close", "the payee took the close signed on leg %d; waiting for its settlement", s.payer.ActiveLeg())
			return
		}
	}
	s.logLocked("close", "a close was signed and the file does not say what the payee answered. If the payee's channel is closed and this one does not close, take back the deposits (the payer does so at each leg's refund lock time) and open a new channel with a new -state file")
}

// closeIdlePayerLocked ends the channel with no funded leg: every leg is
// settled, or opened and its funding never sent, so there is nothing to sign.
// It sends CLOSE alone (again on every new connection). While service is
// owed above what the last leg settled, the next leg has to be funded first.
func (s *Station) closeIdlePayerLocked(reason string) error {
	var last *legInfo
	for _, l := range s.sortedLegs() {
		switch {
		case l.State == "settled":
			last = l
		case l.State == "opened" || (l.State == "acked" && !l.FundingTried):
		default:
			return fmt.Errorf("%w: no funded active leg", ErrNotYet)
		}
	}
	if last == nil || s.snap.Reanchor != nil || len(s.snap.PendingSettled) > 0 {
		return fmt.Errorf("%w: no funded active leg", ErrNotYet)
	}
	// The payee may have reconciled a period whose summary of the payee is
	// still on its way here: what it bills is not known yet.
	if n := s.rec.Last() + 1; len(s.snap.Own[n]) > 0 && len(s.snap.Peer[n]) == 0 {
		return fmt.Errorf("%w: no funded active leg, and the payee's summary of period %d is not here yet", ErrNotYet, n)
	}
	// Nor what this side has metered in the period that is running. What is
	// metered past the contract's last whole period is never reconciled
	// (closePeriodsLocked), so nothing is waited for there.
	now, err := s.owedLocked()
	if err != nil {
		return err
	}
	closed, err := s.owedOfLocked(s.m.ClosedUnits())
	if err != nil {
		return err
	}
	if now > closed && s.inWindowLocked(s.m.Closed()+1) {
		return fmt.Errorf("%w: no funded active leg, and %d sat of service in the running period is not reconciled yet", ErrNotYet, now-closed)
	}
	lat, _ := s.latestLocked()
	floor, err := s.rateLocked(lat)
	if err != nil {
		return err
	}
	last.paidFor(floor, &s.snap)
	// Else what the payee kept above the floor the leg settled at may be on
	// its way back: this side cannot tell that from service used before the
	// settlement. It pays for no service, also when a later floor has used it
	// up: the payee returns it all the same. A leg of a state file with no
	// FloorSat counts only as paid for late returns: the next leg, or the
	// return, comes first.
	floor, paid := satAdd(floor, s.snap.LateSat), last.BaseAfter
	// With all credit back nothing of it is: what a settlement never mined
	// would have paid is in it too, and no later leg can be charged for that.
	if at := satAdd(last.FloorSat, s.snap.LateSat); !last.AllBack && paid > satAdd(at, channel.DustSat) {
		paid = at
	}
	if floor > paid {
		return fmt.Errorf("%w: %d sat is owed above what leg %d settled: the next leg pays it", errOwesLeg, floor-paid, last.Index)
	}
	s.snap.Closing, s.snap.ClosedIdle = reason, true
	s.snap.Closed, s.snap.Status = true, StatusClosed
	s.strandedLocked(s.snap.WalletCoin, "channel closed")
	if l := s.snap.Legs[last.Index+1]; l != nil {
		for i := len(s.ops) - 1; i >= 0; i-- {
			if s.ops[i].K == opOpen || s.ops[i].K == opReopen {
				s.strandedLocked(s.ops[i].Open, "channel closed, funding never sent")
				break
			}
		}
	}
	s.logLocked("close", "channel closed with no leg funded: every leg is settled already (%s)", reason)
	if s.durableLocked() == nil {
		s.sendIdleCloseLocked()
	}
	return nil
}

// creditDue is the credit the payee of a payer's closed channel has yet to
// return: what the last leg kept above the floor it settled at or, after a
// close commitment, what the payer found short (credit_short).
func creditDue(sn *snapshot) (sat uint64) {
	var last *legInfo
	for _, l := range sn.Legs {
		if l.State == "settled" && (last == nil || l.Index > last.Index) {
			last = l
		}
	}
	if !sn.Closed || last == nil {
		return 0
	}
	if sn.ClosedIdle {
		if at := satAdd(satAdd(last.FloorSat, sn.LateSat), sn.TakenSat); last.BaseAfter > satAdd(at, channel.DustSat) {
			return last.BaseAfter - at
		}
		return 0
	}
	for _, r := range sn.Credits {
		if r.Leg == last.Index {
			sat += r.OwedSat
		}
	}
	return sat
}

// paidFor notes that service of used sat in all is paid for by what the payee
// kept of the settled leg l, as far as that goes, when it returned all the
// credit: it settled by an older commitment whose headroom covered periods
// reconciled since.
func (l *legInfo) paidFor(used uint64, sn *snapshot) {
	if l.AllBack {
		l.FloorSat = max(l.FloorSat, min(used, sn.servicePaid(l.BaseAfter)))
	}
}

// servicePaid is what of kept, where a payer's settled leg ended, paid for
// service: late returns are back with the payer, and a settlement that was
// never mined paid nothing, though the cumulative counts both.
func (sn *snapshot) servicePaid(kept uint64) uint64 {
	kept -= min(kept, sn.TakenSat)
	return kept - min(kept, sn.LateSat)
}

// allCreditBack reports whether refund, a verified return of credit (Atomic
// BEEF), returned all the payee owed on the leg. It did when it has change:
// the payee takes change only from what is left of the tokens above all that
// is due (channel.CreditSplit, returnOwedLocked). With none it may have been
// short of tokens, and the rest is still to come.
func allCreditBack(refund []byte) bool {
	_, tx, _, err := transaction.ParseBeef(refund)
	return err == nil && tx != nil && len(tx.Outputs) > 1
}

// sendIdleCloseLocked tells the payee of a close with no funded leg.
func (s *Station) sendIdleCloseLocked() {
	if b, err := (&channel.Close{Reason: channel.ReasonToken(s.snap.Closing)}).Encode(); err == nil && s.snap.ClosedIdle {
		_ = s.sendLocked(channel.TypeClose, b)
	}
}

// closeAgainLocked signs the close again over the latest reconciled period
// when the payee refused the one signed (close_not_final) and a later period
// has reconciled since, or this side has verified a late owed return since
// (the close then pays the floor plus a larger late total).
func (s *Station) closeAgainLocked(ctx context.Context) {
	if s.snap.Closing == "" || s.snap.Closed || len(s.snap.Pending) > 0 || (s.rec.Last() <= s.snap.ClosePeriod && s.snap.LateSat <= s.snap.CloseLateSat) {
		return
	}
	if s.snap.CloseAgain >= maxCloseAgain {
		s.logOnceLocked("close again", "close_refused", "the payee refused the close %d times as not final; no more closes are signed, the deposit comes back by the refund at its lock time", s.snap.CloseAgain)
		return
	}
	s.snap.CloseAgain++
	if err := s.closeLocked(ctx, s.snap.Closing); err != nil {
		s.logOnceLocked("close again", "error", "close again over period %d: %v", s.rec.Last(), err)
	}
}

// refundMaturedLocked takes back the deposit of each leg whose refund has
// matured unsettled: the payee missed its refund-safety settlement, or
// vanished. A leg whose funding was attempted counts, sent for sure or
// not: its deposit may be in the 2-of-2. A refund the chain does not take
// (the funding never got there, say) is tried again at each step.
//
// A leg the payee settled with nothing on it (LEG_SETTLED seq 0: it held
// no commitment, and any credit an earlier roll carried came back in a
// credit refund) still holds its whole deposit in the 2-of-2: it is taken
// back too, the leg staying "settled" with the refund's txid.
func (s *Station) refundMaturedLocked(ctx context.Context, h uint32) {
	for _, l := range s.sortedLegs() {
		if l.RefundLost != "" {
			continue
		}
		if l.RefundTxid != "" && !l.RefundDeep && (l.State == "refunded" || l.SettledSeq == 0) {
			s.refundAgainLocked(ctx, l)
			continue
		}
		// A re-anchored leg counts too: until its settlement is seen on
		// chain the deposit may still be in it (the refund is refused as a
		// double spend once the re-anchor is mined).
		out := l.State == "funded" || l.State == "refund_failed" || l.State == "broadcast" || l.State == "reanchored" || (l.State == "acked" && l.FundingTried && l.ReanchorOf == 0)
		nothing := l.State == "settled" && l.SettledSeq == 0 && l.SettleTxid == "" && l.RefundTxid == ""
		if (!out && !nothing) || h < l.RefundLockTime {
			continue
		}
		if nothing {
			if _, err := s.refundLocked(ctx, l.Index); errors.Is(err, ErrNotAnswered) {
				s.noVerdictLocked("refund", l.Index)
			} else if err != nil {
				s.logOnceLocked(fmt.Sprintf("refund %d", l.Index), "refund_refused", "leg %d (settled with nothing on it): %v", l.Index, err)
			}
			l.State = "settled"
			continue
		}
		_, err := s.refundLocked(ctx, l.Index)
		if err == nil {
			continue
		}
		if l.RefundLost == "" && (errors.Is(err, ErrNotAnswered) || ctx.Err() != nil) {
			s.noVerdictLocked("refund", l.Index)
			continue // no verdict: asked again at the next step
		}
		s.logOnceLocked(fmt.Sprintf("refund %d", l.Index), "refund_refused", "leg %d: %v", l.Index, err)
		if l.State == "funded" {
			l.State = "refund_failed"
		}
	}
}

// refundedLocked goes on from legs this side's refund ended, once it is at
// depth. A leg with nothing signed on it is over whatever the payee says: the
// next one is opened (its funding settles the old one at the payee). A leg
// the payee ended with nothing (LEG_SETTLED seq 0) though commitments were
// signed on it is no longer provisional: none of them can be mined.
func (s *Station) refundedLocked(ctx context.Context) {
	for _, l := range s.sortedLegs() {
		if id, err := chainhash.NewHashFromHex(l.RefundLost); err == nil && l.RefundLost != "" {
			s.resolveLegLocked(ctx, l, *id)
		}
		if !l.RefundDeep {
			continue
		}
		if tx, err := s.payer.Refund(l.Index); err == nil {
			s.resolveLegLocked(ctx, l, *tx.TxID())
		}
		if l.State == "refunded" && s.payer.ActiveLeg() == l.Index && !s.payer.SignedOn(l.Index) && s.snap.Legs[l.Index+1] == nil && s.snap.Status == StatusAccepted && !s.snap.Closed {
			s.openLegLocked(ctx, fmt.Sprintf("leg %d refunded, nothing signed on it", l.Index))
		}
	}
}

// resolveLegLocked ends the question what spent a leg the payee ended with
// nothing (LEG_SETTLED seq 0) though commitments were signed on it, with
// proof of the transaction id that did. A commitment after all: what it paid
// is added to the next leg's base, so that it is not paid twice.
func (s *Station) resolveLegLocked(ctx context.Context, l *legInfo, id chainhash.Hash) {
	if _, ok := s.payer.Provisional(l.Index); !ok {
		return
	}
	beef, err := s.cfg.Chain.AtomicBEEF(ctx, id)
	if err != nil {
		return
	}
	rt := s.recTrackerLocked()
	paid, err := s.payer.ResolveLeg(ctx, l.Index, id, beef, rt)
	if _, open := s.payer.Provisional(l.Index); open {
		s.logOnceLocked(fmt.Sprintf("resolve %d", l.Index), "error", "leg %d: the transaction that spent it, %s, proves nothing yet: %v", l.Index, id, err)
		return
	}
	s.journal(op{K: opResolved, Leg: l.Index, X: hex.EncodeToString(beef), Y: id.String(), P: rt.proof()})
	if paid == 0 {
		return
	}
	l.BaseAfter += paid
	l.AllBack = false // paid above what the payee says it kept
	if next := s.snap.Legs[l.Index+1]; next != nil && err == nil {
		next.Base += paid
	}
	s.logLocked("settlement_refused", "leg %d: the payee said that it settled nothing on it, and mined a commitment after all (%s, %d sat): the next leg does not pay it again (bflow-audit has the evidence)", l.Index, id, paid)
	if err != nil {
		s.logLocked("error", "leg %d: %v", l.Index, err)
	}
}

// refundProofLocked reads this side's refund of l from the chain.
func (s *Station) refundProofLocked(ctx context.Context, l *legInfo) ([]byte, chainhash.Hash, error) {
	tx, err := s.payer.Refund(l.Index)
	if err != nil {
		return nil, chainhash.Hash{}, err
	}
	beef, err := s.cfg.Chain.AtomicBEEF(ctx, *tx.TxID())
	return beef, *tx.TxID(), err
}

// tookBackLocked ends the leg of a LEG_SETTLED whose settlement can never be
// mined: this side's refund of the leg is, to depth. It reports whether it
// did. With the next leg funded the payee counts on the settlement it named,
// and so does this side from here (channel.Payer.TookBack), at no cost: the
// refund returned the whole deposit. Without one the payee, which sees the
// same refund, says what it makes of the leg: its next LEG_SETTLED. So it
// does when it named a credit refund with the settlement: that refund lowers
// what this side counts as paid, so it is counted only once the chain shows
// it. A close this side signed has no next leg: the channel is closed.
func (s *Station) tookBackLocked(ctx context.Context, m *channel.LegSettled, body []byte) bool {
	li, next := s.snap.Legs[m.Leg], s.snap.Legs[m.Leg+1]
	if m.Seq == 0 || !li.RefundDeep || li.ReanchorOf != 0 || s.snap.Reanchor != nil {
		return false
	}
	if m.Seq == settle.SeqClose {
		if _, signed := s.snap.Signed[settle.SeqClose]; !signed {
			return false
		}
		s.unpendSettledLocked(m.Leg)
		li.State, li.BaseAfter = "settled", li.Base
		if prev := s.snap.Legs[m.Leg-1]; prev != nil {
			li.FloorSat = prev.FloorSat
		}
		s.logLocked("settlement_lost", "leg %d: the close the payee names was never mined; this side's refund %s is, to depth. The channel is closed, and the close paid nothing", m.Leg, li.RefundTxid)
		s.creditCheckLocked(&channel.LegSettled{Leg: m.Leg}, li.Base, li.Base, nil)
		s.snap.Closed, s.snap.Status = true, StatusClosed
		s.strandedLocked(s.snap.WalletCoin, "channel closed")
		s.logLocked("close", "channel closed")
		return true
	}
	signed, ok := s.signedAtLocked(m.Seq)
	cum := signed.cum
	if !ok || next == nil || next.State == "opened" || next.State == "acked" || next.State == "broadcast" {
		return false
	}
	beef, _, err := s.refundProofLocked(ctx, li)
	if err != nil {
		return false
	}
	var refundBEEF []byte
	if m.RefundSat != 0 {
		if refundBEEF, err = s.cfg.Chain.AtomicBEEF(ctx, m.RefundTxid); err != nil {
			return false
		}
	}
	rt := s.recTrackerLocked()
	if err := s.payer.TookBack(ctx, m, cum, beef, refundBEEF, rt); err != nil {
		if settle.Retryable(err) {
			return false
		}
		s.logOnceLocked(fmt.Sprintf("took back %d", m.Leg), "error", "leg %d: this side's refund took the deposit, and the settlement the payee names (seq %d) cannot be counted: %v", m.Leg, m.Seq, err)
		return false
	}
	s.journal(op{K: opTookBack, A: append(json.RawMessage(nil), body...), Cum: cum, X: hex.EncodeToString(beef), Y: hex.EncodeToString(refundBEEF), P: rt.proof()})
	s.unpendSettledLocked(m.Leg)
	wasLeft, net := li.Left, cum-m.RefundSat
	li.State, li.SettledSeq, li.BaseAfter, li.Left = "settled", m.Seq, net, false
	li.FloorSat = signed.floor
	if m.RefundSat != 0 {
		s.snap.Credits = append(s.snap.Credits, CreditRec{
			Leg: m.Leg, Seq: m.Seq, RefundSat: m.RefundSat, Txid: m.RefundTxid.String(), Sent: true, At: fmtTime(s.now()),
		})
	}
	took := cum - min(li.Base, cum)
	s.snap.TakenSat += took
	if !wasLeft {
		next.Base = net
	}
	s.logLocked("settlement_lost", "leg %d: the settlement the payee names (seq %d, %s) can never be mined: this side's refund %s is, to depth. The leg counts as settled at %d all the same, as the payee counts it: %d sat of it were never paid", m.Leg, m.Seq, m.Txid, li.RefundTxid, net, took)
	if cm, err := channel.DecodeCommitment(s.snap.Pending); err == nil && cm.Leg == m.Leg {
		if s.snap.Closing != "" {
			s.snap.Closing = ""
			s.logLocked("close_refused", "the payee had settled leg %d before it had the close; close again on leg %d", m.Leg, m.Leg+1)
		}
		s.snap.Pending = nil // signed on a leg that is over
	}
	s.commitLocked(ctx, "new leg")
	return true
}

// refundAgainLocked sends the refund of l, which the chain took once, again
// until it is at depth: the network may drop it.
func (s *Station) refundAgainLocked(ctx context.Context, l *legInfo) {
	site := fmt.Sprintf("refund again %d", l.Index)
	if l.RefundDeep = s.atDepthLocked(ctx, l.RefundTxid); l.RefundDeep {
		s.forgetLocked(site)
		return
	}
	tx, err := s.payer.Refund(l.Index)
	if err == nil {
		if err = s.broadcastLocked(ctx, tx); err != nil && s.refundHeldLocked(ctx, l.Index, tx, err) {
			return
		}
	}
	if l.RefundLost != "" {
		l.RefundTxid = ""
		if l.State == "refunded" {
			l.State = "refund_failed" // the payee's LEG_SETTLED ends it
		}
		return
	}
	if err != nil && !errors.Is(err, ErrNotAnswered) {
		s.logOnceLocked(site, "refund_refused", "leg %d: refund %s is not at depth and not taken again by the chain; it is sent at every step until it is: %v", l.Index, l.RefundTxid, err)
	}
}

// resendPayerLocked re-sends what the payee may have missed on a new
// connection.
func (s *Station) resendPayerLocked(ctx context.Context) {
	switch s.snap.Status {
	case "":
		s.proposeLocked()
		return
	case StatusProposed:
		s.proposeLocked()
		return
	}
	s.resendLocked()
	s.sendIdleCloseLocked()
	for _, l := range s.sortedLegs() {
		if l.State == "opened" && len(l.OpenBody) > 0 && !s.snap.Closed {
			_ = s.sendLocked(channel.TypeOpen, l.OpenBody)
		}
	}
	s.resendReanchorLocked(true)
	if len(s.snap.Pending) > 0 {
		_ = s.sendLocked(channel.TypeCommitment, s.snap.Pending)
	}
}

// stepPayerLocked is the payer's periodic work.
func (s *Station) stepPayerLocked(ctx context.Context) {
	if s.snap.Status == "" {
		s.proposeLocked()
		return
	}
	if s.snap.Status == StatusDead {
		// Nothing more is paid or sent, but a deposit that may be on chain
		// is still taken back.
		s.refundMaturedLocked(ctx, s.heightLocked(ctx))
		return
	}
	if s.snap.Status != StatusAccepted && s.snap.Status != StatusClosed {
		return
	}
	if s.netSettleLocked() {
		// Net-settle: no legs and no commitments; the sovereign step pays.
		s.closePeriodsLocked(ctx) // closed: only sends again what the peer lacks
		return
	}
	h := s.heightLocked(ctx)
	s.stepReturnedLocked(ctx)
	if !s.snap.Closed {
		s.closePeriodsLocked(ctx)
	}
	for leg := range s.snap.PendingFunded {
		s.fundLocked(ctx, leg)
	}
	// A counter-signed leg whose funding is not out yet (the send failed,
	// got no verdict, or was never made) is sent at each step until its
	// refund has matured.
	for _, l := range s.sortedLegs() {
		if l.State == "acked" && (h < l.RefundLockTime || l.ReanchorOf != 0) {
			s.fundLocked(ctx, l.Index)
		}
		// One the chain took and has not mined is sent again until then:
		// the network may have dropped it.
		if l.State == "broadcast" && h != 0 && h < l.RefundLockTime {
			if tx, err := s.payer.FundingTx(l.Index); err == nil {
				if err := s.broadcastLocked(ctx, tx); err != nil && !chainHolds(err) && !errors.Is(err, ErrNotAnswered) {
					s.logOnceLocked(fmt.Sprintf("fund %d", l.Index), "error", "funding of leg %d is not mined and not taken again by the chain; it is sent at every step until it is: %v", l.Index, err)
				}
			}
		}
	}
	s.stepReanchorLocked(ctx)
	// The first leg is opened when the contract is accepted. When it could
	// not be then (no chain tip, a wallet that said no, a leg that could not
	// be built), it is tried again here, and so is any leg whose wallet
	// coin is on file: that coin is paid for and must not be left behind.
	// The first leg has a window (Policy.FirstLegWindow, below the payee's
	// unfunded TTL): past it the contract is dead and nothing is paid.
	if s.firstLegLateLocked() {
		return
	}
	if s.snap.Status == StatusAccepted && !s.snap.Closed {
		switch {
		case s.snap.WalletCoin != nil:
			s.openLegLocked(ctx, "wallet coin on file")
		case len(s.snap.Legs) == 0:
			s.openLegLocked(ctx, "first leg")
		case s.payer.ActiveLeg() == 0:
			// The last leg ended with no successor, and the next could not be
			// opened then (no connection, a wallet that said no).
			if ls := s.sortedLegs(); ls[len(ls)-1].State == "settled" {
				s.openLegLocked(ctx, "settled without a successor")
			}
		}
	}
	s.openAheadLocked(ctx, h)
	s.resendFundedLocked()
	s.reopenStaleLocked(ctx, h)
	// A CHANNEL_OPEN still unacked a step after it was sent is sent again:
	// the payee answers a resend with its stored ack, or counter-signs now
	// if it could not read the chain tip before (it never counter-signs
	// blind).
	for _, l := range s.sortedLegs() {
		if l.State != "opened" || len(l.OpenBody) == 0 || s.snap.Closed {
			delete(s.openSeen, l.Index)
			continue
		}
		if s.openSeen[l.Index] && s.saveErr == nil {
			_ = s.sendLocked(channel.TypeOpen, l.OpenBody)
		}
		s.openSeen[l.Index] = true
	}
	for _, b := range s.pendingSettledLocked() {
		m, err := channel.DecodeLegSettled(b)
		if err != nil {
			continue
		}
		li := s.snap.Legs[m.Leg]
		over := li != nil && li.State == "settled"
		s.onLegSettledLocked(ctx, b)
		if !over {
			break // later legs wait behind it
		}
	}
	s.refundMaturedLocked(ctx, h)
	s.refundedLocked(ctx)
	// A COMMITMENT still unanswered a step later is sent again (the payee
	// answers an exact resend once it holds it durably).
	if len(s.snap.Pending) > 0 && s.pendingSeen && !s.snap.Closed {
		_ = s.sendLocked(channel.TypeCommitment, s.snap.Pending)
	}
	s.pendingSeen = len(s.snap.Pending) > 0
	s.closeAgainLocked(ctx)
	s.settleAskedLocked(ctx)
	// Behind (an own summary waits for the payee's): hold the commitment for
	// the catch-up's own, but at most stepBehindHold steps, so a payee that
	// never answers does not stall commitments.
	if s.stepMayCommitLocked() {
		s.commitLocked(ctx, "step")
	}
}

// stepMayCommitLocked counts a step taken while behind and reports whether
// the step may commit: not behind, or behind for more than stepBehindHold
// consecutive steps.
func (s *Station) stepMayCommitLocked() bool {
	return !s.gateWait && s.stepGate(s.behindLocked(), s.connectedLocked())
}

// stepGate counts only connected steps: offline the payer is always behind
// (nothing reaches it), so an outage must not use up the hold, and the
// first steps after Connect (which zeroes the count) are held while the
// payee's summaries catch up.
func (s *Station) stepGate(behind, connected bool) bool {
	if !behind {
		s.behindSteps = 0
		return true
	}
	if !connected {
		return false
	}
	s.behindSteps++
	return s.behindSteps > stepBehindHold
}

// stepBehindHold is how many steps a behind payer holds its step commitment.
const stepBehindHold = 2

func satAdd(a, b uint64) uint64 {
	s, c := bits.Add64(a, b, 0)
	if c != 0 {
		return ^uint64(0)
	}
	return s
}

func satMul(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	if hi != 0 {
		return ^uint64(0)
	}
	return lo
}
