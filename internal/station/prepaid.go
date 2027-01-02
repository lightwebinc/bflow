package station

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/summary"
)

// A prepaid link (docs/protocol.md "Sovereign mode") is two prepay channels
// between two stations, one each way, run by each station's Host
// (Neighbor.Prepay). The halves share nothing: each funds, commits, settles
// and closes on its own, with the payer and payee code every prepay channel
// runs. This file is what a link adds: legs opened ahead of need
// (Policy.PrepaidLink), and a close that is kept on file until each half has
// ended, also when the neighbor is gone.

const (
	// aheadSlackBlocks is the blocks a next leg is opened ahead of the
	// active one's end, past twice the confirmation depth: room for a wallet
	// that takes its time and for blocks that come close together.
	aheadSlackBlocks = 6
	// blockSec is the average time between two blocks.
	blockSec = 600
	// giveUpBlocks is how long a half asked to close waits, with no deposit
	// left in the channel, for the other side to end it or to pay what is
	// still owed. Then it ends the channel alone.
	giveUpBlocks = 36
	// closeTellMax bounds the doublings of the wait between two CLOSE
	// messages of a payee half.
	closeTellMax = 6
)

// aheadBlocksLocked is how many blocks before the active leg can take no
// more commitments the next one is opened (0: not ahead).
func (s *Station) aheadBlocksLocked() uint64 {
	p := s.cfg.Policy
	if !p.PrepaidLink {
		return 0
	}
	// Never more than a third of a leg's life, or a leg would be replaced as
	// soon as it is funded.
	return min(2*s.c.Settlement.ConfirmationDepth+aheadSlackBlocks, uint64(p.RefundBlocks)/3)
}

// rollMarginLocked is how near its deposit's end a leg is when the next one
// is opened: Policy.RollMarginSat, and on a prepaid link at least what is
// spent at the recent rate while a funding waits for its blocks, up to half
// the deposit.
func (s *Station) rollMarginLocked(li *legInfo) uint64 {
	m := s.cfg.Policy.RollMarginSat
	if ahead := s.aheadBlocksLocked(); ahead > 0 {
		periods := (ahead*blockSec + s.c.Settlement.IntervalSec - 1) / s.c.Settlement.IntervalSec
		m = max(m, min(satMul(s.snap.Spend.Expected(), periods), li.DepositSat/2))
	}
	return m
}

// openAheadLocked opens the next leg of a prepaid link while the active one
// still has aheadBlocksLocked blocks before its refund lock time stops it
// from taking commitments, so that no traffic waits on a block. A quiet half
// rolls this way too.
func (s *Station) openAheadLocked(ctx context.Context, h uint32) {
	ahead := s.aheadBlocksLocked()
	leg := s.payer.ActiveLeg()
	li := s.snap.Legs[leg]
	if ahead == 0 || h == 0 || s.snap.Closed || s.snap.Closing != "" || s.snap.CloseAsk != "" {
		return
	}
	if li == nil || li.State != "funded" || s.snap.Legs[leg+1] != nil {
		return
	}
	if uint64(h)+1+uint64(s.cfg.Policy.SafetyBlocks)+ahead >= uint64(li.RefundLockTime) {
		s.openLegLocked(ctx, "refund lock time near")
	}
}

// LegNeedSat is what each leg of a payer takes from the wallet
// (Policy.LegNeedSat, defaults filled in).
func (s *Station) LegNeedSat() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cfg.Policy.LegNeedSat()
}

// WalletAskedSat is what a payer has asked of its wallet over the channel's
// life: it counts against Config.WalletBudgetSat.
func (s *Station) WalletAskedSat() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.snap.Wallet.AskedSat
}

// tipAllowance is a tip no chain reaches: a refund lock time that is a height
// above it is one above every tip.
const tipAllowance = 10_000_000

// checkPrepaidHalf is what is wrong with the policy of a paying half of a
// prepaid link: it can never open a leg, or its legs are too short, or too
// small, to be replaced in time.
func checkPrepaidHalf(pays *Station) error {
	pays.mu.Lock()
	defer pays.mu.Unlock()
	if pays.snap.Closed {
		return nil // opens no leg any more
	}
	p := pays.cfg.Policy
	minRefund := p.MinRefundBlocks
	if minRefund == 0 {
		minRefund = channel.DefaultMinRefundBlocks(uint32(pays.c.Settlement.ConfirmationDepth), p.SafetyBlocks)
	}
	if need := 2*uint64(minRefund) + reopenSlack; uint64(p.RefundBlocks) < need {
		return fmt.Errorf("%w: refund blocks %d are too few for a prepaid link: a leg needs at least %d (twice the payee's minimum refund window of %d, plus %d)", ErrConfig, p.RefundBlocks, need, minRefund, reopenSlack)
	}
	o := channel.OpenParams{
		DepositSat: p.DepositSat, SettleFeeSat: p.SettleFeeSat, RefundFeeSat: p.RefundFeeSat, FundingFeeSat: p.FundingFeeSat,
		RefundLockTime: uint32(min(uint64(p.RefundBlocks)+tipAllowance, math.MaxUint32)), //nolint:gosec // bounded
	}
	if err := o.Check(); err != nil {
		return fmt.Errorf("%w: a deposit of %d sat and %d refund blocks can never open a leg: %v", ErrConfig, p.DepositSat, p.RefundBlocks, err)
	}
	return pays.checkDepositLocked()
}

// CheckDeposit refuses a deposit per leg that is too small to carry traffic:
// a payer commits up to one prepay cap ahead of what is used, and replaces a
// leg once the roll margin or less is left of it. Below the two and the
// settlement fee a busy leg is replaced as soon as it is funded, so about
// every block takes a new deposit from the wallet. It is for a new channel: a
// station with a state file runs on, or its channel could not be closed.
func (s *Station) CheckDeposit() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.checkDepositLocked()
}

func (s *Station) checkDepositLocked() error {
	p, capSat := s.cfg.Policy, s.c.Settlement.PrepayCapSat
	if least := satAdd(satAdd(p.RollMarginSat, p.SettleFeeSat), capSat); p.DepositSat < least {
		return fmt.Errorf("%w: a deposit of %d sat per leg is too small for the contract's prepay_cap_sat of %d: about every block would take a new one from the wallet. The smallest accepted is %d sat (roll margin %d, settlement fee %d and one prepay cap)", ErrConfig, p.DepositSat, capSat, least, p.RollMarginSat, p.SettleFeeSat)
	}
	return nil
}

// whyCloseOwes opens the leg a close needs (closeAskedPayerLocked).
const whyCloseOwes = "the close pays what is owed"

// errOwesLeg refuses a close with no leg funded while service is owed above
// what the last leg paid: only a next leg can pay it.
var errOwesLeg = fmt.Errorf("%w: no funded active leg, and more is owed", ErrNotYet)

// openLegsLocked reports whether a leg of the half can still be settled.
func (s *Station) openLegsLocked() bool {
	if s.role == contract.RolePayer {
		for _, l := range s.snap.Legs {
			if l.RefundLost != "" {
				continue
			}
			switch l.State {
			case "broadcast", "funded", "reanchored":
				return true
			case "acked":
				if l.FundingTried || l.ReanchorOf != 0 {
					return true
				}
			}
		}
		return false
	}
	for _, l := range s.snap.Legs {
		if l.State == "funded" {
			return true
		}
	}
	return len(s.snap.Unbroadcast) > 0 || len(s.snap.PendingFunded) > 0 || s.snap.Reanchor != nil
}

// askCloseLocked records that the half is to close, and the period its
// close should cover: the current one, or the contract's last. It pays
// nothing; the steps do the rest (stepLink).
func (s *Station) askCloseLocked(reason string) error {
	if s.snap.CloseAsk != "" {
		return nil
	}
	n, ok := summary.PeriodOf(s.c, s.now())
	if !ok {
		n = 1
	}
	s.snap.CloseAsk, s.snap.CloseAskPeriod = reason, min(max(n, 1), lastPeriod(s.c))
	if err := s.durableLocked(); err != nil {
		s.snap.CloseAsk, s.snap.CloseAskPeriod = "", 0
		return err
	}
	s.logLocked("close", "close asked for (%s): the channel ends after period %d", reason, s.snap.CloseAskPeriod)
	return nil
}

// stepLink is one step of a half of a prepaid link: it asks for the close
// once the contract has expired, and carries a close asked for to its end.
func (s *Station) stepLink(ctx context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.gone {
		return
	}
	if s.snap.CloseAsk == "" {
		why := s.payerClosed
		if why == "" && !s.now().Before(s.c.End()) {
			why = "contract expired"
		}
		if s.snap.Closed || why == "" || s.askCloseLocked(why) != nil {
			return
		}
	}
	s.countCloseLocked()
	if s.role == contract.RolePayer {
		if !s.snap.Closed {
			s.closeAskedPayerLocked(ctx)
		}
	} else {
		s.closeAskedPayeeLocked(ctx)
	}
	if s.snap.Closed {
		s.reportUnpaidLocked()
	}
	s.finishLocked()
}

// closeWait is the time a half asked to close has waited, with the other side
// there, for the period it is to close after. It is kept and counted as
// ownWait is: while the station runs, and a share of the hold for each new
// connection or start. Used is the time since a period was last reconciled.
type closeWait struct {
	Used  time.Duration `json:"used"`
	Total time.Duration `json:"total"`
	Last  uint64        `json:"last"` // the last period reconciled then
}

// closeOverdue is how long after a period's end the other side's summary of
// it is overdue.
func (s *Station) closeOverdue() time.Duration {
	return creditWindow(s.c) + s.settleDelay() + s.peerSettleDelay() + 2*s.cfg.Policy.Grace + 30*time.Second
}

// closeReadLocked reports whether the period the close is to cover is over
// and this station's own meter has read it, or is not waited for any more.
func (s *Station) closeReadLocked() bool {
	_, end, err := summary.PeriodBounds(s.c, max(s.snap.CloseAskPeriod, 1))
	return err != nil || (!s.now().Before(end) && s.meterAt.read(s.snap.CloseAskPeriod, end, s.m.Closed()))
}

// countCloseLocked counts the wait of a close asked for. Time in which the
// other side is away, or this station's own meter is behind, is not time the
// other side had.
func (s *Station) countCloseLocked() {
	now := s.now()
	if s.snap.Closed || s.rec.Last() >= s.snap.CloseAskPeriod || !s.connLiveLocked() || !s.closeReadLocked() {
		s.closeAt = time.Time{}
		return
	}
	w, hold := closeWait{Last: s.rec.Last()}, SilentHold(s.c)
	switch was := s.snap.CloseWait; {
	case was == nil:
	case s.closeAt.IsZero():
		w.Used, w.Total = was.Used+hold/startCharge, was.Total+hold/startCharge
	default:
		gap := min(max(now.Sub(s.closeAt), 0), hold/4) // as Silence counts
		w.Used, w.Total = was.Used+gap, was.Total+gap
	}
	if was := s.snap.CloseWait; was != nil && w.Last > was.Last {
		w.Used = 0
	}
	s.snap.CloseWait, s.closeAt = &w, now
}

// closeDueLocked reports whether the close may be signed: the period it is
// to cover is reconciled, or this station's meter has read it and the other
// side's summary of it is overdue. A side that is there may have been down,
// and its meter behind: it has until it is overdue, plus SilentHold, from the
// last period reconciled, and maxWaitHolds in all. One that is away is
// overdue by the clock.
func (s *Station) closeDueLocked() bool {
	if s.rec.Last() >= s.snap.CloseAskPeriod {
		return true
	}
	if !s.closeReadLocked() {
		return false
	}
	if s.connLiveLocked() {
		w, hold := s.snap.CloseWait, SilentHold(s.c)
		return w != nil && (w.Used > s.closeOverdue()+hold || w.Total > maxWaitHolds*hold)
	}
	_, end, err := summary.PeriodBounds(s.c, max(s.snap.CloseAskPeriod, 1))
	return err != nil || s.now().After(end.Add(s.closeOverdue()))
}

func (s *Station) closeAskedPayerLocked(ctx context.Context) {
	s.closeNoLeg = "" // found again below while it lasts
	if s.snap.Status != StatusAccepted {
		// Never accepted, or dead before its first leg: nothing to sign. A
		// deposit that may be out comes back by its refund first.
		if depositsOut(&s.snap) == 0 {
			s.endLocked("the contract is " + orWord(s.snap.Status, "not proposed yet"))
		}
		return
	}
	funded := false
	for _, l := range s.snap.Legs {
		funded = funded || (l.State != "opened" && (l.State != "acked" || l.FundingTried))
	}
	if !funded {
		s.endLocked("no leg was ever funded")
		return
	}
	if s.openLegsLocked() {
		s.snap.CloseAskTip = 0
		if seq, _ := s.payer.Best(); s.snap.Closing != "" && seq != settle.SeqClose {
			// The leg the close was signed on ended without it: the close is
			// signed again, on the leg there is now.
			s.logLocked("close", "the leg the close was signed on ended without it: the close is signed again on the next leg")
			s.snap.Closing, s.snap.CloseAccepted = "", false
		}
		// Not signed for a payee that is away: it would take it when it is
		// back, before it has reported what it served.
		if s.snap.Closing == "" && s.connLiveLocked() && s.closeDueLocked() {
			if err := s.closeLocked(ctx, s.snap.CloseAsk); err != nil {
				s.logOnceLocked("close asked", "close_deferred", "close, tried again at every step: %v", err)
			}
		}
		return
	}
	if rec, own := s.unpaidLocked(); rec+own == 0 && s.closeDueLocked() && s.lastRefundedLocked() {
		// Nothing can settle the refunded leg, and nothing is owed. With
		// service unpaid a payee that comes back says that the leg ended with
		// nothing on it, and the next leg then pays: that is waited for.
		s.endAloneLocked("the last leg's deposit came back by its refund")
		return
	}
	// Every deposit is settled or refunded. Once the last period is over, as
	// for a close signed on a leg, a CLOSE alone ends the channel, or the next
	// leg pays what is owed first. With nothing owed that needs no payee: it
	// is told when it is back.
	err := fmt.Errorf("%w: the last period is not over", ErrNotYet)
	if s.closeDueLocked() {
		if err = s.closeIdlePayerLocked(s.snap.CloseAsk); err == nil {
			return
		}
	}
	if s.connLiveLocked() {
		s.logOnceLocked("close asked", "close_deferred", "close, tried again at every step: %v", err)
		if errors.Is(err, errOwesLeg) {
			s.openLegLocked(ctx, whyCloseOwes)
			// The payee settled, and the next leg waits for this station's
			// own wallet: it is given all the time it needs, until the
			// contract is over and the last summary overdue. The payee has
			// nothing more to send then, and its own half ends giveUpBlocks
			// later. A leg the payee does not acknowledge is the payee's
			// silence again.
			over := s.now().After(s.c.End().Add(s.closeOverdue() + SilentHold(s.c)))
			if l := s.snap.Legs[uint32(len(s.snap.Legs))]; !over && (l == nil || l.State != "opened") { //nolint:gosec // few legs
				s.snap.CloseAskTip = 0
				return
			}
		}
	}
	// A payee that is there and does not say how the last leg ended gets no
	// more time than one that is gone: no deposit waits for its word.
	if s.givenUpLocked(ctx) {
		s.endAloneLocked(fmt.Sprintf("no leg is open and the payee has sent nothing that ends the channel for %d blocks", giveUpBlocks))
	}
}

// endAloneLocked is endLocked of a payer, telling a payee that is there.
func (s *Station) endAloneLocked(why string) {
	s.endLocked(why)
	if s.connLiveLocked() && s.durableLocked() == nil {
		s.sendIdleCloseLocked()
	}
}

// lastRefundedLocked reports whether the last leg of a payer that was funded
// ended by its refund, mined to depth.
func (s *Station) lastRefundedLocked() bool {
	deep := false
	for _, l := range s.sortedLegs() {
		if l.State != "opened" && (l.State != "acked" || l.FundingTried) {
			deep = l.State == "refunded" && l.RefundDeep
		}
	}
	return deep
}

// givenUpLocked counts blocks from the first tip seen with nothing left to
// wait for on chain, and reports whether giveUpBlocks have passed.
func (s *Station) givenUpLocked(ctx context.Context) bool {
	h := s.heightLocked(ctx)
	if h == 0 {
		return false
	}
	if at := s.snap.CloseAskTip; at == 0 || h < at {
		s.snap.CloseAskTip = h
		return false
	}
	return uint64(h) >= uint64(s.snap.CloseAskTip)+giveUpBlocks
}

// endLocked ends the channel on this side alone. Nothing of it can be
// settled any more: a payer's deposits are back, a payee holds no
// commitment the chain would still take.
func (s *Station) endLocked(why string) {
	s.snap.Closing, s.snap.Closed, s.snap.Status = s.snap.CloseAsk, true, StatusClosed
	s.snap.Pending = nil
	if s.role == contract.RolePayer {
		s.snap.ClosedIdle = true // told with CLOSE on every new connection
		if used, err := s.owedLocked(); err == nil {
			for _, l := range s.sortedLegs() {
				if l.State == "settled" {
					l.paidFor(used, &s.snap) // no credit is due back for it
				}
			}
		}
		s.strandedLocked(s.snap.WalletCoin, "channel closed")
		for i := len(s.ops) - 1; i >= 0; i-- {
			if k := s.ops[i].K; k == opOpen || k == opReopen {
				if l := s.snap.Legs[uint32(len(s.snap.Legs))]; l != nil && (l.State == "opened" || (l.State == "acked" && !l.FundingTried)) {
					s.strandedLocked(s.ops[i].Open, "channel closed, funding never sent")
				}
				break
			}
		}
	} else {
		s.gate.Close(s.now())
	}
	s.logLocked("close", "channel closed on this side: %s", why)
	s.reportUnpaidLocked()
}

// unpaidLocked is the service of the half that nothing paid: of the periods
// both sides reconciled, and what this station alone has metered since. What
// a settlement that was never mined would have paid counts as unpaid, though
// the cumulative holds it (Snap.LostSat, TakenSat).
func (s *Station) unpaidLocked() (reconciled, metered uint64) {
	floor, paid := uint64(0), uint64(0)
	if s.payee != nil {
		floor, paid = s.settledFloorLocked(), s.payee.Enforceable()
		paid -= min(paid, s.snap.LostSat)
	} else {
		if lat, _ := s.latestLocked(); lat != nil {
			floor, _ = s.rateLocked(lat)
		}
		for _, l := range s.sortedLegs() {
			if l.State == "settled" {
				paid = l.BaseAfter
			}
		}
		return unpaid(floor, s.meteredLocked(floor), s.snap.servicePaid(paid))
	}
	paid -= min(paid, s.snap.LateSat) // given back, or to be
	return unpaid(floor, s.meteredLocked(floor), paid)
}

// meteredLocked is the service of the half by this station's own meter, at
// least floor.
func (s *Station) meteredLocked(floor uint64) uint64 {
	if own, err := s.owedLocked(); err == nil {
		return max(floor, own)
	}
	return floor
}

func unpaid(floor, used, paid uint64) (reconciled, metered uint64) {
	reconciled = floor - min(floor, paid)
	return reconciled, used - min(used, paid) - reconciled
}

// reportUnpaidLocked names what a closed half leaves unpaid: once, and again
// when a settlement found lost adds to it. A close pays through the last
// period both sides reconciled.
func (s *Station) reportUnpaidLocked() {
	rec, own := s.unpaidLocked()
	if s.unpaidSaid && rec <= s.unpaidRec {
		return
	}
	s.unpaidSaid, s.unpaidRec = true, rec
	if rec+own > 0 {
		s.logLocked("close_unpaid", "the channel closed with service unpaid: %d sat reconciled, and %d sat this station metered after the last reconciled period (%d)", rec, own, s.rec.Last())
	}
}

// closeAskedPayeeLocked tells the payer to close its half, again with a
// doubling wait and on every new connection, until the payer's own close has
// come. A payer that does not close is settled from its best commitment by
// the refund-safety trigger. Then the half ends alone: once that is mined to
// depth when nothing is unpaid, else giveUpBlocks later, in which a payer that is back can pay the
// rest with a next leg.
func (s *Station) closeAskedPayeeLocked(ctx context.Context) {
	now := s.now()
	heard := s.snap.Closed && (!s.closeHeard.IsZero() || !s.snap.EndedAlone)
	if !heard && s.connLiveLocked() {
		cw := creditWindow(s.c)
		if s.attaches != s.askedConn {
			s.askedN, s.askedConn, s.askedAt = 0, s.attaches, time.Time{}
		}
		if s.askedAt.IsZero() || now.Sub(s.askedAt) >= cw/2<<min(s.askedN, closeTellMax) {
			if b, err := (&channel.Close{Reason: channel.ReasonToken(s.snap.CloseAsk)}).Encode(); err == nil {
				_ = s.sendLocked(channel.TypeClose, b)
			}
			s.askedAt = now
			s.askedN++
			defer s.finishLocked()
		}
	}
	if s.snap.Closed || s.snap.Status != StatusAccepted || !s.fundedOnceLocked() {
		return // over, or never funded: the server drops it (Limits.UnfundedTTL)
	}
	defer s.finishLocked()
	if s.openLegsLocked() {
		s.snap.CloseAskTip = 0
		return
	}
	// A settlement not at depth pays nothing yet: should the payer's refund
	// take the leg instead, a payer that comes back pays with a next leg.
	if rec, own := s.unpaidLocked(); rec+own == 0 && s.leftLocked() == "" && s.closeDueLocked() {
		s.snap.EndedAlone = true
		s.endLocked("the last leg has ended and nothing is unpaid")
		return
	}
	if s.givenUpLocked(ctx) {
		s.snap.EndedAlone = true
		s.endLocked(fmt.Sprintf("the payer opened no leg for %d blocks after the last one ended", giveUpBlocks))
	}
}

func orWord(s, other string) string {
	if s == "" {
		return other
	}
	return s
}

// linkTroubleLocked is what an operator must know of a paying half that does
// not get going, or "".
func (s *Station) linkTroubleLocked() string {
	switch {
	case s.snap.Closed:
	case s.snap.Status == StatusRejected && s.snap.RejectReason == RefuseDiscipline:
		return fmt.Sprintf("the neighbor refuses this station's %s contract (%s): both stations must set the same discipline for the link. Correct it, then propose again with a new pays.state", s.c.Arrangement.Discipline, RefuseDiscipline)
	case s.snap.Status == StatusRejected:
		return fmt.Sprintf("the neighbor refuses this station's contract: %s", s.snap.RejectReason)
	case s.snap.Status == StatusDead:
		return "the contract is dead: no first leg in time; propose a new one with a new pays.state"
	}
	return ""
}

// prepaidHalves are a neighbor's channels: this station's paying half, if
// any, and every prepay channel the neighbor pays this station on.
func (h *Host) prepaidHalves(n *hostNeighbor) []*Station {
	h.mu.Lock()
	pays := n.pays
	h.mu.Unlock()
	var out []*Station
	if pays != nil {
		out = append(out, pays)
	}
	for _, st := range h.sv.Stations() {
		c := st.Contract()
		if !c.NetSettle() && c.Parties.Payer.IdentityKey == n.key {
			out = append(out, st)
		}
	}
	return out
}

// stepPrepaid is one step of a prepaid link. Its halves' own steps have run
// (StepChannels).
func (h *Host) stepPrepaid(ctx context.Context, n *hostNeighbor) error {
	n.stepMu.Lock()
	defer n.stepMu.Unlock()
	trouble := ""
	for _, st := range h.prepaidHalves(n) {
		st.stepLink(ctx)
		if st.role == contract.RolePayer {
			st.mu.Lock()
			trouble = st.linkTroubleLocked()
			st.mu.Unlock()
		}
	}
	if _, waits := h.prepaidOver(n); waits != "" {
		trouble = joinWhy(trouble, waits)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	trouble = joinWhy(trouble, n.refused)
	n.err = nil
	if trouble != "" {
		n.err = fmt.Errorf("%w: %s", ErrNotYet, trouble)
	}
	return n.err
}

// closePrepaid asks each open half of a prepaid link to close. One whose
// halves have closed and which still waits for the chain (PrepaidWaits) is
// closing: asked again, it is no error.
func (h *Host) closePrepaid(n *hostNeighbor, reason string) error {
	asked := 0
	var errs []error
	for _, st := range h.prepaidHalves(n) {
		st.mu.Lock()
		if !st.gone && !st.snap.Closed {
			asked++
			if err := st.askCloseLocked(reason); err != nil {
				errs = append(errs, err)
			}
		}
		st.mu.Unlock()
	}
	if asked == 0 {
		if _, waits := h.prepaidOver(n); waits != "" {
			return nil
		}
		return fmt.Errorf("%w: neighbor %s has no open channel", ErrNotYet, n.Name)
	}
	return errors.Join(errs...)
}

// leftLocked is why this station must go on running a closed half, or "":
// the half's money is not all on the chain to depth yet, and only a station
// that steps gets it there.
func (s *Station) leftLocked() string {
	if s.role == contract.RolePayer {
		if n := depositsOut(&s.snap); n > 0 {
			return fmt.Sprintf("the deposits of %d legs are not settled or refunded to depth", n)
		}
		return ""
	}
	// The neighbor's refund takes the whole deposit of a leg whose
	// settlement is not mined before its lock time.
	if u := s.snap.Unbroadcast; len(u) > 0 {
		return fmt.Sprintf("this station's settlement of leg %d, or the credit refund that goes with it, is not sent to the chain", u[0].Leg)
	}
	for _, g := range s.snap.Settlements {
		if g.open() {
			return fmt.Sprintf("this station's settlement of leg %d is not mined to depth", g.Leg)
		}
	}
	for _, r := range s.snap.Credits {
		switch {
		case r.OwedSat > 0:
			return fmt.Sprintf("%d sat of credit of leg %d is not returned to the neighbor (bflow-claim -write-off-owed %d ends the wait and keeps it)", r.OwedSat, r.Leg, r.Leg)
		case r.Raw != "" && !r.Sent:
			return fmt.Sprintf("credit of leg %d is not returned to the neighbor", r.Leg)
		}
	}
	for _, o := range s.snap.Owed {
		if !o.Announced {
			return fmt.Sprintf("the return of %d sat of credit of leg %d is not mined to depth", o.RefundSat, o.Leg)
		}
	}
	return ""
}

// prepaidOver reports whether a prepaid link has ended: every half has
// closed and none has anything left to do. waits is what a link whose halves
// have all closed still waits for, or why a close cannot go on.
func (h *Host) prepaidOver(n *hostNeighbor) (over bool, waits string) {
	sts := h.prepaidHalves(n)
	open := false
	for _, st := range sts {
		st.mu.Lock()
		closed, left, noLeg := st.snap.Closed, "", st.closeNoLeg
		if closed {
			left = st.leftLocked()
		}
		st.mu.Unlock()
		if !closed {
			if noLeg != "" {
				return false, noLeg
			}
			open = true
		}
		if left != "" && !strings.Contains(waits, left) {
			waits = joinWhy(waits, left)
		}
	}
	if open {
		return false, ""
	}
	if waits != "" {
		return false, "the link has closed; keep this station running: " + waits
	}
	return len(sts) > 0, ""
}

// PrepaidClosed reports whether name is a prepaid link that has ended: every
// half has closed, each deposit of this station is settled, or refunded, to
// depth, each of its settlements is mined to depth and no credit it owes is
// unsent. A closed half goes on stepping until then.
func (h *Host) PrepaidClosed(name string) bool {
	over, _ := h.prepaidNamed(name)
	return over
}

// PrepaidWaits is what name, a prepaid link of which every half has closed,
// still waits for, or why the close of an open half cannot go on (the
// leg it needs is refused by this station's wallet, or not opened), or "". A station stopped before then may lose it.
func (h *Host) PrepaidWaits(name string) string {
	_, waits := h.prepaidNamed(name)
	return waits
}

func (h *Host) prepaidNamed(name string) (over bool, waits string) {
	h.mu.Lock()
	n := h.byName[name]
	h.mu.Unlock()
	if n == nil || !n.Prepay {
		return false, ""
	}
	return h.prepaidOver(n)
}

// checkDisciplines refuses to start while a neighbor still has an open
// channel of the other discipline than its relation's: nothing here would
// settle it. Customers keep today's rule: a change of standing is not
// looked at.
func (h *Host) checkDisciplines() error {
	for _, n := range h.ns {
		if n.Relation == RelationCustomer && !n.Prepay {
			continue
		}
		for _, st := range h.sv.Stations() {
			c := st.Contract()
			if c.Parties.Payer.IdentityKey == n.key && !st.Info().Closed && c.Arrangement.Discipline != n.Discipline() {
				return fmt.Errorf("%w: neighbor %s is set to %s, and its open channel %s is %s: start with the earlier setting, close the link, then change it", ErrConfig, n.Name, n.Discipline(), st.Channel(), c.Arrangement.Discipline)
			}
		}
	}
	return nil
}

// noteRefusal records, for the operator, why a neighbor's proposal was
// refused ("" once one is taken).
func (h *Host) noteRefusal(c *contract.Contract, why string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := h.byKey[c.Parties.Payer.IdentityKey]
	if n == nil {
		return
	}
	switch why {
	case "":
		n.refused = ""
	case RefuseDiscipline:
		n.refused = fmt.Sprintf("the neighbor proposes a %s contract and this station is set to %s: refused (%s); both stations must set the same discipline for the link", c.Arrangement.Discipline, n.Discipline(), why)
	default:
		n.refused = fmt.Sprintf("the neighbor's %s contract is refused: %s", c.Arrangement.Discipline, why)
	}
}
