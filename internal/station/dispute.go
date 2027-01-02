package station

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
)

// Dispute windows (docs/protocol.md "Disputes and what each party keeps").
// enforcement.dispute_window_sec bounds how long a period stays open to
// dispute and how long its evidence is kept, under every contract version.
// A period's window opens when the first channel transaction mined after
// the period's end reaches the confirmation depth; when none ever is, at
// expires_at. Like a flag, a dispute moves no payment and no gate.
//
// Under net-settle the window of period n opens when this station first
// saw the earliest net transaction of a period at or after n at the
// confirmation depth (NetSettledAt, recorded by the collector and copied to
// the paid half each sovereign step): no earlier than the protocol says.
//
// bflow takes the first settlement on file (snapshot.Settlements) that pays
// for the period or a later one and that this station has seen at the
// confirmation depth (Settlement.DepthAt): it was built after the period
// ended, and depth is reached no later than this station sees it, so it
// opens the window no earlier than the protocol does, and evidence is never
// dropped too soon. The payer records a settlement only once it is at
// depth; the payee records one at broadcast, and a settlement broadcast and
// not yet at depth opens no window (stepSettledDepthLocked). The signed
// METER_SUMMARY envelopes of every period stay in the station's journal
// until the evidence collector (collect.go) finds the period past the
// floor; the dispute records (snapshot.Disputes) are kept until every period's
// window has passed.

// maxDisputesKept bounds the dispute records once every window has passed,
// and maxDisputesHeld while any is open (a backstop on the state's size;
// the evidence itself stays in the journal).
const (
	maxDisputesKept = 16
	maxDisputesHeld = 1024
)

// disputeWindowLocked is when period n's dispute window opens, and whether
// it has opened by now.
func (s *Station) disputeWindowLocked(n uint64, now time.Time) (time.Time, bool) {
	var first time.Time
	for _, st := range s.snap.Settlements {
		if st.Period < n {
			continue
		}
		when := st.DepthAt
		if when == "" && st.Verified {
			when = st.At // a payer's record from before DepthAt: recorded at depth
		}
		if when == "" {
			continue // broadcast, not at depth yet
		}
		at, err := canon.ParseTime(when)
		if err != nil {
			continue
		}
		if first.IsZero() || at.Before(first) {
			first = at
		}
	}
	// Under net-settle: the earliest net transaction at depth for a
	// period at or after n (spec 4.6), as this station first saw it at
	// depth (the payer half's NetSettledAt; a paid half's copy).
	if s.c.NetSettle() {
		at := s.snap.NetSettledAt
		if s.role == contract.RolePayee {
			at = s.netWindowAt
		}
		for p, when := range at {
			if p < n {
				continue
			}
			if t, err := canon.ParseTime(when); err == nil && (first.IsZero() || t.Before(first)) {
				first = t
			}
		}
	}
	if first.IsZero() {
		first = s.c.End()
	}
	return first, !now.Before(first)
}

// disputeOpenLocked reports whether a dispute of period n may still be
// recorded: its window has not opened, or opened less than
// dispute_window_sec ago.
func (s *Station) disputeOpenLocked(n uint64, now time.Time) bool {
	at, opened := s.disputeWindowLocked(n, now)
	if !opened {
		return true
	}
	return now.Before(at.Add(time.Duration(s.c.Enforcement.DisputeWindowSec) * time.Second))
}

// windowsPassedLocked reports whether every period's dispute window has
// passed: the last period (the latest reconciled) is past its window, and
// no later period can come (the channel is closed or expired).
func (s *Station) windowsPassedLocked(now time.Time) bool {
	if !s.snap.Closed && now.Before(s.c.End()) {
		return false
	}
	return !s.disputeOpenLocked(s.rec.Last(), now)
}

// keepDisputeLocked records a dispute of period n (canonical bytes b),
// unless its window has passed: then the period stands as settled between
// the parties. Older records are dropped only once every period's window
// has passed.
func (s *Station) keepDisputeLocked(n uint64, b []byte) bool {
	now := s.now()
	if !s.disputeOpenLocked(n, now) {
		s.logLocked("dispute", "period %d: its dispute window (dispute_window_sec %d) has passed; the period stands as settled and no dispute is recorded", n, s.c.Enforcement.DisputeWindowSec)
		return false
	}
	s.snap.Disputes = append(s.snap.Disputes, b)
	s.pruneDisputesLocked(now)
	return true
}

// pruneDisputesLocked drops the oldest dispute records above
// maxDisputesKept once every window has passed, and above maxDisputesHeld
// always.
func (s *Station) pruneDisputesLocked(now time.Time) {
	limit := maxDisputesHeld
	if s.windowsPassedLocked(now) {
		limit = maxDisputesKept
	}
	if over := len(s.snap.Disputes) - limit; over > 0 {
		s.snap.Disputes = s.snap.Disputes[over:]
	}
}

// stepSettledDepthLocked marks each settlement the payee recorded at
// broadcast once the chain has it at the contract's confirmation depth,
// SPV-verified (DepthAt, by this station's clock): only then does it open
// a dispute window. Until then the settlement is sent again at every step,
// also on a closed channel: the network may drop it after taking it, and
// from the leg's refund lock time the payer's refund would take the deposit
// in its place.
//
// One that stays unmined is logged as settlement_unmined twice: once after
// unminedBlocks more than it needs, and once when the payer's refund is about
// to become valid.
func (s *Station) stepSettledDepthLocked(ctx context.Context) {
	for i := range s.snap.Settlements {
		st := &s.snap.Settlements[i]
		if st.DepthAt != "" || st.Verified || st.Lost != "" {
			continue
		}
		if !s.atDepthLocked(ctx, st.Txid) {
			if li := s.snap.Legs[st.Leg]; st.Raw == "" {
				// A record of an earlier version: nothing to send again. When
				// the payer's refund took the leg, stepLostLocked finds the
				// proof; where the chain view gives none, the operator says so.
				if h, err := s.cfg.Chain.CurrentHeight(ctx); err == nil && (li == nil || h >= li.RefundLockTime) {
					s.logOnceLocked("settlement again "+st.Txid, "settlement_unmined", "leg %d seq %d, txid %s: not at depth, and its transaction is not on file to send again; credit refunds and the close wait for it. If the payer's refund took the leg and nothing here proves so, write it off: bflow-claim -write-off-settlement %d -refund-txid <txid> -why <reason>", st.Leg, st.Seq, st.Txid, st.Leg)
				}
			} else if err := s.sendAgainLocked(ctx, st.Raw); err != nil {
				s.logOnceLocked("settlement again "+st.Txid, "settlement_unmined", "leg %d seq %d, txid %s: not at depth and not taken again by the chain; it is sent at every step until it is: %v", st.Leg, st.Seq, st.Txid, err)
			}
			s.warnUnminedLocked(ctx, st)
			continue
		}
		s.forgetLocked("settlement again " + st.Txid)
		st.DepthAt, st.Verified, st.Raw = fmtTime(s.now()), true, ""
		s.logLocked("settlement_verified", "leg %d seq %d, txid %s: at depth %d, SPV verified; the dispute windows of the periods it pays for open", st.Leg, st.Seq, st.Txid, s.c.Settlement.ConfirmationDepth)
	}
}

// unminedBlocks is how many blocks past the confirmation depth a settlement
// the chain took may stay unmined before the payee says so.
const unminedBlocks = 3

// The settlement_unmined warnings of a settlement (Settlement.Unmined).
const (
	unminedLate   = 1 // not at depth unminedBlocks after it should be
	unminedRefund = 2 // not at depth, and the leg's refund can be mined soon
)

// warnUnminedLocked logs that the settlement st, which is sent again at every
// step, is still not at depth. Each warning is on file once given. One sent
// within the refund safety margin first gets the blocks it needs.
func (s *Station) warnUnminedLocked(ctx context.Context, st *Settlement) {
	if st.Raw == "" || st.Unmined >= unminedRefund {
		return
	}
	h, err := s.cfg.Chain.CurrentHeight(ctx)
	if err != nil || h == 0 {
		return
	}
	if st.SeenTip == 0 || h < st.SeenTip {
		st.SeenTip = h
		return
	}
	waited, depth := uint64(h-st.SeenTip), uint64(s.c.Settlement.ConfirmationDepth)
	li := s.snap.Legs[st.Leg]
	switch {
	case waited > depth && li != nil && li.RefundLockTime != 0 && uint64(h)+1+uint64(s.cfg.Policy.SafetyBlocks) >= uint64(li.RefundLockTime):
		if w := s.snap.ReanchorWatch; w != nil && w.Txid == st.Txid {
			return // reanchor_unmined says it
		}
		st.Unmined = unminedRefund
		s.logLocked("settlement_unmined", "leg %d seq %d, txid %s: still not on chain to depth at tip %d, and the payer's refund of the leg can be mined from height %d: it would take the %d sat this settlement pays. It is sent again at every step; keep this payee running, and send the transaction through another broadcaster if you can", st.Leg, st.Seq, st.Txid, h, uint64(li.RefundLockTime)+1, st.Out0Sat)
	case waited >= depth+unminedBlocks && st.Unmined < unminedLate:
		st.Unmined = unminedLate
		until := ""
		if li != nil && li.RefundLockTime != 0 {
			until = fmt.Sprintf("; the payer's refund of the leg can be mined from height %d", uint64(li.RefundLockTime)+1)
		}
		s.logLocked("settlement_unmined", "leg %d seq %d, txid %s: sent, and still not on chain to depth after %d blocks (tip %d)%s. It is sent again at every step: keep this payee running until settlement_verified", st.Leg, st.Seq, st.Txid, waited, h, until)
	}
}

// sendAgainLocked broadcasts the transaction raw (hex, "" for none) once
// more: nil when the chain takes it or has it, or has not answered.
func (s *Station) sendAgainLocked(ctx context.Context, raw string) error {
	if raw == "" {
		return nil
	}
	b, err := hex.DecodeString(raw)
	if err != nil {
		return err
	}
	tx, err := transaction.NewTransactionFromBytes(b)
	if err != nil {
		return err
	}
	if err := s.broadcastLocked(ctx, tx); err != nil && !chainHolds(err) && !errors.Is(err, ErrNotAnswered) {
		return err
	}
	return nil
}

// settledDeepLocked reports whether every settlement up to leg is at depth,
// or is spent by a transaction with the inputs (txids) given: that one can
// only be mined with it. Credit is paid back only then: a settlement that is
// never mined paid nothing, and the payer's refund takes its deposit. One
// proven lost (Settlement.Lost) holds nothing back: the credit due is that
// much less (Snap.LostSat).
func (s *Station) settledDeepLocked(ctx context.Context, leg uint32, inputs []string) bool {
	for _, p := range s.snap.Unbroadcast {
		if p.Leg > leg || p.Raw == "" {
			continue
		}
		tx, err := transaction.NewTransactionFromHex(p.Raw)
		if err != nil {
			return false
		}
		if id := tx.TxID().String(); !slices.Contains(inputs, id) && !s.atDepthLocked(ctx, id) {
			return false
		}
	}
	for _, st := range s.snap.Settlements {
		if st.Leg <= leg && st.DepthAt == "" && !st.Verified && st.Lost == "" && !slices.Contains(inputs, st.Txid) && !s.atDepthLocked(ctx, st.Txid) {
			return false
		}
	}
	return true
}
