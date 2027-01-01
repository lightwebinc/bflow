package station

import (
	"context"
	"fmt"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/settle"
)

// The claim (docs/protocol.md "Claim"): the payee completes and broadcasts
// the best commitment it holds, with no help from the payer. A running payee
// does this by itself at close, at the refund-safety trigger and when a
// re-anchor is not completed; Claim is the same act asked for by an operator,
// for a channel whose payer is gone or whose payee daemon is stopped.

// Claimed is the outcome of Claim.
type Claimed struct {
	// Leg is the leg claimed, or with no open leg the last leg settled (0:
	// none).
	Leg uint32
	// Open says a leg was open and this call ended it.
	Open bool
	// Settlement is the claim, or the settlement the leg already had. Nil
	// when the leg held no commitment: nothing is owed on it and the
	// payer's refund recovers its deposit.
	Settlement *Settlement
	// Waiting says the transaction is built and on file but the chain has
	// not taken it yet: Claim, or the payee daemon, sends it again.
	Waiting bool
}

// Claim settles the open leg of a payee station with the best commitment
// held: it gives up a re-anchor under way, fixes the leg at its best,
// completes that commitment and broadcasts it. The leg is fixed and the
// completed transaction is on file before it is broadcast, so a crash at any
// point is finished by the next Claim or by the payee daemon. With no open
// leg it only sends again what waits for the chain, and reports the last
// settlement. It never signs anything the payee did not already accept.
func (s *Station) Claim(ctx context.Context) (*Claimed, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.finishLocked()
	if s.role != contract.RolePayee {
		return nil, fmt.Errorf("%w: only a payee claims", ErrPolicy)
	}
	out := &Claimed{}
	if re := s.snap.Reanchor; re != nil {
		// The payer may have broadcast the re-anchor itself: then the leg
		// is settled by it and the claim is of the leg it made.
		s.reanchorFromChainLocked(ctx, re.Leg)
	}
	leg := s.payee.ActiveLeg()
	h, _ := s.cfg.Chain.CurrentHeight(ctx)
	switch re := s.snap.Reanchor; {
	case re != nil:
		// The commitment held, what it pays above the settled floor
		// returned, decided before the core gives the re-anchor up.
		a := s.payee.BestOnLeg(re.Leg)
		c := s.creditForLocked(ctx, a, nil)
		if c.wait && !s.creditUrgentLocked(re.Leg, h) {
			return nil, fmt.Errorf("%w: a token holding prepaid credit could not be read; claim again", ErrRetry)
		}
		o, err := s.planOwnLocked(re.Leg, a, c, "claim")
		if err != nil {
			return nil, err
		}
		if _, err := s.payee.AbandonReanchor(re.Leg, false, o.refund()); err != nil {
			return nil, err
		}
		s.journal(op{K: opPReAbandon, Leg: re.Leg, Cum: o.refund()})
		s.forgetReanchorLegLocked(re.Leg)
		s.snap.Reanchor = nil
		out.Leg, out.Open = re.Leg, true
		s.claimLocked(ctx, re.Leg, o)
	case leg != 0 && !s.snap.Closed:
		// The smallest commitment at or above the settled floor, the
		// credit above it returned.
		a, c := s.creditChoiceLocked(ctx, leg)
		if c.wait && !s.creditUrgentLocked(leg, h) {
			return nil, fmt.Errorf("%w: a token holding prepaid credit could not be read; claim again", ErrRetry)
		}
		o, err := s.planOwnLocked(leg, a, c, "claim")
		if err != nil {
			return nil, err
		}
		if _, err := s.payee.SettleLeg(leg, seqOf(a), o.refund()); err != nil {
			return nil, err
		}
		s.journal(op{K: opSettleLeg, Leg: leg, N: uint64(seqOf(a)), Cum: o.refund()})
		out.Leg, out.Open = leg, true
		s.claimLocked(ctx, leg, o)
	}
	if out.Open {
		if err := s.durableLocked(); err != nil {
			return nil, err // not on file: not broadcast
		}
	}
	s.republishLocked(ctx)
	s.stepLostLocked(ctx)
	s.stepSettledDepthLocked(ctx) // one claimed before is sent again until it is at depth
	for i := len(s.snap.Settlements) - 1; i >= 0 && out.Leg == 0; i-- {
		if s.snap.Settlements[i].Lost == "" {
			out.Leg = s.snap.Settlements[i].Leg
		}
	}
	for i := range s.snap.Settlements {
		if s.snap.Settlements[i].Leg == out.Leg && s.snap.Settlements[i].Lost == "" {
			st := s.snap.Settlements[i]
			out.Settlement = &st
		}
	}
	for _, p := range s.snap.Unbroadcast {
		if p.Leg == out.Leg {
			out.Waiting = true
		}
	}
	return out, nil
}

// claimLocked records the claim of leg, settled by the core as o planned:
// the settlement (and its credit refund) put on file to publish.
func (s *Station) claimLocked(ctx context.Context, leg uint32, o *ownSettle) {
	s.noteLateLocked(leg, o.c.late)
	s.snap.IntentLeg = 0
	if li := s.snap.Legs[leg]; li != nil {
		li.State = "settled"
	}
	s.noteCreditLocked(o.unsent)
	switch {
	case o.a == nil && o.p == nil:
		s.logLocked("claim", "leg %d: no commitment held, nothing to claim", leg)
		s.settledNothingLocked(pendingTx{Leg: leg, Reason: "claim", LateSat: o.c.late})
	case o.a == nil:
		s.logLocked("claim", "leg %d: no commitment held; the credit an earlier roll carried is returned", leg)
		s.snap.Unbroadcast = append(s.snap.Unbroadcast, *o.p)
	default:
		s.snap.Unbroadcast = append(s.snap.Unbroadcast, *o.p)
		s.logLocked("claim", "leg %d: claiming seq %d, %d sat to the payee key", leg, o.a.Commitment.Seq, o.a.Out0Sat())
	}
}

// VerifySettlement reads a settlement from the chain and SPV-verifies it to
// the contract's confirmation depth. settle.Retryable says an error is only
// "not yet".
func (s *Station) VerifySettlement(ctx context.Context, txid string) (*settle.Proof, error) {
	return s.verifySettlementLocked(ctx, txid)
}

// verifySettlementLocked is VerifySettlement; it reads nothing the lock
// guards.
func (s *Station) verifySettlementLocked(ctx context.Context, txid string) (*settle.Proof, error) {
	id, err := chainhash.NewHashFromHex(txid)
	if err != nil {
		return nil, err
	}
	beef, err := s.cfg.Chain.AtomicBEEF(ctx, *id)
	if err != nil {
		return nil, err
	}
	return settle.VerifyAtomicBEEF(ctx, beef, id, s.cfg.Chain, uint32(s.c.Settlement.ConfirmationDepth))
}
