package station

import (
	"context"
	"encoding/hex"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/internal/channel"
)

// The cooperative re-anchor between two stations (DESIGN "Settlement and
// re-anchor"; the steps and what each side holds are in internal/channel's
// reanchor.go). What the stations add: who starts it and when, what is on
// file before each message leaves, the resends, and the way out when the
// other side says nothing.
//
// On file first. The payee's signature on the settlement leaves only once
// the state that froze the leg is written. The payer's signature on the
// settlement leaves only once the payee's counter-signature on the refund of
// output 2 is written. A station that restarts finds its record of the
// re-anchor (snapshot.Reanchor) and the message to send again.
//
// The way out. Until the payer has released its signature, either side
// gives the re-anchor up after Policy.ReanchorWait: the payee settles the
// leg with the commitment it holds (its own signature on the re-anchor is
// out, so the leg cannot serve again), and the payer funds its next leg with
// new coin, as it does without a re-anchor. Once released, the payer waits
// for the payee's LEG_SETTLED: it names the re-anchor, or the commitment the
// payee settled with instead, and the payer follows either.

// reanchorWorthLocked reports whether settling leg at the payer's best
// leaves enough to carry on: after the settlement and its fee, the next
// leg's own settle fee plus the roll margin. Below that the channel needs
// new coin anyway.
func (s *Station) reanchorWorthLocked(li *legInfo) bool {
	_, best := s.payer.Best()
	if best <= li.Base {
		return false
	}
	spent := satAdd(best-li.Base, li.SettleFeeSat)
	if spent >= li.DepositSat {
		return false
	}
	return li.DepositSat-spent >= satAdd(s.cfg.Policy.SettleFeeSat, s.cfg.Policy.RollMarginSat)
}

// settleAskedLocked answers the payee's SETTLE_INTENT: with a re-anchor
// when the policy says so and one can be made, else with a newly funded
// leg. A commitment still unanswered is waited for: the re-anchor settles
// the commitment the payee holds as its best.
func (s *Station) settleAskedLocked(ctx context.Context) {
	leg := s.snap.SettleAsked
	if leg == 0 {
		return
	}
	li := s.snap.Legs[leg]
	re := s.snap.Reanchor
	if s.snap.Closed || s.snap.Status != StatusAccepted || li == nil || leg != s.payer.ActiveLeg() || s.snap.Legs[leg+1] != nil || (re != nil && re.Leg == leg) {
		s.snap.SettleAsked = 0
		return
	}
	if re != nil {
		return // the re-anchor of the leg before is not verified yet: one at a time
	}
	if !s.cfg.Policy.Reanchor || s.snap.ReanchorGivenUp == leg || !s.reanchorWorthLocked(li) {
		s.snap.SettleAsked = 0
		s.openLegLocked(ctx, "settle intent")
		return
	}
	if len(s.snap.Pending) > 0 {
		return // tried again when the commitment is answered, and at each step
	}
	s.snap.SettleAsked = 0
	prop, err := s.payer.ProposeReanchor()
	if err != nil {
		s.logLocked("reanchor_refused", "leg %d: %v; the next leg is funded with new coin", leg, err)
		s.snap.ReanchorGivenUp = leg
		s.openLegLocked(ctx, "settle intent")
		return
	}
	s.journal(op{K: opReProp})
	b, err := prop.Encode()
	if err != nil {
		return
	}
	_, cum := s.payer.Best()
	s.snap.Reanchor = &reanchorRec{Leg: prop.Leg, Seq: prop.Seq, Cum: cum, State: reProposed, At: fmtTime(s.now()), Body: b}
	s.logLocked("reanchor", "leg %d: re-anchor proposed at seq %d (cumulative %d)", prop.Leg, prop.Seq, cum)
	s.reSent = s.now()
	_ = s.sendLocked(channel.TypeReanchorPropose, b)
}

// onReanchorSignedLocked is the payer's steps 2 and 3: the payee's
// signature verified, the settlement completed and kept, and CHANNEL_OPEN
// for the leg its output 2 carries.
func (s *Station) onReanchorSignedLocked(ctx context.Context, body []byte) {
	m, err := channel.DecodeReanchorSigned(body)
	if err != nil {
		_ = s.faultLocked("reanchor signed body")
		return
	}
	re := s.snap.Reanchor
	if re == nil || re.State != reProposed || re.Leg != m.Leg {
		return // a resend, or an answer to a re-anchor given up
	}
	tip, ok := s.heightOKLocked(ctx)
	p := s.cfg.Policy
	if !ok || tip == 0 || tip+p.RefundBlocks < tip {
		return // no lock time is counted from an unknown tip; the proposal is sent again
	}
	params := channel.ReanchorParams{SettleFeeSat: p.SettleFeeSat, RefundFeeSat: p.RefundFeeSat, RefundLockTime: tip + p.RefundBlocks}
	o, err := s.payer.HandleReanchorSigned(m, params)
	if err != nil {
		s.logLocked("reanchor_refused", "leg %d: the payee's answer: %v", m.Leg, err)
		s.abandonReanchorLocked(ctx, "the payee's signature was refused")
		return
	}
	s.journal(op{K: opReSigned, A: body, Open: &openRec{SettleFee: params.SettleFeeSat, RefundFee: params.RefundFeeSat, LockTime: params.RefundLockTime}})
	if tx, ok := s.payer.ReanchorTx(m.Leg); ok {
		s.rememberTxLocked(tx)
	}
	b, err := o.Encode()
	if err != nil {
		return
	}
	s.snap.Legs[o.Leg] = &legInfo{
		Index: o.Leg, DepositSat: o.DepositSat, SettleFeeSat: o.SettleFeeSat, RefundLockTime: o.RefundLockTime,
		FundingTxid: o.FundingOutpoint.Txid.String(), FundingVout: o.FundingOutpoint.Index, ReanchorOf: m.Leg,
		State: "opened", Base: re.Cum, OpenBody: b,
	}
	re.State, re.Txid, re.Body = reSigned, o.FundingOutpoint.Txid.String(), nil
	s.logLocked("reanchor", "leg %d: payee's signature verified, settlement %s completed and held; refund of its output 2 (%d sat, lock time %d) sent for counter-signature", m.Leg, re.Txid, o.DepositSat, o.RefundLockTime)
	// On file before the payee hears of the leg, as for any leg.
	if err := s.durableLocked(); err != nil {
		return
	}
	_ = s.sendLocked(channel.TypeOpen, b)
}

// releaseReanchorLocked is the payer's step 4 for the leg a re-anchor
// carries, once the payee's counter-signature on its refund has verified.
// That counter-signature is on file before the payer's signature on the
// settlement leaves: from the release on, the payee can broadcast the
// settlement, and only that refund takes the rest of the deposit back.
func (s *Station) releaseReanchorLocked(ctx context.Context, leg uint32) {
	li, re := s.snap.Legs[leg], s.snap.Reanchor
	if li == nil || li.State != "acked" || re == nil || re.State != reSigned || li.ReanchorOf != re.Leg {
		return
	}
	if err := s.durableLocked(); err != nil {
		return // logged; nothing is released that is not on file (tried again at each step)
	}
	rel, err := s.payer.ReleaseReanchor(re.Leg)
	if err != nil {
		s.logLocked("error", "release re-anchor of leg %d: %v", re.Leg, err)
		return
	}
	s.journal(op{K: opReRelease, Leg: re.Leg})
	b, err := rel.Encode()
	if err != nil {
		return
	}
	li.State, li.OpenBody = "funded", nil
	if old := s.snap.Legs[re.Leg]; old != nil {
		old.State = "reanchored"
	}
	re.State, re.Body = reReleased, b
	s.logLocked("reanchor", "leg %d: settlement %s released to the payee; commitments continue on leg %d (%d sat) at once", re.Leg, re.Txid, leg, li.DepositSat)
	if err := s.durableLocked(); err != nil {
		return // sent by the step once the release is on file
	}
	s.reSent = s.now()
	_ = s.sendLocked(channel.TypeReanchorComplete, b)
	s.commitLocked(ctx, "re-anchored")
}

// abandonReanchorLocked gives up a re-anchor the payer has not released and
// funds the next leg with new coin.
func (s *Station) abandonReanchorLocked(ctx context.Context, why string) {
	re := s.snap.Reanchor
	if re == nil || re.State == reReleased {
		return
	}
	if err := s.payer.AbandonReanchor(re.Leg); err != nil {
		s.logLocked("error", "give up re-anchor of leg %d: %v", re.Leg, err)
		return
	}
	s.journal(op{K: opReAbandon, Leg: re.Leg})
	if nx := s.snap.Legs[re.Leg+1]; nx != nil && nx.ReanchorOf == re.Leg {
		delete(s.snap.Legs, re.Leg+1)
		delete(s.openSeen, re.Leg+1)
	}
	s.snap.Reanchor, s.snap.ReanchorGivenUp = nil, re.Leg
	s.logLocked("reanchor_abandoned", "leg %d: re-anchor given up (%s); nothing was released, the deposit stays under the leg's refund; the next leg is funded with new coin", re.Leg, why)
	s.openLegLocked(ctx, "re-anchor given up")
}

// stepReanchorLocked is the payer's periodic re-anchor work: give up one
// the payee does not answer, send again what may have been lost.
func (s *Station) stepReanchorLocked(ctx context.Context) {
	re := s.snap.Reanchor
	if re == nil {
		return
	}
	if re.State != reReleased {
		if at, err := canon.ParseTime(re.At); err != nil || s.now().Sub(at) >= s.cfg.Policy.ReanchorWait {
			s.abandonReanchorLocked(ctx, "no answer from the payee within "+s.cfg.Policy.ReanchorWait.String())
			return
		}
	}
	s.resendReanchorLocked(false)
}

// resendReanchorLocked sends the re-anchor's message on file again: at once
// on a new connection (force), else at most every FundedResend for a
// release and every step for a proposal. A release that could not be sent
// because it was not on file goes out here.
func (s *Station) resendReanchorLocked(force bool) {
	re := s.snap.Reanchor
	if re == nil || len(re.Body) == 0 || s.saveErr != nil {
		return
	}
	typ := channel.TypeReanchorPropose
	if re.State == reReleased {
		typ = channel.TypeReanchorComplete
		if !force && !s.reSent.IsZero() && s.now().Sub(s.reSent) < FundedResend {
			return
		}
	} else if re.State != reProposed || (!force && s.reSent.Equal(s.now())) {
		return
	}
	s.reSent = s.now()
	_ = s.sendLocked(typ, re.Body)
}

// --- payee ---

// onReanchorProposeLocked is the payee's step 1. It signs only a re-anchor
// it asked for (its own trigger fired on the leg: SETTLE_INTENT), so a payer
// cannot make it sign and broadcast settlements at will; and its signature
// leaves only once the state that froze the leg is on file.
func (s *Station) onReanchorProposeLocked(ctx context.Context, body []byte) {
	m, err := channel.DecodeReanchorPropose(body)
	if err != nil {
		_ = s.faultLocked("reanchor propose body")
		return
	}
	if re := s.snap.Reanchor; re != nil {
		if re.Leg == m.Leg && re.Seq == m.Seq && len(re.Body) > 0 && s.saveErr == nil {
			_ = s.sendLocked(channel.TypeReanchorSigned, re.Body) // a resend
		}
		return
	}
	switch {
	case s.snap.Closed || s.snap.Status != StatusAccepted:
		return
	case s.cfg.Policy.RefuseReanchor:
		s.logOnceLocked("reanchor policy", "reanchor_refused", "leg %d: this payee signs no re-anchor", m.Leg)
		return
	case s.snap.IntentLeg != m.Leg:
		s.logLocked("reanchor_refused", "leg %d: no settlement of it was asked for", m.Leg)
		return
	}
	h, ok := s.heightOKLocked(ctx)
	if !ok {
		return // never sign against an unknown tip: the leg may be in its refund window
	}
	signed, err := s.payee.SignReanchor(m, h)
	if err != nil {
		s.logLocked("reanchor_refused", "leg %d seq %d: %v", m.Leg, m.Seq, err)
		return
	}
	s.journal(op{K: opPReSign, H: h, A: body})
	b, err := signed.Encode()
	if err != nil {
		return
	}
	s.snap.Reanchor = &reanchorRec{Leg: m.Leg, Seq: m.Seq, State: reSigned, At: fmtTime(s.now()), Body: b}
	s.logLocked("reanchor", "leg %d: re-anchor at seq %d signed; the leg counts nothing more", m.Leg, m.Seq)
	if err := s.durableLocked(); err != nil {
		return // the payer sends its proposal again; answered once this is on file
	}
	_ = s.sendLocked(channel.TypeReanchorSigned, b)
}

// onReanchorCompleteLocked is the payee's step 4: the payer's signature
// completes the settlement, the leg its output 2 carries serves at once, and
// the settlement is broadcast (kept and sent again until the chain has it).
func (s *Station) onReanchorCompleteLocked(ctx context.Context, body []byte) {
	m, err := channel.DecodeReanchorComplete(body)
	if err != nil {
		_ = s.faultLocked("reanchor complete body")
		return
	}
	re := s.snap.Reanchor
	if re == nil || re.Leg != m.Leg {
		return // a resend of a release already taken, or one for a re-anchor given up
	}
	tx, best, err := s.payee.CompleteReanchor(m)
	if err != nil {
		s.logLocked("reanchor_refused", "leg %d: release: %v", m.Leg, err)
		return
	}
	s.journal(op{K: opPReComplete, A: body})
	s.rememberTxLocked(tx)
	s.snap.Reanchor, s.snap.IntentLeg = nil, 0
	cum := best.Commitment.CumulativeSat
	if li := s.snap.Legs[m.Leg]; li != nil {
		li.State = "settled"
	}
	if nl := s.snap.Legs[m.Leg+1]; nl != nil {
		nl.State, nl.Base = "funded", cum
	}
	delete(s.snap.Acks, m.Leg+1)
	s.boardLocked()
	s.logLocked("reanchor", "leg %d: settlement %s completed; leg %d serves at once on its output 2 (%d sat)", m.Leg, tx.TxID(), m.Leg+1, tx.Outputs[channel.ReanchorVout].Satoshis)
	s.pushDescriptorsLocked(m.Leg + 1)
	s.publishLocked(ctx, pendingTx{
		Leg: m.Leg, Seq: best.Commitment.Seq, Raw: hex.EncodeToString(tx.Bytes()), Reason: "reanchor",
		Cum: cum, Out0: best.Out0Sat(), Period: s.snap.SeqPeriod[best.Commitment.Seq],
		SummaryHash: hex.EncodeToString(best.Summary.Hash[:]),
	})
}

// stepPayeeReanchorLocked gives up a re-anchor the payer did not complete:
// after Policy.ReanchorWait, or at once when the leg reaches its refund
// window (the settlement must be mined before the payer's refund can be).
// The leg is then settled with the commitment the payee holds.
func (s *Station) stepPayeeReanchorLocked(ctx context.Context, h uint32) {
	re := s.snap.Reanchor
	if re == nil {
		return
	}
	why := ""
	if at, err := canon.ParseTime(re.At); err != nil || s.now().Sub(at) >= s.cfg.Policy.ReanchorWait {
		why = "the payer did not complete it within " + s.cfg.Policy.ReanchorWait.String()
	}
	if l := s.snap.Legs[re.Leg]; l != nil && h != 0 && uint64(h)+1+uint64(s.cfg.Policy.SafetyBlocks) >= uint64(l.RefundLockTime) {
		why = "the leg reached its refund window"
	}
	if why == "" {
		return
	}
	best, err := s.payee.AbandonReanchor(re.Leg)
	if err != nil {
		s.logLocked("error", "give up re-anchor of leg %d: %v", re.Leg, err)
		return
	}
	s.journal(op{K: opPReAbandon, Leg: re.Leg})
	if nx := s.snap.Legs[re.Leg+1]; nx != nil && nx.ReanchorOf == re.Leg {
		delete(s.snap.Legs, re.Leg+1)
		delete(s.snap.Acks, re.Leg+1)
	}
	s.snap.Reanchor = nil
	s.logLocked("reanchor_abandoned", "leg %d: re-anchor given up (%s); the leg is settled with the commitment held", re.Leg, why)
	s.settleBestLocked(ctx, re.Leg, best, "reanchor_abandoned")
}
