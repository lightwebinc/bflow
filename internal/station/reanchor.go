package station

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/labchain"
)

// The cooperative re-anchor between two stations (docs/protocol.md
// "Cooperative re-anchor"; the steps and what each side holds are in
// internal/channel's reanchor.go). What the stations add: who starts it and
// when, what is on file before each message leaves, the resends, and the way
// out when the other side says nothing.
//
// On file first. Every re-anchor message leaves only once the state it
// speaks for is written: the payer's proposal, the payee's signature on the
// settlement (with the state that froze the leg), the payee's
// counter-signature on the refund of output 1, and the payer's signature on
// the settlement (with that counter-signature). A settlement is broadcast
// only once it is on file. A station that restarts finds its record of the
// re-anchor (snapshot.Reanchor) and the message to send again.
//
// Who broadcasts. The payer broadcasts the completed settlement itself, as
// soon as it holds the counter-signed refund of output 1, and sends
// REANCHOR_COMPLETE only once the chain has taken it. The payee can sign
// its half of the settlement again, which gives it another txid that the
// payer's refund does not cover; with the payer's own copy already taken by
// the chain, that second copy is a double spend. The payee broadcasts the
// settlement too when it has REANCHOR_COMPLETE, and follows it to the
// confirmation depth (snapshot.ReanchorWatch).
//
// The way out. Until the payer has released its signature, either side
// gives the re-anchor up after Policy.ReanchorWait: the payee settles the
// leg with the commitment it holds (its own signature on the re-anchor is
// out, so the leg cannot serve again), and the payer funds its next leg with
// new coin, as it does without a re-anchor. Before it gives up, and whenever
// its own settlement is refused as a double spend, the payee looks at what
// spent the leg: a payer holds everything it needs to broadcast the
// re-anchor from the moment it has the payee's signature, and a re-anchor
// found on chain is taken as the leg's settlement. Once released, the payer
// waits for the payee's LEG_SETTLED: it names the re-anchor, or the
// commitment the payee settled with instead, and the payer follows either.

// reanchorWorthLocked reports whether settling leg by re-anchor (at the
// settled floor of the payer's last commitment) leaves enough to
// carry on: after the settlement and its fee, the next leg's own settle fee
// plus the roll margin. Below that the channel needs new coin anyway.
func (s *Station) reanchorWorthLocked(li *legInfo) bool {
	cum, ok := s.payer.ReanchorCumulative(li.Index)
	if !ok || cum <= li.Base {
		return false
	}
	spent := satAdd(cum-li.Base, li.SettleFeeSat)
	if spent >= li.DepositSat {
		return false
	}
	rest := li.DepositSat - spent
	if rest < satAdd(s.cfg.Policy.SettleFeeSat, s.cfg.Policy.RollMarginSat) {
		return false
	}
	if limit := s.reanchorCapLocked(li.DepositSat); rest > limit {
		// What a re-anchor carries on is at the payee's mercy if the payee
		// signs the settlement again (see above): it is bounded. Under a
		// version 5 contract the bound is the contract's, and a payer
		// must not propose above it.
		s.logOnceLocked(fmt.Sprintf("reanchor cap %d", li.Index), "reanchor_capped", "leg %d: a re-anchor would carry %d sat on, above the cap of %d sat (%s); the leg is settled and the next leg is funded with new coin", li.Index, rest, limit, s.reanchorCapText())
		return false
	}
	return true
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
	cum, _ := s.payer.ReanchorCumulative(prop.Leg)
	_, best := s.payer.Best()
	s.snap.Reanchor = &reanchorRec{Leg: prop.Leg, Seq: prop.Seq, Cum: cum, State: reProposed, At: fmtTime(s.now()), Body: b}
	s.logLocked("reanchor", "leg %d: re-anchor proposed at seq %d: it pays the settled floor (cumulative %d); the credit up to the best, %d, rides on in the next leg", prop.Leg, prop.Seq, cum, best)
	// On file before the payee hears of it: from the proposal on this side
	// signs nothing on the leg, and a restart must know why.
	if err := s.durableLocked(); err != nil {
		return // sent by the step once it is on file
	}
	s.reSent = s.now()
	_ = s.sendLocked(channel.TypeReanchorPropose, b)
}

// onReanchorSignedLocked is the payer's steps 2 and 3: the payee's
// signature verified, the settlement completed and kept, and CHANNEL_OPEN
// for the leg its output 1 carries.
//
// raw is the payee's signed lane envelope. It is kept in the journal: it is
// the payee's signature, under its identity key, over its signature on this
// settlement, and so the proof that a settlement of the leg under any other
// txid was signed by the payee a second time.
func (s *Station) onReanchorSignedLocked(ctx context.Context, body, raw []byte) {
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
	s.journal(op{K: opReSigned, A: body, B: append(json.RawMessage(nil), raw...), Open: &openRec{SettleFee: params.SettleFeeSat, RefundFee: params.RefundFeeSat, LockTime: params.RefundLockTime}})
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
	s.logLocked("reanchor", "leg %d: payee's signature verified, settlement %s completed and held; refund of its output 1 (%d sat, lock time %d) sent for counter-signature", m.Leg, re.Txid, o.DepositSat, o.RefundLockTime)
	// On file before the payee hears of the leg, as for any leg.
	if err := s.durableLocked(); err != nil {
		return
	}
	_ = s.sendLocked(channel.TypeOpen, b)
}

// releaseReanchorLocked is the payer's step 4 for the leg a re-anchor
// carries, once the payee's counter-signature on its refund has verified.
// That counter-signature is on file first. Then the payer commits to the
// re-anchor (from here it cannot be given up), puts that on file, and
// broadcasts the completed settlement itself; REANCHOR_COMPLETE, the
// payer's signature, leaves only once the chain has taken the settlement
// (broadcastReanchorLocked).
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
	re.State, re.Body, re.Broadcast = reReleased, b, false
	s.logLocked("reanchor", "leg %d: the refund of output 1 is held; settlement %s is broadcast from this side before its signature is released", re.Leg, re.Txid)
	s.broadcastReanchorLocked(ctx)
}

// broadcastReanchorLocked sends the payer's completed re-anchor settlement
// to the chain, and once the chain has taken it releases the payer's
// signature to the payee (REANCHOR_COMPLETE) and moves commitments to the
// new leg. A broadcast that fails is tried again at each step: the
// signature is not released before the payer's own copy is with the chain.
// If the leg was spent meanwhile (the payee gave the re-anchor up and
// settled with the commitment it held), the payee's LEG_SETTLED ends it.
func (s *Station) broadcastReanchorLocked(ctx context.Context) {
	re := s.snap.Reanchor
	if re == nil || re.State != reReleased || re.Broadcast {
		return
	}
	if err := s.durableLocked(); err != nil {
		return // the release is not on file: nothing is broadcast
	}
	tx, ok := s.payer.ReanchorTx(re.Leg)
	if !ok {
		return
	}
	if err := s.broadcastLocked(ctx, tx); err != nil && !strings.Contains(err.Error(), labchain.ErrKnown.Error()) {
		s.logOnceLocked("reanchor broadcast", "error", "broadcast of the re-anchor of leg %d (%s) failed, tried again at each step; its signature is not released meanwhile: %v", re.Leg, re.Txid, err)
		return
	}
	s.forgetLocked("reanchor broadcast")
	re.Broadcast = true
	s.logLocked("reanchor", "leg %d: settlement %s taken by the chain and released to the payee; commitments continue on leg %d at once", re.Leg, re.Txid, re.Leg+1)
	if err := s.durableLocked(); err != nil {
		return // sent by the step once this is on file
	}
	s.reSent = s.now()
	_ = s.sendLocked(channel.TypeReanchorComplete, re.Body)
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
		if wait := s.reanchorWaitLocked(); func() bool { at, err := canon.ParseTime(re.At); return err != nil || s.now().Sub(at) >= wait }() {
			s.abandonReanchorLocked(ctx, "no answer from the payee within "+wait.String())
			return
		}
	} else if !re.Broadcast {
		s.broadcastReanchorLocked(ctx)
		return
	}
	s.resendReanchorLocked(false)
}

// onReanchorRefusedLocked is the payer's answer to REANCHOR_REFUSED: a
// re-anchor the payee will not sign (above the contract's cap) is given
// up; the leg is settled by the payee and the next leg is funded with new
// coin. A refusal of anything but the proposal on file is ignored.
func (s *Station) onReanchorRefusedLocked(ctx context.Context, body []byte) {
	m, err := channel.DecodeReanchorRefused(body)
	if err != nil {
		_ = s.faultLocked("reanchor refused body")
		return
	}
	re := s.snap.Reanchor
	if re == nil || re.State != reProposed || re.Leg != m.Leg || re.Seq != m.Seq {
		return
	}
	s.logLocked("reanchor_refused", "leg %d seq %d: the payee refused the re-anchor: %s", m.Leg, m.Seq, m.Reason)
	s.abandonReanchorLocked(ctx, "refused by the payee: "+m.Reason)
}

// resendReanchorLocked sends the re-anchor's message on file again: at once
// on a new connection (force), else at most every FundedResend for a
// release and every step for a proposal. A release goes out only once the
// chain has taken the settlement from this side; one that could not be sent
// because it was not on file goes out here.
func (s *Station) resendReanchorLocked(force bool) {
	re := s.snap.Reanchor
	if re == nil || len(re.Body) == 0 || s.saveErr != nil {
		return
	}
	typ := channel.TypeReanchorPropose
	if re.State == reReleased {
		typ = channel.TypeReanchorComplete
		if !re.Broadcast {
			return
		}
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
	if s.snap.ReanchorWatch != nil {
		// The payer has seen the settlement before this one to depth, or
		// it would not propose: look again now, not at the next step.
		s.stepReanchorWatchLocked(ctx, s.heightLocked(ctx))
	}
	switch {
	case s.snap.Closed || s.snap.Status != StatusAccepted:
		return
	case s.noMeter != "":
		// It makes a new leg. Proposed again, or settled without it.
		s.logOnceLocked("reanchor unmetered", "reanchor_refused", "leg %d: the configured meter cannot serve this channel, so no new leg is made", m.Leg)
		return
	case s.cfg.Policy.RefuseReanchor:
		s.logOnceLocked("reanchor policy", "reanchor_refused", "leg %d: this payee signs no re-anchor", m.Leg)
		return
	case s.snap.LateSat > 0:
		// A re-anchor settles at the floor alone; late owed returns are
		// settled on top of it, by a roll's best or the payee's own
		// settlement.
		s.logOnceLocked("reanchor late", "reanchor_refused", "leg %d: late owed returns are outstanding; the leg is settled without a re-anchor", m.Leg)
		return
	case s.snap.IntentLeg != m.Leg:
		s.logLocked("reanchor_refused", "leg %d: no settlement of it was asked for", m.Leg)
		return
	case s.snap.ReanchorWatch != nil:
		// One unconfirmed settlement at a time: this leg's own coin is not
		// on chain to depth yet.
		s.logOnceLocked("reanchor chain", "reanchor_refused", "leg %d: the re-anchor that made it (%s) is not on chain to depth yet", m.Leg, s.snap.ReanchorWatch.Txid)
		return
	}
	h, ok := s.heightOKLocked(ctx)
	if !ok {
		return // never sign against an unknown tip: the leg may be in its refund window
	}
	signed, err := s.payee.SignReanchor(m, h)
	if err != nil {
		s.logLocked("reanchor_refused", "leg %d seq %d: %v", m.Leg, m.Seq, err)
		if errors.Is(err, channel.ErrReanchorAboveCap) {
			// Answered, so the payer settles the leg and funds the next
			// one at once rather than after its wait.
			if b, err := (&channel.ReanchorRefused{Leg: m.Leg, Seq: m.Seq, Reason: channel.ReasonReanchorAboveCap}).Encode(); err == nil {
				_ = s.sendLocked(channel.TypeReanchorRefused, b)
			}
		}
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
// completes the settlement, the leg its output 1 carries serves at once, and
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
	s.completeReanchorLocked(ctx, m, body, "completed by the payer's release")
}

// completeReanchorLocked takes the payer's signature on the re-anchor of
// m.Leg, from REANCHOR_COMPLETE or read from the chain, and reports whether
// it completed the settlement. The completed settlement and the leg it
// makes are on file before the settlement is broadcast, and the settlement
// is then followed to the confirmation depth (ReanchorWatch).
func (s *Station) completeReanchorLocked(ctx context.Context, m *channel.ReanchorComplete, body []byte, how string) bool {
	tx, best, err := s.payee.CompleteReanchor(m)
	if err != nil {
		s.logLocked("reanchor_refused", "leg %d: release: %v", m.Leg, err)
		return false
	}
	s.journal(op{K: opPReComplete, A: append(json.RawMessage(nil), body...)})
	s.rememberTxLocked(tx)
	s.snap.Reanchor, s.snap.IntentLeg = nil, 0
	// The re-anchor pays the settled floor of the commitment's summary:
	// its output 0, on the leg's base.
	out0 := tx.Outputs[0].Satoshis
	cum := best.Commitment.CumulativeSat - best.Out0Sat() + out0
	raw := hex.EncodeToString(tx.Bytes())
	w := &reWatch{Leg: m.Leg, Next: m.Leg + 1, Txid: tx.TxID().String(), Raw: raw}
	if li := s.snap.Legs[m.Leg]; li != nil {
		li.State = "settled"
		w.LockTime = li.RefundLockTime
	}
	if nl := s.snap.Legs[m.Leg+1]; nl != nil {
		nl.State, nl.Base = "funded", cum
	}
	delete(s.snap.Acks, m.Leg+1)
	s.snap.ReanchorWatch = w
	s.boardLocked()
	s.logLocked("reanchor", "leg %d: settlement %s %s; leg %d serves at once on its output 1 (%d sat)", m.Leg, tx.TxID(), how, m.Leg+1, tx.Outputs[channel.ReanchorVout].Satoshis)
	s.pushDescriptorsLocked(m.Leg + 1)
	s.publishDurableLocked(ctx, pendingTx{
		Leg: m.Leg, Seq: best.Commitment.Seq, Raw: raw, Reason: "reanchor",
		Cum: cum, Out0: out0, Period: s.acceptedPeriodLocked(best.Commitment.Seq),
		SummaryHash: hex.EncodeToString(best.Summary.Hash[:]),
	})
	return true
}

// SpendView is an optional part of a Chain: one that can say which
// transaction spent an output, mined or not (nil: it shows none). A payee
// uses it to find a re-anchor its payer broadcast without a word.
type SpendView interface {
	SpentBy(ctx context.Context, op transaction.Outpoint) (*transaction.Transaction, error)
}

// reanchorFromChainLocked looks at what the chain view says spent the leg
// being re-anchored, and reports whether that ended the re-anchor. The view
// is not believed on its word: the spender counts only when it is the
// settlement this payee signed and both signatures on it verify
// (ReanchorOnChain). Then the payer completed and broadcast it without
// sending REANCHOR_COMPLETE: the payer's signature is read from the spender
// and the re-anchor is completed as if the message had come. That needs the
// leg's refund counter-signed (CHANNEL_OPEN_ACK): a payer that broadcast
// before that holds no refund of output 1, and the payee then takes the
// spender as the leg's settlement and opens no leg on it. Either way the
// payee keeps the spender, sends it to the chain itself and follows it to
// the confirmation depth. With anything else the payee's commitment stays
// and is broadcast (stepPayeeReanchorLocked).
func (s *Station) reanchorFromChainLocked(ctx context.Context, leg uint32) bool {
	sv, ok := s.cfg.Chain.(SpendView)
	l := s.payeeLegLocked(leg)
	if !ok || l == nil {
		return false
	}
	tx, err := sv.SpentBy(ctx, l.Outpoint)
	if err != nil || tx == nil {
		return false
	}
	m, ok := s.payee.ReanchorOnChain(leg, tx)
	if !ok {
		s.logOnceLocked(fmt.Sprintf("spender %d", leg), "reanchor", "leg %d: the chain view names %s as the spender of the leg; it is not the re-anchor signed here with both signatures, and is not taken as the leg's settlement", leg, tx.TxID())
		return false
	}
	body, err := m.Encode()
	if err != nil {
		return false
	}
	s.logLocked("reanchor", "leg %d: the payer broadcast the re-anchor %s itself; its signature is read from the chain", leg, tx.TxID())
	if s.completeReanchorLocked(ctx, m, body, "found on chain") {
		return true
	}
	// The re-anchor carries both signatures, so the chain has it or takes
	// it, and it cannot be completed here: the refund of its output 1 was
	// never counter-signed (the payer broadcast before asking), or was
	// counter-signed for another txid. The leg is settled by it all the
	// same, at the settled floor it pays. No leg follows from it.
	best, err := s.payee.AbandonReanchor(leg, true, 0)
	if err != nil || best == nil {
		s.logLocked("error", "give up re-anchor of leg %d: %v", leg, err)
		return false
	}
	s.journal(op{K: opPReAbandon, Leg: leg, N: 1})
	s.forgetReanchorLegLocked(leg)
	s.snap.Reanchor, s.snap.IntentLeg = nil, 0
	if li := s.snap.Legs[leg]; li != nil {
		li.State = "settled"
	}
	out0 := tx.Outputs[0].Satoshis
	s.logLocked("reanchor", "leg %d: the payer broadcast a re-anchor of seq %d (%s) whose output 1 has no refund counter-signed here; it pays this side the settled floor, %d sat, and is taken as the leg's settlement", leg, best.Commitment.Seq, tx.TxID(), out0)
	s.byPayerLocked(ctx, pendingTx{
		Leg: leg, Seq: best.Commitment.Seq,
		Cum: best.Commitment.CumulativeSat - best.Out0Sat() + out0, Out0: out0, Period: s.acceptedPeriodLocked(best.Commitment.Seq),
		SummaryHash: hex.EncodeToString(best.Summary.Hash[:]),
	}, tx)
	return true
}

// byPayerLocked takes a spender of p's leg whose two signatures have
// verified as that leg's settlement (reason "reanchor_by_payer"). The
// spender itself is put on file and sent to the chain from this side until
// the chain has it, like any settlement of the payee's own, and is followed
// to the confirmation depth: a view that showed it does not make it mined.
func (s *Station) byPayerLocked(ctx context.Context, p pendingTx, by *transaction.Transaction) {
	p.Reason, p.Raw = "reanchor_by_payer", hex.EncodeToString(by.Bytes())
	if s.snap.ReanchorWatch == nil {
		w := &reWatch{Leg: p.Leg, Txid: by.TxID().String(), Raw: p.Raw}
		if li := s.snap.Legs[p.Leg]; li != nil {
			w.LockTime = li.RefundLockTime
		}
		s.snap.ReanchorWatch = w
	}
	s.rememberTxLocked(by)
	s.publishDurableLocked(ctx, p)
}

// settledElsewhereLocked looks at what the chain view says spent the input
// of a settlement the chain will not take. When the spender pays the payee
// exactly what this settlement pays (the same output 0, the commitment token:
// the same amount, key and payload) and carries both signatures of the leg's 2-of-2 (so the chain has
// it or takes it), the leg is settled by it and the payee is whole: it is a
// re-anchor of the same commitment that the payer broadcast. It takes the
// place of the payee's settlement on file, and is sent to the chain and
// followed from this side. Anything else (the payer's refund, say, or a
// transaction the view made up) is said once and the payee's settlement
// stays on file and is broadcast again at each step.
func (s *Station) settledElsewhereLocked(ctx context.Context, p pendingTx) {
	sv, ok := s.cfg.Chain.(SpendView)
	if !ok || p.Close || p.Reason == "reanchor_by_payer" {
		return
	}
	raw, err := hex.DecodeString(p.Raw)
	if err != nil {
		return
	}
	tx, err := transaction.NewTransactionFromBytes(raw)
	if err != nil || len(tx.Inputs) != 1 || tx.Inputs[0].SourceTXID == nil || len(tx.Outputs) < 1 {
		return
	}
	by, err := sv.SpentBy(ctx, transaction.Outpoint{Txid: *tx.Inputs[0].SourceTXID, Index: tx.Inputs[0].SourceTxOutIndex})
	if err != nil || by == nil || *by.TxID() == *tx.TxID() {
		return
	}
	// Output 0, the commitment token, is the payment and the payload. The
	// re-anchor of the same commitment pays the same key and payload, at
	// the settled floor: no more than the commitment.
	same := len(by.Outputs) >= 1
	if same {
		a, b := by.Outputs[0], tx.Outputs[0]
		same = a.Satoshis > 0 && a.Satoshis <= b.Satoshis && a.LockingScript != nil && b.LockingScript != nil && bytes.Equal(*a.LockingScript, *b.LockingScript)
	}
	if !same {
		s.logOnceLocked(fmt.Sprintf("spent %d", p.Leg), "settlement_lost", "leg %d: its funding output was spent by %s, which does not pay what the settlement of seq %d pays; the settlement stays on file", p.Leg, by.TxID(), p.Seq)
		return
	}
	if _, err := channel.SpendSigned(s.payeeLegLocked(p.Leg), by); err != nil {
		s.logOnceLocked(fmt.Sprintf("spender %d", p.Leg), "settlement_lost", "leg %d: the chain view names %s as the spender of the leg, and the leg's two signatures do not verify on it; the settlement of seq %d stays on file and is broadcast again: %v", p.Leg, by.TxID(), p.Seq, err)
		return
	}
	s.dropUnbroadcastLocked(p)
	if out0 := by.Outputs[0].Satoshis; out0 != p.Out0 {
		// The re-anchor at the settled floor: the leg paid that, nothing
		// above it, so no credit goes back.
		cum := p.Cum - p.Out0 + out0
		if err := s.payee.Rebase(p.Leg, cum); err != nil {
			s.logLocked("error", "leg %d: settled by the re-anchor %s at %d: %v", p.Leg, by.TxID(), cum, err)
			return
		}
		s.journal(op{K: opRebase, Leg: p.Leg, Cum: cum})
		p.Cum, p.Out0, p.Refund = cum, out0, nil
	}
	s.logLocked("reanchor", "leg %d: the payer broadcast a re-anchor of seq %d (%s) that pays this side %d sat; it is taken as the leg's settlement", p.Leg, p.Seq, by.TxID(), p.Out0)
	s.byPayerLocked(ctx, p, by)
}

// stepPayeeReanchorLocked ends a re-anchor the payer did not complete:
// after Policy.ReanchorWait, or at once when the leg reaches its refund
// window (the settlement must be mined before the payer's refund can be).
//
// The payer may have broadcast the re-anchor already, or be doing so now:
// it can from the moment it holds the payee's signature. So the payee does
// not decide by its clock alone which spend the leg ends with. It asks the
// chain what spent the leg, and failing that offers the chain the
// commitment it holds, with the re-anchor still on its books. Only when the
// chain has taken the commitment is the re-anchor given up (and the leg it
// would have made forgotten); if the chain refuses the commitment, the next
// step looks again for the re-anchor. The commitment is the best one on
// file and its completion signs nothing new, so nothing is broadcast that
// the state file does not already hold.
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
	if why == "" || !s.onFileLocked() {
		return
	}
	if s.reanchorFromChainLocked(ctx, re.Leg) {
		return
	}
	// What the settlement returns above the settled floor is
	// decided first: while a token holding the credit cannot be read the
	// give-up waits, the commitment not yet offered to the chain.
	a := s.payee.BestOnLeg(re.Leg)
	c := s.creditForLocked(ctx, a, nil)
	if c.wait && !s.creditUrgentLocked(re.Leg, h) {
		s.logOnceLocked(fmt.Sprintf("settle wait %d", re.Leg), "settlement", "leg %d: giving the re-anchor up waits for a token holding prepaid credit to be read", re.Leg)
		return
	}
	s.forgetLocked(fmt.Sprintf("settle wait %d", re.Leg))
	if held := s.payee.Best(); held != nil && held.Commitment.Leg == re.Leg {
		tx, err := channel.Complete(held, s.cfg.Deriver)
		if err != nil {
			s.logLocked("error", "complete leg %d: %v", re.Leg, err)
			return
		}
		if err := s.broadcastLocked(ctx, tx); err != nil && !strings.Contains(err.Error(), labchain.ErrKnown.Error()) {
			s.logOnceLocked("reanchor fallback", "error", "leg %d: the re-anchor was not completed (%s) and the chain did not take the commitment held; both are tried again: %v", re.Leg, why, err)
			return
		}
		s.forgetLocked("reanchor fallback")
	}
	// The leg is settled with the commitment held, the payee's own move:
	// what it pays above the settled floor goes back, the refund
	// decided before the core gives the re-anchor up.
	o, err := s.planOwnLocked(re.Leg, a, c, "reanchor_abandoned")
	if err != nil {
		s.logLocked("error", "complete leg %d: %v", re.Leg, err)
		return
	}
	if _, err := s.payee.AbandonReanchor(re.Leg, false, o.refund()); err != nil {
		s.logLocked("error", "give up re-anchor of leg %d: %v", re.Leg, err)
		return
	}
	s.journal(op{K: opPReAbandon, Leg: re.Leg, Cum: o.refund()})
	s.forgetReanchorLegLocked(re.Leg)
	s.snap.Reanchor = nil
	s.logLocked("reanchor_abandoned", "leg %d: re-anchor given up (%s); the leg is settled with the commitment held", re.Leg, why)
	s.finishOwnLocked(ctx, re.Leg, o, "reanchor_abandoned")
}

// forgetReanchorLegLocked drops the station's record of the leg a re-anchor
// of leg would have made. The channel core keeps the fact that its refund
// was counter-signed: that output is never counter-signed again.
func (s *Station) forgetReanchorLegLocked(leg uint32) {
	if nx := s.snap.Legs[leg+1]; nx != nil && nx.ReanchorOf == leg {
		delete(s.snap.Legs, leg+1)
		delete(s.snap.Acks, leg+1)
	}
}

// stepReanchorWatchLocked follows a completed re-anchor settlement to the
// confirmation depth. Until it is there it is sent to the chain again, and
// if it is still not there when the settled leg's refund window opens
// (the payer's refund of that leg could then be mined in its place), the
// payee counts nothing more on the leg the settlement made until it is.
func (s *Station) stepReanchorWatchLocked(ctx context.Context, h uint32) {
	w := s.snap.ReanchorWatch
	if w == nil {
		return
	}
	if _, err := s.verifySettlementLocked(ctx, w.Txid); err == nil {
		switch {
		case w.Next == 0:
			s.logLocked("reanchor_verified", "leg %d: the payer's settlement %s SPV verified to depth %d", w.Leg, w.Txid, s.c.Settlement.ConfirmationDepth)
		case w.Held:
			s.logLocked("reanchor", "leg %d: settlement %s is on chain to depth; leg %d counts again", w.Leg, w.Txid, w.Next)
		default:
			s.logLocked("reanchor_verified", "leg %d: settlement %s SPV verified to depth %d", w.Leg, w.Txid, s.c.Settlement.ConfirmationDepth)
		}
		s.snap.ReanchorWatch = nil
		return
	}
	if s.saveErr == nil && (s.watchSent.IsZero() || s.now().Sub(s.watchSent) >= FundedResend) {
		s.watchSent = s.now()
		if raw, err := hex.DecodeString(w.Raw); err == nil {
			if tx, err := transaction.NewTransactionFromBytes(raw); err == nil {
				if err := s.broadcastLocked(ctx, tx); err != nil && !strings.Contains(err.Error(), labchain.ErrKnown.Error()) {
					s.logOnceLocked("reanchor watch", "error", "leg %d: settlement %s is not on chain to depth and the chain did not take it again: %v", w.Leg, w.Txid, err)
				}
			}
		}
	}
	if !w.Held && h != 0 && uint64(h)+1+uint64(s.cfg.Policy.SafetyBlocks) >= uint64(w.LockTime) {
		w.Held = true
		if w.Next == 0 {
			s.logLocked("reanchor_unmined", "leg %d: settlement %s is not on chain to depth and the leg's refund can be mined from height %d (tip %d)", w.Leg, w.Txid, w.LockTime, h)
			return
		}
		s.logLocked("reanchor_unmined", "leg %d: settlement %s is not on chain to depth and the leg's refund can be mined from height %d (tip %d); nothing more is counted on leg %d until the settlement is there", w.Leg, w.Txid, w.LockTime, h, w.Next)
	}
}
