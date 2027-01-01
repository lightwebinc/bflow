package station

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/settle"
)

// Credit still open after the final period (version 5). A further try of a
// period that mines after another paid it is credit of its payer
// (creditLateLocked), used by that station's next net payments. Credit
// still open once the final period is final, and a close naming it has
// completed, is returned, never kept:
//
//   - the station that owes it (the holding station, NetCreditPeer) sends
//     NET_CREDIT_OWED, a signed statement of all the credit it counted for
//     the peer, what the peer's payments used and what it returned: the
//     owed station keeps it as evidence and may claim from it. It is sent
//     once the final period is final, after each credit or return, on
//     every new connection, and again with backoff (at most half a credit window) while any is open;
//   - it returns the open credit on chain: output 0 pays the owed
//     station's "<channel_id> net-return <n>" key (keys.NetReturnKeyID,
//     the channel being the half on which the owed station pays), from a
//     wallet coin, change to the wallet; it pays the fee. The return is on
//     file before it leaves and is put to the chain every step;
//   - once mined to the contract's confirmation depth it is taken off the
//     open credit and NET_CREDIT_RETURNED announces it; the owed station
//     checks it by SPV on its own chain (exactly return_sat to its key,
//     each txid once, never more than the credit it counts open) and takes
//     it off its own;
//   - output 0 pays the open credit in full; the owing station pays the fee
//     from its own coins, and the return is complete when the returns sum
//     to the open credit;
//   - open credit below dust is stated once in NET_CREDIT_OWED and then
//     written off by both stations (NetWrittenOffPeer, NetWrittenOffOwn):
//     written-off credit is closed for the evidence floor;
//   - each station's credit is returned on its own: NetCreditPeer and
//     NetCreditOwn are never netted against each other;
//   - the owed station records a fault when credit of at least dust is
//     still open settle_blocks x (1 + stale_windows) blocks after the
//     final period is final; the credit stays open, and its evidence kept.

// netReturn is one return of open credit (owing station).
type netReturn struct {
	N         uint32   `json:"n"`
	Sat       uint64   `json:"sat"`
	Txid      string   `json:"txid"`
	Raw       string   `json:"raw,omitempty"`
	Coin      *openRec `json:"coin,omitempty"`
	Announced bool     `json:"announced,omitempty"`
}

// netReturnTaken is a return the owed station verified.
type netReturnTaken struct {
	N    uint32 `json:"n"`
	Txid string `json:"txid"`
	Sat  uint64 `json:"sat"`
}

// netFinalDoneLocked reports whether the ledger's final period (the
// contract's last, or a close's) is final, with every period before it, and
// stays the final one: a close may still move to a later period, whose
// payment uses the open credit, until this station has closed. That wait
// ends: with every period final, only closeSettledLocked holds a close open,
// for closeGiveWindows credit windows after its last move at most.
func (s *Station) netFinalDoneLocked() (uint64, bool) {
	f := s.finalPeriodLocked()
	b := s.snap.NetBase
	moves := s.snap.NetClose != nil && f < lastPeriod(s.c) && !s.snap.Closed
	return f, f > 0 && b != nil && b.Period >= f && !moves
}

// netCreditStatementLocked is this station's statement of the credit it
// owes the peer.
func (s *Station) netCreditStatementLocked(final uint64) channel.NetCreditOwed {
	total, open, ret := s.snap.NetCreditTotal, s.snap.NetCreditPeer, s.snap.NetReturnedSat
	// Written-off dust counts as open in the statement: it was stated
	// once as open and is never returned.
	used := total - min(total, open+ret+s.snap.NetWrittenOffPeer)
	return channel.NetCreditOwed{FinalPeriod: final, CreditSat: total, UsedSat: used, ReturnedSat: min(ret, total-used)}
}

// creditReturn is the owing station's work on open credit, every step.
func (sv Sovereign) creditReturn(ctx context.Context) {
	s, q := sv.Pays, sv.Paid
	q.mu.Lock()
	conn := q.attaches // the lane the statement goes on
	q.mu.Unlock()
	s.mu.Lock()
	s.retryReturnsLocked(ctx)
	s.writeOffOwnLocked()
	s.creditDueLocked()
	final, done := s.netFinalDoneLocked()
	if done && pagedContract(s.c) {
		s.logOnceLocked("net final credit", "net_close_credit", "final period %d is final: credit open at the peer %d sat (%d returned to this station), credit open for the peer %d sat (%d returned to it)",
			final, s.snap.NetCreditOwn, s.snap.NetCreditReturned, s.snap.NetCreditPeer, s.snap.NetReturnedSat)
	}
	if !done || !pagedContract(s.c) || (s.snap.NetCreditTotal == 0 && len(s.snap.NetReturns) == 0) {
		s.mu.Unlock()
		return
	}
	var msgs []peerMsg
	for i := range s.snap.NetReturns {
		r := &s.snap.NetReturns[i]
		if !r.Announced {
			if m, ok := s.progressNetReturnLocked(ctx, r); ok {
				msgs = append(msgs, m)
			}
		}
	}
	pending := false
	for _, r := range s.snap.NetReturns {
		pending = pending || !r.Announced
	}
	if !pending && s.snap.NetCreditPeer > 0 {
		s.buildNetReturnLocked(ctx, q)
	}
	// The statement: when it changes, and while any credit is open or a
	// return is on its way on every new connection and again with backoff.
	// After a return on every new connection still: its announcement may
	// have been lost with the one before.
	st := s.netCreditStatementLocked(final)
	body, err := st.Encode()
	now := s.now()
	if err == nil {
		changed := hex.EncodeToString(body) != s.snap.NetOwedSent
		open := s.snap.NetCreditPeer > 0 || pending
		fresh := conn != s.netOwedConn
		if changed || (fresh && (open || len(s.snap.NetReturns) > 0)) || (open && !now.Before(s.netOwedNext)) {
			s.netOwedConn = conn
			if changed {
				s.snap.NetOwedSent = hex.EncodeToString(body)
				s.netOwedEvery = 0
				s.logLocked("net_credit_owed", "final period %d: credit counted for the peer %d sat, used %d, returned %d, open %d", final, st.CreditSat, st.UsedSat, st.ReturnedSat, s.snap.NetCreditPeer)
			}
			cw := enforce.TermsOf(s.c).CreditWindow()
			s.netOwedEvery = min(max(s.netOwedEvery*2, cw/16), cw/2)
			s.netOwedNext = now.Add(s.netOwedEvery)
			// Announced returns go with the statement, so a lost one is
			// said again; before it, as it counts them.
			for _, r := range s.snap.NetReturns {
				if m, ok := netReturnedMsg(r); ok && r.Announced {
					msgs = append(msgs, m)
				}
			}
			msgs = append(msgs, peerMsg{channel.TypeNetCreditOwed, body})
		}
	}
	s.finishLocked()
	s.mu.Unlock()
	sv.tellPeer(msgs)
}

// netReturnedMsg is NET_CREDIT_RETURNED for r.
func netReturnedMsg(r netReturn) (peerMsg, bool) {
	id, err := chainhash.NewHashFromHex(r.Txid)
	if err != nil {
		return peerMsg{}, false
	}
	b, err := (&channel.NetCreditReturned{N: r.N, Txid: *id, ReturnSat: r.Sat}).Encode()
	return peerMsg{channel.TypeNetCreditReturned, b}, err == nil
}

// buildNetReturnLocked builds the next return of the open credit, from a
// wallet coin, and puts it on file. q is the half on which the peer pays:
// its channel names the owed station's key.
func (s *Station) buildNetReturnLocked(ctx context.Context, q *Station) {
	open := s.snap.NetCreditPeer
	fee := s.cfg.Policy.SettleFeeSat
	if open < channel.DustSat {
		// Stated once (the statement on file says so), then written off.
		stm := s.netCreditStatementLocked(s.finalPeriodLocked())
		st, err := stm.Encode()
		if err == nil && hex.EncodeToString(st) == s.snap.NetOwedSent {
			s.snap.NetWrittenOffPeer += open
			s.snap.NetCreditPeer = 0
			s.logLocked("net_credit_written_off", "%d sat of credit open for the peer is below dust (%d sat): stated, and written off", open, channel.DustSat)
		}
		return
	}
	if s.cfg.Wallet == nil {
		s.logOnceLocked("net return wallet", "error", "%d sat of credit open for the peer waits: no wallet to return it from", open)
		return
	}
	n := uint32(len(s.snap.NetReturns) + 1)
	pub, err := keys.NetReturnKeyByOwing(s.cfg.Deriver, s.peer, q.ch, n)
	if err != nil {
		s.logOnceLocked("net return key", "error", "credit return key: %v", err)
		return
	}
	lock, err := settle.P2PKH(pub)
	if err != nil {
		return
	}
	if _, err := s.cfg.Chain.CurrentHeight(ctx); err != nil || ctx.Err() != nil {
		return // as a net payment: the wallet is not asked now
	}
	ins, change, err := s.cfg.Wallet.Inputs(ctx, open+fee)
	if err != nil {
		s.logOnceLocked("net return wallet", "error", "%d sat of credit open for the peer waits: wallet: %v", open, err)
		return
	}
	coin := openRecOf(channel.OpenParams{Inputs: ins, ChangeLock: change})
	s.rememberLocked(coin)
	var in uint64
	for _, w := range ins {
		if int(w.Vout) < len(w.Tx.Outputs) {
			in += w.Tx.Outputs[w.Vout].Satoshis
		}
	}
	if in < open+fee {
		s.logOnceLocked("net return wallet", "error", "the wallet coin holds %d sat, %d needed for the credit return", in, open+fee)
		return
	}
	tx := transaction.NewTransaction()
	_, pubs, err := settle.AddWalletInputs(tx, s.cfg.Deriver, ins)
	if err != nil {
		s.logOnceLocked("net return build", "error", "credit return: %v", err)
		return
	}
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: open, LockingScript: lock})
	if rest := in - open - fee; rest >= channel.DustSat && change != nil {
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: rest, LockingScript: change})
	}
	if err := settle.SignWalletInputs(tx, s.cfg.Deriver, ins, pubs); err != nil {
		s.logOnceLocked("net return build", "error", "credit return: %v", err)
		return
	}
	r := netReturn{N: n, Sat: open, Txid: tx.TxID().String(), Raw: hex.EncodeToString(tx.Bytes()), Coin: coin}
	s.snap.NetReturns = append(s.snap.NetReturns, r)
	s.logLocked("net_credit_return", "credit return %d built: %d sat of open credit to the peer's key %q, txid %s", n, open, keys.NetReturnKeyID(q.ch, n), r.Txid)
	if err := s.durableLocked(); err != nil {
		return // sent by the next step once on file
	}
	s.progressNetReturnLocked(ctx, &s.snap.NetReturns[len(s.snap.NetReturns)-1])
}

// progressNetReturnLocked puts return r to the chain, and once it is mined
// to depth takes it off the open credit and returns its announcement.
func (s *Station) progressNetReturnLocked(ctx context.Context, r *netReturn) (peerMsg, bool) {
	if !s.atDepthLocked(ctx, r.Txid) {
		raw, err := hex.DecodeString(r.Raw)
		if err != nil {
			return peerMsg{}, false
		}
		if err := s.submitNetLocked(ctx, raw); err != nil && !chainHolds(err) {
			s.logOnceLocked("net return send "+r.Txid, "error", "credit return %d (%s) not taken by the chain, sent again: %v", r.N, short(r.Txid), err)
		}
		if !s.atDepthLocked(ctx, r.Txid) {
			return peerMsg{}, false
		}
	}
	take := min(r.Sat, s.snap.NetCreditPeer)
	s.snap.NetCreditPeer -= take
	s.snap.NetReturnedSat += r.Sat
	r.Announced, r.Raw, r.Coin = true, "", nil
	s.logLocked("net_credit_returned", "credit return %d, %d sat (txid %s), is mined to depth %d; %d sat of credit is still open for the peer", r.N, r.Sat, short(r.Txid), s.c.Settlement.ConfirmationDepth, s.snap.NetCreditPeer)
	return netReturnedMsg(*r)
}

// onNetCreditOwedLocked keeps the peer's signed statement of the credit it
// owes this station (paying station): the latest is held as evidence, and
// one that disagrees with what this station counts open is a fault said
// once, both kept.
func (s *Station) onNetCreditOwedLocked(body, raw []byte) {
	m, err := channel.DecodeNetCreditOwed(body)
	if err != nil {
		_ = s.faultLocked("net credit owed body")
		return
	}
	s.snap.NetStatement = append(json.RawMessage(nil), raw...)
	// The peer states it owes more than this station counts (a NET_ACK
	// with credit lost on the way): the statement is the peer's own word,
	// so the credit is taken as stated. Less is a fault: this station's
	// count stands, and both are kept.
	// Credit this station used in a period past the statement's final one is
	// open in the peer's count still: the peer has not recorded the period
	// (lateFinal). It is used, not lost: taking it again would spend it twice.
	ahead := s.creditUsedPastLocked(m.FinalPeriod)
	stated, counted := m.CreditSat-m.UsedSat, s.snap.NetCreditOwn+s.snap.NetCreditReturned+s.snap.NetWrittenOffOwn+ahead
	if stated > counted {
		s.snap.NetCreditOwn += stated - counted
		s.snap.NetCreditAdopted += stated - counted
		s.creditGrantedLocked()
		s.logLocked("net_credit_adopted", "the peer states %d sat of credit for this station not yet used (credit %d, used %d); this station counted %d: the statement is taken, %d sat open", stated, m.CreditSat, m.UsedSat, counted, s.snap.NetCreditOwn)
	}
	// Written-off dust stays in the statement's open credit (it was stated
	// open, and is not returned by itself).
	open := m.CreditSat - m.UsedSat - m.ReturnedSat
	if open != s.snap.NetCreditOwn+s.snap.NetWrittenOffOwn+ahead {
		s.logOnceLocked(fmt.Sprintf("net credit owed %d %d", open, s.snap.NetCreditOwn), "net_credit_disagrees",
			"the peer states %d sat of credit open for this station (credit %d, used %d, returned %d); this station counts %d: both are kept",
			open, m.CreditSat, m.UsedSat, m.ReturnedSat, s.snap.NetCreditOwn)
		return
	}
	s.logOnceLocked(fmt.Sprintf("net credit owed ok %d %d", open, m.ReturnedSat), "net_credit_owed", "the peer states %d sat of credit open for this station (credit %d, used %d, returned %d), as counted here", open, m.CreditSat, m.UsedSat, m.ReturnedSat)
	s.writeOffOwnLocked()
}

// creditUsedPastLocked is the peer's credit this station's payments of
// periods after p used. None is missed for having left NetDone: the peer
// has not recorded a period after its final one, so it has not acknowledged
// it, and unacknowledged periods stay (trimDoneLocked).
func (s *Station) creditUsedPastLocked(p uint64) uint64 {
	used := uint64(0)
	add := func(r *netRec) {
		if r.Self && r.Period > p && !r.CreditBack {
			used = satAdd(used, r.Used)
		}
	}
	for _, r := range s.snap.Net {
		add(r)
	}
	for _, r := range s.snap.NetDone {
		add(r)
	}
	return used
}

// writeOffOwnLocked writes off credit open for this station below dust
// (owed station), once the final period is final and the peer has stated
// it: it is never returned.
func (s *Station) writeOffOwnLocked() {
	own := s.snap.NetCreditOwn
	if own == 0 || own >= channel.DustSat || s.snap.NetStatement == nil {
		return
	}
	if _, done := s.netFinalDoneLocked(); !done {
		return
	}
	s.snap.NetWrittenOffOwn += own
	s.snap.NetCreditOwn = 0
	s.logLocked("net_credit_written_off", "%d sat of credit open for this station is below dust (%d sat): stated by the peer, and written off", own, channel.DustSat)
}

// creditDueLocked records, once, the fault of credit open for this station
// (owed station) past the return deadline: settle_blocks x (1 +
// stale_windows) blocks after the final period is final, or after credit was
// last granted when that is later. The credit stays
// open and its evidence is kept.
func (s *Station) creditDueLocked() {
	if s.snap.NetCreditOwn < channel.DustSat {
		return
	}
	final, done := s.netFinalDoneLocked()
	e := s.snap.NetEnd
	if !done || e == nil {
		return
	}
	due := contract.SettleBlocksOf(s.c) * (1 + contract.StaleWindowsOf(s.c))
	if e.Seen < s.snap.NetCreditGrantSeen+due {
		return
	}
	s.logOnceLocked("net credit unpaid", "net_credit_unpaid", "%d sat of credit open for this station is not returned %d blocks after final period %d: recorded unpaid, a fault of the peer", s.snap.NetCreditOwn, due, final)
}

// creditGrantedLocked notes when credit for this station was granted, in
// blocks seen after the final period was final: the return deadline counts
// from then when that is later (BRC-287 section 5, Deadline).
func (s *Station) creditGrantedLocked() {
	if e := s.snap.NetEnd; e != nil {
		s.snap.NetCreditGrantSeen = e.Seen
	}
}

// onNetCreditReturnedLocked takes NET_CREDIT_RETURNED (paying station):
// verified by SPV on its own chain to the contract's depth, the return
// pays exactly return_sat at output 0 to this station's key of return n,
// once per txid and never more than the credit counted open, dust written
// off included; it is then taken off that credit. One not on its chain to depth yet is said again
// with the next statement.
func (s *Station) onNetCreditReturnedLocked(ctx context.Context, body []byte) {
	m, err := channel.DecodeNetCreditReturned(body)
	if err != nil {
		_ = s.faultLocked("net credit returned body")
		return
	}
	txid := m.Txid.String()
	for _, t := range s.snap.NetReturnsTaken {
		if t.Txid == txid || t.N == m.N {
			s.unwaitReturnLocked(body)
			return // a resend
		}
	}
	refuse := func(why string) {
		s.logOnceLocked("net return "+txid, "net_credit_return_refused", "credit return %d (%s, %d sat) refused: %s", m.N, short(txid), m.ReturnSat, why)
	}
	wait := func(why string) {
		if !slices.Contains(s.snap.NetReturnsWait, hex.EncodeToString(body)) && len(s.snap.NetReturnsWait) < maxNetReturnsWait {
			s.snap.NetReturnsWait = append(s.snap.NetReturnsWait, hex.EncodeToString(body))
		}
		s.logOnceLocked("net return wait "+txid, "net_credit_return_wait", "credit return %d (%s, %d sat) waits: %s", m.N, short(txid), m.ReturnSat, why)
	}
	// Dust written off here may be returned after all: credit granted since
	// (a try mined late) reached the peer before it wrote its own off.
	if m.ReturnSat > s.snap.NetCreditOwn+s.snap.NetWrittenOffOwn {
		// The peer's statement may yet show more credit than counted here.
		wait(fmt.Sprintf("above the %d sat of credit open here", s.snap.NetCreditOwn))
		return
	}
	beef, err := s.cfg.Chain.AtomicBEEF(ctx, m.Txid)
	if err != nil {
		wait("not on this station's chain yet")
		return
	}
	pf, err := settle.VerifyAtomicBEEF(ctx, beef, &m.Txid, s.recTrackerLocked(), max(uint32(s.c.Settlement.ConfirmationDepth), 1))
	if err != nil {
		// The transaction is on this station's own chain: a header source
		// however far behind it is waited for (at most maxNetReturnsWait).
		if settle.Retryable(err) || errors.Is(err, settle.ErrAhead) {
			wait(err.Error())
			return
		}
		s.unwaitReturnLocked(body)
		refuse(err.Error())
		return
	}
	tx := pf.Tx
	pub, err := keys.NetReturnKey(s.cfg.Deriver, s.peer, s.ch, m.N)
	if err != nil {
		return
	}
	lock, err := settle.P2PKH(pub)
	if err != nil {
		return
	}
	if len(tx.Outputs) == 0 || tx.Outputs[0].Satoshis != m.ReturnSat || !tx.Outputs[0].LockingScript.Equals(lock) {
		s.unwaitReturnLocked(body)
		refuse(fmt.Sprintf("output 0 does not pay %d sat to this station's key %q", m.ReturnSat, keys.NetReturnKeyID(s.ch, m.N)))
		return
	}
	s.unwaitReturnLocked(body)
	take := min(m.ReturnSat, s.snap.NetCreditOwn)
	s.snap.NetCreditOwn -= take
	s.snap.NetWrittenOffOwn -= m.ReturnSat - take
	s.snap.NetReturnsTaken = append(s.snap.NetReturnsTaken, netReturnTaken{N: m.N, Txid: txid, Sat: m.ReturnSat})
	s.snap.NetCreditReturned += m.ReturnSat
	s.logLocked("net_credit_returned", "credit return %d from the peer, %d sat (txid %s), verified on chain; %d sat of credit still open at the peer", m.N, m.ReturnSat, short(txid), s.snap.NetCreditOwn)
}

// maxNetReturnsWait bounds the NET_CREDIT_RETURNED bodies held to check
// again (paying station).
const maxNetReturnsWait = 16

// unwaitReturnLocked drops body from the returns held to check again.
func (s *Station) unwaitReturnLocked(body []byte) {
	h := hex.EncodeToString(body)
	s.snap.NetReturnsWait = slices.DeleteFunc(s.snap.NetReturnsWait, func(x string) bool { return x == h })
}

// retryReturnsLocked checks again the returns that waited (for this
// station's chain, or for the peer's statement).
func (s *Station) retryReturnsLocked(ctx context.Context) {
	for _, h := range append([]string(nil), s.snap.NetReturnsWait...) {
		if b, err := hex.DecodeString(h); err == nil {
			s.onNetCreditReturnedLocked(ctx, b)
		}
	}
}
