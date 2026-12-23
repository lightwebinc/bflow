package station

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/summary"
)

// Net settlement (contract v4 discipline net-settle; DESIGN "Net settlement
// (sovereign)", phase 6, arrangement A4).
//
// The two half-channels of a sovereign link exchange signed METER_SUMMARY
// messages and reconcile every period as in prepay. They are not funded and
// carry no commitments: every period, once both halves have reconciled it,
// both stations build the same settle.NetPeriod document from their
// byte-identical reconciled summaries, and the net payer pays the change in
// the net position since the period before in one net transaction from its
// own wallet, to the net payee's "<channel_id> net <period>" key on the net
// payer's own half-channel, the PPF payload in output 1 committing to the
// document. It is sent over the net payer's half-channel lane
// (NET_SETTLEMENT); the net payee checks it (settle.CheckNetTx: shape,
// finality, fee rate), puts it to its own chain, acknowledges it (NET_ACK)
// and then SPV-verifies it to the contract's confirmation depth. A change
// below minimum_settlement_sat is carried forward to a later period, and
// always paid in the contract's last period and in the final period of a
// close.
//
// Why the half-channels are not funded: a payee keeps every commitment it
// accepted, and each stays spendable for as long as the funding output is
// unspent. Commitments for the gross amounts next to net payments made
// outside the channel would let a payee take from the deposit what the net
// transactions already paid. Net-settle is therefore the bounded-window
// discipline DESIGN describes for it ("Genuinely bidirectional value,
// trusted counterparty | net-settle (fewer TXs, bounded window both
// ways)"): the exposure is a credit window plus the stale hold, plus a
// change carried below the minimum.
//
// The chain alone decides what is paid; the lane messages are hints. A
// period is paid once one of its net transactions is SPV-verified to the
// contract's confirmation depth. Each station keeps every net transaction
// of a period it built or checked (Vers) until the period is final, and
// every step verifies each of them, so a transaction that mines settles
// the period whatever was said about it before.
//
// The net payee's gate reads the net transactions as its control input.
// Until a period is paid the control input is no fresher than the period's
// end plus the close grace, so it goes stale one credit window later; a
// stale control input is held enforcement.stale_windows credit windows,
// then throttled, never dropped. Mining is not a payment deadline: a period
// one of whose transactions this station's chain holds (seen) is only
// stale. A period is owed only when no transaction for it is held past its
// due time (its end plus grace plus one credit window; for a period that
// went back to awaiting, the moment it did plus one credit window). Once a
// period has been owed for the stale_windows hold, the gate evaluates the
// owed amount and lapses with the contract's lapse_action like any lapse.
//
// The chain's answers: only a definite verdict (a conflict, a permanent
// refusal) changes a period; a transport, header source or chain view error
// is retried at the next step with the state kept. The net payer's
// replacements all spend the coin of its first transaction of the period
// (kept on file with its key, Coin), so its versions conflict and at most
// one mines: a transaction its chain refuses is replaced by one on the same
// coin with a higher fee (at most netMaxBumps times). Only when the chain
// says that every version conflicts (the coin is spent by a transaction
// that is none of them) is a replacement built from a fresh wallet coin.
//
// Delivery: the net payer sends a period's NET_SETTLEMENT at every step
// until the net payee acknowledges that very transaction (NET_ACK names its
// txid), even after its own copy is on chain, and at most until the
// contract's last period (or the close's final period) ended stale_windows
// plus one credit windows ago (the resend bound). The net payee
// acknowledges only a transaction its own chain holds, and only once that
// is on file. It answers NET_REFUSED {period, txid, reason} for a
// transaction it refuses, and when a period goes back to awaiting; the
// payer then sends again, and replaces what its own chain refuses. Past the
// resend bound neither station polls a period any more: one not settled by
// then is final but unsettled (net_unsettled).

// The states of a net ledger period.
const (
	netNone      = "none"      // nothing to pay
	netOwe       = "owe"       // this station pays; the next version is not built yet
	netSent      = "sent"      // built and sent to the peer; not yet acknowledged
	netAcked     = "acked"     // the peer acknowledged it
	netAwait     = "await"     // the peer pays; no transaction of it is held
	netSeen      = "seen"      // the peer pays; one of its transactions is held, on file and acknowledged
	netSettled   = "settled"   // on chain to the contract's confirmation depth (paid)
	netUnsettled = "unsettled" // past the resend bound and not settled: final, no longer polled
)

// netMaxBumps bounds the replacements of one net transaction on the same
// coin with a higher fee; the wallet is asked for this many fees more than
// the first transaction needs, so a replacement needs no further coin.
const netMaxBumps = 2

// maxNetVers bounds the net transactions kept for one period: the payer's
// versions, or the peer's that checked on the payee.
const maxNetVers = 8

// netTx is one net transaction of a period.
type netTx struct {
	Txid string `json:"txid"`
	Raw  string `json:"raw"`
}

// netRec is one period of a sovereign station's net ledger, kept in the
// state file of its payer half.
type netRec struct {
	Period uint64 `json:"period"`
	// Pos is the cumulative position A over B through the period: the
	// reconciled floor A owes B less the one B owes A.
	Pos int64 `json:"pos"`
	// PaidPos is the position paid through once this period is paid: Pos,
	// or the earlier paid position when the period's change is below
	// pricing.minimum_settlement_sat and is carried forward.
	PaidPos int64  `json:"paid_pos"`
	Payer   string `json:"payer"` // "a", "b" or "none"
	Self    bool   `json:"self,omitempty"`
	Sat     uint64 `json:"sat"`
	// Doc is the hash of the period's settle.NetPeriod, the payload's
	// summary_hash.
	Doc   string `json:"doc"`
	Root  string `json:"root"` // the paying half's reconciled usage root
	Due   string `json:"due"`  // when the period is owed if nothing of it is held
	State string `json:"state"`
	// Txid and Raw: the current transaction (this station's latest version,
	// or the peer's one the chain holds), or the one that settled.
	Txid string `json:"txid,omitempty"`
	Raw  string `json:"raw,omitempty"`
	// Vers: every net transaction of the period this station built, or
	// (payee) checked, oldest first; each is verified every step.
	Vers []netTx `json:"vers,omitempty"`
	// Coin (payer): the wallet coin every version spends, with its key ids.
	Coin *openRec `json:"coin,omitempty"`
	// Fee and Bumps (payer): the current version's fee, and how many times
	// it was raised for a replacement on the same coin.
	Fee   uint64 `json:"fee,omitempty"`
	Bumps int    `json:"bumps,omitempty"`
	// Out: this station's own current transaction was taken by its chain.
	Out bool `json:"out,omitempty"`
	// Acked: the peer acknowledged this station's own current transaction.
	Acked bool `json:"acked,omitempty"`
	// Unacked: this station's own net transaction was not acknowledged by
	// the resend bound; it is no longer sent, and the period is final once
	// settled on chain.
	Unacked bool `json:"unacked,omitempty"`
	// SeenAt: when the peer's net transaction was held here.
	SeenAt string `json:"seen_at,omitempty"`
}

// hasVer reports whether txid is one of the period's transactions.
func (r *netRec) hasVer(txid string) bool {
	for _, v := range r.Vers {
		if v.Txid == txid {
			return true
		}
	}
	return false
}

// ordered is the period's transactions with the current one first.
func (r *netRec) ordered() []netTx {
	out := make([]netTx, 0, len(r.Vers))
	for _, v := range r.Vers {
		if v.Txid == r.Txid {
			out = append(out, v)
		}
	}
	for _, v := range r.Vers {
		if v.Txid != r.Txid {
			out = append(out, v)
		}
	}
	return out
}

// addVer keeps a transaction of the period (once); false when the bound is
// reached.
func (r *netRec) addVer(txid, raw string) bool {
	if r.hasVer(txid) {
		return true
	}
	if len(r.Vers) >= maxNetVers {
		return false
	}
	r.Vers = append(r.Vers, netTx{Txid: txid, Raw: raw})
	return true
}

// netBase is the last period of the ledger that is final (nothing to pay,
// settled on chain and, for this station's own payment, acknowledged, or
// past the resend bound) together with every one before it; only later
// periods are kept.
type netBase struct {
	Period  uint64 `json:"period"`
	Pos     int64  `json:"pos"`
	PaidPos int64  `json:"paid_pos"`
}

// netClose is a sovereign close under way: the station's paying half closes
// once every period through Period (the one holding the close time) is
// recorded and paid. At is when Period was last set.
type netClose struct {
	At     string `json:"at"`
	Reason string `json:"reason"`
	Period uint64 `json:"period"`
}

// maxNetDone bounds the final periods kept for reports.
const maxNetDone = 64

// maxNetInbox bounds the NET_SETTLEMENT bodies a payee half holds unchecked.
const maxNetInbox = 64

// netInboxAhead is how far past the ledger's next period (plus
// lookahead_periods) a NET_SETTLEMENT may be: the peer records a period
// once both halves reconcile it, which may be a step or two before this
// station does.
const netInboxAhead = 2

// NetView is one period of a sovereign station's net ledger, for reports
// and tests.
type NetView struct {
	Period uint64
	Pos    int64
	Payer  string // "a", "b" or "none"
	Sat    uint64
	Doc    string
	State  string
	Txid   string
	Raw    []byte
	Acked  bool
	Vers   int
}

// netSettleLocked reports whether the station's contract settles by net
// settlement.
func (s *Station) netSettleLocked() bool { return s.c.NetSettle() }

// reconciledAt is period n's reconciled floor, summary hash and usage root.
func (s *Station) reconciledAt(n uint64) (floor uint64, hash, root [32]byte, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.netReconciled != nil {
		return s.netReconciled(n)
	}
	res := s.results[n]
	if res == nil {
		return 0, hash, root, false
	}
	f, err := s.rateLocked(res.Summary)
	if err != nil {
		return 0, hash, root, false
	}
	r, err := res.Summary.UsageRoot()
	if err != nil {
		return 0, hash, root, false
	}
	return f, res.Hash, r, true
}

// netClosePayerLocked ends a net-settle half on the payer's side: CLOSE, and
// nothing to settle on the channel (the net transactions settled it).
func (s *Station) netClosePayerLocked(reason string) error {
	if s.snap.NetClose == nil {
		return fmt.Errorf("%w: a net-settle half closes through Sovereign.Close, which pays every period first", ErrNotYet)
	}
	if b, err := (&channel.Close{Reason: reason}).Encode(); err == nil {
		_ = s.sendLocked(channel.TypeClose, b)
	}
	s.snap.Closed = true
	s.logLocked("close", "net-settle half closed (%s): the net transactions settled it, there is no leg to settle", reason)
	return nil
}

// onNetSettlementLocked keeps a NET_SETTLEMENT for the sovereign step to
// check (payee half). One far past the ledger's next period is refused.
func (s *Station) onNetSettlementLocked(body []byte) {
	if !s.netSettleLocked() {
		s.logLocked("lane_refused", "NET_SETTLEMENT on a channel that does not net-settle")
		return
	}
	m, err := channel.DecodeNetSettlement(body)
	if err != nil {
		_ = s.faultLocked("net settlement body")
		return
	}
	if limit := max(s.snap.NetNext, 1) + s.c.Settlement.LookaheadPeriods + netInboxAhead; m.Period > limit {
		s.logOnceLocked("net inbox ahead", "lane_refused", "net settlement for period %d: past period %d, the furthest this station takes now", m.Period, limit)
		return
	}
	if s.snap.NetInbox == nil {
		s.snap.NetInbox = map[uint64]string{}
	}
	if _, ok := s.snap.NetInbox[m.Period]; !ok && len(s.snap.NetInbox) >= maxNetInbox {
		s.logOnceLocked("net inbox full", "lane_refused", "net settlement for period %d: %d wait already", m.Period, maxNetInbox)
		return
	}
	s.snap.NetInbox[m.Period] = hex.EncodeToString(m.Tx)
}

// onNetAckLocked marks this station's own current net transaction
// acknowledged (payer half, which keeps the ledger). The ack must name
// that very transaction.
func (s *Station) onNetAckLocked(body []byte) {
	m, err := channel.DecodeNetAck(body)
	if err != nil {
		_ = s.faultLocked("net ack body")
		return
	}
	r := s.snap.Net[m.Period]
	if r == nil || !r.Self || r.Txid == "" || r.Acked {
		return
	}
	if r.Txid != m.Txid.String() {
		s.logOnceLocked(fmt.Sprintf("net ack %d", m.Period), "net_ack_refused", "period %d: the peer acknowledged %s, this station's net transaction is %s", m.Period, short(m.Txid.String()), short(r.Txid))
		return
	}
	r.Acked = true
	if r.State == netSent {
		r.State = netAcked
	}
	s.logLocked("net_acked", "period %d: the peer checked net transaction %s", m.Period, short(r.Txid))
	s.netPutLocked(r)
}

// onNetRefusedLocked takes the peer's NET_REFUSED for this station's own
// current net transaction (payer half): it is no longer acknowledged, and
// the next step puts it to this station's chain again and sends it again
// (a chain that refuses it too has it replaced). A NET_REFUSED for another
// transaction, or for a period not paid here, is ignored.
func (s *Station) onNetRefusedLocked(body []byte) {
	m, err := channel.DecodeNetRefused(body)
	if err != nil {
		_ = s.faultLocked("net refused body")
		return
	}
	r := s.snap.Net[m.Period]
	if r == nil || !r.Self || r.Txid == "" || r.Txid != m.Txid.String() {
		return
	}
	s.logOnceLocked(fmt.Sprintf("net refused by peer %d", m.Period), "net_peer_refused", "period %d: the peer does not hold net transaction %s (%s); it is put to the chain and sent again",
		m.Period, short(r.Txid), m.Reason)
	r.Acked = false
	if r.State == netAcked {
		r.State = netSent
	}
	if r.State != netSettled {
		r.Out = false
	}
	s.netPutLocked(r)
}

// evaluateNetLocked runs a net-settle payee half's gate from the input the
// sovereign step set: once a period has been overdue past the stale hold
// (NetLapse) the gate is evaluated with the overdue amount owed, and lapses
// with the contract's lapse_action; otherwise the control input is as fresh
// as the sovereign step found it (NetFresh; the acceptance time before any
// step) and nothing is owed.
func (s *Station) evaluateNetLocked() {
	now := s.now()
	if s.saveErr != nil {
		s.gate.Tick(now)
		return
	}
	fresh, err := canon.ParseTime(s.snap.NetFresh)
	if err != nil {
		fresh, _ = canon.ParseTime(s.snap.AcceptedAt)
	}
	if fresh.After(now) || s.snap.NetLapse {
		fresh = now
	}
	in := enforce.Inputs{}
	if s.snap.NetLapse {
		in.OwedSat = s.snap.NetOverdue
	}
	s.gate.ControlSeen(fresh)
	before := s.gate.Status()
	after := s.gate.Evaluate(now, in)
	if before.State != after.State || before.Action != after.Action {
		s.logLocked("gate", "%s/%s -> %s/%s (net overdue %d sat, control fresh at %s)", before.State, before.Action, after.State, after.Action,
			s.snap.NetOverdue, canon.FormatTime(fresh))
	}
}

func short(s string) string {
	if len(s) > 12 {
		return s[:12]
	}
	return s
}

// heldPhrases are a chain's answers, lower case, meaning it already holds a
// transaction (in its mempool or mined). The lab chain's answer crosses
// its loopback API as text, and an SV node's reject reasons are text.
var heldPhrases = []string{
	strings.ToLower(labchain.ErrKnown.Error()), "already known", "txn-already-known", "txn-already-in-mempool",
	"already in the mempool", "already in mempool", "already mined", "transaction already in block chain",
}

// conflictPhrases are a chain's answers, lower case, that say an input is
// already spent by another transaction.
var conflictPhrases = []string{
	strings.ToLower(labchain.ErrDoubleSpend.Error()), "txn-mempool-conflict", "txn-double-spend-detected", "double spend detected",
}

// refusedPhrases are a chain's other answers, lower case, that are a
// definite verdict against a transaction: an input the chain does not know
// (its funding never mined), or the network's refusal (realchain.ErrRefused;
// station cannot import realchain, which imports station).
var refusedPhrases = []string{
	strings.ToLower(labchain.ErrMissingInput.Error()), "the network refused the transaction",
}

// chainHolds reports whether a broadcast's outcome means the chain holds the
// transaction: taken now, or already known (in its mempool or mined).
func chainHolds(err error) bool {
	if err == nil || errors.Is(err, labchain.ErrKnown) {
		return true
	}
	return containsAny(strings.ToLower(err.Error()), heldPhrases)
}

// chainConflicts reports whether a broadcast's outcome says an input of the
// transaction is spent by another transaction.
func chainConflicts(err error) bool {
	if err == nil || chainHolds(err) {
		return false
	}
	return errors.Is(err, labchain.ErrDoubleSpend) || containsAny(strings.ToLower(err.Error()), conflictPhrases)
}

// chainRefuses reports whether a broadcast's outcome is a definite verdict
// against the transaction: a conflict, or the network's permanent refusal.
// A transport, header source or chain view error, or a pending verdict,
// is neither: it is retried with the state kept.
func chainRefuses(err error) bool {
	if err == nil || chainHolds(err) {
		return false
	}
	if chainConflicts(err) || errors.Is(err, labchain.ErrMissingInput) {
		return true
	}
	return containsAny(strings.ToLower(err.Error()), refusedPhrases)
}

func containsAny(s string, subs []string) bool {
	for _, x := range subs {
		if strings.Contains(s, x) {
			return true
		}
	}
	return false
}

// halves names the two half-channels of the link from side A's view.
type halves struct {
	selfA      bool
	aKey, bKey string
	aToB, bToA *Station
}

func (sv Sovereign) halves() halves {
	self, peer := sv.Pays.self.Compressed(), sv.Pays.peer.Compressed()
	h := halves{selfA: bytes.Compare(self, peer) < 0}
	if h.selfA {
		h.aKey, h.bKey, h.aToB, h.bToA = keys.PubKeyHex(sv.Pays.self), keys.PubKeyHex(sv.Pays.peer), sv.Pays, sv.Paid
	} else {
		h.aKey, h.bKey, h.aToB, h.bToA = keys.PubKeyHex(sv.Pays.peer), keys.PubKeyHex(sv.Pays.self), sv.Paid, sv.Pays
	}
	return h
}

// Step is the sovereign station's net settlement work (contract v4
// net-settle): it records each period both halves have reconciled, pays
// what this station owes, checks and acknowledges what the peer paid,
// verifies both on chain, feeds the payee half's gate its control input,
// and completes a close under way. Call it after the halves' own steps.
func (sv Sovereign) Step(ctx context.Context) error {
	if err := sv.Check(); err != nil {
		return err
	}
	if !sv.Pays.Contract().NetSettle() || !sv.Paid.Contract().NetSettle() {
		return fmt.Errorf("%w: both halves must have the net-settle discipline", ErrConfig)
	}
	sv.adoptClose()
	sv.noticeClose()
	sv.record()
	sv.pay(ctx)
	sv.receive(ctx)
	sv.confirm(ctx)
	sv.control()
	sv.closeIfPaid(ctx)
	return nil
}

// lastPeriod is the contract's last net period: the last whole period
// whose end is at or before expires_at. A partial period trailing it is
// never a net period.
func lastPeriod(c *contract.Contract) uint64 {
	n, ok := summary.PeriodOf(c, c.End())
	if !ok {
		return 0
	}
	if _, end, err := summary.PeriodBounds(c, n); err != nil || end.After(c.End()) {
		n--
	}
	return n
}

// record adds each period both halves have reconciled to the ledger. A
// period whose change in the position is below the contract's
// minimum_settlement_sat pays nothing and carries the change forward,
// except the contract's last period and the final period of a close, which
// pay everything still carried. The final period of a close is recorded
// only once the peer's close notice names it too, so both stations make it
// final or neither does.
func (sv Sovereign) record() {
	h := sv.halves()
	c := sv.Pays.Contract()
	minSat, last := c.Pricing.MinimumSettlementSat, lastPeriod(c)
	var notice uint64
	sv.Paid.mu.Lock()
	if n := sv.Paid.snap.NetCloseNotice; n != nil {
		notice = n.Period
	}
	sv.Paid.mu.Unlock()
	defer func() {
		sv.Pays.mu.Lock()
		sv.Pays.snap.NetNext, _, _ = sv.Pays.netNextLocked()
		sv.Pays.mu.Unlock()
	}()
	for {
		sv.Pays.mu.Lock()
		next, _, paidPos := sv.Pays.netNextLocked()
		cl := sv.Pays.snap.NetClose
		final := next >= last || (cl != nil && next >= cl.Period)
		past := next > last || (cl != nil && next > cl.Period)
		agreed := cl == nil || next != cl.Period || next >= last || notice == cl.Period
		if !past && !agreed {
			sv.Pays.logOnceLocked("net close agree", "net_close", "period %d is this close's final period: it is recorded once the peer's close notice names it too", next)
		}
		sv.Pays.mu.Unlock()
		if past || !agreed {
			return // past the contract's last period or the close's final one
		}
		owedAB, hashAB, rootAB, ok1 := h.aToB.reconciledAt(next)
		owedBA, hashBA, rootBA, ok2 := h.bToA.reconciledAt(next)
		if !ok1 || !ok2 {
			return
		}
		pos := int64(owedAB) - int64(owedBA) //nolint:gosec // both at most the money supply
		side, sat := settle.NetDue(paidPos, pos)
		rec := &netRec{Period: next, Pos: pos, PaidPos: pos, Sat: sat, State: netNone, Payer: "none"}
		carried := sat > 0 && sat < minSat && !final
		if carried {
			side, sat = settle.SideNone, 0
			rec.Sat, rec.PaidPos = 0, paidPos
		}
		doc := settle.NetPeriod{
			A: h.aKey, B: h.bKey, Period: next, NetSat: sat, Schema: settle.NetPeriodSchema, Payer: "none",
			AToB: settle.NetHalf{ChannelID: h.aToB.Channel().String(), OwedSat: owedAB, SummaryHash: hex.EncodeToString(hashAB[:]), UsageRoot: hex.EncodeToString(rootAB[:])},
			BToA: settle.NetHalf{ChannelID: h.bToA.Channel().String(), OwedSat: owedBA, SummaryHash: hex.EncodeToString(hashBA[:]), UsageRoot: hex.EncodeToString(rootBA[:])},
		}
		root := [32]byte{}
		switch side {
		case settle.SideA:
			doc.Payer, rec.Payer, root = "a", "a", rootAB
		case settle.SideB:
			doc.Payer, rec.Payer, root = "b", "b", rootBA
		}
		dh, err := doc.Hash()
		if err != nil {
			return
		}
		rec.Doc, rec.Root = hex.EncodeToString(dh[:]), hex.EncodeToString(root[:])
		rec.Self = (side == settle.SideA && h.selfA) || (side == settle.SideB && !h.selfA)
		switch {
		case side == settle.SideNone:
		case rec.Self:
			rec.State = netOwe
		default:
			rec.State = netAwait
		}
		_, end, err := summary.PeriodBounds(c, next)
		if err != nil {
			return
		}
		rec.Due = canon.FormatTime(end.Add(sv.Paid.cfg.Policy.Grace + enforce.TermsOf(sv.Paid.Contract()).CreditWindow()))
		sv.Pays.mu.Lock()
		sv.Pays.netPutLocked(rec)
		sv.Pays.forgetLocked("net close agree")
		who := map[string]string{"none": "nobody pays", "a": "A pays", "b": "B pays"}[rec.Payer]
		note := ""
		if carried {
			note = fmt.Sprintf(" (a change of %d sat, below the %d sat minimum, is carried forward)", pos-paidPos, minSat)
		}
		sv.Pays.logLocked("net_summary", "period %d: A owes B %d sat, B owes A %d sat (reconciled, cumulative); %s %d sat%s; summary %s",
			next, owedAB, owedBA, who, sat, note, short(rec.Doc))
		sv.Pays.finishLocked()
		sv.Pays.mu.Unlock()
	}
}

// netNextLocked is the next period to record, the position before it and
// the position paid through before it.
func (s *Station) netNextLocked() (next uint64, pos, paidPos int64) {
	var last uint64
	if b := s.snap.NetBase; b != nil {
		last, pos, paidPos = b.Period, b.Pos, b.PaidPos
	}
	for p, r := range s.snap.Net {
		if p > last {
			last, pos, paidPos = p, r.Pos, r.PaidPos
		}
	}
	return last + 1, pos, paidPos
}

// netFinal reports whether a ledger period needs nothing more: nothing to
// pay; settled on chain and, when this station paid it, acknowledged by
// the peer or past the resend bound (until then this station keeps
// sending it); or past the resend bound unsettled.
func netFinal(r *netRec) bool {
	return r.State == netNone || r.State == netUnsettled || (r.State == netSettled && (!r.Self || r.Acked || r.Unacked))
}

// netPutLocked stores rec and moves the base past every final period.
func (s *Station) netPutLocked(rec *netRec) {
	if s.snap.Net == nil {
		s.snap.Net = map[uint64]*netRec{}
	}
	s.snap.Net[rec.Period] = rec
	for {
		var base netBase
		if s.snap.NetBase != nil {
			base = *s.snap.NetBase
		}
		r := s.snap.Net[base.Period+1]
		if r == nil || !netFinal(r) {
			return
		}
		s.snap.NetBase = &netBase{Period: r.Period, Pos: r.Pos, PaidPos: r.PaidPos}
		delete(s.snap.Net, r.Period)
		r.Vers, r.Coin = nil, nil // nothing more is done with them
		s.snap.NetDone = append(s.snap.NetDone, r)
		if len(s.snap.NetDone) > maxNetDone {
			s.snap.NetDone = s.snap.NetDone[len(s.snap.NetDone)-maxNetDone:]
		}
	}
}

// netRecsLocked is the ledger in period order (copies).
func (s *Station) netRecsLocked() []netRec {
	out := make([]netRec, 0, len(s.snap.Net))
	for _, r := range s.snap.Net {
		out = append(out, *r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Period < out[j].Period })
	return out
}

// netRecAtLocked is period p's record: in the ledger, or among the recent
// final periods.
func (s *Station) netRecAtLocked(p uint64) *netRec {
	if r := s.snap.Net[p]; r != nil {
		return r
	}
	for i := len(s.snap.NetDone) - 1; i >= 0; i-- {
		if r := s.snap.NetDone[i]; r.Period == p {
			return r
		}
	}
	return nil
}

// netPayload is the PPF payload of period rec on the paying half st.
func netPayload(st *Station, rec netRec) (settle.Payload, error) {
	doc, err := hash32Hex(rec.Doc)
	if err != nil {
		return settle.Payload{}, err
	}
	root, err := hash32Hex(rec.Root)
	if err != nil {
		return settle.Payload{}, err
	}
	if rec.Period < 1 || rec.Period > uint64(settle.MaxSeq) {
		return settle.Payload{}, fmt.Errorf("%w: period %d has no payload seq", ErrPolicy, rec.Period)
	}
	return settle.Payload{ContractHash: st.hash, Seq: uint32(rec.Period), UsageRoot: root, SummaryHash: doc}, nil
}

func hash32Hex(s string) ([32]byte, error) {
	var h [32]byte
	b, err := canon.DecodeHex(s, 32)
	if err != nil {
		return h, err
	}
	copy(h[:], b)
	return h, nil
}

// pay builds, broadcasts and sends this station's net transactions, and
// sends again what the peer has not acknowledged, also after the paying
// half has closed, up to the resend bound.
func (sv Sovereign) pay(ctx context.Context) {
	s := sv.Pays
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.finishLocked()
	// Nothing leaves that is not on file: a restart that lost a version
	// would build another on a fresh coin.
	if err := s.durableLocked(); err != nil {
		s.logOnceLocked("net save", "error", "net payments wait: the state file cannot be saved (%v)", err)
		return
	}
	s.forgetLocked("net save")
	bound, hasBound := s.netResendBoundLocked()
	for _, rec := range s.netRecsLocked() {
		if !rec.Self || rec.State == netUnsettled || s.snap.Net[rec.Period] == nil {
			continue
		}
		if rec.Txid != "" && !rec.Acked && !rec.Unacked && hasBound && s.now().After(bound) {
			r := s.snap.Net[rec.Period]
			r.Unacked = true
			s.logLocked("net_unacked", "period %d: net transaction %s was not acknowledged by %s; it is final once settled, unacknowledged, and no longer sent",
				rec.Period, short(rec.Txid), canon.FormatTime(bound))
			s.netPutLocked(r)
			continue
		}
		switch {
		case rec.State == netOwe:
			if s.snap.Withhold {
				s.logOnceLocked("net withhold", "withhold", "net payment for period %d withheld (lab lapse injection)", rec.Period)
				continue
			}
			s.buildNetLocked(ctx, rec.Period)
		case rec.Txid != "":
			s.sendNetLocked(ctx, s.snap.Net[rec.Period])
		}
	}
}

// buildNetLocked builds the next version of this station's net transaction
// of period p: the first asks the wallet for a coin (net plus fees for
// every replacement on it) and keeps it on file as the period's Coin before
// anything spends it; every later version spends the same coin with the
// fee on file (a replacement on a fresh coin has the Coin cleared first).
// The version is put on file before it leaves: a restart sends this very
// transaction again (signing is deterministic) and never builds another.
func (s *Station) buildNetLocked(ctx context.Context, p uint64) {
	r := s.snap.Net[p]
	fee := s.cfg.Policy.SettleFeeSat
	if r.Coin == nil {
		if s.cfg.Wallet == nil {
			s.logOnceLocked("net wallet", "error", "net payment: no wallet")
			return
		}
		ins, change, err := s.cfg.Wallet.Inputs(ctx, r.Sat+fee*(1+netMaxBumps))
		if err != nil {
			s.logOnceLocked("net wallet", "error", "wallet: %v", err)
			return
		}
		r.Coin, r.Fee, r.Bumps = openRecOf(channel.OpenParams{Inputs: ins, ChangeLock: change}), fee, 0
		s.rememberLocked(r.Coin)
		s.logLocked("wallet_coin", "the wallet handed over a coin for the net payment of period %d (key id %q); every version of it spends this coin", p, coinKeyID(ins))
		if err := s.durableLocked(); err != nil {
			return
		}
	}
	if r.Fee == 0 {
		r.Fee = fee
	}
	coin, err := r.Coin.params()
	if err != nil {
		s.logOnceLocked("net coin", "error", "net coin on file: %v", err)
		return
	}
	payload, err := netPayload(s, *r)
	if err != nil {
		s.logOnceLocked("net build", "error", "net payload: %v", err)
		return
	}
	tx, err := settle.BuildNetTx(settle.NetParams{
		Payer: s.cfg.Deriver, Recipient: s.peer, Channel: s.ch, Period: p, Payload: payload,
		NetSat: r.Sat, FeeSat: r.Fee, Inputs: coin.Inputs, ChangeLock: coin.ChangeLock,
	})
	if err != nil {
		s.logOnceLocked("net build", "error", "net transaction of period %d (the coin is kept for the next attempt): %v", p, err)
		return
	}
	id, raw := tx.TxID().String(), hex.EncodeToString(tx.Bytes())
	if !r.addVer(id, raw) {
		s.logOnceLocked("net build", "error", "net transaction of period %d: %d versions already", p, maxNetVers)
		return
	}
	r.Txid, r.Raw, r.State, r.Out, r.Acked, r.Unacked = id, raw, netSent, false, false, false
	s.forgetLocked("net ")
	s.logLocked("net_paid", "period %d: net transaction %s (version %d, fee %d sat) pays %d sat to the peer's key %q", p, short(id), len(r.Vers), r.Fee, r.Sat, keys.NetKeyID(s.ch, p))
	if err := s.durableLocked(); err != nil {
		return
	}
	s.sendNetLocked(ctx, r)
}

// netResendBoundLocked is when this station stops sending its own
// unacknowledged net transactions and stops polling the chain for any
// period: the end of the contract's last period (or of the close's final
// period, if earlier) plus stale_windows plus one credit windows. ok is
// false when there is no such period.
func (s *Station) netResendBoundLocked() (time.Time, bool) {
	n := lastPeriod(s.c)
	if cl := s.snap.NetClose; cl != nil && cl.Period < n {
		n = cl.Period
	}
	if n == 0 {
		return time.Time{}, false
	}
	_, end, err := summary.PeriodBounds(s.c, n)
	if err != nil {
		return time.Time{}, false
	}
	terms := enforce.TermsOf(s.c)
	return end.Add(terms.StaleHold() + terms.CreditWindow()), true
}

// sendNetLocked broadcasts the station's own current net transaction until
// its chain takes it, and sends NET_SETTLEMENT until the peer acknowledges
// it or the resend bound passes. One the chain refuses for good is handled
// by netOwnRefusedLocked.
func (s *Station) sendNetLocked(ctx context.Context, r *netRec) {
	raw, err := hex.DecodeString(r.Raw)
	if err != nil {
		return
	}
	if !r.Out && r.State != netSettled {
		tx, err := transaction.NewTransactionFromBytes(raw)
		if err != nil {
			return
		}
		switch err := s.broadcastLocked(ctx, tx); {
		case chainHolds(err):
			r.Out = true
			s.forgetLocked("net broadcast " + r.Txid)
		case chainRefuses(err):
			s.netOwnRefusedLocked(ctx, r, err)
			return
		default:
			s.logOnceLocked("net broadcast "+r.Txid, "error", "broadcast net transaction %s (sent again next step): %v", short(r.Txid), err)
		}
	}
	if !r.Acked && !r.Unacked {
		if b, err := (&channel.NetSettlement{Period: r.Period, Tx: raw}).Encode(); err == nil {
			_ = s.sendLocked(channel.TypeNetSettlement, b)
		}
	}
}

// netOwnRefusedLocked handles this station's chain refusing its own current
// net transaction of period r for good (H1: at most one version mines).
//
// A conflict (an input spent by another transaction): when another version
// of the period is held by the chain, that one becomes current; when the
// chain says every version conflicts, the coin is spent by a transaction
// that is none of them, and the next step builds a replacement from a fresh
// wallet coin; otherwise (some version without a verdict, or refused for
// another reason) nothing is replaced: a version may still be the spender.
//
// Any other refusal: the next step builds a replacement on the same coin
// with the fee raised by settle_fee_sat (at most netMaxBumps times), which
// conflicts with every earlier version.
func (s *Station) netOwnRefusedLocked(ctx context.Context, r *netRec, why error) {
	reset := func() {
		r.State, r.Txid, r.Raw, r.Out, r.Acked, r.Unacked = netOwe, "", "", false, false, false
		s.forgetLocked("net ")
	}
	if chainConflicts(why) {
		all := true
		for _, v := range r.Vers {
			if v.Txid == r.Txid {
				continue
			}
			raw, err := hex.DecodeString(v.Raw)
			if err != nil {
				all = false
				continue
			}
			err = s.submitNetLocked(ctx, raw)
			if chainHolds(err) {
				s.logLocked("net_adopted", "period %d: the chain refuses net transaction %s (%v) and holds the earlier version %s: that one is current",
					r.Period, short(r.Txid), why, short(v.Txid))
				r.Txid, r.Raw, r.Out, r.Acked, r.Unacked, r.State = v.Txid, v.Raw, true, false, false, netSent
				_ = s.durableLocked()
				return
			}
			if !chainConflicts(err) {
				all = false
			}
		}
		if !all {
			s.logOnceLocked(fmt.Sprintf("net conflict %d", r.Period), "net_conflict", "period %d: the chain says net transaction %s conflicts (%v); another version of it may be the spender, so nothing is replaced",
				r.Period, short(r.Txid), why)
			return
		}
		s.logLocked("net_replaced", "period %d: the chain says every version of the net transaction conflicts (%v): the coin is spent elsewhere, and a replacement is built from a fresh wallet coin",
			r.Period, why)
		r.Coin, r.Fee, r.Bumps = nil, 0, 0
		reset()
		_ = s.durableLocked()
		return
	}
	if r.Bumps >= netMaxBumps {
		s.logOnceLocked(fmt.Sprintf("net bumps %d", r.Period), "net_conflict", "period %d: the chain refuses net transaction %s (%v); its fee was raised %d times already, so it is sent as it is",
			r.Period, short(r.Txid), why, r.Bumps)
		return
	}
	r.Bumps++
	r.Fee += s.cfg.Policy.SettleFeeSat
	s.logLocked("net_replaced", "period %d: the chain refuses net transaction %s (%v); a replacement on the same coin with a fee of %d sat is built",
		r.Period, short(r.Txid), why, r.Fee)
	reset()
	_ = s.durableLocked()
}

// submitNetLocked puts a net transaction in raw bytes to this station's
// chain (in the lab, mining as broadcastLocked does when it is taken now).
func (s *Station) submitNetLocked(ctx context.Context, raw []byte) error {
	if _, err := s.cfg.Chain.Submit(ctx, raw); err != nil {
		return err
	}
	if s.cfg.Policy.MineOnBroadcast {
		_, _ = s.cfg.Chain.Mine(ctx, int(max(s.c.Settlement.ConfirmationDepth, 1)))
	}
	return nil
}

// peerMsg is a message for the peer on this station's payee half's lane.
type peerMsg struct {
	typ  string
	body []byte
}

func netAckMsg(p uint64, txid string) (peerMsg, bool) {
	id, err := chainhash.NewHashFromHex(txid)
	if err != nil {
		return peerMsg{}, false
	}
	b, err := (&channel.NetAck{Period: p, Txid: *id}).Encode()
	return peerMsg{channel.TypeNetAck, b}, err == nil
}

func netRefusedMsg(p uint64, txid, reason string) (peerMsg, bool) {
	id, err := chainhash.NewHashFromHex(txid)
	if err != nil {
		return peerMsg{}, false
	}
	b, err := (&channel.NetRefused{Period: p, Txid: *id, Reason: reason}).Encode()
	return peerMsg{channel.TypeNetRefused, b}, err == nil
}

// tellPeer sends msgs on the payee half's lane.
func (sv Sovereign) tellPeer(msgs []peerMsg) {
	if len(msgs) == 0 {
		return
	}
	q := sv.Paid
	q.mu.Lock()
	defer q.mu.Unlock()
	defer q.finishLocked()
	for _, m := range msgs {
		_ = q.sendLocked(m.typ, m.body)
	}
}

// receive checks the net transactions the peer sent for the periods it
// pays. One that checks (shape, finality, fee rate) is kept with the
// period's transactions for good and put to this station's chain; one the
// chain holds makes the period seen, the ledger is saved, and only then is
// it acknowledged. One that does not check, or that the chain refuses, is
// answered NET_REFUSED (it stays kept, and is put to the chain again every
// step: it may still mine). One whose fee cannot be learned yet (a parent
// the chain does not serve now) stays in the inbox for the next step. A
// NET_SETTLEMENT for a period settled here with the same transaction, or
// for a seen period with the transaction held, is acknowledged again (the
// peer missed the first NET_ACK); one with another transaction for a
// settled period is refused.
func (sv Sovereign) receive(ctx context.Context) {
	sv.Pays.mu.Lock()
	recs := map[uint64]netRec{}
	for _, r := range sv.Pays.netRecsLocked() {
		recs[r.Period] = r
	}
	done := map[uint64]string{}
	for _, r := range sv.Pays.snap.NetDone {
		if !r.Self && r.Txid != "" && r.State == netSettled {
			done[r.Period] = r.Txid
		}
	}
	basePeriod := uint64(0)
	if b := sv.Pays.snap.NetBase; b != nil {
		basePeriod = b.Period
	}
	sv.Pays.mu.Unlock()

	type cand struct {
		period    uint64
		txid, raw string
	}
	type refusal struct {
		period    uint64
		txid, why string
	}
	var msgs []peerMsg
	var cands []cand
	var refusals []refusal
	q := sv.Paid
	q.mu.Lock()
	refuse := func(p uint64, txid, why string) { refusals = append(refusals, refusal{p, txid, why}) }
	ack := func(p uint64, txid string) {
		if m, ok := netAckMsg(p, txid); ok {
			msgs = append(msgs, m)
		}
	}
	for p, txHex := range q.snap.NetInbox {
		id := txidOfHex(txHex)
		rec, ok := recs[p]
		switch {
		case !ok && p > basePeriod:
			continue // not recorded here yet: kept
		case !ok:
			delete(q.snap.NetInbox, p)
			if paid := done[p]; paid != "" && id == paid {
				ack(p, id)
			} else if paid != "" && id != "" {
				refuse(p, id, fmt.Sprintf("period %d is paid by %s already", p, short(paid)))
			}
			continue
		case rec.Self || rec.State == netNone || rec.State == netUnsettled:
			delete(q.snap.NetInbox, p)
			continue
		case rec.State == netSettled:
			delete(q.snap.NetInbox, p)
			if id == rec.Txid {
				ack(p, id)
			} else if id != "" {
				refuse(p, id, fmt.Sprintf("period %d is paid by %s already", p, short(rec.Txid)))
			}
			continue
		case id != "" && rec.hasVer(id):
			delete(q.snap.NetInbox, p)
			if rec.State == netSeen && id == rec.Txid {
				ack(p, id) // held and on file already
			}
			continue // put to the chain again by confirm
		}
		why, retry := q.checkNetLocked(ctx, rec, txHex)
		if retry {
			q.logOnceLocked(fmt.Sprintf("net check %d", p), "error", "period %d: net transaction %s: %s (tried again next step)", p, short(id), why)
			continue // kept in the inbox
		}
		delete(q.snap.NetInbox, p)
		if why != "" {
			refuse(p, id, why)
			continue
		}
		cands = append(cands, cand{p, id, txHex})
	}
	q.finishLocked()
	q.mu.Unlock()

	// Every candidate on file, and the seen state with it, before any
	// acknowledgment leaves: a payee that crashed between the two would
	// otherwise have acknowledged a period it no longer knows was paid.
	s := sv.Pays
	s.mu.Lock()
	now := canon.FormatTime(s.now())
	for _, f := range refusals {
		s.logOnceLocked(fmt.Sprintf("net refused %d", f.period), "net_refused", "period %d: the peer's net transaction %s is refused: %s", f.period, short(f.txid), f.why)
		if m, ok := netRefusedMsg(f.period, f.txid, f.why); ok {
			msgs = append(msgs, m)
		}
	}
	for _, c := range cands {
		r := s.snap.Net[c.period]
		if r == nil || (r.State != netAwait && r.State != netSeen) {
			continue
		}
		if !r.addVer(c.txid, c.raw) {
			s.logOnceLocked(fmt.Sprintf("net refused %d", c.period), "net_refused", "period %d: the peer's net transaction %s is refused: %d kept already", c.period, short(c.txid), maxNetVers)
			if m, ok := netRefusedMsg(c.period, c.txid, "too many transactions for the period"); ok {
				msgs = append(msgs, m)
			}
			continue
		}
		if r.State == netSeen && c.txid != r.Txid {
			// Kept, not put to the chain while another one is held: that
			// would pay the period twice if the payer's coins differ.
			why := fmt.Sprintf("period %d is held as %s already", c.period, short(r.Txid))
			s.logOnceLocked(fmt.Sprintf("net refused %d", c.period), "net_refused", "period %d: the peer's net transaction %s is refused: %s (kept)", c.period, short(c.txid), why)
			if m, ok := netRefusedMsg(c.period, c.txid, why); ok {
				msgs = append(msgs, m)
			}
			continue
		}
		raw, _ := hex.DecodeString(c.raw)
		tx, err := transaction.NewTransactionFromBytes(raw)
		if err != nil {
			continue
		}
		// This side puts it to its own chain too: what the peer only sent
		// here would not settle anything.
		switch err := s.broadcastLocked(ctx, tx); {
		case chainHolds(err):
			if r.State == netAwait {
				r.State, r.Txid, r.Raw, r.SeenAt = netSeen, c.txid, c.raw, now
				s.logLocked("net_seen", "period %d: the peer's net transaction %s pays %d sat to this station's key %q", c.period, short(c.txid), r.Sat, keys.NetKeyID(sv.Paid.ch, c.period))
			}
			if m, ok := netAckMsg(c.period, c.txid); ok {
				msgs = append(msgs, m)
			}
		case chainRefuses(err):
			s.logOnceLocked(fmt.Sprintf("net refused %d", c.period), "net_refused", "period %d: this side's chain does not take the peer's net transaction %s: %v (kept, and put to the chain again)", c.period, short(c.txid), err)
			if m, ok := netRefusedMsg(c.period, c.txid, "this side's chain refuses it: "+err.Error()); ok {
				msgs = append(msgs, m)
			}
		default:
			s.logOnceLocked(fmt.Sprintf("net check %d", c.period), "error", "period %d: net transaction %s: %v (kept, put to the chain again next step)", c.period, short(c.txid), err)
		}
	}
	err := s.durableLocked()
	s.signalLocked()
	s.mu.Unlock()
	if err != nil {
		return // nothing acknowledged: the peer sends again
	}
	sv.tellPeer(msgs)
}

// txidOfHex is the txid of a transaction in hex, or "".
func txidOfHex(txHex string) string {
	raw, err := hex.DecodeString(txHex)
	if err != nil {
		return ""
	}
	tx, err := transaction.NewTransactionFromBytes(raw)
	if err != nil || !bytes.Equal(tx.Bytes(), raw) {
		return ""
	}
	return tx.TxID().String()
}

// checkNetLocked checks the peer's net transaction of period rec on this
// payee half (the half the peer pays on): settle.CheckNetTx with the fee
// floor Policy.NetMinFeePerKB, the fee read from each input's parent as
// this station's chain serves it. It returns why it was refused ("" when
// it checks) and whether that is no verdict (retry: a parent could not be
// fetched now). It puts nothing to the chain and acknowledges nothing.
func (s *Station) checkNetLocked(ctx context.Context, rec netRec, txHex string) (why string, retry bool) {
	raw, err := hex.DecodeString(txHex)
	if err != nil {
		return "not hex", false
	}
	tx, err := transaction.NewTransactionFromBytes(raw)
	if err != nil || !bytes.Equal(tx.Bytes(), raw) {
		return "not a transaction in canonical bytes", false
	}
	key, err := keys.PayeeNetKey(s.cfg.Deriver, s.peer, s.ch, rec.Period)
	if err != nil {
		return err.Error(), false
	}
	payload, err := netPayload(s, rec)
	if err != nil {
		return err.Error(), false
	}
	if err := settle.CheckNetTx(tx, key, rec.Sat, payload, 0); err != nil {
		return err.Error(), false
	}
	rate := s.cfg.Policy.NetMinFeePerKB
	if rate == 0 {
		return "", false
	}
	for i, in := range tx.Inputs {
		beef, err := s.cfg.Chain.AtomicBEEF(ctx, *in.SourceTXID)
		if err != nil {
			return fmt.Sprintf("parent of input %d: %v", i, err), true
		}
		parent, err := transaction.NewTransactionFromBEEF(beef)
		if err != nil || !parent.TxID().Equal(*in.SourceTXID) {
			return fmt.Sprintf("parent of input %d is not served", i), true
		}
		in.SourceTransaction = parent
	}
	if err := settle.CheckNetTx(tx, key, rec.Sat, payload, rate); err != nil {
		return err.Error(), false
	}
	return "", false
}

// verifyNetLocked SPV-verifies one net transaction to the contract's
// confirmation depth on this station's chain.
func (s *Station) verifyNetLocked(ctx context.Context, p uint64, txid string) (*settle.Proof, bool) {
	id, err := chainhash.NewHashFromHex(txid)
	if err != nil {
		return nil, false
	}
	beef, err := s.cfg.Chain.AtomicBEEF(ctx, *id)
	if err != nil {
		return nil, false // not served yet
	}
	proof, err := settle.VerifyAtomicBEEF(ctx, beef, id, s.cfg.Chain, uint32(s.c.Settlement.ConfirmationDepth))
	if err != nil {
		if !settle.Retryable(err) {
			s.logOnceLocked("net spv "+txid, "error", "period %d: net transaction %s does not verify yet (tried again next step): %v", p, short(txid), err)
		}
		return nil, false
	}
	s.forgetLocked("net spv " + txid)
	return proof, true
}

// confirm SPV-verifies to the contract's confirmation depth every net
// transaction kept for each period not yet final, every step, and settles a
// period with the first that verifies (for this station's own, that one
// becomes current, and is sent until acknowledged). Only a definite verdict
// of the chain changes anything else: this station's own current
// transaction refused is handled by netOwnRefusedLocked; for a period the
// peer pays, every kept transaction is put to the chain again, one held
// makes the period seen (and is acknowledged), and a seen period none of
// whose transactions is held any more goes back to awaiting: owed one
// credit window from then, and NET_REFUSED tells the peer. Past the resend
// bound a period not settled is final as unsettled and polled no more.
func (sv Sovereign) confirm(ctx context.Context) {
	s := sv.Pays
	s.mu.Lock()
	now := s.now()
	bound, hasBound := s.netResendBoundLocked()
	cw := enforce.TermsOf(s.c).CreditWindow()
	var msgs []peerMsg
	for _, rec := range s.netRecsLocked() {
		r := s.snap.Net[rec.Period]
		switch {
		case r == nil:
			continue // final since
		case r.State == netNone || r.State == netSettled || r.State == netUnsettled:
			continue
		case hasBound && now.After(bound):
			s.logLocked("net_unsettled", "period %d: not settled by %s (%s, %d transaction(s) kept); it is final but unsettled and no longer polled",
				r.Period, canon.FormatTime(bound), r.State, len(r.Vers))
			r.State = netUnsettled
			s.netPutLocked(r)
			continue
		}
		settled := false
		for _, v := range r.Vers {
			proof, ok := s.verifyNetLocked(ctx, r.Period, v.Txid)
			if !ok {
				continue
			}
			if r.Self && v.Txid != r.Txid {
				r.Acked, r.Unacked = false, false
			}
			r.State, r.Txid, r.Raw, r.Out, settled = netSettled, v.Txid, v.Raw, true, true
			s.logLocked("net_settled", "period %d: net transaction %s at height %d, %d confirmation(s), verified by SPV", r.Period, short(v.Txid), proof.BlockHeight, proof.Confirmations)
			s.netPutLocked(r)
			break
		}
		if settled {
			continue
		}
		if r.Self {
			if r.Out && r.Raw != "" {
				raw, _ := hex.DecodeString(r.Raw)
				if err := s.submitNetLocked(ctx, raw); chainRefuses(err) {
					s.netOwnRefusedLocked(ctx, r, err)
				}
			}
			continue
		}
		// The current one first; the others are put to the chain only
		// while none is held and the current one is refused for good:
		// pushing another next to one held would pay the period twice if
		// the payer's coins differ.
		held, sure := "", true
		for _, v := range r.ordered() {
			raw, _ := hex.DecodeString(v.Raw)
			err := s.submitNetLocked(ctx, raw)
			if chainHolds(err) {
				held = v.Txid
				break
			}
			if !chainRefuses(err) {
				sure = false
				if r.State == netSeen && v.Txid == r.Txid {
					break
				}
			}
		}
		switch {
		case held != "" && (r.State == netAwait || held != r.Txid):
			for _, v := range r.Vers {
				if v.Txid == held {
					r.Txid, r.Raw = v.Txid, v.Raw
				}
			}
			r.State, r.SeenAt = netSeen, canon.FormatTime(now)
			s.logLocked("net_seen", "period %d: the peer's net transaction %s is held by the chain", r.Period, short(held))
			if m, ok := netAckMsg(r.Period, held); ok {
				msgs = append(msgs, m)
			}
		case held == "" && sure && r.State == netSeen && len(r.Vers) > 0:
			due := now.Add(cw)
			if at, err := canon.ParseTime(r.Due); err == nil && at.After(due) {
				due = at
			}
			r.State, r.SeenAt, r.Due = netAwait, "", canon.FormatTime(due)
			s.logLocked("net_conflict", "period %d: the chain holds none of the peer's net transactions any more; awaiting payment again, owed from %s (the transactions are kept and put to the chain again)",
				r.Period, r.Due)
			if m, ok := netRefusedMsg(r.Period, r.Txid, "this side's chain no longer holds it"); ok {
				msgs = append(msgs, m)
			}
		}
	}
	err := s.durableLocked()
	s.signalLocked()
	s.mu.Unlock()
	if err == nil {
		sv.tellPeer(msgs)
	}
}

// control sets the payee half's gate input. The control input is fresh no
// later than the end plus grace of the oldest closed period the peer pays
// (or not yet recorded) that is not yet settled on chain. A period the
// peer pays is owed once its due time passes with no transaction held
// (awaiting: nothing received, or refused); one with a transaction held
// and not yet mined to depth (seen) is only stale, never owed. Past the
// stale hold from the first owed moment the gate lapses on the owed amount.
func (sv Sovereign) control() {
	now := sv.Paid.now()
	c := sv.Paid.Contract()
	grace := sv.Paid.cfg.Policy.Grace
	terms := enforce.TermsOf(c)
	hold := terms.StaleHold()
	last := lastPeriod(c)
	sv.Pays.mu.Lock()
	base := uint64(0)
	if b := sv.Pays.snap.NetBase; b != nil {
		base = b.Period
	}
	recs := map[uint64]netRec{}
	for _, r := range sv.Pays.netRecsLocked() {
		recs[r.Period] = r
	}
	next, _, _ := sv.Pays.netNextLocked()
	sv.Pays.mu.Unlock()
	fresh, overdue := now, uint64(0)
	var since time.Time
	capped := false
	for m := base + 1; m <= last; m++ {
		_, end, err := summary.PeriodBounds(c, m)
		if err != nil || now.Before(end.Add(grace)) {
			break
		}
		r, ok := recs[m]
		if ok && r.State != netAwait && r.State != netSeen {
			continue
		}
		if !capped {
			fresh, capped = end.Add(grace), true
		}
		if !ok || r.State != netAwait {
			continue // not recorded yet, or held and not yet mined: stale only
		}
		at, err := canon.ParseTime(r.Due)
		if err != nil {
			continue
		}
		if now.After(at) {
			overdue += r.Sat
			if since.IsZero() || at.Before(since) {
				since = at
			}
		}
	}
	q := sv.Paid
	q.mu.Lock()
	defer q.mu.Unlock()
	defer q.finishLocked()
	q.snap.NetFresh, q.snap.NetOverdue, q.snap.NetNext = canon.FormatTime(fresh), overdue, next
	q.snap.NetLapse = overdue > 0 && now.After(since.Add(hold))
	if !q.snap.Closed && q.snap.Status == StatusAccepted {
		q.evaluateNetLocked()
		q.boardLocked()
	}
}

// Ledger is the sovereign station's net ledger in period order: the
// recent final periods (at most 64 are kept) and every period not yet
// final.
func (sv Sovereign) Ledger() []NetView {
	sv.Pays.mu.Lock()
	defer sv.Pays.mu.Unlock()
	var out []NetView
	recs := make([]netRec, 0, len(sv.Pays.snap.NetDone))
	for _, r := range sv.Pays.snap.NetDone {
		recs = append(recs, *r)
	}
	for _, r := range append(recs, sv.Pays.netRecsLocked()...) {
		raw, _ := hex.DecodeString(r.Raw)
		out = append(out, NetView{Period: r.Period, Pos: r.Pos, Payer: r.Payer, Sat: r.Sat, Doc: r.Doc, State: r.State, Txid: r.Txid, Raw: raw, Acked: r.Acked, Vers: len(r.Vers)})
	}
	return out
}

// NetThrough is the last period that is final together with every one
// before it, and the net position A over B there.
func (sv Sovereign) NetThrough() (uint64, int64) {
	sv.Pays.mu.Lock()
	defer sv.Pays.mu.Unlock()
	if b := sv.Pays.snap.NetBase; b != nil {
		return b.Period, b.Pos
	}
	return 0, 0
}

// SideA reports whether this station is side A of the link.
func (sv Sovereign) SideA() bool { return sv.halves().selfA }

// Close ends this station's paying half (its peer ends the other). Under
// net-settle the close is a process. A close notice the peer sent already
// is adopted first (adoptClose); otherwise the final period is the one
// holding the close time (at most the contract's last period). The station
// sends the peer a close notice naming its final period (CLOSE with
// final_period) at every step until its paying half closes, and the peer
// adopts it, so both stations compute the same document for every period
// through it; the final period is recorded only once both notices name it.
// Once every period through it is reconciled on both halves, recorded and
// paid (the final one pays whatever change is still carried below the
// minimum), the paying half closes. Until then the halves stay open and
// later Steps carry the close on (Closing reports it). A closed paying half
// still sends its net transactions until the peer acknowledges each (up to
// the resend bound).
func (sv Sovereign) Close(ctx context.Context, reason string) error {
	if err := sv.Check(); err != nil {
		return err
	}
	if !sv.Pays.Contract().NetSettle() {
		return sv.Pays.Close(ctx, reason)
	}
	sv.adoptClose()
	s := sv.Pays
	s.mu.Lock()
	if s.snap.Closed || s.snap.Status != StatusAccepted {
		st := s.snap.Status
		s.mu.Unlock()
		return fmt.Errorf("%w: channel is %s", ErrNotYet, st)
	}
	if s.snap.NetClose == nil {
		now := s.now()
		n, _ := summary.PeriodOf(s.c, now) // 0 before effective_from
		next, _, _ := s.netNextLocked()
		n = min(max(n, next), lastPeriod(s.c))
		s.snap.NetClose = &netClose{At: canon.FormatTime(now), Reason: reason, Period: n}
		s.logLocked("net_close", "closing (%s): the half closes once every period through %d is recorded and paid", reason, n)
	}
	s.finishLocked()
	s.mu.Unlock()
	return sv.Step(ctx)
}

// closeFitsLocked reports whether period p can become the final period of
// a close on this station: within the contract, and not recorded yet, or
// the last period recorded with a document that being final would not
// change (it carried no change below the minimum).
func (s *Station) closeFitsLocked(p uint64) bool {
	if p == 0 || p > lastPeriod(s.c) {
		return false
	}
	next, pos, paidPos := s.netNextLocked()
	switch {
	case p >= next:
		return true
	case p+1 != next:
		return false
	}
	return pos == paidPos
}

// closeMovableLocked reports whether this station's final period p can
// give way to a later one: not recorded yet, or recorded with a document
// that a period that is not final has too (its change is zero or at least
// the minimum, or it is the contract's last period).
func (s *Station) closeMovableLocked(p uint64) bool {
	next, _, _ := s.netNextLocked()
	if p >= next {
		return true
	}
	if p+1 != next {
		return false
	}
	r := s.netRecAtLocked(p)
	if r == nil {
		return false
	}
	return p == lastPeriod(s.c) || r.Sat == 0 || r.Sat >= s.c.Pricing.MinimumSettlementSat
}

// adoptClose settles the final period of a close with the peer's close
// notice (kept by the payee half), so both stations make the same period
// final. The earlier final period wins while both stations can honor it:
// a notice earlier than this station's own final period is adopted if it
// fits here (closeFitsLocked). A later notice is adopted only once this
// station's own notice has had a credit window to reach the peer and the
// peer still names the later one (it cannot honor the earlier), and only
// if this station's own final period can give way (closeMovableLocked).
// With no close of its own, the station adopts the notice's period, or,
// when that one no longer fits here, the next period it has not recorded,
// which the peer then adopts as the later one.
func (sv Sovereign) adoptClose() {
	q := sv.Paid
	q.mu.Lock()
	var n netClose
	if q.snap.NetCloseNotice != nil {
		n = *q.snap.NetCloseNotice
	}
	q.mu.Unlock()
	if n.Period == 0 {
		return
	}
	s := sv.Pays
	s.mu.Lock()
	defer s.mu.Unlock()
	cl := s.snap.NetClose
	if s.snap.Closed || (cl != nil && cl.Period == n.Period) {
		return
	}
	now := s.now()
	last := lastPeriod(s.c)
	switch {
	case n.Period > last:
		s.logOnceLocked("net close notice", "net_close_refused", "the peer's close notice names period %d, past the contract's last period %d", n.Period, last)
		return
	case cl == nil:
		p := n.Period
		if !s.closeFitsLocked(p) {
			next, _, _ := s.netNextLocked()
			p = max(next, p)
			if p > last {
				s.logOnceLocked("net close notice", "net_close_refused", "the peer's close notice names period %d, recorded here already, and no later period is left", n.Period)
				return
			}
		}
		s.snap.NetClose = &netClose{At: canon.FormatTime(now), Reason: n.Reason, Period: p}
		s.logLocked("net_close", "the peer closes (%s, final period %d): this half closes once every period through %d is recorded and paid", n.Reason, n.Period, p)
	case n.Period < cl.Period:
		if !s.closeFitsLocked(n.Period) {
			s.logOnceLocked("net close notice", "net_close", "the peer's close names period %d, before this station's %d, which is recorded here already: both close through %d", n.Period, cl.Period, cl.Period)
			return
		}
		s.logLocked("net_close", "the peer's close names period %d, before this station's %d: both close through %d", n.Period, cl.Period, n.Period)
		cl.Period, cl.At = n.Period, canon.FormatTime(now)
	default:
		at, err := canon.ParseTime(cl.At)
		if err == nil && !now.After(at.Add(enforce.TermsOf(s.c).CreditWindow())) {
			return // the peer may not have this station's notice yet
		}
		if !s.closeMovableLocked(cl.Period) {
			s.logOnceLocked("net close notice", "net_close_refused", "the peer's close names period %d, after this station's %d, which is recorded here as final already", n.Period, cl.Period)
			return
		}
		s.logLocked("net_close", "the peer's close names period %d, after this station's %d, and the peer cannot honor the earlier one: both close through %d", n.Period, cl.Period, n.Period)
		cl.Period, cl.At = n.Period, canon.FormatTime(now)
	}
	s.finishLocked()
}

// noticeClose keeps the close going on the lane; either message may be
// lost. While a close is under way and the peer's own CLOSE has not closed
// the payee half, it sends the close notice (CLOSE naming the final period)
// at every step: the peer records the final period only once this
// station's notice names it. Once the paying half has closed it sends its
// CLOSE too, at every step until the peer's CLOSE arrives, and after that
// once for each close notice the peer sends again (the peer has not had
// it yet). Nothing is sent past the resend bound.
func (sv Sovereign) noticeClose() {
	q := sv.Paid
	q.mu.Lock()
	peerDone, heard := q.snap.Closed, q.netCloseHeard
	q.mu.Unlock()
	s := sv.Pays
	s.mu.Lock()
	defer s.mu.Unlock()
	cl := s.snap.NetClose
	if cl == nil || cl.Period == 0 {
		return
	}
	if bound, ok := s.netResendBoundLocked(); ok && s.now().After(bound) {
		return
	}
	if !peerDone {
		if b, err := (&channel.Close{Reason: cl.Reason, FinalPeriod: cl.Period}).Encode(); err == nil {
			_ = s.sendLocked(channel.TypeClose, b)
		}
	}
	answer := heard != s.netCloseAnswered
	s.netCloseAnswered = heard
	if s.snap.Closed && (!peerDone || answer) {
		if b, err := (&channel.Close{Reason: cl.Reason}).Encode(); err == nil {
			_ = s.sendLocked(channel.TypeClose, b)
		}
	}
}

// onCloseNoticeLocked keeps the peer's close notice (payee half) for the
// sovereign step to adopt.
func (s *Station) onCloseNoticeLocked(cl *channel.Close) {
	if !s.netSettleLocked() {
		s.logLocked("lane_refused", "a close notice on a channel that does not net-settle")
		return
	}
	s.netCloseHeard++
	if n := s.snap.NetCloseNotice; n != nil && n.Period == cl.FinalPeriod {
		return // sent again every step
	}
	s.snap.NetCloseNotice = &netClose{At: canon.FormatTime(s.now()), Reason: cl.Reason, Period: cl.FinalPeriod}
	s.logLocked("close_requested", "payer closes (%s) through period %d", cl.Reason, cl.FinalPeriod)
}

// Closing reports whether a sovereign close is under way and not yet
// done, and its final period.
func (sv Sovereign) Closing() (bool, uint64) {
	sv.Pays.mu.Lock()
	defer sv.Pays.mu.Unlock()
	if cl := sv.Pays.snap.NetClose; cl != nil && !sv.Pays.snap.Closed {
		return true, cl.Period
	}
	return false, 0
}

// closeIfPaid closes the paying half once a close under way has every
// period through its final one recorded and paid (built and sent).
func (sv Sovereign) closeIfPaid(ctx context.Context) {
	s := sv.Pays
	s.mu.Lock()
	cl := s.snap.NetClose
	if cl == nil || s.snap.Closed {
		s.mu.Unlock()
		return
	}
	next, _, _ := s.netNextLocked()
	pending := next <= cl.Period
	for _, r := range s.snap.Net {
		if r.State == netOwe {
			pending = true
		}
	}
	reason := cl.Reason
	s.mu.Unlock()
	if pending {
		return
	}
	_ = s.Close(ctx, reason)
}
