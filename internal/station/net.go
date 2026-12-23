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
// (NET_SETTLEMENT); the net payee checks it (settle.CheckNetTx), puts it to
// its own chain, acknowledges it (NET_ACK) and then SPV-verifies it to the
// contract's confirmation depth. A change below minimum_settlement_sat is
// carried forward to a later period, and always paid in the contract's last
// period and in the final period of a close.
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
// The net payee's gate reads the net transactions as its control input. A
// period counts as paid only once the net payee has SPV-verified its net
// transaction to the contract's confirmation depth. Until then the control
// input is no fresher than the period's end plus the close grace, so it
// goes stale one credit window later; a stale control input is held
// enforcement.stale_windows credit windows, then throttled, never dropped.
// Mining is not a payment deadline: a period whose transaction this
// station's chain accepted but has not mined to depth is only stale. A
// period is owed only when no accepted transaction exists for it past its
// due time (its end plus grace plus one credit window): nothing received,
// or received and refused. Once a period has been owed for the
// stale_windows hold, the gate evaluates the owed amount and lapses with
// the contract's lapse_action (throttle or drop) like any lapse.
//
// The chain's answers: only a definite verdict on the transaction (a
// conflict, a permanent refusal) changes a period. A transport, header
// source or chain view error is retried at the next step with the state
// kept: the payee keeps the transaction and submits and verifies it again
// on its own every step until it settles. A net payer whose own
// transaction is refused builds a replacement from a fresh wallet coin
// (same period, amount and key id, new txid).
//
// Delivery: the net payer sends a period's NET_SETTLEMENT at every step
// until the net payee acknowledges that very transaction (NET_ACK names its
// txid), even after its own copy is on chain, and at most until the
// contract's last period (or the close's final period) ended stale_windows
// plus one credit windows ago: past that the period is final but
// unacknowledged. The net payee acknowledges only a transaction its own
// chain holds (taken now, or already known), and only once the period's
// seen state is on file.

// The states of a net ledger period.
const (
	netNone    = "none"    // nothing to pay
	netOwe     = "owe"     // this station pays; not yet built
	netSent    = "sent"    // built and sent to the peer; not yet acknowledged
	netAcked   = "acked"   // the peer acknowledged it
	netAwait   = "await"   // the peer pays; nothing checked yet
	netSeen    = "seen"    // the peer's transaction checked, held by the chain, on file and acknowledged
	netSettled = "settled" // on chain to the contract's confirmation depth (paid)
)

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
	Due   string `json:"due"`  // the period's end plus grace plus a credit window
	State string `json:"state"`
	Txid  string `json:"txid,omitempty"`
	Raw   string `json:"raw,omitempty"`
	// Out: this station's own net transaction was taken by its chain.
	Out bool `json:"out,omitempty"`
	// Acked: the peer acknowledged this station's own net transaction.
	Acked bool `json:"acked,omitempty"`
	// Unacked: this station's own net transaction was not acknowledged by
	// the resend bound (netResendBound); it is no longer sent, and the
	// period is final once settled on chain.
	Unacked bool `json:"unacked,omitempty"`
	// SeenAt: when the peer's net transaction was checked here.
	SeenAt string `json:"seen_at,omitempty"`
}

// netBase is the last period of the ledger that is final (nothing to pay,
// or settled on chain and, for this station's own payment, acknowledged)
// together with every one before it; only later periods are kept.
type netBase struct {
	Period  uint64 `json:"period"`
	Pos     int64  `json:"pos"`
	PaidPos int64  `json:"paid_pos"`
}

// netClose is a sovereign close under way: the station's paying half closes
// once every period through Period (the one holding the close time) is
// recorded and paid.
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
}

// netSettleLocked reports whether the station's contract settles by net
// settlement.
func (s *Station) netSettleLocked() bool { return s.c.NetSettle() }

// reconciledAt is period n's reconciled floor, summary hash and usage root.
func (s *Station) reconciledAt(n uint64) (floor uint64, hash, root [32]byte, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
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
		s.logLocked("lane_refused", "net settlement for period %d: past period %d, the furthest this station takes now", m.Period, limit)
		return
	}
	if s.snap.NetInbox == nil {
		s.snap.NetInbox = map[uint64]string{}
	}
	if _, ok := s.snap.NetInbox[m.Period]; !ok && len(s.snap.NetInbox) >= maxNetInbox {
		s.logLocked("lane_refused", "net settlement for period %d: %d wait already", m.Period, maxNetInbox)
		return
	}
	s.snap.NetInbox[m.Period] = hex.EncodeToString(m.Tx)
}

// onNetAckLocked marks this station's own net transaction acknowledged
// (payer half, which keeps the ledger). The ack must name that very
// transaction.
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
		s.logLocked("net_ack_refused", "period %d: the peer acknowledged %s, this station's net transaction is %s", m.Period, short(m.Txid.String()), short(r.Txid))
		return
	}
	r.Acked = true
	if r.State == netSent {
		r.State = netAcked
	}
	s.logLocked("net_acked", "period %d: the peer checked net transaction %s", m.Period, short(r.Txid))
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

// refusedPhrases are a chain's answers, lower case, that are a definite
// verdict against a transaction: an input already spent by another (a
// conflict), or the network's refusal (realchain.ErrRefused; station
// cannot import realchain, which imports station).
var refusedPhrases = []string{
	strings.ToLower(labchain.ErrDoubleSpend.Error()), strings.ToLower(labchain.ErrMissingInput.Error()), "the network refused the transaction",
	"txn-mempool-conflict", "txn-double-spend-detected", "double spend detected",
}

// chainHolds reports whether a broadcast's outcome means the chain holds the
// transaction: taken now, or already known (in its mempool or mined).
func chainHolds(err error) bool {
	if err == nil || errors.Is(err, labchain.ErrKnown) {
		return true
	}
	return containsAny(strings.ToLower(err.Error()), heldPhrases)
}

// chainRefuses reports whether a broadcast's outcome is a definite verdict
// against the transaction: a conflict, or the network's permanent refusal.
// A transport, header source or chain view error, or a pending verdict,
// is neither: it is retried with the state kept.
func chainRefuses(err error) bool {
	if err == nil || chainHolds(err) {
		return false
	}
	if errors.Is(err, labchain.ErrDoubleSpend) || errors.Is(err, labchain.ErrMissingInput) {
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
// pay everything still carried.
func (sv Sovereign) record() {
	h := sv.halves()
	c := sv.Pays.Contract()
	minSat, last := c.Pricing.MinimumSettlementSat, lastPeriod(c)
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
		sv.Pays.mu.Unlock()
		if past {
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
// pay, or settled on chain and, when this station paid it, acknowledged by
// the peer or past the resend bound (until then this station keeps
// sending it).
func netFinal(r *netRec) bool {
	return r.State == netNone || (r.State == netSettled && (!r.Self || r.Acked || r.Unacked))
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
	bound, hasBound := s.netResendBoundLocked()
	for _, rec := range s.netRecsLocked() {
		if rec.Self && rec.Txid != "" && !rec.Acked && !rec.Unacked && hasBound && s.now().After(bound) {
			r := s.snap.Net[rec.Period]
			r.Unacked = true
			s.logLocked("net_unacked", "period %d: net transaction %s was not acknowledged by %s; it is final but unacknowledged and no longer sent",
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
			s.buildNetLocked(ctx, rec)
		case rec.Self && rec.Txid != "":
			s.sendNetLocked(ctx, s.snap.Net[rec.Period])
		}
	}
}

// buildNetLocked asks the wallet for the coin of period rec (kept on file
// as WalletCoin until the transaction is), builds and signs the net
// transaction, puts it on file, then broadcasts and sends it.
func (s *Station) buildNetLocked(ctx context.Context, rec netRec) {
	fee := s.cfg.Policy.SettleFeeSat
	if s.snap.WalletCoin == nil {
		if s.cfg.Wallet == nil {
			s.logOnceLocked("net wallet", "error", "net payment: no wallet")
			return
		}
		ins, change, err := s.cfg.Wallet.Inputs(ctx, rec.Sat+fee)
		if err != nil {
			s.logOnceLocked("net wallet", "error", "wallet: %v", err)
			return
		}
		s.snap.WalletCoin = openRecOf(channel.OpenParams{Inputs: ins, ChangeLock: change})
		s.logLocked("wallet_coin", "the wallet handed over a coin for the net payment of period %d (key id %q)", rec.Period, coinKeyID(ins))
	}
	if err := s.durableLocked(); err != nil {
		return
	}
	coin, err := s.snap.WalletCoin.params()
	if err != nil {
		s.logOnceLocked("net coin", "error", "wallet coin on file: %v", err)
		return
	}
	payload, err := netPayload(s, rec)
	if err != nil {
		s.logOnceLocked("net build", "error", "net payload: %v", err)
		return
	}
	tx, err := settle.BuildNetTx(settle.NetParams{
		Payer: s.cfg.Deriver, Recipient: s.peer, Channel: s.ch, Period: rec.Period, Payload: payload,
		NetSat: rec.Sat, FeeSat: fee, Inputs: coin.Inputs, ChangeLock: coin.ChangeLock,
	})
	if err != nil {
		s.logOnceLocked("net build", "error", "net transaction of period %d (the wallet's coin is kept for the next attempt): %v", rec.Period, err)
		return
	}
	r := s.snap.Net[rec.Period]
	r.Raw, r.Txid, r.State = hex.EncodeToString(tx.Bytes()), tx.TxID().String(), netSent
	s.snap.WalletCoin = nil
	s.forgetLocked("net ")
	s.logLocked("net_paid", "period %d: net transaction %s pays %d sat to the peer's key %q", rec.Period, short(r.Txid), rec.Sat, keys.NetKeyID(s.ch, rec.Period))
	// On file before it leaves: a restart sends this transaction again and
	// never builds a second one for the period.
	if err := s.durableLocked(); err != nil {
		return
	}
	s.sendNetLocked(ctx, r)
}

// netResendBoundLocked is when this station stops sending its own
// unacknowledged net transactions: the end of the contract's last period
// (or of the close's final period, if earlier) plus stale_windows plus one
// credit windows. ok is false when there is no such period.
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

// sendNetLocked broadcasts the station's own net transaction until its
// chain takes it, and sends NET_SETTLEMENT until the peer acknowledges it
// or the resend bound passes. A transaction the chain refuses for good is
// replaced (netReplaceLocked).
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
		case chainRefuses(err):
			s.netReplaceLocked(r, err)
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

// netReplaceLocked gives up this station's own net transaction of period r
// that the chain refused for good (its coin spent elsewhere, or its funding
// never mined): the period is owed again, and the next step builds a
// replacement from a fresh wallet coin, the same amount to the same key id
// with a new txid, on file before it leaves.
func (s *Station) netReplaceLocked(r *netRec, why error) {
	s.logLocked("net_replaced", "period %d: the chain refuses net transaction %s (%v); a replacement is built from a fresh wallet coin",
		r.Period, short(r.Txid), why)
	r.State, r.Txid, r.Raw, r.Out, r.Acked = netOwe, "", "", false, false
	s.forgetLocked("net ")
	_ = s.durableLocked()
}

// receive checks the net transactions the peer sent for the periods it
// pays and puts each to this station's chain. A transaction the chain
// holds is recorded as seen, the ledger is saved, and only then is it
// acknowledged. One the chain gives no verdict on yet (a transport or
// chain view error) is kept and tried again at the next step; one that
// does not check or that the chain refuses is dropped. A NET_SETTLEMENT
// for a period already seen or final here with the same transaction is
// acknowledged again (the peer missed the first NET_ACK); one with
// another transaction is refused.
func (sv Sovereign) receive(ctx context.Context) {
	sv.Pays.mu.Lock()
	recs := map[uint64]netRec{}
	for _, r := range sv.Pays.netRecsLocked() {
		recs[r.Period] = r
	}
	done := map[uint64]string{}
	for _, r := range sv.Pays.snap.NetDone {
		if !r.Self && r.Txid != "" {
			done[r.Period] = r.Txid
		}
	}
	basePeriod := uint64(0)
	if b := sv.Pays.snap.NetBase; b != nil {
		basePeriod = b.Period
	}
	sv.Pays.mu.Unlock()

	type checked struct {
		period    uint64
		txid, raw string
		why       string
		again     bool // acknowledged before: acknowledge again
		other     bool // another transaction for a period paid already
	}
	var out []checked
	q := sv.Paid
	q.mu.Lock()
	for p, txHex := range q.snap.NetInbox {
		rec, ok := recs[p]
		if !ok {
			if p <= basePeriod {
				delete(q.snap.NetInbox, p) // already final here
				if id := txidOfHex(txHex); id != "" && id == done[p] {
					out = append(out, checked{period: p, txid: id, again: true})
				}
			}
			continue // not reconciled here yet: kept
		}
		switch rec.State {
		case netAwait:
		case netSeen, netSettled:
			delete(q.snap.NetInbox, p)
			switch id := txidOfHex(txHex); {
			case rec.Self || rec.Txid == "":
			case id == rec.Txid:
				out = append(out, checked{period: p, txid: rec.Txid, again: true})
			default:
				out = append(out, checked{period: p, txid: id, why: fmt.Sprintf("period %d is paid by %s already", p, short(rec.Txid)), other: true})
			}
			continue
		default:
			delete(q.snap.NetInbox, p)
			continue
		}
		why, txid, retry := q.checkNetLocked(ctx, rec, txHex)
		if retry {
			q.logOnceLocked(fmt.Sprintf("net check %d", p), "error", "period %d: net transaction %s: %s (tried again next step)", p, short(txid), why)
			continue // kept in the inbox
		}
		delete(q.snap.NetInbox, p)
		out = append(out, checked{period: p, txid: txid, raw: txHex, why: why})
	}
	q.finishLocked()
	q.mu.Unlock()
	if len(out) == 0 {
		return
	}

	// The seen state on file before any acknowledgment leaves: a payee
	// that crashed between the two would otherwise have acknowledged a
	// period it no longer knows was paid, and the payer stops sending it.
	type ack struct {
		period uint64
		txid   string
	}
	var acks []ack
	sv.Pays.mu.Lock()
	now := canon.FormatTime(sv.Pays.now())
	for _, o := range out {
		if o.again {
			acks = append(acks, ack{o.period, o.txid})
			continue
		}
		if o.other {
			sv.Pays.logLocked("net_refused", "period %d: the peer's net transaction %s is refused: %s", o.period, short(o.txid), o.why)
			continue
		}
		r := sv.Pays.snap.Net[o.period]
		if r == nil || r.State != netAwait {
			continue
		}
		if o.why != "" {
			sv.Pays.logLocked("net_refused", "period %d: the peer's net transaction is refused: %s", o.period, o.why)
			continue
		}
		r.State, r.Txid, r.Raw, r.SeenAt = netSeen, o.txid, o.raw, now
		sv.Pays.logLocked("net_seen", "period %d: the peer's net transaction %s pays %d sat to this station's key %q", o.period, short(o.txid), r.Sat, keys.NetKeyID(sv.Paid.ch, o.period))
		acks = append(acks, ack{o.period, o.txid})
	}
	err := sv.Pays.durableLocked()
	sv.Pays.signalLocked()
	sv.Pays.mu.Unlock()
	if err != nil || len(acks) == 0 {
		return // nothing acknowledged: the peer sends again
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	defer q.finishLocked()
	for _, a := range acks {
		id, err := chainhash.NewHashFromHex(a.txid)
		if err != nil {
			continue
		}
		if b, err := (&channel.NetAck{Period: a.period, Txid: *id}).Encode(); err == nil {
			_ = q.sendLocked(channel.TypeNetAck, b)
		}
	}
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
// payee half (the half the peer pays on) and puts it to the chain. It
// returns why it was refused ("" when it checks and the chain holds it),
// its txid, and whether the refusal is no verdict (retry: the chain could
// not be asked; the transaction is tried again). It acknowledges nothing
// (receive does, once the seen state is on file).
func (s *Station) checkNetLocked(ctx context.Context, rec netRec, txHex string) (why, txid string, retry bool) {
	raw, err := hex.DecodeString(txHex)
	if err != nil {
		return "not hex", "", false
	}
	tx, err := transaction.NewTransactionFromBytes(raw)
	if err != nil || !bytes.Equal(tx.Bytes(), raw) {
		return "not a transaction in canonical bytes", "", false
	}
	txid = tx.TxID().String()
	key, err := keys.PayeeNetKey(s.cfg.Deriver, s.peer, s.ch, rec.Period)
	if err != nil {
		return err.Error(), txid, false
	}
	payload, err := netPayload(s, rec)
	if err != nil {
		return err.Error(), txid, false
	}
	if err := settle.CheckNetTx(tx, key, rec.Sat, payload); err != nil {
		return err.Error(), txid, false
	}
	// This side puts it to its own chain too: what the peer only sent here
	// would not settle anything. A transaction the chain does not hold is
	// not acknowledged; one the chain gave no verdict on is tried again.
	if err := s.broadcastLocked(ctx, tx); !chainHolds(err) {
		return fmt.Sprintf("this side's chain does not take it: %v", err), txid, !chainRefuses(err)
	}
	return "", txid, false
}

// confirm submits again and SPV-verifies to the contract's confirmation
// depth each net transaction this station sent or checked, every step
// until it settles. Only a definite verdict of the chain against the
// transaction changes a period: the peer's seen transaction refused (a
// conflict) returns its period to awaiting, and this station's own is
// replaced (netReplaceLocked). Any other failure, an SPV failure from a
// header source or chain view included, keeps the state and is tried
// again at the next step.
func (sv Sovereign) confirm(ctx context.Context) {
	s := sv.Pays
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.finishLocked()
	depth := uint32(s.c.Settlement.ConfirmationDepth)
	for _, rec := range s.netRecsLocked() {
		switch {
		case rec.State == netSeen:
		case rec.Self && (rec.State == netSent || rec.State == netAcked) && rec.Out:
		default:
			continue
		}
		id, err := chainhash.NewHashFromHex(rec.Txid)
		if err != nil {
			continue
		}
		r := s.snap.Net[rec.Period]
		if raw, derr := hex.DecodeString(rec.Raw); derr == nil {
			if _, serr := s.cfg.Chain.Submit(ctx, raw); chainRefuses(serr) {
				if rec.Self {
					s.netReplaceLocked(r, serr)
					continue
				}
				s.logLocked("net_conflict", "period %d: the peer's net transaction %s is refused by the chain: %v; awaiting payment again", rec.Period, short(rec.Txid), serr)
				r.State, r.Txid, r.Raw, r.SeenAt = netAwait, "", "", ""
				continue
			}
		}
		beef, err := s.cfg.Chain.AtomicBEEF(ctx, *id)
		if err != nil {
			continue // not served yet
		}
		p, err := settle.VerifyAtomicBEEF(ctx, beef, id, s.cfg.Chain, depth)
		if err != nil {
			if !settle.Retryable(err) {
				s.logOnceLocked("net spv "+rec.Txid, "error", "period %d: net transaction %s does not verify yet (tried again next step): %v", rec.Period, short(rec.Txid), err)
			}
			continue
		}
		r.State, r.Out = netSettled, true
		s.forgetLocked("net spv " + rec.Txid)
		s.logLocked("net_settled", "period %d: net transaction %s at height %d, %d confirmation(s), verified by SPV", rec.Period, short(rec.Txid), p.BlockHeight, p.Confirmations)
		s.netPutLocked(r)
	}
}

// control sets the payee half's gate input. The control input is fresh no
// later than the end plus grace of the oldest closed period the peer pays
// (or not yet recorded) that is not yet settled on chain. A period the
// peer pays is owed once its due time passes with no transaction this
// station's chain accepted (awaiting: nothing received, or refused); one
// whose transaction was accepted and is not yet mined to depth (seen) is
// only stale, never owed. Past the stale hold from the first owed moment
// the gate lapses on the owed amount.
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
			continue // not recorded yet, or accepted and not yet mined: stale only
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
		out = append(out, NetView{Period: r.Period, Pos: r.Pos, Payer: r.Payer, Sat: r.Sat, Doc: r.Doc, State: r.State, Txid: r.Txid, Raw: raw, Acked: r.Acked})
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
// net-settle the close is a process: the final period is the one holding
// the close time (at most the contract's last period); the station sends
// the peer a close notice naming it (CLOSE with final_period) at every
// step until its paying half closes, and the peer adopts it, so both
// stations compute the same document for every period through it. Once
// every period through it is reconciled on both halves, recorded and paid
// (the final one pays whatever change is still carried below the minimum),
// the paying half closes. Until then the halves stay open and later Steps
// carry the close on (Closing reports it). A closed paying half still
// sends its net transactions until the peer acknowledges each (up to the
// resend bound).
func (sv Sovereign) Close(ctx context.Context, reason string) error {
	if err := sv.Check(); err != nil {
		return err
	}
	if !sv.Pays.Contract().NetSettle() {
		return sv.Pays.Close(ctx, reason)
	}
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
		n = min(n, lastPeriod(s.c))
		s.snap.NetClose = &netClose{At: canon.FormatTime(now), Reason: reason, Period: n}
		s.logLocked("net_close", "closing (%s): the half closes once every period through %d is recorded and paid", reason, n)
	}
	s.finishLocked()
	s.mu.Unlock()
	return sv.Step(ctx)
}

// adoptClose adopts the peer's close notice (kept by the payee half): the
// notice's final period becomes this station's, so both stations make the
// same period final. It is adopted when no later period than it is
// recorded here and its document would not change by being final (the
// last recorded period may be it only if that carried nothing), and it is
// within the contract. When both stations close at once, each takes the
// later of the two final periods, while its own is not recorded yet.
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
	next, pos, paidPos := s.netNextLocked()
	open := func(p uint64) bool { return p >= next || (p+1 == next && pos == paidPos) }
	switch {
	case n.Period > lastPeriod(s.c) || !open(n.Period):
		s.logOnceLocked("net close notice", "net_close_refused", "the peer's close notice names period %d: past the contract's last period %d or already recorded here (next %d)",
			n.Period, lastPeriod(s.c), next)
		return
	case cl == nil:
		s.snap.NetClose = &netClose{At: canon.FormatTime(s.now()), Reason: n.Reason, Period: n.Period}
		s.logLocked("net_close", "the peer closes (%s): this half closes once every period through %d is recorded and paid", n.Reason, n.Period)
	case n.Period > cl.Period && open(cl.Period):
		s.logLocked("net_close", "the peer's close names period %d, after this station's %d: both close through %d", n.Period, cl.Period, n.Period)
		cl.Period = n.Period
	default:
		return // this station's own final period is the later one: the peer adopts it
	}
	s.finishLocked()
}

// noticeClose sends the close notice (CLOSE naming the final period) on
// the paying half's lane at every step while a close is under way.
func (sv Sovereign) noticeClose() {
	s := sv.Pays
	s.mu.Lock()
	defer s.mu.Unlock()
	cl := s.snap.NetClose
	if cl == nil || cl.Period == 0 || s.snap.Closed {
		return
	}
	if b, err := (&channel.Close{Reason: cl.Reason, FinalPeriod: cl.Period}).Encode(); err == nil {
		_ = s.sendLocked(channel.TypeClose, b)
	}
}

// onCloseNoticeLocked keeps the peer's close notice (payee half) for the
// sovereign step to adopt.
func (s *Station) onCloseNoticeLocked(cl *channel.Close) {
	if !s.netSettleLocked() {
		s.logLocked("lane_refused", "a close notice on a channel that does not net-settle")
		return
	}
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
