package station

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/canon"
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
// contract's confirmation depth.
//
// Why the half-channels are not funded: a payee keeps every commitment it
// accepted, and each stays spendable for as long as the funding output is
// unspent. Commitments for the gross amounts next to net payments made
// outside the channel would let a payee take from the deposit what the net
// transactions already paid. Net-settle is therefore the bounded-window
// discipline DESIGN describes for it ("Genuinely bidirectional value,
// trusted counterparty | net-settle (fewer TXs, bounded window both
// ways)"): the exposure is the credit window plus the stale hold.
//
// The net payee's gate reads the net transactions as its control input: a
// period's net transaction not seen by the period's end plus the close
// grace plus one credit window is a stale control input, held
// enforcement.stale_windows credit windows, then throttled, never dropped
// or escalated for staleness alone.

// The states of a net ledger period.
const (
	netNone    = "none"    // nothing to pay
	netOwe     = "owe"     // this station pays; not yet built
	netSent    = "sent"    // built and sent to the peer; not yet acknowledged
	netAcked   = "acked"   // the peer acknowledged it
	netAwait   = "await"   // the peer pays; nothing checked yet
	netSeen    = "seen"    // the peer's transaction checked here and acknowledged
	netSettled = "settled" // on chain to the contract's confirmation depth
)

// netRec is one period of a sovereign station's net ledger, kept in the
// state file of its payer half.
type netRec struct {
	Period uint64 `json:"period"`
	// Pos is the cumulative position A over B through the period: the
	// reconciled floor A owes B less the one B owes A.
	Pos   int64  `json:"pos"`
	Payer string `json:"payer"` // "a", "b" or "none"
	Sat   uint64 `json:"sat"`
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
}

// netBase is the last period of the ledger that is final (nothing to pay,
// or settled on chain) together with every one before it; only later
// periods are kept.
type netBase struct {
	Period uint64 `json:"period"`
	Pos    int64  `json:"pos"`
}

// maxNetDone bounds the final periods kept for reports.
const maxNetDone = 64

// maxNetInbox bounds the NET_SETTLEMENT bodies a payee half holds unchecked.
const maxNetInbox = 64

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
	if b, err := (&channel.Close{Reason: reason}).Encode(); err == nil {
		_ = s.sendLocked(channel.TypeClose, b)
	}
	s.snap.Closed = true
	s.logLocked("close", "net-settle half closed (%s): the net transactions settled it, there is no leg to settle", reason)
	return nil
}

// onNetSettlementLocked keeps a NET_SETTLEMENT for the sovereign step to
// check (payee half).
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
// (payer half, which keeps the ledger).
func (s *Station) onNetAckLocked(body []byte) {
	m, err := channel.DecodeNetAck(body)
	if err != nil {
		_ = s.faultLocked("net ack body")
		return
	}
	if r := s.snap.Net[m.Period]; r != nil && r.State == netSent && r.Txid == m.Txid.String() {
		r.State = netAcked
		s.logLocked("net_acked", "period %d: the peer checked net transaction %s", m.Period, short(r.Txid))
	}
}

// evaluateNetLocked runs a net-settle payee half's gate: owed is the net
// overdue from the peer, and the control input is as fresh as the sovereign
// step last found it (NetFresh; the acceptance time before any step).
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
	if fresh.After(now) {
		fresh = now
	}
	s.gate.ControlSeen(fresh)
	before := s.gate.Status()
	after := s.gate.Evaluate(now, enforce.Inputs{OwedSat: s.snap.NetOverdue})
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
// verifies both on chain, and feeds the payee half's gate its control
// input. Call it after the halves' own steps.
func (sv Sovereign) Step(ctx context.Context) error {
	if err := sv.Check(); err != nil {
		return err
	}
	if !sv.Pays.Contract().NetSettle() || !sv.Paid.Contract().NetSettle() {
		return fmt.Errorf("%w: both halves must have the net-settle discipline", ErrConfig)
	}
	sv.record()
	sv.pay(ctx)
	sv.receive(ctx)
	sv.confirm(ctx)
	sv.control()
	return nil
}

// record adds each period both halves have reconciled to the ledger.
func (sv Sovereign) record() {
	h := sv.halves()
	for {
		sv.Pays.mu.Lock()
		next, prev := sv.Pays.netNextLocked()
		sv.Pays.mu.Unlock()
		owedAB, hashAB, rootAB, ok1 := h.aToB.reconciledAt(next)
		owedBA, hashBA, rootBA, ok2 := h.bToA.reconciledAt(next)
		if !ok1 || !ok2 {
			return
		}
		pos := int64(owedAB) - int64(owedBA) //nolint:gosec // both at most the money supply
		side, sat := settle.NetDue(prev, pos)
		doc := settle.NetPeriod{
			A: h.aKey, B: h.bKey, Period: next, NetSat: sat, Schema: settle.NetPeriodSchema, Payer: "none",
			AToB: settle.NetHalf{ChannelID: h.aToB.Channel().String(), OwedSat: owedAB, SummaryHash: hex.EncodeToString(hashAB[:]), UsageRoot: hex.EncodeToString(rootAB[:])},
			BToA: settle.NetHalf{ChannelID: h.bToA.Channel().String(), OwedSat: owedBA, SummaryHash: hex.EncodeToString(hashBA[:]), UsageRoot: hex.EncodeToString(rootBA[:])},
		}
		rec := &netRec{Period: next, Pos: pos, Sat: sat, State: netNone, Payer: "none"}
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
		selfPays := (side == settle.SideA && h.selfA) || (side == settle.SideB && !h.selfA)
		switch {
		case side == settle.SideNone:
		case selfPays:
			rec.State = netOwe
		default:
			rec.State = netAwait
		}
		_, end, err := summary.PeriodBounds(sv.Pays.Contract(), next)
		if err != nil {
			return
		}
		rec.Due = canon.FormatTime(end.Add(sv.Paid.cfg.Policy.Grace + enforce.TermsOf(sv.Paid.Contract()).CreditWindow()))
		sv.Pays.mu.Lock()
		sv.Pays.netPutLocked(rec)
		who := map[string]string{"none": "nobody pays", "a": "A pays", "b": "B pays"}[rec.Payer]
		sv.Pays.logLocked("net_summary", "period %d: A owes B %d sat, B owes A %d sat (reconciled, cumulative); %s %d sat; summary %s",
			next, owedAB, owedBA, who, sat, short(rec.Doc))
		sv.Pays.finishLocked()
		sv.Pays.mu.Unlock()
	}
}

// netNextLocked is the next period to record and the position before it.
func (s *Station) netNextLocked() (uint64, int64) {
	var last uint64
	var pos int64
	if b := s.snap.NetBase; b != nil {
		last, pos = b.Period, b.Pos
	}
	for p, r := range s.snap.Net {
		if p > last {
			last, pos = p, r.Pos
		}
	}
	return last + 1, pos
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
		if r == nil || (r.State != netNone && r.State != netSettled) {
			return
		}
		s.snap.NetBase = &netBase{Period: r.Period, Pos: r.Pos}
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
// sends again what the peer has not acknowledged.
func (sv Sovereign) pay(ctx context.Context) {
	s := sv.Pays
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.finishLocked()
	if s.snap.Closed {
		return
	}
	for _, rec := range s.netRecsLocked() {
		switch rec.State {
		case netOwe:
			if s.snap.Withhold {
				s.logOnceLocked("net withhold", "withhold", "net payment for period %d withheld (lab lapse injection)", rec.Period)
				continue
			}
			s.buildNetLocked(ctx, rec)
		case netSent:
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

// sendNetLocked broadcasts the station's own net transaction until its
// chain takes it, and sends NET_SETTLEMENT until the peer acknowledges it.
func (s *Station) sendNetLocked(ctx context.Context, r *netRec) {
	raw, err := hex.DecodeString(r.Raw)
	if err != nil {
		return
	}
	if !r.Out {
		tx, err := transaction.NewTransactionFromBytes(raw)
		if err != nil {
			return
		}
		if err := s.broadcastLocked(ctx, tx); err != nil && !strings.Contains(err.Error(), labchain.ErrKnown.Error()) {
			s.logOnceLocked("net broadcast "+r.Txid, "error", "broadcast net transaction %s (sent again next step): %v", short(r.Txid), err)
		} else {
			r.Out = true
		}
	}
	if b, err := (&channel.NetSettlement{Period: r.Period, Tx: raw}).Encode(); err == nil {
		_ = s.sendLocked(channel.TypeNetSettlement, b)
	}
}

// receive checks the net transactions the peer sent for the periods it
// pays, puts each to this station's chain and acknowledges it.
func (sv Sovereign) receive(ctx context.Context) {
	sv.Pays.mu.Lock()
	recs := map[uint64]netRec{}
	for _, r := range sv.Pays.netRecsLocked() {
		recs[r.Period] = r
	}
	sv.Pays.mu.Unlock()

	q := sv.Paid
	type seen struct {
		period    uint64
		txid, raw string
		why       string
	}
	var out []seen
	basePeriod := sv.netBasePeriod()
	q.mu.Lock()
	for p, txHex := range q.snap.NetInbox {
		rec, ok := recs[p]
		if !ok {
			if p <= basePeriod {
				delete(q.snap.NetInbox, p) // already final here
			}
			continue // not reconciled here yet: kept
		}
		delete(q.snap.NetInbox, p)
		if rec.State != netAwait {
			continue
		}
		why, txid := q.checkNetLocked(ctx, rec, txHex)
		out = append(out, seen{period: p, txid: txid, raw: txHex, why: why})
	}
	q.finishLocked()
	q.mu.Unlock()

	sv.Pays.mu.Lock()
	defer sv.Pays.mu.Unlock()
	defer sv.Pays.finishLocked()
	for _, o := range out {
		r := sv.Pays.snap.Net[o.period]
		if r == nil || r.State != netAwait {
			continue
		}
		if o.why != "" {
			sv.Pays.logLocked("net_refused", "period %d: the peer's net transaction is refused: %s", o.period, o.why)
			continue
		}
		r.State, r.Txid, r.Raw = netSeen, o.txid, o.raw
		sv.Pays.logLocked("net_seen", "period %d: the peer's net transaction %s pays %d sat to this station's key %q", o.period, short(o.txid), r.Sat, keys.NetKeyID(sv.Paid.ch, o.period))
	}
}

func (sv Sovereign) netBasePeriod() uint64 {
	sv.Pays.mu.Lock()
	defer sv.Pays.mu.Unlock()
	if b := sv.Pays.snap.NetBase; b != nil {
		return b.Period
	}
	return 0
}

// checkNetLocked checks the peer's net transaction of period rec on this
// payee half (the half the peer pays on), puts it to the chain and
// acknowledges it. It returns why it was refused ("" when it checks) and
// its txid.
func (s *Station) checkNetLocked(ctx context.Context, rec netRec, txHex string) (why, txid string) {
	raw, err := hex.DecodeString(txHex)
	if err != nil {
		return "not hex", ""
	}
	tx, err := transaction.NewTransactionFromBytes(raw)
	if err != nil || !bytes.Equal(tx.Bytes(), raw) {
		return "not a transaction", ""
	}
	txid = tx.TxID().String()
	key, err := keys.PayeeNetKey(s.cfg.Deriver, s.peer, s.ch, rec.Period)
	if err != nil {
		return err.Error(), txid
	}
	payload, err := netPayload(s, rec)
	if err != nil {
		return err.Error(), txid
	}
	if err := settle.CheckNetTx(tx, key, rec.Sat, payload); err != nil {
		return err.Error(), txid
	}
	// This side puts it to its own chain too: what the peer only sent here
	// would not settle anything.
	if err := s.broadcastLocked(ctx, tx); err != nil && !strings.Contains(err.Error(), labchain.ErrKnown.Error()) {
		s.logLocked("net_broadcast", "period %d: net transaction %s not taken by this side's chain yet: %v", rec.Period, short(txid), err)
	}
	if b, err := (&channel.NetAck{Period: rec.Period, Txid: *tx.TxID()}).Encode(); err == nil {
		_ = s.sendLocked(channel.TypeNetAck, b)
	}
	return "", txid
}

// confirm SPV-verifies to the contract's confirmation depth each net
// transaction this station sent or checked.
func (sv Sovereign) confirm(ctx context.Context) {
	s := sv.Pays
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.finishLocked()
	depth := uint32(s.c.Settlement.ConfirmationDepth)
	for _, rec := range s.netRecsLocked() {
		if rec.State != netSent && rec.State != netAcked && rec.State != netSeen {
			continue
		}
		if rec.State != netSeen && !rec.Out {
			continue
		}
		id, err := chainhash.NewHashFromHex(rec.Txid)
		if err != nil {
			continue
		}
		beef, err := s.cfg.Chain.AtomicBEEF(ctx, *id)
		if err != nil {
			continue // not served yet
		}
		p, err := settle.VerifyAtomicBEEF(ctx, beef, id, s.cfg.Chain, depth)
		switch {
		case err != nil && settle.Retryable(err):
			continue
		case err != nil:
			s.logOnceLocked("net spv "+rec.Txid, "error", "period %d: net transaction %s does not verify: %v", rec.Period, short(rec.Txid), err)
			if rec.State == netSeen {
				r := s.snap.Net[rec.Period]
				r.State, r.Txid, r.Raw = netAwait, "", ""
			}
			continue
		}
		r := s.snap.Net[rec.Period]
		r.State = netSettled
		s.logLocked("net_settled", "period %d: net transaction %s at height %d, %d confirmation(s), verified by SPV", rec.Period, short(rec.Txid), p.BlockHeight, p.Confirmations)
		s.netPutLocked(r)
	}
}

// control sets the payee half's gate input: the net overdue from the peer,
// and the time its control input was last fresh, which is never later than
// the end plus grace of the oldest closed period the peer has not yet been
// seen to settle.
func (sv Sovereign) control() {
	now := sv.Paid.now()
	c := sv.Paid.Contract()
	grace := sv.Paid.cfg.Policy.Grace
	sv.Pays.mu.Lock()
	base := uint64(0)
	if b := sv.Pays.snap.NetBase; b != nil {
		base = b.Period
	}
	recs := map[uint64]netRec{}
	for _, r := range sv.Pays.netRecsLocked() {
		recs[r.Period] = r
	}
	sv.Pays.mu.Unlock()
	fresh, overdue := now, uint64(0)
	capped := false
	for m := base + 1; ; m++ {
		_, end, err := summary.PeriodBounds(c, m)
		if err != nil || now.Before(end.Add(grace)) || !end.Before(c.End().Add(time.Second)) {
			break
		}
		r, ok := recs[m]
		if ok && r.State != netAwait {
			continue
		}
		if !capped {
			fresh, capped = end.Add(grace), true
		}
		if ok {
			if due, err := canon.ParseTime(r.Due); err == nil && now.After(due) {
				overdue += r.Sat
			}
		}
	}
	q := sv.Paid
	q.mu.Lock()
	defer q.mu.Unlock()
	defer q.finishLocked()
	q.snap.NetFresh, q.snap.NetOverdue = canon.FormatTime(fresh), overdue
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
		out = append(out, NetView{Period: r.Period, Pos: r.Pos, Payer: r.Payer, Sat: r.Sat, Doc: r.Doc, State: r.State, Txid: r.Txid, Raw: raw})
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

// Close ends this station's paying half (its peer ends the other). Net
// settlement of the closed periods should be final first (NetThrough):
// a closed half handles no more net messages.
func (sv Sovereign) Close(ctx context.Context, reason string) error {
	if err := sv.Check(); err != nil {
		return err
	}
	return sv.Pays.Close(ctx, reason)
}
