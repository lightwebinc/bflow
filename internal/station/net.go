package station

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"sort"
	"strconv"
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

// Net settlement (contract v4 discipline net-settle; docs/protocol.md "Net
// settlement (sovereign)").
//
// The two half-channels of a sovereign link exchange signed METER_SUMMARY
// messages and reconcile every period as in prepay. They are not funded and
// carry no commitments: every period, once both halves have reconciled it,
// both stations build the same settle.NetPeriod document from their
// byte-identical reconciled summaries, and the net payer pays the change in
// the net position since the period before in one net transaction from its
// own wallet, to the net payee's "<channel_id> net <period>" key on the net
// payer's own half-channel: output 0 is the commitment token, whose MCH
// payload commits to the document. A change below minimum_settlement_sat is carried forward to a
// later period; in the final period (the contract's last, or a close's)
// such a change is written off by both: nothing is paid for it.
//
// Why the half-channels are not funded: a payee keeps every commitment it
// accepted, and each stays spendable for as long as the funding output is
// unspent. Commitments for the gross amounts next to net payments made
// outside the channel would let a payee take from the deposit what the net
// transactions already paid.
//
// Proof only. A period is paid on the net payee only when it holds the net
// payer's transaction with a Merkle proof that checks against its own block
// headers (settle.MinedProof) and the transaction has the period's shape
// (settle.CheckNetTx). Nothing else moves the payee toward paid: it never
// judges an unmined transaction and never asks a broadcaster about one. The
// lane messages are hints.
//
// The net payer: nothing leaves that is not on file. Each try of a period
// spends one wallet coin (Coin, kept on file before anything spends it), so
// at most one version of a try mines. A replacement, with the fee raised
// by settle_fee_sat (at most netMaxBumps times), is built only when the
// payer's own chain refuses the current version for a reason other than a
// conflict; on a conflict the payer adopts another version of the try its
// chain holds, and otherwise leaves the try pending.
//
// Re-pay. A try none of whose versions mined settle_blocks blocks of the
// payer's own headers after its tip when the try was first put out (a
// transaction held and never mined) is followed by the next try: the same
// document and amount from a fresh coin, output 0 to the peer's key of that
// try (keys.NetTryKeyID), at most keys.MaxNetTries tries a period. Every
// try stays out and any that mines pays the period. Once the period is
// final the other tries are watched (NetLate): one that mines late is sent
// to the peer, which credits its output 0 to this station (NET_ACK
// credit_sat). Credit lowers this station's next payments: output 0 pays
// net_sat less the credit told, at least 1 sat (Used); the payee checks
// against its own credit, which is never less. Once its own chain shows one mined
// (with a proof that checks against the payer's own headers) the payer
// sends NET_SETTLEMENT with the Atomic BEEF carrying the proof, oldest
// period first, at most netSendsPerStep a step, each period with backoff,
// until the payee acknowledges it (NET_ACK) or the resend bound. A mined
// period is final for the payer once buried netBury blocks, acknowledged
// or not; one it could not get mined by the resend bound is final
// "unsettled".
//
// The net payee's deadline is counted in blocks of its own headers. For
// period p it records h_p, its header tip at the first step at or after
// the period's end at which its own meters have read the period (NetTips;
// control). A period not paid by tip h_p+settle_blocks
// is stale (the gate throttles), and by h_p+settle_blocks*(1+stale_windows)
// it lapses (lapse_action, the gate evaluated with the period owed). A tip
// that does not move (the payee's own header source down or stalled) makes
// nothing late. A paid period's proof is checked again every step until it
// is buried netBury blocks, then it is final; a proof whose block left the
// payee's headers returns the period to awaiting, its deadline restarted
// from the current tip, and NET_REFUSED tells the payer. An owed period
// stays owed until proven. Once the final period (the contract's last, or
// a close's) has ended the payee's gate is closed for good.

// The states of a net ledger period.
const (
	netNone      = "none"      // nothing to pay
	netOwe       = "owe"       // this station pays; the next version is not built yet
	netSent      = "sent"      // this station pays; built, on file and put to its chain, not mined
	netAwait     = "await"     // the peer pays; no proof of it checks here
	netMined     = "mined"     // mined, with a proof that checks against this station's headers
	netSettled   = "settled"   // mined and buried netBury blocks: final
	netUnsettled = "unsettled" // this station pays and could not get it mined by the resend bound: final
)

// netMaxBumps bounds the replacements of one net transaction on the same
// coin with a higher fee; the wallet is asked for this many fees more than
// the first transaction needs, so a replacement needs no further coin.
const netMaxBumps = 2

// netBury is the confirmations after which a mined period is final.
const netBury = 6

// maxNetOpen bounds the ledger periods not yet final; past it no period is
// recorded until one is final.
const maxNetOpen = 256

// netSendsPerStep bounds the NET_SETTLEMENT messages one step sends.
const netSendsPerStep = 8

// netTx is one net transaction of a period, a version of try Try (0: the
// first).
type netTx struct {
	Txid string `json:"txid"`
	Raw  string `json:"raw"`
	Try  int    `json:"try,omitempty"`
}

// netLate is an earlier try of a period this station paid (paying
// station), watched after the period is final: Vers its versions, Sat what
// each pays at output 0, Mined the one its chain shows mined, Sends how
// often its proof was sent.
type netLate struct {
	Period uint64  `json:"period"`
	Try    int     `json:"try"`
	Sat    uint64  `json:"sat"`
	Vers   []netTx `json:"vers"`
	Mined  string  `json:"mined,omitempty"`
	Sends  int     `json:"sends,omitempty"`
	// Coin: the wallet coin every version of the try spends; End and
	// EndRaw: the transaction that spends it back to the wallet, paying no
	// try key, so the try can no longer mine (spec 5 "Earlier tries").
	// Once End is buried at confirmation_depth plus the reorg margin the
	// try is ended and no longer watched.
	Coin   *openRec `json:"coin,omitempty"`
	End    string   `json:"end,omitempty"`
	EndRaw string   `json:"end_raw,omitempty"`
}

// maxNetLate bounds the earlier tries watched for a late mine; the oldest
// is dropped first (said). The ledger records nothing while maxNetOpen are
// watched (record), and the periods open then add at most this many less
// that, so only a close comes near it.
const maxNetLate = maxNetOpen * keys.MaxNetTries

// netCredit is a further try of a period credited: to the peer (holding
// station, NetCredited) or by the peer (paying station, NetCreditTaken).
// A period has at most keys.MaxNetTries-1 of them, one per try; they are
// kept while the period is held (in the ledger, NetDone or NetSettled), so
// a repeated proof is answered with the same credit and a further version of
// a credited try is never credited again.
type netCredit struct {
	Period uint64 `json:"period"`
	Txid   string `json:"txid"`
	Sat    uint64 `json:"sat"`
	Try    int    `json:"try,omitempty"`
}

// creditedIn is the credit on file for try t of period p, or for
// txid, in list.
func creditedIn(list []netCredit, p uint64, t int, txid string) (netCredit, bool) {
	for _, c := range list {
		if c.Txid == txid || (c.Period == p && t > 0 && c.Try == t) {
			return c, true
		}
	}
	return netCredit{}, false
}

// creditTaken reports whether list holds txid.
func creditTaken(list []netCredit, txid string) bool {
	_, ok := creditedIn(list, 0, 0, txid)
	return ok
}

// pruneCreditsLocked drops the credits of periods no longer held.
func (s *Station) pruneCreditsLocked(list []netCredit) []netCredit {
	keep := list[:0]
	for _, c := range list {
		if s.netRecAtLocked(c.Period) != nil || s.snap.NetSettled[c.Period] != "" {
			keep = append(keep, c)
		}
	}
	return keep
}

// restoreNetClockLocked notes when this process started (NetStart), once
// for each NetFresh on file: a start after one that read no tip does not
// count again, so restarts alone never keep a gate open.
func (s *Station) restoreNetClockLocked() {
	if s.role != contract.RolePayee || !s.c.NetSettle() {
		return
	}
	start, err := canon.ParseTime(s.snap.NetStart)
	fresh, ferr := canon.ParseTime(s.snap.NetFresh)
	if err != nil || (ferr == nil && fresh.After(start)) {
		s.snap.NetStart = canon.FormatTime(s.now())
	}
}

// upgradeCreditsLocked fills in what a state file written by v0.11.0 does
// not say (restore). Holding station: it dropped the record of a credit
// once its period left NetDone, but kept the token credited (NetTokens), and
// this version takes a late proof as long as the payment is in NetSettled.
// Paying station: it did not note credit taken from the peer's statement
// before its acknowledgment, so any try still watched may be in it. One that
// is not is counted from the peer's next statement, sent after each credit.
func (s *Station) upgradeCreditsLocked() {
	for _, t := range s.snap.NetTokens {
		paid := s.snap.NetSettled[t.Period]
		if paid != "" && t.Txid != paid && !creditTaken(s.snap.NetCredited, t.Txid) {
			s.snap.NetCredited = append(s.snap.NetCredited, netCredit(t))
		}
	}
	if s.snap.NetStatement != nil && s.snap.NetCreditAdopted == 0 {
		for _, l := range s.snap.NetLate {
			s.snap.NetCreditAdopted += l.Sat
		}
	}
}

// pagedContract reports whether c is a version 5 contract: summary pages
// past summary.MaxMeterLeaves leaves, the net re-pay with credit for a late
// mine, its return, and the final period's write-off. Versions 3 and 4 keep
// one METER_SUMMARY and one net payment a period.
func pagedContract(c *contract.Contract) bool {
	return c != nil && c.Version >= contract.Version5
}

// netTriesOf is the most tries of a period's net payment under c.
func netTriesOf(c *contract.Contract) int {
	if pagedContract(c) {
		return keys.MaxNetTries
	}
	return 1
}

// tryOf is a try number as counted (the first is 1).
func tryOf(t int) int { return max(t, 1) }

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
	State string `json:"state"`
	// Txid: this station's current version, or the mined transaction.
	Txid string `json:"txid,omitempty"`
	// Height and Block: the mined transaction's block height and the
	// Merkle root its proof computes (checked again until final).
	Height uint32 `json:"height,omitempty"`
	Block  string `json:"block,omitempty"`
	// Vers (payer): every version built, oldest first, until final.
	Vers []netTx `json:"vers,omitempty"`
	// Coin (payer): the wallet coin every version spends, with its key ids.
	Coin *openRec `json:"coin,omitempty"`
	// Fee and Bumps (payer): the current version's fee, and how many times
	// it was raised for a replacement on the same coin.
	Fee   uint64 `json:"fee,omitempty"`
	Bumps int    `json:"bumps,omitempty"`
	// Out (payer): its chain took the current version.
	Out bool `json:"out,omitempty"`
	// Acked (payer): the peer acknowledged the mined transaction.
	Acked bool `json:"acked,omitempty"`
	// Stopped (payer): the transactions the peer refused with a final
	// reason (channel.NetRefusalFinal): never sent to the peer again, and
	// their tries are not taken as mined; the period is paid by the next
	// try.
	Stopped []string `json:"stopped,omitempty"`
	// Refused (payee): the transaction this station held as paid until its
	// block left this station's headers. NET_REFUSED for it is repeated,
	// with backoff, until a proof checks again.
	Refused string `json:"refused,omitempty"`
	// GiveFrom (payer): NetEnd.Seen when this period's give-up count
	// started: 0, or later when it was recorded after the final period's
	// end or left mined.
	GiveFrom uint64 `json:"give_from,omitempty"`
	// Try: the paying station's current try (0: the first); the holding
	// station's try that paid. TryTip (payer): its header tip when the
	// current try was first seen out, the base of the re-pay deadline.
	Try    int    `json:"try,omitempty"`
	TryTip uint32 `json:"try_tip,omitempty"`
	// Used: the credit this period's output 0 used (Sat less what it
	// pays), on both sides.
	Used uint64 `json:"used,omitempty"`
	// CreditBack (payer): Used went back to NetCreditOwn when the period
	// was given up unsettled; a try that mines after all takes it again.
	CreditBack bool `json:"credit_back,omitempty"`
	// WrittenOff: in the final period, the change below the minimum both
	// wrote off (a over b), paid by no one.
	WrittenOff int64 `json:"written_off,omitempty"`
	// PaidLate (payer): the late try the peer counts as the payment, when
	// it is not Txid: parked out of NetLate while the peer holds it so,
	// and back in NetLate if the peer moves the payment again.
	PaidLate *netLate `json:"paid_late,omitempty"`
	// TryCoins (payer): the coin of each try before the current one (by
	// try number), kept so that an earlier try can be ended once the
	// period is final.
	TryCoins map[int]*openRec `json:"try_coins,omitempty"`
}

// out0 is what the period's output 0 pays: net_sat less the credit used.
func (r *netRec) out0() uint64 { return r.Sat - min(r.Used, r.Sat) }

// raw is version txid's bytes, or nil.
func (r *netRec) raw(txid string) []byte {
	for _, v := range r.Vers {
		if v.Txid == txid {
			b, _ := hex.DecodeString(v.Raw)
			return b
		}
	}
	return nil
}

// netBase is the last period of the ledger that is final together with
// every one before it; only later periods are kept.
type netBase struct {
	Period  uint64 `json:"period"`
	Pos     int64  `json:"pos"`
	PaidPos int64  `json:"paid_pos"`
}

// netClose is a sovereign close under way: the station's paying half closes
// once every period through Period (the one holding the close time) is
// recorded and paid. At is when Period was last set. Own: this station's
// own Close asked for it (not only a peer's notice adopted). Told is when
// the notice naming Period first left on a connection: with the lanes down
// the peer cannot answer, and its two credit windows count from Told.
type netClose struct {
	At     string `json:"at"`
	Reason string `json:"reason"`
	Period uint64 `json:"period"`
	Own    bool   `json:"own,omitempty"`
	Told   string `json:"told,omitempty"`
	// Moved: the peer was told another final period before this one, so it
	// may have moved to that one meanwhile: both halves stay open until it
	// is seen where it stands (closeSettledLocked). Moves and Restarts
	// count the changes of Period and the restarts of Told on new
	// connections, both bounded, so no peer keeps the close open with them.
	Moved    bool `json:"moved,omitempty"`
	Moves    int  `json:"moves,omitempty"`
	Restarts int  `json:"restarts,omitempty"`
	// Gone: the peer was away at the contract's end (closeGone): the close
	// completes, and periods through Period are recorded still once the
	// peer is back.
	Gone bool `json:"gone,omitempty"`
	// Missed: the last period past Period that both stations reconciled and
	// this one cannot record any more (lateFinal).
	Missed uint64 `json:"missed,omitempty"`
}

// maxCloseMoves and maxCloseRestarts bound netClose.Moves and Restarts.
const (
	maxCloseMoves    = 8
	maxCloseRestarts = 8
)

// closeGiveWindows is how many credit windows after it was told a peer that
// is not heard any more is taken to stand by its last notice.
const closeGiveWindows = 4

// maxClosedSends bounds the resends of own summaries on a closed half.
const maxClosedSends = 16

// move names p the final period instead.
func (cl *netClose) move(p uint64, now time.Time) {
	cl.Moved = cl.Moved || cl.Told != ""
	cl.Period, cl.At, cl.Told = p, canon.FormatTime(now), ""
	cl.Moves++
}

// after reports whether t is more than n credit windows after the peer's
// time to answer started.
func (cl *netClose) after(t time.Time, n int, cw time.Duration) bool {
	at, err := canon.ParseTime(cl.since())
	return err != nil || t.After(at.Add(time.Duration(n)*cw))
}

// stands reports whether the peer is known to keep to the period of its
// last notice whatever this station told it: it named it again more than a
// credit window later, or has not been heard for closeGiveWindows.
func (cl *netClose) stands(heard, now time.Time, cw time.Duration) bool {
	return cl.after(heard, 1, cw) || cl.after(now, closeGiveWindows, cw)
}

// since is when the peer's time to answer the close started: Told, or At
// when the notice never left.
func (cl *netClose) since() string {
	if cl.Told != "" {
		return cl.Told
	}
	return cl.At
}

// netMeter is a payee half's own meter of the peer's use at the close of
// Period, and what the reconciled summary of Period bills for it, both
// rated and cumulative.
type netMeter struct {
	Period uint64 `json:"period"`
	Own    uint64 `json:"own"`
	Billed uint64 `json:"billed"`
	// Allowed is the metering difference allowed the peer (allow), Rem its
	// part under 1 sat; nil in a state file from before it was kept.
	Allowed *uint64 `json:"allowed,omitempty"`
	Rem     uint64  `json:"rem,omitempty"`
}

// netEnd is the payer half's final period, the highest header tip it has
// read since its first step at or after that period's end (by the clock,
// recorded or not), and how many steps found that tip higher (Seen: at
// most one block a step, so a header source that was behind and catches
// up all at once counts one block, not the gap; a tip that drops counts
// nothing and resets nothing).
type netEnd struct {
	Period uint64 `json:"period"`
	Tip    uint32 `json:"tip"`
	Seen   uint64 `json:"seen,omitempty"`
}

// maxNetTokens bounds the peer-paid periods kept past NetDone for the
// sweeper. Beyond it the oldest is dropped; bflow-sweep -periods recovers
// it from its transaction id.
const maxNetTokens = 4096

// netToken is a period the peer paid this station, its commitment token
// at output 0 of Txid, locked to the key of try Try (keys.NetTryKeyID).
type netToken struct {
	Period uint64 `json:"period"`
	Txid   string `json:"txid"`
	Sat    uint64 `json:"sat"`
	Try    int    `json:"try,omitempty"`
}

// paidTry is the try of r's version r.Txid (the mined one), or r's current
// try when no version on file is it.
func paidTry(r *netRec) int {
	for _, v := range r.Vers {
		if v.Txid == r.Txid {
			return tryOf(v.Try)
		}
	}
	return tryOf(r.Try)
}

// tokenToSelf reports whether r is a final period the peer paid this
// station, with a token on chain.
func (r *netRec) tokenToSelf() bool {
	return r != nil && !r.Self && r.Payer != "none" && r.State == netSettled && r.Txid != "" && r.out0() > 0
}

// maxNetDone bounds the final periods kept for reports and acknowledgments,
// apart from the ones the peer has yet to acknowledge (netUnackedLocked).
const maxNetDone = 64

// maxNetUnacked bounds the final periods this station paid that are kept
// past maxNetDone because the peer has not acknowledged them: after a long
// outage the peer still needs their proofs. Together with the open periods
// they stop the ledger at maxNetOpen (record), so only a close, which
// records to its final period whatever the peer acknowledges, comes near
// this bound; beyond it the oldest is dropped, said.
const maxNetUnacked = 4096

// netBuildsPerStep bounds the net transactions one step builds: each may
// ask the wallet for a coin, under the station's lock.
const netBuildsPerStep = 8

// netTriesPerStep bounds the unacknowledged periods one step looks up on
// its chain to send their proofs.
const netTriesPerStep = 4 * netSendsPerStep

// maxNetInbox bounds the NET_SETTLEMENT bodies a payee half holds unchecked.
const maxNetInbox = 64

// maxCloseAnswers bounds the close notices sent past the resend bound.
const maxCloseAnswers = 16

// netInboxKey is the inbox key of a proof of transaction txid for period p:
// one entry per transaction, so the proof of one try never pushes out
// another's. A key holding only the period (an older state file) reads too.
func netInboxKey(p uint64, txid string) string {
	return strconv.FormatUint(p, 10) + " " + txid
}

// netInboxPeriod is the period of inbox key k.
func netInboxPeriod(k string) (uint64, bool) {
	f, _, _ := strings.Cut(k, " ")
	p, err := strconv.ParseUint(f, 10, 64)
	return p, err == nil
}

// netInboxAhead is how far past the ledger's next period (plus
// lookahead_periods) a NET_SETTLEMENT may be: the peer records a period
// once both halves reconcile it, which may be a step or two before this
// station does.
const netInboxAhead = 2

// netBack is a period's resend backoff (payer, in memory): the txid sent,
// when it may be sent again, and how many times it was sent.
type netBack struct {
	txid string
	next time.Time
	n    int
}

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
	Height uint32
	Raw    []byte // the payer's version Txid, while kept
	Acked  bool
	Vers   int
	Try    int    // the try: the payer's current one, or the one that paid
	Used   uint64 // credit used by output 0
	// WrittenOff: the final period's change below the minimum, a over b,
	// written off by both.
	WrittenOff int64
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

// netOwnLocked keeps this payee half's own meter of the peer's use at the
// close of period n, rated (as prepay's funded predicate reads it, without
// the period in progress), until n is reconciled.
func (s *Station) netOwnLocked(n uint64) {
	own, err := s.owedOfLocked(s.m.ClosedUnits())
	if err != nil {
		// Unrated: no comparison for this period, and the gate throttles
		// until a later period rates and reconciles (NetUnrated).
		s.logOnceLocked(fmt.Sprintf("net own %d", n), "error", "period %d: this station's own meter of the peer's use cannot be rated (%v); the gate throttles until a later period rates", n, err)
		if s.snap.NetUnrated == nil {
			s.snap.NetUnrated = map[uint64]bool{}
		}
		if len(s.snap.NetUnrated) < maxNetOpen {
			s.snap.NetUnrated[n] = true
		}
		return
	}
	if s.snap.NetOwn == nil {
		s.snap.NetOwn = map[uint64]uint64{}
	}
	if len(s.snap.NetOwn) < maxNetOpen {
		s.snap.NetOwn[n] = own
	}
}

// netMeterLocked notes, once period n is reconciled on this payee half,
// its own meter at n's close against what the reconciled summary bills.
func (s *Station) netMeterLocked(n, billed uint64) {
	own, ok := s.snap.NetOwn[n]
	for k := range s.snap.NetOwn {
		if k <= n {
			delete(s.snap.NetOwn, k)
		}
	}
	switch {
	case ok:
		nm := &netMeter{Period: n, Own: own, Billed: billed}
		nm.allow(s.snap.NetMeter, s.snap.Spend.Expected(), s.c.Settlement.ReconciliationToleranceBp)
		s.snap.NetMeter = nm
		for k := range s.snap.NetUnrated {
			if k <= n {
				delete(s.snap.NetUnrated, k) // a later period rates
			}
		}
	case s.snap.NetUnrated[n]:
		s.snap.NetMeter = nil // nothing to compare: no shortfall stands from before
	}
}

// netClosedLocked is the period this half's meter is closed through.
func (s *Station) netClosedLocked() uint64 {
	if s.netClosedHook != nil {
		return s.netClosedHook()
	}
	return s.m.Closed()
}

// netClosePayerLocked ends a net-settle half on the payer's side: nothing
// to settle on the channel (the net transactions settled it), and no CLOSE
// on the lane (the close notice carried the close).
func (s *Station) netClosePayerLocked(reason string) error {
	if s.snap.NetClose == nil {
		return fmt.Errorf("%w: a net-settle half closes through Sovereign.Close, which pays every period first", ErrNotYet)
	}
	s.snap.Closed = true
	next, _, _ := s.netNextLocked()
	if s.snap.NetUnpaidSaid = s.netUnpaidTextLocked(); s.snap.NetUnpaidSaid != "" {
		s.logLocked("close", "net-settle half closed (%s), recorded through period %d and not all paid: %s", reason, next-1, s.snap.NetUnpaidSaid)
		return nil
	}
	s.logLocked("close", "net-settle half closed (%s): every period recorded, through %d, is paid by a net transaction; there is no leg to settle", reason, next-1)
	return nil
}

// onNetSettlementLocked keeps a NET_SETTLEMENT for the sovereign step to
// check (payee half): one per transaction, the newest, at most
// keys.MaxNetTries transactions a period (one per try). One far past the
// ledger's next period is refused.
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
		s.snap.NetInbox = map[string]string{}
	}
	key := netInboxKey(m.Period, "-") // not Atomic BEEF: refused when checked
	if len(m.Beef) >= 36 {
		id, _ := chainhash.NewHash(m.Beef[4:36])
		key = netInboxKey(m.Period, id.String())
	}
	if _, ok := s.snap.NetInbox[key]; !ok {
		if len(s.snap.NetInbox) >= maxNetInbox {
			s.logOnceLocked("net inbox full", "lane_refused", "net settlement for period %d: %d wait already", m.Period, maxNetInbox)
			return
		}
		n := 0
		for k := range s.snap.NetInbox {
			if p, ok := netInboxPeriod(k); ok && p == m.Period {
				n++
			}
		}
		if n >= keys.MaxNetTries {
			s.logOnceLocked(fmt.Sprintf("net inbox %d", m.Period), "lane_refused", "net settlement for period %d: %d transactions of the period wait already", m.Period, n)
			return
		}
	}
	s.snap.NetInbox[key] = hex.EncodeToString(m.Beef)
	s.noteInboxLocked()
}

// noteInboxLocked sets inboxFrom from NetInbox (paid half).
func (s *Station) noteInboxLocked() {
	from := uint64(0)
	for k := range s.snap.NetInbox {
		if p, ok := netInboxPeriod(k); ok && (from == 0 || p < from) {
			from = p
		}
	}
	s.inboxFrom.Store(from)
}

// onNetAckLocked marks this station's mined net transaction acknowledged
// (payer half, which keeps the ledger). The ack must name that very
// transaction.
func (s *Station) onNetAckLocked(body []byte) {
	m, err := channel.DecodeNetAck(body)
	if err != nil {
		_ = s.faultLocked("net ack body")
		return
	}
	if m.CreditSat > 0 {
		s.onNetCreditLocked(m)
		return
	}
	if s.onNetLateAckLocked(m) {
		return
	}
	r := s.netRecAtLocked(m.Period)
	if r == nil || !r.Self || r.Acked || (r.State != netMined && r.State != netSettled) {
		return
	}
	if r.Txid != m.Txid.String() {
		s.logOnceLocked(fmt.Sprintf("net ack %d", m.Period), "net_ack_refused", "period %d: the peer acknowledged %s, this station's net transaction is %s", m.Period, short(m.Txid.String()), short(r.Txid))
		return
	}
	r.Acked = true
	delete(s.netBackoff, m.Period)
	s.logLocked("net_acked", "period %d: the peer holds net transaction %s as paid", m.Period, short(r.Txid))
}

// onNetCreditLocked takes the peer's NET_ACK with credit_sat (paying
// station): a try of this station's own of that period, one it watches as
// late or the one it took as the payment (the peer counts the first try it
// proves as the payment, which may be another). The credit taken is the
// lesser of what the peer says and what the try pays at output 0, once per
// txid.
func (s *Station) onNetCreditLocked(m *channel.NetAck) {
	txid := m.Txid.String()
	// The try this station took as the payment, credited: the peer holds
	// its proof, which needs no more sending (a repeated ack included).
	if r := s.netRecAtLocked(m.Period); r != nil && r.Self && r.Txid == txid && (r.State == netMined || r.State == netSettled) {
		r.Acked = true
		delete(s.netBackoff, m.Period)
	}
	if _, ok := creditedIn(s.snap.NetCreditTaken, m.Period, 0, txid); ok {
		return
	}
	var sat uint64
	try, found := 0, false
	for i, l := range s.snap.NetLate {
		if l.Period != m.Period || (l.Mined != txid && !slices.ContainsFunc(l.Vers, func(v netTx) bool { return v.Txid == txid })) {
			continue
		}
		sat, try, found = l.Sat, l.Try, true
		s.snap.NetLate = append(s.snap.NetLate[:i], s.snap.NetLate[i+1:]...)
		delete(s.netLateBack, txid)
		break
	}
	if !found {
		r := s.netRecAtLocked(m.Period)
		if r == nil || !r.Self || r.Txid != txid || (r.State != netMined && r.State != netSettled) {
			return
		}
		// The peer took another try as the payment: this one is credit.
		sat, try, found = r.out0(), paidTry(r), true
	}
	if c, ok := creditedIn(s.snap.NetCreditTaken, m.Period, try, ""); ok {
		s.logLocked("net_credit_refused", "period %d: the peer credits %s (try %d), but try %d is credited already by %s; not taken again", m.Period, short(txid), try, c.Try, short(c.Txid))
		return
	}
	credit := min(m.CreditSat, sat)
	// The peer's statement may have brought this credit before its ack.
	stated := min(credit, s.snap.NetCreditAdopted)
	s.snap.NetCreditAdopted -= stated
	s.snap.NetCreditOwn += credit - stated
	s.creditGrantedLocked()
	s.snap.NetCreditTaken = append(s.pruneCreditsLocked(s.snap.NetCreditTaken), netCredit{Period: m.Period, Txid: txid, Sat: credit, Try: try})
	s.logLocked("net_credit", "period %d: the peer credits %s (try %d), a further mined try, with %d sat (%d of it counted by the peer's statement already); credit at the peer now %d sat",
		m.Period, short(txid), try, credit, stated, s.snap.NetCreditOwn)
}

// onNetLateAckLocked takes a plain NET_ACK naming a late try this station
// watches (paying station): the peer counts that try as the period's
// payment, so it is no credit and no longer watched.
func (s *Station) onNetLateAckLocked(m *channel.NetAck) bool {
	txid := m.Txid.String()
	for i, l := range s.snap.NetLate {
		if l.Period == m.Period && l.Mined == txid {
			s.snap.NetLate = append(s.snap.NetLate[:i], s.snap.NetLate[i+1:]...)
			delete(s.netLateBack, txid)
			s.logLocked("net_late_paid", "period %d: the peer counts try %d (%s) as the payment; it is no credit", m.Period, l.Try, short(txid))
			r := s.netRecAtLocked(m.Period)
			if r == nil || !r.Self {
				return true
			}
			if r.State == netUnsettled {
				// Given up unsettled, and mined after all: it is paid.
				r.State, r.Txid, r.Try, r.Acked = netSettled, txid, l.Try, true
				if r.CreditBack {
					take := min(r.Used, s.snap.NetCreditOwn)
					s.snap.NetCreditOwn -= take
					r.CreditBack = false
					if take < r.Used {
						s.logLocked("net_credit_short", "period %d: %d sat of the credit it used went to later payments meanwhile; the peer counts it used", r.Period, r.Used-take)
					}
				}
				s.logLocked("net_late_paid", "period %d: given up unsettled, try %d (%s) mined after all and the peer counts it as the payment", r.Period, l.Try, short(txid))
				return true
			}
			// The try the peer counted as the payment before (parked), or
			// else the one this station took, mined too, is then credit:
			// its proof goes to the peer as a late try's. A reorganization
			// on the peer's side may move the payment more than once, so
			// no mined try is ever left unwatched.
			prev := r.PaidLate
			if prev == nil && r.Txid != "" && r.Txid != txid {
				t := paidTry(r)
				var vers []netTx
				for _, v := range r.Vers {
					if tryOf(v.Try) == t {
						vers = append(vers, v)
					}
				}
				prev = &netLate{Period: r.Period, Try: t, Sat: r.out0(), Vers: vers, Mined: r.Txid}
			}
			r.PaidLate = l
			if l.Mined == r.Txid {
				r.PaidLate = nil // back to the try this station took
			}
			if prev != nil && prev.Mined != txid && !creditTaken(s.snap.NetCreditTaken, prev.Mined) &&
				!slices.ContainsFunc(s.snap.NetLate, func(x *netLate) bool { return x.Mined == prev.Mined }) {
				s.snap.NetLate = append(s.snap.NetLate, prev)
				s.logLocked("net_late_mined", "period %d: try %d (%s), counted as the payment before, is sent to the peer as credit: %d sat", r.Period, prev.Try, short(prev.Mined), prev.Sat)
			}
			return true
		}
	}
	return false
}

// netRefusal is the NET_REFUSED reason for a check that failed with err
// (settle.MinedProof, settle.CheckNetTx): underpaid, not_this_period,
// proof_failed, else malformed.
func netRefusal(err error) string {
	switch {
	case errors.Is(err, settle.ErrNetUnderpaid):
		return channel.NetUnderpaid
	case errors.Is(err, settle.ErrNetToken):
		return channel.NetNotThisPeriod
	case errors.Is(err, settle.ErrSPV):
		return channel.NetProofFailed
	}
	return channel.NetMalformed
}

// netStops reports whether a NET_REFUSED reason stops this station sending
// the transaction: a final reason (channel.NetRefusalFinal) other than
// proof_failed. A proof fails against the payee's headers while they
// follow another branch, or after they leave the block it named, and the
// transaction may be mined in the branch that wins: its proof is sent again
// with backoff, as for underpaid, so an honest payer is neither dropped
// nor paid twice by a reorganization.
func netStops(reason string) bool {
	return channel.NetRefusalFinal(reason) && reason != channel.NetProofFailed
}

// onNetLateRefusedLocked takes NET_REFUSED naming a late try this station
// follows (paying station) with a reason that stops it (netStops):
// it is no longer sent. The try the period's record names is left to the
// ordinary refusal, and so is a reason that is not final: the try is sent
// again with backoff.
func (s *Station) onNetLateRefusedLocked(m *channel.NetRefused) bool {
	txid := m.Txid.String()
	if r := s.netRecAtLocked(m.Period); r != nil && r.Self && r.Txid == txid {
		return false
	}
	if !netStops(m.Reason) {
		return slices.ContainsFunc(s.snap.NetLate, func(l *netLate) bool { return l.Period == m.Period && l.Mined == txid })
	}
	for i, l := range s.snap.NetLate {
		if l.Period == m.Period && l.Mined == txid {
			s.snap.NetLate = append(s.snap.NetLate[:i], s.snap.NetLate[i+1:]...)
			delete(s.netLateBack, txid)
			s.logLocked("net_late_refused", "period %d: the peer holds try %d (%s) as no credit (%s); it is no longer sent", m.Period, l.Try, short(txid), m.Reason)
			return true
		}
	}
	return false
}

// netRefusedMax is the most refusals a period draws a proof for in half a
// credit window.
const netRefusedMax = 3

// onNetRefusedLocked takes the peer's NET_REFUSED for this station's mined
// net transaction (payer half): it is no longer acknowledged, and is sent
// again at the next step, at most once per half credit window a period
// (the longest proof backoff): more refusals inside that are counted and
// ignored, so refusals never draw proofs faster than the backoff. Any
// other NET_REFUSED is ignored. A refusal that follows the peer's own
// acknowledgment is taken inside the window too, up to netRefusedMax a
// window, so a payee whose headers leave the block twice is answered.
func (s *Station) onNetRefusedLocked(body []byte) {
	m, err := channel.DecodeNetRefused(body)
	if err != nil {
		_ = s.faultLocked("net refused body")
		return
	}
	if s.onNetLateRefusedLocked(m) {
		return
	}
	r := s.netRecAtLocked(m.Period)
	if r == nil && m.Reason == channel.NetProofFailed && s.snap.NetSettled[m.Period] == m.Txid.String() {
		s.askedAgainLocked(m.Period)
		return
	}
	if r == nil || !r.Self || r.Txid != m.Txid.String() || (r.State != netMined && r.State != netSettled) {
		return
	}
	switch m.Reason {
	case channel.NetNotHeld, channel.NetPaidByThisTry, channel.NetTryCredited:
		// The peer holds the period as final already (this proof is one it
		// needs no more): paid, so neither sent nor paid again.
		if !r.Acked {
			r.Acked = true
			delete(s.netBackoff, m.Period)
			s.logLocked("net_acked", "period %d: the peer holds the period as final and needs no proof of %s (%s)", m.Period, short(r.Txid), m.Reason)
		}
		return
	}
	if netStops(m.Reason) {
		// Final: this transaction is never sent again. A period still in
		// the ledger is paid again by its next try (pay, at once: credit
		// covers a double payment); a final one stays as it is.
		if !r.stopped(r.Txid) {
			r.Stopped, r.Acked = append(r.Stopped, r.Txid), false
			delete(s.netBackoff, m.Period)
			s.logLocked("net_peer_refused", "period %d: the peer refuses net transaction %s for good (%s); it is no longer sent", m.Period, short(r.Txid), m.Reason)
		}
		return
	}
	now := s.now()
	if at, ok := s.netRefusedAt[m.Period]; ok && now.Before(at.Add(enforce.TermsOf(s.c).CreditWindow()/2)) {
		// Inside the window a refusal counts only when the peer had
		// acknowledged the proof since the last one (its headers left the
		// block again), and then at most netRefusedMax times.
		if !r.Acked || s.netRefusedN[m.Period] >= netRefusedMax {
			s.netRefusedIgnored++
			s.logOnceLocked(fmt.Sprintf("net refused again %d", m.Period), "net_peer_refused", "period %d: more NET_REFUSED for net transaction %s within half a credit window are ignored", m.Period, short(r.Txid))
			return
		}
		s.netRefusedN[m.Period]++
	} else {
		if s.netRefusedAt == nil {
			s.netRefusedAt = map[uint64]time.Time{}
			s.netRefusedN = map[uint64]int{}
		}
		s.forgetRefusedLocked(now)
		s.netRefusedAt[m.Period] = now
		s.netRefusedN[m.Period] = 1
	}
	s.logOnceLocked(fmt.Sprintf("net refused by peer %d", m.Period), "net_peer_refused", "period %d: the peer does not hold net transaction %s as paid (%s); it is sent again",
		m.Period, short(r.Txid), m.Reason)
	r.Acked = false
	delete(s.netBackoff, m.Period)
}

// forgetRefusedLocked forgets the refusals of periods no longer kept, past
// the half credit window in which another is ignored.
func (s *Station) forgetRefusedLocked(now time.Time) {
	for p, at := range s.netRefusedAt {
		if s.netRecAtLocked(p) == nil && !now.Before(at.Add(enforce.TermsOf(s.c).CreditWindow()/2)) {
			delete(s.netRefusedAt, p)
			delete(s.netRefusedN, p)
		}
	}
}

// askedAgainLocked notes that the peer's headers left the block of the
// payment of period p, acknowledged and past the final periods kept here
// (many periods paid at once after an outage, and a peer whose headers were
// behind): the proof goes once more for each refusal, at most once each
// half credit window (proveAgainLocked).
func (s *Station) askedAgainLocked(p uint64) {
	now := s.now()
	s.forgetRefusedLocked(now)
	if _, ok := s.netRefusedAt[p]; ok {
		s.netRefusedIgnored++
		return
	}
	if s.netRefusedAt == nil {
		s.netRefusedAt = map[uint64]time.Time{}
		s.netRefusedN = map[uint64]int{}
	}
	if s.netAsked == nil {
		s.netAsked = map[uint64]bool{}
	}
	s.netRefusedAt[p], s.netAsked[p] = now, true
	s.logOnceLocked(fmt.Sprintf("net refused by peer %d", p), "net_peer_refused", "period %d: the peer does not hold net transaction %s as paid any more; its proof is sent again", p, short(s.snap.NetSettled[p]))
}

// proveAgainLocked sends the proofs askedAgainLocked noted, at most budget
// tries this step, and returns how many it sent.
func (s *Station) proveAgainLocked(ctx context.Context, budget int) int {
	sent := 0
	for p := range s.netAsked {
		if budget--; budget < 0 {
			break
		}
		txid := s.snap.NetSettled[p]
		if txid != "" && !s.sendNetProofLocked(ctx, p, txid) {
			continue // its chain does not give it now
		}
		delete(s.netAsked, p)
		sent++
	}
	return sent
}

// evaluateNetLocked runs a net-settle payee half's gate from the input the
// sovereign step set: lapsed with the overdue amount owed (NetLapse, at
// least 1 sat), lapsed by the funded predicate when what the reconciled
// summaries bill falls short of this station's own meter beyond tolerance
// (NetShort), throttled (NetStale), or funded. The control input is as
// fresh as the last sovereign step that read a tip (NetFresh; the
// acceptance time before any), or as the start of the process after it
// (NetStart): a station whose sovereign step stops goes stale, held and then
// throttled. The time a station was down says nothing about its peer, so it
// does not count as time without a tip, nor, until this process has read
// one, as time the tip did not move. While its state file cannot be saved the gate only tightens:
// it lapses or throttles as the input says, and is not funded again.
func (s *Station) evaluateNetLocked() {
	now := s.now()
	if s.saveErr != nil && !s.snap.NetLapse && !s.snap.NetStale && s.snap.NetShort == nil {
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
	seen := now
	if start, err := canon.ParseTime(s.snap.NetStart); err == nil && start.After(fresh) && !start.After(now) {
		if !s.tipRead {
			seen = fresh
		}
		fresh = start
	}
	s.gate.ControlSeen(fresh)
	s.headerStaleLocked(seen)
	before := s.gate.Status()
	var after enforce.Status
	switch {
	case s.snap.NetLapse:
		after = s.gate.Evaluate(now, enforce.Inputs{OwedSat: max(s.snap.NetOverdue, 1)})
	case s.snap.NetShort != nil:
		after = s.gate.Evaluate(now, *s.snap.NetShort)
	case s.snap.NetStale && before.State == enforce.StateFunded:
		after = s.gate.Throttle(now)
	case s.snap.NetStale && s.saveErr != nil:
		after = s.gate.Throttle(now)
	default:
		after = s.gate.Evaluate(now, enforce.Inputs{})
		if s.snap.NetStale {
			after = s.gate.Throttle(now)
		}
	}
	if before.State != after.State || before.Action != after.Action {
		s.logLocked("gate", "%s/%s -> %s/%s (net overdue %d sat, stale %v)", before.State, before.Action, after.State, after.Action,
			s.snap.NetOverdue, s.snap.NetStale)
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
// already spent by another transaction: the lab chain's, an SV node's,
// bcommon's (nodeapi.ErrDoubleSpent, which realchain wraps in its
// refusal) and the broadcaster's status.
var conflictPhrases = []string{
	strings.ToLower(labchain.ErrDoubleSpend.Error()), "txn-mempool-conflict", "txn-double-spend-detected", "double spend detected",
	"an input is spent by another transaction", "double_spend_attempted",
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

// arcadeAnswer is the broadcaster's HTTP status in a submit's error, as
// realchain and bcommon word it (bcommon has no typed status). It is anchored
// at the start, so no text of an answer's body is ever read as a status.
var arcadeAnswer = regexp.MustCompile(`^realchain: submit \S+: publish: arcade answered (\d{3}): `)

// txRefusedStatus reports whether err is an HTTP status the broadcaster
// answers about the transaction itself: 400, 413, 422, and its own
// validation codes 460 to 475. Any other status (401, 403, 404, 408, 425,
// 429, 5xx) is about the request or the service: no verdict. So is 409, an
// ARC's answer to any error behind it, also for a transaction it took.
func txRefusedStatus(err error) bool {
	m := arcadeAnswer.FindStringSubmatch(err.Error())
	if m == nil {
		return false
	}
	switch m[1] {
	case "400", "413", "422":
		return true
	}
	return m[1] >= "460" && m[1] <= "475"
}

// chainRefuses reports whether a broadcast's outcome is a definite verdict
// against the transaction: a conflict, the network's permanent refusal, or
// the broadcaster's 4xx answer about the transaction (txRefusedStatus). What
// the chain holds is never refused, whatever status says so. A transport,
// header source or chain view error, or a pending verdict, is neither: it
// is retried with the state kept.
func chainRefuses(err error) bool {
	if err == nil || chainHolds(err) {
		return false
	}
	if chainConflicts(err) || errors.Is(err, labchain.ErrMissingInput) || txRefusedStatus(err) {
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
// what this station owes, checks the proofs the peer sent, checks again
// the proofs of mined periods, feeds the payee half's gate its control
// input, and completes a close under way. Call it after the halves' own
// steps.
func (sv Sovereign) Step(ctx context.Context) error {
	if err := sv.Check(); err != nil {
		return err
	}
	if !sv.Pays.Contract().NetSettle() || !sv.Paid.Contract().NetSettle() {
		return fmt.Errorf("%w: both halves must have the net-settle discipline", ErrConfig)
	}
	sv.Paid.mu.Lock()
	sv.Paid.noteInboxLocked()
	sv.Paid.mu.Unlock()
	sv.Pays.mu.Lock()
	sv.Pays.peerInbox = &sv.Paid.inboxFrom
	sv.Pays.mu.Unlock()
	sv.adoptClose()
	sv.lateFinal()
	sv.closeGone()
	sv.noticeClose()
	sv.record()
	sv.pay(ctx)
	sv.receive(ctx)
	sv.confirm(ctx)
	sv.control(ctx)
	sv.closeIfPaid(ctx)
	sv.creditReturn(ctx)
	sv.sayUnpaid()
	sv.Pays.mu.Lock()
	sv.Pays.noteNetDepthLocked(ctx)
	sv.Pays.mu.Unlock()
	// The paid half collects only what the payer half, which holds the
	// ledger, found past the floor (collect.go).
	sv.Pays.mu.Lock()
	through := sv.Pays.netThrough
	at := maps.Clone(sv.Pays.snap.NetSettledAt)
	sv.Pays.mu.Unlock()
	sv.Paid.mu.Lock()
	// Never at or past a proof the paid half holds unjudged.
	if from := sv.Paid.inboxFrom.Load(); from > 0 && through >= from {
		through = from - 1
	}
	sv.Paid.netThrough = through
	sv.Paid.netWindowAt = at
	sv.Paid.mu.Unlock()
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

// finalPeriodLocked is the final period: the contract's last, or a close's
// (Pays half).
func (s *Station) finalPeriodLocked() uint64 {
	n := lastPeriod(s.c)
	if cl := s.snap.NetClose; cl != nil && cl.Period < n {
		n = cl.Period
	}
	return n
}

// finalEndedLocked reports whether the final period has ended.
func (s *Station) finalEndedLocked() bool {
	_, end, err := summary.PeriodBounds(s.c, s.finalPeriodLocked())
	return err == nil && !s.now().Before(end)
}

// record adds each period both halves have reconciled to the ledger. A
// period whose change in the position is below the contract's
// minimum_settlement_sat pays nothing and carries the change forward; in
// the contract's last period and the final period of a close such a change
// is written off by both (nothing is paid, the period is final), and a
// change at or above the minimum is paid. The final period of a close is recorded
// once the peer's close notice names it too, so both stations make it
// final, or two credit windows after this station's notice of it first left
// (after it was set, when none could: a peer that
// never answers does not hold the close open; the two windows leave room
// for the round trip of a peer that names a later period, which this
// station adopts first, adoptClose).
func (sv Sovereign) record() {
	h := sv.halves()
	c := sv.Pays.Contract()
	minSat, last := c.Pricing.MinimumSettlementSat, lastPeriod(c)
	cw := enforce.TermsOf(c).CreditWindow()
	var notice uint64
	sv.Paid.mu.Lock()
	if n := sv.Paid.snap.NetCloseNotice; n != nil {
		notice = n.Period
	}
	sv.Paid.mu.Unlock()
	recorded := false
	defer func() {
		sv.Pays.mu.Lock()
		sv.Pays.snap.NetNext, _, _ = sv.Pays.netNextLocked()
		if recorded {
			// Saved once for them all, before anything acts on them: a
			// crash before it records them again from the summaries on file.
			sv.Pays.finishLocked()
		}
		sv.Pays.mu.Unlock()
	}()
	for {
		sv.Pays.mu.Lock()
		next, _, paidPos := sv.Pays.netNextLocked()
		cl := sv.Pays.snap.NetClose
		final := next >= last || (cl != nil && next >= cl.Period)
		past := next > last || (cl != nil && next > cl.Period)
		agreed := cl == nil || next != cl.Period || next >= last || notice == cl.Period
		if !agreed && (notice == 0 || notice+1 != cl.Period || cl.Moves >= maxCloseMoves) {
			// The peer is silent. One that names the period before is not:
			// it gives way, or this station does (adoptClose).
			agreed = cl.after(sv.Pays.now(), 2, cw)
		}
		if !past && !agreed {
			sv.Pays.logOnceLocked("net close agree", "net_close", "period %d is this close's final period: it is recorded once the peer's close notice names it too, or two credit windows after the peer was told", next)
		}
		open := len(sv.Pays.snap.Net)
		// A peer that acknowledges nothing is paid no further. A close ends
		// whatever the peer acknowledges: this station's own, or the peer's
		// once its final period has ended (a notice alone, naming a period
		// far ahead, lifts nothing).
		ending := cl != nil && (cl.Own || sv.Pays.finalEndedLocked())
		if !ending {
			open += sv.Pays.netUnackedLocked()
		}
		full := open >= maxNetOpen || (!ending && len(sv.Pays.snap.NetLate) >= maxNetOpen)
		if full {
			sv.Pays.logOnceLocked("net open", "net_full", "%d periods are not final yet, or paid and not acknowledged by the peer, or have tries still watched: no later period is recorded until one is", maxNetOpen)
		}
		sv.Pays.mu.Unlock()
		if past || !agreed || full {
			return
		}
		owedAB, hashAB, rootAB, ok1 := h.aToB.reconciledAt(next)
		owedBA, hashBA, rootBA, ok2 := h.bToA.reconciledAt(next)
		if !ok1 || !ok2 {
			return
		}
		pos := int64(owedAB) - int64(owedBA) //nolint:gosec // both at most the money supply
		side, sat := settle.NetDue(paidPos, pos)
		rec := &netRec{Period: next, Pos: pos, PaidPos: pos, Sat: sat, State: netNone, Payer: "none"}
		below := sat > 0 && sat < minSat
		// Version 5 writes the final period's change off; versions 3 and
		// 4 carry it forward in every period.
		wo := final && pagedContract(sv.Pays.c)
		carried, writtenOff := below && !wo, below && wo
		switch {
		case carried:
			side, sat = settle.SideNone, 0
			rec.Sat, rec.PaidPos = 0, paidPos
		case writtenOff:
			// The final period: the change below the minimum is written
			// off by both; nothing is paid for it.
			side, sat = settle.SideNone, 0
			rec.Sat, rec.WrittenOff = 0, pos-paidPos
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
		sv.Pays.mu.Lock()
		if e := sv.Pays.snap.NetEnd; e != nil {
			rec.GiveFrom = e.Seen // recorded after the final period's end: its own count
		}
		sv.Pays.netPutLocked(rec)
		sv.Pays.forgetLocked("net close agree")
		who := map[string]string{"none": "nobody pays", "a": "A pays", "b": "B pays"}[rec.Payer]
		note := ""
		switch {
		case carried:
			note = fmt.Sprintf(" (a change of %d sat, below the %d sat minimum, is carried forward)", pos-paidPos, minSat)
		case writtenOff:
			note = fmt.Sprintf(" (a change of %d sat, below the %d sat minimum, is written off in the final period)", pos-paidPos, minSat)
		}
		sv.Pays.logLocked("net_summary", "period %d: A owes B %d sat, B owes A %d sat (reconciled, cumulative); %s %d sat%s; summary %s",
			next, owedAB, owedBA, who, sat, note, short(rec.Doc))
		recorded = true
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
// pay, mined and buried netBury blocks, or (this station pays) not mined
// by the resend bound.
func netFinal(r *netRec) bool {
	return r.State == netNone || r.State == netSettled || r.State == netUnsettled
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
		delete(s.snap.NetTips, r.Period)
		if r.Self && (r.State == netSettled || r.State == netUnsettled) {
			s.watchLateLocked(r)
		}
		if r.State == netSettled && r.Txid != "" {
			if s.snap.NetSettled == nil {
				s.snap.NetSettled = map[uint64]string{}
			}
			s.snap.NetSettled[r.Period] = r.Txid // until collected (collect.go)
		}
		if t := paidTry(r); t != tryOf(r.Try) {
			r.Try = t // the try that mined, not the newest: Vers, which told, goes
		}
		r.Vers, r.Coin, r.TryCoins = nil, nil, nil // nothing more is done with them
		s.snap.NetDone = append(s.snap.NetDone, r)
		s.trimDoneLocked()
	}
}

// unacked reports whether r is a final period this station paid whose
// proof the peer has not acknowledged and is still sent (resendNetLocked).
func (r *netRec) unacked() bool {
	return r.Self && r.State == netSettled && !r.Acked && !r.stopped(r.Txid)
}

// netUnackedLocked is how many final periods are unacked.
func (s *Station) netUnackedLocked() int {
	n := 0
	for _, r := range s.snap.NetDone {
		if r.unacked() {
			n++
		}
	}
	return n
}

// trimDoneLocked drops the final periods past the newest maxNetDone,
// except the unacked ones, of which the newest maxNetUnacked stay.
func (s *Station) trimDoneLocked() {
	cut := len(s.snap.NetDone) - maxNetDone
	if cut <= 0 {
		return
	}
	over := s.netUnackedLocked() - maxNetUnacked
	keep := make([]*netRec, 0, len(s.snap.NetDone))
	for i, d := range s.snap.NetDone {
		if i >= cut {
			keep = append(keep, d)
			continue
		}
		if d.unacked() {
			if over <= 0 {
				keep = append(keep, d)
				continue
			}
			over--
			s.logLocked("net_unacked_dropped", "period %d: net transaction %s was never acknowledged by the peer and is no longer sent (%d later ones wait)", d.Period, d.Txid, maxNetUnacked)
		}
		if d.tokenToSelf() {
			s.addTokenLocked(netToken{Period: d.Period, Txid: d.Txid, Sat: d.out0(), Try: d.Try})
		}
	}
	if len(keep) == len(s.snap.NetDone) {
		return
	}
	s.snap.NetDone = keep
	s.snap.NetCredited = s.pruneCreditsLocked(s.snap.NetCredited)
	s.snap.NetCreditTaken = s.pruneCreditsLocked(s.snap.NetCreditTaken)
}

// addTokenLocked keeps token t for the sweeper, at most maxNetTokens: each
// token dropped is said once, with what recovers it.
func (s *Station) addTokenLocked(t netToken) {
	s.snap.NetTokens = append(s.snap.NetTokens, t)
	if n := len(s.snap.NetTokens); n > maxNetTokens {
		for _, d := range s.snap.NetTokens[:n-maxNetTokens] {
			s.logLocked("net_token_dropped", "period %d: token %s:0 (%d sat) dropped from net_tokens (cap %d): bflow-sweep -periods recovers it",
				d.Period, d.Txid, d.Sat, maxNetTokens)
		}
		s.snap.NetTokens = s.snap.NetTokens[n-maxNetTokens:]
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

// netPayload is the MCH payload of period rec on the paying half st.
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

// pay builds and broadcasts this station's net transactions, follows each
// until its own chain shows it mined and buried, and sends the peer the
// proofs it has not acknowledged, also after the final period and after the
// paying half has closed. A period this station could not get mined is
// final unsettled only by its own header tip, never by the clock: once
// settle_blocks*(1+stale_windows)+netBury steps found its tip higher than
// any it read before, counted from the first step at or after the final
// period's end (NetEnd), or from when the period was recorded or left
// mined if later (GiveFrom). A tip that does not move gives nothing up,
// one that jumps counts one block, and a version its chain holds (mined
// or accepted) is never given up.
//
// Only steps in which the payment was really tried count, and the count
// starts again in every step that did not try it. A try is a wallet that
// denies, holds, is over its budget or otherwise answers with no coin, or
// a definite refusal of the transaction by the chain (chainRefuses); a
// payment withheld (lab) counts too. Not a try: the step had built its
// netBuildsPerStep; the context had ended; the wallet could not be reached
// or has not answered (ErrNotAnswered); the broadcaster gave no verdict
// (down, an error, no answer yet; one asked again counts as it answered
// last, lastSaid). With no tip, or a state file that cannot
// be saved, no step counts at all.
func (sv Sovereign) pay(ctx context.Context) {
	s := sv.Pays
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.finishLocked()
	s.trimDoneLocked() // periods acknowledged since the last step
	// Nothing leaves that is not on file: a restart that lost a version
	// would not know the coin is spent by it.
	if err := s.durableLocked(); err != nil {
		s.logOnceLocked("net save", "error", "net payments wait: the state file cannot be saved (%v)", err)
		return
	}
	s.forgetLocked("net save")
	now := s.now()
	tip, tipErr := s.cfg.Chain.CurrentHeight(ctx)
	if final := s.finalPeriodLocked(); final > 0 && tipErr == nil {
		if _, end, err := summary.PeriodBounds(s.c, final); err == nil && !now.Before(end) {
			e := s.snap.NetEnd
			switch {
			case e == nil || e.Period != final:
				s.snap.NetEnd = &netEnd{Period: final, Tip: tip}
				for _, r := range s.snap.Net {
					r.GiveFrom = 0 // a new final period: every count starts again
				}
			case tip > e.Tip:
				e.Tip, e.Seen = tip, e.Seen+1
			}
		}
	}
	sb := contract.SettleBlocksOf(s.c)
	give := sb*(1+contract.StaleWindowsOf(s.c)) + netBury
	untried := func(r *netRec) {
		if e := s.snap.NetEnd; e != nil {
			r.GiveFrom = e.Seen
		}
	}
	builds := 0
	build := func(r *netRec) {
		// Nothing new is built, nor the wallet asked, by a station that is
		// stopping or cannot read its chain's tip.
		if builds >= netBuildsPerStep || tipErr != nil || ctx.Err() != nil {
			untried(r)
			return
		}
		err := s.buildNetLocked(ctx, r)
		if errors.Is(err, ErrNotAnswered) || ctx.Err() != nil || s.saveErr != nil {
			untried(r)
		}
		if err == nil {
			builds++
		}
	}
	for _, rec := range s.netRecsLocked() {
		r := s.snap.Net[rec.Period]
		if r == nil || !r.Self {
			continue
		}
		switch r.State {
		case netOwe, netSent:
			sent := r.State == netSent
			if sent {
				// followed first: one mined is never given up
				if err := lastSaid(s.sentLocked(ctx, r)); (!chainHolds(err) && !chainRefuses(err)) || ctx.Err() != nil {
					untried(r)
				}
			} else if len(r.Vers) > 0 {
				s.minedVersionLocked(ctx, r) // an earlier try may have mined meanwhile
			}
			if r.State != netOwe && r.State != netSent {
				continue
			}
			// Every earlier try stays with the chain: any try that mines
			// pays the period.
			held := s.earlierOutLocked(ctx, r) || (sent && r.Out)
			// A version its chain holds (of any try) is never given up; nor
			// is a period before its own count reaches the bound.
			if e := s.snap.NetEnd; e != nil && !held && e.Seen >= r.GiveFrom+give {
				r.State = netUnsettled
				if r.Used > 0 && !r.CreditBack {
					s.snap.NetCreditOwn += r.Used // the credit it used is not spent
					r.CreditBack = true
				}
				s.logLocked("net_unsettled", "period %d: not mined by tip %d (%d version(s) built); it is final but unsettled, and its tries are still watched", r.Period, tip, len(r.Vers))
				s.netPutLocked(r)
				continue
			}
			// The re-pay deadline counts from the tip at which the chain
			// first held the current try: a try never put out starts none.
			if sent && tipErr == nil && r.Out {
				if r.TryTip == 0 {
					r.TryTip = tip
				} else if uint64(tip) >= uint64(r.TryTip)+sb && tryOf(r.Try) < netTriesOf(s.c) && !s.snap.Withhold {
					s.repayLocked(r, tip)
					sent = false
				}
			}
			if sent {
				continue
			}
			if s.snap.Withhold {
				s.logOnceLocked("net withhold", "withhold", "net payment for period %d withheld (lab lapse injection)", r.Period)
				continue
			}
			build(r)
		case netMined:
			if r.stopped(r.Txid) {
				if tipErr == nil && tryOf(r.Try) < netTriesOf(s.c) && !s.snap.Withhold {
					// The peer refused it for good: paid again at once.
					r.Height, r.Block, r.Acked = 0, "", false
					s.repayLocked(r, tip)
					build(r)
				} else {
					s.logOnceLocked(fmt.Sprintf("net stopped %d", r.Period), "net_peer_refused", "period %d: the peer refuses net transaction %s for good and no try is left; the period waits", r.Period, short(r.Txid))
				}
				continue
			}
			if tipErr == nil {
				s.minedLocked(ctx, r, tip)
			}
		}
	}
	sent := s.resendNetLocked(ctx, now)
	sent += s.proveAgainLocked(ctx, netSendsPerStep-sent)
	s.lateLocked(ctx, now, netSendsPerStep-sent)
}

// repayLocked starts the next try of period r: no version of any try mined
// settle_blocks blocks after the current try was first seen out at tip
// TryTip. The current try stays out (any try that mines pays the period);
// the next is built on a fresh coin from the wallet, paying the peer's key
// of the new try, with the same document and amount.
func (s *Station) repayLocked(r *netRec, tip uint32) {
	from, since := tryOf(r.Try), r.TryTip
	if r.Coin != nil {
		if r.TryCoins == nil {
			r.TryCoins = map[int]*openRec{}
		}
		r.TryCoins[from] = r.Coin
	}
	r.Try, r.TryTip, r.Coin, r.Fee, r.Bumps, r.Out = from+1, 0, nil, 0, 0, false
	r.State = netOwe
	s.logLocked("net_repay", "period %d: no try mined by tip %d (try %d out since tip %d, settle_blocks %d): it is paid again from a fresh coin, try %d to key %q",
		r.Period, tip, from, since, contract.SettleBlocksOf(s.c), r.Try, keys.NetTryKeyID(s.ch, r.Period, r.Try))
}

// earlierOutLocked puts the newest version of every try of r before the
// current one to its chain again, and reports whether the chain holds any
// (mined or accepted) or gives no definite refusal: a re-pay never abandons
// an earlier try. A broadcaster asked again and not yet heard counts as it
// answered last (lastSaid): the tries of a slow one are never all answered in
// one step.
func (s *Station) earlierOutLocked(ctx context.Context, r *netRec) bool {
	last := map[int]netTx{}
	for _, v := range r.Vers {
		if tryOf(v.Try) < tryOf(r.Try) {
			last[tryOf(v.Try)] = v
		}
	}
	held := false
	for t, v := range last {
		raw, err := hex.DecodeString(v.Raw)
		if err != nil {
			continue
		}
		switch err := lastSaid(s.submitNetLocked(ctx, raw)); {
		case chainHolds(err):
			held = true
		default:
			held = held || !chainRefuses(err) // it may
			s.logOnceLocked(fmt.Sprintf("net earlier %d %d", r.Period, t), "net_try_out", "period %d: try %d (%s) is not with the chain (%v); it is sent again", r.Period, t, short(v.Txid), err)
		}
	}
	return held
}

// watchLateLocked keeps the tries of final period r other than the one
// that paid it, to watch for a late mine (NetLate). An unsettled period
// has none that paid: all its tries are watched, and one that mines is
// the payment after all (onNetLateAckLocked).
func (s *Station) watchLateLocked(r *netRec) {
	paid := -1
	for _, v := range r.Vers {
		if v.Txid == r.Txid && r.State == netSettled {
			paid = tryOf(v.Try)
		}
	}
	byTry := map[int][]netTx{}
	stopped := stoppedTries(r)
	for _, v := range r.Vers {
		if t := tryOf(v.Try); t != paid && !stopped[t] {
			byTry[t] = append(byTry[t], v)
		}
	}
	tries := make([]int, 0, len(byTry))
	for t := range byTry {
		tries = append(tries, t)
	}
	sort.Ints(tries)
	for _, t := range tries {
		l := &netLate{Period: r.Period, Try: t, Sat: r.out0(), Vers: byTry[t]}
		if paid >= 0 { // a settled period: its other tries are ended
			l.Coin = r.TryCoins[t]
			if t == tryOf(r.Try) {
				l.Coin = r.Coin
			}
			// Never end a try whose coin shares an input with the try that
			// paid: that would spend the payment's own coin.
			payCoin := r.TryCoins[paid]
			if paid == tryOf(r.Try) {
				payCoin = r.Coin
			}
			if sharesInput(l.Coin, payCoin) {
				s.logLocked("net_try_end", "period %d: try %d shares a coin with try %d, which paid; it is only watched", r.Period, t, paid)
				l.Coin = nil
			}
		}
		s.snap.NetLate = append(s.snap.NetLate, l)
	}
	if n := len(s.snap.NetLate); n > maxNetLate {
		for _, l := range s.snap.NetLate[:n-maxNetLate] {
			s.logLocked("net_late_dropped", "period %d: try %d is no longer watched for a late mine (cap %d)", l.Period, l.Try, maxNetLate)
		}
		s.snap.NetLate = s.snap.NetLate[n-maxNetLate:]
	}
}

// lateLocked follows the earlier tries of paid periods: one its chain shows
// mined (with a proof that checks against its own headers) is sent to the
// peer, with the proofs' backoff, until the peer credits it (NET_ACK
// credit_sat), at most budget proofs this step; the entries are bounded
// by maxNetLate.
func (s *Station) lateLocked(ctx context.Context, now time.Time, budget int) {
	if len(s.snap.NetLate) == 0 {
		return
	}
	if s.netLateBack == nil {
		s.netLateBack = map[string]*netBack{}
	}
	cw := enforce.TermsOf(s.c).CreditWindow()
	keep := s.snap.NetLate[:0]
	sent := 0
	for _, l := range s.snap.NetLate {
		if l.Mined == "" && l.Coin == nil && l.End == "" && s.netRecAtLocked(l.Period) == nil {
			// The period left NetDone and the try cannot be ended: an
			// unmined one is no longer looked for.
			s.logLocked("net_late_expired", "period %d: try %d is no longer watched for a late mine (the period is no longer held)", l.Period, l.Try)
			continue
		}
		if l.Mined == "" {
			for _, v := range l.Vers {
				if _, _, ok := s.provenLocked(ctx, v.Txid); ok {
					l.Mined = v.Txid
					s.logLocked("net_late_mined", "period %d: try %d (%s) mined after the period was paid: %d sat sent to the peer as credit", l.Period, l.Try, short(v.Txid), l.Sat)
					break
				}
			}
		}
		if l.Mined == "" && s.endTryLocked(ctx, l) {
			continue // ended: it can no longer mine
		}
		if l.Mined != "" && sent < budget {
			b := s.netLateBack[l.Mined]
			if b == nil || !now.Before(b.next) {
				if b == nil {
					b = &netBack{txid: l.Mined}
					s.netLateBack[l.Mined] = b
				}
				if s.sendNetProofLocked(ctx, l.Period, l.Mined) {
					sent++
					l.Sends++
					b.next = now.Add(min(cw/16<<min(b.n, 3), cw/2))
					b.n++
				}
			}
		}
		keep = append(keep, l)
	}
	s.snap.NetLate = keep
}

// endTryLocked ends earlier try l of a settled period: a transaction that
// spends its coin back to the wallet, paying no try key, is built, put on
// file and put to the chain every step until it is buried at
// confirmation_depth plus the reorg margin; then it reports true. A try
// whose coin is not on file (or whose version mined first) is only
// watched.
func (s *Station) endTryLocked(ctx context.Context, l *netLate) bool {
	if l.End == "" {
		if l.Coin == nil {
			return false
		}
		raw, id, err := s.buildTryEndLocked(l.Coin)
		if err != nil {
			// Nor ever: the coin does not change. The try is only watched,
			// while its period is held (lateLocked).
			s.logLocked("error", "period %d: try %d cannot be ended and is only watched: %v", l.Period, l.Try, err)
			l.Coin = nil
			return false
		}
		l.End, l.EndRaw = id, hex.EncodeToString(raw)
		s.logLocked("net_try_end", "period %d: try %d is ended by %s, which spends its coin back to the wallet", l.Period, l.Try, short(id))
		if err := s.durableLocked(); err != nil {
			return false
		}
	}
	if s.minedToLocked(ctx, l.End, uint32(s.c.Settlement.ConfirmationDepth)+s.reorgMargin()) {
		s.logLocked("net_try_ended", "period %d: try %d is ended (%s buried); it is no longer watched", l.Period, l.Try, short(l.End))
		return true
	}
	if raw, err := hex.DecodeString(l.EndRaw); err == nil {
		if err := s.submitNetLocked(ctx, raw); err != nil && !chainHolds(err) {
			s.logOnceLocked("net end send "+l.End, "net_try_out", "period %d: the end of try %d (%s) is not with the chain (%v); it is sent again", l.Period, l.Try, short(l.End), err)
		}
	}
	return false
}

// buildTryEndLocked is a transaction spending coin back to its change
// lock, less the settle fee.
func (s *Station) buildTryEndLocked(coin *openRec) ([]byte, string, error) {
	o, err := coin.params()
	if err != nil {
		return nil, "", err
	}
	if o.ChangeLock == nil {
		return nil, "", errors.New("the coin has no change lock")
	}
	var in uint64
	for _, w := range o.Inputs {
		if int(w.Vout) < len(w.Tx.Outputs) {
			in += w.Tx.Outputs[w.Vout].Satoshis
		}
	}
	fee := max(s.cfg.Policy.SettleFeeSat, 1)
	if in < fee+channel.DustSat {
		return nil, "", fmt.Errorf("the coin holds %d sat, too little to spend", in)
	}
	tx := transaction.NewTransaction()
	_, pubs, err := settle.AddWalletInputs(tx, s.cfg.Deriver, o.Inputs)
	if err != nil {
		return nil, "", err
	}
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: in - fee, LockingScript: o.ChangeLock})
	if err := settle.SignWalletInputs(tx, s.cfg.Deriver, o.Inputs, pubs); err != nil {
		return nil, "", err
	}
	return tx.Bytes(), tx.TxID().String(), nil
}

// sendNetProofLocked sends NET_SETTLEMENT for txid of period p when its
// chain gives the transaction with a proof that checks.
func (s *Station) sendNetProofLocked(ctx context.Context, p uint64, txid string) bool {
	id, err := chainhash.NewHashFromHex(txid)
	if err != nil {
		return false
	}
	beef, err := s.cfg.Chain.AtomicBEEF(ctx, *id)
	if err != nil {
		return false
	}
	if _, _, _, err := settle.MinedProof(ctx, beef, id, s.cfg.Chain); err != nil {
		return false
	}
	body, err := (&channel.NetSettlement{Period: p, Beef: beef}).Encode()
	if err != nil {
		return false
	}
	return s.sendLocked(channel.TypeNetSettlement, body) == nil
}

// buildNetLocked builds the next version of this station's net transaction
// of period r: the first asks the wallet for a coin (net plus fees for
// every replacement on it) and keeps it on file as the period's Coin before
// anything spends it; every later version spends the same coin with the
// fee on file. The version is put on file before it leaves: a restart puts
// this very transaction to the chain again (signing is deterministic). An
// error is why no version was built.
func (s *Station) buildNetLocked(ctx context.Context, r *netRec) error {
	p := r.Period
	fee := s.cfg.Policy.SettleFeeSat
	if len(r.Vers) == 0 && r.Used == 0 && s.snap.NetCreditOwn > 0 && r.Sat > 1 {
		// Credit the peer told this station of lowers its first payment
		// that follows: output 0 pays at least 1 sat. Every try of the
		// period pays the same.
		r.Used = min(s.snap.NetCreditOwn, r.Sat-1)
		s.snap.NetCreditOwn -= r.Used
		s.logLocked("net_credit_used", "period %d: %d sat of credit at the peer used: output 0 pays %d of %d sat", p, r.Used, r.out0(), r.Sat)
	}
	if r.Coin == nil {
		if s.cfg.Wallet == nil {
			s.logOnceLocked("net wallet", "error", "net payment: no wallet")
			return ErrConfig
		}
		ins, change, err := s.cfg.Wallet.Inputs(ctx, r.out0()+fee*(1+netMaxBumps))
		if err != nil {
			s.logOnceLocked("net wallet", "error", "wallet: %v", err)
			return err
		}
		r.Coin, r.Fee, r.Bumps = openRecOf(channel.OpenParams{Inputs: ins, ChangeLock: change}), fee, 0
		s.rememberLocked(r.Coin)
		s.logLocked("wallet_coin", "the wallet handed over a coin for the net payment of period %d, try %d (key id %q); every version of the try spends this coin", p, tryOf(r.Try), coinKeyID(ins))
		if err := s.durableLocked(); err != nil {
			return err
		}
	}
	if r.Fee == 0 {
		r.Fee = fee
	}
	coin, err := r.Coin.params()
	if err != nil {
		s.logOnceLocked("net coin", "error", "net coin on file: %v", err)
		return err
	}
	payload, err := netPayload(s, *r)
	if err != nil {
		s.logOnceLocked("net build", "error", "net payload: %v", err)
		return err
	}
	tx, err := settle.BuildNetTx(settle.NetParams{
		Payer: s.cfg.Deriver, Recipient: s.peer, Channel: s.ch, Period: p, Try: r.Try, Payload: payload,
		NetSat: r.out0(), FeeSat: r.Fee, Inputs: coin.Inputs, ChangeLock: coin.ChangeLock,
	})
	if err != nil {
		s.logOnceLocked("net build", "error", "net transaction of period %d (the coin is kept for the next attempt): %v", p, err)
		return err
	}
	id, raw := tx.TxID().String(), hex.EncodeToString(tx.Bytes())
	if r.raw(id) == nil {
		r.Vers = append(r.Vers, netTx{Txid: id, Raw: raw, Try: r.Try})
	}
	r.Txid, r.State, r.Out = id, netSent, false
	s.forgetLocked("net ")
	s.logLocked("net_paid", "period %d: net transaction %s (try %d, version %d, fee %d sat) pays %d sat to the peer's key %q", p, short(id), tryOf(r.Try), len(r.Vers), r.Fee, r.out0(), keys.NetTryKeyID(s.ch, p, r.Try))
	if err := s.durableLocked(); err != nil {
		return err
	}
	_ = s.sentLocked(ctx, r)
	return nil
}

// sentLocked follows a version not yet mined: the one its chain shows
// mined, with a proof that checks against its own headers, makes the
// period mined; otherwise the current version is put to its chain again
// (and looked for once more right after, as a lab chain mines at once). It
// returns the chain's word on it.
func (s *Station) sentLocked(ctx context.Context, r *netRec) error {
	if s.minedVersionLocked(ctx, r) {
		return nil
	}
	err := s.submitCurrentLocked(ctx, r)
	if r.State == netSent {
		s.minedVersionLocked(ctx, r)
	}
	return err
}

// minedVersionLocked makes the period mined when its chain shows one of
// its versions mined with a proof that checks against its own headers.
func (s *Station) minedVersionLocked(ctx context.Context, r *netRec) bool {
	stopped := stoppedTries(r)
	for _, v := range r.Vers {
		if stopped[tryOf(v.Try)] {
			continue // refused for good by the peer: never the payment
		}
		h, root, ok := s.provenLocked(ctx, v.Txid)
		if !ok {
			continue
		}
		if v.Txid != r.Txid {
			s.logLocked("net_adopted", "period %d: version %s is mined, not the current %s", r.Period, short(v.Txid), short(r.Txid))
		}
		if tryOf(v.Try) != tryOf(r.Try) {
			s.logLocked("net_adopted", "period %d: try %d is mined, not the current try %d", r.Period, tryOf(v.Try), tryOf(r.Try))
		}
		r.State, r.Txid, r.Height, r.Block, r.Out, r.Acked = netMined, v.Txid, h, root, true, false
		delete(s.netBackoff, r.Period) // sent at once, also when mined again after a reorg
		s.logLocked("net_mined", "period %d: net transaction %s mined at height %d", r.Period, short(v.Txid), h)
		s.netPutLocked(r)
		return true
	}
	return false
}

// stopped reports whether the peer refused txid for good.
func (r *netRec) stopped(txid string) bool { return slices.Contains(r.Stopped, txid) }

// stoppedTries is the tries of r's Stopped transactions.
func stoppedTries(r *netRec) map[int]bool {
	out := map[int]bool{}
	for _, v := range r.Vers {
		if r.stopped(v.Txid) {
			out[tryOf(v.Try)] = true
		}
	}
	return out
}

// provenLocked reports whether txid is mined with a proof that checks
// against this station's headers, and where.
func (s *Station) provenLocked(ctx context.Context, txid string) (uint32, string, bool) {
	id, err := chainhash.NewHashFromHex(txid)
	if err != nil {
		return 0, "", false
	}
	beef, err := s.cfg.Chain.AtomicBEEF(ctx, *id)
	if err != nil {
		return 0, "", false
	}
	_, h, root, err := settle.MinedProof(ctx, beef, id, s.cfg.Chain)
	if err != nil {
		return 0, "", false
	}
	return h, root.String(), true
}

// submitCurrentLocked puts the current version to this station's chain.
// One the chain refuses for good is handled by netOwnRefusedLocked.
func (s *Station) submitCurrentLocked(ctx context.Context, r *netRec) error {
	raw := r.raw(r.Txid)
	if raw == nil {
		return nil
	}
	err := s.submitNetLocked(ctx, raw)
	switch {
	case chainHolds(err):
		if !r.Out {
			r.Out = true
			s.forgetLocked("net broadcast " + r.Txid)
		}
	case chainRefuses(err):
		return s.netOwnRefusedLocked(ctx, r, err)
	default:
		s.logOnceLocked("net broadcast "+r.Txid, "error", "broadcast net transaction %s (sent again next step): %v", short(r.Txid), err)
	}
	return err
}

// minedLocked checks a mined period's proof again against this station's
// headers at tip: buried netBury blocks it is final; its block gone from
// the headers, the period is back to sent (the chain may mine any of its
// versions again).
func (s *Station) minedLocked(ctx context.Context, r *netRec, tip uint32) {
	root, err := chainhash.NewHashFromHex(r.Block)
	if err != nil {
		return
	}
	switch err := settle.CheckRoot(ctx, s.cfg.Chain, *root, r.Height); {
	case err == nil:
		if s.netBuriedLocked(ctx, s.cfg.Chain, tip, r.Height, *root) {
			r.State = netSettled
			s.logLocked("net_settled", "period %d: net transaction %s at height %d is buried %d blocks: final", r.Period, short(r.Txid), r.Height, tip-r.Height+1)
			s.netPutLocked(r)
		}
	case errors.Is(err, settle.ErrNoVerdict):
	default:
		s.logLocked("net_reorg", "period %d: the block at height %d holding net transaction %s left this station's headers; it is followed again", r.Period, r.Height, short(r.Txid))
		r.State, r.Height, r.Block, r.Out, r.Acked = netSent, 0, "", false, false
		r.TryTip = tip // the re-pay deadline restarts from the tip at which it left the chain
		if e := s.snap.NetEnd; e != nil {
			r.GiveFrom = e.Seen // left mined: its give-up count starts again
		}
		s.netPutLocked(r)
	}
}

// netBuriedLocked reports whether the block at height that commits to root is
// buried netBury blocks. The tip is the header source's word, so a chain
// that can show the blocks on top is asked for them (settle.DepthProver);
// until they are shown nothing is final.
func (s *Station) netBuriedLocked(ctx context.Context, c Chain, tip, height uint32, root chainhash.Hash) bool {
	if tip < height || tip-height+1 < netBury {
		return false
	}
	p, ok := c.(settle.DepthProver)
	if !ok {
		return true
	}
	what := fmt.Sprintf("net depth %d ", height)
	if err := p.ProveDepth(ctx, height, netBury, root); err != nil {
		s.logOnceLocked(what+root.String(), "net_wait", "the header source says tip %d and does not show the %d blocks from height %d on: what they hold is not final: %v", tip, netBury, height, err)
		return false
	}
	s.forgetLocked(what)
	return true
}

// resendNetLocked sends NET_SETTLEMENT for the mined periods the peer has not
// acknowledged (in the ledger and among the recent final ones), oldest
// first, at most netSendsPerStep, each with backoff: once at once, then
// after a sixteenth of a credit window, doubling to half a window.
func (s *Station) resendNetLocked(ctx context.Context, now time.Time) int {
	var due []*netRec
	for _, r := range s.snap.NetDone {
		if r.unacked() {
			due = append(due, r)
		}
	}
	for _, rec := range s.netRecsLocked() {
		if r := s.snap.Net[rec.Period]; r != nil && r.Self && r.State == netMined && !r.Acked && !r.stopped(r.Txid) {
			due = append(due, r)
		}
	}
	sort.Slice(due, func(i, j int) bool { return due[i].Period < due[j].Period })
	if s.netBackoff == nil {
		s.netBackoff = map[uint64]*netBack{}
	}
	cw := enforce.TermsOf(s.c).CreditWindow()
	sent, tried := 0, 0
	for _, r := range due {
		if sent >= netSendsPerStep || tried >= netTriesPerStep {
			return sent
		}
		b := s.netBackoff[r.Period]
		if b != nil && b.txid == r.Txid && now.Before(b.next) {
			continue
		}
		if b == nil || b.txid != r.Txid {
			b = &netBack{txid: r.Txid}
			s.netBackoff[r.Period] = b
		}
		id, err := chainhash.NewHashFromHex(r.Txid)
		if err != nil {
			continue
		}
		tried++
		if len(due) > netTriesPerStep {
			// Not all fit in a step: one its chain does not show waits, so
			// that it never keeps the others from their turn.
			b.next = now.Add(cw / 16)
		}
		beef, err := s.cfg.Chain.AtomicBEEF(ctx, *id)
		if err != nil {
			continue
		}
		// Only a proof leaves: the payee keeps the newest message of a
		// period, so a BEEF without one (the chain un-mined it before these
		// headers noticed) would push out a good proof sent before.
		if _, _, _, err := settle.MinedProof(ctx, beef, id, s.cfg.Chain); err != nil {
			continue
		}
		body, err := (&channel.NetSettlement{Period: r.Period, Beef: beef}).Encode()
		if err != nil {
			continue
		}
		_ = s.sendLocked(channel.TypeNetSettlement, body)
		sent++
		b.next = now.Add(min(cw/16<<min(b.n, 3), cw/2))
		b.n++
	}
	return sent
}

// netResendBoundLocked is when this station stops sending its close
// notices: stale_windows plus one credit window after the end of the final
// period, or after the latest time a close records its final period (two
// credit windows after the peer was told), whichever is later. A close naming the
// contract's last period needs no agreement (record takes the last period
// as final either way), so a close set after the contract ended does not
// move the bound. ok is false when there is no such period.
func (s *Station) netResendBoundLocked() (time.Time, bool) {
	n := s.finalPeriodLocked()
	if n == 0 {
		return time.Time{}, false
	}
	_, end, err := summary.PeriodBounds(s.c, n)
	if err != nil {
		return time.Time{}, false
	}
	terms := enforce.TermsOf(s.c)
	if cl := s.snap.NetClose; cl != nil && cl.Period < lastPeriod(s.c) {
		if at, err := canon.ParseTime(cl.since()); err == nil && at.Add(2*terms.CreditWindow()).After(end) {
			end = at.Add(2 * terms.CreditWindow())
		}
	}
	return end.Add(terms.StaleHold() + terms.CreditWindow()), true
}

// netOwnRefusedLocked handles this station's chain refusing its own current
// net transaction of period r for good. Every version spends the period's
// one coin, so at most one mines.
//
// A conflict (an input spent by another transaction): when another version
// is held by the chain, that one becomes current; otherwise the period
// stays as it is (a version may be the spender, or the chain view is
// wrong). No version ever spends another coin.
//
// Any other refusal: the next step builds a replacement on the same coin
// with the fee raised by settle_fee_sat (at most netMaxBumps times).
//
// It returns why, or, for a conflict, the outcome of another version whose
// broadcast got no verdict: the chain may hold that one.
func (s *Station) netOwnRefusedLocked(ctx context.Context, r *netRec, why error) error {
	if chainConflicts(why) {
		out := why
		for _, v := range r.Vers {
			if v.Txid == r.Txid || tryOf(v.Try) != tryOf(r.Try) {
				continue
			}
			switch err := s.submitNetLocked(ctx, r.raw(v.Txid)); {
			case chainHolds(err):
				s.logLocked("net_adopted", "period %d: the chain refuses net transaction %s (%v) and holds version %s: that one is current",
					r.Period, short(r.Txid), why, short(v.Txid))
				r.Txid, r.Out = v.Txid, true
				_ = s.durableLocked()
				return err
			case !chainRefuses(err):
				out = err
			}
		}
		s.logOnceLocked(fmt.Sprintf("net conflict %d", r.Period), "net_conflict", "period %d: the chain says net transaction %s conflicts (%v) and holds no other version; the period stays pending (its coin is the only one it spends)",
			r.Period, short(r.Txid), why)
		return out
	}
	if r.Bumps >= netMaxBumps {
		s.logOnceLocked(fmt.Sprintf("net bumps %d", r.Period), "net_conflict", "period %d: the chain refuses net transaction %s (%v); its fee was raised %d times already, so it is sent as it is",
			r.Period, short(r.Txid), why, r.Bumps)
		return why
	}
	r.Bumps++
	r.Fee += s.cfg.Policy.SettleFeeSat
	s.logLocked("net_replaced", "period %d: the chain refuses net transaction %s (%v); a replacement on the same coin with a fee of %d sat is built",
		r.Period, short(r.Txid), why, r.Fee)
	r.State, r.Out = netOwe, false
	s.forgetLocked("net ")
	_ = s.durableLocked()
	return why
}

// submitNetLocked puts a net transaction in raw bytes to this station's
// chain (in the lab, mining netBury blocks when it is taken now).
func (s *Station) submitNetLocked(ctx context.Context, raw []byte) error {
	if raw == nil {
		return errors.New("no transaction")
	}
	if _, err := s.cfg.Chain.Submit(ctx, raw); err != nil {
		return err
	}
	if s.cfg.Policy.MineOnBroadcast {
		_, _ = s.cfg.Chain.Mine(ctx, int(max(s.c.Settlement.ConfirmationDepth, netBury)))
	}
	return nil
}

// peerMsg is a message for the peer on this station's payee half's lane.
type peerMsg struct {
	typ  string
	body []byte
}

func netAckMsg(p uint64, txid string, credit uint64) (peerMsg, bool) {
	id, err := chainhash.NewHashFromHex(txid)
	if err != nil {
		return peerMsg{}, false
	}
	b, err := (&channel.NetAck{Period: p, Txid: *id, CreditSat: credit}).Encode()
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

// receive checks the proofs the peer sent for the periods it pays. One
// that checks against this station's headers, for a transaction with the
// period's shape, makes the period mined: the ledger is saved, then the
// message leaves the inbox, then NET_ACK goes. One the headers give no
// verdict on yet stays in the inbox for the next step. One that does not
// check is answered NET_REFUSED and dropped; one without a proof (an
// unmined transaction) is dropped. A proof for a period already final with
// the same transaction is acknowledged again (the peer missed the first
// NET_ACK); for one mined and not final it is checked like the first, and
// one that checks in another block (the first left the chain) moves the
// period there.
func (sv Sovereign) receive(ctx context.Context) {
	q := sv.Paid
	q.mu.Lock()
	type entry struct {
		key, beef string
		period    uint64
	}
	var inbox []entry
	for k, b := range q.snap.NetInbox {
		p, ok := netInboxPeriod(k)
		if !ok {
			delete(q.snap.NetInbox, k)
			continue
		}
		inbox = append(inbox, entry{k, b, p})
	}
	q.mu.Unlock()
	if len(inbox) == 0 {
		return
	}
	sort.Slice(inbox, func(i, j int) bool {
		if inbox[i].period != inbox[j].period {
			return inbox[i].period < inbox[j].period
		}
		return inbox[i].key < inbox[j].key
	})

	type paid struct {
		period uint64
		txid   string
		height uint32
		root   string
		try    int
		used   uint64
	}
	var msgs []peerMsg
	var done []entry
	var proven []paid
	// provenNow: periods a proof of this pass pays; any other proof of one
	// waits for the next pass, which takes it as a further try.
	provenNow := map[uint64]bool{}
	s := sv.Pays
	s.mu.Lock()
	base := uint64(0)
	if b := s.snap.NetBase; b != nil {
		base = b.Period
	}
	refuse := func(p uint64, txid, reason, why string) {
		s.logOnceLocked(fmt.Sprintf("net refused %d", p), "net_refused", "period %d: the peer's net settlement %s is refused (%s): %s", p, short(txid), reason, why)
		if m, ok := netRefusedMsg(p, txid, reason); ok {
			msgs = append(msgs, m)
		}
	}
	ack := func(p uint64, txid string) {
		if m, ok := netAckMsg(p, txid, 0); ok {
			msgs = append(msgs, m)
		}
	}
	// avail: the peer's credit not yet used by a payment proven in this
	// pass, so two payments proven together never use one credit twice.
	// Dust written off counts: the peer may have used it in a period
	// recorded only after this station had closed (lateFinal).
	avail := satAdd(s.snap.NetCreditPeer, s.snap.NetWrittenOffPeer)
	for _, e := range inbox {
		p := e.period
		if provenNow[p] {
			continue
		}
		beef, err := hex.DecodeString(e.beef)
		if err != nil || len(beef) < 36 {
			done = append(done, e)
			s.logOnceLocked(fmt.Sprintf("net refused %d", p), "net_refused", "period %d: the peer's net settlement is refused: not Atomic BEEF", p)
			continue
		}
		id, _ := chainhash.NewHash(beef[4:36])
		txid := id.String()
		r := s.netRecAtLocked(p)
		switch {
		case r == nil && p > base:
			continue // not recorded here yet: kept
		case r == nil:
			done = append(done, e)
			switch paid := s.snap.NetSettled[p]; paid {
			case "":
			case txid:
				ack(p, txid) // the payment, no longer in NetDone: an acknowledgment was lost
				continue
			default:
				// A further try, its proof late (many periods paid at once
				// after an outage): credit as long as the payment is on file.
				// Its own proof is checked first: one that proves nothing
				// costs no look at the chain.
				if c, ok := creditedIn(s.snap.NetCredited, p, 0, txid); ok {
					if m, ok := netAckMsg(p, txid, c.Sat); ok && c.Period == p {
						msgs = append(msgs, m)
					}
					continue
				}
				if _, _, _, err := settle.MinedProof(ctx, beef, id, q.cfg.Chain); err != nil {
					if errors.Is(err, settle.ErrNoVerdict) {
						done = done[:len(done)-1] // kept for the next step
					}
					continue
				}
				old, retry := s.settledRecLocked(ctx, q, p, paid)
				if old != nil {
					retry = s.creditLateLocked(ctx, q, old, beef, id, func(credit uint64) {
						if m, ok := netAckMsg(p, txid, credit); ok {
							msgs = append(msgs, m)
						}
					}, func(reason, why string) { refuse(p, txid, reason, why) })
				}
				if retry {
					done = done[:len(done)-1] // kept for the next step
				}
				if old != nil || retry {
					continue
				}
			}
			// A period no longer held here (past the final periods kept):
			// said, so a payer following a late try stops.
			refuse(p, txid, channel.NetNotHeld, "the period is no longer held here")
			continue
		case r.Self || r.State == netNone:
			done = append(done, e)
			continue
		case (r.State == netSettled || r.State == netMined) && txid != r.Txid:
			// A further try of a period already paid: credit of the peer
			// once it is proven mined and is a try of this period.
			if wait := s.creditLateLocked(ctx, q, r, beef, id, func(credit uint64) {
				if m, ok := netAckMsg(p, txid, credit); ok {
					msgs = append(msgs, m)
				}
			}, func(reason, why string) { refuse(p, txid, reason, why) }); !wait {
				done = append(done, e)
			}
			continue
		case r.State == netSettled:
			done = append(done, e)
			if txid == r.Txid {
				ack(p, txid)
			}
			continue
		}
		tx, h, root, err := settle.MinedProof(ctx, beef, id, q.cfg.Chain)
		switch {
		case errors.Is(err, settle.ErrNoVerdict):
			s.logOnceLocked(fmt.Sprintf("net check %d", p), "net_wait", "period %d: the proof of net transaction %s waits for this station's headers: %v", p, short(txid), err)
			continue
		case r.State == netMined && err != nil:
			done = append(done, e) // a proof into a block gone: the payer sends its current one
			continue
		case errors.Is(err, settle.ErrUnmined):
			done = append(done, e) // not a payment yet: the payer sends the proof once mined
			continue
		case err != nil:
			done = append(done, e)
			refuse(p, txid, netRefusal(err), err.Error())
			continue
		}
		try, err := q.checkNetLocked(*r, tx, r.Sat-min(avail, r.Sat-1))
		if err != nil {
			done = append(done, e)
			if errors.Is(err, settle.ErrNet) {
				refuse(p, txid, netRefusal(err), err.Error())
			} else {
				s.logOnceLocked(fmt.Sprintf("net check %d", p), "error", "period %d: net transaction %s cannot be checked here: %v", p, short(txid), err)
			}
			continue
		}
		var used uint64
		if out := tx.Outputs[0].Satoshis; out < r.Sat {
			used = min(r.Sat-out, avail)
		}
		if r.State == netAwait {
			avail -= used
		}
		done = append(done, e)
		provenNow[p] = true
		proven = append(proven, paid{p, txid, h, root.String(), try, used})
	}
	for _, x := range proven {
		r := s.snap.Net[x.period]
		switch {
		case r == nil:
			continue
		case r.State == netMined && r.Txid == x.txid:
			if r.Height != x.height || r.Block != x.root {
				s.logLocked("net_moved", "period %d: the peer's net transaction %s is mined at height %d now, not %d", x.period, short(x.txid), x.height, r.Height)
				r.Height, r.Block = x.height, x.root
			}
			ack(x.period, x.txid)
			continue
		case r.State != netAwait:
			continue
		}
		r.State, r.Txid, r.Height, r.Block, r.Refused = netMined, x.txid, x.height, x.root, ""
		r.Try, r.Used = x.try, min(x.used, satAdd(s.snap.NetCreditPeer, s.snap.NetWrittenOffPeer))
		open := min(r.Used, s.snap.NetCreditPeer)
		s.snap.NetCreditPeer -= open
		s.snap.NetWrittenOffPeer -= r.Used - open
		delete(s.netBackoff, x.period)
		note := ""
		if r.Used > 0 {
			note = fmt.Sprintf(" (%d sat of the peer's credit used; %d left)", r.Used, s.snap.NetCreditPeer)
		}
		s.logLocked("net_mined", "period %d: the peer's net transaction %s, mined at height %d, pays %d sat to this station's key %q%s", x.period, short(x.txid), x.height, r.out0(), keys.NetTryKeyID(q.ch, x.period, x.try), note)
		s.netPutLocked(r)
		ack(x.period, x.txid)
	}
	// The ledger on file before the inbox forgets what produced it, and
	// both before any acknowledgment leaves.
	err := s.durableLocked()
	s.signalLocked()
	s.mu.Unlock()
	if err != nil {
		return
	}
	q.mu.Lock()
	for _, e := range done {
		if q.snap.NetInbox[e.key] == e.beef {
			delete(q.snap.NetInbox, e.key)
		}
	}
	q.noteInboxLocked()
	q.finishLocked()
	q.mu.Unlock()
	sv.tellPeer(msgs)
}

// checkNetLocked checks the peer's net transaction of period rec on this
// payee half (the half the peer pays on): settle.CheckNetTx against this
// station's own net key of some try of the period (keys.NetTryKeyID, 1 to
// keys.MaxNetTries), the period's payload, and output 0 paying at least
// least (net_sat less the peer's credit, at least 1 sat). It returns the
// try it paid, or why it was refused: a settle.ErrNet error (underpaid when
// output 0 is the token of some try and pays less), or another when this
// station cannot build its own key or payload.
func (s *Station) checkNetLocked(rec netRec, tx *transaction.Transaction, least uint64) (int, error) {
	payload, err := netPayload(s, rec)
	if err != nil {
		return 0, err
	}
	var first error
	for t := 1; t <= netTriesOf(s.c); t++ {
		key, err := keys.PayeeNetTryKey(s.cfg.Deriver, s.peer, s.ch, rec.Period, t)
		if err != nil {
			return 0, err
		}
		err = settle.CheckNetTx(tx, key, max(least, 1), payload)
		if err == nil {
			return t, nil
		}
		if first == nil || errors.Is(err, settle.ErrNetUnderpaid) {
			first = err
		}
	}
	return 0, first
}

// settledRecLocked is final period p as its payment txid, on file past the
// final periods kept, shows it (holding station): the payload of its token
// commits to the period's document and usage root, and its key names the
// try. nil when the peer did not pay it; retry when this station's chain
// does not give the payment now.
func (s *Station) settledRecLocked(ctx context.Context, q *Station, p uint64, txid string) (rec *netRec, retry bool) {
	id, err := chainhash.NewHashFromHex(txid)
	if err != nil {
		return nil, false
	}
	beef, err := s.cfg.Chain.AtomicBEEF(ctx, *id)
	if err != nil {
		return nil, true
	}
	tx, _, _, err := settle.MinedProof(ctx, beef, id, q.cfg.Chain)
	if err != nil || len(tx.Outputs) == 0 {
		return nil, true
	}
	_, pl, err := settle.DecodeTokenLock(*tx.Outputs[0].LockingScript)
	if err != nil {
		return nil, false
	}
	r := &netRec{Period: p, State: netSettled, Txid: txid, Doc: hex.EncodeToString(pl.SummaryHash[:]), Root: hex.EncodeToString(pl.UsageRoot[:])}
	try, err := q.checkNetLocked(*r, tx, 1)
	if err != nil {
		return nil, false
	}
	r.Try = try
	return r, false
}

// creditLateLocked takes a further try of period r, which is paid already
// (holding station): proven mined against this station's headers and a
// try of the period (any amount), its output 0 is credit of the peer,
// counted once per txid, and only once the period is final (buried) and
// the try is not the one that paid; ack is called with the credit for every
// proof of a credited try, so a lost acknowledgment is answered again, and
// refuse with the reason (and why) a try is no credit, so the payer stops
// sending it. It
// reports whether the message waits (for this station's headers, or for
// the period to be final).
func (s *Station) creditLateLocked(ctx context.Context, q *Station, r *netRec, beef []byte, id *chainhash.Hash, ack func(uint64), refuse func(reason, why string)) bool {
	txid := id.String()
	if c, ok := creditedIn(s.snap.NetCredited, r.Period, 0, txid); ok {
		if c.Period == r.Period {
			ack(c.Sat)
		}
		return false
	}
	if r.State != netSettled {
		return true // the payment is final first: a reorganization may yet swap the two
	}
	tx, h, root, err := settle.MinedProof(ctx, beef, id, q.cfg.Chain)
	switch {
	case errors.Is(err, settle.ErrNoVerdict):
		return true
	case err != nil:
		return false
	}
	// Credit is final like a payment: buried netBury blocks first, so a
	// reorganization never takes back a credit already counted.
	if tip, err := q.cfg.Chain.CurrentHeight(ctx); err != nil || !s.netBuriedLocked(ctx, q.cfg.Chain, tip, h, root) {
		return true
	}
	try, err := q.checkNetLocked(*r, tx, 1)
	switch {
	case err != nil && errors.Is(err, settle.ErrNet):
		refuse(netRefusal(err), err.Error())
		return false
	case err != nil:
		return false
	case try == tryOf(r.Try):
		refuse(channel.NetPaidByThisTry, fmt.Sprintf("it is a version of try %d, the try that paid", try))
		return false
	}
	if c, ok := creditedIn(s.snap.NetCredited, r.Period, try, ""); ok {
		refuse(channel.NetTryCredited, fmt.Sprintf("try %d is credited already, by %s", try, short(c.Txid)))
		return false
	}
	sat := tx.Outputs[0].Satoshis
	s.snap.NetCreditPeer += sat
	s.snap.NetCreditTotal += sat
	s.snap.NetCredited = append(s.pruneCreditsLocked(s.snap.NetCredited), netCredit{Period: r.Period, Txid: txid, Sat: sat, Try: try})
	s.addTokenLocked(netToken{Period: r.Period, Txid: txid, Sat: sat, Try: try})
	s.logLocked("net_credit", "period %d: the peer's try %d (%s), mined after the period was paid by %s, is credit of the peer: %d sat; the peer's credit here is now %d sat",
		r.Period, try, short(txid), short(r.Txid), sat, s.snap.NetCreditPeer)
	ack(sat)
	return false
}

// confirm checks again the proof of every period the peer paid that is
// mined and not yet final: buried netBury blocks in this station's headers
// it is final; its block gone from the headers, the period awaits payment
// again, its deadline restarted from the current tip, and NET_REFUSED
// tells the peer.
func (sv Sovereign) confirm(ctx context.Context) {
	s := sv.Pays
	s.mu.Lock()
	tip, err := sv.Paid.cfg.Chain.CurrentHeight(ctx)
	if err != nil {
		s.mu.Unlock()
		return
	}
	for _, rec := range s.netRecsLocked() {
		r := s.snap.Net[rec.Period]
		if r == nil || r.Self || r.State != netMined {
			continue
		}
		root, err := chainhash.NewHashFromHex(r.Block)
		if err != nil {
			continue
		}
		switch err := settle.CheckRoot(ctx, sv.Paid.cfg.Chain, *root, r.Height); {
		case err == nil:
			if s.netBuriedLocked(ctx, sv.Paid.cfg.Chain, tip, r.Height, *root) {
				r.State = netSettled
				s.logLocked("net_settled", "period %d: the peer's net transaction %s at height %d is buried %d blocks: final", r.Period, short(r.Txid), r.Height, tip-r.Height+1)
				s.netPutLocked(r)
			}
		case errors.Is(err, settle.ErrNoVerdict):
		default:
			s.logLocked("net_reorg", "period %d: the block at height %d holding the peer's net transaction %s left this station's headers; awaiting payment again, late from tip %d",
				r.Period, r.Height, short(r.Txid), tip)
			r.State, r.Refused, r.Txid, r.Height, r.Block = netAwait, r.Txid, "", 0, ""
			s.snap.NetCreditPeer += r.Used // the credit it used is not spent
			r.Used, r.Try = 0, 0
			if s.snap.NetTips == nil {
				s.snap.NetTips = map[uint64]uint32{}
			}
			s.snap.NetTips[r.Period] = tip
			s.netPutLocked(r)
		}
	}
	err = s.durableLocked()
	var msgs []peerMsg
	if err == nil {
		msgs = s.refuseAgainLocked(s.now())
	}
	s.signalLocked()
	s.mu.Unlock()
	sv.tellPeer(msgs)
}

// refuseAgainLocked is NET_REFUSED for every period the peer pays that this
// station held as paid and holds as awaiting again (Refused): the first
// refusal may be lost, and the payer, holding it acknowledged, would not
// send its proof again. Each is repeated with the proofs' backoff, oldest
// first, at most netSendsPerStep a step, until a proof checks again.
func (s *Station) refuseAgainLocked(now time.Time) []peerMsg {
	if s.netBackoff == nil {
		s.netBackoff = map[uint64]*netBack{}
	}
	cw := enforce.TermsOf(s.c).CreditWindow()
	var msgs []peerMsg
	for _, rec := range s.netRecsLocked() {
		if len(msgs) >= netSendsPerStep {
			break
		}
		if rec.Self || rec.State != netAwait || rec.Refused == "" {
			continue
		}
		b := s.netBackoff[rec.Period]
		if b != nil && b.txid == rec.Refused && now.Before(b.next) {
			continue
		}
		if b == nil || b.txid != rec.Refused {
			b = &netBack{txid: rec.Refused}
			s.netBackoff[rec.Period] = b
		}
		// Step 2 fails: the proof no longer checks here (proof_failed).
		m, ok := netRefusedMsg(rec.Period, rec.Refused, channel.NetProofFailed)
		if !ok {
			continue
		}
		msgs = append(msgs, m)
		b.next = now.Add(min(cw/16<<min(b.n, 3), cw/2))
		b.n++
	}
	return msgs
}

// control sets the payee half's gate input from this station's header tip.
// Each period that has ended gets its deadline base h_p, the tip at the
// first step at or after its end (NetTips), reconciled or not. A period this
// station's own meters have not read yet gets it once they have, or have got
// no further for SilentHold (meterAt.past): until then the peer cannot see
// it recorded, and pay, whatever it does. A period the
// peer has not paid (recorded and awaiting, or not recorded yet) is stale
// from tip h_p+settle_blocks (the gate throttles). From tip
// h_p+settle_blocks*(1+stale_windows) it lapses (the gate lapses on the
// owed amount) when it is recorded and awaiting, or, fail closed, not
// recorded at all once the meter of either half is closed through it,
// whatever the cause. A base never moves: lowered when the tip falls, it
// would lapse an honest peer once a header source that dipped is back. One
// falsely high tip delays the deadline of the periods first seen at it;
// later periods get their own. With no tip this step nothing of that
// changes, and the gate's input is not fresh. Apart
// from the blocks, when what the latest reconciled summary bills for the
// peer's use falls short of this station's own meter of it beyond
// reconciliation_tolerance_bp (prepay's funded predicate on the payee's
// own meter), the shortfall is held to the same distance from the tip it
// was first seen at (NetShortAt): stale, then lapsed (NetShort). A period
// whose own meter could not be rated throttles until a later one rates.
// Once the final period has ended the gate is closed for good.
func (sv Sovereign) control(ctx context.Context) {
	q := sv.Paid
	now := q.now()
	c := q.Contract()
	sb, sw := contract.SettleBlocksOf(c), contract.StaleWindowsOf(c)
	tip, tipErr := q.cfg.Chain.CurrentHeight(ctx)
	q.mu.Lock()
	if tipErr == nil {
		q.observeTipLocked(ctx, tip, now) // header_stale_sec (headerStaleLocked)
	}
	closedQ := q.netClosedLocked()
	readQ, doneQ := q.meterAt, q.m.Closed()
	nm := q.snap.NetMeter
	if q.netMeterHook != nil {
		nm = q.netMeterHook()
	}
	unrated := len(q.snap.NetUnrated) > 0
	q.mu.Unlock()
	s := sv.Pays
	s.mu.Lock()
	// Fail closed: an unrecorded period lapses at its deadline once the
	// meter of either half is closed through it, whatever keeps it
	// unrecorded (the peer's summary missing, this side's unbuildable,
	// anything else).
	closed := max(closedQ, s.netClosedLocked())
	base := uint64(0)
	if b := s.snap.NetBase; b != nil {
		base = b.Period
	}
	final := s.finalPeriodLocked()
	_, finalEnd, ferr := summary.PeriodBounds(c, max(final, 1))
	ended := ferr == nil && final > 0 && !now.Before(finalEnd)
	stale, lapse, overdue := false, false, uint64(0)
	if tipErr == nil && !ended {
		if s.snap.NetTips == nil {
			s.snap.NetTips = map[uint64]uint32{}
		}
		for m := base + 1; m <= final; m++ {
			_, end, err := summary.PeriodBounds(c, m)
			if err != nil || now.Before(end) {
				break
			}
			h, ok := s.snap.NetTips[m]
			if !ok {
				if len(s.snap.NetTips) >= maxNetOpen {
					break
				}
				if !readQ.read(m, end, doneQ) || !s.meterAt.read(m, end, s.m.Closed()) {
					break
				}
				h = tip
				s.snap.NetTips[m] = h
			}
			r := s.snap.Net[m]
			if r != nil && (r.Self || r.State != netAwait) {
				continue // nothing owed by the peer, or proven
			}
			if uint64(tip) >= uint64(h)+sb {
				stale = true
			}
			if uint64(tip) >= uint64(h)+sb*(1+sw) {
				switch {
				case r != nil:
					lapse, overdue = true, overdue+r.Sat
				case closed >= m:
					lapse = true
				}
			}
		}
	}
	next, _, _ := s.netNextLocked()
	s.finishLocked()
	s.mu.Unlock()
	var short *enforce.Inputs
	if nm != nil {
		in := enforce.Inputs{BestSat: satAdd(nm.Billed, nm.allowed(c.Settlement.ReconciliationToleranceBp)), OwedSat: nm.Own}
		if !enforce.Funded(in) {
			short = &in
		}
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	defer q.finishLocked()
	q.snap.NetNext = next
	// A shortfall is held to the distance of an unpaid period, from the
	// tip it was first seen at: stale settle_blocks above it, lapsed
	// settle_blocks*(1+stale_windows) above it. Cured, the mark clears; a
	// new shortfall counts again.
	var lapseShort *enforce.Inputs
	switch {
	case short == nil:
		if q.snap.NetShortAt != nil {
			q.logLocked("net_short", "the reconciled summaries bill the peer's use within tolerance of this station's own meter again")
		}
		q.snap.NetShortAt = nil
	case q.snap.NetShortAt == nil && tipErr == nil:
		at := tip
		q.snap.NetShortAt = &at
		q.logLocked("net_short", "through period %d the reconciled summaries bill %d sat of the peer's use, this station metered %d sat: short beyond the %d bp tolerance from tip %d (stale %d blocks above it, lapsed %d above)",
			nm.Period, nm.Billed, nm.Own, c.Settlement.ReconciliationToleranceBp, tip, sb, sb*(1+sw))
	}
	if at := q.snap.NetShortAt; short != nil && at != nil && tipErr == nil {
		if uint64(tip) >= uint64(*at)+sb {
			stale = true
		}
		if uint64(tip) >= uint64(*at)+sb*(1+sw) {
			lapseShort = short
		}
	} else if short != nil && q.snap.NetShort != nil {
		lapseShort = short // no tip this step: the lapse stands
	}
	if unrated && tipErr == nil {
		stale = true
	}
	if ended {
		if q.gate.Status().State != enforce.StateClosed {
			q.gate.Close(now)
			q.logLocked("gate", "the final period %d has ended: the gate is closed for good", final)
			q.boardLocked()
		}
		return
	}
	if tipErr == nil {
		q.snap.NetStale, q.snap.NetLapse, q.snap.NetOverdue = stale, lapse, overdue
	}
	if lapseShort != nil && q.snap.NetShort == nil {
		q.logLocked("net_short", "the shortfall stands %d blocks after it was first seen: the gate lapses", sb*(1+sw))
	}
	q.snap.NetShort = lapseShort
	if tipErr == nil {
		// With no tip nothing above was checked: the gate's input grows old,
		// and the gate follows its rule for control that stops.
		q.snap.NetFresh = canon.FormatTime(now)
	}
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
		out = append(out, NetView{Period: r.Period, Pos: r.Pos, Payer: r.Payer, Sat: r.Sat, Doc: r.Doc, State: r.State, Txid: r.Txid,
			Height: r.Height, Raw: r.raw(r.Txid), Acked: r.Acked, Vers: len(r.Vers), Try: tryOf(r.Try), Used: r.Used, WrittenOff: r.WrittenOff})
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

// Close ends this station's link. Under net-settle the close is a process.
// A close notice the peer sent already is adopted first (adoptClose);
// otherwise the final period is the one holding the close time (at most
// the contract's last period). The station sends the peer a close notice
// naming its final period (CLOSE with final_period) at every step until
// the peer's notice names the same period, and the peer adopts it, so both
// stations compute the same document for every period through it; the
// final period is recorded once both notices name it, or two credit
// windows after this station set it. Once every period through it is recorded and
// this station's payments are built (the final one pays whatever change is
// still carried below the minimum), both halves close. Until then later
// Steps carry the close on (Closing reports it). The paying half still
// sends its proofs until the peer acknowledges each (up to the resend
// bound), and the paid half still takes the peer's.
func (sv Sovereign) Close(ctx context.Context, reason string) error {
	if err := sv.Check(); err != nil {
		return err
	}
	if !sv.Pays.Contract().NetSettle() {
		return sv.Pays.Close(ctx, reason)
	}
	if err := sv.AskClose(reason); err != nil {
		return err
	}
	return sv.Step(ctx)
}

// AskClose is the first part of Close: the close goes on file with its
// final period and the peer is told. Nothing is paid and no service is
// called; the station's next steps carry the close on.
func (sv Sovereign) AskClose(reason string) error {
	if err := sv.Check(); err != nil {
		return err
	}
	sv.adoptClose()
	s := sv.Pays
	s.mu.Lock()
	if s.snap.Closed || s.snap.Status != StatusAccepted {
		st := s.snap.Status
		s.mu.Unlock()
		return fmt.Errorf("%w: channel is %s", ErrNotYet, st)
	}
	s.setCloseLocked(reason)
	s.finishLocked()
	s.mu.Unlock()
	s.noticeUnpaired() // saved: the lane sequence the notice used is on file
	return nil
}

// setCloseLocked puts this station's own close on file (payer half), once.
func (s *Station) setCloseLocked(reason string) {
	if cl := s.snap.NetClose; cl == nil || !cl.Own {
		now := s.now()
		n, _ := summary.PeriodOf(s.c, now) // 0 before effective_from
		next, _, _ := s.netNextLocked()
		n = min(max(n, next), lastPeriod(s.c))
		switch {
		case cl == nil:
			s.snap.NetClose = &netClose{At: canon.FormatTime(now), Reason: reason, Period: n, Own: true}
		case n < cl.Period && s.closeFitsLocked(n):
			// A peer's notice adopted before names a later period: this
			// station's own close names its own, and the notices converge.
			cl.move(n, now)
			cl.Reason, cl.Own = reason, true
		default:
			cl.Own, n = true, cl.Period
		}
		s.logLocked("net_close", "closing (%s): the link closes once every period through %d is recorded and paid", reason, n)
	}
}

// closeUnpaired starts the close of a link whose paid half does not exist
// yet (the peer has not proposed it, or it is not taken here): the close
// is put on file and the peer told, over the paying half alone. The link
// closes as any other once it is paired and has reconciled through the
// final period. ErrNotYet while the peer has not accepted the paying half.
func (s *Station) closeUnpaired(reason string) error {
	s.mu.Lock()
	if s.snap.Closed || s.snap.Status != StatusAccepted {
		st := s.snap.Status
		s.mu.Unlock()
		return fmt.Errorf("%w: channel is %s", ErrNotYet, st)
	}
	s.setCloseLocked(reason)
	s.finishLocked()
	s.mu.Unlock()
	s.noticeUnpaired()
	return nil
}

// noticeUnpaired sends the close notice over the paying half alone: at an
// unpaired link's step, and when a close is asked for. It is saved as a
// paired link's step saves it (the lane sequence it used is on file).
func (s *Station) noticeUnpaired() {
	Sovereign{Pays: s}.noticeClose()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.snap.NetClose != nil {
		s.finishLocked()
	}
}

// closeFitsLocked reports whether period p can become the final period of
// a close on this station: within the contract, and not recorded yet, or
// the last period recorded with nothing carried, so that being final
// changes nothing. One that carried a change is given to the next period
// first; a peer that cannot take that one is followed (adoptClose).
func (s *Station) closeFitsLocked(p uint64) bool {
	if p == 0 || p > lastPeriod(s.c) {
		return false
	}
	next, pos, paidPos := s.netNextLocked()
	return p >= next || (p+1 == next && pos == paidPos)
}

// writeOffCarryLocked makes the last period recorded, now the close's final
// one, write off the change below the minimum it carried forward when it
// was recorded, as the peer that recorded it as final did (version 5).
func (s *Station) writeOffCarryLocked() {
	cl := s.snap.NetClose
	next, pos, paidPos := s.netNextLocked()
	if cl == nil || cl.Period+1 != next || pos == paidPos || !pagedContract(s.c) {
		return
	}
	r := s.netRecAtLocked(cl.Period)
	if r == nil {
		return
	}
	r.PaidPos, r.WrittenOff = pos, pos-paidPos
	if b := s.snap.NetBase; b != nil && b.Period == r.Period {
		b.PaidPos = pos
	}
	s.logLocked("net_summary", "period %d, recorded before the close made it final: its carried change of %d sat is written off", r.Period, r.WrittenOff)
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
	// A written-off final period is not the same when it is not final: its
	// change is carried instead (carryAgainLocked), as long as the peer may
	// still move.
	cl := s.snap.NetClose
	return p == lastPeriod(s.c) || (r.Sat == 0 && (r.WrittenOff == 0 || (cl != nil && cl.Moved))) || r.Sat >= s.c.Pricing.MinimumSettlementSat
}

// carryAgainLocked undoes the write-off of period p, the last one recorded,
// which is not the final one after all.
func (s *Station) carryAgainLocked(p uint64) {
	r := s.netRecAtLocked(p)
	if r == nil || r.WrittenOff == 0 {
		return
	}
	r.PaidPos = r.Pos - r.WrittenOff
	s.logLocked("net_summary", "period %d is not the final one any more: its change of %d sat is carried forward again", p, r.WrittenOff)
	r.WrittenOff = 0
	if b := s.snap.NetBase; b != nil && b.Period == p {
		b.PaidPos = r.PaidPos
	}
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
// which the peer then adopts as the later one. A peer that has recorded its
// final period cannot: when it still names it (stands) two credit windows
// after it was told the later one, and it is the last period recorded
// here, this station follows and writes off the change carried there.
// That can be undone (closeMovableLocked) until the close is settled
// (closeSettledLocked): the peer may have moved on the way.
func (sv Sovereign) adoptClose() {
	q := sv.Paid
	q.mu.Lock()
	heard := q.closeHeard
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
	cw := enforce.TermsOf(s.c).CreditWindow()
	switch {
	case cl != nil && len(s.snap.NetReturns) > 0:
		// Credit returned already (v0.11.0 did before the close completed):
		// a later period's payment may use it again.
		s.logOnceLocked("net close returned", "net_close_refused", "the peer's close names period %d; credit was returned after period %d, which stays the final one", n.Period, cl.Period)
		return
	case cl != nil && cl.Moves >= maxCloseMoves:
		s.logOnceLocked("net close moves", "net_close_refused", "the peer's close names period %d; the final period has changed %d times and stays %d", n.Period, cl.Moves, cl.Period)
		return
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
		s.logLocked("net_close", "the peer closes (%s, final period %d): the link closes once every period through %d is recorded and paid", n.Reason, n.Period, p)
	case n.Period < cl.Period:
		if !s.closeFitsLocked(n.Period) {
			next, _, _ := s.netNextLocked()
			if n.Period+1 < next {
				// Recorded past the peer's final period here: the two can no
				// longer make the same one final. A peer that stands records
				// nothing more, so no later period can be reconciled: this
				// station closes through the last one it recorded.
				if cl.Period+1 == next {
					return // it does
				}
				// A silent one may only be cut off, and take the later
				// period once it hears of it: it has to have named its own
				// again (closeGone ends the close when it never does).
				if !cl.after(now, 2, cw) || !cl.after(heard, 1, cw) {
					s.logOnceLocked("net close notice", "net_close", "the peer's close names period %d, which is recorded here already: it is asked to close through %d", n.Period, cl.Period)
					return
				}
				s.logLocked("net_close", "the peer still names period %d and records nothing past it; recorded here through %d, which is this station's final period", n.Period, next-1)
				cl.move(next-1, now)
				s.writeOffCarryLocked()
				break
			}
			if n.Period+1 != next || !cl.after(now, 2, cw) || !cl.stands(heard, now, cw) {
				s.logOnceLocked("net close notice", "net_close", "the peer's close names period %d, which is recorded here already: it is asked to close through %d", n.Period, cl.Period)
				return
			}
			s.logLocked("net_close", "the peer still names period %d and cannot honor %d: both close through %d", n.Period, cl.Period, n.Period)
			cl.move(n.Period, now)
			s.writeOffCarryLocked()
			break
		}
		s.logLocked("net_close", "the peer's close names period %d, before this station's %d: both close through %d", n.Period, cl.Period, n.Period)
		cl.move(n.Period, now)
	default:
		at, err := canon.ParseTime(cl.At)
		if err == nil && !now.After(at.Add(cw)) {
			return // the peer may not have this station's notice yet
		}
		if !s.closeMovableLocked(cl.Period) {
			s.logOnceLocked("net close notice", "net_close_refused", "the peer's close names period %d, after this station's %d, which is recorded here as final already", n.Period, cl.Period)
			return
		}
		s.logLocked("net_close", "the peer's close names period %d, after this station's %d, and the peer cannot honor the earlier one: both close through %d", n.Period, cl.Period, n.Period)
		s.carryAgainLocked(cl.Period)
		cl.move(n.Period, now)
	}
	s.finishLocked()
}

// closeSettledLocked reports whether the peer is known to make the same
// period final, for a close whose final period changed after the peer was
// told another: heard and notice are its last notice and when it came.
func (s *Station) closeSettledLocked(notice uint64, heard time.Time) bool {
	cl, cw := s.snap.NetClose, enforce.TermsOf(s.c).CreditWindow()
	if !cl.Moved || cl.Period >= lastPeriod(s.c) || cl.after(s.now(), closeGiveWindows, cw) {
		return true
	}
	return notice == cl.Period && cl.after(heard, 1, cw)
}

// noticeClose sends the close notice (CLOSE naming the final period), once
// the close is on file, at every step up to the resend bound, then once on
// each new connection (the lane may have been down until past the bound),
// after the close has completed too: either station's notices may be lost, and the
// peer records the final period once this station's notice names it (or
// two credit windows after it set it). Past the bound a peer that names
// another period is answered, twice a credit window and maxCloseAnswers
// times at most: it has to know where this station stands. One that has
// named no period yet is told again twice a credit window for as long as its
// connection is up: the notices may have been lost on a connection that
// never broke.
func (sv Sovereign) noticeClose() {
	var heard time.Time
	var notice uint64
	if q := sv.Paid; q != nil {
		q.mu.Lock()
		heard = q.closeHeard
		if n := q.snap.NetCloseNotice; n != nil {
			notice = n.Period
		}
		q.mu.Unlock()
	}
	s := sv.Pays
	s.mu.Lock()
	defer s.mu.Unlock()
	cl := s.snap.NetClose
	if cl == nil || cl.Period == 0 {
		return
	}
	cw, now := enforce.TermsOf(s.c).CreditWindow(), s.now()
	if bound, ok := s.netResendBoundLocked(); ok && now.After(bound) && s.attaches == s.noticed {
		switch {
		case notice == cl.Period || now.Before(s.noticedAt.Add(cw/2)):
			return
		case notice == 0:
			if !s.connLiveLocked() {
				return
			}
		case s.closeAnswers >= maxCloseAnswers || !heard.After(s.noticedAt):
			return
		default:
			s.closeAnswers++
		}
	}
	if s.durableLocked() != nil {
		return // a restart would not know of the close the peer acts on
	}
	if b, err := (&channel.Close{Reason: channel.ReasonToken(cl.Reason), FinalPeriod: cl.Period}).Encode(); err == nil {
		if s.sendLocked(channel.TypeClose, b) == nil {
			// A notice may leave on a connection that is dead already, so
			// the peer's time to answer starts again on a new one, until
			// the final period is recorded: when less than one window of it
			// is left, and maxCloseRestarts times at most.
			next, _, _ := s.netNextLocked()
			switch {
			case cl.Told == "":
				cl.Told = canon.FormatTime(now)
			case s.attaches != s.noticed && next <= cl.Period && cl.Restarts < maxCloseRestarts && cl.after(now, 1, cw):
				cl.Told = canon.FormatTime(now)
				cl.Restarts++
			}
			s.noticed, s.noticedAt = s.attaches, now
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
	s.closeHeard = s.now()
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

// closeIfPaid closes both halves once a close under way has every period
// through its final one recorded and this station's payments built.
func (sv Sovereign) closeIfPaid(ctx context.Context) {
	q := sv.Paid
	q.mu.Lock()
	heard, notice := q.closeHeard, uint64(0)
	if n := q.snap.NetCloseNotice; n != nil {
		notice = n.Period
	}
	q.mu.Unlock()
	s := sv.Pays
	s.mu.Lock()
	cl := s.snap.NetClose
	if cl == nil || s.snap.Closed {
		s.mu.Unlock()
		return
	}
	next, _, _ := s.netNextLocked()
	pending := !cl.Gone && (next <= cl.Period || !s.closeSettledLocked(notice, heard))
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
	if err := s.Close(ctx, reason); err != nil {
		return
	}
	s.mu.Lock()
	s.creditGrantedLocked() // open credit is returned from here on
	s.mu.Unlock()
	sv.Paid.closePaidHalf(reason)
}

// closePaidHalf closes a net-settle paid half once its payer half has
// closed (idempotent).
func (q *Station) closePaidHalf(reason string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.snap.Closed {
		return
	}
	defer q.finishLocked()
	q.snap.Closed = true
	q.gate.Close(q.now())
	q.logLocked("close", "net-settle half closed (%s): this station's close completed", reason)
	q.boardLocked()
}

// sharesInput reports whether coins a and b spend a common outpoint.
func sharesInput(a, b *openRec) bool {
	if a == nil || b == nil {
		return false
	}
	for _, x := range a.Inputs {
		for _, y := range b.Inputs {
			if x.Tx == y.Tx && x.Vout == y.Vout {
				return true
			}
		}
	}
	return false
}
