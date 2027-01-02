package station

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
	"github.com/bsv-blockchain/go-sdk/wallet"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/lane"
	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/reconcile"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/summary"
)

// Station errors, testable with errors.Is.
var (
	ErrConfig  = errors.New("station: invalid configuration")
	ErrNotYet  = errors.New("station: not in a state that allows this")
	ErrPolicy  = errors.New("station: refused by policy")
	ErrWaiting = errors.New("station: condition not reached")
	// ErrNetSettleDaemon refuses a net-settle contract in a process that
	// runs no Sovereign step (Config.NetSettle), such as bflow-payer and
	// bflow-payee.
	ErrNetSettleDaemon = errors.New("a net-settle contract needs a sovereign station that runs the net settlement step; bflow-payer and bflow-payee do not, so it is refused")
)

// Status values.
const (
	StatusProposed = "proposed"
	StatusAccepted = "accepted"
	StatusRejected = "rejected"
	StatusClosed   = "closed"
	// StatusDead is a payer's accepted contract whose first leg was not
	// under way within Policy.FirstLegWindow: the payee has dropped it or
	// soon will, so nothing more is paid into it.
	StatusDead = "dead"
)

// Policy holds a station's parameters. None is a commercial term: the
// deposit, fees, headroom and roll margin are where an operator's treasury,
// value shaping and pricing plug in; the defaults are example values.
type Policy struct {
	// Payer: one leg's numbers (the DepositPolicy seam).
	DepositSat, SettleFeeSat, RefundFeeSat, FundingFeeSat uint64
	// RefundBlocks: a leg's refund lock time is the tip plus this.
	RefundBlocks uint32
	// FirstLegWindow: the payer asks its wallet for the first leg, and sends
	// that leg's funding, only this long after the contract was accepted.
	// It must stay safely below the payee's Limits.UnfundedTTL, after which
	// the payee drops a contract with no funded leg (default
	// DefaultUnfundedTTL / 2).
	FirstLegWindow time.Duration
	// InitialSpendSat: the payer's spend estimate before any period has been
	// reconciled (sizes the opening, pure-headroom commitment). The default
	// makes the opening headroom the whole prepay_cap_sat: prepaid
	// credit costs the payer nothing it does not use (settlement pays the
	// settled floor and unused credit returns), and a smaller opening
	// throttles a consumer whose first period costs more than it.
	InitialSpendSat uint64
	// HeadroomPeriods: the payer's headroom is this many periods of recent
	// spend plus the tolerance on the settled floor, within prepay_cap_sat
	// (the HeadroomPolicy seam; default lookahead_periods + 2).
	HeadroomPeriods uint64

	// Reanchor: the payer answers the payee's SETTLE_INTENT with a
	// cooperative re-anchor (docs/protocol.md "Cooperative re-anchor"): the
	// settlement carries the rest of the deposit into the next leg, and no
	// funding transaction is sent. Off, or when a re-anchor cannot be made
	// or is given up, the next leg is funded with new coin.
	Reanchor bool
	// ReanchorWait is how long either side waits for the other's next
	// re-anchor message before it gives the re-anchor up (default 30 s).
	ReanchorWait time.Duration
	// PrepaidLink: the payer is a half of a prepaid link between two
	// stations, run by a Host (Neighbor.Prepay): it opens its next leg ahead
	// of need, by blocks and by what it spends, and keeps a close the payee
	// asked for until it is done.
	PrepaidLink bool
	// RollHold: a payer whose next leg has just been funded signs nothing
	// on the leg before it for this long (default 5 s), waiting for the
	// payee's LEG_SETTLED: the payee settles that leg, and counts nothing
	// more on it, as soon as it has verified the new leg's funding. A
	// commitment signed on the old leg in between would be refused, and
	// would keep the payer from moving to the new leg before the
	// settlement is mined (channel.Payer.LeaveLeg).
	RollHold time.Duration
	// ReanchorCapPct bounds what a payer carries into a re-anchor: the
	// settlement's output 1, as a percentage of DepositSat (default 10, at
	// most 100). That amount sits in a 2-of-2 whose refund the payer holds
	// only for the settlement it built; a payee that signs its half again
	// leaves it movable only with the payee's signature. Above the cap the
	// payer does not re-anchor: the leg is settled and a new leg is funded.
	ReanchorCapPct uint64

	// Payee.
	// RefuseReanchor: the payee signs no re-anchor (it answers nothing; the
	// payer then funds its next leg).
	RefuseReanchor bool
	// CreditFeePerKB: the fee rate of a credit refund, the unused prepaid
	// credit a payee returns to the payer when it settles a leg itself or
	// the channel closes, in sat per 1000 bytes (default
	// DefaultCreditFeePerKB, at most channel.MaxCreditFeePerKB). The payee
	// pays it from its own share where that covers it.
	CreditFeePerKB  uint64
	SafetyBlocks    uint32 // refund-safety margin, trigger and Accept alike (default 1)
	MinRefundBlocks uint32 // channel.PayeePolicy.MinRefundBlocks (default there)
	BanBudget       uint32
	RollMarginSat   uint64 // deposit trigger margin (default 2 * prepay_cap_sat)
	KeyWindow       int    // settlement keys per pushed window (default lane.DefaultKeyWindow)
	// AcceptContract decides a CONTRACT_PROPOSE after the station's own
	// checks: "" accepts; otherwise a reason and an optional counter.
	AcceptContract func(c *contract.Contract) (reason string, counter *contract.Contract)
	// MeterServes reports why the channel's configured meter cannot serve
	// contract c (nil: it can). Asked when a station is made or restored, so
	// that a channel nothing counts is never listed as funded; the daemon
	// that reads the meter keeps it current (Station.SetNoMeter).
	MeterServes func(c *contract.Contract) error
	// AcceptCounter decides whether a payer takes a counter-proposal that
	// passed the fixed checks (same channel, parties and arrangement; every
	// pinned schedule held). Nil takes only a counter
	// whose pricing, segments and enforcement equal the proposal's: a
	// different rate schedule or harsher terms is a commercial choice the
	// payer's operator makes here (the pricing seam).
	AcceptCounter func(proposal, counter *contract.Contract) bool
	// SubjectAllowed decides, on a payee server, whether a proposal may name
	// subject (the subject ownership seam: the broker's record of which
	// identity may pay for which consumer, publisher or link; Owners.Allowed
	// reads it from a file or service). False refuses the proposal as
	// subject_not_owned. Nil: a gateway-v1 subject must be the payer's
	// identity key; other subjects are refused only while another payer's
	// open channel holds them. Either way a subject another payer's open
	// channel holds is refused (subject_held).
	SubjectAllowed func(c *contract.Contract, subject string) bool

	// Both.
	Grace time.Duration // a period closes at its end plus Grace (default 2s)
	// SettleDelay, when more than Grace, is how long after its end a
	// period waits for its own source's record (a reading ending at or
	// after the period's end) before it closes without it. With the record
	// in, it closes at its end plus Grace. For a meter fed through a
	// delayed path (an aggregator scraped every 15 s): a period closed
	// before its record is in pushes that use into the next period, and
	// every period then differs from the peer's. It delays only the
	// period's close and summary; the gate is decided on the live meter.
	// 0: close at its end plus Grace (no wait).
	SettleDelay time.Duration
	// SettleDelayCapped marks SettleDelay as a default, not a choice: a
	// contract whose period is not more than twice it gets half its period
	// instead (CappedDelay), so a short period works without the flag.
	// Without it a SettleDelay not under the period is refused.
	SettleDelayCapped bool
	// MeterLagPeriods is how many whole periods after its end the meter's
	// source ships a period's record: the 1BSV listener in channel mode
	// (aligned and stamped, "lagged") shipped each period's record at the
	// next period's end, so 1. Listeners with -meter-grace ship it
	// at the period's end plus that grace; 1 stays safe, as the wait ends
	// once the record is in (Reached). A period waits this many periods plus
	// SettleDelay for its own record; with the record in, it closes at its
	// end plus Grace. Without the lag a lagged record always lands after
	// its period closed, is booked into the next (said: late_record), and
	// the payee's cumulative trails the peer's by one period's use. At most
	// MaxMeterLagPeriods. 0: the source ships at the period's end.
	MeterLagPeriods uint64
	// PeerLagPeriods is the peer's MeterLagPeriods: its summary for a
	// period is expected that many periods after the period's end (a payer
	// facing a payee on the 1BSV edge's usage tee: 1). Until then an own
	// summary waiting for the peer's is not "behind": the step commitment is
	// not held for it and it is not sent again (resendAheadLocked). At most
	// MaxMeterLagPeriods. 0: the peer's is expected at once.
	PeerLagPeriods uint64
	// PeerSettleDelay is the peer's SettleDelay: a period whose record is
	// late waits that long past its lag before the peer closes it, so its
	// summary is due that much later too (peerDueLocked).
	PeerSettleDelay time.Duration
	// PeerSettleDelayCapped marks PeerSettleDelay as a default, capped
	// at half the contract's period as SettleDelayCapped is.
	PeerSettleDelayCapped bool
	// AwaitPayeeOff (payer only) applies the payee's off marks (its
	// summaries' off_channel): this side's own counter cannot tell a
	// period the edge served off the channel. Each period's close waits for
	// the payee's summary of it until that is overdue (payeeOverdueLocked),
	// and first takes back, per key, what this side counted for a marked
	// subject in a marked period above the payee's leaf for it: from the
	// open period, or, for a mark that came after its period closed, from
	// the channel-local cumulative (once per period and subject). Needs
	// PeerLagPeriods of at least 1. bflow-payer sets it with a usage-tee
	// meter.
	AwaitPayeeOff bool
	// CatchUpPeriods: at most this many periods are closed and signed in
	// one step (default DefaultCatchUpPeriods), or StepInterval's periods
	// plus one when that is more (so a backlog always shrinks), so a
	// station started long after its window opened catches up over several
	// steps and its handlers are not held off for the whole catch-up.
	CatchUpPeriods int
	// StepInterval: how often the station is stepped (its daemon's step),
	// for the bound above; 0 when unknown.
	StepInterval time.Duration
	// Retain is how long evidence is kept above the floor of the channel's
	// specification (section 4.6, collect.go): its zero value collects at
	// the floor; Retention{Forever: true} keeps everything.
	Retain Retention
	// CollectEvery is how often the evidence collector runs
	// (DefaultCollectEvery when 0; never when negative).
	CollectEvery time.Duration
	// ReorgMargin is the blocks past confirmation_depth a settling
	// transaction must be buried before its periods are collected
	// (DefaultReorgMargin when 0; never below MinReorgMargin).
	ReorgMargin     uint32
	MineOnBroadcast bool // lab: mine confirmation_depth blocks after each broadcast (net: at least 6)
}

// DefaultCreditFeePerKB is Policy.CreditFeePerKB's default (bflow-sweep's
// default rate).
const DefaultCreditFeePerKB = 100

// CappedDelay is a settle delay for a contract of the given period: d,
// or, when d is a default (capped) and not under half the period, half the
// period. A default of 30 s and a period of 5 s give 2.5 s; a period of
// 60 s or more keeps 30 s.
func CappedDelay(d time.Duration, capped bool, period time.Duration) time.Duration {
	if capped && d > period/2 {
		return period / 2
	}
	return d
}

// settleDelay is SettleDelay for the station's contract.
func (s *Station) settleDelay() time.Duration {
	return CappedDelay(s.cfg.Policy.SettleDelay, s.cfg.Policy.SettleDelayCapped, s.c.Period())
}

// peerSettleDelay is PeerSettleDelay for the station's contract.
func (s *Station) peerSettleDelay() time.Duration {
	return CappedDelay(s.cfg.Policy.PeerSettleDelay, s.cfg.Policy.PeerSettleDelayCapped, s.c.Period())
}

// DefaultReanchorCapPct is Policy.ReanchorCapPct's default.
const DefaultReanchorCapPct = 10

// ReanchorCapSat is the most a re-anchor may carry into its next leg.
func (p Policy) ReanchorCapSat() uint64 {
	pct := p.ReanchorCapPct
	if pct == 0 {
		pct = DefaultReanchorCapPct
	}
	if pct >= 100 {
		return p.DepositSat
	}
	return satMul(p.DepositSat, pct) / 100
}

func (p *Policy) defaults(c *contract.Contract) {
	if p.DepositSat == 0 {
		p.DepositSat = 100_000
	}
	if p.SettleFeeSat == 0 {
		p.SettleFeeSat = 300
	}
	if p.RefundFeeSat == 0 {
		p.RefundFeeSat = 200
	}
	if p.FundingFeeSat == 0 {
		p.FundingFeeSat = 100
	}
	if p.RefundBlocks == 0 {
		p.RefundBlocks = 144
	}
	if p.FirstLegWindow <= 0 {
		p.FirstLegWindow = DefaultUnfundedTTL / 2
	}
	if p.SafetyBlocks == 0 {
		p.SafetyBlocks = 1
	}
	if p.ReanchorWait <= 0 {
		p.ReanchorWait = 30 * time.Second
	}
	if p.RollHold <= 0 {
		p.RollHold = 5 * time.Second
	}
	if p.ReanchorCapPct == 0 {
		p.ReanchorCapPct = DefaultReanchorCapPct
	}
	if p.KeyWindow <= 0 {
		p.KeyWindow = lane.DefaultKeyWindow
	}
	if p.Grace <= 0 {
		p.Grace = 2 * time.Second
	}
	if p.CatchUpPeriods <= 0 {
		p.CatchUpPeriods = DefaultCatchUpPeriods
	}
	p.CreditFeePerKB = min(p.CreditFeePerKB, channel.MaxCreditFeePerKB)
	if p.CreditFeePerKB == 0 {
		p.CreditFeePerKB = DefaultCreditFeePerKB
	}
	if c != nil {
		if p.HeadroomPeriods == 0 {
			p.HeadroomPeriods = c.Settlement.LookaheadPeriods + 2
		}
		if p.RollMarginSat == 0 {
			p.RollMarginSat = 2 * c.Settlement.PrepayCapSat
		}
		if p.InitialSpendSat == 0 {
			// HeadroomPeriods of it are the whole cap (rounded up; the
			// headroom is capped at prepay_cap_sat).
			p.InitialSpendSat = (c.Settlement.PrepayCapSat + p.HeadroomPeriods - 1) / p.HeadroomPeriods
		}
	}
}

// Config configures a station.
type Config struct {
	Role    contract.Role
	Deriver keys.Deriver // the station's identity and keys (payer; payee as key holder)
	// Contract is the payer's proposal; a payee learns it from
	// CONTRACT_PROPOSE (NewPayee).
	Contract  *contract.Contract
	Schedules map[string]*summary.Schedule
	Chain     Chain
	// Wallet: a payer's leg funding; a payee's coin for an owed credit
	// return the channel's own tokens and credit change do not cover.
	// Optional for a payee: without one such a return waits.
	Wallet Wallet
	// NewWallet, when set and Wallet is not, gives each station of a
	// server its own wallet (a RecordedWallet keeps its record in that
	// channel's state file).
	NewWallet func() Wallet
	// WalletBudgetSat, when not 0, is the most the payer's wallet will be
	// asked for in this run (a real wallet's budget). A budget below one
	// leg's need (Policy.LegNeedSat) could never fund a leg: the station is
	// refused at start.
	WalletBudgetSat uint64
	// ClearWalletHold, when set, is the key id of the wallet hold in the
	// state file that Restore is to drop (an operator has looked into the
	// payment that may exist at that key). A payer's Restore refuses a value
	// that is not the key id of the hold on file, and refuses it when there
	// is no hold; a payee server's (NewServer) clears it in the one channel
	// that holds it and refuses a key id no channel holds. The amount asked
	// so far stays counted.
	ClearWalletHold string
	StatePath       string // "" keeps state in memory only
	Now             func() time.Time
	Policy          Policy
	// Board publishes the payee's gate (enforce.Board); Escalator is its
	// durable path.
	Board     *enforce.Board
	Escalator enforce.Escalator
	Lane      lane.Limits
	// Session is the lane's session mode: lane.SessionBRC103 (the default
	// for "") carries every envelope on a BRC-103 mutually authenticated
	// session whose peer key must be the contract's counterparty;
	// lane.SessionPlain is the bare loopback lane. BRC-103 needs a deriver
	// with a session wallet (keys.LocalDeriver.SessionWallet).
	Session   string
	Limits    Limits        // payee server admission bounds (defaults in Limits)
	Freshness time.Duration // lane freshness window (default lane.DefaultFreshness)
	// Terms holds the agreement documents this station has, by SHA-256
	// (LoadTerms). A version 5 contract that names a document not held is
	// neither proposed nor accepted (ErrTermsNotHeld).
	Terms TermStore
	// Log receives report events as they happen (optional).
	Log func(role contract.Role, channel string, e Event)
	// NetSettle declares that the process runs a Sovereign step for each
	// net-settle channel (contract v4 discipline net-settle). A net-settle
	// half has no legs and no commitments: without the sovereign step
	// nothing pays it and its gate has no control input, so a station
	// without NetSettle refuses a net-settle contract (ErrConfig).
	NetSettle bool
}

// Station is one side of one channel: a payer (consumer, publisher, or a
// sovereign station paying for the direction it receives) or a payee
// (operator, router, or the station paid). Safe for concurrent use: one lock
// per channel.
type Station struct {
	mu   sync.Mutex
	cfg  Config
	role contract.Role
	// holdCleared: a payee's Restore cleared the wallet hold
	// Config.ClearWalletHold names.
	holdCleared bool
	// kwPre: the next settlement key window, derived off the lock by
	// prederiveKeysLocked; kwBusy while a derivation runs.
	kwPre  *lane.KeyWindow
	kwBusy bool

	// own is the policy as configured, before defaults: a version 3 or 4
	// contract's party limits (limitsFor). Under version 5, capBp,
	// fresh, disputeAfter and headerStale are the contract's
	// reanchor_cap_bp, freshness_sec, dispute_after_flags and
	// header_stale_sec (nil and 0 otherwise), and the policy's SafetyBlocks,
	// MinRefundBlocks and BanBudget hold its other three.
	own          Policy
	capBp        *uint64
	fresh        time.Duration
	disputeAfter int
	headerStale  time.Duration
	// hdr follows the header tip for header_stale_sec.
	hdr headerWatch

	c     *contract.Contract
	cb    []byte
	hash  [32]byte
	ch    keys.ChannelID
	self  *ec.PublicKey
	peer  *ec.PublicKey
	sched map[string]*summary.Schedule

	payer *channel.Payer
	payee *channel.Payee
	m     *meter.Meter
	rec   *reconcile.Reconciler
	gate  *enforce.Gate
	trig  map[uint32]*settle.Trigger

	ops  []op
	snap snapshot

	conn *lane.Conn // where this station sends
	// attachedAt is when conn was attached (payeeOverdueLocked); attaches
	// counts the connections attached.
	attachedAt time.Time
	attaches   uint64
	// linkUp is the link's up-time summed over its connections, as sampled
	// by linkUpLocked at upAt; dueN is the period whose payee summary was
	// last found due and dueUp linkUp then (payeeOverdueLocked).
	linkUp time.Duration
	upAt   time.Time
	dueN   uint64
	dueUp  time.Duration
	// peerDeltas holds the payee's volume by key of the last
	// summary.OffWindow reconciled periods (payer, AwaitPayeeOff), derived
	// from its signed cumulatives (payeeVolumes): what an off mark arriving
	// after its period was reconciled is applied against.
	peerDeltas map[uint64]map[string][]uint64
	// peerCum is the payee's cumulatives by key as of the last reconciled
	// period (payer, AwaitPayeeOff): the base its next volumes are derived
	// from. At most reconcile.MaxStateKeys keys.
	peerCum  map[string][]uint64
	inConn   *lane.Conn // the connection of the message being handled
	replay   *lane.Replay
	verifier lane.Verifier
	results  map[uint64]*reconcile.Result

	replaying bool
	replayAt  time.Time
	// tee: a payee's complete tee, the verify-only agent's input.
	tee *teeLog

	sent, handled uint64
	changed       chan struct{}
	lastErr       error
	said          map[string]string // logOnceLocked: the last line per site
	// fundedAt: payer, when a leg was seen funded to depth (this run only).
	fundedAt map[uint32]time.Time
	// fundedSent: payer, when CHANNEL_FUNDED of a leg was last sent.
	fundedSent map[uint32]time.Time
	// sendHook, when set, sees each message type before it is queued (tests).
	sendHook func(typ string)
	// sendDrop, when set and true for a message type, loses that message
	// after it is sealed (tests: a peer that hears nothing).
	sendDrop func(typ string) bool
	// closeDrop, when set and true, loses the summary sent as a period
	// closes (tests).
	closeDrop func() bool
	// sendTap, when set, takes each message instead of the lane (tests: a
	// model lane); true means it was taken.
	sendTap func(typ string, body []byte) bool
	// settledUnsent: a LEG_SETTLED was not sent because the state could not
	// be saved; the next step that saves it sends it.
	settledUnsent bool
	// tipRead: this process has read a header tip.
	tipRead bool
	// netBackoff (net-settle payer half): each period's NET_SETTLEMENT
	// resend backoff.
	netBackoff map[uint64]*netBack
	// netLateBack: the backoff of each late try's proof, by txid.
	netLateBack map[string]*netBack
	// netRefusedAt (net-settle payer half): when a NET_REFUSED last made a
	// period's proof go again; netRefusedIgnored counts those ignored
	// inside the interval.
	netRefusedAt      map[uint64]time.Time
	netRefusedN       map[uint64]int
	netRefusedIgnored uint64
	// netAsked: paid periods past NetDone whose proof the peer asked for
	// again (askedAgainLocked).
	netAsked map[uint64]bool
	// recCfg is the reconciler's config (a checkpoint's reconciler is
	// built from it).
	recCfg reconcile.Config
	// lastCollect: when the evidence collector last ran (collect.go);
	// netThrough: a net-settle paid half, the periods its payer half
	// found past the floor, which bounds its own collection.
	lastCollect time.Time
	netThrough  uint64
	// netWindowAt: a net-settle paid half, NetSettledAt of its payer half
	// (copied each sovereign step), for its dispute windows.
	netWindowAt map[uint64]string
	// inboxFrom: a net-settle paid half, the lowest period of a proof in
	// its NetInbox (0: none); peerInbox: on the payer half, the paid
	// half's inboxFrom, linked by the first sovereign step. The payer half
	// collects nothing at or after a proof not yet judged.
	inboxFrom atomic.Uint64
	peerInbox *atomic.Uint64
	// collectHook, when set, is called between the checkpoint's write and
	// the state's save (tests: a crash there).
	collectHook func() error
	// saveFail, when set and true, fails the next save (tests).
	saveFail func() bool
	// netReconciled, when set, stands in for the reconciled periods of a
	// net-settle half (tests: a model link without METER_SUMMARY).
	netReconciled func(n uint64) (floor uint64, hash, root [32]byte, ok bool)
	// netClosedHook and netMeterHook, when set, stand in for the period
	// the meter is closed through and the NetMeter on file (tests: the
	// model link).
	netClosedHook func() uint64
	netMeterHook  func() *netMeter
	// saveErr is the last failed save (nil once a save succeeds): while it
	// is set the station's promises are not durable (Info.SaveFailing).
	saveErr error
	// openSeen: payer legs seen "opened" at a step (their CHANNEL_OPEN is
	// resent from the next step until acked).
	openSeen map[uint32]bool
	// pendingSeen: the payer's pending COMMITMENT was already pending at a
	// step (it is resent from the next step until answered).
	pendingSeen bool
	// behindSteps counts consecutive steps taken while behind (payer).
	behindSteps int
	// sentThrough: this side's summaries are sent on this connection
	// through it. A summary goes out only up to sendLimitLocked, inside
	// what the peer keeps, the rest as this side reconciles
	// (flushOwnLocked). In memory: a restart or a new link starts from the
	// last reconciled period.
	sentThrough uint64
	// noticed: attaches when this station's close notice last left, and
	// noticedAt when that was; closeAnswers counts the notices sent past the
	// resend bound to answer a peer that names another period. closeHeard
	// (payee half): when the peer's close notice last came. In memory: a
	// peer names its period again (net.go).
	noticed      uint64
	noticedAt    time.Time
	closeAnswers int
	// closedSends counts the resends of own summaries on a closed half, on
	// one connection; past maxClosedSends the next waits for closedNext.
	closedSends int
	closedNext  time.Time
	// dueLeft is what the last closePeriodsLocked left to close.
	dueLeft dueLeft
	// gateWait: the payer's receive counter was never read (GateMeter).
	gateWait bool
	// noMeter: why the configured meter cannot serve the channel (SetNoMeter).
	noMeter string
	// meterAt: how far the meter has read (downtime.go). lateThrough: the last
	// period this side reported late; lateFrom: when this process last
	// counted the time that its use is not held against the payer (LateUsed).
	meterAt     meterAt
	lateThrough uint64
	saidLate    uint64 // the lateThrough that the log has named
	lateFrom    time.Time
	closeAt     time.Time // when closeWait last counted; zero: not since this connection
	// silence: how long the polls of the meter go unanswered (MeterAnswered).
	silence    Silence
	closeHeard time.Time
	// payerClosed: payee, the payer's CLOSE came while this half could not
	// close yet (a half of a prepaid link then asks for its own, stepLink).
	payerClosed string
	// unpaidSaid: a closed half of a prepaid link has said what it leaves
	// unpaid, unpaidRec sat of it reconciled.
	unpaidSaid bool
	unpaidRec  uint64
	// restored: made from a state file (Restore).
	restored bool
	// closeNoLeg: the close of a paying half needs a leg, and why the
	// last step opened none (the wallet refused, or openHeldLocked).
	closeNoLeg string
	// savedClosed is the hash of the state file last written for a closed
	// half: the same state is not written again.
	savedClosed [sha256.Size]byte
	// askedConn, askedAt, askedN: a payee half of a prepaid link, the
	// connection and time of its last CLOSE and how many it sent there.
	askedConn uint64
	askedAt   time.Time
	askedN    int
	// peerPages holds the peer's pages of periods not all in yet (in
	// memory: the peer sends them again on a new link or a stall).
	peerPages pageCollector
	// resendAt, stallSteps, stallEvery: the reconciled period at the last
	// step, the steps it has not moved since the last resend, and how many
	// such steps the next resend of the unreconciled own summaries waits
	// for (2, doubling to maxStallEvery while nothing moves).
	resendAt uint64
	// netOwedNext, netOwedEvery: when NET_CREDIT_OWED is next sent again,
	// and the wait after that (netcredit.go).
	netOwedNext  time.Time
	netOwedEvery time.Duration
	// netOwedConn: the paid half's connection count (attaches) when
	// NET_CREDIT_OWED was last sent: a new connection sends it again.
	netOwedConn            uint64
	stallSteps, stallEvery int
	// noTee: a kept own summary is being sent again (sendStoredLocked); its
	// body is in the tee already, so the re-sealed copy is not teed.
	noTee bool
	// sums keeps paged summaries out of the state file (pages.go).
	sums sumStore
	// echoedThrough: the highest already reconciled own summary sent again
	// on this connection because the peer sent its own (echoOwnLocked),
	// and when that round of them began.
	echoedThrough uint64
	echoedAt      time.Time
	// reSent: payer, when the re-anchor's message on file was last sent.
	reSent time.Time
	// watchSent: payee, when the re-anchor settlement being followed to
	// depth was last sent to the chain.
	watchSent time.Time
	// gone: a payee station its server expired; it handles and saves
	// nothing more.
	gone bool
	// lastSent is the canonical envelope sendLocked last sealed.
	lastSent json.RawMessage
}

func (cfg *Config) check() error {
	switch {
	case cfg.Deriver == nil:
		return fmt.Errorf("%w: no deriver", ErrConfig)
	case cfg.Chain == nil:
		return fmt.Errorf("%w: no chain (a nil tracker would reach the network)", ErrConfig)
	case len(cfg.Schedules) == 0:
		return fmt.Errorf("%w: no rate schedules", ErrConfig)
	case cfg.Role != contract.RolePayer && cfg.Role != contract.RolePayee:
		return fmt.Errorf("%w: role %q", ErrConfig, cfg.Role)
	case cfg.Policy.ReanchorCapPct > 100:
		return fmt.Errorf("%w: re-anchor cap %d%% of the deposit", ErrConfig, cfg.Policy.ReanchorCapPct)
	}
	mode, err := lane.CheckSession(cfg.Session)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrConfig, err)
	}
	cfg.Session = mode
	if mode == lane.SessionBRC103 {
		if _, ok := cfg.Deriver.(SessionWalleter); !ok {
			return fmt.Errorf("%w: session %s needs a deriver with a session wallet (or session %s)", ErrConfig, lane.SessionBRC103, lane.SessionPlain)
		}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return nil
}

// SessionWalleter is a deriver that also holds its identity as a go-sdk
// wallet, which a BRC-103 session signs with (keys.LocalDeriver).
type SessionWalleter interface {
	SessionWallet() (wallet.Interface, error)
}

// laneAuth is the station's side of a BRC-103 session with peer (nil on a
// listener, which takes any dialer and binds each envelope to the
// session's key).
func (cfg *Config) laneAuth(peer *ec.PublicKey) (lane.Auth, error) {
	sw, ok := cfg.Deriver.(SessionWalleter)
	if !ok {
		return lane.Auth{}, fmt.Errorf("%w: no session wallet", ErrConfig)
	}
	w, err := sw.SessionWallet()
	if err != nil {
		return lane.Auth{}, err
	}
	return lane.Auth{Wallet: w, Peer: peer}, nil
}

// replayConfig is the lane replay window for the session mode: on BRC-103
// the session's nonces replace the envelope nonce window.
func (cfg *Config) replayConfig() lane.ReplayConfig {
	return lane.ReplayConfig{Freshness: cfg.Freshness, Now: cfg.Now, SessionNonces: cfg.Session == lane.SessionBRC103}
}

// newStation builds a station for contract c (validated here).
func newStation(cfg Config, c *contract.Contract) (*Station, error) {
	if err := cfg.check(); err != nil {
		return nil, err
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	role, err := c.RoleOf(cfg.Deriver.IdentityKey())
	if err != nil {
		return nil, err
	}
	if role != cfg.Role {
		return nil, fmt.Errorf("%w: deriver is the contract's %s, configured as %s", ErrConfig, role, cfg.Role)
	}
	if c.NetSettle() && !cfg.NetSettle {
		return nil, fmt.Errorf("%w: %w", ErrConfig, ErrNetSettleDaemon)
	}
	s := &Station{cfg: cfg, role: role, trig: map[uint32]*settle.Trigger{}, results: map[uint64]*reconcile.Result{},
		changed: make(chan struct{}), snap: newSnapshot(), openSeen: map[uint32]bool{}}
	if cfg.StatePath != "" {
		s.sums.dir = sumDir(cfg.StatePath)
	}
	if s.cfg.Wallet == nil && s.cfg.NewWallet != nil {
		s.cfg.Wallet = s.cfg.NewWallet()
	}
	if role == contract.RolePayee {
		s.recordWalletLocked()
		path := ""
		if cfg.StatePath != "" {
			path = teePath(cfg.StatePath)
		}
		s.tee = newTeeLog(path)
	}
	s.own = cfg.Policy
	s.cfg.Policy.defaults(c)
	if b, need := cfg.WalletBudgetSat, s.cfg.Policy.LegNeedSat(); cfg.Role == contract.RolePayer && !c.NetSettle() && b != 0 && b < need {
		return nil, fmt.Errorf("%w: wallet budget %d sat is below one leg's need of %d sat (deposit %d, funding fee %d, change floor %d)",
			ErrConfig, b, need, s.cfg.Policy.DepositSat, s.cfg.Policy.FundingFeeSat, ChangeFloorSat)
	}
	rc := cfg.replayConfig()
	rc.Now = s.now
	s.replay = lane.NewReplay(rc)
	if err := s.setContract(c); err != nil {
		return nil, err
	}
	return s, nil
}

// setContract (re)binds the station to c and builds fresh cores. Called
// before any leg exists (a counter-proposal replaces the proposal).
func (s *Station) setContract(c *contract.Contract) error {
	if c.Arrangement.Mode == contract.ModeSovereign && s.cfg.Session == lane.SessionPlain {
		// A sovereign link is two stations on their own: the BRC-103
		// session is what binds each lane to the peer's identity.
		return fmt.Errorf("%w: a sovereign link needs session %s, not %s (plain is for bound mode only)", ErrConfig, lane.SessionBRC103, lane.SessionPlain)
	}
	// The party limits are computed here and put in force only once every
	// check below has passed: a refused contract changes nothing.
	lim := s.limitsFor(c)
	if d := CappedDelay(s.cfg.Policy.SettleDelay, s.cfg.Policy.SettleDelayCapped, c.Period()); d < 0 || d >= c.Period() {
		return fmt.Errorf("%w: settle delay %s must be at least 0 and under the contract's period %s", ErrConfig, d, c.Period())
	}
	if l := s.cfg.Policy.MeterLagPeriods; l > MaxMeterLagPeriods {
		return fmt.Errorf("%w: meter lag of %d periods, at most %d", ErrConfig, l, MaxMeterLagPeriods)
	}
	if l := s.cfg.Policy.PeerLagPeriods; l > MaxMeterLagPeriods {
		return fmt.Errorf("%w: peer lag of %d periods, at most %d", ErrConfig, l, MaxMeterLagPeriods)
	}
	if s.cfg.Policy.AwaitPayeeOff && s.cfg.Policy.PeerLagPeriods == 0 {
		// The payee's summary of a period comes at least a grace after its
		// end; with no lag the payer would close every period without it.
		return fmt.Errorf("%w: awaiting the payee's off marks needs a peer lag of at least 1 period", ErrConfig)
	}
	if d := CappedDelay(s.cfg.Policy.PeerSettleDelay, s.cfg.Policy.PeerSettleDelayCapped, c.Period()); d < 0 || d >= c.Period() {
		return fmt.Errorf("%w: peer settle delay %s must be at least 0 and under the contract's period %s", ErrConfig, d, c.Period())
	}
	cb, err := c.Encode()
	if err != nil {
		return err
	}
	hash, err := c.Hash()
	if err != nil {
		return err
	}
	ch, err := c.Channel()
	if err != nil {
		return err
	}
	payerKey, err := c.PayerKey()
	if err != nil {
		return err
	}
	payeeKey, err := c.PayeeKey()
	if err != nil {
		return err
	}
	sched := map[string]*summary.Schedule{}
	refs := []string{c.Pricing.RateScheduleRef}
	for _, sg := range c.Segments {
		refs = append(refs, sg.RateScheduleRef)
	}
	for _, r := range refs {
		sc, ok := s.cfg.Schedules[r]
		if !ok {
			return fmt.Errorf("%w: rate schedule %s not held", ErrPolicy, r)
		}
		if err := sc.CheckContract(c); err != nil {
			return err
		}
		sched[r] = sc
	}
	mc := meter.Config{Contract: c, Now: s.cfg.Now}
	if !pagedContract(c) {
		mc.MaxKeys = summary.MaxMeterLeaves // versions 3 and 4: one message a period
	}
	// As many as one step closes, and what a payer holds open at most while
	// its payee is away: a station behind reads on while it closes.
	mc.MaxAhead = payerMaxAhead
	m, err := meter.New(mc)
	if err != nil {
		return err
	}
	recCfg := reconcile.Config{Contract: c, Schedules: sched, DisputeThreshold: lim.disputeAfter}
	rec, err := reconcile.New(recCfg)
	if err != nil {
		return err
	}
	var (
		payer *channel.Payer
		payee *channel.Payee
		gate  *enforce.Gate
	)
	if s.role == contract.RolePayer {
		if payer, err = channel.NewPayer(c, s.cfg.Deriver); err != nil {
			return err
		}
	} else {
		pol := channel.PayeePolicy{
			MinRefundBlocks: lim.minRefund, SafetyBlocks: lim.safety,
			BanBudget: lim.ban, ReanchorCapBp: lim.capBp, Now: s.now,
		}
		if payee, err = channel.NewPayee(c, nil, s.cfg.Deriver, pol); err != nil {
			return err
		}
		if gate, err = newGateFor(c, s.cfg.Escalator, s.now); err != nil {
			return err
		}
	}
	s.applyLimitsLocked(lim)
	s.recCfg = recCfg
	s.c, s.cb, s.hash, s.ch, s.sched, s.m, s.rec = c, cb, hash, ch, sched, m, rec
	s.peerDeltas, s.peerCum = nil, nil
	if s.role == contract.RolePayer {
		s.self, s.peer, s.payer = payerKey, payeeKey, payer
		return nil
	}
	s.self, s.peer, s.payee, s.gate = payeeKey, payerKey, payee, gate
	return nil
}

// newGateFor is a payee's gate for contract c.
func newGateFor(c *contract.Contract, esc enforce.Escalator, now func() time.Time) (*enforce.Gate, error) {
	ch, err := c.Channel()
	if err != nil {
		return nil, err
	}
	payerKey, err := c.PayerKey()
	if err != nil {
		return nil, err
	}
	cfg := enforce.GateConfig{
		Channel: ch.String(), Payer: keys.PubKeyHex(payerKey), Schema: c.Arrangement.LeafSchema,
		Subjects: append([]string(nil), c.Arrangement.Subjects...), Terms: enforce.TermsOf(c),
		Escalator: esc, Now: now, HoldStop: !c.NetSettle(),
	}
	if c.NetSettle() {
		// The control input is the net transactions: last fresh at the end
		// plus grace of the oldest period not yet seen settled (net.go), and
		// stale one credit window after that.
		cfg.StaleAfter = cfg.Terms.CreditWindow()
	}
	g := enforce.NewGate(cfg)
	g.SetPrepayCap(c.Settlement.PrepayCapSat)
	return g, nil
}

// now is the station clock; while replaying the journal it is the journalled
// time of the call being replayed.
func (s *Station) now() time.Time {
	if s.replaying && !s.replayAt.IsZero() {
		return s.replayAt
	}
	if s.cfg.Now == nil {
		return time.Now().UTC()
	}
	return s.cfg.Now().UTC()
}

// Channel is the channel id.
func (s *Station) Channel() keys.ChannelID {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ch
}

// Contract returns the station's contract.
func (s *Station) Contract() *contract.Contract {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.c
}

// Gate is the payee's gate (nil for a payer).
func (s *Station) Gate() *enforce.Gate {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gate
}

// logLocked appends a report event.
func (s *Station) logLocked(kind, format string, args ...any) {
	e := Event{At: fmtTime(s.now()), Kind: kind, Detail: fmt.Sprintf(format, args...)}
	s.snap.Events = append(s.snap.Events, e)
	if len(s.snap.Events) > maxEvents {
		s.snap.Events = s.snap.Events[len(s.snap.Events)-maxEvents:]
	}
	if s.cfg.Log != nil && !s.replaying {
		s.cfg.Log(s.role, s.ch.String(), e)
	}
}

// signalLocked wakes waiters.
func (s *Station) signalLocked() {
	close(s.changed)
	s.changed = make(chan struct{})
}

// journal records a core call.
func (s *Station) journal(o op) {
	if s.replaying {
		return
	}
	if o.At == "" {
		o.At = fmtTime(s.now())
	}
	s.ops = append(s.ops, o)
}

// saveLocked persists the station (no-op without a state path).
func (s *Station) saveLocked() error {
	if s.cfg.StatePath == "" || s.replaying || s.gone {
		return nil
	}
	if s.saveFail != nil && s.saveFail() {
		return fmt.Errorf("%w: save failed (injected)", ErrState)
	}
	if s.tee != nil {
		// The tee first: the state never names an envelope it lacks, and
		// it records how many records it covers (TeeCount): a restore cuts
		// the log back to that, and only records a saved state covers are
		// served, so none is ever served and then renumbered.
		if err := s.tee.flush(); err != nil {
			return fmt.Errorf("%w: tee log: %v", ErrState, err)
		}
		s.snap.TeeCount = s.tee.flushed()
	}
	s.snap.Replay = s.replay.State()
	if s.gate != nil {
		g := s.gate.Snapshot()
		s.snap.Gate = &g
	}
	sf := stateFile{V: StateVersion, Role: string(s.role), Contract: s.cb, Ops: s.ops, Snap: s.snap}
	b, err := json.Marshal(sf)
	if err != nil {
		return err
	}
	if len(b) > MaxStateBytes {
		return fmt.Errorf("%w: state grew to %d bytes (compaction is the operations seam)", ErrState, len(b))
	}
	var sum [sha256.Size]byte
	if s.snap.Closed {
		if sum = sha256.Sum256(b); sum == s.savedClosed {
			return nil // on file already: a closed half steps on and rarely changes
		}
	}
	s.savedClosed = [sha256.Size]byte{} // until the write is known to be whole
	if err := enforce.AtomicWrite(s.cfg.StatePath, b, 0o600); err != nil {
		return err
	}
	s.savedClosed = sum
	if s.tee != nil {
		s.tee.durable = s.snap.TeeCount
	}
	return nil
}

// finishLocked ends every locked operation: persist, then wake waiters.
func (s *Station) finishLocked() {
	_ = s.durableLocked()
	s.signalLocked()
}

// durableLocked saves the station now and records the outcome: a failure is
// kept in saveErr (and lastErr) until a save succeeds.
func (s *Station) durableLocked() error {
	err := s.saveLocked()
	if err != nil {
		if s.saveErr == nil {
			s.logLocked("error", "save state: %v", err)
		}
		s.saveErr, s.lastErr = err, err
		return err
	}
	s.saveErr = nil
	s.pruneSumsLocked(s.now())
	return nil
}

// Restore rebuilds a station from its state file: the contract, then the
// journal replayed into fresh cores, then the snapshot. cfg must carry the
// same deriver, schedules and chain.
func Restore(ctx context.Context, cfg Config) (_ *Station, err error) {
	if cfg.StatePath == "" {
		return nil, fmt.Errorf("%w: no state path", ErrConfig)
	}
	sf, err := readState(cfg.StatePath)
	if err != nil {
		return nil, err
	}
	if sf.Role != string(cfg.Role) {
		return nil, fmt.Errorf("%w: file is a %s station", ErrState, sf.Role)
	}
	c, err := contract.Decode(sf.Contract)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrState, err)
	}
	s, err := newStation(cfg, c)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tee != nil {
		var t *teeLog
		if t, err = openTeeLog(teePath(cfg.StatePath), sf.Snap.TeeCount); err != nil {
			return nil, err
		}
		s.tee = t
		defer func() {
			if err != nil {
				t.close()
			}
		}()
	}
	// Late owed returns widen what a commitment may carry above the
	// floor; the total only grows, so the last one admits every commitment
	// the journal holds.
	if s.payer != nil {
		s.payer.SetLate(sf.Snap.LateSat)
	} else if s.payee != nil {
		s.payee.SetLate(sf.Snap.LateSat)
	}
	if err := s.restoreCkptLocked(sf.Snap.Ckpt); err != nil {
		return nil, err
	}
	s.replaying = true
	for i := range sf.Ops {
		if err := s.replayOp(ctx, &sf.Ops[i]); err != nil {
			s.replaying = false
			kind := ErrState
			if liveLookup(&sf.Ops[i]) {
				kind = ErrRetry
			}
			return nil, fmt.Errorf("%w: journal entry %d (%s): %w", kind, i, sf.Ops[i].K, err)
		}
	}
	s.replaying, s.replayAt = false, time.Time{}
	s.ops = sf.Ops
	s.snap = sf.Snap
	if s.c.NetSettle() {
		s.upgradeCreditsLocked()
		var latest uint64
		for k := range s.results {
			latest = max(latest, k)
		}
		s.pruneResults(latest)
	}
	// A chain that sends a transaction with its parents attached is told
	// again of every wallet coin on file, so that a funding transaction
	// still to be sent does not depend on the chain view for its parent.
	for i := range s.ops {
		if s.ops[i].K == opOpen {
			s.rememberLocked(s.ops[i].Open)
		}
	}
	s.rememberLocked(s.snap.WalletCoin)
	for _, r := range s.snap.Net {
		s.rememberLocked(r.Coin)
		for _, c := range r.TryCoins {
			s.rememberLocked(c)
		}
	}
	for _, l := range s.snap.NetLate {
		s.rememberLocked(l.Coin)
	}
	for _, r := range s.snap.NetReturns {
		s.rememberLocked(r.Coin)
	}
	if s.role == contract.RolePayee {
		// A payee server restores every channel with the same config: the
		// hold to clear is the one channel's whose hold it names (a wallet
		// key id is the channel's own); NewServer refuses a name no
		// channel holds.
		if h := s.snap.Wallet.Hold; h != nil {
			if cfg.ClearWalletHold != "" && h.KeyID == cfg.ClearWalletHold {
				s.logLocked("wallet_hold_cleared", "hold cleared by the operator: %d sat asked at %s to key id %q (%s); %d sat stay counted against the budget", h.Sat, h.At, h.KeyID, h.Why, s.snap.Wallet.AskedSat)
				s.snap.Wallet.Hold = nil
				s.holdCleared = true
			} else {
				s.logLocked("wallet_held", "the wallet is not asked for owed credit returns: %d sat asked at %s to key id %q may have been paid (%s); look into it, then restart once with -wallet-clear-hold %s", h.Sat, h.At, h.KeyID, h.Why, h.KeyID)
			}
		}
		s.recordWalletLocked() // the record on file
	}
	if s.role == contract.RolePayer {
		if s.snap.AcceptedAt == "" && s.snap.Status == StatusAccepted {
			s.snap.AcceptedAt = fmtTime(s.now())
		}
		s.upgradeCloseLocked()
		s.repairBasesLocked()
		if c := s.snap.WalletCoin; c != nil {
			// Said at every start: a coin that cannot build a leg (the
			// policy changed under it, say) needs the operator.
			s.logLocked("wallet_coin", "a wallet coin is on file from an earlier run and the next leg is built from it: %s", coinLine(c))
		}
		h := s.snap.Wallet.Hold
		switch {
		case cfg.ClearWalletHold == "":
		case h == nil:
			return nil, fmt.Errorf("%w: a wallet hold is to be cleared (key id %q) and the state file holds none", ErrConfig, cfg.ClearWalletHold)
		case h.KeyID != cfg.ClearWalletHold:
			return nil, fmt.Errorf("%w: the wallet hold to clear is named by key id %q; the hold on file is at key id %q", ErrConfig, cfg.ClearWalletHold, h.KeyID)
		}
		if h != nil {
			if cfg.ClearWalletHold != "" {
				s.logLocked("wallet_hold_cleared", "hold cleared by the operator: %d sat asked at %s to key id %q (%s); %d sat stay counted against the budget", h.Sat, h.At, h.KeyID, h.Why, s.snap.Wallet.AskedSat)
				s.snap.Wallet.Hold = nil
			} else {
				s.logLocked("wallet_held", "the wallet is not asked for anything: %d sat asked at %s to key id %q may have been paid (%s); look into it, then restart once with the hold cleared", h.Sat, h.At, h.KeyID, h.Why)
			}
		}
		if b, need := cfg.WalletBudgetSat, s.cfg.Policy.LegNeedSat(); b != 0 && !s.c.NetSettle() && (b < s.snap.Wallet.AskedSat || b-s.snap.Wallet.AskedSat < need) {
			s.logLocked("wallet_budget", "the wallet budget of %d sat has %d sat asked already: what is left does not cover another leg (%d sat); the channel runs on the legs it has", b, s.snap.Wallet.AskedSat, need)
		}
		s.recordWalletLocked()
	}
	if err := s.replay.Restore(s.snap.Replay); err != nil {
		return nil, err
	}
	if s.gate != nil && s.snap.Gate != nil {
		if err := s.gate.Restore(*s.snap.Gate); err != nil {
			return nil, err
		}
	}
	if s.snap.AcceptedAt == "" && s.role == contract.RolePayee {
		s.snap.AcceptedAt = fmtTime(s.now())
	}
	s.holdSilentLocked()
	s.reportedLateLocked(s.endedLocked()) // what is not reconciled yet waited for this start
	from := s.snap.NoMeterFrom
	s.snap.NoMeterFrom = 0
	if s.cfg.Policy.MeterServes != nil && !s.snap.Closed {
		if err := s.cfg.Policy.MeterServes(s.c); err != nil {
			s.snap.NoMeterFrom = from
			s.setNoMeterLocked(err.Error())
		}
	}
	if s.role == contract.RolePayer && (s.snap.Status == "" || s.snap.Status == StatusProposed) {
		// Not a live channel yet: the proposal goes out again, so the
		// payer must still hold what it needed to propose.
		if err := s.cfg.assent(s.c, contract.RolePayer, false); err != nil {
			return nil, err
		}
	} else {
		s.restoreAssentLocked()
	}
	s.restoreHeaderWatchLocked()
	s.restoreNetClockLocked()
	s.sweepLocked() // files a crash left that the state does not name
	s.boardLocked()
	s.logLocked("restore", "resumed from %d journal entries, reconciled through period %d", len(s.ops), s.rec.Last())
	s.restored = true
	return s, nil
}

// liveLookup reports whether replaying o reads the live chain: an SPV
// check journalled without the chain's answers.
func liveLookup(o *op) bool {
	switch o.K {
	case opMarkFunded, opLegSettled, opFunded, opTookBack, opResolved:
		return o.P == nil
	}
	return false
}

// trackerFor is the chain an SPV check replays against: the answers
// recorded with it, else the live chain.
func (s *Station) trackerFor(o *op) (chaintracker.ChainTracker, error) {
	if o.P == nil {
		return s.cfg.Chain, nil
	}
	return o.P.tracker()
}

// replayOp re-applies one journalled core call.
func (s *Station) replayOp(ctx context.Context, o *op) error {
	s.replayAt = time.Time{}
	if o.At != "" {
		t, err := canon.ParseTime(o.At)
		if err != nil {
			return err
		}
		s.replayAt = t
	}
	switch o.K {
	case opIngest:
		rd := *o.Read // the op on file keeps only the reference
		if len(rd.LeavesRef) > 0 {
			b, err := s.sums.get(rd.LeavesRef)
			if err != nil {
				return fmt.Errorf("%w: %v", ErrState, err)
			}
			if err := json.Unmarshal(b, &rd.Leaves); err != nil {
				return fmt.Errorf("%w: %v", ErrState, err)
			}
		}
		r, err := rd.reading()
		if err != nil {
			return err
		}
		_, err = s.m.Ingest(r)
		return err
	case opMeterClose:
		if err := s.applyAdjustLocked(o.Adj, o.Marks); err != nil {
			return err
		}
		_, err := s.m.Close(o.N)
		return err
	case opReconcile:
		res, err := s.reconcileSides(o.N, uint32(o.H), o.A, o.B)
		if err != nil {
			return err
		}
		s.keepResult(res)
		return nil
	case opOpen:
		p, err := o.Open.params()
		if err != nil {
			return err
		}
		_, err = s.payer.OpenLeg(p)
		return err
	case opReopen:
		p, err := o.Open.params()
		if err != nil {
			return err
		}
		_, err = s.payer.ReopenLeg(p)
		return err
	case opOpenAck:
		a, err := channel.DecodeOpenAck(o.A)
		if err != nil {
			return err
		}
		return s.payer.HandleOpenAck(a)
	case opMarkFunded:
		beef, err := hex.DecodeString(o.X)
		if err != nil {
			return err
		}
		tr, err := s.trackerFor(o)
		if err != nil {
			return err
		}
		_, err = s.payer.MarkFunded(ctx, o.Leg, beef, tr)
		return err
	case opCommit, opCloseCommit:
		sum, err := o.S.summary()
		if err != nil {
			return err
		}
		if o.K == opCommit {
			_, err = s.payer.Commit(o.Cum, sum)
		} else {
			_, err = s.payer.Close(o.Cum, sum)
		}
		return err
	case opLegLeft:
		m, err := channel.DecodeLegSettled(o.A)
		if err != nil {
			return err
		}
		return s.payer.LeaveLeg(m)
	case opTookBack, opResolved:
		beef, err := hex.DecodeString(o.X)
		if err != nil {
			return err
		}
		tr, err := s.trackerFor(o)
		if err != nil {
			return err
		}
		if o.K == opResolved {
			id, err := chainhash.NewHashFromHex(o.Y)
			if err != nil {
				return err
			}
			_, err = s.payer.ResolveLeg(ctx, o.Leg, *id, beef, tr)
			if _, open := s.payer.Provisional(o.Leg); !open {
				return nil // an overpayment it reports was logged live
			}
			return err
		}
		m, err := channel.DecodeLegSettled(o.A)
		if err != nil {
			return err
		}
		refundBEEF, err := hex.DecodeString(o.Y)
		if err != nil {
			return err
		}
		return s.payer.TookBack(ctx, m, o.Cum, beef, refundBEEF, tr)
	case opLegSettled:
		m, err := channel.DecodeLegSettled(o.A)
		if err != nil {
			return err
		}
		beef, err := hex.DecodeString(o.X)
		if err != nil {
			return err
		}
		refundBEEF, err := hex.DecodeString(o.Y)
		if err != nil {
			return err
		}
		tr, err := s.trackerFor(o)
		if err != nil {
			return err
		}
		return s.payer.LegSettled(ctx, m, beef, refundBEEF, tr)
	case opAckOpen:
		op, err := channel.DecodeOpen(o.A)
		if err != nil {
			return err
		}
		_, err = s.payee.AckOpen(op, o.H)
		return err
	case opFunded:
		f, err := channel.DecodeFunded(o.A)
		if err != nil {
			return err
		}
		tr, err := s.trackerFor(o)
		if err != nil {
			return err
		}
		return s.payee.Funded(ctx, f, tr)
	case opAccept:
		cm, err := channel.DecodeCommitment(o.A)
		if err != nil {
			return err
		}
		sum, err := o.S.summary()
		if err != nil {
			return err
		}
		s.payee.SetHeight(o.H)
		_, err = s.payee.Accept(cm, sum, nil)
		return err
	case opFreeze:
		_, err := s.payee.Freeze(o.Leg)
		return err
	case opSettleLeg:
		_, err := s.payee.SettleLeg(o.Leg, uint32(o.N), o.Cum)
		return err
	case opComplete:
		_, err := s.payee.CompleteBest()
		return err
	case opReProp:
		_, err := s.payer.ProposeReanchor()
		return err
	case opReSigned:
		m, err := channel.DecodeReanchorSigned(o.A)
		if err != nil {
			return err
		}
		if o.Open == nil {
			return fmt.Errorf("re-anchor without its numbers")
		}
		if _, err = s.payer.HandleReanchorSigned(m, channel.ReanchorParams{SettleFeeSat: o.Open.SettleFee, RefundFeeSat: o.Open.RefundFee, RefundLockTime: o.Open.LockTime}); err != nil {
			return err
		}
		if tx, ok := s.payer.ReanchorTx(m.Leg); ok {
			s.rememberTxLocked(tx)
		}
		return nil
	case opReRelease:
		_, err := s.payer.ReleaseReanchor(o.Leg)
		return err
	case opReAbandon:
		return s.payer.AbandonReanchor(o.Leg)
	case opPReSign:
		m, err := channel.DecodeReanchorPropose(o.A)
		if err != nil {
			return err
		}
		_, err = s.payee.SignReanchor(m, o.H)
		return err
	case opPReComplete:
		m, err := channel.DecodeReanchorComplete(o.A)
		if err != nil {
			return err
		}
		tx, _, err := s.payee.CompleteReanchor(m)
		if err != nil {
			return err
		}
		s.rememberTxLocked(tx)
		return nil
	case opRebase:
		return s.payee.Rebase(o.Leg, o.Cum)
	case opRebaseOver:
		return s.payee.RebaseOver(o.Leg, o.Cum)
	case opCreditReturned:
		m, err := channel.DecodeCreditReturned(o.A)
		if err != nil {
			return err
		}
		beef, err := hex.DecodeString(o.Y)
		if err != nil {
			return err
		}
		tr, err := s.trackerFor(o)
		if err != nil {
			return err
		}
		return s.payer.CreditReturned(ctx, m, beef, tr)
	case opPReAbandon:
		_, err := s.payee.AbandonReanchor(o.Leg, o.N == 1, o.Cum)
		return err
	}
	return fmt.Errorf("unknown journal kind %q", o.K)
}

// --- lane plumbing ---

// attachLocked makes c the connection this station sends on.
func (s *Station) attachLocked(c *lane.Conn) bool {
	if s.conn == c {
		return false
	}
	s.conn = c
	s.attachedAt = s.now()
	s.attaches++
	s.behindSteps = 0 // a new link: the step hold starts again
	s.sentThrough = 0 // nothing sent on it yet (flushOwnLocked)
	s.echoedThrough = 0
	s.closedSends = 0
	return true
}

// connectedLocked reports whether the station has a live connection.
func (s *Station) connectedLocked() bool {
	if s.conn == nil {
		return false
	}
	select {
	case <-s.conn.Done():
		return false
	default:
		return true
	}
}

// sendLocked seals and queues a message. Without a connection the message is
// dropped: the resend rules cover it on the next connection.
func (s *Station) sendLocked(typ string, body []byte) error {
	if s.replaying {
		return nil
	}
	if s.sendHook != nil {
		s.sendHook(typ)
	}
	s.snap.OutSeq++
	e, err := lane.Seal(lane.DeriverSigner{D: s.cfg.Deriver}, s.ch, typ, s.snap.OutSeq, s.now(), body)
	if err != nil {
		return err
	}
	if raw, err := e.Encode(); err == nil {
		s.lastSent = raw
		if s.role == contract.RolePayee && !s.noTee {
			s.teeLocked(teeEnv, raw)
		}
	}
	if s.sendTap != nil && s.sendTap(typ, body) {
		s.sent++
		return nil
	}
	if s.conn == nil {
		return ErrNotYet
	}
	if s.sendDrop != nil && s.sendDrop(typ) {
		return nil
	}
	if err := s.conn.Send(e); err != nil {
		return err
	}
	s.sent++
	return nil
}

// admitLocked runs the lane checks every inbound message passes before its
// handler: the channel, the replay window, and (unless lazy) the envelope
// signature under the peer's identity. It returns false when the message is
// to be dropped; the connection's budget has then been charged.
func (s *Station) admitLocked(e *lane.Envelope, lazy bool) bool {
	if e.ChannelID != s.ch.String() {
		_ = s.faultLocked("channel mismatch")
		return false
	}
	// On a BRC-103 session the session's proven peer key must be the
	// contract's counterparty. A backstop: the lane has already bound the
	// envelope's sender to that key.
	if s.inConn != nil {
		if pk := s.inConn.PeerKey(); pk != nil && !pk.IsEqual(s.peer) {
			_ = s.faultLocked("session peer is not the contract's counterparty")
			return false
		}
	}
	if err := s.replay.CheckWithin(e, s.freshnessFor(e.Type)); err != nil {
		_ = s.faultLocked(err.Error())
		return false
	}
	if lazy {
		return true
	}
	return s.verifyLocked(e)
}

// verifyLocked checks e's signature under the peer and commits the replay
// window. Only then does the connection it arrived on become the one this
// station sends on (authenticatedLocked).
func (s *Station) verifyLocked(e *lane.Envelope) bool {
	if !s.envelopeLocked(e) {
		return false
	}
	s.authenticatedLocked()
	return true
}

// envelopeLocked is verifyLocked without the connection.
func (s *Station) envelopeLocked(e *lane.Envelope) bool {
	pub, err := s.verifier.Verify(e)
	if err != nil || !pub.IsEqual(s.peer) {
		_ = s.faultLocked("envelope signature")
		return false
	}
	if err := s.replay.Commit(e); err != nil {
		_ = s.faultLocked(err.Error())
		return false
	}
	return true
}

// authenticatedLocked attaches the connection of a message whose sender
// has been authenticated (its envelope verified, or for a COMMITMENT its
// payer_sig), so an unauthenticated connection can never redirect what the
// station sends. A payee re-sends what the peer may have missed on a new
// connection.
func (s *Station) authenticatedLocked() {
	if s.inConn == nil {
		return
	}
	if s.attachLocked(s.inConn) && s.role == contract.RolePayee {
		s.resendLocked()
	}
}

// faultLocked charges a refusal to the connection it arrived on.
func (s *Station) faultLocked(reason string) error {
	s.logLocked("lane_refused", "%s", reason)
	if c := s.inConn; c != nil {
		return c.Fault()
	}
	return nil
}

// Handle processes one inbound envelope (raw is its canonical frame) that
// arrived on conn. Exported for the payee server's router; a payer's own
// read loop calls it too.
func (s *Station) Handle(ctx context.Context, conn *lane.Conn, e *lane.Envelope, raw []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.finishLocked()
	s.inConn = conn
	defer func() { s.inConn = nil }()
	s.handled++
	// A closed channel still takes LEG_SETTLED, and a closed net-settle half
	// still takes the net messages: the payer sends each net transaction
	// until the payee acknowledges it, close or no close.
	// A CLOSE too: a close notice may arrive after the close itself.
	netMsg := e.Type == channel.TypeNetSettlement || e.Type == channel.TypeNetAck || e.Type == channel.TypeNetRefused || e.Type == channel.TypeClose ||
		e.Type == channel.TypeNetCreditOwed || e.Type == channel.TypeNetCreditReturned
	if s.snap.Closed && !s.gone && s.netSettleLocked() && e.Type == lane.TypeMeterSummary {
		// The peer closes too only once it has reconciled its final period:
		// it is sent this side's own summaries of the periods reconciled
		// here, which it may lack. Nothing of it is kept.
		// A period this side metered before the close and has not reconciled
		// is taken still: the peer may have recorded it (lateFinal).
		ms, err := summary.DecodeMeterSummary(e.Body)
		if err != nil || ms.ChannelID != s.ch.String() || ms.Seq > s.m.Closed() {
			return
		}
		if ms.Seq <= s.rec.Last() {
			s.echoOwnLocked(ms.Seq)
			return
		}
		netMsg = true
	}
	if s.snap.Closed && !s.gone && s.role == contract.RolePayee && !s.netSettleLocked() {
		// Nothing of it is kept, but the payer on a new connection is sent
		// the last LEG_SETTLED and every return of credit it may have
		// missed (authenticatedLocked).
		if s.admitLocked(e, false) && e.Type == channel.TypeClose {
			s.closeHeard = s.now() // the payer has ended its side too
		}
		return
	}
	if s.snap.Closed && !s.gone && s.role == contract.RolePayer && s.snap.ClosedIdle && e.Type == channel.TypeClose {
		if s.admitLocked(e, false) {
			s.sendIdleCloseLocked() // the payee has not heard of this close
		}
		return
	}
	if s.gone || (s.snap.Closed && e.Type != channel.TypeLegSettled && e.Type != channel.TypeCreditReturned && !(netMsg && s.netSettleLocked())) {
		return
	}
	if s.role == contract.RolePayer {
		s.handlePayerLocked(ctx, e, raw)
	} else {
		s.handlePayeeLocked(ctx, e, raw)
	}
}

// --- metering and reconciliation (both roles) ---

// Ingest feeds one meter reading to the station's own meter.
func (s *Station) Ingest(r meter.Reading) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n, ok := summary.PeriodOf(s.c, r.PeriodEnd); ok && n > s.m.Closed()+1+meter.DefaultMaxAhead {
		if cur, _ := summary.PeriodOf(s.c, s.now()); n > cur+1 {
			return false, fmt.Errorf("%w: period %d is ahead of the clock", meter.ErrReading, n)
		}
	}
	late := s.m.Stats().Late
	ok, err := s.m.Ingest(r)
	if err != nil {
		return false, err
	}
	rr := readingRecOf(r)
	if len(rr.Leaves) > summary.MaxMeterLeaves {
		// A large reading's leaves are kept beside the state file, so the
		// journal stays small.
		if b, err := json.Marshal(rr.Leaves); err == nil {
			if ref, err := s.sums.put(b); err == nil {
				rr.Leaves, rr.LeavesRef = nil, ref
			}
		}
	}
	s.journal(op{K: opIngest, Read: rr})
	if s.m.Stats().Late > late {
		s.reportedLateLocked(s.m.Closed() + 1)
		// Its use is billed one period late. Steady late records mean the
		// period closes before the meter's record is in: a gap the
		// reconciliation flags only once (the payer then counts more).
		if raw, ok := summary.PeriodOf(s.c, r.PeriodEnd); ok {
			s.logOnceLocked("late record", "late_record",
				"a meter record of period %d came after the period closed and is booked into period %d: if this repeats, raise -meter-lag or -settle-delay", raw, s.m.Closed()+1)
		}
	}
	if s.m.Stats().KeysRefused > 0 {
		// The meter tracks as many flows as a period's summary can carry
		// in its pages, over the channel's life. Use on a flow past that is not metered on this
		// side and so is never billed. Said once.
		s.logOnceLocked("meter full", "meter_full",
			"this side's meter tracks %d flows, the most a period's METER_SUMMARY pages carry: use on further flows is not metered here", meter.DefaultMaxKeys)
	}
	return ok, nil
}

// DefaultCatchUpPeriods is how many periods one step closes at most when
// steps come at least as often as periods end. Each closed period is
// closed on the meter, signed and sent under the station's lock: one step
// of 64 measured about 1 s per side under the race detector on the lab
// build host (TestCatchUpStepTime), a fraction of that without it, against
// a 1 s daemon step and minute-long periods. It does not limit
// reconciliation: summaries are sent only as far ahead as the peer keeps
// (maxPeerAhead), the rest as it moves.
const DefaultCatchUpPeriods = 64

// maxPeerAhead is how far past its last reconciled period a station keeps
// the peer's METER_SUMMARY; one further ahead is dropped (said). A side
// sends its own summaries only that far past what it has reconciled itself
// (sendLimitLocked).
const maxPeerAhead = 64

// closeBoundLocked is how many periods this step may close: the policy's
// bound, or the periods ended in one step interval plus one when that is
// more, so the backlog always shrinks.
func (s *Station) closeBoundLocked() int {
	limit := s.cfg.Policy.CatchUpPeriods
	if limit <= 0 {
		limit = DefaultCatchUpPeriods
	}
	iv := time.Duration(s.c.Settlement.IntervalSec) * time.Second
	if st := s.cfg.Policy.StepInterval; st > 0 && iv > 0 {
		if per := int(min((st+iv-1)/iv, 1<<20)) + 1; per > limit {
			limit = per
		}
	}
	return limit
}

// sendLimitLocked is the last period whose summary this side sends now.
// The peer keeps one up to maxPeerAhead past its own last reconciled
// period. Counting from this side's keeps the two together: a side
// reconciles only what the other sent, so neither is ever more than
// maxPeerAhead past the other, and this side still holds (ownKeep) every
// own summary the peer may lack, however many periods wait.
func (s *Station) sendLimitLocked() uint64 {
	return satAdd(s.rec.Last(), maxPeerAhead)
}

// flushOwnLocked sends this side's closed summaries not yet sent on this
// connection, up to sendLimitLocked.
func (s *Station) flushOwnLocked() {
	if s.conn == nil {
		return
	}
	from := max(s.sentThrough, s.rec.Last()) + 1
	for n := from; n <= min(s.m.Closed(), s.sendLimitLocked()); n++ {
		raw, ok := s.snap.Own[n]
		if !ok {
			continue
		}
		if s.sendStoredLocked(raw) != nil {
			return
		}
		s.sentThrough = n
	}
}

// MaxMeterLagPeriods bounds Policy.MeterLagPeriods: a period waiting for
// its record holds the readings of the periods after it, and the meter
// takes readings at most meter.DefaultMaxAhead periods past the open one.
const MaxMeterLagPeriods = meter.DefaultMaxAhead - 1

// closeDelayLocked is how long after its end period n closes: Grace once
// the meter holds a reading of period n itself ending at n's end, else the
// larger of Grace and MeterLagPeriods periods plus SettleDelay. A reading
// of a later period does not end the wait for n.
func (s *Station) closeDelayLocked(n uint64) time.Duration {
	g := s.cfg.Policy.Grace
	wait := time.Duration(s.cfg.Policy.MeterLagPeriods)*s.c.Period() + s.settleDelay()
	if wait <= g || s.m.Reached(n) {
		return g
	}
	return wait
}

// dueLeft is what is left of the ended periods after a step closed some.
type dueLeft uint8

const (
	dueUnknown dueLeft = iota // no step yet in this process
	dueNone                   // every ended period is closed, or the next cannot be
	dueLater                  // the next waits for its meter's record (closeDelayLocked)
	dueNow                    // more are due than one step closes
)

// closePeriodsLocked closes every period whose end plus grace has passed,
// at most closeBoundLocked of them in one step (the rest in later steps),
// sends this side's signed METER_SUMMARY for each, reconciles what it can,
// and sends again what the peer has not reconciled.
func (s *Station) closePeriodsLocked(ctx context.Context) {
	if s.snap.Closed && s.netSettleLocked() {
		// Nothing past the final period is metered any more. What was
		// metered before the close is sent again a few times if the peer
		// lacks it: it may have recorded that period (lateFinal).
		// Past maxClosedSends that goes on slowly, as a link that loses
		// them may carry them again one day.
		if now := s.now(); s.rec.Last() < s.m.Closed() && (s.closedSends < maxClosedSends || !now.Before(s.closedNext)) {
			if s.resendAheadLocked() {
				s.closedSends++
				s.closedNext = now.Add(s.resendSlow())
			}
		}
		return
	}
	s.dueLeft = dueNone
	if s.gateWait {
		return // the meter was never read: the period would close with nothing
	}
	now := s.now()
	limit := s.closeBoundLocked()
	defer func() { s.resendAheadLocked() }()
	for closed := 0; ; closed++ {
		n := s.m.Closed() + 1
		_, end, err := summary.PeriodBounds(s.c, n)
		if err != nil || !s.inWindowLocked(n) {
			return
		}
		delay := s.closeDelayLocked(n)
		if now.Before(end.Add(delay)) {
			if !now.Before(end) {
				s.dueLeft = dueLater
			}
			return
		}
		if !now.Before(end.Add(delay + s.c.Period() + s.cfg.Policy.StepInterval)) {
			s.reportedLateLocked(s.endedLocked()) // this side was away, or its meter
		}
		if !s.meterPastLocked(n, end, delay) {
			s.dueLeft = dueLater
			return
		}
		if closed >= limit {
			s.dueLeft = dueNow
			s.logOnceLocked("catch up", "catch_up", "periods due since period %d: closing at most %d a step", n, limit)
			return
		}
		var adj []adjRec
		var marks []markRec
		if s.role == contract.RolePayer && s.cfg.Policy.AwaitPayeeOff {
			var wait bool
			if adj, marks, wait = s.payeeAdjustLocked(n); wait {
				return
			}
			if err := s.applyAdjustLocked(adj, marks); err != nil {
				s.logLocked("error", "period %d: payee off marks: %v", n, err)
				return
			}
			if len(adj) > 0 {
				s.logLocked("off_channel", "period %d: %d off marks of the payee applied, %d keys taken back", n, len(marks), len(adj))
			}
		}
		var off []summary.OffMark
		if s.role == contract.RolePayee {
			off = s.m.OffMarks(n)
		}
		if s.role == contract.RolePayee && !s.netSettleLocked() {
			s.forgivenLocked() // as of the last close
		}
		spend := s.spendLocked(n)
		leaves, err := s.m.Close(n)
		if err != nil {
			s.logLocked("error", "close period %d: %v", n, err)
			return
		}
		s.journal(op{K: opMeterClose, N: n, Adj: adj, Marks: marks})
		if s.role == contract.RolePayee {
			spend()
			if s.netSettleLocked() {
				s.netOwnLocked(n)
			} else if err := s.forgivenLocked().close(n, s.m.ClosedUnits(), s.c, s.sched); err != nil {
				s.logLocked("error", "rate period %d: %v", n, err)
			}
		}
		ms, err := summary.BuildMeterSummary(s.c, n, leaves)
		if err == nil {
			ms.OffChannel = off
		}
		if err != nil {
			// The period is closed on the meter and has no summary: it is
			// never reconciled (a net-settle link lapses on it at its
			// deadline, fail closed). Said once, naming the cause.
			s.logOnceLocked(fmt.Sprintf("meter summary %d", n), "summary_failed",
				"period %d: this side's METER_SUMMARY cannot be built (%v): the period is never reconciled", n, err)
			return
		}
		pages := ms.Paginate()
		bodies := make([][]byte, 0, len(pages))
		for i, pg := range pages {
			var body []byte
			if i == 0 {
				var dropped int
				body, dropped, err = encodeFitting(pg)
				if dropped > 0 {
					s.logOnceLocked("off marks trimmed", "off_channel",
						"period %d: %d oldest off marks left out to fit the summary in %d bytes (later summaries repeat the rest)", n, dropped, summary.MaxMeterBytes)
				}
			} else {
				body, err = pg.Encode()
			}
			if err == nil && len(body) > summary.MaxMeterBytes {
				err = fmt.Errorf("body of %d bytes, at most %d", len(body), summary.MaxMeterBytes)
			}
			if err != nil {
				s.logOnceLocked(fmt.Sprintf("meter summary %d", n), "summary_failed",
					"period %d: this side's METER_SUMMARY cannot be built (%v): the period is never reconciled", n, err)
				return
			}
			bodies = append(bodies, body)
		}
		envs := make([]*lane.Envelope, 0, len(bodies))
		raws := make([]json.RawMessage, 0, len(bodies))
		for _, body := range bodies {
			env, err := lane.Seal(lane.DeriverSigner{D: s.cfg.Deriver}, s.ch, lane.TypeMeterSummary, s.snap.OutSeq+1, now, body)
			if err != nil {
				s.logLocked("error", "seal summary %d: %v", n, err)
				return
			}
			s.snap.OutSeq++
			raw, _ := env.Encode()
			envs, raws = append(envs, env), append(raws, raw)
		}
		kept, err := s.sums.put(packPages(raws))
		if err != nil {
			s.logLocked("error", "keep the pages of summary %d: %v", n, err)
			return
		}
		s.orphanSumLocked(s.snap.Own[n], n)
		s.snap.Own[n] = kept
		if s.role == contract.RolePayee {
			for _, raw := range raws {
				s.teeLocked(teeEnv, raw)
			}
		}
		// Sent now unless it is further ahead than the peer keeps (then
		// flushOwnLocked sends it as the peer moves; this side cannot
		// reconcile it before, the peer's own for it not being here).
		// One before it not sent holds it back too, so sentThrough never
		// passes a summary the peer was not sent.
		_, before := s.snap.Own[n-1]
		held := before && n-1 > max(s.sentThrough, s.rec.Last())
		if s.conn != nil && !held && n <= s.sendLimitLocked() {
			sentAll := true
			for _, env := range envs {
				if s.sendClosedLocked(env) != nil {
					sentAll = false
					break
				}
			}
			if sentAll {
				s.sent++
				s.sentThrough = max(s.sentThrough, n)
			}
		}
		primary := uint64(0)
		for _, d := range ms.Directions {
			primary += d.UnitsDelta
		}
		if len(pages) > 1 {
			s.logLocked("meter_summary", "period %d closed: %d leaves in %d pages, %d primary units", n, len(leaves), len(pages), primary)
		} else {
			s.logLocked("meter_summary", "period %d closed: %d leaves, %d primary units", n, len(leaves), primary)
		}
		s.reconcileLocked(ctx)
	}
}

// encodeFitting encodes ms, leaving out its oldest off marks while the
// body is over summary.MaxMeterBytes (each mark repeats in every summary
// for summary.OffWindow periods, so the oldest have been sent the most
// times), and reports how many
// it left out. The leaves are never trimmed: a body over the limit
// without marks is returned as it is.
func encodeFitting(ms *summary.MeterSummary) ([]byte, int, error) {
	all := ms.OffChannel
	dropped := 0
	for {
		body, err := ms.Encode()
		if err != nil || len(body) <= summary.MaxMeterBytes || len(ms.OffChannel) == 0 {
			return body, dropped, err
		}
		// Leave out at least the excess, counted at each mark's encoded
		// size ({"period":N,"subject":"S"} and a comma), then re-encode.
		excess, i := len(body)-summary.MaxMeterBytes, 0
		for excess > 0 && i < len(ms.OffChannel) {
			excess -= len(ms.OffChannel[i].Subject) + 32
			i++
		}
		dropped += i
		ms.OffChannel = all[dropped:]
		if len(ms.OffChannel) == 0 {
			ms.OffChannel = nil
		}
	}
}

// payerMaxAhead is how many periods past its open one a payer awaiting
// the payee's off marks takes readings: it may hold a close while the
// payee is away (payeeOverdueLocked), as long as summary.OffWindow.
const payerMaxAhead = summary.OffWindow

// payeeOverdueLocked reports whether a payer awaiting the payee's off marks
// closes period n without the payee's summary for it: once that summary is
// due (peerDueLocked, the payee's lag and settle delay included) on a link
// up for at least peerLagSlack (a payee resends its summaries on a new
// link), or when holding longer would refuse readings (payerMaxAhead).
//
// On a link that flaps faster than peerLagSlack no one connection lasts
// that long: the summary is then overdue once the link has been up that
// long in all since it fell due, so the close does not wait for the
// read-ahead bound.
func (s *Station) payeeOverdueLocked(n uint64) bool {
	if cur, ok := summary.PeriodOf(s.c, s.now()); ok && cur+1 >= n+payerMaxAhead {
		return true
	}
	up := s.linkUpLocked()
	if !s.peerDueLocked(n) {
		return false
	}
	if s.dueN != n {
		s.dueN, s.dueUp = n, up
	}
	if s.connectedLocked() && !s.now().Before(s.attachedAt.Add(peerLagSlack)) {
		return true
	}
	return up-s.dueUp >= peerLagSlack
}

// linkUpLocked is the link's summed up-time: each call adds the time since
// the last one, or since the live connection attached when that is later
// (a connection that died between calls adds nothing for that stretch).
func (s *Station) linkUpLocked() time.Duration {
	now := s.now()
	if s.connectedLocked() && !s.upAt.IsZero() {
		from := s.upAt
		if s.attachedAt.After(from) {
			from = s.attachedAt
		}
		if d := now.Sub(from); d > 0 {
			s.linkUp += d
		}
	}
	s.upAt = now
	return s.linkUp
}

// payeeAdjustLocked is, for a payer awaiting the payee's off marks, what
// closing period n applies first: every off mark of the payee's held
// summaries for periods n-summary.OffWindow+1 through n not applied yet
// whose period's payee leaves are known (its summary held, or stashed at
// its reconcile), with the volume to take back per key: what this side
// counted for the subject in that period above the payee's own leaf. wait
// is true while the payee's summary for n is neither in nor overdue.
func (s *Station) payeeAdjustLocked(n uint64) (adj []adjRec, marks []markRec, wait bool) {
	if _, ok := s.snap.Peer[n]; !ok && !s.payeeOverdueLocked(n) {
		return nil, nil, true
	}
	peers := map[uint64]*summary.MeterSummary{}
	for q, raw := range s.snap.Peer {
		raw, err := s.sums.get(raw)
		if err != nil {
			continue
		}
		if ms, err := storedSummary(raw, nil); err == nil {
			peers[q] = ms
		}
	}
	seen := map[summary.OffMark]bool{}
	var todo []summary.OffMark
	for _, ms := range peers {
		for _, o := range ms.OffChannel {
			if o.Period > n || o.Period+summary.OffWindow <= n || seen[o] ||
				!slices.Contains(s.c.Arrangement.Subjects, o.Subject) || s.m.Applied(o.Period, o.Subject) {
				continue
			}
			seen[o] = true
			todo = append(todo, o)
		}
	}
	sort.Slice(todo, func(i, j int) bool {
		if todo[i].Period != todo[j].Period {
			return todo[i].Period < todo[j].Period
		}
		return todo[i].Subject < todo[j].Subject
	})
	for _, o := range todo {
		theirs, ok := s.payeeDeltasLocked(o.Period, peers)
		if !ok {
			continue // its leaves are not known yet: a later close applies it
		}
		for _, k := range s.m.SubjectKeys(o.Subject) {
			own := s.m.PeriodAdds(o.Period, k)
			if own == nil {
				continue
			}
			sub := make([]uint64, len(own))
			over := false
			for i := range own {
				var t uint64
				if d := theirs[k]; i < len(d) {
					t = d[i]
				}
				if own[i] > t {
					sub[i], over = own[i]-t, true
				}
			}
			if over {
				adj = append(adj, adjRec{Q: o.Period, Key: k, Sub: sub})
			}
		}
		marks = append(marks, markRec{Q: o.Period, S: o.Subject})
	}
	return adj, marks, false
}

// payeeDeltasLocked is the payee's volume of period q by key: the stash
// its reconcile left, else derived from its held summary for q against
// its cumulatives before q (the last reconciled ones, moved on by its held
// summaries of the periods between; unknown while one of those is not
// held). Volumes come from the signed cumulatives, never the leaves'
// deltas: reconcile settles on cumulatives only, so a delta below its
// cumulative's rise would otherwise take back volume the payee is paid.
func (s *Station) payeeDeltasLocked(q uint64, peers map[uint64]*summary.MeterSummary) (map[string][]uint64, bool) {
	if d, ok := s.peerDeltas[q]; ok {
		return d, true
	}
	ms, ok := peers[q]
	if !ok || q <= s.rec.Last() {
		return nil, false
	}
	between := map[string][]uint64{}
	for p := s.rec.Last() + 1; p < q; p++ {
		pm, ok := peers[p]
		if !ok {
			return nil, false
		}
		maps.Copy(between, leafCums(s.c, pm))
	}
	return payeeVolumes(leafCums(s.c, ms), func(k string) []uint64 {
		if c, ok := between[k]; ok {
			return c
		}
		return s.peerCum[k]
	}), true
}

// leafCums is a summary's leaf cumulatives by key (leaves that do not
// decode are left out).
func leafCums(c *contract.Contract, ms *summary.MeterSummary) map[string][]uint64 {
	out := map[string][]uint64{}
	for _, raw := range ms.Leaves {
		l, err := leaf.Decode(raw, c.Arrangement.LeafSchema)
		if err != nil {
			continue
		}
		us := l.Units()
		d := make([]uint64, len(us))
		for i, u := range us {
			d[i] = u.Cum
		}
		out[string(l.Key())] = d
	}
	return out
}

// payeeVolumes is, per key, the rise of cums over prev(key) (a unit that
// did not rise counts zero; a key never seen rises from zero).
func payeeVolumes(cums map[string][]uint64, prev func(string) []uint64) map[string][]uint64 {
	out := make(map[string][]uint64, len(cums))
	for k, c := range cums {
		p := prev(k)
		d := make([]uint64, len(c))
		for i := range c {
			var b uint64
			if i < len(p) {
				b = p[i]
			}
			if c[i] > b {
				d[i] = c[i] - b
			}
		}
		out[k] = d
	}
	return out
}

// notePeerCumsLocked records the payee's summary for period n, just
// reconciled: its volumes for late off marks and its cumulatives as the
// next base (a cumulative never moves back here).
func (s *Station) notePeerCumsLocked(n uint64, ms *summary.MeterSummary) {
	if s.peerDeltas == nil {
		s.peerDeltas = map[uint64]map[string][]uint64{}
	}
	if s.peerCum == nil {
		s.peerCum = map[string][]uint64{}
	}
	cums := leafCums(s.c, ms)
	s.peerDeltas[n] = payeeVolumes(cums, func(k string) []uint64 { return s.peerCum[k] })
	for q := range s.peerDeltas {
		if q+summary.OffWindow <= n {
			delete(s.peerDeltas, q)
		}
	}
	for k, c := range cums {
		p, known := s.peerCum[k]
		if !known && len(s.peerCum) >= reconcile.MaxStateKeys {
			continue
		}
		next := slices.Clone(c)
		for i := range next {
			if i < len(p) {
				next[i] = max(next[i], p[i])
			}
		}
		s.peerCum[k] = next
	}
}

// applyAdjustLocked applies what payeeAdjustLocked found (live or from
// the journal).
func (s *Station) applyAdjustLocked(adj []adjRec, marks []markRec) error {
	for _, a := range adj {
		if err := s.m.Adjust(a.Q, a.Key, a.Sub); err != nil {
			return err
		}
	}
	for _, mk := range marks {
		s.m.MarkApplied(mk.Q, mk.S)
	}
	return nil
}

// resendAheadLocked sends what this side holds back (flushOwnLocked) and,
// when reconciliation has not moved for two steps with own summaries
// unreconciled, sends those again from the first (one may have been lost),
// so none is waited for until a reconnect. The peer ignores one it holds
// or has reconciled. It reports whether it sent them again.
func (s *Station) resendAheadLocked() (again bool) {
	last := s.rec.Last()
	switch {
	case s.m.Closed() <= last || s.conn == nil || !s.peerDueLocked(last+1) || s.resendAt != last:
		// Nothing unreconciled, no link, the peer's summary for the first
		// unreconciled period not due yet (PeerLagPeriods: no resend while
		// it is expected late), or reconciliation moved.
		s.stallSteps, s.stallEvery = 0, 2
	default:
		s.stallSteps++
		if s.stallSteps >= max(s.stallEvery, 2) {
			// Send them all again, then wait twice as long for the next.
			s.stallSteps, s.stallEvery = 0, min(max(s.stallEvery, 2)*2, maxStallEvery)
			s.sentThrough, again = last, true
		}
	}
	s.resendAt = last
	s.flushOwnLocked()
	return again
}

// maxStallEvery bounds the steps between two resends of the unreconciled
// own summaries to a peer that reconciles nothing.
const maxStallEvery = 64

// ownKeep is how many own summaries at or below the reconciled period a
// station keeps: the peer may not have reconciled them (this side's own
// was lost with a connection that died after the peer's arrived), and
// one is sent again when the peer sends its own for the period
// (echoOwnLocked). A peer further behind than this is not healed.
const ownKeep = 64

// resendSlow is the wait between two rounds of a resend that goes on without
// a bound on one connection: closeGiveWindows credit windows.
func (s *Station) resendSlow() time.Duration {
	return closeGiveWindows * enforce.TermsOf(s.c).CreditWindow()
}

// echoOwnLocked sends this side's own summary for period n, already
// reconciled here, once on this connection: the peer sent its own for n,
// so it may not hold this side's. Once in resendSlow on a connection,
// ascending, so two stations never echo each other's resends back and forth,
// and an echo that was lost is not the last one.
func (s *Station) echoOwnLocked(n uint64) {
	if s.conn == nil {
		return
	}
	if now := s.now(); n <= s.echoedThrough && !now.Before(s.echoedAt.Add(s.resendSlow())) {
		s.echoedThrough = 0
	}
	if n <= s.echoedThrough {
		return
	}
	raw, ok := s.snap.Own[n]
	if !ok {
		return
	}
	// The marker moves only once the send succeeds: a failed echo is tried
	// again when the peer next sends its own on this connection.
	if s.sendStoredLocked(raw) == nil {
		if s.echoedThrough == 0 {
			s.echoedAt = s.now()
		}
		s.echoedThrough = n
	}
}

// sendStoredLocked sends a kept own summary again: every page of it, in
// order, each re-sealed.
func (s *Station) sendStoredLocked(raw json.RawMessage) error {
	raw, err := s.sums.get(raw)
	if err != nil {
		return err
	}
	bodies, err := storedBodies(raw)
	if err != nil {
		return err
	}
	s.noTee = true
	defer func() { s.noTee = false }()
	for _, b := range bodies {
		if err := s.sendLocked(lane.TypeMeterSummary, b); err != nil {
			return err
		}
	}
	return nil
}

// sendClosedLocked sends the summary of the period just closed on the
// connection (tests may lose it: closeDrop).
func (s *Station) sendClosedLocked(env *lane.Envelope) error {
	if s.closeDrop != nil && s.closeDrop() {
		return nil // lost on the way
	}
	return s.conn.Send(env)
}

// onPeerSummaryLocked stores the peer's signed METER_SUMMARY.
func (s *Station) onPeerSummaryLocked(ctx context.Context, e *lane.Envelope, raw []byte) {
	ms, err := summary.DecodeMeterSummary(e.Body)
	if err != nil || ms.ChannelID != s.ch.String() {
		_ = s.faultLocked("meter summary body")
		return
	}
	last := s.rec.Last()
	switch {
	case ms.Seq <= last:
		// Already reconciled here. The peer sends a summary only while it
		// has not reconciled the period or just after a new connection: it
		// may lack this side's own (lost with a connection that died), so
		// that is sent once more on this connection.
		s.echoOwnLocked(ms.Seq)
		return
	case !s.inWindowLocked(ms.Seq):
		s.logOnceLocked("peer period out of window", "lane_refused", "meter summary for period %d, outside the contract's window", ms.Seq)
		return
	case ms.Seq > satAdd(last, maxPeerAhead):
		// Too far ahead to keep: the peer sends it again once this side
		// has caught up (resendAheadLocked).
		s.logOnceLocked(fmt.Sprintf("peer ahead %d", last), "lane_refused",
			"meter summary for period %d, reconciled through %d: kept up to %d ahead, sent again later", ms.Seq, last, maxPeerAhead)
		return
	}
	if held, ok := s.snap.Peer[ms.Seq]; ok {
		s.heldAgainLocked(ctx, ms, e.Body, held)
		return
	}
	if ms.Pages != 0 && !pagedContract(s.c) {
		s.setAsideLocked(ctx, ms.Seq, "a page under a version 3 or 4 contract")
		return
	}
	if _, end, err := summary.PeriodBounds(s.c, ms.Seq); err == nil && end.After(s.now().Add(s.freshnessFor(lane.TypeMeterSummary))) {
		s.logOnceLocked(fmt.Sprintf("peer summary early %d", ms.Seq), "lane_refused",
			"meter summary for period %d, which has not ended: dropped, sent again later", ms.Seq)
		return
	}
	if ms.Seq != last+1 && s.peerHeldLocked()+len(raw)+len(e.Body) > maxPeerHeldBytes {
		s.logOnceLocked(fmt.Sprintf("peer held full %d", last), "lane_refused",
			"meter summary for period %d: the peer's unreconciled summaries hold %d bytes already (at most %d), sent again later", ms.Seq, s.peerHeldLocked(), maxPeerHeldBytes)
		return
	}
	whole, _, err := s.peerPages.add(raw, e.Body, ms)
	switch {
	case errors.Is(err, errPagesFull):
		s.logOnceLocked(fmt.Sprintf("peer pages full %d", last), "lane_refused",
			"meter summary page %d of %d for period %d: pages of %d periods are open already, sent again later", ms.Page, ms.Pages, ms.Seq, maxPagedPeriods)
		return
	case err != nil:
		s.setAsideLocked(ctx, ms.Seq, err.Error())
		return
	case whole == nil:
		return // more pages to come
	}
	kept, err := s.sums.put(whole)
	if err != nil {
		s.logLocked("error", "keep the peer's pages of summary %d (sent again later): %v", ms.Seq, err)
		return
	}
	s.orphanSumLocked(s.snap.Peer[ms.Seq], ms.Seq)
	s.snap.Peer[ms.Seq] = kept
	if s.role == contract.RolePayee {
		envs, _ := pageEnvs(whole)
		for _, r := range envs {
			s.teeLocked(teeEnv, r)
		}
	}
	s.reconcileLocked(ctx)
	if s.rec.Last() > last {
		s.flushOwnLocked() // the window moved: the next ones go at once
	}
}

// setAsideNull is the peer's summary of a period set aside: held as if the
// peer had sent none, so the period reconciles without it (the reconciler
// says "no summary"), and nothing the peer sends for the period later
// changes that.
var setAsideNull = json.RawMessage("null")

// setAsideLocked sets the peer's summary of period n aside, for good.
func (s *Station) setAsideLocked(ctx context.Context, n uint64, why string) {
	s.peerPages.drop(n)
	s.orphanSumLocked(s.snap.Peer[n], n)
	s.snap.Peer[n] = setAsideNull
	s.logLocked("peer_fault", "period %d: the peer's summary is set aside, as if it sent none (%s)", n, why)
	s.reconcileLocked(ctx)
}

// heldAgainLocked takes a summary or page of period ms.Seq when the
// peer's whole summary of it is held already: one with the body held is
// ignored; a page of an unpaged summary, an unpaged summary for a paged
// one, or a page whose body differs sets the period aside.
func (s *Station) heldAgainLocked(ctx context.Context, ms *summary.MeterSummary, body []byte, held json.RawMessage) {
	if bytes.Equal(held, setAsideNull) {
		return
	}
	raw, err := s.sums.get(held)
	if err != nil {
		return
	}
	bodies, err := storedBodies(raw)
	if err != nil {
		return
	}
	paged := len(bodies) > 1
	switch {
	case paged != (ms.Pages != 0):
		s.setAsideLocked(ctx, ms.Seq, "both an unpaged summary and a page")
	case !paged:
		// A second unpaged summary: the first is kept, as before.
	case ms.Page < 1 || int(ms.Page) > len(bodies):
		s.setAsideLocked(ctx, ms.Seq, fmt.Sprintf("page %d of %d", ms.Page, len(bodies)))
	case !bytes.Equal(bodies[ms.Page-1], body):
		s.setAsideLocked(ctx, ms.Seq, fmt.Sprintf("a second, different page %d", ms.Page))
	}
}

// peerHeldLocked is the bytes of the peer's unreconciled summaries held:
// whole ones (Peer) and pages not all in yet.
func (s *Station) peerHeldLocked() int {
	n := s.peerPages.bytes()
	for _, raw := range s.snap.Peer {
		n += heldBytes(raw)
	}
	return n
}

// inWindowLocked reports whether period n is one of the contract's: whole,
// and over by its end. No other is ever closed or reconciled.
func (s *Station) inWindowLocked(n uint64) bool {
	if n == 0 {
		return false
	}
	_, end, err := summary.PeriodBounds(s.c, n)
	return err == nil && end.Before(s.c.End().Add(time.Second))
}

// reconcileSides runs the reconciler on two signed envelopes.
func (s *Station) reconcileSides(n uint64, seq uint32, payerEnv, payeeEnv json.RawMessage) (*reconcile.Result, error) {
	payerEnv, err := s.sums.get(payerEnv)
	if err != nil {
		return nil, err
	}
	if payeeEnv, err = s.sums.get(payeeEnv); err != nil {
		return nil, err
	}
	ps, err := storedSide(payerEnv, nil)
	if err != nil {
		return nil, err
	}
	qs, err := storedSide(payeeEnv, nil)
	if err != nil {
		return nil, err
	}
	res, err := s.rec.Reconcile(n, seq, ps, qs)
	if err == nil {
		s.notePeerFaultsLocked(res)
	}
	if err == nil && s.role == contract.RolePayer && s.cfg.Policy.AwaitPayeeOff {
		s.notePeerCumsLocked(n, qs.Summary)
	}
	return res, err
}

// peerFaultClasses are the fixed classes a peer's faults are said under.
// A fault's reason may quote what the peer sent, so it never keys anything.
var peerFaultClasses = []string{
	"declared roots", "declared units_delta", "declared units_cumulative",
	"declared units overflow", "leaves are not in tree order",
}

// peerFaultClass maps a peer fault to one of a bounded set of classes.
func peerFaultClass(f reconcile.Fault) string {
	if f.Index >= 0 {
		return "leaf"
	}
	for _, c := range peerFaultClasses {
		if strings.HasPrefix(f.Reason, c) {
			return c
		}
	}
	return "summary"
}

// maxFaultDetail bounds the peer's text a peer_fault event quotes.
const maxFaultDetail = 200

// notePeerFaultsLocked says what was wrong with the peer's summary: each
// fault class once while it repeats, with the first reason and period seen.
// A class absent from a period is forgotten, so it is said again if it
// returns. The classes are fixed, so a peer cannot grow what is kept.
func (s *Station) notePeerFaultsLocked(res *reconcile.Result) {
	peer := reconcile.Payee
	if s.role == contract.RolePayee {
		peer = reconcile.Payer
	}
	if s.said == nil {
		s.said = map[string]string{}
	}
	seen := map[string]bool{}
	for _, f := range res.Faults {
		if f.Party != peer {
			continue
		}
		class := peerFaultClass(f)
		site := "peer fault " + class
		if seen[class] {
			continue
		}
		seen[class] = true
		if _, said := s.said[site]; said {
			continue
		}
		why := f.Reason
		if len(why) > maxFaultDetail {
			why = why[:maxFaultDetail] + "..."
		}
		s.said[site] = class
		s.logLocked("peer_fault", "the peer's summary (from period %d): %s: %q", res.Period, class, why)
	}
	for _, c := range append([]string{"leaf", "summary"}, peerFaultClasses...) {
		if !seen[c] {
			delete(s.said, "peer fault "+c)
		}
	}
}

// reconcileLocked reconciles every period for which both summaries are
// held, in order. The payer signs one commitment once it has caught up
// (no own summary waits for the payee's), not one per period: after a
// restart the payee's summaries arrive one message at a time, and a
// commitment on an early period re-issues a summary the payee has already
// moved past (summary_mismatch). Step commits as well, so a payee that
// never answers does not stop commitments.
func (s *Station) reconcileLocked(ctx context.Context) {
	did := false
	for s.reconcileNextLocked() {
		did = true
	}
	if did && !s.behindLocked() && s.role == contract.RolePayer {
		s.commitLocked(ctx, "reconciled")
	}
}

// behindLocked reports whether an own summary waits for the peer's past
// the time the peer's is due (peerDueLocked).
func (s *Station) behindLocked() bool {
	n := s.rec.Last() + 1
	_, ok := s.snap.Own[n]
	return ok && s.peerDueLocked(n)
}

// peerLagSlack is how long past the peer's lag (PeerLagPeriods periods
// after a period's end, plus the grace) its summary may take to arrive: the
// peer's own grace, its step and the lane.
const peerLagSlack = 5 * time.Second

// peerDueLocked reports whether the peer's summary for period n is due:
// always with no PeerLagPeriods, else from n's end plus that many periods
// plus Grace and peerLagSlack.
func (s *Station) peerDueLocked(n uint64) bool {
	lag := s.cfg.Policy.PeerLagPeriods
	if lag == 0 {
		return true
	}
	_, end, err := summary.PeriodBounds(s.c, n)
	if err != nil {
		return true
	}
	return !s.now().Before(end.Add(time.Duration(lag)*s.c.Period() + s.peerSettleDelay() + s.cfg.Policy.Grace + peerLagSlack))
}

// reconcileNextLocked reconciles the next period if both summaries are held.
func (s *Station) reconcileNextLocked() bool {
	{
		n := s.rec.Last() + 1
		own, okO := s.snap.Own[n]
		peer, okP := s.snap.Peer[n]
		if !okO || !okP {
			return false
		}
		payerEnv, payeeEnv := own, peer
		if s.role == contract.RolePayee {
			payerEnv, payeeEnv = peer, own
		}
		// The reconciled summary carries the period number as its seq; a
		// commitment re-issues it under its own seq (summary.WithSeq).
		if s.role == contract.RolePayee && !s.netSettleLocked() {
			s.forgivenLocked() // as of the last reconciled period
		}
		res, err := s.reconcileSides(n, uint32(n), payerEnv, payeeEnv)
		if err != nil {
			s.logLocked("error", "reconcile period %d: %v", n, err)
			return false
		}
		s.journal(op{K: opReconcile, N: n, H: uint32(n), A: payerEnv, B: payeeEnv})
		s.keepResult(res)
		delete(s.snap.Peer, n)
		s.peerPages.forget(n)
		for k := range s.snap.Own {
			if k+ownKeep < n {
				delete(s.snap.Own, k)
			}
		}
		floor, _ := s.rateLocked(res.Summary)
		if s.role == contract.RolePayee && s.netSettleLocked() {
			s.netMeterLocked(n, floor)
		} else if s.role == contract.RolePayee {
			s.snap.Forgiven.reconciled(n, floor, res.Summary.Units())
			s.snap.Forgiven.settle(n, s.c, s.sched)
		}
		if len(res.Flags) > 0 {
			s.snap.Flagged++
			s.snap.FlaggedN = append(s.snap.FlaggedN, n)
			if len(s.snap.FlaggedN) > 64 {
				s.snap.FlaggedN = s.snap.FlaggedN[1:]
			}
			var parts []string
			for _, f := range res.Flags {
				name := f.Direction
				if f.Dim != "" {
					name = f.Dim
				}
				parts = append(parts, fmt.Sprintf("%s payer %d payee %d (%d bp)", name, f.PayerDelta, f.PayeeDelta, f.DivergenceBp))
			}
			s.logLocked("flagged", "period %d beyond tolerance: %v", n, parts)
		}
		if res.Dispute != nil {
			if b, err := res.Dispute.Encode(); err == nil && s.keepDisputeLocked(n, b) {
				s.logLocked("dispute", "period %d: dispute raised after %d flagged periods, evidence %d+%d proofs",
					n, len(res.Dispute.FlaggedPeriods), len(res.Dispute.Payer.Proofs), len(res.Dispute.Payee.Proofs))
			}
		}
		if s.role == contract.RolePayer {
			// The payer's spend estimate: its rated reconciled floor per
			// period.
			s.snap.Spend.Observe(floor)
		}
		s.logLocked("reconciled", "period %d: floor %d sat, summary %x", n, floor, res.Hash[:6])
		return true
	}
}

func (s *Station) keepResult(res *reconcile.Result) {
	s.results[res.Period] = res
	s.pruneResults(res.Period)
}

// pruneResults drops the results more than maxResults periods before
// latest. A net-settle half keeps every result from its ledger's next
// period on (NetNext): the net ledger records a period only once both
// halves have reconciled it, and one half may lag the other by any number
// of periods. While a journal replays the ledger is not known yet, so
// nothing is pruned until Restore has the snapshot.
func (s *Station) pruneResults(latest uint64) {
	keepFrom := uint64(math.MaxUint64)
	if s.c.NetSettle() {
		if s.replaying {
			return
		}
		keepFrom = max(s.snap.NetNext, 1)
	}
	for k := range s.results {
		if k+maxResults <= latest && k < keepFrom {
			delete(s.results, k)
		}
	}
}

// rateLocked is rate(summary) under the schedule it pins.
func (s *Station) rateLocked(sm *summary.Summary) (uint64, error) {
	sc, ok := s.sched[sm.RateScheduleRef]
	if !ok {
		return 0, fmt.Errorf("%w: schedule %s", ErrPolicy, sm.RateScheduleRef)
	}
	return summary.Rate(sm, sc)
}

// commitSummaryLocked is the channel.Summary a commitment of seq hashes when
// it re-issues sm.
func (s *Station) commitSummaryLocked(sm *summary.Summary, seq uint32) (channel.Summary, error) {
	w := sm.WithSeq(seq)
	h, err := w.Hash()
	if err != nil {
		return channel.Summary{}, err
	}
	root, err := w.UsageRoot()
	if err != nil {
		return channel.Summary{}, err
	}
	floor, err := s.rateLocked(w)
	if err != nil {
		return channel.Summary{}, err
	}
	return channel.Summary{Hash: h, UsageRoot: root, FloorSat: floor}, nil
}

// latestLocked is the summary the next commitment re-issues: the latest
// reconciled summary, or the empty opening summary before any period, and its
// period (0 for the empty one).
func (s *Station) latestLocked() (*summary.Summary, uint64) {
	if lat := s.rec.Latest(); lat != nil {
		return lat, s.rec.Last()
	}
	return summary.Empty(s.c, 1), 0
}

// owedLocked is owed(c): the payee's rating of its own meter, the period in
// progress included.
func (s *Station) owedLocked() (uint64, error) { return s.ownSatLocked(s.m.Units()) }

// ownSatLocked rates cumulative units of the payee's own meter, on a prepay
// channel each period's use at its own price.
func (s *Station) ownSatLocked(units map[string]uint64) (uint64, error) {
	if s.netSettleLocked() {
		return s.owedOfLocked(units)
	}
	return s.forgivenLocked().Rate.sat(units, s.c, s.sched)
}

// forgivenLocked is the prepay payee's rating of its own meter and what it
// forgives. A state file from before the rating was kept starts it at the
// latest reconciled period, with the use of each period since from this side's
// own summaries.
func (s *Station) forgivenLocked() *forgiveness {
	f := &s.snap.Forgiven
	if f.Rate.Base != nil {
		return f
	}
	err := f.start(s.c, s.sched, s.rec.Last(), s.rec.Latest(), s.m.Closed(), s.m.ClosedUnits(), func(n uint64) map[string]uint64 {
		ms, err := storedSummary(s.snap.Own[n], nil)
		if err != nil {
			return nil
		}
		leaves, err := summaryLeaves(ms)
		if err != nil {
			return nil
		}
		return meter.Deltas(leaves)
	})
	if err != nil {
		s.logLocked("error", "rate this side's meter: %v", err)
	}
	return f
}

// summaryLeaves decodes the leaves of a METER_SUMMARY.
func summaryLeaves(ms *summary.MeterSummary) ([]leaf.Leaf, error) {
	out := make([]leaf.Leaf, 0, len(ms.Leaves))
	for _, b := range ms.Leaves {
		l, err := leaf.DecodeAny(b)
		if err != nil {
			return nil, err
		}
		out = append(out, l)
	}
	return out, nil
}

// unitsUse rates the use of period n, per rating dimension, at the price in
// force in n.
func unitsUse(c *contract.Contract, n uint64, use map[string]uint64, sched map[string]*summary.Schedule) (uint64, error) {
	sc, err := segmentSchedule(c, segmentOf(c, n), sched)
	if err != nil {
		return 0, err
	}
	return summary.RateUnits(use, summary.SegmentBase{}, sc)
}

// owedOfLocked rates cumulative units of the payee's own meter in a
// net-settle channel. Across a segment boundary bflow takes the base from the
// latest reconciled summary.
func (s *Station) owedOfLocked(units map[string]uint64) (uint64, error) {
	ref, _, _ := s.c.ActiveSegment(s.now())
	sc, ok := s.sched[ref]
	if !ok {
		return 0, fmt.Errorf("%w: schedule %s", ErrPolicy, ref)
	}
	base := summary.SegmentBase{Units: map[string]uint64{}}
	if lat := s.rec.Latest(); lat != nil && lat.RateScheduleRef == ref {
		base = lat.SegmentBase
	}
	return summary.RateUnits(units, base, sc)
}

// broadcastLocked submits a completed transaction to the chain and, on the
// lab chain with MineOnBroadcast, mines confirmation_depth blocks.
func (s *Station) broadcastLocked(ctx context.Context, tx *transaction.Transaction) error {
	if _, err := s.cfg.Chain.Submit(ctx, tx.Bytes()); err != nil {
		return err
	}
	if s.cfg.Policy.MineOnBroadcast {
		if _, err := s.cfg.Chain.Mine(ctx, int(max(s.c.Settlement.ConfirmationDepth, 1))); err != nil {
			return err
		}
	}
	return nil
}

// LegNeedSat is what one leg asks of the wallet: the deposit, the funding
// fee and a change floor.
func (p Policy) LegNeedSat() uint64 { return p.DepositSat + p.FundingFeeSat + ChangeFloorSat }

// ChangeFloorSat is the change a leg's funding leaves above deposit and fee.
const ChangeFloorSat = 1_000

// Rememberer is an optional part of a Chain: one that keeps the
// transactions it is told of, so that their spenders can be sent with
// their parents attached (a real chain). A station tells it of every
// wallet coin it holds, live and after a restart.
type Rememberer interface {
	Remember(tx *transaction.Transaction)
}

// rememberLocked tells the chain of the coins in r.
func (s *Station) rememberLocked(r *openRec) {
	rm, ok := s.cfg.Chain.(Rememberer)
	if !ok || r == nil {
		return
	}
	o, err := r.params()
	if err != nil {
		return
	}
	for _, in := range o.Inputs {
		rm.Remember(in.Tx)
	}
}

// rememberTxLocked tells the chain of a transaction this station holds and
// whose outputs it will spend: a re-anchor settlement, parent of the next
// leg's commitments and refund, which a chain view may not show before it is
// mined.
func (s *Station) rememberTxLocked(tx *transaction.Transaction) {
	if rm, ok := s.cfg.Chain.(Rememberer); ok && tx != nil {
		rm.Remember(tx)
	}
}

// recordWalletLocked hands a RecordedWallet its record and the way to keep
// it in this station's state.
func (s *Station) recordWalletLocked() {
	rw, ok := s.cfg.Wallet.(RecordedWallet)
	if !ok {
		return
	}
	if aw, ok := rw.(AnsweringWallet); ok {
		// Not at the next step: a crash before it would leave the hold of a
		// payment that was answered.
		aw.OnAnswer(func() { s.CollectWallet(0) })
	}
	rw.Record(s.snap.Wallet, func(rec WalletRecord, durable bool) error {
		// Called from inside Wallet.Inputs and Collect, which run under
		// the station's lock.
		s.snap.Wallet = rec
		if durable {
			return s.durableLocked()
		}
		return nil
	})
}

// CollectWallet puts on file what this station's wallet answered to a
// payment asked for, waiting at most wait for an answer still out: a
// daemon that stops calls it last, so that a coin already paid is not left
// behind a hold.
func (s *Station) CollectWallet(wait time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if lw, ok := s.cfg.Wallet.(LateWallet); ok {
		lw.Collect(wait)
	}
}

// coinLine names a wallet coin for an operator: transaction, output, key id
// and amount of each input.
func coinLine(r *openRec) string {
	if r == nil {
		return "none"
	}
	o, err := r.params()
	if err != nil {
		return fmt.Sprintf("unreadable (%v)", err)
	}
	var parts []string
	for _, in := range o.Inputs {
		var sat uint64
		if int(in.Vout) < len(in.Tx.Outputs) {
			sat = in.Tx.Outputs[in.Vout].Satoshis
		}
		parts = append(parts, fmt.Sprintf("txid %s output %d, key id %q, %d sat", in.Tx.TxID(), in.Vout, in.KeyID, sat))
	}
	return strings.Join(parts, "; ")
}

// strandedLocked says, once per coin, that a wallet coin is left behind by a
// channel that will not use it. Nothing here sweeps it.
func (s *Station) strandedLocked(r *openRec, why string) {
	if r == nil {
		return
	}
	s.logOnceLocked("stranded "+coinLine(r), "wallet_coin_stranded", "%s: a coin the wallet paid stays at the payer's key and is not spent by this channel: %s", why, coinLine(r))
}

// connLiveLocked reports whether the station has a connection that is not
// closed.
func (s *Station) connLiveLocked() bool {
	if s.conn == nil {
		return false
	}
	select {
	case <-s.conn.Done():
		return false
	default:
		return true
	}
}

// coinKeyID is the key id of a wallet coin's first input, for the log.
func coinKeyID(ins []settle.WalletInput) string {
	if len(ins) == 0 {
		return ""
	}
	return ins[0].KeyID
}

// logOnceLocked logs like logLocked, but not again while the same line is
// the last thing said at site (one name per call site): a step that fails
// the same way every tick says so once. forgetLocked starts it over.
func (s *Station) logOnceLocked(site, kind, format string, args ...any) {
	line := fmt.Sprintf(format, args...)
	if s.said == nil {
		s.said = map[string]string{}
	}
	if s.said[site] == line {
		return
	}
	s.said[site] = line
	s.logLocked(kind, "%s", line)
}

// forgetLocked drops what was said at the sites with this prefix: the thing
// they complained of has since worked, so the next failure is said again.
func (s *Station) forgetLocked(prefix string) {
	for site := range s.said {
		if strings.HasPrefix(site, prefix) {
			delete(s.said, site)
		}
	}
}

func (s *Station) heightLocked(ctx context.Context) uint32 {
	h, _ := s.heightOKLocked(ctx)
	return h
}

// heightOKLocked is the chain tip and whether it was read (0, false on a
// failed read, logged).
func (s *Station) heightOKLocked(ctx context.Context) (uint32, bool) {
	h, err := s.cfg.Chain.CurrentHeight(ctx)
	if err != nil {
		s.logLocked("error", "chain height: %v", err)
		return 0, false
	}
	s.observeTipLocked(ctx, h, s.now())
	return h, true
}

// recTrackerLocked wraps the live chain for one SPV check whose answers are
// journalled with it.
func (s *Station) recTrackerLocked() *recTracker { return &recTracker{t: s.cfg.Chain} }

// fundedOnceLocked reports whether any leg of the channel has been funded
// (it may since have settled).
func (s *Station) fundedOnceLocked() bool {
	if s.netSettleLocked() {
		// A net-settle half is never funded: it is on the board, and past
		// the unfunded expiry, once its contract is accepted.
		return s.snap.Status == StatusAccepted || s.snap.Closed
	}
	for _, l := range s.snap.Legs {
		if l.State == "funded" || l.State == "settled" {
			return true
		}
	}
	return false
}

// boardLocked publishes a payee's gate on the board once a leg has been
// funded. Before that the channel has paid nothing, so it names no subject
// in the feed: a new gate starts funded (nothing owed yet), and a contract
// that never funds must not read as funded.
func (s *Station) boardLocked() {
	if s.gate == nil || s.cfg.Board == nil || !s.fundedOnceLocked() {
		return
	}
	if s.cfg.Board.Gate(s.ch.String()) != s.gate {
		s.cfg.Board.Add(s.gate)
	}
}

// triggerLocked is leg's settlement trigger, its jitter drawn once per leg
// from a seed persisted with the station (the seed itself from crypto/rand).
func (s *Station) triggerLocked(leg uint32) (*settle.Trigger, error) {
	if t := s.trig[leg]; t != nil {
		return t, nil
	}
	seed, ok := s.snap.Seeds[leg]
	if !ok {
		seed = settle.CryptoRand().Uint64()
		s.snap.Seeds[leg] = seed
	}
	p := settle.ParamsFrom(s.c, s.cfg.Policy.SafetyBlocks, s.cfg.Policy.RollMarginSat)
	t, err := settle.NewTrigger(p, rand.New(rand.NewPCG(seed, uint64(leg))))
	if err != nil {
		return nil, err
	}
	s.trig[leg] = t
	return t, nil
}

// --- observation, for daemons and the simulation ---

// Info is a read-only view of a station.
type Info struct {
	Role        contract.Role
	Channel     string
	Status      string
	Reconciled  uint64
	MeterClosed uint64
	BestSeq     uint32
	BestCum     uint64
	ActiveLeg   uint32
	Legs        []LegView
	Settlements []Settlement
	// Credits are the credit refunds of the channel: unused prepaid
	// credit returned to the payer, or recorded as not sent.
	Credits []CreditRec `json:"credits,omitempty"`
	// OwedReturns: payee, later returns of credit still owed.
	OwedReturns   []OwedReturn `json:"owed_returns,omitempty"`
	Pending       bool         // a payer commitment awaits its result, a leg awaits funding, or a settlement awaits depth
	Closed        bool
	Flagged       uint64
	FlaggedN      []uint64
	Disputes      int
	Results       map[string]uint64
	Gate          *enforce.Status
	Sent, Handled uint64
	Withhold      bool
	// Closing: payer, a close is signed and not settled. It goes back to
	// false, the channel still open, when the payee had settled the leg
	// itself: the channel is then closed again on the next leg.
	Closing bool
	// CreditDueSat is, on a payer whose channel is closed, the credit the
	// payee has yet to return.
	CreditDueSat uint64
	// Reanchor is the state of the re-anchor under way ("" when none):
	// proposed, signed or released.
	Reanchor string
	Floor    uint64
	Owed     uint64
	// Forgiven is what the payee's gate takes off Owed: metering differences
	// within the contract's tolerance.
	Forgiven uint64 `json:"forgiven,omitempty"`
	// LateSat: late owed returns, settled on top of the floor.
	LateSat uint64
	LastErr string
	// NoMeter is why the channel's configured meter cannot serve it (""
	// when it can, or none is configured).
	NoMeter string `json:"no_meter,omitempty"`
	// MeterSilent is when the configured meter last gave a usable answer,
	// set once it has not for longer than a stale control input is held,
	// until it does (MeterAnswered), and MeterSilentCause why it does not
	// (SilentCauses). A payee's gate is no better than throttled meanwhile.
	MeterSilent      string `json:"meter_silent,omitempty"`
	MeterSilentCause string `json:"meter_silent_cause,omitempty"`
	// OpenHeld is why a payer opens no further leg: it could pay nothing on
	// it ("" when one may be opened).
	OpenHeld string `json:"open_held,omitempty"`
	// Net-settle, this station's paying half: NetOwed is what the peer owes
	// it in periods with no proof of payment here, NetOwing what this
	// station owes in periods whose payment is not mined. A link may close
	// with either.
	NetOwed  NetUnpaid `json:"net_owed,omitzero"`
	NetOwing NetUnpaid `json:"net_owing,omitzero"`
	// NetOpen is the periods a closed link metered and has not recorded, as
	// the peer was away or the final period could not move any more. What
	// they are worth is not agreed: Sat is 0.
	NetOpen NetUnpaid `json:"net_open,omitzero"`
	// SaveFailing: the last save of the state file failed; the station
	// answers no commitment accepted until a save succeeds.
	SaveFailing bool
	// Net credit (a net-settle paying half, version 5): NetCreditOpen is
	// this station's credit open at the peer, NetCreditReturned what the
	// peer returned of it on chain; NetCreditOwed is the peer's credit open
	// here, NetCreditReturnedPeer what this station returned of it.
	NetCreditOpen         uint64 `json:"net_credit_open,omitempty"`
	NetCreditReturned     uint64 `json:"net_credit_returned,omitempty"`
	NetCreditOwed         uint64 `json:"net_credit_owed,omitempty"`
	NetCreditReturnedPeer uint64 `json:"net_credit_returned_peer,omitempty"`
}

// LegView is a leg as the station records it.
type LegView struct {
	Index          uint32
	State          string // opened, acked, broadcast, funded, settled, refunded
	DepositSat     uint64
	Base           uint64
	BaseAfter      uint64 // a settled leg: what the channel had paid in all when it ended, net of credit returned
	RefundLockTime uint32
	FundingTxid    string
	FundingVout    uint32
	ReanchorOf     uint32 // not 0: the leg is output 1 of that leg's re-anchor settlement
	SettleTxid     string
	RefundTxid     string
}

// Info returns the station's state.
func (s *Station) Info() Info {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.infoLocked()
}

func (s *Station) infoLocked() Info {
	in := Info{
		Role: s.role, Channel: s.ch.String(), Status: s.snap.Status, Reconciled: s.rec.Last(), MeterClosed: s.m.Closed(),
		Settlements: append([]Settlement(nil), s.snap.Settlements...), Credits: append([]CreditRec(nil), s.snap.Credits...), OwedReturns: append([]OwedReturn(nil), s.snap.Owed...), Closed: s.snap.Closed,
		LateSat: s.snap.LateSat,
		Flagged: s.snap.Flagged, FlaggedN: append([]uint64(nil), s.snap.FlaggedN...), Disputes: len(s.snap.Disputes), Results: map[string]uint64{}, Sent: s.sent, Handled: s.handled,
		Withhold: s.snap.Withhold,
	}
	for k, v := range s.snap.Results {
		in.Results[k] = v
	}
	for _, l := range s.sortedLegs() {
		in.Legs = append(in.Legs, LegView{Index: l.Index, State: l.State, DepositSat: l.DepositSat, Base: l.Base, BaseAfter: l.BaseAfter,
			RefundLockTime: l.RefundLockTime, FundingTxid: l.FundingTxid, FundingVout: l.FundingVout, ReanchorOf: l.ReanchorOf,
			SettleTxid: l.SettleTxid, RefundTxid: l.RefundTxid})
	}
	if r := s.snap.Reanchor; r != nil {
		in.Reanchor = r.State
	}
	if lat, _ := s.latestLocked(); lat != nil {
		in.Floor, _ = s.rateLocked(lat)
	}
	if s.lastErr != nil {
		in.LastErr = s.lastErr.Error()
	}
	in.SaveFailing = s.saveErr != nil
	in.NoMeter = s.noMeter
	if !s.snap.Closed {
		in.MeterSilent, in.MeterSilentCause = s.snap.MeterSilent, s.snap.MeterSilentCause
	}
	in.NetOwed, in.NetOwing = s.netUnpaidLocked()
	in.NetOpen = s.netOpenLocked()
	in.NetCreditOpen, in.NetCreditReturned = s.snap.NetCreditOwn, s.snap.NetCreditReturned
	in.NetCreditOwed, in.NetCreditReturnedPeer = s.snap.NetCreditPeer, s.snap.NetReturnedSat
	if s.payer != nil {
		in.Closing, in.CreditDueSat = s.snap.Closing != "" && !s.snap.Closed, creditDue(&s.snap)
		in.BestSeq, in.BestCum = s.payer.Best()
		in.ActiveLeg = s.payer.ActiveLeg()
		in.OpenHeld = s.openHeldLocked()
		in.Pending = len(s.snap.Pending) > 0 || len(s.snap.PendingSettled) > 0 || len(s.snap.PendingFunded) > 0 || s.snap.Reanchor != nil
		for _, l := range s.snap.Legs {
			if l.State == "opened" || l.State == "acked" {
				in.Pending = true
			}
		}
	}
	if s.payee != nil {
		if b := s.payee.Best(); b != nil {
			in.BestSeq, in.BestCum = b.Commitment.Seq, b.Commitment.CumulativeSat
		}
		in.ActiveLeg = s.payee.ActiveLeg()
		in.Pending = len(s.snap.PendingFunded) > 0 || len(s.snap.Unbroadcast) > 0
		in.Owed, _ = s.owedLocked()
		in.Forgiven = s.snap.Forgiven.Sat
		st := s.gate.Status()
		in.Gate = &st
	}
	return in
}

// Events returns the report log.
func (s *Station) Events() []Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Event(nil), s.snap.Events...)
}

// Disputes returns the dispute records raised (canonical JSON).
func (s *Station) Disputes() []json.RawMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]json.RawMessage(nil), s.snap.Disputes...)
}

// WaitFor blocks until cond holds for the station's Info or ctx ends.
func (s *Station) WaitFor(ctx context.Context, cond func(Info) bool) error {
	for {
		s.mu.Lock()
		in := s.infoLocked()
		ch := s.changed
		s.mu.Unlock()
		if cond(in) {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w: %w", ErrWaiting, ctx.Err())
		case <-ch:
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// LeafProof is a disclosure proof with its leaf key and the usage root it
// was built against.
type LeafProof struct {
	Proof *leaf.Proof
	Key   []byte
	Root  [32]byte
}

// Prove builds a single-leaf disclosure proof of one leaf of dir
// in reconciled period n, from this station's reconciled tree, preferring a
// per-class leaf (it discloses one class of one subject). The proof verifies
// against the usage root of any commitment that hashed period n's summary,
// alone.
func (s *Station) Prove(n uint64, dir string) (*LeafProof, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	res := s.results[n]
	if res == nil {
		return nil, fmt.Errorf("%w: period %d is not in the kept results", ErrNotYet, n)
	}
	t := res.Trees[dir]
	if t == nil || t.Count() == 0 {
		return nil, fmt.Errorf("%w: no %s leaves in period %d", ErrNotYet, dir, n)
	}
	idx := 0
	for i := 0; i < t.Count(); i++ {
		if !bytes.Contains(t.Leaf(i).Encode(), []byte(`"class":"all"`)) {
			idx = i
			break
		}
	}
	p, err := res.Prove(dir, t.Leaf(idx).Key())
	if err != nil {
		return nil, err
	}
	return &LeafProof{Proof: p, Key: t.Leaf(idx).Key(), Root: res.UsageRoot}, nil
}

// sortedLegs lists the station's legs in order.
func (s *Station) sortedLegs() []*legInfo {
	out := make([]*legInfo, 0, len(s.snap.Legs))
	for _, l := range s.snap.Legs {
		out = append(out, l)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Index < out[j].Index })
	return out
}

// Reconciled returns the reconciled summary hash of period n, if the station
// still keeps that period's result.
func (s *Station) Reconciled(n uint64) ([32]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if res := s.results[n]; res != nil {
		return res.Hash, true
	}
	return [32]byte{}, false
}
