package enforce

import (
	"fmt"
	"sync"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
)

// State is the gate's state for one channel.
type State string

// Gate states.
const (
	StateFunded     State = "funded"
	StateLapsed     State = "lapsed"
	StateDelinquent State = "delinquent"
	StateClosed     State = "closed"
)

// Action is what the gate asks the datapath to do: the feed vocabulary
// (frozen with the feed).
type Action string

// Actions.
const (
	ActionFunded    Action = "funded"
	ActionThrottled Action = "throttled"
	ActionDropped   Action = "dropped"
)

// rank orders actions from permissive to restrictive.
func (a Action) rank() int {
	switch a {
	case ActionFunded:
		return 0
	case ActionThrottled:
		return 1
	}
	return 2
}

// Reasons a status carries.
const (
	ReasonFunded       = "funded"
	ReasonLapse        = "commitments_behind_delivery"
	ReasonDelinquent   = "delinquent"
	ReasonControlStale = "control_stale"
	ReasonClosed       = "closed"
	// ReasonNoMeter: the agent or the payee has no meter for the channel
	// (its meter adapter could not be built), so nothing owed can be
	// verified. An agent throttles, a payee drops.
	ReasonNoMeter = "no_meter"
	// ReasonMeterSilent: the payee's meter has not answered for longer than
	// a stale control input is held: throttled.
	ReasonMeterSilent = "meter_silent"
)

// GateConfig describes one channel's gate.
type GateConfig struct {
	Channel  string   // channel id, hex
	Payer    string   // payer identity key, hex (already through the strict gate)
	Schema   string   // leaf schema: the feed lists gateway-v1 subjects as publishers
	Subjects []string // contract subjects
	Terms    Terms
	// Escalator is the durable path; nil records nothing and keeps the lapse
	// action (as "notify"): the gate still goes delinquent past
	// DelinquentAfter, with the lapse action, and HoldStop still applies.
	Escalator Escalator
	// HoldStop holds a delinquent gate until the payer commits more than it
	// had at the escalation (a new payment update or a new channel): a
	// spend estimate that decays while the payer is quiet never lifts it.
	// For commitment-backed channels (prepay, agent). A net-settle channel
	// commits nothing ahead and leaves it off: it recovers when its overdue
	// amount is settled.
	HoldStop bool
	// StaleAfter is how long the control input may be silent before the
	// gate holds its state (default one period). The hold lasts
	// stale_windows credit windows (Terms.StaleHold); then a funded subject
	// is throttled.
	StaleAfter time.Duration
	// Now is the clock; default time.Now.
	Now func() time.Time
}

// Status is a gate's exported state.
type Status struct {
	Channel    string   `json:"channel_id"`
	Payer      string   `json:"payer"`
	Schema     string   `json:"schema"`
	Subjects   []string `json:"subjects"`
	State      State    `json:"state"`
	Action     Action   `json:"action"`
	Reason     string   `json:"reason"`
	Since      string   `json:"since"`
	LapseSince string   `json:"lapse_since,omitempty"`
	Stale      bool     `json:"stale"`
	Escalated  bool     `json:"escalated"`
	Inputs     Inputs   `json:"inputs"`
	// UnderCapped: the predicate needs more headroom than the contract lets
	// a commitment carry (exported so it is visible before the
	// channel lapses under its own terms).
	UnderCapped bool `json:"under_capped"`
}

// Snapshot is a gate's persisted state.
type Snapshot struct {
	State       State  `json:"state"`
	Action      Action `json:"action"`
	Reason      string `json:"reason"`
	Since       string `json:"since"`
	LapseSince  string `json:"lapse_since,omitempty"`
	LastControl string `json:"last_control,omitempty"`
	Escalated   bool   `json:"escalated"`
	Inputs      Inputs `json:"inputs"`
	// EscBest is the best commitment at the escalation, set only when
	// Escalated: the floor a held stop is lifted above. Absent in older
	// snapshots, which fall back to Inputs.BestSat.
	EscBest *uint64 `json:"esc_best,omitempty"`
	// EscLookahead is the lookahead at the escalation, set with EscBest.
	// Absent in older snapshots: only a commitment lifts their stop.
	EscLookahead *uint64 `json:"esc_lookahead,omitempty"`
}

// Gate is one channel's fast-path gate. Safe for concurrent use.
type Gate struct {
	mu          sync.Mutex
	cfg         GateConfig
	state       State
	action      Action
	reason      string
	since       time.Time
	lapseSince  time.Time
	lastControl time.Time
	escalated   bool
	// escBest is the best commitment when the gate was escalated: a stop
	// is lifted by a commitment above it, or once what is owed has fallen
	// (late use billed at a lower price) so far that the best covers it with
	// escLook, the lookahead of that time: never by a spend estimate that
	// decays while the payer is quiet.
	escBest  uint64
	escLook  *uint64
	stale    bool
	in       Inputs
	capSat   uint64
	onChange func(Status)
	// hold, when set, is a reason the gate may never show funded: a funded
	// action is throttled instead (SetHold).
	hold string
	// stop, when set, is a reason the gate is shown dropped whatever it
	// decides (SetStop). The decision itself goes on underneath.
	stop string
	// headerStale, when set, is when the party's header source went stale
	// (SetHeaderStale): from then every control input is stale.
	headerStale time.Time
}

// NewGate starts a gate funded (nothing delivered, nothing owed) with its
// control input fresh at now.
func NewGate(cfg GateConfig) *Gate {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	now := cfg.Now()
	return &Gate{cfg: cfg, state: StateFunded, action: ActionFunded, reason: ReasonFunded, since: now, lastControl: now}
}

// SetPrepayCap records the contract's prepay_cap_sat for the under-capped
// gauge.
func (g *Gate) SetPrepayCap(sat uint64) {
	g.mu.Lock()
	g.capSat = sat
	g.mu.Unlock()
}

// OnChange registers a callback for state or action changes (the operator
// notifier seam; called without the gate's lock held).
func (g *Gate) OnChange(f func(Status)) {
	g.mu.Lock()
	g.onChange = f
	g.mu.Unlock()
}

// ControlSeen marks the control input fresh at now (for a station, every
// step; for a verify-only agent, every successful read of the key holder's
// feed).
func (g *Gate) ControlSeen(now time.Time) {
	g.mu.Lock()
	if now.After(g.lastControl) {
		g.lastControl = now
	}
	g.mu.Unlock()
}

// Evaluate runs the predicate on fresh inputs at now: per tick and on every
// verified commitment. While the control input is stale the inputs are
// recorded but the state is held (fail functional).
func (g *Gate) Evaluate(now time.Time, in Inputs) Status {
	g.mu.Lock()
	g.in = in
	st, changed, cb := g.applyLocked(now, true)
	g.mu.Unlock()
	if changed && cb != nil {
		cb(st)
	}
	return st
}

// EvaluateBehind is Evaluate for a party that has not caught up: inputs that
// fund the payer count, any other decide nothing and the last state holds.
// The caller does not call ControlSeen meanwhile, so the hold is the one of a
// stale control input: staleAfter and then Terms.StaleHold since the last
// time it did, or since the gate was made, then throttled, never dropped.
func (g *Gate) EvaluateBehind(now time.Time, in Inputs) Status {
	if Funded(in) {
		return g.Evaluate(now, in)
	}
	return g.Tick(now)
}

// SetHeaderStale marks every control input stale from since: the party's
// newest block header is older than the contract's header_stale_sec, and
// the stale_windows hold counts from since. A zero since lifts it (the
// next fresh evaluation decides). It takes effect at the next Evaluate or
// Tick.
func (g *Gate) SetHeaderStale(since time.Time) {
	g.mu.Lock()
	g.headerStale = since
	g.mu.Unlock()
}

// HeaderStale is the time SetHeaderStale last set (zero: not stale).
func (g *Gate) HeaderStale() time.Time {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.headerStale
}

// Throttle throttles a funded gate at now without evaluating the
// predicate, as a control input stale past its hold does (net settlement:
// a payment whose proof is late in blocks). A lapsed or closed gate is left
// as it is; the next Evaluate on a fresh control input decides again.
func (g *Gate) Throttle(now time.Time) Status {
	g.mu.Lock()
	changed := g.state == StateFunded && g.action == ActionFunded
	if changed {
		g.action, g.reason = ActionThrottled, ReasonControlStale
	}
	st, cb := g.statusLocked(), g.onChange
	g.mu.Unlock()
	if changed && cb != nil {
		cb(st)
	}
	return st
}

// SetHold pins the gate at no better than throttled, with reason, until
// SetHold(now, "") lifts it: a funded action becomes throttled; lapsed,
// delinquent, closed or dropped stay as they are. Every later evaluation
// keeps the pin.
func (g *Gate) SetHold(now time.Time, reason string) Status {
	g.mu.Lock()
	prev := g.action
	g.hold = reason
	if reason == "" {
		// Re-decide on the next fresh evaluation.
		if g.reason == ReasonNoMeter || g.reason == ReasonMeterSilent {
			g.reason = ReasonControlStale
		}
	}
	g.clampLocked()
	st, cb := g.statusLocked(), g.onChange
	g.mu.Unlock()
	if prev != st.Action && cb != nil {
		cb(st)
	}
	return st
}

// SetStop closes the gate with reason until SetStop("") lifts it: the status
// is dropped whatever the gate decides meanwhile, and the decision of that
// moment shows once it is lifted. Not persisted: the caller sets it again
// before a restored gate is served.
func (g *Gate) SetStop(reason string) Status {
	g.mu.Lock()
	prev := g.statusLocked()
	g.stop = reason
	st, cb := g.statusLocked(), g.onChange
	g.mu.Unlock()
	if (prev.Action != st.Action || prev.Reason != st.Reason) && cb != nil {
		cb(st)
	}
	return st
}

func (g *Gate) clampLocked() {
	if g.hold != "" && g.action == ActionFunded {
		g.action, g.reason = ActionThrottled, g.hold
	}
}

// Tick re-applies the timers at now with the last inputs: control staleness
// and delinquency. It never evaluates a new predicate result.
func (g *Gate) Tick(now time.Time) Status {
	g.mu.Lock()
	st, changed, cb := g.applyLocked(now, false)
	g.mu.Unlock()
	if changed && cb != nil {
		cb(st)
	}
	return st
}

// Close marks the channel closed: dropped from here on.
func (g *Gate) Close(now time.Time) Status {
	g.mu.Lock()
	changed := g.state != StateClosed
	if changed {
		g.state, g.action, g.reason, g.since = StateClosed, ActionDropped, ReasonClosed, now
	}
	st, cb := g.statusLocked(), g.onChange
	g.mu.Unlock()
	if changed && cb != nil {
		cb(st)
	}
	return st
}

// Status returns the gate's state.
func (g *Gate) Status() Status {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.statusLocked()
}

// Config returns the gate's configuration.
func (g *Gate) Config() GateConfig {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.cfg
}

func (g *Gate) applyLocked(now time.Time, fresh bool) (Status, bool, func(Status)) {
	prevState, prevAction := g.state, g.action
	if g.state == StateClosed {
		return g.statusLocked(), false, nil
	}
	// The control input is stale staleAfter past its last refresh, or from
	// the moment the header source went stale, whichever is first.
	staleAt := g.lastControl.Add(g.staleAfter())
	headers := !g.headerStale.IsZero() && !now.Before(g.headerStale)
	if headers && g.headerStale.Before(staleAt) {
		staleAt = g.headerStale
	}
	g.stale = now.After(staleAt) || headers
	switch {
	case g.stale:
		// Hold the last known state for stale_windows credit windows; past
		// them a funded subject is throttled. Nothing is ever dropped for an
		// outage.
		if now.Sub(staleAt) > g.cfg.Terms.StaleHold() && g.action == ActionFunded {
			g.action, g.reason = ActionThrottled, ReasonControlStale
		}
	case fresh || g.reason == ReasonControlStale:
		g.evaluateLocked(now)
	}
	// Delinquency: a lapse that lasts DelinquentAfter goes to the durable
	// path once (the Escalator decides the action).
	// Never while the control input is stale: the payer may have paid in
	// the silence.
	if g.state == StateLapsed && !g.stale && !g.escalated && !g.lapseSince.IsZero() && now.Sub(g.lapseSince) >= g.cfg.Terms.DelinquentAfter() {
		look := g.in.LookaheadSat
		g.escalated, g.escBest, g.escLook = true, g.in.BestSat, &look
		act := g.cfg.Terms.lapseAction()
		if g.cfg.Escalator != nil {
			ev := Evidence{
				Channel: g.cfg.Channel, Payer: g.cfg.Payer, Subjects: append([]string(nil), g.cfg.Subjects...),
				At: canon.FormatTime(now), LapseSince: canon.FormatTime(g.lapseSince), Inputs: g.in,
				LapseAction: g.cfg.Terms.LapseAction, DelinquencyAction: g.cfg.Terms.DelinquencyAction,
			}
			if a, err := g.cfg.Escalator.Escalate(ev); err == nil && a != "" {
				act = a
			}
		}
		g.state, g.action, g.reason, g.since = StateDelinquent, act, ReasonDelinquent, now
	}
	g.clampLocked()
	if g.state != prevState || g.action != prevAction {
		if g.state != prevState {
			g.since = now
		}
		return g.statusLocked(), true, g.onChange
	}
	return g.statusLocked(), false, nil
}

// staleAfter is how long the control input may be silent before it is
// stale (GateConfig.StaleAfter, default one period).
func (g *Gate) staleAfter() time.Duration {
	if g.cfg.StaleAfter > 0 {
		return g.cfg.StaleAfter
	}
	return g.cfg.Terms.Period
}

// coveredLocked reports whether the best commitment funds the payer with no
// less lookahead than at the escalation.
func (g *Gate) coveredLocked() bool {
	if g.escLook == nil {
		return false
	}
	in := g.in
	in.LookaheadSat = max(in.LookaheadSat, *g.escLook)
	return Funded(in)
}

func (g *Gate) evaluateLocked(now time.Time) {
	if Funded(g.in) && (!g.cfg.HoldStop || g.state != StateDelinquent || g.in.BestSat > g.escBest || g.coveredLocked()) {
		held := g.hold != "" && g.state == StateFunded && g.reason == g.hold
		if !held && (g.state != StateFunded || g.action != ActionFunded) {
			g.state, g.action, g.reason, g.since = StateFunded, ActionFunded, ReasonFunded, now
			g.lapseSince, g.escalated = time.Time{}, false
		}
		return
	}
	switch g.state {
	case StateFunded:
		g.state, g.action, g.reason, g.since = StateLapsed, g.cfg.Terms.lapseAction(), ReasonLapse, now
		g.lapseSince = now
	case StateLapsed:
		// Still lapsed. Re-assert the lapse action (a control-stale throttle
		// on a funded subject that then lapses takes the contract's action).
		g.action, g.reason = g.cfg.Terms.lapseAction(), ReasonLapse
	case StateDelinquent:
		// The durable path decided; the fast path does not undo it until a
		// commitment makes the predicate true.
	}
}

func (g *Gate) statusLocked() Status {
	st := Status{
		Channel: g.cfg.Channel, Payer: g.cfg.Payer, Schema: g.cfg.Schema, Subjects: append([]string(nil), g.cfg.Subjects...),
		State: g.state, Action: g.action, Reason: g.reason, Since: canon.FormatTime(g.since),
		Stale: g.stale, Escalated: g.escalated, Inputs: g.in,
	}
	if g.stop != "" && g.state != StateClosed {
		st.Action, st.Reason = ActionDropped, g.stop
	}
	if !g.lapseSince.IsZero() {
		st.LapseSince = canon.FormatTime(g.lapseSince)
	}
	if g.capSat > 0 {
		// The commitment can pay at most floor + cap; the predicate needs
		// owed + lookahead. With the payee's meter at or above the floor,
		// lookahead alone above the cap can never be satisfied.
		st.UnderCapped = g.in.LookaheadSat > g.capSat
	}
	return st
}

// Snapshot exports the gate's state for persistence.
func (g *Gate) Snapshot() Snapshot {
	g.mu.Lock()
	defer g.mu.Unlock()
	s := Snapshot{
		State: g.state, Action: g.action, Reason: g.reason, Since: canon.FormatTime(g.since),
		LastControl: canon.FormatTime(g.lastControl), Escalated: g.escalated, Inputs: g.in,
	}
	if !g.lapseSince.IsZero() {
		s.LapseSince = canon.FormatTime(g.lapseSince)
	}
	if g.escalated {
		b := g.escBest
		s.EscBest, s.EscLookahead = &b, g.escLook
	}
	return s
}

// Restore loads a persisted state.
func (g *Gate) Restore(s Snapshot) error {
	switch s.State {
	case StateFunded, StateLapsed, StateDelinquent, StateClosed:
	default:
		return fmt.Errorf("enforce: snapshot state %q", s.State)
	}
	switch s.Action {
	case ActionFunded, ActionThrottled, ActionDropped:
	default:
		return fmt.Errorf("enforce: snapshot action %q", s.Action)
	}
	parse := func(v string) (time.Time, error) {
		if v == "" {
			return time.Time{}, nil
		}
		return canon.ParseTime(v)
	}
	since, err := parse(s.Since)
	if err != nil {
		return err
	}
	lapse, err := parse(s.LapseSince)
	if err != nil {
		return err
	}
	ctl, err := parse(s.LastControl)
	if err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.state, g.action, g.reason, g.since, g.lapseSince, g.escalated, g.in = s.State, s.Action, s.Reason, since, lapse, s.Escalated, s.Inputs
	// The floor a restored stop is lifted above: the one saved at the
	// escalation, or for an older snapshot the best commitment saved (no
	// later commitment can have been seen before the save).
	g.escBest = s.Inputs.BestSat
	if s.EscBest != nil {
		g.escBest = *s.EscBest
	}
	g.escLook = s.EscLookahead
	if !ctl.IsZero() {
		g.lastControl = ctl
	}
	return nil
}
