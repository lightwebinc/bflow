package station

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
)

// A Host is a station with many channels, one neighbor each: one payee Server
// holds every channel a neighbor pays this station on, the station's own
// payer halves pay its neighbors, and the host's step runs, per neighbor, the
// sovereign net settlement step of each net-settle link. Each channel keeps
// its own lock, state file, gate and ledger; a neighbor's failure, refusal or
// lapse touches only that neighbor's channels (the feed is by payer, and each
// neighbor pays with its own key).
//
// The relation sets a channel's terms, not its format: net-settle by default,
// rates by relation (the schedule a neighbor's contracts must pin), prepay
// for a customer with no standing.

// Relations on a link, named as in RFC 9234.
const (
	RelationCustomer = "customer" // the neighbor is this station's customer
	RelationProvider = "provider" // the neighbor is this station's provider
	RelationPeer     = "peer"
)

// Neighbor is one neighbor of a Host.
type Neighbor struct {
	Name     string
	Key      *ec.PublicKey // the neighbor's identity key
	Relation string        // RelationCustomer, RelationProvider or RelationPeer
	// Standing: a customer with standing net-settles; one without prepays.
	// Providers and peers net-settle unless Prepay is set.
	Standing bool
	// Prepay makes the link prepaid both ways, whatever the relation: each
	// station pays the other on a prepay channel of its own (prepaid.go).
	// Both stations must set it.
	Prepay bool
	// ScheduleRef, when set, is the rate schedule every contract the
	// neighbor proposes to this station must pin, segments included (rates
	// by relation). "" leaves the choice to Policy.AcceptContract.
	ScheduleRef string
}

// Discipline is the neighbor's channel discipline under its relation.
func (n Neighbor) Discipline() string {
	if n.Prepay || (n.Relation == RelationCustomer && !n.Standing) {
		return contract.DisciplinePrepay
	}
	return contract.DisciplineNetSettle
}

// HostConfig configures a Host.
type HostConfig struct {
	// Payee is the configuration of the host's payee Server (role, net
	// settle and the acceptance policy are set by the host; a
	// Policy.AcceptContract given here runs after the host's own checks).
	Payee     Config
	StateDir  string // the Server's state directory
	Neighbors []Neighbor
}

// hostNeighbor is a neighbor and the host's channels with it.
type hostNeighbor struct {
	Neighbor
	key  string
	pays *Station // this station pays the neighbor (net-settle, or Prepay)
	// stepMu serializes this neighbor's net steps (StepNeighbor).
	stepMu sync.Mutex
	err    error // the last step's error
	// refused: why the neighbor's last proposal was refused ("" for none).
	refused string
}

// Host is a station with many channels. Safe for concurrent use; Step and
// Run are serialized.
type Host struct {
	stepMu sync.Mutex
	mu     sync.Mutex
	sv     *Server
	self   string
	ns     []*hostNeighbor
	byKey  map[string]*hostNeighbor
	byName map[string]*hostNeighbor
	// midStep, when set, runs inside StepNeighbor after the net step
	// (tests).
	midStep func(name string)
}

// Host refusal reasons (CONTRACT_REJECT reasons of the host's admission).
const (
	RefuseNotNeighbor     = "not_a_neighbor"
	RefuseDiscipline      = "discipline_not_for_relation"
	RefuseRate            = "rate_not_for_relation"
	RefuseNeighborHasOpen = "neighbor_has_open_net_channel"
	RefuseTermsNotMirror  = "terms_not_mirror_of_payer_half"
	RefuseNotSettled      = "previous_channel_not_settled"
)

// NewHost checks the neighbors and starts the payee Server (restoring every
// channel in StateDir). The caller listens (Host.Server().Listen) and
// attaches each net-settle neighbor's payer half (Attach).
func NewHost(ctx context.Context, cfg HostConfig) (*Host, error) {
	if cfg.Payee.Deriver == nil {
		return nil, fmt.Errorf("%w: no deriver", ErrConfig)
	}
	h := &Host{self: keys.PubKeyHex(cfg.Payee.Deriver.IdentityKey()), byKey: map[string]*hostNeighbor{}, byName: map[string]*hostNeighbor{}}
	for _, n := range cfg.Neighbors {
		if err := h.add(n); err != nil {
			return nil, err
		}
	}
	qcfg := cfg.Payee
	qcfg.Role = contract.RolePayee
	qcfg.NetSettle = true // the host runs the net step of every net-settle channel
	next := qcfg.Policy.AcceptContract
	qcfg.Policy.AcceptContract = func(c *contract.Contract) (string, *contract.Contract) {
		why := h.admit(c)
		h.noteRefusal(c, why)
		if why != "" {
			return why, nil
		}
		if next != nil {
			return next(c)
		}
		return "", nil
	}
	sv, err := NewServer(ctx, qcfg, cfg.StateDir)
	if err != nil {
		return nil, err
	}
	h.sv = sv
	if err := h.checkDisciplines(); err != nil {
		sv.Close()
		return nil, err
	}
	return h, nil
}

func (h *Host) add(n Neighbor) error {
	switch {
	case n.Name == "":
		return fmt.Errorf("%w: a neighbor needs a name", ErrConfig)
	case n.Key == nil:
		return fmt.Errorf("%w: neighbor %s has no key", ErrConfig, n.Name)
	case n.Relation != RelationCustomer && n.Relation != RelationProvider && n.Relation != RelationPeer:
		return fmt.Errorf("%w: neighbor %s: relation %q", ErrConfig, n.Name, n.Relation)
	case n.Standing && n.Prepay:
		return fmt.Errorf("%w: neighbor %s: a neighbor with standing net-settles; it cannot prepay too", ErrConfig, n.Name)
	case n.Standing && n.Relation != RelationCustomer:
		return fmt.Errorf("%w: neighbor %s: standing is a customer's", ErrConfig, n.Name)
	}
	k := keys.PubKeyHex(n.Key)
	switch {
	case k == h.self:
		return fmt.Errorf("%w: neighbor %s is this station", ErrConfig, n.Name)
	case h.byName[n.Name] != nil:
		return fmt.Errorf("%w: neighbor %s named twice", ErrConfig, n.Name)
	case h.byKey[k] != nil:
		return fmt.Errorf("%w: neighbor %s has %s's key", ErrConfig, n.Name, h.byKey[k].Name)
	}
	hn := &hostNeighbor{Neighbor: n, key: k}
	h.ns = append(h.ns, hn)
	h.byKey[k], h.byName[n.Name] = hn, hn
	return nil
}

// admit is the host's acceptance check of a proposal: the payer is a
// neighbor, the discipline is its relation's, the rate its relation's, and
// a net-settle neighbor has one open net channel to this station at most
// (the paid half pairs with the payer half without ambiguity), and a net
// channel shares the period terms of the payer half attached for that
// neighbor (the two halves of one link net their periods together).
func (h *Host) admit(c *contract.Contract) string {
	h.mu.Lock()
	n := h.byKey[c.Parties.Payer.IdentityKey]
	var pays *Station
	if n != nil {
		pays = n.pays
	}
	h.mu.Unlock()
	if n == nil {
		return RefuseNotNeighbor
	}
	if c.Arrangement.Discipline != n.Discipline() {
		return RefuseDiscipline
	}
	if n.ScheduleRef != "" {
		if c.Pricing.RateScheduleRef != n.ScheduleRef {
			return RefuseRate
		}
		for _, s := range c.Segments {
			if s.RateScheduleRef != n.ScheduleRef {
				return RefuseRate
			}
		}
	}
	if c.NetSettle() && pays != nil && !ledgerFinal(pays) {
		// One channel per neighbor at a time: the attached payer half's
		// link still has a period to settle, open or closed.
		return RefuseNotSettled
	}
	if c.NetSettle() && len(h.openNet(n.key)) > 0 {
		return RefuseNeighborHasOpen
	}
	// Only a net-settle neighbor has a payer half (Attach), so pays is nil
	// for a prepay proposal. periodTermsDiffer holds the two halves to one
	// contract version, and under version 5 to one set of party limits.
	if c.NetSettle() && pays != nil && !pays.Info().Closed && periodTermsDiffer(pays.Contract(), c) != "" {
		return RefuseTermsNotMirror
	}
	return ""
}

// openNet lists the open net-settle channels the neighbor of key pays this
// station on.
func (h *Host) openNet(key string) []*Station {
	var out []*Station
	if h.sv == nil {
		return nil
	}
	for _, st := range h.sv.Stations() {
		st.mu.Lock()
		ok := !st.gone && !st.snap.Closed && st.c.NetSettle() && st.c.Parties.Payer.IdentityKey == key
		st.mu.Unlock()
		if ok {
			out = append(out, st)
		}
	}
	return out
}

// paidOpen reports whether the paid half a payer half is paired with is
// still open.
func (h *Host) paidOpen(pays *Station) bool {
	pays.mu.Lock()
	id := pays.snap.NetPaid
	pays.mu.Unlock()
	if id == "" {
		return false
	}
	q := h.sv.Station(id)
	return q != nil && !q.Info().Closed
}

// Server is the host's payee server (Listen, Addr, Close, the feed's board).
func (h *Host) Server() *Server { return h.sv }

// Attach sets the payer half this station pays a neighbor on: a payer
// station (NewPayer or Restore) whose contract has the neighbor's
// discipline and names that neighbor as payee. A customer with no standing
// is never paid, unless its link is set to prepay both ways
// (Neighbor.Prepay). A prepay half is replaced once it has closed and no
// deposit is left in it. A net-settle neighbor's payer half is
// replaced only once the one attached has closed and every period on its
// ledger is final: the host steps one link per neighbor, so an earlier
// link with a period still open (sent, or awaiting the neighbor's proof)
// would never finish it.
func (h *Host) Attach(name string, pays *Station) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := h.byName[name]
	switch {
	case n == nil:
		return fmt.Errorf("%w: no neighbor %s", ErrConfig, name)
	case pays == nil:
		return fmt.Errorf("%w: neighbor %s: no payer station", ErrConfig, name)
	case pays.role != contract.RolePayer:
		return fmt.Errorf("%w: neighbor %s: not a payer station", ErrConfig, name)
	case n.Discipline() != contract.DisciplineNetSettle && !n.Prepay:
		return fmt.Errorf("%w: neighbor %s prepays this station; this station does not pay it", ErrConfig, name)
	case n.Prepay && pays.Contract().NetSettle():
		return fmt.Errorf("%w: neighbor %s: the payer half is net-settle and the link is set to prepay; the contract of pays and the link must have one discipline", ErrConfig, name)
	case !n.Prepay && !pays.Contract().NetSettle():
		return fmt.Errorf("%w: neighbor %s: the payer half is not net-settle", ErrConfig, name)
	case keys.PubKeyHex(pays.self) != h.self:
		return fmt.Errorf("%w: neighbor %s: the payer half is another station's", ErrConfig, name)
	case keys.PubKeyHex(pays.peer) != n.key:
		return fmt.Errorf("%w: neighbor %s: the payer half pays another key", ErrConfig, name)
	case n.pays != nil && n.pays != pays && !n.pays.Info().Closed:
		return fmt.Errorf("%w: neighbor %s: an open payer half is attached", ErrConfig, name)
	case n.pays != nil && n.pays != pays && !ledgerFinal(n.pays):
		return fmt.Errorf("%w: neighbor %s: the attached half %s has periods not final; wait until the old channel settles", ErrConfig, name, n.pays.Channel())
	case n.pays != nil && n.pays != pays && h.paidOpen(n.pays):
		return fmt.Errorf("%w: neighbor %s: the paid half paired with %s is still open; step until it closes", ErrConfig, name, n.pays.Channel())
	}
	if n.Prepay {
		switch err := checkPrepaidHalf(pays); {
		case err != nil && pays.restored:
			// It runs on: refused, it could neither close nor take back
			// its deposits.
			pays.mu.Lock()
			pays.logLocked("policy_warning", "WARNING: %v. The channel on file runs on with it; correct the setting, or close the channel", err)
			pays.mu.Unlock()
		case err != nil:
			return fmt.Errorf("neighbor %s: %w", name, err)
		}
		if n.pays != nil && n.pays != pays {
			n.pays.mu.Lock()
			live := depositsOut(&n.pays.snap)
			n.pays.mu.Unlock()
			if live > 0 {
				return fmt.Errorf("%w: neighbor %s: the attached half %s still has %d deposits out; wait until each is settled or refunded", ErrConfig, name, n.pays.Channel(), live)
			}
		}
	}
	n.pays = pays
	return nil
}

// pair returns the neighbor's sovereign link, or ErrNotYet while it
// cannot be formed. The pairing is kept on both sides: the paid half
// records its payer half (NetPays) and the payer half its paid half
// (NetPaid), in that order, at the first pairing. Each pairs with the
// recorded other half only, after a restart too: a paid half bound to
// another payer half is never taken. A first pairing needs exactly one
// open, unbound net channel from the neighbor; several are refused.
func (h *Host) pair(n *hostNeighbor) (Sovereign, error) {
	if n.pays == nil {
		return Sovereign{}, fmt.Errorf("%w: no payer half attached", ErrNotYet)
	}
	pays := n.pays
	me := pays.Channel().String()
	pays.mu.Lock()
	id := pays.snap.NetPaid
	pays.mu.Unlock()
	var paid *Station
	if id != "" {
		if paid = h.sv.Station(id); paid == nil {
			// The server restored every channel it holds in NewHost.
			return Sovereign{}, fmt.Errorf("%w: the paired channel %s is not held by this station", ErrConfig, short(id))
		}
		if b := boundTo(paid); b != "" && b != me {
			return Sovereign{}, fmt.Errorf("%w: the paired channel %s is bound to payer half %s", ErrConfig, short(id), short(b))
		}
	} else {
		var free []*Station
		bound := ""
		for _, st := range h.openNet(n.key) {
			switch b := boundTo(st); b {
			case "", me:
				free = append(free, st)
			default:
				bound = b
			}
		}
		switch len(free) {
		case 0:
			if bound != "" {
				return Sovereign{}, fmt.Errorf("%w: the neighbor's open net channel is bound to payer half %s; that half must close it", ErrConfig, short(bound))
			}
			return Sovereign{}, fmt.Errorf("%w: the neighbor has no open net channel to this station", ErrNotYet)
		case 1:
			paid = free[0]
		default:
			return Sovereign{}, fmt.Errorf("%w: the neighbor has %d open net channels to this station", ErrConfig, len(free))
		}
	}
	sv := Sovereign{Pays: pays, Paid: paid}
	if err := sv.Check(); err != nil {
		return Sovereign{}, err
	}
	if err := record(paid, func(sn *snapshot) *string { return &sn.NetPays }, me); err != nil {
		return Sovereign{}, fmt.Errorf("record the pairing: %w", err)
	}
	if err := record(pays, func(sn *snapshot) *string { return &sn.NetPaid }, paid.Channel().String()); err != nil {
		return Sovereign{}, fmt.Errorf("record the pairing: %w", err)
	}
	return sv, nil
}

// boundTo is the payer half a paid half is paired with ("" for none yet).
func boundTo(st *Station) string {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.snap.NetPays
}

// record sets one pairing field of a station's state to v and saves it,
// once: a field already set is left as it is.
func record(st *Station, field func(*snapshot) *string, v string) error {
	st.mu.Lock()
	defer st.mu.Unlock()
	f := field(&st.snap)
	switch *f {
	case v:
		return nil
	case "":
	default:
		return fmt.Errorf("%w: channel %s is paired with %s, not %s", ErrConfig, st.ch, short(*f), short(v))
	}
	*f = v
	if err := st.durableLocked(); err != nil {
		*f = ""
		return err
	}
	st.signalLocked()
	return nil
}

// ClosePaidOf closes the open paid half bound to the payer half with
// channel id payer, if any. The caller has seen that payer half closed
// with every period final (a payer state file this station no longer
// runs): a crash between the two halves' close saves leaves the paid half
// open, and this finishes the close.
func (h *Host) ClosePaidOf(payer string) bool {
	if payer == "" {
		return false
	}
	for _, st := range h.sv.Stations() {
		st.mu.Lock()
		ok := st.role == contract.RolePayee && !st.snap.Closed && st.snap.NetPays == payer
		st.mu.Unlock()
		if ok {
			st.closePaidHalf("its payer half closed")
			return true
		}
	}
	return false
}

// recoverClose closes the neighbor's paid half when the attached payer
// half has closed and every period on its ledger is final.
func (h *Host) recoverClose(n *hostNeighbor) {
	if n.pays == nil {
		return
	}
	if n.pays.Info().Closed && ledgerFinal(n.pays) {
		h.ClosePaidOf(n.pays.Channel().String())
	}
}

// StepChannels runs the server's step (every channel a neighbor pays this
// station on) and every attached payer half's step.
func (h *Host) StepChannels(ctx context.Context) {
	h.sv.Step(ctx)
	for _, p := range h.payerHalves() {
		if ctx.Err() != nil {
			return
		}
		p.Step(ctx)
	}
}

func (h *Host) payerHalves() []*Station {
	h.mu.Lock()
	defer h.mu.Unlock()
	var pays []*Station
	for _, n := range h.ns {
		if n.pays != nil {
			pays = append(pays, n.pays)
		}
	}
	return pays
}

// CollectWallets is Station.CollectWallet for every channel, all within
// wait: the last thing a stopping daemon asks of its host.
func (h *Host) CollectWallets(wait time.Duration) {
	collectWallets(append(h.payerHalves(), h.sv.Stations()...), wait)
}

// CollectWallets is Station.CollectWallet for every channel of the server,
// all within wait.
func (sv *Server) CollectWallets(wait time.Duration) { collectWallets(sv.Stations(), wait) }

func collectWallets(sts []*Station, wait time.Duration) {
	end := time.Now().Add(wait)
	for _, st := range sts {
		st.CollectWallet(time.Until(end))
	}
}

// StepNeighbor runs one net-settle neighbor's sovereign step, or a prepaid
// link's (stepPrepaid). A customer that prepays has none (nil); a link not
// yet paired, or refused by the neighbor, is ErrNotYet.
func (h *Host) StepNeighbor(ctx context.Context, name string) error {
	h.mu.Lock()
	n := h.byName[name]
	if n == nil {
		h.mu.Unlock()
		return fmt.Errorf("%w: no neighbor %s", ErrConfig, name)
	}
	if n.Prepay {
		h.mu.Unlock()
		return h.stepPrepaid(ctx, n)
	}
	if n.Discipline() != contract.DisciplineNetSettle {
		n.err = nil
		h.mu.Unlock()
		return nil
	}
	h.mu.Unlock()
	// One net step per neighbor at a time: two would step one link at once.
	n.stepMu.Lock()
	defer n.stepMu.Unlock()
	h.mu.Lock()
	sv, err := h.pair(n)
	pays := n.pays
	refused := n.refused
	h.mu.Unlock()
	if errors.Is(err, ErrNotYet) && pays != nil {
		pays.mu.Lock()
		if why := joinWhy(pays.linkTroubleLocked(), refused); why != "" {
			err = fmt.Errorf("%w; %s", err, why)
		}
		pays.mu.Unlock()
	}
	switch {
	case err == nil:
		err = sv.Step(ctx)
	case errors.Is(err, ErrNotYet) && pays != nil:
		pays.noticeUnpaired() // a close asked for before the pairing
	}
	h.mu.Lock()
	h.recoverClose(n)
	h.mu.Unlock()
	if h.midStep != nil {
		h.midStep(name)
	}
	h.mu.Lock()
	n.err = err
	h.mu.Unlock()
	return err
}

// CloseNeighbor closes a net-settle neighbor's link: this station names the
// final period of the close, puts it on file and tells the neighbor
// (Sovereign.AskClose). It pays nothing and asks no wallet, so ctx, which
// may be a request's, bounds only the wait for the locks: the host's own
// steps settle the net position through that period from the two halves'
// reconciled summaries, and then close both halves. It runs under the neighbor's step lock,
// so a close never overlaps a host step or that neighbor's net step: a commitment in
// flight (a period sent and not yet proven) stays on the ledger and
// settles in later steps, and the close only fixes which period is final.
// A customer that prepays this station closes its channel itself
// (ErrConfig). On a prepaid link each half is asked to close on its own, as
// at the contract's expiry (stepLink). A link not yet
// paired (the neighbor has not proposed its half) is closed by its payer
// half alone: the neighbor is sent the close notice at once, and the link
// closes once it is paired and settled; ErrNotYet when there is no payer
// half or the neighbor has not accepted it.
func (h *Host) CloseNeighbor(ctx context.Context, name, reason string) error {
	if reason == "" {
		reason = "operator"
	}
	h.mu.Lock()
	n := h.byName[name]
	if n == nil {
		h.mu.Unlock()
		return fmt.Errorf("%w: no neighbor %s", ErrConfig, name)
	}
	if n.Prepay {
		h.mu.Unlock()
		return h.closePrepaid(n, reason)
	}
	if n.Discipline() != contract.DisciplineNetSettle {
		h.mu.Unlock()
		return fmt.Errorf("%w: neighbor %s prepays: its payer closes the channel", ErrConfig, name)
	}
	h.mu.Unlock()
	// The whole host's step lock first, as Step takes it, then the
	// neighbor's: the close overlaps neither a host step (the payer half's
	// own step) nor a net step of this neighbor.
	// Both waits end with ctx: a step that holds a lock does not make the
	// close outlive its caller's limit.
	if err := lockCtx(ctx, &h.stepMu); err != nil {
		return err
	}
	defer h.stepMu.Unlock()
	if err := lockCtx(ctx, &n.stepMu); err != nil {
		return err
	}
	defer n.stepMu.Unlock()
	h.mu.Lock()
	sv, err := h.pair(n)
	pays := n.pays
	h.mu.Unlock()
	if errors.Is(err, ErrNotYet) && pays != nil {
		return pays.closeUnpaired(reason)
	}
	if err != nil {
		return err
	}
	if sv.Pays.Info().Closed {
		return fmt.Errorf("%w: neighbor %s: channel %s is already closed", ErrNotYet, name, sv.Pays.Channel())
	}
	err = sv.AskClose(reason)
	h.mu.Lock()
	h.recoverClose(n)
	n.err = err
	h.mu.Unlock()
	return err
}

// lockCtx locks mu, or returns ctx's error if ctx ends first.
func lockCtx(ctx context.Context, mu *sync.Mutex) error {
	t := time.NewTicker(5 * time.Millisecond)
	defer t.Stop()
	for !mu.TryLock() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
	return nil
}

// LedgerFinal reports whether every period on a net-settle payer half's
// ledger is final (its channel needs no more net steps).
func LedgerFinal(s *Station) bool { return ledgerFinal(s) }

// ledgerFinal reports whether every period on a payer half's net ledger is
// final.
func ledgerFinal(s *Station) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return netOpenIn(&s.snap) == 0
}

// netOpenIn is how many periods of a payer half's net ledger are not final,
// those a closed link still waits to record with a peer that was away
// (closeGone) included.
func netOpenIn(sn *snapshot) int {
	n := len(sn.Net)
	if cl := sn.NetClose; cl != nil && cl.Gone {
		last := uint64(0)
		if sn.NetBase != nil {
			last = sn.NetBase.Period
		}
		for p := range sn.Net {
			last = max(last, p)
		}
		if cl.Period > last {
			n += int(cl.Period - last) //nolint:gosec // periods of one contract
		}
	}
	return n
}

// Step is one period step of the whole station: every channel's step, then
// each net-settle neighbor's sovereign step. One neighbor's error does not
// stop the others: the errors are joined, each named by its neighbor, and
// a link not yet paired is left out. A context that has ended starts
// nothing more: the step returns its error.
func (h *Host) Step(ctx context.Context) error {
	h.stepMu.Lock()
	defer h.stepMu.Unlock()
	if p, ok := h.sv.cfg.Chain.(Passer); ok {
		p.Pass()
	}
	h.StepChannels(ctx)
	var errs []error
	for _, name := range h.names() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := h.StepNeighbor(ctx, name); err != nil && !errors.Is(err, ErrNotYet) {
			errs = append(errs, fmt.Errorf("neighbor %s: %w", name, err))
		}
	}
	return errors.Join(errs...)
}

func (h *Host) names() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]string, 0, len(h.ns))
	for _, n := range h.ns {
		out = append(out, n.Name)
	}
	return out
}

// Run is the station's daemon loop: Step every interval until ctx ends.
// onErr, when set, sees each step's joined error.
func (h *Host) Run(ctx context.Context, every time.Duration, onErr func(error)) error {
	if every <= 0 {
		return fmt.Errorf("%w: step interval %s", ErrConfig, every)
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for ctx.Err() == nil { // the select may take a tick after the end
		if err := h.Step(ctx); err != nil && onErr != nil && ctx.Err() == nil {
			onErr(err)
		}
		select {
		case <-ctx.Done():
		case <-t.C:
		}
	}
	return ctx.Err()
}

// Link returns a net-settle neighbor's sovereign link once paired.
func (h *Host) Link(name string) (Sovereign, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := h.byName[name]
	if n == nil || n.Discipline() != contract.DisciplineNetSettle {
		return Sovereign{}, false
	}
	sv, err := h.pair(n)
	return sv, err == nil
}

// NeighborView is a neighbor as the host sees it.
type NeighborView struct {
	Name       string
	Key        string
	Relation   string
	Discipline string
	Pays       string   // channel id of this station's payer half ("" for none)
	Paid       []string // ids of the open channels the neighbor pays this station on
	LastErr    string
	// Closed: this station's payer half has closed. NetOwed and NetOwing
	// are what its ledger holds unpaid (Info), closed or not.
	Closed   bool
	NetOwed  NetUnpaid
	NetOwing NetUnpaid
	NetOpen  NetUnpaid
	// NoMeter maps every open channel with the neighbor to why its
	// configured meter cannot serve it ("" when it can).
	NoMeter map[string]string
	// MeterSilent maps the same channels to Info.MeterSilentCause.
	MeterSilent map[string]string
	// OpenHeld is why this station's payer half opens no further leg ("" when
	// it may).
	OpenHeld string
}

// Neighbors lists the neighbors by name.
func (h *Host) Neighbors() []NeighborView {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]NeighborView, 0, len(h.ns))
	sts := h.sv.Stations()
	for _, n := range h.ns {
		v := NeighborView{Name: n.Name, Key: n.key, Relation: n.Relation, Discipline: n.Discipline(), NoMeter: map[string]string{}, MeterSilent: map[string]string{}}
		if n.pays != nil {
			in := n.pays.Info()
			v.Pays, v.Closed, v.NetOwed, v.NetOwing, v.NetOpen = in.Channel, in.Closed, in.NetOwed, in.NetOwing, in.NetOpen
			if !in.Closed {
				v.NoMeter[in.Channel], v.MeterSilent[in.Channel] = in.NoMeter, in.MeterSilentCause
				v.OpenHeld = in.OpenHeld
			}
		}
		for _, st := range sts {
			if st.Contract().Parties.Payer.IdentityKey != n.key {
				continue
			}
			if in := st.Info(); !in.Closed {
				v.Paid = append(v.Paid, in.Channel)
				v.NoMeter[in.Channel], v.MeterSilent[in.Channel] = in.NoMeter, in.MeterSilentCause
			}
		}
		if n.err != nil {
			v.LastErr = n.err.Error()
		}
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Close closes the host's server. The payer halves' links are the
// caller's to close.
func (h *Host) Close() { h.sv.Close() }

// NetState is what StateNet reads from a station's state file.
type NetState struct {
	Role    contract.Role
	Channel string // the channel id
	Payee   string // the contract's payee identity key
	Open    int    // periods on the net ledger not final yet
	Closed  bool
	NetPaid string // a payer half's paired paid half ("" for none)
	// CreditDue: a payer's closed channel whose payee has yet to return
	// credit (Info.CreditDueSat).
	CreditDue uint64
	// DepositsOut is how many legs of a payer may still hold their deposit
	// (Station.DepositsOut).
	DepositsOut int
	// Discipline is the channel's.
	Discipline string
	// Unstarted: a payer's contract that was refused or died, with no
	// deposit out: nothing more comes of it.
	Unstarted bool
}

// ErrChannelClosed refuses a new contract with the state file of a
// closed channel: that file only resumes the closed channel.
var ErrChannelClosed = errors.New("station: channel closed")

// RefuseClosedState refuses a state file whose channel is closed, for a
// payer given a contract to propose: resuming it would only see the
// closed channel and exit, the new contract unused. One with credit still to
// come back, or a deposit, is not refused: it is resumed for that alone. Other read errors
// are returned as they are (Restore reports them in full).
func RefuseClosedState(path string) error {
	ns, err := StateNet(path)
	if err != nil {
		return err
	}
	if ns.Closed && ns.CreditDue == 0 && ns.DepositsOut == 0 {
		return fmt.Errorf("%w: state file %s holds channel %s, which is closed, and a closed channel takes no new contract; give a new -state path to open a channel on the contract, or drop -contract to resume the closed one", ErrChannelClosed, path, ns.Channel)
	}
	return nil
}

// StateNet reads a station's state file without restoring it (a daemon
// checks that no payer half to a neighbor is left behind with a period
// still open, or with its paid half still open).
func StateNet(path string) (NetState, error) {
	sf, err := readState(path)
	if err != nil {
		return NetState{}, err
	}
	c, err := contract.Decode(sf.Contract)
	if err != nil {
		return NetState{}, fmt.Errorf("%w: %v", ErrState, err)
	}
	ch, err := c.Channel()
	if err != nil {
		return NetState{}, fmt.Errorf("%w: %v", ErrState, err)
	}
	due, deposits := uint64(0), 0
	if contract.Role(sf.Role) == contract.RolePayer {
		due, deposits = creditDue(&sf.Snap), depositsOut(&sf.Snap)
	}
	return NetState{Discipline: c.Arrangement.Discipline, CreditDue: due, DepositsOut: deposits, Unstarted: deposits == 0 && !sf.Snap.Closed && (sf.Snap.Status == StatusRejected || sf.Snap.Status == StatusDead), Role: contract.Role(sf.Role), Channel: ch.String(), Payee: c.Parties.Payee.IdentityKey,
		Open: netOpenIn(&sf.Snap), Closed: sf.Snap.Closed, NetPaid: sf.Snap.NetPaid}, nil
}
