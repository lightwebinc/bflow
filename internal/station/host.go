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

// A Host is a station with many channels, one neighbor each (providers
// design build item 1): one payee Server holds every channel a neighbor
// pays this station on, the station's own payer halves pay its neighbors,
// and the host's step runs, per neighbor, the sovereign net settlement step
// of each net-settle link. Each channel keeps its own lock, state file,
// gate and ledger; a neighbor's failure, refusal or lapse touches only that
// neighbor's channels (the feed is by payer, and each neighbor pays with
// its own key).
//
// The relation sets a channel's terms, not its format (providers design
// P7): net-settle by default, rates by relation (the schedule a neighbor's
// contracts must pin), prepay for a customer with no standing.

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
	// Standing: a customer with standing net-settles; one without prepays
	// (P7). Providers and peers always net-settle.
	Standing bool
	// ScheduleRef, when set, is the rate schedule every contract the
	// neighbor proposes to this station must pin, segments included (rates
	// by relation). "" leaves the choice to Policy.AcceptContract.
	ScheduleRef string
}

// Discipline is the neighbor's channel discipline under P7.
func (n Neighbor) Discipline() string {
	if n.Relation == RelationCustomer && !n.Standing {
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
	pays *Station // this station pays the neighbor (net-settle only)
	paid string   // channel id of the paired paid half (net-settle)
	// retired: earlier links of this neighbor whose ledger still has a
	// period not final (sent, awaiting a proof); stepped until it is.
	retired []Sovereign
	// stepMu serializes this neighbor's net steps (StepNeighbor).
	stepMu sync.Mutex
	err    error // the last step's error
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
	// midStep, when set, runs inside StepNeighbor between taking the
	// retired links and putting them back (tests).
	midStep func(name string)
}

// Host refusal reasons (CONTRACT_REJECT reasons of the host's admission).
const (
	RefuseNotNeighbor     = "not_a_neighbor"
	RefuseDiscipline      = "discipline_not_for_relation"
	RefuseRate            = "rate_not_for_relation"
	RefuseNeighborHasOpen = "neighbor_has_open_net_channel"
	RefuseTermsNotMirror  = "terms_not_mirror_of_payer_half"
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
		if why := h.admit(c); why != "" {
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
	if c.NetSettle() && len(h.openNet(n.key)) > 0 {
		return RefuseNeighborHasOpen
	}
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

// Server is the host's payee server (Listen, Addr, Close, the feed's board).
func (h *Host) Server() *Server { return h.sv }

// Attach sets the payer half this station pays a net-settle neighbor on: a
// payer station (NewPayer or Restore) whose contract is net-settle and
// names that neighbor as payee. A prepay neighbor is a customer with no
// standing, which this station never pays. A neighbor's payer half is
// replaced only once the one attached has closed.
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
	case n.Discipline() != contract.DisciplineNetSettle:
		return fmt.Errorf("%w: neighbor %s prepays this station; this station does not pay it", ErrConfig, name)
	case !pays.Contract().NetSettle():
		return fmt.Errorf("%w: neighbor %s: the payer half is not net-settle", ErrConfig, name)
	case keys.PubKeyHex(pays.self) != h.self:
		return fmt.Errorf("%w: neighbor %s: the payer half is another station's", ErrConfig, name)
	case keys.PubKeyHex(pays.peer) != n.key:
		return fmt.Errorf("%w: neighbor %s: the payer half pays another key", ErrConfig, name)
	case n.pays != nil && n.pays != pays && !n.pays.Info().Closed:
		return fmt.Errorf("%w: neighbor %s: an open payer half is attached", ErrConfig, name)
	}
	if n.pays != pays {
		if old := h.sv.Station(n.paid); n.pays != nil && old != nil && !ledgerFinal(n.pays) {
			n.retired = append(n.retired, Sovereign{Pays: n.pays, Paid: old})
		}
		n.paid = ""
	}
	n.pays = pays
	return nil
}

// pair returns the neighbor's sovereign link, or ErrNotYet while the
// neighbor has not opened its half. A paid half once paired stays paired
// while it is open, and after it closes while the neighbor has opened no
// other net channel (the close completes on it); once the neighbor opens a
// new one, the payer half pairs with that.
func (h *Host) pair(n *hostNeighbor) (Sovereign, error) {
	if n.pays == nil {
		return Sovereign{}, fmt.Errorf("%w: no payer half attached", ErrNotYet)
	}
	var paid *Station
	if n.paid != "" {
		paid = h.sv.Station(n.paid)
	}
	if paid != nil && paid.Info().Closed && len(h.openNet(n.key)) > 0 {
		paid = nil // closed alone: the neighbor's new channel takes its place
	}
	if paid == nil {
		open := h.openNet(n.key)
		switch len(open) {
		case 0:
			return Sovereign{}, fmt.Errorf("%w: the neighbor has no open net channel to this station", ErrNotYet)
		case 1:
			paid = open[0]
		default:
			return Sovereign{}, fmt.Errorf("%w: the neighbor has %d open net channels to this station", ErrConfig, len(open))
		}
	}
	sv := Sovereign{Pays: n.pays, Paid: paid}
	if err := sv.Check(); err != nil {
		return Sovereign{}, err
	}
	n.paid = paid.Channel().String()
	return sv, nil
}

// StepChannels runs the server's step (every channel a neighbor pays this
// station on) and every attached payer half's step.
func (h *Host) StepChannels(ctx context.Context) {
	h.sv.Step(ctx)
	h.mu.Lock()
	var pays []*Station
	for _, n := range h.ns {
		if n.pays != nil {
			pays = append(pays, n.pays)
		}
	}
	h.mu.Unlock()
	for _, p := range pays {
		p.Step(ctx)
	}
}

// StepNeighbor runs one net-settle neighbor's sovereign step. A prepay
// neighbor has none (nil); a link not yet paired is ErrNotYet.
func (h *Host) StepNeighbor(ctx context.Context, name string) error {
	h.mu.Lock()
	n := h.byName[name]
	if n == nil {
		h.mu.Unlock()
		return fmt.Errorf("%w: no neighbor %s", ErrConfig, name)
	}
	if n.Discipline() != contract.DisciplineNetSettle {
		n.err = nil
		h.mu.Unlock()
		return nil
	}
	h.mu.Unlock()
	// One net step per neighbor at a time: two would step one link (a
	// retired one too) at once and race on the retired list.
	n.stepMu.Lock()
	defer n.stepMu.Unlock()
	h.mu.Lock()
	sv, err := h.pair(n)
	retired := append([]Sovereign(nil), n.retired...)
	h.mu.Unlock()
	if err == nil {
		err = sv.Step(ctx)
	}
	if h.midStep != nil {
		h.midStep(name)
	}
	var keep []Sovereign
	for _, old := range retired {
		if rerr := old.Step(ctx); rerr != nil && err == nil {
			err = fmt.Errorf("retired link %s: %w", old.Pays.Channel(), rerr)
		}
		if !ledgerFinal(old.Pays) {
			keep = append(keep, old)
		}
	}
	h.mu.Lock()
	n.err = err
	// Only Attach and Retire add to the list while this step holds it, and
	// only at its end: what they added meanwhile is kept.
	n.retired = append(keep, n.retired[len(retired):]...)
	h.mu.Unlock()
	return err
}

// Retire hands the host an earlier payer half to a net-settle neighbor
// whose ledger may still have a period not final (sent, or awaiting the
// neighbor's proof): the host pairs it with the paid half it mirrors and
// steps that link until its ledger is final. Only a closed half is
// retired (a closed half stays closed), so a retired link is dropped once
// it is closed and its ledger is final. A daemon that rotates a
// neighbor's payer half to a new channel retires the old one here at every
// start (bflow-station's pays.retired). A final ledger is not kept.
func (h *Host) Retire(name string, pays *Station) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := h.byName[name]
	switch {
	case n == nil:
		return fmt.Errorf("%w: no neighbor %s", ErrConfig, name)
	case pays == nil:
		return fmt.Errorf("%w: neighbor %s: no payer half", ErrConfig, name)
	case pays.role != contract.RolePayer:
		return fmt.Errorf("%w: neighbor %s: not a payer half", ErrConfig, name)
	case !pays.Contract().NetSettle():
		return fmt.Errorf("%w: neighbor %s: not a net-settle half", ErrConfig, name)
	case keys.PubKeyHex(pays.self) != h.self:
		return fmt.Errorf("%w: neighbor %s: the half is another station's", ErrConfig, name)
	case keys.PubKeyHex(pays.peer) != n.key:
		return fmt.Errorf("%w: neighbor %s: the half pays another key", ErrConfig, name)
	case pays == n.pays:
		return fmt.Errorf("%w: neighbor %s: the half is the attached one", ErrConfig, name)
	case !pays.Info().Closed:
		// An open half is never retired: it would go on signing and paying
		// beside the attached one. Close the link first.
		return fmt.Errorf("%w: neighbor %s: the half %s is open; only a closed half is retired", ErrConfig, name, pays.Channel())
	}
	for _, r := range n.retired {
		if r.Pays == pays {
			return nil
		}
	}
	if ledgerFinal(pays) {
		return nil
	}
	// The paid half it mirrors: this neighbor's, not the one paired with
	// the attached payer half, not one another retired link holds.
	used := map[*Station]bool{}
	if n.paid != "" {
		if st := h.sv.Station(n.paid); st != nil {
			used[st] = true
		}
	}
	for _, r := range n.retired {
		used[r.Paid] = true
	}
	var match []*Station
	for _, st := range h.sv.Stations() {
		if !used[st] && st.Contract().Parties.Payer.IdentityKey == n.key && (Sovereign{Pays: pays, Paid: st}).Check() == nil {
			match = append(match, st)
		}
	}
	if len(match) != 1 {
		return fmt.Errorf("%w: neighbor %s: %d paid halves mirror the retired half %s", ErrConfig, name, len(match), pays.Channel())
	}
	n.retired = append(n.retired, Sovereign{Pays: pays, Paid: match[0]})
	return nil
}

// LedgerFinal reports whether every period on a net-settle payer half's
// ledger is final (a retired half needs no more steps).
func LedgerFinal(s *Station) bool { return ledgerFinal(s) }

// ledgerFinal reports whether every period on a payer half's net ledger is
// final.
func ledgerFinal(s *Station) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.snap.Net) == 0
}

// Step is one period step of the whole station: every channel's step, then
// each net-settle neighbor's sovereign step. One neighbor's error does not
// stop the others: the errors are joined, each named by its neighbor, and
// a link not yet paired is left out.
func (h *Host) Step(ctx context.Context) error {
	h.stepMu.Lock()
	defer h.stepMu.Unlock()
	h.StepChannels(ctx)
	var errs []error
	for _, name := range h.names() {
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
	for {
		if err := h.Step(ctx); err != nil && onErr != nil {
			onErr(err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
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
	Pays       string        // channel id of this station's payer half ("" for none)
	Paid       []string      // ids of the open channels the neighbor pays this station on
	Retired    []RetiredView // earlier links still stepped until their ledgers are final
	LastErr    string
}

// RetiredView is a retired link and its periods not yet final.
type RetiredView struct {
	Pays, Paid string            // channel ids
	Open       map[uint64]string // period -> state (sent, await, ...)
}

// Neighbors lists the neighbors by name.
func (h *Host) Neighbors() []NeighborView {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]NeighborView, 0, len(h.ns))
	sts := h.sv.Stations()
	for _, n := range h.ns {
		v := NeighborView{Name: n.Name, Key: n.key, Relation: n.Relation, Discipline: n.Discipline()}
		if n.pays != nil {
			v.Pays = n.pays.Channel().String()
		}
		for _, st := range sts {
			if st.Contract().Parties.Payer.IdentityKey == n.key && !st.Info().Closed {
				v.Paid = append(v.Paid, st.Channel().String())
			}
		}
		for _, r := range n.retired {
			rv := RetiredView{Pays: r.Pays.Channel().String(), Paid: r.Paid.Channel().String(), Open: map[uint64]string{}}
			r.Pays.mu.Lock()
			for p, rec := range r.Pays.snap.Net {
				rv.Open[p] = rec.State
			}
			r.Pays.mu.Unlock()
			v.Retired = append(v.Retired, rv)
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

// StateNet reads a station's state file without restoring it: its role,
// its contract's payee identity key, and how many periods on its net
// ledger are not final yet (a daemon checks that no payer half to a
// neighbor is left behind with a period still open).
func StateNet(path string) (role contract.Role, payee string, open int, err error) {
	sf, err := readState(path)
	if err != nil {
		return "", "", 0, err
	}
	c, err := contract.Decode(sf.Contract)
	if err != nil {
		return "", "", 0, fmt.Errorf("%w: %v", ErrState, err)
	}
	return contract.Role(sf.Role), c.Parties.Payee.IdentityKey, len(sf.Snap.Net), nil
}
