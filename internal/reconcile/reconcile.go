// Package reconcile is bflow's two-sided reconciliation (docs/protocol.md
// "Metering").
//
// Each period both parties send a METER_SUMMARY from their own meter. The
// reconciler runs on cumulatives, per leaf key and per unit field:
//
//	settled_cum(n)   = max(settled_cum(n-1), min(payer_cum(n), payee_cum(n)))
//	settled_delta(n) = settled_cum(n) - settled_cum(n-1)
//
// The conservative LOWER value settles, never the average: a party that
// inflates its meter only reduces what it can claim or increases what it
// pays. Taking the lower of two cumulatives (not of two deltas) keeps
// "a lost report self-heals on the next surviving reading": the next
// cumulative includes the gap and the lower cumulative settles it.
//
// A key or field one side does not report, or reports as a peer fault (a
// leaf that does not parse under the pinned schema, a subject outside the
// contract, a duplicate key), counts as that side's settled_cum(n-1): it
// neither settles new volume nor falls, and one bad leaf never makes the
// summary unbuildable. Only keys both sides report reconcile; one-sided
// volume reaches settlement only through an aggregate key both produce
// (usage-v1 class "all"), and the derived "unattributed" leaf carries the
// part no class claims.
//
// Attribution (usage-v1 egress), per (consumer_id, edge_id) and per unit
// field: sum over classes of settled(class) + unattributed <= settled(all).
// Settled cumulatives never fall, so volume already moved into unattributed
// can never move back into a class: a class's settled increase is capped at
// the aggregate's headroom, settled(all) - (sum of settled classes(n-1) +
// unattributed(n-1)), allotted to the period's class keys in key order (a
// simplification; a proportional split is a rating extension point). Late class
// detail therefore never bills bytes twice.
//
// When the two sides' per-direction primary cumulative deltas, or their
// cumulative deltas in any priced dimension of the active schedule
// (egress.bytes.<class>, egress.packets, egress.txs, egress.batches, ...),
// differ by more than reconciliation_tolerance_bp of the larger, the period
// is flagged and the lower value still settles. A key one side omits counts
// zero on that side, so omitting or zeroing a priced class or field is
// flagged like any other divergence. Consecutive flagged periods reaching a local
// threshold (default 3, a policy parameter) raise a Dispute
// carrying both signed summaries, both parties' own usage roots and Merkle
// disclosure proofs of the most divergent leaves from each party's own
// tree. The dispute workflow beyond the record is an extension point.
package reconcile

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/bits"
	"sort"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/summary"
)

// Policy parameters (not frozen, not commercial terms).
const (
	DefaultDisputeThreshold = 3
	DefaultMaxDisputeProofs = 8
	// MaxStateKeys bounds the settled keys a channel carries.
	MaxStateKeys = leaf.MaxTreeLeaves
	// MaxSignedBytes bounds a signed envelope carried as evidence (the lane
	// frame bound).
	MaxSignedBytes = 1 << 20
)

// Parties.
const (
	Payer = "payer"
	Payee = "payee"
)

// Errors a caller may test for with errors.Is.
var (
	ErrOrder    = errors.New("reconcile: periods reconcile in order")
	ErrSchedule = errors.New("reconcile: rate schedule not held")
	ErrContract = errors.New("reconcile: contract change refused")
)

// Config configures a Reconciler.
type Config struct {
	Contract *contract.Contract
	// Schedules holds every rate schedule the contract pins, by reference.
	// The reconciler rates the last summary of a segment to carry it into
	// the next segment's segment_base.
	Schedules map[string]*summary.Schedule
	// DisputeThreshold is the consecutive flagged periods that raise a
	// dispute (DefaultDisputeThreshold).
	DisputeThreshold int
	// MaxDisputeProofs bounds the leaves proved per party in a dispute
	// (DefaultMaxDisputeProofs).
	MaxDisputeProofs int
}

// Side is what one party sent for a period.
type Side struct {
	// Summary is its METER_SUMMARY body; nil when nothing arrived.
	Summary *summary.MeterSummary
	// Signed is the signed lane envelope that carried it, canonical JSON,
	// kept only as dispute evidence (the lane verifies the signature). May
	// be nil. It must carry the summary under its top-level member "body"
	// (the lane envelope, as claim's sign API: {type, channel_id,
	// body}), byte-identical to Summary.Encode(); an envelope that does not
	// is dropped and recorded as a whole-summary fault, so evidence always
	// binds the summary the reconciler used. A summary that came in pages
	// is a JSON array of the pages' envelopes, in page order, whose bodies
	// join (summary.JoinPages) to Summary.
	Signed json.RawMessage
}

// Fault is a peer fault: one leaf (Index >= 0) or a whole summary (Index
// -1) treated as absent from that party.
type Fault struct {
	Index  int    `json:"index"`
	Party  string `json:"party"`
	Reason string `json:"reason"`
}

// Flag is a direction whose two primary cumulative deltas (Dim "") or
// priced dimension Dim whose two cumulative deltas diverged beyond
// tolerance this period.
type Flag struct {
	Dim          string `json:"dim,omitempty"`
	DivergenceBp uint64 `json:"divergence_bp"`
	Direction    string `json:"direction"`
	PayeeDelta   uint64 `json:"payee_delta"`
	PayerDelta   uint64 `json:"payer_delta"`
}

// Result is one reconciled period.
type Result struct {
	Period uint64
	// Summary is the reconciled usage summary; Encoded its canonical bytes
	// and Hash usage_summary_hash. Both parties compute the same bytes.
	Summary   *summary.Summary
	Encoded   []byte
	Hash      [32]byte
	UsageRoot [32]byte
	// Trees are the reconciled trees per metered direction.
	Trees   map[string]*leaf.Tree
	Flags   []Flag
	Faults  []Fault
	Dispute *Dispute
}

// Prove builds the disclosure proof of the reconciled leaf with key in dir.
func (r *Result) Prove(dir string, key []byte) (*leaf.Proof, error) {
	t, ok := r.Trees[dir]
	if !ok {
		return nil, fmt.Errorf("reconcile: direction %q not metered", dir)
	}
	i, ok := t.Find(key)
	if !ok {
		return nil, fmt.Errorf("reconcile: no %s leaf with that key", dir)
	}
	others, err := r.Summary.OtherRoots(dir)
	if err != nil {
		return nil, err
	}
	return t.Prove(i, others)
}

type settled struct {
	leaf leaf.Leaf // the last reconciled leaf of the key (its cumulatives are the settled ones)
	cums []uint64
}

// Reconciler holds a channel's settled cumulatives. It is not safe for
// concurrent use. State is in memory; persisting it is an operations seam.
type Reconciler struct {
	cfg      Config
	c        *contract.Contract
	subjects map[string]bool
	metered  []string
	state    map[string]*settled
	last     uint64
	prev     *summary.Summary
	segIndex int
	base     summary.SegmentBase
	streak   []uint64
	// own holds the payer's last reported leaf of each key: a second base
	// for the payer's delta on that key (payerBase).
	own map[string]leaf.Leaf
}

// New returns a Reconciler at period 0.
func New(cfg Config) (*Reconciler, error) {
	if cfg.Contract == nil {
		return nil, errors.New("reconcile: nil contract")
	}
	if err := cfg.Contract.Validate(); err != nil {
		return nil, err
	}
	for ref, s := range cfg.Schedules {
		got, err := s.Ref()
		if err != nil {
			return nil, err
		}
		if got != ref {
			return nil, fmt.Errorf("%w: schedule held under %s hashes to %s", ErrSchedule, ref, got)
		}
		if err := s.CheckContract(cfg.Contract); err != nil {
			return nil, err
		}
	}
	if cfg.DisputeThreshold <= 0 {
		cfg.DisputeThreshold = DefaultDisputeThreshold
	}
	if cfg.MaxDisputeProofs <= 0 {
		cfg.MaxDisputeProofs = DefaultMaxDisputeProofs
	}
	r := &Reconciler{
		cfg:   cfg,
		state: map[string]*settled{},
		base:  summary.SegmentBase{Units: map[string]uint64{}},
	}
	r.setContract(cfg.Contract)
	return r, nil
}

func (r *Reconciler) setContract(c *contract.Contract) {
	r.c = c
	r.subjects = map[string]bool{}
	for _, s := range c.Arrangement.Subjects {
		r.subjects[s] = true
	}
	r.metered = append([]string(nil), c.Arrangement.MeteredDirections...)
	sort.Strings(r.metered)
}

// Last is the last reconciled period (0 before the first).
func (r *Reconciler) Last() uint64 { return r.last }

// Latest is the last reconciled summary (nil before the first).
func (r *Reconciler) Latest() *summary.Summary { return r.prev }

// UpdateContract adopts a contract with one segment appended,
// checked by contract.CheckSegmentAppend against the end of the last
// reconciled period.
func (r *Reconciler) UpdateContract(next *contract.Contract) error {
	through := r.c.Start()
	if r.last > 0 {
		_, end, err := summary.PeriodBounds(r.c, r.last)
		if err != nil {
			return err
		}
		through = end
	}
	if err := contract.CheckSegmentAppend(r.c, next, through); err != nil {
		return fmt.Errorf("%w: %v", ErrContract, err)
	}
	r.setContract(next)
	return nil
}

// parsed is one party's valid leaves for the period.
type parsed struct {
	party      string
	leaves     map[string]leaf.Leaf // by key
	consistent bool                 // its declared roots match its leaves
	trees      map[string]*leaf.Tree
	usageRoot  [32]byte
	declared   map[string][32]byte
	signed     json.RawMessage // the envelope, only when it binds the summary
}

// bindSigned returns the envelope when its top-level "body" is
// byte-identical to the summary's canonical bytes, else nil and the reason.
func bindSigned(env json.RawMessage, m *summary.MeterSummary) (json.RawMessage, string) {
	if len(env) == 0 {
		return nil, ""
	}
	if m == nil {
		return nil, "signed envelope without a summary"
	}
	if env[0] == '[' {
		return bindPages(env, m)
	}
	if len(env) > MaxSignedBytes {
		return nil, fmt.Sprintf("signed envelope of %d bytes", len(env))
	}
	body, why := signedBody(env)
	if why != "" {
		return nil, why
	}
	want, err := m.Encode()
	if err != nil || !bytes.Equal(body, want) {
		return nil, "signed envelope body is not the summary reconciled"
	}
	return append(json.RawMessage(nil), env...), ""
}

// signedBody is the canonical bytes of an envelope's top-level "body".
func signedBody(env json.RawMessage) ([]byte, string) {
	v, err := canon.Parse(env, signedLimits)
	if err != nil {
		return nil, "signed envelope: " + err.Error()
	}
	body, ok := v.Get("body")
	if !ok {
		return nil, "signed envelope carries no body"
	}
	return canon.Encode(body), ""
}

// bindPages returns env, a JSON array of page envelopes, when their bodies
// join (in order) to the summary reconciled, else nil and the reason.
func bindPages(env json.RawMessage, m *summary.MeterSummary) (json.RawMessage, string) {
	if len(env) > summary.MaxPages*(MaxSignedBytes+1)+2 {
		return nil, fmt.Sprintf("signed pages of %d bytes", len(env))
	}
	var envs []json.RawMessage
	if err := json.Unmarshal(env, &envs); err != nil || len(envs) < 2 || len(envs) > summary.MaxPages {
		return nil, "signed pages: not an array of 2 to 64 envelopes"
	}
	pages := make([]*summary.MeterSummary, 0, len(envs))
	for i, e := range envs {
		if len(e) > MaxSignedBytes {
			return nil, fmt.Sprintf("signed page %d of %d bytes", i+1, len(e))
		}
		body, why := signedBody(e)
		if why != "" {
			return nil, fmt.Sprintf("page %d: %s", i+1, why)
		}
		p, err := summary.DecodeMeterSummary(body)
		if err != nil {
			return nil, fmt.Sprintf("page %d: %v", i+1, err)
		}
		pages = append(pages, p)
	}
	whole, err := summary.JoinPages(pages)
	if err != nil {
		return nil, "signed pages: " + err.Error()
	}
	got, err1 := whole.Encode()
	want, err2 := m.Encode()
	if err1 != nil || err2 != nil || !bytes.Equal(got, want) {
		return nil, "signed pages are not the summary reconciled"
	}
	return append(json.RawMessage(nil), env...), ""
}

func (r *Reconciler) parseSide(party string, s Side, n uint64, ps, pe string) (*parsed, []Fault) {
	p := &parsed{party: party, leaves: map[string]leaf.Leaf{}}
	m := s.Summary
	var faults []Fault
	signed, why := bindSigned(s.Signed, m)
	if why != "" {
		faults = append(faults, Fault{Index: -1, Party: party, Reason: why})
	}
	p.signed = signed
	if m == nil {
		return p, append(faults, Fault{Index: -1, Party: party, Reason: "no summary"})
	}
	whole := func(reason string) (*parsed, []Fault) {
		return p, append(faults, Fault{Index: -1, Party: party, Reason: reason})
	}
	if err := m.Validate(); err != nil {
		return whole(err.Error())
	}
	switch {
	case m.ChannelID != r.c.ChannelID:
		return whole("channel_id is not this channel's")
	case m.LeafSchema != r.c.Arrangement.LeafSchema:
		return whole("leaf_schema is not the pinned schema")
	case m.Seq != n:
		return whole(fmt.Sprintf("seq %d, reconciling period %d", m.Seq, n))
	case m.PeriodStart != ps || m.PeriodEnd != pe:
		return whole("period bounds are not the contract period")
	}
	leafFaults := len(faults)
	count := map[string]int{}
	index := map[string]int{}
	for i, raw := range m.Leaves {
		l, err := leaf.Decode(raw, r.c.Arrangement.LeafSchema)
		reason := ""
		switch {
		case err != nil:
			reason = err.Error()
		case !r.subjects[l.Subject()]:
			reason = "subject is not the contract's"
		case !contains(r.metered, l.Direction()):
			reason = "direction is not metered"
		case isUnattributed(l):
			reason = "class unattributed is derived, never sent"
		}
		if reason == "" {
			if s, e := l.Period(); s != "" && (s != ps || e != pe) {
				reason = "leaf period is not the summary period"
			}
		}
		if reason != "" {
			faults = append(faults, Fault{Index: i, Party: party, Reason: reason})
			continue
		}
		k := string(l.Key())
		count[k]++
		if count[k] == 1 {
			p.leaves[k], index[k] = l, i
		} else {
			faults = append(faults, Fault{Index: i, Party: party, Reason: "duplicate leaf key"})
		}
	}
	for k, c := range count {
		if c > 1 {
			faults = append(faults, Fault{Index: index[k], Party: party, Reason: "duplicate leaf key"})
			delete(p.leaves, k)
		}
	}
	// Its own trees, for dispute proofs against its own declared roots.
	declared, err := m.DirectionRoots()
	inconsistent := "declared roots do not match its valid leaves; no proofs from this party"
	if err == nil && len(faults) == leafFaults && len(declared) == len(r.metered) {
		p.trees = map[string]*leaf.Tree{}
		p.consistent = true
		pos := 0
		for _, d := range r.metered {
			t, err := leaf.Build(d, byDir(p.leaves, d))
			if err != nil || t.Root() != declared[d] || uint64(t.Count()) != m.Directions[d].LeafCount {
				p.consistent = false
				break
			}
			if why := checkDeclared(t, m.Directions[d], index, &pos); why != "" {
				p.consistent = false
				inconsistent = why
				break
			}
			p.trees[d] = t
		}
		if p.consistent {
			p.declared = declared
			p.usageRoot, _ = m.UsageRoot()
		}
	}
	if !p.consistent {
		p.trees = nil
		faults = append(faults, Fault{Index: -1, Party: party, Reason: inconsistent})
	}
	sort.SliceStable(faults, func(i, j int) bool { return faults[i].Index < faults[j].Index })
	return p, faults
}

// checkDeclared holds a direction's declared totals and the leaves' order
// to the tree its valid leaves build: units_delta and units_cumulative
// MUST be the sums of the leaves' primary unit, and the leaves MUST stand
// in tree order, direction after direction (pos is where this direction's
// first leaf belongs in the summary). It returns why not, or "".
func checkDeclared(t *leaf.Tree, d summary.MeterDirection, index map[string]int, pos *int) string {
	delta, cum, err := summary.PrimaryTotals(t.Leaves())
	switch {
	case err != nil:
		return "declared units overflow; no proofs from this party"
	case d.UnitsDelta != delta:
		return "declared units_delta is not the sum of its leaves; no proofs from this party"
	case d.UnitsCumulative != cum:
		return "declared units_cumulative is not the sum of its leaves; no proofs from this party"
	}
	for _, l := range t.Leaves() {
		if index[string(l.Key())] != *pos {
			return "leaves are not in tree order; no proofs from this party"
		}
		*pos++
	}
	return ""
}

func contains(xs []string, x string) bool {
	for _, y := range xs {
		if x == y {
			return true
		}
	}
	return false
}

func isUnattributed(l leaf.Leaf) bool {
	u, ok := l.(leaf.UsageV1)
	return ok && u.Class == leaf.ClassUnattributed
}

func byDir(m map[string]leaf.Leaf, dir string) []leaf.Leaf {
	var out []leaf.Leaf
	for _, l := range m {
		if l.Direction() == dir {
			out = append(out, l)
		}
	}
	return out
}

func sortedKeys[V any](m map[string]V) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

func (r *Reconciler) prevCums(stage map[string]*settled, k string, n int) []uint64 {
	if s, ok := stage[k]; ok {
		return s.cums
	}
	if s, ok := r.state[k]; ok {
		return s.cums
	}
	return make([]uint64, n)
}

// sideDelta is a party's per-direction cumulative delta: over the keys it
// reported, its primary cumulative less base(k) (a key it did not report
// contributes zero).
func sideDelta(p *parsed, dir string, base func(string) leaf.Leaf) uint64 {
	var total uint64
	for k, l := range p.leaves {
		if l.Direction() != dir {
			continue
		}
		_, c, ok := l.Primary()
		if !ok {
			continue
		}
		var prev uint64
		if b := base(k); b != nil {
			if _, pc, ok := b.Primary(); ok {
				prev = pc
			}
		}
		if c > prev {
			total = satAdd(total, c-prev)
		}
	}
	return total
}

// settledBase is a key's settled leaf (nil if none).
func (r *Reconciler) settledBase(k string) leaf.Leaf {
	if s, ok := r.state[k]; ok {
		return s.leaf
	}
	return nil
}

// payerBase is the base the payer's delta on key k is measured from: the
// settled leaf, or the payer's own last report of k where that is higher
// (the payer counted more than the payee there) and its delta from it is
// nearer the payee's delta from the settled leaf. A one-time excess of the
// payer on a key is then not carried into every later delta. A key the
// payer counted less on has its own report at the settled cumulative, so
// the gap it left stays in the payee's delta and keeps being flagged. The
// choice is per key, so a one-time excess on one key does not offset a
// shortfall on another; shortfall catches padding that keeps pace. cur and peer are the payer's and payee's values of the unit,
// get reads that unit from a leaf.
func (r *Reconciler) payerBase(k string, cur, peer uint64, get func(leaf.Leaf) uint64) uint64 {
	var base uint64
	if sl := r.settledBase(k); sl != nil {
		base = get(sl)
	}
	ol, ok := r.own[k]
	if !ok {
		return base
	}
	o := get(ol)
	if o <= base {
		return base
	}
	a, b, c := rise(cur, base), rise(peer, base), rise(cur, o)
	if absDiff(c, b) < absDiff(a, b) {
		return o
	}
	return base
}

func rise(cur, base uint64) uint64 {
	if cur > base {
		return cur - base
	}
	return 0
}

func absDiff(a, b uint64) uint64 {
	if a > b {
		return a - b
	}
	return b - a
}

func primaryOf(l leaf.Leaf) uint64 {
	if l == nil {
		return 0
	}
	_, c, _ := l.Primary()
	return c
}

func dimOf(name string) func(leaf.Leaf) uint64 {
	return func(l leaf.Leaf) uint64 {
		if l == nil {
			return 0
		}
		for _, d := range l.Dims() {
			if d.Name == name {
				return d.Cum
			}
		}
		return 0
	}
}

// payerDelta is the payer's per-direction delta, each key from payerBase.
func (r *Reconciler) payerDelta(pp, qp *parsed, dir string) uint64 {
	var total uint64
	for k, l := range pp.leaves {
		if l.Direction() != dir {
			continue
		}
		_, cur, ok := l.Primary()
		if !ok {
			continue
		}
		base := r.payerBase(k, cur, primaryOf(qp.leaves[k]), primaryOf)
		total = satAdd(total, rise(cur, base))
	}
	return total
}

// payerDims is sideDims for the payer, each key and dimension from
// payerBase.
func (r *Reconciler) payerDims(pp, qp *parsed, checked map[string]string) map[string]uint64 {
	out := map[string]uint64{}
	for k, l := range pp.leaves {
		for _, dm := range l.Dims() {
			if _, ok := checked[dm.Name]; !ok {
				continue
			}
			get := dimOf(dm.Name)
			base := r.payerBase(k, dm.Cum, get(qp.leaves[k]), get)
			if dm.Cum > base {
				out[dm.Name] = satAdd(out[dm.Name], dm.Cum-base)
			}
		}
	}
	return out
}

// shortfall is, over the keys the payee reported in dir, what the payee's
// delta on each (from the settled cumulative) exceeds the payer's (from
// payerBase, zero where the payer left the key out), summed: the use the
// payer counted less, with any excess on other keys left aside. dim names
// a priced dimension, or "" for the primary unit.
func (r *Reconciler) shortfall(pp, qp *parsed, dir, dim string) uint64 {
	get := primaryOf
	if dim != "" {
		get = dimOf(dim)
	}
	var total uint64
	for k, ql := range qp.leaves {
		if ql.Direction() != dir {
			continue
		}
		if _, _, ok := ql.Primary(); !ok && dim == "" {
			continue // not a primary leaf (a class's detail): as sideDelta
		}
		peer := get(ql)
		var base uint64
		if sl := r.settledBase(k); sl != nil {
			base = get(sl)
		}
		b := rise(peer, base)
		var a uint64
		if pl, ok := pp.leaves[k]; ok {
			cur := get(pl)
			a = rise(cur, r.payerBase(k, cur, peer, get))
		}
		if b > a {
			total = satAdd(total, b-a)
		}
	}
	return total
}

// short reports whether shortfall s is beyond bp of the payee's delta b,
// and its basis points (capped at 10000).
func short(s, b, bp uint64) (bool, uint64) {
	if s == 0 {
		return false, 0
	}
	return beyond(b, b-min(s, b), bp)
}

// noteOwn records the payer's report of each key as its own base for the
// next period, in key order and for at most MaxStateKeys keys, so every
// party, restore and audit records the same.
func (r *Reconciler) noteOwn(pp *parsed) {
	if r.own == nil {
		r.own = map[string]leaf.Leaf{}
	}
	for _, k := range sortedKeys(pp.leaves) {
		if _, known := r.own[k]; !known && len(r.own) >= MaxStateKeys {
			continue
		}
		r.own[k] = pp.leaves[k]
	}
}

// checkedDims is the priced dimensions of schedule ref, by name, with their
// direction: every priced dimension of a metered direction except
// "<direction>.bytes", which the primary check covers. When the schedule is
// not held (it can only be missing across a segment the reconciler was not
// given), every dimension either party reported is checked instead.
func (r *Reconciler) checkedDims(ref string, sides ...*parsed) map[string]string {
	out := map[string]string{}
	take := func(name string) {
		dir, field, _, err := summary.ParseDim(name)
		if err != nil || !contains(r.metered, dir) || (field == leaf.FieldBytes && name == dir+"."+leaf.FieldBytes) {
			return
		}
		out[name] = dir
	}
	if sched, ok := r.cfg.Schedules[ref]; ok {
		for name := range sched.Prices {
			take(name)
		}
		return out
	}
	for _, p := range sides {
		for _, l := range p.leaves {
			for _, dm := range l.Dims() {
				take(dm.Name)
			}
		}
	}
	return out
}

// sideDims is a party's cumulative delta per checked dimension: over the
// keys it reported, the leaf's dimension less base(k)'s (a key it did not
// report contributes zero, so an omitted or zeroed priced class or field
// shows as divergence).
func sideDims(p *parsed, checked map[string]string, base func(string) leaf.Leaf) map[string]uint64 {
	out := map[string]uint64{}
	if len(checked) == 0 {
		return out
	}
	for k, l := range p.leaves {
		var prev []leaf.Dim
		if b := base(k); b != nil {
			prev = b.Dims()
		}
		for _, dm := range l.Dims() {
			if _, ok := checked[dm.Name]; !ok {
				continue
			}
			var before uint64
			for _, pv := range prev {
				if pv.Name == dm.Name {
					before = pv.Cum
					break
				}
			}
			if dm.Cum > before {
				out[dm.Name] = satAdd(out[dm.Name], dm.Cum-before)
			}
		}
	}
	return out
}

func satAdd(a, b uint64) uint64 {
	s, c := bits.Add64(a, b, 0)
	if c != 0 {
		return ^uint64(0)
	}
	return s
}

// beyond reports |a-b| * 10000 > bp * max(a, b), in 128 bits, and the
// divergence in basis points of the larger (capped at 10000).
func beyond(a, b, bp uint64) (bool, uint64) {
	hiV, loV := max(a, b), min(a, b)
	if hiV == loV {
		return false, 0
	}
	diff := hiV - loV
	h1, l1 := bits.Mul64(diff, 10_000)
	h2, l2 := bits.Mul64(bp, hiV)
	over := h1 > h2 || (h1 == h2 && l1 > l2)
	q, _ := bits.Div64(h1, l1, hiV) // diff <= hiV, so q <= 10000 and h1 < hiV
	return over, q
}

// Reconcile reconciles period n (n must be the next period) from both
// parties' summaries and returns the reconciled summary under commitment
// seq. Nothing changes on error.
func (r *Reconciler) Reconcile(n uint64, seq uint32, payer, payee Side) (*Result, error) {
	if n != r.last+1 {
		return nil, fmt.Errorf("%w: period %d after %d", ErrOrder, n, r.last)
	}
	start, end, err := summary.PeriodBounds(r.c, n)
	if err != nil {
		return nil, err
	}
	ps, pe := canon.FormatTime(start), canon.FormatTime(end)

	// Segment base first: it can fail (a schedule not held), and nothing
	// may change on failure.
	ref, _, segIndex := r.c.ActiveSegment(start)
	base := r.base
	if r.prev != nil && segIndex != r.segIndex {
		sched, ok := r.cfg.Schedules[r.prev.RateScheduleRef]
		if !ok {
			return nil, fmt.Errorf("%w: %s", ErrSchedule, r.prev.RateScheduleRef)
		}
		sat, err := summary.Rate(r.prev, sched)
		if err != nil {
			return nil, err
		}
		base = summary.SegmentBase{Sat: sat, Units: r.prev.Units()}
	}

	pp, pf := r.parseSide(Payer, payer, n, ps, pe)
	qp, qf := r.parseSide(Payee, payee, n, ps, pe)
	res := &Result{Period: n, Faults: append(pf, qf...), Trees: map[string]*leaf.Tree{}}

	bp := r.c.Settlement.ReconciliationToleranceBp
	// Each side's delta is measured from the settled (lower) cumulative,
	// so a payer that keeps counting a little low on a key is flagged once
	// the gap it leaves passes the tolerance. The payer's delta on a key it
	// once counted more on is measured from its own last report instead
	// (payerBase): the payee is paid its own count there, and from the
	// settled cumulative every later delta would carry that one-time gap,
	// flagging each period and raising a dispute every third.
	//
	// The payer's shortfall is checked key by key as well: what the payee
	// counted above the payer on each key, summed with no credit for an
	// excess on another key, so padding one key cannot hide a shave on
	// another.
	for _, d := range r.metered {
		a, b := r.payerDelta(pp, qp, d), sideDelta(qp, d, r.settledBase)
		over, div := beyond(a, b, bp)
		if !over {
			over, div = short(r.shortfall(pp, qp, d, ""), b, bp)
		}
		if over {
			res.Flags = append(res.Flags, Flag{DivergenceBp: div, Direction: d, PayeeDelta: b, PayerDelta: a})
		}
	}
	checked := r.checkedDims(ref, pp, qp)
	pd, qd := r.payerDims(pp, qp, checked), sideDims(qp, checked, r.settledBase)
	for _, name := range sortedKeys(checked) {
		a, b := pd[name], qd[name]
		over, div := beyond(a, b, bp)
		if !over {
			over, div = short(r.shortfall(pp, qp, checked[name], name), b, bp)
		}
		if over {
			res.Flags = append(res.Flags, Flag{Dim: name, DivergenceBp: div, Direction: checked[name], PayeeDelta: b, PayerDelta: a})
		}
	}

	// Settle the keys both parties report.
	stage := map[string]*settled{}
	for _, k := range sortedKeys(pp.leaves) {
		pl := pp.leaves[k]
		ql, ok := qp.leaves[k]
		if !ok {
			continue
		}
		if _, known := r.state[k]; !known && len(r.state)+len(stage) >= MaxStateKeys {
			res.Faults = append(res.Faults, Fault{Index: -1, Party: Payee, Reason: "settled key capacity reached"})
			continue
		}
		pu, qu := pl.Units(), ql.Units()
		prev := r.prevCums(stage, k, len(pu))
		units := make([]leaf.Unit, len(pu))
		cums := make([]uint64, len(pu))
		for i := range pu {
			s := max(prev[i], min(pu[i].Cum, qu[i].Cum))
			units[i] = leaf.Unit{Name: pu[i].Name, Delta: s - prev[i], Cum: s}
			cums[i] = s
		}
		rl, err := pl.With(ql, ps, pe, units)
		if err != nil {
			return nil, fmt.Errorf("reconcile: settled leaf: %w", err)
		}
		stage[k] = &settled{leaf: rl, cums: cums}
	}

	if r.c.Arrangement.LeafSchema == leaf.SchemaUsageV1 && contains(r.metered, leaf.DirEgress) {
		if err := r.capClasses(stage, ps, pe); err != nil {
			return nil, err
		}
		if err := r.unattributed(stage, ps, pe); err != nil {
			return nil, err
		}
	}
	reconciled := make([]leaf.Leaf, 0, len(stage))
	for _, k := range sortedKeys(stage) {
		reconciled = append(reconciled, stage[k].leaf)
	}

	// Totals over every settled key (this period's and earlier ones').
	merged := func(k string) *settled {
		if s, ok := stage[k]; ok {
			return s
		}
		return r.state[k]
	}
	allKeys := map[string]bool{}
	for k := range r.state {
		allKeys[k] = true
	}
	for k := range stage {
		allKeys[k] = true
	}
	sum := &summary.Summary{
		ChannelID:       r.c.ChannelID,
		Directions:      map[string]summary.Direction{},
		LeafSchema:      r.c.Arrangement.LeafSchema,
		PeriodEnd:       pe,
		PeriodStart:     ps,
		RateScheduleRef: ref,
		SegmentBase:     base,
		Seq:             seq,
	}
	for _, d := range r.metered {
		t, err := leaf.Build(d, filterDir(reconciled, d))
		if err != nil {
			return nil, err
		}
		res.Trees[d] = t
		delta, _, err := summary.PrimaryTotals(t.Leaves())
		if err != nil {
			return nil, err
		}
		dir := summary.Direction{Dims: map[string]uint64{}, LeafCount: uint64(t.Count())}
		root := t.Root()
		dir.LeafRoot = hex.EncodeToString(root[:])
		dir.UnitsDelta = delta
		for k := range allKeys {
			s := merged(k)
			if s.leaf.Direction() != d {
				continue
			}
			if _, c, ok := s.leaf.Primary(); ok {
				var carry uint64
				dir.UnitsCumulative, carry = bits.Add64(dir.UnitsCumulative, c, 0)
				if carry != 0 {
					return nil, fmt.Errorf("reconcile: units overflow")
				}
			}
			for _, dm := range s.leaf.Dims() {
				v, carry := bits.Add64(dir.Dims[dm.Name], dm.Cum, 0)
				if carry != 0 {
					return nil, fmt.Errorf("reconcile: %s overflows", dm.Name)
				}
				dir.Dims[dm.Name] = v
			}
		}
		if len(dir.Dims) > summary.MaxDims {
			return nil, fmt.Errorf("reconcile: %d dims in %s", len(dir.Dims), d)
		}
		sum.Directions[d] = dir
	}
	enc, err := sum.Encode()
	if err != nil {
		return nil, err
	}
	res.Summary, res.Encoded, res.Hash = sum, enc, canon.Hash(enc)
	if res.UsageRoot, err = sum.UsageRoot(); err != nil {
		return nil, err
	}

	streak := r.streak
	if len(res.Flags) > 0 {
		streak = append(append([]uint64(nil), streak...), n)
	} else {
		streak = nil
	}
	if len(streak) >= r.cfg.DisputeThreshold {
		d, err := r.dispute(n, streak, res, pp, qp)
		if err != nil {
			return nil, err
		}
		res.Dispute = d
		streak = nil
	}

	// Commit.
	for k, s := range stage {
		r.state[k] = s
	}
	r.noteOwn(pp)
	r.last, r.prev, r.segIndex, r.base, r.streak = n, sum, segIndex, base, streak
	return res, nil
}

func filterDir(ls []leaf.Leaf, dir string) []leaf.Leaf {
	var out []leaf.Leaf
	for _, l := range ls {
		if l.Direction() == dir {
			out = append(out, l)
		}
	}
	return out
}

type pair struct{ consumer, edge string }

func pairOf(u leaf.UsageV1) pair { return pair{u.ConsumerID, u.EdgeID} }

func sortedPairs[V any](m map[pair]V) []pair {
	out := make([]pair, 0, len(m))
	for p := range m {
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].consumer != out[j].consumer {
			return out[i].consumer < out[j].consumer
		}
		return out[i].edge < out[j].edge
	})
	return out
}

// usageUnits is the unit count of a usage-v1 leaf (bytes, packets, txs).
var usageUnits = len(leaf.UsageV1{}.Units())

// capClasses enforces, per (consumer_id, edge_id) and per unit field of the
// egress usage-v1 leaves, sum over classes of settled(class) + unattributed
// <= settled(all). The aggregate's headroom is settled(all) less the settled
// classes and unattributed of period n-1 (settled(all) is this period's when
// "all" reconciled, else the committed one); the period's class increases
// are cut to it in key order. Without the cap a class catching up with
// volume already moved into unattributed (late or shaded class detail)
// would bill the same bytes twice, because unattributed never falls. The
// cap only lowers a class's settled value towards its previous one, so
// nothing settled falls. Both parties compute identical bytes.
func (r *Reconciler) capClasses(stage map[string]*settled, ps, pe string) error {
	type group struct {
		all    []uint64 // settled(all), nil when never settled
		prev   []uint64 // settled classes(n-1) + unattributed(n-1)
		staged []string // class keys settled this period
	}
	groups := map[pair]*group{}
	get := func(u leaf.UsageV1) *group {
		g := groups[pairOf(u)]
		if g == nil {
			g = &group{prev: make([]uint64, usageUnits)}
			groups[pairOf(u)] = g
		}
		return g
	}
	for _, s := range r.state {
		u := s.leaf.(leaf.UsageV1)
		if u.Dir != leaf.DirEgress {
			continue
		}
		g := get(u)
		if u.Class == leaf.ClassAll {
			if g.all == nil {
				g.all = s.cums
			}
			continue
		}
		for i, c := range s.cums {
			g.prev[i] = satAdd(g.prev[i], c)
		}
	}
	for k, s := range stage {
		u := s.leaf.(leaf.UsageV1)
		if u.Dir != leaf.DirEgress {
			continue
		}
		g := get(u)
		if u.Class == leaf.ClassAll {
			g.all = s.cums // this period's settled aggregate wins
		} else {
			g.staged = append(g.staged, k)
		}
	}
	for _, p := range sortedPairs(groups) {
		g := groups[p]
		if len(g.staged) == 0 {
			continue
		}
		sort.Strings(g.staged)
		room := make([]uint64, usageUnits)
		for i := range room {
			if g.all != nil && g.all[i] > g.prev[i] {
				room[i] = g.all[i] - g.prev[i]
			}
		}
		for _, k := range g.staged {
			s := stage[k]
			prev := r.prevCums(nil, k, usageUnits)
			units := s.leaf.Units()
			cut := false
			for i := range units {
				inc := s.cums[i] - prev[i]
				if inc > room[i] {
					inc, cut = room[i], true
				}
				room[i] -= inc
				s.cums[i] = prev[i] + inc
				units[i].Delta, units[i].Cum = inc, s.cums[i]
			}
			if cut {
				l, err := s.leaf.With(nil, ps, pe, units)
				if err != nil {
					return fmt.Errorf("reconcile: capped class leaf: %w", err)
				}
				s.leaf = l
			}
		}
	}
	return nil
}

// unattributed derives, per (consumer_id, edge_id) whose egress "all" key
// reconciled this period, unattributed_cum = settled(all) - sum over classes
// of settled(class), floored at its previous value, into
// stage. After capClasses the floor never binds: classes plus the previous
// unattributed never exceed settled(all). Both parties build identical
// bytes from reconciled data.
func (r *Reconciler) unattributed(stage map[string]*settled, ps, pe string) error {
	anchors := map[pair][]uint64{}
	for _, s := range stage {
		u := s.leaf.(leaf.UsageV1)
		if u.Dir == leaf.DirEgress && u.Class == leaf.ClassAll {
			anchors[pairOf(u)] = s.cums
		}
	}
	if len(anchors) == 0 {
		return nil
	}
	classSums := map[pair][]uint64{}
	add := func(s *settled) {
		u := s.leaf.(leaf.UsageV1)
		if u.Dir != leaf.DirEgress || u.Class == leaf.ClassAll || u.Class == leaf.ClassUnattributed {
			return
		}
		p := pairOf(u)
		if _, ok := anchors[p]; !ok {
			return
		}
		acc := classSums[p]
		if acc == nil {
			acc = make([]uint64, len(s.cums))
			classSums[p] = acc
		}
		for i, c := range s.cums {
			acc[i] = satAdd(acc[i], c)
		}
	}
	for k, s := range r.state {
		if _, staged := stage[k]; !staged {
			add(s)
		}
	}
	for _, s := range stage {
		add(s)
	}
	for _, p := range sortedPairs(anchors) {
		all := anchors[p]
		sums := classSums[p]
		if sums == nil {
			sums = make([]uint64, len(all))
		}
		tmpl := leaf.UsageV1{
			Class: leaf.ClassUnattributed, ConsumerID: p.consumer, Dir: leaf.DirEgress, EdgeID: p.edge,
			PeriodEnd: pe, PeriodStart: ps, SchemaID: leaf.SchemaUsageV1,
		}
		k := string(tmpl.Key())
		_, had := r.state[k]
		prev := r.prevCums(stage, k, len(all))
		units := make([]leaf.Unit, len(all))
		cums := make([]uint64, len(all))
		nonzero := false
		names := tmpl.Units()
		for i := range all {
			v := prev[i]
			if all[i] > sums[i] && all[i]-sums[i] > v {
				v = all[i] - sums[i]
			}
			units[i] = leaf.Unit{Name: names[i].Name, Delta: v - prev[i], Cum: v}
			cums[i] = v
			nonzero = nonzero || v > 0
		}
		if !nonzero && !had {
			continue
		}
		l, err := tmpl.With(nil, ps, pe, units)
		if err != nil {
			return err
		}
		stage[k] = &settled{leaf: l, cums: cums}
	}
	return nil
}

// Dispute is the evidence a persistent divergence raises: both
// parties' signed summaries of the period that crossed the threshold, their
// own usage roots, and disclosure proofs of the most divergent leaves from
// each party's own tree (each verifies against that party's usage root).
type Dispute struct {
	ChannelID             string      `json:"channel_id"`
	Flags                 []Flag      `json:"flags"`
	FlaggedPeriods        []uint64    `json:"flagged_periods"`
	Payee                 DisputeSide `json:"payee"`
	Payer                 DisputeSide `json:"payer"`
	Period                uint64      `json:"period"`
	ReconciledSummaryHash string      `json:"reconciled_summary_hash"`
}

// DisputeSide is one party's evidence.
type DisputeSide struct {
	Proofs []leaf.Proof `json:"proofs"`
	// Signed is the signed envelope as received (canonical JSON), or a
	// JSON array of the page envelopes of a paged summary, or null.
	Signed json.RawMessage `json:"signed"`
	// UsageRoot is the party's own usage root, or "" when its summary was
	// absent or inconsistent with its leaves.
	UsageRoot string `json:"usage_root"`
}

// Encode is the dispute's canonical bytes.
func (d *Dispute) Encode() ([]byte, error) { return canon.Marshal(d) }

var signedLimits = canon.Limits{MaxBytes: MaxSignedBytes, MaxDepth: canon.DefaultDepth, MaxMembers: summary.MaxMeterLeaves*24 + 512}

func (r *Reconciler) dispute(n uint64, streak []uint64, res *Result, pp, qp *parsed) (*Dispute, error) {
	d := &Dispute{
		ChannelID:             r.c.ChannelID,
		Flags:                 res.Flags,
		FlaggedPeriods:        streak,
		Period:                n,
		ReconciledSummaryHash: hex.EncodeToString(res.Hash[:]),
	}
	// The most divergent keys across both parties' reports.
	type cand struct {
		key  string
		kh   [32]byte
		diff uint64
	}
	var cands []cand
	seen := map[string]bool{}
	for _, p := range []*parsed{pp, qp} {
		for k := range p.leaves {
			if seen[k] {
				continue
			}
			seen[k] = true
			var diff uint64
			a, b := pp.leaves[k], qp.leaves[k]
			var au, bu []leaf.Unit
			if a != nil {
				au = a.Units()
			}
			if b != nil {
				bu = b.Units()
			}
			m := max(len(au), len(bu))
			prev := r.prevCums(nil, k, m)
			for i := 0; i < m; i++ {
				x, y := prev[i], prev[i]
				if au != nil {
					x = au[i].Cum
				}
				if bu != nil {
					y = bu[i].Cum
				}
				diff = satAdd(diff, max(x, y)-min(x, y))
			}
			if diff > 0 {
				cands = append(cands, cand{k, sha256.Sum256([]byte(k)), diff})
			}
		}
	}
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].diff != cands[j].diff {
			return cands[i].diff > cands[j].diff
		}
		return bytes.Compare(cands[i].kh[:], cands[j].kh[:]) < 0
	})
	if len(cands) > r.cfg.MaxDisputeProofs {
		cands = cands[:r.cfg.MaxDisputeProofs]
	}
	side := func(p *parsed) (DisputeSide, error) {
		// Only an envelope bindSigned proved carries this summary.
		ds := DisputeSide{Proofs: []leaf.Proof{}, Signed: p.signed}
		if !p.consistent {
			return ds, nil
		}
		ds.UsageRoot = hex.EncodeToString(p.usageRoot[:])
		for _, c := range cands {
			l, ok := p.leaves[c.key]
			if !ok {
				continue
			}
			t := p.trees[l.Direction()]
			i, ok := t.Find([]byte(c.key))
			if !ok {
				continue
			}
			others := map[string][32]byte{}
			for dir, root := range p.declared {
				if dir != l.Direction() {
					others[dir] = root
				}
			}
			pr, err := t.Prove(i, others)
			if err != nil {
				return ds, err
			}
			ds.Proofs = append(ds.Proofs, *pr)
		}
		return ds, nil
	}
	var err error
	if d.Payer, err = side(pp); err != nil {
		return nil, err
	}
	if d.Payee, err = side(qp); err != nil {
		return nil, err
	}
	return d, nil
}
