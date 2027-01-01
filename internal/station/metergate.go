package station

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/summary"
)

// ErrMeterCounts marks a payer's receive counter that does not count a
// dimension the contract prices.
var ErrMeterCounts = errors.New("receive counter does not count what the contract prices")

// pricedDims returns every dimension the contract's schedules (the pricing
// and each segment's) price, sorted.
func pricedDims(c *contract.Contract, sch map[string]*summary.Schedule) ([]string, error) {
	refs := []string{c.Pricing.RateScheduleRef}
	for _, sg := range c.Segments {
		refs = append(refs, sg.RateScheduleRef)
	}
	set := map[string]bool{}
	for _, ref := range refs {
		sc := sch[ref]
		if sc == nil {
			return nil, fmt.Errorf("%w: rate schedule %s not held", ErrPolicy, ref)
		}
		for d := range sc.Prices {
			set[d] = true
		}
	}
	out := make([]string, 0, len(set))
	for d := range set {
		out = append(out, d)
	}
	sort.Strings(out)
	return out, nil
}

// checkCounts refuses priced dimensions a counter declaring counts does not
// count. A receive counter never counts ingress (the usage-v1 mapping
// would read zero), so any priced ingress dimension is refused; an egress
// dimension needs its field counted, and a per-class one "classes" too. A
// tee that declares nothing is refused: the payer's tee is its own counter.
func checkCounts(priced, counts []string, declared bool) error {
	if !declared {
		return fmt.Errorf("%w: the tee declares no counts (a payer meters its own receive counter, rxmeter)", ErrMeterCounts)
	}
	have := map[string]bool{}
	for _, c := range counts {
		have[c] = true
	}
	for _, d := range priced {
		dir, field, class, err := summary.ParseDim(d)
		if err != nil {
			return fmt.Errorf("%w: %s: %v", ErrMeterCounts, d, err)
		}
		if dir != leaf.DirEgress || !have[field] || (class != "" && !have["classes"]) {
			return fmt.Errorf("%w: the contract prices %s, the counter counts %v (count it in your own software with the rxmeter library)", ErrMeterCounts, d, counts)
		}
	}
	return nil
}

// GateMeter checks a payer's meter before anything is committed on it: for
// a usage tee (the consumer's own receive counter) it reads the declared
// counts and refuses (ErrMeterCounts) a counter that does not count every
// priced dimension, and installs the same check on every later read, so a
// counter replaced by a lesser one stalls the meter (its reads are refused). Other adapters, and
// other roles, pass. Any other error is the read's (retry it): until the
// counter was read the station closes no period and signs no commitment, as
// it would on periods nobody counted.
func (s *Station) GateMeter(ctx context.Context, am meter.Adapter) error {
	tee, ok := am.(*meter.UsageTee)
	if !ok || s.role != contract.RolePayer {
		return nil
	}
	priced, err := pricedDims(s.c, s.cfg.Schedules)
	if err != nil {
		return err
	}
	check := func(counts []string, declared bool) error { return checkCounts(priced, counts, declared) }
	tee.SetRequire(check)
	counts, declared, err := tee.ReadCounts(ctx)
	s.mu.Lock()
	s.gateWait = err != nil
	s.mu.Unlock()
	if err != nil {
		return err
	}
	return check(counts, declared)
}
