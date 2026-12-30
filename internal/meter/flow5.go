package meter

import (
	"context"
	"errors"
	"fmt"
	"math/bits"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/summary"
)

// Flow5SynthConfig configures a synthetic flow5-v1 meter (sovereign mode).
// Two stations built from the same Seed see the same true traffic; ScaleBp
// models one station's meter reading low (or high) by a fixed ratio, which
// is what reconciliation's tolerance absorbs. The eBPF/XDP meter this
// stands in for is not built.
type Flow5SynthConfig struct {
	Contract *contract.Contract
	// Link is the subject (a link id in the contract's subjects).
	Link string
	// Flows is the number of 5-tuple flows (1 to summary.MaxPeriodLeaves).
	Flows int
	// Seed makes the traffic deterministic.
	Seed uint64
	// BytesPerPeriod is the mean bytes per flow per direction per period.
	BytesPerPeriod uint64
	// ScaleBp is this meter's reading in basis points of the true volume
	// (10000 reads exactly; 9950 reads 0.5 percent low). 0 means 10000.
	ScaleBp uint64
	// Epoch is the synthetic meter's process identity.
	Epoch uint64
	// Lose lists periods whose readings this meter loses (never reported);
	// the next reading's cumulative carries the gap.
	Lose map[uint64]bool
}

// Flow5Synth is a deterministic Adapter: each Poll yields the next period's
// reading. Addresses are documentation addresses (2001:db8::/32).
type Flow5Synth struct {
	cfg   Flow5SynthConfig
	next  uint64
	flows []flowTrue
}

type flowTrue struct{ bab, bba, pab, pba uint64 }

// NewFlow5Synth returns a synthetic meter starting at period 1.
func NewFlow5Synth(cfg Flow5SynthConfig) (*Flow5Synth, error) {
	c := cfg.Contract
	if c == nil || c.Arrangement.LeafSchema != leaf.SchemaFlow5V1 {
		return nil, errors.New("meter: flow5 synth needs a flow5-v1 contract")
	}
	if cfg.Flows < 1 || cfg.Flows > summary.MaxPeriodLeaves {
		return nil, fmt.Errorf("meter: flows %d, want 1 to %d", cfg.Flows, summary.MaxPeriodLeaves)
	}
	if err := leaf.ValidID(cfg.Link); err != nil {
		return nil, fmt.Errorf("meter: link: %v", err)
	}
	if cfg.ScaleBp == 0 {
		cfg.ScaleBp = 10_000
	}
	if cfg.ScaleBp > 20_000 || cfg.BytesPerPeriod > 1<<40 {
		return nil, errors.New("meter: flow5 synth scale out of range")
	}
	return &Flow5Synth{cfg: cfg, next: 1, flows: make([]flowTrue, cfg.Flows)}, nil
}

func splitmix(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func (s *Flow5Synth) vary(period uint64, flow, lane int) uint64 {
	b := s.cfg.BytesPerPeriod
	if b == 0 {
		return 0
	}
	r := splitmix(s.cfg.Seed ^ splitmix(period<<20|uint64(flow)<<2|uint64(lane)))
	return b/2 + r%(b+1) // mean about b
}

func scale(v, bp uint64) uint64 {
	hi, lo := bits.Mul64(v, bp)
	q, _ := bits.Div64(hi, lo, 10_000)
	return q
}

// Reading returns period n's reading as this meter sees it (n >= 1),
// advancing the true counters through n.
func (s *Flow5Synth) reading(n uint64) (Reading, error) {
	start, end, err := summary.PeriodBounds(s.cfg.Contract, n)
	if err != nil {
		return Reading{}, err
	}
	var samples []Sample
	var units, cum uint64
	for i := range s.flows {
		f := &s.flows[i]
		prev := *f
		f.bab += s.vary(n, i, 0)
		f.bba += s.vary(n, i, 1)
		f.pab += s.vary(n, i, 0)/1000 + 1
		f.pba += s.vary(n, i, 1)/1000 + 1
		bp := s.cfg.ScaleBp
		u := []leaf.Unit{
			{Delta: scale(f.bab, bp) - scale(prev.bab, bp), Cum: scale(f.bab, bp)},
			{Delta: scale(f.bba, bp) - scale(prev.bba, bp), Cum: scale(f.bba, bp)},
			{Delta: scale(f.pab, bp) - scale(prev.pab, bp), Cum: scale(f.pab, bp)},
			{Delta: scale(f.pba, bp) - scale(prev.pba, bp), Cum: scale(f.pba, bp)},
		}
		l := leaf.Flow5V1{
			BytesAB: u[0].Delta, BytesABCumulative: u[0].Cum,
			BytesBA: u[1].Delta, BytesBACumulative: u[1].Cum,
			Dport: uint16(9000 + i%1000), Dst: fmt.Sprintf("2001:db8::b:%x", i+1),
			FirstSeen: uint64(s.cfg.Contract.Start().Unix()), LastSeen: uint64(end.Unix()),
			Link:      s.cfg.Link,
			PacketsAB: u[2].Delta, PacketsABCumulative: u[2].Cum,
			PacketsBA: u[3].Delta, PacketsBACumulative: u[3].Cum,
			Proto: 6, SchemaID: leaf.SchemaFlow5V1,
			Sport: uint16(40000 + i%20000), Src: fmt.Sprintf("2001:db8::a:%x", i+1),
		}
		if err := l.Validate(); err != nil {
			return Reading{}, err
		}
		d, c, _ := l.Primary()
		units, cum = satAdd(units, d), satAdd(cum, c)
		samples = append(samples, Sample{Leaf: l, Cumulative: true})
	}
	return Reading{
		Subject: s.cfg.Link, Direction: leaf.DirEgress,
		PeriodStart: start, PeriodEnd: end,
		Units: units, UnitsCum: cum, Epoch: s.cfg.Epoch,
		RecordID: fmt.Sprintf("%s/%d/%s", s.cfg.Link, s.cfg.Epoch, canon.FormatTime(end)),
		Leaves:   samples,
	}, nil
}

// Poll implements Adapter: one period per call; a lost period yields no
// reading (its volume shows up in the next period's cumulative).
func (s *Flow5Synth) Poll(ctx context.Context) ([]Reading, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	n := s.next
	s.next++
	r, err := s.reading(n)
	if err != nil {
		return nil, err
	}
	if s.cfg.Lose[n] {
		return nil, nil
	}
	return []Reading{r}, nil
}
