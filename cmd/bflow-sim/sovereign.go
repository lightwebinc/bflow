package main

import (
	"fmt"
	"path/filepath"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/station"
	"github.com/lightwebinc/bflow/internal/summary"
)

// Sovereign link example values (labelled examples, not terms).
const (
	sovPeriods      = 5
	sovFlows        = 8
	sovBytesPerFlow = 150_000 // per flow per direction per period
	sovPayerScaleBp = 9_990   // each payer's meter reads 0.1 percent low
	sovSeedAToB     = 7
	sovSeedBToA     = 11
	sovLink         = "link-a-b"
)

type sovHalf struct {
	payer        *station.Station
	server       *station.Server
	link         *station.Link
	pMeter, qMet *meter.Flow5Synth
}

// sovereignLink runs a station-to-station link (DESIGN "Sovereign mode"):
// stations A and B run the same software, each the payer of the half-channel
// for the carriage it receives and the payee of the other, both directions
// metered by both stations with synthetic flow5-v1 readings, and each period
// both compute the same net SettlementSummary.
func (s *sim) sovereignLink() error {
	r := s.rep
	ctx := s.ctx
	a, b := keys.LabDeriver("station a"), keys.LabDeriver("station b")
	start := s.clock.Now().Truncate(time.Minute).Add(time.Minute)
	s.clock.Set(start)
	half := func(label string, from, to *keys.LocalDeriver, seed uint64) (*sovHalf, error) {
		c := summary.ExampleContract(label, contract.SchemaFlow5V1, []string{sovLink}, []string{contract.DirEgress})
		ch, err := keys.NewChannelID()
		if err != nil {
			return nil, err
		}
		c.ChannelID = ch.String()
		c.EffectiveFrom = canon.FormatTime(start)
		c.Pricing.RateScheduleRef = s.exRef
		c.Settlement.PrepayCapSat = exCap
		c.Parties.Payer = contract.Party{IdentityKey: keys.PubKeyHex(from.IdentityKey()), Role: "station"}
		c.Parties.Payee = contract.Party{IdentityKey: keys.PubKeyHex(to.IdentityKey()), Role: "station",
			OperatorOutput: c.Parties.Payee.OperatorOutput}
		qcfg := s.payeeCfg
		qcfg.Deriver, qcfg.Board, qcfg.Policy.AcceptContract, qcfg.Escalator = to, nil, nil, nil
		sv, err := station.NewServer(ctx, qcfg, filepath.Join(s.opt.Dir, "sovereign-"+label))
		if err != nil {
			return nil, err
		}
		if err := sv.Listen("127.0.0.1:0"); err != nil {
			return nil, err
		}
		pcfg := s.payerCfg
		pcfg.Deriver, pcfg.Contract = from, c
		pcfg.Wallet = &station.LabWallet{D: from, F: s.faucet}
		pcfg.StatePath = filepath.Join(s.opt.Dir, "sovereign-"+label+"-payer.json")
		py, err := station.NewPayer(pcfg)
		if err != nil {
			return nil, err
		}
		link, err := py.Connect(ctx, sv.Addr())
		if err != nil {
			return nil, err
		}
		pm, err := meter.NewFlow5Synth(meter.Flow5SynthConfig{Contract: c, Link: sovLink, Flows: sovFlows, Seed: seed, BytesPerPeriod: sovBytesPerFlow, ScaleBp: sovPayerScaleBp, Epoch: 1})
		if err != nil {
			return nil, err
		}
		qm, err := meter.NewFlow5Synth(meter.Flow5SynthConfig{Contract: c, Link: sovLink, Flows: sovFlows, Seed: seed, BytesPerPeriod: sovBytesPerFlow, Epoch: 1})
		if err != nil {
			return nil, err
		}
		return &sovHalf{payer: py, server: sv, link: link, pMeter: pm, qMet: qm}, nil
	}
	ab, err := half("a to b", a, b, sovSeedAToB) // A pays B for the carriage B provides
	if err != nil {
		return err
	}
	ba, err := half("b to a", b, a, sovSeedBToA)
	if err != nil {
		return err
	}
	halves := []*sovHalf{ab, ba}
	defer func() {
		for _, h := range halves {
			h.link.Close()
			h.server.Close()
		}
	}()
	quiesce := func() error {
		for _, h := range halves {
			if err := s.quiesce(h.link, h.server); err != nil {
				return err
			}
		}
		return nil
	}
	step := func() error {
		for i := 0; i < 2; i++ {
			for _, h := range halves {
				h.server.Step(ctx)
				h.payer.Step(ctx)
			}
			if err := quiesce(); err != nil {
				return err
			}
		}
		return nil
	}
	if err := step(); err != nil {
		return err
	}
	// Station A is the payer of a to b and the payee of b to a; B mirrors.
	stA := station.Sovereign{Pays: ab.payer, Paid: ba.server.Stations()[0]}
	stB := station.Sovereign{Pays: ba.payer, Paid: ab.server.Stations()[0]}
	if err := stA.Check(); err != nil {
		return err
	}
	if err := stB.Check(); err != nil {
		return err
	}
	r.line("")
	r.line("sovereign link %s: stations A %s and B %s, two prepay half-channels, flow5-v1 metered by both stations", sovLink,
		short(keys.PubKeyHex(a.IdentityKey())), short(keys.PubKeyHex(b.IdentityKey())))
	agree := 0
	for n := uint64(1); n <= sovPeriods; n++ {
		for _, h := range halves {
			for _, m := range []*meter.Flow5Synth{h.pMeter, h.qMet} {
				rs, err := m.Poll(ctx)
				if err != nil {
					return err
				}
				st := h.payer
				if m == h.qMet {
					st = h.server.Stations()[0]
				}
				for _, rd := range rs {
					if _, err := st.Ingest(rd); err != nil {
						return err
					}
				}
			}
		}
		_, end, _ := summary.PeriodBounds(ab.payer.Contract(), n)
		s.clock.Set(end.Add(exGrace + time.Second))
		if err := step(); err != nil {
			return err
		}
		na, errA := stA.Net(n)
		nb, errB := stB.Net(n)
		ok := errA == nil && errB == nil && na == nb
		if ok {
			agree++
		}
		payer := "even"
		switch na.Payer {
		case 1:
			payer = "A"
		case 2:
			payer = "B"
		}
		r.line("  through period %d: A owes B %d sat, B owes A %d sat (reconciled, cumulative): net payer %s, net %d sat (stations A and B agree: %v)", n, na.OwedAToBSat, na.OwedBToASat, payer, na.NetSat, ok)
	}
	r.check(agree == sovPeriods, "sovereign net summary agreed", "%d of %d periods: both stations computed the same SettlementSummary from their own reconciled summaries", agree, sovPeriods)
	funded := true
	for _, h := range halves {
		st := h.server.Stations()[0].Info()
		if st.Gate == nil || st.Gate.Action != "funded" || st.Reconciled != sovPeriods {
			funded = false
		}
	}
	r.check(funded, "sovereign halves funded", "each station's payee half gates its own interface: both funded after %d periods, both reconciled", sovPeriods)
	for _, h := range halves {
		if err := h.payer.Close(ctx, "link_end"); err != nil {
			return fmt.Errorf("close %s: %w", h.payer.Channel(), err)
		}
	}
	if err := quiesce(); err != nil {
		return err
	}
	closed := ab.payer.Info().Closed && ba.payer.Info().Closed
	r.check(closed, "sovereign link closed", "both half-channels closed with a final settlement to each station's derived close key")
	return nil
}
