package main

import (
	"fmt"
	"path/filepath"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/station"
	"github.com/lightwebinc/bflow/internal/summary"
)

// Sovereign link example values (not terms).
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

// sovereignLink runs a station-to-station link (docs/protocol.md "Sovereign
// mode"): stations A and B run the same software, each the payer of the
// half-channel for the carriage it receives and the payee of the other, both
// directions metered by both stations with synthetic flow5-v1 readings, and
// each period both compute the same net SettlementSummary. The two
// half-channels net-settle (contract v4, docs/protocol.md "Net settlement
// (sovereign)"): each period the net payer pays the net difference in one
// transaction from its own coins, and the net payee checks it against its own
// net summary.
func (s *sim) sovereignLink() error {
	r := s.rep
	ctx := s.ctx
	a, b := keys.LabDeriver("station a"), keys.LabDeriver("station b")
	start := s.clock.Now().Truncate(time.Minute).Add(time.Minute)
	s.clock.Set(start)
	half := func(label string, from, to *keys.LocalDeriver, seed uint64) (*sovHalf, error) {
		c := summary.ExampleContractV4(label, contract.SchemaFlow5V1, []string{sovLink}, []string{contract.DirEgress})
		c.Arrangement.Discipline = contract.DisciplineNetSettle
		// Version 5: summary pages, the net re-pay and the final period's
		// write-off of a change below the minimum.
		c.Version = contract.Version5
		contract.SetDefaultPartyLimits(c)
		ch, err := keys.NewChannelID()
		if err != nil {
			return nil, err
		}
		c.ChannelID = ch.String()
		c.EffectiveFrom = canon.FormatTime(start)
		c.Pricing.RateScheduleRef = s.exRef
		c.Parties.Payer = contract.Party{IdentityKey: keys.PubKeyHex(from.IdentityKey()), Role: "station"}
		c.Parties.Payee = contract.Party{IdentityKey: keys.PubKeyHex(to.IdentityKey()), Role: "station"}
		qcfg := s.payeeCfg
		qcfg.Deriver, qcfg.Board, qcfg.Policy.AcceptContract, qcfg.Escalator = to, nil, nil, nil
		qcfg.NetSettle = true // this process runs the sovereign net step
		sv, err := station.NewServer(ctx, qcfg, filepath.Join(s.opt.Dir, "sovereign-"+label))
		if err != nil {
			return nil, err
		}
		if err := sv.Listen("127.0.0.1:0"); err != nil {
			return nil, err
		}
		pcfg := s.payerCfg
		pcfg.Deriver, pcfg.Contract = from, c
		pcfg.NetSettle = true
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
	// Station A is the payer of a to b and the payee of b to a; B mirrors.
	var stA, stB station.Sovereign
	step := func() error {
		for i := 0; i < 3; i++ {
			for _, h := range halves {
				h.server.Step(ctx)
				h.payer.Step(ctx)
			}
			if err := quiesce(); err != nil {
				return err
			}
			for _, st := range []station.Sovereign{stA, stB} {
				if st.Pays == nil {
					continue
				}
				if err := st.Step(ctx); err != nil {
					return err
				}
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
	stA = station.Sovereign{Pays: ab.payer, Paid: ba.server.Stations()[0]}
	stB = station.Sovereign{Pays: ba.payer, Paid: ab.server.Stations()[0]}
	if err := stA.Check(); err != nil {
		return err
	}
	if err := stB.Check(); err != nil {
		return err
	}
	r.line("")
	r.line("sovereign link %s: stations A %s and B %s, two net-settle half-channels, flow5-v1 metered by both stations", sovLink,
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
	// Close: each station closes its paying half once the period holding
	// the close time is reconciled, recorded and paid; that final period
	// pays whatever change is still carried below the settlement minimum.
	for _, st := range []station.Sovereign{stA, stB} {
		if err := st.Close(ctx, "link_end"); err != nil {
			return fmt.Errorf("close %s: %w", st.Pays.Channel(), err)
		}
	}
	_, final := stA.Closing()
	_, end, _ := summary.PeriodBounds(ab.payer.Contract(), final)
	s.clock.Set(end.Add(exGrace + time.Second))
	if err := step(); err != nil {
		return err
	}
	closed := ab.payer.Info().Closed && ba.payer.Info().Closed && stA.Paid.Info().Closed && stB.Paid.Info().Closed
	r.check(closed, "sovereign link closed", "both half-channels closed once period %d, the one holding the close time, was reconciled and paid; net settlement holds no channel funds", final)
	// Every net transaction: both stations hold the same txid at the same
	// height, settled; the chain's copy pays the period's net from the net
	// payer to a fresh key of the net payee; and the signed payments sum to
	// the reconciled difference.
	sameTx, paid, zero := uint64(0), 0, 0
	var signed int64
	fresh := map[string]bool{}
	for n := uint64(1); n <= final; n++ {
		va, vb, ok := netView(stA, n), netView(stB, n), true
		switch {
		case va == nil || vb == nil:
			ok = false
		case va.Payer == "none":
			ok = va.Sat == 0 && va.Txid == "" && vb.Txid == "" && vb.Payer == "none"
			zero++
		default:
			var tx *transaction.Transaction
			id, err := chainhash.NewHashFromHex(va.Txid)
			if err == nil {
				tx, err = s.chain.Transaction(*id)
			}
			// The key of the commitment token (output 0) is new every period.
			var key string
			if err == nil {
				var pk *ec.PublicKey
				if pk, _, err = settle.DecodeTokenLock(*tx.Outputs[0].LockingScript); err == nil {
					key = keys.PubKeyHex(pk)
				}
			}
			ok = err == nil && va.State == "settled" && vb.State == "settled" && va.Doc == vb.Doc && va.Txid == vb.Txid && va.Height == vb.Height &&
				tx.Outputs[0].Satoshis == va.Sat && !fresh[key]
			if err == nil {
				fresh[key] = true
			}
			paid++
			who := "B to A"
			if (va.Payer == "a") == stA.SideA() {
				who = "A to B"
				signed += int64(va.Sat)
			} else {
				signed -= int64(va.Sat)
			}
			r.line("  period %d net transaction %s: %d sat %s, the same txid and height on both stations, settled", n, short(va.Txid), va.Sat, who)
		}
		if ok {
			sameTx++
		}
	}
	through, pos := stA.NetThrough() // side a to side b
	var off int64                    // written off in the final period, side a to side b
	for _, v := range stA.Ledger() {
		off += v.WrittenOff
	}
	if !stA.SideA() {
		pos, off = -pos, -off // A to B
	}
	r.check(sameTx == final, "sovereign net transactions agreed", "%d of %d periods: %d net transactions, the same txid and height on both stations, each settled to a fresh key; %d periods paid nothing (netted to zero, or a change below the %d sat minimum carried forward)",
		sameTx, final, paid, zero, ab.payer.Contract().Pricing.MinimumSettlementSat)
	r.check(through == final && signed+off == pos, "sovereign net payments sum", "net payments through period %d sum to %d sat A to B and %d sat below the minimum was written off in the final period: the reconciled difference is %d sat", through, signed, off, pos)
	return nil
}

// netView is period n of a station's net ledger, or nil.
func netView(st station.Sovereign, n uint64) *station.NetView {
	for _, v := range st.Ledger() {
		if v.Period == n {
			return &v
		}
	}
	return nil
}
