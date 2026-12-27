package main

import (
	"context"
	"path/filepath"
	"time"

	"github.com/bsv-blockchain/go-sdk/script"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/station"
	"github.com/lightwebinc/bflow/internal/summary"
)

const exConsumer3 = "cu_sim0000000003"

// reanchorChannel runs a third channel whose payer settles by cooperative
// re-anchor: the wallet pays for one leg and every later leg is output 1 of
// the settlement before it. The payer then vanishes mid-leg, the payee's
// operator claims the leg, and a keyless audit checks the whole channel
// against the chain.
func (s *sim) reanchorChannel() error {
	r := s.rep
	ctx := s.ctx
	payeeD := keys.LabDeriver("payee three")
	c := summary.ExampleContract("sim re-anchor", contract.SchemaUsageV1, []string{exConsumer3}, []string{contract.DirEgress, contract.DirIngress})
	ch, err := keys.NewChannelID()
	if err != nil {
		return err
	}
	c.ChannelID = ch.String()
	c.EffectiveFrom = canon.FormatTime(s.clock.Now().Truncate(time.Minute))
	c.Pricing.RateScheduleRef = s.exRef
	c.Parties.Payee.IdentityKey = keys.PubKeyHex(payeeD.IdentityKey())
	qcfg := s.payeeCfg
	qcfg.Deriver = payeeD
	qcfg.Board = nil
	qcfg.Policy.AcceptContract = nil
	stateDir := filepath.Join(s.opt.Dir, "payee-reanchor")
	sv, err := station.NewServer(ctx, qcfg, stateDir)
	if err != nil {
		return err
	}
	defer sv.Close()
	if err := sv.Listen("127.0.0.1:0"); err != nil {
		return err
	}
	asked := 0
	pcfg := s.payerCfg
	pcfg.Contract = c
	pcfg.StatePath = filepath.Join(s.opt.Dir, "payer-reanchor.json")
	pcfg.Policy.Reanchor, pcfg.Policy.ReanchorCapPct = true, 100 // the cap is lifted: the simulation re-anchors a leg that is mostly unspent
	pcfg.Wallet = countingWallet{Wallet: pcfg.Wallet, n: &asked}
	payer, err := station.NewPayer(pcfg)
	if err != nil {
		return err
	}
	link, err := payer.Connect(ctx, sv.Addr())
	if err != nil {
		return err
	}
	defer link.Close()
	step := func() error {
		for i := 0; i < 2; i++ {
			sv.Step(ctx)
			if err := s.quiesce(link, sv); err != nil {
				return err
			}
			payer.Step(ctx)
			if err := s.quiesce(link, sv); err != nil {
				return err
			}
		}
		return nil
	}
	if err := step(); err != nil {
		return err
	}
	payee := func() *station.Station { return sv.Stations()[0] }
	pc, qc := map[string]uint64{}, map[string]uint64{}
	b := map[string]uint64{"tx": exTxBytes, "block": exBlockBytes, "subtree": exSubtreeBytes}
	var n uint64
	period := func() error {
		n++
		for _, side := range []struct {
			name string
			st   *station.Station
			cum  map[string]uint64
		}{{"payee", payee(), qc}, {"payer", payer, pc}} {
			w, err := s.usage(c, side.name+"-re", n, b, exIngressBytes, side.cum)
			if err != nil {
				return err
			}
			if err := s.ingest(side.st, c, w); err != nil {
				return err
			}
		}
		_, end, _ := summary.PeriodBounds(c, n)
		s.clock.Set(end.Add(3 * time.Second))
		return step()
	}
	r.line("")
	r.line("re-anchor channel %s: the payer answers each settle request with a re-anchor", c.ChannelID[:16])
	for len(payer.Info().Settlements) < 2 && n < 24 {
		if err := period(); err != nil {
			return err
		}
	}
	pi, qi := payer.Info(), payee().Info()
	two := len(pi.Settlements) == 2 && len(qi.Settlements) == 2
	for i := 0; two && i < 2; i++ {
		two = qi.Settlements[i].Reason == "reanchor" && pi.Settlements[i].Txid == qi.Settlements[i].Txid && pi.Settlements[i].Verified
	}
	if !r.check(two && pi.ActiveLeg == 3 && qi.ActiveLeg == 3, "two settlements by cooperative re-anchor",
		"after %d periods: %d settlements, both verified by the payer with SPV; leg 3 is active on both sides", n, len(qi.Settlements)) {
		return nil
	}
	l2, l3 := pi.Legs[1], pi.Legs[2]
	r.check(asked == 1 && l2.FundingTxid == qi.Settlements[0].Txid && l3.FundingTxid == qi.Settlements[1].Txid && l2.FundingVout == channel.ReanchorVout && l3.FundingVout == channel.ReanchorVout,
		"the wallet pays for one leg", "the wallet was asked %d time; leg 2 is output 1 of %s (%d sat) and leg 3 is output 1 of %s (%d sat)",
		asked, short(qi.Settlements[0].Txid), l2.DepositSat, short(qi.Settlements[1].Txid), l3.DepositSat)
	r.check(l3.DepositSat == exDeposit-2*300-qi.Settlements[1].Cumulative, "re-anchors conserve the deposit",
		"deposit %d = %d paid to the payee + 2 settlement fees of 300 + %d still in leg 3", exDeposit, qi.Settlements[1].Cumulative, l3.DepositSat)
	// One more period on leg 3, then the payer vanishes and the payee's
	// daemon is stopped: the operator claims.
	if err := period(); err != nil {
		return err
	}
	best := payee().Info()
	link.Close()
	sv.Close()
	ccfg := qcfg
	ccfg.StatePath = filepath.Join(stateDir, c.ChannelID+".json")
	claimer, err := station.Restore(ctx, ccfg)
	if err != nil {
		return err
	}
	cl, err := claimer.Claim(ctx)
	if err != nil {
		return err
	}
	// R308: the claim pays the settled floor. It takes the smallest
	// commitment held that covers it and returns the rest to the payer.
	var returned uint64
	for _, cr := range claimer.Info().Credits {
		if cr.Leg == 3 && cr.Sent {
			returned += cr.RefundSat
		}
	}
	if !r.check(cl.Settlement != nil && !cl.Waiting && cl.Settlement.Leg == 3 && cl.Settlement.Cumulative >= best.Floor && cl.Settlement.Cumulative <= best.BestCum &&
		cl.Settlement.Cumulative-returned == best.Floor && cl.Settlement.Reason == "claim",
		"the payee claims a leg the payer left", "leg 3 settled at the floor of %d sat: the smallest commitment held that covers it (cumulative %d sat; best %d sat), %d sat of unused credit returned to the payer",
		best.Floor, cl.Settlement.Cumulative, best.BestCum, returned) {
		return nil
	}
	pr, err := claimer.VerifySettlement(ctx, cl.Settlement.Txid)
	if err != nil {
		return err
	}
	again, err := claimer.Claim(ctx)
	r.check(err == nil && again.Settlement != nil && again.Settlement.Txid == cl.Settlement.Txid && len(claimer.Info().Settlements) == 3,
		"a second claim changes nothing", "txid %s at height %d (%d confirmations), claimed once", short(cl.Settlement.Txid), pr.BlockHeight, pr.Confirmations)
	// The audit holds no key: a state file, the schedules and the chain.
	for _, f := range []struct{ who, path string }{{"payee", ccfg.StatePath}} {
		rep, err := station.Audit(ctx, station.AuditConfig{StatePath: f.path, Schedules: qcfg.Schedules, Chain: s.client})
		if err != nil {
			return err
		}
		kinds := ""
		for _, l := range rep.Settlements {
			kinds += " " + l.Kind
		}
		r.check(rep.OK() && len(rep.Settlements) == 3 && rep.PaidSat == best.Floor && rep.ReturnedSat == returned && kinds == " reanchor reanchor commitment",
			"audit with no key", "from the %s's state file and the chain: %d settlements (%s) proven to depth %d, each leg spending the one before, %d sat paid (%d returned) against %d sat metered through %d signed periods; findings %v",
			f.who, len(rep.Settlements), kinds[1:], rep.Depth, rep.PaidSat, rep.ReturnedSat, rep.FloorSat, rep.Periods, rep.Findings)
		if len(rep.Settlements) < 2 || rep.Settlements[1].Period == 0 {
			continue
		}
		line := rep.Settlements[1]
		proof, err := station.AuditProve(f.path, qcfg.Schedules, line.Period, leaf.DirEgress)
		if err != nil {
			return err
		}
		la, err := station.AuditLeaf(ctx, s.client, c, line.Txid, proof)
		r.check(err == nil && la != nil && la.UsageRoot == line.UsageRoot, "a leaf audited against a re-anchor",
			"period %d: one leaf proven against the usage root in re-anchor %s alone (%v)", line.Period, short(line.Txid), err)
	}
	return nil
}

// countingWallet counts how often a wallet is asked for coin.
type countingWallet struct {
	station.Wallet
	n *int
}

func (w countingWallet) Inputs(ctx context.Context, sats uint64) ([]settle.WalletInput, *script.Script, error) {
	*w.n++
	return w.Wallet.Inputs(ctx, sats)
}
