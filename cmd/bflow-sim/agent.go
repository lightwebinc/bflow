package main

import (
	"fmt"
	"strings"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/station"
	"github.com/lightwebinc/bflow/internal/summary"
)

// agentRun is bound mode's verify-only edge agent beside the payee: its own
// copy of the listener's usage records, the payee's tee over loopback, its
// own gate and feed. It holds no private key.
type agentRun struct {
	s          *sim
	ag         *station.Agent
	board      *enforce.Board
	periods    int
	agreements int
	mismatches []string
}

func startAgent(s *sim, c *contract.Contract) (*agentRun, error) {
	pinned, err := keys.ParsePubKeyHex(keys.PubKeyHex(keys.LabKey("payee").PubKey())) // configured, through the strict gate
	if err != nil {
		return nil, err
	}
	ch, err := c.Channel()
	if err != nil {
		return nil, err
	}
	tee, err := station.NewTeeClient(strings.TrimPrefix(s.teeURL, "http://"))
	if err != nil {
		return nil, err
	}
	board := enforce.NewBoard(enforce.Throttle{BytesPerSecond: exThrottleBps, PacketsPerSecond: 10}, s.clock.Now)
	if _, err := s.serve(board.Handler()); err != nil {
		return nil, err
	}
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	ag, err := station.NewAgent(station.AgentConfig{
		Payee: pinned, Channel: ch, Schedules: map[string]*summary.Schedule{ref: ex}, Tee: tee, Board: board,
		Now: s.clock.Now, Grace: exGrace, Tracker: s.client,
		Log: func(e station.Event) {
			if s.opt.Verbose {
				fmt.Fprintf(s.opt.Out, "  [%s agent %s] %-20s %s\n", e.At, c.ChannelID[:8], e.Kind, e.Detail)
			}
		},
	})
	if err != nil {
		return nil, err
	}
	a := &agentRun{s: s, ag: ag, board: board}
	return a, ag.Follow(s.ctx)
}

func (a *agentRun) stop() {}

func (a *agentRun) ingest(c *contract.Contract, w *meter.UsageWire) error {
	r, ok, err := meter.UsageRecordConfig{Contract: c, EdgeID: exEdge}.Map(w, 0)
	if err != nil || !ok {
		return fmt.Errorf("agent map: %v", err)
	}
	return a.ag.Ingest(r)
}

// follow reads the tee and compares the agent's view with the payee's: the
// same reconciled summary, the same best commitment, the same gate action.
func (a *agentRun) follow() error {
	if err := a.ag.Follow(a.s.ctx); err != nil {
		return err
	}
	a.periods++
	ai, qi := a.ag.Info(), a.s.payeeInfo()
	ah, _ := a.ag.Reconciled(ai.Reconciled)
	qh, _ := a.s.payeeStation().Reconciled(qi.Reconciled)
	if ai.Reconciled != qi.Reconciled || ah != qh || ai.BestCum != qi.BestCum || ai.BestSeq != qi.BestSeq || ai.ActiveLeg != qi.ActiveLeg ||
		ai.Gate == nil || qi.Gate == nil || ai.Gate.Action != qi.Gate.Action {
		m := fmt.Sprintf("agent reconciled %d best %d/%d leg %d gate %v; payee reconciled %d best %d/%d leg %d gate %v",
			ai.Reconciled, ai.BestSeq, ai.BestCum, ai.ActiveLeg, gateOf(ai.Gate), qi.Reconciled, qi.BestSeq, qi.BestCum, qi.ActiveLeg, gateOf(qi.Gate))
		a.mismatches = append(a.mismatches, m)
		return fmt.Errorf("%s", m)
	}
	a.agreements++
	return nil
}

func gateOf(st *enforce.Status) string {
	if st == nil {
		return "none"
	}
	return string(st.State) + "/" + string(st.Action)
}

// retarget follows the payee's new tee after a restart.
func (a *agentRun) retarget(sv *station.Server) {
	addr, err := a.s.serve(sv.TeeHandler())
	if err != nil {
		return
	}
	tee, err := station.NewTeeClient(addr)
	if err != nil {
		return
	}
	a.s.teeURL = "http://" + addr
	a.ag.SetTee(tee)
}

// compare records the agent's invariants, then runs a control outage: the
// tee is cut, the gate holds its last state for one credit window (a v3
// contract), then
// throttles (never drops), and recovers at once when the tee returns.
func (a *agentRun) compare() error {
	r := a.s.rep
	ai := a.ag.Info()
	refused := 0
	for _, v := range ai.Refused {
		refused += int(v)
	}
	r.check(len(a.mismatches) == 0 && a.agreements == a.periods && refused == 0, "verify-only agent agrees",
		"%d of %d periods: the agent, holding no private key, verified every envelope, descriptor and commitment from public keys and reached the payee's reconciled summary, best commitment and gate (refusals %d)",
		a.agreements, a.periods, refused)
	s := a.s
	c := s.payer.Contract()
	period := time.Duration(c.Settlement.IntervalSec) * time.Second
	start := s.clock.Now()
	a.ag.SetTee(station.CutTee{})
	s.clock.Set(start.Add(period + period/2))
	_ = a.ag.Follow(s.ctx)
	held := a.ag.Info().Gate
	s.clock.Set(start.Add(2*period + period/2))
	_ = a.ag.Follow(s.ctx)
	late := a.ag.Info().Gate
	tee, err := station.NewTeeClient(strings.TrimPrefix(s.teeURL, "http://"))
	if err != nil {
		return err
	}
	a.ag.SetTee(tee)
	if err := a.ag.Follow(s.ctx); err != nil {
		return err
	}
	back := a.ag.Info().Gate
	r.check(held.Stale && held.Action == enforce.ActionFunded && late.Stale && late.Action == enforce.ActionThrottled &&
		late.State == enforce.StateFunded && !back.Stale && back.Action == enforce.ActionFunded,
		"fail functional at the agent", "tee cut: after %s held %s (stale), after %s %s (%s, never dropped); tee back: %s",
		period+period/2, held.Action, 2*period+period/2, late.Action, late.Reason, back.Action)
	return nil
}
