package station

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/lane"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/summary"
)

// switchChain is a Chain that can be taken down: every call fails while
// down (a chain or header-source outage).
type switchChain struct {
	Chain
	down atomic.Bool
}

var errDown = errors.New("lab: chain unreachable (injected)")

func (c *switchChain) CurrentHeight(ctx context.Context) (uint32, error) {
	if c.down.Load() {
		return 0, errDown
	}
	return c.Chain.CurrentHeight(ctx)
}

func (c *switchChain) IsValidRootForHeight(ctx context.Context, root *chainhash.Hash, h uint32) (bool, error) {
	if c.down.Load() {
		return false, errDown
	}
	return c.Chain.IsValidRootForHeight(ctx, root, h)
}

func (c *switchChain) AtomicBEEF(ctx context.Context, txid chainhash.Hash) ([]byte, error) {
	if c.down.Load() {
		return nil, errDown
	}
	return c.Chain.AtomicBEEF(ctx, txid)
}

func (c *switchChain) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	if c.down.Load() {
		return chainhash.Hash{}, errDown
	}
	return c.Chain.Submit(ctx, raw)
}

// lastCommitmentBody is the body of the last COMMITMENT on the payee's tee
// (the world-readable GET /v1/tee serves it).
func lastCommitmentBody(t *testing.T, q *Station) []byte {
	t.Helper()
	var body []byte
	for _, rec := range q.Tee(0, 0).Records {
		if rec.Kind != teeEnv {
			continue
		}
		if e, err := lane.Decode(rec.Data, 0); err == nil && e.Type == channel.TypeCommitment {
			body = e.Body
		}
	}
	if body == nil {
		t.Fatal("no commitment on the tee")
	}
	return body
}

func countEvents(st *Station, kind, substr string) int {
	n := 0
	for _, e := range st.Events() {
		if e.Kind == kind && strings.Contains(e.Detail, substr) {
			n++
		}
	}
	return n
}

// TestForgedResendCannotHijackLane: an accepted COMMITMENT re-wrapped in an
// envelope that names the payer but is signed by someone else, with a huge
// lane_seq, reaches Accept's exact-duplicate path. It must not move the
// payer's lane window, take the station's connection or earn a reply; and a
// re-wrap naming its real signer is refused before Accept. The honest payer
// carries on funded. (Review finding: the duplicate short-circuit was read
// as "payer_sig verified".) On the plain lane: on BRC-103 the lane refuses
// these envelopes first (TestSessionForgeryStopsAtLane).
func TestForgedResendCannotHijackLane(t *testing.T) {
	r := newRig(t, nil)
	r.plain()
	r.start()
	r.period(1, 2_000_000, 10_000)
	q := r.payee()
	ch := q.Channel()
	body := lastCommitmentBody(t, q)
	q.mu.Lock()
	connBefore := q.conn
	q.mu.Unlock()
	winBefore := q.replay.State()
	refusedBefore := countEvents(q, "lane_refused", "envelope signature")
	senderBefore := countEvents(q, "lane_refused", "sender is not the payer")

	c, err := lane.Dial(r.ctx, r.sv.Addr(), lane.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	for _, claimPayer := range []bool{true, false} {
		e, err := lane.Seal(lane.DeriverSigner{D: keys.LabDeriver("mallory")}, ch, channel.TypeCommitment, lane.MaxSeqStep, r.clock.Now(), body)
		if err != nil {
			t.Fatal(err)
		}
		if claimPayer {
			e.Sender = keys.PubKeyHex(keys.LabKey("payer").PubKey())
		}
		if err := c.Send(e); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && (countEvents(q, "lane_refused", "envelope signature") == refusedBefore || countEvents(q, "lane_refused", "sender is not the payer") == senderBefore) {
		time.Sleep(10 * time.Millisecond)
	}
	c.Close()
	if countEvents(q, "lane_refused", "envelope signature") != refusedBefore+1 || countEvents(q, "lane_refused", "sender is not the payer") != senderBefore+1 {
		t.Fatalf("forged resends not refused: %v", q.Events())
	}
	q.mu.Lock()
	hijacked := q.conn != connBefore
	q.mu.Unlock()
	if hijacked {
		t.Fatal("a forged resend took the station's send connection")
	}
	for k, w := range q.replay.State() {
		if w.LastSeq != winBefore[k].LastSeq {
			t.Fatalf("a forged resend moved window %s from %d to %d", k[:8], winBefore[k].LastSeq, w.LastSeq)
		}
	}
	for n := uint64(2); n <= 4; n++ {
		r.period(n, 2_000_000, 10_000)
	}
	qi := q.Info()
	if qi.Reconciled != 4 || qi.Gate.Action != enforce.ActionFunded || qi.BestSeq < 4 {
		t.Fatalf("honest payer after the forgeries: %+v", qi)
	}
}

// TestAgentAfterRingWrap: an agent that starts after the payee's tee ring
// dropped the contract binds it from the pinned header, puts its gate on
// the board, reports ErrTeeWrapped (never a silent nil), and holds it
// throttled (never funded: it has no verified history, R305), never
// dropped. It counts as settled, so it does not hold its process's feed.
func TestAgentAfterRingWrap(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	for n := uint64(1); n <= 3; n++ {
		r.period(n, 2_000_000, 9_990)
	}
	q := r.payee()
	recs := q.Tee(0, 0).Records
	cut := recs[len(recs)/2].I
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	board := enforce.NewBoard(enforce.Throttle{}, r.clock.Now)
	ag, err := NewAgent(AgentConfig{Payee: keys.LabKey("payee").PubKey(), Channel: q.Channel(), Schedules: map[string]*summary.Schedule{ref: ex},
		Tee: &wrappedTee{st: q, cut: cut}, Board: board, Now: r.clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	err = ag.Follow(r.ctx)
	if !errors.Is(err, ErrTeeWrapped) {
		t.Fatalf("follow after the ring wrapped: %v", err)
	}
	ai := ag.Info()
	if !ai.Following || board.Gate(q.Channel().String()) == nil {
		t.Fatalf("the pinned header did not bind the contract or board the gate: %+v %v", ai, ag.Events())
	}
	if got := board.Feed().Subjects[subject].State; got != enforce.ActionThrottled {
		t.Fatalf("a cold-wrapped subject reads %q, want throttled", got)
	}
	if st := board.Gate(q.Channel().String()).Status(); st.Reason != enforce.ReasonResync {
		t.Fatalf("reason %q", st.Reason)
	}
	if !ag.Settled() || ag.CaughtUp() {
		t.Fatalf("settled %v, caught up %v", ag.Settled(), ag.CaughtUp())
	}
	r.clock.Set(r.clock.Now().Add(10 * time.Minute))
	if err := ag.Follow(r.ctx); !errors.Is(err, ErrTeeWrapped) {
		t.Fatalf("second follow: %v", err)
	}
	if got := board.Feed().Subjects[subject].State; got != enforce.ActionThrottled {
		t.Fatalf("a wrapped agent past its credit window reads %q, want throttled", got)
	}
}

// wrappedTee serves a station's tee as if its ring had dropped every record
// up to cut (the pinned header included, as Station.Tee serves it then).
type wrappedTee struct {
	st  *Station
	cut uint64
}

func (w *wrappedTee) Tee(_ context.Context, ch string, since uint64) (*TeeResponse, error) {
	resp := w.st.Tee(max(since, w.cut), 0)
	resp.First = w.cut + 1
	if resp.First > since+1 {
		w.st.mu.Lock()
		resp.Pinned = w.st.pinnedLocked()
		w.st.mu.Unlock()
	}
	return &resp, nil
}

// TestRestoreDuringChainOutage: both stations restart while the chain is
// unreachable (their SPV checks replay against the journalled answers). A
// channel whose journal predates the recorded answers does not restore
// then; it does not stop the server: its gate is held on the snapshot, its
// channel id is refused, and it is restored on retry once the chain is back.
func TestRestoreDuringChainOutage(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	sw := &switchChain{Chain: r.client}
	r.qcfg.Chain, r.pcfg.Chain = sw, sw
	r.start()
	for n := uint64(1); n <= 2; n++ {
		r.period(n, 2_000_000, 9_990)
	}
	q := r.payee()
	chID := q.Channel().String()
	want := q.Info()
	r.link.Close()
	r.sv.Close()
	sw.down.Store(true)
	dir := filepath.Join(r.dir, "payee")
	sv, err := NewServer(r.ctx, r.qcfg, dir)
	if err != nil {
		t.Fatal(err)
	}
	if f := sv.Failed(); len(f) != 0 || sv.Station(chID) == nil || sv.Station(chID).Info().BestCum != want.BestCum {
		t.Fatalf("payee restore with the chain down: failed %v", f)
	}
	sv.Close()
	if _, err := Restore(r.ctx, r.pcfg); err != nil {
		t.Fatalf("payer restore with the chain down: %v", err)
	}

	// An older journal: no recorded answers, so the SPV checks need the chain.
	path := filepath.Join(dir, chID+".json")
	stripProofs(t, path)
	r.board.Remove(chID)
	sv, err = NewServer(r.ctx, r.qcfg, dir)
	if err != nil {
		t.Fatalf("one channel's failed restore stopped the server: %v", err)
	}
	defer sv.Close()
	f := sv.Failed()
	if len(f) != 1 || !strings.Contains(f[chID], ErrRetry.Error()) || strings.Contains(f[chID], ErrState.Error()) {
		t.Fatalf("failed restores %v, want %s retryable", f, chID[:8])
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("state file: %v", err)
	}
	if g := r.board.Gate(chID); g == nil || g.Status().Action != enforce.ActionFunded {
		t.Fatalf("gate not held on the snapshot: %v", g)
	}
	if err := sv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	sw.down.Store(false)
	r.clock.Set(r.clock.Now().Add(time.Minute))
	sv.Sweep(r.ctx)
	if f := sv.Failed(); len(f) != 0 || sv.Station(chID) == nil || sv.Station(chID).Info().BestCum != want.BestCum {
		t.Fatalf("after the retry: failed %v", f)
	}
}

// stripProofs removes the recorded SPV answers from a state file's journal.
func stripProofs(t *testing.T, path string) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var sf map[string]json.RawMessage
	if err := json.Unmarshal(b, &sf); err != nil {
		t.Fatal(err)
	}
	var ops []map[string]json.RawMessage
	if err := json.Unmarshal(sf["ops"], &ops); err != nil {
		t.Fatal(err)
	}
	stripped := 0
	for _, o := range ops {
		if _, ok := o["p"]; ok {
			delete(o, "p")
			stripped++
		}
	}
	if stripped == 0 {
		t.Fatal("no recorded SPV answers in the journal")
	}
	if sf["ops"], err = json.Marshal(ops); err != nil {
		t.Fatal(err)
	}
	if b, err = json.Marshal(sf); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// TestNoCounterSignatureWithoutTip: the payee never counter-signs a refund
// while its chain tip is unknown; the payer resends CHANNEL_OPEN and the
// leg opens once the tip is readable.
func TestNoCounterSignatureWithoutTip(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	sw := &switchChain{Chain: r.client}
	r.qcfg.Chain = sw
	sw.down.Store(true)
	r.start()
	q := r.payee()
	if countEvents(q, "refund_countersigned", "") != 0 || countEvents(q, "open_deferred", "") == 0 {
		t.Fatalf("with no tip: %v", q.Events())
	}
	sw.down.Store(false)
	r.step()
	if countEvents(q, "refund_countersigned", "") != 1 {
		t.Fatalf("after the tip came back: %v", q.Events())
	}
	r.period(1, 2_000_000, 10_000)
	if qi := q.Info(); qi.ActiveLeg != 1 || qi.BestSeq < 2 || qi.Gate.Action != enforce.ActionFunded {
		t.Fatalf("channel after the deferred open: %+v", qi)
	}
}

// TestAcceptWaitsForDurability: while the payee cannot write its state
// file, an accepted commitment is not answered and the gate does not move;
// once a save succeeds the payer's resend is answered.
func TestAcceptWaitsForDurability(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	r := newRig(t, nil)
	r.start()
	r.period(1, 2_000_000, 10_000)
	q := r.payee()
	dir := filepath.Join(r.dir, "payee")
	before := q.Info()
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	r.period(2, 2_000_000, 10_000)
	qi, pi := q.Info(), r.payer.Info()
	if !qi.SaveFailing || qi.Results[channel.ResultAccepted] != before.Results[channel.ResultAccepted] || !pi.Pending {
		t.Fatalf("while saves fail: payee %+v payer pending %v", qi, pi.Pending)
	}
	if countEvents(q, "error", "accepted but not saved") == 0 {
		t.Fatalf("no durability event: %v", q.Events())
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	r.step()
	r.step()
	qi, pi = q.Info(), r.payer.Info()
	if qi.SaveFailing || qi.Results[channel.ResultAccepted] <= before.Results[channel.ResultAccepted] || pi.Pending || qi.Gate.Action != enforce.ActionFunded {
		t.Fatalf("after saves recover: payee %+v payer %+v", qi, pi)
	}
}

// proposeAs sends a CONTRACT_PROPOSE for c signed by the lab key label on
// a fresh connection, authenticated as label, and returns the reply:
// "accept", or the reject reason.
func proposeAs(t *testing.T, r *rig, label string, c *contract.Contract) string {
	t.Helper()
	pb, err := contract.Propose(c)
	if err != nil {
		t.Fatal(err)
	}
	b, err := pb.Encode()
	if err != nil {
		t.Fatal(err)
	}
	ch, err := c.Channel()
	if err != nil {
		t.Fatal(err)
	}
	conn, err := dialAs(r, keys.LabDeriver(label))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	e, err := lane.Seal(lane.DeriverSigner{D: keys.LabDeriver(label)}, ch, contract.TypePropose, 1, r.clock.Now(), b)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Send(e); err != nil {
		t.Fatal(err)
	}
	type reply struct {
		e   *lane.Envelope
		err error
	}
	got := make(chan reply, 1)
	go func() {
		re, _, err := conn.Recv()
		got <- reply{re, err}
	}()
	select {
	case rp := <-got:
		if rp.err != nil {
			t.Fatalf("recv: %v", rp.err)
		}
		switch rp.e.Type {
		case contract.TypeAccept:
			return "accept"
		case contract.TypeReject:
			rb, err := contract.DecodeReject(rp.e.Body)
			if err != nil {
				t.Fatal(err)
			}
			return rb.Reason
		}
		return rp.e.Type
	case <-time.After(5 * time.Second):
		t.Fatal("no reply to the proposal")
	}
	return ""
}

// floodContract is a proposal by the lab key payer on the channel seeded by
// label, for subj.
func floodContract(payer, label, subj string) *contract.Contract {
	c := summary.ExampleContract("flood "+label, contract.SchemaUsageV1, []string{subj}, []string{contract.DirEgress, contract.DirIngress})
	c.Parties.Payer.IdentityKey = keys.PubKeyHex(keys.LabDeriver(payer).IdentityKey())
	return c
}

// TestProposalAdmission: unauthenticated proposers cannot make a payee
// hold unbounded state (unfunded contracts are capped per server and per
// payer, and expire), an unfunded contract names no subject in the feed,
// another payer's subject is refused, and a gateway-v1 subject must be the
// payer's own key.
func TestProposalAdmission(t *testing.T) {
	r := newRig(t, nil)
	r.qcfg.Limits = Limits{MaxUnfunded: 3, UnfundedTTL: time.Minute}
	r.start()
	payeeCh := r.payee().Channel().String()
	if got := proposeAs(t, r, "mallory", floodContract("mallory", "m0", subject)); got != "subject_held" {
		t.Fatalf("another payer's subject: %s", got)
	}
	bgw := summary.ExampleContract("bgw squat", contract.SchemaBgwV1, []string{keys.PubKeyHex(keys.LabKey("victim").PubKey())}, []string{contract.DirEgress})
	bgw.Parties.Payer.IdentityKey = keys.PubKeyHex(keys.LabDeriver("mallory").IdentityKey())
	if got := proposeAs(t, r, "mallory", bgw); got != "subject_not_payer" {
		t.Fatalf("gateway-v1 subject of another key: %s", got)
	}
	for i := 0; i < 2; i++ {
		if got := proposeAs(t, r, "flood-a", floodContract("flood-a", fmt.Sprintf("a%d", i), fmt.Sprintf("cu_flood_a%d", i))); got != "accept" {
			t.Fatalf("proposal a%d: %s", i, got)
		}
	}
	if got := proposeAs(t, r, "flood-a", floodContract("flood-a", "a2", "cu_flood_a2")); got != "too_many_unfunded_for_payer" {
		t.Fatalf("third unfunded for one payer: %s", got)
	}
	if got := proposeAs(t, r, "flood-b", floodContract("flood-b", "b0", "cu_flood_b0")); got != "accept" {
		t.Fatalf("proposal b0: %s", got)
	}
	if got := proposeAs(t, r, "flood-c", floodContract("flood-c", "c0", "cu_flood_c0")); got != "too_many_unfunded" {
		t.Fatalf("past the server's unfunded bound: %s", got)
	}
	f := r.board.Feed()
	if len(f.Subjects) != 1 || len(f.Payers) != 1 {
		t.Fatalf("unfunded contracts reached the feed: %+v", f.Subjects)
	}
	if n := len(r.sv.Stations()); n != 4 {
		t.Fatalf("%d stations", n)
	}
	r.clock.Set(r.clock.Now().Add(2 * time.Minute))
	r.sv.Sweep(r.ctx)
	sts := r.sv.Stations()
	if len(sts) != 1 || sts[0].Channel().String() != payeeCh {
		t.Fatalf("after expiry: %d stations", len(sts))
	}
	files, _ := filepath.Glob(filepath.Join(r.dir, "payee", "*.json"))
	if len(files) != 1 {
		t.Fatalf("state files after expiry: %v", files)
	}
	if got := proposeAs(t, r, "flood-c", floodContract("flood-c", "c1", "cu_flood_c1")); got != "accept" {
		t.Fatalf("after expiry: %s", got)
	}
}

// TestCounterProposalPolicy: by default a payer refuses a counter that
// changes pricing; an explicit policy takes a listed schedule; a counter
// that changes the parties is refused whatever the policy.
func TestCounterProposalPolicy(t *testing.T) {
	t.Parallel()
	ex := summary.ExampleSchedule()
	exRef, _ := ex.Ref()
	alt := &summary.Schedule{Prices: map[string]summary.Price{"egress.bytes": {Per: 1000, Sat: 2}}, Rounding: summary.RoundingCeil, Schema: summary.SchemaRates}
	altRef, _ := alt.Ref()
	for _, tc := range []struct {
		name        string
		policy      func(p, c *contract.Contract) bool
		changeParty bool
		wantStatus  string
	}{
		{"default refuses a pricing change", nil, false, StatusRejected},
		{"listed schedule accepted", AcceptScheduleCounter(exRef), false, StatusAccepted},
		{"parties never negotiable", func(p, c *contract.Contract) bool { return true }, true, StatusRejected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t, func(c *contract.Contract) { c.Pricing.RateScheduleRef = altRef })
			r.pcfg.Schedules = map[string]*summary.Schedule{exRef: ex, altRef: alt}
			r.pcfg.Policy.AcceptCounter = tc.policy
			changeParty := tc.changeParty
			r.qcfg.Policy.AcceptContract = func(c *contract.Contract) (string, *contract.Contract) {
				if c.Pricing.RateScheduleRef == exRef {
					return "", nil
				}
				counter := *c
				counter.Pricing.RateScheduleRef = exRef
				if changeParty {
					counter.Parties.Payee.Role = "router"
				}
				return "rate_schedule_not_held", &counter
			}
			r.start()
			if got := r.payer.Info().Status; got != tc.wantStatus {
				t.Fatalf("status %s, want %s: %v", got, tc.wantStatus, r.payer.Events())
			}
		})
	}
}

// TestUnfundedNeverEscalates: a contract that is accepted but never funded
// keeps its gate funded and off the board, and never reaches the durable
// path, however long its payer's usage runs unpaid.
func TestUnfundedNeverEscalates(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	esc := &enforce.RecordEscalator{}
	r.qcfg.Escalator = esc
	r.pcfg.Wallet = brokeWallet{}
	r.start()
	q := r.payee()
	for n := uint64(1); n <= 6; n++ {
		r.period(n, 2_000_000, 10_000)
	}
	if qi := q.Info(); qi.Owed == 0 || qi.Gate.State != enforce.StateFunded || qi.Gate.Escalated || r.board.Gate(qi.Channel) != nil {
		t.Fatalf("unfunded channel's gate: %+v on board %v", qi.Gate, r.board.Gate(qi.Channel) != nil)
	}
	if n := countEvents(q, "gate", ""); n != 0 {
		t.Fatalf("unfunded gate moved: %v", q.Events())
	}
}

// brokeWallet has no coins: the payer proposes but never funds a leg.
type brokeWallet struct{}

func (brokeWallet) Inputs(context.Context, uint64) ([]settle.WalletInput, *script.Script, error) {
	return nil, nil, errors.New("lab: wallet empty (injected)")
}

// TestExhaustedKeyWindowHoldsThenThrottles (design 3.12 R11, design decision
// F8): an agent whose payee key window is exhausted (here the key holder
// pushes no window after the first) cannot verify payment. It evaluates
// nothing, not even its last verified best against its own growing meter,
// so a drop contract is never dropped for it: the gate holds funded until
// the control input reads stale, holds one credit window more, then
// throttles, and stays throttled, never dropped.
func TestExhaustedKeyWindowHoldsThenThrottles(t *testing.T) {
	t.Parallel()
	r := newRig(t, func(c *contract.Contract) { c.Enforcement.LapseAction = contract.LapseDrop })
	r.qcfg.Policy.KeyWindow = 4
	r.start()
	q := r.payee()
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	period := time.Duration(r.c.Settlement.IntervalSec) * time.Second
	staleAfter := 4 * period
	credit := enforce.TermsOf(r.c).CreditWindow()
	board := enforce.NewBoard(enforce.Throttle{}, r.clock.Now)
	ag, err := NewAgent(AgentConfig{Payee: keys.LabKey("payee").PubKey(), Channel: q.Channel(), Schedules: map[string]*summary.Schedule{ref: ex},
		Tee: &firstWindowTee{st: q}, Board: board, Now: r.clock.Now, StaleAfter: staleAfter})
	if err != nil {
		t.Fatal(err)
	}
	var lastSeen time.Time // the last follow that saw the control input whole
	gapAt, wouldLapse := time.Time{}, false
	for n := uint64(1); n <= 16; n++ {
		r.period(n, 2_000_000, 10_000)
		c := r.payer.Contract()
		ps, pe, _ := summary.PeriodBounds(c, n)
		w := &meter.UsageWire{
			ConsumerID: subject, EdgeID: "lab-edge-1", Bytes: 2_000_000, BytesTotal: r.cum["payee"], Epoch: 1,
			RecordID: fmt.Sprintf("payee-%d", n), PeriodStart: canon.FormatTime(ps), PeriodEnd: canon.FormatTime(pe),
			Classes: map[string]meter.ClassVolume{"tx": {Bytes: 2_000_000}},
		}
		rd, _, err := meter.UsageRecordConfig{Contract: c, EdgeID: "lab-edge-1"}.Map(w, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := ag.Ingest(rd); err != nil {
			t.Fatal(err)
		}
		if err := ag.Follow(r.ctx); err != nil {
			t.Fatal(err)
		}
		now := r.clock.Now()
		ai, qi := ag.Info(), q.Info()
		if ai.Gate == nil {
			continue
		}
		if ai.BestSeq == qi.BestSeq {
			lastSeen = now
			continue
		}
		if gapAt.IsZero() {
			gapAt = now
		}
		if qi.Gate != nil && ai.BestCum < qi.Gate.Inputs.OwedSat+qi.Gate.Inputs.LookaheadSat {
			wouldLapse = true // the frozen best no longer covers the meter
		}
		st := ai.Gate
		if st.Action == enforce.ActionDropped || st.State != enforce.StateFunded {
			t.Fatalf("period %d: an exhausted key window moved the gate to %s/%s (%s)", n, st.State, st.Action, st.Reason)
		}
		switch age := now.Sub(lastSeen); {
		case age <= staleAfter+credit:
			if st.Action != enforce.ActionFunded {
				t.Fatalf("period %d: %v after the last whole follow, within stale-after plus one credit window, the gate reads %s", n, age, st.Action)
			}
		default:
			if st.Action != enforce.ActionThrottled || st.Reason != enforce.ReasonControlStale {
				t.Fatalf("period %d: %v after the last whole follow the gate reads %s (%s), want throttled (control_stale)", n, age, st.Action, st.Reason)
			}
		}
	}
	if gapAt.IsZero() {
		t.Fatal("the agent's key window never ran out")
	}
	if !wouldLapse {
		t.Fatal("the frozen best always covered the meter; the test does not tell holding from evaluating")
	}
	if got := ag.Info().Gate; got.Action != enforce.ActionThrottled {
		t.Fatalf("at the end the gate reads %s, want throttled", got.Action)
	}
}

// firstWindowTee serves a station's tee without any settlement key window
// after the first: a key holder that stopped pushing keys.
type firstWindowTee struct {
	st    *Station
	first uint64
}

func (f *firstWindowTee) Tee(_ context.Context, _ string, since uint64) (*TeeResponse, error) {
	resp := f.st.Tee(since, 0)
	recs := make([]TeeRecord, 0, len(resp.Records))
	for _, rec := range resp.Records {
		if rec.Kind == teeDesc && strings.Contains(string(rec.Data), lane.TypeKeyWindow) {
			if f.first != 0 && rec.I != f.first {
				continue
			}
			f.first = rec.I
		}
		recs = append(recs, rec)
	}
	resp.Records = recs
	return &resp, nil
}
