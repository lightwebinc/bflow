package station

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/summary"
)

// newTestAgent is a verify-only agent for the rig's channel on tee src.
func (r *rig) newTestAgent(src TeeSource) *Agent {
	r.t.Helper()
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	ag, err := NewAgent(AgentConfig{Payee: keys.LabKey("payee").PubKey(), Channel: r.payee().Channel(),
		Schedules: map[string]*summary.Schedule{ref: ex}, Tee: src, Tracker: r.client, Now: r.clock.Now})
	if err != nil {
		r.t.Fatal(err)
	}
	return ag
}

// stationTee reads a station's tee directly, paged as the HTTP tee is.
type stationTee struct {
	st    *Station
	strip bool // drop each record's tip (the negative control)
}

func (s stationTee) Tee(_ context.Context, _ string, since uint64) (*TeeResponse, error) {
	resp := s.st.Tee(since, 0)
	if s.strip {
		for i := range resp.Records {
			resp.Records[i].H = 0
		}
	}
	return &resp, nil
}

// TestAgentReadsWholeHistory (R306): the payee's tee is complete, so an
// agent started long after the channel began (here after leg 1 settled and
// past both legs' refund lock times) reads it from record 1, judges each
// commitment's refund window at the tip the payee judged it at, and ends
// where the payee is: the same reconciled period, the same best, nothing
// refused. Without the records' tips (the control) it refuses the history
// as past the refund window.
func TestAgentReadsWholeHistory(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	n := r.rolled(false)
	for k := n; k < n+2; k++ {
		r.period(k, 2_000_000, 10_000)
	}
	q := r.payee()
	if got := q.tee.count(); got < 20 {
		t.Fatalf("tee holds %d records", got)
	}
	h, err := r.client.CurrentHeight(r.ctx)
	if err != nil {
		t.Fatal(err)
	}
	lock := r.payer.Info().Legs[1].RefundLockTime
	r.mineN(int(lock-h) + 2)

	ag := r.newTestAgent(stationTee{st: q})
	if err := ag.Follow(r.ctx); err != nil {
		t.Fatal(err)
	}
	ai := ag.Info()
	best := q.payee.Best()
	if !ag.CaughtUp() || ai.Reconciled != q.rec.Last() || ai.BestSeq != best.Commitment.Seq || ai.BestCum != best.Commitment.CumulativeSat || ai.ActiveLeg != 2 {
		t.Fatalf("agent %+v, payee reconciled %d best %d/%d", ai, q.rec.Last(), best.Commitment.Seq, best.Commitment.CumulativeSat)
	}
	if len(ai.Refused) != 0 {
		t.Fatalf("history refused: %v %v", ai.Refused, ag.Events())
	}
	if got, ok := ag.payee.Net(1); !ok || got == 0 {
		t.Fatalf("leg 1 not settled in the agent: %d %v", got, ok)
	}

	ctl := r.newTestAgent(stationTee{st: q, strip: true})
	_ = ctl.Follow(r.ctx)
	if ctl.Info().Refused[channel.Reason(channel.ErrLegRefundWindow)] == 0 {
		t.Fatalf("the control (no tips) refused nothing: %v", ctl.Info().Refused)
	}
}

// TestTeeLogRestore (R306): a payee's tee is its own file beside its state
// and comes back whole across a restart, numbered on; a last line a crash
// cut short is trimmed; a missing log refuses the restore.
func TestTeeLogRestore(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	for k := uint64(1); k <= 2; k++ {
		r.period(k, 2_000_000, 10_000)
	}
	before := r.payee().Tee(0, 0).Records
	path := teePath(r.payeeState())
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(`{"i":999,"kind":"env","da`); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	r.restart()
	q := r.payee()
	after := q.Tee(0, 0).Records
	if len(after) < len(before) {
		t.Fatalf("%d records after the restart, %d before", len(after), len(before))
	}
	for i := range before {
		if after[i].I != before[i].I || after[i].H != before[i].H || !bytes.Equal(after[i].Data, before[i].Data) {
			t.Fatalf("record %d differs after the restart", i+1)
		}
	}
	r.period(3, 2_000_000, 10_000)
	all := q.Tee(0, 0).Records
	for i, rec := range all {
		if rec.I != uint64(i)+1 {
			t.Fatalf("record %d numbered %d", i+1, rec.I)
		}
	}
	if len(all) <= len(before) {
		t.Fatal("nothing teed after the restart")
	}
	ag := r.newTestAgent(stationTee{st: q})
	if err := ag.Follow(r.ctx); err != nil || ag.Info().Reconciled != q.rec.Last() || len(ag.Info().Refused) != 0 {
		t.Fatalf("agent after the restart: %v %+v", err, ag.Info())
	}

	r.link.Close()
	r.sv.Close()
	if err := os.Rename(path, path+".gone"); err != nil {
		t.Fatal(err)
	}
	c := r.qcfg
	c.StatePath = r.payeeState()
	if _, err := Restore(r.ctx, c); !errors.Is(err, ErrState) {
		t.Fatalf("restore without the tee log: %v", err)
	}
}

// TestTeeLogPages: the log reads back in pages from any point, from the file
// and from records not yet flushed, and reopens to the same records; a
// record out of order refuses the open.
func TestTeeLogPages(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "c.json.tee")
	tl := newTeeLog(path)
	mem := newTeeLog("")
	data := func(i int) []byte { return []byte(fmt.Sprintf(`{"n":%d,"pad":"%s"}`, i, bytes.Repeat([]byte("x"), i%300))) }
	for i := 1; i <= 700; i++ {
		tl.add(teeEnv, uint32(i), data(i))
		mem.add(teeEnv, uint32(i), data(i))
		if i%97 == 0 || i == 650 {
			if err := tl.flush(); err != nil {
				t.Fatal(err)
			}
		}
	}
	check := func(name string, tl *teeLog) {
		t.Helper()
		for _, since := range []uint64{0, 1, 255, 256, 600, 649, 650, 651, 699, 700, 701, 5000} {
			got, err := tl.read(since, defaultTeeMax)
			if err != nil {
				t.Fatal(err)
			}
			want := min(defaultTeeMax, int(max(0, 700-int(min(since, 700)))))
			if len(got) != want {
				t.Fatalf("%s since %d: %d records, want %d", name, since, len(got), want)
			}
			for j, rec := range got {
				i := int(since) + j + 1
				if rec.I != uint64(i) || rec.H != uint32(i) || !bytes.Equal(rec.Data, data(i)) {
					t.Fatalf("%s since %d: record %d wrong", name, since, i)
				}
			}
		}
	}
	check("file", tl)
	check("memory", mem)
	if err := tl.flush(); err != nil {
		t.Fatal(err)
	}
	tl.close()
	re, err := openTeeLog(path)
	if err != nil {
		t.Fatal(err)
	}
	check("reopened", re)
	re.add(teeDesc, 0, []byte(`{}`))
	if err := re.flush(); err != nil || re.count() != 701 {
		t.Fatalf("append after reopen: %v %d", err, re.count())
	}
	re.close()

	bad := filepath.Join(t.TempDir(), "bad.tee")
	b1, _ := json.Marshal(TeeRecord{I: 1, Kind: teeEnv, Data: []byte(`{}`)})
	b3, _ := json.Marshal(TeeRecord{I: 3, Kind: teeEnv, Data: []byte(`{}`)})
	if err := os.WriteFile(bad, append(append(append(b1, '\n'), b3...), '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := openTeeLog(bad); !errors.Is(err, ErrState) {
		t.Fatalf("a log out of order opened: %v", err)
	}
}

// TestAgentTeeGap: a tee missing records the agent has not read, or short
// of records it has read, is a fault: ErrTeeGap, nothing further applied,
// and the agent counts as settled (it does not hold its process's feed).
func TestAgentTeeGap(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	for k := uint64(1); k <= 2; k++ {
		r.period(k, 2_000_000, 10_000)
	}
	recs := r.payee().Tee(0, 0).Records
	cut := len(recs) / 2
	holed := append(append([]TeeRecord(nil), recs[:cut]...), recs[cut+1:]...)
	ag := r.newTestAgent(&fakeTee{recs: holed})
	if err := ag.Follow(r.ctx); !errors.Is(err, ErrTeeGap) || !ag.Settled() || ag.Info().Since != uint64(cut) {
		t.Fatalf("a tee with a hole: %v, settled %v, since %d", err, ag.Settled(), ag.Info().Since)
	}

	ag = r.newTestAgent(&fakeTee{recs: recs})
	if err := ag.Follow(r.ctx); err != nil {
		t.Fatal(err)
	}
	ag.SetTee(&fakeTee{recs: recs[:cut]})
	if err := ag.Follow(r.ctx); !errors.Is(err, ErrTeeGap) {
		t.Fatalf("a tee shorter than what was read: %v", err)
	}
	ag.SetTee(&fakeTee{recs: recs})
	if err := ag.Follow(r.ctx); !errors.Is(err, ErrTeeGap) {
		t.Fatalf("a gap is not forgotten: %v", err)
	}
}
