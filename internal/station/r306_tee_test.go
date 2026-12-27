package station

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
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
	force uint32 // stamp each record with this tip (the negative control)
}

func (s stationTee) Tee(_ context.Context, _ string, since uint64) (*TeeResponse, error) {
	resp := s.st.Tee(since, 0)
	if s.force != 0 {
		for i := range resp.Records {
			resp.Records[i].H = s.force
		}
	}
	return &resp, nil
}

// TestAgentReadsWholeHistory (R306): the payee's tee is complete, so an
// agent started long after the channel began (here after leg 1 settled and
// past both legs' refund lock times) reads it from record 1, judges each
// commitment's refund window at the tip the payee judged it at, and ends
// where the payee is: the same reconciled period, the same best, nothing
// refused. Judged at today's tip (the control) it refuses the history as
// past the refund window.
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

	now, err := r.client.CurrentHeight(r.ctx)
	if err != nil {
		t.Fatal(err)
	}
	ctl := r.newTestAgent(stationTee{st: q, force: now})
	_ = ctl.Follow(r.ctx)
	if ctl.Info().Refused[channel.Reason(channel.ErrLegRefundWindow)] == 0 {
		t.Fatalf("the control (today's tip) refused nothing: %v", ctl.Info().Refused)
	}
}

// TestTeeLogRestore (R306): a payee's tee is its own file beside its state
// and comes back whole across a restart, numbered on; a last line a crash
// cut short, and a record flushed before a crash stopped the state write,
// are cut back to the count the state names; a missing log refuses the
// restore.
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
	extra, _ := json.Marshal(TeeRecord{I: uint64(len(before)) + 1, Kind: teeEnv, Data: []byte(`{"never":"named"}`)})
	if _, err := f.WriteString(string(extra) + "\n" + `{"i":999,"kind":"env","da`); err != nil {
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
	if len(all) > len(before) && bytes.Contains(all[len(before)].Data, []byte("never")) {
		t.Fatal("a record no state named survived the restore")
	}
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

// TestTeeLogPages: the log reads back in pages from any point, serves only
// the records a saved state covers (durable), and reopens cut back to the
// count a state names: records after it (flushed before a crash stopped
// the state write) and a torn tail are dropped; a log short of the count,
// or out of order within it, refuses the open.
func TestTeeLogPages(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "c.json.tee")
	tl := newTeeLog(path)
	mem := newTeeLog("")
	data := func(i int) []byte {
		return []byte(fmt.Sprintf(`{"n":%d,"pad":"%s"}`, i, bytes.Repeat([]byte("x"), i%300)))
	}
	for i := 1; i <= 700; i++ {
		tl.add(teeEnv, uint32(i), data(i))
		mem.add(teeEnv, uint32(i), data(i))
		if i%97 == 0 || i == 650 {
			if err := tl.flush(); err != nil {
				t.Fatal(err)
			}
		}
		if i == 650 {
			tl.durable = 650 // a state saved here
		}
	}
	check := func(name string, tl *teeLog, n int) {
		t.Helper()
		for _, since := range []uint64{0, 1, 255, 256, 600, 649, 650, 651, 699, 700, 701, 5000} {
			got, err := tl.read(since, defaultTeeMax)
			if err != nil {
				t.Fatal(err)
			}
			want := min(defaultTeeMax, max(0, n-int(min(since, uint64(n)))))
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
	check("file before its state covers the tail", tl, 650)
	check("memory", mem, 700)
	if err := tl.flush(); err != nil {
		t.Fatal(err)
	}
	tl.durable = 700
	check("file", tl, 700)
	tl.close()

	re, err := openTeeLog(path, 700)
	if err != nil {
		t.Fatal(err)
	}
	check("reopened", re, 700)
	re.add(teeDesc, 0, []byte(`{}`))
	if err := re.flush(); err != nil || re.count() != 701 {
		t.Fatalf("append after reopen: %v %d", err, re.count())
	}
	re.close()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(append(make([]byte, 64), '\n')); err != nil { // a torn tail
		t.Fatal(err)
	}
	_ = f.Close()
	cut, err := openTeeLog(path, 650) // the state covers 650: the rest is cut
	if err != nil {
		t.Fatal(err)
	}
	check("cut back", cut, 650)
	if fi, err := os.Stat(path); err != nil || fi.Size() != cut.end {
		t.Fatalf("file not cut back: %v %d, want %d", err, fi.Size(), cut.end)
	}
	cut.add(teeEnv, 1, []byte(`{"new":1}`))
	if err := cut.flush(); err != nil || cut.count() != 651 {
		t.Fatalf("numbering after the cut: %v %d", err, cut.count())
	}
	cut.close()
	if _, err := openTeeLog(path, 800); !errors.Is(err, ErrState) {
		t.Fatalf("a log short of its state opened: %v", err)
	}

	bad := filepath.Join(t.TempDir(), "bad.tee")
	b1, _ := json.Marshal(TeeRecord{I: 1, Kind: teeEnv, Data: []byte(`{}`)})
	b3, _ := json.Marshal(TeeRecord{I: 3, Kind: teeEnv, Data: []byte(`{}`)})
	if err := os.WriteFile(bad, append(append(append(b1, '\n'), b3...), '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := openTeeLog(bad, 2); !errors.Is(err, ErrState) {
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

// TestRestoreFailureClosesTeeLog: a restore that fails after the tee log
// opened (here a journal entry that does not replay) closes the log, so a
// channel retried by Sweep does not leak a file per try. Not parallel: it
// counts the process's open files.
func TestRestoreFailureClosesTeeLog(t *testing.T) {
	r := newRig(t, nil)
	r.start()
	r.period(1, 2_000_000, 10_000)
	r.link.Close()
	r.sv.Close()
	path := r.payeeState()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var sf map[string]json.RawMessage
	if err := json.Unmarshal(b, &sf); err != nil {
		t.Fatal(err)
	}
	var ops []json.RawMessage
	if err := json.Unmarshal(sf["ops"], &ops); err != nil {
		t.Fatal(err)
	}
	sf["ops"], _ = json.Marshal(append(ops, json.RawMessage(`{"k":"bogus"}`)))
	if b, err = json.Marshal(sf); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	fds := func() int {
		ents, err := os.ReadDir("/proc/self/fd")
		if err != nil {
			t.Skip("no /proc/self/fd")
		}
		return len(ents)
	}
	c := r.qcfg
	c.StatePath = path
	// No collection meanwhile: a file's finalizer would close a leaked one.
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	before := fds()
	for i := 0; i < 20; i++ {
		if _, err := Restore(r.ctx, c); !errors.Is(err, ErrState) {
			t.Fatalf("restore with a bad journal entry: %v", err)
		}
	}
	if after := fds(); after > before+2 {
		t.Fatalf("%d files open after 20 failed restores, %d before", after, before)
	}
}
