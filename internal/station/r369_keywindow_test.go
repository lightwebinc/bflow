package station

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/internal/lane"
)

// R369: the next settlement key window is derived off the station lock and
// is the same window an in-line derivation gives.
func TestKeyWindowDerivedOffLock(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.qcfg.Policy.KeyWindow = 8
	r.start()
	q := r.payee()
	r.period(1, 2_000_000, 10_000)
	var kw *lane.KeyWindow
	var through uint32
	for end := time.Now().Add(30 * time.Second); kw == nil; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("no window derived ahead of the next push")
		}
		q.mu.Lock()
		through = q.snap.KeysThrough
		if through > 0 && q.kwPre != nil {
			kw = q.kwPre
		}
		q.mu.Unlock()
	}
	want, err := lane.NewKeyWindow(q.cfg.Deriver, q.peer, q.ch, 0, through+1, 8)
	if err != nil {
		t.Fatal(err)
	}
	if kw.FirstSeq != through+1 || kw.CloseKey != want.CloseKey || !slices.Equal(kw.Keys, want.Keys) {
		t.Fatalf("derived window from %d differs from the in-line window from %d", kw.FirstSeq, through+1)
	}
}

// lastDesc is the data of the station's last descriptor on the tee.
func lastDesc(t *testing.T, q *Station) string {
	t.Helper()
	var last string
	for since := uint64(0); ; {
		r := q.Tee(since, 0)
		if len(r.Records) == 0 {
			return last
		}
		for _, rec := range r.Records {
			if rec.Kind == teeDesc {
				last = string(rec.Data)
			}
		}
		since = r.Next
	}
}

// pushKeysLocked takes a prederived window only when its first seq and
// length match, and derives in line otherwise.
func TestPushKeysTakesOnlyMatchingWindow(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.qcfg.Policy.KeyWindow = 8
	r.start()
	q := r.payee()
	r.period(1, 2_000_000, 10_000)
	for end := time.Now().Add(30 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		q.mu.Lock()
		idle := !q.kwBusy && q.snap.KeysThrough > 0
		q.mu.Unlock()
		if idle {
			break
		}
		if time.Now().After(end) {
			t.Fatal("derivation never settled")
		}
	}
	const marker = "02" + "ab" + "000000000000000000000000000000000000000000000000000000000000"
	plant := func(first uint32, n int) bool {
		kw, err := lane.NewKeyWindow(q.cfg.Deriver, q.peer, q.ch, 0, first, n)
		if err != nil {
			t.Fatal(err)
		}
		kw.Keys[0] = marker
		q.mu.Lock()
		q.snap.KeysThrough = 0
		q.kwPre = kw
		q.pushKeysLocked()
		through := q.snap.KeysThrough
		if err := q.durableLocked(); err != nil {
			t.Fatal(err)
		}
		q.mu.Unlock()
		if through != 8 {
			t.Fatalf("keys through %d after the push, want 8", through)
		}
		return strings.Contains(lastDesc(t, q), marker)
	}
	if !plant(1, 8) {
		t.Fatal("a matching prederived window was not pushed")
	}
	if plant(2, 8) {
		t.Fatal("a window of the wrong first seq was pushed")
	}
	if plant(1, 4) {
		t.Fatal("a window of the wrong length was pushed")
	}
}
