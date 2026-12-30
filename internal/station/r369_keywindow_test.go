package station

import (
	"slices"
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
