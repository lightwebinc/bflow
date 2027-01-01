package station

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/internal/channel"
)

// TestRefusedCommitmentOpensConnection: the first message a payee proves on a
// new connection is a COMMITMENT it refuses. The payee then takes the
// connection and sends again what the payer may have missed. That resend
// reads the payee's core, which is locked while it judges the commitment: it
// must come after, or the payee never handles another message or step.
func TestRefusedCommitmentOpensConnection(t *testing.T) {
	r := newRig(t, nil)
	r.start()
	r.period(1, 2_000_000, 10_000)
	q := r.payee()
	cm, err := channel.DecodeCommitment(lastCommitmentBody(t, q))
	if err != nil {
		t.Fatal(err)
	}
	cm.CumulativeSat++ // not what the payer signed
	body, err := cm.Encode()
	if err != nil {
		t.Fatal(err)
	}
	r.link.Close()
	// The payee has answered the open of a next leg not funded yet: that
	// answer is sent again on every new connection.
	q.mu.Lock()
	if q.snap.Acks == nil {
		q.snap.Acks = map[uint32]json.RawMessage{}
	}
	q.snap.Acks[2] = json.RawMessage(`{}`)
	q.mu.Unlock()
	r.payer.mu.Lock()
	r.payer.snap.Pending = body
	r.payer.snap.Own = nil // its summaries would come first
	r.payer.sendDrop = func(typ string) bool { return typ != channel.TypeCommitment }
	r.payer.mu.Unlock()
	link, err := r.payer.Connect(r.ctx, r.sv.Addr())
	if err != nil {
		t.Fatal(err)
	}
	refused := make(chan struct{})
	go func() {
		for countEvents(q, "commitment_refused", "") == 0 {
			time.Sleep(time.Millisecond)
		}
		close(refused)
	}()
	select {
	case <-refused:
	case <-time.After(30 * time.Second):
		t.Fatal("the payee is stuck on the commitment")
	}
	link.Close()
}
