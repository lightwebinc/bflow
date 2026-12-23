package station

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/lane"
)

// dialAs opens a BRC-103 session to the rig's payee server as d.
func dialAs(r *rig, d *keys.LocalDeriver) (*lane.Conn, error) {
	w, err := d.SessionWallet()
	if err != nil {
		return nil, err
	}
	return lane.DialAuth(r.ctx, r.sv.Addr(), lane.Limits{}, lane.Auth{Wallet: w, Peer: r.qcfg.Deriver.IdentityKey(), Handshake: 5 * time.Second})
}

// TestSessionDefault: stations run on BRC-103 unless told otherwise, and
// each side's session peer is the contract's counterparty.
func TestSessionDefault(t *testing.T) {
	r := newRig(t, nil)
	r.start()
	r.period(1, 2_000_000, 10_000)
	q := r.payee()
	if pk := r.link.conn.PeerKey(); pk == nil || !pk.IsEqual(r.qcfg.Deriver.IdentityKey()) {
		t.Fatal("the payer's session peer is not the payee")
	}
	q.mu.Lock()
	pk := q.conn.PeerKey()
	q.mu.Unlock()
	if pk == nil || !pk.IsEqual(r.pcfg.Deriver.IdentityKey()) {
		t.Fatal("the payee's session peer is not the payer")
	}
	if qi := q.Info(); qi.Reconciled != 1 || qi.Gate.Action != enforce.ActionFunded {
		t.Fatalf("payee: %+v", qi)
	}
}

// TestSessionWrongPayee: a payer refuses a lane whose identity is not the
// contract's payee, before it sends anything.
func TestSessionWrongPayee(t *testing.T) {
	r := newRig(t, nil)
	r.qcfg.Deriver = keys.LabDeriver("impostor")
	sv, err := NewServer(r.ctx, r.qcfg, filepath.Join(r.dir, "impostor"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sv.Close)
	if err := sv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	payer, err := NewPayer(r.pcfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := payer.Connect(r.ctx, sv.Addr()); !errors.Is(err, lane.ErrPeerKey) {
		t.Fatalf("want ErrPeerKey, got %v", err)
	}
	if n := len(sv.Stations()); n != 0 {
		t.Fatalf("the impostor holds %d stations", n)
	}
}

// TestSessionForgeryStopsAtLane: on BRC-103, an envelope that names the
// payer but arrives on another identity's session is refused by the lane:
// the station never sees it, so it cannot move the payer's window, take the
// station's connection or earn a reply. The honest payer carries on, and a
// reconnect is a new session the station takes up.
func TestSessionForgeryStopsAtLane(t *testing.T) {
	r := newRig(t, nil)
	r.start()
	r.period(1, 2_000_000, 10_000)
	q := r.payee()
	ch := q.Channel()
	body := lastCommitmentBody(t, q)
	q.mu.Lock()
	connBefore, handledBefore := q.conn, q.handled
	q.mu.Unlock()
	winBefore := q.replay.State()
	connHandled := r.sv.ConnStats().Handled

	c, err := dialAs(r, keys.LabDeriver("mallory"))
	if err != nil {
		t.Fatal(err)
	}
	e, err := lane.Seal(lane.DeriverSigner{D: keys.LabDeriver("mallory")}, ch, channel.TypeCommitment, lane.MaxSeqStep, r.clock.Now(), body)
	if err != nil {
		t.Fatal(err)
	}
	e.Sender = keys.PubKeyHex(keys.LabKey("payer").PubKey())
	if err := c.Send(e); err != nil {
		t.Fatal(err)
	}
	// The lane counts the refused frame as handled on its connection.
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline) && r.sv.ConnStats().Handled == connHandled; {
		time.Sleep(5 * time.Millisecond)
	}
	if r.sv.ConnStats().Handled != connHandled+1 {
		t.Fatal("the lane did not refuse the forgery")
	}
	c.Close()
	q.mu.Lock()
	hijacked, handled := q.conn != connBefore, q.handled
	q.mu.Unlock()
	if hijacked || handled != handledBefore {
		t.Fatalf("the forgery reached the station (conn moved %v, handled %d -> %d)", hijacked, handledBefore, handled)
	}
	for k, w := range q.replay.State() {
		if w.LastSeq != winBefore[k].LastSeq {
			t.Fatalf("window %s moved", k[:8])
		}
	}

	r.link.Close()
	if r.link, err = r.payer.Connect(r.ctx, r.sv.Addr()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.link.Close)
	for n := uint64(2); n <= 3; n++ {
		r.period(n, 2_000_000, 10_000)
	}
	if qi := q.Info(); qi.Reconciled != 3 || qi.Gate.Action != enforce.ActionFunded || qi.BestSeq < 3 {
		t.Fatalf("after reconnect: %+v", qi)
	}
}

// TestSessionNeedsWallet: BRC-103 refuses a deriver without a session
// wallet at start; the plain lane takes it.
func TestSessionNeedsWallet(t *testing.T) {
	r := newRig(t, nil)
	r.pcfg.Deriver = &legDeriverNoSession{r.pcfg.Deriver}
	if _, err := NewPayer(r.pcfg); !errors.Is(err, ErrConfig) {
		t.Fatalf("want ErrConfig, got %v", err)
	}
	r.pcfg.Session = lane.SessionPlain
	if _, err := NewPayer(r.pcfg); err != nil {
		t.Fatal(err)
	}
	r.pcfg.Session = "brc104"
	if _, err := NewPayer(r.pcfg); !errors.Is(err, ErrConfig) {
		t.Fatalf("unknown session: %v", err)
	}
}

// legDeriverNoSession hides the session wallet.
type legDeriverNoSession struct{ keys.Deriver }
