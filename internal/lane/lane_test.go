package lane

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
)

var (
	t0    = time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC)
	payer = keys.LabDeriver("payer")
	payee = keys.LabDeriver("payee")
)

func chID(t *testing.T) keys.ChannelID {
	t.Helper()
	ch, err := keys.ParseChannelID(strings.Repeat("ab", 32))
	if err != nil {
		t.Fatal(err)
	}
	return ch
}

func seal(t *testing.T, seq uint64, ts time.Time, body string) *Envelope {
	t.Helper()
	e, err := Seal(DeriverSigner{payer}, chID(t), TypeMeterSummary, seq, ts, []byte(body))
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// countingReader records how many bytes were read from it.
type countingReader struct {
	r io.Reader
	n int
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += n
	return n, err
}

func TestFrameBoundBeforeAllocation(t *testing.T) {
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], 1<<30)
	src := &countingReader{r: io.MultiReader(bytes.NewReader(hdr[:]), bytes.NewReader(make([]byte, 64)))}
	_, err := ReadFrame(src, DefaultMaxFrame)
	if !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("got %v, want ErrFrameTooLarge", err)
	}
	if src.n != 4 {
		t.Fatalf("read %d bytes of an oversized frame, want only its 4-byte header", src.n)
	}
	var buf bytes.Buffer
	if err := WriteFrame(&buf, make([]byte, DefaultMaxFrame+1), DefaultMaxFrame); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("write oversized: %v", err)
	}
	if _, err := ReadFrame(bytes.NewReader([]byte{0, 0, 0, 0}), DefaultMaxFrame); !errors.Is(err, ErrFrameEmpty) {
		t.Fatalf("empty frame: %v", err)
	}
	if _, err := ReadFrame(bytes.NewReader([]byte{0, 0, 0, 9, 1}), DefaultMaxFrame); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("short frame: %v", err)
	}
}

func TestSealVerifyDecode(t *testing.T) {
	e := seal(t, 1, t0, `{"a":1}`)
	b, err := e.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(b, 0)
	if err != nil {
		t.Fatal(err)
	}
	var v Verifier
	pub, err := v.Verify(got)
	if err != nil {
		t.Fatal(err)
	}
	if !pub.IsEqual(payer.IdentityKey()) {
		t.Fatal("sender is not the payer")
	}
	// The contract-level check agrees: the lane signature is the core/keys
	// triple, verifiable from the identity key alone.
	u, _ := got.Unsigned()
	sig, _ := hex.DecodeString(got.Sig)
	if err := keys.VerifyLane(payer.IdentityKey(), chID(t), u, sig); err != nil {
		t.Fatal(err)
	}
}

func TestEnvelopeRefusals(t *testing.T) {
	e := seal(t, 1, t0, `{"a":1}`)
	good, _ := e.Encode()
	mut := func(f func(m map[string]any)) []byte {
		var m map[string]any
		_ = json.Unmarshal(good, &m)
		f(m)
		b, _ := json.Marshal(m)
		return b
	}
	cases := map[string][]byte{
		"not canonical (whitespace)": append([]byte(" "), good...),
		"unknown member":             mut(func(m map[string]any) { m["zz"] = 1 }),
		"missing member":             mut(func(m map[string]any) { delete(m, "nonce") }),
		"version":                    mut(func(m map[string]any) { m["v"] = 2 }),
		"type":                       mut(func(m map[string]any) { m["type"] = "PAY_ME" }),
		"lane_seq 0":                 mut(func(m map[string]any) { m["lane_seq"] = 0 }),
		"lane_seq above 2^53-1":      mut(func(m map[string]any) { m["lane_seq"] = json.Number("9007199254740992") }),
		"short nonce":                mut(func(m map[string]any) { m["nonce"] = "00" }),
		"body not an object":         mut(func(m map[string]any) { m["body"] = []int{1} }),
		"ts not canonical":           mut(func(m map[string]any) { m["ts"] = "2026-09-28T00:00:00.5Z" }),
		"sig too long":               mut(func(m map[string]any) { m["sig"] = strings.Repeat("00", 80) }),
	}
	for name, b := range cases {
		if _, err := Decode(b, 0); !errors.Is(err, ErrEnvelope) {
			t.Errorf("%s: got %v, want ErrEnvelope", name, err)
		}
	}
	if _, err := Decode(good, 64); !errors.Is(err, ErrEnvelope) {
		t.Errorf("above the frame bound: %v", err)
	}
}

func TestTamperAndKeyGate(t *testing.T) {
	var v Verifier
	e := seal(t, 1, t0, `{"a":1}`)
	e.Body = json.RawMessage(`{"a":2}`)
	if _, err := v.Verify(e); !errors.Is(err, ErrSig) {
		t.Fatalf("tampered body: %v", err)
	}
	// A sender key with x >= p (non-canonical, go-sdk through v1.7.6
	// accepted it) is refused by the strict gate before anything else.
	e = seal(t, 1, t0, `{"a":1}`)
	e.Sender = "02" + strings.Repeat("ff", 32)
	if _, err := v.Verify(e); !errors.Is(err, ErrSender) {
		t.Fatalf("x >= p sender: %v", err)
	}
	// Another party's signature over the same envelope does not verify.
	e = seal(t, 1, t0, `{"a":1}`)
	u, _ := e.Unsigned()
	sig, _ := keys.SignLane(payee, chID(t), u)
	e.Sig = hex.EncodeToString(sig)
	if _, err := v.Verify(e); !errors.Is(err, ErrSig) {
		t.Fatalf("signature by another key: %v", err)
	}
}

func TestReplayWindow(t *testing.T) {
	now := t0
	r := NewReplay(ReplayConfig{NonceWindow: 4, Freshness: time.Minute, Now: func() time.Time { return now }})
	e1 := seal(t, 1, now, `{}`)
	if err := r.Check(e1); err != nil {
		t.Fatal(err)
	}
	// Check alone never advances: an unverified flood cannot move a window.
	if err := r.Check(e1); err != nil {
		t.Fatalf("second check of an uncommitted envelope: %v", err)
	}
	if err := r.Commit(e1); err != nil {
		t.Fatal(err)
	}
	if err := r.Check(e1); !errors.Is(err, ErrReplay) {
		t.Fatalf("replay: %v", err)
	}
	e3 := seal(t, 3, now, `{}`)
	_ = r.Commit(e3)
	if err := r.Check(seal(t, 2, now, `{}`)); !errors.Is(err, ErrReplay) {
		t.Fatalf("lane_seq going backwards: %v", err)
	}
	dup := seal(t, 4, now, `{}`)
	dup.Nonce = e3.Nonce
	if err := r.Check(dup); !errors.Is(err, ErrReplay) {
		t.Fatalf("remembered nonce: %v", err)
	}
	if err := r.Check(seal(t, 5, now.Add(-2*time.Minute), `{}`)); !errors.Is(err, ErrStale) {
		t.Fatalf("stale ts: %v", err)
	}
	if err := r.Check(seal(t, 5, now.Add(2*time.Minute), `{}`)); !errors.Is(err, ErrStale) {
		t.Fatalf("future ts: %v", err)
	}
	// Persisted and restored, the window holds.
	st := r.State()
	r2 := NewReplay(ReplayConfig{NonceWindow: 4, Freshness: time.Minute, Now: func() time.Time { return now }})
	if err := r2.Restore(st); err != nil {
		t.Fatal(err)
	}
	if err := r2.Check(e3); !errors.Is(err, ErrReplay) {
		t.Fatalf("restored window lets a replay through: %v", err)
	}
	if err := r2.Check(seal(t, 4, now, `{}`)); err != nil {
		t.Fatalf("restored window refuses the next seq: %v", err)
	}
}

// TestReplayStepBound: one envelope cannot push a sender's window far ahead
// (the lock-out the forged-COMMITMENT review showed), a window restored from
// a state file beyond MaxLaneSeq starts over, and a sealed lane_seq above
// MaxLaneSeq is refused before it is signed.
func TestReplayStepBound(t *testing.T) {
	now := t0
	r := NewReplay(ReplayConfig{Now: func() time.Time { return now }})
	if err := r.Check(seal(t, MaxSeqStep+1, now, `{}`)); !errors.Is(err, ErrReplay) {
		t.Fatalf("first lane_seq past the step bound: %v", err)
	}
	if err := r.Commit(seal(t, MaxSeqStep+1, now, `{}`)); !errors.Is(err, ErrReplay) {
		t.Fatalf("commit past the step bound: %v", err)
	}
	e := seal(t, MaxSeqStep, now, `{}`)
	if err := r.Commit(e); err != nil {
		t.Fatal(err)
	}
	if err := r.Check(seal(t, 2*MaxSeqStep+1, now, `{}`)); !errors.Is(err, ErrReplay) {
		t.Fatalf("second jump past the step bound: %v", err)
	}
	if err := r.Check(seal(t, 2*MaxSeqStep, now, `{}`)); err != nil {
		t.Fatalf("a step of exactly MaxSeqStep: %v", err)
	}
	poisoned := map[string]ReplayState{replayKey(e): {LastSeq: 1 << 62}}
	if err := r.Restore(poisoned); err != nil {
		t.Fatal(err)
	}
	if err := r.Check(seal(t, 1, now, `{}`)); err != nil {
		t.Fatalf("a window restored beyond MaxLaneSeq still locks the sender out: %v", err)
	}
	if _, err := Seal(DeriverSigner{payer}, chID(t), TypeMeterSummary, MaxLaneSeq+1, now, []byte(`{}`)); !errors.Is(err, ErrEnvelope) {
		t.Fatalf("sealed a lane_seq above MaxLaneSeq: %v", err)
	}
}

// TestReplayEvict: an evicting window admits newcomers when full (oldest
// out); a non-evicting one refuses them.
func TestReplayEvict(t *testing.T) {
	now := t0
	cfgNow := func() time.Time { return now }
	full := func(evict bool) *Replay {
		r := NewReplay(ReplayConfig{Now: cfgNow, Evict: evict})
		st := make(map[string]ReplayState, MaxReplayKeys)
		for i := 0; i < MaxReplayKeys; i++ {
			st[fmt.Sprintf("%064x/%066x", i, i)] = ReplayState{LastSeq: 1}
		}
		if err := r.Restore(st); err != nil {
			t.Fatal(err)
		}
		return r
	}
	e := seal(t, 1, now, `{}`)
	if err := full(false).Check(e); !errors.Is(err, ErrFull) {
		t.Fatalf("non-evicting full window: %v", err)
	}
	r := full(true)
	if err := r.Check(e); err != nil {
		t.Fatalf("evicting check: %v", err)
	}
	if err := r.Commit(e); err != nil {
		t.Fatalf("evicting commit: %v", err)
	}
	if r.Len() != MaxReplayKeys {
		t.Fatalf("evicting window holds %d", r.Len())
	}
	if err := r.Check(e); !errors.Is(err, ErrReplay) {
		t.Fatalf("the admitted sender's window: %v", err)
	}
}

func TestLoopbackOnly(t *testing.T) {
	for _, a := range []string{"0.0.0.0:0", "localhost:0", "[::]:0", "192.0.2.1:9600"} {
		if _, err := Listen(a, Limits{}, 1); !errors.Is(err, ErrNotLoopback) {
			t.Errorf("listen %s: %v", a, err)
		}
		if _, err := Dial(context.Background(), a, Limits{}); !errors.Is(err, ErrNotLoopback) {
			t.Errorf("dial %s: %v", a, err)
		}
	}
}

func TestConnRoundTripAndBudget(t *testing.T) {
	ln, err := Listen("127.0.0.1:0", Limits{BadBudget: 2}, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	got := make(chan *Envelope, 1)
	srvErr := make(chan error, 2)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			srvErr <- err
			return
		}
		e, _, err := c.Recv()
		if err != nil {
			srvErr <- err
			return
		}
		got <- e
		// Two frames that do not decode spend the budget of 2.
		_, _, err = c.Recv()
		srvErr <- err
		_, _, err = c.Recv()
		srvErr <- err
	}()
	c, err := Dial(context.Background(), ln.Addr().String(), Limits{})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	e := seal(t, 1, t0, `{"x":"y"}`)
	if err := c.Send(e); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-got:
		if r.Nonce != e.Nonce || string(r.Body) != `{"x":"y"}` {
			t.Fatalf("got %+v", r)
		}
	case err := <-srvErr:
		t.Fatal(err)
	case <-time.After(5 * time.Second):
		t.Fatal("timeout")
	}
	for i := 0; i < 2; i++ {
		if err := WriteFrame(c.c, []byte(`{"not":"an envelope"}`), DefaultMaxFrame); err != nil {
			t.Fatal(err)
		}
	}
	if err := <-srvErr; !errors.Is(err, ErrEnvelope) {
		t.Fatalf("first bad frame: %v", err)
	}
	if err := <-srvErr; !errors.Is(err, ErrBudget) {
		t.Fatalf("second bad frame: %v, want ErrBudget", err)
	}
}

func TestDescriptors(t *testing.T) {
	ch := chID(t)
	lk, err := keys.PayeeLegKeys(payee, payer.IdentityKey(), ch, 1)
	if err != nil {
		t.Fatal(err)
	}
	leg := channel.Leg{Index: 1, Keys: lk, DepositSat: 100_000, SettleFeeSat: 300, RefundLockTime: 150}
	v, err := NewDescVerifier(payee.IdentityKey(), ch)
	if err != nil {
		t.Fatal(err)
	}
	sd, err := SignDoc(payee, ch, NewLegDescriptor(ch, 1, leg))
	if err != nil {
		t.Fatal(err)
	}
	// Forged: signed by the payer, not the pinned payee.
	forged, _ := SignDoc(payer, ch, NewLegDescriptor(ch, 1, leg))
	if _, err := v.VerifyLeg(forged); !errors.Is(err, ErrDescriptor) {
		t.Fatalf("payer-signed descriptor: %v", err)
	}
	// Tampered: the signature no longer covers the bytes.
	tam := *sd
	tam.Doc = bytes.Replace(sd.Doc, []byte(`"deposit_sat":100000`), []byte(`"deposit_sat":100001`), 1)
	if _, err := v.VerifyLeg(&tam); !errors.Is(err, ErrDescriptor) {
		t.Fatalf("tampered descriptor: %v", err)
	}
	got, err := v.VerifyLeg(sd)
	if err != nil {
		t.Fatal(err)
	}
	if got.DepositSat != 100_000 || !got.Keys.PayerFund.IsEqual(lk.PayerFund) {
		t.Fatalf("leg %+v", got)
	}
	// Replayed: the counter must advance.
	if _, err := v.VerifyLeg(sd); !errors.Is(err, ErrDescriptor) {
		t.Fatalf("replayed descriptor: %v", err)
	}
	// Another channel.
	other, _ := keys.ParseChannelID(strings.Repeat("cd", 32))
	od, _ := SignDoc(payee, other, NewLegDescriptor(other, 9, leg))
	if _, err := v.VerifyLeg(od); !errors.Is(err, ErrDescriptor) {
		t.Fatalf("other channel: %v", err)
	}
	// A key window.
	w, err := NewKeyWindow(payee, payer.IdentityKey(), ch, 2, 1, 16)
	if err != nil {
		t.Fatal(err)
	}
	sw, _ := SignDoc(payee, ch, w)
	ks, ck, err := v.VerifyWindow(sw)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := keys.PayeeSettlementKeyByPayer(payer, payee.IdentityKey(), ch, 7)
	if !ks[7].IsEqual(want) || len(ks) != 16 {
		t.Fatal("window key 7 is not the key the payer derives")
	}
	// Every window carries the close key: the key the
	// payer pays at close, and none of the window's settlement keys.
	wantClose, _ := keys.PayeeCloseKeyByPayer(payer, payee.IdentityKey(), ch)
	if ck == nil || !ck.IsEqual(wantClose) {
		t.Fatal("the window's close key is not the key the payer derives")
	}
	for seq, k := range ks {
		if k.IsEqual(ck) {
			t.Fatalf("the close key is settlement key %d", seq)
		}
	}
	// A window carrying a non-canonical key is refused by the gate.
	w2, _ := NewKeyWindow(payee, payer.IdentityKey(), ch, 3, 17, 2)
	w2.Keys[1] = "02" + strings.Repeat("ff", 32)
	sw2, _ := SignDoc(payee, ch, w2)
	if _, _, err := v.VerifyWindow(sw2); !errors.Is(err, ErrDescriptor) {
		t.Fatalf("x >= p key in a window: %v", err)
	}
	// Close key refusals, each signed by the pinned payee: missing, off the
	// strict gate, equal to one of the window's settlement keys, and not the
	// channel's (it differs from the first window's).
	stranger, _ := keys.PayeeCloseKey(payee, keys.LabKey("stranger").PubKey(), ch)
	for name, f := range map[string]func(w *KeyWindow){
		"missing":       func(w *KeyWindow) { w.CloseKey = "" },
		"x >= p":        func(w *KeyWindow) { w.CloseKey = "02" + strings.Repeat("ff", 32) },
		"a window key":  func(w *KeyWindow) { w.CloseKey = w.Keys[0] },
		"another close": func(w *KeyWindow) { w.CloseKey = keys.PubKeyHex(stranger) },
	} {
		wx, _ := NewKeyWindow(payee, payer.IdentityKey(), ch, 3, 17, 2)
		f(wx)
		sx, _ := SignDoc(payee, ch, wx)
		if _, _, err := v.VerifyWindow(sx); !errors.Is(err, ErrDescriptor) {
			t.Errorf("close key %s: %v", name, err)
		}
	}
	// The next honest window is accepted with the same close key.
	w3, _ := NewKeyWindow(payee, payer.IdentityKey(), ch, 3, 17, 2)
	s3, _ := SignDoc(payee, ch, w3)
	if _, ck3, err := v.VerifyWindow(s3); err != nil || !ck3.IsEqual(ck) {
		t.Fatalf("next window: %v", err)
	}
}

// TestReplayCheckWithin: a window of its own (a version 5 contract's
// freshness_sec) replaces the Replay's for one check.
func TestReplayCheckWithin(t *testing.T) {
	now := t0
	r := NewReplay(ReplayConfig{Freshness: 5 * time.Minute, Now: func() time.Time { return now }})
	e := seal(t, 1, now.Add(-3*time.Minute), `{}`)
	if err := r.Check(e); err != nil {
		t.Fatalf("own window: %v", err)
	}
	if err := r.CheckWithin(e, 2*time.Minute); !errors.Is(err, ErrStale) {
		t.Fatalf("a 2-minute window: %v", err)
	}
	if err := r.CheckWithin(e, 0); err != nil {
		t.Fatalf("0 is the own window: %v", err)
	}
}
