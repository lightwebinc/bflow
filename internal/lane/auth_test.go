package lane

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/auth"
	"github.com/bsv-blockchain/go-sdk/auth/certificates"
	"github.com/bsv-blockchain/go-sdk/auth/utils"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"

	"github.com/lightwebinc/bflow/core/keys"
)

func sessionWallet(t *testing.T, d *keys.LocalDeriver) wallet.Interface {
	t.Helper()
	w, err := d.SessionWallet()
	if err != nil {
		t.Fatal(err)
	}
	return w
}

// tap records what a connection writes, so a test can write it again.
type tap struct {
	net.Conn
	mu  sync.Mutex
	out bytes.Buffer
}

func (t *tap) Write(p []byte) (int, error) {
	t.mu.Lock()
	t.out.Write(p)
	t.mu.Unlock()
	return t.Conn.Write(p)
}

// frames splits what the tap recorded into frame bodies.
func (t *tap) frames() [][]byte {
	t.mu.Lock()
	defer t.mu.Unlock()
	b := t.out.Bytes()
	var out [][]byte
	for len(b) >= 4 {
		n := int(binary.BigEndian.Uint32(b))
		out = append(out, append([]byte(nil), b[4:4+n]...))
		b = b[4+n:]
	}
	return out
}

// lastGeneral is the last general message the tap recorded.
func (t *tap) lastGeneral(tt *testing.T) []byte {
	tt.Helper()
	fs := t.frames()
	for i := len(fs) - 1; i >= 0; i-- {
		var m struct {
			MessageType string `json:"messageType"`
		}
		if json.Unmarshal(fs[i], &m) == nil && m.MessageType == string(auth.MessageTypeGeneral) {
			return fs[i]
		}
	}
	tt.Fatal("no general message recorded")
	return nil
}

// authPair is a BRC-103 listener (payee's identity) and the server side of
// each connection it accepts.
type authPair struct {
	ln       *Listener
	accepted chan served
}

// served is an accepted connection and its first Recv, started at once: a
// listener's first Recv runs the handshake, so it reads while the dialer
// dials.
type served struct {
	c     *Conn
	first <-chan recvd
}

func listenAuth(t *testing.T, a Auth) *authPair {
	t.Helper()
	ln, err := ListenAuth("127.0.0.1:0", Limits{Idle: 5 * time.Second}, 0, a)
	if err != nil {
		t.Fatal(err)
	}
	p := &authPair{ln: ln, accepted: make(chan served, 4)}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			p.accepted <- served{c, recvAsync(c)}
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return p
}

func (p *authPair) next(t *testing.T) (*Conn, <-chan recvd) {
	t.Helper()
	select {
	case sv := <-p.accepted:
		t.Cleanup(func() { _ = sv.c.Close() })
		return sv.c, sv.first
	case <-time.After(5 * time.Second):
		t.Fatal("no connection accepted")
		return nil, nil
	}
}

// dialTap dials p with a tap on the dialer's writes.
func dialTap(t *testing.T, p *authPair, a Auth) (*Conn, *tap, error) {
	t.Helper()
	raw, err := net.Dial("tcp", p.ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	tp := &tap{Conn: raw}
	c, err := newAuthConn(tp, Limits{Idle: 5 * time.Second}, a)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.auth.initiate(ctx); err != nil {
		_ = c.Close()
		return nil, tp, err
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, tp, nil
}

type recvd struct {
	e   *Envelope
	raw []byte
	err error
}

// recvAsync runs Recv once in the background (a listener's first Recv runs
// the handshake, so it must be reading while the dialer dials).
func recvAsync(c *Conn) <-chan recvd {
	ch := make(chan recvd, 1)
	go func() {
		e, raw, err := c.Recv()
		ch <- recvd{e, raw, err}
	}()
	return ch
}

func waitRecv(t *testing.T, ch <-chan recvd) recvd {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(5 * time.Second):
		t.Fatal("nothing received")
		return recvd{}
	}
}

func sealAs(t *testing.T, d keys.Deriver, seq uint64) *Envelope {
	t.Helper()
	e, err := Seal(DeriverSigner{d}, chID(t), TypeMeterSummary, seq, time.Now(), []byte(`{"n":1}`))
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// TestAuthMutual: both sides authenticate each other's identity key, and
// envelopes flow both ways as general messages, unchanged.
func TestAuthMutual(t *testing.T) {
	p := listenAuth(t, Auth{Wallet: sessionWallet(t, payee)})
	ctx := context.Background()
	dc, err := DialAuth(ctx, p.ln.Addr().String(), Limits{}, Auth{Wallet: sessionWallet(t, payer), Peer: payee.IdentityKey()})
	if err != nil {
		t.Fatal(err)
	}
	defer dc.Close()
	if !dc.PeerKey().IsEqual(payee.IdentityKey()) {
		t.Fatal("dialer's peer is not the payee")
	}
	sc, got := p.next(t)
	if sc.PeerKey() != nil {
		t.Fatal("the listener reports the dialer's key before a message proved it")
	}
	e := sealAs(t, payer, 1)
	if err := dc.Send(e); err != nil {
		t.Fatal(err)
	}
	r := waitRecv(t, got)
	if r.err != nil {
		t.Fatal(r.err)
	}
	want, _ := e.Encode()
	if !bytes.Equal(r.raw, want) {
		t.Fatal("the envelope did not arrive as sent")
	}
	if !sc.PeerKey().IsEqual(payer.IdentityKey()) {
		t.Fatal("listener's peer is not the payer")
	}
	var v Verifier
	if _, err := v.Verify(r.e); err != nil {
		t.Fatalf("the envelope signature must still verify outside the session: %v", err)
	}
	back := recvAsync(dc)
	if err := sc.Send(sealAs(t, payee, 1)); err != nil {
		t.Fatal(err)
	}
	if r := waitRecv(t, back); r.err != nil || r.e.Sender != keys.PubKeyHex(payee.IdentityKey()) {
		t.Fatalf("reply: %v", r.err)
	}
	if st := dc.Stats(); st.Queued != 1 || st.Written != 1 {
		t.Fatalf("dialer stats count handshake frames: %+v", st)
	}
}

// TestAuthWrongPeer: a dialer refuses a listener whose identity is not the
// key it expects; a listener's Allow refuses a dialer; an envelope signed by
// anyone but the session's peer is refused.
func TestAuthWrongPeer(t *testing.T) {
	ctx := context.Background()
	p := listenAuth(t, Auth{Wallet: sessionWallet(t, payee)})
	mallory := keys.LabDeriver("mallory")
	_, err := DialAuth(ctx, p.ln.Addr().String(), Limits{}, Auth{Wallet: sessionWallet(t, payer), Peer: mallory.IdentityKey(), Handshake: 2 * time.Second})
	if !errors.Is(err, ErrPeerKey) {
		t.Fatalf("want ErrPeerKey, got %v", err)
	}

	only := listenAuth(t, Auth{Wallet: sessionWallet(t, payee), Allow: func(k *ec.PublicKey) error {
		if !k.IsEqual(payer.IdentityKey()) {
			return errors.New("not the payer")
		}
		return nil
	}})
	_, err = DialAuth(ctx, only.ln.Addr().String(), Limits{}, Auth{Wallet: sessionWallet(t, mallory), Peer: payee.IdentityKey(), Handshake: 2 * time.Second})
	if !errors.Is(err, ErrHandshake) {
		t.Fatalf("want ErrHandshake, got %v", err)
	}
	_, first := only.next(t)
	if r := waitRecv(t, first); !errors.Is(r.err, ErrPeerKey) {
		t.Fatalf("listener: want ErrPeerKey, got %v", r.err)
	}

	// mallory authenticates as itself and sends an envelope the payer signed
	// (one it could have copied from anywhere): the sender is not its key.
	mc, err := DialAuth(ctx, p.ln.Addr().String(), Limits{}, Auth{Wallet: sessionWallet(t, mallory), Peer: payee.IdentityKey()})
	if err != nil {
		t.Fatal(err)
	}
	defer mc.Close()
	_, _ = p.next(t) // the refused dial's connection
	_, got := p.next(t)
	if err := mc.Send(sealAs(t, payer, 1)); err != nil {
		t.Fatal(err)
	}
	if r := waitRecv(t, got); !errors.Is(r.err, ErrPeerKey) || !errors.Is(r.err, ErrEnvelope) {
		t.Fatalf("want a refused sender, got %v", r.err)
	}
}

// TestAuthReplayAndTamper: a general message written again is refused by its
// BRC-103 nonce; one with its payload changed is refused by its signature;
// each is charged to the connection, which keeps serving.
func TestAuthReplayAndTamper(t *testing.T) {
	p := listenAuth(t, Auth{Wallet: sessionWallet(t, payee)})
	dc, tp, err := dialTap(t, p, Auth{Wallet: sessionWallet(t, payer), Peer: payee.IdentityKey()})
	if err != nil {
		t.Fatal(err)
	}
	sc, got := p.next(t)
	if err := dc.Send(sealAs(t, payer, 1)); err != nil {
		t.Fatal(err)
	}
	if r := waitRecv(t, got); r.err != nil {
		t.Fatal(r.err)
	}
	msg := tp.lastGeneral(t)

	got = recvAsync(sc)
	if err := WriteFrame(tp.Conn, msg, len(msg)+1); err != nil {
		t.Fatal(err)
	}
	r := waitRecv(t, got)
	if !errors.Is(r.err, ErrSessionMsg) || !errors.Is(r.err, auth.ErrReplayedNonce) {
		t.Fatalf("replay: want a replayed nonce, got %v", r.err)
	}

	var m map[string]any
	if err := json.Unmarshal(msg, &m); err != nil {
		t.Fatal(err)
	}
	payload := m["payload"].([]any)
	payload[len(payload)-3] = payload[len(payload)-3].(float64) + 1 // a byte of the body
	nonce := make([]byte, 32)
	nonce[0] = 1
	m["nonce"] = base64.StdEncoding.EncodeToString(nonce) // a fresh nonce: only the signature can refuse it
	tampered, _ := json.Marshal(m)
	got = recvAsync(sc)
	if err := WriteFrame(tp.Conn, tampered, len(tampered)+1); err != nil {
		t.Fatal(err)
	}
	r = waitRecv(t, got)
	if !errors.Is(r.err, ErrSessionMsg) || !errors.Is(r.err, auth.ErrInvalidSignature) {
		t.Fatalf("tamper: want an invalid signature, got %v", r.err)
	}

	got = recvAsync(sc)
	if err := dc.Send(sealAs(t, payer, 2)); err != nil {
		t.Fatal(err)
	}
	if r := waitRecv(t, got); r.err != nil || r.e.LaneSeq != 2 {
		t.Fatalf("after refusals: %v", r.err)
	}
	if st := sc.Stats(); st.Handled != 2 {
		t.Fatalf("refused frames handled %d, want 2", st.Handled)
	}
}

// TestAuthStrictKey: an identity key that is not a compressed point on the
// curve is refused before go-sdk parses it.
func TestAuthStrictKey(t *testing.T) {
	p := listenAuth(t, Auth{Wallet: sessionWallet(t, payee)})
	raw, err := net.Dial("tcp", p.ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	_, got := p.next(t)
	unc := hex.EncodeToString(payer.IdentityKey().Uncompressed())
	b, _ := json.Marshal(map[string]any{"version": auth.AUTH_VERSION, "messageType": "initialRequest", "identityKey": unc, "initialNonce": base64.StdEncoding.EncodeToString(make([]byte, 32))})
	if err := WriteFrame(raw, b, len(b)+1); err != nil {
		t.Fatal(err)
	}
	if r := waitRecv(t, got); !errors.Is(r.err, ErrHandshake) || !errors.Is(r.err, ErrSessionMsg) {
		t.Fatalf("want a refused key, got %v", r.err)
	}
}

// TestAuthClaimNotProven: an unsigned initial request claiming the payer's
// key opens a session, but the listener reports no peer key and sends
// nothing; a general message under that claim that the payer did not sign
// is refused, and no envelope gets through.
func TestAuthClaimNotProven(t *testing.T) {
	p := listenAuth(t, Auth{Wallet: sessionWallet(t, payee)})
	raw, err := net.Dial("tcp", p.ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	sc, got := p.next(t)
	req, _ := json.Marshal(&auth.AuthMessage{Version: auth.AUTH_VERSION, MessageType: auth.MessageTypeInitialRequest,
		IdentityKey: payer.IdentityKey(), InitialNonce: base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32))})
	if err := WriteFrame(raw, req, len(req)+1); err != nil {
		t.Fatal(err)
	}
	_ = raw.SetReadDeadline(time.Now().Add(5 * time.Second))
	b, err := ReadFrame(raw, 1<<16)
	if err != nil {
		t.Fatal(err)
	}
	var resp auth.AuthMessage
	if err := json.Unmarshal(b, &resp); err != nil || resp.MessageType != auth.MessageTypeInitialResponse {
		t.Fatalf("no initial response: %v", err)
	}
	if sc.PeerKey() != nil || sc.PeerCertificates() != nil {
		t.Fatal("an unsigned claim is reported as the peer key")
	}
	if err := sc.Send(sealAs(t, payee, 1)); !errors.Is(err, ErrNoSession) {
		t.Fatalf("the listener sends on a claim: %v", err)
	}

	env, _ := sealAs(t, payer, 1).Encode()
	h := sha256.Sum256(env)
	sig, err := keys.LabKey("mallory").Sign(h[:])
	if err != nil {
		t.Fatal(err)
	}
	gm, _ := json.Marshal(&auth.AuthMessage{Version: auth.AUTH_VERSION, MessageType: auth.MessageTypeGeneral,
		IdentityKey: payer.IdentityKey(), Nonce: base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{9}, 32)),
		YourNonce: resp.InitialNonce, Payload: env, Signature: sig.Serialize()})
	if err := WriteFrame(raw, gm, len(gm)+1); err != nil {
		t.Fatal(err)
	}
	r := waitRecv(t, got)
	if r.e != nil || !errors.Is(r.err, ErrSessionMsg) || !errors.Is(r.err, auth.ErrInvalidSignature) {
		t.Fatalf("want a refused signature and no envelope, got %v", r.err)
	}
	if sc.PeerKey() != nil {
		t.Fatal("a refused message proved the claim")
	}
}

// TestAuthBigFirstFrame: before the handshake, a frame is bound by the
// handshake bound, so a 3 MB first frame is refused on its length alone.
func TestAuthBigFirstFrame(t *testing.T) {
	p := listenAuth(t, Auth{Wallet: sessionWallet(t, payee)})
	raw, err := net.Dial("tcp", p.ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	_, got := p.next(t)
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], 3<<20)
	if _, err := raw.Write(append(hdr[:], bytes.Repeat([]byte{'{'}, 1024)...)); err != nil {
		t.Fatal(err)
	}
	if r := waitRecv(t, got); !errors.Is(r.err, ErrHandshake) || !errors.Is(r.err, ErrFrameTooLarge) {
		t.Fatalf("want a frame refused on its length, got %v", r.err)
	}
}

// labCert issues a certificate for subject by a lab certifier, its field
// revealed to verifier.
func labCert(t *testing.T, subject *keys.LocalDeriver, verifier *ec.PublicKey) *certificates.VerifiableCertificate {
	t.Helper()
	ctx := context.Background()
	certifier, err := wallet.NewCompletedProtoWallet(keys.LabKey("certifier"))
	if err != nil {
		t.Fatal(err)
	}
	sw, err := wallet.NewCompletedProtoWallet(keys.LabKey("payee"))
	if err != nil || !keys.LabKey("payee").PubKey().IsEqual(subject.IdentityKey()) {
		t.Fatalf("subject wallet: %v", err)
	}
	typ := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{3}, 32))
	mc, err := certificates.IssueCertificateForSubject(ctx, certifier.ProtoWallet,
		wallet.Counterparty{Type: wallet.CounterpartyTypeOther, Counterparty: subject.IdentityKey()},
		map[string]string{"name": "lab payee"}, typ,
		func(string) (*transaction.Outpoint, error) { return &transaction.Outpoint{}, nil }, "")
	if err != nil {
		t.Fatal(err)
	}
	kr, err := certificates.CreateKeyringForVerifier(ctx, sw.ProtoWallet,
		wallet.Counterparty{Type: wallet.CounterpartyTypeOther, Counterparty: keys.LabKey("certifier").PubKey()},
		wallet.Counterparty{Type: wallet.CounterpartyTypeOther, Counterparty: verifier},
		mc.Fields, []wallet.CertificateFieldNameUnder50Bytes{"name"}, mc.MasterKeyring, mc.SerialNumber, false, "")
	if err != nil {
		t.Fatal(err)
	}
	return certificates.NewVerifiableCertificate(&mc.Certificate, kr)
}

// TestAuthCertificates: a listener with certificates answers a request for
// them once the session is up, and the dialer keeps what it presented in
// PeerCertificates. The certificates widen the frame bounds by their size.
func TestAuthCertificates(t *testing.T) {
	cert := labCert(t, payee, payer.IdentityKey())
	p := listenAuth(t, Auth{Wallet: sessionWallet(t, payee), Certificates: []*certificates.VerifiableCertificate{cert}})
	dc, _, err := dialTap(t, p, Auth{Wallet: sessionWallet(t, payer), Peer: payee.IdentityKey()})
	if err != nil {
		t.Fatal(err)
	}
	sc, _ := p.next(t)
	if sc.auth.hsMax <= authOverhead || sc.wmax < authFrameMax(sc.lim.MaxFrame) {
		t.Fatalf("bounds: handshake %d, write %d", sc.auth.hsMax, sc.wmax)
	}
	if len(dc.PeerCertificates()) != 0 {
		t.Fatal("certificates before any were asked")
	}
	_ = recvAsync(dc) // hands the certificate response to go-sdk
	req := utils.RequestedCertificateSet{Certifiers: []*ec.PublicKey{keys.LabKey("certifier").PubKey()}}
	if err := dc.auth.peer.RequestCertificates(context.Background(), payee.IdentityKey(), req, 5000); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for len(dc.PeerCertificates()) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	got := dc.PeerCertificates()
	if len(got) != 1 || got[0].SerialNumber != cert.SerialNumber {
		t.Fatalf("peer certificates: %d", len(got))
	}
}

// TestAuthReconnect: a new connection is a new session; a message of the
// old session written on the new one is refused.
func TestAuthReconnect(t *testing.T) {
	p := listenAuth(t, Auth{Wallet: sessionWallet(t, payee)})
	a := Auth{Wallet: sessionWallet(t, payer), Peer: payee.IdentityKey()}
	dc, tp, err := dialTap(t, p, a)
	if err != nil {
		t.Fatal(err)
	}
	sc, got := p.next(t)
	if err := dc.Send(sealAs(t, payer, 1)); err != nil {
		t.Fatal(err)
	}
	if r := waitRecv(t, got); r.err != nil {
		t.Fatal(r.err)
	}
	old := tp.lastGeneral(t)
	_ = dc.Close()
	if r := waitRecv(t, recvAsync(sc)); r.err == nil {
		t.Fatal("the closed connection still reads")
	}

	dc2, tp2, err := dialTap(t, p, a)
	if err != nil {
		t.Fatal(err)
	}
	sc2, got := p.next(t)
	if err := dc2.Send(sealAs(t, payer, 2)); err != nil {
		t.Fatal(err)
	}
	if r := waitRecv(t, got); r.err != nil || r.e.LaneSeq != 2 {
		t.Fatalf("after reconnect: %v", r.err)
	}
	got = recvAsync(sc2)
	if err := WriteFrame(tp2.Conn, old, len(old)+1); err != nil {
		t.Fatal(err)
	}
	if r := waitRecv(t, got); !errors.Is(r.err, ErrSessionMsg) {
		t.Fatalf("old session's message: want refused, got %v", r.err)
	}
}

// TestAuthSendBeforeSession: a listener's connection sends nothing before
// its handshake.
func TestAuthSendBeforeSession(t *testing.T) {
	p := listenAuth(t, Auth{Wallet: sessionWallet(t, payee)})
	raw, err := net.Dial("tcp", p.ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	c, _ := p.next(t)
	if err := c.Send(sealAs(t, payee, 1)); !errors.Is(err, ErrNoSession) {
		t.Fatalf("want ErrNoSession, got %v", err)
	}
}

func TestCheckSession(t *testing.T) {
	for in, want := range map[string]string{"": SessionBRC103, "brc103": SessionBRC103, "plain": SessionPlain} {
		if got, err := CheckSession(in); err != nil || got != want {
			t.Fatalf("%q: %q %v", in, got, err)
		}
	}
	if _, err := CheckSession("brc104"); err == nil {
		t.Fatal("unknown session accepted")
	}
}

// TestReplaySessionNonces: on a BRC-103 session the nonce window is off
// (BRC-103's nonces replace it), while lane_seq and freshness still refuse
// an envelope replayed on a later session.
func TestReplaySessionNonces(t *testing.T) {
	now := t0
	r := NewReplay(ReplayConfig{SessionNonces: true, Freshness: time.Minute, Now: func() time.Time { return now }})
	e1 := seal(t, 1, now, `{}`)
	if err := r.Commit(e1); err != nil {
		t.Fatal(err)
	}
	if err := r.Check(e1); !errors.Is(err, ErrReplay) {
		t.Fatalf("lane_seq replay: %v", err)
	}
	if err := r.Check(seal(t, 2, now.Add(-2*time.Minute), `{}`)); !errors.Is(err, ErrStale) {
		t.Fatalf("stale ts: %v", err)
	}
	for k, st := range r.State() {
		if len(st.Nonces) != 0 {
			t.Fatalf("%s: nonces kept %v", k, st.Nonces)
		}
	}
}
