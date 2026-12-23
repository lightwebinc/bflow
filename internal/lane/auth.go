package lane

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-sdk/auth"
	"github.com/bsv-blockchain/go-sdk/auth/certificates"
	"github.com/bsv-blockchain/go-sdk/auth/utils"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/wallet"

	"github.com/lightwebinc/bflow/core/keys"
)

// Session modes: how a lane connection carries its envelopes.
const (
	// SessionBRC103 carries each envelope as the payload of a BRC-103
	// general message on a mutually authenticated session (go-sdk's
	// auth.Peer). The default between stations.
	SessionBRC103 = "brc103"
	// SessionPlain carries the envelopes bare, as the PoC lane always did.
	SessionPlain = "plain"
)

// CheckSession accepts a session mode; "" is SessionBRC103.
func CheckSession(mode string) (string, error) {
	switch mode {
	case "", SessionBRC103:
		return SessionBRC103, nil
	case SessionPlain:
		return SessionPlain, nil
	}
	return "", fmt.Errorf("lane: session %q: want %s or %s", mode, SessionBRC103, SessionPlain)
}

// DefaultHandshake bounds a BRC-103 handshake.
const DefaultHandshake = 30 * time.Second

// authOverhead is what a BRC-103 message adds around its payload or its
// certificates at most: the members, an identity key, two nonces and a
// signature. It is also the whole bound of a handshake message.
const authOverhead = 4 << 10

// authFrameMax is the frame bound of a BRC-103 connection whose envelopes
// are bound by env: go-sdk writes a payload as a JSON array of numbers, at
// most four bytes per payload byte.
func authFrameMax(env int) int { return 4*env + authOverhead }

// BRC-103 session errors, testable with errors.Is. ErrSessionMsg wraps
// ErrEnvelope, so a read loop that skips a refused envelope skips a refused
// session message too; both are charged to the connection.
var (
	ErrSessionMsg = fmt.Errorf("%w: BRC-103 message refused", ErrEnvelope)
	ErrPeerKey    = errors.New("lane: session peer key refused")
	ErrHandshake  = errors.New("lane: BRC-103 handshake failed")
	ErrNoSession  = errors.New("lane: no authenticated session yet")
)

// Auth configures one side of a BRC-103 session.
type Auth struct {
	// Wallet is this side's identity: its identity key must be the key the
	// envelopes are signed with, so the session and the envelopes name one
	// party (keys.LocalDeriver.SessionWallet).
	Wallet wallet.Interface
	// Peer is the only identity key a dialer accepts: a handshake answered
	// by any other key fails before a message is sent. Required to dial.
	Peer *ec.PublicKey
	// Allow, when set, is asked about a dialer's identity key before the
	// listener answers its handshake; an error refuses the connection.
	Allow func(peer *ec.PublicKey) error
	// Certificates are presented to a peer that asks for them once the
	// session is up (BRC-103 certificate carriage). None are asked of the
	// peer: certificates are carried, not required. Their size sets the room
	// left for a certificate response in the frame bounds.
	Certificates []*certificates.VerifiableCertificate
	// Handshake bounds the handshake, default DefaultHandshake.
	Handshake time.Duration
}

func (a Auth) handshake() time.Duration {
	if a.Handshake <= 0 {
		return DefaultHandshake
	}
	return a.Handshake
}

// PeerCertificates are the certificates the peer has presented, if any,
// once its key is proven (PeerKey).
func (c *Conn) PeerCertificates() []*certificates.VerifiableCertificate {
	if c.auth == nil || !c.auth.ready.Load() {
		return nil
	}
	c.auth.mu.Lock()
	defer c.auth.mu.Unlock()
	return append([]*certificates.VerifiableCertificate(nil), c.auth.certs...)
}

// PeerKey is the identity key the peer has proven on the BRC-103 session:
// nil on a plain connection and until the proof. A dialer has it when its
// handshake returns (the listener signs its initial response). A listener
// has it only once the dialer's first general message has verified: a
// BRC-103 initial request is unsigned, so until then the dialer's key is a
// claim (go-sdk marks the session authenticated on that claim; this side
// does not).
func (c *Conn) PeerKey() *ec.PublicKey {
	if c.auth == nil || !c.auth.ready.Load() {
		return nil
	}
	return c.auth.peerKey
}

// session is a connection's BRC-103 side: go-sdk's auth.Peer over the
// connection's frames, one frame per JSON AuthMessage (the form go-sdk's
// WebSocket transport sends). It is the peer's auth.Transport. go-sdk runs
// the handshake, signs and verifies every message and claims every nonce
// once (BRC-103 replay protection); this side gates the identity key
// strictly before go-sdk parses it, binds the session to one peer key,
// keeps a listener's peer key a claim until a general message proves it,
// and refuses an envelope whose sender is not that key.
type session struct {
	c        *Conn
	a        Auth
	peer     *auth.Peer
	sessions *auth.DefaultSessionManager
	onData   func(context.Context, *auth.AuthMessage) error

	hsMax   int         // frame bound before the session is bound
	bound   atomic.Bool // handshake done: peerKey, peerHex and nonce set
	ready   atomic.Bool // the peer has proven peerKey (see PeerKey)
	peerKey *ec.PublicKey
	peerHex string
	nonce   string // this side's session nonce

	mu    sync.Mutex
	got   []byte // payload of the general message being handled
	gotOK bool
	certs []*certificates.VerifiableCertificate
}

var _ auth.Transport = (*session)(nil)

// quiet drops go-sdk's own logging: every refusal is returned to the caller.
var quiet = slog.New(slog.DiscardHandler)

func newSession(c *Conn, a Auth) (*session, error) {
	if a.Wallet == nil {
		return nil, errors.New("lane: a BRC-103 session needs a wallet")
	}
	room, err := certRoom(a.Certificates)
	if err != nil {
		return nil, err
	}
	s := &session{c: c, a: a, sessions: auth.NewSessionManager(), hsMax: authOverhead + room}
	persist := false
	s.peer = auth.NewPeer(&auth.PeerOptions{
		Wallet: a.Wallet, Transport: s, SessionManager: s.sessions,
		AutoPersistLastSession: &persist, Logger: quiet,
	})
	if s.onData == nil {
		return nil, errors.New("lane: the BRC-103 peer did not register with its transport")
	}
	s.peer.ListenForGeneralMessages(s.general)
	s.peer.ListenForCertificatesRequested(func(ctx context.Context, peer *ec.PublicKey, _ utils.RequestedCertificateSet) error {
		return s.peer.SendCertificateResponse(ctx, peer, s.a.Certificates)
	})
	s.peer.ListenForCertificatesReceived(func(_ context.Context, _ *ec.PublicKey, certs []*certificates.VerifiableCertificate) error {
		s.mu.Lock()
		s.certs = certs
		s.mu.Unlock()
		return nil
	})
	return s, nil
}

// certRoom is the room certs take in a certificate response: their JSON.
func certRoom(certs []*certificates.VerifiableCertificate) (int, error) {
	if len(certs) == 0 {
		return 0, nil
	}
	b, err := json.Marshal(certs)
	if err != nil {
		return 0, fmt.Errorf("lane: certificates: %w", err)
	}
	return len(b), nil
}

// Send implements auth.Transport: one AuthMessage, one frame. Only general
// messages count in the connection's Stats.
func (s *session) Send(_ context.Context, m *auth.AuthMessage) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	if len(b) > s.c.wmax {
		return fmt.Errorf("%w: %d bytes", ErrFrameTooLarge, len(b))
	}
	return s.c.enqueue(b, m.MessageType == auth.MessageTypeGeneral)
}

// OnData implements auth.Transport.
func (s *session) OnData(cb func(context.Context, *auth.AuthMessage) error) error {
	s.onData = cb
	return nil
}

// GetRegisteredOnData implements auth.Transport.
func (s *session) GetRegisteredOnData() (func(context.Context, *auth.AuthMessage) error, error) {
	if s.onData == nil {
		return nil, errors.New("lane: no handler registered")
	}
	return s.onData, nil
}

// general receives a general message go-sdk has verified and claimed; it
// runs inside the read that handed the message to go-sdk.
func (s *session) general(_ context.Context, _ *ec.PublicKey, payload []byte) error {
	s.mu.Lock()
	s.got, s.gotOK = payload, true
	s.mu.Unlock()
	return nil
}

func (s *session) take() ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.got, s.gotOK
	s.got, s.gotOK = nil, false
	return b, ok
}

// decodeAuth parses a frame as an AuthMessage, passing the identity key
// through the strict gate (keys.ParsePubKeyHex) before go-sdk parses it.
func decodeAuth(b []byte) (*auth.AuthMessage, error) {
	var probe struct {
		IdentityKey string `json:"identityKey"`
	}
	if err := json.Unmarshal(b, &probe); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrSessionMsg, err)
	}
	if _, err := keys.ParsePubKeyHex(probe.IdentityKey); err != nil {
		return nil, fmt.Errorf("%w: identity key: %v", ErrSessionMsg, err)
	}
	var m auth.AuthMessage
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrSessionMsg, err)
	}
	return &m, nil
}

// bind records the session this connection carries and raises the read
// bound to the general-message bound. proven says the peer has proven its
// key (a dialer's verified initial response); a listener's peer proves it
// with its first general message (recv).
func (s *session) bind(ps *auth.PeerSession, proven bool) error {
	if ps == nil || !ps.IsAuthenticated || ps.PeerIdentityKey == nil {
		return fmt.Errorf("%w: session not authenticated", ErrHandshake)
	}
	if s.a.Peer != nil && !ps.PeerIdentityKey.IsEqual(s.a.Peer) {
		return fmt.Errorf("%w: %x", ErrPeerKey, ps.PeerIdentityKey.Compressed())
	}
	s.peerKey = ps.PeerIdentityKey
	s.peerHex = keys.PubKeyHex(ps.PeerIdentityKey)
	s.nonce = ps.SessionNonce
	s.c.rmax = max(authFrameMax(s.c.lim.MaxFrame), s.hsMax)
	s.bound.Store(true)
	s.ready.Store(proven)
	return nil
}

// initiate runs the dialer's handshake: go-sdk sends the initial request
// naming the expected peer key, and this side reads frames until the
// response has been verified and the session bound. A response from any
// other key fails (go-sdk's session-peer check). Before the response only a
// certificate response is taken: a certificate request would make go-sdk
// answer on a session not yet authenticated, which starts a second
// handshake from inside this read loop, so it fails the handshake.
func (s *session) initiate(ctx context.Context) error {
	if s.a.Peer == nil {
		return fmt.Errorf("%w: dialing needs the peer's identity key", ErrPeerKey)
	}
	hs := s.a.handshake()
	hctx, cancel := context.WithTimeout(ctx, hs)
	defer cancel()
	type result struct {
		ps  *auth.PeerSession
		err error
	}
	done := make(chan result, 1)
	go func() {
		ps, err := s.peer.GetAuthenticatedSession(hctx, s.a.Peer, int(hs/time.Millisecond))
		done <- result{ps, err}
		if err != nil {
			_ = s.c.c.SetReadDeadline(time.Now()) // end the read below
		}
	}()
	fail := func(err error) error {
		cancel()
		<-done
		return err
	}
	_ = s.c.c.SetReadDeadline(time.Now().Add(hs))
	for {
		b, err := ReadFrame(s.c.c, s.hsMax)
		if err != nil {
			cancel()
			if r := <-done; r.err != nil {
				return fmt.Errorf("%w: %w", ErrHandshake, r.err)
			}
			return fmt.Errorf("%w: %w", ErrHandshake, err)
		}
		m, err := decodeAuth(b)
		if err != nil {
			return fail(fmt.Errorf("%w: %w", ErrHandshake, err))
		}
		switch m.MessageType {
		case auth.MessageTypeInitialResponse, auth.MessageTypeCertificateResponse:
		default:
			return fail(fmt.Errorf("%w: %s during the handshake", ErrHandshake, m.MessageType))
		}
		if err := s.onData(hctx, m); err != nil {
			if errors.Is(err, auth.ErrSessionPeerMismatch) {
				return fail(fmt.Errorf("%w: %x answered: %w", ErrPeerKey, m.IdentityKey.Compressed(), err))
			}
			return fail(fmt.Errorf("%w: %w", ErrHandshake, err))
		}
		if m.MessageType == auth.MessageTypeInitialResponse {
			r := <-done
			if r.err != nil {
				return fmt.Errorf("%w: %w", ErrHandshake, r.err)
			}
			return s.bind(r.ps, true)
		}
	}
}

// respond runs the listener's side of the handshake on the connection's
// first frame, which must be an initial request, read under the handshake
// bound. The request is unsigned: Allow and the session see the key it
// claims, which stays a claim until recv verifies a general message.
func (s *session) respond() error {
	_ = s.c.c.SetReadDeadline(time.Now().Add(s.a.handshake()))
	b, err := ReadFrame(s.c.c, s.hsMax)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrHandshake, err)
	}
	m, err := decodeAuth(b)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrHandshake, err)
	}
	if m.MessageType != auth.MessageTypeInitialRequest {
		return fmt.Errorf("%w: %s before the initial request", ErrHandshake, m.MessageType)
	}
	if s.a.Allow != nil {
		if err := s.a.Allow(m.IdentityKey); err != nil {
			return fmt.Errorf("%w: %w", ErrPeerKey, err)
		}
	}
	if err := s.onData(context.Background(), m); err != nil {
		return fmt.Errorf("%w: %w", ErrHandshake, err)
	}
	ps, err := s.sessions.GetSession(m.IdentityKey.ToDERHex())
	if err != nil {
		return fmt.Errorf("%w: %w", ErrHandshake, err)
	}
	return s.bind(ps, false)
}

// send carries a signed envelope as a general message on the session; a
// listener sends nothing until its peer has proven its key.
func (s *session) send(b []byte) error {
	if !s.ready.Load() {
		return ErrNoSession
	}
	return s.peer.ToPeerOnSession(context.Background(), b, s.nonce)
}

// recv reads until a general message yields an envelope from the session's
// peer, or a refusal or a read error. Handshake messages after the session
// is bound are refused; certificate messages are handed to go-sdk.
func (s *session) recv() (*Envelope, []byte, error) {
	c := s.c
	if !s.bound.Load() {
		if err := s.respond(); err != nil {
			_ = c.Close()
			return nil, nil, err
		}
	}
	for {
		if c.closed.Load() {
			return nil, nil, ErrClosed
		}
		_ = c.c.SetReadDeadline(time.Now().Add(c.lim.Idle))
		b, err := ReadFrame(c.c, c.rmax)
		if err != nil {
			_ = c.Close()
			return nil, nil, err
		}
		m, err := decodeAuth(b)
		if err != nil {
			return nil, nil, c.refuse(true, err)
		}
		switch m.MessageType {
		case auth.MessageTypeGeneral:
		case auth.MessageTypeCertificateRequest, auth.MessageTypeCertificateResponse:
			if err := s.onData(context.Background(), m); err != nil {
				return nil, nil, c.refuse(false, fmt.Errorf("%w: %w", ErrSessionMsg, err))
			}
			continue
		default:
			return nil, nil, c.refuse(false, fmt.Errorf("%w: %s on a bound session", ErrSessionMsg, m.MessageType))
		}
		s.take()
		if err := s.onData(context.Background(), m); err != nil {
			return nil, nil, c.refuse(true, fmt.Errorf("%w: %w", ErrSessionMsg, err))
		}
		payload, ok := s.take()
		if !ok {
			return nil, nil, c.refuse(true, fmt.Errorf("%w: no payload delivered", ErrSessionMsg))
		}
		// go-sdk has verified the message's signature under peerKey on
		// this session: the peer's key is proven.
		s.ready.Store(true)
		e, err := Decode(payload, c.lim.MaxFrame)
		if err != nil {
			return nil, nil, c.refuse(true, err)
		}
		if e.Sender != s.peerHex {
			return nil, nil, c.refuse(true, fmt.Errorf("%w: %w: envelope sender is not the session's peer", ErrSessionMsg, ErrPeerKey))
		}
		return e, payload, nil
	}
}
