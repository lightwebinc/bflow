package station

import (
	"cmp"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/lane"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/summary"
)

// Server is a payee: it listens on the payment lane (loopback only in
// bflow), accepts contracts, and runs one Station per channel. In bound mode it
// is the operator's channel service and key holder (the claim and treasury
// stand-in: it counter-signs refunds and completes settlements); in
// sovereign mode it is the station's payee half.
type Server struct {
	mu       sync.Mutex
	propMu   sync.Mutex // serializes CONTRACT_PROPOSE handling (the admission bounds)
	cfg      Config
	lim      Limits
	stateDir string
	stations map[string]*Station
	failed   map[string]*failedRestore
	reg      *channel.Registry
	preSeq   map[string]uint64
	replay   *lane.Replay
	verifier lane.Verifier
	ln       *lane.Listener
	conns    map[*lane.Conn]int // live connections -> contracts accepted on each
	wg       sync.WaitGroup
	ctx      context.Context
	cancel   context.CancelFunc
}

// Limits bound what unauthenticated proposers can make a payee server hold
// (example bounds; admission control proper, such as identity
// certificates, a proof of funds before acceptance or the broker's subject
// records, is the operations seam, docs/seams.md).
type Limits struct {
	// MaxChannels bounds the stations a server holds (default 4096).
	MaxChannels int
	// MaxUnfunded bounds accepted contracts with no funded leg yet (default
	// 64): each holds a station and a state file.
	MaxUnfunded int
	// MaxUnfundedPerPayer bounds them per payer identity (default 2).
	MaxUnfundedPerPayer int
	// MaxAcceptsPerConn bounds the contracts accepted on one connection
	// (default 4).
	MaxAcceptsPerConn int
	// UnfundedTTL expires an accepted contract whose first leg is not
	// funded within it (default 1 hour): its station and state file are
	// dropped (its channel id stays claimed).
	UnfundedTTL time.Duration
	// RestoreRetry is how often a channel whose restore failed is retried
	// (default 30 s).
	RestoreRetry time.Duration
}

// DefaultUnfundedTTL is how long a payee keeps an accepted contract with no
// funded leg. A payer's Policy.FirstLegWindow is derived from it.
const DefaultUnfundedTTL = time.Hour

// unfundedTTL is UnfundedTTL with its default.
func (l *Limits) unfundedTTL() time.Duration {
	if l.UnfundedTTL <= 0 {
		return DefaultUnfundedTTL
	}
	return l.UnfundedTTL
}

func (l *Limits) defaults() {
	if l.MaxChannels <= 0 {
		l.MaxChannels = 4096
	}
	if l.MaxUnfunded <= 0 {
		l.MaxUnfunded = 64
	}
	if l.MaxUnfundedPerPayer <= 0 {
		l.MaxUnfundedPerPayer = 2
	}
	if l.MaxAcceptsPerConn <= 0 {
		l.MaxAcceptsPerConn = 4
	}
	l.UnfundedTTL = l.unfundedTTL()
	if l.RestoreRetry <= 0 {
		l.RestoreRetry = 30 * time.Second
	}
}

// failedRestore is a channel whose state file did not restore: kept on disk
// untouched, its channel id refused to new proposals, its gate held on the
// persisted snapshot (when it could be read), and retried by Sweep.
type failedRestore struct {
	path string
	err  error
	gate *enforce.Gate
	next time.Time
}

// NewServer returns a payee server. cfg is the template every channel's
// station uses (Role payee, the payee's deriver, schedules, chain, board);
// stateDir, when set, holds one state file per channel and is restored
// from.
//
// A channel whose state file does not restore does not stop the server: it
// is logged, its file is kept, its gate is held on the persisted snapshot,
// and Sweep retries it (a chain outage at restart is ErrRetry, not a bad
// file).
func NewServer(ctx context.Context, cfg Config, stateDir string) (*Server, error) {
	cfg.Role = contract.RolePayee
	if err := cfg.check(); err != nil {
		return nil, err
	}
	cctx, cancel := context.WithCancel(ctx)
	sv := &Server{
		cfg: cfg, lim: cfg.Limits, stateDir: stateDir, stations: map[string]*Station{}, failed: map[string]*failedRestore{},
		reg: channel.NewRegistry(), preSeq: map[string]uint64{}, conns: map[*lane.Conn]int{}, ctx: cctx, cancel: cancel,
	}
	sv.lim.defaults()
	// The pre-contract window only refuses duplicate proposals (which are
	// idempotent anyway): it evicts its oldest entry rather than refuse
	// every newcomer once full.
	rc := cfg.replayConfig()
	rc.Evict = true
	sv.replay = lane.NewReplay(rc)
	if stateDir == "" {
		if cfg.ClearWalletHold != "" {
			cancel()
			return nil, fmt.Errorf("%w: a wallet hold is to be cleared (key id %q) and there is no state directory", ErrConfig, cfg.ClearWalletHold)
		}
		return sv, nil
	}
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		cancel()
		return nil, err
	}
	ents, err := os.ReadDir(stateDir)
	if err != nil {
		cancel()
		return nil, err
	}
	cleared := false
	for _, e := range ents {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".json") || len(name) != 64+5 {
			continue
		}
		c := cfg
		c.StatePath = filepath.Join(stateDir, name)
		st, err := Restore(ctx, c)
		if err != nil {
			if cfg.ClearWalletHold != "" && HoldsWalletHold(c.StatePath, cfg.ClearWalletHold) {
				cleared = true // cleared when its restore is retried
			}
			sv.restoreFailed(name[:64], c.StatePath, err)
			continue
		}
		cleared = cleared || st.holdCleared
		sv.install(st)
	}
	if cfg.ClearWalletHold != "" && !cleared {
		cancel()
		return nil, fmt.Errorf("%w: a wallet hold is to be cleared (key id %q) and no channel's state file holds it", ErrConfig, cfg.ClearWalletHold)
	}
	return sv, nil
}

// HoldsWalletHold reports whether the state file at path holds a wallet
// hold at keyID.
func HoldsWalletHold(path, keyID string) bool {
	sf, err := readState(path)
	return err == nil && sf.Snap.Wallet.Hold != nil && sf.Snap.Wallet.Hold.KeyID == keyID
}

// install registers a restored station.
func (sv *Server) install(st *Station) {
	chID := st.Channel()
	payer, _ := st.Contract().PayerKey()
	_ = sv.reg.Claim(payer, chID)
	sv.mu.Lock()
	sv.stations[chID.String()] = st
	delete(sv.failed, chID.String())
	sv.mu.Unlock()
}

// logf reports a server-level event through cfg.Log.
func (sv *Server) logf(ch, kind, format string, args ...any) {
	if sv.cfg.Log != nil {
		sv.cfg.Log(contract.RolePayee, ch, Event{At: fmtTime(sv.cfg.Now().UTC()), Kind: kind, Detail: fmt.Sprintf(format, args...)})
	}
}

// restoreFailed records a channel whose restore failed and holds its gate
// on the persisted snapshot.
func (sv *Server) restoreFailed(ch, path string, err error) {
	f := &failedRestore{path: path, err: err, next: sv.cfg.Now().Add(sv.lim.RestoreRetry)}
	g, funded := heldGate(sv.cfg, path)
	if g != nil && g.Config().Channel == ch {
		f.gate = g
		if funded && sv.cfg.Board != nil {
			sv.cfg.Board.Add(g)
		}
	}
	sv.mu.Lock()
	sv.failed[ch] = f
	sv.mu.Unlock()
	sv.logf(ch, "restore_failed", "%v (state file kept; gate held on its snapshot; retried every %s)", err, sv.lim.RestoreRetry)
}

// heldGate rebuilds a channel's gate from its state file alone (no journal
// replay, no chain): the persisted gate snapshot, and whether a leg was ever
// funded. It returns nil when the file cannot be read.
func heldGate(cfg Config, path string) (*enforce.Gate, bool) {
	sf, err := readState(path)
	if err != nil {
		return nil, false
	}
	c, err := contract.Decode(sf.Contract)
	if err != nil {
		return nil, false
	}
	g, err := newGateFor(c, cfg.Escalator, func() time.Time { return cfg.Now().UTC() })
	if err != nil {
		return nil, false
	}
	if sf.Snap.Gate != nil {
		_ = g.Restore(*sf.Snap.Gate)
	}
	if cfg.Policy.MeterServes != nil && cfg.Policy.MeterServes(c) != nil {
		g.SetStop(enforce.ReasonNoMeter)
	}
	funded := false
	for _, l := range sf.Snap.Legs {
		if l != nil && (l.State == "funded" || l.State == "settled") {
			funded = true
		}
	}
	return g, funded
}

// Failed lists the channels whose restore failed, with the reason.
func (sv *Server) Failed() map[string]string {
	sv.mu.Lock()
	defer sv.mu.Unlock()
	out := make(map[string]string, len(sv.failed))
	for ch, f := range sv.failed {
		out[ch] = f.err.Error()
	}
	return out
}

// Sweep is the server's housekeeping, run every tick (Step runs it): it
// retries failed restores, ticks their held gates (so a held funded gate
// goes stale and then throttles, never drops), and expires accepted
// contracts that were never funded within Limits.UnfundedTTL.
func (sv *Server) Sweep(ctx context.Context) {
	now := sv.cfg.Now()
	sv.mu.Lock()
	var retry []string
	for ch, f := range sv.failed {
		if f.gate != nil {
			f.gate.Tick(now.UTC())
		}
		if !now.Before(f.next) {
			f.next = now.Add(sv.lim.RestoreRetry)
			retry = append(retry, ch)
		}
	}
	sv.mu.Unlock()
	sort.Strings(retry)
	for _, ch := range retry {
		sv.mu.Lock()
		f := sv.failed[ch]
		sv.mu.Unlock()
		if f == nil {
			continue
		}
		c := sv.cfg
		c.StatePath = f.path
		st, err := Restore(ctx, c)
		if err != nil {
			sv.mu.Lock()
			f.err = err
			sv.mu.Unlock()
			continue
		}
		sv.install(st)
		sv.logf(ch, "restore", "channel restored on retry")
	}
	for _, st := range sv.Stations() {
		st.mu.Lock()
		expire := false
		if st.snap.Status == StatusAccepted && !st.snap.Closed && !st.gone && !st.fundedOnceLocked() {
			if at, err := canon.ParseTime(st.snap.AcceptedAt); err == nil && now.Sub(at) >= sv.lim.UnfundedTTL {
				expire = true
				st.gone = true
				st.logLocked("contract_expired", "no leg funded within %s of acceptance: station and state file dropped (the channel id stays claimed)", sv.lim.UnfundedTTL)
			}
		}
		path, ch := st.cfg.StatePath, st.ch.String()
		st.mu.Unlock()
		if !expire {
			continue
		}
		sv.mu.Lock()
		delete(sv.stations, ch)
		sv.mu.Unlock()
		if sv.cfg.Board != nil {
			if g := sv.cfg.Board.Gate(ch); g != nil && g == st.Gate() {
				sv.cfg.Board.Remove(ch)
			}
		}
		if path != "" {
			st.mu.Lock()
			if st.tee != nil {
				st.tee.close()
			}
			st.mu.Unlock()
			_ = os.Remove(path)
			_ = os.Remove(teePath(path))
		}
	}
}

// Listen starts serving the payment lane on a loopback address, in the
// configured session mode (Config.Session). On BRC-103 any dialer may
// authenticate; every envelope on its session must be signed by the
// session's key, so a contract's payer is the session's peer.
func (sv *Server) Listen(addr string) error {
	var ln *lane.Listener
	var err error
	if sv.cfg.Session == lane.SessionBRC103 {
		var a lane.Auth
		if a, err = sv.cfg.laneAuth(nil); err != nil {
			return err
		}
		ln, err = lane.ListenAuth(addr, sv.cfg.Lane, 0, a)
	} else {
		ln, err = lane.Listen(addr, sv.cfg.Lane, 0)
	}
	if err != nil {
		return err
	}
	sv.mu.Lock()
	sv.ln = ln
	sv.mu.Unlock()
	sv.wg.Add(1)
	go func() {
		defer sv.wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			sv.mu.Lock()
			sv.conns[c] = 0
			sv.mu.Unlock()
			sv.wg.Add(1)
			go func() {
				defer sv.wg.Done()
				sv.serveConn(c)
				sv.mu.Lock()
				delete(sv.conns, c)
				sv.mu.Unlock()
			}()
		}
	}()
	return nil
}

// Addr is the lane address.
func (sv *Server) Addr() string {
	sv.mu.Lock()
	defer sv.mu.Unlock()
	if sv.ln == nil {
		return ""
	}
	return sv.ln.Addr().String()
}

// Close stops the listener and every connection and waits for them.
func (sv *Server) Close() {
	sv.cancel()
	sv.mu.Lock()
	if sv.ln != nil {
		_ = sv.ln.Close()
	}
	for c := range sv.conns {
		_ = c.Close()
	}
	sv.mu.Unlock()
	sv.wg.Wait()
}

// Station returns a channel's station, or nil.
func (sv *Server) Station(channelID string) *Station {
	sv.mu.Lock()
	defer sv.mu.Unlock()
	return sv.stations[channelID]
}

// Stations lists the stations by channel id.
func (sv *Server) Stations() []*Station {
	sv.mu.Lock()
	defer sv.mu.Unlock()
	ids := make([]string, 0, len(sv.stations))
	for id := range sv.stations {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	out := make([]*Station, 0, len(ids))
	for _, id := range ids {
		out = append(out, sv.stations[id])
	}
	return out
}

// Step runs the server's Sweep and every station's step.
func (sv *Server) Step(ctx context.Context) {
	sv.Sweep(ctx)
	for _, st := range sv.Stations() {
		if ctx.Err() != nil {
			return
		}
		st.Step(ctx)
	}
}

func (sv *Server) serveConn(c *lane.Conn) {
	for {
		e, raw, err := c.Recv()
		if err != nil {
			if errors.Is(err, lane.ErrEnvelope) {
				continue // counted against the connection by Recv
			}
			return
		}
		sv.route(c, e, raw)
		c.MarkHandled()
	}
}

func (sv *Server) route(c *lane.Conn, e *lane.Envelope, raw []byte) {
	if e.Type == contract.TypePropose {
		sv.onPropose(c, e, raw)
		return
	}
	st := sv.Station(e.ChannelID)
	if st == nil {
		_ = c.Fault()
		return
	}
	st.Handle(sv.ctx, c, e, raw)
}

// ConnStats sums the frame counters of the server's live connections.
func (sv *Server) ConnStats() lane.Stats {
	sv.mu.Lock()
	defer sv.mu.Unlock()
	var t lane.Stats
	for c := range sv.conns {
		st := c.Stats()
		t.Queued += st.Queued
		t.Written += st.Written
		t.Handled += st.Handled
	}
	return t
}

// onPropose handles CONTRACT_PROPOSE: the proposal is signed by the payer
// party of the contract it carries, for this payee, on a channel id not used
// with this payer before, pinning schedules this payee holds, and acceptable
// to the payee's policy. It answers CONTRACT_ACCEPT or CONTRACT_REJECT
// (with a counter-proposal when the policy offers one).
func (sv *Server) onPropose(conn *lane.Conn, e *lane.Envelope, raw []byte) {
	sv.propMu.Lock()
	defer sv.propMu.Unlock()
	pb, err := contract.DecodePropose(e.Body)
	if err != nil {
		_ = conn.Fault()
		return
	}
	c := &pb.Contract
	if c.ChannelID != e.ChannelID {
		_ = conn.Fault()
		return
	}
	if err := sv.replay.Check(e); err != nil {
		_ = conn.Fault()
		return
	}
	u, err := e.Unsigned()
	if err != nil {
		return
	}
	sig, err := hex.DecodeString(e.Sig)
	if err != nil {
		_ = conn.Fault()
		return
	}
	role, err := contract.VerifyParty(c, e.Sender, u, sig)
	if err != nil || role != contract.RolePayer {
		_ = conn.Fault()
		return
	}
	if err := sv.replay.Commit(e); err != nil {
		return
	}
	self := sv.cfg.Deriver.IdentityKey()
	if r, err := c.RoleOf(self); err != nil || r != contract.RolePayee {
		sv.reject(conn, c, "not_payee", nil)
		return
	}
	if old := sv.Station(c.ChannelID); old != nil {
		old.mu.Lock()
		same := old.hash == mustHash(c)
		status := old.snap.Status
		old.mu.Unlock()
		if same && status == StatusAccepted {
			// A resend of an accepted proposal: answer ACCEPT again on the
			// connection that asked, without making it the channel's
			// connection (a replayed proposal must not redirect it).
			old.mu.Lock()
			if b, err := (&contract.AcceptBody{ContractHash: hex.EncodeToString(old.hash[:])}).Encode(); err == nil {
				old.snap.OutSeq++
				if e, err := lane.Seal(lane.DeriverSigner{D: old.cfg.Deriver}, old.ch, contract.TypeAccept, old.snap.OutSeq, old.now(), b); err == nil {
					_ = conn.Send(e)
				}
			}
			old.finishLocked()
			old.mu.Unlock()
			return
		}
		sv.reject(conn, c, "channel_id_in_use", nil)
		return
	}
	if reason := sv.admit(conn, c); reason != "" {
		sv.reject(conn, c, reason, nil)
		return
	}
	scfg := sv.cfg
	if sv.stateDir != "" {
		scfg.StatePath = filepath.Join(sv.stateDir, c.ChannelID+".json")
	}
	// The payee accepts by its own settings: every agreement document held,
	// and party limits no looser than its own.
	err = scfg.assent(c, contract.RolePayee, true)
	var st *Station
	if err == nil {
		st, err = newStation(scfg, c)
	}
	if err != nil {
		reason := "invalid"
		switch {
		case errors.Is(err, ErrTermsNotHeld):
			reason = "terms_not_held"
		case errors.Is(err, ErrPartyLimits):
			reason = RefusePartyLimits
			sv.logf(c.ChannelID, "contract", "refused the proposal: %v", err)
		case errors.Is(err, ErrPolicy):
			reason = "rate_schedule_not_held"
		}
		var counter *contract.Contract
		if sv.cfg.Policy.AcceptContract != nil {
			_, counter = sv.cfg.Policy.AcceptContract(c)
		}
		sv.reject(conn, c, reason, counter)
		return
	}
	if sv.cfg.Policy.AcceptContract != nil {
		if reason, counter := sv.cfg.Policy.AcceptContract(c); reason != "" {
			sv.reject(conn, c, reason, counter)
			return
		}
	}
	payer, _ := c.PayerKey()
	if err := sv.reg.Claim(payer, st.ch); err != nil {
		sv.reject(conn, c, "channel_id_reused", nil)
		return
	}
	st.mu.Lock()
	sv.mu.Lock()
	st.snap.OutSeq = sv.preSeq[c.ChannelID]
	sv.stations[c.ChannelID] = st
	if _, ok := sv.conns[conn]; ok {
		sv.conns[conn]++
	}
	sv.mu.Unlock()
	st.attachLocked(conn)
	st.snap.Status = StatusAccepted
	st.snap.AcceptedAt = fmtTime(st.now())
	st.teeLocked(teeEnv, raw)
	ab, err := contract.Accept(c)
	if err == nil {
		var b []byte
		if b, err = ab.Encode(); err == nil {
			_ = st.sendLocked(contract.TypeAccept, b)
			st.snap.AcceptSigned = st.lastSent
		}
	}
	st.logLocked("contract", "accepted contract %x (%s, %s, subjects %v)", st.hash[:6], c.Arrangement.Mode, c.Arrangement.LeafSchema, c.Arrangement.Subjects)
	// The gate goes on the board once a leg is funded (boardLocked): an
	// unfunded contract names no subject in the feed.
	st.finishLocked()
	st.mu.Unlock()
}

// admit applies the admission bounds and subject ownership to a proposal
// that verified, returning a CONTRACT_REJECT reason or "". Called under
// propMu.
func (sv *Server) admit(conn *lane.Conn, c *contract.Contract) string {
	payer := c.Parties.Payer.IdentityKey
	sv.mu.Lock()
	_, failed := sv.failed[c.ChannelID]
	perConn := sv.conns[conn]
	sv.mu.Unlock()
	switch {
	case failed:
		return "channel_unavailable"
	case perConn >= sv.lim.MaxAcceptsPerConn:
		return "too_many_contracts_on_connection"
	}
	if reason := sv.subjectAllowed(c); reason != "" {
		return reason
	}
	sts := sv.Stations()
	if len(sts) >= sv.lim.MaxChannels {
		return "server_full"
	}
	unfunded, mine := 0, 0
	for _, st := range sts {
		st.mu.Lock()
		open := !st.snap.Closed && !st.gone
		funded := st.fundedOnceLocked()
		other := st.c.Parties.Payer.IdentityKey
		var held string
		if open && other != payer {
			for _, s := range st.c.Arrangement.Subjects {
				if slices.Contains(c.Arrangement.Subjects, s) {
					held = s
					break
				}
			}
		}
		st.mu.Unlock()
		if held != "" {
			// Another payer's open channel pays for this subject: a second
			// payer may not name it (the feed would otherwise merge a
			// stranger's state into the owner's).
			return "subject_held"
		}
		if open && !funded {
			unfunded++
			if other == payer {
				mine++
			}
		}
	}
	switch {
	case unfunded >= sv.lim.MaxUnfunded:
		return "too_many_unfunded"
	case mine >= sv.lim.MaxUnfundedPerPayer:
		return "too_many_unfunded_for_payer"
	}
	return ""
}

// subjectAllowed is subject ownership at proposal time, returning a
// CONTRACT_REJECT reason or "". Policy.SubjectAllowed decides when set (the
// broker record seam, such as bflow-payee -subject-owners): a subject it
// refuses is subject_not_owned. By default a gateway-v1 subject, a publisher
// key, must be the payer's own identity key (subject_not_payer; a network
// paying on a publisher's behalf needs that seam), and other schemas'
// subjects are first come, first held (subject_held).
func (sv *Server) subjectAllowed(c *contract.Contract) string {
	for _, s := range c.Arrangement.Subjects {
		if f := sv.cfg.Policy.SubjectAllowed; f != nil {
			if !f(c, s) {
				return RefuseSubjectNotOwned
			}
			continue
		}
		if c.Arrangement.LeafSchema == contract.SchemaBgwV1 && s != c.Parties.Payer.IdentityKey {
			return "subject_not_payer"
		}
	}
	return ""
}

func mustHash(c *contract.Contract) [32]byte {
	h, _ := c.Hash()
	return h
}

// reject answers CONTRACT_REJECT, signed on the proposal's channel with the
// server's pre-contract lane counter (a later station continues it).
func (sv *Server) reject(conn *lane.Conn, c *contract.Contract, reason string, counter *contract.Contract) {
	rb, err := contract.Reject(c, reason, counter)
	if err != nil {
		if rb, err = contract.Reject(c, reason, nil); err != nil {
			return
		}
	}
	b, err := rb.Encode()
	if err != nil {
		return
	}
	ch, err := c.Channel()
	if err != nil {
		return
	}
	sv.mu.Lock()
	sv.preSeq[c.ChannelID]++
	seq := sv.preSeq[c.ChannelID]
	sv.mu.Unlock()
	e, err := lane.Seal(lane.DeriverSigner{D: sv.cfg.Deriver}, ch, contract.TypeReject, seq, sv.cfg.Now().UTC(), b)
	if err != nil {
		return
	}
	_ = conn.Send(e)
}

// --- the payee station ---

func (s *Station) handlePayeeLocked(ctx context.Context, e *lane.Envelope, raw []byte) {
	switch e.Type {
	case channel.TypeCommitment:
		// The lazy path defers the envelope signature, never the sender:
		// only an envelope that names the payer can reach Accept.
		if e.Sender != keys.PubKeyHex(s.peer) {
			_ = s.faultLocked("commitment sender is not the payer")
			return
		}
		if s.admitLocked(e, true) {
			s.onCommitmentLocked(ctx, e, raw)
		}
		return
	}
	if !s.admitLocked(e, false) {
		return
	}
	switch e.Type {
	case channel.TypeOpen:
		s.onOpenLocked(ctx, e)
	case channel.TypeFunded:
		s.onFundedLocked(ctx, e.Body)
	case channel.TypeReanchorPropose:
		s.onReanchorProposeLocked(ctx, e.Body)
	case channel.TypeReanchorComplete:
		s.onReanchorCompleteLocked(ctx, e.Body)
	case lane.TypeMeterSummary:
		s.onPeerSummaryLocked(ctx, e, raw)
	case channel.TypeClose:
		cl, err := channel.DecodeClose(e.Body)
		if err == nil {
			s.teeLocked(teeEnv, raw)
			if cl.FinalPeriod != 0 {
				s.onCloseNoticeLocked(cl)
				break
			}
			if s.snap.Closed {
				break
			}
			if s.netSettleLocked() {
				// A net-settle half closes with its own station's close; the
				// peer's close comes as a close notice.
				s.logOnceLocked("net plain close", "lane_refused", "a CLOSE without a final period on a net-settle half (ignored)")
				break
			}
			s.logLocked("close_requested", "payer requested close: %s", cl.Reason)
			s.closeIdleLocked(cl.Reason)
			if !s.snap.Closed {
				s.payerClosed = "the payer closed: " + cl.Reason
			}
		}
	case channel.TypeNetSettlement:
		s.onNetSettlementLocked(e.Body)
	default:
		s.logLocked("lane_refused", "unexpected %s from the payer", e.Type)
	}
}

func (s *Station) onOpenLocked(ctx context.Context, e *lane.Envelope) {
	o, err := channel.DecodeOpen(e.Body)
	if err != nil {
		_ = s.faultLocked("open body")
		return
	}
	if b, ok := s.snap.Acks[o.Leg]; ok {
		li := s.snap.Legs[o.Leg]
		same := li == nil || (li.FundingTxid == o.FundingOutpoint.Txid.String() && li.FundingVout == o.FundingOutpoint.Index && li.RefundLockTime == o.RefundLockTime)
		if same {
			if s.onFileLocked() {
				_ = s.sendLocked(channel.TypeOpenAck, b) // a resend
			}
			return
		}
		// Another open of a counter-signed leg: the payer replaces an open
		// whose acknowledgement it never had. The core takes it only
		// for an unfunded leg whose refund lock time is now too near the
		// tip; never while funding evidence for the leg waits for depth.
		if _, waiting := s.snap.PendingFunded[o.Leg]; waiting || (li.State != "acked") {
			s.logOnceLocked(fmt.Sprintf("reopen %d", o.Leg), "open_refused", "leg %d: a replacement open, and the leg is %s (funding evidence waiting: %v)", o.Leg, li.State, waiting)
			return
		}
	}
	if s.noMeter != "" {
		// The payer sends CHANNEL_OPEN again.
		s.logOnceLocked(fmt.Sprintf("open unmetered %d", o.Leg), "open_deferred", "leg %d: the configured meter cannot serve this channel; the refund is counter-signed once it can", o.Leg)
		return
	}
	h, ok := s.heightOKLocked(ctx)
	if !ok {
		// Never counter-sign a refund against an unknown tip: its lock time
		// may already be final. The payer resends CHANNEL_OPEN.
		s.logLocked("open_deferred", "leg %d: chain tip unknown, refund not counter-signed yet", o.Leg)
		return
	}
	_, replacing := s.snap.Acks[o.Leg]
	if o.Leg > 1 && s.creditOutLocked(o.Leg-1) {
		// The leg before pays credit back in a transaction not mined yet:
		// its net, this leg's base, is not known. The payer resends
		// CHANNEL_OPEN, and replaces it when its refund lock time comes near.
		s.logOnceLocked(fmt.Sprintf("open owed %d", o.Leg), "open_deferred", "leg %d: a return of credit of leg %d is not mined yet; the refund is counter-signed once it is, or once it can never be", o.Leg, o.Leg-1)
		return
	}
	ack, err := s.payee.AckOpen(o, h)
	if err != nil {
		s.logOnceLocked(fmt.Sprintf("open %d", o.Leg), "open_refused", "leg %d: %v", o.Leg, err)
		return
	}
	if replacing {
		s.logLocked("open_replaced", "leg %d: the payer replaced an open whose refund lock time %d is now too near the tip %d; the new one locks at %d", o.Leg, s.snap.Legs[o.Leg].RefundLockTime, h, o.RefundLockTime)
	}
	s.journal(op{K: opAckOpen, H: h, A: e.Body})
	b, err := ack.Encode()
	if err != nil {
		return
	}
	s.snap.Acks[o.Leg] = b
	s.snap.Legs[o.Leg] = &legInfo{
		Index: o.Leg, DepositSat: o.DepositSat, SettleFeeSat: o.SettleFeeSat, RefundLockTime: o.RefundLockTime,
		FundingTxid: o.FundingOutpoint.Txid.String(), FundingVout: o.FundingOutpoint.Index, ReanchorOf: o.ReanchorOf,
		State: "acked", Base: baseAfterPrev(s.snap.Legs, o.Leg),
	}
	if o.ReanchorOf != 0 {
		s.logLocked("refund_countersigned", "leg %d: refund of the re-anchor's output 1 counter-signed before the settlement is released (%d sat carried on, refund lock time %d, tip %d)", o.Leg, o.DepositSat, o.RefundLockTime, h)
	} else {
		s.logLocked("refund_countersigned", "leg %d: refund counter-signed before funding (deposit %d, refund lock time %d, tip %d)", o.Leg, o.DepositSat, o.RefundLockTime, h)
	}
	// On file before the counter-signature leaves: a payee that forgot it
	// signed this refund could sign another for the same output. The payer
	// sends CHANNEL_OPEN again and is answered from the file.
	if err := s.durableLocked(); err != nil {
		return
	}
	s.prederiveKeysLocked()
	_ = s.sendLocked(channel.TypeOpenAck, b)
}

// onFileLocked reports whether the station's state is on file, saving it
// now if the last save failed.
func (s *Station) onFileLocked() bool {
	return s.saveErr == nil || s.durableLocked() == nil
}

func (s *Station) onFundedLocked(ctx context.Context, body []byte) {
	f, err := channel.DecodeFunded(body)
	if err != nil {
		_ = s.faultLocked("funded body")
		return
	}
	if l := s.snap.Legs[f.Leg]; l != nil && l.State != "acked" {
		return // a resend for a leg already funded: the payer has not seen it acknowledged yet
	}
	if f.Leg > 1 && s.creditOutLocked(f.Leg-1) {
		// Counter-signed before a return of the leg before was built (the
		// open was past its refund lock time, and the tip went back), or by
		// an earlier version: not counted on the old net while the return
		// may be mined.
		s.logOnceLocked(fmt.Sprintf("funded owed %d", f.Leg), "funding_waits", "leg %d: funding evidence kept while a return of credit of leg %d is not mined", f.Leg, f.Leg-1)
		s.snap.PendingFunded[f.Leg] = append(json.RawMessage(nil), body...)
		return
	}
	rt := s.recTrackerLocked()
	if err := s.payee.Funded(ctx, f, rt); err != nil {
		if settle.Retryable(err) {
			if _, waiting := s.snap.PendingFunded[f.Leg]; !waiting {
				s.logLocked("funding_waits", "leg %d: funding evidence kept until the chain shows it or the leg's refund lock time passes: %v", f.Leg, err)
			}
			s.snap.PendingFunded[f.Leg] = append(json.RawMessage(nil), body...)
			return
		}
		delete(s.snap.PendingFunded, f.Leg)
		s.logLocked("funding_refused", "leg %d: %v", f.Leg, err)
		return
	}
	delete(s.snap.PendingFunded, f.Leg)
	s.journal(op{K: opFunded, A: body, P: rt.proof()})
	delete(s.snap.Acks, f.Leg)
	l := s.snap.Legs[f.Leg]
	if l != nil {
		l.State = "funded"
	}
	s.boardLocked()
	s.logLocked("leg_funded", "leg %d funded to depth %d, SPV verified", f.Leg, s.c.Settlement.ConfirmationDepth)
	s.pushDescriptorsLocked(f.Leg)
	if active := s.payee.ActiveLeg(); active != 0 && active+1 == f.Leg {
		best, err := s.payee.Freeze(active)
		if err != nil {
			s.logLocked("error", "freeze leg %d: %v", active, err)
			return
		}
		s.journal(op{K: opFreeze, Leg: active})
		s.settleBestLocked(ctx, active, best, "leg_roll")
	}
}

// pushDescriptorsLocked puts the signed LegDescriptor of a funded leg, and a
// settlement key window when the next seqs are not covered, on the tee (the
// verify-only agent's input).
func (s *Station) pushDescriptorsLocked(leg uint32) {
	l := s.payeeLegLocked(leg)
	if l == nil {
		return
	}
	s.snap.DescCounter++
	if sd, err := lane.SignDoc(s.cfg.Deriver, s.ch, lane.NewLegDescriptor(s.ch, s.snap.DescCounter, *l)); err == nil {
		if b, err := json.Marshal(sd); err == nil {
			s.teeLocked(teeDesc, b)
		}
	}
	s.pushKeysLocked()
}

// pushKeysLocked pushes the next settlement key window once the best seq is
// within a quarter window of the keys pushed.
func (s *Station) pushKeysLocked() {
	var seq uint32
	if b := s.payee.Best(); b != nil && b.Commitment.Seq != settle.SeqClose {
		seq = b.Commitment.Seq
	}
	w := uint32(s.cfg.Policy.KeyWindow)
	if s.snap.KeysThrough != 0 && uint64(seq)+uint64(w/4) < uint64(s.snap.KeysThrough) {
		return
	}
	first := s.snap.KeysThrough + 1
	kw := s.kwPre
	s.kwPre = nil
	if kw == nil || kw.FirstSeq != first || len(kw.Keys) != int(w) {
		var err error
		if kw, err = lane.NewKeyWindow(s.cfg.Deriver, s.peer, s.ch, 0, first, int(w)); err != nil {
			return
		}
	}
	s.snap.DescCounter++
	kw.Counter = s.snap.DescCounter
	sd, err := lane.SignDoc(s.cfg.Deriver, s.ch, kw)
	if err != nil {
		return
	}
	if b, err := json.Marshal(sd); err == nil {
		s.teeLocked(teeDesc, b)
		s.snap.KeysThrough = first + w - 1
	}
	s.prederiveKeysLocked()
}

// prederiveKeysLocked derives the next settlement key window off the station
// lock: 1024 key derivations held the lock for every caller, delaying
// gate evaluation. The window is a pure function of the channel and its
// first seq; pushKeysLocked takes it when it matches and derives in line
// otherwise, so what is pushed and signed does not change.
func (s *Station) prederiveKeysLocked() {
	w := s.cfg.Policy.KeyWindow
	first := s.snap.KeysThrough + 1
	if s.kwBusy || w < 1 || (s.kwPre != nil && s.kwPre.FirstSeq == first) {
		return
	}
	s.kwBusy = true
	d, peer, ch := s.cfg.Deriver, s.peer, s.ch
	go func() {
		kw, err := lane.NewKeyWindow(d, peer, ch, 0, first, w)
		s.mu.Lock()
		defer s.mu.Unlock()
		s.kwBusy = false
		if err != nil {
			return
		}
		if first == s.snap.KeysThrough+1 {
			s.kwPre = kw
			return
		}
		// A push in line moved the window on meanwhile: derive the next.
		s.prederiveKeysLocked()
	}()
}

// payeeLegLocked rebuilds a funded leg's public description from the
// station's records (the keys are derived, the base is the payee core's).
func (s *Station) payeeLegLocked(leg uint32) *channel.Leg {
	li := s.snap.Legs[leg]
	if li == nil {
		return nil
	}
	lk, err := keys.PayeeLegKeys(s.cfg.Deriver, s.peer, s.ch, leg)
	if err != nil {
		return nil
	}
	txid, err := chainhash.NewHashFromHex(li.FundingTxid)
	if err != nil {
		return nil
	}
	l := &channel.Leg{Index: leg, Keys: lk, DepositSat: li.DepositSat, SettleFeeSat: li.SettleFeeSat, RefundLockTime: li.RefundLockTime, SettledBase: s.baseOfLocked(leg)}
	l.Outpoint.Txid, l.Outpoint.Index = *txid, li.FundingVout
	return l
}

// summaryForLocked finds the reconciled summary a commitment of seq with
// hash re-issues: one of the last three reconciled periods, or the empty
// opening summary before any. A miss yields a summary whose hash cannot
// match, so Accept refuses it at step 6 (summary_mismatch).
func (s *Station) summaryForLocked(seq uint32, hash [32]byte) (channel.Summary, uint64) {
	last := s.rec.Last()
	for n := last; n > 0 && n+3 > last; n-- {
		res := s.results[n]
		if res == nil {
			continue
		}
		if cs, err := s.commitSummaryLocked(res.Summary, seq); err == nil && cs.Hash == hash {
			return cs, n
		}
	}
	if last == 0 {
		if cs, err := s.commitSummaryLocked(summary.Empty(s.c, 1), seq); err == nil && cs.Hash == hash {
			return cs, 0
		}
	}
	return channel.Summary{}, 0
}

func (s *Station) onCommitmentLocked(ctx context.Context, e *lane.Envelope, raw []byte) {
	cm, err := channel.DecodeCommitment(e.Body)
	if err != nil {
		_ = s.faultLocked("commitment body")
		return
	}
	h := s.heightLocked(ctx)
	s.payee.SetHeight(h)
	if w := s.snap.ReanchorWatch; w != nil && w.Held && cm.Leg == w.Next {
		// The settlement that made this leg is not on chain and the old
		// leg's refund can be: nothing is counted on it meanwhile.
		if s.verifyLocked(e) {
			s.snap.Results[channel.Reason(channel.ErrLegRefundWindow)]++
			s.replyResultLocked(cm.Seq, channel.ErrLegRefundWindow)
		}
		return
	}
	sum, period := s.summaryForLocked(cm.Seq, cm.SummaryHash)
	if cm.Seq == settle.SeqClose && sum.Hash == cm.SummaryHash && period < s.rec.Last() {
		// the close pays the final settled floor, so its summary must
		// be the latest reconciled period. The payer closes again over it.
		if s.verifyLocked(e) {
			s.snap.Results[channel.Reason(channel.ErrCloseNotFinal)]++
			s.logLocked("commitment_refused", "close over period %d: period %d is reconciled, the close must cover it", period, s.rec.Last())
			s.replyResultLocked(cm.Seq, channel.ErrCloseNotFinal)
		}
		return
	}
	if cm.Seq == settle.SeqClose && sum.Hash == cm.SummaryHash && s.snap.LateSat > 0 && cm.CumulativeSat < sum.FloorSat+s.snap.LateSat {
		// late owed returns are paid on top of the floor (the payer
		// has them back already). Refused as not final: the payer closes
		// again once it has verified them.
		if s.verifyLocked(e) {
			s.snap.Results[channel.Reason(channel.ErrCloseNotFinal)]++
			s.logLocked("commitment_refused", "close at %d: below the floor %d plus %d sat of late owed returns the payer has back", cm.CumulativeSat, sum.FloorSat, s.snap.LateSat)
			s.replyResultLocked(cm.Seq, channel.ErrCloseNotFinal)
		}
		return
	}
	if cm.Seq != settle.SeqClose && s.unmeteredLocked(period) && sum.Hash == cm.SummaryHash {
		// Unanswered: the payer sends it again, and it is taken once the
		// meter is back.
		s.logOnceLocked("commitment unmetered", "commitment_deferred", "seq %d over period %d, which closed with no meter: not taken until the configured meter serves this channel again", cm.Seq, period)
		return
	}
	checked, envOK := false, false
	envCheck := func() bool {
		checked = true
		envOK = s.envelopeLocked(e)
		return envOK
	}
	ecdsa := s.payee.ECDSAVerifies()
	attr, err := s.payee.Accept(cm, sum, envCheck)
	if envOK {
		// Not in envCheck: Accept holds the payee while it runs, and the
		// resend on a new connection reads the payee.
		s.authenticatedLocked()
	}
	if err == nil {
		// fresh: payer_sig was verified on this call (Accept's step 8 ran).
		// Otherwise Accept answered an exact resend of a commitment it
		// already holds (its duplicate short-circuit) and nothing on this
		// call proved who sent it: anyone can re-wrap an accepted
		// commitment (the tee serves them).
		fresh := s.payee.ECDSAVerifies() != ecdsa
		switch {
		case fresh && !checked:
			// Acceptance rests on payer_sig: it advances the lane window
			// without a second ECDSA and authenticates the
			// connection.
			_ = s.replay.Commit(e)
			s.authenticatedLocked()
		case !fresh:
			// A resend must carry the payer's envelope signature before it
			// moves the lane window, takes the connection or is answered.
			if !s.verifyLocked(e) {
				return
			}
		}
		if fresh {
			s.journal(op{K: opAccept, H: h, N: period, A: e.Body, S: refOf(sum)})
			s.snap.SeqPeriod[cm.Seq] = period
			s.signedLocked(period, sum.FloorSat)
			for k := range s.snap.SeqPeriod {
				if len(s.snap.SeqPeriod) <= maxSigned {
					break
				}
				if k+maxSigned < cm.Seq {
					delete(s.snap.SeqPeriod, k)
				}
			}
			s.teeLocked(teeEnv, raw)
			s.logLocked("commitment", "accepted seq %d leg %d cumulative %d (floor %d, period %d)", cm.Seq, cm.Leg, cm.CumulativeSat, sum.FloorSat, period)
		}
		// Fail closed on durability: "accepted" is answered, and the gate
		// moves, only once the state holding the commitment is on disk.
		// Unanswered, the payer resends it; the resend is answered once a
		// save succeeds.
		if err := s.durableLocked(); err != nil {
			s.logLocked("error", "commitment seq %d accepted but not saved: unanswered until the state file is written", cm.Seq)
			return
		}
		s.snap.Results[channel.ResultAccepted]++
		s.replyResultLocked(cm.Seq, nil)
		if cm.Seq == settle.SeqClose {
			s.closeSettleLocked(ctx)
			return
		}
		s.pushKeysLocked()
		s.evaluateLocked(ctx, h)
		return
	}
	reason := channel.Reason(err)
	switch attr {
	case channel.AttrConnection:
		_ = s.faultLocked("commitment " + reason + ", envelope unverified")
		return
	case channel.AttrNone:
		if !checked && !s.verifyLocked(e) {
			return
		}
	}
	s.snap.Results[reason]++
	s.logLocked("commitment_refused", "seq %d leg %d: %v", cm.Seq, cm.Leg, err)
	s.replyResultLocked(cm.Seq, err)
	if errors.Is(err, channel.ErrLegFrozen) {
		s.resendSettledLocked()
	}
}

func (s *Station) replyResultLocked(seq uint32, err error) {
	if b, e := channel.ResultOf(seq, err).Encode(); e == nil {
		_ = s.sendLocked(channel.TypeCommitmentResult, b)
	}
}

// evaluateLocked runs the gate and the settlement triggers (per tick and on
// every accepted commitment).
func (s *Station) evaluateLocked(ctx context.Context, h uint32) {
	if s.snap.Closed {
		return
	}
	if s.netSettleLocked() {
		s.evaluateNetLocked()
		return
	}
	if !s.fundedOnceLocked() {
		// Nothing funded yet: the gate is off the board and must not lapse
		// or escalate (an unfunded proposal naming someone's subject could
		// otherwise reach the durable path, which acts on that subject).
		s.gate.ControlSeen(s.now())
		return
	}
	now := s.now()
	owed, err := s.owedLocked()
	if err != nil {
		s.logLocked("error", "owed: %v", err)
		return
	}
	// What funds service is what the payee can take on chain: credit a
	// settlement returned, or a re-anchor did not take, no longer counts.
	// Late owed returns are owed on top: the payer has them back. Metering
	// differences within the contract's tolerance are not held against it.
	// Nor is what this side reported late, while the payer can answer it.
	forgiven := satAdd(s.snap.Forgiven.Sat, s.backlogLocked(now, s.snap.Forgiven.Sat))
	in := enforce.Inputs{OwedSat: satAdd(owed-min(forgiven, owed), s.snap.LateSat), LookaheadSat: enforce.TermsOf(s.c).Lookahead(s.snap.Spend.Expected()), BestSat: s.payee.Enforceable()}
	in.BestSat -= min(in.BestSat, s.creditOutSatLocked())
	s.settledFloorLocked()
	for n := s.rec.Last(); n > 0 && n+2 > s.rec.Last(); n-- {
		if res := s.results[n]; res != nil {
			in.Summaries = append(in.Summaries, hex.EncodeToString(res.Hash[:]))
		}
	}
	before := s.gate.Status()
	if s.saveErr != nil {
		// Not durable: the gate does not move on state a crash would lose.
		// The station is its own control plane, so this is a stale control
		// input: held stale_windows credit windows, then throttled, never dropped.
		s.gate.Tick(now)
		return
	}
	s.gate.ControlSeen(now) // the station is its own control plane
	s.headerStaleLocked(now)
	after := s.gate.Evaluate(now, in)
	if before.State != after.State || before.Action != after.Action {
		s.logLocked("gate", "%s/%s -> %s/%s (best %d, owed %d, lookahead %d)", before.State, before.Action, after.State, after.Action, in.BestSat, in.OwedSat, in.LookaheadSat)
	}
	s.triggerEvalLocked(ctx, h)
}

// triggerEvalLocked evaluates the active leg's settlement triggers: refund
// safety settles at once; any other trigger asks the payer for leg k+1 with
// SETTLE_INTENT, and leg k is settled once k+1 is funded.
func (s *Station) triggerEvalLocked(ctx context.Context, h uint32) {
	leg := s.payee.ActiveLeg()
	if leg == 0 || s.snap.Reanchor != nil {
		return // a leg being re-anchored is settled by the re-anchor, or by the step that gives it up
	}
	t, err := s.triggerLocked(leg)
	if err != nil {
		return
	}
	var units uint64
	if lat := s.rec.Latest(); lat != nil {
		for _, d := range lat.Directions {
			units += d.UnitsCumulative
		}
	}
	since := uint64(0)
	if units > s.snap.UnitsAtSettle {
		since = units - s.snap.UnitsAtSettle
	}
	prog, err := s.payee.Progress(leg, h, since)
	if err != nil {
		return
	}
	d := t.Evaluate(prog)
	if !d.Fire && prog.OwedSinceSettleSat == 0 && s.payee.BestOnLeg(leg) == nil {
		// Nothing on the leg, so no trigger fires. At the refund-safety
		// height it is frozen all the same: no commitment is taken on it from
		// there, and the payer's refund takes its deposit. The payer hears of
		// it (LEG_SETTLED seq 0) and opens the next leg, and a base above the
		// settled floor, credit an earlier roll carried, goes back. Not
		// before the settlements the leg's base counts on are at depth: one
		// that can never be mined moves that base (stepLostLocked).
		idle := prog
		idle.OwedSinceSettleSat = 1
		if dd := t.Evaluate(idle); dd.Fire && dd.Reason == settle.ReasonRefundSafety && s.settledDeepLocked(ctx, leg-1, nil) {
			d = dd
		}
	}
	if !d.Fire {
		return
	}
	if d.Reason == settle.ReasonRefundSafety {
		s.settleOwnLocked(ctx, leg, string(d.Reason), s.creditUrgentLocked(leg, h))
		return
	}
	if s.snap.IntentLeg == leg {
		return
	}
	s.snap.IntentLeg = leg
	if b, err := (&channel.SettleIntent{Leg: leg}).Encode(); err == nil {
		_ = s.sendLocked(channel.TypeSettleIntent, b)
	}
	s.logLocked("settle_intent", "leg %d: trigger %s fired (owed on leg %d sat), asking for leg %d", leg, d.Reason, prog.OwedSinceSettleSat, leg+1)
}

// settleOwnLocked settles the active leg on the payee's own initiative
// (SettleLeg: the refund-safety trigger): at the smallest commitment at or
// above the settled floor, returning what it pays above the floor to the
// payer. The refund is built before the core settles, with the
// amount the payer will be told of. While a token that may hold the credit
// cannot be read the settlement waits, unless it is urgent (the leg's
// refund window is a block away): then the credit not returned is recorded
// as owed.
func (s *Station) settleOwnLocked(ctx context.Context, leg uint32, reason string, urgent bool) {
	a, c := s.creditChoiceLocked(ctx, leg)
	if c.wait && !urgent {
		s.logOnceLocked(fmt.Sprintf("settle wait %d", leg), "settlement", "leg %d: settling (%s) waits for a token holding prepaid credit to be read", leg, reason)
		return
	}
	s.forgetLocked(fmt.Sprintf("settle wait %d", leg))
	o, err := s.planOwnLocked(leg, a, c, reason)
	if err != nil {
		s.logLocked("error", "complete leg %d: %v", leg, err)
		return
	}
	if _, err := s.payee.SettleLeg(leg, seqOf(a), o.refund()); err != nil {
		s.logLocked("error", "settle leg %d: %v", leg, err)
		return
	}
	s.journal(op{K: opSettleLeg, Leg: leg, N: uint64(seqOf(a)), Cum: o.refund()})
	s.finishOwnLocked(ctx, leg, o, reason)
}

// creditUrgentLocked reports whether a settlement of leg at tip h can wait
// no longer for a credit token to be read: the next block is the last one
// it can be mined in before the leg's refund.
func (s *Station) creditUrgentLocked(leg uint32, h uint32) bool {
	li := s.snap.Legs[leg]
	return li == nil || h == 0 || uint64(h)+2 >= uint64(li.RefundLockTime)
}

// settleBestLocked completes the commitment a frozen leg is settled with
// (a roll: nothing returned, the credit rides on as the next leg's base) and
// publishes it; a leg frozen with no commitment is announced as LEG_SETTLED
// seq 0.
func (s *Station) settleBestLocked(ctx context.Context, leg uint32, best *channel.Accepted, reason string) {
	o, err := s.planOwnLocked(leg, best, credit{}, reason)
	if err != nil {
		s.logLocked("error", "complete leg %d: %v", leg, err)
		return
	}
	s.finishOwnLocked(ctx, leg, o, reason)
}

// closeIdleLocked ends a channel on the payer's CLOSE when no leg is funded:
// every leg is settled and nothing is left to sign. With a funded leg the
// close commitment follows and ends it (closeSettleLocked). Credit still owed
// back is returned on the closed channel. With service owed above what is kept
// then, the channel stays open: the next leg pays it (closeIdlePayerLocked).
func (s *Station) closeIdleLocked(reason string) {
	if s.snap.Status != StatusAccepted || !s.fundedOnceLocked() || len(s.snap.Unbroadcast) > 0 || len(s.snap.PendingFunded) > 0 || s.snap.Reanchor != nil {
		return
	}
	last := uint32(0)
	for _, l := range s.snap.Legs {
		if l.State != "settled" && l.State != "acked" {
			return
		}
		if l.State == "settled" {
			last = max(last, l.Index)
		}
	}
	kept := s.payee.Enforceable()
	for _, r := range s.snap.Credits {
		if r.Leg == last {
			kept -= min(kept, r.OwedSat)
		}
	}
	if due := satAdd(s.settledFloorLocked(), s.snap.LateSat); due > kept {
		s.logLocked("close", "not closed yet: %d sat is owed above what leg %d settled; the next leg pays it", due-kept, last)
		return
	}
	s.snap.Closed, s.snap.Status = true, StatusClosed
	s.gate.Close(s.now())
	s.logLocked("close", "channel closed with no leg funded: every leg is settled already (%s)", reason)
}

// closeSettleLocked completes an accepted close commitment,
// publishes it and closes the gate.
//
// The close pays the final settled floor. Credit earlier settlements
// carried above it (a roll settles the best, and the credit rides on as the
// next leg's base) is returned with it, from those settlements' tokens
// (closeCreditLocked); LEG_SETTLED names the refund.
func (s *Station) closeSettleLocked(ctx context.Context) {
	best := s.payee.Best()
	tx, err := s.payee.CompleteBest()
	if err != nil {
		s.logLocked("error", "complete close: %v", err)
		return
	}
	s.journal(op{K: opComplete})
	s.snap.Closed, s.snap.Status = true, StatusClosed
	s.gate.Close(s.now())
	p := pendingTx{
		Leg: best.Commitment.Leg, Seq: settle.SeqClose, Raw: hex.EncodeToString(tx.Bytes()), Reason: "close",
		Cum: best.Commitment.CumulativeSat, Out0: best.Out0Sat(), Period: s.rec.Last(),
		SummaryHash: hex.EncodeToString(best.Summary.Hash[:]), Close: true,
	}
	p.Floor = best.Summary.FloorSat
	s.closeRefundLocked(ctx, &p, tx)
	s.publishDurableLocked(ctx, p)
}

// closeUnsettledLocked reports an accepted close commitment whose leg still
// waits for its settlement (closeSettleLocked).
func (s *Station) closeUnsettledLocked() bool {
	if s.snap.Closed || !s.payee.Closed() {
		return false
	}
	best := s.payee.Best()
	if best == nil || best.Commitment.Seq != settle.SeqClose {
		return false
	}
	l := s.snap.Legs[best.Commitment.Leg]
	return l != nil && l.State == "funded"
}

// closeRefundLocked builds the close p's credit refund (closeCreditLocked)
// from its transaction tx, or marks it to wait (CreditWait) while a token
// that may hold the credit cannot be read.
//
// It waits at most maxCreditWaitSteps steps: then the close goes ahead with
// what the tokens it read return, the rest recorded as owed (CreditRec.
// OwedSat), which the owed return sends once the token reads.
func (s *Station) closeRefundLocked(ctx context.Context, p *pendingTx, tx *transaction.Transaction) {
	r, wait, late := s.closeCreditLocked(ctx, p.Leg, p.Floor, p.Cum, p.Out0, tx, p.CreditWaits >= maxCreditWaitSteps)
	p.CreditWait, p.LateSat = wait, late
	if wait {
		p.CreditWaits++
		s.logOnceLocked("close credit wait", "credit", "the close's credit refund waits for a token holding prepaid credit to be read; LEG_SETTLED waits with it")
		return
	}
	s.forgetLocked("close credit wait")
	if r != nil && r.Raw != "" {
		p.Refund = r
	} else {
		s.noteCreditLocked(r)
	}
}

// publishDurableLocked puts a completed settlement on file, with the state
// that fixed its leg, and only then broadcasts it (publishLocked). When the
// save fails the settlement waits on file-to-be for the next step.
func (s *Station) publishDurableLocked(ctx context.Context, p pendingTx) {
	held := false
	for _, q := range s.snap.Unbroadcast {
		held = held || q.same(p)
	}
	if !held {
		s.snap.Unbroadcast = append(s.snap.Unbroadcast, p)
	}
	if err := s.durableLocked(); err != nil {
		return // logged; broadcast by the step once it is on file
	}
	s.publishLocked(ctx, p)
}

// dropUnbroadcastLocked takes a settlement off the list of those waiting
// for the chain.
func (s *Station) dropUnbroadcastLocked(p pendingTx) {
	kept := s.snap.Unbroadcast[:0]
	for _, q := range s.snap.Unbroadcast {
		if !q.same(p) {
			kept = append(kept, q)
		}
	}
	s.snap.Unbroadcast = kept
}

// republishLocked sends again every settlement the chain has not taken, and
// for one it still refuses looks at what spent the leg instead. Nothing is
// broadcast while the state is not on file.
func (s *Station) republishLocked(ctx context.Context) {
	if len(s.snap.Unbroadcast) == 0 || !s.onFileLocked() {
		return
	}
	for _, p := range append([]pendingTx(nil), s.snap.Unbroadcast...) {
		s.publishLocked(ctx, p)
	}
	for _, p := range append([]pendingTx(nil), s.snap.Unbroadcast...) {
		s.settledElsewhereLocked(ctx, p)
	}
}

// publishLocked broadcasts a completed settlement and, once the chain has
// it, records it and announces LEG_SETTLED. A broadcast that fails is kept
// and retried every step: a frozen leg's settlement is never dropped.
func (s *Station) publishLocked(ctx context.Context, p pendingTx) {
	if p.nothing() {
		s.publishNothingLocked(ctx, p)
		return
	}
	raw, err := hex.DecodeString(p.Raw)
	if err != nil {
		return
	}
	tx, err := transaction.NewTransactionFromBytes(raw)
	if err != nil {
		return
	}
	// A refusal of a settlement the chain has to depth says nothing: an
	// earlier try was taken.
	if err := s.broadcastLocked(ctx, tx); err != nil && !strings.Contains(err.Error(), labchain.ErrKnown.Error()) && !s.atDepthLocked(ctx, tx.TxID().String()) {
		held := false
		for _, q := range s.snap.Unbroadcast {
			held = held || q.same(p)
		}
		if !held {
			s.snap.Unbroadcast = append(s.snap.Unbroadcast, p)
		}
		s.logOnceLocked(fmt.Sprintf("broadcast %d %d", p.Leg, p.Seq), "error", "broadcast of leg %d seq %d failed, kept for retry: %v", p.Leg, p.Seq, err)
		return
	}
	s.forgetLocked(fmt.Sprintf("broadcast %d %d", p.Leg, p.Seq))
	if p.CreditWait {
		s.closeRefundLocked(ctx, &p, tx)
	}
	if p.CreditWait || !s.sendCreditLocked(ctx, &p) {
		// The settlement is out, its credit refund is not: both stay on
		// file (the settlement's resend is answered "known") and LEG_SETTLED,
		// which names the refund, waits for it.
		held := false
		for i, q := range s.snap.Unbroadcast {
			if q.same(p) {
				s.snap.Unbroadcast[i], held = p, true
			}
		}
		if !held {
			s.snap.Unbroadcast = append(s.snap.Unbroadcast, p)
		}
		return
	}
	s.dropUnbroadcastLocked(p)
	s.settledLocked(p, *tx.TxID())
}

// publishNothingLocked sends the credit refund of a leg frozen with nothing
// settled on it and, once the chain has it, announces LEG_SETTLED seq 0
// naming it. Kept and retried every step until then.
func (s *Station) publishNothingLocked(ctx context.Context, p pendingTx) {
	if !s.sendCreditLocked(ctx, &p) {
		for i, q := range s.snap.Unbroadcast {
			if q.same(p) {
				s.snap.Unbroadcast[i] = p
			}
		}
		return
	}
	s.dropUnbroadcastLocked(p)
	s.settledNothingLocked(p)
}

// settledNothingLocked records that p's leg ended with nothing settled on
// it, less the credit refund p carries when sent, and announces LEG_SETTLED
// seq 0.
func (s *Station) settledNothingLocked(p pendingTx) {
	m := &channel.LegSettled{Leg: p.Leg, LateSat: p.LateSat}
	li := s.snap.Legs[p.Leg]
	net := s.baseOfLocked(p.Leg)
	if li != nil {
		li.Base = net // it may still wait for the settlement of the leg before
	}
	if r := p.Refund; r != nil && r.Sent {
		s.addCreditLocked(*r) // its Raw too, until it is mined (stepSentRefundsLocked)
		if id, err := chainhash.NewHashFromHex(r.Txid); err == nil {
			m.RefundTxid, m.RefundSat = *id, r.RefundSat
		}
		net -= min(r.RefundSat, net)
		s.logLocked("credit_returned", "leg %d: %d sat of prepaid credit an earlier roll carried, above the settled floor (%d due), returned to the payer's %q key, txid %s", p.Leg, r.RefundSat, r.DueSat, keys.CreditRefundKeyID(s.ch, p.Leg), r.Txid)
	}
	s.carryBaseLocked(p.Leg, net)
	if li != nil {
		li.State, li.BaseAfter = "settled", net
	}
	s.reckonOwedLocked(p.Leg)
	s.announceSettledLocked(m)
}

// settledLocked records the settlement of p's leg by the transaction txid
// (p itself, or one that pays the payee the same) and announces LEG_SETTLED.
func (s *Station) settledLocked(p pendingTx, id chainhash.Hash) {
	txid := &id
	s.snap.Settlements = append(s.snap.Settlements, Settlement{
		Leg: p.Leg, Seq: p.Seq, Txid: txid.String(), Cumulative: p.Cum, Out0Sat: p.Out0, Period: p.Period,
		SummaryHash: p.SummaryHash, Reason: p.Reason, At: fmtTime(s.now()), Raw: p.Raw,
	})
	m := &channel.LegSettled{Leg: p.Leg, Seq: p.Seq, Txid: *txid, LateSat: p.LateSat}
	net := p.Cum
	if r := p.Refund; r != nil && r.Sent {
		s.addCreditLocked(*r) // its Raw too, until it is mined (stepSentRefundsLocked)
		if id, err := chainhash.NewHashFromHex(r.Txid); err == nil {
			m.RefundTxid, m.RefundSat = *id, r.RefundSat
		}
		if !p.Close {
			net -= min(r.RefundSat, net)
		}
		s.logLocked("credit_returned", "leg %d: %d sat of unused prepaid credit above the settled floor (%d due) returned to the payer's %q key, txid %s", p.Leg, r.RefundSat, r.DueSat, keys.CreditRefundKeyID(s.ch, p.Leg), r.Txid)
	}
	if li := s.snap.Legs[p.Leg]; li != nil {
		li.State, li.SettledSeq, li.SettleTxid, li.BaseAfter = "settled", p.Seq, txid.String(), net
	}
	if p.Reason != "leg_roll" {
		// A roll carries the credit on as the next leg's base; anything
		// else settles it here.
		s.reckonOwedLocked(p.Leg)
	}
	if p.Close {
		s.logLocked("close", "channel closed: seq 0xFFFFFFFF paid %d sat to the close key, txid %s", p.Out0, txid)
	} else {
		s.carryBaseLocked(p.Leg, net)
		var units uint64
		if lat := s.rec.Latest(); lat != nil {
			for _, d := range lat.Directions {
				units += d.UnitsCumulative
			}
		}
		s.snap.UnitsAtSettle = units
		s.logLocked("settlement", "leg %d settled by seq %d (%s): %d sat to the payee key, txid %s", p.Leg, p.Seq, p.Reason, p.Out0, txid)
	}
	s.announceSettledLocked(m)
}

// maxSettledLog bounds Snap.SettledLog.
const maxSettledLog = 8

// announceSettledLocked records m as the last word on its leg and sends it,
// once it is on file: a payee that forgot it said so could say something else
// of the leg after a crash. Unsaved, it goes out with the first step that
// saves it. An earlier word on the same leg is not sent again.
// The words are kept in the order of their legs.
func (s *Station) announceSettledLocked(m *channel.LegSettled) {
	b, err := m.Encode()
	if err != nil {
		return
	}
	log := []json.RawMessage{b}
	for _, b := range append(slices.Clone(s.snap.SettledLog), s.snap.LastSettled) {
		if q, err := channel.DecodeLegSettled(b); err == nil && q.Leg != m.Leg {
			log = append(log, b)
		}
	}
	legOf := func(b json.RawMessage) uint32 {
		q, _ := channel.DecodeLegSettled(b)
		return q.Leg
	}
	slices.SortStableFunc(log, func(a, b json.RawMessage) int { return cmp.Compare(legOf(a), legOf(b)) })
	if over := len(log) - maxSettledLog - 1; over > 0 {
		log = log[over:]
	}
	last := len(log) - 1
	s.snap.SettledLog, s.snap.LastSettled = log[:last:last], log[last]
	if s.durableLocked() != nil {
		s.settledUnsent = true
		return
	}
	for _, b := range log {
		if legOf(b) >= m.Leg { // the later ones again: the payer takes them in order
			_ = s.sendLocked(channel.TypeLegSettled, b)
		}
	}
}

// carryBaseLocked puts the net of leg on the leg after it, and on through
// legs that ended with nothing settled on them.
func (s *Station) carryBaseLocked(leg uint32, net uint64) {
	for next := s.snap.Legs[leg+1]; next != nil; next = s.snap.Legs[next.Index+1] {
		empty := next.State == "settled" && next.SettledSeq == 0 && next.SettleTxid == "" && next.BaseAfter == next.Base
		next.Base = net
		if !empty {
			return
		}
		next.BaseAfter = net
	}
}

// resendSettledLocked sends the LEG_SETTLED of the last legs again, oldest
// first: a payer that was away while more than one leg ended needs each, and
// answers none it has.
func (s *Station) resendSettledLocked() {
	for _, b := range s.snap.SettledLog {
		_ = s.sendLocked(channel.TypeLegSettled, b)
	}
	if len(s.snap.LastSettled) > 0 {
		_ = s.sendLocked(channel.TypeLegSettled, s.snap.LastSettled)
	}
}

// resendLocked re-sends what a peer on a new connection may have missed:
// this side's last two METER_SUMMARY bodies (re-sealed), the last
// LEG_SETTLED, and refund counter-signatures of legs not yet funded.
func (s *Station) resendLocked() {
	last := s.rec.Last()
	ns := make([]uint64, 0, len(s.snap.Own))
	for n := range s.snap.Own {
		// A closed net-settle half sends nothing past what it reconciled:
		// the peer would go on past the final period with it.
		if n+2 > last && (n <= last || !s.snap.Closed || !s.netSettleLocked()) {
			ns = append(ns, n)
		}
	}
	sort.Slice(ns, func(i, j int) bool { return ns[i] < ns[j] })
	for _, n := range ns {
		if n > s.sendLimitLocked() {
			break // past what the peer keeps: flushOwnLocked sends it later
		}
		if s.sendStoredLocked(s.snap.Own[n]) != nil {
			break // flushOwnLocked goes on from here
		}
		if n > last {
			s.sentThrough = max(s.sentThrough, n) // not sent again by flushOwnLocked
		}
	}
	if s.role == contract.RolePayee {
		s.resendSettledLocked()
		for _, o := range s.snap.Owed {
			if o.Announced {
				s.sendReturnedLocked(o)
			}
		}
		for _, b := range s.snap.Acks {
			_ = s.sendLocked(channel.TypeOpenAck, b)
		}
	}
}

// stepPayeeLocked is the payee's periodic work.
func (s *Station) stepPayeeLocked(ctx context.Context) {
	if s.settledUnsent && s.onFileLocked() {
		s.settledUnsent = false
		s.resendSettledLocked()
	}
	s.republishLocked(ctx)
	s.stepLostLocked(ctx)
	s.stepSettledDepthLocked(ctx)
	s.stepOwedLocked(ctx)
	h := s.heightLocked(ctx)
	s.stepReanchorWatchLocked(ctx, h)
	if s.snap.Status != StatusAccepted {
		return
	}
	s.payee.SetHeight(h)
	if s.closeUnsettledLocked() {
		// Accepted and on file, and the station stopped before its
		// settlement was: nobody sends the close again.
		s.logLocked("close", "the accepted close commitment is not settled yet: settling it now")
		s.closeSettleLocked(ctx)
		return
	}
	before := s.m.Closed()
	s.closePeriodsLocked(ctx)
	if s.m.Closed() != before {
		s.payee.ResetPeriod() // the ban budget is per period
	}
	for leg, body := range s.snap.PendingFunded {
		// Evidence that has not checked by the leg's refund lock time is of
		// no use: the payer can take the deposit back from that height.
		if l := s.snap.Legs[leg]; l != nil && h != 0 && h >= l.RefundLockTime {
			delete(s.snap.PendingFunded, leg)
			s.logLocked("funding_expired", "leg %d: funding evidence dropped, it did not check before the refund lock time %d (tip %d)", leg, l.RefundLockTime, h)
			continue
		}
		s.onFundedLocked(ctx, body)
	}
	s.stepPayeeReanchorLocked(ctx, h)
	s.evaluateLocked(ctx, h)
}

// Step runs the station's periodic work at the station clock: close periods
// and exchange summaries, retry what waits on chain depth, and (payee)
// evaluate the gate and the triggers, or (payer) propose, fund, commit and
// refund.
func (s *Station) Step(ctx context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.finishLocked()
	if lw, ok := s.cfg.Wallet.(LateWallet); ok {
		lw.Collect(0) // an answer nothing asks for any more
	}
	if s.role == contract.RolePayee {
		s.stepPayeeLocked(ctx)
	} else {
		s.stepPayerLocked(ctx)
	}
	s.stepCollectLocked(ctx)
}

// acceptedPeriodLocked is the reconciled period of the summary the
// commitment accepted at seq hashed: from the snapshot, which keeps the last
// maxSigned, else from the journal (0 for an older one of a file written
// before the journal held it).
func (s *Station) acceptedPeriodLocked(seq uint32) uint64 {
	if p, ok := s.snap.SeqPeriod[seq]; ok {
		return p
	}
	for i := len(s.ops) - 1; i >= 0; i-- {
		if o := &s.ops[i]; o.K == opAccept && o.N != 0 {
			if cm, err := channel.DecodeCommitment(o.A); err == nil && cm.Seq == seq {
				return o.N
			}
		}
	}
	return 0
}
