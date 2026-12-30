package lane

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// Replay defaults (not frozen).
const (
	// DefaultNonceWindow is the nonces remembered per (channel, sender).
	DefaultNonceWindow = 1024
	// DefaultFreshness is how far an envelope's ts may sit from the
	// receiver's clock, either way.
	DefaultFreshness = 5 * time.Minute
	// MaxReplayKeys bounds the (channel, sender) pairs one Replay tracks.
	MaxReplayKeys = 1 << 16
	// MaxSeqStep bounds how far one envelope may move a sender's lane_seq
	// forward (from 0 for a sender's first envelope). An honest sender
	// counts up by one per message, including messages it could not
	// deliver while disconnected, so this allows about a million lost
	// messages; it stops one envelope from pushing the window to the top
	// of the range and locking the sender out for good.
	MaxSeqStep = 1 << 20
)

// Replay refusals, testable with errors.Is.
var (
	ErrReplay = errors.New("lane: replayed envelope")
	ErrStale  = errors.New("lane: envelope outside the freshness window")
	ErrFull   = errors.New("lane: replay state full")
)

// ReplayState is one (channel, sender) window, persisted with channel state.
type ReplayState struct {
	LastSeq uint64   `json:"last_seq"`
	Nonces  []string `json:"nonces"`
}

// Replay is the lane's replay window: per (channel, sender), lane_seq
// strictly increasing by at most MaxSeqStep, a bounded window of remembered
// nonces, and a freshness window on ts. Check does not change state; Commit advances it,
// and callers commit only a message whose envelope signature verified (or,
// for a COMMITMENT, whose payer_sig verified), so an unsigned
// flood cannot move a sender's window. Safe for concurrent use.
type Replay struct {
	mu        sync.Mutex
	win       map[string]*window
	order     []string // window keys in creation order (for Evict)
	nonces    int
	freshness time.Duration
	now       func() time.Time
	evict     bool
	noNonces  bool
}

type window struct {
	last  uint64
	seen  map[string]bool
	order []string
}

// ReplayConfig configures a Replay.
type ReplayConfig struct {
	NonceWindow int              // default DefaultNonceWindow
	Freshness   time.Duration    // default DefaultFreshness
	Now         func() time.Time // default time.Now
	// Evict makes a full Replay drop its oldest window to admit a new
	// (channel, sender) pair instead of refusing it with ErrFull. For a
	// window whose only job is to refuse duplicates of messages that are
	// idempotent anyway (a payee server's pre-contract proposals), where a
	// full table must not refuse every newcomer for good.
	Evict bool
	// SessionNonces drops the nonce window: the connection is a BRC-103
	// session, whose own message nonces (claimed once per session by
	// go-sdk) replace it. lane_seq and freshness still apply, so an
	// envelope replayed on a later session is still refused.
	SessionNonces bool
}

// NewReplay returns an empty replay window.
func NewReplay(cfg ReplayConfig) *Replay {
	if cfg.NonceWindow <= 0 {
		cfg.NonceWindow = DefaultNonceWindow
	}
	if cfg.Freshness <= 0 {
		cfg.Freshness = DefaultFreshness
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Replay{win: map[string]*window{}, nonces: cfg.NonceWindow, freshness: cfg.Freshness, now: cfg.Now, evict: cfg.Evict, noNonces: cfg.SessionNonces}
}

func replayKey(e *Envelope) string { return e.ChannelID + "/" + e.Sender }

// Check refuses a lane_seq at or below the sender's last or more than
// MaxSeqStep above it, a remembered nonce, and a ts outside the freshness
// window. It changes nothing.
func (r *Replay) Check(e *Envelope) error { return r.CheckWithin(e, r.freshness) }

// CheckWithin is Check with a freshness window of its own (a version 5
// contract's freshness_sec, for the messages from CHANNEL_OPEN on); 0 or
// less uses the window the Replay was made with.
func (r *Replay) CheckWithin(e *Envelope, freshness time.Duration) error {
	if freshness <= 0 {
		freshness = r.freshness
	}
	ts, err := e.Time()
	if err != nil {
		return fmt.Errorf("%w: %v", ErrEnvelope, err)
	}
	now := r.now()
	if d := now.Sub(ts); d > freshness || -d > freshness {
		return fmt.Errorf("%w: ts %s, now %s", ErrStale, e.TS, now.UTC().Format(time.RFC3339))
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	w := r.win[replayKey(e)]
	if w == nil {
		if len(r.win) >= MaxReplayKeys && !r.evict {
			return ErrFull
		}
		return checkStep(e.LaneSeq, 0)
	}
	if e.LaneSeq <= w.last {
		return fmt.Errorf("%w: lane_seq %d, last %d", ErrReplay, e.LaneSeq, w.last)
	}
	if err := checkStep(e.LaneSeq, w.last); err != nil {
		return err
	}
	if !r.noNonces && w.seen[e.Nonce] {
		return fmt.Errorf("%w: nonce", ErrReplay)
	}
	return nil
}

// checkStep refuses a lane_seq more than MaxSeqStep above last.
func checkStep(seq, last uint64) error {
	if seq-last > MaxSeqStep {
		return fmt.Errorf("%w: lane_seq %d jumps more than %d past %d", ErrReplay, seq, MaxSeqStep, last)
	}
	return nil
}

// Commit advances the sender's window past e. Call it only once e's
// signature has verified.
func (r *Replay) Commit(e *Envelope) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	k := replayKey(e)
	w := r.win[k]
	last := uint64(0)
	if w != nil {
		last = w.last
	}
	if e.LaneSeq <= last || (w != nil && !r.noNonces && w.seen[e.Nonce]) {
		return fmt.Errorf("%w: lane_seq %d, last %d", ErrReplay, e.LaneSeq, last)
	}
	if err := checkStep(e.LaneSeq, last); err != nil {
		return err
	}
	if w == nil {
		if len(r.win) >= MaxReplayKeys {
			if !r.evict {
				return ErrFull
			}
			r.evictLocked()
		}
		w = &window{seen: map[string]bool{}}
		r.win[k] = w
		r.order = append(r.order, k)
	}
	w.last = e.LaneSeq
	if !r.noNonces {
		w.remember(e.Nonce, r.nonces)
	}
	return nil
}

// evictLocked drops the oldest window.
func (r *Replay) evictLocked() {
	for len(r.order) > 0 {
		k := r.order[0]
		r.order = r.order[1:]
		if _, ok := r.win[k]; ok {
			delete(r.win, k)
			return
		}
	}
}

// Len is the number of (channel, sender) windows held.
func (r *Replay) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.win)
}

func (w *window) remember(n string, max int) {
	w.seen[n] = true
	w.order = append(w.order, n)
	for len(w.order) > max {
		delete(w.seen, w.order[0])
		w.order = w.order[1:]
	}
}

// State exports every window, keyed "<channel_id>/<sender>".
func (r *Replay) State() map[string]ReplayState {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]ReplayState, len(r.win))
	for k, w := range r.win {
		out[k] = ReplayState{LastSeq: w.last, Nonces: append([]string(nil), w.order...)}
	}
	return out
}

// Restore replaces the windows with a persisted State, applying the bounds.
func (r *Replay) Restore(st map[string]ReplayState) error {
	if len(st) > MaxReplayKeys {
		return ErrFull
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.win = make(map[string]*window, len(st))
	r.order = r.order[:0]
	for k, s := range st {
		if s.LastSeq > MaxLaneSeq {
			// No valid envelope reaches this: a window pushed here by a
			// forged frame (before the step bound) would lock the sender
			// out for good, so it starts over.
			continue
		}
		w := &window{last: s.LastSeq, seen: map[string]bool{}}
		ns := s.Nonces
		if r.noNonces {
			ns = nil // a mode switch drops them; lane_seq still refuses a replay
		}
		if len(ns) > r.nonces {
			ns = ns[len(ns)-r.nonces:]
		}
		for _, n := range ns {
			w.remember(n, r.nonces)
		}
		r.win[k] = w
		r.order = append(r.order, k)
	}
	return nil
}
