package reconcile

import (
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/summary"
)

// State is a Reconciler's state after its last reconciled period, as a
// station keeps it in a journal checkpoint: importing it and reconciling
// the periods after gives what reconciling every period from the first
// gives. Keys are hex, leaves their canonical encoding, in key order.
type State struct {
	Last     uint64              `json:"last"`
	Prev     json.RawMessage     `json:"prev,omitempty"`
	SegIndex int                 `json:"seg_index"`
	Base     summary.SegmentBase `json:"base"`
	Streak   []uint64            `json:"streak,omitempty"`
	Settled  []SettledKey        `json:"settled"`
	Own      []OwnKey            `json:"own,omitempty"`
}

// SettledKey is one key's settled leaf and cumulatives. K is left out
// when it is the leaf's own key.
type SettledKey struct {
	K    string          `json:"k,omitempty"`
	Leaf json.RawMessage `json:"leaf,omitempty"`
	Cums []uint64        `json:"cums,omitempty"`
}

// OwnKey is the payer's last report of one key (K as in SettledKey).
type OwnKey struct {
	K    string          `json:"k,omitempty"`
	Leaf json.RawMessage `json:"leaf"`
}

// Export is the reconciler's state.
func (r *Reconciler) Export() (*State, error) {
	st := &State{Last: r.last, SegIndex: r.segIndex, Streak: append([]uint64(nil), r.streak...), Settled: []SettledKey{}}
	st.Base = summary.SegmentBase{Sat: r.base.Sat, Units: map[string]uint64{}}
	for k, v := range r.base.Units {
		st.Base.Units[k] = v
	}
	if r.prev != nil {
		b, err := r.prev.Encode()
		if err != nil {
			return nil, err
		}
		st.Prev = b
	}
	for _, k := range sortedKeys(r.state) {
		s := r.state[k]
		sk := SettledKey{K: keyOf(k, s.leaf), Cums: append([]uint64(nil), s.cums...)}
		if s.leaf != nil {
			sk.Leaf = s.leaf.Encode()
		}
		st.Settled = append(st.Settled, sk)
	}
	for _, k := range sortedKeys(r.own) {
		st.Own = append(st.Own, OwnKey{K: keyOf(k, r.own[k]), Leaf: r.own[k].Encode()})
	}
	return st, nil
}

// Import replaces the reconciler's state with st (from Export under the
// same contract).
func (r *Reconciler) Import(st *State) error {
	if st == nil {
		return fmt.Errorf("reconcile: no state")
	}
	if len(st.Settled) > MaxStateKeys || len(st.Own) > MaxStateKeys {
		return fmt.Errorf("reconcile: state of %d keys", len(st.Settled))
	}
	state := make(map[string]*settled, len(st.Settled))
	for _, sk := range st.Settled {
		s := &settled{cums: append([]uint64(nil), sk.Cums...)}
		if len(sk.Cums) == 0 {
			s.cums = nil
		}
		if len(sk.Leaf) > 0 {
			var err error
			if s.leaf, err = leaf.DecodeAny(sk.Leaf); err != nil {
				return fmt.Errorf("reconcile: state leaf: %w", err)
			}
		}
		k, err := keyFrom(sk.K, s.leaf)
		if err != nil {
			return err
		}
		state[k] = s
	}
	var own map[string]leaf.Leaf
	if len(st.Own) > 0 {
		own = make(map[string]leaf.Leaf, len(st.Own))
		for _, o := range st.Own {
			l, err := leaf.DecodeAny(o.Leaf)
			if err != nil {
				return fmt.Errorf("reconcile: own leaf: %w", err)
			}
			k, err := keyFrom(o.K, l)
			if err != nil {
				return err
			}
			own[k] = l
		}
	}
	var prev *summary.Summary
	if len(st.Prev) > 0 {
		p, err := summary.Decode(st.Prev)
		if err != nil {
			return fmt.Errorf("reconcile: state summary: %w", err)
		}
		prev = p
	}
	base := summary.SegmentBase{Sat: st.Base.Sat, Units: map[string]uint64{}}
	for k, v := range st.Base.Units {
		base.Units[k] = v
	}
	r.state, r.own, r.prev, r.last, r.segIndex, r.base = state, own, prev, st.Last, st.SegIndex, base
	r.streak = nil
	if len(st.Streak) > 0 {
		r.streak = append([]uint64(nil), st.Streak...)
	}
	return nil
}

// keyOf is k as a state keeps it: "" when it is l's own key, else hex.
func keyOf(k string, l leaf.Leaf) string {
	if l != nil && string(l.Key()) == k {
		return ""
	}
	return hex.EncodeToString([]byte(k))
}

// keyFrom is the key keyOf kept.
func keyFrom(h string, l leaf.Leaf) (string, error) {
	if h == "" {
		if l == nil {
			return "", fmt.Errorf("reconcile: state key missing")
		}
		return string(l.Key()), nil
	}
	b, err := hex.DecodeString(h)
	if err != nil {
		return "", fmt.Errorf("reconcile: state key: %w", err)
	}
	return string(b), nil
}
