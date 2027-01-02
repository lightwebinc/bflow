package meter

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"sort"
	"time"

	"github.com/lightwebinc/bflow/internal/leaf"
)

// State is a Meter's whole state, as a station keeps it in a journal
// checkpoint in place of the readings that built it. Keys are hex.
type State struct {
	Keys      []KeyState          `json:"keys"`
	SeenQ     []string            `json:"seen_q"`
	SeenHead  int                 `json:"seen_head"`
	Closed    uint64              `json:"closed"`
	Stats     Stats               `json:"stats"`
	LatestEnd time.Time           `json:"latest_end"`
	Reached   []uint64            `json:"reached,omitempty"`
	Off       map[uint64][]string `json:"off,omitempty"`
	// Hist: per period, rows of a key's index in Keys and its values.
	Hist    map[uint64][][]uint64 `json:"hist,omitempty"`
	Applied map[uint64][]string   `json:"applied,omitempty"`
	// LateFrom: per open period, the first period its late use is of.
	LateFrom map[uint64]uint64 `json:"late_from,omitempty"`
}

// KeyState is one key's state. K (hex) is left out when it is Tmpl's own
// key.
type KeyState struct {
	K          string                `json:"k,omitempty"`
	Tmpl       json.RawMessage       `json:"tmpl"`
	Marks      map[uint64]EpochState `json:"marks,omitempty"`
	EvictedEnd time.Time             `json:"evicted_end"`
	Local      []uint64              `json:"local,omitempty"`
	Emitted    []uint64              `json:"emitted,omitempty"`
	Pending    map[uint64][]uint64   `json:"pending,omitempty"`
	Touched    []uint64              `json:"touched,omitempty"`
	Late       map[uint64][]uint64   `json:"late,omitempty"`
}

// EpochState is a key's mark in one epoch.
type EpochState struct {
	LastEnd time.Time `json:"last_end"`
	HasSrc  bool      `json:"has_src,omitempty"`
	Src     []uint64  `json:"src,omitempty"`
}

func setList(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k, v := range m {
		if v {
			out = append(out, hex.EncodeToString([]byte(k)))
		}
	}
	sort.Strings(out)
	return out
}

func listSet(l []string) (map[string]bool, error) {
	m := make(map[string]bool, len(l))
	for _, s := range l {
		b, err := hex.DecodeString(s)
		if err != nil {
			return nil, err
		}
		m[string(b)] = true
	}
	return m, nil
}

func cp(v []uint64) []uint64 {
	if v == nil {
		return nil
	}
	return append([]uint64{}, v...)
}

// Export is the meter's state.
func (m *Meter) Export() *State {
	st := &State{SeenQ: append([]string(nil), m.seenQ...), SeenHead: m.seenHead, Closed: m.closed, Stats: m.stats, LatestEnd: m.latestEnd, Keys: []KeyState{}}
	ks := make([]string, 0, len(m.keys))
	for k := range m.keys {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	for _, k := range ks {
		s := m.keys[k]
		e := KeyState{EvictedEnd: s.evictedEnd, Local: cp(s.local), Emitted: cp(s.emitted)}
		if s.tmpl != nil {
			e.Tmpl = s.tmpl.Encode()
		}
		if s.tmpl == nil || string(s.tmpl.Key()) != k {
			e.K = hex.EncodeToString([]byte(k))
		}
		if len(s.marks) > 0 {
			e.Marks = map[uint64]EpochState{}
			for ep, mk := range s.marks {
				e.Marks[ep] = EpochState{LastEnd: mk.lastEnd, HasSrc: mk.hasSrc, Src: cp(mk.src)}
			}
		}
		if len(s.pending) > 0 {
			e.Pending = map[uint64][]uint64{}
			for q, v := range s.pending {
				e.Pending[q] = cp(v)
			}
		}
		if len(s.late) > 0 {
			e.Late = map[uint64][]uint64{}
			for q, v := range s.late {
				e.Late[q] = cp(v)
			}
		}
		for q, v := range s.touched {
			if v {
				e.Touched = append(e.Touched, q)
			}
		}
		sort.Slice(e.Touched, func(i, j int) bool { return e.Touched[i] < e.Touched[j] })
		st.Keys = append(st.Keys, e)
	}
	for q := range m.reached {
		st.Reached = append(st.Reached, q)
	}
	sort.Slice(st.Reached, func(i, j int) bool { return st.Reached[i] < st.Reached[j] })
	if len(m.lateFrom) > 0 {
		st.LateFrom = maps.Clone(m.lateFrom)
	}
	if len(m.off) > 0 {
		st.Off = map[uint64][]string{}
		for q, s := range m.off {
			st.Off[q] = setList(s)
		}
	}
	if len(m.applied) > 0 {
		st.Applied = map[uint64][]string{}
		for q, s := range m.applied {
			st.Applied[q] = setList(s)
		}
	}
	if len(m.hist) > 0 {
		index := make(map[string]uint64, len(ks))
		for i, k := range ks {
			index[k] = uint64(i)
		}
		st.Hist = map[uint64][][]uint64{}
		for q, h := range m.hist {
			rows := make([][]uint64, 0, len(h))
			for k, v := range h {
				i, ok := index[k]
				if !ok {
					continue // a key no longer held: nothing can take it back
				}
				rows = append(rows, append([]uint64{i}, v...))
			}
			sort.Slice(rows, func(a, b int) bool { return rows[a][0] < rows[b][0] })
			st.Hist[q] = rows
		}
	}
	return st
}

// Import replaces the meter's state with st (from Export under the same
// contract and dedup window).
func (m *Meter) Import(st *State) error {
	if st == nil {
		return fmt.Errorf("meter: no state")
	}
	if len(st.SeenQ) != len(m.seenQ) || st.SeenHead < 0 || st.SeenHead >= len(st.SeenQ) {
		return fmt.Errorf("meter: state dedup window %d, this meter's %d", len(st.SeenQ), len(m.seenQ))
	}
	if len(st.Keys) > m.maxKeys {
		return fmt.Errorf("meter: state of %d keys", len(st.Keys))
	}
	keys := make(map[string]*keyState, len(st.Keys))
	order := make([]string, 0, len(st.Keys))
	for _, e := range st.Keys {
		var err error
		s := &keyState{evictedEnd: e.EvictedEnd, local: cp(e.Local), emitted: cp(e.Emitted), marks: map[uint64]*epochMark{}, pending: map[uint64][]uint64{}, touched: map[uint64]bool{}}
		if len(e.Tmpl) > 0 {
			if s.tmpl, err = leaf.DecodeAny(e.Tmpl); err != nil {
				return fmt.Errorf("meter: state leaf: %w", err)
			}
		}
		var k []byte
		switch {
		case e.K != "":
			if k, err = hex.DecodeString(e.K); err != nil {
				return fmt.Errorf("meter: state key: %w", err)
			}
		case s.tmpl != nil:
			k = s.tmpl.Key()
		default:
			return fmt.Errorf("meter: state key missing")
		}
		for ep, mk := range e.Marks {
			s.marks[ep] = &epochMark{lastEnd: mk.LastEnd, hasSrc: mk.HasSrc, src: cp(mk.Src)}
		}
		for q, v := range e.Pending {
			s.pending[q] = cp(v)
		}
		if len(e.Late) > 0 {
			s.late = map[uint64][]uint64{}
			for q, v := range e.Late {
				s.late[q] = cp(v)
			}
		}
		for _, q := range e.Touched {
			s.touched[q] = true
		}
		keys[string(k)] = s
		order = append(order, string(k))
	}
	seen := map[string]struct{}{}
	for _, id := range st.SeenQ {
		if id != "" {
			seen[id] = struct{}{}
		}
	}
	reached := map[uint64]struct{}{}
	for _, q := range st.Reached {
		reached[q] = struct{}{}
	}
	off := map[uint64]map[string]bool{}
	for q, l := range st.Off {
		s, err := listSet(l)
		if err != nil {
			return fmt.Errorf("meter: off: %w", err)
		}
		off[q] = s
	}
	applied := map[uint64]map[string]bool{}
	for q, l := range st.Applied {
		s, err := listSet(l)
		if err != nil {
			return fmt.Errorf("meter: applied: %w", err)
		}
		applied[q] = s
	}
	hist := map[uint64]map[string][]uint64{}
	for q, rows := range st.Hist {
		o := map[string][]uint64{}
		for _, row := range rows {
			if len(row) < 1 || row[0] >= uint64(len(order)) {
				return fmt.Errorf("meter: hist row")
			}
			o[order[row[0]]] = cp(row[1:])
		}
		hist[q] = o
	}
	m.keys, m.seen, m.seenQ, m.seenHead = keys, seen, append([]string(nil), st.SeenQ...), st.SeenHead
	m.closed, m.stats, m.latestEnd, m.reached = st.Closed, st.Stats, st.LatestEnd, reached
	m.off, m.applied, m.hist, m.lateFrom = off, applied, hist, maps.Clone(st.LateFrom)
	return nil
}
