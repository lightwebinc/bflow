package station

import (
	"encoding/json"
	"net/http"
	"sort"
	"strconv"

	"github.com/lightwebinc/bflow/core/keys"
)

// Tee kinds.
const (
	teeEnv  = "env"  // a signed lane envelope the payee sent or accepted
	teeDesc = "desc" // a signed LegDescriptor or KeyWindow (lane.SignedDoc)
)

// Tee bounds (PoC bounds).
const (
	maxTee        = 4096
	defaultTeeMax = 256
	// MaxTeeBytes bounds one tee response.
	MaxTeeBytes = 16 << 20
)

// TeeRecord is one record of the payee's tee: what a verify-only agent needs
// to follow the channel with public keys only (design 3.8): the contract
// exchange, both parties' signed METER_SUMMARY envelopes, the payer's
// accepted COMMITMENT envelopes, the payee's LEG_SETTLED and CLOSE, and the
// signed leg descriptors and key windows. Every record is signed by the
// party it comes from, so the tee itself needs no trust; an agent that
// cannot reach it holds its state (fail functional).
//
// PoC reading: DESIGN puts the agent on the payment lane itself, signing the
// payee's messages through claim's sign API (design 3.8). claim is a later
// build step; until then the lane terminates at the key holder (bflow-payee)
// and the agent follows it through this tee. Only the transport of the
// agent's input differs: what the agent verifies, and with which keys, is
// the same.
type TeeRecord struct {
	I    uint64          `json:"i"`
	Kind string          `json:"kind"`
	Data json.RawMessage `json:"data"`
}

// TeeResponse is GET /v1/tee.
//
// Pinned is served, outside the ring, whenever the reader has missed
// records that rolled off it (first > since + 1): the payer's
// CONTRACT_PROPOSE, the payee's CONTRACT_ACCEPT, and the signed descriptor
// of each funded, unsettled leg. Each is signed like any tee record. It lets
// an agent that starts after the ring wrapped bind the contract and hold its
// gate on the board; it cannot rebuild reconciliation from mid-stream (the
// periods before the ring are gone), so such an agent reports the wrap as an
// error (ErrTeeWrapped) rather than follow silently.
type TeeResponse struct {
	Channel string      `json:"channel_id"`
	First   uint64      `json:"first"`
	Next    uint64      `json:"next"`
	Pinned  []TeeRecord `json:"pinned,omitempty"`
	Records []TeeRecord `json:"records"`
}

func (s *Station) teeLocked(kind string, data []byte) {
	if s.replaying {
		return
	}
	s.snap.TeeNext++
	s.snap.Tee = append(s.snap.Tee, TeeRecord{I: s.snap.TeeNext, Kind: kind, Data: append(json.RawMessage(nil), data...)})
	if len(s.snap.Tee) > maxTee {
		s.snap.Tee = s.snap.Tee[len(s.snap.Tee)-maxTee:]
	}
}

// Tee returns the records after since, at most limit.
func (s *Station) Tee(since uint64, limit int) TeeResponse {
	s.mu.Lock()
	defer s.mu.Unlock()
	if limit <= 0 || limit > defaultTeeMax {
		limit = defaultTeeMax
	}
	out := TeeResponse{Channel: s.ch.String(), Next: since, Records: []TeeRecord{}}
	if len(s.snap.Tee) > 0 {
		out.First = s.snap.Tee[0].I
	}
	if out.First > since+1 {
		out.Pinned = s.pinnedLocked()
	}
	size := 0
	for _, r := range s.snap.Tee {
		if r.I <= since {
			continue
		}
		if len(out.Records) >= limit || size+len(r.Data) > MaxTeeBytes/2 {
			break
		}
		out.Records = append(out.Records, r)
		out.Next = r.I
		size += len(r.Data)
	}
	return out
}

// pinnedLocked is the tee's pinned header (see TeeResponse).
func (s *Station) pinnedLocked() []TeeRecord {
	var out []TeeRecord
	if len(s.snap.ProposeEnv) > 0 {
		out = append(out, TeeRecord{Kind: teeEnv, Data: s.snap.ProposeEnv})
	}
	if len(s.snap.AcceptEnv) > 0 {
		out = append(out, TeeRecord{Kind: teeEnv, Data: s.snap.AcceptEnv})
	}
	legs := make([]uint32, 0, len(s.snap.LegDescs))
	for l := range s.snap.LegDescs {
		if li := s.snap.Legs[l]; li != nil && li.State == "funded" {
			legs = append(legs, l)
		}
	}
	sort.Slice(legs, func(i, j int) bool { return legs[i] < legs[j] })
	for _, l := range legs {
		out = append(out, TeeRecord{Kind: teeDesc, Data: s.snap.LegDescs[l]})
	}
	return out
}

// TeeHandler serves GET /v1/tee?channel=<id>&since=<n>&limit=<k> for the
// server's stations. Read-only; bind it to loopback.
func (sv *Server) TeeHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/tee", func(w http.ResponseWriter, r *http.Request) {
		if len(r.URL.RawQuery) > 256 {
			http.Error(w, "query", http.StatusBadRequest)
			return
		}
		q := r.URL.Query()
		ch, err := keys.ParseChannelID(q.Get("channel"))
		if err != nil {
			http.Error(w, "channel", http.StatusBadRequest)
			return
		}
		since, err := strconv.ParseUint(q.Get("since"), 10, 64)
		if err != nil && q.Get("since") != "" {
			http.Error(w, "since", http.StatusBadRequest)
			return
		}
		limit, _ := strconv.Atoi(q.Get("limit"))
		st := sv.Station(ch.String())
		if st == nil {
			http.Error(w, "unknown channel", http.StatusNotFound)
			return
		}
		b, err := json.Marshal(st.Tee(since, limit))
		if err != nil {
			http.Error(w, "encode", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(b)
	})
	return mux
}
