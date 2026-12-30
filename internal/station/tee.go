package station

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/lane"
	"github.com/lightwebinc/bflow/internal/reconcile"
)

// Tee kinds.
const (
	teeEnv  = "env"  // a signed lane envelope the payee sent or accepted
	teeDesc = "desc" // a signed LegDescriptor or KeyWindow (lane.SignedDoc)
)

// Tee bounds (not frozen).
const (
	defaultTeeMax = 256
	// MaxTeeBytes bounds one tee response.
	MaxTeeBytes = 16 << 20
	// maxTeeLine bounds one record of a tee log read back from disk.
	maxTeeLine = MaxTeeBytes / 2
)

// TeeRecord is one record of the payee's tee: what a verify-only agent needs
// to follow the channel with public keys only: the contract
// exchange, both parties' signed METER_SUMMARY envelopes, the payer's
// accepted COMMITMENT envelopes, the payee's LEG_SETTLED and CLOSE, and the
// signed leg descriptors and key windows. Every record is signed by the
// party it comes from, so the tee itself needs no trust for what it says;
// an agent that cannot reach it holds its state (fail functional).
//
// H is the payee's chain tip when it appended the record (0 before it knew
// one). An agent reading history judges a commitment's refund window at
// that tip, as the payee did when it accepted it, not at today's tip, past
// which every old leg's window has run out; once it has read the tee to
// its end it judges new ones at its own tracker's tip.
//
// The protocol puts the agent on the payment lane itself, signing the
// payee's messages through claim's sign API. claim is not built yet; until
// then the lane terminates at the key holder (bflow-payee) and the
// agent follows it through this tee. Only the transport of the agent's input
// differs: what the agent verifies, and with which keys, is the same.
type TeeRecord struct {
	I    uint64          `json:"i"`
	Kind string          `json:"kind"`
	H    uint32          `json:"h,omitempty"`
	Data json.RawMessage `json:"data"`
}

// TeeResponse is GET /v1/tee. The tee is complete: it keeps every
// record of the channel from the first, numbered from 1, so an agent that
// starts late, restarts, or moves to another host reads the channel from its
// start and verifies all of it. First is 1 once there is a record; an agent
// that finds First past the record after its own has a tee with records
// missing (a log lost or replaced under the payee) and reports ErrTeeGap,
// as it does when Last, the tee's last record, is short of a record it has
// read.
type TeeResponse struct {
	Channel string      `json:"channel_id"`
	First   uint64      `json:"first"`
	Last    uint64      `json:"last"`
	Next    uint64      `json:"next"`
	Records []TeeRecord `json:"records"`
}

// teeLog is a payee station's tee: every record, in order. With a state
// path it lives in its own append-only file beside the state file (one JSON
// record a line, path + ".tee"), so the state file, rewritten whole on every
// save, does not carry it; without one it is kept in memory. A record is
// numbered when it is made and written by flush, which saveLocked calls
// before it writes the state file, so the state never names an envelope
// the tee does not hold; a flush that fails fails the save (the gate
// holds) and keeps its records for the next one. The state file records
// the count it covers (snapshot.TeeCount): only records a saved state
// covers are served (durable), and a restore cuts the log back to that
// count, so a record is never served and then lost or renumbered.
type teeLog struct {
	path    string
	fresh   bool     // a new channel: the file is created empty on first flush
	f       *os.File // open once flushed to
	off     []int64  // file offset of each flushed record (record i at off[i-1])
	end     int64    // file end
	durable uint64   // records a saved state covers: the ones served
	mem     []TeeRecord
	pending []TeeRecord // numbered, not yet flushed
}

func teePath(statePath string) string { return statePath + ".tee" }

// newTeeLog is a new channel's tee: in memory without a path, else a file
// created (emptied of anything left at the path) on its first flush.
func newTeeLog(path string) *teeLog { return &teeLog{path: path, fresh: true} }

// openTeeLog reads back a restored payee's tee: the keep records its state
// covers, numbered from 1 with none missing. Anything after them (records
// flushed before a crash stopped the state write, or a tail torn by it) is
// cut off: no state named them and none was served. A log short of keep, or
// out of form within it, refuses the restore.
func openTeeLog(path string, keep uint64) (*teeLog, error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: the tee log %s is missing (a payee state file of an earlier build kept its tee inside it, and it is not converted)", ErrState, filepath.Base(path))
		}
		return nil, err
	}
	t := &teeLog{path: path, f: f, durable: keep}
	r := bufio.NewReaderSize(f, 1<<16)
	for uint64(len(t.off)) < keep {
		line, err := readTeeLine(r)
		if errors.Is(err, io.EOF) {
			_ = f.Close()
			return nil, fmt.Errorf("%w: the tee log holds %d records and the state covers %d", ErrState, len(t.off), keep)
		}
		if err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("%w: tee log record %d: %v", ErrState, len(t.off)+1, err)
		}
		var head struct {
			I uint64 `json:"i"`
		}
		if err := json.Unmarshal(line, &head); err != nil || head.I != uint64(len(t.off))+1 {
			_ = f.Close()
			return nil, fmt.Errorf("%w: tee log record %d is out of form or out of order", ErrState, len(t.off)+1)
		}
		t.off = append(t.off, t.end)
		t.end += int64(len(line)) + 1
	}
	if fi, err := f.Stat(); err != nil || fi.Size() != t.end {
		if err == nil {
			err = f.Truncate(t.end)
		}
		if err != nil {
			_ = f.Close()
			return nil, err
		}
	}
	return t, nil
}

// readTeeLine reads one newline-ended line of at most maxTeeLine bytes,
// without the newline. A line with no newline before EOF comes back with
// io.EOF.
func readTeeLine(r *bufio.Reader) ([]byte, error) {
	var line []byte
	for {
		chunk, err := r.ReadSlice('\n')
		line = append(line, chunk...)
		if len(line) > maxTeeLine+1 {
			return nil, errors.New("record too large")
		}
		switch {
		case err == nil:
			return line[:len(line)-1], nil
		case errors.Is(err, bufio.ErrBufferFull):
			continue
		default:
			return line, err
		}
	}
}

func (t *teeLog) flushed() uint64 {
	if t.path == "" {
		return uint64(len(t.mem))
	}
	return uint64(len(t.off))
}

func (t *teeLog) count() uint64 { return t.flushed() + uint64(len(t.pending)) }

// served is how many records are served: in memory all of them; from a
// file those a saved state covers.
func (t *teeLog) served() uint64 {
	if t.path == "" {
		return uint64(len(t.mem))
	}
	return t.durable
}

// add numbers a record and holds it for the next flush (kept at once
// without a path).
func (t *teeLog) add(kind string, h uint32, data []byte) {
	r := TeeRecord{I: t.count() + 1, Kind: kind, H: h, Data: append(json.RawMessage(nil), data...)}
	if t.path == "" {
		t.mem = append(t.mem, r)
		return
	}
	t.pending = append(t.pending, r)
}

// flush writes the pending records and syncs them. On a failure the file is
// cut back to its last whole record and the records stay pending.
// The file is made on the first flush even with nothing to write, so every
// saved payee state has its log.
func (t *teeLog) flush() error {
	if t.path == "" {
		return nil
	}
	if t.f == nil {
		flag := os.O_RDWR | os.O_CREATE
		if t.fresh {
			flag |= os.O_TRUNC
		}
		f, err := os.OpenFile(t.path, flag, 0o600)
		if err != nil {
			return err
		}
		t.f, t.fresh = f, false
	}
	if len(t.pending) == 0 {
		return nil
	}
	var buf []byte
	offs := make([]int64, 0, len(t.pending))
	at := t.end
	for _, r := range t.pending {
		b, err := json.Marshal(r)
		if err != nil {
			return err
		}
		offs = append(offs, at)
		at += int64(len(b)) + 1
		buf = append(append(buf, b...), '\n')
	}
	if _, err := t.f.WriteAt(buf, t.end); err != nil {
		_ = t.f.Truncate(t.end)
		return err
	}
	if err := t.f.Sync(); err != nil {
		_ = t.f.Truncate(t.end)
		return err
	}
	t.off, t.end, t.pending = append(t.off, offs...), at, nil
	return nil
}

// read returns the served records after since, at most limit and about
// MaxTeeBytes/2 of data (always at least one record when there is one).
func (t *teeLog) read(since uint64, limit int) ([]TeeRecord, error) {
	out := []TeeRecord{}
	end := t.served()
	if since >= end {
		return out, nil
	}
	size := 0
	take := func(r TeeRecord) bool {
		if len(out) >= limit || (len(out) > 0 && size+len(r.Data) > MaxTeeBytes/2) {
			return false
		}
		out = append(out, r)
		size += len(r.Data)
		return true
	}
	fl := min(t.flushed(), end)
	if since < fl {
		if t.path == "" {
			for _, r := range t.mem[since:] {
				if !take(r) {
					return out, nil
				}
			}
		} else {
			// One read of the span the page can use, cut into records.
			last := since
			for last < fl && int(last-since) < limit && t.recEnd(last)-t.off[since] <= MaxTeeBytes/2+int64(maxTeeLine) {
				last++
			}
			buf := make([]byte, t.recEnd(last-1)-t.off[since])
			if _, err := t.f.ReadAt(buf, t.off[since]); err != nil {
				return nil, err
			}
			for i := since; i < last; i++ {
				var r TeeRecord
				if err := json.Unmarshal(buf[t.off[i]-t.off[since]:t.recEnd(i)-t.off[since]-1], &r); err != nil {
					return nil, err
				}
				if !take(r) {
					return out, nil
				}
			}
		}
	}
	return out, nil // nothing pending is served (durable <= flushed)
}

// recEnd is the file offset just past flushed record i+1 (index i).
func (t *teeLog) recEnd(i uint64) int64 {
	if i+1 < uint64(len(t.off)) {
		return t.off[i+1]
	}
	return t.end
}

func (t *teeLog) close() {
	if t.f != nil {
		_ = t.f.Close()
		t.f = nil
	}
}

func (s *Station) teeLocked(kind string, data []byte) {
	if s.replaying || s.tee == nil {
		return
	}
	var h uint32
	if s.payee != nil {
		h = s.payee.Tip()
	}
	s.tee.add(kind, h, data)
}

// Tee returns the records after since, at most limit.
func (s *Station) Tee(since uint64, limit int) TeeResponse {
	s.mu.Lock()
	defer s.mu.Unlock()
	if limit <= 0 || limit > defaultTeeMax {
		limit = defaultTeeMax
	}
	out := TeeResponse{Channel: s.ch.String(), Next: since, Records: []TeeRecord{}}
	if s.tee == nil || s.tee.served() == 0 {
		return out
	}
	out.First, out.Last = 1, s.tee.served()
	recs, err := s.tee.read(since, limit)
	if err != nil {
		s.logLocked("error", "tee read after record %d: %v", since, err)
		return out
	}
	out.Records = recs
	if n := len(recs); n > 0 {
		out.Next = recs[n-1].I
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

// Tee compaction (collect.go). The tee keeps every record's number, so an
// agent reading it finds no gap: a collected period's METER_SUMMARY
// records become "gone" records (no data), and the last of them carry, in
// "ckpt" records, the payee's signed checkpoint of the reconciler as of the
// last collected period, in parts. An agent that reads them takes the
// checkpoint in place of the summaries it no longer gets.
const (
	teeGone = "gone" // a collected record: its number only
	teeCkpt = "ckpt" // one part of a tee checkpoint (teeCkptPart)
	// teeCkptChunk bounds one part's body bytes.
	teeCkptChunk = 4 << 20
	teeCkptType  = "bflow-tee-checkpoint"
)

// teeCkptHead is what the payee signs: the reconciler state by hash.
type teeCkptHead struct {
	BodyBytes  int    `json:"body_bytes"`
	BodySHA256 string `json:"body_sha256"`
	ChannelID  string `json:"channel_id"`
	Parts      int    `json:"parts"`
	Through    uint64 `json:"through"`
	Type       string `json:"type"`
}

// teeCkptPart is one record's data.
type teeCkptPart struct {
	Head json.RawMessage `json:"head"`
	Sig  string          `json:"sig"`
	Part int             `json:"part"`
	Data []byte          `json:"data"`
}

// teeCollected reports whether record r is cut by a compaction through
// period through: a METER_SUMMARY of a period at or before it, or a
// checkpoint part of an earlier compaction.
func teeCollected(r *TeeRecord, through uint64) bool {
	switch r.Kind {
	case teeCkpt:
		return true
	case teeEnv:
	default:
		return false
	}
	e, err := lane.Decode(r.Data, 0)
	if err != nil || e.Type != lane.TypeMeterSummary {
		return false
	}
	var head struct {
		Seq uint64 `json:"seq"`
	}
	return json.Unmarshal(e.Body, &head) == nil && head.Seq != 0 && head.Seq <= through
}

// teeCompactLocked cuts the tee's records of the periods through and puts
// the checkpoint of rec in the last cut records. With too few records cut
// to carry it, nothing is cut this time.
func (s *Station) teeCompactLocked(through uint64, rec *reconcile.State) error {
	t := s.tee
	if err := t.flush(); err != nil {
		return err
	}
	all, err := t.all()
	if err != nil {
		return err
	}
	var cut []int
	for i := range all {
		if teeCollected(&all[i], through) {
			cut = append(cut, i)
		}
	}
	body, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	parts := (len(body) + teeCkptChunk - 1) / teeCkptChunk
	if len(cut) < parts || len(cut) == 0 {
		s.logLocked("collected", "the tee keeps periods through %d this time: %d records to cut, the checkpoint needs %d", through, len(cut), parts)
		return nil
	}
	sum := sha256.Sum256(body)
	head, err := canon.Marshal(teeCkptHead{BodyBytes: len(body), BodySHA256: hex.EncodeToString(sum[:]), ChannelID: s.ch.String(), Parts: parts, Through: through, Type: teeCkptType})
	if err != nil {
		return err
	}
	sig, err := keys.SignCheckpoint(s.cfg.Deriver, s.ch, head)
	if err != nil {
		return err
	}
	first := len(cut) - parts
	for j, i := range cut {
		all[i].Data, all[i].Kind = nil, teeGone
		if j >= first {
			p := j - first
			end := min((p+1)*teeCkptChunk, len(body))
			d, err := json.Marshal(teeCkptPart{Head: head, Sig: hex.EncodeToString(sig), Part: p, Data: body[p*teeCkptChunk : end]})
			if err != nil {
				return err
			}
			all[i].Kind, all[i].Data = teeCkpt, d
		}
	}
	return t.rewrite(all)
}

// all is every flushed record.
func (t *teeLog) all() ([]TeeRecord, error) {
	if t.path == "" {
		return append([]TeeRecord(nil), t.mem...), nil
	}
	out := make([]TeeRecord, 0, len(t.off))
	for i := range t.off {
		buf := make([]byte, t.recEnd(uint64(i))-t.off[i]-1)
		if _, err := t.f.ReadAt(buf, t.off[i]); err != nil {
			return nil, err
		}
		var r TeeRecord
		if err := json.Unmarshal(buf, &r); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

// rewrite replaces the flushed records with recs (the same numbers), by a
// whole new file renamed into place.
func (t *teeLog) rewrite(recs []TeeRecord) error {
	if t.path == "" {
		t.mem = recs
		return nil
	}
	tmp := t.path + ".compact"
	f, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	w := bufio.NewWriterSize(f, 1<<16)
	offs := make([]int64, 0, len(recs))
	var at int64
	for _, r := range recs {
		b, err := json.Marshal(r)
		if err == nil {
			offs = append(offs, at)
			at += int64(len(b)) + 1
			_, err = w.Write(append(b, '\n'))
		}
		if err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			return err
		}
	}
	if err := w.Flush(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, t.path); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if d, err := os.Open(filepath.Dir(t.path)); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	if t.f != nil {
		_ = t.f.Close()
	}
	t.f, t.off, t.end = f, offs, at
	return nil
}
