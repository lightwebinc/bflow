package station

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/lane"
	"github.com/lightwebinc/bflow/internal/reconcile"
	"github.com/lightwebinc/bflow/internal/summary"
)

// A party's summary of a period is one METER_SUMMARY, or, past
// summary.MaxMeterLeaves leaves, pages of it (summary.Paginate): each page
// a message in its own signed envelope. A station keeps a period's summary
// (Own, Peer, the journal's reconcile op) as the one envelope, or as a JSON
// array of the page envelopes in page order: a state saved before pages
// reads the same.

// pageEnvs is a kept summary's envelopes: the one, or the pages in order.
func pageEnvs(raw json.RawMessage) ([]json.RawMessage, error) {
	if len(raw) == 0 || raw[0] != '[' {
		return []json.RawMessage{raw}, nil
	}
	var envs []json.RawMessage
	if err := json.Unmarshal(raw, &envs); err != nil {
		return nil, err
	}
	if len(envs) < 2 || len(envs) > summary.MaxPages {
		return nil, fmt.Errorf("%d page envelopes", len(envs))
	}
	return envs, nil
}

// packPages is how a summary's envelopes are kept: the one envelope as it
// is, or a JSON array of the pages (canonical: no white space).
func packPages(envs []json.RawMessage) json.RawMessage {
	if len(envs) == 1 {
		return envs[0]
	}
	out := []byte{'['}
	for i, e := range envs {
		if i > 0 {
			out = append(out, ',')
		}
		out = append(out, e...)
	}
	return append(out, ']')
}

// storedSummary is a kept summary: its envelopes' bodies, joined when it
// came in pages. check, when set, is run on every envelope first.
func storedSummary(raw json.RawMessage, check func(*lane.Envelope) error) (*summary.MeterSummary, error) {
	envs, err := pageEnvs(raw)
	if err != nil {
		return nil, err
	}
	pages := make([]*summary.MeterSummary, 0, len(envs))
	for _, r := range envs {
		e, err := lane.Decode(r, 0)
		if err != nil {
			return nil, err
		}
		if check != nil {
			if err := check(e); err != nil {
				return nil, err
			}
		}
		ms, err := summary.DecodeMeterSummary(e.Body)
		if err != nil {
			return nil, err
		}
		pages = append(pages, ms)
	}
	return summary.JoinPages(pages)
}

// storedSide is a kept summary as the reconciler takes it.
func storedSide(raw json.RawMessage, check func(*lane.Envelope) error) (reconcile.Side, error) {
	if bytes.Equal(raw, setAsideNull) {
		return reconcile.Side{}, nil // set aside: as if none was sent
	}
	ms, err := storedSummary(raw, check)
	if err != nil {
		return reconcile.Side{}, err
	}
	return reconcile.Side{Summary: ms, Signed: raw}, nil
}

// storedBodies is a kept summary's message bodies, in page order, as they
// are sent again (each re-sealed).
func storedBodies(raw json.RawMessage) ([][]byte, error) {
	envs, err := pageEnvs(raw)
	if err != nil {
		return nil, err
	}
	out := make([][]byte, 0, len(envs))
	for _, r := range envs {
		e, err := lane.Decode(r, 0)
		if err != nil {
			return nil, err
		}
		out = append(out, e.Body)
	}
	return out, nil
}

// maxPagedPeriods bounds the periods whose pages a receiver holds while
// some are still missing: a sender sends its pages in order, period by
// period, so more than a few open at once means pages were lost; a page of
// a further period is dropped and comes again with the sender's resend.
// With summary.MaxPages pages of at most summary.MaxMeterBytes, this caps
// what a peer's partial pages hold at about 256 MiB.
const maxPagedPeriods = 4

// errPagesFull: a page of a further period while maxPagedPeriods are open.
var errPagesFull = errors.New("pages of too many periods are open")

// pageSet is one party's pages of one period, as they come.
type pageSet struct {
	envs   []json.RawMessage
	bodies [][]byte
	pages  []*summary.MeterSummary
	held   int
	size   int
}

// pageCollector gathers a party's pages, period by period, until a
// period's are all in.
type pageCollector struct {
	sets map[uint64]*pageSet
}

// add takes one message of period ms.Seq (its envelope raw and body). A
// period that fits one message is returned at once. A page is held until
// every page of its period is in; then the period's envelopes (packed) and
// its joined summary are returned. A page held already with the same body
// is ignored (nil, nil, nil). A page that differs from one held, or from
// the others in a member all pages share, or pages that do not join, drop
// every page held for the period: an error says why, and the sender's
// resend starts it again.
func (c *pageCollector) add(raw json.RawMessage, body []byte, ms *summary.MeterSummary) (json.RawMessage, *summary.MeterSummary, error) {
	if ms.Pages == 0 {
		return raw, ms, nil
	}
	if c.sets == nil {
		c.sets = map[uint64]*pageSet{}
	}
	set := c.sets[ms.Seq]
	if set == nil {
		if len(c.sets) >= maxPagedPeriods {
			return nil, nil, errPagesFull
		}
		set = &pageSet{envs: make([]json.RawMessage, ms.Pages), bodies: make([][]byte, ms.Pages), pages: make([]*summary.MeterSummary, ms.Pages)}
		c.sets[ms.Seq] = set
	}
	for _, p := range set.pages {
		if p != nil && !summary.SamePeriodMembers(p, ms) {
			delete(c.sets, ms.Seq)
			return nil, nil, fmt.Errorf("period %d: page %d differs from the pages held in a member all pages share; its pages are dropped", ms.Seq, ms.Page)
		}
	}
	i := ms.Page - 1
	if set.pages[i] != nil {
		if bytes.Equal(set.bodies[i], body) {
			return nil, nil, nil
		}
		delete(c.sets, ms.Seq)
		return nil, nil, fmt.Errorf("period %d: a second, different page %d; its pages are dropped", ms.Seq, ms.Page)
	}
	set.envs[i] = append(json.RawMessage(nil), raw...)
	set.size += len(raw) + len(body)
	set.bodies[i] = append([]byte(nil), body...)
	set.pages[i] = ms
	set.held++
	if set.held < len(set.pages) {
		return nil, nil, nil
	}
	delete(c.sets, ms.Seq)
	whole, err := summary.JoinPages(set.pages)
	if err != nil {
		return nil, nil, fmt.Errorf("period %d: its pages do not join (%v); they are dropped", ms.Seq, err)
	}
	return packPages(set.envs), whole, nil
}

// drop drops what is held for period n.
func (c *pageCollector) drop(n uint64) { delete(c.sets, n) }

// forget drops what is held for periods at or below n.
func (c *pageCollector) forget(n uint64) {
	for q := range c.sets {
		if q <= n {
			delete(c.sets, q)
		}
	}
}

// Paged summaries are kept out of the state file. A summary that came in
// pages (a JSON array of envelopes, up to summary.MaxPages of about 1 MiB)
// is written once to a side file named by its SHA-256, in the directory
// beside the state file (sumDir), and the state (Own, Peer) and the
// journal's reconcile op carry only a reference to it: the JSON string
// "pages:<sha256 hex>:<bytes>". A summary of one envelope stays inline, as
// before. A reference is read back and checked against its hash; the side
// file is written before any state that names it. Without a state file
// (a station in memory) the store is in memory.
const sumRefPrefix = "pages:"

// sumDir is the side directory of the paged summaries of state file path.
func sumDir(statePath string) string { return statePath + ".pages" }

// sumStore keeps paged summaries by hash.
type sumStore struct {
	dir string
	mem map[string][]byte
}

// isSumRef reports whether raw is a reference to a side file.
func isSumRef(raw json.RawMessage) bool { return len(raw) > 0 && raw[0] == '"' }

// parseSumRef is the hash and size a reference names.
func parseSumRef(raw json.RawMessage) (string, int, error) {
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", 0, err
	}
	rest, ok := strings.CutPrefix(s, sumRefPrefix)
	h, n, ok2 := strings.Cut(rest, ":")
	size, err := strconv.Atoi(n)
	if !ok || !ok2 || len(h) != 64 || err != nil || size < 0 {
		return "", 0, fmt.Errorf("summary reference %q", s)
	}
	if _, err := hex.DecodeString(h); err != nil {
		return "", 0, fmt.Errorf("summary reference %q", s)
	}
	return h, size, nil
}

// heldBytes is the bytes a kept summary holds: its size, or the size its
// reference names.
func heldBytes(raw json.RawMessage) int {
	if isSumRef(raw) {
		if _, n, err := parseSumRef(raw); err == nil {
			return n
		}
	}
	return len(raw)
}

// put keeps raw: one envelope is returned as it is; pages are written to
// their side file (once) and their reference is returned.
func (st *sumStore) put(raw json.RawMessage) (json.RawMessage, error) {
	if len(raw) == 0 || raw[0] != '[' {
		return raw, nil
	}
	sum := sha256.Sum256(raw)
	h := hex.EncodeToString(sum[:])
	ref, _ := json.Marshal(fmt.Sprintf("%s%s:%d", sumRefPrefix, h, len(raw)))
	if st.dir == "" {
		if st.mem == nil {
			st.mem = map[string][]byte{}
		}
		st.mem[h] = append([]byte(nil), raw...)
		return ref, nil
	}
	path := filepath.Join(st.dir, h)
	if _, err := os.Stat(path); err == nil {
		return ref, nil
	}
	if err := os.MkdirAll(st.dir, 0o700); err != nil {
		return nil, err
	}
	if err := enforce.AtomicWrite(path, raw, 0o600); err != nil {
		return nil, err
	}
	return ref, nil
}

// get is the summary raw keeps: raw itself, or the side file its reference
// names, checked against the hash.
func (st *sumStore) get(raw json.RawMessage) (json.RawMessage, error) {
	if !isSumRef(raw) {
		return raw, nil
	}
	h, n, err := parseSumRef(raw)
	if err != nil {
		return nil, err
	}
	var b []byte
	if st.dir == "" {
		b = st.mem[h]
	} else if b, err = os.ReadFile(filepath.Join(st.dir, h)); err != nil {
		return nil, fmt.Errorf("paged summary %s: %w", h[:16], err)
	}
	sum := sha256.Sum256(b)
	if len(b) != n || hex.EncodeToString(sum[:]) != h {
		return nil, fmt.Errorf("paged summary %s: missing or changed", h[:16])
	}
	return b, nil
}

// remove drops the side file of hash h.
func (st *sumStore) remove(h string) error {
	if st.dir == "" {
		delete(st.mem, h)
		return nil
	}
	err := os.Remove(filepath.Join(st.dir, h))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// What the side files keep, and for how long. Every reconciled period's
// two summaries (the journal's reconcile op) and every large reading's
// leaves (its ingest op) stay as long as the journal names them: a restart
// and the audit replay the journal from the channel's start, and section
// 4.6 of the channel's specification keeps both parties' signed summaries,
// every page, until the dispute window of every period has passed. The
// journal names them for the life of the state file, so that evidence
// grows with the periods; bounding it needs a journal checkpoint (the
// operations seam), not pruning. A side file that Own or Peer named and no
// longer names (a summary rebuilt, a peer's summary replaced or set aside)
// is an orphan: kept until its period's dispute window has passed, then
// removed, unless the journal or the state names it again by then.

// orphanSumLocked records raw, the summary Own or Peer kept for period n
// and is about to drop, as an orphan when it names a side file.
func (s *Station) orphanSumLocked(raw json.RawMessage, n uint64) {
	if !isSumRef(raw) {
		return
	}
	h, _, err := parseSumRef(raw)
	if err != nil {
		return
	}
	if s.snap.SumOrphans == nil {
		s.snap.SumOrphans = map[string]uint64{}
	}
	if p, ok := s.snap.SumOrphans[h]; !ok || n > p {
		s.snap.SumOrphans[h] = n
	}
}

// sumRefsLocked is every side file the journal or the state names.
func (s *Station) sumRefsLocked() map[string]bool {
	refs := map[string]bool{}
	add := func(raw json.RawMessage) {
		if isSumRef(raw) {
			if h, _, err := parseSumRef(raw); err == nil {
				refs[h] = true
			}
		}
	}
	for i := range s.ops {
		o := &s.ops[i]
		add(o.A)
		add(o.B)
		if o.Read != nil {
			add(o.Read.LeavesRef)
		}
	}
	for _, raw := range s.snap.Own {
		add(raw)
	}
	for _, raw := range s.snap.Peer {
		add(raw)
	}
	return refs
}

// pruneSumsLocked removes each orphan side file that nothing names and
// whose period's dispute window has passed. Run after a save: the state
// on file then names what the state in memory names.
func (s *Station) pruneSumsLocked(now time.Time) {
	var due []string
	for h, n := range s.snap.SumOrphans {
		if !s.disputeOpenLocked(n, now) {
			due = append(due, h)
		}
	}
	if len(due) == 0 {
		return
	}
	refs := s.sumRefsLocked()
	for _, h := range due {
		if !refs[h] {
			if err := s.sums.remove(h); err != nil {
				s.logOnceLocked("pages prune", "error", "remove the paged summary %s: %v", h[:16], err)
				continue
			}
		}
		delete(s.snap.SumOrphans, h)
	}
	for h := range s.snap.SumOrphans {
		if refs[h] {
			delete(s.snap.SumOrphans, h) // named again: the journal keeps it
		}
	}
}

// maxPeerHeldBytes bounds the bytes of the peer's summaries a station holds
// unreconciled (Peer and the pages not all in yet): four periods of the
// largest pages. The summary of the next period to reconcile is always taken;
// one of a later period past the bound is dropped and comes again with the
// peer's resend.
const maxPeerHeldBytes = 4 * summary.MaxPages * summary.MaxMeterBytes

// bytes is what the collector holds.
func (c *pageCollector) bytes() int {
	n := 0
	for _, set := range c.sets {
		n += set.size
	}
	return n
}
