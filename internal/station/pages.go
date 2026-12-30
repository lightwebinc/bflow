package station

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"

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

// forget drops what is held for periods at or below n.
func (c *pageCollector) forget(n uint64) {
	for q := range c.sets {
		if q <= n {
			delete(c.sets, q)
		}
	}
}
