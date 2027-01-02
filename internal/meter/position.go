package meter

import "time"

// Position is how far into its source an adapter has read. It lets a station
// that was away, or whose meter was, keep a period open until the records of
// it are in.
type Position struct {
	// Through is the latest period end of the records in the last answer,
	// whoever they are for; zero when it held none.
	Through time.Time
	// ends are those of all of them, for Newest.
	ends []time.Time
	// All: the last answer held nothing new, so every record the source had
	// when it was asked is read.
	All bool
}

// Positioned is an adapter that knows its position. The second result is
// false for one that reads a recording.
type Positioned interface {
	Position() (Position, bool)
}

// Position implements Positioned.
func (t *BgwTap) Position() (Position, bool) { return t.pos, t.sc == nil }

// Position implements Positioned.
func (t *UsageTee) Position() (Position, bool) { return t.pos, true }

func (p *Position) read(ends []time.Time, records int) {
	*p = Position{All: records == 0, ends: ends}
	for _, e := range ends {
		if e.After(p.Through) {
			p.Through = e
		}
	}
}

// Newest is Through without the records that end after limit: one dated in
// the future says nothing about how far the source is read.
func (p Position) Newest(limit time.Time) (at time.Time) {
	if p.ends == nil {
		p.ends = []time.Time{p.Through}
	}
	for _, e := range p.ends {
		if e.After(at) && !e.After(limit) {
			at = e
		}
	}
	return at
}
