package meter

import "time"

// Position is how far into its source an adapter has read. It lets a station
// that was away, or whose meter was, keep a period open until the records of
// it are in.
type Position struct {
	// Through is the latest period end of the records in the last answer,
	// whoever they are for; zero when it held none.
	Through time.Time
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
	*p = Position{All: records == 0}
	for _, e := range ends {
		if e.After(p.Through) {
			p.Through = e
		}
	}
}
