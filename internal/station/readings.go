package station

import (
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/summary"
)

// maxHeldReadings bounds a readingHold. Past it the oldest go: a later
// reading's cumulative carries their use.
const maxHeldReadings = 4096

// readingHold keeps, in order, the readings of past periods that a meter
// still working through its backlog cannot take yet, so that each counts in
// its own period and none as the use of a later one.
type readingHold struct{ rs []meter.Reading }

func (h *readingHold) add(r meter.Reading) {
	if len(h.rs) >= maxHeldReadings {
		h.rs = h.rs[1:]
	}
	h.rs = append(h.rs, r)
}

func (h *readingHold) empty() bool { return len(h.rs) == 0 }

// ahead reports whether r is of a period due to close whose turn has not
// come: the meter takes a reading a few periods past the open one.
func (h *readingHold) ahead(r meter.Reading, m *meter.Meter, c *contract.Contract, now time.Time) bool {
	n, ok := summary.PeriodOf(c, r.PeriodEnd)
	return ok && n > m.Closed()+1+meter.DefaultMaxAhead && !r.PeriodEnd.After(now)
}

// feed gives m the readings whose turn has come, or all of them. Called after
// each close.
func (h *readingHold) feed(m *meter.Meter, c *contract.Contract, now time.Time, all bool) {
	for len(h.rs) > 0 && (all || !h.ahead(h.rs[0], m, c, now)) {
		_, _ = m.Ingest(h.rs[0])
		h.rs = h.rs[1:]
	}
	if len(h.rs) == 0 {
		h.rs = nil
	}
}
