package main

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/station"
)

// debts reports what each net-settle neighbor can owe this station without
// paying, and owes it now: a log line for each channel, and GET /metrics.
type debts struct {
	h         *station.Host
	ns        []Neighbor
	throttle  enforce.Throttle
	escalates bool
	say       func(string, ...any)
	said      map[string]string // neighbor: the line last logged
}

func (d *debts) nets(n Neighbor) bool {
	return n.Pays != nil && !n.prepays()
}

func (d *debts) exposure(n Neighbor) (station.NetExposure, string, bool) {
	return d.h.NetExposure(n.Name, n.MaxBytesPerSecond, d.throttle, d.escalates)
}

// report logs a neighbor's worst debt once for each contract it pays on,
// and again when it changes. At start a link not paired yet has its line
// too.
func (d *debts) report(start bool) {
	for _, n := range d.ns {
		if !d.nets(n) {
			continue
		}
		line := "worst unpaid debt: known once the neighbor has proposed its half"
		if e, ch, ok := d.exposure(n); ok {
			line = fmt.Sprintf("channel %.8s: %s", ch, e)
		} else if !start {
			continue
		}
		if d.said[n.Name] != line {
			d.said[n.Name] = line
			d.say("neighbor %s (%s): %s", n.Name, contract.DisciplineNetSettle, line)
		}
	}
}

// labelValue escapes a metric's label value.
var labelValue = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

func (d *debts) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	var now, worst strings.Builder
	for _, n := range d.ns {
		if !d.nets(n) {
			continue
		}
		name := labelValue.Replace(n.Name)
		if sat, ok := d.h.NetDebt(n.Name); ok {
			_, _ = fmt.Fprintf(&now, "bflow_station_net_debt_sat{neighbor=\"%s\"} %d\n", name, sat)
		}
		if e, _, ok := d.exposure(n); ok && e.Known {
			_, _ = fmt.Fprintf(&worst, "bflow_station_net_worst_debt_sat{neighbor=\"%s\"} %d\n", name, e.Sat)
		}
	}
	_, _ = fmt.Fprintf(w, "# HELP bflow_station_net_debt_sat What a net-settle neighbor owes this station now and has not proven paid.\n# TYPE bflow_station_net_debt_sat gauge\n%s", now.String())
	_, _ = fmt.Fprintf(w, "# HELP bflow_station_net_worst_debt_sat The most a net-settle neighbor can owe before the gate stops it (absent when it cannot be computed).\n# TYPE bflow_station_net_worst_debt_sat gauge\n%s", worst.String())
}
