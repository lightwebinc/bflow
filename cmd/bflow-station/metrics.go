package main

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/lightwebinc/bflow/internal/station"
)

// metricLabel escapes a metric's label value.
var metricLabel = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

// metrics serves GET /metrics: what each closed net-settle link holds
// unpaid, the channels whose configured meter cannot serve them or is
// silent, and those on which this station opens no further leg.
func metrics(h *station.Host, d *debts) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		var periods, sat, open, meter, silent, held strings.Builder
		for _, v := range h.Neighbors() {
			name := metricLabel.Replace(v.Name)
			for ch, why := range v.NoMeter {
				n := 0
				if why != "" {
					n = 1
				}
				_, _ = fmt.Fprintf(&meter, "bflow_station_no_meter{neighbor=\"%s\",channel=\"%.8s\"} %d\n", name, ch, n)
			}
			for ch, why := range v.MeterSilent {
				for _, cause := range station.SilentCauses {
					n := 0
					if why == cause {
						n = 1
					}
					_, _ = fmt.Fprintf(&silent, "bflow_station_meter_silent{neighbor=\"%s\",channel=\"%.8s\",cause=\"%s\"} %d\n", name, ch, cause, n)
				}
			}
			if !v.Closed {
				if v.Pays != "" {
					n := 0
					if v.OpenHeld != "" {
						n = 1
					}
					_, _ = fmt.Fprintf(&held, "bflow_station_open_held{neighbor=\"%s\",channel=\"%.8s\"} %d\n", name, v.Pays, n)
				}
				continue
			}
			_, _ = fmt.Fprintf(&open, "bflow_station_closed_unrecorded_periods{neighbor=\"%s\"} %d\n", name, v.NetOpen.Periods)
			for payer, u := range map[string]station.NetUnpaid{"neighbor": v.NetOwed, "station": v.NetOwing} {
				_, _ = fmt.Fprintf(&periods, "bflow_station_closed_unpaid_periods{neighbor=\"%s\",payer=\"%s\"} %d\n", name, payer, u.Periods)
				_, _ = fmt.Fprintf(&sat, "bflow_station_closed_unpaid_sat{neighbor=\"%s\",payer=\"%s\"} %d\n", name, payer, u.Sat)
			}
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		gauge := func(name, help, rows string) {
			_, _ = fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s gauge\n%s", name, help, name, rows)
		}
		gauge("bflow_station_closed_unpaid_periods", "Periods a closed link recorded that are not paid, by who owes them.", periods.String())
		gauge("bflow_station_closed_unpaid_sat", "Satoshis of those periods.", sat.String())
		gauge("bflow_station_closed_unrecorded_periods", "Periods of a closed link never recorded with the neighbor: their worth is not agreed.", open.String())
		gauge("bflow_station_no_meter", "1 when the configured meter cannot serve an open channel with the neighbor.", meter.String())
		d.write(gauge)
		gauge("bflow_station_meter_silent", "1 when the meter of an open channel has given no usable answer for longer than the stale hold.", silent.String())
		gauge("bflow_station_open_held", "1 when this station opens no further leg to the neighbor: it could pay nothing on it.", held.String())
	})
}
