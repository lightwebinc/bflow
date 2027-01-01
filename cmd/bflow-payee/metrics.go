package main

import (
	"fmt"
	"net/http"

	"github.com/lightwebinc/bflow/internal/station"
)

// metrics serves GET /metrics: the channels whose configured meter cannot
// serve them, which have their gate closed, and those whose meter is silent,
// which are throttled.
func metrics(sv *station.Server) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = fmt.Fprint(w, "# HELP bflow_payee_no_meter 1 when the configured meter cannot serve an open channel; its gate is closed.\n# TYPE bflow_payee_no_meter gauge\n")
		silent := ""
		for _, st := range sv.Stations() {
			in := st.Info()
			if in.Closed {
				continue
			}
			n := 0
			if in.NoMeter != "" {
				n = 1
			}
			_, _ = fmt.Fprintf(w, "bflow_payee_no_meter{channel=\"%.8s\"} %d\n", in.Channel, n)
			for _, cause := range station.SilentCauses {
				n = 0
				if in.MeterSilentCause == cause {
					n = 1
				}
				silent += fmt.Sprintf("bflow_payee_meter_silent{channel=\"%.8s\",cause=\"%s\"} %d\n", in.Channel, cause, n)
			}
		}
		_, _ = fmt.Fprint(w, "# HELP bflow_payee_meter_silent 1 when the meter of an open channel has given no usable answer for longer than the stale hold; its gate is throttled.\n# TYPE bflow_payee_meter_silent gauge\n"+silent)
	})
}
