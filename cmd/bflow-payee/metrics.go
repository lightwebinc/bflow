package main

import (
	"fmt"
	"net/http"

	"github.com/lightwebinc/bflow/internal/station"
)

// metrics serves GET /metrics: the channels whose configured meter cannot
// serve them, which have their gate closed.
func metrics(sv *station.Server) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = fmt.Fprint(w, "# HELP bflow_payee_no_meter 1 when the configured meter cannot serve an open channel; its gate is closed.\n# TYPE bflow_payee_no_meter gauge\n")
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
		}
	})
}
