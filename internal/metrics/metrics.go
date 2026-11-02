// Package metrics defines the Prometheus series every service exports on
// /metrics. Go runtime and GC metrics come from the default collectors.
package metrics

import (
	"net/http"
	"net/http/pprof"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	Ticks = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "flashcrash_ticks_total", Help: "Accepted ticks by asset class.",
	}, []string{"asset_class"})
	Rejects = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "flashcrash_rejects_total", Help: "Ticks rejected by quality checks.",
	}, []string{"reason"})
	DropsBackpressure = promauto.NewCounter(prometheus.CounterOpts{
		Name: "flashcrash_drops_backpressure_total", Help: "Ticks coalesced away because the ingress channel was full.",
	})
	Duplicates = promauto.NewCounter(prometheus.CounterOpts{
		Name: "flashcrash_duplicates_total", Help: "Reconnect replays flagged is_duplicate.",
	})
	Collisions = promauto.NewCounter(prometheus.CounterOpts{
		Name: "flashcrash_fingerprint_collisions_total", Help: "Identical prints outside a reconnect window (kept).",
	})
	Reconnects = promauto.NewCounter(prometheus.CounterOpts{
		Name: "flashcrash_ws_reconnects_total", Help: "WebSocket reconnects.",
	})
	IngressDepth = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "flashcrash_ingress_depth", Help: "Ticks waiting in the bounded ingress channel.",
	})
	Alerts = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "flashcrash_alerts_total", Help: "Alerts raised.",
	}, []string{"rule", "severity"})
	Decision = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "flashcrash_ingest_to_decision_seconds",
		Help:    "Ingest timestamp to rule decision, per tick.",
		Buckets: []float64{.0001, .00025, .0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1},
	})
	WriterRows = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "flashcrash_writer_rows_total", Help: "Rows written by table.",
	}, []string{"table"})
	WriterFlush = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "flashcrash_writer_flush_seconds", Help: "Duration of one batched COPY flush.",
		Buckets: prometheus.ExponentialBuckets(0.001, 2, 14),
	})
	WriterErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "flashcrash_writer_errors_total", Help: "Failed flushes.",
	})
	WriterDropped = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "flashcrash_writer_dropped_total", Help: "Rows dropped because the writer buffer was full.",
	}, []string{"table"})
)

// Handler serves /metrics, /healthz and the pprof endpoints used by the
// GC/heap analysis in RESULTS.md.
func Handler(ready func() bool) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok\n")) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if ready != nil && !ready() {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte("ready\n"))
	})
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	return mux
}
