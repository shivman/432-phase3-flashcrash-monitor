// Package api is the alert-api service: a small REST + SSE surface over
// the serving zone and the Redis speed layer, plus /metrics for Prometheus.
package api

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"flashcrash/internal/store"
)

// Hot is the slice of Redis the API needs; satisfied by redisHot.
type Hot interface {
	Prices(ctx context.Context) (map[string]map[string]string, error)
	Subscribe(ctx context.Context) (<-chan string, func(), error)
	Ping(ctx context.Context) error
}

type Server struct {
	DB  store.Reader
	Hot Hot
	Log *slog.Logger
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	// /healthz is used by Compose: 200 only when Redis and TimescaleDB both respond.
	mux.HandleFunc("GET /healthz", s.healthz)
	mux.HandleFunc("GET /readyz", s.ready)
	mux.HandleFunc("GET /api/v1/alerts", s.alerts)
	mux.HandleFunc("GET /api/v1/alerts/stream", s.stream)
	mux.HandleFunc("GET /api/v1/prices", s.prices)
	mux.HandleFunc("GET /api/v1/windows/{symbol}", s.windows)
	mux.HandleFunc("GET /api/v1/latency", s.latency)
	mux.HandleFunc("GET /api/v1/venues", s.venues)
	mux.HandleFunc("GET /api/v1/demo-crash", s.demoCrash)
	mux.HandleFunc("GET /api/v1/agent-notes", s.agentNotes)
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /{$}", s.index)
	return logRequests(s.Log, mux)
}

func (s *Server) index(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"service": "flashcrash alert-api",
		"endpoints": []string{"/healthz", "/readyz", "/api/v1/alerts?symbol=&severity=&rule=&since=15m&limit=100",
			"/api/v1/alerts/stream (SSE)", "/api/v1/prices", "/api/v1/windows/{symbol}?since=5m",
			"/api/v1/latency?since=15m", "/api/v1/venues", "/api/v1/demo-crash",
			"/api/v1/agent-notes?symbol=&label=&since=1h&limit=100", "/metrics"},
	})
}

func (s *Server) healthz(w http.ResponseWriter, r *http.Request) {
	if err := s.depsOK(r.Context()); err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.Write([]byte("ok\n"))
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	if err := s.depsOK(r.Context()); err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.Write([]byte("ready\n"))
}

// depsOK returns nil only when TimescaleDB and Redis both answer a ping.
func (s *Server) depsOK(parent context.Context) error {
	ctx, cancel := context.WithTimeout(parent, 2*time.Second)
	defer cancel()
	if err := s.DB.Ping(ctx); err != nil {
		return fmt.Errorf("db: %w", err)
	}
	if err := s.Hot.Ping(ctx); err != nil {
		return fmt.Errorf("redis: %w", err)
	}
	return nil
}

// since parses "15m", "2h" or an RFC 3339 time; default is def ago.
func since(r *http.Request, def time.Duration) (time.Time, error) {
	v := r.URL.Query().Get("since")
	if v == "" {
		return time.Now().Add(-def), nil
	}
	if d, err := time.ParseDuration(v); err == nil {
		return time.Now().Add(-d), nil
	}
	t, err := time.Parse(time.RFC3339, v)
	if err != nil {
		return time.Time{}, fmt.Errorf("since: want a duration like 15m or an RFC 3339 time")
	}
	return t, nil
}

func (s *Server) alerts(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	from, err := since(r, 24*time.Hour)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	limit, _ := strconv.Atoi(q.Get("limit"))
	f := store.AlertFilter{Symbol: strings.ToUpper(q.Get("symbol")), Severity: q.Get("severity"),
		Rule: q.Get("rule"), Source: q.Get("source"), Since: from, Limit: limit}
	if f.Severity != "" && f.Severity != "info" && f.Severity != "warn" && f.Severity != "critical" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("severity must be info, warn or critical"))
		return
	}
	out, err := s.DB.Alerts(r.Context(), f)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"count": len(out), "alerts": out})
}

// stream relays the Redis "alerts" pub/sub channel as Server-Sent Events.
func (s *Server) stream(w http.ResponseWriter, r *http.Request) {
	fl, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("streaming unsupported"))
		return
	}
	msgs, closeFn, err := s.Hot.Subscribe(r.Context())
	if err != nil {
		writeErr(w, http.StatusServiceUnavailable, err)
		return
	}
	defer closeFn()
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	fmt.Fprint(w, ": connected\n\n")
	fl.Flush()
	keep := time.NewTicker(15 * time.Second)
	defer keep.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-keep.C:
			fmt.Fprint(w, ": keep-alive\n\n")
			fl.Flush()
		case m, ok := <-msgs:
			if !ok {
				return
			}
			fmt.Fprintf(w, "event: alert\ndata: %s\n\n", m)
			fl.Flush()
		}
	}
}

func (s *Server) prices(w http.ResponseWriter, r *http.Request) {
	p, err := s.Hot.Prices(r.Context())
	if err != nil {
		writeErr(w, http.StatusServiceUnavailable, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"count": len(p), "prices": p})
}

func (s *Server) windows(w http.ResponseWriter, r *http.Request) {
	from, err := since(r, 5*time.Minute)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	out, err := s.DB.Windows(r.Context(), strings.ToUpper(r.PathValue("symbol")), from)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"count": len(out), "windows": out})
}

func (s *Server) latency(w http.ResponseWriter, r *http.Request) {
	from, err := since(r, 15*time.Minute)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	rows, sum, err := s.DB.Latency(r.Context(), from)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"summary": sum, "target_p95_ms": 250, "stretch_p95_ms": 100,
		"meets_target": sum.Alerts == 0 || sum.P95IngestMs < 250, "series": rows})
}

func (s *Server) venues(w http.ResponseWriter, r *http.Request) {
	out, err := s.DB.Venues(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"venues": out,
		"attribution": "Geocoding © OpenStreetMap contributors via Nominatim (ODbL)"})
}

// demoCrash is Report 7: the simulator alerts of the last hour, oldest first,
// with time-from-first-alert so the escalation is easy to narrate.
func (s *Server) demoCrash(w http.ResponseWriter, r *http.Request) {
	from, err := since(r, time.Hour)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	sym := strings.ToUpper(r.URL.Query().Get("symbol"))
	if sym == "" {
		sym = "NVDA"
	}
	out, err := s.DB.Alerts(r.Context(), store.AlertFilter{Symbol: sym, Source: "simulator", Since: from, Limit: 200})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	type row struct {
		Rule, Severity string
		AlertTS        time.Time
		Price, Metric  float64
		IngestToMs     float64 `json:"ingest_to_alert_ms"`
	}
	rows := make([]row, 0, len(out))
	for i := len(out) - 1; i >= 0; i-- {
		a := out[i]
		rows = append(rows, row{a.RuleID, string(a.Severity), a.AlertTS, a.TriggerPrice, a.MetricValue, a.LatencyMsIngestToAlert})
	}
	writeJSON(w, http.StatusOK, map[string]any{"symbol": sym, "alerts": rows})
}

// agentNotes returns Phase 3 side-layer notes (Black Swan awareness / fake-risk).
// Written after alerts fire; never on the detect hot path.
func (s *Server) agentNotes(w http.ResponseWriter, r *http.Request) {
	from, err := since(r, time.Hour)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	out, err := s.DB.AgentNotes(r.Context(), from, strings.ToUpper(q.Get("symbol")), q.Get("label"), limit)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"count": len(out), "notes": out})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.Encode(v)
}

func writeErr(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, map[string]string{"error": err.Error()})
}

func logRequests(log *slog.Logger, h http.Handler) http.Handler {
	if log == nil {
		return h
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		h.ServeHTTP(w, r)
		if r.URL.Path != "/metrics" && r.URL.Path != "/healthz" {
			log.Debug("http", "method", r.Method, "path", r.URL.Path, "took", time.Since(start))
		}
	})
}
