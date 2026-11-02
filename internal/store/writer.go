package store

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"flashcrash/internal/metrics"
	"flashcrash/internal/model"
)

// Writer buffers rows in memory and flushes them with COPY every
// FlushEvery or as soon as one table reaches FlushRows (Phase 2 §6.3:
// 250 ms / 5,000 rows). The hot path only appends under a short mutex; it
// never waits for the database. If the database stalls, the buffer is
// capped at MaxBuffered rows per table and the overflow is counted.
type Writer struct {
	pool        *pgxpool.Pool
	log         *slog.Logger
	FlushEvery  time.Duration
	FlushRows   int
	MaxBuffered int

	mu      sync.Mutex
	raw     [][]any
	clean   [][]any
	windows [][]any
	alerts  [][]any
	latency [][]any
	kick    chan struct{}
}

func NewWriter(pool *pgxpool.Pool, log *slog.Logger) *Writer {
	return &Writer{pool: pool, log: log, FlushEvery: 250 * time.Millisecond, FlushRows: 5000,
		MaxBuffered: 500_000, kick: make(chan struct{}, 1)}
}

var _ model.Sink = (*Writer)(nil)

func (w *Writer) add(buf *[][]any, table string, row []any) {
	w.mu.Lock()
	if len(*buf) >= w.MaxBuffered {
		w.mu.Unlock()
		metrics.WriterDropped.WithLabelValues(table).Inc()
		return
	}
	*buf = append(*buf, row)
	full := len(*buf) >= w.FlushRows
	w.mu.Unlock()
	if full {
		select {
		case w.kick <- struct{}{}:
		default:
		}
	}
}

func (w *Writer) Raw(r model.RawRow) {
	w.add(&w.raw, "ticks_raw", []any{time.Now(), r.SourceAdapter, r.AssetClass, r.Symbol, r.Venue, string(r.Payload), r.IngestTS})
}

func (w *Writer) Clean(t *model.Tick) {
	cond := t.Conditions
	if cond == nil {
		cond = []string{}
	}
	w.add(&w.clean, "ticks_clean", []any{uuid.New(), t.Symbol, string(t.AssetClass), t.Venue, t.Price, t.Size,
		t.ExchangeTS, t.IngestTS, t.IngestSeq, cond, t.SourceAdapter, string(t.TSQuality), t.IsDuplicate})
}

func (w *Writer) Window(s model.WindowStat) {
	w.add(&w.windows, "symbol_window_stats", []any{s.Symbol, s.WindowEndTS, s.WindowSeconds, s.LastPrice,
		s.PctChange, s.ReturnZScore, s.TradeCount, s.VolumeSum})
}

func (w *Writer) Alert(a model.Alert) {
	id, err := uuid.Parse(a.AlertID)
	if err != nil {
		id = uuid.New()
	}
	w.add(&w.alerts, "alerts", []any{id, a.AlertTS, a.Symbol, string(a.AssetClass), a.RuleID, string(a.Severity),
		a.TriggerPrice, a.MetricValue, a.Threshold, a.ExchangeTS, a.IngestTS, a.LatencyMsEventToAlert,
		a.LatencyMsIngestToAlert, a.SourceAdapter})
	// Alerts are rare and wanted on the dashboard quickly.
	select {
	case w.kick <- struct{}{}:
	default:
	}
}

func (w *Writer) Latency(m model.LatencyMetric) {
	w.add(&w.latency, "latency_metrics", []any{m.MetricTS, m.Symbol, m.AssetClass, m.P50LatencyMs, m.P95LatencyMs,
		m.TicksPerSec, m.Rejects, m.DropsBackpressure, m.Reconnects})
}

type copySpec struct {
	table pgx.Identifier
	name  string
	cols  []string
}

var (
	specRaw     = copySpec{pgx.Identifier{"raw", "ticks_raw"}, "ticks_raw", []string{"received_at", "source_adapter", "asset_class", "symbol", "venue", "payload_json", "ingest_ts"}}
	specClean   = copySpec{pgx.Identifier{"clean", "ticks_clean"}, "ticks_clean", []string{"tick_id", "symbol", "asset_class", "venue", "price", "size", "exchange_ts", "ingest_ts", "ingest_seq", "conditions", "source_adapter", "ts_quality", "is_duplicate"}}
	specWindows = copySpec{pgx.Identifier{"clean", "symbol_window_stats"}, "symbol_window_stats", []string{"symbol", "window_end_ts", "window_seconds", "last_price", "pct_change", "return_zscore", "trade_count", "volume_sum"}}
	specAlerts  = copySpec{pgx.Identifier{"serving", "alerts"}, "alerts", []string{"alert_id", "alert_ts", "symbol", "asset_class", "rule_id", "severity", "trigger_price", "metric_value", "threshold", "exchange_ts", "ingest_ts", "latency_ms_event_to_alert", "latency_ms_ingest_to_alert", "source_adapter"}}
	specLatency = copySpec{pgx.Identifier{"serving", "latency_metrics"}, "latency_metrics", []string{"metric_ts", "symbol", "asset_class", "p50_latency_ms", "p95_latency_ms", "ticks_per_sec", "rejects", "drops_backpressure", "reconnects"}}
)

// Run flushes until ctx ends, then performs a final flush.
func (w *Writer) Run(ctx context.Context) {
	t := time.NewTicker(w.FlushEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			fctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			w.Flush(fctx)
			cancel()
			return
		case <-t.C:
		case <-w.kick:
		}
		w.Flush(ctx)
	}
}

// Flush writes everything buffered so far. Alerts go first: they are the
// product, raw rows are the audit trail. It returns the first COPY error so
// the scale-out writer acks its stream entries only after a clean flush.
func (w *Writer) Flush(ctx context.Context) error {
	w.mu.Lock()
	batches := []struct {
		spec copySpec
		rows [][]any
	}{
		{specAlerts, w.alerts}, {specLatency, w.latency}, {specClean, w.clean}, {specWindows, w.windows}, {specRaw, w.raw},
	}
	w.alerts, w.latency, w.clean, w.windows, w.raw = nil, nil, nil, nil, nil
	w.mu.Unlock()

	start := time.Now()
	n := 0
	var first error
	for _, b := range batches {
		if len(b.rows) == 0 {
			continue
		}
		_, err := w.pool.CopyFrom(ctx, b.spec.table, b.spec.cols, pgx.CopyFromRows(b.rows))
		if err != nil {
			metrics.WriterErrors.Inc()
			w.log.Error("copy failed", "table", b.spec.name, "rows", len(b.rows), "err", err)
			if first == nil {
				first = err
			}
			continue
		}
		metrics.WriterRows.WithLabelValues(b.spec.name).Add(float64(len(b.rows)))
		n += len(b.rows)
	}
	if n > 0 {
		metrics.WriterFlush.Observe(time.Since(start).Seconds())
	}
	return first
}
