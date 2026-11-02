//go:build integration

package store

import (
	"context"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"

	"flashcrash/internal/model"
)

// Runs against a real TimescaleDB (DATABASE_URL, default the compose stack).
func TestWriterRoundTrip(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://flashcrash:flashcrash@localhost:5432/flashcrash?sslmode=disable"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	pool, err := Connect(ctx, dsn, log)
	if err != nil {
		t.Skipf("database not reachable: %v", err)
	}
	defer pool.Close()
	// Migrations are idempotent.
	for i := 0; i < 2; i++ {
		if err := Migrate(ctx, pool, log); err != nil {
			t.Fatalf("migrate #%d: %v", i+1, err)
		}
	}
	const sym = "ITEST"
	cleanup := func() {
		for _, q := range []string{
			`DELETE FROM serving.alerts WHERE symbol = 'ITEST'`,
			`DELETE FROM clean.ticks_clean WHERE symbol = 'ITEST'`,
			`DELETE FROM clean.symbol_window_stats WHERE symbol = 'ITEST'`,
			`DELETE FROM raw.ticks_raw WHERE symbol = 'ITEST'`,
			`DELETE FROM serving.latency_metrics WHERE symbol = 'ITEST'`,
		} {
			pool.Exec(context.Background(), q)
		}
	}
	cleanup()
	defer cleanup()

	now := time.Now().UTC().Truncate(time.Millisecond)
	w := NewWriter(pool, log)
	w.Raw(model.RawRow{SourceAdapter: "itest", AssetClass: "equity", Symbol: sym, Venue: "SIM",
		Payload: []byte(`{"s":"ITEST","p":1}`), IngestTS: now})
	w.Clean(&model.Tick{Symbol: sym, AssetClass: model.Equity, Venue: "SIM", Price: 10, Size: 5,
		ExchangeTS: now, IngestTS: now, IngestSeq: 1, Conditions: []string{"1", "12"},
		SourceAdapter: "itest", TSQuality: model.TSOK})
	w.Window(model.WindowStat{Symbol: sym, WindowEndTS: now, WindowSeconds: 30, LastPrice: 10,
		PctChange: -2.5, ReturnZScore: -3.1, TradeCount: 7, VolumeSum: 70})
	id := uuid.NewString()
	w.Alert(model.Alert{AlertID: id, AlertTS: now, Symbol: sym, AssetClass: model.Equity, RuleID: "pct_drop",
		Severity: model.Warn, TriggerPrice: 9.75, MetricValue: 2.5, Threshold: 2, ExchangeTS: now,
		IngestTS: now, LatencyMsIngestToAlert: 0.2, SourceAdapter: "itest"})
	w.Latency(model.LatencyMetric{MetricTS: now, Symbol: sym, AssetClass: "equity", P50LatencyMs: 0.1,
		P95LatencyMs: 0.3, TicksPerSec: 1})
	if err := w.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}

	q := &Queries{Pool: pool}
	alerts, err := q.Alerts(ctx, AlertFilter{Symbol: sym, Since: now.Add(-time.Minute)})
	if err != nil || len(alerts) != 1 || alerts[0].AlertID != id || alerts[0].Severity != model.Warn {
		t.Fatalf("alerts = %+v, err %v", alerts, err)
	}
	wins, err := q.Windows(ctx, sym, now.Add(-time.Minute))
	if err != nil || len(wins) != 1 || wins[0].TradeCount != 7 {
		t.Fatalf("windows = %+v, err %v", wins, err)
	}
	var conds []string
	if err := pool.QueryRow(ctx, `SELECT conditions FROM clean.ticks_clean WHERE symbol=$1`, sym).Scan(&conds); err != nil ||
		len(conds) != 2 || conds[1] != "12" {
		t.Fatalf("conditions = %v, err %v", conds, err)
	}
	var raw int
	pool.QueryRow(ctx, `SELECT count(*) FROM raw.ticks_raw WHERE symbol=$1`, sym).Scan(&raw)
	if raw != 1 {
		t.Fatalf("raw rows = %d", raw)
	}
}
