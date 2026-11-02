// Package bench holds the reproducible load tests behind RESULTS.md:
//
//	rules  single-core detector throughput (ns per tick)
//	scale  sustained load: N symbols through the full in-process pipeline
//	herd   market-open burst + reconnect replay into the bounded ingress
//	store  COPY vs row-by-row INSERT into clean.ticks_clean
//
// Every run prints one JSON object per scenario so the numbers in RESULTS.md
// can be regenerated with `flashcrash bench`.
package bench

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"flashcrash/internal/detect"
	"flashcrash/internal/ingest"
	"flashcrash/internal/model"
	"flashcrash/internal/pipeline"
	"flashcrash/internal/sim"
	"flashcrash/internal/symbols"
)

type Result struct {
	Scenario string         `json:"scenario"`
	Params   map[string]any `json:"params"`
	Metrics  map[string]any `json:"metrics"`
	Env      map[string]any `json:"env"`
}

func env() map[string]any {
	return map[string]any{"go": runtime.Version(), "cpus": runtime.NumCPU(), "goos": runtime.GOOS, "goarch": runtime.GOARCH}
}

// countSink counts persisted rows and keeps the per-second latency rows.
type countSink struct {
	raw, clean, dup, windows, alerts atomic.Int64
	mu                               sync.Mutex
	lat                              []model.LatencyMetric
}

func (s *countSink) Raw(model.RawRow) { s.raw.Add(1) }
func (s *countSink) Clean(t *model.Tick) {
	s.clean.Add(1)
	if t.IsDuplicate {
		s.dup.Add(1)
	}
}
func (s *countSink) Window(model.WindowStat) { s.windows.Add(1) }
func (s *countSink) Alert(model.Alert)       { s.alerts.Add(1) }
func (s *countSink) Latency(m model.LatencyMetric) {
	if m.AssetClass == "ALL" && m.TicksPerSec > 0 {
		s.mu.Lock()
		s.lat = append(s.lat, m)
		s.mu.Unlock()
	}
}

func batchOf(trades []ingest.Trade, recv time.Time) ingest.Batch {
	return ingest.Batch{Received: recv, Trades: trades, Raw: make([]json.RawMessage, len(trades))}
}

// Rules measures the detector alone on one goroutine.
func Rules(n int) Result {
	list := symbols.Synthetic(100, 10)
	reg := symbols.New(list)
	norm := ingest.NewNormalizer(reg, "bench")
	cfg := detect.Defaults()
	cfg.SessionGate = false
	d := detect.New(cfg, detect.NoBaseline{}, nopEmit{})
	g := sim.NewGenerator(list, 1)
	now := time.Now().Add(-time.Hour)
	ticks := make([]model.Tick, 0, n)
	for len(ticks) < n {
		now = now.Add(100 * time.Millisecond)
		for _, tr := range g.Step(now, 100*time.Millisecond) {
			t, _ := norm.Normalize(tr, now)
			ticks = append(ticks, t)
		}
	}
	ticks = ticks[:n]
	start := time.Now()
	for i := range ticks {
		d.Process(&ticks[i])
	}
	el := time.Since(start)
	return Result{Scenario: "rules", Params: map[string]any{"ticks": n, "symbols": 100, "rules": 3},
		Metrics: map[string]any{"ns_per_tick": el.Nanoseconds() / int64(n), "ticks_per_sec_one_core": int(float64(n) / el.Seconds())},
		Env:     env()}
}

type nopEmit struct{}

func (nopEmit) Alert(model.Alert)       {}
func (nopEmit) Window(model.WindowStat) {}

// Scale runs `symbols` instruments at `tps` trades/s each through the real
// pipeline (normalise, ingress, 8 workers, dedupe, detector, roll-up) for d.
func Scale(ctx context.Context, nSym int, tps float64, d time.Duration) Result {
	list := symbols.Synthetic(nSym, tps)
	reg := symbols.New(list)
	sink := &countSink{}
	cfg := detect.Defaults()
	cfg.SessionGate = false
	p := pipeline.New(pipeline.Options{Detect: cfg, Sink: sink, Normalizer: ingest.NewNormalizer(reg, "bench"),
		Log: slog.New(slog.DiscardHandler)})
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	batches := make(chan ingest.Batch, 64)
	go p.Run(ctx, batches)
	g := sim.NewGenerator(list, 2)
	frame := 50 * time.Millisecond
	tk := time.NewTicker(frame)
	defer tk.Stop()
	sent := 0
	var genTime time.Duration
	end := time.Now().Add(d)
	last := time.Now()
	for now := range tk.C {
		if now.After(end) {
			break
		}
		t0 := time.Now()
		trades := g.Step(now, now.Sub(last))
		genTime += time.Since(t0)
		last = now
		sent += len(trades)
		batches <- batchOf(trades, time.Now())
	}
	time.Sleep(1500 * time.Millisecond) // drain and one more roll-up
	p50s, p95s := latencyStats(sink)
	return Result{Scenario: "scale", Params: map[string]any{"symbols": nSym, "ticks_per_symbol_per_sec": tps,
		"target_ticks_per_sec": float64(nSym) * tps, "seconds": d.Seconds(), "workers": 8, "ingress_cap": 10000},
		Metrics: map[string]any{"ticks_sent": sent, "ticks_processed": p.Accepted.Load(),
			"achieved_ticks_per_sec": int(float64(p.Accepted.Load()) / d.Seconds()),
			"drops_backpressure":     p.Ingress.Drops.Load(),
			"p50_ms_median_second":   p50s[len(p50s)/2], "p95_ms_median_second": p95s[len(p95s)/2],
			"p95_ms_worst_second": p95s[len(p95s)-1], "seconds_measured": len(p95s),
			"window_rows": sink.windows.Load(), "alerts": sink.alerts.Load()},
		Env: env()}
}

func latencyStats(s *countSink) ([]float64, []float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var p50, p95 []float64
	for _, m := range s.lat {
		p50 = append(p50, m.P50LatencyMs)
		p95 = append(p95, m.P95LatencyMs)
	}
	if len(p95) == 0 {
		return []float64{0}, []float64{0}
	}
	sort.Float64s(p50)
	sort.Float64s(p95)
	return p50, p95
}

// Herd sends `burst` ticks for nSym symbols in one go (the market-open /
// catch-up herd), then a reconnect with the last 2 s replayed. It reports
// drain time, coalesced drops and how many replayed ticks dedupe caught.
func Herd(ctx context.Context, nSym, burst int) Result {
	list := symbols.Synthetic(nSym, 5)
	reg := symbols.New(list)
	sink := &countSink{}
	cfg := detect.Defaults()
	cfg.SessionGate = false
	p := pipeline.New(pipeline.Options{Detect: cfg, Sink: sink, Normalizer: ingest.NewNormalizer(reg, "bench"),
		Log: slog.New(slog.DiscardHandler)})
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	batches := make(chan ingest.Batch, 1024)
	go p.Run(ctx, batches)

	g := sim.NewGenerator(list, 3)
	per := 2 * time.Second
	now := time.Now().Add(-50 * time.Second)
	var all []ingest.Trade
	for len(all) < burst && now.Before(time.Now()) {
		now = now.Add(per)
		all = append(all, g.Step(now, per)...)
	}
	burst = min(burst, len(all))
	all = all[:burst]
	start := time.Now()
	for i := 0; i < len(all); i += 500 { // 500-trade frames back to back
		j := min(i+500, len(all))
		batches <- batchOf(all[i:j], time.Now())
	}
	waitFor := func(cond func() bool) time.Duration {
		t0 := time.Now()
		for !cond() && time.Since(t0) < 30*time.Second {
			time.Sleep(time.Millisecond)
		}
		return time.Since(t0)
	}
	waitFor(func() bool { return p.Accepted.Load()+p.Ingress.Drops.Load() >= int64(burst) })
	drain := time.Since(start)
	drops := p.Ingress.Drops.Load()

	// Reconnect: vendor replays the last 2 s (here: the last 20% of the burst).
	p.OnReconnect(time.Now())
	time.Sleep(10 * time.Millisecond)
	replay := all[len(all)*4/5:]
	before := sink.dup.Load()
	acc0 := p.Accepted.Load()
	for i := 0; i < len(replay); i += 500 {
		j := min(i+500, len(replay))
		batches <- batchOf(replay[i:j], time.Now())
	}
	waitFor(func() bool {
		return sink.dup.Load()-before+(p.Accepted.Load()-acc0)+(p.Ingress.Drops.Load()-drops) >= int64(len(replay))
	})
	caught, passed := sink.dup.Load()-before, p.Accepted.Load()-acc0

	// Control: a paced 2 s of trades that are all processed (no coalescing),
	// then a reconnect replaying exactly those trades. Every replayed print
	// was seen, so all of them should be flagged.
	time.Sleep(5100 * time.Millisecond) // let the first reconnect window close
	fresh := g.Step(time.Now(), per)
	d0 := p.Ingress.Drops.Load()
	acc1 := p.Accepted.Load()
	for i := 0; i < len(fresh); i += 500 {
		j := min(i+500, len(fresh))
		batches <- batchOf(fresh[i:j], time.Now())
		want := acc1 + int64(j)
		waitFor(func() bool { return p.Accepted.Load()+(p.Ingress.Drops.Load()-d0) >= want })
	}
	pacedDrops := p.Ingress.Drops.Load() - d0
	p.OnReconnect(time.Now())
	time.Sleep(10 * time.Millisecond)
	before2, acc2 := sink.dup.Load(), p.Accepted.Load()
	for i := 0; i < len(fresh); i += 500 {
		j := min(i+500, len(fresh))
		batches <- batchOf(fresh[i:j], time.Now())
		want := int64(j)
		waitFor(func() bool { return sink.dup.Load()-before2+(p.Accepted.Load()-acc2) >= want })
	}
	time.Sleep(1200 * time.Millisecond)
	_, p95s := latencyStats(sink)
	return Result{Scenario: "herd", Params: map[string]any{"symbols": nSym, "burst_ticks": burst, "frame_trades": 500,
		"replayed_ticks": len(replay)},
		Metrics: map[string]any{"drain_ms": drain.Milliseconds(), "burst_ticks_per_sec": int(float64(burst) / drain.Seconds()),
			"drops_backpressure_coalesced": drops, "replay_duplicates_caught": caught,
			"replay_passed_through": passed, "p95_ms_worst_second": p95s[len(p95s)-1],
			"control_replayed": len(fresh), "control_paced_drops": pacedDrops,
			"control_duplicates_caught": sink.dup.Load() - before2,
			"control_passed_through":    p.Accepted.Load() - acc2},
		Env: env()}
}

// Store compares COPY with row-by-row INSERT for clean.ticks_clean rows and
// deletes its rows afterwards (source_adapter = 'bench').
func Store(ctx context.Context, pool *pgxpool.Pool, rows int) (Result, error) {
	mk := func(i int) []any {
		ts := time.Now().Add(-time.Duration(rows-i) * time.Millisecond)
		return []any{uuid.New(), "BENCH", "equity", "SIM", 100 + float64(i%100)/100, 10.0, ts, ts, int64(i),
			[]string{"1"}, "bench", "ok", false}
	}
	cols := []string{"tick_id", "symbol", "asset_class", "venue", "price", "size", "exchange_ts", "ingest_ts",
		"ingest_seq", "conditions", "source_adapter", "ts_quality", "is_duplicate"}
	data := make([][]any, rows)
	for i := range data {
		data[i] = mk(i)
	}
	defer pool.Exec(context.Background(), `DELETE FROM clean.ticks_clean WHERE source_adapter='bench'`)

	t0 := time.Now()
	for i := 0; i < rows; i += 5000 {
		j := min(i+5000, rows)
		if _, err := pool.CopyFrom(ctx, pgx.Identifier{"clean", "ticks_clean"}, cols, pgx.CopyFromRows(data[i:j])); err != nil {
			return Result{}, fmt.Errorf("copy: %w", err)
		}
	}
	copyEl := time.Since(t0)

	nIns := min(rows, 5000)
	t0 = time.Now()
	for _, r := range data[:nIns] {
		if _, err := pool.Exec(ctx, `INSERT INTO clean.ticks_clean (tick_id,symbol,asset_class,venue,price,size,
			exchange_ts,ingest_ts,ingest_seq,conditions,source_adapter,ts_quality,is_duplicate)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`, r...); err != nil {
			return Result{}, fmt.Errorf("insert: %w", err)
		}
	}
	insEl := time.Since(t0)
	copyRate := float64(rows) / copyEl.Seconds()
	insRate := float64(nIns) / insEl.Seconds()
	return Result{Scenario: "store", Params: map[string]any{"copy_rows": rows, "copy_batch": 5000, "insert_rows": nIns},
		Metrics: map[string]any{"copy_rows_per_sec": int(copyRate), "insert_rows_per_sec": int(insRate),
			"copy_speedup":          fmt.Sprintf("%.1fx", copyRate/insRate),
			"copy_ms_per_5000_rows": float64(copyEl.Milliseconds()) / (float64(rows) / 5000)},
		Env: env()}, nil
}
