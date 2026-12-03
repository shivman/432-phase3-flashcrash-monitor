package pipeline

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"flashcrash/internal/detect"
	"flashcrash/internal/ingest"
	"flashcrash/internal/model"
	"flashcrash/internal/sim"
	"flashcrash/internal/symbols"
)

// memSink records alerts for assertions without Redis or TimescaleDB.
type memSink struct {
	mu     sync.Mutex
	alerts []model.Alert
	clean  int
}

func (s *memSink) Raw(model.RawRow)            {}
func (s *memSink) Window(model.WindowStat)     {}
func (s *memSink) Latency(model.LatencyMetric) {}
func (s *memSink) Clean(*model.Tick) {
	s.mu.Lock()
	s.clean++
	s.mu.Unlock()
}
func (s *memSink) Alert(a model.Alert) {
	s.mu.Lock()
	s.alerts = append(s.alerts, a)
	s.mu.Unlock()
}
func (s *memSink) snapshot() []model.Alert {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]model.Alert, len(s.alerts))
	copy(out, s.alerts)
	return out
}

// TestDemoCrashEndToEnd feeds the Week 10 NVDA script through the real
// pipeline (ingress → 8 workers → dedupe → detector → sink) with no Redis
// and no database. Graders can re-run this offline: go test ./internal/pipeline.
func TestDemoCrashEndToEnd(t *testing.T) {
	reg := symbols.ForMarkets("equity")
	sink := &memSink{}
	cfg := detect.Defaults()
	cfg.SessionGate = false
	p := New(Options{
		Detect:     cfg,
		Sink:       sink,
		Normalizer: ingest.NewNormalizer(reg, "simulator"),
		Log:        slog.New(slog.DiscardHandler),
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go p.RunCore(ctx)

	g := sim.NewGenerator(reg.All(), 11)
	norm := ingest.NewNormalizer(reg, "simulator")
	now := time.Date(2026, 11, 3, 16, 0, 0, 0, time.UTC)
	step := 100 * time.Millisecond

	feed := func(frames int) {
		for i := 0; i < frames; i++ {
			now = now.Add(step)
			for _, tr := range g.Step(now, step) {
				tk, rej := norm.Normalize(tr, now)
				if rej != "" {
					continue
				}
				// Keep exchange/rule clock on the simulated timeline, but stamp
				// ingest as wall-clock now so ingest→alert latency is real.
				tick := tk
				tick.IngestTS = time.Now()
				p.Ingress.Offer(&tick)
			}
		}
	}

	feed(600) // 60 s warm-up
	if got := sink.snapshot(); len(got) != 0 {
		t.Fatalf("alerts before crash: %+v", got)
	}

	g.TriggerCrash(sim.Crash{Symbol: "NVDA", Pct: 3.5, Over: 8 * time.Second}, now)
	feed(100) // 10 s through the drop

	deadline := time.Now().Add(2 * time.Second)
	var alerts []model.Alert
	for time.Now().Before(deadline) {
		alerts = sink.snapshot()
		if hasCriticalPctDrop(alerts, "NVDA") {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()

	if !hasCriticalPctDrop(alerts, "NVDA") {
		t.Fatalf("expected critical pct_drop on NVDA; got %d alerts: %+v", len(alerts), alerts)
	}
	var latOK bool
	for _, a := range alerts {
		if a.Symbol == "NVDA" && a.LatencyMsIngestToAlert > 0 && a.LatencyMsIngestToAlert < 250 {
			latOK = true
		}
	}
	if !latOK {
		t.Fatalf("expected at least one NVDA alert under 250 ms ingest→alert; got %+v", alerts)
	}
}

func hasCriticalPctDrop(alerts []model.Alert, sym string) bool {
	for _, a := range alerts {
		if a.Symbol == sym && a.RuleID == detect.RulePctDrop && a.Severity == model.Critical {
			return true
		}
	}
	return false
}

func TestShardStable(t *testing.T) {
	for _, sym := range []string{"NVDA", "AAPL", "EURUSD", "BTCUSDT"} {
		a := Shard(sym, 8)
		b := Shard(sym, 8)
		if a != b || a < 0 || a >= 8 {
			t.Fatalf("Shard(%q) unstable or out of range: %d / %d", sym, a, b)
		}
	}
}

func TestPercentiles(t *testing.T) {
	p50, p95 := Percentiles([]float64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10})
	if p50 != 5 || p95 != 10 {
		t.Fatalf("p50=%v p95=%v", p50, p95)
	}
	p50, p95 = Percentiles(nil)
	if p50 != 0 || p95 != 0 {
		t.Fatalf("empty: p50=%v p95=%v", p50, p95)
	}
}

func TestGracefulShutdownDrains(t *testing.T) {
	reg := symbols.ForMarkets("equity")
	sink := &memSink{}
	cfg := detect.Defaults()
	cfg.SessionGate = false
	p := New(Options{
		Detect:     cfg,
		Workers:    2,
		ChannelCap: 64,
		Sink:       sink,
		Normalizer: ingest.NewNormalizer(reg, "simulator"),
		Log:        slog.New(slog.DiscardHandler),
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { p.RunCore(ctx); close(done) }()

	now := time.Now()
	for i := 0; i < 20; i++ {
		p.Ingress.Offer(&model.Tick{
			Symbol: "AAPL", AssetClass: model.Equity, Venue: "XNAS",
			Price: 100, Size: 10, ExchangeTS: now, IngestTS: now, IngestSeq: int64(i + 1),
			SourceAdapter: "test",
		})
	}
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("pipeline did not shut down after cancel")
	}
	if p.Accepted.Load() == 0 {
		t.Fatalf("expected drained ticks to be processed, accepted=%d", p.Accepted.Load())
	}
}
