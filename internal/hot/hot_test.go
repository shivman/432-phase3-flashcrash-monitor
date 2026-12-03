package hot

import (
	"log/slog"
	"testing"
	"time"

	"flashcrash/internal/model"
)

func TestPriceKeepsLatestPerSymbol(t *testing.T) {
	h := New(nil, slog.Default())
	h.Price(&model.Tick{Symbol: "NVDA", Price: 100, IngestTS: time.Unix(1, 0)})
	h.Price(&model.Tick{Symbol: "NVDA", Price: 101, IngestTS: time.Unix(2, 0)})
	h.mu.Lock()
	got := h.prices["NVDA"]
	h.mu.Unlock()
	if got.Price != 101 {
		t.Fatalf("want latest price 101, got %v", got.Price)
	}
}

func TestPublishDropsWhenBufferFull(t *testing.T) {
	h := New(nil, slog.Default())
	// Fill the buffered channel.
	for i := 0; i < cap(h.alerts); i++ {
		h.Publish(model.Alert{Symbol: "AAPL", RuleID: "pct_drop"})
	}
	before := h.Dropped.Load()
	h.Publish(model.Alert{Symbol: "MSFT", RuleID: "pct_drop"})
	if h.Dropped.Load() != before+1 {
		t.Fatalf("expected one drop when alert channel is full")
	}
}

func TestWindowOverwrite(t *testing.T) {
	h := New(nil, slog.Default())
	h.Window(model.WindowStat{Symbol: "TSLA", PctChange: -0.01})
	h.Window(model.WindowStat{Symbol: "TSLA", PctChange: -0.03})
	h.mu.Lock()
	got := h.windows["TSLA"]
	h.mu.Unlock()
	if got.PctChange != -0.03 {
		t.Fatalf("want -0.03, got %v", got.PctChange)
	}
}
