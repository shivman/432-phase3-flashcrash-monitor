package detect

import (
	"math"
	"math/rand"
	"testing"
	"time"

	"flashcrash/internal/model"
)

type sink struct {
	alerts  []model.Alert
	windows []model.WindowStat
}

func (s *sink) Alert(a model.Alert)       { s.alerts = append(s.alerts, a) }
func (s *sink) Window(w model.WindowStat) { s.windows = append(s.windows, w) }

func (s *sink) count(rule string, sev model.Severity) int {
	n := 0
	for _, a := range s.alerts {
		if a.RuleID == rule && (sev == "" || a.Severity == sev) {
			n++
		}
	}
	return n
}

// Monday 2 Nov 2026 11:00 ET: inside the regular session.
var t0 = time.Date(2026, 11, 2, 16, 0, 0, 0, time.UTC)

type feeder struct {
	d     *Detector
	sym   string
	class model.AssetClass
	venue string
	ts    time.Time
	seq   int64
	rng   *rand.Rand
	noise float64
}

func newFeeder(cfg Config, b Baseline, s *sink) *feeder {
	return &feeder{d: New(cfg, b, s), sym: "NVDA", class: model.Equity, venue: "XNAS", ts: t0, rng: rand.New(rand.NewSource(7)), noise: 1e-4}
}

func (f *feeder) tick(price, size float64) {
	f.seq++
	f.d.Process(&model.Tick{Symbol: f.sym, AssetClass: f.class, Venue: f.venue, Price: price, Size: size,
		ExchangeTS: f.ts, IngestTS: f.ts, IngestSeq: f.seq, SourceAdapter: "test"})
}

// steady emits perSec ticks per second for secs seconds around price with
// ~1 bp noise.
func (f *feeder) steady(price float64, secs, perSec int, size float64) {
	step := time.Second / time.Duration(perSec)
	for i := 0; i < secs*perSec; i++ {
		f.tick(price*(1+f.rng.NormFloat64()*f.noise), size)
		f.ts = f.ts.Add(step)
	}
}

// ramp moves linearly from p0 to p1 over secs seconds.
func (f *feeder) ramp(p0, p1 float64, secs, perSec int, size float64) {
	n := secs * perSec
	step := time.Second / time.Duration(perSec)
	for i := 1; i <= n; i++ {
		f.tick(p0+(p1-p0)*float64(i)/float64(n), size)
		f.ts = f.ts.Add(step)
	}
}

func TestPctDropThresholdsCrypto(t *testing.T) {
	// FX/crypto ladder: 2% warn / 3% critical.
	for _, tc := range []struct {
		drop     float64
		warn     int
		critical int
	}{
		{1.9, 0, 0},
		{2.2, 1, 0},
		{3.5, 1, 1}, // warn first, then escalation to critical inside 15 s
	} {
		s := &sink{}
		f := newFeeder(Defaults(), nil, s)
		f.sym, f.class, f.venue = "BTCUSDT", model.Crypto, "BINANCE"
		f.steady(100, 60, 10, 100)
		f.ramp(100, 100*(1-tc.drop/100), 8, 10, 100)
		if got := s.count(RulePctDrop, model.Warn); got != tc.warn {
			t.Errorf("drop %.1f%%: warn alerts = %d, want %d", tc.drop, got, tc.warn)
		}
		if got := s.count(RulePctDrop, model.Critical); got != tc.critical {
			t.Errorf("drop %.1f%%: critical alerts = %d, want %d", tc.drop, got, tc.critical)
		}
	}
}

func TestPctDropThresholdsEquity(t *testing.T) {
	// Equities: 0.5% warn / 1.0% critical (Phase 2 EDA calibration).
	for _, tc := range []struct {
		drop     float64
		warn     int
		critical int
	}{
		{0.4, 0, 0},
		{0.7, 1, 0},
		{1.5, 1, 1},
	} {
		s := &sink{}
		f := newFeeder(Defaults(), nil, s)
		f.steady(100, 60, 10, 100)
		f.ramp(100, 100*(1-tc.drop/100), 8, 10, 100)
		if got := s.count(RulePctDrop, model.Warn); got != tc.warn {
			t.Errorf("equity drop %.1f%%: warn = %d, want %d (%+v)", tc.drop, got, tc.warn, s.alerts)
		}
		if got := s.count(RulePctDrop, model.Critical); got != tc.critical {
			t.Errorf("equity drop %.1f%%: critical = %d, want %d (%+v)", tc.drop, got, tc.critical, s.alerts)
		}
	}
}

func TestPctDropThresholdsFX(t *testing.T) {
	// FX uses the same 2% / 3% ladder as crypto.
	for _, tc := range []struct {
		drop     float64
		warn     int
		critical int
	}{
		{1.9, 0, 0},
		{2.2, 1, 0},
		{3.5, 1, 1},
	} {
		s := &sink{}
		f := newFeeder(Defaults(), nil, s)
		f.sym, f.class, f.venue = "EURUSD", model.FX, "OANDA"
		f.steady(1.10, 60, 10, 0)
		f.ramp(1.10, 1.10*(1-tc.drop/100), 8, 10, 0)
		if got := s.count(RulePctDrop, model.Warn); got != tc.warn {
			t.Errorf("FX drop %.1f%%: warn = %d, want %d (%+v)", tc.drop, got, tc.warn, s.alerts)
		}
		if got := s.count(RulePctDrop, model.Critical); got != tc.critical {
			t.Errorf("FX drop %.1f%%: critical = %d, want %d (%+v)", tc.drop, got, tc.critical, s.alerts)
		}
	}
}

func TestDensityGate(t *testing.T) {
	s := &sink{}
	f := newFeeder(Defaults(), nil, s)
	// Four prints in 30 s: a 5 % gap on a thin book must not alert.
	for _, p := range []float64{100, 100, 100, 95} {
		f.tick(p, 10)
		f.ts = f.ts.Add(5 * time.Second)
	}
	if len(s.alerts) != 0 {
		t.Fatalf("thin window alerted: %+v", s.alerts)
	}
	if f.d.C.Gated == 0 {
		t.Fatal("expected the density gate to count")
	}
}

func TestSilenceEscalationWarnToCritical(t *testing.T) {
	// Inside the 15 s silence window a warn may escalate to critical.
	s := &sink{}
	f := newFeeder(Defaults(), nil, s)
	f.steady(100, 40, 10, 100)
	f.ramp(100, 99.3, 3, 10, 100) // ~0.7%: equity warn only
	if s.count(RulePctDrop, model.Warn) != 1 || s.count(RulePctDrop, model.Critical) != 0 {
		t.Fatalf("expected warn only after 0.7%%: %+v", s.alerts)
	}
	f.ramp(99.3, 98.5, 3, 10, 100) // deepen to ~1.5%: critical inside 15 s
	if s.count(RulePctDrop, model.Critical) != 1 {
		t.Fatalf("expected warn->critical escalation inside silence: %+v", s.alerts)
	}
}

func TestSuppressionWindow(t *testing.T) {
	s := &sink{}
	f := newFeeder(Defaults(), nil, s)
	f.sym, f.class, f.venue = "BTCUSDT", model.Crypto, "BINANCE"
	f.steady(100, 40, 10, 100)
	f.ramp(100, 97.6, 3, 10, 100) // warn at 2.4% on crypto ladder
	f.steady(97.6, 5, 10, 100)    // still 2.4 % down: suppressed
	if n := s.count(RulePctDrop, ""); n != 1 {
		t.Fatalf("inside 15 s: %d pct_drop alerts, want 1", n)
	}
	f.steady(97.6, 12, 10, 100) // the 30 s high still includes 100 -> re-arms after 15 s
	if n := s.count(RulePctDrop, ""); n != 2 {
		t.Fatalf("after 15 s: %d pct_drop alerts, want 2", n)
	}
}

func TestSessionGate(t *testing.T) {
	s := &sink{}
	f := newFeeder(Defaults(), nil, s)
	f.ts = time.Date(2026, 11, 2, 23, 0, 0, 0, time.UTC) // 18:00 ET, closed
	f.steady(100, 40, 10, 100)
	f.ramp(100, 95, 5, 10, 100)
	if len(s.alerts) != 0 {
		t.Fatalf("equity alerted after the close: %d", len(s.alerts))
	}
	if f.d.C.OutOfSession == 0 {
		t.Fatal("out-of-session ticks not counted")
	}

	// Crypto has no session.
	s2 := &sink{}
	g := newFeeder(Defaults(), nil, s2)
	g.sym, g.class, g.venue = "BTCUSDT", model.Crypto, "BINANCE"
	g.ts = f.ts
	g.steady(70000, 40, 10, 0.1)
	g.ramp(70000, 67500, 5, 10, 0.1)
	if s2.count(RulePctDrop, model.Critical) != 1 {
		t.Fatalf("crypto crash at night should alert: %+v", s2.alerts)
	}
}

func TestZScoreSingleSpikeIgnored(t *testing.T) {
	// v1 fired on any single |z|>=3 second; v2 needs confirmation or
	// persistence. One 0.15 % jump that immediately reverts must not fire.
	s := &sink{}
	f := newFeeder(Defaults(), nil, s)
	f.steady(100, 70, 10, 100)
	f.steady(99.85, 1, 10, 100)
	f.steady(100, 10, 10, 100)
	if n := s.count(RuleZScore, ""); n != 0 {
		t.Fatalf("single-second spike fired %d zscore alerts", n)
	}
	if n := s.count(RulePctDrop, ""); n != 0 {
		t.Fatalf("0.15%% move fired pct_drop")
	}
}

func TestZScorePersistence(t *testing.T) {
	// An accelerating bleed of 2, 5, 12 and 30 bp per second (0.49 % in
	// total, just under the equity 0.5% pct_drop warn) on a quiet tape
	// keeps |z| >= 4 for more than three consecutive seconds.
	s := &sink{}
	f := newFeeder(Defaults(), nil, s)
	f.noise = 1e-5
	f.steady(100, 70, 10, 100)
	p := 100.0
	for _, bp := range []float64{2, 5, 12, 30} {
		p *= 1 - bp/1e4
		f.steady(p, 1, 10, 100)
	}
	f.steady(p, 2, 10, 100)
	if s.count(RulePctDrop, "") != 0 {
		t.Fatal("pct_drop should not fire on 0.5 %")
	}
	if s.count(RuleZScore, model.Critical) != 1 {
		t.Fatalf("persistent |z|>=4 should give one critical zscore alert, got %+v", s.alerts)
	}
}

func TestZScoreConfirmsDrop(t *testing.T) {
	s := &sink{}
	f := newFeeder(Defaults(), nil, s)
	f.sym, f.class, f.venue = "BTCUSDT", model.Crypto, "BINANCE"
	f.steady(100, 70, 10, 100)
	f.ramp(100, 97.5, 2, 10, 100) // fast 2.5 % drop: one or two big returns
	f.steady(97.5, 2, 10, 100)
	if s.count(RulePctDrop, model.Warn) != 1 {
		t.Fatalf("expected pct_drop warn: %+v", s.alerts)
	}
	if s.count(RuleZScore, "") == 0 {
		t.Fatalf("zscore should confirm the active drop: %+v", s.alerts)
	}
}

func TestVolumeSpikeV2(t *testing.T) {
	cfg := Defaults()
	run := func(base Baseline, start time.Time, spike float64) *sink {
		s := &sink{}
		f := newFeeder(cfg, base, s)
		f.ts = start
		f.steady(100, 330, 2, 100) // 11 windows of 6,000 shares
		f.steady(100, 10, 10, spike)
		return s
	}
	// 11:00 ET, minute 90 of the session.
	base := StaticBaseline{"NVDA": {}}
	for m := 0; m < 390; m++ {
		base["NVDA"][m] = 6000
	}

	// 4x the prior windows but only 1.67x the same-minute baseline: quiet.
	low := StaticBaseline{"NVDA": {}}
	for m := 0; m < 390; m++ {
		low["NVDA"][m] = 15000
	}
	if n := run(low, t0, 260).count(RuleVolumeSpike, ""); n != 0 {
		t.Errorf("below same-minute baseline: %d alerts", n)
	}
	// Both conditions met: one info alert.
	s := run(base, t0, 260)
	if n := s.count(RuleVolumeSpike, model.Info); n != 1 {
		t.Errorf("v2 spike: %d info alerts, want 1", n)
	}
	// First ten minutes after the open are suppressed (09:31 ET start).
	open := time.Date(2026, 11, 2, 14, 31, 0, 0, time.UTC)
	if n := run(base, open, 260).count(RuleVolumeSpike, ""); n != 0 {
		t.Errorf("cold start: %d alerts", n)
	}
	// Size-0 prints never count.
	if n := run(base, t0, 0).count(RuleVolumeSpike, ""); n != 0 {
		t.Errorf("size 0: %d alerts", n)
	}
}

func TestVolumeSpikeCryptoV1(t *testing.T) {
	s := &sink{}
	f := newFeeder(Defaults(), StaticBaseline{}, s)
	f.sym, f.class, f.venue = "BTCUSDT", model.Crypto, "BINANCE"
	f.steady(70000, 330, 2, 0.1)
	f.steady(70000, 10, 10, 0.5)
	if s.count(RuleVolumeSpike, model.Info) != 1 {
		t.Fatalf("crypto keeps the v1 rule: %+v", s.alerts)
	}
}

func TestWindowRows(t *testing.T) {
	s := &sink{}
	f := newFeeder(Defaults(), nil, s)
	f.steady(100, 5, 10, 10)
	if len(s.windows) != 4 { // the 5th second is still open
		t.Fatalf("window rows = %d, want 4", len(s.windows))
	}
	w := s.windows[0]
	if w.TradeCount != 10 || w.VolumeSum != 100 || w.WindowSeconds != 1 {
		t.Fatalf("bad window row: %+v", w)
	}
	if math.Abs(w.PctChange) > 0.1 {
		t.Fatalf("pct_change %v", w.PctChange)
	}
}

func TestAlertLatencyFields(t *testing.T) {
	s := &sink{}
	f := newFeeder(Defaults(), nil, s)
	f.d.SetClock(func() time.Time { return f.ts.Add(42 * time.Millisecond) })
	f.steady(100, 40, 10, 100)
	f.ramp(100, 96, 4, 10, 100)
	if len(s.alerts) == 0 {
		t.Fatal("no alerts")
	}
	a := s.alerts[0]
	if a.LatencyMsIngestToAlert != 42 || a.AlertID == "" || a.Venue != "XNAS" {
		t.Fatalf("alert fields: %+v", a)
	}
}

func BenchmarkDetector(b *testing.B) {
	d := New(Defaults(), nil, &discard{})
	rng := rand.New(rand.NewSource(1))
	syms := []string{"AAPL", "MSFT", "NVDA", "TSLA", "AMD", "META", "JPM", "XOM"}
	ts := t0
	t := &model.Tick{AssetClass: model.Equity, Venue: "XNAS", Size: 100}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		ts = ts.Add(time.Millisecond)
		t.Symbol = syms[i%len(syms)]
		t.Price = 100 * (1 + rng.NormFloat64()*1e-4)
		t.ExchangeTS, t.IngestTS = ts, ts
		d.Process(t)
	}
}

type discard struct{}

func (discard) Alert(model.Alert)       {}
func (discard) Window(model.WindowStat) {}
