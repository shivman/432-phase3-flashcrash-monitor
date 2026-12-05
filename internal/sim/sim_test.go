package sim

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"flashcrash/internal/detect"
	"flashcrash/internal/ingest"
	"flashcrash/internal/model"
	"flashcrash/internal/symbols"
)

func TestCrashShape(t *testing.T) {
	g := NewGenerator(symbols.Equities, 42)
	start := time.Date(2026, 11, 2, 16, 0, 0, 0, time.UTC)
	now := start
	step := 100 * time.Millisecond
	for i := 0; i < 600; i++ { // 60 s steady
		now = now.Add(step)
		g.Step(now, step)
	}
	before := g.Price("NVDA")
	if before < 170 || before > 210 {
		t.Fatalf("NVDA wandered to %.2f in 60 s", before)
	}
	g.TriggerCrash(Crash{Symbol: "NVDA", Pct: 3.5, Over: 8 * time.Second}, now)
	var vol float64
	for i := 0; i < 80; i++ {
		now = now.Add(step)
		for _, tr := range g.Step(now, step) {
			if tr.S == "NVDA" {
				vol += tr.V
			}
		}
	}
	fall := (before - g.Price("NVDA")) / before * 100
	if fall < 3.2 || fall > 3.8 {
		t.Fatalf("crash fell %.2f%%, want ~3.5%%", fall)
	}
	if vol < 8*10*70*2 { // elevated vs ~70 shares x 10/s
		t.Fatalf("crash volume %.0f not elevated", vol)
	}
}

// TestDemoCrashTriggersAlerts runs the scripted scenario through the real
// detector: the demonstration must produce a critical pct_drop on NVDA.
func TestDemoCrashTriggersAlerts(t *testing.T) {
	reg := symbols.ForMarkets("equity")
	g := NewGenerator(reg.All(), 7)
	n := ingest.NewNormalizer(reg, "simulator")
	cfg := detect.Defaults()
	cfg.SessionGate = false
	var alerts []model.Alert
	d := detect.New(cfg, nil, sinkFunc(func(a model.Alert) { alerts = append(alerts, a) }))

	now := time.Now().Add(-2 * time.Minute)
	step := 100 * time.Millisecond
	run := func(frames int) {
		for i := 0; i < frames; i++ {
			now = now.Add(step)
			for _, tr := range g.Step(now, step) {
				tk, rej := n.Normalize(tr, now)
				if rej == "" {
					d.Process(&tk)
				}
			}
		}
	}
	run(600)
	for _, a := range alerts {
		if a.Symbol == "NVDA" && a.RuleID == detect.RulePctDrop {
			t.Fatalf("NVDA alerted before the crash: %+v", a)
		}
	}
	g.TriggerCrash(Crash{Symbol: "NVDA", Pct: 3.5, Over: 8 * time.Second}, now)
	run(100)
	got := map[string]bool{}
	for _, a := range alerts {
		if a.Symbol == "NVDA" {
			got[a.RuleID+"/"+string(a.Severity)] = true
		}
	}
	for _, want := range []string{"pct_drop/warn", "pct_drop/critical"} {
		if !got[want] {
			t.Errorf("missing %s; got %v", want, got)
		}
	}
	if !got["zscore/warn"] && !got["zscore/critical"] {
		t.Errorf("zscore did not confirm the crash; got %v", got)
	}
}

type sinkFunc func(model.Alert)

func (f sinkFunc) Alert(a model.Alert)   { f(a) }
func (sinkFunc) Window(model.WindowStat) {}

func TestServerSpeaksFinnhub(t *testing.T) {
	g := NewGenerator(symbols.ForMarkets("equity,fx").All(), 1)
	s := NewServer(g, ServerConfig{Frame: 20 * time.Millisecond, CrashSymbol: "NVDA", CrashPct: 3.5, CrashOver: 8 * time.Second})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go s.Run(ctx)
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()

	cl := ingest.NewClient(ingest.ClientConfig{URL: "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws",
		Symbols: []string{"NVDA", "OANDA:EUR_USD"}})
	out := make(chan ingest.Batch, 64)
	go cl.Run(ctx, out)
	seen := map[string]bool{}
	for len(seen) < 2 {
		select {
		case b := <-out:
			for _, tr := range b.Trades {
				seen[tr.S] = true
				if tr.S == "OANDA:EUR_USD" && tr.V != 0 {
					t.Fatalf("FX prints must have size 0: %+v", tr)
				}
				if tr.S != "NVDA" && tr.S != "OANDA:EUR_USD" {
					t.Fatalf("unsubscribed symbol %s", tr.S)
				}
			}
		case <-ctx.Done():
			t.Fatalf("only saw %v", seen)
		}
	}
	resp, err := http.Post(srv.URL+"/crash?symbol=NVDA", "", nil)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("crash endpoint: %v %v", err, resp.Status)
	}
	resp, _ = http.Post(srv.URL+"/disconnect", "", nil)
	if resp.StatusCode != 200 {
		t.Fatal("disconnect endpoint")
	}
}
