package agent

import (
	"strings"
	"testing"
	"time"

	"flashcrash/internal/model"
)

func TestClassifySimulator(t *testing.T) {
	n := Classify(model.Alert{
		AlertID: "a1", Symbol: "NVDA", AssetClass: model.Equity,
		RuleID: "pct_drop", Severity: model.Critical, MetricValue: 3.5,
		SourceAdapter: "simulator", AlertTS: time.Now(),
	})
	if n.Label != LabelDemoSimulated {
		t.Fatalf("label=%s", n.Label)
	}
	if n.FakeRisk != FakeNone {
		t.Fatalf("fake_risk=%s", n.FakeRisk)
	}
	if !strings.Contains(n.BlackSwanNote, "Taleb") {
		t.Fatalf("missing Black Swan note: %s", n.BlackSwanNote)
	}
}

func TestClassifyTailZ(t *testing.T) {
	n := Classify(model.Alert{
		AlertID: "a2", Symbol: "BTCUSDT", AssetClass: model.Crypto,
		RuleID: "zscore", Severity: model.Critical, MetricValue: -7.2,
		SourceAdapter: "binance",
	})
	if n.Label != LabelTailEvent {
		t.Fatalf("label=%s", n.Label)
	}
}

func TestClassifyEquityNeedsNews(t *testing.T) {
	n := Classify(model.Alert{
		AlertID: "a3", Symbol: "AAPL", AssetClass: model.Equity,
		RuleID: "pct_drop", Severity: model.Critical, MetricValue: 1.2,
		SourceAdapter: "finnhub",
	})
	if n.Label != LabelNeedsNewsContext {
		t.Fatalf("label=%s", n.Label)
	}
	if n.FakeRisk != FakeReview {
		t.Fatalf("fake_risk=%s", n.FakeRisk)
	}
}
