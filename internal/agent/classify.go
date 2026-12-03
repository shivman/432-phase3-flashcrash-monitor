// Package agent is the Phase 3 side layer that runs AFTER an alert fires.
// It does not replace Go rule detection and does not claim to predict
// Black Swan events (Ali guidance, Nov 2026: interviews/reviews are enough
// for the project; detection remains the graded path).
package agent

import (
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	"flashcrash/internal/model"
)

const (
	LabelDetectedCrash     = "detected_crash"
	LabelTailEvent         = "tail_event"
	LabelDemoSimulated     = "demo_simulated"
	LabelNeedsNewsContext  = "needs_news_context"
	LabelSuspectFakeRisk   = "suspect_fake_risk"

	FakeNone   = "none"
	FakeReview = "review"
	FakeHigh   = "high"
)

// Note is one row written to serving.agent_notes.
type Note struct {
	NoteID        string    `json:"note_id"`
	AlertID       string    `json:"alert_id"`
	CreatedAt     time.Time `json:"created_at"`
	Symbol        string    `json:"symbol"`
	AssetClass    string    `json:"asset_class"`
	Label         string    `json:"label"`
	FakeRisk      string    `json:"fake_risk"`
	Reason        string    `json:"reason"`
	RuleID        string    `json:"rule_id"`
	Severity      string    `json:"severity"`
	MetricValue   float64   `json:"metric_value"`
	SourceAdapter string    `json:"source_adapter"`
	BlackSwanNote string    `json:"black_swan_note"`
}

// BlackSwanAwareness is the fixed project stance from Ali's Canvas reply
// (22 Nov 2026): awareness via Taleb interviews/reviews; not prediction.
const BlackSwanAwareness = "Black Swan awareness (Taleb): we detect extreme price moves from exchange ticks; we do not predict Black Swans. Agents may enrich context later; they must not invent ticks or trade automatically."

// Classify turns an alert into an agent note. Pure function; safe for tests.
func Classify(a model.Alert) Note {
	n := Note{
		NoteID:        uuid.NewString(),
		AlertID:       a.AlertID,
		CreatedAt:     time.Now().UTC(),
		Symbol:        a.Symbol,
		AssetClass:    string(a.AssetClass),
		Label:         LabelDetectedCrash,
		FakeRisk:      FakeNone,
		RuleID:        a.RuleID,
		Severity:      string(a.Severity),
		MetricValue:   a.MetricValue,
		SourceAdapter: a.SourceAdapter,
		BlackSwanNote: BlackSwanAwareness,
	}

	src := strings.ToLower(a.SourceAdapter)
	switch {
	case strings.Contains(src, "sim"):
		n.Label = LabelDemoSimulated
		n.FakeRisk = FakeNone
		n.Reason = "Alert came from the simulator (intentional demo crash). Not a live-market Black Swan; good for Phase 3 grading demos."
	case a.RuleID == "zscore" && a.MetricValue <= -6:
		n.Label = LabelTailEvent
		n.FakeRisk = FakeReview
		n.Reason = fmt.Sprintf("Extreme z-score (%.2f). Tail-like move: treat as Black Swan-style awareness, verify ticks and venue quality before acting.", a.MetricValue)
	case a.RuleID == "pct_drop" && a.MetricValue >= 5:
		n.Label = LabelTailEvent
		n.FakeRisk = FakeReview
		n.Reason = fmt.Sprintf("Very large pct_drop (%.2f%%). Tail-like move on the detector path; review multi-symbol context and news before any action.", a.MetricValue)
	case a.AssetClass == model.Equity && a.Severity == model.Critical && a.RuleID == "pct_drop":
		n.Label = LabelNeedsNewsContext
		n.FakeRisk = FakeReview
		n.Reason = "Equity critical drop detected from ticks only. Future agent work: attach news/scenario context. Still reporting/detecting, not predicting."
	default:
		n.Reason = "Rule engine alert on live or replay ticks. Agent layer records context; Go rules remain the source of truth."
	}

	// Soft fake-risk flag for single-name critical without z confirmation detail.
	if n.Label == LabelNeedsNewsContext && a.SourceAdapter != "" && !strings.Contains(src, "sim") {
		n.FakeRisk = FakeReview
		n.Reason += " Guardrail: flag for human review; do not auto-trade. Helps address fake/manipulated crash risk Ali raised."
	}
	return n
}
