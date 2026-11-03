// Package model holds the types that flow through the pipeline. The Tick
// struct is the common tick from the Phase 2 design: every adapter (Finnhub US,
// FX, crypto, simulator) normalises into it, so adding a market means a new
// adapter, not a new pipeline.
package model

import (
	"encoding/json"
	"time"
)

type AssetClass string

const (
	Equity AssetClass = "equity"
	FX     AssetClass = "fx"
	Crypto AssetClass = "crypto"
)

type Severity string

const (
	Info     Severity = "info"
	Warn     Severity = "warn"
	Critical Severity = "critical"
)

// Rank orders severities so a critical alert can escalate past a warn that
// is still inside its suppression window.
func (s Severity) Rank() int {
	switch s {
	case Critical:
		return 3
	case Warn:
		return 2
	case Info:
		return 1
	}
	return 0
}

type TSQuality string

const (
	TSOK       TSQuality = "ok"
	TSDegraded TSQuality = "degraded"
)

// Tick is one trade print after normalisation.
type Tick struct {
	Symbol        string          `json:"symbol"`
	VendorSymbol  string          `json:"vendor_symbol"`
	AssetClass    AssetClass      `json:"asset_class"`
	Venue         string          `json:"venue"`
	Price         float64         `json:"price"`
	Size          float64         `json:"size"`
	ExchangeTS    time.Time       `json:"exchange_ts"`
	IngestTS      time.Time       `json:"ingest_ts"`
	IngestSeq     int64           `json:"ingest_seq"`
	Conditions    []string        `json:"conditions,omitempty"`
	SourceAdapter string          `json:"source_adapter"`
	TSQuality     TSQuality       `json:"ts_quality"`
	IsDuplicate   bool            `json:"is_duplicate"`
	Raw           json.RawMessage `json:"-"` // original vendor element, for raw.ticks_raw
}

// Alert mirrors serving.alerts.
type Alert struct {
	AlertID                string     `json:"alert_id"`
	AlertTS                time.Time  `json:"alert_ts"`
	Symbol                 string     `json:"symbol"`
	AssetClass             AssetClass `json:"asset_class"`
	Venue                  string     `json:"venue"`
	RuleID                 string     `json:"rule_id"`
	Severity               Severity   `json:"severity"`
	TriggerPrice           float64    `json:"trigger_price"`
	MetricValue            float64    `json:"metric_value"`
	Threshold              float64    `json:"threshold"`
	ExchangeTS             time.Time  `json:"exchange_ts"`
	IngestTS               time.Time  `json:"ingest_ts"`
	LatencyMsEventToAlert  float64    `json:"latency_ms_event_to_alert"`
	LatencyMsIngestToAlert float64    `json:"latency_ms_ingest_to_alert"`
	SourceAdapter          string     `json:"source_adapter"`
	Detail                 string     `json:"detail,omitempty"`
}

// WindowStat mirrors clean.symbol_window_stats; one row per symbol per
// closed 1-second bucket, describing the trailing rule window.
type WindowStat struct {
	Symbol        string    `json:"symbol"`
	WindowEndTS   time.Time `json:"window_end_ts"`
	WindowSeconds int       `json:"window_seconds"`
	LastPrice     float64   `json:"last_price"`
	PctChange     float64   `json:"pct_change"`
	ReturnZScore  float64   `json:"return_zscore"`
	TradeCount    int       `json:"trade_count"`
	VolumeSum     float64   `json:"volume_sum"`
}

// LatencyMetric mirrors serving.latency_metrics (1-second roll-up).
type LatencyMetric struct {
	MetricTS          time.Time `json:"metric_ts"`
	Symbol            string    `json:"symbol"`
	AssetClass        string    `json:"asset_class"`
	P50LatencyMs      float64   `json:"p50_latency_ms"`
	P95LatencyMs      float64   `json:"p95_latency_ms"`
	TicksPerSec       float64   `json:"ticks_per_sec"`
	Rejects           int       `json:"rejects"`
	DropsBackpressure int       `json:"drops_backpressure"`
	Reconnects        int       `json:"reconnects"`
}

// RawRow mirrors raw.ticks_raw: one vendor trade element, kept even when
// it is rejected downstream.
type RawRow struct {
	SourceAdapter string          `json:"source_adapter"`
	AssetClass    string          `json:"asset_class"`
	Symbol        string          `json:"symbol"`
	Venue         string          `json:"venue"`
	Payload       json.RawMessage `json:"payload"`
	IngestTS      time.Time       `json:"ingest_ts"`
}

// Sink receives everything the hot path wants persisted. store.Writer
// implements it with batched COPY; stream.Producer implements it with Redis
// Streams for the scale-out topology.
type Sink interface {
	Raw(RawRow)
	Clean(*Tick)
	Window(WindowStat)
	Alert(Alert)
	Latency(LatencyMetric)
}
