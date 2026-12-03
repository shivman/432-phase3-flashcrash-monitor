// Package detect implements rule set v2 (see the Phase 2 report) over a
// per-symbol ring buffer of 1-second buckets. A Detector is owned by exactly
// one worker goroutine, so nothing in this package takes a lock.
package detect

import (
	"time"

	"flashcrash/internal/model"
)

// Config holds the locked v2 parameters. Defaults() returns them exactly as
// written in the Phase 2 report; tests and the bench can override them.
type Config struct {
	PctDropWindow   time.Duration // trailing high window
	PctDropWarn     float64       // FX/crypto warn % (Phase 2 default)
	PctDropCritical float64       // FX/crypto critical %

	// EquityPctDrop* is the EDA-calibrated ladder for US equities
	// (0.5% warn / 1.0% critical). FX and crypto keep PctDropWarn/Critical.
	EquityPctDropWarn     float64
	EquityPctDropCritical float64

	ZWindow      int     // number of 1 s returns in the rolling sample
	ZMinSamples  int     // returns needed before z is trusted
	ZWarn        float64 // |z| threshold
	ZCritical    float64
	ZPersistSecs int // consecutive seconds for the persistence path

	VolWindow          time.Duration // aligned volume window
	VolPriorWindows    int           // windows in the rolling median
	VolMultiple        float64       // vs prior windows
	VolBaselineMult    float64       // vs same minute in other sessions
	VolColdStart       time.Duration // suppressed after the open
	VolRequireBaseline bool          // if true and no baseline exists, do not fire

	MinTrades   int           // density gate
	Suppression time.Duration // same symbol + rule

	// SessionGate skips equity rules outside the venue session. It is
	// switched off for the simulator, whose clock runs a virtual session.
	SessionGate bool
}

func Defaults() Config {
	return Config{
		PctDropWindow:         30 * time.Second,
		PctDropWarn:           2.0,
		PctDropCritical:       3.0,
		EquityPctDropWarn:     0.5,
		EquityPctDropCritical: 1.0,

		ZWindow:      60,
		ZMinSamples:  30,
		ZWarn:        3.0,
		ZCritical:    4.0,
		ZPersistSecs: 3,

		VolWindow:       30 * time.Second,
		VolPriorWindows: 10,
		VolMultiple:     4.0,
		VolBaselineMult: 2.0,
		VolColdStart:    10 * time.Minute,

		MinTrades:   5,
		Suppression: 15 * time.Second,
		SessionGate: true,
	}
}

// Thresholds returns the pct_drop warn/critical pair for an asset class.
func (c Config) Thresholds(class model.AssetClass) (warn, critical float64) {
	if class == model.Equity {
		return c.EquityPctDropWarn, c.EquityPctDropCritical
	}
	return c.PctDropWarn, c.PctDropCritical
}

// Rule identifiers as stored in serving.alerts.rule_id.
const (
	RulePctDrop     = "pct_drop"
	RuleZScore      = "zscore"
	RuleVolumeSpike = "volume_spike"
)

// Baseline supplies the same-minute volume median from other sessions
// (volume per VolWindow). Implementations must be safe for concurrent reads.
type Baseline interface {
	SameMinute(symbol string, minuteOfSession int) (median float64, ok bool)
}

// NoBaseline is used when no prior sessions are stored yet.
type NoBaseline struct{}

func (NoBaseline) SameMinute(string, int) (float64, bool) { return 0, false }

// StaticBaseline is a map-backed Baseline, filled from the warehouse at
// start-up (see store.LoadBaseline) or by tests.
type StaticBaseline map[string]map[int]float64

func (b StaticBaseline) SameMinute(sym string, m int) (float64, bool) {
	v, ok := b[sym][m]
	return v, ok && v > 0
}
