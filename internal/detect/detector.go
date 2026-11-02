package detect

import (
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/google/uuid"

	"flashcrash/internal/model"
	"flashcrash/internal/session"
)

// ringSize covers 11 aligned 30 s volume windows plus slack, in 1 s buckets.
const ringSize = 360

type bucket struct {
	sec    int64
	high   float64
	last   float64
	trades int
	volume float64
}

type lastAlert struct {
	at  time.Time
	sev model.Severity
}

type symbolState struct {
	symbol  string
	class   model.AssetClass
	venue   string
	cal     session.Calendar
	ring    [ringSize]bucket
	curSec  int64
	started int64 // first second seen

	// 1 s log returns for the z-score (circular, ZWindow long)
	rets      []float64
	retN      int
	retPos    int
	prevClose float64
	lastZ     float64
	z3Streak  int
	z4Streak  int
	z3PrevSec int64
	z4PrevSec int64

	dropActive bool

	// aligned volume windows (VolPriorWindows + 1 slots plus one spare)
	winVol   []float64
	winID    []int64
	firstWin int64

	suppressed map[string]lastAlert
}

// Counters are read by the pipeline's 1 s roll-up. Owned by one worker.
type Counters struct {
	Evaluated    int64
	Gated        int64
	OutOfSession int64
	Alerts       int64
}

// Emit receives detector outputs. Implementations must not block for long:
// they run on the worker goroutine (the hot path).
type Emit interface {
	Alert(model.Alert)
	Window(model.WindowStat)
}

// Detector evaluates every rule for the symbols one worker owns.
type Detector struct {
	cfg      Config
	baseline Baseline
	states   map[string]*symbolState
	out      Emit
	now      func() time.Time
	C        Counters
}

func New(cfg Config, b Baseline, out Emit) *Detector {
	if b == nil {
		b = NoBaseline{}
	}
	return &Detector{cfg: cfg, baseline: b, states: make(map[string]*symbolState), out: out, now: time.Now}
}

// SetClock lets tests pin alert_ts.
func (d *Detector) SetClock(f func() time.Time) { d.now = f }

func (d *Detector) state(t *model.Tick) *symbolState {
	st := d.states[t.Symbol]
	if st == nil {
		w := d.cfg.VolPriorWindows + 2
		st = &symbolState{
			symbol:     t.Symbol,
			class:      t.AssetClass,
			venue:      t.Venue,
			cal:        session.For(t.Venue),
			rets:       make([]float64, d.cfg.ZWindow),
			winVol:     make([]float64, w),
			winID:      make([]int64, w),
			suppressed: make(map[string]lastAlert, 3),
			started:    t.ExchangeTS.Unix(),
			curSec:     t.ExchangeTS.Unix(),
			firstWin:   t.ExchangeTS.Unix() / int64(d.cfg.VolWindow/time.Second),
		}
		for i := range st.winID {
			st.winID[i] = -1
		}
		d.states[t.Symbol] = st
	}
	return st
}

// Process applies one tick. Duplicates must be filtered before this call.
func (d *Detector) Process(t *model.Tick) {
	st := d.state(t)
	sec := t.ExchangeTS.Unix()

	// Close every second between the last one seen and this tick's second.
	if sec > st.curSec {
		d.closeSecond(st, t)
		st.curSec = sec
	}

	b := &st.ring[sec%ringSize]
	if b.sec != sec {
		*b = bucket{sec: sec}
	}
	if t.Price > b.high {
		b.high = t.Price
	}
	b.last = t.Price
	b.trades++
	if t.Size > 0 { // size = 0 prints never count as volume
		b.volume += t.Size
		d.addVolume(st, sec, t.Size)
	}

	d.C.Evaluated++
	if d.cfg.SessionGate && t.AssetClass != model.Crypto && !st.cal.InSession(t.ExchangeTS) {
		d.C.OutOfSession++
		return
	}

	d.pctDrop(st, t)
	d.volumeSpike(st, t)
}

// closeSecond finalises st.curSec: computes its 1 s return and z-score,
// runs the z-score rule, and emits the window row.
func (d *Detector) closeSecond(st *symbolState, trigger *model.Tick) {
	b := &st.ring[st.curSec%ringSize]
	if b.sec != st.curSec || b.trades == 0 {
		return
	}
	z := math.NaN()
	if st.prevClose > 0 {
		r := math.Log(b.last / st.prevClose)
		if st.retN >= d.cfg.ZMinSamples {
			mean, sd := meanStd(st.rets[:min(st.retN, len(st.rets))])
			if sd > 0 {
				z = (r - mean) / sd
			}
		}
		st.rets[st.retPos] = r
		st.retPos = (st.retPos + 1) % len(st.rets)
		st.retN++
	}
	st.prevClose = b.last

	if !math.IsNaN(z) {
		st.lastZ = z
		st.z3Streak = streak(st.z3Streak, &st.z3PrevSec, st.curSec, math.Abs(z) >= d.cfg.ZWarn)
		st.z4Streak = streak(st.z4Streak, &st.z4PrevSec, st.curSec, math.Abs(z) >= d.cfg.ZCritical)
	} else {
		st.lastZ = 0
	}

	high, trades30, _ := d.trailing(st, st.curSec, d.cfg.PctDropWindow)
	pct := 0.0
	if high > 0 {
		pct = (b.last - high) / high * 100
	}
	d.out.Window(model.WindowStat{
		Symbol:        st.symbol,
		WindowEndTS:   time.Unix(st.curSec+1, 0).UTC(),
		WindowSeconds: 1,
		LastPrice:     b.last,
		PctChange:     pct,
		ReturnZScore:  st.lastZ,
		TradeCount:    b.trades,
		VolumeSum:     b.volume,
	})

	if math.IsNaN(z) {
		return
	}
	if d.cfg.SessionGate && st.class != model.Crypto && !st.cal.InSession(time.Unix(st.curSec, 0)) {
		return
	}
	_, trades60, _ := d.trailing(st, st.curSec, time.Duration(d.cfg.ZWindow)*time.Second)
	if trades60 < d.cfg.MinTrades || trades30 < 1 {
		d.C.Gated++
		return
	}
	az := math.Abs(z)
	switch {
	case st.z4Streak >= d.cfg.ZPersistSecs:
		d.fire(st, trigger, RuleZScore, model.Critical, z, d.cfg.ZCritical,
			fmt.Sprintf("|z|>=%.1f for %d s", d.cfg.ZCritical, st.z4Streak))
	case az >= d.cfg.ZWarn && st.dropActive:
		d.fire(st, trigger, RuleZScore, model.Warn, z, d.cfg.ZWarn, "confirms active pct_drop")
	case st.z3Streak >= d.cfg.ZPersistSecs:
		d.fire(st, trigger, RuleZScore, model.Warn, z, d.cfg.ZWarn,
			fmt.Sprintf("|z|>=%.1f for %d s", d.cfg.ZWarn, st.z3Streak))
	}
}

func streak(n int, prev *int64, sec int64, hit bool) int {
	if !hit {
		return 0
	}
	if *prev == sec-1 {
		n++
	} else {
		n = 1
	}
	*prev = sec
	return n
}

// trailing scans the ring for [sec-window+1, sec] and returns the high,
// trade count and volume.
func (d *Detector) trailing(st *symbolState, sec int64, window time.Duration) (high float64, trades int, vol float64) {
	n := int64(window / time.Second)
	for s := sec - n + 1; s <= sec; s++ {
		b := &st.ring[((s%ringSize)+ringSize)%ringSize]
		if b.sec != s || b.trades == 0 {
			continue
		}
		if b.high > high {
			high = b.high
		}
		trades += b.trades
		vol += b.volume
	}
	return
}

func (d *Detector) pctDrop(st *symbolState, t *model.Tick) {
	high, trades, _ := d.trailing(st, t.ExchangeTS.Unix(), d.cfg.PctDropWindow)
	if high <= 0 {
		return
	}
	drop := (high - t.Price) / high * 100
	st.dropActive = drop >= d.cfg.PctDropWarn
	if drop < d.cfg.PctDropWarn {
		return
	}
	if trades < d.cfg.MinTrades {
		d.C.Gated++
		return
	}
	sev, thr := model.Warn, d.cfg.PctDropWarn
	if drop >= d.cfg.PctDropCritical {
		sev, thr = model.Critical, d.cfg.PctDropCritical
	}
	d.fire(st, t, RulePctDrop, sev, drop, thr, fmt.Sprintf("%.2f%% below 30 s high %.4f", drop, high))
}

func (d *Detector) addVolume(st *symbolState, sec int64, size float64) {
	w := sec / int64(d.cfg.VolWindow/time.Second)
	i := int(w % int64(len(st.winVol)))
	if st.winID[i] != w {
		st.winID[i] = w
		st.winVol[i] = 0
	}
	st.winVol[i] += size
}

func (d *Detector) volumeSpike(st *symbolState, t *model.Tick) {
	if t.Size <= 0 || t.AssetClass == model.FX {
		return // price-only updates and OTC FX carry no meaningful volume
	}
	winSecs := int64(d.cfg.VolWindow / time.Second)
	sec := t.ExchangeTS.Unix()
	w := sec / winSecs
	if w-st.firstWin <= int64(d.cfg.VolPriorWindows) {
		return // not enough history yet
	}
	prior := make([]float64, 0, d.cfg.VolPriorWindows)
	for k := w - int64(d.cfg.VolPriorWindows); k < w; k++ {
		i := int(k % int64(len(st.winVol)))
		v := 0.0
		if st.winID[i] == k {
			v = st.winVol[i]
		}
		prior = append(prior, v)
	}
	med := median(prior)
	cur := st.winVol[int(w%int64(len(st.winVol)))]
	if med <= 0 || cur < d.cfg.VolMultiple*med {
		return
	}
	_, trades, _ := d.trailing(st, sec, d.cfg.VolWindow)
	if trades < d.cfg.MinTrades {
		d.C.Gated++
		return
	}
	detail := fmt.Sprintf("%.1fx median of prior %d windows", cur/med, d.cfg.VolPriorWindows)

	// v2 applies to venues with a regular session. 24-hour markets keep the
	// v1 condition at info level (Phase 2 §7.4).
	if st.cal.Kind == session.Regular && d.cfg.SessionGate {
		if since, ok := st.cal.SinceOpen(t.ExchangeTS); ok && since < d.cfg.VolColdStart {
			return
		}
		m := st.cal.MinuteOfSession(t.ExchangeTS)
		if base, ok := d.baseline.SameMinute(st.symbol, m); ok {
			if cur < d.cfg.VolBaselineMult*base {
				return
			}
			detail += fmt.Sprintf("; %.1fx same-minute baseline", cur/base)
		} else if d.cfg.VolRequireBaseline {
			return
		} else {
			detail += "; no same-minute baseline yet"
		}
	}
	d.fire(st, t, RuleVolumeSpike, model.Info, cur/med, d.cfg.VolMultiple, detail)
}

// fire applies the 15 s suppression and emits the alert. A higher severity
// is allowed through inside the window, so warn -> critical escalation on
// the same crash is not lost.
func (d *Detector) fire(st *symbolState, t *model.Tick, rule string, sev model.Severity, metric, thr float64, detail string) {
	if last, ok := st.suppressed[rule]; ok && t.ExchangeTS.Sub(last.at) < d.cfg.Suppression && sev.Rank() <= last.sev.Rank() {
		return
	}
	st.suppressed[rule] = lastAlert{at: t.ExchangeTS, sev: sev}
	now := d.now()
	d.C.Alerts++
	d.out.Alert(model.Alert{
		AlertID:                uuid.NewString(),
		AlertTS:                now,
		Symbol:                 t.Symbol,
		AssetClass:             t.AssetClass,
		Venue:                  t.Venue,
		RuleID:                 rule,
		Severity:               sev,
		TriggerPrice:           t.Price,
		MetricValue:            round(metric, 4),
		Threshold:              thr,
		ExchangeTS:             t.ExchangeTS,
		IngestTS:               t.IngestTS,
		LatencyMsEventToAlert:  ms(now.Sub(t.ExchangeTS)),
		LatencyMsIngestToAlert: ms(now.Sub(t.IngestTS)),
		SourceAdapter:          t.SourceAdapter,
		Detail:                 detail,
	})
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func round(v float64, p int) float64 {
	f := math.Pow10(p)
	return math.Round(v*f) / f
}

func meanStd(xs []float64) (float64, float64) {
	if len(xs) < 2 {
		return 0, 0
	}
	var s float64
	for _, x := range xs {
		s += x
	}
	m := s / float64(len(xs))
	var v float64
	for _, x := range xs {
		v += (x - m) * (x - m)
	}
	return m, math.Sqrt(v / float64(len(xs)-1))
}

func median(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	c := append([]float64(nil), xs...)
	sort.Float64s(c)
	n := len(c)
	if n%2 == 1 {
		return c[n/2]
	}
	return (c[n/2-1] + c[n/2]) / 2
}
