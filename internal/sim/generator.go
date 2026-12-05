// Package sim is the built-in market simulator. It serves the Finnhub
// WebSocket protocol so the ingest service runs unmodified without an API
// key, and it scripts the Week 10 demo crash: NVDA trades steadily for 60 s,
// then falls 3.5 % in 8 s on elevated volume.
package sim

import (
	"fmt"
	"math"
	"math/rand/v2"
	"sync"
	"time"

	"flashcrash/internal/ingest"
	"flashcrash/internal/model"
	"flashcrash/internal/symbols"
)

// Crash describes a scripted move.
type Crash struct {
	Symbol    string
	Pct       float64       // total fall, e.g. 3.5
	Over      time.Duration // e.g. 8 s
	VolumeMul float64       // size multiplier during the fall
	start     time.Time
	from      float64
}

type instState struct {
	in    symbols.Instrument
	price float64
	sigma float64 // per-tick log-return sd
	crash *Crash
}

// Generator produces trades for a set of instruments. Prices follow a
// driftless geometric random walk scaled so the 1-minute volatility matches
// the Phase 2 EDA sigma for each symbol.
type Generator struct {
	mu    sync.Mutex
	rng   *rand.Rand
	insts []*instState
	by    map[string]*instState
	Log   []string // crash log lines, for /status
}

func NewGenerator(list []symbols.Instrument, seed uint64) *Generator {
	g := &Generator{rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)), by: map[string]*instState{}}
	for _, in := range list {
		rate := math.Max(in.TicksPerSec, 0.1)
		st := &instState{in: in, price: in.BasePrice,
			sigma: in.VolBpPerMin / 1e4 / math.Sqrt(60*rate)}
		g.insts = append(g.insts, st)
		g.by[in.Symbol] = st
		g.by[in.VendorSymbol] = st
	}
	return g
}

// TriggerCrash starts a crash on symbol at now. Returns false if unknown.
func (g *Generator) TriggerCrash(c Crash, now time.Time) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	st := g.by[c.Symbol]
	if st == nil {
		return false
	}
	if c.Over <= 0 {
		c.Over = 8 * time.Second
	}
	if c.VolumeMul <= 0 {
		c.VolumeMul = 5
	}
	c.start, c.from = now, st.price
	st.crash = &c
	g.Log = append(g.Log, fmt.Sprintf(
		"%s scripted fall %s by %.1f%% over %s, from %.4f. Other names stay on the normal tape. This is not a real market crash.",
		now.UTC().Format(time.RFC3339), st.in.Symbol, c.Pct, c.Over, c.from))
	return true
}

func (g *Generator) Price(symbol string) float64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	if st := g.by[symbol]; st != nil {
		return st.price
	}
	return 0
}

// Step advances the market by dt ending at now and returns the trades in
// that interval, timestamped inside it.
func (g *Generator) Step(now time.Time, dt time.Duration) []ingest.Trade {
	g.mu.Lock()
	defer g.mu.Unlock()
	var out []ingest.Trade
	from := now.Add(-dt)
	for _, st := range g.insts {
		rate := st.in.TicksPerSec
		if st.crash != nil {
			rate *= 1.5
		}
		n := poisson(g.rng, rate*dt.Seconds())
		if n == 0 {
			continue
		}
		// Sorted offsets inside the interval.
		offs := make([]time.Duration, n)
		for i := range offs {
			offs[i] = time.Duration(g.rng.Int64N(int64(dt)))
		}
		sortDur(offs)
		for _, off := range offs {
			ts := from.Add(off)
			out = append(out, g.trade(st, ts))
		}
	}
	return out
}

func (g *Generator) trade(st *instState, ts time.Time) ingest.Trade {
	if c := st.crash; c != nil {
		el := ts.Sub(c.start)
		if el >= c.Over {
			st.crash = nil
		} else {
			frac := math.Max(el.Seconds()/c.Over.Seconds(), 0)
			target := c.from * (1 - c.Pct/100*frac)
			// Follow the scripted path with a little noise around it.
			st.price = target * (1 + g.rng.NormFloat64()*st.sigma)
		}
	}
	if st.crash == nil {
		st.price *= math.Exp(g.rng.NormFloat64() * st.sigma)
	}
	size := 0.0
	switch st.in.AssetClass {
	case model.Equity:
		size = math.Round(math.Exp(4.2 + 0.9*g.rng.NormFloat64())) // ~70 shares median
		if size < 1 {
			size = 1
		}
	case model.Crypto:
		size = math.Round(math.Exp(-3.5+1.2*g.rng.NormFloat64())*1e5) / 1e5
	case model.FX:
		size = 0 // OANDA FX prints carry no size
	}
	if st.crash != nil {
		size *= st.crash.VolumeMul
	}
	conds := []string{"1"}
	if st.in.AssetClass != model.Equity {
		conds = nil
	}
	return ingest.Trade{S: st.in.VendorSymbol, P: roundTick(st.price), T: ts.UnixMilli(), V: size, C: conds}
}

func roundTick(p float64) float64 {
	switch {
	case p >= 1000:
		return math.Round(p*100) / 100
	case p >= 10:
		return math.Round(p*1e4) / 1e4
	}
	return math.Round(p*1e5) / 1e5
}

func poisson(r *rand.Rand, lambda float64) int {
	if lambda <= 0 {
		return 0
	}
	if lambda > 30 { // normal approximation for large batches
		n := int(math.Round(lambda + math.Sqrt(lambda)*r.NormFloat64()))
		return max(n, 0)
	}
	l, k, p := math.Exp(-lambda), 0, 1.0
	for {
		p *= r.Float64()
		if p <= l {
			return k
		}
		k++
	}
}

func sortDur(d []time.Duration) {
	for i := 1; i < len(d); i++ {
		for j := i; j > 0 && d[j] < d[j-1]; j-- {
			d[j], d[j-1] = d[j-1], d[j]
		}
	}
}
