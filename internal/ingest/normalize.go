package ingest

import (
	"time"

	"flashcrash/internal/model"
	"flashcrash/internal/symbols"
)

// Reject reasons, used as Prometheus label values.
const (
	RejectNotAllowed = "not_allowed"
	RejectBadPrice   = "bad_price"
	RejectBand       = "price_band"
)

// Normalizer turns vendor trades into common ticks (Phase 2 §3.2) and runs
// the stateless quality checks. The ±20 % price band needs the last good
// price per symbol and therefore runs in the owning worker (see Band).
type Normalizer struct {
	Reg     *symbols.Registry
	Adapter string // "simulator" or "us_finnhub"
	MaxBack time.Duration
	MaxFwd  time.Duration
	seq     int64
}

func NewNormalizer(reg *symbols.Registry, adapter string) *Normalizer {
	return &Normalizer{Reg: reg, Adapter: adapter, MaxBack: 60 * time.Second, MaxFwd: 2 * time.Second}
}

// Normalize returns the tick and an empty reject reason, or a partially
// filled tick (for the raw zone) and the reason it was rejected.
// Not safe for concurrent use: one ingest goroutine owns the sequence.
func (n *Normalizer) Normalize(tr Trade, recv time.Time) (model.Tick, string) {
	n.seq++
	t := model.Tick{
		VendorSymbol:  tr.S,
		Symbol:        symbols.Normalize(tr.S),
		Price:         tr.P,
		Size:          tr.V,
		IngestTS:      recv,
		IngestSeq:     n.seq,
		Conditions:    tr.C,
		SourceAdapter: n.Adapter,
		TSQuality:     model.TSOK,
	}
	inst, ok := n.Reg.Lookup(tr.S)
	if !ok {
		return t, RejectNotAllowed
	}
	t.Symbol, t.AssetClass, t.Venue = inst.Symbol, inst.AssetClass, inst.VenueCode
	if !(tr.P > 0) {
		return t, RejectBadPrice
	}
	if tr.V < 0 {
		t.Size = 0
	}
	ex := time.UnixMilli(tr.T)
	// Event time must sit within [-60 s, +2 s] of receipt; otherwise the
	// vendor clock is not trusted and ingest time is used instead.
	if d := recv.Sub(ex); tr.T <= 0 || d > n.MaxBack || d < -n.MaxFwd {
		t.ExchangeTS, t.TSQuality = recv, model.TSDegraded
	} else {
		t.ExchangeTS = ex
	}
	return t, ""
}

// Band is the per-symbol ±20 % sanity check against the last accepted
// price. Owned by one worker.
type Band struct {
	Limit float64
	last  map[string]float64
}

func NewBand(limit float64) *Band { return &Band{Limit: limit, last: make(map[string]float64)} }

func (b *Band) OK(t *model.Tick) bool {
	l, ok := b.last[t.Symbol]
	if ok {
		r := t.Price/l - 1
		if r >= b.Limit || r <= -b.Limit {
			return false
		}
	}
	b.last[t.Symbol] = t.Price
	return true
}
