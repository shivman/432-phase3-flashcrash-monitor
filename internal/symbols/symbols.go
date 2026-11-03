// Package symbols is the locked allow-list (Phase 2 report, Appendix) and the
// mapping from Finnhub subscribe strings to normalised symbols and venues.
package symbols

import (
	"fmt"
	"strings"

	"flashcrash/internal/model"
)

type Instrument struct {
	Symbol          string
	VendorSymbol    string
	AssetClass      model.AssetClass
	VenueCode       string
	ListingExchange string
	// BasePrice and VolBpPerMin seed the simulator. Volatility comes from
	// the Phase 2 EDA (sigma of 1-minute log returns, 26-30 Oct 2026).
	BasePrice   float64
	VolBpPerMin float64
	TicksPerSec float64
}

// Equities is the 20-name US allow-list. Listing venues follow the EDA
// pull (12 Nasdaq incl. WMT, which moved from NYSE in Dec 2025; 8 NYSE).
var Equities = []Instrument{
	{"AAPL", "AAPL", model.Equity, "XNAS", "NASDAQ NMS - GLOBAL MARKET", 262, 5.3, 6},
	{"MSFT", "MSFT", model.Equity, "XNAS", "NASDAQ NMS - GLOBAL MARKET", 520, 8.5, 5},
	{"AMZN", "AMZN", model.Equity, "XNAS", "NASDAQ NMS - GLOBAL MARKET", 228, 9.4, 6},
	{"GOOGL", "GOOGL", model.Equity, "XNAS", "NASDAQ NMS - GLOBAL MARKET", 268, 7.5, 6},
	{"META", "META", model.Equity, "XNAS", "NASDAQ NMS - GLOBAL MARKET", 735, 8.7, 5},
	{"NVDA", "NVDA", model.Equity, "XNAS", "NASDAQ NMS - GLOBAL MARKET", 190, 7.1, 10},
	{"TSLA", "TSLA", model.Equity, "XNAS", "NASDAQ NMS - GLOBAL MARKET", 445, 9.3, 8},
	{"AMD", "AMD", model.Equity, "XNAS", "NASDAQ NMS - GLOBAL MARKET", 240, 12.6, 6},
	{"NFLX", "NFLX", model.Equity, "XNAS", "NASDAQ NMS - GLOBAL MARKET", 1100, 7.2, 3},
	{"JPM", "JPM", model.Equity, "XNYS", "NEW YORK STOCK EXCHANGE, INC.", 305, 5.4, 3},
	{"BAC", "BAC", model.Equity, "XNYS", "NEW YORK STOCK EXCHANGE, INC.", 52, 5.5, 4},
	{"XOM", "XOM", model.Equity, "XNYS", "NEW YORK STOCK EXCHANGE, INC.", 115, 6.8, 3},
	{"JNJ", "JNJ", model.Equity, "XNYS", "NEW YORK STOCK EXCHANGE, INC.", 190, 6.3, 2},
	{"UNH", "UNH", model.Equity, "XNYS", "NEW YORK STOCK EXCHANGE, INC.", 360, 7.3, 2},
	{"V", "V", model.Equity, "XNYS", "NEW YORK STOCK EXCHANGE, INC.", 345, 6.4, 2},
	{"MA", "MA", model.Equity, "XNYS", "NEW YORK STOCK EXCHANGE, INC.", 570, 7.0, 2},
	{"COST", "COST", model.Equity, "XNAS", "NASDAQ NMS - GLOBAL MARKET", 915, 4.9, 2},
	{"WMT", "WMT", model.Equity, "XNAS", "NASDAQ NMS - GLOBAL MARKET", 102, 5.4, 3},
	{"DIS", "DIS", model.Equity, "XNYS", "NEW YORK STOCK EXCHANGE, INC.", 112, 5.0, 2},
	{"INTC", "INTC", model.Equity, "XNAS", "NASDAQ NMS - GLOBAL MARKET", 38, 16.4, 6},
}

var ForeignExchange = []Instrument{
	{"EURUSD", "OANDA:EUR_USD", model.FX, "OTC-FX", "", 1.155, 1.2, 4},
	{"GBPUSD", "OANDA:GBP_USD", model.FX, "OTC-FX", "", 1.315, 1.4, 4},
	{"USDJPY", "OANDA:USD_JPY", model.FX, "OTC-FX", "", 153.2, 1.6, 4},
	{"USDCHF", "OANDA:USD_CHF", model.FX, "OTC-FX", "", 0.805, 1.3, 3},
	{"AUDUSD", "OANDA:AUD_USD", model.FX, "OTC-FX", "", 0.655, 1.6, 3},
	{"USDCAD", "OANDA:USD_CAD", model.FX, "OTC-FX", "", 1.401, 1.1, 3},
}

var CryptoAssets = []Instrument{
	{"BTCUSDT", "BINANCE:BTCUSDT", model.Crypto, "BINANCE", "", 110000, 6.0, 8},
	{"ETHUSDT", "BINANCE:ETHUSDT", model.Crypto, "BINANCE", "", 3900, 8.0, 6},
}

// Registry resolves vendor strings to instruments.
type Registry struct {
	byVendor map[string]Instrument
	bySymbol map[string]Instrument
	list     []Instrument
}

// ForMarkets builds a registry for a comma list such as "equity,fx,crypto".
// Markets are added in the locked order regardless of how they are listed.
func ForMarkets(markets string) *Registry {
	want := map[string]bool{}
	for _, m := range strings.Split(markets, ",") {
		want[strings.TrimSpace(strings.ToLower(m))] = true
	}
	var all []Instrument
	if want["equity"] || want["us"] || len(want) == 0 {
		all = append(all, Equities...)
	}
	if want["fx"] {
		all = append(all, ForeignExchange...)
	}
	if want["crypto"] {
		all = append(all, CryptoAssets...)
	}
	return New(all)
}

func New(list []Instrument) *Registry {
	r := &Registry{byVendor: map[string]Instrument{}, bySymbol: map[string]Instrument{}}
	for _, in := range list {
		r.byVendor[in.VendorSymbol] = in
		r.bySymbol[in.Symbol] = in
		r.list = append(r.list, in)
	}
	return r
}

// Lookup accepts either the vendor string (OANDA:EUR_USD) or the normalised
// symbol (EURUSD). Unknown symbols fail the allow-list gate.
func (r *Registry) Lookup(s string) (Instrument, bool) {
	if in, ok := r.byVendor[s]; ok {
		return in, true
	}
	in, ok := r.bySymbol[s]
	return in, ok
}

func (r *Registry) All() []Instrument { return r.list }

func (r *Registry) VendorSymbols() []string {
	out := make([]string, 0, len(r.list))
	for _, in := range r.list {
		out = append(out, in.VendorSymbol)
	}
	return out
}

// Normalize turns OANDA:EUR_USD into EURUSD and BINANCE:BTCUSDT into BTCUSDT
// for vendor strings that are not in the registry (used by the simulator's
// synthetic scale-test symbols).
func Normalize(vendor string) string {
	if i := strings.IndexByte(vendor, ':'); i >= 0 {
		vendor = vendor[i+1:]
	}
	return strings.ReplaceAll(vendor, "_", "")
}

// Synthetic returns n scale-test instruments (SYN0001...) for the 100x
// symbol benchmark. They trade on venue "SIM", which has a 24x7 calendar.
func Synthetic(n int, ticksPerSec float64) []Instrument {
	out := make([]Instrument, n)
	for i := range out {
		s := fmt.Sprintf("SYN%04d", i+1)
		out[i] = Instrument{Symbol: s, VendorSymbol: s, AssetClass: model.Equity, VenueCode: "SIM",
			BasePrice: 50 + float64(i%400), VolBpPerMin: 8, TicksPerSec: ticksPerSec}
	}
	return out
}
