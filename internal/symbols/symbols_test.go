package symbols

import "testing"

func TestAllowListCounts(t *testing.T) {
	if len(Equities) != 20 {
		t.Fatalf("want 20 equities, got %d", len(Equities))
	}
	nas, nys := 0, 0
	for _, e := range Equities {
		switch e.VenueCode {
		case "XNAS":
			nas++
		case "XNYS":
			nys++
		}
	}
	// WMT moved its listing to Nasdaq in Dec 2025 (the EDA pull shows
	// NasdaqGS), so the split is 12 / 8.
	if nas != 12 || nys != 8 {
		t.Fatalf("venue split: want 12 Nasdaq / 8 NYSE, got %d / %d", nas, nys)
	}
	if len(ForeignExchange) != 6 || len(CryptoAssets) != 2 {
		t.Fatal("FX/crypto lists changed from the locked design")
	}
}

func TestLookupAndNormalize(t *testing.T) {
	r := ForMarkets("equity,fx,crypto")
	if in, ok := r.Lookup("OANDA:EUR_USD"); !ok || in.Symbol != "EURUSD" {
		t.Fatalf("vendor lookup failed: %+v", in)
	}
	if _, ok := r.Lookup("BTCUSDT"); !ok {
		t.Fatal("symbol lookup failed")
	}
	if _, ok := r.Lookup("GME"); ok {
		t.Fatal("GME is not on the allow-list")
	}
	if got := Normalize("BINANCE:ETHUSDT"); got != "ETHUSDT" {
		t.Fatal(got)
	}
	if n := len(ForMarkets("equity").All()); n != 20 {
		t.Fatalf("equity only: %d", n)
	}
}
