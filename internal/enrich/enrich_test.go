package enrich

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestLookupRateLimitAndCache(t *testing.T) {
	var calls atomic.Int32
	var ua string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		ua = r.Header.Get("User-Agent")
		if r.URL.Query().Get("q") == "nowhere" {
			w.Write([]byte(`[]`))
			return
		}
		w.Write([]byte(`[{"lat":"40.7554036","lon":"-73.9852254","display_name":"Nasdaq MarketSite",
		  "address":{"city":"New York","state":"New York","country_code":"us"}}]`))
	}))
	defer srv.Close()
	cache := filepath.Join(t.TempDir(), "geo.json")
	g := NewGeocoder(srv.URL, "flashcrash-test/1.0", cache)
	g.Interval = 200 * time.Millisecond
	ctx := context.Background()

	start := time.Now()
	r, err := g.Lookup(ctx, "151 West 42nd Street, New York, NY")
	if err != nil || r.Lat != 40.7554036 || r.City != "New York" {
		t.Fatalf("%+v %v", r, err)
	}
	if _, err := g.Lookup(ctx, "nowhere"); err != ErrNoMatch {
		t.Fatalf("want ErrNoMatch, got %v", err)
	}
	if time.Since(start) < 200*time.Millisecond {
		t.Fatal("second request did not wait for the rate limit")
	}
	if ua != "flashcrash-test/1.0" {
		t.Fatalf("User-Agent %q", ua)
	}
	// A new geocoder reads the cache file and does not call the server.
	g2 := NewGeocoder(srv.URL, "x", cache)
	before := calls.Load()
	r, err = g2.Lookup(ctx, "151 West 42nd Street, New York, NY")
	if err != nil || calls.Load() != before || r.Source != "nominatim (cache)" {
		t.Fatalf("cache miss: %+v %v calls=%d", r, err, calls.Load())
	}
}
