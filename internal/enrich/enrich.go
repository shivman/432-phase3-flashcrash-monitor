// Package enrich geocodes venue addresses with OpenStreetMap Nominatim and
// stores the result in clean.venue_ref (Phase 2 §4.5). Nominatim's usage
// policy is followed: at most 1 request per second, an identifying
// User-Agent, and results cached so a venue is looked up once, not per run.
package enrich

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Result struct {
	Address     string    `json:"address"`
	Lat         float64   `json:"lat"`
	Lon         float64   `json:"lon"`
	City        string    `json:"city"`
	Region      string    `json:"region"`
	CountryCode string    `json:"country_code"`
	DisplayName string    `json:"display_name"`
	Source      string    `json:"source"`
	At          time.Time `json:"geocoded_at"`
}

type Geocoder struct {
	BaseURL   string // https://nominatim.openstreetmap.org
	UserAgent string
	Interval  time.Duration // >= 1 s for the public server
	HTTP      *http.Client
	CachePath string

	last  time.Time
	cache map[string]Result
}

func NewGeocoder(base, ua, cache string) *Geocoder {
	g := &Geocoder{BaseURL: base, UserAgent: ua, Interval: 1100 * time.Millisecond,
		HTTP: &http.Client{Timeout: 10 * time.Second}, CachePath: cache, cache: map[string]Result{}}
	if b, err := os.ReadFile(cache); err == nil {
		json.Unmarshal(b, &g.cache)
	}
	return g
}

var ErrNoMatch = errors.New("nominatim: no match")

// Lookup returns a cached result or asks Nominatim, waiting out the rate limit.
func (g *Geocoder) Lookup(ctx context.Context, address string) (Result, error) {
	if r, ok := g.cache[address]; ok {
		r.Source = "nominatim (cache)"
		return r, nil
	}
	if wait := g.Interval - time.Since(g.last); wait > 0 {
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return Result{}, ctx.Err()
		}
	}
	g.last = time.Now()
	q := url.Values{"q": {address}, "format": {"jsonv2"}, "addressdetails": {"1"}, "limit": {"1"}}
	req, _ := http.NewRequestWithContext(ctx, "GET", g.BaseURL+"/search?"+q.Encode(), nil)
	req.Header.Set("User-Agent", g.UserAgent)
	resp, err := g.HTTP.Do(req)
	if err != nil {
		return Result{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return Result{}, fmt.Errorf("nominatim: HTTP %d", resp.StatusCode)
	}
	var hits []struct {
		Lat, Lon    string
		DisplayName string `json:"display_name"`
		Address     map[string]string
	}
	if err := json.NewDecoder(resp.Body).Decode(&hits); err != nil {
		return Result{}, err
	}
	if len(hits) == 0 {
		return Result{}, ErrNoMatch
	}
	h := hits[0]
	lat, _ := strconv.ParseFloat(h.Lat, 64)
	lon, _ := strconv.ParseFloat(h.Lon, 64)
	city := h.Address["city"]
	if city == "" {
		city = h.Address["town"]
	}
	r := Result{Address: address, Lat: lat, Lon: lon, City: city, Region: h.Address["state"],
		CountryCode: h.Address["country_code"], DisplayName: h.DisplayName, Source: "nominatim", At: time.Now().UTC()}
	g.cache[address] = r
	g.save()
	return r, nil
}

func (g *Geocoder) save() {
	if g.CachePath == "" {
		return
	}
	b, _ := json.MarshalIndent(g.cache, "", "  ")
	os.WriteFile(g.CachePath, b, 0o644)
}

// Run geocodes every venue that has an address. On failure the seeded
// coordinates stay in place (graceful degradation), so the Geomap report
// always has something to draw.
func Run(ctx context.Context, pool *pgxpool.Pool, g *Geocoder, log *slog.Logger) error {
	rows, err := pool.Query(ctx, `SELECT venue_code, address FROM clean.venue_ref WHERE address IS NOT NULL ORDER BY 1`)
	if err != nil {
		return err
	}
	type v struct{ code, addr string }
	var list []v
	for rows.Next() {
		var x v
		if err := rows.Scan(&x.code, &x.addr); err != nil {
			return err
		}
		list = append(list, x)
	}
	rows.Close()
	ok := 0
	for _, x := range list {
		r, err := g.Lookup(ctx, x.addr)
		if err != nil {
			log.Warn("geocode failed; keeping seed coordinates", "venue", x.code, "err", err)
			continue
		}
		_, err = pool.Exec(ctx, `UPDATE clean.venue_ref SET lat=$2, lon=$3, city=coalesce(nullif($4,''),city),
			region=coalesce(nullif($5,''),region), country_code=coalesce(nullif($6,''),country_code),
			geocode_source=$7, geocoded_at=$8 WHERE venue_code=$1`,
			x.code, r.Lat, r.Lon, r.City, r.Region, r.CountryCode, r.Source, r.At)
		if err != nil {
			return err
		}
		ok++
		log.Info("geocoded venue", "venue", x.code, "lat", r.Lat, "lon", r.Lon, "source", r.Source, "match", r.DisplayName)
	}
	log.Info("enrich done", "venues", len(list), "geocoded", ok)
	return nil
}
