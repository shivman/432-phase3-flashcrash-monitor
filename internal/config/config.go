// Package config reads service settings from the environment (12-factor),
// so the same image runs under Docker Compose and Kubernetes.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	DatabaseURL string
	RedisAddr   string
	HTTPAddr    string
	LogLevel    string

	// Feed. With a Finnhub key the ingest connects to the live feed; without
	// one it connects to the bundled simulator.
	FinnhubKey  string
	FinnhubURL  string
	SimURL      string
	FeedURL     string // explicit override
	Markets     string // equity,fx,crypto
	SessionGate string // auto|on|off
	Synthetic   int    // extra SYN#### symbols (load tests)
	SynthTPS    float64

	// Scale-out.
	Mode   string // single|scaleout
	Shards int
	Shard  int // detector shard; -1 = derive from HOSTNAME ordinal

	// Simulator.
	SimAddr     string
	CrashAfter  time.Duration
	CrashSymbol string
	CrashPct    float64
	CrashOver   time.Duration
	SimSeed     uint64

	// Batch side.
	ArchiveDir   string
	NominatimURL string
	UserAgent    string
	GeocodeCache string
	BaselineDays int
}

func Load() Config {
	return Config{
		DatabaseURL: str("DATABASE_URL", "postgres://flashcrash:flashcrash@localhost:5432/flashcrash?sslmode=disable"),
		RedisAddr:   str("REDIS_ADDR", "localhost:6379"),
		HTTPAddr:    str("HTTP_ADDR", ":9100"),
		LogLevel:    str("LOG_LEVEL", "info"),

		FinnhubKey:  secret("FINNHUB_API_KEY"),
		FinnhubURL:  str("FINNHUB_URL", "wss://ws.finnhub.io"),
		SimURL:      str("SIM_URL", "ws://localhost:8090/ws"),
		FeedURL:     str("FEED_URL", ""),
		Markets:     str("MARKETS", "equity,fx,crypto"),
		SessionGate: str("SESSION_GATE", "auto"),
		Synthetic:   integer("SYNTHETIC_SYMBOLS", 0),
		SynthTPS:    float("SYNTHETIC_TPS", 2),

		Mode:   str("MODE", "single"),
		Shards: integer("SHARDS", 2),
		Shard:  integer("SHARD", -1),

		SimAddr:     str("SIM_ADDR", ":8090"),
		CrashAfter:  dur("CRASH_AFTER", 60*time.Second),
		CrashSymbol: str("CRASH_SYMBOL", "NVDA"),
		CrashPct:    float("CRASH_PCT", 3.5),
		CrashOver:   dur("CRASH_OVER", 8*time.Second),
		SimSeed:     uint64(integer("SIM_SEED", 432)),

		ArchiveDir:   str("ARCHIVE_DIR", "./data/archive"),
		NominatimURL: str("NOMINATIM_URL", "https://nominatim.openstreetmap.org"),
		UserAgent:    str("NOMINATIM_USER_AGENT", "flashcrash-monitor/1.0 (MSDS 432 student project)"),
		GeocodeCache: str("GEOCODE_CACHE", "./data/geocode_cache.json"),
		BaselineDays: integer("BASELINE_DAYS", 20),
	}
}

// Validate fails fast when required settings are missing or out of range.
func (c Config) Validate() error {
	if strings.TrimSpace(c.DatabaseURL) == "" {
		return fmt.Errorf("DATABASE_URL is required")
	}
	if strings.TrimSpace(c.RedisAddr) == "" {
		return fmt.Errorf("REDIS_ADDR is required")
	}
	if strings.TrimSpace(c.Markets) == "" {
		return fmt.Errorf("MARKETS is required (example: equity,fx,crypto)")
	}
	switch c.Mode {
	case "single", "scaleout":
	default:
		return fmt.Errorf("MODE must be single or scaleout, got %q", c.Mode)
	}
	if c.Shards < 1 || c.Shards > 64 {
		return fmt.Errorf("SHARDS must be 1..64, got %d", c.Shards)
	}
	if c.CrashPct <= 0 || c.CrashPct > 50 {
		return fmt.Errorf("CRASH_PCT must be in (0, 50], got %v", c.CrashPct)
	}
	if c.CrashOver <= 0 {
		return fmt.Errorf("CRASH_OVER must be > 0")
	}
	if c.Synthetic < 0 {
		return fmt.Errorf("SYNTHETIC_SYMBOLS must be >= 0")
	}
	if c.SynthTPS < 0 {
		return fmt.Errorf("SYNTHETIC_TPS must be >= 0")
	}
	switch c.SessionGate {
	case "auto", "on", "off", "true", "false", "1", "0", "":
	default:
		return fmt.Errorf("SESSION_GATE must be auto, on, or off, got %q", c.SessionGate)
	}
	return nil
}

// Live reports whether the ingest should use the real Finnhub feed.
func (c Config) Live() bool { return c.FinnhubKey != "" && c.FeedURL == "" }

// IngestURL picks the WebSocket endpoint.
func (c Config) IngestURL() string {
	switch {
	case c.FeedURL != "":
		return c.FeedURL
	case c.FinnhubKey != "":
		return c.FinnhubURL
	default:
		return c.SimURL
	}
}

// Adapter is the source_adapter value stamped on every row.
func (c Config) Adapter() string {
	if c.Live() {
		return "us_finnhub"
	}
	return "simulator"
}

// Gate resolves SESSION_GATE=auto: gate on the live feed (closed-market
// prints are noise), not on the simulator (it trades around the clock).
func (c Config) Gate() bool {
	switch c.SessionGate {
	case "on", "true", "1":
		return true
	case "off", "false", "0":
		return false
	}
	return c.Live()
}

// ShardIndex returns SHARD or the StatefulSet ordinal at the end of HOSTNAME
// (detector-0 -> 0).
func (c Config) ShardIndex() int {
	if c.Shard >= 0 {
		return c.Shard
	}
	h := os.Getenv("HOSTNAME")
	if i := strings.LastIndex(h, "-"); i >= 0 {
		if n, err := strconv.Atoi(h[i+1:]); err == nil {
			return n
		}
	}
	return 0
}

func str(k, def string) string {
	if v, ok := os.LookupEnv(k); ok && v != "" {
		return v
	}
	return def
}

// secret reads NAME, or the file named by NAME_FILE (Docker/K8s secrets).
func secret(k string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	if p := os.Getenv(k + "_FILE"); p != "" {
		if b, err := os.ReadFile(p); err == nil {
			return strings.TrimSpace(string(b))
		}
	}
	return ""
}

func integer(k string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil {
		return v
	}
	return def
}

func float(k string, def float64) float64 {
	if v, err := strconv.ParseFloat(os.Getenv(k), 64); err == nil {
		return v
	}
	return def
}

func dur(k string, def time.Duration) time.Duration {
	if v, err := time.ParseDuration(os.Getenv(k)); err == nil {
		return v
	}
	return def
}
