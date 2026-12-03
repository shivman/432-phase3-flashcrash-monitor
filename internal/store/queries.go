package store

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"flashcrash/internal/detect"
	"flashcrash/internal/model"
)

// AlertFilter narrows /api/v1/alerts.
type AlertFilter struct {
	Symbol, Severity, Rule, Source string
	Since                          time.Time
	Limit                          int
}

type Venue struct {
	VenueCode   string   `json:"venue_code"`
	VenueName   string   `json:"venue_name"`
	Address     *string  `json:"address"`
	Lat         *float64 `json:"lat"`
	Lon         *float64 `json:"lon"`
	City        *string  `json:"city"`
	Region      *string  `json:"region"`
	CountryCode *string  `json:"country_code"`
	Timezone    *string  `json:"timezone"`
	Instruments int      `json:"instruments"`
	Alerts24h   int      `json:"alerts_24h"`
}

type LatencySummary struct {
	Alerts          int     `json:"alerts"`
	P50IngestMs     float64 `json:"p50_ingest_to_alert_ms"`
	P95IngestMs     float64 `json:"p95_ingest_to_alert_ms"`
	P95EventMs      float64 `json:"p95_event_to_alert_ms"`
	TickP95Ms       float64 `json:"tick_p95_ms_max"`
	TicksPerSecMean float64 `json:"ticks_per_sec_mean"`
	Rejects         int     `json:"rejects"`
	Drops           int     `json:"drops_backpressure"`
	Reconnects      int     `json:"reconnects"`
}

// AgentNote is one row from serving.agent_notes (Phase 3 side layer).
type AgentNote struct {
	NoteID        string    `json:"note_id"`
	AlertID       *string   `json:"alert_id,omitempty"`
	CreatedAt     time.Time `json:"created_at"`
	Symbol        string    `json:"symbol"`
	AssetClass    string    `json:"asset_class"`
	Label         string    `json:"label"`
	FakeRisk      string    `json:"fake_risk"`
	Reason        string    `json:"reason"`
	RuleID        string    `json:"rule_id"`
	Severity      string    `json:"severity"`
	MetricValue   float64   `json:"metric_value"`
	SourceAdapter string    `json:"source_adapter"`
	BlackSwanNote string    `json:"black_swan_note"`
}

// Reader is the read side used by the API; *Queries implements it.
type Reader interface {
	Alerts(ctx context.Context, f AlertFilter) ([]model.Alert, error)
	Windows(ctx context.Context, symbol string, since time.Time) ([]model.WindowStat, error)
	Latency(ctx context.Context, since time.Time) ([]model.LatencyMetric, LatencySummary, error)
	Venues(ctx context.Context) ([]Venue, error)
	AgentNotes(ctx context.Context, since time.Time, symbol, label string, limit int) ([]AgentNote, error)
	Ping(ctx context.Context) error
}

type Queries struct{ Pool *pgxpool.Pool }

func (q *Queries) Ping(ctx context.Context) error { return q.Pool.Ping(ctx) }

func (q *Queries) Alerts(ctx context.Context, f AlertFilter) ([]model.Alert, error) {
	if f.Limit <= 0 || f.Limit > 1000 {
		f.Limit = 100
	}
	rows, err := q.Pool.Query(ctx, `
		SELECT a.alert_id::text, a.alert_ts, a.symbol, a.asset_class, coalesce(i.venue_code,''), a.rule_id, a.severity,
		       a.trigger_price, a.metric_value, a.threshold, a.exchange_ts, a.ingest_ts,
		       a.latency_ms_event_to_alert, a.latency_ms_ingest_to_alert, a.source_adapter
		FROM serving.alerts a LEFT JOIN clean.instrument_ref i USING (symbol)
		WHERE a.alert_ts >= $1
		  AND ($2 = '' OR a.symbol = $2) AND ($3 = '' OR a.severity = $3)
		  AND ($4 = '' OR a.rule_id = $4) AND ($5 = '' OR a.source_adapter = $5)
		ORDER BY a.alert_ts DESC LIMIT $6`,
		f.Since, f.Symbol, f.Severity, f.Rule, f.Source, f.Limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (model.Alert, error) {
		var a model.Alert
		var ac, sev string
		err := r.Scan(&a.AlertID, &a.AlertTS, &a.Symbol, &ac, &a.Venue, &a.RuleID, &sev, &a.TriggerPrice,
			&a.MetricValue, &a.Threshold, &a.ExchangeTS, &a.IngestTS, &a.LatencyMsEventToAlert,
			&a.LatencyMsIngestToAlert, &a.SourceAdapter)
		a.AssetClass, a.Severity = model.AssetClass(ac), model.Severity(sev)
		return a, err
	})
}

func (q *Queries) Windows(ctx context.Context, symbol string, since time.Time) ([]model.WindowStat, error) {
	rows, err := q.Pool.Query(ctx, `
		SELECT symbol, window_end_ts, window_seconds, last_price, pct_change, return_zscore, trade_count, volume_sum
		FROM clean.symbol_window_stats WHERE symbol = $1 AND window_end_ts >= $2
		ORDER BY window_end_ts LIMIT 5000`, symbol, since)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (model.WindowStat, error) {
		var w model.WindowStat
		err := r.Scan(&w.Symbol, &w.WindowEndTS, &w.WindowSeconds, &w.LastPrice, &w.PctChange, &w.ReturnZScore,
			&w.TradeCount, &w.VolumeSum)
		return w, err
	})
}

func (q *Queries) Latency(ctx context.Context, since time.Time) ([]model.LatencyMetric, LatencySummary, error) {
	var s LatencySummary
	rows, err := q.Pool.Query(ctx, `
		SELECT metric_ts, symbol, asset_class, p50_latency_ms, p95_latency_ms, ticks_per_sec,
		       rejects, drops_backpressure, reconnects
		FROM serving.latency_metrics WHERE asset_class = 'ALL' AND metric_ts >= $1
		ORDER BY metric_ts DESC LIMIT 900`, since)
	if err != nil {
		return nil, s, err
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (model.LatencyMetric, error) {
		var m model.LatencyMetric
		err := r.Scan(&m.MetricTS, &m.Symbol, &m.AssetClass, &m.P50LatencyMs, &m.P95LatencyMs, &m.TicksPerSec,
			&m.Rejects, &m.DropsBackpressure, &m.Reconnects)
		return m, err
	})
	if err != nil {
		return nil, s, err
	}
	err = q.Pool.QueryRow(ctx, `
		SELECT count(*),
		       coalesce(percentile_cont(0.50) WITHIN GROUP (ORDER BY latency_ms_ingest_to_alert), 0),
		       coalesce(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms_ingest_to_alert), 0),
		       coalesce(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms_event_to_alert), 0)
		FROM serving.alerts WHERE alert_ts >= $1`, since).Scan(&s.Alerts, &s.P50IngestMs, &s.P95IngestMs, &s.P95EventMs)
	if err != nil {
		return nil, s, err
	}
	err = q.Pool.QueryRow(ctx, `
		SELECT coalesce(max(p95_latency_ms),0), coalesce(avg(ticks_per_sec),0), coalesce(sum(rejects),0),
		       coalesce(sum(drops_backpressure),0), coalesce(sum(reconnects),0)
		FROM serving.latency_metrics WHERE asset_class='ALL' AND metric_ts >= $1`, since).
		Scan(&s.TickP95Ms, &s.TicksPerSecMean, &s.Rejects, &s.Drops, &s.Reconnects)
	return out, s, err
}

func (q *Queries) Venues(ctx context.Context) ([]Venue, error) {
	rows, err := q.Pool.Query(ctx, `
		SELECT v.venue_code, v.venue_name, v.address, v.lat, v.lon, v.city, v.region, v.country_code, v.timezone,
		       (SELECT count(*) FROM clean.instrument_ref i WHERE i.venue_code = v.venue_code AND i.active),
		       (SELECT count(*) FROM serving.alerts a JOIN clean.instrument_ref i USING (symbol)
		         WHERE i.venue_code = v.venue_code AND a.alert_ts > now() - interval '24 hours')
		FROM clean.venue_ref v ORDER BY v.venue_code`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Venue, error) {
		var v Venue
		err := r.Scan(&v.VenueCode, &v.VenueName, &v.Address, &v.Lat, &v.Lon, &v.City, &v.Region, &v.CountryCode,
			&v.Timezone, &v.Instruments, &v.Alerts24h)
		return v, err
	})
}

func (q *Queries) AgentNotes(ctx context.Context, since time.Time, symbol, label string, limit int) ([]AgentNote, error) {
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	rows, err := q.Pool.Query(ctx, `
		SELECT note_id::text, alert_id::text, created_at, coalesce(symbol,''), coalesce(asset_class,''),
		       label, fake_risk, reason, coalesce(rule_id,''), coalesce(severity,''),
		       coalesce(metric_value,0), coalesce(source_adapter,''), coalesce(black_swan_note,'')
		FROM serving.agent_notes
		WHERE created_at >= $1
		  AND ($2 = '' OR symbol = $2) AND ($3 = '' OR label = $3)
		ORDER BY created_at DESC LIMIT $4`, since, symbol, label, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (AgentNote, error) {
		var n AgentNote
		var alertID *string
		err := r.Scan(&n.NoteID, &alertID, &n.CreatedAt, &n.Symbol, &n.AssetClass, &n.Label, &n.FakeRisk,
			&n.Reason, &n.RuleID, &n.Severity, &n.MetricValue, &n.SourceAdapter, &n.BlackSwanNote)
		n.AlertID = alertID
		return n, err
	})
}

// LoadBaseline builds the same-minute volume baseline from earlier sessions:
// for each symbol and minute of the regular session, the median over past
// sessions of volume per 30 s (minute volume / 2). Today is excluded.
func LoadBaseline(ctx context.Context, pool *pgxpool.Pool, days int) (detect.StaticBaseline, error) {
	rows, err := pool.Query(ctx, `
		WITH m AS (
		  SELECT symbol,
		         date_trunc('minute', window_end_ts AT TIME ZONE 'America/New_York') AS minute_ny,
		         sum(volume_sum) AS vol
		  FROM clean.symbol_window_stats
		  WHERE window_end_ts > now() - make_interval(days => $1)
		    AND (window_end_ts AT TIME ZONE 'America/New_York')::date < (now() AT TIME ZONE 'America/New_York')::date
		  GROUP BY 1, 2)
		SELECT symbol,
		       (extract(hour FROM minute_ny) * 60 + extract(minute FROM minute_ny) - 570)::int AS mos,
		       percentile_cont(0.5) WITHIN GROUP (ORDER BY vol) / 2
		FROM m
		WHERE minute_ny::time >= '09:30' AND minute_ny::time < '16:00'
		GROUP BY 1, 2`, days)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	b := detect.StaticBaseline{}
	for rows.Next() {
		var sym string
		var mos int
		var v float64
		if err := rows.Scan(&sym, &mos, &v); err != nil {
			return nil, err
		}
		if b[sym] == nil {
			b[sym] = map[int]float64{}
		}
		b[sym][mos] = v
	}
	return b, rows.Err()
}
