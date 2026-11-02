-- Flash Crash Monitor schema (Phase 2 §5, data dictionary Appendix B).
-- Database: flashcrash. Zones are Postgres schemas: raw, clean, serving.
CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS clean;
CREATE SCHEMA IF NOT EXISTS serving;

-- Raw zone: every vendor trade element as received, including rejects.
CREATE TABLE IF NOT EXISTS raw.ticks_raw (
    tick_id        BIGSERIAL,
    received_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    source_adapter TEXT,
    asset_class    TEXT,
    symbol         TEXT,
    venue          TEXT,
    payload_json   JSONB,
    ingest_ts      TIMESTAMPTZ NOT NULL
);
SELECT create_hypertable('raw.ticks_raw', 'ingest_ts',
       chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);

-- Clean zone (window rules use exchange_ts).
CREATE TABLE IF NOT EXISTS clean.ticks_clean (
    tick_id        UUID,
    symbol         TEXT NOT NULL,
    asset_class    TEXT,
    venue          TEXT,
    price          DOUBLE PRECISION NOT NULL CHECK (price > 0),
    size           DOUBLE PRECISION,
    exchange_ts    TIMESTAMPTZ NOT NULL,
    ingest_ts      TIMESTAMPTZ NOT NULL,
    ingest_seq     BIGINT,
    conditions     TEXT[],
    source_adapter TEXT,
    ts_quality     TEXT DEFAULT 'ok',
    is_duplicate   BOOLEAN DEFAULT false
);
SELECT create_hypertable('clean.ticks_clean', 'exchange_ts',
       chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS ticks_clean_symbol_ts ON clean.ticks_clean (symbol, exchange_ts DESC);

CREATE TABLE IF NOT EXISTS clean.symbol_window_stats (
    symbol         TEXT NOT NULL,
    window_end_ts  TIMESTAMPTZ NOT NULL,
    window_seconds INTEGER NOT NULL,
    last_price     DOUBLE PRECISION,
    pct_change     DOUBLE PRECISION,
    return_zscore  DOUBLE PRECISION,
    trade_count    INTEGER,
    volume_sum     DOUBLE PRECISION
);
SELECT create_hypertable('clean.symbol_window_stats', 'window_end_ts',
       chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS sws_symbol_ts ON clean.symbol_window_stats (symbol, window_end_ts DESC);

CREATE TABLE IF NOT EXISTS clean.venue_ref (
    venue_code     TEXT PRIMARY KEY,
    venue_name     TEXT NOT NULL,
    address        TEXT,
    lat            DOUBLE PRECISION,
    lon            DOUBLE PRECISION,
    country_code   TEXT,
    region         TEXT,
    city           TEXT,
    timezone       TEXT,
    session_open   TIME,
    session_close  TIME,
    geocode_source TEXT,
    geocoded_at    TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS clean.instrument_ref (
    symbol           TEXT PRIMARY KEY,
    asset_class      TEXT NOT NULL,
    vendor_symbol    TEXT NOT NULL,
    venue_code       TEXT REFERENCES clean.venue_ref (venue_code),
    listing_exchange TEXT,
    active           BOOLEAN NOT NULL DEFAULT true
);

-- Serving zone.
CREATE TABLE IF NOT EXISTS serving.alerts (
    alert_id                   UUID PRIMARY KEY,
    alert_ts                   TIMESTAMPTZ NOT NULL,
    symbol                     TEXT,
    asset_class                TEXT,
    rule_id                    TEXT,
    severity                   TEXT,
    trigger_price              DOUBLE PRECISION,
    metric_value               DOUBLE PRECISION,
    threshold                  DOUBLE PRECISION,
    exchange_ts                TIMESTAMPTZ,
    ingest_ts                  TIMESTAMPTZ,
    latency_ms_event_to_alert  DOUBLE PRECISION,
    latency_ms_ingest_to_alert DOUBLE PRECISION,
    source_adapter             TEXT
);
CREATE INDEX IF NOT EXISTS alerts_ts ON serving.alerts (alert_ts DESC);
CREATE INDEX IF NOT EXISTS alerts_symbol_ts ON serving.alerts (symbol, alert_ts DESC);

CREATE TABLE IF NOT EXISTS serving.latency_metrics (
    metric_ts          TIMESTAMPTZ NOT NULL,
    symbol             TEXT NOT NULL,
    asset_class        TEXT NOT NULL,
    p50_latency_ms     DOUBLE PRECISION,
    p95_latency_ms     DOUBLE PRECISION,
    ticks_per_sec      DOUBLE PRECISION,
    rejects            INTEGER,
    drops_backpressure INTEGER,
    reconnects         INTEGER
);
SELECT create_hypertable('serving.latency_metrics', 'metric_ts',
       chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);
