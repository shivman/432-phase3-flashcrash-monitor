-- Retention (Phase 2 §5.3): raw 7 days; clean 90 days, compressed after
-- 1 day; serving tables are kept. Timescale's background jobs enforce
-- these; `flashcrash retention` runs the same drop_chunks on demand.
ALTER TABLE clean.ticks_clean SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'symbol',
    timescaledb.compress_orderby   = 'exchange_ts DESC, ingest_seq DESC'
);
SELECT add_compression_policy('clean.ticks_clean', INTERVAL '1 day', if_not_exists => TRUE);

ALTER TABLE clean.symbol_window_stats SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'symbol'
);
SELECT add_compression_policy('clean.symbol_window_stats', INTERVAL '1 day', if_not_exists => TRUE);

SELECT add_retention_policy('raw.ticks_raw', INTERVAL '7 days', if_not_exists => TRUE);
SELECT add_retention_policy('clean.ticks_clean', INTERVAL '90 days', if_not_exists => TRUE);
SELECT add_retention_policy('clean.symbol_window_stats', INTERVAL '90 days', if_not_exists => TRUE);
