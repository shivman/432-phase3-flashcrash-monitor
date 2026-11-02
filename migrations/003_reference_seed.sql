-- Reference data. Coordinates are the real Nominatim results captured on
-- 2026-11-02 (Phase 2 §4.5); `flashcrash enrich` refreshes them online and
-- falls back to these rows when offline. OTC FX has no single venue and
-- Binance has no exchange floor, so they carry no address.
INSERT INTO clean.venue_ref (venue_code, venue_name, address, lat, lon, country_code, region, city,
                             timezone, session_open, session_close, geocode_source, geocoded_at) VALUES
 ('XNAS', 'Nasdaq', '151 West 42nd Street, New York, NY', 40.7554036, -73.9852254, 'us', 'New York', 'New York',
  'America/New_York', '09:30', '16:00', 'nominatim (seed)', '2026-11-02T00:00:00Z'),
 ('XNYS', 'New York Stock Exchange', '11 Wall Street, New York, NY', 40.7070653, -74.0111761, 'us', 'New York', 'New York',
  'America/New_York', '09:30', '16:00', 'nominatim (seed)', '2026-11-02T00:00:00Z'),
 ('OTC-FX', 'OTC FX (OANDA feed)', NULL, NULL, NULL, NULL, NULL, NULL,
  'America/New_York', NULL, NULL, 'n/a', NULL),
 ('BINANCE', 'Binance', NULL, NULL, NULL, NULL, NULL, NULL,
  'UTC', NULL, NULL, 'n/a', NULL)
ON CONFLICT (venue_code) DO NOTHING;
