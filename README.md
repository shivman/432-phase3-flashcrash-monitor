# Flash Crash Monitor

MSDS 432 Final Project, Group 3, Project 3 (Phase 3 code).

This watches trades for US stocks, FX and crypto, raises an alert when a price
falls fast, and keeps the history in a database. It follows our Phase 2
design: Redis for live state and alerts, TimescaleDB for history, and a
Parquet archive. Everything runs on one laptop with Docker Compose. There are
also Kubernetes manifests for a scaled-out setup.

```
Finnhub WebSocket (or the simulator)
  -> ingest (normalise, session check)
  -> dedupe
  -> detect (pct_drop, zscore, volume_spike)
       -> Redis: latest price, windows, "alerts" pub/sub -> alert-api -> Grafana
       -> batched COPY -> TimescaleDB raw -> clean -> serving -> Grafana
                                         -> nightly Parquet archive
```

In scale-out mode, one ingest pod holds the Finnhub socket and splits ticks by
symbol onto Redis Streams `ticks:shard:{k}`. Each detector reads one shard and
publishes alerts. Writers read the `persist` stream and save rows, acking
only after the COPY succeeds.

## Layout

| Path | Contents |
|---|---|
| `cmd/flashcrash` | One Go binary. Each service is a subcommand: `ingest`, `detector`, `writer`, `alert-api`, `simulator`, `migrate`, `enrich`, `archive`, `retention`, `bench`, `healthcheck` |
| `internal/ingest` | Finnhub client, reconnect with backoff, normalising, bounded input queue |
| `internal/dedupe` | Drops replayed trades for 5 s after a reconnect |
| `internal/session` | Market hours for US stocks, FX and crypto |
| `internal/detect` | The three alert rules (v2) and 15 s suppression |
| `internal/pipeline` | Worker pool, latency stats, 1 s roll-ups |
| `internal/hot`, `internal/stream` | Redis code, including Redis Streams for scale-out |
| `internal/store` | Postgres pool, migrations, COPY writer, queries |
| `internal/api` | REST and Server-Sent Events |
| `internal/sim` | Simulator that speaks the Finnhub protocol, with scripted crashes and forced disconnects |
| `internal/enrich` | Venue geocoding with Nominatim (cached, 1 request/s) |
| `internal/archive` | Parquet export |
| `internal/bench` | Load tests used in `RESULTS.md` |
| `migrations/` | Schema (7 tables), retention and compression jobs, reference data |
| `grafana/` | Data sources and the 8 dashboards (built by `scripts/gen_dashboards.py`) |
| `k8s/` | Kubernetes manifests |
| `bench/` | Saved benchmark results and the Python baseline |
| `docs/screenshots/` | Dashboard screenshots |

## Run it with the simulator (no API key)

You need Docker Desktop. Go 1.26 or later is only needed for running tests
outside Docker.

```bash
cp .env.example .env     # or: make env
make up                  # docker compose up -d --build
```

- Grafana: http://localhost:3000 (anonymous viewer, or admin with `GF_ADMIN_PASSWORD`). The dashboards are in the "Flash Crash Monitor" folder.
- Alert API: http://localhost:8080/api/v1/alerts
- Ingest metrics: http://localhost:9100/metrics

About 60 s after start the simulator drops NVDA by 3.5% over 8 s, and the
alerts show up on R2 and R7. To trigger more:

```bash
make demo-crash                       # NVDA -3.5% over 8 s
make demo-crash SYMBOL=AMD PCT=5      # another symbol
make disconnect                       # force a reconnect (see R5)
```

The `.env` file has to exist even if the key is empty, because Compose reads
`FINNHUB_API_KEY` from it.

## Run it with Finnhub

1. Get a free key at https://finnhub.io.
2. Put it in `.env` as `FINNHUB_API_KEY=...`. `.env` is in `.gitignore` and `.dockerignore`, so it is never committed.
3. Run `make up`. The key reaches the ingest container only as the secret file `/run/secrets/finnhub_api_key`.

In live mode rows are tagged `source_adapter = us_finnhub`, and rules only run
while the market is open (US stocks 09:30 to 16:00 ET on trading days, FX
Sunday 17:00 to Friday 17:00 ET, crypto all the time). Finnhub allows one
WebSocket per key, so there is only ever one ingest process.

## API

| Endpoint | Notes |
|---|---|
| `GET /api/v1/alerts?symbol=&severity=&rule=&source=&since=15m&limit=100` | Newest first, with venue. `since` is a duration or an RFC 3339 time |
| `GET /api/v1/alerts/stream` | Server-Sent Events from Redis pub/sub |
| `GET /api/v1/prices` | Latest price per symbol |
| `GET /api/v1/windows/{symbol}?since=10m` | 1 s window stats |
| `GET /api/v1/latency?since=15m` | p50/p95 and whether p95 is under 250 ms |
| `GET /api/v1/venues` | Geocoded venues |
| `GET /api/v1/demo-crash?symbol=NVDA` | Alerts for the demo crash, in order |
| `GET /healthz`, `/readyz`, `/metrics` | Health checks and Prometheus metrics |

Bad input returns 400 with a JSON error.

## Dashboards

| | Dashboard | Shows |
|---|---|---|
| R1 | Live Price Board | Prices with alert markers, latest prices from Redis, % below the 30 s high |
| R2 | Alert Feed | Alerts by severity, with venue, and per minute by rule |
| R3 | Latency | p50/p95 ingest to alert against the 250 ms target |
| R4 | Throughput | Ticks per second by asset class, busiest symbols |
| R5 | Pipeline Health | Rejects, drops, reconnects, replayed trades dropped, data freshness |
| R6 | Session EDA | Price, % change, z-score histogram, volume |
| R7 | Demo Crash | The scripted crash and time to first alert |
| R8 | Venue Map | Nasdaq and NYSE on a map, alerts by venue |

## Tables

| Schema | Table | Notes |
|---|---|---|
| raw | `ticks_raw` | Each trade as received (JSON). Kept 7 days |
| clean | `ticks_clean` | Typed trades with an `is_duplicate` flag. Compressed after 1 day, kept 90 days |
| clean | `symbol_window_stats` | One row per symbol per second |
| clean | `instrument_ref`, `venue_ref` | 28 instruments, 4 venues |
| serving | `alerts` | One row per alert, with latency |
| serving | `latency_metrics` | 1 s roll-ups per asset class |

`make retention` shows the TimescaleDB jobs. `make archive` writes today's clean
ticks to `data/archive/ticks_clean/date=YYYY-MM-DD/part-0000.parquet`.

## Tests and benchmarks

```bash
make test          # unit tests (also: make race, make cover)
go test -tags integration ./internal/store/ ./internal/stream/   # needs the stack running
make bench         # rules, 10k ticks/s, burst test
make bench-store   # COPY vs INSERT
make bench-python  # Python baseline
```

Results are in [RESULTS.md](RESULTS.md). The demo steps are in
[WEEK10_DEMO_SCRIPT.md](WEEK10_DEMO_SCRIPT.md).

## Scale-out

```bash
make scaleout      # sharded ingest, two detectors, writer
make single        # back to one process
```

For Kubernetes see [k8s/README.md](k8s/README.md).

## Common problems

- Error about `finnhub_api_key` on `make up`: `.env` is missing. Run `make env`.
- Port in use (5432, 6379, 3000, 8080, 8090, 9100): stop the other program, or set e.g. `PG_PORT=5433` in `.env`.
- Blank map on R8: the map tiles come from tile.openstreetmap.org, so the browser needs internet.
- No alerts: the simulator crash fires 60 s after start, or run `make demo-crash`. In live mode rules pause when the market is closed.
- Start over: `make reset` deletes the database volume.

Market data from Finnhub. Map data from OpenStreetMap contributors, geocoding by Nominatim.
