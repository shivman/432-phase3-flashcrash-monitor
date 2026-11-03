# Flash Crash Monitor

MSDS 432 Final Project, Group 3, Phase 3.

This service watches trades for US stocks, FX and crypto and raises an alert
when a price falls fast (for example 3% inside 30 seconds). Live state and
alerts go to Redis, and history goes to TimescaleDB with a Parquet archive.
It runs on one laptop with Docker Compose. Kubernetes manifests for a
scaled-out setup are in `k8s/`.

## Run it

You need Docker Desktop. Go 1.26 or later is only needed for tests.

```bash
cp .env.example .env     # .env must exist, even with an empty key
make up                  # docker compose up -d --build
```

With no key in `.env`, ingest reads from the built-in simulator. About 60 s
after start it drops NVDA 3.5% over 8 s so you can see alerts. Run
`make demo-crash` to trigger it again and `make disconnect` to force a reconnect.

To use live data, put a free Finnhub key in `.env` as `FINNHUB_API_KEY=...`
and run `make up` again. `.env` is git-ignored. In live mode, rules only run
while the market is open.

Then open:

- Grafana: http://localhost:3000 (folder "Flash Crash Monitor")
- Alert API: http://localhost:8080/api/v1/alerts
- Metrics: http://localhost:9100/metrics

`make down` stops the stack and `make reset` also deletes the database.

## Dashboards

R1 Live Price Board, R2 Alert Feed, R3 Latency, R4 Throughput, R5 Pipeline
Health, R6 Session EDA, R7 Demo Crash, R8 Venue Map.

## Tests and results

```bash
make test           # unit tests
make bench          # rules, 10k ticks/s, burst test
make bench-store    # COPY vs INSERT
```

Results are in [RESULTS.md](RESULTS.md) and the raw output is in `bench/results/`.
The demo steps are in [WEEK10_DEMO_SCRIPT.md](WEEK10_DEMO_SCRIPT.md).

## Folders

- `cmd/flashcrash`: one Go binary, with each service as a subcommand (ingest, detector, writer, alert-api, simulator, migrate, enrich, archive, bench)
- `internal/`: ingest, dedupe, detect (the three rules), pipeline, Redis, store, API, simulator
- `migrations/`: schema (7 tables), retention jobs, reference data
- `grafana/`: data sources and the 8 dashboards
- `k8s/`: Kubernetes manifests (see `k8s/README.md`)
- `bench/`: saved benchmark results and the Python baseline
- `docs/screenshots/`: dashboard screenshots

Market data from Finnhub. Map data from OpenStreetMap contributors, geocoding by Nominatim.
