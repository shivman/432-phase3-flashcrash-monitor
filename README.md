# Flash Crash Monitor

MSDS 432 Final Project · Group 3 · Phase 3  
**Project 3:** High-Frequency Market Flash Crash Monitor

Watches US equities, FX, and crypto trades and raises an alert when price
falls fast (equities **0.5% / 1.0%** inside 30 s; FX/crypto **2% / 3%**).
Live state and alerts go to **Redis**; history goes to **TimescaleDB** with a
**Parquet** archive. A post-alert **agent** side layer writes Black Swan /
fake-risk notes (not on the hot path). Runs on one laptop with **Docker
Compose**. Optional Kubernetes manifests are in `k8s/`.

## What graders should see

| Deliverable | Where |
|---|---|
| Backend (Go ingest, worker pool, rules) | `cmd/`, `internal/` |
| Hot path + warehouse | Redis + Timescale (`migrations/`) |
| Agent / Black Swan side layer | `internal/agent/`, Compose `agent`, R9 |
| Frontend / reports | Grafana dashboards R1-R9 (`grafana/`) |
| Automation | `docker-compose.yml`, `Makefile`, `ci/ci.yml` |
| Measured results | [`RESULTS.md`](RESULTS.md) |
| As-built architecture | [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) |
| Black Swan + agents | [`docs/BLACK_SWAN_AND_AGENTS.md`](docs/BLACK_SWAN_AND_AGENTS.md) |
| Late / missing data | [`docs/LATE_AND_MISSING_DATA.md`](docs/LATE_AND_MISSING_DATA.md) |
| Week 10 talk script | [`WEEK10_DEMO_SCRIPT.md`](WEEK10_DEMO_SCRIPT.md) |
| Class questions and answers | [`docs/CLASS_QA.md`](docs/CLASS_QA.md) |
| Slides | [`docs/Group3_Week10_Demo_Talk.pptx`](docs/Group3_Week10_Demo_Talk.pptx) |
| Database snapshot | [`database/flashcrash.dump`](database/README.md) |
| Phase 3 notes | `docs/phase3/` |

Video renders are not in this repo. The product video is https://youtu.be/lbuEdxQn2k4.

## Quick start (demo without an API key)

Docker Desktop must be running. Go 1.26+ is only needed for local tests.

From this folder (after unzip):

```bash
cp .env.example .env     # empty Finnhub key = simulator mode
make up                  # builds images, runs migrate, starts services
docker compose ps        # wait until ingest, grafana, alert-api are healthy
curl -sf localhost:8080/healthz   # 200 only if Redis and TimescaleDB answer
make smoke               # up + demo-crash + require a critical NVDA alert
```

First `make up` can take a few minutes while images build.

Then open:

- Grafana: http://localhost:3000 (anonymous Viewer works; admin password is `flashcrash`)
- Folder **Flash Crash Monitor**, start on R1
- Alert API: http://localhost:8080/api/v1/alerts
- Health: http://localhost:8080/healthz
- Agent notes: http://localhost:8080/api/v1/agent-notes
- Metrics: http://localhost:9100/metrics

With no Finnhub key, ingest uses the built-in simulator. About **60 s** after
start it drops **NVDA 3.5% over 8 s**. Re-trigger with `make demo-crash`
(POST to the simulator on port 8090). Then check R7 / R2, or
`curl -s "localhost:8080/api/v1/demo-crash?symbol=NVDA"` to list the
simulator alerts (that GET does not start a crash). Force a reconnect with
`make disconnect`.

For live data: set `FINNHUB_API_KEY=...` in `.env` and `make up` again.
`.env` is git-ignored. In live mode, equity rules only run while the market
is open.

`make down` stops the stack; `make reset` also deletes the database volume.

## Dashboards (9 reports)

| ID | Report |
|---|---|
| R1 | Live Price Board |
| R2 | Alert Feed |
| R3 | Latency (p50 / p95) |
| R4 | Throughput |
| R5 | Pipeline Health (reconnect / dedupe) |
| R6 | Session EDA |
| R7 | Demo Crash |
| R8 | Venue Map |
| R9 | Agent / Black Swan Notes |

Screenshots: `docs/screenshots/`.

## Thresholds (Phase 3)

| Asset class | pct_drop warn | pct_drop critical |
|---|---|---|
| US equities | 0.5% | 1.0% |
| FX / crypto | 2.0% | 3.0% |

z-score and volume_spike rules are unchanged from Phase 2. Ingress channel
capacity is **20,000** (Phase 2 lock).

## Tests and results

```bash
make test           # unit tests
make race           # race detector
make bench          # rules, about 10k ticks/s, burst / herd
make bench-store    # COPY vs INSERT (needs running Timescale)
```

Saved numbers: [`RESULTS.md`](RESULTS.md) and `bench/results/`.

## Layout

- `cmd/flashcrash`: one binary; subcommands: ingest, detector, writer, alert-api, agent, simulator, migrate, enrich, archive, bench
- `internal/`: ingest, dedupe, detect (three rules), pipeline, Redis hot layer, store, API, agent, simulator
- `migrations/`: schema (alerts, latency, agent_notes), retention, reference seed
- `grafana/`: datasources and 9 dashboards
- `k8s/`: optional scale-out manifests
- `bench/`: benchmark results and Python baseline

## Markets

- **US equities (MVP):** 20 liquid names (AAPL … INTC)
- **FX (same pipeline):** major pairs via Finnhub / simulator
- **Crypto (same pipeline):** BTC / ETH

Market data: Finnhub (optional). Map data: OpenStreetMap / Nominatim.
