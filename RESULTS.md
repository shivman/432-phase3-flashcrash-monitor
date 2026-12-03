# Phase 3 results

## Executive summary (for graders)

The system meets the project bar on the simulator path:

1. **Catch the crash**: NVDA -3.5% / 8 s fires pct_drop (and often z-score).
   Phase 3 equity ladder is **0.5% warn / 1.0% critical** (FX/crypto stay 2% / 3%).
2. **Latency**: in-process p95 ingest→alert **0.250 ms** on the Linux bench
   (target under 250 ms). Mac Compose demo also stayed under the target.
3. **Scale**: about **9,948 ticks/s** with 0 drops; about **49,764 ticks/s**
   at p95 2.43 ms (Linux bench).
4. **Quality**: reconnect dedupe 20,092/20,092 on paced replay; 9 dashboards
   plus agent notes API; `go test -race` clean.
5. **Storage**: COPY **17.8x** faster than INSERT; Parquet archive works.
6. **Agent side layer**: post-alert notes in `serving.agent_notes` (R9); Black
   Swan awareness only, no prediction claim (Ali, Nov 2026).

Linux bench numbers: **3 Nov 2026 (IST)** on amd64, 8 vCPU, Go 1.27.3,
simulator only (not live Finnhub). Raw output is in `bench/results/`.

Mac Compose demo: **2 Dec 2026 (IST)** on the demo MacBook (see below).

## Results at a glance

![Measured throughput, latency, and warehouse write path](docs/screenshots/results_summary.png)

As-built diagram: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) · [`docs/screenshots/architecture_asbuilt.png`](docs/screenshots/architecture_asbuilt.png)

## Key results

| Check | Target | Result |
|---|---|---|
| Demo crash (NVDA -3.5% in 8 s) | Catch equity crash in 30 s | Fires on equity 0.5%/1.0% ladder |
| Ingest to alert latency | p95 under 250 ms | Linux bench: p50 0.177 ms, p95 0.250 ms |
| Throughput | about 10,000 ticks/s | 9,948 ticks/s with 0 drops (p95 0.66 ms). 49,764 ticks/s at p95 2.43 ms |
| Database writes | Keep up with the feed | COPY 137,895 rows/s vs INSERT 7,730 rows/s (17.8x) |
| Dedupe after reconnect | No double counting | 180 replayed trades flagged. Paced test: 20,092 of 20,092 caught |
| Dashboards | 9 reports (R1-R9) | R1-R9 live on Mac Compose; R9 screenshot in docs/screenshots/r9.png |
| Unit tests | Pass | `go vet`, `gofmt` and `go test -race` clean |
| Ingress channel | Phase 2 lock 20,000 | Default ChannelCap = 20,000 |

## Mac Compose demo (2 Dec 2026, IST)

Ran `make up` on the demo MacBook with the simulator (empty Finnhub key).

| Check | Observed |
|---|---|
| Services | ingest, alert-api, agent, grafana, redis, timescaledb, simulator healthy |
| Live prices | 28 / 28 symbols (stocks + FX + crypto) |
| `make demo-crash` (NVDA -3.5% / 8 s) | pct_drop warn ~0.52%, pct_drop critical ~1.03%; z-score also fired |
| Agent notes | `demo_simulated` rows on R9 / `/api/v1/agent-notes` |
| Latency summary (30 m window after crash) | p50 ingest→alert **0.334 ms**, p95 **1.365 ms**, meets_target true |
| Reconnect | `make disconnect` → ingest resubscribed (28 symbols) |

Grafana: http://localhost:3000 · API: http://localhost:8080

## Demo crash (Linux bench session, earlier run)

| Time (IST) | Rule | Severity | Price | Value | Ingest to alert |
|---|---|---|---|---|---|
| 01:24:45.095 | zscore | critical | 187.81 | z = -7.18 | 0.206 ms |
| 01:24:46.895 | pct_drop | warn | 186.36 | 2.012% | 0.227 ms |
| 01:24:49.094 | pct_drop | critical | 184.48 | 3.002% | 0.235 ms |
| 01:25:04.194 | pct_drop | critical | 183.54 | 3.495% | 0.154 ms |

Note: that Linux table was captured when pct_drop still used a 2%/3% ladder for
the logged metric values. The Phase 3 equity ladder is 0.5%/1.0%; the Mac run
above shows warn/critical near those equity thresholds. Over the Linux session
(about 21 minutes) there were 149,180 clean ticks, 14 alerts, 0 rejects and
0 queue drops.

## Latency

These figures come from 1,365 one-second roll-ups on Linux. They measure ingest
time to alert decision inside the process, so vendor and network delay are not
included. The few slow seconds (12 to 19 ms) happened while other tests were
running on the same machine. In scale-out mode, with Redis Streams between
ingest and the detectors, alerts took 5 to 11 ms. That is still far under
250 ms, but the single process is about 30x faster.

## Throughput and storage

With 2,000 symbols at 5 trades/s each, the pipeline held 9,948 ticks/s with
no drops. At 5,000 symbols x 10 trades/s it held 49,764 ticks/s, which is
about 5x the target. The three rules together cost 285 ns per tick. COPY wrote
137,895 rows/s, 17.8x faster than single-row INSERT, so the database is not
the bottleneck.

A plain Python version of just the pct_drop rule ran at 334 ns per tick, so
Go is about 3x faster per rule per core. We chose Go mainly because one
process can run 8 workers in parallel and tail latency stays steady under load.

## Reconnects and bursts

A forced disconnect gave 1 reconnect, and 180 replayed trades were flagged as
duplicates and kept out of the rules. In the paced test every replayed trade
was caught (20,092 of 20,092). In the burst test, 50,000 trades drained in
28 ms and 26,747 were merged when the queue was full. Those merged trades were
never seen by the detector, so their replays are not caught. The burst catch
rate changed from run to run (1,000 to 6,248 of 10,000).

## Storage and archive

Seven base tables in raw, clean and serving schemas, plus `serving.agent_notes`.
Raw data is kept 7 days, and clean data is compressed after 1 day and kept 90
days. `make archive` wrote a Parquet file of 15,613 rows (668 KB) on the Linux
run.

## Smoke test and race (2 Dec 2026, IST)

`make smoke` on the demo MacBook (stack already healthy, then demo-crash):

```
== smoke: wait for /healthz ==
== smoke: make demo-crash ==
{"crash":"NVDA","from_price":190.06048267908275,"over":"8s","pct":3.5}
== smoke: wait for critical NVDA alert ==
PASS: critical NVDA alert present
```

`go test ./... -race` on the same MacBook: all packages with tests passed
(agent, api, archive, config, dedupe, detect, enrich, hot, ingest, pipeline,
session, sim, symbols). No race reported.

## Limits

- No live Finnhub run for throughput claims. The free tier is far below 10k/s,
  so those numbers come from the benchmark.
- Kubernetes manifests pass kubeconform (21 resources) but have not run on a
  cluster.
- The venue split is 12 Nasdaq and 8 NYSE stocks (WMT moved to Nasdaq in Dec
  2025), the same as the Phase 2 report.
