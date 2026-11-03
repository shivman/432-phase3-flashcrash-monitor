# Phase 3 results

All numbers here are from runs on 3 Nov 2026 (IST) on a Linux test machine
(amd64, 8 vCPU) with Go 1.27.3, Docker Compose v2, TimescaleDB 2.17.2-pg16,
Redis 7 and Grafana 11.3.0. They were not measured on the MacBook, so re-run
`make bench` there before quoting laptop numbers. Raw output is in
`bench/results/*.json`.

Every run used the simulator (`source_adapter = simulator`). No Finnhub key
was used, so we have not tested the live feed: vendor latency, real trade
rates and session gating on real data.

## 1. Targets from Phase 2

| Target | Result | Section |
|---|---|---|
| Catch a 3% drop within the 30 s window | Scripted NVDA drop of 3.5% in 8 s: `pct_drop` warn at 2.01%, critical at 3.00% | 3 |
| p95 ingest to alert under 250 ms | Median per-second p95 0.25 ms. 0 of 1,365 seconds over 250 ms. Worst second 19.3 ms | 4 |
| 10,000 ticks/s | 9,948 ticks/s, 0 drops, p95 0.66 ms. Also 49,764 ticks/s at p95 2.4 ms | 5 |
| No double counting after reconnects | Forced disconnect: 1 reconnect, 180 replayed trades flagged. Paced test caught 20,092 of 20,092 | 6 |
| Raw, clean and serving zones plus archive | 7 tables filled, retention and compression jobs ran, Parquet export works | 7 |
| 8 reports | 8 dashboards, 40 panel queries run through Grafana's API with 0 errors | 8 |
| No secrets in code | Key only in the git-ignored `.env`, passed as a Compose secret or Kubernetes Secret. The template is empty | README |

## 2. Tests

`go vet ./...` is clean, `gofmt -l .` prints nothing, and `go test -race ./...` passes.

| Package | Coverage | Package | Coverage |
|---|---|---|---|
| dedupe | 97.2% | session | 83.3% |
| detect | 92.5% | sim | 79.7% |
| ingest | 84.9% | config | 76.3% |
| symbols | 73.5% | api | 68.1% |
| enrich | 52.4% | archive | 35.6% |

`store`, `stream`, `pipeline`, `hot`, `metrics` and `cmd` have no unit tests.
They are covered by integration tests (build tag `integration`) and by the
end-to-end run below. `TestWriterRoundTrip` runs migrate twice, COPYs all five
row types (including `uuid` and `text[]`) and reads them back through the API
queries. `TestPersistAtLeastOnce` checks that a failed batch is not acked and
comes back. Both passed against the Compose stack, three runs each. The unit
tests also pass on the MacBook (Go 1.27.1, darwin/arm64).

## 3. The scripted crash

`docker compose up -d --build` brought every service up healthy. `migrate`
applied 001 to 003 and loaded 28 instruments. `enrich` geocoded both exchanges
with Nominatim: XNAS at 40.7554, -73.9852 (151 W 42nd St) and XNYS at 40.7071,
-74.0112 (11 Wall St). 60 s after start the simulator dropped NVDA 3.5% over 8 s:

| Time (IST) | Rule | Severity | Price | Value | Threshold | Ingest to alert |
|---|---|---|---|---|---|---|
| 01:24:45.095 | zscore | critical | 187.81 | z = -7.18 | 4 | 0.206 ms |
| 01:24:46.895 | pct_drop | warn | 186.36 | 2.012% | 2 | 0.227 ms |
| 01:24:49.094 | pct_drop | critical | 184.48 | 3.002% | 3 | 0.235 ms |
| 01:25:04.194 | pct_drop | critical | 183.54 | 3.495% | 3 | 0.154 ms |

The z-score rule fired first, on a single 1 s return of about -7 sigma. Then
`pct_drop` went from warn to critical inside the suppression window, which is
allowed because the severity went up. The fourth row fired again after the
15 s suppression ended with the price still 3.5% down. From the trade's own
time to the alert was about 93 ms, and most of that is the simulator's 100 ms
frame interval, not our processing.

After the first minute there were 11,388 raw and 11,388 clean ticks, 2,566
window rows, 4 alerts, 380 latency roll-ups, 28 instruments and 4 venues.
Over the whole session (about 21 minutes): 149,180 clean ticks, 14 alerts
(all from the simulator), 0 rejects, 0 queue drops and 0 rows with degraded
timestamps.

We checked again at 01:50 IST after the last code changes. The image was
rebuilt, all services were healthy (ingest, alert-api, simulator, Grafana
returned 200) and bad API input returned 400. Tables then held 184,985 raw and
184,956 clean ticks, 40,942 window rows, 14 alerts, 6,363 latency roll-ups,
28 instruments and 4 venues.

## 4. Latency (single process)

From `serving.latency_metrics`, asset class `ALL`, 1,365 one-second roll-ups
between 01:23:53 and 01:44:38 IST:

| Metric | Value |
|---|---|
| Median of per-second p50 | 0.177 ms |
| Median of per-second p95 | 0.250 ms |
| Worst per-second p95 | 19.3 ms at 01:33:14 IST |
| Seconds with p95 over 250 ms | 0 |

The five worst seconds were all 12 to 19 ms. They happened while other tests
were running on the same machine (forced disconnect, image rebuilds, the
scale-out switch). We did not dig further into the cause.

This measures ingest timestamp to alert decision inside the process, as the
Phase 2 design defined it. It leaves out vendor and network delay, which only
a live run can show. `latency_ms_event_to_alert` is stored for that.

Scale-out mode is slower. Alerts that went through `ingest-scaleout`, then
`ticks:shard:k`, then a detector took 5 to 11 ms (AMD crash, two runs). That
comes from the extra Redis Streams hop and the producer's 10 ms batching. It
is still far under 250 ms, but the single process is about 30x faster.
Scale-out gives more capacity, not lower latency. Both consumer groups showed
0 pending and 0 lag afterwards.

## 5. Throughput (`flashcrash bench`, in process, no database)

| Test | Result |
|---|---|
| Rules only | 285 ns per tick for all three rules, about 3.5 M ticks/s on one core |
| 2,000 symbols x 5 tps, 10 s, 8 workers | 9,948 ticks/s, 0 drops. p50 0.457 ms, p95 0.659 ms, worst-second p95 0.748 ms. 19,259 window rows |
| 5,000 symbols x 10 tps | 49,764 ticks/s, 0 drops. p50 1.5 ms, p95 2.43 ms, worst-second p95 5.66 ms |
| COPY vs INSERT into TimescaleDB | COPY 137,895 rows/s (36 ms per 5,000-row batch), single-row INSERT 7,730 rows/s. COPY is 17.8x faster |

So the 10k/s target is met with about 5x headroom, and with COPY the database
takes about 138k rows/s, so it is not the bottleneck. The load generator sends
at exactly the target rate, so these figures are the load we offered, not the
maximum.

### Python baseline

`bench/python_baseline.py` only does `pct_drop` (a deque for the trailing max)
in plain CPython 3.13.5, on the same 2 M-tick, 100-symbol stream. It ran at
334 ns per tick, 2.99 M ticks/s. Go runs all three rules in 285 ns per tick,
so per rule per core Go is about 3x faster. That is a lot less than people
often claim, and a one-rule Python detector could handle 10k ticks/s on one
core. We still use Go because one process runs 8 workers in parallel with no
GIL (about 50k ticks/s at 2.4 ms p95), tail latency stays steady under bursts
(section 6), and every service is one static binary in a small image.

## 6. Reconnects, bursts and dedupe

Forced disconnect on the running stack (`POST /disconnect`): 1 reconnect after
330 ms, and 180 replayed trades were flagged `is_duplicate = true` in
`clean.ticks_clean` and skipped by the rules. Trades from inside the gap were
never received the first time, so they pass through, which is what we want.

Burst test (`bench -run herd`, 2,000 symbols):

| Metric | Value |
|---|---|
| Time to drain a 50,000-trade burst | 28 ms (1.73 M ticks/s) |
| Ticks merged when the queue was full | 26,747 (older tick replaced by the newest for that symbol) |
| Worst-second p95 during the burst | 27 ms |
| Replay of 10,000 burst ticks | 1,000 caught, 9,000 passed (varied from 1,000 to 6,248 across runs) |
| Paced test: 2 s of trades sent at a normal pace, then reconnect and replay all of them | 20,092 of 20,092 caught, 0 passed, 0 drops |

Most burst replays pass because the queue merged 26,747 ticks during the
burst, so the detector never saw them and they count as new. Dedupe can only
catch what it has seen, and the paced test shows it catches all of that. The
burst number changes between runs because it depends on goroutine scheduling
while ticks are merged.

## 7. Storage, retention and archive

- 7 tables in three schemas. `ticks_raw`, `ticks_clean`, `symbol_window_stats` and `latency_metrics` are hypertables. `alerts` is a normal table (low volume, UUID key).
- `make retention`: raw kept 7 days, clean compressed after 1 day and kept 90 days. All TimescaleDB jobs reported `Success`.
- `make archive` wrote `data/archive/ticks_clean/date=2026-11-02/part-0000.parquet` with 15,613 rows, 668 KB (the UTC day had only just started).

## 8. Reports

All 8 dashboards load automatically. We ran every panel query (40) through
Grafana's `/api/ds/query`: 40 OK, 0 errors. Screenshots of R1 to R8 are in
`docs/screenshots/`. R4 and R6 show two short dips in throughput and a second
NVDA crash at about 01:44 IST. Those came from the scale-out test: switching
ingest processes restarted the simulator, so its 60 s scripted crash fired
again. R8 uses the OpenStreetMap tile server because Grafana's default Carto
map asked for an API key.

## 9. Limits

- No live-feed run yet. That needs a Finnhub key, and free-tier volume is far below 10k/s, so the throughput numbers come from the synthetic benchmark.
- Benchmarks are from the Linux test machine, not the Mac. Apple silicon numbers will be different.
- The Kubernetes manifests pass schema checks (kubeconform, 21 resources) but have not been applied to a cluster.
- Docker on the test machine had no iptables, so those runs used a local host-network override that is not in the repo. The `docker-compose.yml` in the repo uses the normal bridge network that Docker Desktop provides. It has not been run on the Mac yet.
- Venue split: the code has 12 Nasdaq (XNAS) and 8 NYSE (XNYS) stocks, because WMT moved from NYSE to Nasdaq in December 2025. The Phase 2 report uses the same split.
- In the demo, trade-time to alert latency is mostly the simulator's 100 ms frame.
- The burst replay catch rate changes between runs (see section 6).
