# Results — Phase 3

All numbers below come from runs on 3 Nov 2026 (times IST) on the
development box: Linux amd64, 8 vCPU, Go 1.27.3, Docker Engine with Compose v2,
TimescaleDB 2.17.2-pg16, Redis 7, Grafana 11.3.0. **They were not measured on
the MacBook;** re-run `make bench` there before quoting laptop numbers. Raw
outputs are in `bench/results/*.json`. Every run used the bundled simulator
(`source_adapter = simulator`); no Finnhub key was used, so **live-feed
behaviour (vendor latency, real trade rates, session gating on real data)
is untested**.

## 1. Requirements check

| Phase 2 target | Result | Evidence |
|---|---|---|
| Detect a ≥ 3 % drop within the 30 s window | NVDA −3.5 %/8 s scripted crash: `pct_drop` warn at 2.01 %, critical at 3.00 % | §3 |
| Ingest → alert p95 < 250 ms | median per-second p95 0.25 ms (single mode); 0 of 1,365 seconds over 250 ms; worst 1 s p95 19.3 ms | §4 |
| 10,000 ticks/s sustained | 9,948 ticks/s, 0 drops, p95 0.66 ms; also 49,764 ticks/s, p95 2.4 ms | §5 |
| Survive reconnects without double counting | forced disconnect: 1 reconnect, 180 replayed duplicates flagged; paced control 20,092/20,092 caught | §6 |
| Raw / clean / serving zones + archive | 7 tables populated, retention + compression jobs `Success`, Parquet export | §7 |
| 8 reports | 8 provisioned dashboards, 40 panel queries run through Grafana's API with 0 errors | §8 |
| Secrets not in code | key only in git-ignored `.env` → Compose secret / k8s Secret (template is empty) | README |

## 2. Test suite

`go vet ./...` clean, `gofmt -l .` empty, `go test -race ./...` passes.

| Package | Coverage | | Package | Coverage |
|---|---|---|---|---|
| dedupe | 97.2 % | | session | 83.3 % |
| detect | 92.5 % | | sim | 79.7 % |
| ingest | 84.9 % | | config | 76.3 % |
| symbols | 73.5 % | | api | 68.1 % |
| enrich | 52.4 % | | archive | 35.6 % |

`store`, `stream`, `pipeline`, `hot`, `metrics` and `cmd` have no unit tests
(0 %). They are covered by integration tests behind the `integration` build
tag (`TestWriterRoundTrip`: idempotent migrate, COPY of all five row types
including `uuid` and `text[]`, read back through the API queries;
`TestPersistAtLeastOnce`: a failed batch is not acked and is redelivered) —
both pass against the compose stack, three runs each — and by the end-to-end
run below. The unit suite (`go vet`, `go test ./...`) also passes on the
MacBook (Go 1.27.1, darwin/arm64).

## 3. End-to-end: the scripted crash

`docker compose up -d --build` → all services healthy; `migrate` applied
001–003 and seeded 28 instruments; `enrich` geocoded the two exchanges through
Nominatim (XNAS 40.7554, −73.9852 — 151 W 42nd St; XNYS 40.7071, −74.0112 — 11 Wall St).
60 s after start the simulator dropped NVDA 3.5 % over 8 s:

| Time (IST) | Rule | Severity | Price | Value | Threshold | Ingest → alert |
|---|---|---|---|---|---|---|
| 01:24:45.095 | zscore | critical | 187.81 | z = −7.18 | 4 | 0.206 ms |
| 01:24:46.895 | pct_drop | warn | 186.36 | 2.012 % | 2 | 0.227 ms |
| 01:24:49.094 | pct_drop | critical | 184.48 | 3.002 % | 3 | 0.235 ms |
| 01:25:04.194 | pct_drop | critical | 183.54 | 3.495 % | 3 | 0.154 ms |

The z-score rule fired first (one 1 s return of −7σ), `pct_drop` escalated warn
→ critical through the suppression window as designed, and the fourth row is
a re-fire once the 15 s suppression expired with the price still 3.5 % down.
Event → alert was ≈ 93 ms, which is mostly the simulator's 100 ms frame
interval, not processing time.

After the first minute: 11,388 raw = 11,388 clean ticks, 2,566 window rows,
4 alerts, 380 latency roll-ups, 28 instruments, 4 venues. Over the whole
~21-minute session: 149,180 clean ticks, 14 alerts (all `simulator`), 0
rejects, 0 back-pressure drops, 0 `ts_quality` degraded rows.

Re-check at 01:50 IST after the final code changes: image rebuilt, all
services healthy (ingest, alert-api, simulator, Grafana health 200), invalid
API input → 400; tables at 184,985 raw / 184,956 clean ticks, 40,942 window
rows, 14 alerts, 6,363 latency roll-ups, 28 instruments, 4 venues.

## 4. Latency (live stack, single mode)

From `serving.latency_metrics` (asset_class `ALL`, 1,365 one-second roll-ups,
01:23:53–01:44:38 IST):

| Metric | Value |
|---|---|
| median of per-second p50 | 0.177 ms |
| median of per-second p95 | 0.250 ms |
| worst per-second p95 | 19.3 ms (01:33:14 IST); the five worst seconds are all 12–19 ms and fall while other tests (forced disconnect, image rebuilds, scale-out switch) were running on the same box — cause not isolated further |
| seconds with p95 > 250 ms | **0** |

The measure is ingest timestamp → alert decision inside the process, as
specified in Phase 2. It excludes vendor/network delay, which only a live run
can show (`latency_ms_event_to_alert` is stored for that).

**Scale-out mode is slower:** alerts raised through `ingest-scaleout →
ticks:shard:k → detector` measured 5–11 ms ingest → alert (AMD crash, two
runs), because of the Redis Streams hop and the producer's 10 ms batching.
Still far inside 250 ms, but the single-process path is ~30× faster; scale-out
buys horizontal capacity, not latency. Both consumer groups showed pending 0
and lag 0 afterwards.

## 5. Throughput — `flashcrash bench` (in-process, no DB)

| Scenario | Result |
|---|---|
| rules | 285 ns/tick for all three rules → 3.5 M ticks/s on one core |
| scale, 2,000 symbols × 5 tps, 10 s, 8 workers | **9,948 ticks/s**, 0 drops; p50 0.457 ms, p95 0.659 ms, worst-second p95 0.748 ms; 19,259 window rows |
| scale, 5,000 symbols × 10 tps | **49,764 ticks/s**, 0 drops; p50 1.5 ms, p95 2.43 ms, worst-second p95 5.66 ms |
| store: COPY vs INSERT (TimescaleDB) | COPY 137,895 rows/s (36 ms per 5,000-row batch) vs row INSERT 7,730 rows/s — **17.8×** |

The 10 k/s target is met with ~5× headroom in the pipeline; the database side
sustains ~138 k rows/s with COPY, so persistence is not the bottleneck at the
target rate. The load generator sends at exactly the target rate, so "achieved"
is the offered load, not a ceiling.

### Python baseline (honest comparison)

`bench/python_baseline.py` implements only `pct_drop` (monotonic deque
trailing max) in pure CPython 3.13.5 on the same 2 M-tick, 100-symbol stream:
**334 ns/tick, 2.99 M ticks/s**. Go does all three rules in 285 ns/tick, so
per rule per core Go is roughly 3× faster, *not* the orders of magnitude often
quoted; a single-rule Python detector would meet 10 k ticks/s on one core.
The reasons we keep Go are elsewhere: (1) one process runs 8 parallel workers
with no GIL (≈ 50 k ticks/s at 2.4 ms p95 above), (2) predictable tail latency
under bursts (§6), (3) a single static binary in a distroless image for every
service.

## 6. Reconnects, bursts and dedupe

**Forced disconnect (live stack, `POST /disconnect`):** 1 reconnect, wait 330 ms,
180 replayed trades flagged `is_duplicate = true` in `clean.ticks_clean` and
excluded from detection. Replayed trades from inside the gap were never
received the first time, so they pass through — correct.

**Thundering herd (`bench -run herd`, 2,000 symbols):**

| Metric | Value |
|---|---|
| 50,000-trade burst drained | 28 ms (1.73 M ticks/s) |
| coalesced by back-pressure | 26,747 (oldest tick per symbol replaced by newest) |
| worst-second p95 during burst | 27 ms |
| replay of 10,000 burst ticks | 1,000 caught, 9,000 passed (varies 1,000–6,248 between runs) |
| **paced control:** 2 s of fresh trades sent paced, then reconnect and replay them all | **20,092 / 20,092 caught, 0 passed, 0 paced drops** |

Why the burst replay "passes" most ticks: during the burst the ingress
coalesced 26,747 ticks, so most replayed ticks were never seen and are, from
the detector's view, new information. Dedupe can only catch what it saw; the
paced control shows it catches everything it saw. The variable burst figure
depends on goroutine scheduling in the coalescing step.

## 7. Storage, retention, archive

* 7 tables in three schemas; `ticks_raw`, `ticks_clean`, `symbol_window_stats`,
  `latency_metrics` are hypertables; `alerts` is a plain table (low volume, UUID key).
* `make retention`: raw 7-day retention, clean compression after 1 day and
  90-day retention — all TimescaleDB jobs reported `Success`.
* `make archive`: `data/archive/ticks_clean/date=2026-11-02/part-0000.parquet`,
  15,613 rows, 668 KB (the UTC day had just started when it ran).

## 8. Reports

All 8 dashboards provision automatically. A script ran every panel query
(40) through Grafana's `/api/ds/query`: 40 OK, 0 errors. Screenshots of all eight
(R1–R8) from the verified run are in `docs/screenshots/`. R4 and R6 show two
short throughput dips and a second NVDA crash at ≈ 01:44 IST: those are the
scale-out test (switching ingest processes restarted the simulator, whose
60 s scripted crash then fired again). R8 uses the
OpenStreetMap tile server (the Grafana default Carto basemap asked for an API key).

## 9. Known limitations and deviations

* **No live-feed run.** Needs a Finnhub key; free-tier trade volume is far
  below 10 k/s, so the throughput claim rests on the synthetic benchmark.
* **Benchmarks are from the box, not the Mac.** Apple-silicon numbers will differ.
* **Kubernetes manifests are schema-validated (kubeconform, 21 resources
  valid) but were not applied to a cluster** — the build box has no cluster.
* **Box-only Docker networking.** The box's Docker daemon has no iptables, so
  the verified runs used a local override with host networking (not shipped).
  The shipped `docker-compose.yml` uses the normal bridge network, which Docker
  Desktop provides; it has not been run on the Mac yet.
* **Venue split differs from the Phase 2 PDF.** The code lists 12 Nasdaq
  (XNAS) / 8 NYSE (XNYS) equities because WMT is listed on Nasdaq (it moved
  from NYSE in December 2025); the Phase 2 document says 11 / 9. One line in
  `internal/symbols/symbols.go` changes it if the document should win.
* **Event → alert latency in the demo is dominated by the simulator's 100 ms frame.**
* **Herd replay catch rate varies** between runs (explained in §6).
