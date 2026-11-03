# Phase 3 results

Measured on 3 Nov 2026 (IST) on a Linux test machine (amd64, 8 vCPU, Go
1.27.3), not on the MacBook. All runs used the simulator, not the live Finnhub
feed. Raw output is in `bench/results/`.

## Key results

| Check | Target | Result |
|---|---|---|
| Demo crash (NVDA -3.5% in 8 s) | Catch a 3% drop in 30 s | zscore critical, then pct_drop warn at 2.01% and critical at 3.00% |
| Ingest to alert latency | p95 under 250 ms | p50 0.177 ms, p95 0.250 ms, worst second 19.3 ms, 0 of 1,365 seconds over 250 ms |
| Throughput | 10,000 ticks/s | 9,948 ticks/s with 0 drops (p95 0.66 ms). 49,764 ticks/s at p95 2.43 ms |
| Database writes | Keep up with the feed | COPY 137,895 rows/s vs INSERT 7,730 rows/s (17.8x) |
| Dedupe after reconnect | No double counting | 180 replayed trades flagged. Paced test: 20,092 of 20,092 caught |
| Dashboards | 8 reports | 40 of 40 panel queries returned without error |
| Unit tests | Pass | `go vet`, `gofmt` and `go test -race` clean |

## Demo crash

| Time (IST) | Rule | Severity | Price | Value | Ingest to alert |
|---|---|---|---|---|---|
| 01:24:45.095 | zscore | critical | 187.81 | z = -7.18 | 0.206 ms |
| 01:24:46.895 | pct_drop | warn | 186.36 | 2.012% | 0.227 ms |
| 01:24:49.094 | pct_drop | critical | 184.48 | 3.002% | 0.235 ms |
| 01:25:04.194 | pct_drop | critical | 183.54 | 3.495% | 0.154 ms |

The z-score rule fired first on a single 1 s drop. pct_drop then went from
warn to critical, which the 15 s suppression allows because the severity went
up. The last row fired again after the suppression ended. Over the whole
session (about 21 minutes) there were 149,180 clean ticks, 14 alerts, 0
rejects and 0 queue drops.

## Latency

These figures come from 1,365 one-second roll-ups. They measure ingest time to
alert decision inside the process, so vendor and network delay are not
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

Seven tables in raw, clean and serving schemas. Raw data is kept 7 days, and
clean data is compressed after 1 day and kept 90 days. `make archive` wrote a
Parquet file of 15,613 rows (668 KB).

## Limits

- No live Finnhub run yet. The free tier is far below 10k/s, so throughput comes from the benchmark.
- Numbers are from the Linux test machine. Re-run `make bench` on the Mac before quoting laptop numbers.
- The Kubernetes manifests pass kubeconform (21 resources) but have not run on a cluster.
- The Compose file in the repo has not been run on the Mac yet. The test machine needed a local host-network override.
- The venue split is 12 Nasdaq and 8 NYSE stocks (WMT moved to Nasdaq in Dec 2025), the same as the Phase 2 report.
