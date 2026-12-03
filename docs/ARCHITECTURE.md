# As-built architecture (Phase 3)

This matches what ships in `Project_Phase_3_Group3.zip`. The Phase 2 report
described the same hybrid lambda-style design; Phase 3 implements US equities,
FX, and crypto on one pipeline.

## Data path

```
Finnhub WS (optional) ─┐
Simulator (default)  ──┼─► ingest ─► bounded channel (20k)
Reference / Nominatim ─┘              │
                                      ▼
                         8 workers  hash(symbol) % 8
                         dedupe · band · detector (3 rules)
                                      │
                    ┌─────────────────┴─────────────────┐
                    ▼                                   ▼
              Redis (hot)                     TimescaleDB (cold)
              price / window / alerts         raw · clean · serving
                                                    │
                                                    ▼
                                              Parquet archive
                                                    │
                                                    ▼
                                         Grafana R1-R9 (+ alert API)
                                                    ▲
                         Redis alerts ──► agent (side) ──► serving.agent_notes
```

## Why this shape

| Layer | Job | Why not something else |
|---|---|---|
| Go ingest + 8 workers | Concurrency and rule evaluation in process | Python alone is ~3× slower per rule; Kafka is overkill for 28 symbols |
| Redis | Sub-ms live price / window / pub-sub | Warehouse round-trips would miss the 250 ms bar |
| TimescaleDB | SQL history, latency roll-ups, EDA | Redis is not for multi-day reports |
| Parquet | Cheap replay of long sessions | Not a query store |
| Agent service | Post-alert Black Swan / fake-risk notes | Must not sit on the detect hot path |
| Grafana | Nine graded reports (R9 = agent notes) | Avoids a second custom UI |

## Rules (locked)

- **pct_drop** (primary): equities ≥**0.5%** warn / ≥**1.0%** critical; FX/crypto ≥**2%** / ≥**3%** (30 s high)  
- **zscore** (confirm / persist): |z| ≥ 3 with active pct_drop or lasting 3 s  
- **volume_spike** (info): ≥4× prior-10 median and ≥2× same-minute baseline  

Gates: ≥5 trades in window; 15 s same-symbol/rule silence (severity can escalate);
equity rules off outside the session in live mode.

## Demo path (no API key)

1. `make up` starts Compose; ingest uses the simulator; **agent** listens for alerts.  
2. After ~60 s, NVDA falls **3.5% in 8 s**.  
3. R7 / R2 show z-score then pct_drop warn → critical; ingest→alert &lt; 1 ms in-process.  
4. R9 / `GET /api/v1/agent-notes` show `demo_simulated` notes (Black Swan awareness text).  
5. `make disconnect` exercises reconnect dedupe; `make archive` writes Parquet.

See also [`BLACK_SWAN_AND_AGENTS.md`](BLACK_SWAN_AND_AGENTS.md) and
[`LATE_AND_MISSING_DATA.md`](LATE_AND_MISSING_DATA.md).

## Scale-out (optional)

Compose profile `scaleout` and `k8s/` put Redis Streams between ingest and
sharded detector pods. Same images as Compose. Not required for the week 10 demo.
