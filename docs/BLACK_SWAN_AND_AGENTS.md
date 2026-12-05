# Black Swan awareness and the agent side layer

## Project stance

- **Detection is enough.** We catch extreme price moves from exchange ticks.
- **We do not predict Black Swans.** A Black Swan, in Taleb's sense, is an
  outlier with extreme impact that looks explainable only after it has happened.

## Where agents sit in our architecture

```
ticks → Go rules (hot path) → Redis alerts → Timescale serving.alerts
                                      │
                                      ▼ (async side layer)
                               agent service → serving.agent_notes → R9 / API
```

The agent process **subscribes to Redis after alerts fire**. It never invents
ticks, never replaces pct_drop / zscore / volume_spike, and never auto-trades.

## What the agent writes

| Label | Meaning |
|---|---|
| `detected_crash` | Rule engine alert on live/replay ticks |
| `demo_simulated` | Scripted demonstration crash |
| `tail_event` | Extreme z or very large pct_drop; Black Swan-style *awareness* |
| `needs_news_context` | Equity critical; future work could attach news |
| `suspect_fake_risk` | Reserved for stronger fake/manipulated-move heuristics |

`fake_risk` is `none` | `review` | `high`. Review means a human should check
venue quality and news before acting. The agent does not certify that a move
is real, and it does not trade.

Every note carries the Black Swan awareness sentence next to the alert.

## Thresholds (Phase 3 lock)

| Asset class | pct_drop warn | pct_drop critical |
|---|---|---|
| US equities | **0.5%** | **1.0%** |
| FX / crypto | 2.0% | 3.0% |

Equity ladder comes from Phase 2 EDA; FX/crypto keep the noisier market ladder.

## Late / missing data (related quality path)

Not an agent job. Owned by ingest/pipeline:

- WebSocket reconnect → **5 s dedupe window** so replayed trades do not
  double-count (`make disconnect`).
- Gaps show up on **R5 Pipeline Health** (reconnects, rejects, backpressure).
- See [`LATE_AND_MISSING_DATA.md`](LATE_AND_MISSING_DATA.md).
