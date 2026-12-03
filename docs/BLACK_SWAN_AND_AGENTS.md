# Black Swan awareness and the agent side layer

## Project stance (Ali, Canvas, 22 Nov 2026)

Ali pointed the group at Nassim Taleb's *The Black Swan* (and related
interviews/reviews). For this course project:

- **Detection is enough.** We catch extreme price moves from exchange ticks.
- **We do not claim to predict Black Swans.** Rare, outlier events by definition
  sit outside the model's training story.
- **Interviews/reviews are enough** for the graded write-up; reading the full
  book is optional.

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
| `demo_simulated` | Simulator crash (Week 10 demo) |
| `tail_event` | Extreme z or very large pct_drop; Black Swan-style *awareness* |
| `needs_news_context` | Equity critical; future work could attach news |
| `suspect_fake_risk` | Reserved for stronger fake/manipulated-move heuristics |

`fake_risk` is `none` | `review` | `high`. Review means a human should check
venue quality / news before acting. That addresses Ali's concern about fake
crashes without pretending the agent can certify truth.

Every note carries the fixed Black Swan awareness sentence so graders see the
stance next to the data.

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
