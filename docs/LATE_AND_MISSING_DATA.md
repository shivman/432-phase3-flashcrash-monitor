# Late and missing data

Phase 3 keeps the graded alert path honest when the feed hiccups.

## Reconnect + dedupe

1. Ingest drops the WebSocket (`make disconnect` on the simulator, or a vendor
   blip on Finnhub).
2. Client reconnects and may **replay** recent trades.
3. Pipeline arms a **5-second dedupe window** from reconnect time
   (`Pipeline.OnReconnect`). Matching symbol / price / size / exchange time
   ticks are marked `is_duplicate` and do not re-fire rules.
4. Benchmark: paced replay caught **20,092 / 20,092** duplicates (see RESULTS.md).

## Missing ticks / gaps

- No tick for a symbol → no new 1 s bucket → rules simply do not evaluate that
  second (we do not invent prices).
- Session gate (live equities): outside RTH, equity rules stay off so overnight
  gaps do not spam alerts.
- Density gate: &lt; 5 trades in the trailing window → pct_drop suppressed (thin
  book / missing liquidity).

## Where to look in the demo

| Check | Command / dashboard |
|---|---|
| Force reconnect | `make disconnect` |
| Logs | `docker compose logs --since 30s ingest \| grep -iE 'reconnect\|dedupe'` |
| Health | Grafana **R5 · Pipeline Health** |
| Duplicate flags | `clean.ticks_clean.is_duplicate` (R5 table) |

## Agent layer

Late/missing handling stays on the **ingest/hot path**. The agent side layer
only annotates alerts that already fired; it does not fill gaps or fabricate
ticks.
