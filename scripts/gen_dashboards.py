#!/usr/bin/env python3
"""Generate Grafana dashboards R1-R9 for the Flash Crash Monitor.

Run `python3 scripts/gen_dashboards.py` after editing; the JSON in
grafana/dashboards/ is what Grafana provisions. Standard library only.
"""
import json
import os

PG = {"type": "grafana-postgresql-datasource", "uid": "flashcrash-pg"}
RD = {"type": "redis-datasource", "uid": "flashcrash-redis"}
OUT = os.path.join(os.path.dirname(__file__), "..", "grafana", "dashboards")

_id = 0


def nid():
    global _id
    _id += 1
    return _id


def sql(q, fmt="table", ref="A"):
    return {"refId": ref, "datasource": PG, "editorMode": "code", "rawQuery": True,
            "format": fmt, "rawSql": " ".join(q.split())}


def panel(title, kind, targets, x, y, w, h, desc="", unit=None, overrides=None, options=None,
          custom=None, thresholds=None, transformations=None, ds=PG, decimals=None):
    defaults = {}
    if decimals is not None:
        defaults["decimals"] = decimals
    if unit:
        defaults["unit"] = unit
    if custom:
        defaults["custom"] = custom
    if thresholds:
        defaults["thresholds"] = {"mode": "absolute", "steps": thresholds}
    p = {"id": nid(), "title": title, "type": kind, "datasource": ds, "description": desc,
         "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": targets,
         "fieldConfig": {"defaults": defaults, "overrides": overrides or []},
         "options": options or {}}
    if transformations:
        p["transformations"] = transformations
    return p


def green_red(warn, crit):
    return [{"color": "green", "value": None}, {"color": "orange", "value": warn},
            {"color": "red", "value": crit}]


def market_var():
    """First dropdown. The symbol list below it is limited to this market."""
    options = [
        {"selected": True, "text": "Stocks", "value": "equity"},
        {"selected": False, "text": "Forex", "value": "fx"},
        {"selected": False, "text": "Crypto", "value": "crypto"},
    ]
    query = "Stocks : equity,Forex : fx,Crypto : crypto"
    return {
        "name": "market", "label": "Market", "type": "custom", "query": query,
        "definition": query, "options": options,
        "current": {"selected": True, "text": "Stocks", "value": "equity"},
        "includeAll": False, "multi": False, "hide": 0,
    }


def symbol_var():
    q = ("SELECT symbol FROM clean.instrument_ref "
         "WHERE active AND asset_class = '$market' ORDER BY symbol")
    return {
        "name": "symbol", "label": "Symbol", "type": "query", "datasource": PG,
        "query": q, "definition": q,
        "current": {"text": "NVDA", "value": "NVDA"},
        "refresh": 1, "includeAll": False, "multi": False, "sort": 1,
    }


def text_panel(title, markdown, x, y, w, h):
    return {
        "id": nid(), "title": title, "type": "text",
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "options": {"mode": "markdown", "content": markdown},
    }


R1_GUIDE = (
    "**Pick a market, then a symbol.**\n\n"
    "Stocks shows only the US names. Forex shows only the currency pairs. "
    "Crypto shows only Bitcoin and Ethereum. The table under the chart follows the same choice.\n\n"
    "The price line is the tape. The card on the right is the same name in Redis. "
    "To watch a scripted fall, open **R7 · Demo Crash Report**."
)

R7_GUIDE = (
    "**This is the crash simulator.** It does not wait for a real crash, and the fall you see is not a real market crash.\n\n"
    "1. Set **Market**. The symbol list then shows only that market.\n"
    "2. Set **Symbol**. The usual stock is NVDA. Forex uses names such as EURUSD. Crypto uses BTCUSDT or ETHUSDT.\n"
    "3. Run the fall for the symbol you picked. On the live board:\n\n"
    "`curl -s -X POST \"http://127.0.0.1:8092/crash?symbol=${symbol}\"`\n\n"
    "On the built-in simulator, when the live bridge is not running:\n\n"
    "`make demo-crash SYMBOL=${symbol}`\n\n"
    "4. The chosen name falls **3.5% over 8 seconds**. Trade size is larger during the fall. Every other name stays on its normal tape.\n"
    "5. Read the chart, then the table from the oldest row.\n\n"
    "**What an alert means.** Stocks warn at 0.5% below the 30-second high and go critical at 1%. "
    "Forex and crypto warn at 2% and go critical at 3%. A volume spike is information, not the crash rule. "
    "Ingest-to-alert is the clock inside this process. The trip from the exchange is not in that number. "
    "Because the fall is scripted, the note on R9 says `demo_simulated`."
)


def dashboard(uid, title, panels, refresh="5s", time_from="now-15m", variables=None,
              annotations=None, desc=""):
    return {
        "uid": uid, "title": title, "description": desc, "tags": ["flashcrash", "msds432"],
        "timezone": "browser", "schemaVersion": 39, "version": 1, "editable": True,
        "refresh": refresh, "time": {"from": time_from, "to": "now"},
        "timepicker": {"refresh_intervals": ["1s", "5s", "10s", "30s", "1m", "5m"]},
        "templating": {"list": variables or []},
        "annotations": {"list": [{
            "builtIn": 1, "datasource": {"type": "grafana", "uid": "-- Grafana --"}, "enable": True,
            "hide": True, "iconColor": "rgba(0, 211, 255, 1)", "name": "Annotations & Alerts",
            "type": "dashboard"}] + (annotations or [])},
        "links": [{"title": "Flash Crash Monitor", "type": "dashboards", "tags": ["flashcrash"],
                   "asDropdown": True}],
        "panels": panels,
    }


ALERT_ANNOTATION = {
    "name": "Alerts", "enable": True, "iconColor": "red", "datasource": PG,
    "target": sql("""SELECT alert_ts AS time, rule_id || ' ' || severity || ' @ ' || round(trigger_price::numeric, 2)
                     AS text, severity AS tags FROM serving.alerts
                     WHERE symbol = '$symbol' AND $__timeFilter(alert_ts) ORDER BY alert_ts"""),
}

dashboards = {}

# ---------------------------------------------------------------- R1
dashboards["r1-live-price-board"] = dashboard(
    "fcm-r1", "R1 · Live Price Board", refresh="1s", time_from="now-5m",
    variables=[market_var(), symbol_var()], annotations=[ALERT_ANNOTATION],
    desc="Speed layer view: last trade per symbol (Redis price:* hashes) and the $symbol tape.",
    panels=[
        text_panel("How to use this board", R1_GUIDE, 0, 0, 24, 4),
        panel("$symbol trade price (clean.ticks_clean)", "timeseries",
              [sql("""SELECT exchange_ts AS time, price AS "$symbol" FROM clean.ticks_clean
                      WHERE symbol = '$symbol' AND NOT is_duplicate AND $__timeFilter(exchange_ts)
                      ORDER BY 1""", "time_series")], 0, 4, 16, 10, unit="currencyUSD", decimals=2,
              custom={"lineWidth": 2, "showPoints": "never", "spanNulls": True},
              desc="Red markers are alerts on this symbol."),
        panel("$symbol live hash (Redis HGETALL price:$symbol)", "table",
              [{"refId": "A", "datasource": RD, "type": "command", "command": "hgetall",
                "keyName": "price:$symbol", "query": ""}], 16, 4, 8, 10, ds=RD,
              desc="Read straight from the Redis speed layer, no database round-trip."),
        panel("Last price, all instruments", "table",
              [sql("""SELECT DISTINCT ON (c.symbol) c.symbol, c.asset_class, c.venue, c.price,
                      c.size, c.exchange_ts AS last_trade,
                      round(extract(epoch FROM now() - c.ingest_ts)::numeric, 1) AS age_s,
                      w.pct_change AS pct_vs_30s_high
                      FROM clean.ticks_clean c
                      LEFT JOIN LATERAL (SELECT pct_change FROM clean.symbol_window_stats s
                         WHERE s.symbol = c.symbol ORDER BY window_end_ts DESC LIMIT 1) w ON true
                      WHERE c.ingest_ts > now() - interval '2 minutes' AND NOT c.is_duplicate
                        AND c.asset_class = '$market'
                      ORDER BY c.symbol, c.exchange_ts DESC""")], 0, 14, 24, 24,
              overrides=[{"matcher": {"id": "byName", "options": "pct_vs_30s_high"},
                          "properties": [{"id": "unit", "value": "percent"},
                                         {"id": "custom.cellOptions", "value": {"type": "color-background"}},
                                         {"id": "thresholds", "value": {"mode": "absolute", "steps": [
                                             {"color": "red", "value": None}, {"color": "orange", "value": -3},
                                             {"color": "transparent", "value": -2}]}}]}],
              desc="pct_vs_30s_high is the pct_drop rule input (negative = below trailing high)."),
    ])

# ---------------------------------------------------------------- R2
dashboards["r2-alert-feed"] = dashboard(
    "fcm-r2", "R2 · Alert Feed", refresh="1s", time_from="now-1h",
    desc="Every alert written to serving.alerts (the API also streams them over SSE).",
    panels=[
        panel("Critical", "stat", [sql("""SELECT count(*) FROM serving.alerts WHERE severity='critical'
                                           AND $__timeFilter(alert_ts)""")], 0, 0, 6, 4,
              thresholds=green_red(1, 1)),
        panel("Warn", "stat", [sql("""SELECT count(*) FROM serving.alerts WHERE severity='warn'
                                       AND $__timeFilter(alert_ts)""")], 6, 0, 6, 4,
              thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 1}]),
        panel("Info (volume spikes)", "stat", [sql("""SELECT count(*) FROM serving.alerts
                                       WHERE severity='info' AND $__timeFilter(alert_ts)""")], 12, 0, 6, 4),
        panel("Median ingest→alert (ms)", "stat", [sql("""SELECT percentile_cont(0.5) WITHIN GROUP
                (ORDER BY latency_ms_ingest_to_alert) FROM serving.alerts WHERE $__timeFilter(alert_ts)""")],
              18, 0, 6, 4, unit="ms", thresholds=green_red(100, 250)),
        panel("Alert feed (newest first)", "table",
              [sql("""SELECT a.alert_ts AS "time", a.symbol, a.asset_class, i.venue_code AS venue,
                      a.rule_id, a.severity, round(a.trigger_price::numeric, 4) AS price,
                      round(a.metric_value::numeric, 3) AS value, a.threshold,
                      round(a.latency_ms_ingest_to_alert::numeric, 3) AS ingest_to_alert_ms,
                      round(a.latency_ms_event_to_alert::numeric, 1) AS event_to_alert_ms, a.source_adapter
                      FROM serving.alerts a LEFT JOIN clean.instrument_ref i USING (symbol)
                      WHERE $__timeFilter(a.alert_ts) ORDER BY a.alert_ts DESC LIMIT 500""")], 0, 4, 24, 13,
              overrides=[{"matcher": {"id": "byName", "options": "severity"},
                          "properties": [{"id": "custom.cellOptions", "value": {"type": "color-text"}},
                                         {"id": "mappings", "value": [{"type": "value", "options": {
                                             "critical": {"color": "red", "index": 0},
                                             "warn": {"color": "orange", "index": 1},
                                             "info": {"color": "blue", "index": 2}}}]}]}]),
        panel("Alerts per minute by rule", "timeseries",
              [sql("""SELECT $__timeGroupAlias(alert_ts, '1m'), rule_id AS metric, count(*) AS value
                      FROM serving.alerts WHERE $__timeFilter(alert_ts) GROUP BY 1, 2 ORDER BY 1""",
                   "time_series")], 0, 17, 24, 8,
              custom={"drawStyle": "bars", "stacking": {"mode": "normal"}, "fillOpacity": 80}),
    ])

# ---------------------------------------------------------------- R3
dashboards["r3-latency"] = dashboard(
    "fcm-r3", "R3 · Latency (p50 / p95)", time_from="now-15m",
    desc="Ingest-to-decision latency per second (serving.latency_metrics). Target p95 < 250 ms, stretch < 100 ms.",
    panels=[
        panel("p95 now (last 1 min, ALL)", "stat",
              [sql("""SELECT max(p95_latency_ms) FROM serving.latency_metrics WHERE asset_class='ALL'
                      AND metric_ts > now() - interval '1 minute'""")], 0, 0, 6, 5, unit="ms",
              thresholds=green_red(100, 250), desc="Worst per-second p95 in the last minute."),
        panel("p50 now (last 1 min, ALL)", "stat",
              [sql("""SELECT avg(p50_latency_ms) FROM serving.latency_metrics WHERE asset_class='ALL'
                      AND metric_ts > now() - interval '1 minute'""")], 6, 0, 6, 5, unit="ms",
              thresholds=green_red(100, 250)),
        panel("Seconds over 250 ms target (range)", "stat",
              [sql("""SELECT count(*) FILTER (WHERE p95_latency_ms > 250) FROM serving.latency_metrics
                      WHERE asset_class='ALL' AND $__timeFilter(metric_ts)""")], 12, 0, 6, 5,
              thresholds=green_red(1, 1)),
        panel("Alert decision latency p95 (range)", "stat",
              [sql("""SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms_ingest_to_alert)
                      FROM serving.alerts WHERE $__timeFilter(alert_ts)""")], 18, 0, 6, 5, unit="ms",
              thresholds=green_red(100, 250)),
        panel("Ingest → decision latency, ALL", "timeseries",
              [sql("""SELECT metric_ts AS time, p50_latency_ms AS p50, p95_latency_ms AS p95
                      FROM serving.latency_metrics WHERE asset_class='ALL' AND $__timeFilter(metric_ts)
                      ORDER BY 1""", "time_series")], 0, 5, 24, 9, unit="ms",
              custom={"thresholdsStyle": {"mode": "line+area"}, "showPoints": "never"},
              thresholds=green_red(100, 250)),
        panel("p95 by asset class", "timeseries",
              [sql("""SELECT metric_ts AS time, asset_class AS metric, p95_latency_ms AS value
                      FROM serving.latency_metrics WHERE asset_class <> 'ALL' AND $__timeFilter(metric_ts)
                      ORDER BY 1""", "time_series")], 0, 14, 24, 8, unit="ms",
              custom={"showPoints": "never"}),
    ])

# ---------------------------------------------------------------- R4
dashboards["r4-throughput"] = dashboard(
    "fcm-r4", "R4 · Throughput", time_from="now-15m",
    desc="Accepted ticks per second by asset class, plus back-pressure drops when the ingress queue fills.",
    panels=[
        panel("Ticks/s now (ALL)", "stat",
              [sql("""SELECT ticks_per_sec FROM serving.latency_metrics WHERE asset_class='ALL'
                      ORDER BY metric_ts DESC LIMIT 1""")], 0, 0, 6, 5, unit="short"),
        panel("Peak ticks/s (range)", "stat",
              [sql("""SELECT max(ticks_per_sec) FROM serving.latency_metrics WHERE asset_class='ALL'
                      AND $__timeFilter(metric_ts)""")], 6, 0, 6, 5),
        panel("Ticks stored (range)", "stat",
              [sql("""SELECT count(*) FROM clean.ticks_clean WHERE $__timeFilter(ingest_ts)""")],
              12, 0, 6, 5),
        panel("Back-pressure drops (range)", "stat",
              [sql("""SELECT coalesce(sum(drops_backpressure), 0) FROM serving.latency_metrics
                      WHERE asset_class='ALL' AND $__timeFilter(metric_ts)""")],
              18, 0, 6, 5,
              desc="Ticks coalesced when the 20k ingress channel was full (also on Prometheus flashcrash_ingress_depth).",
              thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 1}]),
        panel("Ticks/s by asset class (stacked)", "timeseries",
              [sql("""SELECT metric_ts AS time, asset_class AS metric, ticks_per_sec AS value
                      FROM serving.latency_metrics WHERE asset_class <> 'ALL' AND $__timeFilter(metric_ts)
                      ORDER BY 1""", "time_series")], 0, 5, 24, 10, unit="short",
              custom={"stacking": {"mode": "normal"}, "fillOpacity": 40, "showPoints": "never"}),
        panel("Ticks per minute by symbol (top 15, range)", "barchart",
              [sql("""SELECT symbol, count(*) / greatest(1, extract(epoch FROM ($__timeTo()::timestamptz
                      - $__timeFrom()::timestamptz)) / 60)::numeric(10,1) AS ticks_per_min
                      FROM clean.ticks_clean WHERE $__timeFilter(ingest_ts) GROUP BY 1
                      ORDER BY 2 DESC LIMIT 15""")], 0, 15, 24, 9,
              options={"orientation": "horizontal", "xField": "symbol"}),
    ])

# ---------------------------------------------------------------- R5
dashboards["r5-health"] = dashboard(
    "fcm-r5", "R5 · Health", refresh="10s", time_from="now-1h",
    desc="Feed and pipeline health: rejects, back-pressure drops, reconnects, freshness.",
    panels=[
        panel("Rejects (range)", "stat",
              [sql("""SELECT coalesce(sum(rejects), 0) FROM serving.latency_metrics WHERE asset_class='ALL'
                      AND $__timeFilter(metric_ts)""")], 0, 0, 6, 5,
              thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 1}]),
        panel("Back-pressure drops (range)", "stat",
              [sql("""SELECT coalesce(sum(drops_backpressure), 0) FROM serving.latency_metrics
                      WHERE asset_class='ALL' AND $__timeFilter(metric_ts)""")], 6, 0, 6, 5,
              thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 1}]),
        panel("Reconnects (range)", "stat",
              [sql("""SELECT coalesce(sum(reconnects), 0) FROM serving.latency_metrics WHERE asset_class='ALL'
                      AND $__timeFilter(metric_ts)""")], 12, 0, 6, 5,
              thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 1}]),
        panel("Reconnect replays dropped (range)", "stat",
              [sql("""SELECT count(*) FROM clean.ticks_clean WHERE is_duplicate AND $__timeFilter(ingest_ts)""")],
              18, 0, 6, 5, desc="Ticks flagged is_duplicate by the 5 s post-reconnect filter."),
        panel("Seconds since last tick, by asset class", "bargauge",
              [sql("""SELECT asset_class, extract(epoch FROM now() - max(ingest_ts)) AS seconds
                      FROM clean.ticks_clean WHERE ingest_ts > now() - interval '1 day'
                      GROUP BY 1 ORDER BY 1""")], 0, 5, 12, 7, unit="s",
              thresholds=green_red(5, 30), options={"orientation": "horizontal", "displayMode": "basic"},
              desc="Equities go quiet outside the NYSE/Nasdaq session in live mode; that is expected."),
        panel("Timestamp quality (range)", "piechart",
              [sql("""SELECT ts_quality AS metric, count(*) AS value FROM clean.ticks_clean
                      WHERE $__timeFilter(ingest_ts) GROUP BY 1""")], 12, 5, 12, 7,
              options={"reduceOptions": {"values": True, "calcs": ["lastNotNull"]},
                       "pieType": "donut", "legend": {"displayMode": "table", "placement": "right",
                                                      "values": ["value", "percent"]}}),
        panel("Rejects, drops and reconnects per minute", "timeseries",
              [sql("""SELECT $__timeGroupAlias(metric_ts, '1m'), sum(rejects) AS rejects,
                      sum(drops_backpressure) AS drops, sum(reconnects) AS reconnects
                      FROM serving.latency_metrics WHERE asset_class='ALL' AND $__timeFilter(metric_ts)
                      GROUP BY 1 ORDER BY 1""", "time_series")], 0, 12, 24, 8,
              custom={"drawStyle": "bars", "fillOpacity": 70}),
    ])

# ---------------------------------------------------------------- R6
dashboards["r6-session-eda"] = dashboard(
    "fcm-r6", "R6 · Session EDA", refresh="1m", time_from="now-1h",
    variables=[market_var(), symbol_var()],
    desc="Exploratory charts over clean.ticks_clean and clean.symbol_window_stats (batch view).",
    panels=[
        panel("$symbol: last price and % vs trailing 30 s high", "timeseries",
              [sql("""SELECT window_end_ts AS time, last_price FROM clean.symbol_window_stats
                      WHERE symbol='$symbol' AND $__timeFilter(window_end_ts) ORDER BY 1""", "time_series"),
               sql("""SELECT window_end_ts AS time, pct_change AS pct_vs_high FROM clean.symbol_window_stats
                      WHERE symbol='$symbol' AND $__timeFilter(window_end_ts) ORDER BY 1""", "time_series", "B")],
              0, 0, 24, 9, custom={"showPoints": "never"},
              overrides=[{"matcher": {"id": "byName", "options": "pct_vs_high"},
                          "properties": [{"id": "custom.axisPlacement", "value": "right"},
                                         {"id": "unit", "value": "percent"}]}]),
        panel("$symbol: 1 s return z-score", "timeseries",
              [sql("""SELECT window_end_ts AS time, return_zscore AS z FROM clean.symbol_window_stats
                      WHERE symbol='$symbol' AND $__timeFilter(window_end_ts) ORDER BY 1""", "time_series")],
              0, 9, 12, 8, custom={"showPoints": "never", "thresholdsStyle": {"mode": "line"}},
              thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 3},
                          {"color": "red", "value": 4}]),
        panel("Distribution of |z| (all symbols, range)", "barchart",
              [sql("""SELECT width_bucket(abs(return_zscore), 0, 6, 12) * 0.5 - 0.5 AS abs_z_from,
                      count(*) AS windows FROM clean.symbol_window_stats
                      WHERE return_zscore IS NOT NULL AND $__timeFilter(window_end_ts) GROUP BY 1 ORDER BY 1""")],
              12, 9, 12, 8, options={"xField": "abs_z_from"},
              desc="Heavy tails here are why the z-score rule needs persistence."),
        panel("Trades and volume per minute, $symbol", "timeseries",
              [sql("""SELECT $__timeGroupAlias(window_end_ts, '1m'), sum(trade_count) AS trades,
                      sum(volume_sum) AS volume FROM clean.symbol_window_stats
                      WHERE symbol='$symbol' AND $__timeFilter(window_end_ts) GROUP BY 1 ORDER BY 1""",
                   "time_series")], 0, 17, 12, 8,
              custom={"drawStyle": "bars", "fillOpacity": 60},
              overrides=[{"matcher": {"id": "byName", "options": "volume"},
                          "properties": [{"id": "custom.axisPlacement", "value": "right"},
                                         {"id": "custom.drawStyle", "value": "line"}]}]),
        panel("Per-symbol summary (range)", "table",
              [sql("""SELECT symbol, asset_class, count(*) AS ticks, round(avg(size)::numeric, 2) AS avg_size,
                      min(price) AS low, max(price) AS high,
                      round((100 * (max(price) - min(price)) / nullif(min(price), 0))::numeric, 3) AS range_pct,
                      count(*) FILTER (WHERE is_duplicate) AS duplicates
                      FROM clean.ticks_clean WHERE $__timeFilter(ingest_ts) GROUP BY 1, 2 ORDER BY 3 DESC""")],
              12, 17, 12, 8),
    ])

# ---------------------------------------------------------------- R7
dashboards["r7-demo-crash"] = dashboard(
    "fcm-r7", "R7 · Demo Crash Report", refresh="5s", time_from="now-15m",
    variables=[market_var(), symbol_var()], annotations=[ALERT_ANNOTATION],
    desc="Scripted crash simulator. The chosen symbol falls 3.5% in 8 seconds. This is not a real market crash.",
    panels=[
        text_panel("How this crash simulator works", R7_GUIDE, 0, 0, 24, 10),
        panel("$symbol price through the crash", "timeseries",
              [sql("""SELECT exchange_ts AS time, price FROM clean.ticks_clean WHERE symbol='$symbol'
                      AND NOT is_duplicate AND $__timeFilter(exchange_ts) ORDER BY 1""", "time_series")],
              0, 10, 16, 10, unit="currencyUSD", decimals=2,
              custom={"showPoints": "never", "lineWidth": 2},
              desc="A steady line, then a cliff, is the scripted 3.5% fall over 8 seconds. Other names are not on this chart."),
        panel("Seconds from the 30 s high to the first alert", "stat",
              [sql("""WITH a AS (SELECT min(alert_ts) t FROM serving.alerts WHERE symbol='$symbol'
                      AND source_adapter='simulator' AND $__timeFilter(alert_ts)),
                      h AS (SELECT exchange_ts t FROM clean.ticks_clean WHERE symbol='$symbol'
                      AND exchange_ts BETWEEN (SELECT t FROM a) - interval '30 seconds' AND (SELECT t FROM a)
                      ORDER BY price DESC LIMIT 1)
                      SELECT extract(epoch FROM (SELECT t FROM a) - (SELECT t FROM h)) AS seconds_from_peak""")],
              16, 10, 8, 5, unit="s",
              desc="How long the fall ran before the first alert. Stocks can alert at 0.5%. Forex and crypto alert at 2%."),
        panel("Largest percent drop alert", "stat",
              [sql("""SELECT max(metric_value) FROM serving.alerts WHERE symbol='$symbol'
                      AND rule_id='pct_drop' AND $__timeFilter(alert_ts)""")], 16, 15, 8, 5, unit="percent",
              thresholds=green_red(0.5, 1.0),
              desc="The deepest percent-drop alert in this window. Warn is orange. Critical is red."),
        panel("Alerts for $symbol, oldest first", "table",
              [sql("""SELECT alert_ts AS "time", rule_id AS rule, severity,
                      round(trigger_price::numeric, 2) AS price,
                      round(metric_value::numeric, 3) AS drop_or_score, threshold,
                      round(latency_ms_ingest_to_alert::numeric, 3) AS ingest_to_alert_ms
                      FROM serving.alerts WHERE symbol='$symbol' AND $__timeFilter(alert_ts)
                      ORDER BY alert_ts""")], 0, 20, 24, 9,
              desc="Read from the top. A volume spike is information. Percent-drop warn comes before percent-drop critical."),
        text_panel("How to read the rows",
                   "**rule** is which check fired. `pct_drop` is the crash rule. `zscore` confirms the move is extreme. `volume_spike` only says size jumped.\n\n"
                   "**severity** is info, warn, or critical. Stocks: warn at 0.5%, critical at 1%, inside 30 seconds. Forex and crypto: warn at 2%, critical at 3%.\n\n"
                   "**ingest_to_alert_ms** is milliseconds inside this process. A scripted fall is labeled `demo_simulated` on R9. A fall we did not script would be marked for a person to review.",
                   0, 29, 24, 6),
    ])

# ---------------------------------------------------------------- R8
dashboards["r8-venue-map"] = dashboard(
    "fcm-r8", "R8 · Venue Map (Geomap)", refresh="1m", time_from="now-24h",
    desc="Where active alerts are listed: alerts joined to instrument_ref.venue_code and venue_ref lat/lon "
         "(geocoded by Nominatim, © OpenStreetMap contributors).",
    panels=[
        panel("Alerts by listing venue", "geomap",
              [sql("""SELECT v.venue_code, v.venue_name, v.lat AS latitude, v.lon AS longitude,
                      count(a.alert_id) AS alerts, count(DISTINCT i.symbol) AS instruments
                      FROM clean.venue_ref v JOIN clean.instrument_ref i USING (venue_code)
                      LEFT JOIN serving.alerts a ON a.symbol = i.symbol AND $__timeFilter(a.alert_ts)
                      WHERE v.lat IS NOT NULL GROUP BY 1, 2, 3, 4""")], 0, 0, 16, 14,
              thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 1},
                          {"color": "red", "value": 5}],
              options={"view": {"id": "coords", "lat": 40.731, "lon": -73.998, "zoom": 13},
                       "controls": {"showZoom": True, "mouseWheelZoom": True, "showAttribution": True},
                       "basemap": {"type": "xyz", "name": "OpenStreetMap", "config": {
                           "url": "https://tile.openstreetmap.org/{z}/{x}/{y}.png",
                           "attribution": "© OpenStreetMap contributors"}},
                       "layers": [{"type": "markers", "name": "Venues", "tooltip": True,
                                   "location": {"mode": "coords", "latitude": "latitude",
                                                "longitude": "longitude"},
                                   "config": {"showLegend": True,
                                              "style": {"color": {"field": "alerts", "fixed": "green"},
                                                        "size": {"field": "alerts", "fixed": 8, "min": 14,
                                                                 "max": 40},
                                                        "text": {"field": "venue_code", "mode": "field"},
                                                        "textConfig": {"fontSize": 14, "offsetY": -20},
                                                        "opacity": 0.8, "symbol": {"fixed":
                                                            "img/icons/marker/circle.svg", "mode": "fixed"}}}}],
                       "tooltip": {"mode": "details"}}),
        panel("Venue reference (venue_ref)", "table",
              [sql("""SELECT v.venue_code, v.venue_name, v.city, v.timezone, v.session_open, v.session_close,
                      v.geocode_source, count(i.symbol) AS instruments
                      FROM clean.venue_ref v LEFT JOIN clean.instrument_ref i USING (venue_code)
                      GROUP BY 1, 2, 3, 4, 5, 6, 7 ORDER BY 1""")], 16, 0, 8, 14,
              desc="OTC FX and Binance have no exchange floor, so they are not on the map."),
        panel("Alerts by venue and severity (range)", "table",
              [sql("""SELECT coalesce(i.venue_code, '(unlisted)') AS venue, a.severity, count(*) AS alerts,
                      string_agg(DISTINCT a.symbol, ', ') AS symbols
                      FROM serving.alerts a LEFT JOIN clean.instrument_ref i USING (symbol)
                      WHERE $__timeFilter(a.alert_ts) GROUP BY 1, 2 ORDER BY 1, 2""")], 0, 14, 24, 7),
    ])

# ---------------------------------------------------------------- R9 (Phase 3 agent / Black Swan side layer)
dashboards["r9-agent-notes"] = dashboard(
    "fcm-r9", "R9 · Agent / Black Swan Notes", refresh="5s", time_from="now-1h",
    desc="Post-alert side layer (not hot path). Labels crash context, demo vs live, fake-risk review. "
         "Awareness only: we detect extreme moves; we do not predict Black Swans (Ali, Nov 2026).",
    panels=[
        panel("Notes (range)", "stat",
              [sql("SELECT count(*) FROM serving.agent_notes WHERE $__timeFilter(created_at)")],
              0, 0, 6, 4),
        panel("Demo simulated", "stat",
              [sql("""SELECT count(*) FROM serving.agent_notes
                      WHERE label='demo_simulated' AND $__timeFilter(created_at)""")],
              6, 0, 6, 4),
        panel("Tail / needs review", "stat",
              [sql("""SELECT count(*) FROM serving.agent_notes
                      WHERE label IN ('tail_event','needs_news_context','suspect_fake_risk')
                      AND $__timeFilter(created_at)""")],
              12, 0, 6, 4, thresholds=green_red(1, 5)),
        panel("Fake-risk = review", "stat",
              [sql("""SELECT count(*) FROM serving.agent_notes
                      WHERE fake_risk='review' AND $__timeFilter(created_at)""")],
              18, 0, 6, 4, thresholds=green_red(1, 3)),
        panel("Recent agent notes (same as GET /api/v1/agent-notes)", "table",
              [sql("""SELECT created_at AS "time", symbol, asset_class, label, fake_risk, rule_id, severity,
                      round(metric_value::numeric, 3) AS metric, source_adapter, reason
                      FROM serving.agent_notes WHERE $__timeFilter(created_at)
                      ORDER BY created_at DESC LIMIT 200""")], 0, 4, 24, 10),
        {
            "id": 46, "title": "Black Swan stance (project)", "type": "text",
            "gridPos": {"x": 0, "y": 14, "w": 24, "h": 7},
            "options": {"mode": "markdown", "content":
                        "**Detect, do not predict.**\n\n"
                        "A Black Swan, in Taleb's sense, is an outlier with extreme impact that looks explainable only after it has happened. "
                        "This project detects extreme price moves from exchange ticks. It does not predict Black Swans. "
                        "The agent may add context after an alert. It must not invent ticks or trade.\n\n"
                        "A scripted demonstration is labeled `demo_simulated`, and fake risk is `none`. "
                        "A critical equity drop we did not script is labeled `needs_news_context`, and fake risk is `review`, "
                        "so a person checks the tape before anyone treats it as a crisis."},
        },
    ])

os.makedirs(OUT, exist_ok=True)
for name, d in dashboards.items():
    with open(os.path.join(OUT, name + ".json"), "w") as f:
        json.dump(d, f, indent=2)
        f.write("\n")
print("wrote", len(dashboards), "dashboards to", os.path.normpath(OUT))
