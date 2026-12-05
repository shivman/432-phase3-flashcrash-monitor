#!/usr/bin/env python3
"""Finnhub-protocol bridge so the existing ingest can show a live tape.

No Finnhub key is stored on this Mac. This process speaks the same WebSocket
the ingest already uses, and fills it from public market data:

- US equities: Yahoo Finance last sale (Nasdaq/NYSE names on the allow-list)
- FX majors: live forex quotes (OTC, not a single exchange)
- Crypto: Binance trade prints for BTCUSDT and ETHUSDT

Run on the host, then point ingest at ws://host.docker.internal:8091/ws
with FEED_URL. Stop this process and clear FEED_URL to return to the simulator.
"""
import asyncio
import json
import time
import urllib.request
from datetime import datetime, timezone
from urllib.parse import parse_qs, urlparse

import websockets

HOST, PORT = "0.0.0.0", 8091
UA = {"User-Agent": "Mozilla/5.0 (flashcrash-monitor explainer)"}

EQUITIES = [
    "AAPL", "MSFT", "AMZN", "GOOGL", "META", "NVDA", "TSLA", "AMD", "NFLX",
    "JPM", "BAC", "XOM", "JNJ", "UNH", "V", "MA", "COST", "WMT", "DIS", "INTC",
]
FX = [
    ("EURUSD", "OANDA:EUR_USD"),
    ("GBPUSD", "OANDA:GBP_USD"),
    ("USDJPY", "OANDA:USD_JPY"),
    ("USDCHF", "OANDA:USD_CHF"),
    ("AUDUSD", "OANDA:AUD_USD"),
    ("USDCAD", "OANDA:USD_CAD"),
]


def get_json(url):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=12) as r:
        return json.load(r)


def trade(symbol, price, size, ts_ms):
    return {
        "type": "trade",
        "data": [{"s": symbol, "p": float(price), "t": int(ts_ms), "v": float(size)}],
    }


class Hub:
    def __init__(self):
        self.clients = set()
        self.lock = asyncio.Lock()

    async def register(self, ws):
        async with self.lock:
            self.clients.add(ws)

    async def unregister(self, ws):
        async with self.lock:
            self.clients.discard(ws)

    async def send(self, payload):
        raw = json.dumps(payload)
        async with self.lock:
            dead = []
            for ws in self.clients:
                try:
                    await ws.send(raw)
                except Exception:
                    dead.append(ws)
            for ws in dead:
                self.clients.discard(ws)


hub = Hub()
last_px = {}
# Scripted demonstration. None, or {canon, wire, market, start, from, pct, over}.
# Not a real market crash. Other names stay on the live tape.
crash = {"job": None}

# Canonical symbol -> (wire symbol the ingest already accepts, market label).
CRASH_NAMES = {s: (s, "stock") for s in EQUITIES}
CRASH_NAMES.update({pair: (vendor, "forex") for pair, vendor in FX})
CRASH_NAMES.update({
    "BTCUSDT": ("BINANCE:BTCUSDT", "crypto"),
    "ETHUSDT": ("BINANCE:ETHUSDT", "crypto"),
})


def crashing(symbol):
    job = crash["job"]
    return bool(job and job["canon"] == symbol and (time.time() - job["start"]) < job["over"] + 1)


async def yahoo_equity():
    while True:
        for sym in EQUITIES:
            try:
                data = await asyncio.to_thread(
                    get_json,
                    "https://query1.finance.yahoo.com/v8/finance/chart/%s?interval=1m&range=1d" % sym,
                )
                meta = data["chart"]["result"][0]["meta"]
                px = meta.get("regularMarketPrice")
                ts = meta.get("regularMarketTime") or time.time()
                if px:
                    last_px[sym] = float(px)
                    if crashing(sym):
                        continue
                    await hub.send(trade(sym, px, 1, int(ts * 1000)))
            except Exception as exc:
                print("equity", sym, type(exc).__name__, flush=True)
            await asyncio.sleep(0.2)
        await asyncio.sleep(1)


async def fx_quotes():
    while True:
        now_ms = int(time.time() * 1000)
        for pair, vendor in FX:
            try:
                data = await asyncio.to_thread(get_json, "https://biquote.io/api/%s" % pair)
                px = data.get("bid") or data.get("ask") or data.get("last")
                stamp = data.get("timestamp")
                ts_ms = now_ms
                if stamp:
                    ts_ms = int(datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp() * 1000)
                if px:
                    last_px[pair] = float(px)
                    if crashing(pair):
                        continue
                    await hub.send(trade(vendor, px, 1, ts_ms))
            except Exception as exc:
                print("fx", pair, type(exc).__name__, flush=True)
            await asyncio.sleep(0.15)
        await asyncio.sleep(1)


async def binance_trades():
    url = "wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade"
    names = {"BTCUSDT": "BINANCE:BTCUSDT", "ETHUSDT": "BINANCE:ETHUSDT"}
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, open_timeout=15) as ws:
                print("binance connected", flush=True)
                async for raw in ws:
                    msg = json.loads(raw)
                    data = msg.get("data") or {}
                    if data.get("e") != "trade":
                        continue
                    raw_sym = data.get("s")
                    vendor = names.get(raw_sym)
                    if not vendor:
                        continue
                    if data.get("p"):
                        last_px[raw_sym] = float(data["p"])
                    if crashing(raw_sym):
                        continue
                    await hub.send(trade(vendor, data["p"], data.get("q") or 1, data.get("T") or time.time() * 1000))
        except Exception as exc:
            print("binance reconnect", type(exc).__name__, exc, flush=True)
            await asyncio.sleep(2)


def ladder_for(market):
    if market == "stock":
        return "warn at 0.5 percent, critical at 1 percent, inside 30 seconds"
    return "warn at 2 percent, critical at 3 percent, inside 30 seconds"


async def crash_emitter():
    """The chosen name falls on a straight script. Then the live sale resumes."""
    while True:
        await asyncio.sleep(0.25)
        job = crash["job"]
        if not job:
            continue
        el = time.time() - job["start"]
        if el >= job["over"]:
            crash["job"] = None
            print("crash done", job["canon"], "live tape resumes", flush=True)
            continue
        frac = max(el / job["over"], 0)
        px = job["from"] * (1 - job["pct"] / 100.0 * frac)
        size = 400 if job["market"] == "stock" else (1 if job["market"] == "forex" else 0.05)
        await hub.send(trade(job["wire"], px, size, int(time.time() * 1000)))


async def crash_http(reader, writer):
    try:
        raw = await reader.read(4096)
        line = raw.decode(errors="ignore").split("\r\n", 1)[0]
        body = b'{"ok":false,"error":"not found"}'
        status = "404 Not Found"
        parts = line.split(" ")
        path = parts[1] if len(parts) > 1 else ""
        query = parse_qs(urlparse(path).query)
        if line.startswith("POST") and "/crash" in line:
            symbol = (query.get("symbol") or ["NVDA"])[0].upper()
            spec = CRASH_NAMES.get(symbol)
            try:
                pct = float((query.get("pct") or ["3.5"])[0])
                over = float((query.get("over") or ["8"])[0])
            except ValueError:
                pct, over = 3.5, 8.0
            pct = min(max(pct, 0.5), 15.0)
            over = min(max(over, 2.0), 30.0)
            px = float(last_px.get(symbol) or 0)
            if spec is None:
                body = json.dumps({
                    "ok": False,
                    "error": "unknown symbol",
                    "choose_market_first": "Stocks, Forex, or Crypto",
                    "examples": ["NVDA", "EURUSD", "BTCUSDT"],
                }).encode()
                status = "404 Not Found"
            elif px <= 0:
                body = json.dumps({
                    "ok": False,
                    "error": "no price yet for " + symbol,
                    "what_to_do": "Wait until that name appears on the live board, then run the command again.",
                }).encode()
                status = "409 Conflict"
            else:
                wire, market = spec
                crash["job"] = {
                    "canon": symbol, "wire": wire, "market": market,
                    "start": time.time(), "from": px, "pct": pct, "over": over,
                }
                body = json.dumps({
                    "ok": True,
                    "what": "scripted demonstration, not a real market crash",
                    "symbol": symbol,
                    "market": market,
                    "from": round(px, 6),
                    "falls_pct": pct,
                    "over_seconds": over,
                    "other_names": "stay on the live tape",
                    "expect": ladder_for(market),
                    "then": "Open R7. The chart shows the fall. The table lists warn, then critical.",
                }).encode()
                status = "200 OK"
                print("crash start", symbol, market, "from", px, "fall", pct, "over", over, flush=True)
        elif line.startswith("GET") and "/health" in line:
            body = b'{"ok":true}'
            status = "200 OK"
        writer.write(("HTTP/1.1 %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n" % (status, len(body))).encode() + body)
        await writer.drain()
    except Exception as exc:
        print("crash http", type(exc).__name__, exc, flush=True)
    finally:
        writer.close()


async def heartbeat():
    while True:
        await asyncio.sleep(10)
        await hub.send({"type": "ping"})


async def handler(ws):
    await hub.register(ws)
    peer = ws.remote_address
    print("client", peer, flush=True)
    try:
        async for raw in ws:
            # Ingest sends subscribe frames. The bridge already streams the allow-list.
            try:
                msg = json.loads(raw)
            except Exception:
                continue
            if msg.get("type") == "subscribe":
                print("subscribe", msg.get("symbol"), flush=True)
    finally:
        await hub.unregister(ws)
        print("client gone", peer, flush=True)


async def main():
    print("bridge on ws://%s:%s/ws  %s" % (HOST, PORT, datetime.now(timezone.utc).isoformat()), flush=True)
    async with websockets.serve(handler, HOST, PORT):
        http = await asyncio.start_server(crash_http, HOST, 8092)
        print("crash command on http://127.0.0.1:8092/crash", flush=True)
        await asyncio.gather(yahoo_equity(), fx_quotes(), binance_trades(), heartbeat(), crash_emitter(), http.serve_forever())


if __name__ == "__main__":
    asyncio.run(main())
