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
                    vendor = names.get(data.get("s"))
                    if not vendor:
                        continue
                    await hub.send(trade(vendor, data["p"], data.get("q") or 1, data.get("T") or time.time() * 1000))
        except Exception as exc:
            print("binance reconnect", type(exc).__name__, exc, flush=True)
            await asyncio.sleep(2)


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
        await asyncio.gather(yahoo_equity(), fx_quotes(), binance_trades(), heartbeat())


if __name__ == "__main__":
    asyncio.run(main())
