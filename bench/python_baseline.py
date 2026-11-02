#!/usr/bin/env python3
"""Pure-Python baseline for the pct_drop rule (Phase 2 §5: Go vs Python).

Same work per tick as the Go detector's pct_drop path: keep a trailing 30 s
window per symbol with a monotonic deque for the running high, then compare
the trade to that high (2% warn, 3% critical). Standard library only.

    python3 bench/python_baseline.py            # 2,000,000 ticks, 100 symbols
Compare ns/tick with `flashcrash bench -run rules` (which runs all three rules).
"""
import collections
import json
import platform
import random
import sys
import time

N = int(sys.argv[1]) if len(sys.argv) > 1 else 2_000_000
SYMBOLS = 100
WINDOW_NS = 30_000_000_000


def main():
    rnd = random.Random(432)
    prices = [100.0 + i for i in range(SYMBOLS)]
    # Pre-generate ticks so the timed loop measures only the rule.
    syms = [rnd.randrange(SYMBOLS) for _ in range(N)]
    shocks = [rnd.gauss(0, 0.0005) for _ in range(N)]
    highs = [collections.deque() for _ in range(SYMBOLS)]  # (ts, price), decreasing price
    alerts = 0
    ts = 0
    step = 1_000_000  # 1 ms between ticks
    t0 = time.perf_counter_ns()
    for i in range(N):
        s = syms[i]
        p = prices[s] * (1 + shocks[i])
        prices[s] = p
        ts += step
        dq = highs[s]
        while dq and dq[-1][1] <= p:
            dq.pop()
        dq.append((ts, p))
        cut = ts - WINDOW_NS
        while dq[0][0] < cut:
            dq.popleft()
        hi = dq[0][1]
        drop = (hi - p) / hi * 100
        if drop >= 2.0:
            alerts += 1
    el = time.perf_counter_ns() - t0
    print(json.dumps({"scenario": "python_pct_drop", "params": {"ticks": N, "symbols": SYMBOLS, "rules": 1},
                      "metrics": {"ns_per_tick": round(el / N), "ticks_per_sec_one_core": int(N / (el / 1e9)),
                                  "threshold_hits": alerts},
                      "env": {"python": platform.python_version(), "machine": platform.machine()}}))


if __name__ == "__main__":
    main()
