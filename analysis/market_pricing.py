"""How does the Kalshi market price YES at each distance from the price to beat (K)?

For recently settled KXBTC15M markets:
  - Kalshi 1-minute market candles -> YES bid/ask at the end of each minute (mid = price)
  - Coinbase 1-minute candles -> BTC close at the same moment
  - distance = BTC - K (negative = below the price to beat)
  - result -> did YES actually win?

One sample per market per minute (14 per market). Output: tables by distance and time left, comparing the
market's price, how often YES actually won, and our model.

Usage: python analysis/market_pricing.py [num_markets]   (default 288 = about 3 days)
"""
import bisect
import csv
import math
import os
import statistics
import sys
import time
from datetime import datetime, timezone

import requests

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from fair_value import settlement_fair_yes  # noqa: E402
from kalshi_client import KalshiREST  # noqa: E402

DIST_BINS = [-10_000, -300, -200, -150, -100, -75, -50, -25, 0, 25, 50, 75, 100, 150, 200, 300, 10_000]
TIME_BINS = [(600, 900, "10-14m"), (300, 600, "5-10m"), (120, 300, "2-5m"), (60, 120, "1-2m")]
OUT_DIR = os.path.join(os.path.dirname(__file__), "output")


def iso_s(s: str) -> float:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def settled_markets(rest: KalshiREST, n: int) -> list[dict]:
    out, cursor = [], None
    while len(out) < n:
        p = {"series_ticker": "KXBTC15M", "status": "settled", "limit": 100}
        if cursor:
            p["cursor"] = cursor
        d = rest._get("/markets", p)
        out += [m for m in d.get("markets", []) if m.get("floor_strike") and m.get("result") in ("yes", "no")]
        cursor = d.get("cursor")
        if not cursor:
            break
    return out[:n]


def market_minutes(rest: KalshiREST, m: dict) -> list[tuple[float, float]]:
    """[(minute_end_unix, yes_mid)] from Kalshi's 1-minute candles, skipping empty books."""
    d = rest._get(f"/series/KXBTC15M/markets/{m['ticker']}/candlesticks",
                  {"start_ts": int(iso_s(m["open_time"])), "end_ts": int(iso_s(m["close_time"])),
                   "period_interval": 1})
    out = []
    for c in d.get("candlesticks", []):
        bid = float((c.get("yes_bid") or {}).get("close_dollars") or 0)
        ask = float((c.get("yes_ask") or {}).get("close_dollars") or 0)
        if 0 < bid < ask < 1 and ask - bid <= 0.10:
            out.append((float(c["end_period_ts"]), (bid + ask) / 2))
    return out


def coinbase_candles(start: float, end: float) -> dict[int, tuple]:
    """{minute_start_unix: (low, high, open, close)} covering [start, end]."""
    out, t = {}, int(start) // 60 * 60
    while t < end:
        chunk_end = min(t + 300 * 60, int(end) + 60)
        r = requests.get("https://api.exchange.coinbase.com/products/BTC-USD/candles",
                         params={"granularity": 60,
                                 "start": datetime.fromtimestamp(t, timezone.utc).isoformat(),
                                 "end": datetime.fromtimestamp(chunk_end, timezone.utc).isoformat()},
                         headers={"User-Agent": "kalshi-btc-bot"}, timeout=15)
        r.raise_for_status()
        for ts, lo, hi, o, c, v in r.json():
            out[int(ts)] = (lo, hi, o, c)
        t = chunk_end
        time.sleep(0.2)
    return out


def btc_at(candles: dict, t: float) -> float | None:
    """Linear interpolation from the minute's open to its close."""
    m = int(t) // 60 * 60
    c = candles.get(m)
    if c is None:
        return None
    frac = (t - m) / 60
    return c[2] + (c[3] - c[2]) * frac


def vol_before(candles: dict, t: float) -> float:
    m = int(t) // 60 * 60
    closes = [candles[k][3] for k in range(m - 60 * 60, m, 60) if k in candles]
    if len(closes) < 10:
        return 8.0
    diffs = [b - a for a, b in zip(closes, closes[1:])]
    return max(statistics.stdev(diffs) / math.sqrt(60), 0.5)


def bin_label(d: float) -> str:
    i = bisect.bisect_right(DIST_BINS, d) - 1
    lo, hi = DIST_BINS[i], DIST_BINS[i + 1]
    if lo == -10_000:
        return f"< {hi:+d}"
    if hi == 10_000:
        return f">= {lo:+d}"
    return f"{lo:+d} to {hi:+d}"


def main(n_markets: int) -> None:
    rest = KalshiREST()
    markets = settled_markets(rest, n_markets)
    print(f"{len(markets)} settled markets: {markets[-1]['close_time']} -> {markets[0]['close_time']}")
    first_open = min(iso_s(m["open_time"]) for m in markets)
    last_close = max(iso_s(m["close_time"]) for m in markets)
    candles = coinbase_candles(first_open - 3700, last_close)
    print(f"{len(candles)} Coinbase minutes loaded")

    rows = []
    for i, m in enumerate(markets):
        K, close, yes_won = float(m["floor_strike"]), iso_s(m["close_time"]), m["result"] == "yes"
        open_t = iso_s(m["open_time"])
        V = vol_before(candles, open_t)
        try:
            minutes = market_minutes(rest, m)
        except Exception as e:
            print(f"  {m['ticker']}: candles failed {e!r}")
            continue
        for t, p in minutes:
            T = close - t
            c = candles.get(int(t) - 60)  # Coinbase minute ending at t
            if T < 60 or c is None:
                continue
            btc = c[3]
            model = settlement_fair_yes(btc, K, T, V)
            rows.append({"ticker": m["ticker"], "T": T, "dist": btc - K, "market": p,
                         "model": model, "yes_won": int(yes_won), "V": V})
        if (i + 1) % 10 == 0:
            print(f"  {i + 1}/{len(markets)} markets, {len(rows)} samples")
        time.sleep(0.05)

    os.makedirs(OUT_DIR, exist_ok=True)
    path = os.path.join(OUT_DIR, "market_pricing_samples.csv")
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    print(f"\n{len(rows)} samples from {len(markets)} markets -> {path}")
    report(rows)


def report(rows: list[dict]) -> None:
    def table(sub, title):
        print(f"\n=== {title} ({len(sub)} samples) ===")
        print(f"{'distance from K':>16} {'n':>5} {'mkts':>5} {'market YES':>10} {'actual win':>10} "
              f"{'our model':>9} {'mkt-actual':>10}")
        by = {}
        for r in sub:
            by.setdefault(bin_label(r["dist"]), []).append(r)
        for i in range(len(DIST_BINS) - 1):
            lab = bin_label((DIST_BINS[i] + DIST_BINS[i + 1]) / 2 if abs(DIST_BINS[i]) < 10_000
                            else DIST_BINS[i + 1] - 1 if DIST_BINS[i] == -10_000 else DIST_BINS[i] + 1)
            g = by.get(lab)
            if not g:
                continue
            mk = statistics.mean(r["market"] for r in g)
            act = statistics.mean(r["yes_won"] for r in g)
            mo = statistics.mean(r["model"] for r in g)
            n_mk = len({r["ticker"] for r in g})
            print(f"{lab:>16} {len(g):>5} {n_mk:>5} {mk:>10.3f} {act:>10.3f} {mo:>9.3f} {mk - act:>+10.3f}")

    table(rows, "ALL TIMES")
    for lo, hi, name in TIME_BINS:
        table([r for r in rows if lo <= r["T"] < hi], f"{name} left")

    # Market-implied volatility: the V that makes our formula match the market's price
    print("\n=== Market-implied V vs our V (T >= 60s, market 5c-95c, |z| >= 0.1) ===")
    nd = statistics.NormalDist()
    for lo, hi, name in TIME_BINS:
        imp, ours = [], []
        for r in rows:
            if lo <= r["T"] < hi and 0.05 < r["market"] < 0.95:
                z = nd.inv_cdf(r["market"])
                if abs(z) >= 0.1 and (r["dist"] > 0) == (z > 0):
                    imp.append(r["dist"] / (z * math.sqrt(r["T"] - 40)))
                    ours.append(r["V"])
        if imp:
            print(f"  {name:>9}: market-implied V median {statistics.median(imp):6.2f} | "
                  f"our V median {statistics.median(ours):6.2f} | n={len(imp)}")


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 288)
