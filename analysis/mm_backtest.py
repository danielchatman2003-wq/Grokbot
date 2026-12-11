"""Minute-level backtest of the selective market maker on settled KXBTC15M markets.

At each minute close (T = 840s .. 60s left):
  fair  = our model (live BTC centre, measured vol x time factor), same as mm_bot.py
  quote = 1 tick inside the best price if that leaves `min_edge` vs fair, else join the best
          price if that does, else no quote on that side. Skip if |fair - Kalshi mid| > max_disagree.
  fill  = next minute's YES trades went THROUGH our price (low < bid / high > ask): conservative,
          since fills at exactly our price depend on queue position we can't see in history.
  score = markout vs Kalshi mid one minute later, and P&L to settlement ($1/$0), maker fee 0.

Inventory cap: max_inv contracts per side of net position per market, 1 contract per quote.
Missing vs the live bot: second-by-second pulls (Coinbase/Kalshi moves, OBI, fill cooldown),
so this shows the quoting rule's raw edge, not the live safety filters.

Usage: python analysis/mm_backtest.py [num_markets]   (default 1344 = ~2 weeks)
"""
import json
import math
import os
import statistics
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from analysis.market_pricing import coinbase_candles, iso_s, settled_markets  # noqa: E402
from fair_value import settlement_fair_yes, vol_time_factor  # noqa: E402
from kalshi_client import KalshiREST  # noqa: E402

CACHE = os.path.join(os.path.dirname(__file__), "output", "mm_cache.json")


def f(x, k):
    v = (x or {}).get(k)
    return float(v) if v not in (None, "") else None


def load(n: int) -> list[dict]:
    if os.path.exists(CACHE):
        data = json.load(open(CACHE))
        if len(data) >= n:
            return data[:n]
    rest = KalshiREST()
    markets = settled_markets(rest, n)
    first = min(iso_s(m["open_time"]) for m in markets)
    candles = coinbase_candles(first - 3700, max(iso_s(m["close_time"]) for m in markets))
    out = []
    for i, m in enumerate(markets):
        o, c = iso_s(m["open_time"]), iso_s(m["close_time"])
        try:
            d = rest._get(f"/series/KXBTC15M/markets/{m['ticker']}/candlesticks",
                          {"start_ts": int(o), "end_ts": int(c), "period_interval": 1})
        except Exception as e:
            print(f"  {m['ticker']} failed: {e!r}")
            continue
        mins = []
        for x in d.get("candlesticks", []):
            e = int(x["end_period_ts"])
            cb = candles.get(e - 60)
            mins.append({"t": e, "bid": f(x.get("yes_bid"), "close_dollars"), "ask": f(x.get("yes_ask"), "close_dollars"),
                         "lo": f(x.get("price"), "low_dollars"), "hi": f(x.get("price"), "high_dollars"),
                         "btc": cb[3] if cb else None})
        # vol from the hour before the open, as the live bot does at startup
        closes = [candles[k][3] for k in range(int(o) // 60 * 60 - 3600, int(o) // 60 * 60, 60) if k in candles]
        diffs = [b - a for a, b in zip(closes, closes[1:])]
        vol = max(statistics.stdev(diffs) / math.sqrt(60), 0.5) if len(diffs) >= 5 else 8.0
        out.append({"ticker": m["ticker"], "K": float(m["floor_strike"]), "close": c,
                    "yes_won": m["result"] == "yes", "vol": vol, "minutes": mins})
        if (i + 1) % 100 == 0:
            print(f"  loaded {i + 1}/{len(markets)}", flush=True)
        time.sleep(0.05)
    os.makedirs(os.path.dirname(CACHE), exist_ok=True)
    json.dump(out, open(CACHE, "w"))
    return out


def tick(p: float) -> float:
    return 0.001 if p < 0.10 or p > 0.90 else 0.01


def backtest(data, min_edge=0.01, max_disagree=0.02, max_inv=5, t_min=60, t_max=840):
    fills = []
    for mk in data:
        inv = 0
        mins = mk["minutes"]
        for i in range(len(mins) - 1):
            mn, nxt = mins[i], mins[i + 1]
            T = mk["close"] - mn["t"]
            if not (t_min <= T <= t_max) or mn["btc"] is None:
                continue
            b, a = mn["bid"], mn["ask"]
            if not b or not a or not (0 < b < a < 1):
                continue
            fair = settlement_fair_yes(mn["btc"], mk["K"], T, mk["vol"] * vol_time_factor(T))
            mid = (b + a) / 2
            if abs(fair - mid) > max_disagree or not (0.03 < fair < 0.97):
                continue
            nb, na = nxt["bid"], nxt["ask"]
            next_mid = (nb + na) / 2 if nb and na and 0 < nb < na < 1 else None
            # bid side
            if inv < max_inv:
                q = next((round(c, 4) for c in (b + tick(b), b) if 0 < c < a and fair - c >= min_edge), None)
                if q is not None and nxt["lo"] is not None and nxt["lo"] < q:
                    inv += 1
                    fills.append({"T": T, "side": "bid", "px": q, "edge_mid": mid - q,
                                  "mk60": (next_mid - q) if next_mid else None,
                                  "settle": (1.0 if mk["yes_won"] else 0.0) - q, "ticker": mk["ticker"]})
            # ask side
            if inv > -max_inv:
                q = next((round(c, 4) for c in (a - tick(a), a) if b < c < 1 and c - fair >= min_edge), None)
                if q is not None and nxt["hi"] is not None and nxt["hi"] > q:
                    inv -= 1
                    fills.append({"T": T, "side": "ask", "px": q, "edge_mid": q - mid,
                                  "mk60": (q - next_mid) if next_mid else None,
                                  "settle": q - (1.0 if mk["yes_won"] else 0.0), "ticker": mk["ticker"]})
    return fills


def summarize(fills, label):
    if not fills:
        print(f"{label}: no fills")
        return
    c = lambda xs: 100 * statistics.mean(xs)
    mk = [x["mk60"] for x in fills if x["mk60"] is not None]
    s = [x["settle"] for x in fills]
    se = 100 * statistics.stdev(s) / math.sqrt(len(s)) if len(s) > 1 else float("nan")
    print(f"{label}: {len(fills)} fills in {len({x['ticker'] for x in fills})} markets | edge vs mid {c([x['edge_mid'] for x in fills]):+.2f}c "
          f"| 60s markout {c(mk):+.2f}c | to settlement {c(s):+.2f}c +/- {se:.2f}c (1 s.e.) | total ${sum(s):+.2f}")


def main(n):
    data = load(n)
    print(f"{len(data)} markets: {data[-1]['ticker']} -> {data[0]['ticker']}\n")
    for me in (0.005, 0.01, 0.02, 0.03):
        for md in (0.02, 0.05):
            summarize(backtest(data, min_edge=me, max_disagree=md), f"min_edge {me:.3f} max_disagree {md:.2f}")
    print()
    base = backtest(data)
    for lo, hi, name in ((600, 840, "10-14m left"), (300, 599, "5-10m"), (120, 299, "2-5m"), (60, 119, "1-2m")):
        summarize([x for x in base if lo <= x["T"] <= hi], f"  {name:>11}")
    print()
    half = len(data) // 2
    summarize(backtest(data[:half]), f"newest {half} markets")
    summarize(backtest(data[half:]), f"oldest {len(data) - half} markets")


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 1344)
