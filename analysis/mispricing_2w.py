"""Favoured-side mispricing on ~2 weeks of settled KXBTC15M markets (Kalshi 1-minute candles).
Edge = settle value - price, at the mid, at the ask (+ taker fee: what a taker really pays) and at
the bid (what a maker would pay if filled). 95% intervals clustered by market. Split by halves of
the period to check the effect is stable (out of sample)."""
import json, math, os
from collections import defaultdict

data = json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "output", "scalp_cache.json")))
data.sort(key=lambda m: m["close"])


def ci(per):
    xs = [sum(v) / len(v) for v in per.values() if v]
    n = len(xs)
    if n < 3:
        return float("nan"), float("nan"), float("nan"), n
    m = sum(xs) / n
    sd = math.sqrt(sum((x - m) ** 2 for x in xs) / (n - 1))
    return m, m - 1.96 * sd / math.sqrt(n), m + 1.96 * sd / math.sqrt(n), n


pb = [(0.50, 0.60), (0.60, 0.70), (0.70, 0.80), (0.80, 0.90), (0.90, 0.95), (0.95, 0.99)]
tb = [(600, 900, "10-15m"), (300, 600, "5-10m"), (120, 300, "2-5m"), (60, 120, "1-2m")]


def run(markets, label):
    cells = defaultdict(lambda: defaultdict(list))
    rows = {k: defaultdict(list) for k in ("mid", "ask", "bid")}
    byp = defaultdict(lambda: defaultdict(list)); byt = defaultdict(lambda: defaultdict(list))
    for m in markets:
        for mn in m["minutes"]:
            bid, ask = mn["bid"], mn["ask"]
            if not (0 < bid < ask < 1) or ask - bid > 0.05:
                continue
            mid = (bid + ask) / 2
            if abs(mid - 0.5) < 1e-9:
                continue
            w_yes = mid > 0.5
            p_mid = mid if w_yes else 1 - mid
            p_ask = ask if w_yes else 1 - bid          # buy favoured side as taker
            p_bid = bid if w_yes else 1 - ask          # buy favoured side as maker (if filled)
            won = 1.0 if m["yes_won"] == w_yes else 0.0
            left = m["close"] - mn["t"]
            pi = next((k for k, (a, b) in enumerate(pb) if a <= p_mid < b), None)
            ti = next((k for k, (a, b, _) in enumerate(tb) if a <= left < b), None)
            if pi is None or ti is None:
                continue
            t = m["ticker"]
            rows["mid"][t].append(won - p_mid)
            rows["ask"][t].append(won - p_ask - 0.07 * p_ask * (1 - p_ask))
            rows["bid"][t].append(won - p_bid)
            byp[pi][t].append(won - p_mid); byt[ti][t].append(won - p_mid)
            cells[(pi, ti)][t].append(won - p_mid)
    print(f"\n=== {label}: {len(markets)} markets ===")
    for k, lab in (("mid", "at mid"), ("ask", "taker (ask + fee)"), ("bid", "maker (bid, if filled)")):
        m, lo, hi, n = ci(rows[k])
        print(f"  ALL {lab:>22}: {100*m:+.2f}c (95% {100*lo:+.2f} to {100*hi:+.2f})")
    print("  by price (at mid):")
    for k, (a, b) in enumerate(pb):
        m, lo, hi, n = ci(byp[k]); s = sum(len(v) for v in byp[k].values())
        print(f"    {int(a*100):2d}-{int(b*100):2d}c {100*m:+6.2f}c (95% {100*lo:+6.2f} to {100*hi:+6.2f}) n={s}")
    print("  by time left (at mid):")
    for k, (_, _, lab) in enumerate(tb):
        m, lo, hi, n = ci(byt[k]); s = sum(len(v) for v in byt[k].values())
        print(f"    {lab:>6} {100*m:+6.2f}c (95% {100*lo:+6.2f} to {100*hi:+6.2f}) n={s}")
    print("  price x time (mid edge c, * = 95% excludes 0):")
    print("          " + "".join(f"{lab:>14}" for _, _, lab in tb))
    for k, (a, b) in enumerate(pb):
        line = f"    {int(a*100):2d}-{int(b*100):2d}c"
        for j in range(len(tb)):
            m, lo, hi, n = ci(cells[(k, j)]); s = sum(len(v) for v in cells[(k, j)].values())
            line += f"{(f'{100*m:+.1f}' + ('*' if lo > 0 or hi < 0 else '') + f' [{s}]') if s > 2 else '-':>14}"
        print(line)


run(data, "all 2 weeks")
h = len(data) // 2
run(data[:h], "older half")
run(data[h:], "newer half")
