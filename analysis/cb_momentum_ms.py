"""Coinbase-led momentum scalping with millisecond timing (no look-ahead).

Signal at the exact Coinbase trade that completes a move of >= $X within L seconds (from the window
low for up-moves / high for down-moves). Entry: Kalshi's last print at signal + d (d = our latency),
plus half a 1c spread plus the taker fee. Exit: taker sale after H seconds (last print - half spread
- fee). One trade at a time per market, 5 s cooldown, entries 30 s+ before close, prices 10-90c.
Clocks: Coinbase and Kalshi exchange timestamps (both NTP-synced; ms-level skew possible).
"""
import bisect, json, math, os
from collections import defaultdict, deque

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "output")
fee = lambda p: 0.07 * p * (1 - p)


def signals(cb, L, X):
    out, win, last = [], deque(), -1e9
    for t, p in cb:
        win.append((t, p))
        while win[0][0] < t - L:
            win.popleft()
        lo = min(x[1] for x in win); hi = max(x[1] for x in win)
        if t - last < 5:
            continue
        if p - lo >= X:
            out.append((t, "yes")); last = t
        elif hi - p >= X:
            out.append((t, "no")); last = t
    return out


def run(data, sig, d, H):
    per = defaultdict(list)
    st = [t for t, _ in sig]
    for tk, mk in data.items():
        close = mk["close"]; tt = [x[0] for x in mk["tape"]]; tp = [x[1] for x in mk["tape"]]
        if not tt:
            continue
        i = bisect.bisect_left(st, close - 900); ready = 0
        while i < len(sig) and sig[i][0] < close - 30:
            t, w = sig[i]; i += 1
            if t < ready:
                continue
            k = bisect.bisect_right(tt, t + d) - 1
            if k < 0:
                continue
            p = tp[k] if w == "no" else 1 - tp[k]
            if not (0.10 <= p <= 0.90):
                continue
            buy = p + 0.005
            k2 = bisect.bisect_right(tt, min(t + d + H, close - 0.5)) - 1
            q = tp[k2] if w == "no" else 1 - tp[k2]
            sell = max(0.0, q - 0.005)
            per[tk].append(sell - fee(sell) - buy - fee(buy))
            ready = t + d + H + 5
    allp = [x for v in per.values() for x in v]
    if len(allp) < 15:
        return None
    mk = [sum(v) / len(v) for v in per.values()]
    m = sum(mk) / len(mk); sd = math.sqrt(sum((x - m) ** 2 for x in mk) / max(1, len(mk) - 1))
    return len(allp), sum(1 for x in allp if x > 0) / len(allp), sum(allp) / len(allp), m - 1.96 * sd / math.sqrt(len(mk)), m + 1.96 * sd / math.sqrt(len(mk))


if __name__ == "__main__":
    data = json.load(open(os.path.join(OUT, "ev_tape_cache2.json")))
    cb = [tuple(x) for x in json.load(open(os.path.join(OUT, "cb_trades.json")))]
    lo, hi = cb[0][0], cb[-1][0]
    data = {k: v for k, v in data.items() if v["close"] - 900 >= lo and v["close"] <= hi}
    print(f"{len(data)} markets, {len(cb)} Coinbase trades\n")
    for L, X in ((1, 20), (1, 30), (3, 30), (3, 50)):
        sig = signals(cb, L, X)
        print(f"Coinbase move >= ${X} within {L}s: {len(sig)} signals")
        for H in (15, 60):
            row = []
            for d in (-1.0, 0.0, 0.02, 0.05, 0.1, 0.25, 0.5, 1.0):
                r = run(data, sig, d, H)
                row.append(f"{d*1000:+5.0f}ms {100*r[2]:+5.2f}c" + ("*" if r[3] > 0 else " ") if r else f"{d*1000:+5.0f}ms   -   ")
            print(f"   sell after {H:2d}s | " + " | ".join(row))
    print("\nEV per trade after spread + fees by entry latency (* = 95% interval above 0). -1000ms = look-ahead check")
