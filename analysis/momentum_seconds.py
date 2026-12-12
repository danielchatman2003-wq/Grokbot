"""Second-level momentum scalping on Kalshi's own tape (12h cache, settled markets).

Signal: a side's price rose >= X cents over the last L seconds -> buy that side as a TAKER
(pay the print + half a 1c spread + fee), then exit after H seconds as a taker (sell at the
print - half spread - fee), or hold to settlement. One trade at a time per market, no entries in
the last 30 s, prices 10-90c. Clustered-by-market 95% intervals.
"""
import bisect, json, math, os
from collections import defaultdict

CACHE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "output", "ev_tape_cache2.json")
fee = lambda p: 0.07 * p * (1 - p)


def series(mk):
    """last NO price at each whole second from open to close"""
    tape, close = mk["tape"], mk["close"]
    out, i, last = [], 0, None
    for s in range(int(close - 900), int(close) + 1):
        while i < len(tape) and tape[i][0] <= s:
            last = tape[i][1]; i += 1
        out.append(last)
    return out, int(close - 900)


def run(data, L, X, H, hold):
    per = defaultdict(list)
    for tk, mk in data.items():
        nos, t0 = series(mk)
        res = mk["result"]
        s = L
        while s < len(nos) - 31:
            a, b = nos[s - L], nos[s]
            if a is None or b is None:
                s += 1; continue
            mv = b - a                                  # NO price change
            if abs(mv) >= X - 1e-9:
                w = "no" if mv > 0 else "yes"
                p = b if w == "no" else 1 - b
                if 0.10 <= p <= 0.90:
                    buy = p + 0.005
                    cost = buy + fee(buy)
                    if hold:
                        pnl = (1.0 if res == w else 0.0) - cost
                        per[tk].append(pnl); break     # one hold per market
                    e = min(s + H, len(nos) - 1)
                    q = nos[e] if w == "no" else 1 - nos[e]
                    sell = max(0.0, q - 0.005)
                    pnl = sell - fee(sell) - cost
                    per[tk].append(pnl)
                    s = e + 1
                    continue
            s += 1
    allp = [x for v in per.values() for x in v]
    if not allp:
        return None
    mk = [sum(per[k]) / len(per[k]) for k in per]
    m = sum(mk) / len(mk); sd = math.sqrt(sum((x - m) ** 2 for x in mk) / max(1, len(mk) - 1))
    return len(allp), sum(1 for x in allp if x > 0) / len(allp), sum(allp) / len(allp), m - 1.96 * sd / math.sqrt(len(mk)), m + 1.96 * sd / math.sqrt(len(mk))


if __name__ == "__main__":
    data = json.load(open(CACHE))
    print(f"{len(data)} markets | taker in, taker out (half 1c spread + fee each way)\n")
    best = []
    for L in (2, 5, 10, 30):
        for X in (0.03, 0.05, 0.10):
            for H in (5, 15, 30, 60, "settle"):
                r = run(data, L, X, 0 if H == "settle" else H, H == "settle")
                if r is None or r[0] < 20:
                    continue
                n, wr, ev, lo, hi = r
                best.append((ev, L, X, H, n, wr, lo, hi))
                print(f"  move >= {int(X*100):2d}c in {L:2d}s | exit after {str(H):>6} | trades {n:5d} | win {100*wr:5.1f}% | EV/trade {100*ev:+6.2f}c (95% {100*lo:+.2f} to {100*hi:+.2f})")
    best.sort(reverse=True)
    print("\nbest 5 by EV:")
    for ev, L, X, H, n, wr, lo, hi in best[:5]:
        print(f"  move >= {int(X*100)}c in {L}s, exit {H}: EV {100*ev:+.2f}c (95% {100*lo:+.2f} to {100*hi:+.2f}), n={n}, win {100*wr:.0f}%")
