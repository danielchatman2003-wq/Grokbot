"""Coinbase-led momentum scalping on Kalshi, replayed on settled KXBTC15M markets.

Signal: the Coinbase price moves >= $X over the last L seconds. Up -> buy YES, down -> buy NO
(momentum relative to the price to beat: the move pushes BTC toward / away from K).
Entry: a taker buy on Kalshi at the side's last traded price `delay` seconds after the signal,
plus half a 1c spread plus the fee. Exits:
  * target T: a resting maker sell at entry + T (no fee), filled by the first later print at or
    above it (optimistic on queue); if not filled within H seconds, sell as a taker at H.
  * time: sell as a taker after H seconds.
One trade at a time per market, 5 s cooldown, entries 30 s+ before the close, prices 10-90c.
"""
import bisect, json, math, os, sys
from collections import defaultdict

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "output")
fee = lambda p: 0.07 * p * (1 - p)


def kalshi_side(tape_t, tape_p, t, w):
    i = bisect.bisect_right(tape_t, t) - 1
    if i < 0:
        return None
    nop = tape_p[i]
    return nop if w == "no" else 1 - nop


def run(data, cb, L, X, delay, T, H):
    per = defaultdict(list)
    for tk, mk in data.items():
        close = mk["close"]
        tape_t = [x[0] for x in mk["tape"]]; tape_p = [x[1] for x in mk["tape"]]
        s = int(close - 900) + L
        ready = 0
        while s < close - 30:
            a, b = cb.get(s - L), cb.get(s)
            if a is None or b is None or s < ready:
                s += 1; continue
            mv = b - a
            if abs(mv) < X:
                s += 1; continue
            w = "yes" if mv > 0 else "no"
            p = kalshi_side(tape_t, tape_p, s + delay, w)
            if p is None or not (0.10 <= p <= 0.90):
                s += 1; continue
            buy = p + 0.005
            cost = buy + fee(buy)
            t0 = s + delay
            exit_val = None
            if T is not None:
                tgt = round(buy + T, 3)
                j = bisect.bisect_right(tape_t, t0)
                while j < len(tape_t) and tape_t[j] <= t0 + H:
                    q = tape_p[j] if w == "no" else 1 - tape_p[j]
                    if q >= tgt - 1e-9:
                        exit_val = tgt; break
                    j += 1
            if exit_val is None:
                q = kalshi_side(tape_t, tape_p, min(t0 + H, close - 1), w)
                sell = max(0.0, q - 0.005)
                exit_val = sell - fee(sell)
            per[tk].append(exit_val - cost)
            ready = int(t0 + H) + 5
            s = ready
    allp = [x for v in per.values() for x in v]
    if len(allp) < 15:
        return None
    mk = [sum(v) / len(v) for v in per.values()]
    m = sum(mk) / len(mk); sd = math.sqrt(sum((x - m) ** 2 for x in mk) / max(1, len(mk) - 1))
    return (len(allp), sum(1 for x in allp if x > 0) / len(allp), sum(allp) / len(allp),
            m - 1.96 * sd / math.sqrt(len(mk)), m + 1.96 * sd / math.sqrt(len(mk)))


if __name__ == "__main__":
    data = json.load(open(os.path.join(OUT, "ev_tape_cache2.json")))
    cb = {int(k): v for k, v in json.load(open(os.path.join(OUT, "cb_seconds.json"))).items()}
    # forward-fill seconds with no trade
    lo, hi = min(cb), max(cb); last = None
    for s in range(lo, hi + 1):
        if s in cb: last = cb[s]
        elif last is not None: cb[s] = last
    data = {k: v for k, v in data.items() if v["close"] - 900 >= lo and v["close"] <= hi}
    print(f"{len(data)} markets with Coinbase history | taker in (half spread + fee)\n")
    res = []
    for L in (1, 3, 5, 10):
        for X in (10, 20, 30, 50):
            for delay in (0, 1):
                for T, H in ((0.02, 15), (0.03, 30), (0.05, 60), (None, 5), (None, 15), (None, 30), (None, 60)):
                    r = run(data, cb, L, X, delay, T, H)
                    if r is None:
                        continue
                    n, wr, ev, lo_, hi_ = r
                    res.append((ev, L, X, delay, T, H, n, wr, lo_, hi_))
    res.sort(key=lambda x: x[0], reverse=True)
    def show(x):
        ev, L, X, delay, T, H, n, wr, lo_, hi_ = x
        ex = f"target +{int(T*100)}c (else sell at {H}s)" if T else f"sell after {H}s"
        sig = '*' if lo_ > 0 else ''
        return (f"  CB ${X:>2} in {L:>2}s | delay {delay}s | {ex:<28} | trades {n:4d} | win {100*wr:5.1f}% |"
                f" EV/trade {100*ev:+6.2f}c (95% {100*lo_:+.2f} to {100*hi_:+.2f}){sig}")
    print("best 15:")
    for x in res[:15]: print(show(x))
    print("\nworst 5:")
    for x in res[-5:]: print(show(x))
    pos = [x for x in res if x[8] > 0]
    print(f"\n{len(res)} combinations tested | EV > 0: {sum(1 for x in res if x[0] > 0)} | 95% interval above 0: {len(pos)}")
