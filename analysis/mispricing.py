"""Is the favoured side (priced > 50c) mispriced? Hold-to-settlement EV from Kalshi's own tape.

For every settled market in the replay cache, sample the last traded price every `step` seconds.
Favoured side w = side above 50c, price p. Held to settlement it returns (1 if w wins else 0) - p.
Positive average = the favoured side was underpriced (the cheap side overpriced: longshot bias).
95% intervals are clustered by market (samples inside one market are not independent).
Costs: a taker pays about half a 1c spread + 0.07 p (1 - p); a maker pays nothing but has to get
filled (and fills come mostly when the price is moving against it).
"""
import bisect, json, math, os, sys
from collections import defaultdict

CACHE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "output", "ev_tape_cache2.json")


def ci(per_market):
    xs = [sum(v) / len(v) for v in per_market.values() if v]
    n = len(xs)
    if n < 3:
        return float("nan"), float("nan"), float("nan"), n
    m = sum(xs) / n
    sd = math.sqrt(sum((x - m) ** 2 for x in xs) / (n - 1))
    return m, m - 1.96 * sd / math.sqrt(n), m + 1.96 * sd / math.sqrt(n), n


def main(step=15.0):
    data = json.load(open(CACHE))
    pb = [(0.50, 0.60), (0.60, 0.70), (0.70, 0.80), (0.80, 0.90), (0.90, 0.95), (0.95, 0.99)]
    tb = [(600, 900, "10-15m"), (300, 600, "5-10m"), (120, 300, "2-5m"), (60, 120, "1-2m"), (15, 60, "15-60s")]
    cells = defaultdict(lambda: defaultdict(list))   # (pbin, tbin) -> market -> [edge]
    rows = defaultdict(lambda: defaultdict(list))
    cols = defaultdict(lambda: defaultdict(list))
    tot = defaultdict(list)
    for tk, mk in data.items():
        tape = mk["tape"]
        if not tape:
            continue
        times = [x[0] for x in tape]
        close = mk["close"]
        t = close - 900 + step
        while t <= close - 15:
            i = bisect.bisect_right(times, t) - 1
            if i >= 0 and t - times[i] < 10:
                nop = tape[i][1]
                if abs(nop - 0.5) > 1e-9:
                    w = "no" if nop > 0.5 else "yes"
                    p = nop if w == "no" else 1 - nop
                    edge = (1.0 if mk["result"] == w else 0.0) - p
                    left = close - t
                    pi = next((k for k, (a, b) in enumerate(pb) if a <= p < b), None)
                    ti = next((k for k, (a, b, _) in enumerate(tb) if a <= left < b), None)
                    if pi is not None and ti is not None:
                        cells[(pi, ti)][tk].append(edge)
                        rows[pi][tk].append(edge)
                        cols[ti][tk].append(edge)
                        tot[tk].append(edge)
            t += step
    print(f"{len(data)} markets | edge = settle value - price of the favoured side, in cents (+ = underpriced)\n")
    m, lo, hi, n = ci(tot)
    print(f"ALL: {100*m:+.2f}c (95% {100*lo:+.2f} to {100*hi:+.2f}), {n} markets\n")
    print("by price:")
    for k, (a, b) in enumerate(pb):
        m, lo, hi, n = ci(rows[k]); s = sum(len(v) for v in rows[k].values())
        mid = (a + b) / 2
        print(f"  {int(a*100):2d}-{int(b*100):2d}c  {100*m:+6.2f}c (95% {100*lo:+6.2f} to {100*hi:+6.2f})  samples {s:5d}"
              f" | taker cost ~{100*(0.005 + 0.07*mid*(1-mid)):.2f}c")
    print("by time left:")
    for k, (_, _, lab) in enumerate(tb):
        m, lo, hi, n = ci(cols[k]); s = sum(len(v) for v in cols[k].values())
        print(f"  {lab:>6}  {100*m:+6.2f}c (95% {100*lo:+6.2f} to {100*hi:+6.2f})  samples {s:5d}")
    print("\nprice x time left (mean edge c, [samples]):")
    print("        " + "".join(f"{lab:>16}" for _, _, lab in tb))
    for k, (a, b) in enumerate(pb):
        line = f"  {int(a*100):2d}-{int(b*100):2d}c"
        for j in range(len(tb)):
            m, lo, hi, n = ci(cells[(k, j)]); s = sum(len(v) for v in cells[(k, j)].values())
            line += f"{(f'{100*m:+.1f}' + ('*' if lo > 0 or hi < 0 else '') + f' [{s}]') if s else '-':>16}"
        print(line)
    print("\n* = 95% interval excludes zero")


if __name__ == "__main__":
    main(float(sys.argv[1]) if len(sys.argv) > 1 else 15.0)
