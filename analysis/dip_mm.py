"""'Buy the dip, sell when it comes back' market making, replayed on Kalshi's trade tape.

Rest a bid `off` below the current price of a side (re-anchored to every new print while flat).
Back of the queue: filled only when a print trades BELOW our bid. Then sell at the anchor price
(where the market was when we posted), filled only when a print trades ABOVE it... no: AT or above
it with a taker buying our side (optimistic on queue) -- both versions are reported.
Stop: none, or a print `stop` below our entry. Unsold contracts settle at $1/$0.
Sides: both YES and NO, or only the favoured side (>50c). 1 contract at a time per side.
"""
import json, math, os, sys
from collections import defaultdict

CACHE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "output", "ev_tape_cache2.json")


def run(data, off, stop, sides, strict_exit):
    per = defaultdict(list)
    for tk, mk in data.items():
        tape, close, res = mk["tape"], mk["close"], mk["result"]
        st = {}
        for w in ("yes", "no"):
            st[w] = {"anchor": None, "pos": None}
        for t, nop, taker in tape:
            for w in ("yes", "no"):
                q = nop if w == "no" else round(1 - nop, 4)
                s = st[w]
                if s["pos"] is None:
                    fav_ok = sides == "both" or q > 0.5
                    if t > close - 15 or not fav_ok or not (0.10 <= q - off and q <= 0.90):
                        s["anchor"] = None
                        continue
                    if s["anchor"] is None or q >= s["anchor"]:
                        s["anchor"] = q                                    # (re)post bid at anchor - off
                    elif q < s["anchor"] - off - 1e-9:                     # traded through our bid
                        s["pos"] = (s["anchor"] - off, s["anchor"], t)
                    continue
                e, target, t0 = s["pos"]
                hit = q > target + 1e-9 if strict_exit else (q >= target - 1e-9 and taker == w)
                if hit:
                    per[tk].append(target - e); s["pos"], s["anchor"] = None, None
                elif stop is not None and q <= e - stop + 1e-9:
                    per[tk].append(q - e); s["pos"], s["anchor"] = None, None
        for w in ("yes", "no"):
            if st[w]["pos"] is not None:
                e = st[w]["pos"][0]
                per[tk].append((1.0 if res == w else 0.0) - e)
    allp = [x for v in per.values() for x in v]
    if not allp:
        return None
    mk = [sum(per[k]) for k in data]
    m = sum(mk) / len(mk); sd = math.sqrt(sum((x - m) ** 2 for x in mk) / (len(mk) - 1))
    wins = [x for x in allp if x > 0]; losses = [x for x in allp if x <= 0]
    return (len(allp), len(wins) / len(allp), sum(wins) / max(1, len(wins)), sum(losses) / max(1, len(losses)),
            sum(allp) / len(allp), m, m - 1.96 * sd / math.sqrt(len(mk)), m + 1.96 * sd / math.sqrt(len(mk)))


if __name__ == "__main__":
    data = json.load(open(CACHE))
    print(f"{len(data)} markets\n")
    for strict, lab in ((True, "exit only when price trades ABOVE target (back of queue)"),
                        (False, "exit when a buyer trades AT target (front of queue)")):
        print("=== " + lab + " ===")
        for sides in ("both", "favoured"):
            for off in (0.02, 0.03, 0.05):
                for stop in (None, 0.10, 0.20):
                    r = run(data, off, stop, sides, strict)
                    if r is None:
                        continue
                    n, wr, aw, al, ev, m, lo, hi = r
                    print(f"  {sides:>8} | bid {int(off*100)}c below | stop {'none' if stop is None else str(int(stop*100))+'c':>4} | trades {n:5d}"
                          f" | win {100*wr:5.1f}% +{100*aw:.2f}c / loss {100*al:+.2f}c | EV/trade {100*ev:+.2f}c"
                          f" | per market {100*m:+.1f}c (95% {100*lo:+.1f} to {100*hi:+.1f})")
        print()
