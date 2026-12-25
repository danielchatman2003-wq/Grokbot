"""Backtest: NBA pair base + fair-value resting orders (maker only, no fees).

Each game: start holding 1 of each team (the 100c pair base, assumed bought at $1.00 at tip-off).
Fair value from the live score: home win prob = Phi((lead + m0*f) / (SIGMA*sqrt(f))), f = minutes left / 48,
m0 = the pre-game market's implied margin (SIGMA * Phi^-1(home price at tip)).
Resting orders on each team X, re-priced on every trade from plays at least LAG seconds old:
  ask (sell 1) at fair + M  while we hold X           -> fills when a buyer lifts X at >= our ask
  bid (buy 1)  at fair - M  while we hold < 1 + MAXADD -> fills when a seller hits X at <= our bid
Orders are pulled for PULL seconds after a score change (as we would see it), one fill per side per COOL s.
At the end every contract held pays $1 if its team won. Maker fills only, so no fees.
Run: python3 nba_fv_backtest.py"""
import bisect, glob, itertools, json, math, statistics
from datetime import datetime

SIGMA = 13.0
ts = lambda s: datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
Phi = lambda x: 0.5 * (1 + math.erf(x / math.sqrt(2)))


def Phi_inv(p):
    lo, hi = -6.0, 6.0
    for _ in range(60):
        mid = (lo + hi) / 2
        if Phi(mid) < p: lo = mid
        else: hi = mid
    return (lo + hi) / 2


def minutes_left(per, clock):
    try:
        if ":" in clock: mm, ss = clock.split(":"); c = int(mm) + float(ss) / 60
        else: c = float(clock) / 60
    except Exception:
        c = 0.0
    return (4 - per) * 12 + c if per <= 4 else c


def load(f):
    g = json.load(open(f))
    plays = sorted(((ts(p["w"]), p) for p in g["plays"] if p["h"] is not None), key=lambda x: x[0])
    tip, end = plays[0][0], plays[-1][0]
    keys = list(g["markets"])
    home_k = [k for k in keys if g["markets"][k]["espn"] == g["home"]][0]
    away_k = [k for k in keys if k != home_k][0]
    tr = []
    for k in keys:
        for x in g["markets"][k]["trades"]:
            if isinstance(x, list): tr.append((x[0], k, x[1] / 100, "yes" if x[2] == "y" else "no"))
            else: tr.append((ts(x["created_time"]), k, float(x["yes_price_dollars"]), x["taker_side"]))
    tr.sort()
    pre = [p for t, k, p, s in tr if k == home_k and t < tip]
    p0 = min(max(pre[-1] if pre else 0.5, 0.03), 0.97)
    return {"event": g["event"], "plays": plays, "pt": [t for t, _ in plays], "tip": tip, "end": end, "trades": tr,
            "home": home_k, "away": away_k, "m0": SIGMA * Phi_inv(p0),
            "win": {k: 1 if g["markets"][k]["result"] == "yes" else 0 for k in keys}}


def fair_home(g, i):
    _, p = g["plays"][i]
    lead = p["h"] - p["a"]
    f = max(minutes_left(p["per"], p["clock"]), 0.05) / 48
    return Phi((lead + g["m0"] * f) / (SIGMA * math.sqrt(f)))


def run(g, M, LAG, MAXADD, PULL, COOL=10):
    hold = {g["home"]: 1, g["away"]: 1}; cash = -1.00
    last_fill = {}; fills = []
    last_i, last_score, score_t = -1, None, -1e9
    for t, k, px, side in g["trades"]:
        if t < g["tip"] or t > g["end"]: continue
        i = bisect.bisect_right(g["pt"], t - LAG) - 1
        if i < 0: continue
        if i != last_i:
            p = g["plays"][i][1]; sc = (p["h"], p["a"])
            if sc != last_score:
                if last_score is not None: score_t = g["plays"][i][0] + LAG     # when we would have seen it
                last_score = sc
            last_i = i
            fh = fair_home(g, i)
        if t - score_t < PULL: continue
        fv = fh if k == g["home"] else 1 - fh
        ask = math.ceil((fv + M) * 100 - 1e-9) / 100
        bid = math.floor((fv - M) * 100 + 1e-9) / 100
        if side == "yes" and hold[k] >= 1 and ask <= 0.99 and px >= ask - 1e-9 and t - last_fill.get((k, "s"), -1e9) > COOL:
            hold[k] -= 1; cash += ask; last_fill[(k, "s")] = t; fills.append(("sell", k, ask, round(fv, 3)))
        elif side == "no" and hold[k] < 1 + MAXADD and bid >= 0.01 and px <= bid + 1e-9 and t - last_fill.get((k, "b"), -1e9) > COOL:
            hold[k] += 1; cash -= bid; last_fill[(k, "b")] = t; fills.append(("buy", k, bid, round(fv, 3)))
    pnl = cash + sum(hold[k] * g["win"][k] for k in hold)
    return pnl, fills, hold


def main():
    games = []
    for f in sorted(glob.glob("data/nba_fv/*.json")):
        try: games.append(load(f))
        except Exception as ex: print("skip", f, str(ex)[:80])
    print(f"games: {len(games)}\n")
    # model sanity: how often did the model's favourite at half-time win?
    calib = []
    for g in games:
        i = bisect.bisect_right(g["pt"], g["tip"] + 0) - 1
        for j, (t, p) in enumerate(g["plays"]):
            if p["per"] == 3: calib.append((fair_home(g, j), g["win"][g["home"]])); break
    if calib:
        b = sum((p - y) ** 2 for p, y in calib) / len(calib)
        print(f"model check at start of 3rd quarter: Brier {b:.3f} (0.25 = coin flip; lower is better)\n")
    print(f"{'M':>5} {'LAG':>4} {'adds':>4} {'pull':>4} | {'total':>8} {'per game':>8} {'win games':>9} {'worst':>7} {'best':>6} {'fills/g':>7}")
    res = []
    for M, LAG, MAXADD, PULL in itertools.product([0.03, 0.05, 0.08, 0.12], [3, 10], [0, 2], [0, 20]):
        pn = []; nf = 0
        for g in games:
            p, fl, _ = run(g, M, LAG, MAXADD, PULL); pn.append(p); nf += len(fl)
        tot = sum(pn)
        res.append((tot, M, LAG, MAXADD, PULL))
        print(f"{M:5.2f} {LAG:4d} {MAXADD:4d} {PULL:4d} | {100*tot:+7.0f}c {100*tot/len(games):+7.1f}c {100*sum(p > 0 for p in pn)/len(games):8.0f}% "
              f"{100*min(pn):+6.0f}c {100*max(pn):+5.0f}c {nf/len(games):7.1f}")
    best = max(res)
    print(f"\nbest: M {best[1]} LAG {best[2]} adds {best[3]} pull {best[4]} -> {100*best[0]:+.0f}c over {len(games)} games")


if __name__ == "__main__":
    main()
