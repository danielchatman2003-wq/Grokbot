import sys, glob, bisect, statistics
sys.path.insert(0, "/home/user/Grokbot")
import nba_fv_backtest as b
games = []
for f in sorted(glob.glob("data/nba_fv/*.json")):
    try: games.append(b.load(f))
    except Exception: pass
# 1. model vs market at fixed game moments
for label, per, cl in [("end of Q1", 2, "12:00"), ("halftime", 3, "12:00"), ("start of Q4", 4, "12:00"), ("6 min left", 4, "6:00")]:
    mod, mkt, n = 0, 0, 0
    for g in games:
        j = next((j for j, (t, p) in enumerate(g["plays"]) if (p["per"], b.minutes_left(p["per"], p["clock"])) and (p["per"] > per or (p["per"] == per and b.minutes_left(p["per"], p["clock"]) <= b.minutes_left(per, cl)))), None)
        if j is None: continue
        t0 = g["plays"][j][0]
        hp = [px for t, k, px, s in g["trades"] if k == g["home"] and t0 - 60 <= t <= t0]
        if not hp: continue
        y = g["win"][g["home"]]; fm = b.fair_home(g, j); pm = hp[-1]
        mod += (fm - y) ** 2; mkt += (pm - y) ** 2; n += 1
    print(f"{label:12s} n={n:3d} | Brier model {mod/n:.4f} | market {mkt/n:.4f} | {'MODEL better' if mod < mkt else 'MARKET better'}")
# 2. timing: for scoring plays that change the lead by 3, when does the Kalshi home price move vs ESPN's wallclock?
lags = []
for g in games:
    ht = [(t, px) for t, k, px, s in g["trades"] if k == g["home"]]
    tt = [t for t, _ in ht]
    for j in range(1, len(g["plays"])):
        (t1, p1), (t0, p0) = g["plays"][j], g["plays"][j - 1]
        d = (p1["h"] - p1["a"]) - (p0["h"] - p0["a"])
        if abs(d) != 3 or p1["per"] < 2: continue
        i0 = bisect.bisect_left(tt, t1 - 30)
        before = [px for t, px in ht[i0:bisect.bisect_left(tt, t1 - 15)]]
        if not before: continue
        base = statistics.median(before); sgn = 1 if d > 0 else -1
        for t, px in ht[bisect.bisect_left(tt, t1 - 15):bisect.bisect_left(tt, t1 + 30)]:
            if sgn * (px - base) >= 0.02: lags.append(t - t1); break
if lags:
    lags.sort(); q = lambda p: lags[int(p * (len(lags) - 1))]
    print(f"\nKalshi price moves 2c+ relative to ESPN's play timestamp (3-pt plays, n={len(lags)}): "
          f"10% {q(.1):+.1f}s | median {q(.5):+.1f}s | 90% {q(.9):+.1f}s  (negative = Kalshi moved BEFORE ESPN's timestamp)")
