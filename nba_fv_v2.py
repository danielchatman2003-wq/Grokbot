import sys, glob, bisect, math, itertools, collections
sys.path.insert(0, "/home/user/Grokbot")
import nba_fv_backtest as b
games = []
for f in sorted(glob.glob("data/nba_fv/*.json")):
    try: games.append(b.load(f))
    except Exception: pass
games.sort(key=lambda g: g["tip"])

def run2(g, M, W, START_MIN, JUMP, LAG=3, MAXADD=2, PULL=20, COOL=10):
    """W = weight on the model (rest on the market's recent price). Trade only with <= START_MIN game minutes left.
    Skip when that market traded JUMP+ away from 10 s earlier (news we may not have seen)."""
    hold = {g["home"]: 1, g["away"]: 1}; cash = -1.0; lastf = {}
    recent = {g["home"]: collections.deque(), g["away"]: collections.deque()}
    last_i, last_sc, sc_t, fh, mleft = -1, None, -1e9, 0.5, 48
    for t, k, px, side in g["trades"]:
        dq = recent[k]; dq.append((t, px))
        while dq and dq[0][0] < t - 10: dq.popleft()
        if t < g["tip"] or t > g["end"]: continue
        i = bisect.bisect_right(g["pt"], t - LAG) - 1
        if i < 0: continue
        if i != last_i:
            p = g["plays"][i][1]; sc = (p["h"], p["a"])
            if sc != last_sc:
                if last_sc is not None: sc_t = g["plays"][i][0] + LAG
                last_sc = sc
            last_i = i; fh = b.fair_home(g, i); mleft = b.minutes_left(p["per"], p["clock"]) + (0 if p["per"] <= 4 else 0)
        if mleft > START_MIN or t - sc_t < PULL: continue
        if abs(px - dq[0][1]) >= JUMP: continue
        mkt = dq[0][1] if len(dq) > 1 else px
        fv_model = fh if k == g["home"] else 1 - fh
        fv = W * fv_model + (1 - W) * mkt
        ask = math.ceil((fv + M) * 100 - 1e-9) / 100; bid = math.floor((fv - M) * 100 + 1e-9) / 100
        if side == "yes" and hold[k] >= 1 and ask <= 0.99 and px >= ask - 1e-9 and t - lastf.get((k, "s"), -1e9) > COOL:
            hold[k] -= 1; cash += ask; lastf[(k, "s")] = t
        elif side == "no" and hold[k] < 1 + MAXADD and bid >= 0.01 and px <= bid + 1e-9 and t - lastf.get((k, "b"), -1e9) > COOL:
            hold[k] += 1; cash -= bid; lastf[(k, "b")] = t
    return cash + sum(hold[k] * g["win"][k] for k in hold)

half = len(games) // 2
print(f"games {len(games)} (older {half} / newer {len(games)-half})")
print(f"{'M':>5} {'W':>4} {'start':>5} {'jump':>5} | {'older':>8} {'newer':>8} | {'all/game':>8} {'win%':>5} {'worst':>6}")
rows = []
for M, W, S, J in itertools.product([0.04, 0.06, 0.08, 0.12], [0.5, 0.8], [24, 12, 6], [0.04, 0.08]):
    p = [run2(g, M, W, S, J) for g in games]
    pa, pb = p[:half], p[half:]
    rows.append((sum(p), M, W, S, J, sum(pa)/len(pa), sum(pb)/len(pb), sum(x > 0 for x in p)/len(p), min(p), len(p)))
for r in sorted(rows, reverse=True)[:12] + sorted(rows)[:3]:
    tot, M, W, S, J, a, bb, wr, mn, n = r
    print(f"{M:5.2f} {W:4.1f} {S:5d} {J:5.2f} | {100*a:+7.1f}c {100*bb:+7.1f}c | {100*tot/n:+7.1f}c {100*wr:4.0f}% {100*mn:+5.0f}c")
