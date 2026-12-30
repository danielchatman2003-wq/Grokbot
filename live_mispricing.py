"""Read-only: watch every live game for a while and list only the gaps that stay. Places no orders.
usage: python3 live_mispricing.py [seconds] [cents]     default 60 seconds, 1c after the fee
"""
import collections, sys, time
SECS = int(sys.argv[1]) if len(sys.argv) > 1 else 60; EDGE = float(sys.argv[2]) / 100 if len(sys.argv) > 2 else 0.01; sys.argv = ["x"]
from concurrent.futures import ThreadPoolExecutor
import mispricing as M, odds_live as o
TENNIS = ("KXITFMATCH", "KXITFWMATCH", "KXATPMATCH", "KXWTAMATCH", "KXATPCHALLENGERMATCH", "KXWTACHALLENGERMATCH")
real = M.games; M.games = lambda sp, live: real(sp, True) if live else []

def tennis():
    G = [g for g in real_h2h()]; R = []; n = set(); W = collections.defaultdict(list)
    for s in TENNIS:
        for m in M.markets(s): W[m["event_ticker"]].append(m)
    for e, ms in W.items():
        if len(ms) != 2 or not G: continue
        f = o.find(G, {m["ticker"]: m["yes_sub_title"] for m in ms})
        if not f: continue
        g, team = f
        for m in ms:
            P = []; twin = False
            for b, age, K in g["B"]:
                p = M.pair(K.get("h2h", []), team[m["ticker"]])
                if not p or b in M.TWINS and twin: continue
                twin |= b in M.TWINS; P.append((b, o.devig(*p), age))
            a, bid = float(m.get("yes_ask_dollars") or 0), float(m.get("yes_bid_dollars") or 0)
            if len(P) < M.MIN_BOOKS or not (0.05 < a < 0.95 and 0 < bid < a): continue
            n.add(e); v = M.S.median(p for _, p, _ in P)
            R.append(dict(edge=v - a - o.fee(a), low=min(p for _, p, _ in P) - a - o.fee(a), v=v, a=a, gap=a - bid, side="YES", what=m["yes_sub_title"] + " wins", kind="TENNIS", game=f"{g['away_team']} v {g['home_team']}", t=m["ticker"], books=" ".join(f"{b}:{100*p:.1f}" for b, p, _ in P), other=0, vol=float(m.get("volume_fp") or 0)))
    return "tennis", len(n), R
def real_h2h():
    now = time.time()
    return [dict(home_team=g["home_team"], away_team=g["away_team"], B=[(b["key"], now - (b.get("verified_at_ms") or 0) / 1000, {m["key"]: m["outcomes"] for m in b["markets"]}) for b in g.get("bookmakers", [])
            if b["key"] not in o.SKIP_BOOKS and now - (b.get("verified_at_ms") or 0) / 1000 <= M.LIVE_AGE])
            for g in o.api("/sports/tennis/odds", regions="us,us2,eu", markets="h2h", oddsFormat="american", live="true", include="verification")]
H = collections.defaultdict(list); info = {}; looks = 0; Z = list(M.SPORTS) + ["tennis"]; t0 = time.time(); live = {}
with ThreadPoolExecutor(4) as pool:
    while time.time() - t0 < SECS:
        a = time.time(); nxt = []
        def one(z):
            try: return z, (tennis() if z == "tennis" else M.sport(z))
            except Exception as ex: return z, str(ex)[:120]
        for z, x in pool.map(one, Z):
            if isinstance(x, str): print("skipped", z, x, flush=True); nxt.append(z) if "429" in x else None; continue
            sp, n, R = x; live[sp] = max(n, live.get(sp, 0))
            if n: nxt.append(z)                                # sports with nothing live are not asked again
            for y in R: k = (y["t"], y["side"]); H[k].append((a - t0, y["edge"], y["a"], y["v"], y["low"])); info[k] = y
        looks += 1; Z = nxt
        if not Z: break
        time.sleep(max(0.5, 8 - (time.time() - a)))
print("live games compared:", {k: v for k, v in live.items() if v} or "none", "|", looks, "looks,", len(H), "prices")
E = [x[1] for L in H.values() for x in L]
if E: print(f"average {100*M.S.mean(E):+.1f}c after the fee")
K = []
for k, L in H.items():
    good = [x for x in L if x[1] >= EDGE - 1e-9]
    if good: K.append((len(good) / looks, min(x[1] for x in L[-3:]), k, L))
K.sort(key=lambda x: (-(x[0] >= .7), -x[1])); print(sum(x[0] >= .7 for x in K), f"stayed {100*EDGE:.0f}c+ most of the time;", sum(x[0] < .7 for x in K), "only flashed")
for frac, _, k, L in K[:14]:
    y = info[k]; print(f"\n{'STAYED ' if frac >= .7 else 'flashed'} {frac:.0%} | {y['kind']} {y['side']} {y['what']} | {y['game']} | {k[0]}\n   edge {[round(100*x[1],1) for x in L]}\n   Kalshi price {[round(100*x[2]) for x in L]}  books {[round(100*x[3],1) for x in L]}\n   now {y['books']} | {y['other']} elsewhere | gap {100*y['gap']:.0f}c vol {y['vol']:.0f}")
