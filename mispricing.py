"""One look, read-only: every winner, spread and total market on Kalshi against the devigged sportsbook price for the same line. Places no orders.
A row counts when MIN_BOOKS or more independent books, each checked by the odds feed recently, price the exact same line; the fee for buying right
away is taken off. Books that share one odds supplier (TWINS) count once. "elsewhere" = books whose own line is a different number: when that is most of
them, the books left on this line are usually the slow ones, so trust the row less.
usage: python3 mispricing.py [cents]        smallest edge after the fee to list (default 1)
"""
import datetime as dt, statistics as S, sys, time
from concurrent.futures import ThreadPoolExecutor
SHOW = float(sys.argv[1]) / 100 if len(sys.argv) > 1 else 0.01; sys.argv = ["x"]
import odds_live as o
from kalshi_client import KalshiREST

SPORTS = [("KXNBA", "basketball_nba"), ("KXNHL", "icehockey_nhl"), ("KXNFL", "americanfootball_nfl"), ("KXNCAAF", "americanfootball_ncaaf"), ("KXNCAAMB", "basketball_ncaab"),
          ("KXNCAAWB", "basketball_wncaab"), ("KXEUROLEAGUE", "basketball_euroleague"), ("KXKHL", "icehockey_khl")]
MIN_BOOKS, LIVE_AGE, PRE_AGE, DAYS = 2, 20, 300, 4
TWINS = {"betrivers", "betrivers_ca", "parx", "unibet", "ballybet", "rushbet", "paf", "atg", "pmu"}      # same numbers at the same second
r = KalshiREST(); ts = lambda s: dt.datetime.fromisoformat(s.replace("Z", "+00:00"))

def games(sport, live):
    q = dict(regions="us,us2", markets="h2h,spreads,totals", oddsFormat="american", include="verification")
    if live: q["live"] = "true"
    t0 = time.time(); G = o.api(f"/sports/{sport}/odds", **q); now = time.time(); out = []
    for g in G:
        started = ts(g["commence_time"]).timestamp() < now
        if started != live: continue
        B = []
        for b in g.get("bookmakers", []):
            if b["key"] in o.SKIP_BOOKS: continue
            age = now - (b.get("verified_at_ms") or 0) / 1000
            if age <= (LIVE_AGE if live else PRE_AGE): B.append((b["key"], age, {m["key"]: m["outcomes"] for m in b["markets"]}))
        out.append(dict(home_team=g["home_team"], away_team=g["away_team"], start=ts(g["commence_time"]), live=live, B=B))
    return out
def pair(O, name, point=None, other=None):
    """(our price, the other side's price) at exactly this line, or None"""
    a = [x for x in O if x["name"] == name and (point is None or x.get("point") == point)]; b = [x for x in O if x["name"] != name and (other is None or x.get("point") == other)]
    if len(a) != 1 or len(b) != 1 or len(O) > 2 and point is None: return None
    p, q = o.prob(float(a[0]["price"])), o.prob(float(b[0]["price"])); return (p, q) if 0.98 < p + q < 1.15 else None
def markets(series):
    M = []; cur = ""
    while True:
        try: d = r._get("/markets", {"series_ticker": series, "status": "open", "limit": 1000, **({"cursor": cur} if cur else {})})
        except Exception as ex:
            if "404" in str(ex): return M
            raise
        M += d["markets"]; cur = d.get("cursor")
        if not cur: return M
def sport(z):
    pre, sp = z; G = games(sp, False) + games(sp, True); W = {}; R = []; seen = set()
    for m in markets(pre + "GAME"): W.setdefault(m["event_ticker"].split("-", 1)[1], []).append(m)
    link = {}
    for k, ms in W.items():
        if len(ms) != 2: continue
        try: day = dt.datetime.strptime(k[:7], "%y%b%d").date()
        except ValueError: continue
        f = o.find([g for g in G if (g["start"] - dt.timedelta(hours=5)).date() == day], {m["ticker"]: m["yes_sub_title"] for m in ms})
        if f and (day - dt.date.today()).days <= DAYS: link[k] = (f[0], {m["yes_sub_title"]: f[1][m["ticker"]] for m in ms})
    for kind in ("GAME", "SPREAD", "TOTAL"):
        for m in ([x for v in W.values() for x in v] if kind == "GAME" else markets(pre + kind)):
            k = m["event_ticker"].split("-", 1)[1]
            if k not in link: continue
            g, team = link[k]; line = m.get("floor_strike"); bid, ask = float(m.get("yes_bid_dollars") or 0), float(m.get("yes_ask_dollars") or 0); Y, N = [], []; twin = False; else_ = set()
            if kind == "SPREAD":
                name = next((n for n in team if m["yes_sub_title"].startswith(n + " wins by")), None)
                if name is None: continue
            for b, age, K in g["B"]:
                if kind == "GAME": p = pair(K.get("h2h", []), team[m["yes_sub_title"]])
                elif kind == "SPREAD": p = pair(K.get("spreads", []), team[name], -line, line)
                else: p = pair(K.get("totals", []), "Over", line, line)
                if not p and K.get({"GAME": "h2h", "SPREAD": "spreads", "TOTAL": "totals"}[kind]): else_.add("twins" if b in TWINS else b)
                if p and b in TWINS:
                    if twin: continue
                    twin = True
                if p: Y.append((b, o.devig(*p), age)); N.append((b, o.devig(p[1], p[0]), age))
            if len(Y) < MIN_BOOKS: continue
            seen.add(k)
            for side, P, a in (("YES", Y, ask), ("NO", N, 1 - bid)):
                if not (0.05 < a < 0.95 and 0 < bid < ask < 1): continue
                v = S.median(p for _, p, _ in P); R.append(dict(edge=v - a - o.fee(a), low=min(p for _, p, _ in P) - a - o.fee(a), v=v, a=a, gap=ask - bid, side=side, what=m["yes_sub_title"], kind=kind, live=g["live"],
                    game=f"{g['away_team']} at {g['home_team']}", start=g["start"], t=m["ticker"], books=" ".join(f"{b}:{100*p:.1f}" for b, p, _ in sorted(P, key=lambda x: -x[1])), n=len(P), other=len(else_), age=max(x[2] for x in P), vol=float(m.get("volume_fp") or 0)))
    return sp, len(seen), R
def scan():
    out = []
    with ThreadPoolExecutor(3) as p:
        for f in [p.submit(sport, z) for z in SPORTS]:
            try: out.append(f.result())
            except Exception as ex: print("skipped:", str(ex)[:140])
    return out
if __name__ == "__main__":
    X = scan(); A = [x for _, _, R in X for x in R]
    for sp, n, R in X:
        print(f"{sp:24s} {n:3d} games, {len(R):4d} prices compared" + (f", average {100*S.mean(x['edge'] for x in R):+.1f}c, best {100*max(x['edge'] for x in R):+.1f}c" if R else ""))
    H = sorted((x for x in A if x["edge"] >= SHOW), key=lambda x: -x["edge"]); print(f"\n{len(H)} at {100*SHOW:.0f}c or more after the fee, of {len(A)}")
    for x in H[:25]:
        print(f"{100*x['edge']:+.1f}c {'LIVE ' if x['live'] else ''}{x['kind']} {x['side']} {x['what']} | {x['game']} {x['start']:%m-%d %H:%M}\n     buy at {100*x['a']:.0f}, books say {100*x['v']:.1f}, worst book {100*x['low']:+.1f}c, Kalshi gap {100*x['gap']:.0f}c, vol {x['vol']:.0f}, checked within {x['age']:.0f}s | {x['books']} | {x['other']} books elsewhere | {x['t']}")
