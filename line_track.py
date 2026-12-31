"""Paper only, places no orders: does Kalshi's price before a game miss what the sportsbooks agree on, and would buying the gaps have made money?
Each look saves every winner price for games starting in the next HOURS: Kalshi's bid and ask, the books' middle price with their cut removed, and how many books.
A sport is only asked for when Kalshi has games starting soon, so the odds credits last the month.
usage: python3 line_track.py            take one look
       python3 line_track.py --report   settle finished games and show profit by size of the gap
Data: track/line_track.csv (kept in the repo, because this machine is wiped now and then)."""
import csv, datetime as dt, os, statistics as S, sys, time
REPORT = "--report" in sys.argv; sys.argv = sys.argv[:1]
from concurrent.futures import ThreadPoolExecutor
import odds_live as o
from kalshi_client import KalshiREST

SPORTS = {"basketball_nba": ["KXNBAGAME"], "icehockey_nhl": ["KXNHLGAME"], "americanfootball_nfl": ["KXNFLGAME"], "americanfootball_ncaaf": ["KXNCAAFGAME"], "basketball_ncaab": ["KXNCAAMBGAME"],
          "basketball_wncaab": ["KXNCAAWBGAME"], "basketball_euroleague": ["KXEUROLEAGUEGAME"], "icehockey_khl": ["KXKHLGAME"], "tennis": ["KXATPMATCH", "KXWTAMATCH", "KXATPCHALLENGERMATCH", "KXWTACHALLENGERMATCH"],
          "mma_mixed_martial_arts": ["KXUFCFIGHT"], "soccer_epl": ["KXEPLGAME"], "soccer_spain_la_liga": ["KXLALIGAGAME"], "soccer_italy_serie_a": ["KXSERIEAGAME"], "soccer_germany_bundesliga": ["KXBUNDESLIGAGAME"],
          "soccer_france_ligue_one": ["KXLIGUE1GAME"], "soccer_uefa_champs_league": ["KXUCLGAME"], "soccer_usa_mls": ["KXMLSGAME"], "baseball_mlb": ["KXMLBGAME"], "basketball_wnba": ["KXWNBAGAME"]}
HOURS, MIN_BOOKS, MAX_AGE, KEEP = 7, 2, 900, 200          # KEEP: credits never touched by this program
TWINS = {"betrivers", "parx", "unibet", "ballybet", "rushbet", "paf", "atg", "pmu"}       # one odds supplier: counts once
FILE = "track/line_track.csv"; r = KalshiREST(); ts = lambda s: dt.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()

def soon(series, now):
    E, cur = {}, ""
    while True:
        try: d = r._get("/markets", {"series_ticker": series, "status": "open", "limit": 1000, **({"cursor": cur} if cur else {})})
        except Exception as ex:
            if "404" in str(ex): return E
            raise
        for m in d["markets"]:
            x = m.get("expected_expiration_time")
            if x and 0 < ts(x) - now < (HOURS + 5) * 3600: E.setdefault(m["event_ticker"], []).append(m)
        cur = d.get("cursor")
        if not cur: return E
def chance(book, team):
    m = next((m for m in book.get("markets", []) if m["key"] == "h2h"), None)
    if not m or len(m["outcomes"]) not in (2, 3): return None
    p = {x["name"]: o.prob(float(x["price"])) for x in m["outcomes"]}; t = sum(p.values())
    if team not in p or not 0.98 < t < 1.20: return None
    return o.devig(p[team], t - p[team]) if len(p) == 2 else p[team] / t
def books(g, team, now):
    P, twin = {}, False
    for b in g.get("bookmakers", []):
        if b["key"] in o.SKIP_BOOKS: continue
        u = b.get("last_update")
        if not u or now - ts(u) > MAX_AGE: continue
        p = chance(b, team)
        if p is None or (b["key"] in TWINS and twin): continue
        twin |= b["key"] in TWINS; P[b["key"]] = p
    return P
def look(sport, E, now):
    R = []; n = 0
    G = [g for g in o.api(f"/sports/{sport}/odds", regions="us,us2", markets="h2h", oddsFormat="american") if 0 < ts(g["commence_time"]) - now < HOURS * 3600]
    for e, M in E.items():
        two = [m for m in M if m["yes_sub_title"].strip().lower() not in ("tie", "draw")]
        if len(two) != 2: continue
        near = [g for g in G if abs(ts(g["commence_time"]) + 3 * 3600 - ts(two[0]["expected_expiration_time"])) < 12 * 3600]
        f = o.find(near, {m["ticker"]: m["yes_sub_title"] for m in two})
        if not f: continue
        n += 1
        for m in M:
            team = f[1].get(m["ticker"], "Draw"); P = books(f[0], team, now)
            q = r.top_of_book(m["ticker"]); a, b = q.get("yes_ask"), q.get("yes_bid")
            if len(P) < MIN_BOOKS or not a or not b or not 0.03 <= a <= 0.97 or a - b > 0.05: continue
            v = S.median(P.values())
            R.append(dict(at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)), sport=sport, ticker=m["ticker"], team=m["yes_sub_title"], start=f[0]["commence_time"], bid=round(b, 4), ask=round(a, 4), fair=round(v, 4), low=round(min(P.values()), 4), books=len(P), edge=round(v - a - o.fee(a), 4)))
    return sport, len(E), n, R
def main():
    now = time.time(); u = o.api("/usage"); left = u["credits_remaining"]
    with ThreadPoolExecutor(5) as ex: F = {s: [ex.submit(soon, k, now) for k in K] for s, K in SPORTS.items()}
    W = {}
    for s, L in F.items():
        E = {}
        for f in L:
            try: E.update(f.result())
            except Exception as ex: print("kalshi", s, str(ex)[:100])
        if E: W[s] = E
    if left - 2 * len(W) < KEEP: print(f"only {left} odds credits left, skipping this look"); return
    A = []
    with ThreadPoolExecutor(3) as ex:
        for f in [ex.submit(look, s, E, now) for s, E in W.items()]:
            try: s, k, n, R = f.result(); A += R; print(f"{s:28s} Kalshi games {k:3d}, matched {n:3d}, prices {len(R):3d}" + (f", best gap {100*max(x['edge'] for x in R):+.1f}c, average {100*S.mean(x['edge'] for x in R):+.1f}c" if R else ""))
            except Exception as ex2: print("skipped:", str(ex2)[:160])
    if A:
        os.makedirs("track", exist_ok=True); new = not os.path.exists(FILE)
        with open(FILE, "a", newline="") as f:
            w = csv.DictWriter(f, list(A[0])); new and w.writeheader(); w.writerows(A)
    print(f"saved {len(A)} prices, {sum(x['edge'] > 0 for x in A)} cheaper than the books after the fee; about {2 * len(W)} odds credits used, {left} left before this look")
    for x in sorted(A, key=lambda x: -x["edge"])[:8]: print(f"  {100*x['edge']:+.1f}c {x['team']} ({x['sport']}) ask {100*x['ask']:.0f} books {100*x['fair']:.1f} ({x['books']}) starts {x['start'][5:16]} {x['ticker']}")
def report():
    Z = list(csv.DictReader(open(FILE))); last = {}
    for x in Z: last[x["ticker"]] = x                    # the last look before each game
    T = [t for t, x in last.items() if ts(x["start"]) < time.time() - 5400]; res = {}
    for i in range(0, len(T), 40):
        for m in r._get("/markets", {"tickers": ",".join(T[i:i + 40]), "limit": 100})["markets"]:
            if m.get("result") in ("yes", "no"): res[m["ticker"]] = m["result"] == "yes"
    D = [(float(last[t]["edge"]), float(last[t]["ask"]), w, last[t]["sport"], w - float(last[t]["ask"]) - o.fee(float(last[t]["ask"]))) for t, w in res.items()]
    print(f"LINE TRACKER (paper): {len(Z)} prices saved, {len(last)} markets, {len(D)} finished")
    for n, lo, hi in (("2c+ cheaper", .02, 9), ("1-2c cheaper", .01, .02), ("0-1c cheaper", 0, .01), ("not cheaper", -9, 0)):
        X = [d for d in D if lo <= d[0] < hi]
        if X: print(f"  {n:14s} {len(X):4d} bets, paid {100*S.mean(d[1] for d in X):.1f}c, won {100*S.mean(d[2] for d in X):.1f}%, books expected {100*S.mean(d[0] for d in X):+.1f}c, got {100*S.mean(d[4] for d in X):+.1f}c a contract")
if __name__ == "__main__": report() if REPORT else main()
