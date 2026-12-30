"""Live sportsbook odds (parlay-api.com) vs Kalshi during games. Paper by default; --live buys with real money.

Devig: each book's cut is removed two ways (proportional and power) and the lower chance is used. fair = middle of the books
(Kalshi and Polymarket left out, stale prices ignored). Buy 1 contract as a taker when Kalshi's ask + fee is EDGE below fair,
every book on its own agrees it is cheap, and a second look at the odds right before buying still says so. Hold to the end.
Limits: one bet per game, MAX_RISK dollars in open bets, no new bets after LOSS_LIMIT or while data/odds_stop exists.
Calls are paced so the plan's monthly credits last.
usage: python3 odds_live.py [--live] [--once]     run
       python3 odds_live.py --report [--live]     results
Key file: ~/.parlay_api/key (never committed).
"""
import csv, datetime as dt, json, os, re, statistics, sys, time
import requests
REPORT, ONCE, LIVE = ("--report" in sys.argv), ("--once" in sys.argv), ("--live" in sys.argv)
sys.argv = sys.argv[:1]
import late_pick as lp
from kalshi_client import KalshiREST
from pair98 import Exchange
from odds_scan import norm, prob, fee

EDGE, MIN_BOOKS, MAX_AGE, MIN_GAP, FAIR_LO, FAIR_HI = 0.02, 2, 30, 90, 0.15, 0.90
MAX_RISK, LOSS_LIMIT, STOPFILE = 4.00, 2.00, "data/odds_stop"
CSV, LOG = f"data/odds_live_{'real' if LIVE else 'paper'}.csv", "data/odds_live_seen.csv"
API = "https://parlay-api.com/v1"
SKIP_BOOKS = {"kalshi", "polymarket", "pinnacle_delayed"}
SPORT = [("KXNBAGAME", "basketball_nba"), ("KXNHLGAME", "icehockey_nhl"), ("KXNFLGAME", "americanfootball_nfl"), ("KXNCAAFGAME", "americanfootball_ncaaf"),
         ("KXNCAAMBGAME", "basketball_ncaab"), ("KXNCAAWBGAME", "basketball_wncaab"), ("KXEUROLEAGUEGAME", "basketball_euroleague"), ("KXKHLGAME", "icehockey_khl"),
         ("KXITF", "tennis"), ("KXATP", "tennis"), ("KXWTA", "tennis"), ("KXCHALL", "tennis")]
sport_of = lambda e: next((s for k, s in SPORT if e.startswith(k)), None)
log = lambda m: print(time.strftime("%m-%d %H:%M:%S", time.gmtime()), m, flush=True)

def api(path, **q):
    k = open(os.path.expanduser("~/.parlay_api/key")).read().strip()
    r = requests.get(API + path, params=q, headers={"X-API-Key": k}, timeout=15)
    if r.status_code != 200: raise RuntimeError(f"odds api http {r.status_code}: {r.text[:120].replace(k, '***')}")
    return r.json()
def same(kalshi, team):
    a, b = norm(kalshi).split(), norm(team).split()
    return bool(a) and all(w in b or (len(w) == 1 and i == len(a) - 1 and any(x.startswith(w) for x in b[1:])) for i, w in enumerate(a))
def find(games, names):
    """the one game whose two teams match the two Kalshi names -> (game, {ticker: team name})"""
    hit = []
    (t1, n1), (t2, n2) = names.items()
    for g in games:
        h, a = g["home_team"], g["away_team"]
        for x, y in ((h, a), (a, h)):
            if same(n1, x) and same(n2, y) and not (same(n1, y) and same(n2, x)): hit.append((g, {t1: x, t2: y}))
    return hit[0] if len(hit) == 1 else None
def devig(a, b):
    """a's chance with the book's cut removed: the lower of the proportional and the power method"""
    lo, hi = 0.5, 3.0
    for _ in range(50):
        k = (lo + hi) / 2
        if a ** k + b ** k > 1: lo = k
        else: hi = k
    return min(a / (a + b), a ** lo)
def fair(g, team):
    P = []
    for b in g.get("bookmakers", []):
        m = next((m for m in b.get("markets", []) if m["key"] == "h2h"), None)
        if b["key"] in SKIP_BOOKS or not m or len(m["outcomes"]) != 2: continue
        age = m.get("age_seconds")
        if age is None or age > MAX_AGE: continue
        p = {o["name"]: prob(float(o["price"])) for o in m["outcomes"]}
        if team in p and 0.98 < sum(p.values()) < 1.15: P.append((b["key"], devig(p[team], sum(p.values()) - p[team])))
    return (statistics.median(v for _, v in P), P) if len(P) >= MIN_BOOKS else (None, P)
def add(path, row):
    os.makedirs("data", exist_ok=True); new = not os.path.exists(path)
    with open(path, "a", newline="") as f:
        w = csv.DictWriter(f, list(row))
        if new: w.writeheader()
        w.writerow(row)
def rows(p): return list(csv.DictReader(open(p))) if os.path.exists(p) else []

def odds(sport): return api(f"/sports/{sport}/odds", regions="us", markets="h2h", oddsFormat="american", include_live="true")
def look(x, games, ms, t):
    """(fair, books, ask, edge) for one ticker from these odds and Kalshi's order book right now, or None"""
    f = find(games, {m["ticker"]: m.get("yes_sub_title") or "" for m in ms})
    if not f: return None
    v, P = fair(f[0], f[1][t])
    if v is None: return None
    ask = x.quote(t)[1]
    return (v, P, ask, v - ask - fee(ask)) if 0 < ask < 1 else None
def cheap(z): return bool(z) and z[3] >= EDGE - 1e-9 and FAIR_LO <= z[0] <= FAIR_HI and all(p - z[2] - fee(z[2]) > 0 for _, p in z[1])

def book(x):
    """(result of finished bets, dollars in open bets)"""
    pnl = risk = 0.0
    for y in rows(CSV):
        if y["ticker"] not in DONE:
            m = x.r._get("/markets/" + y["ticker"], {})["market"]
            if m["status"] in ("finalized", "settled"):
                DONE[y["ticker"]] = float(m.get("settlement_value_dollars") or (m.get("result") == "yes")); log(f"RESULT {y['team']}: {100*(DONE[y['ticker']]*float(y['n'])-float(y['cost'])):+.1f}c")
        if y["ticker"] in DONE: pnl += DONE[y["ticker"]] * float(y["n"]) - float(y["cost"])
        else: risk += float(y["cost"])
    return pnl, risk
DONE = {}

def check(x, sport, events, have):
    games = odds(sport); n = 0; best = None; pnl, risk = book(x)
    for e in events:
        ms = x.markets(e)
        if len(ms) != 2 or any(m["status"] not in ("active", "open") for m in ms): continue
        for m in ms:
            t = m["ticker"]; z = look(x, games, ms, t)
            if not z: continue
            n += 1; row = dict(at=dt.datetime.now(dt.timezone.utc).isoformat()[:19], ticker=t, team=m["yes_sub_title"], fair=round(z[0], 4), ask=z[2], edge=round(z[3], 4), books=" ".join(f"{k}:{p:.3f}" for k, p in z[1]))
            add(LOG, row)
            if best is None or z[3] > best[0]: best = (z[3], row)
            if not cheap(z) or e in have: continue
            if os.path.exists(STOPFILE) or pnl <= -LOSS_LIMIT or risk + z[2] > MAX_RISK: log(f"{row['team']} looks cheap, but no new bets: stop file, loss limit or ${MAX_RISK:.0f} already in open bets"); continue
            z2 = look(x, odds(sport), ms, t)
            if not cheap(z2): log(f"{row['team']}: {100*z[3]:+.1f}c edge was gone on the second look"); continue
            v, P, a = z2[0], z2[1], z2[2]; have.add(e); got = (1.0, a, fee(a)); oid = ""
            if LIVE:
                oid = x.order(t, "bid", 1.0, a, m.get("exchange_index", 0), False); got = (0.0, 0.0, 0.0)
                for _ in range(5):
                    if not oid: break
                    try: got = x.get(oid)[1:]; break
                    except Exception: time.sleep(1)
                else: log(f"error: could not read order {oid}, check {t} by hand")
                if got[0] <= 0: have.discard(e) if not oid else None; log(f"{row['team']}: not filled at {100*a:.0f}c"); continue
            risk += got[1] + got[2]
            add(CSV, dict(at=row["at"], ticker=t, team=row["team"], fair=round(v, 4), ask=a, n=got[0], cost=round(got[1] + got[2], 4), order=oid, books=" ".join(f"{k}:{p:.3f}" for k, p in P)))
            log(f"{'BOUGHT' if LIVE else 'PAPER BET'} 1 {row['team']} at {100*got[1]/got[0]:.0f}c + {100*got[2]:.1f}c fee, sportsbooks say {100*v:.1f}c, edge {100*z2[3]:+.1f}c")
    log(f"{sport}: {len(events)} live on Kalshi, {n} sides compared" + (f", best {best[1]['team']} {100*best[0]:+.1f}c" if best else "") + f" | result {100*pnl:+.1f}c, ${risk:.2f} in open bets")

def report():
    x = Exchange(); pnl, risk = book(x); R = rows(CSV); d = [y for y in R if y["ticker"] in DONE]
    print(f"odds {'LIVE' if LIVE else 'paper'}: {len(d)} finished, {sum(DONE[y['ticker']] > .5 for y in d)} won (sportsbooks expected {sum(float(y['fair']) for y in d):.1f}), result {100*pnl:+.1f}c, ${risk:.2f} in open bets")
    for y in R:
        if y["ticker"] not in DONE: print(f"  open {y['team']} for {100*float(y['cost']):.0f}c, sportsbooks said {100*float(y['fair']):.0f}c")

if __name__ == "__main__":
    if REPORT: report(); sys.exit()
    x = Exchange(); turn = 0; have = {y["ticker"].rsplit("-", 1)[0] for y in rows(CSV)}
    if LIVE: have |= {p["ticker"].rsplit("-", 1)[0] for p in x.r._get("/portfolio/positions", {"count_filter": "position", "limit": 500})["market_positions"] if float(p["position_fp"])}
    log(f"{'LIVE' if LIVE else 'PAPER'}: buy 1 when {100*EDGE:.0f}c+ under the devigged sportsbook price, max ${MAX_RISK:.0f} open, loss limit ${LOSS_LIMIT:.0f}")
    while True:
        gap = 300
        try:
            u = api("/usage"); left = u["credits_remaining"]; secs = (dt.datetime.fromisoformat(u["period_end"]) - dt.datetime.now(dt.timezone.utc)).total_seconds(); gap = max(MIN_GAP, secs / max(left - 20, 1))
            G = {}
            for e in lp.pick():
                if sport_of(e): G.setdefault(sport_of(e), []).append(e)
            if G and left > 20: s = sorted(G)[turn % len(G)]; turn += 1; check(x, s, G[s], have)
            else: gap = 120; log(f"no live game to compare ({left} checks left)")
        except Exception as ex: log(f"error {str(ex)[:160]}")
        if ONCE: break
        time.sleep(min(gap, 3600))
