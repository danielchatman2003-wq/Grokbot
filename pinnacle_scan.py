"""One look: devigged Pinnacle price vs Kalshi for every two-way game both have, live and upcoming. Places no orders.
Uses about 8 of the free key's 100 daily requests. usage: python3 pinnacle_scan.py"""
import datetime as dt, json, os, sys, time
from concurrent.futures import ThreadPoolExecutor
import requests
sys.argv = sys.argv[:1]
import pinnacle as P
from kalshi_client import KalshiREST
from odds_live import devig, fee, same

KEY = open(os.path.expanduser("~/.pinnodds/key")).read().strip()
SPORTS = {"basketball": 3, "hockey": 4, "football": 5, "tennis": 2}
def pin(q):
    r = requests.get("https://pinnodds.com/kit/v1/markets", params={"sport_id": q[1], "event_type": q[2]}, headers={"x-portal-apikey": KEY}, timeout=20); out = []
    for e in (r.json().get("events") or []) if r.status_code == 200 else []:
        p = (e.get("periods") or {}).get("num_0") or {}; m = p.get("money_line") or {}
        if p.get("status") != "open" or not m.get("home") or not m.get("away") or m.get("draw") or "(" in e["home"]: continue
        out.append(dict(sport=q[0], live=q[2] == "live", league=e.get("league_name"), h=e["home"], a=e["away"], ph=1 / m["home"], pa=1 / m["away"], start=dt.datetime.fromisoformat(e["starts"].replace("Z", "+00:00")), age=time.time() - (e.get("updated_at") or 0) / 1000, max=(p.get("meta") or {}).get("max_money_line")))
    return out
def kalshi_events(r):
    now = dt.datetime.now(dt.timezone.utc); E = {}; cur = ""
    for _ in range(12):
        d = r._get("/milestones", {"category": "Sports", "limit": 500, "minimum_start_date": (now - dt.timedelta(hours=6)).strftime("%Y-%m-%dT%H:%M:%SZ"), **({"cursor": cur} if cur else {})})
        for m in d.get("milestones", []):
            try: st = dt.datetime.fromisoformat(m["start_date"].replace("Z", "+00:00"))
            except (KeyError, ValueError): continue
            if st > now + dt.timedelta(hours=30): continue
            for e in set((m.get("primary_event_tickers") or []) + (m.get("related_event_tickers") or [])):
                if e.split("-")[0].endswith(("GAME", "MATCH")): E[e] = (st, m.get("title") or "")
        cur = d.get("cursor")
        if not cur: break
    return E

if __name__ == "__main__":
    Q = [(s, i, k) for s, i in SPORTS.items() for k in ("live", "prematch")]
    if P.used() + len(Q) > P.DAILY: sys.exit("not enough Pinnacle requests left today")
    r = KalshiREST()
    with ThreadPoolExecutor(5) as p: k = p.submit(kalshi_events, r); G = [g for x in p.map(pin, Q) for g in x]; K = k.result()
    json.dump({time.strftime("%Y-%m-%d", time.gmtime()): P.used() + len(Q)}, open(P.COUNT, "w"))
    pairs = []
    for e, (st, ttl) in K.items():
        t = ttl.replace(" at ", " vs ").replace(" vs. ", " vs ").split(" vs ")
        if len(t) != 2: continue
        g = [g for g in G if abs((g["start"] - st).total_seconds()) < 4 * 3600 and P.women(g["league"]) == P.women(e.split("-")[0]) and ((same(t[0], g["h"]) and same(t[1], g["a"])) or (same(t[1], g["h"]) and same(t[0], g["a"])))]
        g = [x for x in g if x["live"]] or g
        if len(g) == 1: pairs.append((e, g[0]))
    def one(z):
        e, g = z; out = []
        try:
            ms = r._get("/markets", {"event_ticker": e})["markets"]
            if len(ms) != 2 or any(m["status"] not in ("active", "open") for m in ms): return []
            for m in ms:
                n = m.get("yes_sub_title") or ""; h, a = same(n, g["h"]), same(n, g["a"])
                if h == a: return []
                b = r.top_of_book(m["ticker"]); ask, bid = b["yes_ask"] or 0, b["yes_bid"] or 0; v = devig(g["ph"], g["pa"]) if h else devig(g["pa"], g["ph"])
                if 0 < ask < 1: out.append(dict(edge=v - ask - fee(ask), v=v, ask=ask, bid=bid, team=n, e=e, size=b.get("no_bid_size"), **{k: g[k] for k in ("live", "league", "age", "start", "max")}))
        except Exception: return []
        return out
    with ThreadPoolExecutor(4) as p: R = [x for y in p.map(one, pairs) for x in y]
    R.sort(key=lambda x: -x["edge"]); print(f"Pinnacle {len(G)} games, Kalshi {len(K)} games, both {len(R)//2}; requests used today {P.used()}")
    for lv in (True, False):
        S = [x for x in R if x["live"] == lv]; print(f"\n{'LIVE' if lv else 'UPCOMING'}: {len(S)} sides, {sum(x['edge'] >= .02 for x in S)} at least 2c cheap, {sum(x['edge'] > 0 for x in S)} cheap at all, average {100*sum(x['edge'] for x in S)/max(len(S),1):+.1f}c")
        for x in S[:12]: print(f"  {x['team'][:24]:24s} {x['league'][:26]:26s} Pinnacle {100*x['v']:4.1f}  Kalshi {100*x['bid']:.0f}/{100*x['ask']:.0f}  after fee {100*x['edge']:+.1f}c  size {x['size'] or 0:.0f}  price age {x['age']:.0f}s max ${x['max']}  {x['start']:%d %H:%M}  {x['e']}")
