"""Live Pinnacle prices from pinnodds.com (free key: 100 requests a day). Key file ~/.pinnodds/key, never committed."""
import json, os, re, time
import requests
from odds_live import devig, find

SPORT = {"tennis": 2, "basketball": 3, "icehockey": 4, "americanfootball": 5}
MAX_AGE, DAILY, COUNT = 20, 95, "data/pinnacle_used.json"
_seen = {}
women = lambda s: bool(re.search(r"women|femin|wnba|wncaa|ncaawb|\(w\)|kobiet|damen|naisten", (s or "").lower()))     # league name, sport key or Kalshi series

def used():
    try: d = json.load(open(COUNT))
    except (OSError, ValueError): d = {}
    return d.get(time.strftime("%Y-%m-%d", time.gmtime()), 0)
def games(sport, keep=3):
    """live games for a sport in the shape odds_live.find reads, or None when out of requests. Cached for `keep` seconds."""
    i = SPORT.get(sport.split("_")[0])
    if i is None: return None
    if i in _seen and time.time() - _seen[i][0] < keep: return _seen[i][1]
    n = used()
    if n >= DAILY: return None
    json.dump({time.strftime("%Y-%m-%d", time.gmtime()): n + 1}, open(COUNT, "w"))
    r = requests.get("https://pinnodds.com/kit/v1/markets", params={"sport_id": i, "event_type": "live"}, headers={"x-portal-apikey": open(os.path.expanduser("~/.pinnodds/key")).read().strip()}, timeout=10)
    if r.status_code != 200: raise RuntimeError(f"pinnacle http {r.status_code}")
    out = []
    for e in r.json().get("events") or []:
        p = (e.get("periods") or {}).get("num_0") or {}; m = p.get("money_line") or {}
        if p.get("status") != "open" or not m.get("home") or not m.get("away") or m.get("draw") or "(" in e["home"]: continue
        out.append({"home_team": e["home"], "away_team": e["away"], "ml": {e["home"]: 1 / m["home"], e["away"]: 1 / m["away"]}, "at": (e.get("updated_at") or 0) / 1000, "league": e.get("league_name")})
    _seen[i] = (time.time(), out); return out
def chance(sport, names, t):
    """(devigged chance of ticker t, age in seconds) or (None, reason). names = {ticker: Kalshi team name}, two of them"""
    G = games(sport)
    if G is None: return None, "no requests left or sport not covered"
    f = find([g for g in G if women(g["league"]) == (women(sport) or any(women(k.split("-")[0]) for k in names))], names)     # men and women of the same school often play the same day
    if not f: return None, "no open price"
    g, team = f; o = next(k for k in names if k != t); age = time.time() - g["at"]
    if age > MAX_AGE: return None, f"price {age:.0f}s old"
    return devig(g["ml"][team[t]], g["ml"][team[o]]), age
