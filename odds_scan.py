"""Compare DraftKings moneylines (from ESPN, before games start) with Kalshi prices. PAPER ONLY: places no orders.

fair = DraftKings' chance with its cut removed. A game is "cheap" when Kalshi ask + taker fee is EDGE below fair.
usage: python3 odds_scan.py            print the comparison and record new cheap prices on paper
       python3 odds_scan.py --report   results of the recorded paper bets, and how DraftKings moved afterwards
"""
import csv, datetime as dt, math, os, re, sys, unicodedata
from concurrent.futures import ThreadPoolExecutor
import requests
from kalshi_client import KalshiREST

EDGE, HOURS = 0.02, 36
CSV = "data/odds_paper.csv"
ESPN = "https://site.api.espn.com/apis/site/v2/sports/"
LEAGUES = {"KXNBAGAME": "basketball/nba", "KXNHLGAME": "hockey/nhl", "KXNFLGAME": "football/nfl", "KXNCAAFGAME": "football/college-football",
           "KXNCAAMBGAME": "basketball/mens-college-basketball", "KXNCAAWBGAME": "basketball/womens-college-basketball"}
fee = lambda p: 0.07 * p * (1 - p)
prob = lambda o: 100 / (o + 100) if o > 0 else -o / (-o + 100)

def norm(s):
    s = unicodedata.normalize("NFKD", s or "").encode("ascii", "ignore").decode().lower().replace("saint", "st").replace("state", "st")
    return re.sub(r"[^a-z0-9 ]", "", s).strip()
def line(x):
    try: return float(str(x).replace("EVEN", "+100"))
    except ValueError: return None
def espn(series):
    out = []
    now = dt.datetime.now(dt.timezone.utc)
    for d in range(-1, 3):
        q = {"dates": (now + dt.timedelta(days=d)).strftime("%Y%m%d"), "limit": 300}
        if "college-basketball" in LEAGUES[series]: q["groups"] = 50
        try: E = requests.get(ESPN + LEAGUES[series] + "/scoreboard", params=q, timeout=15).json().get("events", [])
        except Exception: continue
        for e in E:
            c = e["competitions"][0]; o = next((x for x in c.get("odds") or [] if x and x.get("moneyline")), None)
            T = {x["homeAway"]: x["team"] for x in c["competitors"]}
            ml = {s: line(((((o or {}).get("moneyline") or {}).get(s) or {}).get("close") or {}).get("odds")) for s in ("home", "away")}
            out.append(dict(id=e["id"], start=dt.datetime.fromisoformat(e["date"].replace("Z", "+00:00")), state=e["status"]["type"]["state"], T=T, ml=ml))
    return list({x["id"]: x for x in out}.values())
def names(t): return {norm(t.get(k)) for k in ("location", "displayName", "shortDisplayName", "name", "abbreviation")} - {""}
def is_team(title, t, ab):
    n = norm(title); return n in names(t) or ab.lower() == (t.get("abbreviation") or "").lower() or (len(n) > 5 and n[:-2] == norm(t.get("location")) and norm(t.get("name")).startswith(n[-1]))
def kalshi(r, series):
    M, cur = [], ""
    while True:
        d = r._get("/markets", {"series_ticker": series, "status": "open", "limit": 1000, **({"cursor": cur} if cur else {})})
        M += d.get("markets", []); cur = d.get("cursor")
        if not cur: break
    G = {}
    for m in M: G.setdefault(m["event_ticker"], []).append(m)
    return {e: v for e, v in G.items() if len(v) == 2}
def day(e):
    m = re.search(r"-(\d\d[A-Z]{3}\d\d)", e); return dt.datetime.strptime(m[1], "%y%b%d").date() if m else None

def scan():
    r = KalshiREST(); rows, seen = [], dict(espn=0, odds=0, matched=0); now = dt.datetime.now(dt.timezone.utc)
    with ThreadPoolExecutor(6) as p: E = dict(zip(LEAGUES, p.map(espn, LEAGUES)))
    for s in LEAGUES:
        try: K = kalshi(r, s)
        except Exception as ex: print(s, "kalshi error", str(ex)[:80]); continue
        for g in E[s]:
            if g["state"] != "pre" or not now < g["start"] < now + dt.timedelta(hours=HOURS): continue
            seen["espn"] += 1
            if None in g["ml"].values(): continue
            seen["odds"] += 1; us = (g["start"] - dt.timedelta(hours=5)).date()
            for e, ms in K.items():
                if day(e) != us: continue
                side = {}
                for m in ms:
                    h = [k for k in ("home", "away") if is_team(m.get("yes_sub_title"), g["T"][k], m["ticker"].split("-")[-1])]
                    if len(h) == 1: side[h[0]] = m
                if len(side) != 2: continue
                seen["matched"] += 1; a, b = prob(g["ml"]["home"]), prob(g["ml"]["away"])
                for k, raw in (("home", a), ("away", b)):
                    m = side[k]; ask, bid, f = float(m.get("yes_ask_dollars") or 0), float(m.get("yes_bid_dollars") or 0), raw / (a + b)
                    if 0 < ask < 1: rows.append(dict(ticker=m["ticker"], team=m["yes_sub_title"], start=g["start"].isoformat(), line=g["ml"][k], fair=round(f, 4), bid=bid, ask=ask, edge=round(f - ask - fee(ask), 4), espn=g["id"]))
                break
    return rows, seen

if __name__ == "__main__":
    old = list(csv.DictReader(open(CSV))) if os.path.exists(CSV) else []
    if "--report" in sys.argv:
        r = KalshiREST(); tot = n = w = 0
        for y in old:
            m = r._get("/markets/" + y["ticker"], {})["market"]
            if m["status"] not in ("finalized", "settled"): print("open", y["team"], y["ask"]); continue
            v = float(m.get("settlement_value_dollars") or (m.get("result") == "yes")); a = float(y["ask"]); pl = v - a - fee(a); n += 1; w += v > .5; tot += pl; print(f"{y['team']} at {100*a:.0f}c: {100*pl:+.1f}c")
        print(f"paper: {n} finished, {w} won, expected {sum(float(y['fair']) for y in old):.1f} of {len(old)}, total {100*tot:+.1f}c"); sys.exit()
    R, seen = scan(); R.sort(key=lambda x: -x["edge"]); print(seen)
    for x in R[:15]: print(f"{x['team'][:24]:24s} {x['ticker'][:34]:34s} DK {x['line']:+5.0f} fair {100*x['fair']:4.1f}c  Kalshi {100*x['bid']:.0f}/{100*x['ask']:.0f}c  after fee {100*x['edge']:+.1f}c")
    have = {y["ticker"] for y in old}; new = [x for x in R if x["edge"] >= EDGE and x["ticker"] not in have]
    if new:
        os.makedirs("data", exist_ok=True); first = not os.path.exists(CSV)
        with open(CSV, "a", newline="") as f:
            w = csv.DictWriter(f, ["seen_at"] + list(new[0]))
            if first: w.writeheader()
            for x in new: w.writerow({"seen_at": dt.datetime.now(dt.timezone.utc).isoformat()[:19], **x})
    e = [x["edge"] for x in R]
    if e: print(f"{len(e)} sides compared, {sum(v >= EDGE for v in e)} at least {100*EDGE:.0f}c cheap, {sum(v > 0 for v in e)} cheap at all, average {100*sum(e)/len(e):+.1f}c; {len(new)} new paper bets")
