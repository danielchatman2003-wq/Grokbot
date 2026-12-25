"""Collect data for the NBA pair-base fair-value backtest.
For each recent settled Kalshi NBA game (KXNBAGAME): both markets' full trade tapes + result,
matched to ESPN's play-by-play (score, period, clock, wallclock). Cached to data/nba_fv/<event>.json.
Run: python3 nba_fv_data.py [max_games]"""
import json, os, sys, time, collections
from datetime import datetime
import requests
from kalshi_client import KalshiREST

r = KalshiREST()
OUT = "data/nba_fv"
os.makedirs(OUT, exist_ok=True)
ESPN = "https://site.api.espn.com/apis/site/v2/sports/basketball/nba"
FIX = {"GSW": "GS", "NYK": "NY", "SAS": "SA", "NOP": "NO", "UTA": "UTAH", "WAS": "WSH"}   # Kalshi -> ESPN codes
ts = lambda s: datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
MON = {m: i for i, m in enumerate("JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC".split(), 1)}


def trades(t):
    out, cur = [], None
    for _ in range(50):
        p = {"ticker": t, "limit": 1000}
        if cur: p["cursor"] = cur
        d = r._get("/markets/trades", p)
        out += d.get("trades", []); cur = d.get("cursor")
        if not cur: break
        time.sleep(0.1)
    return out


def espn_day(date, cache={}):
    if date not in cache:
        cache[date] = requests.get(f"{ESPN}/scoreboard", params={"dates": date}, timeout=15).json().get("events", [])
    return cache[date]


def main():
    nmax = int(sys.argv[1]) if len(sys.argv) > 1 else 200
    ms = r._get("/markets", {"series_ticker": "KXNBAGAME", "status": "settled", "limit": 1000}).get("markets", [])
    ev = collections.defaultdict(list)
    for m in ms: ev[m["event_ticker"]].append(m)
    events = sorted((e for e, v in ev.items() if len(v) == 2 and all(m.get("result") in ("yes", "no") for m in v)), reverse=True)[:nmax]
    print("settled NBA games:", len(events), flush=True)
    ok = 0
    for e in events:
        f = f"{OUT}/{e}.json"
        if os.path.exists(f): ok += 1; continue
        v = ev[e]
        code = e.split("-")[1]                     # e.g. 26DEC25DENGSW
        date = f"20{code[:2]}{MON[code[2:5]]:02d}{code[5:7]}"
        teams = {m["ticker"].split("-")[-1]: m for m in v}
        want = {FIX.get(k, k) for k in teams}
        try:
            match = None
            for x in espn_day(date):
                c = x["competitions"][0]
                if {y["team"]["abbreviation"] for y in c["competitors"]} == want: match = x; break
            if not match:
                print(e, "no ESPN match for", want, date); continue
            c = match["competitions"][0]
            home = [y["team"]["abbreviation"] for y in c["competitors"] if y["homeAway"] == "home"][0]
            s = requests.get(f"{ESPN}/summary", params={"event": match["id"]}, timeout=20).json()
            plays = [{"w": p.get("wallclock"), "per": p["period"]["number"], "clock": p["clock"]["displayValue"],
                      "h": p.get("homeScore"), "a": p.get("awayScore")} for p in s.get("plays", []) if p.get("wallclock")]
            if len(plays) < 100:
                print(e, "few plays", len(plays)); continue
            rec = {"event": e, "home": home, "markets": {}}
            for k, m in teams.items():
                rec["markets"][k] = {"ticker": m["ticker"], "espn": FIX.get(k, k), "result": m["result"],
                                     "trades": [[round(ts(x["created_time"]), 2), round(float(x["yes_price_dollars"]) * 100),
                                                 x["taker_side"][0]] for x in trades(m["ticker"])]}   # [epoch, yes cents, y/n taker]
            rec["plays"] = plays
            json.dump(rec, open(f, "w"), separators=(",", ":")); ok += 1
            print(e, "ok", len(plays), "plays", [len(x["trades"]) for x in rec["markets"].values()], "trades", flush=True)
        except Exception as ex:
            print(e, "error", str(ex)[:100])
        time.sleep(0.3)
    print("games cached:", ok)


if __name__ == "__main__":
    main()
