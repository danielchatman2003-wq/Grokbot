"""Pick live two-team games for late_bot.py (any sport with a Kalshi live score; no cricket/esports/darts).
Prints events to start watching, up to MAX_WATCH late bots at once (each enters only on a clear late lead)."""
import collections, subprocess, sys
sys.argv = [sys.argv[0]]
import load_pick as lp
r = lp.r; a = lp.a
MAX_WATCH, MIN_VOL = 6, 20000
SKIP = ("KXEFOOTBALL", "KXEBASKETBALL", "KXESOCCER", "KXEHOCKEY", "KXCS2", "KXDOTA2", "KXVALORANT", "KXLOL", "KXDARTS",   # esports, darts
        "KXT20", "KXWT20", "KXODI", "KXWODI", "KXTEST", "KXIPL", "KXCRICKET", "KXBIGBASH", "KXPSL", "KXCPL")             # cricket

def running():
    out = subprocess.run(["pgrep", "-af", "late_bot.py"], capture_output=True, text=True).stdout.split("\n")
    return {l.split()[l.split().index("late_bot.py") + 1] for l in out if "late_bot.py" in l}

def pick():
    live = a.started_events(); run = running()
    if len(run) >= MAX_WATCH: return []
    series = [s["ticker"] for s in r._get("/series", {"category": "Sports"}).get("series", []) if s["ticker"].endswith(("GAME", "MATCH"))]
    cands = []
    for s in series:
        try: ms = r._get("/markets", {"series_ticker": s, "status": "open", "limit": 200}).get("markets", [])
        except Exception: continue
        evs = collections.defaultdict(list)
        for m in ms: evs[m["event_ticker"]].append(m)
        for e, v in evs.items():
            if len(v) != 2 or e not in live or e in run or e.startswith(SKIP): continue
            vol = sum(float(m.get("volume_fp") or 0) for m in v)
            if vol < MIN_VOL: continue
            if not r._get("/milestones", {"related_event_ticker": e, "limit": 1}).get("milestones"): continue   # needs a live score
            if not lp.in_play(e): continue
            cands.append((-vol, e))
    return [e for _, e in sorted(cands)[:MAX_WATCH - len(run)]]

if __name__ == "__main__":
    print(" ".join(pick()))
