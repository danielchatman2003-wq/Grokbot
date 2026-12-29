"""Pick live two-team games for the loading bot (24/7 mode) and log results.
Prints the events to start (up to MAX_GAMES running at once): live, 2 outcomes, YES bids sum <= $1.01,
volume >= 20k, spread <= 3c, neither side above 85c (room to load and to lock).
Also appends finished games to data/load_results.csv (event, cost, payout, P&L)."""
import collections, csv, os, subprocess, sys, time
sys.argv = [sys.argv[0]]
import arb_runner as a
r = a.r
MAX_GAMES, MIN_VOL = 3, 20000

def running():
    out = subprocess.run(["pgrep", "-af", "pair_bot.py"], capture_output=True, text=True).stdout.split("\n")
    return {l.split()[l.split().index("pair_bot.py") + 1] for l in out if "pair_bot.py" in l}

def log_results():
    path = "data/load_results.csv"; done = set()
    if os.path.exists(path): done = {row[0] for row in csv.reader(open(path))}
    st = r._get("/portfolio/settlements", {"limit": 200, "min_ts": int(time.time()) - 3 * 86400}).get("settlements", [])
    ev = collections.defaultdict(lambda: [0.0, 0.0])
    for s in st:
        e = s.get("event_ticker") or s["ticker"].rsplit("-", 1)[0]
        ev[e][0] += float(s.get("yes_total_cost_dollars") or 0) + float(s.get("no_total_cost_dollars") or 0) + float(s.get("fee_cost") or 0)
        ev[e][1] += float(s.get("revenue_dollars") or 0)
    logs = {f[5:-4] for f in os.listdir("/tmp/claude-0/s/540899621761/scratchpad") if f.startswith("load_")}
    # settlement cost misses contracts sold before the end: use net cost from fills (buys - sales + fees) instead
    for e in list(ev):
        if e not in logs or e in done: continue
        try:
            ts = [m["ticker"] for m in r._get("/markets", {"event_ticker": e}).get("markets", [])]
            fs = [f for t in ts for f in r._get("/portfolio/fills", {"ticker": t, "limit": 200}).get("fills", [])]
            if fs: ev[e][0] = sum((1 if f["book_side"] == "bid" else -1) * float(f["yes_price_dollars"]) * float(f["count_fp"]) + float(f.get("fee_cost") or 0) for f in fs)
        except Exception: pass
    with open(path, "a") as fh:
        w = csv.writer(fh)
        for e, (c, p) in ev.items():
            if e in logs and e not in done:
                w.writerow([e, round(c, 3), round(p, 3), round(p - c, 3)])

def in_play(e):
    """True unless Kalshi's live feed says the game has not started yet (no feed = trust the schedule)."""
    try:
        for m in r._get("/milestones", {"related_event_ticker": e, "limit": 5}).get("milestones", []):
            d = r._get(f"/live_data/milestone/{m['id']}", {}).get("live_data", {}).get("details", {})
            st = str(d.get("status") or "").lower()
            if st in ("not_started", "scheduled", "pre", "pregame"): return False
    except Exception:
        pass
    return True


def pick():
    live = a.started_events(); run = running()
    if len(run) >= MAX_GAMES: return []
    series = [s["ticker"] for s in r._get("/series", {"category": "Sports"}).get("series", []) if s["ticker"].endswith(("GAME", "MATCH"))]
    cands = []
    for s in series:
        try: ms = r._get("/markets", {"series_ticker": s, "status": "open", "limit": 200}).get("markets", [])
        except Exception: continue
        evs = collections.defaultdict(list)
        for m in ms: evs[m["event_ticker"]].append(m)
        for e, v in evs.items():
            if len(v) != 2 or e not in live or e in run or e.startswith(("KXE", "KXDARTS", "KXT20", "KXWT20", "KXODI", "KXTEST", "KXIPL", "KXCRICKET", "KXBBL", "KXPSL", "KXCPL")): continue   # esports/darts swing too fast for a 2-leg pair
            if not in_play(e): continue                    # scheduled start passed but play hasn't begun
            b = [float(m.get("yes_bid_dollars") or 0) for m in v]; aa = [float(m.get("yes_ask_dollars") or 0) for m in v]
            vol = sum(float(m.get("volume_fp") or 0) for m in v)
            if not all(b) or not all(aa) or vol < MIN_VOL or sum(aa) > 1.01 + 1e-9: continue   # asks (taker pair) <= $1.01
            if max(x - y for x, y in zip(aa, b)) > 0.03 + 1e-9 or max(b) > 0.75: continue
            cands.append((-vol, e))
    return [e for _, e in sorted(cands)[:MAX_GAMES - len(run)]]

if __name__ == "__main__":
    try: log_results()
    except Exception as ex: print("results log error", ex, file=sys.stderr)
    print(" ".join(pick()))
