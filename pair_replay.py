"""Replay 'buy both teams, then add to the leader' (and variants) on settled Kalshi two-team games.

Data: Kalshi's public trade tape of each game's first team market (team A YES price; team B = 1 - A).
Execution model: buy at the print + 0.5c (half a typical 1c spread), taker fee ceil(7% p(1-p)) per contract,
1 contract per order, everything held to settlement. In-game window = the last D hours before market close.

Strategies:
  pair_only        buy A and B at tip-off, hold
  pair+leader      pair, then +1 on a side each time it first reaches 60/70/80/90c
  leader           only the leader adds (no pair)
  pair+leader_slow pair, leader adds only after the level has HELD for 5 minutes (patient, like you trade)
  leader_slow      slow leader adds, no pair
  pair+faller      pair, then +1 on a side each time it first falls to 40/30/20c (what the Nov 3 trades did)
"""
import bisect, collections, json, math, sys, time
from datetime import datetime
from kalshi_client import KalshiREST

r = KalshiREST()
SERIES = {"KXNFLGAME": 3.4, "KXNCAAFGAME": 3.6, "KXNBAGAME": 2.6, "KXNHLGAME": 2.7, "KXNCAAMBGAME": 2.2,
          "KXATPMATCH": 2.5, "KXWTAMATCH": 2.2, "KXATPCHALLENGERMATCH": 2.2, "KXCS2GAME": 3.0, "KXLOLGAME": 2.0}
N = int(sys.argv[1]) if len(sys.argv) > 1 else 30
LEVELS_UP, LEVELS_DN, HOLD_S = (0.60, 0.70, 0.80, 0.90), (0.40, 0.30, 0.20), 300


def ts(s): return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
def fee(p): return math.ceil(100 * 0.07 * p * (1 - p)) / 100


def tape(ticker, t0, t1):
    out, cur = [], None
    for _ in range(25):
        p = {"ticker": ticker, "limit": 1000, "min_ts": int(t0), "max_ts": int(t1)}
        if cur: p["cursor"] = cur
        d = r._get("/markets/trades", p); time.sleep(0.2)
        out += d.get("trades", []); cur = d.get("cursor")
        if not cur: break
    return sorted((ts(x["created_time"]), float(x["yes_price_dollars"])) for x in out)


def simulate(pts, a_won, start):
    """pts: [(t, yesA)]. Returns P&L in cents per strategy."""
    res = {}
    def buy(side, p):            # side 'A' or 'B', p = that side's price
        px = min(p + 0.005, 0.99)
        return {"side": side, "cost": px + fee(px)}
    def settle(pos):
        return sum((1.0 if (x["side"] == "A") == a_won else 0.0) - x["cost"] for x in pos) * 100
    p0 = next((p for t, p in pts if t >= start), None)
    if p0 is None or not 0.03 < p0 < 0.97:
        return None
    pair = [buy("A", p0), buy("B", 1 - p0)]
    for name in ("pair_only", "pair+leader", "leader", "pair+leader_slow", "leader_slow", "pair+faller"):
        pos = list(pair) if name.startswith("pair") else []
        done, pend = set(), {}
        for t, pa in pts:
            if t < start: continue
            for side, p in (("A", pa), ("B", 1 - pa)):
                if name == "pair_only": break
                if name == "pair+faller":
                    for L in LEVELS_DN:
                        if p <= L and (side, L) not in done:
                            done.add((side, L)); pos.append(buy(side, p))
                    continue
                for L in LEVELS_UP:
                    if (side, L) in done: continue
                    if p >= L:
                        if name.endswith("slow"):
                            pend.setdefault((side, L), t)
                            if t - pend[(side, L)] >= HOLD_S:
                                done.add((side, L)); pos.append(buy(side, p))
                        else:
                            done.add((side, L)); pos.append(buy(side, p))
                    else:
                        pend.pop((side, L), None)
        res[name] = (settle(pos), len(pos))
    return res


tot = collections.defaultdict(lambda: collections.defaultdict(list))
for s, hours in SERIES.items():
    try:
        ms = r._get("/markets", {"series_ticker": s, "status": "settled", "limit": 400}).get("markets", [])
    except Exception as e:
        print(s, "error", e); continue
    ev = collections.defaultdict(list)
    for m in ms: ev[m["event_ticker"]].append(m)
    games = [v for v in ev.values() if len(v) == 2 and {v[0].get("result"), v[1].get("result")} == {"yes", "no"}]
    games = sorted(games, key=lambda v: v[0]["close_time"], reverse=True)[:N]
    n = 0
    for v in games:
        A = v[0]; close = ts(A["close_time"]); start = close - hours * 3600
        try:
            pts = tape(A["ticker"], start - 900, close)
        except Exception:
            continue
        if len(pts) < 50: continue
        out = simulate(pts, A["result"] == "yes", start)
        if not out: continue
        n += 1
        for k, (pl, npos) in out.items():
            tot[s][k].append(pl); tot["ALL"][k].append(pl)
    print(f"{s}: {n} games", flush=True)

names = ("pair_only", "pair+leader", "leader", "pair+leader_slow", "leader_slow", "pair+faller")
print("\nP&L in cents (1-contract orders, after fees). Each cell: total | per game")
print(f"{'series':22s}" + "".join(f"{k:>22s}" for k in names))
for s in list(SERIES) + ["ALL"]:
    if s not in tot: continue
    print(f"{s:22s}" + "".join(f"{sum(tot[s][k]):>12.0f} |{sum(tot[s][k])/len(tot[s][k]):>7.1f}" for k in names))
json.dump({s: dict(v) for s, v in tot.items()}, open("data/pair_replay.json", "w"))
