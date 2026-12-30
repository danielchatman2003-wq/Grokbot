"""RN1-style bot for live two-way games. PAPER by default (real prices, no orders); --live sends real orders.

1. Open:  buy 1 of each side as a taker when both asks total OPEN_MAX (101c) or less.
2. Load:  buy 1 more of the side leading on the scoreboard while it costs LOAD_LO-LOAD_HI, up to MAX_EXTRA extra.
3. Ride:  never buy the losing side to chase. If the lead flips, hold.
4. Lock:  only when the light side costs LOCK_MAX (15c) or less, buy it back to even, if that locks a profit.
Worst case per game: every extra contract loses (about 85c each) plus about 4c on the opening pair.
usage: python3 rn1_bot.py [--live]          run
       python3 rn1_bot.py --report [--live] results
"""
import csv, json, math, os, subprocess, sys, threading, time
import pair98 as p98

LIVE = "--live" in sys.argv
OPEN_MAX, HALF_MAX, HALF_S = 1.01, 1.03, 60
OPEN_LO, OPEN_HI = 0.25, 0.75
LOAD_LO, LOAD_HI, MAX_EXTRA, LOAD_GAP_S = 0.55, 0.85, 1, 60
LOCK_MAX, SIZE = 0.15, 1.0
MAX_GAMES, LOSS_LIMIT = (2, 2.00) if LIVE else (30, 1e9)
M = "live" if LIVE else "paper"
STATE, CSV, STOPFILE = f"data/rn1_{M}_state.json", f"data/rn1_{M}.csv", "data/rn1_stop"
log = p98.log
fee = p98.taker_fee

class Market(p98.Exchange):
    """prices, scores and orders"""
    def buy(self, t, n, limit, xi):
        """take up to n at limit or better now -> (filled, dollars, fees)"""
        if not LIVE:
            a = self.quote(t)[1]
            return (n, n * a, n * fee(a)) if 0 < a <= limit + 1e-9 else (0.0, 0.0, 0.0)
        oid = self.order(t, "bid", n, limit, xi, False)
        return self.get(oid)[1:] if oid else (0.0, 0.0, 0.0)
    def sell(self, t, n, xi):
        b = self.quote(t)[0]
        if not LIVE: return n, n * b, n * fee(b)
        oid = self.order(t, "ask", n, max(.01, round(b - .02, 2)), xi, False)
        return self.get(oid)[1:] if oid else (0.0, 0.0, 0.0)
    def feed(self, e, names):
        """which market ticker is home / away on Kalshi's scoreboard, and how big a lead counts"""
        ms = self.r._get("/milestones", {"related_event_ticker": e, "limit": 1}).get("milestones", [])
        if not ms: return None
        ttl, typ = ms[0].get("title") or "", (ms[0].get("type") or "").lower()
        words = lambda s: s.lower().replace(".", "").split()
        def pick(nm): 
            sc = {t: sum(w in words(v) for w in words(nm)) for t, v in names.items()}
            best = max(sc, key=sc.get); return best if sc[best] > min(sc.values()) else None
        if " at " in ttl: a, h = map(pick, ttl.split(" at ", 1))
        elif " vs" in ttl:
            one, two = map(pick, ttl.replace(" vs. ", " vs ").split(" vs ", 1))
            c1home = self.r._get(f"/live_data/milestone/{ms[0]['id']}", {}).get("live_data", {}).get("details", {}).get("competitor1_is_home")
            a, h = (two, one) if c1home else (one, two)
        else: return None
        if not a or not h or a == h: return None
        need = 6 if typ.startswith("basketball") else 8 if "football" in typ else 2 if typ.startswith("baseball") else 1
        return {"id": ms[0]["id"], "away": a, "home": h, "need": need}
    def leader(self, f):
        """(ticker of the side with a clear lead or None, live?)"""
        d = self.r._get(f"/live_data/milestone/{f['id']}", {}).get("live_data", {}).get("details", {})
        for k in ("points", "overall_score", "score"):
            if d.get("away_" + k) is not None and d.get("home_" + k) is not None:
                diff = float(d["away_" + k]) - float(d["home_" + k]); break
        else: return None, False
        live = str(d.get("status") or "").lower() in p98.LIVE_ST
        return (None if abs(diff) < f["need"] else f["away"] if diff > 0 else f["home"]), live

def results(): return list(csv.DictReader(open(CSV))) if os.path.exists(CSV) else []

class Bot:
    def __init__(self, x):
        self.x, self.G = x, (json.load(open(STATE)) if os.path.exists(STATE) else {})
        self.used = set(self.G) | {y["event"] for y in results()}; self.cands, self.said, self.look, self.skip = [], "", 0, {}
    def save(self):
        json.dump(self.G, open(STATE + ".tmp", "w")); os.replace(STATE + ".tmp", STATE)
    def add(self, g, t, got):
        g["pos"][t] = round(g["pos"][t] + got[0], 2); g["cost"] += got[1] + got[2]; g["fees"] += got[2]; self.save()
    def outcome(self, g): return " | ".join(f"{g['name'][t]} wins {100*(g['pos'][t]-g['cost']):+.0f}c" for t in g["pos"])

    def try_open(self, e):
        ms = self.x.markets(e)
        if len(ms) != 2 or any(m["status"] not in ("active", "open") for m in ms): return
        T = [m["ticker"] for m in ms]; name = {m["ticker"]: m.get("yes_sub_title") or m["ticker"] for m in ms}; q = {t: self.x.quote(t) for t in T}
        if any(not OPEN_LO <= q[t][1] <= OPEN_HI for t in T) or sum(q[t][1] for t in T) > OPEN_MAX + 1e-9: return
        f = self.x.feed(e, name)
        if not f: self.skip[e] = time.time() + 1800; return
        if not self.x.leader(f)[1]: return
        a, b = sorted(T, key=lambda t: -q[t][1]); xi = ms[0].get("exchange_index", 0)
        got = self.x.buy(a, SIZE, min(q[a][1] + .01, round(OPEN_MAX - q[b][1], 2)), xi)
        if got[0] <= 0: return
        self.used.add(e)
        self.G[e] = g = dict(pos={a: 0.0, b: 0.0}, cost=0.0, fees=0.0, name=name, names=f"{name[a]} / {name[b]}", feed=f, xi=xi, t=time.time(), load_t=0, stage="half", loads=0)
        self.add(g, a, got); self.pair(e, g)
    def pair(self, e, g):
        """finish the opening pair, or sell the first side if it can't be done quickly"""
        a, b = sorted(g["pos"], key=lambda t: -g["pos"][t]); n = round(g["pos"][a] - g["pos"][b], 2)
        ask = self.x.quote(b)[1]; paid = (g["cost"] - g["fees"]) / max(g["pos"][a], .01)
        if ask and paid + ask <= HALF_MAX + 1e-9: self.add(g, b, self.x.buy(b, n, ask, g["xi"]))
        if g["pos"][a] - g["pos"][b] <= .005: 
            g["stage"] = "open"; self.save(); log(f"{g['names']}: PAIR for {100*(g['cost']-g['fees']):.0f}c + {100*g['fees']:.1f}c fees")
        elif time.time() - g["t"] > HALF_S:
            s = self.x.sell(a, n, g["xi"]); g["pos"][a] = round(g["pos"][a] - s[0], 2); g["cost"] += s[2] - s[1]; g["fees"] += s[2]
            if g["pos"][a] <= .005: self.finish(e, "half pair sold", -g["cost"])
            self.save()
    def finish(self, e, how, pnl):
        g = self.G.pop(e); new = not os.path.exists(CSV)
        with open(CSV, "a", newline="") as f:
            w = csv.writer(f)
            if new: w.writerow(["closed_at", "event", "names", "how", "loads", "fees", "pnl"])
            w.writerow([time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()), e, g["names"], how, g["loads"], round(g["fees"], 4), round(pnl, 4)])
        self.save(); log(f"{g['names']}: DONE, {how}, {100*pnl:+.1f}c")

    def step(self, e, g):
        ms = {m["ticker"]: m for m in self.x.markets(e)}
        if any(m["status"] not in ("active", "open") for m in ms.values()):
            if all(m["status"] in ("finalized", "settled") for m in ms.values()):
                v = {t: float(m.get("settlement_value_dollars") or (m.get("result") == "yes")) for t, m in ms.items()}
                self.finish(e, "locked" if g["stage"] == "locked" else "loaded" if g["loads"] else "pair only", sum(n * v[t] for t, n in g["pos"].items()) - g["cost"])
            return
        if g["stage"] == "half": return self.pair(e, g)
        if g["stage"] == "locked": return
        lead, live = self.x.leader(g["feed"]); hi, lo = sorted(g["pos"], key=lambda t: -g["pos"][t]); k = round(g["pos"][hi] - g["pos"][lo], 2)
        if k > .005:                                          # loaded: lock only when the losing side is really cheap
            a = self.x.quote(lo)[1]
            if 0 < a <= LOCK_MAX + 1e-9 and g["pos"][hi] - g["cost"] - k * (a + fee(a)) > 0:
                got = self.x.buy(lo, k, a, g["xi"])
                if got[0] > 0:
                    self.add(g, lo, got); log(f"{g['names']}: LOCK, bought {got[0]:g} {g['name'][lo]} at {100*got[1]/got[0]:.0f}c -> {self.outcome(g)}")
                    if g["pos"][hi] - g["pos"][lo] <= .005: g["stage"] = "locked"; self.save()
                return
        if not live or not lead or time.time() - g["load_t"] < LOAD_GAP_S: return
        other = [t for t in g["pos"] if t != lead][0]
        if g["pos"][other] > g["pos"][lead] + .005 or g["pos"][lead] - g["pos"][other] > MAX_EXTRA - .5: return
        a = self.x.quote(lead)[1]
        if LOAD_LO <= a <= LOAD_HI:
            got = self.x.buy(lead, SIZE, a, g["xi"]); g["load_t"] = time.time()
            if got[0] > 0: g["loads"] += 1; self.add(g, lead, got); log(f"{g['names']}: LOAD {g['name'][lead]} at {100*got[1]/got[0]:.0f}c -> {self.outcome(g)}")

    def loop(self):
        for e in list(self.G):
            try: self.step(e, self.G[e])
            except Exception as ex: log(f"error {e}: {str(ex)[:140]}")
        pnl = sum(float(y["pnl"]) for y in results()); block = "stop file" if os.path.exists(STOPFILE) else "loss limit" if pnl <= -LOSS_LIMIT else ""
        msg = f"{len(self.G)} games open, {sum(g['stage'] == 'locked' for g in self.G.values())} locked, result {100*pnl:+.1f}c" + (f", no new games: {block}" if block else "")
        if msg != self.said: self.said = msg; log(msg)
        if block or time.time() - self.look < 12: return
        self.look = time.time()
        for e in list(self.cands):
            if len(self.G) >= MAX_GAMES: break
            if e in self.used or self.skip.get(e, 0) > time.time(): continue
            try: self.try_open(e)
            except Exception as ex: log(f"error opening {e}: {str(ex)[:140]}")

if __name__ == "__main__":
    if "--report" in sys.argv:
        R = results(); P = [float(y["pnl"]) for y in R]
        print(f"RN1 {M}: {len(R)} finished, {sum(v > 0 for v in P)} made money, total {100*sum(P):+.1f}c, fees {100*sum(float(y['fees']) for y in R):.1f}c")
        for h in sorted({y["how"] for y in R}): v = [float(y["pnl"]) for y in R if y["how"] == h]; print(f"  {h}: {len(v)}, {100*sum(v):+.1f}c")
        for g in (json.load(open(STATE)) if os.path.exists(STATE) else {}).values(): print("  open", g["stage"], g["names"], "|", " | ".join(f"{g['name'][t]} wins {100*(g['pos'][t]-g['cost']):+.0f}c" for t in g["pos"]))
        sys.exit()
    bot = Bot(Market()); log(f"RN1 {M.upper()}: pair at {100*OPEN_MAX:.0f}c or less, load the leader, lock at {100*LOCK_MAX:.0f}c or less")
    threading.Thread(target=p98.scan, args=(bot,), daemon=True).start()
    while True:
        try: bot.loop()
        except Exception as ex: log(f"error {str(ex)[:140]}")
        time.sleep(3)
