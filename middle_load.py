"""REAL MONEY. We hold a middle (1 Yes on the low total, 1 No on the high total). After kickoff, load 1 contract, once, on the side the game is going:
  scoring ahead of pace  -> Yes on the low line at 60-68c;   scoring behind pace, once 5 minutes are played -> No on the high line at 72-85c.
Only when our fair value (points so far, time left, real finals) says that side is worth at least its price, and Kalshi's and ESPN's scores agree.
If the load drops 15c from its average price, sell all of it once and stop loading. The original pair is never sold. Any surprise: stop and touch nothing.
  python3 middle_load.py --live --until EPOCH"""
import sys, os, json, time, uuid, pickle, requests, numpy as np
from kalshi_client import KalshiREST
from mm_live import Net, Halt
HERE = os.path.dirname(os.path.abspath(__file__)); G = "KXNCAAFTOTAL-27JAN02OKLAWIS"; LOW, HIGH = G + "-38", G + "-48"; MS, ESPN = "c55fa2cf-f6a3-5eb6-9804-7ae9aec857ed", "401874432"
ZONE = {"yes": (60, 68), "no": (72, 85)}; DROP, HOLD_S, STOP_HOLD_S, CENTRE, SPREAD = 15, 4, 4, 37.2, 14.4; STATE = os.path.join(HERE, "data", "middle_load.json")
def log(s): print(time.strftime("%m-%d %H:%M:%S"), s, flush=True)
cents = lambda x: round(float(x) * 100, 2)
def multipliers(path):
    x = np.array([g[2] + g[3] for g in pickle.load(open(path, "rb"))]); K = np.arange(0, 131); c = np.array([(x == k).sum() for k in K], float)
    s = np.array([np.average(c, weights=np.exp(-.5 * ((K - k) / 5) ** 2)) for k in K]); return K, (c + .02) / (s + .02)
def fair(pts, left, K, M):
    """chance in cents of Yes over 37.5 and of No over 47.5; left = share of the game still to play"""
    if left <= 0: return 100. * (pts > 37.5), 100. * (pts < 47.5)
    w = np.exp(-.5 * ((K - pts - CENTRE * left) / (SPREAD * left ** .5)) ** 2) * M * (K >= pts); w = w / w.sum(); return 100 * w[K > 37.5].sum(), 100 * w[K < 47.5].sum()
def left_of(q, clock): m, s = clock.split(":"); return 0. if q > 4 else max(0, (4 - q) * 15 + int(m) + float(s) / 60) / 60
class Loader:
    def __init__(self, net, K, M, until, espn, sleep=time.sleep, clock=time.time, state=STATE):
        self.n, self.K, self.M, self.until, self.espn, self.sleep, self.clock, self.path = net, K, M, until, espn, sleep, clock, state
        self.s = json.load(open(state)) if os.path.exists(state) else {"load": None, "done": False}; self.since = None; self.bad = None; self.told = 0; self.last = None
    def save(self): open(self.path + ".t", "w").write(json.dumps(self.s)); os.replace(self.path + ".t", self.path)
    def expect(self):
        L = self.s["load"]; x = {LOW: 1., HIGH: -1.}
        if L and not self.s["done"]: x[LOW if L["side"] == "yes" else HIGH] += L.get("n", 1) * (1 if L["side"] == "yes" else -1)
        return x
    def check(self):
        h = self.n.holding(); e = self.expect()
        if any(abs(h.get(t, 0) - v) > .005 for t, v in e.items()): raise Halt(f"holdings are not what I expected ({ {t[-2:]: h.get(t, 0) for t in e} }), touching nothing")
    def quotes(self):
        o = {}
        for side, t in (("yes", LOW), ("no", HIGH)):
            m = self.n.get(f"/markets/{t}")["market"]; b, a = cents(m["yes_bid_dollars"]), cents(m["yes_ask_dollars"]); o[side] = (m["status"],) + ((b, a) if side == "yes" else (100 - a, 100 - b))
        return o
    def trade(self, side, buy, limit, n=1):
        t = LOW if side == "yes" else HIGH; up = (side == "yes") == buy; px = limit if side == "yes" else 100 - limit
        b = {"ticker": t, "client_order_id": "mid-" + uuid.uuid4().hex, "side": "bid" if up else "ask", "count": f"{n:.2f}", "price": f"{px / 100:.4f}", "time_in_force": "fill_or_kill", "self_trade_prevention_type": "taker_at_cross", "exchange_index": 0}
        try: st, d = self.n.send("POST", "/portfolio/events/orders", b)
        except requests.RequestException as e: raise Halt(f"no answer to an order ({type(e).__name__}): checking by hand needed")
        if st >= 300:
            if "fill_or_kill" in str(d).lower() or "insufficient_resting" in str(d).lower() or st == 429: return None
            raise Halt(f"order rejected: {st} {str(d)[:160]}")
        if float(d.get("fill_count") or 0) < n - .005: return None
        p = 100 * float(d["average_fill_price"]); return round(p if side == "yes" else 100 - p, 2)
    def step(self):
        now = self.clock(); d = self.n.get(f"/live_data/milestone/{MS}")["live_data"]["details"]; Q = self.quotes(); pts = int(d["home_points"]) + int(d["away_points"]); q = int(d["quarter"] or 1); left = left_of(q, d["clock"] or "15:00"); on = d["status"] not in ("scheduled", "closed", "complete", "completed")
        F = dict(zip(("yes", "no"), fair(pts, left, self.K, self.M))); L = self.s["load"]; line = f"Q{q} {d['clock']} OKLA {d['away_points']} WIS {d['home_points']} | Yes over 37.5 {Q['yes'][1]:g}/{Q['yes'][2]:g} fair {F['yes']:.0f} | No over 47.5 {Q['no'][1]:g}/{Q['no'][2]:g} fair {F['no']:.0f} | {d['status']}"
        if pts != self.last or now - self.told > 300: log(line); self.last, self.told = pts, now
        if d["status"] in ("closed", "complete", "completed"): log("GAME OVER " + line); return True
        if L and not self.s["done"]:
            st, b, a = Q[L["side"]]
            self.bad = (self.bad or now) if st == "active" and b > 0 and a - b <= 6 and b <= L["paid"] - DROP + 1e-6 else None
            if self.bad and now - self.bad >= STOP_HOLD_S:
                self.check(); p = self.trade(L["side"], False, max(b - 3, 1), L.get("n", 1))
                if p is not None: self.s["done"] = True; L["sold"] = p; self.save(); log(f"SOLD THE LOAD: {L.get('n', 1)} {L['side']} at {p:g}c, paid {L['paid']:g}c. The pair stays. No more loading. | {line}"); self.check()
        elif not L and on and not d.get("is_under_review") and not d.get("pending_try"):
            pace = CENTRE * (1 - left); side = "yes" if pts > pace else "no" if left <= 55 / 60 and pts < pace else None; ok = False
            if side: st, b, a = Q[side]; ok = st == "active" and ZONE[side][0] <= a <= ZONE[side][1] and a - b <= 4 and a <= F[side] <= a + 15      # further off than 15c: our number is more likely wrong than the market
            if not ok: self.since = None
            else:
                if not self.since or self.since[0] != side: self.since = (side, now)
                if now - self.since[1] >= HOLD_S and self.espn() == pts:
                    self.check(); p = self.trade(side, True, min(a + 1, ZONE[side][1]))
                    if p is not None: self.s["load"] = {"side": side, "paid": p, "at": now}; self.save(); log(f"LOADED 1 {side} at {p:g}c | {line}"); self.check()
                    else: self.since = None
        return False
    def run(self):
        try:
            self.check(); log(f"watching, holdings as expected, load so far: {self.s}"); i = 0
            while self.clock() < self.until:
                if self.step(): break
                i += 1
                if i % 20 == 0: self.check()
                self.sleep(3)
            else: log("time is up for this run, state saved")
        except Exception as e: log(f"STOPPED: {type(e).__name__}: {str(e)[:220]} | held on Kalshi: {self.n.holding()}")
def espn_points():
    try: c = requests.get("https://site.api.espn.com/apis/site/v2/sports/football/college-football/scoreboard", params={"dates": "20270102", "groups": 80, "limit": 300}, timeout=6).json()["events"]; return sum(int(x["score"]) for e in c if e["id"] == ESPN for x in e["competitions"][0]["competitors"])
    except Exception: return None
if __name__ == "__main__":
    if "--live" not in sys.argv: sys.exit(__doc__)
    K, M = multipliers(os.path.join(HERE, "data", "cfb_finals.pkl")); Loader(Net(KalshiREST()), K, M, float(sys.argv[sys.argv.index("--until") + 1]), espn_points).run()
