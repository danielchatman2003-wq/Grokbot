"""Market making with sportsbook odds. Paper by default. With --live, games IN PROGRESS use real money; upcoming games always stay on paper.

Waits with a 1-contract bid on a team at least ROOM under its devigged sportsbook price (after Kalshi's maker fee, where the league
has one), at Kalshi's best bid or 1c above it; in live games up to DEEP below the best bid, so both sides wait and the price comes to us. Both teams of a game can have a bid. The bid is pulled as soon as the odds move so the
room is under KEEP, when too few books have fresh prices, or just before the game starts. After a fill, the other team is
bid only at a price that locks a profit; otherwise the contract is held to the end.
Before a real bid, w.checked() asks when the books were really read: 3+ books read in the last 20 s must give the same answer. That is good for
CHECK_OK_S while the websocket shows no change; any change comes over the websocket within about a second and is acted on at once.
Live games: Kalshi often moves before the sportsbooks, so we only bid when Kalshi's price has been steady for CALM_S, and pull if it drops 1c.
Real bids: post-only, 1 contract, expire by themselves after LIFE_S (a crash can not leave one behind). Client order ids start with "mm-";
recover() finds any fill or leftover bid from the account itself. Limits: MAX_REAL dollars in open bets + bids, no new bids after LOSS_LIMIT
or while data/mm_stop exists.
On paper a bid only counts as filled when a real Kalshi trade happens BELOW it while it was waiting (a trade at our price may not reach us).
Upcoming and live games are scored apart. MARK_S after each fill the sportsbook price is saved: it shows if we only get filled when a team is dropping.
usage: python3 mm_bot.py [--live]   run
       python3 mm_bot.py --report   results
"""
import datetime as dt, os, time, uuid
from concurrent.futures import ThreadPoolExecutor
import requests
import odds_ws as w
import odds_live as o
from odds_live import add, fee, find, log, rows
from odds_scan import day, kalshi

ROOM, KEEP, LOCK, LAG, MARK_S = 0.02, 0.01, 0.01, 1.0, 600
AGE, BOOKS = {"upcoming": 300, "live": 120}, {"upcoming": 3, "live": 3}   # websocket age = time since the price last changed
CHECK_OK_S, DEEP = 120, 0.05
MAX_REAL, LOSS_LIMIT, LIFE_S, CALM_S = 4.00, 2.00, 45, 10
AHEAD_S, STOP_S, FAIR_LO, FAIR_HI, MAX_RISK = 12 * 3600, 120, 0.12, 0.88, 10.0
FILLS, MARKS, STOPFILE = "data/mm_fills.csv", "data/mm_marks.csv", "data/mm_stop"
SPORTS = {k: s for k, s in o.SPORT if s != "tennis"}
ET = dt.timezone(dt.timedelta(hours=-5))
stamp = lambda t: dt.datetime.fromtimestamp(t, dt.timezone.utc).isoformat()[:19]
unstamp = lambda s: dt.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()

class Exchange(o.Exchange):
    def bid(self, t, n, px, xi):
        """post-only bid that expires by itself. Returns the order id or None"""
        if not self.fund(xi, n * px + 0.03): return None
        cid = f"mm-{uuid.uuid4()}"
        b = {"ticker": t, "client_order_id": cid, "side": "bid", "count": f"{n:.2f}", "price": f"{px:.4f}", "time_in_force": "good_till_canceled", "expiration_time": int(time.time()) + LIFE_S,
             "post_only": True, "cancel_order_on_pause": True, "self_trade_prevention_type": "taker_at_cross", "exchange_index": xi}
        try: st, d = self.send("POST", "/portfolio/events/orders", b)
        except requests.RequestException as ex:
            log(f"error: order reply lost ({str(ex)[:60]}), looking it up"); time.sleep(3)
            return next((z["order_id"] for z in self.mine() if z["client_order_id"] == cid), None)
        return d.get("order_id") if st < 300 else None
    def get(self, oid):
        """like Exchange.get, but Kalshi needs a moment before a new order can be read"""
        for k in range(4):
            try: return super().get(oid)
            except requests.HTTPError as ex:
                if ex.response.status_code != 404 or k == 3: raise
                time.sleep(.5)
    def mine(self): return [z for z in self.r._get("/portfolio/orders", {"limit": 200}).get("orders", []) if (z.get("client_order_id") or "").startswith("mm-")]

class Feed(w.Feed):
    SNAP = 600
    def board(self, sport, now):
        """every game of the sport as [(start, game)], in the shape odds_live reads"""
        out = []
        with self.lock:
            for (h, a), v in self.g.get(sport, {}).items():
                try: st = unstamp(v["start"])
                except (AttributeError, ValueError): continue
                out.append((st, {"home_team": h, "away_team": a, "bookmakers": [{"key": k, "markets": [{"key": "h2h", "age_seconds": now - min(b[h][1], b[a][1]),
                    "outcomes": [{"name": h, "price": b[h][0]}, {"name": a, "price": b[a][0]}]}]} for k, b in v["books"].items() if h in b and a in b]}))
        return out

def price(v, P, bid, ask, mf, cost_other=None, deep=0.0):
    """our bid, or None. v = devigged chance, P = [(book, chance)], mf = maker fee rate, cost_other = what the other team cost if we hold it"""
    if not 0 < bid < ask < 1: return None
    room = 0.0 if cost_other is not None else ROOM
    top = v - room
    if cost_other is not None: top = min(top, 1 - LOCK - cost_other)
    px = round(min(bid + 0.01, ask - 0.01), 2)
    while px + mf * px * (1 - px) > top + 1e-9 or px > min(p for _, p in P) + 1e-9:
        px = round(px - 0.01, 2)
        if px < bid - deep - 1e-9 or px <= 0: return None  # too far below what others pay
    return px if px >= bid - deep - 1e-9 else None

class Bot:
    def __init__(self, x, feed):
        self.x, self.feed = x, feed; self.G, self.mf, self.Q, self.old = {}, {}, {}, []; self.looked, self.traded = {}, {}; self.n = dict(bids=0, pulled=0)
        self.F = {y["ticker"]: y for y in rows(FILLS)}; self.M = {y["ticker"] for y in rows(MARKS)}; self.t_list = 0; self.mid = {}; self.odd = set(); self.ok = {}; self.wait = {}
        if o.LIVE: self.recover()
    def refresh(self):
        def one(k):
            try:
                if k not in self.mf: self.mf[k] = 0.0175 if "maker" in (self.x.r._get("/series/" + k, {})["series"].get("fee_type") or "") else 0.0
                return {e: (k, [{q: m.get(q) for q in ("ticker", "yes_sub_title", "exchange_index")} for m in ms]) for e, ms in kalshi(self.x.r, k).items()}
            except Exception as ex: log(f"error listing {k}: {str(ex)[:80]}"); return {e: v for e, v in self.G.items() if v[0] == k}
        with ThreadPoolExecutor(3) as p: self.G = {e: v for d in p.map(one, SPORTS) for e, v in d.items()}
        self.t_list = time.time()
    def fairs(self, e, now, boards):
        """(stage, {ticker: (chance, books)}) for a game, or None"""
        k, ms = self.G[e]; sport = SPORTS[k]
        if sport not in boards: boards[sport] = self.feed.board(sport, now)
        B = {id(g): st for st, g in boards[sport] if dt.datetime.fromtimestamp(st, ET).date() == day(e)}
        f = find([g for _, g in boards[sport] if id(g) in B], {m["ticker"]: m["yes_sub_title"] or "" for m in ms})
        if not f: return None
        left = B[id(f[0])] - now
        stage = "live" if left < 0 else "upcoming"
        if stage == "upcoming" and not STOP_S < left < AHEAD_S or left < -6 * 3600: return None
        o.MAX_AGE, o.MIN_BOOKS = AGE[stage], BOOKS[stage]; out = {}
        for m in ms:
            v, P = o.fair(f[0], f[1][m["ticker"]])
            if v is not None: out[m["ticker"]] = (v, P)
        return stage, out
    def sure(self, e, t, v, px, args, now):
        """price for a real bid once really-checked book prices agree, or None"""
        k = self.ok.get(t)
        if k and now - k[0] < CHECK_OK_S and abs(v - k[1]) < 0.015: return px
        if now < self.wait.get(t, 0): return None
        self.wait[t] = now + 30; f = find(w.checked(SPORTS[self.G[e][0]]), {m["ticker"]: m["yes_sub_title"] or "" for m in self.G[e][1]})
        if not f: return None
        o.MAX_AGE, o.MIN_BOOKS = w.CHECK_AGE, BOOKS["live"]; z, P = o.fair(f[0], f[1][t])
        p2 = price(z, P, *args) if z is not None else None
        if p2 is None: return None
        self.wait.pop(t); self.ok[t] = (now, v, p2); return min(px, p2)
    def risk(self, real): return sum(float(y["cost"]) for t, y in self.F.items() if t not in o.DONE and bool(y["order"]) == real) + sum(q["px"] * q["n"] for q in self.Q.values() if bool(q["oid"]) == real)
    def result(self, real): return sum(o.DONE[t] * float(y["n"]) - float(y["cost"]) for t, y in self.F.items() if t in o.DONE and bool(y["order"]) == real)
    def pull(self, t, now):
        q = self.Q[t]
        if q["oid"]:                                       # Kalshi may show it as waiting for a second after the cancel: it stays in Q until it is really gone
            if now - q.get("cut", 0) >= 5: self.n["pulled"] += "cut" not in q; q["cut"] = now; self.x.cancel(q["oid"], t, q["xi"])
            self.check(q, now); return
        self.n["pulled"] += 1; self.Q.pop(t); q["end"] = now + LAG; self.old.append(q)
    def check(self, q, now, v=None):
        """read a real bid's own record: save a fill, forget it once it is no longer waiting"""
        try: waiting, n, d, f = self.x.get(q["oid"])
        except requests.HTTPError as ex:
            if ex.response.status_code != 404: raise
            if now - q["at"] > LIFE_S + 30: self.Q.pop(q["t"], None); log(f"error: bid on {q['team']} can not be read; recover() will find any fill")
            return                                         # keep it, look again in 2 s
        if n > 0 and waiting: self.x.cancel(q["oid"], q["t"], q["xi"]); waiting, n, d, f = self.x.get(q["oid"])       # part filled: take that part
        if waiting: return
        self.Q.pop(q["t"], None)
        if n > 0: self.fill(q, now, v, n, d + f)
    def recover(self):
        """from the account itself: cancel bids we do not know about, save fills we missed"""
        known = {q["oid"] for q in self.Q.values()} | {y["order"] for y in self.F.values()}
        for z in self.x.mine():
            if z["order_id"] in known: continue
            t = z["ticker"]
            if z["status"] == "resting": self.x.cancel(z["order_id"], t, z.get("exchange_index") or 0)
            _, n, d, f = self.x.get(z["order_id"])
            if n > 0 and t in self.F: log(f"error: a second fill on {t} ({n:g} for ${d:.2f}) is not in the results") if z["order_id"] not in self.odd else None; self.odd.add(z["order_id"])
            elif n > 0: self.fill(dict(t=t, e=t.rsplit("-", 1)[0], team=t.split("-")[-1], stage="live", px=round(d / n, 4), v=d / n, at=time.time(), mf=0, oid=z["order_id"]), time.time(), None, n, d + f)
    def filled(self, q, now):
        """did a real trade go through below our bid while it was waiting?"""
        d = self.x.r._get("/markets/trades", {"ticker": q["t"], "min_ts": int(q["at"]), "limit": 1000})
        return any(q["at"] + LAG <= unstamp(z["created_time"]) <= q.get("end", now) and float(z["yes_price_dollars"]) < q["px"] - 1e-9 for z in d.get("trades", []))
    def fill(self, q, now, v, n=1.0, cost=None):
        t, px = q["t"], q["px"]; other = next((z for z in self.F if z != t and z.rsplit("-", 1)[0] == q["e"]), None); cost = px + q["mf"] * px * (1 - px) if cost is None else cost
        y = dict(at=stamp(now), ticker=t, team=q["team"], stage=q["stage"], px=px, n=n, cost=round(cost, 4), fair_bid=round(q["v"], 4), fair_fill="" if v is None else round(v, 4), waited=round(now - q["at"]), order=q["oid"]); self.F[t] = y; add(FILLS, y)
        log(f"{'BOUGHT' if q['oid'] else 'PAPER FILL'} {n:g} {q['team']} at {100*px:.0f}c ({q['stage']}), sportsbooks said {100*q['v']:.1f}c" + (f", now {100*v:.1f}c" if v is not None else "") + (f" | PAIRED, locks {100*(min(n, float(self.F[other]['n']))-cost-float(self.F[other]['cost'])):+.1f}c" if other else ""))
    def step(self, now=None):
        now = now or time.time(); boards = {}; V = {}
        for e in self.G:
            z = self.fairs(e, now, boards)
            if z: V[e] = z
        look = lambda e, t: V.get(e, (None, {}))[1].get(t)
        for t, q in list(self.Q.items()):                                       # 1. pull bids the odds have moved against
            z = look(q["e"], t); c = q["px"] + q["mf"] * q["px"] * (1 - q["px"])
            if not z or V[q["e"]][0] != q["stage"] or z[0] - c < (KEEP if not q["lock"] else -0.01): self.pull(t, now)
        for q in self.old + list(self.Q.values()):                              # 2. was a waiting bid hit?
            if q["oid"]:
                if now - self.traded.get(q["t"], 0) >= 2 and self.Q.get(q["t"]) is q: self.traded[q["t"]] = now; z = look(q["e"], q["t"]); self.check(q, now, v=z and z[0])
                continue
            if "end" not in q and now - self.traded.get(q["t"], 0) < 10: continue
            if "end" in q and now < q["end"] + 3: continue
            self.traded[q["t"]] = now; hit = q["t"] not in self.F and self.filled(q, now)
            if "end" in q: self.old.remove(q)
            if hit:
                self.Q.pop(q["t"], None); z = look(q["e"], q["t"]); self.fill(q, now, z and z[0])
        for t, y in self.F.items():                                             # 3. where did the odds go after a fill?
            if t in self.M or now - unstamp(y["at"] + "Z") < MARK_S: continue
            z = look(t.rsplit("-", 1)[0], t)
            if z or now - unstamp(y["at"] + "Z") > 3 * MARK_S: self.M.add(t); add(MARKS, dict(ticker=t, fair=round(z[0], 4) if z else ""))

        stop = os.path.exists(STOPFILE); k = 0
        for e in sorted(V, key=lambda e: (V[e][0] != "live", self.looked.get(e, 0))):     # 4. place or move bids: live games first, then the oldest look
            stage, S = V[e]; every = 3 if stage == "live" else 30
            if now - self.looked.get(e, 0) < every or k >= 2 and stage != "live": continue
            T = [m["ticker"] for m in self.G[e][1]]; self.looked[e] = now
            if not any(t in S and t not in self.F and FAIR_LO < S[t][0] < FAIR_HI for t in T): continue
            k += stage != "live"
            for m in self.G[e][1]:
                t = m["ticker"]
                if t in self.F or t not in S or not FAIR_LO < S[t][0] < FAIR_HI: continue
                ot = next(u for u in T if u != t); hold = self.F.get(ot); v, P = S[t]; b, a = self.x.quote(t)[:2]; cur = self.Q.get(t); mf = self.mf[self.G[e][0]]; real = o.LIVE and stage == "live"
                H = self.mid[t] = [z for z in self.mid.get(t, []) if now - z[0] < 3 * CALM_S] + [(now, (a + b) / 2)]; calm = True
                if stage == "live":
                    O = [z[1] for z in H if now - z[0] >= CALM_S]; calm = bool(O) and H[-1][1] >= max(O + [z[1] for z in H]) - 0.0051
                    if cur and H[-1][1] < cur["mid"] - 0.0099: self.pull(t, now); continue       # Kalshi dropped: the sportsbooks may follow
                if t in self.F or cur and "cut" in cur: continue
                if cur and abs(b - cur["px"]) < 1e-9: continue                  # we are part of the best bid already
                full = not hold and self.risk(real) - (cur["px"] * cur["n"] if cur else 0) + b > (MAX_REAL if real else MAX_RISK) or real and not hold and self.result(True) <= -LOSS_LIMIT
                deep = DEEP if stage == "live" else 0.0
                if cur and not stop and b - deep - 1e-9 <= cur["px"] <= b + 1e-9 and not cur["lock"] and KEEP <= v - cur["px"] - mf * cur["px"] * (1 - cur["px"]) <= ROOM + 0.015: continue     # still a good place to wait
                px = None if stop or full or hold and bool(hold["order"]) != real else price(v, P, b, a, mf, float(hold["cost"]) / float(hold["n"]) if hold else None, deep)
                if cur and (px is None or abs(px - cur["px"]) > 1e-9): self.pull(t, now); cur = self.Q.get(t)
                if px is None or cur or not calm or t in self.F: continue
                if real: px = self.sure(e, t, v, px, (b, a, mf, float(hold["cost"]) / float(hold["n"]) if hold else None, deep), now)
                if px is None: continue
                n = float(hold["n"]) if hold else 1.0; xi = m.get("exchange_index") or 0; oid = self.x.bid(t, n, px, xi) if real else ""
                if oid is None: continue                                        # rejected: the price moved, look again soon
                self.Q[t] = dict(t=t, e=e, team=m["yes_sub_title"], stage=stage, px=px, v=v, at=now, mf=mf, lock=bool(hold), n=n, xi=xi, oid=oid, mid=(a + b) / 2); self.n["bids"] += 1
        return V

def settle(x, F):
    for t in F:
        if t not in o.DONE:
            m = x.r._get("/markets/" + t, {})["market"]
            if m["status"] in ("finalized", "settled"): o.DONE[t] = float(m.get("settlement_value_dollars") or (m.get("result") == "yes"))
def report(x):
    F = {y["ticker"]: y for y in rows(FILLS)}; M = {y["ticker"]: y["fair"] for y in rows(MARKS)}; settle(x, F); c = lambda t: float(F[t]["cost"]) / float(F[t]["n"])
    for name, ok in (("REAL MONEY, live games", lambda y: y["order"]), ("paper, live games", lambda y: not y["order"] and y["stage"] == "live"), ("paper, upcoming games", lambda y: not y["order"] and y["stage"] == "upcoming")):
        T = [t for t in F if ok(F[t])]; m = [float(M[t]) - c(t) for t in T if M.get(t)]; d = [o.DONE[t] * float(F[t]["n"]) - float(F[t]["cost"]) for t in T if t in o.DONE]
        G = {}
        for t in T: G.setdefault(t.rsplit("-", 1)[0], []).append(t)
        L = [g for g in G.values() if len(g) == 2]
        print(f"MARKET MAKING {name}: {len(T)} fills" + (f", {100*sum(float(F[t]['fair_bid'])-c(t) for t in T)/len(T):+.1f}c room when we bid" if T else "") + (f", {100*sum(m)/len(m):+.1f}c left 10 min after ({len(m)} checked)" if m else "") + f", {len(d)} finished {100*sum(d):+.1f}c, {len(L)} locked pairs {100*sum(1-c(a)-c(b) for a, b in L):+.1f}c")

def main():
    x = Exchange()
    if o.REPORT: return report(x)
    feed = Feed(); feed.want(sorted(set(SPORTS.values()))); b = Bot(x, feed); b.refresh(); t_log = t_set = t_rec = 0
    log(f"{'LIVE market making (real money on games in progress, max $%.0f, stop at -$%.0f; upcoming on paper)' % (MAX_REAL, LOSS_LIMIT) if o.LIVE else 'PAPER market making'}: bid {100*ROOM:.0f}c+ under the devigged price, pull under {100*KEEP:.0f}c, 1 contract a team, {len(b.G)} games listed")
    time.sleep(8)
    while True:
        try:
            if time.time() - b.t_list > 600: b.refresh()
            if time.time() - t_set > 120: t_set = time.time(); settle(x, b.F)
            if o.LIVE and time.time() - t_rec > 60: t_rec = time.time(); b.recover()
            V = b.step()
            if time.time() - t_log > 120:
                t_log = time.time(); up = sum(z[0] == "upcoming" for z in V.values())
                log(f"{len(V)-up} live and {up} upcoming games with odds | {len(b.Q)} bids waiting: " + ", ".join(f"{'REAL ' if q['oid'] else ''}{q['team']} {100*q['px']:.0f}c (worth {100*q['v']:.0f})" for q in list(b.Q.values())[:6]) + f" | {b.n['bids']} placed, {b.n['pulled']} pulled, {len(b.F)} fills | real: ${b.risk(True):.2f} in use, result {100*b.result(True):+.1f}c")
        except Exception as ex: log(f"error {type(ex).__name__} {str(ex)[:140]}"); time.sleep(5)
        time.sleep(1)
if __name__ == "__main__": main()
