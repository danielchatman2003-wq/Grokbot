"""Waiting-order bot (RN1 style): in live games, wait on BOTH sides of one market under the devigged sportsbooks. Never buys right away. --live = real money.

Fair:   middle of BOOKS+ independent devigged books on the exact line, within AGREE of Kalshi's own live price (further apart = somebody is late: no orders).
Orders: post-only, 1 contract a side, never above Kalshi's best bid, EDGE under fair after any maker fee, no book may say it is a bad price.
        YES + NO in the same market pay $1 together, so both sides filled = profit locked and paid at once.
Pull:   Kalshi moves more than 1c in CALM_S, the books or the stream go away or disagree -> both orders are cancelled within a fraction of a second.
        Orders also expire by themselves after TTL seconds, in case this program dies.
Filled on one side: only wait on the other side, at a price that makes the pair cost under $1 with LOCK profit. Otherwise the contract is held to the end.
Limits: 1 contract a side, one market per game, MAX_RISK if every order filled on one side, no new orders at -LOSS_LIMIT. data/rest_stop = no new orders.
usage: python3 rest_bot.py --live | --report --live
"""
import collections, datetime as dt, math, os, signal, statistics as S, sys, threading, time, uuid
from concurrent.futures import ThreadPoolExecutor
import requests
import gap_bot as g
import mispricing as M
import odds_live as o
from odds_live import add, log, rows

LEAGUES = [(p, "GAME", s) for p, s in M.SPORTS] + [("KXAHL", "GAME", "icehockey_ahl"), ("KXNBL", "GAME", "basketball_nbl")] + [(p, "GAME", s) for p, s in (
    ("KXEPL", "soccer_epl"), ("KXLALIGA", "soccer_spain_la_liga"), ("KXSERIEA", "soccer_italy_serie_a"), ("KXLIGUE1", "soccer_france_ligue_one"),
    ("KXBUNDESLIGA", "soccer_germany_bundesliga"), ("KXEFLCHAMPIONSHIP", "soccer_england_championship"), ("KXLIGAPORTUGAL", "soccer_portugal_primeira_liga"))]
EDGE, AGREE, BOOKS, LOCK, LO, HI = 0.015, 0.04, 2, 0.01, 0.15, 0.85
CALM_NEW, CALM_S, TTL, MAX_RISK, LOSS_LIMIT, AGAIN_S, BOOK_AGE = 30, 10, 90, 4.00, 1.00, 30, 45
g.WS_AGE = BOOK_AGE
FILLS, STOPFILE = "data/rest_live.csv", "data/rest_stop"
down, stamp = g.down, g.stamp
OTHER = {"YES": "NO", "NO": "YES"}
game = lambda t: t.split("-")[1]

class Exchange(g.Exchange):
    def rest(self, t, side, px, n, xi):
        body = {"ticker": t, "client_order_id": "rst-" + str(uuid.uuid4()), "side": "bid" if side == "YES" else "ask", "count": f"{n:.2f}", "price": f"{px if side == 'YES' else 1 - px:.4f}",
                "time_in_force": "good_till_canceled", "post_only": True, "expiration_time": int(time.time()) + TTL, "cancel_order_on_pause": True, "self_trade_prevention_type": "taker_at_cross", "exchange_index": xi}
        try: st, d = self.send("POST", "/portfolio/events/orders", body)
        except requests.RequestException as ex:
            log(f"  order reply lost ({str(ex)[:60]}), looking it up"); time.sleep(2)
            return next((z["order_id"] for z in self.r._get("/portfolio/orders", {"ticker": t, "limit": 50}).get("orders", []) if z.get("client_order_id") == body["client_order_id"]), None)
        return d.get("order_id") if st < 300 else None
    def pockets(self, used):
        """keep some cash ready in each exchange pocket the live games use (Kalshi's balance call takes ~2 s: never while an order waits)"""
        B = {y["exchange_index"]: float(y["balance"]) for y in self.r._get("/portfolio/balance", {})["balance_breakdown"]}
        for xi in used:
            if B.get(xi, 0) < 1.5: self.fund(xi, 2.5)
    def resting(self):
        """({our order: contracts filled}, [(ticker, exchange) of ours], games where someone else on this account has orders)"""
        Z = self.r._get("/portfolio/orders", {"status": "resting", "limit": 200}).get("orders", []); ours = lambda z: (z.get("client_order_id") or "").startswith("rst-")
        return {z["order_id"]: float(z["fill_count_fp"]) for z in Z if ours(z)}, [(z["order_id"], z["ticker"], z.get("exchange_index") or 0) for z in Z if ours(z)], {game(z["ticker"]) for z in Z if not ours(z) and "-" in z["ticker"]}
    def positions(self): return {p["ticker"]: float(p["position_fp"]) for p in self.r._get("/portfolio/positions", {"count_filter": "position", "limit": 200}).get("market_positions", []) if float(p["position_fp"])}
    def recent(self): return [(z["order_id"], z["ticker"], "YES" if z["book_side"] == "bid" else "NO") for z in self.r._get("/portfolio/orders", {"limit": 200}).get("orders", []) if (z.get("client_order_id") or "").startswith("rst-") and float(z["fill_count_fp"]) > 0]
    def result(self, t):
        """what YES paid, or None while the market is open"""
        m = self.r._get("/markets/" + t, {})["market"]
        return float(m.get("settlement_value_dollars") or (m.get("result") == "yes")) if m["status"] in ("finalized", "settled") else None

def ledger():
    """every fill in order -> (locked or finished profit, {ticker: [side, contracts, dollars]} still open)"""
    pnl, H = 0.0, {}
    for y in rows(FILLS):
        t, s, n, c = y["ticker"], y["side"], float(y["n"]), float(y["cost"]); h = H.get(t)
        if s == "END":
            if h: pnl += h[1] * (c if h[0] == "YES" else 1 - c) - h[2]; H.pop(t)
            continue
        if h and h[0] != s:
            k = min(n, h[1]); pnl += k - h[2] * k / h[1] - c * k / n; h[2] -= h[2] * k / h[1]; h[1] = round(h[1] - k, 2); c -= c * k / n; n = round(n - k, 2)
            if h[1] < 0.005: H.pop(t); h = None
            if n < 0.005: continue
        if h: h[1] = round(h[1] + n, 2); h[2] += c
        else: H[t] = [s, n, c]
    return pnl, H

class Slot:
    """one market of one game"""
    def __init__(self, t): self.t, self.leg, self.info, self.idle, self.checked = t, {"YES": None, "NO": None}, None, 0, 0

class Bot:
    def __init__(self, x, feed, px, pool=None):
        self.x, self.feed, self.px, self.pool = x, feed, px, pool or ThreadPoolExecutor(12)
        self.link, self.S, self.K, self.skip, self.busy, self.sure = {}, {}, collections.defaultdict(collections.deque), {}, set(), False
        self.pnl, self.H = ledger(); self.lock = threading.RLock(); self.placed = 0
    def start(self):
        """clean slate: take out our old orders and book fills that were missed"""
        for oid, t, xi in self.x.resting()[1]: self.x.cancel(oid, t, xi)
        time.sleep(1); have = collections.Counter()
        for y in rows(FILLS): have[y["order"]] += float(y["n"])
        for oid, t, s in reversed(self.x.recent()):
            _, n, d, f = self.x.info(oid, s)
            if n - have[oid] > 0.005: k = (n - have[oid]) / n; self.book(t, s, oid, n - have[oid], (d + f) * k, t)
        for t in self.H: self.S[t] = Slot(t)
        self.px.want(self.H); self.look_around()
    def look_around(self):
        """games where the user or another bot has a position or orders are left alone"""
        P = self.x.positions(); self.busy = self.x.resting()[2] | {game(t) for t in P if t not in self.H and "-" in t}
        for t, s in list(self.S.items()):
            if t in self.H and abs(P.get(t, 0) - self.H[t][1] * (1 if self.H[t][0] == "YES" else -1)) > 0.02 and time.time() - s.idle > 5: self.odd = getattr(self, "odd", collections.Counter()); self.odd[t] += 1; self.odd[t] == 3 and log(f"error position on Kalshi differs from our books: {t} {P.get(t, 0)} vs {self.H[t]}")
        self.sure = True
    # money
    def book(self, t, side, oid, n, cost, what):
        add(FILLS, dict(at=stamp(), ticker=t, side=side, n=round(n, 2), cost=round(cost, 4), order=oid, what=what)); old = self.pnl; was = self.H.get(t); self.pnl, self.H = ledger()
        if side == "END": log(f"RESULT {what}: {100*(self.pnl-old):+.1f}c, held to the end"); return
        log(f"FILLED {n:g} {side} {what} at {100*cost/n:.1f}c with fees")
        if was and was[0] != side: log(f"PAIR LOCKED {what}: {100*(self.pnl-old):+.1f}c")
    def risk(self, but=None):
        """worst case if every waiting order filled on its dearer side only"""
        return sum(h[2] for h in self.H.values()) + sum(max([l["px"] * l["n"] for l in s.leg.values() if l] or [0]) for t, s in self.S.items() if t not in self.H and t != but)
    def new_ok(self): return self.sure and not os.path.exists(STOPFILE) and self.pnl > -LOSS_LIMIT
    # prices
    def find(self, pre, word, sp):
        G = self.feed.games(sp)
        if not G: return self.link.pop(sp, None)
        W = collections.defaultdict(list); E = {}; soccer = sp.startswith("soccer")
        for m in M.markets(pre + word): W[game(m["event_ticker"])].append(m)
        for k, ms in W.items():
            ms = [m for m in ms if m["yes_sub_title"].lower() not in ("tie", "draw")]
            if len(ms) != 2: continue
            try: day = dt.datetime.strptime(k[:7], "%y%b%d").date()
            except ValueError: continue
            f = o.find([x for x in G if (x["start"] - dt.timedelta(hours=5)).date() == day], {m["ticker"]: m["yes_sub_title"] for m in ms})
            if f: E[k] = ((f[0]["home_team"], f[0]["away_team"]), {m["yes_sub_title"]: f[1][m["ticker"]] for m in ms}, [] if soccer else ms[:1])      # one winner market is enough: its NO is the other team
        if E:
            for kind in ("SPREAD", "TOTAL"):
                for m in M.markets(pre + kind):
                    if game(m["event_ticker"]) in E: E[game(m["event_ticker"])][2].append(m)
        self.px.want(m["ticker"] for _, _, ms in E.values() for m in ms); self.link[sp] = E
    def sample(self, now):
        with self.lock:
            for t, (b, a) in list(self.px.q.items()):
                L = self.K[t]
                if 0 < b < a < 1: L.append((now, (b + a) / 2))
                while L and now - L[0][0] > CALM_NEW + 5: L.popleft()
    def calm(self, t, secs, now, mid):
        L = list(self.K[t]); V = [p for s, p in L if now - s <= secs]
        return bool(L) and now - L[0][0] >= secs - 1.5 and now - L[-1][0] < 5 and len(V) >= secs / 4 and max(V + [mid]) - min(V + [mid]) <= 0.0101
    def fair(self, info, now):
        """{side: (middle, lowest)} from the books for this market, or None"""
        sp, names, team, m = info; G = next((x for x in self.feed.games(sp, now) if (x["home_team"], x["away_team"]) == names), None)
        if not G: return None
        P, yes, no = g.value(G, team, m, "YES")
        if len(P) < BOOKS or max(yes, no) > len(P): return None
        v = S.median(P.values()); return {"YES": (v, min(P.values())), "NO": (1 - v, 1 - max(P.values()))}
    def want(self, t, info, now, old=None):
        """{side: price or None} for this market right now; None for both when it is not safe to wait there"""
        none = {"YES": None, "NO": None}; q = self.px.get(t); h = self.H.get(t); ok = bool(q) and 0 < q[0] < q[1] < 1
        if not ok: return dict(none, keep=bool(h))
        b, a = q; mid = (b + a) / 2; bid = {"YES": b, "NO": round(1 - a, 4)}; ask = {"YES": a, "NO": round(1 - b, 4)}; mf = self.x.sale_fee(t)
        V = self.fair(info, now) if info else None; good = V is not None and a - b <= 0.0301 and abs(V["YES"][0] - mid) <= AGREE
        if h:                                            # one side filled: only the other side, only under $1 for the pair
            s = OTHER[h[0]]; c = h[2] / h[1]; cap = 1 - c - LOCK; cap = down(cap - mf * cap * (1 - cap))
            p = min(cap, down(V[s][0] - 0.01)) if good and self.calm(t, CALM_S, now, mid) else min(cap, bid[s]); p = min(p, round(ask[s] - 0.01, 2))
            return dict(none, **{s: p if p >= 0.01 else None})
        if not good or not self.calm(t, CALM_S if old else CALM_NEW, now, mid): return none
        out = {}
        for s in ("YES", "NO"):
            p = min(bid[s], down(V[s][0] - EDGE - mf * bid[s] * (1 - bid[s]))); l = old and old.get(s)
            if l and l["px"] <= bid[s] + 1e-9 and l["px"] >= p - 0.0101 and V[s][0] - l["px"] - mf * p * (1 - p) >= EDGE - 0.005 and V[s][1] - l["px"] >= 0: p = l["px"]      # small moves: keep our place in line
            f = mf * p * (1 - p); out[s] = round(p, 2) if LO <= p <= HI and p >= bid[s] - 0.0201 and V[s][1] - p - f >= -1e-9 else None
        return out
    # orders
    def close(self, sl, side):
        """book whatever this order did; forget it once it is gone"""
        l = sl.leg[side]
        if not l or not l["oid"]: return
        on, n, d, f = self.x.info(l["oid"], side)
        with self.lock:
            if n - l["seen"][0] > 0.005: k, c = n - l["seen"][0], d + f - l["seen"][1]; l["seen"] = (n, d + f); sl.idle = time.time(); self.book(sl.t, side, l["oid"], k, c, sl.what)
            if not on and sl.leg[side] is l: sl.leg[side] = None
    def pull(self, sl, side):
        l = sl.leg[side]
        if not l or not l["oid"]: return
        self.x.cancel(l["oid"], sl.t, sl.xi); self.close(sl, side)
    def put(self, sl, side, px, n):
        """send the order; if things changed while it was on its way, the next step() takes it out again"""
        oid = None
        try: oid = self.x.rest(sl.t, side, px, n, sl.xi)
        finally:
            if oid: sl.leg[side].update(oid=oid, at=time.time()); self.placed += 1
            else: sl.leg[side] = None; sl.wait = time.time() + 5
    def safe(self, f, *a):
        try: f(*a)
        except Exception as ex: log(f"error {getattr(f, '__name__', f)} {type(ex).__name__} {str(ex)[:120]}")
    def step(self, now):
        """bring every waiting order in line with what we want right now: cancels first, then new orders"""
        J = []; N = []
        for t, sl in list(self.S.items()):
            if not hasattr(sl, "xi"): continue            # just restarted: held() fills this in first
            h = self.H.get(t); w = self.want(t, sl.info, now, sl.leg if any(sl.leg.values()) else None); ok = self.new_ok()
            if w.get("keep"): continue                   # holding one side and no live price: leave the under-$1 order alone
            if h: w[h[0]] = None
            elif not ok or game(t) in self.busy: w = {"YES": None, "NO": None}
            for s in ("YES", "NO"):
                l, p = sl.leg[s], w[s]
                if l and (not l["oid"] or l.get("dying", 0) > now - 1): continue      # on its way in or out
                n = h[1] if h else 1.0
                if l and (p is None or abs(l["px"] - p) > 0.004 or abs(l["n"] - l["seen"][0] - n) > 0.005): J.append((sl, s))
                elif not l and p is not None and now >= getattr(sl, "wait", 0) and not (h and s == h[0]): N.append((sl, s, p, n, bool(h)))
            if any(sl.leg.values()) or h: sl.idle = max(sl.idle, now)
            elif now - sl.idle > 20: self.S.pop(t); self.skip[game(t)] = now + 10
        for sl, s in J: sl.leg[s]["dying"] = now; self.pool.submit(self.safe, self.pull, sl, s)
        moved = {j[0].t for j in J}
        for sl, s, p, n, held in N:
            if sl.t in moved or (sl.t in self.H) != held or any(l and l.get("dying") for l in sl.leg.values()): continue      # something is moving: look again first
            sl.leg[s] = dict(oid=None, px=p, n=n, seen=(0.0, 0.0), at=now); self.pool.submit(self.safe, self.put, sl, s, p, n)
    def sync(self):
        """what happened to our orders"""
        ids, _, _ = self.x.resting(); now = time.time()
        for sl in list(self.S.values()):
            for s, l in list(sl.leg.items()):
                if l and l["oid"] and now - l["at"] > 1.5 and (l["oid"] not in ids or ids[l["oid"]] - l["seen"][0] > 0.005): self.safe(self.close, sl, s)
    def choose(self, now):
        """start waiting in new games"""
        if not self.new_ok(): return
        for pre, word, sp in LEAGUES:
            for k, (names, team, ms) in list(self.link.get(sp, {}).items()):
                if k in self.busy or self.skip.get(k, 0) > now or any(game(t) == k for t in list(self.S) + list(self.H)) or self.risk() + 0.60 > MAX_RISK: continue
                C = []
                for m in ms:
                    w = self.want(m["ticker"], (sp, names, team, m), now)
                    if w["YES"] is not None and w["NO"] is not None: C.append((math.log10(float(m.get("volume_fp") or 0) + 1) + (0.5 if not self.x.sale_fee(m["ticker"]) else 0), m))
                if C:
                    m = max(C, key=lambda c: c[0])[1]; sl = self.S[m["ticker"]] = Slot(m["ticker"]); sl.info = (sp, names, team, m); sl.idle = now; sl.xi = m.get("exchange_index") or 0
                    sl.what = m["yes_sub_title"] + (" wins" if "GAME-" in m["ticker"] else "") + f" ({names[1]} at {names[0]})"; w = self.want(sl.t, sl.info, now); log(f"waiting on both sides: {sl.what}, YES {100*w['YES']:.0f}c + NO {100*w['NO']:.0f}c")
    def held(self, now):
        """contracts we hold: reconnect them to their game after a restart, and book the result when it ends"""
        for t, h in list(self.H.items()):
            sl = self.S.get(t) or self.S.setdefault(t, Slot(t))
            if not hasattr(sl, "what"): sl.what = next((y["what"] for y in reversed(rows(FILLS)) if y["ticker"] == t), t); sl.xi = int(self.x.r._get("/markets/" + t, {})["market"].get("exchange_index") or 0)
            if not sl.info:
                for sp, E in list(self.link.items()):
                    if game(t) in E: n, tm, ms = E[game(t)]; m = next((m for m in ms if m["ticker"] == t), None); sl.info = m and (sp, n, tm, m)
            if now - sl.checked > 45:
                sl.checked = now; v = self.x.result(t)
                if v is not None: self.book(t, "END", "", h[1], v, sl.what); self.S.pop(t, None)
        for t in [t for t, s in self.S.items() if t not in self.H and not s.info]: self.S.pop(t)
    def stop(self):
        for oid, t, xi in self.x.resting()[1]: self.x.cancel(oid, t, xi)

def report():
    pnl, H = ledger(); R = rows(FILLS); print(f"WAITING-ORDER bot REAL MONEY: {sum(y['side'] != 'END' for y in R)} fills, locked or finished {100*pnl:+.1f}c, ${sum(h[2] for h in H.values()):.2f} in open bets")
    for y in R[-14:]: print(f"  {y['at'][5:19]} {y['side']:3} {float(y['n']):g} {y['what']}" + (f" for {100*float(y['cost']):.1f}c" if y["side"] != "END" else f" ended, YES paid {100*float(y['cost']):.0f}c"))
    for t, h in H.items(): print(f"  holding {h[1]:g} {h[0]} {t} for {100*h[2]:.1f}c")

if __name__ == "__main__":
    if o.REPORT: report(); sys.exit()
    if not o.LIVE: sys.exit("use --live or --report")
    b = Bot(Exchange(), g.Feed(), g.Prices()); b.start()
    def bye(*a): log("stopping: cancelling all our orders"); b.stop(); os._exit(0)
    signal.signal(signal.SIGTERM, bye); signal.signal(signal.SIGINT, bye)
    log(f"LIVE waiting-order bot: 1 contract a side, {100*EDGE:.1f}c under {BOOKS}+ books after fees, max ${MAX_RISK:.0f} open, no new orders at -${LOSS_LIMIT:.0f}, {len(LEAGUES)} leagues")
    b.feed.want([s for _, _, s in LEAGUES]); threading.Thread(target=b.px.run, daemon=True).start()
    def every(secs, f, *a):
        def loop():
            while True: t0 = time.time(); b.safe(f, *a); time.sleep(max(0.2, secs - (time.time() - t0)))
        threading.Thread(target=loop, daemon=True).start()
    for z in LEAGUES: every(15, b.find, *z)
    every(20, b.look_around); every(30, lambda: b.x.pockets({m.get("exchange_index") or 0 for E in list(b.link.values()) for _, _, ms in E.values() for m in ms}))
    T = collections.defaultdict(float); T["say"] = time.time() - 60
    def due(k, s, now): r = now - T[k] >= s; T[k] = now if r else T[k]; return r
    while True:
        now = time.time()
        if due("sample", 1, now): b.sample(now)
        b.safe(b.step, now)
        if due("sync", 1, now): b.safe(b.sync)
        if due("held", 5, now): b.safe(b.held, now)
        if due("choose", 1, now): b.safe(b.choose, now)
        if due("say", 120, now): log(f"{sum(len(E) for E in b.link.values())} live games, waiting in {sum(any(s.leg.values()) for s in b.S.values())}, {b.placed} orders placed | locked or finished {100*b.pnl:+.1f}c, ${sum(h[2] for h in b.H.values()):.2f} in open bets")
        time.sleep(0.1)
