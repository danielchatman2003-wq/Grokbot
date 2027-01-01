"""REAL MONEY market maker for Kalshi KXBTC15M: the "live-twin" rules of btc_mm.py with real orders. 1 contract.

Every order is post-only (never pays a fee), dies by itself after EXPIRE_S seconds, and a side gets a new order only when
the last one there is known to be finished, so the position can never pass 1. Getting out early is a reduce-only order.
Limits: 1 contract, session stop -$3.00 realized, cash floor $2.00, no new order in the last 90 s, flat by 60 s.
Any rejected order, unknown fill, error, someone else's order on the account, or a start that isn't flat: cancel
everything of ours, close what we hold, arm STOP_TRADING, end. Nothing restarts it.
usage: python3 btc_mm_live.py --live [--minutes N] [--new-session] | --report
"""
import asyncio, collections, concurrent.futures, csv, json, math, os, signal, statistics, sys, threading, time, uuid
import requests, websockets
import btc_maker as O
import btc_mm as M
from btc_maker import EPS, Version, log
from btc_value import Feed, fee_c, Exchange, STOP, SESSION_STOP, CASH_FLOOR
from brti_feeds import iso_ts
from kalshi_client import KalshiREST, REST_BASE, API_PREFIX, WS_URL, signed_headers

HERE = os.path.dirname(os.path.abspath(__file__)); CSV = os.path.join(HERE, "data", "btcmm_live.csv"); STATE = os.path.join(HERE, "data", "btcmm_live_state.json")
BENCH, BENCH_LATE, BENCH_OFF = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "benchmark_now.json"), 1.0, 60.0     # seconds, dollars
TAG, SIZE, EXPIRE_S, GAP_S, UNKNOWN_S = "bmm-", 1.0, 30, 0.25, 8.0
class Halt(Exception): pass

class Net:
    """The real exchange. Each worker thread keeps its own open connection."""
    def __init__(self): self.x = Exchange(); self.r = self.x.r; self.loc = threading.local()
    def send(self, method, path, body=None, params=None):
        if not hasattr(self.loc, "s"): self.loc.s = requests.Session()
        P = API_PREFIX + path; t = time.time()
        z = self.loc.s.request(method, REST_BASE + P, json=body, params=params, timeout=5, headers=signed_headers(self.r.key_id, self.r.key, method, P))
        try: d = z.json()
        except ValueError: d = {"raw": z.text[:200]}
        return z.status_code, d, time.time() - t
    def order(self, oid):
        st, d, _ = self.send("GET", f"/portfolio/orders/{oid}"); return d.get("order") if st < 300 else None

class Ord:
    def __init__(self, buy, px, n, now): self.buy, self.px, self.n, self.at, self.cid = buy, px, n, now, TAG + str(uuid.uuid4()); self.oid = None; self.ws = self.rest = self.used = 0.0; self.state, self.want_cancel, self.cancel_at = "sending", False, None
    def got(self): return max(self.ws, self.rest)

class Live(M.Pro):
    """One real trader: same rules as the paper twin, real orders instead of pretend ones."""
    def __init__(self, net, xi_cash=True):
        super().__init__("LIVE", None, *M.PRO["live-twin"]); self.net = net; self.S = {True: None, False: None}; self.t = None; self.xi = 2; self.pos = 0.0; self.exiting = False; self.dead = None
        self.pool = concurrent.futures.ThreadPoolExecutor(8); self.tasks = set(); self.trades_seen = set(); self.next_at = {True: 0.0, False: 0.0}; self.lat = []; self.cancels = []; self.n404 = 0; self.fills_ok = False; self.moved_at = 0.0; self.left = 0.0; self.retry_exit = 0.0; self.early = {}; self.efee = 0.0
        s = json.load(open(STATE)) if os.path.exists(STATE) else {}; self.pnl = s.get("pnl_c", 0.0); self.n, self.won, self.fees = s.get("n", 0), s.get("won", 0), s.get("fees", 0.0)
    def save(self):
        with open(STATE + ".tmp", "w") as f: json.dump({"pnl_c": self.pnl, "n": self.n, "won": self.won, "fees": self.fees, "pos": self.pos, "ticker": self.t}, f)
        os.replace(STATE + ".tmp", STATE)
    def halt(self, why):
        if not self.dead: self.dead = why; log(f"LIVE problem: {why}")
    def go(self, coro):
        t = asyncio.get_running_loop().create_task(coro); self.tasks.add(t)
        def end(t):
            self.tasks.discard(t)
            if not t.cancelled() and t.exception(): self.halt(f"{type(t.exception()).__name__}: {str(t.exception())[:160]}")
        t.add_done_callback(end)
    def call(self, f, *a): return asyncio.get_running_loop().run_in_executor(self.pool, f, *a)
    # ---- fills: the only way the position changes
    def apply(self, o):
        n = round(o.got() - o.used, 4)
        if n < 0.005: return
        o.used = round(o.used + n, 4); self.change(n if o.buy else -n, o.px, 0.0, "waiting order")
    def change(self, d, px, fee, how):
        now = time.time(); self.moved_at = now; log(f"LIVE FILL: {'bought' if d > 0 else 'sold'} {abs(d):g} Yes at {px:.1f}c ({how}), fee {fee:.2f}c, {self.left:.0f}s left")
        if abs(self.pos) < 0.005 or self.pos * d > 0:                                   # opening (or the rest of a partial fill)
            if abs(self.pos) < 0.005: self.at, self.cost, self.part, self.first = now, px, 0.0, 0.0
            else: self.cost = (self.cost * abs(self.pos) + px * abs(d)) / (abs(self.pos) + abs(d))
            if abs(self.pos) < 0.005: self.efee = 0.0
            self.pos = round(self.pos + d, 4); self.first = max(self.first, abs(self.pos)); self.efee += fee; self.part -= fee; self.pnl -= fee; self.fees += fee      # bought by taking: that fee counts too
        else:
            k = min(abs(d), abs(self.pos)); s = 1 if self.pos > 0 else -1; g = k * s * (px - self.cost) - fee; self.part += g; self.pnl += g; self.fees += fee; self.pos = round(self.pos - s * k, 4)
            if abs(self.pos) < 0.005:
                self.pos = 0.0; self.n += 1; self.won += self.part > EPS; log(f"LIVE DONE: {'Yes' if s > 0 else 'No'} {self.cost:.1f}c -> {px:.1f}c ({how}) {self.part:+.2f}c | session {self.pnl:+.2f}c over {self.n}, {self.won} won"); self.row(s, px, how, fee, now)
            if abs(d) - k >= 0.005: self.at, self.cost, self.part, self.first = now, px, 0.0, 0.0; self.pos = round((1 if d > 0 else -1) * (abs(d) - k), 4)
        if abs(self.pos) > SIZE + 0.005: self.halt(f"position {self.pos} is over the 1 contract limit")
        self.save()
        if self.pnl <= 100 * SESSION_STOP: self.halt(f"session stop: realized {self.pnl:+.1f}c")
    def row(self, s, px, how, fee, now):
        new = not os.path.exists(CSV)
        with open(CSV, "a", newline="") as f:
            w = csv.writer(f)
            if new: w.writerow(["time", "ticker", "version", "side", "entry_c", "exit_c", "how", "held_s", "left_s", "fee_c", "pnl_c"])
            w.writerow([time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)), self.t, "live", "yes" if s > 0 else "no", round(self.cost, 2), round(px, 2), how, round(now - self.at, 1), round(self.left), round(fee + self.efee, 3), round(self.part, 3)])
    def on_fill(self, m):
        cid, k = m.get("client_order_id") or "", m["trade_id"]
        if k in self.trades_seen: return
        self.trades_seen.add(k); o = next((o for o in self.S.values() if o and (o.cid == cid or (o.oid and o.oid == m["order_id"]))), None)
        if o: o.ws = round(o.ws + float(m["count_fp"]), 4); self.apply(o); self.finish(o)
        elif not cid.startswith(TAG) and m["order_id"] not in self.early: self.early[m["order_id"]] = (time.time(), m.get("market_ticker"))       # ours not answered yet, or a stranger's: guard() decides
    def finish(self, o):
        if o.got() >= o.n - 0.005 or o.state == "done":
            o.state = "done"
            if self.S[o.buy] is o: self.S[o.buy] = None
    # ---- orders
    async def place(self, o, t):
        b = {"ticker": t, "client_order_id": o.cid, "side": "bid" if o.buy else "ask", "count": f"{o.n:.2f}", "price": f"{o.px / 100:.4f}", "time_in_force": "good_till_canceled", "expiration_time": int(time.time()) + EXPIRE_S + 5,
             "post_only": True, "self_trade_prevention_type": "taker_at_cross", "cancel_order_on_pause": True, "exchange_index": self.xi}
        try: st, d, dt = await self.call(self.net.send, "POST", "/portfolio/events/orders", b)
        except Exception as e: raise Halt(f"no answer to an order ({type(e).__name__})")
        self.lat.append(dt); txt = json.dumps(d).lower()
        if st == 400 and "post only cross" in txt: o.state = "done"; self.finish(o); return            # the price moved first: normal
        if st == 429: o.state = "done"; self.next_at[o.buy] = time.time() + 1.5; self.finish(o); return
        if st >= 300: raise Halt(f"order rejected: {st} {txt[:160]}")
        o.oid = d["order_id"]; self.early.pop(o.oid, None); o.rest = max(o.rest, float(d.get("fill_count") or 0)); self.apply(o); self.finish(o)
        if o.state != "done":
            o.state = "resting"
            if o.want_cancel: self.go(self.kill(o, t))
    def drop(self, buy):
        o = self.S[buy]
        if o and not o.want_cancel:
            o.want_cancel = True; o.cancel_at = time.time()
            if o.state == "resting": self.go(self.kill(o, self.t))
    async def kill(self, o, t):
        """cancel until the exchange says what became of the order"""
        t0 = time.time()
        while o.state != "done":
            if time.time() - t0 > UNKNOWN_S: raise Halt(f"unknown fill state: order {o.oid} would not cancel")
            try: st, d, dt = await self.call(self.net.send, "DELETE", f"/portfolio/events/orders/{o.oid}", None, {"market_ticker": t, "exchange_index": self.xi})
            except requests.RequestException: st, d = 0, {}
            if st == 200: o.rest = max(o.rest, round(o.n - float(d["reduced_by"]), 4)); self.cancels.append(time.time() - t0); o.state = "done"
            elif st == 404:
                self.n404 += 1
                try: z = await self.call(self.net.order, o.oid)
                except requests.RequestException: z = None
                if z and z["status"] != "resting": o.rest = max(o.rest, float(z["fill_count_fp"] or 0)); self.cancels.append(time.time() - t0); o.state = "done"
            if o.state != "done": await asyncio.sleep(0.05 if st == 404 else 0.2)
        self.apply(o); self.finish(o)
    async def take(self, why, t):
        """get out at the market, after both waiting orders are known to be finished"""
        try:
            self.drop(True); self.drop(False); t0 = time.time()
            while any(self.S.values()):
                if time.time() - t0 > UNKNOWN_S + 2: raise Halt("waiting orders never finished before an exit")
                await asyncio.sleep(0.01)
            if abs(self.pos) < 0.005: return
            s = self.pos; bb, ba = self.best; px = max((bb or 1) - 5, 1) if s > 0 else min((ba or 99) + 5, 99); cid = TAG + str(uuid.uuid4())
            b = {"ticker": t, "client_order_id": cid, "side": "ask" if s > 0 else "bid", "count": f"{abs(s):.2f}", "price": f"{math.floor(px) / 100 if s > 0 else math.ceil(px) / 100:.4f}", "time_in_force": "immediate_or_cancel", "reduce_only": True,
                 "self_trade_prevention_type": "taker_at_cross", "exchange_index": self.xi}
            try: st, d, dt = await self.call(self.net.send, "POST", "/portfolio/events/orders", b)
            except Exception as e: raise Halt(f"no answer to an exit ({type(e).__name__})")
            if st == 429: self.retry_exit = time.time() + 0.5; return
            if st >= 300: raise Halt(f"exit rejected: {st} {json.dumps(d)[:160]}")
            self.early.pop(d["order_id"], None); k = float(d.get("fill_count") or 0)
            if k >= 0.005: self.change(k if s < 0 else -k, 100 * float(d["average_fill_price"]), 100 * k * float(d.get("average_fee_paid") or 0), why)
            self.retry_exit = time.time() + 0.3
        finally: self.exiting = False
    # ---- each look
    def think(self, now, mid, sig, speed, book, quiet, left):
        bb, ba = self.best = book.best(); self.left = left
        if self.dead: self.drop(True); self.drop(False); return
        if self.exiting: return
        quiet = quiet or not self.fills_ok
        if self.pos and bb is not None and ba is not None and now >= self.retry_exit:
            d = 1 if self.pos > 0 else -1; px = bb if d > 0 else ba; why = self.bail(now, px, d * (mid - px) + fee_c(px), sig, quiet, left)
            if why: self.exiting = True; self.go(self.take({"late": "end of window"}.get(why, why), self.t)); return
        for buy in (True, False):
            want = self.want(buy, now, mid, sig, speed, bb, ba, quiet, left); o = self.S[buy]
            if want is not None: want = math.floor(want + EPS) if buy else math.ceil(want - EPS)        # whole cents, even if the cost is an average
            if o is None:
                if want is not None and now >= self.next_at[buy]:
                    n = round(abs(self.pos), 2) if self.pos else SIZE; self.S[buy] = o = Ord(buy, float(want), n, now); self.next_at[buy] = now + GAP_S; self.go(self.place(o, self.t))
            elif not o.want_cancel and (want is None or (o.px > want + EPS if buy else o.px < want - EPS) or abs(o.px - want) > 1 + EPS or now - o.at > EXPIRE_S - 5 or (self.pos and abs(o.n - abs(self.pos)) > 0.005 and (self.pos < 0) == buy)): self.drop(buy)

class LiveMM(M.MM):
    def __init__(self, rest, feed, weights, live): super().__init__(rest, feed, weights); self.V = []; self.L = live; self.traded = set(); self.t0 = time.time(); self.bad = 0; self.cash0 = None; self.flat_since = time.time(); self.bench = self.gap = self.bench_on = None; self.bench_look = self.bench_t = self.gap_at = 0.0
    def think(self, now):
        super().think(now); L = self.L; r = self.now_look; late = self.late
        if r is None: L.drop(True); L.drop(False); return
        L.dirn = self.dirs.get(L.trend, 0); L.think(now, r["mid"], r["sig"], self.spd, self.book, bool(late), self.close - now)
    def btc(self, now):
        """our own benchmark (btc_benchmark.py, seven exchanges), lined up with the real index; the real index itself if ours is missing, old or far off"""
        if now - self.bench_look >= 0.1:
            self.bench_look = now
            try: d = json.load(open(BENCH)); t, v, n = float(d["t"]), float(d["v"]), int(d["n"])
            except (OSError, ValueError, KeyError, TypeError): t = 0.0
            self.bench = None
            if now - t <= BENCH_LATE and n >= 4 and self.feed.live:
                g = v - self.feed.live
                if self.gap is None or now - self.gap_at > 30: self.gap = g
                elif t > self.bench_t: self.gap += (1 - math.exp(-(t - self.bench_t) / 60)) * (g - self.gap)
                self.gap_at = now; self.bench_t = t
                if abs(g - self.gap) <= BENCH_OFF: self.bench = v - self.gap
            on = self.bench is not None
            if on != self.bench_on: self.bench_on = on; log("LIVE BTC price: " + (f"our benchmark ({n} exchanges, lined up by ${-self.gap:+.2f})" if on else "the real index, ours is not usable right now"))
        return self.feed.live if self.bench is None else self.bench
    def score(self):
        L = self.L; m = lambda a: f"{1000 * statistics.median(a):.0f} ms" if a else "--"
        return f"LIVE: {L.pnl:+.1f}c, {L.n} round trips, {L.won} won, fees {L.fees:.1f}c, holding {L.pos:+g} | order {m(L.lat)}, cancel {m(L.cancels)} (slowest {1000 * max(L.cancels, default=0):.0f} ms, {L.n404} told 'not found yet')"
    async def window(self, m):
        L = self.L; L.t, L.xi = m["ticker"], int(m.get("exchange_index") or 0); self.traded.add(m["ticker"]); await L.call(L.net.x.fund, L.xi, 1.6)
        await super().window(m); L.drop(True); L.drop(False)
        if abs(L.pos) >= 0.005: yes = await self.result(m); L.change(-L.pos, 100.0 if yes else 0.0, 0.0, "settled")
        cash = await L.call(L.net.x.cash); log(f"LIVE cash ${cash:.2f} ({100 * (cash - self.cash0):+.1f}c since the start)")
    # ---- safety
    async def fills(self):
        while True:
            try:
                async with websockets.connect(WS_URL, additional_headers=self.r.ws_headers(), ping_interval=10, ping_timeout=10) as ws:
                    await ws.send(json.dumps({"id": 9, "cmd": "subscribe", "params": {"channels": ["fill"]}}))
                    async for raw in ws:
                        d = json.loads(raw)
                        if d.get("type") == "subscribed": self.L.fills_ok = True
                        elif d.get("type") == "fill": self.L.on_fill(d["msg"])
                        elif d.get("type") == "error": raise Halt(f"fills feed error {str(d)[:120]}")
            except (OSError, websockets.WebSocketException, asyncio.TimeoutError) as e: log(f"fills feed dropped ({type(e).__name__}), no orders until it is back")
            self.L.fills_ok = False; await asyncio.sleep(1)
    async def watchdog(self):
        L = self.L
        while True:
            await asyncio.sleep(0.05); now = time.time()
            if now - self.last_think > 0.5: L.drop(True); L.drop(False)
            if L.dead: raise Halt(L.dead)
            if os.path.exists(STOP): raise Halt("STOP_TRADING was switched on")
            s = next((t for _, (a, t) in L.early.items() if now - a > 6), None)
            if s: raise Halt(f"something else traded on this account: {s}")
    async def guard(self):
        L = self.L; x = L.net.x
        while True:
            await asyncio.sleep(10); a = L.moved_at; P, R, N = await asyncio.gather(L.call(x.positions), L.call(x.resting), L.call(x.get, "/portfolio/orders", {"limit": 200}))
            F = [o for o in N["orders"] if iso_ts(o["created_time"]) > self.t0 and not (o.get("client_order_id") or "").startswith(TAG)]
            F += [o for o in R if not (o.get("client_order_id") or "").startswith(TAG)]
            if F: raise Halt(f"something else placed an order on this account: {F[0]['ticker']}")
            odd = [t for t in P if t not in self.traded]
            if odd: raise Halt(f"a position that isn't this bot's: {odd}")
            self.bad = self.bad + 1 if L.moved_at == a and time.time() - a > 5 and abs(P.get(L.t, 0.0) - L.pos) > 0.005 else 0
            if self.bad >= 3: raise Halt(f"Kalshi says we hold {P.get(L.t, 0.0)}, the bot says {L.pos}")
            c = await L.call(x.cash)
            if c < CASH_FLOOR: raise Halt(f"cash ${c:.2f} is below ${CASH_FLOOR:.2f}")
            if L.pos == 0 and not any(L.S.values()) and 100 * (c - self.cash0) + self.base <= 100 * SESSION_STOP: raise Halt(f"session stop: cash is down {100 * (self.cash0 - c):.1f}c")
    def clean(self):
        """cancel everything of ours and close what we hold; plain calls so it works however we got here"""
        x = self.L.net.x; held = None
        for i in range(20):
            R = [o for o in x.resting() if (o.get("client_order_id") or "").startswith(TAG)]
            for o in R: x.cancel(o["order_id"], o["ticker"], self.L.xi)
            if not R and i >= 2: break
            time.sleep(0.5)
        for i in range(6):
            held = {t: p for t, p in x.positions().items() if t in self.traded and t == self.L.t}
            if not held or time.time() > self.close_at(): break
            for t, p in held.items():
                st, d = x.place({"ticker": t, "client_order_id": TAG + str(uuid.uuid4()), "side": "ask" if p > 0 else "bid", "count": f"{abs(p):.2f}", "price": "0.0100" if p > 0 else "0.9900", "time_in_force": "immediate_or_cancel", "reduce_only": True,
                                 "self_trade_prevention_type": "taker_at_cross", "exchange_index": self.L.xi}); log(f"LIVE closing {p:+g} in {t}: {st} filled {d.get('fill_count')} at {d.get('average_fill_price')}")
            time.sleep(1.5)
        left = [o for o in x.resting() if (o.get("client_order_id") or "").startswith(TAG)]; c = x.cash()
        log(f"LIVE ended with {len(left)} of our orders open, holding {held or 'nothing'}, cash ${c:.2f} ({100 * (c - self.cash0):+.1f}c since the start) | {self.score()}")
    def close_at(self): return getattr(self, "close", 0)
    async def go_live(self, minutes):
        L = self.L; x = L.net.x; P, R = x.positions(), x.resting()
        if P or R: raise Halt(f"not flat at the start: {P}, {len(R)} open orders")
        self.cash0 = x.cash(); self.base = L.pnl
        if self.cash0 < CASH_FLOOR or L.pnl <= 100 * SESSION_STOP: raise Halt(f"cash ${self.cash0:.2f}, session {L.pnl:+.1f}c: a limit is already reached")
        log(f"LIVE REAL MONEY market maker starting: 1 contract, session stop ${SESSION_STOP:.2f}, cash ${self.cash0:.2f}, session so far {L.pnl:+.1f}c")
        loop = asyncio.get_running_loop(); stop = loop.create_future()
        for s in (signal.SIGTERM, signal.SIGINT): loop.add_signal_handler(s, lambda: stop.done() or stop.set_result("told to stop"))
        loop.call_later(60 * minutes, lambda: stop.done() or stop.set_result("time limit"))
        T = [asyncio.create_task(c) for c in (self.fills(), self.watchdog(), self.guard(), self.run())]
        D, _ = await asyncio.wait(T + [stop], return_when=asyncio.FIRST_COMPLETED); why = None
        for t in D:
            if t is stop: why = t.result()
            else: t.result()
        L.dead = why; L.drop(True); L.drop(False); await asyncio.sleep(1.5); [t.cancel() for t in T]; return why

def main():
    O.THINK_S = 0.01; O.SECONDS = "btcmm_live_seconds.log"; mins = float(sys.argv[sys.argv.index("--minutes") + 1]) if "--minutes" in sys.argv else 110
    if os.path.exists(STOP): sys.exit("STOP_TRADING is on: not starting. " + open(STOP).read().strip()[-200:])
    if "--new-session" in sys.argv and os.path.exists(STATE): os.replace(STATE, STATE + ".old")
    net = Net(); mm = LiveMM(net.r, Feed(), json.load(open(M.WEIGHTS)), Live(net)); why = None
    try: why = asyncio.run(mm.go_live(mins)); log(f"LIVE stopping: {why}")
    except BaseException as e:
        why = f"{type(e).__name__}: {str(e)[:200]}"
        with open(STOP, "a") as f: f.write(f"armed {time.strftime('%FT%TZ', time.gmtime())}: {why}\n")
        log(f"LIVE HALT, STOP_TRADING armed: {why}")
    finally:
        if mm.cash0 is not None: mm.clean()
    log(f"MAKER STOPPED (live): {why}"); os._exit(0)

if __name__ == "__main__":
    if "--report" in sys.argv:
        R = list(csv.DictReader(open(CSV))) if os.path.exists(CSV) else []; print(f"LIVE: {len(R)} round trips, {sum(float(r['pnl_c']) > 0 for r in R)} won, total {sum(float(r['pnl_c']) for r in R):+.2f}c, fees {sum(float(r['fee_c']) for r in R):.2f}c")
        for r in R[-15:]: print("  ", r["time"][11:19], r["side"], r["entry_c"], "->", r["exit_c"], r["how"], r["held_s"] + "s", r["pnl_c"])
    elif "--live" in sys.argv: main()
    else: sys.exit("choose --live or --report")
