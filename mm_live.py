"""REAL MONEY: the market maker of mm_paper.py (same steps, same math, same pair limit) sending real orders to Kalshi.

Every quote is post-only. A side gets a new order only when Kalshi has said exactly what became of the last one, so the holding can't pass CAP.
Limits: CAP contracts, no new window once the run is down LOSS_LIMIT, no window without MIN_CASH.
On any rejected order, unknown fill, error, or someone else's trade in this market: cancel ours, close what we hold (left alone if it is mixed
with someone else's), arm STOP_TRADING, end. Nothing restarts it.

  python3 mm_live.py --live [--windows N]     |     python3 mm_live.py --report
"""
import asyncio, concurrent.futures, csv, json, math, os, signal, sys, threading, time, uuid
import requests
import mm_paper as P
from mm_feed import Feed, log
from mm_coinbase import Coinbase
from kalshi_client import REST_BASE, API_PREFIX, signed_headers

CAP, LOSS_LIMIT, MIN_CASH, CASH = 10, 300.0, 10.0, 11.0      # contracts, cents, dollars needed, dollars brought into this market's pocket
TAG, EXPIRE_S, GAP_S, UNKNOWN_S, WRITES = "mm-", 60, 0.3, 8.0, 10.0      # WRITES: orders and cancels a second Kalshi allows this account
HERE = os.path.dirname(os.path.abspath(__file__)); STOP = os.path.join(HERE, "STOP_TRADING"); FILLS, WINS, SECS = (os.path.join(HERE, "data", "mm_live_" + x) for x in ("fills.csv", "windows.csv", "seconds.log"))
class Halt(Exception): pass

class Net:
    """signed calls to Kalshi; each worker thread keeps its own open connection"""
    def __init__(self, rest): self.r = rest; self.loc = threading.local()
    def send(self, method, path, body=None, params=None):
        if not hasattr(self.loc, "s"): self.loc.s = requests.Session()
        p = API_PREFIX + path; z = self.loc.s.request(method, REST_BASE + p, json=body, params=params, timeout=5, headers=signed_headers(self.r.key_id, self.r.key, method, p))
        try: return z.status_code, z.json()
        except ValueError: return z.status_code, {"raw": z.text[:200]}
    def get(self, path, q=None):
        for i in range(4):
            try:
                st, d = self.send("GET", path, None, q or {})
                if st < 300: return d
            except requests.RequestException: st = 0
            time.sleep(0.4 * (i + 1))
        raise Halt(f"Kalshi did not answer {path} ({st})")
    def holding(self): return {p["ticker"]: float(p["position_fp"]) for p in self.get("/portfolio/positions", {"count_filter": "position"})["market_positions"] if abs(float(p["position_fp"])) > 0.005}
    def resting(self): return self.get("/portfolio/orders", {"status": "resting", "limit": 200})["orders"]
    def pockets(self): return {b["exchange_index"]: float(b["balance"]) for b in self.get("/portfolio/balance")["balance_breakdown"]}
    def fund(self, xi):
        """Kalshi keeps cash in a pocket per exchange: bring what is missing into the pocket this market uses"""
        bal = self.pockets(); miss = CASH - bal.get(xi, 0.0)
        for src, amt in sorted(bal.items(), key=lambda x: -x[1]):
            amt = min(amt, miss + 0.01)
            if src == xi or miss <= 0.01 or amt < 0.05: continue
            miss -= amt; st, d = self.send("POST", "/portfolio/intra_exchange_instance_transfer", {"client_transfer_id": str(uuid.uuid4()), "source": "event_contract", "destination": "event_contract", "amount": int(amt * 10000), "source_exchange_shard": src, "destination_exchange_shard": xi})
            if st >= 300: raise Halt(f"moving cash was rejected ({st} {str(d)[:120]})")
            time.sleep(0.3)
        time.sleep(1); return self.pockets().get(xi, 0.0)

class Order:
    def __init__(self, yes, px, n, now): self.yes, self.px, self.n, self.born = yes, px, n, now; self.cid = TAG + uuid.uuid4().hex; self.oid = None; self.ws = self.rest = self.used = 0.0; self.state = "sending"; self.leaving = False
    @property
    def at(self): return float(self.px if self.yes else 100 - self.px)
    def got(self): return max(self.ws, self.rest)

class Live(P.Maker):
    def __init__(self, feed, cb, net):
        super().__init__(feed, cb, CAP); self.net = net; self.pool = concurrent.futures.ThreadPoolExecutor(8); self.tasks = set(); self.dead = None; self.foreign = False; self.open = None; self.xi = 2; self.total = 0.0; self.next_at = {True: 0.0, False: 0.0}; self.tokens, self.token_at = WRITES, time.time(); self.seen = set(); self.strange = {}; self.ms = []; self.changed = 0.0
    def halt(self, why):
        if not self.dead: self.dead = why; log(f"LIVE problem: {why}")
    def go(self, coro):
        t = asyncio.get_running_loop().create_task(coro); self.tasks.add(t)
        def end(t):
            self.tasks.discard(t)
            if not t.cancelled() and t.exception(): self.halt(f"{type(t.exception()).__name__}: {str(t.exception())[:180]}")
        t.add_done_callback(end)
    def call(self, f, *a): return asyncio.get_running_loop().run_in_executor(self.pool, f, *a)
    def have(self, n):
        now = time.time(); self.tokens = min(WRITES, self.tokens + WRITES * (now - self.token_at)); self.token_at = now; return self.tokens >= n
    # ---- the paper exchange is switched off
    def advance(self, now): pass
    def on_trade(self, *a): pass
    def on_book(self, now): pass
    # ---- fills: the only thing that moves the holding
    def book_fill(self, yes, px, n, how):
        d = n if yes else -n; h = self.pos; new = round(h + d, 2); self.changed = time.time()
        if new == 0: self.paid = 0.0
        elif h * d >= 0: self.paid = (abs(h) * self.paid + n * px) / (abs(h) + n)
        elif h * new < 0: self.paid = float(px)
        self.pos = new; self.cash += -n * px if yes else n * (100 - px); self.top = max(self.top, abs(new)); self.fills.append((self.changed, yes, px, n)); b, a = self.f.book.best()
        P.save(FILLS, dict(time=time.strftime("%FT%TZ", time.gmtime()), market=self.f.ticker, side="yes" if yes else "no", price=round(px, 2), n=n, how=how, fair=self.q.fair_yes if self.q else "", kalshi_mid=(b[0] + a[0]) / 2 if a and b else "", left=round(self.f.left), pos=new)); log(f"LIVE FILL: bought {n:g} {'Yes' if yes else 'No'} at {px:g}c ({how}), holding {new:+g} Yes")
        if abs(new) > CAP + 0.005: self.halt(f"holding {new:+g}, over the cap of {CAP}")
    def settle_order(self, o):
        n = round(o.got() - o.used, 2)
        if n >= 0.005: o.used = round(o.used + n, 2); self.book_fill(o.yes, o.px, n, "waiting order")
        if o.got() >= o.n - 0.005 or o.state == "done":
            o.state = "done"
            if self.O[o.yes] is o: self.O[o.yes] = None
        if n >= 0.005 and not self.dead: self.think(time.time())
    def on_fill(self, m):
        if m["trade_id"] in self.seen or m["market_ticker"] != self.f.ticker: return
        self.seen.add(m["trade_id"]); cid = m.get("client_order_id") or ""; o = next((o for o in self.O.values() if o and (o.cid == cid or o.oid == m["order_id"])), None)
        if o: o.ws = round(o.ws + float(m["count_fp"]), 2); self.fee += 100 * float(m.get("fee_cost") or 0); self.settle_order(o)
        elif not cid.startswith(TAG): self.strange[m["order_id"]] = time.time()          # maybe ours and not matched yet: guard() decides in a second
    # ---- orders
    def want(self, y, px, n, now):
        o = self.O[y]; room = round(CAP - (self.pos if y else -self.pos), 2)            # exact: Kalshi can fill part of a contract
        if self.dead or not self.open or self.open != self.f.ticker: px = None      # open: the one market we may quote, set by begin()
        if o and not o.leaving:
            stale = px is not None and (o.px != px or o.n - o.got() > room + 0.005 or now - o.born > EXPIRE_S - 10)
            if px is None or stale and (o.px > px or self.have(4)): o.leaving = True; self.tokens -= 1; (self.go(self.kill(o)) if o.state == "resting" else None)      # one still on its way is canceled as soon as Kalshi has answered
        n = math.floor(min(n, room) + 1e-9)
        if o is None and px is not None and n >= 1 and now >= self.next_at[y] and self.have(4):
            o = Order(y, px, n, now)
            if self.crosses(o): self.held += 1; return
            self.O[y] = o; self.next_at[y] = now + GAP_S; self.tokens -= 1; self.go(self.place(o, self.f.ticker))
    async def place(self, o, t):
        b = {"ticker": t, "client_order_id": o.cid, "side": "bid" if o.yes else "ask", "count": f"{o.n:.2f}", "price": f"{o.at / 100:.4f}", "time_in_force": "good_till_canceled", "expiration_time": int(time.time()) + EXPIRE_S, "post_only": True, "self_trade_prevention_type": "taker_at_cross", "cancel_order_on_pause": True, "exchange_index": self.xi}
        t0 = time.time()
        try: st, d = await self.call(self.net.send, "POST", "/portfolio/events/orders", b)
        except Exception as e: raise Halt(f"no answer to an order ({type(e).__name__})")
        self.ms.append(1000 * (time.time() - t0)); txt = json.dumps(d).lower()
        if st == 400 and "post only cross" in txt: self.held += 1; o.state = "done"; self.settle_order(o); return        # the price moved first: normal
        if st == 429: self.tokens = 0; self.next_at[o.yes] = time.time() + 1; o.state = "done"; self.settle_order(o); return
        if st >= 300: raise Halt(f"order rejected: {st} {txt[:160]}")
        o.oid = d["order_id"]; o.rest = max(o.rest, float(d.get("fill_count") or 0)); o.state = "resting"; self.settle_order(o)
        if o.state != "done" and o.leaving: await self.kill(o, t)
    async def kill(self, o, t=None):
        """cancel until Kalshi says what became of the order"""
        t = t or self.f.ticker; t0 = time.time()
        while o.state != "done":
            if time.time() - t0 > UNKNOWN_S: raise Halt(f"unknown fill state: order {o.oid} would not cancel")
            try: st, d = await self.call(self.net.send, "DELETE", f"/portfolio/events/orders/{o.oid}", None, {"market_ticker": t, "exchange_index": self.xi})
            except requests.RequestException: st, d = 0, {}
            if st == 200: o.rest = max(o.rest, round(o.n - float(d["reduced_by"]), 2)); o.state = "done"
            elif st == 404:
                try: s2, z = await self.call(self.net.send, "GET", f"/portfolio/orders/{o.oid}")
                except requests.RequestException: s2, z = 0, {}
                z = z.get("order") if s2 == 200 else None
                if z and z["status"] != "resting": o.rest = max(o.rest, float(z["fill_count_fp"] or 0)); o.state = "done"
            if o.state != "done": await asyncio.sleep(0.05 if st == 404 else 0.2)
        self.settle_order(o)
    async def pull(self):
        """both sides canceled and accounted for"""
        t0 = time.time()
        while any(self.O.values()):
            for o in list(self.O.values()):
                if o and not o.leaving: o.leaving = True; (self.go(self.kill(o)) if o.state == "resting" else None)
            if time.time() - t0 > UNKNOWN_S + 3: return False
            await asyncio.sleep(0.02)
        return True
    async def sell_out(self, why, until):
        """close what we hold at the market (reduce-only), again until it is gone"""
        while abs(self.pos) >= 0.005 and time.time() < until:
            b, a = self.f.book.best(); s = self.pos; px = max((b[0] if b else 1) - 5, 1) if s > 0 else min((a[0] if a else 99) + 5, 99)
            body = {"ticker": self.f.ticker, "client_order_id": TAG + uuid.uuid4().hex, "side": "ask" if s > 0 else "bid", "count": f"{abs(s):.2f}", "price": f"{(math.floor(px) if s > 0 else math.ceil(px)) / 100:.4f}", "time_in_force": "immediate_or_cancel", "reduce_only": True, "self_trade_prevention_type": "taker_at_cross", "exchange_index": self.xi}
            try: st, d = await self.call(self.net.send, "POST", "/portfolio/events/orders", body)
            except Exception as e: raise Halt(f"no answer to a closing order ({type(e).__name__})")
            if st == 429: await asyncio.sleep(0.5); continue
            if st >= 300: raise Halt(f"closing order rejected: {st} {json.dumps(d)[:160]}")
            k = float(d.get("fill_count") or 0)
            if k >= 0.005: p = 100 * float(d["average_fill_price"]); self.fee += 100 * k * float(d.get("average_fee_paid") or 0); self.sold += k; self.book_fill(s < 0, p if s < 0 else 100 - p, k, why)
            await asyncio.sleep(0.3)
    def cutoff(self, now):
        f = self.f
        if self.flat or self.dead or not f.m or self.open != f.ticker or not 0 < f.left <= P.CUTOFF or not f.good() or any(self.O.values()): return
        self.flat = "done"; b, a = f.book.best(); mid = (b[0] + a[0]) / 2
        if abs(self.pos) < 0.005: log("LIVE cutoff: holding nothing"); return
        if P.FLIP[0] <= mid <= P.FLIP[1]: self.go(self.sell_out("sold at the cutoff", now + 50))
        else: log(f"LIVE cutoff: keeping {self.pos:+g} Yes to settle, Kalshi {mid:g}c")
    def guard(self, now):
        """is anyone else trading this market, and were we told to stop"""
        if os.path.exists(STOP): self.halt("STOP_TRADING was switched on")
        for oid, t in list(self.strange.items()):
            if now - t > 1: self.foreign = True; self.halt("something else traded in this market on this account")
    async def audit(self):
        """every 4 seconds: does Kalshi's own record agree with our count. Three wrong looks in a row with no fill in between end the run"""
        wrong = 0
        while True:
            await asyncio.sleep(1 if wrong else 4); t = self.open
            if not t or self.dead: wrong = 0; continue
            mine, c = self.pos, self.changed; h = (await self.call(self.net.holding)).get(t, 0.0)
            if self.open != t or self.changed != c: wrong = 0; continue
            wrong = wrong + 1 if abs(h - mine) > 0.005 else 0
            if wrong >= 3: self.halt(f"Kalshi says we hold {h:+g}, we count {mine:+g}")
    def new_window(self): super().new_window(); self.open = None; self.strange = {}

async def run(windows, net=None, feed=None, cb=None, fresh=False):
    """fresh: sit out the window in progress, so volatility has real prices behind it before the first order"""
    f = feed or Feed(); cb = cb or Coinbase(log); net = net or Net(f.rest); L = Live(f, cb, net); loop = asyncio.get_running_loop(); stop = loop.create_future(); plain = f.on
    for s in (signal.SIGTERM, signal.SIGINT): loop.add_signal_handler(s, lambda: stop.done() or stop.set_result(1))
    h, o = await L.call(net.holding), await L.call(net.resting)
    if h or o: raise Halt(f"the account is not empty: holding {h}, {len(o)} open orders")
    def on(d, now=None):
        plain(d, now)
        if d.get("type") == "fill": L.on_fill(d["msg"])
    def brti(p): cb.brti(p, time.time()); L.on_price(p)
    f.on = on; f.on_btc = brti; cb.on_tick = L.on_coinbase; T = [asyncio.create_task(f.run()), asyncio.create_task(cb.run()), asyncio.create_task(L.audit())]; t = None; done = tick = 0; why = None; sec = open(SECS, "a")
    async def begin(t):
        """nothing held, cash in place, then quotes may start"""
        L.xi = int(f.m.get("exchange_index") if f.m.get("exchange_index") is not None else 2); cash = await L.call(net.fund, L.xi); h = await L.call(net.holding)
        if t in h: raise Halt(f"already holding {h[t]:+g} in the new market")
        if cash < MIN_CASH: L.broke = f"only ${cash:.2f} cash, {MIN_CASH:.0f} needed"; return
        if f.ticker == t and not L.dead: L.open = t; log(f"LIVE window {t[-15:]} open for quotes, ${cash:.2f} cash, run so far {L.total:+.0f}c")
    async def result(t):
        for _ in range(200):
            r = (await L.call(net.get, f"/markets/{t}"))["market"].get("result")
            if r in ("yes", "no"): return r
            await asyncio.sleep(2)
        raise Halt(f"no result for {t}")
    L.broke = None
    try:
        while True:
            await asyncio.sleep(0.02); now = time.time()
            for x in T:
                if x.done(): x.result()
            if stop.done(): why = "told to stop"; break
            if L.dead or L.broke: why = L.dead or L.broke; break
            if t and f.left is not None and (f.ticker != t or f.left <= 0):
                pos, cash, fills, fee, sold = L.pos, L.cash, L.fills, L.fee, L.sold; L.open = None
                if any(L.O.values()): raise Halt("an order was still open when the window closed")
                r = await result(t); pnl = cash + (100 * pos if r == "yes" else 0) - fee; L.total += pnl; done += 1
                P.save(WINS, dict(market=t, result=r, contracts=round(sum(x[3] for x in fills), 2), left_holding=pos, most_held=L.top, sold_at_cutoff=round(sold, 2), held_back=L.held, jumps=L.jumps, fee_c=round(fee, 2), pnl_c=round(pnl, 2)))
                log(f"LIVE WINDOW {t[-15:]} finished {r}: {sum(x[3] for x in fills):g} contracts, settled {pos:+g} Yes, fees {fee:.1f}c, {pnl:+.0f}c after fees | run {L.total:+.0f}c, order time {sorted(L.ms)[len(L.ms) // 2] if L.ms else 0:.0f} ms"); L.new_window(); t = None
                if L.total <= -LOSS_LIMIT: why = f"loss limit: {L.total:+.0f}c"; break
                if done >= windows: why = "finished"; break
            if f.m and f.left > (840 if fresh and not done else P.CUTOFF + 30) and t is None: t = f.ticker; L.new_window(); L.go(begin(t))
            L.guard(now); L.cutoff(now)
            if t and now - f.at > 2: L.think(now)                                        # the feed has gone quiet: this pulls the orders
            if int(now) != tick: tick = int(now); print(time.strftime("%H:%M:%S", time.gmtime()), L.line(), file=sec, flush=True)
    except Halt as e: why = str(e); L.dead = L.dead or why
    except Exception as e: why = f"{type(e).__name__}: {str(e)[:160]}"; L.dead = L.dead or why
    bad = why not in ("finished", "told to stop") and not why.startswith(("loss limit", "only $"))
    if bad:
        with open(STOP, "a") as x: x.write(f"armed {time.strftime('%FT%TZ', time.gmtime())}: {why}\n")
    log(f"LIVE stopping: {why}"); L.dead = L.dead or why
    await L.pull()
    for o in await L.call(net.resting):
        if (o.get("client_order_id") or "").startswith(TAG): await L.call(net.send, "DELETE", f"/portfolio/events/orders/{o['order_id']}", None, {"market_ticker": o["ticker"], "exchange_index": L.xi})
    if t and not L.foreign:
        h = (await L.call(net.holding)).get(t, 0.0)
        if abs(h) >= 0.005 and f.left and f.left > 2:
            L.pos = h
            try: await L.sell_out("closed on stopping", time.time() + 15)
            except Halt as e: log(f"LIVE problem: {e}")
    log(f"LIVE STOPPED: {why} | holding {await L.call(net.holding)}, {len(await L.call(net.resting))} open orders, run {L.total:+.0f}c in {done} finished windows"); [x.cancel() for x in T]; return why, L

def report():
    W = list(csv.DictReader(open(WINS))) if os.path.exists(WINS) else []; p = [float(w["pnl_c"]) for w in W]; print(f"LIVE: {len(W)} windows, {sum(x > 0 for x in p)} up, {sum(p):+.0f}c after fees")
    for w in W[-10:]: print(w["market"][-15:], w["result"], w["contracts"], "contracts, settled", w["left_holding"], f"{float(w['pnl_c']):+.0f}c")
if __name__ == "__main__":
    if "--report" in sys.argv: report()
    elif "--live" in sys.argv:
        if os.path.exists(STOP): sys.exit("STOP_TRADING is on: not starting. " + open(STOP).read().strip()[-200:])
        try: asyncio.run(run(int(sys.argv[sys.argv.index("--windows") + 1]) if "--windows" in sys.argv else 4, fresh=True))
        except Halt as e:
            with open(STOP, "a") as x: x.write(f"armed {time.strftime('%FT%TZ', time.gmtime())}: {e}\n")
            log(f"LIVE did not start: {e}")
        os._exit(0)
    else: sys.exit("choose --live or --report")
