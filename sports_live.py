"""REAL MONEY: the two-sided sports maker of sports_maker.py with real orders, small.

Same idea: never predict the game, rest a buy and a sell in the busiest live sports markets with no maker fee (1c better than everyone else when the
gap is 3c or more, otherwise at the best price), collect the gap, move them when the book changes, and take no new trades for PULL_S seconds after a jump (the offer to get out of what we hold stays up). Our own orders are left out when it reads the book.
Limits: LOT contract per order, CAP held per market, MARKETS markets, PER_GAME in one game, only games going on now. Every order is post-only and dies by itself after a minute.
A holding that goes STOP_C against us is closed at the best price there is.
Ends, cancels everything and sells what it holds when: time is up, told to stop, or the run is down LOSS_LIMIT.
On a rejected order, unknown fill, count that doesn't match Kalshi's, or any error it also arms STOP_TRADING. Nothing restarts it.

  python3 sports_live.py --live [--hours 1.8]     python3 sports_live.py --report"""
import asyncio, collections, concurrent.futures, csv, json, math, os, signal, sys, time, uuid
import requests, websockets
import mm_paper as P, mm_live as L0
from mm_live import Net, Order, Halt, log
from sports_maker import cents, iso, Market as Book
from kalshi_client import KalshiREST, WS_URL

LOT, CAP, MARKETS, PER_GAME, GAP, MAX_GAP, JUMP, PULL_S, LOSS_LIMIT = 1, 2, 8, 2, 1.0, 15.0, 1.5, 5.0, 500.0      # LOSS_LIMIT in cents
STOP_C, STOP_HOLD_S, STOP_REST_S = 8.0, 1.5, 300.0      # out at the market when the middle price has been 8c against what we paid for 1.5 seconds; then no trades there for 5 minutes
TAG, EXPIRE_S, GAP_S, UNKNOWN_S, WRITES, RESCAN_S, SHARD = "sm-", 60, 0.1, 8.0, 10.0, 180, 0
SKIP = ("CS2", "LOL", "VALORANT", "DOTA", "ESPORT", "EBASKET", "EFOOTBALL", "ESOCCER", "EFC", "COD", "ROCKET", "OVERWATCH", "RAINBOW", "R6", "CRICKET", "IPL", "T20", "ODI", "DART")
HERE = os.path.dirname(os.path.abspath(__file__)); STOP = os.path.join(HERE, "STOP_TRADING"); FILLS, RUNS = (os.path.join(HERE, "data", "sports_live_" + x) for x in ("fills.csv", "runs.csv"))
OVER = ("market_closed", "market closed", "market_inactive", "market inactive", "paused", "not active", "market_not_active", "already closed", "market_settled")


class M:
    def __init__(self, t, title, close):
        self.t, self.title, self.close = t, title, close; self.book = Book(t, title); self.O = {True: None, False: None}; self.ghost = []; self.pos = 0.0; self.cash = 0.0; self.fee = 0.0; self.n = 0.0
        self.mids = collections.deque(); self.until = 0.0; self.next_at = {True: 0.0, False: 0.0}; self.changed = 0.0; self.off = False; self.result = None; self.last = (None, None); self.strange = {}; self.avg = 0.0; self.bad = None; self.out = False

    def best(self, now):
        """best bid and ask from everyone but us"""
        mine = [(o.yes, o.at, o.n - o.got()) for o in self.O.values() if o] + [g[:3] for g in self.ghost if g[3] > now]; o = []
        for yes, side in ((True, self.book.bids), (False, self.book.asks)):
            left = {p: n - sum(z for y, q, z in mine if y == yes and abs(q - p) < .01) for p, n in side.items()}; left = [p for p, n in left.items() if n > .005]
            o.append((max(left) if yes else min(left)) if left else None)
        return o

    def want(self, b, a, now):
        """(buy Yes at, sell Yes at), None where we should have nothing waiting"""
        if self.off or self.out or not self.book.ready or b is None or a is None or a <= b: return None, None
        gap, mid, h = a - b, (a + b) / 2, self.pos; ok = now >= self.until and GAP - 1e-9 <= gap <= MAX_GAP and 5 <= mid <= 95
        i = 1 if gap >= 3 - 1e-9 else 0      # room to be first in line, otherwise join the best price
        B = b + i if ok and h <= CAP - LOT + .005 else None; A = a - i if ok and h >= -CAP + LOT - .005 else None
        if h >= LOT - .005: A = a - 1 if gap >= 2 else a              # holding Yes: always offer it
        if h <= -LOT + .005: B = b + 1 if gap >= 2 else b             # holding No: always bid for it back
        for y, p in ((True, B), (False, A)):                          # already at least as good as everyone else: stay, don't outbid ourselves
            o = self.O[y]
            if o and not o.leaving and p is not None and (b <= o.at <= b + 1 if y else a - 1 <= o.at <= a):
                if y: B = o.at
                else: A = o.at
        if B is not None and A is not None and B >= A: B, A = (B, None) if h < 0 else (None, A)
        ok1 = lambda p: p is not None and 1 <= p <= 99
        return B if ok1(B) else None, A if ok1(A) else None

    def value(self):
        b, a = self.last; w = 0.0
        if self.pos: w = {"yes": 100.0, "no": 0.0}.get(self.result, (b if self.pos > 0 else a) if b is not None else 50.0)
        return self.cash + self.pos * w - self.fee


class Live:
    def __init__(self, net):
        self.net = net; self.K = {}; self.pool = concurrent.futures.ThreadPoolExecutor(10); self.tasks = set(); self.dead = None; self.tokens, self.token_at = WRITES, time.time(); self.seen = set(); self.ms = []; self.seq = {}; self.held = 0; self.fees = None; self.quoting = False; self.ready = False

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
    def total(self): return sum(k.value() for k in self.K.values())

    # ---- fills
    def book_fill(self, k, yes, at, n, how):
        h, d = k.pos, n if yes else -n; new = round(h + d, 2); k.avg = 0.0 if new == 0 else (abs(h) * k.avg + n * at) / (abs(h) + n) if h * d >= 0 else at if h * new < 0 else k.avg
        k.pos = new; k.cash += -n * at if yes else n * at; k.n += n; k.changed = time.time()
        P.save(FILLS, dict(time=time.strftime("%FT%TZ", time.gmtime()), market=k.t, title=k.title, side="buy" if yes else "sell", yes_price=at, n=n, how=how, bid=k.last[0], ask=k.last[1], holding=k.pos, run_c=round(self.total(), 1)))
        log(f"LIVE FILL {'bought' if yes else 'sold'} {n:g} Yes at {at:g}c ({how}), holding {k.pos:+g}, run {self.total():+.0f}c | {k.title[:60]}")
        if abs(k.pos) > CAP + .005: self.halt(f"holding {k.pos:+g} in {k.t}, over the cap of {CAP}")
    def settle_order(self, k, o):
        n = round(o.got() - o.used, 2)
        if n >= .005: o.used = round(o.used + n, 2); self.book_fill(k, o.yes, o.at, n, "waiting order")
        if o.got() >= o.n - .005 or o.state == "done":
            o.state = "done"
            if k.O[o.yes] is o: k.O[o.yes] = None; k.ghost = [g for g in k.ghost if g[3] > time.time()] + [(o.yes, o.at, o.n, time.time() + .5)]      # the book may still show it for a moment
    def on_fill(self, m):
        k = self.K.get(m["market_ticker"])
        if k is None or m["trade_id"] in self.seen: return
        self.seen.add(m["trade_id"]); cid = m.get("client_order_id") or ""; o = next((o for o in k.O.values() if o and (o.cid == cid or o.oid == m["order_id"])), None)
        k.fee += 100 * float(m.get("fee_cost") or 0) if o else 0
        if o: o.ws = round(o.ws + float(m["count_fp"]), 2); self.settle_order(k, o); self.think(k, time.time())
        elif not cid.startswith((TAG, L0.TAG)): k.strange[m["order_id"]] = time.time()

    # ---- quotes
    def think(self, k, now):
        b, a = k.best(now)
        if b is not None and a is not None and b < a:
            k.last = (b, a); mid = (a + b) / 2
            while k.mids and now - k.mids[0][0] > 10: k.mids.popleft()
            if any(abs(mid - x) >= JUMP for _, x in k.mids): k.until = now + PULL_S; k.mids.clear()
            k.mids.append((now, mid)); against = (k.avg - mid) * (1 if k.pos > 0 else -1) if abs(k.pos) >= .005 else 0.0
            k.bad = (k.bad or now) if against >= STOP_C and a - b <= MAX_GAP else None
            if k.bad and now - k.bad >= STOP_HOLD_S and self.quoting and not self.dead and not k.out and not k.off: k.out = True; self.go(self.stop_out(k, against))
        B, A = k.want(b, a, now) if self.quoting and not self.dead else (None, None)
        self.want(k, True, B, now); self.want(k, False, A, now)
    def want(self, k, y, at, now):
        o = k.O[y]; room = round(CAP - (k.pos if y else -k.pos), 2); px = None if at is None else at if y else 100 - at
        if o and not o.leaving and (px is None or ((o.px != px or o.n - o.got() > room + .005 or now - o.born > EXPIRE_S - 10) and (o.px > px or self.have(1.2)))):
            o.leaving = True; self.tokens -= .2
            if o.state == "resting": self.go(self.kill(k, o))
        n = math.floor(min(LOT, room) + 1e-9)
        if o is None and px is not None and n >= 1 and now >= k.next_at[y] and self.have(1):
            o = Order(y, px, n, now); o.cid = TAG + uuid.uuid4().hex; k.O[y] = o; k.next_at[y] = now + GAP_S; self.tokens -= 1; self.go(self.place(k, o))
    async def place(self, k, o):
        b = {"ticker": k.t, "client_order_id": o.cid, "side": "bid" if o.yes else "ask", "count": f"{o.n:.2f}", "price": f"{o.at / 100:.4f}", "time_in_force": "good_till_canceled", "expiration_time": int(time.time()) + EXPIRE_S,
             "post_only": True, "self_trade_prevention_type": "taker_at_cross", "cancel_order_on_pause": True, "exchange_index": SHARD}
        t0 = time.time()
        try: st, d = await self.call(self.net.send, "POST", "/portfolio/events/orders", b)
        except Exception as e: raise Halt(f"no answer to an order ({type(e).__name__})")
        self.ms.append(1000 * (time.time() - t0)); txt = json.dumps(d).lower(); no = None
        if st == 429: self.tokens = 0; no = 1
        elif st >= 300 and "post only cross" in txt: self.held += 1; no = 0
        elif st >= 300 and "insufficient" in txt: no = 30
        elif st >= 300 and any(x in txt for x in OVER): k.off = True; no = 0; log(f"LIVE market closed or paused, leaving it: {k.title[:60]}")
        elif st >= 300: raise Halt(f"order rejected: {st} {txt[:160]}")
        if no is not None: k.next_at[o.yes] = time.time() + no; o.state = "done"; self.settle_order(k, o); return
        o.oid = d["order_id"]; o.rest = max(o.rest, float(d.get("fill_count") or 0)); o.state = "resting" if o.state != "done" else "done"; self.settle_order(k, o)
        if o.state != "done" and o.leaving: await self.kill(k, o)
    async def kill(self, k, o):
        t0 = time.time()
        while o.state != "done":
            if time.time() - t0 > UNKNOWN_S: raise Halt(f"unknown fill state: order {o.oid} would not cancel")
            try: st, d = await self.call(self.net.send, "DELETE", f"/portfolio/events/orders/{o.oid}", None, {"market_ticker": k.t, "exchange_index": SHARD})
            except requests.RequestException: st, d = 0, {}
            if st == 200: o.rest = max(o.rest, round(o.n - float(d["reduced_by"]), 2)); o.state = "done"
            elif st == 404:
                try: s2, z = await self.call(self.net.send, "GET", f"/portfolio/orders/{o.oid}")
                except requests.RequestException: s2, z = 0, {}
                z = z.get("order") if s2 == 200 else None
                if z and z["status"] != "resting": o.rest = max(o.rest, float(z["fill_count_fp"] or 0)); o.state = "done"
            if o.state != "done": await asyncio.sleep(.05 if st == 404 else .2)
        self.settle_order(k, o)
    async def pull(self):
        t0 = time.time(); self.quoting = False
        while any(k.out for k in self.K.values()) and not self.dead and time.time() - t0 < 25: await asyncio.sleep(.02)      # let a stop finish
        while any(o for k in self.K.values() for o in k.O.values()):
            for k in self.K.values():
                for o in list(k.O.values()):
                    if o and not o.leaving: o.leaving = True; (self.go(self.kill(k, o)) if o.state == "resting" else None)
            if time.time() - t0 > UNKNOWN_S + 3: return False
            await asyncio.sleep(.02)
        return True
    async def stop_out(self, k, against):
        log(f"LIVE STOP: {against:.0f}c against us, closing {k.pos:+g} | {k.title[:60]}"); t0 = time.time()
        while any(k.O.values()):
            if time.time() - t0 > UNKNOWN_S + 3: raise Halt("unknown fill state: an order would not cancel")
            self.think(k, time.time()); await asyncio.sleep(.02)
        await self.sell_out(k, time.time() + 15, "stop loss"); k.until = time.time() + STOP_REST_S; k.bad = None; k.out = False
    async def sell_out(self, k, until, how="sold on stopping"):
        """close what we hold at the best price there is, reduce-only"""
        while abs(k.pos) >= .005 and time.time() < until:
            m = (await self.call(self.net.get, f"/markets/{k.t}"))["market"]
            if m.get("status") != "active": log(f"LIVE {k.t} is no longer trading, {k.pos:+g} Yes settles by itself"); return
            b, a = cents(m.get("yes_bid_dollars") or 0), cents(m.get("yes_ask_dollars") or 1); s = k.pos; px = max(b - 3, 1) if s > 0 else min(a + 3, 99)
            body = {"ticker": k.t, "client_order_id": TAG + uuid.uuid4().hex, "side": "ask" if s > 0 else "bid", "count": f"{abs(s):.2f}", "price": f"{px / 100:.4f}", "time_in_force": "immediate_or_cancel", "reduce_only": True, "self_trade_prevention_type": "taker_at_cross", "exchange_index": SHARD}
            try: st, d = await self.call(self.net.send, "POST", "/portfolio/events/orders", body)
            except Exception as e: raise Halt(f"no answer to a closing order ({type(e).__name__})")
            if st >= 300 and st != 429: raise Halt(f"closing order rejected: {st} {json.dumps(d)[:160]}")
            n = float(d.get("fill_count") or 0) if st < 300 else 0
            if n >= .005: k.fee += 100 * n * float(d.get("average_fee_paid") or 0); self.book_fill(k, s < 0, 100 * float(d["average_fill_price"]), n, how)
            await asyncio.sleep(.5)

    # ---- which markets
    def choose(self):
        for i in range(6):
            try: return self.find()
            except requests.RequestException as e: log(f"LIVE market list not read ({type(e).__name__}), trying again"); time.sleep(5 * (i + 1))
        raise Halt("Kalshi's market list could not be read")
    def find(self):
        r = self.net.r; now = time.time()
        if self.fees is None: self.fees = {s["ticker"] for s in r._get("/series", {"category": "Sports"})["series"] if s.get("fee_type") == "quadratic" and not any(x in s["ticker"] for x in SKIP)}
        C, c, live, when = [], None, set(), time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now - 5 * 3600))
        while True:                                                     # games going on right now, by Kalshi's own list
            d = r._get("/milestones", {"limit": 500, "category": "Sports", "minimum_start_date": when, **({"cursor": c} if c else {})})
            for m in d["milestones"]:
                if (m.get("details") or {}).get("status") in ("live", "in_progress", "inprogress") and "esport" not in m["type"] and iso(m["start_date"]) <= now: live |= {e.split("-")[1] for e in m["related_event_tickers"] if "-" in e}
            c = d.get("cursor")
            if not c: break
        while True:
            d = r._get("/markets", {"status": "open", "limit": 1000, "mve_filter": "exclude", **({"cursor": c} if c else {})})
            for m in d["markets"]:
                b, a = cents(m.get("yes_bid_dollars") or 0), cents(m.get("yes_ask_dollars") or 1); v = float(m.get("volume_24h_fp") or 0); e = m.get("expected_expiration_time")
                if m["ticker"].split("-")[0] in self.fees and m.get("exchange_index") == SHARD and m.get("price_level_structure") == "linear_cent" and v >= 300 and GAP <= a - b + .01 <= MAX_GAP and 15 <= (a + b) / 2 <= 85 and m["ticker"].split("-")[1] in live:
                    C.append((v, m["ticker"], f"{m.get('title', '')} {m.get('yes_sub_title') or ''}"[:90], iso(m["close_time"]), a - b, min(float(m.get("yes_bid_size_fp") or 0), float(m.get("yes_ask_size_fp") or 0))))
            c = d.get("cursor")
            if not c: break
        R = []
        for v, t, title, close, gap, line in sorted(C, reverse=True)[:45]:      # busiest first: trades in the last 3 minutes, counted less where a long line waits ahead of us
            n = len(r._get("/markets/trades", {"ticker": t, "limit": 200, "min_ts": int(now - 180)})["trades"]); time.sleep(.03)
            if n: R.append((round(n * (1 if gap >= 2.99 else min(1, 100 / max(line, 1))), 2), t, title, close))
        R.sort(reverse=True); log(f"LIVE {len(live)} games on, {len(C)} markets fit, {len(R)} traded in the last 3 minutes, best {[x[0] for x in R[:MARKETS]]}"); return R
    def pick(self, C):
        game = lambda t: t.split("-")[1] if "-" in t else t
        keep = [t for t, k in self.K.items() if abs(k.pos) >= .005 and k.result is None and not k.off]; G = collections.Counter(game(t) for t in keep); new = []
        for v, t, title, close in C:
            if len(keep) + len(new) >= MARKETS: break
            if t in keep or G[game(t)] >= PER_GAME or (t in self.K and self.K[t].off): continue
            G[game(t)] += 1; new.append(t)
            if t not in self.K: self.K[t] = M(t, title, close)
        return keep + new

    def on(self, d, now):
        t, m = d.get("type"), d.get("msg") or {}
        if t == "error": raise Halt(f"Kalshi refused a subscription: {m}")
        if d.get("seq") and "sid" in d:
            last = self.seq.get(d["sid"]); self.seq[d["sid"]] = d["seq"]
            if last is not None and d["seq"] != last + 1: raise ConnectionError("a message is missing")
        if t == "fill": self.on_fill(m); return
        k = self.K.get(m.get("market_ticker"))
        if k is None: return
        if t == "orderbook_snapshot": k.book.snapshot(m)
        elif t == "orderbook_delta" and k.book.ready: k.book.delta(m)
        else: return
        self.think(k, now)
    async def audit(self):
        wrong = collections.Counter()
        while True:
            await asyncio.sleep(1.5 if wrong else 5)
            if self.dead: return
            mine = {t: (k.pos, k.changed) for t, k in self.K.items() if k.result is None}; h = await self.call(self.net.holding)
            for t, (p, c) in mine.items():
                k = self.K[t]
                if k.changed != c or abs(h.get(t, 0.0) - p) <= .005 or k.off or time.time() > k.close: wrong.pop(t, None); continue
                wrong[t] += 1
                if wrong[t] < 3: continue
                m = (await self.call(self.net.get, f"/markets/{t}"))["market"]
                if m.get("status") != "active": k.off = True; log(f"LIVE {t} has ended")      # settled: the holding is gone because it was paid out
                else: self.halt(f"Kalshi says we hold {h.get(t, 0.0):+g} in {t}, we count {p:+g}")
    async def results(self):
        for k in self.K.values():
            if abs(k.pos) >= .005 and k.result is None:
                m = (await self.call(self.net.get, f"/markets/{k.t}"))["market"]
                if m.get("result") in ("yes", "no"): k.result = m["result"]; log(f"LIVE SETTLED {m['result']}, held {k.pos:+g}: {k.value():+.0f}c in this market | {k.title[:60]}")


async def run(hours, net=None):
    net = net or Net(KalshiREST()); S = Live(net); loop = asyncio.get_running_loop(); stop = loop.create_future(); end = time.time() + 3600 * hours; why = None; aud = None
    for s in (signal.SIGTERM, signal.SIGINT): loop.add_signal_handler(s, lambda: stop.done() or stop.set_result(1))
    h, o = await S.call(net.holding), await S.call(net.resting)
    if h or o: raise Halt(f"the account is not empty: holding {h}, {len(o)} open orders")
    L0.CASH = 11.0; log(f"LIVE sports maker, ${await S.call(net.fund, SHARD):.2f} ready"); aud = asyncio.create_task(S.audit()); scan = asyncio.create_task(asyncio.to_thread(S.choose)); C = None
    def check():
        if stop.done(): return "told to stop"
        if os.path.exists(STOP): S.halt("STOP_TRADING was switched on")
        if aud.done() and not S.dead: aud.result()
        for k in S.K.values():
            if any(time.time() - t > 1 for t in k.strange.values()): S.halt(f"something else traded in {k.t} on this account")
        if S.dead: return S.dead
        if S.total() <= -LOSS_LIMIT: return f"loss limit: {S.total():+.0f}c"
        if time.time() > end: return "finished"
    try:
        while not why:
            if C is None:
                while not scan.done() and not (why := check()): await asyncio.sleep(.05)
                if why: break
                C = scan.result()
            await S.results(); T = S.pick(C); C = None
            if not T: log("LIVE no market fits right now"); await asyncio.sleep(30); scan = asyncio.create_task(asyncio.to_thread(S.choose)); continue
            for k in S.K.values(): k.book.reset(); k.mids.clear(); k.bad = None
            S.seq = {}; again = time.time() + RESCAN_S; scan = None; log("LIVE quoting: " + " | ".join(S.K[t].title[:45] for t in T))
            try:
                async with websockets.connect(WS_URL, additional_headers=net.r.ws_headers(), ping_interval=10, ping_timeout=10, max_queue=None, compression=None) as ws:
                    await ws.send(json.dumps({"id": 1, "cmd": "subscribe", "params": {"channels": ["fill"]}})); await ws.send(json.dumps({"id": 2, "cmd": "subscribe", "params": {"channels": ["orderbook_delta"], "market_tickers": T}})); S.quoting = True; beat = 0
                    while not (why := check()):
                        try: S.on(json.loads(await asyncio.wait_for(ws.recv(), .1)), time.time())
                        except asyncio.TimeoutError: pass
                        now = time.time()
                        if now - beat > .5:
                            beat = now
                            for t in T: S.think(S.K[t], now)
                        if now > again and scan is None: scan = asyncio.create_task(asyncio.to_thread(S.choose))
                        if scan and scan.done(): C = scan.result(); break
                    if not await S.pull(): raise Halt("unknown fill state: an order would not cancel")
                    t1 = time.time()
                    while time.time() - t1 < .5:                       # late fill messages
                        try: S.on(json.loads(await asyncio.wait_for(ws.recv(), .1)), time.time())
                        except asyncio.TimeoutError: pass
            except (OSError, websockets.WebSocketException, ConnectionError, requests.RequestException) as e:
                log(f"LIVE feed dropped ({type(e).__name__}), pulling orders and reconnecting")
                if not await S.pull(): raise Halt("unknown fill state: an order would not cancel")
                scan = scan or asyncio.create_task(asyncio.to_thread(S.choose)); await asyncio.sleep(.5)
            log(f"LIVE run {S.total():+.0f}c, {sum(k.n for k in S.K.values()):g} contracts, holding " + (", ".join(f"{k.pos:+g}" for k in S.K.values() if k.pos and k.result is None) or "nothing"))
    except Halt as e: why = str(e); S.dead = S.dead or why
    except Exception as e: why = f"{type(e).__name__}: {str(e)[:160]}"; S.dead = S.dead or why
    bad = why not in ("finished", "told to stop") and not why.startswith("loss limit")
    if bad:
        with open(STOP, "a") as x: x.write(f"armed {time.strftime('%FT%TZ', time.gmtime())}: {why}\n")
    log(f"LIVE stopping: {why}"); S.quoting = False; aud.cancel(); await S.pull()
    for o in await S.call(net.resting):
        if (o.get("client_order_id") or "").startswith(TAG): await S.call(net.send, "DELETE", f"/portfolio/events/orders/{o['order_id']}", None, {"market_ticker": o["ticker"], "exchange_index": SHARD})
    h = await S.call(net.holding)
    for k in S.K.values():
        if k.strange or k.result: continue
        if abs(h.get(k.t, 0.0) - k.pos) > .005 and not k.off: log(f"LIVE {k.t}: Kalshi says {h.get(k.t, 0.0):+g}, we counted {k.pos:+g}"); k.pos = h.get(k.t, 0.0)
        try: await S.sell_out(k, time.time() + 15)
        except Halt as e: log(f"LIVE problem: {e}")
    K = [k for k in S.K.values() if k.n]; P.save(RUNS, dict(time=time.strftime("%FT%TZ", time.gmtime()), why=why, markets=len(K), contracts=sum(k.n for k in K), fee_c=round(sum(k.fee for k in K), 1), pnl_c=round(S.total(), 1)))
    log(f"LIVE STOPPED: {why} | {S.total():+.0f}c after {sum(k.fee for k in K):.0f}c fees, {sum(k.n for k in K):g} contracts in {len(K)} markets, order time {sorted(S.ms)[len(S.ms) // 2] if S.ms else 0:.0f} ms | still holding {await S.call(net.holding)}, {len(await S.call(net.resting))} open orders, ${await S.call(net.r.balance)} cash"); return why, S


if __name__ == "__main__":
    if "--report" in sys.argv:
        for f in (RUNS, FILLS):
            if os.path.exists(f): print(*[" ".join(x.values()) for x in list(csv.DictReader(open(f)))[-12:]], sep="\n")
    elif "--live" in sys.argv:
        if os.path.exists(STOP): sys.exit("STOP_TRADING is on: not starting. " + open(STOP).read().strip()[-200:])
        try: asyncio.run(run(float(sys.argv[sys.argv.index("--hours") + 1]) if "--hours" in sys.argv else 1.8))
        except Halt as e:
            with open(STOP, "a") as x: x.write(f"armed {time.strftime('%FT%TZ', time.gmtime())}: {e}\n")
            log(f"LIVE did not start: {e}")
        os._exit(0)
    else: sys.exit("choose --live or --report")
