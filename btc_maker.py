"""Two-sided maker for Kalshi KXBTC15M. PAPER ONLY: nothing in this file can send an order.

Waits to buy a little under fair and to sell a little over it, 1 contract, never more than 1 held.
  fair    the selective-value formula (btc_value.fair_value); inside the last minute the exact math of the settlement
          average: the seconds already printed are locked in, only the rest can move
  lead    Coinbase trades move before the index, so the move since the last BRTI value is added to it
  pull    all orders are cancelled for PULL_S when Coinbase jumps, or when a feed is late
  stop    if the held contract is down 20c counting the fee, sell by taking
Paper fills are strict: an order counts LAT after it is sent, starts behind everything shown at that price, and fills
only when real Kalshi trades use up that line or trade through the price. A cancel also takes LAT.
Versions run side by side on the same data. The first four (math/market weight, 1c or 2c away) lost 1.9 to 4.7c a round
trip in their first window; market-2c, the least bad, stays as the yardstick. Added after that:
  spread       never sells for less than 1c over what it paid (the stop still applies)
  wide         waits 5c away from fair, so it fills only on overshoots
  wide-spread  both
  flow         2c away, but takes the order off the side that Coinbase's last second or Kalshi's last 3 s of takers are pushing into
usage: python3 btc_maker.py | --report
"""
import asyncio, collections, csv, json, math, os, sys, time
import websockets
from brti_feeds import iso_ts, run_brti
from btc_value import Feed, phi, fair_value, fee_c
from kalshi_client import KalshiREST, WS_URL

HERE = os.path.dirname(os.path.abspath(__file__)); CSV = os.path.join(HERE, "data", "btcm_paper.csv")
VERSIONS = {"market-2c": (0.3, 2.0, False, False), "spread": (0.3, 2.0, True, False), "wide": (0.3, 5.0, False, False),      # weight on our math, cents
            "wide-spread": (0.3, 5.0, True, False), "flow": (0.3, 2.0, False, True)}                                       # from fair, spread, flow
OLD = ["math-1c", "math-2c", "market-1c"]
FLOW_S, FLOW_SHARE, FLOW_MIN, FLOW_CB = 3.0, 0.65, 50, 0.5
LAT, PULL_S, STOP_C, LO, HI = 0.15, 3.0, -20.0, 10, 90
MAX_LEFT, MIN_LEFT, BRTI_LATE, CB_LATE, UPDATE_S = 870, 10, 2.5, 4.0, 300
EPS, THINK_S, SECONDS = 1e-6, 0.05, "btcm_seconds.log"
def log(s): print(time.strftime("%m-%d %H:%M:%S ", time.gmtime()) + s, flush=True)

class Book:
    """YES bids and asks in cents. A NO bid at p is a YES ask at 100 - p."""
    def __init__(self): self.b, self.a, self.ready = {}, {}, False
    def snap(self, m):
        self.b = {round(100 * float(p), 2): float(s) for p, s in m.get("yes_dollars_fp", [])}
        self.a = {round(100 - 100 * float(p), 2): float(s) for p, s in m.get("no_dollars_fp", [])}; self.ready = True
    def delta(self, m):
        p = 100 * float(m["price_dollars"]); d, k = (self.b, round(p, 2)) if m["side"] == "yes" else (self.a, round(100 - p, 2))
        v = d.get(k, 0) + float(m["delta_fp"])
        if v > 0.005: d[k] = v
        else: d.pop(k, None)
        return m["side"] == "yes", k
    def best(self): return (max(self.b) if self.b else None), (min(self.a) if self.a else None)

class Order:
    def __init__(self, buy, px, now): self.buy, self.px, self.live_at, self.ahead, self.dead_at = buy, px, now + LAT, None, None

class Version:
    """One paper trader."""
    def __init__(self, name, w, margin, out, spread=False, flow=False): self.name, self.w, self.m, self.out, self.spread, self.flow = name, w, margin, out, spread, flow; self.O = {True: None, False: None}; self.pos, self.cost, self.at, self.stop_at, self.pnl, self.n, self.won, self.fees = 0, 0.0, 0.0, None, 0.0, 0, 0, 0.0
    def cancel(self, buy, now):
        o = self.O[buy]
        if o and o.dead_at is None: o.dead_at = now + LAT
    def wake(self, now, book):
        """orders reach the exchange, and cancels take effect"""
        bb, ba = book.best()
        for buy, o in self.O.items():
            if not o: continue
            if o.dead_at is not None and now >= o.dead_at: self.O[buy] = None; continue
            if o.ahead is None and now >= o.live_at:
                if (buy and ba is not None and o.px >= ba - EPS) or (not buy and bb is not None and o.px <= bb + EPS): self.O[buy] = None    # would have traded: a post-only order is refused
                else: o.ahead = (book.b if buy else book.a).get(o.px, 0.0)
    def shown(self, buy, px, size):
        o = self.O[buy]
        if o and o.ahead is not None and abs(o.px - px) < EPS: o.ahead = min(o.ahead, size)          # people ahead of us cancelled
    def trade(self, now, px, n, taker_buys):
        o = self.O[not taker_buys]
        if not o or o.ahead is None or (o.dead_at is not None and now >= o.dead_at): return
        if (px < o.px - EPS) if o.buy else (px > o.px + EPS): hit = True
        elif abs(px - o.px) < EPS: o.ahead -= n; hit = o.ahead <= -1 + EPS
        else: hit = False
        if hit: self.O[o.buy] = None; self.fill(now, 1 if o.buy else -1, o.px, 0.0, "waiting order")
    def fill(self, now, d, px, fee, how):
        if self.pos == 0: self.pos, self.cost, self.at = d, px, now; self.out("open", self, px, None, 0, how, now); return
        assert d == -self.pos
        g = self.pos * (px - self.cost) - fee; self.done(g, fee); self.out("close", self, px, g, fee, how, now); self.pos = 0; self.stop_at = None
    def done(self, g, fee): self.pnl += g; self.fees += fee; self.n += 1; self.won += g > EPS
    def think(self, now, fair, book, quiet, left, against=()):
        bb, ba = book.best()
        if self.pos and bb is not None and ba is not None:
            px = bb if self.pos > 0 else ba
            if self.stop_at is not None:
                if now >= self.stop_at: self.cancel(True, now); self.cancel(False, now); self.fill(now, -self.pos, px, fee_c(px), "stop"); return
            elif self.pos * (px - self.cost) - fee_c(px) <= STOP_C: self.stop_at = now + LAT
        for buy in (True, False):
            want = None
            if fair is not None and not quiet and bb is not None and ba is not None and left > MIN_LEFT:
                closing = self.pos == (-1 if buy else 1)
                if closing or (self.pos == 0 and left <= MAX_LEFT and not (self.flow and buy in against)):
                    m = 0.0 if closing else self.m
                    want = min(math.floor(fair - m + EPS), math.ceil(ba - EPS) - 1) if buy else max(math.ceil(fair + m - EPS), math.floor(bb + EPS) + 1)
                    if closing and self.spread: want = min(want, self.cost - 1) if buy else max(want, self.cost + 1)
                    lo, hi = (1, 99) if closing else (LO, HI)
                    if not lo <= want <= hi: want = None
            o = self.O[buy]
            if o is None:
                if want is not None: self.O[buy] = Order(buy, float(want), now)
            elif o.dead_at is None:
                if want is None or (o.px > want + EPS if buy else o.px < want - EPS) or abs(o.px - want) > 1 + EPS: self.cancel(buy, now)     # too eager or too far away
    def settle(self, now, yes):
        if self.pos:
            px = 100.0 if yes else 0.0; g = self.pos * (px - self.cost); self.done(g, 0); self.out("close", self, px, g, 0, "settled", now); self.pos = 0; self.stop_at = None

def settle_math(feed, live, K, close, left, v):
    """chance of YES (cents) inside the last minute"""
    with feed.lock: known = [p for t, p in ((t, feed.P.get(t)) for t in range(int(close) - 60, int(close - left) + 1)) if p is not None]
    m = max(60 - len(known), 0); est = (sum(known) + m * live) / 60; sd = v * m ** 1.5 / (60 * math.sqrt(3))
    return 100 * phi((est - K) / sd) if sd > 1e-9 else (100.0 if est >= K else 0.0)

class Maker:
    def __init__(self, rest, feed):
        self.r, self.feed, self.book, self.m, self.cb, self.cb_at, self.hist = rest, feed, Book(), None, None, 0.0, collections.deque()
        self.cb_ref, self.seen_ts, self.quiet_until, self.why, self.V = None, 0.0, 0.0, "", [Version(n, w, g, self.out, sp, fl) for n, (w, g, sp, fl) in VERSIONS.items()]; self.taken = collections.deque()
        self.last_think = self.last_line = 0.0; self.last_update = time.time(); self.pending = []; self.info = {}; self.jumps = 0
    def out(self, kind, v, px, g, fee, how, now):
        left = self.close - now if self.m else 0
        if kind == "open": log(f"  FILL {v.name}: {'bought' if v.pos > 0 else 'sold'} Yes at {px:.0f}c ({how}), fair {self.info.get(v.name, 0):.1f}c, {left:.0f}s left"); return
        log(f"  DONE {v.name}: {'long' if v.pos > 0 else 'short'} {v.cost:.0f}c -> {px:.0f}c ({how}) {g:+.2f}c | total {v.pnl:+.2f}c over {v.n}")
        if how == "stop": log(f"STOP {v.name}: {g:+.2f}c")
        new = not os.path.exists(CSV)
        with open(CSV, "a", newline="") as f:
            w = csv.writer(f)
            if new: w.writerow(["time", "ticker", "version", "side", "entry_c", "exit_c", "how", "held_s", "left_s", "fee_c", "pnl_c"])
            w.writerow([time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)), (self.m or {}).get("ticker") or self.settling, v.name, "yes" if v.pos > 0 else "no", v.cost, px, how, round(now - v.at, 1), round(left), round(fee, 3), round(g, 3)])
    # ---- feeds
    def on_cb(self, px, now):
        self.cb, self.cb_at = px, now; self.hist.append((now, px))
        while self.hist and self.hist[0][0] < now - 2.0: self.hist.popleft()
        st = self.feed.stats()
        if st:
            v = max(st[2], st[3]) / math.sqrt(20); H = [p for _, p in self.hist]
            if max(abs(px - max(H)), abs(px - min(H))) > 2.5 * v * math.sqrt(2):
                if now >= self.quiet_until: self.jumps += 1
                self.quiet_until, self.why = now + PULL_S, "Coinbase jumped"
    def fair_raw(self, now, mid, tilt=0.0):
        st = self.feed.stats()
        if not st or self.cb is None: return None
        if self.feed.ts != self.seen_ts: self.seen_ts, self.cb_ref = self.feed.ts, self.cb
        live = st[0] + self.cb - self.cb_ref + tilt; left = self.close - now
        if left > 60: return fair_value(live, st[1], st[2], st[3], self.K, left, mid)["raw"]
        return settle_math(self.feed, live, self.K, self.close, left, max(st[2], st[3]) / math.sqrt(20))
    def think(self, now):
        self.last_think = now; bb, ba = self.book.best(); left = self.close - now; raw = None
        if now - self.feed.ts > BRTI_LATE: self.quiet_until, self.why = now + 1, "BRTI late"
        elif now - self.cb_at > CB_LATE: self.quiet_until, self.why = now + 1, "Coinbase late"
        if self.book.ready and bb is not None and ba is not None: mid = (bb + ba) / 2; raw = self.fair_raw(now, mid)
        quiet = now < self.quiet_until; against = self.against(now)
        for v in self.V:
            f = None if raw is None else v.w * raw + (1 - v.w) * mid; self.info[v.name] = f or 0
            v.wake(now, self.book); v.think(now, f, self.book, quiet, left, against)
        if now - self.last_line >= 1:
            self.last_line = now; q = lambda o: "--" if not o else f"{o.px:.0f}"
            print(time.strftime("%H:%M:%S", time.gmtime(now)), f"{left:.0f}s left | market {bb}/{ba} | math {'--' if raw is None else format(raw, '.1f')} | BRTI {self.feed.live} strike {self.K} |",
                  f"{self.why if quiet else 'quoting'} |", " ".join(f"{v.name} {q(v.O[True])}/{q(v.O[False])} pos {v.pos:+d} {v.pnl:+.1f}c" for v in self.V), file=self.sec, flush=True)
        if now - self.last_update >= UPDATE_S: self.last_update = now; log("UPDATE " + self.score())
    def against(self, now):
        """sides (True = our buy) that the last moments are pushing into"""
        while self.taken and self.taken[0][0] < now - FLOW_S: self.taken.popleft()
        b = sum(n for _, n in self.taken if n > 0); a = -sum(n for _, n in self.taken if n < 0); out = set()
        if a + b >= FLOW_MIN:
            if a / (a + b) > FLOW_SHARE: out.add(True)
            if b / (a + b) > FLOW_SHARE: out.add(False)
        st = self.feed.stats(); old = next((p for t, p in self.hist if t >= now - 1.0), None)
        if st and old is not None:
            d, lim = self.cb - old, FLOW_CB * max(st[2], st[3]) / math.sqrt(20)
            if d < -lim: out.add(True)
            if d > lim: out.add(False)
        return out
    def score(self): return " | ".join(f"{v.name}: {v.pnl:+.1f}c, {v.n} round trips, {v.won} won, holding {v.pos:+d}" for v in self.V)
    def on_msg(self, d, now):
        t, m = d.get("type"), d.get("msg", {})
        if t == "orderbook_snapshot": self.book.snap(m)
        elif t == "orderbook_delta":
            buy, k = self.book.delta(m); size = (self.book.b if buy else self.book.a).get(k, 0.0)
            for v in self.V: v.shown(buy, k, size)
        elif t == "trade":
            px, n, tb = round(100 * float(m["yes_price_dollars"]), 2), float(m["count_fp"]), m["taker_side"] == "yes"; self.taken.append((now, n if tb else -n))
            for v in self.V: v.wake(now, self.book); v.trade(now, px, n, tb)
        elif t == "error": raise RuntimeError(f"Kalshi feed error {str(m)[:120]}")
    # ---- loops
    async def coinbase(self):
        while True:
            try:
                async with websockets.connect("wss://ws-feed.exchange.coinbase.com", ping_interval=20) as ws:
                    await ws.send(json.dumps({"type": "subscribe", "product_ids": ["BTC-USD"], "channels": ["ticker"]}))
                    async for raw in ws:
                        d = json.loads(raw)
                        if d.get("type") == "ticker" and hasattr(self, "cbf") and d.get("last_size"): self.cbf += float(d["last_size"]) * (1 if d["side"] == "buy" else -1)
                        if d.get("type") == "ticker": self.on_cb((float(d["best_bid"]) + float(d["best_ask"])) / 2, time.time())
            except Exception as e: log(f"Coinbase feed dropped ({type(e).__name__}), reconnecting"); await asyncio.sleep(1)
    async def history(self):
        while True:
            if self.feed.stats() is None:
                try: self.feed.backfill((await asyncio.to_thread(self.r._get, "/cfbenchmarks/values", {"id": "BRTI"}))["data"]["payload"])
                except Exception as e: log(f"BRTI history failed ({type(e).__name__})")
            await asyncio.sleep(20 if self.feed.stats() is None else 5)
    async def result(self, m):
        for _ in range(120):
            try:
                x = (await asyncio.to_thread(self.r._get, "/markets/" + m["ticker"], {}))["market"].get("result")
                if x in ("yes", "no"): return x == "yes"
            except Exception: pass
            await asyncio.sleep(2)
        raise RuntimeError(f"no result for {m['ticker']}")
    async def window(self, m):
        self.m, self.K, self.close, self.book = m, float(m["floor_strike"]), iso_ts(m["close_time"]), Book()
        for v in self.V: v.O = {True: None, False: None}
        while time.time() < self.close - 0.5:
            try:
                async with websockets.connect(WS_URL, additional_headers=self.r.ws_headers(), ping_interval=20, max_queue=None) as ws:
                    await ws.send(json.dumps({"id": 1, "cmd": "subscribe", "params": {"channels": ["orderbook_delta", "trade"], "market_ticker": m["ticker"]}}))
                    while time.time() < self.close - 0.5:
                        try: self.on_msg(json.loads(await asyncio.wait_for(ws.recv(), max(THINK_S, 0.02))), time.time())
                        except asyncio.TimeoutError: pass
                        if self.book.ready and time.time() - self.last_think >= THINK_S: self.think(time.time())
            except (OSError, websockets.WebSocketException, asyncio.TimeoutError) as e:
                log(f"Kalshi feed dropped ({type(e).__name__}), reconnecting; orders cleared"); self.book = Book()
                for v in self.V: v.O = {True: None, False: None}
                await asyncio.sleep(0.5)
        held = [v for v in self.V if v.pos]; self.settling = m["ticker"]
        for v in self.V: v.O = {True: None, False: None}
        if held:
            yes = await self.result(m)
            for v in held: v.settle(time.time(), yes)
        log(f"WINDOW {m['ticker'][-15:]} over | {self.score()} | jumps dodged {self.jumps}"); self.m = None
    async def run(self):
        self.sec = open(os.path.join(os.environ.get("BTCM_DIR", os.path.join(HERE, "data")), SECONDS), "a")
        asyncio.create_task(run_brti(self.r, self.feed)); asyncio.create_task(self.coinbase()); asyncio.create_task(self.history())
        log(f"BTC maker starting on PAPER, 1 contract, {len(VERSIONS)} versions side by side")
        while True:
            m = await asyncio.to_thread(self.r.current_btc15_market)
            if m and iso_ts(m["close_time"]) - time.time() > 15: await self.window(m)
            else: await asyncio.sleep(1)

def report():
    R = list(csv.DictReader(open(CSV))) if os.path.exists(CSV) else []
    for n in list(VERSIONS) + OLD:
        X = [r for r in R if r["version"] == n]; P = [float(r["pnl_c"]) for r in X]; H = collections.Counter(r["how"] for r in X)
        print(f"{n:11s} {len(P):4d} round trips, {sum(p > 0 for p in P)} won, total {sum(P):+.1f}c ({sum(P) / len(P) if P else 0:+.2f}c each), fees {sum(float(r['fee_c']) for r in X):.1f}c, windows {len({r['ticker'] for r in X})}, ended by {dict(H)}")

if __name__ == "__main__":
    if "--report" in sys.argv: report(); sys.exit()
    try: asyncio.run(Maker(KalshiREST(), Feed()).run())
    except BaseException as e: log(f"MAKER STOPPED: {type(e).__name__} {str(e)[:200]}"); raise
