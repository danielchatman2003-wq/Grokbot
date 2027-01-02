"""Kalshi BTC 15-minute market (KXBTC15M): the live feed, and nothing else. No orders are sent from here.

The BTC price is the CF Benchmarks index (BRTI) the market settles on. No exchange feeds are used.
Two Kalshi websockets, signed with the key in ~/.kalshi, both without compression:
  1. only the BTC price, so it never waits behind the busy order book (measured: about 5 ms sooner on average, and 105 ms instead of 458 at worst)
     cfbenchmarks_value_5hz  every new index price, 5 times a second
     cfbenchmarks_value      once a second, with the 60-second average that settles the market
  2. the market itself
     orderbook_delta, trade  every change to the order book and every trade
     fill, user_orders       our own fills and orders
Asked for outside the websocket: the next window's name and price to beat, and what we already hold and have waiting, once per window and after a reconnect.

  python3 mm_feed.py [--seconds N]     prints one line a second
"""
import asyncio, collections, json, sys, time
from datetime import datetime
import websockets
from kalshi_client import KalshiREST, WS_URL

def iso(s): return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
def cents(x): return round(100 * float(x), 2)
def log(s): print(time.strftime("%m-%d %H:%M:%S", time.gmtime()), s, flush=True)

class Gap(Exception): pass

class Book:
    """Yes bids and Yes asks in cents -> contracts. A No bid at p is a Yes ask at 100 - p."""
    def __init__(self): self.bids, self.asks, self.ready = {}, {}, False
    def snapshot(self, m):
        self.bids = {cents(p): float(n) for p, n in m.get("yes_dollars_fp") or []}
        self.asks = {round(100 - cents(p), 2): float(n) for p, n in m.get("no_dollars_fp") or []}; self.ready = True
    def delta(self, m):
        p = cents(m["price_dollars"]); side, k = (self.bids, p) if m["side"] == "yes" else (self.asks, round(100 - p, 2)); n = side.get(k, 0.0) + float(m["delta_fp"])
        if n > 0.005: side[k] = n
        else: side.pop(k, None)
    def best(self):
        """(price, contracts) of the best Yes bid and the best Yes ask; None where that side is empty"""
        b, a = max(self.bids, default=None), min(self.asks, default=None); return (b, self.bids[b]) if b is not None else None, (a, self.asks[a]) if a is not None else None

class Feed:
    def __init__(self):
        self.rest = KalshiREST(); self.m = None; self.book = Book(); self.btc = None; self.btc_at = 0.0; self.avg60 = None
        self.trades = collections.deque(maxlen=500); self.fills = []; self.orders = {}; self.seq = {}; self.n = 0; self.at = 0.0; self.delay = None; self.up = False; self.subs = set(); self.btc_ms = None; self.btc_late = collections.deque(maxlen=300); self.pos = 0.0; self.mine = False; self.filled = False; self.on_btc = None      # on_btc(price) is called the moment a new price lands
    @property
    def ticker(self): return self.m["ticker"] if self.m else None
    @property
    def strike(self): return float(self.m["floor_strike"]) if self.m else None
    @property
    def left(self): return iso(self.m["close_time"]) - time.time() if self.m else None
    def good(self):
        """everything here is live and fresh enough to trade on"""
        now = time.time(); b, a = self.book.best(); return bool(self.up and self.mine and self.m and self.left > 0 and self.book.ready and b and a and b[0] < a[0] and now - self.btc_at < 3 and now - self.at < 3)

    def waiting(self): return [o for o in self.orders.values() if o.get("ticker") == self.ticker and o.get("status") == "resting" and float(o["remaining_count_fp"]) > 0.005]
    def most(self):
        """the most Yes we could end up holding if every waiting buy filled, and the lowest (No is minus) if every waiting sell filled.
        Counts everything on the account in this market, orders placed by hand or by another bot too"""
        w = self.waiting(); return self.pos + sum(float(o["remaining_count_fp"]) for o in w if o["book_side"] == "bid"), self.pos - sum(float(o["remaining_count_fp"]) for o in w if o["book_side"] == "ask")
    def order(self, m):
        old = self.orders.get(m["order_id"])
        if old is None or int(m.get("last_updated_ts_ms") or 0) >= int(old.get("last_updated_ts_ms") or 0): self.orders[m["order_id"]] = m
    async def read_mine(self, t):
        """what we hold and have waiting in market t; anything the websocket said meanwhile is newer and wins"""
        for _ in range(5):
            try:
                o = (await asyncio.to_thread(self.rest._get, "/portfolio/orders", {"ticker": t, "status": "resting", "limit": 200}))["orders"]; p = await asyncio.to_thread(self.rest.position, t)
                if t != self.ticker: return
                for x in o:
                    if x["order_id"] not in self.orders: self.orders[x["order_id"]] = x
                if not self.filled: self.pos = p
                self.mine = True; return
            except Exception as e: log(f"our position not read ({type(e).__name__}), trying again"); await asyncio.sleep(0.5)
        raise RuntimeError("our position could not be read")
    def count(self, d):
        """market connection only: every message on a subscription is numbered, the answer to adding a window too. A hole means our book is wrong"""
        if d.get("seq") and "sid" in d:
            last = self.seq.get(d["sid"]); self.seq[d["sid"]] = d["seq"]
            if last is not None and d["seq"] != last + 1: raise Gap(f"message {last + 1} is missing")
    def on(self, d, now=None):
        now = now or time.time(); t, m = d.get("type"), d.get("msg") or {}; self.n += 1
        if not str(t).startswith("cfb"): self.at = now
        if t == "error": raise RuntimeError(f"Kalshi refused a subscription: {m}")
        if t == "subscribed": self.subs.add(m.get("channel")); return
        if t in ("orderbook_snapshot", "orderbook_delta", "trade") and m.get("market_ticker") != self.ticker: return      # the window before this one
        if t == "orderbook_snapshot": self.book.snapshot(m)
        elif t == "orderbook_delta":
            if self.book.ready: self.book.delta(m)
            if m.get("ts_ms"): self.delay = 1000 * now - m["ts_ms"]
        elif t == "trade": self.trades.append((now, cents(m["yes_price_dollars"]), float(m["count_fp"]), m["taker_side"]))
        elif t == "cfbenchmarks_value_5hz":
            if self.btc_ms is None or m["source_ts_ms"] > self.btc_ms:
                self.btc, self.btc_at, self.btc_ms = float(m["value_usd"]), now, m["source_ts_ms"]; self.btc_late.append(1000 * now - self.btc_ms)
                if self.on_btc: self.on_btc(self.btc)
        elif t == "cfbenchmarks_value":
            a = m.get("avg_60s_data") or {}; self.avg60 = (float(a["value"]), int(a["window_size"])) if a.get("value") else None
            v = m.get("data"); v = json.loads(v) if isinstance(v, str) else v
            if v and v.get("value") and now - self.btc_at > 0.5: self.btc, self.btc_at = float(v["value"]), now      # only if the fast channel has gone quiet
        elif t == "fill":
            self.fills.append(m)
            if m["market_ticker"] == self.ticker: self.pos = float(m["post_position_fp"]); self.filled = True
            log(f"OUR FILL {m['market_ticker']} {'bought' if m['book_side'] == 'bid' else 'sold'} {m['count_fp']} Yes at {cents(m['yes_price_dollars']):g}c, now holding {m['post_position_fp']}")
        elif t == "user_order": self.order(m)

    async def next_window(self):
        """the open market that closes soonest; asked again until Kalshi shows its price to beat"""
        while True:
            try: m = await asyncio.to_thread(self.rest.current_btc15_market)
            except Exception as e: log(f"market list not read ({type(e).__name__}), trying again"); m = None
            if m and m["ticker"] != self.ticker: return m
            await asyncio.sleep(0.5)
    async def sub(self, ws, i, **params): await ws.send(json.dumps({"id": i, "cmd": "subscribe", "params": params}))
    def connect(self): return websockets.connect(WS_URL, additional_headers=self.rest.ws_headers(), ping_interval=10, ping_timeout=10, max_queue=None, compression=None)
    async def run(self): await asyncio.gather(self.run_btc(), self.run_market())
    async def run_btc(self):
        while True:
            try:
                async with self.connect() as ws:
                    await self.sub(ws, 1, channels=["cfbenchmarks_value", "cfbenchmarks_value_5hz"], index_ids=["BRTI"]); log("BTC price connected (CF Benchmarks)")
                    while True: self.on(json.loads(await asyncio.wait_for(ws.recv(), 3)))
            except (OSError, websockets.WebSocketException, asyncio.TimeoutError) as e: log(f"BTC price dropped ({type(e).__name__}), reconnecting")
            await asyncio.sleep(0.3)
    async def run_market(self):
        """stays connected and moves to each new window by itself"""
        k = 0
        while True:
            try:
                async with self.connect() as ws:
                    self.seq, self.book, self.subs = {}, Book(), set(); on = None; finder = None; self.mine = False; reader = None; self.orders.clear()
                    await self.sub(ws, 2, channels=["fill", "user_orders"]); self.up = True; log("market connected")
                    while True:
                        if (not self.m or self.left <= 0) and finder is None: finder = asyncio.create_task(self.next_window())
                        if finder and finder.done(): self.m = finder.result(); finder = None; self.book = Book(); self.trades.clear(); log(f"WINDOW {self.ticker}, price to beat {self.strike:,.2f}, {self.left:.0f}s left")
                        if self.m and on != self.ticker: on = self.ticker; k += 1; asked = time.time(); self.pos, self.mine, self.filled = 0.0, False, False; reader = asyncio.create_task(self.read_mine(on)); await self.sub(ws, 100 + k, channels=["orderbook_delta", "trade"], market_tickers=[on])
                        if on and on == self.ticker and not self.book.ready and time.time() - asked > 3: raise Gap("no order book came")
                        if reader and reader.done(): reader.result(); reader = None
                        try: raw = await asyncio.wait_for(ws.recv(), 0.25)
                        except asyncio.TimeoutError: continue
                        d = json.loads(raw); self.count(d); self.on(d)
            except (OSError, websockets.WebSocketException, asyncio.TimeoutError, Gap) as e: log(f"market feed dropped ({type(e).__name__}: {str(e)[:80]}), reconnecting")
            finally: self.up = self.mine = False; self.book = Book()
            await asyncio.sleep(0.5)

    def line(self):
        if not self.m: return "waiting for a window"
        b, a = self.book.best(); f = lambda x: f"{x[0]:g}c x {x[1]:,.0f}" if x else "none"; no = (round(100 - a[0], 2), a[1]) if a else None; no_a = (round(100 - b[0], 2), b[1]) if b else None
        btc = f"BTC {self.btc:,.2f} ({self.btc - self.strike:+.2f})" if self.btc else "BTC --"; avg = f"60s average {self.avg60[0]:,.2f} ({self.avg60[1]} of 60)" if self.avg60 else "60s average --"; hi, lo = self.most(); us = f"holding {self.pos:g}, {len(self.waiting())} waiting, could reach {lo:g} to {hi:g}" if self.mine else "our position not read yet"; tr = [x for x in self.trades if time.time() - x[0] < 10]; y = sum(x[2] for x in tr if x[3] == "yes"); z = sum(x[2] for x in tr) - y
        return f"{self.left:4.0f}s left | Yes {f(b)} / {f(a)} | No {f(no)} / {f(no_a)} | {btc} | {avg} | {us} | last 10s bought: Yes {y:,.0f} No {z:,.0f} | {f'BTC {sorted(self.btc_late)[len(self.btc_late) // 2]:.0f} ms behind' if self.btc_late else ''} | {'GOOD' if self.good() else 'NOT READY'}"

async def main():
    f = Feed(); t = asyncio.create_task(f.run()); end = time.time() + (float(sys.argv[sys.argv.index("--seconds") + 1]) if "--seconds" in sys.argv else 1e9)
    while time.time() < end:
        await asyncio.sleep(1 - time.time() % 1)
        if t.done(): t.result()
        log(f.line())
if __name__ == "__main__":
    try: asyncio.run(main())
    except KeyboardInterrupt: pass
