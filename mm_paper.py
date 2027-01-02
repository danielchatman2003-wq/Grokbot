"""Market maker on paper: the live Kalshi feed (mm_feed.py) + the user's math (mm_math.py). No order is ever sent.

A quote is worked out at every new BTC price (5 a second) and after every fill. Paper fills are made as hard as real ones:
an order reaches Kalshi LAT seconds late and waits behind everyone already at its price; a canceled order can still fill until the cancel
lands; a new order waits until the old one on its side is gone. A quote that would trade at once is held back, because we only make.

  python3 mm_paper.py [--windows N]     |     python3 mm_paper.py --report
"""
import asyncio, csv, os, sys, time
from collections import deque
from mm_feed import Feed, log
from mm_math import calc_realized_vol, calc_fair_yes_cents, generate_quotes

LAT = 0.05            # seconds for an order or a cancel to take effect
VOL_S = 300           # volatility comes from the last 5 minutes of one-second prices
HERE = os.path.dirname(os.path.abspath(__file__)); DATA = os.path.join(HERE, "data"); FILLS, WINS = os.path.join(DATA, "mm_paper_fills.csv"), os.path.join(DATA, "mm_paper_windows.csv")

def save(path, row):
    new = not os.path.exists(path)
    with open(path, "a", newline="") as f:
        w = csv.DictWriter(f, row)
        if new: w.writeheader()
        w.writerow(row)

class Order:
    """a waiting order. yes=True buys Yes at px; yes=False buys No at px, which is selling Yes at 100 - px"""
    def __init__(self, yes, px, n, now): self.yes, self.px, self.n, self.live_at, self.ahead, self.dead_at = yes, px, n, now + LAT, None, None
    @property
    def at(self): return float(self.px if self.yes else 100 - self.px)      # its place in the Yes book

class Maker:
    def __init__(self, feed): self.f = feed; self.px = deque(maxlen=VOL_S + 1); self.fast = deque(maxlen=12); self.O = {True: None, False: None}; self.pos = 0; self.cash = 0.0; self.fills = []; self.last = {}; self.q = None; self.vol = 0.60; self.final = []; self.held = 0; self.ticks = 0; self.sec = None; self.top = 0
    # ---- paper exchange
    def crosses(self, o):
        b, a = self.f.book.best(); return (a is not None and a[0] <= o.at) if o.yes else (b is not None and b[0] >= o.at)
    def fill(self, o, n, now, why):
        n = min(n, o.n); o.n -= n
        if n < 0.005: return
        self.pos = round(self.pos + (n if o.yes else -n), 2); self.cash += -n * o.px if o.yes else n * (100 - o.px); self.top = max(self.top, abs(self.pos)); self.fills.append((now, o.yes, o.px, n)); b, a = self.f.book.best(); mid = (b[0] + a[0]) / 2 if b and a else None
        save(FILLS, dict(time=time.strftime("%FT%TZ", time.gmtime(now)), market=self.f.ticker, side="yes" if o.yes else "no", price=o.px, n=round(n, 2), fair=self.q.fair_yes if self.q else "", kalshi_mid=mid, left=round(self.f.left), pos=round(self.pos, 2), why=why))
        log(f"PAPER bought {n:g} {'Yes' if o.yes else 'No'} at {o.px}c, holding {self.pos:+g} Yes")
    def advance(self, now):
        for y, o in self.O.items():
            if not o: continue
            if o.ahead is None and now >= o.live_at and self.f.book.ready:
                if self.crosses(o): self.held += 1; self.O[y] = None; continue      # post-only: Kalshi would refuse it
                o.ahead = (self.f.book.bids if y else self.f.book.asks).get(o.at, 0.0)
            if (o.dead_at is not None and now >= o.dead_at) or o.n < 0.005: self.O[y] = None
    def on_trade(self, px, n, taker, now):
        """taker 'no' sells into Yes bids, taker 'yes' buys from Yes asks (where our No order waits)"""
        o = self.O[taker == "no"]
        if not o or o.ahead is None: return
        if (px < o.at) if o.yes else (px > o.at): self.fill(o, o.n, now, "through")
        elif px == o.at:
            eat = n - o.ahead; o.ahead = max(0.0, o.ahead - n)
            if eat > 0: self.fill(o, eat, now, "queue")
    def on_book(self, now):
        for y, o in self.O.items():
            if not o or o.ahead is None: continue
            if self.crosses(o): self.fill(o, o.n, now, "through")
            else: o.ahead = min(o.ahead, (self.f.book.bids if y else self.f.book.asks).get(o.at, 0.0))
    # ---- quoting
    def want(self, y, px, n, now):
        o = self.O[y]
        if o and o.dead_at is None and (px is None or o.px != px or o.n > n + 0.005): o.dead_at = now + LAT
        if o is None and px is not None and n > 0:
            new = Order(y, px, n, now)
            if self.crosses(new): self.held += 1
            else: self.O[y] = new
    def think(self, now):
        f = self.f
        if not f.good(): self.q = None; self.want(True, None, 0, now); self.want(False, None, 0, now); return
        old = [p for t, p in self.fast if t <= f.btc_ms - 950]; jump = f.btc - old[-1] if old else 0.0
        self.q = q = generate_quotes(f.btc, f.strike, f.left, self.vol, round(self.pos), spot_1s_jump=jump, final_minute_prints=self.final or None); self.ticks += 1
        self.want(True, q.yes_bid, q.yes_size, now); self.want(False, q.no_bid, q.no_size, now)
    def on_price(self, p):
        now, ms = time.time(), self.f.btc_ms; self.fast.append((ms, p))
        if ms // 1000 != self.sec:                                     # one price a second for volatility and the last minute's average
            self.sec = ms // 1000; self.px.append(p); self.vol = calc_realized_vol(self.px)
            if self.f.m and -1 < self.f.left <= 60 and len(self.final) < 60: self.final.append(p)
        self.advance(now); self.think(now)
    def new_window(self): self.O = {True: None, False: None}; self.pos = 0; self.cash = 0.0; self.fills = []; self.final = []; self.q = None; self.held = self.ticks = self.top = 0
    def line(self):
        f = self.f
        if not f.m: return "waiting for a window"
        b, a = f.book.best(); k = f"Kalshi {b[0]:g}/{a[0]:g}" if b and a else "Kalshi --"; w = " ".join(f"{'Yes' if y else 'No'} {o.px}c x{o.n:g}" for y, o in self.O.items() if o) or "nothing"
        return f"{f.left:4.0f}s left | {k} | our fair {self.q.fair_yes if self.q else '--'} | BTC {f.btc or 0:,.2f} ({(f.btc or 0) - f.strike:+.2f}) vol {100 * self.vol:.0f}% | waiting {w} | holding {self.pos:+g} Yes, fills {len(self.fills)}, held back {self.held} | {f.delay or 0:.0f} ms behind"

async def settle(rest, t, pos, cash, fills, held, top):
    """reads which side won from Kalshi, then books the window"""
    for _ in range(200):
        try: r = (await asyncio.to_thread(rest._get, f"/markets/{t}"))["market"].get("result")
        except Exception: r = None
        if r in ("yes", "no"): break
        await asyncio.sleep(3)
    else: log(f"PAPER no result for {t}"); return
    pnl = cash + (100 * pos if r == "yes" else 0); n = sum(x[3] for x in fills)
    save(WINS, dict(market=t, result=r, fills=len(fills), contracts=round(n, 2), left_holding=round(pos, 2), most_held=round(top, 2), held_back=held, pnl_c=round(pnl, 1))); log(f"PAPER WINDOW {t[-15:]} finished {r}: {len(fills)} fills, {n:g} contracts, held {pos:+g} Yes at the end, {pnl:+.0f}c before fees")

async def main():
    f = Feed(); M = Maker(f); f.on_btc = M.on_price; windows = int(sys.argv[sys.argv.index("--windows") + 1]) if "--windows" in sys.argv else 10 ** 9; plain = f.on; jobs = []; state = dict(t=None, n=0)
    def on(d, now=None):
        now = now or time.time(); plain(d, now); t, m = d.get("type"), d.get("msg") or {}
        if m.get("market_ticker") != f.ticker or f.ticker != state["t"]: return
        k = len(M.fills)
        if t == "trade": M.advance(now); M.on_trade(round(100 * float(m["yes_price_dollars"]), 2), float(m["count_fp"]), m["taker_side"], now)
        elif t in ("orderbook_delta", "orderbook_snapshot") and f.book.ready: M.advance(now); M.on_book(now)
        if len(M.fills) != k: M.advance(now); M.think(now)
    f.on = on; task = asyncio.create_task(f.run()); tick = 0
    with open(os.path.join(DATA, "mm_paper_seconds.log"), "a") as sec:
        while True:
            await asyncio.sleep(0.02)
            if task.done(): task.result()
            if state["t"] and (f.ticker != state["t"] or f.left <= 0):
                jobs.append(asyncio.create_task(settle(f.rest, state["t"], M.pos, M.cash, M.fills, M.held, M.top))); state["t"] = None; state["n"] += 1; M.new_window()
                if state["n"] >= windows: await asyncio.gather(*jobs); return
            if f.m and f.left > 0 and state["t"] is None: M.new_window(); state["t"] = f.ticker
            M.advance(time.time())
            if int(time.time()) != tick: tick = int(time.time()); print(time.strftime("%H:%M:%S", time.gmtime()), M.line(), file=sec, flush=True)

def report():
    W = list(csv.DictReader(open(WINS))) if os.path.exists(WINS) else []
    if not W: print("no finished paper windows yet"); return
    p = [float(w["pnl_c"]) for w in W]; n = sum(float(w["contracts"]) for w in W); print(f"{len(W)} windows, {sum(x > 0 for x in p)} up, {n:g} contracts, {sum(p):+.0f}c before fees ({sum(p) / max(n, 1):+.2f}c a contract)")
    for w in W[-8:]: print(w["market"][-15:], w["result"], w["contracts"], "contracts, held", w["left_holding"], f"{float(w['pnl_c']):+.0f}c")
if __name__ == "__main__":
    if "--report" in sys.argv: report()
    else:
        try: asyncio.run(main())
        except KeyboardInterrupt: pass
