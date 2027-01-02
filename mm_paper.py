"""Market maker on paper: the live Kalshi feed (mm_feed.py) + the user's math (mm_math.py). No order is ever sent.

Each window, as the user laid it out:
  1. first 15 seconds: new market and price to beat, holding set to 0, prices warm up, no quotes
  2. fair value at every BTC tick (Coinbase, lined up with BRTI, and BRTI itself)
  3. one post-only bid on Yes and one on No, HALF_SPREAD under fair, together 98c or less
     and never a price that would make a pair with what we hold cost more than PAIR_MAX
  4. every fill moves both bids; MAX_INVENTORY stops a side; a JUMP_PAUSE move in 1 second pulls both for PAUSE_S
  5. CUTOFF seconds left: pull both, sell leftovers priced 20-80c, let the rest settle
Paper fills are made as hard as real ones:
an order reaches Kalshi LAT seconds late and waits behind everyone already at its price; a canceled order can still fill until the cancel
lands; a new order waits until the old one on its side is gone. A quote that would trade at once is held back, because we only make.

  python3 mm_paper.py [--windows N] [--caps 10,30]     several caps run side by side on the same prices, each with its own holding     |     python3 mm_paper.py --report
"""
import asyncio, csv, math, os, sys, time
from collections import deque
from mm_feed import Feed, log
from mm_coinbase import Coinbase
from mm_math import calc_realized_vol, calc_fair_yes_cents, generate_quotes

SIZE, MAX_INVENTORY, HALF_SPREAD, JUMP_PAUSE, CUTOFF = 10, 30, 2.0, 40.0, 90.0
WARMUP, PAUSE_S, FLIP = 15.0, 2.0, (20.0, 80.0)
PAIR_MAX = 98.0       # Yes + No, in cents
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
    def __init__(self, feed, cb=None, cap=MAX_INVENTORY): self.cap = cap; self.cb = cb; self.fee = 0.0; self.paid = 0.0; self.sold = 0.0; self.pause = 0.0; self.jumps = 0; self.flat = None; self.spot = None; self.f = feed; self.px = deque(maxlen=VOL_S + 1); self.fast = deque(); self.O = {True: None, False: None}; self.pos = 0; self.cash = 0.0; self.fills = []; self.last = {}; self.q = None; self.vol = 0.60; self.final = []; self.held = 0; self.ticks = 0; self.sec = None; self.top = 0; self.born = time.time()
    # ---- paper exchange
    def crosses(self, o):
        b, a = self.f.book.best(); return (a is not None and a[0] <= o.at) if o.yes else (b is not None and b[0] >= o.at)
    def fill(self, o, n, now, why):
        n = min(n, o.n); o.n -= n
        if n < 0.005: return
        h, d = self.pos, n if o.yes else -n; new = round(h + d, 2)                  # paid: average price of what we hold now, on its own side
        if new == 0: self.paid = 0.0
        elif h * d >= 0: self.paid = (abs(h) * self.paid + n * o.px) / (abs(h) + n)
        elif h * new < 0: self.paid = float(o.px)
        self.pos = new; self.cash += -n * o.px if o.yes else n * (100 - o.px); self.top = max(self.top, abs(self.pos)); self.fills.append((now, o.yes, o.px, n)); b, a = self.f.book.best(); mid = (b[0] + a[0]) / 2 if b and a else None
        save(FILLS, dict(cap=self.cap, time=time.strftime("%FT%TZ", time.gmtime(now)), market=self.f.ticker, side="yes" if o.yes else "no", price=o.px, n=round(n, 2), fair=self.q.fair_yes if self.q else "", kalshi_mid=mid, left=round(self.f.left), pos=round(self.pos, 2), why=why))
        log(f"PAPER cap {self.cap}: bought {n:g} {'Yes' if o.yes else 'No'} at {o.px}c, holding {self.pos:+g} Yes")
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
    def limit(self, y, px):
        """a bid on the side that would pair off what we hold is held down so the pair costs PAIR_MAX at most"""
        if px is None or self.pos == 0 or y == (self.pos > 0): return px
        px = min(px, math.floor(PAIR_MAX - self.paid + 1e-9)); return px if px >= 1 else None
    def want(self, y, px, n, now):
        o = self.O[y]
        if o and o.dead_at is None and (px is None or o.px != px or o.n > n + 0.005): o.dead_at = now + LAT
        if o is None and px is not None and n > 0:
            new = Order(y, px, n, now)
            if self.crosses(new): self.held += 1
            else: self.O[y] = new
    def think(self, now):
        f = self.f
        if not f.good() or f.left > 900 - WARMUP or (self.cb and not self.warm(now)): self.q = None; self.want(True, None, 0, now); self.want(False, None, 0, now); return
        x = (self.cb.price(now) if self.cb else None) or f.btc; self.spot = x; self.fast.append((now, x))
        while len(self.fast) > 1 and self.fast[1][0] <= now - 1: self.fast.popleft()                # the first one left is the price 1 second ago
        jump = x - self.fast[0][1]
        if abs(jump) >= JUMP_PAUSE:
            if now >= self.pause: self.jumps += 1
            self.pause = now + PAUSE_S
        self.q = q = generate_quotes(x, f.strike, f.left, self.vol, round(self.pos), min(SIZE, self.cap), self.cap, HALF_SPREAD, cutoff_seconds=CUTOFF, spot_1s_jump=jump, max_1s_jump=JUMP_PAUSE, final_minute_prints=self.final or None); self.ticks += 1
        if now < self.pause: self.want(True, None, 0, now); self.want(False, None, 0, now); return
        self.want(True, self.limit(True, q.yes_bid), q.yes_size, now); self.want(False, self.limit(False, q.no_bid), q.no_size, now)
    def warm(self, now):
        """Coinbase has lined up with BRTI; if it is down, BRTI carries on alone after the warm-up"""
        return self.cb.ready(now) or self.f.left < 900 - 2 * WARMUP and now - self.born > WARMUP
    def cutoff(self, now):
        """90 seconds left and both orders gone: sell what is still a coin flip into Kalshi's book as a taker, once"""
        f = self.f
        if self.flat == "done" or not f.m or not 0 < f.left <= CUTOFF or not f.good() or any(self.O.values()): return
        if self.flat is None: self.flat = now + LAT; return
        if now < self.flat: return
        self.flat = "done"; b, a = f.book.best(); mid = (b[0] + a[0]) / 2
        if abs(self.pos) < 0.005: return
        if not FLIP[0] <= mid <= FLIP[1]: log(f"PAPER cap {self.cap} cutoff: keeping {self.pos:+g} Yes to settle, Kalshi {mid:g}c"); return
        n = left = abs(self.pos); got = 0.0
        for px, size in (sorted(f.book.bids.items(), reverse=True) if self.pos > 0 else sorted(f.book.asks.items())):
            k = min(left, size); left -= k; got += k * px; self.fee += 7 * px / 100 * (1 - px / 100) * k
            if left < 0.005: break
        d = 1 if self.pos > 0 else -1; self.cash += d * got; self.sold += n - left; log(f"PAPER cap {self.cap} cutoff: sold {n - left:g} {'Yes' if d > 0 else 'No'} near {got / (n - left) if d > 0 else 100 - got / (n - left):.1f}c, coin flip"); self.pos = round(d * left, 2)
    def on_coinbase(self): now = time.time(); self.advance(now); self.think(now)
    def on_price(self, p):
        now, ms = time.time(), self.f.btc_ms
        if ms // 1000 != self.sec:                                     # one price a second for volatility and the last minute's average
            self.sec = ms // 1000; self.px.append(p); self.vol = calc_realized_vol(self.px)
            if self.f.m and -1 < self.f.left <= 60 and len(self.final) < 60: self.final.append(p)
        self.advance(now); self.think(now)
    def new_window(self): self.O = {True: None, False: None}; self.pos = 0; self.cash = 0.0; self.fills = []; self.final = []; self.q = None; self.held = self.ticks = self.top = self.jumps = 0; self.fee = self.sold = self.paid = 0.0; self.flat = None
    def line(self):
        f = self.f
        if not f.m: return "waiting for a window"
        b, a = f.book.best(); k = f"Kalshi {b[0]:g}/{a[0]:g}" if b and a else "Kalshi --"; w = " ".join(f"{'Yes' if y else 'No'} {o.px}c x{o.n:g}" for y, o in self.O.items() if o) or "nothing"
        return f"{f.left:4.0f}s left | {k} | our fair {self.q.fair_yes if self.q else '--'} | BTC {f.btc or 0:,.2f} ({(f.btc or 0) - f.strike:+.2f}) with Coinbase {(self.spot or f.btc or 0) - f.strike:+.2f} vol {100 * self.vol:.0f}% | waiting {w} | holding {self.pos:+g} Yes{f' paid {self.paid:.1f}c' if self.pos else ''}, fills {len(self.fills)}, held back {self.held} | {f.delay or 0:.0f} ms behind"

async def settle(rest, t, cap, pos, cash, fills, held, top, fee, sold, jumps):
    """reads which side won from Kalshi, then books the window"""
    for _ in range(200):
        try: r = (await asyncio.to_thread(rest._get, f"/markets/{t}"))["market"].get("result")
        except Exception: r = None
        if r in ("yes", "no"): break
        await asyncio.sleep(3)
    else: log(f"PAPER no result for {t}"); return
    pnl = cash + (100 * pos if r == "yes" else 0); n = sum(x[3] for x in fills); Y = [x for x in fills if x[1]]; N = [x for x in fills if not x[1]]; avg = lambda L: sum(x[2] * x[3] for x in L) / max(sum(x[3] for x in L), 0.01)
    pairs = min(sum(x[3] for x in Y), sum(x[3] for x in N)); pair = avg(Y) + avg(N) if pairs else 0.0
    save(WINS, dict(cap=cap, market=t, result=r, fills=len(fills), contracts=round(n, 2), left_holding=round(pos, 2), most_held=round(top, 2), held_back=held, pairs=round(pairs, 2), pair_cost=round(pair, 1), sold_at_cutoff=round(sold, 2), jumps=jumps, fee_c=round(fee, 1), pnl_c=round(pnl, 1))); log(f"PAPER cap {cap} WINDOW {t[-15:]} finished {r}: {len(fills)} fills, {n:g} contracts, {pairs:g} pairs costing {pair:.1f}c each, sold {sold:g} at the cutoff, settled {pos:+g} Yes, {jumps} jump pauses, {pnl:+.0f}c before fees, {pnl - fee:+.0f}c after")

async def main():
    f = Feed(); cb = Coinbase(log); caps = [int(x) for x in sys.argv[sys.argv.index("--caps") + 1].split(",")] if "--caps" in sys.argv else [MAX_INVENTORY]; Ms = [Maker(f, cb, c) for c in caps]
    def coinbase_tick():
        for M in Ms: M.on_coinbase()
    def brti_tick(p):
        cb.brti(p, time.time())
        for M in Ms: M.on_price(p)
    cb.on_tick = coinbase_tick; cbt = asyncio.create_task(cb.run()); f.on_btc = brti_tick; windows = int(sys.argv[sys.argv.index("--windows") + 1]) if "--windows" in sys.argv else 10 ** 9; plain = f.on; jobs = []; state = dict(t=None, n=0)
    def on(d, now=None):
        now = now or time.time(); plain(d, now); t, m = d.get("type"), d.get("msg") or {}
        if m.get("market_ticker") != f.ticker or f.ticker != state["t"]: return
        for M in Ms:
            k = len(M.fills)
            if t == "trade": M.advance(now); M.on_trade(round(100 * float(m["yes_price_dollars"]), 2), float(m["count_fp"]), m["taker_side"], now)
            elif t in ("orderbook_delta", "orderbook_snapshot") and f.book.ready: M.advance(now); M.on_book(now)
            if len(M.fills) != k: M.advance(now); M.think(now)
    f.on = on; task = asyncio.create_task(f.run()); tick = 0
    with open(os.path.join(DATA, "mm_paper_seconds.log"), "a") as sec:
        while True:
            await asyncio.sleep(0.02)
            if task.done(): task.result()
            if cbt.done(): cbt.result()
            if state["t"] and (f.ticker != state["t"] or f.left <= 0):
                for M in Ms: jobs.append(asyncio.create_task(settle(f.rest, state["t"], M.cap, M.pos, M.cash, M.fills, M.held, M.top, M.fee, M.sold, M.jumps))); M.new_window()
                state["t"] = None; state["n"] += 1
                if state["n"] >= windows: await asyncio.gather(*jobs); return
            if f.m and f.left > 0 and state["t"] is None: [M.new_window() for M in Ms]; state["t"] = f.ticker
            for M in Ms: M.advance(time.time()); M.cutoff(time.time())
            if int(time.time()) != tick: tick = int(time.time()); [print(time.strftime("%H:%M:%S", time.gmtime()), f"cap {M.cap} |", M.line(), file=sec) for M in Ms]; sec.flush()

def report():
    A = list(csv.DictReader(open(WINS))) if os.path.exists(WINS) else []
    if not A: print("no finished paper windows yet")
    for cap in sorted({w["cap"] for w in A}, key=int): print(f"--- cap {cap}"); report_cap([w for w in A if w["cap"] == cap])
def report_cap(W):
    p = [float(w["pnl_c"]) for w in W]; n = sum(float(w["contracts"]) for w in W); print(f"{len(W)} windows, {sum(x > 0 for x in p)} up, {n:g} contracts, {sum(p):+.0f}c before fees, {sum(p) - sum(float(w["fee_c"]) for w in W):+.0f}c after ({sum(p) / max(n, 1):+.2f}c a contract)")
    for w in W[-8:]: print(w["market"][-15:], w["result"], w["contracts"], "contracts,", w["pairs"], "pairs at", w["pair_cost"] + "c, sold at cutoff", w["sold_at_cutoff"], "settled", w["left_holding"], f"{float(w['pnl_c']):+.0f}c")
if __name__ == "__main__":
    if "--report" in sys.argv: report()
    else:
        try: asyncio.run(main())
        except KeyboardInterrupt: pass
