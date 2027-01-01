"""Kalshi KXBTC15M, buy once and hold to settlement. PAPER ONLY: this file never builds the order sender, so it cannot place an order.

One buy per window, 1 contract, no stop and no target. What may be bought:
  side   the favorite (over 50c on Kalshi), only while Kalshi has it under our fair value (by our benchmark and by the futures both).
         With FAVORITE off, whichever side is under fair value.
         With BTC_SIDE on, only if BTC is also on that side of the price to beat
  when   from 1 minute into the window until 2 minutes before the end, price 10c to 90c
Two traders follow the same rule side by side, to see which way of getting in is better:
  wait   a waiting limit order EDGE_C under fair value, moved with it, no fee. Fills are strict: it counts LAT after it is sent, stands behind everything
         shown at its price, and fills only when real trades use up that line or go through it
  now    buys at the asking price, with the fee, when the side is EDGE_C under fair value
Fair value is btc_take_live.py's. On 3,408 past windows the favorite, 2c or more under fair value and bought at the asking price: +2.3c (+-0.9) a trade before the
fee, in 76% of windows, +1.3c with a 40c stop. Either side: +1.4c and -0.1c.
usage: python3 btc_hold.py [--minutes N] | --report
"""
import asyncio, json, math, os, sys, time, types
import btc_maker as O
import btc_mm as M
import btc_mm_live as B
from btc_maker import EPS, HI, LO, LAT, log
from btc_take_live import TakeMM, usual_move, worth
from btc_value import Feed, fee_c
from kalshi_client import KalshiREST

BETS = os.path.join(B.HERE, "data", "btchold_bets.json"); EDGE_C, FIRST_S, LAST_S, BTC_SIDE, FAVORITE = 2.0, 840, 120, False, True

def load(): return json.load(open(BETS)) if os.path.exists(BETS) else []
def save(X):
    with open(BETS + ".new", "w") as f: json.dump(X, f, indent=0)
    os.replace(BETS + ".new", BETS)

def cheap(low, high, mid):
    """1 = Yes is under our fair value at Kalshi's middle price, -1 = No is, 0 = neither or our two prices disagree"""
    d = 1 if low > mid + EPS and (not BTC_SIDE or low > 50 + EPS) else -1 if high < mid - EPS and (not BTC_SIDE or high < 50 - EPS) else 0
    return d if not FAVORITE or d * (mid - 50) > EPS else 0

def want(low, high, bb, ba, left):
    """the one waiting order the rule asks for: (buy Yes?, price in Yes cents), or None. Selling Yes is buying No"""
    if None in (low, high, bb, ba) or not LAST_S <= left <= FIRST_S: return None
    d = cheap(low, high, (bb + ba) / 2)
    if d > 0: w = float(min(math.floor(low - EDGE_C + EPS), math.ceil(ba - EPS) - 1)); return (True, w) if LO <= w <= HI else None
    if d < 0: w = float(max(math.ceil(high + EDGE_C - EPS), math.floor(bb + EPS) + 1)); return (False, w) if LO <= 100 - w <= HI else None

def stale(o, w):
    """is the waiting order o wrong for the wanted one w: wrong side, closer to fair value than allowed, or more than 1c away"""
    return w is None or w[0] != o.buy or (o.px > w[1] + EPS if o.buy else o.px < w[1] - EPS) or abs(o.px - w[1]) > 1 + EPS

class Trader(O.Version):
    """keeps at most one order and makes at most one buy per window"""
    def __init__(self, name, bets): super().__init__(name, 0, 0, None); self.bets = bets; self.t = None; self.fair = None; self.left = 0; self.due = None; self.in_ = False
    def window(self, t): self.t, self.O, self.due = t, {True: None, False: None}, None; self.in_ = any(b["ticker"] == t and b["who"] == self.name for b in self.bets)
    def fill(self, now, d, px, fee, how):
        if self.in_: return
        self.in_ = True; self.O = {True: None, False: None}; paid = px if d > 0 else 100 - px
        self.bets.append(dict(at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)), ticker=self.t, who=self.name, side="yes" if d > 0 else "no", paid=round(paid, 2), fee=round(fee, 2), fair=round(self.fair if d > 0 else 100 - self.fair, 1), left=round(self.left), won=None)); save(self.bets)
        log(f"BUY {self.name}: {'Yes' if d > 0 else 'No'} at {paid:.0f}c, fair {self.bets[-1]['fair']:.1f}c, {self.left:.0f}s left, holding to the end")
    def think(self, now, fair, low, high, book, quiet, left):
        bb, ba = book.best(); self.wake(now, book)
        if fair is not None: self.fair, self.left = fair, left
        if self.in_: return
        side = 0
        if fair is not None and not quiet and bb is not None and ba is not None and LAST_S <= left <= FIRST_S:
            mid = (bb + ba) / 2; side = cheap(low, high, mid)
        if self.name == "now":
            if self.due:
                at, d, lim = self.due
                if now < at: return
                self.due = None; px = ba if d > 0 else bb
                if px is not None and d * (px - lim) <= EPS: self.fill(now, d, px, fee_c(px), "took it")
            elif side and (low - mid if side > 0 else mid - high) >= EDGE_C - EPS:
                px = ba if side > 0 else bb
                if LO <= (px if side > 0 else 100 - px) <= HI: self.due = (now + LAT, side, px + side)          # up to 1c worse by the time it arrives
            return
        w = None if fair is None or quiet else want(low, high, bb, ba, left)
        for buy, o in self.O.items():
            if o and o.dead_at is None and stale(o, w): self.cancel(buy, now)
        if w and not any(self.O.values()): self.O[w[0]] = O.Order(w[0], w[1], now)

class HoldMM(TakeMM):
    PULL = True
    def __init__(self, rest, feed, weights):
        self.seed()
        B.LiveMM.__init__(self, rest, feed, weights, types.SimpleNamespace(push=0.0)); self.bets = load(); self.T = [Trader(n, self.bets) for n in ("wait", "now")]
        self.fgap, self.fat, self.fh, self.vat, self.vol, self.said = None, 0.0, O.collections.deque(), 0, None, 0.0; self.flog = open(os.path.join(B.HERE, "data", "btchold_fair.log"), "a")
    def on_msg(self, d, now):
        super().on_msg(d, now); t, m = d.get("type"), d.get("msg", {})
        if t == "orderbook_delta":
            buy = m["side"] == "yes"; p = 100 * float(m["price_dollars"]); k = round(p if buy else 100 - p, 2)
            for v in self.T: v.shown(buy, k, (self.book.b if buy else self.book.a).get(k, 0.0))
        elif t == "trade":
            for v in self.T: v.wake(now, self.book); v.trade(now, round(100 * float(m["yes_price_dollars"]), 2), float(m["count_fp"]), m["taker_side"] == "yes")
    def think(self, now):
        M.MM.think(self, now); st, us, fu, left = self.feed.stats(), self.btc(now), self.futures_btc(now), self.close - now; px = (us + fu) / 2 if us and fu else us
        if int(self.feed.ts) != self.vat: self.vat = int(self.feed.ts); self.vol = self.pulled(usual_move(dict(self.feed.P), self.vat))
        F = [worth(x, self.vol, self.K, left) for x in (px, us, fu or us)] if st and self.vol and px and left > 60 else None
        f, lo, hi = (F[0], min(F), max(F)) if F else (None, None, None)
        if F: self.kalshi_look(px, left)
        for v in self.T: v.think(now, f, lo, hi, self.book, bool(self.late) or not self.book.ready, left)
        if F and now - self.said >= 1 and self.book.ready:
            self.said = now; bb, ba = self.book.best(); o = [x for x in self.T[0].O.values() if x]; w = f"{'Yes' if o[0].buy else 'No'} at {o[0].px if o[0].buy else 100 - o[0].px:.0f}c" if o else "nothing"
            print(time.strftime("%H:%M:%S", time.gmtime(now)), f"{left:.0f}s left | fair Yes {f:.1f} No {100 - f:.1f} ({lo:.1f} to {hi:.1f}) | market {bb}/{ba} | BTC {px - self.K:+.1f} from the price to beat | usual move ${self.vol:.1f} | waiting: {w} | bought: {', '.join(v.name for v in self.T if v.in_) or 'nothing'}", file=self.flog, flush=True)
    def score(self): return " | ".join(line(n, self.bets) for n in ("wait", "now"))
    async def window(self, m):
        for v in self.T: v.window(m["ticker"])
        log(f"window {m['ticker'][-15:]}, price to beat {m['floor_strike']}"); await O.Maker.window(self, m)
    async def settler(self):
        while True:
            for t in {b["ticker"] for b in self.bets if b["won"] is None and b["ticker"] != (self.m or {}).get("ticker")}:
                try: x = (await asyncio.to_thread(self.r._get, "/markets/" + t, {}))["market"].get("result")
                except Exception as e: log(f"result of {t[-15:]} not read ({type(e).__name__}), trying again"); continue
                if x not in ("yes", "no"): continue
                for b in self.bets:
                    if b["ticker"] == t and b["won"] is None: b["won"] = b["side"] == x; log(f"RESULT {b['who']}: {b['side'].capitalize()} at {b['paid']:.0f}c {'WON' if b['won'] else 'LOST'} {net(b):+.2f}c")
                save(self.bets); log("SCORE " + self.score())
            await asyncio.sleep(3)
    async def go(self, minutes):
        a = [asyncio.create_task(self.run()), asyncio.create_task(self.settler())]; await asyncio.wait(a, timeout=60 * minutes, return_when=asyncio.FIRST_COMPLETED)
        for x in a:
            if x.done(): x.result()

def net(b): return (100 if b["won"] else 0) - b["paid"] - b["fee"]
def line(n, X):
    D = [b for b in X if b["who"] == n and b["won"] is not None]; g = sum(net(b) for b in D); k = len(D)
    return f"{n}: {k} done, {sum(b['won'] for b in D)} won" + (f", paid {sum(b['paid'] for b in D) / k:.0f}c on average, {g + sum(b['fee'] for b in D):+.1f}c before fees, {g:+.1f}c after" if k else "")

def main():
    O.THINK_S = 0.02; O.SECONDS = "btchold_seconds.log"; B.log = lambda s: log(s.replace("LIVE ", ""))
    mm = HoldMM(KalshiREST(), Feed(), json.load(open(M.WEIGHTS))); log("HOLD TO SETTLEMENT starting on PAPER, 1 contract, one buy per window")
    try: asyncio.run(mm.go(float(sys.argv[sys.argv.index("--minutes") + 1]) if "--minutes" in sys.argv else 115)); log("PAPER STOPPED: time is up")
    except BaseException as e: log(f"PAPER STOPPED: {type(e).__name__} {str(e)[:200]}")
    os._exit(0)

def report():
    X = load()
    for n in ("wait", "now"): print(line(n, X))
    for b in X: print("  ", b["at"][5:16], b["who"], b["side"], f"paid {b['paid']:.0f}c fair {b['fair']}c {b['left']}s left", "waiting for the result" if b["won"] is None else f"{'won' if b['won'] else 'lost'} {net(b):+.2f}c")

if __name__ == "__main__": report() if "--report" in sys.argv else main()
