"""REAL MONEY, Kalshi KXBTC15M: buy once, then a 40c stop or settlement, 1 contract. The rule is btc_hold.want(): one waiting limit order (post-only, no fee) per
window, on the favorite, 2c or more under our fair value, from 1 minute in until 2 minutes before the end. Once it
fills: a market sell if it can only be sold DROP_C or more under what was paid (a jump can go past that), else Kalshi pays 100c or 0c (TAKE_ON: also a sell at 90c). Never a second buy in the same window.
Limits and safety are btc_mm_live.py's: the session stop is the user's loss limit, cash floor $2.00, halt + STOP_TRADING on anything unexpected. Turning the bot off in the middle
of a window, or a halt, sells what it holds at the market.
usage: python3 btc_hold_live.py --live [--windows N] [--now] | --loss-limit CENTS | --report
"""
import asyncio, csv, json, math, os, sys, time
import btc_maker as O
import btc_mm as M
import btc_mm_live as B
import btc_hold as H
from btc_maker import EPS, log
from btc_take_live import Finished, TakeMM, Taker, arm
from btc_value import Feed, STOP

CSV = os.path.join(B.HERE, "data", "btchold_live.csv"); QUOTE_S, PAID_S = 30, 300; LIMIT = os.path.join(B.HERE, "data", "btchold_limit.json")
STOP_ON, TAKE_ON, DROP_C, TAKE_C, QUIT_S = True, False, 40.0, 90, 5      # the user's rule: a stop DROP_C under what was paid, else hold to settlement. TAKE_ON: also a waiting sell at TAKE_C. No selling in the last QUIT_S

class Holder(Taker):
    """one buy per window; then a waiting sell at TAKE_C, a market sell if it drops DROP_C, or settlement"""
    def __init__(self, net): super().__init__(net); self.bought = None                                    # the window we already bought in: no second buy, not even after a stop
    def change(self, d, px, fee, how): self.bought = self.t; super().change(d, px, fee, how)
    def stop(self, now, book, left):
        bb, ba = self.best = book.best(); d = 1 if self.pos > 0 else -1; px = bb if d > 0 else ba
        if not STOP_ON or abs(self.pos) < 0.005 or self.exiting or self.dead or px is None or left < QUIT_S or now < self.retry_exit or d * (px - self.cost) > -DROP_C + EPS: return
        self.exiting = True; self.go(self.take("stop", self.t))
    def think(self, now, mid, sig, speed, book, quiet, left):
        bb, ba = self.best = book.best(); self.left = left
        if self.dead: self.drop(True); self.drop(False); return
        self.stop(now, book, left)
        if self.exiting: return
        held = abs(self.pos) >= 0.005; d = 1 if self.pos > 0 else -1
        w = H.want(self.low, self.high, bb, ba, left) if self.armed and not quiet and self.fills_ok and self.fair is not None else None
        for buy in (True, False):
            o = self.S[buy]
            if o and not o.want_cancel and not getattr(o, "out", False) and (H.stale(o, w) or now - o.at > QUOTE_S - 5): self.drop(buy)
        if w and self.bought != self.t and not held and not any(self.S.values()) and now >= self.next_at[w[0]]:
            B.EXPIRE_S = QUOTE_S; self.S[w[0]] = o = B.Ord(w[0], w[1], B.SIZE, now); self.next_at[w[0]] = now + B.GAP_S; self.go(self.place(o, self.t))
        if not TAKE_ON or not held or self.S[d > 0]: return                                                              # nothing held, or the rest of the buy is still waiting
        buy = d < 0; o = self.S[buy]; q = round(abs(self.pos), 2); paid = self.cost if d > 0 else 100 - self.cost; top = bb if d > 0 else None if ba is None else 100 - ba
        x = float(max(TAKE_C, math.ceil(paid + 3 - EPS), math.floor(top or 0) + 1)); px = x if d > 0 else 100 - x      # already over it: wait one tick better
        if o is None:
            if x <= 99 and left > 20 and now >= self.next_at[buy]:
                B.EXPIRE_S = int(left) - 10; self.S[buy] = o = B.Ord(buy, px, q, now); o.out = True; self.next_at[buy] = now + B.GAP_S; self.go(self.place(o, self.t)); log(f"LIVE waiting to sell {'Yes' if d > 0 else 'No'} at {x:.0f}c (paid {paid:.1f}c, stop at {paid - DROP_C:.1f}c)")
        elif not o.want_cancel and o.state == "resting" and (abs(o.n - o.got() - q) > 0.005 or abs(o.px - px) > 1 + EPS): self.drop(buy)

def limit():
    """the user's loss limit: where the session total shuts the bot off, in cents. Set by --loss-limit N (N cents under the total at that moment), kept until changed"""
    return json.load(open(LIMIT))["floor_c"] if os.path.exists(LIMIT) else 100 * B.SESSION_STOP

class HoldLive(TakeMM):
    PULL = True
    def think(self, now):
        super().think(now)
        if self.now_look is None and self.book.ready: self.L.left = self.close - now; self.L.stop(now, self.book, self.close - now)      # another feed is down: the stop still works
    async def window(self, m):
        L = self.L; full = B.iso_ts(m["close_time"]) - 900 >= self.t0 - LATE_S; L.armed = full
        log(f"LIVE window {m['ticker'][-15:]}: " + (f"one buy, held to the end, price to beat {m['floor_strike']}" if full else "already started, only watching; trading starts with the next one"))
        L.t, L.xi = m["ticker"], int(m.get("exchange_index") or 0); self.traded.add(m["ticker"]); await L.call(L.net.x.fund, L.xi, 1.6)
        await O.Maker.window(self, m); L.drop(True); L.drop(False)
        while any(L.S.values()): await asyncio.sleep(0.05)                                             # kill() halts if an order won't finish
        if abs(L.pos) >= 0.005:
            yes = await self.result(m); t0 = time.time()
            while m["ticker"] in await L.call(L.net.x.positions):                                     # until Kalshi has paid, so cash and position agree
                if time.time() - t0 > PAID_S: raise B.Halt(f"{m['ticker']} has a result but was not paid out")
                await asyncio.sleep(1)
            L.change(-L.pos, 100.0 if yes else 0.0, 0.0, "settled")
        else: log("LIVE sold before the end" if L.bought == m["ticker"] else "LIVE no buy this window")
        cash = await L.call(L.net.x.cash); log(f"LIVE cash ${cash:.2f} ({100 * (cash - self.cash0):+.1f}c since the start)"); L.armed = False; self.todo -= full
        if self.todo <= 0: raise Finished("the windows you asked for are over")

LATE_S = 50                     # the first buy is 1 minute in, so a start this late is still a full window
def main():
    global LATE_S
    if "--now" in sys.argv: LATE_S = 900
    O.THINK_S = 0.01; O.SECONDS = "btchold_live_seconds.log"; B.CSV = CSV; n = int(sys.argv[sys.argv.index("--windows") + 1]) if "--windows" in sys.argv else 1
    if os.path.exists(STOP): sys.exit("STOP_TRADING is on: not starting. " + open(STOP).read().strip()[-200:])
    B.SESSION_STOP = limit() / 100; log(f"LIVE loss limit: shuts off when the session total is {limit():+.1f}c or lower")
    net = B.Net(); mm = HoldLive(net.r, Feed(), json.load(open(M.WEIGHTS)), Holder(net), windows=n); why = None
    try: why = asyncio.run(mm.go_live(15 * n + 22)); arm(why); log(f"LIVE stopping: {why}")
    except Finished as e: why = str(e); arm(why); log(f"LIVE stopping: {why}")
    except BaseException as e: why = f"{type(e).__name__}: {str(e)[:200]}"; arm(why); log(f"LIVE HALT, STOP_TRADING armed: {why}")
    finally:
        if mm.cash0 is not None: mm.clean()
    log(f"HOLD STOPPED (live): {why}"); os._exit(0)

def report():
    R = list(csv.DictReader(open(CSV))) if os.path.exists(CSV) else []; p = [float(r["pnl_c"]) for r in R]
    print(f"HOLD, LIVE: {len(R)} trades, {sum(x > EPS for x in p)} won, total {sum(p):+.2f}c, fees {sum(float(r['fee_c']) for r in R):.2f}c")
    for r in R: e = float(r["entry_c"]); print("  ", r["time"][5:16], r["side"], f"paid {e if r['side'] == 'yes' else 100 - e:.0f}c", r["how"], f"{float(r['pnl_c']):+.2f}c")

if __name__ == "__main__":
    if "--loss-limit" in sys.argv:
        t = json.load(open(B.STATE))["pnl_c"] if os.path.exists(B.STATE) else 0.0; c = float(sys.argv[sys.argv.index("--loss-limit") + 1]); json.dump({"floor_c": round(t - c, 2)}, open(LIMIT, "w")); print(f"session total {t:+.2f}c, shuts off at {limit():+.2f}c")
    elif "--report" in sys.argv: report()
    elif "--live" in sys.argv: main()
    else: print(__doc__)
