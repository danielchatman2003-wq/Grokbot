"""REAL MONEY, Kalshi KXBTC15M: buy once and hold to settlement, 1 contract. The rule is btc_hold.want(): one waiting limit order (post-only, no fee) per
window, on the side BTC is on of the price to beat, 3c or more under our fair value, from 1 minute in until 2 minutes before the end. Once it fills nothing
is sold: no stop, no target, Kalshi pays 100c or 0c. A loss is the whole price paid.
Limits and safety are btc_mm_live.py's: session stop -$3.00, cash floor $2.00, halt + STOP_TRADING on anything unexpected. Turning the bot off in the middle
of a window, or a halt, sells what it holds at the market.
usage: python3 btc_hold_live.py --live [--windows N] [--now] | --report
"""
import asyncio, csv, json, os, sys, time
import btc_maker as O
import btc_mm as M
import btc_mm_live as B
import btc_hold as H
from btc_maker import EPS, log
from btc_take_live import Finished, TakeMM, Taker, arm
from btc_value import Feed, STOP

CSV = os.path.join(B.HERE, "data", "btchold_live.csv"); QUOTE_S, PAID_S = 30, 300

class Holder(Taker):
    def think(self, now, mid, sig, speed, book, quiet, left):
        bb, ba = self.best = book.best(); self.left = left; need = round(B.SIZE - abs(self.pos), 2)
        w = H.want(self.low, self.high, bb, ba, left) if self.armed and not self.dead and not quiet and self.fills_ok and self.fair is not None and need >= 0.01 else None
        if w and abs(self.pos) >= 0.005 and w[0] != (self.pos > 0): w = None                          # the rest of a half-filled buy: same side only
        for buy in (True, False):
            o = self.S[buy]
            if o and not o.want_cancel and (H.stale(o, w) or now - o.at > QUOTE_S - 5): self.drop(buy)
        if w and not any(self.S.values()) and now >= self.next_at[w[0]]:
            B.EXPIRE_S = QUOTE_S; self.S[w[0]] = o = B.Ord(w[0], w[1], need, now); self.next_at[w[0]] = now + B.GAP_S; self.go(self.place(o, self.t))

class HoldLive(TakeMM):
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
        else: log("LIVE no buy this window")
        cash = await L.call(L.net.x.cash); log(f"LIVE cash ${cash:.2f} ({100 * (cash - self.cash0):+.1f}c since the start)"); L.armed = False; self.todo -= full
        if self.todo <= 0: raise Finished("the windows you asked for are over")

LATE_S = 50                     # the first buy is 1 minute in, so a start this late is still a full window
def main():
    global LATE_S
    if "--now" in sys.argv: LATE_S = 900
    O.THINK_S = 0.01; O.SECONDS = "btchold_live_seconds.log"; B.CSV = CSV; n = int(sys.argv[sys.argv.index("--windows") + 1]) if "--windows" in sys.argv else 1
    if os.path.exists(STOP): sys.exit("STOP_TRADING is on: not starting. " + open(STOP).read().strip()[-200:])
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
    if "--report" in sys.argv: report()
    elif "--live" in sys.argv: main()
    else: print(__doc__)
