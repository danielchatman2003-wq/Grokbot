"""REAL MONEY, Kalshi KXBTC15M: fair value market maker, 1 contract. With MAKER on, both getting in and getting out are waiting limit orders
(post-only, no fee): a buy of Yes waits EDGE_C or more under fair and a sell of Yes (= buying No) EDGE_C or more over it, as close to the market as that
allows, and both move with fair value. Only the side that is under our fair value is bought (SIDE), so one order waits at a time. Only the stop and the end of the window sell at the market. With MAKER off it gets in by taking:

fair  the chance BTC ends over the price to beat: BTC now (half our own benchmark, half Kalshi's BTC futures, both lined up with the real index),
      how much BTC is moving (high-low range of the last minutes, updated every second, the newest count most), and the time left. On recorded data each told about half of the real index's next 1-3 seconds
in    Kalshi sells Yes EDGE_C or more under fair: take Yes. It buys Yes EDGE_C or more over fair: take No. No waiting.
      It has to be true with our benchmark alone AND with the futures alone: if one is late, the other says so. A real overshoot still passes
out   the moment it is bought, a limit sell goes up WIN_C over what we paid (fees not counted, the user handles those); it stays there
else  the price we could sell at is DROP_C under what we paid (fees not counted): sell at the market. Under 60 s left: sell at the market. No new buy in the last 90 s
Limits and safety are btc_mm_live.py's: session stop -$3.00, cash floor $2.00, halt + STOP_TRADING on anything unexpected.
Trades --windows full windows (default 1), from the start of the next one, then ends with STOP_TRADING on.
usage: python3 btc_take_live.py --live [--windows N] [--now] | --report
"""
from statistics import NormalDist
import asyncio, collections, csv, json, math, os, sys, time, uuid
import btc_maker as O
import btc_mm as M
import btc_mm_live as B
from btc_maker import EPS, HI, LO, log
from btc_value import Feed, fair_value, fee_c, STOP

CSV = os.path.join(B.HERE, "data", "btctake_live.csv"); AGAIN_S, LAST_S, FLAT_S, EDGE_C, PUSH_S, HALF_M, SIZE = 2.0, 90, 60, 3.0, 2.0, 5.0, 1.05
MAKER, QUOTE_S, SIDE, DROP_C, WIN_C = True, 30, "value", 4.0, 2.0
LATE_S = 20                     # a window counts as full if the bot started no more than this many seconds into it
class Finished(Exception): pass

class Taker(B.Live):
    def __init__(self, net): super().__init__(net); self.armed, self.buying, self.next_buy, self.gap, self.fair, self.low, self.high, self.push = False, False, 0.0, 1.0, None, None, None, 0.0
    def target(self):
        """WIN_C better than what we paid. Fees are left out on purpose: the user's call"""
        return float(min(math.ceil(self.cost + WIN_C - EPS), 99) if self.pos > 0 else max(math.floor(self.cost - WIN_C + EPS), 1))
    async def enter(self, d, t, px):
        """take 1 contract now at px or better; whatever doesn't fill at once is gone"""
        f = self.fair
        try:
            b = {"ticker": t, "client_order_id": B.TAG + str(uuid.uuid4()), "side": "bid" if d > 0 else "ask", "count": f"{B.SIZE:.2f}", "price": f"{px / 100:.4f}", "time_in_force": "immediate_or_cancel",
                 "self_trade_prevention_type": "taker_at_cross", "exchange_index": self.xi}
            try: st, r, dt = await self.call(self.net.send, "POST", "/portfolio/events/orders", b)
            except Exception as e: raise B.Halt(f"no answer to a buy ({type(e).__name__})")
            self.lat.append(dt); self.next_buy = time.time() + AGAIN_S
            if st == 429: return
            if st >= 300: raise B.Halt(f"buy rejected: {st} {json.dumps(r)[:160]}")
            self.early.pop(r["order_id"], None); k = float(r.get("fill_count") or 0)
            if k >= 0.005: self.change(d * k, 100 * float(r["average_fill_price"]), 100 * k * float(r.get("average_fee_paid") or 0), f"took {'Yes' if d > 0 else 'No'}, fair {f:.1f}c, {1000 * dt:.0f} ms")
            else: log(f"LIVE missed: the {px:.0f}c price was gone")
        finally: self.buying = False
    def allowed(self, yes):
        """which side may be bought. SIDE "value" (the user's rule): the side that is under our fair value at Kalshi's middle price, by our benchmark and by the
        futures both; if they disagree, neither. "btc": only the side BTC is on of the price to beat. "": both"""
        if SIDE == "value": bb, ba = self.best; mid = (bb + ba) / 2; return self.low > mid + EPS if yes else self.high < mid - EPS
        return SIDE != "btc" or (self.low > 50 + EPS if yes else self.high < 50 - EPS)
    def quote(self, now, bb, ba, quiet, left):
        """holding nothing: keep one waiting buy and one waiting sell around fair value"""
        on = self.armed and not quiet and self.fills_ok and LAST_S < left <= 899 and self.fair is not None; self.gap = max(1.0, ba - bb)
        for buy in (True, False):
            w, o = None, self.S[buy]
            if on:
                w = float(min(math.floor(self.low - EDGE_C + EPS), math.ceil(ba - EPS) - 1) if buy else max(math.ceil(self.high + EDGE_C - EPS), math.floor(bb + EPS) + 1))
                if not LO <= (w if buy else 100 - w) <= HI or not self.allowed(buy): w = None
            if o is None:
                if w is not None and now >= self.next_at[buy] and now >= self.next_buy: B.EXPIRE_S = QUOTE_S; self.S[buy] = o = B.Ord(buy, w, B.SIZE, now); self.next_at[buy] = now + B.GAP_S; self.go(self.place(o, self.t))
            elif not o.want_cancel and (w is None or (o.px > w + EPS if buy else o.px < w - EPS) or abs(o.px - w) > 1 + EPS or now - o.at > QUOTE_S - 5): self.drop(buy)      # too eager, too far, or about to expire
    def think(self, now, mid, sig, speed, book, quiet, left):
        bb, ba = self.best = book.best(); self.left = left
        if self.dead: self.drop(True); self.drop(False); return
        if self.exiting or self.buying or bb is None or ba is None: return
        if abs(self.pos) >= 0.005:
            self.next_buy = now + AGAIN_S; self.drop(self.pos > 0)                                            # the rest of a half-filled buy
            d = 1 if self.pos > 0 else -1; px = bb if d > 0 else ba; buy = d < 0; o = self.S[buy]; q = abs(self.pos)
            why = "stop" if d * (px - self.cost) <= -DROP_C + EPS else "end of window" if left < FLAT_S else ""
            if why:
                if now >= self.retry_exit: self.exiting = True; self.go(self.take(why, self.t))
                return
            w = self.target()
            if o is None and now >= self.next_at[buy]:
                w = max(w, math.floor(bb) + 1.0) if d > 0 else min(w, math.ceil(ba) - 1.0)                # already past it: wait one tick better, never pay to get out with a profit
                if 1 <= w <= 99: B.EXPIRE_S = int(left) - 10; self.S[buy] = o = B.Ord(buy, w, round(q, 2), now); self.next_at[buy] = now + B.GAP_S; self.go(self.place(o, self.t)); log(f"LIVE limit {'sell' if d > 0 else 'buy back'} up at {w:.0f}c (cost {self.cost:.1f}c, fee {self.efee:.2f}c)")
            elif o and not o.want_cancel and (d * (o.px - w) < -EPS or d * (o.px - w) > 1 + EPS and d * (px - o.px) < -1 or abs(o.n - o.got() - q) > 0.005 and o.state == "resting"): self.drop(buy)
            return
        if MAKER: self.quote(now, bb, ba, quiet, left); return
        if any(self.S.values()): self.drop(True); self.drop(False); return
        if not self.armed or quiet or not self.fills_ok or now < self.next_buy or not LAST_S < left <= 899 or self.fair is None: return
        lo, hi = self.low, self.high                                                                  # Yes's worth by the lower and the higher of the two
        d = 1 if lo - ba >= EDGE_C - EPS else -1 if bb - hi >= EDGE_C - EPS else 0; px = ba if d > 0 else bb
        if not d or not LO <= px <= HI or not self.allowed(d > 0): return
        lim = min(px + 1, math.floor(lo - EDGE_C + EPS)) if d > 0 else max(px - 1, math.ceil(hi + EDGE_C - EPS))      # up to 1c worse, while it still has the edge
        self.buying = True; self.gap = max(1.0, ba - bb); self.go(self.enter(d, self.t, float(max(lim, px) if d > 0 else min(lim, px))))

def usual_move(P, t):
    """live volatility, new every second: dollars BTC's next-minute average usually lands from now. Takes the high-low range of each of the last 30 minutes
    (counted back from this second); a minute's weight halves every HALF_M minutes. SIZE: 1.05 was closer than 1.15 to how
    3,400 past windows really finished, in the older and the newest ones both; too high makes the losing side look cheap. P = {second: price}; None = too many holes"""
    v = w = n = 0.0
    for j in range(30):
        q = [P[s] for s in range(t - 60 * (j + 1), t - 60 * j + 1) if s in P]
        if len(q) >= 50: k = 0.5 ** (j / HALF_M); v += k * (max(q) - min(q)) ** 2 / (240 * math.log(2)); w += k; n += j < 6
    return math.sqrt(20 * max(SIZE ** 2 * v / w, 0.05)) if n >= 5 else None

def worth(btc, vol, strike, left):
    """what Yes is worth in cents: the chance the last minute's average ends over the strike. BTC's recent push is left out on purpose: counting half of it
    made the fair value worse in both halves of 760 finished windows"""
    return fair_value(btc, btc, vol, vol, strike, left, 0.0)["raw"]

def kalshi_move(btc, strike, mid, left):
    """the usual move Kalshi's own price works out to, squared; None when BTC is too near the strike or on the other side of it to tell"""
    if not (1 <= mid <= 99 and left > 60): return None
    z = NormalDist().inv_cdf(mid / 100); x = btc - strike
    return 20 * (x / z) ** 2 / (left - 40) if abs(z) > 0.25 and x * z > 0 else None

KFILE = os.path.join(B.HERE, "data", "btc_kalshi_move.json")
class TakeMM(B.LiveMM):
    PULL, kv, kmin = False, None, None      # PULL: pull our usual move halfway (in log terms) to the one Kalshi has been using, so one big drop doesn't swell it for long
    def seed(self):
        try: d = json.load(open(KFILE)); self.kv = d["v"] if time.time() - d["at"] < 7200 else None
        except (OSError, ValueError, KeyError): self.kv = None
    def pulled(self, v): return math.sqrt(v * math.sqrt(self.kv)) if self.PULL and v and self.kv else v
    def kalshi_look(self, px, left):
        """once a minute, as in the past-window test: each look at Kalshi's price counts 40%, all the earlier ones 60%"""
        k = int(left // 60)
        if not self.PULL or not px or k == self.kmin or not self.book.ready or not 1 <= k <= 13: return
        bb, ba = self.book.best()
        if bb is None or ba is None: return
        self.kmin = k; x = kalshi_move(px, self.K, (bb + ba) / 2, left)
        if x:
            self.kv = x if self.kv is None else math.exp(0.6 * math.log(self.kv) + 0.4 * math.log(x))
            tmp = KFILE + f".{os.getpid()}"; json.dump(dict(v=self.kv, at=time.time()), open(tmp, "w")); os.replace(tmp, KFILE)
    def __init__(self, *a, windows=1): super().__init__(*a); self.todo = windows; self.seed(); self.said = 0.0; self.vat, self.vol = 0, None; self.fgap = None; self.fat = 0.0; self.fh = collections.deque(); self.flog = open(os.path.join(B.HERE, "data", "btctake_fair.log"), "a")
    def futures_btc(self, now):
        """BTC as Kalshi's futures have it, lined up with the real index over the last minute or so; None = no fresh futures. Also keeps their last PUSH_S move"""
        b, a = self.P["bid"], self.P["ask"]; L = self.L; L.push = 0.0
        if not b or not a or not self.feed.live or now - self.perp_at > M.PERP_LATE: self.fh.clear(); return None
        f = (max(b) + min(a)) / 2 * 1e4; g = f - self.feed.live
        if self.fgap is None or now - self.fat > 30: self.fgap = g
        else: self.fgap += (1 - math.exp(-(now - self.fat) / 60)) * (g - self.fgap)
        self.fat = now; self.fh.append((now, f))
        while len(self.fh) > 1 and self.fh[1][0] <= now - PUSH_S: self.fh.popleft()
        old = [x for _, x in self.fh]; hi, lo = max(old), min(old); L.push = f - hi if hi - f > f - lo else f - lo      # from the highest or lowest point, whichever is farther
        return f - self.fgap
    def think(self, now):
        st, us, left = self.feed.stats(), self.btc(now), self.close - now; L = self.L; fu = self.futures_btc(now); px = (us + fu) / 2 if us and fu else us
        if int(self.feed.ts) != self.vat: self.vat = int(self.feed.ts); self.vol = self.pulled(usual_move(dict(self.feed.P), self.vat))
        F = [worth(x, self.vol, self.K, left) for x in (px, us, fu or us)] if st and self.vol and px and left > FLAT_S else None
        L.fair, L.low, L.high = (F[0], min(F), max(F)) if F else (None, None, None)
        if F: self.kalshi_look(px, left)
        super().think(now)
        if now - self.said >= 1 and L.fair is not None and self.book.ready:
            self.said = now; bb, ba = self.book.best(); print(time.strftime("%H:%M:%S", time.gmtime(now)), f"{left:.0f}s left | fair {L.fair:.1f} ({L.low:.1f} to {L.high:.1f}) | market {bb}/{ba} | BTC {px - self.K:+.1f} from the price to beat (ours {us - self.K:+.1f}, futures {f'{fu - self.K:+.1f}' if fu else '--'}), futures moved {L.push:+.1f} | usual move ${self.vol:.1f} | holding {L.pos:+g}", file=self.flog, flush=True)
    async def window(self, m):
        full = B.iso_ts(m["close_time"]) - 900 >= self.t0 - LATE_S; self.L.armed = full
        log(f"LIVE window {m['ticker'][-15:]}: " + (f"trading it from the start, price to beat {m['floor_strike']}" if full else "already started, only watching; trading starts with the next one"))
        await super().window(m); self.L.armed = False; self.todo -= full
        if self.todo <= 0: raise Finished("the window you wanted to watch is over")

def arm(why):
    with open(STOP, "a") as f: f.write(f"armed {time.strftime('%FT%TZ', time.gmtime())}: {why}\n")

def main():
    global LATE_S
    if "--now" in sys.argv: LATE_S = 900                                                        # join the window that is already on
    O.THINK_S = 0.01; O.SECONDS = "btctake_seconds.log"; B.CSV = CSV; n = int(sys.argv[sys.argv.index("--windows") + 1]) if "--windows" in sys.argv else 1
    if os.path.exists(STOP): sys.exit("STOP_TRADING is on: not starting. " + open(STOP).read().strip()[-200:])
    net = B.Net(); mm = TakeMM(net.r, Feed(), json.load(open(M.WEIGHTS)), Taker(net), windows=n); why = None
    try: why = asyncio.run(mm.go_live(15 * n + 17)); arm(why); log(f"LIVE stopping: {why}")
    except Finished as e: why = str(e); arm(why); log(f"LIVE stopping: {why}")
    except BaseException as e: why = f"{type(e).__name__}: {str(e)[:200]}"; arm(why); log(f"LIVE HALT, STOP_TRADING armed: {why}")
    finally:
        if mm.cash0 is not None: mm.clean()
    log(f"TAKER STOPPED (live): {why}"); os._exit(0)

def report():
    R = list(csv.DictReader(open(CSV))) if os.path.exists(CSV) else []; p = [float(r["pnl_c"]) for r in R]; f = sum(float(r["fee_c"]) for r in R)
    print(f"TAKE FIRST, LIVE: {len(R)} round trips, {sum(x > EPS for x in p)} won, total {sum(p):+.2f}c, before fees {sum(p) + f:+.2f}c, fees {f:.2f}c")
    for r in R: print("  ", r["time"][11:19], r["side"], r["entry_c"], "->", r["exit_c"], r["how"], f"{r['held_s']}s fee {r['fee_c']} net {r['pnl_c']}")

if __name__ == "__main__":
    if "--report" in sys.argv: report()
    elif "--live" in sys.argv: main()
    else: print(__doc__)
