"""Market maker for Kalshi KXBTC15M built around Kalshi's own Bitcoin futures (KXBTCPERP). PAPER ONLY: no order code here.

How it differs from btc_maker.py, which lost in almost every window:
  fair    starts from the 15-minute market's own price instead of our formula, then moves ahead of it by what the
          signals say comes next: futures and Coinbase moves, futures and Kalshi order book lean, who is taking
  signals turned into cents with the market's own odds (how many cents one BTC dollar is worth right now), and weighted
          by a regression fitted on recorded data (--fit FILE), so nothing is a hand-picked guess
  width   waits farther away when Kalshi's price is moving fast, closer when it is calm
  lean    no new order on a side the signals are pushing into; a held contract is sold right away, by taking, when the
          signals say it is about to lose more than the cost of getting out
Same strict paper fills as btc_maker.py (behind the whole line, real trades only), 1 contract, -20c stop.
Versions: pro; pro-50ms and pro-10ms (the same bot if its orders reached Kalshi faster); pro-wide; no-futures (the same
bot with the futures taken out); pro-hold (for 15 s after a fill it only sells for 1c or more over cost, unless the
signals or the stop say get out); both-sides (pro-hold, no new order in the last 90 s,
out by 60 s); any-side (the same, but opens Yes only while BTC is over the price to beat and up over the
last minute, No only while it is under and down); clear (any-side, and BTC is past the price to beat by half a usual
minute and has not crossed it for 2 minutes); live-twin (clear, and nothing new while Kalshi's usual 3-second move is over
4c: what btc_mm_live.py does); front (live-twin waiting at the best price, and holding its place in line); trades-with (live-twin,
only while Coinbase's last 10 s of trades push our way by TAPE BTC); trades-fade (live-twin, but not while they already push our way that hard); value (Yes's worth
from BTC, with Coinbase's order book moving the BTC price up or down: buys VALUE_C under it, sells at it); value-dir (the same, any-side's direction); momentum (any-side, past it by half a usual minute
after a full usual minute of movement, with no wait); old-2c (the old bot, as the yardstick).
usage: python3 btc_mm.py | --report | --fit recording.pkl
"""
import asyncio, bisect, collections, csv, json, math, os, pickle, sys, time
from statistics import NormalDist
import numpy as np
import websockets
import btc_maker as O
from btc_maker import EPS, HI, LO, MAX_LEFT, MIN_LEFT, STOP_C, Order, Version, log
from btc_value import Feed, fee_c
from kalshi_client import KalshiREST, signed_headers

HERE = os.path.dirname(os.path.abspath(__file__)); CSV = os.path.join(HERE, "data", "btcmm_paper.csv"); WEIGHTS = os.path.join(HERE, "btc_mm_weights.json")
PERP, PERP_PATH = "KXBTCPERP", "/trade-api/ws/v2/margin"; PERP_URL = "wss://api.elections.kalshi.com" + PERP_PATH
HORIZON, PERP_LATE, LEAN_C, SCRATCH_C, CLEAR, CLEAR_S, TAPE, VALUE_C, TILT = 3.0, 2.0, 1.0, 0.5, 0.5, 120, 0.25, 3.0, 2.8
N = NormalDist()
# one look at everything; the recorder writes the same columns
COLS = "t left strike pb pa pbs pas pbn pan pbw paw pf cb cbf br kb ka kbs kas kbn kan kbw kaw kf".split(); C = {k: i for i, k in enumerate(COLS)}
#             name        latency  width k  futures
PRO = {"pro": (0.15, 0.7, True), "pro-50ms": (0.05, 0.7, True), "pro-10ms": (0.01, 0.7, True), "pro-wide": (0.15, 1.2, True), "no-futures": (0.15, 0.7, False),
       "pro-hold": (0.15, 0.7, True, 15.0), "both-sides": (0.055, 0.7, True, 15.0, 90), "any-side": (0.055, 0.7, True, 15.0, 90, "any"),
       "momentum": (0.055, 0.7, True, 15.0, 90, "momentum"), "clear": (0.055, 0.7, True, 15.0, 90, "clear"),
       "live-twin": (0.055, 0.7, True, 15.0, 90, "clear", 4.0),
       "front": (0.055, 0.0, True, 15.0, 90, "clear", 4.0, 0.0, 0.3), "trades-with": (0.055, 0.7, True, 15.0, 90, "clear", 4.0, None, 0.0, 1), "trades-fade": (0.055, 0.7, True, 15.0, 90, "clear", 4.0, None, 0.0, -1),
       "value": (0.055, 0.0, True, 15.0, 90, "", 4.0, VALUE_C, 0.0, 0, True), "value-dir": (0.055, 0.0, True, 15.0, 90, "any", 4.0, VALUE_C, 0.0, 0, True)}                                    # + no sale below cost + 1c in the first 15 s; + no new order under 90 s

class Signals:
    """Features in cents (or -1..1), from looks 50 ms apart. The same code runs for the fit and live."""
    def __init__(self): self.T, self.R, self.b1, self.b2, self.win, self.v2 = [], [], None, None, None, 9.0; self.at = 0.0
    def add(self, r):
        r = list(r); t = r[0]; w = round((t + r[1]) / 900)
        if self.T and t - self.T[-1] > 1.0: self.T, self.R = [], []                      # a hole in the data
        if w != self.win: self.win = w; self.T, self.R = [], []                          # new window: Kalshi's price starts over
        p, c, b = (r[C["pb"]] + r[C["pa"]]) / 2, r[C["cb"]], r[C["br"]]; k = 1 - math.exp(-0.05 / 30)
        self.b1 = p - c if self.b1 is None else self.b1 + k * (p - c - self.b1); self.b2 = c - b if self.b2 is None else self.b2 + k * (c - b - self.b2)
        if t - self.at >= 5:                                                             # BTC variance per second, from 5 s futures moves
            if self.at and t - self.at < 8: x = (p - self.p5) ** 2 / (t - self.at); self.v2 += (x - self.v2) / 30
            self.at, self.p5 = t, p
        self.T.append(t); self.R.append(r)
        if len(self.T) > 1600: del self.T[:400], self.R[:400]
    def ago(self, t, s): return self.R[max(min(bisect.bisect_left(self.T, t - s), len(self.R) - 1), 0)]
    def cents_per_dollar(self, mid, left):
        v = math.sqrt(max(self.v2, 1.0)); m = max(left, 3); z = N.inv_cdf(min(max(mid, 2), 98) / 100)
        return 100 * N.pdf(z) / v * (1 / math.sqrt(left - 40) if left > 60 else math.sqrt(3 / m))
    def features(self, r):
        if len(self.T) < 80: return None
        g = lambda k: r[C[k]]; t = r[0]; mid, p, c = (g("kb") + g("ka")) / 2, (g("pb") + g("pa")) / 2, g("cb"); D = self.cents_per_dollar(mid, r[1]); F = {}
        q = lambda a, b: (a - b) / (a + b) if a + b > 0 else 0.0
        for s in (0.25, 1.0, 3.0):
            o = self.ago(t, s); F[f"perp{s:g}"] = D * (p - (o[C["pb"]] + o[C["pa"]]) / 2); F[f"cb{s:g}"] = D * (c - o[C["cb"]]); F[f"kal{s:g}"] = mid - (o[C["kb"]] + o[C["ka"]]) / 2
            if s >= 1: F[f"pflow{s:g}"] = math.tanh((g("pf") - o[C["pf"]]) / 3000); F[f"kflow{s:g}"] = math.tanh((g("kf") - o[C["kf"]]) / 300)
        F["perp-cb"] = D * (p - c - self.b1); F["cb-brti"] = D * (c - g("br") - self.b2)
        F["ktop"], F["knear"], F["kwide"] = q(g("kbs"), g("kas")), q(g("kbn"), g("kan")), q(g("kbw"), g("kaw")); F["ptop"], F["pnear"], F["pwide"] = q(g("pbs"), g("pas")), q(g("pbn"), g("pan")), q(g("pbw"), g("paw"))
        return {k: max(-15.0, min(15.0, x)) for k, x in F.items()}
    def speed(self, t):
        """usual size of a 3-second move in Kalshi's price over the last minute, cents"""
        i = bisect.bisect_left(self.T, t - 60); M = [(r[C["kb"]] + r[C["ka"]]) / 2 for r in self.R[i::20]]
        d = [(b - a) ** 2 for a, b in zip(M, M[3:])]; return math.sqrt(sum(d) / len(d)) if len(d) >= 5 else None

class Pro(Version):
    def __init__(self, name, out, lat, k, fut, hold=0.0, last=0, trend="", fast=99.0, front=None, slack=0.0, tape=0, val=False): super().__init__(name, 0, 0, out); self.lat, self.k, self.fut, self.hold, self.last, self.trend, self.fast, self.front, self.slack, self.tape, self.val = lat, k, fut, hold, last, trend, fast, front, slack, tape, val; self.flow10 = 0.0; self.dirn = 0; self.scratch = False
    def cancel(self, buy, now):
        o = self.O[buy]
        if o and o.dead_at is None: o.dead_at = now + self.lat
    def bail(self, now, px, give, sig, quiet, left):
        """get out now by taking? px = what the market pays, give = what taking costs against the middle"""
        d = 1 if self.pos > 0 else -1
        if d * (px - self.cost) - fee_c(px) <= STOP_C: return "stop"
        if self.last and left < self.last - 30: return "late"
        if sig is not None and not quiet and -d * sig > give + SCRATCH_C: return "signal"
    def want(self, buy, now, mid, sig, speed, bb, ba, quiet, left):
        """price for our waiting order on this side, or None"""
        if bb is None or ba is None or sig is None or speed is None or quiet or left <= MIN_LEFT: return None
        closing = self.pos < 0 if buy else self.pos > 0; fair = mid + sig
        if not closing and (self.pos or left > MAX_LEFT or left <= self.last or (sig <= -LEAN_C if buy else sig >= LEAN_C)): return None
        if not closing and speed > self.fast: return None
        if self.trend and not closing and self.dirn != (1 if buy else -1): return None
        if self.tape and not closing and (1 if buy else -1) * self.tape * self.flow10 < (TAPE if self.tape > 0 else -TAPE): return None
        m = 0.0 if closing else self.front if self.front is not None else min(max(1.0 + self.k * speed, 2.0), 15.0)
        w = min(math.floor(fair - m + EPS), math.ceil(ba - EPS) - 1) if buy else max(math.ceil(fair + m - EPS), math.floor(bb + EPS) + 1)
        if closing and now - self.at < self.hold: w = min(w, self.cost - 1) if buy else max(w, self.cost + 1)
        lo, hi = (1, 99) if closing else (LO, HI)
        return w if lo <= w <= hi else None
    def think(self, now, mid, sig, speed, book, quiet, left):
        bb, ba = book.best(); ok = bb is not None and ba is not None
        if self.pos and ok:
            px = bb if self.pos > 0 else ba; give = self.pos * (mid - px) + fee_c(px)
            if self.stop_at is not None:
                if now >= self.stop_at: self.cancel(True, now); self.cancel(False, now); self.fill(now, -self.pos, px, fee_c(px), "signal" if self.scratch else "stop"); return
            else:
                why = self.bail(now, px, give, sig, quiet, left)
                if why: self.stop_at, self.scratch = now + self.lat, why != "stop"
        for buy in (True, False):
            want = self.want(buy, now, mid, sig, speed, bb, ba, quiet, left)
            o = self.O[buy]
            if o is None:
                if want is not None: self.O[buy] = o = Order(buy, float(want), now); o.live_at = now + self.lat
            elif o.dead_at is None:
                if self.slack and want is not None and (o.px > want + EPS if buy else o.px < want - EPS):      # keep the place in line through a flicker of the signal
                    w2 = self.want(buy, now, mid, sig + (self.slack if buy else -self.slack), speed, bb, ba, quiet, left)
                    if w2 is not None and abs(w2 - o.px) < EPS: continue
                if want is None or (o.px > want + EPS if buy else o.px < want - EPS) or abs(o.px - want) > 1 + EPS: self.cancel(buy, now)

def near(d, best, w, up): return sum(s for p, s in d.items() if (p > best - w if up else p < best + w))

class CoinbaseBook:
    """Coinbase's order book near the price, and how far it says BTC's real worth is from the middle, in dollars"""
    BAND = 400.0
    def __init__(self): self.B, self.at, self.mid0, self.ema, self.t, self.tilt = {"buy": {}, "sell": {}}, 0.0, None, None, 0.0, 0.0
    def on(self, d, now):
        """False = the price has left the band we keep: connect again"""
        if d.get("type") == "snapshot":
            self.mid0 = m = (float(d["bids"][0][0]) + float(d["asks"][0][0])) / 2; self.at = now
            for s, k in (("buy", "bids"), ("sell", "asks")): self.B[s] = {float(p): float(q) for p, q in d[k] if abs(float(p) - m) < self.BAND}
        elif d.get("type") == "l2update" and self.mid0:
            self.at = now
            for s, p, q in d["changes"]:
                p, q = float(p), float(q)
                if q and abs(p - self.mid0) < self.BAND: self.B[s][p] = q
                else: self.B[s].pop(p, None)
        elif d.get("type") == "error": raise RuntimeError(str(d)[:120])
        return True
    def look(self, now, mid):
        """once every 0.25 s: who is waiting within $10, against the last 2 minutes' usual; None = no fresh book"""
        if now - self.at > 3 or not self.mid0 or not mid or abs(mid - self.mid0) > self.BAND - 50: return None
        if now - self.t >= 0.25:
            b = sum(q for p, q in self.B["buy"].items() if p >= mid - 10); a = sum(q for p, q in self.B["sell"].items() if p <= mid + 10)
            x = (b - a) / (b + a) if a + b > 0 else 0.0
            self.ema = x if self.ema is None or now - self.t > 30 else self.ema + (1 - math.exp(-(now - self.t) / 120)) * (x - self.ema); self.t = now; self.tilt = TILT * (x - self.ema)
        return self.tilt

class MM(O.Maker):
    def __init__(self, rest, feed, weights):
        super().__init__(rest, feed); self.W, self.sig = weights, Signals(); self.P = {"bid": {}, "ask": {}}; self.pf = self.cbf = self.kf = 0.0; self.perp_at = 0.0; self.last_look = 0.0; self.spd = None; self.side, self.side_at, self.dirs = None, 0.0, {}; self.cbook = CoinbaseBook(); self.worth = None
        self.old = Version("old-2c", 0.3, 2.0, self.out); self.V = [Pro(n, self.out, *a) for n, a in PRO.items()] + [self.old]
    def look(self, now):
        B, K = self.P, self.book; kb, ka = K.best()
        if not (B["bid"] and B["ask"] and kb is not None and ka is not None and self.cb and self.feed.live): return None
        pb, pa = max(B["bid"]), min(B["ask"])
        return [now, self.close - now, self.K, pb * 1e4, pa * 1e4, B["bid"][pb], B["ask"][pa], near(B["bid"], pb, .0005, 1), near(B["ask"], pa, .0005, 0), near(B["bid"], pb, .0025, 1), near(B["ask"], pa, .0025, 0),
                self.pf, self.cb, self.cbf, self.feed.live, kb, ka, K.b[kb], K.a[ka], near(K.b, kb, 2.5, 1), near(K.a, ka, 2.5, 0), near(K.b, kb, 5.5, 1), near(K.a, ka, 5.5, 0), self.kf]
    def on_perp(self, d, now):
        t, m = d.get("type"), d.get("msg", {})
        if t == "orderbook_snapshot": self.P = {s: {float(a): float(b) for a, b in m.get(s, [])} for s in ("bid", "ask")}; self.perp_at = now
        elif t == "orderbook_delta":
            b = self.P[m["side"]]; p = float(m["price"]); v = b.get(p, 0) + float(m["delta"]); self.perp_at = now
            if v > 1e-6: b[p] = v
            else: b.pop(p, None)
        elif t == "trade": self.pf += float(m["count"]) * (1 if m["taker_side"] == "bid" else -1)
        elif t == "error": raise RuntimeError(f"futures feed error {str(m)[:120]}")
    def on_msg(self, d, now):
        if d.get("type") == "trade": self.kf += float(d["msg"]["count_fp"]) * (1 if d["msg"]["taker_side"] == "yes" else -1)
        super().on_msg(d, now)
    def directions(self, now, a, b):
        """a = BTC minus the price to beat, b = BTC's move over the last minute; 1 = Yes side, -1 = No side, 0 = no direction"""
        d = 1 if a > 0 else -1 if a < 0 else 0; u = math.sqrt(60 * max(self.sig.v2, 1.0))                # u = the usual one-minute move
        if (self.K, d) != self.side:                                                                      # a crossing, or a new window
            self.side_at = now
            if self.side is None: self.side_at = self.since(now, d)                                      # just started: look back
            self.side = (self.K, d)
        go = d if d * b > 0 else 0
        return {"any": go, "clear": go if abs(a) >= CLEAR * u and now - self.side_at >= CLEAR_S else 0, "momentum": go if abs(a) >= CLEAR * u and abs(b) >= u else 0}
    def btc(self, now): return self.feed.live                                                            # the BTC price the direction rules use
    def since(self, now, d):
        """when BTC last changed sides in this window, from the index's history"""
        t = int(now); start = math.ceil(self.close - 900)
        while t > start and (p := self.feed.P.get(t - 1, self.feed.P.get(t - 2))) is not None and d * (p - self.K) > 0: t -= 1
        return float(t)
    def think(self, now):
        self.last_think = now; left = self.close - now; r = self.look(now) if self.book.ready else None; mid = raw = None; s = {True: None, False: None}
        late = "BRTI late" if now - self.feed.ts > O.BRTI_LATE else "Coinbase late" if now - self.cb_at > O.CB_LATE else "futures late" if now - self.perp_at > PERP_LATE else ""
        if r:
            mid = (r[C["kb"]] + r[C["ka"]]) / 2
            if now - self.last_look >= 0.05:
                self.last_look = now; self.sig.add(r); raw = self.fair_raw(now, mid); self.spd = self.sig.speed(now)
            F = self.sig.features(r)
            if F:
                for f in s: s[f] = sum(w * F[k] for k, w in self.W["futures" if f else "no_futures"].items())
        b0 = self.feed.P.get(int(self.feed.ts) - 60); px = self.btc(now); a, b = (px - self.K, px - b0) if b0 and px else (0, 0)
        self.dirs = self.directions(now, a, b) if b0 and self.feed.live else {}                          # no history yet: no direction, and the clock isn't touched
        t10 = self.cbf - self.sig.ago(now, 10)[C["cbf"]] if self.sig.R else 0.0                          # Coinbase buyers minus sellers, last 10 s, BTC
        for v in self.V: v.flow10 = t10; v.dirn = self.dirs.get(getattr(v, "trend", ""), 0)
        self.late = late; self.now_look = None if r is None else {"mid": mid, "sig": s[True]}            # for btc_mm_live.py
        tl = self.cbook.look(now, self.cb) if self.V else None; w = self.fair_raw(now, mid, tl) if tl is not None and mid is not None else None
        self.worth = None if w is None else max(-15.0, min(15.0, w - mid))                               # Yes's worth from BTC and the order book, minus Kalshi's price
        for v in self.V:
            v.wake(now, self.book)
            if v is self.old:
                if raw is not None: f = 0.3 * raw + 0.7 * mid; self.info[v.name] = f; v.think(now, f, self.book, bool(late) or now < self.quiet_until, left)
                elif late or r is None: v.think(now, None, self.book, True, left)
            else: self.info[v.name] = (mid or 0) + (s[v.fut] or 0); v.think(now, mid, self.worth if v.val else s[v.fut], self.spd, self.book, bool(late), left)
        if now - self.last_line >= 1:
            self.last_line = now; q = lambda o: "--" if not o else f"{o.px:.0f}"; fm = lambda x: "--" if x is None else f"{x:+.1f}"
            print(time.strftime("%H:%M:%S", time.gmtime(now)), f"{left:.0f}s left | market {r[C['kb']] if r else '--'}/{r[C['ka']] if r else '--'} | signal {fm(s[True])} (no futures {fm(s[False])}) speed {fm(self.spd)} worth {fm(self.worth)} | futures {(r[3] + r[4]) / 2 if r else 0:.1f} BRTI {self.feed.live} strike {self.K} |",
                  f"{late or 'quoting'} |", " ".join(f"{v.name} {q(v.O[True])}/{q(v.O[False])} pos {v.pos:+d} {v.pnl:+.1f}c" for v in self.V), file=self.sec, flush=True)
        if now - self.last_update >= O.UPDATE_S: self.last_update = now; log("UPDATE " + self.score())
    async def futures(self):
        while True:
            try:
                async with websockets.connect(PERP_URL, additional_headers=signed_headers(self.r.key_id, self.r.key, "GET", PERP_PATH), ping_interval=20, max_queue=None) as ws:
                    await ws.send(json.dumps({"id": 1, "cmd": "subscribe", "params": {"channels": ["orderbook_delta", "trade"], "market_ticker": PERP}}))
                    async for raw in ws: self.on_perp(json.loads(raw), time.time())
            except (OSError, websockets.WebSocketException, asyncio.TimeoutError) as e: log(f"futures feed dropped ({type(e).__name__}), reconnecting"); self.P = {"bid": {}, "ask": {}}; await asyncio.sleep(1)
    async def coinbase_book(self):
        while True:
            try:
                async with websockets.connect("wss://ws-feed.exchange.coinbase.com", ping_interval=20, max_size=None, max_queue=None) as ws:
                    await ws.send(json.dumps({"type": "subscribe", "product_ids": ["BTC-USD"], "channels": ["level2_batch"]}))
                    async for raw in ws:
                        self.cbook.on(json.loads(raw), time.time())
                        if self.cb and self.cbook.mid0 and abs(self.cb - self.cbook.mid0) > self.cbook.BAND - 100: break
            except Exception as e: log(f"Coinbase order book dropped ({type(e).__name__}), reconnecting")
            self.cbook.mid0 = None; await asyncio.sleep(1)
    async def run(self):
        if self.V: self.bt = asyncio.create_task(self.coinbase_book())
        t = asyncio.create_task(self.futures()); log(f"feeds starting, {len(self.V)} paper versions")
        m = asyncio.create_task(super().run()); await asyncio.wait([t, m], return_when=asyncio.FIRST_COMPLETED)
        for x in (t, m):
            if x.done(): x.result()

def fit(path):
    X = []
    for p in path.split(","): X += pickle.load(open(p, "rb"))
    S, F, Y = Signals(), [], []; T = [x[0] for x in X]; mid = [(x[C["kb"]] + x[C["ka"]]) / 2 for x in X]; win = [round((x[0] + x[1]) / 900) for x in X]
    for i, x in enumerate(X):
        S.add(x); f = S.features(x); j = bisect.bisect_left(T, x[0] + HORIZON)
        if f and 10 <= mid[i] <= 90 and x[1] > 15 and j < len(X) and win[j] == win[i] and T[j] - x[0] < HORIZON + 1: F.append([f[k] for k in f]); Y.append((mid[j] - mid[i], x[0], win[i])); names = list(f)
    M, y, t = np.array(F), np.array([a[0] for a in Y]), np.array([a[1] for a in Y]); yc = np.clip(y, -12, 12); out = {}
    print(f"{len(y)} looks over {(t[-1] - t[0]) / 60:.0f} minutes, typical 3 s move {y.std():.2f}c")
    for label, keep in (("futures", names), ("no_futures", [n for n in names if not n.startswith("p")])):
        J = [names.index(n) for n in keep]; A = M[:, J]
        def solve(s): sd = A[s].std(0) + 1e-9; Z = A[s] / sd; return np.linalg.solve(Z.T @ Z + 0.3 * s.sum() * np.eye(len(J)), Z.T @ yc[s]) / sd
        P = np.full(len(y), np.nan); cut = np.linspace(t[0], t[-1] + 1, 7)
        for a, b in zip(cut, cut[1:]): te = (t >= a) & (t < b); tr = (t < a - 5) | (t > b + 5); P[te] = A[te] @ solve(tr)
        ok = ~np.isnan(P); print(f"{label}: explains {100 * (1 - np.sum((y[ok] - P[ok]) ** 2) / np.sum(y[ok] ** 2)):.1f}% of the move on data it hadn't seen")
        for c in (0.5, 1, 2):
            s = ok & (abs(P) >= c)
            if s.sum(): print(f"   when it says {c}c or more ({s.sum()} looks): says {abs(P[s]).mean():.2f}c, moved our way {np.mean(np.sign(P[s]) * y[s]):+.2f}c, right {100 * np.mean(np.sign(P[s]) * y[s] > 0):.0f}%, wrong {100 * np.mean(np.sign(P[s]) * y[s] < 0):.0f}%")
        w = solve(ok); out[label] = {n: round(float(x), 5) for n, x in zip(keep, w)}; sd = A.std(0); print("   strongest:", ", ".join(f"{keep[i]} {w[i] * sd[i]:+.2f}c" for i in np.argsort(-abs(w * sd))[:8]))
    json.dump(out, open(WEIGHTS, "w"), indent=1)

def report():
    R = list(csv.DictReader(open(CSV))) if os.path.exists(CSV) else []
    for n in list(PRO) + ["old-2c"]:
        X = [r for r in R if r["version"] == n]; P = [float(r["pnl_c"]) for r in X]; H = collections.Counter(r["how"] for r in X)
        print(f"{n:11s} {len(P):4d} round trips, {sum(p > 0 for p in P)} won, total {sum(P):+.1f}c ({sum(P) / len(P) if P else 0:+.2f}c each), fees {sum(float(r['fee_c']) for r in X):.1f}c, windows {len({r['ticker'] for r in X})}, ended by {dict(H)}")

if __name__ == "__main__":
    O.CSV = CSV; O.THINK_S = 0.01; O.SECONDS = "btcmm_seconds.log"
    if "--report" in sys.argv: report(); sys.exit()
    if "--fit" in sys.argv: fit(sys.argv[sys.argv.index("--fit") + 1]); sys.exit()
    try: asyncio.run(MM(KalshiREST(), Feed(), json.load(open(WEIGHTS))).run())
    except BaseException as e: log(f"MAKER STOPPED: {type(e).__name__} {str(e)[:200]}"); raise
