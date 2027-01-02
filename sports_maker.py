"""Uninformed market maker on live Kalshi sports markets. PAPER ONLY: no order code in this file.

It never predicts the game. In today's sports markets with no maker fee and a wide gap it rests a buy 1c above the best bid and a sell 1c
below the best ask, and moves them on every change of the real order book. When the price jumps it pulls both orders for a while.
Several versions run side by side on the same feed, so they can be compared trade for trade.
A paper order is filled only when a real person trades at a price worse than ours, and a change of order only counts after `delay` seconds.

  python3 sports_maker.py --hours 2        python3 sports_maker.py --report"""
import asyncio, collections, json, os, pickle, sys, time
from datetime import datetime
import websockets
from kalshi_client import KalshiREST, WS_URL

LOT, CAP, MAX_MARKETS, REFRESH_S = 5, 10, 150, 600
#            smallest gap, pull after a move of (cents), for (seconds), delay in seconds
VERSIONS = {"no pull": (3, None, 0, .06), "pull 5s": (3, 1.5, 5, .06), "pull 30s": (3, 1.5, 30, .06), "pull 120s": (3, 1.5, 120, .06),
            "gap 5 pull 30s": (5, 1.5, 30, .06), "pull 5s, fast server": (3, 1.5, 5, .005), "pull 30s, fast server": (3, 1.5, 30, .005)}
STATE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "sports_maker.pkl")
cents = lambda x: round(100 * float(x), 2)
iso = lambda s: datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def log(*a):
    print(time.strftime("%m-%d %H:%M:%S", time.gmtime()), *a, flush=True)


class Quoter:
    """one version in one market"""
    def __init__(self, v):
        self.gap, self.move, self.wait, self.delay = VERSIONS[v]
        self.pos, self.cash, self.n, self.edge = 0, 0.0, 0, 0.0
        self.live = self.next = (None, None); self.at = 0.0; self.room = [LOT, LOT]; self.until = 0.0

    def want(self, b, a, jumped, now):
        if jumped and self.move is not None:
            self.until = now + self.wait
        if b is None or a is None or a - b < self.gap - 1e-9 or not 5 <= (a + b) / 2 <= 95 or now < self.until:
            return None, None
        B, A = b + 1, a - 1
        if self.pos >= LOT: A = max(a - 2, B + 1)          # holding Yes: ask a little less to get rid of it
        if self.pos <= -LOT: B = min(b + 2, A - 1)
        return (B if self.pos < CAP else None), (A if self.pos > -CAP else None)

    def sync(self, now):
        if self.next != self.live and now >= self.at:
            self.live = self.next; self.room = [LOT, LOT]

    def quote(self, q, now):
        self.sync(now)
        if q != self.next:
            self.next, self.at = q, now + self.delay

    def trade(self, p, n, taker, mid, now):
        """-> (side, price, contracts) when our waiting order would have been taken"""
        self.sync(now); B, A = self.live; n = int(n)
        if taker == "no" and B is not None and p < B - 1e-9:
            q = min(self.room[0], CAP - self.pos, n); s, pr = 1, B
        elif taker == "yes" and A is not None and p > A + 1e-9:
            q = min(self.room[1], CAP + self.pos, n); s, pr = -1, A
        else:
            return None
        if q <= 0: return None
        self.pos += s * q; self.cash -= s * q * pr; self.n += q; self.room[0 if s > 0 else 1] -= q
        self.edge += s * (mid - pr) * q
        return s, pr, q


class Market:
    def __init__(self, t, title):
        self.t, self.title = t, title; self.bids, self.asks, self.ready = {}, {}, False
        self.q = {v: Quoter(v) for v in VERSIONS}; self.mids = collections.deque(); self.result = None; self.last = (None, None)

    def reset(self):
        self.bids, self.asks, self.ready = {}, {}, False; self.mids.clear()
        for q in self.q.values(): q.live = q.next = (None, None)

    def best(self):
        return max(self.bids, default=None), min(self.asks, default=None)

    def snapshot(self, m):
        self.bids = {cents(p): float(n) for p, n in m.get("yes_dollars_fp") or []}
        self.asks = {round(100 - cents(p), 2): float(n) for p, n in m.get("no_dollars_fp") or []}; self.ready = True

    def delta(self, m):
        p = cents(m["price_dollars"]); side, k = (self.bids, p) if m["side"] == "yes" else (self.asks, round(100 - p, 2))
        n = side.get(k, 0.0) + float(m["delta_fp"])
        if n > .005: side[k] = n
        else: side.pop(k, None)

    def requote(self, now):
        b, a = self.best()
        if b is not None and a is not None: self.last = (b, a)
        jumped = False
        if b is not None and a is not None and b < a:
            mid = (a + b) / 2
            while self.mids and now - self.mids[0][0] > 10: self.mids.popleft()
            jumped = any(abs(mid - x) >= 1.5 for _, x in self.mids); self.mids.append((now, mid))
            if jumped: self.mids = collections.deque([(now, mid)])
        for q in self.q.values(): q.quote(q.want(b, a, jumped, now), now)

    def trade(self, m, now):
        b, a = self.last
        if b is None: return
        for v, q in self.q.items():
            f = q.trade(cents(m["yes_price_dollars"]), float(m["count_fp"]), m["taker_side"], (a + b) / 2, now)
            if f:
                q.quote(q.want(*self.best(), False, now), now)
                yield (now, v, self.t) + f

    def value(self, v):
        """cents won or lost: settled if finished, otherwise what is left is sold at the price someone is bidding now"""
        q = self.q[v]; b, a = self.last
        if self.result in ("yes", "no"): w = 100.0 if self.result == "yes" else 0.0
        elif q.pos == 0: w = 0.0
        elif b is None: w = 50.0
        else: w = b if q.pos > 0 else a
        return q.cash + q.pos * w


class Maker:
    def __init__(self):
        self.r = KalshiREST(); self.M, self.F = {}, []; self.seq = {}; self.fees = None
        if os.path.exists(STATE):
            with open(STATE, "rb") as f: self.M, self.F = pickle.load(f)

    def save(self):
        os.makedirs(os.path.dirname(STATE), exist_ok=True)
        with open(STATE + ".tmp", "wb") as f: pickle.dump((self.M, self.F), f)
        os.replace(STATE + ".tmp", STATE)

    def choose(self):
        """today's sports markets with no maker fee, a gap of 3c+ and real trading"""
        if self.fees is None:
            self.fees = {s["ticker"] for s in self.r._get("/series", {"category": "Sports"})["series"] if s.get("fee_type") == "quadratic"}
        L, c, now = [], None, time.time()
        while True:
            d = self.r._get("/markets", {"status": "open", "limit": 1000, "mve_filter": "exclude", **({"cursor": c} if c else {})})
            for m in d["markets"]:
                b, a = cents(m.get("yes_bid_dollars") or 0), cents(m.get("yes_ask_dollars") or 1); v = float(m.get("volume_24h_fp") or 0); e = m.get("expected_expiration_time")
                if m["ticker"].split("-")[0] in self.fees and v >= 300 and b > 0 and a < 100 and a - b >= 2.99 and 8 <= (a + b) / 2 <= 92 and e and iso(e) - now < 15 * 3600:
                    L.append((v, m["ticker"], f"{m.get('title', '')} {m.get('yes_sub_title') or ''}"[:90]))
            c = d.get("cursor")
            if not c: break
        L.sort(reverse=True); keep = [t for t, m in self.M.items() if m.result is None and any(q.n for q in m.q.values())]
        new = [(t, n) for _, t, n in L if t not in keep][:max(0, MAX_MARKETS - len(keep))]
        for t, n in new: self.M.setdefault(t, Market(t, n))
        return keep + [t for t, _ in new]

    def settle(self):
        T = [t for t, m in self.M.items() if m.result is None and any(q.n for q in m.q.values())]
        for i in range(0, len(T), 100):
            for m in self.r._get("/markets", {"tickers": ",".join(T[i:i + 100]), "limit": 1000})["markets"]:
                if m.get("result") in ("yes", "no"): self.M[m["ticker"]].result = m["result"]

    def on(self, d, now):
        t, m = d.get("type"), d.get("msg") or {}
        if t == "error": raise RuntimeError(f"Kalshi refused: {m}")
        if d.get("seq") and "sid" in d:
            last = self.seq.get(d["sid"]); self.seq[d["sid"]] = d["seq"]
            if last is not None and d["seq"] != last + 1: raise ConnectionError("a message is missing")
        k = self.M.get(m.get("market_ticker"))
        if k is None: return
        if t == "orderbook_snapshot": k.snapshot(m); k.requote(now)
        elif t == "orderbook_delta" and k.ready: k.delta(m); k.requote(now)
        elif t == "trade" and k.ready: self.F += list(k.trade(m, now))

    async def run(self, end):
        while time.time() < end:
            try:
                await asyncio.to_thread(self.settle); T = await asyncio.to_thread(self.choose)
                if not T: log("no market fits right now"); await asyncio.sleep(60); continue
                for m in self.M.values(): m.reset()
                self.seq = {}; stop = min(end, time.time() + REFRESH_S); n = 0
                async with websockets.connect(WS_URL, additional_headers=self.r.ws_headers(), ping_interval=10, ping_timeout=10, max_queue=None, compression=None, max_size=None) as ws:
                    await ws.send(json.dumps({"id": 1, "cmd": "subscribe", "params": {"channels": ["orderbook_delta", "trade"], "market_tickers": T}}))
                    log("watching", len(T), "markets")
                    while time.time() < stop:
                        try: raw = await asyncio.wait_for(ws.recv(), 5)
                        except asyncio.TimeoutError: continue
                        self.on(json.loads(raw), time.time()); n += 1
                self.save(); log(n, "messages |", self.line())
            except Exception as e:
                log("feed problem:", type(e).__name__, str(e)[:120]); self.save(); await asyncio.sleep(2)
        self.settle(); self.save(); log("finished"); print(self.report())

    def line(self):
        return " | ".join("%s %+.2f" % (v, sum(m.value(v) for m in self.M.values()) / 100) for v in VERSIONS)

    def report(self):
        o = ["version                  $ now   contracts   c each   edge when filled   markets   settled only $"]
        for v in VERSIONS:
            K = [m for m in self.M.values() if m.q[v].n]; n = sum(m.q[v].n for m in K); x = sum(m.value(v) for m in K)
            o.append("%-22s %+7.2f %10d %+8.2f %+14.2f %12d %+14.2f" % (v, x / 100, n, x / max(n, 1), sum(m.q[v].edge for m in K) / max(n, 1), len(K), sum(m.value(v) for m in K if m.result) / 100))
        return "\n".join(o)


if __name__ == "__main__":
    k = Maker()
    if "--report" in sys.argv:
        k.settle(); print(k.report())
    else:
        asyncio.run(k.run(time.time() + 3600 * (float(sys.argv[sys.argv.index("--hours") + 1]) if "--hours" in sys.argv else 2)))
