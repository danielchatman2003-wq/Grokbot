"""Live market maker for one Kalshi EUR/USD 15-minute market, with the real Pyth EUR/USD feed.

What it adds over game_mm.py, to cut adverse selection:
  1. Kalshi WebSocket: order book, every trade and our fills pushed live (no 1 s REST polling).
  2. Sweep detection: big taker buying/selling in the last 2 s pulls the side about to be hit at once.
  3. Jump pull: mid moves >= 2c within 3 s -> pull both sides and pause.
  4. Front of queue: when the spread is >= 2c, quote one tick inside (bid+1 / ask-1) instead of joining.
  5. Real feed: Kalshi's Pyth stream (pyth_feed.py), the exact price this market settles on, ~1/s.
     Fair value YES = P(EUR/USD finishes >= strike) from (Pyth now - strike) and Pyth's own volatility. Opening quotes need >= 1c edge vs that fair
     value; a 2-sigma Pyth move in 3 s pulls both sides. No new positions in the last minute.
  6. Thin markets: inventory is only crossed out when the spread is <= 3c; otherwise the reducing
     quote sits one tick inside the spread.
Still: 1 contract, post-only, inventory cap 2 (at the cap only the reducing side is quoted), no new
opening quotes once the game looks decided (mid outside 10-90c). Every order is cancelled on exit.

Run:  python3 eurusd_mm.py TICKER [--dry-run]   (start it before the window opens)
"""
import asyncio
import json
import math
import statistics
import sys
import time
import uuid
from collections import deque
from datetime import datetime, timezone

import aiohttp
import websockets

from kalshi_client import API_PREFIX, REST_BASE, WS_URL, KalshiREST, signed_headers
from pyth_feed import PythFeed

TICKER = next((a for a in sys.argv[1:] if a.startswith("KX")), None)
if not TICKER:
    sys.exit("usage: eurusd_mm.py TICKER [--dry-run]")
MINUTES = float(sys.argv[sys.argv.index("--minutes") + 1]) if "--minutes" in sys.argv else 90.0
YES_NAME = "YES"   # set from the market at start
DRY = "--dry-run" in sys.argv
SIZE = 1
MAX_INV = 2
SWEEP_WINDOW_S, SWEEP_N = 2.0, 600         # EUR/USD is thinner than gold: 600 taker contracts in 2 s is a sweep
JUMP_C, JUMP_WINDOW_S = 3.0, 3.0
PAUSE_JUMP_S, PAUSE_SWEEP_S, PAUSE_GOLD_S = 6.0, 4.0, 6.0
PYTH_SYMBOL, SEED_PRODUCT = "FX.EUR/USD", "EURC-USDC"
SIG_FLOOR, MOVE_FLOOR = 0.00002, 0.00003     # per-minute vol floor; smallest move (0.3 pip) that pulls quotes
GOLD_MOVE_WINDOW_S, GOLD_MOVE_SIGMAS = 3.0, 2.0   # Pyth move of 2 sigma (and >= MOVE_FLOOR) within 3 s pulls both sides
EDGE_C = 1.0                 # only bid at least 1c under our fair value, only offer 1c over it
STOP_S = 60                  # no new positions in the last minute
OPEN_MIN, OPEN_MAX = 10.0, 90.0
TICK_S = 0.2
HOLD_MAX_S = 90.0           # inventory older than this is crossed out (only if the spread is <= CROSS_MAX_SPREAD)
CROSS_MAX_SPREAD = 3
CROSS_EVERY_S = 10.0


def now_s() -> str:
    return datetime.now(timezone.utc).strftime("%H:%M:%S.%f")[:-4]


def log(msg: str) -> None:
    print(f"[eurusd] {now_s()} {msg}", flush=True)


class Book:
    def __init__(self):
        self.yes = {}      # price -> size (YES bids)
        self.no = {}       # price -> size (NO bids)
        self.trades = deque()          # (t, taker_buys_yes, count)
        self.mids = deque()            # (t, mid)
        self.ready = False

    def best(self, my_bid=None, my_ask=None, my_n=0.0):
        """Best YES bid / ask, leaving out our own resting quotes so we never step over ourselves."""
        def own(p, mine):
            return my_n if mine is not None and abs(p - mine) < 1e-6 else 0.0
        yb = max((p for p, s in self.yes.items() if s - own(p, my_bid) > 1e-9), default=None)
        my_no = None if my_ask is None else round(1 - my_ask, 4)
        nb = max((p for p, s in self.no.items() if s - own(p, my_no) > 1e-9), default=None)
        ya = None if nb is None else round(1 - nb, 4)
        return yb, ya


class State:
    def __init__(self):
        self.book = Book()
        self.pos = 0.0
        self.paused_until = {"bid": 0.0, "ask": 0.0}
        self.orders = {"bid": None, "ask": None}     # side -> {"id", "price", "t"}
        self.game = {}            # latest ESPN situation
        self.cash_c = 0.0
        self.fees_c = 0.0
        self.fills = 0
        self.last_fill_t = 0.0
        self.inv_since = None
        self.last_cross = 0.0

    def pause(self, sides, secs, why):
        until = time.time() + secs
        newly = [s for s in sides if self.paused_until[s] < until - 0.5]
        for s in sides:
            self.paused_until[s] = max(self.paused_until[s], until)
        if newly:
            log(f"PULL {'/'.join(sides)} for {secs:.0f}s: {why}")


class Orders:
    def __init__(self, rest: KalshiREST, xi: int):
        self.rest, self.xi = rest, xi
        self.session = None

    async def open(self):
        self.session = aiohttp.ClientSession(base_url=REST_BASE, timeout=aiohttp.ClientTimeout(total=4))

    async def req(self, method, path, body=None, params=None) -> dict:
        full = API_PREFIX + path
        async with self.session.request(method, full, json=body, params=params,
                                        headers=signed_headers(self.rest.key_id, self.rest.key, method, full)) as r:
            try:
                d = await r.json(content_type=None)
            except Exception:
                d = {"raw": await r.text()}
            if not isinstance(d, dict):
                d = {"data": d}
            d["_http_status"] = r.status
            return d

    async def get(self, path, params=None) -> dict:
        return await self.req("GET", path, params=params)

    async def post(self, side: str, price: float) -> dict:
        if DRY:
            return {"_http_status": 201, "order_id": f"dry-{uuid.uuid4().hex[:8]}"}
        body = {"ticker": TICKER, "client_order_id": str(uuid.uuid4()), "side": side,
                "count": f"{SIZE:.2f}", "price": f"{price:.4f}", "time_in_force": "good_till_canceled",
                "post_only": True, "self_trade_prevention_type": "taker_at_cross",
                "cancel_order_on_pause": True, "exchange_index": self.xi}
        return await self.req("POST", "/portfolio/events/orders", body)

    async def ioc(self, side: str, price: float, count: int) -> dict:
        if DRY:
            return {"_http_status": "dry"}
        body = {"ticker": TICKER, "client_order_id": str(uuid.uuid4()), "side": side,
                "count": f"{count:.2f}", "price": f"{price:.4f}", "time_in_force": "immediate_or_cancel",
                "self_trade_prevention_type": "taker_at_cross", "exchange_index": self.xi}
        return await self.req("POST", "/portfolio/events/orders", body)

    async def cancel(self, oid: str) -> dict:
        if DRY or oid.startswith("dry-"):
            return {"_http_status": 204}
        return await self.req("DELETE", f"/portfolio/events/orders/{oid}",
                              params={"market_ticker": TICKER, "exchange_index": self.xi})

    async def cancel_all(self) -> dict:
        """Cancel only THIS market's orders (other bots may be quoting other markets)."""
        rr = await self.get("/portfolio/orders", {"ticker": TICKER, "status": "resting"})
        n = 0
        for o in rr.get("orders", []):
            if not DRY:
                await self.cancel(o["order_id"])
            n += 1
        return {"_http_status": f"{n} cancelled"}


async def run_ws(rest: KalshiREST, st: State):
    """Order book, public trades and our own fills, pushed by Kalshi."""
    b = st.book
    while True:
        try:
            async with websockets.connect(WS_URL, additional_headers=rest.ws_headers(), ping_interval=20) as ws:
                await ws.send(json.dumps({"id": 1, "cmd": "subscribe", "params": {
                    "channels": ["orderbook_delta", "trade", "fill"], "market_tickers": [TICKER]}}))
                async for raw in ws:
                    d = json.loads(raw)
                    t, m = d.get("type"), d.get("msg", {})
                    now = time.time()
                    if t == "orderbook_snapshot":
                        b.yes = {round(float(p), 4): float(s) for p, s in m.get("yes_dollars_fp", [])}
                        b.no = {round(float(p), 4): float(s) for p, s in m.get("no_dollars_fp", [])}
                        b.ready = True
                    elif t == "orderbook_delta":
                        side = b.yes if m.get("side") == "yes" else b.no
                        p = round(float(m["price_dollars"]), 4)
                        side[p] = side.get(p, 0.0) + float(m["delta_fp"])
                    elif t == "trade":
                        buys_yes = m.get("taker_side") == "yes"
                        n = float(m.get("count_fp") or 0)
                        b.trades.append((now, buys_yes, n))
                        while b.trades and now - b.trades[0][0] > SWEEP_WINDOW_S:
                            b.trades.popleft()
                        vol = sum(c for (_, by, c) in b.trades if by == buys_yes)
                        if vol >= SWEEP_N:
                            # takers buying YES lift asks (our 'ask'); takers selling YES hit bids
                            st.pause(["ask"] if buys_yes else ["bid"], PAUSE_SWEEP_S,
                                     f"sweep: {vol:,.0f} contracts {'bought' if buys_yes else 'sold'} in {SWEEP_WINDOW_S:.0f}s")
                    elif t == "fill":
                        bs = m.get("book_side")
                        buy_yes = (bs == "bid") if bs in ("bid", "ask") else \
                            ((m.get("side") == "yes") == (m.get("action") == "buy"))
                        n = float(m.get("count_fp") or m.get("count") or 0)
                        yp = float(m.get("yes_price_dollars") or 0)
                        fee = 100 * float(m.get("fee_cost") or 0)
                        st.pos += n if buy_yes else -n
                        st.cash_c += (-1 if buy_yes else 1) * 100 * yp * n
                        st.fees_c += fee
                        st.fills += 1
                        st.last_fill_t = now
                        s = "bid" if buy_yes else "ask"
                        o = st.orders.get(s)
                        if o and m.get("order_id") in (None, o["id"]):
                            st.orders[s] = None
                        yb, ya = b.best()
                        mid = None if yb is None or ya is None else 50 * (yb + ya)
                        log(f"FILL {'BOUGHT' if buy_yes else 'SOLD'} {n:g} {YES_NAME} YES @ {100*yp:.0f}c | "
                            f"fee {fee:.2f}c | pos {st.pos:+g} | mid {mid}")
                    if t in ("orderbook_snapshot", "orderbook_delta") and b.ready:
                        yb, ya = b.best()
                        if yb is not None and ya is not None:
                            mid = 50 * (yb + ya)
                            b.mids.append((now, mid))
                            while b.mids and now - b.mids[0][0] > JUMP_WINDOW_S:
                                b.mids.popleft()
                            mv = mid - b.mids[0][1]
                            if abs(mv) >= JUMP_C:
                                st.pause(["bid", "ask"], PAUSE_JUMP_S, f"mid moved {mv:+.1f}c in {JUMP_WINDOW_S:.0f}s")
        except Exception as e:
            log(f"websocket dropped ({str(e)[:80]}); reconnecting")
            b.ready = False
            st.pause(["bid", "ask"], 3, "websocket reconnect")
            await asyncio.sleep(1)


class Gold:
    """Feed state: mid = latest Pyth price, open_mid = the strike, sig_per_rt_s = volatility per sqrt(second)."""
    def __init__(self):
        self.mid = None
        self.mids = deque()          # (t, mid) last few seconds, for move pulls
        self.open_mid = None         # EURC mid when the Kalshi window opened
        self.sig_per_rt_s = None     # EURC volatility per sqrt(second)

    def fair_yes(self, left_s: float):
        if self.mid is None or self.open_mid is None or not self.sig_per_rt_s or left_s <= 0:
            return None, None
        z = (self.mid - self.open_mid) / (self.sig_per_rt_s * math.sqrt(max(left_s, 1.0)))
        return 0.5 * (1 + math.erf(z / math.sqrt(2))), z


async def run_gold(st: State, g: Gold, open_ts: float, rest: KalshiREST):
    """Real feed: Kalshi's Pyth stream (the exact price this market settles on), ~1 update/s.
    Fair value = P(Pyth at close >= strike) from (Pyth now - strike) and Pyth's own volatility.
    Coinbase 1-min candles only seed the volatility until ~5 min of Pyth prints exist."""
    import os, ssl
    feed = PythFeed(PYTH_SYMBOL)
    ftask = asyncio.create_task(feed.run(rest, log))
    ctx = ssl.create_default_context(cafile="/root/.ccr/ca-bundle.crt" if os.path.exists("/root/.ccr/ca-bundle.crt") else None)
    seed, last_seed, last_strike_try, errs = None, 0.0, 0.0, 0
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=4), trust_env=True,
                                         connector=aiohttp.TCPConnector(ssl=ctx)) as s:
            while True:
                try:
                    now = time.time()
                    if now - last_seed > 600:
                        async with s.get(f"https://api.exchange.coinbase.com/products/{SEED_PRODUCT}/candles",
                                         params={"granularity": 60}) as r:
                            cs = await r.json(content_type=None)
                        closes = [c[4] for c in sorted(cs[:120])]
                        rets = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
                        if len(rets) > 20:
                            seed = max(statistics.pstdev(rets), SIG_FLOOR) / math.sqrt(60)
                        last_seed = now
                    pv = feed.vol_per_rt_s()
                    g.sig_per_rt_s = max(pv, SIG_FLOOR / math.sqrt(60)) if pv else seed
                    g.vol_ready = pv is not None      # Coinbase seed overstates volatility: no new positions on it
                    if feed.value is not None:
                        g.mid = feed.value
                    # strike = Pyth at the window open, published by Kalshi as floor_strike
                    if g.open_mid is None and now >= open_ts and now - last_strike_try > 3:
                        last_strike_try = now
                        k = (await asyncio.to_thread(rest._get, f"/markets/{TICKER}")).get("market", {}).get("floor_strike")
                        if k:
                            g.open_mid = float(k)
                            log(f"STRIKE {g.open_mid} (Kalshi) | Pyth {PYTH_SYMBOL} now {feed.value}")
                    mv = feed.move(GOLD_MOVE_WINDOW_S)
                    if g.sig_per_rt_s and abs(mv) >= max(MOVE_FLOOR, GOLD_MOVE_SIGMAS * g.sig_per_rt_s * math.sqrt(GOLD_MOVE_WINDOW_S)):
                        st.pause(["bid", "ask"], PAUSE_GOLD_S, f"Pyth moved {mv:+g} in {GOLD_MOVE_WINDOW_S:.0f}s")
                    if feed.t and now - feed.t > 10:
                        g.mid = None            # stale feed: fair value unavailable, so no new positions
                except Exception as e:
                    errs += 1
                    if errs in (1, 10) or errs % 60 == 0:
                        log(f"feed error #{errs}: {str(e)[:80]}")
                await asyncio.sleep(0.25)
    finally:
        ftask.cancel()


def game_dangerous(g: dict) -> str | None:
    return None


async def main():
    rest = KalshiREST()
    global YES_NAME
    m = rest._get(f"/markets/{TICKER}", {})["market"]
    YES_NAME = m.get("yes_sub_title") or "YES"
    open_ts = datetime.fromisoformat(m["open_time"].replace("Z", "+00:00")).timestamp()
    close_ts = datetime.fromisoformat(m["close_time"].replace("Z", "+00:00")).timestamp()
    gold = Gold()
    xi = int(m.get("exchange_index") if m.get("exchange_index") is not None else 0)
    st = State()
    st.pos = float(rest.position(TICKER))
    od = Orders(rest, xi)
    await od.open()
    r0 = await od.cancel_all()
    log(f"{'DRY RUN' if DRY else 'LIVE'} {TICKER} (YES = {m.get('yes_sub_title')}) | size {SIZE} | cap {MAX_INV} | start pos {st.pos:+g} | "
        f"cancel-all http {r0.get('_http_status')}")
    tasks = [asyncio.create_task(run_ws(rest, st)), asyncio.create_task(run_gold(st, gold, open_ts, rest))]
    end = close_ts
    last_sync = last_status = 0.0
    last_post = {"bid": 0.0, "ask": 0.0}
    try:
        while time.time() < end:
            await asyncio.sleep(TICK_S)
            now = time.time()
            # truth from Kalshi every 2 s: position and which of our orders still rest
            if now - last_sync >= 2:
                last_sync = now
                try:
                    pr = await od.get("/portfolio/positions", {"ticker": TICKER})
                    for p in pr.get("market_positions", []):
                        # Kalshi's position lags fills by ~1 s: only trust it when no fill came in lately
                        if p.get("ticker") == TICKER and now - st.last_fill_t > 4:
                            st.pos = float(p.get("position_fp") or 0)
                    rr = await od.get("/portfolio/orders", {"ticker": TICKER, "status": "resting"})
                    live_ids = {o["order_id"] for o in rr.get("orders", [])}
                    for s in ("bid", "ask"):
                        o = st.orders[s]
                        if o and not DRY and o["id"] not in live_ids and now - o["t"] > 2:
                            st.orders[s] = None
                    tracked = {o["id"] for o in st.orders.values() if o}
                    for o in rr.get("orders", []):
                        if o["order_id"] not in tracked and not DRY:
                            c = await od.cancel(o["order_id"])
                            log(f"cancel orphan order {o['order_id'][:8]} http {c.get('_http_status')}")
                    mk = await od.get(f"/markets/{TICKER}")
                    if mk.get("market", {}).get("status") not in ("active", "open", "initialized", None):
                        log(f"market status {mk['market'].get('status')}: stopping")
                        break
                except Exception as e:
                    log(f"sync error {str(e)[:80]}")
            b = st.book
            if not b.ready:
                continue
            mb, ma = st.orders["bid"], st.orders["ask"]
            yb, ya = b.best(mb and mb["price"], ma and ma["price"], float(SIZE))
            if yb is None or ya is None:
                continue
            mid = 50 * (yb + ya)
            spread = round(100 * (ya - yb))
            left = close_ts - now
            fair, gz = gold.fair_yes(left)
            danger = ("window not open / no gold reference yet" if fair is None
                      else "Pyth volatility warming up (5 min of prints)" if not getattr(gold, "vol_ready", False)
                      else "final minute" if left < STOP_S else None)
            want = {"bid": None, "ask": None}
            opening_ok = OPEN_MIN <= mid <= OPEN_MAX and danger is None
            inside = spread >= 2
            bid_px = round(yb + 0.01, 2) if inside else yb
            ask_px = round(ya - 0.01, 2) if inside else ya
            if bid_px >= ask_px:
                bid_px, ask_px = yb, ya
            # inventory age
            if abs(st.pos) < 1e-9:
                st.inv_since = None
            elif st.inv_since is None:
                st.inv_since = now
            # opening quotes respect pauses; the quote that REDUCES inventory always stays up
            # opening quotes need an edge vs the gold fair value; exits always stay up
            # opening quotes need >= 1c edge vs the Pyth fair value; exits always stay up
            bid_edge_ok = fair is not None and 100 * bid_px <= 100 * fair - EDGE_C
            ask_edge_ok = fair is not None and 100 * ask_px >= 100 * fair + EDGE_C
            if st.pos < 0 or (st.pos < MAX_INV and opening_ok and bid_edge_ok and now >= st.paused_until["bid"]):
                want["bid"] = bid_px
            if st.pos > 0 or (st.pos > -MAX_INV and opening_ok and ask_edge_ok and now >= st.paused_until["ask"]):
                want["ask"] = ask_px
            # over the cap, or held too long: cross the spread to get out
            over = abs(st.pos) - MAX_INV
            aged = st.inv_since is not None and now - st.inv_since >= HOLD_MAX_S
            if (over > 1e-9 or (aged and spread <= CROSS_MAX_SPREAD)) and now - st.last_cross >= CROSS_EVERY_S and now - st.last_fill_t > 1:
                n = int(round(over)) if over > 1e-9 else 1
                s_, px = ("ask", yb) if st.pos > 0 else ("bid", ya)
                o = st.orders[s_]
                if o:
                    await od.cancel(o["id"])
                    st.orders[s_] = None
                r = await od.ioc(s_, px, n)
                st.last_cross = now
                log(f"EXIT-CROSS {'sell' if st.pos > 0 else 'buy back'} {n} {YES_NAME} YES @ {100*px:.0f}c "
                    f"({'over cap' if over > 1e-9 else f'held {now - st.inv_since:.0f}s'}) | http {r.get('_http_status')}")
            for s in ("bid", "ask"):
                o = st.orders[s]
                if o and (want[s] is None or abs(o["price"] - want[s]) > 1e-9):
                    c = await od.cancel(o["id"])
                    st.orders[s] = None
                    if c.get("_http_status") not in (200, 204, 404):
                        log(f"cancel {s} http {c.get('_http_status')} {str(c)[:120]}")
                if want[s] is not None and st.orders[s] is None and now - last_post[s] >= 0.5:
                    r = await od.post(s, want[s])
                    last_post[s] = now
                    if DRY:
                        log(f"DRY quote {s} @ {100*want[s]:.0f}c")
                    oid = r.get("order_id") or (r.get("order") or {}).get("order_id")
                    if r.get("_http_status") in (200, 201) and oid:
                        st.orders[s] = {"id": oid, "price": want[s], "t": now}
                    elif "post only cross" not in str(r):
                        log(f"post {s} @ {100*want[s]:.0f}c http {r.get('_http_status')} {str(r)[:140]}")
            if now - last_status >= 60:
                last_status = now
                g = st.game
                log(f"STATUS mid {mid:.1f} (bid {100*yb:.0f}/ask {100*ya:.0f}, spread {spread}c) | pos {st.pos:+g} | "
                    f"quotes bid {st.orders['bid'] and round(100*st.orders['bid']['price'])} "
                    f"ask {st.orders['ask'] and round(100*st.orders['ask']['price'])} | fills {st.fills} | "
                    f"Pyth {gold.mid} (strike {gold.open_mid}) z {gz if gz is None else round(gz, 2)} "
                    f"fair YES {fair if fair is None else round(100 * fair, 1)}c | {left:.0f}s left"
                    + (f" | out: {danger}" if danger else ""))
    finally:
        for _ in range(4):
            r1 = await od.cancel_all()
            rr = await od.get("/portfolio/orders", {"ticker": TICKER, "status": "resting"})
            if not rr.get("orders"):
                break
            await asyncio.sleep(0.5)
        await asyncio.sleep(1.5)                       # Kalshi's position lags fills
        left_pos = float(rest.position(TICKER))
        if left_pos and not DRY and time.time() < close_ts - 2:
            b = rest.top_of_book(TICKER)
            if left_pos > 0 and b["yes_bid"]:
                r2 = await od.ioc("ask", b["yes_bid"], int(round(left_pos)))
            elif left_pos < 0 and b["yes_ask"]:
                r2 = await od.ioc("bid", b["yes_ask"], int(round(-left_pos)))
            else:
                r2 = {}
            log(f"FLATTEN leftover {left_pos:+g} at the touch: http {r2.get('_http_status')}")
            await asyncio.sleep(1.5)
        log(f"final cancel-all http {r1.get('_http_status')} | pos {rest.position(TICKER):+g} | balance ${rest.balance()}")
        for t in tasks:
            t.cancel()
        await od.session.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
