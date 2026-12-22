"""Live market maker for one Kalshi tennis match market (adapted from game_mm2.py).

What it adds over game_mm.py, to cut adverse selection:
  1. Kalshi WebSocket: order book, every trade and our fills pushed live (no 1 s REST polling).
  2. Sweep detection: big taker buying/selling in the last 2 s pulls the side about to be hit at once.
  3. Jump pull: mid moves >= 2c within 3 s -> pull both sides and pause.
  4. Front of queue: when the spread is >= 2c, quote one tick inside (bid+1 / ask-1) instead of joining.
  5. Free ESPN ATP/WTA scoreboard when the match is on it: pull on every game / set change and stay
     out of new positions in tiebreaks. ITF matches are not on ESPN: then Kalshi signals only.
  6. Thin markets: inventory is only crossed out when the spread is <= 3c; otherwise the reducing
     quote sits one tick inside the spread.
Still: 1 contract, post-only, inventory cap 2 (at the cap only the reducing side is quoted), no new
opening quotes once the game looks decided (mid outside 10-90c). Every order is cancelled on exit.

Run:  python3 tennis_mm.py TICKER [--minutes 180]
"""
import asyncio
import json
import sys
import time
import uuid
from collections import deque
from datetime import datetime, timezone

import aiohttp
import websockets

from kalshi_client import API_PREFIX, REST_BASE, WS_URL, KalshiREST, signed_headers

TICKER = next((a for a in sys.argv[1:] if a.startswith("KX")), None)
if not TICKER:
    sys.exit("usage: tennis_mm.py TICKER [--minutes N]")
MINUTES = float(sys.argv[sys.argv.index("--minutes") + 1]) if "--minutes" in sys.argv else 90.0
YES_NAME = "YES"   # set from the market at start
DRY = "--dry-run" in sys.argv
SIZE = 1
MAX_INV = 2
SWEEP_WINDOW_S, SWEEP_N = 2.0, 300         # tennis markets are thin: 300 taker contracts in 2 s is a sweep
JUMP_C, JUMP_WINDOW_S = 3.0, 3.0
PAUSE_JUMP_S, PAUSE_SWEEP_S, PAUSE_GAME_S, PAUSE_SET_S = 6.0, 4.0, 8.0, 20.0
OPEN_MIN, OPEN_MAX = 10.0, 90.0
TICK_S = 0.2
HOLD_MAX_S = 90.0           # inventory older than this is crossed out (only if the spread is <= CROSS_MAX_SPREAD)
CROSS_MAX_SPREAD = 3
CROSS_EVERY_S = 10.0


def now_s() -> str:
    return datetime.now(timezone.utc).strftime("%H:%M:%S.%f")[:-4]


def log(msg: str) -> None:
    print(f"[tennis] {now_s()} {msg}", flush=True)


class Book:
    def __init__(self):
        self.yes = {}      # price -> size (YES bids)
        self.no = {}       # price -> size (NO bids)
        self.trades = deque()          # (t, taker_buys_yes, count)
        self.mids = deque()            # (t, mid)
        self.ready = False

    def best(self):
        yb = max((p for p, s in self.yes.items() if s > 1e-9), default=None)
        nb = max((p for p, s in self.no.items() if s > 1e-9), default=None)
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


async def run_espn(st: State, names: list):
    """Free ESPN tennis scoreboard (ATP/WTA only; ITF matches are not on it). Pull on every game/set change."""
    import os, ssl
    ctx = ssl.create_default_context(cafile="/root/.ccr/ca-bundle.crt" if os.path.exists("/root/.ccr/ca-bundle.crt") else None)
    want = [n.split()[-1].lower() for n in names if n]
    last = None
    errs = 0
    found_logged = False
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=4), trust_env=True,
                                     connector=aiohttp.TCPConnector(ssl=ctx)) as s:
        while True:
            try:
                hit = None
                for lg in ("atp", "wta"):
                    async with s.get(f"https://site.api.espn.com/apis/site/v2/sports/tennis/{lg}/scoreboard") as r:
                        sb = await r.json(content_type=None)
                    for e in sb.get("events", []):
                        for g in e.get("groupings", []):
                            for c in g.get("competitions", []):
                                ps = [x.get("athlete", {}).get("displayName", "") for x in c.get("competitors", [])]
                                if want and all(any(w in p.lower() for p in ps) for w in want):
                                    hit = c
                if hit is None:
                    if not found_logged:
                        log("ESPN: match not on the ATP/WTA scoreboard (ITF isn't covered): trading on Kalshi signals only")
                        found_logged = True
                    await asyncio.sleep(60)
                    continue
                sets = tuple(tuple(int(l.get("value") or 0) for l in x.get("linescores", [])) for x in hit["competitors"])
                st.game = {"sets": sets, "state": hit.get("status", {}).get("type", {}).get("state"),
                           "detail": hit.get("status", {}).get("type", {}).get("detail")}
                if last is None:
                    log(f"ESPN live: {sets} {st.game['detail']}")
                elif sets != last:
                    set_change = len(sets[0]) != len(last[0])
                    st.pause(["bid", "ask"], PAUSE_SET_S if set_change else PAUSE_GAME_S,
                             f"ESPN {'SET' if set_change else 'game'} change: {sets}")
                last = sets
            except Exception as e:
                errs += 1
                if errs in (1, 10) or errs % 60 == 0:
                    log(f"ESPN read error #{errs}: {str(e)[:80]}")
            await asyncio.sleep(2)


def game_dangerous(g: dict) -> str | None:
    """Tiebreaks swing hardest: stay out of new positions at 6-6 in the current set."""
    try:
        cur = [x[-1] for x in g["sets"]]
        if cur[0] >= 6 and cur[1] >= 6:
            return "tiebreak"
    except Exception:
        pass
    return None


async def main():
    rest = KalshiREST()
    global YES_NAME
    m = rest._get(f"/markets/{TICKER}", {})["market"]
    YES_NAME = m.get("yes_sub_title") or "YES"
    ev = rest._get(f"/events/{m['event_ticker']}", {}).get("markets", [])
    players = [x.get("yes_sub_title") for x in ev] or [YES_NAME]
    xi = int(m.get("exchange_index") if m.get("exchange_index") is not None else 0)
    st = State()
    st.pos = float(rest.position(TICKER))
    od = Orders(rest, xi)
    await od.open()
    r0 = await od.cancel_all()
    log(f"{'DRY RUN' if DRY else 'LIVE'} {TICKER} (YES = {m.get('yes_sub_title')}) | size {SIZE} | cap {MAX_INV} | start pos {st.pos:+g} | "
        f"cancel-all http {r0.get('_http_status')}")
    tasks = [asyncio.create_task(run_ws(rest, st)), asyncio.create_task(run_espn(st, players))]
    end = time.time() + MINUTES * 60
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
                    if mk.get("market", {}).get("status") not in ("active", "open", None):
                        log(f"market status {mk['market'].get('status')}: stopping")
                        break
                except Exception as e:
                    log(f"sync error {str(e)[:80]}")
            b = st.book
            if not b.ready:
                continue
            yb, ya = b.best()
            if yb is None or ya is None:
                continue
            mid = 50 * (yb + ya)
            spread = round(100 * (ya - yb))
            danger = game_dangerous(st.game)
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
            if st.pos < 0 or (st.pos < MAX_INV and opening_ok and now >= st.paused_until["bid"]):
                want["bid"] = bid_px
            if st.pos > 0 or (st.pos > -MAX_INV and opening_ok and now >= st.paused_until["ask"]):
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
                    f"match {g.get('sets', 'no ESPN')} {g.get('detail', '')}"
                    + (f" | out: {danger}" if danger else ""))
    finally:
        r1 = await od.cancel_all()
        log(f"final cancel-all http {r1.get('_http_status')} | pos {rest.position(TICKER):+g} | balance ${rest.balance()}")
        for t in tasks:
            t.cancel()
        await od.session.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
