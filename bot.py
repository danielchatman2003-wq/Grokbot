"""Kalshi 15-minute BTC bot: price tick -> fair value -> edge -> IOC order, in one pass.

Single asyncio thread. The price-to-order path has no sleeps, timers or batching:
every Coinbase trade, BRTI tick or order-book change calls evaluate() directly, and
if the edge clears the threshold the IOC order is sent right there.

Fair value is centred on the real-time rolling 60s BRTI average (strike and settlement
are both 60s averages), recomputed on every tick.

Off the hot path (background tasks): volatility refresh every 5s, market rollover
check every 2s, status line every 5s.

DRY RUN by default. Pass --live to send real orders.
"""
import argparse
import asyncio
import json
import time
from datetime import datetime

import websockets

from fair_value import calculate_vol_from_prices, fee, rolling_avg_fair_yes, vol_time_factor
from momentum import StrikeMomentum, format_snapshot
from kalshi_client import KalshiREST, filled_count, signed_headers
from price_feeds import KALSHI_WS_PATH, KALSHI_WS_URL, PriceState, start_feeds

VOL_REFRESH_S = 5.0
MAX_FEED_AGE_S = 2.0       # skip trading if BRTI is older than this
MIN_ORDER_GAP_S = 0.25     # guard against firing a burst of orders on consecutive ticks
MIN_SECONDS_LEFT = 2.0     # don't trade in the final seconds
CLOSER_WINDOW_S = (55.0, 65.0)  # closer entry: around the start of the 60s settlement window


class Bot:
    def __init__(self, live: bool, edge: float, count: int, max_pos: int, closer: bool = False,
                 closer_only: bool = False, closer_dist: float = 25.0, closer_max_price: float = 0.97):
        self.live, self.edge_min, self.count, self.max_pos = live, edge, count, max_pos
        # closer: buy the favourite as the settlement averaging window opens (see CLOSER_WINDOW_S)
        self.closer, self.closer_only = closer or closer_only, closer_only
        self.closer_dist, self.closer_max_price = closer_dist, closer_max_price
        self.closer_done: set[str] = set()
        self.state = PriceState()
        self.rest = KalshiREST()
        self.vol = 8.0
        # current market
        self.ticker: str | None = None
        self.strike: float | None = None
        self.close_ms: int = 0
        self.center_mode = "rolling"  # fair value centre with >60s left: "rolling" 60s avg or "live" price
        self.exchange_index: int = -1  # Kalshi shard the market lives on (-1 = auto-route)
        self.momentum: StrikeMomentum | None = None  # distance-to-strike momentum, per market
        # order book: price -> size. Kalshi books are bids only; asks come from the other side.
        self.yes_bids: dict[float, float] = {}
        self.no_bids: dict[float, float] = {}
        self.book_ok = False
        # risk
        self.position: dict[str, float] = {}   # ticker -> contracts bought this run
        self.last_order_t = 0.0
        self.order_in_flight = False
        # stats
        self.evals = 0
        self.last_fair: float | None = None
        self.last_edges = (0.0, 0.0)

    # ---------------- hot path ----------------
    def on_update(self, source: str, t_recv_ns: int) -> None:
        self.evals += 1
        mom = self.momentum
        if mom is not None:
            if source == "coinbase":
                mom.update("coinbase", self.state.coinbase_price)
            elif source == "brti":
                mom.update("brti", self.state.brti_price)
        if self.order_in_flight or not self.book_ok or self.strike is None:
            return
        st = self.state
        if st.age("brti") > MAX_FEED_AGE_S:
            return
        if self.closer and self.closer_check(source, t_recv_ns):
            return
        if self.closer_only:
            return
        res = self.model_fair()
        if res is None:
            return
        fair, roll, seconds_left = res

        yes_ask = round(1 - max(self.no_bids), 4)
        no_ask = round(1 - max(self.yes_bids), 4)
        yes_edge = fair - yes_ask - fee(yes_ask)
        no_edge = (1 - fair) - no_ask - fee(no_ask)
        self.last_fair, self.last_edges = fair, (yes_edge, no_edge)

        if yes_edge >= no_edge:
            side, ask, edge = "yes", yes_ask, yes_edge
        else:
            side, ask, edge = "no", no_ask, no_edge
        if edge < self.edge_min or not (0 < ask < 1):
            return
        if self.position.get(self.ticker, 0) + self.count > self.max_pos:
            return
        if time.monotonic() - self.last_order_t < MIN_ORDER_GAP_S:
            return

        self.send(side, ask, edge, fair, roll, seconds_left, source, t_recv_ns)

    def closer_check(self, source: str, t_recv_ns: int) -> bool:
        """Final-minute favourite: as the 60s settlement window opens, if BTC is at least
        `closer_dist` from K, buy the side that's ahead at up to `closer_max_price`, once per market.

        NOT PROVEN - opt-in only. The rule was found on 288 markets (Dec 8-11 2026: 36 trades,
        100% won, +6.0c avg), but on the 1,056 OLDER markets it never saw it lost money
        (82 trades, 87.8% won, -2.3c avg). Treat the 3-day result as luck until more data says
        otherwise. Entering earlier (60-180s left) lost money in both samples.
        """
        if self.ticker in self.closer_done or not self.yes_bids or not self.no_bids:
            return False
        seconds_left = (self.close_ms - time.time() * 1000) / 1000
        lo, hi = CLOSER_WINDOW_S
        if not (lo <= seconds_left <= hi):
            return False
        price = self.state.estimated_brti()
        if price is None:
            return False
        dist = price - self.strike
        if abs(dist) < self.closer_dist:
            return False
        side = "yes" if dist > 0 else "no"
        ask = round(1 - max(self.no_bids), 4) if side == "yes" else round(1 - max(self.yes_bids), 4)
        if not (0.5 <= ask <= self.closer_max_price):
            return False
        self.closer_done.add(self.ticker)
        fair_guess = 1.0
        self.send(side, ask, fair_guess - ask - fee(ask), fair_guess, price, seconds_left,
                  f"CLOSER gap ${dist:+.0f}", t_recv_ns)
        return True

    def model_fair(self, use_signal: bool = True) -> tuple[float, float, float] | None:
        """(fair YES, centre price used, seconds left), or None if inputs aren't ready."""
        st = self.state
        price = st.estimated_brti()
        roll = st.rolling_avg_live()
        if self.center_mode == "live" and roll is None:
            roll = price  # live centre doesn't need the 60s warm-up
        if price is None or roll is None or not self.yes_bids or not self.no_bids:
            return None
        if use_signal:
            drift, active = self.signal()
            if not active:
                return None
            price += drift
            roll += drift
        seconds_left = (self.close_ms - time.time() * 1000) / 1000
        if seconds_left < MIN_SECONDS_LEFT:
            return None
        window = None
        if seconds_left < 60:
            start = self.close_ms - 60_000
            window = [p for t, p in st.brti_1s if start <= t < self.close_ms]
        center = roll if self.center_mode == "rolling" else price
        vol = self.vol * vol_time_factor(seconds_left)
        fair = rolling_avg_fair_yes(center, price, self.strike, seconds_left, vol, window)
        return fair, center, seconds_left

    def extra_tasks(self) -> list:
        """Hook for strategies: more coroutines to run alongside the feeds."""
        return []

    def signal(self) -> tuple[float, bool]:
        """Hook for strategies: (expected $ move to add to the price estimate, allowed to trade?)."""
        return 0.0, True

    def send(self, side, ask, edge, fair, price, seconds_left, source, t_recv_ns) -> None:
        self.last_order_t = time.monotonic()
        t_send = time.perf_counter_ns()
        if self.live:
            self.order_in_flight = True
            try:
                resp = self.rest.place_ioc(self.ticker, side, ask, self.count, self.exchange_index)
            except Exception as e:
                resp = {"error": repr(e)}
            finally:
                self.order_in_flight = False
            t_done = time.perf_counter_ns()
            filled = filled_count(resp)
            self.position[self.ticker] = self.position.get(self.ticker, 0) + filled
            status = (f"order {resp['order_id'][:8]}" if resp.get("order_id")
                      else (resp.get("order") or {}).get("status") or resp.get("error") or resp)
            result = f"filled {filled:g}/{self.count} status={status} http={resp.get('_http_status')}"
        else:
            t_done = t_send
            self.position[self.ticker] = self.position.get(self.ticker, 0) + self.count
            result = "DRY RUN (not sent)"
        # Log after the order so printing never delays it.
        print(f"[ORDER] {datetime.now().strftime('%H:%M:%S.%f')} {self.ticker} BUY {self.count} {side.upper()} "
              f"@ {ask:.4f} | fair {fair:.3f} edge {edge:+.3f} | roll60 {price:,.2f} strike {self.strike:,.2f} "
              f"| {seconds_left:.1f}s left | trigger={source}\n"
              f"        tick->send {(t_send - t_recv_ns) / 1000:,.0f} us | send->response "
              f"{(t_done - t_send) / 1000:,.0f} us | {result}")

    # ---------------- order book feed ----------------
    async def run_book(self) -> None:
        while True:
            ticker = self.ticker
            if ticker is None:
                await asyncio.sleep(0.2)
                continue
            self.book_ok = False
            try:
                hdrs = signed_headers(self.rest.key_id, self.rest.key, "GET", KALSHI_WS_PATH)
                async with websockets.connect(KALSHI_WS_URL, additional_headers=hdrs, ping_interval=20) as ws:
                    await ws.send(json.dumps({"id": 1, "cmd": "subscribe", "params": {
                        "channels": ["orderbook_delta"], "market_tickers": [ticker]}}))
                    last_seq = None
                    while self.ticker == ticker:
                        try:
                            raw = await asyncio.wait_for(ws.recv(), 1.0)
                        except asyncio.TimeoutError:
                            continue  # loop re-checks for market rollover
                        t_recv = time.perf_counter_ns()
                        m = json.loads(raw)
                        typ, body = m.get("type"), m.get("msg", {})
                        if typ == "orderbook_snapshot":
                            self.yes_bids = {float(p): float(s) for p, s in body.get("yes_dollars_fp", [])}
                            self.no_bids = {float(p): float(s) for p, s in body.get("no_dollars_fp", [])}
                            last_seq, self.book_ok = m.get("seq"), True
                        elif typ == "orderbook_delta":
                            seq = m.get("seq")
                            if last_seq is not None and seq != last_seq + 1:
                                print(f"[book] sequence gap {last_seq}->{seq}; resubscribing")
                                break
                            last_seq = seq
                            book = self.yes_bids if body["side"] == "yes" else self.no_bids
                            p = float(body["price_dollars"])
                            size = book.get(p, 0.0) + float(body["delta_fp"])
                            if size <= 1e-9:
                                book.pop(p, None)
                            else:
                                book[p] = size
                            self.on_update("book", t_recv)
                        elif typ == "error":
                            print(f"[book] error: {m}")
            except Exception as e:
                print(f"[book] disconnected: {e!r}; reconnecting")
                await asyncio.sleep(1)

    # ---------------- background (off the hot path) ----------------
    async def run_market(self) -> None:
        while True:
            if self.ticker is None or time.time() * 1000 >= self.close_ms:
                try:
                    m = await asyncio.to_thread(self.rest.current_btc15_market)
                except Exception as e:
                    m = None
                    print(f"[market] lookup failed: {e!r}")
                if m and m["ticker"] != self.ticker:
                    self.book_ok = False
                    self.strike = float(m["floor_strike"])
                    self.close_ms = int(datetime.fromisoformat(m["close_time"].replace("Z", "+00:00")).timestamp() * 1000)
                    open_ms = int(datetime.fromisoformat(m["open_time"].replace("Z", "+00:00")).timestamp() * 1000)
                    mom = StrikeMomentum(m["ticker"], self.strike, open_ms, self.close_ms)
                    seeded = await asyncio.to_thread(mom.seed_coinbase_candles)
                    self.momentum = mom
                    self.exchange_index = int(m.get("exchange_index", -1))
                    self.ticker = m["ticker"]
                    print(f"[momentum] seeded {seeded} Coinbase minutes since open")
                    print(f"[market] {self.ticker} strike {self.strike:,.2f} closes {m['close_time']}")
            await asyncio.sleep(2)

    async def run_vol(self) -> None:
        while True:
            self.vol = calculate_vol_from_prices(list(self.state.minute_closes))
            await asyncio.sleep(VOL_REFRESH_S)

    async def run_status(self) -> None:
        while True:
            await asyncio.sleep(5)
            st = self.state
            secs = (self.close_ms - time.time() * 1000) / 1000 if self.close_ms else 0
            ya = round(1 - max(self.no_bids), 4) if self.no_bids else None
            na = round(1 - max(self.yes_bids), 4) if self.yes_bids else None
            roll = st.rolling_avg_live()
            print(f"[status] {self.ticker} {secs:5.0f}s left | roll60 "
                  f"{roll if roll is not None else float('nan'):,.2f} (kalshi avg {st.brti_avg_60s or 0:,.2f}) "
                  f"| BRTI {st.estimated_brti() or 0:,.2f} vs strike "
                  f"{self.strike or 0:,.2f} | vol {self.vol:.2f} | fair "
                  f"{self.last_fair if self.last_fair is not None else float('nan'):.3f} | "
                  f"yes ask {ya} no ask {na} | edges Y{self.last_edges[0]:+.3f} N{self.last_edges[1]:+.3f} | "
                  f"evals {self.evals} | pos {self.position.get(self.ticker, 0):g}")
            if self.momentum is not None:
                print(format_snapshot(self.momentum.snapshot()))

    async def run(self, seconds: float | None) -> None:
        await asyncio.to_thread(self.rest.warm)
        tasks = await start_feeds(self.state, on_price=self.on_update)
        self.vol = calculate_vol_from_prices(list(self.state.minute_closes))
        print(f"[startup] {'LIVE' if self.live else 'DRY RUN'} | edge >= {self.edge_min} | "
              f"count {self.count} | max pos {self.max_pos} | vol {self.vol:.2f}")
        tasks += [asyncio.create_task(c) for c in
                  (self.run_market(), self.run_book(), self.run_vol(), self.run_status(), *self.extra_tasks())]
        try:
            if seconds:
                await asyncio.sleep(seconds)
            else:
                await asyncio.gather(*tasks)
        finally:
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--live", action="store_true", help="send real orders (default: dry run)")
    ap.add_argument("--edge", type=float, default=0.05, help="min edge after fees, in dollars per contract")
    ap.add_argument("--count", type=int, default=1, help="contracts per order")
    ap.add_argument("--max-pos", type=int, default=5, help="max contracts bought per market")
    ap.add_argument("--closer", action="store_true", help="also run the final-minute favourite strategy")
    ap.add_argument("--closer-only", action="store_true", help="run ONLY the closer (no other taking)")
    ap.add_argument("--closer-dist", type=float, default=25.0, help="closer: min $ gap from K")
    ap.add_argument("--closer-max-price", type=float, default=0.97, help="closer: max price to pay")
    ap.add_argument("--seconds", type=float, default=None, help="stop after N seconds")
    a = ap.parse_args()
    asyncio.run(Bot(a.live, a.edge, a.count, a.max_pos, a.closer, a.closer_only, a.closer_dist,
                    a.closer_max_price).run(a.seconds))
