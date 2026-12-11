"""Market maker for Kalshi 15-minute BTC markets.

Quotes a YES bid and a YES ask (an ask on YES = buying NO) around our fair value, as post-only
resting orders, and re-checks them on EVERY Coinbase trade, BRTI tick, Coinbase book update
(OBI) and Kalshi book change. Order actions run as async tasks, so a cancel never waits
behind another request.

Quote centre = fair value
             + OBI drift (beta * OBI, only once the live fit is at least weakly significant)
             - inventory skew (shift away from the side we already hold)

Pull rule: if fair value moves so that a resting quote no longer has at least
`--pull-edge` of edge, cancel it immediately (no waiting for the requote throttle).

Safety: max inventory per market, stop quoting `--stop-s` seconds before close, cancel all
on startup / market rollover / shutdown, live orders in a Kalshi order group that
auto-cancels everything if more than `--group-limit` contracts fill in a rolling window.

PAPER mode (default): no orders are sent. Fills are simulated from Kalshi's real public
trades: our bid fills only when a taker sells strictly BELOW our price (they had to go
through our level), so queue position can't flatter us. Markouts (fair value 1s/5s/30s after
each fill vs our fill price) show whether we're earning the spread or getting picked off.
"""
import argparse
import asyncio
import json
import math
import time
from collections import deque
from datetime import datetime

import websockets

from kalshi_client import KalshiAsync, signed_headers
from obi_bot import MIN_SAMPLES, OBIBot
from price_feeds import KALSHI_WS_PATH, KALSHI_WS_URL

MARKOUT_S = (1, 5, 30)
MAX_FEED_AGE_S = 2.0


def tick_size(p: float) -> float:
    return 0.001 if p < 0.10 or p > 0.90 else 0.01


def floor_tick(p: float) -> float:
    t = tick_size(p)
    return round(math.floor(p / t + 1e-9) * t, 4)


def ceil_tick(p: float) -> float:
    t = tick_size(p)
    return round(math.ceil(p / t - 1e-9) * t, 4)


class Quote:
    __slots__ = ("order_id", "price", "count", "busy", "last_change")

    def __init__(self):
        self.order_id: str | None = None  # paper orders get a fake id
        self.price: float | None = None
        self.count = 0
        self.busy = False                  # an order action is in flight
        self.last_change = 0.0


class MarketMaker(OBIBot):
    def __init__(self, live: bool, size: int, half_spread: float, pull_edge: float, max_inv: int,
                 inv_skew: float, stop_s: float, requote_s: float, group_limit: int, band: int, horizon: int,
                 max_disagree: float, center_mode: str):
        super().__init__(live, 1.0, size, max_inv, band, horizon, 0.0)
        self.size, self.half_spread, self.pull_edge = size, half_spread, pull_edge
        self.max_inv, self.inv_skew, self.stop_s, self.requote_s = max_inv, inv_skew, stop_s, requote_s
        self.group_limit = group_limit
        self.api = KalshiAsync(self.rest.key_id, self.rest.key) if live else None
        self.quotes = {"bid": Quote(), "ask": Quote()}
        self.mm_ticker: str | None = None
        self.group_id: str | None = None
        self.halted = False
        self.inv = 0.0                     # net YES contracts this market (+ = long YES)
        self.cash = 0.0                    # $ spent (-) / received (+) on fills this market
        self.fills: list[dict] = []        # all fills this run
        self.pending_markouts: deque = deque()
        self.stats = {"creates": 0, "amends": 0, "cancels": 0, "pulls": 0, "errors": 0, "disagree_skips": 0}
        self.max_disagree = max_disagree
        self.center_mode = center_mode
        self.last_mid: float | None = None
        self.last_center: float | None = None
        self.paper_seq = 0

    # ---------------- signal: OBI drift for the MM (weaker bar than taking) ----------------
    def signal(self) -> tuple[float, bool]:
        f, o = self.trading_fit, self.obi
        if f and o is not None and f["n"] >= MIN_SAMPLES and f["t"] >= 2.0 and f["beta"] > 0 \
                and self.cb_book.ts > time.time() - 1:
            return f["beta"] * o, True
        return 0.0, True  # no proven OBI effect yet: quote on fair value alone

    # ---------------- hot path ----------------
    def on_update(self, source: str, t_recv_ns: int) -> None:
        self.evals += 1
        mom = self.momentum
        if mom is not None:
            if source == "coinbase":
                mom.update("coinbase", self.state.coinbase_price)
            elif source == "brti":
                mom.update("brti", self.state.brti_price)
        if self.ticker != self.mm_ticker:
            self.on_new_market()
            return
        if self.halted or self.ticker is None or self.strike is None:
            return
        self.requote(t_recv_ns)

    def targets(self) -> tuple[float | None, float | None, float | None, float]:
        """(bid price, ask price, centre, fair) or Nones when we shouldn't quote that side."""
        if not self.book_ok or self.state.age("brti") > MAX_FEED_AGE_S:
            return None, None, None, float("nan")
        res = self.model_fair()
        if res is None:
            return None, None, None, float("nan")
        fair, _, seconds_left = res
        self.last_fair = fair
        if seconds_left < self.stop_s or not (0.03 < fair < 0.97):
            return None, None, None, fair
        best_yes_bid = max(self.yes_bids) if self.yes_bids else 0.0
        best_yes_ask = 1 - max(self.no_bids) if self.no_bids else 1.0
        mid = (best_yes_bid + best_yes_ask) / 2
        self.last_mid = mid
        if abs(fair - mid) > self.max_disagree:  # model vs market too far apart: model probably stale
            self.stats["disagree_skips"] += 1
            return None, None, None, fair
        center = fair - self.inv_skew * self.inv
        bid = floor_tick(center - self.half_spread)
        ask = ceil_tick(center + self.half_spread)
        # inventory skew may lean toward fair, but never past the pull threshold
        bid = min(bid, floor_tick(fair - self.pull_edge - 1e-6))
        ask = max(ask, ceil_tick(fair + self.pull_edge + 1e-6))
        # post-only: never cross the book
        if bid >= best_yes_ask:
            bid = floor_tick(best_yes_ask - tick_size(best_yes_ask))
        if ask <= best_yes_bid:
            ask = ceil_tick(best_yes_bid + tick_size(best_yes_bid))
        if self.inv >= self.max_inv or not (0 < bid < 1):
            bid = None
        if self.inv <= -self.max_inv or not (0 < ask < 1):
            ask = None
        return bid, ask, center, fair

    def requote(self, t_recv_ns: int) -> None:
        bid, ask, center, fair = self.targets()
        self.last_center = center
        now = time.monotonic()
        for side, target in (("bid", bid), ("ask", ask)):
            q = self.quotes[side]
            if q.busy:
                continue
            if q.order_id is not None:
                # edge left on the resting quote, judged against fair value right now
                edge = (fair - q.price) if side == "bid" else (q.price - fair)
                unsafe = target is None or math.isnan(fair) or edge < self.pull_edge
                if unsafe:
                    self.stats["pulls"] += 1
                    self.launch(self.do_cancel(side, t_recv_ns), side)
                elif target != q.price and now - q.last_change >= self.requote_s:
                    self.launch(self.do_amend(side, target, t_recv_ns), side)
            elif target is not None and now - q.last_change >= self.requote_s:
                self.launch(self.do_create(side, target, t_recv_ns), side)

    def launch(self, coro, side: str | None = None) -> None:
        if side:
            self.quotes[side].busy = True  # mark before the task runs, so no duplicate actions
        asyncio.get_running_loop().create_task(coro)

    # ---------------- order actions (async, never block the loop) ----------------
    def _lat(self, t_recv_ns: int) -> str:
        return f"tick->send {(time.perf_counter_ns() - t_recv_ns) / 1000:,.0f}us"

    async def do_create(self, side: str, price: float, t_recv_ns: int) -> None:
        q = self.quotes[side]
        q.busy, q.last_change = True, time.monotonic()
        lat = self._lat(t_recv_ns)
        try:
            if not self.live:
                self.paper_seq += 1
                q.order_id, q.price, q.count = f"paper-{self.paper_seq}", price, self.size
            else:
                t0 = time.perf_counter_ns()
                r = await self.api.create(self.ticker, side, price, self.size, self.exchange_index,
                                          order_group_id=self.group_id)
                rt = (time.perf_counter_ns() - t0) / 1000
                if r.get("order_id") and float(r.get("remaining_count") or 0) > 0:
                    q.order_id, q.price, q.count = r["order_id"], price, int(float(r["remaining_count"]))
                elif r.get("order_id"):
                    q.order_id = None  # filled immediately (shouldn't happen with post_only)
                else:
                    self.stats["errors"] += 1
                    print(f"[mm] create {side} @ {price:.4f} failed: {r}")
                    return
                lat += f" | round trip {rt:,.0f}us"
            self.stats["creates"] += 1
            print(f"[mm] {self._t()} QUOTE {side.upper()} {self.size} @ {price:.4f} | {lat}")
        finally:
            q.busy = False

    async def do_amend(self, side: str, price: float, t_recv_ns: int) -> None:
        q = self.quotes[side]
        q.busy, q.last_change = True, time.monotonic()
        try:
            if self.live:
                r = await self.api.amend(q.order_id, self.ticker, side, price, q.count, self.exchange_index)
                if r.get("_http_status") != 200:
                    self.stats["errors"] += 1
                    print(f"[mm] amend {side} failed: {r}; cancelling")
                    await self.api.cancel(q.order_id, self.ticker, self.exchange_index)
                    q.order_id = q.price = None
                    return
                q.order_id = r.get("order_id", q.order_id)
            q.price = price
            self.stats["amends"] += 1
        finally:
            q.busy = False

    async def do_cancel(self, side: str, t_recv_ns: int) -> None:
        q = self.quotes[side]
        q.busy, q.last_change = True, time.monotonic()
        lat = self._lat(t_recv_ns)
        try:
            if self.live and q.order_id:
                t0 = time.perf_counter_ns()
                r = await self.api.cancel(q.order_id, self.ticker, self.exchange_index)
                lat += f" | round trip {(time.perf_counter_ns() - t0) / 1000:,.0f}us"
                if r.get("_http_status") not in (200, 404):
                    self.stats["errors"] += 1
                    print(f"[mm] cancel {side} failed: {r}")
            self.stats["cancels"] += 1
            print(f"[mm] {self._t()} PULL {side.upper()} @ {q.price} | fair {self.last_fair:.3f} | {lat}")
            q.order_id = q.price = None
            q.count = 0
        finally:
            q.busy = False

    async def cancel_everything(self, why: str) -> None:
        if self.live:
            r = await self.api.cancel_all()
            print(f"[mm] cancel all ({why}): http {r.get('_http_status')}")
        for q in self.quotes.values():
            q.order_id = q.price = None
            q.count = 0

    def on_new_market(self) -> None:
        old = self.mm_ticker
        self.mm_ticker = self.ticker
        if old is not None:
            self.report_market(old)
        self.inv, self.cash, self.halted, self.group_id = 0.0, 0.0, False, None
        self.launch(self.start_market())

    async def start_market(self) -> None:
        await self.cancel_everything("new market")
        if self.live and self.ticker:
            r = await self.api.create_order_group(self.group_limit, self.exchange_index)
            self.group_id = r.get("order_group_id")
            print(f"[mm] order group {self.group_id} (auto-cancel after {self.group_limit} contracts filled)")

    # ---------------- fills ----------------
    def record_fill(self, side: str, price: float, count: float, source: str) -> None:
        """side = our resting side that got hit: 'bid' (we bought YES) or 'ask' (we sold YES)."""
        fair = self.last_fair if self.last_fair is not None else float("nan")
        sign = 1 if side == "bid" else -1
        self.inv += sign * count
        self.cash -= sign * count * price
        mid = self.last_mid if self.last_mid is not None else float("nan")
        f = {"t": time.time(), "ticker": self.ticker, "side": side, "price": price, "count": count,
             "fair": fair, "mid": mid, "edge": sign * (fair - price), "edge_mid": sign * (mid - price),
             "markouts": {}}
        self.fills.append(f)
        self.pending_markouts.append(f)
        print(f"[mm] {self._t()} FILL ({source}) {'BOUGHT' if side == 'bid' else 'SOLD'} {count:g} YES @ "
              f"{price:.4f} | fair {fair:.3f} ({100 * f['edge']:+.1f}c) | Kalshi mid {mid:.3f} "
              f"({100 * f['edge_mid']:+.1f}c) | inventory {self.inv:+g}")

    def on_public_trade(self, m: dict) -> None:
        """Paper fills: a taker trading strictly through our price must have hit us."""
        if m.get("market_ticker") != self.ticker:
            return
        px, cnt = float(m["yes_price_dollars"]), float(m["count_fp"])
        taker = m.get("taker_book_side")
        bid, ask = self.quotes["bid"], self.quotes["ask"]
        if taker == "ask" and bid.order_id and px < bid.price:      # taker sold YES below our bid
            n = min(cnt, bid.count)
            self.record_fill("bid", bid.price, n, "paper")
            bid.count -= n
            if bid.count <= 0:
                bid.order_id = bid.price = None
        elif taker == "bid" and ask.order_id and px > ask.price:    # taker bought YES above our ask
            n = min(cnt, ask.count)
            self.record_fill("ask", ask.price, n, "paper")
            ask.count -= n
            if ask.count <= 0:
                ask.order_id = ask.price = None

    def on_my_fill(self, m: dict) -> None:
        """Live fills from the private 'fill' channel."""
        oid = m.get("order_id")
        for side, q in self.quotes.items():
            if q.order_id and oid == q.order_id:
                cnt = float(m.get("count_fp") or m.get("count") or 0)
                px = float(m.get("yes_price_dollars") or q.price)
                self.record_fill(side, px, cnt, "live")
                q.count -= cnt
                if q.count <= 0:
                    q.order_id = q.price = None
                return
        print(f"[mm] fill for an order we don't track: {m}")

    async def run_private_ws(self) -> None:
        """Public trades (paper fills) + our fills / order-group events (live)."""
        while True:
            ticker = self.ticker
            if ticker is None:
                await asyncio.sleep(0.2)
                continue
            try:
                hdrs = signed_headers(self.rest.key_id, self.rest.key, "GET", KALSHI_WS_PATH)
                async with websockets.connect(KALSHI_WS_URL, additional_headers=hdrs, ping_interval=20) as ws:
                    await ws.send(json.dumps({"id": 1, "cmd": "subscribe", "params": {
                        "channels": ["trade"], "market_tickers": [ticker]}}))
                    if self.live:
                        await ws.send(json.dumps({"id": 2, "cmd": "subscribe", "params": {
                            "channels": ["fill", "order_group_updates"]}}))
                    while self.ticker == ticker:
                        try:
                            raw = await asyncio.wait_for(ws.recv(), 1.0)
                        except asyncio.TimeoutError:
                            continue
                        m = json.loads(raw)
                        typ, body = m.get("type"), m.get("msg", {})
                        if typ == "trade" and not self.live:
                            self.on_public_trade(body)
                        elif typ == "fill":
                            self.on_my_fill(body)
                        elif typ == "order_group_updates":
                            print(f"[mm] order group event: {body}")
                            if "trigger" in json.dumps(body).lower():
                                self.halted = True
                                print("[mm] ORDER GROUP TRIGGERED: too many fills too fast. "
                                      "Halted for this market.")
                        elif typ == "error":
                            print(f"[mm] ws error: {m}")
            except Exception as e:
                print(f"[mm] ws disconnected: {e!r}; reconnecting")
                await asyncio.sleep(1)

    # ---------------- reporting ----------------
    async def run_markouts(self) -> None:
        while True:
            await asyncio.sleep(0.5)
            now = time.time()
            best_bid = max(self.yes_bids) if self.yes_bids else None
            best_ask = 1 - max(self.no_bids) if self.no_bids else None
            mid = (best_bid + best_ask) / 2 if best_bid is not None and best_ask is not None else None
            done = []
            for f in self.pending_markouts:
                for h in MARKOUT_S:
                    if h not in f["markouts"] and now - f["t"] >= h and mid is not None \
                            and f["ticker"] == self.ticker:
                        sign = 1 if f["side"] == "bid" else -1
                        f["markouts"][h] = sign * (mid - f["price"])  # vs Kalshi mid, not our model
                if len(f["markouts"]) == len(MARKOUT_S) or f["ticker"] != self.ticker:
                    done.append(f)
            for f in done:
                self.pending_markouts.remove(f)

    def report_market(self, ticker: str) -> None:
        mine = [f for f in self.fills if f["ticker"] == ticker]
        fair = self.last_fair if self.last_fair is not None else float("nan")
        mtm = self.cash + self.inv * fair
        print(f"[mm] === market {ticker} done: {len(mine)} fills, inventory {self.inv:+g}, "
              f"cash {self.cash:+.3f}, marked to fair {mtm:+.3f} (settles at $1/$0) ===")

    async def run_mm_status(self) -> None:
        while True:
            await asyncio.sleep(10)
            b, a = self.quotes["bid"], self.quotes["ask"]
            fair = self.last_fair if self.last_fair is not None else float("nan")
            best_bid = max(self.yes_bids) if self.yes_bids else None
            best_ask = round(1 - max(self.no_bids), 4) if self.no_bids else None
            drift, _ = self.signal()
            print(f"[mm] {self._t()} {self.ticker} | fair {fair:.3f} (OBI drift ${drift:+.2f}) | "
                  f"book {best_bid} / {best_ask} | our {b.price} / {a.price} | inv {self.inv:+g} | "
                  f"mtm {self.cash + self.inv * fair:+.3f} | {self.stats}")
            fills = [f for f in self.fills if len(f["markouts"]) == len(MARKOUT_S)]
            if fills:
                avg = lambda xs: 100 * sum(xs) / len(xs)
                print(f"     fills {len(self.fills)} | edge at fill vs model {avg([f['edge'] for f in self.fills]):+.2f}c, "
                      f"vs Kalshi mid {avg([f['edge_mid'] for f in self.fills]):+.2f}c | Kalshi-mid markouts: "
                      + " | ".join(f"{h}s {avg([f['markouts'][h] for f in fills]):+.2f}c" for h in MARKOUT_S))

    @staticmethod
    def _t() -> str:
        return datetime.now().strftime("%H:%M:%S.%f")[:-3]

    def extra_tasks(self) -> list:
        return super().extra_tasks() + [self.run_private_ws(), self.run_markouts(), self.run_mm_status()]

    async def run(self, seconds: float | None) -> None:
        if self.api:
            await self.api.open()
            await self.cancel_everything("startup")
        try:
            await super().run(seconds)
        finally:
            if self.api:
                await self.cancel_everything("shutdown")
                await self.api.close()
            if self.mm_ticker:
                self.report_market(self.mm_ticker)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--live", action="store_true", help="send REAL orders (default: paper)")
    ap.add_argument("--size", type=int, default=1, help="contracts per quote")
    ap.add_argument("--half-spread", type=float, default=0.02, help="quote this far from fair, $")
    ap.add_argument("--pull-edge", type=float, default=0.005, help="cancel if a quote's edge drops below this, $")
    ap.add_argument("--max-inv", type=int, default=5, help="max net contracts either way per market")
    ap.add_argument("--inv-skew", type=float, default=0.005, help="shift quotes $ per contract of inventory")
    ap.add_argument("--stop-s", type=float, default=30, help="stop quoting this many seconds before close")
    ap.add_argument("--requote-s", type=float, default=0.25, help="min seconds between price changes per side")
    ap.add_argument("--group-limit", type=int, default=10, help="live: auto-cancel all after N contracts fill")
    ap.add_argument("--max-disagree", type=float, default=0.05,
                    help="don't quote when our fair value and Kalshi's mid differ by more than this, $")
    ap.add_argument("--center", choices=("live", "rolling"), default="live",
                    help="fair value centre with >60s left: live price (default) or rolling 60s average")
    ap.add_argument("--band", type=int, default=25)
    ap.add_argument("--horizon", type=int, default=5)
    ap.add_argument("--seconds", type=float, default=None)
    a = ap.parse_args()
    mm = MarketMaker(a.live, a.size, a.half_spread, a.pull_edge, a.max_inv, a.inv_skew, a.stop_s,
                     a.requote_s, a.group_limit, a.band, a.horizon, a.max_disagree, a.center)
    asyncio.run(mm.run(a.seconds))
