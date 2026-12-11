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
import csv
import json
import math
import os
import time
from collections import deque
from datetime import datetime

import websockets

from fair_value import fee
from kalshi_client import KalshiAsync, signed_headers
from obi_bot import MIN_SAMPLES, OBIBot
from price_feeds import KALSHI_WS_PATH, KALSHI_WS_URL

MARKOUT_S = (1, 5, 30)
FILLS_CSV = os.path.join(os.path.dirname(__file__), "analysis", "output", "mm_fills.csv")
PAPER_STATE = os.path.join(os.path.dirname(__file__), "analysis", "output", "mm_paper_state.json")
FILLS_COLS = ["t", "ticker", "mode", "side", "price", "count", "fair", "mid", "inv_after",
              "markout_1s", "markout_5s", "markout_30s"]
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
    __slots__ = ("order_id", "price", "count", "busy", "last_change", "queue_ahead")

    def __init__(self):
        self.order_id: str | None = None  # paper orders get a fake id
        self.price: float | None = None
        self.count = 0
        self.busy = False                  # an order action is in flight
        self.last_change = 0.0
        self.queue_ahead = 0.0             # paper: contracts resting ahead of us at our price


class MarketMaker(OBIBot):
    def __init__(self, live: bool, size: int, half_spread: float, pull_edge: float, max_inv: int,
                 inv_skew: float, stop_s: float, requote_s: float, group_limit: int, band: int, horizon: int,
                 max_disagree: float, center_mode: str, min_edge: float, toxic_usd: float,
                 obi_pull: float, toxic_cooldown: float, fill_cooldown: float, kalshi_toxic: float,
                 fair_tau: float, exit_edge: float, trend_window: float, trend_cents: float,
                 trend_usd: float, max_lean: float, stop_loss: float, stop_cooldown: float):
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
        self.pos_avg: float | None = None  # average YES price of the open position
        self.fills: list[dict] = []        # all fills this run
        self.pending_markouts: deque = deque()
        self.stats = {"creates": 0, "amends": 0, "cancels": 0, "pulls": 0, "errors": 0, "disagree_skips": 0}
        self.max_disagree = max_disagree
        self.min_edge, self.toxic_usd, self.obi_pull, self.toxic_cooldown = min_edge, toxic_usd, obi_pull, toxic_cooldown
        self.cb_hist: deque = deque(maxlen=400)
        self.mid_hist: deque = deque(maxlen=4000)  # ~30s+ of mid changes for the trend filter
        self.fair_ema: float | None = None
        self.fair_ema_t = 0.0
        self.fair_ema_ticker: str | None = None
        self.fair_tau, self.exit_edge = fair_tau, exit_edge
        self.max_lean = max_lean
        self.stop_loss, self.stop_cooldown = stop_loss, stop_cooldown
        self.stopping = False
        self.last_model: float | None = None
        self.trend_window, self.trend_cents, self.trend_usd = trend_window, trend_cents, trend_usd
        self.last_trend = (0.0, 0.0)
        self.side_pull = {"bid": pull_edge, "ask": pull_edge}
        self.fill_cooldown, self.kalshi_toxic = fill_cooldown, kalshi_toxic
        self.block_until = {"bid": 0.0, "ask": 0.0}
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
        if source == "coinbase" and self.state.coinbase_price is not None:
            self.cb_hist.append((time.monotonic(), self.state.coinbase_price))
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
        # Track Kalshi mid and the trend on every update, quoting or not, so the trend filter
        # has history the moment quoting resumes (and the status line shows it).
        if self.yes_bids and self.no_bids:
            m_now = (max(self.yes_bids) + 1 - max(self.no_bids)) / 2
            if not self.mid_hist or self.mid_hist[-1][1] != m_now:
                self.mid_hist.append((time.monotonic(), m_now))
            self.last_trend = (self.kalshi_mid_move(self.trend_window), self.btc_gap_move(self.trend_window))
        res = self.model_fair()
        if res is None:
            return None, None, None, float("nan")
        raw_fair, _, seconds_left = res
        # Smooth fair over ~fair_tau seconds for quote placement: raw fair jumps 2-3c a second
        # and caused quote/pull churn. Fast danger is handled by the toxic-flow pulls below.
        now_m = time.monotonic()
        if self.fair_ema is None or self.fair_ema_ticker != self.ticker:
            self.fair_ema, self.fair_ema_ticker = raw_fair, self.ticker
        else:
            a = 1 - math.exp(-(now_m - self.fair_ema_t) / self.fair_tau)
            self.fair_ema += a * (raw_fair - self.fair_ema)
        self.fair_ema_t = now_m
        model = self.fair_ema
        self.last_model = model
        best_yes_bid = max(self.yes_bids) if self.yes_bids else 0.0
        best_yes_ask = 1 - max(self.no_bids) if self.no_bids else 1.0
        mid = (best_yes_bid + best_yes_ask) / 2
        self.last_mid = mid
        # Anchor to Kalshi's own price; our model only leans it by up to max_lean. Paper run on
        # KXBTC15M-26DEC111430-30: the raw model sat 2.2c from Kalshi on average, so quotes built
        # on it were in the wrong place and the disagreement check switched us off most of the time.
        if abs(model - mid) > self.max_disagree:  # model wildly off: don't lean on it at all
            self.stats["disagree_skips"] += 1
            lean = 0.0
        else:
            lean = max(-self.max_lean, min(self.max_lean, model - mid))
        fair = mid + lean
        self.last_fair = fair
        if seconds_left < self.stop_s or not (0.03 < mid < 0.97):
            return None, None, None, fair
        # Selective top-of-book quoting. Quotes deeper than the best price only fill when the market
        # sweeps through them (paper run: -3 to -4c markouts), so we only quote AT the best price
        # (or 1 tick better) and only when that price still has `min_edge` vs fair after skew.
        center = fair - self.inv_skew * self.inv
        bid = ask = None
        # Required edge per side. The side that REDUCES inventory only needs to be at fair value
        # (exit_edge, default 0): holding risk is worse than giving up the spread. Paper run: held
        # 1 YES bought at 42c all the way down to 28c because the exit quote still wanted +1c.
        bid_need = self.exit_edge if self.inv <= -1 else self.min_edge
        ask_need = self.exit_edge if self.inv >= 1 else self.min_edge
        bid_pull = min(self.pull_edge, bid_need)
        ask_pull = min(self.pull_edge, ask_need)
        self.side_pull = {"bid": bid_pull, "ask": ask_pull}
        for cand in (best_yes_bid + tick_size(best_yes_bid), best_yes_bid):  # improve first, else join
            cand = round(cand, 4)
            if 0 < cand < best_yes_ask and center - cand >= bid_need and fair - cand >= bid_pull:
                bid = cand
                break
        for cand in (best_yes_ask - tick_size(best_yes_ask), best_yes_ask):
            cand = round(cand, 4)
            if best_yes_bid < cand < 1 and cand - center >= ask_need and cand - fair >= ask_pull:
                ask = cand
                break
        # Toxic flow: Coinbase moving fast, or the Coinbase book leaning hard, against a side -> step away
        mv = self.cb_move_1s()
        now = time.monotonic()
        kmv = self.kalshi_mid_move()  # Kalshi itself repricing: other traders know something
        if mv <= -self.toxic_usd or kmv <= -self.kalshi_toxic or \
                (self.obi is not None and self.obi <= -self.obi_pull):
            self.block_until["bid"] = max(self.block_until["bid"], now + self.toxic_cooldown)
        if mv >= self.toxic_usd or kmv >= self.kalshi_toxic or \
                (self.obi is not None and self.obi >= self.obi_pull):
            self.block_until["ask"] = max(self.block_until["ask"], now + self.toxic_cooldown)
        if now < self.block_until["bid"]:
            bid = None
        if now < self.block_until["ask"]:
            ask = None
        # Trend filter: only provide liquidity on the side the market is moving TOWARD.
        # Slow grinds slip past the fast toxic pulls (paper run: bought YES at 42c, it slid to 28c
        # over minutes). The exit side stays allowed so a wrong-way position can still be closed.
        k_trend, b_trend = self.last_trend
        falling = k_trend <= -self.trend_cents or b_trend <= -self.trend_usd
        rising = k_trend >= self.trend_cents or b_trend >= self.trend_usd
        if falling and not self.inv <= -1:
            bid = None   # don't buy YES into a falling market (unless it closes a short)
        if rising and not self.inv >= 1:
            ask = None   # don't sell YES into a rising market (unless it closes a long)
        if bid is None:
            bid = -1.0  # sentinel: no quote (checked below)
        if ask is None:
            ask = 2.0
        if self.quote_size("bid") < 1 or not (0 < bid < 1):
            bid = None
        if self.quote_size("ask") < 1 or not (0 < ask < 1):
            ask = None
        return bid, ask, center, fair

    def quote_size(self, side: str) -> int:
        """Never quote more than the room left under max inventory."""
        room = self.max_inv - self.inv if side == "bid" else self.max_inv + self.inv
        return max(0, min(self.size, int(math.floor(room + 1e-6))))

    def kalshi_mid_move(self, window: float = 2.0) -> float:
        """Kalshi mid change over the last `window` seconds."""
        h = self.mid_hist
        if len(h) < 2:
            return 0.0
        now_t, now_m = h[-1]
        for t, mid in reversed(h):
            if now_t - t >= window:
                return now_m - mid
        return now_m - h[0][1]

    def btc_gap_move(self, window: float = 30.0) -> float:
        """Change in BRTI's distance from K over the last `window` seconds ($)."""
        mom = self.momentum
        if mom is None:
            return 0.0
        s = mom.series["brti"]
        if not s.dist:
            return 0.0
        past = s.at_or_before(int(time.time() * 1000 - window * 1000))
        return 0.0 if past is None else s.dist[-1] - past

    def cb_move_1s(self) -> float:
        """Coinbase price change over roughly the last second."""
        h = self.cb_hist
        if len(h) < 2:
            return 0.0
        now_t, now_p = h[-1]
        for t, p in reversed(h):
            if now_t - t >= 1.0:
                return now_p - p
        return now_p - h[0][1]

    def check_stop_loss(self, t_recv_ns: int) -> bool:
        """Exit now (IOC, taker) if the position is down `stop_loss` per contract at the price we
        could sell at right now. Paper test: a YES bought at 42c rode down to ~0.5c because the
        resting exit quote at fair value never got hit in a fast slide."""
        if abs(self.inv) < 1e-9 or self.stopping or not self.yes_bids or not self.no_bids:
            return False
        best_bid = max(self.yes_bids)
        best_ask = 1 - max(self.no_bids)
        if self.pos_avg is None:      # resumed position with no fill history: use cash as best guess
            self.pos_avg = -self.cash / self.inv if self.cash else (best_bid + best_ask) / 2
        avg = self.pos_avg            # average YES price paid (long) or received (short)
        if self.inv > 0:
            loss, exit_side, exit_px = avg - best_bid, "ask", best_bid   # sell YES at the bid
        else:
            loss, exit_side, exit_px = best_ask - avg, "bid", best_ask   # buy YES back at the ask
        if loss < self.stop_loss:
            return False
        self.stopping = True
        self.stats["stops"] = self.stats.get("stops", 0) + 1
        for s in ("bid", "ask"):
            self.block_until[s] = max(self.block_until[s], time.monotonic() + self.stop_cooldown)
        self.launch(self.do_stop(exit_side, exit_px, abs(self.inv), avg, loss, t_recv_ns))
        return True

    async def do_stop(self, side: str, px: float, count: float, avg: float, loss: float, t_recv_ns: int) -> None:
        lat = self._lat(t_recv_ns)
        try:
            for s, q in self.quotes.items():  # pull resting quotes first
                if q.order_id and not q.busy:
                    q.busy = True
                    await self.do_cancel(s, t_recv_ns)
            held = "YES" if side == "ask" else "NO"
            print(f"[mm] {self._t()} STOP-LOSS: {count:g} {held} down {100 * loss:.1f}c/contract "
                  f"(avg {avg:.3f}) -> exit now at YES {px:.3f} | {lat}")
            if not self.live:
                self.record_fill(side, px, count, "paper STOP (taker)")
                self.cash -= fee(px) * count  # taker fee on the exit
            else:
                r = await self.api.ioc(self.ticker, side, px, count, self.exchange_index)
                filled = float(r.get("fill_count") or 0)
                print(f"[mm] stop IOC: filled {filled:g}/{count:g} http {r.get('_http_status')} {r if not filled else ''}")
                if filled > 0:  # the fill channel won't match this order to a quote, so book it here
                    avg_px = float(r.get("average_fill_price") or px)
                    self.record_fill(side, avg_px, filled, "live STOP (taker)")
                    self.cash -= float(r.get("average_fee_paid") or fee(avg_px)) * filled
        finally:
            self.stopping = False

    def requote(self, t_recv_ns: int) -> None:
        if self.check_stop_loss(t_recv_ns):
            return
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
                unsafe = target is None or math.isnan(fair) or edge < self.side_pull.get(side, self.pull_edge)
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
                q.order_id, q.price, q.count = f"paper-{self.paper_seq}", price, self.quote_size(side)
                q.queue_ahead = self.size_at(side, price)
            else:
                t0 = time.perf_counter_ns()
                r = await self.api.create(self.ticker, side, price, self.quote_size(side), self.exchange_index,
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
            what = f"BID for YES @ {price:.3f}" if side == "bid" else f"BID for NO @ {1 - price:.3f}"
            print(f"[mm] {self._t()} QUOTE {what} | {lat}")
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
            q.queue_ahead = self.size_at(side, price)  # a price change sends us to the back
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
            what = f"YES bid @ {q.price}" if side == "bid" or q.price is None else f"NO bid @ {1 - q.price:.3f}"
            print(f"[mm] {self._t()} PULL {what} | fair YES {self.last_fair:.3f} | {lat}")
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
        self.pos_avg = None
        self.launch(self.start_market())

    async def start_market(self) -> None:
        await self.cancel_everything("new market")
        # Pick up any position we already hold in this market (after a restart or crash).
        # Before this, a restart reset inventory to 0 and orphaned a paper YES bought at 42c.
        try:
            if self.live:
                held = await asyncio.to_thread(self.rest.market_position, self.ticker)
                self.inv, self.cash = held, 0.0
            else:
                st = self.load_paper_state().get(self.ticker, {})
                self.inv, self.cash = float(st.get("inv", 0.0)), float(st.get("cash", 0.0))
            if self.inv:
                print(f"[mm] resuming {self.ticker} holding {self.inv:+g} "
                      f"({'YES' if self.inv > 0 else 'NO'}) - managing it, not starting flat")
        except Exception as e:
            self.halted = True
            print(f"[mm] couldn't load position for {self.ticker}: {e!r}. Halted for this market "
                  f"rather than trade blind.")
        if self.live and self.ticker:
            r = await self.api.create_order_group(self.group_limit, self.exchange_index)
            self.group_id = r.get("order_group_id")
            print(f"[mm] order group {self.group_id} (auto-cancel after {self.group_limit} contracts filled)")

    # ---------------- fills ----------------
    def record_fill(self, side: str, price: float, count: float, source: str) -> None:
        """side = our resting side that got hit: 'bid' (we bought YES) or 'ask' (we sold YES)."""
        fair = self.last_fair if self.last_fair is not None else float("nan")
        sign = 1 if side == "bid" else -1
        old_inv = self.inv
        self.inv = round(self.inv + sign * count, 2)   # avoid 4.9999 < 5 float drift
        self.cash -= sign * count * price
        # Average price of the position still open. Paper run: the stop-loss used total cash / inv,
        # which still held the loss of an already-closed trade, and stopped out a fresh NO at once.
        if abs(self.inv) < 1e-9:
            self.pos_avg = None
        elif old_inv == 0 or (old_inv > 0) != (self.inv > 0):
            self.pos_avg = price                      # new position, or flipped through zero
        elif abs(self.inv) > abs(old_inv):            # adding to it
            self.pos_avg = (self.pos_avg * abs(old_inv) + price * count) / abs(self.inv)
        # reducing: average of what's left doesn't change
        # 2. step back from this side after a fill: fills in a burst mean we're being swept
        self.block_until[side] = max(self.block_until[side], time.monotonic() + self.fill_cooldown)
        mid = self.last_mid if self.last_mid is not None else float("nan")
        f = {"t": time.time(), "ticker": self.ticker, "side": side, "price": price, "count": count,
             "fair": fair, "mid": mid, "edge": sign * (fair - price), "edge_mid": sign * (mid - price),
             "markouts": {}, "inv_after": self.inv}
        self.fills.append(f)
        self.pending_markouts.append(f)
        if not self.live:
            self.save_paper_state()
        what = f"BUY {count:g} YES @ {price:.3f}" if side == "bid" else f"BUY {count:g} NO @ {1 - price:.3f}"
        print(f"[mm] {self._t()} FILL ({source}) {what} | fair YES {fair:.3f} ({100 * f['edge']:+.1f}c) | "
              f"Kalshi mid YES {mid:.3f} ({100 * f['edge_mid']:+.1f}c) | net position "
              f"{'%g YES' % self.inv if self.inv >= 0 else '%g NO' % -self.inv}")

    def size_at(self, side: str, price: float) -> float:
        """Contracts already resting at this YES price on our side (we join behind them)."""
        if side == "bid":
            return self.yes_bids.get(round(price, 4), 0.0)
        return self.no_bids.get(round(1 - price, 4), 0.0)

    def on_public_trade(self, m: dict) -> None:
        """Paper fills with queue position: trades through our price fill us; trades AT our price
        first use up the contracts that were resting ahead of us when we joined."""
        if m.get("market_ticker") != self.ticker:
            return
        px, cnt = round(float(m["yes_price_dollars"]), 4), float(m["count_fp"])
        taker = m.get("taker_book_side")
        for side, hit in (("bid", taker == "ask"), ("ask", taker == "bid")):
            q = self.quotes[side]
            if not hit or not q.order_id:
                continue
            through = px < q.price if side == "bid" else px > q.price
            at = px == q.price
            if through:
                n = min(cnt, q.count)
            elif at:
                q.queue_ahead -= cnt
                n = min(-q.queue_ahead, q.count) if q.queue_ahead < 0 else 0
                q.queue_ahead = max(q.queue_ahead, 0)
            else:
                continue
            if n > 0:
                self.record_fill(side, q.price, n, "paper" + (" thru" if through else " queue"))
                q.count -= n
                if q.count <= 0:
                    q.order_id = q.price = None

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
                self.log_fill(f)

    @staticmethod
    def load_paper_state() -> dict:
        try:
            return json.load(open(PAPER_STATE))
        except (OSError, ValueError):
            return {}

    def save_paper_state(self) -> None:
        st = self.load_paper_state()
        st[self.ticker] = {"inv": self.inv, "cash": self.cash}
        os.makedirs(os.path.dirname(PAPER_STATE), exist_ok=True)
        json.dump(st, open(PAPER_STATE, "w"))

    def log_fill(self, f: dict) -> None:
        """Append a finished fill (with its markouts) to analysis/output/mm_fills.csv."""
        os.makedirs(os.path.dirname(FILLS_CSV), exist_ok=True)
        new = not os.path.exists(FILLS_CSV)
        with open(FILLS_CSV, "a", newline="") as fh:
            w = csv.writer(fh)
            if new:
                w.writerow(FILLS_COLS)
            mk = f["markouts"]
            w.writerow([f"{f['t']:.3f}", f["ticker"], "live" if self.live else "paper", f["side"],
                        f["price"], f["count"], round(f["fair"], 4), round(f["mid"], 4), f["inv_after"],
                        *[round(mk[h], 4) if h in mk else "" for h in MARKOUT_S]])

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
            model = self.last_model if self.last_model is not None else float("nan")
            print(f"[mm] {self._t()} {self.ticker} | quote centre {fair:.3f} (model {model:.3f}, OBI drift ${drift:+.2f}) | "
                  f"book {best_bid} / {best_ask} | our {b.price} / {a.price} | trend Kalshi "
                  f"{100 * self.last_trend[0]:+.1f}c BTC ${self.last_trend[1]:+.0f} | inv {self.inv:+g} | "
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
    ap.add_argument("--half-spread", type=float, default=0.02, help="(unused: quotes now sit at the best price)")
    ap.add_argument("--pull-edge", type=float, default=0.005, help="cancel if a quote's edge drops below this, $")
    ap.add_argument("--max-inv", type=int, default=5, help="max net contracts either way per market")
    ap.add_argument("--inv-skew", type=float, default=0.01, help="shift quotes $ per contract of inventory")
    ap.add_argument("--stop-s", type=float, default=30, help="stop quoting this many seconds before close")
    ap.add_argument("--requote-s", type=float, default=0.25, help="min seconds between price changes per side")
    ap.add_argument("--group-limit", type=int, default=10, help="live: auto-cancel all after N contracts fill")
    ap.add_argument("--max-disagree", type=float, default=0.05,
                    help="if our model is further than this from Kalshi's mid, ignore the model (no lean), $")
    ap.add_argument("--max-lean", type=float, default=0.01,
                    help="quotes are centred on Kalshi's mid; our model may lean them by at most this, $")
    ap.add_argument("--center", choices=("live", "rolling"), default="live",
                    help="fair value centre with >60s left: live price (default) or rolling 60s average")
    ap.add_argument("--min-edge", type=float, default=0.004,
                    help="only quote at/just inside the best price when it has this edge vs fair, $")
    ap.add_argument("--toxic-usd", type=float, default=10.0,
                    help="pull the side Coinbase is moving against if it moves this many $ in 1s")
    ap.add_argument("--obi-pull", type=float, default=0.5, help="pull the side Coinbase OBI leans against")
    ap.add_argument("--toxic-cooldown", type=float, default=2.0, help="seconds to stay off after a toxic signal")
    ap.add_argument("--fill-cooldown", type=float, default=3.0, help="seconds off a side after it gets filled")
    ap.add_argument("--kalshi-toxic", type=float, default=0.015,
                    help="pull the side Kalshi's mid is moving against if it moves this much in 2s, $")
    ap.add_argument("--fair-tau", type=float, default=1.0, help="seconds of smoothing on fair value for quoting")
    ap.add_argument("--exit-edge", type=float, default=0.0,
                    help="edge required on the side that reduces inventory (0 = exit at fair value), $")
    ap.add_argument("--trend-window", type=float, default=30.0, help="seconds to measure the trend over")
    ap.add_argument("--trend-cents", type=float, default=0.02,
                    help="Kalshi mid move over the window that counts as a trend, $")
    ap.add_argument("--trend-usd", type=float, default=15.0,
                    help="BTC distance-to-K move over the window that counts as a trend, $")
    ap.add_argument("--stop-loss", type=float, default=0.05,
                    help="exit with an IOC if the position is down this much per contract, $")
    ap.add_argument("--stop-cooldown", type=float, default=10.0, help="seconds to stay out after a stop")
    ap.add_argument("--band", type=int, default=25)
    ap.add_argument("--horizon", type=int, default=5)
    ap.add_argument("--seconds", type=float, default=None)
    a = ap.parse_args()
    mm = MarketMaker(a.live, a.size, a.half_spread, a.pull_edge, a.max_inv, a.inv_skew, a.stop_s,
                     a.requote_s, a.group_limit, a.band, a.horizon, a.max_disagree, a.center,
                     a.min_edge, a.toxic_usd, a.obi_pull, a.toxic_cooldown, a.fill_cooldown, a.kalshi_toxic,
                     a.fair_tau, a.exit_edge, a.trend_window, a.trend_cents, a.trend_usd,
                     a.max_lean, a.stop_loss, a.stop_cooldown)
    asyncio.run(mm.run(a.seconds))
