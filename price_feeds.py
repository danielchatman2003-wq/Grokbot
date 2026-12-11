"""Live BTC price feeds: Coinbase trades (fastest) + Kalshi BRTI (settlement index).

Price data only. Each feed calls an optional on_price(source, t_recv_ns) callback right
after updating state, so a strategy can react in the same pass with no sleeps or batching.
"""
import asyncio
import json
import time
from collections import deque
from twap import RollingTWAP
from dataclasses import dataclass, field
from typing import Callable

import requests
import websockets

from kalshi_client import load_kalshi_key, signed_headers

KALSHI_WS_URL = "wss://external-api-ws.kalshi.com/trade-api/ws/v2"
KALSHI_WS_PATH = "/trade-api/ws/v2"
COINBASE_WS_URL = "wss://ws-feed.exchange.coinbase.com"
COINBASE_CANDLES_URL = "https://api.exchange.coinbase.com/products/BTC-USD/candles"

OnPrice = Callable[[str, int], None] | None


@dataclass
class PriceState:
    coinbase_price: float | None = None
    coinbase_ts: float = 0.0          # local time.time() of last update
    brti_price: float | None = None   # raw 5Hz BRTI tick
    brti_ts: float = 0.0
    coinbase_at_brti: float | None = None  # Coinbase price when the last BRTI tick arrived
    brti_avg_60s: float | None = None # Kalshi's rolling 60s average (1Hz channel)
    brti_avg_ts: float = 0.0
    # 1Hz BRTI values (time_ms, price): settlement uses the average of 60 of these
    brti_1s: deque = field(default_factory=lambda: deque(maxlen=180))
    # last 59 one-second BRTI values + running sum, for the real-time rolling 60s average
    roll_vals: deque = field(default_factory=lambda: deque(maxlen=59))
    roll_sum: float = 0.0
    # 1-minute BRTI closes (newest last), for calculate_vol_from_prices
    minute_closes: deque = field(default_factory=lambda: deque(maxlen=60))
    _cur_minute: int | None = None
    # rolling 60s TWAPs, updated on every tick (settlement is a 60s TWAP of BRTI)
    cb_twap: RollingTWAP = field(default_factory=lambda: RollingTWAP(60))
    brti_twap: RollingTWAP = field(default_factory=lambda: RollingTWAP(60))

    def _record_brti(self, price: float, source_ts_ms: int) -> None:
        minute = source_ts_ms // 60_000
        if self._cur_minute is not None and minute != self._cur_minute and self.brti_price is not None:
            self.minute_closes.append(self.brti_price)  # last tick of the finished minute
        self._cur_minute = minute
        self.brti_price = price
        self.brti_ts = time.time()
        self.brti_twap.update(price, self.brti_ts)
        self.coinbase_at_brti = self.coinbase_price

    def _record_1s(self, time_ms: int, price: float) -> None:
        self.brti_1s.append((time_ms, price))
        self.roll_vals.append(price)
        self.roll_sum = sum(self.roll_vals)  # 59 floats, once per second: no drift

    def rolling_avg_live(self) -> float | None:
        """Real-time rolling 60s BRTI average: last 59 one-second values + the live estimate.

        Changes on every Coinbase/BRTI tick. None until 59 seconds of 1Hz data exist.
        """
        if len(self.roll_vals) < 59:
            return None
        est = self.estimated_brti()
        return None if est is None else (self.roll_sum + est) / 60

    def estimated_brti(self) -> float | None:
        """Best guess of BRTI right now: last BRTI + Coinbase's move since that tick."""
        if self.brti_price is None:
            return None
        if self.coinbase_price is None or self.coinbase_at_brti is None:
            return self.brti_price
        return self.brti_price + (self.coinbase_price - self.coinbase_at_brti)

    def age(self, which: str) -> float:
        """Seconds since the last update: 'coinbase', 'brti' or 'avg'."""
        ts = {"coinbase": self.coinbase_ts, "brti": self.brti_ts, "avg": self.brti_avg_ts}[which]
        return time.time() - ts if ts else float("inf")


async def run_coinbase(state: PriceState, on_price: OnPrice = None) -> None:
    sub = {"type": "subscribe", "product_ids": ["BTC-USD"], "channels": ["matches"]}
    while True:
        try:
            async with websockets.connect(COINBASE_WS_URL, ping_interval=20) as ws:
                await ws.send(json.dumps(sub))
                async for raw in ws:
                    t_recv = time.perf_counter_ns()
                    m = json.loads(raw)
                    if m.get("type") in ("match", "last_match"):
                        state.coinbase_price = float(m["price"])
                        state.coinbase_ts = time.time()
                        state.cb_twap.update(state.coinbase_price, state.coinbase_ts)
                        if on_price:
                            on_price("coinbase", t_recv)
        except Exception as e:
            print(f"[coinbase] disconnected: {e!r}; reconnecting in 2s")
            await asyncio.sleep(2)


async def run_kalshi_brti(state: PriceState, on_price: OnPrice = None) -> None:
    key_id, key = load_kalshi_key()
    sub = {"id": 1, "cmd": "subscribe",
           "params": {"channels": ["cfbenchmarks_value_5hz", "cfbenchmarks_value"], "index_ids": ["BRTI"]}}
    while True:
        try:
            async with websockets.connect(KALSHI_WS_URL, ping_interval=20,
                                          additional_headers=signed_headers(key_id, key, "GET", KALSHI_WS_PATH)) as ws:
                await ws.send(json.dumps(sub))
                async for raw in ws:
                    t_recv = time.perf_counter_ns()
                    m = json.loads(raw)
                    t, body = m.get("type"), m.get("msg", {})
                    if body.get("index_id") != "BRTI":
                        if t == "error":
                            print(f"[kalshi] error: {m}")
                        continue
                    if t == "cfbenchmarks_value_5hz":
                        state._record_brti(float(body["value_usd"]), int(body["source_ts_ms"]))
                        if on_price:
                            on_price("brti", t_recv)
                    elif t == "cfbenchmarks_value":
                        d = json.loads(body["data"])
                        state._record_1s(int(d["time"]), float(d["value"]))
                        avg = body.get("avg_60s_data") or {}
                        if avg.get("value") is not None:
                            state.brti_avg_60s = float(avg["value"])
                            state.brti_avg_ts = time.time()
        except Exception as e:
            print(f"[kalshi] disconnected: {e!r}; reconnecting in 2s")
            await asyncio.sleep(2)


def load_coinbase_closes(n: int = 60) -> list[float]:
    """Last n completed 1-minute BTC-USD closes from Coinbase's public REST API (oldest first).

    No API key needed. Returns [] on any error so the bot can still start.
    """
    try:
        r = requests.get(COINBASE_CANDLES_URL, params={"granularity": 60},
                         headers={"User-Agent": "kalshi-btc-bot"}, timeout=10)
        r.raise_for_status()
        candles = r.json()  # [[time, low, high, open, close, volume], ...] newest first
    except Exception as e:
        print(f"[coinbase candles] failed: {e!r}")
        return []
    current_minute_start = int(time.time()) // 60 * 60
    done = [c for c in candles if c[0] < current_minute_start]  # drop the minute still in progress
    done.sort(key=lambda c: c[0])
    return [float(c[4]) for c in done[-n:]]


def seed_minute_closes(state: PriceState, n: int = 60) -> int:
    """Fill state.minute_closes with historical closes. Returns how many were loaded."""
    closes = load_coinbase_closes(n)
    state.minute_closes.extend(closes)
    return len(closes)


async def start_feeds(state: PriceState, seed_history: bool = True,
                      on_price: OnPrice = None) -> list[asyncio.Task]:
    """Seed 1-minute closes from Coinbase history, then start both live feeds.

    Live BRTI closes keep appending to state.minute_closes (max 60), so the oldest
    historical closes roll off and volatility keeps adjusting.
    """
    if seed_history:
        loaded = await asyncio.to_thread(seed_minute_closes, state)
        print(f"[startup] loaded {loaded} one-minute closes from Coinbase")
    return [asyncio.create_task(run_coinbase(state, on_price)),
            asyncio.create_task(run_kalshi_brti(state, on_price))]


if __name__ == "__main__":
    async def demo(seconds: int = 15):
        state = PriceState()
        tasks = await start_feeds(state)
        for _ in range(seconds):
            await asyncio.sleep(1)
            cb, br, avg = state.coinbase_price, state.brti_price, state.brti_avg_60s
            gap = f"{cb - br:+8.2f}" if cb and br else "     n/a"
            print(f"coinbase {cb or 0:>10,.2f} ({state.age('coinbase'):4.1f}s)  "
                  f"BRTI {br or 0:>10,.2f} ({state.age('brti'):4.1f}s)  "
                  f"BRTI 60s avg {avg or 0:>10,.2f}  CB-BRTI {gap}")
        for t in tasks:
            t.cancel()

    asyncio.run(demo())
