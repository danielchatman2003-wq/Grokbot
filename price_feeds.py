"""Live BTC price feeds: Coinbase trades (fastest) + Kalshi BRTI (settlement index).

Price data only. No orders, no strategy.
"""
import asyncio
import base64
import json
import os
import time
from collections import deque
from dataclasses import dataclass, field

import requests
import websockets
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa

KALSHI_WS_URL = "wss://external-api-ws.kalshi.com/trade-api/ws/v2"
KALSHI_WS_PATH = "/trade-api/ws/v2"
COINBASE_WS_URL = "wss://ws-feed.exchange.coinbase.com"
COINBASE_CANDLES_URL = "https://api.exchange.coinbase.com/products/BTC-USD/candles"


@dataclass
class PriceState:
    coinbase_price: float | None = None
    coinbase_ts: float = 0.0          # local time.time() of last update
    brti_price: float | None = None   # raw 5Hz BRTI tick
    brti_ts: float = 0.0
    brti_avg_60s: float | None = None # Kalshi's rolling 60s average (1Hz channel)
    brti_avg_ts: float = 0.0
    # 1-minute BRTI closes (newest last), for calculate_vol_from_prices
    minute_closes: deque = field(default_factory=lambda: deque(maxlen=60))
    _cur_minute: int | None = None

    def _record_brti(self, price: float, source_ts_ms: int) -> None:
        minute = source_ts_ms // 60_000
        if self._cur_minute is not None and minute != self._cur_minute and self.brti_price is not None:
            self.minute_closes.append(self.brti_price)  # last tick of the finished minute
        self._cur_minute = minute
        self.brti_price = price
        self.brti_ts = time.time()

    def age(self, which: str) -> float:
        """Seconds since the last update: 'coinbase', 'brti' or 'avg'."""
        ts = {"coinbase": self.coinbase_ts, "brti": self.brti_ts, "avg": self.brti_avg_ts}[which]
        return time.time() - ts if ts else float("inf")


def _load_kalshi_key():
    key_id = os.environ.get("KALSHI_API_KEY_ID") or open(os.path.expanduser("~/.kalshi/key_id")).read().strip()
    key_path = os.environ.get("KALSHI_PRIVATE_KEY_PATH", os.path.expanduser("~/.kalshi/private_key.pem"))
    with open(key_path, "rb") as f:
        key = serialization.load_pem_private_key(f.read(), None)
    return key_id, key


def _kalshi_headers(key_id, key) -> dict:
    ts = str(int(time.time() * 1000))
    msg = (ts + "GET" + KALSHI_WS_PATH).encode()
    if isinstance(key, rsa.RSAPrivateKey):
        sig = key.sign(msg, padding.PSS(mgf=padding.MGF1(hashes.SHA256()),
                                        salt_length=padding.PSS.DIGEST_LENGTH), hashes.SHA256())
    else:  # Ed25519
        sig = key.sign(msg)
    return {
        "KALSHI-ACCESS-KEY": key_id,
        "KALSHI-ACCESS-SIGNATURE": base64.b64encode(sig).decode(),
        "KALSHI-ACCESS-TIMESTAMP": ts,
    }


async def run_coinbase(state: PriceState) -> None:
    sub = {"type": "subscribe", "product_ids": ["BTC-USD"], "channels": ["matches"]}
    while True:
        try:
            async with websockets.connect(COINBASE_WS_URL, ping_interval=20) as ws:
                await ws.send(json.dumps(sub))
                async for raw in ws:
                    m = json.loads(raw)
                    if m.get("type") in ("match", "last_match"):
                        state.coinbase_price = float(m["price"])
                        state.coinbase_ts = time.time()
        except Exception as e:
            print(f"[coinbase] disconnected: {e!r}; reconnecting in 2s")
            await asyncio.sleep(2)


async def run_kalshi_brti(state: PriceState) -> None:
    key_id, key = _load_kalshi_key()
    sub = {"id": 1, "cmd": "subscribe",
           "params": {"channels": ["cfbenchmarks_value_5hz", "cfbenchmarks_value"], "index_ids": ["BRTI"]}}
    while True:
        try:
            async with websockets.connect(KALSHI_WS_URL, additional_headers=_kalshi_headers(key_id, key),
                                          ping_interval=20) as ws:
                await ws.send(json.dumps(sub))
                async for raw in ws:
                    m = json.loads(raw)
                    t, body = m.get("type"), m.get("msg", {})
                    if body.get("index_id") != "BRTI":
                        if t == "error":
                            print(f"[kalshi] error: {m}")
                        continue
                    if t == "cfbenchmarks_value_5hz":
                        state._record_brti(float(body["value_usd"]), int(body["source_ts_ms"]))
                    elif t == "cfbenchmarks_value":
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


async def start_feeds(state: PriceState, seed_history: bool = True) -> list[asyncio.Task]:
    """Seed 1-minute closes from Coinbase history, then start both live feeds.

    Live BRTI closes keep appending to state.minute_closes (max 60), so the oldest
    historical closes roll off and volatility keeps adjusting.
    """
    if seed_history:
        loaded = await asyncio.to_thread(seed_minute_closes, state)
        print(f"[startup] loaded {loaded} one-minute closes from Coinbase")
    return [asyncio.create_task(run_coinbase(state)), asyncio.create_task(run_kalshi_brti(state))]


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
