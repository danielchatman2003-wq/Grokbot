"""Kalshi's Pyth price feed (WebSocket channel pyth_value) for the markets that settle on Pyth:
gold (Metal.XAU/USD), EUR/USD (FX.EUR/USD) and others. Same prices Kalshi settles on, ~1 update/s.

Docs: https://docs.kalshi.com/websockets/pyth-value.md  (subscribe with underlying_tickers)."""
import asyncio
import json
import os
import math
import statistics
import time
from collections import deque

import websockets

from kalshi_client import WS_URL, KalshiREST


class PythFeed:
    def __init__(self, symbol: str):
        self.symbol = symbol
        self.value = None          # latest Pyth price
        self.t = None              # its source time (s)
        self.hist = deque()        # (t, value), last 30 min
        self.connected = False
        self.path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data",
                                 "pyth_" + symbol.replace("/", "_").replace(".", "_") + ".json")

    def load(self) -> None:
        """Prints saved by an earlier run (each bot run covers one window), so volatility is ready at once."""
        try:
            with open(self.path) as f:
                pts = json.load(f)
            cutoff = time.time() - 1800
            self.hist.extend((t, v) for t, v in pts if t >= cutoff)
            if self.hist:
                self.t = self.hist[-1][0]
        except Exception:
            pass

    def save(self) -> None:
        try:
            os.makedirs(os.path.dirname(self.path), exist_ok=True)
            with open(self.path + ".tmp", "w") as f:
                json.dump(list(self.hist), f)
            os.replace(self.path + ".tmp", self.path)
        except Exception:
            pass

    def vol_per_rt_s(self, lookback_s: float = 900, step_s: float = 15):
        """Std dev of step_s-second changes over lookback_s, per sqrt(second). None until ~5 min of prints."""
        if len(self.hist) < 2 or self.hist[-1][0] - self.hist[0][0] < 300:
            return None
        end = self.hist[-1][0]
        pts, j = [], len(self.hist) - 1
        t = end
        while t >= end - lookback_s and j >= 0:
            while j > 0 and self.hist[j][0] > t:
                j -= 1
            pts.append(self.hist[j][1])
            t -= step_s
        rets = [pts[i] - pts[i + 1] for i in range(len(pts) - 1)]
        if len(rets) < 10:
            return None
        return statistics.pstdev(rets) / math.sqrt(step_s)

    def move(self, secs: float) -> float:
        """Price change over the last `secs` seconds."""
        if not self.hist:
            return 0.0
        now_v = self.hist[-1][1]
        for t, v in reversed(self.hist):
            if self.hist[-1][0] - t >= secs:
                return now_v - v
        return now_v - self.hist[0][1]

    def on_message(self, m: dict) -> None:
        if m.get("type") != "pyth_value":
            return
        x = m.get("msg", {})
        if x.get("underlying_ticker") != self.symbol:
            return
        v, t = float(x["value_usd"]), x["source_ts_ms"] / 1000
        if self.t is not None and t <= self.t:
            return
        self.value, self.t = v, t
        self.hist.append((t, v))
        while self.hist and t - self.hist[0][0] > 1800:
            self.hist.popleft()

    async def saver(self) -> None:
        while True:
            await asyncio.sleep(10)
            self.save()

    async def run(self, rest: KalshiREST, log=print) -> None:
        self.load()
        saver = asyncio.create_task(self.saver())
        try:
            await self._run(rest, log)
        finally:
            saver.cancel()
            self.save()

    async def _run(self, rest: KalshiREST, log=print) -> None:
        while True:
            try:
                async with websockets.connect(WS_URL, additional_headers=rest.ws_headers(), ping_interval=20) as ws:
                    await ws.send(json.dumps({"id": 1, "cmd": "subscribe", "params": {
                        "channels": ["pyth_value"], "underlying_tickers": [self.symbol]}}))
                    self.connected = True
                    async for raw in ws:
                        self.on_message(json.loads(raw))
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.connected = False
                log(f"Pyth {self.symbol} feed dropped: {e!r}; reconnecting")
                await asyncio.sleep(2)


if __name__ == "__main__":
    import sys
    sym = sys.argv[1] if len(sys.argv) > 1 else "FX.EUR/USD"
    f = PythFeed(sym)

    async def main():
        task = asyncio.create_task(f.run(KalshiREST()))
        for _ in range(int(sys.argv[2]) if len(sys.argv) > 2 else 10):
            await asyncio.sleep(1)
            print(sym, f.value, f.t)
        task.cancel()
    asyncio.run(main())
