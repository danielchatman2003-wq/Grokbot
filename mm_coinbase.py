"""Coinbase BTC-USD, live, used as the early tick between BRTI prices.

Coinbase and BRTI sit a few dollars apart, so Coinbase's price is never used as it is: price() is Coinbase now plus the average gap between
the two over the last 15 seconds. When Coinbase goes quiet for 2 seconds, price() is None and the bot uses BRTI alone.
"""
import asyncio, json, time
from collections import deque
import websockets
URL = "wss://ws-feed.exchange.coinbase.com"; WARM = 15.0; QUIET = 2.0

class Coinbase:
    def __init__(self, log=print): self.mid = None; self.at = 0.0; self.gaps = deque(); self.on_tick = None; self.log = log; self.n = 0; self.total = 0.0
    def tick(self, bid, ask, now):
        self.mid, self.at = (bid + ask) / 2, now; self.n += 1
        if self.on_tick: self.on_tick()
    def brti(self, p, now):
        """called at every BRTI price, to keep the gap current"""
        if self.mid is not None and now - self.at < QUIET: self.gaps.append((now, p - self.mid)); self.total += p - self.mid
        while self.gaps and now - self.gaps[0][0] > WARM: self.total -= self.gaps.popleft()[1]
    def ready(self, now): return bool(self.gaps) and now - self.at < QUIET and len(self.gaps) >= 40
    def price(self, now): return self.mid + self.total / len(self.gaps) if self.ready(now) else None
    async def run(self):
        while True:
            try:
                async with websockets.connect(URL, ping_interval=10, ping_timeout=10, max_queue=None, compression=None) as ws:
                    await ws.send(json.dumps({"type": "subscribe", "product_ids": ["BTC-USD"], "channels": ["ticker"]})); self.log("Coinbase connected")
                    while True:
                        d = json.loads(await asyncio.wait_for(ws.recv(), 10))
                        if d.get("type") == "ticker" and d.get("best_bid") and d.get("best_ask"): self.tick(float(d["best_bid"]), float(d["best_ask"]), time.time())
            except (OSError, websockets.WebSocketException, asyncio.TimeoutError) as e: self.log(f"Coinbase dropped ({type(e).__name__}), reconnecting")
            await asyncio.sleep(0.5)
