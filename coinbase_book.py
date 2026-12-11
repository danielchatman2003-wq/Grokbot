"""Live Coinbase BTC-USD order book (public level2_batch, 50ms batches) + order book imbalance.

OBI(band) = (bid size - ask size) / (bid size + ask size), counting levels within $band of mid.
+1 = only bids near the price (buy pressure), -1 = only asks (sell pressure).
"""
import asyncio
import json
import time
from typing import Callable

import websockets
from sortedcontainers import SortedDict
from twap import RollingTWAP

COINBASE_WS_URL = "wss://ws-feed.exchange.coinbase.com"
OBI_BANDS = (10, 25, 50, 100)


class CoinbaseBook:
    def __init__(self):
        self.bids = SortedDict()  # price -> size
        self.asks = SortedDict()
        self.ts = 0.0             # local time of last update
        self.ready = False
        self.mid_twap = RollingTWAP(60)   # rolling 60s TWAP of the mid, updated on every book change

    def best_bid(self) -> float | None:
        return self.bids.peekitem(-1)[0] if self.bids else None

    def best_ask(self) -> float | None:
        return self.asks.peekitem(0)[0] if self.asks else None

    def mid(self) -> float | None:
        b, a = self.best_bid(), self.best_ask()
        return (b + a) / 2 if b and a else None

    def micro(self) -> float | None:
        """Size-weighted mid: leans toward the side with less size (the likely next tick)."""
        if not self.bids or not self.asks:
            return None
        (b, bs), (a, az) = self.bids.peekitem(-1), self.asks.peekitem(0)
        return (b * az + a * bs) / (bs + az) if bs + az > 0 else (b + a) / 2

    def obi(self, band: float) -> float | None:
        m = self.mid()
        if m is None:
            return None
        bid_sz = sum(self.bids[p] for p in self.bids.irange(m - band, m))
        ask_sz = sum(self.asks[p] for p in self.asks.irange(m, m + band))
        tot = bid_sz + ask_sz
        return (bid_sz - ask_sz) / tot if tot > 0 else 0.0

    def all_obi(self) -> dict[int, float | None]:
        return {b: self.obi(b) for b in OBI_BANDS}

    def _apply(self, side: str, price: str, size: str) -> None:
        book = self.bids if side in ("buy", "bid") else self.asks
        p, s = float(price), float(size)
        if s == 0:
            book.pop(p, None)
        else:
            book[p] = s


async def run_coinbase_book(book: CoinbaseBook, on_update: Callable[[int], None] | None = None) -> None:
    sub = {"type": "subscribe", "product_ids": ["BTC-USD"], "channels": ["level2_batch"]}
    while True:
        try:
            async with websockets.connect(COINBASE_WS_URL, max_size=None, ping_interval=20) as ws:
                await ws.send(json.dumps(sub))
                async for raw in ws:
                    t_recv = time.perf_counter_ns()
                    m = json.loads(raw)
                    typ = m.get("type")
                    if typ == "snapshot":
                        book.bids = SortedDict({float(p): float(s) for p, s in m["bids"]})
                        book.asks = SortedDict({float(p): float(s) for p, s in m["asks"]})
                        book.ready = True
                    elif typ == "l2update":
                        for side, p, s in m["changes"]:
                            book._apply(side, p, s)
                    else:
                        continue
                    book.ts = time.time()
                    mid = book.mid()
                    if mid is not None:
                        book.mid_twap.update(mid, book.ts)
                    if on_update and book.ready:
                        on_update(t_recv)
        except Exception as e:
            book.ready = False
            print(f"[coinbase book] disconnected: {e!r}; reconnecting in 2s")
            await asyncio.sleep(2)


if __name__ == "__main__":
    async def demo(seconds: int = 10):
        book = CoinbaseBook()
        task = asyncio.create_task(run_coinbase_book(book))
        for _ in range(seconds):
            await asyncio.sleep(1)
            if book.ready:
                o = book.all_obi()
                print(f"mid {book.mid():,.2f} spread {book.best_ask() - book.best_bid():.2f} | "
                      + " ".join(f"OBI${b} {v:+.2f}" for b, v in o.items()))
        task.cancel()

    asyncio.run(demo())
