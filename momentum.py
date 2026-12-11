"""Momentum measured from the price to beat (floor_strike), for Coinbase and 5Hz BRTI.

Every reading is distance = price - strike. Positive = above the price to beat.

Hot path: update() is an O(1) append. snapshot() does the lookbacks (bisect) and is
meant for status lines / logging / strategy, not every tick unless needed.
"""
import bisect
import time

import requests

LOOKBACKS_S = (5, 15, 30, 60, 180)
COINBASE_MIN_GAP_MS = 100  # Coinbase can print dozens of trades a second; sample at 10Hz max


class _Series:
    __slots__ = ("ts", "dist", "hi", "lo")

    def __init__(self):
        self.ts: list[int] = []      # ms
        self.dist: list[float] = []  # price - strike
        self.hi = float("-inf")
        self.lo = float("inf")

    def add(self, ts_ms: int, d: float) -> None:
        self.ts.append(ts_ms)
        self.dist.append(d)
        if d > self.hi:
            self.hi = d
        if d < self.lo:
            self.lo = d

    def at_or_before(self, ts_ms: int) -> float | None:
        i = bisect.bisect_right(self.ts, ts_ms) - 1
        return self.dist[i] if i >= 0 else None

    def window_low(self, since_ms: int) -> float | None:
        i = bisect.bisect_left(self.ts, since_ms)
        return min(self.dist[i:]) if i < len(self.dist) else None

    def velocity(self, since_ms: int) -> float | None:
        """Least-squares slope of distance over the window, in $/second."""
        i = bisect.bisect_left(self.ts, since_ms)
        n = len(self.ts) - i
        if n < 3:
            return None
        t0 = self.ts[i]
        xs = [(t - t0) / 1000 for t in self.ts[i:]]
        ys = self.dist[i:]
        mx, my = sum(xs) / n, sum(ys) / n
        sxx = sum((x - mx) ** 2 for x in xs)
        if sxx == 0:
            return None
        return sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sxx


class StrikeMomentum:
    def __init__(self, ticker: str, strike: float, open_ms: int, close_ms: int):
        self.ticker, self.strike, self.open_ms, self.close_ms = ticker, strike, open_ms, close_ms
        self.series = {"coinbase": _Series(), "brti": _Series()}
        self._last_cb_ms = 0

    def update(self, source: str, price: float, ts_ms: int | None = None) -> None:
        """Hot path. source = 'coinbase' or 'brti'."""
        ts_ms = ts_ms or int(time.time() * 1000)
        if source == "coinbase":
            if ts_ms - self._last_cb_ms < COINBASE_MIN_GAP_MS:
                return
            self._last_cb_ms = ts_ms
        s = self.series.get(source)
        if s is not None:
            s.add(ts_ms, price - self.strike)

    def seed_coinbase_candles(self) -> int:
        """Back-fill Coinbase 1-minute closes since the market opened (for a mid-market start)."""
        try:
            r = requests.get("https://api.exchange.coinbase.com/products/BTC-USD/candles",
                             params={"granularity": 60}, headers={"User-Agent": "kalshi-btc-bot"}, timeout=10)
            r.raise_for_status()
            candles = sorted(r.json())
        except Exception as e:
            print(f"[momentum] candle seed failed: {e!r}")
            return 0
        now_ms = int(time.time() * 1000)
        n = 0
        for t, lo, hi, o, c, v in candles:
            end_ms = (t + 60) * 1000
            if t * 1000 >= self.open_ms and end_ms <= now_ms:
                s = self.series["coinbase"]
                s.add(end_ms, c - self.strike)
                s.hi, s.lo = max(s.hi, hi - self.strike), min(s.lo, lo - self.strike)
                n += 1
        return n

    def snapshot(self, now_ms: int | None = None) -> dict:
        now_ms = now_ms or int(time.time() * 1000)
        out = {"strike": self.strike, "seconds_left": (self.close_ms - now_ms) / 1000}
        for name, s in self.series.items():
            if not s.dist:
                out[name] = None
                continue
            cur = s.dist[-1]
            changes = {}
            for lb in LOOKBACKS_S:
                past = s.at_or_before(now_ms - lb * 1000)
                changes[lb] = None if past is None else cur - past
            out[name] = {
                "distance": cur,
                "change": changes,                        # how the gap to the strike moved
                "velocity_15s": s.velocity(now_ms - 15_000),  # $/s toward (+) or away (-) from above
                "low_60s": s.window_low(now_ms - 60_000), # closest it came to the strike, last 60s
                "high_since_open": s.hi,
                "low_since_open": s.lo,
            }
        return out


def format_snapshot(snap: dict) -> str:
    def f(x, w=8):
        return f"{x:+{w}.2f}" if x is not None else " " * (w - 3) + "n/a"
    lines = [f"price to beat {snap['strike']:,.2f} | {snap['seconds_left']:.0f}s left"]
    for name in ("coinbase", "brti"):
        m = snap.get(name)
        if not m:
            lines.append(f"  {name:8} no data")
            continue
        ch = "  ".join(f"{lb}s {f(v, 7)}" for lb, v in m["change"].items())
        lines.append(f"  {name:8} dist {f(m['distance'])} | change {ch} | vel15 {f(m['velocity_15s'], 6)}$/s "
                     f"| low60 {f(m['low_60s'])} | open hi {f(m['high_since_open'])} lo {f(m['low_since_open'])}")
    return "\n".join(lines)


if __name__ == "__main__":
    import asyncio
    from datetime import datetime

    from kalshi_client import KalshiREST
    from price_feeds import PriceState, start_feeds

    async def demo(seconds: int = 30):
        m = KalshiREST().current_btc15_market()
        iso = lambda s: int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000)
        mom = StrikeMomentum(m["ticker"], float(m["floor_strike"]), iso(m["open_time"]), iso(m["close_time"]))
        print(f"{m['ticker']}: seeded {mom.seed_coinbase_candles()} Coinbase minutes since open")
        state = PriceState()

        def on_price(source, _t):
            mom.update(source, state.coinbase_price if source == "coinbase" else state.brti_price)

        tasks = await start_feeds(state, seed_history=False, on_price=on_price)
        for _ in range(seconds // 5):
            await asyncio.sleep(5)
            print(format_snapshot(mom.snapshot()), "\n")
        for t in tasks:
            t.cancel()

    asyncio.run(demo())
