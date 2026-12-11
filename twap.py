"""Rolling time-weighted average price (TWAP) over a fixed window, updated on every tick.

The price is treated as a step function: each tick's price holds until the next tick. The TWAP is
the area under that step function over the last `window` seconds, divided by the time covered.
Each update and read is O(1) amortised, so it can sit on the price-to-order path.

Settlement of Kalshi's 15-minute BTC markets is a 60s TWAP of BRTI (60 one-second prints), so a
60s rolling TWAP of Coinbase is a fast estimate of where that average is heading.
"""
from collections import deque
import time


class RollingTWAP:
    def __init__(self, window: float = 60.0):
        self.window = window
        self.segs: deque = deque()   # closed segments (t_start, t_end, price)
        self.closed_area = 0.0       # sum of price*dt over self.segs
        self.last_t: float | None = None
        self.last_p: float | None = None
        self.first_t: float | None = None
        self._n = 0

    def update(self, price: float, t: float | None = None) -> None:
        t = time.time() if t is None else t
        if self.last_t is not None and t > self.last_t:
            self.segs.append((self.last_t, t, self.last_p))
            self.closed_area += self.last_p * (t - self.last_t)
        if self.first_t is None:
            self.first_t = t
        if self.last_t is None or t >= self.last_t:
            self.last_t, self.last_p = t, price
        self._trim(t)
        self._n += 1
        if self._n % 10_000 == 0:  # exact recompute so float rounding can't drift over hours
            self.closed_area = sum(p * (e - s) for s, e, p in self.segs)

    def _trim(self, now: float) -> None:
        cutoff = now - self.window
        while self.segs and self.segs[0][1] <= cutoff:
            s, e, p = self.segs.popleft()
            self.closed_area -= p * (e - s)

    def value(self, now: float | None = None) -> float | None:
        if self.last_p is None:
            return None
        now = time.time() if now is None else now
        # A read with a timestamp older than the newest tick (e.g. `now` taken before an await
        # while ticks kept arriving) used to divide the wrong area by the wrong span: live view
        # showed BRTI TWAP +544 vs K. Read at the newest tick instead.
        now = max(now, self.last_t)
        self._trim(now)
        cutoff = now - self.window
        area = self.closed_area + self.last_p * max(0.0, now - self.last_t)
        if self.segs and self.segs[0][0] < cutoff:        # part of the oldest segment is outside
            s, _, p = self.segs[0]
            area -= p * (cutoff - s)
        elif not self.segs and self.last_t < cutoff:      # one price for the whole window
            return self.last_p
        span = now - max(self.first_t, cutoff)
        return area / span if span > 0 else self.last_p

    def coverage(self, now: float | None = None) -> float:
        """Seconds of data inside the window (full = window)."""
        if self.first_t is None:
            return 0.0
        now = time.time() if now is None else now
        return min(self.window, now - self.first_t)


if __name__ == "__main__":
    tw = RollingTWAP(60)
    tw.update(100, 0); tw.update(110, 30)
    assert abs(tw.value(60) - 105) < 1e-9, tw.value(60)       # 30s at 100, 30s at 110
    assert abs(tw.value(90) - 110) < 1e-9, tw.value(90)       # window now all at 110
    tw.update(120, 75)
    assert abs(tw.value(90) - (110 * 45 + 120 * 15) / 60) < 1e-9
    tw2 = RollingTWAP(60)
    tw2.update(100, 0); tw2.update(200, 10)
    assert abs(tw2.value(5) - tw2.value(10)) < 1e-9    # stale read = read at the newest tick
    print("twap tests ok")
