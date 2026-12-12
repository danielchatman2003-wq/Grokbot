"""Every BRTI feed Kalshi's API provides, live, next to the current 15-minute BTC market.

Kalshi WebSocket channels (signed connection, subscribe with index_ids=["BRTI"]):

  cfbenchmarks_value      ~1 message/second
      msg.data               JSON string: {"type":"value","time":<ms>,"id":"BRTI","value":"48112.76"}
      msg.avg_60s_data       Kalshi's rolling 60-second average of the 1/second BRTI prints:
         value                    the average
         window_size              how many prints are in it (0..60)
         window_start_ts_ms       window start (inclusive)
         window_end_ts_exclusive  window end (exclusive) = the time of the newest print, so the
                                  newest print is NOT in the average: it is the average of the 60
                                  prints before it, the same shape as settlement
      NOTE: window_size starts at 0 when you subscribe; the average only counts prints received on
      this connection, so it is a full 60-second average only after 60 s connected (and again
      after any reconnect).

  cfbenchmarks_value_5hz  up to 5 messages/second, raw BRTI only (no average)
      msg.value_usd, msg.source_ts_ms, msg.received_at, msg.data (same JSON string as above)

Settlement (KXBTC15M): YES if the average of the 60 one-second BRTI prints before the close is at
least the price to beat (floor_strike), which is the same average taken before the open.

Distance-to-volatility ratio (z), printed every second:
  V      volatility in $/sqrt(second): stdev of 15-second BRTI changes over the last 5 minutes / sqrt(15)
         (seeded at startup from the last 60 Coinbase 1-minute closes: stdev / sqrt(60))
  sigma  how far the settlement average can still move:
           more than 60 s left:  V * sqrt(T - 40)        (the final minute is averaged)
           final minute (m s):   V * m^1.5 / (60*sqrt(3)) (part of the average is locked in)
  book   Kalshi best YES bid/ask and NO bid/ask (polled every second)
  inv    your contracts in this market (+ = YES, - = NO), polled every 5 seconds
  dist   live BRTI - K before the final minute; settlement estimate - K inside it
  z      dist / sigma;   P(YES) = normal CDF(z);   P(NO) = 1 - P(YES)

Run:  python3 brti_feeds.py            (prints a status line every second; Ctrl-C to stop)
"""
import asyncio
import json
import math
import statistics
import time
from datetime import datetime

import requests
import websockets

from kalshi_client import KalshiREST, WS_URL


def iso_ts(s: str) -> float:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


class Avg60:
    """Our own 60-second BRTI average, built from the one-per-second prints (whole-second
    timestamps), the same prints Kalshi averages and settles on.

    avg_before(t_ms): average of the prints with time in [t_ms - 60 s, t_ms), i.e. the 60 prints
        before t_ms. At t_ms = the newest print's time this is exactly Kalshi's avg_60s_data; at
        t_ms = the market's close it is the settlement value; at t_ms = the open it is K.
    settlement(close_ms, live): projection of the settlement value: the prints already inside the
        settlement window [close - 60 s, close) are locked in; each second still to come is filled
        with the live price.
    """

    WINDOW_MS = 60_000

    def __init__(self):
        self.prints: dict[int, float] = {}        # time_ms (whole second) -> BRTI

    def add(self, time_ms: int, value: float) -> None:
        if time_ms % 1000:
            return                                # only the one-per-second prints count
        self.prints[time_ms] = value
        if len(self.prints) > 400:                # keep ~6 minutes
            for t in sorted(self.prints)[:-300]:
                del self.prints[t]

    def window(self, end_ms: int) -> list[float]:
        return [v for t, v in self.prints.items() if end_ms - self.WINDOW_MS <= t < end_ms]

    def avg_before(self, end_ms: int) -> tuple[float | None, int]:
        w = self.window(end_ms)
        return (sum(w) / len(w), len(w)) if w else (None, 0)

    def settlement(self, close_ms: int, live: float) -> tuple[float, int]:
        """(projected settlement average, prints already locked in out of 60)"""
        start = close_ms - self.WINDOW_MS
        known = [v for t, v in self.prints.items() if start <= t < close_ms]
        return (sum(known) + (60 - len(known)) * live) / 60, len(known)

    def vol(self, lookback_s: int = 300, step_s: int = 15) -> tuple[float | None, int]:
        """V in $/sqrt(s) from the step_s-second BRTI changes over the last lookback_s seconds
        (overlapping pairs): stdev / sqrt(step_s). One-second changes overstate V because BRTI
        jitters and snaps back tick to tick; 15-second changes match the minute-level vol."""
        now = max(self.prints) if self.prints else 0
        d = [self.prints[t + step_s * 1000] - v for t, v in self.prints.items()
             if t >= now - lookback_s * 1000 and t + step_s * 1000 in self.prints]
        return (statistics.stdev(d) / math.sqrt(step_s), len(d)) if len(d) >= 60 else (None, len(d))


def seed_vol_coinbase() -> float | None:
    """V from the last 60 Coinbase 1-minute closes: stdev(minute changes) / sqrt(60)."""
    try:
        c = requests.get("https://api.exchange.coinbase.com/products/BTC-USD/candles",
                         params={"granularity": 60}, headers={"User-Agent": "brti-feed"}, timeout=10).json()
        closes = [x[4] for x in sorted(c)[-61:]]
        d = [b - a for a, b in zip(closes, closes[1:])]
        return statistics.stdev(d) / math.sqrt(60)
    except Exception as e:
        print(f"[vol] Coinbase seed failed: {e!r}")
        return None


def remaining_sigma(V: float, left: float) -> float:
    if left > 60:
        return V * math.sqrt(left - 40)
    m = max(left, 0.0)
    return V * m ** 1.5 / (60 * math.sqrt(3))


class BRTI:
    def __init__(self):
        self.v5 = None; self.v5_ts = 0.0          # 5 Hz raw value, local receive time
        self.v1 = None; self.v1_time_ms = 0       # 1 Hz value and its index timestamp
        self.avg60 = None; self.avg_n = 0         # Kalshi's 60 s average and window size
        self.avg_window = (0, 0)
        self.n5 = self.n1 = 0
        self.connected_at = 0.0
        self.mine = Avg60()                       # our own 60 s average
        self.max_diff = 0.0                       # worst |ours - Kalshi's| seen with full windows
        self.checks = 0
        self.seed_v = None                        # V from Coinbase candles, until BRTI has 2 min

    def on_message(self, m: dict) -> None:
        typ, b = m.get("type"), m.get("msg", {})
        if typ == "cfbenchmarks_value_5hz":
            self.v5, self.v5_ts, self.n5 = float(b["value_usd"]), time.time(), self.n5 + 1
            self.mine.add(int(b["source_ts_ms"]), self.v5)     # whole-second ticks fill gaps
        elif typ == "cfbenchmarks_value":
            d = json.loads(b["data"])
            self.v1, self.v1_time_ms, self.n1 = float(d["value"]), int(d["time"]), self.n1 + 1
            self.mine.add(self.v1_time_ms, self.v1)
            a = b.get("avg_60s_data") or {}
            if a:
                self.avg60 = float(a["value"])
                self.avg_n = int(a["window_size"])
                self.avg_window = (int(a["window_start_ts_ms"]), int(a["window_end_ts_exclusive"]))
                ours, n = self.mine.avg_before(self.avg_window[1])
                if ours is not None and n == self.avg_n == 60:
                    self.checks += 1
                    self.max_diff = max(self.max_diff, abs(ours - self.avg60))
        elif typ == "error":
            print(f"[brti] ws error: {m}")


async def run_brti(rest: KalshiREST, brti: BRTI) -> None:
    """Both BRTI channels on one connection, reconnecting forever."""
    while True:
        try:
            async with websockets.connect(WS_URL, additional_headers=rest.ws_headers(), ping_interval=20) as ws:
                await ws.send(json.dumps({"id": 1, "cmd": "subscribe", "params": {
                    "channels": ["cfbenchmarks_value", "cfbenchmarks_value_5hz"], "index_ids": ["BRTI"]}}))
                brti.connected_at = time.time()
                async for raw in ws:
                    brti.on_message(json.loads(raw))
        except Exception as e:
            print(f"[brti] disconnected: {e!r}; reconnecting (60 s average restarts)")
            await asyncio.sleep(1)


class MarketView:
    """Kalshi top of book and your inventory for the current market, polled in the background."""

    def __init__(self):
        self.ticker = None
        self.book = None
        self.inv = None

    async def run(self, rest: KalshiREST) -> None:
        n = 0
        while True:
            t = self.ticker
            if t:
                try:
                    self.book = await asyncio.to_thread(rest.top_of_book, t)
                    if n % 5 == 0:
                        self.inv = await asyncio.to_thread(rest.position, t)
                except Exception as e:
                    print(f"[kalshi] poll failed: {e!r}")
            n += 1
            await asyncio.sleep(1)

    def text(self) -> str:
        b, f = self.book, (lambda x: "--" if x is None else f"{100*x:.1f}")
        book = (f"YES {f(b['yes_bid'])}/{f(b['yes_ask'])}c NO {f(b['no_bid'])}/{f(b['no_ask'])}c"
                if b else "book n/a")
        inv = "n/a" if self.inv is None else ("flat" if self.inv == 0 else
              f"{abs(self.inv):g} {'YES' if self.inv > 0 else 'NO'}")
        return f"{book} | inv {inv}"


async def status(rest: KalshiREST, brti: BRTI, seconds: float, view: MarketView) -> None:
    market, t_end = None, time.time() + seconds if seconds else float("inf")
    while time.time() < t_end:
        if market is None or time.time() >= iso_ts(market["close_time"]):
            market = await asyncio.to_thread(rest.current_btc15_market)
            if market and market["ticker"] != getattr(status, "last", None):
                status.last = view.ticker = market["ticker"]
                view.book = view.inv = None
                print(f"=== {market['ticker']} | price to beat {float(market['floor_strike']):,.2f} | closes {market['close_time']} ===")
        if market and brti.v1 is not None:
            K = float(market["floor_strike"])
            close_ms = int(iso_ts(market["close_time"]) * 1000)
            left = close_ms / 1000 - time.time()
            live = brti.v5 if brti.v5 is not None else brti.v1
            ours, n = brti.mine.avg_before(brti.v1_time_ms + 1)          # 60 prints up to the newest
            k_avg = f"{brti.avg60:,.2f} [{brti.avg_n}/60]" if brti.avg60 is not None else "n/a"
            line = (f"{datetime.utcnow():%H:%M:%S} {left:4.0f}s | BRTI {live:,.2f} ({live - K:+.2f} vs K) | "
                    f"our 60s avg {ours:,.2f} ({ours - K:+.2f}) [{n}/60] | Kalshi's {k_avg}")
            dist = live - K
            if left <= 60:
                proj, locked = brti.mine.settlement(close_ms, live)
                dist = proj - K
                line += (f" | SETTLE est {proj:,.2f} ({proj - K:+.2f} vs K) locked {locked}/60"
                         f" -> {'YES' if proj >= K else 'NO'}")
            v_brti, nv = brti.mine.vol()
            V, src = (v_brti, "brti") if v_brti is not None and nv >= 100 else (brti.seed_v, "cb seed")
            if V:
                sig = remaining_sigma(V, left)
                if sig > 1e-9:
                    z = dist / sig
                    p = 0.5 * (1 + math.erf(z / math.sqrt(2)))
                    line += f" | V {V:.2f} ({src}) sigma ${sig:,.2f} dist/vol z {z:+.2f} P(YES) {100*p:.1f}% P(NO) {100*(1-p):.1f}%"
            line += f" | {view.text()}"
            if brti.checks:
                line += f" | check vs Kalshi: {brti.checks} full windows, max diff ${brti.max_diff:.4f}"
            print(line, flush=True)
        await asyncio.sleep(1)


async def main(seconds: float = 0) -> None:
    rest = KalshiREST()
    brti = BRTI()
    brti.seed_v = await asyncio.to_thread(seed_vol_coinbase)
    view = MarketView()
    feed = asyncio.create_task(run_brti(rest, brti))
    poll = asyncio.create_task(view.run(rest))
    try:
        await status(rest, brti, seconds, view)
    finally:
        feed.cancel(); poll.cancel()


if __name__ == "__main__":
    import sys
    try:
        asyncio.run(main(float(sys.argv[1]) if len(sys.argv) > 1 else 0))
    except KeyboardInterrupt:
        pass
