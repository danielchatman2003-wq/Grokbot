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
         Everything is CF Benchmarks BRTI from Kalshi; no Coinbase. The 1/s prints are saved to
         data/brti_prints.json so a restart keeps its history (V is n/a until ~75 s of prints exist).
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

import os
import websockets

from kalshi_client import KalshiREST, WS_URL
from paper_mm import PaperMM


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
        if len(self.prints) > 1000:               # keep ~16 minutes (15-minute realized vol)
            for t in sorted(self.prints)[:-950]:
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

    PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "brti_prints.json")

    def load(self) -> None:
        try:
            d = json.load(open(self.PATH))
            cut = (time.time() - 1000) * 1000
            self.prints = {int(t): float(v) for t, v in d.items() if int(t) >= cut}
            print(f"[brti] loaded {len(self.prints)} saved prints")
        except FileNotFoundError:
            pass
        except Exception as e:
            print(f"[brti] could not load saved prints: {e!r}")

    def save(self) -> None:
        os.makedirs(os.path.dirname(self.PATH), exist_ok=True)
        tmp = self.PATH + ".tmp"
        json.dump(self.prints, open(tmp, "w"))
        os.replace(tmp, self.PATH)

    def required_avg(self, close_ms: int, K: float) -> tuple[float | None, int]:
        """What the prints still to come in the settlement window must average for the 60 s mean
        to land exactly on K: (60*K - sum(locked prints)) / seconds remaining. (None, 60) if locked."""
        start = close_ms - self.WINDOW_MS
        known = [v for t, v in self.prints.items() if start <= t < close_ms]
        m = 60 - len(known)
        return ((60 * K - sum(known)) / m, m) if m > 0 else (None, 0)

    def mean_abs_move(self, lookback_s: int = 300, step_s: int = 15) -> float | None:
        now = max(self.prints) if self.prints else 0
        d = [abs(self.prints[t + step_s * 1000] - v) for t, v in self.prints.items()
             if t >= now - lookback_s * 1000 and t + step_s * 1000 in self.prints]
        return sum(d) / len(d) if len(d) >= 30 else None

    def vol(self, lookback_s: int = 300, step_s: int = 15) -> tuple[float | None, int]:
        """V in $/sqrt(s) from the step_s-second BRTI changes over the last lookback_s seconds
        (overlapping pairs): stdev / sqrt(step_s). One-second changes overstate V because BRTI
        jitters and snaps back tick to tick; 15-second changes match the minute-level vol."""
        now = max(self.prints) if self.prints else 0
        d = [self.prints[t + step_s * 1000] - v for t, v in self.prints.items()
             if t >= now - lookback_s * 1000 and t + step_s * 1000 in self.prints]
        return (statistics.stdev(d) / math.sqrt(step_s), len(d)) if len(d) >= 60 else (None, len(d))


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
        self.paper = PaperMM(log=lambda m: print(m, flush=True))
        self.fair = None                          # latest BRTI fair P(YES), set by status()

    async def run(self, rest: KalshiREST) -> None:
        n = 0
        while True:
            t = self.ticker
            if t:
                try:
                    self.book = await asyncio.to_thread(rest.top_of_book, t)
                    tr = await asyncio.to_thread(rest._get, "/markets/trades",
                                                 {"ticker": t, "limit": 200, "min_ts": int(time.time()) - 10})
                    if t == self.ticker:
                        self.paper.on_trades(tr.get("trades", []), self.fair)
                    if n % 5 == 0:
                        self.inv = await asyncio.to_thread(rest.position, t)
                    if n % 10 == 0 and self.paper.pending:
                        await asyncio.to_thread(self.paper.settle_pending, rest)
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


NORM = statistics.NormalDist()
INV_SKEW = 0.01      # reservation price moves 1c per contract held, away from the side you hold


def taker_fee(p: float) -> float:
    return 0.07 * p * (1 - p)


def detail(brti, view, K, close_ms, left, live, dist, V, src, sig, z, p, proj, locked) -> list[str]:
    out = []
    f = lambda x: "--" if x is None else f"{100*x:.1f}c"
    # time + vol
    v15, _ = brti.mine.vol(900)
    mam = brti.mine.mean_abs_move(300)
    out.append(f"time left {left:.0f}s | dist {dist:+.2f} | V {V:.2f} ({src})" if V else f"time left {left:.0f}s | dist {dist:+.2f} | V n/a")
    out.append("realized: V 5m " + (f"{brti.mine.vol(300)[0]:.2f}" if brti.mine.vol(300)[0] else "n/a")
               + " | V 15m " + (f"{v15:.2f}" if v15 else "n/a")
               + " | mean |15s move| 5m " + (f"${mam:.2f}" if mam else "n/a")
               + (f" | sigma to close ${sig:,.2f} | z {z:+.2f}" if sig else ""))
    # running average / required move
    if left <= 60:
        req, m = brti.mine.required_avg(close_ms, K)
        out.append(f"final window: locked {locked}/60, settle est {proj:,.2f} ({proj - K:+.2f} vs K)"
                   + (f" | remaining {m} prints must average {req:,.2f} ({req - live:+.2f} vs live) to flip" if req else " | fully locked"))
    else:
        out.append(f"required move to flip: {K - live:+.2f} (BRTI must average >= {K:,.2f} over the final minute)")
    b = view.book
    if b:
        ys, ns = b["yes_bid_size"], b["no_bid_size"]
        imb = (ys - ns) / (ys + ns) if ys + ns else 0
        out.append(f"book: YES {f(b['yes_bid'])} x{ys:,.0f} / {f(b['yes_ask'])} x{ns:,.0f} | "
                   f"NO {f(b['no_bid'])} x{ns:,.0f} / {f(b['no_ask'])} x{ys:,.0f} | imbalance {imb:+.2f} (+ = YES bids heavier)")
        if b["yes_bid"] is not None and b["yes_ask"] is not None:
            mid = (b["yes_bid"] + b["yes_ask"]) / 2
            iv = None
            unit = remaining_sigma(1.0, left)
            if unit > 1e-9 and 0.001 < mid < 0.999 and abs(mid - 0.5) > 0.005:
                zi = NORM.inv_cdf(mid)
                if zi * dist > 0:
                    iv = dist / zi / unit
            out.append(f"implied vol (from Kalshi mid {100*mid:.1f}c): " + (f"{iv:.2f} vs realized " + (f"{V:.2f}" if V else "n/a") if iv else "n/a (mid near 50c or disagrees on side)"))
        if p is not None:
            inv = view.inv or 0
            r = p - INV_SKEW * inv
            out.append(("inventory n/a" if view.inv is None else f"inventory {inv:+g} (+YES/-NO)") + f" -> reservation YES {100*r:.1f}c (fair {100*p:.1f}c)")
            e = []
            for side, fair, bid, ask in (("YES", r, b["yes_bid"], b["yes_ask"]), ("NO", 1 - r, b["no_bid"], b["no_ask"])):
                take = fair - ask - taker_fee(ask) if ask is not None else None
                make = fair - bid if bid is not None else None
                e.append(f"{side} take {('--' if take is None else f'{100*take:+.1f}c')} / make@bid {('--' if make is None else f'{100*make:+.1f}c')}")
            best = max([x for x in [
                (r - b["yes_ask"] - taker_fee(b["yes_ask"])) if b["yes_ask"] is not None else None,
                (r - b["yes_bid"]) if b["yes_bid"] is not None else None,
                ((1 - r) - b["no_ask"] - taker_fee(b["no_ask"])) if b["no_ask"] is not None else None,
                ((1 - r) - b["no_bid"]) if b["no_bid"] is not None else None] if x is not None], default=None)
            out.append("edge after fees (maker fee 0): " + " | ".join(e)
                       + (" -> QUOTE" if best is not None and best > 0 else " -> no edge, don't quote"))
    yb, ya = (b["yes_bid"], b["yes_ask"]) if b else (None, None)
    out += view.paper.report((yb + ya) / 2 if yb is not None and ya is not None else None)
    return out


async def status(rest: KalshiREST, brti: BRTI, seconds: float, view: MarketView) -> None:
    market, t_end = None, time.time() + seconds if seconds else float("inf")
    while time.time() < t_end:
        if market is None or time.time() >= iso_ts(market["close_time"]):
            market = await asyncio.to_thread(rest.current_btc15_market)
            if market and market["ticker"] != getattr(status, "last", None):
                status.last = view.ticker = market["ticker"]
                view.book = view.inv = view.fair = None
                view.paper.new_market(market["ticker"])
                print(f"=== {market['ticker']} | price to beat {float(market['floor_strike']):,.2f} | closes {market['close_time']} ===")
        if market and brti.v1 is not None:
            K = float(market["floor_strike"])
            close_ms = int(iso_ts(market["close_time"]) * 1000)
            left = close_ms / 1000 - time.time()
            live = brti.v5 if brti.v5 is not None else brti.v1
            now = datetime.utcnow()
            ours, n = brti.mine.avg_before(brti.v1_time_ms + 1)          # 60 prints up to the newest
            dist = live - K
            line = f"{now:%H:%M:%S} {left:4.0f}s | BRTI {live:,.2f} ({live - K:+.2f} vs K) | 60s avg {ours:,.2f} [{n}/60]"
            proj = locked = None
            if left <= 60:
                proj, locked = brti.mine.settlement(close_ms, live)
                dist = proj - K
                line += f" | SETTLE est {proj:,.2f} ({proj - K:+.2f}) locked {locked}/60 -> {'YES' if proj >= K else 'NO'}"
            v5m, nv = brti.mine.vol(300)
            V, src = v5m, f"brti 5m, {nv} samples"
            p = z = sig = None
            if V:
                sig = remaining_sigma(V, left)
                if sig > 1e-9:
                    z = dist / sig
                    p = NORM.cdf(z)
                    line += f" | z {z:+.2f} P(YES) {100*p:.1f}% P(NO) {100*(1-p):.1f}%"
            view.fair = p
            view.paper.requote(p, view.book, left)
            line += f" | {view.text()}"
            print(line, flush=True)
            if now.second % 10 == 0:
                brti.mine.save()
            # detailed block every minute, and every 10 s inside the final minute
            key = (now.minute, now.second // 10) if left <= 61 else now.minute
            if key != getattr(status, "last_detail", None):
                status.last_detail = key
                for l in detail(brti, view, K, close_ms, left, live, dist, V, src, sig, z, p, proj, locked):
                    print("  | " + l, flush=True)
        await asyncio.sleep(1)


async def main(seconds: float = 0) -> None:
    rest = KalshiREST()
    brti = BRTI()
    brti.mine.load()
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
