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

Run:  python3 brti_feeds.py            (prints a status line every second; Ctrl-C to stop)
"""
import asyncio
import json
import time
from datetime import datetime

import websockets

from kalshi_client import KalshiREST, WS_URL


def iso_ts(s: str) -> float:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


class BRTI:
    def __init__(self):
        self.v5 = None; self.v5_ts = 0.0          # 5 Hz raw value, local receive time
        self.v1 = None; self.v1_time_ms = 0       # 1 Hz value and its index timestamp
        self.avg60 = None; self.avg_n = 0         # Kalshi's 60 s average and window size
        self.avg_window = (0, 0)
        self.n5 = self.n1 = 0
        self.connected_at = 0.0

    def on_message(self, m: dict) -> None:
        typ, b = m.get("type"), m.get("msg", {})
        if typ == "cfbenchmarks_value_5hz":
            self.v5, self.v5_ts, self.n5 = float(b["value_usd"]), time.time(), self.n5 + 1
        elif typ == "cfbenchmarks_value":
            d = json.loads(b["data"])
            self.v1, self.v1_time_ms, self.n1 = float(d["value"]), int(d["time"]), self.n1 + 1
            a = b.get("avg_60s_data") or {}
            if a:
                self.avg60 = float(a["value"])
                self.avg_n = int(a["window_size"])
                self.avg_window = (int(a["window_start_ts_ms"]), int(a["window_end_ts_exclusive"]))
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


async def status(rest: KalshiREST, brti: BRTI, seconds: float) -> None:
    market, t_end = None, time.time() + seconds if seconds else float("inf")
    while time.time() < t_end:
        if market is None or time.time() >= iso_ts(market["close_time"]):
            market = await asyncio.to_thread(rest.current_btc15_market)
            if market:
                print(f"=== {market['ticker']} | price to beat {float(market['floor_strike']):,.2f} | closes {market['close_time']} ===")
        if market and brti.v1 is not None:
            K = float(market["floor_strike"])
            left = iso_ts(market["close_time"]) - time.time()
            avg = f"{brti.avg60:,.2f} ({brti.avg60 - K:+.2f} vs K) [{brti.avg_n}/60]" if brti.avg60 is not None else "n/a"
            v5 = f"{brti.v5:,.2f} ({brti.v5 - K:+.2f}, {1000*(time.time()-brti.v5_ts):.0f}ms old)" if brti.v5 else "n/a"
            print(f"{datetime.utcnow():%H:%M:%S} {left:5.0f}s left | BRTI 5Hz {v5} | 1Hz {brti.v1:,.2f} | "
                  f"Kalshi 60s avg {avg} | msgs 5Hz {brti.n5} 1Hz {brti.n1}", flush=True)
        await asyncio.sleep(1)


async def main(seconds: float = 0) -> None:
    rest = KalshiREST()
    brti = BRTI()
    feed = asyncio.create_task(run_brti(rest, brti))
    try:
        await status(rest, brti, seconds)
    finally:
        feed.cancel()


if __name__ == "__main__":
    import sys
    try:
        asyncio.run(main(float(sys.argv[1]) if len(sys.argv) > 1 else 0))
    except KeyboardInterrupt:
        pass
