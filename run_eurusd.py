"""Run eurusd_mm.py on every Kalshi EUR/USD 15-minute market, one after another, until stopped (Ctrl-C).
Each run starts on the next window before (or as) it opens and exits at its close.
Extra arguments are passed to eurusd_mm.py."""
import subprocess
import sys
import time

from kalshi_client import KalshiREST


def next_market(r: KalshiREST):
    now = int(time.time())
    ms = r._get("/markets", {"series_ticker": "KXEURUSD15M", "limit": 100,
                             "min_close_ts": now + 90, "max_close_ts": now + 6 * 3600}).get("markets", [])
    ms = [m for m in ms if m.get("status") in ("initialized", "active", "open")]
    return min(ms, key=lambda m: m["close_time"]) if ms else None


def main():
    r = KalshiREST()
    while True:
        try:
            m = next_market(r)
        except Exception as e:
            print(f"[run_eurusd] lookup failed: {e!r}; retrying in 20s", flush=True)
            time.sleep(20)
            continue
        if not m:
            print("[run_eurusd] no EUR/USD window in the next 6h; checking again in 5 min", flush=True)
            time.sleep(300)
            continue
        print(f"[run_eurusd] next window {m['ticker']} opens {m.get('open_time')} closes {m['close_time']}", flush=True)
        subprocess.run([sys.executable, "-W", "ignore", "-u", "eurusd_mm.py", m["ticker"]] + sys.argv[1:])
        time.sleep(3)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
