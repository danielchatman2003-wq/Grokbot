"""Run live_mm.py on every KXBTC15M market, one after another, until stopped (Ctrl-C).

Extra arguments are passed to live_mm.py, e.g.  python3 run_live.py --z-pull 3
"""
import subprocess
import sys
import time

from kalshi_client import KalshiREST

rest = KalshiREST()
done = set()
while True:
    try:
        m = rest.current_btc15_market()
    except Exception as e:
        print(f"[runner] market lookup failed: {e!r}", flush=True)
        m = None
    if not m or m["ticker"] in done:
        time.sleep(5)
        continue
    t = m["ticker"]
    done.add(t)
    print(f"[runner] starting {t} (closes {m['close_time']})", flush=True)
    try:
        subprocess.run([sys.executable, "-W", "ignore", "-u", "live_mm.py", t] + sys.argv[1:])
    except KeyboardInterrupt:
        print("[runner] stopped", flush=True)
        break
    print(f"[runner] finished {t}", flush=True)
