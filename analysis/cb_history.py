"""Download Coinbase BTC-USD trades covering the markets in the replay cache and save a
per-second last-price series (UTC second -> price)."""
import json, os, time, requests
from datetime import datetime

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "output", "cb_seconds.json")
OUT_TR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "output", "cb_trades.json")
CACHE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "output", "ev_tape_cache2.json")
H = {"User-Agent": "kalshi-btc-bot"}
ts = lambda s: datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()

data = json.load(open(CACHE))
start = min(m["close"] for m in data.values()) - 960
end = max(m["close"] for m in data.values())
print(f"need {start:.0f} -> {end:.0f} ({(end-start)/3600:.1f} h)", flush=True)
sec = {}
all_tr = []
r = requests.get("https://api.exchange.coinbase.com/products/BTC-USD/trades", params={"limit": 1000}, headers=H, timeout=20)
after = r.headers.get("cb-after")
trades = r.json()
n = 0
while True:
    for t in trades:
        tt = ts(t["time"]); all_tr.append((tt, float(t["price"])))
        s = int(tt)
        if s not in sec:                # newest first: first seen = last trade in that second
            sec[s] = float(t["price"])
    oldest = ts(trades[-1]["time"]) if trades else 0
    n += 1
    if n % 100 == 0:
        print(f"  {n} pages, back to {datetime.utcfromtimestamp(oldest):%H:%M:%S}", flush=True)
    if oldest < start or not after:
        break
    for k in range(5):
        try:
            r = requests.get("https://api.exchange.coinbase.com/products/BTC-USD/trades",
                             params={"limit": 1000, "after": after}, headers=H, timeout=20)
            if r.status_code == 429:
                time.sleep(1 + k); continue
            break
        except Exception:
            time.sleep(1 + k)
    after = r.headers.get("cb-after"); trades = r.json()
    time.sleep(0.11)
json.dump({str(k): v for k, v in sec.items() if start - 120 <= k <= end}, open(OUT, "w"))
all_tr.sort()
json.dump([x for x in all_tr if start - 120 <= x[0] <= end], open(OUT_TR, "w"))
print(f"saved {len(sec)} seconds, {len(all_tr)} trades")
