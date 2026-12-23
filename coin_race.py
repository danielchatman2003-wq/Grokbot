"""Coin race (KXCRYPTOLEAD15M) live calculator.
Return = (Ending Price - Starting Price) / Starting Price x 100, where each price is the 60-second average
of CF Benchmarks' index before the window's start / end (data from Kalshi's /cfbenchmarks/values)."""
import sys, time
from datetime import datetime, timezone
from kalshi_client import KalshiREST

r = KalshiREST()
COINS = {"BTC": "BRTI", "ETH": "ETHUSD_RTI", "SOL": "SOLUSD_RTI", "XRP": "XRPUSD_RTI", "HYPE": "HYPEUSD_RTI"}


def series(idx):
    p = r._get("/cfbenchmarks/values", {"id": idx}).get("data", {}).get("payload", [])
    return sorted((int(x["time"]) // 1000, float(x["value"])) for x in p)


def avg(pts, a, b):   # values with a < t <= b
    v = [x for t, x in pts if a < t <= b]
    return sum(v) / len(v) if v else None


def snapshot(event):
    ms = r._get(f"/events/{event}", {}).get("markets", [])
    m0 = ms[0]
    t_open = int(datetime.fromisoformat(m0["open_time"].replace("Z", "+00:00")).timestamp())
    t_close = int(datetime.fromisoformat(m0["close_time"].replace("Z", "+00:00")).timestamp())
    now = int(time.time()); left = t_close - now
    rows = []
    for m in ms:
        c = m.get("yes_sub_title"); pts = series(COINS[c])
        start = avg(pts, t_open - 60, t_open)
        last = pts[-1][1]
        # projected end average: the part of the final minute already printed, plus the latest price for the rest
        if left < 60:
            done = [x for t, x in pts if t_close - 60 < t <= now]
            end = (sum(done) + last * (60 - len(done))) / 60
        else:
            end = last
        ret = (end - start) / start * 100
        b = r.top_of_book(m["ticker"])
        rows.append((ret, c, start, last, end, b["yes_bid"], b["yes_ask"]))
        time.sleep(0.15)
    rows.sort(reverse=True)
    print(f"{time.strftime('%H:%M:%S', time.gmtime())} UTC | {event} | {left}s left"
          + (f" | final minute: {min(60, 60 - left)}s of the ending average locked" if left < 60 else ""))
    print(f"{'coin':5s} {'start avg':>12s} {'now':>12s} {'return %':>9s}   Kalshi bid/ask")
    for ret, c, s, l, e, bb, aa in rows:
        print(f"{c:5s} {s:12.5f} {l:12.5f} {ret:+9.3f}   {100*(bb or 0):.0f}/{100*(aa or 0):.0f}c")
    print(f"leader {rows[0][1]} by {rows[0][0]-rows[1][0]:.3f} points over {rows[1][1]} | sum of bids {100*sum((x[5] or 0) for x in rows):.0f}c")


if __name__ == "__main__":
    snapshot(sys.argv[1] if len(sys.argv) > 1 else "KXCRYPTOLEAD15M-26DEC231045")
