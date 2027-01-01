"""Runs our own BTC benchmark (btc_books.py, all seven exchanges) 5 times a second and prints it next to Kalshi's real index every second. No orders.
python3 btc_benchmark.py [--minutes N] [--out rows.pkl]   |   --report rows.pkl"""
import asyncio, json, math, os, pickle, sys, time
import numpy as np, websockets
import btc_books as B
from btc_maker import Book
from btc_value import Feed
from brti_feeds import run_brti, iso_ts
from kalshi_client import KalshiREST, WS_URL

arg = lambda n, d: sys.argv[sys.argv.index(n) + 1] if n in sys.argv else d
NAN = float("nan")
NOW = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "benchmark_now.json")       # the latest value, for btc_mm_live.py

async def kalshi(r, S):
    while True:
        m = await asyncio.to_thread(r.current_btc15_market)
        if not m: await asyncio.sleep(1); continue
        S["k"], S["c"], S["book"] = float(m["floor_strike"]), iso_ts(m["close_time"]), Book()
        try:
            async with websockets.connect(WS_URL, additional_headers=r.ws_headers(), max_queue=None) as w:
                await w.send(json.dumps({"id": 1, "cmd": "subscribe", "params": {"channels": ["orderbook_delta"], "market_ticker": m["ticker"]}}))
                while time.time() < S["c"]:
                    try: d = json.loads(await asyncio.wait_for(w.recv(), 1))
                    except asyncio.TimeoutError: continue
                    if d["type"] == "orderbook_snapshot": S["book"].snap(d["msg"])
                    elif d["type"] == "orderbook_delta": S["book"].delta(d["msg"])
        except Exception as e: print("Kalshi feed", type(e).__name__, flush=True); await asyncio.sleep(1)

async def main():
    r, f, b, S, rows, t0, last = KalshiREST(), Feed(), B.Books(log=lambda s: print(s, flush=True)), {"k": NAN, "c": NAN, "book": Book()}, [], time.time(), 0
    b.start(); asyncio.create_task(run_brti(r, f)); asyncio.create_task(kalshi(r, S)); out = arg("--out", "")
    while time.time() - t0 < 60 * float(arg("--minutes", 110)):
        await asyncio.sleep(0.2); n = time.time(); z = b.index(n, True)
        if not z or not f.live or n - t0 < 8: continue
        ours, i = z
        with open(NOW + ".tmp", "w") as f_: json.dump({"t": n, "v": ours, "n": len(b.fresh(n))}, f_)
        os.replace(NOW + ".tmp", NOW); kb, ka = S["book"].best(); F = b.fresh(n); rows.append((n, S["c"] - n, S["k"], f.live, f.ts, NAN if kb is None or ka is None else (kb + ka) / 2, ours, i["cap"], i["spacing"], i["depth"], *[F[x].mid() if x in F else NAN for x in B.NAMES]))
        if n - last >= 1: last = n; print(time.strftime("%H:%M:%S", time.gmtime(n)), f"ours {ours:.2f} | real {f.live:.2f} | gap {ours - f.live:+.2f} | {len(F)} exchanges | {i['depth']:.0f} BTC deep | best {i['bid']:.2f}/{i['ask']:.2f}", flush=True)
        if out and len(rows) % 300 == 0: pickle.dump(rows, open(out, "wb"))
    if out: pickle.dump(rows, open(out, "wb"))

def report(path):
    X = np.array(pickle.load(open(path, "rb")), float); t, br, us = X[:, 0], X[:, 3], X[:, 6]; d = us - br
    print(f"{len(X)} looks over {(t[-1] - t[0]) / 60:.1f} min | ours minus real: usually ${np.median(d):+.2f}, within ${np.quantile(abs(d), .5):.2f} half the time, ${np.quantile(abs(d), .9):.2f} nine times in ten")
    e = np.empty(len(d)); e[0] = d[0]
    for i in range(1, len(d)): e[i] = e[i - 1] + (1 - math.exp(-(t[i] - t[i - 1]) / 60)) * (d[i] - e[i - 1])
    g = d - e; C = X[:, 10]; c = C - br; c = c - np.median(c)
    for h in (0.5, 1, 2, 5):
        j = np.searchsorted(t, t + h); ok = (j < len(t)) & (t - t[0] > 20); j = np.minimum(j, len(t) - 1); y = (br[j] - br)[ok]; G = g[ok]; hi, lo = np.quantile(G, [.8, .2])
        print(f"   next {h:g}s: link with the real index's move {np.corrcoef(G, y)[0, 1]:+.2f} (Coinbase alone {np.corrcoef(c[ok], y)[0, 1]:+.2f}) | when ours is highest it moves ${y[G >= hi].mean():+.2f}, lowest ${y[G <= lo].mean():+.2f} | best weight {(G @ y) / (G @ G):.2f}")

if __name__ == "__main__":
    if "--report" in sys.argv: report(arg("--report", "")); sys.exit()
    asyncio.run(main())
