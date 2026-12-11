"""Measure how far Kalshi's book lags Coinbase. No trading.
Records Coinbase mid (every book update) and Kalshi YES mid (every book delta) with local
receive times, then (1) cross-correlates 250ms changes at lags 0-5s and (2) for each Coinbase
jump >= $X within 1s, times how long until Kalshi's mid moves >= 1c the same way."""
import asyncio, json, sys, time, bisect, statistics
import websockets
from kalshi_client import KalshiREST, signed_headers
from coinbase_book import CoinbaseBook, run_coinbase_book
from price_feeds import KALSHI_WS_URL, KALSHI_WS_PATH

async def main(seconds):
    rest = KalshiREST(); m = rest.current_btc15_market(); tk = m["ticker"]; K = float(m["floor_strike"])
    cb = CoinbaseBook(); cbs = []; ks = []
    yes, no = {}, {}
    def on_cb(_):
        mid = cb.mid()
        if mid: cbs.append((time.time(), mid))
    async def kalshi():
        hdrs = signed_headers(rest.key_id, rest.key, "GET", KALSHI_WS_PATH)
        async with websockets.connect(KALSHI_WS_URL, additional_headers=hdrs) as ws:
            await ws.send(json.dumps({"id":1,"cmd":"subscribe","params":{"channels":["orderbook_delta"],"market_tickers":[tk]}}))
            async for raw in ws:
                t = time.time(); x = json.loads(raw); b = x.get("msg", {})
                if x.get("type") == "orderbook_snapshot":
                    yes.clear(); no.clear()
                    yes.update({float(p): float(s) for p, s in b.get("yes_dollars_fp", [])})
                    no.update({float(p): float(s) for p, s in b.get("no_dollars_fp", [])})
                elif x.get("type") == "orderbook_delta":
                    bk = yes if b["side"] == "yes" else no; p = float(b["price_dollars"])
                    s = bk.get(p, 0) + float(b["delta_fp"])
                    if s <= 1e-9: bk.pop(p, None)
                    else: bk[p] = s
                else: continue
                if yes and no:
                    mid = (max(yes) + 1 - max(no)) / 2
                    if not ks or ks[-1][1] != mid: ks.append((t, mid))
    tasks = [asyncio.create_task(run_coinbase_book(cb, on_cb)), asyncio.create_task(kalshi())]
    await asyncio.sleep(seconds)
    for t in tasks: t.cancel()
    return tk, K, cbs, ks

def at(series, t):
    i = bisect.bisect_right([s[0] for s in series], t) - 1
    return series[i][1] if i >= 0 else None

def corr(a, b):
    ma, mb = statistics.mean(a), statistics.mean(b)
    num = sum((x-ma)*(y-mb) for x, y in zip(a, b))
    den = (sum((x-ma)**2 for x in a) * sum((y-mb)**2 for y in b)) ** 0.5
    return num/den if den else float("nan")

if __name__ == "__main__":
    secs = float(sys.argv[1]) if len(sys.argv) > 1 else 180
    tk, K, cbs, ks = asyncio.run(main(secs))
    print(f"{tk} K {K:,.2f} | Coinbase updates {len(cbs)}, Kalshi mid changes {len(ks)} in {secs:.0f}s")
    t0 = max(cbs[0][0], ks[0][0]) + 1; t1 = min(cbs[-1][0], ks[-1][0]); step = 0.25
    grid = [t0 + i*step for i in range(int((t1 - t0)/step))]
    cbt = [s[0] for s in cbs]; kt = [s[0] for s in ks]
    def val(series, ts, t):
        i = bisect.bisect_right(ts, t) - 1; return series[i][1] if i >= 0 else series[0][1]
    c = [val(cbs, cbt, t) for t in grid]; k = [val(ks, kt, t) for t in grid]
    dc = [b - a for a, b in zip(c, c[1:])]; dk = [b - a for a, b in zip(k, k[1:])]
    print("correlation of Coinbase 250ms move with Kalshi move L later:")
    best = (None, -9)
    for L in range(0, 21):
        r = corr(dc[:len(dc)-L] if L else dc, dk[L:])
        best = max(best, (L, r), key=lambda x: x[1])
        print(f"  lag {L*250:5d}ms  r={r:+.3f}")
    print(f"strongest at {best[0]*250}ms (r={best[1]:+.3f})")
    # event study
    for X in (5, 10, 20):
        lags = []; n = 0; last = -9
        for i in range(len(c) - 4):
            mv = c[i+4] - c[i]        # Coinbase move over 1s
            if abs(mv) >= X and grid[i] - last > 3:
                n += 1; last = grid[i]; sgn = 1 if mv > 0 else -1; k0 = k[i]
                for j in range(i, min(i + 40, len(k))):   # look 10s ahead
                    if sgn * (k[j] - k0) >= 0.01 - 1e-9:
                        lags.append((grid[j] - grid[i]) * 1000); break
        if n:
            lags.sort()
            med = statistics.median(lags) if lags else float("nan")
            print(f"Coinbase jumps >= ${X} in 1s: {n} | Kalshi followed >=1c within 10s: {len(lags)} | "
                  f"median lag {med:.0f}ms" + (f" | range {lags[0]:.0f}-{lags[-1]:.0f}ms" if lags else ""))
