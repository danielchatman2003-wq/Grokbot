"""How long does a stale Kalshi quote survive after Coinbase jumps? (No trading.)

Records every Coinbase book update (mid) and every Kalshi book delta (best YES bid/ask) with local
receive times. Event: the Coinbase mid moves >= $X within 300 ms. At that moment, the quote that
becomes stale is the YES ask for an up-move (buy YES before it reprices) or the YES bid for a
down-move (buy NO = sell YES). We time how long that exact price level stays in the book, and how
far Kalshi's mid moves over the next 2 s (what a taker that got there in time would have made,
before the spread and the fee).
"""
import asyncio, bisect, json, statistics, sys, time
import websockets
from kalshi_client import KalshiREST, signed_headers
from coinbase_book import CoinbaseBook, run_coinbase_book
from price_feeds import KALSHI_WS_URL, KALSHI_WS_PATH


async def record(seconds):
    rest = KalshiREST()
    cb = CoinbaseBook()
    cbs, ks = [], []                 # (t, cb mid) ; (t, yes_bid, yes_ask, ticker)
    yes, no = {}, {}
    state = {"tk": None}

    def on_cb(_):
        m = cb.mid()
        if m:
            cbs.append((time.time(), m))

    async def kalshi():
        while True:
            m = await asyncio.to_thread(rest.current_btc15_market)
            tk, close = m["ticker"], m["close_time"]
            state["tk"] = tk
            hdrs = signed_headers(rest.key_id, rest.key, "GET", KALSHI_WS_PATH)
            try:
                async with websockets.connect(KALSHI_WS_URL, additional_headers=hdrs) as ws:
                    await ws.send(json.dumps({"id": 1, "cmd": "subscribe", "params": {
                        "channels": ["orderbook_delta"], "market_tickers": [tk]}}))
                    while True:
                        raw = await asyncio.wait_for(ws.recv(), 5)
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
                        else:
                            continue
                        if yes and no:
                            yb, ya = max(yes), round(1 - max(no), 4)
                            if not ks or ks[-1][1:3] != (yb, ya):
                                ks.append((t, yb, ya, tk))
                        if rest_closed(close):
                            break
            except Exception as e:
                print(f"  kalshi ws: {e!r}; reconnecting", flush=True)
                await asyncio.sleep(0.5)

    def rest_closed(close_iso):
        from datetime import datetime
        return time.time() >= datetime.fromisoformat(close_iso.replace("Z", "+00:00")).timestamp()

    tasks = [asyncio.create_task(run_coinbase_book(cb, on_cb)), asyncio.create_task(kalshi())]
    await asyncio.sleep(seconds)
    for t in tasks:
        t.cancel()
    return cbs, ks


def analyse(cbs, ks, X, window=0.3):
    ct = [c[0] for c in cbs]; kt = [k[0] for k in ks]
    events, last = [], -9.0
    j0 = 0
    for i, (t, m) in enumerate(cbs):
        while ct[j0] < t - window:
            j0 += 1
        lo = min(c[1] for c in cbs[j0:i + 1]); hi = max(c[1] for c in cbs[j0:i + 1])
        up, dn = m - lo, hi - m
        if max(up, dn) >= X and t - last > 3:
            last = t
            k = bisect.bisect_right(kt, t) - 1
            if k < 0:
                continue
            _, yb, ya, tk = ks[k]
            if not (0.05 < yb < ya < 0.95):
                continue
            direction = 1 if up >= dn else -1
            level = ya if direction > 0 else yb     # the quote that goes stale
            mid0 = (yb + ya) / 2
            life = None; mid2 = mid0
            for q in range(k + 1, len(ks)):
                tq, b2, a2, tk2 = ks[q]
                if tk2 != tk:
                    break
                gone = (a2 > level + 1e-9) if direction > 0 else (b2 < level - 1e-9)
                if gone and life is None:
                    life = (tq - t) * 1000
                if tq - t <= 2.0:
                    mid2 = (b2 + a2) / 2
                else:
                    break
            gain = direction * (mid2 - level)        # taker at the stale level, marked to mid 2s later
            events.append((life, gain, level))
    return events


if __name__ == "__main__":
    secs = float(sys.argv[1]) if len(sys.argv) > 1 else 600
    cbs, ks = asyncio.run(record(secs))
    print(f"recorded {secs:.0f}s: {len(cbs)} Coinbase updates, {len(ks)} Kalshi top-of-book changes")
    for X in (5, 10, 15, 20):
        ev = analyse(cbs, ks, X)
        if not ev:
            print(f"Coinbase move >= ${X} in 300ms: no events"); continue
        lives = sorted(e[0] for e in ev if e[0] is not None)
        never = sum(1 for e in ev if e[0] is None)
        gains = [e[1] for e in ev]
        fee = statistics.mean(0.07 * e[2] * (1 - e[2]) for e in ev)
        pct = lambda p: lives[min(len(lives) - 1, int(p * len(lives)))] if lives else float("nan")
        print(f"Coinbase move >= ${X:2d} in 300ms: {len(ev):3d} events | stale quote gone after: "
              f"p10 {pct(.1):5.0f}ms  median {pct(.5):5.0f}ms  p90 {pct(.9):5.0f}ms (still there after 2s: {never})"
              f" | survived >100ms: {sum(1 for l in lives if l > 100) + never}/{len(ev)}"
              f" | taker gain at stale price, 2s later: {100*statistics.mean(gains):+.2f}c avg, fee ~{100*fee:.2f}c")
