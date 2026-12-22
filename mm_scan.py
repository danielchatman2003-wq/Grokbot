"""Which Kalshi markets are best to market-make? For recent settled markets in each series, replay the
public trade tape: for every trade, the maker's 30-second markout = what the maker earned per contract
if the position were valued at the price 30 s later. Positive = makers win (spread beats adverse
selection). Also reports trades per hour and typical move size. Uses only public data."""
import bisect, statistics, sys, time
from datetime import datetime
from kalshi_client import KalshiREST

r = KalshiREST()
SERIES = sys.argv[1].split(",") if len(sys.argv) > 1 else \
    ["KXBTC15M", "KXETH15M", "KXSOL15M", "KXXRP15M", "KXDOGE15M", "KXGOLD15M", "KXEURUSD15M", "KXBTCD", "KXSOLD"]
N_MKTS = int(sys.argv[2]) if len(sys.argv) > 2 else 6
H = 30


def ts(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def trades(ticker):
    out, cur = [], None
    for _ in range(20):
        p = {"ticker": ticker, "limit": 1000}
        if cur: p["cursor"] = cur
        d = r._get("/markets/trades", p); time.sleep(0.25)
        out += d.get("trades", []); cur = d.get("cursor")
        if not cur: break
    return sorted(out, key=lambda x: x["created_time"])


for s in SERIES:
    try:
        ms = r._get("/markets", {"series_ticker": s, "status": "settled", "limit": 200}).get("markets", [])
    except Exception as e:
        print(f"{s:13s} error {str(e)[:50]}"); continue
    time.sleep(0.3)
    ms = sorted(ms, key=lambda m: m["close_time"], reverse=True)
    # hourly/daily ladders: keep the strikes that actually traded
    ms = sorted(ms[:60], key=lambda m: float(m.get("volume_fp") or 0), reverse=True)[:N_MKTS]
    mk, n_tr, vol_c, hours, moves = [], 0, 0.0, 0.0, []
    for m in ms:
        tr = trades(m["ticker"])
        if len(tr) < 20: continue
        t = [ts(x["created_time"]) for x in tr]
        px = [float(x["yes_price_dollars"]) for x in tr]
        hours += (t[-1] - t[0]) / 3600
        for i, x in enumerate(tr):
            j = bisect.bisect_left(t, t[i] + H)
            if j >= len(tr) or t[j] - t[i] > H + 60: continue
            p, f, n = px[i], px[j], float(x.get("count_fp") or 0)
            if p < 0.03 or p > 0.97: continue          # skip near-settled prints
            maker_gain = (p - f) if x.get("taker_side") == "yes" else (f - p)
            mk.append((maker_gain, n)); n_tr += 1; vol_c += n; moves.append(abs(f - p))
    if not mk:
        print(f"{s:13s} not enough trades"); continue
    w = sum(n for _, n in mk)
    avg = 100 * sum(g * n for g, n in mk) / w
    print(f"{s:13s} markets {len(ms)} | trades {n_tr:6d} ({n_tr / max(hours, 1e-9):6.0f}/h) | contracts {vol_c:10,.0f} | "
          f"maker 30s markout {avg:+.2f}c/contract | median |move| 30s {100 * statistics.median(moves):.1f}c", flush=True)
