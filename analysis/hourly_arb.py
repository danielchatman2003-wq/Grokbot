"""Arbitrage between the 15-minute BTC market that closes on the hour (KXBTC15M ...:45-:00) and
Kalshi's hourly BTC ladder (KXBTCD, 'above S' at the same hour). Both settle on the same number:
the 60-second BRTI average before the hour.

  15m YES  <=> A >= K          hourly YES(S) <=> A > S      (S = ...99.99, every $100)
For S_lo < K <= S_hi:  P(A > S_hi) <= P15 <= P(A > S_lo).

Trades checked each minute (Kalshi 1-minute candles, close bid/ask):
  A) 15m YES ask < hourly YES bid at S_hi: buy 15m YES + sell hourly YES(S_hi) (= buy its NO).
     Pays >= $1 in every outcome; profit >= bid_hi - ask15 - fees.
  B) 15m YES bid > hourly YES ask at S_lo: sell 15m YES (buy 15m NO) + buy hourly YES(S_lo).
     Profit >= bid15 - ask_lo - fees.
Fees: taker on both legs (0.07 p (1-p) each), or maker on one leg (0 fee) as the cheaper case.
"""
import json, os, sys, time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from kalshi_client import KalshiREST

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "output")
fee = lambda p: 0.07 * p * (1 - p)


def candles(r, series, ticker, start, end):
    d = r._get(f"/series/{series}/markets/{ticker}/candlesticks",
               {"start_ts": int(start), "end_ts": int(end), "period_interval": 1})
    out = {}
    for x in d.get("candlesticks", []):
        b = x.get("yes_bid", {}).get("close_dollars"); a = x.get("yes_ask", {}).get("close_dollars")
        if b is not None and a is not None:
            out[int(x["end_period_ts"])] = (float(b), float(a))
    return out


def main(max_hours):
    r = KalshiREST()
    data = json.load(open(os.path.join(OUT, "scalp_cache.json")))
    hours = [m for m in data if m["ticker"].endswith("00-00")]
    hours.sort(key=lambda m: m["close"], reverse=True)
    hours = hours[:max_hours]
    print(f"{len(hours)} hour-aligned 15m markets", flush=True)
    stats = dict(minutes=0, A=0, B=0, A_net_t=0, B_net_t=0, A_net_m=0, B_net_m=0)
    gaps = []
    for i, m in enumerate(hours):
        ev = "KXBTCD-" + m["ticker"].split("-")[1][:9]
        try:
            lad = r._get("/markets", {"event_ticker": ev, "limit": 200}).get("markets", [])
        except Exception as e:
            print(f"  {ev}: {e!r}"); continue
        K = m["K"]
        strikes = sorted((float(x["floor_strike"]), x["ticker"]) for x in lad if x.get("floor_strike"))
        lo = [s for s in strikes if s[0] < K]; hi = [s for s in strikes if s[0] >= K]
        if not lo or not hi:
            continue
        (slo, tlo), (shi, thi) = lo[-1], hi[0]
        start, end = m["close"] - 900, m["close"]
        try:
            clo = candles(r, "KXBTCD", tlo, start, end); chi = candles(r, "KXBTCD", thi, start, end)
        except Exception as e:
            print(f"  candles {ev}: {e!r}"); continue
        for mn in m["minutes"]:
            t = mn["t"]
            b15, a15 = mn["bid"], mn["ask"]
            if not (0 < b15 < a15 < 1) or t not in clo or t not in chi:
                continue
            blo, alo = clo[t]; bhi, ahi = chi[t]
            stats["minutes"] += 1
            gA = bhi - a15              # >0: 15m YES cheaper than a HARDER hourly YES
            gB = b15 - alo              # >0: 15m YES dearer than an EASIER hourly YES
            gaps.append((gA, gB, m["ticker"], t, a15, bhi, b15, alo, K, slo, shi))
            if gA > 0:
                stats["A"] += 1
                if gA - fee(a15) - fee(bhi) > 0: stats["A_net_t"] += 1
                if gA - min(fee(a15), fee(bhi)) > 0: stats["A_net_m"] += 1
            if gB > 0:
                stats["B"] += 1
                if gB - fee(b15) - fee(alo) > 0: stats["B_net_t"] += 1
                if gB - min(fee(b15), fee(alo)) > 0: stats["B_net_m"] += 1
        if (i + 1) % 20 == 0:
            print(f"  {i+1}/{len(hours)} | minutes {stats['minutes']} | A {stats['A']} B {stats['B']}", flush=True)
        time.sleep(0.05)
    print("\n", stats)
    gaps.sort(key=lambda g: max(g[0], g[1]), reverse=True)
    print("\nlargest bound violations (cents):")
    for g in gaps[:15]:
        gA, gB, tk, t, a15, bhi, b15, alo, K, slo, shi = g
        when = datetime.fromtimestamp(t, timezone.utc).strftime("%m-%d %H:%M")
        print(f"  {tk} {when} | K {K:,.2f} in ({slo:,.2f}, {shi:,.2f}] | 15m {b15:.2f}/{a15:.2f} | "
              f"hourly lo-strike ask {alo:.2f}, hi-strike bid {bhi:.2f} | A gap {100*gA:+.1f}c  B gap {100*gB:+.1f}c")
    json.dump(gaps, open(os.path.join(OUT, "hourly_arb_gaps.json"), "w"))


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 336)
