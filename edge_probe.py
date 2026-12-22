"""Edge probe: does Kalshi lag a Coinbase-based fair value? For each market, every ~1.5 s:
fair = P(spot finishes >= strike) from Coinbase spot and 1-min vol; gap = fair - Kalshi mid.
Then: when |gap| >= 3c, how far did Kalshi's mid move toward fair over the next ~10 s?"""
import math, statistics, sys, time
from datetime import datetime
import requests
from kalshi_client import KalshiREST

r = KalshiREST()
SER = {"KXETH15M": "ETH-USD", "KXSOL15M": "SOL-USD", "KXXRP15M": "XRP-USD", "KXBTC15M": "BTC-USD"}
secs = int(sys.argv[1]) if len(sys.argv) > 1 else 150
mk, sig = {}, {}
for s, p in SER.items():
    m = r._get('/markets', {'series_ticker': s, 'status': 'open', 'limit': 1})['markets'][0]
    cs = requests.get(f'https://api.exchange.coinbase.com/products/{p}/candles', params={'granularity': 60}, timeout=8).json()
    cl = [c[4] for c in sorted(cs[:120])]
    sig[s] = statistics.pstdev([cl[i] - cl[i-1] for i in range(1, len(cl))]) / math.sqrt(60)
    mk[s] = (m['ticker'], float(m['floor_strike']), datetime.fromisoformat(m['close_time'].replace('Z', '+00:00')).timestamp())
    time.sleep(0.3)
hist = {s: [] for s in SER}
t_end = time.time() + secs
while time.time() < t_end:
    for s, p in SER.items():
        try:
            t, K, close = mk[s]
            b = r.top_of_book(t)
            spot = float(requests.get(f'https://api.exchange.coinbase.com/products/{p}/ticker', timeout=4).json()['price'])
            left = close - time.time()
            if left < 75 or b['yes_bid'] is None or b['yes_ask'] is None:
                continue
            fair = 0.5 * (1 + math.erf((spot - K) / (sig[s] * math.sqrt(left)) / math.sqrt(2)))
            hist[s].append((time.time(), fair, (b['yes_bid'] + b['yes_ask']) / 2, b['yes_ask'] - b['yes_bid']))
        except Exception:
            pass
    time.sleep(1.0)
for s, h in hist.items():
    if len(h) < 10:
        print(s, 'too few samples', len(h)); continue
    gaps = [100 * (f - m) for _, f, m, _ in h]
    sp = statistics.mean(100 * x[3] for x in h)
    follow = []
    for i, (t0, f0, m0, _) in enumerate(h):
        g = f0 - m0
        if abs(g) < 0.03:
            continue
        later = [x for x in h[i+1:] if 8 <= x[0] - t0 <= 15]
        if later:
            follow.append(100 * (later[0][2] - m0) * (1 if g > 0 else -1))
    print(f"{s}: {len(h)} samples | spread {sp:.1f}c | mean |gap| {statistics.mean(abs(g) for g in gaps):.1f}c "
          f"| gaps >=3c: {len(follow)} | Kalshi moved toward fair next ~10s: "
          f"{(statistics.mean(follow) if follow else float('nan')):+.1f}c avg")
