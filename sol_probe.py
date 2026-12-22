"""SOL edge test with realistic trades: when Coinbase-implied fair value is >= EDGE above Kalshi's
ask (or below its bid), simulate buying that side at the ask (taker fee 0.07*p*(1-p)), then
selling at the bid 10-15 s later (as maker, no fee). Logs every signal; prints a summary per window."""
import math, statistics, sys, time
from datetime import datetime
import requests
from kalshi_client import KalshiREST

r = KalshiREST()
EDGE = float(sys.argv[2]) if len(sys.argv) > 2 else 0.02
secs = int(sys.argv[1]) if len(sys.argv) > 1 else 900
def fee(p): return math.ceil(100 * 0.07 * p * (1 - p)) / 100
def vol():
    cs = requests.get('https://api.exchange.coinbase.com/products/SOL-USD/candles', params={'granularity': 60}, timeout=8).json()
    cl = [c[4] for c in sorted(cs[:120])]
    return statistics.pstdev([cl[i] - cl[i-1] for i in range(1, len(cl))]) / math.sqrt(60)
sig, last_vol, mk = vol(), time.time(), None
open_tr, done = [], []
t_end = time.time() + secs
while time.time() < t_end:
    try:
        now = time.time()
        if mk is None or now > mk[2] - 1:
            m = r._get('/markets', {'series_ticker': 'KXSOL15M', 'status': 'open', 'limit': 1})['markets']
            if not m: time.sleep(5); continue
            m = m[0]; mk = (m['ticker'], float(m['floor_strike']), datetime.fromisoformat(m['close_time'].replace('Z', '+00:00')).timestamp())
            print(f"window {mk[0]} strike {mk[1]}", flush=True)
        if now - last_vol > 300: sig, last_vol = vol(), now
        b = r.top_of_book(mk[0])
        spot = float(requests.get('https://api.exchange.coinbase.com/products/SOL-USD/ticker', timeout=4).json()['price'])
        left = mk[2] - now
        if b['yes_bid'] is None or b['yes_ask'] is None: time.sleep(1); continue
        fair = 0.5 * (1 + math.erf((spot - mk[1]) / (sig * math.sqrt(max(left, 1))) / math.sqrt(2)))
        for tr in list(open_tr):                     # close simulated trades 10-15 s later at the bid
            if now - tr['t'] >= 10:
                exit_px = b['yes_bid'] if tr['side'] == 'YES' else 1 - b['yes_ask']
                pnl = 100 * (exit_px - tr['px'] - fee(tr['px']))
                done.append(pnl); open_tr.remove(tr)
                print(f"  exit {tr['side']} {100*tr['px']:.0f}->{100*exit_px:.0f}c fee {100*fee(tr['px']):.0f} = {pnl:+.1f}c", flush=True)
        if left > 90 and not open_tr:
            if fair - b['yes_ask'] >= EDGE:
                open_tr.append({'t': now, 'side': 'YES', 'px': b['yes_ask']})
                print(f"{datetime.utcnow():%H:%M:%S} BUY YES @ {100*b['yes_ask']:.0f}c fair {100*fair:.1f} ({left:.0f}s left)", flush=True)
            elif b['yes_bid'] - fair >= EDGE:
                open_tr.append({'t': now, 'side': 'NO', 'px': 1 - b['yes_bid']})
                print(f"{datetime.utcnow():%H:%M:%S} BUY NO @ {100*(1-b['yes_bid']):.0f}c fair NO {100*(1-fair):.1f} ({left:.0f}s left)", flush=True)
    except Exception as e:
        print('err', str(e)[:80], flush=True)
    time.sleep(1)
if done:
    print(f"SUMMARY {len(done)} trades | avg {statistics.mean(done):+.2f}c | total {sum(done):+.1f}c | "
          f"wins {sum(1 for x in done if x > 0)} losses {sum(1 for x in done if x < 0)}", flush=True)
else:
    print("SUMMARY no trades", flush=True)
