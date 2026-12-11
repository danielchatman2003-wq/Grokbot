"""Expected-value replay of the 'buy the favoured side, sell at +1 tick' market maker under
different stop-loss rules, on settled KXBTC15M markets, from Kalshi's public trade tape.

Simplifications (read before trusting the numbers):
  * Favoured side = the side priced above 50c (a proxy for 'TWAP above/below K'; both say
    which side of the price to beat BTC is on, the TWAP just lags a little).
  * Entry: our resting bid on side w can only be filled by a taker SELLING w, i.e. a print whose
    taker bought the other side. Exit: our resting ask on w is filled only by a taker BUYING w at
    entry + 1 tick or higher. (Version 1 filled on any print and was far too optimistic: 91%
    wins vs 62% live.) Still assumes we're first in the queue at our price.
  * Stop: the first later print at entry - stop or lower; we sell at that print's price
    (roughly what the maker stop got live: it chased the market down).
  * Otherwise the contract is held to settlement and pays $1 or $0.
  * 1 contract at a time, 10 s between trades, no new entries in the last 15 s, prices 5-95c.
"""
import json, math, os, random, sys, time
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from kalshi_client import KalshiREST

CACHE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "output", "ev_tape_cache2.json")
STOPS = [0.05, 0.10, 0.20, 0.30, None]          # None = no stop (hold to target or settlement)


def ts(s): return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
def tick(p): return 0.001 if p < 0.10 - 1e-9 or p >= 0.90 - 1e-9 else 0.01


def load(n):
    cache = json.load(open(CACHE)) if os.path.exists(CACHE) else {}
    r = KalshiREST()
    markets, cur = [], None
    while len(markets) < n:
        d = r._get("/markets", {"series_ticker": "KXBTC15M", "status": "settled", "limit": 200,
                                **({"cursor": cur} if cur else {})})
        markets += [m for m in d.get("markets", []) if m.get("result") in ("yes", "no")]
        cur = d.get("cursor")
        if not cur:
            break
    markets = markets[:n]
    for i, m in enumerate(markets):
        t = m["ticker"]
        if t in cache:
            continue
        tape, c = [], None
        for _ in range(200):
            d = r._get("/markets/trades", {"ticker": t, "limit": 1000, **({"cursor": c} if c else {})})
            tape += [(ts(x["created_time"]), float(x["no_price_dollars"]), x.get("taker_side"))
                     for x in d.get("trades", [])]
            c = d.get("cursor")
            if not c:
                break
        tape.sort()
        cache[t] = {"result": m["result"], "close": ts(m["close_time"]), "tape": tape}
        if i % 5 == 0:
            print(f"  loaded {i + 1}/{len(markets)} {t} ({len(tape)} prints)", flush=True)
            json.dump(cache, open(CACHE, "w"))
    json.dump(cache, open(CACHE, "w"))
    return {m["ticker"]: cache[m["ticker"]] for m in markets}


def simulate(mk, stop, cooldown=10.0, last_s=15.0, lo=0.05, hi=0.95, taker_aware=True):
    tape, close, res = mk["tape"], mk["close"], mk["result"]
    trades, pos, ready = [], None, 0.0
    for t, nop, tk in tape:
        if pos is None:
            if t < ready or t > close - last_s:
                continue
            w = "no" if nop > 0.5 else "yes" if nop < 0.5 else None
            if w is None:
                continue
            p = nop if w == "no" else round(1 - nop, 4)
            if lo <= p <= hi and (not taker_aware or tk != w):   # a seller of w hit our bid
                pos = (w, p, t)
            continue
        w, e, t0 = pos
        q = nop if w == "no" else round(1 - nop, 4)
        if t <= t0:
            continue
        if q >= e + tick(e) - 1e-9 and (not taker_aware or tk == w):   # a buyer of w lifted our ask
            trades.append(("win", tick(e), t - t0)); pos, ready = None, t + cooldown
        elif stop is not None and q <= e - stop + 1e-9:
            trades.append(("stop", q - e, t - t0)); pos, ready = None, t + cooldown
    if pos is not None:
        w, e, t0 = pos
        trades.append(("settle", (1.0 if res == w else 0.0) - e, close - t0))
    return trades


def simulate_back_of_queue(mk, stop, cooldown=10.0, last_s=15.0, lo=0.05, hi=0.95):
    """Pessimistic bound: we sit at the BACK of the queue. Our bid on side w (joined at the price
    of the last print, re-joined higher if the market moves up) fills only when a later print
    trades BELOW it (the whole level was eaten). Our exit at entry + 1 tick fills only when a
    print trades ABOVE it. Stop: first print at entry - stop or lower, sold at that print."""
    tape, close, res = mk["tape"], mk["close"], mk["result"]
    trades, pos, ready, bid = [], None, 0.0, None   # bid = (side, price) while flat
    for t, nop, tk in tape:
        if pos is None:
            if t < ready or t > close - last_s:
                bid = None
                continue
            w = "no" if nop > 0.5 else "yes" if nop < 0.5 else None
            if w is None:
                bid = None
                continue
            q = nop if w == "no" else round(1 - nop, 4)
            if bid is None or bid[0] != w:
                bid = (w, q) if lo <= q <= hi else None
            elif q > bid[1] + 1e-9:
                bid = (w, q) if lo <= q <= hi else None          # market moved up: re-join (back of queue)
            elif q < bid[1] - 1e-9:
                pos, bid = (w, bid[1], t), None                    # traded through us: filled at our bid
            continue
        w, e, t0 = pos
        q = nop if w == "no" else round(1 - nop, 4)
        if q > e + tick(e) + 1e-9:
            trades.append(("win", tick(e), t - t0)); pos, ready = None, t + cooldown
        elif stop is not None and q <= e - stop + 1e-9:
            trades.append(("stop", q - e, t - t0)); pos, ready = None, t + cooldown
    if pos is not None:
        w, e, t0 = pos
        trades.append(("settle", (1.0 if res == w else 0.0) - e, close - t0))
    return trades


def summarise(name, per_market):
    all_t = [x for ts_ in per_market for x in ts_]
    n = len(all_t)
    if not n:
        print(f"{name}: no trades"); return
    pnl = [x[1] for x in all_t]
    wins = [p for p in pnl if p > 0]; losses = [p for p in pnl if p <= 0]
    kinds = {k: sum(1 for x in all_t if x[0] == k) for k in ("win", "stop", "settle")}
    mk = [sum(x[1] for x in ts_) for ts_ in per_market]
    m = sum(mk) / len(mk); sd = math.sqrt(sum((x - m) ** 2 for x in mk) / (len(mk) - 1))
    ev = sum(pnl) / n
    print(f"{name:>9} | trades {n:5d} | win {100*len(wins)/n:5.1f}% avg +{100*sum(wins)/max(1,len(wins)):.2f}c"
          f" | loss {100*len(losses)/n:5.1f}% avg {100*sum(losses)/max(1,len(losses)):+.2f}c"
          f" | EV/trade {100*ev:+.2f}c | per market {100*m:+.1f}c (95% CI {100*(m-1.96*sd/math.sqrt(len(mk))):+.1f} to {100*(m+1.96*sd/math.sqrt(len(mk))):+.1f})"
          f" | exits: +1 tick {kinds['win']}, stop {kinds['stop']}, settle {kinds['settle']}")


if __name__ == "__main__":
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 48
    data = load(n)
    print(f"{len(data)} settled markets")
    for aware in (False, True):
        print("--- fills on any print (optimistic) ---" if not aware else "--- fills only when the taker trades into us (realistic) ---")
        for s in STOPS:
            summarise("no stop" if s is None else f"stop {int(s*100)}c", [simulate(m, s, taker_aware=aware) for m in data.values()])
    print("--- back of the queue: fills only when price trades THROUGH our level (pessimistic) ---")
    for s in STOPS:
        summarise("no stop" if s is None else f"stop {int(s*100)}c", [simulate_back_of_queue(m, s) for m in data.values()])
