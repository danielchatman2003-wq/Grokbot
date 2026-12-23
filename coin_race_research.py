"""Research the 15-min crypto leader market (KXCRYPTOLEAD15M) from Kalshi's own data.
1) Every settled window: winners by coin, ties, volume.
2) Replay 'buy NO on coins the market already prices as out' using the public trade tape:
   at T-90/60/30/10 s, a coin's YES price = its last trade before that moment. Buy NO at (1 - YES) + 1c
   (crossing a ~1c spread), taker fee ceil(7% p(1-p)). NO pays $1 if the coin did not win, $1 - tie share on a tie."""
import collections, json, math, sys, time
from datetime import datetime
from kalshi_client import KalshiREST

r = KalshiREST()
N = int(sys.argv[1]) if len(sys.argv) > 1 else 150
def ts(s): return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
def fee(p): return math.ceil(100 * 0.07 * p * (1 - p)) / 100

ms, cur = [], None
for _ in range(30):
    p = {"series_ticker": "KXCRYPTOLEAD15M", "status": "settled", "limit": 1000}
    if cur: p["cursor"] = cur
    d = r._get("/markets", p); ms += d.get("markets", []); cur = d.get("cursor")
    if not cur or not d.get("markets"): break
    time.sleep(0.2)
ev = collections.defaultdict(list)
for m in ms: ev[m["event_ticker"]].append(m)
ev = {e: v for e, v in ev.items() if len(v) == 5}
days = sorted({v[0]["close_time"][:10] for v in ev.values()})
print(f"settled windows: {len(ev)} | {days[0]} -> {days[-1]}")
wins, ties, vol = collections.Counter(), 0, []
for e, v in ev.items():
    yes = [m["yes_sub_title"] for m in v if m.get("result") == "yes"]
    sc = [m["yes_sub_title"] for m in v if m.get("result") == "scalar"]
    if sc: ties += 1
    for c in yes: wins[c] += 1
    vol.append(sum(float(m.get("volume_fp") or 0) for m in v))
print("winners by coin:", dict(wins.most_common()), f"| ties: {ties} ({100*ties/len(ev):.1f}%)")
vol.sort(); print(f"contracts traded per window: median {vol[len(vol)//2]:,.0f} | 10th pct {vol[len(vol)//10]:,.0f}")

CHK = (90, 60, 30, 10); TH = (0.02, 0.05, 0.10, 0.20, 0.30)
res = {(c, t): [0, 0, 0.0, 0] for c in CHK for t in TH}   # wins, losses(full), pnl, partial(tie)
lost_examples = []
recent = sorted(ev.items(), key=lambda kv: kv[1][0]["close_time"], reverse=True)[:N]
for k, (e, v) in enumerate(recent):
    close = ts(v[0]["close_time"])
    tie_n = sum(1 for m in v if m.get("result") == "scalar")
    for m in v:
        try:
            d = r._get("/markets/trades", {"ticker": m["ticker"], "limit": 1000, "min_ts": int(close - 300), "max_ts": int(close)})
        except Exception:
            continue
        tr = sorted((ts(x["created_time"]), float(x["yes_price_dollars"])) for x in d.get("trades", []))
        time.sleep(0.12)
        out = m.get("result")
        for c in CHK:
            before = [p for t, p in tr if t <= close - c]
            if not before: continue
            yes = before[-1]
            no_px = min(0.99, 1 - yes + 0.01)
            cost = no_px + fee(no_px)
            pay = 1.0 if out == "no" else (1 - 1 / tie_n if out == "scalar" else 0.0)
            for th in TH:
                if yes <= th:
                    s = res[(c, th)]
                    if pay == 1.0: s[0] += 1
                    elif pay > 0: s[3] += 1
                    else:
                        s[1] += 1
                        if th <= 0.10: lost_examples.append((e, m["yes_sub_title"], c, round(yes, 2)))
                    s[2] += pay - cost
    if k % 25 == 24: print(f"  ...{k+1} windows replayed", flush=True)

print(f"\nNO replay over the last {len(recent)} windows (1 contract per qualifying coin, after fee, crossing 1c):")
print(f"{'secs left':>9} {'coin YES <=':>11} {'trades':>7} {'won':>6} {'lost':>5} {'tie':>4} {'win %':>7} {'P&L $':>8} {'per trade':>10}")
for c in CHK:
    for th in TH:
        w, l, pl, pt = res[(c, th)]; n = w + l + pt
        if n: print(f"{c:9d} {100*th:10.0f}c {n:7d} {w:6d} {l:5d} {pt:4d} {100*w/n:6.1f}% {pl:8.2f} {100*pl/n:9.2f}c")
print("\nlosses where the coin was priced <= 10c:", lost_examples[:15])
json.dump({"res": {f"{c}_{t}": v for (c, t), v in res.items()}, "lost": lost_examples}, open("data/coin_race_research.json", "w"))
