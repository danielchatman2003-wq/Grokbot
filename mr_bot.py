"""15-minute crypto MEAN REVERSION bot (BTC, ETH, SOL, XRP, DOGE). Paper by default; --live sends real orders.

Two mean-reversion ideas run side by side, 1 contract each:
  gap  The Kalshi price strays 15c+ below what the live coin price says it should be -> buy that side.
         fair = Phi( ln(spot / start price) / (vol * sqrt(minutes left - 2/3)) )
         spot = Coinbase, vol = stdev of the last 60 one-minute moves. One trade per market.
         Two results are kept: held to settlement, and sold at the bid once the gap closes to 2c.
  dip  A side drops 10c+ within 15 s -> buy it, sell at the bid 30 s later. One at a time per coin.

Fills are pessimistic: after a signal the bot waits LATENCY seconds, reads the book again and pays that
ask (and the 0.07*p*(1-p) taker fee each way, not rounded). Nothing in the first minute or last 2 minutes.

Backtest, 14 Nov - 30 Dec 2026 (4,277 windows per coin), after fees:
  dip loses 2-5c a trade. gap is about zero on BTC/ETH/SOL/XRP. DOGE gap made 6-17c a trade until about
  12 Dec and about zero since. The user chose to run it live anyway on 2026-12-30.

LIVE (--live): 1 contract per trade, one position per coin at a time, gap trades are sold when the gap
closes. Results use the real fill prices and fees. LOSS_LIMIT is a hard cap on the total lost since the
start: a buy is refused if losing it, plus everything still open, would go past the limit.
Create data/mr_stop to block new buys (open trades are still sold).

Run: python3 mr_bot.py [--live]          Results: python3 mr_bot.py --report [--live]
Trades go to data/mr_paper.csv or mr_live.csv, open ones to mr_open.json or mr_live_open.json.
"""
import asyncio
import collections
import csv
import json
import math
import os
import statistics
import sys
import threading
import time
import uuid
from datetime import datetime

import requests
import websockets

from kalshi_client import API_PREFIX, REST_BASE, KalshiREST, signed_headers

COINS = {"KXBTC15M": "BTC-USD", "KXETH15M": "ETH-USD", "KXSOL15M": "SOL-USD",
         "KXXRP15M": "XRP-USD", "KXDOGE15M": "DOGE-USD"}
GAP_IN, GAP_OUT = 0.15, 0.02
DIP, DIP_S, DIP_HOLD_S = 0.10, 15, 30
MIN_PX, MAX_PX, MAX_SPREAD = 0.05, 0.95, 0.03
FIRST_S, LAST_S = 840, 120            # trade only while 120 <= seconds left <= 840
LATENCY = 1.0
LIVE = "--live" in sys.argv
LOSS_LIMIT, SHARD, FUND = 3.00, 2, 5.00     # dollars; crypto trades on exchange 2, which holds its own cash
DATA = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")
CSV = os.path.join(DATA, "mr_live.csv" if LIVE else "mr_paper.csv")
OPEN = os.path.join(DATA, "mr_live_open.json" if LIVE else "mr_open.json")
STOP = os.path.join(DATA, "mr_stop")
COLS = ["closed_at", "strategy", "ticker", "side", "entry", "fair", "secs_left", "exit", "how", "pnl"]

fee = lambda p: 0.07 * p * (1 - p)
phi = lambda x: 0.5 * (1 + math.erf(x / math.sqrt(2)))
iso = lambda s: datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
log = lambda *a: print(datetime.utcnow().strftime("%m-%d %H:%M:%S"), *a, flush=True)


def fair_yes(spot, strike, vol, secs_left):
    """Chance of finishing above the start price. vol = per-minute stdev of log price moves."""
    mins = max(secs_left / 60 - 2 / 3, 0.05)          # the last minute is averaged
    return phi(math.log(spot / strike) / (max(vol, 1e-5) * math.sqrt(mins)))


def post(r, path, body):
    p = API_PREFIX + path
    x = requests.post(REST_BASE + p, json=body, headers=signed_headers(r.key_id, r.key, "POST", p), timeout=10)
    if x.status_code >= 300:
        raise RuntimeError(f"http {x.status_code} {x.text[:160]}")
    return x.json()


def fund(r):
    """Keep FUND dollars on the crypto exchange, moved from the exchange holding the most cash."""
    b = {y["exchange_index"]: float(y["balance"]) for y in r._get("/portfolio/balance")["balance_breakdown"]}
    need, src = FUND - b.get(SHARD, 0), max((i for i in b if i != SHARD), key=b.get)
    if need > 0.5:
        amt = min(need, b[src])
        post(r, "/portfolio/intra_exchange_instance_transfer",
             {"client_transfer_id": str(uuid.uuid4()), "source": "event_contract", "destination": "event_contract",
              "amount": int(amt * 10000), "source_exchange_shard": src, "destination_exchange_shard": SHARD})
        log(f"moved ${amt:.2f} from exchange {src} to the crypto exchange")


def order(r, ticker, side, buying, n, px):
    """Real immediate-or-cancel order at limit px (price of `side`). Returns (filled, average price, fees)."""
    yes = side == "yes"
    d = post(r, "/portfolio/events/orders",
             {"ticker": ticker, "client_order_id": str(uuid.uuid4()), "side": "bid" if yes == buying else "ask",
              "count": f"{n:.2f}", "price": f"{px if yes else 1 - px:.4f}", "time_in_force": "immediate_or_cancel",
              "self_trade_prevention_type": "taker_at_cross", "exchange_index": SHARD,
              "reduce_only": not buying})              # a sell can only ever close what we hold
    got = float(d.get("fill_count") or 0)
    if got <= 0:
        return 0.0, 0.0, 0.0
    avg = float(d["average_fill_price"])               # always the YES price
    return got, avg if yes else 1 - avg, float(d.get("average_fee_paid") or 0) * got


def realised():
    return sum(float(x["pnl"]) for x in csv.DictReader(open(CSV))) if os.path.exists(CSV) else 0.0


spot = {}                                             # product -> (price, local time)


async def coinbase():
    while True:
        try:
            async with websockets.connect("wss://ws-feed.exchange.coinbase.com", ping_interval=20) as ws:
                await ws.send(json.dumps({"type": "subscribe", "product_ids": list(COINS.values()),
                                          "channels": ["ticker"]}))
                log("[coinbase] connected")
                async for raw in ws:
                    m = json.loads(raw)
                    if m.get("type") == "ticker":
                        spot[m["product_id"]] = (float(m["price"]), time.time())
        except Exception as e:
            log("[coinbase] reconnecting:", repr(e)[:120])
            await asyncio.sleep(2)


class Coin(threading.Thread):
    lock = threading.Lock()
    open_trades = []
    capped_t = 0

    def __init__(self, series):
        super().__init__(daemon=True)
        self.series, self.product, self.r = series, COINS[series], KalshiREST()
        self.m, self.vol, self.vol_t, self.mids = None, None, 0, collections.deque()
        self.done, self.status = set(), ""

    def refresh_vol(self):
        cs = requests.get(f"https://api.exchange.coinbase.com/products/{self.product}/candles",
                          params={"granularity": 60}, timeout=8).json()
        px = [c[4] for c in sorted(cs)[-61:]]
        self.vol = statistics.pstdev([math.log(b / a) for a, b in zip(px, px[1:])])
        self.vol_t = time.time()

    def book(self):
        """(bid, ask) for each side, or None if the book is one-sided."""
        b = self.r.top_of_book(self.m["ticker"])
        if b["yes_bid"] is None or b["no_bid"] is None:
            return None
        return {"yes": (b["yes_bid"], b["yes_ask"]), "no": (b["no_bid"], b["no_ask"])}

    def fair(self, left):
        s = spot.get(self.product)
        if not s or time.time() - s[1] > 90 or self.vol is None:
            return None
        f = fair_yes(s[0], float(self.m["floor_strike"]), self.vol, left)
        return {"yes": f, "no": 1 - f}

    def buy_live(self, strat, side, f, ask):
        lim = round(min(ask + 0.02, 0.99), 2)
        t = dict(strat=strat, series=self.series, ticker=self.m["ticker"], side=side, entry=lim, fair=f,
                 left=round(iso(self.m["close_time"]) - time.time()), t=time.time(),
                 close=iso(self.m["close_time"]), sold=False, n=1.0, fees=0.02)
        with Coin.lock:                                # count it as open before sending, so the cap is hard
            at_risk = sum(x["entry"] * x["n"] + x["fees"] for x in Coin.open_trades) + lim + 0.02
            if os.path.exists(STOP) or realised() - at_risk < -LOSS_LIMIT:
                if time.time() - Coin.capped_t > 300:
                    Coin.capped_t = time.time()
                    log(f"no new buys: stop file or ${LOSS_LIMIT:.2f} loss limit (result so far {realised():+.2f})")
                return
            Coin.open_trades.append(t)
            save_open()
        try:
            n, px, fees = order(self.r, t["ticker"], side, True, 1, lim)
        except Exception as e:                         # unknown outcome: ask Kalshi what we hold
            log(f"[{self.series}] buy problem: {e!r}"[:220])
            time.sleep(1)
            pos = self.r.position(t["ticker"])
            n = max(0.0, pos if side == "yes" else -pos)
            px, fees = lim, fee(lim) * n
        if n < 0.005:
            log(f"[{self.series}] LIVE {strat} {side}: no fill at {100*lim:.0f}c or better")
            return self.drop(t)
        t.update(n=n, entry=px, fees=fees, t=time.time())
        with Coin.lock:
            save_open()
        log(f"[{self.series}] LIVE BUY {n:g} {strat} {side} at {100*px:.1f}c, fee {100*fees:.1f}c, {t['left']}s left"
            + (f", fair {100*f:.0f}c" if f is not None else ""))

    def sell_live(self, t, strat, bid, how):
        lim = round(max(bid - 0.03, 0.01), 2)
        try:
            n, px, fees = order(self.r, t["ticker"], t["side"], False, t["n"], lim)
        except Exception as e:                         # unknown outcome: if we no longer hold it, it sold
            log(f"[{self.series}] sell problem: {e!r}"[:220])
            time.sleep(1)
            if abs(self.r.position(t["ticker"])) > 0.005:
                return
            n, px, fees = t["n"], lim, fee(lim) * t["n"]
        if n < 0.005:
            return
        part = n / t["n"]
        done = {**t, "n": n, "fees": t["fees"] * part}
        self.finish(done, strat, px, how, fees)
        if t["n"] - n < 0.005:
            return self.drop(t)
        t["fees"] *= 1 - part
        t["n"] = round(t["n"] - n, 2)
        with Coin.lock:
            save_open()

    def buy(self, strat, side, f, max_ask):
        if LIVE:
            return self.buy_live(strat, side, f, max_ask)
        time.sleep(LATENCY)
        b = self.book()
        left = iso(self.m["close_time"]) - time.time()
        if not b or b[side][1] > max_ask + 0.02 or not MIN_PX <= b[side][1] <= MAX_PX:
            return log(f"[{self.series}] {strat} {side}: price moved before the fill, skipped")
        t = dict(strat=strat, series=self.series, ticker=self.m["ticker"], side=side, entry=b[side][1],
                 fair=f, left=round(left), t=time.time(), close=iso(self.m["close_time"]), sold=False)
        with Coin.lock:
            Coin.open_trades.append(t)
            save_open()
        log(f"[{self.series}] PAPER BUY {strat} {side} at {100*t['entry']:.1f}c, {left:.0f}s left"
            + (f", fair {100*f:.0f}c" if f is not None else ""))

    def finish(self, t, strat, px, how, cost_out):
        n = t.get("n", 1.0)
        pnl = n * (px - t["entry"]) - cost_out - t.get("fees", fee(t["entry"]))
        with Coin.lock:
            new = not os.path.exists(CSV)
            with open(CSV, "a", newline="") as fh:
                w = csv.writer(fh)
                if new:
                    w.writerow(COLS)
                w.writerow([datetime.utcnow().isoformat(timespec="seconds"), strat, t["ticker"], t["side"],
                            round(t["entry"], 4), "" if t["fair"] is None else round(t["fair"], 4), t["left"],
                            round(px, 4), how, round(pnl, 4)])
        log(f"[{self.series}] {'LIVE' if LIVE else 'PAPER'} CLOSE {strat} {t['side']} {100*t['entry']:.1f}c -> {100*px:.1f}c "
            f"({how}) {100*pnl:+.1f}c")

    def drop(self, t):
        with Coin.lock:
            Coin.open_trades.remove(t)
            save_open()

    def settle_old(self):
        for t in [t for t in Coin.open_trades if t["series"] == self.series and time.time() > t["close"] + 5]:
            if time.time() - t.get("asked", 0) < 10:
                continue
            t["asked"] = time.time()
            res = self.r._get(f"/markets/{t['ticker']}")["market"].get("result")
            if res in ("yes", "no"):
                px = 1.0 if res == t["side"] else 0.0
                self.finish(t, "gap_hold" if t["strat"] == "gap" and not LIVE else "gap_exit" if t["strat"] == "gap"
                            else t["strat"], px, "settled", 0)
                if t["strat"] == "gap" and not t["sold"] and not LIVE:       # the gap never closed, so it was held too
                    self.finish(t, "gap_exit", px, "settled", 0)
                self.drop(t)

    def step(self):
        now = time.time()
        self.settle_old()
        if self.m is None or now >= iso(self.m["close_time"]):
            ms = [m for m in self.r._get("/markets", {"series_ticker": self.series, "status": "open",
                                                      "limit": 10}).get("markets", [])
                  if m.get("floor_strike") is not None and iso(m["close_time"]) > now]
            self.m = min(ms, key=lambda m: m["close_time"]) if ms else None
            self.mids.clear()
            if not self.m:
                return time.sleep(3)
        if now - self.vol_t > 60:
            self.refresh_vol()
        left, b = iso(self.m["close_time"]) - now, self.book()
        if not b:
            return
        f = self.fair(left)
        mine = [t for t in Coin.open_trades if t["ticker"] == self.m["ticker"]]
        for t in mine:
            bid = b[t["side"]][0]
            if LIVE:
                if t["strat"] == "dip" and now - t["t"] >= DIP_HOLD_S:
                    self.sell_live(t, "dip", bid, "sold after 30s")
                elif t["strat"] == "gap" and f and f[t["side"]] - bid <= GAP_OUT:
                    self.sell_live(t, "gap_exit", bid, "gap closed")
                continue
            if t["strat"] == "dip" and now - t["t"] >= DIP_HOLD_S:
                self.finish(t, "dip", bid, "sold after 30s", fee(bid))
                self.drop(t)
            elif t["strat"] == "gap" and not t["sold"] and f and f[t["side"]] - bid <= GAP_OUT:
                self.finish(t, "gap_exit", bid, "gap closed", fee(bid))
                t["sold"] = True
                with Coin.lock:
                    save_open()
        mid = sum(b["yes"]) / 2
        self.mids.append((now, mid))
        while self.mids and self.mids[0][0] < now - DIP_S - 3:
            self.mids.popleft()
        self.status = (f"{self.series[2:-3]} {100*mid:.0f}c" + (f"/{100*f['yes']:.0f}c" if f else "/?"))
        if not LAST_S <= left <= FIRST_S or b["yes"][1] - b["yes"][0] > MAX_SPREAD + 1e-9 or (LIVE and mine):
            return
        if f and self.m["ticker"] not in self.done:
            for side in ("yes", "no"):
                ask = b[side][1]
                if f[side] - ask >= GAP_IN and MIN_PX <= ask <= MAX_PX:
                    self.done.add(self.m["ticker"])
                    self.buy("gap", side, f[side], ask)
                    return
        old = [x for x in self.mids if now - x[0] >= DIP_S - 1]
        if old and not any(t["strat"] == "dip" for t in mine):
            move = mid - old[-1][1]
            if abs(move) >= DIP - 1e-9:
                side = "yes" if move < 0 else "no"
                self.buy("dip", side, f[side] if f else None, b[side][1])
                self.mids.clear()

    def run(self):
        self.done = {t["ticker"] for t in Coin.open_trades if t["strat"] == "gap"} | past_gap_tickers()
        while True:
            t0 = time.time()
            try:
                self.step()
            except Exception as e:
                log(f"[{self.series}] error: {e!r}"[:200])
                time.sleep(3)
            time.sleep(max(0, 1.0 - (time.time() - t0)))


def save_open():
    tmp = OPEN + ".tmp"
    json.dump(Coin.open_trades, open(tmp, "w"))
    os.replace(tmp, OPEN)


def past_gap_tickers():
    if not os.path.exists(CSV):
        return set()
    return {r["ticker"] for r in csv.DictReader(open(CSV)) if r["strategy"].startswith("gap")}


def report():
    if not os.path.exists(CSV):
        return print("no closed paper trades yet")
    g = collections.defaultdict(list)
    for r in csv.DictReader(open(CSV)):
        for k in (r["strategy"], f"{r['strategy']} {r['ticker'][2:].split('15M')[0]}"):
            g[k].append(float(r["pnl"]))
    for k in sorted(g):
        v = g[k]
        print(f"{k:14s} trades {len(v):4d}  won {sum(x > 0 for x in v):4d}  "
              f"average {100*sum(v)/len(v):+6.2f}c  total {sum(v):+7.2f}$")


async def main():
    os.makedirs(DATA, exist_ok=True)
    if os.path.exists(OPEN):
        Coin.open_trades = json.load(open(OPEN))
    if LIVE:
        fund(KalshiREST())
        log(f"LIVE: 1 contract a trade, loss limit ${LOSS_LIMIT:.2f}, result so far {realised():+.2f}")
    feed = asyncio.create_task(coinbase())
    await asyncio.sleep(3)
    coins = [Coin(s) for s in COINS]
    for c in coins:
        c.start()
    while not feed.done():
        await asyncio.sleep(60)
        log("price/fair:", " | ".join(c.status for c in coins), f"| open {len(Coin.open_trades)}"
            + (f" | live result {realised():+.2f}" if LIVE else ""))


if __name__ == "__main__":
    report() if "--report" in sys.argv else asyncio.run(main())
