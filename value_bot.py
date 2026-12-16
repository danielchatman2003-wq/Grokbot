"""Kalshi KXBTC15M SELECTIVE VALUE bot - LIVE, up to 10 contracts. CF Benchmarks BRTI (via Kalshi) only.

Fair value (every second):
  1. distance  = BRTI - strike (floor_strike)
  2. drift     = BRTI - 60 s average, capped at +-sigma, half weight
  3. denom     = sigma * sqrt((seconds_left - 40) / 60)   (sigma is $/minute, so time is in minutes)
                 sigma = BTC per-minute volatility from BRTI: max(last 10 min, last 60 min)
  4. z         = (BRTI + drift_adj - strike) / denom ;  model fair = Phi(z) * 100c
  5. fair      = 0.7 * model fair + 0.3 * market mid

Rules (one window at a time):
  - At most ONE entry per window, up to 10 contracts (fewer if the balance can't cover 10), never both sides, no re-entry after an exit.
  - Enter only when |fair - mid| >= 3c, 300 < seconds_left <= 840, and 10c <= fair <= 90c.
  - Entry crosses the market: buy YES at the ask (fair > mid) or buy NO at 100 - YES bid (fair < mid).
  - Exit crossing the market once |fair - mid| <= 0.5c after at least 60 s held (whether the market
    caught up to fair, or fair fell to meet the market); otherwise hold to settlement.
  - Only buy WITH the direction: YES only while BRTI is above the strike, NO only while below.
  - No new entry for 60 s after the BRTI feed (re)connects (the 60 s average is rebuilding).
Every decision is logged to data/value_events.csv and printed.

Run:  python3 value_bot.py            (live, every window until Ctrl-C)
      python3 value_bot.py --dry      (everything except sending orders)
"""
import asyncio
import csv
import json
import math
import os
import statistics
import sys
import time
import uuid
from datetime import datetime, timezone

import requests

from brti_feeds import BRTI, iso_ts, run_brti
from kalshi_client import API_PREFIX, REST_BASE, KalshiREST, signed_headers

SIZE = 10
BAL_USE = 0.9                     # never spend more than 90% of the balance on one entry
RECONNECT_WAIT_S = 60
EDGE_MIN_C = 3.0
ENTRY_MIN_S, ENTRY_MAX_S = 300, 840
FAIR_MIN, FAIR_MAX = 10.0, 90.0
CONVERGE_C = 0.5
MIN_HOLD_S = 60
FEED_MAX_AGE_S = 15
SHRINK = 0.3                      # weight on the market mid
DRY = "--dry" in sys.argv

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, "data")
EVENTS = os.path.join(DATA, "value_events.csv")
STATE = os.path.join(DATA, "value_state.json")
MINUTES = os.path.join(DATA, "brti_minutes.json")
NORM = statistics.NormalDist()


def now_s() -> str:
    return datetime.now(timezone.utc).strftime("%H:%M:%S")


def log(msg: str) -> None:
    print(f"[value] {now_s()} {msg}", flush=True)


def event(row: dict) -> None:
    os.makedirs(DATA, exist_ok=True)
    new = not os.path.exists(EVENTS)
    with open(EVENTS, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(row.keys()))
        if new:
            w.writeheader()
        w.writerow(row)


def taker_fee_c(p_c: float) -> float:
    """Kalshi taker fee in cents for one contract at price p (cents): 0.07 * p * (1 - p)."""
    p = p_c / 100
    return 100 * 0.07 * p * (1 - p)


class Minutes:
    """BRTI closes, one per minute (last 1 Hz print in the minute), kept for an hour+ and saved."""

    def __init__(self):
        self.closes: dict[int, float] = {}
        try:
            d = json.load(open(MINUTES))
            cut = int(time.time() // 60) - 90
            self.closes = {int(k): float(v) for k, v in d.items() if int(k) >= cut}
        except Exception:
            pass

    def add(self, t_ms: int, v: float) -> None:
        self.closes[t_ms // 60000] = v
        cut = int(time.time() // 60) - 90
        for k in [k for k in self.closes if k < cut]:
            del self.closes[k]

    def save(self) -> None:
        os.makedirs(DATA, exist_ok=True)
        json.dump(self.closes, open(MINUTES + ".tmp", "w"))
        os.replace(MINUTES + ".tmp", MINUTES)

    def sigma(self, minutes: int) -> tuple[float | None, int]:
        """Std dev of 1-minute changes over the last `minutes` complete minutes (consecutive only)."""
        cur = int(time.time() // 60)
        ks = [k for k in range(cur - minutes, cur) if k in self.closes and k - 1 in self.closes]
        diffs = [self.closes[k] - self.closes[k - 1] for k in ks]
        return (statistics.stdev(diffs), len(diffs)) if len(diffs) >= 5 else (None, len(diffs))


class Orders:
    def __init__(self, rest: KalshiREST):
        self.rest = rest
        self.s = requests.Session()

    def _req(self, method, path, body=None, params=None) -> dict:
        full = API_PREFIX + path
        r = self.s.request(method, REST_BASE + full, json=body, params=params, timeout=10,
                           headers=signed_headers(self.rest.key_id, self.rest.key, method, full))
        try:
            d = r.json()
        except Exception:
            d = {"raw": r.text[:300]}
        if not isinstance(d, dict):
            d = {"data": d}
        d["_http_status"] = r.status_code
        return d

    def ioc(self, ticker: str, yes_side: str, yes_price: float, xi: int, count: int) -> dict:
        """Cross the market: yes_side 'bid' buys YES at <= price, 'ask' sells YES (= buys NO) at >= price."""
        cid = str(uuid.uuid4())
        if DRY:
            return {"_http_status": 201, "dry": True, "_cid": cid}
        body = {"ticker": ticker, "client_order_id": cid, "side": yes_side,
                "count": f"{count:.2f}", "price": f"{yes_price:.4f}", "time_in_force": "immediate_or_cancel",
                "self_trade_prevention_type": "taker_at_cross", "exchange_index": xi}
        d = self._req("POST", "/portfolio/events/orders", body)
        d["_cid"] = cid
        return d


def order_fill(rest: KalshiREST, ticker: str, client_id: str) -> tuple[float, float, float]:
    """(contracts filled, fill cost in cents, taker fee in cents) for our order, read from Kalshi's
    order record (the positions endpoint can lag by a second, the order record does not)."""
    for _ in range(10):
        for o in rest._get("/portfolio/orders", {"ticker": ticker, "limit": 20}).get("orders", []):
            if o.get("client_order_id") == client_id and o.get("status") != "resting":
                n = float(o.get("fill_count_fp") or 0)
                cost = 100 * (float(o.get("taker_fill_cost_dollars") or 0) + float(o.get("maker_fill_cost_dollars") or 0))
                fee = 100 * (float(o.get("taker_fees_dollars") or 0) + float(o.get("maker_fees_dollars") or 0))
                return n, cost, fee
        time.sleep(0.3)
    return 0.0, 0.0, 0.0


def load_state() -> dict:
    try:
        return json.load(open(STATE))
    except Exception:
        return {"windows": {}, "pending": []}


def save_state(st: dict) -> None:
    os.makedirs(DATA, exist_ok=True)
    json.dump(st, open(STATE + ".tmp", "w"))
    os.replace(STATE + ".tmp", STATE)


def fair_value(brti: BRTI, mins: Minutes, K: float, left: float, mid_c: float | None):
    """Returns a dict with every step of the fair value, or None if inputs are missing."""
    live = brti.v5 if brti.v5 is not None and time.time() - brti.v5_ts < FEED_MAX_AGE_S else brti.v1
    if live is None or left <= 40:
        return None
    s10, n10 = mins.sigma(10)
    s60, n60 = mins.sigma(60)
    # Until 5 whole minutes of closes exist, use the 1 s BRTI prints: $/sqrt(s) * sqrt(60) = $/min
    V, _ = brti.mine.vol(300)
    s_fallback = V * math.sqrt(60) if V else None
    cands = [s for s in (s10, s60) if s] or ([s_fallback] if s_fallback else [])
    if not cands:
        return None
    sigma = max(cands)
    # 60 s average: our own (full 60 s from stored prints), else Kalshi's once it has 30+ prints
    avg60, n = brti.mine.avg_before(int(time.time() * 1000))
    if n < 30:
        avg60 = brti.avg60 if brti.avg60 is not None and brti.avg_n >= 30 else None
    drift = (live - avg60) if avg60 is not None else 0.0
    drift_adj = 0.5 * max(-sigma, min(sigma, drift))
    denom = sigma * math.sqrt((left - 40) / 60)
    z = (live + drift_adj - K) / denom
    model_c = 100 * NORM.cdf(z)
    fair_c = model_c if mid_c is None else (1 - SHRINK) * model_c + SHRINK * mid_c
    return {"brti": live, "dist": live - K, "avg60": avg60, "drift": drift, "drift_adj": drift_adj,
            "sigma": sigma, "s10": s10, "s60": s60, "s_fallback": s_fallback, "denom": denom, "z": z,
            "model_c": model_c, "fair_c": fair_c}


async def main():
    rest = KalshiREST()
    od = Orders(rest)
    brti = BRTI()
    brti.mine.load()
    mins = Minutes()
    st = load_state()
    asyncio.create_task(run_brti(rest, brti))
    log(f"{'DRY RUN - no orders' if DRY else 'LIVE'} | size {SIZE} | edge >= {EDGE_MIN_C}c | "
        f"entry {ENTRY_MIN_S}<left<={ENTRY_MAX_S}s | fair {FAIR_MIN:.0f}-{FAIR_MAX:.0f}c | balance ${rest.balance()}")

    m = None
    last_min = None
    last_v1_ms = 0
    while True:
        try:
            # keep the per-minute BRTI closes
            if brti.v1 is not None and brti.v1_time_ms != last_v1_ms:
                mins.add(brti.v1_time_ms, brti.v1)
                last_v1_ms = brti.v1_time_ms

            # settle finished windows we traded
            for p in list(st["pending"]):
                mk = await asyncio.to_thread(rest._get, f"/markets/{p['ticker']}", {})
                res = mk["market"].get("result")
                if res in ("yes", "no"):
                    w = st["windows"][p["ticker"]]
                    held = w.get("held_side")
                    pay = (100 if held == "YES" and res == "yes" else 100 if held == "NO" and res == "no" else 0)
                    q = w.get("qty", 1)
                    pnl = q * (pay - w["entry_c"]) - w["entry_fee_c"] + w.get("realised_c", 0.0)
                    w["result"], w["pnl_c"] = res, pnl
                    log(f"SETTLED {p['ticker']} result {res.upper()} | held {q:g} {held} @ {w['entry_c']:.0f}c -> "
                        f"{pay}c | P&L {pnl:+.1f}c (incl. fee)")
                    event({"time": now_s(), "ticker": p["ticker"], "action": "SETTLE", "side": held,
                           "price_c": pay, "pnl_c": round(pnl, 2), "result": res})
                    st["pending"].remove(p)
                    save_state(st)

            if m is None or time.time() >= iso_ts(m["close_time"]):
                m = await asyncio.to_thread(rest.current_btc15_market)
                if m:
                    log(f"window {m['ticker']} | strike ${float(m['floor_strike']):,.2f} | closes {m['close_time']}")
                else:
                    await asyncio.sleep(2)
                    continue
            t = m["ticker"]
            K = float(m["floor_strike"])
            xi = int(m.get("exchange_index", -1) or -1)
            left = iso_ts(m["close_time"]) - time.time()
            w = st["windows"].setdefault(t, {"entered": False, "exited": False})
            if not w["entered"] and not DRY and (not w.get("checked") or int(time.time()) % 5 == 0):
                w["checked"] = True
                held = await asyncio.to_thread(rest.position, t)
                if abs(held) > 1e-9:
                    # we already hold something here (e.g. after a restart): adopt it, never add to it
                    fl = (await asyncio.to_thread(rest._get, "/portfolio/fills", {"ticker": t, "limit": 50})).get("fills", [])
                    side = "YES" if held > 0 else "NO"
                    px = [float(x["yes_price_dollars"]) for x in fl if (x["side"] == "yes" and x["action"] == "buy") == (side == "YES")]
                    entry_c = (100 * px[0] if side == "YES" else 100 * (1 - px[0])) if px else 50.0
                    w.update(entered=True, held_side=side, entry_c=entry_c, entry_t=time.time() - MIN_HOLD_S,
                             entry_fee_c=taker_fee_c(entry_c) * abs(held), qty=abs(held))
                    if not any(p["ticker"] == t for p in st["pending"]):
                        st["pending"].append({"ticker": t})
                    save_state(st)
                    log(f"ADOPTED existing position {held:+g} ({side} @ {entry_c:.1f}c) in {t}: no new entry this window")

            book = await asyncio.to_thread(rest.top_of_book, t)
            yb, ya = book["yes_bid"], book["yes_ask"]
            mid_c = 100 * (yb + ya) / 2 if yb is not None and ya is not None else None
            fresh = (brti.v1 is not None) and (time.time() - max(brti.v5_ts, brti.connected_at) < FEED_MAX_AGE_S
                                                 or brti.v5 is None)
            fv = fair_value(brti, mins, K, left, mid_c) if fresh else None

            # per-minute status
            mnow = int(time.time() // 60)
            if mnow != last_min:
                last_min = mnow
                mins.save()
                brti.mine.save()
                if fv:
                    log(f"STATUS {t} {left:.0f}s left | BRTI {fv['brti']:,.2f} dist {fv['dist']:+.2f} | "
                        f"drift {fv['drift']:+.2f} (adj {fv['drift_adj']:+.2f}) | sigma ${fv['sigma']:.2f}/min "
                        f"(10m {fv['s10'] and round(fv['s10'], 2)}, 60m {fv['s60'] and round(fv['s60'], 2)}, "
                        f"1s-based {fv['s_fallback'] and round(fv['s_fallback'], 2)}) | denom {fv['denom']:.1f} | "
                        f"z {fv['z']:+.2f} | model {fv['model_c']:.1f}c | fair {fv['fair_c']:.1f}c | "
                        f"mid {mid_c if mid_c is None else round(mid_c, 1)}c | "
                        f"{'IN ' + w.get('held_side', '') if w['entered'] and not w['exited'] else 'done' if w['entered'] else 'flat'}")
                else:
                    log(f"STATUS {t} {left:.0f}s left | fair value not ready (BRTI/vol warming up) | mid {mid_c}")

            if fv and mid_c is not None:
                edge = fv["fair_c"] - mid_c
                # ---------- ENTRY ----------
                warm = time.time() - brti.connected_at >= RECONNECT_WAIT_S
                if (not w["entered"] and warm and ENTRY_MIN_S < left <= ENTRY_MAX_S
                        and FAIR_MIN <= fv["fair_c"] <= FAIR_MAX and abs(edge) >= EDGE_MIN_C):
                    side = "YES" if edge > 0 else "NO"
                    leader = "YES" if fv["dist"] > 0 else "NO"
                    if side != leader:
                        # the cheap side is the one BTC is losing: never bet against the direction
                        if int(time.time()) % 30 == 0:
                            log(f"SKIP {side} sale ({edge:+.1f}c): BTC {fv['dist']:+.2f} vs strike favours {leader}")
                        await asyncio.sleep(1)
                        continue
                    if side == "YES":
                        price_c, yes_side, yes_px = 100 * ya, "bid", ya
                    else:
                        price_c, yes_side, yes_px = 100 * (1 - yb), "ask", yb
                    bal_c = 100 * float(await asyncio.to_thread(rest.balance))
                    want = min(SIZE, int(BAL_USE * bal_c // (price_c + taker_fee_c(price_c) + 1)))
                    if want < 1:
                        log(f"SKIP entry {side} @ {price_c:.0f}c: balance ${bal_c/100:.2f} too low")
                        w["entered"] = True
                        await asyncio.sleep(1)
                        continue
                    r = await asyncio.to_thread(od.ioc, t, yes_side, yes_px, xi, want)
                    n, cost_c, fee_c = (want, price_c * want, taker_fee_c(price_c) * want) if DRY else \
                        await asyncio.to_thread(order_fill, rest, t, r["_cid"])
                    filled = n > 0
                    pos = n if side == "YES" else -n
                    if filled and cost_c:   # Kalshi reports the cost in the outcome bought (YES or NO price)
                        price_c = cost_c / n
                    log(f"ENTRY {side} {n:g}/{want} @ {price_c:.1f}c | fair {fv['fair_c']:.1f}c (model {fv['model_c']:.1f}c) "
                        f"vs mid {mid_c:.1f}c = edge {edge:+.1f}c | z {fv['z']:+.2f} | {left:.0f}s left | "
                        f"http {r.get('_http_status')} | {'FILLED' if filled else 'NOT FILLED'} pos {pos:+g}")
                    event({"time": now_s(), "ticker": t, "action": "ENTRY", "side": side, "price_c": round(price_c, 1),
                           "fair_c": round(fv["fair_c"], 2), "model_c": round(fv["model_c"], 2),
                           "mid_c": round(mid_c, 1), "edge_c": round(edge, 2), "z": round(fv["z"], 3),
                           "sigma": round(fv["sigma"], 2), "left_s": round(left), "filled": filled, "qty": n,
                           "http": r.get("_http_status")})
                    if filled:
                        w.update(entered=True, held_side=side, entry_c=price_c, entry_t=time.time(),
                                 entry_fee_c=fee_c, qty=n)
                        st["pending"].append({"ticker": t})
                        save_state(st)
                # ---------- EXIT (fair converged to mid) ----------
                elif (w["entered"] and not w["exited"] and abs(edge) <= CONVERGE_C
                      and time.time() - w["entry_t"] >= MIN_HOLD_S and left > 2):
                    side = w["held_side"]
                    if side == "YES":
                        price_c, yes_side, yes_px = 100 * yb, "ask", yb          # sell YES at the bid
                    else:
                        price_c, yes_side, yes_px = 100 * (1 - ya), "bid", ya    # sell NO at 100 - YES ask
                    q = int(round(w.get("qty", 1)))
                    if not DRY:
                        # sell only what Kalshi says we really hold on that side (it may have been
                        # closed by hand in the app); selling more would open the opposite side
                        real = await asyncio.to_thread(rest.position, t)
                        real_q = int(round(real if side == "YES" else -real))
                        if real_q < q:
                            log(f"position check: bot thinks {q} {side}, Kalshi shows {real:+g}; selling {max(real_q, 0)}")
                            q = max(real_q, 0)
                        if q == 0:
                            w.update(exited=True, qty=0, pnl_c=w.get("realised_c", 0.0))
                            st["pending"] = [p for p in st["pending"] if p["ticker"] != t]
                            save_state(st)
                            log(f"EXIT skipped: no {side} left on Kalshi (closed outside the bot)")
                            await asyncio.sleep(1)
                            continue
                    r = await asyncio.to_thread(od.ioc, t, yes_side, yes_px, xi, q)
                    n, cost_c, fee_c = (q, (100 - price_c) * q, taker_fee_c(price_c) * q) if DRY else \
                        await asyncio.to_thread(order_fill, rest, t, r["_cid"])
                    if n > 0 and cost_c:     # closing buys the other outcome: we receive 100 - its price
                        price_c = 100 - cost_c / n
                    # realised P&L on the n contracts sold (entry fee charged pro rata)
                    efee_each = w["entry_fee_c"] / max(w.get("qty", 1), 1e-9)
                    pnl = n * (price_c - w["entry_c"] - efee_each) - fee_c
                    w["realised_c"] = w.get("realised_c", 0.0) + pnl
                    w["entry_fee_c"] -= efee_each * n
                    w["qty"] = w.get("qty", 1) - n
                    flat = n > 0 and w["qty"] < 1e-9
                    log(f"EXIT {side} {n:g}/{q} @ {price_c:.1f}c (fair {fv['fair_c']:.1f}c ~ mid {mid_c:.1f}c) | "
                        f"entry {w['entry_c']:.1f}c | P&L {pnl:+.1f}c incl. fees | http {r.get('_http_status')} | "
                        f"{'FLAT' if flat else 'still holding ' + format(w['qty'], 'g')}")
                    event({"time": now_s(), "ticker": t, "action": "EXIT", "side": side, "price_c": round(price_c, 1),
                           "fair_c": round(fv["fair_c"], 2), "mid_c": round(mid_c, 1), "edge_c": round(edge, 2),
                           "z": round(fv["z"], 3), "left_s": round(left), "pnl_c": round(pnl, 2), "filled": flat,
                           "http": r.get("_http_status")})
                    if flat:
                        w.update(exited=True, pnl_c=w["realised_c"])
                        st["pending"] = [p for p in st["pending"] if p["ticker"] != t]
                        save_state(st)
        except Exception as e:
            log(f"loop error: {e!r}")
        await asyncio.sleep(1)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log("stopped")
