"""LIVE market maker for ONE KXBTC15M market, same rules as paper_mm.py. Real orders, real money.

Every second:
  fair P(YES) from CF Benchmarks BRTI (distance to K / vol scaled to time left, as brti_feeds.py)
  reservation r = fair - INV_SKEW * position (position read from Kalshi: + YES / - NO)
  DIRECTION FIRST (z = distance to K / vol scaled to time left):
    z >= +Z_DIR: only bid YES (buy with the direction, hold it); never sell YES / buy NO.
    z <= -Z_DIR: only bid NO; never buy YES.
    |z| < Z_DIR: collect the 1c spread as below.
  Collect the 1c spread: rest a YES bid and a NO bid (= YES ask) at the best prices, on every side
  where our value >= our price (both sides whenever fair is inside the spread). If the spread is
  wider than one tick we step one tick in front; if our order is already the best bid we keep it.
  post-only, 1 contract each; an order is cancelled and re-posted whenever its target changes.
No quoting with fair outside 3-97c, with no vol yet, or in the last STOP_S seconds. Positions are
held to settlement. On exit (market close or Ctrl-C) every resting order is cancelled.

Run:  python3 live_mm.py KXBTC15M-26DEC121900-00
"""
import asyncio
import json
import sys
import time
import uuid
from datetime import datetime

import aiohttp

from brti_feeds import BRTI, NORM, iso_ts, remaining_sigma, run_brti
from kalshi_client import API_PREFIX, REST_BASE, KalshiREST, signed_headers

MIN_EDGE = 0.0          # quote a side whenever our value is at least our bid: both sides when fair is inside the spread
INV_SKEW = 0.02
MAX_INV = 2                     # keep inventory small
STOP_S = 30
SIZE = 1
Z_DIR = 0.5      # |distance / remaining vol| above this = the market has a direction: trade only with it


def tick(p: float) -> float:
    """Kalshi price step: 0.1c below 10c and above 90c, 1c in between."""
    return 0.001 if p < 0.10 - 1e-9 or p >= 0.90 - 1e-9 else 0.01


def now_s() -> str:
    return datetime.utcnow().strftime("%H:%M:%S")


class Orders:
    def __init__(self, rest: KalshiREST):
        self.rest = rest
        self.session = None

    async def open(self):
        self.session = aiohttp.ClientSession(base_url=REST_BASE, timeout=aiohttp.ClientTimeout(total=5))

    async def req(self, method, path, body=None, params=None) -> dict:
        full = API_PREFIX + path
        async with self.session.request(method, full, json=body, params=params,
                                        headers=signed_headers(self.rest.key_id, self.rest.key, method, full)) as r:
            try:
                d = await r.json(content_type=None)
            except Exception:
                d = {"raw": await r.text()}
            if not isinstance(d, dict):
                d = {"data": d}
            d["_http_status"] = r.status
            return d

    async def post(self, ticker, yes_side, yes_price, xi) -> dict:
        body = {"ticker": ticker, "client_order_id": str(uuid.uuid4()), "side": yes_side,
                "count": f"{SIZE:.2f}", "price": f"{yes_price:.4f}", "time_in_force": "good_till_canceled",
                "post_only": True, "self_trade_prevention_type": "taker_at_cross",
                "cancel_order_on_pause": True, "exchange_index": xi}
        return await self.req("POST", "/portfolio/events/orders", body)

    async def cancel(self, oid, ticker, xi) -> dict:
        return await self.req("DELETE", f"/portfolio/events/orders/{oid}",
                              params={"market_ticker": ticker, "exchange_index": xi})

    async def cancel_all(self) -> dict:
        return await self.req("DELETE", "/portfolio/events/orders")


async def main(ticker: str) -> None:
    rest = KalshiREST()
    m = rest._get(f"/markets/{ticker}", {})["market"]
    while m.get("floor_strike") is None:         # K is set when the market opens
        print(f"[live] {now_s()} waiting for {ticker} to open (status {m.get('status')})", flush=True)
        await asyncio.sleep(5)
        m = rest._get(f"/markets/{ticker}", {})["market"]
    K = float(m["floor_strike"])
    close = iso_ts(m["close_time"])
    xi = int(m.get("exchange_index") if m.get("exchange_index") is not None else -1)
    print(f"[live] {now_s()} {ticker} K {K:,.2f} closes {m['close_time']} exchange_index {xi}", flush=True)

    brti = BRTI()
    brti.mine.load()
    feed = asyncio.create_task(run_brti(rest, brti))
    od = Orders(rest)
    await od.open()
    r0 = await od.cancel_all()
    print(f"[live] startup cancel-all http {r0.get('_http_status')}", flush=True)
    resting = {"YES": None, "NO": None}          # side -> (order_id, our price for that side)
    start_bal = float(rest.balance())
    print(f"[live] balance ${start_bal:.2f}", flush=True)
    last_pos = None
    try:
        while time.time() < close + 2:
            if time.time() < iso_ts(m["open_time"]):
                await asyncio.sleep(0.5); continue
            left = close - time.time()
            try:
                book = await asyncio.to_thread(rest.top_of_book, ticker)
                pos = await asyncio.to_thread(rest.position, ticker)
                rr = await asyncio.to_thread(rest._get, "/portfolio/orders", {"ticker": ticker, "status": "resting"})
            except Exception as e:
                print(f"[live] {now_s()} poll failed: {e!r}", flush=True)
                await asyncio.sleep(1); continue
            live_ids = {o.get("order_id") for o in rr.get("orders", [])}
            for s in resting:                       # a filled/cancelled order is gone from the resting list
                # A just-posted order can take a moment to show up in the resting list, so only
                # forget it once it has been missing for 3 s; otherwise we post a duplicate.
                if resting[s] and resting[s][0] not in live_ids and time.time() - resting[s][2] > 3:
                    print(f"[live] {now_s()} {s} order @ {100*resting[s][1]:.1f}c no longer resting (filled or cancelled)", flush=True)
                    resting[s] = None
            tracked = {v[0] for v in resting.values() if v}
            for o in rr.get("orders", []):          # any order we are not tracking is an orphan: cancel it
                if o.get("order_id") not in tracked and o.get("created_time") and \
                        time.time() - iso_ts(o["created_time"]) > 3:
                    c = await od.cancel(o["order_id"], ticker, xi)
                    print(f"[live] {now_s()} CANCEL orphan order {o['order_id'][:8]} http {c.get('_http_status')}", flush=True)
            if pos != last_pos:
                print(f"[live] {now_s()} POSITION {pos:+g} (+YES/-NO)", flush=True)
                last_pos = pos

            # fair value from BRTI
            fair = None
            if brti.v1 is not None:
                live = brti.v5 if brti.v5 is not None else brti.v1
                dist = live - K
                if left <= 60:
                    proj, _ = brti.mine.settlement(int(close * 1000), live)
                    dist = proj - K
                V, nv = brti.mine.vol(300)
                if V:
                    sig = remaining_sigma(V, left)
                    if sig > 1e-9:
                        fair = NORM.cdf(dist / sig)

            want = {"YES": None, "NO": None}
            z = dist / sig if fair is not None else None
            # direction from distance-to-vol: z >= Z_DIR -> YES is winning, z <= -Z_DIR -> NO is winning
            trend = None if z is None else ("YES" if z >= Z_DIR else "NO" if z <= -Z_DIR else None)
            if book and left >= STOP_S and pos != 0 and (fair is None or not (0.03 <= fair <= 0.97)):
                # no fair value yet, or market nearly decided: only get out of a position AGAINST the direction
                against = fair is None or (pos > 0 and fair < 0.5) or (pos < 0 and fair > 0.5)
                s_, bid = ("NO", book["no_bid"]) if pos > 0 else ("YES", book["yes_bid"])
                if against and bid is not None:
                    want[s_] = bid
            elif fair is not None and left >= STOP_S and 0.03 <= fair <= 0.97 and book:
                r = fair - INV_SKEW * pos
                for s, val, bid, ask in (("YES", r, book["yes_bid"], book["yes_ask"]),
                                         ("NO", 1 - r, book["no_bid"], book["no_ask"])):
                    if bid is None or ask is None:
                        continue
                    room = pos + SIZE <= MAX_INV + 1e-9 if s == "YES" else pos - SIZE >= -MAX_INV - 1e-9
                    mine = resting[s][1] if resting[s] else None
                    if mine is not None and abs(mine - bid) < 1e-9:
                        px = bid                     # we are at the best bid: keep our place in line
                    elif round(bid + tick(bid), 4) < ask - 1e-9:
                        px = round(bid + tick(bid), 4)   # spread wider than a tick: step to the front
                    else:
                        px = bid                     # one-tick spread: join the best bid
                    if trend is not None:
                        # directional: only ever buy the side that is winning; never fade it
                        if s == trend and room:
                            want[s] = px
                    else:
                        # near the strike (|z| < Z_DIR): collect the spread on both sides, sell down inventory
                        exiting = (s == "NO" and pos > 0) or (s == "YES" and pos < 0)
                        if exiting or (room and val - px >= MIN_EDGE):
                            want[s] = px

            for s in ("YES", "NO"):
                cur = resting[s]
                if cur and (want[s] is None or abs(cur[1] - want[s]) > 1e-9):
                    c = await od.cancel(cur[0], ticker, xi)
                    print(f"[live] {now_s()} CANCEL {s} @ {100*cur[1]:.1f}c http {c.get('_http_status')}", flush=True)
                    resting[s] = None
                if want[s] is not None and resting[s] is None:
                    yes_side, yes_px = ("bid", want[s]) if s == "YES" else ("ask", round(1 - want[s], 4))
                    o = await od.post(ticker, yes_side, yes_px, xi)
                    oid = o.get("order_id") or (o.get("order") or {}).get("order_id")
                    st = o.get("_http_status")
                    if oid and st in (200, 201):
                        resting[s] = (oid, want[s], time.time())
                        print(f"[live] {now_s()} POST {s} bid @ {100*want[s]:.1f}c (fair YES {("--" if fair is None else f"{100*fair:.1f}c")}, pos {pos:+g}, {left:.0f}s left)", flush=True)
                    else:
                        print(f"[live] {now_s()} post {s} failed http {st}: {json.dumps(o)[:200]}", flush=True)
            mnow = int(time.time() // 60)
            if mnow != getattr(main, "last_min", None):
                main.last_min = mnow
                f = lambda x: "--" if x is None else f"{100*x:.1f}c"
                rs = " ".join(f"{s} bid {f(resting[s][1])}" if resting[s] else f"{s} --" for s in resting)
                why = ("spread is one tick: no way to the front" if book and book["yes_bid"] is not None
                       and book["yes_ask"] is not None and book["yes_ask"] - book["yes_bid"] <= tick(book["yes_bid"]) + 1e-9 else "")
                zs = "--" if fair is None else f"{dist / sig:+.2f}"
                print(f"[live] {now_s()} STATUS {left:.0f}s left | z {zs} | fair YES {f(fair)} | book YES {f(book and book['yes_bid'])}/"
                      f"{f(book and book['yes_ask'])} | our orders: {rs} | position {pos:+g} | "
                      f"start balance ${start_bal:.2f}" + (f" | {why}" if why and not any(resting.values()) else ""), flush=True)
            await asyncio.sleep(1)
    finally:
        r1 = await od.cancel_all()
        print(f"[live] {now_s()} final cancel-all http {r1.get('_http_status')}", flush=True)
        await od.session.close()
        feed.cancel()
        for _ in range(5):
            try:
                print(f"[live] {now_s()} done. position {rest.position(ticker):+g} | balance ${float(rest.balance()):.2f} (start ${start_bal:.2f}); held positions settle at the close", flush=True)
                break
            except Exception as e:
                print(f"[live] final check failed: {e!r}; retrying", flush=True)
                await asyncio.sleep(2)


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
