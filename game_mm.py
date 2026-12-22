"""Live market maker for one Kalshi game market (default: Delaware vs Miami (OH), Miami YES).

Quotes 1 contract, post-only, at the best YES bid (buy YES) and the best YES ask (sell YES = buy NO),
so both teams are covered from one market. Never crosses the spread.
  - Inventory cap MAX_INV: at the cap only the side that reduces it is quoted.
  - Pull every quote and pause PAUSE_S when the mid moves >= JUMP_C within JUMP_WINDOW_S (scores).
  - No new opening quotes once the game looks decided (mid outside 10-90c); exits keep working.
  - On exit (Ctrl-C, market closed, or --minutes elapsed) every resting order is cancelled.

Run:  python3 game_mm.py [TICKER] [--minutes 90]
"""
import asyncio
import sys
import time
import uuid
from collections import deque
from datetime import datetime, timezone

import aiohttp

from kalshi_client import API_PREFIX, REST_BASE, KalshiREST, signed_headers

TICKER = next((a for a in sys.argv[1:] if a.startswith("KX")), "KXNCAAFGAME-26DEC22DELMOH-MOH")
MINUTES = float(sys.argv[sys.argv.index("--minutes") + 1]) if "--minutes" in sys.argv else 90.0
SIZE = 1
MAX_INV = 2
JUMP_C, JUMP_WINDOW_S, PAUSE_S = 3.0, 10.0, 20.0
OPEN_MIN, OPEN_MAX = 10.0, 90.0
REPOST_GRACE_S = 3.0


def now_s() -> str:
    return datetime.now(timezone.utc).strftime("%H:%M:%S")


def retry(fn, *a, tries=8, **k):
    """Kalshi answers 429 when we read too fast: back off and try again."""
    for i in range(tries):
        try:
            return fn(*a, **k)
        except Exception as e:
            if i == tries - 1:
                raise
            time.sleep(0.5 * (i + 1))


def log(msg: str) -> None:
    print(f"[game] {now_s()} {msg}", flush=True)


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

    async def post(self, yes_side: str, yes_price: float, xi: int) -> dict:
        body = {"ticker": TICKER, "client_order_id": str(uuid.uuid4()), "side": yes_side,
                "count": f"{SIZE:.2f}", "price": f"{yes_price:.4f}", "time_in_force": "good_till_canceled",
                "post_only": True, "self_trade_prevention_type": "taker_at_cross",
                "cancel_order_on_pause": True, "exchange_index": xi}
        return await self.req("POST", "/portfolio/events/orders", body)

    async def cancel(self, oid: str, xi: int) -> dict:
        return await self.req("DELETE", f"/portfolio/events/orders/{oid}",
                              params={"market_ticker": TICKER, "exchange_index": xi})

    async def cancel_all(self) -> dict:
        return await self.req("DELETE", "/portfolio/events/orders")


def order_side(o: dict) -> str:
    """'bid' = buying YES, 'ask' = selling YES (buying NO), in YES-book terms."""
    s = (o.get("side") or "").lower()
    a = (o.get("action") or "").lower()
    if s in ("bid", "ask"):
        return s
    if s == "yes":
        return "bid" if a == "buy" else "ask"
    return "ask" if a == "buy" else "bid"      # NO buy = YES ask


def order_price(o: dict) -> float:
    return float(o.get("yes_price_dollars") or o.get("price_dollars") or 0)


async def main() -> None:
    rest = KalshiREST()
    m = retry(rest._get, f"/markets/{TICKER}", {})["market"]
    xi = int(m.get("exchange_index") if m.get("exchange_index") is not None else 0)
    log(f"LIVE market maker {TICKER} ({m.get('yes_sub_title')} = YES) | size {SIZE} | max inv {MAX_INV} | "
        f"pull on {JUMP_C:.0f}c move in {JUMP_WINDOW_S:.0f}s | balance ${retry(rest.balance)}")
    od = Orders(rest)
    await od.open()
    r0 = await od.cancel_all()
    log(f"startup cancel-all http {r0.get('_http_status')}")
    mids = deque()
    paused_until = 0.0
    last_post = {"bid": 0.0, "ask": 0.0}
    seen = {x.get("trade_id") for x in retry(rest._get, "/portfolio/fills", {"ticker": TICKER, "limit": 200}).get("fills", [])}
    loop_n = 0
    fl = {"fills": []}
    cash_c = 0.0
    fees_c = 0.0
    end = time.time() + MINUTES * 60
    last_status = 0
    try:
        while time.time() < end:
            try:
                loop_n += 1
                if loop_n % 10 == 1:          # market status every ~10 s (fewer reads, no 429s)
                    mk = await asyncio.to_thread(rest._get, f"/markets/{TICKER}", {})
                    if mk["market"].get("status") not in ("active", "open"):
                        log(f"market status {mk['market'].get('status')}: stopping")
                        break
                book = await asyncio.to_thread(rest.top_of_book, TICKER)
                pos = await asyncio.to_thread(rest.position, TICKER)
                rr = await asyncio.to_thread(rest._get, "/portfolio/orders", {"ticker": TICKER, "status": "resting"})
                if loop_n % 2 == 0:
                    fl = await asyncio.to_thread(rest._get, "/portfolio/fills", {"ticker": TICKER, "limit": 50})
            except Exception as e:
                log(f"read error {str(e)[:80]}")
                await asyncio.sleep(2)
                continue
            yb, ya = book["yes_bid"], book["yes_ask"]
            if yb is None or ya is None:
                await asyncio.sleep(1)
                continue
            mid = 100 * (yb + ya) / 2
            now = time.time()

            # fills
            for x in reversed(fl.get("fills", [])):
                if x.get("trade_id") in seen:
                    continue
                seen.add(x.get("trade_id"))
                n = float(x.get("count_fp") or 0)
                yp = float(x.get("yes_price_dollars") or 0)
                # book_side is Kalshi's YES-book side of our order: bid = we bought YES, ask = we sold YES
                bs = x.get("book_side")
                buy_yes = (bs == "bid") if bs in ("bid", "ask") else ((x.get("side") == "yes") == (x.get("action") == "buy"))
                cash_c += (-1 if buy_yes else 1) * 100 * yp * n
                fees_c += 100 * float(x.get("fee_cost") or 0)
                log(f"FILL {'BOUGHT' if buy_yes else 'SOLD'} {n:g} YES @ {100*yp:.0f}c "
                    f"({'Miami' if buy_yes else 'Delaware'} side) | fee {100*float(x.get('fee_cost') or 0):.2f}c | "
                    f"maker {not x.get('is_taker')} | pos now {pos:+g} | mid {mid:.1f}")

            # jump detector
            mids.append((now, mid))
            while mids and now - mids[0][0] > JUMP_WINDOW_S:
                mids.popleft()
            move = mid - mids[0][1]
            if abs(move) >= JUMP_C and now >= paused_until:
                paused_until = now + PAUSE_S
                log(f"PULL: mid moved {move:+.1f}c in {now - mids[0][0]:.0f}s (score?) - pausing {PAUSE_S:.0f}s")

            # targets
            want = {"bid": None, "ask": None}
            if now >= paused_until:
                opening_ok = OPEN_MIN <= mid <= OPEN_MAX
                if pos < MAX_INV and (opening_ok or pos < 0):
                    want["bid"] = yb
                if pos > -MAX_INV and (opening_ok or pos > 0):
                    want["ask"] = ya
                if pos > 0:
                    want["bid"] = None if pos >= MAX_INV else want["bid"]
                if pos < 0:
                    want["ask"] = None if pos <= -MAX_INV else want["ask"]

            # reconcile with what is actually resting
            mine = {"bid": [], "ask": []}
            for o in rr.get("orders", []):
                mine[order_side(o)].append(o)
            for s in ("bid", "ask"):
                keep = None
                for o in mine[s]:
                    if keep is None and want[s] is not None and abs(order_price(o) - want[s]) < 1e-9:
                        keep = o
                        continue
                    c = await od.cancel(o["order_id"], xi)
                    log(f"CANCEL {s} @ {100*order_price(o):.0f}c http {c.get('_http_status')}")
                if want[s] is not None and keep is None and now - last_post[s] >= REPOST_GRACE_S:
                    r = await od.post(s, want[s], xi)
                    last_post[s] = now
                    log(f"POST {s} {'buy YES' if s == 'bid' else 'sell YES (buy NO)'} @ {100*want[s]:.0f}c | "
                        f"pos {pos:+g} | http {r.get('_http_status')}"
                        + ("" if r.get("_http_status") in (200, 201) else f" {str(r)[:160]}"))

            if now - last_status >= 60:
                last_status = now
                mtm = cash_c + pos * mid - fees_c
                log(f"STATUS mid {mid:.1f} (bid {100*yb:.0f} / ask {100*ya:.0f}) | pos {pos:+g} | "
                    f"cash {cash_c:+.1f}c fees {fees_c:.2f}c | P&L marked at mid {mtm:+.1f}c")
            await asyncio.sleep(1)
    finally:
        r1 = await od.cancel_all()
        log(f"final cancel-all http {r1.get('_http_status')} | pos {retry(rest.position, TICKER):+g} | balance ${retry(rest.balance)}")
        await od.session.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
