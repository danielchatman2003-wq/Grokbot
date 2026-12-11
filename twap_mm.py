"""LIVE: rest a maker bid on the side the Coinbase TWAP favours vs the price to beat.

Rule (the user's test, for diagnosis, losses accepted):
    gap = rolling 60s TWAP of the Coinbase mid - K (the price to beat)
    gap > +band  -> "over":  rest a post-only bid to BUY YES at the best YES bid
    gap < -band  -> "under": rest a post-only bid to BUY NO  at the best NO bid
    otherwise    -> no order
Entry: one resting buy, kept at the best bid of that side; cancelled the moment the side flips.
Exit ("sell at the spread"): while we hold contracts, a resting post-only sell at
max(average entry + 1 tick, best ask of that side). Whatever hasn't sold by the close settles.

The Coinbase book feed starts once and never stops: it runs across every market and reconnects
forever on its own. Quotes are pulled whenever Coinbase is stale (> --stale-s seconds).

Safety: post-only (maker, never pays the spread), --size per order, --max-pos contracts per
market, --max-spend dollars in total for the run, price kept within [--min-px, --max-px],
no new orders in the last --stop-s seconds, a Kalshi order group per market as a hard cap,
and every resting order is cancelled on a market change and on exit.

    python3 twap_mm.py                # LIVE with the defaults below
    python3 twap_mm.py --dry-run      # same logic, no orders sent
"""
import argparse
import asyncio
import csv
import json
import os
import signal
import time
from datetime import datetime, timezone

import websockets

from coinbase_book import CoinbaseBook, run_coinbase_book
from kalshi_client import KalshiAsync, KalshiREST, signed_headers
from price_feeds import KALSHI_WS_PATH, KALSHI_WS_URL

OUT = os.path.join(os.path.dirname(__file__), "analysis", "output")
FILLS_CSV = os.path.join(OUT, "twap_mm_fills.csv")


def grid_up(p: float) -> float:
    """Round a price UP onto Kalshi's tick grid. Live: average 52.5c + 1c = 53.5c was rejected as an
    invalid price (1c steps between 10c and 90c), five times, and halted the bot holding 2 YES."""
    import math
    t = tick(p)
    return round(math.ceil(round(p / t, 6)) * t, 4)


def fee_dollars(price: float, count: float) -> float:
    """Kalshi taker fee: 0.07 * p * (1-p) per contract. Live check: 2 contracts sold at 54c were
    charged $0.0348 = the exact formula to 4 decimals (not rounded up to the cent)."""
    return round(0.07 * price * (1 - price) * count, 4)


def tick(p: float) -> float:
    """Kalshi price step: 0.1c below 10c and above 90c, 1c in between."""
    return 0.001 if p < 0.10 - 1e-9 or p >= 0.90 - 1e-9 else 0.01


def now_s() -> str:
    return datetime.now(timezone.utc).strftime("%H:%M:%S.%f")[:-3]


def iso_ts(s: str) -> float:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


class TwapMM:
    def __init__(self, a: argparse.Namespace):
        self.a = a
        self.live = not a.dry_run
        self.rest = KalshiREST()
        self.api = KalshiAsync(self.rest.key_id, self.rest.key)
        self.cb = CoinbaseBook()
        # current market
        self.ticker: str | None = None
        self.K = 0.0
        self.close_ts = 0.0
        self.xi = 2                       # exchange_index (shard) of the market
        self.group_id: str | None = None
        self.yes_bids: dict[float, float] = {}
        self.no_bids: dict[float, float] = {}
        self.book_ok = False
        # our state
        # resting orders by slot: {"id","want":"YES"/"NO","price"(YES-book price),"count","kind"}
        self.orders: dict[str, dict | None] = {"entry": None, "exit": None}
        self.busy = {"entry": False, "exit": False}
        self.last_action = {"entry": 0.0, "exit": 0.0}
        self.pos = {"YES": 0.0, "NO": 0.0}       # contracts held in this market
        self.cost = {"YES": 0.0, "NO": 0.0}      # $ paid in this market
        self.spent = 0.0                          # $ paid over the whole run
        self.errors = 0
        self.halted = False
        self.want: str | None = None
        self.last_entry_fill = -1e9
        self.realized = 0.0      # $ realised on round trips over the whole run
        self.stopping = False
        self.stop_since: dict[str, float] = {}   # side -> when its stop-loss triggered (maker stop mode)
        self.stop_block_until = 0.0
        self.stop_order_ids: set[str] = set()   # our stop IOCs: their fills are booked from the response
        self.prior_cost = 0.0    # cost of positions left to settle in earlier markets (still at risk)
        self.markets: list[dict] = []
        self.proceeds = {"YES": 0.0, "NO": 0.0}  # $ received from exits in this market
        self.stats = {"creates": 0, "amends": 0, "cancels": 0, "fills": 0, "exits": 0, "stale_pulls": 0}

    # ---------------- signal ----------------
    def gap(self) -> float | None:
        if self.cb.mid_twap.coverage() < self.a.twap_warmup:
            return None
        tw = self.cb.mid_twap.value()
        return None if tw is None else tw - self.K

    def target(self) -> tuple[str | None, float | None, str]:
        """(want 'YES'/'NO'/None, YES-book price to rest at, reason)."""
        if self.halted:
            return None, None, "halted"
        if self.ticker is None or not self.book_ok or not self.yes_bids or not self.no_bids:
            return None, None, "no Kalshi book"
        if time.time() - self.cb.ts > self.a.stale_s:
            return None, None, "Coinbase stale"
        if self.close_ts - time.time() < self.a.stop_s:
            return None, None, "final seconds"
        g = self.gap()
        if g is None:
            return None, None, "TWAP warming up"
        want = "YES" if g > self.a.band else "NO" if g < -self.a.band else None
        if want is None:
            return None, None, f"inside band ({g:+.2f})"
        if self.stop_since or time.monotonic() < self.stop_block_until:
            return None, None, "stop-loss active / cooldown"
        other = "NO" if want == "YES" else "YES"
        if self.pos[other] > 1e-9:
            # Live: TWAP crossed K while holding 1 NO @47c, bot bought YES @61c -> held both sides,
            # which pay exactly $1 together (Kalshi doesn't net them) = a locked loss. Only exit.
            return None, None, f"holding {other}: exit first"
        if self.pos[want] + self.a.size > self.a.max_pos + 1e-9:
            return None, None, f"max position {want}"
        if time.monotonic() - self.last_entry_fill < self.a.entry_cooldown:
            # dry run bought 3 NO in 9s chasing one fast move: space the entries out
            return None, None, "cooldown after fill"
        if self.pos[want] > 1e-9 and self.no_bids and self.yes_bids:
            # Live 21:16:42: added a 2nd NO @61c while the 1st (63c) was 3c down; both stopped
            # out at 52c = -20c. Never average down: only add while the position isn't losing.
            bid_w = max(self.yes_bids) if want == "YES" else max(self.no_bids)
            if bid_w < self.cost[want] / self.pos[want] - 1e-9:
                return None, None, f"{want} underwater: no averaging down"
        if self.a.mid_confirm >= 0 and self.cb.ready and self.cb.mid() is not None:
            # Live: all three stop-outs were NO buys while the Coinbase mid was well ABOVE the 60s
            # TWAP (price rising toward YES; the TWAP lags ~30s). Only enter when the live mid
            # isn't moving against the side by more than mid_confirm dollars.
            lead = self.cb.mid() - self.cb.mid_twap.value()
            if (want == "NO" and lead > self.a.mid_confirm) or (want == "YES" and lead < -self.a.mid_confirm):
                return None, None, f"CB mid moving against {want} ({lead:+.2f} vs TWAP)"
        if want == "YES":
            px = max(self.yes_bids)                  # join the best YES bid
            pay = px
            yes_book_price, side = px, "bid"
        else:
            nb = max(self.no_bids)                   # join the best NO bid == YES ask at 1-nb
            pay = nb
            yes_book_price, side = round(1 - nb, 4), "ask"
        if not (self.a.min_px <= pay <= self.a.max_px):
            return None, None, f"{want} price {pay:.3f} outside [{self.a.min_px}, {self.a.max_px}]"
        if self.at_risk() + pay * self.a.size > self.a.max_spend + 1e-9:
            return None, None, "max at-risk reached"
        return want, yes_book_price, "ok"

    def exit_target(self) -> tuple[str | None, float | None, float]:
        """Sell what we hold "at the spread": (held side, YES-book price, count).
        Price = max(average entry + 1 tick, best ask of that side): never sells below entry + spread,
        and takes a better price if the market has moved our way. Exits keep working to the close."""
        if self.halted or not self.book_ok or not self.yes_bids or not self.no_bids:
            return None, None, 0.0
        held = [w for w in ("YES", "NO") if self.pos[w] >= 1 - 1e-9]
        if not held:
            return None, None, 0.0
        w = max(held, key=lambda x: self.pos[x])
        avg = self.cost[w] / self.pos[w]
        best_bid_w = max(self.yes_bids) if w == "YES" else max(self.no_bids)
        best_ask_w = 1 - max(self.no_bids) if w == "YES" else 1 - max(self.yes_bids)
        if w in self.stop_since:
            sell = round(best_ask_w, 4)      # STOP mode: front of the sellers, follow it down (maker)
        else:
            sell = max(grid_up(avg + tick(avg)), round(best_ask_w, 4))
        if sell <= best_bid_w + 1e-9:            # would cross (post-only rejects): rest one tick above
            sell = round(best_bid_w + tick(best_bid_w), 4)
        sell = grid_up(sell)
        sell = min(sell, 0.999)
        # selling YES = ask on the YES book at `sell`; selling NO at `sell` = bid on the YES book at 1-sell
        yes_px = sell if w == "YES" else round(1 - sell, 4)
        return w, yes_px, float(int(self.pos[w]))

    def at_risk(self) -> float:
        """$ that could still be lost: cost of contracts held + realised losses so far. Round trips
        that made money don't use up the budget (a cap on gross buying stopped after ~10 trips)."""
        return self.cost["YES"] + self.cost["NO"] + max(0.0, -self.realized) + self.prior_cost

    # ---------------- stop-loss ----------------
    def check_stop(self) -> bool:
        """If what we hold is down `stop_loss` per contract at the price we could sell at right now
        (best bid of that side), switch that side's exit to STOP mode: a maker (post-only, no fee)
        sell that joins the best ask and follows it down, instead of waiting for entry + 1c.
        Live run: positions went -31c and -12c on paper with nothing to cut them.
        Optional: --stop-taker-after N crosses as a taker (pays the fee) if still unfilled after N s."""
        if not self.book_ok or not self.yes_bids or not self.no_bids:
            return False
        for w in ("YES", "NO"):
            n = self.pos[w]
            if n < 1 - 1e-9:
                self.stop_since.pop(w, None)
                continue
            if w in self.stop_since:
                wait = self.a.stop_taker_after
                if wait > 0 and not self.stopping and time.monotonic() - self.stop_since[w] >= wait:
                    bid = max(self.yes_bids) if w == "YES" else max(self.no_bids)
                    self.stopping = True
                    print(f"[twap] {now_s()} !!! STOP {w}: maker sell unfilled after {wait:g}s -> taker")
                    asyncio.get_running_loop().create_task(self.do_taker_stop(w, bid, float(int(n))))
                    return True
                continue
            avg = self.cost[w] / n
            bid = max(self.yes_bids) if w == "YES" else max(self.no_bids)   # where we could sell now
            loss = avg - bid
            if loss >= self.a.stop_loss - 1e-9 and self.a.stop_loss > 0:
                self.stop_since[w] = time.monotonic()
                self.stats["stops"] = self.stats.get("stops", 0) + 1
                self.stop_block_until = time.monotonic() + self.a.stop_cooldown
                print(f"[twap] {now_s()} !!! STOP-LOSS {n:g} {w}: avg {avg:.3f}, bid {bid:.3f} "
                      f"(-{100 * loss:.1f}c/contract) -> maker sell at the best ask, following it down")
        return False

    async def do_taker_stop(self, w: str, bid: float, count: float) -> None:
        """Optional fallback only (--stop-taker-after): sell now with an IOC, paying the taker fee."""
        try:
            for slot in ("entry", "exit"):
                if self.orders[slot]:
                    await self.cancel(slot, "taker stop")
            side = "ask" if w == "YES" else "bid"
            yes_px = bid if w == "YES" else round(1 - bid, 4)
            slip = 2 * tick(bid)
            yes_px = round(yes_px - slip, 4) if side == "ask" else round(yes_px + slip, 4)
            yes_px = min(max(yes_px, 0.001), 0.999)
            if not self.live:
                filled, px, fee_paid = count, bid, fee_dollars(bid, count)
            else:
                r = await self.api.ioc(self.ticker, side, yes_px, count, self.xi)
                oid = r.get("order_id") or (r.get("order") or {}).get("order_id")
                if oid:
                    self.stop_order_ids.add(oid)
                filled = float(r.get("fill_count") or 0)
                avg_yes = float(r.get("average_fill_price") or yes_px)
                px = avg_yes if w == "YES" else round(1 - avg_yes, 4)
                fee_paid = float(r.get("average_fee_paid") or 0) * filled
                print(f"[twap] {now_s()} taker stop http {r.get('_http_status')} | filled {filled:g}/{count:g}"
                      + ("" if filled else f" | {json.dumps(r)[:250]}"))
            if filled > 0:
                self.book_fill("exit", w, px, filled, "STOP taker")
                self.realized -= fee_paid
        except Exception as e:
            self.note_error(f"taker stop exception {e!r}")
        finally:
            self.stopping = False

    # ---------------- order management (called on every Coinbase / Kalshi update) ----------------
    def on_update(self) -> None:
        if self.check_stop():
            return
        want, px, why = self.target()
        if want != self.want:
            g = self.gap()
            print(f"[twap] {now_s()} entry side -> {want or 'none'} ({why}) | TWAP-K "
                  f"{'n/a' if g is None else f'{g:+.2f}'}")
            self.want = want
        self.manage("entry", want, px, self.a.size)
        w, xpx, cnt = self.exit_target()
        self.manage("exit", w, xpx, cnt)

    def manage(self, slot: str, want: str | None, px: float | None, count: float) -> None:
        if self.busy[slot]:
            return
        o = self.orders[slot]
        ready = time.monotonic() - self.last_action[slot] >= self.a.requote_s
        if o and (want != o["want"] or px is None):
            self.launch(slot, self.cancel(slot, "no longer wanted" if want is None else f"side now {want}"))
        elif o and ready and (px != o["price"] or abs(count - o["count"]) > 1e-9):
            self.launch(slot, self.amend(slot, px, count))
        elif not o and want and ready and count >= 1:
            self.launch(slot, self.create(slot, want, px, count))

    def launch(self, slot: str, coro) -> None:
        self.busy[slot] = True
        self.last_action[slot] = time.monotonic()
        asyncio.get_running_loop().create_task(self._run(slot, coro))

    async def _run(self, slot: str, coro) -> None:
        try:
            await coro
        except Exception as e:
            self.note_error(f"{slot} exception {e!r}")
        finally:
            self.busy[slot] = False

    def note_error(self, msg: str) -> None:
        self.errors += 1
        print(f"[twap] {now_s()} ERROR {msg}")
        if self.errors >= self.a.max_errors:
            self.halted = True
            print(f"[twap] {self.errors} errors: HALTED (no new orders until restart)")

    @staticmethod
    def side_price(want: str, yes_book_price: float) -> float:
        """Price in terms of the side itself (YES price for YES, NO price for NO)."""
        return yes_book_price if want == "YES" else round(1 - yes_book_price, 4)

    @staticmethod
    def book_side(slot: str, want: str) -> str:
        """Side on the YES book: buy YES / sell NO = bid; sell YES / buy NO = ask."""
        buying_yes = (slot == "entry") == (want == "YES")
        return "bid" if buying_yes else "ask"

    def describe(self, slot: str, want: str, px: float, count: float) -> str:
        return f"{'BUY' if slot == 'entry' else 'SELL'} {count:g} {want} @ {self.side_price(want, px):.3f}"

    async def create(self, slot: str, want: str, px: float, count: float) -> None:
        g = self.gap()
        gs = "n/a" if g is None else f"{g:+.2f}"
        if not self.live:
            self.orders[slot] = {"id": "dry", "want": want, "price": px, "count": count}
            print(f"[twap] {now_s()} DRY post {self.describe(slot, want, px, count)} | TWAP-K {gs}")
            return
        t0 = time.perf_counter_ns()
        r = await self.api.create(self.ticker, self.book_side(slot, want), px, int(count), self.xi,
                                  post_only=True, order_group_id=self.group_id)
        us = (time.perf_counter_ns() - t0) // 1000
        st = r.get("_http_status")
        oid = r.get("order_id") or (r.get("order") or {}).get("order_id")
        if st not in (200, 201) or not oid:
            if "post only cross" in json.dumps(r):
                # the book moved before our order landed; post-only refused to take. Not a fault:
                # retry on the next update (live: counting these as errors halted the bot)
                self.stats["post_only_rejects"] = self.stats.get("post_only_rejects", 0) + 1
                print(f"[twap] {now_s()} post-only reject {self.describe(slot, want, px, count)} (book moved); retrying")
                return
            self.note_error(f"create {self.describe(slot, want, px, count)} http {st}: {json.dumps(r)[:300]}")
            return
        self.stats["creates"] += 1
        self.orders[slot] = {"id": oid, "want": want, "price": px, "count": count}
        print(f"[twap] {now_s()} POSTED {self.describe(slot, want, px, count)} | TWAP-K {gs} | "
              f"{us:,}us | order {oid[:8]}")
        filled = float(r.get("fill_count") or 0)
        if filled:  # post-only shouldn't fill on entry, but book it if it does
            self.book_fill(slot, want, self.side_price(want, px), filled, "on post")
            self.orders[slot]["count"] -= filled
            if self.orders[slot]["count"] <= 1e-9:
                self.orders[slot] = None

    async def amend(self, slot: str, px: float, count: float) -> None:
        o = self.orders[slot]
        if o is None:
            # filled (or pulled) between launching this task and it starting to run. Live:
            # a fill landing in that gap raised TypeError and counted toward the halt.
            return
        if not self.live:
            o["price"], o["count"] = px, count
            return
        r = await self.api.amend(o["id"], self.ticker, self.book_side(slot, o["want"]), px, int(count), self.xi)
        st = r.get("_http_status")
        if st not in (200, 201):
            # it may have filled or been cancelled meanwhile: drop it; the fill feed books fills
            print(f"[twap] {now_s()} {slot} amend failed http {st}: {json.dumps(r)[:200]} -> dropping it")
            await self._cancel_quiet(o["id"])
            if self.orders[slot] is o:
                self.orders[slot] = None
            return
        self.stats["amends"] += 1
        new_id = r.get("order_id") or (r.get("order") or {}).get("order_id")
        if new_id:
            o["id"] = new_id
        o["price"], o["count"] = px, count

    async def cancel(self, slot: str, why: str) -> None:
        o, self.orders[slot] = self.orders[slot], None
        if o is None:
            return
        if self.live:
            r = await self.api.cancel(o["id"], self.ticker, self.xi)
            self.stats["cancels"] += 1
            if r.get("_http_status") not in (200, 201, 204, 404):
                print(f"[twap] {now_s()} cancel http {r.get('_http_status')}: {json.dumps(r)[:200]}")
        print(f"[twap] {now_s()} PULLED {self.describe(slot, o['want'], o['price'], o['count'])} ({why})")

    async def _cancel_quiet(self, oid: str) -> None:
        try:
            await self.api.cancel(oid, self.ticker, self.xi)
        except Exception:
            pass

    # ---------------- fills ----------------
    def book_fill(self, slot: str, want: str, price: float, count: float, source: str) -> None:
        """price is in terms of `want` (YES price for YES, NO price for NO)."""
        if slot == "entry":
            self.pos[want] += count
            self.cost[want] += price * count
            self.spent += price * count
            self.stats["fills"] += 1
            self.last_entry_fill = time.monotonic()
            pnl = ""
        else:
            avg = self.cost[want] / self.pos[want] if self.pos[want] > 0 else price
            count = min(count, self.pos[want])
            self.pos[want] -= count
            self.cost[want] -= avg * count
            self.proceeds[want] += price * count
            self.realized += (price - avg) * count
            self.stats["exits"] += 1
            pnl = f" | round trip {100 * (price - avg) * count:+.1f}c"
        g = self.gap()
        mid = (max(self.yes_bids) + 1 - max(self.no_bids)) / 2 if self.yes_bids and self.no_bids else float("nan")
        verb = "BOUGHT" if slot == "entry" else "SOLD"
        if slot == "exit" and want in self.stop_since and source == "live":
            source = "live STOP maker"
        print(f"[twap] {now_s()} *** FILL ({source}) {verb} {count:g} {want} @ {price:.3f}{pnl} | TWAP-K "
              f"{'n/a' if g is None else f'{g:+.2f}'} | YES mid {mid:.3f} | {self.close_ts - time.time():.0f}s left "
              f"| holding YES {self.pos['YES']:g} NO {self.pos['NO']:g} | realised {100 * self.realized:+.1f}c "
              f"| at risk ${self.at_risk():.2f}")
        os.makedirs(OUT, exist_ok=True)
        new = not os.path.exists(FILLS_CSV)
        with open(FILLS_CSV, "a", newline="") as f:
            w = csv.writer(f)
            if new:
                w.writerow(["ts", "ticker", "K", "action", "side", "price", "count", "twap_gap", "cb_mid_gap",
                            "yes_mid", "seconds_left", "live"])
            cbm = self.cb.mid()
            w.writerow([f"{time.time():.3f}", self.ticker, self.K, "buy" if slot == "entry" else "sell", want,
                        price, count, "" if g is None else f"{g:.2f}",
                        "" if cbm is None else f"{cbm - self.K:.2f}", f"{mid:.4f}",
                        f"{self.close_ts - time.time():.1f}", int(self.live)])

    def on_my_fill(self, m: dict) -> None:
        if m.get("market_ticker") not in (None, self.ticker):
            return
        cnt = float(m.get("count_fp") or m.get("count") or 0)
        if m.get("order_id") in self.stop_order_ids:
            return
        for slot, o in self.orders.items():
            if o and m.get("order_id") == o["id"]:
                yes_px = float(m.get("yes_price_dollars") or o["price"])
                self.book_fill(slot, o["want"], self.side_price(o["want"], yes_px), cnt, "live")
                o["count"] -= cnt
                if o["count"] <= 1e-9:
                    self.orders[slot] = None
                return
        print(f"[twap] {now_s()} fill for an order we don't track: {json.dumps(m)[:300]}")

    def on_public_trade(self, m: dict) -> None:
        """Dry run: a trade at a price strictly through our resting price fills us."""
        if self.live or m.get("market_ticker") != self.ticker:
            return
        px = float(m.get("yes_price_dollars") or 0)
        for slot, o in list(self.orders.items()):
            if not o:
                continue
            if self.book_side(slot, o["want"]) == "bid" and px < o["price"] - 1e-9:
                hit = True     # someone sold YES below our YES bid
            elif self.book_side(slot, o["want"]) == "ask" and px > o["price"] + 1e-9:
                hit = True     # someone bought YES above our YES ask
            else:
                hit = False
            if hit:
                self.book_fill(slot, o["want"], self.side_price(o["want"], o["price"]), o["count"], "dry thru")
                self.orders[slot] = None

    # ---------------- feeds ----------------
    async def run_market(self) -> None:
        while True:
            if self.ticker is None or time.time() >= self.close_ts:
                try:
                    m = await asyncio.to_thread(self.rest.current_btc15_market)
                except Exception as e:
                    print(f"[twap] market lookup failed: {e!r}")
                    m = None
                if m and m["ticker"] != self.ticker:
                    await self.start_market(m)
            await asyncio.sleep(0.5)

    async def start_market(self, m: dict) -> None:
        for slot in ("entry", "exit"):
            if self.orders[slot]:
                await self.cancel(slot, "market rolled")
        if self.ticker:
            self.markets.append({"ticker": self.ticker, "K": self.K, "pos": dict(self.pos),
                                 "cost": dict(self.cost), "proceeds": dict(self.proceeds)})
            self.report(self.markets[-1])
            self.prior_cost += self.cost["YES"] + self.cost["NO"]   # left to settle: still at risk
        self.book_ok = False
        self.yes_bids, self.no_bids = {}, {}
        self.ticker, self.K = m["ticker"], float(m["floor_strike"])
        self.close_ts = iso_ts(m["close_time"])
        self.xi = int(m.get("exchange_index") or 2)
        self.pos, self.cost, self.group_id, self.want = {"YES": 0.0, "NO": 0.0}, {"YES": 0.0, "NO": 0.0}, None, None
        self.proceeds = {"YES": 0.0, "NO": 0.0}
        self.stop_since = {}
        if self.live:
            try:
                held, exposure = await asyncio.to_thread(self.rest.market_position_detail, self.ticker)
            except Exception as e:
                self.halted = True
                print(f"[twap] couldn't read position ({e!r}): HALTED")
                return
            # resume what we hold, at Kalshi's own cost for it, so the exit is priced right
            if held > 0:
                self.pos["YES"], self.cost["YES"] = held, exposure
            elif held < 0:
                self.pos["NO"], self.cost["NO"] = -held, exposure
            # Kalshi's order-group limit counts every contract FILLED in the group (sells too), not the
            # position: a cap of 3 rejected all orders after 2 round trips. It's a runaway backstop.
            g = await self.api.create_order_group(int(self.a.group_limit), self.xi)
            self.group_id = g.get("order_group_id")
            if not self.group_id:
                print(f"[twap] order group create failed: {json.dumps(g)[:200]} (continuing; per-order caps still apply)")
        print(f"[twap] === market {self.ticker} | K {self.K:,.2f} | closes {m['close_time']} | "
              f"held YES {self.pos['YES']:g} NO {self.pos['NO']:g} (cost ${self.cost['YES'] + self.cost['NO']:.2f}) | "
              f"{'LIVE' if self.live else 'DRY RUN'} ===")

    async def run_kalshi(self) -> None:
        """Kalshi order book + trades for the current market, and our own fills."""
        while True:
            ticker = self.ticker
            if ticker is None:
                await asyncio.sleep(0.2)
                continue
            try:
                hdrs = signed_headers(self.rest.key_id, self.rest.key, "GET", KALSHI_WS_PATH)
                async with websockets.connect(KALSHI_WS_URL, additional_headers=hdrs, ping_interval=20) as ws:
                    await ws.send(json.dumps({"id": 1, "cmd": "subscribe", "params": {
                        "channels": ["orderbook_delta", "trade"], "market_tickers": [ticker]}}))
                    await ws.send(json.dumps({"id": 2, "cmd": "subscribe", "params": {"channels": ["fill"]}}))
                    last_seq = None
                    while self.ticker == ticker:
                        try:
                            raw = await asyncio.wait_for(ws.recv(), 1.0)
                        except asyncio.TimeoutError:
                            continue
                        m = json.loads(raw)
                        typ, body = m.get("type"), m.get("msg", {})
                        if typ == "orderbook_snapshot":
                            self.yes_bids = {float(p): float(s) for p, s in body.get("yes_dollars_fp", [])}
                            self.no_bids = {float(p): float(s) for p, s in body.get("no_dollars_fp", [])}
                            last_seq, self.book_ok = m.get("seq"), True
                        elif typ == "orderbook_delta":
                            seq = m.get("seq")
                            if last_seq is not None and seq != last_seq + 1:
                                print(f"[twap] book sequence gap {last_seq}->{seq}; resubscribing")
                                self.book_ok = False
                                break
                            last_seq = seq
                            book = self.yes_bids if body["side"] == "yes" else self.no_bids
                            p = float(body["price_dollars"])
                            size = book.get(p, 0.0) + float(body["delta_fp"])
                            if size <= 1e-9:
                                book.pop(p, None)
                            else:
                                book[p] = size
                            self.on_update()
                        elif typ == "trade":
                            self.on_public_trade(body)
                        elif typ == "fill":
                            self.on_my_fill(body)
                        elif typ == "error":
                            print(f"[twap] ws error: {m}")
            except Exception as e:
                self.book_ok = False
                print(f"[twap] Kalshi ws disconnected: {e!r}; reconnecting")
                await asyncio.sleep(1)

    async def watchdog(self) -> None:
        """Coinbase must never be silently stale: pull the order and say so."""
        warned = False
        while True:
            await asyncio.sleep(0.5)
            if self.cb.ts == 0:          # no Coinbase update yet: nothing to be stale about
                continue
            stale = time.time() - self.cb.ts > self.a.stale_s
            if stale and not warned:
                print(f"[twap] {now_s()} Coinbase feed stale ({time.time() - self.cb.ts:.1f}s) - pulling order")
                self.stats["stale_pulls"] += 1
                warned = True
                if self.orders["entry"] and not self.busy["entry"]:
                    self.launch("entry", self.cancel("entry", "Coinbase stale"))
            elif not stale and warned:
                print(f"[twap] {now_s()} Coinbase feed back")
                warned = False

    async def status(self) -> None:
        while True:
            await asyncio.sleep(self.a.status_s)
            g = self.gap()
            rest = " ".join(f"{k}:{self.describe(k, o['want'], o['price'], o['count'])}"
                            for k, o in self.orders.items() if o) or "-"
            yb = max(self.yes_bids) if self.yes_bids else None
            nb = max(self.no_bids) if self.no_bids else None
            book = f"YES {yb:.3f}/{1 - nb:.3f} NO {nb:.3f}/{1 - yb:.3f}" if yb and nb else "book n/a"
            print(f"[twap] {now_s()} {self.ticker} {self.close_ts - time.time():4.0f}s | CB mid "
                  f"{(self.cb.mid() or 0) - self.K:+7.2f} TWAP {'n/a' if g is None else f'{g:+7.2f}'} vs K "
                  f"[{self.cb.mid_twap.coverage():.0f}s] | want {self.want or '-'} | resting {rest} | {book} | "
                  f"pos YES {self.pos['YES']:g} NO {self.pos['NO']:g} | realised {100 * self.realized:+.1f}c | "
                  f"at risk ${self.at_risk():.2f} | {self.stats}")

    def report(self, mk: dict) -> None:
        pr = mk.get("proceeds", {"YES": 0.0, "NO": 0.0})
        print(f"[twap] === done {mk['ticker']}: sold for ${pr['YES'] + pr['NO']:.2f}; still holding "
              f"YES {mk['pos']['YES']:g} (cost ${mk['cost']['YES']:.2f}) NO {mk['pos']['NO']:g} "
              f"(cost ${mk['cost']['NO']:.2f}) -> those settle at $1/$0 ===")

    async def run(self) -> None:
        await self.api.open()
        if self.live:
            r = await self.api.cancel_all()
            print(f"[twap] startup cancel-all: http {r.get('_http_status')}")
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop.set)
        tasks = [asyncio.create_task(run_coinbase_book(self.cb, lambda t: self.on_update())),
                 asyncio.create_task(self.run_market()), asyncio.create_task(self.run_kalshi()),
                 asyncio.create_task(self.watchdog()), asyncio.create_task(self.status())]
        print(f"[twap] started {'LIVE' if self.live else 'DRY RUN'} | band ${self.a.band} | size {self.a.size} | "
              f"max pos {self.a.max_pos}/market | stop-loss {100 * self.a.stop_loss:.0f}c | max at risk ${self.a.max_spend} | fills/market {self.a.group_limit} | price {self.a.min_px}-{self.a.max_px}")
        try:
            if self.a.seconds:
                await asyncio.wait_for(stop.wait(), self.a.seconds)
            else:
                await stop.wait()
        except asyncio.TimeoutError:
            pass
        print("[twap] stopping: cancelling orders")
        if self.live:
            r = await self.api.cancel_all()
            print(f"[twap] cancel-all: http {r.get('_http_status')}")
        if self.ticker:
            self.report({"ticker": self.ticker, "K": self.K, "pos": self.pos, "cost": self.cost,
                         "proceeds": self.proceeds})
        for t in tasks:
            t.cancel()
        await self.api.close()


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dry-run", action="store_true", help="no orders sent; trades through our price count as fills")
    ap.add_argument("--band", type=float, default=0.0, help="$ the TWAP must be beyond K before picking a side")
    ap.add_argument("--size", type=int, default=1, help="contracts per order")
    ap.add_argument("--max-pos", type=float, default=3, help="max contracts held per side per market")
    ap.add_argument("--max-spend", type=float, default=5.0,
                    help="max $ at risk: cost of contracts held (incl. earlier markets) + realised losses")
    ap.add_argument("--min-px", type=float, default=0.05, help="don't buy a side cheaper than this")
    ap.add_argument("--max-px", type=float, default=0.95, help="don't buy a side dearer than this")
    ap.add_argument("--stop-s", type=float, default=15.0, help="no orders in the last N seconds of a market")
    ap.add_argument("--stale-s", type=float, default=3.0, help="pull if Coinbase hasn't updated for N seconds")
    ap.add_argument("--twap-warmup", type=float, default=60.0, help="seconds of Coinbase data before trading")
    ap.add_argument("--requote-s", type=float, default=0.5, help="min seconds between order actions")
    ap.add_argument("--stop-loss", type=float, default=0.05,
                    help="once a position is down this much per contract at its best bid, sell it as a maker at "
                         "the best ask, following the ask down, $ (0 = off)")
    ap.add_argument("--stop-cooldown", type=float, default=15.0, help="seconds with no new entries after a stop")
    ap.add_argument("--stop-taker-after", type=float, default=0.0,
                    help="if a maker stop sell is still unfilled after N seconds, cross as a taker (0 = never)")
    ap.add_argument("--group-limit", type=int, default=40,
                    help="Kalshi order-group cap: total contracts filled (buys + sells) per market")
    ap.add_argument("--mid-confirm", type=float, default=5.0,
                    help="skip entries when the Coinbase mid is this many $ past the TWAP against the side (-1 = off)")
    ap.add_argument("--entry-cooldown", type=float, default=10.0, help="seconds after an entry fill before the next entry")
    ap.add_argument("--max-errors", type=int, default=5, help="halt after this many order errors")
    ap.add_argument("--status-s", type=float, default=15.0)
    ap.add_argument("--seconds", type=float, default=0, help="stop after N seconds (0 = run until stopped)")
    asyncio.run(TwapMM(ap.parse_args()).run())


if __name__ == "__main__":
    main()
