"""Coin race (KXCRYPTOLEAD15M) full-set arb, built so a half-filled set can't sit holding the losing coins.

One window at a time, one set per window, 1 contract per coin:
  0. INSTANT: if the 5 asks (+ taker fees) total <= TAKE_MAX (99c), buy all 5 at once: no legging risk.
  1. LEADER FIRST: rest a bid on the most expensive coin only, and only while all 5 bids fit MAX_SET (98c).
  2. THE REST: once the leader fills, rest bids on the other 4 while (cost so far + their bids) <= MAX_SET.
  3. FINISH: whenever the missing coins can be bought at the asks for a set total <= TAKE_MAX, buy them.
  4. BAIL: sell what filled at the bids (IOC) as soon as
       - the set can't be finished even at the bids (cost + missing bids > MAX_SET + BAIL_SLACK), or
       - BAIL_S seconds have passed since the first fill without finishing, or
       - less than CLOSE_S seconds are left.
Entry only with ENTRY_MIN..ENTRY_MAX seconds left in the window. A finished set pays $1 (ties split across
the tied coins, all of which we hold).

--paper (default): no orders; a resting bid counts as filled when a public trade sells YES at or below it
(slightly optimistic: it ignores queue position) or the ask drops to it. Takes fill at the ask, bails at the bid.
--live: real orders on exchange 2.
Run: python3 race_arb.py [--live] [--windows N]"""
import json, math, sys, time, uuid
from datetime import datetime
import requests
from kalshi_client import KalshiREST, REST_BASE, API_PREFIX, signed_headers

S = "KXCRYPTOLEAD15M"
MAX_SET, TAKE_MAX, BAIL_SLACK = 0.98, 0.99, 0.02
BAIL_S, CLOSE_S, ENTRY_MIN, ENTRY_MAX, TICK = 120, 300, 480, 840, 2
LIVE = "--live" in sys.argv
N_WIN = int(sys.argv[sys.argv.index("--windows") + 1]) if "--windows" in sys.argv else 10**9
XI = 2
OUT = "data/race_arb_" + ("live" if LIVE else "paper") + ".jsonl"
r = KalshiREST()


def log(m): print(f"[race{'' if LIVE else '-paper'}] {time.strftime('%H:%M:%S', time.gmtime())} {m}", flush=True)
def ts(s): return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
def fee(p): return math.ceil(100 * 0.07 * p * (1 - p) - 1e-9) / 100
def coin(t): return t.split("-")[-1]


def req(method, path, body=None, params=None):
    P = API_PREFIX + path
    x = requests.request(method, REST_BASE + P, json=body, params=params,
                         headers=signed_headers(r.key_id, r.key, method, P), timeout=10)
    try: d = x.json()
    except Exception: d = {}
    d["_http"] = x.status_code
    return d


class Book:
    """Orders and fills, real or paper."""
    def __init__(self):
        self.pos, self.cost, self.orders, self.seen = {}, 0.0, {}, set()   # orders: t -> (oid, px, placed_ts)

    def bid(self, t, px):
        if t in self.orders and abs(self.orders[t][1] - px) < 1e-9: return
        self.cancel(t)
        oid = "paper"
        if LIVE:
            d = req("POST", "/portfolio/events/orders", {"ticker": t, "client_order_id": str(uuid.uuid4()), "side": "bid",
                    "count": "1.00", "price": f"{px:.4f}", "time_in_force": "good_till_canceled", "post_only": True,
                    "self_trade_prevention_type": "taker_at_cross", "exchange_index": XI})
            if d["_http"] not in (200, 201): log(f"bid {coin(t)} @ {100*px:.0f}c rejected {str(d)[:120]}"); return
            oid = d.get("order_id") or (d.get("order") or {}).get("order_id")
        self.orders[t] = (oid, px, time.time())
        log(f"bid {coin(t)} @ {100*px:.0f}c")

    def cancel(self, t):
        o = self.orders.pop(t, None)
        if o and LIVE:
            req("DELETE", f"/portfolio/events/orders/{o[0]}", params={"market_ticker": t, "exchange_index": XI})

    def cancel_all(self):
        for t in list(self.orders): self.cancel(t)

    def _fill(self, t, n, px, f, why):
        self.pos[t] = self.pos.get(t, 0) + n; self.cost += n * px + f
        log(f"FILL {'BOUGHT' if n > 0 else 'SOLD'} {abs(n):g} {coin(t)} @ {100*px:.0f}c fee {100*f:.1f}c ({why}) | cost {100*self.cost:.1f}c")

    def take(self, t, ask):         # buy 1 now at the ask
        self.cancel(t)
        if not LIVE: self._fill(t, 1, ask, fee(ask), "take"); return True
        d = req("POST", "/portfolio/events/orders", {"ticker": t, "client_order_id": str(uuid.uuid4()), "side": "bid",
                "count": "1.00", "price": f"{ask:.4f}", "time_in_force": "immediate_or_cancel",
                "self_trade_prevention_type": "taker_at_cross", "exchange_index": XI})
        log(f"take {coin(t)} @ {100*ask:.0f}c http {d['_http']} filled {d.get('fill_count')}")
        return float(d.get("fill_count") or 0) >= 1

    def sell(self, t, bid):         # sell what we hold now at the bid
        q = self.pos.get(t, 0)
        if q <= 0: return
        if not LIVE: self._fill(t, -q, bid, fee(bid) * q, "bail"); return
        d = req("POST", "/portfolio/events/orders", {"ticker": t, "client_order_id": str(uuid.uuid4()), "side": "ask",
                "count": f"{q:.2f}", "price": f"{max(bid, 0.01):.4f}", "time_in_force": "immediate_or_cancel",
                "reduce_only": True, "self_trade_prevention_type": "taker_at_cross", "exchange_index": XI})
        log(f"sell {coin(t)} @ {100*bid:.0f}c http {d['_http']} filled {d.get('fill_count')}")

    def sync(self, T, bk):
        """Pick up fills: real fills from Kalshi, or paper fills from the public tape / a crossed ask."""
        if LIVE:
            for t in T:
                for f in r._get("/portfolio/fills", {"ticker": t, "limit": 20}).get("fills", []):
                    if f["fill_id"] in self.seen: continue
                    self.seen.add(f["fill_id"])
                    d = 1 if f["book_side"] == "bid" else -1
                    if d > 0: self.orders.pop(t, None)
                    self._fill(t, d * float(f["count_fp"]), float(f["yes_price_dollars"]), float(f.get("fee_cost") or 0), "fill")
            return
        for t, (oid, px, t0) in list(self.orders.items()):
            hit = bk[t]["yes_ask"] is not None and bk[t]["yes_ask"] <= px + 1e-9
            if not hit:
                for x in r._get("/markets/trades", {"ticker": t, "limit": 50, "min_ts": int(t0)}).get("trades", []):
                    if x["taker_side"] == "no" and float(x["yes_price_dollars"]) <= px + 1e-9 and ts(x["created_time"]) >= t0:
                        hit = True; break
            if hit:
                self.orders.pop(t); self._fill(t, 1, px, 0.0, "maker")


def next_window(done):
    now = time.time()
    ms = r._get("/markets", {"series_ticker": S, "status": "open", "limit": 100}).get("markets", [])
    ev = {}
    for m in ms: ev.setdefault(m["event_ticker"], []).append(m)
    for e, v in sorted(ev.items()):
        if len(v) == 5 and e not in done and ENTRY_MIN < ts(v[0]["close_time"]) - now < ENTRY_MAX:
            return e, [m["ticker"] for m in v], ts(v[0]["close_time"])
    return None


def run_window(e, T, close):
    b = Book(); first_fill, phase, result = None, "leader", None
    log(f"WINDOW {e} | {int(close - time.time())}s left")
    while True:
        now, left = time.time(), close - time.time()
        bk = {t: r.top_of_book(t) for t in T}
        b.sync(T, bk)
        have = [t for t in T if b.pos.get(t, 0) >= 1]
        miss = [t for t in T if t not in have]
        bids = {t: bk[t]["yes_bid"] or 0 for t in T}; asks = {t: bk[t]["yes_ask"] for t in T}
        if have and first_fill is None: first_fill = now
        if not miss:
            b.cancel_all(); result = ("complete", round(1 - b.cost, 4)); break
        finish_cost = b.cost + sum(asks[t] + fee(asks[t]) for t in miss) if all(asks[t] for t in miss) else 9
        # 0/3. instant or finish at the asks
        if finish_cost <= TAKE_MAX + 1e-9 and (have or left > CLOSE_S):
            log(f"{'INSTANT' if not have else 'FINISH'}: set total at the asks {100*finish_cost:.1f}c")
            for t in miss: b.take(t, asks[t])
            continue
        # 4. bail
        if have:
            passive = b.cost + sum(bids[t] for t in miss)
            why = ("can't finish even at the bids" if passive > MAX_SET + BAIL_SLACK + 1e-9 else
                   f"{BAIL_S}s since first fill" if now - first_fill > BAIL_S else
                   "close to the end" if left < CLOSE_S else None)
            if why:
                log(f"BAIL ({why}): selling {[coin(t) for t in have]}")
                b.cancel_all()
                for t in have: b.sell(t, bids[t])
                b.sync(T, {t: r.top_of_book(t) for t in T})
                held = sum(max(b.pos.get(t, 0), 0) for t in T)
                result = ("bail", round(-b.cost, 4) if held == 0 else None); break
        elif left < CLOSE_S:
            b.cancel_all(); result = ("no fill", 0.0); break
        # 1/2. resting bids
        if not all(bids[t] >= 0.01 for t in T):
            b.cancel_all()
        elif phase == "leader" and not have:
            lead = max(T, key=lambda t: bids[t])
            px = bids[lead] - max(0, round(sum(bids.values()) - MAX_SET, 2))
            if sum(bids.values()) <= MAX_SET + 0.02 + 1e-9 and px >= 0.01:
                b.bid(lead, round(px, 2))
            else:
                b.cancel(lead)
            for t in T:
                if t != lead: b.cancel(t)
        else:
            phase = "rest"
            room = MAX_SET - b.cost - sum(bids[t] for t in miss)
            plan = dict((t, bids[t]) for t in miss)
            if room < 0:            # shade the dearest missing coin down to fit
                dear = max(miss, key=lambda t: plan[t]); plan[dear] = round(plan[dear] + room, 2)
            for t in miss:
                if plan[t] >= 0.01 and b.cost + sum(plan.values()) <= MAX_SET + 1e-9: b.bid(t, plan[t])
                else: b.cancel(t)
        time.sleep(TICK)
    rec = {"window": e, "result": result[0], "pnl": result[1], "cost": round(b.cost, 4), "pos": b.pos,
           "t": time.strftime("%H:%M:%S", time.gmtime())}
    with open(OUT, "a") as fh: fh.write(json.dumps(rec) + "\n")
    log(f"RESULT {result[0]} | P&L {'?' if result[1] is None else f'{100*result[1]:+.1f}c'} | spent {100*b.cost:.1f}c")
    return rec


def main():
    log(f"coin race arb ({'LIVE on exchange 2' if LIVE else 'PAPER: no orders'}) | set <= {int(100*MAX_SET)}c, "
        f"finish <= {int(100*TAKE_MAX)}c, bail after {BAIL_S}s or {CLOSE_S}s before close")
    done, n, tot = set(), 0, 0.0
    while n < N_WIN:
        try:
            w = next_window(done)
            if not w: time.sleep(10); continue
            done.add(w[0]); rec = run_window(*w); n += 1; tot += rec["pnl"] or 0
            log(f"TOTAL after {n} windows: {100*tot:+.1f}c")
        except KeyboardInterrupt:
            raise
        except Exception as ex:
            log(f"error {str(ex)[:150]}"); time.sleep(5)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log("stopped")
