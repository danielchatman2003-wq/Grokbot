"""Both-sides + add-to-the-confirmed-leader bot for one two-player/two-team Kalshi event.

Rules (the user's strategy with the fixes from the Nov 3 review):
  1. PAIR: rest maker bids for 1 YES on each side at the best bid while the two bids sum <= PAIR_MAX.
     If one leg fills and the other is still open after PAIR_TAKE_S, buy the other at the ask if the
     pair then costs <= PAIR_TAKE_MAX.
  2. ADD only to the LEADER: when a side's mid has HELD at or above 60c / 70c / 80c for HOLD_S, rest a maker
     bid for 1 YES on it (cancelled and re-tried every 60 s while the lead holds). Never add to a side
     under 50c, never at 90c or above, at most MAX_ADDS adds.
  3. STOP adding once the event is down STOP_LOSS_C (marked at the bids).
  4. Never sells (so it can never go short by mistake); everything is held to settlement.
Run:  python3 pair_bot.py EVENT_TICKER [--dry-run]
"""
import sys, time, uuid
import requests
from kalshi_client import KalshiREST, REST_BASE, API_PREFIX, signed_headers

EVENT = sys.argv[1]
DRY = "--dry-run" in sys.argv
PAIR_MAX, PAIR_TAKE_MAX, PAIR_TAKE_S = 1.00, 1.02, 180
LEVELS, HOLD_S, MAX_ADDS, ADD_MAX_PX, ADD_MIN_PX = (0.60, 0.70, 0.80), 300, 3, 0.90, 0.50
STOP_LOSS_C, ORDER_TTL_S = 30, 60
r = KalshiREST()


def log(m): print(f"[pair] {time.strftime('%H:%M:%S', time.gmtime())} {m}", flush=True)


def req(method, path, body=None, params=None):
    p = API_PREFIX + path
    x = requests.request(method, REST_BASE + p, json=body, params=params,
                         headers=signed_headers(r.key_id, r.key, method, p), timeout=10)
    try: d = x.json()
    except Exception: d = {}
    d["_http"] = x.status_code
    return d


def bid(ticker, price, xi, tag):
    if DRY:
        log(f"DRY bid 1 {ticker.split('-')[-1]} @ {100*price:.0f}c ({tag})"); return "dry-" + uuid.uuid4().hex[:6]
    d = req("POST", "/portfolio/events/orders", {"ticker": ticker, "client_order_id": str(uuid.uuid4()), "side": "bid",
            "count": "1.00", "price": f"{price:.4f}", "time_in_force": "good_till_canceled", "post_only": True,
            "self_trade_prevention_type": "taker_at_cross", "cancel_order_on_pause": True, "exchange_index": xi})
    oid = d.get("order_id") or (d.get("order") or {}).get("order_id")
    log(f"bid 1 {ticker.split('-')[-1]} @ {100*price:.0f}c ({tag}) http {d['_http']}" + ("" if oid else f" {str(d)[:120]}"))
    return oid


def take(ticker, price, xi, tag):
    if DRY:
        log(f"DRY take 1 {ticker.split('-')[-1]} @ {100*price:.0f}c ({tag})"); return
    d = req("POST", "/portfolio/events/orders", {"ticker": ticker, "client_order_id": str(uuid.uuid4()), "side": "bid",
            "count": "1.00", "price": f"{price:.4f}", "time_in_force": "immediate_or_cancel",
            "self_trade_prevention_type": "taker_at_cross", "exchange_index": xi})
    log(f"take 1 {ticker.split('-')[-1]} @ {100*price:.0f}c ({tag}) http {d['_http']} {str(d)[:100]}")


def cancel(oid, ticker, xi):
    if oid and not str(oid).startswith("dry-"):
        req("DELETE", f"/portfolio/events/orders/{oid}", params={"market_ticker": ticker, "exchange_index": xi})


def main():
    ms = r._get(f"/events/{EVENT}", {}).get("markets", [])
    if len(ms) != 2: sys.exit(f"need exactly 2 markets, got {len(ms)}")
    T = [m["ticker"] for m in ms]; name = {m["ticker"]: m.get("yes_sub_title") for m in ms}
    xi = int(ms[0].get("exchange_index") or 0)
    bal = {y["exchange_index"]: y["balance"] for y in r._get("/portfolio/balance", {}).get("balance_breakdown", [])}
    log(("DRY RUN " if DRY else "LIVE ") + f"{EVENT}: {name[T[0]]} vs {name[T[1]]} | exchange {xi} | balance ${bal.get(xi)}")
    pos = {t: float(r.position(t)) for t in T}
    if any(pos.values()): log(f"starting positions {pos}")
    pair_done = all(pos[t] >= 1 for t in T)
    orders = {}                       # ticker -> (oid, price, placed_t, tag)
    held_since, added, adds = {}, set(), 0
    first_leg_t, stop, last_status, cost = None, False, 0, 0.0
    seen_fills = set()
    while True:
        now = time.time()
        try:
            st = {t: r._get(f"/markets/{t}", {})["market"] for t in T}
            if any(m["status"] not in ("active", "open") for m in st.values()):
                log(f"market status {[m['status'] for m in st.values()]} / result {[m.get('result') for m in st.values()]}: stopping"); break
            bk = {t: r.top_of_book(t) for t in T}
            for f in r._get("/portfolio/fills", {"ticker": T[0], "limit": 50}).get("fills", []) + \
                     r._get("/portfolio/fills", {"ticker": T[1], "limit": 50}).get("fills", []):
                if f["fill_id"] in seen_fills: continue
                seen_fills.add(f["fill_id"])
                if f["created_time"] < START_ISO: continue
                d = 1 if f["book_side"] == "bid" else -1; n = float(f["count_fp"]); px = float(f["yes_price_dollars"])
                pos[f["ticker"]] += d * n; cost += d * n * px + float(f.get("fee_cost") or 0)
                log(f"FILL {'BOUGHT' if d > 0 else 'SOLD'} {n:g} {name[f['ticker']]} @ {100*px:.0f}c | pos {pos} | spent {100*cost:.0f}c")
                o = orders.get(f["ticker"])
                if o and d > 0: orders.pop(f["ticker"], None)
            mid = {t: (bk[t]["yes_bid"] + bk[t]["yes_ask"]) / 2 if bk[t]["yes_bid"] and bk[t]["yes_ask"] else None for t in T}
            value = sum(pos[t] * (bk[t]["yes_bid"] or 0) for t in T)
            pl_c = 100 * (value - cost)
            if pl_c <= -STOP_LOSS_C and not stop:
                stop = True; log(f"STOP: down {pl_c:.0f}c marked at the bids: no more adds")
            # ---- 1. pair
            if not pair_done:
                need = [t for t in T if pos[t] < 1]
                if len(need) < 2 and first_leg_t is None: first_leg_t = now
                if not need: pair_done = True; log(f"PAIR complete, spent {100*cost:.0f}c")
                elif first_leg_t and now - first_leg_t > PAIR_TAKE_S and len(need) == 1:
                    t = need[0]; other = [u for u in T if u != t][0]
                    paid = cost
                    if bk[t]["yes_ask"] and paid + bk[t]["yes_ask"] <= PAIR_TAKE_MAX + 0.02:
                        o = orders.pop(t, None)
                        if o: cancel(o[0], t, xi)
                        take(t, bk[t]["yes_ask"], xi, "complete pair"); first_leg_t = now + 10**9
                else:
                    bids = {t: bk[t]["yes_bid"] for t in T}
                    if all(bids.values()) and (sum(bids[t] for t in need) + (cost if len(need) == 1 else 0)) <= PAIR_MAX:
                        for t in need:
                            o = orders.get(t)
                            if o and abs(o[1] - bids[t]) < 1e-6: continue
                            if o: cancel(o[0], t, xi)
                            oid = bid(t, bids[t], xi, "pair leg")
                            if oid: orders[t] = (oid, bids[t], now, "pair")
            # ---- 2. adds to the confirmed leader
            elif not stop and adds < MAX_ADDS:
                for t in T:
                    m_ = mid[t]
                    if m_ is None: continue
                    for L in LEVELS:
                        if (t, L) in added: continue
                        if m_ >= L: held_since.setdefault((t, L), now)
                        else: held_since.pop((t, L), None)
                    ready = [L for L in LEVELS if (t, L) not in added and (t, L) in held_since and now - held_since[(t, L)] >= HOLD_S]
                    o = orders.get(t)
                    if o and now - o[2] > ORDER_TTL_S:
                        cancel(o[0], t, xi); orders.pop(t, None); o = None
                    if ready and not o and ADD_MIN_PX <= m_ < ADD_MAX_PX and bk[t]["yes_bid"]:
                        L = max(ready)
                        oid = bid(t, bk[t]["yes_bid"], xi, f"add: {name[t]} held >= {100*L:.0f}c for {HOLD_S//60} min")
                        if oid:
                            orders[t] = (oid, bk[t]["yes_bid"], now, f"add{L}")
                            for LL in ready: added.add((t, LL))
                            adds += 1
            if now - last_status >= 60:
                last_status = now
                log("STATUS " + " | ".join(f"{name[t]} {100*bk[t]['yes_bid']:.0f}/{100*bk[t]['yes_ask']:.0f} pos {pos[t]:g}" for t in T if bk[t]['yes_bid'] and bk[t]['yes_ask'])
                    + f" | spent {100*cost:.0f}c | marked P&L {pl_c:+.0f}c | adds {adds}/{MAX_ADDS}" + (" | STOPPED adding" if stop else ""))
        except Exception as e:
            log(f"error {str(e)[:120]}")
        time.sleep(2)
    for t, o in orders.items(): cancel(o[0], t, xi)
    log(f"done | positions {pos} | spent {100*cost:.0f}c")


START_ISO = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime())
if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log("stopped by user (resting orders are cancelled on the next start; positions are held to settlement)")
