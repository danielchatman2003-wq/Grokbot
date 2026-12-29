"""Late-leader bot (Belisarius2-style), any sport with a live score on Kalshi.

1. Wait for a clear score lead (basketball 6+ pts, American football 8+, baseball 2+ runs,
   hockey/soccer/other 1+, tennis 1+ set) while the leader's ask is 70-90c.
2. Buy 1 of the leader as a taker. No pair at the start, never the other side at mid-price.
3. Keep a maker bid on the other side at the price that locks a win (1 - cost - 1c). If it fills,
   both outcomes pay and the game is done. If the lead flips, hold - never chase.
usage: python3 late_bot.py EVENT [--min-px 0.70] [--max-px 0.90] [--size 1] [--max-open 3]
"""
import math, os, sys, time, uuid
import requests
from kalshi_client import KalshiREST, REST_BASE, API_PREFIX, signed_headers

EVENT = sys.argv[1]
def _arg(k, d):
    return float(sys.argv[sys.argv.index(k) + 1]) if k in sys.argv else d
MIN_PX, MAX_PX = _arg("--min-px", 0.70), _arg("--max-px", 0.90)
SIZE, MAX_OPEN, WIN_MIN = _arg("--size", 1), int(_arg("--max-open", 3)), _arg("--win-min", 0.01)
r = KalshiREST()

def log(s): print(f"[late] {time.strftime('%H:%M:%S', time.gmtime())} {s}", flush=True)
def fee(p): return math.ceil(100 * 0.07 * p * (1 - p) - 1e-9) / 100

def order(t, side, n, px, xi, tif="immediate_or_cancel", post=False):
    P = f"{API_PREFIX}/portfolio/events/orders"
    body = {"ticker": t, "client_order_id": str(uuid.uuid4()), "side": side, "count": f"{n:.2f}", "price": f"{px:.4f}",
            "time_in_force": tif, "self_trade_prevention_type": "taker_at_cross", "exchange_index": xi}
    if post: body["post_only"] = True
    x = requests.post(REST_BASE + P, json=body, headers=signed_headers(r.key_id, r.key, "POST", P), timeout=10)
    try: d = x.json()
    except Exception: d = {}
    d["_http"] = x.status_code
    return d

def cancel(oid):
    P = f"{API_PREFIX}/portfolio/events/orders/{oid}"
    requests.delete(REST_BASE + P, headers=signed_headers(r.key_id, r.key, "DELETE", P), timeout=10)

def resting(t):
    return [o for o in r._get("/portfolio/orders", {"status": "resting"}).get("orders", []) if o["ticker"] == t]

def cost_of(ts):
    fs = [f for t in ts for f in r._get("/portfolio/fills", {"ticker": t, "limit": 200}).get("fills", [])]
    return sum((1 if f.get("action", "buy") == "buy" else -1) * float(f["yes_price_dollars"]) * float(f["count_fp"])
               + float(f.get("fee_cost") or 0) for f in fs)

def open_events():
    ps = r._get("/portfolio/positions", {"count_filter": "position"}).get("market_positions", [])
    return {p["ticker"].rsplit("-", 1)[0] for p in ps if float(p.get("position_fp") or 0) != 0}

def need_lead(typ):
    t = (typ or "").lower()
    if t.startswith("basketball"): return 6
    if "american" in t or t.startswith("football_nfl") or t.startswith("football_ncaa") or t == "football": return 8
    if t.startswith("baseball"): return 2
    return 1

def score_lead(ms_id, typ):
    """(diff, status): diff = |away - home| in points/goals (sets for tennis), 0 when unknown."""
    d = r._get(f"/live_data/milestone/{ms_id}", {}).get("live_data", {}).get("details", {})
    a, h = d.get("away_points"), d.get("home_points")
    if a is None: a, h = d.get("away_overall_score"), d.get("home_overall_score")
    if a is None: a, h = d.get("away_score"), d.get("home_score")
    try: return abs(float(a) - float(h)), str(d.get("status") or "").lower()
    except Exception: return 0, str(d.get("status") or "").lower()

ms = r._get("/markets", {"event_ticker": EVENT})["markets"]
T = [m["ticker"] for m in ms]; name = {m["ticker"]: m.get("yes_sub_title") for m in ms}
xi = ms[0].get("exchange_index", 0)
if len(T) != 2: log("not a two-outcome event, exiting"); sys.exit(0)
mil = r._get("/milestones", {"related_event_ticker": EVENT, "limit": 5}).get("milestones", [])
if not mil: log("no live score feed, exiting"); sys.exit(0)
ms_id, typ = mil[0]["id"], mil[0].get("type")
NEED = need_lead(typ)
log(f"watching {name[T[0]]} vs {name[T[1]]} ({typ}): enter on a {NEED}+ lead with the leader at {100*MIN_PX:.0f}-{100*MAX_PX:.0f}c")

last_status = 0
while True:
    try:
        mk = {t: r._get(f"/markets/{t}", {})["market"] for t in T}
        if any(m["status"] not in ("active", "open") for m in mk.values()):
            log(f"market {list(mk.values())[0]['status']}: done"); break
        bid = {t: float(mk[t].get("yes_bid_dollars") or 0) for t in T}
        ask = {t: float(mk[t].get("yes_ask_dollars") or 0) for t in T}
        pos = {t: r.position(t) for t in T}
        diff, st = score_lead(ms_id, typ)
        fav = max(T, key=lambda t: bid[t]); oth = [t for t in T if t != fav][0]

        if max(pos.values()) == 0:
            # ---- ENTRY: clear lead on the scoreboard, price confirms, room under the 3-game cap
            if (st in ("inprogress", "live", "in_progress") and diff >= NEED and MIN_PX <= ask[fav] <= MAX_PX
                    and len(open_events() - {EVENT}) < MAX_OPEN):
                log(f"ENTRY: {name[fav]} leads by {diff:g}, buying {SIZE:g} at the ask {100*ask[fav]:.0f}c")
                d = order(fav, "bid", SIZE, ask[fav], xi)
                log(f"  http {d['_http']} filled {d.get('fill_count')}")
                time.sleep(2)
        else:
            hi = max(T, key=lambda t: pos[t]); lo = [t for t in T if t != hi][0]
            k = round(pos[hi] - pos[lo], 2)
            if k < 0.01:
                if time.time() - last_status > 120:
                    c = cost_of(T); log(f"LOCKED: {pos[hi]:g} each, cost ${c:.2f} -> every outcome {pos[hi]-c:+.3f}"); last_status = time.time()
            else:
                c = cost_of(T)
                q = math.floor(100 * (pos[hi] - c - WIN_MIN) / k + 1e-9) / 100        # most we can pay per contract and still win
                rest = resting(lo)
                if q >= 0.01 and ask[lo] and ask[lo] + fee(ask[lo]) <= q:
                    for o in rest: cancel(o["order_id"])
                    log(f"LOCK (taker): {name[lo]} ask {100*ask[lo]:.0f}c <= {100*q:.0f}c, buying {k:g}")
                    d = order(lo, "bid", k, ask[lo], xi); log(f"  http {d['_http']} filled {d.get('fill_count')}")
                elif q >= 0.01:
                    px = min(q, round(ask[lo] - 0.01, 2)) if ask[lo] else q
                    cur = [o for o in rest if abs(float(o.get("yes_price_dollars") or 0) - px) < 0.005]
                    if not cur:
                        for o in rest: cancel(o["order_id"])
                        d = order(lo, "bid", k, px, xi, tif="good_till_canceled", post=True)
                        log(f"LOCK BID: {k:g} {name[lo]} @ {100*px:.0f}c (fills -> every outcome {pos[hi]-c-k*px:+.3f}) http {d['_http']}")
                if time.time() - last_status > 120:
                    log(f"STATUS {name[hi]} {pos[hi]:g} @bid {100*bid[hi]:.0f}c | {name[lo]} {pos[lo]:g} ask {100*ask[lo]:.0f}c | "
                        f"cost ${c:.2f} | {name[hi]} wins {pos[hi]-c:+.2f}, {name[lo]} wins {pos[lo]-c:+.2f} | lead {diff:g} {st}")
                    last_status = time.time()
    except Exception as ex:
        log(f"error {str(ex)[:120]}")
    time.sleep(4)
