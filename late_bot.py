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
RN1 = "--rn1" in sys.argv                        # RN1 mode: open a taker pair <= PAIR_MAX, load the score leader as it climbs, lock late
PAIR_MAX, LOAD_LO, LOAD_HI = _arg("--pair-max", 1.01), _arg("--load-lo", 0.40), _arg("--load-hi", 0.80)
MAX_EXTRA, MAX_LOADS = _arg("--max-extra", 1), int(_arg("--max-loads", 3))
r = KalshiREST()

def log(s): print(f"[late] {time.strftime('%H:%M:%S', time.gmtime())} {s}", flush=True)
def fee(p): return math.ceil(100 * 0.07 * p * (1 - p) - 1e-9) / 100

def balances():
    return {y["exchange_index"]: float(y["balance"]) for y in r._get("/portfolio/balance", {})["balance_breakdown"]}

def fund(xi, need):
    """Cash is held per exchange: move what this order needs from the exchange with the most cash."""
    bal = balances()
    if bal.get(xi, 0) >= need: return
    src = max((k for k in bal if k != xi), key=lambda k: bal[k])
    amt = round(min(bal[src], need - bal.get(xi, 0) + 0.05), 2)
    if amt <= 0: return
    P = API_PREFIX + "/portfolio/intra_exchange_instance_transfer"
    x = requests.post(REST_BASE + P, json={"client_transfer_id": str(uuid.uuid4()), "source": "event_contract", "destination": "event_contract",
                      "amount": int(round(amt * 10000)), "source_exchange_shard": src, "destination_exchange_shard": xi},
                      headers=signed_headers(r.key_id, r.key, "POST", P), timeout=10)
    log(f"transfer ${amt:.2f} exchange {src} -> {xi}: http {x.status_code} {x.text[:80] if x.status_code >= 300 else ''}")

def order(t, side, n, px, xi, tif="immediate_or_cancel", post=False):
    if side == "bid":
        try: fund(xi, n * px + 0.03)
        except Exception as ex: log(f"fund error {str(ex)[:80]}")
    P = f"{API_PREFIX}/portfolio/events/orders"
    body = {"ticker": t, "client_order_id": str(uuid.uuid4()), "side": side, "count": f"{n:.2f}", "price": f"{px:.4f}",
            "time_in_force": tif, "self_trade_prevention_type": "taker_at_cross", "exchange_index": xi}
    if post: body["post_only"] = True
    x = requests.post(REST_BASE + P, json=body, headers=signed_headers(r.key_id, r.key, "POST", P), timeout=10)
    try: d = x.json()
    except Exception: d = {}
    d["_http"] = x.status_code
    if x.status_code >= 300: log(f"order rejected http {x.status_code}: {x.text[:160]}")
    return d

def cancel(oid, ticker=None):
    P = f"{API_PREFIX}/portfolio/events/orders/{oid}"
    x = requests.delete(REST_BASE + P, params={"market_ticker": ticker, "exchange_index": xi} if ticker else None,
                        headers=signed_headers(r.key_id, r.key, "DELETE", P), timeout=10)
    if x.status_code >= 300: log(f"cancel failed http {x.status_code} {x.text[:100]}")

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
    if "american" in t or t.startswith("football"): return 8      # Kalshi calls American football "football_game"; soccer is "soccer_*"
    if t.startswith("baseball"): return 2
    return 1

def score_lead(ms_id, typ):
    """(diff, status, leader side 'away'/'home'/None): diff = |away - home|, 0 when unknown."""
    d = r._get(f"/live_data/milestone/{ms_id}", {}).get("live_data", {}).get("details", {})
    a, h = d.get("away_points"), d.get("home_points")
    if a is None: a, h = d.get("away_overall_score"), d.get("home_overall_score")
    if a is None: a, h = d.get("away_score"), d.get("home_score")
    try: return abs(float(a) - float(h)), str(d.get("status") or "").lower(), ("away" if float(a) > float(h) else "home" if float(h) > float(a) else None)
    except Exception: return 0, str(d.get("status") or "").lower(), None

ms = r._get("/markets", {"event_ticker": EVENT})["markets"]
T = [m["ticker"] for m in ms]; name = {m["ticker"]: m.get("yes_sub_title") for m in ms}
xi = ms[0].get("exchange_index", 0)
if len(T) != 2: log("not a two-outcome event, exiting"); sys.exit(0)
mil = r._get("/milestones", {"related_event_ticker": EVENT, "limit": 5}).get("milestones", [])
if not mil: log("no live score feed, exiting"); sys.exit(0)
ms_id, typ = mil[0]["id"], mil[0].get("type")
# map the feed's away/home to our two markets by team-name words ("Away at Home" title, else competitor1_is_home)
side_t = {}
_ttl = mil[0].get("title") or ""
def _pick(nm):
    nm = nm.lower().replace(".", "")
    return max(T, key=lambda t: sum(w in (name[t] or "").lower().replace(".", "") for w in nm.split()))
if " at " in _ttl:
    _a, _h = _ttl.split(" at ", 1); side_t = {"away": _pick(_a), "home": _pick(_h)}
elif " vs" in _ttl.lower():
    _p = [x.strip() for x in _ttl.replace(" vs. ", " vs ").split(" vs ")]
    try:
        _d = r._get(f"/live_data/milestone/{ms_id}", {}).get("live_data", {}).get("details", {})
        if len(_p) == 2:
            t1, t2 = _pick(_p[0]), _pick(_p[1])
            side_t = {"home": t1, "away": t2} if _d.get("competitor1_is_home") else {"away": t1, "home": t2}
    except Exception: pass
if len(set(side_t.values())) != 2: side_t = {}
_LF = f"data/late_loads_{EVENT}.txt"
loads = int(open(_LF).read() or 0) if os.path.exists(_LF) else 0; open_t = 0.0   # load count survives restarts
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
        diff, st, lside = score_lead(ms_id, typ)
        fav = max(T, key=lambda t: bid[t]); oth = [t for t in T if t != fav][0]
        live = st in ("inprogress", "live", "in_progress")
        lead_t = side_t.get(lside) if (lside and diff >= NEED) else None

        if RN1 and max(pos.values()) == 0:
            # ---- RN1 OPEN: both sides as a taker when the asks sum to <= PAIR_MAX
            if (live and all(0.10 <= ask[t] <= 0.90 for t in T) and sum(ask.values()) <= PAIR_MAX + 1e-9
                    and len(open_events() - {EVENT}) < MAX_OPEN):
                log(f"PAIR OPEN: {name[T[0]]} {100*ask[T[0]]:.0f}c + {name[T[1]]} {100*ask[T[1]]:.0f}c = {100*sum(ask.values()):.0f}c, taking 1 each")
                open_t = time.time()
                f_t, u_t = sorted(T, key=lambda u: -ask[u])          # favourite first; no underdog unless the favourite filled
                f_px = round(min(ask[f_t] + 0.02, PAIR_MAX - ask[u_t]), 2)   # room above the ask so the order fills when the book ticks
                d = order(f_t, "bid", SIZE, f_px, xi); got = float(d.get("fill_count") or 0)
                log(f"  {name[f_t]} limit {100*f_px:.0f}c http {d['_http']} filled {got:g}")
                if got > 0:
                    paid = r.position(f_t) and cost_of([f_t]) / max(r.position(f_t), 1e-9)
                    u_px = round(min(ask[u_t] + 0.02, PAIR_MAX + 0.01 - paid), 2)
                    d = order(u_t, "bid", got, u_px, xi)
                    log(f"  {name[u_t]} limit {100*u_px:.0f}c http {d['_http']} filled {d.get('fill_count')}")
                time.sleep(2)
        elif RN1 and min(pos.values()) == 0 and max(pos.values()) > 0 and time.time() - open_t < 90:
            # ---- RN1 finish a half-filled open pair at up to PAIR_MAX
            got = max(T, key=lambda t: pos[t]); miss = [t for t in T if t != got][0]
            c = cost_of(T)
            if ask[miss] and c / pos[got] + ask[miss] + fee(ask[miss]) <= PAIR_MAX + 0.02:
                d = order(miss, "bid", pos[got], round(min(ask[miss] + 0.01, PAIR_MAX + 0.02 - c / pos[got]), 2), xi); log(f"PAIR FINISH: {name[miss]} at {100*ask[miss]:.0f}c http {d['_http']} filled {d.get('fill_count')}")
        if RN1 and min(pos.values()) > 0 and live and lead_t and loads < MAX_LOADS:
            # ---- RN1 LOAD: the score leader, as a taker, while its price is LOAD_LO..LOAD_HI, keeping it at most MAX_EXTRA ahead
            o_t = [t for t in T if t != lead_t][0]
            if pos[lead_t] - pos[o_t] < MAX_EXTRA - 1e-9 and LOAD_LO <= ask[lead_t] <= LOAD_HI:
                k = min(SIZE, MAX_EXTRA - (pos[lead_t] - pos[o_t]))
                log(f"LOAD: {name[lead_t]} leads by {diff:g}, buying {k:g} at the ask {100*ask[lead_t]:.0f}c")
                d = order(lead_t, "bid", k, ask[lead_t], xi); log(f"  http {d['_http']} filled {d.get('fill_count')}")
                if float(d.get("fill_count") or 0) > 0: loads += 1; open(_LF, "w").write(str(loads))
                time.sleep(2); continue

        if RN1:
            pass
        elif max(pos.values()) == 0:
            # ---- ENTRY: clear lead on the scoreboard, price confirms, room under the 3-game cap
            if (st in ("inprogress", "live", "in_progress") and diff >= NEED and MIN_PX <= ask[fav] <= MAX_PX
                    and len(open_events() - {EVENT}) < MAX_OPEN):
                log(f"ENTRY: {name[fav]} leads by {diff:g}, buying {SIZE:g} at the ask {100*ask[fav]:.0f}c")
                d = order(fav, "bid", SIZE, ask[fav], xi)
                log(f"  http {d['_http']} filled {d.get('fill_count')}")
                time.sleep(2)
        if max(pos.values()) > 0 and not (RN1 and min(pos.values()) == 0 and time.time() - open_t < 90):
            hi = max(T, key=lambda t: pos[t]); lo = [t for t in T if t != hi][0]
            k = round(pos[hi] - pos[lo], 2)
            if k < 0.01:
                for o in resting(lo) + resting(hi): cancel(o["order_id"], o["ticker"]); log("even again: cancelled a lock bid")
                if time.time() - last_status > 120:
                    c = cost_of(T); log(f"{'LOCKED' if pos[hi] >= c else 'EVEN (pair)'}: {pos[hi]:g} each, cost ${c:.2f} -> every outcome {pos[hi]-c:+.3f}"); last_status = time.time()
            else:
                c = cost_of(T)
                q = math.floor(100 * (pos[hi] - c - WIN_MIN) / k + 1e-9) / 100        # most we can pay per contract and still win
                rest = resting(lo)
                if q >= 0.01 and ask[lo] and ask[lo] + fee(ask[lo]) <= q:
                    for o in rest: cancel(o["order_id"], o["ticker"])
                    log(f"LOCK (taker): {name[lo]} ask {100*ask[lo]:.0f}c <= {100*q:.0f}c, buying {k:g}")
                    d = order(lo, "bid", k, ask[lo], xi); log(f"  http {d['_http']} filled {d.get('fill_count')}")
                elif q >= 0.01:
                    px = min(q, round(ask[lo] - 0.01, 2)) if ask[lo] else q
                    cur = [o for o in rest if abs(float(o.get("yes_price_dollars") or 0) - px) < 0.005]
                    if not cur:
                        for o in rest: cancel(o["order_id"], o["ticker"])
                        d = order(lo, "bid", k, px, xi, tif="good_till_canceled", post=True)
                        log(f"LOCK BID: {k:g} {name[lo]} @ {100*px:.0f}c (fills -> every outcome {pos[hi]-c-k*px:+.3f}) http {d['_http']}")
                if time.time() - last_status > 120:
                    log(f"STATUS {name[hi]} {pos[hi]:g} @bid {100*bid[hi]:.0f}c | {name[lo]} {pos[lo]:g} ask {100*ask[lo]:.0f}c | "
                        f"cost ${c:.2f} | {name[hi]} wins {pos[hi]-c:+.2f}, {name[lo]} wins {pos[lo]-c:+.2f} | lead {diff:g} {st}")
                    last_status = time.time()
    except Exception as ex:
        log(f"error {str(ex)[:120]}")
    time.sleep(4)
