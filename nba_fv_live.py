"""LIVE NBA pair base + fair-value resting quotes (the v2 backtest, nba_fv_v2.py, run on one game).

1. BASE: rest maker bids for 1 YES on each team, the two summing to at most $1.00, until both fill.
   At the start of the 2nd half a missing leg is bought at the ask if the pair then costs <= $1.03.
2. From the 2nd half on, every second:
     model  = Phi((lead + m0*f) / (13*sqrt(f)))   f = minutes left / 48, m0 = pre-game implied margin
     fair_k = 0.5 * model_k + 0.5 * market mid_k
   Rest (post-only, no fees):  SELL 1 at fair + M  while holding that team
                               BUY  1 at fair - M  while holding < 1 + MAX_ADD of it
3. Pull every quote for PULL_S after a score change, and while a mid moved JUMP+ in the last 10 s.
   One fill per side per team per COOL_S. Everything left is held to settlement.
4. LADDER (load the winner as it gets closer to certain), 4th quarter only, once per step, 1 contract each,
   bought at the ask (taker) up to a price cap:  <=8 min left & up 8+ (<=93c) | <=6 & up 10+ (<=95c)
   | <=4 & up 10+ (<=96c) | <=2 & up 8+ (<=97c).  Backtest (362 games): +7.7c/game, worst game -96c.
   Ladder contracts don't count toward MAX_ADD. Fair-value BUY adds default to 0 so cash goes to the ladder.
Run: python3 nba_fv_live.py EVENT [--dry-run] [--m 0.12] [--max-add 2]
"""
import collections, json, math, os, sys, time, uuid
import requests
from kalshi_client import KalshiREST, REST_BASE, API_PREFIX, signed_headers

EVENT = sys.argv[1]
DRY = "--dry-run" in sys.argv
def _arg(k, d): return float(sys.argv[sys.argv.index(k) + 1]) if k in sys.argv else d
M = _arg("--m", 0.12); W = 0.5; SIGMA = 13.0; MAX_ADD = int(_arg("--max-add", 0))
LADDER = [(8, 8, 0.93), (6, 10, 0.95), (4, 10, 0.96), (2, 8, 0.97)]   # (max minutes left, min lead, max price)
QUOTES = "--quotes" in sys.argv   # fair-value resting quotes are OFF by default: they go stale if the bot dies
START_MIN = 24.0; PULL_S = 20; JUMP = 0.08; COOL_S = 10; PAIR_MAX = 1.00; PAIR_TAKE_MAX = 1.03
STATE = f"data/nba_fv_live_{EVENT}.json"
r = KalshiREST()
Phi = lambda x: 0.5 * (1 + math.erf(x / math.sqrt(2)))


def log(m): print(f"[fv] {time.strftime('%H:%M:%S', time.gmtime())} {m}", flush=True)


def req(method, path, body=None, params=None):
    p = API_PREFIX + path
    try:
        x = requests.request(method, REST_BASE + p, json=body, params=params,
                             headers=signed_headers(r.key_id, r.key, method, p), timeout=10)
        d = x.json() if x.content else {}
        d["_http"] = x.status_code
    except Exception as e:
        d = {"_http": 0, "err": str(e)[:80]}
    return d


def place(t, side, px, xi, tag, ioc=False):
    if DRY:
        log(f"DRY {side} 1 {t.split('-')[-1]} @ {100*px:.0f}c ({tag})"); return "dry-" + uuid.uuid4().hex[:6]
    body = {"ticker": t, "client_order_id": str(uuid.uuid4()), "side": side, "count": "1.00", "price": f"{px:.4f}",
            "time_in_force": "immediate_or_cancel" if ioc else "good_till_canceled",
            "self_trade_prevention_type": "taker_at_cross", "exchange_index": xi}
    if not ioc: body.update(post_only=True, cancel_order_on_pause=True)
    if side == "ask" and ioc: body["reduce_only"] = True   # Kalshi allows reduce_only on IoC only
    d = req("POST", "/portfolio/events/orders", body)
    oid = d.get("order_id") or (d.get("order") or {}).get("order_id")
    log(f"{'BUY' if side == 'bid' else 'SELL'} 1 {t.split('-')[-1]} @ {100*px:.0f}c ({tag}) http {d['_http']}"
        + ("" if oid else f" {str(d)[:140]}"))
    return oid


def cancel(oid, t, xi):
    if oid and not str(oid).startswith("dry-"):
        req("DELETE", f"/portfolio/events/orders/{oid}", params={"market_ticker": t, "exchange_index": xi})


def phi_inv(p):
    lo, hi = -6.0, 6.0
    for _ in range(60):
        mid = (lo + hi) / 2
        lo, hi = (mid, hi) if Phi(mid) < p else (lo, mid)
    return (lo + hi) / 2


def minutes_left(d):
    per = int(d.get("period") or 0); clock = d.get("period_remaining_time") or "12:00"
    try: mm, ss = clock.split(":"); c = int(mm) + float(ss) / 60
    except Exception: c = 0.0
    if per == 0: return 48.0
    return (4 - per) * 12 + c if per <= 4 else c


def model_home(lead, mleft, m0):
    f = max(mleft, 0.05) / 48
    return Phi((lead + m0 * f) / (SIGMA * math.sqrt(f)))


def find_milestone():
    from datetime import datetime, timedelta, timezone
    day = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%dT00:00:00Z"); cur = None
    for _ in range(20):
        p = {"minimum_start_date": day, "limit": 500, "category": "Sports"}
        if cur: p["cursor"] = cur
        d = r._get("/milestones", p)
        for m in d.get("milestones", []):
            if EVENT in (m.get("related_event_tickers") or []): return m
        cur = d.get("cursor")
        if not cur: return None


def main():
    ms = r._get(f"/events/{EVENT}", {}).get("markets", [])
    assert len(ms) == 2, f"{len(ms)} markets"
    code = EVENT.split("-")[1]
    T = [m["ticker"] for m in ms]
    home = [t for t in T if code.endswith(t.split("-")[-1])][0]; away = [t for t in T if t != home][0]
    xi = int(ms[0].get("exchange_index") or 0)
    mil = find_milestone(); assert mil, "no live-score milestone for this game"
    st = json.load(open(STATE)) if os.path.exists(STATE) else {}
    log(("DRY RUN " if DRY else "LIVE ") + f"{EVENT} away {away.split('-')[-1]} home {home.split('-')[-1]} | xi {xi} | M {M} | max add {MAX_ADD}")
    orders = {}                               # (ticker, side) -> (oid, price)
    hist = {t: collections.deque() for t in T}
    hold = {t: r.position(t) for t in T}; last_pos_t = time.time()
    last_fill = {}; last_score = None; pull_until = 0; legpaid = st.get("legpaid", {})
    try:
        while True:
            now = time.time()
            d = r._get(f"/live_data/milestone/{mil['id']}", {}).get("live_data", {}).get("details", {})
            status = (d.get("status") or "").lower()
            a, h = d.get("away_points"), d.get("home_points")
            mleft = minutes_left(d)
            book = {t: r.top_of_book(t) for t in T}
            mid = {}
            for t in T:
                b = book[t]
                if b["yes_bid"] and b["yes_ask"]: mid[t] = (b["yes_bid"] + b["yes_ask"]) / 2
            if len(mid) < 2:
                if status in ("closed", "final", "complete"): log("game over"); break
                time.sleep(2); continue
            for t in T:
                hist[t].append((now, mid[t]))
                while hist[t][0][0] < now - 10: hist[t].popleft()
            # positions (and fills) every 3 s
            if now - last_pos_t >= 3:
                for t in T:
                    p = r.position(t)
                    if p != hold[t]:
                        side = "b" if p > hold[t] else "s"
                        last_fill[(t, side)] = now
                        log(f"FILL {t.split('-')[-1]} {hold[t]:g} -> {p:g} | score {a}-{h} | {mleft:.1f} min left")
                        for k in list(orders):                         # re-price every order after any fill
                            cancel(orders.pop(k)[0], k[0], xi)
                        hold[t] = p
                last_pos_t = now
            # pre-game implied margin m0 (saved so a restart keeps it)
            if "m0" not in st:
                ph = min(max(mid[home], 0.03), 0.97)
                if a is None or mleft >= 47.5:
                    st["m0"] = SIGMA * phi_inv(ph)
                else:                         # started already: the m0 that makes the model match the market now
                    lo, hi = -40.0, 40.0
                    for _ in range(50):
                        m0 = (lo + hi) / 2
                        lo, hi = (m0, hi) if model_home((h or 0) - (a or 0), mleft, m0) < ph else (lo, m0)
                    st["m0"] = (lo + hi) / 2
                json.dump(st, open(STATE, "w")); log(f"m0 (implied home margin) {st['m0']:+.1f}")
            sc = (a, h)
            if sc != last_score:
                if last_score is not None and a is not None:
                    pull_until = now + PULL_S
                    for k in list(orders): cancel(orders.pop(k)[0], k[0], xi)
                last_score = sc
            if status in ("closed", "final", "complete") or (mleft <= 0.01 and int(d.get("period") or 0) >= 4 and a != h):
                log(f"final {a}-{h}"); break
            second_half = a is not None and mleft <= START_MIN
            want = {}
            # 1. BASE PAIR
            if any(hold[t] < 1 for t in T) and not second_half:
                for t in T:
                    if hold[t] >= 1: continue
                    o = [x for x in T if x != t][0]
                    other = legpaid.get(o) if hold[o] >= 1 else book[o]["yes_bid"]
                    px = min(book[t]["yes_bid"], round(PAIR_MAX - (other or 0), 2))
                    if px >= 0.02: want[(t, "bid")] = (px, "pair leg")
            elif any(hold[t] < 1 for t in T) and second_half and not st.get("base_take_tried"):
                st["base_take_tried"] = True; json.dump(st, open(STATE, "w"))
                have = [t for t in T if hold[t] >= 1]
                if len(have) == 1:
                    t = [x for x in T if x not in have][0]; ask = book[t]["yes_ask"]
                    fee = math.ceil(100 * 0.07 * ask * (1 - ask) - 1e-9) / 100
                    if legpaid.get(have[0], 1) + ask + fee <= PAIR_TAKE_MAX:
                        place(t, "bid", ask, xi, "finish base pair at ask", ioc=True)
            # 4. LADDER: load the leader in the 4th quarter as the win gets closer to certain
            if a is not None and int(d.get("period") or 0) == 4:
                done = st.setdefault("ladder_done", [])
                for j, (TM, LD, MX) in enumerate(LADDER):
                    lead = h - a
                    if j in done or mleft > TM or abs(lead) < LD: continue
                    k = home if lead > 0 else away; ask = book[k]["yes_ask"]
                    if not ask or ask > MX: continue
                    before = r.position(k)
                    place(k, "bid", ask, xi, f"LADDER step {j+1}: {mleft:.1f} min left, up {abs(lead)}", ioc=True)
                    time.sleep(1.5); after = r.position(k)
                    if after > before or DRY:
                        done.append(j); json.dump(st, open(STATE, "w"))
                        st.setdefault("ladder_base", {})[k] = st.get("ladder_base", {}).get(k, 0) + 1
                        log(f"LADDER filled step {j+1} on {k.split('-')[-1]} @ {100*ask:.0f}c | hold {after:g}")
                    hold[k] = after; last_fill[(k, "b")] = now
                    break
            extra = st.get("ladder_base", {})
            # 2. FAIR-VALUE QUOTES (2nd half)
            jumped = any(abs(hist[t][-1][1] - hist[t][0][1]) >= JUMP for t in T)
            if QUOTES and second_half and now >= pull_until and not jumped:
                fh = model_home(h - a, mleft, st["m0"])
                for t in T:
                    fv = W * (fh if t == home else 1 - fh) + (1 - W) * mid[t]
                    ask = math.ceil((fv + M) * 100 - 1e-9) / 100; bid = math.floor((fv - M) * 100 + 1e-9) / 100
                    if hold[t] - extra.get(t, 0) >= 1 and ask <= 0.99 and now - last_fill.get((t, "s"), 0) > COOL_S:
                        want[(t, "ask")] = (max(ask, book[t]["yes_bid"] + 0.01), f"sell, fair {100*fv:.0f}")
                    if hold[t] - extra.get(t, 0) < 1 + MAX_ADD and bid >= 0.02 and now - last_fill.get((t, "b"), 0) > COOL_S:
                        want[(t, "bid")] = (min(bid, book[t]["yes_ask"] - 0.01), f"buy, fair {100*fv:.0f}")
            # reconcile resting orders with what we want (re-price on a 2c+ change)
            for k in list(orders):
                if k not in want or abs(orders[k][1] - want[k][0]) >= 0.02:
                    cancel(orders.pop(k)[0], k[0], xi)
            for k, (px, tag) in want.items():
                if k not in orders and 0.01 <= px <= 0.99:
                    oid = place(k[0], k[1], round(px, 2), xi, tag)
                    if oid:
                        orders[k] = (oid, round(px, 2))
                        if tag == "pair leg": legpaid[k[0]] = round(px, 2); st["legpaid"] = legpaid; json.dump(st, open(STATE, "w"))
            if int(now) % 30 == 0:
                fhs = f"{100*model_home(h - a, mleft, st['m0']):.0f}" if a is not None else "-"
                log(f"STATUS {a}-{h} Q{d.get('period')} {d.get('period_remaining_time')} | model home {fhs} | mids "
                    + " ".join(f"{t.split('-')[-1]} {100*mid[t]:.0f}" for t in T) + f" | hold {hold} | orders {len(orders)}"
                    + (" | PULLED" if now < pull_until or jumped else ""))
            time.sleep(1)
    except KeyboardInterrupt:
        log("stopping")
    finally:
        for k in list(orders): cancel(orders.pop(k)[0], k[0], xi)
        log(f"orders cancelled | hold {hold}")


if __name__ == "__main__":
    main()
