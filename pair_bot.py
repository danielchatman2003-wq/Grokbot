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
  5. LIVE SCORE (Kalshi live_data, tennis): when the match has live scoring, adds follow the SCORE instead of
     the price hold: add 1 to a player who is up a set, or level on sets and up a break (2+ games) in the
     current set, while their price is 50-90c. One add per player per set state. No adds at deuce /
     advantage, and none to a player who is behind on the scoreboard. Falls back to rule 2 without scoring.
  6. LIVE SCORE (basketball): last 6 minutes only, add 1 each time the leader is up 8, 10, 12 (backtested on 363 NBA games);
     was: 15+ any time, 10+ in the second half
     (3rd/4th quarter), or by 6+ in the last period (4th quarter / last 10 min of the 2nd half / overtime),
     while its price is 50-80c. One add per team per stage; never to the trailing team.
Run:  python3 pair_bot.py EVENT_TICKER [--dry-run]
"""
from datetime import datetime
import math, sys, time, uuid
import requests
from kalshi_client import KalshiREST, REST_BASE, API_PREFIX, signed_headers

EVENT = sys.argv[1]
DRY = "--dry-run" in sys.argv
def _arg(k, d):
    return float(sys.argv[len(sys.argv) - 1 - sys.argv[::-1].index(k) + 1]) if k in sys.argv else d   # last one wins (per-event overrides)
PAIR_MAX = _arg("--pair-max", 1.00)          # pair bids must sum to at most this
PAIR_TAKE_MAX = _arg("--take-max", 1.02)     # finishing a half-filled pair at the ask: total incl. fee at most this
PAIR_TAKE_S = 180     # (no longer used for timing: the other leg is bought when the filled leg starts losing)
LOSE_MOVE = _arg("--lose-move", 0.03)       # pair half-filled: buy the other side once the filled side's bid drops this far below what we paid
BB_LAST_MIN = _arg("--bb-last-min", 6)     # basketball adds only in the last this-many minutes of the game
BB_LEADS = (8, 10, 12)                      # ...one add each time the lead reaches these
BB_ADD_MAX = _arg("--bb-add-max", 0.95)     # ...while the leader costs less than this
TAKER_START = "--taker-start" in sys.argv   # pair legs bought at the asks (prices sum <= PAIR_MAX, fees extra); adds stay maker
TAKER_FEE_ROOM = 0.0     # taker legs: asks must sum to <= PAIR_MAX (user rule: both sides at 101c)
LOCK_STEP = _arg("--lock-step", 0.02)     # each new (maker) lock must add at least this over the existing locked profit
MOMENTUM = "--momentum" in sys.argv     # load by the direction the game/market is going (replaces time/score rules)
MOM_S = int(_arg("--mom-s", 120))         # look-back window
MOM_C = _arg("--mom-c", 0.06)             # a side's price up this much in the window = the game is going its way
MOM_MIN_PX, MOM_MAX_PX = _arg("--mom-min", 0.55), _arg("--mom-max", 0.92)   # favourite only (user rule): no underdog bounces
MOM_COOL_S = int(_arg("--mom-cool", 90))  # at most one load per side per this many seconds
MOM_ORDER_S = 45                          # an unfilled load bid is pulled after this (no chasing)
MOM_MAX_IMB = _arg("--mom-max-imb", 3)    # never hold more than this many extra on one side (risk cap)
PROTECT = "--protect" in sys.argv          # keep more contracts on the current leader (buys the new leader after a comeback)
LEAD_MIN = _arg("--lead-min", 0.55)
BB_LEAD_PTS = _arg("--bb-lead-pts", 6)       # basketball: a team only counts as the leader once it is ahead by this many
WIN_MIN = _arg("--win-min", 0.01)            # smallest guaranteed win worth locking
LEAD_MAX_PX = _arg("--lead-max-px", 0.75)    # new math: only buy the +1 while the leader costs <= 75c
LEAD_MAX_BUYS = _arg("--lead-max-buys", 2)   # ...and at most 2 extra contracts per game
LEAD_CHANGE_ONLY = "--lead-change-only" in sys.argv   # locked game: only load the other side if it takes the lead
TIE_EVEN = "--tie-even" in sys.argv          # off: hold the +1 through ties (tie-up buys locked losses)          # a side counts as winning once it's priced at least this
PROT_C = _arg("--prot-c", 0.10)              # its price up this much within MOM_S seconds
PROT_MAX = _arg("--prot-max", 0.70)          # ...and costing at most this
MAX_POS = _arg("--max-pos", 99)          # no adds once a side holds this many (e.g. 10 -> stop at 10/10)
CASH_MIN = _arg("--cash-min", 0.10)        # sell both sides early when that banks at least this much
LOCK_MIN = _arg("--lock-min", 0.02)        # loaded: buy the other side when that locks at least this much profit on every outcome
RECOVER_MAX = int(_arg("--recover-max", 6))      # at most this many contracts bought on the other side to recover
RECOVER_LOSS = _arg("--recover-loss", 0.05)      # ...enough that if it wins we lose at most this (0 = break even)
RECOVER_MAX_PX = _arg("--recover-max-px", 0.85)  # ...only while it costs at most this
HEDGE_DROP = _arg("--hedge-drop", 0.08)     # loaded on one side: buy 1 of the other side when that side's price falls this far from its peak
HEDGE_MAX_PX = _arg("--hedge-max", 0.60)    # ...only while the other side costs at most this
NO_ADDS = "--no-adds" in sys.argv            # pure arb: pair only
STOP_LOSS = _arg("--stop-loss", 0.10 if "--take-first" in sys.argv else 0.05)      # arb mode, one-sided: exit when selling the filled legs would lose this much
STOP_TIMER_S = _arg("--stop-timer", 1200 if "--take-first" in sys.argv else 600)    # arb mode, one-sided this long: take the cheaper exit (finish at the asks, or sell the filled legs)
TAKE_FIRST = "--take-first" in sys.argv     # arb: buy the favourite at the ask (taker), then rest an underdog limit order
TAKE_FIRST_DIP = _arg("--max-dip", 0.02)   # ...only when the underdog limit needs to sit at most this far below its current bid
BREAKS_ONLY = "--breaks-only" in sys.argv   # live arb: bid only while the game clock is stopped (timeouts, quarter breaks, halftime)
FAV_FIRST = NO_ADDS and "--any-order" not in sys.argv   # arb mode: bid only the favourite until it fills, then the rest
                                             # (underdog legs filling first are the ones left one-sided when the favourite runs)
CLOSE_GUARD_S = _arg("--close-guard", 0)    # stop bidding this many seconds before close; finish the set at the asks if it still fits
EXIT_EDGE = _arg("--exit-edge", 0.01)        # close the whole set early once bids - taker fees >= cost + this
MAX_CYCLES = int(_arg("--cycles", 1))        # arb mode: buy the set again after an early close, up to this many times
LEVELS, HOLD_S, ADD_MIN_PX = (0.60, 0.70, 0.80, 0.85), 120, 0.50
MAX_ADDS = int(_arg("--max-adds", 3))   # total adds across BOTH sides (a comeback side gets loaded too)
ADD_MAX_PX = _arg("--add-max", 0.90)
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


def taker_fee(p):
    return math.ceil(100 * 0.07 * p * (1 - p) - 1e-9) / 100


def take_n(ticker, price, n, xi, tag):
    if DRY:
        log(f"DRY take {n:g} {ticker.split('-')[-1]} @ {100*price:.0f}c ({tag})"); return
    d = req("POST", "/portfolio/events/orders", {"ticker": ticker, "client_order_id": str(uuid.uuid4()), "side": "bid",
            "count": f"{n:.2f}", "price": f"{price:.4f}", "time_in_force": "immediate_or_cancel",
            "self_trade_prevention_type": "taker_at_cross", "exchange_index": xi})
    log(f"take {n:g} {ticker.split('-')[-1]} @ {100*price:.0f}c ({tag}) http {d['_http']} filled {d.get('fill_count')}")


def sell(ticker, price, n, xi, tag):
    if DRY:
        log(f"DRY sell {n:g} {ticker.split('-')[-1]} @ {100*price:.0f}c ({tag})"); return True
    d = req("POST", "/portfolio/events/orders", {"ticker": ticker, "client_order_id": str(uuid.uuid4()), "side": "ask",
            "count": f"{n:.2f}", "price": f"{price:.4f}", "time_in_force": "immediate_or_cancel", "reduce_only": True,
            "self_trade_prevention_type": "taker_at_cross", "exchange_index": xi})
    ok = d["_http"] in (200, 201) and float(d.get("fill_count") or 0) >= n - 1e-9
    log(f"sell {n:g} {ticker.split('-')[-1]} @ {100*price:.0f}c ({tag}) http {d['_http']} filled {d.get('fill_count')}")
    return ok


def cancel(oid, ticker, xi):
    if oid and not str(oid).startswith("dry-"):
        req("DELETE", f"/portfolio/events/orders/{oid}", params={"market_ticker": ticker, "exchange_index": xi})


def find_milestone(event):
    """Kalshi milestone (game record) for this event, for its live score."""
    from datetime import datetime, timedelta, timezone
    day = (datetime.now(timezone.utc) - timedelta(days=2)).strftime("%Y-%m-%dT00:00:00Z")
    cur = None
    for _ in range(20):
        p = {"minimum_start_date": day, "limit": 500, "category": "Sports"}
        if cur: p["cursor"] = cur
        d = r._get("/milestones", p)
        for m in d.get("milestones", []):
            if event in (m.get("related_event_tickers") or []):
                return m
        cur = d.get("cursor"); time.sleep(0.2)
        if not cur: break
    return None


def tennis_state(ld, first_id):
    """-> dict with sets/games per side (index 0 = first competitor), serving side, deuce flag, winner."""
    d = ld.get("details", {})
    c1_first = d.get("competitor1_id") == first_id
    def side(k1, k2):
        a, b = d.get(k1), d.get(k2)
        return (a, b) if c1_first else (b, a)
    sets = side("competitor1_overall_score", "competitor2_overall_score")
    r1 = [x for x in d.get("competitor1_round_scores", []) if x.get("outcome") == "ongoing"]
    r2 = [x for x in d.get("competitor2_round_scores", []) if x.get("outcome") == "ongoing"]
    g = (r1[0]["score"] if r1 else 0, r2[0]["score"] if r2 else 0)
    games = g if c1_first else (g[1], g[0])
    pts = side("competitor1_current_round_score", "competitor2_current_round_score")
    srv = d.get("server")
    serving = (0 if srv == first_id else 1) if srv else None
    deuce = bool(d.get("advantage")) or all(str(x) in ("40", "A", "AD") for x in pts)
    return {"live": d.get("has_live_scoring") and d.get("status") == "started", "sets": sets, "games": games,
            "points": pts, "serving": serving, "deuce": deuce, "winner": d.get("winner"), "set_no": d.get("completed_rounds")}


def bb_state(d, series_ticker):
    """-> (away_pts, home_pts, stage) where stage is 'early', 'late' (2nd half) or 'final' (last period)."""
    a, h = d.get("away_points"), d.get("home_points")
    per, clock, ptype = int(d.get("period") or 0), d.get("period_remaining_time") or "0:00", d.get("period_type") or "quarter"
    try:
        mm, ss = clock.split(":"); left = int(mm) * 60 + int(float(ss))
    except Exception:
        left = 0
    if ptype == "half":
        stage = "final" if per > 2 or (per == 2 and left <= 600) else "late" if per == 2 else "early"
    else:
        stage = "final" if per >= 4 else "late" if per == 3 else "early"
    return a, h, stage


def one_copy_only():
    """Never two bots on one event: two copies means two sets of bids (the duplicate fills)."""
    import subprocess, os
    out = subprocess.run(["pgrep", "-f", f"pair_bot.py {EVENT} "], capture_output=True, text=True).stdout.split()
    others = [p for p in out if int(p) != os.getpid()]
    if others and not DRY:
        sys.exit(f"another bot is already running on {EVENT} (pid {others}): exiting so bids aren't doubled")


def main():
    one_copy_only()
    ms = r._get(f"/events/{EVENT}", {}).get("markets", [])
    if len(ms) < 2 or (len(ms) > 2 and not NO_ADDS):
        sys.exit(f"{len(ms)} markets: 3+ outcome events need --no-adds (pure arb)")
    T = [m["ticker"] for m in ms]; name = {m["ticker"]: m.get("yes_sub_title") for m in ms}
    xi = int(ms[0].get("exchange_index") or 0)
    bal = {y["exchange_index"]: y["balance"] for y in r._get("/portfolio/balance", {}).get("balance_breakdown", [])}
    log(("DRY RUN " if DRY else "LIVE ") + f"{EVENT}: {name[T[0]]} vs {name[T[1]]} | exchange {xi} | balance ${bal.get(xi)}")
    # rebuild position and cost from every fill on these markets (so a restart keeps the true cost)
    pos, cost, seen_fills = {t: 0.0 for t in T}, 0.0, set()
    all_fills = []
    for t in T:
        for f in r._get("/portfolio/fills", {"ticker": t, "limit": 200}).get("fills", []):
            all_fills.append(f)
            d = 1 if f["book_side"] == "bid" else -1; n = float(f["count_fp"])
            pos[t] += d * n; cost += d * n * float(f["yes_price_dollars"]) + float(f.get("fee_cost") or 0)
            seen_fills.add(f["fill_id"])
    # a restart after a container drop: cancel orders an earlier copy of this bot left resting, or both copies' bids can fill
    for o in r._get("/portfolio/orders", {"status": "resting"}).get("orders", []):
        if o["ticker"] in T and not DRY:
            cancel(o["order_id"], o["ticker"], xi); log(f"cancelled a leftover resting order on {name[o['ticker']]} @ {o.get('yes_price_dollars')}")
    time.sleep(2)                     # fills can lag: trust Kalshi's positions over the fill rebuild
    for t in T:
        p_ = r.position(t)
        if abs(p_ - pos[t]) > 1e-6:
            log(f"position check: {name[t]} fills say {pos[t]:g}, Kalshi says {p_:g}: using Kalshi")
            pos[t] = p_
    if any(pos.values()): log(f"starting positions {pos} | spent so far {100*cost:.0f}c")
    # rebuild the locked-profit baseline after a restart: what the position guaranteed before the latest
    # unmatched buys on the heavier side (so a new lock can never trade an existing lock down)
    start_even_sure = None
    if all(pos[t] > 0 for t in T):
        hi_ = max(T, key=lambda u: pos[u]); k0 = round(pos[hi_] - min(pos.values()), 2); extra = 0.0
        for f in sorted((f for f in all_fills if f["ticker"] == hi_ and f["book_side"] == "bid"), key=lambda f: f["created_time"], reverse=True):
            if k0 <= 1e-9: break
            n = min(float(f["count_fp"]), k0); fee_ = float(f.get("fee_cost") or 0) * n / max(float(f["count_fp"]), 1e-9)
            extra += n * float(f["yes_price_dollars"]) + fee_; k0 -= n
        start_even_sure = min(pos.values()) - (cost - extra)
        log(f"locked baseline before the latest loads: {100*start_even_sure:+.1f}c (new locks must beat it)")
    restart_adds = int(round(max(pos.values()) - min(pos.values()))) if not NO_ADDS and all(p >= 1 for p in pos.values()) else 0
    pair_done = all(pos[t] >= 1 for t in T)
    ms_ = find_milestone(EVENT)
    first_id, first_t, score_on, bb_on, bb = None, None, False, False, None
    if ms_:
        first_id = ms_.get("details", {}).get("first_competitor_id")
        first_name = (ms_.get("title") or "").split(" vs ")[0].strip().lower()
        first_t = next((t for t in T if first_name and first_name in (name[t] or "").lower()), T[0])
        score_on = ms_.get("type", "").startswith("tennis")
        bb_on = ms_.get("type", "").startswith("basketball")
        if bb_on:   # title is "AWAY at HOME"; match each half of it to a market name
            parts = (ms_.get("title") or "").split(" at ")
            def pick(nm):
                nm = nm.lower().replace(".", "")
                return max(T, key=lambda t: sum(w in (name[t] or "").lower().replace(".", "") for w in nm.split()))
            away_t, home_t = (pick(parts[0]), pick(parts[1])) if len(parts) == 2 else (None, None)
            if away_t == home_t: bb_on = False
            else: log(f"basketball score adds on: away = {name[away_t]}, home = {name[home_t]}")
        log(f"live score: milestone {ms_['id'][:8]} '{ms_.get('title')}' ({ms_.get('type')}) | first player = {name[first_t]}"
            + ("" if score_on or bb_on else " | no score rules for this sport: price-hold adds only"))
    else:
        log("no Kalshi milestone found: price-hold adds only")
    side_t = {0: first_t, 1: [t for t in T if t != first_t][0]} if first_t else {}
    # score leader for any sport with points (football, hockey, basketball, ...): map away/home to markets
    sc_away_t = sc_home_t = None
    if ms_:
        ttl = ms_.get("title") or ""
        def pick2(nm):
            nm = nm.lower().replace(".", "")
            return max(T, key=lambda t: sum(w in (name[t] or "").lower().replace(".", "") for w in nm.split()))
        if " at " in ttl:
            p2 = ttl.split(" at "); sc_away_t, sc_home_t = pick2(p2[0]), pick2(p2[1])
        elif first_t:
            other_ = [t for t in T if t != first_t][0]
            is_home = (ms_.get("details") or {}).get("competitor1_is_home")
            if is_home is None:       # the milestone list has no details: read them from the live feed
                try: is_home = r._get(f"/live_data/milestone/{ms_['id']}", {}).get("live_data", {}).get("details", {}).get("competitor1_is_home")
                except Exception: pass
            sc_home_t, sc_away_t = (first_t, other_) if is_home else (other_, first_t)
        if sc_away_t == sc_home_t: sc_away_t = sc_home_t = None
    score_lead_t, lead_poll_t = None, 0.0
    score, last_score_t, score_keys = None, 0, set()
    orders = {}                       # ticker -> (oid, price, placed_t, tag)
    held_since, added, adds = {}, set(), restart_adds   # a restart keeps the add count (extra contracts already held)
    first_leg_t, stop, last_status = None, False, 0
    cycles, realized, closing = 0, 0.0, False
    peak, last_hedge, locked, recovered = {}, 0, False, {}
    watch_t, watch_line = 0, None
    base_pl = None
    mom_hist, mom_last = {}, {}
    prot_hist, prot_last = {}, 0.0
    cur_lead_t = None
    import os as _os
    init_lead_t = None
    if "--hold-leader" in sys.argv:   # locked game: the team leading when it was locked (we only load the other side)
        _h = sys.argv[sys.argv.index("--hold-leader") + 1]; init_lead_t = next((u for u in T if u.endswith("-" + _h)), None)
    lead_buys = float(open(f"data/leadbuys_{EVENT}.txt").read() or 0) if _os.path.exists(f"data/leadbuys_{EVENT}.txt") else 0.0
    even_sure = start_even_sure
    clk, clk_move_t, clk_seen, clk_t, paused, start_t = None, time.time(), False, 0, False, time.time()
    while True:
        now = time.time()
        try:
            st = {t: r._get(f"/markets/{t}", {})["market"] for t in T}
            if any(m["status"] not in ("active", "open") for m in st.values()):
                log(f"market status {[m['status'] for m in st.values()]} / result {[m.get('result') for m in st.values()]}: stopping"); break
            bk = {t: r.top_of_book(t) for t in T}
            for f in [f for t in T for f in r._get("/portfolio/fills", {"ticker": t, "limit": 50}).get("fills", [])]:
                if f["fill_id"] in seen_fills: continue
                seen_fills.add(f["fill_id"])
                d = 1 if f["book_side"] == "bid" else -1; n = float(f["count_fp"]); px = float(f["yes_price_dollars"])
                pos[f["ticker"]] += d * n; cost += d * n * px + float(f.get("fee_cost") or 0)
                log(f"FILL {'BOUGHT' if d > 0 else 'SOLD'} {n:g} {name[f['ticker']]} @ {100*px:.0f}c | pos {pos} | spent {100*cost:.0f}c")
                o = orders.get(f["ticker"])
                if o and d > 0:                 # cancel what's left of a part-filled order, or a re-placed one doubles up
                    cancel(o[0], f["ticker"], xi); orders.pop(f["ticker"], None)
            if score_on and now - last_score_t >= 3:
                last_score_t = now
                try:
                    ld = r._get(f"/live_data/milestone/{ms_['id']}", {}).get("live_data", {})
                    ns = tennis_state(ld, first_id)
                    if score is None or (ns["sets"], ns["games"]) != (score["sets"], score["games"]):
                        log(f"SCORE sets {ns['sets'][0]}-{ns['sets'][1]} | games {ns['games'][0]}-{ns['games'][1]} | "
                            f"serving {name[side_t[ns['serving']]] if ns['serving'] is not None else '?'}")
                    score = ns
                except Exception as e:
                    log(f"score error {str(e)[:80]}")
            if bb_on and now - last_score_t >= 3:
                last_score_t = now
                try:
                    d = r._get(f"/live_data/milestone/{ms_['id']}", {}).get("live_data", {}).get("details", {})
                    nb = bb_state(d, EVENT) + (d.get("status"), d.get("period"), d.get("period_remaining_time"))
                    if bb is None or nb[:3] != bb[:3]:
                        log(f"SCORE {name[away_t]} {nb[0]} - {name[home_t]} {nb[1]} | period {nb[4]} {nb[5]} ({nb[2]})")
                    bb = nb
                except Exception as e:
                    log(f"score error {str(e)[:80]}")
            if BREAKS_ONLY and ms_ and now - clk_t >= 3:
                clk_t = now
                try:
                    d_ = r._get(f"/live_data/milestone/{ms_['id']}", {}).get("live_data", {}).get("details", {})
                    c_ = (d_.get("period"), d_.get("period_remaining_time"))
                    if c_[1]:
                        clk_seen = True
                        if c_ != clk: clk, clk_move_t = c_, now
                    was = paused
                    paused = clk_seen and now - clk_move_t >= 30   # Kalshi clock updates ~every 15s
                    if paused != was: log(f"CLOCK {'STOPPED (break): bidding' if paused else 'RUNNING: no bids'} | period {c_[0]} {c_[1]}")
                except Exception as e:
                    log(f"clock error {str(e)[:80]}")
            if BREAKS_ONLY and not clk_seen and now - start_t > 60 and not any(pos.values()):
                log("no live game clock for this event: breaks-only mode can't run here, stopping")
                for t in list(orders): cancel(orders.pop(t)[0], t, xi)
                break
            if ms_ and not bb_on and not score_on and now - watch_t >= 10:   # watch the live game for every other sport
                watch_t = now
                try:
                    dd = r._get(f"/live_data/milestone/{ms_['id']}", {}).get("live_data", {}).get("details", {})
                    line = dd.get("last_play") or f"{dd.get('away_score')}-{dd.get('home_score')} {dd.get('status') or ''}"
                    wp = (dd.get("home_win_probability"), dd.get("away_win_probability"))
                    if line != watch_line:
                        watch_line = line
                        log(f"GAME {line}" + (f" | feed win prob home {wp[0]:.0%} / away {wp[1]:.0%}" if None not in wp else ""))
                except Exception as e:
                    log(f"game feed error {str(e)[:60]}")
            mid = {t: (bk[t]["yes_bid"] + bk[t]["yes_ask"]) / 2 if bk[t]["yes_bid"] and bk[t]["yes_ask"] else None for t in T}
            value = sum(pos[t] * (bk[t]["yes_bid"] or 0) for t in T)
            pl_c = 100 * (value - cost)
            if base_pl is None: base_pl = min(pl_c, 0)     # a loss we started with doesn't block loading to recover it
            if pl_c <= base_pl - STOP_LOSS_C and not stop:
                stop = True; log(f"STOP: down {pl_c:.0f}c marked at the bids: no more adds")
            # ---- CASH OUT: selling everything at the bids (after taker fees) beats what we spent by CASH_MIN
            if not NO_ADDS and any(pos[t] > 0 for t in T) and all(bk[t]["yes_bid"] or pos[t] <= 0 for t in T):
                gross = sum(pos[t] * (bk[t]["yes_bid"] - taker_fee(bk[t]["yes_bid"])) for t in T if pos[t] > 0)
                deep = all((bk[t].get("yes_bid_size") or 0) >= pos[t] for t in T if pos[t] > 0)
                sure_ = min(pos[t] for t in T)                  # what settlement pays for certain (complete sets)
                if gross - cost >= CASH_MIN - 1e-9 and gross >= sure_ + 0.02 and deep:   # never sell a lock for less than it pays
                    log(f"CASH OUT: selling everything at the bids nets ${gross:.2f} on ${cost:.2f} spent: +{100*(gross-cost):.0f}c")
                    for t in list(orders): cancel(orders.pop(t)[0], t, xi)
                    for t in T:
                        if pos[t] > 0: sell(t, bk[t]["yes_bid"], pos[t], xi, "cash out")
                    time.sleep(2); log(f"cashed out: positions now {[r.position(t) for t in T]}"); break
            # ---- PROTECT (user's rule): we're heavier on one side and the OTHER side starts a comeback (its price jumps
            #      PROT_C+ in MOM_S seconds, e.g. a goal): buy the difference of it at the ask right away so a comeback can't
            #      leave us exposed. Watches every game, any sport; runs even when adds are off.
            if PROTECT and any(pos.values()):           # leader rule applies even before the pair is complete
                for t in T:
                    if mid[t] is not None:
                        prot_hist.setdefault(t, []).append((now, mid[t]))
                        prot_hist[t] = [(x, y) for x, y in prot_hist[t] if now - x <= MOM_S]
                # user's rule: ALWAYS hold more contracts on the side that is winning (the favourite). When the
                # leader changes (a comeback), buy the new leader at the ask until it is the heavier side again.
                if ms_ and sc_away_t and now - lead_poll_t > 8:
                    lead_poll_t = now
                    try:
                        dd = r._get(f"/live_data/milestone/{ms_['id']}", {}).get("live_data", {}).get("details", {})
                        ap, hp = dd.get("away_points"), dd.get("home_points")
                        if ap is None: ap, hp = dd.get("away_overall_score"), dd.get("home_overall_score")
                        if ap is not None and hp is not None and str(dd.get("status") or "") not in ("not_started", ""):
                            nl = sc_away_t if ap > hp else sc_home_t if hp > ap else "tie"
                            if "tennis" in str(ms_.get("type", "")) and ap == hp:     # level on sets: up a break (2+ games) leads
                                try:
                                    g1 = [x["score"] for x in dd.get("competitor1_round_scores", []) if x.get("outcome") == "ongoing"]
                                    g2 = [x["score"] for x in dd.get("competitor2_round_scores", []) if x.get("outcome") == "ongoing"]
                                    if g1 and g2:
                                        gh, ga = (g1[0], g2[0]) if dd.get("competitor1_is_home") else (g2[0], g1[0])
                                        nl = sc_home_t if gh - ga >= 2 else sc_away_t if ga - gh >= 2 else "tie"
                                except Exception:
                                    pass
                            if str(ms_.get("type", "")).startswith("basketball") and abs(float(ap) - float(hp)) < BB_LEAD_PTS:
                                nl = "tie"      # basketball: a lead under 6 points flips every few possessions, treat as no leader
                            if nl != score_lead_t: log(f"SCORE LEADER: {'tied' if nl == 'tie' else name[nl]} ({ap}-{hp} away-home)")
                            score_lead_t = nl
                    except Exception:
                        pass
                cur_lead_t = None
                if score_lead_t and score_lead_t != "tie": cur_lead_t = score_lead_t           # the score decides the winner
                elif score_lead_t is None and not sc_away_t and all(mid[t] is not None for t in T):   # no score feed at all: use the price
                    cur_lead_t = max(T, key=lambda u: mid[u]) if max(mid.values()) >= LEAD_MIN - 1e-9 else None
                if TIE_EVEN and score_lead_t == "tie" and now - prot_last > 45:
                    # user's rule: tied game -> keep both sides EVEN, wait for a winning edge
                    lt_ = min(T, key=lambda u: pos[u]); ht_ = max(T, key=lambda u: pos[u]); kd = round(pos[ht_] - pos[lt_], 2); a_ = bk[lt_]["yes_ask"]
                    if kd >= 0.01 and a_ and a_ <= MOM_MAX_PX + 1e-9:
                        o_ = orders.get(lt_)
                        if o_: cancel(o_[0], lt_, xi); orders.pop(lt_, None)
                        log(f"TIE: evening up, buying {kd:g} {name[lt_]} at the ask {100*a_:.0f}c")
                        take_n(lt_, a_, kd, xi, "tie even"); prot_last = now
                        time.sleep(2); continue
                # guarantee first: if evening up at the ask already locks a win, skip the leader buy (the lock below does it)
                h_ = max(T, key=lambda u: pos[u]); l_ = min(T, key=lambda u: pos[u]); kk = round(pos[h_] - pos[l_], 2); al = bk[l_]["yes_ask"]
                if kk >= 0.01 and al and pos[h_] - cost - kk * (al + taker_fee(al)) >= WIN_MIN - 1e-9:
                    cur_lead_t = None
                if cur_lead_t and LEAD_CHANGE_ONLY:
                    if init_lead_t is None: init_lead_t = cur_lead_t; log(f"LEAD CHANGE ONLY: holding while {name[cur_lead_t]} leads; will load the other side if it takes the lead")
                    if cur_lead_t == init_lead_t: cur_lead_t = None
                if cur_lead_t:
                    lead_t = cur_lead_t; oth_t = [u for u in T if u != lead_t][0]; a_ = bk[lead_t]["yes_ask"]
                    if (pos[lead_t] <= pos[oth_t] + 1e-9 and a_ and 0.40 <= a_ <= LEAD_MAX_PX + 1e-9 and lead_buys < LEAD_MAX_BUYS - 1e-9
                            and now - prot_last > 45 and max(pos.values()) < MAX_POS - 1e-9):
                        k_ = round(min(pos[oth_t] - pos[lead_t] + 1, LEAD_MAX_BUYS - lead_buys), 2)   # never past the 2-extra cap
                        o_ = orders.get(lead_t)
                        if o_: cancel(o_[0], lead_t, xi); orders.pop(lead_t, None)
                        log(f"LEADER: {name[lead_t]} is winning ({100*(mid[lead_t] or 0):.0f}c) and we hold {pos[lead_t]:g} vs {pos[oth_t]:g}: "
                            f"buying {k_:g} at the ask {100*a_:.0f}c")
                        take_n(lead_t, a_, k_, xi, "leader"); prot_last = now
                        lead_buys += k_; open(f"data/leadbuys_{EVENT}.txt", "w").write(str(lead_buys))
                        time.sleep(2); continue
            # ---- LOCK PROFIT: loaded on one side; buying the extra (a - b) of the other side makes every outcome pay a,
            #      so profit = a - cost - (a - b) * price_paid. Do it as soon as that is >= LOCK_MIN for sure.
            if not NO_ADDS and pair_done:
                hi_t = max(T, key=lambda u: pos[u]); lo_t = min(T, key=lambda u: pos[u]); k_ = round(pos[hi_t] - pos[lo_t], 2)
                if PROTECT:
                    # user's rule: FIRST look for a guaranteed small win. Buying the k missing contracts of the lighter side
                    # at price q makes every outcome pay pos[hi]; profit = pos[hi] - cost - k*q. If the ask already gives
                    # >= WIN_MIN, take it now; otherwise rest a maker bid at the highest q that still guarantees WIN_MIN.
                    o_ = orders.get(lo_t); a2 = bk[lo_t]["yes_ask"]
                    if k_ >= 0.01 and a2:
                        if pos[hi_t] - cost - k_ * (a2 + taker_fee(a2)) >= WIN_MIN - 1e-9 and now - prot_last > 10:
                            if o_: cancel(o_[0], lo_t, xi); orders.pop(lo_t, None)
                            log(f"GUARANTEE: buying {k_:g} {name[lo_t]} at the ask {100*a2:.0f}c -> every outcome pays ${pos[hi_t]:.2f} on "
                                f"${cost + k_*(a2 + taker_fee(a2)):.2f}: +{100*(pos[hi_t] - cost - k_*(a2 + taker_fee(a2))):.1f}c")
                            take_n(lo_t, a2, k_, xi, "guarantee"); prot_last = now
                            time.sleep(2); continue
                        px = min(math.floor(100 * (pos[hi_t] - cost - WIN_MIN) / k_ + 1e-9) / 100, round(a2 - 0.01, 2))
                        if px >= 0.01:
                            if not o_ or o_[3] != "lock" or abs(o_[1] - px) >= 0.01 or abs(o_[4] - k_) >= 0.01:
                                if o_: cancel(o_[0], lo_t, xi)
                                d_ = req("POST", "/portfolio/events/orders", {"ticker": lo_t, "client_order_id": str(uuid.uuid4()), "side": "bid",
                                         "count": f"{k_:.2f}", "price": f"{px:.4f}", "time_in_force": "good_till_canceled", "post_only": True,
                                         "self_trade_prevention_type": "taker_at_cross", "exchange_index": xi})
                                oid_ = (d_.get("order") or {}).get("order_id") or d_.get("order_id")
                                log(f"GUARANTEE (maker): bid {k_:g} {name[lo_t]} @ {100*px:.0f}c -> if it fills every outcome wins "
                                    f"+{100*(pos[hi_t] - cost - k_*px):.1f}c (http {d_['_http']})")
                                if oid_: orders[lo_t] = (oid_, px, now, "lock", k_)
                                else: orders.pop(lo_t, None)
                        elif o_ and o_[3] in ("trim", "lock"):
                            cancel(o_[0], lo_t, xi); orders.pop(lo_t, None)
                    elif o_ and o_[3] in ("trim", "lock"):
                        cancel(o_[0], lo_t, xi); orders.pop(lo_t, None)
                    k_ = 0.0                                     # no full lock in this mode
                if k_ < 0.01:
                    locked = False                        # even again (lock filled): a later add can be locked again
                    even_sure = min(pos[t] for t in T) - cost   # what the even position already guarantees
                a_ = bk[lo_t]["yes_ask"]
                o_ = orders.get(lo_t)
                if k_ >= 0.01 and a_:
                    # MAKER lock (user's rule: maker only): rest a limit bid for the k cheap contracts at the highest price
                    # that still ADDS profit over what the even position already guarantees; never pay the ask or a fee.
                    target = max(LOCK_MIN, (even_sure if even_sure is not None else -9) + LOCK_STEP)
                    mx = math.floor(100 * (pos[hi_t] - cost - target) / k_ + 1e-9) / 100
                    px = round(min(mx, a_ - 0.01), 2)
                    if px >= 0.01:
                        if not o_ or o_[3] != "lock" or abs(o_[1] - px) >= 0.01 or now - o_[2] > 30:
                            if o_: cancel(o_[0], lo_t, xi)
                            d_ = req("POST", "/portfolio/events/orders", {"ticker": lo_t, "client_order_id": str(uuid.uuid4()), "side": "bid",
                                     "count": f"{k_:.2f}", "price": f"{px:.4f}", "time_in_force": "good_till_canceled", "post_only": True,
                                     "self_trade_prevention_type": "taker_at_cross", "exchange_index": xi})
                            oid_ = (d_.get("order") or {}).get("order_id") or d_.get("order_id")
                            log(f"LOCK (maker): bid {k_:g} {name[lo_t]} @ {100*px:.0f}c -> if it fills every outcome pays ${pos[hi_t]:.2f}: "
                                f"+{100*(pos[hi_t] - cost - k_*px):.1f}c guaranteed (http {d_['_http']})")
                            if oid_: orders[lo_t] = (oid_, px, now, "lock")
                            else: orders.pop(lo_t, None)
                    elif o_ and o_[3] == "lock" and not PROTECT:
                        cancel(o_[0], lo_t, xi); orders.pop(lo_t, None)
                elif o_ and o_[3] == "lock" and not PROTECT:
                    cancel(o_[0], lo_t, xi); orders.pop(lo_t, None)
            # ---- RECOVER: loaded on one side and the OTHER side has taken over as favourite. Buy the fewest k of the
            #      other side (k <= RECOVER_MAX) so that if it wins we break even or lose at most RECOVER_LOSS:
            #      other side wins -> pays (b + k); we have spent cost + k*(p + fee)  =>  k >= (cost - b - RECOVER_LOSS) / (1 - p - fee)
            if not NO_ADDS and pair_done:
                hi_t = max(T, key=lambda u: pos[u]); lo_t = min(T, key=lambda u: pos[u])
                p_ = bk[lo_t]["yes_ask"]; hb, lb = bk[hi_t]["yes_bid"] or 0, bk[lo_t]["yes_bid"] or 0
                if (pos[hi_t] - pos[lo_t] >= 1 - 1e-9 and p_ and lb > hb and p_ <= RECOVER_MAX_PX
                        and recovered.get(lo_t, 0) < RECOVER_MAX and now - last_hedge > 20):
                    edge = 1 - p_ - taker_fee(p_)
                    short = cost - pos[lo_t] - RECOVER_LOSS            # what the other side still has to cover
                    if short > 0 and edge > 0:
                        k = min(RECOVER_MAX - recovered.get(lo_t, 0), math.ceil(short / edge - 1e-9))
                        win_lo = pos[lo_t] + k - cost - k * (p_ + taker_fee(p_)); win_hi = pos[hi_t] - cost - k * (p_ + taker_fee(p_))
                        log(f"RECOVER: {name[lo_t]} took over ({100*lb:.0f}c vs {100*hb:.0f}c): buying {k} @ {100*p_:.0f}c -> "
                            f"if {name[lo_t]} wins {100*win_lo:+.0f}c, if {name[hi_t]} wins {100*win_hi:+.0f}c")
                        for _ in range(k): take(lo_t, p_, xi, "recover")
                        recovered[lo_t] = recovered.get(lo_t, 0) + k; last_hedge = now; time.sleep(2); continue
            # ---- 1. pair
            def set_exit_ok():   # loading mode, before any add: is selling the whole set now worth cost + EXIT_EDGE?
                q_ = min(pos[t] for t in T)
                if q_ < 1 or not all(bk[t]["yes_bid"] for t in T): return False
                g_ = sum(bk[t]["yes_bid"] - taker_fee(bk[t]["yes_bid"]) for t in T) * q_
                return g_ >= max(cost, q_) + EXIT_EDGE * q_ and all((bk[t].get("yes_bid_size") or 0) >= q_ for t in T)
            close_ts = min(datetime.fromisoformat(m["close_time"].replace("Z", "+00:00")).timestamp() for m in st.values())
            if not pair_done and CLOSE_GUARD_S and close_ts - now < CLOSE_GUARD_S:
                need = [t for t in T if pos[t] < 1]
                for t, o in list(orders.items()): cancel(o[0], t, xi); orders.pop(t, None)
                if need and len(need) < len(T):
                    asks = {t: bk[t]["yes_ask"] for t in need}
                    tot = cost + sum(a + taker_fee(a) for a in asks.values() if a)
                    if all(asks.values()) and tot <= PAIR_TAKE_MAX + 1e-9:
                        log(f"CLOSE GUARD: finishing the set at the asks, total {100*tot:.1f}c")
                        for t in need: take(t, asks[t], xi, "complete set before close")
                    else:
                        log(f"CLOSE GUARD: set would cost {100*tot:.1f}c > {100*PAIR_TAKE_MAX:.0f}c: holding the partial set {pos}")
                else:
                    log("CLOSE GUARD: no fills, nothing held" if need else "CLOSE GUARD: set already complete")
                pair_done = True
            if not pair_done and NO_ADDS:   # all at once: if every missing leg can be bought now within TAKE_MAX, take them all
                need = [t for t in T if pos[t] < 1]
                asks_ = {t: bk[t]["yes_ask"] for t in need}
                if need and all(asks_.values()):
                    tot_ = cost + sum(a + taker_fee(a) for a in asks_.values())
                    if tot_ <= PAIR_TAKE_MAX + 1e-9 and all((bk[t].get("no_bid_size") or 0) >= 1 for t in need):
                        log(f"INSTANT SET: buying {[name[t] for t in need]} at the asks, set total {100*tot_:.1f}c")
                        for t in need:
                            o = orders.pop(t, None)
                            if o: cancel(o[0], t, xi)
                            take(t, asks_[t], xi, "instant set")
                        time.sleep(1.5); continue
            if not pair_done and NO_ADDS and any(pos[t] > 1 + 1e-9 for t in T):
                for t in T:                       # an extra contract (e.g. two copies of a bid filled) blocks the set: sell it
                    if pos[t] > 1 + 1e-9 and bk[t]["yes_bid"]:
                        o = orders.pop(t, None)
                        if o: cancel(o[0], t, xi)
                        sell(t, bk[t]["yes_bid"], round(pos[t] - 1, 2), xi, "sell extra contract")
                time.sleep(3)                     # the fill tracker updates pos and cost from the sell's fill
                continue
            if not pair_done:
                need = [t for t in T if pos[t] < 1]
                if len(need) < len(T) and first_leg_t is None: first_leg_t = now
                filled = [t for t in T if pos[t] >= 1]
                one_sided = NO_ADDS and need and filled and first_leg_t and all(bk[t]["yes_ask"] for t in need) and all(bk[t]["yes_bid"] for t in filled)
                fin_loss = (cost + sum(bk[t]["yes_ask"] + taker_fee(bk[t]["yes_ask"]) for t in need) - 1.0) if one_sided else 0
                bail_loss = (cost - sum(pos[t] * (bk[t]["yes_bid"] - taker_fee(bk[t]["yes_bid"])) for t in filled)) if one_sided else 0
                if not need: pair_done = True; log(f"PAIR complete, spent {100*cost:.0f}c")
                elif one_sided and (bail_loss >= STOP_LOSS - 1e-9 or now - first_leg_t > STOP_TIMER_S or (BREAKS_ONLY and not TAKE_FIRST and not paused)):
                    why = f"one-sided {int(now - first_leg_t)}s, bail loss {100*bail_loss:.0f}c, finish loss {100*fin_loss:.0f}c"
                    for t in list(orders):
                        o = orders.pop(t); cancel(o[0], t, xi)
                    if fin_loss <= bail_loss:
                        log(f"STOP ({why}): finishing the set at the asks")
                        for t in need: take(t, bk[t]["yes_ask"], xi, "stop: finish set")
                        first_leg_t = now + 10**9; time.sleep(1.5); continue
                    log(f"STOP ({why}): selling the filled legs at the bids")
                    for _try in range(8):           # keep selling until flat: one IoC can fill only part
                        left = {t: r.position(t) for t in T if r.position(t) > 1e-9}
                        if not left: break
                        for t, q in left.items():
                            b_ = r.top_of_book(t)["yes_bid"]
                            if b_: sell(t, b_, q, xi, f"stop: bail (try {_try + 1})")
                        time.sleep(1.5)
                    log(f"stopped out: positions now {[r.position(t) for t in T]}"); break
                elif first_leg_t and len(need) == 1 and not NO_ADDS and (lambda h: bk[h]["yes_bid"] is not None and pos[h] > 0
                        and bk[h]["yes_bid"] <= cost / pos[h] - LOSE_MOVE + 1e-9)([u for u in T if u not in need][0]) \
                        and bk[need[0]]["yes_ask"] and cost + bk[need[0]]["yes_ask"] + taker_fee(bk[need[0]]["yes_ask"]) <= PAIR_TAKE_MAX + 1e-9:
                    t = need[0]
                    log(f"FAVOURITE LOSING: {name[[u for u in T if u not in need][0]]} bid fell {LOSE_MOVE*100:.0f}c+ below what we paid: buying {name[t]} now")
                    a_ = bk[t]["yes_ask"]
                    fee_ = (int(100 * 0.07 * a_ * (1 - a_) + 0.9999) / 100) if a_ else 0
                    if a_ and cost + a_ + fee_ <= PAIR_TAKE_MAX + 1e-9:
                        o = orders.pop(t, None)
                        if o: cancel(o[0], t, xi)
                        take(t, bk[t]["yes_ask"], xi, "complete pair"); first_leg_t = now + 10**9
                else:
                    bids = {t: bk[t]["yes_bid"] for t in T}
                    if all(bids.values()) and len(need) == len(T):
                        excess = round(sum(bids.values()) - PAIR_MAX, 4)
                        if 0 < excess <= 0.02:          # shade the favourite's bid down to make the pair fit
                            fav = max(T, key=lambda u: bids[u]); bids[fav] = round(bids[fav] - excess, 2)
                        elif excess < 0:                # user's rule: the pair is bid at exactly $1.00, not below.
                            for u in sorted(T, key=lambda u: bids[u]):   # raise the underdog first, then the favourite,
                                ask_u = bk[u]["yes_ask"] or 1.0          # each staying 1c under its ask (maker)
                                gap = round(PAIR_MAX - sum(bids.values()), 2)
                                if gap <= 0: break
                                bids[u] = round(min(bids[u] + gap, ask_u - 0.01), 2)
                    asks_ = {t: bk[t]["yes_ask"] for t in need}
                    if TAKER_START and all(asks_.values()) and (
                            (len(need) == len(T) and sum(asks_.values()) <= PAIR_MAX + 1e-9) or
                            (len(need) < len(T) and cost + sum(asks_.values()) <= PAIR_MAX + TAKER_FEE_ROOM + 1e-9)):
                        # user's rule: start the pair as a taker (both legs at the asks, prices sum <= PAIR_MAX); loads stay maker
                        for t in list(orders): cancel(orders.pop(t)[0], t, xi)
                        log(f"TAKER START: buying {', '.join(name[t] + ' @ ' + str(int(round(100*asks_[t]))) + 'c' for t in need)} at the asks")
                        for t in need: take(t, asks_[t], xi, "taker start")
                        time.sleep(1.5); continue
                    if (TAKER_START or (BREAKS_ONLY and not paused)) and len(need) == len(T):
                        # user's rule: a new pair is ONLY taken at the asks (<= PAIR_MAX); no resting maker legs (no one-sided fills)
                        for t in list(orders): cancel(orders.pop(t)[0], t, xi)
                    elif TAKE_FIRST and len(need) == len(T) and NO_ADDS:
                        fav_t = max(T, key=lambda u: bk[u]["yes_bid"] or 0); a_ = bk[fav_t]["yes_ask"]
                        rest = [t for t in T if t != fav_t]
                        if a_ and all(bk[t]["yes_bid"] for t in rest):
                            room = PAIR_MAX - a_ - taker_fee(a_)            # what's left for the other side(s)
                            dip = sum(bk[t]["yes_bid"] for t in rest) - room # how far below the bid the underdog limit sits
                            if dip <= TAKE_FIRST_DIP + 1e-9 and a_ <= 0.85 and room >= 0.05 * len(rest):
                                for t in list(orders): cancel(orders.pop(t)[0], t, xi)
                                log(f"TAKE FIRST: buying {name[fav_t]} at the ask {100*a_:.0f}c (+{100*taker_fee(a_):.0f}c fee); underdog limit needs a {100*max(dip,0):.0f}c dip")
                                take(fav_t, a_, xi, "favourite at the ask"); time.sleep(1.5); continue
                    elif len(need) < len(T) and all(bids[t] for t in need):
                        # favourite is in: ALWAYS rest a limit order on the rest, priced so the whole set stays <= PAIR_MAX
                        room = PAIR_MAX - cost
                        for t in need:
                            # price the missing leg so the pair totals $1.00 (not below), staying 1c under the ask (maker)
                            ask_ = bk[t]["yes_ask"] or 1.0
                            px = min(int(100 * (room / len(need)) + 1e-9) / 100, round(ask_ - 0.01, 2))
                            if px < 0.01: continue
                            o = orders.get(t)
                            if o and abs(o[1] - px) < 1e-6: continue
                            if o: cancel(o[0], t, xi)
                            oid = bid(t, px, xi, "underdog limit")
                            if oid: orders[t] = (oid, px, now, "pair")
                    elif all(bids.values()) and (sum(bids[t] for t in need) + (cost if len(need) < len(T) else 0)) <= PAIR_MAX:
                        fav_t = max(T, key=lambda u: bk[u]["yes_bid"] or 0)
                        # lower bids first, then raise: the resting pair must never total more than PAIR_MAX
                        for t in sorted(need, key=lambda u: bids[u] - (orders[u][1] if u in orders else 0)):
                            others = sum(orders[u][1] for u in need if u != t and u in orders) + (cost if len(need) < len(T) else 0)
                            if others + bids[t] > PAIR_MAX + 1e-9:
                                continue                              # would push the pair over $1.00: wait for the others to come down
                            if FAV_FIRST and len(need) == len(T) and t != fav_t:
                                o = orders.pop(t, None)          # favourite first: no underdog bid until it fills
                                if o: cancel(o[0], t, xi)
                                continue
                            o = orders.get(t)
                            if o and abs(o[1] - bids[t]) < 1e-6: continue
                            if o: cancel(o[0], t, xi)
                            oid = bid(t, bids[t], xi, "pair leg")
                            if oid: orders[t] = (oid, bids[t], now, "pair")
            # ---- 2. adds to the confirmed leader
            elif NO_ADDS or closing or (adds == 0 and set_exit_ok()):
                # ---- early close: sell the whole set when the bids (after taker fees) beat what it cost
                q = min(pos[t] for t in T)
                if closing and all(abs(pos[t]) < 1e-9 for t in T):
                    realized += -cost; cost = 0.0; closing = False; cycles += 1
                    log(f"CLOSED set #{cycles}: banked {100*realized:+.1f}c so far")
                    if cycles < MAX_CYCLES:
                        pair_done, first_leg_t = False, None
                        log("buying the set again")
                    else:
                        log("cycle limit reached: done"); break
                elif closing:
                    for t in T:            # a leg that did not sell: keep selling it at the bid until flat
                        if pos[t] > 1e-9 and bk[t]["yes_bid"]:
                            sell(t, bk[t]["yes_bid"], pos[t], xi, "finish early close")
                elif not closing and q >= 1 and all(bk[t]["yes_bid"] for t in T):
                    gross = sum(bk[t]["yes_bid"] for t in T) * q
                    fees = sum(taker_fee(bk[t]["yes_bid"]) for t in T) * q
                    if gross - fees >= max(cost, q) + EXIT_EDGE * q and all((bk[t].get("yes_bid_size") or 0) >= q for t in T):   # a full set pays q dollars: only sell early above that
                        log(f"EARLY CLOSE: bids {100*gross:.0f}c - fees {100*fees:.1f}c vs cost {100*cost:.0f}c -> +{100*(gross-fees-cost):.1f}c")
                        closing = True
                        for t in sorted(T, key=lambda u: bk[u].get("yes_bid_size") or 0):
                            if not sell(t, bk[t]["yes_bid"], q, xi, "early close"):
                                log(f"WARNING: {name[t]} did not fully sell: retrying at the next bid")
            elif MOMENTUM and not stop and adds < MAX_ADDS and max(pos.values()) < MAX_POS - 1e-9:
                # ---- DIRECTION loads (all sports, any time): load whichever side the market is moving towards
                #      (its mid up MOM_C+ over the last MOM_S seconds), even at a bad price; the maker LOCK above then
                #      turns it into a guaranteed profit when the other side gets cheap. Bounded by MOM_MAX_IMB.
                for t in T:
                    if mid[t] is not None:
                        mom_hist.setdefault(t, []).append((now, mid[t]))
                        mom_hist[t] = [(x, y) for x, y in mom_hist[t] if now - x <= MOM_S]
                for t in T:
                    o = orders.get(t); m_ = mid[t]; b_, a_ = bk[t]["yes_bid"], bk[t]["yes_ask"]
                    other = [u for u in T if u != t]
                    px_ = round(min(b_ + 0.01, a_ - 0.01), 2) if b_ and a_ else None
                    if o and o[3] == "mom":
                        if now - o[2] > MOM_ORDER_S:                       # the move is over: don't chase
                            cancel(o[0], t, xi); orders.pop(t, None); adds -= 1   # unfilled: doesn't use up a load
                        elif px_ and px_ - o[1] >= 0.01 and now - o[2] > 8:  # follow it up while the move lasts
                            cancel(o[0], t, xi); orders.pop(t, None)
                            oid = bid(t, px_, xi, f"load (follow) {name[t]}")
                            if oid: orders[t] = (oid, px_, o[2], "mom")
                        continue
                    if o or m_ is None or not px_ or not (MOM_MIN_PX <= m_ <= MOM_MAX_PX): continue
                    lo_ = min(y for _, y in mom_hist.get(t, [(now, m_)]))
                    if m_ - lo_ < MOM_C - 1e-9 or now - mom_last.get(t, 0) < MOM_COOL_S: continue
                    if pos[t] - min(pos[u] for u in other) >= MOM_MAX_IMB - 1e-9: continue
                    if not (a_ <= MOM_MAX_PX + 1e-9): continue
                    # user's rule: loads TAKE the ask (fill now, ~1c fee); locks stay maker
                    take_n(t, a_, 1, xi, f"load: {name[t]} moving {100*lo_:.0f}c -> {100*m_:.0f}c in {MOM_S}s")
                    adds += 1; mom_last[t] = now; mom_hist[t] = [(now, m_)]; time.sleep(1.5)
            elif not PROTECT and not stop and adds < MAX_ADDS and max(pos.values()) < MAX_POS - 1e-9 and bb_on and bb and bb[3] == "inprogress" and bb[0] is not None:
                a_, h_, stage = bb[0], bb[1], bb[2]
                lead_t, lead = (away_t, a_ - h_) if a_ > h_ else (home_t, h_ - a_)
                # backtested rule (363 NBA games): only in the last 6 minutes, lead 8+ (96% won, ~+6c per buy).
                # One add each time the lead reaches 8, 10 and 12, at up to BB_ADD_MAX.
                try:
                    mm_, ss_ = str(bb[5]).split(":"); clock_min = int(mm_) + float(ss_) / 60
                except Exception:
                    clock_min = 99
                thr = max([x for x in BB_LEADS if lead >= x], default=None)
                o = orders.get(lead_t)
                if o and now - o[2] > ORDER_TTL_S and o[3] != "lock":
                    cancel(o[0], lead_t, xi); orders.pop(lead_t, None); o = None
                m_ = mid[lead_t]
                key = (lead_t, thr)
                if (stage == "final" and clock_min <= BB_LAST_MIN and thr and not o and key not in score_keys and m_ is not None
                        and ADD_MIN_PX <= m_ < BB_ADD_MAX and bk[lead_t]["yes_bid"]):
                    oid = bid(lead_t, bk[lead_t]["yes_bid"], xi, f"add: {name[lead_t]} leads by {lead} with {clock_min:.1f} min left")
                    if oid:
                        orders[lead_t] = (oid, bk[lead_t]["yes_bid"], now, "bb-add"); score_keys.add(key); adds += 1
            elif not PROTECT and not stop and adds < MAX_ADDS and max(pos.values()) < MAX_POS - 1e-9 and score_on and score and score["live"]:
                s0, s1 = score["sets"]; g0, g1 = score["games"]
                for i in (0, 1):
                    t = side_t[i]; o = orders.get(t)
                    if o and now - o[2] > ORDER_TTL_S and o[3] != "lock":
                        cancel(o[0], t, xi); orders.pop(t, None); o = None
                    my_s, op_s = (s0, s1) if i == 0 else (s1, s0)
                    my_g, op_g = (g0, g1) if i == 0 else (g1, g0)
                    up_set = my_s > op_s and my_g >= op_g
                    up_break = my_s == op_s and my_g - op_g >= 2
                    if not (up_set or up_break) or score["deuce"] or o or score.get("winner"):
                        continue
                    key = (i, score["set_no"], "set" if up_set else "break")
                    m_ = mid[t]
                    if key in score_keys or m_ is None or not (ADD_MIN_PX <= m_ < ADD_MAX_PX) or not bk[t]["yes_bid"]:
                        continue
                    why = f"{name[t]} up a set ({my_s}-{op_s})" if up_set else f"{name[t]} up a break ({my_g}-{op_g}) in set {score['set_no']+1}"
                    oid = bid(t, bk[t]["yes_bid"], xi, "add: " + why)
                    if oid:
                        orders[t] = (oid, bk[t]["yes_bid"], now, "score-add"); score_keys.add(key); adds += 1
            elif not PROTECT and not stop and adds < MAX_ADDS and max(pos.values()) < MAX_POS - 1e-9 and not bb_on:
                for t in T:
                    m_ = mid[t]
                    if m_ is None: continue
                    for L in LEVELS:
                        if (t, L) in added: continue
                        if m_ >= L: held_since.setdefault((t, L), now)
                        else: held_since.pop((t, L), None)
                    ready = [L for L in LEVELS if (t, L) not in added and (t, L) in held_since and now - held_since[(t, L)] >= HOLD_S]
                    o = orders.get(t)
                    b_, a_ = bk[t]["yes_bid"], bk[t]["yes_ask"]
                    px_ = round(min(b_ + 0.01, a_ - 0.01), 2) if b_ and a_ else b_      # 1c above the best bid, still a maker
                    if o and str(o[3]).startswith("add"):
                        # an unfilled add follows the price instead of expiring; cancelled only if the price leaves the range
                        if not (m_ and ADD_MIN_PX <= m_ < ADD_MAX_PX):
                            cancel(o[0], t, xi); orders.pop(t, None)
                        elif px_ and abs(px_ - o[1]) >= 0.01 and now - o[2] > 10:
                            cancel(o[0], t, xi); orders.pop(t, None)
                            oid = bid(t, px_, xi, f"add (reprice) {name[t]}")
                            if oid: orders[t] = (oid, px_, now, o[3])
                        continue
                    if o and now - o[2] > ORDER_TTL_S and o[3] != "lock":
                        cancel(o[0], t, xi); orders.pop(t, None); o = None
                    if ready and not o and ADD_MIN_PX <= m_ < ADD_MAX_PX and px_:
                        L = max(ready)
                        oid = bid(t, px_, xi, f"add: {name[t]} held >= {100*L:.0f}c for {HOLD_S//60} min")
                        if oid:
                            orders[t] = (oid, px_, now, f"add{L}")
                            for LL in ready: added.add((t, LL))
                            adds += 1
            if now - last_status >= 60:
                last_status = now
                log("STATUS " + " | ".join(f"{name[t]} {100*bk[t]['yes_bid']:.0f}/{100*bk[t]['yes_ask']:.0f} pos {pos[t]:g}" for t in T if bk[t]['yes_bid'] and bk[t]['yes_ask'])
                    + f" | spent {100*cost:.0f}c | marked P&L {pl_c:+.0f}c | adds {adds}/{MAX_ADDS}"
                    + (f" | early closes {cycles}, banked {100*realized:+.1f}c" if NO_ADDS else "")
                    + (f" | score sets {score['sets'][0]}-{score['sets'][1]} games {score['games'][0]}-{score['games'][1]} pts {score['points'][0]}-{score['points'][1]}" if score else "") + (" | STOPPED adding" if stop else ""))
        except Exception as e:
            log(f"error {str(e)[:120]}")
        time.sleep(2)
    for t, o in orders.items(): cancel(o[0], t, xi)
    log(f"done | positions {pos} | spent {100*cost:.0f}c")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        try:
            for o in r._get("/portfolio/orders", {"status": "resting"}).get("orders", []):
                if o["ticker"].startswith(EVENT):
                    req("DELETE", f"/portfolio/events/orders/{o['order_id']}", params={"market_ticker": o["ticker"], "exchange_index": o.get("exchange_index", 0)})
        except Exception:
            pass
        log("stopped by user: resting orders cancelled; positions are held to settlement")
