"""Buy both sides of a live two-way game for 99c or less in total, 1 contract a side. No loading.
98c or less in leagues where waiting orders pay a fee (it would eat most of a 1c profit).

1. Rest a bid on the favourite (at its best bid) in a live game.
2. When it fills, rest a bid on the other side so both together cost the limit or less.
3. Both filled -> hold to the end: every outcome pays $1.
4. If the first side's price drops STOP (3c) below what we paid before the second side fills, sell it.
   The price can jump past the stop on a goal or a big point, so that loss can be bigger than 3c plus the fee.
One try per game, at most MAX_OPEN games with one side waiting. New games stop once results reach -LOSS_LIMIT,
while data/pair98_stop exists, or when data/pair98_left (pairs still allowed, counted when the first side
fills) is 0. Open games are still managed.
usage: python3 pair98.py            run live
       python3 pair98.py --report   results so far
"""
import csv, json, math, os, subprocess, sys, threading, time, uuid
import requests
from kalshi_client import KalshiREST, REST_BASE, API_PREFIX, signed_headers

REPORT = "--report" in sys.argv
PAIR_MAX, PAIR_MAX_FEE, STOP, SIZE = 0.99, 0.98, 0.03, 1.0
MAX_OPEN, LOSS_LIMIT = 3, 1.50
FAV_LO, FAV_HI, MAX_SPREAD = 0.50, 0.75, 0.02
OPEN_WAIT_S = 180
STATE, CSV, STOPFILE = "data/pair98_state.json", "data/pair98.csv", "data/pair98_stop"
LEFT = "data/pair98_left"          # how many more pairs the user has allowed (missing = 0)
LIVE_ST = ("inprogress", "in_progress", "live", "started")       # tennis says "started"

def log(s): print(time.strftime("%m-%d %H:%M:%S ", time.gmtime()) + s, flush=True)
def cents(x): return math.floor(100 * x + 1e-6) / 100
def taker_fee(p): return 0.07 * p * (1 - p)

class Exchange:
    """Real orders. Everything the bot decides from goes through here, so it can be tested offline."""
    def __init__(self): self.r = KalshiREST()
    def send(self, method, path, body=None, params=None):
        P = API_PREFIX + path
        x = requests.request(method, REST_BASE + P, json=body, params=params, timeout=10,
                             headers=signed_headers(self.r.key_id, self.r.key, method, P))
        if x.status_code >= 300: log(f"  {method} rejected http {x.status_code}: {x.text[:160]}")
        return x.status_code, (x.json() if x.text and x.status_code < 300 else {})
    def fund(self, xi, need):
        """Cash sits in a separate pocket per exchange: move what this order needs."""
        bal = {y["exchange_index"]: float(y["balance"]) for y in self.r._get("/portfolio/balance", {})["balance_breakdown"]}
        if bal.get(xi, 0) >= need: return True
        src = max((k for k in bal if k != xi), key=lambda k: bal[k]); amt = round(need - bal.get(xi, 0) + 0.05, 2)
        if bal[src] < amt: log(f"  not enough cash for ${need:.2f}"); return False
        st, _ = self.send("POST", "/portfolio/intra_exchange_instance_transfer",
                          {"client_transfer_id": str(uuid.uuid4()), "source": "event_contract", "destination": "event_contract",
                           "amount": int(round(amt * 10000)), "source_exchange_shard": src, "destination_exchange_shard": xi})
        return st < 300
    def order(self, t, side, n, px, xi, rest):
        """rest=True: post-only bid that waits. rest=False: fill now or cancel. Returns the order id or None."""
        if side == "bid" and not self.fund(xi, n * px + 0.03): return None
        b = {"ticker": t, "client_order_id": str(uuid.uuid4()), "side": side, "count": f"{n:.2f}", "price": f"{px:.4f}",
             "time_in_force": "good_till_canceled" if rest else "immediate_or_cancel",
             "self_trade_prevention_type": "taker_at_cross", "exchange_index": xi}
        if rest: b["post_only"] = True
        elif side == "ask": b["reduce_only"] = True
        try: st, d = self.send("POST", "/portfolio/events/orders", b)
        except requests.RequestException as ex:        # no answer: the order may exist, so look for it before trying again
            log(f"  order reply lost ({str(ex)[:60]}), looking it up"); time.sleep(3)
            return next((o["order_id"] for o in self.r._get("/portfolio/orders", {"ticker": t, "limit": 50}).get("orders", [])
                         if o.get("client_order_id") == b["client_order_id"]), None)
        return d.get("order_id") if st < 300 else None
    def cancel(self, oid, t, xi):
        self.send("DELETE", f"/portfolio/events/orders/{oid}", params={"market_ticker": t, "exchange_index": xi})
    def get(self, oid):
        """(still waiting?, contracts filled, dollars, fees) for one order, from the order's own record"""
        o = self.r._get(f"/portfolio/orders/{oid}")["order"]; n = float(o["fill_count_fp"]); d = 0.0
        if n > 0 and o["book_side"] == "bid": d = float(o["taker_fill_cost_dollars"]) + float(o["maker_fill_cost_dollars"])
        elif n > 0:                                    # a sale: the money received is on the fills
            F = self.r._get("/portfolio/fills", {"order_id": oid, "limit": 200}).get("fills", [])
            if abs(sum(float(f["count_fp"]) for f in F) - n) > .005: raise RuntimeError("sale not fully reported yet")
            d = sum(float(f["count_fp"]) * float(f["yes_price_dollars"]) for f in F)
        return o["status"] == "resting", n, d, float(o["taker_fees_dollars"]) + float(o["maker_fees_dollars"])
    def markets(self, e): return self.r._get("/markets", {"event_ticker": e})["markets"]
    def quote(self, t):
        """(best bid, best ask) from the live order book. The market list can be ~10 s old, too slow to bid or sell on."""
        o = self.r.top_of_book(t); return round(o["yes_bid"] or 0, 4), round(o["yes_ask"] or 0, 4)
    def maker_fee(self, e): return self.r._get("/series/" + e.split("-")[0])["series"].get("fee_type") != "quadratic"
    def live(self, e):
        for m in self.r._get("/milestones", {"related_event_ticker": e, "limit": 5}).get("milestones", []):
            d = self.r._get(f"/live_data/milestone/{m['id']}", {}).get("live_data", {}).get("details", {})
            if str(d.get("status") or "").lower() in LIVE_ST: return True
        return False

def pairs_left():
    try: return int(open(LEFT).read())
    except (OSError, ValueError): return 0

def use_one():
    n = max(0, pairs_left() - 1)                 # read first: opening the file for writing empties it
    with open(LEFT, "w") as f: f.write(str(n))

def results():
    return [x for x in csv.DictReader(open(CSV))] if os.path.exists(CSV) else []

class Bot:
    def __init__(self, x):
        self.x, self.G = x, (json.load(open(STATE)) if os.path.exists(STATE) else {})
        self.used = set(self.G) | {y["event"] for y in results()}; self.cands = []; self.said = ""; self.look = 0
    def save(self):
        json.dump(self.G, open(STATE + ".tmp", "w")); os.replace(STATE + ".tmp", STATE)
    def totals(self, legs):
        """add up fills over a list of order ids"""
        F = [self.x.get(o) for o in legs]; return tuple(sum(f[i] for f in F) for i in (1, 2, 3)) if F else (0.0, 0.0, 0.0)
    def pull(self, g, t):
        """cancel the waiting order; True once it is really gone, so its fills are final"""
        if self.x.get(g["cur"])[0]: self.x.cancel(g["cur"], t, g["xi"])
        return not self.x.get(g["cur"])[0]
    def finish(self, e, how, pnl):
        g = self.G.pop(e); new = not os.path.exists(CSV)
        with open(CSV, "a", newline="") as f:
            w = csv.writer(f)
            if new: w.writerow(["closed_at", "event", "how", "pnl"])
            w.writerow([time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()), e, how, round(pnl, 4)])
        self.save(); log(f"{g['names']}: {how}, {100*pnl:+.1f}c")

    def try_open(self, e):
        self.used.add(e); M = self.x.markets(e)
        if len(M) != 2 or any(m["status"] not in ("active", "open") for m in M): return
        if not FAV_LO - .1 <= max(float(m.get("yes_bid_dollars") or 0) for m in M) <= FAV_HI + .1: self.used.discard(e); return
        q = {m["ticker"]: self.x.quote(m["ticker"]) for m in M}
        a = max(q, key=lambda t: q[t][0]); b = [t for t in q if t != a][0]
        if not FAV_LO <= q[a][0] <= FAV_HI or any(v[1] - v[0] > MAX_SPREAD + 1e-9 or v[0] <= 0 for v in q.values()) or not self.x.live(e):
            self.used.discard(e); return
        nm = {m["ticker"]: m.get("yes_sub_title") or m["ticker"] for m in M}; xi = M[0].get("exchange_index", 0)
        top = PAIR_MAX_FEE if self.x.maker_fee(e) else PAIR_MAX
        oid = self.x.order(a, "bid", SIZE, q[a][0], xi, True)
        if not oid: self.used.discard(e); return      # rejected (the price moved): that is not a try, look again soon
        self.G[e] = dict(stage="open", top=top, a=a, b=b, na=nm[a], nb=nm[b], names=f"{nm[a]} / {nm[b]}", xi=xi, px=q[a][0], o1=[oid], o2=[], sells=[], cur=oid, t=time.time())
        self.save(); log(f"{nm[a]} / {nm[b]}: waiting bid on favourite {nm[a]} at {100*q[a][0]:.0f}c")

    def settle(self, e, g, M):
        if any(m["status"] not in ("finalized", "settled") for m in M.values()): return
        val = {t: float(m.get("settlement_value_dollars") or (m.get("result") == "yes")) for t, m in M.items()}   # a cancelled match can pay part
        q1, c1, f1 = self.totals(g["o1"]); q2, c2, f2 = self.totals(g["o2"]); s, sc, sf = self.totals(g["sells"])
        pay = (q1 - s) * val[g["a"]] + q2 * val[g["b"]]
        self.finish(e, "pair paid" if q2 >= q1 - s - .005 else "ended one-sided", pay + sc - c1 - c2 - f1 - f2 - sf)

    def step(self, e, g):
        x, a, b, xi = self.x, g["a"], g["b"], g["xi"]
        M = {m["ticker"]: m for m in x.markets(e)}
        if any(m["status"] not in ("active", "open") for m in M.values()): return self.settle(e, g, M)
        if g["stage"] == "pair": return
        Q = {t: x.quote(t) for t in (a, b)}; bid = {t: Q[t][0] for t in Q}; ask = {t: Q[t][1] for t in Q}
        q1, c1, f1 = self.totals(g["o1"])
        if g["stage"] == "open":
            stale = time.time() - g["t"] > OPEN_WAIT_S or not FAV_LO <= bid[a] <= FAV_HI or os.path.exists(STOPFILE)
            if q1 < SIZE - .005 and (q1 > 0 or stale or not x.get(g["cur"])[0] or bid[a] > g["px"] + .0051):
                if not self.pull(g, a): return            # not cancelled yet: look again next pass
                q1, c1, f1 = self.totals(g["o1"])
                if q1 <= 0:
                    if not stale and FAV_LO <= bid[a] <= FAV_HI:       # follow the favourite's price
                        oid = x.order(a, "bid", SIZE, bid[a], xi, True)
                        if oid: g["o1"].append(oid); g["cur"], g["px"] = oid, bid[a]; self.save(); return
                    self.G.pop(e); self.save(); log(f"{g['names']}: favourite did not fill, moving on"); return
            if q1 <= 0: return
            g["stage"], g["cur"] = "hedge", None; self.save(); use_one(); log(f"{g['names']}: bought {q1:g} {g['na']} at {100*c1/q1:.0f}c")
        q2, c2, f2 = self.totals(g["o2"]); s, sc, sf = self.totals(g["sells"]); need = round(q1 - s - q2, 2)
        if need <= .005: return self.done(e, g, q1, c1, f1, q2, c2, f2, s, sc, sf)
        avg = c1 / q1; target = cents(g.get("top", PAIR_MAX) - avg)
        if bid[a] <= avg - STOP + 1e-9 or g["stage"] == "stop":
            if g["cur"]:
                if not self.pull(g, b): return
                g["cur"] = None; self.save(); q2, c2, f2 = self.totals(g["o2"]); need = round(q1 - s - q2, 2)
                if need <= .005: return self.done(e, g, q1, c1, f1, q2, c2, f2, s, sc, sf)
            if g["stage"] != "stop": g["stage"] = "stop"; self.save(); log(f"{g['names']}: {g['na']} fell to {100*bid[a]:.0f}c (paid {100*avg:.0f}c), selling")
            if bid[a] < .01: return
            oid = x.order(a, "ask", need, max(.01, round(bid[a] - .02, 2)), xi, False)
            if oid: g["sells"].append(oid); self.save()
            return
        if ask[b] and ask[b] + taker_fee(ask[b]) <= target + 1e-9: px, rests = ask[b], False      # already cheap enough: take it
        else: px, rests = min(target, round(ask[b] - .01, 2)) if ask[b] else target, True
        if px < .01: return
        if g["cur"]:
            if rests and abs(px - g["px2"]) < .005 and x.get(g["cur"])[0]: return
            if not self.pull(g, b): return
            g["cur"] = None; self.save(); q2 = self.totals(g["o2"])[0]; need = round(q1 - s - q2, 2)
            if need <= .005: return                          # it filled while we were cancelling
        oid = x.order(b, "bid", need, px, xi, rests)
        if oid:
            g["o2"].append(oid); g["cur"], g["px2"] = (oid if rests else None), px; self.save()
            log(f"{g['names']}: {'waiting bid on' if rests else 'buying'} {g['nb']} at {100*px:.0f}c (pair {100*(avg+px):.0f}c)")

    def done(self, e, g, q1, c1, f1, q2, c2, f2, s, sc, sf):
        if q2 <= .005: return self.finish(e, "sold, second side never filled", sc - c1 - f1 - sf)
        g["stage"] = "pair"; self.save()
        log(f"{g['names']}: PAIR {q2:g} each for {100*(c1/q1 + c2/q2):.0f}c -> {100*(q2 + sc - c1 - c2 - f1 - f2 - sf):+.1f}c whoever wins")

    def loop(self):
        for e in list(self.G):
            try: self.step(e, self.G[e])
            except Exception as ex: log(f"error {e}: {str(ex)[:140]}")
        waiting = sum(g["stage"] != "pair" for g in self.G.values()); pnl = sum(float(y["pnl"]) for y in results())
        block = "stop file" if os.path.exists(STOPFILE) else "loss limit" if pnl <= -LOSS_LIMIT else "no more pairs allowed" if pairs_left() <= 0 else ""
        msg = f"{len(self.G)} games open, {waiting} waiting on a side, result {100*pnl:+.1f}c" + (f", no new games: {block}" if block else "")
        if msg != self.said: self.said = msg; log(msg)
        if time.time() - self.look < 12: return
        self.look = time.time()
        for e in list(self.cands):
            if block or waiting >= MAX_OPEN or sum(g["stage"] == "open" for g in self.G.values()) >= pairs_left(): break
            if e in self.used: continue
            try: self.try_open(e)
            except Exception as ex: log(f"error opening {e}: {str(ex)[:140]}")
            waiting = sum(g["stage"] != "pair" for g in self.G.values())

def scan(bot):
    """live games with a score feed and enough volume, refreshed all the time"""
    while True:
        try:
            out = subprocess.run([sys.executable, "-W", "ignore", "late_pick.py"], capture_output=True, text=True, timeout=300)
            bot.cands = out.stdout.split()
            if out.returncode: log("game search failed: " + out.stderr[-120:])
        except Exception as ex: log(f"game search error {str(ex)[:120]}")
        time.sleep(60)

if __name__ == "__main__":
    if REPORT:
        R = results(); print(len(R), "finished,", sum(float(y["pnl"]) > 0 for y in R), "made money, total", f"{100*sum(float(y['pnl']) for y in R):+.1f}c")
        for g in (json.load(open(STATE)) if os.path.exists(STATE) else {}).values(): print(" ", g["stage"], g["names"], f"{100*g['px']:.0f}c")
        sys.exit()
    bot = Bot(Exchange()); log(f"LIVE: pairs at {100*PAIR_MAX:.0f}c or less, {SIZE:g} a side, max {MAX_OPEN} waiting, sell on a {100*STOP:.0f}c drop, loss limit ${LOSS_LIMIT:.2f}")
    threading.Thread(target=scan, args=(bot,), daemon=True).start()
    while True:
        try: bot.loop()
        except Exception as ex: log(f"error {str(ex)[:140]}")
        time.sleep(1 if any(g["stage"] in ("hedge", "stop") for g in bot.G.values()) else 3)       # faster while one side is waiting
