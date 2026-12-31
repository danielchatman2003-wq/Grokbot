"""Kalshi KXBTC15M selective-value bot. 1 contract, one entry per window, never both sides, no re-entry.

fair Yes = 0.7 * Phi(z) * 100 + 0.3 * market mid,  z = (BRTI + drift_adj - strike) / denom
  sigma = max(sigma60_10m, sigma60), drift_adj = 0.5 * clamp(BRTI - avg60, -sigma, +sigma)
  denom = sigma * sqrt(max(secs_left - 40, 1) / 20)
  sigma60 = standard deviation of (average of the next 60 BRTI prints - BRTI now), over the trailing hour (10m: ten
  minutes). That is what the /20 needs: for a random walk with variance v per second this move has variance 20v, and
  the settlement average is (secs_left - 40)v away.
BRTI is CF Benchmarks' own index, from Kalshi's websocket (history from Kalshi's REST passthrough).

STOP_TRADING (file next to this one): while it exists no real order is placed. Any error, rejected order, unknown
fill, or a start that isn't flat creates it, and the bot ends. Only a person's go-ahead should remove it.
Not restarted automatically, on purpose.
usage: python3 btc_value.py --live | --paper      add --report for results
"""
import asyncio, csv, json, math, os, subprocess, sys, threading, time, uuid
import numpy as np
import requests
from brti_feeds import iso_ts, run_brti
from kalshi_client import KalshiREST, REST_BASE, API_PREFIX, signed_headers

HERE = os.path.dirname(os.path.abspath(__file__))
STOP = os.path.join(HERE, "STOP_TRADING")
SIZE, EDGE, CONVERGE = 1.0, 3.0, 0.5
MIN_LEFT, MAX_LEFT, FAIR_LO, FAIR_HI = 300, 840, 10.0, 90.0
FILL_WAIT, MIN_HOLD, STALE, HARD_STOP = 5, 60, 15, -20.0
SESSION_STOP, CASH_FLOOR = -3.00, 2.00
TAG = "btcv-"
EPS = 1e-9

def log(s): print(time.strftime("%m-%d %H:%M:%S ", time.gmtime()) + s, flush=True)
def phi(z): return 0.5 * (1 + math.erf(z / math.sqrt(2)))
def fee_c(p_c): p = p_c / 100; return 7 * p * (1 - p)          # taker fee, cents per contract
def cc(x): return "--" if x is None else f"{x:.1f}c"

class Halt(Exception):
    """Re-arm STOP_TRADING, stop and report."""

def fair_value(brti, avg60, s1h, s10m, strike, left, mid_c):
    sigma = max(s10m, s1h)
    drift = brti - avg60
    adj = 0.5 * max(-sigma, min(sigma, drift))
    denom = sigma * math.sqrt(max(left - 40, 1) / 20)
    raw = 100 * phi((brti + adj - strike) / denom)
    return {"raw": raw, "fair": 0.7 * raw + 0.3 * mid_c, "sigma": sigma, "drift": drift}

class Feed:
    """BRTI prints, one per second, for the last hour, plus the newest value."""
    def __init__(self): self.P, self.live, self.ts, self.connected_at, self.lock, self.cache = {}, None, 0.0, 0.0, threading.Lock(), (None, None)
    def put(self, ms, v):
        with self.lock:
            if ms / 1000 >= self.ts: self.live, self.ts = v, ms / 1000
            if ms % 1000 == 0:
                self.P[ms // 1000] = v
                if len(self.P) > 4200:
                    for k in sorted(self.P)[:-3700]: del self.P[k]
    def on_message(self, m):
        b = m.get("msg", {})
        if m.get("type") == "cfbenchmarks_value_5hz": self.put(int(b["source_ts_ms"]), float(b["value_usd"]))
        elif m.get("type") == "cfbenchmarks_value": d = json.loads(b["data"]); self.put(int(d["time"]), float(d["value"]))
        elif m.get("type") == "error": log(f"BRTI feed error message: {str(m)[:150]}")
    def backfill(self, payload):
        for x in payload: self.put(int(x["time"]), float(x["value"]))
    def age(self, now): return now - self.ts
    def stats(self):
        """(BRTI, avg60, sigma60, sigma60_10m) or None while the history has holes"""
        with self.lock:
            if not self.P: return None
            T = max(self.P)
            if self.cache[0] != T:
                a = np.array([self.P.get(t, np.nan) for t in range(T - 3599, T + 1)]); ok = ~np.isnan(a); out = None
                if ok.sum() >= 3540 and ok[-600:].sum() >= 590 and ok[-60:].sum() >= 58:
                    a = np.interp(np.arange(3600), np.flatnonzero(ok), a[ok])
                    c = np.concatenate([[0], np.cumsum(a - a[0])]) ; nxt = (c[61:] - c[1:-60]) / 60 + a[0]
                    d = nxt - a[:-60]                                  # average of the next 60 prints minus this print
                    out = (a[-60:].mean(), float(d.std()), float(d[-540:].std()))
                self.cache = (T, out)
            s = self.cache[1]
            return (self.live, *s) if s and s[1] > 0 else None

class Exchange:
    """Real Kalshi account."""
    def __init__(self): self.r = KalshiREST()
    def get(self, path, q=None):
        for i in range(4):
            try: return self.r._get(path, q or {})
            except requests.RequestException:
                if i == 3: raise
                time.sleep(0.4 * (i + 1))
    def send(self, method, path, body=None, params=None):
        P = API_PREFIX + path
        x = requests.request(method, REST_BASE + P, json=body, params=params, timeout=10,
                             headers=signed_headers(self.r.key_id, self.r.key, method, P))
        try: d = x.json()
        except ValueError: d = {"raw": x.text[:200]}
        return x.status_code, d
    def history(self): return self.get("/cfbenchmarks/values", {"id": "BRTI"})["data"]["payload"]
    def market(self): return self.r.current_btc15_market()
    def result(self, t): return self.get(f"/markets/{t}")["market"].get("result") or None
    def quote(self, t):
        b = self.r.top_of_book(t); f = lambda v: None if v is None else round(100 * v, 2)
        return f(b["yes_bid"]), f(b["yes_ask"])
    def cash(self): return float(self.get("/portfolio/balance")["balance_dollars"])
    def positions(self):
        return {p["ticker"]: float(p["position_fp"]) for p in self.get("/portfolio/positions", {"count_filter": "position"})["market_positions"]
                if abs(float(p["position_fp"])) > EPS}
    def resting(self): return self.get("/portfolio/orders", {"status": "resting", "limit": 200})["orders"]
    def orders_since(self, ts): return [o for o in self.get("/portfolio/orders", {"limit": 50})["orders"] if iso_ts(o["created_time"]) > ts]
    def fund(self, xi, need):
        """Cash sits in a separate pocket per Kalshi exchange: move what this order needs into this market's pocket."""
        bal = {y["exchange_index"]: float(y["balance"]) for y in self.get("/portfolio/balance")["balance_breakdown"]}
        if xi < 0 or bal.get(xi, 0) >= need: return
        src = max((k for k in bal if k != xi), key=lambda k: bal[k]); amt = round(need - bal.get(xi, 0) + 0.05, 2)
        if bal[src] < amt: raise Halt(f"not enough cash for ${need:.2f}")
        st, d = self.send("POST", "/portfolio/intra_exchange_instance_transfer",
                          {"client_transfer_id": str(uuid.uuid4()), "source": "event_contract", "destination": "event_contract",
                           "amount": int(round(amt * 10000)), "source_exchange_shard": src, "destination_exchange_shard": xi})
        if st >= 300: raise Halt(f"moving cash to the BTC market was rejected ({st} {str(d)[:120]})")
    def place(self, body):
        return self.send("POST", "/portfolio/events/orders", body)
    def cancel(self, oid, t, xi): return self.send("DELETE", f"/portfolio/events/orders/{oid}", params={"market_ticker": t, "exchange_index": xi})[0]
    def order(self, oid, cid, t):
        """the order's own record, or None while Kalshi doesn't show it yet"""
        return next((o for o in self.get("/portfolio/orders", {"ticker": t, "limit": 50})["orders"]
                     if (oid and o["order_id"] == oid) or o.get("client_order_id") == cid), None)
    def fills(self, oid): return self.get("/portfolio/fills", {"order_id": oid, "limit": 100}).get("fills", [])
    def others(self):
        out = subprocess.run(["ps", "-eo", "args"], capture_output=True, text=True).stdout
        return [l[:80] for l in out.splitlines() if "python" in l.split(" ")[0] and "btc_value.py" not in l and "--report" not in l
                and any(k in l for k in ("_bot.py", "odds_ws.py", "pair98.py", "live_mm.py", "_mm.py", "nba_fv_live.py"))]
    def sleep(self, s): time.sleep(s)
    def now(self): return time.time()

class Paper(Exchange):
    """Same prices, made-up fills at the quoted price. Sends nothing to Kalshi."""
    def __init__(self): super().__init__(); self.O, self.pos, self.money = {}, {}, 10.0
    def cash(self): return self.money
    def positions(self): return {k: v for k, v in self.pos.items() if abs(v) > EPS}
    def resting(self): return []
    def orders_since(self, ts): return []
    def others(self): return []
    def fund(self, xi, need): pass
    def cancel(self, oid, t, xi): return 200
    def order(self, oid, cid, t): return self.O.get(oid)
    def fills(self, oid): return self.O[oid]["f"]
    def place(self, b):
        yb, ya = self.quote(b["ticker"]); L = 100 * float(b["price"]); n = float(b["count"]); buy = b["side"] == "bid"
        px = ya if buy else yb; ok = px is not None and (px <= L + 1e-6 if buy else px >= L - 1e-6); oid = str(uuid.uuid4())
        if ok:
            self.pos[b["ticker"]] = self.pos.get(b["ticker"], 0) + (n if buy else -n)
        self.O[oid] = {"order_id": oid, "status": "executed" if ok else "canceled", "fill_count_fp": n if ok else 0, "maker_fees_dollars": 0,
                       "taker_fees_dollars": n * fee_c(px) / 100 if ok else 0, "f": [{"count_fp": n, "yes_price_dollars": px / 100}] if ok else []}
        return 201, {"order_id": oid}

class Bot:
    def __init__(self, x, feed, live, base):
        self.x, self.feed, self.live = x, feed, live
        self.state, self.csv = base + "_state.json", base + ".csv"
        self.s = json.load(open(self.state)) if os.path.exists(self.state) else {"session_pnl": 0.0, "held": None, "done": []}
        self.t0, self.m, self.reported, self.said, self.filled_at, self.last_status = x.now(), None, set(), None, 0.0, 0
        self.traded = {}
    def save(self):
        with open(self.state + ".tmp", "w") as f: json.dump(self.s, f)
        os.replace(self.state + ".tmp", self.state)
    def row(self, d):
        new = not os.path.exists(self.csv)
        with open(self.csv, "a", newline="") as f:
            w = csv.DictWriter(f, ["time", "ticker", "action", "side", "n", "price_c", "fair", "bid", "ask", "edge", "left", "strike", "brti", "sigma",
                                   "fee_c", "reason", "pnl_c"], restval="")
            if new: w.writeheader()
            w.writerow(d)

    # ---- safety
    def reconcile(self):
        """Kalshi's own record before anything is placed."""
        P, R, O = self.x.positions(), self.x.resting(), self.x.others()
        if O: raise Halt(f"another trading program is running here: {O}")
        if P or R: raise Halt(f"the account is not flat at start: positions {P}, open orders {len(R)}")
        if self.s["held"]: raise Halt(f"the bot's record shows a position Kalshi doesn't: {self.s['held']}")
    def alone(self):
        """Before every entry: flat, nothing waiting, and nobody else has placed an order since we started."""
        P, R = self.x.positions(), self.x.resting()
        if P and not R and set(P) <= set(self.s["done"]): return False         # last window's trade, not cleared by Kalshi yet
        if P or R: raise Halt(f"not flat before an entry: positions {P}, open orders {len(R)}")
        F = [o for o in self.x.orders_since(self.t0) if not (o.get("client_order_id") or "").startswith(TAG)]
        if F: raise Halt(f"something else placed an order on this account: {F[0]['ticker']} at {F[0]['created_time'][:19]}")
        if self.s["session_pnl"] <= SESSION_STOP: raise Halt(f"session stop: realized {self.s['session_pnl']:+.4f} dollars")
        c = self.x.cash()
        if c < CASH_FLOOR: raise Halt(f"cash ${c:.2f} is below ${CASH_FLOOR:.2f}")
        return True

    # ---- orders
    def send(self, t, xi, buy_yes, n, px_c, entry):
        """Send one order, return (contracts filled, average YES price in cents, exact fee in cents). Anything unclear -> Halt."""
        cid = TAG + str(uuid.uuid4())
        b = {"ticker": t, "client_order_id": cid, "side": "bid" if buy_yes else "ask", "count": f"{n:.2f}", "price": f"{px_c / 100:.4f}",
             "self_trade_prevention_type": "taker_at_cross", "exchange_index": xi, "time_in_force": "good_till_canceled" if entry else "immediate_or_cancel"}
        if entry: b["expiration_time"] = int(self.x.now()) + FILL_WAIT + 5       # backstop: dies by itself even if we can't cancel it
        else: b["reduce_only"] = True
        try: st, d = self.x.place(b)
        except Exception as e: raise Halt(f"unknown fill state: no answer to an order in {t} ({type(e).__name__})")
        if st >= 500: raise Halt(f"unknown fill state: Kalshi answered {st} to an order in {t}")
        if st >= 300: raise Halt(f"order rejected in {t}: {st} {str(d)[:160]}")
        oid = d.get("order_id") or (d.get("order") or {}).get("order_id")
        t1, o, cancelled = self.x.now(), None, not entry
        while True:
            o = self.x.order(oid, cid, t) or o
            if o and o["status"] != "resting": break
            w = self.x.now() - t1
            if not cancelled and w >= FILL_WAIT: self.x.cancel(oid, t, xi); cancelled = True
            if w > FILL_WAIT + 8: raise Halt(f"unknown fill state: order {oid} in {t} never showed as finished")
            self.x.sleep(0.3)
        k = float(o["fill_count_fp"] or 0)
        if k <= EPS: return 0.0, None, 0.0
        for _ in range(12):
            F = self.x.fills(o["order_id"])
            if abs(sum(float(f["count_fp"]) for f in F) - k) < 0.005: break
            self.x.sleep(0.4)
        else: raise Halt(f"unknown fill state: fills of order {oid} in {t} don't add up")
        px = 100 * sum(float(f["count_fp"]) * float(f["yes_price_dollars"]) for f in F) / k
        return k, px, 100 * (float(o["taker_fees_dollars"] or 0) + float(o["maker_fees_dollars"] or 0))

    def look(self, t, K, close):
        now = self.x.now(); bid, ask = self.x.quote(t); left = close - now; st = self.feed.stats(); fresh = self.feed.age(now) <= STALE
        v = {"bid": bid, "ask": ask, "left": left, "K": K, "fresh": fresh, "fair": None, "edge": None, "brti": self.feed.live, "sigma": None}
        if st and fresh and bid is not None and ask is not None:
            v.update(fair_value(*st, K, left, (bid + ask) / 2)); v["edge"] = v["fair"] - (bid + ask) / 2
        return v
    def facts(self, v):
        f = lambda x, s: "n/a" if x is None else format(x, s)
        return (f"fair Yes {f(v['fair'], '.1f')}c | market {cc(v['bid'])}/{cc(v['ask'])} | edge {f(v['edge'], '+.1f')}c | {v['left']:.0f}s left | "
                f"strike {v['K']:,.2f} | BRTI {f(v['brti'], ',.2f')} | sigma {f(v['sigma'], '.2f')}")
    def rec(self, t, action, side, n, price, fee, v, reason="", pnl=""):
        r = lambda x: "" if x is None else round(x, 3)
        self.row({"time": time.strftime("%m-%dT%H:%M:%S", time.gmtime(self.x.now())), "ticker": t, "action": action, "side": side, "n": round(n, 2), "price_c": round(price, 3),
                  "fair": r(v.get("fair")), "bid": r(v.get("bid")), "ask": r(v.get("ask")), "edge": r(v.get("edge")), "left": r(v.get("left")), "strike": r(v.get("K")),
                  "brti": r(v.get("brti")), "sigma": r(v.get("sigma")), "fee_c": round(fee, 4), "reason": reason, "pnl_c": pnl if pnl == "" else round(pnl, 4)})

    # ---- the rules
    def wants(self, v):
        if v["edge"] is None or not MIN_LEFT < v["left"] <= MAX_LEFT or not FAIR_LO <= v["fair"] <= FAIR_HI: return None
        return "YES" if v["edge"] >= EDGE - EPS else "NO" if v["edge"] <= -EDGE + EPS else None
    def enter(self, m, v):
        t, K, close = m["ticker"], float(m["floor_strike"]), iso_ts(m["close_time"]); xi = int(m.get("exchange_index") or -1)
        if not self.alone(): return
        self.x.fund(xi, SIZE * 1.0 + 0.05)
        v = self.look(t, K, close); side = self.wants(v)                    # the price again, right before sending
        if not side: return
        yes = side == "YES"; self.s["done"] = (self.s["done"] + [t])[-20:]; self.save()        # one entry per window, whatever happens next
        n, px, fee = self.send(t, xi, yes, SIZE, v["ask"] if yes else v["bid"], True)
        if n <= EPS: self.traded[t] = "entry not filled in 5 seconds, skipped"; log(f"NOFILL {t} {side}: not filled in {FILL_WAIT} seconds, cancelled, window skipped | {self.facts(v)}"); return
        cost = px if yes else 100 - px
        self.s["held"] = {"t": t, "side": side, "n": n, "cost": cost, "fee": fee, "at": self.x.now(), "K": K, "close": close, "xi": xi}; self.save()
        log(f"ENTRY {t} {side} {n:g} at {cost:.1f}c | {self.facts(v)} | exact fee {fee:.3f}c")
        self.rec(t, "ENTRY", side, n, cost, fee, v)
    def why_exit(self, h, v):
        if self.x.now() - h["at"] < MIN_HOLD or v["left"] < 2: return None
        yes = h["side"] == "YES"; out = v["bid"] if yes else (None if v["ask"] is None else 100 - v["ask"])
        if out is None or out <= 0: return None                                       # nobody to sell to
        if not v["fresh"]: return "BRTI feed stale"
        if v["edge"] is not None:
            if abs(v["edge"]) <= CONVERGE + EPS: return "converged"
            if (v["edge"] <= -EDGE + EPS) if yes else (v["edge"] >= EDGE - EPS): return "edge flipped"
        if out - h["cost"] - h["fee"] / h["n"] - fee_c(out) <= HARD_STOP + EPS: return "hard stop"
    def book(self, h, pnl): self.s["session_pnl"] = round(self.s["session_pnl"] + pnl / 100, 6)
    def manage(self, h):
        if self.x.now() >= h["close"]:
            res = self.x.result(h["t"])
            if res not in ("yes", "no"):
                if self.x.now() > h["close"] + 900: raise Halt(f"{h['t']} has no result 15 minutes after its close")
                return self.x.sleep(2)
            pay = 100.0 if (res == "yes") == (h["side"] == "YES") else 0.0; pnl = h["n"] * (pay - h["cost"]) - h["fee"]
            self.book(h, pnl); self.s["held"] = None; self.save(); self.traded[h["t"]] = f"{h['side']} held to settlement {pnl:+.2f}c"
            if isinstance(self.x, Paper): self.x.money += pnl / 100; self.x.pos.pop(h["t"], None)
            log(f"EXIT {h['t']} {h['side']} {h['n']:g} at {pay:.0f}c | reason held to settlement ({res.upper()}) | strike {h['K']:,.2f} | exact fee 0c | trade P&L {pnl:+.2f}c")
            return self.rec(h["t"], "EXIT", h["side"], h["n"], pay, 0, {"K": h["K"]}, "settlement", pnl)
        v = self.look(h["t"], h["K"], h["close"]); why = self.why_exit(h, v)
        if not why: return
        yes = h["side"] == "YES"
        lim = (v["bid"] if yes else v["ask"]) if why == "converged" else (1.0 if yes else 99.0)          # the others sell at whatever the market pays
        n, px, fee = self.send(h["t"], h["xi"], not yes, h["n"], lim, False)
        if n <= EPS: return log(f"  exit not filled ({why}), trying again")
        got = px if yes else 100 - px; part = n / h["n"]; pnl = n * (got - h["cost"]) - h["fee"] * part - fee
        log(f"EXIT {h['t']} {h['side']} {n:g} at {got:.1f}c | reason {why} | {self.facts(v)} | exact fee {fee:.3f}c | trade P&L {pnl:+.2f}c")
        self.book(h, pnl); self.rec(h["t"], "EXIT", h["side"], n, got, fee, v, why, pnl); self.traded[h["t"]] = f"{h['side']} {why} {pnl:+.2f}c"
        if isinstance(self.x, Paper): self.x.money += pnl / 100
        h.update(n=round(h["n"] - n, 4), fee=h["fee"] * (1 - part))
        if h["n"] < 0.005: self.s["held"] = None
        self.save()
    def window_report(self, t):
        if t in self.reported: return
        self.reported.add(t)
        log(f"WINDOW {t} over | {self.traded.get(t, 'no trade')} | session realized {100 * self.s['session_pnl']:+.2f}c | cash ${self.x.cash():.2f}")
        if self.s["session_pnl"] <= SESSION_STOP: raise Halt(f"session stop: realized ${self.s['session_pnl']:+.2f}")
        if self.x.cash() < CASH_FLOOR: raise Halt(f"cash is below ${CASH_FLOOR:.2f}")
    def step(self):
        """One look. Returns False when the bot should end."""
        now = self.x.now()
        if self.feed.stats() is None and now - self.filled_at > 20: self.filled_at = now; self.feed.backfill(self.x.history())
        h = self.s["held"]
        if h: self.manage(h); return True
        if self.live and os.path.exists(STOP): log("STOP_TRADING is on: ending, nothing held"); return False
        if self.m and now >= iso_ts(self.m["close_time"]): self.window_report(self.m["ticker"]); self.m = None
        if not self.m:
            self.m = self.x.market()
            if not self.m: return True
        m = self.m; left = iso_ts(m["close_time"]) - now
        if not MIN_LEFT < left <= MAX_LEFT or m["ticker"] in self.s["done"]: return True
        v = self.look(m["ticker"], float(m["floor_strike"]), iso_ts(m["close_time"]))
        if now - self.last_status >= 60: self.last_status = now; log(f"  watching {m['ticker']} | {self.facts(v)}")
        if self.wants(v): self.enter(m, v)
        return True
    def halt(self, why):
        if self.live:
            with open(STOP, "a") as f: f.write(f"armed {time.strftime('%FT%TZ', time.gmtime())}: {why}\n")
        log(f"HALT, STOP_TRADING {'armed' if self.live else 'would be armed (paper)'}: {why} | held {self.s['held']} | session realized {100 * self.s['session_pnl']:+.2f}c")
    def run(self):
        try:
            self.reconcile()
            while self.step(): self.x.sleep(1)
        except Halt as e: self.halt(str(e))
        except BaseException as e: self.halt(f"error {type(e).__name__}: {str(e)[:160]}")

def report(base):
    R = list(csv.DictReader(open(base + ".csv"))) if os.path.exists(base + ".csv") else []
    X = [r for r in R if r["action"] == "EXIT"]; print(f"{len(X)} exits, {sum(float(r['pnl_c']) > 0 for r in X)} made money, total {sum(float(r['pnl_c']) for r in X):+.2f}c after fees")
    for r in R[-20:]: print("  ", r["time"], r["ticker"][-15:], r["action"], r["side"], r["price_c"], "fee", r["fee_c"], r["reason"], r["pnl_c"])

if __name__ == "__main__":
    live = "--live" in sys.argv
    if live == ("--paper" in sys.argv): sys.exit("choose --live or --paper")
    base = os.path.join(HERE, "data", "btcv_live" if live else "btcv_paper")
    if "--report" in sys.argv: report(base); sys.exit()
    if live and os.path.exists(STOP): sys.exit("STOP_TRADING is on: not starting. " + open(STOP).read().strip()[-300:])
    x, feed = (Exchange() if live else Paper()), Feed()
    threading.Thread(target=lambda: asyncio.run(run_brti(x.r, feed)), daemon=True).start()
    log(f"BTC value bot starting, {'LIVE real money' if live else 'PAPER, no orders'}, {SIZE:g} contract, one entry per window")
    Bot(x, feed, live, base).run()
