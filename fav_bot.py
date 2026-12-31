"""Big-favorite bot. --live = real money.

Rule (from the backtest on ~7,650 college basketball games, 2025-11 to 2026-12): once a game is under way, in its first 20 minutes, the first time a team's
price is 93-98c, buy YES on that team one minute later and hold to the end. Unseen games: 96.0% won at an average price of 94.6c, about +1c a contract after fees.
No stop-loss: in the backtest every stop turned the rule into a loser. The loss is kept small by size instead: MAX_LOSS dollars a game.
Under way = past the scheduled start and the price moved more than 5c in total within 10 minutes (seen from past prices only, same as the backtest).
Limits: one buy per game, MAX_GAMES open, no new buys at -LOSS_LIMIT. data/fav_stop = no new buys, data/fav_off = bot stays off.
usage: python3 fav_bot.py --live | --report
"""
import collections, csv, datetime as dt, math, os, sys, time, uuid
from concurrent.futures import ThreadPoolExecutor
LIVE = "--live" in sys.argv; REPORT = "--report" in sys.argv; sys.argv = sys.argv[:1]
import requests
import pair98 as p98
from odds_live import add, log, rows

LEAGUES = {"KXNCAAMBGAME": (1, 20)}            # league: minutes under way in which to buy
LO, HI, SPREAD, SLIP = 0.93, 0.985, 0.02, 0.02
MAX_LOSS, MAX_GAMES, LOSS_LIMIT = 0.295, 12, 1.00
BUYS, ENDS, STOPFILE = "data/fav_live.csv", "data/fav_ends.csv", "data/fav_stop"
ts = lambda s: dt.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
game = lambda t: t.split("-")[1]

def signal(Q, start, now, win):
    """Q = [(minute end, bid, ask)] of finished minutes, one market, oldest first. -> (minute, 'YES'/'NO', ask) of the first signal, or None. Uses nothing after that minute."""
    g = {round(t / 60): (b, a) for t, b, a in Q}
    if not g: return None
    M = []; last = None; since = 0; live = False
    for k in range(min(g), int(now // 60) + 1):    # quiet minutes keep the last price
        last = g.get(k, last); b, a = last; M.append((a + b) / 2); W = M[-11:]
        live = live or sum(abs(x - y) for x, y in zip(W[1:], W)) > 0.05; since += live
        if since > win[1]: return None
        if since >= win[0] and k * 60 >= start and a - b <= SPREAD + 1e-6:
            for s, p in (("YES", a), ("NO", 1 - b)):
                if LO - 1e-6 <= p < HI - 1e-6: return k, s, round(p, 4)
    return None

class Exchange(p98.Exchange):
    def buy(self, t, n, px, xi):
        """buy YES right now, at px or better; whatever does not fill at once is cancelled -> order id"""
        if not self.fund(xi, px * n + 0.03): return None
        body = {"ticker": t, "client_order_id": "fav-" + str(uuid.uuid4()), "side": "bid", "count": f"{n:.2f}", "price": f"{px:.4f}", "time_in_force": "immediate_or_cancel",
                "self_trade_prevention_type": "taker_at_cross", "exchange_index": xi}
        try: st, d = self.send("POST", "/portfolio/events/orders", body)
        except requests.RequestException as ex:
            log(f"  order reply lost ({str(ex)[:60]}), looking it up"); time.sleep(3)
            return next((z["order_id"] for z in self.r._get("/portfolio/orders", {"ticker": t, "limit": 50}).get("orders", []) if z.get("client_order_id") == body["client_order_id"]), None)
        return d.get("order_id") if st < 300 else None
    def info(self, oid):
        for i in range(8):
            try: return self.get(oid)
            except Exception:
                if i == 7: raise
                time.sleep(0.5)
    def held(self): return {p["ticker"]: float(p["position_fp"]) for p in self.r._get("/portfolio/positions", {"count_filter": "position", "limit": 200}).get("market_positions", []) if float(p["position_fp"])}
    def ours(self): return [z for z in self.r._get("/portfolio/orders", {"limit": 200}).get("orders", []) if (z.get("client_order_id") or "").startswith("fav-") and float(z["fill_count_fp"]) > 0]

class Bot:
    def __init__(self, x): self.x, self.E, self.done, self.wait, self.t_list, self.pool, self.seen = x, {}, set(), {}, 0, ThreadPoolExecutor(6), 0
    def pnl(self): return sum(float(y["pnl"]) for y in rows(ENDS))
    def open(self): Z = {y["ticker"] for y in rows(ENDS)}; return [y for y in rows(BUYS) if y["ticker"] not in Z]
    def sync(self):
        """fills that were not written down because the program died"""
        have = {y["order"] for y in rows(BUYS)}
        for z in self.x.ours():
            if z["order_id"] not in have: self.book(z["ticker"], z["ticker"], z["order_id"])
        self.done |= {game(y["ticker"]) for y in rows(BUYS)}
    def book(self, t, what, oid):
        _, n, d, f = self.x.info(oid)
        if n <= 0: log(f"no fill on {what}, the price was gone"); return 0
        add(BUYS, dict(at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), ticker=t, n=n, cost=round(d + f, 4), order=oid, what=what)); log(f"BOUGHT {n:g} YES {what} at {100*d/n:.1f}c, ${d+f:.2f} with fees"); return n
    def list(self, now):
        E = {}
        for s in LEAGUES:
            c = ""
            while True:
                d = self.x.r._get("/markets", {"series_ticker": s, "status": "open", "limit": 1000, **({"cursor": c} if c else {})})
                for m in d["markets"]:
                    if m.get("expected_expiration_time") and -240 < (now - ts(m["expected_expiration_time"]) + 10800) / 60 < 200: E.setdefault(m["event_ticker"], []).append(m)
                c = d.get("cursor")
                if not c: break
        self.E = {e: sorted(M, key=lambda m: m["ticker"]) for e, M in E.items() if len(M) == 2}
    def candles(self, m, now):
        C = self.x.r._get(f"/series/{m['ticker'].split('-')[0]}/markets/{m['ticker']}/candlesticks", {"start_ts": int(now) - 5 * 3600, "end_ts": int(now) + 60, "period_interval": 1})["candlesticks"]
        return [(c["end_period_ts"], float(c["yes_bid"]["close_dollars"]), float(c["yes_ask"]["close_dollars"])) for c in C if c["end_period_ts"] <= now and c.get("yes_bid", {}).get("close_dollars") and c.get("yes_ask", {}).get("close_dollars")]
    def look(self, e, now):
        M = self.E[e]; start = ts(M[0]["expected_expiration_time"]) - 10800
        if now < start or game(e) in self.done: return
        z = signal(self.candles(M[0], now), start, now, LEAGUES[M[0]["ticker"].split("-")[0]])
        if not z: return
        age = now / 60 - z[0]
        if age > 3: self.done.add(game(e)); log(f"{e}: the signal was {age:.0f} minutes ago, too late, skipped"); return
        if age < 1: return                           # the backtest buys one minute after the signal
        m = M[0] if z[1] == "YES" else M[1]; t = m["ticker"]; self.done.add(game(e)); H = self.x.held()
        if any(game(k) == game(t) for k in H if "-" in k): log(f"{e}: you already have something in this game, skipped"); return
        if os.path.exists(STOPFILE) or self.pnl() <= -LOSS_LIMIT or len(self.open()) >= MAX_GAMES: log(f"{e}: signal, but not buying (stopped, loss limit or too many open)"); return
        b, a = self.x.quote(t); lim = min(round(z[2] + SLIP, 2), 0.99)
        if not a or a > lim + 1e-6 or a - b > 0.0401: log(f"{e}: price moved from {100*z[2]:.0f}c to {100*(a or 0):.0f}c, skipped"); return
        n = math.floor(100 * MAX_LOSS / (lim + 0.07 * lim * (1 - lim))) / 100; oid = self.x.buy(t, n, lim, int(m.get("exchange_index") or 0))
        if oid: self.book(t, f"{m['yes_sub_title']} ({e.split('-')[1]})", oid)
        else: log(f"{e}: Kalshi did not take the order")
    def results(self):
        for y in self.open():
            m = self.x.r._get("/markets/" + y["ticker"], {})["market"]
            if m["status"] not in ("finalized", "settled"): continue
            v = float(m.get("settlement_value_dollars") or (m.get("result") == "yes")); p = float(y["n"]) * v - float(y["cost"])
            add(ENDS, dict(at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), ticker=y["ticker"], pnl=round(p, 4), what=y["what"])); log(f"RESULT {y['what']}: {'WON' if v > .5 else 'LOST'} {100*p:+.1f}c, total {100*self.pnl():+.1f}c")
    def safe(self, f, *a):
        try: f(*a)
        except Exception as ex: log(f"error {f.__name__} {type(ex).__name__} {str(ex)[:120]}")

def report():
    E = {y["ticker"]: float(y["pnl"]) for y in rows(ENDS)}; B = rows(BUYS); print(f"FAVORITES bot REAL MONEY: {len(B)} buys, {len(E)} finished ({sum(v > 0 for v in E.values())} won), total {100*sum(E.values()):+.1f}c")
    for y in B[-15:]: print(f"  {y['at'][5:16]} {float(y['n']):g} YES {y['what']} for {100*float(y['cost']):.1f}c -> " + (f"{100*E[y['ticker']]:+.1f}c" if y["ticker"] in E else "open"))

if __name__ == "__main__":
    if REPORT: report(); sys.exit()
    if not LIVE: sys.exit("use --live or --report")
    b = Bot(Exchange()); b.sync(); log(f"LIVE favorites bot: 93-98c favorites, first minutes of play, at most {100*MAX_LOSS:.0f}c a game, {MAX_GAMES} games open, stops at -${LOSS_LIMIT:.0f}; leagues {LEAGUES}"); say = 0
    while True:
        now = time.time()
        if now - b.t_list > 300: b.safe(b.list, now); b.safe(b.sync); b.t_list = now
        list(b.pool.map(lambda e: b.safe(b.look, e, now), list(b.E))); b.safe(b.results)
        if now - say > 600: say = now; L = [e for e, M in b.E.items() if 0 <= now - ts(M[0]["expected_expiration_time"]) + 10800 < 9000]; log(f"{len(L)} games on, {len(b.open())} bets open, total {100*b.pnl():+.1f}c")
        time.sleep(max(1, 20 - (time.time() - now)))
