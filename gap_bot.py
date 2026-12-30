"""Live mispricing bot: buy a live winner, spread or total that is cheap against the devigged sportsbooks, then leave a SELL LIMIT just under what
they say it is worth. --live = real money.

Spot:  one odds websocket per sport (every price change, no credits) against Kalshi's own live
       price stream (its market LIST can be 17+ seconds old, so that is only used to find the games).
Check: the price must not have DROPPED more than 1c in the last STEADY_S: books often arrive later than Kalshi, and a late book looks like a gap.
       Then the odds API is asked for prices really read from the books in the last CHECK_AGE seconds: BOOKS or more independent books on the exact
       line, middle one EDGE and every one FLOOR above Kalshi's ask + fee, and the books that moved to another number must not point the other way.
Buy:   1 contract, right away, never above the price that was checked.
Sell:  limit order UNDER under the books' price, never under cost + PROFIT after fees; it moves when the books move.
Out:   when the books change against us: their price is at or under our cost, or most of them moved their number past our line. Prices really read
       from the books must agree, then sell right away; if Kalshi pays over GIVE less than the books, the sell limit goes under the books instead.
       Backstop: if Kalshi has fallen STOP under our cost and stayed there for STEADY_S, sell right away. Otherwise hold to the end.
Partial fills: every order is added up; the bet is only closed when the whole amount is gone, the rest stays managed.
Limits: one position per game, MAX_RISK in open bets, LOSS_LIMIT. data/gap_stop blocks new buys; open bets are still managed.
usage: python3 gap_bot.py [--live] | --report [--live]
"""
import collections, datetime as dt, json, math, os, statistics as S, sys, threading, time, urllib.parse, uuid
import odds_live as o                                    # reads --live / --report from the command line
_a = sys.argv; sys.argv = ["x"]
import mispricing as M
sys.argv = _a
import odds_ws as w
import requests
from odds_live import add, fee, log, rows

EDGE, EDGE_FREE, FLOOR, BOOKS, CHECK_AGE, STEADY_S = 0.025, 0.02, 0.01, 2, 20, 30       # EDGE_FREE: leagues where a waiting sale pays no fee
GIVE, SLIP, UNDER, PROFIT, STOP, WS_AGE, AGAIN_S, MAX_RISK, LOSS_LIMIT = 0.02, 0.02, 0.01, 0.01, 0.08, 90, 60, 4.00, 2.00
BETS = "data/gap_live.csv" if o.LIVE else "data/gap_paper.csv"
SALES, STOPFILE = BETS.replace(".csv", "_sold.csv"), "data/gap_stop"
up = lambda x: math.ceil(100 * x - 1e-6) / 100
down = lambda x: math.floor(100 * x + 1e-6) / 100
stamp = lambda: time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime())

class Exchange(o.Exchange):
    """side = YES or NO, px = price of that side"""
    def book(self, t, side):
        b, a = self.quote(t); return (b, a) if side == "YES" else (round(1 - a, 4) if a else 0, round(1 - b, 4) if b else 0)
    def place(self, t, side, buy, px, xi, rest, n=1.0):
        if buy and not self.fund(xi, px + 0.03): return None
        body = {"ticker": t, "client_order_id": ("gap-b-" if buy else "gap-s-") + str(uuid.uuid4()), "side": "bid" if (side == "YES") == buy else "ask", "count": f"{n:.2f}",
                "price": f"{px if side == 'YES' else 1 - px:.4f}", "time_in_force": "good_till_canceled" if rest else "immediate_or_cancel", "self_trade_prevention_type": "taker_at_cross", "exchange_index": xi}
        if rest: body["post_only"] = True
        elif not buy: body["reduce_only"] = True
        try: st, d = self.send("POST", "/portfolio/events/orders", body)
        except requests.RequestException as ex:
            log(f"  order reply lost ({str(ex)[:60]}), looking it up"); time.sleep(3)
            return next((z["order_id"] for z in self.mine(t) if z["client_order_id"] == body["client_order_id"]), None)
        return d.get("order_id") if st < 300 else None
    def room(self, t, side):
        """contracts for sale at our side's best ask"""
        q = self.r.top_of_book(t); return q["no_bid_size"] if side == "YES" else q["yes_bid_size"]
    def mine(self, t): return [z for z in self.r._get("/portfolio/orders", {"ticker": t, "limit": 100}).get("orders", []) if (z.get("client_order_id") or "").startswith("gap-")]
    def info(self, oid, side):
        """(still waiting?, contracts filled, dollars at our side's price, fees)"""
        for i in range(6):
            try: z = self.r._get(f"/portfolio/orders/{oid}")["order"]; break
            except Exception:
                if i == 5: raise
                time.sleep(0.5)
        n = float(z["fill_count_fp"])
        if n <= 0: return z["status"] == "resting", 0.0, 0.0, 0.0
        for _ in range(8):
            F = self.r._get("/portfolio/fills", {"order_id": oid, "limit": 100}).get("fills", [])
            if abs(sum(float(f["count_fp"]) for f in F) - n) < 0.005: break
            time.sleep(0.5)
        else: raise RuntimeError("fill not reported yet")
        k = "yes_price_dollars" if side == "YES" else "no_price_dollars"
        return z["status"] == "resting", n, sum(float(f["count_fp"]) * float(f[k]) for f in F), sum(float(f.get("fee_cost") or 0) for f in F)
    def position(self, t): return self.r.position(t)
    fees = {}
    def sale_fee(self, t):
        """what a waiting sale pays in this market: 0.0175 * p * (1-p), or nothing in some leagues. Unknown counts as charged"""
        k = t.split("-")[0]
        if k not in self.fees:
            try: self.fees[k] = 0.0 if self.r._get("/series/" + k, {})["series"].get("fee_type") == "quadratic" else 0.0175
            except Exception: return 0.0175
        return self.fees[k]

class Feed(w.Feed):
    """newest winner, spread and total price per live game and book"""
    def take(self, sport, data):
        with self.lock:
            G = self.g.setdefault(sport, {})
            for r in data:
                h, a, k = r.get("home_team"), r.get("away_team"), r.get("market_key")
                if r.get("kind") != "game" or r.get("player") or not h or not a or k not in ("h2h", "spreads", "totals"): continue
                B = G.setdefault((h, a), {"start": r.get("commence_time"), "books": {}})["books"].setdefault(r["bookmaker"], {}); at = (r.get("last_update") or 0) / 1000
                if k == "h2h":
                    for t, px in ({h: r["home_ml"], a: r["away_ml"]} if r.get("home_ml") and r.get("away_ml") else {r["team"]: r["price"]} if r.get("team") in (h, a) and r.get("price") else {}).items(): B["h2h", t] = (None, px, at)
                elif k == "spreads" and r.get("team") in (h, a) and r.get("price") and r.get("line") is not None: B[k, r["team"]] = (r["line"], r["price"], at)
                elif k == "totals" and r.get("over_price") and r.get("under_price") and r.get("line") is not None: B[k, "Over"] = (r["line"], r["over_price"], at); B[k, "Under"] = (r["line"], r["under_price"], at)
    def games(self, sport, now=None, after=0):
        now = now or time.time(); out = []
        with self.lock:
            for (h, a), v in self.g.get(sport, {}).items():
                try: st = M.ts(v["start"])
                except (AttributeError, ValueError): continue
                if not now - 6 * 3600 < st.timestamp() < now: continue
                L = []
                for b, B in v["books"].items():
                    K = {}
                    for k, x, y in (("h2h", h, a), ("spreads", h, a), ("totals", "Over", "Under")):
                        p, q = B.get((k, x)), B.get((k, y))
                        if not p or not q or now - min(p[2], q[2]) > WS_AGE and now - max(p[2], q[2]) > 5 and abs(p[2] - q[2]) > 5 or now - max(p[2], q[2]) > WS_AGE: continue
                        if k == "spreads" and abs(p[0] + q[0]) > 1e-9 or k == "totals" and p[0] != q[0]: continue
                        K[k] = [dict(name=x, price=p[1], point=p[0]), dict(name=y, price=q[1], point=q[0])]
                    if K and b not in o.SKIP_BOOKS: L.append((b, 0, K))
                out.append(dict(home_team=h, away_team=a, start=st, live=True, B=L))
        return out
    def run(self, sport):
        import websocket
        key = open(os.path.expanduser("~/.parlay_api/key")).read().strip(); wait = 2
        p = urllib.parse.urlparse(os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy") or ""); kw = {"http_proxy_host": p.hostname, "http_proxy_port": p.port, "proxy_type": "http"} if p.hostname else {}
        ca = os.environ.get("SSL_CERT_FILE") or ("/root/.ccr/ca-bundle.crt" if os.path.exists("/root/.ccr/ca-bundle.crt") else None)
        while self.on.get(sport):
            c = None
            try:
                c = websocket.create_connection(f"wss://parlay-api.com/v1/ws/odds/{sport}?markets=h2h,spreads,totals&kinds=game&limit=1000&max_age_s=60", header=[f"X-API-Key: {key}"], timeout=25, sslopt={"ca_certs": ca} if ca else {}, **kw)
                log(f"websocket on: {sport}"); wait = 2
                while self.on.get(sport):
                    raw = c.recv()
                    if not raw: raise RuntimeError("closed by the server")
                    m = json.loads(raw)
                    if m.get("type") in ("initial_state", "odds_update", "snapshot_chunk"): self.take(sport, m.get("data") or []); self.msgs[sport] = self.msgs.get(sport, 0) + 1
            except Exception as ex: log(f"websocket {sport} dropped ({str(ex)[:90].replace(key, '***')}), again in {wait}s")
            finally:
                with self.lock: self.g.pop(sport, None)
                try: c and c.close()
                except Exception: pass
            time.sleep(wait); wait = min(wait * 2, 60)

def value(g, team, m, side):
    """({independent book: devigged chance of this side of this exact market}, books on another number that agree, that point the other way)"""
    kind = "GAME" if "GAME-" in m["ticker"] else "SPREAD" if "SPREAD-" in m["ticker"] else "TOTAL"; L = m.get("floor_strike"); P, yes, no = {}, set(), set()
    if kind == "SPREAD":
        name = next((n for n in team if m["yes_sub_title"].startswith(n + " wins by")), None)
        if name is None: return P, 0, 0
    for b, _, K in g["B"]:
        i = "twins" if b in M.TWINS else b
        if kind == "GAME": p = M.pair(K.get("h2h", []), team[m["yes_sub_title"]])
        elif kind == "SPREAD": p = M.pair(K.get("spreads", []), team[name], -L, L)
        else: p = M.pair(K.get("totals", []), "Over", L, L)
        if p: P.setdefault(i, o.devig(*(p if side == "YES" else p[::-1]))); continue
        if kind == "SPREAD": x = next((-z["point"] for z in K.get("spreads", []) if z["name"] == team[name]), None)      # their number for our team
        elif kind == "TOTAL": x = next((z["point"] for z in K.get("totals", []) if z["name"] == "Over"), None)
        else: x = None
        if x is not None and x != L: (yes if (x > L) == (side == "YES") else no).add(i)
    return P, len(yes), len(no)

class Prices:
    """Kalshi's live best bid/ask for the wanted markets. Empty while disconnected, so nothing trades on old prices"""
    def __init__(self): self.q, self.wanted, self.sent, self.at = {}, set(), set(), 0.0
    def get(self, t): return self.q.get(t)
    def want(self, T): self.wanted |= set(T)
    def run(self):
        import websocket
        from kalshi_client import KalshiREST, WS_PATH, WS_URL, signed_headers
        r = KalshiREST(); p = urllib.parse.urlparse(os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy") or ""); kw = {"http_proxy_host": p.hostname, "http_proxy_port": p.port, "proxy_type": "http"} if p.hostname else {}
        ca = os.environ.get("SSL_CERT_FILE") or ("/root/.ccr/ca-bundle.crt" if os.path.exists("/root/.ccr/ca-bundle.crt") else None); wait = 1
        while True:
            c = None
            try:
                if not self.wanted: time.sleep(1); continue
                c = websocket.create_connection(WS_URL, header=[f"{k}: {v}" for k, v in signed_headers(r.key_id, r.key, "GET", WS_PATH).items()], timeout=1, sslopt={"ca_certs": ca} if ca else {}, **kw)
                self.sent = set(); self.at = time.time(); i = 0; log("Kalshi live prices on")
                while True:
                    new = sorted(self.wanted - self.sent)[:200]
                    if new: i += 1; c.send(json.dumps({"id": i, "cmd": "subscribe", "params": {"channels": ["ticker"], "market_tickers": new, "send_initial_snapshot": True}})); self.sent |= set(new)
                    try: op, raw = c.recv_data(control_frame=True)
                    except websocket.WebSocketTimeoutException:
                        if time.time() - self.at > 30: raise RuntimeError("silent for 30 s")
                        continue
                    if op == 8: raise RuntimeError("closed by the server")
                    self.at = time.time(); wait = 1
                    if op != 1: continue
                    m = json.loads(raw)
                    if m.get("type") == "ticker": z = m["msg"]; self.q[z["market_ticker"]] = (float(z.get("yes_bid_dollars") or 0), float(z.get("yes_ask_dollars") or 0))
                    elif m.get("type") == "error": log(f"error Kalshi stream: {str(m)[:140]}")
            except Exception as ex: log(f"Kalshi live prices dropped ({str(ex)[:90]}), again in {wait}s")
            finally:
                self.q = {}
                try: c and c.close()
                except Exception: pass
            time.sleep(wait); wait = min(wait * 2, 60)

class Bot:
    def __init__(self, x, feed, px=None):
        self.px, self.fails, self.sampled = px or Prices(), {}, 0
        self.x, self.feed, self.link, self.K, self.skip, self.hold, self.C, self.n = x, feed, {}, collections.defaultdict(list), {}, {}, {}, collections.Counter()
        sold = {y["bet"] for y in rows(SALES)}
        for y in rows(BETS):
            if y["at"] + y["ticker"] not in sold: self.hold[y["ticker"]] = dict(y, oid=None, px=None, S={})
        for t, y in self.hold.items(): self.recover(t, y)
    def recover(self, t, y):
        """after a restart: add up everything our sell orders already did for this bet, and find the one still waiting"""
        y["S"] = {}
        for z in self.x.mine(t):
            if not z["client_order_id"].startswith("gap-s-") or z["created_time"][:19] < y["at"]: continue
            on = self.read(y, z["order_id"])
            if on: y["oid"] = z["order_id"]; y["px"] = round(float(z["yes_price_dollars"]) if y["side"] == "YES" else 1 - float(z["yes_price_dollars"]), 4)
    def read(self, y, oid):
        """add up one sell order; True while it is still waiting"""
        on, n, d, f = self.x.info(oid, y["side"]); old = y["S"].get(oid, (0,))[0]; y["S"][oid] = (n, d, f)
        if n > old + 0.005 and self.left(y) >= 0.005: log(f"partly sold {y['what']}: {n - old:.2f}, {self.left(y):.2f} left")
        return on
    def left(self, y): return round(float(y.get("n") or 1) - sum(z[0] for z in y["S"].values()), 2)
    def got(self, y): return sum(z[1] - z[2] for z in y["S"].values())
    def money(self):
        got = {y["bet"]: float(y["got"]) for y in rows(SALES)}; pnl = risk = 0.0
        for y in rows(BETS):
            t, c = y["ticker"], float(y["cost"])
            if y["at"] + t in got: pnl += got[y["at"] + t] - c; continue
            if t not in o.DONE:
                m = self.x.r._get("/markets/" + t, {})["market"]
                if m["status"] in ("finalized", "settled"): v = float(m.get("settlement_value_dollars") or (m.get("result") == "yes")); h = self.hold.pop(t); o.DONE[t] = (v if y["side"] == "YES" else 1 - v) * self.left(h) + self.got(h); log(f"RESULT {y['what']}: {100*(o.DONE[t]-c):+.1f}c")
            if t in o.DONE: pnl += o.DONE[t] - c
            else: risk += c
        return pnl, risk
    # Kalshi's side
    def kalshi(self, pre, sp, now=None):
        """live markets of one sport, linked to the feed's games; remembers every price"""
        G = self.feed.games(sp)
        if not G: return self.link.pop(sp, None)
        W = collections.defaultdict(list); E = {}
        for m in M.markets(pre + "GAME"): W[m["event_ticker"].split("-", 1)[1]].append(m)
        for k, ms in W.items():
            if len(ms) != 2: continue
            try: day = dt.datetime.strptime(k[:7], "%y%b%d").date()
            except ValueError: continue
            f = o.find([g for g in G if (g["start"] - dt.timedelta(hours=5)).date() == day], {m["ticker"]: m["yes_sub_title"] for m in ms})
            if f: E[k] = ((f[0]["home_team"], f[0]["away_team"]), {m["yes_sub_title"]: f[1][m["ticker"]] for m in ms}, list(ms))
        if E:
            for kind in ("SPREAD", "TOTAL"):
                for m in M.markets(pre + kind):
                    k = m["event_ticker"].split("-", 1)[1]
                    if k in E: E[k][2].append(m)
        self.px.want(m["ticker"] for _, _, ms in E.values() for m in ms)
        self.link[sp] = E
    def price(self, t, b, a, now):
        if 0 < b < a < 1: L = self.K[t]; L.append((now, (b + a) / 2)); self.K[t] = [z for z in L if now - z[0] < 90]
    def sample(self, now):
        """remember every live price once a second"""
        if now - self.sampled < 0.95: return
        self.sampled = now
        for E in list(self.link.values()):
            for _, _, ms in E.values():
                for m in ms:
                    q = self.px.get(m["ticker"])
                    if q: self.price(m["ticker"], *q, now)
    def dropped(self, t, side, now):
        """True when our side just fell on Kalshi (or we have not watched it long enough): then the books may simply be late"""
        L = self.K[t]; V = [p if side == "YES" else 1 - p for s, p in L if now - s <= STEADY_S + 5]
        return not L or now - L[0][0] < STEADY_S or len(V) < 4 or now - L[-1][0] > 5 or max(V) - V[-1] > 0.0101
    def need(self, t): return EDGE if self.x.sale_fee(t) else EDGE_FREE
    # the check
    def checked(self, sp):
        """live games with prices really read from the books in the last CHECK_AGE seconds (3 credits, kept 8 s). None = no credits left"""
        z = self.C.get(sp)
        if z and time.time() - z[0] < 8: return z[1]
        if not all(w.spend() for _ in range(3)): return None
        M.LIVE_AGE = CHECK_AGE; self.C[sp] = (time.time(), M.games(sp, True)); return self.C[sp][1]
    def judge(self, G, names, team, m, side, a):
        """(books' middle price, {book: price}) when the gap is real, else a reason"""
        teams = {"a": names[0], "b": names[1]}; f = o.find(G or [], teams)
        if not f: return "game not in the checked prices"
        tm = {k: f[1]["a" if v == names[0] else "b"] for k, v in team.items()}; P, yes, no = value(f[0], tm, m, side); c = a + fee(a)
        if len(P) < BOOKS: return f"only {len(P)} book(s) on this line"
        v = S.median(P.values())
        if v - c < self.need(m["ticker"]) - 1e-9: return f"checked books say {100*v:.1f}c, {100*(v-c):+.1f}c after the fee"
        if min(P.values()) - c < FLOOR - 1e-9: return "one book disagrees"
        if no and no * 3 > yes + len(P): return f"{no} book(s) moved their line the other way"
        return v, P
    def look(self, now=None):
        """best gap the websocket shows right now per game, checked and bought"""
        now = now or time.time()
        for (pre, sp) in M.SPORTS:
            G = {(g["home_team"], g["away_team"]): g for g in self.feed.games(sp, now)}
            for k, (names, team, ms) in list(self.link.get(sp, {}).items()):
                if names not in G or self.skip.get(k, 0) > now or any(t.split("-", 1)[1].startswith(k) for t in self.hold): continue
                C = []
                for m in ms:
                    b, a = self.px.get(m["ticker"]) or (0, 0)
                    if not 0 < b < a < 1 or a - b > 0.03: continue
                    for side, px in (("YES", a), ("NO", round(1 - b, 4))):
                        if not o.FAIR_LO <= px <= o.FAIR_HI or self.skip.get((m["ticker"], side), 0) > now: continue
                        P, yes, no = value(G[names], team, m, side); self.n["prices"] += len(P) > 0
                        if len(P) >= BOOKS and (e := S.median(P.values()) - px - fee(px)) >= self.need(m["ticker"]) - 1e-9 and no <= yes + len(P): C.append((e, m, side, px))
                for e, m, side, px in sorted(C, key=lambda z: -z[0])[:3]:
                    if self.dropped(m["ticker"], side, now): continue
                    if self.buy(k, sp, names, team, m, side, now): break
    def buy(self, k, sp, names, team, m, side, now):
        t = m["ticker"]; what = (m["yes_sub_title"] if side == "YES" else "NO on " + m["yes_sub_title"]) + ("" if "GAME-" not in t else " wins"); self.n["gaps"] += 1
        k0, at0 = self.fails.get((t, side), (0, 0)); k0 = k0 + 1 if now - at0 < 120 else 0; self.fails[t, side] = (k0, now); self.skip[t, side] = now + min(10 * 2 ** k0, 60)      # look again after 10, 20, 40, 60 s
        G = self.checked(sp)
        if G is None: self.skip[k] = now + 300; log("no odds credits left for checks, waiting"); return
        b, a = self.x.book(t, side)
        if not 0 < b < a < 1 or a - b > 0.03: return
        if self.x.room(t, side) < 1: log(f"skip {what} at {100*a:.0f}c: less than 1 contract for sale"); return
        z = self.judge(G, names, team, m, side, a)
        if isinstance(z, str): log(f"skip {what} at {100*a:.0f}c ({names[1]} at {names[0]}): {z}"); self.skip[k] = now + 300 if z.startswith("game not in") else 0; return
        v, P = z; pnl, risk = self.money()
        if os.path.exists(STOPFILE) or pnl <= -LOSS_LIMIT or risk + a > MAX_RISK: log(f"{what}: no new buys (stop file, loss limit or ${MAX_RISK:.0f} in open bets)"); self.skip[k] = now + 120; return
        if self.x.position(t): log(f"{what}: already a position there that is not ours, left alone"); self.skip[k] = now + 600; return
        oid = self.x.place(t, side, True, a, m.get("exchange_index") or 0, False)
        if not oid: return
        self.skip[k] = now + 20
        try: _, n, d, f = self.x.info(oid, side)
        except Exception as ex:                          # never lose track of a contract we own
            log(f"error reading the buy ({str(ex)[:60]}), using the position"); time.sleep(2); n = abs(self.x.position(t)); d, f = a * n, fee(a) * n
        if n <= 0: log(f"{what}: not filled at {100*a:.0f}c"); return
        y = dict(at=stamp(), ticker=t, side=side, what=what, game=f"{names[1]} at {names[0]}", sport=sp, xi=m.get("exchange_index") or 0, books=round(v, 4), cost=round(d + f, 4), order=oid, who=" ".join(f"{b}:{p:.3f}" for b, p in P.items()), n=round(n, 2))
        add(BETS, y); self.hold[t] = dict(y, oid=None, px=None, S={}); log(f"BOUGHT {n:g} {what} at {100*d/n:.0f}c + {100*f:.1f}c fee ({y['game']}), books say {100*v:.1f}c ({', '.join(P)})")
        self.manage(t, now); return True
    # the sale
    def fair(self, t, y, G=None):
        """(books' price for our side or None, True when most books moved their number past our line). G: checked games instead of the websocket"""
        for k, (names, team, ms) in self.link.get(y["sport"], {}).items():
            m = next((m for m in ms if m["ticker"] == t), None)
            if not m: continue
            if G is None: g, tm = next((g for g in self.feed.games(y["sport"]) if (g["home_team"], g["away_team"]) == names), None), team
            else:
                f = o.find(G, {"a": names[0], "b": names[1]}); g = f and f[0]; tm = f and {n: f[1]["a" if v == names[0] else "b"] for n, v in team.items()}
            if not g: return None, False
            P, yes, no = value(g, tm, m, y["side"]); return (S.median(P.values()) if len(P) >= BOOKS else None), no >= 2 and no > yes + len(P)
        return None, False
    def against(self, t, y, v, past, now):
        """have the books really changed against us? -> their price for our side (None when they left our line), or False"""
        c = float(y["cost"]) / float(y.get("n") or 1)
        if not (past or v is not None and v <= c) or now < y.get("ask", 0): return False
        G = self.checked(y["sport"]); y["ask"] = now + 8
        if G is None: return (v, past)
        v2, past2 = self.fair(t, y, G); return (v2, past2) if past2 or v2 is not None and v2 <= c else False
    def done(self, t, y, why):
        """close the bet once all of it is sold; False while some is left"""
        if self.left(y) >= 0.005: return False
        g = self.got(y); d = sum(z[1] for z in y["S"].values()); add(SALES, dict(at=stamp(), bet=y["at"] + t, got=round(g, 4), why=why, order=y["oid"])); self.hold.pop(t); self.skip[t.split("-", 1)[1].rsplit("-", 1)[0]] = time.time() + AGAIN_S
        log(f"SOLD {float(y.get('n') or 1):g} {y['what']} at {100*d/float(y.get('n') or 1):.1f}c: {100*(g-float(y['cost'])):+.1f}c after fees ({why})"); return True
    def pull(self, t, y):
        """take our waiting sale out; True when it is really gone, False when it sold everything"""
        self.x.cancel(y["oid"], t, int(y["xi"]))
        for _ in range(8):
            on = self.read(y, y["oid"])
            if self.done(t, y, "sell limit filled"): return False
            if not on: y["oid"] = y["px"] = None; return True
            time.sleep(0.4)
        raise RuntimeError("sale did not cancel")
    def now(self, t, y, b, why):
        """sell what is left right away at Kalshi's bids, down to SLIP under the best one; True when all of it is gone"""
        if y["oid"] and not self.pull(t, y): return True
        y["oid"] = self.x.place(t, y["side"], False, max(0.01, round(b - SLIP, 2)), int(y["xi"]), False, self.left(y))
        if y["oid"]:
            self.read(y, y["oid"])
            if self.done(t, y, why): return True
        y["oid"] = y["px"] = None; return False
    def manage(self, t, now=None):
        now = now or time.time(); y = self.hold[t]; c = float(y["cost"]); s = y["side"]; b, a = self.x.book(t, s); each = c / float(y.get("n") or 1)       # each = what one contract cost
        self.price(t, *((b, a) if s == "YES" else (1 - a, 1 - b)), now)
        if y["oid"]:
            on = self.read(y, y["oid"])
            if not on and self.left(y) >= 0.005: y["oid"] = y["px"] = None
        if self.done(t, y, "sell limit filled"): return              # also when it filled while the bot was off
        if not 0 < b < 1 or b > each - STOP: y["under"] = None
        elif not y.get("under"): y["under"] = now                    # first seen this far down
        if y.get("under") and now - y["under"] >= STEADY_S:
            self.now(t, y, b, "stop"); return
        v, past = self.fair(t, y); low = None
        if now >= y.get("until", 0): y["z"] = 0 < b < 1 and self.against(t, y, v, past, now); y["until"] = now + 8 if y["z"] else 0
        z = 0 < b < 1 and y["z"]                                     # a confirmed change counts for 8 s, so leftovers go out without asking again
        if z:
            v = z[0]
            if v is None or b >= v - GIVE - 1e-9:
                self.now(t, y, b, "the books changed"); return       # anything left goes out on the next pass
            low = v                                      # Kalshi fell further than the books: wait just under the books, at a loss if needed
            y["low"] = now + 20
        elif v is not None and v <= each and now < y.get("low", 0): low = v
        if v is None: v = float(y.get("last") or y["books"])
        y["last"] = v; least = each + PROFIT; p = least
        for _ in range(2): p = least + self.x.sale_fee(t) * p * (1 - p)                  # room for the waiting-order fee
        px = min(0.99, max(up(p), down(v - UNDER))) if low is None else max(0.01, down(low - UNDER))
        if 0 < b and px <= b: px = round(b + 0.01, 2)                        # already worth more: first in line above the best bid
        if y["oid"] and abs(px - y["px"]) < 0.005: return
        if not 0 < b < a or now < y.get("wait", 0) or y["oid"] and not self.pull(t, y): return
        y["oid"] = self.x.place(t, s, False, px, int(y["xi"]), True, self.left(y)); y["px"] = px if y["oid"] else None
        if not y["oid"]: y["wait"] = now + 15
        if y["oid"]: log(f"sell limit: {y['what']} at {100*px:.0f}c (cost {100*each:.1f}c, books {100*v:.1f}c, Kalshi {100*b:.0f}/{100*a:.0f})")

def report(b):
    pnl, risk = b.money(); Z = {y["bet"]: y for y in rows(SALES)}; R = rows(BETS)
    print(f"GAP bot {'REAL MONEY' if o.LIVE else 'paper'}: {len(R)} bought, {len(Z)} sold, result {100*pnl:+.1f}c, ${risk:.2f} in open bets")
    for y in R:
        z = Z.get(y["at"] + y["ticker"]); print(f"  {y['at'][5:16]} {y['what']} for {100*float(y['cost']):.1f}c, books {100*float(y['books']):.0f}c -> " + (f"{100*(float(z['got'])-float(y['cost'])):+.1f}c, {z['why']}" if z else f"{100*(o.DONE[y['ticker']]-float(y['cost'])):+.1f}c, held to the end" if y["ticker"] in o.DONE else "open"))

if __name__ == "__main__":
    if not o.LIVE and not o.REPORT: sys.exit("paper mode only exists in the offline test; use --live or --report")
    b = Bot(Exchange(), Feed())
    if o.REPORT: report(b); sys.exit()
    log(f"LIVE gap bot: {100*EDGE:.1f}c+ after the fee ({100*EDGE_FREE:.1f}c+ where the sale is free) on {BOOKS}+ checked books, sell limit {100*UNDER:.0f}c under them, stop {100*STOP:.0f}c, max ${MAX_RISK:.0f} open, loss limit ${LOSS_LIMIT:.0f}")
    b.feed.want([s for _, s in M.SPORTS])
    def prices(z):
        while True:
            t0 = time.time()
            try: b.kalshi(*z)
            except Exception as ex: log(f"error prices {z[0]}: {str(ex)[:100]}"); time.sleep(5)
            time.sleep(max(0.5, 15 - (time.time() - t0)))
    for z in M.SPORTS: threading.Thread(target=prices, args=(z,), daemon=True).start()
    threading.Thread(target=b.px.run, daemon=True).start()
    said = time.time() - 60; seen = 0
    while True:
        try:
            now = time.time(); b.sample(now)
            if now - seen >= 1:
                seen = now
                for t in list(b.hold): b.manage(t)
            b.look()
            if time.time() - said > 120:
                said = time.time(); pnl, risk = b.money(); live = sum(len(E) for E in b.link.values()); log(f"{live} live games, {len(b.px.q)} live Kalshi prices, {b.n['gaps']} gaps checked | result {100*pnl:+.1f}c, ${risk:.2f} in open bets")
        except Exception as ex: log(f"error {type(ex).__name__} {str(ex)[:140]}"); time.sleep(3)
        time.sleep(0.3)
