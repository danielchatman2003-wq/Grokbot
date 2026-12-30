"""Live sportsbook odds by websocket (parlay-api.com Business plan) vs Kalshi during games. Paper by default; --live = real money.

Buy:  1 contract as a taker when Kalshi's ask + fee is EDGE under the devigged sportsbook price (rules in odds_live.py: every fresh
      book agrees, one bet per game, MAX_RISK open, LOSS_LIMIT). The websocket only sends a price when it CHANGES, so the age of a
      websocket price is the time since it moved, not since it was checked. It is only used to spot a candidate; checked() then asks the
      odds API when each book was really read, and MIN_CHECKED books read AFTER the moment it first looked cheap must all agree.
      Last check: Pinnacle's live price, devigged, must also be EDGE above the cost. No fresh Pinnacle price = no buy.
Sell: when Kalshi's bid after the fee is SELL_EDGE above what every fresh book says our team is worth, also confirmed. Else hold to the end.
data/odds_stop blocks new buys; open bets are still managed.
usage: python3 odds_ws.py [--live]             run
       python3 odds_ws.py --report [--live]    results
"""
import datetime as dt, json, os, sys, threading, time, urllib.parse
import odds_live as o                                    # reads --live / --report from the command line
import pair98 as p98
import pinnacle
from odds_live import add, cheap, devig, fee, find, log, look, prob, rows

SELL_EDGE, CONFIRM_S, GAME_GAP_S, WS_AGE = 0.01, 2.0, 2.0, 120
CHECK_AGE, MIN_CHECKED, CHECK_GAP, BANK, PER_HOUR, SPENT = 20, 3, 8, 350, 33, "data/odds_checks.json"
o.MAX_AGE = WS_AGE
SOLD = o.CSV.replace(".csv", "_sold.csv")

_checked = {}
def spend():
    """one odds API credit, from a budget that refills at PER_HOUR (shared by the bots). False = none left"""
    try: d = json.load(open(SPENT))
    except (OSError, ValueError): d = {"t": time.time(), "left": BANK}
    left = min(BANK, d["left"] + (time.time() - d["t"]) / 3600 * PER_HOUR); ok = left >= 1
    json.dump({"t": time.time(), "left": left - ok}, open(SPENT, "w")); return ok
def checked(sport, after=0):
    """live games with only the prices the odds API read from the book in the last CHECK_AGE seconds and after `after`; age = time since that read"""
    if time.time() - _checked.get(sport, (0, []))[0] > CHECK_GAP:
        if not spend(): return []
        _checked[sport] = (time.time(), o.api(f"/sports/{sport}/odds", regions="us", markets="h2h", oddsFormat="american", live="true", include="verification"))
    out = []; now = time.time()
    for g in _checked[sport][1]:
        B = []
        for b in g.get("bookmakers", []):
            at = (b.get("verified_at_ms") or 0) / 1000; m = next((m for m in b.get("markets", []) if m["key"] == "h2h"), None)
            if m and b["key"] not in o.SKIP_BOOKS and at > after and now - at <= CHECK_AGE: B.append({"key": b["key"], "markets": [{"key": "h2h", "age_seconds": now - at, "outcomes": m["outcomes"]}]})
        if len(B) >= MIN_CHECKED: out.append({"home_team": g["home_team"], "away_team": g["away_team"], "bookmakers": B})
    return out

class Feed:
    """newest price per game and book, kept by one websocket per sport"""
    SNAP = 60                                            # oldest price (seconds) wanted when connecting
    def __init__(self): self.g, self.lock, self.on, self.msgs = {}, threading.Lock(), {}, {}
    def take(self, sport, data):
        with self.lock:
            S = self.g.setdefault(sport, {})
            for r in data:
                if r.get("market_key") != "h2h" or r.get("kind") != "game": continue
                h, a = r.get("home_team"), r.get("away_team")
                if not h or not a: continue
                b = S.setdefault((h, a), {"start": r.get("commence_time"), "books": {}})["books"].setdefault(r["bookmaker"], {})
                ts = (r.get("last_update") or 0) / 1000
                new = {h: r["home_ml"], a: r["away_ml"]} if r.get("home_ml") and r.get("away_ml") else {r["team"]: r["price"]} if r.get("team") in (h, a) and r.get("price") else {}
                for t, px in new.items():
                    if ts >= b.get(t, (0, 0))[1]: b[t] = (px, ts)
    def games(self, sport, now=None, after=0):
        """games that have started, in the shape odds_live's devig code reads; a book is as old as its older side. after: only prices sent since then"""
        now = now or time.time(); out = []
        with self.lock:
            for (h, a), v in self.g.get(sport, {}).items():
                try: st = dt.datetime.fromisoformat(v["start"].replace("Z", "+00:00")).timestamp()
                except (AttributeError, ValueError): continue
                if not now - 8 * 3600 < st < now + 900: continue
                out.append({"home_team": h, "away_team": a, "bookmakers": [{"key": k, "markets": [{"key": "h2h", "age_seconds": now - min(b[h][1], b[a][1]),
                            "outcomes": [{"name": h, "price": b[h][0]}, {"name": a, "price": b[a][0]}]}]} for k, b in v["books"].items() if h in b and a in b and min(b[h][1], b[a][1]) > after]})
        return out
    def run(self, sport):
        import websocket
        key = open(os.path.expanduser("~/.parlay_api/key")).read().strip(); wait = 2
        p = urllib.parse.urlparse(os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy") or "")
        kw = {"http_proxy_host": p.hostname, "http_proxy_port": p.port, "proxy_type": "http"} if p.hostname else {}
        ca = os.environ.get("SSL_CERT_FILE") or ("/root/.ccr/ca-bundle.crt" if os.path.exists("/root/.ccr/ca-bundle.crt") else None)
        while self.on.get(sport):
            w = None
            try:
                w = websocket.create_connection(f"wss://parlay-api.com/v1/ws/odds/{sport}?markets=h2h&kinds=game&limit=1000&max_age_s={self.SNAP}", header=[f"X-API-Key: {key}"], timeout=20, sslopt={"ca_certs": ca} if ca else {}, **kw)
                log(f"websocket on: {sport}"); wait = 2
                while self.on.get(sport):
                    m = json.loads(w.recv())
                    if m.get("type") in ("initial_state", "odds_update", "snapshot_chunk"): self.take(sport, m.get("data") or []); self.msgs[sport] = self.msgs.get(sport, 0) + 1
            except Exception as ex: log(f"websocket {sport} dropped ({str(ex)[:90].replace(key, '***')}), again in {wait}s")
            finally:
                with self.lock: self.g.pop(sport, None)      # never trade on prices from a dead connection
                try: w and w.close()
                except Exception: pass
            time.sleep(wait); wait = min(wait * 2, 60)
    def want(self, sports):
        for s in sports:
            if not self.on.get(s): self.on[s] = True; threading.Thread(target=self.run, args=(s,), daemon=True).start()
        for s in list(self.on):
            if s not in sports: self.on[s] = False

def rich(x, games, ms, t, loose=False):
    """(bid after fee minus the highest chance any fresh book gives our team, bid) or None. loose: minus the middle chance, to spot a candidate"""
    f = find(games, {m["ticker"]: m.get("yes_sub_title") or "" for m in ms})
    if not f: return None
    other = next(m["ticker"] for m in ms if m["ticker"] != t); v, P = o.fair(f[0], f[1][other])
    if v is None: return None
    bid = x.quote(t)[0]
    return (bid - fee(bid) - (1 - v if loose else max(1 - p for _, p in P)), bid) if bid > 0 else None

class Bot:
    def __init__(self, x, feed):
        self.x, self.feed, self.cands, self.G = x, feed, [], {}; self.hold = {}; self.have = set(); self.next = {}; self.maybe = {}; self.skip = {}; self.seen = {}; self.n = 0; self.best = None
        sold = {y["ticker"] for y in rows(SOLD)}
        for y in rows(o.CSV):
            self.have.add(y["ticker"].rsplit("-", 1)[0])
            if y["ticker"] not in sold: self.hold[y["ticker"]] = y
        if o.LIVE: self.have |= {p["ticker"].rsplit("-", 1)[0] for p in x.r._get("/portfolio/positions", {"count_filter": "position", "limit": 500})["market_positions"] if float(p["position_fp"])}
        self.used = self.have
    def money(self):
        """(result, dollars in open bets), with sold and finished bets closed"""
        pnl = risk = 0.0; sold = {y["ticker"]: float(y["got"]) for y in rows(SOLD)}
        for y in rows(o.CSV):
            t, c = y["ticker"], float(y["cost"])
            if t in sold: pnl += sold[t] - c; continue
            if t not in o.DONE:
                m = self.x.r._get("/markets/" + t, {})["market"]
                if m["status"] in ("finalized", "settled"):
                    o.DONE[t] = float(m.get("settlement_value_dollars") or (m.get("result") == "yes")); self.hold.pop(t, None); log(f"RESULT {y['team']}: {100*(o.DONE[t]*float(y['n'])-c):+.1f}c")
            if t in o.DONE: pnl += o.DONE[t] * float(y["n"]) - c
            else: risk += c
        return pnl, risk
    def twice(self, k, ok, again):
        """first look ok -> remember when; then again(t0) looks only at prices read from the books after that: None = not enough yet, False = no longer true"""
        if not ok or time.time() < self.skip.get(k, 0): self.maybe.pop(k, None); return None
        if k not in self.maybe: self.maybe[k] = time.time(); return None
        if time.time() - self.maybe[k] < CONFIRM_S: return None
        z = again(self.maybe[k])
        if z is not None: self.maybe.pop(k)
        if z is False: self.skip[k] = time.time() + 30
        return z or None
    def fills(self, t, side, px, xi):
        if not o.LIVE: return (1.0, px, fee(px)), "paper"
        oid = self.x.order(t, side, 1.0, px, xi, False)
        for _ in range(6):
            if not oid: break
            try: return self.x.get(oid)[1:], oid
            except Exception: time.sleep(1)
        if oid: log(f"error: could not read order {oid}, check {t} by hand"); self.have.add(t.rsplit("-", 1)[0])
        return (0.0, 0.0, 0.0), oid
    def game(self, e, sport):
        ms = self.G.get(e)
        if not ms: ms = self.G[e] = [{k: m.get(k) for k in ("ticker", "yes_sub_title", "exchange_index")} for m in self.x.markets(e)]
        if len(ms) != 2: return
        games = self.feed.games(sport); mine = [m for m in ms if m["ticker"] in self.hold]
        for m in mine:
            t = m["ticker"]; dear = lambda z: z and (z if z[0] >= SELL_EDGE - 1e-9 else False)
            z = self.twice("s" + t, dear(rich(self.x, games, ms, t, True)), lambda t0: dear(rich(self.x, checked(sport, t0), ms, t)))
            if z:
                got, oid = self.fills(t, "ask", z[1], m.get("exchange_index") or 0); y = self.hold[t]
                if got[0] <= 0: log(f"{y['team']}: sale not filled at {100*z[1]:.0f}c"); continue
                add(SOLD, dict(at=time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()), ticker=t, team=y["team"], got=round(got[1] - got[2], 4), order=oid)); self.hold.pop(t)
                log(f"SOLD {y['team']} at {100*got[1]:.0f}c, {100*(got[1]-got[2]-float(y['cost'])):+.1f}c")
        if mine or e in self.have: return
        for m in ms:
            t = m["ticker"]; z = look(self.x, games, ms, t)
            if z:
                self.n += 1; self.best = max(self.best or (-9, ""), (z[3], m["yes_sub_title"]))
                if time.time() - self.seen.get(t, 0) > 30 or cheap(z): self.seen[t] = time.time(); add(o.LOG, dict(at=time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()), ticker=t, team=m["yes_sub_title"], fair=round(z[0], 4), ask=z[2], edge=round(z[3], 4), books=" ".join(f"{k}:{p:.3f}" for k, p in z[1])))
            def again(t0):
                y = look(self.x, checked(sport, t0), ms, t); return y and (y if cheap(y) else False)
            z = self.twice("b" + t, z and z[3] >= o.EDGE - 1e-9 and o.FAIR_LO <= z[0] <= o.FAIR_HI, again)
            if not z: continue
            pnl, risk = self.money(); v, P, a = z[:3]
            if os.path.exists(o.STOPFILE) or pnl <= -o.LOSS_LIMIT or risk + a > o.MAX_RISK: log(f"{m['yes_sub_title']} looks cheap, but no new bets: stop file, loss limit or ${o.MAX_RISK:.0f} already in open bets"); continue
            pv, why = pinnacle.chance(sport, {q["ticker"]: q["yes_sub_title"] or "" for q in ms}, t)
            if pv is None or pv - a - fee(a) < o.EDGE - 1e-9:
                self.next[e] = time.time() + 60                    # the free key has few requests: leave this game alone for a minute
                log(f"{m['yes_sub_title']} at {100*a:.0f}c: skipped, sportsbooks say {100*v:.1f}c but Pinnacle " + (f"has {why}" if pv is None else f"says {100*pv:.1f}c")); return
            got, oid = self.fills(t, "bid", a, m.get("exchange_index") or 0)
            if got[0] <= 0: log(f"{m['yes_sub_title']}: not filled at {100*a:.0f}c"); continue
            y = dict(at=time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()), ticker=t, team=m["yes_sub_title"], fair=round(v, 4), ask=a, n=got[0], cost=round(got[1] + got[2], 4), order=oid, books=" ".join(f"{k}:{p:.3f}" for k, p in P))
            self.have.add(e); self.hold[t] = y; add(o.CSV, y)
            log(f"{'BOUGHT' if o.LIVE else 'PAPER BET'} 1 {y['team']} at {100*got[1]/got[0]:.0f}c + {100*got[2]:.1f}c fee, sportsbooks say {100*v:.1f}c, Pinnacle {100*pv:.1f}c"); return
    def loop(self):
        E = {e: o.sport_of(e) for e in list(self.cands) + [t.rsplit("-", 1)[0] for t in self.hold]}
        E = {e: s for e, s in E.items() if s}; self.feed.want(set(E.values()))
        for e, s in E.items():
            if self.next.get(e, 0) > time.time(): continue
            self.next[e] = time.time() + GAME_GAP_S
            try: self.game(e, s)
            except Exception as ex: self.next[e] = time.time() + 15; log(f"error {e}: {str(ex)[:140]}")
        return E

def report(b):
    pnl, risk = b.money(); R = rows(o.CSV); S = {y["ticker"]: float(y["got"]) for y in rows(SOLD)}; d = [y for y in R if y["ticker"] in o.DONE and y["ticker"] not in S]
    print(f"odds {'LIVE' if o.LIVE else 'paper'}: {len(R)} bets, {len(S)} sold early, {len(d)} held to the end ({sum(o.DONE[y['ticker']] > .5 for y in d)} won, sportsbooks expected {sum(float(y['fair']) for y in d):.1f}), result {100*pnl:+.1f}c, ${risk:.2f} in open bets")
    for t, y in b.hold.items(): print(f"  open {y['team']} for {100*float(y['cost']):.0f}c, sportsbooks said {100*float(y['fair']):.0f}c")

if __name__ == "__main__":
    b = Bot(o.Exchange(), Feed())
    if o.REPORT: report(b); sys.exit()
    log(f"{'LIVE' if o.LIVE else 'PAPER'} websocket bot: buy 1 at {100*o.EDGE:.0f}c+ under the devigged price, sell at {100*SELL_EDGE:.0f}c+ over it, max ${o.MAX_RISK:.0f} open, loss limit ${o.LOSS_LIMIT:.0f}")
    threading.Thread(target=p98.scan, args=(b,), daemon=True).start(); said = 0
    while True:
        try:
            E = b.loop()
            if time.time() - said > 120:
                said = time.time(); pnl, risk = b.money(); log(f"{len(E)} live games, {b.n} prices compared" + (f", best {b.best[1]} {100*b.best[0]:+.1f}c" if b.best else "") + f" | odds updates {dict(b.feed.msgs)} | result {100*pnl:+.1f}c, ${risk:.2f} in open bets"); b.n = 0; b.best = None; b.feed.msgs.clear()
        except Exception as ex: log(f"error {str(ex)[:140]}")
        time.sleep(0.5)
