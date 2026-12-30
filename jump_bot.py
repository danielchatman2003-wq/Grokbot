"""Books jump first, Kalshi has not moved yet: buy right away, sell when Kalshi catches up. No waiting orders. --live = real money.

Buy:  1 contract as a taker when Kalshi's price has been steady (within 1c) for STEADY_S, and in the last JUMP_S seconds JUMP_BOOKS or more
      sportsbooks moved JUMP or more our way (devigged), and those books' lowest new price is EDGE above Kalshi's ask + fee.
      Kalshi being steady first matters: most books FOLLOW Kalshi by 10-35 s, and a book catching up with an old move is no signal.
Sell: as a taker when Kalshi's bid is within CLOSE of the books and pays PROFIT or more after fees. If the books come back down under our
      cost, sell once Kalshi is steady and pays about what the books say; never sell far under the books. Otherwise hold.
One contract, one position per game, MAX_RISK in open bets, LOSS_LIMIT. data/jump_stop blocks new buys; open bets are still managed.
usage: python3 jump_bot.py [--live] | --report [--live]
"""
import collections, os, statistics, sys, threading, time
import odds_live as o                                    # reads --live / --report from the command line
import odds_ws as w
import pair98 as p98
from odds_live import add, fee, find, log, rows

STEADY_S, JUMP_S, JUMP, JUMP_BOOKS, EDGE = 30, 15, 0.02, 2, 0.01
CLOSE, PROFIT, CUT, AGAIN_S, MAX_RISK, LOSS_LIMIT = 0.01, 0.01, 0.02, 45, 4.00, 2.00
BETS = "data/jump_live.csv" if o.LIVE else "data/jump_paper.csv"
SALES, STOPFILE = BETS.replace(".csv", "_sold.csv"), "data/jump_stop"
at = lambda L, t: next((p for s, p in reversed(L) if s <= t), None)

class Bot:
    fills = w.Bot.fills
    def __init__(self, x, feed):
        self.x, self.feed, self.cands, self.G, self.have, self.hold = x, feed, [], {}, set(), {}
        self.K, self.B, self.wait, self.jumps = collections.defaultdict(list), collections.defaultdict(list), {}, 0
        done = {y["bet"] for y in rows(SALES)}
        for y in rows(BETS):
            if y["at"] + y["ticker"] not in done: self.hold[y["ticker"]] = y
        self.used = self.have
    def money(self):
        got = {y["bet"]: float(y["got"]) for y in rows(SALES)}; pnl = risk = 0.0
        for y in rows(BETS):
            t, c = y["ticker"], float(y["cost"])
            if y["at"] + t in got: pnl += got[y["at"] + t] - c; continue
            if t not in o.DONE:
                m = self.x.r._get("/markets/" + t, {})["market"]
                if m["status"] in ("finalized", "settled"):
                    o.DONE[t] = float(m.get("settlement_value_dollars") or (m.get("result") == "yes")); self.hold.pop(t, None); log(f"RESULT {y['team']}: {100*(o.DONE[t]-c):+.1f}c")
            if t in o.DONE: pnl += o.DONE[t] - c
            else: risk += c
        return pnl, risk
    def books(self, sport, ms, t):
        """{book: devigged chance of ticker t} now"""
        f = find(self.feed.games(sport), {m["ticker"]: m.get("yes_sub_title") or "" for m in ms})
        return dict(o.fair(f[0], f[1][t])[1]) if f else {}
    def see(self, e, sport, ms, now):
        """remember what Kalshi and every book say; {ticker: (bid, ask, {book: chance})}"""
        Z = {}
        for m in ms:
            t = m["ticker"]; bid, ask = self.x.quote(t)[:2]; P = self.books(sport, ms, t); Z[t] = (bid, ask, P)
            if 0 < bid < ask < 1: self.K[t].append((now, (bid + ask) / 2))
            self.K[t] = [z for z in self.K[t] if now - z[0] < 90]
            for b, p in P.items():
                L = self.B[t, b]
                if not L or abs(L[-1][1] - p) > 1e-9: L.append((now, p))
                while len(L) > 1 and now - L[1][0] > 90: L.pop(0)       # keep the last one from before
        return Z
    def steady(self, t, now):
        L = self.K[t]; M = [p for s, p in L if now - s <= STEADY_S]
        return bool(L) and now - L[0][0] >= STEADY_S and len(M) >= STEADY_S / 6 and max(M) - min(M) <= 0.0101
    def jumped(self, t, P, now):
        """books that moved JUMP or more up in the last JUMP_S, and none of the books that moved went the other way"""
        U = []; D = 0
        for b, p in P.items():
            p0 = at(self.B[t, b], now - JUMP_S)
            if p0 is None: continue
            U += [(b, p)] if p - p0 >= JUMP - 1e-9 else []; D += p - p0 <= -JUMP / 2
        return U if len(U) >= JUMP_BOOKS and not D else []
    def game(self, e, sport, now=None):
        now = now or time.time(); ms = self.G.get(e)
        if not ms: ms = self.G[e] = [{k: m.get(k) for k in ("ticker", "yes_sub_title", "exchange_index")} for m in self.x.markets(e)]
        if len(ms) != 2: return
        Z = self.see(e, sport, ms, now); mine = [m for m in ms if m["ticker"] in self.hold]
        for m in mine: self.sell(m, Z[m["ticker"]], now)
        if mine or e in self.have or now < self.wait.get(e, 0): return
        for m in ms:
            t = m["ticker"]; bid, ask, P = Z[t]; U = self.jumped(t, P, now)
            if not U or not 0 < bid < ask < 1: continue
            v = min(p for _, p in U); edge = v - ask - fee(ask); quiet = self.steady(t, now); self.wait[e] = now + 3
            if now - self.wait.get("say" + t, 0) > 30:
                self.wait["say" + t] = now; self.jumps += 1; log(f"JUMP {m['yes_sub_title']}: {', '.join(f'{b} {100*p:.0f}' for b, p in U)} | Kalshi {100*bid:.0f}/{100*ask:.0f}, {'steady' if quiet else 'already moving'}, {100*edge:+.1f}c after the fee")
            if not quiet or edge < EDGE - 1e-9 or ask - bid > 0.03 or not o.FAIR_LO <= v <= o.FAIR_HI: continue
            pnl, risk = self.money()
            if os.path.exists(STOPFILE) or pnl <= -LOSS_LIMIT or risk + ask > MAX_RISK: log(f"{m['yes_sub_title']}: no new buys (stop file, loss limit or ${MAX_RISK:.0f} in open bets)"); continue
            got, oid = self.fills(t, "bid", ask, m.get("exchange_index") or 0)
            if got[0] <= 0: log(f"{m['yes_sub_title']}: not filled at {100*ask:.0f}c"); continue
            y = dict(at=time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(now)), ticker=t, team=m["yes_sub_title"], books=round(v, 4), cost=round(got[1] + got[2], 4), order=oid, who=" ".join(f"{b}:{p:.3f}" for b, p in U))
            add(BETS, y); self.hold[t] = y; log(f"BOUGHT 1 {y['team']} at {100*got[1]:.0f}c + {100*got[2]:.1f}c fee, books jumped to {100*v:.1f}c" + ("" if o.LIVE else " (paper)")); return
    def sell(self, m, z, now):
        t = m["ticker"]; bid, ask, P = z; y = self.hold[t]; c = float(y["cost"])
        if bid <= 0 or now < self.wait.get("sell" + t, 0): return
        gain = bid - fee(bid) - c; v = statistics.median(P.values()) if len(P) >= 3 else None
        up = gain >= PROFIT - 1e-9 and v is not None and bid >= v - CLOSE - 1e-9
        cut = v is not None and v <= c - CUT and bid >= v - 0.015 and self.steady(t, now)
        if not up and not cut: return
        got, oid = self.fills(t, "ask", bid, m.get("exchange_index") or 0); self.wait["sell" + t] = now + 2
        if got[0] <= 0: log(f"{y['team']}: sale not filled at {100*bid:.0f}c"); return
        add(SALES, dict(at=time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(now)), bet=y["at"] + t, got=round(got[1] - got[2], 4), why="caught up" if up else "books came back", order=oid)); self.hold.pop(t)
        self.wait[t.rsplit("-", 1)[0]] = now + AGAIN_S
        log(f"SOLD 1 {y['team']} at {100*got[1]:.0f}c, {100*(got[1]-got[2]-c):+.1f}c after fees ({'Kalshi caught up' if up else 'the books came back down'})" + ("" if o.LIVE else " (paper)"))
    def loop(self):
        E = {e: o.sport_of(e) for e in list(self.cands) + [t.rsplit("-", 1)[0] for t in self.hold]}; E = {e: s for e, s in E.items() if s}
        self.feed.want(set(E.values()))
        for e, s in E.items():
            if self.wait.get("err" + e, 0) > time.time(): continue
            try: self.game(e, s)
            except Exception as ex: self.wait["err" + e] = time.time() + 10; log(f"error {e}: {type(ex).__name__} {str(ex)[:140]}")
        return E

def report(b):
    pnl, risk = b.money(); S = {y["bet"]: y for y in rows(SALES)}; R = rows(BETS)
    print(f"JUMP bot {'REAL MONEY' if o.LIVE else 'paper'}: {len(R)} bought, {len(S)} sold, result {100*pnl:+.1f}c, ${risk:.2f} in open bets")
    for y in R:
        z = S.get(y["at"] + y["ticker"]); print(f"  {y['at'][11:]} {y['team']} for {100*float(y['cost']):.1f}c, books {100*float(y['books']):.0f}c -> " + (f"{100*(float(z['got'])-float(y['cost'])):+.1f}c, {z['why']}" if z else "open"))

if __name__ == "__main__":
    b = Bot(o.Exchange(), w.Feed())
    if o.REPORT: report(b); sys.exit()
    log(f"{'LIVE' if o.LIVE else 'PAPER'} jump bot: {JUMP_BOOKS}+ books up {100*JUMP:.0f}c in {JUMP_S}s, Kalshi steady {STEADY_S}s, {100*EDGE:.0f}c+ after the fee; max ${MAX_RISK:.0f} open, stop at -${LOSS_LIMIT:.0f}")
    threading.Thread(target=p98.scan, args=(b,), daemon=True).start(); said = 0
    while True:
        t0 = time.time()
        try:
            E = b.loop()
            if t0 - said > 120: said = t0; pnl, risk = b.money(); log(f"{len(E)} live games, one look takes {time.time()-t0:.1f}s, {b.jumps} jumps seen, updates {dict(b.feed.msgs)} | result {100*pnl:+.1f}c, ${risk:.2f} in open bets")
        except Exception as ex: log(f"error {type(ex).__name__} {str(ex)[:140]}")
        time.sleep(max(0.1, 1 - (time.time() - t0)))
