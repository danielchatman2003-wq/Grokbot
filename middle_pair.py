"""REAL MONEY, one pair only: 1 Yes on the low line + 1 No on the high line of the same game (a middle).
Rests a limit order on each side. When one side fills, takes the other right away if the pair stays at or under MAX_C. If neither has filled by the
deadline, takes both at the asking price under the same limit. Never buys more than 1 of each, never loads, never sells. Any surprise: cancel, stop, say so.
  python3 middle_pair.py LOW_TICKER HIGH_TICKER MAX_C DEADLINE_EPOCH --live"""
import sys, time, uuid, requests
from kalshi_client import KalshiREST
from mm_live import Net, Halt
def log(s): print(time.strftime("%m-%d %H:%M:%S"), s, flush=True)
cents = lambda x: round(float(x) * 100, 2)
class Pair:
    def __init__(self, net, low, high, max_c, deadline, sleep=time.sleep, clock=time.time):
        self.n, self.T, self.max, self.end, self.sleep, self.clock = net, {"yes": low, "no": high}, max_c, deadline, sleep, clock
        self.oid = {}; self.paid = {}; self.xi = {}
    def quote(self, leg):
        """what this side costs: waiting price, asking price"""
        m = self.n.get(f"/markets/{self.T[leg]}")["market"]; self.xi[leg] = m.get("exchange_index") or 0
        if m["status"] != "active": raise Halt(f"{self.T[leg]} is not trading")
        b, a = cents(m["yes_bid_dollars"]), cents(m["yes_ask_dollars"]); return (b, a) if leg == "yes" else (round(100 - a, 2), round(100 - b, 2))
    def order(self, leg, px, wait):
        b = {"ticker": self.T[leg], "client_order_id": "mid-" + uuid.uuid4().hex, "side": "bid" if leg == "yes" else "ask", "count": "1.00", "price": f"{(px if leg == 'yes' else 100 - px) / 100:.4f}",
             "self_trade_prevention_type": "taker_at_cross", "exchange_index": self.xi[leg], **({"time_in_force": "good_till_canceled", "expiration_time": int(self.end) + 60, "post_only": True, "cancel_order_on_pause": True} if wait else {"time_in_force": "immediate_or_cancel"})}
        st, d = self.n.send("POST", "/portfolio/events/orders", b)
        if st >= 300:
            if wait and "post only cross" in str(d).lower(): return 0.0
            raise Halt(f"order rejected: {st} {str(d)[:160]}")
        if wait: self.oid[leg] = d["order_id"]
        got = float(d.get("fill_count") or 0)
        if got >= .995 and not wait: p = 100 * float(d["average_fill_price"]); self.fill(leg, p if leg == "yes" else 100 - p, "at the asking price")
        return got
    def fill(self, leg, p, how): self.paid[leg] = round(p, 2); log(f"BOUGHT 1 {leg.capitalize()} at {p:g}c ({how}) | {self.T[leg]}")
    def check(self, leg):
        """has the waiting order filled? True also when it is gone without filling"""
        if leg not in self.oid: return True
        o = self.n.get(f"/portfolio/orders/{self.oid[leg]}")["order"]
        if float(o.get("fill_count_fp") or 0) >= .995:
            p = cents(o["yes_price_dollars"]); del self.oid[leg]; self.fill(leg, p if leg == "yes" else 100 - p, "waiting order"); return True
        if o["status"] != "resting": del self.oid[leg]; return True
        return False
    def pull(self, leg):
        """cancel the waiting order, and know for sure whether it filled first"""
        for _ in range(20):
            if self.check(leg): return
            self.n.send("DELETE", f"/portfolio/events/orders/{self.oid[leg]}", None, {"market_ticker": self.T[leg], "exchange_index": self.xi[leg]}); self.sleep(.3)
        raise Halt("unknown fill state: an order would not cancel")
    def take(self, leg):
        """buy this side at the asking price if the pair stays inside the limit"""
        other = self.paid.get("no" if leg == "yes" else "yes"); ask = self.quote(leg)[1]
        if other is None or other + ask > self.max + 1e-6: return False
        self.pull(leg)
        if leg in self.paid: return True
        self.order(leg, ask, False); return leg in self.paid
    def run(self):
        h = self.n.holding(); r = [o for o in self.n.resting() if o["ticker"] in self.T.values()]
        if any(t in h for t in self.T.values()) or r: raise Halt("something is already held or waiting in these markets")
        Q = {l: self.quote(l) for l in self.T}; log(f"waiting price {Q['yes'][0]:g}c Yes + {Q['no'][0]:g}c No, asking {Q['yes'][1]:g}c + {Q['no'][1]:g}c, pair limit {self.max:g}c")
        told = 0
        while len(self.paid) < 2:
            late = self.clock() >= self.end
            for l in self.T: self.check(l)
            if len(self.paid) == 1:
                l = "no" if "yes" in self.paid else "yes"
                if not self.take(l):
                    px = min(self.quote(l)[0], self.max - sum(self.paid.values()))
                    if late: self.pull(l); raise_ = l not in self.paid
                    else:
                        raise_ = False
                        if l not in self.oid: self.order(l, px, True)
                    if late and raise_: raise Halt(f"only the {'No' if l == 'yes' else 'Yes'} side filled: the other side would put the pair over {self.max:g}c")
            elif not self.paid:
                Q = {l: self.quote(l) for l in self.T}
                if late:
                    for l in self.T: self.pull(l)
                    if self.paid: continue
                    if Q["yes"][1] + Q["no"][1] > self.max + 1e-6: raise Halt(f"bought nothing: the pair now costs {Q['yes'][1] + Q['no'][1]:g}c, over the {self.max:g}c limit")
                    if self.order("no", Q["no"][1], False) < .995: raise Halt("bought nothing: the asking price moved")
                else:
                    for l in self.T:
                        if l not in self.oid and sum(x[0] for x in Q.values()) <= self.max: self.order(l, Q[l][0], True)
                    if self.clock() - told > 120: told = self.clock(); log(f"waiting | Yes {Q['yes'][0]:g}/{Q['yes'][1]:g}  No {Q['no'][0]:g}/{Q['no'][1]:g}")
            self.sleep(1.5)
        log(f"PAIR DONE: {self.paid['yes']:g}c Yes + {self.paid['no']:g}c No = {sum(self.paid.values()):g}c | held on Kalshi: {self.n.holding()}")
    def go(self):
        try: self.run()
        except BaseException as e:
            log(f"STOPPED: {e or type(e).__name__}")
            for l in list(self.oid):
                try: self.pull(l)
                except Exception as x: log(f"could not confirm the {l} order: {x}")
            log(f"bought so far {self.paid} | held on Kalshi: {self.n.holding()} | waiting orders {[o['ticker'] for o in self.n.resting()]}")
if __name__ == "__main__":
    if "--live" not in sys.argv: sys.exit(__doc__)
    Pair(Net(KalshiREST()), sys.argv[1], sys.argv[2], float(sys.argv[3]), float(sys.argv[4])).go()
