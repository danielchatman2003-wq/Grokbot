"""Our own BTC benchmark: seven exchanges' free order books put through the official CME CF Real Time Index formula. Read-only, no keys, no orders.
1 collect every exchange's bids and asks   2 join them in one book, cap giant orders, cancel out orders that overlap   3 average the middle price at every
size down to DEPTH away, small sizes counting most. An exchange is left out only as the rulebook says: silent for STALE_S, crossed, or ODD away from the others."""
import asyncio, json, math, time
import numpy as np, websockets

STALE_S, DEPTH, ODD = 10.0, 0.005, 0.05
URL = {"coinbase": ("wss://ws-feed.exchange.coinbase.com", {"type": "subscribe", "product_ids": ["BTC-USD"], "channels": ["level2_batch"]}),
       "kraken": ("wss://ws.kraken.com/v2", {"method": "subscribe", "params": {"channel": "book", "symbol": ["BTC/USD"], "depth": 1000}}),
       "bitstamp": ("wss://ws.bitstamp.net", {"event": "bts:subscribe", "data": {"channel": "order_book_btcusd"}}),
       "gemini": ("wss://api.gemini.com/v1/marketdata/BTCUSD?heartbeat=true", None),
       "crypto.com": ("wss://stream.crypto.com/exchange/v1/market", {"id": 1, "method": "subscribe", "params": {"channels": ["book.BTC_USD.50"], "book_subscription_type": "SNAPSHOT", "book_update_frequency": 500}}),
       "lmax": ("wss://public-data-api.london-digital.lmax.com/v1/web-socket", {"type": "SUBSCRIBE", "channels": [{"name": "ORDER_BOOK", "instruments": ["btc-usd"]}]}),
       "bullish": ("wss://api.exchange.bullish.com/trading-api/v1/market-data/orderbook", {"jsonrpc": "2.0", "type": "command", "method": "subscribe", "params": {"topic": "l2Orderbook", "symbol": "BTCUSD"}, "id": "1"})}
NAMES = list(URL)

class Book:
    def __init__(self): self.b, self.a, self.at, self.deep = {}, {}, 0.0, ({}, {})
    def put(self, bid, p, q):
        d = self.b if bid else self.a
        if q > 0: d[p] = q
        else: d.pop(p, None)
    def best(self): return (max(self.b), min(self.a)) if self.b and self.a else None
    def mid(self): t = self.best(); return (t[0] + t[1]) / 2 if t and t[0] < t[1] else None

def parse(x, d, k):
    """one message of exchange x into book k"""
    f = float
    if x == "coinbase":
        if d["type"] == "snapshot": k.b = {f(p): f(q) for p, q in d["bids"]}; k.a = {f(p): f(q) for p, q in d["asks"]}
        elif d["type"] == "l2update":
            for s, p, q in d["changes"]: k.put(s == "buy", f(p), f(q))
        elif d["type"] == "error": raise RuntimeError(str(d)[:120])
    elif x == "kraken":
        if d.get("success") is False: raise RuntimeError(str(d)[:120])
        if d.get("channel") == "book":
            m = d["data"][0]
            if d["type"] == "snapshot": k.b, k.a = {}, {}
            for s in ("bids", "asks"):
                for l in m[s]: k.put(s == "bids", f(l["price"]), f(l["qty"]))
            for s, n in ((k.b, True), (k.a, False)):                                     # only 1000 levels a side are kept up to date
                if len(s) > 1000:
                    for p in sorted(s, reverse=n)[1000:]: del s[p]
    elif x == "bitstamp":
        if d.get("event") == "data" and d["channel"].startswith("diff"):                 # changes at every depth: the levels under the best 100 build up from these
            for t, z in zip(k.deep, ("bids", "asks")):
                for p, q in d["data"][z]:
                    if f(q) > 0: t[f(p)] = f(q)
                    else: t.pop(f(p), None)
        elif d.get("event") == "data":
            b, a = ({f(p): f(q) for p, q in d["data"][z]} for z in ("bids", "asks")); lo, hi = min(b), max(a)
            k.b = {**{p: q for p, q in k.deep[0].items() if p < lo}, **b}; k.a = {**{p: q for p, q in k.deep[1].items() if p > hi}, **a}
        elif d.get("event") == "bts:request_reconnect": raise RuntimeError("asked to reconnect")
    elif x == "gemini":
        for e in d.get("events", []):
            if e["type"] == "change": k.put(e["side"] == "bid", f(e["price"]), f(e["remaining"]))
    elif x == "crypto.com":
        if d.get("result"): m = d["result"]["data"][-1]; k.b = {f(l[0]): f(l[1]) for l in m["bids"]}; k.a = {f(l[0]): f(l[1]) for l in m["asks"]}
    elif x == "lmax":
        if d["type"] == "ORDER_BOOK": k.b = {f(l["price"]): f(l["quantity"]) for l in d["bids"]}; k.a = {f(l["price"]): f(l["quantity"]) for l in d["asks"]}
    elif x == "bullish":
        if d.get("type") == "snapshot" and "bids" in d["data"]:
            for s in ("bids", "asks"): v = d["data"][s]; z = {f(p): f(q) for p, q in zip(v[::2], v[1::2])}; setattr(k, s[0], z)

def levels(d, lo, hi):
    P = np.fromiter(d.keys(), float, len(d)); Q = np.fromiter(d.values(), float, len(d)); m = (P >= lo) & (P <= hi) & (Q > 0); return P[m], Q[m]
def side(parts, bid):
    """all exchanges' levels at one price added up, best price first"""
    P = np.concatenate([p for p, _ in parts]); Q = np.concatenate([q for _, q in parts]); U, n = np.unique(P, return_inverse=True); S = np.bincount(n, Q, len(U))
    return (U[::-1], S[::-1]) if bid else (U, S)
def sample(P, Q, bid):                                                                   # Eq. 4a, 4b
    n = int((P >= 0.95 * P[0]).sum() if bid else (P <= 1.05 * P[0]).sum()); return Q[:max(n, min(len(P), 50))]
def winsor(S):                                                                           # Eq. 4d-4h: trimmed mean, winsorized set, its standard deviation
    S = np.sort(S); n = len(S); k = n // 100; W = S.copy()
    if k: W[:k] = S[k]; W[n - k:] = S[n - k - 1]
    return S[k:n - k].mean(), W, W.std(ddof=1) if n > 1 else 0.0
def size_cap(B, A): m, _, sd = winsor(np.concatenate([sample(*B, True), sample(*A, False)])); return m + 5 * sd      # Eq. 5
def uncross(B, A):
    """Section 4.1.1 step 2a: orders that could trade with each other are taken out"""
    bp, bq, ap, aq = B[0], B[1].copy(), A[0], A[1].copy(); i = j = 0
    while i < len(bp) and j < len(ap) and bp[i] >= ap[j]:
        x = min(bq[i], aq[j]); bq[i] -= x; aq[j] -= x
        if bq[i] <= 1e-12: i += 1
        if aq[j] <= 1e-12: j += 1
    return (bp[i:], bq[i:]), (ap[j:], aq[j:])
def spacing(B, A):                                                                       # Eq. 6a-7
    lev = min(B[1].sum(), A[1].sum()) / 100; b, a = sample(*B, True), sample(*A, False); S = b if b.sum() < a.sum() else a; n = len(S)
    if n < 4: return min(lev, S.min())
    _, W, sd = winsor(S); h = 1.06 * sd * n ** -0.2
    if h <= 0: return min(lev, W[0])
    g = np.linspace(W[0], W[-1], 400); c, e = np.histogram(W, 800); z = (e[1:] + e[:-1]) / 2; u = c > 0; f = (np.exp(-((g[:, None] - z[None, u]) / h) ** 2 / 2) * c[u]).sum(1); return min(lev, max(float(g[f.argmax()]), 1e-4))

def consolidated(books, full=False):
    """The CME CF Real Time Index formula (methodology v17.0, 21 Sept 2026) on a list of books, or None"""
    M = [(k, m) for k in books if (m := k.mid())]
    if not M: return None
    md = float(np.median([m for _, m in M])); B = side([levels(k.b, md * 0.9, md * 1.1) for k, _ in M], True); A = side([levels(k.a, md * 0.9, md * 1.1) for k, _ in M], False)
    if not len(B[0]) or not len(A[0]): return None
    C = size_cap(B, A); B, A = uncross((B[0], np.minimum(B[1], C)), (A[0], np.minimum(A[1], C)))
    if not len(B[0]) or not len(A[0]): return None
    s = spacing(B, A); cb, ca = np.cumsum(B[1]), np.cumsum(A[1]); n = int(min(cb[-1], ca[-1]) / s + 1e-9); V = s * np.arange(1, max(min(n, 200000), 1) + 1)
    at = lambda P, c: P[np.minimum(np.searchsorted(c, V - 1e-12), len(P) - 1)]; a, b = at(A[0], ca), at(B[0], cb); mid = (a + b) / 2; bad = np.flatnonzero(a / mid - 1 > DEPTH)     # Eq. 1
    n = max(int(bad[0]), 1) if len(bad) else len(V); V, mid = V[:n], mid[:n]; w = np.exp(-V / (0.3 * V[-1])); x = float((mid * w).sum() / w.sum())                                 # Eq. 2, 3
    return (x, {"cap": C, "spacing": s, "depth": float(V[-1]), "bid": float(B[0][0]), "ask": float(A[0][0])}) if full else x

class Books:
    def __init__(self, names=NAMES, log=print): self.K = {x: Book() for x in names}; self.log = log; self.T = []; self.odd = set(); self.drops = {x: 0 for x in names}
    def start(self): self.T = [asyncio.create_task(self.feed(x)) for x in self.K]
    async def feed(self, x):
        u, sub = URL[x]
        while True:
            k = self.K[x]
            try:
                async with websockets.connect(u, ping_interval=None if x == "lmax" else 20, max_size=None, max_queue=None) as ws:
                    k.b, k.a, k.deep = {}, {}, ({}, {})
                    if sub: await ws.send(json.dumps(sub))
                    if x == "bitstamp": await ws.send(json.dumps({"event": "bts:subscribe", "data": {"channel": "diff_order_book_btcusd"}}))
                    async for raw in ws:
                        d = json.loads(raw)
                        if x == "crypto.com" and d.get("method") == "public/heartbeat": await ws.send(json.dumps({"id": d["id"], "method": "public/respond-heartbeat"})); continue
                        parse(x, d, k); k.at = time.time()
            except Exception as e: self.drops[x] += 1; self.log(f"{x} order book dropped ({type(e).__name__} {str(e)[:80]}), reconnecting")
            k.at = 0.0; await asyncio.sleep(2)
    def fresh(self, now): return {x: k for x, k in self.K.items() if now - k.at < STALE_S and k.mid()}
    def index(self, now, full=False):
        F = self.fresh(now)
        if len(F) < 3: return None
        m = {x: k.mid() for x, k in F.items()}; md = float(np.median(list(m.values())))
        for x, v in m.items():                                                           # Section 5.3
            d = abs(v / md - 1)
            if d > ODD: self.odd.add(x)
            elif d < ODD / 2: self.odd.discard(x)
        return consolidated([k for x, k in F.items() if x not in self.odd], full)
