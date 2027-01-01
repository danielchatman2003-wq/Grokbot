"""Seven exchanges' free BTC-USD order books, joined into one price the way Kalshi's index (BRTI) is built. Read-only, no keys, no orders.
index(): all bids and asks within DEPTH of the middle are put in one book; the middle price at every size is averaged, small sizes counting most."""
import asyncio, json, math, time
import numpy as np, websockets

STALE_S, DEPTH, STEP = 6.0, 0.005, 0.25
URL = {"coinbase": ("wss://ws-feed.exchange.coinbase.com", {"type": "subscribe", "product_ids": ["BTC-USD"], "channels": ["level2_batch"]}),
       "kraken": ("wss://ws.kraken.com/v2", {"method": "subscribe", "params": {"channel": "book", "symbol": ["BTC/USD"], "depth": 500}}),
       "bitstamp": ("wss://ws.bitstamp.net", {"event": "bts:subscribe", "data": {"channel": "order_book_btcusd"}}),
       "gemini": ("wss://api.gemini.com/v1/marketdata/BTCUSD?heartbeat=true", None),
       "crypto.com": ("wss://stream.crypto.com/exchange/v1/market", {"id": 1, "method": "subscribe", "params": {"channels": ["book.BTC_USD.50"], "book_subscription_type": "SNAPSHOT", "book_update_frequency": 500}}),
       "lmax": ("wss://public-data-api.london-digital.lmax.com/v1/web-socket", {"type": "SUBSCRIBE", "channels": [{"name": "ORDER_BOOK", "instruments": ["btc-usd"]}]}),
       "bullish": ("wss://api.exchange.bullish.com/trading-api/v1/market-data/orderbook", {"jsonrpc": "2.0", "type": "command", "method": "subscribe", "params": {"topic": "l2Orderbook", "symbol": "BTCUSD"}, "id": "1"})}
NAMES = list(URL)

class Book:
    def __init__(self): self.b, self.a, self.at = {}, {}, 0.0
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
            for s, n in ((k.b, True), (k.a, False)):                                     # only 500 levels a side are kept up to date
                if len(s) > 500:
                    for p in sorted(s, reverse=n)[500:]: del s[p]
    elif x == "bitstamp":
        if d.get("event") == "data": k.b = {f(p): f(q) for p, q in d["data"]["bids"]}; k.a = {f(p): f(q) for p, q in d["data"]["asks"]}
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

def curve(P, Q, V):
    """price of the next coin after V have traded; P best first"""
    c = np.cumsum(Q); i = np.searchsorted(c, V, side="right"); return np.where(i < len(P), P[np.minimum(i, len(P) - 1)], np.nan)

def consolidated(books):
    """BRTI-like price of a list of books, or None"""
    M = [m for m in (k.mid() for k in books) if m]
    if not M: return None
    m = float(np.median(M)); B = [(p, q) for k in books for p, q in list(k.b.items()) if p > m * (1 - DEPTH)]; A = [(p, q) for k in books for p, q in list(k.a.items()) if p < m * (1 + DEPTH)]
    if len(B) < 5 or len(A) < 5: return None
    B, A = np.array(sorted(B, reverse=True)), np.array(sorted(A)); cap = lambda q: np.minimum(q, (z := np.sort(q[:50])[:47]).mean() + 5 * z.std() + 0.01)      # one huge order can't rule the price
    qb, qa = cap(B[:, 1]), cap(A[:, 1]); V = np.arange(0, min(qb.sum(), qa.sum()), STEP)
    b, a = curve(B[:, 0], qb, V), curve(A[:, 0], qa, V); ok = ~np.isnan(a + b) & (a / ((a + b) / 2) - 1 < DEPTH)
    if not ok.any(): return None
    V, mid = V[ok], ((a + b) / 2)[ok]; w = np.exp(-V / (0.3 * max(V[-1], 1.0))); return float((mid * w).sum() / w.sum())

class Books:
    def __init__(self, names=NAMES, log=print): self.K = {x: Book() for x in names}; self.log = log; self.T = []; self.drops = {x: 0 for x in names}
    def start(self): self.T = [asyncio.create_task(self.feed(x)) for x in self.K]
    async def feed(self, x):
        u, sub = URL[x]
        while True:
            k = self.K[x]
            try:
                async with websockets.connect(u, ping_interval=None if x == "lmax" else 20, max_size=None, max_queue=None) as ws:
                    k.b, k.a = {}, {}
                    if sub: await ws.send(json.dumps(sub))
                    async for raw in ws:
                        d = json.loads(raw)
                        if x == "crypto.com" and d.get("method") == "public/heartbeat": await ws.send(json.dumps({"id": d["id"], "method": "public/respond-heartbeat"})); continue
                        parse(x, d, k); k.at = time.time()
            except Exception as e: self.drops[x] += 1; self.log(f"{x} order book dropped ({type(e).__name__} {str(e)[:80]}), reconnecting")
            k.at = 0.0; await asyncio.sleep(2)
    def fresh(self, now): return {x: k for x, k in self.K.items() if now - k.at < STALE_S and k.mid()}
    def index(self, now): F = self.fresh(now); return consolidated(list(F.values())) if len(F) >= 3 else None
