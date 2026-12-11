"""Kalshi auth + REST helpers (market lookup, IOC orders). One keep-alive session for speed."""
import base64
import os
import time
import uuid

import requests
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa

REST_BASE = "https://api.elections.kalshi.com"
API_PREFIX = "/trade-api/v2"


def load_kalshi_key():
    key_id = os.environ.get("KALSHI_API_KEY_ID") or open(os.path.expanduser("~/.kalshi/key_id")).read().strip()
    key_path = os.environ.get("KALSHI_PRIVATE_KEY_PATH", os.path.expanduser("~/.kalshi/private_key.pem"))
    with open(key_path, "rb") as f:
        key = serialization.load_pem_private_key(f.read(), None)
    return key_id, key


def signed_headers(key_id, key, method: str, path: str) -> dict:
    """path = URL path without query string, e.g. /trade-api/v2/portfolio/orders"""
    ts = str(int(time.time() * 1000))
    msg = (ts + method + path).encode()
    if isinstance(key, rsa.RSAPrivateKey):
        sig = key.sign(msg, padding.PSS(mgf=padding.MGF1(hashes.SHA256()),
                                        salt_length=padding.PSS.DIGEST_LENGTH), hashes.SHA256())
    else:  # Ed25519
        sig = key.sign(msg)
    return {
        "KALSHI-ACCESS-KEY": key_id,
        "KALSHI-ACCESS-SIGNATURE": base64.b64encode(sig).decode(),
        "KALSHI-ACCESS-TIMESTAMP": ts,
    }


class KalshiREST:
    def __init__(self):
        self.key_id, self.key = load_kalshi_key()
        self.s = requests.Session()  # keep-alive: avoids a TLS handshake on every order

    def _get(self, path: str, params: dict | None = None) -> dict:
        full = API_PREFIX + path
        r = self.s.get(REST_BASE + full, params=params,
                       headers=signed_headers(self.key_id, self.key, "GET", full), timeout=10)
        r.raise_for_status()
        return r.json()

    def warm(self) -> None:
        """Open the TLS connection ahead of the first order."""
        self._get("/exchange/status")

    def current_btc15_market(self) -> dict | None:
        """The open KXBTC15M market that closes soonest."""
        data = self._get("/markets", {"series_ticker": "KXBTC15M", "status": "open", "limit": 20})
        markets = [m for m in data.get("markets", []) if m.get("floor_strike") is not None]
        return min(markets, key=lambda m: m["close_time"]) if markets else None

    def market_position(self, ticker: str) -> float:
        """Net contracts held in this market: + = YES, - = NO (0 if none)."""
        d = self._get("/portfolio/positions", {"ticker": ticker})
        for p in d.get("market_positions", []):
            if p.get("ticker") == ticker:
                return float(p.get("position_fp") or 0)
        return 0.0

    def market_position_detail(self, ticker: str) -> tuple[float, float]:
        """(net contracts: + = YES, - = NO; $ cost of that position per Kalshi's market_exposure)."""
        d = self._get("/portfolio/positions", {"ticker": ticker})
        for p in d.get("market_positions", []):
            if p.get("ticker") == ticker:
                return float(p.get("position_fp") or 0), float(p.get("market_exposure_dollars") or 0)
        return 0.0, 0.0

    def place_ioc(self, ticker: str, side: str, price: float, count: int, exchange_index: int = -1) -> dict:
        """Buy `count` contracts of `side` ('yes'/'no') at up to `price` dollars, immediate-or-cancel.

        V2 API: everything is on the YES book. Buying YES = bid at the YES price;
        buying NO at p = ask on YES at 1 - p.
        """
        full = API_PREFIX + "/portfolio/events/orders"
        book_side, yes_px = ("bid", price) if side == "yes" else ("ask", 1 - price)
        body = {
            "ticker": ticker,
            "client_order_id": str(uuid.uuid4()),
            "side": book_side,
            "count": f"{count:.2f}",
            "price": f"{yes_px:.4f}",
            "time_in_force": "immediate_or_cancel",
            "self_trade_prevention_type": "taker_at_cross",
            "exchange_index": exchange_index,  # markets live on shards; -1 auto-routes by ticker
        }
        r = self.s.post(REST_BASE + full, json=body,
                        headers=signed_headers(self.key_id, self.key, "POST", full), timeout=5)
        try:
            data = r.json()
        except ValueError:
            data = {"raw": r.text}
        data["_http_status"] = r.status_code
        return data


class KalshiAsync:
    """Non-blocking order API (V2) for the market maker: many orders/cancels in flight at once."""

    def __init__(self, key_id, key):
        import aiohttp
        self.key_id, self.key = key_id, key
        self._aiohttp = aiohttp
        self.session = None

    async def open(self):
        if self.session is None:
            self.session = self._aiohttp.ClientSession(
                base_url=REST_BASE, timeout=self._aiohttp.ClientTimeout(total=5),
                connector=self._aiohttp.TCPConnector(limit=20, keepalive_timeout=60))

    async def close(self):
        if self.session:
            await self.session.close()
            self.session = None

    async def _req(self, method: str, path: str, body: dict | None = None, params: dict | None = None) -> dict:
        full = API_PREFIX + path
        async with self.session.request(method, full, json=body, params=params,
                                        headers=signed_headers(self.key_id, self.key, method, full)) as r:
            try:
                data = await r.json(content_type=None)
            except Exception:
                data = {"raw": await r.text()}
            if not isinstance(data, dict):
                data = {"data": data}
            data["_http_status"] = r.status
            return data

    async def create(self, ticker: str, side: str, price: float, count: int, exchange_index: int,
                     post_only: bool = True, order_group_id: str | None = None) -> dict:
        """side = 'bid' or 'ask' on the YES book; price = YES price in dollars. Resting GTC order."""
        body = {"ticker": ticker, "client_order_id": str(uuid.uuid4()), "side": side,
                "count": f"{count:.2f}", "price": f"{price:.4f}", "time_in_force": "good_till_canceled",
                "post_only": post_only, "self_trade_prevention_type": "taker_at_cross",
                "cancel_order_on_pause": True, "exchange_index": exchange_index}
        if order_group_id:
            body["order_group_id"] = order_group_id
        return await self._req("POST", "/portfolio/events/orders", body)

    async def ioc(self, ticker: str, side: str, price: float, count: float, exchange_index: int) -> dict:
        """Take liquidity now: side 'bid' buys YES up to price, 'ask' sells YES (buys NO) down to price."""
        body = {"ticker": ticker, "client_order_id": str(uuid.uuid4()), "side": side,
                "count": f"{count:.2f}", "price": f"{price:.4f}", "time_in_force": "immediate_or_cancel",
                "self_trade_prevention_type": "taker_at_cross", "exchange_index": exchange_index}
        return await self._req("POST", "/portfolio/events/orders", body)

    async def amend(self, order_id: str, ticker: str, side: str, price: float, count: int,
                    exchange_index: int) -> dict:
        body = {"ticker": ticker, "side": side, "price": f"{price:.4f}", "count": f"{count:.2f}",
                "exchange_index": exchange_index}
        return await self._req("POST", f"/portfolio/events/orders/{order_id}/amend", body)

    async def cancel(self, order_id: str, ticker: str, exchange_index: int) -> dict:
        return await self._req("DELETE", f"/portfolio/events/orders/{order_id}",
                               params={"market_ticker": ticker, "exchange_index": exchange_index})

    async def cancel_all(self) -> dict:
        return await self._req("DELETE", "/portfolio/events/orders")

    async def create_order_group(self, contracts_limit: int, exchange_index: int) -> dict:
        return await self._req("POST", "/portfolio/order_groups/create",
                               {"contracts_limit": contracts_limit, "exchange_index": exchange_index})


def filled_count(order_resp: dict) -> float:
    if order_resp.get("fill_count") is not None:  # V2 response shape
        return float(order_resp["fill_count"])
    o = order_resp.get("order") or {}
    for k in ("fill_count_fp", "fill_count"):
        if o.get(k) is not None:
            return float(o[k])
    return 0.0
