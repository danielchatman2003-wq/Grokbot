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

    def place_ioc(self, ticker: str, side: str, price: float, count: int, exchange_index: int = -1) -> dict:
        """Buy `count` contracts of `side` ('yes'/'no') at up to `price` dollars, immediate-or-cancel."""
        full = API_PREFIX + "/portfolio/orders"
        body = {
            "ticker": ticker,
            "client_order_id": str(uuid.uuid4()),
            "action": "buy",
            "side": side,
            "count": count,
            f"{side}_price_dollars": f"{price:.4f}",
            "time_in_force": "immediate_or_cancel",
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


def filled_count(order_resp: dict) -> float:
    o = order_resp.get("order") or {}
    for k in ("fill_count_fp", "fill_count"):
        if o.get(k) is not None:
            return float(o[k])
    return 0.0
