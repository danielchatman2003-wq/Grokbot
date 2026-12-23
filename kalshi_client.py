"""Kalshi API access: your API key (signed requests) and the 15-minute BTC market."""
import base64
import os
import time
from datetime import datetime

import requests
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa

REST_BASE = "https://api.elections.kalshi.com"
API_PREFIX = "/trade-api/v2"
WS_URL = "wss://external-api-ws.kalshi.com/trade-api/ws/v2"
WS_PATH = "/trade-api/ws/v2"


def load_kalshi_key():
    """Key ID and private key from ~/.kalshi/ (or KALSHI_API_KEY_ID / KALSHI_PRIVATE_KEY_PATH)."""
    key_id = os.environ.get("KALSHI_API_KEY_ID") or open(os.path.expanduser("~/.kalshi/key_id")).read().strip()
    key_path = os.environ.get("KALSHI_PRIVATE_KEY_PATH", os.path.expanduser("~/.kalshi/private_key.pem"))
    with open(key_path, "rb") as f:
        key = serialization.load_pem_private_key(f.read(), None)
    return key_id, key


def signed_headers(key_id, key, method: str, path: str) -> dict:
    """Kalshi auth headers. path = URL path without query string, e.g. /trade-api/v2/markets"""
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
        self.s = requests.Session()

    def _get(self, path: str, params: dict | None = None) -> dict:
        full = API_PREFIX + path
        for attempt in range(5):           # back off on rate limits (429) instead of crashing
            r = self.s.get(REST_BASE + full, params=params,
                           headers=signed_headers(self.key_id, self.key, "GET", full), timeout=10)
            if r.status_code != 429:
                break
            time.sleep(0.5 * 2 ** attempt)
        r.raise_for_status()
        return r.json()

    def ws_headers(self) -> dict:
        return signed_headers(self.key_id, self.key, "GET", WS_PATH)

    def balance(self) -> str:
        return self._get("/portfolio/balance").get("balance_dollars")

    def top_of_book(self, ticker: str) -> dict:
        """Best YES/NO bids with sizes; asks follow from YES + NO = $1."""
        ob = self._get(f"/markets/{ticker}/orderbook", {"depth": 10}).get("orderbook_fp", {})
        def best(side):
            lv = [(float(p), float(s)) for p, s in ob.get(f"{side}_dollars") or []]
            return max(lv) if lv else (None, 0.0)
        (yb, ys), (nb, ns) = best("yes"), best("no")
        return {"yes_bid": yb, "yes_bid_size": ys, "no_bid": nb, "no_bid_size": ns,
                "yes_ask": None if nb is None else 1 - nb, "no_ask": None if yb is None else 1 - yb}

    def position(self, ticker: str) -> float:
        """Contracts held in this market: positive = YES, negative = NO."""
        for p in self._get("/portfolio/positions", {"ticker": ticker}).get("market_positions", []):
            if p.get("ticker") == ticker:
                return float(p.get("position_fp") or 0)
        return 0.0

    def current_btc15_market(self) -> dict | None:
        """The open KXBTC15M market that closes soonest (ticker, floor_strike = price to beat, close_time...)."""
        data = self._get("/markets", {"series_ticker": "KXBTC15M", "status": "open", "limit": 20})
        now = time.time()
        # Kalshi keeps a market 'open' for a few seconds after its close time: skip those
        markets = [m for m in data.get("markets", []) if m.get("floor_strike") is not None
                   and datetime.fromisoformat(m["close_time"].replace("Z", "+00:00")).timestamp() > now]
        return min(markets, key=lambda m: m["close_time"]) if markets else None
