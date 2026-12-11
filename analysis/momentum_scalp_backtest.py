"""Backtest: momentum scalping on KXBTC15M using 1-minute data.

Signal: how far BTC's distance from K moved over the last minute (Coinbase closes).
  move >= +threshold -> buy YES at the ask;  move <= -threshold -> buy NO at the ask.
Exit: sell back at the bid after `hold` minutes (or at settlement if the market ends first).
Costs: real bid/ask from Kalshi candles + taker fee 0.07*p*(1-p) on entry and on exit.

1-minute resolution is coarse: a real bot enters seconds after the move, not at the
minute close, so treat this as a rough first look, not a final answer.

Usage: python analysis/momentum_scalp_backtest.py [num_markets]   (default 288 = 3 days)
"""
import json
import os
import statistics
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from analysis.market_pricing import coinbase_candles, iso_s, settled_markets  # noqa: E402
from fair_value import fee  # noqa: E402
from kalshi_client import KalshiREST  # noqa: E402

CACHE = os.path.join(os.path.dirname(__file__), "output", "scalp_cache.json")
THRESHOLDS = (25, 50, 75, 100, 150)
HOLDS = (1, 2, 3)


def load_data(n: int) -> list[dict]:
    if os.path.exists(CACHE):
        data = json.load(open(CACHE))
        if len(data) >= n:
            return data[:n]
    rest = KalshiREST()
    markets = settled_markets(rest, n)
    candles = coinbase_candles(min(iso_s(m["open_time"]) for m in markets) - 120,
                               max(iso_s(m["close_time"]) for m in markets))
    out = []
    for i, m in enumerate(markets):
        o, c = iso_s(m["open_time"]), iso_s(m["close_time"])
        try:
            d = rest._get(f"/series/KXBTC15M/markets/{m['ticker']}/candlesticks",
                          {"start_ts": int(o), "end_ts": int(c), "period_interval": 1})
        except Exception as e:
            print(f"  {m['ticker']} failed: {e!r}")
            continue
        mins = []
        for x in d.get("candlesticks", []):
            e = int(x["end_period_ts"])
            cb = candles.get(e - 60)
            mins.append({"t": e,
                         "bid": float(x["yes_bid"].get("close_dollars") or 0),
                         "ask": float(x["yes_ask"].get("close_dollars") or 0),
                         "btc": cb[3] if cb else None})
        out.append({"ticker": m["ticker"], "K": float(m["floor_strike"]), "close": c,
                    "yes_won": m["result"] == "yes", "minutes": mins,
                    "btc_open": (candles.get(int(o) - 60) or [None] * 4)[3]})
        if (i + 1) % 25 == 0:
            print(f"  loaded {i + 1}/{len(markets)}")
        time.sleep(0.05)
    os.makedirs(os.path.dirname(CACHE), exist_ok=True)
    json.dump(out, open(CACHE, "w"))
    return out


def side_prices(mn: dict, side: str) -> tuple[float, float]:
    """(ask to buy, bid to sell) for the chosen side."""
    if side == "yes":
        return mn["ask"], mn["bid"]
    return 1 - mn["bid"], 1 - mn["ask"]


def backtest(data: list[dict], threshold: float, hold: int, fade: bool = False) -> list[float]:
    pnl = []
    for mk in data:
        mins, K = mk["minutes"], mk["K"]
        prev_btc = mk["btc_open"]
        i = 0
        while i < len(mins):
            mn = mins[i]
            if mn["btc"] is None or prev_btc is None:
                prev_btc = mn["btc"]
                i += 1
                continue
            move = mn["btc"] - prev_btc  # change in distance from K over the last minute
            prev_btc = mn["btc"]
            if abs(move) < threshold or mk["close"] - mn["t"] < 60:
                i += 1
                continue
            side = "yes" if (move > 0) != fade else "no"
            entry, _ = side_prices(mn, side)
            if not (0.02 <= entry <= 0.98) or mn["bid"] <= 0 or mn["ask"] >= 1:
                i += 1
                continue
            j = i + hold
            if j < len(mins) and mins[j]["bid"] > 0 and mins[j]["ask"] < 1:
                _, exit_px = side_prices(mins[j], side)
                exit_fee = fee(exit_px)
            else:  # held to settlement: pays $1 or $0, no exit fee
                won = mk["yes_won"] if side == "yes" else not mk["yes_won"]
                exit_px, exit_fee = (1.0 if won else 0.0), 0.0
            pnl.append(exit_px - entry - fee(entry) - exit_fee)
            i = j + 1  # one position at a time per market
            if i - 1 < len(mins):
                prev_btc = mins[min(i - 1, len(mins) - 1)]["btc"]
    return pnl


def main(n: int) -> None:
    data = load_data(n)
    print(f"{len(data)} markets\n")
    for label, fade in (("MOMENTUM (buy the direction BTC just moved)", False),
                        ("FADE (bet against the move)", True)):
        print(f"=== {label} ===")
        print(f"{'move/min':>8} {'hold':>4} {'trades':>6} {'win%':>5} {'avg P&L':>8} {'total':>7} {'worst':>6}")
        for th in THRESHOLDS:
            for h in HOLDS:
                p = backtest(data, th, h, fade)
                if not p:
                    continue
                print(f"{'$' + str(th):>8} {h:>3}m {len(p):>6} {100 * sum(x > 0 for x in p) / len(p):>4.0f}% "
                      f"{100 * statistics.mean(p):>+7.2f}c {sum(p):>+7.2f} {100 * min(p):>+5.0f}c")
        print()


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 288)
