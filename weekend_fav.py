"""Kalshi 15-minute crypto windows, weekend favorite, hold to the end. PAPER ONLY: no order code in this file.
Rule (found by searching ~1 million rules on Nov 19 - Dec 22, 2026 windows):
  Saturday and Sunday (UTC), 6, 7 and 8 minutes after a window opens: if one side can be bought for 80c up to 95c and the
  gap between buy and sell is 4c or less, buy it once at the asking price and hold to the end.
  python3 weekend_fav.py [--hours 24]     python3 weekend_fav.py --report"""
import csv, datetime as dt, os, sys, time
from kalshi_client import KalshiREST

COINS = "BTC ETH SOL XRP DOGE BNB HYPE ZEC".split()
LOW, HIGH, MINUTES, MAX_GAP, SIZE = 80.0, 95.0, (6, 7, 8), 4.0, 1
LATE_S = 8.0          # a check more than this late is skipped, not guessed
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "weekend_fav_paper.csv")
COLS = ["close", "coin", "ticker", "side", "paid_c", "fee_c", "minute", "ask_size", "result", "pnl_c"]


def fee(p):
    return 7 * p / 100 * (1 - p / 100)


def weekend(close):
    return dt.datetime.fromtimestamp(close, dt.timezone.utc).weekday() >= 5


def pick(yes_bid, yes_ask):
    """(side, price in cents) or None. Prices in cents."""
    if not 0 < yes_bid < yes_ask < 100 or yes_ask - yes_bid > MAX_GAP:
        return None
    for side, p in (("yes", yes_ask), ("no", round(100 - yes_bid, 2))):
        if LOW <= p < HIGH:
            return side, p
    return None


def best(book):
    """best yes bid, best yes ask (cents), and how many contracts wait at each"""
    y, n = book.get("yes_dollars") or [], book.get("no_dollars") or []
    if not y or not n:
        return None
    return 100 * float(y[-1][0]), round(100 - 100 * float(n[-1][0]), 2), float(y[-1][1]), float(n[-1][1])


def load():
    if not os.path.exists(OUT):
        return []
    with open(OUT) as f:
        return list(csv.DictReader(f))


def save(rows):
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT + ".tmp", "w", newline="") as f:
        w = csv.DictWriter(f, COLS); w.writeheader(); w.writerows(rows)
    os.replace(OUT + ".tmp", OUT)


def log(*a):
    print(dt.datetime.now(dt.timezone.utc).strftime("%m-%d %H:%M:%S"), *a, flush=True)


def settle(r, rows):
    for x in rows:
        if x["result"] == "" and time.time() > float(x["close"]) + 20:
            m = r._get("/markets/" + x["ticker"], {})["market"]
            if m.get("result") in ("yes", "no"):
                x["result"] = m["result"]
                x["pnl_c"] = "%.2f" % ((100 if m["result"] == x["side"] else 0) - float(x["paid_c"]) - float(x["fee_c"]))
                save(rows); log("PAPER", x["coin"], x["side"], "at", x["paid_c"], "finished", x["result"], x["pnl_c"] + "c")


def report(rows):
    d = [x for x in rows if x["pnl_c"] != ""]
    v = [float(x["pnl_c"]) for x in d]
    if not v:
        return "no finished paper trades yet, %d open" % len(rows)
    return "%d finished, won %d (%.0f%%), paid %.1fc on average, %+.1fc total after fees, %+.2fc each, %d open" % (
        len(v), sum(p > 0 for p in v), 100 * sum(p > 0 for p in v) / len(v), sum(float(x["paid_c"]) for x in d) / len(d), sum(v), sum(v) / len(v), len(rows) - len(d))


def main(hours):
    r, rows, end = KalshiREST(), load(), time.time() + hours * 3600
    log("PAPER weekend favorite started, no real orders")
    while time.time() < end:
        now = time.time(); opened = now // 900 * 900; close = opened + 900
        due = [m for m in MINUTES if 0 <= now - opened - 60 * m < LATE_S]
        try:
            if due and weekend(close):
                have = {x["ticker"] for x in rows}; T = {}
                for c in COINS:
                    for m in r._get("/markets", {"series_ticker": f"KX{c}15M", "status": "open", "limit": 5})["markets"]:
                        if abs(dt.datetime.fromisoformat(m["close_time"].replace("Z", "+00:00")).timestamp() - close) < 2 and m["ticker"] not in have:
                            T[m["ticker"]] = c
                if T:
                    for o in r._get("/markets/orderbooks", {"tickers": list(T)})["orderbooks"]:
                        b = best(o["orderbook_fp"]); p = b and pick(b[0], b[1])
                        if p:
                            size = b[3] if p[0] == "yes" else b[2]
                            if size >= SIZE:
                                rows.append(dict(zip(COLS, [close, T[o["ticker"]], o["ticker"], p[0], p[1], "%.2f" % fee(p[1]), due[0], size, "", ""])))
                                save(rows); log("PAPER buy", T[o["ticker"]], p[0], "at", p[1], "minute", due[0])
                time.sleep(max(0, opened + 60 * due[0] + LATE_S + .5 - time.time()))
            else:
                settle(r, rows); time.sleep(1 if any(0 < opened + 60 * m - now < 20 for m in MINUTES) else 5)
        except Exception as e:
            log("problem:", type(e).__name__, str(e)[:120]); time.sleep(3)
    settle(r, rows); log("finished:", report(rows))


if __name__ == "__main__":
    if "--report" in sys.argv:
        print(report(load()))
    else:
        main(float(sys.argv[sys.argv.index("--hours") + 1]) if "--hours" in sys.argv else 24)
