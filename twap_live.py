"""Live view: Coinbase mid and its rolling 60s TWAP, measured from the price to beat, the fair
YES/NO they imply, and Kalshi's own YES and NO mids next to them."""
import asyncio, sys, time
from datetime import datetime, timezone
from kalshi_client import KalshiREST
from coinbase_book import CoinbaseBook, run_coinbase_book
from price_feeds import PriceState, run_kalshi_brti, load_coinbase_closes
from fair_value import calculate_vol_from_prices, settlement_fair_yes, vol_time_factor


def kalshi_mids(rest: KalshiREST, ticker: str):
    ob = rest._get(f"/markets/{ticker}/orderbook", {"depth": 1})["orderbook_fp"]
    if not ob.get("yes_dollars") or not ob.get("no_dollars"):
        return None
    yb, nb = float(ob["yes_dollars"][-1][0]), float(ob["no_dollars"][-1][0])
    return yb, 1 - nb, nb, 1 - yb   # YES bid, YES ask, NO bid, NO ask


async def main(seconds: float, every: float) -> None:
    rest = KalshiREST()
    m = rest.current_btc15_market()
    K = float(m["floor_strike"])
    close = datetime.fromisoformat(m["close_time"].replace("Z", "+00:00")).timestamp()
    vol = calculate_vol_from_prices(load_coinbase_closes(60))
    book, s = CoinbaseBook(), PriceState()
    tasks = [asyncio.create_task(run_coinbase_book(book)), asyncio.create_task(run_kalshi_brti(s))]
    print(f"{m['ticker']}  K = {K:,.2f}  vol {vol:.2f}")
    t0 = time.time()
    while time.time() - t0 < seconds:
        await asyncio.sleep(every)
        now = time.time()
        mid, tw = book.mid(), book.mid_twap.value(now)  # all reads below use one fresh `now`
        if mid is None or tw is None:
            continue
        T = close - now
        V = vol * vol_time_factor(T)
        fair = settlement_fair_yes(mid, K, T, V, None) if T >= 60 else float("nan")
        km = await asyncio.to_thread(kalshi_mids, rest, m["ticker"])
        now = time.time()
        kal = "Kalshi book empty"
        if km:
            yb, ya, nb, na = km
            kal = (f"Kalshi YES {yb:.3f}/{ya:.3f} mid {(yb + ya) / 2:.3f} | NO {nb:.3f}/{na:.3f} "
                   f"mid {(nb + na) / 2:.3f}")
        print(f"{datetime.now(timezone.utc):%H:%M:%S} {T:4.0f}s | CB mid {mid:,.2f} ({mid - K:+7.2f}) "
              f"micro {book.micro() - K:+7.2f} | mid TWAP {tw - K:+7.2f} [{book.mid_twap.coverage(now):2.0f}s] "
              f"| BRTI TWAP {(s.brti_twap.value(now) or float('nan')) - K:+7.2f} | fair YES {fair:.3f} "
              f"NO {1 - fair:.3f} | {kal}")
    for t in tasks:
        t.cancel()


if __name__ == "__main__":
    asyncio.run(main(float(sys.argv[1]) if len(sys.argv) > 1 else 75, 5))
