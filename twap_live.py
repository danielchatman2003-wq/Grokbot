"""Live rolling 60s TWAP of Coinbase and BRTI, measured from the current market's price to beat."""
import asyncio, sys, time
from datetime import datetime
from kalshi_client import KalshiREST
from price_feeds import PriceState, run_coinbase, run_kalshi_brti


async def main(seconds: float, every: float) -> None:
    m = KalshiREST().current_btc15_market()
    K = float(m["floor_strike"])
    close = datetime.fromisoformat(m["close_time"].replace("Z", "+00:00")).timestamp()
    s = PriceState()
    tasks = [asyncio.create_task(run_coinbase(s)), asyncio.create_task(run_kalshi_brti(s))]
    print(f"{m['ticker']}  K = {K:,.2f}")
    t0 = time.time()
    while time.time() - t0 < seconds:
        await asyncio.sleep(every)
        now = time.time()
        cb, br = s.cb_twap.value(now), s.brti_twap.value(now)
        if cb is None or br is None:
            continue
        print(f"{datetime.utcnow():%H:%M:%S} {close - now:4.0f}s left | "
              f"CB last {s.coinbase_price:,.2f} ({s.coinbase_price - K:+7.2f}) TWAP {cb:,.2f} ({cb - K:+7.2f}) "
              f"[{s.cb_twap.coverage(now):2.0f}s] | BRTI TWAP {br:,.2f} ({br - K:+7.2f}) "
              f"[{s.brti_twap.coverage(now):2.0f}s] | CB-BRTI {cb - br:+.2f}")
    for t in tasks:
        t.cancel()


if __name__ == "__main__":
    asyncio.run(main(float(sys.argv[1]) if len(sys.argv) > 1 else 75, 5))
