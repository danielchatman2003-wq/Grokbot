"""Health check: run both price feeds for 30s and print prices, feed ages and volatility.

No trading logic.
"""
import asyncio

from fair_value import calculate_vol_from_prices
from price_feeds import PriceState, start_feeds

RUN_SECONDS = 30
PRINT_EVERY = 2
STALE_AFTER = 5.0  # seconds without an update counts as unhealthy


def fmt(x):
    return f"{x:>10,.2f}" if x is not None else "       n/a"


async def main():
    state = PriceState()
    tasks = await start_feeds(state)
    startup_vol = calculate_vol_from_prices(list(state.minute_closes))
    print(f"[startup] initial vol {startup_vol:.2f} from {len(state.minute_closes)} closes\n")
    stale_count = 0
    try:
        for i in range(RUN_SECONDS // PRINT_EVERY):
            await asyncio.sleep(PRINT_EVERY)
            closes = list(state.minute_closes)
            vol = calculate_vol_from_prices(closes)
            vol_note = "" if len(closes) >= 5 else " (fallback: <5 closes)"
            ages = {k: state.age(k) for k in ("coinbase", "brti", "avg")}
            stale = [k for k, a in ages.items() if a > STALE_AFTER]
            stale_count += bool(stale)
            print(f"[{(i + 1) * PRINT_EVERY:>2}s] "
                  f"CB {fmt(state.coinbase_price)} ({ages['coinbase']:4.1f}s) | "
                  f"BRTI {fmt(state.brti_price)} ({ages['brti']:4.1f}s) | "
                  f"avg60 {fmt(state.brti_avg_60s)} ({ages['avg']:4.1f}s) | "
                  f"vol {vol:5.2f} from {len(closes)} closes{vol_note}"
                  + (f"  STALE: {', '.join(stale)}" if stale else ""))
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    print("\nRESULT:", "HEALTHY" if stale_count == 0 else f"{stale_count} checks had a stale feed")


if __name__ == "__main__":
    asyncio.run(main())
