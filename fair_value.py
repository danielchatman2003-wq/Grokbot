"""Fair-value math for a Kalshi 15-minute BTC market. Pure functions only."""
import math
import statistics


def calculate_distance(btc_price: float, floor_strike: float) -> float:
    return btc_price - floor_strike


def estimate_remaining_move(seconds_left: float, vol_per_sqrt_second: float = 0.8) -> float:
    return vol_per_sqrt_second * math.sqrt(max(seconds_left, 1))


def fair_yes_probability(
    btc_price: float,
    floor_strike: float,
    seconds_left: float,
    vol_per_sqrt_second: float = 0.8,
) -> float:
    distance = calculate_distance(btc_price, floor_strike)
    remaining_move = estimate_remaining_move(seconds_left, vol_per_sqrt_second)
    z = distance / remaining_move
    p = 0.5 * (1 + math.erf(z / math.sqrt(2)))
    return min(max(p, 0.01), 0.99)


def settlement_fair_yes(
    price: float,
    strike: float,
    seconds_left: float,
    vol_per_sqrt_second: float,
    window_prices: list[float] | None = None,
) -> float:
    """P(Yes) when settlement = average of the 60 one-second BRTI values before close.

    seconds_left >= 60: averaging the last minute removes some variance:
        Var = vol^2 * (T - 60) + vol^2 * 60 / 3 = vol^2 * (T - 40)
    seconds_left < 60: part of the average is already known (window_prices). The rest is
    projected at the current price; its std shrinks as vol * m^1.5 / (60 * sqrt(3)).
    """
    if seconds_left >= 60:
        mean = price
        std = vol_per_sqrt_second * math.sqrt(max(seconds_left - 40, 1))
    else:
        known = (window_prices or [])[:60]
        m = max(60 - len(known), 0)
        mean = (sum(known) + m * price) / 60
        std = vol_per_sqrt_second * m ** 1.5 / (60 * math.sqrt(3))
    if std <= 1e-9:
        return 0.99 if mean >= strike else 0.01
    p = 0.5 * (1 + math.erf((mean - strike) / std / math.sqrt(2)))
    return min(max(p, 0.01), 0.99)


def rolling_avg_fair_yes(
    rolling_avg: float,
    price: float,
    strike: float,
    seconds_left: float,
    vol_per_sqrt_second: float,
    window_prices: list[float] | None = None,
) -> float:
    """P(Yes) centred on the real-time rolling 60s BRTI average.

    Strike = 60s BRTI average at the open; settlement = 60s BRTI average at the close,
    so fair value compares average to average for the whole market.

    seconds_left >= 60: centre = rolling 60s average, std = vol * sqrt(T - 40)
        (the final minute's averaging removes a third of its variance).
    seconds_left < 60: the rolling window is now the settlement window. Centre = the
        seconds of it already printed plus the rest projected at the live price;
        std shrinks to vol * m^1.5 / (60 * sqrt(3)) for the m seconds still to come.
    """
    if seconds_left >= 60:
        mean = rolling_avg
        std = vol_per_sqrt_second * math.sqrt(max(seconds_left - 40, 1))
    else:
        known = (window_prices or [])[:60]
        m = max(60 - len(known), 0)
        mean = (sum(known) + m * price) / 60
        std = vol_per_sqrt_second * m ** 1.5 / (60 * math.sqrt(3))
    if std <= 1e-9:
        return 0.99 if mean >= strike else 0.01
    p = 0.5 * (1 + math.erf((mean - strike) / std / math.sqrt(2)))
    return min(max(p, 0.01), 0.99)


# Kalshi's market-implied vol / our measured vol, by seconds left (288 settled markets,
# Dec 8-11 2026). The market expects bigger moves early and smaller ones near the close;
# applying this cut our model's error most in the last 1-5 minutes.
VOL_TIME_POINTS = ((60, 0.73), (210, 0.87), (450, 1.04), (750, 1.17), (900, 1.17))


def vol_time_factor(seconds_left: float) -> float:
    pts = VOL_TIME_POINTS
    if seconds_left <= pts[0][0]:
        return pts[0][1]
    for (t0, f0), (t1, f1) in zip(pts, pts[1:]):
        if seconds_left <= t1:
            return f0 + (f1 - f0) * (seconds_left - t0) / (t1 - t0)
    return pts[-1][1]


def calculate_vol_from_prices(prices: list[float]) -> float:
    """
    prices = list of recent 1-minute closes (newest last)
    Returns vol_per_sqrt_second
    """
    if len(prices) < 5:
        return 8.0
    diffs = [prices[i] - prices[i - 1] for i in range(1, len(prices))]
    vol = statistics.stdev(diffs) / math.sqrt(60)
    return max(vol, 0.5)  # floor so flat data can't cause divide-by-zero


def fee(price: float) -> float:
    return 0.07 * price * (1 - price)


if __name__ == "__main__":
    strike = 100_000.0
    prices = [99_950, 99_990, 100_000, 100_010, 100_050]
    times = [900, 300, 60, 10]

    print(f"Strike: {strike:,.0f}   vol_per_sqrt_second: 0.8\n")
    print(f"{'BTC':>9} {'dist':>6} {'secs':>5} {'move':>7} {'P(yes)':>7}")
    for t in times:
        for px in prices:
            d = calculate_distance(px, strike)
            m = estimate_remaining_move(t)
            p = fair_yes_probability(px, strike, t)
            print(f"{px:>9,.0f} {d:>+6.0f} {t:>5} {m:>7.2f} {p:>7.3f}")
        print()

    print("Vol from prices:")
    sample = [100_000, 100_040, 99_980, 100_060, 100_010, 99_930, 100_020, 100_090, 100_030, 99_990]
    v = calculate_vol_from_prices(sample)
    print(f"  sample closes -> vol {v:.2f}, 15-min move {estimate_remaining_move(900, v):.0f}")
    print(f"  too few prices -> {calculate_vol_from_prices([100_000, 100_010])}")
    print(f"  flat prices    -> {calculate_vol_from_prices([100_000] * 10)}")
    print(f"  P(yes) +$50, 900s, vol {v:.2f} -> {fair_yes_probability(100_050, 100_000, 900, v):.3f}\n")

    print("Fee per contract:")
    for price in [0.10, 0.25, 0.50, 0.75, 0.90]:
        print(f"  price {price:.2f} -> fee {fee(price):.4f}")
