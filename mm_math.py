"""The market maker's math, as given by the user on 2027-01-01. Don't change it without asking them.
One change since, which they approved: the clock in the fair value counts the 60-second settlement average."""
import math
from collections import deque
from dataclasses import dataclass

SECONDS_PER_YEAR = 31_536_000.0


@dataclass
class QuoteOutput:
    fair_yes: float          # Unskewed fair YES price in cents (0-100)
    skewed_yes: float        # Inventory-adjusted center in cents
    yes_bid: int | None      # Resting YES limit buy price in cents (1-98) or None
    no_bid: int | None       # Resting NO limit buy price in cents (1-98) or None
    yes_size: int            # Contracts to quote on YES
    no_size: int             # Contracts to quote on NO
    should_quote: bool       # False if cutoff or volatility pause is active


def norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def calc_realized_vol(prices: deque[float], interval_sec: float = 1.0) -> float:
    if len(prices) < 30:
        return 0.60

    returns = [
        math.log(prices[i] / prices[i - 1])
        for i in range(1, len(prices))
        if prices[i - 1] > 0
    ]
    if not returns:
        return 0.60

    mean_r = sum(returns) / len(returns)
    var = sum((r - mean_r) ** 2 for r in returns) / len(returns)
    vol = math.sqrt(var * (SECONDS_PER_YEAR / interval_sec))
    return max(0.25, min(1.50, vol))


def calc_fair_yes_cents(
    spot: float,
    strike: float,
    seconds_left: float,
    annual_vol: float,
    final_minute_prints: list[float] | None = None,
) -> float:
    if seconds_left <= 0:
        if final_minute_prints:
            avg = sum(final_minute_prints) / len(final_minute_prints)
            return 100.0 if avg >= strike else 0.0
        return 100.0 if spot >= strike else 0.0

    # Standard binary diffusion (> 60s remaining)
    if seconds_left > 60 or not final_minute_prints:
        # The market settles on the average of the last 60 seconds, which moves as much as a price
        # 40 seconds earlier would (changed 2027-01-01, the user's go-ahead: "Fix the clock")
        t = (seconds_left - 40.0 if seconds_left > 60 else seconds_left / 3.0) / SECONDS_PER_YEAR
        denom = annual_vol * math.sqrt(t)
        if denom == 0:
            return 100.0 if spot >= strike else 0.0
        d = math.log(spot / strike) / denom
        return norm_cdf(d) * 100.0

    # Final 60-second Asian averaging window
    n = len(final_minute_prints)
    rem = 60 - n
    if rem <= 0:
        avg = sum(final_minute_prints) / n
        return 100.0 if avg >= strike else 0.0

    req_avg = (60.0 * strike - sum(final_minute_prints)) / rem
    if req_avg <= 0:
        return 100.0

    t_eff = (rem / 3.0) / SECONDS_PER_YEAR
    denom = annual_vol * math.sqrt(t_eff)
    d_final = math.log(spot / req_avg) / denom
    return norm_cdf(d_final) * 100.0


def generate_quotes(
    spot: float,
    strike: float,
    seconds_left: float,
    annual_vol: float,
    net_yes_inventory: int,         # Positive = net YES, Negative = net NO
    base_size: int = 10,            # Contracts per quote
    max_inventory: int = 30,        # Hard net position cap
    half_spread_cents: float = 2.0, # Minimum half-spread around skewed fair value
    skew_per_contract: float = 0.08,# Cents to shift center per net contract held
    cutoff_seconds: float = 90.0,   # Cancel all quotes at 13:30 mark
    spot_1s_jump: float = 0.0,      # Absolute $ move in last 1 second
    max_1s_jump: float = 40.0,      # Jump pause threshold ($)
    final_minute_prints: list[float] | None = None,
) -> QuoteOutput:
    fair_yes = calc_fair_yes_cents(
        spot, strike, seconds_left, annual_vol, final_minute_prints
    )

    # Kill switches: end-of-window cutoff or sudden spot spike
    if seconds_left <= cutoff_seconds or abs(spot_1s_jump) >= max_1s_jump:
        return QuoteOutput(
            fair_yes=fair_yes,
            skewed_yes=fair_yes,
            yes_bid=None,
            no_bid=None,
            yes_size=0,
            no_size=0,
            should_quote=False,
        )

    # Widen spread dynamically when volatility is elevated (> 60% baseline)
    vol_mult = max(1.0, annual_vol / 0.60)
    adj_half_spread = half_spread_cents * vol_mult

    # Shift center down if long YES, up if short YES (long NO)
    skewed_yes = fair_yes - (net_yes_inventory * skew_per_contract)
    skewed_yes = max(2.0, min(98.0, skewed_yes))

    raw_yes_bid = math.floor(skewed_yes - adj_half_spread)
    raw_no_bid = math.floor((100.0 - skewed_yes) - adj_half_spread)

    # Enforce minimum 2-cent gross spread & prevent self-trade (yes_bid + no_bid <= 98)
    while raw_yes_bid + raw_no_bid > 98:
        if net_yes_inventory >= 0:
            raw_yes_bid -= 1
        else:
            raw_no_bid -= 1

    # Apply hard inventory caps & clamp to valid Kalshi cent bounds [1, 98]
    yes_bid = raw_yes_bid if (1 <= raw_yes_bid <= 98 and net_yes_inventory < max_inventory) else None
    no_bid = raw_no_bid if (1 <= raw_no_bid <= 98 and net_yes_inventory > -max_inventory) else None

    # Trim quote size so a fill cannot breach max_inventory
    yes_size = min(base_size, max(0, max_inventory - net_yes_inventory)) if yes_bid else 0
    no_size = min(base_size, max(0, max_inventory + net_yes_inventory)) if no_bid else 0

    return QuoteOutput(
        fair_yes=round(fair_yes, 2),
        skewed_yes=round(skewed_yes, 2),
        yes_bid=yes_bid,
        no_bid=no_bid,
        yes_size=yes_size,
        no_size=no_size,
        should_quote=(yes_bid is not None or no_bid is not None),
    )
