"""OBI bot: Coinbase order book imbalance -> expected BTC move -> Kalshi IOC when it creates edge.

How it trades:
  1. Coinbase level2 book (50ms batches) -> OBI within $band of mid, cached on every update.
  2. Expected move = beta * OBI, where beta ($ per unit of OBI over the next H seconds) is
     fitted live from this run's own data. Nothing is assumed.
  3. That move is added to the BRTI estimate / rolling average, fair value is recomputed,
     and the normal edge check + IOC runs (same hot path as bot.py).
  4. It only trades when OBI is strong (|OBI| >= threshold) AND the live fit says OBI really
     predicts moves (t-stat >= MIN_T, beta > 0). Until then it only measures.

Every second it logs (mid, OBI per band) to analysis/output/obi_samples.csv for later study.

DRY RUN by default. --live sends real orders.
"""
import argparse
import asyncio
import csv
import math
import os
import time
from collections import deque

from bot import Bot
from coinbase_book import OBI_BANDS, CoinbaseBook, run_coinbase_book

HORIZONS_S = (5, 10, 30)
MIN_T = 3.0            # fit must be at least this significant before trading
MIN_SAMPLES = 300      # seconds of data before the fit is trusted
CSV_PATH = os.path.join(os.path.dirname(__file__), "analysis", "output", "obi_samples.csv")


def fit(xs: list[float], ys: list[float], horizon: int) -> dict | None:
    """OLS y = a + b*x. t-stat uses n/horizon effective samples (overlapping windows)."""
    n = len(xs)
    if n < 30:
        return None
    mx, my = sum(xs) / n, sum(ys) / n
    sxx = sum((x - mx) ** 2 for x in xs)
    syy = sum((y - my) ** 2 for y in ys)
    if sxx == 0 or syy == 0:
        return None
    sxy = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    b = sxy / sxx
    r = sxy / math.sqrt(sxx * syy)
    n_eff = max(n / horizon, 3)
    t = r * math.sqrt((n_eff - 2) / max(1 - r * r, 1e-9))
    return {"beta": b, "r": r, "t": t, "n": n}


class OBIBot(Bot):
    def __init__(self, live, edge, count, max_pos, band: int, horizon: int, threshold: float):
        super().__init__(live, edge, count, max_pos)
        self.band, self.horizon, self.threshold = band, horizon, threshold
        self.cb_book = CoinbaseBook()
        self.obi: float | None = None
        self.samples: deque = deque(maxlen=3600)  # (t, mid, {band: obi}) once per second, 1 hour
        self.fits: dict = {}
        self.trading_fit: dict | None = None

    # hot path: every Coinbase book batch -> cache OBI -> evaluate
    def on_cb_book(self, t_recv_ns: int) -> None:
        self.obi = self.cb_book.obi(self.band)
        self.on_update("obi", t_recv_ns)

    def signal(self) -> tuple[float, bool]:
        f, o = self.trading_fit, self.obi
        if f is None or o is None or abs(o) < self.threshold or self.cb_book.ts < time.time() - 1:
            return 0.0, False
        if f["t"] < MIN_T or f["beta"] <= 0 or f["n"] < MIN_SAMPLES:
            return 0.0, False
        return f["beta"] * o, True

    # off the hot path
    async def run_sampler(self) -> None:
        os.makedirs(os.path.dirname(CSV_PATH), exist_ok=True)
        new = not os.path.exists(CSV_PATH)
        with open(CSV_PATH, "a", newline="") as fh:
            w = csv.writer(fh)
            if new:
                w.writerow(["ts", "mid", *[f"obi_{b}" for b in OBI_BANDS]])
            while True:
                await asyncio.sleep(1)
                if not self.cb_book.ready:
                    continue
                mid = self.cb_book.mid()
                obis = self.cb_book.all_obi()
                if mid is None or None in obis.values():
                    continue
                now = time.time()
                self.samples.append((now, mid, obis))
                w.writerow([f"{now:.3f}", f"{mid:.2f}", *[f"{obis[b]:.4f}" for b in OBI_BANDS]])
                fh.flush()

    async def run_calibration(self) -> None:
        while True:
            await asyncio.sleep(10)
            s = list(self.samples)
            fits = {}
            for h in HORIZONS_S:
                pairs = [(s[i], s[i + h]) for i in range(len(s) - h)
                         if abs(s[i + h][0] - s[i][0] - h) < 1.5]  # skip gaps
                for b in OBI_BANDS:
                    xs = [a[2][b] for a, _ in pairs]
                    ys = [c[1] - a[1] for a, c in pairs]
                    fits[(b, h)] = fit(xs, ys, h)
            self.fits = fits
            self.trading_fit = fits.get((self.band, self.horizon))

    async def run_obi_status(self) -> None:
        while True:
            await asyncio.sleep(30)
            print(f"[obi] now OBI${self.band} {self.obi if self.obi is not None else float('nan'):+.2f} | "
                  f"{len(self.samples)}s of samples | trading on ${self.band} band, {self.horizon}s horizon, "
                  f"|OBI| >= {self.threshold}")
            print("      band horizon   beta($/OBI)      r   t-stat   n")
            for (b, h), f in sorted(self.fits.items()):
                if f:
                    mark = " <- trading fit" if (b, h) == (self.band, self.horizon) else ""
                    print(f"      ${b:<4} {h:>4}s   {f['beta']:>+10.2f}  {f['r']:>+6.3f}  {f['t']:>+6.2f}  {f['n']:>5}{mark}")
            f = self.trading_fit
            ok = f and f["t"] >= MIN_T and f["beta"] > 0 and f["n"] >= MIN_SAMPLES
            print(f"      signal {'ENABLED' if ok else 'not proven yet: measuring only'}")

    def extra_tasks(self) -> list:
        return [run_coinbase_book(self.cb_book, self.on_cb_book),
                self.run_sampler(), self.run_calibration(), self.run_obi_status()]


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--live", action="store_true", help="send real orders (default: dry run)")
    ap.add_argument("--edge", type=float, default=0.05, help="min edge after fees, $ per contract")
    ap.add_argument("--count", type=int, default=1)
    ap.add_argument("--max-pos", type=int, default=5)
    ap.add_argument("--band", type=int, default=25, choices=OBI_BANDS, help="OBI band in $ around mid")
    ap.add_argument("--horizon", type=int, default=10, choices=HORIZONS_S, help="seconds ahead OBI predicts")
    ap.add_argument("--threshold", type=float, default=0.3, help="min |OBI| to act on")
    ap.add_argument("--seconds", type=float, default=None)
    a = ap.parse_args()
    bot = OBIBot(a.live, a.edge, a.count, a.max_pos, a.band, a.horizon, a.threshold)
    asyncio.run(bot.run(a.seconds))
