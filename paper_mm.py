"""Paper market maker for KXBTC15M, driven by the BRTI quoting block. No real orders.

Quotes (re-decided every second):
  YES bid at Kalshi's best YES bid, if reservation YES - bid >= MIN_EDGE
  NO  bid at Kalshi's best NO  bid, if reservation NO  - bid >= MIN_EDGE
  reservation YES = BRTI fair P(YES) - INV_SKEW * (YES held - NO held); size 1, net limit MAX_INV.
  No quoting with fair outside 3-97c, or in the last STOP_S seconds. Positions are held to settlement.

Fills come from Kalshi's public trade tape (polled every second):
  a taker buying NO  hits YES bids at yes_price;  a taker buying YES hits NO bids at no_price.
Two paper accounts run side by side, because we cannot see our place in the queue:
  'touch'   fills when a trade prints AT our price or better (front of queue: optimistic)
  'through' fills only when a trade prints THROUGH our price (back of queue: what live trading matched)
Maker fee is 0 (your account). Settlement pays $1 per winning contract.
Position is one net number, as on Kalshi: buying NO while holding YES closes YES. Each fill is at most
1 contract and never more than the trade's own size.
"""
import time
from collections import deque
from datetime import datetime

MIN_EDGE = 0.01
INV_SKEW = 0.01
MAX_INV = 5
STOP_S = 30


class PaperAccount:
    """One net position, like Kalshi: + = YES contracts held, - = NO contracts held.
    Buying NO while holding YES closes YES (and vice versa); a closed YES+NO pair is worth $1,
    so its profit (1 - YES price - NO price) is realized at once."""

    def __init__(self, mode: str):
        self.mode = mode
        self.pos = 0.0                           # net contracts: + YES / - NO
        self.cash = 0.0                          # in YES terms: buy YES at p -> -p; buy NO at q -> +(1-q) and pos -1
        self.fills = []                          # (t, side, price, mid_at_fill)
        self.settled_pnl = 0.0
        self.markets = 0

    @property
    def net(self) -> float:
        return self.pos

    def holds(self) -> str:
        return "flat" if abs(self.pos) < 1e-9 else f"{abs(self.pos):g} {'YES' if self.pos > 0 else 'NO'}"

    def fill(self, side: str, price: float, size: float, mid: float | None, log) -> None:
        if side == "YES":
            self.pos += size; self.cash -= size * price
        else:
            self.pos -= size; self.cash += size * (1 - price)
        self.pos = round(self.pos, 6)
        self.fills.append((time.time(), side, price, mid))
        log(f"PAPER FILL [{self.mode}] BUY {size:g} {side} @ {100*price:.1f}c | now holds {self.holds()}")

    def mark(self, yes_mid: float | None) -> float | None:
        """P&L of this market so far, open position marked at Kalshi's mid."""
        return None if yes_mid is None else self.cash + self.pos * yes_mid

    def settle(self, result: str, log) -> None:
        pnl = self.cash + self.pos * (result == "yes")
        self.settled_pnl += pnl
        self.markets += 1
        log(f"PAPER SETTLE [{self.mode}] result {result.upper()} | held {self.holds()} | "
            f"{len(self.fills)} fills | market P&L {100*pnl:+.1f}c | total {100*self.settled_pnl:+.1f}c over {self.markets} markets")
        self.pos = self.cash = 0.0
        self.fills = []


class PaperMM:
    def __init__(self, log=print):
        self.log = log
        self.accts = {m: PaperAccount(m) for m in ("touch", "through")}
        self.quotes = {"YES": None, "NO": None}  # price we are resting at, per side (same for both accounts)
        self.since = {"YES": 0.0, "NO": 0.0}     # when each quote went up at that price
        self.started = time.time()
        self.ticker = None
        self.seen = set()
        self.mids = deque(maxlen=900)            # (t, yes_mid) for markouts
        self.pending = []                        # (ticker, {mode: account snapshot}) awaiting result

    # ---------- quoting ----------
    def requote(self, fair: float | None, book: dict | None, left: float) -> None:
        old = self.quotes
        self.quotes = {"YES": None, "NO": None}
        try:
            self._requote(fair, book, left)
        finally:
            for s in self.quotes:                # a trade only counts after our quote was up at that price
                if self.quotes[s] is not None and self.quotes[s] != old.get(s):
                    self.since[s] = time.time()

    def _requote(self, fair: float | None, book: dict | None, left: float) -> None:
        if fair is None or not book or left < STOP_S or not (0.03 <= fair <= 0.97):
            return
        if book["yes_bid"] is not None and book["yes_ask"] is not None:
            self.mids.append((time.time(), (book["yes_bid"] + book["yes_ask"]) / 2))
        # the two accounts can hold different inventory; quote each side if either account can and wants to
        for side, bid in (("YES", book["yes_bid"]), ("NO", book["no_bid"])):
            if bid is None:
                continue
            ok = False
            for a in self.accts.values():
                r = fair - INV_SKEW * a.net
                val = r if side == "YES" else 1 - r
                room = a.net < MAX_INV if side == "YES" else a.net > -MAX_INV
                ok |= room and val - bid >= MIN_EDGE
            if ok:
                self.quotes[side] = bid

    # ---------- fills from the public tape ----------
    def on_trades(self, trades: list[dict], fair: float | None) -> None:
        mid = self.mids[-1][1] if self.mids else None
        for t in reversed(trades):               # oldest first
            if t["trade_id"] in self.seen:
                continue
            self.seen.add(t["trade_id"])
            side = "YES" if t["taker_side"] == "no" else "NO"     # which resting bid the taker hit
            px = float(t["yes_price_dollars"] if side == "YES" else t["no_price_dollars"])
            q = self.quotes[side]
            if q is None or fair is None:
                continue
            ts = datetime.fromisoformat(t["created_time"].replace("Z", "+00:00")).timestamp()
            if ts < self.since[side]:
                continue
            for a in self.accts.values():
                r = fair - INV_SKEW * a.net
                val = r if side == "YES" else 1 - r
                room = a.net < MAX_INV if side == "YES" else a.net > -MAX_INV
                if not room or val - q < MIN_EDGE:
                    continue
                if (a.mode == "touch" and px <= q + 1e-9) or (a.mode == "through" and px < q - 1e-9):
                    room_left = MAX_INV - a.net if side == "YES" else MAX_INV + a.net
                    size = min(1.0, float(t["count_fp"]), room_left)
                    if size > 1e-6:
                        a.fill(side, q, size, mid, self.log)
        if len(self.seen) > 20000:
            self.seen = set(list(self.seen)[-5000:])

    # ---------- rollover / settlement ----------
    def new_market(self, ticker: str) -> None:
        if self.ticker and any(a.pos or a.fills for a in self.accts.values()):
            snap = {m: a for m, a in self.accts.items()}
            self.pending.append((self.ticker, snap))
            self.accts = {m: PaperAccount(m) for m in ("touch", "through")}
            for m in self.accts:                 # carry running totals forward
                self.accts[m].settled_pnl = snap[m].settled_pnl
                self.accts[m].markets = snap[m].markets
        self.ticker = ticker
        self.quotes = {"YES": None, "NO": None}
        self.mids.clear()

    def settle_pending(self, rest) -> None:
        still = []
        for ticker, snap in self.pending:
            try:
                m = rest._get(f"/markets/{ticker}", {})["market"]
            except Exception:
                still.append((ticker, snap)); continue
            res = m.get("result")
            if res in ("yes", "no"):
                for mode, a in snap.items():
                    a.settle(res, self.log)
                    self.accts[mode].settled_pnl += a.settled_pnl - self.accts[mode].settled_pnl
                    self.accts[mode].markets = a.markets
            else:
                still.append((ticker, snap))
        self.pending = still

    # ---------- report ----------
    def markout(self, a: PaperAccount, after_s: float = 30) -> str:
        diffs = []
        for t, side, px, _ in a.fills:
            later = [m for (tt, m) in self.mids if tt >= t + after_s]
            if later:
                m = later[0]
                diffs.append((m - px) if side == "YES" else ((1 - m) - px))
        return f"{100*sum(diffs)/len(diffs):+.1f}c (n={len(diffs)})" if diffs else "n/a"

    def report(self, yes_mid: float | None) -> list[str]:
        q = " ".join(f"{s} bid {100*p:.1f}c" if p is not None else f"{s} --" for s, p in self.quotes.items())
        out = [f"paper quotes: {q}"]
        for a in self.accts.values():
            mk = a.mark(yes_mid)
            out.append(f"paper [{a.mode:7s}] holds {a.holds()} | {len(a.fills)} fills | "
                       f"mark {('n/a' if mk is None else f'{100*mk:+.1f}c')} | 30s markout {self.markout(a)} | "
                       f"settled total {100*a.settled_pnl:+.1f}c over {a.markets} mkts")
        return out
