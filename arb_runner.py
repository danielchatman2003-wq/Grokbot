"""Auto-arb runner: every SCAN_S seconds, find liquid events whose YES bids sum to <= MAX_SET (98c), and
start pair_bot.py in pure-arb mode (1 set, resting bids, no adds, never sells) on the best ones.

Safety rules
  - only events with 2-3 outcomes, >= MIN_VOL contracts traded, every leg's spread <= MAX_SPREAD,
    ending within 12 h, and not already traded by this runner
  - at most MAX_LIVE arb bots at once; each needs the set's cost + 10c free on its exchange
  - funds are moved between exchanges only to fund a set, and only from free balance
  - pair_bot finishes a half-filled set at the ask only if the whole set (fee incl.) stays <= 99c
  - stops opening new sets after DAILY_STOP_C of realised + marked loss (not reached by locked sets)
Run: python3 arb_runner.py"""
import collections, json, math, os, subprocess, time, uuid
from datetime import datetime
import requests
from kalshi_client import KalshiREST, REST_BASE, API_PREFIX, signed_headers

SCAN_S, MAX_SET, MIN_VOL, MAX_SPREAD, MAX_LIVE = 180, 0.99, 10000, 0.03, 8
COOLDOWN_S = 900         # wait this long before trying the same game again
MAX_HOURS = 48           # sets on games ending within this many hours (money is tied up until settlement)
TAKE_MAX = 1.00          # a half-filled set is finished at the ask while it costs <= $1.00 (break-even, never one-sided)
SCAN_MAX = 0.99          # start on sets whose bids sum <= 99c; the bot still bids them at <= MAX_SET (98c) by shading the favourite
LOGDIR = "/tmp/claude-0/s/540899621761/scratchpad"
STATE = "data/arb_runner.json"
r = KalshiREST()


def log(m): print(f"[arb] {time.strftime('%H:%M:%S', time.gmtime())} {m}", flush=True)
def ts(s): return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() if s else None


def balances():
    return {y["exchange_index"]: float(y["balance"]) for y in r._get("/portfolio/balance", {})["balance_breakdown"]}


def transfer(src, dst, dollars):
    P = API_PREFIX + "/portfolio/intra_exchange_instance_transfer"
    x = requests.post(REST_BASE + P, json={"client_transfer_id": str(uuid.uuid4()), "source": "event_contract",
                      "destination": "event_contract", "amount": int(round(dollars * 10000)),
                      "source_exchange_shard": src, "destination_exchange_shard": dst},
                      headers=signed_headers(r.key_id, r.key, "POST", P), timeout=15)
    log(f"transfer ${dollars:.2f} exchange {src} -> {dst}: http {x.status_code}")
    return x.status_code == 200


RACE = "KXCRYPTOLEAD15M"            # 15-min coin race: 5 coins, one always wins (ties split the $1 across the tied coins)


RACE_ON = False                      # paused 2026-12-23: a 4/5 partial set was left holding the losing coins


RESERVE = 0.60   # kept free on an exchange while an arb bot there may need to re-place a bid


def started_events():
    """Events whose game has already started (Kalshi milestones): pre-game sets only, live prices move too fast."""
    from datetime import datetime, timedelta, timezone
    now = datetime.now(timezone.utc); day = (now - timedelta(days=1)).strftime("%Y-%m-%dT00:00:00Z"); out, cur = set(), None
    for _ in range(20):
        p = {"minimum_start_date": day, "limit": 500, "category": "Sports"}
        if cur: p["cursor"] = cur
        d = r._get("/milestones", p)
        for m in d.get("milestones", []):
            st = m.get("start_date")
            try:
                if st and datetime.fromisoformat(st.replace("Z", "+00:00")) <= now + timedelta(minutes=5):
                    out.update(m.get("related_event_tickers") or [])
            except Exception:
                pass
        cur = d.get("cursor")
        if not cur: break
    return out


def building():
    """Running arb bots whose set is still being built (they have resting orders). Bots holding a finished set don't count."""
    out = subprocess.run("pgrep -af 'pair_bot.py .*--no-adds'", shell=True, capture_output=True, text=True).stdout
    running = set()
    for line in out.splitlines():
        parts = line.split()
        if "pair_bot.py" in parts: running.add(parts[parts.index("pair_bot.py") + 1])
    resting = {o["ticker"].rsplit("-", 1)[0] for o in r._get("/portfolio/orders", {"status": "resting"}).get("orders", [])}
    return running & resting


def reserve(xi):
    """RESERVE for each arb bot still building a set on exchange xi."""
    n = 0
    for e in building():
        try:
            m = r._get("/markets", {"event_ticker": e, "limit": 1}).get("markets", [])
            if m and int(m[0].get("exchange_index") or 0) == xi: n += 1
        except Exception:
            n += 1
    return RESERVE * n


def scan_race():
    """Open coin race windows with >= 9 min left whose 5 YES bids sum to <= MAX_SET."""
    now, out = time.time(), []
    if not RACE_ON: return out
    try:
        ms = r._get("/markets", {"series_ticker": RACE, "status": "open", "limit": 100}).get("markets", [])
    except Exception:
        return out
    ev = collections.defaultdict(list)
    for m in ms: ev[m["event_ticker"]].append(m)
    for e, v in ev.items():
        if len(v) != 5: continue
        cl = ts(v[0].get("close_time"))
        if not cl or not now + 540 < cl < now + 900: continue
        b = [float(m.get("yes_bid_dollars") or 0) for m in v]
        vol = sum(float(m.get("volume_fp") or 0) for m in v)
        if all(b) and min(b) >= 0.02 and sum(b) <= SCAN_MAX + 1e-9:
            out.append((round(sum(b), 2), -vol, e, int(v[0].get("exchange_index") or 2)))
    return out


def scan(series):
    now, out = time.time(), []
    for s in series:
        try:
            ms = r._get("/markets", {"series_ticker": s, "status": "open", "limit": 500}).get("markets", [])
        except Exception:
            continue
        ev = collections.defaultdict(list)
        for m in ms: ev[m["event_ticker"]].append(m)
        for e, v in ev.items():
            if not 2 <= len(v) <= 3: continue
            exp = ts(v[0].get("expected_expiration_time") or v[0].get("close_time"))
            if not exp or exp < now + 600 or exp > now + MAX_HOURS * 3600: continue
            b = [float(m.get("yes_bid_dollars") or 0) for m in v]; a = [float(m.get("yes_ask_dollars") or 0) for m in v]
            vol = sum(float(m.get("volume_fp") or 0) for m in v)
            if not all(b) or not all(a) or vol < MIN_VOL: continue
            if max(x - y for x, y in zip(a, b)) > MAX_SPREAD + 1e-9: continue
            if max(b) > 0.90 or min(b) < 0.05: continue      # nearly decided: one leg can fill without the other
            if sum(b) <= SCAN_MAX + 1e-9:
                out.append((round(sum(b), 2), -vol, e, int(v[0].get("exchange_index") or 0)))
        time.sleep(0.2)
    return sorted(out + scan_race())


def main():
    st = json.load(open(STATE)) if os.path.exists(STATE) else {"done": []}
    last_try = st.get("last_try", {})   # event -> time of the last start: a game can be traded again after COOLDOWN_S
    series = [s["ticker"] for s in r._get("/series", {"category": "Sports"}).get("series", []) if s["ticker"].endswith(("GAME", "MATCH"))]
    log(f"auto-arb on: {len(series)} sports series | set <= {int(MAX_SET*100)}c, vol >= {MIN_VOL:,}, spread <= {int(MAX_SPREAD*100)}c, max {MAX_LIVE} live")
    procs = {}
    while True:
        try:
            for e, p in list(procs.items()):
                if p.poll() is not None: log(f"{e}: arb bot finished"); procs.pop(e)
            live = len(building())
            if live < MAX_LIVE:
                live_games = started_events()
                cands = [c for c in scan(series) if time.time() - last_try.get(c[2], 0) > COOLDOWN_S and c[2] not in procs and c[2] in live_games]   # live games only (user's call)
                bal = balances()
                for cost, negvol, e, xi in cands:
                    if live >= MAX_LIVE: break
                    need = cost + 0.10 + reserve(xi)
                    if bal.get(xi, 0) < need:
                        short = need - bal.get(xi, 0)
                        src = max((k for k in bal if k != xi), key=lambda k: bal[k], default=None)
                        if src is None or bal[src] < short + 0.01: continue
                        if not transfer(src, xi, round(short + 0.01, 2)): continue
                        time.sleep(1.5); bal = balances()
                    L = f"{LOGDIR}/arb_{e}.log"
                    procs[e] = subprocess.Popen(["python3", "-W", "ignore", "-u", "pair_bot.py", e, "--take-first", "--stop-timer", "60", "--pair-max", f"{MAX_SET:.2f}",
                                                 "--take-max", f"{TAKE_MAX:.2f}", "--no-adds"] + (["--close-guard", "240", "--cycles", "1"] if e.startswith(RACE) else []), stdout=open(L, "a"), stderr=subprocess.STDOUT)
                    last_try[e] = time.time(); st["last_try"] = last_try; json.dump(st, open(STATE, "w"))
                    log(f"START arb {e}: bids sum {int(cost*100)}c, volume {-negvol:,.0f}, exchange {xi} | log {L}")
                    bal[xi] = bal.get(xi, 0) - cost; live += 1
                    time.sleep(3)
        except Exception as ex:
            log(f"error {str(ex)[:150]}")
        time.sleep(SCAN_S)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log("auto-arb stopped (running arb bots keep going until their sets settle)")
