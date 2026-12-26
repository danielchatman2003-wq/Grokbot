#!/bin/bash
# Keep the sports arb system alive across container restarts. Safe to run repeatedly:
#  - starts arb_runner.py if it is not running
#  - restarts pair_bot.py (arb mode) for any event that still has a position or a resting order
cd "$(dirname "$0")"
D=/tmp/claude-0/s/540899621761/scratchpad; mkdir -p $D
pgrep -f arb_runner.py >/dev/null || { setsid nohup python3 -W ignore -u arb_runner.py >> $D/arb_runner.log 2>&1 < /dev/null & disown; echo "arb_runner started"; }
python3 - <<'PY' | while read E; do
from kalshi_client import KalshiREST
r = KalshiREST(); ev = set()
for o in r._get("/portfolio/orders", {"status": "resting"}).get("orders", []): ev.add(o["ticker"].rsplit("-", 1)[0])
for x in r._get("/portfolio/positions", {"count_filter": "position"}).get("market_positions", []):
    if float(x.get("position_fp") or 0) != 0: ev.add(x["ticker"].rsplit("-", 1)[0])
for e in sorted(ev): print(e)
PY
  pgrep -f "pair_bot.py $E" >/dev/null && { echo "$E bot running"; continue; }
  setsid nohup python3 -W ignore -u pair_bot.py $E --pair-max 0.99 --take-max 1.00 --no-adds --take-first --stop-timer 60 >> $D/arb_$E.log 2>&1 < /dev/null & disown
  echo "$E bot restarted"; sleep 4   # stagger: many bots starting at once hit Kalshi rate limits
done
