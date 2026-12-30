#!/bin/bash
# Start the live sportsbook odds bot (LIVE: real money, 1 contract a bet) if it is not running.
cd "$(dirname "$0")"; D=/tmp/claude-0/s/540899621761/scratchpad; mkdir -p $D
[ -e data/all_stop ] && exit 0   # the user stopped every bot
pgrep -f "python3 .*odds_ws.py --live$" >/dev/null && exit 0
python3 -c "import websocket" 2>/dev/null || pip install -q websocket-client >/dev/null 2>&1
setsid nohup python3 -W ignore -u odds_ws.py --live >> $D/odds_live.log 2>&1 < /dev/null & disown
echo "live odds websocket bot (LIVE) started"
