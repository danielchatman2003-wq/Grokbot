#!/bin/bash
# Start the waiting-order bot (LIVE: real money, 1 contract a side) if it is not running. data/rest_off keeps it off; data/rest_stop only blocks new orders.
cd "$(dirname "$0")"; D=/tmp/claude-0/s/540899621761/scratchpad; mkdir -p $D
[ -e data/rest_off ] && exit 0
pgrep -f "python3 .*rest_bot.py --live$" >/dev/null && exit 0
python3 -c "import websocket" 2>/dev/null || pip install -q websocket-client >/dev/null 2>&1
setsid nohup python3 -W ignore -u rest_bot.py --live >> $D/rest_bot.log 2>&1 < /dev/null & disown
echo "waiting-order bot (LIVE) started"
