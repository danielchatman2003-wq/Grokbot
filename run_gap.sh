#!/bin/bash
# Start the live mispricing bot (LIVE: real money, 1 contract a trade) if it is not running. data/gap_off keeps it off; data/gap_stop only blocks new buys.
cd "$(dirname "$0")"; D=/tmp/claude-0/s/540899621761/scratchpad; mkdir -p $D
[ -e data/gap_off ] && exit 0
pgrep -f "python3 .*gap_bot.py --live$" >/dev/null && exit 0
python3 -c "import websocket" 2>/dev/null || pip install -q websocket-client >/dev/null 2>&1
setsid nohup python3 -W ignore -u gap_bot.py --live >> $D/gap_bot.log 2>&1 < /dev/null & disown
echo "live mispricing bot (LIVE) started"
