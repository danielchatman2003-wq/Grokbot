#!/bin/bash
# Start the live odds checker (LIVE: real money, 1 contract a bet) if it is not running.
cd "$(dirname "$0")"; D=/tmp/claude-0/s/540899621761/scratchpad; mkdir -p $D
pgrep -f "python3 .*odds_live.py --live$" >/dev/null && exit 0
setsid nohup python3 -W ignore -u odds_live.py --live >> $D/odds_live.log 2>&1 < /dev/null & disown
echo "live odds bot (LIVE) started"
