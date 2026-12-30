#!/bin/bash
# Start the market making bot (LIVE: real money on games in progress, 1 contract a team; upcoming games on paper) if it is not running.
cd "$(dirname "$0")"; D=/tmp/claude-0/s/540899621761/scratchpad; mkdir -p $D
pgrep -f "python3 .*mm_bot.py --live$" >/dev/null && exit 0
setsid nohup python3 -W ignore -u mm_bot.py --live >> $D/mm_bot.log 2>&1 < /dev/null & disown
echo "market making bot (LIVE) started"
