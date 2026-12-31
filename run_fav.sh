#!/bin/bash
# Start the favorites bot (LIVE: real money, under 30c a game) if it is not running. data/fav_off keeps it off; data/fav_stop only blocks new buys.
cd "$(dirname "$0")"; D=/tmp/claude-0/s/540899621761/scratchpad; mkdir -p $D
[ -e data/fav_off ] && exit 0
pgrep -f "python3 .*fav_bot.py --live$" >/dev/null && exit 0
setsid nohup python3 -W ignore -u fav_bot.py --live >> $D/fav_bot.log 2>&1 < /dev/null & disown
echo "favorites bot (LIVE) started"
