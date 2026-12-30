#!/bin/bash
# Start the RN1 bot on paper (no orders) if it is not running.
cd "$(dirname "$0")"; D=/tmp/claude-0/s/540899621761/scratchpad; mkdir -p $D
[ -e data/all_stop ] && exit 0   # the user stopped every bot
pgrep -f "python3 .*rn1_bot.py$" >/dev/null && exit 0
setsid nohup python3 -W ignore -u rn1_bot.py >> $D/rn1_bot.log 2>&1 < /dev/null & disown
echo "RN1 paper bot started"
