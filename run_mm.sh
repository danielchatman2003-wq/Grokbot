#!/bin/bash
# Start the market making bot (paper only since 12-30: waiting orders in live games kept getting run over) if it is not running.
cd "$(dirname "$0")"; D=/tmp/claude-0/s/540899621761/scratchpad; mkdir -p $D
[ -e data/all_stop ] && exit 0   # the user stopped every bot
pgrep -f "python3 .*mm_bot.py$" >/dev/null && exit 0
setsid nohup python3 -W ignore -u mm_bot.py >> $D/mm_bot.log 2>&1 < /dev/null & disown
echo "market making bot (paper only) started"
