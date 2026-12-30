#!/bin/bash
# Start the books-jump-first bot (LIVE: real money, 1 contract a trade) if it is not running.
cd "$(dirname "$0")"; D=/tmp/claude-0/s/540899621761/scratchpad; mkdir -p $D
[ -e data/all_stop ] && exit 0   # the user stopped every bot
pgrep -f "python3 .*jump_bot.py --live$" >/dev/null && exit 0
setsid nohup python3 -W ignore -u jump_bot.py --live >> $D/jump_bot.log 2>&1 < /dev/null & disown
echo "books-jump-first bot (LIVE) started"
