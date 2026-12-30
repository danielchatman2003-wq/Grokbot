#!/bin/bash
# Start the live 98c pair bot if it is not running.
cd "$(dirname "$0")"; D=/tmp/claude-0/s/540899621761/scratchpad; mkdir -p $D
[ -e data/all_stop ] && exit 0   # the user stopped every bot
pgrep -f "python3 .*pair98.py$" >/dev/null && exit 0
setsid nohup python3 -W ignore -u pair98.py >> $D/pair98.log 2>&1 < /dev/null & disown
echo "98c pair bot started"
