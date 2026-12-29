#!/bin/bash
# start the read-only score feed if it isn't running
cd /home/user/Grokbot
L=/tmp/claude-0/s/540899621761/scratchpad; mkdir -p $L
pgrep -f "python3 .*score_feed.py" >/dev/null || { setsid nohup python3 -W ignore /home/user/Grokbot/score_feed.py >> $L/score_feed.log 2>&1 < /dev/null & disown; echo "score feed started"; }
