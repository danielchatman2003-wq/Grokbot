#!/bin/bash
# start the paper-only 15-minute crypto mean reversion bot if it isn't running
cd /home/user/Grokbot
L=/tmp/claude-0/s/540899621761/scratchpad; mkdir -p $L
pgrep -f "python3 .*mr_bot.py" >/dev/null || { setsid nohup python3 -W ignore /home/user/Grokbot/mr_bot.py >> $L/mr_bot.log 2>&1 < /dev/null & disown; echo "mean reversion paper bot started"; }
