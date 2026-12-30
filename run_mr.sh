#!/bin/bash
# start the LIVE 15-minute crypto mean reversion bot (1 contract a trade, $3 total loss limit) if it isn't running
cd /home/user/Grokbot
L=/tmp/claude-0/s/540899621761/scratchpad; mkdir -p $L
pgrep -f "python3 .*mr_bot.py --live" >/dev/null || { setsid nohup python3 -W ignore /home/user/Grokbot/mr_bot.py --live >> $L/mr_live.log 2>&1 < /dev/null & disown; echo "mean reversion LIVE bot started"; }
