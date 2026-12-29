#!/bin/bash
# Start (or restart) the late-leader bot on each event given. usage: ./run_late.sh EVENT [EVENT...]
cd "$(dirname "$0")"; D=/tmp/claude-0/s/540899621761/scratchpad; mkdir -p $D
for E in "$@"; do
  if pgrep -f "late_bot.py $E" >/dev/null; then echo "$E late bot running"; continue; fi
  EXTRA=""; [ -f data/late_args_$E.txt ] && EXTRA=$(cat data/late_args_$E.txt)
  setsid nohup python3 -W ignore -u late_bot.py $E --rn1 --max-open 10 $EXTRA >> $D/late_$E.log 2>&1 < /dev/null & disown
  echo "$E late bot started"; sleep 2
done
