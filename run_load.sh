#!/bin/bash
# Start (or restart after a container restart) the directional loading bot on each event given.
# usage: ./run_load.sh EVENT [EVENT...]
cd "$(dirname "$0")"; D=/tmp/claude-0/s/540899621761/scratchpad; mkdir -p $D
for E in "$@"; do
  if pgrep -f "pair_bot.py $E " >/dev/null; then echo "$E bot running"; continue; fi
  EXTRA=""; [ -f data/args_$E.txt ] && EXTRA=$(cat data/args_$E.txt)   # per-event overrides
  setsid nohup python3 -W ignore -u pair_bot.py $E --pair-max 1.01 --take-max 1.01 --taker-start --momentum --protect --max-pos 10 --add-max 0.90 --recover-max 0 --max-adds 6 $EXTRA >> $D/load_$E.log 2>&1 < /dev/null & disown
  echo "$E bot started"; sleep 4
done
