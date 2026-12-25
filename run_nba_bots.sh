#!/bin/bash
# (Re)start the live NBA bot for each event given, if it is not already running. Safe to run repeatedly.
cd "$(dirname "$0")"
D=/tmp/claude-0/s/540899621761/scratchpad; mkdir -p $D
for E in "$@"; do
  pgrep -f "nba_fv_live.py $E" >/dev/null && { echo "$E running"; continue; }
  setsid nohup python3 -W ignore -u nba_fv_live.py $E >> $D/fv_live_${E##*-}.log 2>&1 < /dev/null & disown
  echo "$E started"
done
