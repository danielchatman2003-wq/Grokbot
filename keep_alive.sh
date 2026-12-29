#!/bin/bash
# 24/7: restart loading bots on every open position, then start new ones on live games (up to 4 at once).
./run_feed.sh
cd "$(dirname "$0")"
EV=$(python3 -c "
from kalshi_client import KalshiREST; r=KalshiREST()
print(' '.join(sorted({x['ticker'].rsplit('-',1)[0] for x in r._get('/portfolio/positions',{'count_filter':'position'}).get('market_positions',[]) if float(x.get('position_fp') or 0)!=0})))")
EV=$(for e in $EV; do grep -qx "$e" data/no_bot.txt 2>/dev/null || echo $e; done)
./run_load.sh $EV "$@"
NEW=""; [ -f data/pause_pick ] || NEW=$(timeout 300 python3 -W ignore load_pick.py)
NEW=$(for e in $NEW; do grep -qx "$e" data/no_bot.txt 2>/dev/null || echo $e; done)
[ -n "$NEW" ] && ./run_load.sh $NEW
[ -f data/load_results.csv ] && echo "results so far:" && awk -F, '{n++; s+=$4; if($4>0)w++} END {printf "  %d games, %d won, total %+.2f\n", n, w, s}' data/load_results.csv
