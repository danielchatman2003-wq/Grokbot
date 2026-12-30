#!/bin/bash
# 24/7 late-leader strategy: keep the score feed up, restart late bots on open positions, watch new live games.
cd "$(dirname "$0")"
./run_feed.sh
./run_mr.sh
EV=$(python3 -c "
from kalshi_client import KalshiREST; r=KalshiREST()
print(' '.join(sorted({x['ticker'].rsplit('-',1)[0] for x in r._get('/portfolio/positions',{'count_filter':'position'}).get('market_positions',[]) if float(x.get('position_fp') or 0)!=0 and '15M-' not in x['ticker']})))")
EV=$(for e in $EV; do grep -qx "$e" data/no_bot.txt 2>/dev/null || echo $e; done)
[ -n "$EV" ] && ./run_late.sh $EV
NEW=""; [ -f data/pause_pick ] || NEW=$(timeout 300 python3 -W ignore late_pick.py)
NEW=$(for e in $NEW; do grep -qx "$e" data/no_bot.txt 2>/dev/null || echo $e; done)
[ -n "$NEW" ] && ./run_late.sh $NEW
true
