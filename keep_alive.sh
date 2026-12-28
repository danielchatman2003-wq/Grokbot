#!/bin/bash
# Restart loading bots after a container restart: every event we hold a position in, plus any events given.
cd "$(dirname "$0")"
EV=$(python3 -c "
from kalshi_client import KalshiREST; r=KalshiREST()
print(' '.join(sorted({x['ticker'].rsplit('-',1)[0] for x in r._get('/portfolio/positions',{'count_filter':'position'}).get('market_positions',[]) if float(x.get('position_fp') or 0)!=0})))")
./run_load.sh $EV "$@"
