import time, sys, collections, datetime
sys.path.insert(0,'/home/user/Grokbot')
from kalshi_client import KalshiREST
r=KalshiREST(); last={}
while True:
    try:
        ev=collections.defaultdict(list)
        for x in r._get('/portfolio/positions',{'count_filter':'position'}).get('market_positions',[]):
            if float(x.get('position_fp') or 0): ev[x['ticker'].rsplit('-',1)[0]].append(x['ticker'])
        for E in ev:
            mi=r._get('/milestones',{'related_event_ticker':E,'limit':5}).get('milestones',[])
            if not mi: continue
            d=r._get(f"/live_data/milestone/{mi[0]['id']}",{}).get('live_data',{}).get('details',{})
            s=(d.get('away_points',d.get('away_overall_score')), d.get('home_points',d.get('home_overall_score')), d.get('status'), d.get('period'))
            if last.get(E)!=s:
                last[E]=s
                ms=r._get('/markets',{'event_ticker':E})['markets']
                px=' '.join(f"{m['ticker'].rsplit('-',1)[1]} {m.get('yes_bid_dollars')}/{m.get('yes_ask_dollars')} pos {r.position(m['ticker'])}" for m in ms)
                print(datetime.datetime.utcnow().strftime('%H:%M:%S'), E, f"away {s[0]} - home {s[1]} {s[2]} P{s[3]} |", px, flush=True)
    except Exception as e: print('err', str(e)[:80], flush=True)
    time.sleep(20)
