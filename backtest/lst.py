import sys,json,time,collections;sys.path.insert(0,'/home/user/Grokbot')
from kalshi_client import KalshiREST
from concurrent.futures import ThreadPoolExecutor
S='NBA NHL NFL NCAAF NCAAMB NCAAWB MLB WNBA EPL LALIGA SERIEA BUNDESLIGA LIGUE1 MLS UCL EUROLEAGUE KHL'.split()
SER=['KX'+s+'GAME' for s in S]+['KXATPMATCH','KXWTAMATCH','KXATPCHALLENGERMATCH','KXWTACHALLENGERMATCH','KXUFCFIGHT']
def f(s):
    r=KalshiREST();O={}
    for p,q in(('/markets',{'status':'settled'}),('/historical/markets',{})):
        c=''
        for _ in range(40):
            try:d=r._get(p,{'series_ticker':s,'limit':1000,**q,**({'cursor':c} if c else {})})
            except Exception as e:print(s,p,str(e)[:80]);break
            for m in d['markets']:
                if m.get('result') in('yes','no') and float(m.get('volume_fp') or 0)>=2000:O[m['ticker']]=[m['ticker'],m['event_ticker'],m['yes_sub_title'],m['result'],m['open_time'],m['close_time'],m.get('expected_expiration_time'),float(m['volume_fp']),p]
            c=d.get('cursor')
            if not c:break
    return s,list(O.values())
A={}
with ThreadPoolExecutor(5) as ex:
    for s,L in ex.map(f,SER):
        A[s]=L
        if L:C=sorted(m[5] for m in L);print(s,'markets',len(L),'games',len({m[1] for m in L}),C[0][:10],C[-1][:10],'median vol',round(sorted(m[7] for m in L)[len(L)//2]),flush=True)
json.dump(A,open('mk.json','w'))
