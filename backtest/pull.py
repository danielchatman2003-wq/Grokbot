import sys,json,time,os,threading,datetime as dt,numpy as np,random;sys.path.insert(0,'/home/user/Grokbot')
from kalshi_client import KalshiREST
from concurrent.futures import ThreadPoolExecutor
A=json.load(open('mk.json'));SOC={'KXEPLGAME','KXLALIGAGAME','KXSERIEAGAME','KXBUNDESLIGAGAME','KXLIGUE1GAME','KXMLSGAME','KXUCLGAME'}
CAP=int(sys.argv[1]);RATE=float(sys.argv[2]);ONLY=sys.argv[3:]
ts=lambda s:int(dt.datetime.fromisoformat(s.replace('Z','+00:00')).timestamp())
loc=threading.local();lk=threading.Lock();nxt=[time.time()];st=[0,0]
def wait():
    with lk:t=max(nxt[0],time.time());nxt[0]=t+1/RATE
    time.sleep(max(0,t-time.time()))
def g(d,k):
    d=d or {};v=d.get(k+'_dollars',d.get(k));return float(v) if v not in(None,'') else np.nan
def one(m):
    if not hasattr(loc,'r'):loc.r=KalshiREST()
    e=ts(m[5]);w=int(5.5*3600);s=m[1].split('-')[0]
    p='/historical/markets/'+m[0]+'/candlesticks' if m[8].startswith('/hist') else f'/series/{s}/markets/{m[0]}/candlesticks'
    for k in range(3):
        wait()
        try:
            C=loc.r._get(p,{'start_ts':e-w,'end_ts':e,'period_interval':1})['candlesticks'];break
        except Exception as x:
            if k==2:st[1]+=1;return None
            time.sleep(2)
    R=[]
    for c in C:
        b,a,p_=c.get('yes_bid'),c.get('yes_ask'),c.get('price')
        R.append((c['end_period_ts']-e,g(b,'close'),g(a,'close'),g(b,'low'),g(b,'high'),g(a,'low'),g(a,'high'),g(p_,'low'),g(p_,'high'),float(c.get('volume_fp',c.get('volume')) or 0)))
    st[0]+=1;return m[0],np.array(R,dtype=np.float32).reshape(-1,10)
random.seed(7)
for s in(ONLY or A):
    if os.path.exists(s+'.npz'):continue
    G={}
    for m in A[s]:G.setdefault(m[1],[]).append(m)
    E=sorted(G,key=lambda e:G[e][0][5]);soc=s in SOC
    E=[e for e in E if len(G[e])==(3 if soc else 2)];n=CAP//3 if soc else CAP
    if len(E)>n:E=sorted(random.sample(E,n),key=lambda e:G[e][0][5])
    J=[m for e in E for m in(G[e] if soc else [random.choice(sorted(G[e]))])]
    t0=time.time()
    with ThreadPoolExecutor(10) as ex:R=[x for x in ex.map(one,J) if x is not None]
    np.savez_compressed(s+'.npz',**{t:a for t,a in R});print(time.strftime('%T'),s,len(R),'of',len(J),round(time.time()-t0),'s fails',st[1],flush=True)
