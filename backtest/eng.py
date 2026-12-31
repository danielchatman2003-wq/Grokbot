from base import *
import sys,itertools,pickle
FREE={'KXNCAAWBGAME','KXEUROLEAGUEGAME','KXKHLGAME','KXATPMATCH','KXWTAMATCH','KXATPCHALLENGERMATCH','KXWTACHALLENGERMATCH','KXUFCFIGHT'}
N=330
def prep(s):
    T,G=load(s,N);o=np.argsort([m[5] for m in T],kind='stable');T=[T[i] for i in o];G=G[o]
    y=np.array([m[3]=='yes' for m in T],float);ev={};e=np.array([ev.setdefault(m[1],len(ev)) for m in T]);day=np.array([ts(m[5]) for m in T])
    ee=np.array([(ts(m[6])-ts(m[5]))/60 if m[6] else 0 for m in T])
    f=lambda a,b:np.concatenate([a,b])
    B,A_=G[...,0],G[...,1]
    D=dict(b=f(B,1-A_),a=f(A_,1-B),tl=f(G[...,6],1-G[...,7]),th=f(G[...,7],1-G[...,6]),al=f(G[...,4],1-G[...,3]),v=f(G[...,8],G[...,8]),w=f(y,1-y),e=f(e,e),day=f(day,day))
    D['m']=(D['a']+D['b'])/2;D['sp']=D['a']-D['b'];D['te']=np.arange(N)[None,:]-(N-1)-f(ee,ee)[:,None]     # minutes relative to the EXPECTED end (known beforehand)
    d=np.abs(np.diff(D['m'],axis=1,prepend=np.nan));r=np.cumsum(np.nan_to_num(d),1);r10=r.copy();r10[:,10:]-=r[:,:-10]
    D['live']=np.maximum.accumulate(r10>.05,axis=1);D['since']=np.cumsum(D['live'],1)      # game under way, seen only from past prices
    D['s']=s;D['mf']=0 if s in FREE else .0175;return D
def back(x,k):
    z=np.full_like(x,np.nan);z[:,k:]=x[:,:-k];return z
def fwd(x,k):
    z=np.full_like(x,np.nan);z[:,:-k]=x[:,k:];return z
def first(c):
    h=c.any(1);return np.where(h)[0],c.argmax(1)[h]
def taker(D,c,hold=None,slip=.02):
    """signal at minute i, buy at the ask one minute later (skip if it ran away more than slip); hold to the end or sell at the bid after `hold` minutes"""
    r,i=first(c&(D['sp']<=.04)&(np.arange(N)<N-3)[None,:]);p=D['a'][r,i+1];ok=np.isfinite(p)&(p<=D['a'][r,i]+slip+1e-6)&(p<.995)&(p>.005);r,i,p=r[ok],i[ok],p[ok];x=-p-.07*p*(1-p)
    if hold is None:x=x+D['w'][r]
    else:
        j=i+1+hold;end=j>=N-1;q=D['b'][r,np.minimum(j,N-1)];gone=~(D['sp'][r,np.minimum(j,N-1)]<=.15);q=np.where(np.isfinite(q)&~gone,q,D['w'][r]);x=x+np.where(end|gone,D['w'][r],q-.07*q*(1-q))
    return r,i,p,x
def maker(D,c,wait=5,under=0.0):
    """rest a bid at the best bid, filled only if somebody trades BELOW it within `wait` minutes; hold to the end"""
    r,i=first(c&(D['sp']<=.04)&(np.arange(N)<N-3)[None,:]);p=np.round(D['b'][r,i]-under,2);hit=np.zeros(len(r),bool)
    for k in range(1,wait+1):j=np.minimum(i+k,N-1);hit|=(D['tl'][r,j]<p-.004)&(i+k<N)
    ok=hit&(p>.01);r,i,p=r[ok],i[ok],p[ok];return r,i,p,D['w'][r]-p-D['mf']*p*(1-p)
def stat(e,x):
    if len(x)<5:return len(x),0,0
    u,k=np.unique(e,return_inverse=True);S=np.bincount(k,x);n=len(x);m=x.mean();c=np.bincount(k);se=np.sqrt(((S-m*c)**2).sum())/n
    return n,100*m,m/se if se>0 else 0
