import conf,eng,base;from eng import *
L0=base.load
def run(D,c,lvl):
    r,i,p,x=taker(D,c);y=x.copy();n=0
    if lvl:
        for j in range(len(r)):
            b=D['b'][r[j],i[j]+2:];sp=D['sp'][r[j],i[j]+2:];h=np.where((b<=p[j]-lvl)&(sp<=.10))[0]
            if len(h):
                k=min(h[0]+1,len(b)-1);q=max(b[k],0.) if sp[k]<=.15 else b[h[0]];y[j]=-p[j]-.07*p[j]*(1-p[j])+q-.07*q*(1-q);n+=1
    return D['e'][r],y,n
for s,x,lohi in(('KXNCAAMBGAME',0,(1,20)),('KXNCAAMBGAME',1,(1,20)),('KXATPMATCH',0,(46,75)),('KXNHLGAME',0,(46,75))):
    eng.load=conf.loadx if x else L0
    D=prep(s);c=(D['since']>=lohi[0])&(D['since']<=lohi[1])&(D['a']>=.93)&(D['a']<.985)&np.isfinite(D['b'])
    print(s,'unseen' if x else 'first set',' | '.join('%s: %+.2fc t%.1f worst %.0fc stopped %d/%d'%(('stop %dc'%(100*l) if l else 'hold'),*stat(e,y)[1:],100*y.min(),n,len(y)) for l in(None,.10,.20,.27) for e,y,n in[run(D,c,l)]))
    if s=='KXNCAAMBGAME':
        for lo,hi in((.93,.95),(.95,.97),(.97,.985)):cc=(D['since']>=1)&(D['since']<=20)&(D['a']>=lo)&(D['a']<hi)&np.isfinite(D['b']);e,y,n=run(D,cc,None);print('    ask',lo,'n%d %+.2fc t%.1f'%stat(e,y))
        for sp in(.0101,.0201):cc=c&(D['sp']<=sp);e,y,n=run(D,cc,None);print('    spread<=%.0fc'%(100*sp),'n%d %+.2fc t%.1f'%stat(e,y))
