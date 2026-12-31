import sys;sys.path.insert(0,'/home/user/Grokbot')
import conf,eng,base,os;from eng import *
os.chdir('/home/user/Grokbot');import fav_bot as f;os.chdir('/tmp/claude-0/s/540899621761/scratchpad/bt2')
def go(j):
    if j>=0:eng.load=conf.loadx
    D=prep('KXNCAAMBGAME');H=D['a'].shape[0]//2;X=[];T=[]
    for g in range(H):
        if j>=0 and g%3!=j:continue
        a,b,te=D['a'][g],D['b'][g],D['te'][g];Q=[(60*(1000+i),float(b[i]),float(a[i])) for i in range(N) if np.isfinite(a[i])]
        if len(Q)<20:continue
        z=f.signal(Q,60*(1000+float(np.argmax(te>=-180))),60*(1000+N-4),(1,20))
        if not z:continue
        i=z[0]-1000;r=g if z[1]=='YES' else g+H;p=float(D['a'][r,i+1])
        if np.isfinite(p) and p<=z[2]+.02+1e-6 and p<.995:X.append(D['w'][r]-p-.07*p*(1-p));T.append(D['day'][g])
    return X
if __name__=='__main__':
    from multiprocessing import Pool
    with Pool(4) as P:R=P.map(go,[-1,0,1,2])
    for nm,x in(('first set',R[0]),('unseen',R[1]+R[2]+R[3])):x=np.array(x);print(nm,'bot trades',len(x),'%+.2fc t%.1f'%(100*x.mean(),x.mean()/x.std()*len(x)**.5),'won %.3f'%(x>0).mean())
