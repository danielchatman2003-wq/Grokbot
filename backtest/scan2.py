import base,eng;from eng import *
import conf
def rules2(D):
    on=np.where(D['live'].any(1),D['live'].argmax(1),N-1);i0=np.maximum(on-12,0);p0=D['m'][np.arange(len(on)),i0][:,None]
    s=D['since'];dc=D['m']-p0;ok=np.isfinite(D['a'])&np.isfinite(D['b'])&np.isfinite(p0)&(D['a']>.04)&(D['a']<.985)
    PH={'early':(s>=1)&(s<=45),'mid':(s>45)&(s<=90),'late':s>90}
    for ph,c in PH.items():
        c=c&ok
        for lo,hi in((.1,.35),(.35,.5),(.5,.65),(.65,.8),(.8,.97)):
            z=c&(p0>=lo)&(p0<hi)
            for d in(-.3,-.2,-.1,-.05,.05,.1,.2,.3):
                y=z&((dc<=d) if d<0 else (dc>=d))
                yield('pg',ph,lo,d,'T'),taker(D,y);yield('pg',ph,lo,d,'M'),maker(D,y);yield('pg',ph,lo,d,'T30'),taker(D,y,30)
if __name__=='__main__':
    s,x=sys.argv[1],len(sys.argv)>2
    if x:eng.load=conf.loadx
    D=prep(s);c1,c2=np.quantile(D['day'],[.6,.8]);O={}
    for k,(r,i,p,v) in rules2(D):dy=D['day'][r];O[k]=[(D['e'][r],(dy>c1).astype(int)+(dy>c2),v.astype(np.float32),p.astype(np.float32))]
    pickle.dump(O,open(('x_' if x else '')+s+'.pg','wb'))
