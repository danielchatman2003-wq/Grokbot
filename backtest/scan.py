from eng import *
import os
BA=[.02,.07,.15,.25,.35,.45,.55,.65,.75,.85,.93,.985];PH=[('pre',None),('0-20',(1,20)),('20-45',(21,45)),('45-75',(46,75)),('75-110',(76,110)),('110+',(111,400))]
def rules(D):
    s=D['since'];fin=np.isfinite(D['a'])&np.isfinite(D['b'])
    P={n:(~D['live'] if q is None else (s>=q[0])&(s<=q[1]))&fin for n,q in PH}
    for n in P:
        for lo,hi in zip(BA,BA[1:]):
            c=P[n]&(D['a']>=lo)&(D['a']<hi);yield('px',n,lo,'T'),taker(D,c);yield('px',n,lo,'M'),maker(D,c)
    Lv=D['live']&fin
    for w in(2,5,15,30):
        mv=D['m']-back(D['m'],w)
        for d in(.04,.08,.15):
            for way in('with','against'):
                c0=Lv&((mv>=d) if way=='with' else (mv<=-d))
                for z,lo,hi in(('lo',.08,.35),('mid',.35,.65),('hi',.65,.93)):
                    c=c0&(D['a']>=lo)&(D['a']<hi)
                    yield('mv',w,d,way,z,'T'),taker(D,c);yield('mv',w,d,way,z,'T10'),taker(D,c,10);yield('mv',w,d,way,z,'T30'),taker(D,c,30);yield('mv',w,d,way,z,'M'),maker(D,c)
if __name__=='__main__':
    s=sys.argv[1];D=prep(s);u=np.unique(D['day']);c1,c2=np.quantile(D['day'],[.6,.8]);O={}
    for k,(r,i,p,x) in rules(D):
        dy=D['day'][r];q=(dy>c1).astype(int)+(dy>c2)          # 0 train, 1 check, 2 final test
        O[k]=[(D['e'][r],q,x.astype(np.float32),p.astype(np.float32))]
    pickle.dump(O,open(s+'.pk','wb'))
    R=[(stat(*(lambda a:(a[0][a[1]==0],a[2][a[1]==0]))(v[0])),stat(*(lambda a:(a[0][a[1]==1],a[2][a[1]==1]))(v[0])),k) for k,v in O.items()]
    R=[z for z in R if z[0][0]>=60];R.sort(key=lambda z:-z[0][2]);T=[z for z in R]
    print(s,'games',len(np.unique(D['e'])),'rules',len(R),'avg taker px-rule c',round(np.mean([z[0][1] for z in R if z[2][-1]=='T']),2),'avg maker',round(np.mean([z[0][1] for z in R if z[2][-1]=='M']),2))
    for a,b,k in R[:8]:print('  ',k,'train n%d %+.1fc t%.1f'%a,'| check n%d %+.1fc t%.1f'%b)
