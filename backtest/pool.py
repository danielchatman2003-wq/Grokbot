from eng import *
import glob,collections
GR={'basket':['KXNBAGAME','KXNCAAMBGAME','KXNCAAWBGAME','KXWNBAGAME','KXEUROLEAGUEGAME'],'football':['KXNFLGAME','KXNCAAFGAME'],'hockey':['KXNHLGAME','KXKHLGAME'],'baseball':['KXMLBGAME'],'tennis':['KXATPMATCH','KXWTAMATCH','KXATPCHALLENGERMATCH','KXWTACHALLENGERMATCH'],'soccer':['KXEPLGAME','KXLALIGAGAME','KXSERIEAGAME','KXBUNDESLIGAGAME','KXLIGUE1GAME','KXMLSGAME','KXUCLGAME'],'ufc':['KXUFCFIGHT']}
O={f[:-3]:pickle.load(open(f,'rb')) for f in glob.glob('KX*.pk')};GR['ALL']=list(O);print('leagues',len(O))
def comb(L,k,part):
    E=[];X=[];o=0
    for s in L:
        if s not in O or k not in O[s]:continue
        e,q,x,p=O[s][k][0];w=q==part;E.append(e[w]+o);X.append(x[w]);o+=10**6
    return stat(np.concatenate(E),np.concatenate(X)) if E else (0,0,0)
K=list(next(iter(O.values())));C=[]
for g,L in list(GR.items())+[(s,[s]) for s in O]:
    for k in K:
        a=comb(L,k,0)
        if a[0]>=80 and a[2]>2.2 and a[1]>.4:C.append((g,k,a,comb(L,k,1)))
n=(len(GR)+len(O))*len(K);C.sort(key=lambda c:-(c[2][2]+max(-3,c[3][2])))
print('tests',n,'picked on training',len(C),'| positive on the check',sum(c[3][1]>0 for c in C),'| check t>1.6',sum(c[3][2]>1.6 for c in C))
for g,k,a,b in C[:30]:print(f'{g:22}',k,'train n%d %+.1fc t%.1f'%a,'| check n%d %+.1fc t%.1f'%b)
pickle.dump(C,open('cand.pkl','wb'))
print('\nprice bands, all leagues, train+check: taker / maker cents per contract')
for ph,_ in [('pre',0),('0-20',0),('20-45',0),('45-75',0),('75-110',0),('110+',0)]:
    print(ph,' '.join(f"{b:.2f}:{comb(GR['ALL'],('px',ph,b,'T'),0)[1]:+.1f}/{comb(GR['ALL'],('px',ph,b,'M'),0)[1]:+.1f}" for b in(.02,.07,.15,.25,.35,.45,.55,.65,.75,.85,.93)))
