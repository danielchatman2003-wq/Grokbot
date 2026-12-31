from eng import *
SOC=['KXEPLGAME','KXLALIGAGAME','KXSERIEAGAME','KXBUNDESLIGAGAME','KXLIGUE1GAME','KXMLSGAME','KXUCLGAME']
F=[(['KXNCAAMBGAME'],('px','0-20',.93,'T')),(SOC,('mv',2,.15,'with','lo','M')),(['KXATPMATCH'],('pg','mid',.65,.2,'T')),(['KXNHLGAME','KXKHLGAME'],('px','45-75',.93,'M')),(['KXUCLGAME'],('px','45-75',.75,'M')),(['KXATPMATCH'],('px','45-75',.93,'M')),(['KXLALIGAGAME'],('mv',30,.08,'against','mid','M')),(['KXNCAAMBGAME'],('pg','late',.35,.1,'M'))]
for L,k in F:
    o=[];
    for part in(0,1,2):
        E=[];X=[];P=[];b=0
        for s in L:
            O=pickle.load(open(s+('.pg' if k[0]=='pg' else '.pk'),'rb'))
            if k in O:e,q,x,p=O[k][0];w=q==part;E.append(e[w]+b);X.append(x[w]);P.append(p[w]);b+=10**6
        o.append('n%d %+.1fc t%.1f'%stat(np.concatenate(E),np.concatenate(X))+' px%.2f'%np.concatenate(P).mean())
    print(L[0] if len(L)==1 else f'{len(L)} leagues',k,'| train',o[0],'| check',o[1],'| FINAL',o[2])
