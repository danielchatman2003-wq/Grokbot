import base,eng;from eng import *
def loadx(s,n=330):
    import numpy as np0;z=np.load('extra_'+s+'.npz');np_load=np.load
    try:np.load=lambda f:z;return base.load(s,n)
    finally:np.load=np_load
if __name__=='__main__':
    s=sys.argv[1];import scan
    eng.load=loadx;D=prep(s);print(s,'unseen games',len(np.unique(D['e'])))
    c=np.quantile(D['day'],[.333,.667])
    for k,(r,i,p,x) in scan.rules(D):
        if k[0]=='px' and k[2] in(.75,.85,.93) or k[0]=='px' and k[1] in('pre','0-20') and k[2] in (.02,.07,.55,.65):
            q=(D['day'][r]>c[0]).astype(int)+(D['day'][r]>c[1])
            if len(x):print(f"{'>>' if k==('px','0-20',.93,'T') else '  '}",k[1:],'n%d %+.2fc t%.1f'%stat(D['e'][r],x),'price %.3f won %.3f'%(p.mean(),D['w'][r].mean()),'| thirds',' '.join('%+.1f'%(100*x[q==j].mean()) if (q==j).any() else '-' for j in range(3)))
