import json,numpy as np,datetime as dt,warnings;warnings.filterwarnings('ignore')
A=json.load(open('mk.json'));ts=lambda s:dt.datetime.fromisoformat(s.replace('Z','+00:00')).timestamp()
def load(s,n=330):
    """games x minutes grid, forward filled; column n-1 = the close"""
    z=np.load(s+'.npz');M={m[0]:m for m in A[s]};T=[];G=[];L=[]
    for t in z:
        a=z[t]
        if len(a)<20:continue
        i=np.round(a[:,0]/60).astype(int)+n-1;k=(i>=0)&(i<n);g=np.full((n,9),np.nan,np.float32);g[i[k]]=a[k,1:]
        v=np.nan_to_num(g[:,8]);idx=np.where(np.isfinite(g[:,0]),np.arange(n),0);np.maximum.accumulate(idx,out=idx)
        for c in(0,1):g[:,c]=g[idx,c]
        g[:,8]=v;T.append(M[t]);G.append(g)
    return T,np.stack(G)
