from pathlib import Path
"""Retrospective rescoring of saved forecasts (25 December 2026): same ranking, different sources for the destination loads.
Usage: python place3.py <path of the cloud folder>. Reads round3/results/pred_export_*.npz and battlefield/scenarios*/ (scenarios 50-59).
realised = target reads and writes; lagged = reads and writes at the cutoff; forecast = each model's own predicted reads;
forecast+oldwrites = predicted reads scaled to the last observed volume plus the writes at the cutoff.
The LSTM here is the exported refit (15.745% with realised loads), not the main-run network (15.731%)."""
import sys, zlib, numpy as np, pandas as pd
U=sys.argv[1].rstrip('/\\')+'/'
G=16
def nmap(N): return np.array([zlib.crc32(str(c).encode())%N for c in range(G*G)])
def run(name,scen,H):
    z=np.load(U+f'round3/results/pred_{name}.npz'); st=int(z['start']); rows=[]
    for i,key in enumerate(z['keys']):
        d=np.load(U+f'battlefield/{scen}/scenario_{int(key):03d}.npz'); R=d['gets'].astype(np.float64); W=d['puts'].astype(np.float64)
        ts=np.arange(st,len(R)); T=ts-H; Rt,Wt,Rl,Wl=R[ts],W[ts],R[T],W[T]; n=len(ts); r=np.arange(n)
        P={'last':Rl,'ewma':z['ewma'][i].astype(np.float64)[st:],'ridge':np.maximum(np.expm1(z['ridge_nb'][i].astype(np.float64)[st:]),0),
           'lstm':np.maximum(np.expm1(z['lstm'][i].astype(np.float64)[st:]),0),'oracle':Rt}
        for N in (16,):
            nm=nmap(N);k=N//2;oh=np.zeros((G*G,N));oh[np.arange(G*G),nm]=1
            base=(Rt+Wt)@oh; none=base.max(1).sum()
            for m,p in P.items():
                order=np.argsort(p,axis=1,kind='quicksort')[:,::-1][:,:k]
                scale=(Rl.sum(1)/np.maximum(p.sum(1),1e-9))[:,None]   # put forecasts on a request scale before adding old writes
                cond={'realised':(Rt,Wt),'lagged':(Rl,Wl),'lagged_noW':(Rl,np.zeros_like(Wl)),'forecast':(p*scale,np.zeros_like(p)),'forecast+oldwrites':(p*scale,Wl)}
                for c,(pr,pw) in cond.items():
                    plan=(pr+pw)@oh; act=base.copy()
                    for j in range(k):
                        b=order[:,j];h=nm[b]
                        q=plan.copy();q[r,h]=np.inf;t=q.argmin(1)
                        mv=pr[r,b]/2;plan[r,h]-=mv;plan[r,t]+=mv+pw[r,b]
                        a=Rt[r,b]/2;act[r,h]-=a;act[r,t]+=a+Wt[r,b]
                    assert np.allclose(act.sum(1),base.sum(1)+np.take_along_axis(Wt,order,1).sum(1))
                    rows.append((name,int(key),N,m,c,100*(1-act.max(1).sum()/none)))
    return pd.DataFrame(rows,columns='run key N method loads saving'.split())

out=Path(__file__).parent
d=run('export_v1_H20','scenarios',20)
d.to_csv(out/'placement.csv',index=False)
a=d.pivot(index='key',columns=['method','loads'],values='saving')
print(a.mean().unstack().round(4))
from scipy.stats import t
e=a.lstm-a.ridge
e['interaction_w']=e['forecast+oldwrites']-e['lagged']
e['interaction_noW']=e['forecast']-e['lagged_noW']
m=e.mean();h=e.sem()*t.ppf(.975,9)
s=pd.DataFrame(dict(mean=m,lo=m-h,hi=m+h,wins=(e>0).sum()))
print(s.round(4));s.to_csv(out/'placement_effects.csv')

