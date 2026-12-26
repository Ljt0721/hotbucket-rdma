"""Run with Python, numpy and pandas from the project root. No model fitting."""
from pathlib import Path
import os,ast,zlib,hashlib
os.environ['OPENBLAS_NUM_THREADS']='1'
os.environ['MKL_NUM_THREADS']='1'
import pandas as pd,numpy as np
out=Path(__file__).resolve().parent
root=Path('cloud/round3')
ref=pd.read_csv(root/'results/node_aware.csv').set_index(['run','key','N','method','rule'])
rows=[];files=set();checks=[]
def read(p):
    files.add(p)
    return np.load(p,allow_pickle=False)
def compare(g,w,p,n,k,salt):
    prefix='' if salt==0 else str(salt)+':'
    owner=np.array([zlib.crc32((prefix+str(i)).encode())%n for i in range(256)])
    mat=np.eye(n)[owner]
    init=(g+w)@mat
    ids=np.arange(len(g))
    order=np.argsort(-p,axis=1)[:,:k]
    for rule in ['thesis','node_aware']:
        loads=p@mat
        c=init.copy()
        used=np.zeros_like(p,bool)
        for j in range(k):
            if rule=='thesis': b=order[:,j]
            else:
                ok=(owner[None,:]==loads.argmax(1)[:,None])&~used
                ok[~ok.any(1)]=~used[~ok.any(1)]
                b=np.where(ok,p,-np.inf).argmax(1)
            src=owner[b];used[ids,b]=True
            amount=p[ids,b]/2
            loads[ids,src]-=amount
            tmp=loads.copy();tmp[ids,src]=np.inf
            dst=tmp.argmin(1);loads[ids,dst]+=amount
            c[ids,src]-=g[ids,b]/2
            c[ids,dst]+=g[ids,b]/2+w[ids,b]
        yield rule,100*(1-c.max(1).sum()/init.max(1).sum())
for month,run,folder in [('Jan','export_ais_jan_H5',Path('cloud/ais/data')),('Jul','ais_july_H5',root/'ais_july/data')]:
    stats=folder/'region_day_stats.csv';files.add(stats)
    df=pd.read_csv(stats)
    rates=df[df.day<=12].groupby('region').reports_per_min.mean()
    z=read(root/'results'/('pred_'+run+'.npz'));st=int(z['start'])
    print(month,st,rates.round(2).to_dict(),len(z['keys']),flush=True)
    assert set(map(ast.literal_eval,z['keys']))=={(r,d) for r in rates[rates>=100].index for d in range(17,22)}
    assert len(z['keys'])==len(set(z['keys']))
    assert len(df)==168 and not df.duplicated(['region','day']).any()
    for row in df.itertuples():
        with read(folder/f'r{row.region}_d{row.day:02d}.npz') as v:
            g,w=v['gets'],v['puts']
            assert g.shape==w.shape==(1440,256) and np.all((g>=w)&(w>=0))
            assert np.isfinite(g).all() and (g==np.floor(g)).all() and (w==np.floor(w)).all()
            assert g.sum(dtype=float)==row.reports and np.isclose(w.sum(dtype=float)/max(1,row.reports),row.moving_share)
            checks.append([month,row.region,row.day,row.reports,int(w.sum(dtype=float)),int((g.sum(1)==0).sum())])
    for i,key in enumerate(z['keys']):
        r,d=ast.literal_eval(key)
        with read(folder/f'r{r}_d{d:02d}.npz') as v:g,w=(v[a][st:].astype(float) for a in ['gets','puts'])
        for m in ['ewma','lstm','ridge_nb']:
            p=z[m][i,st:].astype(float)
            if m!='ewma':p=np.maximum(0,np.expm1(p))
            assert np.isfinite(p).all()
            for n,k,salt in [(16,8,0),(32,8,0),(32,16,0),(16,8,1),(16,8,2),(16,8,3),(16,8,4)]:
                for rule,y in compare(g,w,p,n,k,salt):
                    if salt==0 and k==n//2:
                        assert abs(y-ref.loc[(run,key,n,m,rule),'saving'])<1e-7
                    rows.append([month,r,d,st,m,n,k,salt,rule,y])
pd.DataFrame(checks,columns='month region day reports moving empty_minutes'.split()).to_csv(out/'audit.csv',index=False)
a=pd.DataFrame(rows,columns='month region day start model N k salt rule saving'.split())
a.to_csv(out/'pairs.csv',index=False)
q=a.pivot(index=['month','N','k','salt','region','day'],columns=['model','rule'],values='saving')
q.columns=['_'.join(t) for t in q.columns]
for m in ['ewma','lstm','ridge_nb']:q[m]=q[m+'_node_aware']-q[m+'_thesis']
q['interaction']=q.lstm-q.ewma
q['LminusR']=q.lstm_node_aware-q.ridge_nb_node_aware
q['LminusE']=q.lstm_node_aware-q.ewma_node_aware
s=q.groupby(level=[0,1,2,3]).mean()
s.to_csv(out/'means.csv')
print(s.round(3).to_string())
print(q.xs((16,8,0),level=(1,2,3)).groupby(level=[0,1]).mean().iloc[:,-6:].round(3))
files.update([root/'results/node_aware.csv',Path(__file__)])
(out/'sha256.txt').write_text(''.join(hashlib.sha256(p.read_bytes()).hexdigest()+'  '+str(p.resolve().relative_to(Path.cwd()))+'\n' for p in sorted(files)))

