from pathlib import Path
import numpy as np,pandas as pd,zlib,hashlib
from scipy.stats import t
out=Path(__file__).resolve().parent
f=Path('rdma-hotbucket-lstm/results/freeze-531/cloud-v1-531/analysis')
if not f.exists():f=Path('cloud-v1-531/analysis')
if not f.exists():f=out.parent.parent/'freeze-531/cloud-v1-531/analysis'
cloud=Path('cloud') if Path('cloud/logs').exists() else out.parent.parent/'frozen-arrays/cloud'
refs={}
def read(p):
 refs[p.relative_to(f).as_posix() if p.parent==f else p.relative_to(cloud).as_posix()]=hashlib.sha256(p.read_bytes()).hexdigest()
 return pd.read_csv(p) if p.suffix=='.csv' else np.load(p)
s=read(f/'scenarios.csv').set_index(['scenario','arm'])
blocks=read(f/'blocks.csv')
cols=['ms','plan_ms','copy_ms','serve_ms']
np.testing.assert_allclose(blocks.groupby(['scenario','arm'])[cols].mean(),s.sort_index()[cols])
x=s.xs('lstm_20_gate',level=1)[cols]-s.xs('last_1_gate',level=1)[cols]
assert len(x)==10
np.testing.assert_allclose(x.ms,x[cols[1:]].sum(axis=1),atol=0.00001)
x.to_csv(out/'posthoc.csv')
q=x.agg(['mean','std','min','max'])
q.loc['lower']=x.mean()-t.ppf(.975,9)*x.sem()
q.loc['upper']=2*x.mean()-q.loc['lower']
q.to_csv(out/'posthoc_summary.csv');print(q.round(4),x.ms.idxmin(),x.ms.idxmax())
paired=read(f/'paired.csv').set_index('scenario')
checks=[]
for a in read(f/'primary.csv').itertuples():
 b=blocks.pivot(index='scenario',columns=['arm','block'],values='ms')
 v=b[a.left]-b[a.right];y=v.mean(axis=1)
 np.testing.assert_allclose(y,paired[str(a.test)])
 np.testing.assert_allclose(y.mean(),a.mean)
 lo=(y.sum()-y)/9
 checks.append([a.test,a.left,a.right,*v.mean(),lo.min(),lo.max()])
pd.DataFrame(checks,columns=['test','first','second','pass1','pass2','pass3','omit_min','omit_max']).to_csv(out/'stability.csv',index=False)
n=np.array([zlib.crc32(str(b).encode())%16 for b in range(256)])
oh=np.eye(16)[n];rows=[]
for suffix,H in [('',20),('_v4',120)]:
 z=read((cloud/f'logs/decisions_scenarios{suffix}_H{H}_N16.npz'))
 for i,k in enumerate(z['scenarios']):
  d=read((cloud/f'battlefield/scenarios{suffix}/scenario_{int(k):03d}.npz'))
  r,w=[d[key][int(z['start']):].astype(float) for key in ['gets','puts']]
  u=np.arange(len(r))
  for a,b in [(0,0),(1,0),(1,.5),(1,1),(1,2)]:
   c=(r+a*w)@oh;den=c.max(1).sum();first=c[0].max();dest=[]
   for bucket in z['lstm'][i].T:
    home=n[bucket];temp=c.copy();temp[u,home]=np.inf;dst=temp.argmin(1);mv=r[u,bucket]/2
    dest.append(str(dst[0]));c[u,home]-=mv;c[u,dst]+=mv+b*w[u,bucket]
   num=c.max(1).sum()
   rows.append([H,k,a,b,den,num,100*(1-num/den),int(z['start']),first,c[0].max(),' '.join(dest)])
m=pd.DataFrame(rows,columns='H scenario primary replica denominator after saving first_window first_base first_after first_destinations'.split())
m.to_csv(out/'write_cost.csv',index=False)
g=m.groupby(['H','primary','replica']).saving.mean();print(g)
np.testing.assert_allclose(g.loc[20],[23.11,16.17,16.13,15.73,11.68],atol=.005)
np.testing.assert_allclose(g.loc[120,1],[30.24,30.21,29.70,17.70],atol=.005)
(out/'inputs.sha256').write_text(''.join(h+'  '+p+'\n' for p,h in refs.items()))


