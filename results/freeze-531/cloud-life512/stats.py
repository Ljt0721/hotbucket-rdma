from util511 import *
import numpy as np,pandas as pd
from scipy.stats import t
d=R/'main';cfg=js(R/'main.json');arms=cfg['arms']
runs=pd.read_csv(d/'runs.csv')
assert runs.label.tolist()==[z['label'] for z in cfg['order']]
a=runs.query('block>=0');assert len(a)==72
assert a.groupby(['case','arm'])['copies'].nunique().max()==1
for c in cfg['cases']:
 m=[a[(a['case']==c)&(a.block==i)].arm.tolist() for i in range(6)]
 assert all(sorted(v)==sorted(arms) for v in m+list(zip(*m)))
 assert len(set((x,y) for v in m for x,y in zip(v,v[1:])))==30
b=a.groupby(['block','arm']).total_ms.mean().unstack()
b.to_csv(d/'blocks.csv')
o=pd.read_csv(R/'opportunities.csv')
q=pd.read_csv(d/'decisions.csv')
assert len(q)==27*5*7
assert q.groupby(['case','window','arm']).applied.nunique().max()==1
events=pd.read_csv(d/'events.csv').query('block>=0')
ev=events.merge(o[['case','window','life']],on=['case','window'])
ev.to_csv(d/'measured-installs.csv',index=False)
results=[];contrasts=[]
for arm in arms:
 f=a[a.arm==arm];checks=ev[ev.arm==arm]
 if arm not in ['none','always']:assert int(f.copies.sum())==6*int(o['copy_'+arm].sum())
 diff=b[arm]-b.lstm;h=t.ppf(.975,5)*diff.sem()
 r=dict(arm=arm,**{c:f[f.case==c].total_ms.mean() for c in cfg['cases']},mean_ms=b[arm].mean(),sd=b[arm].std(),copies=int(f.copies.sum()//6),reads=int(f.reads.sum()//6),install_ms=f.install_ms.mean(),mean_copy=checks.elapsed_ms.mean(),mean=diff.mean(),lo=diff.mean()-h,hi=diff.mean()+h,wins=int(sum(diff>0)))
 results.append(r)
 for other in arms:
  if arms.index(other)<=arms.index(arm):continue
  for case in ['combined']+cfg['cases']:
   u=a if case=='combined' else a.query('case==@case')
   w=u.groupby(['block','arm']).total_ms.mean().unstack()
   y=w[arm]-w[other];k=t.ppf(.975,5)*y.sem()
   contrasts.append(dict(case=case,left=arm,right=other,mean=y.mean(),lo=y.mean()-k,hi=y.mean()+k,wins=int(sum(y>0))))
write(d/'summary.csv',results);write(d/'contrasts.csv',contrasts)
a.groupby(['case','arm'])[['total_ms','reads','install_ms','copies','bytes']].agg(['mean','std']).to_csv(d/'details.csv')
print(pd.DataFrame(results).round(3).to_string(index=False));print(a[['copies','reads','rpcs','gets']].sum().to_dict())
times={};lines=(d/'progress.log').read_text().splitlines()
for r,line in zip(cfg['order'],lines):
 label,ms,ok=line.split();assert label==r['label'] and ok=='failures=0'
 times[r['case'],r['block'],r['arm']]=float(ms.split('=')[1])
for r in results:
 diffs=[st.mean(times[c,i,r['arm']]-times[c,i,'lstm'] for c in cfg['cases']) for i in range(6)]
 assert abs(st.mean(diffs)-r['mean'])<1e-7 and abs(st.mean(diffs)+2.570581835636314*st.stdev(diffs)/6**.5-r['hi'])<1e-7
print('contrasts checked')
