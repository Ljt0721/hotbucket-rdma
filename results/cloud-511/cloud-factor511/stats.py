from util511 import *
import numpy as np,pandas as pd
from scipy.stats import t
d=R/'main'
arms=js(R/'main.json')['arms']
all_labels=[]
for phase in ['cal','main']:
 p=R/phase;cfg=js(R/(phase+'.json'));a=pd.read_csv(p/'runs.csv')
 assert len(a)==len(cfg['order']) and a.label.tolist()==[q['label'] for q in cfg['order']]
 assert all('state ACTIVE' in (p/(r+'-ready.log')).read_text() for r in ['coord','a','b','c'])
 b=a.query('block>=0')
 assert b.groupby(['case','arm'])['copies'].nunique().max()==1
 for c in cfg['cases']:
  m=[b[(b.case==c)&(b.block==i)].arm.tolist() for i in range(6)]
  assert all(sorted(x)==sorted(cfg['arms']) for x in m)
  for col in zip(*m):assert all(col.count(k)==6//len(cfg['arms']) for k in cfg['arms'])
  if phase=='main':assert len(set((k,l) for v in m for k,l in zip(v,v[1:])))==30
 print(phase,b[['copies','rpcs','gets']].sum().to_dict())
 lab=pd.read_csv(p/'labels.csv');assert len(lab)==81 and lab.groupby(['load','duration','mib']).home.nunique().eq(3).all()
 lab['phase']=phase;all_labels.append(lab)
 v=pd.read_csv(p/'pairs.csv')
 v.groupby(['mib','duration','load'])[['net_ms','install_ms','none_ms','copy_reads_ms','bytes']].agg(['count','mean','std']).to_csv(p/'cells-summary.csv')
 v.groupby('mib')[['install_ms','bytes']].agg(['mean','median','std']).to_csv(p/'costs.csv')
 lab.groupby(['duration','mib','load']).mean_ms.mean().unstack().to_csv(p/'grid.csv')
 b.groupby(['arm','case'])[['total_ms','copies','reads','bytes','install_ms']].agg(['mean','std']).to_csv(p/'details.csv')
pd.concat(all_labels).to_csv(R/'expanded.csv',index=False)
test=all_labels[-1].copy()
obs=pd.read_csv(d/'samples.csv')
obs=obs[obs.block>=0]
assert obs.groupby(['case','window','arm']).score.nunique().max()==1
scores=obs[obs.block==0].pivot(index=['case','window'],columns='arm',values='score')
test=test.join(scores,on=['case','window'])
test['constant']=js(R/'fit.json')['mean']
measures=[]
for a in ['constant','analytic','ridge','tree','forest']:
 e=test[a]-test.mean_ms
 y=test.mean_ms>0;yes=test[a]>0
 measures.append(dict(arm=a,mae=e.abs().mean(),rmse=np.sqrt((e*e).mean()),correct=int((y==yes).sum()),positive=int(y.sum()),tp=int((y&yes).sum()),fp=int((~y&yes).sum()),fn=int((y&~yes).sum()),n=len(e)))
test.to_csv(d/'predictions.csv',index=False);write(d/'errors.csv',measures)
print(pd.DataFrame(measures).round(3).to_string(index=False))
blocks=b.groupby(['block','arm']).total_ms.mean().unstack()
blocks.to_csv(d/'blocks.csv')
res=[]
for arm in arms:
 g=b[b.arm==arm];dif=blocks[arm]-blocks.forest
 assert len(dif)==6
 w=dif.sem()*t.ppf(.975,5);m=dif.mean()
 res.append(dict(arm=arm,time=g.total_ms.mean(),sd=blocks[arm].std(),mean=m,lo=m-w,hi=m+w,wins=sum(dif>0),copies=int(g.copies.sum()//6),reads=int(g.reads.sum()//6),mib=g.bytes.sum()/6/1048576,install=g.install_ms.mean()))
write(d/'summary.csv',res);print(pd.DataFrame(res).round(3).to_string(index=False))
# independent contrasts from unrounded timers in the progress log
times={}
for line,z in zip((d/'progress.log').read_text().splitlines(),cfg['order']):
 l,u,ok=line.split();assert z['label']==l and ok=='failures=0'
 times[z['case'],z['arm'],z['block']]=float(u.split('=')[1])
for z in res:
 diff=[st.mean(times[c,z['arm'],i]-times[c,'forest',i] for c in cfg['cases']) for i in range(6)]
 assert abs(st.mean(diff)-z['mean'])<1e-6 and abs(st.stdev(diff)*2.570581835636314/6**.5+st.mean(diff)-z['hi'])<1e-6
print('All timing contrasts matched')

