"""Secondary diagnostics only. Do not use test responses for any fit."""
from util511 import *
import pandas as pd,numpy as np
from scipy.stats import t
d=R/'main'
p=pd.read_csv(d/'predictions.csv')
assert len(p)==81 and not p.isna().values.any()
cols=['mib','load']
arms=['analytic','ridge','tree','forest']
assert p.groupby(cols)[arms].nunique().max().max()==1
q=p.groupby(cols).mean_ms.agg(['mean','min','max','count'])
assert len(q)==9 and q['count'].eq(9).all()
q['profit_count']=p.groupby(cols).mean_ms.apply(lambda y:sum(y>0))
q['profit_with_duration']=p.groupby(cols+['duration']).mean_ms.mean().clip(lower=0).groupby(cols).sum()*3
q['profit_blind']=q['mean'].clip(lower=0)*9
for a in arms:
 q[a]=p.groupby(cols)[a].mean()
q.to_csv(d/'information.csv')
print('Hindsight sums over three suites, ms',q[['profit_with_duration','profit_blind']].sum())
print('mixed',sum((q['min']<0)&(q['max']>0)))
m=pd.read_csv(d/'blocks.csv')
res=[]
for i,a in enumerate(['none','always']+arms):
 for b in (['none','always']+arms)[i+1:]:
  v=m[a]-m[b];hw=t.ppf(.975,5)*v.sem()
  res.append(dict(left=a,right=b,mean=v.mean(),lo=v.mean()-hw,hi=v.mean()+hw,positive=sum(v>0),different_decisions=sum((p[a]>0)!=(p[b]>0))))
write(d/'contrasts.csv',res)
for phase in ['cal','main']:
 r=R/phase
 x=pd.read_csv(r/'pairs.csv')
 # Resample neither the repeated observations nor the server rotations as independent traces.
 a=x.groupby(['duration','mib','load','block']).net_ms.mean()
 k=a.groupby(level=[0,1,2]).agg(['mean','std','count'])
 assert k['count'].eq(6).all()
 hw=t.ppf(.975,5)*k['std']/6**.5
 k['pointwise_lo']=k['mean']-hw;k['pointwise_hi']=k['mean']+hw
 k.to_csv(r/'cell-blocks.csv')
 for node in ['a','b','c']:
  assert 'temporary rule removed' in (r/(node+'-cleanup.log')).read_text()
 for role in ['coord','a','b','c']:
  assert sha(r/'archives'/(role+'.tar.xz'))==js(r/'archives'/(role+'.json'))['digest']
 assert sha(R/(phase+'.bin')) in (r/'coord-ready.log').read_text()
 for row in read(r/'runs.csv'):
  q1=r/row['case']/'runs'/row['label']
  cmd=js(r/'commands'/(row['label']+'.json'))
  assert cmd[0].endswith(phase+'-build/build/hotbucket_rdma_kv')
  assert (q1/'audit.json').is_file()
print('Diagnostics verified')
