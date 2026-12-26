from method import *
import pandas as pd
import numpy as np
from scipy.stats import t
d=R/'main'
runs=pd.read_csv(d/'runs.csv')
assert len(runs)==336
m=runs.query('block>=0').copy()
cfg=js(R/'main.json');cases=cfg['cases'];cdn=cases[:6]
assert len(m)==288 and (m.groupby(['case','arm']).size()==6).all()
pre=pd.read_csv(R/'preflight.csv').set_index(['case','arm'])
for x in runs.itertuples():
 y=pre.loc[x.case,x.arm]
 assert x.actions==y.actions and x.batch_peak==y.peak and x.copies==y.copies and x.reads==y.reads
m['residual_ms']=m.total_ms-m.install_ms
m.groupby(['case','arm'])[['total_ms','batch_ms','charge_ms','copies','reads','batch_peak','install_ms','residual_ms']].agg(['mean','std']).to_csv(d/'details.csv')
p=m.pivot(index=['case','block'],columns='arm',values='total_ms')
p.to_csv(d/'pairs.csv')
def interval(x):
 x=np.array(x);assert len(x)==6
 w=t.ppf(.975,5)*x.std(ddof=1)/np.sqrt(6)
 return dict(mean=x.mean(),lo=x.mean()-w,hi=x.mean()+w,wins=sum(x>0),sd=x.std(ddof=1))
groups={c:[c] for c in cases}
groups.update(cdn=cdn,first=cdn[::2],second=cdn[1::2])
results=[];blocks=[]
v={}
lines=(d/'progress.log').read_text().splitlines()
assert len(lines)==336
for x,line in zip(cfg['order'],lines):
 k,b,ok=line.split();assert k==x['label'] and ok=='failures=0'
 v[x['case'],x['block'],x['arm']]=float(b.split('=')[1])
for name,cs in groups.items():
 x=sum(p.loc[c] for c in cs)/len(cs)
 out=dict(case=name,**x.mean().to_dict())
 for arm in ['prior','gate','peak','two','none']:
  diff=x[arm]-x.joint
  out.update({('' if arm=='prior' else arm+'_')+k:z for k,z in interval(diff).items()})
  if arm!='none':
   direct=[st.mean(v[c,i,arm]-v[c,i,'joint'] for c in cs) for i in range(6)]
   assert np.allclose(direct,diff,rtol=0,atol=.00001)
  for i,z in enumerate(diff):blocks.append(dict(case=name,comparator=arm,block=i,difference=z))
 for a in arms:
  z=m[m.case.isin(cs)&(m.arm==a)]
  for metric in ['copies','reads','batch_peak','install_ms','residual_ms']:
   out[a+'_'+metric]=z[metric].mean()
 out['changed']=sum(pre.loc[c,'prior'].actions!=pre.loc[c,'joint'].actions for c in cs)
 interaction=(x.prior-x.joint)-(x.gate-x.peak)
 out.update({'interaction_'+k:z for k,z in interval(interaction).items()})
 for i,z in enumerate(interaction):blocks.append(dict(case=name,comparator='interaction',block=i,difference=z))
 results.append(out)
write(d/'blocks.csv',blocks)
write(d/'summary.csv',results)
print(pd.DataFrame(results).iloc[:,:10].round(3).to_string(index=False))


