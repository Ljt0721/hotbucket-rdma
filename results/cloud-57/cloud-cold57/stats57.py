from method import *
import pandas as pd
import numpy as np
from scipy.stats import t,ttest_1samp
d=R/'main'
a=pd.read_csv(d/'runs.csv')
b=a.query('block>=0')
assert len(b)==240 and b.groupby(['case','arm']).actions.nunique().max()==1
b.groupby(['case','arm'])[['total_ms','batch_ms','copies','unused','reads','install_ms']].agg(['mean','std']).to_csv(d/'details.csv')
p=b.pivot(index=['case','block'],columns='arm',values='total_ms')
p.to_csv(d/'pairs.csv')
def interval(x):
 x=np.array(x);assert len(x)==6
 w=t.ppf(.975,5)*x.std(ddof=1)/np.sqrt(6)
 return dict(mean=x.mean(),lo=x.mean()-w,hi=x.mean()+w,wins=sum(x>0),sd=x.std(ddof=1))
allcases={c:g.droplevel('case') for c,g in p.groupby(level='case')}
for n in [80,15]:
 allcases['mean'+str(n)]=sum(allcases[c+str(n)] for c in ['reag','rnha','rprn'])/3
results=[]
for name,x in allcases.items():
 out=dict(case=name,**x.mean().to_dict(),**interval(x.gate-x.prior))
 for arm in ['reuse','two','none']:
  out.update({arm+'_'+k:v for k,v in interval(x[arm]-x.prior).items()})
 if name=='mean80':print('primary',ttest_1samp(x.gate-x.prior,0))
 results.append(out)
res=pd.DataFrame(results);res.to_csv(d/'summary.csv',index=False);print(res.iloc[:,:10].round(3).to_string(index=False))
offline=pd.read_csv(R/'offline.csv')
for n in [80,15]:
 g=offline[offline.case.str.endswith(str(n))]
 assert len(g)==60
 print(n,g.groupby('arm')[['model_ms','copies','unused','replica_reads']].mean())
# Independent paired calculation directly from progress lines. The forecasting costs cancel.
v={}
for x,line in zip(js(R/'main.json')['order'],(d/'progress.log').read_text().splitlines()):
 k,m,ok=line.split();assert k==x['label'] and ok=='failures=0'
 v[x['case'],x['block'],x['arm']]=float(m.split('=')[1])
for q in results:
 c=q['case'];cs=[c] if not c.startswith('mean') else [s+c[4:] for s in ('reag','rnha','rprn')]
 diff=[st.mean(v[k,i,'gate']-v[k,i,'prior'] for k in cs) for i in range(6)]
 m=st.mean(diff);w=st.stdev(diff)*2.570581835636314/6**.5
 assert all(abs(q[k]-val)<.00001 for k,val in [('mean',m),('lo',m-w),('hi',m+w)])
print('all primary and per-case gate contrasts matched')

