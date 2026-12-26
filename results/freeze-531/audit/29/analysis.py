from pathlib import Path
import pandas as pd,numpy as np
from scipy.stats import t
from itertools import combinations
import shutil
r=Path(__file__).parent
out=r/'evidence';out.mkdir(exist_ok=True)
v=(r/'verify.py').read_text(encoding='utf-8-sig').replace("out=Path(__file__).parent","out=r/'evidence'").replace("print(b.groupby(['phase','wait','arm']).mean().loc[('large','sleep')].round(2))","w.to_csv(out/(p.name+'-windows.csv.gz'),index=False)")
exec(v)
data=[];stats=[]
for i,name in enumerate(['cloud-v1-16services','cloud-v1-gate-16services'],1):
 w=pd.read_csv(out/(name+'-windows.csv.gz'))
 for (ph,wait),a in w.groupby(['phase','wait']):
  per=a.groupby(['scenario','arm'])[['ms','plan_ms','copy_ms','serve_ms','copies','control_ms']].mean()
  m=per.ms.unstack()
  for arm,row in per.groupby('arm').mean().iterrows():
   data.append(dict(trial=i,phase=ph,wait=wait,arm=arm,**row.to_dict()))
  for left,right in combinations(m.columns,2):
   z=m[left]-m[right];avg=z.mean();h=t.ppf(.975,9)*z.sem()
   stats.append(dict(trial=i,phase=ph,wait=wait,left=left,right=right,mean=avg,lo=avg-h,hi=avg+h,wins=sum(z>0)))
pd.DataFrame(data).to_csv(out/'means.csv',index=False)
pd.DataFrame(stats).to_csv(out/'pairs.csv',index=False)
src=Path(__file__).resolve().parent/'evidence'
if src.resolve()!=out.resolve():shutil.copyfile(src/'breakeven.csv',out/'breakeven.csv')
a=pd.read_csv(out/'breakeven.csv')
a['net']=a.gross-8*.774-a.m.map({'Ridge':.077,'FFN':.206,'EWMA':.002,'LSTM':3.434,'Reference':0.})
m=a.pivot(index=['s','vol'],columns='m',values='net')
g=m.LSTM.unstack();v=g.columns.to_numpy()
def cross(y):
 idx=np.argmax(y>=0,axis=1)
 ii=np.arange(len(y));x=y[ii,idx-1];z=y[ii,idx]
 return np.where(idx==0,np.nan,v[idx-1]-x*(v[idx]-v[idx-1])/(z-x))
rng=np.random.default_rng(529);res=rng.integers(0,10,(10000,10))
for nm,x in [('none',g),('ridge',g-m.Ridge.unstack())]:
 y=x.to_numpy();boot=cross(y[res].mean(1))
 print(nm,v,x.mean().round(3).tolist(),cross(y.mean(0)[None,:]),np.nanpercentile(boot,[2.5,97.5]),np.isnan(boot).sum())
 pd.DataFrame({'threshold':boot}).to_csv(out/(nm+'-bootstrap.csv'),index=False)
 print('scenario',cross(y))


