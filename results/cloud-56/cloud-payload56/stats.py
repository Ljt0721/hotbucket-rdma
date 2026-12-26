from pathlib import Path
import pandas as pd,numpy as np
from scipy.stats import t,ttest_1samp
def paired(x):
 x=np.asarray(x);assert len(x)==6 and np.isfinite(x).all()
 m=x.mean();q=x.std(ddof=1)*t.ppf(.975,5)/np.sqrt(6)
 return dict(mean=m,lo=m-q,hi=m+q,p=ttest_1samp(x,0).pvalue if q else (1. if m==0 else 0.),wins=sum(x>0))
def adjust(z):
 q=z.p.sort_values();z['holm']=(q*np.arange(len(q),0,-1)).cummax().clip(upper=1)
 return z
if __name__=='__main__':
 r=Path(__file__).resolve().parent/'main'
 d=pd.read_csv(r/'runs.csv').query('block>=0')
 assert len(d)==270
 keys=['case','kib']
 d.groupby(keys+['arm'])[['total_ms','batch_ms','forecast_ms','copies','unused','replica_gets','bytes','install_ms']].agg(['mean','std']).to_csv(r/'details.csv')
 p=d.pivot(index=keys+['block'],columns='arm',values='total_ms')
 p['off_minus_on']=p.off-p.on;p['none_minus_on']=p['none']-p.on;p.to_csv(r/'pairs.csv')
 results=[];sec=[]
 for (case,k),g in p.groupby(level=keys):
  key=dict(case=case,kib=k)
  h=d[(d.case==case)&(d.kib==k)]
  e=h[h.arm=='off']
  results.append(dict(**key,**g[['off','on','low','high','none']].mean().to_dict(),**paired(g.off_minus_on),on_count=h[h.arm=='on'].copies.mean(),off_count=e.copies.mean(),ms_per_copy=e.install_ms.sum()/e.copies.sum() if e.copies.sum() else None,mean_bytes=e.bytes.sum()/e.copies.sum() if e.copies.sum() else None))
  for arm in ['on','low','high','off']:
   sec.append(dict(**key,arm=arm,**paired(g['none']-g[arm])))
 z=adjust(pd.DataFrame(results));z.to_csv(r/'summary.csv',index=False);print(z.round(3).to_string(index=False))
 pd.DataFrame(sec).to_csv(r/'against-none.csv',index=False)

