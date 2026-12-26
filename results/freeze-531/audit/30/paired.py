from pathlib import Path
import numpy as np,pandas as pd,itertools,tarfile,json,hashlib
from scipy.stats import t
r=Path(__file__).parent
p=Path('cloud-v1-gate-16services')
data=[]
for line in (p/'completed.jsonl').read_text().splitlines():
 a=json.loads(line);l=a['label'];f=p/'results'/(l+'.tgz')
 assert hashlib.sha256(f.read_bytes()).hexdigest()==a['sha256']
 with tarfile.open(f) as z:
  x=pd.read_csv(z.extractfile(l+'/windows.csv'))
  for k in ['phase','wait','block','scenario']:x[k]=a[k]
  data.append(x)
w=pd.concat(data)
assert len(w)==18000 and len(data)==80
w['ms']=w.plan_ms+w.copy_ms+w.serve_ms
m=w.groupby(['phase','wait','scenario','arm']).ms.mean().unstack()
sign=np.array(list(itertools.product([-1,1],repeat=10)))
def stats(y):
 assert len(y)==10 and np.isfinite(y).all()
 avg=y.mean();h=t.ppf(.975,9)*y.sem()
 return dict(mean=avg,lo=avg-h,hi=avg+h,wins=(y>0).sum(),p=np.mean(abs(sign@y.values/10)>=abs(avg)-1e-10))
rows=[];raw=[]
for ph,mode in [('large','sleep'),('quarter','sleep'),('quarter','event'),('age','sleep'),('age','event')]:
 a=m.loc[(ph,mode)]
 contrasts=[('lstm_20_gate','last_1_gate'),('lstm_20_gate','ff_20_gate'),('ff_20_gate','last_1_gate'),('none','last_1_gate')] if ph!='age' else [('lstm_20_gate','ff_20_gate')]+[(i+'_'+s,j+'_'+s) for s in ['5','10','20'] for i,j in [('last','lstm'),('last','ff'),('lstm','ff')]]
 for left,right in contrasts:
  y=a[left]-a[right];key=dict(phase=ph,mode=mode,left=left,right=right)
  rows.append(dict(**key,**stats(y)))
  for s,v in y.items():raw.append(dict(**key,scenario=s,diff=v))
z=pd.DataFrame(rows);pvals=z.p.sort_values();z['holm']=(pvals*np.arange(len(z),0,-1)).cummax().clip(upper=1)
z.to_csv(r/'explore.csv',index=False);pd.DataFrame(raw).to_csv(r/'differences.csv',index=False)
print(z.iloc[[0,1,2,3,12,13,16,19,21]].round(4).to_string(index=False))
