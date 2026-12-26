import csv,io,json,tarfile,hashlib,itertools
from pathlib import Path
import pandas as pd,numpy as np
from scipy.stats import t
out=Path(__file__).parent
for gate in [False,True]:
 p=Path('cloud-v1-'+('gate-' if gate else '')+'16services')
 def sha(f):return hashlib.sha256(f.read_bytes()).hexdigest()
 print(p,'manifest mismatch',[k for h,k in (x.split() for x in (p/'FROZEN_SHA256.txt').read_text().splitlines()) if sha(p/k)!=h])
 exp=pd.read_csv(p/'expected_counts.csv')
 done=[json.loads(x) for x in (p/'completed.jsonl').read_text().splitlines()]
 assert len(done)==len({a['label'] for a in done})
 verified=0;data=[]
 for a in done:
  l=a['label'];f=p/'results'/(l+'.tgz')
  assert sha(f)==a['sha256'],l
  with tarfile.open(f) as z:
   def get(s):return z.extractfile(l+'/'+s).read()
   meta=dict(s.split('=',1) for s in get('stdout.log').decode().splitlines() if '=' in s)
   assert meta['run_complete']=='1' and meta['failures']=='0'
   verified+=int(meta['verified_reads'])
   x=pd.read_csv(io.BytesIO(get('windows.csv')))
   for k in ['phase','wait','block','scenario']:x[k]=a[k]
   data.append(x)
 w=pd.concat(data,ignore_index=True)
 if 'wait' not in exp:exp=pd.concat([exp.assign(wait=m) for m in ['sleep','event']])
 keys=['phase','wait','block','scenario','index','t','position','arm']
 u=w.merge(exp,on=keys,how='left',validate='one_to_one',suffixes=['','_expected'])
 for col in ['busiest_requests','requests','replica_reads','replica_writes','copies']:
  assert (u[col]==u[col+'_expected']).all(),col
 print('matched runs, rows, verified',len(done),len(w),verified)
 w['ms']=w.plan_ms+w.copy_ms+w.serve_ms
 b=w.groupby(['phase','wait','scenario','arm'])[['ms','copies']].mean()
 b.to_csv(out/(p.name+'.csv'))
 print(b.groupby(['phase','wait','arm']).mean().loc[('large','sleep')].round(2))
 cases=[('large','none','lstm_20_gate'),('large','lstm_20','lstm_20_gate'),('quarter','lstm_20','lstm_20_gate'),('age','lstm_20','last_1')] if gate else [('main','none','lstm'),('main','ridge','lstm'),('main','lstm','feed_forward')]
 rows=[]
 for phase,left,right in cases:
  m=b.loc[(phase,'sleep')].ms.unstack()
  dif=m[left]-m[right];assert len(dif)==10
  avg=dif.mean();hw=t.ppf(.975,9)*dif.sem()
  perm=np.array(list(itertools.product([-1,1],repeat=10)))@dif.values/10
  rows.append(dict(phase=phase,left=left,right=right,mean=avg,lo=avg-hw,hi=avg+hw,wins=sum(dif>0),p=np.mean(abs(perm)>=abs(avg)-1e-9)))
 df=pd.DataFrame(rows)
 if gate:
  a=df.p.sort_values();df['holm']=(a*[4,3,2,1]).cummax().clip(upper=1)
 print(df.round(4).to_string(index=False))
 df.to_csv(out/(p.name+'-contrasts.csv'),index=False)
