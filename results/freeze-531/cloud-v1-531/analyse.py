from pathlib import Path
import json,hashlib,tarfile,itertools
import numpy as np,pandas as pd
from scipy.stats import t
r=Path(__file__).resolve().parent
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
for line in (r/'FROZEN_SHA256.txt').read_text().splitlines():
 h,k=line.split('  '); assert sha(r/k)==h
done=[json.loads(l) for l in (r/'completed.jsonl').read_text().splitlines()]
assert len(done)==len({d['label'] for d in done})
assert len(done)==30
out=r/'analysis';out.mkdir(exist_ok=True)
expected=pd.read_csv(r/'expected.csv')
assert len(expected)==1080
tables={k:[] for k in ['windows','copies','batches','calibration']}
verified=timed=0
for row in done:
 l=row['label'];f=r/'results'/(l+'.tgz')
 assert sha(f)==row['sha256']
 with tarfile.open(f) as z:
  s=z.extractfile(l+'/stdout.log').read().decode()
  a=dict(x.split('=',1) for x in s.splitlines() if '=' in x)
  assert a['failures']=='0' and a['run_complete']=='1'
  part=expected[expected.label==l];n=int(part.reads.sum())
  assert int(a['verified_reads'])==n+int(part.iloc[0].reads)*2
  timed+=n;verified+=int(a['verified_reads'])
  for k in tables:
   df=pd.read_csv(z.extractfile(l+'/'+k+'.csv'))
   tables[k].append(df.assign(scenario=row['scenario'],block=row['block'],label=l))
for k in tables:
 tables[k]=pd.concat(tables[k],ignore_index=True)
w=tables['windows']
key=['label','index','arm']
assert len(w)==1080
assert w.merge(expected,on=[k for k in expected.columns if k!='reads'],validate='one_to_one').shape[0]==1080
assert w.groupby(['scenario','block','arm','position']).size().eq(1).all()
assert w.groupby(['scenario','index','arm'])[['requests','copies','replica_reads','replica_writes','busiest_requests']].nunique().eq(1).all().all()
assert (w.set_index(key).copies.sort_index()==tables['copies'].groupby(key).size().reindex(w.set_index(key).index,fill_value=0).sort_index()).all()
assert (w.set_index(key).busiest_requests.sort_index()==tables['batches'].groupby(key).busiest_requests.sum().sort_index()).all()
w['ms']=w.plan_ms+w.copy_ms+w.serve_ms
for k,df in tables.items():df.to_csv(out/(k+'.csv.gz'),index=False)
cols=['ms','plan_ms','copy_ms','serve_ms','control_ms','replica_reads','replica_writes','busiest_requests','copies','requests']
assert np.isfinite(w[cols]).all().all()
b=w.groupby(['scenario','block','arm'])[cols].mean();b.to_csv(out/'blocks.csv')
a=b.groupby(['scenario','arm']).mean();a.to_csv(out/'scenarios.csv')
means=a.groupby('arm').mean();means['sd']=a.ms.groupby('arm').std();means.to_csv(out/'means.csv')
m=a.ms.unstack();N='none';L='lstm_20_gate';F='ff_20_gate';C='last_20_gate';S='last_1_gate';E='lstm_20'
stats=[];paired=pd.DataFrame(index=m.index);perms=np.array(list(itertools.product([-1,1],repeat=10)))
for i,(left,right) in enumerate([(C,L),(C,S),(L,F),(E,L),(N,L)],1):
 y=m[left]-m[right];paired[i]=y;avg=y.mean();h=t.ppf(.975,9)*y.sem()
 stats.append(dict(test=i,left=left,right=right,mean=avg,lo=avg-h,hi=avg+h,wins=(y>0).sum(),p=np.mean(abs(perms@y.values/10)>=abs(avg)-1e-10)))
x=pd.DataFrame(stats);pvals=x.p.sort_values();x['holm']=(pvals*np.arange(5,0,-1)).cummax().clip(upper=1)
x.to_csv(out/'primary.csv',index=False);paired.to_csv(out/'paired.csv')
pd.DataFrame([dict(completed=len(done),policy_windows=len(w),timed_reads=timed,verified_including_warmup=verified,requests=w.requests.sum(),batch_rows=len(tables['batches']),copies=len(tables['copies']))]).to_csv(out/'audit.csv',index=False)
print(timed,verified);print(means[['ms','sd','copies']].round(3));print(x.round(5).to_string(index=False))
