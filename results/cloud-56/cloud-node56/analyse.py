import json,csv,sys,functools,hashlib
from pathlib import Path
import numpy as np,pandas as pd
from stats import adjust,paired
r=Path(__file__).resolve().parent
sys.path.insert(0,str(r/'auditlib'))
import run_remote_kv as kv
from run_shared_model_kv import audit_graceful_close
kv.checksum=functools.lru_cache(40000)(kv.checksum)
out=r/'main';cfg=json.loads((r/'main.json').read_text())
models=['last','ewma','lstm']
def load(p):return json.loads(p.read_text())
def validate():
 for f,h in cfg['origin'].items():assert hashlib.sha256((r/f).read_bytes()).hexdigest()==h
 for c in cfg['cases']:
  z=np.load(r/c/'inputs.npz')
  for arm in cfg['arms']:
   plan=kv.read_csv(r/c/f'plan-{arm}.csv')
   assert len(plan)==(0 if arm=='none' else 16)
   for t,v in enumerate(plan):
    m,rule=arm.split('-');pred=z[m][t]
    loads=[sum(pred[j::3]) for j in range(3)]
    home=loads.index(max(loads))
    eligible=range(256) if rule=='global' else range(home,256,3)
    bucket=max(eligible,key=lambda b:pred[b])
    target=min((j for j in range(3) if j!=bucket%3),key=lambda j:loads[j])
    assert (bucket,target,t+1)==tuple(int(v[n]) for n in ['bucket','target','window'])
 print('Verified all plans')
def one(x):
 c=x['case'];arm=x['arm'];label=x['label'];p=out/c/'runs'/label
 trace=r/c/'workload.csv'
 dest=out/c/'inputs/workload.csv'
 if not dest.exists():
  dest.parent.mkdir(exist_ok=True);dest.write_bytes(trace.read_bytes())
 cmd=load(out/'commands'/(label+'.json'));args=dict(zip(cmd[2::2],cmd[3::2]))
 assert args['--plan-ttl']=='1' and args['--read-batch-size']=='64' and args['--coalesce-reads']=='0'
 assert args['--trace'].endswith('/'+c+'/workload.csv') and args['--plan-file'].endswith('/'+c+'/plan-'+arm+'.csv')
 val=dict(s.split('=',1) for s in (p/'stdout.log').read_text().splitlines() if '=' in s)
 assert val['failures']=='0' and not (p/'stderr.log').read_text().strip() and audit_graceful_close(p,3)==3
 qa=kv.audit_run(p,kv.read_csv(trace),'no-action' if arm=='none' else 'plan')
 assert qa['verified_gets']==int(val['verified_gets']) and qa['receiver_matched_rpcs']==int(val['rpc_calls'])
 plan=kv.read_csv(r/c/f'plan-{arm}.csv')
 events=kv.read_csv(p/'events.csv')
 assert len(events)==len(plan)==int(val['copies'])==int(val['replica_installs'])
 for e,a in zip(events,plan):
  assert all(e[k]==a[k] for k in a)
  all_events.append(dict(**x,**e))
 routes={int(v['window']):(int(v['bucket']),int(v['target'])) for v in plan}
 cursor=[0]*256;count=0;batches={};window=np.zeros((16,256),dtype=int)
 for v in kv.read_csv(p/'operations.csv'):
  if v['operation']!='GET':continue
  w=int(v['window']);b=int(v['key'])%256
  hit=w in routes and b==routes[w][0] and cursor[b]%2==1
  assert int(v['replica'])==hit and int(v['node'])==(routes[w][1] if hit else b%3)
  count+=hit;cursor[b]+=1
  if w:
   window[w-1,b]+=1
   ms=float(v['elapsed_ms']);assert batches.setdefault(v['read_batch'],ms)==ms
 assert np.array_equal(window,np.load(r/c/'inputs.npz')['counts'])
 assert int(val['replica_gets'])==count
 install=sum(float(e['elapsed_ms']) for e in events)
 (p/'audit.json').write_text(json.dumps(qa,indent=2))
 return dict(**x,total_ms=float(val['batch_elapsed_ms']),reads_ms=sum(batches.values()),install_ms=install,service_ms=sum(batches.values())+install,replica_gets=count,copies=len(events),rpcs=int(val['rpc_calls']),verified_gets=qa['verified_gets'])
def summary():
 d=pd.read_csv(out/'runs.csv').query('block>=0');assert len(d)==168
 d.groupby(['case','arm'])[['total_ms','service_ms','replica_gets','install_ms']].agg(['mean','std']).to_csv(out/'details.csv')
 rows=[];regional=[];pairs=[]
 for metric in ['total_ms','service_ms']:
  p=d.pivot(index=['case','block'],columns='arm',values=metric)
  for m in models:
   gl=m+'-global';nd=m+'-node'
   for c,g in p.groupby(level='case'):
    a,b=[kv.read_csv(r/c/f'plan-{arm}.csv') for arm in (gl,nd)]
    diff=sum(i!=j for i,j in zip(a,b))
    regional.append(dict(case=c,model=m,metric=metric,changed=diff,none=g['none'].mean(),global_ms=g[gl].mean(),node_ms=g[nd].mean(),**paired(g[gl]-g[nd])))
   s=p.groupby(level='block').mean()
   for i in range(6):
    pairs.append(dict(metric=metric,model=m,block=i,global_ms=s[gl][i],node_ms=s[nd][i],none=s['none'][i],diff=s[gl][i]-s[nd][i]))
   rows.append(dict(model=m,metric=metric,none=s['none'].mean(),global_ms=s[gl].mean(),node_ms=s[nd].mean(),**paired(s[gl]-s[nd]),**{'control_'+k:v for k,v in paired(s['none']-s[nd]).items()}))
 z=pd.DataFrame(rows);z=pd.concat([adjust(g.copy()) for _,g in z.groupby('metric')])
 z.to_csv(out/'summary.csv',index=False);pd.DataFrame(regional).to_csv(out/'regions.csv',index=False);pd.DataFrame(pairs).to_csv(out/'pairs.csv',index=False)
 print(z.round(3).to_string(index=False));print(d[['copies','rpcs','verified_gets']].sum())
validate()
if '--plans' in sys.argv:sys.exit()
if '--stats' not in sys.argv:
 all_events=[];rows=[]
 for x in cfg['order']:
  try:rows.append(one(x))
  except Exception:print(x);raise
  if len(rows)%20==0:print(len(rows),flush=True)
 pd.DataFrame(rows).to_csv(out/'runs.csv',index=False);pd.DataFrame(all_events).to_csv(out/'events.csv',index=False)
summary()

