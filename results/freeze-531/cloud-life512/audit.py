from util511 import *
import functools
from collections import Counter
sys.path.insert(0,str(R/'auditlib'))
import run_remote_kv as kv
from run_shared_model_kv import audit_graceful_close
kv.checksum=functools.lru_cache(20000)(kv.checksum)
d=R/'main';cfg=js(R/'main.json');check(R/'main.sha256')
manifest=read(d/'raw-files.csv');assert len(manifest)==9*len(cfg['order'])
for z in manifest:assert sha(d/z['label'].split('-')[1]/'runs'/z['label']/z['file'])==z['sha256']
for role in ('coord','a','b','c'):
 assert 'state ACTIVE' in (d/(role+'-ready.log')).read_text()
 if role!='coord':assert 'removed' in (d/(role+'-cleanup.log')).read_text()
assert sha(R/'main.bin') in (d/'coord-ready.log').read_text()
work={};cells={}
for c in cfg['cases']:
 src=R/c/'inputs/workload.csv';dst=d/c/'inputs/workload.csv';dst.parent.mkdir(exist_ok=True)
 if not dst.exists():dst.write_bytes(src.read_bytes())
 assert sha(dst)==sha(src)==js(src.parent/'plan.json')['workload_sha256']
 work[c]=read(src)
 ids=[int(x['key']) for x in work[c] if x['operation']=='GET']
 assert ids==[int(hashlib.sha256(x['key'].encode()).hexdigest()[:16],16) for x in read(R/'raw'/(c+'-used.csv'))]
 wins=[Counter(k%80 for k in ids[j:j+128]) for j in range(0,len(ids),128)]
 cells[c]={int(x['window']):x for x in read(R/(c+'.csv'))}
 assert list(cells[c])==[i for i in range(6,62,3) if max(wins[i-1].values())>=10]
 for i,x in cells[c].items():
  b=int(x['bucket']);assert b==min(wins[i-1],key=lambda k:(-wins[i-1][k],k))
  assert [int(x['x'+str(j)]) for j in range(6)]==[w[b] for w in wins[i-6:i]]
  assert int(x['life'])==next((j for j in range(3) if wins[i+j][b]<10),3)
runs=[];events=[];dec=[]
lines=(d/'progress.log').read_text().splitlines();assert len(lines)==len(cfg['order'])==84
for row,line in zip(cfg['order'],lines):
 c=row['case'];arm=row['arm'];l=row['label'];p=d/c/'runs'/l
 val=dict(z.split('=',1) for z in (p/'stdout.log').read_text().splitlines() if '=' in z)
 assert line==l+' batch_elapsed_ms='+val['batch_elapsed_ms']+' failures=0' and val['failures']=='0' and not (p/'stderr.log').read_text().strip()
 cmd=js(d/'commands'/(l+'.json'));args=dict(zip(cmd[2::2],cmd[3::2]))
 assert args['--trace'].endswith('/'+c+'/inputs/workload.csv') and args['--read-batch-size']=='32' and args['--pad-kib']=='1024'
 assert args['--policy']==('no-action' if arm=='none' else 'shared-forecast')
 if arm!='none':assert args['--admission']==arm and args['--forecast-file'].endswith('/'+c+'/forecast/forecasts.csv')
 qa=kv.audit_run(p,work[c],args['--policy'])
 assert audit_graceful_close(p,3)==3 and qa['verified_gets']==qa['backend_gets']==int(val['verified_gets'])==8192
 rpc=read(p/'rpc.csv');assert len(rpc)==int(val['rpc_calls'])==qa['receiver_matched_rpcs']
 assert all(int(a['key'])==10**9+i and int(a['request_bytes'])==1048656 for i,a in enumerate(rpc[:80]))
 ev=read(p/'events.csv')
 assert [int(z['copied_message_bytes']) for z in ev]==[int(z['request_bytes']) for z in rpc if z['operation']=='INSTALL']==[int(z['response_bytes']) for z in rpc if z['operation']=='SNAPSHOT']
 e={int(v['window']):v for v in ev};de={int(v['window']):v for v in read(p/'decisions.csv')}
 assert list(de)==([] if arm=='none' else list(cells[c]))
 live={};duration=0
 for t,a in de.items():
  x=cells[c][t];pred=float(x.get(arm,3));gross=pred*int(x['relief'])*.317509
  act=arm=='always' or gross>7.547636709876544
  assert int(a['applied'])==act==(t in e) and all(a[k]==x[k] for k in ('bucket','target','relief'))
  assert abs(float(a['life'])-pred)<1e-6 and abs(float(a['estimated_benefit_ms'])-gross)<1e-6
  dec.append(dict(**row,**a,observed=x['life']))
  if act:
   v=e[t];assert v['bucket']==x['bucket'] and v['target']==x['target']
   events.append(dict(**row,**v));duration+=float(v['elapsed_ms'])
   for j in range(3):live[t+j,int(v['bucket'])]=int(v['target'])
 hits=0;cursor=Counter()
 for op in read(p/'operations.csv'):
  if op['operation']!='GET':continue
  b=int(op['key'])%80;t=int(op['window']);node=live.get((t,b),b%3) if cursor[b]%2 else b%3
  assert int(op['node'])==node and int(op['replica'])==(node!=b%3)
  cursor[b]+=1;hits+=node!=b%3
 assert hits==int(val['replica_gets']) and len(ev)==int(val['copies'])==int(val['replica_installs'])
 assert float(val['accounted_total_ms'])==float(val['batch_elapsed_ms']) and float(val['prediction_charge_ms'])==0
 save(p/'audit.json',qa)
 runs.append(dict(**row,total_ms=float(val['batch_elapsed_ms']),copies=len(ev),reads=hits,install_ms=duration,bytes=sum(int(v['copied_message_bytes']) for v in ev),rpcs=len(rpc),gets=8192))
 if len(runs)%12==0:print(len(runs),flush=True)
write(d/'runs.csv',runs);write(d/'events.csv',events);write(d/'decisions.csv',dec)

