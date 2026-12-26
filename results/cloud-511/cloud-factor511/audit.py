from util511 import *
from collections import Counter,defaultdict
import functools,itertools
sys.path.insert(0,str(R/'auditlib'))
import run_remote_kv as kv
from run_shared_model_kv import audit_graceful_close
kv.checksum=functools.lru_cache(2000)(kv.checksum)
phase=sys.argv[1];d=R/phase;cfg=js(R/(phase+'.json'));check(R/(phase+'.sha256'))
manifest=read(d/'raw-files.csv');assert len(manifest)==9*len(cfg['order'])
for z in manifest:assert sha(d/z['label'].split('-')[1]/'runs'/z['label']/z['file'])==z['sha256']
if phase=='main':
 import pickle,numpy as np
 with (R/'models.pkl').open('rb') as f:mu,scale,lr,tree,forest=pickle.load(f)
def predict(x):
 z=dict(none=0.,always=1.)
 if phase=='main':
  v=np.array([features(x)],float)
  z.update(analytic=analytic(x),ridge=lr.predict((v-mu)/scale)[0],tree=tree.predict(v)[0],forest=forest.predict(v)[0])
 return z
work={};cells={};pred={}
for c in cfg['cases']:
 p=R/c/'inputs/workload.csv';out=d/c/'inputs/workload.csv';out.parent.mkdir(parents=True,exist_ok=True)
 if not out.exists():out.write_bytes(p.read_bytes())
 assert sha(out)==sha(p)==js(p.parent/'plan.json')['workload_sha256']
 work[c]=read(p);cells[c]=read(R/c/'cells.csv')
 assert len(cells[c])==27 and len(set(tuple(x[k] for k in ['load','mib','duration']) for x in cells[c]))==27
 for x in cells[c]:pred[c,int(x['window'])]=predict(x)
rows=[];events=[];samples=[]
lines=(d/'progress.log').read_text().splitlines()
assert len(lines)==len(cfg['order'])
for row,line in zip(cfg['order'],lines):
 c=row['case'];arm=row['arm'];l=row['label'];p=d/c/'runs'/l
 val=dict(z.split('=',1) for z in (p/'stdout.log').read_text().splitlines() if '=' in z)
 assert line==l+' batch_elapsed_ms='+val['batch_elapsed_ms']+' failures=0' and val['failures']=='0' and not (p/'stderr.log').read_text().strip()
 cmd=js(d/'commands'/(l+'.json'));args=dict(zip(cmd[2::2],cmd[3::2]))
 assert args['--trace'].endswith('/'+c+'/inputs/workload.csv') and args['--read-batch-size']=='32'
 assert args['--policy']==('no-action' if arm=='none' else 'shared-forecast')
 if arm!='none':assert args['--admission']==arm and args['--forecast-file'].endswith('/'+c+'/forecast/forecasts.csv')
 qa=kv.audit_run(p,work[c],args['--policy'])
 assert audit_graceful_close(p,3)==3 and qa['verified_gets']==qa['backend_gets']==int(val['verified_gets'])==6912
 rpc=read(p/'rpc.csv');assert len(rpc)==int(val['rpc_calls'])==qa['receiver_matched_rpcs']
 pad={int(v['key'])-1000000000:int(v['request_bytes']) for v in rpc if v['operation']=='CREATE' and int(v['key'])>=1000000000}
 assert pad=={k:80+1048576*(1 if k<18 else 4) for k in range(9,27)}
 ev=read(p/'events.csv')
 assert [int(z['copied_message_bytes']) for z in ev]==[int(z['request_bytes']) for z in rpc if z['operation']=='INSTALL']==[int(z['response_bytes']) for z in rpc if z['operation']=='SNAPSHOT']
 e={int(v['window']):v for v in ev};de={int(v['window']):v for v in read(p/'decisions.csv')}
 assert len(de)==(0 if arm=='none' else 27)
 bts=defaultdict(list)
 for op in read(p/'operations.csv'):
  if op['operation']=='GET':bts[int(op['window']),int(op['read_batch'])].append(op)
 assert len(bts)==216
 used=0;installed=0;tt=0;totalbytes=0
 for x in cells[c]:
  t=int(x['window']);b=int(x['bucket']);h=int(x['home']);target=(h+1)%3;score=pred[c,t][arm];act=score>0
  assert (t in e)==act
  if arm!='none':
   a=de[t];assert int(a['applied'])==act and int(a['bucket'])==b and int(a['target'])==target and int(a['relief'])==relief(int(x['load']))
   assert abs(float(a['score'])-score)<.000002
  install=0.;size=0
  if act:
   a=e[t];assert int(a['bucket'])==b and int(a['target'])==target
   install=float(a['elapsed_ms']);size=int(a['copied_message_bytes'])
   assert int(x['mib'])*1048576<size<int(x['mib'])*1048576+1024
   events.append(dict(**row,**a));installed+=1;totalbytes+=size;tt+=install
  ms=0.;hits=0;cursor=0
  for w in range(t-1,t+3):
   bs=[v for (i,j),v in bts.items() if i==w];assert len(bs)==2
   hot=w<t+int(x['duration'])
   for batch in bs:
    assert len(batch)==32 and len(set(q['elapsed_ms'] for q in batch))==1
    if w>=t:ms+=float(batch[0]['elapsed_ms'])
    assert sum(int(q['key'])==b for q in batch)==(12 if hot else 0)
    s=int(x['load']) if hot else 10
    assert [sum(int(q['key'])%3==(h+off)%3 for q in batch) for off in range(3)]==[s,(32-s)//2,(32-s)//2]
    for q in batch:
     k=int(q['key']);node=k%3
     if k==b:
      if w>=t and act and cursor%2:node=target;hits+=1
      cursor+=1
     assert int(q['node'])==node and int(q['replica'])==(node!=k%3)
  used+=hits
  samples.append(dict(**x,arm=arm,label=l,block=row['block'],score=score,applied=int(act),install_ms=install,bytes=size,reads=hits,read_ms=ms))
 assert used==int(val['replica_gets']) and installed==len(ev)==int(val['copies'])==int(val['replica_installs'])
 assert float(val['accounted_total_ms'])==float(val['batch_elapsed_ms']) and float(val['prediction_charge_ms'])==0
 save(p/'audit.json',qa)
 rows.append(dict(**row,total_ms=float(val['batch_elapsed_ms']),copies=installed,reads=used,install_ms=tt,bytes=totalbytes,rpcs=len(rpc),gets=qa['verified_gets']))
 if len(rows)%12==0:print(len(rows),flush=True)
write(d/'runs.csv',rows);write(d/'events.csv',events);write(d/'samples.csv',samples)
v={(x['case'],x['window'],x['block'],x['arm']):x for x in samples}
pairs=[];labels=[]
for c in cfg['cases']:
 for x in cells[c]:
  nets=[]
  for i in range(6):
   n,y=[v[c,x['window'],i,a] for a in ['none','always']]
   net=n['read_ms']-y['read_ms']-y['install_ms'];nets.append(net)
   pairs.append(dict(**x,block=i,none_ms=n['read_ms'],copy_reads_ms=y['read_ms'],install_ms=y['install_ms'],bytes=y['bytes'],net_ms=net))
  labels.append(dict(**x,mean_ms=st.mean(nets),sd_ms=st.stdev(nets),positive_repeats=sum(z>0 for z in nets)))
write(d/'pairs.csv',pairs);write(d/'labels.csv',labels)
print(len(rows),len(pairs),len(labels),sum(z['mean_ms']>0 for z in labels))
