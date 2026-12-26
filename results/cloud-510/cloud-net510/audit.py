from method import *
import functools
import run_remote_kv as kv
from run_shared_model_kv import audit_graceful_close
kv.checksum=functools.lru_cache(50000)(kv.checksum)
out=R/'main';cfg=js(R/'main.json')
for f in ['frozen.sha256']:
 for line in (R/f).read_text().splitlines():
  h,name=line.split();assert sha(R/name)==h
manifest=read(out/'raw-files.csv')
assert len(manifest)==2268
for row in manifest:
 case=row['label'].split('-')[1]
 path=out/case/'runs'/row['label']/row['file'];assert sha(path)==row['sha256']
print('Hash verification complete',flush=True)
data={};expected={};prior=js(R/'prior.json')
for c in cfg['cases']:
 p=R/c;data[c]=read(p/'inputs/workload.csv');wins,pred=loadcase(p)
 dest=out/c/'inputs/workload.csv';dest.parent.mkdir(exist_ok=True)
 if not dest.exists():dest.write_bytes((p/'inputs/workload.csv').read_bytes())
 plan=js(p/'inputs/plan.json');assert sha(dest)==plan['workload_sha256']
 price=js(R/'rates56.json')[(c if c in ['persistent','transient'] else 'twitter-b')+'1024']
 plan.update({k+'_cost_ms':v for k,v in price.items()})
 for arm in arms:
  expected[c,arm]=run(wins,pred,arm,plan,prior),price
def one(x,line):
 c=x['case'];arm=x['arm'];label=x['label'];p=out/c/'runs'/label
 z,price=expected[c,arm]
 cmd=js(out/'commands'/(label+'.json'));args=dict(zip(cmd[2::2],cmd[3::2]))
 assert args['--trace'].endswith('/'+c+'/inputs/workload.csv') and args['--pad-kib']=='1024' and args['--read-batch-size']=='32'
 assert args['--policy']==('no-action' if arm=='none' else 'shared-forecast')
 if arm!='none':
  assert args['--forecast-file'].endswith('/'+c+'/forecast/forecasts.csv') and args['--admission']==arm and args['--gate-enabled']=='1'
 for n,v in price.items():assert float(args['--'+n+'-cost-ms'])==v
 val=dict(s.split('=',1) for s in (p/'stdout.log').read_text().splitlines() if '=' in s)
 assert line==label+' batch_elapsed_ms='+val['batch_elapsed_ms']+' failures=0'
 assert val['failures']=='0' and not (p/'stderr.log').read_text().strip() and audit_graceful_close(p,3)==3
 qa=kv.audit_run(p,data[c],args['--policy'])
 assert int(val['verified_gets'])==qa['verified_gets'] and int(val['rpc_calls'])==qa['receiver_matched_rpcs']
 assert z['routes']==[int(v['node']) for v in read(p/'operations.csv') if v['operation']=='GET']
 rpc=read(p/'rpc.csv')
 pads=[v for v in rpc if 1000000000<=int(v['key'])<1000000080]
 assert len(pads)==80 and all(v['operation']=='CREATE' and v['status']=='0' and int(v['request_bytes'])==1048656 for v in pads)
 ev=read(p/'events.csv');dc=read(p/'decisions.csv')
 sizes=[int(z['copied_message_bytes']) for z in ev]
 assert all(n>1048576 for n in sizes)
 assert sizes==[int(v['request_bytes']) for v in rpc if v['operation']=='INSTALL']==[int(v['response_bytes']) for v in rpc if v['operation']=='SNAPSHOT']
 assert [[int(a[n]) for n in ('window','bucket','target')] for a in ev]==z['actions']
 assert len(ev)==int(val['copies'])==int(val['replica_installs'])
 assert len(dc)==len(z['log']) and int(val['replica_gets'])==sum(z['used'].values())
 for a,b in zip(dc,z['log']):
  assert int(a['window'])==b['window'] and int(a['applied'])==b['accepted'] and abs(float(a['weight'])-b['weight'])<.000002
  assert abs(float(a['estimated_benefit_ms'])-b['benefit'])<.00001
  if arm in ['prior','joint']:assert int(a['samples'])==b['samples']
  assert abs(float(a['net_prediction_ms'])-b['estimate'])<.000002
  assert int(a['relief'])==b['relief']
  decisions.append(dict(**x,**b,served=z['used'].get(b['window'])))
 for v in ev:events.append(dict(**x,**v))
 total=float(val['accounted_total_ms']);batch=float(val['batch_elapsed_ms'])
 assert abs(batch+z['charge']-total)<.00001 and abs(float(val['prediction_charge_ms'])-z['charge'])<.00001
 (p/'audit.json').write_text(json.dumps(dict(**qa,usage=z['used'],actions=z['actions']),indent=2))
 return dict(**x,batch_peak=z["peak"],total_ms=total,batch_ms=batch,charge_ms=z['charge'],copies=len(ev),unused=list(z['used'].values()).count(0),reads=sum(z['used'].values()),rpcs=len(rpc),verified_gets=qa['verified_gets'],decisions=len(dc),install_ms=sum(float(a['elapsed_ms']) for a in ev),actions=json.dumps(z['actions']))
records=[];events=[];decisions=[]
lines=(out/'progress.log').read_text().splitlines();assert len(lines)==len(cfg['order'])==252
for x,line in zip(cfg['order'],lines):
 try:records.append(one(x,line))
 except Exception:print(x);raise
 if len(records)%20==0:print(len(records),flush=True)
write(out/'runs.csv',records);write(out/'events.csv',events);write(out/'decisions.csv',decisions)
print({k:sum(z[k] for z in records if z['block']>=0) for k in ['copies','reads','rpcs','verified_gets','decisions']})

