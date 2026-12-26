from pathlib import Path
import json,csv,math,functools,inspect,sys,hashlib,shutil
import pandas as pd
r=Path(__file__).resolve().parent
sys.path.insert(0,str(r/'auditlib'))
import run_remote_kv as kv,analyze_shared_model_kv as a
from run_shared_model_kv import audit_graceful_close
kv.checksum=functools.lru_cache(50000)(kv.checksum)
orig=a.shared_choice
exec(inspect.getsource(orig).replace("best_net = 0.0","best_net = -math.inf"))
def js(p):return json.loads(p.read_text())
def run(x):
 case=x['case'];k=x['kib'];arm=x['arm'];label=x['label'];root=out/case
 path=root/'runs'/label;ref=r/case/'inputs'
 if not (root/'inputs').exists():shutil.copytree(ref,root/'inputs')
 plan=js(ref/'plan.json')
 work=kv.read_csv(ref/'workload.csv')
 cmd=js(out/'commands'/(label+'.json'));args=dict(zip(cmd[2::2],cmd[3::2]))
 assert int(args['--pad-kib'])==k and '--stress-ms' not in args and args['--read-batch-size']=='32'
 assert args['--trace'].endswith('/'+case+'/inputs/workload.csv')
 assert args['--policy']==('no-action' if arm=='none' else 'shared-forecast')
 if arm!='none':assert int(args['--gate-enabled'])==(arm!='off') and args['--forecast-file'].endswith('/'+case+'/forecast/forecasts.csv')
 for n in ['read','write','copy']:
  q=float(args['--'+n+'-cost-ms'])
  if phase=='main':assert q==rates[case+str(k)][n]*({'low':.5,'high':1.5}.get(arm,1) if n=='copy' else 1)
  plan[n+'_cost_ms']=q
 val=dict(s.split('=',1) for s in (path/'stdout.log').read_text().splitlines() if '=' in s)
 assert val['failures']=='0' and not (path/'stderr.log').read_text().strip() and audit_graceful_close(path,3)==3
 qa=kv.audit_run(path,work,args['--policy'])
 assert qa['workload_sha256']==plan['workload_sha256'] and qa['receiver_matched_rpcs']==int(val['rpc_calls']) and qa['verified_gets']==int(val['verified_gets'])
 a.shared_choice=shared_choice if arm=='off' else orig
 pred=[] if arm=='none' else kv.read_csv(r/case/'forecast/forecasts.csv')
 check=a.audit_decisions(path,pred,plan)
 raw=float(val['batch_elapsed_ms']);total=float(val['accounted_total_ms']);charge=float(val['prediction_charge_ms'])
 assert abs(raw+charge-total)<.00001 and abs(sum({e['window']:float(e['prediction_ms']) for e in pred}.values())-charge)<.0001
 ev=kv.read_csv(path/'events.csv')
 rpc=kv.read_csv(path/'rpc.csv')
 pads=[v for v in rpc if 1000000000<=int(v['key'])<1000000080]
 assert len(pads)==(80 if k else 0) and all(v['operation']=='CREATE' and v['status']=='0' and int(v['request_bytes'])==k*1024+80 for v in pads)
 sizes=[int(z['copied_message_bytes']) for z in ev]
 assert all(n>k*1024 for n in sizes)
 assert sizes==[int(v['request_bytes']) for v in rpc if v['operation']=='INSTALL']==[int(v['response_bytes']) for v in rpc if v['operation']=='SNAPSHOT']
 assert len(ev)==int(val['copies'])==check['copies_recomputed'] and int(val['replica_gets'])==sum(check['reads_served_by_copy'].values())
 for e in ev:events.append(dict(**x,**e))
 (path/'audit.json').write_text(json.dumps(dict(application=qa,controller=check),indent=2))
 return dict(**x,total_ms=total,batch_ms=raw,forecast_ms=charge,quoted_ms=plan['copy_cost_ms'],install_ms=sum(float(z['elapsed_ms']) for z in ev),bytes=sum(sizes),copies=len(ev),unused=check['unserved_copies'],replica_gets=int(val['replica_gets']),rpcs=len(rpc),verified_gets=int(val['verified_gets']),decisions=check['windows_recomputed'],actions=json.dumps([[v[j] for j in ('window','bucket','target')] for v in ev]))
if __name__=='__main__':
 phase=sys.argv[1];out=r/phase;rates=js(r/'rates.json')
 rows=[];events=[]
 for x in js(r/(phase+'.json'))['order']:
  try:rows.append(run(x))
  except Exception:print(x);raise
  if len(rows)%25==0:print(len(rows),flush=True)
 d=pd.DataFrame(rows)
 assert d.groupby(['case','kib','arm']).actions.nunique().max()==1
 d.to_csv(out/'runs.csv',index=False);pd.DataFrame(events).to_csv(out/'events.csv',index=False)
 print(d[d.block>=0][['rpcs','verified_gets','copies','decisions']].sum())

