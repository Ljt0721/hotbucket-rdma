"""Reconstruct choices, verify endpoints and derive paired summaries from original logs."""
from pathlib import Path
import csv,hashlib,json,math,sys
from collections import defaultdict
import numpy as np
import pandas as pd
from scipy.stats import t
import analyze_shared_model_kv as audit
from run_shared_model_kv import validate_forecasts,audit_graceful_close
from run_remote_kv import audit_run,read_csv
r=Path(__file__).resolve().parent
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def js(p):return json.loads(p.read_text(encoding='utf8'))
cfg=js(r/'protocol.json')
for line in (r/'frozen.sha256').read_text().splitlines():
 h,name=line.split()
 assert sha(r/name)==h
import inspect
source=inspect.getsource(audit.shared_choice)
assert source.count("best_net = 0.0")==1
exec(source.replace("best_net = 0.0","best_net = -math.inf"))
old_choice=shared_choice
def decide(plan,forecasts,*args):
    # Recover the highest pre-cost benefit among eligible moves before applying a switch.
    opt=old_choice(plan,forecasts,*args)
    if opt:opt['net']=opt['benefit']-plan['copy_cost_ms']
    accept=bool(opt and (arm=='off' or opt['net']>0))
    decisions.append(dict(label=label,case=case,block=b,delay=d,arm=arm,window=forecasts[0]['window'],eligible=int(bool(opt)),best_benefit=opt['benefit'] if opt else None,net=opt['net'] if opt else None,accepted=int(accept)))
    return opt if accept else None
audit.shared_choice=decide
def calc(a):
    assert len(a)==6
    delta=t.ppf(.975,5)*a.std(ddof=1)/math.sqrt(6)
    return [a.mean(),a.mean()-delta,a.mean()+delta]
if __name__=='__main__':
 rows=[];decisions=[];events=[]
 inputs={}
 for case in cfg['cases']:
    path=r/case
    f=path/'forecasts/survival-lstm/forecasts.csv'
    meta=js(f.parent/'metadata.json');plan=js(path/'inputs/plan.json')
    assert sha(f)==meta['forecasts_sha256'] and sha(r/'lstm-seed42.pt')==meta['checkpoint_sha256'] and sha(path/'inputs/plan.json')==meta['plan_sha256']
    charge=validate_forecasts(f,np.load(path/'inputs/offered_counts.npz')['counts'],plan)
    inputs[case]=(plan,read_csv(path/'inputs/workload.csv'),read_csv(f),charge)
    print(case,charge,flush=True)
 if '--inputs' in sys.argv:sys.exit()
 cmdpair=defaultdict(list)
 for i,c in enumerate(cfg['order']):
    case,b,d,arm,label=(c[k] for k in ['case','block','delay','arm','label'])
    path=r/case/'runs'/label
    command=js(r/'commands'/(label+'.json'))
    args=dict(zip(command[2::2],command[3::2]))
    base,work,forecast,expected=inputs[case]
    plan=dict(base,copy_cost_ms=round(.731668+d,6))
    assert args['--route-aware-load']=='1' and args['--trace'].endswith('/'+case+'/inputs/workload.csv')
    for key in ('copy_cost_ms','read_cost_ms','write_cost_ms','read_batch_size','buckets','nodes','forecast_min_gets'):
        assert float(args['--'+key.replace('_','-')])==plan[key]
    assert int(args['--copy-threshold'])==plan['threshold']
    if arm=='none':
        assert args['--policy']=='no-action';forecast=[];expected=0
    else:
        assert int(args['--stress-ms'])==d and int(args['--gate-enabled'])==(arm=='on') and args['--policy']=='shared-forecast'
        assert args['--forecast-file'].endswith('/'+case+'/forecasts/survival-lstm/forecasts.csv')
        cmdpair[case,b,d].append({k:v for k,v in args.items() if k not in ('--gate-enabled','--output-dir')})
    val=dict(s.split('=',1) for s in (path/'stdout.log').read_text().splitlines() if '=' in s)
    assert val['failures']=='0' and not (path/'stderr.log').read_text().strip()
    assert audit_graceful_close(path,3)==3
    qa=audit_run(path,work,args['--policy'])
    assert qa['workload_sha256']==plan['workload_sha256'] and qa['receiver_matched_rpcs']==int(val['rpc_calls']) and qa['verified_gets']==int(val['verified_gets'])
    assert int(val['application_operations'])==sum(row['operation']!='WINDOW' for row in work)
    check=audit.audit_decisions(path,forecast,plan)
    cost=float(val['prediction_charge_ms']);raw=float(val['batch_elapsed_ms']);total=float(val['accounted_total_ms'])
    assert abs(cost-expected)<.001 and abs(raw+cost-total)<.00001
    ev=read_csv(path/'events.csv')
    assert len(ev)==int(val['copies'])==int(val['replica_installs'])==check['copies_recomputed']
    for e in ev:
        assert float(e['elapsed_ms'])>=d
        events.append(dict(**c,**e))
    install=sum(float(e['elapsed_ms']) for e in ev)
    assert int(val['replica_gets'])==sum(check['reads_served_by_copy'].values())
    row=dict(**c,idx=i,total_ms=total,batch_ms=raw,forecast_ms=cost,install_ms=install,copies=len(ev),unused=check['unserved_copies'],replica_gets=int(val['replica_gets']),rpcs=int(val['rpc_calls']),checked_gets=int(val['verified_gets']),decisions=check['windows_recomputed'],work_hash=audit.rpc_work_signature(path),peak=qa['peak_overlapping_get_rpcs'],actions=json.dumps([[v[k] for k in ('window','bucket','target')] for v in ev]))
    rows.append(row)
    (path/'audit.json').write_text(json.dumps(dict(application=qa,controller=check),indent=2))
 assert len(cmdpair)==70 and all(len(v)==2 and v[0]==v[1] for v in cmdpair.values())
 allruns=pd.DataFrame(rows)
 assert len(allruns)==154 and allruns.label.nunique()==154
 for name,records in [('all-runs',rows),('events',events),('decisions',decisions)]:pd.DataFrame(records).to_csv(r/(name+'.csv'),index=False)
 measured=allruns.query('block>=0')
 controls=measured.query('arm=="none"').groupby('case').total_ms.agg(['count','mean','std'])
 controls.to_csv(r/'controls.csv')
 assert all(controls['count']==6)
 pairs=[];means=[]
 for (case,d),g in measured.query('arm!="none"').groupby(['case','delay']):
    off,on=[g[g.arm==a].sort_values('block').reset_index(drop=True) for a in ['off','on']]
    assert (off.block==on.block).all() and (abs(off.idx-on.idx)==1).all()
    assert (off.idx<on.idx).sum()==3 and (off.forecast_ms==on.forecast_ms).all()
    assert all(v.actions.nunique()==v.work_hash.nunique()==1 for v in (off,on))
    if d==0:assert (off.work_hash==on.work_hash).all()
    diff=off.total_ms-on.total_ms
    m,l,h=calc(diff)
    for j in range(6):
        pairs.append(dict(case=case,delay=d,block=j,first='off' if off.idx[j]<on.idx[j] else 'on',off_ms=off.total_ms[j],on_ms=on.total_ms[j],diff_ms=diff[j],install_diff_ms=off.install_ms[j]-on.install_ms[j],off_label=off.label[j],on_label=on.label[j]))
    z=dict(case=case,delay=d,n=6,off_ms=off.total_ms.mean(),on_ms=on.total_ms.mean(),diff_ms=m,lo=l,hi=h,sd=diff.std(),wins=int((diff>0).sum()),median=diff.median(),off_first=diff[off.idx<on.idx].mean(),on_first=diff[off.idx>on.idx].mean(),relative_pct=100*m/off.total_ms.mean(),control_ms=controls.loc[case,'mean'])
    for arm,v in [('on',on),('off',off)]:
        for col in ['copies','unused','replica_gets','forecast_ms','install_ms','batch_ms']:z[arm+'_'+col]=v[col].mean()
        z[arm+'_sd']=v.total_ms.std()
    means.append(z)
 pd.DataFrame(pairs).to_csv(r/'pairs.csv',index=False)
 table=pd.DataFrame(means)
 table.to_csv(r/'summary.csv',index=False)
 print(controls,table.iloc[:,:14].round(3).to_string(),sep='\n')
 print(table[['on_copies','off_copies','on_unused','off_unused','on_replica_gets','off_replica_gets']].to_string())
 for v in [allruns,measured]:print(len(v),v[['rpcs','checked_gets','decisions','copies']].sum().to_dict())

